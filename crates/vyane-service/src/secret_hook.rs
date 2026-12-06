//! Opt-in single-use credential lease in front of [`SecretBroker`].
//!
//! [`VyaneService`] leaves this unattached. Dispatch, routing, and static
//! diagnostics never consult it, and the disabled path does not read secret
//! bytes. When a caller attaches a broker, one target credential is copied
//! into a lease and released once. A second consume fails closed.
//!
//! Errors and tracing fields are fixed text. They do not include secret
//! bytes, endpoint URLs, or the credential's environment-variable name.

use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use vyane_config::{BrokerError, CallerId, SecretBroker, SecretMaterial, SecretScope};
use vyane_core::BoundTarget;

use crate::config::LoadedConfig;

/// Lease lifetime for one run credential. Inside the broker maximum.
const RUN_CREDENTIAL_TTL: Duration = Duration::from_secs(60);

/// What a bound target needs from the broker, if anything.
enum RequiredCredential {
    /// Provider `api_key_env` value, via the loaded secrets table then the
    /// process environment. The name itself is not a lease field.
    ProviderKey,
    /// Auth material already resolved onto the endpoint.
    EndpointAuth,
}

/// Failure of the opt-in lease. Display and debug text never include secret
/// bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RunSecretError {
    /// [`crate::VyaneService::consume_run_credential`] was used with no broker
    /// attached.
    #[error("secret broker hook is not enabled")]
    Disabled,
    /// The target declares a credential and the value is missing, empty, or
    /// too large.
    #[error("run credential is unavailable")]
    Unavailable,
    /// Caller or scope failed the broker's identifier rules.
    #[error("run credential caller or scope is invalid")]
    InvalidIdentity,
    /// The broker lock was poisoned.
    #[error("secret broker lock is unavailable")]
    LockUnavailable,
    /// The broker rejected the lease. The inner error's own text is fixed.
    #[error("run credential lease was rejected: {0}")]
    Rejected(BrokerError),
}

impl RunSecretError {
    /// Broker rejection, when this error came from the broker.
    #[must_use]
    pub const fn broker_error(self) -> Option<BrokerError> {
        match self {
            Self::Rejected(error) => Some(error),
            _ => None,
        }
    }
}

/// Handle for a fulfilled lease. It carries no secret bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunSecretLease {
    request_id: vyane_config::RequestId,
    caller: String,
    scope: String,
}

impl RunSecretLease {
    /// Caller bound to the lease.
    #[must_use]
    pub fn caller(&self) -> &str {
        &self.caller
    }

    /// Scope bound to the lease.
    #[must_use]
    pub fn scope(&self) -> &str {
        &self.scope
    }
}

/// Result of asking the hook for a target credential.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "an open lease holds secret bytes until it is consumed or expires"]
pub enum RunCredentialOffer {
    /// No broker is attached. Secret bytes were not read.
    Disabled,
    /// A broker is attached and this target declares no credential.
    NotRequired,
    /// Secret bytes are inside the broker until
    /// [`crate::VyaneService::consume_run_credential`].
    Leased(RunSecretLease),
}

/// Process-local broker slot. Cloning the service shares the slot.
pub(crate) struct SecretBrokerHook {
    broker: Mutex<SecretBroker>,
}

impl SecretBrokerHook {
    pub(crate) fn new(broker: SecretBroker) -> Self {
        Self {
            broker: Mutex::new(broker),
        }
    }

    #[cfg(test)]
    pub(crate) fn active_count(&self) -> Result<usize, RunSecretError> {
        Ok(self.lock()?.active_count())
    }

    /// Copy the target's credential into one fulfilled lease.
    ///
    /// `NotRequired` performs no secret read. An invalid caller or scope is
    /// rejected before the value is copied.
    pub(crate) fn open(
        &self,
        loaded: &LoadedConfig,
        bound: &BoundTarget,
        caller: &str,
    ) -> Result<RunCredentialOffer, RunSecretError> {
        let Some(kind) = required_credential(loaded, bound) else {
            return Ok(RunCredentialOffer::NotRequired);
        };
        if CallerId::new(caller).is_err() {
            tracing::warn!("run credential identity was rejected");
            return Err(RunSecretError::InvalidIdentity);
        }
        let scope = credential_scope(bound.target.provider.as_str(), &kind);
        if SecretScope::new(&scope).is_err() {
            tracing::warn!("run credential identity was rejected");
            return Err(RunSecretError::InvalidIdentity);
        }
        let material = read_credential(loaded, bound, &kind)?;
        let lease = {
            let mut broker = self.lock()?;
            let ticket = match broker.request(caller, &scope, RUN_CREDENTIAL_TTL) {
                Ok(ticket) => ticket,
                Err(error) => {
                    drop(broker);
                    drop(material);
                    return Err(rejected(error));
                }
            };
            let request_id = ticket.request_id;
            drop(ticket);
            if let Err(error) = broker.fulfill(request_id, material) {
                drop(broker);
                return Err(rejected(error));
            }
            drop(broker);
            RunSecretLease {
                request_id,
                caller: caller.to_owned(),
                scope,
            }
        };
        tracing::debug!("run credential lease opened");
        Ok(RunCredentialOffer::Leased(lease))
    }

    /// Release the lease once.
    pub(crate) fn consume(&self, lease: &RunSecretLease) -> Result<SecretMaterial, RunSecretError> {
        let result = {
            let mut broker = self.lock()?;
            let result = broker.consume(lease.request_id, &lease.caller, &lease.scope);
            drop(broker);
            result
        };
        match result {
            Ok(consumed) => {
                tracing::debug!("run credential lease consumed");
                Ok(consumed.secret)
            }
            Err(error) => Err(rejected(error)),
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, SecretBroker>, RunSecretError> {
        self.broker.lock().map_err(|_| {
            tracing::warn!("secret broker lock is unavailable");
            RunSecretError::LockUnavailable
        })
    }
}

fn required_credential(loaded: &LoadedConfig, bound: &BoundTarget) -> Option<RequiredCredential> {
    let declared = loaded
        .config
        .providers
        .get(bound.target.provider.as_str())
        .ok()
        .and_then(|provider| provider.api_key_env.as_deref());
    if declared.is_some() {
        return Some(RequiredCredential::ProviderKey);
    }
    bound
        .endpoint
        .as_ref()
        .and_then(|endpoint| endpoint.auth.as_ref())
        .map(|_| RequiredCredential::EndpointAuth)
}

fn credential_scope(provider: &str, kind: &RequiredCredential) -> String {
    let suffix = match kind {
        RequiredCredential::ProviderKey => "provider-key",
        RequiredCredential::EndpointAuth => "endpoint-auth",
    };
    format!("run-credential/{provider}/{suffix}")
}

fn read_credential(
    loaded: &LoadedConfig,
    bound: &BoundTarget,
    kind: &RequiredCredential,
) -> Result<SecretMaterial, RunSecretError> {
    let value = match kind {
        RequiredCredential::ProviderKey => {
            let name = loaded
                .config
                .providers
                .get(bound.target.provider.as_str())
                .ok()
                .and_then(|provider| provider.api_key_env.clone());
            let Some(name) = name else {
                return Err(RunSecretError::Unavailable);
            };
            let Some(value) = loaded.env_lookup(&name) else {
                return Err(RunSecretError::Unavailable);
            };
            value
        }
        RequiredCredential::EndpointAuth => {
            let Some(value) = bound
                .endpoint
                .as_ref()
                .and_then(|endpoint| endpoint.auth.as_ref())
                .map(|auth| auth.secret.expose().to_owned())
            else {
                return Err(RunSecretError::Unavailable);
            };
            value
        }
    };
    let bytes = value.into_bytes();
    SecretMaterial::new(bytes).map_err(|_| RunSecretError::Unavailable)
}

fn rejected(error: BrokerError) -> RunSecretError {
    tracing::warn!(
        reason = broker_reason(error),
        "run credential lease was rejected"
    );
    RunSecretError::Rejected(error)
}

fn broker_reason(error: BrokerError) -> &'static str {
    match error {
        BrokerError::InvalidCaller => "invalid_caller",
        BrokerError::InvalidScope => "invalid_scope",
        BrokerError::TtlOutOfRange => "ttl_out_of_range",
        BrokerError::InvalidCapacity => "invalid_capacity",
        BrokerError::AtCapacity => "at_capacity",
        BrokerError::UnknownRequest => "unknown_request",
        BrokerError::Expired => "expired",
        BrokerError::CallerMismatch => "caller_mismatch",
        BrokerError::ScopeMismatch => "scope_mismatch",
        BrokerError::NotPending => "not_pending",
        BrokerError::NotFulfilled => "not_fulfilled",
        BrokerError::AlreadyConsumed => "already_consumed",
        BrokerError::AlreadyClosed => "already_closed",
        BrokerError::EmptySecret => "empty_secret",
        BrokerError::SecretTooLarge => "secret_too_large",
        BrokerError::Unavailable => "unavailable",
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::collections::BTreeMap;

    use vyane_config::{ManualBrokerClock, ResolvedConfig, SecretBroker};
    use vyane_core::{
        AdapterTransport, AuthMaterial, AuthStyle, BoundTarget, Endpoint, GenParams, HarnessKind,
        ModelId, Protocol, ProviderId, Secret, Target,
    };
    use vyane_provider::{Provider, ProviderRegistry};

    use super::*;
    use crate::config::{LoadedConfig, StoragePaths};
    use crate::service::VyaneService;
    use crate::test_support::capture_tracing;

    const CANARY: &str = "plaintext-secret-do-not-leak-9f3a";
    const ENV_NAME: &str = "VYANE_SERVICE_TEST_RUN_KEY";
    const CALLER: &str = "service-run";

    fn assert_secret_free(text: &str) {
        assert!(!text.contains(CANARY), "secret leaked into {text}");
        assert!(!text.contains(ENV_NAME), "env name leaked into {text}");
    }

    fn provider_config(api_key_env: Option<&str>) -> ResolvedConfig {
        let mut providers = ProviderRegistry::new();
        providers.insert(
            "provider",
            Provider {
                base_url: "https://provider.example.invalid/v1".to_owned(),
                api_key_env: api_key_env.map(str::to_owned),
                auth_style: AuthStyle::Bearer,
                protocol: Protocol::OpenaiResponses,
                default_model: Some(ModelId::new("model")),
                extra: Default::default(),
                env_inject: Default::default(),
            },
        );
        ResolvedConfig {
            providers,
            ..ResolvedConfig::default()
        }
    }

    fn loaded(api_key_env: Option<&str>, secrets: BTreeMap<String, String>) -> LoadedConfig {
        LoadedConfig {
            config: provider_config(api_key_env),
            files: Vec::new(),
            secrets,
        }
    }

    fn bound(auth: Option<&str>) -> BoundTarget {
        BoundTarget {
            target: Target {
                provider: ProviderId::new("provider"),
                protocol: Protocol::OpenaiResponses,
                harness: Some(HarnessKind::Other("codex-app-server".into())),
                model: ModelId::new("model"),
            },
            transport: AdapterTransport::CliWrap,
            endpoint: Some(Endpoint {
                base_url: "https://provider.example.invalid/v1".to_owned(),
                auth: auth.map(|secret| AuthMaterial {
                    style: AuthStyle::Bearer,
                    secret: Secret::new(secret),
                }),
            }),
            params: GenParams::default(),
        }
    }

    fn hook(capacity: usize) -> (SecretBrokerHook, ManualBrokerClock) {
        let clock = ManualBrokerClock::new();
        let broker = SecretBroker::with_manual_clock(capacity, clock.clone()).unwrap();
        (SecretBrokerHook::new(broker), clock)
    }

    fn secrets(value: &str) -> BTreeMap<String, String> {
        BTreeMap::from([(ENV_NAME.to_owned(), value.to_owned())])
    }

    #[test]
    fn provider_key_is_consumed_once_and_logs_never_echo_it() {
        let (hook, _clock) = hook(4);
        let loaded = loaded(Some(ENV_NAME), secrets(CANARY));
        let target = bound(Some("endpoint-secret-should-not-win"));
        let logs = capture_tracing(|| {
            let offer = hook.open(&loaded, &target, CALLER).unwrap();
            let RunCredentialOffer::Leased(lease) = offer else {
                panic!("provider key must open a lease");
            };
            assert_eq!(lease.caller(), CALLER);
            assert_eq!(lease.scope(), "run-credential/provider/provider-key");
            assert_secret_free(&format!("{lease:?}"));

            let material = hook.consume(&lease).unwrap();
            assert_eq!(material.as_bytes(), CANARY.as_bytes());
            assert_eq!(material.to_string(), "[REDACTED]");
            assert_eq!(format!("{material:?}"), "[REDACTED]");
            assert_secret_free(&material.to_string());
            drop(material);

            let error = hook.consume(&lease).unwrap_err();
            assert_eq!(error.broker_error(), Some(BrokerError::AlreadyConsumed));
            assert_secret_free(&error.to_string());
            assert_secret_free(&format!("{error:?}"));
        });
        assert!(logs.contains("already_consumed"), "{logs}");
        assert_secret_free(&logs);
    }

    #[test]
    fn endpoint_auth_is_used_only_when_the_provider_declares_no_key() {
        let (hook, _clock) = hook(2);
        let loaded = loaded(None, secrets(CANARY));
        let target = bound(Some(CANARY));
        let RunCredentialOffer::Leased(lease) = hook.open(&loaded, &target, CALLER).unwrap() else {
            panic!("endpoint auth must open a lease");
        };
        assert_eq!(lease.scope(), "run-credential/provider/endpoint-auth");
        let material = hook.consume(&lease).unwrap();
        assert_eq!(material.as_bytes(), CANARY.as_bytes());
        assert_secret_free(&format!("{lease:?}"));
    }

    #[test]
    fn declared_provider_key_wins_over_endpoint_auth() {
        let (hook, _clock) = hook(2);
        let loaded = loaded(Some(ENV_NAME), secrets(CANARY));
        let target = bound(Some("different-endpoint-secret"));
        let RunCredentialOffer::Leased(lease) = hook.open(&loaded, &target, CALLER).unwrap() else {
            panic!("declared provider key must open a lease");
        };
        let material = hook.consume(&lease).unwrap();
        assert_eq!(material.as_bytes(), CANARY.as_bytes());
        assert!(
            !material
                .as_bytes()
                .windows(12)
                .any(|window| window == b"different-en")
        );
    }

    #[test]
    fn missing_provider_key_is_a_static_unavailable_error() {
        let (hook, _clock) = hook(2);
        let loaded = loaded(Some("CANARY_NOT_AN_ENV=NO"), BTreeMap::new());
        let error = hook.open(&loaded, &bound(None), CALLER).unwrap_err();
        assert_eq!(error, RunSecretError::Unavailable);
        assert!(!error.to_string().contains("CANARY_NOT_AN_ENV"));
        assert!(!format!("{error:?}").contains("CANARY_NOT_AN_ENV"));
        assert_eq!(hook.active_count().unwrap(), 0);
    }

    #[test]
    fn unrelated_secret_is_not_required() {
        let (hook, _clock) = hook(2);
        let loaded = loaded(None, secrets(CANARY));
        let logs = capture_tracing(|| {
            let offer = hook.open(&loaded, &bound(None), CALLER).unwrap();
            assert!(matches!(offer, RunCredentialOffer::NotRequired));
            assert_secret_free(&format!("{offer:?}"));
        });
        assert_secret_free(&logs);
        assert_eq!(hook.active_count().unwrap(), 0);
    }

    #[test]
    fn invalid_caller_is_rejected_before_a_lease_is_stored() {
        let (hook, _clock) = hook(2);
        let loaded = loaded(Some(ENV_NAME), secrets(CANARY));
        let caller = format!("{CANARY}\n");
        let logs = capture_tracing(|| {
            let error = hook.open(&loaded, &bound(None), &caller).unwrap_err();
            assert_eq!(error, RunSecretError::InvalidIdentity);
            assert_secret_free(&error.to_string());
            assert_secret_free(&format!("{error:?}"));
        });
        assert!(
            logs.contains("run credential identity was rejected"),
            "{logs}"
        );
        assert_secret_free(&logs);
        assert_eq!(hook.active_count().unwrap(), 0);

        let RunCredentialOffer::Leased(lease) = hook.open(&loaded, &bound(None), CALLER).unwrap()
        else {
            panic!("source credential remains available");
        };
        assert_eq!(hook.consume(&lease).unwrap().as_bytes(), CANARY.as_bytes());
    }

    #[test]
    fn expiry_releases_nothing_and_a_full_table_stays_redacted() {
        let (hook, clock) = hook(1);
        let loaded = loaded(Some(ENV_NAME), secrets(CANARY));
        let target = bound(None);
        let RunCredentialOffer::Leased(lease) = hook.open(&loaded, &target, CALLER).unwrap() else {
            panic!("first lease must open");
        };
        let logs = capture_tracing(|| {
            let error = hook.open(&loaded, &target, CALLER).unwrap_err();
            assert_eq!(error.broker_error(), Some(BrokerError::AtCapacity));
            assert_secret_free(&error.to_string());
            assert_secret_free(&format!("{error:?}"));
        });
        assert!(logs.contains("at_capacity"), "{logs}");
        assert_secret_free(&logs);

        clock.advance(Duration::from_secs(61));
        let logs = capture_tracing(|| {
            let error = hook.consume(&lease).unwrap_err();
            assert_eq!(error.broker_error(), Some(BrokerError::Expired));
            assert_secret_free(&error.to_string());
            assert_secret_free(&format!("{error:?}"));
        });
        assert!(logs.contains("expired"), "{logs}");
        assert_secret_free(&logs);
        assert_eq!(hook.active_count().unwrap(), 0);
    }

    #[test]
    fn disabled_service_skips_secret_resolution_and_runtime_replacement_shares_one_broker() {
        let directory = tempfile::tempdir().unwrap();
        let service = VyaneService::from_loaded_with_paths(
            loaded(Some(ENV_NAME), secrets(CANARY)),
            StoragePaths::from_data_dir(directory.path()),
        )
        .unwrap();
        let target = bound(Some(CANARY));
        let logs = capture_tracing(|| {
            let offer = service
                .open_run_credential(&target, &format!("{CANARY}\n"))
                .unwrap();
            assert!(matches!(offer, RunCredentialOffer::Disabled));
            assert_secret_free(&format!("{offer:?}"));
        });
        assert_secret_free(&logs);
        assert!(!logs.contains("run credential"));

        let enabled = service.with_secret_broker(SecretBroker::new(4).unwrap());
        let RunCredentialOffer::Leased(lease) =
            enabled.open_run_credential(&target, CALLER).unwrap()
        else {
            panic!("attached broker must open a lease");
        };
        let replaced = enabled.with_runtime(enabled.runtime().clone());
        let material = replaced.consume_run_credential(&lease).unwrap();
        assert_eq!(material.as_bytes(), CANARY.as_bytes());
        assert_eq!(material.to_string(), "[REDACTED]");
        let error = enabled.consume_run_credential(&lease).unwrap_err();
        assert_eq!(error.broker_error(), Some(BrokerError::AlreadyConsumed));
        assert_secret_free(&error.to_string());
        assert_secret_free(&format!("{error:?}"));
        let disabled = service.consume_run_credential(&lease).unwrap_err();
        assert_eq!(disabled, RunSecretError::Disabled);
        assert_secret_free(&disabled.to_string());
    }
}
