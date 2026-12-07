//! Opt-in authenticated HTTP commands for `vyane a2a`.
//!
//! Local mailbox commands stay in [`crate::a2a`]. These commands call
//! [`vyane_protocol::a2a_http`] and read bearer tokens only from the
//! environment variable named by `--bearer-env`.

use std::io::{Read as _, Write as _};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow, bail};
use serde::Serialize;
use vyane_protocol::{
    A2aHttpClient, A2aHttpServer, A2aHttpServerConfig, AgentAuthentication, AgentCapabilities,
    AgentCard, AgentSkill, Message, MessageRole, Part, Task, TaskGetParams, TaskIdParams,
    TaskSendParams, TaskState,
};

use crate::cli::{
    A2aDiscoverArgs, A2aHttpAuthArgs, A2aHttpCancelArgs, A2aHttpGetArgs, A2aHttpSendArgs,
    A2aServeArgs,
};

const LOOPBACK_BIND_ERROR: &str =
    "A2A HTTP server bind address must be 127.0.0.1:<port> or [::1]:<port>";

#[derive(Serialize)]
struct DiscoverOutput<'a> {
    status: &'static str,
    agent_card: &'a AgentCard,
}

#[derive(Serialize)]
struct TaskOutput<'a> {
    status: &'static str,
    task: &'a Task,
}

pub(crate) async fn discover(args: A2aDiscoverArgs) -> Result<ExitCode> {
    let client = open_client(&args.url, &args.auth)?;
    let card = client
        .discover_agent_card()
        .await
        .map_err(|error| anyhow!("{error}"))?;
    if args.auth.json {
        crate::a2a::print_json(&DiscoverOutput {
            status: "success",
            agent_card: &card,
        })?;
    } else {
        println!(
            "{}",
            crate::output::format_a2a_http_card_line(&card.name, &card.version, &card.url)
        );
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn http_send(args: A2aHttpSendArgs) -> Result<ExitCode> {
    let text = task_text(args.text)?;
    let id = require_task_id(args.id)?;
    let client = open_client(&args.http, &args.auth)?;
    let task = client
        .send_task(&TaskSendParams {
            id,
            session_id: args.session_id,
            message: user_text(text),
            history_length: args.history_length,
            metadata: None,
        })
        .await
        .map_err(|error| anyhow!("{error}"))?;
    print_task(args.auth.json, &task)
}

pub(crate) async fn http_get(args: A2aHttpGetArgs) -> Result<ExitCode> {
    let id = require_task_id(args.id)?;
    let client = open_client(&args.http, &args.auth)?;
    let task = client
        .get_task(&TaskGetParams {
            id,
            history_length: args.history_length,
        })
        .await
        .map_err(|error| anyhow!("{error}"))?;
    print_task(args.auth.json, &task)
}

pub(crate) async fn http_cancel(args: A2aHttpCancelArgs) -> Result<ExitCode> {
    let id = require_task_id(args.id)?;
    let client = open_client(&args.http, &args.auth)?;
    let task = client
        .cancel_task(&TaskIdParams { id })
        .await
        .map_err(|error| anyhow!("{error}"))?;
    print_task(args.auth.json, &task)
}

pub(crate) async fn serve(args: A2aServeArgs) -> Result<ExitCode> {
    if args.raw_bearer.is_some() {
        bail!("pass the bearer token via --bearer-env; raw token arguments are rejected");
    }
    let addr = parse_loopback_bind(&args.bind)?;
    let card = serve_card(&args);
    let config = {
        let token = read_bearer_token(&args.bearer_env, |name| std::env::var(name))?;
        let config =
            A2aHttpServerConfig::new(addr, &token, card).map_err(|error| anyhow!("{error}"));
        drop(token);
        config?
    };
    let server = A2aHttpServer::bind(config)
        .await
        .map_err(|error| anyhow!("{error}"))?;
    eprintln!(
        "{}",
        crate::output::format_a2a_http_listening_line(&server.rpc_url())
    );
    let _ = std::io::stderr().flush();
    crate::supervisor::shutdown_signal().await;
    server.shutdown().await.context("stop A2A HTTP listener")?;
    Ok(ExitCode::SUCCESS)
}

fn open_client(endpoint: &str, auth: &A2aHttpAuthArgs) -> Result<A2aHttpClient> {
    if auth.raw_bearer.is_some() {
        bail!("pass the bearer token via --bearer-env; raw token arguments are rejected");
    }
    if auth.timeout_seconds == 0 {
        bail!("A2A HTTP timeout must be non-zero");
    }
    let token = read_bearer_token(&auth.bearer_env, |name| std::env::var(name))?;
    let client = client_from_parts(endpoint, &token, &auth.allow_host, auth.timeout_seconds);
    drop(token);
    client
}

fn client_from_parts(
    endpoint: &str,
    token: &str,
    allow_hosts: &[String],
    timeout_seconds: u64,
) -> Result<A2aHttpClient> {
    if timeout_seconds == 0 {
        bail!("A2A HTTP timeout must be non-zero");
    }
    let hosts: Vec<&str> = allow_hosts.iter().map(String::as_str).collect();
    A2aHttpClient::with_allowed_hosts(
        endpoint,
        token,
        Duration::from_secs(timeout_seconds),
        &hosts,
    )
    .map_err(|error| anyhow!("{error}"))
}

fn is_portable_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        && name.len() <= 256
}

fn env_name_looks_like_credential(name: &str) -> bool {
    if name.len() < 12 {
        return false;
    }
    let lower = name.to_ascii_lowercase();
    const PREFIXES: &[&str] = &[
        "sk-",
        "sk_",
        "pk_",
        "rk_",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "ghr_",
        "github_pat_",
        "xoxb-",
        "xoxp-",
        "xoxa-",
        "xoxs-",
        "glpat-",
        "hf_",
        "npm_",
        "akia",
        "asia",
        "aiza",
        "eyj",
    ];
    PREFIXES.iter().any(|prefix| lower.starts_with(prefix))
}

/// A name may be repeated in an error only when it is a portable environment
/// variable and not a pasted token. Anything else stays out of the message.
fn is_reportable_env_name(name: &str) -> bool {
    is_portable_env_name(name)
        && !env_name_looks_like_credential(name)
        && !(name.len() >= 20 && !name.contains('_'))
}

fn read_bearer_token<F>(env_name: &str, lookup: F) -> Result<String>
where
    F: FnOnce(&str) -> std::result::Result<String, std::env::VarError>,
{
    if !is_reportable_env_name(env_name) {
        bail!("invalid --bearer-env variable name");
    }
    match lookup(env_name) {
        Ok(value) => Ok(value),
        Err(std::env::VarError::NotPresent) => {
            bail!("A2A HTTP bearer token environment variable `{env_name}` is not set")
        }
        Err(std::env::VarError::NotUnicode(_)) => {
            bail!("A2A HTTP bearer token environment variable `{env_name}` is not valid UTF-8")
        }
    }
}

fn parse_loopback_bind(raw: &str) -> Result<SocketAddr> {
    let addr: SocketAddr = raw.parse().map_err(|_| anyhow!(LOOPBACK_BIND_ERROR))?;
    if !is_exact_loopback(addr) {
        bail!(LOOPBACK_BIND_ERROR);
    }
    Ok(addr)
}

fn is_exact_loopback(addr: SocketAddr) -> bool {
    match addr.ip() {
        IpAddr::V4(ip) => ip == Ipv4Addr::LOCALHOST,
        IpAddr::V6(ip) => ip == Ipv6Addr::LOCALHOST,
    }
}

fn require_task_id(id: String) -> Result<String> {
    if id.is_empty() {
        bail!("task id is required");
    }
    Ok(id)
}

fn task_text(explicit: Option<String>) -> Result<String> {
    match explicit {
        Some(text) if !text.is_empty() => Ok(text),
        Some(_) => bail!("task text is required"),
        None => {
            let mut text = String::new();
            std::io::stdin()
                .read_to_string(&mut text)
                .context("read A2A task text from stdin")?;
            if text.is_empty() {
                bail!("task text is required");
            }
            Ok(text)
        }
    }
}

fn user_text(text: String) -> Message {
    Message {
        role: MessageRole::User,
        parts: vec![Part::Text { text }],
        metadata: None,
    }
}

fn print_task(json: bool, task: &Task) -> Result<ExitCode> {
    if json {
        crate::a2a::print_json(&TaskOutput {
            status: "success",
            task,
        })?;
    } else {
        println!(
            "{}",
            crate::output::format_a2a_http_task_line(&task.id, task_state_name(task.status.state))
        );
    }
    Ok(ExitCode::SUCCESS)
}

fn task_state_name(state: TaskState) -> &'static str {
    match state {
        TaskState::Submitted => "submitted",
        TaskState::Working => "working",
        TaskState::InputRequired => "input-required",
        TaskState::Completed => "completed",
        TaskState::Canceled => "canceled",
        TaskState::Failed => "failed",
        TaskState::Unknown => "unknown",
    }
}

fn serve_card(args: &A2aServeArgs) -> AgentCard {
    AgentCard {
        name: args.name.clone(),
        description: args.description.clone(),
        url: String::new(),
        version: args.agent_version.clone(),
        capabilities: AgentCapabilities {
            streaming: false,
            push_notifications: false,
            state_transition_history: false,
        },
        skills: vec![AgentSkill {
            id: "tasks".to_string(),
            name: "Tasks".to_string(),
            description: "JSON-RPC tasks/send, tasks/get, and tasks/cancel".to_string(),
            tags: Vec::new(),
            examples: Vec::new(),
            input_modes: vec!["text/plain".to_string()],
            output_modes: vec!["text/plain".to_string()],
        }],
        provider: None,
        documentation_url: None,
        authentication: Some(AgentAuthentication {
            schemes: vec!["Bearer".to_string()],
        }),
        default_input_modes: vec!["text/plain".to_string()],
        default_output_modes: vec!["text/plain".to_string()],
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::{
        LOOPBACK_BIND_ERROR, client_from_parts, parse_loopback_bind, read_bearer_token, task_text,
    };

    #[test]
    fn missing_bearer_env_names_the_variable_and_not_a_value() {
        let error = read_bearer_token("VYANE_TEST_A2A_MISSING", |_| {
            Err(std::env::VarError::NotPresent)
        })
        .unwrap_err();
        let text = format!("{error:#}");
        assert!(text.contains("VYANE_TEST_A2A_MISSING"), "{text}");
        assert!(text.contains("not set"), "{text}");
        assert!(!text.contains("secret"), "{text}");
    }

    #[test]
    fn invalid_env_name_is_rejected() {
        let error = read_bearer_token("BAD=NAME", |_| Ok("unused".to_string())).unwrap_err();
        assert!(error.to_string().contains("invalid"));
        assert!(!error.to_string().contains("unused"));
        assert!(!error.to_string().contains("BAD=NAME"));
    }

    #[test]
    fn pasted_bearer_env_token_is_not_echoed() {
        let secret = "sk-live-4f9a8b7c6d5e4f3a2b1c";
        let error = read_bearer_token(secret, |_| panic!("lookup must not run")).unwrap_err();
        let text = format!("{error:#}");
        assert!(text.contains("invalid"), "{text}");
        assert!(!text.contains(secret), "{text}");
        assert!(!text.contains("sk-"), "{text}");

        let underscored = "sk_live_4f9a8b7c6d5e4f3a2b1c";
        let error = read_bearer_token(underscored, |_| panic!("lookup must not run")).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("invalid"), "{text}");
        assert!(!text.contains(underscored), "{text}");
        assert!(!text.contains("sk_"), "{text}");

        let blob = "abcdefghijklmnopqrstuvwxyz012345";
        let error = read_bearer_token(blob, |_| panic!("lookup must not run")).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("invalid"), "{text}");
        assert!(!text.contains(blob), "{text}");
    }

    #[test]
    fn invalid_endpoint_and_token_errors_omit_the_secret() {
        let canary = "canary-bearer-token-9f3a";
        let userinfo = client_from_parts(
            &format!("http://user:{canary}@127.0.0.1:9/"),
            canary,
            &[],
            5,
        )
        .unwrap_err();
        let userinfo = format!("{userinfo:#}");
        assert!(!userinfo.contains(canary), "{userinfo}");
        assert!(userinfo.contains("invalid A2A HTTP endpoint"), "{userinfo}");

        let accepted = client_from_parts("http://127.0.0.1:9/", canary, &[], 5);
        // A token without spaces is usable, so this builds a client and does not dial.
        assert!(accepted.is_ok(), "{accepted:?}");

        let leaked = "secret value 42";
        let unusable = client_from_parts("http://127.0.0.1:9/", leaked, &[], 5).unwrap_err();
        let unusable = unusable.to_string();
        assert!(!unusable.contains(leaked), "{unusable}");
        assert!(unusable.contains("not usable"), "{unusable}");

        let empty = client_from_parts("http://127.0.0.1:9/", "   ", &[], 5).unwrap_err();
        assert!(empty.to_string().contains("empty"), "{empty}");
        assert!(!empty.to_string().contains("   "));
    }

    #[test]
    fn remote_http_fails_closed_unless_allowlisted_over_https() {
        let denied = client_from_parts("http://example.com/", "token-ok", &[], 5).unwrap_err();
        assert!(
            denied.to_string().contains("not an allowed host"),
            "{denied}"
        );

        let insecure = client_from_parts(
            "http://example.com/",
            "token-ok",
            &["example.com".to_string()],
            5,
        )
        .unwrap_err();
        assert!(insecure.to_string().contains("scheme"), "{insecure}");

        assert!(
            client_from_parts(
                "https://example.com/rpc",
                "token-ok",
                &["example.com".to_string()],
                5,
            )
            .is_ok()
        );
    }

    #[test]
    fn zero_timeout_does_not_echo_the_token() {
        let canary = "timeout-canary-token";
        let error = client_from_parts("http://127.0.0.1:9/", canary, &[], 0).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("non-zero"), "{text}");
        assert!(!text.contains(canary), "{text}");
    }

    #[test]
    fn bind_parser_accepts_only_exact_loopback() {
        assert!(parse_loopback_bind("127.0.0.1:0").is_ok());
        assert!(parse_loopback_bind("[::1]:0").is_ok());
        for raw in [
            "0.0.0.0:80",
            "127.0.0.2:80",
            "192.0.2.1:80",
            "[::ffff:127.0.0.1]:80",
            "localhost:9",
        ] {
            let error = parse_loopback_bind(raw).unwrap_err();
            let text = error.to_string();
            assert!(text.contains(LOOPBACK_BIND_ERROR), "{raw}: {text}");
            assert!(text.contains(":<port>"), "{raw}: {text}");
            assert!(!text.contains(raw), "{raw} was echoed: {text}");
        }
    }

    #[test]
    fn explicit_text_does_not_read_as_empty() {
        assert_eq!(task_text(Some("hello".to_string())).unwrap(), "hello");
        assert!(task_text(Some(String::new())).is_err());
    }
}
