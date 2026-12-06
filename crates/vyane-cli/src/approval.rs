//! Single-use approval tickets for the loopback REST API.
//!
//! A caller that wants a human (or another agent) to sign off on an action
//! creates a ticket, someone approves or rejects it, and the original caller
//! consumes it exactly once before acting. Tickets live only in memory, expire
//! after their TTL and are capped in number.
//!
//! Creating a ticket returns a random `consume_token` once. The book keeps only
//! its SHA-256 digest, so neither listing nor a later read can recover it, and
//! consumption compares digests in constant time.
//!
//! Routes (all behind the API bearer and loopback-authority layers):
//!
//! * `POST /v1/approvals` `{action, subject?, ttl_secs?}` -> `201` ticket plus
//!   `consume_token`.
//! * `GET /v1/approvals/{id}` -> ticket.
//! * `POST /v1/approvals/{id}/approve`, `.../reject` -> ticket; `409` unless
//!   pending.
//! * `POST /v1/approvals/{id}/consume` `{consume_token}` -> ticket; `403` on a
//!   wrong token, `409` unless approved, `410` once expired.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::webhook::{constant_time_eq, hex_lower};

pub(crate) const DEFAULT_TTL_SECS: u64 = 15 * 60;
pub(crate) const MAX_TTL_SECS: u64 = 24 * 60 * 60;
pub(crate) const DEFAULT_CAPACITY: usize = 256;
const MAX_ACTION_BYTES: usize = 128;
const MAX_SUBJECT_BYTES: usize = 512;
const APPROVAL_BODY_LIMIT: usize = 16 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ApprovalState {
    Pending,
    Approved,
    Rejected,
    Consumed,
    Expired,
}

/// Public view of a ticket. It never contains the consume token or its digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ApprovalTicket {
    pub id: String,
    pub action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    pub state: ApprovalState,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decided_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consumed_at: Option<DateTime<Utc>>,
}

struct StoredTicket {
    ticket: ApprovalTicket,
    token_digest: [u8; 32],
}

impl StoredTicket {
    /// Move a live ticket past its expiry into `Expired`. Terminal states stay.
    fn refresh(&mut self, now: DateTime<Utc>) {
        if matches!(
            self.ticket.state,
            ApprovalState::Pending | ApprovalState::Approved
        ) && now >= self.ticket.expires_at
        {
            self.ticket.state = ApprovalState::Expired;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApprovalError {
    InvalidInput(&'static str),
    NotFound,
    WrongToken,
    InvalidState(ApprovalState),
    Expired,
    Full,
    Unavailable,
}

impl ApprovalError {
    fn status(self) -> StatusCode {
        match self {
            Self::InvalidInput(_) => StatusCode::BAD_REQUEST,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::WrongToken => StatusCode::FORBIDDEN,
            Self::InvalidState(_) => StatusCode::CONFLICT,
            Self::Expired => StatusCode::GONE,
            Self::Full => StatusCode::TOO_MANY_REQUESTS,
            Self::Unavailable => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn message(self) -> String {
        match self {
            Self::InvalidInput(message) => message.to_string(),
            Self::NotFound => "approval ticket not found".into(),
            Self::WrongToken => "approval consume token does not match".into(),
            Self::InvalidState(state) => format!(
                "approval ticket is {}",
                serde_json::to_value(state)
                    .ok()
                    .and_then(|value| value.as_str().map(str::to_string))
                    .unwrap_or_default()
            ),
            Self::Expired => "approval ticket expired".into(),
            Self::Full => "too many live approval tickets".into(),
            Self::Unavailable => "approval ticket unavailable".into(),
        }
    }
}

impl IntoResponse for ApprovalError {
    fn into_response(self) -> Response {
        (
            self.status(),
            Json(serde_json::json!({ "error": self.message() })),
        )
            .into_response()
    }
}

/// A newly created ticket plus its one-time consume token.
#[derive(Debug, Serialize)]
pub(crate) struct CreatedTicket {
    #[serde(flatten)]
    pub ticket: ApprovalTicket,
    pub consume_token: String,
}

/// Bounded in-memory approval book.
#[derive(Clone)]
pub(crate) struct ApprovalBook {
    capacity: usize,
    tickets: Arc<Mutex<HashMap<String, StoredTicket>>>,
}

impl ApprovalBook {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            tickets: Arc::default(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, StoredTicket>> {
        self.tickets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn create(
        &self,
        action: &str,
        subject: Option<&str>,
        ttl_secs: Option<u64>,
        now: DateTime<Utc>,
    ) -> Result<CreatedTicket, ApprovalError> {
        validate_text(action, MAX_ACTION_BYTES).map_err(|()| {
            ApprovalError::InvalidInput("action must be 1-128 bytes of printable text")
        })?;
        if let Some(subject) = subject {
            validate_text(subject, MAX_SUBJECT_BYTES).map_err(|()| {
                ApprovalError::InvalidInput("subject must be 1-512 bytes of printable text")
            })?;
        }
        let ttl_secs = ttl_secs.unwrap_or(DEFAULT_TTL_SECS);
        if ttl_secs == 0 || ttl_secs > MAX_TTL_SECS {
            return Err(ApprovalError::InvalidInput(
                "ttl_secs must be between 1 and 86400",
            ));
        }
        let ttl =
            TimeDelta::seconds(i64::try_from(ttl_secs).map_err(|_| {
                ApprovalError::InvalidInput("ttl_secs must be between 1 and 86400")
            })?);
        let id = random_hex(16)?;
        let token = random_hex(32)?;
        let ticket = ApprovalTicket {
            id: format!("apr_{id}"),
            action: action.to_string(),
            subject: subject.map(str::to_string),
            state: ApprovalState::Pending,
            created_at: now,
            expires_at: now + ttl,
            decided_at: None,
            consumed_at: None,
        };
        let mut tickets = self.lock();
        if tickets.len() >= self.capacity {
            // Free room by dropping tickets that can no longer change.
            tickets.retain(|_, stored| {
                stored.refresh(now);
                matches!(
                    stored.ticket.state,
                    ApprovalState::Pending | ApprovalState::Approved
                )
            });
        }
        if tickets.len() >= self.capacity {
            return Err(ApprovalError::Full);
        }
        tickets.insert(
            ticket.id.clone(),
            StoredTicket {
                ticket: ticket.clone(),
                token_digest: Sha256::digest(token.as_bytes()).into(),
            },
        );
        Ok(CreatedTicket {
            ticket,
            consume_token: token,
        })
    }

    pub(crate) fn get(
        &self,
        id: &str,
        now: DateTime<Utc>,
    ) -> Result<ApprovalTicket, ApprovalError> {
        let mut tickets = self.lock();
        let stored = tickets.get_mut(id).ok_or(ApprovalError::NotFound)?;
        stored.refresh(now);
        Ok(stored.ticket.clone())
    }

    pub(crate) fn decide(
        &self,
        id: &str,
        approve: bool,
        now: DateTime<Utc>,
    ) -> Result<ApprovalTicket, ApprovalError> {
        let mut tickets = self.lock();
        let stored = tickets.get_mut(id).ok_or(ApprovalError::NotFound)?;
        stored.refresh(now);
        match stored.ticket.state {
            ApprovalState::Pending => {}
            ApprovalState::Expired => return Err(ApprovalError::Expired),
            other => return Err(ApprovalError::InvalidState(other)),
        }
        stored.ticket.state = if approve {
            ApprovalState::Approved
        } else {
            ApprovalState::Rejected
        };
        stored.ticket.decided_at = Some(now);
        Ok(stored.ticket.clone())
    }

    /// Consume an approved ticket exactly once.
    pub(crate) fn consume(
        &self,
        id: &str,
        token: &str,
        now: DateTime<Utc>,
    ) -> Result<ApprovalTicket, ApprovalError> {
        let mut tickets = self.lock();
        let stored = tickets.get_mut(id).ok_or(ApprovalError::NotFound)?;
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        if !constant_time_eq(&digest, &stored.token_digest) {
            return Err(ApprovalError::WrongToken);
        }
        stored.refresh(now);
        match stored.ticket.state {
            ApprovalState::Approved => {}
            ApprovalState::Expired => return Err(ApprovalError::Expired),
            other => return Err(ApprovalError::InvalidState(other)),
        }
        stored.ticket.state = ApprovalState::Consumed;
        stored.ticket.consumed_at = Some(now);
        Ok(stored.ticket.clone())
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.lock().len()
    }
}

fn validate_text(value: &str, max_bytes: usize) -> Result<(), ()> {
    if value.trim().is_empty() || value.len() > max_bytes || value.chars().any(char::is_control) {
        return Err(());
    }
    Ok(())
}

fn random_hex(bytes: usize) -> Result<String, ApprovalError> {
    let mut buffer = vec![0_u8; bytes];
    getrandom::fill(&mut buffer).map_err(|_| ApprovalError::Unavailable)?;
    Ok(hex_lower(&buffer))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateRequest {
    action: String,
    #[serde(default)]
    subject: Option<String>,
    #[serde(default)]
    ttl_secs: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsumeRequest {
    consume_token: String,
}

fn bad_json(_: JsonRejection) -> ApprovalError {
    ApprovalError::InvalidInput("invalid JSON request body")
}

async fn create(
    State(book): State<ApprovalBook>,
    body: Result<Json<CreateRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<CreatedTicket>), ApprovalError> {
    let Json(request) = body.map_err(bad_json)?;
    let created = book.create(
        &request.action,
        request.subject.as_deref(),
        request.ttl_secs,
        Utc::now(),
    )?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn read(
    State(book): State<ApprovalBook>,
    Path(id): Path<String>,
) -> Result<Json<ApprovalTicket>, ApprovalError> {
    book.get(&id, Utc::now()).map(Json)
}

async fn approve(
    State(book): State<ApprovalBook>,
    Path(id): Path<String>,
) -> Result<Json<ApprovalTicket>, ApprovalError> {
    book.decide(&id, true, Utc::now()).map(Json)
}

async fn reject(
    State(book): State<ApprovalBook>,
    Path(id): Path<String>,
) -> Result<Json<ApprovalTicket>, ApprovalError> {
    book.decide(&id, false, Utc::now()).map(Json)
}

async fn consume(
    State(book): State<ApprovalBook>,
    Path(id): Path<String>,
    body: Result<Json<ConsumeRequest>, JsonRejection>,
) -> Result<Json<ApprovalTicket>, ApprovalError> {
    let Json(request) = body.map_err(bad_json)?;
    book.consume(&id, &request.consume_token, Utc::now())
        .map(Json)
}

/// Approval routes. Mount inside the bearer and loopback-authority layers.
pub(crate) fn router(book: ApprovalBook) -> Router {
    Router::new()
        .route("/v1/approvals", post(create))
        .route("/v1/approvals/{id}", get(read))
        .route("/v1/approvals/{id}/approve", post(approve))
        .route("/v1/approvals/{id}/reject", post(reject))
        .route("/v1/approvals/{id}/consume", post(consume))
        .layer(DefaultBodyLimit::max(APPROVAL_BODY_LIMIT))
        .with_state(book)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn at(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(secs, 0).unwrap()
    }

    #[test]
    fn full_lifecycle_consumes_exactly_once() {
        let book = ApprovalBook::new(8);
        let created = book
            .create("deploy", Some("release 1.2"), Some(60), at(0))
            .unwrap();
        let id = created.ticket.id.clone();
        assert!(id.starts_with("apr_"));
        assert_eq!(created.ticket.state, ApprovalState::Pending);
        assert_eq!(created.ticket.expires_at, at(60));

        assert_eq!(
            book.consume(&id, &created.consume_token, at(1)),
            Err(ApprovalError::InvalidState(ApprovalState::Pending))
        );
        let approved = book.decide(&id, true, at(2)).unwrap();
        assert_eq!(approved.state, ApprovalState::Approved);
        assert_eq!(approved.decided_at, Some(at(2)));
        assert_eq!(
            book.decide(&id, false, at(3)),
            Err(ApprovalError::InvalidState(ApprovalState::Approved))
        );
        assert_eq!(
            book.consume(&id, "0".repeat(64).as_str(), at(3)),
            Err(ApprovalError::WrongToken)
        );
        let consumed = book.consume(&id, &created.consume_token, at(4)).unwrap();
        assert_eq!(consumed.state, ApprovalState::Consumed);
        assert_eq!(consumed.consumed_at, Some(at(4)));
        assert_eq!(
            book.consume(&id, &created.consume_token, at(5)),
            Err(ApprovalError::InvalidState(ApprovalState::Consumed))
        );
        assert_eq!(
            book.get(&id, at(100)).unwrap().state,
            ApprovalState::Consumed
        );
    }

    #[test]
    fn rejected_ticket_cannot_be_consumed() {
        let book = ApprovalBook::new(8);
        let created = book.create("deploy", None, None, at(0)).unwrap();
        book.decide(&created.ticket.id, false, at(1)).unwrap();
        assert_eq!(
            book.consume(&created.ticket.id, &created.consume_token, at(2)),
            Err(ApprovalError::InvalidState(ApprovalState::Rejected))
        );
    }

    #[test]
    fn ttl_expiry_blocks_decision_and_consumption() {
        let book = ApprovalBook::new(8);
        let pending = book.create("a", None, Some(10), at(0)).unwrap();
        assert_eq!(
            book.decide(&pending.ticket.id, true, at(10)),
            Err(ApprovalError::Expired)
        );
        let approved = book.create("b", None, Some(10), at(0)).unwrap();
        book.decide(&approved.ticket.id, true, at(5)).unwrap();
        assert_eq!(
            book.consume(&approved.ticket.id, &approved.consume_token, at(11)),
            Err(ApprovalError::Expired)
        );
        assert_eq!(
            book.get(&approved.ticket.id, at(11)).unwrap().state,
            ApprovalState::Expired
        );
    }

    #[test]
    fn capacity_reclaims_settled_tickets_then_refuses() {
        let book = ApprovalBook::new(2);
        let first = book.create("a", None, Some(10), at(0)).unwrap();
        book.create("b", None, Some(100), at(0)).unwrap();
        assert_eq!(
            book.create("c", None, None, at(1)).unwrap_err(),
            ApprovalError::Full
        );
        // Once the first ticket expires its slot is reclaimed.
        book.create("c", None, None, at(10)).unwrap();
        assert_eq!(book.len(), 2);
        assert_eq!(
            book.get(&first.ticket.id, at(10)),
            Err(ApprovalError::NotFound)
        );
    }

    #[test]
    fn input_is_validated() {
        let book = ApprovalBook::new(2);
        for (action, subject, ttl) in [
            ("", None, None),
            ("   ", None, None),
            ("a\nb", None, None),
            ("a", Some("x\u{0}"), None),
            ("a", None, Some(0)),
            ("a", None, Some(MAX_TTL_SECS + 1)),
        ] {
            assert!(matches!(
                book.create(action, subject, ttl, at(0)),
                Err(ApprovalError::InvalidInput(_))
            ));
        }
        assert!(
            book.create(&"x".repeat(MAX_ACTION_BYTES + 1), None, None, at(0))
                .is_err()
        );
    }

    #[test]
    fn views_never_carry_the_token() {
        let book = ApprovalBook::new(2);
        let created = book.create("deploy", None, None, at(0)).unwrap();
        let created_json = serde_json::to_string(&created).unwrap();
        assert!(created_json.contains(&created.consume_token));
        let read_json =
            serde_json::to_string(&book.get(&created.ticket.id, at(1)).unwrap()).unwrap();
        assert!(!read_json.contains(&created.consume_token));
        assert!(!read_json.contains("consume_token"));
        assert!(!read_json.contains(&hex_lower(&Sha256::digest(
            created.consume_token.as_bytes()
        ))));
    }

    #[test]
    fn unknown_ticket_is_not_found() {
        let book = ApprovalBook::new(2);
        assert_eq!(book.get("apr_missing", at(0)), Err(ApprovalError::NotFound));
        assert_eq!(
            book.decide("apr_missing", true, at(0)),
            Err(ApprovalError::NotFound)
        );
        assert_eq!(
            book.consume("apr_missing", "x", at(0)),
            Err(ApprovalError::NotFound)
        );
    }
}
