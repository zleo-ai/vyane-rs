#![allow(clippy::unwrap_used)]

use vyane_broker::{
    MAX_WAKE_SUMMARY_BYTES, MAX_WAKE_TEXT_BYTES, WAKE_MESSAGE_KIND, WakeCategory, WakeEnvelope,
    WakeEnvelopeError, sanitize_wake_summary, validate_wake_envelope,
};

fn envelope(summary: &str) -> WakeEnvelope {
    WakeEnvelope {
        idempotency_key: "wake-key-1".into(),
        message_kind: WAKE_MESSAGE_KIND.into(),
        event_id: "event-1".into(),
        event_type: "wake.recorded".into(),
        source_label: "mail room".into(),
        occurred_at: "2026-12-03T15:04:05Z".into(),
        category: "milestone".into(),
        summary: summary.into(),
    }
}

fn rendered(error: &WakeEnvelopeError) -> String {
    format!("{error} {error:?}")
}

fn assert_hidden(error: WakeEnvelopeError, canary: &str) {
    let rendered = rendered(&error);
    assert!(!rendered.contains(canary), "{rendered}");
}

#[test]
fn valid_wake_envelope_is_accepted() {
    let raw = envelope("  parser   shipped  ");
    let validated = raw.validate().unwrap();
    assert_eq!(validate_wake_envelope(&raw).unwrap(), validated);
    assert_eq!(validated.idempotency_key, "wake-key-1");
    assert_eq!(validated.message_kind, WAKE_MESSAGE_KIND);
    assert_eq!(validated.event_id, "event-1");
    assert_eq!(validated.event_type, "wake.recorded");
    assert_eq!(validated.source_label, "mail room");
    assert_eq!(validated.category, WakeCategory::Milestone);
    assert_eq!(validated.category.as_str(), "milestone");
    assert_eq!(validated.category.to_string(), "milestone");
    assert_eq!(validated.summary, "parser shipped");
    assert_eq!(
        validated.occurred_at.to_rfc3339(),
        "2026-12-03T15:04:05+00:00"
    );

    let offset = WakeEnvelope {
        occurred_at: "2026-12-03T23:04:05+08:00".into(),
        category: "decision".into(),
        ..envelope("decision recorded")
    };
    let offset = offset.validate().unwrap();
    assert_eq!(offset.occurred_at, validated.occurred_at);
    assert_eq!(offset.category, WakeCategory::Decision);

    let alert = envelope("quota is low");
    let mut alert = alert;
    alert.category = "alert".into();
    assert_eq!(alert.validate().unwrap().category, WakeCategory::Alert);
}

fn assert_blank_field(field: &str, item: WakeEnvelope) {
    let error = item.validate().unwrap_err();
    assert!(
        matches!(error, WakeEnvelopeError::Field(_)),
        "{field}: {error:?}"
    );
    assert!(rendered(&error).contains(field), "{field}: {error}");
}

#[test]
fn required_text_rejects_blank_padding_and_does_not_echo_values() {
    const CANARY: &str = "FIELD_CANARY_91";
    let mut item = envelope("parser shipped");
    item.idempotency_key.clear();
    assert_blank_field("idempotency_key", item);

    let mut item = envelope("parser shipped");
    item.message_kind.clear();
    assert_blank_field("message_kind", item);

    let mut item = envelope("parser shipped");
    item.event_id.clear();
    assert_blank_field("event_id", item);

    let mut item = envelope("parser shipped");
    item.event_type.clear();
    assert_blank_field("event_type", item);

    let mut item = envelope("parser shipped");
    item.source_label.clear();
    assert_blank_field("source_label", item);

    let mut item = envelope("parser shipped");
    item.category.clear();
    assert_blank_field("category", item);

    let mut padded = envelope("parser shipped");
    padded.event_id = format!(" {CANARY}");
    let error = padded.validate().unwrap_err();
    assert_hidden(error, CANARY);

    let mut oversized = envelope("parser shipped");
    oversized.idempotency_key = format!("{CANARY}{}", "k".repeat(MAX_WAKE_TEXT_BYTES));
    let error = oversized.validate().unwrap_err();
    assert!(rendered(&error).contains("idempotency_key"), "{error}");
    assert_hidden(error, CANARY);
}

#[test]
fn message_kind_must_be_wake_without_echoing_the_value() {
    const CANARY: &str = "KIND_CANARY_92";
    let mut item = envelope("parser shipped");
    item.message_kind = format!("wake-{CANARY}");
    let error = item.validate().unwrap_err();
    assert_eq!(error, WakeEnvelopeError::MessageKind);
    assert_hidden(error, CANARY);
}

#[test]
fn occurred_at_must_be_rfc3339() {
    for value in [
        "",
        " ",
        "yesterday",
        "2026-12-03T15:04:05",
        "2026-13-03T15:04:05Z",
        "2026-12-03T15:04:05Z\n",
        "2026-12-03T15:04:05Zextra",
    ] {
        let mut item = envelope("parser shipped");
        item.occurred_at = value.into();
        assert_eq!(
            item.validate().unwrap_err(),
            WakeEnvelopeError::OccurredAt,
            "{value:?}"
        );
    }

    // RFC 3339 allows a space between the date and the time.
    let mut spaced = envelope("parser shipped");
    spaced.occurred_at = "2026-12-03 15:04:05Z".into();
    let baseline = envelope("parser shipped").validate().unwrap();
    assert_eq!(spaced.validate().unwrap().occurred_at, baseline.occurred_at);
}

/// `notice` is not a wake category. Accepting it must fail this test.
#[test]
fn unknown_category_is_rejected() {
    const CANARY: &str = "notice";
    let mut item = envelope("parser shipped");
    item.category = CANARY.into();
    let error = item.validate().unwrap_err();
    assert_eq!(error, WakeEnvelopeError::Category);
    assert!(!rendered(&error).contains(CANARY), "{}", rendered(&error));

    let mut titled = envelope("parser shipped");
    titled.category = "Decision".into();
    assert_eq!(titled.validate().unwrap_err(), WakeEnvelopeError::Category);
}

#[test]
fn sanitizer_strips_controls_and_backticks_and_collapses_whitespace() {
    assert_eq!(sanitize_wake_summary("  a\nb\t`c  "), "abc");
    assert_eq!(sanitize_wake_summary("alpha   beta"), "alpha beta");
    assert_eq!(sanitize_wake_summary(" \n\t` "), "");
    assert_eq!(sanitize_wake_summary("keep me"), "keep me");
}

#[test]
fn summary_rejects_control_characters_and_backticks_without_echoing_them() {
    const CANARY: &str = "SUMMARY_CANARY_93";
    for summary in [
        format!("{CANARY}\n"),
        format!("lo\t{CANARY}"),
        format!("lo\0{CANARY}"),
        format!("lo\u{1b}{CANARY}"),
        format!("lo\u{7f}{CANARY}"),
        format!("lo\u{85}{CANARY}"),
        format!("`{CANARY}`"),
        format!("{CANARY}`"),
    ] {
        let error = envelope(&summary).validate().unwrap_err();
        assert_eq!(error, WakeEnvelopeError::SummaryCharacters);
        assert_hidden(error, CANARY);
    }
}

#[test]
fn summary_rejects_blank_text() {
    for summary in ["", " ", "   ", "\u{3000}"] {
        assert_eq!(
            envelope(summary).validate().unwrap_err(),
            WakeEnvelopeError::SummaryBlank,
            "{summary:?}"
        );
    }
}

/// The lengths below are literals. Raising the implementation limit above
/// 240 bytes must fail this test.
#[test]
fn summary_byte_limit_is_240() {
    assert_eq!(MAX_WAKE_SUMMARY_BYTES, 240);

    let at_limit = "a".repeat(240);
    assert_eq!(envelope(&at_limit).validate().unwrap().summary.len(), 240);

    let over_limit = "a".repeat(241);
    assert_eq!(
        envelope(&over_limit).validate().unwrap_err(),
        WakeEnvelopeError::SummaryTooLong
    );

    let padded = format!("   {}   ", "b".repeat(240));
    assert_eq!(envelope(&padded).validate().unwrap().summary.len(), 240);

    let collapsed = format!("{}  {}", "a".repeat(120), "b".repeat(119));
    assert_eq!(collapsed.len(), 241);
    assert_eq!(envelope(&collapsed).validate().unwrap().summary.len(), 240);

    let collapsed_over = format!("{}  {}", "a".repeat(120), "b".repeat(120));
    assert_eq!(collapsed_over.len(), 242);
    assert_eq!(
        envelope(&collapsed_over).validate().unwrap_err(),
        WakeEnvelopeError::SummaryTooLong
    );

    let multibyte = "你".repeat(80);
    assert_eq!(multibyte.len(), 240);
    assert!(envelope(&multibyte).validate().is_ok());

    let multibyte_over = format!("{}你", "a".repeat(239));
    assert_eq!(multibyte_over.len(), 242);
    assert_eq!(multibyte_over.chars().count(), 240);
    assert_eq!(
        envelope(&multibyte_over).validate().unwrap_err(),
        WakeEnvelopeError::SummaryTooLong
    );
}

#[test]
fn summary_rejects_local_paths_without_echoing_them() {
    const CANARY: &str = "PATH_CANARY_94";
    for summary in [
        format!("see C:\\{CANARY}"),
        format!("see D:/{CANARY}"),
        format!("see c:/{CANARY}"),
        format!("notes at ~/{CANARY}"),
        format!("notes at /home/user/{CANARY}"),
        format!("notes at /root/{CANARY}"),
        format!("notes at /Users/name/{CANARY}"),
        format!("notes at /private/tmp/{CANARY}"),
        format!("notes at /HOME/user/{CANARY}"),
    ] {
        let error = envelope(&summary).validate().unwrap_err();
        assert_eq!(error, WakeEnvelopeError::SummaryPath, "{summary:?}");
        assert_hidden(error, CANARY);
    }
}

#[test]
fn ordinary_summary_text_stays_acceptable() {
    for summary in [
        "parser shipped",
        "token budget is unchanged",
        "password reset finished",
        "bearer",
        "https://example.com/docs",
        "ratio 3:2 is fine",
        "drive C is ready",
        "home directory layout",
        "see /tmp/build.log",
        "decision recorded for the milestone",
    ] {
        assert_eq!(
            envelope(summary).validate().unwrap().summary,
            summary,
            "{summary:?}"
        );
    }
}

#[test]
fn summary_rejects_secret_markers_without_echoing_them() {
    const CANARY: &str = "SECRET_CANARY_95";
    let forbidden = ["api_key=", "token=", "secret=", "password=", "bearer "];
    for marker in forbidden {
        for summary in [
            format!("{marker}{CANARY}"),
            format!("prefix {marker}{CANARY} suffix"),
            format!("{}{CANARY}", marker.to_ascii_uppercase()),
        ] {
            let error = envelope(&summary).validate().unwrap_err();
            assert_eq!(error, WakeEnvelopeError::SummarySecret, "{summary:?}");
            let rendered = rendered(&error);
            assert!(!rendered.contains(CANARY), "{rendered}");
            for hidden in forbidden {
                assert!(
                    !rendered.to_ascii_lowercase().contains(hidden),
                    "{rendered}"
                );
            }
        }
    }

    // A non-breaking space is not a control character. Collapsing it still
    // leaves the credential marker, and the error stays free of the summary.
    let collapsed = format!("bearer\u{00a0}{CANARY}");
    let error = envelope(&collapsed).validate().unwrap_err();
    assert_eq!(error, WakeEnvelopeError::SummarySecret);
    assert_hidden(error, CANARY);
}
