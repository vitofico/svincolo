use super::diagnostic::{event, header, known, parse};
use axum::http::{HeaderMap, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Envelope {
    error: Error,
}

#[derive(Deserialize)]
struct Error {
    #[serde(rename = "type")]
    kind: Option<String>,
    details: Option<Details>,
}

#[derive(Deserialize)]
struct Details {
    error_code: Option<String>,
}

/// Accepts what an RFC 3339 time can hold, which leaves no room for words.
fn timestamp(value: &str) -> bool {
    (20..=35).contains(&value.len())
        && value.starts_with(|c: char| c.is_ascii_digit())
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || b"-:.+TZ".contains(&b))
}

pub(super) fn diagnostic(
    request_id: &str,
    attempt: u8,
    status: StatusCode,
    headers: &HeaderMap,
    body: &[u8],
) -> Value {
    let mut event = event(
        "anthropic_error",
        request_id,
        attempt,
        status,
        headers,
        &[
            ("retry-after", "retry_after_s"),
            (
                "anthropic-ratelimit-requests-remaining",
                "remaining_requests",
            ),
            ("anthropic-ratelimit-tokens-remaining", "remaining_tokens"),
            (
                "anthropic-ratelimit-input-tokens-remaining",
                "remaining_input_tokens",
            ),
            (
                "anthropic-ratelimit-output-tokens-remaining",
                "remaining_output_tokens",
            ),
        ],
    );
    if let Some(id) = header(headers, "request-id")
        && let Some(suffix) = id.strip_prefix("req_")
        && (20..=40).contains(&suffix.len())
        && suffix.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        event["anthropic_request_id"] = json!(id);
    }
    for (name, field) in [
        ("anthropic-ratelimit-requests-reset", "reset_requests"),
        ("anthropic-ratelimit-tokens-reset", "reset_tokens"),
        (
            "anthropic-ratelimit-input-tokens-reset",
            "reset_input_tokens",
        ),
        (
            "anthropic-ratelimit-output-tokens-reset",
            "reset_output_tokens",
        ),
    ] {
        if let Some(time) = header(headers, name).filter(|value| timestamp(value)) {
            event[field] = json!(time);
        }
    }
    if let Some(Envelope { error }) = parse(&mut event, body) {
        event["error_type"] = known(
            error.kind.as_deref(),
            &[
                "invalid_request_error",
                "authentication_error",
                "billing_error",
                "permission_error",
                "not_found_error",
                "conflict_error",
                "request_too_large",
                "rate_limit_error",
                "api_error",
                "timeout_error",
                "overloaded_error",
            ],
        );
        event["error_code"] = known(
            error.details.and_then(|d| d.error_code).as_deref(),
            &["enforced_spend_limit_reached"],
        );
    }
    event
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_the_error_and_limits_without_copying_the_message() {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("request-id", "req_018EeWyXxfu5pfWkrYcMdjWG"),
            ("retry-after", "7"),
            ("x-should-retry", "true"),
            ("anthropic-ratelimit-input-tokens-remaining", "0"),
            (
                "anthropic-ratelimit-input-tokens-reset",
                "2026-01-02T03:04:05Z",
            ),
        ] {
            headers.insert(name, value.parse().unwrap());
        }
        let event = diagnostic(
            "local", 2, StatusCode::from_u16(529).unwrap(), &headers,
            br#"{"type":"error","error":{"type":"overloaded_error","message":"private-input"},"request_id":"private-input"}"#,
        );
        assert_eq!(
            event,
            json!({"event":"anthropic_error","request_id":"local","attempt":2,"status":529,
            "retry_after_s":7,"should_retry":true,"remaining_input_tokens":0,
            "reset_input_tokens":"2026-01-02T03:04:05Z",
            "anthropic_request_id":"req_018EeWyXxfu5pfWkrYcMdjWG",
            "error_type":"overloaded_error","error_code":null})
        );
    }

    #[test]
    fn rejects_echoed_fields_and_headers() {
        let mut headers = HeaderMap::new();
        for name in [
            "request-id",
            "retry-after",
            "anthropic-ratelimit-tokens-remaining",
            "anthropic-ratelimit-tokens-reset",
        ] {
            headers.insert(name, "req_private-input-of-a-caller".parse().unwrap());
        }
        let log = |body: &[u8]| diagnostic("local", 1, StatusCode::BAD_REQUEST, &headers, body);
        assert_eq!(
            log(br#"{"error":{"type":"private-input","message":"private-input","details":{"error_code":"private-input"}}}"#),
            json!({"event":"anthropic_error","request_id":"local","attempt":1,"status":400,
            "error_type":"other","error_code":"other"})
        );
        assert_eq!(log(b"private-input")["body"], "unrecognized");
    }
}
