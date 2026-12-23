//! OpenAI can echo request data in any error field. Never serialize its JSON,
//! free text or arbitrary headers into diagnostics.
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
    code: Option<String>,
    param: Option<String>,
    message: Option<String>,
}

fn known(field: Option<&str>, names: &[&str]) -> Value {
    match field {
        None => Value::Null,
        Some(value) => json!(
            names
                .iter()
                .copied()
                .find(|&s| s == value)
                .unwrap_or("other")
        ),
    }
}

fn message_hint(message: &str) -> &'static str {
    let lower = message.to_ascii_lowercase();
    for phrase in [
        "slow down",
        "overloaded",
        "high demand",
        "capacity",
        "rate limit",
        "quota",
        "timed out",
        "server error",
        "error while processing",
    ] {
        if lower.contains(phrase) {
            return phrase;
        }
    }
    "other"
}

pub(super) fn diagnostic(
    request_id: &str,
    attempt: u8,
    status: StatusCode,
    headers: &HeaderMap,
    body: &[u8],
) -> Value {
    let mut event = json!({
        "event": "openai_error", "request_id": request_id, "attempt": attempt,
        "status": status.as_u16(),
    });
    let header = |name: &str| headers.get(name)?.to_str().ok();
    if let Some(id) = header("x-request-id")
        && let Some(suffix) = id.strip_prefix("req_")
        && suffix.len() == 32
        && suffix.bytes().all(|b| b.is_ascii_hexdigit())
    {
        event["openai_request_id"] = json!(id);
    }
    for (name, field) in [
        ("retry-after", "retry_after_s"),
        ("retry-after-ms", "retry_after_ms"),
        ("x-ratelimit-limit-requests", "limit_requests"),
        ("x-ratelimit-remaining-requests", "remaining_requests"),
        ("x-ratelimit-limit-tokens", "limit_tokens"),
        ("x-ratelimit-remaining-tokens", "remaining_tokens"),
    ] {
        if let Some(n) = header(name).and_then(|s| s.parse::<u32>().ok()) {
            event[field] = json!(n);
        }
    }
    if let Some(retry) = header("x-should-retry").and_then(|s| s.parse::<bool>().ok()) {
        event["should_retry"] = json!(retry);
    }

    // Bound extra parsing separately from the transport's error-body limit.
    if body.len() > 16 * 1024 {
        event["body"] = json!("oversize");
    } else if let Ok(Envelope { error }) = serde_json::from_slice(body) {
        event["error_type"] = known(
            error.kind.as_deref(),
            &[
                "server_error",
                "invalid_request_error",
                "rate_limit_error",
                "slow_down",
                "requests",
                "tokens",
                "insufficient_quota",
                "authentication_error",
                "overloaded_error",
            ],
        );
        event["error_code"] = known(
            error.code.as_deref(),
            &[
                "server_error",
                "internal_error",
                "service_unavailable",
                "overloaded",
                "model_overloaded",
                "rate_limit_exceeded",
                "slow_down",
                "insufficient_quota",
                "invalid_api_key",
                "model_not_found",
                "context_length_exceeded",
                "unsupported_parameter",
                "invalid_json_schema",
                "content_policy_violation",
            ],
        );
        event["error_param"] = known(
            error.param.as_deref(),
            &[
                "model",
                "response_format",
                "messages",
                "temperature",
                "max_tokens",
                "max_completion_tokens",
            ],
        );
        event["message_hint"] = json!(error.message.as_deref().map(message_hint));
    } else {
        event["body"] = json!(if body.is_empty() {
            "empty"
        } else {
            "unrecognized"
        });
    }
    event
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguishes_slow_down_from_overload_without_copying_the_message() {
        let mut headers = HeaderMap::new();
        headers.insert("x-ratelimit-remaining-tokens", "0".parse().unwrap());
        headers.insert("x-should-retry", "false".parse().unwrap());
        let event = diagnostic(
            "local", 2, StatusCode::SERVICE_UNAVAILABLE, &headers,
            br#"{"error":{"type":"server_error","code":null,"message":"Please slow down. Rate limit for private-org."}}"#,
        );
        assert_eq!(event["message_hint"], "slow down");
        assert_eq!(event["attempt"], 2);
        assert_eq!(event["remaining_tokens"], 0);
        assert_eq!(event["should_retry"], false);
        assert!(!event.to_string().contains("private-org"));
    }

    #[test]
    fn rejects_echoed_fields_headers_and_nonstandard_bodies() {
        let mut headers = HeaderMap::new();
        headers.insert("x-request-id", "req_private-input".parse().unwrap());
        headers.insert("retry-after", "private-key".parse().unwrap());
        headers.insert("x-should-retry", "private-input".parse().unwrap());
        let log = |body: &[u8]| diagnostic("local", 1, StatusCode::BAD_REQUEST, &headers, body);
        let event = log(br#"{"error":{"message":"private-input","code":"private-key","type":"private-input","param":"private-input","extra":"private-input"}}"#);
        assert_eq!(
            event,
            json!({"event":"openai_error","request_id":"local","attempt":1,
            "status":400,"error_code":"other","error_type":"other","error_param":"other","message_hint":"other"})
        );
        assert_eq!(log(b"private-input")["body"], "unrecognized");
        assert_eq!(log(&[b'x'; 16385])["body"], "oversize");
        assert_eq!(log(b"")["body"], "empty");
    }
}
