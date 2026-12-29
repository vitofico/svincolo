//! What the failure events of all providers have in common. A provider can echo
//! request data in any error field. Never serialize its JSON, free text or
//! arbitrary headers into diagnostics.
use axum::http::{HeaderMap, StatusCode};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

pub(super) type Describe = fn(&str, u8, StatusCode, &HeaderMap, &[u8]) -> Value;

pub(super) fn known(field: Option<&str>, names: &[&str]) -> Value {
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

pub(super) fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

/// Starts an event with the numeric headers that are present.
pub(super) fn event(
    name: &str,
    request_id: &str,
    attempt: u8,
    status: StatusCode,
    headers: &HeaderMap,
    numbers: &[(&str, &str)],
) -> Value {
    let mut event = json!({
        "event": name, "request_id": request_id, "attempt": attempt,
        "status": status.as_u16(),
    });
    for (name, field) in numbers {
        if let Some(n) = header(headers, name).and_then(|s| s.parse::<u32>().ok()) {
            event[field] = json!(n);
        }
    }
    if let Some(retry) = header(headers, "x-should-retry").and_then(|s| s.parse::<bool>().ok()) {
        event["should_retry"] = json!(retry);
    }
    event
}

/// Reads the error, or labels a body that cannot be read.
pub(super) fn parse<T: DeserializeOwned>(event: &mut Value, body: &[u8]) -> Option<T> {
    // Bound extra parsing separately from the transport's error-body limit.
    let label = if body.len() > 16 * 1024 {
        "oversize"
    } else {
        match serde_json::from_slice(body) {
            Ok(error) => return Some(error),
            Err(_) if body.is_empty() => "empty",
            Err(_) => "unrecognized",
        }
    };
    event["body"] = json!(label);
    None
}
