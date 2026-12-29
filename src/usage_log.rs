//! Emission is tied to the lifetime of a dispatch, including cancellation.
use crate::{
    config::{Caller, Route, Surface},
    managed,
    native_usage::{NativeUsage, Units},
    state::{Capacity, Reservation},
};
use axum::{http::header, response::Response};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

pub struct UsageIdentity {
    ticket: crate::output::Ticket,
    request_id: String,
    caller: String,
    provider: String,
    upstream_model: String,
    route: String,
    revision: String,
    region: Option<String>,
    service_tier: Option<String>,
}

fn write_units(event: &mut Value, units: Units) {
    let Value::Object(tokens) = json!(units.tokens) else {
        unreachable!()
    };
    event
        .as_object_mut()
        .expect("usage event object")
        .extend(tokens);
    if let Some(tier) = units.service_tier {
        event["service_tier"] = tier.into();
    }
    if let Some(cache) = units.cache_creation {
        event["cache_creation_5m_input_tokens"] = cache.ephemeral_5m_input_tokens.into();
        event["cache_creation_1h_input_tokens"] = cache.ephemeral_1h_input_tokens.into();
    }
    for (name, value) in [
        ("audio_input_tokens", units.audio_input_tokens),
        ("audio_duration_ms", units.audio_duration_ms),
        ("image_input_tokens", units.image_input_tokens),
        ("image_output_tokens", units.image_output_tokens),
    ] {
        if let Some(value) = value {
            event[name] = value.into();
        }
    }
}

impl UsageIdentity {
    pub fn new(
        request_id: &str,
        caller: Option<&Caller>,
        route: &Route,
        name: &str,
        ticket: crate::output::Ticket,
    ) -> Self {
        Self {
            ticket,
            request_id: request_id.to_owned(),
            caller: caller.map_or("anonymous", |c| c.name.as_str()).to_owned(),
            provider: route.upstream.provider.clone(),
            upstream_model: route.upstream_model.clone(),
            route: name.to_owned(),
            revision: route.revision.clone(),
            region: route.region.clone(),
            service_tier: route.service_tier.clone(),
        }
    }

    fn event(
        &self,
        surface: Surface,
        attempts: u8,
        known: u8,
        units: Units,
        managed: bool,
    ) -> Value {
        let mut event = json!({
            "schema_version":2,
            "event":if managed {"managed_chat_usage"} else {"native_usage"},
            "surface":surface.as_str(),
            "timestamp_s":SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs(),
            "request_id":self.request_id, "caller":self.caller,
            "provider":self.provider, "upstream_model":self.upstream_model,
            "route":self.route, "route_revision":self.revision,
            "attempts":attempts, "known_attempts":known,
        });
        if let Some(region) = &self.region {
            event["region"] = region.as_str().into();
        }
        if let Some(tier) = &self.service_tier {
            event["service_tier"] = tier.as_str().into();
        }
        write_units(&mut event, units);
        event
    }
}

fn emit(ticket: crate::output::Ticket, event: Value, attempts: u8, known: u8) {
    crate::telemetry::usage(attempts, known);
    crate::output::account(ticket, event);
}

pub struct ManagedUsageEvent {
    pub identity: UsageIdentity,
    pub report: managed::Report,
}

impl ManagedUsageEvent {
    fn event(&self) -> Value {
        let report = &self.report;
        let mut event = self.identity.event(
            Surface::Chat,
            report.attempts,
            report.known_attempts,
            report.usage.into(),
            true,
        );
        event["attempt_usage"] = Value::Array(
            (0..usize::from(report.attempts))
                .map(|index| {
                    let attempt = report.attempt(index);
                    let mut item = json!({"timestamp_s":attempt.timestamp_s,"mode":attempt.mode});
                    if let Some(units) = attempt.units {
                        write_units(&mut item, units);
                    }
                    item
                })
                .collect(),
        );
        event
    }
}

impl Drop for ManagedUsageEvent {
    fn drop(&mut self) {
        if self.report.attempts != 0 {
            emit(
                self.identity.ticket.take(),
                self.event(),
                self.report.attempts,
                self.report.known_attempts,
            );
        }
    }
}

#[derive(Default)]
struct ImageMetadata {
    size: Option<String>,
    quality: Option<&'static str>,
    count: Option<u64>,
}

pub struct NativeUsageEvent {
    identity: UsageIdentity,
    surface: Surface,
    pub attempts: u8,
    observer: Option<(NativeUsage, Reservation)>,
    observation_limit: usize,
    remaining: Option<u64>,
    usage: Option<Units>,
    uploaded_ms: Option<u64>,
    complete_transcript: bool,
    failed: bool,
    image: ImageMetadata,
    unobserved: Option<&'static str>,
}

impl NativeUsageEvent {
    pub fn new(identity: UsageIdentity, surface: Surface, uploaded_ms: Option<u64>) -> Self {
        Self {
            identity,
            surface,
            attempts: 0,
            observer: None,
            observation_limit: 0,
            remaining: None,
            usage: None,
            uploaded_ms,
            complete_transcript: false,
            failed: false,
            image: ImageMetadata::default(),
            unobserved: None,
        }
    }

    pub fn with_request(mut self, body: &[u8]) -> Self {
        if self.surface == Surface::Images {
            #[derive(Deserialize)]
            struct Options {
                size: Option<String>,
                quality: Option<String>,
            }
            // Never forward arbitrary strings from the request into usage logs.
            if let Ok(options) = serde_json::from_slice::<Options>(body) {
                self.image.size = options.size.filter(|size| {
                    size.split_once('x').is_some_and(|(x, y)| {
                        [x, y].into_iter().all(|n| {
                            !n.is_empty() && n.len() <= 5 && n.bytes().all(|b| b.is_ascii_digit())
                        })
                    })
                });
                self.image.quality = ["standard", "hd", "low", "medium", "high"]
                    .into_iter()
                    .find(|q| Some(*q) == options.quality.as_deref());
            }
        }
        self
    }

    pub fn observe(&mut self, response: &Response, budget: &Arc<Capacity>, limit: usize) {
        let headers = response.headers();
        if !response.status().is_success() {
            self.unobserved = Some("provider_status");
            return;
        }
        if headers
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .any(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"))
        {
            self.unobserved = Some("content_encoding");
            return;
        }
        let content_type = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        self.remaining = headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok()?.parse().ok());
        let mut observer = NativeUsage::new(self.surface, content_type);
        let Some(required) = observer.reservation(self.remaining) else {
            self.unobserved = Some("format_or_length");
            return;
        };
        self.observation_limit = limit.min(8 * 1024 * 1024);
        let Some(permit) = budget.reserve(required, self.observation_limit) else {
            self.unobserved = Some("observation_budget");
            return;
        };
        self.observer = Some((observer, permit));
    }

    pub fn feed(&mut self, bytes: &[u8]) {
        if let Some(remaining) = self.remaining {
            let Some(left) = remaining.checked_sub(bytes.len() as u64) else {
                self.observer = None;
                self.usage = None;
                self.image.count = None;
                self.complete_transcript = false;
                self.unobserved = Some("length_mismatch");
                return;
            };
            self.remaining = Some(left);
        }
        if let Some((observer, permit)) = &mut self.observer {
            observer.feed(bytes);
            let held = observer.held();
            if held > permit.size() && !permit.grow_to(held, self.observation_limit) {
                self.failed = observer.stream_failed();
                self.observer = None;
                self.unobserved = Some("observation_budget");
                return;
            }
            // Hyper may release a fixed-length response after the last frame.
            if self.remaining == Some(0) {
                self.finish();
            }
        }
    }

    pub fn stream_failed(&self) -> bool {
        self.failed
            || self
                .observer
                .as_ref()
                .is_some_and(|(o, _)| o.stream_failed())
    }

    pub fn finish(&mut self) {
        if let Some((mut observer, _permit)) = self.observer.take() {
            self.failed = observer.stream_failed();
            if self.remaining.is_some_and(|n| n != 0) {
                self.unobserved = Some("length_mismatch");
                return;
            }
            self.usage = observer.finish();
            if self.uploaded_ms.is_some()
                && self.usage.is_none_or(|u| u.audio_duration_ms.is_none())
            {
                self.complete_transcript = observer.has_transcript();
            }
            if self.surface == Surface::Images && self.usage.is_none() {
                self.image.count = observer.image_count();
            }
            if self.usage.is_none() && !self.complete_transcript && self.image.count.is_none() {
                self.unobserved = Some(observer.reason(true));
            }
        }
    }

    fn event(&self) -> (Value, u8) {
        let usage = self
            .usage
            .or_else(|| self.observer.as_ref().and_then(|(o, _)| o.terminal()));
        let uploaded = self.uploaded_ms.filter(|_| self.complete_transcript);
        let known = u8::from(usage.is_some() || uploaded.is_some());
        let mut event = self.identity.event(
            self.surface,
            self.attempts,
            known,
            usage.unwrap_or_default(),
            false,
        );
        if let Some(duration) = uploaded {
            event["uploaded_audio_duration_ms"] = duration.into();
        }
        if let Some(count) = self.image.count {
            event["image_count"] = count.into();
            if let Some(size) = &self.image.size {
                event["image_size"] = size.as_str().into();
            }
            if let Some(quality) = self.image.quality {
                event["image_quality"] = quality.into();
            }
        }
        // Only a body that was cut still has its observer here.
        let unfinished = self.observer.as_ref().filter(|_| known == 0);
        if let Some(reason) = self
            .unobserved
            .or_else(|| unfinished.map(|(observer, _)| observer.reason(false)))
        {
            event["observation_skipped"] = reason.into();
        }
        (event, known)
    }
}

impl Drop for NativeUsageEvent {
    fn drop(&mut self) {
        if self.attempts != 0 {
            let (event, known) = self.event();
            emit(self.identity.ticket.take(), event, self.attempts, known);
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn escaped_image_quality() {
        let data = br#"{"data":[{"url":"url-1"}]}"#;
        for request in [
            br#"{"size":"1024x1536","quality":"high"}"#.as_slice(),
            br#"{"size":"1024x1536","quality":"h\u0069gh"}"#.as_slice(),
        ] {
            let mut event =
                NativeUsageEvent::new(identity(), Surface::Images, None).with_request(request);
            event.observe(&response(data.len()), &Arc::new(Capacity::default()), 4096);
            event.feed(data);
            let (log, _) = event.event();
            assert_eq!(log["image_count"], 1);
            assert_eq!(log["image_quality"], "high");
            assert_eq!(log["image_size"], "1024x1536");
        }
    }
    use super::*;
    use axum::body::Body;

    fn identity() -> UsageIdentity {
        UsageIdentity {
            ticket: None,
            request_id: "id".into(),
            caller: "caller".into(),
            provider: "provider".into(),
            route: "writing".into(),
            revision: "a".repeat(64),
            upstream_model: "pin".into(),
            service_tier: Some("default".into()),
            region: Some("eu".into()),
        }
    }

    fn response(length: usize) -> Response {
        Response::builder()
            .header("content-type", "application/json")
            .header("content-length", length)
            .body(Body::empty())
            .unwrap()
    }

    #[test]
    fn simultaneous_small_observations_share_the_budget_and_release_it() {
        let body =
            br#"{"usage":{"prompt_tokens":3,"completion_tokens":5},"service_tier":"priority"}"#;
        let budget = Arc::new(Capacity::default());
        let exact = 16 * body.len();
        let response = response(body.len());
        let mut events = Vec::new();
        for _ in 0..16 {
            let mut event = NativeUsageEvent::new(identity(), Surface::Chat, None);
            event.observe(&response, &budget, exact);
            assert!(event.observer.is_some());
            events.push(event);
        }
        let mut extra = NativeUsageEvent::new(identity(), Surface::Chat, None);
        extra.observe(&response, &budget, exact);
        assert_eq!(extra.event().0["observation_skipped"], "observation_budget");
        for mut event in events {
            event.feed(&body[..2]);
            event.feed(&body[2..]);
            let (logged, known) = event.event();
            assert_eq!(logged["event"], "native_usage");
            assert_eq!(logged["surface"], "chat");
            assert_eq!(known, 1);
            assert_eq!(logged["service_tier"], "priority");
            assert_eq!(logged["region"], "eu");
            assert_eq!(logged["route"], "writing");
            assert_eq!(logged["route_revision"], "a".repeat(64));
        }
        assert!(budget.reserve(exact, exact).is_some());
        let mut invalid = NativeUsageEvent::new(identity(), Surface::Chat, None);
        invalid.observe(&response, &budget, exact);
        invalid.feed(&vec![0; body.len() + 1]);
        assert_eq!(invalid.event().1, 0);
        assert!(budget.reserve(exact, exact).is_some());
    }

    fn typed(kind: &str) -> Response {
        Response::builder()
            .header("content-type", kind)
            .body(Body::empty())
            .unwrap()
    }

    #[test]
    fn streams_share_the_budget_by_what_they_hold() {
        const STREAM: &str = concat!(
            "data: {\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":5}}\n\n",
            "data: [DONE]\n\n"
        );
        let budget = Arc::new(Capacity::default());
        let limit = 512 * 1024;
        let open = || {
            let mut event = NativeUsageEvent::new(identity(), Surface::Chat, None);
            event.observe(&typed("text/event-stream"), &budget, limit);
            event
        };
        let mut events = (0..12).map(|_| open()).collect::<Vec<_>>();
        for event in &mut events {
            event.feed(&STREAM.as_bytes()[..20]);
        }
        // A long event takes more of the budget, and only while it is read.
        let before = budget.used();
        let mut long = open();
        long.feed(format!("data: [{}0]", "0,".repeat(50 * 1024)).as_bytes());
        assert!(budget.used() >= before + 100 * 1024);
        let mut refused = open();
        refused.feed(format!("data: [{}0]", "0,".repeat(200 * 1024)).as_bytes());
        assert!(budget.used() <= limit);
        let reason = refused.event().0["observation_skipped"].clone();
        assert_eq!(reason, "observation_budget");
        drop((long, refused));
        assert_eq!(budget.used(), before);
        for mut event in events {
            event.feed(&STREAM.as_bytes()[20..]);
            assert_eq!(event.event().1, 1);
        }
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn plain_and_subtitle_transcripts_use_the_uploaded_duration() {
        for kind in [
            "text/plain; charset=utf-8",
            "text/vtt",
            "application/x-subrip",
        ] {
            for (data, ended, known) in [("hello\n", true, 1), ("", true, 0), ("hel", false, 0)] {
                let mut event =
                    NativeUsageEvent::new(identity(), Surface::Transcriptions, Some(1200));
                event.observe(&typed(kind), &Arc::new(Capacity::default()), 0);
                event.feed(data.as_bytes());
                if ended {
                    event.finish();
                }
                let (logged, n) = event.event();
                assert_eq!(n, known, "{kind} {data}");
                let duration = logged.get("uploaded_audio_duration_ms");
                assert_eq!(duration, (known == 1).then_some(&json!(1200)));
                assert_eq!(logged.get("observation_skipped").is_some(), known == 0);
            }
        }
        // Text on another surface is not a transcript.
        let mut event = NativeUsageEvent::new(identity(), Surface::Chat, None);
        event.observe(&typed("text/plain"), &Arc::new(Capacity::default()), 4096);
        assert_eq!(event.event().0["observation_skipped"], "format_or_length");
    }

    #[test]
    fn flat_images_only_count_complete_observed_output_without_tokens() {
        let request = br#"{"size":"1024x1536","quality":"high","n":7,"prompt":"do-not-log"}"#;
        for (data, count, known) in [
            (
                r#"{"data":[{"url":"url-1"},{"b64_json":"test"}]}"#,
                Some(2),
                0,
            ),
            (r#"{"data":[{"url":"u?a=1\u0026b=2"}]}"#, Some(1), 0),
            (r#"{"data":[{"url":"https:\/\/u"}]}"#, Some(1), 0),
            (r#"{"data":[{"url":"","b64_json":null}]}"#, None, 0),
            (r#"{"data":[{"url":"url-1"},{}]}"#, None, 0),
            (
                r#"{"data":[{"url":"url-1"}],"usage":{"input_tokens":5,"output_tokens":6}}"#,
                None,
                1,
            ),
            (r#"{"data":[{"url":"url-1"}],"usage":{}}"#, None, 0),
            (r#"{"data":[]}"#, None, 0),
        ] {
            let mut event =
                NativeUsageEvent::new(identity(), Surface::Images, None).with_request(request);
            event.observe(&response(data.len()), &Arc::new(Capacity::default()), 4096);
            event.feed(data.as_bytes());
            let (logged, n) = event.event();
            assert_eq!(logged["image_count"], json!(count));
            assert_eq!(n, known);
            assert_eq!(
                logged.get("observation_skipped").is_none(),
                count.is_some() || known == 1
            );
            if count.is_some() {
                assert_eq!(logged["image_size"], "1024x1536");
                assert_eq!(logged["image_quality"], "high");
            }
            assert!(!logged.to_string().contains("do-not-log"));
        }
    }

    #[test]
    fn names_why_an_inspected_answer_has_no_usage() {
        let large = format!(r#"{{"output":[{}0]}}"#, "0,".repeat(300 * 1024));
        let reason = |kind: &str, data: &str, ended: bool| {
            let response = Response::builder()
                .header("content-type", kind)
                .body(Body::empty())
                .unwrap();
            let mut event = NativeUsageEvent::new(identity(), Surface::Chat, None);
            event.observe(&response, &Arc::new(Capacity::default()), 8 * 1024 * 1024);
            event.feed(data.as_bytes());
            if ended {
                event.finish();
            }
            event.event().0["observation_skipped"].clone()
        };
        const JSON: &str = "application/json";
        const SSE: &str = "text/event-stream";
        let good = r#"{"usage":{"prompt_tokens":3,"completion_tokens":5}}"#;
        let bad = r#"{"usage":{"prompt_tokens":3}}"#;
        let none = r#"{"usage":null}"#;
        let stream = |chunk: &str| format!("data: {chunk}\n\ndata: [DONE]\n\n");
        for (kind, data, ended, expected) in [
            (JSON, good, true, Value::Null),
            (JSON, bad, true, "invalid_usage".into()),
            (JSON, none, true, "not_reported".into()),
            (JSON, &large, true, "too_large".into()),
            (JSON, &good[..9], false, "incomplete_stream".into()),
            (SSE, &stream(good), true, Value::Null),
            (SSE, &stream(bad), true, "invalid_usage".into()),
            (SSE, &stream(none), true, "not_reported".into()),
            (SSE, &stream(&large), true, "too_large".into()),
            (SSE, "data: {}\n\n", true, "incomplete_stream".into()),
        ] {
            let shown = &data[..data.len().min(60)];
            assert_eq!(reason(kind, data, ended), expected, "{kind} {shown}");
        }
    }
}
