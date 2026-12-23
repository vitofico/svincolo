//! Real listener and synthetic provider. Usage must not change raw wire bytes.
use axum::{
    Router,
    body::{Body, Bytes},
    http::Response,
};
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use std::{
    fs,
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

const JSON: &str = r#"{"id":"private-reply","usage":{"prompt_tokens":12,"completion_tokens":3,"prompt_tokens_details":{"cached_tokens":2,"cache_write_tokens":1}}}"#;
const SSE: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"private-reply\"}}],\"usage\":null}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n";
const NO_USAGE: &str = "data: {\"usage\":null}\n\ndata: [DONE]\n\n";
const CANCEL: &str = "data: {\"usage\":null}\n\n";

struct RouterProcess(Child);
impl Drop for RouterProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn observe_chat_and_repairs_without_rewriting_streams() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock.local_addr().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let app = Router::new().fallback(move |bytes: Bytes| {
        let n = observed.fetch_add(1, Ordering::SeqCst);
        async move {
            let input: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(input["model"], "pin");
            let mut response = Response::builder().header(
                "content-type",
                if (1..=3).contains(&n) {
                    "text/event-stream"
                } else {
                    "application/json"
                },
            );
            let body = match n {
                0 => Body::from(JSON),
                1 => Body::from(SSE),
                2 => Body::from(NO_USAGE),
                3 => Body::from_stream(
                    stream::once(async {
                        Ok::<_, std::io::Error>(Bytes::from_static(CANCEL.as_bytes()))
                    })
                    .chain(stream::pending()),
                ),
                4 => {
                    assert!(input.get("response_format").is_some());
                    response = response.status(400);
                    Body::from(
                        r#"{"error":{"type":"invalid_request_error","param":"response_format"}}"#,
                    )
                }
                5 | 6 => {
                    assert!(input.get("response_format").is_none());
                    Body::from(
                        json!({"id":"abc","model":"pin","choices":[{"finish_reason":"stop",
                        "message":{"content":if n==5{"invalid"}else{"{}"}}}],
                        "usage":{"prompt_tokens":60,"completion_tokens":n}})
                        .to_string(),
                    )
                }
                7 => {
                    response = response.status(503)
                        .header("x-request-id", "req_0123456789abcdef0123456789abcdef")
                        .header("retry-after", "3")
                        .header("x-ratelimit-remaining-requests", "9999")
                        .header("x-should-retry", "true")
                        .header("x-private", "private-header");
                    Body::from(r#"{"error":{"type":"server_error","code":"overloaded","param":null,"message":"Overloaded: private-input synthetic-only","details":"private-extra"}}"#)
                }
                _ => panic!("unexpected provider request"),
            };
            response.body(body).unwrap()
        }
    });
    let server = tokio::spawn(async move { axum::serve(mock, app).await.unwrap() });
    let tmp = tempfile::tempdir().unwrap();
    let conf = tmp.path().join("router.toml");
    let events = tmp.path().join("events");
    let stderr = tmp.path().join("stderr");
    fs::write(tmp.path().join("key"), "synthetic-only").unwrap();
    fs::write(
        &conf,
        format!(
            r#"
version=1
[server]
listen="127.0.0.1:0"
[[upstream]]
name="test"
provider="openai"
kind="openai"
base_url="http://{mock_addr}/v1"
key_file="key"
[[route]]
name="raw"
locality="local"
upstream="test"
upstream_model="pin"
surfaces={{chat="raw"}}
[[route]]
name="managed"
locality="local"
upstream="test"
upstream_model="pin"
surfaces={{chat="managed"}}
validation_retries=1
"#
        ),
    )
    .unwrap();
    let mut router = RouterProcess(
        Command::new(env!("CARGO_BIN_EXE_svincolo"))
            .env_remove("SVINCOLO_SPEND_DIR")
            .env_remove("SVINCOLO_EXTRA_CA")
            .args(["serve", "--config"])
            .arg(&conf)
            .stdout(Stdio::from(fs::File::create(&events).unwrap()))
            .stderr(Stdio::from(fs::File::create(&stderr).unwrap()))
            .spawn()
            .unwrap(),
    );
    let addr = timeout(Duration::from_secs(8), async {
        loop {
            let log = fs::read_to_string(&stderr).unwrap();
            if let Some(addr) = log
                .lines()
                .find_map(|line| line.strip_prefix("svincolo: listening on "))
                && addr.parse::<std::net::SocketAddr>().is_ok()
            {
                break addr.to_owned();
            }
            assert!(
                router.0.try_wait().unwrap().is_none(),
                "router failed to start, {log}"
            );
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let post = |request: Value| {
        client
            .post(format!("http://{addr}/v1/chat/completions"))
            .header("Content-Type", "application/json")
            .body(request.to_string())
            .send()
    };
    let mut ids = Vec::new();
    for (index, expected) in [JSON, SSE, NO_USAGE, CANCEL].iter().enumerate() {
        let mut reply=post(json!({"model":"raw","messages":[{"role":"user","content":"private-input"}],"stream":index!=0})).await.unwrap();
        assert_eq!(reply.status(), 200);
        ids.push(
            reply.headers()["x-svincolo-request-id"]
                .to_str()
                .unwrap()
                .to_string(),
        );
        if index == 3 {
            assert_eq!(reply.chunk().await.unwrap().unwrap(), expected.as_bytes());
            drop(reply);
        } else {
            assert_eq!(reply.bytes().await.unwrap(), expected.as_bytes());
        }
    }
    let bad = post(json!({"model":"managed","max_tokens":10,"max_completion_tokens":20}))
        .await
        .unwrap();
    assert_eq!(bad.status(), 415);
    let error: Value = serde_json::from_slice(&bad.bytes().await.unwrap()).unwrap();
    assert_eq!(error["error"]["param"], "max_completion_tokens");
    let reply=post(json!({"model":"managed","messages":[{"role":"user","content":"private-input"}],
        "response_format":{"type":"json_schema","json_schema":{"schema":{"type":"object","properties":{},"additionalProperties":false}}}})).await.unwrap();
    assert_eq!(reply.status(), 200);
    assert_eq!(reply.headers()["x-svincolo-attempts"], "3");
    assert_eq!(calls.load(Ordering::SeqCst), 7);
    let usage = timeout(Duration::from_secs(5), async {
        loop {
            let lines = fs::read_to_string(&events).unwrap();
            assert!(!lines.contains("private-"));
            let records = lines
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .filter(|row| {
                    matches!(
                        row["event"].as_str(),
                        Some("native_usage" | "managed_chat_usage")
                    )
                })
                .collect::<Vec<_>>();
            if records.len() >= 5 {
                break records;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(usage.len(), 5);
    for (index, id) in ids.iter().enumerate() {
        let row = usage.iter().find(|row| row["request_id"] == *id).unwrap();
        assert_eq!(row["route"], "raw");
        assert_eq!(row["route_revision"].as_str().unwrap().len(), 64);
        assert_eq!(row["surface"], "chat");
        assert_eq!(row["attempts"], 1);
        assert_eq!(row["known_attempts"], u8::from(index < 2));
        if index == 0 {
            assert_eq!(row["input_tokens"], 9);
        }
    }
    let managed = usage
        .iter()
        .find(|row| row["event"] == "managed_chat_usage")
        .unwrap();
    assert_eq!(managed["input_tokens"], 120);
    assert_eq!(managed["known_attempts"], 2);
    let attempts = managed["attempt_usage"].as_array().unwrap();
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0]["mode"], "native");
    assert!(attempts[0].get("input_tokens").is_none());
    for row in &attempts[1..] {
        assert_eq!(row["input_tokens"], 60);
        assert_eq!(row["mode"], "prompt");
        assert!(row["timestamp_s"].is_u64());
    }
    let failure =
        post(json!({"model":"managed","messages":[{"role":"user","content":"private-input"}]}))
            .await
            .unwrap();
    assert_eq!(failure.status(), 503);
    assert_eq!(failure.headers()["x-svincolo-origin"], "upstream");
    let id = failure.headers()["x-svincolo-request-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let wire = failure.text().await.unwrap();
    assert!(wire.contains("private-input"));
    assert!(!wire.contains("synthetic-only"));
    let lines = fs::read_to_string(&events).unwrap();
    for output in [&lines, &fs::read_to_string(&stderr).unwrap()] {
        assert!(!output.contains("private-"));
        assert!(!output.contains("synthetic-only"));
    }
    let errors: Vec<_> = lines
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|row| row["event"] == "openai_error")
        .collect();
    assert_eq!(errors.len(), 2);
    assert_eq!(errors[0]["status"], 400);
    assert_eq!(errors[0]["error_param"], "response_format");
    assert_eq!(errors[0]["request_id"], managed["request_id"]);
    assert_eq!(
        errors[1],
        json!({
            "event":"openai_error", "request_id":id, "attempt":1, "status":503,
            "openai_request_id":"req_0123456789abcdef0123456789abcdef",
            "retry_after_s":3, "should_retry":true, "remaining_requests":9999,
            "error_type":"server_error", "error_code":"overloaded",
            "error_param":null, "message_hint":"overloaded"
        })
    );
    server.abort();
}
