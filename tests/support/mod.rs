//! Shared child lifecycle for the loopback integration suites.
use std::{
    fs,
    process::{Child, Command},
    time::Duration,
};

use serde_json::Value;
use tempfile::TempDir;
use tokio::{
    task::JoinHandle,
    time::{sleep, timeout},
};

pub const WAIT: Duration = Duration::from_secs(5);

pub struct Gateway {
    child: Child,
    mock: JoinHandle<()>,
    pub directory: TempDir,
    pub client: reqwest::Client,
    pub base_url: String,
}

impl Gateway {
    /// Append suite-specific server options and provider routing to the shared
    /// ephemeral listener. Only suites with a local limits file use a ledger.
    pub async fn start(directory: TempDir, settings: String, mock: JoinHandle<()>) -> Self {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(WAIT)
            .build()
            .unwrap();
        let dir = directory.path();
        let config = dir.join("svincolo.toml");
        fs::write(
            &config,
            format!("version = 1\n[server]\nlisten = \"127.0.0.1:0\"\n{settings}"),
        )
        .unwrap();
        let stderr = dir.join("router.stderr");
        let mut command = Command::new(env!("CARGO_BIN_EXE_svincolo"));
        command
            .args(["serve", "--config"])
            .arg(config)
            .stdout(fs::File::create(dir.join("router.log")).unwrap())
            .stderr(fs::File::create(&stderr).unwrap())
            .env_remove("SVINCOLO_STATUS_FILE")
            .env_remove("SVINCOLO_METRICS_FILE")
            .env_remove("SVINCOLO_EXTRA_CA")
            .env_remove("SVINCOLO_SPEND_DIR");
        if dir.join("limits.json").exists() {
            command.env("SVINCOLO_SPEND_DIR", dir);
        }
        // Take ownership before the first await so timeouts and test panics
        // both reap the child. Files keep draining even after readiness.
        let mut gateway = Self {
            child: command.spawn().unwrap(),
            mock,
            client,
            directory,
            base_url: String::new(),
        };
        timeout(WAIT, async {
            loop {
                let log = tokio::fs::read_to_string(&stderr).await.unwrap();
                if let Some(status) = gateway.child.try_wait().unwrap() {
                    panic!("Svincolo exited during startup: {status}: {log}");
                }
                if let Some((line, _)) = log.split_once('\n') {
                    let address = line
                        .trim()
                        .strip_prefix("svincolo: listening on ")
                        .unwrap_or_else(|| panic!("Svincolo startup failed: {log}"));
                    gateway.base_url = format!("http://{address}");
                    let ready = gateway
                        .client
                        .get(format!("{}/readyz", gateway.base_url))
                        .send()
                        .await
                        .unwrap();
                    assert_eq!(ready.status(), reqwest::StatusCode::OK);
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Svincolo did not become ready");
        gateway
    }

    pub fn events(&self, kind: &str) -> Vec<Value> {
        let log = fs::read_to_string(self.directory.path().join("router.log")).unwrap();
        log.lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|event| event["event"] == kind)
            .collect()
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.mock.abort();
    }
}
