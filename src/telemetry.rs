//! Optional, process-local operational output. No HTTP listener or identifiers
//! in metric labels. Only publish whole files with a rename in the same directory.
use serde_json::json;
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

static ATTEMPTS: AtomicU64 = AtomicU64::new(0);
static UNKNOWN: AtomicU64 = AtomicU64::new(0);
/// By fault code. Those are constants, so the number of series is fixed.
static REJECTED: Mutex<BTreeMap<&str, u64>> = Mutex::new(BTreeMap::new());
static COMPLETED: AtomicU64 = AtomicU64::new(0);
static INTERRUPTED: AtomicU64 = AtomicU64::new(0);
static FIRST_BYTE_US: AtomicU64 = AtomicU64::new(0);
static FIRST_BYTE_COUNT: AtomicU64 = AtomicU64::new(0);
pub static CONNECTIONS: AtomicU64 = AtomicU64::new(0);
pub static CONNECTIONS_REFUSED: AtomicU64 = AtomicU64::new(0);

/// Lets one line through per minute where clients decide how many there are.
pub struct Throttle(Mutex<(Option<Instant>, u64)>);
impl Throttle {
    pub const fn new() -> Self {
        Self(Mutex::new((None, 0)))
    }
    /// The number of lines held back since the last one, if one may pass now.
    pub fn pass(&self, now: Instant) -> Option<u64> {
        let (last, held) = &mut *self.0.lock().unwrap();
        if last.is_some_and(|at| now.duration_since(at) < Duration::from_secs(60)) {
            *held += 1;
            return None;
        }
        *last = Some(now);
        Some(std::mem::take(held))
    }
}

/// What fails at the moment, so that a lasting fault and its end are each
/// logged once.
pub struct Faults<T>(Mutex<BTreeMap<String, T>>);
impl<T: PartialEq + Copy> Faults<T> {
    pub const fn new() -> Self {
        Self(Mutex::new(BTreeMap::new()))
    }
    /// Records the state of a subject and tells whether it is news.
    pub fn set(&self, subject: &str, fault: Option<T>) -> bool {
        let mut faults = self.0.lock().unwrap();
        match fault {
            Some(fault) => faults.insert(subject.to_owned(), fault) != Some(fault),
            None => faults.remove(subject).is_some(),
        }
    }
}

pub fn usage(attempts: u8, known: u8) {
    UNKNOWN.fetch_add(u64::from(attempts.saturating_sub(known)), Relaxed);
}
pub fn attempt() {
    ATTEMPTS.fetch_add(1, Relaxed);
}
pub fn rejected(code: &'static str) {
    *REJECTED.lock().unwrap().entry(code).or_default() += 1;
}

async fn publish(path: &Path, bytes: &[u8]) -> bool {
    static FAULTS: Faults<io::ErrorKind> = Faults::new();
    let Some(filename) = path.file_name() else {
        return false;
    };
    let temp = path.with_file_name(format!(
        ".{}.{}.tmp",
        filename.to_string_lossy(),
        std::process::id()
    ));
    let result = async {
        tokio::fs::write(&temp, bytes).await?;
        tokio::fs::rename(&temp, path).await
    }
    .await;
    let fault = result.err().map(|error| error.kind());
    if FAULTS.set(&path.to_string_lossy(), fault) {
        let path = path.display();
        match fault {
            Some(kind) => {
                eprintln!("svincolo: operational snapshot unavailable: {path} ({kind})");
            }
            None => eprintln!("svincolo: operational snapshot written again: {path}"),
        }
    }
    fault.is_none()
}

pub async fn metrics(path: &Path, gauges: &[(&str, usize)], durable: &str) {
    let mut text = String::new();
    for (name, value) in gauges {
        text.push_str(&format!("svincolo_{name} {value}\n"));
    }
    let rejected = REJECTED.lock().unwrap().clone();
    for (name, value) in [
        ("connections", CONNECTIONS.load(Relaxed)),
        (
            "connections_refused_total",
            CONNECTIONS_REFUSED.load(Relaxed),
        ),
        ("log_dropped_total", crate::output::DROPPED.load(Relaxed)),
        ("log_refused_total", crate::output::REFUSED.load(Relaxed)),
        (
            "log_write_errors_total",
            crate::output::FAILED.load(Relaxed),
        ),
        ("attempts_total", ATTEMPTS.load(Relaxed)),
        ("unknown_usage_total", UNKNOWN.load(Relaxed)),
        ("rejections_total", rejected.values().sum()),
        ("responses_completed_total", COMPLETED.load(Relaxed)),
        ("responses_interrupted_total", INTERRUPTED.load(Relaxed)),
        ("first_byte_microseconds_sum", FIRST_BYTE_US.load(Relaxed)),
        (
            "first_byte_microseconds_count",
            FIRST_BYTE_COUNT.load(Relaxed),
        ),
    ] {
        text.push_str(&format!("svincolo_{name} {value}\n"));
    }
    for (code, value) in rejected {
        text.push_str(&format!(
            "svincolo_rejections_by_code_total{{code=\"{code}\"}} {value}\n"
        ));
    }
    text.push_str(durable);
    publish(path, text.as_bytes()).await;
}

fn epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
pub struct ReloadStatus {
    path: Option<PathBuf>,
    applied: Option<String>,
    last_success: u64,
    rejected: bool,
}
impl ReloadStatus {
    pub fn new() -> Self {
        Self {
            path: std::env::var_os("SVINCOLO_STATUS_FILE").map(PathBuf::from),
            applied: None,
            last_success: 0,
            rejected: false,
        }
    }
    pub async fn record(
        &mut self,
        config: &Path,
        inputs: &crate::config::FileInputs,
        generation: u64,
        error: Option<(&str, Option<String>)>,
    ) {
        let Some(path) = &self.path else { return };
        let now = epoch();
        let (reason, rejected) = if let Some((reason, digest)) = error {
            self.rejected = true;
            (Some(reason), digest)
        } else {
            self.applied = inputs.digest(config);
            self.last_success = now;
            self.rejected = false;
            (None, None)
        };
        let row = json!({"applied_config_sha256":self.applied,"rejected_config_sha256":rejected,
            "generation":generation,"last_attempt_s":now,"last_success_s":self.last_success,
            "rejection_reason":reason});
        if !publish(path, row.to_string().as_bytes()).await {
            self.rejected = true;
        }
    }
    pub fn rejected(&self) -> bool {
        self.rejected
    }
}

pub struct Completion {
    pub id: String,
    dispatch_id: String,
    pub outcome: &'static str,
    bytes: u64,
    expected: Option<u64>,
    started: Instant,
    emit: bool,
}
impl Completion {
    pub fn new(
        id: String,
        dispatch_id: String,
        expected: Option<u64>,
        started: Instant,
        emit: bool,
    ) -> Self {
        Self {
            id,
            dispatch_id,
            outcome: if expected == Some(0) {
                "complete"
            } else {
                "incomplete_drop"
            },
            bytes: 0,
            expected,
            started,
            emit,
        }
    }
    pub fn frame(&mut self, size: usize) {
        if self.bytes == 0 && size > 0 {
            FIRST_BYTE_COUNT.fetch_add(1, Relaxed);
            FIRST_BYTE_US.fetch_add(self.started.elapsed().as_micros() as u64, Relaxed);
        }
        self.bytes = self.bytes.saturating_add(size as u64);
        if self.expected == Some(self.bytes) {
            self.outcome = "complete";
        }
    }
}
impl Drop for Completion {
    fn drop(&mut self) {
        if self.outcome == "complete" {
            COMPLETED.fetch_add(1, Relaxed);
        } else {
            INTERRUPTED.fetch_add(1, Relaxed);
        }
        if self.emit {
            let event = json!({"event":"response_end","request_id":self.id,"dispatch_id":self.dispatch_id,"outcome":self.outcome,"bytes":self.bytes,"duration_ms":self.started.elapsed().as_millis()});
            crate::output::diagnostic(event);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_throttled_line_counts_what_it_held_back() {
        let throttle = Throttle::new();
        let start = Instant::now();
        let at = |seconds| throttle.pass(start + Duration::from_secs(seconds));
        assert_eq!([at(0), at(1), at(59)], [Some(0), None, None]);
        assert_eq!([at(60), at(61), at(300)], [Some(2), None, Some(1)]);
    }

    #[test]
    fn a_lasting_fault_and_its_end_are_each_news_once() {
        let faults = Faults::new();
        let steps = [None, Some("a"), Some("a"), Some("b"), None, None];
        assert_eq!(
            steps.map(|fault| faults.set("file", fault)),
            [false, true, false, true, true, false]
        );
        faults.set("file", Some("a"));
        assert!(!faults.set("other", None));
    }
}
