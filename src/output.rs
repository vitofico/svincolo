//! Optional bounded stdout. Reserve billing capacity before allowing egress.
//! A stalled pipe can suppress diagnostics but cannot consume reserved slots.
use serde_json::Value;
use std::{
    io::{self, Write},
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::sync::mpsc::{self, OwnedPermit, Sender};

static OUTPUT: OnceLock<Sender<Record>> = OnceLock::new();
pub static DROPPED: AtomicU64 = AtomicU64::new(0);
pub static REFUSED: AtomicU64 = AtomicU64::new(0);
pub static FAILED: AtomicU64 = AtomicU64::new(0);
const SIZE: usize = 1024;
pub enum Record {
    Line(String),
    Flush(tokio::sync::oneshot::Sender<()>),
}
pub type Ticket = Option<OwnedPermit<Record>>;

pub fn start() -> Result<(), String> {
    if std::env::var("SVINCOLO_BUFFER_LOGS").as_deref() != Ok("1") {
        return Ok(());
    }
    let (tx, mut rx) = mpsc::channel::<Record>(SIZE);
    std::thread::Builder::new()
        .name("svincolo-output".into())
        .spawn(move || {
            while let Some(record) = rx.blocking_recv() {
                let line = match record {
                    Record::Line(line) => line,
                    Record::Flush(done) => {
                        let _ = done.send(());
                        continue;
                    }
                };
                if writeln!(io::stdout().lock(), "{line}").is_err() {
                    FAILED.fetch_add(1, Relaxed);
                    eprintln!("svincolo: stdout failed, refusing new dispatches");
                    break;
                }
            }
        })
        .map_err(|e| e.to_string())?;
    OUTPUT
        .set(tx)
        .map_err(|_| "log writer already running".to_string())
}

pub fn reserve() -> Result<Ticket, ()> {
    OUTPUT
        .get()
        .map(|tx| {
            tx.clone().try_reserve_owned().map_err(|_| {
                REFUSED.fetch_add(1, Relaxed);
            })
        })
        .transpose()
}

fn direct(event: Value) {
    if writeln!(io::stdout().lock(), "{event}").is_err() {
        FAILED.fetch_add(1, Relaxed);
    }
}
pub fn account(ticket: Ticket, event: Value) {
    match ticket {
        Some(permit) => {
            permit.send(Record::Line(event.to_string()));
        }
        None => direct(event),
    }
}
pub fn diagnostic(event: Value) {
    if let Some(tx) = OUTPUT.get() {
        if tx.capacity() <= SIZE / 2 || tx.try_send(Record::Line(event.to_string())).is_err() {
            DROPPED.fetch_add(1, Relaxed);
        }
    } else {
        direct(event)
    }
}

// A free final channel slot alone does not prove that the writer has finished.
// Leave the thread running until the process exits, allow an acknowledgement.
pub async fn flush(timeout: Duration) {
    let Some(tx) = OUTPUT.get() else { return };
    if tokio::time::timeout(timeout, async {
        let (done, wait) = tokio::sync::oneshot::channel();
        tx.send(Record::Flush(done)).await.ok()?;
        wait.await.ok()
    })
    .await
    .ok()
    .flatten()
    .is_none()
    {
        eprintln!(
            "svincolo: log drain incomplete, up to {} queued records plus writer in flight",
            SIZE - tx.capacity()
        );
    }
}
