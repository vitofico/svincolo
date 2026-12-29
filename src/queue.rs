use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::http::StatusCode;
use tokio::{
    sync::{Notify, watch},
    time::{Instant, sleep_until},
};

use crate::{
    client_socket::ClientSocket,
    config::{OverLimit, Priority},
    rate::{AttemptBudget, RateLimited},
    state::{Capacity, Reservation},
    upstream::Failure,
};

#[derive(Default)]
pub struct Queue {
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Default)]
struct State {
    sequence: u64,
    waiting: HashMap<u64, Waiting>,
    running: HashMap<String, usize>,
    retrying: usize,
}

struct Waiting {
    caller: String,
    limit: Option<(Arc<Capacity>, usize)>,
    priority: Priority,
    ready_at: Instant,
    aged_at: Option<Instant>,
    phase: Phase,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Phase {
    Dispatch,
    Upload,
}

impl Waiting {
    fn eligible(&self, now: Instant) -> bool {
        self.ready_at <= now
            && self
                .limit
                .as_ref()
                .is_none_or(|(scope, limit)| scope.available(*limit))
    }
}

struct Ticket<'a> {
    queue: &'a Queue,
    id: u64,
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        self.queue.state.lock().unwrap().waiting.remove(&self.id);
        self.queue.changed.notify_waiters();
    }
}

struct Running {
    upstream: Arc<Capacity>,
    caller: String,
    slot: Option<Reservation>,
    retry: bool,
}

impl Drop for Running {
    fn drop(&mut self) {
        let queue = &self.upstream.queue;
        let mut state = queue.state.lock().unwrap();
        let active = state
            .running
            .get_mut(&self.caller)
            .expect("registered dispatch");
        *active -= 1;
        if *active == 0 {
            state.running.remove(&self.caller);
        }
        if self.retry {
            state.retrying -= 1;
        }
        drop(self.slot.take());
        queue.changed.notify_waiters();
    }
}

impl Queue {
    pub fn depth(&self) -> usize {
        self.state.lock().unwrap().waiting.len()
    }
}

impl State {
    fn next(&self, now: Instant) -> Option<u64> {
        self.waiting
            .iter()
            .filter(|(_, entry)| entry.eligible(now))
            .min_by_key(|(id, entry)| {
                (
                    entry.phase,
                    if entry.aged_at.is_some_and(|at| now >= at) {
                        Priority::Interactive
                    } else {
                        entry.priority
                    },
                    self.running.get(&entry.caller).copied().unwrap_or(0),
                    **id,
                )
            })
            .map(|(id, _)| *id)
    }
}

#[derive(Clone, Copy)]
pub struct Limit<'a> {
    pub capacity: &'a Arc<Capacity>,
    pub max: usize,
}

impl Limit<'_> {
    fn reserve(self) -> Option<Reservation> {
        self.capacity.reserve(1, self.max)
    }
}

pub struct CallerLimit<'a> {
    pub name: &'a str,
    pub limit: Limit<'a>,
    pub over_limit: OverLimit,
}

#[derive(Default)]
pub struct Slots {
    pub active: Option<Reservation>,
    pub caller: Option<Reservation>,
    running: Option<Running>,
    pub liability: Option<crate::spend::Completion>,
}

impl Slots {
    pub fn upload(active: Reservation, caller: Option<Reservation>) -> Self {
        Self {
            active: Some(active),
            caller,
            ..Self::default()
        }
    }

    pub fn dispatched(&self) -> bool {
        self.running.is_some()
    }
}

pub struct Wait<'a> {
    pub limit: usize,
    pub duration: Duration,
    pub aging: Option<Duration>,
    pub priority: Priority,
    pub budget: &'a Arc<Capacity>,
    pub bytes: usize,
    pub max_bytes: usize,
    pub resumed: Option<(u64, Instant)>,
    /// Time spent waiting so far, for the upload and for dispatch.
    pub spent: Duration,
}

pub struct Dispatch<'a> {
    pub active: Limit<'a>,
    pub caller: Option<CallerLimit<'a>>,
    pub upstream: Limit<'a>,
    pub wait: Wait<'a>,
    pub slots: Slots,
    pub rate: AttemptBudget<'a>,
    pub drain: watch::Receiver<bool>,
    pub peer: Option<&'a ClientSocket>,
}

struct Blocked {
    failure: Failure,
    wait: Option<Duration>,
}

impl From<Failure> for Blocked {
    fn from(failure: Failure) -> Self {
        Self {
            failure,
            wait: None,
        }
    }
}

impl From<RateLimited> for Blocked {
    fn from(error: RateLimited) -> Self {
        Self {
            wait: Some(error.wait),
            failure: error.into(),
        }
    }
}

impl Dispatch<'_> {
    pub async fn admit(&mut self, retry_limit: Option<usize>) -> Result<(), Failure> {
        if let Some(running) = self.slots.running.as_mut() {
            if let Some(limit) = retry_limit
                && !running.retry
            {
                let mut state = running.upstream.queue.state.lock().unwrap();
                if state.retrying >= limit {
                    return Err(refusal(
                        StatusCode::TOO_MANY_REQUESTS,
                        "retry_concurrency_limit",
                        "The upstream retry allowance is in use.",
                        1,
                    ));
                }
                state.retrying += 1;
                running.retry = true;
            }
            return self.charge().map_err(|blocked| blocked.failure);
        }
        self.timed_phase(Phase::Dispatch, || {}).await
    }

    pub async fn resume_upload(&mut self, before_wait: impl FnOnce()) -> Result<(), Failure> {
        self.timed_phase(Phase::Upload, before_wait).await
    }

    async fn timed_phase(
        &mut self,
        phase: Phase,
        before_wait: impl FnOnce(),
    ) -> Result<(), Failure> {
        let started = Instant::now();
        let admitted = self.admit_phase(phase, before_wait).await;
        self.wait.spent += started.elapsed();
        admitted
    }

    async fn admit_phase(
        &mut self,
        phase: Phase,
        before_wait: impl FnOnce(),
    ) -> Result<(), Failure> {
        self.check_drain()?;
        let queue = &self.upstream.capacity.queue;
        let now = Instant::now();
        let deadline = self
            .wait
            .resumed
            .map_or(now + self.wait.duration, |(_, deadline)| deadline);
        let blocked = {
            let mut state = queue.state.lock().unwrap();
            // Entries held back by their own caller's limits cannot use a
            // free slot, so they do not keep other callers from it.
            if !state
                .waiting
                .values()
                .any(|entry| entry.phase <= phase && entry.eligible(now))
            {
                match self.try_enter(&mut state, phase) {
                    Ok(()) => return Ok(()),
                    Err(blocked) => blocked,
                }
            } else {
                self.refusing_caller()?;
                UPSTREAM_BUSY.into()
            }
        };
        if self.wait.limit == 0 || self.wait.duration.is_zero() || !self.can_wait(&blocked.failure)
        {
            return Err(blocked.failure);
        }
        if now >= deadline {
            return Err(QUEUE_TIMEOUT);
        }

        let _bytes = self
            .wait
            .budget
            .reserve(self.wait.bytes, self.wait.max_bytes)
            .ok_or(Failure {
                message: "The queued byte budget is exhausted.",
                ..QUEUE_FULL
            })?;
        before_wait();
        self.slots = Slots::default();
        let ticket = {
            let mut state = queue.state.lock().unwrap();
            if state.waiting.len() >= self.wait.limit {
                return Err(QUEUE_FULL);
            }
            let id = self.wait.resumed.map_or_else(
                || {
                    let id = state.sequence;
                    state.sequence += 1;
                    id
                },
                |(id, _)| id,
            );
            state.waiting.insert(
                id,
                Waiting {
                    caller: self.caller_name().to_owned(),
                    limit: self
                        .caller
                        .as_ref()
                        .map(|caller| (Arc::clone(caller.limit.capacity), caller.limit.max)),
                    priority: self.wait.priority,
                    // Recheck under the refund subscription below. The initial
                    // rejection may already be obsolete after before_wait().
                    ready_at: now,
                    // Count from the first wait when an upload queues again.
                    aged_at: self
                        .wait
                        .aging
                        .map(|after| deadline - self.wait.duration + after),
                    phase,
                },
            );
            Ticket { queue, id }
        };
        queue.changed.notify_waiters();
        let caller_capacity = self.caller.as_ref().map(|caller| caller.limit.capacity);
        let peer = self.peer;
        let peer_closed = async move {
            match peer {
                Some(p) => p.closed().await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(peer_closed);
        // Preserve the subscription across unrelated queue wakes. Otherwise a
        // refund between loop iterations could leave a stale ready_at cached.
        let refunded = self.rate.refund_notified();
        tokio::pin!(refunded);
        loop {
            let queue_change = queue.changed.notified();
            let global_change = self.active.capacity.changed.notified();
            let caller_change = caller_capacity.map(|capacity| capacity.changed.notified());
            let caller_change = async {
                if let Some(change) = caller_change {
                    change.await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            self.check_drain()?;
            self.refusing_caller()?;
            let now = Instant::now();
            if now >= deadline {
                return Err(QUEUE_TIMEOUT);
            }
            let ready_at = {
                let mut state = queue.state.lock().unwrap();
                if state.next(now) == Some(ticket.id) {
                    match self.try_enter(&mut state, phase) {
                        Ok(()) => {
                            state.waiting.remove(&ticket.id);
                            if phase == Phase::Upload {
                                self.wait.resumed = Some((ticket.id, deadline));
                            }
                            return Ok(());
                        }
                        Err(blocked) if !self.can_wait(&blocked.failure) => {
                            return Err(blocked.failure);
                        }
                        Err(blocked) => {
                            if let Some(wait) = blocked.wait {
                                state.waiting.get_mut(&ticket.id).unwrap().ready_at = now + wait;
                                queue.changed.notify_waiters();
                            }
                        }
                    }
                }
                state.waiting[&ticket.id].ready_at
            };
            let wake_at = if ready_at > now {
                deadline.min(ready_at)
            } else {
                deadline
            };
            tokio::select! {
                biased;
                _ = self.drain.wait_for(|draining| *draining) => return Err(DRAINING),
                () = &mut peer_closed => return Err(DISCONNECTED),
                () = &mut refunded, if ready_at > now => {
                    refunded.set(self.rate.refund_notified());
                    // Only invalidate our cached wait. The normal admission path
                    // rechecks both balances and preserves queue priority.
                    queue.state.lock().unwrap().waiting.get_mut(&ticket.id).unwrap().ready_at = Instant::now();
                }
                () = queue_change => {},
                () = global_change => {},
                () = caller_change => {},
                () = sleep_until(wake_at) => {},
            }
        }
    }

    fn try_enter(&mut self, state: &mut State, phase: Phase) -> Result<(), Blocked> {
        self.check_drain()?;
        self.rate.check_caller(std::time::Instant::now())?;
        if self.slots.caller.is_none()
            && self
                .caller
                .as_ref()
                .is_some_and(|caller| !caller.limit.capacity.available(caller.limit.max))
        {
            return Err(CALLER_BUSY.into());
        }
        if !self.upstream.capacity.available(self.upstream.max) {
            return Err(UPSTREAM_BUSY.into());
        }
        let active = if self.slots.active.is_none() {
            Some(self.active.reserve().ok_or(SERVER_BUSY)?)
        } else {
            None
        };
        let caller = if let (None, Some(caller)) = (&self.slots.caller, &self.caller) {
            Some(caller.limit.reserve().ok_or(CALLER_BUSY)?)
        } else {
            None
        };
        if phase == Phase::Dispatch {
            let upstream = self.upstream.reserve().ok_or(UPSTREAM_BUSY)?;
            self.charge()?;
            let name = self.caller_name().to_owned();
            *state.running.entry(name.clone()).or_default() += 1;
            self.slots.running = Some(Running {
                upstream: Arc::clone(self.upstream.capacity),
                caller: name,
                slot: Some(upstream),
                retry: false,
            });
        } else {
            if self.peer.is_some_and(ClientSocket::is_closed) {
                return Err(DISCONNECTED.into());
            }
            self.rate.check_upstream(std::time::Instant::now())?;
        }
        self.slots.active = active.or(self.slots.active.take());
        self.slots.caller = caller.or(self.slots.caller.take());
        Ok(())
    }

    fn refusing_caller(&mut self) -> Result<(), Failure> {
        if self
            .caller
            .as_ref()
            .is_some_and(|caller| caller.over_limit == OverLimit::Refuse)
        {
            if self.slots.caller.is_none()
                && self
                    .caller
                    .as_ref()
                    .is_some_and(|caller| !caller.limit.capacity.available(caller.limit.max))
            {
                return Err(CALLER_BUSY);
            }
            self.rate.check_caller(std::time::Instant::now())?;
        }
        Ok(())
    }

    fn can_wait(&self, failure: &Failure) -> bool {
        failure.status == StatusCode::TOO_MANY_REQUESTS
            && (!matches!(
                failure.code,
                "caller_concurrency_limit" | "caller_rate_limit"
            ) || self
                .caller
                .as_ref()
                .is_some_and(|caller| caller.over_limit == OverLimit::Queue))
    }

    fn caller_name(&self) -> &str {
        self.caller.as_ref().map_or("", |caller| caller.name)
    }

    fn check_drain(&self) -> Result<(), Failure> {
        if *self.drain.borrow() {
            Err(DRAINING)
        } else {
            Ok(())
        }
    }

    // Keep the rate wait duration through initial admission. Converting to
    // Failure here would discard it and immediately retry on slot releases.
    fn charge(&mut self) -> Result<(), Blocked> {
        if self.peer.is_some_and(ClientSocket::is_closed) {
            return Err(DISCONNECTED.into());
        }
        self.rate
            .charge(std::time::Instant::now())
            .map_err(Into::into)
    }
}

const fn refusal(
    status: StatusCode,
    code: &'static str,
    message: &'static str,
    retry_after: u64,
) -> Failure {
    Failure {
        status,
        code,
        message,
        retry_after: Some(retry_after),
        reached: "false",
    }
}

pub const CALLER_BUSY: Failure = refusal(
    StatusCode::TOO_MANY_REQUESTS,
    "caller_concurrency_limit",
    "This caller has reached its concurrency limit.",
    1,
);
const UPSTREAM_BUSY: Failure = refusal(
    StatusCode::TOO_MANY_REQUESTS,
    "upstream_concurrency_limit",
    "The selected upstream has reached its concurrency limit.",
    1,
);
const SERVER_BUSY: Failure = refusal(
    StatusCode::TOO_MANY_REQUESTS,
    "server_busy",
    "The server is at capacity.",
    1,
);
const QUEUE_FULL: Failure = refusal(
    StatusCode::TOO_MANY_REQUESTS,
    "queue_full",
    "The selected upstream queue has no room.",
    1,
);
const QUEUE_TIMEOUT: Failure = refusal(
    StatusCode::TOO_MANY_REQUESTS,
    "queue_timeout",
    "The request could not be admitted before its queue deadline.",
    5,
);
const DRAINING: Failure = refusal(
    StatusCode::SERVICE_UNAVAILABLE,
    "draining",
    "The router is shutting down.",
    1,
);
const DISCONNECTED: Failure = Failure {
    status: StatusCode::BAD_REQUEST,
    code: "client_disconnected",
    message: "The client closed the connection before provider dispatch.",
    retry_after: None,
    reached: "false",
};

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn refunded_debit_wakes_queued_caller_or_upstream_without_a_slot_release() {
        use crate::rate::Rate;
        use std::num::NonZeroU32;
        use tokio::net::{TcpListener, TcpStream};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let peer = ClientSocket::new(listener.accept().await.unwrap().0);
        let (_drain, rx) = watch::channel(false);
        for caller_blocked in [false, true] {
            let active = Arc::new(Capacity::default());
            let caller = Arc::new(Capacity::default());
            let upstream = Arc::new(Capacity::default());
            let budget = Arc::new(Capacity::default());
            let rate = |limited: bool| Rate {
                per_minute: NonZeroU32::new(u32::from(limited)),
                burst: NonZeroU32::new(u32::from(limited)),
                generation: 1,
                effective_at: std::time::Instant::now(),
            };
            let make = || {
                AttemptBudget::new(
                    Some((&caller.rate, rate(caller_blocked))),
                    (&upstream.rate, rate(!caller_blocked)),
                )
            };
            let mut first = make();
            assert!(first.charge(std::time::Instant::now()).is_ok());
            let mut second = Dispatch {
                active: Limit {
                    capacity: &active,
                    max: 2,
                },
                caller: Some(CallerLimit {
                    name: "test",
                    limit: Limit {
                        capacity: &caller,
                        max: 2,
                    },
                    over_limit: OverLimit::Queue,
                }),
                upstream: Limit {
                    capacity: &upstream,
                    max: 2,
                },
                wait: Wait {
                    limit: 1,
                    duration: Duration::from_secs(2),
                    aging: None,
                    priority: Priority::Interactive,
                    budget: &budget,
                    bytes: 1,
                    max_bytes: 10,
                    resumed: None,
                    spent: Duration::ZERO,
                },
                slots: Slots::default(),
                rate: make(),
                drain: rx.clone(),
                peer: Some(&peer),
            };
            let admission = second.admit(None);
            tokio::pin!(admission);
            assert!(futures_util::poll!(&mut admission).is_pending());
            assert_eq!(upstream.queue.depth(), 1);
            // The first attempt failed its ledger check before committing.
            drop(first);
            assert!(
                tokio::time::timeout(Duration::from_millis(500), admission)
                    .await
                    .unwrap()
                    .is_ok()
            );
            assert_eq!(upstream.queue.depth(), 0);
            assert_eq!(budget.used(), 0);
        }
    }

    #[tokio::test]
    async fn waiters_blocked_by_their_own_caller_leave_free_slots_to_others() {
        use crate::rate::Rate;

        let (_drain, rx) = watch::channel(false);
        let active = Arc::new(Capacity::default());
        let upstream = Arc::new(Capacity::default());
        let budget = Arc::new(Capacity::default());
        let busy = Arc::new(Capacity::default());
        let other = Arc::new(Capacity::default());
        let rate = Rate {
            per_minute: None,
            burst: None,
            generation: 1,
            effective_at: std::time::Instant::now(),
        };
        let dispatch = |name, caller, duration| Dispatch {
            active: Limit {
                capacity: &active,
                max: 10,
            },
            caller: Some(CallerLimit {
                name,
                limit: Limit {
                    capacity: caller,
                    max: 1,
                },
                over_limit: OverLimit::Queue,
            }),
            upstream: Limit {
                capacity: &upstream,
                max: 2,
            },
            wait: Wait {
                limit: 1,
                duration,
                aging: None,
                priority: Priority::Interactive,
                budget: &budget,
                bytes: 1,
                max_bytes: 10,
                resumed: None,
                spent: Duration::ZERO,
            },
            slots: Slots::default(),
            rate: AttemptBudget::new(Some((&caller.rate, rate)), (&upstream.rate, rate)),
            drain: rx.clone(),
            peer: None,
        };
        let held = busy.reserve(1, 1).unwrap();
        let mut waiting = dispatch("busy", &busy, Duration::from_secs(5));
        let mut waiting = Box::pin(waiting.admit(None));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        let mut first = dispatch("other", &other, Duration::ZERO);
        assert!(first.admit(None).await.is_ok());
        drop(first);

        // The same waiter goes first once its own caller has room.
        drop(held);
        let refused = dispatch("other", &other, Duration::ZERO).admit(None).await;
        assert_eq!(refused.err().unwrap().code, UPSTREAM_BUSY.code);
        assert!(waiting.await.is_ok());
    }

    #[tokio::test]
    async fn waiting_during_the_upload_counts_towards_promotion() {
        use crate::rate::Rate;

        let (_drain, rx) = watch::channel(false);
        let active = Arc::new(Capacity::default());
        let upstream = Arc::new(Capacity::default());
        let budget = Arc::new(Capacity::default());
        let rate = Rate {
            per_minute: None,
            burst: None,
            generation: 1,
            effective_at: std::time::Instant::now(),
        };
        let aging = Duration::from_millis(100);
        let dispatch = |priority| Dispatch {
            active: Limit {
                capacity: &active,
                max: 10,
            },
            caller: None,
            upstream: Limit {
                capacity: &upstream,
                max: 1,
            },
            wait: Wait {
                limit: 2,
                duration: Duration::from_secs(20),
                aging: Some(aging),
                priority,
                budget: &budget,
                bytes: 1,
                max_bytes: 10,
                resumed: None,
                spent: Duration::ZERO,
            },
            slots: Slots::default(),
            rate: AttemptBudget::new(None, (&upstream.rate, rate)),
            drain: rx.clone(),
            peer: None,
        };
        let mut background = dispatch(Priority::Background);
        let mut holder = dispatch(Priority::Interactive);
        assert!(holder.admit(None).await.is_ok());
        {
            let mut upload = Box::pin(background.resume_upload(|| {}));
            assert!(futures_util::poll!(&mut upload).is_pending());
            tokio::time::sleep(aging).await;
            drop(holder);
            assert!(upload.await.is_ok());
        }
        let spent = background.wait.spent;
        assert!(spent >= aging);
        let mut holder = dispatch(Priority::Interactive);
        assert!(holder.admit(None).await.is_ok());
        let mut interactive = dispatch(Priority::Interactive);
        let mut interactive = Box::pin(interactive.admit(None));
        {
            let mut admission = Box::pin(background.admit(None));
            assert!(futures_util::poll!(&mut admission).is_pending());
            assert!(futures_util::poll!(&mut interactive).is_pending());
            drop(holder);
            assert!(futures_util::poll!(&mut interactive).is_pending());
            assert!(admission.await.is_ok());
        }
        assert!(background.wait.spent >= spent);
    }

    #[test]
    fn ranks_priority_then_fewer_running_then_arrival_and_skips_blocked_callers() {
        let now = Instant::now();
        let blocked = Arc::new(Capacity::default());
        let hold = blocked.reserve(1, 1).unwrap();
        let mut queue = State::default();
        for (id, caller, priority) in [
            (0, "background", Priority::Background),
            (1, "busy", Priority::Interactive),
            (2, "blocked", Priority::Interactive),
            (3, "idle", Priority::Interactive),
            (4, "idle", Priority::Interactive),
        ] {
            queue.waiting.insert(
                id,
                Waiting {
                    caller: caller.into(),
                    priority,
                    limit: (id == 2).then(|| (Arc::clone(&blocked), 1)),
                    ready_at: now,
                    aged_at: None,
                    phase: Phase::Dispatch,
                },
            );
        }
        queue.running.insert("busy".into(), 2);
        assert_eq!(queue.next(now), Some(3));
        queue.waiting.remove(&3);
        assert_eq!(queue.next(now), Some(4));
        drop(hold);
        assert_eq!(queue.next(now), Some(2));
        queue.waiting.remove(&2);
        queue.waiting.get_mut(&4).unwrap().ready_at = now + Duration::from_millis(1);
        assert_eq!(queue.next(now), Some(1));
        assert_eq!(queue.next(now + Duration::from_millis(1)), Some(4));
        queue.waiting.get_mut(&4).unwrap().phase = Phase::Upload;
        assert_eq!(queue.next(now + Duration::from_millis(1)), Some(1));
    }

    #[test]
    fn seeded_schedules_match_independent_fifo_and_aging_oracle() {
        let now = Instant::now();
        for seed in 0..100u64 {
            let mut queue = State::default();
            let mut expected = Vec::new();
            for id in 0..24 {
                let bits = (id * 17 + seed * 31) % 89;
                let priority = if bits % 3 == 0 {
                    Priority::Background
                } else {
                    Priority::Interactive
                };
                let ready_at = now + Duration::from_millis(bits % 11);
                let aged_at = (bits % 2 == 0).then_some(now + Duration::from_millis(5));
                queue.waiting.insert(
                    id,
                    Waiting {
                        caller: String::new(),
                        limit: None,
                        priority,
                        ready_at,
                        aged_at,
                        phase: Phase::Dispatch,
                    },
                );
                if bits % 7 == 0 {
                    queue.waiting.remove(&id);
                } else {
                    expected.push((id, bits));
                }
            }
            for ms in 0..40 {
                let t = now + Duration::from_millis(ms);
                let next = expected
                    .iter()
                    .filter(|(_, b)| b % 11 <= ms)
                    .min_by_key(|(id, b)| (b % 3 == 0 && (b % 2 != 0 || ms < 5), *id))
                    .map(|(id, _)| *id);
                assert_eq!(queue.next(t), next);
                if let Some(id) = next {
                    queue.waiting.remove(&id);
                    expected.retain(|(n, _)| *n != id);
                }
            }
            assert!(queue.waiting.is_empty());
        }
    }
}
