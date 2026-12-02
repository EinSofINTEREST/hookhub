//! Adaptive per-target polling scheduler (design §1 "적응형 주기", §3 `Polling`).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::Result;
use tokio::time::{Instant, sleep_until};

use super::{PollOutcome, PollStatus, PollTarget, Poller, RateLevel, Source, SourceCtx};

const SLOW_FLOOR: Duration = Duration::from_secs(30);
const RATE_BACKOFF_START: Duration = Duration::from_secs(60);
const RATE_BACKOFF_CAP: Duration = Duration::from_secs(3600);
/// An unreadable target is retried after this many `max` intervals.
const UNREADABLE_FACTOR: u32 = 5;

/// Next interval after a successful poll. Whole seconds: 10 → 15 → 22 → 33 → … → max.
/// `changed` (new events, or work in progress) returns to the floor; `cap` lowers the ceiling.
/// The rate level wins over both: `Slow` keeps its 30 s floor, `Frozen` pins `max`.
pub fn next_interval(
    current: Duration,
    changed: bool,
    rate: RateLevel,
    min: Duration,
    max: Duration,
    cap: Option<Duration>,
) -> Duration {
    let floor = match rate {
        RateLevel::Normal => min,
        RateLevel::Slow => min.max(SLOW_FLOOR).min(max),
        RateLevel::Frozen => return max,
    };
    let ceiling = cap.map_or(max, |c| c.min(max)).max(floor);
    let next = if changed {
        floor
    } else {
        Duration::from_secs(current.as_secs() * 3 / 2)
    };
    next.clamp(floor, ceiling)
}

/// Pause for a rate limit; `streak` = rate limits right before this one.
/// The first honours `wait`; repeats wait at least 1 min, 2 min, 4 min … capped at 1 h.
pub fn rate_limit_pause(wait: Duration, streak: u32) -> Duration {
    if streak == 0 {
        return wait;
    }
    let backoff = RATE_BACKOFF_START
        .checked_mul(1 << (streak - 1).min(16))
        .unwrap_or(RATE_BACKOFF_CAP)
        .min(RATE_BACKOFF_CAP);
    wait.max(backoff)
}

#[derive(Debug, Clone, PartialEq)]
pub struct TargetState {
    pub interval: Duration,
    pub due: Instant,
    /// Last poll error or unreadable notice; cleared by the next successful poll.
    pub last_error: Option<String>,
    /// `truncated` of the last successful poll only (not cumulative; a later 304 resets it to 0).
    pub truncated: usize,
    /// Interval cap from the last target sync.
    pub cap: Option<Duration>,
}

pub struct Polling<P: Poller> {
    poller: P,
    min: Duration,
    max: Duration,
    /// Targets the poller listed on the last sync.
    active: BTreeSet<PollTarget>,
    /// Also keeps targets that left but whose `forget` has not succeeded yet.
    states: BTreeMap<PollTarget, TargetState>,
    rate: RateLevel,
    rate_streak: u32,
    paused_until: Option<Instant>,
    last_error: Option<String>,
}

impl<P: Poller> Polling<P> {
    pub fn new(poller: P, min: Duration, max: Duration) -> Self {
        Polling {
            poller,
            min,
            max,
            active: BTreeSet::new(),
            states: BTreeMap::new(),
            rate: RateLevel::Normal,
            rate_streak: 0,
            paused_until: None,
            last_error: None,
        }
    }

    pub fn poller(&self) -> &P {
        &self.poller
    }

    pub fn target(&self, target: &PollTarget) -> Option<&TargetState> {
        self.states.get(target)
    }

    /// No request may start before this instant (rate limit).
    pub fn paused_until(&self) -> Option<Instant> {
        self.paused_until
    }

    /// Last error of the target-list sync (`targets` or `forget`).
    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    /// Re-reads the target list: new targets are due now, departed ones are forgotten, and a
    /// capped target is pulled within its cap (e.g. a subscription was just created).
    pub async fn sync_targets(&mut self, ctx: &SourceCtx) -> Result<()> {
        let listed = self.poller.targets(ctx).await?;
        let now = Instant::now();
        self.active = listed.iter().map(|(t, _)| t.clone()).collect();
        for (t, cap) in listed {
            let state = self.states.entry(t).or_insert(TargetState {
                interval: self.min,
                due: now,
                last_error: None,
                truncated: 0,
                cap: None,
            });
            state.cap = cap;
            // Rate protection wins; an unreadable target's long pause (beyond `max`) is kept.
            if let Some(cap) = cap
                && self.rate != RateLevel::Frozen
                && state.due <= now + self.max
            {
                // At most `cap` after the last poll (`due - interval`), never in the past.
                let last = state.due.checked_sub(state.interval).unwrap_or(now);
                state.due = state.due.min((last + cap).max(now));
                state.interval = state.interval.min(cap);
            }
        }
        let gone: Vec<PollTarget> = self
            .states
            .keys()
            .filter(|t| !self.active.contains(*t))
            .cloned()
            .collect();
        for t in gone {
            // On failure the state stays, so the next sync retries the forget.
            self.poller.forget(&t, ctx).await?;
            self.states.remove(&t);
        }
        Ok(())
    }

    /// Polls `target` once and reschedules it. `None` means the poll failed; the error is in its state.
    pub async fn poll_now(&mut self, target: &PollTarget, ctx: &SourceCtx) -> Option<PollOutcome> {
        let result = self.poller.poll(target, ctx).await;
        let now = Instant::now();
        if let Ok(o) = &result {
            if let Some(level) = o.rate {
                self.rate = level;
            }
            match o.status {
                PollStatus::RateLimited(wait) => {
                    self.paused_until = Some(now + rate_limit_pause(wait, self.rate_streak));
                    self.rate_streak = self.rate_streak.saturating_add(1);
                }
                _ => self.rate_streak = 0,
            }
        }
        let (min, max, rate) = (self.min, self.max, self.rate);
        let state = self.states.entry(target.clone()).or_insert(TargetState {
            interval: min,
            due: now,
            last_error: None,
            truncated: 0,
            cap: None,
        });
        match result {
            Ok(o) => {
                state.last_error = o.warning.clone();
                state.truncated = o.truncated;
                match o.status {
                    PollStatus::Changed | PollStatus::Unchanged => {
                        let changed = o.status == PollStatus::Changed || o.pin_min;
                        let cap = match (o.cap, state.cap) {
                            (Some(a), Some(b)) => Some(a.min(b)),
                            (a, b) => a.or(b),
                        };
                        state.interval =
                            next_interval(state.interval, changed, rate, min, max, cap);
                        state.due = now + state.interval;
                    }
                    PollStatus::Unreadable => {
                        state.last_error = Some("token cannot read this target".to_owned());
                        state.due = now + max * UNREADABLE_FACTOR;
                    }
                    // The source-wide pause above holds every target back.
                    PollStatus::RateLimited(_) => state.due = now,
                }
                // A target without state yet is picked up as new on the next sync. Frozen: every
                // target keeps its own (max) schedule.
                for t in o.wake.iter().filter(|_| rate != RateLevel::Frozen) {
                    if let Some(s) = self.states.get_mut(t) {
                        s.interval = min;
                        s.due = now;
                    }
                }
                Some(o)
            }
            Err(e) => {
                state.last_error = Some(format!("{e:#}"));
                state.interval = (state.interval * 2).min(max);
                state.due = now + state.interval;
                None
            }
        }
    }

    fn next_due(&self) -> Option<(PollTarget, Instant)> {
        self.active
            .iter()
            .filter_map(|t| self.states.get(t).map(|s| (t, s.due)))
            .min_by_key(|(_, due)| *due)
            .map(|(t, due)| (t.clone(), due))
    }

    /// Serial loop until the shutdown signal. The target list is re-read at least every `min`.
    pub async fn run_until_shutdown(&mut self, ctx: &SourceCtx) -> Result<()> {
        let mut shutdown = ctx.shutdown();
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            self.last_error = self.sync_targets(ctx).await.err().map(|e| format!("{e:#}"));
            let now = Instant::now();
            let next = self.next_due();
            let mut wake = next
                .as_ref()
                .map_or(now + self.min, |(_, due)| (*due).min(now + self.min));
            if let Some(p) = self.paused_until {
                wake = wake.max(p);
            }
            tokio::select! {
                _ = sleep_until(wake) => {}
                changed = shutdown.changed() => {
                    // A dropped sender can never signal again: treat it as shutdown.
                    if changed.is_err() {
                        return Ok(());
                    }
                    continue;
                }
            }
            let now = Instant::now();
            if self.paused_until.is_some_and(|p| p > now) {
                continue;
            }
            if let Some((target, due)) = next
                && due <= now
            {
                self.poll_now(&target, ctx).await;
            }
        }
    }
}

impl<P: Poller> Source for Polling<P> {
    fn id(&self) -> &str {
        self.poller.id()
    }

    async fn run(mut self, ctx: SourceCtx) -> Result<()> {
        self.run_until_shutdown(&ctx).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use tokio::sync::{Notify, watch};

    use super::*;
    use crate::store::Store;

    fn s(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    #[test]
    fn unchanged_grows_by_half_up_to_max() {
        let mut cur = s(10);
        let mut seq = vec![cur.as_secs()];
        for _ in 0..8 {
            cur = next_interval(cur, false, RateLevel::Normal, s(10), s(120), None);
            seq.push(cur.as_secs());
        }
        assert_eq!(seq, [10, 15, 22, 33, 49, 73, 109, 120, 120]);
    }

    #[test]
    fn changed_returns_to_min_and_rate_levels_apply() {
        let n = RateLevel::Normal;
        assert_eq!(next_interval(s(109), true, n, s(10), s(120), None), s(10));
        assert_eq!(
            next_interval(s(10), true, RateLevel::Slow, s(10), s(120), None),
            s(30)
        );
        assert_eq!(
            next_interval(s(10), false, RateLevel::Slow, s(10), s(120), None),
            s(30)
        );
        assert_eq!(
            next_interval(s(40), false, RateLevel::Slow, s(10), s(120), None),
            s(60)
        );
        // A max below 30s caps the slow floor.
        assert_eq!(
            next_interval(s(10), true, RateLevel::Slow, s(10), s(20), None),
            s(20)
        );
        assert_eq!(
            next_interval(s(10), true, RateLevel::Frozen, s(10), s(120), None),
            s(120)
        );
    }

    #[test]
    fn cap_lowers_the_ceiling_but_rate_levels_win() {
        let n = RateLevel::Normal;
        let cap = Some(s(30));
        assert_eq!(next_interval(s(22), false, n, s(10), s(120), cap), s(30));
        assert_eq!(next_interval(s(30), false, n, s(10), s(120), cap), s(30));
        assert_eq!(next_interval(s(30), true, n, s(10), s(120), cap), s(10));
        // A cap above max changes nothing; one below the floor is lifted to it.
        assert_eq!(
            next_interval(s(109), false, n, s(10), s(120), Some(s(500))),
            s(120)
        );
        assert_eq!(next_interval(s(10), false, n, s(60), s(120), cap), s(60));
        assert_eq!(
            next_interval(s(40), false, RateLevel::Slow, s(10), s(120), cap),
            s(30)
        );
        assert_eq!(
            next_interval(s(10), true, RateLevel::Frozen, s(10), s(120), cap),
            s(120)
        );
    }

    #[test]
    fn rate_limit_pause_backs_off_from_one_minute() {
        assert_eq!(rate_limit_pause(s(5), 0), s(5));
        assert_eq!(rate_limit_pause(s(5), 1), s(60));
        assert_eq!(rate_limit_pause(s(5), 2), s(120));
        assert_eq!(rate_limit_pause(s(500), 2), s(500));
        assert_eq!(rate_limit_pause(s(5), 7), s(3600));
        assert_eq!(rate_limit_pause(s(5), u32::MAX), s(3600));
    }

    #[derive(Clone, Default)]
    struct Shared {
        targets: Arc<Mutex<Vec<PollTarget>>>,
        /// Scripted statuses, consumed first; afterwards `default_status`.
        script: Arc<Mutex<VecDeque<Result<PollStatus, String>>>>,
        polls: Arc<Mutex<Vec<(String, Duration)>>>,
        forgotten: Arc<Mutex<Vec<PollTarget>>>,
        /// Targets (by name) reported as having work in progress.
        pinned: Arc<Mutex<Vec<String>>>,
        /// Cap every target gets from `targets`.
        cap: Arc<Mutex<Option<Duration>>>,
        /// Rate level every poll reports.
        rate: Arc<Mutex<Option<RateLevel>>>,
        /// Handed out with the next poll of any target, then cleared.
        wake: Arc<Mutex<Vec<PollTarget>>>,
    }

    struct FakePoller {
        shared: Shared,
        start: Instant,
    }

    fn name(t: &PollTarget) -> String {
        match t {
            PollTarget::Repo(r) => r.clone(),
            PollTarget::Pr { repo, number } => format!("{repo}#{number}"),
        }
    }

    // `b` stays quiet, everything else keeps changing.
    fn default_status(t: &PollTarget) -> PollStatus {
        if name(t) == "b" {
            PollStatus::Unchanged
        } else {
            PollStatus::Changed
        }
    }

    impl Poller for FakePoller {
        fn id(&self) -> &str {
            "fake"
        }

        async fn targets(&self, _ctx: &SourceCtx) -> Result<Vec<(PollTarget, Option<Duration>)>> {
            let cap = *self.shared.cap.lock().unwrap();
            let targets = self.shared.targets.lock().unwrap().clone();
            Ok(targets.into_iter().map(|t| (t, cap)).collect())
        }

        async fn poll(&mut self, target: &PollTarget, _ctx: &SourceCtx) -> Result<PollOutcome> {
            let at = Instant::now() - self.start;
            self.shared.polls.lock().unwrap().push((name(target), at));
            let next = self.shared.script.lock().unwrap().pop_front();
            let status = match next {
                Some(Err(e)) => anyhow::bail!(e),
                Some(Ok(st)) => st,
                None => default_status(target),
            };
            Ok(PollOutcome {
                status,
                rate: *self.shared.rate.lock().unwrap(),
                skipped: 0,
                truncated: 0,
                pin_min: self.shared.pinned.lock().unwrap().contains(&name(target)),
                cap: None,
                wake: std::mem::take(&mut *self.shared.wake.lock().unwrap()),
                warning: None,
            })
        }

        async fn forget(&mut self, target: &PollTarget, _ctx: &SourceCtx) -> Result<()> {
            self.shared.forgotten.lock().unwrap().push(target.clone());
            Ok(())
        }
    }

    fn setup(targets: &[&str]) -> (Polling<FakePoller>, Shared, SourceCtx, watch::Sender<bool>) {
        let shared = Shared::default();
        *shared.targets.lock().unwrap() = targets
            .iter()
            .map(|t| PollTarget::Repo(t.to_string()))
            .collect();
        let poller = FakePoller {
            shared: shared.clone(),
            start: Instant::now(),
        };
        let (tx, rx) = watch::channel(false);
        let store = Arc::new(Store::open_in_memory().unwrap());
        let ctx = SourceCtx::new(store, "fake", vec![], Arc::new(Notify::new()), rx);
        (Polling::new(poller, s(10), s(120)), shared, ctx, tx)
    }

    fn polls(shared: &Shared) -> Vec<(String, u64)> {
        shared
            .polls
            .lock()
            .unwrap()
            .iter()
            .map(|(n, d)| (n.clone(), d.as_secs()))
            .collect()
    }

    async fn stop_at(tx: watch::Sender<bool>, secs: u64) {
        tokio::time::sleep(s(secs)).await;
        tx.send(true).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn targets_are_polled_in_due_order_until_shutdown() {
        let (mut polling, shared, ctx, tx) = setup(&["a", "b"]);
        let (res, ()) = tokio::join!(polling.run_until_shutdown(&ctx), stop_at(tx, 35));
        res.unwrap();
        let want = [
            ("a", 0),
            ("b", 0),
            ("a", 10),
            ("b", 15),
            ("a", 20),
            ("a", 30),
        ];
        let want: Vec<_> = want.iter().map(|(n, t)| (n.to_string(), *t)).collect();
        assert_eq!(polls(&shared), want);
        let b = polling.target(&PollTarget::Repo("b".into())).unwrap();
        assert_eq!(b.interval, s(22));
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limit_stops_all_polls_for_the_wait() {
        let (mut polling, shared, ctx, tx) = setup(&["a", "b"]);
        shared
            .script
            .lock()
            .unwrap()
            .push_back(Ok(PollStatus::RateLimited(s(100))));
        let (res, ()) = tokio::join!(polling.run_until_shutdown(&ctx), stop_at(tx, 105));
        res.unwrap();
        // `a` hit the limit at 0; nothing runs until 100, then both due targets go.
        let want = [("a", 0), ("a", 100), ("b", 100)];
        let want: Vec<_> = want.iter().map(|(n, t)| (n.to_string(), *t)).collect();
        assert_eq!(polls(&shared), want);
    }

    #[tokio::test(start_paused = true)]
    async fn departed_target_is_forgotten_and_no_longer_polled() {
        let (mut polling, shared, ctx, tx) = setup(&["a", "c"]);
        let targets = shared.targets.clone();
        let drop_c = async {
            tokio::time::sleep(s(5)).await;
            targets.lock().unwrap().retain(|t| name(t) != "c");
            stop_at(tx, 30).await;
        };
        let (res, ()) = tokio::join!(polling.run_until_shutdown(&ctx), drop_c);
        res.unwrap();
        let c_polls = polls(&shared).iter().filter(|(n, _)| n == "c").count();
        assert_eq!(c_polls, 1, "only the poll before removal");
        assert_eq!(
            *shared.forgotten.lock().unwrap(),
            vec![PollTarget::Repo("c".into())]
        );
        assert!(polling.target(&PollTarget::Repo("c".into())).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn poll_error_is_kept_and_backs_off_that_target() {
        let (mut polling, shared, ctx, _tx) = setup(&["a"]);
        shared
            .script
            .lock()
            .unwrap()
            .push_back(Err("boom".to_owned()));
        polling.sync_targets(&ctx).await.unwrap();
        let a = PollTarget::Repo("a".into());
        assert!(polling.poll_now(&a, &ctx).await.is_none());
        let st = polling.target(&a).unwrap();
        assert_eq!(st.last_error.as_deref(), Some("boom"));
        assert_eq!(st.interval, s(20));
        assert!(polling.poll_now(&a, &ctx).await.is_some());
        assert_eq!(polling.target(&a).unwrap().last_error, None);
        assert_eq!(polling.target(&a).unwrap().interval, s(10));
    }

    #[tokio::test(start_paused = true)]
    async fn unreadable_target_waits_long_and_records_why() {
        let (mut polling, shared, ctx, _tx) = setup(&["a"]);
        shared
            .script
            .lock()
            .unwrap()
            .push_back(Ok(PollStatus::Unreadable));
        polling.sync_targets(&ctx).await.unwrap();
        let a = PollTarget::Repo("a".into());
        polling.poll_now(&a, &ctx).await.unwrap();
        let st = polling.target(&a).unwrap();
        assert!(st.last_error.is_some());
        assert_eq!(st.due - Instant::now(), s(600));
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_shutdown_sender_ends_the_loop() {
        let (mut polling, _shared, ctx, tx) = setup(&[]);
        drop(tx);
        polling.run_until_shutdown(&ctx).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn pinned_target_stays_at_min() {
        let (mut polling, shared, ctx, tx) = setup(&["b"]);
        shared.pinned.lock().unwrap().push("b".into());
        let (res, ()) = tokio::join!(polling.run_until_shutdown(&ctx), stop_at(tx, 35));
        res.unwrap();
        let at: Vec<u64> = polls(&shared).iter().map(|(_, t)| *t).collect();
        assert_eq!(at, [0, 10, 20, 30]);
        let b = polling.target(&PollTarget::Repo("b".into())).unwrap();
        assert_eq!(b.interval, s(10));
    }

    #[tokio::test(start_paused = true)]
    async fn cap_bounds_a_quiet_target() {
        let (mut polling, shared, ctx, tx) = setup(&["b"]);
        *shared.cap.lock().unwrap() = Some(s(30));
        let (res, ()) = tokio::join!(polling.run_until_shutdown(&ctx), stop_at(tx, 130));
        res.unwrap();
        let at: Vec<u64> = polls(&shared).iter().map(|(_, t)| *t).collect();
        // 15, 22, then capped at 30 instead of 33, 49 …
        assert_eq!(at, [0, 15, 37, 67, 97, 127]);
    }

    #[tokio::test(start_paused = true)]
    async fn woken_target_is_polled_right_away() {
        let (mut polling, shared, ctx, tx) = setup(&["a", "b"]);
        let wake = shared.wake.clone();
        // `b` is quiet and next due at 37; `a`'s poll at 20 reports a change of `b`.
        let wake_b = async {
            tokio::time::sleep(s(16)).await;
            wake.lock().unwrap().push(PollTarget::Repo("b".into()));
            stop_at(tx, 9).await;
        };
        let (res, ()) = tokio::join!(polling.run_until_shutdown(&ctx), wake_b);
        res.unwrap();
        let want = [
            ("a", 0),
            ("b", 0),
            ("a", 10),
            ("b", 15),
            ("a", 20),
            ("b", 20),
        ];
        let want: Vec<_> = want.iter().map(|(n, t)| (n.to_string(), *t)).collect();
        assert_eq!(polls(&shared), want);
        // Woken at min, then grown once by its own quiet poll.
        let b = polling.target(&PollTarget::Repo("b".into())).unwrap();
        assert_eq!(b.interval, s(15));
    }

    fn times(shared: &Shared) -> Vec<u64> {
        polls(shared).iter().map(|(_, t)| *t).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn new_cap_pulls_a_far_scheduled_target_in() {
        let (mut polling, shared, ctx, tx) = setup(&["b"]);
        let cap = shared.cap.clone();
        // `b` is quiet: polled at 0, 15, 37, 70, 119, next due at 192.
        let subscribe = async {
            tokio::time::sleep(s(125)).await;
            *cap.lock().unwrap() = Some(s(30));
            stop_at(tx, 60).await;
        };
        let (res, ()) = tokio::join!(polling.run_until_shutdown(&ctx), subscribe);
        res.unwrap();
        let at = times(&shared);
        assert_eq!(&at[..5], [0, 15, 37, 70, 119]);
        assert_eq!(at[5], 149, "30 s after the last poll, {at:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn frozen_rate_neither_pulls_in_nor_wakes() {
        let (mut polling, shared, ctx, tx) = setup(&["b"]);
        *shared.rate.lock().unwrap() = Some(RateLevel::Frozen);
        let cap = shared.cap.clone();
        let subscribe = async {
            tokio::time::sleep(s(130)).await;
            *cap.lock().unwrap() = Some(s(30));
            stop_at(tx, 70).await;
        };
        let (res, ()) = tokio::join!(polling.run_until_shutdown(&ctx), subscribe);
        res.unwrap();
        assert_eq!(times(&shared), [0, 120], "frozen keeps max");

        let (mut polling, shared, ctx, _tx) = setup(&["a", "b"]);
        *shared.rate.lock().unwrap() = Some(RateLevel::Frozen);
        polling.sync_targets(&ctx).await.unwrap();
        let b = PollTarget::Repo("b".into());
        polling.poll_now(&b, &ctx).await.unwrap();
        let due = polling.target(&b).unwrap().due;
        shared.wake.lock().unwrap().push(b.clone());
        polling
            .poll_now(&PollTarget::Repo("a".into()), &ctx)
            .await
            .unwrap();
        assert_eq!(polling.target(&b).unwrap().due, due, "no wake while frozen");
    }
}
