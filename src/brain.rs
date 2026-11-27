use crate::{
    budget::{Budget, History},
    error::{AdmissionError, TrySendError},
};
use governor::{
    Quota, RateLimiter,
    clock::Clock,
    state::{InMemoryState, NotKeyed},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{Instant, sleep_until};

// Governor must consume the exact reading whose arithmetic headroom we checked.
#[derive(Clone, Default)]
struct FrozenClock(Arc<Mutex<Duration>>);
impl Clock for FrozenClock {
    type Instant = Duration;
    fn now(&self) -> Duration {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

enum Pacing {
    Unlimited,
    Invalid,
    Limited {
        limiter: RateLimiter<
            NotKeyed,
            InMemoryState,
            FrozenClock,
            governor::middleware::NoOpMiddleware<Duration>,
        >,
        clock: FrozenClock,
        span: u64,
    },
}

fn pacing_span(quota: Quota) -> Option<u64> {
    let interval = quota.replenish_interval().as_nanos().max(1);
    let span = interval.checked_mul(u128::from(quota.burst_size().get()))?;
    u64::try_from(span).ok()
}

fn pacing_reading(elapsed: Duration, span: u64) -> Result<Duration, AdmissionError> {
    let nanos = elapsed.as_nanos();
    if nanos
        .checked_add(u128::from(span))
        .is_none_or(|n| n > u128::from(u64::MAX))
    {
        return Err(AdmissionError::TimeOverflow);
    }
    Ok(elapsed)
}

impl Pacing {
    fn new(quota: Option<Quota>) -> Self {
        let Some(quota) = quota else {
            return Self::Unlimited;
        };
        let Some(span) = pacing_span(quota) else {
            return Self::Invalid;
        };
        let clock = FrozenClock::default();
        Self::Limited {
            limiter: RateLimiter::direct_with_clock(quota, clock.clone()),
            clock,
            span,
        }
    }

    fn check(&self, elapsed: Duration) -> Result<Option<Duration>, AdmissionError> {
        match self {
            Self::Unlimited => Ok(None),
            Self::Invalid => Err(AdmissionError::TimeOverflow),
            Self::Limited {
                limiter,
                clock,
                span,
            } => {
                let sample = pacing_reading(elapsed, *span)?;
                *clock.0.lock().unwrap_or_else(|e| e.into_inner()) = sample;
                match limiter.check() {
                    Ok(()) => Ok(None),
                    Err(wait) => Ok(Some(wait.wait_time_from(sample))),
                }
            }
        }
    }
}

struct Pause {
    start: Instant,
    duration: Duration,
}
impl Pause {
    fn remaining(&self, now: Instant) -> Duration {
        self.duration
            .saturating_sub(now.saturating_duration_since(self.start))
    }
}

struct State {
    histories: Vec<History>,
    pause: Option<Pause>,
    pacing: Pacing,
    #[cfg(test)]
    fail_reserve_at: Option<usize>,
}

enum WaitReason {
    Pause,
    Budget,
    Pacing,
}

impl State {
    fn step(&mut self, origin: Instant) -> Result<Option<(Instant, WaitReason)>, AdmissionError> {
        if matches!(&self.pacing, Pacing::Invalid) {
            return Err(AdmissionError::TimeOverflow);
        }
        let now = Instant::now();
        let mut delay = self
            .pause
            .as_ref()
            .map_or(Duration::ZERO, |p| p.remaining(now));
        let mut reason = WaitReason::Pause;
        for h in &mut self.histories {
            if let Some(wait) = h.delay(now)
                && wait > delay
            {
                delay = wait;
                reason = WaitReason::Budget;
            }
        }
        if !delay.is_zero() {
            return Ok(Some((checked_sleep_deadline(now, delay)?, reason)));
        }
        for index in 0..self.histories.len() {
            let h = &self.histories[index];
            if h.times.len() == h.times.capacity() {
                #[cfg(test)]
                if self.fail_reserve_at == Some(index) {
                    self.fail_reserve_at = None;
                    return Err(AdmissionError::Capacity(
                        std::collections::VecDeque::<Instant>::new()
                            .try_reserve(usize::MAX)
                            .unwrap_err(),
                    ));
                }
                self.histories[index].times.try_reserve(1)?;
            }
        }
        let pacing_now = Instant::now();
        if let Some(wait) = self
            .pacing
            .check(pacing_now.saturating_duration_since(origin))?
        {
            return Ok(Some((checked_sleep_deadline(pacing_now, wait)?, WaitReason::Pacing)));
        }
        let committed = Instant::now();
        for h in &mut self.histories {
            h.times.push_back(committed);
        }
        Ok(None)
    }
}

fn checked_sleep_deadline(now: Instant, delay: Duration) -> Result<Instant, AdmissionError> {
    let deadline = now.checked_add(delay).ok_or(AdmissionError::TimeOverflow)?;
    // Tokio 1.53 rounds by 999,999ns during registration; recheck on upgrades.
    deadline
        .checked_add(Duration::from_millis(1))
        .ok_or(AdmissionError::TimeOverflow)?;
    Ok(deadline)
}

/// Shared admission, pacing and server-directed pauses. No lock survives an await.
pub(crate) struct Brain {
    origin: Instant,
    state: Mutex<State>,
}

impl Brain {
    pub(crate) fn new(quota: Option<Quota>, budgets: Vec<Budget>) -> Self {
        Self {
            origin: Instant::now(),
            state: Mutex::new(State {
                histories: budgets.into_iter().map(History::new).collect(),
                pause: None,
                pacing: Pacing::new(quota),
                #[cfg(test)]
                fail_reserve_at: None,
            }),
        }
    }

    fn step(&self) -> Result<Option<(Instant, WaitReason)>, AdmissionError> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .step(self.origin)
    }

    pub(crate) async fn wait_for_turn(&self) -> Result<(), AdmissionError> {
        while let Some((deadline, _)) = self.step()? {
            sleep_until(deadline).await;
        }
        Ok(())
    }

    pub(crate) fn try_turn(&self) -> Result<(), TrySendError> {
        match self.step()? {
            None => Ok(()),
            Some((retry_at, WaitReason::Pause)) => Err(TrySendError::Paused { retry_at }),
            Some((retry_at, WaitReason::Budget)) => Err(TrySendError::BudgetExhausted { retry_at }),
            Some((retry_at, WaitReason::Pacing)) => Err(TrySendError::RateLimited { retry_at }),
        }
    }

    pub(crate) fn pause_for(&self, duration: Duration) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if state
            .pause
            .as_ref()
            .is_none_or(|p| p.remaining(now) < duration)
        {
            state.pause = Some(Pause {
                start: now,
                duration,
            });
        }
    }

    #[cfg(test)]
    pub(crate) fn fail_reservation_once(&self, index: usize) {
        self.state.lock().unwrap().fail_reserve_at = Some(index);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroU32;
    use tokio::time::advance;

    fn quota(period: Duration, burst: u32) -> Quota {
        Quota::with_period(period)
            .unwrap()
            .allow_burst(NonZeroU32::new(burst).unwrap())
    }

    #[test]
    fn pacing_arithmetic_boundaries() {
        assert!(matches!(
            Pacing::new(Some(quota(Duration::MAX, 1))),
            Pacing::Invalid
        ));
        assert!(matches!(
            Pacing::new(Some(quota(Duration::from_nanos(u64::MAX), 2))),
            Pacing::Invalid
        ));
        assert!(matches!(
            Pacing::new(Some(quota(Duration::from_nanos(u64::MAX / 2 + 1), 2))),
            Pacing::Invalid
        ));
        let rounded = Quota::per_second(NonZeroU32::new(u32::MAX).unwrap());
        assert_eq!(pacing_span(rounded), Some(u64::from(u32::MAX)));
        let p = Pacing::new(Some(quota(Duration::from_nanos(2), 1)));
        assert!(
            p.check(Duration::from_nanos(u64::MAX - 2))
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            p.check(Duration::from_nanos(u64::MAX - 1)),
            Err(AdmissionError::TimeOverflow)
        ));
    }

    #[test]
    fn pacing_headroom_covers_every_allowed_transition_in_a_bounded_model() {
        const MAX: u64 = 31;
        for interval in 1..=MAX {
            for burst in 1..=8 {
                let span = interval * burst;
                if span > MAX {
                    continue;
                }
                let tolerance = interval * (burst - 1);
                for now in 0..=MAX - span {
                    for tat in 0..=MAX {
                        if now >= tat.saturating_sub(tolerance) {
                            assert!(tat.max(now) + interval <= now + span);
                            assert!(now + span <= MAX);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn frozen_reading_changes_only_when_set() {
        let clock = FrozenClock::default();
        assert_eq!(clock.now(), Duration::ZERO);
        *clock.0.lock().unwrap() = Duration::from_secs(7);
        assert_eq!(clock.now(), clock.clone().now());
        assert_eq!(clock.now(), Duration::from_secs(7));
    }

    #[test]
    fn sleep_deadline_checks_backend_headroom_without_padding() {
        let now = Instant::now();
        assert_eq!(checked_sleep_deadline(now, Duration::ZERO).unwrap(), now);
        assert_eq!(
            checked_sleep_deadline(now, Duration::from_secs(1)).unwrap(),
            now + Duration::from_secs(1)
        );
        let base = std::time::Instant::now();
        let (mut low, mut high) = (0u128, Duration::MAX.as_nanos());
        let duration =
            |n: u128| Duration::new((n / 1_000_000_000) as u64, (n % 1_000_000_000) as u32);
        while low < high {
            let mid = low + (high - low).div_ceil(2);
            if base.checked_add(duration(mid)).is_some() {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        let boundary = Instant::from_std(base.checked_add(duration(low)).unwrap());
        assert!(boundary.checked_add(Duration::ZERO).is_some());
        assert!(matches!(
            checked_sleep_deadline(boundary, Duration::ZERO),
            Err(AdmissionError::TimeOverflow)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn reservation_failure_is_atomic_and_recovers() {
        let brain = Brain::new(
            Some(quota(Duration::from_secs(60), 1)),
            vec![Budget::new(2, Duration::from_secs(60)).unwrap(); 2],
        );
        brain.fail_reservation_once(1);
        assert!(matches!(
            brain.wait_for_turn().await,
            Err(AdmissionError::Capacity(_))
        ));
        {
            let state = brain.state.lock().unwrap();
            assert!(state.histories.iter().all(|h| h.times.is_empty()));
            assert!(state.histories[0].times.capacity() > 0);
        }
        let start = Instant::now();
        brain.wait_for_turn().await.unwrap();
        assert_eq!(start.elapsed(), Duration::ZERO);
        brain.wait_for_turn().await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_secs(60));
    }

    #[tokio::test(start_paused = true)]
    async fn pauses_added_during_pacing_are_rechecked() {
        let brain = Arc::new(Brain::new(Some(quota(Duration::from_secs(1), 1)), vec![]));
        brain.wait_for_turn().await.unwrap();
        let b = brain.clone();
        let waiting = tokio::spawn(async move { b.wait_for_turn().await });
        tokio::task::yield_now().await;
        brain.pause_for(Duration::from_secs(5));
        advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        advance(Duration::from_secs(4)).await;
        waiting.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn huge_pause_fails_closed_without_clearing_it() {
        let brain = Brain::new(None, vec![]);
        brain.pause_for(Duration::MAX);
        brain.pause_for(Duration::from_secs(1));
        assert!(matches!(
            brain.wait_for_turn().await,
            Err(AdmissionError::TimeOverflow)
        ));
        assert!(brain.state.lock().unwrap().pause.is_some());
        assert!(matches!(
            brain.wait_for_turn().await,
            Err(AdmissionError::TimeOverflow)
        ));
    }
    #[tokio::test(start_paused = true)]
    async fn blocked_budget_spends_neither_other_budget_nor_pacing() {
        let brain = Brain::new(
            Some(quota(Duration::from_secs(60), 2)),
            vec![
                Budget::new(2, Duration::from_secs(60)).unwrap(),
                Budget::new(1, Duration::from_secs(3_600)).unwrap(),
            ],
        );
        brain.wait_for_turn().await.unwrap();
        let mut state = brain.state.lock().unwrap();
        assert!(state.step(brain.origin).unwrap().is_some());
        assert!(state.histories.iter().all(|h| h.times.len() == 1));
        assert!(state.pacing.check(Duration::ZERO).unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_pacing_does_not_append_history() {
        let brain = Brain::new(
            Some(quota(Duration::from_secs(60), 1)),
            vec![Budget::new(2, Duration::from_secs(3_600)).unwrap()],
        );
        brain.wait_for_turn().await.unwrap();
        let mut state = brain.state.lock().unwrap();
        assert!(state.step(brain.origin).unwrap().is_some());
        assert_eq!(state.histories[0].times.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn extended_pause_is_rechecked_after_the_original_sleep() {
        let brain = Arc::new(Brain::new(None, vec![]));
        brain.pause_for(Duration::from_secs(1));
        let b = brain.clone();
        let waiting = tokio::spawn(async move { b.wait_for_turn().await });
        tokio::task::yield_now().await;
        brain.pause_for(Duration::from_secs(5));
        advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        advance(Duration::from_secs(4)).await;
        waiting.await.unwrap().unwrap();
    }
}
