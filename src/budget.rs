use std::{collections::VecDeque, time::Duration};
use tokio::time::Instant;

/// An independently optional rolling request budget. Contains configuration,
/// not counters: reusing it in different arms does not share their histories.
#[derive(Debug, Clone, Copy)]
pub struct Budget {
    pub(crate) max_requests: usize,
    pub(crate) window: Duration,
}

/// Invalid rolling-budget configuration.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BudgetError {
    #[error("request count must be positive")]
    ZeroRequests,
    #[error("rolling window must be nonzero")]
    ZeroWindow,
    #[error("request count exceeds this platform's history capacity")]
    CountTooLarge,
    #[error("rolling window cannot be represented by the monotonic clock")]
    WindowTooLarge,
}

impl Budget {
    /// Define at most `max_requests` admissions in any rolling `window`.
    /// Validates representability, not available memory. No history is allocated.
    /// Works outside a Tokio runtime; later timer/allocation failures are returned
    /// by `Arm::send` as admission errors.
    pub fn new(max_requests: u32, window: Duration) -> Result<Self, BudgetError> {
        if max_requests == 0 {
            return Err(BudgetError::ZeroRequests);
        }
        if window.is_zero() {
            return Err(BudgetError::ZeroWindow);
        }
        let max_requests = usize::try_from(max_requests).map_err(|_| BudgetError::CountTooLarge)?;
        if max_requests
            .checked_mul(size_of::<Instant>())
            .is_none_or(|bytes| bytes > isize::MAX as usize)
        {
            return Err(BudgetError::CountTooLarge);
        }
        if std::time::Instant::now().checked_add(window).is_none() {
            return Err(BudgetError::WindowTooLarge);
        }
        Ok(Self {
            max_requests,
            window,
        })
    }
}

pub(crate) struct History {
    pub(crate) budget: Budget,
    pub(crate) times: VecDeque<Instant>,
}

impl History {
    pub(crate) fn new(budget: Budget) -> Self {
        Self {
            budget,
            times: VecDeque::new(),
        }
    }

    pub(crate) fn delay(&mut self, now: Instant) -> Option<Duration> {
        while self
            .times
            .front()
            .is_some_and(|&t| now.saturating_duration_since(t) >= self.budget.window)
        {
            self.times.pop_front();
        }
        if self.times.len() < self.budget.max_requests {
            return None;
        }
        Some(
            self.budget
                .window
                .saturating_sub(now.saturating_duration_since(*self.times.front().unwrap())),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn history_storage_measurement() {
        let now = Instant::now();
        let mut payload = 0;
        let mut allocated = 0;
        for count in [200, 20_000, 100_000] {
            let mut h = History::new(Budget::new(count, Duration::from_secs(86_400)).unwrap());
            for _ in 0..count {
                h.times.try_reserve(1).unwrap();
                h.times.push_back(now);
            }
            assert!(h.delay(now).is_some());
            assert_eq!(h.times.len(), count as usize);
            payload += h.times.len() * size_of::<Instant>();
            allocated += h.times.capacity() * size_of::<Instant>();
            assert!(h.delay(now + Duration::from_secs(86_400)).is_none());
            assert!(h.times.is_empty());
        }
        println!(
            "timestamp_bytes={} payload_bytes={payload} retained_capacity_bytes={allocated}",
            size_of::<Instant>()
        );
    }
}
