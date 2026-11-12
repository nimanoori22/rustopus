mod common;
use common::*;
use rustopus::{Arm, Backoff, Budget, BudgetError, Error, StatusPolicy};
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    task::Poll,
    time::Duration,
};
use tokio::time::{Instant, advance};

async fn pending<F: Future>(mut future: Pin<&mut F>) -> bool {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx).is_pending())).await
}

fn assert_windows(times: &[Instant], budgets: &[(usize, Duration)]) {
    for &now in times {
        for &(limit, window) in budgets {
            let count = times
                .iter()
                .filter(|&&t| t <= now && now.duration_since(t) < window)
                .count();
            assert!(count <= limit, "{count} > {limit} in {window:?}");
        }
    }
}

#[test]
fn validates_definitions_without_a_runtime() {
    assert!(matches!(
        Budget::new(0, Duration::from_secs(1)),
        Err(BudgetError::ZeroRequests)
    ));
    assert!(matches!(
        Budget::new(1, Duration::ZERO),
        Err(BudgetError::ZeroWindow)
    ));
    assert!(matches!(
        Budget::new(1, Duration::MAX),
        Err(BudgetError::WindowTooLarge)
    ));
    Budget::new(2_000, Duration::from_secs(3_600)).unwrap();
}

#[tokio::test(start_paused = true)]
async fn no_budgets_adds_no_delay() {
    let t = Recording::new((0..5).map(|_| resp(200)).collect());
    let arm = Arm::builder().build_with(t.clone());
    let start = Instant::now();
    for _ in 0..5 {
        arm.send(request()).await.unwrap();
    }
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(t.times().len(), 5);
}

#[tokio::test(start_paused = true)]
async fn all_windows_allow_bursts_and_expire_exactly() {
    let t = Recording::new((0..6).map(|_| resp(200)).collect());
    let windows = [(2, 60), (3, 3_600), (4, 86_400)];
    let mut builder = Arm::builder();
    for &(limit, seconds) in &windows {
        builder = builder.budget(Budget::new(limit, Duration::from_secs(seconds)).unwrap());
    }
    let arm = builder.build_with(t.clone());
    let start = Instant::now();
    for _ in 0..6 {
        arm.send(request()).await.unwrap();
    }
    let times = t.times();
    assert_eq!(
        times
            .iter()
            .map(|t| t.duration_since(start).as_secs())
            .collect::<Vec<_>>(),
        [0, 0, 60, 3_600, 86_400, 86_400]
    );
    assert_windows(
        &times,
        &windows.map(|(n, s)| (n as usize, Duration::from_secs(s))),
    );
}

#[tokio::test(start_paused = true)]
async fn waits_until_the_exact_expiration_boundary() {
    let t = Recording::new(vec![resp(200), resp(200)]);
    let arm = Arm::builder()
        .budget(Budget::new(1, Duration::from_secs(60)).unwrap())
        .build_with(t.clone());
    arm.send(request()).await.unwrap();
    let mut next = Box::pin(arm.send(request()));
    assert!(pending(next.as_mut()).await);
    advance(Duration::from_secs(60) - Duration::from_nanos(1)).await;
    assert!(pending(next.as_mut()).await);
    assert_eq!(t.times().len(), 1);
    advance(Duration::from_nanos(1)).await;
    next.await.unwrap();
    assert_eq!(t.times().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn clones_compete_for_one_shared_budget() {
    let t = Recording::new((0..10).map(|_| resp(200)).collect());
    let arm = Arm::builder()
        .budget(Budget::new(2, Duration::from_secs(60)).unwrap())
        .build_with(t.clone());
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..10 {
        let clone = arm.clone();
        tasks.spawn(async move {
            clone.send(request()).await.unwrap();
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    let times = t.times();
    assert_windows(&times, &[(2, Duration::from_secs(60))]);
    assert_eq!(
        times.last().unwrap().duration_since(times[0]),
        Duration::from_secs(240)
    );
}

#[tokio::test(start_paused = true)]
async fn reusing_definition_does_not_share_arm_counters() {
    let budget = Budget::new(1, Duration::from_secs(60)).unwrap();
    let a = Recording::new(vec![resp(200)]);
    let b = Recording::new(vec![resp(200)]);
    let first = Arm::builder().budget(budget).build_with(a.clone());
    let second = Arm::builder().budget(budget).build_with(b.clone());
    let start = Instant::now();
    first.send(request()).await.unwrap();
    second.send(request()).await.unwrap();
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn policy_swap_preserves_budgets_and_retries_are_counted() {
    let t = Recording::new(vec![resp(503), resp(200)]);
    let arm = Arm::builder()
        .budget(Budget::new(1, Duration::from_secs(60)).unwrap())
        .policy(StatusPolicy::new())
        .backoff(Backoff::constant(Duration::ZERO))
        .build_with(t.clone());
    arm.send(request()).await.unwrap();
    let times = t.times();
    assert_eq!(times[1].duration_since(times[0]), Duration::from_secs(60));
}

#[tokio::test(start_paused = true)]
async fn cancellation_while_waiting_reserves_nothing() {
    let t = Recording::new(vec![resp(200), resp(200)]);
    let arm = Arm::builder()
        .budget(Budget::new(1, Duration::from_secs(60)).unwrap())
        .build_with(t.clone());
    arm.send(request()).await.unwrap();
    let mut waiting = Box::pin(arm.send(request()));
    assert!(pending(waiting.as_mut()).await);
    drop(waiting);
    advance(Duration::from_secs(60)).await;
    arm.send(request()).await.unwrap();
    assert_eq!(t.times().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn timeout_covers_waiting_and_leaves_capacity_available() {
    let t = Recording::new(vec![resp(200), resp(200)]);
    let arm = Arm::builder()
        .budget(Budget::new(1, Duration::from_secs(60)).unwrap())
        .total_timeout(Duration::from_secs(1))
        .build_with(t.clone());
    arm.send(request()).await.unwrap();
    assert!(matches!(arm.send(request()).await, Err(Error::Deadline)));
    assert_eq!(t.times().len(), 1);
    advance(Duration::from_secs(60)).await;
    arm.send(request()).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn transport_failures_consume_the_admitted_budget() {
    use rustopus::{TransportError, TransportErrorKind};
    let t = Recording::new(vec![
        Err(TransportError::new(TransportErrorKind::Timeout, "timeout")),
        resp(200),
    ]);
    let arm = Arm::builder()
        .budget(Budget::new(1, Duration::from_secs(60)).unwrap())
        .backoff(Backoff::constant(Duration::ZERO))
        .build_with(t.clone());
    arm.send(request()).await.unwrap();
    let times = t.times();
    assert_eq!(times[1].duration_since(times[0]), Duration::from_secs(60));
}

#[tokio::test(start_paused = true)]
async fn cancelling_an_admitted_transport_does_not_refund() {
    use rustopus::{Outcome, Transport, TransportError};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    #[derive(Clone)]
    struct Gate(Arc<AtomicUsize>);
    impl Transport for Gate {
        async fn send(&self, _: reqwest::Request) -> Result<Outcome, TransportError> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                std::future::pending::<()>().await;
            }
            resp(200)
        }
    }
    let t = Gate(Arc::new(AtomicUsize::new(0)));
    let arm = Arm::builder()
        .budget(Budget::new(1, Duration::from_secs(60)).unwrap())
        .build_with(t.clone());
    let mut first = Box::pin(arm.send(request()));
    assert!(pending(first.as_mut()).await);
    assert_eq!(t.0.load(Ordering::SeqCst), 1);
    drop(first);
    let start = Instant::now();
    arm.send(request()).await.unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(60));
    assert_eq!(t.0.load(Ordering::SeqCst), 2);
}
