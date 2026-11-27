mod common;

use common::{Recording, request, resp, resp_retry_after};
use rustopus::{Arm, Budget, Outcome, Transport, TransportError, TransportErrorKind, TrySendError};
use std::{sync::Arc, time::Duration};
use tokio::{sync::Notify, time::Instant};

#[tokio::test(start_paused = true)]
async fn denial_uses_shared_rate_and_budget_without_counting_again() {
    let transport = Recording::new(vec![resp(200), resp(200), resp(200)]);
    let arm = Arm::builder()
        .per_second(1)
        .budget(Budget::new(2, Duration::from_secs(60)).unwrap())
        .build_with(transport.clone());
    let start = Instant::now();
    arm.send(request()).await.unwrap();
    let other = arm.clone();
    assert!(matches!(
        other.try_send_once(request()).await,
        Err(TrySendError::RateLimited { retry_at }) if retry_at == start + Duration::from_secs(1)
    ));
    assert_eq!(Instant::now(), start);
    tokio::time::advance(Duration::from_secs(1)).await;
    other.try_send_once(request()).await.unwrap();
    assert!(matches!(
        arm.try_send_once(request()).await,
        Err(TrySendError::BudgetExhausted { retry_at })
            if retry_at == start + Duration::from_secs(60)
    ));
    assert_eq!(Instant::now(), start + Duration::from_secs(1));
    tokio::time::advance(Duration::from_secs(59)).await;
    arm.try_send_once(request()).await.unwrap();
    assert_eq!(transport.times().len(), 3);
}

#[tokio::test(start_paused = true)]
async fn single_attempt_keeps_response_and_transport_error_and_honors_existing_pause() {
    let failure = TransportError::new(TransportErrorKind::Timeout, "scripted timeout");
    let transport = Recording::new(vec![
        resp_retry_after(429, 5),
        Err(failure),
        resp_retry_after(429, 3),
        resp(200),
    ]);
    let arm = Arm::builder().max_attempts(1).build_with(transport.clone());
    let start = Instant::now();
    let response = arm.try_send_once(request()).await.unwrap();
    assert_eq!(response.status, 429);
    assert_eq!(response.headers["retry-after"], "5");
    assert_eq!(response.body.as_ref(), b"{}");
    assert!(matches!(
        arm.try_send_once(request()).await,
        Err(TrySendError::Transport(error)) if error.kind() == TransportErrorKind::Timeout
    ));
    assert!(arm.send(request()).await.is_err());
    assert!(matches!(
        arm.try_send_once(request()).await,
        Err(TrySendError::Paused { retry_at }) if retry_at == start + Duration::from_secs(3)
    ));
    assert_eq!(Instant::now(), start);
    tokio::time::advance(Duration::from_secs(3)).await;
    arm.try_send_once(request()).await.unwrap();
    assert_eq!(transport.times().len(), 4);
}

struct HeldTransport {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

impl Transport for HeldTransport {
    async fn send(&self, _: reqwest::Request) -> Result<Outcome, TransportError> {
        self.started.notify_one();
        self.release.notified().await;
        resp(200)
    }
}

#[tokio::test(start_paused = true)]
async fn busy_clone_rejects_without_spending_budget_and_slot_can_be_reused() {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let arm = Arm::builder()
        .suckers(1)
        .budget(Budget::new(2, Duration::from_secs(60)).unwrap())
        .build_with(HeldTransport {
            started: started.clone(),
            release: release.clone(),
        });
    let other = arm.clone();
    let first = tokio::spawn(async move { other.try_send_once(request()).await });
    started.notified().await;
    let result = tokio::time::timeout(Duration::from_secs(1), arm.try_send_once(request()))
        .await
        .unwrap();
    assert!(matches!(result, Err(TrySendError::AtCapacity)));
    release.notify_one();
    first.await.unwrap().unwrap();

    release.notify_one();
    arm.try_send_once(request()).await.unwrap();
}
