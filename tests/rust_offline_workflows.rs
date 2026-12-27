use std::sync::Arc;

use panetone::channels::RecordingChannels;
use panetone::domain::{
    AdmissionStatus, AgentBinding, ChannelBinding, ChannelKind, DeliveryState, Route, RouteId,
    SendCommand, SendMode, WorkflowId, WorkflowState,
};
use panetone::service::{FaultInjector, FaultPoint, OfflineService, ServiceError};
use panetone::store::StoreHandle;
use panetone::wakterm::EventRead;
use panetone::wakterm::{FakeWakterm, ProfileKind, TerminalResult, WaktermContract};
use tempfile::tempdir;
use uuid::Uuid;

fn contract() -> WaktermContract {
    WaktermContract::from_golden_json(
        &std::fs::read_to_string("/code/wakterm/docs/agent-api/v1/golden-fixtures.json").unwrap(),
        ProfileKind::Current,
    )
    .unwrap()
}

fn binding(name: &str, incarnation: &str, pane_id: u64) -> AgentBinding {
    AgentBinding {
        agent_id: format!("agent-{name}"),
        incarnation_id: incarnation.into(),
        harness: "codex".into(),
        pane_id: Some(pane_id),
    }
}

fn route(value: u128, title: &str, binding: AgentBinding, channel: ChannelBinding) -> Route {
    Route {
        id: RouteId::new(Uuid::from_u128(value)),
        title: title.into(),
        channels: vec![channel],
        agent: Some(binding),
    }
}

fn command(value: u128, return_final: bool) -> SendCommand {
    SendCommand {
        id: WorkflowId::new(Uuid::from_u128(value)),
        source: "source".into(),
        target: "target".into(),
        message: "do the work".into(),
        return_final,
        mode: SendMode::Idle,
        reply: false,
        timeout_ms: 0,
    }
}

fn routes() -> (Route, Route) {
    (
        route(
            1,
            "source",
            binding("source", "source-incarnation-1", 1),
            ChannelBinding::Signal {
                group_id: "source-group".into(),
                allow_members: false,
                account: None,
                direct: false,
            },
        ),
        route(
            2,
            "target",
            binding("target", "target-incarnation-1", 2),
            ChannelBinding::Telegram { topic_id: 200 },
        ),
    )
}

#[tokio::test]
async fn audit_is_visible_before_exact_target_admission() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let faults = Arc::new(FaultInjector::default());
    let service = OfflineService::with_faults(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
        faults.clone(),
    );
    let (source, target) = routes();
    let ack = service
        .submit(command(10, false), &source, &target, 100)
        .await
        .unwrap();
    assert!(ack.submitted);
    assert_eq!(service.channels().calls().len(), 1);
    assert!(service.channels().calls()[0].body.starts_with("[pending]"));
    assert_eq!(service.wakterm().calls().len(), 1);
    assert_eq!(
        service.wakterm().calls()[0].binding.incarnation_id,
        "target-incarnation-1"
    );
    let hits = faults.hits();
    assert!(
        hits.iter()
            .position(|hit| *hit == FaultPoint::AfterAuditEffect)
            < hits
                .iter()
                .position(|hit| *hit == FaultPoint::AfterPromptEffect)
    );
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn return_final_acknowledgement_explains_asynchronous_delivery() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let service = OfflineService::new(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let (source, target) = routes();
    let ack = service
        .submit(command(11, true), &source, &target, 100)
        .await
        .unwrap();

    assert!(ack.reply_pending);
    assert_eq!(ack.reply_mode, "asynchronous_final_callback");
    assert!(ack.reply_detail.unwrap().contains("does not wait"));
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn long_audit_is_fully_delivered_in_durable_chunks_before_admission() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let service = OfflineService::new(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let (source, target) = routes();
    let mut request = command(101, false);
    request.message = "x".repeat(8000);
    let expected_audit = format!(
        "[pending] {} -> {}\nRequest ID: {}\n\n{}",
        request.source, request.target, request.id, request.message
    );

    service
        .submit(request, &source, &target, 100)
        .await
        .unwrap();

    let calls = service.channels().calls();
    assert_eq!(calls.len(), 3);
    assert_eq!(
        calls[..3]
            .iter()
            .map(|call| call.body.as_str())
            .collect::<String>(),
        expected_audit
    );
    assert!(
        calls[..3]
            .iter()
            .all(|call| call.body.encode_utf16().count() <= 3900)
    );
    assert!(
        calls
            .iter()
            .all(|call| !call.body.starts_with("[submitted]"))
    );
    assert_eq!(service.wakterm().calls().len(), 1);
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn audit_failure_fails_closed_without_a_prompt_effect() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let channels = RecordingChannels::default();
    channels.fail(ChannelKind::Telegram);
    let service = OfflineService::new(store.clone(), FakeWakterm::new(contract()), channels);
    let (source, target) = routes();
    let request = command(11, false);
    assert!(matches!(
        service.submit(request.clone(), &source, &target, 100).await,
        Err(ServiceError::AuditFailed(_))
    ));
    assert!(service.wakterm().calls().is_empty());
    assert_eq!(
        store
            .get_workflow(request.id)
            .await
            .unwrap()
            .unwrap()
            .workflow
            .state,
        WorkflowState::Failed
    );
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn definitive_target_failure_adds_a_linked_visible_failure_annotation() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([AdmissionStatus::Unavailable]);
    let service = OfflineService::new(store.clone(), wakterm, RecordingChannels::default());
    let (source, target) = routes();
    let request = command(111, false);
    assert!(matches!(
        service.submit(request.clone(), &source, &target, 100).await,
        Err(ServiceError::AdmissionRejected {
            state: WorkflowState::Failed,
            status: AdmissionStatus::Unavailable,
            ref detail,
        }) if detail == "fake Unavailable"
    ));
    let stored = store.get_workflow(request.id).await.unwrap().unwrap();
    let receipt = stored
        .workflow
        .target_admission_receipt
        .expect("failure receipt is durable");
    assert_eq!(receipt.status, AdmissionStatus::Unavailable);
    assert_eq!(receipt.detail.as_deref(), Some("fake Unavailable"));
    let calls = service.channels().calls();
    assert_eq!(calls.len(), 2);
    assert!(calls[0].body.starts_with("[pending]"));
    assert!(
        calls[1]
            .body
            .contains("DELIVERY FAILED: Unavailable: fake Unavailable")
    );
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn busy_target_queues_durably_and_re_resolves_the_same_route_before_retry() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("state.sqlite3");
    let store = StoreHandle::open(&path).unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([AdmissionStatus::Busy]);
    let service = OfflineService::new(store.clone(), wakterm, RecordingChannels::default());
    let (source, mut target) = routes();
    let request = command(12, true);
    let queued = service
        .submit(request.clone(), &source, &target, 100)
        .await
        .unwrap();
    assert_eq!(queued.delivery_state, "queued");
    assert!(
        queued
            .delivery_detail
            .as_deref()
            .is_some_and(|detail| detail.contains("Do not send it again"))
    );
    assert!(!queued.submitted);
    assert!(!queued.reply_pending);
    assert_eq!(queued.reply_mode, "asynchronous_final_callback");
    assert!(queued.reply_detail.unwrap().contains("does not wait"));
    assert!(service.wakterm().calls().is_empty());
    drop(service);
    store.shutdown().await.unwrap();

    let reopened = StoreHandle::open(&path).unwrap();
    target.agent = Some(binding("replacement", "target-incarnation-2", 88));
    let service = OfflineService::new(
        reopened.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let submitted = service
        .retry_busy_target(request.id, &target, 200)
        .await
        .unwrap();
    assert!(submitted.submitted);
    let calls = service.wakterm().calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].request_id.as_uuid(), request.id.as_uuid());
    assert_eq!(calls[0].binding.agent_id, "agent-replacement");
    assert_eq!(
        reopened
            .get_workflow(request.id)
            .await
            .unwrap()
            .unwrap()
            .workflow
            .submitted_target
            .unwrap()
            .incarnation_id,
        "target-incarnation-2"
    );
    drop(service);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn busy_target_retry_during_the_queued_status_post_keeps_the_queued_acknowledgement() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([AdmissionStatus::Busy]);
    let faults = Arc::new(FaultInjector::default());
    faults.arm(FaultPoint::AfterReceiptCheckpoint);
    let service =
        OfflineService::with_faults(store.clone(), wakterm, RecordingChannels::default(), faults);
    let (source, target) = routes();
    let request = command(125, true);

    // Stop the sender's request after the busy receipt is saved and before
    // the queued status post, where the busy-target retry can run.
    assert!(matches!(
        service.submit(request.clone(), &source, &target, 100).await,
        Err(ServiceError::Injected(FaultPoint::AfterReceiptCheckpoint))
    ));
    let queued = store.get_workflow(request.id).await.unwrap().unwrap();
    assert_eq!(queued.workflow.state, WorkflowState::AwaitingTargetIdle);
    assert_eq!(queued.response.unwrap()["delivery_state"], "queued");

    let retry = OfflineService::new(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let submitted = retry
        .retry_busy_target(request.id, &target, 200)
        .await
        .unwrap();
    assert!(submitted.submitted);
    drop(retry);
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn explicit_steering_redirects_a_busy_target_once_and_returns_its_acknowledgement() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([AdmissionStatus::Busy]);
    let service = OfflineService::new(store.clone(), wakterm, RecordingChannels::default());
    let (source, target) = routes();
    let mut request = command(120, false);
    request.mode = SendMode::Steer;

    let ack = service
        .submit(request.clone(), &source, &target, 100)
        .await
        .unwrap();
    assert_eq!(ack.delivery_state, "submitted");
    assert!(ack.submitted);
    assert_eq!(service.wakterm().steering_calls().len(), 1);
    assert!(
        service.wakterm().steering_calls()[0]
            .prompt
            .contains("From: source (harness: codex)")
    );

    let duplicate = service
        .submit(request.clone(), &source, &target, 200)
        .await
        .unwrap();
    assert_eq!(duplicate, ack);
    assert_eq!(service.wakterm().steering_calls().len(), 1);
    assert_eq!(service.channels().calls().len(), 1);
    let mut queued_mode = request;
    queued_mode.mode = SendMode::Idle;
    assert!(matches!(
        service.submit(queued_mode, &source, &target, 300).await,
        Err(ServiceError::IdempotencyConflict)
    ));
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_send_that_stops_a_turn_says_so_and_a_blocked_one_waits_with_its_reason() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([AdmissionStatus::Busy, AdmissionStatus::Blocked]);
    let service = OfflineService::new(store.clone(), wakterm, RecordingChannels::default());
    let (source, target) = routes();
    let mut request = command(140, false);
    request.mode = SendMode::Now;
    let ack = service
        .submit(request, &source, &target, 100)
        .await
        .unwrap();
    assert_eq!(ack.delivery_state, "submitted");
    assert_eq!(
        ack.delivery_detail.as_deref(),
        Some("The target's running turn was stopped for the message.")
    );
    assert_eq!(service.wakterm().steering_calls().len(), 1);

    let mut request = command(141, false);
    request.mode = SendMode::Steer;
    let id = request.id;
    let ack = service
        .submit(request, &source, &target, 200)
        .await
        .unwrap();
    assert_eq!(ack.delivery_state, "queued");
    assert!(!ack.submitted);
    assert!(ack.delivery_detail.unwrap().contains("fake Blocked"));
    let state = store
        .get_workflow(id)
        .await
        .unwrap()
        .unwrap()
        .workflow
        .state;
    assert_eq!(state, WorkflowState::AwaitingTargetIdle);
    service.retry_busy_target(id, &target, 300).await.unwrap();
    let state = store
        .get_workflow(id)
        .await
        .unwrap()
        .unwrap()
        .workflow
        .state;
    assert_eq!(state, WorkflowState::Completed);
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_send_that_could_not_stop_the_turn_says_so() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.write_indeterminate_prompts();
    wakterm.script_receipts([AdmissionStatus::Indeterminate; 2]);
    let service = OfflineService::new(store.clone(), wakterm, RecordingChannels::default());
    let (source, target) = routes();
    for (value, mode, not_stopped) in [(150, SendMode::Now, true), (151, SendMode::Steer, false)] {
        let mut request = command(value, false);
        request.mode = mode;
        let ack = service
            .submit(request, &source, &target, 100)
            .await
            .unwrap();
        assert_eq!(ack.delivery_state, "submitted");
        assert_eq!(
            ack.delivery_detail
                .is_some_and(|detail| detail.contains("was not seen to stop")),
            not_stopped
        );
    }
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn explicit_steering_starts_a_normal_turn_when_the_target_is_idle() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let service = OfflineService::new(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let (source, target) = routes();
    let mut request = command(121, false);
    request.mode = SendMode::Steer;

    let ack = service
        .submit(request, &source, &target, 100)
        .await
        .unwrap();
    assert_eq!(ack.delivery_state, "submitted");
    assert!(ack.submitted);
    assert_eq!(service.wakterm().calls().len(), 1);
    assert!(service.wakterm().steering_calls().is_empty());
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn crash_after_durable_steering_receipt_finishes_with_the_same_acknowledgement() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([AdmissionStatus::Busy]);
    let faults = Arc::new(FaultInjector::default());
    faults.arm(FaultPoint::AfterReceiptCheckpoint);
    let service =
        OfflineService::with_faults(store.clone(), wakterm, RecordingChannels::default(), faults);
    let (source, target) = routes();
    let mut request = command(124, false);
    request.mode = SendMode::Steer;

    assert!(matches!(
        service.submit(request.clone(), &source, &target, 100).await,
        Err(ServiceError::Injected(FaultPoint::AfterReceiptCheckpoint))
    ));
    assert_eq!(service.wakterm().steering_calls().len(), 1);
    let ack = service
        .submit(request, &source, &target, 200)
        .await
        .unwrap();
    assert_eq!(ack.delivery_state, "submitted");
    assert_eq!(service.wakterm().steering_calls().len(), 1);
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_reply_request_is_steered_into_a_busy_target_and_opens_a_reply_debt() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([AdmissionStatus::Busy]);
    let service = OfflineService::new(store.clone(), wakterm, RecordingChannels::default());
    let (source, target) = routes();
    let mut request = command(122, false);
    request.mode = SendMode::Steer;
    request.reply = true;

    let ack = service
        .submit(request.clone(), &source, &target, 100)
        .await
        .unwrap();
    assert_eq!(ack.delivery_state, "submitted");
    assert_eq!(ack.reply_mode, "tagged_reply");
    assert!(ack.reply_pending);
    assert!(ack.reply_detail.unwrap().contains("[panetone:reply]"));
    let steered = &service.wakterm().steering_calls()[0].prompt;
    assert!(steered.contains(&format!(
        "\nReply mode: reply requested. When you have the answer, put [panetone:reply {}] on its own line in the same message. Only that message reaches the sender.\n",
        &request.id.to_string()[..8]
    )));
    // Wakterm is not asked to correlate the request with a turn.
    assert!(!store.has_unresolved_terminal().await.unwrap());
    let debt = store.reply_debt(request.id).await.unwrap().unwrap();
    assert_eq!(debt.state, "open");
    assert_eq!(debt.source, source.title);
    assert_eq!(debt.summary, request.message);
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn callback_busy_is_queued_with_one_visible_mirror_and_the_same_callback_id() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([
        AdmissionStatus::Accepted,
        AdmissionStatus::Busy,
        AdmissionStatus::Accepted,
    ]);
    let service = OfflineService::new(store.clone(), wakterm, RecordingChannels::default());
    let (source, target) = routes();
    let request = command(13, true);
    service
        .submit(request.clone(), &source, &target, 100)
        .await
        .unwrap();
    let terminal = TerminalResult {
        workflow_id: request.id,
        source: source.agent.clone().unwrap(),
        target: target.agent.clone().unwrap(),
        status: "completed".into(),
        message: "finished safely".into(),
    };
    let returned = service
        .accept_terminal(terminal, &source, 200)
        .await
        .unwrap();
    assert_eq!(returned.agent.state, DeliveryState::Pending);
    assert_eq!(returned.mirror.state, DeliveryState::Delivered);
    assert_eq!(service.channels().calls().len(), 2);
    assert!(
        service.channels().calls()[1]
            .body
            .contains("[Panetone asynchronous final return]")
    );
    let callback_id = returned.agent.effect_id;
    let delivered = service.retry_pending_return(request.id, 300).await.unwrap();
    assert_eq!(delivered.agent.state, DeliveryState::Delivered);
    assert_eq!(delivered.agent.effect_id, callback_id);
    assert_eq!(service.channels().calls().len(), 2);
    assert_eq!(service.wakterm().calls().len(), 2);
    assert_eq!(service.wakterm().calls()[1].request_id, callback_id);
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn missing_source_agent_keeps_the_result_visible_and_durable() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([AdmissionStatus::Accepted, AdmissionStatus::Unavailable]);
    let service = OfflineService::new(store.clone(), wakterm, RecordingChannels::default());
    let (mut source, target) = routes();
    let request = command(14, true);
    service
        .submit(request.clone(), &source, &target, 100)
        .await
        .unwrap();
    let terminal = TerminalResult {
        workflow_id: request.id,
        source: source.agent.clone().unwrap(),
        target: target.agent.clone().unwrap(),
        status: "completed".into(),
        message: "source has gone away".into(),
    };
    source.agent = None;
    let returned = service
        .accept_terminal(terminal, &source, 200)
        .await
        .unwrap();
    assert_eq!(returned.agent.state, DeliveryState::Pending);
    assert_eq!(returned.mirror.state, DeliveryState::Delivered);
    assert_eq!(store.status().await.unwrap().unresolved_returns, 1);
    assert!(
        service.channels().calls()[1]
            .body
            .contains("source has gone away")
    );
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn unrelated_terminal_identity_is_rejected_without_a_callback_or_mirror() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let service = OfflineService::new(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let (source, target) = routes();
    let request = command(15, true);
    service
        .submit(request.clone(), &source, &target, 100)
        .await
        .unwrap();
    let mut wrong_target = target.agent.clone().unwrap();
    wrong_target.incarnation_id = "unrelated-turn-owner".into();
    let terminal = TerminalResult {
        workflow_id: request.id,
        source: source.agent.clone().unwrap(),
        target: wrong_target,
        status: "completed".into(),
        message: "wrong final".into(),
    };
    assert!(matches!(
        service.accept_terminal(terminal, &source, 200).await,
        Err(ServiceError::TerminalIdentity)
    ));
    assert_eq!(service.channels().calls().len(), 1);
    assert_eq!(service.wakterm().calls().len(), 1);
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn crash_after_prompt_effect_asks_wakterm_again_under_the_same_request_id() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("state.sqlite3");
    let store = StoreHandle::open(&path).unwrap();
    let faults = Arc::new(FaultInjector::default());
    faults.arm(FaultPoint::AfterPromptEffect);
    let service = OfflineService::with_faults(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
        faults,
    );
    let (source, target) = routes();
    let request = command(16, false);
    assert!(matches!(
        service.submit(request.clone(), &source, &target, 100).await,
        Err(ServiceError::Injected(FaultPoint::AfterPromptEffect))
    ));
    let first = service.wakterm().calls();
    assert_eq!(first.len(), 1);
    drop(service);
    store.shutdown().await.unwrap();

    // Wakterm writes a prompt at most once per request ID and answers a
    // repeated request with its first receipt, so the interrupted admission
    // waits in the busy queue to be asked again.
    let reopened = StoreHandle::open(&path).unwrap();
    assert_eq!(
        reopened
            .get_workflow(request.id)
            .await
            .unwrap()
            .unwrap()
            .workflow
            .state,
        WorkflowState::AwaitingTargetIdle
    );
    let replacement = OfflineService::new(
        reopened.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let ack = replacement
        .retry_busy_target(request.id, &target, 200)
        .await
        .unwrap();
    assert!(ack.submitted);
    let again = replacement.wakterm().calls();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].request_id, first[0].request_id);
    assert_eq!(again[0].prompt, first[0].prompt);
    drop(replacement);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn crash_after_audit_effect_replays_only_the_at_least_once_audit() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("state.sqlite3");
    let store = StoreHandle::open(&path).unwrap();
    let faults = Arc::new(FaultInjector::default());
    faults.arm(FaultPoint::AfterAuditEffect);
    let service = OfflineService::with_faults(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
        faults,
    );
    let (source, target) = routes();
    let request = command(161, false);
    assert!(matches!(
        service.submit(request.clone(), &source, &target, 100).await,
        Err(ServiceError::Injected(FaultPoint::AfterAuditEffect))
    ));
    assert_eq!(service.channels().calls().len(), 1);
    assert!(service.wakterm().calls().is_empty());
    drop(service);
    store.shutdown().await.unwrap();

    let reopened = StoreHandle::open(&path).unwrap();
    let replacement = OfflineService::new(
        reopened.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let ack = replacement
        .submit(request, &source, &target, 200)
        .await
        .unwrap();
    assert!(ack.submitted);
    assert_eq!(replacement.wakterm().calls().len(), 1);
    assert_eq!(replacement.channels().calls().len(), 1);
    drop(replacement);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn crash_after_durable_acceptance_finishes_without_a_second_prompt() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("state.sqlite3");
    let store = StoreHandle::open(&path).unwrap();
    let faults = Arc::new(FaultInjector::default());
    faults.arm(FaultPoint::AfterReceiptCheckpoint);
    let service = OfflineService::with_faults(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
        faults,
    );
    let (source, target) = routes();
    let request = command(162, false);
    assert!(matches!(
        service.submit(request.clone(), &source, &target, 100).await,
        Err(ServiceError::Injected(FaultPoint::AfterReceiptCheckpoint))
    ));
    assert_eq!(service.wakterm().calls().len(), 1);
    drop(service);
    store.shutdown().await.unwrap();

    let reopened = StoreHandle::open(&path).unwrap();
    let replacement = OfflineService::new(
        reopened.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let ack = replacement
        .submit(request, &source, &target, 200)
        .await
        .unwrap();
    assert!(ack.submitted);
    assert!(replacement.wakterm().calls().is_empty());
    assert!(replacement.channels().calls().is_empty());
    drop(replacement);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn crash_before_the_busy_queue_checkpoint_requeues_the_admission() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("state.sqlite3");
    let store = StoreHandle::open(&path).unwrap();
    let faults = Arc::new(FaultInjector::default());
    faults.arm(FaultPoint::AfterPromptEffect);
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([AdmissionStatus::Busy]);
    let service =
        OfflineService::with_faults(store.clone(), wakterm, RecordingChannels::default(), faults);
    let (source, target) = routes();
    let request = command(163, false);
    assert!(matches!(
        service.submit(request.clone(), &source, &target, 100).await,
        Err(ServiceError::Injected(FaultPoint::AfterPromptEffect))
    ));
    drop(service);
    store.shutdown().await.unwrap();

    let reopened = StoreHandle::open(&path).unwrap();
    assert_eq!(
        reopened
            .get_workflow(request.id)
            .await
            .unwrap()
            .unwrap()
            .workflow
            .state,
        WorkflowState::AwaitingTargetIdle
    );
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn crash_after_callback_effect_recovers_callback_indeterminate_without_retry() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("state.sqlite3");
    let store = StoreHandle::open(&path).unwrap();
    let faults = Arc::new(FaultInjector::default());
    let service = OfflineService::with_faults(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
        faults.clone(),
    );
    let (source, target) = routes();
    let request = command(17, true);
    service
        .submit(request.clone(), &source, &target, 100)
        .await
        .unwrap();
    faults.arm(FaultPoint::AfterCallbackEffect);
    let terminal = TerminalResult {
        workflow_id: request.id,
        source: source.agent.clone().unwrap(),
        target: target.agent.clone().unwrap(),
        status: "completed".into(),
        message: "done before crash".into(),
    };
    assert!(matches!(
        service.accept_terminal(terminal, &source, 200).await,
        Err(ServiceError::Injected(FaultPoint::AfterCallbackEffect))
    ));
    drop(service);
    store.shutdown().await.unwrap();

    let reopened = StoreHandle::open(&path).unwrap();
    assert_eq!(reopened.status().await.unwrap().unresolved_returns, 1);
    assert!(reopened.pending_returns().await.unwrap().is_empty());
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn replayed_terminal_after_completion_has_no_duplicate_fanout_effects() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let service = OfflineService::new(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let (source, target) = routes();
    let request = command(18, true);
    service
        .submit(request.clone(), &source, &target, 100)
        .await
        .unwrap();
    let terminal = TerminalResult {
        workflow_id: request.id,
        source: source.agent.clone().unwrap(),
        target: target.agent.clone().unwrap(),
        status: "completed".into(),
        message: "replay-safe result".into(),
    };
    service
        .accept_terminal(terminal.clone(), &source, 200)
        .await
        .unwrap();
    let channel_effects = service.channels().calls().len();
    let prompt_effects = service.wakterm().calls().len();
    let returned = service
        .accept_terminal(terminal, &source, 300)
        .await
        .unwrap();
    assert_eq!(returned.agent.state, DeliveryState::Delivered);
    assert_eq!(returned.mirror.state, DeliveryState::Delivered);
    assert_eq!(service.channels().calls().len(), channel_effects);
    assert_eq!(service.wakterm().calls().len(), prompt_effects);
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn replayed_terminal_resumes_after_the_durable_return_checkpoint() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("state.sqlite3");
    let store = StoreHandle::open(&path).unwrap();
    let faults = Arc::new(FaultInjector::default());
    faults.arm(FaultPoint::AfterReturnPersist);
    let service = OfflineService::with_faults(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
        faults,
    );
    let (source, target) = routes();
    let request = command(19, true);
    service
        .submit(request.clone(), &source, &target, 100)
        .await
        .unwrap();
    let terminal = TerminalResult {
        workflow_id: request.id,
        source: source.agent.clone().unwrap(),
        target: target.agent.clone().unwrap(),
        status: "completed".into(),
        message: "resume fanout".into(),
    };
    assert!(matches!(
        service
            .accept_terminal(terminal.clone(), &source, 200)
            .await,
        Err(ServiceError::Injected(FaultPoint::AfterReturnPersist))
    ));
    drop(service);
    store.shutdown().await.unwrap();

    let reopened = StoreHandle::open(&path).unwrap();
    let replacement = OfflineService::new(
        reopened.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let returned = replacement
        .accept_terminal(terminal, &source, 300)
        .await
        .unwrap();
    assert_eq!(returned.agent.state, DeliveryState::Delivered);
    assert_eq!(returned.mirror.state, DeliveryState::Delivered);
    assert_eq!(replacement.channels().calls().len(), 1);
    assert_eq!(replacement.wakterm().calls().len(), 1);
    drop(replacement);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn mirror_acceptance_crash_replays_only_the_at_least_once_destination() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("state.sqlite3");
    let store = StoreHandle::open(&path).unwrap();
    let faults = Arc::new(FaultInjector::default());
    faults.arm(FaultPoint::AfterMirrorEffect);
    let service = OfflineService::with_faults(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
        faults,
    );
    let (source, target) = routes();
    let request = command(20, true);
    service
        .submit(request.clone(), &source, &target, 100)
        .await
        .unwrap();
    let terminal = TerminalResult {
        workflow_id: request.id,
        source: source.agent.clone().unwrap(),
        target: target.agent.clone().unwrap(),
        status: "completed".into(),
        message: "at least once mirror".into(),
    };
    assert!(matches!(
        service
            .accept_terminal(terminal.clone(), &source, 200)
            .await,
        Err(ServiceError::Injected(FaultPoint::AfterMirrorEffect))
    ));
    assert_eq!(service.wakterm().calls().len(), 1);
    drop(service);
    store.shutdown().await.unwrap();

    let reopened = StoreHandle::open(&path).unwrap();
    let replacement = OfflineService::new(
        reopened.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    let returned = replacement
        .accept_terminal(terminal, &source, 300)
        .await
        .unwrap();
    assert_eq!(returned.agent.state, DeliveryState::Delivered);
    assert_eq!(returned.mirror.state, DeliveryState::Delivered);
    assert_eq!(replacement.channels().calls().len(), 1);
    assert_eq!(replacement.wakterm().calls().len(), 1);
    drop(replacement);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn fixture_event_cursor_advances_only_after_a_valid_future_page() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let future = WaktermContract::from_golden_json(
        &std::fs::read_to_string("/code/wakterm/docs/agent-api/v1/golden-fixtures.json").unwrap(),
        ProfileKind::FutureEvents,
    )
    .unwrap();
    let service = OfflineService::new(
        store.clone(),
        FakeWakterm::new(future),
        RecordingChannels::default(),
    );
    let page = service.consume_fixture_events(100).await.unwrap();
    assert!(matches!(
        page,
        EventRead::Events {
            next_after_sequence: 108,
            ..
        }
    ));
    assert_eq!(
        store
            .get_metadata("wakterm_event_cursor".into())
            .await
            .unwrap()
            .as_deref(),
        Some("108")
    );
    assert!(matches!(
        service.consume_fixture_events(12).await.unwrap(),
        EventRead::CursorTooOld { .. }
    ));
    assert_eq!(
        store
            .get_metadata("wakterm_event_cursor".into())
            .await
            .unwrap()
            .as_deref(),
        Some("108")
    );
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn current_live_profile_exposes_the_general_event_cursor_contract() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    let service = OfflineService::new(
        store.clone(),
        FakeWakterm::new(contract()),
        RecordingChannels::default(),
    );
    assert!(matches!(
        service.consume_fixture_events(100).await.unwrap(),
        EventRead::Events { .. }
    ));
    assert_eq!(
        store
            .get_metadata("wakterm_event_cursor".into())
            .await
            .unwrap(),
        Some("108".into())
    );
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_unconfirmed_send_is_not_given_up_while_the_targets_turn_runs() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    store.initialize_event_cursor(100).await.unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([AdmissionStatus::Busy, AdmissionStatus::Busy]);
    wakterm.leave_steering_unacknowledged();
    let service = OfflineService::new(store.clone(), wakterm, RecordingChannels::default());
    let (source, target) = routes();
    store.save_route(target.clone(), 1).await.unwrap();
    let agents = vec![panetone::store::RouteAgent {
        route_id: target.id,
        agent: target.agent.clone().unwrap(),
    }];
    let event = |sequence: u64, kind: &str, input: Option<&str>| {
        serde_json::from_value::<panetone::wakterm::EventRecord>(serde_json::json!({
            "sequence": sequence,
            "event_id": format!("event-{sequence}"),
            "kind": kind,
            "agent_id": "agent-target",
            "incarnation_id": "target-incarnation-1",
            "turn_id": format!("turn-{sequence}"),
            "input_sha256": input.map(panetone::store::DeliveryProof::input_sha256),
        }))
        .unwrap()
    };
    // A long turn is running when both messages are typed.
    store
        .ingest_agent_events(
            100,
            101,
            vec![event(101, "turn_started", None)],
            agents.clone(),
            50,
        )
        .await
        .unwrap();
    let send = |value| {
        let mut request = command(value, false);
        request.mode = SendMode::Steer;
        request.message = format!("status {value}");
        request
    };
    let (late, lost) = (send(140), send(141));
    for request in [&late, &lost] {
        service
            .submit(request.clone(), &source, &target, 100)
            .await
            .unwrap();
    }
    let state = async |id| {
        let record = store.get_workflow(id).await.unwrap().unwrap();
        record.workflow.state
    };

    // Far past the 10 minutes, the turn still runs, so nobody is told.
    let ended = 45 * 60 * 1000;
    assert_eq!(service.settle_unconfirmed_sends(ended).await.unwrap(), 0);
    store
        .ingest_agent_events(
            101,
            102,
            vec![event(102, "turn_final", None)],
            agents.clone(),
            ended,
        )
        .await
        .unwrap();
    assert_eq!(
        service
            .settle_unconfirmed_sends(ended + 1_000)
            .await
            .unwrap(),
        0
    );

    // The agent records one message as the next turn starts.
    let typed = service.wakterm().steering_calls()[0].prompt.clone();
    store
        .ingest_agent_events(
            102,
            103,
            vec![event(103, "turn_started", Some(&typed))],
            agents,
            ended + 2_000,
        )
        .await
        .unwrap();
    assert_eq!(
        service
            .settle_unconfirmed_sends(ended + 3_000)
            .await
            .unwrap(),
        1
    );
    assert_eq!(state(late.id).await, WorkflowState::Completed);
    assert_eq!(state(lost.id).await, WorkflowState::Submitted);

    // The other's sender is told a minute after that turn ended, although
    // another turn is running by then.
    assert_eq!(
        service
            .settle_unconfirmed_sends(ended + 60_000)
            .await
            .unwrap(),
        1
    );
    assert_eq!(state(lost.id).await, WorkflowState::Indeterminate);
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_unacknowledged_steer_waits_for_the_target_to_record_it() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    store.initialize_event_cursor(100).await.unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([
        AdmissionStatus::Busy,
        AdmissionStatus::Busy,
        AdmissionStatus::Busy,
    ]);
    wakterm.leave_steering_unacknowledged();
    let service = OfflineService::new(store.clone(), wakterm, RecordingChannels::default());
    let (source, target) = routes();
    let send = |value| {
        let mut request = command(value, false);
        request.mode = SendMode::Steer;
        request.reply = true;
        request.message = format!("question {value}");
        request
    };
    let taken = send(130);
    let lost = send(131);
    let answered = send(132);
    for request in [&taken, &lost, &answered] {
        service
            .submit(request.clone(), &source, &target, 100)
            .await
            .unwrap();
    }
    let state = |id| {
        let store = store.clone();
        async move {
            store
                .get_workflow(id)
                .await
                .unwrap()
                .unwrap()
                .workflow
                .state
        }
    };
    assert_eq!(state(taken.id).await, WorkflowState::Submitted);
    assert_eq!(service.settle_unconfirmed_sends(200).await.unwrap(), 0);

    // The target records taking the first message.
    let typed = &service.wakterm().steering_calls()[0].prompt;
    let event: panetone::wakterm::EventRecord = serde_json::from_value(serde_json::json!({
        "sequence": 101,
        "event_id": "input-event-101",
        "kind": "input_accepted",
        "agent_id": "agent-target",
        "incarnation_id": "target-incarnation-1",
        "turn_id": "turn-1",
        "input_sha256": panetone::store::DeliveryProof::input_sha256(typed),
    }))
    .unwrap();
    // The third is never recorded as input, but the target answers it.
    let reply: panetone::wakterm::EventRecord = serde_json::from_value(serde_json::json!({
        "sequence": 102,
        "event_id": "reply-event-102",
        "kind": "assistant_message",
        "agent_id": "agent-target",
        "incarnation_id": "target-incarnation-1",
        "turn_id": "turn-2",
        "text": format!("Answer.\n[panetone:reply {}]", answered.id),
    }))
    .unwrap();
    store.save_route(target.clone(), 1).await.unwrap();
    let agents = vec![panetone::store::RouteAgent {
        route_id: target.id,
        agent: target.agent.clone().unwrap(),
    }];
    store
        .ingest_agent_events(100, 102, vec![event, reply], agents, 300)
        .await
        .unwrap();
    // The first is recorded, and the third's reply shows it was taken.
    assert_eq!(service.settle_unconfirmed_sends(300).await.unwrap(), 2);
    assert_eq!(state(taken.id).await, WorkflowState::Completed);
    assert_eq!(state(answered.id).await, WorkflowState::Completed);
    assert_eq!(state(lost.id).await, WorkflowState::Submitted);

    // The second is never recorded: its sender is told when the window ends.
    // The window starts when the steer answered, which is the test clock plus
    // the real time the steer took, so the check runs a minute past it.
    let window_ms = 10 * 60 * 1000;
    assert_eq!(
        service
            .settle_unconfirmed_sends(100 + window_ms - 1)
            .await
            .unwrap(),
        0
    );
    assert_eq!(state(lost.id).await, WorkflowState::Submitted);
    assert_eq!(
        service
            .settle_unconfirmed_sends(100 + window_ms + 60 * 1000)
            .await
            .unwrap(),
        1
    );
    assert_eq!(state(lost.id).await, WorkflowState::Indeterminate);
    // Only the lost message's sender is told.
    let notices = service
        .wakterm()
        .calls()
        .into_iter()
        .filter(|call| call.prompt.starts_with("[Panetone unconfirmed send]"))
        .collect::<Vec<_>>();
    assert_eq!(notices.len(), 1);
    let notice = notices[0].clone();
    assert_eq!(notice.binding.agent_id, "agent-source");
    assert!(notice.prompt.starts_with(&format!(
        "[Panetone unconfirmed send] Your message to target (request {}, \"question 131\") may not have arrived",
        lost.id
    )));
    assert!(
        notice
            .prompt
            .contains(&format!("panetone cancel {}", lost.id))
    );
    drop(service);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_written_but_unconfirmed_prompt_waits_for_the_target_to_record_it() {
    let directory = tempdir().unwrap();
    let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
    store.initialize_event_cursor(100).await.unwrap();
    let wakterm = FakeWakterm::new(contract());
    wakterm.script_receipts([AdmissionStatus::Indeterminate]);
    wakterm.write_indeterminate_prompts();
    let service = OfflineService::new(store.clone(), wakterm, RecordingChannels::default());
    let (source, target) = routes();
    let request = command(140, false);
    let ack = service
        .submit(request.clone(), &source, &target, 100)
        .await
        .unwrap();
    assert!(ack.submitted);
    let state = || {
        let store = store.clone();
        async move {
            store
                .get_workflow(request.id)
                .await
                .unwrap()
                .unwrap()
                .workflow
                .state
        }
    };
    assert_eq!(state().await, WorkflowState::Submitted);

    // The agent starts on it a second after Wakterm stopped watching.
    let typed = &service.wakterm().calls()[0].prompt;
    let event: panetone::wakterm::EventRecord = serde_json::from_value(serde_json::json!({
        "sequence": 101,
        "event_id": "input-event-101",
        "kind": "input_accepted",
        "agent_id": "agent-target",
        "incarnation_id": "target-incarnation-1",
        "turn_id": "turn-1",
        "input_sha256": panetone::store::DeliveryProof::input_sha256(typed),
    }))
    .unwrap();
    store.save_route(target.clone(), 1).await.unwrap();
    let agents = vec![panetone::store::RouteAgent {
        route_id: target.id,
        agent: target.agent.clone().unwrap(),
    }];
    store
        .ingest_agent_events(100, 101, vec![event], agents, 300)
        .await
        .unwrap();
    assert_eq!(service.settle_unconfirmed_sends(300).await.unwrap(), 1);
    assert_eq!(state().await, WorkflowState::Completed);
    drop(service);
    store.shutdown().await.unwrap();
}
