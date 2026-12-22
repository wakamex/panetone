use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::json;
use thiserror::Error;

use crate::channels::{RealChannels, RecordingChannels};
use crate::domain::{
    AdmissionStatus, AgentBinding, CallbackDelivery, ChannelBinding, ChannelKind, DeliveryState,
    EffectId, OutboxItem, OutboxState, Route, RouteId, SendCommand, WorkflowId, WorkflowState,
    signal_group_account, strip_invisible,
};
use crate::store::{
    ClaimResult, DeliveryProof, DestinationDelivery, ReplyDebt, ReturnDelivery, StoreError,
    StoreHandle, StoredWorkflow,
};

/// How long a message steered into a busy target without acknowledgement
/// waits for the target to record taking it. Wakterm submits a steer an agent
/// left in its input box when the turn ends, following it for 10 minutes.
const SEND_PROOF_WINDOW_MS: i64 = 10 * 60 * 1000;
/// How long a workflow waits for the outbox worker to finish sending a post
/// it took first; longer than a Telegram send's own deadline.
const OUTBOX_HANDOFF_WAIT: std::time::Duration = std::time::Duration::from_secs(60);
use crate::wakterm::{
    ContractError, EventRead, FakeWakterm, TerminalResult, WaktermCli, WaktermCliError,
};

const ACCEPTED_DETAIL: &str = "prompt accepted by Wakterm";
const UNCONFIRMED_DETAIL: &str =
    "prompt written but not confirmed; waiting for the agent to record it";
const QUEUED_DETAIL: &str = "The target is busy, so the message is queued and Panetone delivers it when the target is idle. Do not send it again.";
const STEERED_DETAIL: &str =
    "The target was busy, so the message was delivered into its active turn.";
const TAGGED_REPLY_DETAIL: &str = "The target owes you a reply until it sends a message tagged [panetone:reply]; it arrives as a separate cross-agent message, in this turn or a later one. Panetone reminds the target after its turns until then, and panetone cancel REQUEST_ID withdraws the request.";
const ASYNC_REPLY_DETAIL: &str = "This command does not wait for completion. Panetone mirrors the final to the source route's channel when it arrives and delivers the agent callback when the source agent is idle.";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ServiceAck {
    pub accepted: bool,
    pub delivery_state: String,
    pub submitted: bool,
    /// What a `queued` state means for the sender, so `submitted: false`
    /// is not read as a failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_detail: Option<String>,
    pub reply_pending: bool,
    #[serde(default)]
    pub reply_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steering_acknowledged: Option<bool>,
}

impl ServiceAck {
    fn queued(command: &SendCommand) -> Self {
        Self::new("queued", false, command)
    }

    fn submitted(command: &SendCommand) -> Self {
        Self::new("submitted", true, command)
    }

    fn steered(acknowledged: bool, command: &SendCommand) -> Self {
        Self {
            delivery_detail: Some(STEERED_DETAIL.into()),
            steering_acknowledged: Some(acknowledged),
            ..Self::new("steered", true, command)
        }
    }

    fn new(delivery_state: &str, submitted: bool, command: &SendCommand) -> Self {
        let (reply_mode, reply_detail) = reply_mode(command);
        Self {
            accepted: true,
            delivery_state: delivery_state.into(),
            submitted,
            delivery_detail: (delivery_state == "queued").then(|| QUEUED_DETAIL.into()),
            reply_pending: reply_detail.is_some() && (submitted || command.reply),
            reply_mode: reply_mode.into(),
            reply_detail: reply_detail.map(str::to_owned),
            steering_acknowledged: None,
        }
    }

    fn restore_explanation(mut self, command: &SendCommand) -> Self {
        if self.reply_mode.is_empty() {
            let (reply_mode, reply_detail) = reply_mode(command);
            self.reply_mode = reply_mode.into();
            self.reply_detail = self
                .reply_detail
                .or_else(|| reply_detail.map(str::to_owned));
        }
        self
    }
}

/// The first line of a request, shortened, to remind both sides what a
/// reply answers.
/// The first two lines of a post about a request's delivery, such as
/// `[queued] w3sim -> w3carbon` and `Request ID: ...`.
fn request_status_header(state: &str, command: &SendCommand) -> String {
    format!(
        "[{state}] {} -> {}\nRequest ID: {}",
        command.source, command.target, command.id
    )
}

/// The state and request ID of a post about a request's delivery, read from
/// the header [`request_status_header`] writes.
pub(crate) fn request_status(body: &str) -> Option<(&str, uuid::Uuid)> {
    let mut lines = body.lines();
    let (state, route) = lines.next()?.strip_prefix('[')?.split_once("] ")?;
    let request_id = lines.next()?.strip_prefix("Request ID: ")?;
    if state.is_empty() || state.contains(' ') || !route.contains(" -> ") {
        return None;
    }
    Some((state, uuid::Uuid::parse_str(request_id).ok()?))
}

/// How many notices from outside senders one prompt carries in full; the ones
/// before them are shortened to a line each.
const FULL_NOTICES: usize = 10;

/// The prompt that carries several queued messages, oldest first. When many
/// notices from outside senders waited, such as job results during a long
/// turn, all but the newest are one line each. Messages from other agents,
/// urgent ones and ones that ask for a reply are always whole.
fn batch_prompt(records: &[StoredWorkflow], target_harness: &str) -> String {
    let is_notice = |record: &StoredWorkflow| {
        record.workflow.observed_source.harness == "external"
            && !record.command.reply
            && !record.command.steer
    };
    let notices = records.iter().filter(|record| is_notice(record)).count();
    let mut to_shorten = notices.saturating_sub(FULL_NOTICES);
    let mut lines = Vec::new();
    let mut whole = Vec::new();
    for record in records {
        if to_shorten > 0 && is_notice(record) {
            to_shorten -= 1;
            let time = chrono::DateTime::from_timestamp_millis(record.created_at_ms)
                .map(|time| {
                    time.with_timezone(&chrono::Local)
                        .format("%b %-d %-I:%M %p")
                        .to_string()
                })
                .unwrap_or_default();
            lines.push(format!(
                "- {time}, {}, {}: {}",
                &record.command.id.to_string()[..8],
                record.command.source,
                request_summary(&strip_invisible(&record.command.message))
            ));
        } else {
            whole.push(FakeWakterm::envelope(
                &record.command,
                &record.workflow.observed_source.harness,
                target_harness,
            ));
        }
    }
    let count = records.len();
    let whole = whole.join("\n\n");
    if lines.is_empty() {
        return format!("{count} messages arrived while you were busy, oldest first:\n\n{whole}");
    }
    format!(
        "{count} messages arrived while you were busy.\n\nThe {} oldest notices, shortened to the first line of each; `panetone show ID` prints one whole:\n{}\n\nThe others, whole, oldest first:\n\n{whole}",
        lines.len(),
        lines.join("\n")
    )
}

/// Whether an outside sender marked a send urgent. Its posts in the target's
/// channel are left to the outbox worker, since a stalled channel must not
/// hold up the message.
fn is_urgent(record: &StoredWorkflow) -> bool {
    record.command.steer && record.workflow.observed_source.harness == "external"
}

/// A post to a target's channel about the delivery of one or more sends.
struct StatusPost {
    /// The send the post is stored under.
    workflow_id: WorkflowId,
    id: EffectId,
    route_id: RouteId,
    sender_harness: Option<String>,
    source_agent: Option<AgentBinding>,
    body: String,
}

/// The one post about several sends delivered, or not, in one prompt. It
/// names no agent, so readers of the feed show it as a notice.
fn batch_status(records: &[StoredWorkflow], purpose: &str, detail: &str) -> StatusPost {
    let first = &records[0];
    StatusPost {
        workflow_id: first.command.id,
        id: EffectId::named(first.command.id, &format!("target-batch-{purpose}")),
        route_id: first.workflow.target_route_id,
        sender_harness: None,
        source_agent: None,
        body: format!(
            "[{purpose}] {} queued messages -> {}\n{detail}",
            records.len(),
            first.command.target
        ),
    }
}

pub fn request_summary(message: &str) -> String {
    const MAX_CHARS: usize = 120;
    let line = message
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("");
    match line.char_indices().nth(MAX_CHARS) {
        Some((end, _)) => format!("{}…", &line[..end]),
        None => line.to_owned(),
    }
}

/// How the sender of a command receives its reply, if it asked for one.
fn reply_mode(command: &SendCommand) -> (&'static str, Option<&'static str>) {
    if command.reply {
        ("tagged_reply", Some(TAGGED_REPLY_DETAIL))
    } else if command.return_final {
        ("asynchronous_final_callback", Some(ASYNC_REPLY_DETAIL))
    } else {
        ("none", None)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FaultPoint {
    AfterClaim,
    AfterAuditEffect,
    AfterAuditCheckpoint,
    AfterAdmissionPrepared,
    AfterPromptEffect,
    AfterSteeringEffect,
    AfterReceiptCheckpoint,
    AfterReturnPersist,
    AfterMirrorEffect,
    AfterCallbackPrepared,
    AfterCallbackEffect,
}

#[derive(Default)]
pub struct FaultInjector {
    armed: Mutex<Option<FaultPoint>>,
    hits: Mutex<Vec<FaultPoint>>,
}

impl FaultInjector {
    pub fn arm(&self, point: FaultPoint) {
        *self.armed.lock().expect("fault lock is healthy") = Some(point);
    }

    pub fn hits(&self) -> Vec<FaultPoint> {
        self.hits
            .lock()
            .expect("fault history lock is healthy")
            .clone()
    }

    fn hit(&self, point: FaultPoint) -> Result<(), ServiceError> {
        self.hits
            .lock()
            .expect("fault history lock is healthy")
            .push(point);
        let mut armed = self.armed.lock().expect("fault lock is healthy");
        if *armed == Some(point) {
            *armed = None;
            return Err(ServiceError::Injected(point));
        }
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum ServiceError {
    #[error("route {0} is not available")]
    RouteUnavailable(String),
    #[error("route {0} has no messaging-channel binding")]
    MissingChannel(String),
    #[error("the request id was already used with different content")]
    IdempotencyConflict,
    #[error("the request id payload has expired and remains reserved in state {0}")]
    Expired(String),
    #[error("audit delivery failed before prompt submission: {0}")]
    AuditFailed(String),
    #[error("target admission failed in state {0:?}")]
    AdmissionFailed(WorkflowState),
    #[error("target admission failed in state {state:?}: {status:?}: {detail}")]
    AdmissionRejected {
        state: WorkflowState,
        status: AdmissionStatus,
        detail: String,
    },
    #[error("adapter operation became uncertain: {0}")]
    Adapter(String),
    #[error("the target cannot take input now: {0}")]
    TargetBlocked(String),
    #[error("terminal result does not match the persisted workflow identity")]
    TerminalIdentity,
    #[error("the workflow is missing or not awaiting this operation")]
    NotPending,
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("invalid workflow transition: {0}")]
    Workflow(#[from] crate::domain::WorkflowError),
    #[error("stored service acknowledgement is invalid: {0}")]
    StoredAck(#[from] serde_json::Error),
    #[error(transparent)]
    Contract(#[from] ContractError),
    #[error("injected crash boundary at {0:?}")]
    Injected(FaultPoint),
}

pub struct OfflineService {
    store: StoreHandle,
    wakterm: WaktermBackend,
    channels: ChannelBackend,
    faults: Arc<FaultInjector>,
}

enum WaktermBackend {
    Fake(FakeWakterm),
    Real(WaktermCli),
}

enum ChannelBackend {
    Fake(RecordingChannels),
    Real(RealChannels),
}

impl WaktermBackend {
    async fn admit(
        &self,
        request_id: EffectId,
        binding: &AgentBinding,
        prompt: String,
        return_final: bool,
        timeout_ms: u64,
    ) -> Result<crate::domain::AdmissionReceipt, ServiceError> {
        match self {
            Self::Fake(wakterm) => {
                wakterm.wait_while_held(&binding.agent_id).await;
                Ok(wakterm.admit(request_id, binding, prompt, return_final))
            }
            Self::Real(wakterm) => wakterm
                .admit(request_id, binding, &prompt, return_final, timeout_ms)
                .await
                .map_err(|error| ServiceError::Adapter(error.to_string())),
        }
    }

    async fn steer(
        &self,
        binding: &AgentBinding,
        prompt: String,
        now: bool,
    ) -> Result<bool, ServiceError> {
        match self {
            Self::Fake(wakterm) => Ok(wakterm.steer(binding, prompt)),
            Self::Real(wakterm) => wakterm
                .steer(binding, &prompt, now)
                .await
                .map(|receipt| {
                    if let Some(send_now) = receipt.send_now.as_ref().filter(|sent| !sent.pressed) {
                        let detail = send_now.detail.as_deref().unwrap_or("no reason given");
                        tracing::warn!(agent = %binding.agent_id, detail, "an urgent message waits for the running tool calls");
                    }
                    receipt.acknowledged()
                })
                .map_err(|error| match error {
                    WaktermCliError::TargetBlocked(detail) => ServiceError::TargetBlocked(detail),
                    error => ServiceError::Adapter(error.to_string()),
                }),
        }
    }
}

impl ChannelBackend {
    /// Sends one item. `repeatable` marks Panetone's own audit and status
    /// lines, which may appear twice: a send that may or may not have posted
    /// is then tried again rather than failing the workflow it is part of.
    async fn send(
        &self,
        item: &OutboxItem,
        signal_account: Option<&str>,
        repeatable: bool,
    ) -> Result<String, ServiceError> {
        match self {
            Self::Fake(channels) => channels
                .send(item)
                .map_err(|error| ServiceError::Adapter(error.to_string())),
            Self::Real(channels) => {
                // A rate limit posted nothing, and the client waits it out
                // before its next send, so a short one is retried rather than
                // failing the send it is part of.
                let mut attempt = 0;
                loop {
                    attempt += 1;
                    match channels.send_as(item, signal_account).await {
                        Ok(receipt) => return Ok(receipt.external_id),
                        Err(crate::channels::ChannelDeliveryError::RateLimited {
                            retry_after_secs,
                            ..
                        }) if attempt < 4 && retry_after_secs <= 60 => continue,
                        Err(error) if repeatable && attempt < 3 && error.may_have_delivered() => {
                            tracing::warn!(%error, attempt, "uncertain audit post; posting it again");
                            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                        }
                        Err(error) => return Err(ServiceError::Adapter(error.to_string())),
                    }
                }
            }
        }
    }
}

impl OfflineService {
    pub fn new(store: StoreHandle, wakterm: FakeWakterm, channels: RecordingChannels) -> Self {
        Self {
            store,
            wakterm: WaktermBackend::Fake(wakterm),
            channels: ChannelBackend::Fake(channels),
            faults: Arc::new(FaultInjector::default()),
        }
    }

    pub fn with_faults(
        store: StoreHandle,
        wakterm: FakeWakterm,
        channels: RecordingChannels,
        faults: Arc<FaultInjector>,
    ) -> Self {
        Self {
            store,
            wakterm: WaktermBackend::Fake(wakterm),
            channels: ChannelBackend::Fake(channels),
            faults,
        }
    }

    pub fn new_real(store: StoreHandle, wakterm: WaktermCli, channels: RealChannels) -> Self {
        Self {
            store,
            wakterm: WaktermBackend::Real(wakterm),
            channels: ChannelBackend::Real(channels),
            faults: Arc::new(FaultInjector::default()),
        }
    }

    pub fn wakterm(&self) -> &FakeWakterm {
        match &self.wakterm {
            WaktermBackend::Fake(wakterm) => wakterm,
            WaktermBackend::Real(_) => panic!("real service has no recording Wakterm adapter"),
        }
    }

    pub fn channels(&self) -> &RecordingChannels {
        match &self.channels {
            ChannelBackend::Fake(channels) => channels,
            ChannelBackend::Real(_) => panic!("real service has no recording channel adapter"),
        }
    }

    async fn deliver_channel_effect(
        &self,
        workflow_id: WorkflowId,
        item: OutboxItem,
        now_ms: i64,
        fault_after_send: Option<FaultPoint>,
        repeatable: bool,
    ) -> Result<String, ServiceError> {
        let chunks = self
            .store
            .enqueue_outbox(Some(workflow_id), item, now_ms)
            .await?;
        let mut last_receipt = String::new();
        for mut chunk in chunks {
            if chunk.state == OutboxState::Delivered {
                if let Some(receipt) = chunk.external_receipt {
                    last_receipt = receipt;
                }
                continue;
            }
            if chunk.state == OutboxState::Indeterminate {
                return Err(ServiceError::Adapter(format!(
                    "outbox chunk {} is indeterminate",
                    chunk.id
                )));
            }
            let from = chunk.state;
            chunk.state = OutboxState::Delivering;
            chunk.attempts += 1;
            chunk.last_error = None;
            // The outbox worker may have taken the post since it was queued;
            // it is then sent once, by the worker, and its result used here.
            if !self.store.claim_outbox(chunk.clone(), from, now_ms).await? {
                last_receipt = self.await_outbox_delivery(chunk.id).await?;
                continue;
            }
            let routes = match chunk.kind {
                ChannelKind::Signal => self.store.list_routes().await?,
                ChannelKind::Telegram => Vec::new(),
            };
            let signal_account = signal_group_account(&routes, chunk.route_id, &chunk.destination);
            match self.channels.send(&chunk, signal_account, repeatable).await {
                Ok(receipt) => {
                    if let Some(point) = fault_after_send {
                        self.faults.hit(point)?;
                    }
                    chunk.state = OutboxState::Delivered;
                    chunk.external_receipt = Some(receipt.clone());
                    self.store.save_outbox(chunk, now_ms).await?;
                    last_receipt = receipt;
                }
                Err(error) => {
                    chunk.state = OutboxState::Failed;
                    chunk.last_error = Some(error.to_string());
                    self.store.save_outbox(chunk, now_ms).await?;
                    return Err(error);
                }
            }
        }
        Ok(last_receipt)
    }

    /// Waits for the outbox worker to finish sending a post, and returns its
    /// receipt.
    async fn await_outbox_delivery(&self, id: EffectId) -> Result<String, ServiceError> {
        let deadline = std::time::Instant::now() + OUTBOX_HANDOFF_WAIT;
        loop {
            match self.store.get_outbox(id).await? {
                Some((item, _)) if item.state == OutboxState::Delivered => {
                    return Ok(item.external_receipt.unwrap_or_default());
                }
                Some((item, _))
                    if matches!(item.state, OutboxState::Failed | OutboxState::Indeterminate) =>
                {
                    return Err(ServiceError::Adapter(format!(
                        "outbox post {id} ended {:?}: {}",
                        item.state,
                        item.last_error.unwrap_or_default()
                    )));
                }
                None => {
                    return Err(ServiceError::Adapter(format!(
                        "outbox post {id} is missing"
                    )));
                }
                Some(_) if std::time::Instant::now() >= deadline => {
                    return Err(ServiceError::Adapter(format!(
                        "outbox post {id} is still being delivered by the outbox worker"
                    )));
                }
                Some(_) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            }
        }
    }

    pub async fn consume_fixture_events(
        &self,
        after_sequence: u64,
    ) -> Result<EventRead, ServiceError> {
        let page = match &self.wakterm {
            WaktermBackend::Fake(wakterm) => wakterm.read_events(after_sequence)?,
            WaktermBackend::Real(_) => EventRead::Unsupported,
        };
        if let EventRead::Events {
            next_after_sequence,
            ..
        } = &page
        {
            self.store
                .set_metadata(
                    "wakterm_event_cursor".into(),
                    next_after_sequence.to_string(),
                )
                .await?;
        }
        Ok(page)
    }

    pub async fn submit(
        &self,
        command: SendCommand,
        source: &Route,
        target: &Route,
        now_ms: i64,
    ) -> Result<ServiceAck, ServiceError> {
        let source_binding = available_agent(source)?;
        let target_binding = available_agent(target)?;
        let claim = self
            .store
            .claim(
                command,
                source.id,
                target.id,
                source_binding.clone(),
                target_binding.clone(),
                now_ms,
            )
            .await?;
        let mut record = match claim {
            ClaimResult::New(record) => record,
            ClaimResult::Existing(record) => {
                if record.workflow.state != WorkflowState::Submitted
                    && let Some(response) = record.response.as_ref()
                {
                    return Ok(serde_json::from_value::<ServiceAck>(response.clone())?
                        .restore_explanation(&record.command));
                }
                record
            }
            ClaimResult::Conflict { .. }
            | ClaimResult::Tombstone {
                same_content: false,
                ..
            } => return Err(ServiceError::IdempotencyConflict),
            ClaimResult::Tombstone {
                same_content: true,
                state,
            } => return Err(ServiceError::Expired(state)),
        };
        match record.workflow.state {
            WorkflowState::AuditPosted => {
                return self
                    .admit_target(record, target_binding, channel_destination(target)?, now_ms)
                    .await;
            }
            WorkflowState::AwaitingTargetIdle => {
                let ack = ServiceAck::queued(&record.command);
                return persist_ack(&self.store, record, ack, now_ms).await;
            }
            WorkflowState::Submitted => {
                let ack = match record.response.as_ref() {
                    Some(response) => serde_json::from_value::<ServiceAck>(response.clone())?
                        .restore_explanation(&record.command),
                    None => ServiceAck::submitted(&record.command),
                };
                return self
                    .complete_submission(record, channel_destination(target)?, ack, now_ms)
                    .await;
            }
            WorkflowState::Indeterminate | WorkflowState::Failed => {
                return Err(ServiceError::AdmissionFailed(record.workflow.state));
            }
            WorkflowState::Claimed => {}
            _ => return Err(ServiceError::NotPending),
        }
        self.faults.hit(FaultPoint::AfterClaim)?;

        let (audit_kind, audit_destination) = channel_destination(target)?;
        let audit = OutboxItem {
            id: EffectId::named(record.command.id, "target-audit"),
            route_id: Some(record.workflow.target_route_id),
            sender_harness: Some(record.workflow.observed_source.harness.clone()),
            source_agent: Some(target_binding.clone()),
            kind: audit_kind,
            destination: audit_destination,
            body: format!(
                "{}\n\n{}",
                request_status_header("pending", &record.command),
                record.command.message
            ),
            attachments: Vec::new(),
            actions: Vec::new(),
            state: OutboxState::Pending,
            attempts: 0,
            last_error: None,
            external_receipt: None,
            uncertain_attempts: 0,
            part: None,
            owner: None,
            turn_end: None,
        };
        if is_urgent(&record) {
            self.store
                .enqueue_outbox(Some(record.command.id), audit, now_ms)
                .await?;
        } else if let Err(error) = self
            .deliver_channel_effect(
                record.command.id,
                audit,
                now_ms,
                Some(FaultPoint::AfterAuditEffect),
                true,
            )
            .await
        {
            if matches!(error, ServiceError::Injected(_)) {
                return Err(error);
            }
            transition(&self.store, &mut record, WorkflowState::Failed, now_ms).await?;
            return Err(ServiceError::AuditFailed(error.to_string()));
        }

        transition(&self.store, &mut record, WorkflowState::AuditPosted, now_ms).await?;
        self.faults.hit(FaultPoint::AfterAuditCheckpoint)?;
        self.admit_target(
            record,
            target_binding,
            (audit_kind, channel_destination(target)?.1),
            now_ms,
        )
        .await
    }

    pub async fn retry_busy_target(
        &self,
        workflow_id: WorkflowId,
        current_target: &Route,
        now_ms: i64,
    ) -> Result<ServiceAck, ServiceError> {
        let record = self
            .store
            .get_workflow(workflow_id)
            .await?
            .ok_or(ServiceError::NotPending)?;
        if record.workflow.state != WorkflowState::AwaitingTargetIdle
            || record.workflow.target_route_id != current_target.id
        {
            return Err(ServiceError::NotPending);
        }
        let target = available_agent(current_target)?;
        self.admit_target(record, target, channel_destination(current_target)?, now_ms)
            .await
    }

    /// Delivers several one-way sends queued for an idle agent as one prompt,
    /// oldest first, so the agent reads everything that waited and answers
    /// once instead of taking a turn for each. Each send keeps its own record:
    /// Wakterm's receipt for the combined prompt is recorded on each under its
    /// own request ID, and the target's channel gets one post about them all.
    /// Returns each send's outcome, in order.
    pub async fn retry_busy_batch(
        &self,
        workflow_ids: &[WorkflowId],
        current_target: &Route,
        now_ms: i64,
    ) -> Result<Vec<(WorkflowId, Result<ServiceAck, ServiceError>)>, ServiceError> {
        let target = available_agent(current_target)?;
        let target_channel = channel_destination(current_target)?;
        let mut records = Vec::new();
        for id in workflow_ids {
            let record = self
                .store
                .get_workflow(*id)
                .await?
                .ok_or(ServiceError::NotPending)?;
            if record.workflow.state != WorkflowState::AwaitingTargetIdle
                || record.workflow.target_route_id != current_target.id
                || record.command.return_final
            {
                return Err(ServiceError::NotPending);
            }
            records.push(record);
        }
        for record in &mut records {
            transition(
                &self.store,
                record,
                WorkflowState::AdmissionPrepared,
                now_ms,
            )
            .await?;
        }
        // Read before anything is typed, so the target's record of taking the
        // messages cannot come before it.
        let after_sequence = self
            .store
            .get_metadata("wakterm_event_cursor".into())
            .await?
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_default();
        let prompt = batch_prompt(&records, &target.harness);
        let namespace = uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_URL,
            b"https://panetone.dev/busy-batch/v1",
        );
        let batch_id = EffectId::new(uuid::Uuid::new_v5(
            &namespace,
            records
                .iter()
                .map(|record| record.command.id.to_string())
                .collect::<Vec<_>>()
                .join("\0")
                .as_bytes(),
        ));
        let started = std::time::Instant::now();
        let admission = self
            .wakterm
            .admit(batch_id, &target, prompt.clone(), false, 0)
            .await;
        let now_ms = now_ms + i64::try_from(started.elapsed().as_millis()).unwrap_or(0);
        let mut outcomes = Vec::new();
        let receipt = match admission {
            Ok(receipt) => receipt,
            Err(error) => {
                tracing::warn!(%error, "a batch of queued sends became indeterminate");
                let detail = format!("DELIVERY INDETERMINATE: {error}");
                let post = batch_status(&records, "delivery-failed", &detail);
                for mut record in records {
                    transition(
                        &self.store,
                        &mut record,
                        WorkflowState::Indeterminate,
                        now_ms,
                    )
                    .await?;
                    outcomes.push((
                        record.command.id,
                        Err(ServiceError::AdmissionFailed(WorkflowState::Indeterminate)),
                    ));
                }
                self.post_status(post, target_channel, false, now_ms)
                    .await?;
                return Ok(outcomes);
            }
        };
        let unconfirmed = receipt.status == AdmissionStatus::Indeterminate
            && receipt.prompt_written == Some(true);
        let detail = receipt
            .detail
            .clone()
            .unwrap_or_else(|| "no admission detail was provided".into());
        let post = match receipt.status {
            // Still queued, so there is nothing to say yet.
            AdmissionStatus::Busy => None,
            AdmissionStatus::Accepted => Some(("submitted", ACCEPTED_DETAIL.to_owned())),
            _ if unconfirmed => Some(("submitted", UNCONFIRMED_DETAIL.to_owned())),
            status => Some((
                "delivery-failed",
                format!("DELIVERY FAILED: {status:?}: {detail}"),
            )),
        }
        .map(|(purpose, detail)| batch_status(&records, purpose, &detail));
        for mut record in records {
            let id = record.command.id;
            let own = crate::domain::AdmissionReceipt {
                request_id: record.workflow.target_effect_id,
                ..receipt.clone()
            };
            // Written but not seen taken: it waits for the agent's record of
            // the combined prompt, by the batch's request or its hash.
            if unconfirmed {
                record.workflow.record_target_receipt(&own, &target)?;
                record.proof = Some(DeliveryProof {
                    agent_id: target.agent_id.clone(),
                    after_sequence,
                    input_sha256: DeliveryProof::input_sha256(&prompt),
                    tab_expanded_sha256: DeliveryProof::tab_expanded_sha256(&prompt),
                    deadline_ms: now_ms + SEND_PROOF_WINDOW_MS,
                    detail: receipt.detail.clone().unwrap_or_else(|| {
                        "Wakterm wrote it but did not see the agent start".into()
                    }),
                    request_id: Some(batch_id.to_string()),
                });
                record.workflow.submitted_target = Some(target.clone());
                transition(&self.store, &mut record, WorkflowState::Submitted, now_ms).await?;
                let ack = ServiceAck::submitted(&record.command);
                self.open_owed_reply(&record, now_ms).await?;
                outcomes.push((id, self.settle_submission(record, ack, now_ms).await));
                continue;
            }
            let expected = record.workflow.state;
            let state = record.workflow.apply_target_receipt(&own, &target)?;
            record.updated_at_ms = now_ms;
            self.store.save_workflow(record.clone(), expected).await?;
            let outcome = match state {
                WorkflowState::AwaitingTargetIdle => Ok(ServiceAck::queued(&record.command)),
                WorkflowState::Submitted => {
                    let ack = ServiceAck::submitted(&record.command);
                    self.open_owed_reply(&record, now_ms).await?;
                    self.settle_submission(record, ack, now_ms).await
                }
                WorkflowState::Indeterminate | WorkflowState::Failed => {
                    Err(ServiceError::AdmissionRejected {
                        state,
                        status: receipt.status,
                        detail: detail.clone(),
                    })
                }
                state => Err(ServiceError::AdmissionFailed(state)),
            };
            outcomes.push((id, outcome));
        }
        // Posted once every record is saved, so a slow channel holds up none.
        if let Some(post) = post {
            self.post_status(post, target_channel, false, now_ms)
                .await?;
        }
        Ok(outcomes)
    }

    async fn admit_target(
        &self,
        mut record: StoredWorkflow,
        target: AgentBinding,
        target_channel: (ChannelKind, String),
        now_ms: i64,
    ) -> Result<ServiceAck, ServiceError> {
        let was_already_queued = record.response.is_some();
        transition(
            &self.store,
            &mut record,
            WorkflowState::AdmissionPrepared,
            now_ms,
        )
        .await?;
        self.faults.hit(FaultPoint::AfterAdmissionPrepared)?;
        // Read before anything is typed, so the target's record of taking the
        // message cannot come before it.
        let after_sequence = self
            .store
            .get_metadata("wakterm_event_cursor".into())
            .await?
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_default();
        let prompt = FakeWakterm::envelope(
            &record.command,
            &record.workflow.observed_source.harness,
            &target.harness,
        );
        // Admitting and steering can take minutes, so what follows them is
        // stamped with the time they answered, and a proof deadline gets its
        // whole window.
        let started = std::time::Instant::now();
        let answered_ms = || now_ms + i64::try_from(started.elapsed().as_millis()).unwrap_or(0);
        let admission = self
            .wakterm
            .admit(
                record.workflow.target_effect_id,
                &target,
                prompt.clone(),
                record.command.return_final,
                record.command.timeout_ms,
            )
            .await;
        let now_ms = answered_ms();
        let receipt = match admission {
            Ok(receipt) => receipt,
            Err(error) => {
                tracing::warn!(request = %record.command.id, %error, "admission became indeterminate");
                transition(
                    &self.store,
                    &mut record,
                    WorkflowState::Indeterminate,
                    now_ms,
                )
                .await?;
                self.post_target_status(
                    &record,
                    target_channel,
                    "delivery-failed",
                    &format!("DELIVERY INDETERMINATE: {error}"),
                    now_ms,
                )
                .await?;
                return Err(error);
            }
        };
        self.faults.hit(FaultPoint::AfterPromptEffect)?;
        // A target whose keyboard is held by a dialog cannot be steered; the
        // request then waits in the busy queue like an unsteered one.
        let steering = if receipt.status == AdmissionStatus::Busy && record.command.steer {
            transition(
                &self.store,
                &mut record,
                WorkflowState::Steering,
                answered_ms(),
            )
            .await?;
            match self
                .wakterm
                .steer(&target, prompt.clone(), is_urgent(&record))
                .await
            {
                Err(ServiceError::TargetBlocked(_)) => None,
                result => Some(result),
            }
        } else {
            None
        };
        let now_ms = answered_ms();
        if let Some(steering) = steering {
            record.workflow.record_target_receipt(&receipt, &target)?;
            let acknowledged = match steering {
                Ok(acknowledged) => acknowledged,
                Err(error) => {
                    tracing::warn!(request = %record.command.id, %error, "steering became indeterminate");
                    transition(
                        &self.store,
                        &mut record,
                        WorkflowState::Indeterminate,
                        now_ms,
                    )
                    .await?;
                    self.post_target_status(
                        &record,
                        target_channel,
                        "delivery-failed",
                        &format!("STEERING INDETERMINATE: {error}"),
                        now_ms,
                    )
                    .await?;
                    return Err(error);
                }
            };
            self.faults.hit(FaultPoint::AfterSteeringEffect)?;
            if !acknowledged {
                record.proof = Some(DeliveryProof {
                    agent_id: target.agent_id.clone(),
                    after_sequence,
                    input_sha256: DeliveryProof::input_sha256(&prompt),
                    tab_expanded_sha256: DeliveryProof::tab_expanded_sha256(&prompt),
                    deadline_ms: now_ms + SEND_PROOF_WINDOW_MS,
                    detail: "it was typed into the busy agent's turn, but the agent did not acknowledge it".into(),
                    // Wakterm does not yet name a request on steered input.
                    request_id: None,
                });
            }
            record.workflow.submitted_target = Some(target);
            let ack = ServiceAck::steered(acknowledged, &record.command);
            record.response = Some(serde_json::to_value(&ack)?);
            transition(&self.store, &mut record, WorkflowState::Submitted, now_ms).await?;
            self.faults.hit(FaultPoint::AfterReceiptCheckpoint)?;
            return self
                .complete_submission(record, target_channel, ack, now_ms)
                .await;
        }
        let expected = record.workflow.state;
        // A prompt Wakterm wrote but could not see the agent start on may
        // still be taken, as when the agent starts just after Wakterm's
        // confirmation window; it waits for the agent's input record like an
        // unacknowledged steer.
        if receipt.status == AdmissionStatus::Indeterminate && receipt.prompt_written == Some(true)
        {
            record.workflow.record_target_receipt(&receipt, &target)?;
            record.proof = Some(DeliveryProof {
                agent_id: target.agent_id.clone(),
                after_sequence,
                input_sha256: DeliveryProof::input_sha256(&prompt),
                tab_expanded_sha256: DeliveryProof::tab_expanded_sha256(&prompt),
                deadline_ms: now_ms + SEND_PROOF_WINDOW_MS,
                detail: receipt
                    .detail
                    .clone()
                    .unwrap_or_else(|| "Wakterm wrote it but did not see the agent start".into()),
                request_id: Some(record.workflow.target_effect_id.to_string()),
            });
            record.workflow.submitted_target = Some(target);
            transition(&self.store, &mut record, WorkflowState::Submitted, now_ms).await?;
            let ack = ServiceAck::submitted(&record.command);
            return self
                .complete_submission(record, target_channel, ack, now_ms)
                .await;
        }
        let state = record.workflow.apply_target_receipt(&receipt, &target)?;
        // A queued workflow can be retried and submitted as soon as it is saved,
        // so its acknowledgement is saved with it rather than after the status post.
        let queued = ServiceAck::queued(&record.command);
        if state == WorkflowState::AwaitingTargetIdle {
            record.response = Some(serde_json::to_value(&queued)?);
        }
        record.updated_at_ms = now_ms;
        self.store.save_workflow(record.clone(), expected).await?;
        self.faults.hit(FaultPoint::AfterReceiptCheckpoint)?;
        match state {
            WorkflowState::AwaitingTargetIdle => {
                if !was_already_queued {
                    self.post_target_status(
                        &record,
                        target_channel,
                        "queued",
                        "target is busy; delivery is durably queued",
                        now_ms,
                    )
                    .await?;
                }
                Ok(queued)
            }
            WorkflowState::Submitted => {
                let ack = ServiceAck::submitted(&record.command);
                self.complete_submission(record, target_channel, ack, now_ms)
                    .await
            }
            WorkflowState::Indeterminate | WorkflowState::Failed => {
                let detail = receipt
                    .detail
                    .clone()
                    .unwrap_or_else(|| "no admission detail was provided".into());
                self.post_target_status(
                    &record,
                    target_channel,
                    "delivery-failed",
                    &format!("DELIVERY FAILED: {:?}: {detail}", receipt.status),
                    now_ms,
                )
                .await?;
                Err(ServiceError::AdmissionRejected {
                    state,
                    status: receipt.status,
                    detail,
                })
            }
            _ => Err(ServiceError::AdmissionFailed(state)),
        }
    }

    async fn complete_submission(
        &self,
        record: StoredWorkflow,
        target_channel: (ChannelKind, String),
        ack: ServiceAck,
        now_ms: i64,
    ) -> Result<ServiceAck, ServiceError> {
        let (purpose, detail) = if ack.delivery_state == "steered" {
            (
                "steered",
                if ack.steering_acknowledged == Some(true) {
                    "active-turn steering submitted and observer acknowledged"
                } else {
                    "active-turn steering submitted without acknowledgement; waiting for the agent to record it"
                },
            )
        } else if record.proof.is_some() {
            ("submitted", UNCONFIRMED_DETAIL)
        } else {
            ("submitted", ACCEPTED_DETAIL)
        };
        // A send that went straight in is confirmed only seconds after its
        // [pending] line, so its [submitted] line would add nothing; one that
        // waited in the queue, was steered or is unconfirmed is still told.
        let announced =
            purpose != "submitted" || record.proof.is_some() || record.response.is_some();
        // Opened first, so an answer that comes during the post below counts.
        self.open_owed_reply(&record, now_ms).await?;
        if announced {
            self.post_target_status(&record, target_channel, purpose, detail, now_ms)
                .await?;
        }
        self.settle_submission(record, ack, now_ms).await
    }

    /// Opens the reply debt of a delivered send that asks for a reply.
    async fn open_owed_reply(
        &self,
        record: &StoredWorkflow,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        if record.command.reply
            && let Some(target) = record.workflow.submitted_target.as_ref()
        {
            self.store
                .open_reply_debt(ReplyDebt {
                    request_id: record.command.id,
                    source: record.command.source.clone(),
                    source_route_id: record.workflow.source_route_id,
                    source_agent: record.workflow.observed_source.clone(),
                    target: record.command.target.clone(),
                    target_route_id: record.workflow.target_route_id,
                    target_agent_id: target.agent_id.clone(),
                    summary: request_summary(&record.command.message),
                    after_sequence: 0,
                    created_at_ms: now_ms,
                    state: "open".into(),
                    deferred_until_ms: None,
                })
                .await?;
        }
        Ok(())
    }

    /// Records a delivered send's outcome.
    async fn settle_submission(
        &self,
        mut record: StoredWorkflow,
        ack: ServiceAck,
        now_ms: i64,
    ) -> Result<ServiceAck, ServiceError> {
        record.response = Some(serde_json::to_value(&ack)?);
        if record.proof.is_some() {
            // Settled by settle_steered_sends once the target records it.
            record.updated_at_ms = now_ms;
            self.store
                .save_workflow(record, WorkflowState::Submitted)
                .await?;
            return Ok(ack);
        }
        transition(&self.store, &mut record, WorkflowState::Completed, now_ms).await?;
        Ok(ack)
    }

    /// Settles sends steered into a busy target without acknowledgement. One
    /// completes once the target records taking the message; if the deadline
    /// passes first, it becomes indeterminate and its sender is told the
    /// message may not have arrived.
    pub async fn settle_steered_sends(&self, now_ms: i64) -> Result<usize, ServiceError> {
        let mut settled = 0;
        for mut record in self.store.awaiting_send_proof().await? {
            let Some(proof) = record.proof.clone() else {
                continue;
            };
            // A reply from the target shows it took the message even when
            // its record of the input never matched, as for a harness that
            // records input late or wrapped.
            let next = if self.store.input_recorded(proof.clone()).await?
                || self.store.request_answered(record.command.id).await?
            {
                WorkflowState::Completed
            } else if now_ms >= proof.deadline_ms {
                self.notify_unconfirmed_send(&record, &proof).await;
                WorkflowState::Indeterminate
            } else {
                continue;
            };
            transition(&self.store, &mut record, next, now_ms).await?;
            settled += 1;
        }
        Ok(settled)
    }

    async fn notify_unconfirmed_send(&self, record: &StoredWorkflow, proof: &DeliveryProof) {
        let command = &record.command;
        let mut text = format!(
            "[Panetone unconfirmed send] Your message to {} (request {}, \"{}\") may not have arrived: {}, and in {} minutes Wakterm recorded no sign of it taking the message. Resend it with a new request ID if it still matters.",
            command.target,
            command.id,
            request_summary(&command.message),
            proof.detail,
            SEND_PROOF_WINDOW_MS / 60_000,
        );
        if command.reply {
            text.push_str(&format!(
                " The reply you asked for stays owed until you withdraw it with panetone cancel {}.",
                command.id
            ));
        }
        let source = &record.workflow.observed_source;
        let id = EffectId::named(command.id, "unconfirmed-send-notice");
        let notice = match self.wakterm.admit(id, source, text.clone(), false, 0).await {
            Ok(receipt) if receipt.status == AdmissionStatus::Busy => {
                self.wakterm.steer(source, text, false).await.map(|_| ())
            }
            Ok(receipt) if receipt.status == AdmissionStatus::Accepted => Ok(()),
            Ok(receipt) => Err(ServiceError::Adapter(format!(
                "the sender was not prompted: {:?}",
                receipt.status
            ))),
            Err(error) => Err(error),
        };
        if let Err(error) = notice {
            tracing::warn!(error = %error, request = %command.id, "unconfirmed-send notice was not delivered");
        }
    }

    async fn post_target_status(
        &self,
        record: &StoredWorkflow,
        (kind, destination): (ChannelKind, String),
        purpose: &str,
        detail: &str,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        let post = StatusPost {
            workflow_id: record.command.id,
            id: EffectId::named(record.command.id, &format!("target-{purpose}")),
            route_id: record.workflow.target_route_id,
            sender_harness: Some(record.workflow.observed_source.harness.clone()),
            source_agent: record
                .workflow
                .submitted_target
                .clone()
                .or_else(|| Some(record.workflow.observed_target.clone())),
            body: format!(
                "{}\n{detail}",
                request_status_header(purpose, &record.command)
            ),
        };
        self.post_status(post, (kind, destination), is_urgent(record), now_ms)
            .await
    }

    /// Posts about a delivery. A channel that refuses the post does not undo
    /// the delivery.
    async fn post_status(
        &self,
        post: StatusPost,
        (kind, destination): (ChannelKind, String),
        leave_to_worker: bool,
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        let item = OutboxItem {
            id: post.id,
            route_id: Some(post.route_id),
            sender_harness: post.sender_harness,
            source_agent: post.source_agent,
            kind,
            destination,
            body: post.body,
            attachments: Vec::new(),
            actions: Vec::new(),
            state: OutboxState::Pending,
            attempts: 0,
            last_error: None,
            external_receipt: None,
            uncertain_attempts: 0,
            part: None,
            owner: None,
            turn_end: None,
        };
        if leave_to_worker {
            self.store
                .enqueue_outbox(Some(post.workflow_id), item, now_ms)
                .await?;
            return Ok(());
        }
        match self
            .deliver_channel_effect(post.workflow_id, item, now_ms, None, true)
            .await
        {
            Ok(_) | Err(ServiceError::Adapter(_)) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub async fn accept_terminal(
        &self,
        terminal: TerminalResult,
        source_route: &Route,
        now_ms: i64,
    ) -> Result<ReturnDelivery, ServiceError> {
        let workflow_id = terminal.workflow_id;
        self.persist_terminal(terminal, source_route, now_ms)
            .await?;
        self.deliver_pending_return(workflow_id, source_route, now_ms)
            .await
    }

    pub async fn persist_terminal(
        &self,
        terminal: TerminalResult,
        source_route: &Route,
        now_ms: i64,
    ) -> Result<ReturnDelivery, ServiceError> {
        let workflow = self
            .store
            .get_workflow(terminal.workflow_id)
            .await?
            .ok_or(ServiceError::NotPending)?;
        if !workflow.command.return_final
            || workflow.workflow.observed_source.agent_id != terminal.source.agent_id
            || workflow.workflow.observed_source.incarnation_id != terminal.source.incarnation_id
            || workflow
                .workflow
                .submitted_target
                .as_ref()
                .is_none_or(|binding| {
                    binding.agent_id != terminal.target.agent_id
                        || binding.incarnation_id != terminal.target.incarnation_id
                })
            || source_route.id != workflow.workflow.source_route_id
        {
            return Err(ServiceError::TerminalIdentity);
        }
        let mirror_effect = EffectId::named(terminal.workflow_id, "return-mirror");
        let result = json!({
            "status": terminal.status,
            "message": terminal.message,
            "source": workflow.command.source,
            "target": workflow.command.target,
            "request_id": workflow.command.id
        });
        let candidate = ReturnDelivery {
            workflow_id: terminal.workflow_id,
            result,
            agent: CallbackDelivery {
                effect_id: EffectId::callback_admission(terminal.workflow_id),
                source: workflow.workflow.observed_source.clone(),
                state: DeliveryState::Pending,
                last_error: None,
            },
            mirror: DestinationDelivery {
                effect_id: mirror_effect,
                state: DeliveryState::Pending,
                attempts: 0,
                last_error: None,
                external_receipt: None,
            },
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        };
        let returned = if let Some(existing) = self.store.get_return(terminal.workflow_id).await? {
            if existing.result != candidate.result
                || existing.agent.effect_id != candidate.agent.effect_id
                || existing.agent.source != candidate.agent.source
                || existing.mirror.effect_id != candidate.mirror.effect_id
            {
                return Err(ServiceError::TerminalIdentity);
            }
            existing
        } else {
            self.store.register_return(candidate.clone()).await?;
            self.faults.hit(FaultPoint::AfterReturnPersist)?;
            candidate
        };

        Ok(returned)
    }

    pub async fn deliver_pending_return(
        &self,
        workflow_id: WorkflowId,
        source_route: &Route,
        now_ms: i64,
    ) -> Result<ReturnDelivery, ServiceError> {
        self.deliver_return(
            workflow_id,
            source_route,
            source_route.agent.clone(),
            now_ms,
        )
        .await
    }

    async fn deliver_return(
        &self,
        workflow_id: WorkflowId,
        source_route: &Route,
        current_source: Option<AgentBinding>,
        now_ms: i64,
    ) -> Result<ReturnDelivery, ServiceError> {
        let mut returned = self
            .store
            .get_return(workflow_id)
            .await?
            .ok_or(ServiceError::NotPending)?;
        let workflow = self
            .store
            .get_workflow(workflow_id)
            .await?
            .ok_or(ServiceError::NotPending)?;
        if workflow.workflow.source_route_id != source_route.id {
            return Err(ServiceError::TerminalIdentity);
        }
        let (kind, destination) = channel_destination(source_route)?;

        if matches!(
            returned.mirror.state,
            DeliveryState::Pending | DeliveryState::Failed
        ) {
            let mirror = OutboxItem {
                id: returned.mirror.effect_id,
                route_id: Some(workflow.workflow.source_route_id),
                sender_harness: workflow
                    .workflow
                    .submitted_target
                    .as_ref()
                    .map(|binding| binding.harness.clone()),
                source_agent: workflow.workflow.submitted_target.clone(),
                kind,
                destination,
                body: callback_envelope_from_value(&workflow, &returned),
                attachments: Vec::new(),
                actions: Vec::new(),
                state: OutboxState::Pending,
                attempts: returned.mirror.attempts,
                last_error: returned.mirror.last_error.clone(),
                external_receipt: None,
                uncertain_attempts: 0,
                part: None,
                owner: None,
                turn_end: None,
            };
            returned.mirror.state = DeliveryState::Pending;
            returned.mirror.attempts += 1;
            match self
                .deliver_channel_effect(
                    workflow_id,
                    mirror,
                    now_ms,
                    Some(FaultPoint::AfterMirrorEffect),
                    // A mirrored reply is the agent's own message, and a
                    // second copy of it is not Panetone's to post.
                    false,
                )
                .await
            {
                Ok(receipt) => {
                    returned.mirror.state = DeliveryState::Delivered;
                    returned.mirror.last_error = None;
                    returned.mirror.external_receipt = Some(receipt);
                }
                Err(error @ ServiceError::Injected(_)) => return Err(error),
                Err(error) => {
                    returned.mirror.state = DeliveryState::Failed;
                    returned.mirror.last_error = Some(error.to_string());
                }
            }
            returned.updated_at_ms = now_ms;
            self.store.save_return(returned.clone()).await?;
        }
        if returned.agent.state == DeliveryState::Pending
            && let Some(current_source) = current_source
        {
            self.deliver_return_to_agent(returned, workflow, current_source, now_ms)
                .await
        } else {
            Ok(returned)
        }
    }

    pub async fn retry_pending_return(
        &self,
        workflow_id: WorkflowId,
        now_ms: i64,
    ) -> Result<ReturnDelivery, ServiceError> {
        let returned = self
            .store
            .pending_returns()
            .await?
            .into_iter()
            .find(|record| {
                record.workflow_id == workflow_id && record.agent.state == DeliveryState::Pending
            })
            .ok_or(ServiceError::NotPending)?;
        let workflow = self
            .store
            .get_workflow(workflow_id)
            .await?
            .ok_or(ServiceError::NotPending)?;
        let current_source = returned.agent.source.clone();
        self.deliver_return_to_agent(returned, workflow, current_source, now_ms)
            .await
    }

    async fn deliver_return_to_agent(
        &self,
        mut returned: ReturnDelivery,
        workflow: StoredWorkflow,
        current_source: AgentBinding,
        now_ms: i64,
    ) -> Result<ReturnDelivery, ServiceError> {
        returned.agent.source = current_source;
        returned.agent.prepare()?;
        returned.updated_at_ms = now_ms;
        self.store.save_return(returned.clone()).await?;
        self.faults.hit(FaultPoint::AfterCallbackPrepared)?;
        let receipt = match self
            .wakterm
            .admit(
                returned.agent.effect_id,
                &returned.agent.source,
                callback_envelope_from_value(&workflow, &returned),
                false,
                0,
            )
            .await
        {
            Ok(receipt) => receipt,
            Err(error) => {
                returned.agent.state = DeliveryState::Indeterminate;
                returned.agent.last_error = Some(error.to_string());
                returned.updated_at_ms = now_ms;
                self.store.save_return(returned).await?;
                return Err(error);
            }
        };
        self.faults.hit(FaultPoint::AfterCallbackEffect)?;
        returned.agent.apply_receipt(&receipt)?;
        returned.updated_at_ms = now_ms;
        self.store.save_return(returned.clone()).await?;
        Ok(returned)
    }
}

async fn transition(
    store: &StoreHandle,
    record: &mut StoredWorkflow,
    next: WorkflowState,
    now_ms: i64,
) -> Result<(), ServiceError> {
    let expected = record.workflow.state;
    record.workflow.transition(next)?;
    record.updated_at_ms = now_ms;
    store.save_workflow(record.clone(), expected).await?;
    Ok(())
}

async fn persist_ack(
    store: &StoreHandle,
    mut record: StoredWorkflow,
    ack: ServiceAck,
    now_ms: i64,
) -> Result<ServiceAck, ServiceError> {
    record.response = Some(serde_json::to_value(&ack)?);
    record.updated_at_ms = now_ms;
    store
        .save_workflow(record.clone(), record.workflow.state)
        .await?;
    Ok(ack)
}

fn available_agent(route: &Route) -> Result<AgentBinding, ServiceError> {
    route
        .agent
        .clone()
        .ok_or_else(|| ServiceError::RouteUnavailable(route.title.clone()))
}

/// Where Panetone's own notices about a route go: its first channel that only
/// the owner reads, or its first channel when every one is shared.
pub(crate) fn channel_destination(route: &Route) -> Result<(ChannelKind, String), ServiceError> {
    private_destination(route)
        .or_else(|| route.channels.first().map(ChannelBinding::destination))
        .ok_or_else(|| ServiceError::MissingChannel(route.title.clone()))
}

/// The route's first channel that admits no one but the owner.
pub(crate) fn private_destination(route: &Route) -> Option<(ChannelKind, String)> {
    route.private_destination()
}

fn callback_envelope_from_value(workflow: &StoredWorkflow, returned: &ReturnDelivery) -> String {
    format!(
        "[Panetone asynchronous final return]\nFrom: {} ({})\nTo: {} ({})\nRequest ID: {}\nDelivery ID: {}\nStatus: {}\n\n{}",
        workflow.command.target,
        workflow
            .workflow
            .submitted_target
            .as_ref()
            .map_or("unknown", |binding| binding.harness.as_str()),
        workflow.command.source,
        returned.agent.source.harness,
        workflow.command.id,
        returned.mirror.effect_id,
        returned.result["status"].as_str().unwrap_or("unknown"),
        returned.result["message"].as_str().unwrap_or_default()
    )
}

#[cfg(test)]
mod batch_tests {
    use super::*;

    fn send(index: usize, harness: &str, reply: bool) -> StoredWorkflow {
        let id = format!("{index:08x}-0000-4000-8000-000000000000");
        let route = "00000000-0000-4000-8000-000000000001";
        let agent = |harness: &str| json!({"agent_id": "a", "incarnation_id": "i", "harness": harness, "pane_id": null});
        serde_json::from_value(json!({
            "command": {
                "id": id, "source": "agent-job", "target": "loop",
                "message": format!("Job {index} succeeded.\nLast output: {index} rows"),
                "return_final": false, "steer": false, "reply": reply, "timeout_ms": 0,
            },
            "workflow": {
                "id": id, "semantic_hash": "h", "source_route_id": route,
                "target_route_id": route, "target_effect_id": id,
                "observed_source": agent(harness), "observed_target": agent("claude"),
                "submitted_target": null, "target_admission_receipt": null,
                "state": "awaiting_target_idle",
            },
            "response": null, "created_at_ms": 0, "updated_at_ms": 0,
        }))
        .unwrap()
    }

    #[test]
    fn a_big_batch_shortens_all_but_the_newest_notices() {
        let small = (0..FULL_NOTICES)
            .map(|index| send(index, "external", false))
            .collect::<Vec<_>>();
        let prompt = batch_prompt(&small, "claude");
        assert!(prompt.starts_with("10 messages arrived while you were busy, oldest first:"));
        assert!(prompt.contains("Last output: 0 rows"));

        // An agent's message and one that asks for a reply came first, then
        // two notices more than are carried whole.
        let mut records = vec![send(100, "claude", false), send(101, "external", true)];
        records.extend((0..FULL_NOTICES + 2).map(|index| send(index, "external", false)));
        let prompt = batch_prompt(&records, "claude");
        assert!(prompt.starts_with("14 messages arrived while you were busy.\n\nThe 2 oldest"));
        for whole in [100, 101, 2, 11] {
            assert!(
                prompt.contains(&format!("Last output: {whole} rows")),
                "{whole}"
            );
        }
        for short in [0, 1] {
            assert!(prompt.contains(&format!(
                ", 0000000{short}, agent-job: Job {short} succeeded.\n"
            )));
            assert!(!prompt.contains(&format!("Last output: {short} rows")));
        }
    }
}
