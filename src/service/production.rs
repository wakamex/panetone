use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::archive::{ArchiveEntry, ChatArchives};
use crate::channels::{ChannelDeliveryError, RealChannels, TelegramApprovalResponse};
use crate::channels::{InboundMessage, TelegramFormTap};
use crate::control::{
    AnswerParams, CONTROL_SCHEMA, ControlHandler, ControlRequest, ControlResponse, FeedParams,
    NotifyParams, OutputDispositionParams, RouteEnsureParams, RouteInspectParams, SayParams,
    SendParams, error_response, success_response,
};
use crate::domain::{
    AdmissionStatus, AgentBinding, ChannelBinding, ChannelKind, EffectId, OutboxAction, OutboxItem,
    OutboxState, Route, RouteId, SIGNAL_DIRECT_PREFIX, SendCommand, SendMode, WorkflowId,
    WorkflowState, signal_group_account, with_opening, without_opening,
};
use crate::store::{
    DeliveryProof, EventCursorGap, InboxItem, ROOM_MARKER, ROOM_NAMES_KEY, ReplyDebt, ReplyMessage,
    RoomDelivery, RoomMessage, RoomSettings, RouteAgent, StoreHandle, StoredApproval,
};
use crate::supervisor::SupervisorHandle;
use crate::wakterm::form::{self, FormAction, FormState};
use crate::wakterm::{EventRead, LiveRouteSnapshot, TerminalResult, WaktermCli, WaktermCliError};

use super::offline::channel_destination;
use super::{OfflineService, ServiceError};

/// Uncertain attempts after which an outbox item is left indeterminate
/// instead of risking more duplicate posts.
const MAX_UNCERTAIN_ATTEMPTS: u32 = 3;

/// How long an unconfirmed inbound message waits for Wakterm to record it
/// before its sender is told it may not have arrived. Codex records steering
/// only when the running turn takes it, which can be after a long tool call.
const INBOX_PROOF_WINDOW_MS: i64 = 120_000;
/// How long after an agent's turn ends a reminder waits, so that a turn
/// something else starts meanwhile is checked instead.
const REPLY_REMINDER_DELAY_MS: i64 = 30_000;
/// How often a reply whose channel post failed is tried again: at least half
/// an hour at the reply worker's 5-second interval.
const REPLY_ATTEMPTS: u32 = 360;

/// Metadata naming the endchat profile that serves a route, by route ID.
const ENDCHAT_PROFILES_KEY: &str = "endchat_profiles_v1";
/// Metadata listing the IDs of routes whose incoming audio is transcribed.
const TRANSCRIBE_ROUTES_KEY: &str = "transcribe_routes_v1";
/// Metadata remembering each room speaker's display name, by agent ID.
/// How long a channel message waits on a blocked pane before its sender is told why.
const INBOX_WAITING_NOTICE_MS: i64 = 60_000;

pub struct ProductionService {
    store: StoreHandle,
    wakterm: WaktermCli,
    channels: RealChannels,
    workflows: Arc<OfflineService>,
    health: SupervisorHandle,
    capabilities: Vec<String>,
    control_socket: PathBuf,
    started_at: Instant,
    last_agents: tokio::sync::RwLock<HashMap<RouteId, AgentBinding>>,
    route_changes: tokio::sync::Mutex<()>,
    /// Agent problems seen on the previous route health pass. A problem is
    /// reported only when it persists across two passes, because a starting or
    /// restored agent is briefly unregistered or unobserved.
    health_candidates: tokio::sync::Mutex<BTreeSet<String>>,
    archives: ChatArchives,
    /// Where the feed writes the files attached to posts, so a reader gets
    /// paths. Without one, the feed lists attachments without paths.
    feed_directory: Option<PathBuf>,
}

/// A question form message to update after an answer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FormUpdate {
    /// The short confirmation shown to the user.
    pub toast: String,
    pub message_id: i64,
    pub text: String,
    pub actions: Vec<OutboxAction>,
}

const DISCARD_DRAFT_CAPABILITY: &str = "claude_refusal_menu.discard_draft.v1";

/// Why a Telegram approval tap was not applied.
#[derive(Debug, PartialEq)]
pub enum ApprovalTapError {
    /// The question is no longer open: it was answered in the pane, or the
    /// agent moved on without it.
    Closed,
    Failed(String),
}

impl From<String> for ApprovalTapError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

/// How long after it arrived a message refused under an exited agent
/// process's admission ID is still offered to its replacement.
const INBOX_REDELIVERY_MS: i64 = 30 * 60 * 1000;
/// How many new admission IDs a message is offered under.
const MAX_ADMISSION_ROUNDS: u32 = 3;

/// Route health metadata key: reported agent problems by problem key.
const ROUTE_HEALTH_KEY: &str = "route_health";

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ReportedProblem {
    route_id: RouteId,
    route_title: String,
    description: String,
}

impl ProductionService {
    pub async fn resolve_telegram_approval(
        &self,
        response: &TelegramApprovalResponse,
    ) -> Result<String, ApprovalTapError> {
        let stored = self
            .store
            .get_approval(response.request_id.clone())
            .await
            .map_err(error_string)?
            .ok_or_else(|| "approval request is unknown or expired".to_string())?;
        let route = self
            .store
            .get_route(stored.route_id)
            .await
            .map_err(error_string)?
            .ok_or_else(|| "approval route no longer exists".to_string())?;
        let correct_topic = route.channels.iter().any(|binding| {
            matches!(binding, ChannelBinding::Telegram { topic_id } if topic_id.to_string() == response.destination)
        });
        if !correct_topic {
            return Err("approval button does not belong to this topic"
                .to_string()
                .into());
        }
        self.answer_approval(&stored, &response.choice_id).await
    }

    /// Answers an agent's open question or approval with one of its choices,
    /// as the owner's tap on its button does. Returns the choice's label.
    async fn answer_approval(
        &self,
        stored: &crate::store::StoredApproval,
        choice_id: &str,
    ) -> Result<String, ApprovalTapError> {
        let choice = stored
            .request
            .choices
            .iter()
            .find(|choice| choice.id == choice_id)
            .ok_or_else(|| "approval choice is no longer available".to_string())?;
        // Claude puts a refused prompt back in its input box to be edited,
        // which a Telegram owner cannot reach, and the draft then blocks every
        // later message. Wakterm can clear it, and the owner's next message
        // is the edited prompt.
        let discard_draft = stored.request.kind == "claude_refusal_fallback"
            && choice.id == "edit_prompt"
            && self
                .wakterm
                .capabilities()
                .await
                .map_err(error_string)?
                .capabilities
                .contains(DISCARD_DRAFT_CAPABILITY);
        let resolved = self
            .wakterm
            .resolve_approval(
                &stored.request.request_id,
                &stored.request.agent_id,
                &stored.request.incarnation_id,
                if discard_draft {
                    "edit_prompt_discard_draft"
                } else {
                    &choice.id
                },
                None,
            )
            .await;
        match resolved {
            Ok(_) if discard_draft => Ok(format!(
                "{}. The input box is empty, so send your edited message here.",
                choice.label
            )),
            Ok(_) => Ok(choice.label.clone()),
            // Wakterm reads the pane itself, and Panetone sees the turn end
            // only a few seconds later.
            Err(error) if error.to_string().contains("does not report a dialog open") => {
                Err(ApprovalTapError::Closed)
            }
            Err(error) => {
                // Asked only after Wakterm refused, so a tap on a question
                // still open is never turned away on Panetone's view alone.
                let open = self
                    .store
                    .open_approval(
                        stored.request.agent_id.clone(),
                        stored.request.incarnation_id.clone(),
                    )
                    .await
                    .map_err(error_string)?;
                if open.is_some_and(|open| open.request.request_id == stored.request.request_id) {
                    Err(ApprovalTapError::Failed(error_string(error)))
                } else {
                    Err(ApprovalTapError::Closed)
                }
            }
        }
    }

    /// Removes the buttons of approval posts from the last day whose question
    /// has closed, so a tap cannot reach a menu that is gone. Returns how many
    /// posts lost their buttons.
    pub async fn strip_closed_approval_buttons(&self) -> Result<usize, String> {
        let posts = self
            .store
            .approval_posts_with_buttons(now_ms() - 24 * 60 * 60 * 1000)
            .await
            .map_err(error_string)?;
        let mut stripped = 0;
        for mut post in posts {
            let Some(request_id) = post.actions.iter().find_map(|action| {
                action
                    .id
                    .strip_prefix("wakap:")
                    .and_then(|rest| rest.split(':').next())
            }) else {
                continue;
            };
            let Some(approval) = self
                .store
                .get_approval(request_id.to_string())
                .await
                .map_err(error_string)?
            else {
                continue;
            };
            let open = self
                .store
                .open_approval(
                    approval.request.agent_id.clone(),
                    approval.request.incarnation_id.clone(),
                )
                .await
                .map_err(error_string)?;
            if open.is_some_and(|open| open.request.request_id == approval.request.request_id) {
                continue;
            }
            let Some(message_id) = post
                .external_receipt
                .as_deref()
                .and_then(|receipt| receipt.parse::<i64>().ok())
            else {
                continue;
            };
            match self.channels.remove_telegram_buttons(message_id).await {
                Ok(()) => {}
                // Tried again on the next pass.
                Err(error)
                    if error.may_have_delivered()
                        || matches!(error, ChannelDeliveryError::RateLimited { .. }) =>
                {
                    tracing::warn!(message_id, error = %error, "closed approval's buttons were not removed; retrying");
                    continue;
                }
                Err(error) => {
                    tracing::warn!(message_id, error = %error, "closed approval's buttons could not be removed");
                }
            }
            post.actions.clear();
            self.store
                .save_outbox(post, now_ms())
                .await
                .map_err(error_string)?;
            stripped += 1;
        }
        Ok(stripped)
    }

    /// Applies a tap on a question form message and returns the confirmation
    /// to show, with the form's updated text and buttons.
    pub async fn answer_form_tap(&self, tap: &TelegramFormTap) -> Result<FormUpdate, String> {
        self.apply_form_action(
            &tap.request_id,
            &tap.destination,
            tap.message_id,
            tap.action,
        )
        .await
    }

    /// Applies one action on a question form, from a Telegram tap or a local
    /// client: an option is recorded in the form's answers, and submit, chat
    /// and cancel close the form through Wakterm.
    async fn apply_form_action(
        &self,
        request_id: &str,
        destination: &str,
        message_id: i64,
        action: FormAction,
    ) -> Result<FormUpdate, String> {
        let stored = self.form_request(request_id, destination).await?;
        let mut state = self.form_state(request_id).await?;
        if state.closed.is_some() {
            return Err("this form was already answered".into());
        }
        let toast = match action {
            FormAction::Option { question, option } => {
                form::tap(&stored.request, &mut state, question, option)?
            }
            FormAction::Submit => {
                let answers = form::answers_json(&state);
                self.close_form(&stored, &mut state, "submit", Some(&answers), "Submitted.")
                    .await?
            }
            FormAction::Chat => {
                self.close_form(
                    &stored,
                    &mut state,
                    "chat",
                    None,
                    "Sent back to the agent to chat about.",
                )
                .await?
            }
            FormAction::Cancel => {
                self.close_form(&stored, &mut state, "cancel", None, "Cancelled.")
                    .await?
            }
        };
        self.save_form_state(request_id, &state).await?;
        Ok(FormUpdate {
            toast,
            message_id,
            text: form::text(&stored.request, &state),
            actions: form::actions(&stored.request, &state),
        })
    }

    /// Records a reply to a question form message as a typed answer. Returns
    /// `None` when the message does not reply to an open form.
    pub async fn answer_form_reply(
        &self,
        message: &InboundMessage,
    ) -> Result<Option<FormUpdate>, String> {
        let Some(reply_to) = message.reply_to_external_id.clone() else {
            return Ok(None);
        };
        let Some(posted) = self
            .store
            .find_delivered_outbox(
                message.channel,
                message.destination.clone(),
                reply_to.clone(),
            )
            .await
            .map_err(error_string)?
        else {
            return Ok(None);
        };
        let Some((request_id, _)) = posted
            .actions
            .first()
            .and_then(|action| form::parse_callback(&action.id))
        else {
            return Ok(None);
        };
        let message_id = reply_to
            .parse()
            .map_err(|_| "the form message id is invalid".to_string())?;
        let stored = self.form_request(&request_id, &message.destination).await?;
        let mut state = self.form_state(&request_id).await?;
        if state.closed.is_some() {
            return Err("this form was already answered".into());
        }
        let toast = match form::parse_reply(&message.body) {
            Some((question, text)) => {
                form::type_answer(&stored.request, &mut state, question, text)?
            }
            None => {
                "Start a typed answer with its question number, for example \"1: your answer\"."
                    .into()
            }
        };
        self.save_form_state(&request_id, &state).await?;
        Ok(Some(FormUpdate {
            toast,
            message_id,
            text: form::text(&stored.request, &state),
            actions: form::actions(&stored.request, &state),
        }))
    }

    async fn form_request(
        &self,
        request_id: &str,
        destination: &str,
    ) -> Result<StoredApproval, String> {
        let stored = self
            .store
            .get_approval(request_id.to_string())
            .await
            .map_err(error_string)?
            .ok_or_else(|| "this form is unknown or expired".to_string())?;
        let route = self
            .store
            .get_route(stored.route_id)
            .await
            .map_err(error_string)?
            .ok_or_else(|| "this form's route no longer exists".to_string())?;
        let in_topic = route.channels.iter().any(|binding| {
            matches!(binding, ChannelBinding::Telegram { topic_id } if topic_id.to_string() == destination)
        });
        if !in_topic || !form::answerable(&stored.request) {
            return Err("this form does not belong to this topic".into());
        }
        Ok(stored)
    }

    async fn form_state(&self, request_id: &str) -> Result<FormState, String> {
        match self
            .store
            .get_metadata(format!("form:{request_id}"))
            .await
            .map_err(error_string)?
        {
            Some(json) => serde_json::from_str(&json).map_err(error_string),
            None => Ok(FormState::default()),
        }
    }

    async fn save_form_state(&self, request_id: &str, state: &FormState) -> Result<(), String> {
        self.store
            .set_metadata(
                format!("form:{request_id}"),
                serde_json::to_string(state).map_err(error_string)?,
            )
            .await
            .map_err(error_string)
    }

    /// Resolves the form through Wakterm. A refusal, such as Wakterm stopping
    /// before submitting, leaves the form open and is shown to the user.
    async fn close_form(
        &self,
        stored: &StoredApproval,
        state: &mut FormState,
        choice: &str,
        answers: Option<&str>,
        closed: &str,
    ) -> Result<String, String> {
        self.wakterm
            .resolve_approval(
                &stored.request.request_id,
                &stored.request.agent_id,
                &stored.request.incarnation_id,
                choice,
                answers,
            )
            .await
            .map_err(error_string)?;
        state.closed = Some(closed.to_string());
        Ok(closed.to_string())
    }

    pub fn new(
        store: StoreHandle,
        wakterm: WaktermCli,
        channels: RealChannels,
        health: SupervisorHandle,
        capabilities: Vec<String>,
        control_socket: PathBuf,
    ) -> Self {
        let workflows = Arc::new(OfflineService::new_real(
            store.clone(),
            wakterm.clone(),
            channels.clone(),
        ));
        Self {
            store,
            wakterm,
            channels,
            workflows,
            health,
            capabilities,
            control_socket,
            started_at: Instant::now(),
            last_agents: tokio::sync::RwLock::new(HashMap::new()),
            route_changes: tokio::sync::Mutex::new(()),
            health_candidates: tokio::sync::Mutex::new(BTreeSet::new()),
            archives: ChatArchives::default(),
            feed_directory: None,
        }
    }

    pub fn with_chat_archives(mut self, archives: ChatArchives) -> Self {
        self.archives = archives;
        self
    }

    pub fn with_feed_directory(mut self, directory: PathBuf) -> Self {
        self.feed_directory = Some(directory);
        self
    }

    /// Archives an agent's post once Signal confirms it, with the text that
    /// was actually sent. Panetone's own notices are not agent posts.
    async fn archive_delivered(&self, item: &OutboxItem, receipt: &str) {
        if self.archives.is_empty()
            || item.kind != ChannelKind::Signal
            || item.sender_harness.is_none()
            // A direct reply is not part of the group's record.
            || item.destination.starts_with(SIGNAL_DIRECT_PREFIX)
        {
            return;
        }
        let Some(route_id) = item.route_id else {
            return;
        };
        let route = match self.store.get_route(route_id).await {
            Ok(Some(route)) => route,
            _ => return,
        };
        self.archives.append(
            &route.title,
            &ArchiveEntry {
                // Signal's receipt is the message timestamp in milliseconds.
                sent_ms: receipt.parse().unwrap_or_else(|_| now_ms()),
                sender: "Clod".into(),
                text: item.attempt_body(),
                attachments: item
                    .attachments
                    .iter()
                    .map(|attachment| attachment.file_name.clone())
                    .collect(),
                group: item.destination.clone(),
            },
        );
    }

    pub async fn event_once(&self) -> Result<usize, String> {
        let Some(mut cursor) = self
            .store
            .get_metadata("wakterm_event_cursor".into())
            .await
            .map_err(error_string)?
            .map(|value| value.parse::<u64>())
            .transpose()
            .map_err(|_| "stored Wakterm event cursor is invalid".to_string())?
        else {
            return Err("Wakterm event cursor has not been initialized".into());
        };
        let mut recorded = 0usize;
        loop {
            match self
                .wakterm
                .event_page(cursor, 100)
                .await
                .map_err(error_string)?
            {
                EventRead::Events {
                    events,
                    next_after_sequence,
                    latest_sequence,
                } => {
                    let route_agents = if events.iter().any(needs_routes) {
                        let live = self.live_routes().await.map_err(error_string)?;
                        self.reconcile_live_routes(&live).await?;
                        let routes = self.store.list_routes().await.map_err(error_string)?;
                        project_live_routes(&routes, &live)?
                    } else {
                        Vec::new()
                    };
                    let outcome = self
                        .store
                        .ingest_agent_events(
                            cursor,
                            next_after_sequence,
                            events,
                            route_agents,
                            now_ms(),
                        )
                        .await
                        .map_err(error_string)?;
                    if !outcome.last_agents.is_empty() {
                        let mut last_agents = self.last_agents.write().await;
                        for last in outcome.last_agents {
                            last_agents.insert(last.route_id, last.agent);
                        }
                    }
                    recorded += outcome.recorded as usize;
                    cursor = next_after_sequence;
                    if cursor >= latest_sequence {
                        return Ok(recorded);
                    }
                }
                EventRead::CursorTooOld {
                    requested_after_sequence,
                    oldest_available_sequence,
                    latest_sequence,
                    catalog_as_of_sequence,
                } => {
                    let catalog = self.wakterm.catalog().await.map_err(error_string)?;
                    let fresh_catalog_as_of_sequence = catalog.as_of_event_sequence;
                    self.store
                        .recover_event_cursor_gap(
                            EventCursorGap {
                                requested_after_sequence,
                                oldest_available_sequence,
                                latest_sequence,
                                recovery_catalog_as_of_sequence: catalog_as_of_sequence,
                                fresh_catalog_as_of_sequence,
                                recorded_at_ms: now_ms(),
                            },
                            catalog,
                        )
                        .await
                        .map_err(error_string)?;
                    return Err(format!(
                        "Wakterm event cursor {requested_after_sequence} was older than retained sequence {oldest_available_sequence}; the cursor advanced to fresh catalog sequence {fresh_catalog_as_of_sequence}"
                    ));
                }
                EventRead::Unsupported => {
                    return Err("Wakterm event_stream.v1 is unavailable".into());
                }
            }
        }
    }

    pub async fn reconcile_live_routes(&self, live: &LiveRouteSnapshot) -> Result<usize, String> {
        if self.channels.telegram.is_none() {
            return Ok(0);
        }
        let _change = self.route_changes.lock().await;
        let mut routes = self.store.list_routes().await.map_err(error_string)?;
        let mut created = 0;
        for live_route in live.routes() {
            if live_route.agents.is_empty() {
                continue;
            }
            if !valid_route_title(&live_route.title) {
                tracing::warn!(
                    title = %live_route.title,
                    "live Wakterm title cannot be used as a Panetone route"
                );
                continue;
            }
            match exact_route(&routes, &live_route.title) {
                Ok(_) => continue,
                Err("not_found") => {}
                Err(detail) => {
                    return Err(format!(
                        "cannot reconcile live Wakterm route {:?}: {detail}",
                        live_route.title
                    ));
                }
            }
            let topic_id = self
                .channels
                .create_telegram_topic(&live_route.title)
                .await
                .map_err(error_string)?;
            let route = telegram_route(live_route.title.clone(), topic_id);
            self.store
                .save_route(route.clone(), now_ms())
                .await
                .map_err(error_string)?;
            tracing::info!(
                title = %route.title,
                topic_id,
                "created route for live Wakterm agent"
            );
            routes.push(route);
            created += 1;
        }
        Ok(created)
    }

    /// Sends the oldest pending post of each channel, the channels side by
    /// side, so one channel's rate limit or outage never holds up the other's
    /// posts. Each channel's posts still go in the order they were queued.
    pub async fn outbox_once(&self) -> Result<usize, String> {
        let pending = self.store.pending_outbox().await.map_err(error_string)?;
        let oldest = |kind: ChannelKind| pending.iter().find(|item| item.kind == kind).cloned();
        let (telegram, signal) = tokio::join!(
            async {
                match oldest(ChannelKind::Telegram) {
                    Some(item) => self.deliver_outbox_item(item).await,
                    None => Ok(0),
                }
            },
            async {
                match oldest(ChannelKind::Signal) {
                    Some(item) => self.deliver_outbox_item(item).await,
                    None => Ok(0),
                }
            },
        );
        Ok(telegram? + signal?)
    }

    async fn deliver_outbox_item(&self, mut item: OutboxItem) -> Result<usize, String> {
        let expected_attempts = item.attempts;
        item.state = OutboxState::Delivering;
        item.attempts += 1;
        // A workflow may be sending its own post at this moment.
        if !self
            .store
            .claim_outbox(item.clone(), OutboxState::Pending, now_ms())
            .await
            .map_err(error_string)?
        {
            return Ok(0);
        }
        let attempt = OutboxItem {
            body: item.attempt_body(),
            ..item.clone()
        };
        let routes = match attempt.kind {
            ChannelKind::Signal => self.store.list_routes().await.map_err(error_string)?,
            ChannelKind::Telegram => Vec::new(),
        };
        let signal_account = signal_group_account(&routes, attempt.route_id, &attempt.destination);
        match self.channels.send_as(&attempt, signal_account).await {
            Ok(receipt) => {
                self.archive_delivered(&item, &receipt.external_id).await;
                item.state = OutboxState::Delivered;
                item.external_receipt = Some(receipt.external_id);
                item.last_error = None;
            }
            Err(error) => {
                if error.may_have_delivered() {
                    item.uncertain_attempts += 1;
                }
                tracing::warn!(
                    effect_id = %item.id,
                    channel = ?item.kind,
                    attempts = item.attempts,
                    may_have_posted = error.may_have_delivered(),
                    error = %error,
                    "channel post failed"
                );
                item.state = if !error.retryable() {
                    OutboxState::Failed
                } else if item.uncertain_attempts >= MAX_UNCERTAIN_ATTEMPTS {
                    // Each further try risks another visible duplicate.
                    OutboxState::Indeterminate
                } else {
                    OutboxState::Pending
                };
                item.last_error = Some(error.to_string());
            }
        }
        if item.attempts != expected_attempts + 1 {
            return Err("outbox attempt accounting changed unexpectedly".into());
        }
        self.store
            .save_outbox(item, now_ms())
            .await
            .map_err(error_string)?;
        Ok(1)
    }

    /// Delivers queued messages to agents that are idle. Agents are served
    /// independently: Wakterm can take minutes to confirm one delivery, and
    /// meanwhile messages for other agents are still delivered.
    pub async fn busy_once(&self) -> Result<usize, String> {
        let mut settled = 0;
        let mut attempted = 0;
        let mut serving = BTreeSet::new();
        let mut deliveries = FuturesUnordered::new();
        let mut failure = None;
        let mut rescan = tokio::time::interval(QUEUE_RESCAN);
        rescan.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                Some((agent_id, result)) = deliveries.next() => {
                    serving.remove(&agent_id);
                    if let Err(error) = result {
                        failure.get_or_insert(error);
                    }
                }
                // After an error, deliveries under way are only finished.
                _ = rescan.tick(), if failure.is_none() => {
                    match self.queued_for_idle(&serving).await {
                        Ok((proven, waiting)) => {
                            settled += proven;
                            for (route, agent_id, queued, held) in waiting {
                                attempted += 1;
                                serving.insert(agent_id.clone());
                                deliveries.push(async move {
                                    let delivered = self.deliver_queued(&route, &queued).await;
                                    let told = self.tell_senders_of_held(&held).await;
                                    (agent_id, delivered.and(told))
                                });
                            }
                        }
                        Err(error) => failure = Some(error),
                    }
                }
            }
            if deliveries.is_empty() {
                return match failure {
                    Some(error) => Err(error),
                    None if attempted == 0 => Ok(settled),
                    None => Ok(attempted),
                };
            }
        }
    }

    /// Settles unconfirmed sends, then lists the queued messages of each agent
    /// that can take them now, leaving out agents being served already and
    /// agents a channel message is waiting for.
    async fn queued_for_idle(
        &self,
        serving: &BTreeSet<String>,
    ) -> Result<(usize, Vec<QueuedForAgent>), String> {
        let settled = self
            .workflows
            .settle_unconfirmed_sends(now_ms())
            .await
            .map_err(error_string)?;
        let workflows = self.store.awaiting_target().await.map_err(error_string)?;
        if workflows.is_empty() {
            return Ok((settled, Vec::new()));
        }
        let live = self.live_routes().await.map_err(error_string)?;
        // The store lists queued work oldest first. Each agent's waiting
        // messages are gathered in that order, so it receives them in order.
        let mut waiting: Vec<(Route, AgentBinding, Vec<crate::store::StoredWorkflow>)> = Vec::new();
        for workflow in workflows {
            let Some(route) = self
                .store
                .get_route(workflow.workflow.target_route_id)
                .await
                .map_err(error_string)?
            else {
                continue;
            };
            // Keep the agent chosen when the message was sent; select falls
            // back to that agent's replacement only if it is gone.
            let Some(binding) =
                resolve_live(&live, &route, Some(&workflow.workflow.observed_target))?
            else {
                continue;
            };
            match waiting
                .iter_mut()
                .find(|(_, agent, _)| agent.agent_id == binding.agent_id)
            {
                Some((_, _, queued)) => queued.push(workflow),
                None => waiting.push((route, binding, vec![workflow])),
            }
        }
        // A person's message goes first: with a steady stream of agent mail,
        // each batch would start a turn that keeps the person waiting again.
        let owed = self
            .store
            .agents_owed_channel_input()
            .await
            .map_err(error_string)?;
        let now = now_ms();
        let mut idle = Vec::new();
        for (route, binding, mut queued) in waiting {
            if serving.contains(&binding.agent_id) || owed.contains(&binding.agent_id) {
                continue;
            }
            let held = held_too_long(&queued, now);
            // Wakterm would only refuse an agent in the middle of a turn, so
            // its queued messages wait without asking until the turn ends.
            // Its agent list can go on showing a turn that never started,
            // so a message is still offered once its last try is a minute old.
            if live.is_working(&binding)
                && queued
                    .iter()
                    .map(|workflow| workflow.updated_at_ms)
                    .max()
                    .is_some_and(|last| now - last < BUSY_REPROBE_MS)
            {
                // A message meant for the active turn waits only because a
                // dialog or a draft held the keyboard, so it is tried again
                // soon, on its own.
                queued.retain(|workflow| workflow.command.mode != SendMode::Idle);
                queued.truncate(1);
                if queued
                    .first()
                    .is_none_or(|workflow| now - workflow.updated_at_ms < STEER_RETRY_MS)
                {
                    continue;
                }
            }
            let agent_id = binding.agent_id.clone();
            idle.push((route.with_agent(binding), agent_id, queued, held));
        }
        Ok((settled, idle))
    }

    /// Delivers the messages queued for one agent, oldest first.
    async fn deliver_queued(
        &self,
        route: &Route,
        queued: &[crate::store::StoredWorkflow],
    ) -> Result<(), String> {
        // One-way messages that waited together go in one prompt, so the
        // agent answers them once; a message that asks for a reply goes on
        // its own, after the ones before it.
        let batch = queued
            .iter()
            .take_while(|workflow| !workflow.command.return_final)
            .collect::<Vec<_>>();
        if batch.len() > 1 {
            let ids = batch
                .iter()
                .map(|workflow| workflow.command.id)
                .collect::<Vec<_>>();
            return match self.workflows.retry_busy_batch(&ids, route, now_ms()).await {
                Ok(outcomes) => {
                    for ((_, outcome), workflow) in outcomes.into_iter().zip(&batch) {
                        self.settle_busy_outcome(workflow, outcome).await?;
                    }
                    Ok(())
                }
                Err(ServiceError::RouteUnavailable(_)) => Ok(()),
                Err(error) => Err(error.to_string()),
            };
        }
        let workflow = &queued[0];
        let outcome = self
            .workflows
            .retry_busy_target(workflow.command.id, route, now_ms())
            .await;
        self.settle_busy_outcome(workflow, outcome).await
    }

    /// Handles a queued message's delivery attempt: a sender told its message
    /// was queued hears when it was not delivered after all.
    async fn settle_busy_outcome(
        &self,
        workflow: &crate::store::StoredWorkflow,
        outcome: Result<crate::service::ServiceAck, ServiceError>,
    ) -> Result<(), String> {
        match outcome {
            Ok(_) | Err(ServiceError::RouteUnavailable(_)) => Ok(()),
            Err(ServiceError::AdmissionFailed(
                state @ (WorkflowState::Failed | WorkflowState::Indeterminate),
            )) => {
                self.tell_sender_queued_send_ended(workflow, state, "")
                    .await
            }
            Err(ServiceError::AdmissionRejected {
                state: state @ (WorkflowState::Failed | WorkflowState::Indeterminate),
                status,
                detail,
            }) => {
                let detail = format!("{status:?}: {detail}");
                self.tell_sender_queued_send_ended(workflow, state, &detail)
                    .await
            }
            Err(error) => Err(error.to_string()),
        }
    }

    /// Tells the agent that sent a queued message that it was not delivered.
    /// Its acknowledgement said the message was queued, and the failure is
    /// otherwise posted only in the target's channel, which the sender does
    /// not read.
    async fn tell_sender_queued_send_ended(
        &self,
        queued: &crate::store::StoredWorkflow,
        state: WorkflowState,
        detail: &str,
    ) -> Result<(), String> {
        let outcome = if state == WorkflowState::Failed {
            format!(
                "was not delivered: {detail}. Nothing was typed into {}; send it again once that is fixed.",
                queued.command.target
            )
        } else {
            format!(
                "may not have been delivered{}{detail}. Check {} before sending it again.",
                if detail.is_empty() { "" } else { ": " },
                queued.command.target
            )
        };
        let message = format!(
            "{OWN_NOTICE} Your queued message {} to {} (\"{}\") {outcome}",
            queued.command.id,
            queued.command.target,
            crate::service::offline::request_summary(&queued.command.message)
        );
        self.tell_sender(queued, b"queued-send-ended", message)
            .await
    }

    /// Tells each agent whose messages a dialog, a draft or the like has kept
    /// from their target for long, once, what holds them. Its acknowledgement
    /// said only that they were queued. `held` has one entry for each sender.
    async fn tell_senders_of_held(&self, held: &[HeldSends]) -> Result<(), String> {
        for HeldSends {
            oldest,
            count,
            reason,
        } in held
        {
            // The attempt just made may have delivered it.
            let waiting = self
                .store
                .get_workflow(oldest.command.id)
                .await
                .map_err(error_string)?
                .is_some_and(|now| now.workflow.state == WorkflowState::AwaitingTargetIdle);
            if !waiting {
                continue;
            }
            let since = chrono::DateTime::from_timestamp_millis(oldest.created_at_ms)
                .map(|time| {
                    time.with_timezone(&chrono::Local)
                        .format("%b %-d %-I:%M %p")
                        .to_string()
                })
                .unwrap_or_default();
            let target = &oldest.command.target;
            let message = format!(
                "{OWN_NOTICE} {target} has not received {count} of your messages; the oldest is from {since}, {} (\"{}\"): {reason}. Panetone delivers them in order once {target} can take input; do not send them again.",
                oldest.command.id,
                crate::service::offline::request_summary(&oldest.command.message)
            );
            self.tell_sender(oldest, HELD_NOTICE, message).await?;
        }
        Ok(())
    }

    /// Sends the agent that sent a queued message one notice of a kind about
    /// it, from the target's route. A sender outside Wakterm, or one no longer
    /// running, is not told.
    async fn tell_sender(
        &self,
        queued: &crate::store::StoredWorkflow,
        kind: &[u8],
        message: String,
    ) -> Result<(), String> {
        let id = WorkflowId::new(Uuid::new_v5(&queued.command.id.as_uuid(), kind));
        if queued.workflow.observed_source.harness == "external"
            || self
                .store
                .get_workflow(id)
                .await
                .map_err(error_string)?
                .is_some()
        {
            return Ok(());
        }
        let routes = (
            self.store
                .get_route(queued.workflow.target_route_id)
                .await
                .map_err(error_string)?,
            self.store
                .get_route(queued.workflow.source_route_id)
                .await
                .map_err(error_string)?,
        );
        let (Some(target), Some(sender)) = routes else {
            return Ok(());
        };
        let live = self.live_routes().await.map_err(error_string)?;
        let Some(sender_binding) =
            resolve_live(&live, &sender, Some(&queued.workflow.observed_source))?
        else {
            return Ok(());
        };
        let command = SendCommand {
            id,
            source: queued.command.target.clone(),
            target: queued.command.source.clone(),
            message,
            return_final: false,
            mode: SendMode::Steer,
            reply: false,
            timeout_ms: 0,
        };
        match self
            .workflows
            .submit(
                command,
                &target.with_agent(queued.workflow.observed_target.clone()),
                &sender.with_agent(sender_binding),
                now_ms(),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(error) => {
                tracing::warn!(error = %error, request = %queued.command.id, "the sender of a queued message was not told what became of it");
                Ok(())
            }
        }
    }

    pub async fn terminal_once(&self) -> Result<usize, String> {
        if !self
            .store
            .has_unresolved_terminal()
            .await
            .map_err(error_string)?
        {
            return Ok(0);
        }
        let cursor = self
            .store
            .get_metadata("wakterm_return_cursor".into())
            .await
            .map_err(error_string)?
            .as_deref()
            .unwrap_or("0")
            .parse::<u64>()
            .map_err(|_| "stored Wakterm return cursor is invalid".to_string())?;
        let terminals = self
            .wakterm
            .terminal_events(cursor)
            .await
            .map_err(error_string)?;
        let mut processed = 0;
        let mut next = cursor;
        for terminal in terminals {
            if terminal.terminal_event_sequence <= next {
                return Err("Wakterm return terminal sequences are not increasing".into());
            }
            let request_id = Uuid::parse_str(&terminal.request_id)
                .map(WorkflowId::new)
                .map_err(|_| "Wakterm returned an invalid request UUID".to_string())?;
            if let Some(workflow) = self
                .store
                .get_workflow(request_id)
                .await
                .map_err(error_string)?
            {
                if let Some(target) = workflow.workflow.submitted_target.clone() {
                    if target.agent_id != terminal.target_agent_id {
                        return Err("Wakterm return terminal target identity changed".into());
                    }
                    let source_route = self
                        .store
                        .get_route(workflow.workflow.source_route_id)
                        .await
                        .map_err(error_string)?
                        .ok_or_else(|| "return terminal source route is missing".to_string())?;
                    self.workflows
                        .persist_terminal(
                            TerminalResult {
                                workflow_id: request_id,
                                source: workflow.workflow.observed_source,
                                target,
                                status: terminal.state,
                                message: terminal
                                    .final_message
                                    .or(terminal.detail)
                                    .unwrap_or_default(),
                            },
                            &source_route,
                            now_ms(),
                        )
                        .await
                        .map_err(error_string)?;
                } else if matches!(
                    workflow.workflow.state,
                    WorkflowState::AdmissionPrepared | WorkflowState::Steering
                ) {
                    tracing::debug!(
                        request_id = %request_id,
                        terminal_event_sequence = terminal.terminal_event_sequence,
                        "deferring return terminal until admission state is durable"
                    );
                    break;
                } else {
                    tracing::warn!(
                        request_id = %request_id,
                        terminal_event_sequence = terminal.terminal_event_sequence,
                        workflow_state = ?workflow.workflow.state,
                        "ignoring return terminal for a workflow that was never submitted"
                    );
                }
            }
            next = terminal.terminal_event_sequence;
            self.store
                .set_metadata("wakterm_return_cursor".into(), next.to_string())
                .await
                .map_err(error_string)?;
            processed += 1;
        }
        Ok(processed)
    }

    /// Adds a person's message to a room's transcript and queues it for every
    /// agent in the room.
    async fn post_to_room(
        &self,
        live: &LiveRouteSnapshot,
        routes: &[Route],
        route: &Route,
        settings: Option<&RoomSettings>,
        speaker: String,
        text: String,
    ) -> Result<RoomMessage, String> {
        let recipients = room_agents(live, routes, route, settings)
            .into_iter()
            .map(|agent| agent.agent_id)
            .collect();
        self.store
            .post_room_message(
                route.id,
                RoomMessage {
                    id: 0,
                    kind: "user".into(),
                    speaker,
                    harness: None,
                    text,
                    created_at_ms: now_ms(),
                },
                recipients,
            )
            .await
            .map_err(error_string)
    }

    /// Names to show for room speakers: an agent's route title, or its Wakterm
    /// name when its tab holds several agents. Remembered so an agent that
    /// has gone keeps its name in the transcript.
    async fn room_names(
        &self,
        live: &LiveRouteSnapshot,
    ) -> Result<BTreeMap<String, String>, String> {
        let mut names: BTreeMap<String, String> = match self
            .store
            .get_metadata(ROOM_NAMES_KEY.into())
            .await
            .map_err(error_string)?
        {
            Some(json) => serde_json::from_str(&json).map_err(error_string)?,
            None => BTreeMap::new(),
        };
        let mut changed = false;
        for live_route in live.routes() {
            for agent in &live_route.agents {
                // An agent is known by its route; agents sharing one tab are
                // told apart by their Wakterm names.
                let name = if live_route.agents.len() == 1 {
                    live_route.title.clone()
                } else {
                    live.agent_name(agent)
                        .map(str::to_owned)
                        .unwrap_or_else(|| format!("{}_{}", live_route.title, agent.harness))
                };
                if names.get(&agent.agent_id) != Some(&name) {
                    names.insert(agent.agent_id.clone(), name);
                    changed = true;
                }
            }
        }
        if changed {
            self.store
                .set_metadata(
                    ROOM_NAMES_KEY.into(),
                    serde_json::to_string(&names).map_err(error_string)?,
                )
                .await
                .map_err(error_string)?;
        }
        Ok(names)
    }

    /// Delivers queued room messages to their agents, each labelled with its
    /// speaker. Everything waiting for an agent goes in one prompt, so an
    /// agent that was busy answers the conversation as it now stands, once,
    /// instead of each message in turn. An agent's first room message also
    /// explains the room.
    pub async fn rooms_once(&self) -> Result<usize, String> {
        let deliveries = self
            .store
            .pending_room_deliveries()
            .await
            .map_err(error_string)?;
        if deliveries.is_empty() {
            return Ok(0);
        }
        let live = self.live_routes().await.map_err(error_string)?;
        let names = self.room_names(&live).await?;
        let rooms = self.store.rooms().await.map_err(error_string)?;
        let routes = self.store.list_routes().await.map_err(error_string)?;
        // Each agent's waiting messages in each room, oldest first.
        let mut batches: Vec<Vec<RoomDelivery>> = Vec::new();
        for delivery in deliveries {
            match batches.iter_mut().find(|batch| {
                batch[0].route_id == delivery.route_id && batch[0].agent_id == delivery.agent_id
            }) {
                Some(batch) => batch.push(delivery),
                None => batches.push(vec![delivery]),
            }
        }
        let mut done = 0;
        for mut batch in batches {
            let room = routes.iter().find(|route| route.id == batch[0].route_id);
            let (Some(route), Some(settings)) = (
                room,
                room.and_then(|route| rooms.get(&route.id.to_string())),
            ) else {
                for delivery in batch {
                    self.store
                        .set_room_delivery(delivery, "dropped".into())
                        .await
                        .map_err(error_string)?;
                }
                continue;
            };
            let agents = room_agents(&live, &routes, route, Some(settings));
            let Some(binding) = agents
                .iter()
                .find(|agent| agent.agent_id == batch[0].agent_id)
                .cloned()
            else {
                continue;
            };
            let member = !live.route(&route.title).is_ok_and(|live_route| {
                live_route
                    .agents
                    .iter()
                    .any(|agent| agent.agent_id == binding.agent_id)
            });
            // A member agent busy with its own work hears the room when its
            // turn ends, so room messages start turns of their own and the
            // work turn's output stays out of the room.
            if member && live.is_working(&binding) {
                continue;
            }
            // An agent alone with one person is in an ordinary conversation, so
            // its prompt carries no room intro or speaker name; an endchat
            // profile, for one, keeps every prompt in its log word for word.
            let alone = agents.len() == 1;
            let named = !alone
                || self
                    .store
                    .room_people(route.id)
                    .await
                    .map_err(error_string)?
                    > 1;
            let intro_key = format!("room_intro:{}:{}", route.id, binding.agent_id);
            let introduced = alone
                || self
                    .store
                    .get_metadata(intro_key.clone())
                    .await
                    .map_err(error_string)?
                    .is_some();
            let mut text = String::new();
            if !introduced {
                let members = agents
                    .iter()
                    .filter(|agent| agent.agent_id != binding.agent_id)
                    .map(|agent| {
                        names
                            .get(&agent.agent_id)
                            .cloned()
                            .unwrap_or_else(|| agent.agent_id.clone())
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                text.push_str(&room_intro(&route.title, &members, member));
                text.push_str("\n\n");
            }
            // A long backlog is cut to its newest messages, so the prompt stays
            // readable; the ones left out are said to be.
            let mut size = 0;
            let kept = batch
                .iter()
                .rev()
                .take_while(|delivery| {
                    size += delivery.text.len();
                    size <= ROOM_BATCH_CHARS
                })
                .count()
                .max(1);
            let skipped = batch.drain(..batch.len() - kept).collect::<Vec<_>>();
            if !skipped.is_empty() {
                text.push_str(&format!(
                    "{} room messages since your last turn, oldest first; {} earlier ones are left out:\n\n",
                    batch.len(),
                    skipped.len()
                ));
            } else if batch.len() > 1 {
                text.push_str(&format!(
                    "{} room messages since your last turn, oldest first:\n\n",
                    batch.len()
                ));
            }
            let messages = batch
                .iter()
                .map(|delivery| {
                    if !named {
                        return delivery.text.clone();
                    }
                    let speaker = if delivery.speaker_is_agent {
                        names
                            .get(&delivery.speaker)
                            .cloned()
                            .unwrap_or_else(|| delivery.speaker.clone())
                    } else {
                        delivery.speaker.clone()
                    };
                    with_opening(&format!("{speaker} says:"), &delivery.text)
                })
                .collect::<Vec<_>>();
            text.push_str(&messages.join("\n\n"));
            let namespace = Uuid::new_v5(&Uuid::NAMESPACE_URL, b"https://panetone.dev/rooms/v1");
            let id = EffectId::new(Uuid::new_v5(
                &namespace,
                format!("{}\0{}\0{}", batch[0].id, batch[0].attempts, batch.len()).as_bytes(),
            ));
            // Saved before the prompt is written, so the turn it starts or
            // joins is recognized as a room turn however fast it answers.
            let input_sha256 = DeliveryProof::input_sha256(&text);
            let tab_expanded_sha256 = DeliveryProof::tab_expanded_sha256(&text);
            for delivery in &mut batch {
                delivery.attempts += 1;
                delivery.input_sha256 = Some(input_sha256.clone());
                delivery.tab_expanded_sha256 = tab_expanded_sha256.clone();
                delivery.request_id = Some(id.to_string());
                self.store
                    .set_room_delivery(delivery.clone(), "pending".into())
                    .await
                    .map_err(error_string)?;
            }
            // A member's turn is its own route's, so a room message waits for it.
            let mode = if member {
                SendMode::Idle
            } else {
                SendMode::Steer
            };
            let state = match self.wakterm.send(id, &binding, &text, mode, None).await {
                Err(error) => {
                    tracing::warn!(error = %error, agent = %binding.agent_id, "room message was not delivered");
                    "indeterminate"
                }
                Ok(receipt) => match receipt.status {
                    AdmissionStatus::Accepted => "delivered",
                    // Nothing was written; the next pass offers it again.
                    _ if receipt.definitive && receipt.prompt_written != Some(true) => continue,
                    _ => "indeterminate",
                },
            };
            if !introduced && state == "delivered" {
                self.store
                    .set_metadata(intro_key, "1".into())
                    .await
                    .map_err(error_string)?;
            }
            for delivery in skipped {
                self.store
                    .set_room_delivery(delivery, "skipped".into())
                    .await
                    .map_err(error_string)?;
            }
            for delivery in batch {
                self.store
                    .set_room_delivery(delivery, state.into())
                    .await
                    .map_err(error_string)?;
                done += 1;
            }
        }
        Ok(done)
    }

    /// Projects new agent messages from each endchat profile's log to the
    /// route it serves. A route's first read starts at the end of the log, so
    /// earlier history is not posted.
    pub async fn endchat_once(&self) -> Result<usize, String> {
        let profiles = self.endchat_profiles().await?;
        let mut projected = 0;
        // One profile's failure must not hold up the others' messages; the
        // first failure is reported once every profile has been read.
        let mut failure = None;
        for (route_id, profile) in profiles {
            let Ok(route_id) = Uuid::parse_str(&route_id).map(RouteId::new) else {
                continue;
            };
            let key = format!("endchat_log_cursor:{route_id}");
            let stored = self
                .store
                .get_metadata(key.clone())
                .await
                .map_err(error_string)?;
            let Some(cursor) = stored
                .as_deref()
                .and_then(|json| serde_json::from_str::<crate::endchat::LogCursor>(json).ok())
            else {
                let start = crate::endchat::end_of_log(&profile);
                self.store
                    .set_metadata(key, serde_json::to_string(&start).map_err(error_string)?)
                    .await
                    .map_err(error_string)?;
                continue;
            };
            let (messages, next) = match crate::endchat::read(&profile, &cursor) {
                Ok(read) => read,
                Err(error) => {
                    failure.get_or_insert(format!(
                        "cannot read the endchat log in {profile}: {error}"
                    ));
                    continue;
                }
            };
            if next == cursor {
                continue;
            }
            match self
                .store
                .ingest_endchat_messages(
                    route_id,
                    crate::endchat::binding(&profile),
                    messages,
                    key,
                    serde_json::to_string(&next).map_err(error_string)?,
                    now_ms(),
                )
                .await
            {
                Ok(outcome) => projected += outcome.visible_outputs as usize,
                Err(error) => {
                    failure.get_or_insert(format!("endchat profile {profile}: {error}"));
                }
            }
        }
        match failure {
            Some(failure) => Err(failure),
            None => Ok(projected),
        }
    }

    /// Wakterm's live routes, with each route an endchat profile serves bound to
    /// that profile instead of any Wakterm agent.
    async fn live_routes(&self) -> Result<LiveRouteSnapshot, WaktermCliError> {
        let mut live = self.wakterm.live_routes().await?;
        let profiles = self
            .endchat_profiles()
            .await
            .map_err(WaktermCliError::Rejected)?;
        if !profiles.is_empty() {
            let routes = self
                .store
                .list_routes()
                .await
                .map_err(|error| WaktermCliError::Rejected(error.to_string()))?;
            for route in routes {
                if let Some(profile) = profiles.get(&route.id.to_string()) {
                    live.serve_route(&route.title, crate::endchat::binding(profile));
                }
            }
        }
        Ok(live)
    }

    /// Makes an endchat profile serve a route, or with `none` hands the route
    /// back to Wakterm.
    async fn set_endchat_profile(&self, route_id: RouteId, profile: &str) -> Result<(), String> {
        let mut profiles = self.endchat_profiles().await?;
        if profile == "none" {
            profiles.remove(&route_id.to_string());
        } else {
            profiles.insert(route_id.to_string(), endchat_profile_path(profile)?);
        }
        self.store
            .set_metadata(
                ENDCHAT_PROFILES_KEY.into(),
                serde_json::to_string(&profiles).map_err(error_string)?,
            )
            .await
            .map_err(error_string)
    }

    async fn set_transcription(&self, route_id: RouteId, enabled: bool) -> Result<(), String> {
        let mut routes = self.transcribed_routes().await?;
        if enabled {
            routes.insert(route_id.to_string());
        } else {
            routes.remove(&route_id.to_string());
        }
        self.store
            .set_metadata(
                TRANSCRIBE_ROUTES_KEY.into(),
                serde_json::to_string(&routes).map_err(error_string)?,
            )
            .await
            .map_err(error_string)
    }

    /// The IDs of routes whose incoming audio is transcribed.
    async fn transcribed_routes(&self) -> Result<BTreeSet<String>, String> {
        match self
            .store
            .get_metadata(TRANSCRIBE_ROUTES_KEY.into())
            .await
            .map_err(error_string)?
        {
            Some(json) => serde_json::from_str(&json).map_err(error_string),
            None => Ok(BTreeSet::new()),
        }
    }

    /// Endchat profile directories by the ID of the route each serves.
    async fn endchat_profiles(&self) -> Result<BTreeMap<String, String>, String> {
        match self
            .store
            .get_metadata(ENDCHAT_PROFILES_KEY.into())
            .await
            .map_err(error_string)?
        {
            Some(json) => serde_json::from_str(&json).map_err(error_string),
            None => Ok(BTreeMap::new()),
        }
    }

    /// Sends tagged replies to their senders, then reminds agents that still
    /// owe a reply after a turn that something else started (ADR 0006).
    pub async fn replies_once(&self) -> Result<usize, String> {
        let messages = self
            .store
            .pending_reply_messages()
            .await
            .map_err(error_string)?;
        let debts = self.store.open_reply_debts().await.map_err(error_string)?;
        if messages.is_empty() && debts.is_empty() {
            return Ok(0);
        }
        let live = self.live_routes().await.map_err(error_string)?;
        let mut done = 0;
        // One text that answers several requests of one sender goes out once.
        let mut replies = Vec::<Vec<(ReplyMessage, ReplyDebt)>>::new();
        for message in messages {
            let request_id = message.request_id.ok_or("a reply names no request")?;
            let Some(debt) = self
                .store
                .reply_debt(request_id)
                .await
                .map_err(error_string)?
            else {
                self.store
                    .set_reply_message_state(message.id, "failed".into())
                    .await
                    .map_err(error_string)?;
                done += 1;
                continue;
            };
            match replies
                .iter_mut()
                .find(|reply| same_reply(&reply[0], &message, &debt))
            {
                Some(reply) => reply.push((message, debt)),
                None => replies.push(vec![(message, debt)]),
            }
        }
        for reply in replies {
            done += usize::from(self.send_reply(&live, &reply).await?);
        }
        let mut agents = BTreeMap::<String, Vec<ReplyDebt>>::new();
        // A debt whose agent said, with a progress update, that it is still
        // working is not raised again until that update's time is up.
        let now = now_ms();
        for debt in debts.into_iter().filter(|debt| debt.remindable(now)) {
            agents
                .entry(debt.target_agent_id.clone())
                .or_default()
                .push(debt);
        }
        for (agent_id, owed) in agents {
            done += usize::from(self.remind(&live, &agent_id, &owed).await?);
        }
        Ok(done)
    }

    /// Sends one tagged reply, with every request it answers, to their sender
    /// as a cross-agent message. Returns whether it left the pending state.
    async fn send_reply(
        &self,
        live: &LiveRouteSnapshot,
        reply: &[(ReplyMessage, ReplyDebt)],
    ) -> Result<bool, String> {
        let (message, debt) = reply.first().ok_or("a reply answers no request")?;
        let routes = (
            self.store
                .get_route(message.route_id)
                .await
                .map_err(error_string)?,
            self.store
                .get_route(debt.source_route_id)
                .await
                .map_err(error_string)?,
        );
        let (Some(replier), Some(sender)) = routes else {
            return Ok(false);
        };
        let replier_agent = AgentBinding {
            agent_id: message.agent_id.clone(),
            incarnation_id: String::new(),
            harness: String::new(),
            pane_id: None,
        };
        let (Some(replier_binding), Some(sender_binding)) = (
            resolve_live(live, &replier, Some(&replier_agent))?,
            resolve_live(live, &sender, Some(&debt.source_agent))?,
        ) else {
            // The sender is not running; the reply waits for it.
            return Ok(false);
        };
        // Each new attempt is a new request, since a failed one stays failed.
        let id = match message.attempts {
            0 => message.id.as_uuid(),
            attempt => Uuid::new_v5(
                &message.id.as_uuid(),
                format!("attempt-{attempt}").as_bytes(),
            ),
        };
        let command = SendCommand {
            id: WorkflowId::new(id),
            source: debt.target.clone(),
            target: debt.source.clone(),
            message: reply_text(message, reply.iter().map(|(_, debt)| debt)),
            return_final: false,
            mode: SendMode::Steer,
            reply: false,
            timeout_ms: 0,
        };
        let outcome = self
            .workflows
            .submit(
                command,
                &replier.with_agent(replier_binding),
                &sender.with_agent(sender_binding),
                now_ms(),
            )
            .await;
        let state = match outcome {
            Ok(_) => "sent",
            Err(ServiceError::RouteUnavailable(_)) => {
                return Ok(false);
            }
            // The channel post that must precede the prompt failed, so the
            // sender was not prompted; try again.
            Err(ServiceError::AuditFailed(error)) if message.attempts < REPLY_ATTEMPTS => {
                tracing::warn!(error = %error, request = %debt.request_id, attempt = message.attempts + 1, "reply will be retried");
                for (message, _) in reply {
                    self.store
                        .count_reply_attempt(message.id)
                        .await
                        .map_err(error_string)?;
                }
                return Ok(false);
            }
            Err(error) => {
                tracing::warn!(error = %error, request = %debt.request_id, "reply was not delivered");
                "failed"
            }
        };
        // The first message names the send, so it is settled last: a restart
        // in between repeats the same send, which delivers nothing twice.
        for (message, _) in reply.iter().rev() {
            self.store
                .set_reply_message_state(message.id, state.into())
                .await
                .map_err(error_string)?;
        }
        Ok(true)
    }

    /// Reminds an agent of the replies it owes, at most once after each turn
    /// that a reminder did not start and the model's safeguards did not
    /// refuse. Returns whether a reminder was sent.
    async fn remind(
        &self,
        live: &LiveRouteSnapshot,
        agent_id: &str,
        owed: &[ReplyDebt],
    ) -> Result<bool, String> {
        let Some(first) = owed.first() else {
            return Ok(false);
        };
        let Some(route) = self
            .store
            .get_route(first.target_route_id)
            .await
            .map_err(error_string)?
        else {
            return Ok(false);
        };
        let preferred = AgentBinding {
            agent_id: agent_id.into(),
            incarnation_id: String::new(),
            harness: String::new(),
            pane_id: None,
        };
        let Some(binding) = resolve_live(live, &route, Some(&preferred))? else {
            return Ok(false);
        };
        let after = owed
            .iter()
            .map(|debt| debt.after_sequence)
            .min()
            .unwrap_or(0);
        let Some(turn) = self
            .store
            .last_turn_end(binding.agent_id.clone(), after)
            .await
            .map_err(error_string)?
        else {
            return Ok(false);
        };
        if turn.superseded
            || turn.started_by_reminder
            || turn.reminded
            || turn.refused
            || now_ms() - turn.ended_at_ms < REPLY_REMINDER_DELAY_MS
        {
            return Ok(false);
        }
        let invalid = self
            .store
            .unreported_reply_tags(binding.agent_id.clone())
            .await
            .map_err(error_string)?;
        let body = reminder_body(owed, &invalid);
        let namespace = Uuid::new_v5(
            &Uuid::NAMESPACE_URL,
            b"https://panetone.dev/replies/reminder/v1",
        );
        let id = EffectId::new(Uuid::new_v5(
            &namespace,
            format!("{}\0{}", binding.agent_id, turn.turn_id).as_bytes(),
        ));
        let receipt = self
            .wakterm
            .send(id, &binding, &body, SendMode::Idle, None)
            .await
            .map_err(error_string)?;
        // Nothing was written to a busy agent; its current turn's end is
        // checked again.
        if receipt.prompt_written != Some(true) {
            return Ok(false);
        }
        self.store
            .record_reply_reminder(
                id,
                binding.agent_id,
                turn.turn_id,
                DeliveryProof::input_sha256(&body),
                invalid.iter().map(|message| message.id).collect(),
                now_ms(),
            )
            .await
            .map_err(error_string)?;
        Ok(true)
    }

    pub async fn pending_return_once(&self) -> Result<usize, String> {
        let pending = self.store.pending_returns().await.map_err(error_string)?;
        if pending.is_empty() {
            return Ok(0);
        }
        let live = self.live_routes().await.map_err(error_string)?;
        let mut attempted = 0;
        for returned in pending {
            let workflow = self
                .store
                .get_workflow(returned.workflow_id)
                .await
                .map_err(error_string)?
                .ok_or_else(|| "pending return workflow is missing".to_string())?;
            let route = self
                .store
                .get_route(workflow.workflow.source_route_id)
                .await
                .map_err(error_string)?
                .ok_or_else(|| "pending return source route is missing".to_string())?;
            let live_route = if let Some(binding) = live.current_agent(&returned.agent.source) {
                route.with_agent(binding)
            } else {
                let preferred = self.last_agents.read().await.get(&route.id).cloned();
                match resolve_live(&live, &route, preferred.as_ref())? {
                    Some(binding) => route.with_agent(binding),
                    None => route,
                }
            };
            attempted += 1;
            match self
                .workflows
                .deliver_pending_return(returned.workflow_id, &live_route, now_ms())
                .await
            {
                Ok(_) | Err(ServiceError::RouteUnavailable(_)) => {}
                Err(error) => return Err(error.to_string()),
            }
        }
        Ok(attempted)
    }

    pub async fn inbox_once(&self) -> Result<usize, String> {
        self.settle_awaiting_inbox(now_ms()).await?;
        let pending = self.store.pending_inbox().await.map_err(error_string)?;
        if pending.is_empty() {
            return Ok(0);
        }
        let after_sequence = self.event_cursor().await?;
        let routes = self.store.list_routes().await.map_err(error_string)?;
        let live = self.live_routes().await.map_err(error_string)?;
        let rooms = self.store.rooms().await.map_err(error_string)?;
        let transcribed_routes = self.transcribed_routes().await?;
        let mut attempted = 0;
        for mut item in pending {
            let matching = routes
                .iter()
                .filter(|route| route_matches_inbox(route, &item))
                .collect::<Vec<_>>();
            let [route] = matching.as_slice() else {
                continue;
            };
            // The transcript is saved with the message, so it is made once
            // and the agent receives the same text on every attempt.
            if transcribed_routes.contains(&route.id.to_string())
                && !item.transcribed
                && crate::transcribe::has_audio(&item.body)
            {
                item.body = match std::env::var(crate::transcribe::COMMAND_ENV) {
                    Ok(template) if !template.trim().is_empty() => {
                        crate::transcribe::transcribe(&template, &item.body).await
                    }
                    _ => format!(
                        "{}\n[transcription failed: {} is not set]",
                        item.body,
                        crate::transcribe::COMMAND_ENV
                    ),
                };
                item.transcribed = true;
                self.store
                    .save_inbox(item.clone(), "pending", None)
                    .await
                    .map_err(error_string)?;
            }
            // In a room a chat message joins the transcript and goes to every
            // agent there.
            if rooms.contains_key(&route.id.to_string()) {
                let speaker = item
                    .sender
                    .as_deref()
                    .and_then(|name| name.split_whitespace().next())
                    .unwrap_or("Someone")
                    .to_owned();
                let text = without_opening(&format!("{speaker} says:"), &item.body)
                    .unwrap_or(&item.body)
                    .to_owned();
                self.post_to_room(
                    &live,
                    &routes,
                    route,
                    rooms.get(&route.id.to_string()),
                    speaker,
                    text,
                )
                .await?;
                item.state = "delivered".into();
                self.store
                    .save_inbox(item.clone(), "pending", Some((route.id, item.channel)))
                    .await
                    .map_err(error_string)?;
                attempted += 1;
                continue;
            }
            let reply_agent = match item.reply_to_external_id.as_ref() {
                Some(receipt) => self
                    .store
                    .find_outbox_agent(item.channel, item.destination.clone(), receipt.clone())
                    .await
                    .map_err(error_string)?,
                None => None,
            };
            let last_agent = self.last_agents.read().await.get(&route.id).cloned();
            let preferred = reply_agent.as_ref().or(last_agent.as_ref());
            let Some(binding) = resolve_live(&live, route, preferred)? else {
                continue;
            };
            attempted += 1;
            item.state = "admission_prepared".into();
            item.proof = Some(DeliveryProof {
                agent_id: binding.agent_id.clone(),
                after_sequence,
                input_sha256: DeliveryProof::input_sha256(&item.body),
                tab_expanded_sha256: DeliveryProof::tab_expanded_sha256(&item.body),
                deadline_ms: now_ms() + INBOX_PROOF_WINDOW_MS,
                detail: "Panetone restarted while delivering it".into(),
                request_id: Some(item.admission_id().to_string()),
            });
            self.store
                .save_inbox(item.clone(), "pending", None)
                .await
                .map_err(error_string)?;
            // A direct message is never written into a turn another
            // conversation started, nor a group or Telegram message into a
            // turn a direct message started: the agent's reply would go to
            // the wrong audience. It waits and starts its own turn.
            let mode = if self.crosses_direct_boundary(route, &item).await? {
                SendMode::Idle
            } else {
                SendMode::Steer
            };
            let receipt = match self
                .wakterm
                .send(item.admission_id(), &binding, &item.body, mode, None)
                .await
            {
                Ok(receipt) => receipt,
                Err(error) => {
                    await_proof(&mut item, &error.to_string());
                    self.store
                        .save_inbox(item, "admission_prepared", None)
                        .await
                        .map_err(error_string)?;
                    return Err(error.to_string());
                }
            };
            receipt
                .validate(item.admission_id(), &binding)
                .map_err(error_string)?;
            item.receipt = Some(receipt.clone());
            item.state = match receipt.status {
                AdmissionStatus::Accepted => "delivered",
                // Nothing was written; a later pass offers it again.
                AdmissionStatus::Busy | AdmissionStatus::Blocked => {
                    item.state = "pending".into();
                    item.receipt = None;
                    self.store
                        .save_inbox(item.clone(), "admission_prepared", None)
                        .await
                        .map_err(error_string)?;
                    // A message for the running turn waits only when something
                    // is in its way, which its sender hears once it is
                    // pending again, so a failed notice cannot strand it.
                    if (mode == SendMode::Steer || receipt.status == AdmissionStatus::Blocked)
                        && now_ms() - item.created_at_ms >= INBOX_WAITING_NOTICE_MS
                    {
                        let detail = receipt.detail.as_deref().unwrap_or("it is busy");
                        if let Err(error) =
                            self.notify_waiting(&item, route, &binding, detail).await
                        {
                            tracing::warn!(error = %error, "waiting notice was not posted");
                        }
                    }
                    continue;
                }
                AdmissionStatus::Indeterminate => {
                    let detail = receipt
                        .detail
                        .as_deref()
                        .unwrap_or("Wakterm could not confirm the agent received it")
                        .to_string();
                    await_proof(&mut item, &detail);
                    "awaiting_proof"
                }
                // Asking again cannot change these answers.
                AdmissionStatus::Invalid | AdmissionStatus::Unsupported => {
                    self.settle_refused_inbox(&mut item, route, &binding, &receipt)
                        .await?
                }
                _ => "pending",
            }
            .into();
            let preference = (item.state == "delivered").then_some((route.id, item.channel));
            self.store
                .save_inbox(item, "admission_prepared", preference)
                .await
                .map_err(error_string)?;
        }
        Ok(attempted)
    }

    /// What becomes of a message Wakterm refused for good. An admission ID
    /// Wakterm already holds for different input belongs to an agent process
    /// that has since exited, as after a reboot: if the agent never recorded
    /// the message, a fresh one is offered it under a new ID while the
    /// message is still recent. Otherwise its sender is told it was not
    /// delivered.
    async fn settle_refused_inbox(
        &self,
        item: &mut InboxItem,
        route: &Route,
        binding: &AgentBinding,
        receipt: &crate::domain::AdmissionReceipt,
    ) -> Result<&'static str, String> {
        let detail = receipt
            .detail
            .clone()
            .unwrap_or_else(|| format!("{:?}", receipt.status));
        if detail.contains("already used for different input") {
            if self
                .store
                .input_recorded_since(
                    binding.agent_id.clone(),
                    DeliveryProof::input_sha256(&item.body),
                    item.created_at_ms,
                )
                .await
                .map_err(error_string)?
            {
                return Ok("delivered");
            }
            if now_ms() - item.created_at_ms < INBOX_REDELIVERY_MS
                && item.admission_round < MAX_ADMISSION_ROUNDS
            {
                item.admission_round += 1;
                item.receipt = None;
                tracing::info!(message = %item.id, round = item.admission_round, "offering a message again under a new admission ID");
                return Ok("pending");
            }
        }
        let body = format!(
            "[undelivered] {} did not receive your message: {detail}. Send it again if it still matters.",
            route.title
        );
        if let Err(error) = self
            .notify_sender(item, route, "undelivered", body, Vec::new())
            .await
        {
            tracing::warn!(error = %error, "undelivered notice was not posted");
        }
        Ok("failed")
    }

    /// Settles inbound messages whose delivery Wakterm did not confirm. One is
    /// delivered once Wakterm records input with its hash, and its sender is
    /// told it may not have arrived if that proof has not come by the deadline.
    async fn settle_awaiting_inbox(&self, now_ms: i64) -> Result<(), String> {
        let awaiting = self.store.awaiting_inbox().await.map_err(error_string)?;
        if awaiting.is_empty() {
            return Ok(());
        }
        let routes = self.store.list_routes().await.map_err(error_string)?;
        for mut item in awaiting {
            let Some(proof) = item.proof.clone() else {
                continue;
            };
            let route = routes
                .iter()
                .find(|route| route_matches_inbox(route, &item));
            let preference = if self
                .store
                .input_recorded(proof.clone())
                .await
                .map_err(error_string)?
            {
                item.state = "delivered".into();
                route.map(|route| (route.id, item.channel))
            } else if self
                .store
                .proof_overdue(&proof, now_ms)
                .await
                .map_err(error_string)?
            {
                if let Some(route) = route {
                    self.notify_unconfirmed(&item, route, &proof.detail).await?;
                }
                item.state = "indeterminate".into();
                None
            } else {
                continue;
            };
            self.store
                .save_inbox(item, "awaiting_proof", preference)
                .await
                .map_err(error_string)?;
        }
        Ok(())
    }

    async fn event_cursor(&self) -> Result<u64, String> {
        self.store
            .get_metadata("wakterm_event_cursor".into())
            .await
            .map_err(error_string)?
            .map(|value| value.parse::<u64>())
            .transpose()
            .map_err(|_| "stored Wakterm event cursor is invalid".to_string())
            .map(Option::unwrap_or_default)
    }

    /// Shows a typing indicator in the Telegram topic of every route whose
    /// agent is working and whose output goes to Telegram. Telegram clears the
    /// indicator after about five seconds, so this runs every few seconds.
    pub async fn typing_once(&self) -> Result<usize, String> {
        if self.channels.telegram.is_none() {
            return Ok(0);
        }
        let live = self.live_routes().await.map_err(error_string)?;
        let routes = self.store.list_routes().await.map_err(error_string)?;
        let preferences: HashMap<String, String> = self
            .store
            .get_metadata("route_output_preferences_v1".into())
            .await
            .map_err(error_string)?
            .and_then(|value| serde_json::from_str(&value).ok())
            .unwrap_or_default();
        let mut shown = 0;
        for route in &routes {
            let preference = preferences.get(&route.id.to_string()).map(String::as_str);
            let Some(destination) = telegram_output_destination(route, preference) else {
                continue;
            };
            let Ok(live_route) = live.route(&route.title) else {
                continue;
            };
            let Some(agent) = live_route
                .agents
                .iter()
                .find(|agent| live.is_working(agent))
            else {
                continue;
            };
            match self
                .channels
                .telegram_typing(&agent.harness, &destination)
                .await
            {
                Ok(()) => shown += 1,
                Err(error) => {
                    tracing::debug!(route = %route.title, error = %error, "typing indicator failed")
                }
            }
        }
        Ok(shown)
    }

    /// Whether an inbound message and the route's last turn-starting channel
    /// message sit on opposite sides of the direct-message boundary.
    async fn crosses_direct_boundary(
        &self,
        route: &Route,
        item: &InboxItem,
    ) -> Result<bool, String> {
        let preferences: BTreeMap<String, String> = match self
            .store
            .get_metadata("route_output_preferences_v1".into())
            .await
            .map_err(error_string)?
        {
            Some(json) => serde_json::from_str(&json).map_err(error_string)?,
            None => BTreeMap::new(),
        };
        let direct_turn = preferences
            .get(&route.id.to_string())
            .is_some_and(|preference| preference.starts_with("sig:direct:"));
        Ok(direct_turn != item.destination.starts_with(SIGNAL_DIRECT_PREFIX))
    }

    /// Tells the sender's chat that an inbound message may not have reached the
    /// agent. The text may still be sitting in the pane, so the notice asks the
    /// user to check there rather than resending.
    async fn notify_unconfirmed(
        &self,
        item: &InboxItem,
        route: &Route,
        detail: &str,
    ) -> Result<(), String> {
        let body = format!(
            "[unconfirmed] {} may not have received your message: {detail}. \
             Check the pane before resending; the text may still be there.",
            route.title
        );
        self.notify_sender(item, route, "unconfirmed", body, Vec::new())
            .await
    }

    /// Tells the sender's chat, once, why an inbound message is still waiting
    /// for an agent whose pane cannot take input. When the agent is waiting on
    /// a question it asked here, the notice asks it again with its buttons,
    /// since the first asking may have scrolled out of view.
    async fn notify_waiting(
        &self,
        item: &InboxItem,
        route: &Route,
        binding: &AgentBinding,
        detail: &str,
    ) -> Result<(), String> {
        let open = self
            .store
            .open_approval(binding.agent_id.clone(), binding.incarnation_id.clone())
            .await
            .map_err(error_string)?;
        let (body, actions) = match open {
            Some(stored) => {
                let state = self.form_state(&stored.request.request_id).await?;
                let (question, actions) = crate::store::approval_message(&stored.request, &state);
                (
                    format!(
                        "[waiting] {} is waiting for your answer to this, and your message goes in after it:\n\n{question}",
                        route.title
                    ),
                    actions,
                )
            }
            None => (
                format!(
                    "[waiting] {} cannot take your message yet: {detail}. \
                     Panetone delivers it when the pane can take input; do not resend.",
                    route.title
                ),
                Vec::new(),
            ),
        };
        self.notify_sender(item, route, "waiting", body, actions)
            .await
    }

    /// Posts one notice of a kind about an inbound message to its own chat.
    async fn notify_sender(
        &self,
        item: &InboxItem,
        route: &Route,
        kind: &str,
        body: String,
        actions: Vec<OutboxAction>,
    ) -> Result<(), String> {
        let namespace = Uuid::new_v5(
            &Uuid::NAMESPACE_URL,
            format!("https://panetone.dev/inbox/{kind}/v1").as_bytes(),
        );
        let id = EffectId::new(Uuid::new_v5(&namespace, item.id.to_string().as_bytes()));
        // A notice about one message is posted once, even when its reason
        // changes on a later attempt.
        // A long notice is posted in parts, the first under a derived ID.
        for posted in [id, EffectId::chunk(id, 0)] {
            if self
                .store
                .outbox_exists(posted)
                .await
                .map_err(error_string)?
            {
                return Ok(());
            }
        }
        // A notice about Panetone's own delivery is for the owner, so a
        // message from a shared group is answered in a private channel.
        let (kind, destination) = if route.is_shared(item.channel, &item.destination) {
            match crate::service::offline::private_destination(route) {
                Some(private) => private,
                None => return Ok(()),
            }
        } else {
            (item.channel, item.destination.clone())
        };
        // Buttons work only in the route's own Telegram topic, where the
        // primary bot receives their taps.
        let in_topic = kind == ChannelKind::Telegram
            && route.channels.iter().any(|binding| {
                matches!(binding, ChannelBinding::Telegram { topic_id } if topic_id.to_string() == destination)
            });
        let notice = OutboxItem {
            id,
            route_id: Some(route.id),
            sender_harness: None,
            source_agent: None,
            kind,
            destination,
            body,
            attachments: Vec::new(),
            actions: if in_topic { actions } else { Vec::new() },
            state: OutboxState::Pending,
            attempts: 0,
            last_error: None,
            external_receipt: None,
            uncertain_attempts: 0,
            part: None,
            owner: None,
            turn_end: None,
        };
        for chunk in crate::domain::chunk_outbox(notice) {
            self.store
                .enqueue_outbox(None, chunk, now_ms())
                .await
                .map_err(error_string)?;
        }
        Ok(())
    }

    /// Posts a notice in a route's channel when one of its agents becomes
    /// unusable for Panetone, and again when that problem clears.
    pub async fn route_health_once(&self) -> Result<usize, String> {
        let problems = self.wakterm.agent_problems().await.map_err(error_string)?;
        let routes = self.store.list_routes().await.map_err(error_string)?;
        let current = problems
            .into_iter()
            .filter_map(|problem| {
                let route = routes
                    .iter()
                    .find(|route| route.title.eq_ignore_ascii_case(&problem.title))?;
                Some((
                    problem.key(),
                    ReportedProblem {
                        route_id: route.id,
                        route_title: route.title.clone(),
                        description: problem.description(),
                    },
                ))
            })
            .collect::<BTreeMap<_, _>>();
        let confirmed = {
            let mut candidates = self.health_candidates.lock().await;
            let confirmed = current
                .iter()
                .filter(|(key, _)| candidates.contains(*key))
                .map(|(key, problem)| (key.clone(), problem.clone()))
                .collect::<BTreeMap<_, _>>();
            *candidates = current.keys().cloned().collect();
            confirmed
        };
        let mut reported = self.reported_problems().await?;
        let mut posted = 0;
        for (key, problem) in &confirmed {
            if !reported.contains_key(key) {
                self.post_route_health(key, problem, "Agent problem", now_ms())
                    .await?;
                reported.insert(key.clone(), problem.clone());
                posted += 1;
            }
        }
        let cleared = reported
            .keys()
            .filter(|key| !current.contains_key(*key))
            .cloned()
            .collect::<Vec<_>>();
        for key in cleared {
            if let Some(problem) = reported.remove(&key) {
                self.post_route_health(&key, &problem, "Resolved", now_ms())
                    .await?;
                posted += 1;
            }
        }
        self.store
            .set_metadata(
                ROUTE_HEALTH_KEY.into(),
                serde_json::to_string(&reported).map_err(error_string)?,
            )
            .await
            .map_err(error_string)?;
        Ok(posted)
    }

    async fn reported_problems(&self) -> Result<BTreeMap<String, ReportedProblem>, String> {
        match self
            .store
            .get_metadata(ROUTE_HEALTH_KEY.into())
            .await
            .map_err(error_string)?
        {
            Some(json) => serde_json::from_str(&json).map_err(error_string),
            None => Ok(BTreeMap::new()),
        }
    }

    async fn post_route_health(
        &self,
        key: &str,
        problem: &ReportedProblem,
        label: &str,
        now_ms: i64,
    ) -> Result<(), String> {
        let Some(route) = self
            .store
            .get_route(problem.route_id)
            .await
            .map_err(error_string)?
        else {
            return Ok(());
        };
        let Ok((kind, destination)) = channel_destination(&route) else {
            return Ok(());
        };
        let namespace = Uuid::new_v5(
            &Uuid::NAMESPACE_URL,
            b"https://panetone.dev/route-health/v1",
        );
        let notice = OutboxItem {
            id: EffectId::new(Uuid::new_v5(
                &namespace,
                format!("{key}\0{label}\0{now_ms}").as_bytes(),
            )),
            route_id: Some(route.id),
            sender_harness: None,
            source_agent: None,
            kind,
            destination,
            body: format!("[{label}] {}", problem.description),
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
        self.store
            .enqueue_outbox(None, notice, now_ms)
            .await
            .map(|_| ())
            .map_err(error_string)
    }

    async fn handle_send(&self, request: ControlRequest, params: SendParams) -> ControlResponse {
        let id = request.id;
        if params.timeout_ms != 0 {
            return error_response(
                id,
                "invalid_params",
                "asynchronous final callbacks do not expire; params.timeout_ms must be zero",
                None,
            );
        }
        if params
            .source
            .as_ref()
            .is_some_and(|source| source.is_empty())
            || params.target.is_empty()
            || params.message.is_empty()
            || (params.source.is_none()
                && params.source_pane_id.is_none()
                && params.source_agent.is_none()
                && params.sender.is_none())
        {
            return error_response(
                id,
                "invalid_request",
                "send requires non-empty to and message fields plus from, a Wakterm source pane, a source agent, or an external sender",
                None,
            );
        }
        if let Some(sender) = &params.sender {
            let combined = params.source.is_some()
                || params.source_pane_id.is_some()
                || params.source_agent.is_some();
            if sender.trim().is_empty() || combined {
                return error_response(
                    id,
                    "invalid_request",
                    "an external sender needs a non-empty name and no Wakterm source or from route",
                    None,
                );
            }
            if params.return_final || params.reply {
                return error_response(
                    id,
                    "invalid_params",
                    "an external sender cannot receive a reply; send one-way",
                    None,
                );
            }
        }
        if params.source_pane_id.is_some() && params.source_agent.is_some() {
            return error_response(
                id,
                "invalid_request",
                "send accepts a Wakterm source pane or a source agent, not both",
                None,
            );
        }
        let routes = match self.store.list_routes().await {
            Ok(routes) => routes,
            Err(error) => return internal(id, error),
        };
        let live = match self.live_routes().await {
            Ok(live) => live,
            Err(error) => {
                return error_response(id, "route_resolution_failed", error.to_string(), None);
            }
        };
        // `to` names a route or one live agent by its Wakterm name. A route
        // title must not leave the choice between several agents to a guess.
        let (target, named_target) = match exact_route(&routes, &params.target) {
            Ok(route) => {
                if let Ok(live_route) = live.route(&route.title)
                    && live_route.agents.len() > 1
                {
                    let names = live_route
                        .agents
                        .iter()
                        .map(|agent| live.agent_name(agent).unwrap_or(&agent.agent_id))
                        .collect::<Vec<_>>();
                    return error_response(
                        id,
                        "target_route_has_several_agents",
                        format!(
                            "target route {} has {} agents; send to one by name: {}",
                            route.title,
                            names.len(),
                            names.join(", ")
                        ),
                        Some(json!({"agents": names})),
                    );
                }
                (route, None)
            }
            Err("not_found") => {
                let Some((live_route, binding)) = live.agent_named(&params.target) else {
                    return route_error(id, "target", "not_found");
                };
                match exact_route(&routes, &live_route.title) {
                    Ok(route) => (route, Some(binding)),
                    Err(response) => return route_error(id, "target", response),
                }
            }
            Err(response) => return route_error(id, "target", response),
        };
        let last_agents = self.last_agents.read().await;
        let source_agent = match (params.source_pane_id, &params.source_agent) {
            (Some(pane_id), _) => live.source_in_pane(pane_id),
            (None, Some(agent)) => live.source_agent(&agent.agent_id, &agent.incarnation_id),
            (None, None) => None,
        };
        if source_agent.is_none() && params.source.is_none() {
            if let Some(pane_id) = params.source_pane_id {
                return error_response(
                    id,
                    "source_pane_unavailable",
                    format!("source pane {pane_id} has no live Wakterm agent"),
                    Some(json!({"pane_id": pane_id})),
                );
            }
            if let Some(agent) = &params.source_agent {
                return error_response(
                    id,
                    "source_agent_unavailable",
                    format!(
                        "source agent {} incarnation {} is not live in a Wakterm route",
                        agent.agent_id, agent.incarnation_id
                    ),
                    Some(json!({
                        "agent_id": agent.agent_id,
                        "incarnation_id": agent.incarnation_id,
                    })),
                );
            }
        }
        let (source, source_binding) = match (source_agent, &params.sender) {
            // A sender outside Wakterm has no route or agent. It is recorded
            // on the target's route, where the audit is posted, under a fixed
            // external identity; one-way sends never call back to it.
            (_, Some(sender)) => (
                target,
                AgentBinding {
                    agent_id: format!("external:{}", sender.trim()),
                    incarnation_id: "external".into(),
                    harness: "external".into(),
                    pane_id: None,
                },
            ),
            (Some((pane_route, binding)), None) => {
                let source_title = params.source.as_deref().unwrap_or(&pane_route.title);
                let source = match exact_route(&routes, source_title) {
                    Ok(route) => route,
                    Err(response) => return route_error(id, "source", response),
                };
                (source, binding)
            }
            (None, None) => {
                let source_title = params
                    .source
                    .as_deref()
                    .expect("a source route is required without a live source agent");
                let source = match exact_route(&routes, source_title) {
                    Ok(route) => route,
                    Err(response) => return route_error(id, "source", response),
                };
                let binding = match resolve_live(&live, source, last_agents.get(&source.id)) {
                    Ok(Some(binding)) => binding,
                    Ok(None) => return route_unavailable(id, "source", source),
                    Err(error) => {
                        return error_response(id, "route_resolution_failed", error, None);
                    }
                };
                (source, binding)
            }
        };
        let target_binding = match named_target {
            Some(binding) => binding,
            None => match resolve_live(&live, target, last_agents.get(&target.id)) {
                Ok(Some(binding)) => binding,
                Ok(None) => return route_unavailable(id, "target", target),
                Err(error) => return error_response(id, "route_resolution_failed", error, None),
            },
        };
        drop(last_agents);
        let command_source = params
            .sender
            .as_deref()
            .map(str::trim)
            .map_or_else(|| source.title.clone(), str::to_owned);
        let source = source.with_agent(source_binding);
        let target = target.with_agent(target_binding);
        match self
            .workflows
            .submit(
                params.into_command(id, command_source),
                &source,
                &target,
                now_ms(),
            )
            .await
        {
            Ok(ack) => success_response(id, serde_json::to_value(ack).expect("ack serializes")),
            Err(ServiceError::IdempotencyConflict) => error_response(
                id,
                "idempotency_conflict",
                "the request ID was already used with different content",
                None,
            ),
            Err(ServiceError::Expired(state)) => error_response(
                id,
                "request_expired",
                "the request payload expired but its idempotency key remains reserved",
                Some(json!({"state": state})),
            ),
            Err(error) => error_response(
                id,
                "delivery_failed",
                error.to_string(),
                Some(json!({"durable": true})),
            ),
        }
    }

    /// The control methods behind `panetone chat`: open a room, post to it,
    /// wait for new messages, and change its settings.
    async fn handle_room(
        &self,
        method: &str,
        params: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let title = params
            .get("title")
            .and_then(serde_json::Value::as_str)
            .ok_or("a room request needs a title")?;
        let member_titles = match params.get("members") {
            None => None,
            Some(value) => Some(
                value
                    .as_array()
                    .ok_or("members must be a list of route titles")?
                    .iter()
                    .map(|title| title.as_str().ok_or("members must be route titles"))
                    .collect::<Result<Vec<_>, _>>()?,
            ),
        };
        let _change = match (method, &member_titles) {
            ("room.open", Some(_)) => Some(self.route_changes.lock().await),
            _ => None,
        };
        let mut routes = self.store.list_routes().await.map_err(error_string)?;
        let route = match exact_route(&routes, title) {
            Ok(route) => route.clone(),
            // A room of member routes needs no tab of its own; it gets a
            // Telegram topic where the room is shown and people can join in.
            Err("not_found")
                if method == "room.open"
                    && member_titles
                        .as_ref()
                        .is_some_and(|titles| !titles.is_empty()) =>
            {
                if !valid_route_title(title) {
                    return Err(format!("{title:?} is not a valid route title"));
                }
                let topic_id = self
                    .channels
                    .create_telegram_topic(title)
                    .await
                    .map_err(error_string)?;
                let route = telegram_route(title.to_owned(), topic_id);
                self.store
                    .save_route(route.clone(), now_ms())
                    .await
                    .map_err(error_string)?;
                routes.push(route.clone());
                route
            }
            Err(_) => return Err(format!("no route is titled {title:?}")),
        };
        let live = self.live_routes().await.map_err(error_string)?;
        let names = self.room_names(&live).await?;
        let rooms = self.store.rooms().await.map_err(error_string)?;
        let mut settings = rooms.get(&route.id.to_string()).cloned();
        match method {
            "room.open" => {
                let mut opened = settings.clone().unwrap_or_default();
                if let Some(titles) = &member_titles {
                    (opened.members, opened.agents) =
                        room_members(&routes, &rooms, &live, &route, titles)?;
                }
                if settings.as_ref() != Some(&opened) {
                    settings = Some(opened);
                    self.store
                        .set_room(route.id, settings.clone())
                        .await
                        .map_err(error_string)?;
                }
            }
            "room.say" => {
                let speaker = params
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .filter(|name| !name.trim().is_empty())
                    .unwrap_or("Someone");
                let text = params
                    .get("text")
                    .and_then(serde_json::Value::as_str)
                    .filter(|text| !text.trim().is_empty())
                    .ok_or("room.say needs text")?;
                if settings.is_none() {
                    return Err(format!("{title} is not a room; open it first"));
                }
                self.post_to_room(
                    &live,
                    &routes,
                    &route,
                    settings.as_ref(),
                    speaker.to_owned(),
                    text.to_owned(),
                )
                .await?;
                // The route's private chat mirrors the room.
                if let Some((kind, destination)) =
                    crate::service::offline::private_destination(&route)
                {
                    let namespace = Uuid::new_v5(
                        &Uuid::NAMESPACE_URL,
                        b"https://panetone.dev/rooms/mirror/v1",
                    );
                    self.store
                        .enqueue_outbox(
                            None,
                            OutboxItem {
                                id: EffectId::new(Uuid::new_v5(
                                    &namespace,
                                    format!("{}\0{}\0{}", route.id, now_ms(), text).as_bytes(),
                                )),
                                route_id: Some(route.id),
                                sender_harness: None,
                                source_agent: None,
                                kind,
                                destination,
                                body: format!("{speaker}: {text}"),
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
                            },
                            now_ms(),
                        )
                        .await
                        .map_err(error_string)?;
                }
            }
            "room.set" => {
                if params.get("off").and_then(serde_json::Value::as_bool) == Some(true) {
                    settings = None;
                } else if let Some(paused) =
                    params.get("paused").and_then(serde_json::Value::as_bool)
                {
                    settings = Some(RoomSettings {
                        paused,
                        ..settings.unwrap_or_default()
                    });
                }
                self.store
                    .set_room(route.id, settings.clone())
                    .await
                    .map_err(error_string)?;
            }
            _ => {}
        }
        let after = params
            .get("after")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(-1);
        let wait_ms = params
            .get("wait_ms")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0)
            .min(25_000);
        let deadline = now_ms() + wait_ms as i64;
        let messages = loop {
            let messages = self
                .store
                .room_messages(route.id, after, 50)
                .await
                .map_err(error_string)?;
            if !messages.is_empty() || method != "room.poll" || now_ms() >= deadline {
                break messages;
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        };
        let members = room_agents(&live, &routes, &route, settings.as_ref())
            .iter()
            .map(|agent| {
                json!({
                    "name": names.get(&agent.agent_id).cloned().unwrap_or_else(|| agent.agent_id.clone()),
                    "harness": agent.harness,
                    "working": live.is_working(agent),
                })
            })
            .collect::<Vec<_>>();
        let messages = messages
            .into_iter()
            .map(|message| {
                let name = if message.kind == "agent" {
                    names
                        .get(&message.speaker)
                        .cloned()
                        .unwrap_or(message.speaker)
                } else {
                    message.speaker
                };
                json!({
                    "id": message.id,
                    "kind": message.kind,
                    "name": name,
                    "harness": message.harness,
                    "text": message.text,
                    "at_ms": message.created_at_ms,
                })
            })
            .collect::<Vec<_>>();
        Ok(json!({
            "room": route.title,
            "open": settings.is_some(),
            "paused": settings.as_ref().is_some_and(|settings| settings.paused),
            "members": members,
            "messages": messages,
        }))
    }

    async fn handle_reply_cancel(&self, id: Uuid, request_id: Uuid) -> ControlResponse {
        match self
            .store
            .cancel_reply_debt(WorkflowId::new(request_id), now_ms())
            .await
        {
            Ok(Some(previous)) => success_response(
                id,
                json!({
                    "request_id": request_id,
                    "cancelled": previous == "open",
                    "previous_state": previous,
                }),
            ),
            Ok(None) => error_response(
                id,
                "reply_not_found",
                "no request with that ID asked for a reply",
                None,
            ),
            Err(error) => internal(id, error),
        }
    }

    /// One send's whole message, by its request ID or the start of it.
    async fn handle_request_show(&self, id: Uuid, prefix: &str) -> ControlResponse {
        let prefix = prefix.to_ascii_lowercase();
        if prefix.len() < 8
            || !prefix
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
        {
            return error_response(
                id,
                "invalid_params",
                "request.show requires a request ID or at least its first eight characters",
                None,
            );
        }
        let found = match self.store.workflows_by_prefix(prefix).await {
            Ok(found) => found,
            Err(error) => return internal(id, error),
        };
        match found.as_slice() {
            [record] => success_response(
                id,
                json!({
                    "request_id": record.command.id,
                    "from": record.command.source,
                    "to": record.command.target,
                    "state": record.workflow.state,
                    "created_at_ms": record.created_at_ms,
                    "message": record.command.message,
                }),
            ),
            [] => error_response(id, "request_not_found", "no request has that ID", None),
            _ => error_response(
                id,
                "request_ambiguous",
                "several requests start with that ID; give more of it",
                None,
            ),
        }
    }

    async fn status_response(&self, id: Uuid) -> ControlResponse {
        let now = now_ms();
        let replies_owed = match self.store.open_reply_debts().await {
            Ok(debts) => debts
                .into_iter()
                .map(|debt| {
                    json!({
                        "request_id": debt.request_id,
                        "from": debt.source,
                        "to": debt.target,
                        "age_ms": now - debt.created_at_ms,
                        "request": debt.summary,
                    })
                })
                .collect::<Vec<_>>(),
            Err(error) => return internal(id, error),
        };
        let queued = match self.store.awaiting_target().await {
            Ok(workflows) => workflows
                .into_iter()
                .map(|record| {
                    json!({
                        "request_id": record.command.id,
                        "from": record.command.source,
                        "to": record.command.target,
                        "age_ms": now - record.created_at_ms,
                        "reply": record.command.reply,
                        "request": crate::service::offline::request_summary(&record.command.message),
                    })
                })
                .collect::<Vec<_>>(),
            Err(error) => return internal(id, error),
        };
        let degraded_routes = match self.reported_problems().await {
            Ok(reported) => reported
                .into_values()
                .map(
                    |problem| json!({"route": problem.route_title, "problem": problem.description}),
                )
                .collect::<Vec<_>>(),
            Err(error) => return internal(id, error),
        };
        match self.store.status().await {
            Ok(status) => success_response(
                id,
                json!({
                    "version": env!("CARGO_PKG_VERSION"),
                    "mode": "production",
                    "uptime_ms": self.started_at.elapsed().as_millis() as u64,
                    "store": status,
                    "wakterm": {
                        "capabilities": self.capabilities,
                        "general_event_consumer": self.capabilities.iter().any(|value| value == "event_stream.v1"),
                        "socket": self.wakterm.socket(),
                    },
                    "channels": {
                        "telegram": self.channels.telegram.is_some() || !self.channels.telegram_by_harness.is_empty(),
                        "signal": self.channels.signal.is_some(),
                    },
                    "control": {"path": self.control_socket},
                    "tasks": self.health.snapshot(),
                    "degraded_routes": degraded_routes,
                    "replies_owed": replies_owed,
                    "queued": queued,
                }),
            ),
            Err(error) => internal(id, error),
        }
    }

    async fn handle_route_inspect(&self, id: Uuid, params: RouteInspectParams) -> ControlResponse {
        let routes = match self.store.list_routes().await {
            Ok(routes) => routes,
            Err(error) => return internal(id, error),
        };
        let route = match exact_route(&routes, &params.title) {
            Ok(route) => route,
            Err(detail) => return route_error(id, "", detail),
        };
        self.route_response(id, route, false, false, None).await
    }

    async fn handle_route_list(&self, id: Uuid) -> ControlResponse {
        let routes = match self.store.list_routes().await {
            Ok(routes) => routes,
            Err(error) => return internal(id, error),
        };
        let live = match self.live_routes().await {
            Ok(live) => live,
            Err(error) => {
                return error_response(id, "route_resolution_failed", error.to_string(), None);
            }
        };
        let mut listed = Vec::with_capacity(routes.len());
        for route in routes {
            match live.route(&route.title) {
                Ok(live_route) => listed.push(json!({
                    "title": route.title,
                    "available": true,
                    "agents": live_route.agents.iter().map(|agent| {
                        let mut entry = json!(agent);
                        entry["name"] = json!(live.agent_name(agent));
                        entry
                    }).collect::<Vec<_>>(),
                })),
                Err(WaktermCliError::RouteNotFound(_) | WaktermCliError::RouteUnavailable(_)) => {
                    listed.push(json!({
                        "title": route.title,
                        "available": false,
                        "agents": [],
                    }));
                }
                Err(error) => {
                    return error_response(id, "route_resolution_failed", error.to_string(), None);
                }
            }
        }
        listed.sort_by_cached_key(|entry| {
            entry["title"]
                .as_str()
                .unwrap_or_default()
                .to_ascii_lowercase()
        });
        success_response(id, json!({"routes": listed}))
    }

    /// A page of the posts Panetone made to channels only the owner reads, in
    /// the order they were queued, for a reader such as a phone app that
    /// shows what Telegram shows. Posts to groups other people read are
    /// passed over, and `next` moves past them too.
    async fn handle_feed(&self, id: Uuid, params: FeedParams) -> ControlResponse {
        let limit = params.limit.unwrap_or(100).clamp(1, 500);
        let (posts, latest) = match self
            .store
            .outbox_feed(params.after.unwrap_or(i64::MAX), limit)
            .await
        {
            Ok(page) => page,
            Err(error) => return internal(id, error),
        };
        let Some(after) = params.after else {
            return success_response(id, json!({"items": [], "next": latest}));
        };
        let routes = match self.store.list_routes().await {
            Ok(routes) => routes,
            Err(error) => return internal(id, error),
        };
        let mut next = after;
        let mut items = Vec::new();
        for crate::store::FeedPost {
            position,
            mut post,
            mut queued_at_ms,
            request_id,
        } in posts
        {
            next = position;
            // A message split to fit a channel's limits is listed once,
            // whole, at its last part, when its earlier parts all exist.
            if let Some(part) = post.part {
                if part.index + 1 != part.count {
                    continue;
                }
                let mut pieces = Vec::with_capacity(part.count);
                for index in 0..part.index {
                    match self
                        .store
                        .get_outbox(EffectId::chunk(part.message, index))
                        .await
                    {
                        Ok(Some(found)) => pieces.push(found),
                        Ok(None) => break,
                        Err(error) => return internal(id, error),
                    }
                }
                if pieces.len() == part.index {
                    pieces.push((post, queued_at_ms));
                    let mut pieces = pieces.into_iter();
                    let (mut whole, first_queued_at_ms) =
                        pieces.next().expect("a split message has parts");
                    for (piece, _) in pieces {
                        whole.body.push_str(&piece.body);
                        whole.attachments.extend(piece.attachments);
                        whole.actions.extend(piece.actions);
                    }
                    whole.id = part.message;
                    post = whole;
                    queued_at_ms = first_queued_at_ms;
                }
            }
            if routes
                .iter()
                .any(|route| route.is_shared(post.kind, &post.destination))
            {
                continue;
            }
            let route = post
                .route_id
                .and_then(|route_id| routes.iter().find(|route| route.id == route_id))
                .or_else(|| {
                    routes.iter().find(|route| {
                        route
                            .channels
                            .iter()
                            .any(|binding| binding.serves(post.kind, &post.destination))
                    })
                });
            let attachments = match self.feed_attachments(&post) {
                Ok(attachments) => attachments,
                Err(error) => return internal(id, error),
            };
            // A post about a send's delivery carries its request in the
            // outbox row as well as in its header, so an agent's text that
            // looks like one is still the agent's.
            let status = crate::service::offline::request_status(&post.body)
                .filter(|(_, id)| request_id.as_deref() == Some(id.to_string().as_str()));
            let kind = if post.turn_end.is_some() {
                "turn_end"
            } else if post.owner.is_some() {
                "owner"
            } else if status.is_some() {
                "request"
            } else if post.source_agent.is_none() {
                "notice"
            } else if !post.actions.is_empty() {
                "question"
            } else {
                "agent"
            };
            items.push(json!({
                "seq": position,
                "kind": kind,
                "request_id": post
                    .owner
                    .as_ref()
                    .map(|owner| owner.request.as_uuid())
                    .or(status.map(|(_, id)| id)),
                "via": post.owner.as_ref().map(|owner| owner.via.clone()),
                "final_id": post.turn_end.as_ref().and_then(|end| end.final_post),
                "state": status.map(|(state, _)| state),
                "id": post.id,
                "route": route.map(|route| route.title.clone()),
                "channel": post.kind,
                "from": post.source_agent.as_ref().map(|agent| json!({
                    "agent_id": agent.agent_id,
                    "harness": agent.harness,
                })),
                "text": post.body,
                "attachments": attachments,
                "actions": post.actions,
                "time_ms": queued_at_ms,
            }));
        }
        success_response(id, json!({"items": items, "next": next}))
    }

    /// Writes a post's attachments under the feed directory, one folder per
    /// file content, and lists them with their paths.
    fn feed_attachments(&self, post: &OutboxItem) -> Result<Vec<serde_json::Value>, String> {
        post.attachments
            .iter()
            .map(|attachment| {
                let path = match &self.feed_directory {
                    Some(directory) => {
                        let name = Path::new(&attachment.file_name)
                            .file_name()
                            .map(|name| name.to_string_lossy().into_owned())
                            .unwrap_or_else(|| "attachment".into());
                        let path = directory.join(&attachment.sha256).join(name);
                        if !path.exists() {
                            let bytes = attachment.bytes().map_err(error_string)?;
                            std::fs::create_dir_all(
                                path.parent().expect("an attachment path has a folder"),
                            )
                            .map_err(error_string)?;
                            std::fs::write(&path, bytes).map_err(error_string)?;
                        }
                        Some(path)
                    }
                    None => None,
                };
                Ok(json!({
                    "path": path,
                    "name": attachment.file_name,
                    "media_type": attachment.media_type,
                    "size": attachment.size,
                }))
            })
            .collect()
    }

    /// Answers an agent's question or approval for the owner from a local
    /// client, as a tap on the action's Telegram button does, and posts a copy
    /// of the answer in the route's private channel.
    async fn handle_answer(&self, id: Uuid, params: AnswerParams) -> ControlResponse {
        let via = params.via.as_deref().map(str::trim).unwrap_or("local");
        if via.is_empty() || via.chars().count() > 64 || via.contains('\n') {
            return error_response(
                id,
                "invalid_params",
                "a client name must be one line of 1 to 64 characters",
                None,
            );
        }
        if let Some((request_id, action)) = form::parse_callback(&params.action) {
            return self
                .answer_form(id, &params, via, &request_id, action)
                .await;
        }
        let Some((request_id, choice_id)) = params
            .action
            .strip_prefix("wakap:")
            .and_then(|rest| rest.split_once(':'))
        else {
            return error_response(
                id,
                "unknown_action",
                "the action is not a question or approval choice",
                None,
            );
        };
        let routes = match self.store.list_routes().await {
            Ok(routes) => routes,
            Err(error) => return internal(id, error),
        };
        let route = match exact_route(&routes, &params.title) {
            Ok(route) => route,
            Err(detail) => return route_error(id, "", detail),
        };
        let stored = match self.store.get_approval(request_id.to_owned()).await {
            Ok(Some(stored)) if stored.route_id == route.id => stored,
            Ok(_) => {
                return error_response(
                    id,
                    "unknown_action",
                    format!("route {:?} has no question with this action", route.title),
                    None,
                );
            }
            Err(error) => return internal(id, error),
        };
        if !stored
            .request
            .choices
            .iter()
            .any(|choice| choice.id == choice_id)
        {
            return error_response(
                id,
                "unknown_action",
                "the question has no such choice",
                None,
            );
        }
        let answer = match self.answer_approval(&stored, choice_id).await {
            Ok(answer) => answer,
            Err(ApprovalTapError::Closed) => {
                return error_response(
                    id,
                    "question_closed",
                    "the question was already answered or closed, so nothing was sent",
                    None,
                );
            }
            Err(ApprovalTapError::Failed(detail)) => {
                tracing::warn!(route = %route.title, action = %params.action, via, error = %detail, "question answer was refused");
                return error_response(id, "answer_failed", detail, None);
            }
        };
        if let Some((kind, destination)) = route.private_destination() {
            let namespace = Uuid::new_v5(&Uuid::NAMESPACE_URL, b"https://panetone.dev/answer/v1");
            let copy_id = EffectId::new(Uuid::new_v5(&namespace, params.action.as_bytes()));
            let copy = OutboxItem {
                id: copy_id,
                route_id: Some(route.id),
                sender_harness: None,
                source_agent: None,
                kind,
                destination,
                body: format!("[via {via}] answered: {answer}"),
                attachments: Vec::new(),
                actions: Vec::new(),
                state: OutboxState::Pending,
                attempts: 0,
                last_error: None,
                external_receipt: None,
                uncertain_attempts: 0,
                part: None,
                owner: Some(crate::domain::OwnerPost {
                    request: copy_id,
                    via: via.to_owned(),
                }),
                turn_end: None,
            };
            if let Err(error) = self.store.enqueue_outbox(None, copy, now_ms()).await {
                tracing::warn!(error = %error, "the copy of an answer was not posted");
            }
        }
        success_response(id, json!({"answered": answer}))
    }

    /// Applies a question form action for the owner from a local client, as
    /// the Telegram tap would, shows the result on the form's Telegram
    /// message, and returns the form's new text and buttons; no buttons means
    /// the form is closed. Closing it posts a copy in the route's private
    /// channel.
    async fn answer_form(
        &self,
        id: Uuid,
        params: &AnswerParams,
        via: &str,
        request_id: &str,
        action: FormAction,
    ) -> ControlResponse {
        let routes = match self.store.list_routes().await {
            Ok(routes) => routes,
            Err(error) => return internal(id, error),
        };
        let route = match exact_route(&routes, &params.title) {
            Ok(route) => route,
            Err(detail) => return route_error(id, "", detail),
        };
        let post = match self.store.form_post(request_id.to_owned()).await {
            Ok(Some(post)) if post.route_id == Some(route.id) => post,
            Ok(_) => {
                return error_response(
                    id,
                    "unknown_action",
                    format!(
                        "route {:?} has no question form with this action",
                        route.title
                    ),
                    None,
                );
            }
            Err(error) => return internal(id, error),
        };
        if !post.actions.iter().any(|known| known.id == params.action)
            && !matches!(action, FormAction::Option { .. })
        {
            return error_response(id, "unknown_action", "the form has no such button", None);
        }
        let Some(message_id) = post
            .external_receipt
            .as_deref()
            .and_then(|receipt| receipt.parse::<i64>().ok())
        else {
            return error_response(
                id,
                "answer_failed",
                "the form's Telegram message is not known",
                None,
            );
        };
        let update = match self
            .apply_form_action(request_id, &post.destination, message_id, action)
            .await
        {
            Ok(update) => update,
            Err(detail) if detail.contains("already answered") => {
                return error_response(
                    id,
                    "question_closed",
                    "the form was already answered or closed, so nothing was sent",
                    None,
                );
            }
            Err(detail) => {
                tracing::warn!(route = %route.title, action = %params.action, via, error = %detail, "question form answer was refused");
                return error_response(id, "answer_failed", detail, None);
            }
        };
        if let Err(error) = self
            .channels
            .edit_telegram_message(update.message_id, &update.text, &update.actions)
            .await
        {
            tracing::warn!(message_id = update.message_id, error = %error, "question form edit failed");
        }
        let closed = update.actions.is_empty();
        if closed && let Some((kind, destination)) = route.private_destination() {
            let namespace = Uuid::new_v5(&Uuid::NAMESPACE_URL, b"https://panetone.dev/answer/v1");
            let copy_id = EffectId::new(Uuid::new_v5(&namespace, params.action.as_bytes()));
            let copy = OutboxItem {
                id: copy_id,
                route_id: Some(route.id),
                sender_harness: None,
                source_agent: None,
                kind,
                destination,
                body: format!("[via {via}] {}", update.toast),
                attachments: Vec::new(),
                actions: Vec::new(),
                state: OutboxState::Pending,
                attempts: 0,
                last_error: None,
                external_receipt: None,
                uncertain_attempts: 0,
                part: None,
                owner: Some(crate::domain::OwnerPost {
                    request: copy_id,
                    via: via.to_owned(),
                }),
                turn_end: None,
            };
            if let Err(error) = self.store.enqueue_outbox(None, copy, now_ms()).await {
                tracing::warn!(error = %error, "the copy of a form answer was not posted");
            }
        }
        success_response(
            id,
            json!({
                "answered": update.toast,
                "form": {
                    "text": update.text,
                    "actions": update.actions,
                    "closed": closed,
                },
            }),
        )
    }

    /// Delivers a message the owner sends from a local client, such as a voice
    /// app, as an inbound message in the route's private channel, so the
    /// agent sees the owner talking and it is queued, steered and answered
    /// like one the owner typed there. A copy is posted in that channel, so
    /// the chat there holds the whole conversation.
    async fn handle_say(&self, id: Uuid, params: SayParams) -> ControlResponse {
        let via = params.via.as_deref().map(str::trim).unwrap_or("local");
        if params.body.trim().is_empty()
            || via.is_empty()
            || via.chars().count() > 64
            || via.contains('\n')
        {
            return error_response(
                id,
                "invalid_params",
                "a message needs a non-empty body, and a client name must be one line of 1 to 64 characters",
                None,
            );
        }
        let routes = match self.store.list_routes().await {
            Ok(routes) => routes,
            Err(error) => return internal(id, error),
        };
        let route = match exact_route(&routes, &params.title) {
            Ok(route) => route,
            Err(detail) => return route_error(id, "", detail),
        };
        let Some((kind, destination)) = crate::service::offline::private_destination(route) else {
            return error_response(
                id,
                "route_unavailable",
                format!(
                    "route {:?} has no channel only its owner reads",
                    route.title
                ),
                None,
            );
        };
        let namespace = Uuid::new_v5(&Uuid::NAMESPACE_URL, b"https://panetone.dev/say/v1");
        let request = EffectId::new(Uuid::new_v5(
            &namespace,
            params.id.unwrap_or_else(Uuid::new_v4).as_bytes(),
        ));
        let body = crate::domain::strip_invisible(params.body.trim());
        let copy = OutboxItem {
            id: EffectId::named(WorkflowId::new(request.as_uuid()), "owner-copy"),
            route_id: Some(route.id),
            sender_harness: None,
            source_agent: None,
            kind,
            destination: destination.clone(),
            body: format!("[via {via}] {body}"),
            attachments: Vec::new(),
            actions: Vec::new(),
            state: OutboxState::Pending,
            attempts: 0,
            last_error: None,
            external_receipt: None,
            uncertain_attempts: 0,
            part: None,
            owner: Some(crate::domain::OwnerPost {
                request,
                via: via.to_owned(),
            }),
            turn_end: None,
        };
        let message = InboxItem {
            id: request,
            channel: kind,
            external_id: format!("say:{request}"),
            destination,
            sender_id: None,
            sender: None,
            reply_to_external_id: None,
            body,
            state: "pending".into(),
            created_at_ms: now_ms(),
            receipt: None,
            proof: None,
            transcribed: false,
            admission_round: 0,
        };
        // The copy is queued first, so a reader of the feed sees the owner's
        // message before any answer to it.
        for chunk in crate::domain::chunk_outbox(copy) {
            match self.store.outbox_exists(chunk.id).await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(error) => return internal(id, error),
            }
            if let Err(error) = self.store.enqueue_outbox(None, chunk, now_ms()).await {
                return internal(id, error);
            }
        }
        match self.store.accept_inbox(message).await {
            Ok(accepted) => success_response(
                id,
                json!({"request_id": request, "accepted": accepted, "already_sent": !accepted}),
            ),
            Err(error) => internal(id, error),
        }
    }

    /// Posts a local service's notice to a route's private channel through the
    /// outbox, so it reaches the owner without an agent turn and no caller
    /// handles channel credentials.
    async fn handle_notify(&self, id: Uuid, params: NotifyParams) -> ControlResponse {
        let from = params.from.as_deref().map(str::trim);
        if params.body.trim().is_empty()
            || from.is_some_and(|from| {
                from.is_empty() || from.chars().count() > 64 || from.contains('\n')
            })
        {
            return error_response(
                id,
                "invalid_params",
                "a notice needs a non-empty body, and a sender name must be one line of 1 to 64 characters",
                None,
            );
        }
        let routes = match self.store.list_routes().await {
            Ok(routes) => routes,
            Err(error) => return internal(id, error),
        };
        let route = match exact_route(&routes, &params.title) {
            Ok(route) => route,
            Err(detail) => return route_error(id, "", detail),
        };
        let Some((kind, destination)) = crate::service::offline::private_destination(route) else {
            return error_response(
                id,
                "route_unavailable",
                format!(
                    "route {:?} has no channel only its owner reads",
                    route.title
                ),
                None,
            );
        };
        let namespace = Uuid::new_v5(&Uuid::NAMESPACE_URL, b"https://panetone.dev/notify/v1");
        let notice_id = EffectId::new(Uuid::new_v5(
            &namespace,
            params.id.unwrap_or_else(Uuid::new_v4).as_bytes(),
        ));
        for posted in [notice_id, EffectId::chunk(notice_id, 0)] {
            match self.store.outbox_exists(posted).await {
                Ok(true) => {
                    return success_response(id, json!({"posted": false, "already_posted": true}));
                }
                Ok(false) => {}
                Err(error) => return internal(id, error),
            }
        }
        let body = crate::domain::strip_invisible(params.body.trim());
        let notice = OutboxItem {
            id: notice_id,
            route_id: Some(route.id),
            sender_harness: None,
            source_agent: None,
            kind,
            destination,
            body: match from {
                Some(from) => format!("[{from}] {body}"),
                None => body,
            },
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
        for chunk in crate::domain::chunk_outbox(notice) {
            if let Err(error) = self.store.enqueue_outbox(None, chunk, now_ms()).await {
                return internal(id, error);
            }
        }
        success_response(id, json!({"posted": true, "channel": kind}))
    }

    async fn handle_route_ensure(&self, id: Uuid, params: RouteEnsureParams) -> ControlResponse {
        if !valid_route_title(&params.title)
            || params
                .telegram_topic_id
                .is_some_and(|topic_id| topic_id <= 0)
            || params
                .signal_group_id
                .as_deref()
                .is_some_and(|group_id| group_id.trim().is_empty())
            || (params.signal_allow_members && params.signal_group_id.is_none())
            || ((params.signal_account.is_some() || params.signal_direct)
                && params.signal_group_id.is_none())
            || params
                .telegram_group_chat_id
                .is_some_and(|chat_id| chat_id >= 0)
            || (params.telegram_allow_members && params.telegram_group_chat_id.is_none())
        {
            return error_response(
                id,
                "invalid_params",
                "route title must be 1 to 128 characters without surrounding whitespace, a Telegram topic ID must be positive, a Telegram group chat ID must be negative, and member access or a Signal account requires a group",
                None,
            );
        }
        if let Some(account) = params.signal_account.as_deref()
            && self.channels.signal_client(Some(account)).is_none()
        {
            return error_response(
                id,
                "invalid_params",
                format!("the daemon is not configured with Signal account {account:?}"),
                None,
            );
        }
        let _change = self.route_changes.lock().await;
        let routes = match self.store.list_routes().await {
            Ok(routes) => routes,
            Err(error) => return internal(id, error),
        };
        if let Some(enabled) = params.transcribe {
            let Ok(route) = exact_route(&routes, &params.title) else {
                return error_response(
                    id,
                    "route_not_found",
                    "transcription can be set only for an existing route",
                    None,
                );
            };
            if let Err(detail) = self.set_transcription(route.id, enabled).await {
                return internal(id, detail);
            }
        }
        // A route an endchat profile serves needs no Wakterm agent, so the
        // profile can create it.
        let served_by_profile = params
            .endchat_profile
            .as_deref()
            .filter(|profile| *profile != "none");
        if let Some(profile) = params.endchat_profile.as_deref() {
            match exact_route(&routes, &params.title) {
                Ok(route) => {
                    if let Err(detail) = self.set_endchat_profile(route.id, profile).await {
                        return error_response(id, "invalid_params", detail, None);
                    }
                }
                Err(_) if served_by_profile.is_none() => {
                    return error_response(
                        id,
                        "route_not_found",
                        "only an existing route can be handed back to Wakterm",
                        None,
                    );
                }
                Err(_) => {
                    if let Err(detail) = endchat_profile_path(profile) {
                        return error_response(id, "invalid_params", detail, None);
                    }
                }
            }
        }
        let mut route = match exact_route(&routes, &params.title) {
            Ok(route) => route.clone(),
            Err("not_found") => {
                let live = match self.live_routes().await {
                    Ok(live) => live,
                    Err(error) => {
                        return error_response(
                            id,
                            "route_resolution_failed",
                            error.to_string(),
                            None,
                        );
                    }
                };
                match live.route(&params.title) {
                    Ok(_) => {}
                    Err(_) if served_by_profile.is_some() => {}
                    Err(
                        WaktermCliError::RouteNotFound(_) | WaktermCliError::RouteUnavailable(_),
                    ) => {
                        return error_response(
                            id,
                            "route_unavailable",
                            format!(
                                "route {:?} cannot be created without a live Wakterm agent",
                                params.title
                            ),
                            None,
                        );
                    }
                    Err(error) => {
                        return error_response(
                            id,
                            "route_resolution_failed",
                            error.to_string(),
                            None,
                        );
                    }
                }
                let topic_id = match params.telegram_topic_id {
                    Some(topic_id) => topic_id,
                    None => match self.channels.create_telegram_topic(&params.title).await {
                        Ok(topic_id) => topic_id,
                        Err(error) => {
                            return error_response(
                                id,
                                "route_binding_failed",
                                error.to_string(),
                                None,
                            );
                        }
                    },
                };
                let mut route = telegram_route(params.title, topic_id);
                ensure_signal_binding(
                    &mut route,
                    params.signal_group_id.as_deref(),
                    params.signal_allow_members,
                    params.signal_account.as_deref(),
                    params.signal_direct,
                )
                .expect("a new route has no conflicting Signal binding");
                ensure_telegram_group_binding(
                    &mut route,
                    params.telegram_group_chat_id,
                    params.telegram_allow_members,
                )
                .expect("a new route has no conflicting Telegram group");
                if let Err(error) = self.store.save_route(route.clone(), now_ms()).await {
                    return internal(id, error);
                }
                if let Some(profile) = served_by_profile {
                    if let Err(detail) = self.set_endchat_profile(route.id, profile).await {
                        return internal(id, detail);
                    }
                    return self.route_response(id, &route, true, true, None).await;
                }
                return self
                    .route_response(id, &route, true, true, Some(live))
                    .await;
            }
            Err(detail) => return route_error(id, "", detail),
        };

        let existing_topic = route.channels.iter().find_map(|binding| match binding {
            ChannelBinding::Telegram { topic_id } => Some(*topic_id),
            _ => None,
        });
        if let (Some(existing), Some(requested)) = (existing_topic, params.telegram_topic_id)
            && existing != requested
        {
            return error_response(
                id,
                "route_binding_conflict",
                format!(
                    "route {:?} is already bound to Telegram topic {existing}",
                    route.title
                ),
                Some(json!({"telegram_topic_id": existing})),
            );
        }
        let mut binding_created = false;
        if existing_topic.is_none() {
            let topic_id = match params.telegram_topic_id {
                Some(topic_id) => topic_id,
                None => match self.channels.create_telegram_topic(&route.title).await {
                    Ok(topic_id) => topic_id,
                    Err(error) => {
                        return error_response(id, "route_binding_failed", error.to_string(), None);
                    }
                },
            };
            route.channels.push(ChannelBinding::Telegram { topic_id });
            binding_created = true;
        }
        match ensure_signal_binding(
            &mut route,
            params.signal_group_id.as_deref(),
            params.signal_allow_members,
            params.signal_account.as_deref(),
            params.signal_direct,
        ) {
            Ok(changed) => binding_created |= changed,
            Err(existing) => {
                return error_response(
                    id,
                    "route_binding_conflict",
                    format!(
                        "route {:?} is already bound to a different Signal group",
                        route.title
                    ),
                    Some(json!({"signal_group_id": existing})),
                );
            }
        }
        match ensure_telegram_group_binding(
            &mut route,
            params.telegram_group_chat_id,
            params.telegram_allow_members,
        ) {
            Ok(changed) => binding_created |= changed,
            Err(existing) => {
                return error_response(
                    id,
                    "route_binding_conflict",
                    format!(
                        "route {:?} is already bound to a different Telegram group",
                        route.title
                    ),
                    Some(json!({"telegram_group_chat_id": existing})),
                );
            }
        }
        if binding_created && let Err(error) = self.store.save_route(route.clone(), now_ms()).await
        {
            return internal(id, error);
        }
        self.route_response(id, &route, false, binding_created, None)
            .await
    }

    async fn route_response(
        &self,
        id: Uuid,
        route: &Route,
        created: bool,
        binding_created: bool,
        live: Option<LiveRouteSnapshot>,
    ) -> ControlResponse {
        let live = match live {
            Some(live) => live,
            None => match self.live_routes().await {
                Ok(live) => live,
                Err(error) => {
                    return error_response(id, "route_resolution_failed", error.to_string(), None);
                }
            },
        };
        let live = match live.route(&route.title) {
            Ok(live) => json!({"status": "available", "agents": live.agents}),
            Err(WaktermCliError::RouteNotFound(_) | WaktermCliError::RouteUnavailable(_)) => {
                json!({"status": "unavailable", "agents": []})
            }
            Err(error) => {
                return error_response(id, "route_resolution_failed", error.to_string(), None);
            }
        };
        let event_cursor = match self.store.get_metadata("wakterm_event_cursor".into()).await {
            Ok(Some(value)) => match value.parse::<u64>() {
                Ok(value) => value,
                Err(_) => return internal(id, "stored Wakterm event cursor is invalid"),
            },
            Ok(None) => return internal(id, "Wakterm event cursor is unavailable"),
            Err(error) => return internal(id, error),
        };
        success_response(
            id,
            json!({
                "created": created,
                "binding_created": binding_created,
                "route": route,
                "live": live,
                "event_cursor": event_cursor,
            }),
        )
    }

    async fn handle_output_disposition(
        &self,
        id: Uuid,
        params: OutputDispositionParams,
    ) -> ControlResponse {
        if params.route.is_empty()
            || params.agent_id.is_empty()
            || params.incarnation_id.is_empty()
            || params.expected_text.is_empty()
        {
            return error_response(
                id,
                "invalid_params",
                "output disposition requires route, agent_id, incarnation_id, and expected_text",
                None,
            );
        }
        let routes = match self.store.list_routes().await {
            Ok(routes) => routes,
            Err(error) => return internal(id, error),
        };
        let route = match exact_route(&routes, &params.route) {
            Ok(route) => route,
            Err(detail) => return route_error(id, "", detail),
        };
        let snapshot = match self
            .store
            .output_disposition(
                params.agent_id,
                params.incarnation_id,
                params.after_sequence,
                params.expected_text,
            )
            .await
        {
            Ok(snapshot) => snapshot,
            Err(error) => return internal(id, error),
        };
        let Some(output) = snapshot.output else {
            return success_response(
                id,
                json!({
                    "disposition": "pending",
                    "event_cursor": snapshot.event_cursor,
                    "route": route,
                }),
            );
        };
        let disposition = if output.disposition == "projected" && output.route_id == Some(route.id)
        {
            "projected"
        } else if output.disposition == "unrouted" {
            "unrouted"
        } else if output.route_id.is_some() && output.route_id != Some(route.id) {
            "misrouted"
        } else {
            output.disposition.as_str()
        };
        let actual_route = output
            .route_id
            .and_then(|route_id| routes.iter().find(|candidate| candidate.id == route_id));
        success_response(
            id,
            json!({
                "disposition": disposition,
                "event_cursor": snapshot.event_cursor,
                "route": route,
                "actual_route": actual_route,
                "event": output.event,
            }),
        )
    }
}

impl ControlHandler for ProductionService {
    fn handle(
        &self,
        request: ControlRequest,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ControlResponse> + Send + '_>> {
        Box::pin(async move {
            if request.schema != CONTROL_SCHEMA {
                return error_response(
                    request.id,
                    "unsupported_schema",
                    "only panetone.control.v1 is supported",
                    None,
                );
            }
            match request.method.as_str() {
                "status" => self.status_response(request.id).await,
                "room.open" | "room.say" | "room.poll" | "room.set" => {
                    let method = request.method.clone();
                    match self.handle_room(&method, &request.params).await {
                        Ok(result) => success_response(request.id, result),
                        Err(detail) => error_response(request.id, "room_failed", detail, None),
                    }
                }
                "reply.cancel" => match request
                    .params
                    .get("request_id")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|value| Uuid::parse_str(value).ok())
                {
                    Some(request_id) => self.handle_reply_cancel(request.id, request_id).await,
                    None => error_response(
                        request.id,
                        "invalid_params",
                        "reply.cancel requires a request_id UUID",
                        None,
                    ),
                },
                "request.show" => {
                    let prefix = request.params.get("request_id").and_then(|id| id.as_str());
                    self.handle_request_show(request.id, prefix.unwrap_or_default())
                        .await
                }
                "send" => match serde_json::from_value::<SendParams>(request.params.clone()) {
                    Ok(params) => self.handle_send(request, params).await,
                    Err(error) => invalid(request.id, error),
                },
                "feed" => match serde_json::from_value::<FeedParams>(request.params) {
                    Ok(params) => self.handle_feed(request.id, params).await,
                    Err(error) => invalid(request.id, error),
                },
                "answer" => match serde_json::from_value::<AnswerParams>(request.params) {
                    Ok(params) => self.handle_answer(request.id, params).await,
                    Err(error) => invalid(request.id, error),
                },
                "say" => match serde_json::from_value::<SayParams>(request.params) {
                    Ok(params) => self.handle_say(request.id, params).await,
                    Err(error) => invalid(request.id, error),
                },
                "notify" => match serde_json::from_value::<NotifyParams>(request.params) {
                    Ok(params) => self.handle_notify(request.id, params).await,
                    Err(error) => invalid(request.id, error),
                },
                "route.list" => self.handle_route_list(request.id).await,
                "route.inspect" => {
                    match serde_json::from_value::<RouteInspectParams>(request.params) {
                        Ok(params) => self.handle_route_inspect(request.id, params).await,
                        Err(error) => invalid(request.id, error),
                    }
                }
                "route.ensure" => {
                    match serde_json::from_value::<RouteEnsureParams>(request.params) {
                        Ok(params) => self.handle_route_ensure(request.id, params).await,
                        Err(error) => invalid(request.id, error),
                    }
                }
                "output.disposition" => {
                    match serde_json::from_value::<OutputDispositionParams>(request.params) {
                        Ok(params) => self.handle_output_disposition(request.id, params).await,
                        Err(error) => invalid(request.id, error),
                    }
                }
                _ => error_response(
                    request.id,
                    "unknown_method",
                    "the requested control method is not supported",
                    None,
                ),
            }
        })
    }
}

fn exact_route<'a>(routes: &'a [Route], name: &str) -> Result<&'a Route, &'static str> {
    let matches = routes
        .iter()
        .filter(|route| route.title.eq_ignore_ascii_case(name))
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [] => Err("not_found"),
        [route] => Ok(route),
        _ => Err("ambiguous"),
    }
}

fn ensure_signal_binding(
    route: &mut Route,
    requested_group_id: Option<&str>,
    allow_members: bool,
    requested_account: Option<&str>,
    requested_direct: bool,
) -> Result<bool, String> {
    let Some(requested_group_id) = requested_group_id else {
        return Ok(false);
    };
    if let Some((group_id, existing_allow_members, account, direct)) =
        route.channels.iter_mut().find_map(|binding| match binding {
            ChannelBinding::Signal {
                group_id,
                allow_members,
                account,
                direct,
            } => Some((group_id, allow_members, account, direct)),
            _ => None,
        })
    {
        if group_id.trim_end_matches('=') != requested_group_id.trim_end_matches('=') {
            return Err(group_id.clone());
        }
        let mut changed = false;
        if allow_members && !*existing_allow_members {
            *existing_allow_members = true;
            changed = true;
        }
        // Naming an account moves the group to it; omitting one keeps the
        // account that serves it now.
        if requested_account.is_some() && account.as_deref() != requested_account {
            *account = requested_account.map(str::to_owned);
            changed = true;
        }
        if requested_direct && !*direct {
            *direct = true;
            changed = true;
        }
        return Ok(changed);
    }
    route.channels.push(ChannelBinding::Signal {
        group_id: requested_group_id.to_owned(),
        allow_members,
        account: requested_account.map(str::to_owned),
        direct: requested_direct,
    });
    Ok(true)
}

/// Binds a route to a Telegram group, or lets its members in. Returns whether
/// the route changed, or the group it is already bound to.
fn ensure_telegram_group_binding(
    route: &mut Route,
    requested_chat_id: Option<i64>,
    allow_members: bool,
) -> Result<bool, i64> {
    let Some(requested_chat_id) = requested_chat_id else {
        return Ok(false);
    };
    let existing = route.channels.iter_mut().find_map(|binding| match binding {
        ChannelBinding::TelegramGroup {
            chat_id,
            allow_members,
        } => Some((*chat_id, allow_members)),
        _ => None,
    });
    match existing {
        Some((chat_id, _)) if chat_id != requested_chat_id => Err(chat_id),
        Some((_, existing_allow_members)) => {
            let changed = allow_members && !*existing_allow_members;
            *existing_allow_members |= allow_members;
            Ok(changed)
        }
        None => {
            route.channels.push(ChannelBinding::TelegramGroup {
                chat_id: requested_chat_id,
                allow_members,
            });
            Ok(true)
        }
    }
}

/// An endchat profile directory as a route stores it.
fn endchat_profile_path(profile: &str) -> Result<String, String> {
    let path = Path::new(profile);
    if !path.is_absolute() || !path.join("main").is_dir() {
        return Err(format!(
            "{profile} is not an endchat profile directory: it needs to be an absolute path holding main/"
        ));
    }
    Ok(profile.trim_end_matches('/').to_owned())
}

fn valid_route_title(title: &str) -> bool {
    !title.is_empty() && title.trim() == title && title.chars().count() <= 128
}

fn telegram_route(title: String, topic_id: i64) -> Route {
    Route {
        id: RouteId::random(),
        title,
        channels: vec![ChannelBinding::Telegram { topic_id }],
        agent: None,
    }
}

/// Whether a message carries the same text to the same sender as a reply, as
/// when one message holds the tags of several requests.
fn same_reply(
    (first, first_debt): &(ReplyMessage, ReplyDebt),
    message: &ReplyMessage,
    debt: &ReplyDebt,
) -> bool {
    first.agent_id == message.agent_id
        && first.route_id == message.route_id
        && first.kind == message.kind
        && first.created_at_ms == message.created_at_ms
        && first.attempts == message.attempts
        && first.body == message.body
        && first_debt.source == debt.source
        && first_debt.source_route_id == debt.source_route_id
        && first_debt.source_agent.agent_id == debt.source_agent.agent_id
}

/// The cross-agent message that carries a reply: the requests it answers,
/// then its text.
fn reply_text<'a>(
    message: &ReplyMessage,
    debts: impl ExactSizeIterator<Item = &'a ReplyDebt>,
) -> String {
    let heading = if message.kind == "final" {
        "Reply to your request"
    } else {
        "Progress on your request"
    };
    let several = debts.len() > 1;
    let requests = debts
        .map(|debt| format!("{} (\"{}\")", debt.request_id, debt.summary))
        .collect::<Vec<_>>();
    if several {
        format!(
            "{heading}s:\n- {}\n\n{}",
            requests.join("\n- "),
            message.body
        )
    } else {
        format!("{heading} {}:\n\n{}", requests.concat(), message.body)
    }
}

/// The text of a reminder: every reply an agent owes, any tags that could not
/// be used, and how to answer.
fn reminder_body(owed: &[ReplyDebt], invalid: &[ReplyMessage]) -> String {
    let mut body = String::from("[Panetone reply reminder]\nYou owe a reply to:\n");
    for debt in owed {
        body.push_str(&format!(
            "- request {} from {}: \"{}\"\n",
            &debt.request_id.to_string()[..8],
            debt.source,
            debt.summary
        ));
    }
    for message in invalid {
        body.push_str(&format!("Your last tag was not used: {}.\n", message.body));
    }
    body.push_str(
        "\nWhen you have the answer, write it in your normal output with [panetone:reply] on its own line outside code, adding the request ID when you owe several, for example [panetone:reply 1a2b3c4d]. A reply that you cannot do it counts as an answer. [panetone:progress] sends an update and keeps the request open. If the work is still running, send a progress update saying when you expect the answer, as [panetone:progress until 2026-12-04 15:00] (local time) or [panetone:progress for 18h], adding the request ID first when you owe several; you are not reminded about that request again until then, or for 4 hours when the update names no time.",
    );
    body
}

/// Whether ingesting an event needs the agents' current routes: for visible
/// output, a question, a lifecycle change, a turn's end, which records the
/// turn for the feed, posts a room member's answer, and tells the owner when
/// their message got none, or a turn's start, which ends a previous room turn
/// that was cut off.
fn needs_routes(event: &crate::wakterm::EventRecord) -> bool {
    matches!(
        event.kind.as_str(),
        "agent_lifecycle" | "approval_requested" | "turn_final" | "turn_started"
    ) || event.visible_output_body().is_ok_and(|body| body.is_some())
}

/// How long a queued message waits between offers to an agent Wakterm's
/// agent list shows in a turn, in case the list is wrong.
const BUSY_REPROBE_MS: i64 = 60_000;

/// How long a message that could not be typed into a turn waits before it is
/// tried again.
const STEER_RETRY_MS: i64 = 5_000;

/// The messages queued for one idle agent, oldest first, with its live route
/// and agent ID, and those of them their senders should hear are held.
type QueuedForAgent = (
    Route,
    String,
    Vec<crate::store::StoredWorkflow>,
    Vec<HeldSends>,
);

/// How long something other than a running turn may hold a queued message
/// before its sender is told.
const HELD_NOTICE_AFTER_MS: i64 = 10 * 60_000;

/// The kind of notice about held messages, from which its request ID derives.
const HELD_NOTICE: &[u8] = b"queued-send-held";

/// Opens the messages Panetone itself writes to an agent about its sends.
const OWN_NOTICE: &str = "[Panetone]";

/// One sender's messages that an agent has long been unable to take.
struct HeldSends {
    oldest: crate::store::StoredWorkflow,
    count: usize,
    reason: String,
}

/// The messages of an agent's queue, given oldest first, that something other
/// than a running turn, such as a dialog or a draft, has held long enough to
/// tell their senders, by sender. What Wakterm refused one message for holds
/// those queued with it too. A notice Panetone wrote is left out: the agent it
/// names as sender did not send it.
fn held_too_long(queued: &[crate::store::StoredWorkflow], now_ms: i64) -> Vec<HeldSends> {
    let Some(refused) = queued
        .iter()
        .filter_map(|workflow| workflow.workflow.target_admission_receipt.as_ref())
        .find(|receipt| receipt.status == AdmissionStatus::Blocked)
    else {
        return Vec::new();
    };
    let reason = refused
        .detail
        .as_deref()
        .unwrap_or("it cannot take input now");
    let mut held: Vec<HeldSends> = Vec::new();
    for workflow in queued {
        if workflow.command.message.starts_with(OWN_NOTICE) {
            continue;
        }
        let sender = &workflow.workflow.observed_source.agent_id;
        match held
            .iter_mut()
            .find(|sends| sends.oldest.workflow.observed_source.agent_id == *sender)
        {
            Some(sends) => sends.count += 1,
            None => held.push(HeldSends {
                oldest: workflow.clone(),
                count: 1,
                reason: reason.to_owned(),
            }),
        }
    }
    held.retain(|sends| now_ms - sends.oldest.created_at_ms >= HELD_NOTICE_AFTER_MS);
    held
}

/// How often queued messages are looked at again while a delivery is still
/// waiting for its agent.
const QUEUE_RESCAN: std::time::Duration = std::time::Duration::from_secs(1);

/// The most text of room messages one prompt carries; a longer backlog keeps
/// its newest messages.
const ROOM_BATCH_CHARS: usize = 24_000;

/// What an agent is told the first time a room message reaches it.
fn room_intro(title: &str, members: &str, member: bool) -> String {
    let others = if members.is_empty() {
        "the people in this chat".to_owned()
    } else {
        format!("{members} and the people in this chat")
    };
    let mut intro = format!(
        "[Panetone room {title}] You are in a group chat with {others}. Everything you write in your replies is shown to everyone: it goes to the other agents as \"<your name> says: ...\", and their messages and the people's reach you the same way. Talk to the others by name when you mean them. When a message needs nothing from you, reply with exactly <panetone:no-reply> so the room stays quiet."
    );
    if member {
        intro.push_str(&format!(
            " You keep your own chat: room messages reach you once you are not busy, all that arrived meanwhile in one turn of its own, and the final message of that turn is your answer to the room; what you write along the way stays in your own chat. To post a message from any other turn to the room, such as a result the others are waiting for, put {ROOM_MARKER} on its own line in it."
        ));
    }
    intro
}

/// The members a room is opened with, each named as a route title, for every
/// agent of that route, or as a Wakterm agent's name, for that agent alone,
/// as `panetone send --to` resolves them. A route or agent can be in one room
/// only, and a room cannot be another room's member.
fn room_members(
    routes: &[Route],
    rooms: &BTreeMap<String, RoomSettings>,
    live: &LiveRouteSnapshot,
    room: &Route,
    titles: &[&str],
) -> Result<(Vec<RouteId>, Vec<String>), String> {
    let room_title = |id: RouteId| {
        routes
            .iter()
            .find(|route| route.id == id)
            .map_or_else(|| id.to_string(), |route| route.title.clone())
    };
    let mut members = Vec::new();
    let mut agents = Vec::new();
    for title in titles {
        let Ok(member) = exact_route(routes, title) else {
            let (live_route, agent) = live
                .agent_named(title)
                .ok_or_else(|| format!("no route or live agent is named {title:?}"))?;
            let agent_route = exact_route(routes, &live_route.title)
                .map_err(|_| format!("agent {title} has no route"))?;
            if agent_route.id == room.id {
                return Err(format!("{title} is already in {}", room.title));
            }
            if let Some((other, _)) = crate::store::room_of(rooms, agent_route.id, &agent.agent_id)
                && other != room.id
            {
                return Err(format!(
                    "{title} is already a member of room {}",
                    room_title(other)
                ));
            }
            if !agents.contains(&agent.agent_id) {
                agents.push(agent.agent_id);
            }
            continue;
        };
        if member.id == room.id {
            return Err(format!("{} cannot be a member of itself", room.title));
        }
        if rooms.contains_key(&member.id.to_string()) {
            return Err(format!("{} is a room itself", member.title));
        }
        if let Some((other, _)) = crate::store::room_of(rooms, member.id, "")
            && other != room.id
        {
            return Err(format!(
                "{} is already a member of room {}",
                member.title,
                room_title(other)
            ));
        }
        if !members.contains(&member.id) {
            members.push(member.id);
        }
    }
    Ok((members, agents))
}

/// The live agents in a room: those of its own route and of its member
/// routes, and its single member agents.
fn room_agents(
    live: &LiveRouteSnapshot,
    routes: &[Route],
    room: &Route,
    settings: Option<&RoomSettings>,
) -> Vec<AgentBinding> {
    let members = settings
        .into_iter()
        .flat_map(|settings| settings.members.iter())
        .filter_map(|id| routes.iter().find(|route| route.id == *id));
    let mut agents = std::iter::once(room)
        .chain(members)
        .filter_map(|route| live.route(&route.title).ok())
        .flat_map(|live_route| live_route.agents.iter().cloned())
        .collect::<Vec<_>>();
    for agent_id in settings
        .into_iter()
        .flat_map(|settings| settings.agents.iter())
    {
        if let Some(agent) = live
            .routes()
            .iter()
            .flat_map(|live_route| live_route.agents.iter())
            .find(|agent| &agent.agent_id == agent_id)
            && !agents.contains(agent)
        {
            agents.push(agent.clone());
        }
    }
    agents
}

fn resolve_live(
    live: &LiveRouteSnapshot,
    route: &Route,
    preferred: Option<&AgentBinding>,
) -> Result<Option<AgentBinding>, String> {
    match live.resolve(&route.title, preferred) {
        Ok(binding) => Ok(Some(binding)),
        Err(WaktermCliError::RouteNotFound(_) | WaktermCliError::RouteUnavailable(_)) => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

fn project_live_routes(
    routes: &[Route],
    live: &LiveRouteSnapshot,
) -> Result<Vec<RouteAgent>, String> {
    let mut projected = Vec::<RouteAgent>::new();
    for route in routes {
        let live_route = match live.route(&route.title) {
            Ok(live_route) => live_route,
            Err(WaktermCliError::RouteNotFound(_) | WaktermCliError::RouteUnavailable(_)) => {
                continue;
            }
            Err(error) => return Err(error.to_string()),
        };
        for agent in &live_route.agents {
            if projected.iter().any(|candidate| {
                candidate.route_id != route.id
                    && candidate.agent.agent_id == agent.agent_id
                    && candidate.agent.incarnation_id == agent.incarnation_id
            }) {
                return Err(format!(
                    "live Wakterm agent {} matches more than one Panetone route",
                    agent.agent_id
                ));
            }
            projected.push(RouteAgent {
                route_id: route.id,
                agent: agent.clone(),
            });
        }
    }
    Ok(projected)
}

/// The Telegram topic or group a route's agent output goes to, if it goes to
/// Telegram.
fn telegram_output_destination(route: &Route, preference: Option<&str>) -> Option<String> {
    match route.output_destination(preference) {
        Some((ChannelKind::Telegram, destination)) => Some(destination),
        _ => None,
    }
}

fn route_matches_inbox(route: &Route, item: &InboxItem) -> bool {
    route.channels.iter().any(|binding| {
        if item.channel == ChannelKind::Signal && item.destination.starts_with(SIGNAL_DIRECT_PREFIX)
        {
            matches!(binding, ChannelBinding::Signal { direct: true, .. })
        } else {
            binding.serves(item.channel, &item.destination)
        }
    })
}

fn route_error(id: Uuid, role: &str, detail: &'static str) -> ControlResponse {
    let prefix = if role.is_empty() {
        String::new()
    } else {
        format!("{role}_")
    };
    error_response(
        id,
        format!("{prefix}route_{detail}"),
        if role.is_empty() {
            format!("route is {detail}")
        } else {
            format!("{role} route is {detail}")
        },
        None,
    )
}

fn route_unavailable(id: Uuid, role: &str, route: &Route) -> ControlResponse {
    error_response(
        id,
        format!("{role}_route_unavailable"),
        format!("{role} route {:?} has no live agent pane", route.title),
        None,
    )
}

fn invalid(id: Uuid, error: serde_json::Error) -> ControlResponse {
    error_response(id, "invalid_request", error.to_string(), None)
}

fn internal(id: Uuid, error: impl std::fmt::Display) -> ControlResponse {
    error_response(id, "internal_error", error.to_string(), None)
}

fn error_string(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// Leaves an unconfirmed inbound message waiting for proof of delivery from a
/// full window from now, keeping why it was unconfirmed for the notice.
fn await_proof(item: &mut InboxItem, detail: &str) {
    item.state = "awaiting_proof".into();
    if let Some(proof) = item.proof.as_mut() {
        proof.deadline_ms = now_ms() + INBOX_PROOF_WINDOW_MS;
        proof.detail = detail.to_string();
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::Duration;

    use tempfile::tempdir;

    use super::*;
    use crate::channels::RecordingChannels;
    use crate::domain::{ChannelBinding, EffectId, RouteId, SendCommand};
    use crate::service::{FaultInjector, FaultPoint};
    use crate::store::InboxItem;
    use crate::wakterm::{FakeWakterm, ProfileKind, WaktermContract};

    fn current_contract() -> WaktermContract {
        WaktermContract::from_golden_json(
            &fs::read_to_string("/code/wakterm/docs/agent-api/v1/golden-fixtures.json").unwrap(),
            ProfileKind::Current,
        )
        .unwrap()
    }

    /// How the fake signal-cli answers one send.
    #[derive(Clone, Copy)]
    enum SignalReply {
        Posted,
        Error(&'static str),
        /// Closes the connection after reading the request, as if signal-cli
        /// failed after it may have posted.
        HangUp,
    }

    /// Serves signal-cli JSON-RPC sends from a script of replies. Records
    /// each posted body.
    fn scripted_signal(
        socket: &std::path::Path,
        script: Vec<SignalReply>,
    ) -> tokio::task::JoinHandle<Vec<String>> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::UnixListener::bind(socket).unwrap();
        tokio::spawn(async move {
            let mut posted = Vec::new();
            for response in script {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                let request: serde_json::Value = serde_json::from_str(&line).unwrap();
                posted.push(request["params"]["message"].as_str().unwrap().to_owned());
                let reply = match response {
                    SignalReply::Posted => {
                        json!({"jsonrpc": "2.0", "id": request["id"], "result": {"timestamp": 1}})
                    }
                    SignalReply::Error(message) => json!({"jsonrpc": "2.0", "id": request["id"],
                        "error": {"code": -32603, "message": message}}),
                    SignalReply::HangUp => continue,
                };
                reader
                    .get_mut()
                    .write_all(format!("{reply}\n").as_bytes())
                    .await
                    .unwrap();
            }
            posted
        })
    }

    async fn signal_outbox_service(
        directory: &std::path::Path,
        socket: &std::path::Path,
    ) -> (StoreHandle, ProductionService, EffectId) {
        let store = StoreHandle::open(directory.join("state.sqlite3")).unwrap();
        let id = EffectId::new(Uuid::from_u128(77));
        store
            .enqueue_outbox(
                None,
                OutboxItem {
                    id,
                    route_id: None,
                    sender_harness: None,
                    source_agent: None,
                    kind: ChannelKind::Signal,
                    destination: "group-one".into(),
                    body: "reply".into(),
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
                },
                1,
            )
            .await
            .unwrap();
        let channels = RealChannels {
            signal: Some(crate::channels::SignalClient::new(
                socket,
                "+15550000",
                Duration::from_secs(2),
            )),
            ..RealChannels::default()
        };
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                "/bin/false",
                directory.join("mux.sock"),
                Duration::from_secs(2),
            ),
            channels,
            SupervisorHandle::default(),
            Vec::new(),
            directory.join("control.sock"),
        );
        (store, service, id)
    }

    const INACTIVE: &str =
        "Failed to send message: the connection was closed (ChatServiceInactiveException)";

    #[tokio::test]
    async fn a_failing_channel_does_not_hold_up_the_other_channels_posts() {
        let directory = tempdir().unwrap();
        let socket = directory.path().join("signal.sock");
        let (store, service, id) = signal_outbox_service(directory.path(), &socket).await;
        // An older Telegram post that cannot be sent, as during a rate limit.
        store
            .enqueue_outbox(
                None,
                OutboxItem {
                    id: EffectId::new(Uuid::from_u128(76)),
                    route_id: None,
                    sender_harness: None,
                    source_agent: None,
                    kind: ChannelKind::Telegram,
                    destination: "10".into(),
                    body: "stuck".into(),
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
                },
                0,
            )
            .await
            .unwrap();
        let server = scripted_signal(&socket, vec![SignalReply::Posted]);
        // One pass tries both channels, so the Signal post goes out.
        assert_eq!(service.outbox_once().await.unwrap(), 2);
        assert_eq!(server.await.unwrap(), ["reply"]);
        assert!(
            store
                .pending_outbox()
                .await
                .unwrap()
                .iter()
                .all(|item| item.id != id)
        );
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn outbox_labels_a_retry_after_an_attempt_that_may_have_posted() {
        let directory = tempdir().unwrap();
        let socket = directory.path().join("signal.sock");
        // Unreachable first: nothing can have been posted, so no label yet.
        let (store, service, id) = signal_outbox_service(directory.path(), &socket).await;
        assert_eq!(service.outbox_once().await.unwrap(), 1);
        let server = scripted_signal(&socket, vec![SignalReply::HangUp, SignalReply::Posted]);
        assert_eq!(service.outbox_once().await.unwrap(), 1);
        assert_eq!(service.outbox_once().await.unwrap(), 1);
        assert_eq!(server.await.unwrap(), ["reply", "[resent] reply"]);

        let item = store
            .pending_outbox()
            .await
            .unwrap()
            .into_iter()
            .find(|item| item.id == id);
        assert!(item.is_none(), "the item was delivered");
        assert_eq!(store.status().await.unwrap().failed_outbox, 0);
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_retry_after_signals_closed_server_connection_is_unlabeled() {
        let directory = tempdir().unwrap();
        let socket = directory.path().join("signal.sock");
        let (store, service, _) = signal_outbox_service(directory.path(), &socket).await;
        let server = scripted_signal(
            &socket,
            vec![SignalReply::Error(INACTIVE), SignalReply::Posted],
        );
        assert_eq!(service.outbox_once().await.unwrap(), 1);
        assert_eq!(service.outbox_once().await.unwrap(), 1);
        assert_eq!(server.await.unwrap(), ["reply", "reply"]);
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn delivered_agent_posts_are_archived_and_notices_are_not() {
        let directory = tempdir().unwrap();
        let socket = directory.path().join("signal.sock");
        let (store, service, id) = signal_outbox_service(directory.path(), &socket).await;
        let route = Route {
            id: RouteId::new(Uuid::new_v4()),
            title: "debate".into(),
            channels: vec![ChannelBinding::Signal {
                group_id: "group-one".into(),
                allow_members: true,
                account: None,
                direct: false,
            }],
            agent: None,
        };
        store.save_route(route.clone(), 1).await.unwrap();
        // The item from signal_outbox_service has no harness: a Panetone notice.
        let mut agent_post = store.pending_outbox().await.unwrap().remove(0);
        assert_eq!(agent_post.id, id);
        let mut notice = agent_post.clone();
        notice.route_id = Some(route.id);
        store.save_outbox(notice, 2).await.unwrap();
        agent_post.id = EffectId::new(Uuid::from_u128(78));
        agent_post.route_id = Some(route.id);
        agent_post.sender_harness = Some("claude".into());
        agent_post.body = "the answer".into();
        store.enqueue_outbox(None, agent_post, 3).await.unwrap();
        let stem = directory.path().join("debate");
        let service = service.with_chat_archives(
            crate::archive::ChatArchives::parse(&format!("debate={}", stem.display())).unwrap(),
        );

        let server = scripted_signal(&socket, vec![SignalReply::Posted, SignalReply::Posted]);
        assert_eq!(service.outbox_once().await.unwrap(), 1);
        assert_eq!(service.outbox_once().await.unwrap(), 1);
        assert_eq!(server.await.unwrap(), ["reply", "the answer"]);
        let txt = fs::read_to_string(stem.with_extension("txt")).unwrap();
        assert_eq!(txt.lines().count(), 1);
        assert!(txt.trim_end().ends_with(" Clod: the answer"));
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn outbox_stops_retrying_after_three_attempts_that_may_have_posted() {
        let directory = tempdir().unwrap();
        let socket = directory.path().join("signal.sock");
        let (store, service, _) = signal_outbox_service(directory.path(), &socket).await;
        let server = scripted_signal(&socket, vec![SignalReply::HangUp; 3]);
        for _ in 0..3 {
            assert_eq!(service.outbox_once().await.unwrap(), 1);
        }
        assert_eq!(service.outbox_once().await.unwrap(), 0);
        assert_eq!(server.await.unwrap().len(), 3);
        let status = store.status().await.unwrap();
        assert_eq!(status.indeterminate_outbox, 1);
        assert_eq!(status.pending_outbox, 0);
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_send_interrupted_by_restart_is_labeled_when_retried() {
        let directory = tempdir().unwrap();
        let socket = directory.path().join("signal.sock");
        let (store, service, id) = signal_outbox_service(directory.path(), &socket).await;
        let mut item = store.pending_outbox().await.unwrap().remove(0);
        item.state = OutboxState::Delivering;
        store.save_outbox(item, 2).await.unwrap();
        drop(service);
        store.shutdown().await.unwrap();

        let reopened = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let item = reopened.pending_outbox().await.unwrap().remove(0);
        assert_eq!(item.id, id);
        assert_eq!(item.uncertain_attempts, 1);
        assert_eq!(item.attempt_body(), "[resent] reply");
        reopened.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn route_health_reports_a_persistent_agent_problem_once_and_its_resolution() {
        let directory = tempdir().unwrap();
        let agents = directory.path().join("agents.json");
        fs::copy("tests/fixtures/agent_list.json", &agents).unwrap();
        let binary = directory.path().join("wakterm-fake");
        fs::write(
            &binary,
            format!(
                r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent list --format json"* ]]; then
  cat '{}'
elif [[ "$operation" == *"list --format json"* ]]; then
  echo '[{{"pane_id":1,"tab_id":1,"window_id":1,"effective_title":"other"}},{{"pane_id":3,"tab_id":2,"window_id":1,"effective_title":"route"}}]'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
                agents.display()
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        store
            .save_route(
                Route {
                    id: RouteId::new(Uuid::new_v4()),
                    title: "route".into(),
                    channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
                    agent: None,
                },
                1,
            )
            .await
            .unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            Vec::new(),
            directory.path().join("control.sock"),
        );

        // plain_claude in pane 3 is unobserved; the first sighting is only a candidate.
        assert_eq!(service.route_health_once().await.unwrap(), 0);
        assert_eq!(service.route_health_once().await.unwrap(), 1);
        assert_eq!(service.route_health_once().await.unwrap(), 0);
        let notices = store.pending_outbox().await.unwrap();
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].destination, "10");
        assert!(
            notices[0]
                .body
                .starts_with("[Agent problem] Wakterm cannot read the output of plain_claude")
        );
        assert_eq!(service.reported_problems().await.unwrap().len(), 1);

        // The agent becomes readable.
        let healthy = fs::read_to_string(&agents)
            .unwrap()
            .replace("\"PlainPty\"", "\"ObservedPty\"");
        fs::write(&agents, healthy).unwrap();
        assert_eq!(service.route_health_once().await.unwrap(), 1);
        let notices = store.pending_outbox().await.unwrap();
        assert!(
            notices[1]
                .body
                .starts_with("[Resolved] Wakterm cannot read")
        );
        assert!(service.reported_problems().await.unwrap().is_empty());
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_question_that_closed_in_the_pane_loses_its_buttons_and_a_tap_says_so() {
        let directory = tempdir().unwrap();
        let binary = directory.path().join("wakterm-fake");
        fs::write(
            &binary,
            r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1","approval_control.v1"]}'
elif [[ "$operation" == *"agent approval"* ]]; then
  echo 'unexpected response Ok(ErrorResponse(ErrorResponse { reason: "Error: Claude does not report a dialog open" })); terminating' >&2
  exit 1
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let route = Route {
            id: RouteId::new(Uuid::new_v4()),
            title: "route".into(),
            channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
            agent: None,
        };
        store.save_route(route.clone(), 1).await.unwrap();
        store.initialize_event_cursor(100).await.unwrap();
        let agent = AgentBinding {
            agent_id: "agent-route".into(),
            incarnation_id: "inc-route".into(),
            harness: "claude".into(),
            pane_id: Some(1),
        };
        let event = |sequence: u64, kind: &str| -> crate::wakterm::EventRecord {
            let mut value = json!({
                "sequence": sequence,
                "event_id": format!("event-{sequence}"),
                "kind": kind,
                "agent_id": "agent-route",
                "incarnation_id": "inc-route",
                "turn_id": "turn-1",
                "observed_at": "2026-11-03T03:17:15Z",
            });
            if kind == "approval_requested" {
                value["approval"] = json!({
                    "schema": "wakterm.agent-approval.v1",
                    "kind": "claude_refusal_fallback",
                    "request_id": "8d1329d96f4088defa6e75b0",
                    "agent_id": "agent-route",
                    "incarnation_id": "inc-route",
                    "turn_id": "turn-1",
                    "item_id": "8d1329d96f4088defa6e75b0",
                    "observed_at": "2026-11-03T03:17:15Z",
                    "prompt": "Session paused: the safeguards flagged this session.",
                    "reason": null,
                    "command": null,
                    "cwd": null,
                    "choices": [
                        {"id": "retry_fallback", "label": "Switch to the fallback model"},
                        {"id": "edit_prompt", "label": "Edit prompt and retry"}
                    ]
                });
            }
            serde_json::from_value(value).unwrap()
        };
        let ingest = |after: u64, events: Vec<crate::wakterm::EventRecord>| {
            let store = store.clone();
            let agents = vec![RouteAgent {
                route_id: route.id,
                agent: agent.clone(),
            }];
            async move {
                let last = events.last().unwrap().sequence;
                store
                    .ingest_agent_events(after, last, events, agents, now_ms())
                    .await
                    .unwrap();
            }
        };
        ingest(100, vec![event(101, "approval_requested")]).await;
        let mut posted = store.pending_outbox().await.unwrap().remove(0);
        assert!(!posted.actions.is_empty());
        posted.state = OutboxState::Delivered;
        posted.external_receipt = Some("555".into());
        store.save_outbox(posted, 3).await.unwrap();
        // A Telegram that records the one edit it is asked for.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let edit = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut received = Vec::new();
            loop {
                let mut chunk = [0_u8; 4096];
                let read = stream.read(&mut chunk).await.unwrap();
                received.extend_from_slice(&chunk[..read]);
                let text = String::from_utf8_lossy(&received);
                if let Some((head, body)) = text.split_once("\r\n\r\n") {
                    let length = head
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length: ")
                                .map(str::to_owned)
                        })
                        .unwrap()
                        .trim()
                        .parse::<usize>()
                        .unwrap();
                    if body.len() >= length {
                        break;
                    }
                }
            }
            let body = b"{\"ok\":true,\"result\":true}";
            stream
                .write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len()).as_bytes())
                .await
                .unwrap();
            stream.write_all(body).await.unwrap();
            String::from_utf8(received).unwrap()
        });
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels {
                telegram: Some(
                    crate::channels::TelegramClient::new(
                        &base,
                        "token",
                        -1001,
                        Duration::from_secs(2),
                    )
                    .unwrap(),
                ),
                ..RealChannels::default()
            },
            SupervisorHandle::default(),
            Vec::new(),
            directory.path().join("control.sock"),
        );
        let tap = TelegramApprovalResponse {
            query_id: "query".into(),
            destination: "10".into(),
            sender_id: "42".into(),
            message_id: 555,
            request_id: "8d1329d96f4088defa6e75b0".into(),
            choice_id: "edit_prompt".into(),
        };

        // Wakterm reads the pane, so its answer that no dialog is open counts
        // even before Panetone sees the turn end.
        assert_eq!(
            service.resolve_telegram_approval(&tap).await,
            Err(ApprovalTapError::Closed)
        );
        // The buttons stay while Panetone still sees the question open, even
        // after a message written before the question is recorded after it.
        let mut earlier = event(102, "assistant_message");
        earlier
            .fields
            .insert("observed_at".into(), json!("2026-11-03T03:17:09.989Z"));
        earlier.fields.insert("text".into(), json!("Asking now."));
        ingest(101, vec![earlier]).await;
        assert_eq!(service.strip_closed_approval_buttons().await.unwrap(), 0);

        // A restarted agent's process left the question behind.
        let mut restarted = event(103, "turn_state_changed");
        restarted.incarnation_id = "inc-route-2".into();
        ingest(102, vec![restarted]).await;
        assert_eq!(service.strip_closed_approval_buttons().await.unwrap(), 1);
        let request = edit.await.unwrap();
        assert!(request.starts_with("POST /bottoken/editMessageReplyMarkup "));
        assert!(request.contains("\"message_id\":555"));
        assert!(request.contains("\"inline_keyboard\":[]"));
        assert_eq!(service.strip_closed_approval_buttons().await.unwrap(), 0);
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_local_client_answers_a_question_as_its_button_would() {
        let directory = tempdir().unwrap();
        let calls = directory.path().join("approval-args.log");
        let binary = directory.path().join("wakterm-fake");
        // Wakterm takes option_1; for option_2 the question has just closed.
        fs::write(
            &binary,
            format!(
                r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1","approval_control.v1"]}}'
elif [[ "$operation" == *"agent approval"* ]]; then
  printf '%s\n' "$@" >> '{}'
  if [[ "$operation" == *"option_2"* ]]; then
    echo 'unexpected response Ok(ErrorResponse(ErrorResponse {{ reason: "Error: Claude does not report a dialog open" }}))' >&2
    exit 1
  fi
  echo '{{"schema":"wakterm.agent-approval.v1","request_id":"0880b9d13ff777a7a165a79b","agent_id":"agent-route","incarnation_id":"inc-route","choice_id":"option_1","resolved":true}}'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
                calls.display()
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let route = Route {
            id: RouteId::new(Uuid::new_v4()),
            title: "re-opus".into(),
            channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
            agent: None,
        };
        store.save_route(route.clone(), 1).await.unwrap();
        store
            .save_route(
                Route {
                    id: RouteId::new(Uuid::new_v4()),
                    title: "other".into(),
                    channels: vec![ChannelBinding::Telegram { topic_id: 11 }],
                    agent: None,
                },
                1,
            )
            .await
            .unwrap();
        store.initialize_event_cursor(100).await.unwrap();
        let asked: crate::wakterm::EventRecord = serde_json::from_value(json!({
            "sequence": 101,
            "event_id": "question-101",
            "kind": "approval_requested",
            "agent_id": "agent-route",
            "incarnation_id": "inc-route",
            "observed_at": "2026-11-21T23:22:55Z",
            "approval": {
                "schema": "wakterm.agent-approval.v1",
                "kind": "user_question",
                "request_id": "0880b9d13ff777a7a165a79b",
                "agent_id": "agent-route",
                "incarnation_id": "inc-route",
                "turn_id": "turn-1",
                "item_id": "item-1",
                "observed_at": "2026-11-21T23:22:55Z",
                "prompt": "Should this project take it on?",
                "reason": null,
                "command": null,
                "cwd": null,
                "choices": [
                    {"id": "option_1", "label": "Build it here"},
                    {"id": "option_2", "label": "Feasibility probe first"}
                ]
            }
        }))
        .unwrap();
        store
            .ingest_agent_events(
                100,
                101,
                vec![asked],
                vec![RouteAgent {
                    route_id: route.id,
                    agent: AgentBinding {
                        agent_id: "agent-route".into(),
                        incarnation_id: "inc-route".into(),
                        harness: "claude".into(),
                        pane_id: Some(1),
                    },
                }],
                2,
            )
            .await
            .unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            Vec::new(),
            directory.path().join("control.sock"),
        );
        let answer = |title: &str, action: &str| AnswerParams {
            title: title.into(),
            action: action.into(),
            via: Some("gear".into()),
        };
        let code = |response: ControlResponse| response.error.map(|error| error.code);

        let answered = service
            .handle_answer(
                Uuid::new_v4(),
                answer("re-opus", "wakap:0880b9d13ff777a7a165a79b:option_1"),
            )
            .await;
        assert_eq!(answered.result.unwrap()["answered"], "Build it here");
        assert!(
            fs::read_to_string(&calls)
                .unwrap()
                .contains("--choice\noption_1\n")
        );
        let copies = store
            .pending_outbox()
            .await
            .unwrap()
            .into_iter()
            .filter(|post| post.owner.is_some())
            .collect::<Vec<_>>();
        assert_eq!(copies.len(), 1);
        assert_eq!(copies[0].body, "[via gear] answered: Build it here");
        assert_eq!(copies[0].destination, "10");

        assert_eq!(
            code(
                service
                    .handle_answer(
                        Uuid::new_v4(),
                        answer("re-opus", "wakap:0880b9d13ff777a7a165a79b:option_2")
                    )
                    .await
            ),
            Some("question_closed".into())
        );
        assert_eq!(
            code(
                service
                    .handle_answer(
                        Uuid::new_v4(),
                        answer("re-opus", "wakap:0880b9d13ff777a7a165a79b:option_9")
                    )
                    .await
            ),
            Some("unknown_action".into())
        );
        // Another route's agent cannot be answered through this route.
        assert_eq!(
            code(
                service
                    .handle_answer(
                        Uuid::new_v4(),
                        answer("other", "wakap:0880b9d13ff777a7a165a79b:option_1")
                    )
                    .await
            ),
            Some("unknown_action".into())
        );
        assert_eq!(
            code(
                service
                    .handle_answer(Uuid::new_v4(), answer("re-opus", "form:abc:submit"))
                    .await
            ),
            Some("unknown_action".into())
        );
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn editing_a_refused_prompt_from_telegram_clears_the_restored_draft() {
        let directory = tempdir().unwrap();
        let calls = directory.path().join("approval-args.log");
        let binary = directory.path().join("wakterm-fake");
        fs::write(
            &binary,
            format!(
                r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1","approval_control.v1","claude_refusal_menu.discard_draft.v1"]}}'
elif [[ "$operation" == *"agent approval"* ]]; then
  printf '%s\n' "$@" > '{}'
  echo '{{"schema":"wakterm.agent-approval.v1","request_id":"8d1329d96f4088defa6e75b0","agent_id":"agent-route","incarnation_id":"inc-route","choice_id":"edit_prompt_discard_draft","resolved":true}}'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
                calls.display()
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let route = Route {
            id: RouteId::new(Uuid::new_v4()),
            title: "route".into(),
            channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
            agent: None,
        };
        store.save_route(route.clone(), 1).await.unwrap();
        store.initialize_event_cursor(100).await.unwrap();
        let refusal: crate::wakterm::EventRecord = serde_json::from_value(json!({
            "sequence": 101,
            "event_id": "event-101",
            "kind": "approval_requested",
            "agent_id": "agent-route",
            "incarnation_id": "inc-route",
            "observed_at": "2026-11-03T03:17:15Z",
            "approval": {
                "schema": "wakterm.agent-approval.v1",
                "kind": "claude_refusal_fallback",
                "request_id": "8d1329d96f4088defa6e75b0",
                "agent_id": "agent-route",
                "incarnation_id": "inc-route",
                "turn_id": "turn-1",
                "item_id": "8d1329d96f4088defa6e75b0",
                "observed_at": "2026-11-03T03:17:15Z",
                "prompt": "Session paused: the safeguards flagged this session.",
                "reason": null,
                "command": null,
                "cwd": null,
                "choices": [
                    {"id": "retry_fallback", "label": "Switch to the fallback model"},
                    {"id": "edit_prompt", "label": "Edit prompt and retry"}
                ]
            }
        }))
        .unwrap();
        store
            .ingest_agent_events(
                100,
                101,
                vec![refusal],
                vec![RouteAgent {
                    route_id: route.id,
                    agent: AgentBinding {
                        agent_id: "agent-route".into(),
                        incarnation_id: "inc-route".into(),
                        harness: "claude".into(),
                        pane_id: Some(1),
                    },
                }],
                2,
            )
            .await
            .unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            Vec::new(),
            directory.path().join("control.sock"),
        );
        let label = service
            .resolve_telegram_approval(&TelegramApprovalResponse {
                query_id: "query".into(),
                destination: "10".into(),
                sender_id: "42".into(),
                message_id: 555,
                request_id: "8d1329d96f4088defa6e75b0".into(),
                choice_id: "edit_prompt".into(),
            })
            .await
            .unwrap();
        assert_eq!(
            label,
            "Edit prompt and retry. The input box is empty, so send your edited message here."
        );
        assert!(
            fs::read_to_string(&calls)
                .unwrap()
                .contains("--choice\nedit_prompt_discard_draft\n")
        );
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_question_form_is_answered_by_taps_and_a_reply_then_submitted() {
        let directory = tempdir().unwrap();
        let calls = directory.path().join("approval-args.log");
        let binary = directory.path().join("wakterm-fake");
        fs::write(
            &binary,
            format!(
                r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1","approval_control.v1","question_form_answers.v1"]}}'
elif [[ "$operation" == *"agent approval"* ]]; then
  printf '%s\n' "$@" > '{}'
  choice=""; previous=""
  for argument in "$@"; do
    if [[ "$previous" == "--choice" ]]; then choice="$argument"; fi
    previous="$argument"
  done
  echo '{{"schema":"wakterm.agent-approval.v1","request_id":"0123456789abcdef01234567","agent_id":"agent-route","incarnation_id":"inc-route","choice_id":"'"$choice"'","resolved":true}}'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
                calls.display()
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let route = Route {
            id: RouteId::new(Uuid::new_v4()),
            title: "route".into(),
            channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
            agent: None,
        };
        store.save_route(route.clone(), 1).await.unwrap();
        store.initialize_event_cursor(100).await.unwrap();
        // A form in the shape Wakterm documents for question_form_answers.v1.
        let event: crate::wakterm::EventRecord = serde_json::from_value(json!({
            "sequence": 101,
            "event_id": "form-event-101",
            "kind": "approval_requested",
            "agent_id": "agent-route",
            "incarnation_id": "inc-route",
            "observed_at": "2026-10-05T04:44:00Z",
            "approval": {
                "schema": "wakterm.agent-approval.v1",
                "kind": "user_question_form",
                "request_id": "0123456789abcdef01234567",
                "agent_id": "agent-route",
                "incarnation_id": "inc-route",
                "turn_id": "turn-1",
                "item_id": "item-1",
                "observed_at": "2026-10-05T04:44:00Z",
                "prompt": "1. Browser: Which browser?\n- Chrome\n- Edge\n\n2. Lifetime: How to start?\n- Browser\n- Worker",
                "reason": null,
                "command": null,
                "cwd": null,
                "choices": [],
                "questions": [
                    {"index": 0, "header": "Browser", "question": "Which browser?", "multi_select": false,
                     "options": [{"id": "option_1", "label": "Chrome"}, {"id": "option_2", "label": "Edge"}]},
                    {"index": 1, "header": "Lifetime", "question": "How to start?", "multi_select": false,
                     "options": [{"id": "option_1", "label": "Browser"}, {"id": "option_2", "label": "Worker"}]}
                ]
            }
        }))
        .unwrap();
        let agent = AgentBinding {
            agent_id: "agent-route".into(),
            incarnation_id: "inc-route".into(),
            harness: "claude".into(),
            pane_id: Some(1),
        };
        store
            .ingest_agent_events(
                100,
                101,
                vec![event],
                vec![RouteAgent {
                    route_id: route.id,
                    agent,
                }],
                2,
            )
            .await
            .unwrap();
        let mut posted = store.pending_outbox().await.unwrap().remove(0);
        assert!(
            posted.body.contains(
                "1. Browser: Which browser?\n1) Chrome\n2) Edge\nAnswer: not answered yet"
            )
        );
        assert_eq!(posted.actions.len(), 7);
        posted.state = OutboxState::Delivered;
        posted.external_receipt = Some("555".into());
        store.save_outbox(posted, 3).await.unwrap();

        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            Vec::new(),
            directory.path().join("control.sock"),
        );
        let tap = |action| TelegramFormTap {
            query_id: "query".into(),
            destination: "10".into(),
            sender_id: "42".into(),
            message_id: 555,
            request_id: "0123456789abcdef01234567".into(),
            action,
        };
        let update = service
            .answer_form_tap(&tap(FormAction::Option {
                question: 1,
                option: 1,
            }))
            .await
            .unwrap();
        assert_eq!(update.toast, "Lifetime: Browser");
        assert_eq!(update.message_id, 555);
        assert!(update.text.contains("Answer: Browser"));

        let reply = |body: &str, reply_to: &str| InboundMessage {
            channel: ChannelKind::Telegram,
            external_id: "update-1".into(),
            destination: "10".into(),
            sender_id: Some("42".into()),
            sender: None,
            reply_to_external_id: Some(reply_to.into()),
            body: body.into(),
            quoted: None,
        };
        // A reply to anything else is an ordinary prompt.
        assert!(
            service
                .answer_form_reply(&reply("hello", "10"))
                .await
                .unwrap()
                .is_none()
        );
        let update = service
            .answer_form_reply(&reply("1: new chrome profile", "555"))
            .await
            .unwrap()
            .unwrap();
        assert!(update.text.contains("Answer: \"new chrome profile\""));

        // A local client presses the same buttons through panetone answer, by
        // the ids the feed lists, and gets the form back to redraw.
        let answer = |action: String| {
            let service = &service;
            async move {
                let response = service
                    .handle_answer(
                        Uuid::new_v4(),
                        AnswerParams {
                            title: "route".into(),
                            action,
                            via: Some("gear".into()),
                        },
                    )
                    .await;
                serde_json::to_value(response).unwrap()
            }
        };
        let edge = update
            .actions
            .iter()
            .find(|action| action.label.contains("Edge"))
            .unwrap()
            .id
            .clone();
        let pressed = answer(edge).await;
        assert_eq!(pressed["result"]["answered"], "Browser: Edge", "{pressed}");
        assert!(
            pressed["result"]["form"]["text"]
                .as_str()
                .unwrap()
                .contains("Answer: Edge")
        );
        assert_eq!(pressed["result"]["form"]["closed"], false);
        assert!(
            pressed["result"]["form"]["actions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|action| action["label"].as_str().unwrap().contains("Edge"))
        );
        let submitted = answer("wakf:0123456789abcdef01234567:submit".into()).await;
        assert_eq!(submitted["result"]["answered"], "Submitted.", "{submitted}");
        assert_eq!(submitted["result"]["form"]["closed"], true);
        assert_eq!(submitted["result"]["form"]["actions"], json!([]));
        assert!(
            store
                .pending_outbox()
                .await
                .unwrap()
                .iter()
                .any(|post| post.body == "[via gear] Submitted.")
        );
        let again = answer("wakf:0123456789abcdef01234567:submit".into()).await;
        assert_eq!(again["error"]["code"], "question_closed", "{again}");
        let args = fs::read_to_string(&calls).unwrap();
        assert!(args.contains("--choice\nsubmit\n--answers\n"));
        assert!(
            args.contains(
                r#"[{"choices":["option_2"],"question":0},{"choices":["option_1"],"question":1}]"#
            ),
            "{args}"
        );
        assert_eq!(
            service
                .answer_form_tap(&tap(FormAction::Cancel))
                .await
                .unwrap_err(),
            "this form was already answered"
        );
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[test]
    fn signal_binding_member_policy_is_explicit_and_monotonic() {
        let mut route = telegram_route("inquisition".into(), 42);
        assert_eq!(
            ensure_signal_binding(&mut route, Some("group-id=="), true, None, false),
            Ok(true)
        );
        assert!(matches!(
            route.channels.last(),
            Some(ChannelBinding::Signal {
                group_id,
                allow_members: true,
                account: None,
                direct: false,
            }) if group_id == "group-id=="
        ));
        assert_eq!(
            ensure_signal_binding(&mut route, Some("group-id"), false, None, false),
            Ok(false)
        );
        assert_eq!(
            ensure_signal_binding(&mut route, Some("other-group"), true, None, false),
            Err("group-id==".into())
        );
    }

    #[test]
    fn naming_a_signal_account_moves_the_group_to_it_and_omitting_one_keeps_it() {
        let mut route = telegram_route("route".into(), 1);
        assert_eq!(
            ensure_signal_binding(&mut route, Some("group-id"), false, None, false),
            Ok(true)
        );
        let account = |route: &Route| {
            signal_group_account(std::slice::from_ref(route), None, "group-id==").map(str::to_owned)
        };
        assert_eq!(account(&route), None);
        assert_eq!(
            ensure_signal_binding(
                &mut route,
                Some("group-id"),
                false,
                Some("+15559999"),
                false
            ),
            Ok(true)
        );
        assert_eq!(account(&route).as_deref(), Some("+15559999"));
        assert_eq!(
            ensure_signal_binding(&mut route, Some("group-id"), false, None, false),
            Ok(false)
        );
        assert_eq!(account(&route).as_deref(), Some("+15559999"));
    }

    #[tokio::test]
    async fn event_worker_drains_every_page_to_the_advertised_head() {
        let directory = tempdir().unwrap();
        let log = directory.path().join("events.log");
        let binary = directory.path().join("wakterm-fake");
        fs::write(
            &binary,
            format!(
                r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  echo catalog >> '{}'
  echo '{{"schema":"wakterm.agent-api.v1","as_of_event_sequence":102,"agents":[{{"agent_id":"agent-route","incarnation_id":"inc-route","pane_id":1,"name":"route_codex","harness":"codex","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-17T00:00:00Z"}}]}}'
elif [[ "$operation" == *"list --format json"* ]]; then
  echo list >> '{}'
  echo '[{{"pane_id":1,"tab_id":2,"window_id":3,"effective_title":"route"}}]'
elif [[ "$operation" == *"agent events"*"--after 100"* ]]; then
  echo 100 >> '{}'
  echo '{{"schema":"wakterm.agent-events.v1","status":"ok","requested_after_sequence":100,"oldest_available_sequence":1,"latest_sequence":102,"next_after_sequence":101,"events":[{{"sequence":101,"event_id":"event-101","kind":"input_accepted","agent_id":"agent-route","incarnation_id":"inc-route","turn_id":"turn-1"}}]}}'
elif [[ "$operation" == *"agent events"*"--after 101"* ]]; then
  echo 101 >> '{}'
  echo '{{"schema":"wakterm.agent-events.v1","status":"ok","requested_after_sequence":101,"oldest_available_sequence":1,"latest_sequence":102,"next_after_sequence":102,"events":[{{"sequence":102,"event_id":"event-102","kind":"turn_state_changed","agent_id":"agent-route","incarnation_id":"inc-route","turn_id":"turn-1","turn_state":"waiting_on_user"}}]}}'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
                log.display(),
                log.display(),
                log.display(),
                log.display(),
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);

        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let route = Route {
            id: RouteId::new(Uuid::new_v4()),
            title: "route".into(),
            channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
            agent: None,
        };
        store.save_route(route.clone(), 1).await.unwrap();
        store.initialize_event_cursor(100).await.unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["event_stream.v1".into()],
            directory.path().join("control.sock"),
        );

        assert_eq!(service.event_once().await.unwrap(), 2);
        assert_eq!(store.status().await.unwrap().event_cursor, Some(102));
        assert_eq!(fs::read_to_string(log).unwrap(), "100\n101\n");
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn separate_tabs_share_output_and_the_latest_output_agent_receives_input() {
        let directory = tempdir().unwrap();
        let binary = directory.path().join("wakterm-fake");
        let admission = directory.path().join("admission.txt");
        fs::write(
            &binary,
            format!(
                r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  echo '{{"schema":"wakterm.agent-api.v1","as_of_event_sequence":101,"agents":[{{"agent_id":"agent-first","incarnation_id":"inc-first","pane_id":1,"name":"first","harness":"codex","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-17T00:00:00Z"}},{{"agent_id":"agent-second","incarnation_id":"inc-second","pane_id":2,"name":"second","harness":"codex","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-17T00:00:00Z"}}]}}'
elif [[ "$operation" == *"list --format json"* ]]; then
  echo '[{{"pane_id":1,"tab_id":2,"window_id":3,"effective_title":"route"}},{{"pane_id":2,"tab_id":9,"window_id":4,"effective_title":"ROUTE"}}]'
elif [[ "$operation" == *"agent events"*"--after 100"* ]]; then
  echo '{{"schema":"wakterm.agent-events.v1","status":"ok","requested_after_sequence":100,"oldest_available_sequence":1,"latest_sequence":101,"next_after_sequence":101,"events":[{{"sequence":101,"event_id":"event-101","kind":"assistant_message","agent_id":"agent-second","incarnation_id":"inc-second","text":"second tab output"}}]}}'
elif [[ "$operation" == *"agent admit"* ]]; then
  cat >/dev/null
  echo "$operation" > '{}'
  echo '{{"schema":"wakterm.agent-api.v1","request_id":"00000000-0000-0000-0000-00000000007d","status":"accepted","definitive":true,"prompt_written":true,"agent_id":"agent-second","incarnation_id":"inc-second","detail":null}}'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
                admission.display(),
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);

        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let route = Route {
            id: RouteId::new(Uuid::new_v4()),
            title: "route".into(),
            channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
            agent: None,
        };
        store.save_route(route.clone(), 1).await.unwrap();
        store.initialize_event_cursor(100).await.unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["event_stream.v1".into()],
            directory.path().join("control.sock"),
        );

        assert_eq!(service.event_once().await.unwrap(), 1);
        assert_eq!(store.status().await.unwrap().event_cursor, Some(101));
        let output = store.pending_outbox().await.unwrap();
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].destination, "10");
        assert_eq!(output[0].body, "second tab output");
        assert_eq!(
            service.last_agents.read().await.get(&route.id),
            Some(&AgentBinding {
                agent_id: "agent-second".into(),
                incarnation_id: "inc-second".into(),
                harness: "codex".into(),
                pane_id: Some(2),
            })
        );
        store
            .accept_inbox(InboxItem {
                id: EffectId::new(Uuid::from_u128(125)),
                channel: ChannelKind::Telegram,
                external_id: "update-2".into(),
                destination: "10".into(),
                sender_id: Some("42".into()),
                sender: Some("Mihai".into()),
                reply_to_external_id: None,
                body: "continue the active work".into(),
                state: "pending".into(),
                created_at_ms: 2,
                receipt: None,
                proof: None,
                transcribed: false,
                admission_round: 0,
            })
            .await
            .unwrap();
        assert_eq!(service.inbox_once().await.unwrap(), 1);
        let admission = fs::read_to_string(admission).unwrap();
        assert!(admission.contains("agent-second --exact-agent-id --incarnation inc-second"));
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn terminal_worker_does_not_call_wakterm_without_return_work() {
        let directory = tempdir().unwrap();
        let log = directory.path().join("terminal.log");
        let binary = directory.path().join("wakterm-fake");
        fs::write(
            &binary,
            format!(
                "#!/bin/bash\nprintf '%s\\n' \"$*\" >> '{}'\nexit 9\n",
                log.display()
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["return_request_terminal_stream.v1".into()],
            directory.path().join("control.sock"),
        );

        assert_eq!(service.terminal_once().await.unwrap(), 0);
        assert!(!log.exists());
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn terminal_worker_defers_in_flight_work_then_skips_it_after_failure() {
        let directory = tempdir().unwrap();
        let binary = directory.path().join("wakterm-fake");
        let bad_id = WorkflowId::new(Uuid::from_u128(126));
        let good_id = WorkflowId::new(Uuid::from_u128(127));
        fs::write(
            &binary,
            format!(
                r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1"]}}'
elif [[ "$operation" == *"agent request watch"* ]]; then
  echo '{{"request_id":"{bad_id}","target_agent_id":"agent-target","state":"indeterminate","final_message":null,"detail":"registration was abandoned","terminal_event_sequence":69}}'
  echo '{{"request_id":"{good_id}","target_agent_id":"agent-target","state":"completed","final_message":"finished","detail":null,"terminal_event_sequence":70}}'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);

        let source = Route {
            id: RouteId::new(Uuid::from_u128(10)),
            title: "source".into(),
            channels: vec![ChannelBinding::Signal {
                group_id: "source-group".into(),
                allow_members: false,
                account: None,
                direct: false,
            }],
            agent: Some(AgentBinding {
                agent_id: "agent-source".into(),
                incarnation_id: "inc-source".into(),
                harness: "codex".into(),
                pane_id: Some(1),
            }),
        };
        let target = Route {
            id: RouteId::new(Uuid::from_u128(11)),
            title: "target".into(),
            channels: vec![ChannelBinding::Telegram { topic_id: 20 }],
            agent: Some(AgentBinding {
                agent_id: "agent-target".into(),
                incarnation_id: "inc-target".into(),
                harness: "codex".into(),
                pane_id: Some(2),
            }),
        };
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        store.save_route(source.clone(), 1).await.unwrap();
        store.save_route(target.clone(), 1).await.unwrap();
        store
            .set_metadata("wakterm_return_cursor".into(), "68".into())
            .await
            .unwrap();

        let faults = Arc::new(FaultInjector::default());
        faults.arm(FaultPoint::AfterAdmissionPrepared);
        let setup = OfflineService::with_faults(
            store.clone(),
            FakeWakterm::new(current_contract()),
            RecordingChannels::default(),
            faults,
        );
        setup.wakterm().script_receipts([AdmissionStatus::Accepted]);
        let command = |id| SendCommand {
            id,
            source: source.title.clone(),
            target: target.title.clone(),
            message: "do the work".into(),
            return_final: true,
            mode: SendMode::Idle,
            reply: false,
            timeout_ms: 0,
        };
        assert!(matches!(
            setup.submit(command(bad_id), &source, &target, 2).await,
            Err(ServiceError::Injected(FaultPoint::AfterAdmissionPrepared))
        ));
        assert!(
            setup
                .submit(command(good_id), &source, &target, 3)
                .await
                .unwrap()
                .submitted
        );
        drop(setup);

        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["return_request_terminal_stream.v1".into()],
            directory.path().join("control.sock"),
        );

        assert_eq!(service.terminal_once().await.unwrap(), 0);
        assert_eq!(
            store
                .get_metadata("wakterm_return_cursor".into())
                .await
                .unwrap()
                .as_deref(),
            Some("68")
        );
        let mut failed = store.get_workflow(bad_id).await.unwrap().unwrap();
        failed.workflow.transition(WorkflowState::Failed).unwrap();
        failed.updated_at_ms += 1;
        store
            .save_workflow(failed, WorkflowState::AdmissionPrepared)
            .await
            .unwrap();

        assert_eq!(service.terminal_once().await.unwrap(), 2);
        assert_eq!(
            store
                .get_metadata("wakterm_return_cursor".into())
                .await
                .unwrap()
                .as_deref(),
            Some("70")
        );
        assert!(store.get_return(bad_id).await.unwrap().is_none());
        assert!(store.get_return(good_id).await.unwrap().is_some());
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn an_owed_reply_is_reminded_once_per_turn_and_a_tagged_reply_reaches_the_sender() {
        let directory = tempdir().unwrap();
        let binary = directory.path().join("wakterm-fake");
        let admitted = directory.path().join("admitted.log");
        fs::write(
            &binary,
            format!(
                r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  printf '%s\n' '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  printf '%s\n' '{{"schema":"wakterm.agent-api.v1","as_of_event_sequence":10,"agents":[{{"agent_id":"agent-asker","incarnation_id":"inc-asker","pane_id":1,"name":"asker","harness":"claude","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-10-16T00:00:00Z"}},{{"agent_id":"agent-worker","incarnation_id":"inc-worker","pane_id":2,"name":"worker","harness":"claude","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-10-16T00:00:00Z"}}]}}'
elif [[ "$operation" == *"list --format json"* ]]; then
  printf '%s\n' '[{{"pane_id":1,"tab_id":1,"window_id":1,"effective_title":"asker"}},{{"pane_id":2,"tab_id":2,"window_id":1,"effective_title":"worker"}}]'
elif [[ "$operation" == *"agent admit"* ]]; then
  cat >> '{log}'
  request_id=""
  while (($#)); do
    if [[ "$1" == "--request-id" ]]; then request_id=$2; break; fi
    shift
  done
  printf '{{"schema":"wakterm.agent-api.v1","request_id":"%s","status":"accepted","definitive":true,"prompt_written":true,"agent_id":"agent-worker","incarnation_id":"inc-worker","detail":null}}\n' "$request_id"
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
                log = admitted.display()
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let route = |id: u128, title: &str, pane_id: u64| Route {
            id: RouteId::new(Uuid::from_u128(id)),
            title: title.into(),
            channels: vec![ChannelBinding::Telegram {
                topic_id: pane_id as i64,
            }],
            agent: None,
        };
        let asker = route(1, "asker", 1);
        let worker = route(2, "worker", 2);
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        store.save_route(asker.clone(), 1).await.unwrap();
        store.save_route(worker.clone(), 1).await.unwrap();
        store.initialize_event_cursor(100).await.unwrap();
        let request_id = WorkflowId::new(Uuid::from_u128(0x1a2b_3c4d_u128 << 96));
        let debt = ReplyDebt {
            request_id,
            source: "asker".into(),
            source_route_id: asker.id,
            source_agent: AgentBinding {
                agent_id: "agent-asker".into(),
                incarnation_id: "inc-asker".into(),
                harness: "claude".into(),
                pane_id: Some(1),
            },
            target: "worker".into(),
            target_route_id: worker.id,
            target_agent_id: "agent-worker".into(),
            summary: "run the trials".into(),
            after_sequence: 0,
            created_at_ms: 1,
            state: "open".into(),
            deferred_until_ms: None,
        };
        store.open_reply_debt(debt.clone()).await.unwrap();
        let workflows = Arc::new(OfflineService::new(
            store.clone(),
            FakeWakterm::new(current_contract()),
            RecordingChannels::default(),
        ));
        let service = ProductionService {
            store: store.clone(),
            wakterm: WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            channels: RealChannels::default(),
            workflows: workflows.clone(),
            health: SupervisorHandle::default(),
            capabilities: vec!["event_stream.v1".into()],
            control_socket: directory.path().join("control.sock"),
            started_at: Instant::now(),
            last_agents: tokio::sync::RwLock::new(HashMap::new()),
            route_changes: tokio::sync::Mutex::new(()),
            health_candidates: tokio::sync::Mutex::new(BTreeSet::new()),
            archives: ChatArchives::default(),
            feed_directory: None,
        };
        let event = |sequence: u64, kind: &str, turn: &str, extra: serde_json::Value| {
            let mut value = serde_json::json!({
                "sequence": sequence,
                "event_id": format!("event-{sequence}"),
                "kind": kind,
                "agent_id": "agent-worker",
                "incarnation_id": "inc-worker",
                "turn_id": turn,
                "observed_at": "2026-10-16T12:00:00Z",
            });
            for (key, field) in extra.as_object().unwrap() {
                value[key] = field.clone();
            }
            serde_json::from_value::<crate::wakterm::EventRecord>(value).unwrap()
        };
        let agents = vec![RouteAgent {
            route_id: worker.id,
            agent: AgentBinding {
                agent_id: "agent-worker".into(),
                incarnation_id: "inc-worker".into(),
                harness: "claude".into(),
                pane_id: Some(2),
            },
        }];
        // The request's turn ends with a progress note and no tag, long ago.
        store
            .ingest_agent_events(
                100,
                102,
                vec![
                    event(
                        101,
                        "turn_started",
                        "turn-1",
                        serde_json::json!({"input_sha256": "request"}),
                    ),
                    event(
                        102,
                        "turn_final",
                        "turn-1",
                        serde_json::json!({"outcome": "completed"}),
                    ),
                ],
                agents.clone(),
                3,
            )
            .await
            .unwrap();

        assert_eq!(service.replies_once().await.unwrap(), 1);
        let reminder = fs::read_to_string(&admitted).unwrap();
        assert!(reminder.starts_with("[Panetone reply reminder]"));
        assert!(reminder.contains("- request 1a2b3c4d from asker: \"run the trials\""));
        // The same turn is not reminded twice.
        assert_eq!(service.replies_once().await.unwrap(), 0);

        // The reminder's own turn ends without a reply: no further reminder.
        let reminder_hash = DeliveryProof::input_sha256(&reminder);
        store
            .ingest_agent_events(
                102,
                104,
                vec![
                    event(
                        103,
                        "turn_started",
                        "turn-2",
                        serde_json::json!({"input_sha256": reminder_hash}),
                    ),
                    event(
                        104,
                        "turn_final",
                        "turn-2",
                        serde_json::json!({"outcome": "completed"}),
                    ),
                ],
                agents.clone(),
                3,
            )
            .await
            .unwrap();
        assert_eq!(service.replies_once().await.unwrap(), 0);

        // A background task wakes the agent, which answers with a tag.
        store
            .ingest_agent_events(
                104,
                107,
                vec![
                    event(
                        105,
                        "turn_started",
                        "turn-3",
                        serde_json::json!({"input_sha256": "task"}),
                    ),
                    event(
                        106,
                        "assistant_message",
                        "turn-3",
                        serde_json::json!({"text": "All 23 trials passed.\n[panetone:reply]"}),
                    ),
                    event(
                        107,
                        "turn_final",
                        "turn-3",
                        serde_json::json!({"outcome": "completed"}),
                    ),
                ],
                agents.clone(),
                3,
            )
            .await
            .unwrap();
        // While the channel post that precedes the prompt fails, the reply
        // stays pending, and it is sent once the channel is back.
        workflows.channels().fail(ChannelKind::Telegram);
        assert_eq!(service.replies_once().await.unwrap(), 0);
        assert!(workflows.wakterm().calls().is_empty());
        workflows.channels().restore(ChannelKind::Telegram);
        assert_eq!(service.replies_once().await.unwrap(), 1);
        let calls = workflows.wakterm().calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].binding.agent_id, "agent-asker");
        assert!(calls[0].prompt.contains(&format!(
            "Reply to your request {request_id} (\"run the trials\"):\n\nAll 23 trials passed."
        )));
        assert!(store.open_reply_debts().await.unwrap().is_empty());
        assert_eq!(service.replies_once().await.unwrap(), 0);

        // One text under the tags of several requests goes out once, naming
        // them all, and a tag with no text is not sent.
        let several = [0x2a_u128, 0x3a, 0x4a].map(|id| WorkflowId::new(Uuid::from_u128(id << 120)));
        for (id, summary) in several.iter().zip(["build it", "test it", "ship it"]) {
            store
                .open_reply_debt(ReplyDebt {
                    request_id: *id,
                    summary: summary.into(),
                    ..debt.clone()
                })
                .await
                .unwrap();
        }
        let tag = |id: &WorkflowId| format!("[panetone:reply {}]", &id.to_string()[..8]);
        store
            .ingest_agent_events(
                107,
                109,
                vec![
                    event(
                        108,
                        "assistant_message",
                        "turn-4",
                        serde_json::json!({"text": tag(&several[2])}),
                    ),
                    event(
                        109,
                        "assistant_message",
                        "turn-4",
                        serde_json::json!({"text": format!(
                            "{}\n{}\n\nBuilt and tested.",
                            tag(&several[0]),
                            tag(&several[1])
                        )}),
                    ),
                ],
                agents,
                4,
            )
            .await
            .unwrap();
        assert_eq!(service.replies_once().await.unwrap(), 1);
        let calls = workflows.wakterm().calls();
        assert_eq!(calls.len(), 2);
        assert!(calls[1].prompt.contains(&format!(
            "Reply to your requests:\n- {} (\"build it\")\n- {} (\"test it\")\n\nBuilt and tested.",
            several[0], several[1]
        )));
        let owed = store.open_reply_debts().await.unwrap();
        assert_eq!(owed.len(), 1);
        assert_eq!(owed[0].request_id, several[2]);
        let unused = store
            .unreported_reply_tags("agent-worker".into())
            .await
            .unwrap();
        assert_eq!(unused.len(), 1);
        assert!(unused[0].body.contains("came with no text"));
        assert_eq!(service.replies_once().await.unwrap(), 0);
        drop(service);
        drop(workflows);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn the_feed_lists_posts_to_the_owners_channels_and_resumes_after_a_position() {
        use base64::Engine;
        let directory = tempdir().unwrap();
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let route = Route {
            id: RouteId::new(Uuid::new_v4()),
            title: "shamans".into(),
            channels: vec![
                ChannelBinding::Telegram { topic_id: 10 },
                ChannelBinding::TelegramGroup {
                    chat_id: -2001,
                    allow_members: true,
                },
            ],
            agent: None,
        };
        store.save_route(route.clone(), 1).await.unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                directory.path().join("wakterm-unused"),
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            Vec::new(),
            directory.path().join("control.sock"),
        )
        .with_feed_directory(directory.path().join("feed"));
        let post =
            |id: u128, route_id: Option<RouteId>, destination: &str, body: &str| OutboxItem {
                id: EffectId::new(Uuid::from_u128(id)),
                route_id,
                sender_harness: Some("claude".into()),
                source_agent: Some(AgentBinding {
                    agent_id: "agent-1".into(),
                    incarnation_id: "inc-1".into(),
                    harness: "claude".into(),
                    pane_id: Some(1),
                }),
                kind: ChannelKind::Telegram,
                destination: destination.into(),
                body: body.into(),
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
        let feed = |after: Option<i64>| {
            let service = &service;
            async move {
                let response = service
                    .handle_feed(Uuid::new_v4(), FeedParams { after, limit: None })
                    .await;
                assert!(response.ok, "{response:?}");
                response.result.unwrap()
            }
        };

        // A new reader starts after everything already posted.
        store
            .enqueue_outbox(None, post(1, Some(route.id), "10", "before the reader"), 1)
            .await
            .unwrap();
        let start = feed(None).await;
        assert_eq!(start["items"], json!([]));
        let start = start["next"].as_i64().unwrap();

        let mut with_file = post(2, Some(route.id), "10", "the chart");
        let bytes = b"\x89PNG fake";
        with_file
            .attachments
            .push(crate::domain::ChannelAttachment {
                file_name: "../chart.png".into(),
                media_type: "image/png".into(),
                size: bytes.len() as u64,
                sha256: "abc123".into(),
                data_base64: base64::engine::general_purpose::STANDARD.encode(bytes),
            });
        store.enqueue_outbox(None, with_file, 2).await.unwrap();
        // Posts to a group other people read are not the owner's own.
        store
            .enqueue_outbox(
                None,
                post(3, Some(route.id), "chat:-2001", "to the group"),
                3,
            )
            .await
            .unwrap();
        // Panetone's own notice has no agent, and one without a route is
        // matched to it by its channel.
        let mut notice = post(4, None, "10", "[waiting] a notice");
        notice.source_agent = None;
        store.enqueue_outbox(None, notice, 4).await.unwrap();

        // A send's delivery receipt, a question with buttons, and an agent's
        // text that merely looks like a receipt.
        let request = WorkflowId::new(Uuid::from_u128(77));
        let receipt_body = format!(
            "[queued] w3sim -> shamans\nRequest ID: {request}\ntarget is busy; delivery is durably queued"
        );
        store
            .enqueue_outbox(
                Some(request),
                post(5, Some(route.id), "10", &receipt_body),
                5,
            )
            .await
            .unwrap();
        let mut question = post(6, Some(route.id), "10", "Input needed");
        question.actions.push(OutboxAction {
            id: "wakap:0123456789abcdef01234567:allow_once".into(),
            label: "Allow once".into(),
        });
        store.enqueue_outbox(None, question, 6).await.unwrap();
        store
            .enqueue_outbox(None, post(7, Some(route.id), "10", &receipt_body), 7)
            .await
            .unwrap();

        let page = feed(Some(start)).await;
        let items = page["items"].as_array().unwrap();
        assert_eq!(items.len(), 5);
        assert_eq!(
            items
                .iter()
                .map(|item| item["kind"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["agent", "notice", "request", "question", "agent"]
        );
        assert_eq!(items[2]["request_id"], request.to_string());
        assert_eq!(items[2]["state"], "queued");
        assert_eq!(items[4]["request_id"], json!(null));
        assert_eq!(items[0]["text"], "the chart");
        assert_eq!(items[0]["route"], "shamans");
        assert_eq!(items[0]["from"]["harness"], "claude");
        assert_eq!(items[0]["time_ms"], 2);
        let path = items[0]["attachments"][0]["path"].as_str().unwrap();
        assert_eq!(
            Path::new(path),
            directory.path().join("feed/abc123/chart.png")
        );
        assert_eq!(fs::read(path).unwrap(), bytes);
        assert_eq!(items[1]["text"], "[waiting] a notice");
        assert_eq!(items[1]["route"], "shamans");
        assert!(items[0]["seq"].as_i64() < items[1]["seq"].as_i64());

        // Resuming from the last position read repeats nothing.
        let next = page["next"].as_i64().unwrap();
        assert_eq!(next, items[4]["seq"].as_i64().unwrap());
        assert_eq!(feed(Some(next)).await["items"], json!([]));
        // Position 0 replays every post to the owner's channels.
        assert_eq!(feed(Some(0)).await["items"].as_array().unwrap().len(), 6);

        // A message split into parts for Telegram is one line, whole, at its
        // last part, even with another post queued between its parts.
        let long = "word ".repeat(1_000);
        let parts = crate::domain::chunk_outbox(post(8, Some(route.id), "10", &long));
        assert_eq!(parts.len(), 2);
        store
            .enqueue_outbox(None, parts[0].clone(), 8)
            .await
            .unwrap();
        store
            .enqueue_outbox(None, post(9, Some(route.id), "10", "between"), 9)
            .await
            .unwrap();
        store
            .enqueue_outbox(None, parts[1].clone(), 10)
            .await
            .unwrap();
        let page = feed(Some(next)).await;
        let items = page["items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["text"], "between");
        assert_eq!(items[1]["text"], long.as_str());
        assert_eq!(items[1]["id"], Uuid::from_u128(8).to_string());
        assert_eq!(items[1]["time_ms"], 8);
        assert!(items[0]["seq"].as_i64() < items[1]["seq"].as_i64());
        // Resuming after the post between the parts still gives it whole.
        let resumed = feed(items[0]["seq"].as_i64()).await;
        assert_eq!(resumed["items"][0]["text"], long.as_str());
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn the_owner_says_something_from_a_local_client_as_if_typed_in_the_topic() {
        let directory = tempdir().unwrap();
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let route = Route {
            id: RouteId::new(Uuid::new_v4()),
            title: "revng".into(),
            channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
            agent: None,
        };
        store.save_route(route.clone(), 1).await.unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                directory.path().join("wakterm-unused"),
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            Vec::new(),
            directory.path().join("control.sock"),
        );
        let start = service
            .handle_feed(Uuid::new_v4(), FeedParams::default())
            .await
            .result
            .unwrap()["next"]
            .as_i64();
        let say = || SayParams {
            title: "revng".into(),
            body: "how far did the lift get?\n".into(),
            id: Some(Uuid::from_u128(5)),
            via: Some("gear".into()),
        };

        let said = service.handle_say(Uuid::new_v4(), say()).await;
        assert!(said.ok, "{said:?}");
        let request_id = said.result.as_ref().unwrap()["request_id"].clone();
        // Delivered like a message the owner typed in the route's topic.
        let pending = store.pending_inbox().await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id.to_string(), request_id.as_str().unwrap());
        assert_eq!(pending[0].channel, ChannelKind::Telegram);
        assert_eq!(pending[0].destination, "10");
        assert_eq!(pending[0].body, "how far did the lift get?");
        // Copied into the topic, and listed in the feed as the owner's.
        let outbox = store.pending_outbox().await.unwrap();
        assert_eq!(outbox.len(), 1);
        assert_eq!(outbox[0].body, "[via gear] how far did the lift get?");
        let feed = service
            .handle_feed(
                Uuid::new_v4(),
                FeedParams {
                    after: start,
                    limit: None,
                },
            )
            .await
            .result
            .unwrap();
        assert_eq!(feed["items"][0]["kind"], "owner");
        assert_eq!(feed["items"][0]["request_id"], request_id);
        assert_eq!(feed["items"][0]["via"], "gear");
        assert_eq!(feed["items"][0]["route"], "revng");

        // A retry under the same ID sends nothing again.
        let again = service.handle_say(Uuid::new_v4(), say()).await;
        assert_eq!(again.result.unwrap()["already_sent"], true);
        assert_eq!(store.pending_inbox().await.unwrap().len(), 1);
        assert_eq!(store.pending_outbox().await.unwrap().len(), 1);
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_service_notice_reaches_the_owner_once_without_an_agent() {
        let directory = tempdir().unwrap();
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let shared = ChannelBinding::TelegramGroup {
            chat_id: -2001,
            allow_members: true,
        };
        for (title, channels) in [
            (
                "switcher",
                vec![shared.clone(), ChannelBinding::Telegram { topic_id: 10 }],
            ),
            ("group-only", vec![shared]),
        ] {
            store
                .save_route(
                    Route {
                        id: RouteId::new(Uuid::new_v4()),
                        title: title.into(),
                        channels,
                        agent: None,
                    },
                    1,
                )
                .await
                .unwrap();
        }
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                directory.path().join("wakterm-unused"),
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            Vec::new(),
            directory.path().join("control.sock"),
        );
        let notice = |title: &str, id: u128| NotifyParams {
            title: title.into(),
            body: "Open https://auth.example/device and enter ABCD-1234\n".into(),
            id: Some(Uuid::from_u128(id)),
            from: Some("switcher".into()),
        };

        let posted = service
            .handle_notify(Uuid::new_v4(), notice("switcher", 1))
            .await;
        assert!(posted.ok, "{posted:?}");
        // The owner's topic, never the shared group, and no agent is involved.
        let outbox = store.pending_outbox().await.unwrap();
        assert_eq!(outbox.len(), 1);
        assert_eq!(outbox[0].kind, ChannelKind::Telegram);
        assert_eq!(outbox[0].destination, "10");
        assert_eq!(
            outbox[0].body,
            "[switcher] Open https://auth.example/device and enter ABCD-1234"
        );
        assert!(outbox[0].source_agent.is_none());

        // A retry under the same ID posts nothing again.
        let again = service
            .handle_notify(Uuid::new_v4(), notice("switcher", 1))
            .await;
        assert_eq!(again.result.unwrap()["already_posted"], true);
        assert_eq!(store.pending_outbox().await.unwrap().len(), 1);

        let refused = service
            .handle_notify(Uuid::new_v4(), notice("group-only", 2))
            .await;
        assert_eq!(refused.error.unwrap().code, "route_unavailable");
        let missing = service
            .handle_notify(Uuid::new_v4(), notice("nowhere", 3))
            .await;
        assert_eq!(missing.error.unwrap().code, "route_not_found");
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn an_endchat_profile_creates_the_route_it_serves() {
        let directory = tempdir().unwrap();
        let binary = directory.path().join("wakterm-fake");
        // Wakterm has no agent for the route.
        fs::write(
            &binary,
            r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","as_of_event_sequence":10,"agents":[]}'
elif [[ "$operation" == *"list --format json"* ]]; then
  printf '%s\n' '[]'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let profile = directory.path().join("shamans");
        fs::create_dir_all(profile.join("main")).unwrap();
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        store.initialize_event_cursor(10).await.unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["event_stream.v1".into()],
            directory.path().join("control.sock"),
        );
        let params = |endchat_profile: Option<String>| RouteEnsureParams {
            title: "shamans".into(),
            telegram_topic_id: Some(60),
            telegram_group_chat_id: Some(-5530242512),
            telegram_allow_members: true,
            signal_group_id: None,
            signal_allow_members: false,
            signal_account: None,
            signal_direct: false,
            endchat_profile,
            transcribe: None,
        };

        // Without a profile, a new route still needs a live agent.
        let refused = service
            .handle_route_ensure(Uuid::new_v4(), params(None))
            .await;
        assert_eq!(refused.error.unwrap().code, "route_unavailable");
        assert!(store.list_routes().await.unwrap().is_empty());

        let created = service
            .handle_route_ensure(
                Uuid::new_v4(),
                params(Some(profile.to_str().unwrap().to_owned())),
            )
            .await;
        assert!(created.ok, "{created:?}");
        let routes = store.list_routes().await.unwrap();
        assert_eq!(routes.len(), 1);
        assert_eq!(
            routes[0].channels,
            [
                ChannelBinding::Telegram { topic_id: 60 },
                ChannelBinding::TelegramGroup {
                    chat_id: -5530242512,
                    allow_members: true,
                },
            ]
        );
        assert_eq!(
            service
                .endchat_profiles()
                .await
                .unwrap()
                .get(&routes[0].id.to_string())
                .map(String::as_str),
            profile.to_str()
        );
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn an_endchat_profile_serves_its_route_in_and_out() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let directory = tempdir().unwrap();
        let binary = directory.path().join("wakterm-fake");
        // Wakterm has no agent for the route.
        fs::write(
            &binary,
            r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","as_of_event_sequence":10,"agents":[]}'
elif [[ "$operation" == *"list --format json"* ]]; then
  printf '%s\n' '[]'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let profile = directory.path().join("profile");
        fs::create_dir_all(profile.join("main")).unwrap();
        let log = profile.join("main/2026-10-19.jsonl");
        fs::write(&log, "").unwrap();
        let listener = tokio::net::UnixListener::bind(profile.join("control.sock")).unwrap();
        let said = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let server_said = said.clone();
        let _server = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (reader, mut writer) = stream.into_split();
                let mut line = String::new();
                tokio::io::BufReader::new(reader)
                    .read_line(&mut line)
                    .await
                    .unwrap();
                let request: serde_json::Value = serde_json::from_str(&line).unwrap();
                assert_eq!(request["cmd"], "say");
                server_said
                    .lock()
                    .unwrap()
                    .push(request["text"].as_str().unwrap().to_owned());
                writer
                    .write_all(b"{\"event\":\"accepted\",\"i\":0}\n")
                    .await
                    .unwrap();
            }
        });

        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        let route = Route {
            id: RouteId::new(Uuid::from_u128(500)),
            title: "debate".into(),
            channels: vec![ChannelBinding::Telegram { topic_id: 50 }],
            agent: None,
        };
        store.save_route(route.clone(), 1).await.unwrap();
        store.initialize_event_cursor(10).await.unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["event_stream.v1".into()],
            directory.path().join("control.sock"),
        );
        service
            .set_endchat_profile(route.id, profile.to_str().unwrap())
            .await
            .unwrap();

        // A chat message reaches the profile through its control socket.
        store
            .accept_inbox(InboxItem {
                id: EffectId::new(Uuid::from_u128(501)),
                channel: ChannelKind::Telegram,
                external_id: "update-1".into(),
                destination: "50".into(),
                sender_id: Some("42".into()),
                sender: Some("Mihai".into()),
                reply_to_external_id: None,
                body: "who won?".into(),
                state: "pending".into(),
                created_at_ms: now_ms(),
                receipt: None,
                proof: None,
                transcribed: false,
                admission_round: 0,
            })
            .await
            .unwrap();
        assert_eq!(service.inbox_once().await.unwrap(), 1);
        assert_eq!(*said.lock().unwrap(), ["who won?"]);
        assert_eq!(store.status().await.unwrap().pending_inbox, 0);

        // The first read starts at the end of the log; replies after it are
        // posted, and the no-reply token is honored.
        assert_eq!(service.endchat_once().await.unwrap(), 0);
        let record = |i: u64, kind: &str, text: &str| {
            format!(
                "{}\n",
                serde_json::json!({"i": i, "kind": kind, "text": text, "size": 1,
                    "date": "2026-10-19T12:00:00Z", "run": "r1"})
            )
        };
        // A date after now, so the messages are never taken for history.
        let now = "2099-01-01T00:00:00Z";
        let mut text = fs::read_to_string(&log).unwrap();
        text.push_str(&record(0, "user", "who won?").replace("2026-10-19T12:00:00Z", now));
        text.push_str(&record(1, "agent", "Andrew did.").replace("2026-10-19T12:00:00Z", now));
        text.push_str(
            &record(2, "agent", "<panetone:no-reply>").replace("2026-10-19T12:00:00Z", now),
        );
        fs::write(&log, text).unwrap();
        assert_eq!(service.endchat_once().await.unwrap(), 1);
        let posts = store.pending_outbox().await.unwrap();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].body, "Andrew did.");
        assert_eq!(posts[0].destination, "50");
        assert_eq!(service.endchat_once().await.unwrap(), 0);

        // A request that owes a reply, whose turn ends without one, draws a
        // reminder through the same socket.
        let agent = crate::endchat::binding(profile.to_str().unwrap());
        store
            .open_reply_debt(ReplyDebt {
                request_id: WorkflowId::new(Uuid::from_u128(0x2b2b_2b2b_u128 << 96)),
                source: "asker".into(),
                source_route_id: RouteId::new(Uuid::from_u128(9)),
                source_agent: agent.clone(),
                target: "debate".into(),
                target_route_id: route.id,
                target_agent_id: agent.agent_id.clone(),
                summary: "check the sources".into(),
                after_sequence: 0,
                created_at_ms: 1,
                state: "open".into(),
                deferred_until_ms: None,
            })
            .await
            .unwrap();
        let mut text = fs::read_to_string(&log).unwrap();
        text.push_str(&record(3, "user", "check the sources").replace("2026-10-19T12:00:00Z", now));
        text.push_str(&record(4, "agent", "On it.").replace("2026-10-19T12:00:00Z", now));
        fs::write(&log, text).unwrap();
        fs::write(
            profile.join("turns.jsonl"),
            "{\"end\": 5, \"ok\": true, \"date\": \"2099-01-01T00:00:00Z\"}\n",
        )
        .unwrap();
        service.endchat_once().await.unwrap();
        let turn = store
            .last_turn_end(agent.agent_id.clone(), 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn.turn_id, "endchat-3@2099-01-01T00:00:00Z");
        assert!(!turn.superseded && !turn.started_by_reminder);
        drop(service);
        store.shutdown().await.unwrap();
    }

    /// A service whose fake Wakterm runs one agent per harness, all titled
    /// `game`, and logs each admitted prompt to `admitted.log`.
    async fn room_fixture(
        directory: &std::path::Path,
        harnesses: &[&str],
    ) -> (ProductionService, StoreHandle, Route, std::path::PathBuf) {
        let tabs = harnesses
            .iter()
            .map(|harness| (*harness, "game"))
            .collect::<Vec<_>>();
        room_fixture_in_tabs(directory, &tabs).await
    }

    /// [`room_fixture`] with each agent, given by harness, in a tab of the
    /// given title; agent `agent-HARNESS` is named `TITLE_HARNESS`.
    async fn room_fixture_in_tabs(
        directory: &std::path::Path,
        tabs: &[(&str, &str)],
    ) -> (ProductionService, StoreHandle, Route, std::path::PathBuf) {
        let binary = directory.join("wakterm-fake");
        let admitted = directory.join("admitted.log");
        fs::write(
            &binary,
            format!(
                r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  printf '%s\n' '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  catalog='{catalog}'
  for busy in '{log}'.busy-*; do
    [[ -e "$busy" ]] || continue
    agent=${{busy##*.busy-}}
    catalog=$(printf '%s' "$catalog" | sed -E "s/(\"agent_id\":\"$agent\"[^}}]*\"turn_state\":\")waiting_on_user/\1waiting_on_agent/")
  done
  printf '%s\n' "$catalog"
elif [[ "$operation" == *"list --format json"* ]]; then
  printf '%s\n' '{panes}'
elif [[ "$operation" == *"agent admit"* ]]; then
  agent=$(printf '%s\n' "$@" | grep -m1 '^agent-')
  request_id=""
  while (($#)); do
    if [[ "$1" == "--request-id" ]]; then request_id=$2; break; fi
    shift
  done
  incarnation=inc-${{agent#agent-}}
  if [[ -e '{log}.busy-'"$agent" || -e '{log}.refuse-'"$agent" ]]; then
    echo "$agent" >> '{log}.refused'
    printf '{{"schema":"wakterm.agent-api.v1","request_id":"%s","status":"busy","definitive":true,"prompt_written":false,"agent_id":"%s","incarnation_id":"%s","detail":"busy"}}\n' "$request_id" "$agent" "$incarnation"
    exit 0
  fi
  {{ echo "== $agent"; cat; echo; }} >> '{log}'
  echo "$agent $request_id" >> '{log}.requests'
  printf '{{"schema":"wakterm.agent-api.v1","request_id":"%s","status":"accepted","definitive":true,"prompt_written":true,"agent_id":"%s","incarnation_id":"%s","detail":null}}\n' "$request_id" "$agent" "$incarnation"
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
                log = admitted.display(),
                catalog = json!({
                    "schema": "wakterm.agent-api.v1",
                    "as_of_event_sequence": 10,
                    "agents": tabs.iter().enumerate().map(|(index, (harness, title))| json!({
                        "agent_id": format!("agent-{harness}"),
                        "incarnation_id": format!("inc-{harness}"),
                        "pane_id": index + 1,
                        "name": format!("{title}_{harness}"),
                        "harness": harness,
                        "status": "idle",
                        "turn_state": "waiting_on_user",
                        "alive": true,
                        "observed_at": "2026-10-20T00:00:00Z",
                    })).collect::<Vec<_>>(),
                }),
                panes = json!(tabs.iter().enumerate().map(|(index, (_, title))| json!({
                    "pane_id": index + 1,
                    "tab_id": index + 1,
                    "window_id": 1,
                    "effective_title": title,
                })).collect::<Vec<_>>()),
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let store = StoreHandle::open(directory.join("state.sqlite3")).unwrap();
        let route = Route {
            id: RouteId::new(Uuid::from_u128(700)),
            title: "game".into(),
            channels: vec![ChannelBinding::Telegram { topic_id: 70 }],
            agent: None,
        };
        store.save_route(route.clone(), 1).await.unwrap();
        store.initialize_event_cursor(100).await.unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(binary, directory.join("mux.sock"), Duration::from_secs(2)),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["event_stream.v1".into()],
            directory.join("control.sock"),
        );
        (service, store, route, admitted)
    }

    #[tokio::test]
    async fn an_agent_alone_with_one_person_gets_plain_messages() {
        let directory = tempdir().unwrap();
        let (service, store, _route, admitted) = room_fixture(directory.path(), &["claude"]).await;
        service
            .handle_room("room.open", &json!({"title": "game"}))
            .await
            .unwrap();
        service
            .handle_room(
                "room.say",
                &json!({"title": "game", "name": "Mihai", "text": "what did I decide?"}),
            )
            .await
            .unwrap();
        assert_eq!(service.rooms_once().await.unwrap(), 1);
        assert_eq!(
            fs::read_to_string(&admitted).unwrap(),
            "== agent-claude\nwhat did I decide?\n"
        );

        // A second person makes speakers worth naming.
        fs::write(&admitted, "").unwrap();
        service
            .handle_room(
                "room.say",
                &json!({"title": "game", "name": "Andrew", "text": "and what did I decide?"}),
            )
            .await
            .unwrap();
        assert_eq!(service.rooms_once().await.unwrap(), 1);
        assert_eq!(
            fs::read_to_string(&admitted).unwrap(),
            "== agent-claude\nAndrew says: and what did I decide?\n"
        );
        drop(service);
        store.shutdown().await.unwrap();
    }

    /// The prompts the fake Wakterm admitted, by agent, in order.
    fn admitted_prompts(log: &std::path::Path) -> Vec<(String, String)> {
        fs::read_to_string(log)
            .unwrap()
            .split("== ")
            .skip(1)
            .map(|entry| {
                let (agent, prompt) = entry.split_once('\n').unwrap();
                (agent.to_owned(), prompt.trim_end_matches('\n').to_owned())
            })
            .collect()
    }

    fn room_event(
        sequence: u64,
        kind: &str,
        agent: &str,
        turn: &str,
        extra: serde_json::Value,
    ) -> crate::wakterm::EventRecord {
        let mut event = json!({
            "sequence": sequence,
            "event_id": format!("event-{sequence}"),
            "kind": kind,
            "agent_id": format!("agent-{agent}"),
            "incarnation_id": format!("inc-{agent}"),
            "turn_id": turn,
            "observed_at": "2099-01-01T00:00:00Z",
        });
        event
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(event).unwrap()
    }

    #[tokio::test]
    async fn member_routes_share_a_room_and_keep_their_own_chats() {
        let directory = tempdir().unwrap();
        let (service, store, _game, admitted) = room_fixture_in_tabs(
            directory.path(),
            &[("claude", "alpha"), ("agy", "beta"), ("codex", "gamma")],
        )
        .await;
        let route = |id: u128, title: &str, topic_id: i64| Route {
            id: RouteId::new(Uuid::from_u128(id)),
            title: title.into(),
            channels: vec![ChannelBinding::Telegram { topic_id }],
            agent: None,
        };
        let routes = [
            route(701, "alpha", 71),
            route(702, "beta", 72),
            route(703, "gamma", 73),
            route(710, "trio", 79),
        ];
        for route in &routes {
            store.save_route(route.clone(), 1).await.unwrap();
        }

        // gamma is not a member, so its agent hears nothing.
        let opened = service
            .handle_room(
                "room.open",
                &json!({"title": "trio", "members": ["alpha", "beta"]}),
            )
            .await
            .unwrap();
        let names = opened["members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|member| member["name"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(names, ["alpha", "beta"]);
        let refused = service
            .handle_room("room.open", &json!({"title": "game", "members": ["alpha"]}))
            .await
            .unwrap_err();
        assert!(
            refused.contains("already a member of room trio"),
            "{refused}"
        );

        // beta is busy with its own work: its copy waits for the turn to end
        // instead of being steered into it, without asking Wakterm meanwhile.
        let marker =
            |name: &str| std::path::PathBuf::from(format!("{}.{name}", admitted.display()));
        let busy = marker("busy-agent-agy");
        fs::write(&busy, "").unwrap();
        service
            .handle_room(
                "room.say",
                &json!({"title": "trio", "name": "Mihai", "text": "plan the release"}),
            )
            .await
            .unwrap();
        assert_eq!(service.rooms_once().await.unwrap(), 1);
        assert_eq!(service.rooms_once().await.unwrap(), 0);
        assert!(!marker("refused").exists());
        // beta starts a turn after the snapshot showed it idle: Wakterm
        // refuses, and the message still waits.
        fs::remove_file(&busy).unwrap();
        let refuse = marker("refuse-agent-agy");
        fs::write(&refuse, "").unwrap();
        assert_eq!(service.rooms_once().await.unwrap(), 0);
        assert_eq!(
            fs::read_to_string(marker("refused")).unwrap(),
            "agent-agy\n"
        );
        fs::remove_file(&refuse).unwrap();
        assert_eq!(service.rooms_once().await.unwrap(), 1);
        let prompts = admitted_prompts(&admitted);
        assert_eq!(
            prompts
                .iter()
                .map(|(agent, _)| agent.as_str())
                .collect::<Vec<_>>(),
            ["agent-claude", "agent-agy"]
        );
        for (_, prompt) in &prompts {
            assert!(prompt.contains("[Panetone room trio]"), "{prompt}");
            assert!(
                prompt.contains("put [panetone:room] on its own line"),
                "{prompt}"
            );
            assert!(prompt.ends_with("Mihai says: plan the release"), "{prompt}");
        }
        let hash = |text: &str| DeliveryProof::input_sha256(text);

        let live = service.live_routes().await.unwrap();
        let agents = project_live_routes(&routes, &live).unwrap();
        let final_of = |sequence, agent, turn, text: &str| {
            room_event(
                sequence,
                "turn_final",
                agent,
                turn,
                json!({"outcome": "completed", "text": text}),
            )
        };
        let events = vec![
            // alpha's room turn: its notes stay on its route, and its final
            // message joins the room when the turn ends.
            room_event(
                101,
                "turn_started",
                "claude",
                "t1",
                json!({"input_sha256": hash(&prompts[0].1)}),
            ),
            room_event(
                102,
                "assistant_message",
                "claude",
                "t1",
                json!({"text": "Checking the calendar."}),
            ),
            room_event(
                103,
                "assistant_message",
                "claude",
                "t1",
                json!({"text": "Ship Friday?"}),
            ),
            final_of(104, "claude", "t1", "Ship Friday?"),
            // beta's room turn started once its work turn ended.
            room_event(
                105,
                "turn_started",
                "agy",
                "t2",
                json!({"input_sha256": hash(&prompts[1].1)}),
            ),
            room_event(
                106,
                "assistant_message",
                "agy",
                "t2",
                json!({"text": "Friday works."}),
            ),
            final_of(107, "agy", "t2", "Friday works."),
            // alpha's private turn stays in alpha's own chat, except a message
            // marked for the room, which joins at once.
            room_event(
                108,
                "turn_started",
                "claude",
                "t3",
                json!({"input_sha256": hash("private question")}),
            ),
            room_event(
                109,
                "assistant_message",
                "claude",
                "t3",
                json!({"text": "private answer"}),
            ),
            room_event(
                110,
                "assistant_message",
                "claude",
                "t3",
                json!({"text": "Build passed.\n\n[panetone:room]"}),
            ),
            final_of(111, "claude", "t3", "Build passed.\n\n[panetone:room]"),
            // Room input accepted into a turn something else started does not
            // make it a room turn.
            room_event(
                112,
                "turn_started",
                "agy",
                "t4",
                json!({"input_sha256": hash("own work")}),
            ),
            room_event(
                113,
                "input_accepted",
                "agy",
                "t4",
                json!({"input_sha256": hash(&prompts[1].1)}),
            ),
            room_event(
                114,
                "assistant_message",
                "agy",
                "t4",
                json!({"text": "benchmark queued"}),
            ),
            final_of(115, "agy", "t4", "benchmark queued"),
            // A room turn answered with nothing to add posts nothing.
            room_event(
                116,
                "turn_started",
                "claude",
                "t5",
                json!({"input_sha256": hash(&prompts[0].1)}),
            ),
            room_event(
                117,
                "assistant_message",
                "claude",
                "t5",
                json!({"text": "<panetone:no-reply>"}),
            ),
            final_of(118, "claude", "t5", "<panetone:no-reply>"),
        ];
        store
            .ingest_agent_events(100, 118, events, agents, now_ms())
            .await
            .unwrap();

        let transcript = service
            .handle_room("room.poll", &json!({"title": "trio", "after": 0}))
            .await
            .unwrap();
        let lines = transcript["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| {
                format!(
                    "{}: {}",
                    message["name"].as_str().unwrap(),
                    message["text"].as_str().unwrap()
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            lines,
            [
                "Mihai: plan the release",
                "alpha: Ship Friday?",
                "beta: Friday works.",
                "alpha: Build passed.",
            ]
        );

        // Each member's own topic shows all its output, without the marker;
        // the room's topic shows the room under the speakers' names.
        let posts = store
            .pending_outbox()
            .await
            .unwrap()
            .into_iter()
            .map(|item| (item.destination, item.body))
            .collect::<Vec<_>>();
        let topic = |topic: &str| {
            posts
                .iter()
                .filter(|(destination, _)| destination == topic)
                .map(|(_, body)| body.as_str())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            topic("71"),
            [
                "Checking the calendar.",
                "Ship Friday?",
                "private answer",
                "Build passed."
            ]
        );
        assert_eq!(topic("72"), ["Friday works.", "benchmark queued"]);
        assert_eq!(
            topic("79"),
            [
                "Mihai: plan the release",
                "alpha: Ship Friday?",
                "beta: Friday works.",
                "alpha: Build passed.",
            ]
        );

        // Each agent hears the other member's room messages and nothing
        // private, everything waiting for it in one prompt.
        fs::write(&admitted, "").unwrap();
        assert_eq!(service.rooms_once().await.unwrap(), 3);
        let prompts = admitted_prompts(&admitted);
        let heard = prompts
            .iter()
            .map(|(agent, prompt)| format!("{agent} {prompt}"))
            .collect::<Vec<_>>();
        assert_eq!(
            heard,
            [
                "agent-agy 2 room messages since your last turn, oldest first:\n\nalpha says: Ship Friday?\n\nalpha says: Build passed.",
                "agent-claude beta says: Friday works.",
            ]
        );

        // The turn a batch starts is a room turn: its answer joins the room.
        let batch = &prompts[0].1;
        store
            .ingest_agent_events(
                118,
                121,
                vec![
                    room_event(
                        119,
                        "turn_started",
                        "agy",
                        "t6",
                        json!({"input_sha256": hash(batch)}),
                    ),
                    room_event(
                        120,
                        "assistant_message",
                        "agy",
                        "t6",
                        json!({"text": "Friday, after the build."}),
                    ),
                    final_of(121, "agy", "t6", "Friday, after the build."),
                ],
                project_live_routes(&routes, &service.live_routes().await.unwrap()).unwrap(),
                now_ms(),
            )
            .await
            .unwrap();
        let last = service
            .handle_room("room.poll", &json!({"title": "trio", "after": 0}))
            .await
            .unwrap()["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["text"]
            .clone();
        assert_eq!(last, "Friday, after the build.");

        // Pausing keeps the members.
        service
            .handle_room("room.set", &json!({"title": "trio", "paused": true}))
            .await
            .unwrap();
        let rooms = store.rooms().await.unwrap();
        assert_eq!(rooms[&routes[3].id.to_string()].members.len(), 2);
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_codex_member_joins_from_turns_a_room_message_started() {
        let directory = tempdir().unwrap();
        let (service, store, _game, admitted) =
            room_fixture_in_tabs(directory.path(), &[("claude", "alpha"), ("codex", "gamma")])
                .await;
        let route = |id: u128, title: &str, topic_id: i64| Route {
            id: RouteId::new(Uuid::from_u128(id)),
            title: title.into(),
            channels: vec![ChannelBinding::Telegram { topic_id }],
            agent: None,
        };
        let routes = [
            route(701, "alpha", 71),
            route(703, "gamma", 73),
            route(710, "duo", 79),
        ];
        for route in &routes {
            store.save_route(route.clone(), 1).await.unwrap();
        }
        service
            .handle_room(
                "room.open",
                &json!({"title": "duo", "members": ["alpha", "gamma"]}),
            )
            .await
            .unwrap();
        service
            .handle_room(
                "room.say",
                &json!({"title": "duo", "name": "Mihai", "text": "which PR first?"}),
            )
            .await
            .unwrap();
        assert_eq!(service.rooms_once().await.unwrap(), 2);
        let prompt = admitted_prompts(&admitted)
            .into_iter()
            .find(|(agent, _)| agent == "agent-codex")
            .unwrap()
            .1;
        let hash = |text: &str| DeliveryProof::input_sha256(text);
        let live = service.live_routes().await.unwrap();
        let agents = project_live_routes(&routes, &live).unwrap();
        // Codex records a turn's input on the input_accepted after its start.
        // The turns share one ID here to check that each is judged by its own
        // latest start.
        let events = vec![
            room_event(101, "turn_started", "codex", "t1", json!({})),
            room_event(
                102,
                "input_accepted",
                "codex",
                "t1",
                json!({"input_sha256": hash(&prompt)}),
            ),
            room_event(
                103,
                "assistant_message",
                "codex",
                "t1",
                json!({"text": "The tools PR."}),
            ),
            room_event(
                104,
                "turn_final",
                "codex",
                "t1",
                json!({"outcome": "completed", "text": "The tools PR."}),
            ),
            room_event(105, "turn_started", "codex", "t1", json!({})),
            room_event(
                106,
                "input_accepted",
                "codex",
                "t1",
                json!({"input_sha256": hash("job finished")}),
            ),
            room_event(
                107,
                "assistant_message",
                "codex",
                "t1",
                json!({"text": "noted the job"}),
            ),
            // Room input after a work input does not make a work turn a room turn.
            room_event(
                108,
                "input_accepted",
                "codex",
                "t1",
                json!({"input_sha256": hash(&prompt)}),
            ),
            room_event(
                109,
                "assistant_message",
                "codex",
                "t1",
                json!({"text": "still working"}),
            ),
            room_event(
                110,
                "turn_final",
                "codex",
                "t1",
                json!({"outcome": "completed", "text": "still working"}),
            ),
        ];
        store
            .ingest_agent_events(100, 110, events, agents, now_ms())
            .await
            .unwrap();
        let transcript = service
            .handle_room("room.poll", &json!({"title": "duo", "after": 0}))
            .await
            .unwrap();
        let lines = transcript["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| {
                format!(
                    "{}: {}",
                    message["name"].as_str().unwrap(),
                    message["text"].as_str().unwrap()
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(lines, ["Mihai: which PR first?", "gamma: The tools PR."]);
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_long_backlog_reaches_an_agent_as_its_newest_messages() {
        let directory = tempdir().unwrap();
        let (service, store, _route, admitted) =
            room_fixture(directory.path(), &["claude", "agy"]).await;
        service
            .handle_room("room.open", &json!({"title": "game"}))
            .await
            .unwrap();
        for index in 1..=4 {
            let text = format!("message {index} {}", "x".repeat(10_000));
            service
                .handle_room(
                    "room.say",
                    &json!({"title": "game", "name": "Mihai", "text": text}),
                )
                .await
                .unwrap();
        }
        // Two of the four fit in a prompt, for each of the two agents.
        assert_eq!(service.rooms_once().await.unwrap(), 4);
        for (_, prompt) in admitted_prompts(&admitted) {
            assert!(
                prompt.contains("2 room messages since your last turn, oldest first; 2 earlier ones are left out:"),
                "{}",
                &prompt[..200]
            );
            assert!(!prompt.contains("message 2 "));
            assert!(prompt.contains("message 3 ") && prompt.contains("message 4 "));
        }
        // The left-out messages are not offered again.
        assert_eq!(service.rooms_once().await.unwrap(), 0);
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_room_turn_is_recognized_by_the_request_wakterm_names() {
        let directory = tempdir().unwrap();
        let (service, store, _game, admitted) =
            room_fixture_in_tabs(directory.path(), &[("claude", "alpha"), ("codex", "gamma")])
                .await;
        let route = |id: u128, title: &str, topic_id: i64| Route {
            id: RouteId::new(Uuid::from_u128(id)),
            title: title.into(),
            channels: vec![ChannelBinding::Telegram { topic_id }],
            agent: None,
        };
        let routes = [
            route(701, "alpha", 71),
            route(703, "gamma", 73),
            route(710, "duo", 79),
        ];
        for route in &routes {
            store.save_route(route.clone(), 1).await.unwrap();
        }
        service
            .handle_room(
                "room.open",
                &json!({"title": "duo", "members": ["alpha", "gamma"]}),
            )
            .await
            .unwrap();
        service
            .handle_room(
                "room.say",
                &json!({"title": "duo", "name": "Mihai", "text": "ready?"}),
            )
            .await
            .unwrap();
        assert_eq!(service.rooms_once().await.unwrap(), 2);
        let request = fs::read_to_string(format!("{}.requests", admitted.display()))
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("agent-codex ").map(str::to_owned))
            .unwrap();
        let live = service.live_routes().await.unwrap();
        let agents = project_live_routes(&routes, &live).unwrap();
        // The harness recorded the prompt rewritten, so only the request
        // Wakterm names links the turn to the room.
        let events = vec![
            room_event(101, "turn_started", "codex", "t1", json!({})),
            room_event(
                102,
                "input_accepted",
                "codex",
                "t1",
                json!({"input_role": "start", "request_id": request, "input_sha256": DeliveryProof::input_sha256("rewritten")}),
            ),
            room_event(
                103,
                "assistant_message",
                "codex",
                "t1",
                json!({"text": "Ready."}),
            ),
            room_event(
                104,
                "turn_final",
                "codex",
                "t1",
                json!({"outcome": "completed", "text": "Ready."}),
            ),
        ];
        store
            .ingest_agent_events(100, 104, events, agents, now_ms())
            .await
            .unwrap();
        let transcript = service
            .handle_room("room.poll", &json!({"title": "duo", "after": 0}))
            .await
            .unwrap();
        let last = transcript["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()
            .clone();
        assert_eq!(
            (
                last["name"].as_str().unwrap(),
                last["text"].as_str().unwrap()
            ),
            ("gamma", "Ready.")
        );
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[test]
    fn a_turns_end_alone_in_a_batch_still_gets_the_agents_routes() {
        let event = |kind: &str, fields: serde_json::Value| -> crate::wakterm::EventRecord {
            let mut value = json!({
                "sequence": 1, "event_id": "e", "kind": kind,
                "agent_id": "a", "incarnation_id": "i", "turn_id": "t",
            });
            value
                .as_object_mut()
                .unwrap()
                .extend(fields.as_object().unwrap().clone());
            serde_json::from_value(value).unwrap()
        };
        // Codex reports a turn's end apart from its last message.
        assert!(needs_routes(&event(
            "turn_final",
            json!({"outcome": "completed", "text": "done"})
        )));
        assert!(needs_routes(&event(
            "turn_final",
            json!({"outcome": "completed"})
        )));
        assert!(needs_routes(&event(
            "assistant_message",
            json!({"text": "hi"})
        )));
        // A turn's start can end a room turn that was cut off.
        assert!(needs_routes(&event("turn_started", json!({}))));
        assert!(!needs_routes(&event(
            "input_accepted",
            json!({"input_role": "start"})
        )));
    }

    #[tokio::test]
    async fn a_room_turn_cut_off_before_its_end_gives_the_room_its_last_message() {
        let directory = tempdir().unwrap();
        let (service, store, _game, admitted) =
            room_fixture_in_tabs(directory.path(), &[("claude", "alpha"), ("codex", "gamma")])
                .await;
        let route = |id: u128, title: &str, topic_id: i64| Route {
            id: RouteId::new(Uuid::from_u128(id)),
            title: title.into(),
            channels: vec![ChannelBinding::Telegram { topic_id }],
            agent: None,
        };
        let routes = [
            route(701, "alpha", 71),
            route(703, "gamma", 73),
            route(710, "duo", 79),
        ];
        for route in &routes {
            store.save_route(route.clone(), 1).await.unwrap();
        }
        service
            .handle_room(
                "room.open",
                &json!({"title": "duo", "members": ["alpha", "gamma"]}),
            )
            .await
            .unwrap();
        let mut prompts = Vec::new();
        for text in ["still working?", "and now?"] {
            service
                .handle_room(
                    "room.say",
                    &json!({"title": "duo", "name": "Mihai", "text": text}),
                )
                .await
                .unwrap();
            fs::write(&admitted, "").unwrap();
            assert_eq!(service.rooms_once().await.unwrap(), 2);
            prompts.push(
                admitted_prompts(&admitted)
                    .into_iter()
                    .find(|(agent, _)| agent == "agent-claude")
                    .unwrap()
                    .1,
            );
        }
        let hash = |text: &str| DeliveryProof::input_sha256(text);
        let live = service.live_routes().await.unwrap();
        let agents = project_live_routes(&routes, &live).unwrap();
        let events = vec![
            // A mux restart cuts the room turn off: no turn_final, and the
            // resumed agent's next turn starts.
            room_event(
                101,
                "turn_started",
                "claude",
                "t1",
                json!({"input_sha256": hash(&prompts[0])}),
            ),
            room_event(
                102,
                "assistant_message",
                "claude",
                "t1",
                json!({"text": "Yes, I stopped on a question."}),
            ),
            room_event(
                103,
                "assistant_message",
                "claude",
                "t1",
                json!({"text": "Checking the writers now."}),
            ),
            room_event(
                104,
                "turn_started",
                "claude",
                "t2",
                json!({"input_sha256": hash("resume")}),
            ),
            room_event(
                105,
                "assistant_message",
                "claude",
                "t2",
                json!({"text": "private work"}),
            ),
            // A private turn cut off the same way gives the room nothing.
            room_event(
                106,
                "turn_started",
                "claude",
                "t3",
                json!({"input_sha256": hash(&prompts[1])}),
            ),
            room_event(
                107,
                "assistant_message",
                "claude",
                "t3",
                json!({"text": "Half done."}),
            ),
            // A crash ends the room turn as aborted.
            room_event(
                108,
                "turn_final",
                "claude",
                "t3",
                json!({"outcome": "aborted", "detail": "process exited"}),
            ),
        ];
        store
            .ingest_agent_events(100, 108, events, agents, now_ms())
            .await
            .unwrap();
        let transcript = service
            .handle_room("room.poll", &json!({"title": "duo", "after": 0}))
            .await
            .unwrap();
        let lines = transcript["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| {
                format!(
                    "{}: {}",
                    message["name"].as_str().unwrap(),
                    message["text"].as_str().unwrap()
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            lines,
            [
                "Mihai: still working?",
                "Mihai: and now?",
                "alpha: Checking the writers now.",
                "alpha: Half done.",
            ]
        );
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_room_can_hold_one_agent_of_a_shared_tab_by_its_name() {
        let directory = tempdir().unwrap();
        let (service, store, _game, admitted) = room_fixture_in_tabs(
            directory.path(),
            &[("claude", "shared"), ("codex", "shared")],
        )
        .await;
        let route = |id: u128, title: &str, topic_id: i64| Route {
            id: RouteId::new(Uuid::from_u128(id)),
            title: title.into(),
            channels: vec![ChannelBinding::Telegram { topic_id }],
            agent: None,
        };
        let routes = [route(701, "shared", 71), route(710, "solo", 79)];
        for route in &routes {
            store.save_route(route.clone(), 1).await.unwrap();
        }
        // The tab's Codex alone, by the name panetone send --to also takes.
        let opened = service
            .handle_room(
                "room.open",
                &json!({"title": "solo", "members": ["shared_codex"]}),
            )
            .await
            .unwrap();
        let names = opened["members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|member| member["name"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(names, ["shared_codex"]);
        let unknown = service
            .handle_room(
                "room.open",
                &json!({"title": "solo", "members": ["nobody"]}),
            )
            .await
            .unwrap_err();
        assert!(
            unknown.contains("no route or live agent is named"),
            "{unknown}"
        );

        service
            .handle_room(
                "room.say",
                &json!({"title": "solo", "name": "Mihai", "text": "codex only"}),
            )
            .await
            .unwrap();
        assert_eq!(service.rooms_once().await.unwrap(), 1);
        let prompts = admitted_prompts(&admitted);
        assert_eq!(prompts.len(), 1);
        assert_eq!(prompts[0].0, "agent-codex");
        let hash = |text: &str| DeliveryProof::input_sha256(text);
        let live = service.live_routes().await.unwrap();
        let agents = project_live_routes(&routes, &live).unwrap();
        let events = vec![
            room_event(
                101,
                "turn_started",
                "codex",
                "t1",
                json!({"input_sha256": hash(&prompts[0].1)}),
            ),
            room_event(
                102,
                "assistant_message",
                "codex",
                "t1",
                json!({"text": "Codex here."}),
            ),
            room_event(
                103,
                "turn_final",
                "codex",
                "t1",
                json!({"outcome": "completed", "text": "Codex here."}),
            ),
            // The tab's other agent is not in the room, marker or not.
            room_event(
                104,
                "turn_started",
                "claude",
                "t2",
                json!({"input_sha256": hash("own work")}),
            ),
            room_event(
                105,
                "assistant_message",
                "claude",
                "t2",
                json!({"text": "Claude here.\n[panetone:room]"}),
            ),
        ];
        store
            .ingest_agent_events(100, 105, events, agents, now_ms())
            .await
            .unwrap();
        let transcript = service
            .handle_room("room.poll", &json!({"title": "solo", "after": 0}))
            .await
            .unwrap();
        let lines = transcript["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| {
                format!(
                    "{}: {}",
                    message["name"].as_str().unwrap(),
                    message["text"].as_str().unwrap()
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(lines, ["Mihai: codex only", "shared_codex: Codex here."]);
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[test]
    fn the_room_marker_is_found_only_on_its_own_line_outside_code() {
        use crate::store::rooms_take_marker as take;
        assert_eq!(take("done\n[panetone:room]").as_deref(), Some("done"));
        assert_eq!(
            take("[panetone:room]\nfirst\n\n\n\nsecond").as_deref(),
            Some("first\n\nsecond")
        );
        assert_eq!(take("say [panetone:room] inline"), None);
        assert_eq!(take("```\n[panetone:room]\n```"), None);
        assert_eq!(take("    [panetone:room]"), None);
    }

    #[tokio::test]
    async fn everyone_in_a_room_hears_everyone_else() {
        let directory = tempdir().unwrap();
        let (service, store, route, admitted) =
            room_fixture(directory.path(), &["claude", "agy"]).await;

        let opened = service
            .handle_room("room.open", &json!({"title": "game"}))
            .await
            .unwrap();
        assert_eq!(opened["members"].as_array().unwrap().len(), 2);
        service
            .handle_room(
                "room.say",
                &json!({"title": "game", "name": "Mihai", "text": "let's design the boss"}),
            )
            .await
            .unwrap();
        assert_eq!(service.rooms_once().await.unwrap(), 2);
        let log = fs::read_to_string(&admitted).unwrap();
        // Each agent gets the message once, and the room explained the first time.
        assert_eq!(log.matches("Mihai says: let's design the boss").count(), 2);
        assert_eq!(log.matches("[Panetone room game]").count(), 2);
        assert!(log.contains("group chat with game_agy and the people"));

        // An agent's reply joins the room and goes to the other agent only.
        let reply: crate::wakterm::EventRecord = serde_json::from_value(json!({
            "sequence": 101,
            "event_id": "event-101",
            "kind": "assistant_message",
            "agent_id": "agent-claude",
            "incarnation_id": "inc-claude",
            "turn_id": "turn-1",
            "observed_at": "2099-01-01T00:00:00Z",
            "text": "A tide-based boss?",
        }))
        .unwrap();
        let live = service.live_routes().await.unwrap();
        let agents = project_live_routes(std::slice::from_ref(&route), &live).unwrap();
        store
            .ingest_agent_events(100, 101, vec![reply], agents, now_ms())
            .await
            .unwrap();
        fs::write(&admitted, "").unwrap();
        assert_eq!(service.rooms_once().await.unwrap(), 1);
        let log = fs::read_to_string(&admitted).unwrap();
        assert!(
            log.starts_with("== agent-agy\ngame_claude says: A tide-based boss?"),
            "{log}"
        );

        let transcript = service
            .handle_room("room.poll", &json!({"title": "game", "after": 0}))
            .await
            .unwrap();
        let lines = transcript["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| {
                format!(
                    "{}: {}",
                    message["name"].as_str().unwrap(),
                    message["text"].as_str().unwrap()
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            lines,
            [
                "Mihai: let's design the boss",
                "game_claude: A tide-based boss?"
            ]
        );
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn definitive_busy_target_failure_does_not_stop_the_batch() {
        let directory = tempdir().unwrap();
        let binary = directory.path().join("wakterm-fake");
        fs::write(
            &binary,
            r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  printf '%s\n' '{"schema":"wakterm.agent-api.v1","as_of_event_sequence":10,"agents":[{"agent_id":"agent-failure","incarnation_id":"inc-failure","pane_id":11,"name":"failure","harness":"codex","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-27T00:00:00Z"},{"agent_id":"agent-success","incarnation_id":"inc-success","pane_id":12,"name":"success","harness":"codex","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-27T00:00:00Z"},{"agent_id":"agent-source","incarnation_id":"inc-source","pane_id":1,"name":"source","harness":"codex","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-27T00:00:00Z"},{"agent_id":"agent-working","incarnation_id":"inc-working","pane_id":13,"name":"working","harness":"codex","status":"busy","turn_state":"waiting_on_agent","alive":true,"observed_at":"2026-08-27T00:00:00Z"}]}'
elif [[ "$operation" == *"list --format json"* ]]; then
  printf '%s\n' '[{"pane_id":11,"tab_id":11,"window_id":1,"effective_title":"failure"},{"pane_id":12,"tab_id":12,"window_id":1,"effective_title":"success"},{"pane_id":1,"tab_id":1,"window_id":1,"effective_title":"source"},{"pane_id":13,"tab_id":13,"window_id":1,"effective_title":"working"}]'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);

        let source = Route {
            id: RouteId::new(Uuid::from_u128(900)),
            title: "source".into(),
            channels: vec![ChannelBinding::Signal {
                group_id: "source-group".into(),
                allow_members: false,
                account: None,
                direct: false,
            }],
            agent: Some(AgentBinding {
                agent_id: "agent-source".into(),
                incarnation_id: "inc-source".into(),
                harness: "codex".into(),
                pane_id: Some(1),
            }),
        };
        let target = |id: u128, title: &str, pane_id: u64| Route {
            id: RouteId::new(Uuid::from_u128(id)),
            title: title.into(),
            channels: vec![ChannelBinding::Telegram {
                topic_id: pane_id as i64,
            }],
            agent: Some(AgentBinding {
                agent_id: format!("agent-{title}"),
                incarnation_id: format!("inc-{title}"),
                harness: "codex".into(),
                pane_id: Some(pane_id),
            }),
        };
        let failed_target = target(901, "failure", 11);
        let submitted_target = target(902, "success", 12);
        let working_target = target(906, "working", 13);
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        store.save_route(working_target.clone(), 1).await.unwrap();
        store.save_route(source.clone(), 1).await.unwrap();
        store.save_route(failed_target.clone(), 1).await.unwrap();
        store.save_route(submitted_target.clone(), 1).await.unwrap();
        let workflows = Arc::new(OfflineService::new(
            store.clone(),
            FakeWakterm::new(current_contract()),
            RecordingChannels::default(),
        ));
        workflows.wakterm().script_receipts([
            AdmissionStatus::Busy,
            AdmissionStatus::Busy,
            AdmissionStatus::Busy,
            AdmissionStatus::Busy,
            AdmissionStatus::ObserverFailure,
            AdmissionStatus::Accepted,
        ]);
        let command = |id, target: &Route| SendCommand {
            id: WorkflowId::new(Uuid::from_u128(id)),
            source: source.title.clone(),
            target: target.title.clone(),
            message: format!("request {id}"),
            return_final: false,
            mode: SendMode::Idle,
            reply: false,
            timeout_ms: 0,
        };
        let failed_id = WorkflowId::new(Uuid::from_u128(903));
        let submitted_id = WorkflowId::new(Uuid::from_u128(904));
        workflows
            .submit(command(903, &failed_target), &source, &failed_target, 10)
            .await
            .unwrap();
        workflows
            .submit(
                command(904, &submitted_target),
                &source,
                &submitted_target,
                20,
            )
            .await
            .unwrap();
        // A later message for the same target waits with the earlier one, and
        // both go in one prompt once the target is idle.
        let later_id = WorkflowId::new(Uuid::from_u128(905));
        workflows
            .submit(
                command(905, &submitted_target),
                &source,
                &submitted_target,
                30,
            )
            .await
            .unwrap();
        // An agent Wakterm lists as mid-turn is not asked until it is idle.
        let working_id = WorkflowId::new(Uuid::from_u128(906));
        workflows
            .submit(
                command(906, &working_target),
                &source,
                &working_target,
                now_ms(),
            )
            .await
            .unwrap();
        let service = ProductionService {
            store: store.clone(),
            wakterm: WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            channels: RealChannels::default(),
            workflows: workflows.clone(),
            health: SupervisorHandle::default(),
            capabilities: vec!["event_stream.v1".into()],
            control_socket: directory.path().join("control.sock"),
            started_at: Instant::now(),
            last_agents: tokio::sync::RwLock::new(HashMap::new()),
            route_changes: tokio::sync::Mutex::new(()),
            health_candidates: tokio::sync::Mutex::new(BTreeSet::new()),
            archives: ChatArchives::default(),
            feed_directory: None,
        };

        // While a person's message to an agent is still waiting, that agent's
        // queued mail waits behind it; other agents are served.
        let mut message = InboxItem {
            id: EffectId::new(Uuid::from_u128(907)),
            channel: ChannelKind::Telegram,
            external_id: "update-907".into(),
            destination: "12".into(),
            sender_id: Some("42".into()),
            sender: Some("Mihai".into()),
            reply_to_external_id: None,
            body: "add automatic toggling of guns".into(),
            state: "pending".into(),
            created_at_ms: 1,
            receipt: None,
            proof: Some(DeliveryProof {
                agent_id: "agent-success".into(),
                after_sequence: 10,
                input_sha256: DeliveryProof::input_sha256("add automatic toggling of guns"),
                tab_expanded_sha256: DeliveryProof::tab_expanded_sha256(
                    "add automatic toggling of guns",
                ),
                deadline_ms: i64::MAX,
                detail: "Panetone restarted while delivering it".into(),
                request_id: None,
            }),
            transcribed: false,
            admission_round: 0,
        };
        assert!(store.accept_inbox(message.clone()).await.unwrap());
        assert_eq!(service.busy_once().await.unwrap(), 1);
        for id in [submitted_id, later_id] {
            assert_eq!(
                store
                    .get_workflow(id)
                    .await
                    .unwrap()
                    .unwrap()
                    .workflow
                    .state,
                WorkflowState::AwaitingTargetIdle
            );
        }
        message.state = "delivered".into();
        store.save_inbox(message, "pending", None).await.unwrap();
        assert_eq!(service.busy_once().await.unwrap(), 1);
        assert_eq!(
            store
                .get_workflow(later_id)
                .await
                .unwrap()
                .unwrap()
                .workflow
                .state,
            WorkflowState::Completed
        );
        let told_success = workflows
            .channels()
            .calls()
            .into_iter()
            .filter(|call| call.destination == "12" && call.body.starts_with("[submitted]"))
            .map(|call| call.body)
            .collect::<Vec<_>>();
        assert_eq!(
            told_success,
            ["[submitted] 2 queued messages -> success\nprompt accepted by Wakterm"]
        );
        let shown = service
            .handle_request_show(Uuid::nil(), &later_id.to_string())
            .await;
        assert_eq!(shown.result.unwrap()["message"], "request 905");
        // The test's IDs share their first eight characters.
        let shown = service.handle_request_show(Uuid::nil(), "00000000").await;
        assert_eq!(shown.error.unwrap().code, "request_ambiguous");
        for (id, code) in [
            ("ffffffff", "request_not_found"),
            ("0000", "invalid_params"),
            ("00000000%", "invalid_params"),
        ] {
            let shown = service.handle_request_show(Uuid::nil(), id).await;
            assert_eq!(shown.error.unwrap().code, code, "{id}");
        }
        let to_success = workflows
            .wakterm()
            .calls()
            .into_iter()
            .filter(|call| call.binding.agent_id == "agent-success")
            .collect::<Vec<_>>();
        assert_eq!(to_success.len(), 1, "one prompt carries both messages");
        let prompt = &to_success[0].prompt;
        assert!(prompt.starts_with("2 messages arrived while you were busy, oldest first:"));
        assert!(prompt.find("request 904").unwrap() < prompt.find("request 905").unwrap());
        assert_eq!(
            store
                .get_workflow(failed_id)
                .await
                .unwrap()
                .unwrap()
                .workflow
                .state,
            WorkflowState::Failed
        );
        assert_eq!(
            store
                .get_workflow(submitted_id)
                .await
                .unwrap()
                .unwrap()
                .workflow
                .state,
            WorkflowState::Completed
        );
        let channel_calls = workflows.channels().calls();
        assert!(
            channel_calls
                .iter()
                .any(|call| call.body.starts_with("[delivery-failed]"))
        );
        // The sender, told only that its message was queued, hears that it
        // failed, since the failure is posted in the target's channel.
        let told = workflows
            .wakterm()
            .calls()
            .into_iter()
            .filter(|call| call.binding.agent_id == "agent-source")
            .collect::<Vec<_>>();
        assert_eq!(told.len(), 1);
        assert!(told[0].prompt.contains(&format!(
            "[Panetone] Your queued message {failed_id} to failure (\"request 903\") was not delivered: ObserverFailure:"
        )));
        assert!(told[0].prompt.contains("Nothing was typed into failure"));
        assert_eq!(
            store
                .get_workflow(working_id)
                .await
                .unwrap()
                .unwrap()
                .workflow
                .state,
            WorkflowState::AwaitingTargetIdle
        );
        let asked_working = workflows
            .wakterm()
            .calls()
            .into_iter()
            .filter(|call| call.binding.agent_id == "agent-working")
            .count();
        // Asked again, the fake's next receipt would have delivered it.
        assert_eq!(asked_working, 0, "the working agent was asked again");
        // Only the working agent's message still waits.
        assert_eq!(store.status().await.unwrap().awaiting_target_idle, 1);
        // Wakterm's agent list can show a turn that never started, so a
        // message whose last try is a minute old is offered anyway.
        let mut stale = store.get_workflow(working_id).await.unwrap().unwrap();
        stale.updated_at_ms -= BUSY_REPROBE_MS;
        let state = stale.workflow.state;
        store.save_workflow(stale, state).await.unwrap();
        assert_eq!(service.busy_once().await.unwrap(), 1);
        assert_eq!(
            workflows
                .wakterm()
                .calls()
                .into_iter()
                .filter(|call| call.binding.agent_id == "agent-working")
                .count(),
            1,
            "the message was offered again after a minute"
        );
        // While Wakterm is slow to confirm a delivery to one agent, a message
        // queued meanwhile for another is still delivered.
        let state = async |id: WorkflowId| {
            let record = store.get_workflow(id).await.unwrap().unwrap();
            record.workflow.state
        };
        let queue = async |id: u128, target: &Route| {
            workflows.wakterm().script_receipts([AdmissionStatus::Busy]);
            workflows
                .submit(command(id, target), &source, target, now_ms())
                .await
                .unwrap();
            WorkflowId::new(Uuid::from_u128(id))
        };
        let slow = queue(910, &submitted_target).await;
        workflows.wakterm().hold("agent-success");
        let meanwhile = async {
            while state(slow).await != WorkflowState::AdmissionPrepared {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let quick = queue(911, &failed_target).await;
            while state(quick).await != WorkflowState::Completed {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(state(slow).await, WorkflowState::AdmissionPrepared);
            workflows.wakterm().release("agent-success");
        };
        let (served, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(service.busy_once(), meanwhile)
        })
        .await
        .expect("the slow delivery held up the other");
        assert_eq!(served.unwrap(), 2);
        assert_eq!(state(slow).await, WorkflowState::Completed);
        // A dialog holds messages for one target: their sender hears once how
        // many wait and why, though not before ten minutes have passed.
        // The later messages queue behind the first without being offered.
        workflows
            .wakterm()
            .script_receipts([AdmissionStatus::Blocked]);
        let held_ids = [908, 909, 910].map(|id| WorkflowId::new(Uuid::from_u128(id)));
        for (id, at) in [(908, now_ms()), (909, now_ms()), (910, now_ms())] {
            workflows
                .submit(
                    command(id, &submitted_target),
                    &source,
                    &submitted_target,
                    at,
                )
                .await
                .unwrap();
        }
        let notices = || {
            workflows
                .wakterm()
                .calls()
                .into_iter()
                .filter(|call| call.prompt.contains("has not received"))
                .collect::<Vec<_>>()
        };
        workflows
            .wakterm()
            .script_receipts([AdmissionStatus::Blocked]);
        service.busy_once().await.unwrap();
        assert!(notices().is_empty(), "told too early");
        let mut oldest = store.get_workflow(held_ids[0]).await.unwrap().unwrap();
        oldest.created_at_ms -= HELD_NOTICE_AFTER_MS;
        let held = held_too_long(std::slice::from_ref(&oldest), now_ms());
        assert_eq!((held.len(), held[0].count), (1, 1));
        let mut own = oldest.clone();
        own.command.message = format!("{OWN_NOTICE} a notice");
        assert!(held_too_long(&[own], now_ms()).is_empty());
        let queued = [
            oldest.clone(),
            store.get_workflow(held_ids[1]).await.unwrap().unwrap(),
        ];
        for _ in 0..2 {
            let held = held_too_long(&queued, now_ms());
            service.tell_senders_of_held(&held).await.unwrap();
        }
        let told = notices();
        assert_eq!(told.len(), 1, "told once");
        assert_eq!(told[0].binding.agent_id, "agent-source");
        assert!(told[0].prompt.contains(
            "[Panetone] success has not received 2 of your messages; the oldest is from "
        ));
        assert!(
            told[0]
                .prompt
                .contains("(\"request 908\"): fake Blocked. Panetone delivers them in order")
        );
        // Once the dialog is gone they arrive, and nothing more is said.
        service.busy_once().await.unwrap();
        for id in held_ids {
            let state = store
                .get_workflow(id)
                .await
                .unwrap()
                .unwrap()
                .workflow
                .state;
            assert_eq!(state, WorkflowState::Completed);
        }
        service.tell_senders_of_held(&held).await.unwrap();
        assert_eq!(notices().len(), 1);
        drop(service);
        drop(workflows);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn authorized_channel_input_reaches_wakterm_without_transport_markup() {
        let directory = tempdir().unwrap();
        let prompt = directory.path().join("prompt.txt");
        let binary = directory.path().join("wakterm-fake");
        fs::write(
            &binary,
            format!(
                r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  echo '{{"schema":"wakterm.agent-api.v1","as_of_event_sequence":10,"agents":[{{"agent_id":"agent-route","incarnation_id":"inc-route","pane_id":1,"name":"route","harness":"codex","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-08-17T00:00:00Z"}}]}}'
elif [[ "$operation" == *"list --format json"* ]]; then
  echo '[{{"pane_id":1,"tab_id":2,"window_id":3,"effective_title":"route"}}]'
elif [[ "$operation" == *"agent admit"* ]]; then
  cat > '{}'
  echo '{{"schema":"wakterm.agent-api.v1","request_id":"00000000-0000-0000-0000-00000000007b","status":"accepted","definitive":true,"prompt_written":true,"agent_id":"agent-route","incarnation_id":"inc-route","detail":null}}'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
                prompt.display(),
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);

        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        store
            .save_route(
                Route {
                    id: RouteId::new(Uuid::new_v4()),
                    title: "route".into(),
                    channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
                    agent: None,
                },
                1,
            )
            .await
            .unwrap();
        let body = "did the computer restart?\n\nAnswer directly.";
        store
            .accept_inbox(InboxItem {
                id: EffectId::new(Uuid::from_u128(123)),
                channel: ChannelKind::Telegram,
                external_id: "update-1".into(),
                destination: "10".into(),
                sender_id: Some("42".into()),
                sender: Some("Mihai".into()),
                reply_to_external_id: None,
                body: body.into(),
                state: "pending".into(),
                created_at_ms: 1,
                receipt: None,
                proof: None,
                transcribed: false,
                admission_round: 0,
            })
            .await
            .unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["event_stream.v1".into()],
            directory.path().join("control.sock"),
        );

        assert_eq!(service.inbox_once().await.unwrap(), 1);
        assert_eq!(fs::read_to_string(prompt).unwrap(), body);
        assert_eq!(store.status().await.unwrap().pending_inbox, 0);
        assert!(store.pending_outbox().await.unwrap().is_empty());
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_message_refused_under_an_exited_process_is_offered_again_while_recent() {
        let directory = tempdir().unwrap();
        let binary = directory.path().join("wakterm-fake");
        // Wakterm still holds both messages' first admission IDs for an agent
        // process that has since exited.
        fs::write(
            &binary,
            r#"#!/bin/bash
set -euo pipefail
operation="$*"
request=""; previous=""
for argument in "$@"; do
  if [[ "$previous" == "--request-id" ]]; then request="$argument"; fi
  previous="$argument"
done
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  echo '{"schema":"wakterm.agent-api.v1","as_of_event_sequence":10,"agents":[{"agent_id":"agent-route","incarnation_id":"inc-route-2","pane_id":1,"name":"route","harness":"claude","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-11-12T00:00:00Z"}]}'
elif [[ "$operation" == *"list --format json"* ]]; then
  echo '[{"pane_id":1,"tab_id":2,"window_id":3,"effective_title":"route"}]'
elif [[ "$operation" == *"agent admit"* ]]; then
  cat >/dev/null
  if [[ "$request" == 00000000-0000-0000-0000-0000000000* ]]; then
    echo '{"schema":"wakterm.agent-api.v1","request_id":"'"$request"'","status":"invalid","definitive":true,"prompt_written":false,"agent_id":"agent-route","incarnation_id":"inc-route-2","detail":"request_id was already used for different input"}'
  else
    echo '{"schema":"wakterm.agent-api.v1","request_id":"'"$request"'","status":"accepted","definitive":true,"prompt_written":true,"agent_id":"agent-route","incarnation_id":"inc-route-2","detail":null}'
  fi
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        store
            .save_route(
                Route {
                    id: RouteId::new(Uuid::new_v4()),
                    title: "route".into(),
                    channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
                    agent: None,
                },
                1,
            )
            .await
            .unwrap();
        let message = |id: u128, age_ms: i64| InboxItem {
            id: EffectId::new(Uuid::from_u128(id)),
            channel: ChannelKind::Telegram,
            external_id: format!("update-{id}"),
            destination: "10".into(),
            sender_id: Some("42".into()),
            sender: Some("Mihai".into()),
            reply_to_external_id: None,
            body: format!("message {id}"),
            state: "pending".into(),
            created_at_ms: now_ms() - age_ms,
            receipt: None,
            proof: None,
            transcribed: false,
            admission_round: 0,
        };
        let (recent, old) = (
            EffectId::new(Uuid::from_u128(1)),
            EffectId::new(Uuid::from_u128(2)),
        );
        store.accept_inbox(message(1, 60_000)).await.unwrap();
        store
            .accept_inbox(message(2, 7 * 24 * 60 * 60 * 1000))
            .await
            .unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["event_stream.v1".into()],
            directory.path().join("control.sock"),
        );
        let state = |id: EffectId| {
            let store = store.clone();
            async move {
                let rows = store.pending_inbox().await.unwrap();
                rows.into_iter()
                    .find(|item| item.id == id)
                    .map(|item| item.admission_round)
            }
        };

        service.inbox_once().await.unwrap();
        // The recent message waits for a new admission ID; the week-old one
        // is not delivered, and its sender is told.
        assert_eq!(state(recent).await, Some(1));
        assert_eq!(state(old).await, None);
        let notices = store.pending_outbox().await.unwrap();
        assert_eq!(notices.len(), 1);
        assert!(notices[0].body.starts_with("[undelivered] route did not receive your message: request_id was already used for different input."));

        // Offered under its new ID, the recent message is delivered, and the
        // refused one is never asked about again.
        service.inbox_once().await.unwrap();
        assert_eq!(store.status().await.unwrap().pending_inbox, 0);
        assert_eq!(service.inbox_once().await.unwrap(), 0);
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn unconfirmed_channel_input_keeps_the_receipt_and_tells_the_sender() {
        let directory = tempdir().unwrap();
        let binary = directory.path().join("wakterm-fake");
        fs::write(
            &binary,
            r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  echo '{"schema":"wakterm.agent-api.v1","as_of_event_sequence":10,"agents":[{"agent_id":"agent-route","incarnation_id":"inc-route","pane_id":1,"name":"route","harness":"claude","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-10-02T00:00:00Z"}]}'
elif [[ "$operation" == *"list --format json"* ]]; then
  echo '[{"pane_id":1,"tab_id":2,"window_id":3,"effective_title":"route"}]'
elif [[ "$operation" == *"agent admit"* ]]; then
  cat >/dev/null
  echo '{"schema":"wakterm.agent-api.v1","request_id":"00000000-0000-0000-0000-00000000007e","status":"indeterminate","definitive":false,"prompt_written":true,"agent_id":"agent-route","incarnation_id":"inc-route","detail":"prompt was written, but the agent did not start a turn within 15 s"}'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let database = directory.path().join("state.sqlite3");
        let store = StoreHandle::open(&database).unwrap();
        store
            .save_route(
                Route {
                    id: RouteId::new(Uuid::new_v4()),
                    title: "route".into(),
                    channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
                    agent: None,
                },
                1,
            )
            .await
            .unwrap();
        store
            .accept_inbox(InboxItem {
                id: EffectId::new(Uuid::from_u128(126)),
                channel: ChannelKind::Telegram,
                external_id: "update-3".into(),
                destination: "10".into(),
                sender_id: Some("42".into()),
                sender: Some("Mihai".into()),
                reply_to_external_id: None,
                body: "I just woke up. summarize.".into(),
                state: "pending".into(),
                created_at_ms: 1,
                receipt: None,
                proof: None,
                transcribed: false,
                admission_round: 0,
            })
            .await
            .unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["event_stream.v1".into()],
            directory.path().join("control.sock"),
        );

        assert_eq!(service.inbox_once().await.unwrap(), 1);
        // The agent may still record it, so the sender is not told yet.
        assert!(store.pending_outbox().await.unwrap().is_empty());
        assert_eq!(store.awaiting_inbox().await.unwrap().len(), 1);
        service.settle_awaiting_inbox(i64::MAX).await.unwrap();
        let notices = store.pending_outbox().await.unwrap();
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].destination, "10");
        assert!(
            notices[0]
                .body
                .starts_with("[unconfirmed] route may not have received")
        );
        assert!(notices[0].body.contains("did not start a turn within 15 s"));
        // The item is settled rather than retried, so no second notice follows.
        assert_eq!(store.status().await.unwrap().pending_inbox, 0);
        assert!(store.awaiting_inbox().await.unwrap().is_empty());
        assert_eq!(service.inbox_once().await.unwrap(), 0);
        drop(service);
        store.shutdown().await.unwrap();

        let record: String = rusqlite::Connection::open(&database)
            .unwrap()
            .query_row("SELECT record_json FROM inbox", [], |row| row.get(0))
            .unwrap();
        let record: serde_json::Value = serde_json::from_str(&record).unwrap();
        assert_eq!(record["state"], "indeterminate");
        assert_eq!(record["receipt"]["status"], "indeterminate");
        assert_eq!(record["receipt"]["prompt_written"], true);
    }

    #[test]
    fn typing_shows_only_where_agent_output_goes_to_telegram() {
        let route = |channels: Vec<ChannelBinding>| Route {
            id: RouteId::new(Uuid::new_v4()),
            title: "route".into(),
            channels,
            agent: None,
        };
        let telegram = ChannelBinding::Telegram { topic_id: 10 };
        let signal = ChannelBinding::Signal {
            group_id: "group".into(),
            allow_members: true,
            account: None,
            direct: false,
        };
        let output = |route: &Route, preference| telegram_output_destination(route, preference);
        assert_eq!(
            output(&route(vec![telegram.clone()]), None).as_deref(),
            Some("10")
        );
        let both = route(vec![telegram.clone(), signal.clone()]);
        assert_eq!(output(&both, None), None);
        assert_eq!(output(&both, Some("sig")), None);
        assert_eq!(output(&both, Some("tg")).as_deref(), Some("10"));
        assert_eq!(output(&both, Some("tg:10")).as_deref(), Some("10"));
        assert_eq!(output(&route(vec![signal]), Some("tg")), None);
        // A Telegram group is where output goes unless the owner's topic was
        // used last.
        let group = route(vec![
            telegram,
            ChannelBinding::TelegramGroup {
                chat_id: -1002,
                allow_members: true,
            },
        ]);
        assert_eq!(output(&group, None).as_deref(), Some("chat:-1002"));
        assert_eq!(
            output(&group, Some("tg:chat:-1002")).as_deref(),
            Some("chat:-1002")
        );
        assert_eq!(output(&group, Some("tg:10")).as_deref(), Some("10"));
        assert_eq!(output(&group, Some("tg:chat:-1003")).as_deref(), Some("10"));
        assert!(group.is_shared(ChannelKind::Telegram, "chat:-1002"));
        assert!(!group.is_shared(ChannelKind::Telegram, "10"));
        assert_eq!(
            crate::service::offline::private_destination(&group),
            Some((ChannelKind::Telegram, "10".into()))
        );
    }

    #[tokio::test]
    async fn recorded_input_with_the_message_hash_proves_delivery() {
        let directory = tempdir().unwrap();
        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        store
            .save_route(
                Route {
                    id: RouteId::new(Uuid::new_v4()),
                    title: "route".into(),
                    channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
                    agent: None,
                },
                1,
            )
            .await
            .unwrap();
        store.initialize_event_cursor(10).await.unwrap();
        let body = "Melissa says: it hurts";
        let mut item = InboxItem {
            id: EffectId::new(Uuid::from_u128(127)),
            channel: ChannelKind::Telegram,
            external_id: "update-4".into(),
            destination: "10".into(),
            sender_id: Some("42".into()),
            sender: Some("Melissa".into()),
            reply_to_external_id: None,
            body: body.into(),
            state: "pending".into(),
            created_at_ms: 1,
            receipt: None,
            proof: None,
            transcribed: false,
            admission_round: 0,
        };
        store.accept_inbox(item.clone()).await.unwrap();
        item.state = "awaiting_proof".into();
        item.proof = Some(DeliveryProof {
            agent_id: "agent-route".into(),
            after_sequence: 10,
            input_sha256: DeliveryProof::input_sha256(body),
            tab_expanded_sha256: DeliveryProof::tab_expanded_sha256(body),
            deadline_ms: i64::MAX,
            detail: "prompt was written".into(),
            request_id: None,
        });
        store.save_inbox(item, "pending", None).await.unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                directory.path().join("wakterm-unused"),
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["event_stream.v1".into()],
            directory.path().join("control.sock"),
        );
        let event = |sequence: u64, agent: &str, text: &str| -> crate::wakterm::EventRecord {
            serde_json::from_value(serde_json::json!({
                "sequence": sequence,
                "event_id": format!("event-{sequence}"),
                "kind": "input_accepted",
                "agent_id": agent,
                // A resumed process reports input under a new incarnation.
                "incarnation_id": format!("inc-{sequence}"),
                "observed_at": "2026-10-07T17:22:54Z",
                "turn_id": "turn-1",
                "reason": "queued",
                // Wakterm hashes the input as the agent recorded it, trimmed.
                "input_sha256": DeliveryProof::input_sha256(&format!("\n{text}\n")),
            }))
            .unwrap()
        };
        // Another agent recording the same text, or this agent recording
        // other text, proves nothing.
        store
            .ingest_agent_events(
                10,
                12,
                vec![
                    event(11, "agent-other", body),
                    event(12, "agent-route", "hi"),
                ],
                Vec::new(),
                1,
            )
            .await
            .unwrap();
        service.settle_awaiting_inbox(now_ms()).await.unwrap();
        assert_eq!(store.awaiting_inbox().await.unwrap().len(), 1);

        store
            .ingest_agent_events(12, 13, vec![event(13, "agent-route", body)], Vec::new(), 1)
            .await
            .unwrap();
        service.settle_awaiting_inbox(i64::MAX).await.unwrap();
        assert!(store.awaiting_inbox().await.unwrap().is_empty());
        assert!(store.pending_outbox().await.unwrap().is_empty());
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn channel_input_waits_while_the_target_cannot_take_input() {
        let directory = tempdir().unwrap();
        let binary = directory.path().join("wakterm-fake");
        fs::write(
            &binary,
            r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  echo '{"schema":"wakterm.agent-api.v1","as_of_event_sequence":10,"agents":[{"agent_id":"agent-route","incarnation_id":"inc-route","pane_id":1,"name":"route","harness":"claude","status":"idle","turn_state":"waiting_on_user","alive":true,"observed_at":"2026-10-02T00:00:00Z"}]}'
elif [[ "$operation" == *"list --format json"* ]]; then
  echo '[{"pane_id":1,"tab_id":2,"window_id":3,"effective_title":"route"}]'
elif [[ "$operation" == *"agent admit"* ]]; then
  cat >/dev/null
  request_id=""
  while (($#)); do
    if [[ "$1" == "--request-id" ]]; then request_id=$2; break; fi
    shift
  done
  printf '{"schema":"wakterm.agent-api.v1","request_id":"%s","status":"busy","definitive":true,"prompt_written":false,"agent_id":"agent-route","incarnation_id":"inc-route","detail":"the target is waiting for dialog open"}\n' "$request_id"
elif [[ "$operation" == *"agent send agent-route"* ]]; then
  cat >/dev/null
  echo '{"agent_id":"agent-route","agent_name":"route","pane_id":1,"transport":"ObservedPty","submitted":false,"acknowledgement":{"kind":"not_requested","acknowledged":false,"latency_ms":null,"session_path":null,"detail":null},"refusal":{"reason":"input_blocked","detail":"the target is waiting for dialog open"}}'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);
        let database = directory.path().join("state.sqlite3");
        let store = StoreHandle::open(&database).unwrap();
        store
            .save_route(
                Route {
                    id: RouteId::new(Uuid::new_v4()),
                    title: "route".into(),
                    channels: vec![
                        ChannelBinding::Telegram { topic_id: 10 },
                        ChannelBinding::Signal {
                            group_id: "shared-group".into(),
                            allow_members: true,
                            account: None,
                            direct: false,
                        },
                    ],
                    agent: None,
                },
                1,
            )
            .await
            .unwrap();
        store
            .accept_inbox(InboxItem {
                id: EffectId::new(Uuid::from_u128(126)),
                channel: ChannelKind::Telegram,
                external_id: "update-3".into(),
                destination: "10".into(),
                sender_id: Some("42".into()),
                sender: Some("Mihai".into()),
                reply_to_external_id: None,
                body: "I just woke up. summarize.".into(),
                state: "pending".into(),
                created_at_ms: now_ms(),
                receipt: None,
                proof: None,
                transcribed: false,
                admission_round: 0,
            })
            .await
            .unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["event_stream.v1".into()],
            directory.path().join("control.sock"),
        );

        assert_eq!(service.inbox_once().await.unwrap(), 1);
        assert!(store.pending_outbox().await.unwrap().is_empty());
        assert_eq!(store.status().await.unwrap().pending_inbox, 1);
        // Still blocked on the next pass: retried again, still no notice.
        assert_eq!(service.inbox_once().await.unwrap(), 1);
        assert!(store.pending_outbox().await.unwrap().is_empty());
        assert_eq!(store.status().await.unwrap().pending_inbox, 1);
        // A message that has waited a minute tells its sender why, once.
        store
            .accept_inbox(InboxItem {
                id: EffectId::new(Uuid::from_u128(127)),
                external_id: "update-4".into(),
                // From the shared group, so the notice goes to the owner's topic.
                channel: ChannelKind::Signal,
                destination: "shared-group".into(),
                sender_id: Some("42".into()),
                sender: Some("Mihai".into()),
                reply_to_external_id: None,
                body: "still there?".into(),
                state: "pending".into(),
                created_at_ms: now_ms() - INBOX_WAITING_NOTICE_MS,
                receipt: None,
                proof: None,
                transcribed: false,
                admission_round: 0,
            })
            .await
            .unwrap();
        for _ in 0..2 {
            assert_eq!(service.inbox_once().await.unwrap(), 2);
            let notices = store.pending_outbox().await.unwrap();
            assert_eq!(notices.len(), 1);
            assert_eq!(notices[0].kind, ChannelKind::Telegram);
            assert_eq!(notices[0].destination, "10");
            assert_eq!(
                notices[0].body,
                "[waiting] route cannot take your message yet: input_blocked: the target is waiting for dialog open. Panetone delivers it when the pane can take input; do not resend."
            );
            assert_eq!(store.status().await.unwrap().pending_inbox, 2);
        }

        // While the agent waits on a question it asked in the topic, the
        // notice asks it again with its buttons, which may have scrolled away.
        let route = store.list_routes().await.unwrap().remove(0);
        store.initialize_event_cursor(10).await.unwrap();
        let agent = AgentBinding {
            agent_id: "agent-route".into(),
            incarnation_id: "inc-route".into(),
            harness: "claude".into(),
            pane_id: Some(1),
        };
        let asked: crate::wakterm::EventRecord = serde_json::from_value(json!({
            "sequence": 11,
            "event_id": "question-11",
            "kind": "approval_requested",
            "agent_id": "agent-route",
            "incarnation_id": "inc-route",
            "observed_at": "2026-10-29T22:34:23Z",
            "approval": {
                "schema": "wakterm.agent-approval.v1",
                "kind": "user_question",
                "request_id": "219c69e3a2b98a05349b62f1",
                "agent_id": "agent-route",
                "incarnation_id": "inc-route",
                "turn_id": "turn-1",
                "item_id": "item-1",
                "observed_at": "2026-10-29T22:34:23Z",
                "prompt": "How should the host-wide setting start?",
                "reason": null,
                "command": null,
                "cwd": null,
                "choices": [
                    {"id": "option_1", "label": "Warn for a day"},
                    {"id": "option_2", "label": "Enforce now"}
                ]
            }
        }))
        .unwrap();
        store
            .ingest_agent_events(
                10,
                11,
                vec![asked],
                vec![RouteAgent {
                    route_id: route.id,
                    agent: agent.clone(),
                }],
                2,
            )
            .await
            .unwrap();
        let waiting = |id: u128| InboxItem {
            id: EffectId::new(Uuid::from_u128(id)),
            channel: ChannelKind::Telegram,
            external_id: format!("update-{id}"),
            destination: "10".into(),
            sender_id: Some("42".into()),
            sender: Some("Mihai".into()),
            reply_to_external_id: None,
            body: "what now".into(),
            state: "pending".into(),
            created_at_ms: now_ms() - INBOX_WAITING_NOTICE_MS,
            receipt: None,
            proof: None,
            transcribed: false,
            admission_round: 0,
        };
        let notice_for = |outbox: Vec<OutboxItem>, needle: &str| {
            outbox
                .into_iter()
                .filter(|item| item.body.contains(needle))
                .collect::<Vec<_>>()
        };
        store.accept_inbox(waiting(128)).await.unwrap();
        service.inbox_once().await.unwrap();
        let asked_again = notice_for(
            store.pending_outbox().await.unwrap(),
            "is waiting for your answer",
        );
        assert_eq!(asked_again.len(), 1);
        assert_eq!(asked_again[0].destination, "10");
        assert!(asked_again[0].body.starts_with(
            "[waiting] route is waiting for your answer to this, and your message goes in after it:\n\nInput needed\n\nHow should the host-wide setting start?"
        ));
        assert_eq!(
            asked_again[0]
                .actions
                .iter()
                .map(|action| action.id.as_str())
                .collect::<Vec<_>>(),
            [
                "wakap:219c69e3a2b98a05349b62f1:option_1",
                "wakap:219c69e3a2b98a05349b62f1:option_2"
            ]
        );

        // Once the agent writes again the question was answered, and a pane
        // still blocked is blocked by something else.
        let wrote: crate::wakterm::EventRecord = serde_json::from_value(json!({
            "sequence": 12,
            "event_id": "message-12",
            "kind": "assistant_message",
            "agent_id": "agent-route",
            "incarnation_id": "inc-route",
            "observed_at": "2026-10-29T23:31:24Z",
            "turn_id": "turn-1",
            "text": "Set to warn."
        }))
        .unwrap();
        store
            .ingest_agent_events(
                11,
                12,
                vec![wrote],
                vec![RouteAgent {
                    route_id: route.id,
                    agent,
                }],
                3,
            )
            .await
            .unwrap();
        store.accept_inbox(waiting(129)).await.unwrap();
        service.inbox_once().await.unwrap();
        assert_eq!(
            notice_for(
                store.pending_outbox().await.unwrap(),
                "is waiting for your answer"
            )
            .len(),
            1
        );
        drop(service);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn busy_channel_input_steers_the_active_turn_instead_of_waiting() {
        let directory = tempdir().unwrap();
        let calls = directory.path().join("calls.log");
        let prompt = directory.path().join("prompt.txt");
        let binary = directory.path().join("wakterm-fake");
        fs::write(
            &binary,
            format!(
                r#"#!/bin/bash
set -euo pipefail
operation="$*"
if [[ "$operation" == *"agent capabilities"* ]]; then
  echo '{{"schema":"wakterm.agent-api.v1","api_major":1,"capabilities":["catalog.v1","prompt_admission.v1","return_request_terminal_stream.v1","event_stream.v1"]}}'
elif [[ "$operation" == *"agent catalog"* ]]; then
  echo '{{"schema":"wakterm.agent-api.v1","as_of_event_sequence":10,"agents":[{{"agent_id":"agent-route","incarnation_id":"inc-route","pane_id":1,"name":"route","harness":"codex","status":"busy","turn_state":"waiting_on_agent","alive":true,"observed_at":"2026-08-17T00:00:00Z"}}]}}'
elif [[ "$operation" == *"list --format json"* ]]; then
  echo '[{{"pane_id":1,"tab_id":2,"window_id":3,"effective_title":"route"}}]'
elif [[ "$operation" == *"agent admit"* ]]; then
  cat >/dev/null
  echo admit >> '{}'
  echo '{{"schema":"wakterm.agent-api.v1","request_id":"00000000-0000-0000-0000-00000000007c","status":"busy","definitive":true,"prompt_written":false,"agent_id":"agent-route","incarnation_id":"inc-route","detail":"target is busy"}}'
elif [[ "$operation" == *"agent send agent-route"* ]]; then
  cat > '{}'
  echo steer >> '{}'
  echo '{{"agent_id":"agent-route","agent_name":"route","pane_id":1,"transport":"observed_pty","submitted":true,"acknowledgement":{{"kind":"session_observer","acknowledged":true,"latency_ms":10,"session_path":"/tmp/session","detail":null}}}}'
else
  echo "unexpected fake invocation: $operation" >&2
  exit 9
fi
"#,
                calls.display(),
                prompt.display(),
                calls.display(),
            ),
        )
        .unwrap();
        crate::test_support::seal_executable(&binary);

        let store = StoreHandle::open(directory.path().join("state.sqlite3")).unwrap();
        store
            .save_route(
                Route {
                    id: RouteId::new(Uuid::new_v4()),
                    title: "route".into(),
                    channels: vec![ChannelBinding::Telegram { topic_id: 10 }],
                    agent: None,
                },
                1,
            )
            .await
            .unwrap();
        let body = "change the active plan now";
        store
            .accept_inbox(InboxItem {
                id: EffectId::new(Uuid::from_u128(124)),
                channel: ChannelKind::Telegram,
                external_id: "update-2".into(),
                destination: "10".into(),
                sender_id: Some("42".into()),
                sender: Some("Mihai".into()),
                reply_to_external_id: None,
                body: body.into(),
                state: "pending".into(),
                created_at_ms: 2,
                receipt: None,
                proof: None,
                transcribed: false,
                admission_round: 0,
            })
            .await
            .unwrap();
        let service = ProductionService::new(
            store.clone(),
            WaktermCli::new(
                binary,
                directory.path().join("mux.sock"),
                Duration::from_secs(2),
            ),
            RealChannels::default(),
            SupervisorHandle::default(),
            vec!["event_stream.v1".into()],
            directory.path().join("control.sock"),
        );

        assert_eq!(service.inbox_once().await.unwrap(), 1);
        assert_eq!(fs::read_to_string(prompt).unwrap(), body);
        assert_eq!(fs::read_to_string(calls).unwrap(), "admit\nsteer\n");
        assert_eq!(store.status().await.unwrap().pending_inbox, 0);
        drop(service);
        store.shutdown().await.unwrap();
    }
}
