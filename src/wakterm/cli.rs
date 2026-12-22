use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdout, Command};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::domain::{AdmissionReceipt, AdmissionStatus, AgentBinding, EffectId, SendMode};

use super::{AgentCatalog, ContractError, EventRead, EventRecord, join_catalog_binding};

const AGENT_API_SCHEMA: &str = "wakterm.agent-api.v1";
const MAX_PROMPT_BYTES: usize = 1024 * 1024;
const MAX_OUTPUT_BYTES: usize = 1024 * 1024;
/// How long Panetone waits on Wakterm's answers to an admission.
#[derive(Clone, Debug)]
pub struct AdmissionTiming {
    /// How long Wakterm may take to answer: it waits up to 15 seconds for the
    /// target to start a turn, and while a Claude target leaves the prompt in
    /// its input box, as during an idle compaction, it keeps pressing Enter
    /// for up to 3 more minutes (Wakterm `docs/agent-api/v1/index.md`).
    pub confirmation: Duration,
    /// Pauses before asking again about an admission whose answer was lost
    /// or unsettled.
    pub retry_delays: Vec<Duration>,
    /// How long to keep asking.
    pub retry_budget: Duration,
}

impl Default for AdmissionTiming {
    fn default() -> Self {
        Self {
            confirmation: Duration::from_secs(15 + 180),
            retry_delays: [1, 5, 15, 30].map(Duration::from_secs).to_vec(),
            retry_budget: Duration::from_secs(6 * 60),
        }
    }
}
/// How long Wakterm waits for the target to record a steer before reporting it
/// unacknowledged (`wakterm agent send`'s default).
const STEER_ACK_WINDOW: Duration = Duration::from_secs(10);
/// How long Wakterm may take to answer a menu: up to 20 seconds per row the
/// cursor moves and 20 more for the menu to close.
const APPROVAL_RESOLUTION_WINDOW: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct AgentApiCapabilities {
    pub schema: String,
    pub api_major: u32,
    pub capabilities: BTreeSet<String>,
}

impl AgentApiCapabilities {
    pub fn validate_current(&self) -> Result<(), WaktermCliError> {
        if self.schema != AGENT_API_SCHEMA || self.api_major != 1 {
            return Err(WaktermCliError::IncompatibleApi {
                schema: self.schema.clone(),
                major: self.api_major,
            });
        }
        for required in [
            "catalog.v1",
            "prompt_admission.v1",
            "return_request_terminal_stream.v1",
        ] {
            if !self.capabilities.contains(required) {
                return Err(WaktermCliError::MissingCapability(required));
            }
        }
        Ok(())
    }

    pub fn general_event_consumer_enabled(&self) -> bool {
        self.capabilities.contains("event_stream.v1")
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct ReturnTerminal {
    pub request_id: String,
    pub target_agent_id: String,
    pub state: String,
    pub final_message: Option<String>,
    pub detail: Option<String>,
    pub terminal_event_sequence: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct SteeringReceipt {
    agent_id: String,
    pane_id: u64,
    submitted: bool,
    acknowledgement: SteeringAcknowledgement,
    /// Set when Wakterm wrote nothing, for example while a dialog holds the
    /// target's keyboard (reason `input_blocked`).
    #[serde(default)]
    refusal: Option<SteeringRefusal>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct SteeringRefusal {
    reason: String,
    detail: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct ApprovalResolution {
    pub schema: String,
    pub request_id: String,
    pub agent_id: String,
    pub incarnation_id: String,
    pub choice_id: String,
    pub resolved: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct SteeringAcknowledgement {
    acknowledged: bool,
}

impl SteeringReceipt {
    fn validate(&self, binding: &AgentBinding) -> Result<(), WaktermCliError> {
        if self.agent_id != binding.agent_id
            || binding.pane_id != Some(self.pane_id)
            || !self.submitted
        {
            return Err(WaktermCliError::InvalidSteeringReceipt);
        }
        Ok(())
    }
}

/// A file's inode and modification time, or nothing when it is missing.
type FileStamp = Option<(u64, i64, i64)>;

/// Wakterm's capabilities, and the binary and socket that reported them.
#[derive(Debug)]
struct CachedCapabilities {
    reported_by: [FileStamp; 2],
    capabilities: AgentApiCapabilities,
}

#[derive(Clone, Debug)]
pub struct WaktermCli {
    binary: PathBuf,
    socket: PathBuf,
    deadline: Duration,
    admission: AdmissionTiming,
    capabilities: Arc<Mutex<Option<CachedCapabilities>>>,
    event_follower: Arc<Mutex<Option<EventFollower>>>,
    /// One lock per agent, held while a prompt is written to its pane. Two
    /// prompts written at once would be recorded by the agent as one input.
    pane_writes: Arc<std::sync::Mutex<BTreeMap<String, Arc<Mutex<()>>>>>,
}

#[derive(Debug)]
struct EventFollower {
    after_sequence: u64,
    limit: u32,
    _child: Child,
    lines: Lines<BufReader<ChildStdout>>,
}

#[derive(Debug, Error)]
pub enum WaktermCliError {
    #[error("Wakterm CLI input exceeds the {0}-byte limit")]
    InputTooLarge(usize),
    #[error("Wakterm CLI output exceeds the {0}-byte limit")]
    OutputTooLarge(usize),
    #[error("Wakterm CLI operation exceeded its deadline")]
    Timeout,
    #[error("failed to start or communicate with Wakterm CLI: {0}")]
    Io(#[from] std::io::Error),
    #[error("Wakterm CLI task failed: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error("Wakterm CLI rejected the operation: {0}")]
    Rejected(String),
    #[error("Wakterm CLI returned malformed JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("incompatible Wakterm Agent API schema {schema:?} major {major}")]
    IncompatibleApi { schema: String, major: u32 },
    #[error("Wakterm Agent API lacks required capability {0}")]
    MissingCapability(&'static str),
    #[error("Wakterm Agent API response has an unexpected schema")]
    UnexpectedSchema,
    #[error("Wakterm steering receipt does not match the requested agent pane")]
    InvalidSteeringReceipt,
    #[error("no live Wakterm agent pane matches route title {0:?}")]
    RouteNotFound(String),
    #[error("live Wakterm route {0:?} has no agent pane")]
    RouteUnavailable(String),
    #[error("Wakterm Agent API event page violates the v1 contract: {0}")]
    InvalidEventPage(&'static str),
    #[error(transparent)]
    Contract(#[from] ContractError),
}

#[derive(Deserialize)]
struct WireReceipt {
    schema: String,
    #[serde(flatten)]
    receipt: AdmissionReceipt,
}

#[derive(Deserialize)]
struct LivePane {
    pane_id: u64,
    effective_title: String,
}

/// One entry of `wakterm agent list`, as far as agent health needs it.
#[derive(Deserialize)]
struct ListedAgent {
    pane_id: u64,
    origin: String,
    metadata: ListedAgentMetadata,
    runtime: ListedAgentRuntime,
}

#[derive(Deserialize)]
struct ListedAgentMetadata {
    agent_id: String,
    name: String,
}

#[derive(Deserialize)]
struct ListedAgentRuntime {
    harness: String,
    transport: String,
    alive: bool,
}

/// A live Claude or Codex agent that Panetone cannot fully use, in the tab
/// whose effective title is `title`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AgentProblem {
    pub title: String,
    pub agent_id: String,
    pub agent_name: String,
    pub pane_id: u64,
    pub kind: AgentProblemKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AgentProblemKind {
    /// Wakterm detected the agent but has not registered it, so Panetone
    /// cannot deliver to it.
    Unregistered,
    /// The agent is registered but Wakterm cannot read its output, so its
    /// replies are not forwarded and prompts to it come back unconfirmed.
    Unobserved,
}

impl AgentProblem {
    /// Identifies the problem across checks and restarts.
    pub fn key(&self) -> String {
        format!("{}:{:?}", self.agent_id, self.kind)
    }

    pub fn description(&self) -> String {
        match self.kind {
            AgentProblemKind::Unregistered => format!(
                "{} (pane {}) is running in this tab but is not registered with Wakterm, so messages here are not delivered to it.",
                self.agent_name, self.pane_id
            ),
            AgentProblemKind::Unobserved => format!(
                "Wakterm cannot read the output of {} (pane {}), so its replies do not appear here and messages to it come back unconfirmed.",
                self.agent_name, self.pane_id
            ),
        }
    }
}

fn agent_problems(panes: &[LivePane], agents: &[ListedAgent]) -> Vec<AgentProblem> {
    agents
        .iter()
        .filter(|agent| {
            agent.runtime.alive && matches!(agent.runtime.harness.as_str(), "Claude" | "Codex")
        })
        .filter_map(|agent| {
            let kind = if agent.origin == "detected" {
                AgentProblemKind::Unregistered
            } else if agent.runtime.transport == "PlainPty" {
                AgentProblemKind::Unobserved
            } else {
                return None;
            };
            let title = panes
                .iter()
                .find(|pane| pane.pane_id == agent.pane_id)?
                .effective_title
                .clone();
            Some(AgentProblem {
                title,
                agent_id: agent.metadata.agent_id.clone(),
                agent_name: agent.metadata.name.clone(),
                pane_id: agent.pane_id,
                kind,
            })
        })
        .collect()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveRoute {
    pub title: String,
    pub agents: Vec<AgentBinding>,
}

impl LiveRoute {
    pub fn select(&self, preferred: Option<&AgentBinding>) -> Option<AgentBinding> {
        let preferred = preferred.and_then(|preferred| {
            self.agents
                .iter()
                .find(|agent| {
                    agent.agent_id == preferred.agent_id
                        && agent.incarnation_id == preferred.incarnation_id
                })
                .or_else(|| {
                    self.agents
                        .iter()
                        .find(|agent| agent.agent_id == preferred.agent_id)
                })
                .or_else(|| {
                    preferred.pane_id.and_then(|pane_id| {
                        self.agents
                            .iter()
                            .find(|agent| agent.pane_id == Some(pane_id))
                    })
                })
        });
        preferred.or_else(|| self.agents.first()).cloned()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveRouteSnapshot {
    routes: Vec<LiveRoute>,
    /// Wakterm agent names by agent ID.
    names: BTreeMap<String, String>,
    /// IDs of agents in the middle of a turn.
    working: BTreeSet<String>,
}

impl LiveRouteSnapshot {
    pub fn routes(&self) -> &[LiveRoute] {
        &self.routes
    }

    /// Makes `agent` the only agent of the route titled `title`, replacing any
    /// Wakterm agents with that title, as for a route an endchat profile
    /// serves.
    pub fn serve_route(&mut self, title: &str, agent: AgentBinding) {
        self.routes
            .retain(|route| !route.title.eq_ignore_ascii_case(title));
        self.routes.push(LiveRoute {
            title: title.into(),
            agents: vec![agent],
        });
    }

    /// Whether the agent is working on a turn rather than waiting for input.
    pub fn is_working(&self, agent: &AgentBinding) -> bool {
        self.working.contains(&agent.agent_id)
    }

    pub fn agent_name(&self, agent: &AgentBinding) -> Option<&str> {
        self.names.get(&agent.agent_id).map(String::as_str)
    }

    /// The live agent with this Wakterm name, matched case-insensitively.
    pub fn agent_named(&self, name: &str) -> Option<(&LiveRoute, AgentBinding)> {
        self.routes.iter().find_map(|route| {
            route
                .agents
                .iter()
                .find(|agent| {
                    self.agent_name(agent)
                        .is_some_and(|agent_name| agent_name.eq_ignore_ascii_case(name))
                })
                .cloned()
                .map(|agent| (route, agent))
        })
    }

    pub fn source_in_pane(&self, pane_id: u64) -> Option<(&LiveRoute, AgentBinding)> {
        self.routes.iter().find_map(|route| {
            route
                .agents
                .iter()
                .find(|agent| agent.pane_id == Some(pane_id))
                .cloned()
                .map(|agent| (route, agent))
        })
    }

    pub fn source_agent(
        &self,
        agent_id: &str,
        incarnation_id: &str,
    ) -> Option<(&LiveRoute, AgentBinding)> {
        self.routes.iter().find_map(|route| {
            route
                .agents
                .iter()
                .find(|agent| agent.agent_id == agent_id && agent.incarnation_id == incarnation_id)
                .cloned()
                .map(|agent| (route, agent))
        })
    }

    pub fn current_agent(&self, previous: &AgentBinding) -> Option<AgentBinding> {
        let mut agents = self.routes.iter().flat_map(|route| &route.agents);
        agents
            .clone()
            .find(|agent| {
                agent.agent_id == previous.agent_id
                    && agent.incarnation_id == previous.incarnation_id
            })
            .or_else(|| agents.find(|agent| agent.agent_id == previous.agent_id))
            .cloned()
    }

    pub fn route(&self, title: &str) -> Result<&LiveRoute, WaktermCliError> {
        let route = self
            .routes
            .iter()
            .find(|route| route.title.eq_ignore_ascii_case(title))
            .ok_or_else(|| WaktermCliError::RouteNotFound(title.into()))?;
        if route.agents.is_empty() {
            Err(WaktermCliError::RouteUnavailable(title.into()))
        } else {
            Ok(route)
        }
    }

    pub fn resolve(
        &self,
        title: &str,
        preferred: Option<&AgentBinding>,
    ) -> Result<AgentBinding, WaktermCliError> {
        self.route(title)?
            .select(preferred)
            .ok_or_else(|| WaktermCliError::RouteUnavailable(title.into()))
    }
}

#[derive(Deserialize)]
struct WireEventPage {
    schema: String,
    status: String,
    requested_after_sequence: u64,
    oldest_available_sequence: u64,
    latest_sequence: u64,
    next_after_sequence: Option<u64>,
    #[serde(default)]
    events: Vec<EventRecord>,
    recovery: Option<WireEventRecovery>,
}

#[derive(Deserialize)]
struct WireEventRecovery {
    kind: String,
    catalog_as_of_sequence: u64,
}

impl WaktermCli {
    pub fn new(binary: impl Into<PathBuf>, socket: impl Into<PathBuf>, deadline: Duration) -> Self {
        Self {
            binary: binary.into(),
            socket: socket.into(),
            deadline,
            admission: AdmissionTiming::default(),
            capabilities: Arc::default(),
            event_follower: Arc::new(Mutex::new(None)),
            pane_writes: Arc::default(),
        }
    }

    /// The same client with other admission timings, for tests whose fake
    /// Wakterm should not hold them for minutes.
    pub fn with_admission_timing(mut self, admission: AdmissionTiming) -> Self {
        self.admission = admission;
        self
    }

    pub fn socket(&self) -> &Path {
        &self.socket
    }

    pub async fn version(&self) -> Result<String, WaktermCliError> {
        let output = self
            .run_command(&["--version"], None, false, self.deadline)
            .await?;
        let version = String::from_utf8(output)
            .map_err(|_| WaktermCliError::Rejected("version output was not UTF-8".into()))?;
        let version = version.trim();
        if version.is_empty() {
            Err(WaktermCliError::Rejected("version output was empty".into()))
        } else {
            Ok(version.into())
        }
    }

    /// What Wakterm can do, asked again when its binary or its server's socket
    /// has been replaced, so an upgrade needs no restart here.
    pub async fn capabilities(&self) -> Result<AgentApiCapabilities, WaktermCliError> {
        let stamp = |path: &Path| {
            let metadata = std::fs::metadata(path).ok()?;
            Some((metadata.ino(), metadata.mtime(), metadata.mtime_nsec()))
        };
        let reported_by = [stamp(&self.binary), stamp(&self.socket)];
        let mut cached = self.capabilities.lock().await;
        if let Some(cached) = cached.as_ref()
            && cached.reported_by == reported_by
        {
            return Ok(cached.capabilities.clone());
        }
        let capabilities: AgentApiCapabilities =
            self.run_json(&["agent", "capabilities"], None).await?;
        capabilities.validate_current()?;
        *cached = Some(CachedCapabilities {
            reported_by,
            capabilities: capabilities.clone(),
        });
        Ok(capabilities)
    }

    pub async fn catalog(&self) -> Result<AgentCatalog, WaktermCliError> {
        self.capabilities().await?;
        let catalog: AgentCatalog = self.run_json(&["agent", "catalog"], None).await?;
        if catalog.schema != AGENT_API_SCHEMA {
            return Err(WaktermCliError::UnexpectedSchema);
        }
        Ok(catalog)
    }

    pub async fn resolve_stable_binding(
        &self,
        pane_id: u64,
        observe_route: impl FnOnce() -> Result<(), WaktermCliError>,
    ) -> Result<AgentBinding, WaktermCliError> {
        let before = self.catalog().await?;
        observe_route()?;
        let after = self.catalog().await?;
        Ok(join_catalog_binding(pane_id, &before, &after)?)
    }

    pub async fn live_routes(&self) -> Result<LiveRouteSnapshot, WaktermCliError> {
        let before = self.catalog().await?;
        let panes: Vec<LivePane> = self.run_json(&["list", "--format", "json"], None).await?;
        let after = self.catalog().await?;
        let mut grouped = BTreeMap::<String, LiveRoute>::new();
        for pane in panes {
            if pane.effective_title.trim().is_empty() {
                continue;
            }
            let route = grouped
                .entry(pane.effective_title.to_ascii_lowercase())
                .or_insert_with(|| LiveRoute {
                    title: pane.effective_title,
                    agents: Vec::new(),
                });
            match join_catalog_binding(pane.pane_id, &before, &after) {
                Ok(binding)
                    if !route.agents.iter().any(|agent| {
                        agent.agent_id == binding.agent_id
                            && agent.incarnation_id == binding.incarnation_id
                    }) =>
                {
                    route.agents.push(binding);
                }
                Ok(_) => {}
                Err(
                    ContractError::MissingPane(_)
                    | ContractError::MissingIncarnation(_)
                    | ContractError::UnstableCatalog,
                ) => {}
                Err(error) => return Err(error.into()),
            }
        }
        let routes = grouped
            .into_values()
            .map(|mut route| {
                route.agents.sort_by_key(|agent| agent.pane_id);
                route
            })
            .collect();
        let names = after
            .agents
            .iter()
            .map(|agent| (agent.agent_id.clone(), agent.name.clone()))
            .collect();
        let working = after
            .agents
            .iter()
            .filter(|agent| agent.alive && agent.turn_state == "waiting_on_agent")
            .map(|agent| agent.agent_id.clone())
            .collect();
        Ok(LiveRouteSnapshot {
            routes,
            names,
            working,
        })
    }

    /// Live agents Panetone cannot fully use, with their tab titles.
    pub async fn agent_problems(&self) -> Result<Vec<AgentProblem>, WaktermCliError> {
        let panes: Vec<LivePane> = self.run_json(&["list", "--format", "json"], None).await?;
        let agents: Vec<ListedAgent> = self
            .run_json(&["agent", "list", "--format", "json"], None)
            .await?;
        Ok(agent_problems(&panes, &agents))
    }

    pub async fn resolve_route_binding(
        &self,
        route_title: &str,
        preferred: Option<&AgentBinding>,
    ) -> Result<AgentBinding, WaktermCliError> {
        self.live_routes().await?.resolve(route_title, preferred)
    }

    async fn pane_write(&self, binding: &AgentBinding) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = self
            .pane_writes
            .lock()
            .expect("pane write locks are not poisoned")
            .entry(binding.agent_id.clone())
            .or_default()
            .clone();
        lock.lock_owned().await
    }

    /// Sends a message and returns Wakterm's receipt. A refused message was not
    /// written and can be sent again under the same request ID. One a harness
    /// cannot read during a turn is `busy` until the turn ends.
    pub async fn send(
        &self,
        request_id: EffectId,
        binding: &AgentBinding,
        prompt: &str,
        mode: SendMode,
        return_final: Option<u64>,
    ) -> Result<AdmissionReceipt, WaktermCliError> {
        if prompt.len() > MAX_PROMPT_BYTES {
            return Err(WaktermCliError::InputTooLarge(MAX_PROMPT_BYTES));
        }
        if let Some(profile) = crate::endchat::profile(binding) {
            return endchat_admit(request_id, binding, profile, prompt).await;
        }
        let _writing = self.pane_write(binding).await;
        let receipt = self
            .send_settled(request_id, binding, prompt, mode, return_final)
            .await?;
        if receipt.status != AdmissionStatus::Unsupported || mode == SendMode::Idle {
            return Ok(receipt);
        }
        let mut waiting = self
            .send_settled(request_id, binding, prompt, SendMode::Idle, return_final)
            .await?;
        if waiting.status == AdmissionStatus::Busy {
            waiting.detail = Some(match mode {
                SendMode::Now => format!("Wakterm cannot stop a {} turn", binding.harness),
                _ => format!("{} cannot read a message during a turn", binding.harness),
            });
        }
        Ok(waiting)
    }

    async fn send_settled(
        &self,
        request_id: EffectId,
        binding: &AgentBinding,
        prompt: &str,
        mode: SendMode,
        return_final: Option<u64>,
    ) -> Result<AdmissionReceipt, WaktermCliError> {
        // Wakterm writes a request ID's prompt at most once: repeating the same
        // call returns the first attempt's receipt, waiting for it while it
        // runs, or admits the prompt if that attempt never wrote it. So an
        // answer lost to a slow mux, or an outcome Wakterm could not settle, is
        // asked for again (Wakterm `docs/agent-api/v1/index.md`).
        let started = std::time::Instant::now();
        let mut retries = self.admission.retry_delays.iter();
        loop {
            // Asked on every attempt, since Wakterm may be upgraded between two.
            let result = match self.capabilities().await {
                Ok(capabilities) => {
                    let has_modes = capabilities.capabilities.contains("agent_send_modes.v1");
                    let result = self
                        .send_once(request_id, binding, prompt, mode, return_final, has_modes)
                        .await;
                    match &result {
                        Ok(receipt)
                            if !has_modes
                                && mode != SendMode::Idle
                                && receipt.status == AdmissionStatus::Busy =>
                        {
                            return self
                                .steer_without_modes(receipt.clone(), binding, prompt)
                                .await;
                        }
                        _ => result,
                    }
                }
                Err(error) => Err(error),
            };
            let unsettled = match &result {
                Ok(receipt) => {
                    receipt.status == AdmissionStatus::Indeterminate
                        && receipt.prompt_written != Some(true)
                }
                // Wakterm reports a definite refusal as a receipt, so an error
                // from the CLI itself, such as a mux restarting, is unsettled.
                Err(
                    WaktermCliError::Timeout
                    | WaktermCliError::Io(_)
                    | WaktermCliError::Json(_)
                    | WaktermCliError::Rejected(_),
                ) => true,
                Err(_) => false,
            };
            match retries.next() {
                Some(delay) if unsettled && started.elapsed() < self.admission.retry_budget => {
                    tracing::warn!(agent = %binding.agent_id, "admission unsettled; asking Wakterm again");
                    tokio::time::sleep(*delay).await;
                }
                _ => return result,
            }
        }
    }

    async fn send_once(
        &self,
        request_id: EffectId,
        binding: &AgentBinding,
        prompt: &str,
        mode: SendMode,
        return_final: Option<u64>,
        has_modes: bool,
    ) -> Result<AdmissionReceipt, WaktermCliError> {
        let request_id = request_id.to_string();
        let timeout = return_final.unwrap_or_default().to_string();
        let mut args = vec![
            "agent",
            if has_modes { "send" } else { "admit" },
            binding.agent_id.as_str(),
            "--exact-agent-id",
            "--incarnation",
            binding.incarnation_id.as_str(),
            "--request-id",
            request_id.as_str(),
        ];
        if has_modes {
            args.extend(["--mode", mode.as_str()]);
        }
        if return_final.is_some() {
            args.extend(["--return-final", "--final-timeout-ms", timeout.as_str()]);
        }
        // Wakterm accepts a prompt only after the agent takes it, waiting up
        // to its confirmation window before answering.
        let output = self
            .run_command(
                &args,
                Some(prompt.as_bytes()),
                true,
                self.deadline + self.admission.confirmation,
            )
            .await?;
        let wire: WireReceipt = serde_json::from_slice(&output)?;
        if wire.schema != AGENT_API_SCHEMA {
            return Err(WaktermCliError::UnexpectedSchema);
        }
        Ok(wire.receipt)
    }

    /// Types a message a Wakterm without send modes found the target too busy
    /// to start a turn with into the running turn. That command names no
    /// request, so it is never repeated.
    async fn steer_without_modes(
        &self,
        busy: AdmissionReceipt,
        binding: &AgentBinding,
        prompt: &str,
    ) -> Result<AdmissionReceipt, WaktermCliError> {
        let output = self
            .run_command(
                &["agent", "send", binding.agent_id.as_str()],
                Some(prompt.as_bytes()),
                true,
                self.deadline + STEER_ACK_WINDOW,
            )
            .await?;
        let steering: SteeringReceipt = serde_json::from_slice(&output)?;
        if let Some(refusal) = &steering.refusal {
            return Ok(AdmissionReceipt {
                status: AdmissionStatus::Blocked,
                detail: Some(format!("{}: {}", refusal.reason, refusal.detail)),
                ..busy
            });
        }
        steering.validate(binding)?;
        let acknowledged = steering.acknowledgement.acknowledged;
        Ok(AdmissionReceipt {
            status: if acknowledged {
                AdmissionStatus::Accepted
            } else {
                AdmissionStatus::Indeterminate
            },
            definitive: acknowledged,
            prompt_written: Some(true),
            detail: (!acknowledged).then(|| {
                "it was typed into the busy agent's turn, but the agent did not acknowledge it"
                    .into()
            }),
            ..busy
        })
    }

    pub async fn resolve_approval(
        &self,
        request_id: &str,
        agent_id: &str,
        incarnation_id: &str,
        choice_id: &str,
        answers: Option<&str>,
    ) -> Result<ApprovalResolution, WaktermCliError> {
        let capabilities = self.capabilities().await?;
        if !capabilities.capabilities.contains("approval_control.v1") {
            return Err(WaktermCliError::MissingCapability("approval_control.v1"));
        }
        let mut args = vec![
            "agent",
            "approval",
            "--request-id",
            request_id,
            "--agent-id",
            agent_id,
            "--incarnation",
            incarnation_id,
            "--choice",
            choice_id,
        ];
        if let Some(answers) = answers {
            if !capabilities
                .capabilities
                .contains("question_form_answers.v1")
            {
                return Err(WaktermCliError::MissingCapability(
                    "question_form_answers.v1",
                ));
            }
            args.extend(["--answers", answers]);
        }
        // Wakterm moves a menu's cursor one row at a time and waits for a slow
        // pane to redraw before each key, so a tap can take a while.
        let output = self
            .run_command(
                &args,
                None,
                true,
                self.deadline + APPROVAL_RESOLUTION_WINDOW,
            )
            .await?;
        let resolution: ApprovalResolution = serde_json::from_slice(&output)?;
        if resolution.schema != "wakterm.agent-approval.v1"
            || resolution.request_id != request_id
            || resolution.agent_id != agent_id
            || resolution.incarnation_id != incarnation_id
            || resolution.choice_id != choice_id
            || !resolution.resolved
        {
            return Err(WaktermCliError::Rejected(
                "Wakterm returned an invalid approval resolution receipt".into(),
            ));
        }
        Ok(resolution)
    }

    pub async fn terminal_events(
        &self,
        after_sequence: u64,
    ) -> Result<Vec<ReturnTerminal>, WaktermCliError> {
        self.capabilities().await?;
        let after = after_sequence.to_string();
        let output = self
            .run(
                &["agent", "request", "watch", "--after", &after, "--once"],
                None,
            )
            .await?;
        output
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.iter().all(u8::is_ascii_whitespace))
            .map(serde_json::from_slice)
            .collect::<Result<Vec<_>, _>>()
            .map_err(WaktermCliError::from)
    }

    pub async fn event_page(
        &self,
        after_sequence: u64,
        limit: u32,
    ) -> Result<EventRead, WaktermCliError> {
        let capabilities = self.capabilities().await?;
        if !capabilities.general_event_consumer_enabled() {
            return Ok(EventRead::Unsupported);
        }
        let limit = limit.clamp(1, 1000);
        let mut follower = self.event_follower.lock().await;
        for _ in 0..2 {
            let needs_follower = follower
                .as_ref()
                .map(|follower| {
                    follower.after_sequence != after_sequence || follower.limit != limit
                })
                .unwrap_or(true);
            if needs_follower {
                *follower = Some(self.spawn_event_follower(after_sequence, limit)?);
            }

            let line = timeout(
                self.deadline,
                follower
                    .as_mut()
                    .expect("event follower was initialized")
                    .lines
                    .next_line(),
            )
            .await
            .map_err(|_| WaktermCliError::Timeout)??;
            let Some(line) = line else {
                *follower = None;
                continue;
            };
            if line.len() > MAX_OUTPUT_BYTES {
                *follower = None;
                return Err(WaktermCliError::OutputTooLarge(MAX_OUTPUT_BYTES));
            }
            let page: WireEventPage = match serde_json::from_str(&line) {
                Ok(page) => page,
                Err(error) => {
                    *follower = None;
                    return Err(error.into());
                }
            };
            let read = match parse_event_page(page, after_sequence) {
                Ok(read) => read,
                Err(error) => {
                    *follower = None;
                    return Err(error);
                }
            };
            match &read {
                EventRead::Events {
                    next_after_sequence,
                    ..
                } => {
                    follower
                        .as_mut()
                        .expect("event follower remains live")
                        .after_sequence = *next_after_sequence;
                }
                EventRead::CursorTooOld { .. } | EventRead::Unsupported => {
                    *follower = None;
                }
            }
            return Ok(read);
        }
        Err(WaktermCliError::Rejected(
            "Wakterm event follower exited before producing a page".into(),
        ))
    }

    fn spawn_event_follower(
        &self,
        after_sequence: u64,
        limit: u32,
    ) -> Result<EventFollower, WaktermCliError> {
        let wait_ms = (self.deadline.as_millis() / 2).max(1).to_string();
        let mut command = Command::new(&self.binary);
        command
            .arg("--skip-config")
            .args(["cli", "--prefer-mux", "--no-auto-start"])
            .args([
                "agent",
                "events",
                "--after",
                &after_sequence.to_string(),
                "--limit",
                &limit.to_string(),
                "--follow",
                "--wait-ms",
                &wait_ms,
            ])
            .env("WAKTERM_UNIX_SOCKET", &self.socket)
            .env_remove("WAKTERM_CONFIG_DIR")
            .env_remove("WAKTERM_CONFIG_FILE")
            .env_remove("WAKTERM_PANE")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = command.spawn()?;
        let stdout = child.stdout.take().expect("Wakterm stdout was piped");
        Ok(EventFollower {
            after_sequence,
            limit,
            _child: child,
            lines: BufReader::new(stdout).lines(),
        })
    }

    async fn run_json<T: DeserializeOwned>(
        &self,
        args: &[&str],
        input: Option<&[u8]>,
    ) -> Result<T, WaktermCliError> {
        let output = self.run(args, input).await?;
        Ok(serde_json::from_slice(&output)?)
    }

    async fn run(&self, args: &[&str], input: Option<&[u8]>) -> Result<Vec<u8>, WaktermCliError> {
        self.run_command(args, input, true, self.deadline).await
    }

    async fn run_command(
        &self,
        args: &[&str],
        input: Option<&[u8]>,
        cli_mode: bool,
        deadline: Duration,
    ) -> Result<Vec<u8>, WaktermCliError> {
        let mut command = Command::new(&self.binary);
        command.arg("--skip-config");
        if cli_mode {
            command.args(["cli", "--prefer-mux", "--no-auto-start"]);
        }
        command
            .args(args)
            .env("WAKTERM_UNIX_SOCKET", &self.socket)
            .env_remove("WAKTERM_CONFIG_DIR")
            .env_remove("WAKTERM_CONFIG_FILE")
            .env_remove("WAKTERM_PANE")
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command.spawn()?;
        let stdout = bounded_read(child.stdout.take().expect("Wakterm stdout was piped"));
        let stderr = bounded_read(child.stderr.take().expect("Wakterm stderr was piped"));
        let stdout_task = tokio::spawn(stdout);
        let stderr_task = tokio::spawn(stderr);

        let operation = async {
            if let Some(input) = input {
                let mut stdin = child.stdin.take().expect("Wakterm stdin was piped");
                // The CLI may answer, for example that the target is busy, and
                // exit before reading all of a long input; its answer, not
                // the closed pipe, is the outcome.
                match stdin.write_all(input).await {
                    Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => {}
                    written => {
                        written?;
                        stdin.shutdown().await?;
                    }
                }
                drop(stdin);
            }
            child.wait().await
        };
        let status = match timeout(deadline, operation).await {
            Ok(status) => status?,
            Err(_) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                stdout_task.abort();
                // What a stalled CLI printed is the clue to where it stalled.
                // Its pipe closes with it, unless a process it started holds it.
                if let Ok(Ok(Ok(stderr))) = timeout(Duration::from_secs(1), stderr_task).await
                    && !stderr.is_empty()
                {
                    tracing::warn!(stderr = %safe_detail(&stderr), "Wakterm CLI killed at its deadline");
                }
                let _ = stdout_task.await;
                return Err(WaktermCliError::Timeout);
            }
        };
        let stdout = task_output(stdout_task).await?;
        let stderr = task_output(stderr_task).await?;
        if !status.success() {
            return Err(WaktermCliError::Rejected(safe_detail(&stderr)));
        }
        Ok(stdout)
    }
}

fn parse_event_page(
    page: WireEventPage,
    after_sequence: u64,
) -> Result<EventRead, WaktermCliError> {
    if page.schema != "wakterm.agent-events.v1"
        || page.requested_after_sequence != after_sequence
        || page.oldest_available_sequence > page.latest_sequence.saturating_add(1)
    {
        return Err(WaktermCliError::InvalidEventPage(
            "schema, request cursor, or retention bounds are invalid",
        ));
    }
    match page.status.as_str() {
        "cursor_too_old" if page.events.is_empty() && page.next_after_sequence.is_none() => {
            let recovery = page.recovery.ok_or(WaktermCliError::InvalidEventPage(
                "cursor gap has no catalog-snapshot recovery",
            ))?;
            if recovery.kind != "catalog_snapshot" {
                return Err(WaktermCliError::InvalidEventPage(
                    "cursor gap has an unknown recovery kind",
                ));
            }
            Ok(EventRead::CursorTooOld {
                requested_after_sequence: after_sequence,
                oldest_available_sequence: page.oldest_available_sequence,
                latest_sequence: page.latest_sequence,
                catalog_as_of_sequence: recovery.catalog_as_of_sequence,
            })
        }
        "ok" => {
            validate_live_events(after_sequence, page.latest_sequence, &page.events)?;
            let expected_next = page
                .events
                .last()
                .map_or(after_sequence, |event| event.sequence);
            if page.next_after_sequence != Some(expected_next) {
                return Err(WaktermCliError::InvalidEventPage(
                    "next cursor does not equal the last returned event sequence",
                ));
            }
            if expected_next < page.latest_sequence && page.events.is_empty() {
                return Err(WaktermCliError::InvalidEventPage(
                    "an empty page did not reach the advertised stream head",
                ));
            }
            Ok(EventRead::Events {
                events: page.events,
                next_after_sequence: expected_next,
                latest_sequence: page.latest_sequence,
            })
        }
        _ => Err(WaktermCliError::InvalidEventPage(
            "event page status or payload is invalid",
        )),
    }
}

/// Delivers a prompt to an endchat profile, which takes every message: one
/// sent during a turn joins that turn. A connection that fails before anything
/// is written is reported as unavailable so the message can be offered again.
async fn endchat_admit(
    request_id: EffectId,
    binding: &AgentBinding,
    profile: &str,
    prompt: &str,
) -> Result<AdmissionReceipt, WaktermCliError> {
    let (status, definitive, prompt_written, detail) =
        match crate::endchat::say(profile, prompt).await {
            Ok(()) => (AdmissionStatus::Accepted, true, true, None),
            Err(crate::endchat::SayError::NotSent(detail)) => {
                (AdmissionStatus::Unavailable, true, false, Some(detail))
            }
            Err(crate::endchat::SayError::Uncertain(detail)) => {
                (AdmissionStatus::Indeterminate, false, true, Some(detail))
            }
        };
    Ok(AdmissionReceipt {
        request_id,
        status,
        definitive,
        prompt_written: Some(prompt_written),
        agent_id: Some(binding.agent_id.clone()),
        incarnation_id: Some(binding.incarnation_id.clone()),
        detail,
        interrupted: false,
    })
}

fn validate_live_events(
    after_sequence: u64,
    latest_sequence: u64,
    events: &[EventRecord],
) -> Result<(), WaktermCliError> {
    let mut previous = after_sequence;
    for event in events {
        if event.sequence <= previous
            || event.sequence > latest_sequence
            || event.event_id.is_empty()
            || event.agent_id.is_empty()
            || event.incarnation_id.is_empty()
            // An unknown kind passes these checks and is then skipped: the
            // v1 contract announces kinds a consumer must act on as capabilities.
            || event.kind.is_empty()
        {
            return Err(WaktermCliError::InvalidEventPage(
                "events are unordered or contain an invalid required field",
            ));
        }
        if event.visible_output_body().is_err() {
            return Err(WaktermCliError::InvalidEventPage(
                "visible output event has no text",
            ));
        }
        previous = event.sequence;
    }
    Ok(())
}

async fn bounded_read(
    stream: impl AsyncRead + Unpin + Send + 'static,
) -> Result<Vec<u8>, std::io::Error> {
    let mut output = Vec::new();
    stream
        .take((MAX_OUTPUT_BYTES + 1) as u64)
        .read_to_end(&mut output)
        .await?;
    Ok(output)
}

async fn task_output(
    task: JoinHandle<Result<Vec<u8>, std::io::Error>>,
) -> Result<Vec<u8>, WaktermCliError> {
    let output = task.await??;
    if output.len() > MAX_OUTPUT_BYTES {
        return Err(WaktermCliError::OutputTooLarge(MAX_OUTPUT_BYTES));
    }
    Ok(output)
}

fn safe_detail(stderr: &[u8]) -> String {
    let detail = String::from_utf8_lossy(stderr);
    let detail = detail
        .chars()
        .map(|character| {
            if character.is_control() && !matches!(character, '\n' | '\t') {
                ' '
            } else {
                character
            }
        })
        .collect::<String>();
    let detail = detail.trim();
    if detail.is_empty() {
        "Wakterm exited unsuccessfully without diagnostic output".into()
    } else {
        detail.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_problems_cover_unregistered_and_unobserved_live_agents() {
        // Real `wakterm agent list` entries, with problem variants derived
        // from a readable Claude agent.
        let agents: Vec<ListedAgent> =
            serde_json::from_str(include_str!("../../tests/fixtures/agent_list.json")).unwrap();
        let panes = [1, 2, 3, 4, 5].map(|pane_id| LivePane {
            pane_id,
            effective_title: format!("tab-{pane_id}"),
        });

        let problems = agent_problems(&panes, &agents);

        assert_eq!(
            problems
                .iter()
                .map(|problem| (
                    problem.title.as_str(),
                    problem.agent_name.as_str(),
                    problem.kind
                ))
                .collect::<Vec<_>>(),
            [
                ("tab-3", "plain_claude", AgentProblemKind::Unobserved),
                ("tab-4", "detected_claude", AgentProblemKind::Unregistered),
            ]
        );
        assert_eq!(problems[0].key(), "agent-plain_claude:Unobserved");
        assert!(problems[1].description().contains("not registered"));
    }
}
