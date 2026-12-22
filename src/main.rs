use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use panetone::archive::ChatArchives;
use panetone::channels::{
    ChannelDeliveryError, RealChannels, SignalClient, SignalSubscriber, TelegramClient,
    TelegramPoller,
};
use panetone::control::{
    AnswerParams, CONTROL_SCHEMA, ControlRequest, ControlServer, FeedParams, NotifyParams,
    OutputDispositionParams, RouteEnsureParams, RouteInspectParams, SayParams, SendParams,
    SourceAgent, request,
};
use panetone::domain::SendMode;
use panetone::service::{
    ApprovalTapError, FormUpdate, InboundIngestor, ProductionService, SignalReceiver,
};
use panetone::store::StoreHandle;
use panetone::supervisor::{Supervisor, TaskPolicy, run_periodic};
use panetone::wakterm::{EventRead, EventRecord, WaktermCli, resume_cursor};
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Parser)]
#[command(version, about = "Durable local message router for Wakterm agents")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the production Panetone daemon.
    Daemon(Box<ProductionArgs>),
    /// Send one cross-agent message through the running daemon.
    Send(SendArgs),
    /// Inspect durable daemon health and backlogs.
    Status(StatusArgs),
    /// Withdraw a request's reply, so its target is no longer reminded.
    Cancel(CancelArgs),
    /// Print the whole message of a request
    Show(ShowArgs),
    /// Post a service's notice to a route's private channel, without an agent.
    Notify(NotifyArgs),
    /// Send a route a message as its owner, as if typed in its private channel.
    Say(SayArgs),
    /// Answer an agent's question as its owner, as its Telegram button would.
    Answer(AnswerArgs),
    /// Follow the posts Panetone makes to the owner's own channels, one JSON
    /// line each.
    Watch(WatchArgs),
    /// Chat in a room: a route whose agents and people all see every message.
    Chat(ChatArgs),
    /// Inspect or establish durable workspace routes.
    Route(RouteArgs),
    /// Wait for durable routing of exact Wakterm agent output.
    Output(OutputArgs),
    /// Check local paths and the store without sending messages.
    Doctor(DoctorArgs),
}

#[derive(Clone, Args)]
struct ProductionArgs {
    #[arg(long, env = "PANETONE_CONTROL_SOCKET")]
    socket: PathBuf,
    #[arg(long, alias = "journal", env = "PANETONE_DATABASE")]
    database: PathBuf,
    #[arg(long, env = "WAKTERM_BIN")]
    wakterm_bin: PathBuf,
    #[arg(long, env = "WAKTERM_UNIX_SOCKET")]
    wakterm_socket: PathBuf,
    #[arg(
        long,
        env = "PANETONE_TELEGRAM_API_BASE",
        default_value = "https://api.telegram.org"
    )]
    telegram_api_base: String,
    #[arg(long, env = "WAK_TG_CHAT", allow_hyphen_values = true)]
    telegram_chat: Option<i64>,
    #[arg(long, env = "WAK_TG_TOKEN_CLAUDE")]
    telegram_claude_token: Option<String>,
    #[arg(long, env = "WAK_TG_TOKEN_CODEX")]
    telegram_codex_token: Option<String>,
    #[arg(long, env = "WAK_TG_TOKEN_GEMINI")]
    telegram_gemini_token: Option<String>,
    #[arg(long, env = "WAK_TG_TOKEN_OPENCODE")]
    telegram_opencode_token: Option<String>,
    #[arg(long, env = "WAK_TG_OWNER")]
    telegram_owner: Option<String>,
    #[arg(long, env = "WAK_SIG_SOCKET")]
    signal_socket: Option<PathBuf>,
    #[arg(long, env = "WAK_SIG_ACCOUNT")]
    signal_account: Option<String>,
    #[arg(long, env = "WAK_SIG_OWNER")]
    signal_owner: Option<String>,
    /// Further Signal accounts as comma-separated ACCOUNT=SOCKET[=DATA_DIR]
    /// entries, where DATA_DIR is that signal-cli daemon's `--config`
    /// directory. A route's Signal binding names the account that serves its
    /// group.
    #[arg(long, env = "WAK_SIG_EXTRA_ACCOUNTS", value_delimiter = ',')]
    signal_extra_accounts: Vec<String>,
    #[arg(long, env = "PANETONE_WORKER_POLL_MS", default_value_t = 1000)]
    worker_poll_ms: u64,
    #[arg(long, env = "PANETONE_REPLAY_OFFLINE_OUTPUT", default_value_t = false)]
    replay_offline_output: bool,
    /// Routes whose Signal messages are appended to a chat archive, as
    /// comma-separated TITLE=PATH_STEM pairs.
    #[arg(long, env = "PANETONE_CHAT_ARCHIVES", default_value = "")]
    chat_archives: String,
}

#[derive(Args)]
struct ControlSocketArgs {
    #[arg(
        long,
        env = "PANETONE_CONTROL_SOCKET",
        help = "Control socket (default: $XDG_RUNTIME_DIR/panetone/control.sock)"
    )]
    socket: Option<PathBuf>,
}

#[derive(Args)]
struct SendArgs {
    #[arg(long = "from", conflicts_with = "sender")]
    source: Option<String>,
    #[arg(
        long = "as",
        value_name = "NAME",
        conflicts_with_all = ["source_pane_id", "reply"],
        help = "Send one-way as a named sender outside Wakterm, such as a remote assistant"
    )]
    sender: Option<String>,
    #[arg(
        long = "to",
        required = true,
        help = "Target route title, or an agent's Wakterm name when the route has several agents; repeat it to send the message to several targets"
    )]
    targets: Vec<String>,
    #[arg(
        long,
        help = "Request UUID, which makes a retry safe: resending the same message with the same ID returns the first acknowledgement and delivers nothing again, and a different message with that ID is rejected (default: a new random ID). A notifier can derive it from its own event ID, for example a version 5 UUID of a run ID. With several --to targets, each target's request ID is a version 5 UUID of this ID and the target"
    )]
    id: Option<Uuid>,
    #[arg(
        long,
        help = "Exact calling pane (default: the agent `wakterm agent caller` identifies)"
    )]
    source_pane_id: Option<u64>,
    #[arg(
        long,
        visible_alias = "return-final",
        help = "Ask for a reply: the target owes one until it tags a message [panetone:reply], is reminded after its turns until then, and its reply arrives as a separate message"
    )]
    reply: bool,
    #[arg(
        long,
        value_enum,
        conflicts_with_all = ["queue", "urgent"],
        help = "When a busy target reads the message: steer, after its current step; idle, once its turn ends; now, at once, by stopping its running turn and the command it runs. An idle target starts a turn with it in every mode (default: steer for an agent, idle for --as)"
    )]
    mode: Option<ModeArg>,
    #[arg(
        long,
        help = "Wait for a busy target to become idle instead of delivering into its active turn"
    )]
    queue: bool,
    #[arg(
        long,
        conflicts_with = "queue",
        help = "Deliver into a busy target's active turn at once although the sender is outside Wakterm (--as), whose messages otherwise wait for the turn to end; an agent's messages already do this"
    )]
    urgent: bool,
    #[command(flatten)]
    control: ControlSocketArgs,
    message: String,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum ModeArg {
    Steer,
    Idle,
    Now,
}

impl From<ModeArg> for SendMode {
    fn from(mode: ModeArg) -> Self {
        match mode {
            ModeArg::Steer => Self::Steer,
            ModeArg::Idle => Self::Idle,
            ModeArg::Now => Self::Now,
        }
    }
}

#[derive(Args)]
struct ChatArgs {
    /// The route to chat in. It becomes a room if it is not one already.
    room: String,
    /// A route whose agents join the room while keeping their own tab, route
    /// and channels, or one agent's Wakterm name for that agent alone, as
    /// `panetone send --to` takes them; repeat it for each. A room of members
    /// needs no tab of its own and is created when no route has its title.
    #[arg(long = "with", value_name = "ROUTE_OR_AGENT")]
    members: Vec<String>,
    /// The name others see for you (default: your login name, capitalized).
    #[arg(long = "as")]
    name: Option<String>,
    #[command(flatten)]
    control: ControlSocketArgs,
}

#[derive(Args)]
struct CancelArgs {
    /// The request ID of the send that asked for a reply.
    request_id: Uuid,
    #[command(flatten)]
    control: ControlSocketArgs,
}

#[derive(Args)]
struct ShowArgs {
    /// The request ID, or at least its first eight characters.
    request_id: String,
    #[command(flatten)]
    control: ControlSocketArgs,
}

#[derive(Args)]
struct NotifyArgs {
    /// The route whose owner gets the notice, in its Telegram topic or private
    /// Signal chat.
    #[arg(long = "to")]
    title: String,
    /// The notice's text. If omitted, it is read from standard input.
    message: Option<String>,
    /// The service's name, shown in brackets before the notice.
    #[arg(long = "as", value_name = "NAME")]
    from: Option<String>,
    /// Notice UUID, which makes a retry safe: a notice with an ID already
    /// posted posts nothing again.
    #[arg(long)]
    id: Option<Uuid>,
    #[command(flatten)]
    control: ControlSocketArgs,
}

#[derive(Args)]
struct AnswerArgs {
    /// The route whose agent asked.
    #[arg(long = "to")]
    title: String,
    /// The action to press, as the feed lists it, such as
    /// `wakap:REQUEST:option_1`.
    #[arg(long)]
    action: String,
    /// The client's name, shown on the copy in the route's channel as
    /// `[via NAME]` (default: local).
    #[arg(long = "as", value_name = "NAME")]
    via: Option<String>,
    #[command(flatten)]
    control: ControlSocketArgs,
}

#[derive(Args)]
struct SayArgs {
    /// The route whose agent gets the message.
    #[arg(long = "to")]
    title: String,
    /// The message. If omitted, it is read from standard input.
    message: Option<String>,
    /// The client's name, shown on the copy in the route's channel as
    /// `[via NAME]` (default: local).
    #[arg(long = "as", value_name = "NAME")]
    via: Option<String>,
    /// Message UUID, which makes a retry safe: a message with an ID already
    /// sent sends nothing again.
    #[arg(long)]
    id: Option<Uuid>,
    #[command(flatten)]
    control: ControlSocketArgs,
}

#[derive(Args)]
struct WatchArgs {
    /// Resume after this feed position, the `seq` of the last line read; 0
    /// reads every post ever made. Omitted, only posts made from now on are
    /// printed.
    #[arg(long)]
    after: Option<i64>,
    #[command(flatten)]
    control: ControlSocketArgs,
}

#[derive(Args)]
struct StatusArgs {
    #[command(flatten)]
    control: ControlSocketArgs,
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct RouteArgs {
    #[command(subcommand)]
    command: RouteCommand,
}

#[derive(Subcommand)]
enum RouteCommand {
    /// List configured routes and their current availability.
    List(RouteListArgs),
    /// Inspect one exact case-insensitive route title.
    Inspect(RouteInspectArgs),
    /// Ensure a live title has durable channel bindings.
    Ensure(RouteEnsureArgs),
}

#[derive(Args)]
struct RouteListArgs {
    #[command(flatten)]
    control: ControlSocketArgs,
}

#[derive(Args)]
struct RouteInspectArgs {
    title: String,
    #[command(flatten)]
    control: ControlSocketArgs,
}

#[derive(Args)]
struct RouteEnsureArgs {
    title: String,
    #[arg(long)]
    telegram_topic_id: Option<i64>,
    #[arg(
        long,
        allow_hyphen_values = true,
        value_name = "CHAT_ID",
        help = "Telegram group of the route's own, by its negative chat ID"
    )]
    telegram_group_chat_id: Option<i64>,
    #[arg(
        long,
        requires = "telegram_group_chat_id",
        help = "Let every member of the Telegram group write to the route"
    )]
    telegram_allow_members: bool,
    #[arg(long)]
    signal_group_id: Option<String>,
    #[arg(long, requires = "signal_group_id")]
    signal_allow_members: bool,
    #[arg(
        long,
        requires = "signal_group_id",
        help = "Signal account that serves the group (default: keep the current one)"
    )]
    signal_account: Option<String>,
    #[arg(
        long,
        requires = "signal_group_id",
        help = "Give this route the owner's direct messages to the serving Signal account"
    )]
    signal_direct: bool,
    #[arg(
        long,
        value_name = "DIR",
        help = "Serve this existing route from an endchat profile directory instead of a Wakterm agent, or `none` to return it to Wakterm"
    )]
    endchat_profile: Option<String>,
    #[arg(
        long,
        value_name = "on|off",
        value_parser = ["on", "off"],
        help = "Transcribe audio people send to this existing route before its agent sees it, with the command in PANETONE_TRANSCRIBE_COMMAND"
    )]
    transcribe: Option<String>,
    #[command(flatten)]
    control: ControlSocketArgs,
}

#[derive(Args)]
struct OutputArgs {
    #[command(subcommand)]
    command: OutputCommand,
}

#[derive(Subcommand)]
enum OutputCommand {
    /// Wait for exact assistant output after a durable event sequence.
    Wait(OutputWaitArgs),
}

#[derive(Args)]
struct OutputWaitArgs {
    #[arg(long)]
    route: String,
    #[arg(long)]
    agent_id: String,
    #[arg(long)]
    incarnation_id: String,
    #[arg(long = "after")]
    after_sequence: u64,
    #[arg(long)]
    expect_text: String,
    #[arg(long, default_value_t = 90_000)]
    timeout_ms: u64,
    #[arg(long, default_value_t = 100)]
    poll_ms: u64,
    #[command(flatten)]
    control: ControlSocketArgs,
}

#[derive(Args)]
struct DoctorArgs {
    #[command(flatten)]
    control: ControlSocketArgs,
    #[arg(long, alias = "database")]
    journal: PathBuf,
    #[arg(long)]
    wakterm_bin: PathBuf,
    #[arg(long)]
    wakterm_socket: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    match Cli::parse().command {
        Command::Daemon(args) => run_production_daemon(*args).await,
        Command::Send(args) => run_send(args).await,
        Command::Status(args) => run_status(args).await,
        Command::Cancel(args) => run_cancel(args).await,
        Command::Show(args) => run_show(args).await,
        Command::Notify(args) => run_notify(args).await,
        Command::Say(args) => run_say(args).await,
        Command::Answer(args) => run_answer(args).await,
        Command::Watch(args) => run_watch(args).await,
        Command::Chat(args) => {
            let name = args.name.unwrap_or_else(|| {
                let login = std::env::var("USER").unwrap_or_else(|_| "you".into());
                let mut letters = login.chars();
                letters
                    .next()
                    .map(|first| first.to_uppercase().chain(letters).collect())
                    .unwrap_or(login)
            });
            panetone::chat::run(
                control_socket(args.control.socket)?,
                args.room,
                args.members,
                name,
            )
            .await
        }
        Command::Route(args) => run_route(args).await,
        Command::Output(args) => run_output(args).await,
        Command::Doctor(args) => run_doctor(args).await,
    }
}

#[derive(Clone, Copy)]
enum ProductionWorker {
    Events,
    Outbox,
    BusyTargets,
    ReturnTerminals,
    PendingReturns,
    Inbox,
    RouteHealth,
    Typing,
    Replies,
    Endchat,
    Rooms,
}

/// How long the daemon waits at startup for the Wakterm Agent API to answer.
const WAKTERM_STARTUP_WAIT: Duration = Duration::from_secs(300);

async fn run_production_daemon(args: ProductionArgs) -> Result<()> {
    let deadline = Duration::from_secs(10);
    let wakterm = WaktermCli::new(&args.wakterm_bin, &args.wakterm_socket, deadline);
    // At boot the mux server counts as started before it answers, and it
    // can take a minute or more to restore its panes, so the daemon waits for
    // it instead of failing its first runs.
    let waiting_since = Instant::now();
    let (version, capabilities, catalog) = loop {
        match tokio::try_join!(wakterm.version(), wakterm.capabilities(), wakterm.catalog()) {
            Ok(preflight) => break preflight,
            Err(error) if waiting_since.elapsed() < WAKTERM_STARTUP_WAIT => {
                tracing::warn!(error = %error, "Wakterm Agent API is not answering yet; waiting");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
            Err(error) => {
                return Err(error).context("preflight the live Wakterm Agent API");
            }
        }
    };
    if !capabilities.general_event_consumer_enabled() {
        bail!("production requires Wakterm capability event_stream.v1");
    }
    let live_routes = wakterm
        .live_routes()
        .await
        .context("preflight Wakterm effective route titles")?;
    tracing::info!(
        wakterm_version = %version,
        capabilities = ?capabilities.capabilities,
        live_routes = live_routes.routes().len(),
        "Wakterm production preflight succeeded"
    );

    let (channels, telegram, signal) = production_channels(&args, deadline)?;
    let store = StoreHandle::open(&args.database).context("open production store")?;
    let event_cursor = if args.replay_offline_output {
        store
            .initialize_event_cursor(catalog.as_of_event_sequence)
            .await
            .context("initialize Wakterm event cursor")?
    } else {
        let head = catalog.as_of_event_sequence;
        let resume = match store
            .status()
            .await
            .context("read event cursor")?
            .event_cursor
        {
            Some(cursor) if cursor < head => resume_cursor(
                &offline_events(&wakterm, cursor, head).await?,
                head,
                wall_now_ms(),
            ),
            _ => head,
        };
        store
            .rebaseline_event_cursor(resume)
            .await
            .context("skip stale offline Wakterm output")?;
        resume
    };
    if let Some((poller, _)) = telegram.as_ref()
        && store
            .get_metadata("telegram_update_offset".into())
            .await
            .context("read Telegram update offset")?
            .is_none()
    {
        let baseline = poller
            .poll(-1, 0, &Default::default())
            .await
            .context("initialize Telegram update offset")?;
        store
            .set_metadata(
                "telegram_update_offset".into(),
                baseline.next_offset.max(0).to_string(),
            )
            .await
            .context("persist Telegram update offset")?;
    }
    tracing::info!(
        event_cursor,
        replay_offline_output = args.replay_offline_output,
        "durable cursors are initialized"
    );
    let server = ControlServer::bind(&args.socket)
        .await
        .context("bind Panetone control socket")?;
    let mut supervisor = Supervisor::new();
    let archives = ChatArchives::parse(&args.chat_archives)
        .map_err(|error| anyhow::anyhow!("PANETONE_CHAT_ARCHIVES: {error}"))?;
    let handler = Arc::new(
        ProductionService::new(
            store.clone(),
            wakterm,
            channels,
            supervisor.handle(),
            capabilities.capabilities.iter().cloned().collect(),
            args.socket.clone(),
        )
        .with_chat_archives(archives.clone())
        .with_feed_directory(
            args.database
                .parent()
                .unwrap_or(Path::new("."))
                .join("feed-attachments"),
        ),
    );
    let created_routes = handler
        .reconcile_live_routes(&live_routes)
        .await
        .map_err(|error| anyhow::anyhow!("reconcile live Wakterm routes: {error}"))?;
    tracing::info!(created_routes, "live Wakterm routes are reconciled");

    let control_shutdown = supervisor.shutdown_receiver();
    let control_handler = handler.clone();
    supervisor.spawn("control", TaskPolicy::Critical, async move {
        server
            .run(control_handler, control_shutdown)
            .await
            .map_err(|error| error.to_string())
    });
    let worker_period = Duration::from_millis(args.worker_poll_ms.max(100));
    for (name, worker) in [
        ("wakterm-events", ProductionWorker::Events),
        ("outbox", ProductionWorker::Outbox),
        ("busy-targets", ProductionWorker::BusyTargets),
        ("return-terminals", ProductionWorker::ReturnTerminals),
        ("pending-returns", ProductionWorker::PendingReturns),
        ("inbox", ProductionWorker::Inbox),
        ("route-health", ProductionWorker::RouteHealth),
        ("typing", ProductionWorker::Typing),
        ("replies", ProductionWorker::Replies),
        ("endchat", ProductionWorker::Endchat),
        ("rooms", ProductionWorker::Rooms),
    ] {
        let service = handler.clone();
        let shutdown = supervisor.shutdown_receiver();
        let health = supervisor.handle();
        // Agent registration changes slowly, and each check reads two Wakterm lists.
        let period = match worker {
            ProductionWorker::RouteHealth => Duration::from_secs(60),
            // Telegram clears a typing indicator after about five seconds.
            ProductionWorker::Typing => Duration::from_secs(4),
            // Reminders wait 30 seconds after a turn, so a coarse period loses
            // nothing and keeps Wakterm calls down while replies are owed.
            ProductionWorker::Replies => Duration::from_secs(5),
            _ => worker_period,
        };
        supervisor.spawn(name, TaskPolicy::Critical, async move {
            run_periodic(
                name,
                health,
                period,
                Duration::from_secs(1),
                shutdown,
                || run_production_worker(&service, worker),
            )
            .await
        });
    }
    if let Some((poller, owner)) = telegram {
        let ingestor = InboundIngestor::new(store.clone()).with_chat_archives(archives.clone());
        let channel_store = store.clone();
        let channel_service = handler.clone();
        let shutdown = supervisor.shutdown_receiver();
        supervisor.spawn("telegram-inbound", TaskPolicy::Critical, async move {
            telegram_loop(
                poller,
                owner,
                ingestor,
                channel_store,
                channel_service,
                shutdown,
            )
            .await
        });
    }
    for (index, (socket, account, owner, data_directory)) in signal.into_iter().enumerate() {
        let ingestor = InboundIngestor::new(store.clone()).with_chat_archives(archives.clone());
        let shutdown = supervisor.shutdown_receiver();
        // The first account is the default one.
        let default = index == 0;
        let name = if default {
            "signal-inbound".to_owned()
        } else {
            format!("signal-inbound-{index}")
        };
        supervisor.spawn(name, TaskPolicy::Critical, async move {
            signal_loop(
                socket,
                account,
                owner,
                data_directory,
                default,
                ingestor,
                shutdown,
            )
            .await
        });
    }
    supervisor
        .run_until(shutdown_signal())
        .await
        .context("supervise production daemon")?;
    store.shutdown().await.context("stop store owner")?;
    Ok(())
}

type TelegramRuntime = (TelegramPoller, String);
/// Socket, account, owner, and a signal-cli data directory other than the default.
type SignalRuntime = (PathBuf, String, String, Option<PathBuf>);

type ProductionChannels = (RealChannels, Option<TelegramRuntime>, Vec<SignalRuntime>);

/// How long a Telegram request may take. Telegram sometimes stalls for tens of
/// seconds; a shorter deadline abandons posts that would have gone through,
/// leaving them possibly posted and inviting a duplicate on retry.
const TELEGRAM_DEADLINE: Duration = Duration::from_secs(45);

fn production_channels(args: &ProductionArgs, deadline: Duration) -> Result<ProductionChannels> {
    let mut channels = RealChannels::default();
    let tokens = [
        ("claude", args.telegram_claude_token.as_ref()),
        ("codex", args.telegram_codex_token.as_ref()),
        ("gemini", args.telegram_gemini_token.as_ref()),
        ("opencode", args.telegram_opencode_token.as_ref()),
    ];
    let telegram = match (
        args.telegram_chat,
        args.telegram_claude_token.as_ref(),
        args.telegram_owner.as_ref(),
    ) {
        (None, None, None) if tokens.iter().all(|(_, token)| token.is_none()) => None,
        (Some(chat), Some(primary), Some(owner)) => {
            for (harness, token) in tokens
                .into_iter()
                .filter_map(|(name, token)| token.map(|token| (name, token)))
            {
                channels.telegram_by_harness.insert(
                    harness.into(),
                    TelegramClient::new(&args.telegram_api_base, token, chat, TELEGRAM_DEADLINE)?,
                );
            }
            channels.telegram = channels.telegram_by_harness.get("claude").cloned();
            Some((
                TelegramPoller::telegram(
                    &args.telegram_api_base,
                    primary,
                    chat,
                    args.database.with_file_name("attachments").join("telegram"),
                    Duration::from_secs(35),
                )?,
                owner.clone(),
            ))
        }
        _ => bail!(
            "Telegram requires WAK_TG_CHAT, WAK_TG_TOKEN_CLAUDE, and WAK_TG_OWNER together; other harness tokens cannot poll inbound"
        ),
    };

    let signal = match (
        args.signal_socket.as_ref(),
        args.signal_account.as_ref(),
        args.signal_owner.as_ref(),
    ) {
        (None, None, None) => Vec::new(),
        (Some(socket), Some(account), Some(owner)) => {
            channels.signal = Some(SignalClient::new(socket, account, deadline));
            vec![(socket.clone(), account.clone(), owner.clone(), None)]
        }
        _ => bail!("Signal requires WAK_SIG_SOCKET, WAK_SIG_ACCOUNT, and WAK_SIG_OWNER together"),
    };
    let mut signal = signal;
    for pair in &args.signal_extra_accounts {
        let (Some((account, rest)), Some((_, _, owner, _))) =
            (pair.split_once('='), signal.first())
        else {
            bail!(
                "WAK_SIG_EXTRA_ACCOUNTS takes ACCOUNT=SOCKET[=DATA_DIR] entries and requires the default Signal account"
            );
        };
        let (socket, data_directory) = match rest.split_once('=') {
            Some((socket, directory)) => (socket, Some(PathBuf::from(directory.trim()))),
            None => (rest, None),
        };
        let (account, socket) = (account.trim(), PathBuf::from(socket.trim()));
        if account.is_empty() || channels.signal_client(Some(account)).is_some() {
            bail!("WAK_SIG_EXTRA_ACCOUNTS names an empty or repeated account");
        }
        channels
            .signal_extra
            .push(SignalClient::new(&socket, account, deadline));
        signal.push((socket, account.to_owned(), owner.clone(), data_directory));
    }

    Ok((channels, telegram, signal))
}

/// The Wakterm events after `cursor` up to `head`, produced while Panetone was
/// stopped. A cursor older than Wakterm retains yields none.
async fn offline_events(wakterm: &WaktermCli, cursor: u64, head: u64) -> Result<Vec<EventRecord>> {
    let mut events = Vec::new();
    let mut after = cursor;
    while after < head {
        match wakterm
            .event_page(after, 1000)
            .await
            .context("read offline Wakterm events")?
        {
            EventRead::Events {
                events: page,
                next_after_sequence,
                ..
            } if next_after_sequence > after => {
                events.extend(page.into_iter().filter(|event| event.sequence <= head));
                after = next_after_sequence;
            }
            _ => break,
        }
    }
    Ok(events)
}

/// Shows a form's current answers. A failed edit leaves the earlier text,
/// so it is logged rather than failing the inbound worker.
async fn edit_form_message(poller: &TelegramPoller, update: &FormUpdate) {
    if let Err(error) = poller
        .edit_message(update.message_id, &update.text, &update.actions)
        .await
    {
        tracing::warn!(message_id = update.message_id, error = %error, "question form edit failed");
    }
}

/// Shows a tap's outcome on the button. The tap has already been applied, and
/// Telegram refuses an answer once the tap is too old, as after a slow
/// approval, so a failure is only logged; the stopped loop would otherwise
/// apply the same taps again.
async fn answer_tap(poller: &TelegramPoller, query_id: &str, text: &str) {
    if let Err(error) = poller.answer_callback(query_id, text).await {
        tracing::warn!(error = %error, "Telegram button tap could not be answered");
    }
}

async fn remove_approval_buttons(poller: &TelegramPoller, message_id: i64) {
    if let Err(error) = poller.remove_buttons(message_id).await {
        tracing::warn!(message_id, error = %error, "answered approval's buttons were not removed");
    }
}

/// Telegram limits callback answers to 200 characters.
fn callback_text(text: &str) -> String {
    match text.char_indices().nth(199) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_string(),
    }
}

async fn run_production_worker(
    service: &ProductionService,
    worker: ProductionWorker,
) -> Result<(), String> {
    match worker {
        ProductionWorker::Events => {
            service.event_once().await? + service.strip_closed_approval_buttons().await?
        }
        ProductionWorker::Outbox => service.outbox_once().await?,
        ProductionWorker::BusyTargets => service.busy_once().await?,
        ProductionWorker::ReturnTerminals => service.terminal_once().await?,
        ProductionWorker::PendingReturns => service.pending_return_once().await?,
        ProductionWorker::Inbox => service.inbox_once().await?,
        ProductionWorker::RouteHealth => service.route_health_once().await?,
        ProductionWorker::Replies => service.replies_once().await?,
        ProductionWorker::Endchat => service.endchat_once().await?,
        ProductionWorker::Rooms => service.rooms_once().await?,
        // The indicator is cosmetic, so a failed pass is not a daemon problem.
        ProductionWorker::Typing => service.typing_once().await.unwrap_or_else(|error| {
            tracing::debug!(error = %error, "typing indicator pass failed");
            0
        }),
    };
    Ok(())
}

async fn telegram_loop(
    poller: TelegramPoller,
    owner: String,
    ingestor: InboundIngestor,
    store: StoreHandle,
    service: Arc<ProductionService>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    let mut consecutive_failures = 0_u32;
    loop {
        if *shutdown.borrow() {
            return Ok(());
        }
        let cursor = store
            .get_metadata("telegram_update_offset".into())
            .await
            .map_err(|error| error.to_string())?;
        if cursor.is_none() {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = shutdown.changed() => continue,
            }
            continue;
        }
        let offset = cursor
            .as_deref()
            .unwrap_or_default()
            .parse::<i64>()
            .map_err(|_| "stored Telegram update offset is invalid".to_string())?;
        let groups = ingestor
            .telegram_groups()
            .await
            .map_err(|error| error.to_string())?;
        let mut batch = match poller.poll(offset, 1, &groups).await {
            Ok(batch) => {
                consecutive_failures = 0;
                batch
            }
            Err(error) => {
                let Some(delay) =
                    telegram_poll_retry_delay(&error, consecutive_failures.saturating_add(1))
                else {
                    return Err(error.to_string());
                };
                consecutive_failures = consecutive_failures.saturating_add(1);
                tracing::warn!(
                    error = %error,
                    retry_after_ms = delay.as_millis(),
                    "Telegram polling failed; retrying"
                );
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            return Ok(());
                        }
                    }
                }
                continue;
            }
        };
        let approvals = std::mem::take(&mut batch.approvals);
        for approval in approvals {
            let result = if approval.sender_id == owner {
                service.resolve_telegram_approval(&approval).await
            } else {
                Err(ApprovalTapError::Failed(
                    "Only the configured owner can answer approvals".into(),
                ))
            };
            // Other copies of the question lose their buttons once the agent
            // moves on.
            let answer = match result {
                Ok(label) => {
                    remove_approval_buttons(&poller, approval.message_id).await;
                    format!("Applied: {label}")
                }
                Err(ApprovalTapError::Closed) => {
                    remove_approval_buttons(&poller, approval.message_id).await;
                    "This question already closed in the pane, so nothing was sent.".to_string()
                }
                Err(ApprovalTapError::Failed(error)) => {
                    tracing::warn!(
                        request_id = %approval.request_id,
                        error = %error,
                        "Telegram approval response was rejected"
                    );
                    // Wakterm's reason says what happened to the menu, such as
                    // which row its cursor was left on.
                    let reason = error.rsplit("reason: \"").next().unwrap_or(&error);
                    let reason = reason.split('"').next().unwrap_or(reason);
                    format!("Not applied: {}", truncate_chars(reason, 180))
                }
            };
            answer_tap(&poller, &approval.query_id, &answer).await;
        }
        for tap in std::mem::take(&mut batch.form_taps) {
            let result = if tap.sender_id == owner {
                service.answer_form_tap(&tap).await
            } else {
                Err("Only the configured owner can answer questions".into())
            };
            let toast = match result {
                Ok(update) => {
                    edit_form_message(&poller, &update).await;
                    update.toast
                }
                Err(error) => {
                    tracing::warn!(request_id = %tap.request_id, error = %error, "question form tap was rejected");
                    error
                }
            };
            answer_tap(&poller, &tap.query_id, &callback_text(&toast)).await;
        }
        for query_id in std::mem::take(&mut batch.unknown_taps) {
            answer_tap(&poller, &query_id, "This button is no longer valid").await;
        }
        // The owner's reply to a question form message is a typed answer, not
        // a prompt. Who else may write where is checked as the batch is kept.
        let mut prompts = Vec::with_capacity(batch.messages.len());
        for message in std::mem::take(&mut batch.messages) {
            if message.sender_id.as_deref() != Some(owner.as_str()) {
                prompts.push(message);
                continue;
            }
            match service.answer_form_reply(&message).await {
                Ok(None) => prompts.push(message),
                Ok(Some(update)) => edit_form_message(&poller, &update).await,
                Err(error) => {
                    tracing::warn!(error = %error, "question form reply was rejected");
                }
            }
        }
        batch.messages = prompts;
        ingestor
            .persist_telegram_batch("telegram_update_offset", batch, &owner, wall_now_ms())
            .await
            .map_err(|error| error.to_string())?;
    }
}

fn telegram_poll_retry_delay(
    error: &ChannelDeliveryError,
    consecutive_failures: u32,
) -> Option<Duration> {
    let exponent = consecutive_failures.saturating_sub(1).min(5);
    let backoff = Duration::from_secs((1_u64 << exponent).min(30));
    match error {
        ChannelDeliveryError::RateLimited {
            retry_after_secs, ..
        } => Some(backoff.max(Duration::from_secs(*retry_after_secs))),
        ChannelDeliveryError::Timeout(_) | ChannelDeliveryError::Transport(_) => Some(backoff),
        _ => None,
    }
}

async fn signal_loop(
    socket: PathBuf,
    account: String,
    owner: String,
    data_directory: Option<PathBuf>,
    default: bool,
    ingestor: InboundIngestor,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    let receiver = SignalReceiver {
        account: &account,
        default,
    };
    let mut subscriber = None;
    let mut consecutive_failures = 0_u32;
    loop {
        if subscriber.is_none() {
            match SignalSubscriber::connect(&socket, &account, Duration::from_secs(35)).await {
                Ok(connected) => {
                    subscriber = Some(match &data_directory {
                        Some(directory) => connected.with_data_directory(directory),
                        None => connected,
                    });
                    consecutive_failures = 0;
                }
                Err(error) => {
                    let Some(delay) =
                        signal_retry_delay(&error, consecutive_failures.saturating_add(1))
                    else {
                        return Err(error.to_string());
                    };
                    consecutive_failures = consecutive_failures.saturating_add(1);
                    tracing::warn!(
                        error = %error,
                        retry_after_ms = delay.as_millis(),
                        "Signal subscription failed; retrying"
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        changed = shutdown.changed() => {
                            if changed.is_err() || *shutdown.borrow() {
                                return Ok(());
                            }
                        }
                    }
                    continue;
                }
            }
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            message = subscriber.as_mut().expect("subscriber was connected").next() => {
                match message {
                    Ok(message) => {
                        consecutive_failures = 0;
                        ingestor
                            .persist_signal(message, &owner, receiver, wall_now_ms())
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                    Err(error) => {
                        let Some(delay) = signal_retry_delay(
                            &error,
                            consecutive_failures.saturating_add(1),
                        ) else {
                            return Err(error.to_string());
                        };
                        consecutive_failures = consecutive_failures.saturating_add(1);
                        subscriber = None;
                        tracing::warn!(
                            error = %error,
                            retry_after_ms = delay.as_millis(),
                            "Signal subscription disconnected; retrying"
                        );
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() {
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn truncate_chars(text: &str, limit: usize) -> String {
    match text.char_indices().nth(limit) {
        Some((end, _)) => format!("{}...", &text[..end]),
        None => text.to_owned(),
    }
}

fn signal_retry_delay(error: &ChannelDeliveryError, consecutive_failures: u32) -> Option<Duration> {
    let exponent = consecutive_failures.saturating_sub(1).min(5);
    let backoff = Duration::from_secs((1_u64 << exponent).min(30));
    match error {
        ChannelDeliveryError::Timeout(_) | ChannelDeliveryError::Transport(_) => Some(backoff),
        _ => None,
    }
}

fn wall_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn run_send(args: SendArgs) -> Result<()> {
    let socket = control_socket(args.control.socket)?;
    let mut sender = args.sender.clone();
    let source_agent = match (args.source_pane_id, &args.source) {
        _ if sender.is_some() => None,
        (Some(_), _) => None,
        (None, None) => match wakterm_caller().await {
            Ok(agent) => Some(agent),
            // A systemd service outside Wakterm sends one-way under its unit's
            // name, as if it had passed --as.
            Err(error) => match service_sender().filter(|_| !args.reply) {
                Some(name) => {
                    sender = Some(name);
                    None
                }
                None => {
                    return Err(error.context(
                        "cannot identify the calling Wakterm agent; outside Wakterm, pass --as NAME",
                    ));
                }
            },
        },
        (None, Some(_)) => wakterm_caller().await.ok(),
    };
    let several = args.targets.len() > 1;
    let base_id = args.id.unwrap_or_else(Uuid::new_v4);
    let sends = args.targets.iter().map(|target| {
        let id = if several {
            Uuid::new_v5(&base_id, target.as_bytes())
        } else {
            base_id
        };
        let params = SendParams {
            source: args.source.clone(),
            target: target.clone(),
            message: args.message.clone(),
            source_pane_id: args.source_pane_id,
            source_agent: source_agent.clone(),
            sender: sender.clone(),
            return_final: false,
            reply: args.reply,
            mode: args.mode.map(SendMode::from),
            queue: args.queue,
            urgent: args.urgent,
            timeout_ms: 0,
        };
        let socket = &socket;
        async move {
            let response = request(
                socket,
                &ControlRequest {
                    schema: CONTROL_SCHEMA.into(),
                    id,
                    method: "send".into(),
                    params: serde_json::to_value(params)?,
                },
            )
            .await;
            anyhow::Ok((target, id, response))
        }
    });
    let mut results = Vec::new();
    for send in sends {
        results.push(send.await);
    }
    if !several {
        let (_, _, response) = results.into_iter().next().expect("one target")?;
        let response = response?;
        println!("{}", serde_json::to_string_pretty(&response)?);
        return if response.ok {
            Ok(())
        } else {
            bail!("send was rejected")
        };
    }
    // One line per target, in the order given.
    let mut rejected = 0;
    for result in results {
        let (target, id, response) = result?;
        let line = match response {
            Ok(response) if response.ok => {
                let result = response.result.unwrap_or_default();
                json!({
                    "target": target,
                    "request_id": id,
                    "accepted": result["accepted"],
                    "delivery_state": result["delivery_state"],
                    "reply_pending": result["reply_pending"],
                })
            }
            Ok(response) => {
                rejected += 1;
                json!({
                    "target": target,
                    "request_id": id,
                    "accepted": false,
                    "error": response.error.map(|error| error.message),
                })
            }
            Err(error) => {
                rejected += 1;
                json!({
                    "target": target,
                    "request_id": id,
                    "accepted": false,
                    "error": error.to_string(),
                })
            }
        };
        println!("{line}");
    }
    if rejected > 0 {
        bail!("{rejected} of the sends were rejected or may not be held; retry with the same --id")
    }
    Ok(())
}

/// The name of the systemd unit this command runs in, when it runs in a
/// service of its own rather than in a Wakterm pane or a terminal session.
fn service_sender() -> Option<String> {
    if ["WAKTERM_PANE", "CODEX_THREAD_ID"]
        .iter()
        .any(|name| std::env::var_os(name).is_some())
    {
        return None;
    }
    unit_of_cgroup(&std::fs::read_to_string("/proc/self/cgroup").ok()?)
}

/// The service a process's cgroup names as its own, the last path component,
/// without the `.service` suffix. Wakterm panes sit in a cgroup below the
/// mux server's service, so they name none.
fn unit_of_cgroup(cgroup: &str) -> Option<String> {
    let path = cgroup.lines().find_map(|line| line.strip_prefix("0::"))?;
    let unit = path.rsplit('/').next()?.strip_suffix(".service")?;
    (!unit.is_empty() && !unit.starts_with("wakterm")).then(|| unit.to_owned())
}

/// Asks Wakterm which live agent this command runs for. Wakterm resolves it
/// from the inherited environment, including managed Codex tool commands that
/// run outside the agent's pane, so the environment must be passed unchanged.
async fn wakterm_caller() -> Result<SourceAgent> {
    let binary = std::env::var_os("WAKTERM_BIN").unwrap_or_else(|| "wakterm".into());
    let output = tokio::process::Command::new(&binary)
        .args(["--skip-config", "cli", "--prefer-mux", "--no-auto-start"])
        .args(["agent", "caller"])
        .stdin(std::process::Stdio::null())
        .output()
        .await
        .with_context(|| format!("failed to run {}", Path::new(&binary).display()))?;
    if !output.status.success() {
        bail!(
            "wakterm agent caller failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    let caller: Value = serde_json::from_slice(&output.stdout)
        .context("wakterm agent caller returned invalid JSON")?;
    serde_json::from_value(caller["agent"].clone())
        .context("wakterm agent caller returned no agent identity")
}

async fn run_cancel(args: CancelArgs) -> Result<()> {
    let socket = control_socket(args.control.socket)?;
    let response = request(
        &socket,
        &ControlRequest {
            schema: CONTROL_SCHEMA.into(),
            id: Uuid::new_v4(),
            method: "reply.cancel".into(),
            params: json!({"request_id": args.request_id}),
        },
    )
    .await?;
    println!("{}", serde_json::to_string_pretty(&response)?);
    if response.ok {
        Ok(())
    } else {
        bail!("cancel was rejected")
    }
}

async fn run_show(args: ShowArgs) -> Result<()> {
    let socket = control_socket(args.control.socket)?;
    let response = request(
        &socket,
        &ControlRequest {
            schema: CONTROL_SCHEMA.into(),
            id: Uuid::new_v4(),
            method: "request.show".into(),
            params: json!({"request_id": args.request_id}),
        },
    )
    .await?;
    if !response.ok {
        println!("{}", serde_json::to_string_pretty(&response)?);
        bail!("the request could not be shown")
    }
    let result = response.result.unwrap_or_default();
    let field = |name: &str| result[name].as_str().unwrap_or_default();
    println!(
        "From: {}\nTo: {}\nRequest ID: {}\n\n{}",
        field("from"),
        field("to"),
        field("request_id"),
        field("message")
    );
    Ok(())
}

/// The message argument, or standard input when it is omitted.
fn message_or_stdin(message: Option<String>) -> Result<String> {
    match message {
        Some(message) => Ok(message),
        None => {
            let mut body = String::new();
            std::io::Read::read_to_string(&mut std::io::stdin(), &mut body)
                .context("read the message from standard input")?;
            Ok(body)
        }
    }
}

async fn run_answer(args: AnswerArgs) -> Result<()> {
    let socket = control_socket(args.control.socket)?;
    let params = AnswerParams {
        title: args.title,
        action: args.action,
        via: args.via,
    };
    let response = request(
        &socket,
        &ControlRequest {
            schema: CONTROL_SCHEMA.into(),
            id: Uuid::new_v4(),
            method: "answer".into(),
            params: serde_json::to_value(params)?,
        },
    )
    .await?;
    println!("{}", serde_json::to_string(&response)?);
    if response.ok {
        Ok(())
    } else {
        bail!("the answer was rejected")
    }
}

async fn run_say(args: SayArgs) -> Result<()> {
    let socket = control_socket(args.control.socket)?;
    let params = SayParams {
        title: args.title,
        body: message_or_stdin(args.message)?,
        id: args.id,
        via: args.via,
    };
    let response = request(
        &socket,
        &ControlRequest {
            schema: CONTROL_SCHEMA.into(),
            id: Uuid::new_v4(),
            method: "say".into(),
            params: serde_json::to_value(params)?,
        },
    )
    .await?;
    println!("{}", serde_json::to_string(&response)?);
    if response.ok {
        Ok(())
    } else {
        bail!("the message was rejected")
    }
}

async fn run_notify(args: NotifyArgs) -> Result<()> {
    let socket = control_socket(args.control.socket)?;
    let body = message_or_stdin(args.message)?;
    let params = NotifyParams {
        title: args.title,
        body,
        id: args.id,
        from: args.from,
    };
    let response = request(
        &socket,
        &ControlRequest {
            schema: CONTROL_SCHEMA.into(),
            id: Uuid::new_v4(),
            method: "notify".into(),
            params: serde_json::to_value(params)?,
        },
    )
    .await?;
    println!("{}", serde_json::to_string(&response)?);
    if response.ok {
        Ok(())
    } else {
        bail!("the notice was rejected")
    }
}

/// Prints each post of the feed as one JSON line, as Panetone makes them, and
/// keeps going across daemon restarts. A reader saves each line's `seq` and
/// passes the last one to `--after` when it starts again.
async fn run_watch(args: WatchArgs) -> Result<()> {
    use std::io::Write;
    let socket = control_socket(args.control.socket)?;
    let mut after = args.after;
    let mut stdout = std::io::stdout().lock();
    loop {
        let page = request(
            &socket,
            &ControlRequest {
                schema: CONTROL_SCHEMA.into(),
                id: Uuid::new_v4(),
                method: "feed".into(),
                params: serde_json::to_value(FeedParams { after, limit: None })?,
            },
        )
        .await;
        let result = match page {
            Ok(response) if response.ok => response.result.unwrap_or_default(),
            Ok(response) => bail!("the feed was refused: {:?}", response.error),
            // The daemon is restarting; the position read so far is kept.
            Err(error) => {
                eprintln!("panetone watch: {error}; retrying");
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
        };
        let items = result["items"].as_array().cloned().unwrap_or_default();
        for item in &items {
            writeln!(stdout, "{item}")?;
        }
        stdout.flush()?;
        let next = result["next"].as_i64();
        let moved = next.is_some() && next != after;
        after = next.or(after);
        if !moved || items.is_empty() {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

async fn run_status(args: StatusArgs) -> Result<()> {
    let socket = control_socket(args.control.socket)?;
    let response = request(
        &socket,
        &ControlRequest {
            schema: CONTROL_SCHEMA.into(),
            id: Uuid::new_v4(),
            method: "status".into(),
            params: Value::Null,
        },
    )
    .await?;
    if args.json {
        println!("{}", serde_json::to_string(&response)?);
    } else {
        println!("{}", serde_json::to_string_pretty(&response)?);
    }
    if response.ok {
        Ok(())
    } else {
        bail!("status request failed")
    }
}

async fn run_route(args: RouteArgs) -> Result<()> {
    let (socket, method, params) = match args.command {
        RouteCommand::List(args) => (
            control_socket(args.control.socket)?,
            "route.list",
            Value::Null,
        ),
        RouteCommand::Inspect(args) => (
            control_socket(args.control.socket)?,
            "route.inspect",
            serde_json::to_value(RouteInspectParams { title: args.title })?,
        ),
        RouteCommand::Ensure(args) => (
            control_socket(args.control.socket)?,
            "route.ensure",
            serde_json::to_value(RouteEnsureParams {
                title: args.title,
                telegram_topic_id: args.telegram_topic_id,
                telegram_group_chat_id: args.telegram_group_chat_id,
                telegram_allow_members: args.telegram_allow_members,
                signal_group_id: args.signal_group_id,
                signal_allow_members: args.signal_allow_members,
                signal_account: args.signal_account,
                signal_direct: args.signal_direct,
                endchat_profile: args.endchat_profile,
                transcribe: args.transcribe.map(|value| value == "on"),
            })?,
        ),
    };
    let response = request(
        &socket,
        &ControlRequest {
            schema: CONTROL_SCHEMA.into(),
            id: Uuid::new_v4(),
            method: method.into(),
            params,
        },
    )
    .await?;
    println!("{}", serde_json::to_string(&response)?);
    if response.ok {
        Ok(())
    } else {
        bail!("route request failed")
    }
}

async fn run_output(args: OutputArgs) -> Result<()> {
    match args.command {
        OutputCommand::Wait(args) => run_output_wait(args).await,
    }
}

async fn run_output_wait(args: OutputWaitArgs) -> Result<()> {
    if args.timeout_ms == 0 || args.poll_ms == 0 {
        bail!("--timeout-ms and --poll-ms must be positive");
    }
    let socket = control_socket(args.control.socket)?;
    let started = Instant::now();
    loop {
        let response = request(
            &socket,
            &ControlRequest {
                schema: CONTROL_SCHEMA.into(),
                id: Uuid::new_v4(),
                method: "output.disposition".into(),
                params: serde_json::to_value(OutputDispositionParams {
                    route: args.route.clone(),
                    agent_id: args.agent_id.clone(),
                    incarnation_id: args.incarnation_id.clone(),
                    after_sequence: args.after_sequence,
                    expected_text: args.expect_text.clone(),
                })?,
            },
        )
        .await?;
        if !response.ok {
            println!("{}", serde_json::to_string(&response)?);
            bail!("output disposition request failed");
        }
        let disposition = response
            .result
            .as_ref()
            .and_then(|result| result.get("disposition"))
            .and_then(Value::as_str)
            .context("output disposition response is malformed")?;
        if disposition != "pending" {
            println!("{}", serde_json::to_string(&response)?);
            return if disposition == "projected" {
                Ok(())
            } else {
                bail!("Wakterm output disposition is {disposition}")
            };
        }
        if started.elapsed() >= Duration::from_millis(args.timeout_ms) {
            println!("{}", serde_json::to_string(&response)?);
            bail!("timed out waiting for Wakterm output disposition");
        }
        tokio::time::sleep(Duration::from_millis(args.poll_ms)).await;
    }
}

async fn run_doctor(args: DoctorArgs) -> Result<()> {
    let socket = control_socket(args.control.socket)?;
    let parent = socket
        .parent()
        .context("control socket requires a parent directory")?;
    let parent_check = private_directory_check(parent);
    let cli = WaktermCli::new(
        &args.wakterm_bin,
        &args.wakterm_socket,
        Duration::from_secs(5),
    );
    let wakterm_check = match tokio::try_join!(
        cli.version(),
        cli.capabilities(),
        cli.catalog(),
        cli.live_routes()
    ) {
        Ok((version, capabilities, catalog, live_routes)) => json!({
            "ok": true,
            "detail": "explicit Wakterm Agent API and effective-title preflight succeeded",
            "version": version,
            "socket": args.wakterm_socket,
            "capabilities": capabilities.capabilities,
            "general_event_consumer": capabilities.general_event_consumer_enabled(),
            "catalog_agents": catalog.agents.len(),
            "live_routes": live_routes.routes().len()
        }),
        Err(error) => json!({"ok": false, "detail": error.to_string()}),
    };
    let store = StoreHandle::open(&args.journal);
    let (store_check, opened) = match store {
        Ok(store) => match store.status().await {
            Ok(status) => {
                let degraded = status.failed_workflows > 0
                    || status.indeterminate_workflows > 0
                    || status.failed_outbox > 0
                    || status.indeterminate_outbox > 0
                    || status.unresolved_returns > 0;
                (
                    json!({
                        "ok": !degraded,
                        "detail": if degraded {
                            "schema is compatible, but durable failures require manual attention"
                        } else {
                            "schema is compatible and no durable failures are recorded"
                        },
                        "status": status
                    }),
                    Some(store),
                )
            }
            Err(error) => (
                json!({"ok": false, "detail": error.to_string()}),
                Some(store),
            ),
        },
        Err(error) => (json!({"ok": false, "detail": error.to_string()}), None),
    };
    let report = json!({
        "ok": parent_check["ok"] == true && store_check["ok"] == true && wakterm_check["ok"] == true,
        "mode": "adapter_preflight",
        "checks": {
            "runtime_directory": parent_check,
            "store": store_check,
            "wakterm_contract": wakterm_check,
            "production_connections": {
                "ok": true,
                "detail": "only the explicitly selected Wakterm Agent API was read; channel connections and prompt submission were disabled"
            }
        }
    });
    println!("{}", serde_json::to_string_pretty(&report)?);
    if let Some(store) = opened {
        store.shutdown().await?;
    }
    if report["ok"] == true {
        Ok(())
    } else {
        bail!("doctor found unsafe or incompatible local state")
    }
}

fn control_socket(socket: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(socket) = socket {
        return Ok(socket);
    }
    let runtime = std::env::var_os("XDG_RUNTIME_DIR")
        .filter(|value| !value.is_empty())
        .context("XDG_RUNTIME_DIR is not set; pass --socket or set PANETONE_CONTROL_SOCKET")?;
    let runtime = PathBuf::from(runtime);
    if !runtime.is_absolute() {
        bail!("XDG_RUNTIME_DIR must be an absolute path");
    }
    Ok(runtime.join("panetone/control.sock"))
}

fn private_directory_check(path: &Path) -> Value {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        match std::fs::symlink_metadata(path) {
            Ok(metadata)
                if metadata.is_dir()
                    && !metadata.file_type().is_symlink()
                    && metadata.permissions().mode() & 0o077 == 0 =>
            {
                json!({"ok": true, "detail": "directory is private"})
            }
            Ok(_) => {
                json!({"ok": false, "detail": "directory must be a real mode 0700 directory"})
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                json!({"ok": true, "detail": "directory will be created with mode 0700"})
            }
            Err(error) => json!({"ok": false, "detail": error.to_string()}),
        }
    }
    #[cfg(not(unix))]
    json!({"ok": false, "detail": "Unix sockets are required"})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_service_sends_under_its_unit_name_and_a_pane_does_not() {
        let unit = |path: &str| unit_of_cgroup(&format!("0::{path}\n"));
        let app = "/user.slice/user-1000.slice/user@1000.service/app.slice";
        assert_eq!(
            unit(&format!("{app}/p2-window-watch.service")).as_deref(),
            Some("p2-window-watch")
        );
        assert_eq!(
            unit(&format!("{app}/agent-notify@ci.service")).as_deref(),
            Some("agent-notify@ci")
        );
        // Panes, terminal sessions and Wakterm itself name no sender.
        assert_eq!(
            unit(&format!("{app}/wakterm-mux-server.service/wakterm-panes")),
            None
        );
        assert_eq!(unit(&format!("{app}/wakterm-mux-server.service")), None);
        assert_eq!(unit("/user.slice/user-1000.slice/session-3.scope"), None);
        assert_eq!(unit_of_cgroup("12:pids:/x.service\n"), None);
    }
    use panetone::domain::ChannelKind;

    fn production_args() -> ProductionArgs {
        ProductionArgs {
            socket: "/tmp/panetone-test.sock".into(),
            database: "/tmp/panetone-test.sqlite3".into(),
            wakterm_bin: "/bin/false".into(),
            wakterm_socket: "/tmp/wakterm-test.sock".into(),
            telegram_api_base: "http://127.0.0.1:1".into(),
            telegram_chat: None,
            telegram_claude_token: None,
            telegram_codex_token: None,
            telegram_gemini_token: None,
            telegram_opencode_token: None,
            telegram_owner: None,
            signal_socket: None,
            signal_account: None,
            signal_owner: None,
            signal_extra_accounts: Vec::new(),
            worker_poll_ms: 1000,
            replay_offline_output: false,
            chat_archives: String::new(),
        }
    }

    #[test]
    fn telegram_configuration_fails_closed_without_an_owner() {
        let mut args = production_args();
        args.telegram_chat = Some(-1001);
        args.telegram_claude_token = Some("test-token".into());
        let error = match production_channels(&args, Duration::from_secs(1)) {
            Ok(_) => panic!("Telegram unexpectedly started without an owner"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("WAK_TG_OWNER"));

        args.telegram_owner = Some("42".into());
        assert!(production_channels(&args, Duration::from_secs(1)).is_ok());
    }

    #[test]
    fn telegram_poll_retries_use_bounded_backoff_and_honor_rate_limits() {
        let transport = ChannelDeliveryError::Transport(ChannelKind::Telegram);
        assert_eq!(
            telegram_poll_retry_delay(&transport, 1),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            telegram_poll_retry_delay(&transport, 6),
            Some(Duration::from_secs(30))
        );
        assert_eq!(
            telegram_poll_retry_delay(&transport, u32::MAX),
            Some(Duration::from_secs(30))
        );

        let limited = ChannelDeliveryError::RateLimited {
            kind: ChannelKind::Telegram,
            retry_after_secs: 45,
        };
        assert_eq!(
            telegram_poll_retry_delay(&limited, 1),
            Some(Duration::from_secs(45))
        );

        let malformed = ChannelDeliveryError::Malformed(ChannelKind::Telegram);
        assert_eq!(telegram_poll_retry_delay(&malformed, 1), None);
    }

    #[test]
    fn signal_subscription_retries_only_temporary_failures() {
        let transport = ChannelDeliveryError::Transport(ChannelKind::Signal);
        assert_eq!(
            signal_retry_delay(&transport, 1),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            signal_retry_delay(&transport, 6),
            Some(Duration::from_secs(30))
        );
        assert_eq!(
            signal_retry_delay(&transport, u32::MAX),
            Some(Duration::from_secs(30))
        );

        let timeout = ChannelDeliveryError::Timeout(ChannelKind::Signal);
        assert_eq!(
            signal_retry_delay(&timeout, 2),
            Some(Duration::from_secs(2))
        );

        let malformed = ChannelDeliveryError::Malformed(ChannelKind::Signal);
        assert_eq!(signal_retry_delay(&malformed, 1), None);
    }
}
