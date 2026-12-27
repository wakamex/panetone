# Panetone

Panetone routes messages between Wakterm workspaces and Telegram or Signal.
Each durable route stores a workspace title and its Telegram topic, Signal
group, or both. Panetone resolves the current live agent through Wakterm before
each admission instead of persisting a process identity or writing directly to
terminal panes or provider session files.

The current implementation is Rust. The Python bridge is retained only in Git
history, and its stopped state snapshot is a cold historical artifact rather
than a rollback target.

## Current scope

- Observe agent lifecycle and output through Wakterm Agent API v1.
- Deliver output to Telegram and Signal.
- Attach workspace files to normal agent output through the same selected Telegram or Signal route.
- Create a durable route and Telegram topic when a live Wakterm agent title is
  first discovered, including agents started manually in a shell.
- Establish or inspect routes synchronously through the supported control API.
- Expose whether exact Wakterm assistant output was durably projected or left
  unrouted.
- Resolve routes from Wakterm's current effective tab titles.
- In a multi-agent tab, route replies to the agent that produced the quoted
  message, otherwise the last agent that produced output, otherwise the first
  live agent pane.
- Treat Debate group chats as ordinary routes with Signal bindings.
- Send one-way local messages between routes.
- Let a request ask for a reply that the target sends by tagging a message
  `[panetone:reply]`, with reminders until it does.
- Preserve accepted input, explicit pending output, event cursors, request
  UUIDs, and return state in one SQLite database.

Slack is removed.

## Build and verify

```sh
cargo build --locked --release
cargo test --locked
cargo clippy --locked --all-targets --all-features -- -D warnings
```

The production user unit runs `target/release/panetone` from this checkout and
uses the database at
`~/.local/state/panetone-rust/migration/panetone.sqlite3`. Inspect the exact
loaded unit before starting it:

```sh
systemctl --user cat panetone.service
systemctl --user start panetone.service
systemctl --user status panetone.service
journalctl --user -u panetone.service -f
```

The user unit is enabled and starts with the lingering user systemd manager.

## Configuration

The user service reads `/code/panetone/.env`. Telegram requires the chat,
Claude token, and authorized owner's numeric user ID together. Missing owner
configuration fails startup. Additional harness tokens select the sending
identity for output from that harness.

```text
WAK_TG_CHAT=-1000000000000
WAK_TG_TOKEN_CLAUDE=...
WAK_TG_TOKEN_CODEX=...
WAK_TG_TOKEN_GEMINI=...
WAK_TG_TOKEN_OPENCODE=...
WAK_TG_OWNER=123456789
```

Passive agent output produced while Panetone is stopped is skipped on the next startup unless it was observed in the last 10 minutes; a question an agent is still waiting on is always delivered. Output already captured in the outbox, accepted channel input, explicit workflows, and final returns remain durable and replay normally. Set `PANETONE_REPLAY_OFFLINE_OUTPUT=true` before a deliberate catch-up start. Telegram output is paced per bot token at one message every 3.1 seconds and honors longer server `retry_after` responses. Telegram polling retries rate limits and temporary transport or upstream errors inside the inbound worker, so those failures do not restart Panetone.

Managed Codex command approvals and blocking single-choice questions, plus observer-backed Claude single-choice questions, appear in the route's Telegram topic with Wakterm's advertised choices as inline buttons. Only `WAK_TG_OWNER` can resolve them. Panetone recovers the exact agent and incarnation from the durable event and delegates resolution to Wakterm. Codex is answered through its native app-server request. Wakterm validates a Claude question against the exact live transcript and submits the selected label to that pane's native question UI. Repeated buttons, replaced agents, and provider-resolved prompts are rejected as stale. The primary Telegram bot owns these interactive messages so the same bot also receives their callback updates.

A Claude question form with several questions or multi-select answers appears as one message listing every question, with a button per option. Tapping records an answer and updates the message, and a reply to the message such as `1: your answer` records a typed answer. Submit sends all answers through Wakterm, which checks Claude's review screen before submitting; "Chat about this" and Cancel close the form the other ways. This needs Wakterm's `question_form_answers.v1`; without it, a form is posted as text to answer in the agent's pane.

Signal is optional. All three variables are required when it is enabled:

```text
WAK_SIG_SOCKET=/run/signal-cli/socket
WAK_SIG_ACCOUNT=+15550000000
WAK_SIG_OWNER=+15551111111
```

Further Signal accounts, each with its own signal-cli daemon, let different routes appear in their groups under different bot names:

```text
WAK_SIG_EXTRA_ACCOUNTS=+15552222222=/run/user/1000/signal-cli-second.sock=/home/user/.local/share/signal-cli-second
```

The value holds comma-separated `ACCOUNT=SOCKET=DATA_DIR` entries, where `DATA_DIR` is the `--config` directory of that account's signal-cli daemon. Panetone gives agents the paths of received attachments under its `attachments` directory; without `DATA_DIR` it uses the default account's `signal-cli` data directory, which is wrong for a daemon that has its own. `WAK_SIG_ACCOUNT` remains the default account and serves every Signal group whose route names no account. `panetone route ensure TITLE --signal-group-id ID --signal-account +15552222222` moves a group to another configured account: messages for the group are then accepted only when they arrive on that account, and replies are sent through it. A group that two accounts have joined is therefore read and answered once, by the account its route names. To move a group between accounts, add the new account to the group, run `route ensure` with `--signal-account`, then remove the old account. Messages keep flowing through the old account until the `route ensure` and through the new one after it.

A route bound with `--signal-direct` also takes the direct messages that `WAK_SIG_OWNER` sends to the account serving its group. Such a message reaches the agent with `[direct message]` before it, and the agent's output goes back to the owner as a direct message from that account until a group or Telegram message arrives for the route. Direct messages from anyone else are dropped, and direct messages are left out of chat archives.

A route can be served by an [endchat](https://github.com/wakamex/endchat) profile instead of a Wakterm agent: `panetone route ensure TITLE --endchat-profile /absolute/profile/dir` (or `none` to undo it). The profile can also create the route, since it needs no Wakterm agent. Panetone then hands the route's channel messages and other agents' sends to `endchat serve` through the profile's control socket, and posts each agent message the profile appends to its `main/` log, honoring `[panetone:attach PATH]`, `[panetone:reply]` tags and `<panetone:no-reply>` as for a Wakterm agent. Reading starts at the end of the log when the route is switched, so earlier history is not posted. Each message the profile logs from a user starts or joins a turn, and each line in the profile's `turns.jsonl` ends one, so an endchat route gets reply reminders like a Wakterm agent.

A route can have audio transcribed before its agent sees it: `panetone route ensure TITLE --transcribe on` (or `off`). Each audio attachment, and each Telegram video note, is then followed in the message by a `[transcript: TEXT]` line, so the agent gets the file and its text in one message. The transcriber is any shell command, set in `PANETONE_TRANSCRIBE_COMMAND` in the daemon's environment, with `{input}` replaced by the audio file's path and `{output}` by the path of the plain-text transcript it writes. It runs through `/bin/sh` with the daemon's environment, whose `PATH` under systemd usually leaves out `~/.local/bin`, so name such tools by absolute path. If the command fails, writes nothing, or takes more than 60 seconds, the message is delivered with a `[transcription failed: REASON]` line instead. The transcript is saved with the message, so a retried delivery is not transcribed again.

Signal subscription timeouts and transport disconnects reconnect inside the inbound worker, so a signal-cli restart does not take down Panetone's control, Telegram, or outbound workers.

After authorization and routing, Panetone sends the message body unchanged except for sender labels on member-enabled Signal groups and attachment paths. An idle agent receives a normal admitted prompt. A busy agent receives immediate active-turn steering after Wakterm definitively confirms that admission did not write the prompt.
Channel, topic, update, and reply metadata remain internal and do not alter what the harness sees. Local `panetone send` delivers into a busy target's active turn the same way by default, and `--mode` chooses otherwise. Signal attachments are downloaded by signal-cli; Panetone appends their absolute local paths to the message so the harness can inspect them.
Telegram documents, audio files, voice notes, videos and video notes up to 20 MB are downloaded into an `attachments/telegram`
directory beside the database before the update cursor advances. A voice note is saved as `voice.ogg` (Ogg Opus) and a video note as `video-note.mp4`, since Telegram gives them no file name; agents transcribe them themselves. Telegram
photos use the largest available image size and the same durable download path.
Their absolute paths are appended to the message. Attachment-only Signal and
Telegram messages are supported.

To attach files to an outbound response, the harness places one standalone line per file anywhere in its normal assistant message:

```text
[panetone:attach /absolute/path/to/image.png]
[panetone:attach /absolute/path/to/another-image.jpg]
```

Panetone removes attachment directives outside fenced or indented code blocks, captures the files into the durable outbox, and sends them through the route's already selected Signal or Telegram binding. The harness does not name or inspect the transport. Up to 10 attachment directives are accepted per assistant message. Any regular file the agent's user can read may be attached; each file may be at most 10 MiB, and the combined payload may be at most 50 MiB. Multiple JPEG, PNG, and WebP files become one Telegram media group; a single image uses Telegram's photo presentation; other files, GIFs included, use its document presentation. So does an image Telegram refuses as a photo, whose width and height add up to more than 10,000 pixels or differ more than 20 times. Telegram cannot group photos with documents, so a message with both is sent as the photos, captioned with the text, followed by the other files. Signal receives the files as native attachments on one message. A missing, unreadable, oversized, or out-of-workspace file makes the whole attachment set a visible `Attachment unavailable:` notice and does not stall later output.

Signal routes are owner-only by default. A route bound with `panetone route ensure TITLE --signal-group-id ID --signal-allow-members` accepts every member of that exact Signal group and gives the harness the minimal sender context `<first name> says: <message>`. A message that starts with an attachment, such as a picture without a caption, has the label on a line above it, so every `[attached TYPE: PATH]` line stands alone. Unknown groups remain ignored.

A route can also have a Telegram group of its own, outside the owner's supergroup of route topics, so other people can join it without seeing any other route: `panetone route ensure TITLE --telegram-group-chat-id -100CHAT_ID --telegram-allow-members`. It works like a Signal group. Input is owner-only unless `--telegram-allow-members` is given, members get the same `<first name> says:` label, the agent's output goes to the group unless the owner last wrote in the route's topic, and approvals, waiting and unconfirmed notices and tagged replies stay in the route's topic. Messages are added to the route's chat archive like a Signal group's. Telegram groups are not end-to-end encrypted. The primary bot reads the group, so it must be a member with [privacy mode](https://core.telegram.org/bots/features#privacy-mode) turned off, or an administrator, and the bot of the harness that serves the route posts there, so it must be a member too. The bot's updates from any chat no route is bound to are skipped.
On every route, an assistant response consisting exactly of `<panetone:no-reply>` after trimming whitespace is durably recorded as suppressed and is not sent to Signal or Telegram. Normal responses and failure notices remain visible.

## Commands

Client commands use `$XDG_RUNTIME_DIR/panetone/control.sock` by default. `PANETONE_CONTROL_SOCKET` overrides that path, and an explicit `--socket` takes precedence over both.

Inspect the running daemon:

```sh
target/release/panetone status
```

List every configured send target and its current availability:

```sh
target/release/panetone route list
```

The JSON result is sorted by title. An available entry includes every live agent currently sharing that route, with its Wakterm `name`. Channel bindings are omitted from the listing. When a route has several live agents, `panetone send --to` takes one agent's name instead of the route title.

Manual Wakterm agents are discovered automatically from their effective title.
Use `route ensure` when a launcher needs synchronous confirmation that the
route exists before it sends a bootstrap prompt:

```sh
target/release/panetone route ensure infobase
```

The result includes the exact live agent and incarnation plus an event-cursor
baseline. After sending a bootstrap prompt through Wakterm, wait until its
first assistant output is durably projected:

```sh
target/release/panetone output wait \
  --route infobase \
  --agent-id detected-pane-14 \
  --incarnation-id INCARNATION_ID \
  --after EVENT_CURSOR \
  --expect-text READY
```

The wait exits successfully only for `projected`. It fails immediately for
`unrouted` or `misrouted` output. This reads Panetone's existing durable event
disposition and does not use the SQLite file or retired Python state.

Send a one-way message from a Wakterm agent. The CLI asks `wakterm agent caller` for the exact calling agent, which works for pane harnesses and for managed Codex tool commands that run outside the pane, and derives the route from that agent:

```sh
target/release/panetone send \
  --to wakterm \
  "Investigate the observer bug"
```

An idle target starts a normal new turn. `--mode` says when a busy one reads the message, on every harness:

- `steer`, the default: its running turn reads it after the current step. A harness that cannot do that, such as Gemini CLI, reads it when the turn ends, and the acknowledgement says so.
- `idle`: it waits for the turn to end and starts its own.
- `now`: the running turn is stopped, with the command it runs, and the message is read at once. Keep it for warnings that cannot wait.

Wait for the target to become idle when the message should start its own turn after the current work:

```sh
target/release/panetone send --mode idle \
  --to wow-sol \
  "When you finish, rerun the benchmark on the corrected data"
```

Add `--reply` (or its older name `--return-final`) when a reply is wanted. The target then owes the sender a reply: it answers in any turn by writing the answer as normal output with `[panetone:reply]` on its own line, and Panetone delivers that message to the sender as a cross-agent message. `[panetone:progress]` sends an update and keeps the request open. After each turn of the target that ends with a reply still owed, Panetone reminds it once, except after a turn the reminder itself started or the model's safeguards refused. A progress update also holds reminders about its request: until the local time it names, as `[panetone:progress until 2026-12-04 15:00]`, for the span it names, as `[panetone:progress for 18h]` (`90m`, `2d` and `1h30m` also work), or for 4 hours when it names neither; a request ID, when given, comes before the time. `panetone cancel REQUEST_ID` withdraws the request, and `panetone status` lists replies still owed. `panetone show ID` prints a request's whole message, for a notice that a long backlog shortened to one line; the first eight characters of its request ID are enough. A tagged reply is never posted to a Signal or Telegram group that admits other members; a tag written while the agent owes no reply is reported to it, and its message is posted as if untagged. [ADR 0006](docs/architecture/0006-tagged-replies.md) gives the design. A stable `--id UUID` makes a retry idempotent. Panetone permanently reserves completed UUIDs and never automatically retries a prompt whose admission became uncertain.

A local service that has to reach the owner without an agent, such as a login recovery timer whose agents cannot authenticate, posts a notice with `panetone notify --to ROUTE --as NAME [--id UUID] [MESSAGE]`, reading the message from standard input when it is omitted. The daemon posts `[NAME] MESSAGE` to the route's private channel, its Telegram topic or private Signal chat, never to a group other people read, so the caller handles no channel credentials and no agent sees it. A notice with an `--id` already posted posts nothing again. Sandboxed clients cannot send notices.

`panetone say --to ROUTE --as CLIENT [--id UUID] [MESSAGE]` sends a route a message as its owner from a local client, such as a voice app, reading it from standard input when it is omitted. Panetone queues it as an inbound message in the route's private channel, so the agent sees the owner talking and it is delivered, queued for a busy agent, steered, served by an endchat profile and answered there exactly like a message typed in Telegram; the agent's answer goes to that channel. A copy, `[via CLIENT] MESSAGE`, is posted there first, so the chat holds the whole conversation. It prints the message's `request_id`; a repeated `--id` sends nothing again. Sandboxed clients cannot use it.

`panetone answer --to ROUTE --action ACTION_ID --as CLIENT` answers an agent's question or approval for the owner from a local client, exactly as tapping that action's Telegram button does; `ACTION_ID` is one of the `actions` of the question's line in `panetone watch`, such as `wakap:REQUEST:option_1`. It posts a copy, `[via CLIENT] answered: LABEL`, in the route's private channel and prints the chosen label. It fails with `question_closed` when the question was already answered or closed, so nothing was sent, and with `unknown_action` for an action the route's agent never offered. A question form's buttons, `wakf:REQUEST:...`, work the same way: an option press records the answer, replacing a single choice or toggling a multi-select one, and `submit`, `chat` and `cancel` close the form. The form's Telegram message is redrawn as a tap there would, and the reply includes the form's new `text` and `actions` and whether it is `closed`, so a client can redraw it; closing it posts `[via CLIENT] RESULT` in the route's private channel. Typed answers to a form question are given by replying to its Telegram message.

`panetone watch [--after SEQ]` follows the posts Panetone makes to the owner's own channels, route topics and private chats but never a group other people read, for a reader such as a phone app that shows what Telegram shows. It prints one JSON line per post, as each is queued, with `seq` (its feed position), `kind` (`agent` for an agent's own message, `question` for an agent's question or approval with buttons, `request` for Panetone's receipt about a send's delivery, such as `[pending]`, `[queued]`, `[submitted]` or `[delivery-failed]`, `notice` for Panetone's or a service's own notice, `owner` for the copy of a message the owner sent with `panetone say`, and `turn_end` when an agent's turn ends, Wakterm agents and endchat profiles alike, with `final_id` naming the turn's last posted message, the answer to what started the turn, or null when the turn posted nothing), `request_id` and `state` (for a `request` post, the send's request ID and the bracketed state; for an `owner` post, the message's request ID; otherwise null), `via` (for an `owner` post, the client that sent it), `id` (the post's stable ID), `route`, `channel`, `from` (the posting agent's `agent_id` and `harness`, or null for Panetone's and services' notices), `text` as posted, `attachments` (`path`, `name`, `media_type`, `size`), `actions` (any buttons) and `time_ms`. A message Panetone split to fit Telegram's or Signal's limits is one line, whole: its full text, all its attachments and buttons, the message's own `id`, the time its first part was queued, and the `seq` of its last part, so it appears once all its parts are queued. Posts split before this change still come as one line per part. Attachments are written once under `feed-attachments/SHA256/NAME` beside the database, so `path` is absolute. Without `--after`, only posts made from now on are printed; a reader saves the last `seq` it handled and passes it to `--after` when it starts again, which repeats nothing and skips nothing, and `--after 0` replays every post. The command keeps running across daemon restarts. Telegram and Signal delivery are unchanged, and sandboxed clients cannot read the feed.

Repeat `--to` to send one message to several targets, for example `panetone send --reply --to con-argon --to re-opus "..."`. Each target gets its own request, so each owes its own reply. Instead of the full acknowledgement, the command prints one JSON line per target, in order, with `target`, `request_id`, `accepted`, `delivery_state` and `reply_pending`, or `accepted: false` and an `error`, and it fails if any target was not accepted. With `--id`, each target's request ID is a version 5 UUID of that ID and the target name, so rerunning the same command with the same `--id` delivers nothing twice.

A sender outside Wakterm, such as a remote assistant with shell access, names itself with `--as NAME`, for example `panetone send --as orch --to wakterm "..."`. The target sees `From: orch (external)`, where a message from an agent has its harness in the brackets, as in `From: varro (harness: endchat)`, and such a send is one-way, since there is no agent to return a final to. Give a routine notice `--mode idle`, so it does not land in the middle of the target's work. A systemd service that sends without `--as` is named after its unit: a send from `p2-window-watch.service` arrives as `From: p2-window-watch (external)`. Inside a Wakterm pane, or from a terminal session, a send Wakterm cannot place still fails, so an agent is never named after a service. A script that sends notifications this way should follow the [retry rules](docs/control-protocol.md#idempotency-and-retries): stop on exit status 0, and reuse one `--id` per event so a retry never delivers twice. Use `--from ROUTE` to override the calling pane's route for the shared channel mirror and audit identity. A final callback still returns to the exact calling agent while it remains live. If that agent has exited, Panetone falls back to the selected source route's current agent.

Chat with every agent on a route at once from a terminal:

```sh
target/release/panetone chat evilcorp
```

This makes the route a room. Everyone in a room sees every message: what you type goes to each of the route's agents, and each agent's output goes to the other agents, the terminal and the route's Telegram or Signal channel. Messages from the route's channel join the room too. The first message an agent gets explains the room and tells it to answer with exactly `<panetone:no-reply>` when it has nothing to add, which keeps the room quiet. A route's only agent, such as an endchat profile, gets plain messages with no explanation, and speakers are named only once a second person has spoken. Your name defaults to your login name; `--as NAME` sets another. In the chat, `/pause` stops passing agents' messages to each other while yours still reach everyone, `/resume` restarts that, `/off` turns the room back into an ordinary route, and `/quit` leaves with the room still open. In Wakterm each agent is marked with its harness icon from the Wakterm tab bar, printed as the private-use character Wakterm draws as that icon; elsewhere, or with `PANETONE_CHAT_PLAIN` set, a coloured dot.

A room can also hold agents that stay in their own tabs, on their own routes:

```sh
target/release/panetone chat trio --with alpha --with beta --with gamma
```

Each `--with` route becomes a member of room `trio`, with every agent in its tab; `--with` also takes one agent's Wakterm name, as `panetone send --to` does, for that agent alone when it shares a tab with others. The room needs no tab of its own: when no route has its title, Panetone creates it with its own Telegram topic, where the room is shown and where messages join the room. A member route keeps its channels, replies owed and job notices. Its agent's output still goes to its own chat. A busy member agent receives the room messages that arrived meanwhile once its turn ends, together in one prompt, so it answers the conversation as it now stands rather than each message in turn. The final message of such a turn is the agent's answer and joins the room when the turn ends; its notes along the way stay in its own chat. An agent posts from any other turn by marking a message with `[panetone:room]` on its own line, which lets a result such as a finished job reach the room. The room's topic shows each such message as `NAME: text`. In a room an agent is named by its route's title, or by its Wakterm agent name when its tab holds several agents. A route can be a member of one room only, and a room cannot be another room's member. Later, `panetone chat trio` reopens the room with the same members, and `/off` ends it, leaving each member an ordinary route.

Run a side-effect-free local check against the loaded Wakterm service:

```sh
target/release/panetone doctor \
  --journal ~/.local/state/panetone-rust/migration/panetone.sqlite3 \
  --wakterm-bin ~/.local/bin/wakterm \
  --wakterm-socket /run/user/1000/wakterm/sock
```

## Storage

Schema version 7 contains eight tables:

- `routes`
- `idempotency_tombstones`
- `workflows`
- `return_deliveries`
- `outbox`
- `inbox`
- `metadata`
- `agent_events`

The Python migration bundle remains outside the runtime database as a cold
archive. Panetone has no Python migration command, promotion hold, per-route
promotion policy, legacy disposition workflow, or operator replay journal.

## Development Wakterm

Run adapter experiments against an isolated development mux:

```sh
dev/wakterm-dev build
dev/wakterm-dev serve
```

Probe it from another terminal with `dev/wakterm-dev cli agent capabilities`.
The development launcher does not manage or restart the production mux.

## Name

Panetone combines pane and tone and sounds like panettone.
