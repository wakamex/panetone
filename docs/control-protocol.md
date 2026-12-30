# Panetone control protocol

Panetone exposes a local Unix socket for status, route setup, durable output
disposition, and cross-agent sends. The Rust CLI is the supported client.

## Transport

Each connection carries one newline-terminated UTF-8 JSON request and one
newline-terminated JSON response. Requests are limited to 256 KiB and each
connection has a five-second server deadline.

The socket normally lives at:

```text
$XDG_RUNTIME_DIR/panetone/control.sock
```

The CLI uses this path when neither `--socket` nor `PANETONE_CONTROL_SOCKET` is supplied. The explicit flag has highest precedence, followed by the environment variable and then the runtime-directory default. Commands fail with a direct configuration error when no override is supplied and `XDG_RUNTIME_DIR` is missing or invalid.

Its parent is a real mode `0700` directory and the socket is mode `0600`. On Linux, the server accepts only the same UID and classifies the peer from its Unix credentials, pidfd, and user, mount, PID, and IPC namespaces before parsing the request. A same-UID peer in different namespaces may call the read-only `status`, `route.list`, `route.inspect`, and `output.disposition` methods. `send`, `route.ensure`, and unknown future methods are denied before any workflow, channel, route, or Wakterm side effect. Client-supplied route names and request IDs never establish authority.

The namespace check detects a known Linux sandbox boundary but does not prove that a same-namespace process is unrestricted. Inherited descriptors, proxies, readable credentials, confinement without distinct namespaces, and non-Linux systems require enforcement by the sandbox or credential owner. Sending to a more privileged agent is privilege delegation, so a restricted caller cannot use the host Panetone daemon as an authority broker.

Startup refuses symlinks, regular files, and active sockets. It removes a stale socket only after a failed connection probe and an inode recheck.

## Envelope

Requests use:

```json
{
  "schema": "panetone.control.v1",
  "id": "fe57dc90-994e-4e73-b09c-fac483d9f05b",
  "method": "status",
  "params": null
}
```

Successful responses use:

```json
{
  "schema": "panetone.control.v1",
  "id": "fe57dc90-994e-4e73-b09c-fac483d9f05b",
  "ok": true,
  "result": {}
}
```

Errors use:

```json
{
  "schema": "panetone.control.v1",
  "id": "fe57dc90-994e-4e73-b09c-fac483d9f05b",
  "ok": false,
  "error": {
    "code": "invalid_request",
    "message": "send requires non-empty from, to, and message fields"
  }
}
```

`id` is the correlation identifier for every method and the idempotency key for
`send`.

## Route inspection and establishment

`route.list` returns every configured route title with its current send availability and exact live agents. The result is sorted case-insensitively by title and omits channel bindings:

```json
{
  "routes": [
    {
      "title": "infobase",
      "available": true,
      "agents": [{
        "agent_id": "detected-pane-14",
        "incarnation_id": "01K...",
        "harness": "codex",
        "pane_id": 14
      }]
    },
    {
      "title": "offline-project",
      "available": false,
      "agents": []
    }
  ]
}
```

`route.inspect` reads one exact case-insensitive durable title and its current
Wakterm resolution:

```json
{
  "schema": "panetone.control.v1",
  "id": "fe57dc90-994e-4e73-b09c-fac483d9f05b",
  "method": "route.inspect",
  "params": {"title": "infobase"}
}
```

`route.ensure` establishes the requested durable channel bindings, creating a Telegram forum topic and route when needed:

```json
{
  "schema": "panetone.control.v1",
  "id": "fe57dc90-994e-4e73-b09c-fac483d9f05b",
  "method": "route.ensure",
  "params": {
    "title": "infobase",
    "signal_group_id": "base64-signal-group-id",
    "signal_allow_members": true,
    "signal_account": "+15552222222",
    "signal_direct": true
  }
}
```

The title must contain 1 to 128 characters without surrounding whitespace. A new route requires a live Wakterm agent with that effective title, unless `endchat_profile` names the profile directory that serves it. The configured primary Telegram bot creates its topic. A caller may instead pass `telegram_topic_id` to bind a known positive topic ID. `signal_group_id` adds one exact Signal group binding. Signal input remains owner-only unless `signal_allow_members` is true, in which case authenticated group members are accepted with a minimal first-name label. `telegram_group_chat_id` adds a Telegram group of the route's own by its negative chat ID; its input is owner-only unless `telegram_allow_members` is true, with the same first-name label. An existing conflicting binding returns `route_binding_conflict` and is not changed. Repeating a member-enabled binding does not downgrade it.

`signal_account` names the Signal account that serves the group, either the daemon's default account or one listed in `WAK_SIG_EXTRA_ACCOUNTS`; an account the daemon is not configured with is rejected as `invalid_params`. Omitted, an existing binding keeps its account and a new binding uses the default account. Messages for the group are accepted only from the bound account's subscription, and posts to the group go through it. `signal_direct` gives the route the owner's direct messages to that account; it stays set once given.

`transcribe: true` makes an existing route's incoming audio be transcribed before its agent sees it, and `false` stops it; the README describes the transcript lines and the `PANETONE_TRANSCRIBE_COMMAND` setting. `endchat_profile` makes an endchat profile directory serve an existing route instead of a Wakterm agent; `none` hands the route back. The directory must be absolute and hold the profile's `main/` log. While a profile serves a route, messages for it, from its channels or from other agents, go to the profile's `say` control request, and any Wakterm agent with the route's title is ignored.

The result is:

```json
{
  "created": true,
  "binding_created": true,
  "route": {
    "id": "f708a8f3-78cb-47d8-8a09-21aa6ddac774",
    "title": "infobase",
    "channels": [{"kind": "telegram", "topic_id": 777}]
  },
  "live": {
    "status": "available",
    "agents": [{
      "agent_id": "detected-pane-14",
      "incarnation_id": "01K...",
      "harness": "codex",
      "pane_id": 14
    }]
  },
  "event_cursor": 27317
}
```

`created` reports creation of the route. `binding_created` reports addition or policy upgrade of a channel binding. Repeating `route.ensure` returns both as false and does not create another topic. `event_cursor` is Panetone's durable baseline for an output sent after this response. A launcher that knows its new pane ID selects the matching entry from `live.agents`; a tab may legitimately contain more than one agent pane.

## Durable output disposition

`output.disposition` finds a stored `assistant_message` with the exact expected
text after a sequence for one exact Wakterm agent and incarnation:

```json
{
  "schema": "panetone.control.v1",
  "id": "fe57dc90-994e-4e73-b09c-fac483d9f05b",
  "method": "output.disposition",
  "params": {
    "route": "infobase",
    "agent_id": "detected-pane-14",
    "incarnation_id": "01K...",
    "after_sequence": 27317,
    "expected_text": "READY"
  }
}
```

The result disposition is one of:

- `pending`: no matching assistant output is stored yet
- `projected`: the event was assigned to the requested route
- `unrouted`: the event was stored without a usable route or destination
- `misrouted`: the event was projected to another durable route

A non-pending response includes the complete Wakterm event, expected route,
and actual route when one exists. `projected` is durable proof of routing:
Panetone inserts the event and its deterministic outbox effect and advances the
event cursor in one SQLite transaction. Delivery may still be pending. The
global event cursor alone is not proof because it also advances over unrouted
events.

The CLI `output wait` repeatedly calls this read-only method. It exits zero
only for `projected`, exits nonzero immediately for another terminal
disposition, and exits nonzero after its local timeout while still pending.

## Send

```json
{
  "schema": "panetone.control.v1",
  "id": "fe57dc90-994e-4e73-b09c-fac483d9f05b",
  "method": "send",
  "params": {
    "to": "wakterm",
    "message": "Investigate the observer bug",
    "source_agent": {
      "agent_id": "8a6c0e8e-0d5f-4b52-9b63-2f0b4a6c9d10",
      "incarnation_id": "c3f1d2a4-7b9e-4e1a-8f60-5d2c7b1e9a34"
    },
    "reply": false,
    "mode": "steer",
    "timeout_ms": 0
  }
}
```

`to` and `message` must be non-empty. A caller must provide `source_agent`, `source_pane_id`, or `from`, and at most one of `source_agent` and `source_pane_id`. Without `--source-pane-id`, the CLI runs `wakterm agent caller` in its inherited environment and supplies the resulting `agent_id` and `incarnation_id` as `source_agent`, so normal calls from a Wakterm agent omit `--from`. Wakterm resolves pane harnesses through `WAKTERM_PANE` and managed Codex tool commands, which run in a shared app server without a pane, through `CODEX_THREAD_ID`. If Wakterm cannot identify exactly one caller, the CLI fails unless `--from` is given, or, for a one-way send, the command runs in a systemd service of its own with neither `WAKTERM_PANE` nor `CODEX_THREAD_ID` set, when it sends as `sender` named after the unit. Panetone validates that the exact agent incarnation, or the agent in `source_pane_id`, is live and derives the source route from its pane's current effective title. A stale source fails with `source_agent_unavailable` or `source_pane_unavailable` unless `from` is also given. `from` remains an optional route override for the shared channel mirror and audit identity. A caller outside Wakterm instead sets `sender` to its name, which cannot be combined with `from`, `source_pane_id`, `source_agent` or `return_final`; the message is recorded on the target's route under the identity `external:NAME` with harness `external`, and the target sees `From: NAME (external)`. Route titles resolve by exact case-insensitive match and fail when missing. Every live agent with the same effective title belongs to the route, including agents in separate tabs. `to` is a route title or a live agent's Wakterm name, also matched case-insensitively, and a title takes precedence over an agent name. A title whose route has several live agents fails with `target_route_has_several_agents` and lists their names in `details.agents`, so the caller resends to one by name. A message queued for a busy target is later admitted to the same agent, or to its replacement if that agent has restarted. `return_final` defaults to false, and `timeout_ms` defaults to zero. A nonzero timeout is rejected because asynchronous final callbacks do not expire.

The normal sequence is:

1. resolve the exact calling pane or explicit source route, then resolve the target route to its current live Wakterm agent and incarnation
2. claim the request UUID and semantic hash
3. durably enqueue and deliver the visible target-channel audit; a Telegram rate limit of up to 60 seconds is waited out and the post retried, up to three times, and any other failure to post fails the send before the target is prompted
4. persist the admission boundary
5. submit through exact Wakterm agent and incarnation identity; Wakterm writes a request ID's prompt at most once, so when its answer is lost to a timeout or a CLI error, such as a mux restarting, or comes back indeterminate without saying the prompt was written, Panetone repeats the identical call with the same request ID, pausing 1, 5, 15 and 30 seconds, for up to 6 minutes
6. save the definitive receipt or an indeterminate state, and post its outcome to the target's channel: `[queued]`, `[delivery-failed]` or an unconfirmed `[submitted]`, and a `[submitted]` line for a send that was queued first or stopped a running turn; a send accepted straight away posts no further line, since its `[pending]` audit appeared seconds before

A successful acknowledgement is:

```json
{
  "accepted": true,
  "delivery_state": "submitted",
  "submitted": true,
  "reply_pending": false,
  "reply_mode": "none"
}
```

`mode` says when a busy target reads the message; an idle one starts a turn with it in every mode. `steer` has the running turn read it after its current step, `idle` waits for the turn to end, and `now` stops the running turn, and the command it runs, so the message is read at once. Without `mode`, every message steers.

A message the target took returns `delivery_state: "submitted"` and `submitted: true`, whether it started a turn or joined one, with a `delivery_detail` when it stopped a running turn, or when a `now` message was typed but the turn was not seen to stop, so the target may read it only after its current step. A `now` message, and an external sender's `steer` message, does not wait for its posts in the target's channel, so a stalled channel does not hold it up.

Panetone passes the mode to `wakterm agent send` when Wakterm lists `agent_send_modes.v1`. It asks for the capabilities again when Wakterm's binary or socket is replaced, so Wakterm can be upgraded while Panetone runs. With an older Wakterm it admits the message and, when the target is busy, types a `steer` or `now` message into the running turn; `now` stops nothing there.

When Wakterm wrote the message but did not see the target take it, the send is acknowledged as submitted, and the request stays open while Panetone waits 10 minutes for Wakterm to record the agent taking that exact text, as it does for unconfirmed channel messages; the request then completes. An agent can record a message only when its running turn ends, so if the turn the message was sent into is still running after 10 minutes, the wait lasts until a minute after it ends. If no record comes, the request becomes indeterminate and the sending agent receives a `[Panetone unconfirmed send]` message naming the request, which says the message may not have arrived and, for a reply request, how to withdraw it.

A waiting message returns a successful durable registration with `delivery_state: "queued"`, `submitted: false`, and `reply_pending: false`, with a `delivery_detail` saying why it waits and that it must not be sent again. The busy worker resolves the workspace route again before admission and offers each agent its oldest queued message first. A message from Telegram or Signal goes first: while one is waiting for an agent, the messages queued for that agent wait too. It serves agents independently, so a delivery Wakterm is slow to confirm does not hold up messages for other agents. It does not offer messages to an agent that Wakterm's agent list shows in a turn, except once a minute after the last offer, since the list can go on showing a turn that never started. When an idle agent has several one-way messages waiting at the head of its queue, they go in one prompt headed `N messages arrived while you were busy, oldest first:`, so the agent answers them in one turn; each keeps its own record and receipt, which Wakterm's answer to the combined prompt settles, and the target's channel gets one post about them all, `[submitted] N queued messages -> TARGET`. When more than 10 of them are notices from external senders, all but the newest 10 of those are shortened to one line with the time, the start of the request ID, the sender and the first line of the message; messages from agents, `steer` and `now` messages and messages that ask for a reply are always whole. A message that asks for a reply is delivered on its own, after the messages queued before it.

A dialog, question, startup prompt or draft in the target's input box blocks a message in any mode. Nothing is written, and the message waits in the busy queue with `delivery_state: "queued"`, as does a `steer` or `now` message to a harness that cannot do that during a turn, which is offered as `idle` instead. A `steer` or `now` message is tried again every 5 seconds or so, on its own and ahead of messages waiting for the turn to end, and is delivered once the target can take it. A channel message to such a target stays pending and is retried the same way. If a queued message later fails or becomes indeterminate, Panetone posts the outcome in the target's channel and also sends the sending agent a one-way message from the target's route, `[Panetone] Your queued message REQUEST_ID to TARGET ("SUMMARY") was not delivered: REASON` or `may not have been delivered`, since its acknowledgement said only that the message was queued. Once a dialog, a draft or the like has held a message for 10 minutes, the sending agent gets one such message naming how many of its messages wait for that target, the oldest of them and the reason; more messages held behind that one bring no further notice. A sender outside Wakterm, or one no longer running, is not told.

The retired `steer`, `queue` and `urgent` fields are ignored.

If Wakterm may have accepted a prompt but Panetone did not receive or persist a
definitive receipt, the workflow becomes indeterminate and is never retried
automatically.

A definitive Wakterm rejection stores the complete target admission receipt in `workflow.target_admission_receipt`. The control error and linked channel failure annotation include its status and detail, so an observer, identity, availability, or contract failure is distinguishable without reading Wakterm's private store.

### Idempotency and retries

Reusing a UUID with the same semantic request returns its stored
acknowledgement without repeating effects. Reusing it with different content
returns `idempotency_conflict`. Request UUIDs are reserved in durable
tombstones from the initial claim.

A successful response (`ok: true`, which the CLI reports with exit status 0) always carries `accepted: true` and means Panetone holds the message durably and will deliver it or report its failure in the target's channel; a caller stops retrying on it, whatever `delivery_state` and `submitted` say. Any other response means the message may not be held. A caller that retries with the same request UUID, such as `panetone send --id`, can never cause a second delivery, so a notifier can retry until it succeeds without keeping its own record of what it sent; a version 5 UUID of its own event ID makes a suitable request ID. A send to a title with no route, or to a route with no live agent, is rejected and is not held for a session that starts later.

## Replies

`reply: true` (or `return_final: true`, its older name) asks for a reply. When the message reaches the target, Panetone records that the target owes the sender a reply, and the message header tells the target how to answer. The acknowledgement has `reply_mode: "tagged_reply"`, `reply_pending: true` and a `reply_detail` describing the path. A sender outside Wakterm cannot ask for a reply.

The target answers in any turn by writing the answer as normal output with a standalone `[panetone:reply]` line outside fenced or indented code, or `[panetone:reply ID]` with the request ID or an unambiguous prefix of it when it owes several replies. Panetone removes the tag and sends that message to the sender as a cross-agent message that opens with the request ID and the first line of the request; this closes the debt. `[panetone:progress]` sends the message the same way as an update and keeps the debt open. A message with several tags answers several requests. Tags with no text between them share one text, and when all of a message's tags are together, that is the whole message. Otherwise each tag takes the text since the previous tags, and the last also takes any text after it; in a message that opens with a tag, each takes the text after it. One text that answers several requests of the same sender is delivered once, naming them all. A tag that matches no open debt, or has no text to send, delivers nothing and is reported in the next reminder. Like any cross-agent message, a reply is posted to the sender's channel before the sender is prompted; when that post fails, the sender is not prompted and the reply is tried again every few seconds, up to 360 times. A tagged message is posted to the target's route without the tag, except to a Signal or Telegram group whose route admits members other than the owner; it then goes to the route's Telegram topic, or nowhere. That holds while the agent owes a reply or its tag answered one; a tag written while nothing is owed is reported in the next reminder, and its message is posted where it would have gone without the tag.

When a turn of the target ends while it owes a reply, and nothing starts another turn within 30 seconds, Panetone admits one reminder listing every reply it owes. No reminder follows a turn that a reminder started, so reminders never wake an agent on their own, and none follows a turn the model's safeguards refused (a Claude `claude_refusal_fallback` approval), since the next turn would carry the same history and most likely be refused too.

`answer` takes `{"title": ROUTE_TITLE, "action": ACTION_ID, "via": CLIENT}` and resolves the route agent's open question or approval with the choice the action names, through the same Wakterm call as a Telegram button tap, including clearing a refused prompt's restored draft. It returns `{"answered": LABEL}` and posts `[via CLIENT] answered: LABEL` to the route's private channel. For a question form's `wakf:REQUEST:...` action it applies the press as a Telegram tap does, redraws the form's Telegram message, and returns `{"answered": CONFIRMATION, "form": {"text": TEXT, "actions": ACTIONS, "closed": BOOL}}`, where `actions` has the feed's shape and is empty once the form is closed; submit, chat and cancel post `[via CLIENT] CONFIRMATION`. Errors: `unknown_action` (not a `wakap:` or `wakf:` action, or not one this route's agent offered), `question_closed` (Wakterm or the agent's later events show the question is gone), `answer_failed` (any other Wakterm refusal). The CLI form is `panetone answer`; sandboxed clients are refused.

`say` takes `{"title": ROUTE_TITLE, "body": TEXT, "id": UUID, "via": CLIENT}`, with `id` and `via` optional (`via` defaults to `local`), and queues the body as an inbound message from the owner in the route's first channel that only the owner reads, the same inbox record a Telegram or Signal message from the owner becomes, after posting a copy `[via CLIENT] TEXT` there. The message's ID, returned as `request_id`, is a version 5 UUID of `id`, so a repeated `id` returns `{"accepted": false, "already_sent": true}`. The CLI form is `panetone say`. Like `send`, it is refused to sandboxed clients.

`feed` takes `{"after": SEQ, "limit": N}`, both optional, and returns `{"items": [...], "next": SEQ}`: up to `limit` (default 100, at most 500) of the posts queued after position `after`, in queue order, leaving out posts to a channel that admits people other than the owner; the CLI form is `panetone watch`. A position is the post's outbox rowid, which only grows because posts are never deleted. `next` is the last position the page covered, skipped posts included, so passing it as the next `after` repeats nothing. Without `after`, `items` is empty and `next` is the latest position. A message split into parts to fit a channel is one item, whole, listed at its last part's position with the message's ID, its first part's queue time, the parts' text joined and all their attachments and actions; each part records its message and place as `part: {message, index, count}` in the outbox, so a part queued before this existed is listed alone. Each item has `seq`, `kind` (`agent`, `question`, `request`, `notice`, `owner` or `turn_end`), `request_id` and `state` (set for `request` items, whose header and outbox row both name the request; `request_id` is also set for `owner` items, the copies `say` posts), `via` (the client of an `owner` item), `final_id` (for a `turn_end` item, the `id` of the turn's last agent post, or null; a turn's end is recorded as an outbox row marked `turn_end` and stored as delivered, so it is never sent), `id`, `route`, `channel`, `from`, `text`, `attachments` (each with an absolute `path` under the daemon's `feed-attachments` folder, `name`, `media_type` and `size`), `actions` and `time_ms`.

`notify` takes `{"title": ROUTE_TITLE, "body": TEXT, "id": UUID, "from": NAME}`, with `id` and `from` optional, and posts the body, after `[NAME] ` when `from` is given, to the route's first channel that only the owner reads; the CLI form is `panetone notify`. It never reaches an agent. A route with no such channel fails with `route_unavailable`. The notice's outbox effect ID is a version 5 UUID of `id`, so a repeated `id` returns `{"posted": false, "already_posted": true}` and posts nothing; a new notice returns `{"posted": true, "channel": KIND}`. A sender name must be one line of 1 to 64 characters, and the body must not be empty. Like `send`, it is refused to sandboxed clients.

`reply.cancel` takes `{"request_id": UUID}` and withdraws an open debt; the CLI form is `panetone cancel REQUEST_ID`. Its result reports `cancelled` and `previous_state`, which is `open`, `replied` or `cancelled`. A request that did not ask for a reply fails with `reply_not_found`. Debts do not expire.

`request.show` takes `{"request_id": ID}`, a request ID or at least its first eight characters, and returns the send's `request_id`, `from`, `to`, `state`, `created_at_ms` and whole `message`; the CLI form is `panetone show ID`. An unknown ID fails with `request_not_found` and a start that several requests share with `request_ambiguous`. Like `send`, it is refused to sandboxed clients.

Requests that Wakterm correlated with a provider turn before replies were tagged still return that turn's final response through the terminal stream. The terminal watcher calls Wakterm only while such a request has no stored terminal result.

## Rooms

A room is a route whose agents and people all see every message. Each room method takes `{"title": ROUTE_TITLE}` plus the fields below and returns the room: `room` (the title), `open`, `paused`, `members` (each live agent's `name`, `harness` and whether it is `working`) and `messages` (each with `id`, `kind` (`user` or `agent`), `name`, `harness` for an agent, `text` and `at_ms`).

- `room.open` makes the route a room if it is not one and returns the last 50 messages. With `members`, a list of route titles or Wakterm agent names, resolved as `send` resolves `to`, those routes' agents, or the named agents alone, join the room while keeping their own routes, replacing any earlier members; a route or agent can be a member of one room only, and a room cannot be a member. When no route has the title and `members` is not empty, the room's route is created with its own Telegram topic.
- `room.say` takes `name` and `text`, adds the message to the room, queues it for every live agent on the route, and mirrors it to the route's private channel as `NAME: text`.
- `room.poll` takes `after`, a message ID, and `wait_ms`, at most 25,000. It returns the messages after `after`, waiting up to `wait_ms` for one to arrive.
- `room.set` takes `paused: bool` to stop or restart passing agents' messages to the other agents, or `off: true` to turn the room back into an ordinary route.

A room's agents are the live agents of its route and of its member routes. A member's agent output is projected to its own route as usual. A turn whose starting input is a room message delivered to it, meaning the delivery's request named on the turn's starting `input_accepted` event, or else the first `input_sha256` recorded from the turn's latest `turn_started` event, joins the room with its final message when its `turn_final` event arrives, unless the message is `<panetone:no-reply>`. A room turn cut off before completing joins with the last message it wrote: when its `turn_final` reports it aborted, or, when it reports no end, as after a mux restart, when the agent's next turn starts within 15 minutes of that message; the turn's earlier messages stay on the member's route. A message with a standalone `[panetone:room]` line outside code joins the room at once from any turn, and the marker is removed before the message is shown anywhere. Such a message is also posted to the room route's private channel as `NAME: text`. Room messages for a member agent that is busy wait until its turn ends instead of being steered into it, so they start a turn of their own. The first room message a member's agent receives also explains these rules.

An agent's visible output on a room route, without tags or attachment lines, joins the room and is queued for the route's other agents; it is also projected to the route's channel as usual. A message from the route's channel joins the room under the sender's first name and goes to every agent, instead of being admitted to one. An agent's queued messages are admitted to it together, as one prompt of `NAME says: text` paragraphs headed `N room messages since your last turn, oldest first:` when there are several, so an agent that was busy answers the conversation as it stands instead of each message in turn. A prompt carries at most 24,000 characters of messages: a longer backlog keeps its newest messages, the heading says how many earlier ones are left out, and those are recorded as `skipped`; a busy agent on the room's own route has them steered into its turn. The first message an agent receives in a room opens with an explanation of the room and the instruction to answer exactly `<panetone:no-reply>` when it has nothing to add; such an answer is not posted. An agent that is the room's only agent gets each message as plain text, with no explanation, and as `NAME says: text` only once more than one person has spoken in the room; it is explained the room when another agent joins.

## Status

The `status` method takes null parameters. Its result includes:

- package version, production mode, and uptime
- durable workflow, inbox, outbox, return, tombstone, and cursor counts
- `replies_owed`: each open reply debt with its request ID, sender, target, age and the first line of the request
- `queued`: each send waiting for a busy target to become idle, with its request ID, sender, target, age, whether it asks for a reply, and the first line of the request. A reply is owed only once such a send is delivered
- Wakterm socket and startup capabilities
- configured channel availability
- control socket path
- named supervisor task health

Every production task is critical. An unexpected task exit shuts down the
daemon with a failure so the systemd user unit can restart the complete durable
process. An idle Signal receive deadline is handled as a normal empty poll.
