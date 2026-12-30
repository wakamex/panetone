#!/usr/bin/env python3
"""Report new Panetone delivery failures and failing daemon workers.

Each run reads Panetone's store read-only and its status, then sends one
Panetone message listing problems it has not reported before. The first run
records existing problems as a baseline without reporting them. Panetone
itself reports unregistered or unobserved agents in each route's channel.
"""

import json
import os
import sqlite3
import subprocess
import sys
import time
import uuid
from pathlib import Path

DATABASE = Path.home() / ".local/state/panetone-rust/migration/panetone.sqlite3"
STATE = Path(os.environ.get("XDG_STATE_HOME", Path.home() / ".local/state")) / "panetone-rust/watch.json"
ROUTE = os.environ.get("PANETONE_WATCH_ROUTE", "panetone")
STUCK_INBOX_MS = 10 * 60 * 1000
# Reports are excluded from what the watcher reports, so an unconfirmed report
# cannot trigger another one.
REPORT_HEADER = "Panetone watch found new problems:"
REPORT_NAMESPACE = uuid.UUID("5d0b8f3e-2c1a-4b7e-9f6d-1a2b3c4d5e6f")


def store_problems(connection, now_ms):
    """Return {key: description} for failed or unconfirmed store records."""
    problems = {}
    for effect_id, channel, state, error, body in connection.execute(
        "SELECT effect_id, channel, state, json_extract(record_json, '$.last_error'),"
        " json_extract(record_json, '$.body') FROM outbox WHERE state IN ('failed', 'indeterminate')"
        # A post an operator cancelled on purpose is not a problem.
        " AND coalesce(json_extract(record_json, '$.last_error'), '') NOT LIKE 'cancelled:%'"
    ):
        what = "failed" if state == "failed" else "gave up after attempts that may have posted"
        problems[f"outbox:{effect_id}"] = f"{channel} post {what} ({error}): {snippet(body)}"
    for effect_id, channel, state, created, body in connection.execute(
        "SELECT effect_id, channel, state, created_at_ms, json_extract(record_json, '$.body')"
        " FROM inbox WHERE state = 'indeterminate'"
        " OR (state = 'pending' AND created_at_ms < ?)",
        (now_ms - STUCK_INBOX_MS,),
    ):
        what = "unconfirmed" if state == "indeterminate" else "undelivered for over 10 minutes"
        problems[f"inbox:{effect_id}:{state}"] = f"{channel} message {what}: {snippet(body)}"
    for request_id, source, target in connection.execute(
        "SELECT request_id, json_extract(record_json, '$.command.source'),"
        " json_extract(record_json, '$.command.target')"
        " FROM workflows WHERE state = 'indeterminate'"
        " AND coalesce(json_extract(record_json, '$.command.message'), '') NOT LIKE ?"
        # A reply or progress update from the target shows it took the message.
        " AND NOT EXISTS (SELECT 1 FROM reply_messages"
        "   WHERE kind IN ('final', 'progress')"
        "   AND json_extract(reply_messages.record_json, '$.request_id') = workflows.request_id)",
        (REPORT_HEADER + "%",),
    ):
        problems[f"workflow:{request_id}"] = f"send {source} -> {target} unconfirmed ({request_id})"
    # Sends that something other than a running turn, such as a dialog, keeps
    # from their target. One problem for each target, however many wait.
    for target, count, detail in connection.execute(
        "SELECT json_extract(record_json, '$.command.target') AS target, count(*),"
        " max(CASE WHEN json_extract(record_json, '$.workflow.target_admission_receipt.status') = 'blocked'"
        "   THEN coalesce(json_extract(record_json, '$.workflow.target_admission_receipt.detail'), '') END) AS detail"
        " FROM workflows WHERE state = 'awaiting_target_idle' AND created_at_ms < ?"
        " GROUP BY target HAVING detail IS NOT NULL",
        (now_ms - STUCK_INBOX_MS,),
    ):
        problems[f"held:{target}"] = f"{count} sends to {target} held for over 10 minutes: {snippet(detail)}"
    for request_id, detail in connection.execute(
        "SELECT request_id, json_extract(record_json, '$.result.message')"
        " FROM return_deliveries WHERE agent_state = 'indeterminate'"
    ):
        problems[f"return:{request_id}"] = f"final return to caller unconfirmed ({request_id}): {snippet(detail)}"
    return problems


def task_problems(tasks):
    """Return {key: description} for daemon tasks that are not running."""
    return {
        f"task:{name}": f"Panetone task {name} is {health['state']}: {snippet(health.get('last_error'))}"
        for name, health in tasks.items()
        if health["state"] != "running"
    }


def snippet(text, limit=80):
    text = " ".join((text or "").split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def report_id(keys, occurrences=None):
    """The request ID for a report of these problems. It is the same for the
    same problems, so resending a report whose send failed or was not confirmed
    never delivers it twice. A problem that went away and came back is a new
    occurrence, counted in `occurrences`, and gets a new ID."""
    occurrences = occurrences or {}
    names = [f"{key}#{occurrences[key]}" if occurrences.get(key) else key for key in keys]
    return str(uuid.uuid5(REPORT_NAMESPACE, "\n".join(sorted(names))))


# Failures that mean the send could not be taken for the moment: the route's
# agent is away, as while a mux restart brings the agents back, or the daemon
# is restarting and its control socket is gone. Nothing was accepted, so the
# same request can be sent again.
TRANSIENT = ("source_route_unavailable", "target_route_unavailable", "control socket error")


def send_report(new, message, occurrences, tries=40, interval=3):
    """Sends a report, returning the completed process. An ID Panetone has
    seen with other content belongs to an earlier occurrence the count did
    not record, so the problems are counted as new occurrences once more. A
    route whose agent is away, or a daemon that is restarting, is waited for
    up to two minutes."""
    def send():
        for attempt in range(tries):
            sent = subprocess.run(
                ["panetone", "send", "--from", ROUTE, "--to", ROUTE, "--id", report_id(new, occurrences), message],
                capture_output=True,
                text=True,
            )
            if sent.returncode == 0 or not any(code in sent.stdout + sent.stderr for code in TRANSIENT):
                return sent
            if attempt < tries - 1:
                time.sleep(interval)
        return sent

    sent = send()
    if sent.returncode != 0 and "idempotency_conflict" in sent.stdout:
        for key in new:
            occurrences[key] = occurrences.get(key, 0) + 1
        sent = send()
    return sent


def run_json(*command):
    return json.loads(subprocess.run(command, check=True, capture_output=True, text=True).stdout)


def daemon_status(tries=40, interval=3):
    """Panetone's status, waiting out a daemon restart. A restart while the
    mux is slow can fail startup a few times before systemd's restarts get
    through, so this waits up to two minutes."""
    for attempt in range(tries):
        try:
            return run_json("panetone", "status", "--json")
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            if attempt == tries - 1:
                raise
            time.sleep(interval)


def main():
    now_ms = int(time.time() * 1000)
    connection = sqlite3.connect(f"file:{DATABASE}?mode=ro", uri=True)
    store = store_problems(connection, now_ms)
    connection.close()

    tasks = task_problems(daemon_status()["result"]["tasks"])

    first_run = not STATE.exists()
    state = {} if first_run else json.loads(STATE.read_text())
    seen = set(state.get("seen", []))
    occurrences = state.get("occurrences", {})

    found = {**store, **tasks}
    new = {key: text for key, text in found.items() if key not in seen}
    # A recovered task is forgotten, so its next failure is reported again,
    # as a new occurrence with its own report ID.
    recovered = {key for key in seen if key.startswith("task:") and key not in tasks}
    for key in recovered:
        occurrences[key] = occurrences.get(key, 0) + 1
    seen -= recovered

    print(f"{len(found)} known problems, {len(new)} new{' (baseline run, not reported)' if first_run else ''}")

    status = 0
    if new and not first_run:
        lines = [f"- {text}" for text in sorted(new.values())]
        message = REPORT_HEADER + "\n" + "\n".join(lines)
        sent = send_report(new, message, occurrences)
        if sent.returncode != 0:
            # The problems stay unreported, so the next run sends them again
            # with the same ID while they are the same problems.
            print(f"report send was not confirmed:\n{sent.stdout}{sent.stderr}", file=sys.stderr)
            found = {key: text for key, text in found.items() if key not in new}
            status = 1
    STATE.parent.mkdir(parents=True, exist_ok=True)
    STATE.write_text(
        json.dumps({"seen": sorted(seen | found.keys()), "occurrences": occurrences}, indent=1) + "\n"
    )
    return status


if __name__ == "__main__":
    sys.exit(main())
