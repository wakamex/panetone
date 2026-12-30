import sqlite3
import subprocess
import unittest
from unittest import mock

import watch
from watch import daemon_status, report_id, send_report, store_problems, task_problems


class TaskProblems(unittest.TestCase):
    def test_reports_tasks_that_are_not_running(self):
        tasks = {
            "outbox": {"state": "running", "last_error": None},
            "wakterm-events": {"state": "retrying", "last_error": "event follower exited"},
        }
        problems = task_problems(tasks)
        self.assertEqual(sorted(problems), ["task:wakterm-events"])
        self.assertIn("retrying: event follower exited", problems["task:wakterm-events"])


class DaemonStatus(unittest.TestCase):
    def test_a_daemon_restart_is_waited_out(self):
        down = subprocess.CalledProcessError(1, ["panetone", "status"])
        with mock.patch.object(watch, "run_json", side_effect=[down, down, {"result": {"tasks": {}}}]):
            self.assertEqual(daemon_status(interval=0), {"result": {"tasks": {}}})

    def test_a_daemon_that_stays_down_still_fails(self):
        down = subprocess.CalledProcessError(1, ["panetone", "status"])
        with mock.patch.object(watch, "run_json", side_effect=down):
            with self.assertRaises(subprocess.CalledProcessError):
                daemon_status(tries=2, interval=0)


class ReportId(unittest.TestCase):
    def test_the_same_problems_get_the_same_request_id(self):
        self.assertEqual(report_id({"task:a": "x", "inbox:b": "y"}), report_id({"inbox:b": "z", "task:a": "w"}))
        self.assertNotEqual(report_id({"task:a": "x"}), report_id({"task:a": "x", "inbox:b": "y"}))

    def test_an_id_used_for_other_content_is_retried_as_a_new_occurrence(self):
        ids = []

        def fake_run(command, **kwargs):
            ids.append(command[command.index("--id") + 1])
            conflict = len(ids) == 1
            return subprocess.CompletedProcess(
                command,
                1 if conflict else 0,
                stdout='{"ok": false, "error": {"code": "idempotency_conflict"}}' if conflict else "{}",
                stderr="",
            )

        occurrences = {}
        with mock.patch("watch.subprocess.run", fake_run):
            sent = send_report({"task:endchat": "retrying"}, "report", occurrences)
        self.assertEqual(sent.returncode, 0)
        self.assertEqual(occurrences, {"task:endchat": 1})
        self.assertEqual(len(ids), 2)
        self.assertNotEqual(ids[0], ids[1])

    def test_a_route_whose_agent_is_away_is_waited_for(self):
        ids = []

        def fake_run(command, **kwargs):
            ids.append(command[command.index("--id") + 1])
            away = len(ids) < 3
            return subprocess.CompletedProcess(
                command,
                1 if away else 0,
                stdout='{"ok": false, "error": {"code": "source_route_unavailable"}}' if away else "{}",
                stderr="",
            )

        with mock.patch("watch.subprocess.run", fake_run):
            sent = send_report({"task:endchat": "retrying"}, "report", {}, interval=0)
        self.assertEqual(sent.returncode, 0)
        self.assertEqual(len(set(ids)), 1, "the same request is sent again")
        self.assertEqual(len(ids), 3)

    def test_a_daemon_restart_during_the_send_is_waited_out(self):
        calls = []

        def fake_run(command, **kwargs):
            calls.append(command)
            gone = len(calls) == 1
            return subprocess.CompletedProcess(
                command,
                1 if gone else 0,
                stdout="" if gone else "{}",
                stderr="Error: control socket error: No such file or directory (os error 2)" if gone else "",
            )

        with mock.patch("watch.subprocess.run", fake_run):
            sent = send_report({"task:endchat": "retrying"}, "report", {}, interval=0)
        self.assertEqual(sent.returncode, 0)
        self.assertEqual(len(calls), 2)

    def test_an_agent_that_stays_away_still_fails_the_run(self):
        def fake_run(command, **kwargs):
            return subprocess.CompletedProcess(
                command, 1, stdout='{"ok": false, "error": {"code": "target_route_unavailable"}}', stderr=""
            )

        with mock.patch("watch.subprocess.run", fake_run):
            sent = send_report({"task:endchat": "retrying"}, "report", {}, tries=3, interval=0)
        self.assertEqual(sent.returncode, 1)

    def test_a_problem_that_came_back_gets_a_new_request_id(self):
        first = report_id({"task:a": "x"})
        self.assertEqual(report_id({"task:a": "x"}, {}), first)
        self.assertNotEqual(report_id({"task:a": "x"}, {"task:a": 1}), first)
        self.assertNotEqual(
            report_id({"task:a": "x"}, {"task:a": 1}), report_id({"task:a": "x"}, {"task:a": 2})
        )


class StoreProblems(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        for table, key in [("outbox", "effect_id"), ("inbox", "effect_id"), ("workflows", "request_id")]:
            self.db.execute(f"CREATE TABLE {table} ({key} TEXT, channel TEXT, state TEXT, record_json TEXT, created_at_ms INTEGER)")
        self.db.execute("CREATE TABLE return_deliveries (request_id TEXT, agent_state TEXT, record_json TEXT)")
        self.db.execute("CREATE TABLE reply_messages (effect_id TEXT, kind TEXT, record_json TEXT)")

    def test_reports_failed_unconfirmed_and_stuck_records_only(self):
        rows = [
            ("outbox", "o1", "telegram", "failed", '{"last_error": "Bad Gateway", "body": "reply"}', 0),
            ("outbox", "o2", "telegram", "delivered", '{"body": "fine"}', 0),
            ("outbox", "o3", "signal", "indeterminate", '{"last_error": "closed", "body": "maybe"}', 0),
            ("outbox", "o4", "telegram", "failed", '{"last_error": "cancelled: a replayed repeat", "body": "old"}', 0),
            ("inbox", "i1", "telegram", "indeterminate", '{"body": "hello"}', 0),
            ("inbox", "i2", "signal", "pending", '{"body": "old"}', 0),
            ("inbox", "i3", "signal", "pending", '{"body": "fresh"}', 999_900_000),
            ("workflows", "w1", None, "indeterminate", '{"command": {"source": "a", "target": "b"}}', 0),
            ("workflows", "w2", None, "failed", '{"command": {"source": "a", "target": "b"}}', 0),
            ("workflows", "w3", None, "indeterminate", '{"command": {"source": "p", "target": "p", "message": "Panetone watch found new problems:\\n- x"}}', 0),
            # Unconfirmed, but its target has replied, so it took the message.
            ("workflows", "w4", None, "indeterminate", '{"command": {"source": "a", "target": "b"}}', 0),
            ("workflows", "w5", None, "awaiting_target_idle", '{"command": {"target": "stuck"}, "workflow": {"target_admission_receipt": {"status": "blocked", "detail": "a dialog"}}}', 0),
            ("workflows", "w6", None, "awaiting_target_idle", '{"command": {"target": "stuck"}, "workflow": {}}', 1),
            # Waits for a turn to end, or not for long yet.
            ("workflows", "w7", None, "awaiting_target_idle", '{"command": {"target": "busy"}, "workflow": {"target_admission_receipt": {"status": "busy"}}}', 0),
            ("workflows", "w8", None, "awaiting_target_idle", '{"command": {"target": "new"}, "workflow": {"target_admission_receipt": {"status": "blocked"}}}', 999_900_000),
        ]
        for table, key, channel, state, record, created in rows:
            self.db.execute(f"INSERT INTO {table} VALUES (?, ?, ?, ?, ?)", (key, channel, state, record, created))
        self.db.execute("INSERT INTO return_deliveries VALUES ('r1', 'indeterminate', '{\"result\": {\"message\": \"x\"}}')")
        self.db.execute("INSERT INTO reply_messages VALUES ('m1', 'final', '{\"request_id\": \"w4\"}')")
        problems = store_problems(self.db, 1_000_000_000)
        self.assertEqual(
            sorted(problems),
            ["held:stuck", "inbox:i1:indeterminate", "inbox:i2:pending", "outbox:o1", "outbox:o3", "return:r1", "workflow:w1"],
        )
        self.assertIn("Bad Gateway", problems["outbox:o1"])
        self.assertEqual(problems["held:stuck"], "2 sends to stuck held for over 10 minutes: a dialog")


if __name__ == "__main__":
    unittest.main()
