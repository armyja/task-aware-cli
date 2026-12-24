"""The JSON file and SQLite stores share snapshot and trace safety rules."""
import json
from pathlib import Path
import tempfile
import unittest

from task_aware import ActionSpec, TaskEngine, TaskState, TaskStore, TransitionResult, compact_json
from task_aware.core import validate_snapshot
from task_aware.regression import export_recipes, read_events, select
from task_aware.sqlite_store import SQLiteStore


class StorageContractTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.files = TaskStore(root)
        self.sqlite = SQLiteStore(root / "tasks.db")
        self.stores = (self.files, self.sqlite)

    def test_nonfinite_input_rejected_before_automatic_write(self):
        writes = []

        def send(task, params):
            writes.append(task.task_id)
            return TransitionResult("sent")

        spec = ActionSpec("send", "", send, safe_auto=True, idempotent=True)
        for value in (float("nan"), float("inf"), -float("inf")):
            scenario = {"nested": [value]}
            with self.assertRaises(ValueError):
                compact_json(scenario)
            for store in self.stores:
                engine = TaskEngine(store, "ready", lambda t: [spec], self.fail)
                with self.assertRaises(ValueError):
                    engine.create("report", scenario, "t")
                self.assertFalse(store.exists("t"))
                self.assertEqual(store.read_trace(), [])
        self.assertEqual(writes, [])

    def test_bad_snapshot_and_trace_do_not_replace_good_data(self):
        for store in self.stores:
            task = TaskState("t", "report", "ready", facts={"n": 1})
            store.save(task)
            store.log_trace({"op": "create"})
            for value in (float("nan"), float("inf"), -float("inf")):
                task.facts["n"] = value
                with self.assertRaises(ValueError):
                    store.save(task)
                with self.assertRaises(ValueError):
                    store.log_trace({"op": "status", "n": value})
                self.assertEqual(store.load("t").facts, {"n": 1})
                self.assertEqual([ev["op"] for ev in store.read_trace()], ["create"])
            task.facts["n"] = 2
            store.save(task)
            self.assertEqual(store.load("t").facts, {"n": 2})
        self.assertFalse(list(self.files.root.glob(".tmp-*")))

    def test_bad_result_keeps_write_locked_after_handler(self):
        for store in self.stores:
            writes = []

            def send(task, params):
                writes.append(task.pending_action["id"])
                return TransitionResult("sent", facts={"result": float("nan")})

            engine = TaskEngine(store, "ready", lambda t: [ActionSpec("send", "", send)], self.fail)
            engine.create("report", task_id="t")
            with self.assertRaises(ValueError):
                engine.act("t", "send")
            self.assertEqual(engine.resume("t")["pin"], writes[0])
            self.assertEqual(engine.act("t", "send")["err"], "PENDING_OUTCOME_UNKNOWN")
            self.assertEqual(len(writes), 1)

    def test_corrupt_events_counted_within_selected_window(self):
        for store in self.stores:
            store.log_trace({"op": "create", "task_id": "t"})
        bad = [b"{", b"[]", b"\xff", b'{"op":"act","n":NaN}', b'{"op":"act","n":1e999}']
        with self.files.trace_path.open("ab") as stream:
            stream.write(b"\n".join(bad) + b"\n")
        with self.sqlite._open() as db:
            db.executemany("INSERT INTO events(task_id, body) VALUES ('t', CAST(? AS TEXT))",
                           [(line,) for line in bad])
        for store in self.stores:
            store.log_trace({"op": "resume", "task_id": "t"})
            self.assertEqual([e["op"] for e in store.read_trace()], ["create", "resume"])
            self.assertEqual(store.last_skipped_trace_lines, len(bad))
            report = TaskEngine(store, "ready", self.fail, self.fail).learn(recipes=export_recipes())
            self.assertEqual(report["selection"]["skipped"], len(bad))
            self.assertTrue(report["selection"]["review_required"])
        with self.files.trace_path.open("rb") as stream:
            _, selection = select(read_events(stream), export_recipes())
        self.assertEqual(selection, report["selection"])
        self.sqlite.log_trace({"op": "status", "task_id": "other"})
        rows = self.sqlite.read_trace(task_id="t", limit=2)
        self.assertEqual([e["op"] for e in rows], ["resume"])
        self.assertEqual(self.sqlite.last_skipped_trace_lines, 1)
        self.assertEqual(self.sqlite.read_trace(limit=0), [])
        self.assertEqual(self.sqlite.last_skipped_trace_lines, 0)

    def test_malformed_snapshots_cannot_reach_a_handler(self):
        data = TaskState("t", "report", "ready").to_dict()
        for field, value in (("attempts", True), ("generation", "oops"),
                             ("pending_action", {"other": 1}), ("facts", {"n": float("inf")})):
            body = json.dumps(dict(data, **{field: value}))
            self.files._task_path("t").write_text(body, encoding="utf-8")
            with self.sqlite._open() as db:
                db.execute("INSERT OR REPLACE INTO snapshots VALUES ('t', '1', ?)", (body,))
            for store in self.stores:
                with self.subTest(field=field, store=type(store).__name__):
                    engine = TaskEngine(store, "ready", self.fail, self.fail)
                    with self.assertRaisesRegex(ValueError, "corrupt snapshot"):
                        engine.act("t", "send")
                    self.assertEqual(store.read_trace(), [])

    def test_validate_counters_and_intent_shape(self):
        base = TaskState("t", "report", "ready").to_dict()
        intent = dict(action="send", id="pin", outcome="in_flight_unknown", from_state="ready",
                      side_effect="write", started_at=1.0)
        accepted = dict(intent, outcome="accepted_unverified")
        for bad in (dict(attempts=-1), dict(attempts=1.5), dict(generation=False), dict(generation=-2),
                    dict(verified_at_step=True), dict(evidence_since="invalid"), dict(evidence_ttl=0),
                    dict(request_hash="invalid"), dict(last_error_code=[]), dict(created_at=float("nan")),
                    dict(facts=[]), dict(obs=False), dict(scenario=1), dict(history=[None, {}]),
                    dict(pending_action={}), dict(pending_action=dict(intent, action=" ")),
                    dict(generation=1, pending_action={"action": "send", "outcome": "in_flight_unknown"}),
                    dict(pending_action=dict(intent, id=False)), dict(pending_action=dict(intent, from_state="other")),
                    dict(pending_action=dict(intent, side_effect="read")), dict(pending_action=accepted),
                    dict(accepted_action=intent), dict(accepted_action=accepted, last_effect_delivered=False),
                    dict(accepted_action=dict(accepted, outcome="closed_unverified"), last_effect_delivered=True)):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "corrupt snapshot"):
                validate_snapshot(dict(base, **bad), "t", "test")

    def test_invalid_counter_cannot_replace_a_committed_snapshot(self):
        for store in self.stores:
            task = TaskState("t", "report", "ready")
            store.save(task)
            task.attempts = True
            with self.assertRaisesRegex(ValueError, "corrupt snapshot"):
                store.save(task)
            self.assertEqual(store.load("t").attempts, 0)
