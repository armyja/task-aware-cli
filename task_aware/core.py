"""Core state machine, atomic storage, action routing, and trace logging.

Pure Python standard library — zero external dependencies.
Design principles:
1. Decouple full task history (persisted on disk) from the Agent's active context.
2. Always preserve `ed` (effect_delivered) and `gv` (goal_verified) — even in compact mode.
   `ed`/`err` bind to the explicit request; `gv` tracks persisted verification state.
3. Strict `dry_run` isolation: write/destructive actions without a `preview` callback are
   NEVER invoked (`DRY_RUN_UNSUPPORTED`), and callbacks run on a deep-copied snapshot.
4. Write-ahead `pending_action` intent before write/destructive execution, persisted BEFORE
   running follow-up auto probes so crashes never silently re-expose an already-submitted write.
5. Guard `auto_advance` strictly: never run destructive or non-idempotent write actions, and
   stop immediately on `dry_run`, `error_code`, `failed`, or fixed-point self-loops.
6. Log UTF-8 bytes on EVERY operation — including terminal `TASK_ALREADY_TERMINAL` retries
   and `create_replay` idempotent hits.
7. JSON assumes one executor. SQLiteStore adds conditional writes for one local database.
   Timeout enforcement on blocking I/O belongs in handlers or outer callers.
"""

from __future__ import annotations

import copy
import dataclasses
import errno
import hashlib
import json
import math
import os
import re
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Protocol, Tuple


from .params import ParamSpec


VALID_SIDE_EFFECTS = ("read", "write", "destructive")


def utc_ts() -> float:
    return round(time.time(), 3)


def compact_json(obj: Any) -> str:
    """Serialize compact JSON with no wasted whitespace (saves tokens)."""
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _finite_float(token: str) -> float:
    # JSON numbers such as 1e999 can also overflow the runtime's float range.
    value = float(token)
    if not math.isfinite(value):
        raise ValueError("non-finite JSON number")
    return value


def _load_json(text: str) -> Any:
    return json.loads(text, parse_float=_finite_float, parse_constant=_finite_float)


def _decode_trace(records: Iterable[bytes]) -> Tuple[List[Dict[str, Any]], int]:
    rows, skipped = [], 0
    for raw in records:
        try:
            row = _load_json(raw.decode("utf-8"))
        except (ValueError, RecursionError):
            row = None
        if isinstance(row, dict):
            rows.append(row)
        else:
            skipped += 1
    return rows, skipped


def utf8_bytes(obj: Any) -> int:
    """Measure serialized UTF-8 byte length (accurate for CJK and ASCII alike)."""
    return len(compact_json(obj).encode("utf-8"))


@dataclass
class ActionSpec:
    id: str
    desc: str
    handler: Callable[["TaskState", Dict[str, Any]], "TransitionResult"]
    safe_auto: bool = False
    side_effect: str = "write"  # "read" | "write" | "destructive"
    idempotent: bool = False
    # Optional read-only preview hook invoked on dry_run=True instead of handler.
    preview: Optional[Callable[["TaskState", Dict[str, Any]], "TransitionResult"]] = None
    # separate cost/gate class from side_effect so read-only vision/expensive
    # actions are never auto-recommended for auto_advance.
    cost_class: str = "control"  # "control" | "vision" | "external"
    requires_explicit_gate: bool = False
    escape: bool = False
    params: Optional[ParamSpec] = None
    vision_budget: int = 0

    def __post_init__(self) -> None:
        if self.side_effect not in VALID_SIDE_EFFECTS:
            raise ValueError(f"invalid side_effect: {self.side_effect!r} (expected {VALID_SIDE_EFFECTS})")
        if self.cost_class not in ("control", "vision", "external"):
            raise ValueError(f"invalid cost_class: {self.cost_class!r}")
        if not all(isinstance(v, bool) for v in (self.safe_auto, self.idempotent, self.requires_explicit_gate, self.escape)):
            raise TypeError("action safety flags must be booleans")
        if type(self.vision_budget) is not int or self.vision_budget < 0:
            raise ValueError("vision_budget must be a non-negative integer")
        if self.vision_budget and (self.side_effect != "read" or self.cost_class != "vision"):
            raise ValueError("only visual reads may have a frame budget")
        if self.params is not None and not isinstance(self.params, ParamSpec):
            raise TypeError("params must be a ParamSpec")
        if self.escape and self.side_effect != "read":
            raise ValueError("escape must be read-only")
        if self.side_effect == "read":
            self.idempotent = True

    @property
    def auto_eligible(self) -> bool:
        if self.params is not None or self.escape or not self.safe_auto or self.side_effect == "destructive":
            return False
        if self.requires_explicit_gate or (self.cost_class == "vision" and not self.vision_budget):
            return False
        if self.side_effect == "write" and not self.idempotent:
            return False
        return True


@dataclass
class TransitionResult:
    new_state: str
    effect_delivered: bool = True
    goal_verified: bool = False
    summary: str = ""
    facts: Dict[str, Any] = field(default_factory=dict)
    error_code: Optional[str] = None
    dry_run: bool = False
    failed: bool = False
    outcome_unknown: bool = False
    auto_note: Optional[str] = None
    # Optional lightweight progress marker (e.g. cursor/page/count) so legal pagination
    # loops revisiting the same state name are distinguished from no-progress cycles.
    progress_key: Optional[str] = None
    retryable: bool = False

    def __post_init__(self) -> None:
        if not all(isinstance(v, bool) for v in (
            self.effect_delivered, self.goal_verified, self.dry_run, self.failed, self.outcome_unknown, self.retryable
        )):
            raise TypeError("transition flags must be booleans")
        if self.dry_run:
            self.effect_delivered = False
            self.goal_verified = False
            self.failed = False
            self.outcome_unknown = False


def _is_contradictory_result(res: TransitionResult) -> bool:
    return res.goal_verified and (res.failed or bool(res.error_code) or res.outcome_unknown)


def _is_valid_state_name(value: Any) -> bool:
    return _is_valid_action_id(value)


def _is_valid_action_id(value: Any) -> bool:
    return (
        isinstance(value, str)
        and bool(value.strip())
        and value == value.strip()
        and not any(ord(c) < 32 for c in value)
    )


_NOTABLE_AUTO_STOPS = ("escape_only", "await_decision", "dry_run", "error", "not_delivered", "no_progress_cycle", "budget_exhausted")


@dataclass
class TaskState:
    task_id: str
    goal: str
    state: str
    scenario: Dict[str, Any] = field(default_factory=dict)
    facts: Dict[str, Any] = field(default_factory=dict)
    obs: Dict[str, Any] = field(default_factory=dict)  # Replaced wholesale on each discover(replace_obs=True)
    history: List[Dict[str, Any]] = field(default_factory=list)
    created_at: float = field(default_factory=utc_ts)
    updated_at: float = field(default_factory=utc_ts)
    attempts: int = 0
    done: bool = False
    failed: bool = False
    # Persisted verification & pending-write state (survives cold restarts)
    goal_verified: Optional[bool] = None
    last_effect_delivered: Optional[bool] = None
    last_error_code: Optional[str] = None
    last_dry_run: bool = False
    verified_at_step: Optional[int] = None
    reverify_failed: bool = False
    pending_action: Optional[Dict[str, Any]] = None
    request_hash: Optional[str] = None  # Original input, before handlers change scenario.

    accepted_action: Optional[Dict[str, Any]] = None
    generation: int = 0
    evidence_since: float = 0
    evidence_ttl: Optional[float] = None
    verify_required: bool = False
    # Reconciled steps must not be replayed, even after history trimming.
    settled_writes: List[str] = field(default_factory=list)
    # Per-response cost, deliberately excluded from snapshots.
    frame_usage: List[Dict[str, Any]] = field(default_factory=list, init=False)

    def accepts_stamp(self, stamp: Any) -> bool:
        if not isinstance(stamp, dict):
            return False
        at = stamp.get("at")
        now = time.time()
        return (type(stamp.get("generation")) is int and stamp["generation"] == self.generation
                and type(at) in (float, int) and self.evidence_since <= at <= now
                and now - at <= self.evidence_ttl)

    @property
    def write_locked(self) -> bool:
        return self.pending_action is not None or self.accepted_action is not None or self.verify_required

    @property
    def closed(self) -> bool:
        return self.accepted_action is not None and self.accepted_action.get("outcome") == "closed_unverified"

    @property
    def terminal(self) -> bool:
        """Stopping without verification must never set the success flag (done)."""
        return self.done or self.failed or self.closed

    @property
    def can_close(self) -> bool:
        intent = self.accepted_action
        return (not self.terminal and not self.verify_required and self.pending_action is None
                and intent is not None and intent.get("outcome") == "accepted_unverified"
                and _is_valid_action_id(intent.get("id")) and self.last_effect_delivered is True
                and self.goal_verified is False)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "goal": self.goal,
            "state": self.state,
            "scenario": self.scenario,
            "facts": self.facts,
            "obs": self.obs,
            "history": self.history,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "attempts": self.attempts,
            "done": self.done,
            "failed": self.failed,
            "goal_verified": self.goal_verified,
            "last_effect_delivered": self.last_effect_delivered,
            "last_error_code": self.last_error_code,
            "last_dry_run": self.last_dry_run,
            "verified_at_step": self.verified_at_step,
            "reverify_failed": self.reverify_failed,
            "pending_action": self.pending_action,
            "accepted_action": self.accepted_action,
            "generation": self.generation,
            "evidence_since": self.evidence_since,
            "evidence_ttl": self.evidence_ttl,
            "verify_required": self.verify_required,
            **({"settled_writes": self.settled_writes} if self.settled_writes else {}),
            "request_hash": self.request_hash,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TaskState":
        return cls(
            task_id=data["task_id"],
            goal=data["goal"],
            state=data["state"],
            scenario=data.get("scenario") or {},
            facts=data.get("facts") or {},
            obs=data.get("obs") or {},
            history=data.get("history") or [],
            created_at=data.get("created_at", utc_ts()),
            updated_at=data.get("updated_at", utc_ts()),
            attempts=int(data.get("attempts", 0)),
            done=bool(data.get("done", False)),
            failed=bool(data.get("failed", False)),
            goal_verified=data.get("goal_verified"),
            last_effect_delivered=data.get("last_effect_delivered"),
            last_error_code=data.get("last_error_code"),
            last_dry_run=bool(data.get("last_dry_run", False)),
            verified_at_step=data.get("verified_at_step"),
            reverify_failed=bool(data.get("reverify_failed", False)),
            pending_action=data.get("pending_action"),
            accepted_action=data.get("accepted_action"),
            generation=data.get("generation", 0),
            evidence_since=data.get("evidence_since", 0),
            evidence_ttl=data.get("evidence_ttl"),
            verify_required=data.get("verify_required", False),
            settled_writes=data.get("settled_writes", []),
            request_hash=data.get("request_hash"),
        )


class TaskStorage(Protocol):
    def exists(self, task_id: str) -> bool: ...
    def save(self, task: TaskState) -> None: ...
    def load(self, task_id: str) -> TaskState: ...
    def log_trace(self, event: Dict[str, Any]) -> None: ...
    def read_trace(self) -> List[Dict[str, Any]]: ...


def _valid_snapshot_verdict(data: Dict[str, Any]) -> bool:
    # Check before from_dict or the legacy history fallback can coerce "false" to True.
    incompatible = ("failed", "last_dry_run", "reverify_failed", "verify_required")
    if any(type(data.get(key, False)) is not bool for key in incompatible):
        return False
    history = data.get("history", [])
    if not isinstance(history, list) or not all(isinstance(entry, dict) for entry in history):
        return False
    last = history[-1] if history else {}
    gv = data.get("goal_verified")
    ed = data.get("last_effect_delivered")
    if gv is None:
        gv = last.get("goal_verified", False)
    if ed is None:
        ed = last.get("effect_delivered", False)
    if type(gv) is not bool or type(ed) is not bool or data.get("done", False) is not gv:
        return False
    locked = data.get("pending_action") is not None or data.get("accepted_action") is not None
    if locked and (data.get("verify_required") or data.get("failed")):
        return False
    return not gv or not (locked or any(data.get(key) for key in incompatible))


def _valid_time(value: Any) -> bool:
    return type(value) in (int, float) and 0 <= value < math.inf


def _valid_intent(data: Dict[str, Any]) -> bool:
    pending, accepted = data.get("pending_action"), data.get("accepted_action")
    if pending is None and accepted is None:
        return True
    if pending is not None and accepted is not None:
        return False
    intent = pending if pending is not None else accepted
    if not isinstance(intent, dict) or not _is_valid_action_id(intent.get("action")):
        return False
    outcome = intent.get("outcome")
    # Migrated two-field legacy locks still block writes. Never invent a receipt ID.
    if (pending is not None and set(intent) == {"action", "outcome"}
            and data.get("request_hash") is None and data.get("generation", 0) == 0):
        return outcome == "in_flight_unknown"
    if (not _is_valid_action_id(intent.get("id")) or intent.get("from_state") != data["state"]
            or intent.get("side_effect") not in ("write", "destructive")
            or not _valid_time(intent.get("started_at"))):
        return False
    if pending is not None:
        return outcome == "in_flight_unknown"
    if data.get("last_effect_delivered") is not True:
        return False
    reason = intent.get("closed_reason")
    return outcome == "accepted_unverified" or (
        outcome == "closed_unverified" and isinstance(reason, str) and bool(reason.strip()))


def validate_snapshot(data: Any, task_id: str, source: str, *,
                      allow_mismatch: bool = False) -> Optional[Dict[str, Any]]:
    if not isinstance(data, dict):
        raise ValueError(f"corrupt snapshot for {task_id!r}: {source}")
    stored_id = data.get("task_id")
    if stored_id != task_id:
        if allow_mismatch and isinstance(stored_id, str):
            return None
        raise ValueError(f"task_id collision: requested {task_id!r}, stored {stored_id!r}")
    attempts, generation = data.get("attempts", 0), data.get("generation", 0)
    step, ttl = data.get("verified_at_step"), data.get("evidence_ttl")
    digest, error = data.get("request_hash"), data.get("last_error_code")
    if (
        not _is_valid_state_name(data.get("state"))
        or not isinstance(data.get("goal"), str)
        or not all(isinstance(data.get(k, {}), dict) for k in ("scenario", "facts", "obs"))
        or not all(type(n) is int and n >= 0 for n in (attempts, generation))
        or (step is not None and (type(step) is not int or not 0 <= step <= attempts))
        or (digest is not None and (not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest)))
        or (error is not None and not isinstance(error, str))
        or not all(_valid_time(data.get(k, 0)) for k in ("created_at", "updated_at", "evidence_since"))
        or (ttl is not None and (not _valid_time(ttl) or ttl == 0))
        or not _valid_snapshot_verdict(data)
        or not isinstance(data.get("settled_writes", []), list)
        or not all(_is_valid_action_id(a) for a in data.get("settled_writes", []))
        or not _valid_intent(data)
    ):
        raise ValueError(f"corrupt snapshot for {task_id!r}: {source}")
    return data


def _decode_snapshot(body: str, task_id: str, source: str, *, allow_mismatch: bool = False):
    try:
        data = _load_json(body)
    except (ValueError, RecursionError) as exc:
        raise ValueError(f"corrupt snapshot for {task_id!r}: {source}") from exc
    return validate_snapshot(data, task_id, source, allow_mismatch=allow_mismatch)


class TaskStore:
    """Atomic JSON file persistence + append-only JSONL trace log."""

    def __init__(self, root: str | Path = ".task_state"):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.trace_path = self.root / "trace.jsonl"
        self.last_skipped_trace_lines: int = 0

    def _task_path(self, task_id: str) -> Path:
        if not task_id or not isinstance(task_id, str):
            raise ValueError(f"invalid task_id: {task_id!r}")
        # collision-free, case-insensitive-safe mapping (works on Windows/macOS/Linux
        # for punctuation, casing, CJK, and reserved names like CON/NUL).
        digest = hashlib.sha256(task_id.encode("utf-8")).hexdigest()[:20]
        return self.root / f"t-{digest}.json"

    def _legacy_path(self, task_id: str) -> Optional[Path]:
        safe = "".join(c for c in task_id if c.isalnum() or c in "-_")
        if not safe:
            return None
        return self.root / f"{safe}.json"

    def _parse_snapshot(self, path: Path, task_id: str, *, allow_mismatch: bool = False) -> Optional[Dict[str, Any]]:
        try:
            body = path.read_text(encoding="utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(f"corrupt snapshot for {task_id!r}: {path.name}") from exc
        return _decode_snapshot(body, task_id, path.name, allow_mismatch=allow_mismatch)

    def _read_snapshot(self, task_id: str) -> Optional[Dict[str, Any]]:
        hashed = self._task_path(task_id)
        if hashed.exists():
            # Never fall back to legacy when the primary snapshot exists or is corrupt.
            return self._parse_snapshot(hashed, task_id)
        legacy = self._legacy_path(task_id)
        if legacy is not None and legacy.exists():
            return self._parse_snapshot(legacy, task_id, allow_mismatch=True)
        return None

    def exists(self, task_id: str) -> bool:
        return self._read_snapshot(task_id) is not None

    def save(self, task: TaskState) -> None:
        task.updated_at = utc_ts()
        target = self._task_path(task.task_id)
        data = validate_snapshot(task.to_dict(), task.task_id, target.name)
        fd, tmp = tempfile.mkstemp(prefix=".tmp-", suffix=".json", dir=str(self.root))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False))
                f.flush()
                os.fsync(f.fileno())
            # Retry only the atomic swap of the same flushed bytes, never the action.
            for attempt in range(4):
                try:
                    os.replace(tmp, target)
                    break
                except OSError as exc:
                    if attempt == 3 or exc.errno not in (errno.EACCES, errno.EPERM, errno.EBUSY):
                        raise
                    time.sleep(0.01 * (attempt + 1))
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        # Clean up exact-matching legacy snapshot after atomic commit to the hashed path.
        legacy = self._legacy_path(task.task_id)
        if legacy is not None and legacy != target and legacy.exists():
            try:
                data = json.loads(legacy.read_text(encoding="utf-8"))
                if data.get("task_id") == task.task_id:
                    legacy.unlink()
            except (OSError, json.JSONDecodeError):
                pass

    def load(self, task_id: str) -> TaskState:
        data = self._read_snapshot(task_id)
        if data is None:
            raise FileNotFoundError(f"task not found: {task_id}")
        return TaskState.from_dict(data)

    def log_trace(self, event: Dict[str, Any]) -> None:
        record = (compact_json({"ts": utc_ts(), **event}) + "\n").encode("utf-8")
        with self.trace_path.open("ab+") as f:
            # Delimit a torn final record before appending the next good one.
            if f.tell():
                f.seek(-1, os.SEEK_END)
                if f.read(1) != b"\n":
                    f.write(b"\n")
            f.write(record)

    def read_trace(self) -> List[Dict[str, Any]]:
        self.last_skipped_trace_lines = 0
        if not self.trace_path.exists():
            return []
        with self.trace_path.open("rb") as stream:
            rows, self.last_skipped_trace_lines = _decode_trace(line for line in stream if line.strip())
        return rows


class TaskEngine:
    """State-constrained task controller implementing the 8 standard primitives:

    create / status / actions / act / verify / resume / discover / learn
    """

    def __init__(
        self,
        store: TaskStorage,
        initial_state: str,
        actions_for_state: Callable[[TaskState], List[ActionSpec]],
        verifier: Callable[[TaskState], Tuple[bool, str, Dict[str, Any]]],
        discoverer: Optional[Callable[[TaskState], Dict[str, Any]]] = None,
        auto_advance: bool = True,
        compact_output: bool = True,
        id_only_actions: bool = True,
        max_auto_steps: int = 8,
        # optional view-layer projector so durable disk facts never bloat responses.
        fact_projector: Optional[Callable[[TaskState], Dict[str, Any]]] = None,
        history_limit: Optional[int] = None,
        evidence_ttl: Optional[float] = None,
        obs_projector: Optional[Callable[[TaskState], Dict[str, Any]]] = None,
    ):
        self.store = store
        if not _is_valid_state_name(initial_state):
            raise ValueError("initial_state must be nonempty without outer whitespace or control characters")
        self.initial_state = initial_state
        self.actions_for_state = actions_for_state
        self.verifier = verifier
        self.discoverer = discoverer
        if not isinstance(auto_advance, bool):
            raise TypeError("auto_advance must be a boolean")
        self.auto_advance = auto_advance
        self.compact_output = compact_output
        self.id_only_actions = id_only_actions
        self.max_auto_steps = max_auto_steps
        self.fact_projector = fact_projector
        self.obs_projector = obs_projector
        if history_limit is not None and (type(history_limit) is not int or history_limit < 1):
            raise ValueError("history_limit must be a positive integer or None")
        self.history_limit = history_limit
        if evidence_ttl is not None and (type(evidence_ttl) not in (int, float)
                                         or not math.isfinite(evidence_ttl) or evidence_ttl <= 0):
            raise ValueError("evidence_ttl must be finite and positive")
        self.evidence_ttl = evidence_ttl

    def _delivery_flags(self, task: TaskState, *, rejected: bool = False) -> Dict[str, bool]:
        """A pending write has no confirmed delivery, even after a successful read."""
        flags = self._persisted_flags(task) or {}
        ed = bool(flags.get("effect_delivered")) and not rejected and task.pending_action is None
        gv = bool(flags.get("goal_verified"))
        if self.compact_output:
            return {"ed": ed, "gv": gv}
        return {"effect_delivered": ed, "goal_verified": gv}

    def _format_actions(self, specs: List[ActionSpec]) -> Any:
        if self.id_only_actions:
            return [s.id for s in specs]
        if self.compact_output:
            return [{"id": s.id, "d": s.desc} for s in specs]
        return [{"id": s.id, "description": s.desc} for s in specs]

    def _inspect_specs(self, task: TaskState) -> Tuple[List[ActionSpec], Optional[Tuple[str, str]]]:
        if task.terminal:
            return [], None
        if not _is_valid_state_name(task.state):
            return [], ("INVALID_STATE", f"invalid state name {task.state!r}")
        specs = self.actions_for_state(task)
        seen = set()
        for s in specs:
            if not isinstance(s, ActionSpec):
                return [], ("INVALID_ACTION_SPEC", f"invalid action spec in '{task.state}'")
            if not _is_valid_action_id(s.id):
                return [], ("INVALID_ACTION_SPEC", f"invalid action id {s.id!r} in '{task.state}'")
            if s.id in seen:
                return [], ("AMBIGUOUS_ACTION_ID", f"duplicate action id '{s.id}' in '{task.state}'")
            seen.add(s.id)
        if task.reverify_failed or task.write_locked:
            return [s for s in specs if s.side_effect == "read"], None
        if task.settled_writes:
            specs = [s for s in specs if s.side_effect == "read" or s.id not in task.settled_writes]
        return specs, None

    def _available_specs(self, task: TaskState) -> List[ActionSpec]:
        specs, _ = self._inspect_specs(task)
        return specs

    def _intent_fields(self, task: TaskState) -> Dict[str, Any]:
        if task.verify_required:
            return {"verify_required": True}
        pending = task.pending_action is not None
        intent = task.pending_action if pending else task.accepted_action
        if intent is None:
            return {}
        if self.compact_output:
            fields = {"pending" if pending else "accepted": intent.get("action"), "pin": intent.get("id")}
        else:
            fields = {"pending_action" if pending else "accepted_action": intent}
        if task.closed:
            fields.update(closed=True, outcome=intent["outcome"], closed_reason=intent.get("closed_reason"))
        elif task.can_close:
            fields["can_close"] = True
        return fields

    def _project_facts(self, task: TaskState) -> Dict[str, Any]:
        if self.fact_projector is None:
            return task.facts
        # A projector that merges both dictionaries must not overlay live data on facts.
        return self.fact_projector(dataclasses.replace(task, obs={}) if task.obs else task)

    def _project_obs(self, task: TaskState) -> Dict[str, Any]:
        if not task.obs:
            return {}
        if self.obs_projector is not None:
            projected = self.obs_projector(dataclasses.replace(task, facts={}))
        elif self.fact_projector is not None:
            # Reapply the same masks to this source, never substitute the durable value.
            projected = self.fact_projector(dataclasses.replace(task, facts=task.obs))
        else:
            return task.obs
        return {key: projected[key] for key in task.obs if key in projected}

    def _view(
        self,
        task: TaskState,
        extra: Optional[Dict[str, Any]] = None,
        auto_steps: Optional[List[str]] = None,
        *,
        preserve_pending_ed: bool = False,
        _inspected: Optional[Tuple[List[ActionSpec], Optional[Tuple[str, str]]]] = None,
    ) -> Dict[str, Any]:
        specs, spec_err = _inspected if _inspected is not None else self._inspect_specs(task)
        view_facts = self._project_facts(task)
        view_obs = self._project_obs(task)
        if task.frame_usage:
            extra = {**(extra or {}), "vision": task.frame_usage}
        if self.compact_output:
            out: Dict[str, Any] = {
                "id": task.task_id,
                "st": task.state,
                "ok": task.done,
                "acts": self._format_actions(specs),
            }
            if task.failed:
                out["fail"] = True
            if view_facts:
                out["facts"] = view_facts
            if view_obs:
                out["obs"] = view_obs
            out.update(self._intent_fields(task))
            if auto_steps:
                out["auto"] = auto_steps
            if extra:
                for k, v in extra.items():
                    if v is not None and v != "" and v != {}:
                        out[k] = v
            if spec_err is not None:
                for k, v in self._err_extra(spec_err[0], spec_err[1]).items():
                    out.setdefault(k, v)
            for key, value in self._delivery_flags(task).items():
                out.setdefault(key, value)
            if task.pending_action is not None:
                if not preserve_pending_ed:
                    out["ed"] = False
                out.setdefault("err", "PENDING_OUTCOME_UNKNOWN")
            return out

        out = {
            "task_id": task.task_id,
            "goal": task.goal,
            "state": task.state,
            "done": task.done,
            "failed": task.failed,
            "attempts": task.attempts,
            "facts": view_facts,
            "obs": view_obs,
            "available_actions": self._format_actions(specs),
        }
        out.update(self._intent_fields(task))
        if auto_steps:
            out["auto_executed"] = auto_steps
        if extra:
            out.update(extra)
        if spec_err is not None:
            for k, v in self._err_extra(spec_err[0], spec_err[1]).items():
                out.setdefault(k, v)
        for key, value in self._delivery_flags(task).items():
            out.setdefault(key, value)
        if task.pending_action is not None:
            if not preserve_pending_ed:
                out["effect_delivered"] = False
            out.setdefault("error_code", "PENDING_OUTCOME_UNKNOWN")
        return out

    def _err_extra(self, code: str, message: str) -> Dict[str, Any]:
        if self.compact_output:
            return {"err": code, "msg": message}
        return {"error_code": code, "error": message}

    def _persisted_flags(self, task: TaskState) -> Optional[Dict[str, Any]]:
        if task.last_effect_delivered is None and task.goal_verified is None and task.last_error_code is None:
            if not task.history and not task.last_dry_run:
                return None
        ed = task.last_effect_delivered
        gv = task.goal_verified
        err = task.last_error_code
        if task.history:
            last = task.history[-1]
            if ed is None:
                ed = bool(last.get("effect_delivered", False))
            if gv is None:
                gv = bool(last.get("goal_verified", False))
        return {
            "effect_delivered": bool(ed) if ed is not None else False,
            "goal_verified": bool(gv) if gv is not None else False,
            "dry_run": task.last_dry_run,
            "error_code": err,
            "summary": task.history[-1].get("summary", "") if task.history else "",
        }

    def _flags_extra(self, flags: Dict[str, Any], include_summary: bool = True) -> Dict[str, Any]:
        if self.compact_output:
            out: Dict[str, Any] = {
                "ed": flags["effect_delivered"],
                "gv": flags["goal_verified"],
            }
            if flags.get("dry_run"):
                out["dry"] = True
            if include_summary and flags.get("summary"):
                out["msg"] = flags["summary"]
            if flags.get("error_code"):
                out["err"] = flags["error_code"]
            return out
        out = {
            "effect_delivered": flags["effect_delivered"],
            "goal_verified": flags["goal_verified"],
        }
        if include_summary:
            out["summary"] = flags.get("summary", "")
        if flags.get("dry_run"):
            out["dry_run"] = True
        if flags.get("error_code"):
            out["error_code"] = flags["error_code"]
        return out

    def _auto_stop_extra(self, stop_reason: Optional[str], *, has_err: bool = False, has_dry: bool = False) -> Dict[str, Any]:
        if stop_reason not in _NOTABLE_AUTO_STOPS:
            return {}
        if stop_reason == "dry_run" and has_dry:
            return {}
        if stop_reason != "dry_run" and has_err:
            return {}
        return {"auto_stop": stop_reason} if self.compact_output else {"auto_stop_reason": stop_reason}

    def _next_trace_meta(self, task: TaskState, specs: Optional[List[ActionSpec]] = None) -> Dict[str, Any]:
        next_specs = self._available_specs(task) if specs is None else specs
        view_facts = self._project_facts(task)
        return {
            "branch_count": len(next_specs),
            "facts_bytes": utf8_bytes(view_facts) if view_facts else 0,
            "next_action_ids": [s.id for s in next_specs],
            "next_side_effects": [s.side_effect for s in next_specs],
            "next_idempotent": [s.idempotent for s in next_specs],
            "next_auto_eligible": [s.auto_eligible for s in next_specs],
            "next_cost_classes": [s.cost_class for s in next_specs],
            "next_vision_budgets": [s.vision_budget for s in next_specs],
            "next_explicit_gates": [s.requires_explicit_gate or s.escape or s.params is not None for s in next_specs],
        }

    def _exists(self, task_id: str) -> bool:
        if hasattr(self.store, "exists"):
            return bool(self.store.exists(task_id))
        try:
            self.store.load(task_id)
            return True
        except FileNotFoundError:
            return False

    def create(
        self,
        goal: str,
        scenario: Optional[Dict[str, Any]] = None,
        task_id: Optional[str] = None,
        *,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        if not isinstance(dry_run, bool):
            raise TypeError("dry_run must be a boolean")
        if task_id is None:
            for _ in range(8):
                tid = f"T-{uuid.uuid4().hex[:8]}"
                if not self._exists(tid):
                    break
            else:
                raise RuntimeError("could not allocate a unique task ID")
        elif isinstance(task_id, str) and task_id:
            tid = task_id
        else:
            raise ValueError("task_id must be a non-empty string")
        original = json.dumps([goal, scenario or {}], ensure_ascii=False, sort_keys=True,
                              separators=(",", ":"), allow_nan=False)
        request_hash = hashlib.sha256(original.encode("utf-8")).hexdigest()
        # never overwrite or re-open an existing task on duplicate create().
        if task_id is not None and self._exists(tid):
            existing = self.store.load(tid)
            if dry_run:
                # Never preview over a live or completed task, even on a replay.
                conflict = TaskState(tid, goal, self.initial_state)
                return self._view(conflict, extra={
                    **self._err_extra("TASK_ID_CONFLICT", "use a fresh preview ID"),
                    "dry" if self.compact_output else "dry_run": True, "plan": [],
                }, _inspected=([], None))
            if existing.goal != goal or existing.request_hash not in (None, request_hash):
                # Never report another request's success or expose its actions.
                view = self._view(TaskState(tid, goal, self.initial_state, failed=True),
                                  extra=self._err_extra("TASK_ID_CONFLICT", "task ID belongs to a different request"))
                self.store.log_trace({"op": "reject", "task_id": tid, "state": existing.state,
                                      "action": "create", "error_code": "TASK_ID_CONFLICT",
                                      "bytes": utf8_bytes(view)})
                return view
            flags = self._persisted_flags(existing)
            extra = self._flags_extra(flags, include_summary=False) if flags is not None else {}
            extra["replayed"] = True
            if existing.pending_action is not None:
                extra.update(self._err_extra("PENDING_OUTCOME_UNKNOWN", "verify pending outcome first"))
            view = self._view(existing, extra=extra)
            self.store.log_trace({
                "op": "create_replay",
                "task_id": tid,
                "state": existing.state,
                "bytes": utf8_bytes(view),
            })
            return view

        task = TaskState(
            task_id=tid,
            goal=goal,
            state=self.initial_state,
            scenario=dict(scenario or {}),
            request_hash=request_hash,
            evidence_ttl=self.evidence_ttl,
        )
        auto_steps: List[str] = []
        preview_flags: Optional[Dict[str, Any]] = None
        stop_reason: Optional[str] = None
        if dry_run:
            return self._preview_chain(copy.deepcopy(task))
        if self.auto_advance:
            auto_steps, preview_flags, stop_reason = self._run_auto_chain(task)
        if not auto_steps:  # Every completed transition already committed its own snapshot.
            self.store.save(task)

        flags = preview_flags if (preview_flags is not None and not auto_steps) else self._persisted_flags(task)
        if flags and auto_steps and stop_reason == "dry_run":
            # Report the committed action, with the later preview as the stop reason.
            flags["dry_run"] = False
        extra = self._flags_extra(flags) if flags is not None else {}
        extra.update(self._auto_stop_extra(
            stop_reason,
            has_err=bool(extra.get("err") or extra.get("error_code")),
            has_dry=bool(extra.get("dry") or extra.get("dry_run")),
        ))
        inspected = self._inspect_specs(task)
        view = self._view(task, extra=extra or None, auto_steps=auto_steps, _inspected=inspected)

        ev: Dict[str, Any] = {
            "op": "create",
            "task_id": tid,
            "state": task.state,
            "auto_steps": len(auto_steps),
            "bytes": utf8_bytes(view),
            **self._next_trace_meta(task, specs=inspected[0]),
        }
        if stop_reason:
            ev["auto_stop_reason"] = stop_reason
        self.store.log_trace(ev)
        return view

    def _preview_chain(self, task: TaskState) -> Dict[str, Any]:
        """Read ahead on a disposable task. Never call a write, save, or log."""
        plan = []
        extra = {"dry" if self.compact_output else "dry_run": True, "plan": plan}
        seen = {self._progress_signature(task)}
        for _ in range(self.max_auto_steps):
            specs, error = self._inspect_specs(task)
            specs = [s for s in specs if not s.escape]
            if error or len(specs) != 1:
                break
            spec = specs[0]
            if spec.side_effect != "read" or not spec.auto_eligible:
                break
            plan.append(spec.id)
            res = self._invoke(task, spec, copy.deepcopy(task), {"dry_run": True}, preview=True, log=False)
            if not _is_valid_state_name(res.new_state) or _is_contradictory_result(res):
                extra.update(self._err_extra("INVALID_PREVIEW", "invalid read result"))
                break
            task.facts.update(res.facts)
            if res.error_code or res.failed or res.outcome_unknown or not (res.effect_delivered or res.dry_run):
                extra.update(self._err_extra(res.error_code or "PREVIEW_STOPPED", res.summary))
                break
            task.state = res.new_state
            signature = self._progress_signature(task, res.progress_key)
            if res.goal_verified or signature in seen:
                break
            seen.add(signature)
        return self._view(task, extra=extra)

    def _progress_signature(self, task: TaskState, progress_key: Optional[str] = None) -> str:
        return compact_json({
            "st": task.state,
            "facts": task.facts,
            "obs": task.obs,
            "pk": progress_key,
        })

    def _invoke(self, task, spec, snapshot, params, *, preview=False, log=True):
        handler = spec.preview if preview and spec.preview else spec.handler
        if not spec.vision_budget:
            return handler(snapshot, params)

        class BudgetExceeded(Exception):
            pass

        count = 0

        def capture(read_one, *args, **kwargs):
            nonlocal count
            if count >= spec.vision_budget:
                raise BudgetExceeded
            count += 1
            return read_one(*args, **kwargs)

        try:
            return handler(snapshot, {**params, "capture": capture})
        except BudgetExceeded:
            return TransitionResult(task.state, effect_delivered=False, error_code="VISION_BUDGET_EXHAUSTED")
        finally:
            usage = {"action": spec.id, "frames": count, "vision_budget": spec.vision_budget}
            task.frame_usage.append(usage)
            if log:
                self.store.log_trace({"op": "vision", "task_id": task.task_id, **usage})

    def _execute(self, task: TaskState, spec: ActionSpec, params: Dict[str, Any]) -> TransitionResult:
        """Use the same write-ahead and snapshot rules for explicit and automatic actions."""
        writing = spec.side_effect in ("write", "destructive")
        if writing:
            task.generation += 1
            task.evidence_since = time.time()
            task.last_dry_run = False
            task.pending_action = {
                "id": uuid.uuid4().hex[:8],
                "action": spec.id,
                "from_state": task.state,
                "side_effect": spec.side_effect,
                "started_at": utc_ts(),
                "outcome": "in_flight_unknown",
            }
            self.store.save(task)
        snapshot = copy.deepcopy(task)
        res = self._invoke(task, spec, snapshot, params)
        if task.evidence_ttl is not None and not res.dry_run:
            if writing:
                task.evidence_since = time.time()
            if writing and res.error_code and not res.failed and not res.goal_verified:
                # In strict mode an ambiguous write error needs reconciliation.
                res = dataclasses.replace(res, outcome_unknown=True)
        if ((task.evidence_ttl is not None or task.settled_writes or task.reverify_failed) and res.goal_verified
                and not _is_contradictory_result(res) and _is_valid_state_name(res.new_state)):
            task.verify_required = True
            res = dataclasses.replace(res, goal_verified=False)
        if res.dry_run:
            # An unexpected preview must not persist changes made by the handler.
            if writing:
                task.pending_action = None
            task.last_dry_run = True
            self.store.save(task)
        elif _is_valid_state_name(res.new_state) and not _is_contradictory_result(res) and not res.outcome_unknown:
            task.facts, task.scenario, task.obs = snapshot.facts, snapshot.scenario, snapshot.obs
        return res

    def _run_auto_chain(self, task: TaskState) -> Tuple[List[str], Optional[Dict[str, Any]], Optional[str]]:
        executed: List[str] = []
        preview_flags: Optional[Dict[str, Any]] = None
        stop_reason: Optional[str] = None
        seen_sigs = {self._progress_signature(task)}
        retry_id = None
        for step_idx in range(self.max_auto_steps):
            if task.terminal or task.write_locked:
                stop_reason = "terminal"
                break
            specs, spec_err = self._inspect_specs(task)
            if spec_err is not None:
                stop_reason = "error"
                break
            candidates = [s for s in specs if not s.escape]
            if not candidates:
                stop_reason = "escape_only" if specs else "no_actions"
                break
            if len(candidates) != 1 or not candidates[0].auto_eligible:
                stop_reason = "await_decision"
                break
            spec = candidates[0]
            if retry_id is not None and (spec.id != retry_id or spec.side_effect != "read"
                                         or spec.cost_class != "control"):
                stop_reason = "error"
                break
            prev_state = task.state
            res = self._execute(task, spec, {})
            if res.dry_run:
                self.store.log_trace(self._apply_transition(task, spec, res, auto=True))
                preview_flags = {
                    "effect_delivered": False,
                    "goal_verified": False,
                    "dry_run": True,
                    "error_code": res.error_code,
                    "summary": res.summary,
                }
                stop_reason = "dry_run"
                break
            trace_ev = self._apply_transition(task, spec, res, auto=True)
            if retry_id is not None:
                trace_ev["retry"] = 1
            self.store.save(task)
            if trace_ev is not None:
                self.store.log_trace(trace_ev)
            executed.append(spec.id)
            if task.terminal:
                stop_reason = "terminal"
                break
            if not _is_valid_state_name(res.new_state) or _is_contradictory_result(res) or res.outcome_unknown:
                stop_reason = "error"
                break
            if res.error_code or res.failed:
                if (res.retryable and res.error_code and retry_id is None and
                        spec.side_effect == "read" and spec.cost_class == "control" and
                        task.state == prev_state and step_idx + 1 < self.max_auto_steps):
                    retry_id = spec.id
                    continue
                stop_reason = "error"
                break
            retry_id = None
            if not res.effect_delivered:
                stop_reason = "not_delivered"
                break
            sig = self._progress_signature(task, res.progress_key)
            if res.new_state == prev_state and res.progress_key is None:
                stop_reason = "no_progress_cycle"
                break
            if sig in seen_sigs:
                stop_reason = "no_progress_cycle"
                break
            seen_sigs.add(sig)
            if step_idx == self.max_auto_steps - 1:
                stop_reason = "budget_exhausted"
        return executed, preview_flags, stop_reason

    def _apply_transition(
        self,
        task: TaskState,
        spec: ActionSpec,
        res: TransitionResult,
        auto: bool = False,
    ) -> Dict[str, Any]:
        if res.dry_run:
            return {
                "op": "dry_run",
                "task_id": task.task_id,
                "from": task.state,
                "action": spec.id,
                "to": res.new_state,
                "auto": auto,
                "side_effect": spec.side_effect,
                "effect_delivered": False,
                "goal_verified": False,
                **({"error_code": res.error_code} if res.error_code else {}),
            }

        prev = task.state
        if not _is_valid_state_name(res.new_state):
            task.attempts += 1
            task.last_effect_delivered = False
            task.goal_verified = False
            task.done = False
            task.last_error_code = "INVALID_STATE"
            task.last_dry_run = False
            task.history.append({
                "step": task.attempts,
                "from": prev,
                "action": spec.id,
                "to": prev,
                "auto": auto,
                "side_effect": spec.side_effect,
                "dry_run": False,
                "effect_delivered": False,
                "goal_verified": False,
                "failed": False,
                "progressed": False,
                "error_code": "INVALID_STATE",
                "summary": "invalid transition target state",
            })
            if self.history_limit is not None:
                del task.history[:-self.history_limit]
            return {
                "op": "act",
                "task_id": task.task_id,
                "from": prev,
                "action": spec.id,
                "to": prev,
                "auto": auto,
                "side_effect": spec.side_effect,
                "dry_run": False,
                "effect_delivered": False,
                "goal_verified": False,
                "failed": False,
                "progressed": False,
                "error_code": "INVALID_STATE",
            }

        if _is_contradictory_result(res):
            task.attempts += 1
            task.last_effect_delivered = False
            task.goal_verified = False
            task.done = False
            task.last_error_code = "CONTRADICTORY_RESULT"
            task.last_dry_run = False
            task.history.append({
                "step": task.attempts,
                "from": prev,
                "action": spec.id,
                "to": prev,
                "auto": auto,
                "side_effect": spec.side_effect,
                "dry_run": False,
                "effect_delivered": False,
                "goal_verified": False,
                "failed": False,
                "progressed": False,
                "error_code": "CONTRADICTORY_RESULT",
                "summary": "contradictory transition result",
            })
            if self.history_limit is not None:
                del task.history[:-self.history_limit]
            return {
                "op": "act",
                "task_id": task.task_id,
                "from": prev,
                "action": spec.id,
                "to": prev,
                "auto": auto,
                "side_effect": spec.side_effect,
                "dry_run": False,
                "effect_delivered": False,
                "goal_verified": False,
                "failed": False,
                "progressed": False,
                "error_code": "CONTRADICTORY_RESULT",
            }

        if res.outcome_unknown:
            err_code = res.error_code or "PENDING_OUTCOME_UNKNOWN"
            task.attempts += 1
            task.last_effect_delivered = False
            task.goal_verified = False
            task.done = False
            task.last_error_code = err_code
            task.last_dry_run = False
            task.history.append({
                "step": task.attempts,
                "from": prev,
                "action": spec.id,
                "to": prev,
                "auto": auto,
                "side_effect": spec.side_effect,
                "dry_run": False,
                "effect_delivered": bool(res.effect_delivered),
                "goal_verified": False,
                "failed": False,
                "progressed": False,
                "outcome_unknown": True,
                "error_code": err_code,
                "summary": res.summary,
            })
            if self.history_limit is not None:
                del task.history[:-self.history_limit]
            return {
                "op": "act",
                "task_id": task.task_id,
                "from": prev,
                "action": spec.id,
                "to": prev,
                "auto": auto,
                "side_effect": spec.side_effect,
                "dry_run": False,
                "effect_delivered": bool(res.effect_delivered),
                "goal_verified": False,
                "failed": False,
                "progressed": False,
                "outcome_unknown": True,
                "error_code": err_code,
            }

        task.state = res.new_state
        task.attempts += 1
        if res.facts:
            task.facts.update(res.facts)
        goal_verified = bool(res.goal_verified)
        task.last_effect_delivered = bool(res.effect_delivered)
        task.goal_verified = goal_verified
        task.last_error_code = res.error_code
        task.last_dry_run = False
        task.pending_action = None
        if goal_verified:
            task.done = True
            task.failed = False
            task.verified_at_step = task.attempts
        elif res.failed:
            task.failed = True
            task.done = False
        task.history.append({
            "step": task.attempts,
            "from": prev,
            "action": spec.id,
            "to": res.new_state,
            "auto": auto,
            "side_effect": spec.side_effect,
            "dry_run": False,
            "effect_delivered": bool(res.effect_delivered),
            "goal_verified": goal_verified,
            "failed": bool(res.failed),
            "progressed": res.progress_key is not None,
            "error_code": res.error_code,
            "summary": res.summary,
        })
        if self.history_limit is not None:
            del task.history[:-self.history_limit]
        return {
            "op": "act",
            "task_id": task.task_id,
            "from": prev,
            "action": spec.id,
            "to": res.new_state,
            "auto": auto,
            "side_effect": spec.side_effect,
            "dry_run": False,
            "effect_delivered": bool(res.effect_delivered),
            "goal_verified": goal_verified,
            "failed": bool(res.failed),
            "progressed": res.progress_key is not None,
            "error_code": res.error_code,
        }

    def status(self, task_id: str) -> Dict[str, Any]:
        task = self.store.load(task_id)
        flags = self._persisted_flags(task)
        extra = self._flags_extra(flags, include_summary=False) if flags is not None else None
        if task.pending_action is not None:
            extra = {**(extra or {}), **self._err_extra("PENDING_OUTCOME_UNKNOWN", f"pending '{task.pending_action.get('action')}'")}
        view = self._view(task, extra=extra)
        self.store.log_trace({
            "op": "status",
            "task_id": task_id,
            "state": task.state,
            "bytes": utf8_bytes(view),
        })
        return view

    def actions(self, task_id: str, *, describe: bool = False) -> Dict[str, Any]:
        task = self.store.load(task_id)
        specs, spec_err = self._inspect_specs(task)
        entries = [{
            "id": s.id, "description": s.desc, "side_effect": s.side_effect,
            "idempotent": s.idempotent, "cost_class": s.cost_class,
            "requires_explicit_gate": s.requires_explicit_gate,
            **({"escape": True} if s.escape else {}),
            **({"vision_budget": s.vision_budget} if s.vision_budget else {}),
            **({"params": list(s.params.names), "required": list(s.params.required),
                "scope": list(s.params.scope), "aliases": s.params.aliases} if s.params else {}),
            "auto_eligible": s.auto_eligible, "can_preview": s.preview is not None or s.side_effect == "read",
        } for s in specs] if describe else self._format_actions(specs)
        view = {"id": task.task_id, "st": task.state, "acts": entries} if self.compact_output else {
            "task_id": task.task_id, "state": task.state, "actions": entries
        }
        view.update(self._delivery_flags(task))
        view.update(self._intent_fields(task))
        if spec_err is not None:
            view.update(self._err_extra(spec_err[0], spec_err[1]))
        elif task.pending_action is not None:
            view.update(self._err_extra("PENDING_OUTCOME_UNKNOWN", "verify pending outcome first"))
        trace_ev: Dict[str, Any] = {
            "op": "actions",
            "task_id": task_id,
            "state": task.state,
            **self._next_trace_meta(task, specs=specs),
            "bytes": utf8_bytes(view),
        }
        if spec_err is not None:
            trace_ev["error_code"] = spec_err[0]
        self.store.log_trace(trace_ev)
        return view

    def _reject_request(self, task: TaskState, action: str, code: str = "TASK_ALREADY_TERMINAL",
                        message: str = "task already terminal") -> Dict[str, Any]:
        flags = self._persisted_flags(task)
        extra = self._flags_extra(flags, include_summary=False) if flags is not None else {}
        extra.update(self._err_extra(code, message))
        extra.update(self._delivery_flags(task, rejected=True))
        view = self._view(task, extra=extra)
        self.store.log_trace({
            "op": "reject", "task_id": task.task_id, "state": task.state,
            "action": action, "error_code": code, "bytes": utf8_bytes(view),
        })
        return view

    def act(
        self,
        task_id: str,
        action_id: str,
        params: Optional[Dict[str, Any]] = None,
        *,
        expected_state: Optional[str] = None,
        expected_attempts: Optional[int] = None,
    ) -> Dict[str, Any]:
        task = self.store.load(task_id)
        if task.terminal:
            return self._reject_request(task, action_id)

        if expected_state is not None and not _is_valid_state_name(expected_state):
            extra = self._err_extra("INVALID_GUARD", "expected_state must be a non-empty string")
            extra.update(self._delivery_flags(task, rejected=True))
            view = self._view(task, extra=extra)
            self.store.log_trace({
                "op": "reject",
                "task_id": task_id,
                "state": task.state,
                "action": action_id,
                "error_code": "INVALID_GUARD",
                "bytes": utf8_bytes(view),
            })
            return view
        if expected_attempts is not None and (type(expected_attempts) is not int or expected_attempts < 0):
            extra = self._err_extra("INVALID_GUARD", "expected_attempts must be a non-negative integer")
            extra.update(self._delivery_flags(task, rejected=True))
            view = self._view(task, extra=extra)
            self.store.log_trace({
                "op": "reject",
                "task_id": task_id,
                "state": task.state,
                "action": action_id,
                "error_code": "INVALID_GUARD",
                "bytes": utf8_bytes(view),
            })
            return view
        if (
            (expected_state is not None and task.state != expected_state)
            or (expected_attempts is not None and task.attempts != expected_attempts)
        ):
            extra = self._err_extra("STALE_COMMAND", f"task state/attempt mismatch in '{task.state}'")
            extra.update(self._delivery_flags(task, rejected=True))
            view = self._view(task, extra=extra)
            self.store.log_trace({
                "op": "reject",
                "task_id": task_id,
                "state": task.state,
                "action": action_id,
                "error_code": "STALE_COMMAND",
                "bytes": utf8_bytes(view),
            })
            return view

        specs, spec_err = self._inspect_specs(task)
        if spec_err is not None:
            err_code, err_msg = spec_err
            extra = self._err_extra(err_code, err_msg)
            extra.update(self._delivery_flags(task, rejected=True))
            view = self._view(task, extra=extra, _inspected=(specs, spec_err))
            self.store.log_trace({
                "op": "reject",
                "task_id": task_id,
                "state": task.state,
                "action": action_id,
                "error_code": err_code,
                "bytes": utf8_bytes(view),
            })
            return view

        spec = next((s for s in specs if s.id == action_id), None)
        call_params = dict(params) if isinstance(params, dict) else {}
        resolved = {}
        param_error = "expected a dictionary" if params is not None and not isinstance(params, dict) else None
        if spec and spec.params is not None and not param_error:
            try:
                call_params, sources = spec.params.resolve(call_params, writing=spec.side_effect != "read")
                resolved = {"resolved": sources}
            except ValueError as exc:
                param_error = str(exc)
        if spec is None or param_error or not isinstance(call_params.get("dry_run", False), bool):
            if spec is None:
                err_code = "REVERIFY_WRITE_BLOCKED" if task.reverify_failed else "INVALID_ACTION_FOR_STATE"
                if task.write_locked:
                    err_code = ("PENDING_OUTCOME_UNKNOWN" if task.pending_action is not None
                                else "VERIFY_REQUIRED" if task.verify_required else "ACCEPTED_UNVERIFIED")
                extra = self._err_extra(err_code, f"invalid '{action_id}' in '{task.state}'")
            elif param_error:
                err_code = "INVALID_PARAMS"
                extra = self._err_extra(err_code, param_error)
                if spec.params:
                    extra["allowed"] = list(spec.params.names)
            else:
                err_code = "INVALID_DRY_RUN"
                extra = self._err_extra(err_code, "dry_run must be a boolean")
            extra.update(self._delivery_flags(task, rejected=True))
            view = self._view(task, extra=extra, _inspected=(specs, spec_err))
            self.store.log_trace({
                "op": "reject",
                "task_id": task_id,
                "state": task.state,
                "action": action_id,
                "error_code": err_code,
                "bytes": utf8_bytes(view),
            })
            return view

        requested_dry = call_params.get("dry_run") is True

        if task.write_locked:
            # Diagnostics cannot commit a transition, release a write, or auto-chain.
            assert spec.side_effect == "read"
            result = self._invoke(task, spec, copy.deepcopy(task), call_params, preview=requested_dry)
            extra = dict(resolved)
            dry = requested_dry or result.dry_run
            code = result.error_code
            if dry:
                extra["dry" if self.compact_output else "dry_run"] = True
            elif not code:
                if result.outcome_unknown:
                    code = "DIAGNOSTIC_OUTCOME_UNKNOWN"
                elif result.failed:
                    code = "DIAGNOSTIC_FAILED"
                elif not result.effect_delivered:
                    code = "DIAGNOSTIC_NOT_DELIVERED"
            delivered = not dry and not code
            extra["ed" if self.compact_output else "effect_delivered"] = delivered
            if delivered:
                task.facts.update(result.facts)
                self.store.save(task)
            if code:
                extra.update(self._err_extra(code, result.summary))
            view = self._view(task, extra=extra)
            self.store.log_trace({"op": "resp", "task_id": task_id, "state": task.state,
                                  "diagnostic": spec.id, "action": spec.id, "bytes": utf8_bytes(view),
                                  **({"dry_run": True} if dry else {}),
                                  **({"error_code": code} if code else {})})
            return view

        # NEVER call a write/destructive execution handler on dry_run!
        if requested_dry:
            if spec.preview is not None or spec.side_effect == "read":
                raw = self._invoke(task, spec, copy.deepcopy(task), call_params, preview=True)
                res = TransitionResult(
                    new_state=raw.new_state,
                    effect_delivered=False,
                    goal_verified=False,
                    summary=raw.summary,
                    error_code=raw.error_code,
                    dry_run=True,
                    failed=False,
                )
            else:
                res = TransitionResult(
                    new_state=task.state,
                    effect_delivered=False,
                    goal_verified=False,
                    summary=f"preview unsupported for {spec.side_effect} '{spec.id}'",
                    error_code="DRY_RUN_UNSUPPORTED",
                    dry_run=True,
                    failed=False,
                )
            task.last_dry_run = True
            self.store.save(task)
        else:
            res = self._execute(task, spec, call_params)
        if res.dry_run:
            self.store.log_trace(self._apply_transition(task, spec, res, auto=False))
            preview_flags = {
                "effect_delivered": False,
                "goal_verified": False,
                "dry_run": True,
                "error_code": res.error_code,
                "summary": res.summary,
            }
            inspected = self._inspect_specs(task)
            view = self._view(task, extra={**self._flags_extra(preview_flags), **resolved}, _inspected=inspected)
            self.store.log_trace({
                "op": "resp",
                "task_id": task_id,
                "state": task.state,
                "dry_run": True,
                "bytes": utf8_bytes(view),
                **self._next_trace_meta(task, specs=inspected[0]),
            })
            return view

        # Commit explicit action transition BEFORE entering any follow-up auto_advance probe!
        if not _is_valid_state_name(res.new_state):
            explicit_ed = False
            explicit_err = "INVALID_STATE"
            explicit_summary = "invalid transition target state"
            preserve_pending_ed = False
        elif _is_contradictory_result(res):
            explicit_ed = False
            explicit_err = "CONTRADICTORY_RESULT"
            explicit_summary = "contradictory transition result"
            preserve_pending_ed = False
        elif res.outcome_unknown:
            explicit_ed = bool(res.effect_delivered)
            explicit_err = res.error_code or "PENDING_OUTCOME_UNKNOWN"
            explicit_summary = res.summary
            preserve_pending_ed = True
        else:
            explicit_ed = bool(res.effect_delivered)
            explicit_err = res.error_code
            explicit_summary = res.summary
            preserve_pending_ed = False
        act_trace = self._apply_transition(task, spec, res, auto=False)
        self.store.save(task)
        self.store.log_trace(act_trace)

        # stop auto-advance if explicit request errored or failed;
        # and ALWAYS keep explicit request's `ed` and `err` intact in the response!
        auto_steps: List[str] = []
        stop_reason: Optional[str] = None
        if self.auto_advance and not task.terminal and not explicit_err and explicit_ed:
            auto_steps, _, stop_reason = self._run_auto_chain(task)

        resp_flags = {
            "effect_delivered": explicit_ed,
            "goal_verified": bool(task.goal_verified),
            "dry_run": False,
            "error_code": explicit_err,
            "summary": explicit_summary,
        }
        extra = {**self._flags_extra(resp_flags), **resolved}
        extra.update(self._auto_stop_extra(stop_reason, has_err=bool(explicit_err), has_dry=False))
        inspected = self._inspect_specs(task)
        view = self._view(
            task,
            extra=extra,
            auto_steps=auto_steps,
            preserve_pending_ed=preserve_pending_ed,
            _inspected=inspected,
        )

        ev = {
            "op": "resp",
            "task_id": task_id,
            "state": task.state,
            "auto_steps": len(auto_steps),
            "bytes": utf8_bytes(view),
            **self._next_trace_meta(task, specs=inspected[0]),
        }
        if stop_reason:
            ev["auto_stop_reason"] = stop_reason
        self.store.log_trace(ev)
        return view

    def verify(self, task_id: str) -> Dict[str, Any]:
        task = self.store.load(task_id)
        if task.closed:
            return self._reject_request(task, "verify")
        if task.last_dry_run:
            view = self._view(task, extra={
                **self._err_extra("DRY_RUN_NOT_EXECUTED", "last action was a preview"),
                "dry" if self.compact_output else "dry_run": True,
                **self._delivery_flags(task, rejected=True),
            })
            self.store.log_trace({"op": "verify", "task_id": task_id, "state": task.state,
                                  "error_code": "DRY_RUN_NOT_EXECUTED", "bytes": utf8_bytes(view)})
            return view
        try:
            raw_res = self.verifier(copy.deepcopy(task))
        except Exception as exc:
            # No fresh evidence. Invalidate a previous success, leave pending writes locked.
            raw_res = (False, "verification probe failed", {}, f"VERIFY_{type(exc).__name__.upper()}")
        err_code: Optional[str] = None
        if isinstance(raw_res, dict):
            ok = raw_res.get("ok")
            msg = str(raw_res.get("msg", ""))
            facts = raw_res.get("facts", {})
            err_code = raw_res.get("error_code")
        elif isinstance(raw_res, (tuple, list)) and len(raw_res) == 4:
            ok, msg, facts, err_code = raw_res
        elif isinstance(raw_res, (tuple, list)) and len(raw_res) == 3:
            ok, msg, facts = raw_res
        else:
            ok, msg, facts = None, "", {}
        if (not isinstance(ok, bool) or not isinstance(msg, str) or not isinstance(facts, dict)
                or (err_code is not None and not isinstance(err_code, str)) or (ok and err_code)):
            ok, msg, facts, err_code = False, "invalid verification result", {}, "INVALID_VERIFIER_RESULT"
        if task.evidence_ttl is not None and (ok or facts):
            stamp = raw_res.get("stamp") if isinstance(raw_res, dict) else None
            if not task.accepts_stamp(stamp):
                ok, msg, facts, err_code = False, "fresh verification evidence required", {}, "STATUS_MISSING"
        if facts:
            task.facts.update(facts)
        # extract UPPER_SNAKE error code prefix (e.g. "ROOT_MISMATCH: ...") if verifier omitted one.
        if not ok and not err_code and isinstance(msg, str):
            m = re.match(r"^([A-Z][A-Z0-9_]{2,})\s*:", msg.strip())
            if m:
                err_code = m.group(1)
        # Persist goal_verified and clear `done` on re-verification failure
        # without re-opening write actions (`reverify_failed=True`).
        # Terminal failed tasks cannot be resurrected when no pending write awaits reconciliation.
        if task.failed and task.pending_action is None and ok:
            ok = False
            msg = "terminal failed task cannot be marked verified"
            err_code = "TASK_ALREADY_TERMINAL"
        was_verified = task.done or task.goal_verified is True or task.reverify_failed
        task.goal_verified = bool(ok)
        if ok:
            task.done = True
            task.failed = False
            task.reverify_failed = False
            task.accepted_action = None
            task.verify_required = False
            if task.pending_action is not None:
                # The end state is proven, but there was no acknowledgement for this write.
                task.last_effect_delivered = False
            task.pending_action = None
            task.last_error_code = None
            task.verified_at_step = task.attempts
        elif was_verified:
            task.done = False
            task.reverify_failed = True
            task.last_error_code = err_code or "REVERIFY_FAILED"
        elif err_code:
            task.last_error_code = err_code
        self.store.save(task)
        extra: Dict[str, Any] = {"gv": bool(ok), "msg": msg} if self.compact_output else {"verified": bool(ok), "msg": msg}
        if task.last_effect_delivered is not None:
            extra["ed" if self.compact_output else "effect_delivered"] = bool(task.last_effect_delivered)
        if not ok and (err_code or task.last_error_code):
            extra["err" if self.compact_output else "error_code"] = err_code or task.last_error_code
        view = self._view(task, extra=extra)
        v_ev: Dict[str, Any] = {
            "op": "verify",
            "task_id": task_id,
            "state": task.state,
            "goal_verified": bool(ok),
            "bytes": utf8_bytes(view),
        }
        if not ok and (err_code or task.last_error_code):
            v_ev["error_code"] = err_code or task.last_error_code
        self.store.log_trace(v_ev)
        return view

    def reconcile_pending(
        self,
        task_id: str,
        intent_id: str,
        *,
        not_accepted: bool = False,
        evidence: str = "",
    ) -> Dict[str, Any]:
        """Clear a pending write lock only with matching intent ID and explicit not-accepted evidence."""
        if not isinstance(not_accepted, bool):
            raise TypeError("not_accepted must be a boolean")
        return self._resolve_pending(task_id, intent_id, False, evidence if not_accepted else "")

    def resolve_pending(self, task_id: str, intent_id: str, *, delivered: bool,
                        evidence: str, next_state: Optional[str] = None) -> Dict[str, Any]:
        """Confirm delivery alone, or settle a proven step into a distinct adapter state."""
        if not isinstance(delivered, bool):
            raise TypeError("delivered must be a boolean")
        return self._resolve_pending(task_id, intent_id, delivered, evidence, next_state)

    def _resolve_pending(self, task_id: str, intent_id: str, delivered: bool,
                         evidence: str, next_state: Optional[str] = None) -> Dict[str, Any]:
        task = self.store.load(task_id)
        settling = next_state is not None
        if task.closed or (settling and task.terminal):
            return self._reject_request(task, "reconcile_pending")
        pending = task.pending_action
        if settling and task.can_close:
            # A receipt may arrive before the evidence needed to choose a successor.
            pending = task.accepted_action
        if pending is None:
            extra = self._err_extra("NO_PENDING_ACTION", "no pending write to reconcile")
            extra.update(self._delivery_flags(task, rejected=True))
            view = self._view(task, extra=extra)
            self.store.log_trace({
                "op": "reject",
                "task_id": task_id,
                "state": task.state,
                "action": "reconcile_pending",
                "error_code": "NO_PENDING_ACTION",
                "bytes": utf8_bytes(view),
            })
            return view
        if not isinstance(intent_id, str) or not intent_id.strip() or pending.get("id") != intent_id:
            view = self._view(task, extra=self._err_extra(
                "PENDING_INTENT_MISMATCH",
                "intent_id does not match pending write",
            ))
            self.store.log_trace({
                "op": "reject",
                "task_id": task_id,
                "state": task.state,
                "action": "reconcile_pending",
                "error_code": "PENDING_INTENT_MISMATCH",
                "bytes": utf8_bytes(view),
            })
            return view
        if not isinstance(evidence, str) or not evidence.strip():
            view = self._view(task, extra=self._err_extra(
                "INSUFFICIENT_EVIDENCE",
                "authoritative downstream evidence is required",
            ))
            self.store.log_trace({
                "op": "reject",
                "task_id": task_id,
                "state": task.state,
                "action": "reconcile_pending",
                "error_code": "INSUFFICIENT_EVIDENCE",
                "bytes": utf8_bytes(view),
            })
            return view

        cleared_action = pending.get("action")
        previous = task
        outcome = "accepted_unverified" if delivered else "not_accepted"
        if settling:
            if (not delivered or not _is_valid_state_name(next_state) or next_state == task.state
                    or pending.get("from_state") != task.state or not _is_valid_action_id(cleared_action)):
                return self._reject_request(task, "resolve_pending", "INVALID_NEXT_STATE",
                                            "settlement needs a delivered step and a distinct successor")
            # Validate a disposable candidate before releasing the durable intent.
            task = copy.deepcopy(task)
            task.state = next_state
            task.settled_writes.append(cleared_action)
            outcome = "step_settled"
        task.pending_action = None
        task.accepted_action = {**pending, "outcome": outcome} if delivered and not settling else None
        task.last_effect_delivered = delivered
        task.goal_verified = False
        task.done = False
        task.last_error_code = None
        task.last_dry_run = False
        task.history.append({
            "step": task.attempts,
            "from": previous.state,
            "action": cleared_action,
            "to": task.state,
            "auto": False,
            "side_effect": pending.get("side_effect"),
            "dry_run": False,
            "effect_delivered": delivered,
            "goal_verified": False,
            "failed": False,
            "progressed": settling,
            "reconciled": outcome,
            "outcome": outcome,
            "intent_id": intent_id,
            "summary": evidence.strip(),
        })
        if self.history_limit is not None:
            del task.history[:-self.history_limit]
        inspected = self._inspect_specs(task) if settling else None
        if inspected is not None and (inspected[1] or not inspected[0]):
            return self._reject_request(previous, "resolve_pending", "INVALID_NEXT_STATE",
                                        "successor needs a legal action distinct from the settled write")
        self.store.save(task)
        view = self._view(task, extra={"outcome": outcome}, _inspected=inspected)
        self.store.log_trace({
            "op": "reconcile_pending",
            **({"from": previous.state, "to": task.state} if settling else {}),
            "task_id": task_id,
            "state": task.state,
            "action": cleared_action,
            "intent_id": intent_id,
            "outcome": outcome,
            "bytes": utf8_bytes(view),
        })
        return view

    def close(self, task_id: str, *, reason: str, evidence: str) -> Dict[str, Any]:
        """Explicitly stop tracking an accepted write without claiming success or permitting replay."""
        task = self.store.load(task_id)
        if task.terminal:
            return self._reject_request(task, "close")
        intent = task.accepted_action
        if intent is None or not task.can_close:
            return self._reject_request(task, "close", "NO_ACCEPTED_ACTION", "confirmed acceptance required")
        if not isinstance(reason, str) or not reason.strip():
            return self._reject_request(task, "close", "INVALID_CLOSE_REASON", "a reason is required")
        if not isinstance(evidence, str) or not evidence.strip():
            return self._reject_request(task, "close", "INSUFFICIENT_EVIDENCE", "an evidence reference is required")

        intent.update(outcome="closed_unverified", closed_reason=reason.strip())
        task.last_error_code = None
        task.history.append({
            "step": task.attempts, "from": task.state, "to": task.state,
            "action": "close", "auto": False, "intent_id": intent["id"],
            "outcome": intent["outcome"], "closed_reason": intent["closed_reason"],
            "effect_delivered": True, "goal_verified": False, "summary": evidence.strip(),
        })
        if self.history_limit is not None:
            del task.history[:-self.history_limit]
        self.store.save(task)
        view = self._view(task)
        self.store.log_trace({
            "op": "close", "task_id": task_id, "state": task.state,
            "intent_id": intent["id"], "outcome": intent["outcome"], "bytes": utf8_bytes(view),
        })
        return view

    def resume(self, task_id: str) -> Dict[str, Any]:
        """Resume an interrupted task from its persisted snapshot (no chat history needed)."""
        task = self.store.load(task_id)
        flags = self._persisted_flags(task)
        extra: Dict[str, Any] = {}
        if flags is not None:
            extra = self._flags_extra(flags, include_summary=False)
            if not self.compact_output and task.history:
                extra["last_step"] = task.history[-1]
        if task.pending_action is not None:
            extra.update(self._err_extra("PENDING_OUTCOME_UNKNOWN", f"pending '{task.pending_action.get('action')}'"))
        view = self._view(task, extra=extra)
        self.store.log_trace({
            "op": "resume",
            "task_id": task_id,
            "state": task.state,
            "bytes": utf8_bytes(view),
        })
        return view

    def discover(self, task_id: str, replace_obs: bool = False) -> Dict[str, Any]:
        """Run environment probe hooks to uncover state.

        Set `replace_obs=True` for transient/visual frame observations so stale fields
        from a previous window/frame are replaced wholesale in `task.obs` instead of
        merging into durable `task.facts`.
        """
        task = self.store.load(task_id)
        if task.closed:
            return self._reject_request(task, "discover")
        if self.discoverer is None:
            view = self._view(task, extra={"msg": "no discoverer registered"})
            self.store.log_trace({
                "op": "discover",
                "task_id": task_id,
                "state": task.state,
                "discovered_keys": [],
                "bytes": utf8_bytes(view),
            })
            return view
        try:
            found = self.discoverer(copy.deepcopy(task))
            if not isinstance(found, dict):
                raise TypeError("discoverer must return a dictionary")
        except Exception as exc:
            err_code = f"DISCOVER_{type(exc).__name__.upper()}"
            if replace_obs:
                task.obs = {}
                self.store.save(task)
            view = self._view(task, extra=self._err_extra(err_code, "discovery probe failed"))
            self.store.log_trace({
                "op": "discover",
                "task_id": task_id,
                "state": task.state,
                "error_code": err_code,
                "discovered_keys": [],
                "bytes": utf8_bytes(view),
            })
            return view
        if replace_obs:
            task.obs = dict(found)
        else:
            task.facts.update(found)
        self.store.save(task)
        view = self._view(task)
        projected = view.get("obs" if replace_obs else "facts", {})
        discovered_view = {key: projected[key] for key in found if key in projected}
        if discovered_view or not self.compact_output:
            view["discovered"] = discovered_view
        self.store.log_trace({
            "op": "discover",
            "task_id": task_id,
            "state": task.state,
            "replace_obs": replace_obs,
            "discovered_keys": sorted(discovered_view.keys()),
            "bytes": utf8_bytes(view),
        })
        return view

    def learn(self, min_error_count: int = 2, bytes_threshold: int = 260, *,
              recipes: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
        """Read-only proposals. Only trusted recipes may supply regression cases."""
        from .metrics import analyze_trace, usable_trace_event
        rows = self.store.read_trace()
        events = [row for row in rows if usable_trace_event(row)]
        report = analyze_trace(events, min_error_count, bytes_threshold)
        skipped = getattr(self.store, "last_skipped_trace_lines", 0) + len(rows) - len(events)
        report["skipped_trace_lines"] = skipped
        report["regression_candidates"] = []
        if recipes is not None:
            from .regression import select
            report["regression_candidates"], report["selection"] = select(events, recipes)
            if skipped:
                # select only sees decoded rows. Torn records also need review.
                report["selection"]["skipped"] += skipped
                report["selection"]["review_required"] = True
        return report
