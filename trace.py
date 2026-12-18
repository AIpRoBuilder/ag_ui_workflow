"""Optional step trace hooks and session-state key tracking.

Tracing is opt-in: without a :class:`TraceContext` on ``WorkflowParam`` the
engine records nothing and behaves exactly as before. When a sink is attached,
each step execution emits one :class:`StepTraceEvent` with its normalized
input, dependency outputs, output, timing, error and ``session_state`` access.
The trace is an independent side channel; AG-UI events are unchanged.
"""

from __future__ import annotations

import hashlib
import json
import traceback
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from threading import Lock
from time import perf_counter
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from .workflow_types import TRACE_PROTOCOL_VERSION, StepRunOutput

if TYPE_CHECKING:
    from .params import WorkflowParam


@dataclass(slots=True)
class StateAccess:
    """Top-level ``session_state`` keys read, written or deleted by one step.

    ``before_keys`` and ``after_keys`` are the key sets observed around the
    step so a sink can also spot changes made through nested values.
    """

    reads: list[str] = field(default_factory=list)
    writes: list[str] = field(default_factory=list)
    deleted: list[str] = field(default_factory=list)
    before_keys: list[str] = field(default_factory=list)
    after_keys: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "reads": list(self.reads),
            "writes": list(self.writes),
            "deleted": list(self.deleted),
            "before_keys": list(self.before_keys),
            "after_keys": list(self.after_keys),
        }


@dataclass(slots=True)
class StepTraceEvent:
    """One observed step execution or seeded output.

    ``status`` is ``"completed"``, ``"failed"`` or ``"seeded"``. ``input``,
    ``dependencies`` and ``output`` hold the live values; call :meth:`to_dict`
    for a JSON-serializable payload where binary values become
    ``{"$bytes": {"sha256": ..., "size": ...}}`` references.
    """

    protocol_version: int = TRACE_PROTOCOL_VERSION
    status: str = "completed"
    workflow_id: str = ""
    request_id: str = ""
    trace_id: str = ""
    step_id: str = ""
    node_kind: str = ""
    node_class: str = ""
    attempt: int = 1
    loop_iteration: int = 0
    loop_iterations: dict[str, int] = field(default_factory=dict)
    started_at: str = ""
    finished_at: str = ""
    duration_ms: float = 0.0
    input: Any = None
    input_digest: str = ""
    dependencies: dict[str, StepRunOutput] = field(default_factory=dict)
    dependency_digests: dict[str, str] = field(default_factory=dict)
    output: StepRunOutput | None = None
    output_digest: str = ""
    error: dict[str, Any] | None = None
    state: StateAccess | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable payload with binary values by reference."""
        return {
            "protocol_version": self.protocol_version,
            "status": self.status,
            "workflow_id": self.workflow_id,
            "request_id": self.request_id,
            "trace_id": self.trace_id,
            "step_id": self.step_id,
            "node_kind": self.node_kind,
            "node_class": self.node_class,
            "attempt": self.attempt,
            "loop_iteration": self.loop_iteration,
            "loop_iterations": dict(self.loop_iterations),
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_ms": self.duration_ms,
            "input": trace_value(self.input),
            "input_digest": self.input_digest,
            "dependencies": {
                step_id: _output_payload(
                    output, self.dependency_digests.get(step_id) or output_digest(output)
                )
                for step_id, output in self.dependencies.items()
            },
            "output": (
                _output_payload(self.output, self.output_digest or output_digest(self.output))
                if self.output is not None
                else None
            ),
            "output_digest": self.output_digest,
            "error": dict(self.error) if self.error is not None else None,
            "state": self.state.to_dict() if self.state is not None else None,
        }


@runtime_checkable
class TraceSink(Protocol):
    """Consumer of step trace events.

    Sinks must be thread-safe: nodes on the same run can finish concurrently.
    Errors raised by a sink are ignored so tracing never fails a workflow run.
    """

    def record_step(self, event: StepTraceEvent) -> None: ...


@dataclass(slots=True)
class TraceContext:
    """Per-run trace configuration carried on ``WorkflowParam.trace``."""

    sink: TraceSink
    workflow_id: str = ""
    trace_id: str = ""
    lock: Lock = field(default_factory=Lock, repr=False, compare=False)

    def emit(self, event: StepTraceEvent) -> None:
        if not callable(getattr(self.sink, "record_step", None)):
            return
        with self.lock:
            try:
                self.sink.record_step(event)
            except Exception:
                pass


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _type_name(value: Any) -> str:
    cls = type(value)
    return f"{cls.__module__}.{cls.__qualname__}"


def _safe_repr(value: Any) -> str:
    try:
        return repr(value)[:2048]
    except Exception:
        return f"<{_type_name(value)}>"


def trace_value(value: Any, *, _depth: int = 0, _seen: frozenset[int] = frozenset()) -> Any:
    """Return a JSON-serializable view of ``value``; binaries become sha256 refs."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        return {"$bytes": {"sha256": hashlib.sha256(raw).hexdigest(), "size": len(raw)}}
    if isinstance(value, StepRunOutput):
        if _depth >= 32:
            return {"$type": _type_name(value), "repr": _safe_repr(value)}
        return {
            "card": trace_value(value.card, _depth=_depth + 1, _seen=_seen),
            "derived": trace_value(value.derived, _depth=_depth + 1, _seen=_seen),
        }
    if _depth >= 32:
        return {"$type": _type_name(value), "repr": _safe_repr(value)}
    if isinstance(value, (Mapping, list, tuple, set, frozenset)):
        marker = id(value)
        if marker in _seen:
            return {"$cycle": _type_name(value)}
        seen = _seen | {marker}
        if isinstance(value, Mapping):
            return {
                str(key): trace_value(item, _depth=_depth + 1, _seen=seen)
                for key, item in value.items()
            }
        if isinstance(value, (set, frozenset)):
            try:
                items: Any = sorted(value)
            except Exception:
                items = list(value)
        else:
            items = value
        return [trace_value(item, _depth=_depth + 1, _seen=seen) for item in items]
    return {"$type": _type_name(value), "repr": _safe_repr(value)}


def digest_value(value: Any) -> str:
    """Return sha256 over the canonical JSON encoding of :func:`trace_value`."""
    encoded = json.dumps(
        trace_value(value),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def output_digest(output: StepRunOutput) -> str:
    """Digest of a step output's ``card`` and ``derived`` payloads."""
    return digest_value({"card": output.card, "derived": output.derived})


def _output_payload(output: StepRunOutput, digest: str) -> dict[str, Any]:
    return {
        "card": trace_value(output.card),
        "derived": trace_value(output.derived),
        "digest": digest,
    }


class _StateTracker:
    __slots__ = ("reads", "writes", "deleted", "_seen")

    def __init__(self) -> None:
        self.reads: list[str] = []
        self.writes: list[str] = []
        self.deleted: list[str] = []
        self._seen: set[tuple[str, str]] = set()

    def _add(self, kind: str, bucket: list[str], key: Any) -> None:
        text = key if isinstance(key, str) else str(key)
        marker = (kind, text)
        if marker not in self._seen:
            self._seen.add(marker)
            bucket.append(text)

    def read(self, key: Any) -> None:
        self._add("read", self.reads, key)

    def write(self, key: Any) -> None:
        self._add("write", self.writes, key)

    def delete(self, key: Any) -> None:
        self._add("delete", self.deleted, key)


_ACTIVE_STATE_TRACKER: ContextVar[_StateTracker | None] = ContextVar(
    "ag_ui_workflow_state_tracker", default=None
)


def _tracker() -> _StateTracker | None:
    return _ACTIVE_STATE_TRACKER.get()


class TrackedSessionState(dict):
    """``dict`` subclass that records top-level key access for the active step.

    It behaves like a normal ``dict``; recording only happens while a traced
    step is executing in the current context. Reads, writes and deletes are
    tracked per top-level key.
    """

    def __getitem__(self, key: Any) -> Any:
        tracker = _tracker()
        if tracker is not None:
            tracker.read(key)
        return dict.__getitem__(self, key)

    def get(self, key: Any, default: Any = None) -> Any:
        tracker = _tracker()
        if tracker is not None:
            tracker.read(key)
        return dict.get(self, key, default)

    def __contains__(self, key: Any) -> bool:
        tracker = _tracker()
        if tracker is not None:
            tracker.read(key)
        return dict.__contains__(self, key)

    def __setitem__(self, key: Any, value: Any) -> None:
        tracker = _tracker()
        if tracker is not None:
            tracker.write(key)
        dict.__setitem__(self, key, value)

    def __delitem__(self, key: Any) -> None:
        tracker = _tracker()
        if tracker is not None:
            tracker.delete(key)
        dict.__delitem__(self, key)

    def setdefault(self, key: Any, default: Any = None) -> Any:
        tracker = _tracker()
        if tracker is not None:
            tracker.read(key)
        existed = dict.__contains__(self, key)
        value = dict.setdefault(self, key, default)
        if tracker is not None and not existed:
            tracker.write(key)
        return value

    def pop(self, key: Any, *default: Any) -> Any:
        tracker = _tracker()
        if tracker is not None:
            tracker.read(key)
        existed = dict.__contains__(self, key)
        value = dict.pop(self, key, *default)
        if tracker is not None and existed:
            tracker.delete(key)
        return value

    def popitem(self) -> tuple[Any, Any]:
        key, value = dict.popitem(self)
        tracker = _tracker()
        if tracker is not None:
            tracker.delete(key)
        return key, value

    def update(self, *args: Any, **kwargs: Any) -> None:
        incoming = dict(*args, **kwargs)
        tracker = _tracker()
        if tracker is not None:
            for key in incoming:
                tracker.write(key)
        dict.update(self, incoming)

    def clear(self) -> None:
        tracker = _tracker()
        if tracker is not None:
            for key in dict.keys(self):
                tracker.delete(key)
        dict.clear(self)

    def __iter__(self) -> Iterator[Any]:
        tracker = _tracker()
        if tracker is not None:
            for key in dict.keys(self):
                tracker.read(key)
        return dict.__iter__(self)

    def keys(self) -> Any:
        tracker = _tracker()
        if tracker is not None:
            for key in dict.keys(self):
                tracker.read(key)
        return dict.keys(self)

    def items(self) -> Any:
        tracker = _tracker()
        if tracker is not None:
            for key in dict.keys(self):
                tracker.read(key)
        return dict.items(self)

    def values(self) -> Any:
        tracker = _tracker()
        if tracker is not None:
            for key in dict.keys(self):
                tracker.read(key)
        return dict.values(self)

    def copy(self) -> dict[Any, Any]:
        tracker = _tracker()
        if tracker is not None:
            for key in dict.keys(self):
                tracker.read(key)
        return dict.copy(self)

    def __ior__(self, other: Any) -> "TrackedSessionState":
        self.update(other)
        return self


class _NullTraceHandle:
    __slots__ = ()

    def succeed(self, output: StepRunOutput) -> None:
        return None

    def fail(self, message: str) -> None:
        return None


_NULL_TRACE_HANDLE = _NullTraceHandle()


class _StepTraceHandle:
    __slots__ = (
        "_context",
        "_param",
        "step_id",
        "node_kind",
        "node_class",
        "_started_at",
        "_clock",
        "_input",
        "_input_digest",
        "_dependencies",
        "_dependency_digests",
        "_output",
        "_error",
        "_status",
        "tracker",
        "_before_keys",
        "_loop_iterations",
        "_loop_iteration",
        "_attempt",
        "_request_id",
        "_trace_id",
        "_emitted",
    )

    def __init__(
        self,
        context: TraceContext,
        param: "WorkflowParam",
        *,
        step_id: str,
        node_kind: str,
        node_class: str,
        step_input: Any,
        dependencies: Mapping[str, StepRunOutput],
    ) -> None:
        self._context = context
        self._param = param
        self.step_id = step_id
        self.node_kind = node_kind
        self.node_class = node_class
        self._started_at = _utc_now()
        self._clock = perf_counter()
        self._input = step_input
        self._input_digest = digest_value(step_input)
        self._dependencies = dict(dependencies)
        self._dependency_digests = {
            dep: output_digest(output) for dep, output in self._dependencies.items()
        }
        self._output: StepRunOutput | None = None
        self._error: dict[str, Any] | None = None
        self._status = "completed"
        self.tracker = _StateTracker()
        state = getattr(param, "state", {})
        self._before_keys = list(dict.keys(state)) if isinstance(state, dict) else []
        loop_iterations = getattr(param, "loop_iterations", {})
        self._loop_iterations = (
            dict(loop_iterations) if isinstance(loop_iterations, Mapping) else {}
        )
        self._loop_iteration = int(self._loop_iterations.get(step_id, 0)) + 1
        actions = getattr(param, "actions", {})
        action_state = actions.get(step_id) if isinstance(actions, Mapping) else None
        try:
            self._attempt = (
                int(action_state.get("attempt", 1)) if isinstance(action_state, Mapping) else 1
            )
        except (TypeError, ValueError):
            self._attempt = 1
        self._request_id = str(getattr(param, "request_id", ""))
        self._trace_id = context.trace_id or self._request_id
        self._emitted = False

    def succeed(self, output: StepRunOutput) -> None:
        self._output = output
        self._error = None
        self._status = "completed"

    def fail(self, message: str) -> None:
        self._output = None
        self._status = "failed"
        self._error = {"type": "StepFailure", "message": message, "traceback": ""}

    def set_exception(self, exc: BaseException) -> None:
        self._output = None
        self._status = "failed"
        self._error = {
            "type": type(exc).__name__,
            "message": f"step {self.step_id} failed: {exc}",
            "traceback": "".join(
                traceback.format_exception(type(exc), exc, exc.__traceback__)
            ),
        }

    def emit(self) -> None:
        if self._emitted:
            return
        self._emitted = True
        state = getattr(self._param, "state", {})
        after_keys = list(dict.keys(state)) if isinstance(state, dict) else []
        state_access = StateAccess(
            reads=list(self.tracker.reads),
            writes=list(self.tracker.writes),
            deleted=list(self.tracker.deleted),
            before_keys=self._before_keys,
            after_keys=after_keys,
        )
        status = self._status
        output = self._output
        error = self._error
        if status == "completed" and output is None:
            status = "failed"
            error = error or {
                "type": "StepFailure",
                "message": f"step {self.step_id} produced no output",
                "traceback": "",
            }
        event = StepTraceEvent(
            status=status,
            workflow_id=self._context.workflow_id,
            request_id=self._request_id,
            trace_id=self._trace_id,
            step_id=self.step_id,
            node_kind=self.node_kind,
            node_class=self.node_class,
            attempt=self._attempt,
            loop_iteration=self._loop_iteration,
            loop_iterations=self._loop_iterations,
            started_at=self._started_at,
            finished_at=_utc_now(),
            duration_ms=round((perf_counter() - self._clock) * 1000.0, 3),
            input=self._input,
            input_digest=self._input_digest,
            dependencies=self._dependencies,
            dependency_digests=self._dependency_digests,
            output=output,
            output_digest=output_digest(output) if output is not None else "",
            error=error,
            state=state_access,
        )
        self._context.emit(event)


@contextmanager
def trace_step(
    param: "WorkflowParam",
    *,
    step_id: str,
    node_kind: str,
    node_class: str,
    step_input: Any,
    dependencies: Mapping[str, StepRunOutput],
) -> Iterator[_StepTraceHandle | _NullTraceHandle]:
    """Observe one step invocation when ``param`` carries a trace context."""
    context = getattr(param, "trace", None)
    if not isinstance(context, TraceContext):
        yield _NULL_TRACE_HANDLE
        return
    try:
        handle = _StepTraceHandle(
            context,
            param,
            step_id=step_id,
            node_kind=node_kind,
            node_class=node_class,
            step_input=step_input,
            dependencies=dependencies,
        )
    except Exception:
        yield _NULL_TRACE_HANDLE
        return
    token = _ACTIVE_STATE_TRACKER.set(handle.tracker)
    try:
        yield handle
    except BaseException as exc:
        handle.set_exception(exc)
        raise
    finally:
        _ACTIVE_STATE_TRACKER.reset(token)
        try:
            handle.emit()
        except Exception:
            pass


def emit_seeded_trace(param: "WorkflowParam", step_id: str, output: StepRunOutput) -> None:
    """Emit a trace event for a step output seeded before the run started."""
    context = getattr(param, "trace", None)
    if not isinstance(context, TraceContext):
        return
    now = _utc_now()
    loop_iterations = getattr(param, "loop_iterations", {})
    request_id = str(getattr(param, "request_id", ""))
    event = StepTraceEvent(
        status="seeded",
        workflow_id=context.workflow_id,
        request_id=request_id,
        trace_id=context.trace_id or request_id,
        step_id=step_id,
        loop_iteration=0,
        loop_iterations=dict(loop_iterations) if isinstance(loop_iterations, Mapping) else {},
        started_at=now,
        finished_at=now,
        output=output,
        output_digest=output_digest(output),
    )
    context.emit(event)


__all__ = [
    "StateAccess",
    "StepTraceEvent",
    "TRACE_PROTOCOL_VERSION",
    "TraceContext",
    "TraceSink",
    "TrackedSessionState",
    "digest_value",
    "emit_seeded_trace",
    "output_digest",
    "trace_step",
    "trace_value",
]
