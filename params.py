from __future__ import annotations

from collections.abc import Mapping
from contextvars import ContextVar
from threading import Condition
from typing import Any, Iterable

from pydaograph import CStatus, GParam

from .actions import action_id_for, evaluate_submission
from .trace import TraceContext, TrackedSessionState, emit_seeded_trace
from .workflow_types import StepRunInput, StepRunOutput


WORKFLOW_PARAM_KEY = "workflow.request"
SeededOutput = StepRunOutput | Mapping[str, Any]
SeededOutputs = Mapping[str, SeededOutput]
ACTIVE_WORKFLOW_PARAM: ContextVar["WorkflowParam | None"] = ContextVar(
    "active_workflow_param", default=None
)


def _coerce_seeded_output(step_id: str, value: Any) -> StepRunOutput:
    if isinstance(value, StepRunOutput):
        return value
    if isinstance(value, Mapping):
        if "card" not in value and "derived" not in value:
            raise TypeError(
                f"seeded output for step {step_id!r} must be a StepRunOutput or a mapping "
                "with 'card' and/or 'derived'"
            )
        card = value.get("card")
        derived = value.get("derived")
    elif hasattr(value, "card") and hasattr(value, "derived"):
        card = value.card
        derived = value.derived
    else:
        raise TypeError(
            f"seeded output for step {step_id!r} must be a StepRunOutput or a mapping "
            "with 'card' and/or 'derived'"
        )
    card = {} if card is None else card
    derived = {} if derived is None else derived
    if not isinstance(card, Mapping) or not isinstance(derived, Mapping):
        raise TypeError(f"seeded output for step {step_id!r} must use dict card and derived")
    return StepRunOutput(card=dict(card), derived=dict(derived))


def _max_attempts(action: Mapping[str, Any]) -> int:
    policy = action.get("policy")
    if isinstance(policy, Mapping):
        try:
            return int(policy.get("max_attempts", 3))
        except (TypeError, ValueError):
            pass
    return 3


class WorkflowParam(GParam):
    """Per-pipeline data channel between the engine and the nodes of one run.

    One instance is registered on every pooled pipeline and cleared when the pipeline goes
    back to the pool. Nodes own their input callbacks; this object only stores inputs,
    outputs and synchronized run state.
    """

    def __init__(self) -> None:
        super().__init__()
        self.condition = Condition()
        self.clear()

    def clear(self) -> None:
        self.request_id = ""
        self.inputs: dict[str, StepRunInput] = {}
        self.outputs: dict[str, StepRunOutput] = {}
        self.actions: dict[str, dict[str, Any]] = {}
        self.cards: dict[str, dict[str, Any]] = {}
        self.states: dict[str, str] = {}
        self.state: dict[str, Any] = {}
        self.streamed_text_deltas: dict[str, list[str]] = {}
        self.events: list[tuple[str, str, Any]] = []
        self.completed: list[str] = []
        self.seeded: set[str] = set()
        self._seeded_traced: set[str] = set()
        self.trace: TraceContext | None = None
        self.failed_step = ""
        self.failure: CStatus | None = None
        self.finished = False
        self.run_status = CStatus()
        self.loop_iterations: dict[str, int] = {}
        self.loop_generations: dict[str, int] = {}

    def configure_trace(self, context: TraceContext | None) -> None:
        """Attach the per-run trace context, or clear it with ``None``.

        Tracing stays off unless a context is configured. When a context is
        attached, ``state`` is upgraded to :class:`TrackedSessionState` so the
        traced step can report top-level key reads, writes and deletes.
        """
        if context is not None:
            if not isinstance(context, TraceContext):
                raise TypeError("trace context must be a TraceContext or None")
            if not callable(getattr(context.sink, "record_step", None)):
                raise TypeError("trace sink must provide a record_step(event) method")
        with self.condition:
            self.trace = context
            if context is not None and not isinstance(self.state, TrackedSessionState):
                self.state = TrackedSessionState(self.state)
        if context is not None:
            self._emit_pending_seeded_trace()

    def is_seeded(self, step_id: str) -> bool:
        """True when ``step_id`` was pre-completed from ``seeded_outputs``."""
        return step_id in self.seeded

    def seed_outputs(self, seeded_outputs: SeededOutputs) -> None:
        """Mark steps as already complete so a replay runs only their downstream subgraph.

        Each value is a :class:`StepRunOutput` or a mapping with ``card`` and/or
        ``derived``. Seeded steps are visible in ``outputs``, ``cards`` and
        ``states`` and satisfy dependency checks, but are not appended to
        ``completed`` and are never executed by their node.
        """
        if not isinstance(seeded_outputs, Mapping):
            raise TypeError("seeded_outputs must be a mapping of step id to StepRunOutput")
        normalized: dict[str, StepRunOutput] = {}
        for step_id, value in seeded_outputs.items():
            if not isinstance(step_id, str) or not step_id.strip():
                raise ValueError("seeded step ids must be non-empty strings")
            normalized[step_id] = _coerce_seeded_output(step_id, value)
        with self.condition:
            for step_id, output in normalized.items():
                self.outputs[step_id] = output
                self.cards[step_id] = output.card
                self.states[step_id] = "completed"
                self.seeded.add(step_id)
            self.condition.notify_all()
        self._emit_pending_seeded_trace()

    def _emit_pending_seeded_trace(self) -> None:
        """Emit seeded trace events once a trace context is available."""
        if self.trace is None:
            return
        with self.condition:
            pending = [
                (step_id, output)
                for step_id, output in self.outputs.items()
                if step_id in self.seeded and step_id not in self._seeded_traced
            ]
            self._seeded_traced.update(step_id for step_id, _ in pending)
        for step_id, output in pending:
            emit_seeded_trace(self, step_id, output)

    def reset_loop_progress(self) -> None:
        """Clear loop progress at the start of a run; policies stay on elements."""
        with self.condition:
            self.loop_iterations.clear()
            self.loop_generations.clear()

    @property
    def awaiting(self) -> list[str]:
        """Pauses reported by user-defined wait functions, in step insertion order."""
        return [step_id for step_id, state in self.states.items() if state == "awaiting_input"]

    def can_run(
        self,
        step_id: str,
        dependencies: Iterable[str],
        *,
        repeat: bool = False,
    ) -> bool:
        """True when the step can run: dependencies are finished and, unless
        ``repeat``, this step has not already produced an output.

        Native graph loops re-enter a step without clearing ``outputs``.
        Repeatable steps pass ``repeat=True`` so each pass executes again and
        overwrites its output. A seeded step (``seed_outputs``) never runs, even
        when ``repeat=True``, so replay does not re-execute recorded ancestors.
        """
        if step_id in self.seeded:
            return False
        if not repeat and step_id in self.outputs:
            return False
        return all(dep in self.outputs for dep in dependencies)

    def set_state(self, step_id: str, state: str) -> None:
        """Report a step's state; wait functions use awaiting_input/running."""
        with self.condition:
            previous = self.states.get(step_id)
            self.states[step_id] = state
            if state == "running" and previous != "running":
                self.events.append(("started", step_id, None))
            elif state == "awaiting_input" and previous != "awaiting_input":
                self.events.append(("awaiting_input", step_id, None))
            self.condition.notify_all()

    def complete(
        self,
        step_id: str,
        output: StepRunOutput,
        card: dict[str, Any],
        state: str = "completed",
    ) -> None:
        with self.condition:
            self.outputs[step_id] = output
            self.cards[step_id] = card
            self.states[step_id] = state
            self.completed.append(step_id)
            self.events.append(("completed", step_id, (output, state)))
            self.condition.notify_all()

    def fail(self, step_id: str, message: str, code: int = 1001) -> CStatus:
        with self.condition:
            self.states[step_id] = "failed"
            self.failed_step = step_id
            self.failure = CStatus(code, message)
            self.events.append(("failed", step_id, (message, code)))
            self.condition.notify_all()
            return self.failure

    def provide_input(
        self,
        step_id: str,
        value: StepRunInput,
        *,
        action: Mapping[str, Any] | None = None,
    ) -> str:
        """Store input, or classify it when the step declares a host ``ACTION``.

        Without ``action`` the behavior is unchanged and ``"stored"`` is returned.
        With an ``action`` declaration the submission gets a disposition:

        ``stored``
            Terminal and valid; written to ``inputs`` and the step resumes.
        ``absorbed``
            Progress only (``queued``/``running``/``unknown``); nothing is written.
        ``rejected``
            Wrong/unknown ``action_id`` or an invalid terminal payload; findings are
            recorded and a fresh ``action_id`` is issued for the next attempt.
        ``replayed``
            Same ``action_id`` and payload as the accepted submission; nothing re-runs.
        ``exhausted``
            ``policy.max_attempts`` reached; the step fails.
        """
        with self.condition:
            if action is None:
                # A repeatable step that asked again after a completed pass must accept a
                # fresh answer even though its previous output is still in ``outputs``.
                if step_id in self.outputs and self.states.get(step_id) != "awaiting_input":
                    return "stored"
                self.inputs[step_id] = value
                if self.states.get(step_id) == "awaiting_input":
                    self.states[step_id] = "running"  # wait for the callback to accept or ask again
                self.condition.notify_all()
                return "stored"

            state = self.actions.setdefault(
                step_id,
                {
                    "attempt": 1,
                    "action_id": action_id_for(step_id, self.request_id, 1),
                    "status": "awaiting",
                    "findings": [],
                },
            )
            verdict = evaluate_submission(action, value, state)

            if verdict.kind == "absorbed":
                state["progress"] = verdict.progress
                state["resolution_required"] = verdict.resolution_required
                self.condition.notify_all()
                return "absorbed"
            if verdict.kind == "replayed":
                return "replayed"
            if verdict.kind == "rejected":
                state["findings"] = verdict.findings
                max_attempts = _max_attempts(action)
                if state["attempt"] >= max_attempts:
                    self.fail(step_id, "host action attempts exhausted", code=2001)
                    return "exhausted"
                retired = state.setdefault("retired_action_ids", [])
                retired.append(state["action_id"])
                state["attempt"] += 1
                state["action_id"] = action_id_for(step_id, self.request_id, state["attempt"])
                self.condition.notify_all()
                return "rejected"

            state["status"] = "accepted"
            state["digest"] = verdict.digest
            self.inputs[step_id] = verdict.value
            if self.states.get(step_id) == "awaiting_input":
                self.states[step_id] = "running"
            self.condition.notify_all()
            return "stored"

    def is_settled(self) -> bool:
        """True when the run ended or every step that can still move waits for input.

        Call with ``condition`` held.
        """
        return self.finished or self.failure is not None or bool(
            self.awaiting and not any(state in ("running", "evaluating") for state in self.states.values())
        )

    def finish(self, status: CStatus) -> None:
        with self.condition:
            self.run_status = status
            self.finished = True
            self.condition.notify_all()
