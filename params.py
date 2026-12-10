from __future__ import annotations

from collections.abc import Mapping
from contextvars import ContextVar
from threading import Condition
from typing import Any, Iterable

from pydaograph import CStatus, GParam

from .actions import action_id_for, evaluate_submission
from .workflow_types import StepRunInput, StepRunOutput


WORKFLOW_PARAM_KEY = "workflow.request"
ACTIVE_WORKFLOW_PARAM: ContextVar["WorkflowParam | None"] = ContextVar(
    "active_workflow_param", default=None
)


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
        self.failed_step = ""
        self.failure: CStatus | None = None
        self.finished = False
        self.run_status = CStatus()
        self.loop_iterations: dict[str, int] = {}
        self.loop_generations: dict[str, int] = {}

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
        overwrites its output.
        """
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
