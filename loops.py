"""Loop policies bound to workflow step nodes and graph loop regions.

A policy is bound to a native element through :class:`LoopPolicyBinding`.  The
engine can replace the policy on that binding at runtime without finding or
rebuilding the pipeline elements.  ``WorkflowParam`` only stores the variables
produced by the run plus the per-run iteration counters.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from threading import RLock
from typing import TYPE_CHECKING, Any, Callable, Mapping

from pydaograph import CStatus, GRegionInterface

from .params import WORKFLOW_PARAM_KEY

if TYPE_CHECKING:
    from .params import WorkflowParam
    from .workflow_types import StepRunOutput


GRAPH_LOOP_TARGET = "$graph"


@dataclass(frozen=True, slots=True)
class LoopPolicy:
    """A stop condition for one loop target.

    ``stop_when`` is evaluated after a pass of the element.  Returning ``True``
    stops the loop.  ``max_iterations`` is a hard cap and always includes the
    first pass.
    """

    max_iterations: int
    stop_when: Callable[["LoopContext"], bool]
    enabled: bool = True
    name_map: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if isinstance(self.max_iterations, bool) or not isinstance(self.max_iterations, int):
            raise ValueError("LoopPolicy.max_iterations must be an integer")
        if self.max_iterations < 1:
            raise ValueError("LoopPolicy.max_iterations must be at least 1")
        if not callable(self.stop_when):
            raise ValueError("LoopPolicy.stop_when must be callable")

    def rebind(self, mapping: Mapping[str, str]) -> "LoopPolicy":
        """Return a copy whose logical step references use ``mapping``."""
        return replace(self, name_map={**self.name_map, **mapping})


@dataclass(slots=True)
class LoopContext:
    """Read-only view of the variables produced by the current pipeline run."""

    param: "WorkflowParam"
    target: str
    iteration: int
    policy: LoopPolicy

    @property
    def outputs(self) -> dict[str, "StepRunOutput"]:
        return self.param.outputs

    @property
    def state(self) -> dict[str, Any]:
        return self.param.state

    @property
    def cards(self) -> dict[str, dict[str, Any]]:
        return self.param.cards

    @property
    def states(self) -> dict[str, str]:
        return self.param.states

    @property
    def completed(self) -> list[str]:
        return self.param.completed

    @property
    def failure(self) -> CStatus | None:
        return self.param.failure

    def resolve(self, step_id: str) -> str:
        return self.policy.name_map.get(step_id, step_id)

    def output(self, step_id: str) -> "StepRunOutput | None":
        return self.param.outputs.get(self.resolve(step_id))


@dataclass(slots=True)
class LoopPolicyBinding:
    """Mutable policy holder shared by an element and the engine.

    ``generation`` changes when a policy is replaced with
    ``reset_progress=True``.  The next evaluation then resets the iteration
    counter stored in ``WorkflowParam``.
    """

    policy: LoopPolicy | None = None
    generation: int = 0
    _lock: RLock = field(default_factory=RLock)

    def snapshot(self) -> tuple[LoopPolicy | None, int]:
        with self._lock:
            return self.policy, self.generation

    def set(
        self,
        policy: LoopPolicy | None,
        *,
        reset_progress: bool = True,
    ) -> None:
        with self._lock:
            self.policy = policy
            if reset_progress:
                self.generation += 1


def evaluate_loop(
    param: "WorkflowParam",
    binding: LoopPolicyBinding,
    loop_key: str,
) -> bool:
    """Return the native ``isHold`` value for one loop target."""
    policy, generation = binding.snapshot()
    if policy is None or not policy.enabled:
        return False

    with param.condition:
        if param.failure is not None or param.finished:
            return False

        if param.loop_generations.get(loop_key) != generation:
            param.loop_generations[loop_key] = generation
            param.loop_iterations[loop_key] = 0

        iteration = param.loop_iterations.get(loop_key, 0) + 1
        param.loop_iterations[loop_key] = iteration

        if iteration >= policy.max_iterations:
            return False

        try:
            return not bool(
                policy.stop_when(
                    LoopContext(param, loop_key, iteration, policy)
                )
            )
        except Exception as exc:
            param.failure = CStatus(
                1001,
                f"loop {loop_key} stop_when failed: {exc}",
            )
            param.failed_step = loop_key
            param.condition.notify_all()
            return False


class WorkflowLoopRegion(GRegionInterface):
    """A native region whose ``isHold`` follows its bound loop policy."""

    def __init__(
        self,
        elements,
        *,
        loop_key: str,
        loop_binding: LoopPolicyBinding,
    ) -> None:
        if not isinstance(loop_key, str) or not loop_key.strip():
            raise ValueError("loop_key must be a non-empty string")
        super().__init__(elements)
        self._loop_key = loop_key
        self._loop_binding = loop_binding

    @property
    def loop_key(self) -> str:
        return self._loop_key

    def bind_loop_policy(
        self,
        binding: LoopPolicyBinding,
        *,
        loop_key: str | None = None,
    ) -> None:
        self._loop_binding = binding
        if loop_key is not None:
            self._loop_key = loop_key

    # The bundled GRegionInterface trampoline falls back to itself for these
    # hooks, which recurses. Provide explicit Python implementations so the
    # native run/init/destroy path stays safe.
    def prepareRun(self) -> CStatus:
        return CStatus()

    def checkRunResult(self) -> CStatus:
        return CStatus()

    def isMatch(self) -> bool:
        return False

    def clone(self):
        raise RuntimeError("WorkflowLoopRegion cannot be cloned; build a fresh region")

    def isHold(self) -> bool:
        if not self.hasGParam(WORKFLOW_PARAM_KEY):
            return False
        param = self.getGParam(WORKFLOW_PARAM_KEY)
        if param is None:
            return False
        return evaluate_loop(param, self._loop_binding, self._loop_key)


__all__ = [
    "GRAPH_LOOP_TARGET",
    "LoopContext",
    "LoopPolicy",
    "LoopPolicyBinding",
    "WorkflowLoopRegion",
    "evaluate_loop",
]
