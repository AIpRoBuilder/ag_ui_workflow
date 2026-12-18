from __future__ import annotations

from typing import Any, cast

from pydaograph import CStatus, GNode

from ...loops import LoopPolicyBinding, evaluate_loop
from ...params import ACTIVE_WORKFLOW_PARAM, WORKFLOW_PARAM_KEY, WorkflowParam
from ...tools import node_main_utility, node_subclass_implementation
from ...trace import trace_step
from ...workflow_types import StepMeta, StepRunOutput
from .._shared import (
    _apply_node_descriptor_attributes,
    _build_node_descriptor_meta,
    _normalize_step_input,
    bootstrap_package_root,
)
ROOT_DIR = bootstrap_package_root(__file__)


class WorkflowStepNode(GNode):
    STEP_ID = ""
    TITLE = ""
    PROMPT = ""
    DEPENDENCIES: list[str] = []
    INPUT_REQUIRED = True
    # Loop the native graph only when this step may run more than once with the
    # same step id, overwriting its previous output.
    REPEATABLE = False
    DESCRIPTOR_PROMPT_FILE = str(ROOT_DIR / "nodes" / "step_node" / "descriptor_prompt.md")

    def __init__(self) -> None:
        super().__init__()
        self.setName(self.STEP_ID)
        self._loop_binding: LoopPolicyBinding | None = None
        self._loop_key = self.STEP_ID
        _apply_node_descriptor_attributes(self, self.DESCRIPTOR_PROMPT_FILE)

    def get_workflow_param(self) -> WorkflowParam:
        """Return this node's run data after its pipeline attaches the parameter."""
        param = self.getGParam(WORKFLOW_PARAM_KEY) if self.hasGParam(WORKFLOW_PARAM_KEY) else None
        if not isinstance(param, WorkflowParam):
            raise RuntimeError("Workflow param is not attached to the pipeline")
        return param

    def bind_loop_policy(
        self,
        binding: LoopPolicyBinding,
        *,
        loop_key: str | None = None,
    ) -> None:
        """Bind an engine-managed loop policy to this step instance."""
        self._loop_binding = binding
        self._loop_key = loop_key or self.STEP_ID

    def isHold(self) -> bool:
        binding = self._loop_binding
        if binding is None or not self.REPEATABLE:
            return False

        param = self.get_workflow_param()
        with param.condition:
            if not param.can_run(self.STEP_ID, self.DEPENDENCIES, repeat=True):
                return False
        return evaluate_loop(param, binding, self._loop_key)

    def run(self) -> CStatus:
        param = self.get_workflow_param()
        if not param.can_run(self.STEP_ID, self.DEPENDENCIES, repeat=self.REPEATABLE):
            return CStatus()

        self._set_state("running")
        raw_input = _normalize_step_input(param.inputs.get(self.STEP_ID, ""))

        dependency_results = {
            dep: param.outputs[dep]
            for dep in self.DEPENDENCIES
            if dep in param.outputs
        }
        token = ACTIVE_WORKFLOW_PARAM.set(param)
        try:
            with trace_step(
                param,
                step_id=self.STEP_ID,
                node_kind=self.meta_node_kind(),
                node_class=type(self).__name__,
                step_input=raw_input,
                dependencies=dependency_results,
            ) as traced:
                output = self.process_input(
                    raw_input,
                    dependency_results,
                    param.state,
                )
                if not isinstance(output, StepRunOutput):
                    message = f"step {self.STEP_ID} failed: process_input must return StepRunOutput"
                    traced.fail(message)
                    return param.fail(self.STEP_ID, message)
                param.complete(self.STEP_ID, output, self.card_payload(output))
                traced.succeed(output)
                return CStatus()
        except Exception as exc:  # pragma: no cover
            return param.fail(self.STEP_ID, f"step {self.STEP_ID} failed: {exc}")
        finally:
            ACTIVE_WORKFLOW_PARAM.reset(token)

    def _set_state(self, state: str) -> None:
        self.get_workflow_param().set_state(self.STEP_ID, state)

    def card_payload(self, output: StepRunOutput) -> dict[str, Any]:
        return output.card

    def get_derived_keys(self) -> list[str]:
        try:
            output = self.get_workflow_param().outputs.get(self.STEP_ID)
        except RuntimeError:
            return []
        if output is None or not isinstance(output.derived, dict):
            return []
        return list(output.derived)

    @node_main_utility
    @node_subclass_implementation
    def process_input(
        self,
        user_input: str,
        dependency_results: dict[str, StepRunOutput],
        session_state: dict[str, Any],
    ) -> StepRunOutput:
        raise NotImplementedError()

    @classmethod
    def meta_node_kind(cls) -> str:
        return "WorkflowStepNode"

    @classmethod
    def step_meta(cls) -> StepMeta:
        meta = cast(
            StepMeta,
            {
                "id": cls.STEP_ID,
                "title": cls.TITLE,
                "prompt": cls.PROMPT,
                "dependencies": list(cls.DEPENDENCIES),
                "inputRequired": cls.INPUT_REQUIRED,
                "metaNodeKind": cls.meta_node_kind(),
                "repeatable": cls.REPEATABLE,
                **_build_node_descriptor_meta(cls, cls.DESCRIPTOR_PROMPT_FILE),
            },
        )
        action = getattr(cls, "ACTION", None)
        if action:
            meta["action"] = action
        return meta