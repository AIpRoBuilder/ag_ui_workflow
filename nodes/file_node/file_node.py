from __future__ import annotations

from abc import ABCMeta, abstractmethod
from typing import Any, cast

from pydaograph import CStatus, GNode

from ...params import ACTIVE_WORKFLOW_PARAM, WORKFLOW_PARAM_KEY, WorkflowParam
from ...tools import node_main_utility, node_subclass_implementation
from ...trace import trace_step
from ...workflow_types import StepMeta, StepRunOutput
from .._shared import (
    _apply_node_descriptor_attributes,
    _build_node_descriptor_meta,
    bootstrap_package_root,
)

ROOT_DIR = bootstrap_package_root(__file__)


class _FileNodeMeta(type(GNode), ABCMeta):
    def __call__(cls, *args: Any, **kwargs: Any) -> Any:
        # pybind11's native allocator bypasses the usual ABC instantiation check.
        if cls.__abstractmethods__:
            methods = ", ".join(sorted(cls.__abstractmethods__))
            raise TypeError(f"Can't instantiate abstract class {cls.__name__} with abstract methods {methods}")
        return super().__call__(*args, **kwargs)


class WorkflowFileNode(GNode, metaclass=_FileNodeMeta):
    """Abstract file-mapping input node; subclasses own waiting, decoding, and storage."""

    INPUT_REQUIRED = True
    STEP_ID = ""
    TITLE = ""
    PROMPT = ""
    DEPENDENCIES: list[str] = []
    REPEATABLE = False
    DESCRIPTOR_PROMPT_FILE = str(ROOT_DIR / "nodes" / "file_node" / "descriptor_prompt.md")

    def __init__(self) -> None:
        super().__init__()
        self.setName(self.STEP_ID)
        _apply_node_descriptor_attributes(self, self.DESCRIPTOR_PROMPT_FILE)

    def get_workflow_param(self) -> WorkflowParam:
        """Return this node's run data after its pipeline attaches the parameter."""
        param = self.getGParam(WORKFLOW_PARAM_KEY) if self.hasGParam(WORKFLOW_PARAM_KEY) else None
        if not isinstance(param, WorkflowParam):
            raise RuntimeError("Workflow param is not attached to the pipeline")
        return param

    def run(self) -> CStatus:
        param = self.get_workflow_param()
        if not param.can_run(self.STEP_ID, self.DEPENDENCIES, repeat=self.REPEATABLE):
            return CStatus()

        param.set_state(self.STEP_ID, "running")
        raw_files = param.inputs.get(self.STEP_ID)
        dependency_results = {dep: param.outputs[dep] for dep in self.DEPENDENCIES}
        token = ACTIVE_WORKFLOW_PARAM.set(param)
        try:
            with trace_step(
                param,
                step_id=self.STEP_ID,
                node_kind=self.meta_node_kind(),
                node_class=type(self).__name__,
                step_input=raw_files,
                dependencies=dependency_results,
            ) as traced:
                if not isinstance(raw_files, dict) or not raw_files:
                    message = (
                        f"step {self.STEP_ID} failed: file input must be a non-empty "
                        "dict[str, bytes | bytearray]"
                    )
                    traced.fail(message)
                    return param.fail(self.STEP_ID, message)

                files: dict[str, bytes] = {}
                for file_name, file_bytes in raw_files.items():
                    if not isinstance(file_name, str) or not file_name.strip():
                        message = f"step {self.STEP_ID} failed: file names must be non-empty strings"
                        traced.fail(message)
                        return param.fail(self.STEP_ID, message)
                    if not isinstance(file_bytes, (bytes, bytearray)):
                        message = (
                            f"step {self.STEP_ID} failed: file '{file_name}' content must be "
                            "bytes or bytearray"
                        )
                        traced.fail(message)
                        return param.fail(self.STEP_ID, message)
                    files[file_name] = file_bytes if type(file_bytes) is bytes else bytes(file_bytes)

                output = self.process_input(files, dependency_results, param.state)
                if not isinstance(output, StepRunOutput):
                    message = f"step {self.STEP_ID} failed: process_input must return StepRunOutput"
                    traced.fail(message)
                    return param.fail(self.STEP_ID, message)
                param.complete(self.STEP_ID, output, self.card_payload(output))
                traced.succeed(output)
                return CStatus()
        except Exception as exc:
            return param.fail(self.STEP_ID, f"step {self.STEP_ID} failed: {exc}")
        finally:
            ACTIVE_WORKFLOW_PARAM.reset(token)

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
    @abstractmethod
    def process_input(
        self,
        files: dict[str, bytes],
        dependency_results: dict[str, StepRunOutput],
        session_state: dict[str, Any],
    ) -> StepRunOutput:
        """Consume a mapping of file names to file bytes and return the subclass's card and derived data."""
        raise NotImplementedError()

    @classmethod
    def meta_node_kind(cls) -> str:
        return "WorkflowFileNode"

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