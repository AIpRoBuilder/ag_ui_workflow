"""Tests for engine-managed loop policies on steps and graph regions."""
import importlib.util
import json
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
# Exercise the checkout under its real package name so descriptor resources
# resolve through ag_ui_workflow.nodes.
for _name in [
    name
    for name in sys.modules
    if name == "ag_ui_workflow" or name.startswith("ag_ui_workflow.")
]:
    del sys.modules[_name]
_spec = importlib.util.spec_from_file_location(
    "ag_ui_workflow",
    ROOT / "__init__.py",
    submodule_search_locations=[str(ROOT)],
)
package = importlib.util.module_from_spec(_spec)
sys.modules["ag_ui_workflow"] = package
_spec.loader.exec_module(package)

from ag_ui_workflow import (  # noqa: E402
    GraphSpec,
    LoopPolicy,
    StepRunOutput,
    WorkflowEngine,
    WorkflowStepNode,
)


class CountStep(WorkflowStepNode):
    STEP_ID = "count"
    REPEATABLE = True
    INPUT_REQUIRED = False

    def process_input(self, user_input, dependency_results, session_state):
        count = session_state.get("count", 0) + 1
        session_state["count"] = count
        session_state["count_done"] = count >= 3
        return StepRunOutput(card={"summary": f"pass {count}"}, derived={"count": count})


class FirstStep(WorkflowStepNode):
    STEP_ID = "first"
    REPEATABLE = True
    INPUT_REQUIRED = False

    def process_input(self, user_input, dependency_results, session_state):
        return StepRunOutput(card={"summary": "first"})


class LastStep(WorkflowStepNode):
    STEP_ID = "last"
    REPEATABLE = True
    INPUT_REQUIRED = False
    DEPENDENCIES = ["first"]

    def process_input(self, user_input, dependency_results, session_state):
        count = session_state.get("passes", 0) + 1
        session_state["passes"] = count
        session_state["passes_done"] = count >= 2
        return StepRunOutput(card={"summary": f"pass {count}"}, derived={"count": count})


def count_spec(*, max_iterations: int, stop_on_done: bool = True) -> GraphSpec:
    def stop(ctx) -> bool:
        return bool(ctx.state.get("count_done", False)) if stop_on_done else False

    return GraphSpec(
        nodes=[{"name": "count"}],
        classes={"count": CountStep},
        steps_meta=[{"id": "count", "dependencies": []}],
        loop_policies={
            "count": LoopPolicy(max_iterations=max_iterations, stop_when=stop),
        },
    )


class LoopPolicyTest(unittest.TestCase):
    def test_step_policy_stops_on_condition(self):
        engine = WorkflowEngine.from_graph_spec(
            count_spec(max_iterations=10),
            graph_config_id="step-loop",
        )
        self.addCleanup(engine.close)

        result = engine.run("first-run")

        self.assertEqual(result.status, "completed")
        self.assertEqual(result.outputs["count"].derived["count"], 3)
        self.assertEqual(result.loop_iterations["count"], 3)
        self.assertEqual(result.new_steps, ["count", "count", "count"])

    def test_loop_progress_resets_between_requests(self):
        engine = WorkflowEngine.from_graph_spec(
            count_spec(max_iterations=10),
            graph_config_id="step-reset",
        )
        self.addCleanup(engine.close)

        first = engine.run("first-run")
        second = engine.run("second-run")

        self.assertEqual(first.outputs["count"].derived["count"], 3)
        self.assertEqual(second.outputs["count"].derived["count"], 3)
        self.assertEqual(second.loop_iterations["count"], 3)

    def test_step_policy_max_iterations_is_a_hard_cap(self):
        engine = WorkflowEngine.from_graph_spec(
            count_spec(max_iterations=2, stop_on_done=False),
            graph_config_id="step-cap",
        )
        self.addCleanup(engine.close)

        result = engine.run("cap-run")

        self.assertEqual(result.status, "completed")
        self.assertEqual(result.outputs["count"].derived["count"], 2)
        self.assertEqual(result.loop_iterations["count"], 2)

    def test_engine_can_redefine_a_step_policy(self):
        engine = WorkflowEngine.from_graph_spec(
            count_spec(max_iterations=1, stop_on_done=False),
            graph_config_id="step-redefine",
        )
        self.addCleanup(engine.close)

        self.assertEqual(engine.loop_policy("count").max_iterations, 1)
        engine.set_loop_policy(
            "count",
            LoopPolicy(
                max_iterations=10,
                stop_when=lambda ctx: bool(ctx.state.get("count_done", False)),
            ),
        )

        result = engine.run("redefine-run")

        self.assertEqual(result.outputs["count"].derived["count"], 3)
        self.assertEqual(result.loop_iterations["count"], 3)

    def test_engine_can_disable_a_loop_policy(self):
        engine = WorkflowEngine.from_graph_spec(
            count_spec(max_iterations=10, stop_on_done=False),
            graph_config_id="step-disable",
        )
        self.addCleanup(engine.close)

        engine.set_loop_policy("count", None)
        result = engine.run("disabled-run")

        self.assertEqual(result.outputs["count"].derived["count"], 1)
        self.assertEqual(result.loop_iterations, {})

    def test_graph_policy_loops_the_whole_graph(self):
        graph = GraphSpec.from_json(
            json.dumps({
                "nodes": [
                    {"name": "first"},
                    {"name": "last", "depends": ["first"]},
                ],
            }),
            {"first": FirstStep, "last": LastStep},
            loop_key="graph-loop",
            loop_policies={
                "graph-loop": LoopPolicy(
                    max_iterations=5,
                    stop_when=lambda ctx: bool(ctx.state.get("passes_done", False)),
                ),
            },
        )
        engine = WorkflowEngine.from_graph_spec(graph, graph_config_id="graph-loop")
        self.addCleanup(engine.close)

        result = engine.run("graph-run")

        self.assertEqual(result.status, "completed")
        self.assertEqual(result.outputs["last"].derived["count"], 2)
        self.assertEqual(result.loop_iterations["graph-loop"], 2)
        self.assertEqual(result.new_steps, ["first", "last", "first", "last"])

    def test_policy_validation_rejects_mixed_native_and_managed_loops(self):
        with self.assertRaisesRegex(ValueError, "not both"):
            GraphSpec(
                nodes=[{"name": "count"}],
                classes={"count": CountStep},
                loop=2,
                loop_key="graph-loop",
                loop_policies={
                    "graph-loop": LoopPolicy(2, lambda ctx: False),
                },
            )

        with self.assertRaisesRegex(ValueError, "native loop"):
            GraphSpec(
                nodes=[{"name": "count", "loop": 2}],
                classes={"count": CountStep},
                loop_policies={"count": LoopPolicy(2, lambda ctx: False)},
            )


class LoopPolicyMergeTest(unittest.TestCase):
    def test_engine_merge_carries_current_step_policies(self):
        left = GraphSpec.from_json(
            json.dumps({"nodes": [{"name": "first"}]}),
            {"first": FirstStep},
            loop_policies={
                "first": LoopPolicy(
                    max_iterations=5,
                    stop_when=lambda ctx: bool(ctx.state.get("first_done", False)),
                ),
            },
        )
        right = GraphSpec.from_json(
            json.dumps({"nodes": [{"name": "last"}]}),
            {"last": LastStep},
            loop_policies={
                "last": LoopPolicy(
                    max_iterations=1,
                    stop_when=lambda ctx: False,
                ),
            },
        )
        left_engine = WorkflowEngine.from_graph_spec(left, graph_config_id="left")
        right_engine = WorkflowEngine.from_graph_spec(right, graph_config_id="right")
        try:
            # Runtime update must be carried into the merged engine.
            left_engine.set_loop_policy(
                "first",
                LoopPolicy(3, lambda ctx: bool(ctx.state.get("first_done", False))),
            )
            merged = WorkflowEngine.merge(
                left_engine,
                right_engine,
                bridges={"last": ["first"]},
            )
            try:
                self.assertEqual(merged.loop_policy("first").max_iterations, 3)
                self.assertEqual(merged.loop_policy("last").max_iterations, 1)
                self.assertEqual(left_engine.loop_policy("first").max_iterations, 3)
            finally:
                merged.close()
        finally:
            left_engine.close()
            right_engine.close()

    def test_engine_merge_carries_graph_loop_policies(self):
        left = GraphSpec.from_json(
            json.dumps({"nodes": [{"name": "first"}]}),
            {"first": FirstStep},
            loop_key="left-loop",
            loop_policies={
                "left-loop": LoopPolicy(
                    max_iterations=2,
                    stop_when=lambda ctx: bool(ctx.state.get("first_done", False)),
                ),
            },
        )
        right = GraphSpec.from_json(
            json.dumps({"nodes": [{"name": "last"}]}),
            {"last": LastStep},
        )
        left_engine = WorkflowEngine.from_graph_spec(left, graph_config_id="left")
        right_engine = WorkflowEngine.from_graph_spec(right, graph_config_id="right")
        try:
            left_engine.set_loop_policy(
                "left-loop",
                LoopPolicy(4, lambda ctx: bool(ctx.state.get("first_done", False))),
            )
            merged = WorkflowEngine.merge(
                left_engine,
                right_engine,
                bridges={"last": ["first"]},
            )
            try:
                self.assertEqual(
                    merged.loop_policy("__left_pipeline__").max_iterations,
                    4,
                )
            finally:
                merged.close()
        finally:
            left_engine.close()
            right_engine.close()


if __name__ == "__main__":
    unittest.main()
