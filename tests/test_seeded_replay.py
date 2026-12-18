"""Run with: python3.10 -m unittest discover -s tests -p test_seeded_replay.py."""
import importlib.util
import json
import sys
import unittest
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

for _name in [
    name
    for name in sys.modules
    if name == "ag_ui_workflow" or name.startswith("ag_ui_workflow.")
]:
    del sys.modules[_name]
_spec = importlib.util.spec_from_file_location(
    "ag_ui_workflow", ROOT / "__init__.py", submodule_search_locations=[str(ROOT)]
)
_package = importlib.util.module_from_spec(_spec)
sys.modules["ag_ui_workflow"] = _package
_spec.loader.exec_module(_package)

from ag_ui_workflow import (  # noqa: E402
    GraphSpec,
    LoopPolicy,
    StepRunOutput,
    WorkflowEngine,
    WorkflowParam,
    WorkflowPipelinePool,
    WorkflowStepNode,
)


def parse_sse(payloads):
    return [json.loads(chunk.removeprefix("data: ")) for chunk in payloads]


class SourceNode(WorkflowStepNode):
    STEP_ID = "source"
    INPUT_REQUIRED = False
    calls = 0

    def process_input(self, user_input, dependency_results, session_state):
        type(self).calls += 1
        return StepRunOutput(card={"summary": "source"}, derived={"value": 7})


class MiddleNode(WorkflowStepNode):
    STEP_ID = "middle"
    DEPENDENCIES = ["source"]
    INPUT_REQUIRED = False
    calls = 0

    def process_input(self, user_input, dependency_results, session_state):
        type(self).calls += 1
        source_value = dependency_results["source"].derived["value"]
        return StepRunOutput(card={"summary": "middle"}, derived={"value": source_value + 1})


class FinalNode(WorkflowStepNode):
    STEP_ID = "final"
    DEPENDENCIES = ["middle"]
    INPUT_REQUIRED = False
    calls = 0
    seen_inputs = []

    def process_input(self, user_input, dependency_results, session_state):
        type(self).calls += 1
        type(self).seen_inputs.append(user_input)
        value = dependency_results["middle"].derived["value"]
        return StepRunOutput(card={"summary": "final"}, derived={"value": value * 2})


class RepeatNode(WorkflowStepNode):
    STEP_ID = "repeat"
    REPEATABLE = True
    INPUT_REQUIRED = False
    calls = 0

    def process_input(self, user_input, dependency_results, session_state):
        type(self).calls += 1
        count = session_state.get("count", 0) + 1
        session_state["count"] = count
        return StepRunOutput(derived={"count": count})


class AskNode(WorkflowStepNode):
    STEP_ID = "ask"
    INPUT_REQUIRED = False

    def __init__(self):
        super().__init__()
        self.setWaitFunc(self.wait_function)

    def wait_function(self):
        param = self.get_workflow_param()
        with param.condition:
            if not param.can_run(self.STEP_ID, self.DEPENDENCIES):
                return True
            value = param.inputs.get(self.STEP_ID)
            ready = isinstance(value, str) and bool(value.strip())
            param.set_state(self.STEP_ID, "running" if ready else "awaiting_input")
            return ready

    def process_input(self, user_input, dependency_results, session_state):
        return StepRunOutput(card={"summary": user_input}, derived={"name": user_input})


class RecordingSink:
    def __init__(self):
        self.events = []

    def record_step(self, event):
        self.events.append(event)


class SeedingPool(WorkflowPipelinePool):
    """Seeds recorded outputs from inside the lease, as an outer harness can."""

    def __init__(self, *args, seeds=None, **kwargs):
        self._seeds = seeds or {}
        super().__init__(*args, **kwargs)

    @contextmanager
    def lease(self):
        with super().lease() as (pipeline, param):
            param.seed_outputs(self._seeds)
            yield pipeline, param


def build_engine(nodes, *, graph_config_id="replay-demo", trace_sink=None, loop_policies=None):
    spec = GraphSpec(
        nodes=[
            {"name": node.STEP_ID, "depends": list(node.DEPENDENCIES)}
            for node in nodes
        ],
        classes={node.STEP_ID: node for node in nodes},
        steps_meta=[node.step_meta() for node in nodes],
        loop_policies=loop_policies or {},
    )
    engine = WorkflowEngine.from_graph_spec(spec, graph_config_id=graph_config_id)
    engine.trace_sink = trace_sink
    return engine


def reset_calls():
    SourceNode.calls = 0
    MiddleNode.calls = 0
    FinalNode.calls = 0
    RepeatNode.calls = 0
    FinalNode.seen_inputs.clear()


class SeededReplayTest(unittest.TestCase):
    def setUp(self):
        reset_calls()

    def test_seeded_output_skips_ancestor_and_feeds_downstream(self):
        engine = build_engine([SourceNode, MiddleNode, FinalNode])
        self.addCleanup(engine.close)

        recorded = StepRunOutput(card={"summary": "recorded"}, derived={"value": 7})
        result = engine.run("replay-1", seeded_outputs={"source": recorded})

        self.assertEqual(result.status, "completed")
        self.assertEqual(SourceNode.calls, 0)
        self.assertEqual(MiddleNode.calls, 1)
        self.assertEqual(FinalNode.calls, 1)
        self.assertIs(result.outputs["source"], recorded)
        self.assertEqual(result.outputs["middle"].derived["value"], 8)
        self.assertEqual(result.outputs["final"].derived["value"], 16)
        self.assertEqual(result.new_steps, ["middle", "final"])
        self.assertEqual(
            result.states,
            {"source": "completed", "middle": "completed", "final": "completed"},
        )

    def test_seeded_output_accepts_card_and_derived_mapping(self):
        engine = build_engine([SourceNode, MiddleNode, FinalNode])
        self.addCleanup(engine.close)

        result = engine.run(
            "replay-mapping",
            seeded_outputs={"source": {"card": {"summary": "seed"}, "derived": {"value": 99}}},
        )

        self.assertEqual(result.status, "completed")
        self.assertEqual(SourceNode.calls, 0)
        self.assertEqual(result.outputs["source"].card, {"summary": "seed"})
        self.assertEqual(result.outputs["middle"].derived["value"], 100)
        self.assertEqual(result.new_steps, ["middle", "final"])

        derived_only = engine.run(
            "replay-derived-only",
            seeded_outputs={"source": {"derived": {"value": 1}}},
        )
        self.assertEqual(derived_only.outputs["source"].card, {})
        self.assertEqual(derived_only.outputs["middle"].derived["value"], 2)

    def test_seeding_multiple_steps_leaves_only_the_tail(self):
        engine = build_engine([SourceNode, MiddleNode, FinalNode])
        self.addCleanup(engine.close)

        result = engine.run(
            "replay-tail",
            seeded_outputs={
                "source": StepRunOutput(derived={"value": 7}),
                "middle": {"derived": {"value": 8}},
            },
        )

        self.assertEqual(result.status, "completed")
        self.assertEqual((SourceNode.calls, MiddleNode.calls, FinalNode.calls), (0, 0, 1))
        self.assertEqual(result.new_steps, ["final"])
        self.assertEqual(result.outputs["final"].derived["value"], 16)

    def test_seeded_repeatable_step_is_never_reexecuted(self):
        policy = LoopPolicy(max_iterations=4, stop_when=lambda ctx: False)
        engine = build_engine(
            [RepeatNode],
            graph_config_id="repeat-replay",
            loop_policies={"repeat": policy},
        )
        self.addCleanup(engine.close)

        result = engine.run(
            "replay-repeat",
            seeded_outputs={"repeat": StepRunOutput(derived={"count": 99})},
        )

        self.assertEqual(result.status, "completed")
        self.assertEqual(RepeatNode.calls, 0)
        self.assertEqual(result.outputs["repeat"].derived["count"], 99)
        self.assertEqual(result.new_steps, [])
        self.assertEqual(result.loop_iterations, {})

    def test_seed_inside_pool_lease_skips_step(self):
        spec = GraphSpec(
            nodes=[
                {"name": node.STEP_ID, "depends": list(node.DEPENDENCIES)}
                for node in (SourceNode, MiddleNode, FinalNode)
            ],
            classes={node.STEP_ID: node for node in (SourceNode, MiddleNode, FinalNode)},
            steps_meta=[node.step_meta() for node in (SourceNode, MiddleNode, FinalNode)],
        )
        pool = SeedingPool(
            pipeline_json=spec.pipeline_json,
            node_classes=spec.node_classes,
            size=1,
            seeds={"source": StepRunOutput(derived={"value": 7})},
        )
        engine = WorkflowEngine(
            graph_config_id="lease-seed",
            steps_meta=spec.steps_meta,
            pool=pool,
        )
        self.addCleanup(pool.close)
        self.addCleanup(engine.close)

        result = engine.run("lease-run")

        self.assertEqual(result.status, "completed")
        self.assertEqual(SourceNode.calls, 0)
        self.assertEqual(result.new_steps, ["middle", "final"])
        self.assertEqual(result.outputs["final"].derived["value"], 16)

    def test_seed_inside_pool_lease_emits_seeded_trace_when_engine_traces(self):
        sink = RecordingSink()
        spec = GraphSpec(
            nodes=[
                {"name": node.STEP_ID, "depends": list(node.DEPENDENCIES)}
                for node in (SourceNode, MiddleNode, FinalNode)
            ],
            classes={node.STEP_ID: node for node in (SourceNode, MiddleNode, FinalNode)},
            steps_meta=[node.step_meta() for node in (SourceNode, MiddleNode, FinalNode)],
        )
        pool = SeedingPool(
            pipeline_json=spec.pipeline_json,
            node_classes=spec.node_classes,
            size=1,
            seeds={"source": StepRunOutput(derived={"value": 7})},
        )
        engine = WorkflowEngine(
            graph_config_id="lease-seed-trace",
            steps_meta=spec.steps_meta,
            pool=pool,
            trace_sink=sink,
        )
        self.addCleanup(pool.close)
        self.addCleanup(engine.close)

        result = engine.run("lease-trace-run")

        self.assertEqual(result.status, "completed")
        self.assertEqual(
            [(event.step_id, event.status) for event in sink.events],
            [("source", "seeded"), ("middle", "completed"), ("final", "completed")],
        )
        self.assertEqual(sink.events[0].request_id, "lease-trace-run")
        self.assertEqual(sink.events[0].output.derived, {"value": 7})

    def test_seeded_outputs_rejected_when_resuming_a_started_run(self):
        engine = build_engine([AskNode])
        self.addCleanup(engine.close)

        first = engine.run("ask-run")
        self.assertEqual(first.status, "awaiting_input")

        with self.assertRaises(ValueError):
            engine.run(
                "ask-run",
                {"ask": "Ada"},
                seeded_outputs={"ask": StepRunOutput(derived={"name": "seeded"})},
            )

        answered = engine.answer("ask-run", "Ada")
        self.assertEqual(answered.status, "completed")
        self.assertEqual(answered.outputs["ask"].derived["name"], "Ada")

    def test_event_stream_reports_only_replayed_steps(self):
        engine = build_engine([SourceNode, MiddleNode, FinalNode])
        self.addCleanup(engine.close)

        payloads = list(
            engine.events(
                "replay-events",
                seeded_outputs={"source": StepRunOutput(derived={"value": 7})},
            )
        )
        events = parse_sse(payloads)
        started = [event["stepName"] for event in events if event.get("type") == "STEP_STARTED"]
        finished = next(event for event in events if event.get("type") == "RUN_FINISHED")

        self.assertEqual(started, ["middle", "final"])
        self.assertEqual(SourceNode.calls, 0)
        self.assertEqual(finished["result"]["final"], {"value": 16})
        self.assertEqual(finished["result"]["completedSteps"], ["source", "middle", "final"])

    def test_seeded_steps_emit_seeded_trace_events(self):
        sink = RecordingSink()
        engine = build_engine(
            [SourceNode, MiddleNode, FinalNode],
            graph_config_id="replay-trace",
            trace_sink=sink,
        )
        self.addCleanup(engine.close)

        engine.run(
            "replay-trace-run",
            seeded_outputs={"source": {"derived": {"value": 7}}},
        )

        self.assertEqual(
            [event.step_id for event in sink.events], ["source", "middle", "final"]
        )
        seeded = sink.events[0]
        self.assertEqual(seeded.status, "seeded")
        self.assertEqual(seeded.request_id, "replay-trace-run")
        self.assertEqual(seeded.output.derived, {"value": 7})
        self.assertEqual(seeded.duration_ms, 0.0)
        self.assertEqual(seeded.state, None)
        self.assertEqual(sink.events[1].dependency_digests["source"], seeded.output_digest)

    def test_invalid_seeded_output_is_rejected_before_the_run_executes(self):
        engine = build_engine([SourceNode, MiddleNode, FinalNode])
        self.addCleanup(engine.close)

        with self.assertRaises(TypeError):
            engine.run("bad-seed", seeded_outputs={"source": {"unexpected": 1}})
        with self.assertRaises(TypeError):
            engine.run("bad-seed-type", seeded_outputs={"source": 3})
        self.assertEqual(SourceNode.calls, 0)

        recovered = engine.run("after-bad-seed")
        self.assertEqual(recovered.status, "completed")
        self.assertEqual(SourceNode.calls, 1)

    def test_can_run_and_is_seeded_flags(self):
        param = WorkflowParam()
        param.seed_outputs({"source": StepRunOutput(derived={"value": 1})})

        self.assertTrue(param.is_seeded("source"))
        self.assertFalse(param.can_run("source", []))
        self.assertFalse(param.can_run("source", [], repeat=True))
        self.assertTrue(param.can_run("middle", ["source"]))
        self.assertFalse(param.can_run("middle", ["missing"]))
        self.assertEqual(param.states["source"], "completed")
        self.assertEqual(param.completed, [])
        self.assertEqual(param.cards["source"], {})


if __name__ == "__main__":
    unittest.main()
