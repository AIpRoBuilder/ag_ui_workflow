"""Run with: python3.10 -m unittest discover -s tests -p test_trace_protocol.py."""
import importlib.util
import json
import sys
import unittest
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# The checkout folder is not named after the package; drop any installed copy first.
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
    TRACE_PROTOCOL_VERSION,
    GraphSpec,
    LoopPolicy,
    StateAccess,
    StepRunOutput,
    TraceContext,
    TraceSink,
    WorkflowEngine,
    WorkflowFileNode,
    WorkflowParam,
    WorkflowPipelinePool,
    WorkflowStepNode,
)
from ag_ui_workflow.trace import digest_value, output_digest  # noqa: E402


class RecordingSink:
    def __init__(self):
        self.events = []

    def record_step(self, event):
        self.events.append(event)

    def by_step(self, step_id):
        return [event for event in self.events if event.step_id == step_id]


class ProducerNode(WorkflowStepNode):
    STEP_ID = "producer"
    INPUT_REQUIRED = False

    def process_input(self, user_input, dependency_results, session_state):
        session_state["produced"] = 1
        session_state["temp"] = "x"
        session_state.get("missing")
        del session_state["temp"]
        return StepRunOutput(card={"summary": "produced"}, derived={"value": 42})


class ConsumerNode(WorkflowStepNode):
    STEP_ID = "consumer"
    DEPENDENCIES = ["producer"]
    INPUT_REQUIRED = False

    def process_input(self, user_input, dependency_results, session_state):
        value = dependency_results["producer"].derived["value"]
        return StepRunOutput(
            card={"summary": f"got {value}"},
            derived={"seen": session_state["produced"], "value": value},
        )


class ExplodingNode(WorkflowStepNode):
    STEP_ID = "explode"
    INPUT_REQUIRED = False

    def process_input(self, user_input, dependency_results, session_state):
        session_state["attempted"] = True
        raise ValueError("boom")


class BadReturnNode(WorkflowStepNode):
    STEP_ID = "bad_return"
    INPUT_REQUIRED = False

    def process_input(self, user_input, dependency_results, session_state):
        return "not a StepRunOutput"


class StateOpsNode(WorkflowStepNode):
    STEP_ID = "state_ops"
    INPUT_REQUIRED = False

    def process_input(self, user_input, dependency_results, session_state):
        session_state.setdefault("a", 0)
        session_state.update({"b": 1})
        self._seen = "a" in session_state
        self._items = list(session_state.items())
        session_state.pop("b")
        session_state |= {"c": 3}
        self._copy = session_state.copy()
        return StepRunOutput(derived={"keys": sorted(self._copy)})


class PlainStateNode(WorkflowStepNode):
    STEP_ID = "plain"
    INPUT_REQUIRED = False
    state_types = []

    def process_input(self, user_input, dependency_results, session_state):
        type(self).state_types.append(type(session_state))
        session_state["key"] = "value"
        return StepRunOutput(derived={"ok": True})


class FileProbeNode(WorkflowFileNode):
    STEP_ID = "file"
    INPUT_REQUIRED = False

    def process_input(self, files, dependency_results, session_state):
        session_state["names"] = sorted(files)
        return StepRunOutput(
            card={"summary": "received"},
            derived={
                "count": len(files),
                "size": sum(len(value) for value in files.values()),
            },
        )


class CountingNode(WorkflowStepNode):
    STEP_ID = "count"
    REPEATABLE = True
    INPUT_REQUIRED = False

    def process_input(self, user_input, dependency_results, session_state):
        count = session_state.get("count", 0) + 1
        session_state["count"] = count
        session_state["done"] = count >= 3
        return StepRunOutput(card={"summary": f"pass {count}"}, derived={"count": count})


def build_engine(nodes, *, graph_config_id="trace-demo", trace_sink=None, loop_policies=None):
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


class TraceProtocolTest(unittest.TestCase):
    def test_protocol_version_and_sink_protocol(self):
        self.assertEqual(TRACE_PROTOCOL_VERSION, 1)
        self.assertIsInstance(RecordingSink(), TraceSink)

    def test_tracing_is_off_by_default_and_state_stays_a_plain_dict(self):
        PlainStateNode.state_types.clear()
        engine = build_engine([PlainStateNode])
        self.addCleanup(engine.close)

        result = engine.run("plain-run")

        self.assertEqual(result.status, "completed")
        self.assertEqual(PlainStateNode.state_types, [dict])

    def test_step_event_records_io_timing_and_state_access(self):
        sink = RecordingSink()
        engine = build_engine([ProducerNode, ConsumerNode], trace_sink=sink)
        self.addCleanup(engine.close)

        result = engine.run("req-1")
        self.assertEqual(result.status, "completed")
        self.assertEqual([event.step_id for event in sink.events], ["producer", "consumer"])

        producer = sink.events[0]
        self.assertEqual(producer.protocol_version, TRACE_PROTOCOL_VERSION)
        self.assertEqual(producer.status, "completed")
        self.assertEqual(producer.workflow_id, "trace-demo")
        self.assertEqual(producer.request_id, "req-1")
        self.assertEqual(producer.trace_id, "req-1")
        self.assertEqual(producer.node_kind, "WorkflowStepNode")
        self.assertEqual(producer.node_class, "ProducerNode")
        self.assertEqual(producer.attempt, 1)
        self.assertEqual(producer.loop_iteration, 1)
        self.assertEqual(producer.input, "")
        self.assertEqual(producer.input_digest, digest_value(""))
        self.assertEqual(producer.dependencies, {})
        self.assertEqual(producer.output.card, {"summary": "produced"})
        self.assertEqual(producer.output.derived, {"value": 42})
        self.assertEqual(producer.output_digest, output_digest(producer.output))
        self.assertIsNone(producer.error)
        self.assertTrue(producer.started_at.endswith("Z"))
        self.assertTrue(producer.finished_at.endswith("Z"))
        self.assertGreaterEqual(producer.duration_ms, 0.0)
        self.assertEqual(
            producer.state,
            StateAccess(
                reads=["missing"],
                writes=["produced", "temp"],
                deleted=["temp"],
                before_keys=[],
                after_keys=["produced"],
            ),
        )

        consumer = sink.events[1]
        self.assertEqual(consumer.dependencies["producer"].derived, {"value": 42})
        self.assertEqual(consumer.dependency_digests["producer"], producer.output_digest)
        self.assertEqual(consumer.state.reads, ["produced"])
        self.assertEqual(consumer.state.before_keys, ["produced"])
        self.assertEqual(consumer.state.after_keys, ["produced"])

        payload = consumer.to_dict()
        self.assertEqual(json.loads(json.dumps(payload))["output"]["derived"]["value"], 42)
        self.assertEqual(payload["dependencies"]["producer"]["digest"], producer.output_digest)

    def test_tracked_session_state_records_common_dict_operations(self):
        sink = RecordingSink()
        engine = build_engine([StateOpsNode], trace_sink=sink)
        self.addCleanup(engine.close)

        result = engine.run("state-ops-run")

        self.assertEqual(result.status, "completed")
        self.assertEqual(result.outputs["state_ops"].derived, {"keys": ["a", "c"]})
        event = sink.events[0]
        self.assertEqual(event.state.reads, ["a", "b", "c"])
        self.assertEqual(event.state.writes, ["a", "b", "c"])
        self.assertEqual(event.state.deleted, ["b"])
        self.assertEqual(event.state.before_keys, [])
        self.assertEqual(event.state.after_keys, ["a", "c"])

    def test_step_exception_records_traceback_and_failure(self):
        sink = RecordingSink()
        engine = build_engine([ExplodingNode], trace_sink=sink)
        self.addCleanup(engine.close)

        result = engine.run("req-fail")

        self.assertEqual(result.status, "failed")
        self.assertEqual(result.failed_step, "explode")
        self.assertEqual(result.error, "step explode failed: boom")
        self.assertEqual(len(sink.events), 1)
        event = sink.events[0]
        self.assertEqual(event.status, "failed")
        self.assertIsNone(event.output)
        self.assertEqual(event.output_digest, "")
        self.assertEqual(event.error["type"], "ValueError")
        self.assertEqual(event.error["message"], "step explode failed: boom")
        self.assertIn("ValueError: boom", event.error["traceback"])
        self.assertIn("process_input", event.error["traceback"])
        self.assertEqual(event.state.writes, ["attempted"])
        self.assertEqual(event.state.after_keys, ["attempted"])

    def test_non_output_return_fails_with_step_failure_event(self):
        sink = RecordingSink()
        engine = build_engine([BadReturnNode], trace_sink=sink)
        self.addCleanup(engine.close)

        result = engine.run("req-bad-return")

        self.assertEqual(result.status, "failed")
        message = "step bad_return failed: process_input must return StepRunOutput"
        self.assertEqual(result.error, message)
        self.assertEqual(sink.events[0].status, "failed")
        self.assertEqual(sink.events[0].error["type"], "StepFailure")
        self.assertEqual(sink.events[0].error["message"], message)

    def test_sink_errors_never_fail_the_run(self):
        class BrokenSink:
            def record_step(self, event):
                raise RuntimeError("sink unavailable")

        engine = build_engine([ProducerNode, ConsumerNode], trace_sink=BrokenSink())
        self.addCleanup(engine.close)

        result = engine.run("req-broken-sink")

        self.assertEqual(result.status, "completed")
        self.assertEqual(result.outputs["consumer"].derived["value"], 42)

    def test_file_node_trace_serializes_binary_input_and_records_validation_failure(self):
        sink = RecordingSink()
        engine = build_engine([FileProbeNode], graph_config_id="file-trace", trace_sink=sink)
        self.addCleanup(engine.close)

        payload_bytes = b"\x00\x01\x02"
        result = engine.run("req-file", {"file": {"doc.bin": payload_bytes}})
        self.assertEqual(result.status, "completed")
        event = sink.events[0]
        self.assertEqual(event.status, "completed")
        self.assertEqual(event.input, {"doc.bin": payload_bytes})
        self.assertEqual(event.output.derived, {"count": 1, "size": 3})
        self.assertEqual(event.state.writes, ["names"])
        payload = event.to_dict()
        self.assertEqual(
            payload["input"]["doc.bin"]["$bytes"],
            {"sha256": sha256(payload_bytes).hexdigest(), "size": 3},
        )
        json.dumps(payload)

        failed = engine.run("req-empty-file", {"file": {}})
        self.assertEqual(failed.status, "failed")
        self.assertIn("file input must be a non-empty dict", failed.error)
        failure_event = sink.events[-1]
        self.assertEqual(failure_event.status, "failed")
        self.assertEqual(failure_event.error["type"], "StepFailure")
        self.assertEqual(failure_event.error["message"], failed.error)

        bad_content = engine.run("req-bad-file", {"file": {"doc.bin": "text"}})
        self.assertEqual(bad_content.status, "failed")
        self.assertIn("content must be bytes or bytearray", bad_content.error)
        self.assertEqual(sink.events[-1].error["message"], bad_content.error)

    def test_loop_passes_report_loop_iteration(self):
        sink = RecordingSink()
        policy = LoopPolicy(
            max_iterations=10,
            stop_when=lambda ctx: bool(ctx.state.get("done", False)),
        )
        engine = build_engine(
            [CountingNode],
            graph_config_id="loop-trace",
            trace_sink=sink,
            loop_policies={"count": policy},
        )
        self.addCleanup(engine.close)

        result = engine.run("loop-run")

        self.assertEqual(result.status, "completed")
        self.assertEqual([event.loop_iteration for event in sink.events], [1, 2, 3])
        self.assertEqual(
            [event.loop_iterations.get("count", 0) for event in sink.events],
            [0, 1, 2],
        )
        self.assertEqual([event.output.derived["count"] for event in sink.events], [1, 2, 3])

    def test_trace_context_validation_and_state_upgrade(self):
        param = WorkflowParam()
        param.state["seed"] = 1
        sink = RecordingSink()

        with self.assertRaises(TypeError):
            param.configure_trace("not a context")
        with self.assertRaises(TypeError):
            param.configure_trace(TraceContext(sink=object()))

        param.configure_trace(TraceContext(sink=sink, workflow_id="wf"))
        self.assertIsInstance(param.state, dict)
        self.assertIsNot(type(param.state), dict)
        self.assertEqual(param.state["seed"], 1)
        self.assertEqual(param.trace.workflow_id, "wf")
        param.configure_trace(None)
        self.assertIsNone(param.trace)

    def test_engine_rejects_a_sink_without_record_step(self):
        pool = WorkflowPipelinePool(nodes=[PlainStateNode], size=1)
        self.addCleanup(pool.close)
        with self.assertRaises(TypeError):
            WorkflowEngine(
                graph_config_id="bad-sink",
                steps_meta=[PlainStateNode.step_meta()],
                pool=pool,
                trace_sink=object(),
            )

    def test_engine_constructor_trace_sink_receives_events(self):
        sink = RecordingSink()
        nodes = [ProducerNode, ConsumerNode]
        pool = WorkflowPipelinePool(nodes=nodes, size=1)
        self.addCleanup(pool.close)
        engine = WorkflowEngine(
            graph_config_id="ctor-trace",
            steps_meta=[node.step_meta() for node in nodes],
            pool=pool,
            trace_sink=sink,
        )
        self.addCleanup(engine.close)

        result = engine.run("ctor-run")

        self.assertEqual(result.status, "completed")
        self.assertEqual([event.step_id for event in sink.events], ["producer", "consumer"])
        self.assertEqual(sink.events[0].workflow_id, "ctor-trace")

    def test_trace_context_attached_on_workflow_param_is_used(self):
        sink = RecordingSink()

        class TracingPool(WorkflowPipelinePool):
            @contextmanager
            def lease(self):
                with super().lease() as (pipeline, param):
                    param.configure_trace(
                        TraceContext(sink=sink, workflow_id="lease-wf", trace_id="trace-7")
                    )
                    yield pipeline, param

        nodes = [ProducerNode, ConsumerNode]
        pool = TracingPool(nodes=nodes, size=1)
        self.addCleanup(pool.close)
        engine = WorkflowEngine(
            graph_config_id="lease-wf",
            steps_meta=[node.step_meta() for node in nodes],
            pool=pool,
        )
        self.addCleanup(engine.close)

        result = engine.run("lease-run")

        self.assertEqual(result.status, "completed")
        self.assertEqual(len(sink.events), 2)
        self.assertEqual(sink.events[0].request_id, "lease-run")
        self.assertEqual(sink.events[0].trace_id, "trace-7")
        self.assertEqual(sink.events[0].workflow_id, "lease-wf")
        self.assertEqual(sink.events[0].state.writes, ["produced", "temp"])
        self.assertEqual(
            [event.step_id for event in sink.events if event.status == "seeded"], []
        )


if __name__ == "__main__":
    unittest.main()
