"""Run with: python3.10 -m unittest discover -s tests -p test_action_protocol.py."""
import importlib.util
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# The checkout folder is not named after the package and site-packages may hold a stale copy.
_spec = importlib.util.spec_from_file_location(
    "ag_ui_workflow", ROOT / "__init__.py", submodule_search_locations=[str(ROOT)]
)
_package = importlib.util.module_from_spec(_spec)
sys.modules["ag_ui_workflow"] = _package
_spec.loader.exec_module(_package)

from ag_ui_workflow import (  # noqa: E402
    ACTION_PROTOCOL_VERSION,
    StepRunOutput,
    WorkflowEngine,
    WorkflowParam,
    WorkflowPipelinePool,
    WorkflowStepNode,
)
from ag_ui_workflow.actions import (  # noqa: E402
    ActionBindingError,
    action_id_for,
    bind,
    evaluate_submission,
    payload_digest,
    validate_response,
)

STEP_ID = "generate"
REQUEST_ID = "req"
ARTIFACT = {"provider": "demo", "path": "out/dir/file.mp4", "mime": "video/mp4"}

ACTION_DECLARATION = {
    "schema_version": 1,
    "source": "host_tool",
    "capability": "demo",
    "tool": "doWork",
    "arguments": {
        "prompt": {"$ref": "step.upstream.derived.value"},
        "outputDirectory": {"$literal": "out/dir"},
        "workflow": {"$ref": "workflow.id"},
    },
    "response": {
        "type": "object",
        "required": ["status", "artifacts"],
        "properties": {
            "artifacts": {
                "type": "array",
                "minItems": 1,
                "items": {"$artifact": True},
            }
        },
    },
    "policy": {"max_attempts": 3, "accepts_progress": True},
    "presentation": {"title": "Demo action"},
}


def terminal(action_id, artifacts=None, status="completed"):
    return {
        "action_id": action_id,
        "status": status,
        "artifacts": [dict(ARTIFACT)] if artifacts is None else artifacts,
    }


def parse_sse(payloads):
    return [json.loads(chunk.removeprefix("data: ")) for chunk in payloads]


class UpstreamNode(WorkflowStepNode):
    STEP_ID = "upstream"
    TITLE = "Upstream"
    INPUT_REQUIRED = False
    executed = []

    def process_input(self, user_input, dependency_results, session_state):
        UpstreamNode.executed.append(self.get_workflow_param().request_id)
        return StepRunOutput(derived={"value": "ready"})


class ActionNode(WorkflowStepNode):
    STEP_ID = STEP_ID
    TITLE = "Generate"
    PROMPT = "Run the host tool."
    DEPENDENCIES = ["upstream"]
    ACTION = ACTION_DECLARATION
    executed = []

    def __init__(self):
        super().__init__()
        self.setWaitFunc(self.wait_function)

    def wait_function(self):
        param = self.get_workflow_param()
        with param.condition:
            if not param.can_run(self.STEP_ID, self.DEPENDENCIES):
                return True
            value = param.inputs.get(self.STEP_ID)
            ready = isinstance(value, dict) and value.get("status") in (
                "completed",
                "failed",
                "cancelled",
            )
            param.set_state(self.STEP_ID, "running" if ready else "awaiting_input")
            return ready

    def process_input(self, user_input, dependency_results, session_state):
        param = self.get_workflow_param()
        ActionNode.executed.append((param.request_id, user_input))
        return StepRunOutput(derived={"received": user_input})


class BrokenActionNode(ActionNode):
    STEP_ID = "broken"
    ACTION = {
        "schema_version": 1,
        "source": "host_tool",
        "arguments": {"missing": {"$ref": "step.absent.derived.value"}},
        "response": {},
        "policy": {},
    }


class ActionConstantTest(unittest.TestCase):
    def test_protocol_version_is_exported(self):
        self.assertEqual(ACTION_PROTOCOL_VERSION, 1)

    def test_step_meta_includes_action_only_when_declared(self):
        self.assertIs(ActionNode.step_meta()["action"], ACTION_DECLARATION)
        self.assertNotIn("action", UpstreamNode.step_meta())


class ActionHelperTest(unittest.TestCase):
    def test_action_id_is_stable_per_run_and_attempt(self):
        first = action_id_for("step", "req", 1)
        self.assertTrue(first.startswith("act_"))
        self.assertEqual(len(first), 4 + 24)
        self.assertEqual(first, action_id_for("step", "req", 1))
        self.assertNotEqual(first, action_id_for("step", "req", 2))
        self.assertNotEqual(first, action_id_for("step", "other", 1))
        self.assertNotEqual(first, action_id_for("step", "req", 1, schema_version=2))

    def test_payload_digest_ignores_key_order(self):
        self.assertEqual(
            payload_digest({"a": 1, "b": [2, 3]}),
            payload_digest({"b": [2, 3], "a": 1}),
        )
        self.assertNotEqual(payload_digest({"a": 1}), payload_digest({"a": 2}))

    def test_bind_resolves_reference_grammar(self):
        template = {
            "schema_version": 2,
            "source": "host_tool",
            "capability": "demo",
            "tool": "doWork",
            "arguments": {
                "fromInput": {"$ref": "input.name"},
                "fromStep": {"$ref": "step.upstream.derived.value"},
                "fromRun": {"$ref": "run.id"},
                "fromWorkflow": {"$ref": "workflow.id"},
                "literal": {"$literal": {"nested": [1, 2]}},
            },
            "response": {"type": "object"},
            "policy": {"expires_after_seconds": 60, "max_attempts": 2},
        }
        outputs = {"upstream": StepRunOutput(derived={"value": 7})}
        bound = bind(
            template,
            inputs={"act": {"name": "Ada"}},
            outputs=outputs,
            step_id="act",
            request_id="req",
            attempt=2,
            context={"workflow.id": "wf"},
        )

        self.assertEqual(bound["schema_version"], 2)
        self.assertEqual(bound["action_id"], action_id_for("act", "req", 2, schema_version=2))
        self.assertEqual(bound["attempt"], 2)
        self.assertEqual(
            bound["arguments"],
            {
                "fromInput": "Ada",
                "fromStep": 7,
                "fromRun": "req",
                "fromWorkflow": "wf",
                "literal": {"nested": [1, 2]},
            },
        )
        self.assertTrue(bound["issued_at"].endswith("Z"))
        self.assertTrue(bound["expires_at"].endswith("Z"))
        self.assertEqual(bound["findings"], [])

        bound["response"]["type"] = "array"
        self.assertEqual(template["response"], {"type": "object"})

    def test_bind_reports_field_path_without_values(self):
        template = {
            "arguments": {
                "secret": {"$literal": "s3cr3t"},
                "missing": {"$ref": "step.absent.derived.value"},
            }
        }
        with self.assertRaises(ActionBindingError) as caught:
            bind(
                template,
                inputs={},
                outputs={},
                step_id="act",
                request_id="req",
                attempt=1,
            )
        message = str(caught.exception)
        self.assertIn("arguments.missing", message)
        self.assertNotIn("s3cr3t", message)

    def test_bind_rejects_oversize_fields_and_mixed_forms(self):
        oversized = {"arguments": {"blob": {"$literal": "x" * (64 * 1024 + 1)}}}
        with self.assertRaisesRegex(ActionBindingError, "pass a reference"):
            bind(oversized, inputs={}, outputs={}, step_id="act", request_id="req", attempt=1)

        mixed = {"arguments": {"bad": {"$literal": 1, "$ref": "run.id"}}}
        with self.assertRaisesRegex(ActionBindingError, "arguments.bad"):
            bind(mixed, inputs={}, outputs={}, step_id="act", request_id="req", attempt=1)

    def test_validate_response_supports_narrow_dialect(self):
        schema = {
            "type": "object",
            "required": ["status", "artifacts"],
            "properties": {
                "status": {"enum": ["completed", "failed"]},
                "artifacts": {"type": "array", "minItems": 1, "items": {"$artifact": True}},
                "note": {"type": "string", "pattern": "^ok"},
            },
        }
        valid = {"status": "completed", "artifacts": [dict(ARTIFACT)], "note": "ok!"}
        self.assertEqual(validate_response(schema, valid), [])

        findings = validate_response(
            schema,
            {"status": "done", "artifacts": [{"provider": "demo"}], "note": "no"},
        )
        paths = {finding["path"] for finding in findings}
        self.assertEqual(paths, {"/artifacts/0/path", "/note", "/status"})
        self.assertTrue(all(item["code"] == "ACTION_RESPONSE_INVALID" for item in findings))

        choice = {"oneOf": [{"type": "string"}, {"type": "number"}]}
        self.assertEqual(validate_response(choice, "text"), [])
        self.assertEqual(validate_response(choice, 3), [])
        self.assertTrue(validate_response(choice, True))
        self.assertTrue(validate_response({"type": "string", "unknownKeyword": 1}, "x") == [])

    def test_evaluate_submission_rejects_malformed_input(self):
        state = {
            "attempt": 1,
            "action_id": "act_current",
            "status": "awaiting",
            "findings": [],
        }
        for submission in (
            "not a mapping",
            {"status": "completed"},
            {"action_id": "act_current", "status": "done"},
            {"action_id": "act_current", "status": ["completed"]},
            {"action_id": "act_current", "status": "completed", "artifacts": [object()]},
        ):
            with self.subTest(submission=submission):
                verdict = evaluate_submission(ACTION_DECLARATION, submission, state)
                self.assertEqual(verdict.kind, "rejected")
                self.assertEqual(verdict.findings[0]["code"], "ACTION_SUBMISSION_MALFORMED")

    def test_evaluate_submission_tracks_ids(self):
        state = {
            "attempt": 2,
            "action_id": "act_current",
            "status": "awaiting",
            "retired_action_ids": ["act_previous"],
            "findings": [],
        }
        stale = evaluate_submission(
            ACTION_DECLARATION,
            terminal("act_previous"),
            state,
        )
        self.assertEqual(stale.kind, "rejected")
        self.assertEqual(stale.findings[0]["code"], "ACTION_ID_STALE")
        self.assertEqual(stale.findings[0]["expected_action_id"], "act_current")

        unknown = evaluate_submission(ACTION_DECLARATION, terminal("act_other"), state)
        self.assertEqual(unknown.kind, "rejected")
        self.assertEqual(unknown.findings[0]["code"], "ACTION_UNKNOWN_ID")

    def test_evaluate_submission_dispositions(self):
        state = {
            "attempt": 1,
            "action_id": "act_current",
            "status": "awaiting",
            "findings": [],
        }

        progress = {"action_id": "act_current", "status": "running", "progress": {"percent": 40}}
        verdict = evaluate_submission(ACTION_DECLARATION, progress, state)
        self.assertEqual(verdict.kind, "absorbed")
        self.assertEqual(verdict.progress, progress)
        self.assertFalse(verdict.resolution_required)

        unknown = evaluate_submission(
            ACTION_DECLARATION,
            {"action_id": "act_current", "status": "unknown"},
            state,
        )
        self.assertEqual(unknown.kind, "absorbed")
        self.assertTrue(unknown.resolution_required)

        invalid = evaluate_submission(
            ACTION_DECLARATION,
            {"action_id": "act_current", "status": "completed", "artifacts": []},
            state,
        )
        self.assertEqual(invalid.kind, "rejected")
        self.assertEqual(invalid.findings[0]["path"], "/artifacts")

        valid = terminal("act_current")
        stored = evaluate_submission(ACTION_DECLARATION, valid, state)
        self.assertEqual(stored.kind, "stored")
        self.assertEqual(stored.value, valid)
        self.assertEqual(stored.digest, payload_digest(valid))

        accepted = {**state, "status": "accepted", "digest": payload_digest(valid)}
        self.assertEqual(
            evaluate_submission(ACTION_DECLARATION, valid, accepted).kind,
            "replayed",
        )
        changed = evaluate_submission(ACTION_DECLARATION, terminal("act_current", []), accepted)
        self.assertEqual(changed.kind, "rejected")
        self.assertEqual(changed.findings[0]["code"], "ACTION_ALREADY_COMPLETED")


class ProvideInputTest(unittest.TestCase):
    def make_param(self):
        param = WorkflowParam()
        param.request_id = REQUEST_ID
        return param

    def test_without_action_behavior_is_unchanged(self):
        param = self.make_param()
        param.set_state("plain", "awaiting_input")

        self.assertEqual(param.provide_input("plain", "hello"), "stored")
        self.assertEqual(param.inputs["plain"], "hello")
        self.assertEqual(param.states["plain"], "running")
        self.assertEqual(param.actions, {})

    def test_stored_accepts_terminal_submission(self):
        param = self.make_param()
        param.set_state(STEP_ID, "awaiting_input")
        submission = terminal(action_id_for(STEP_ID, REQUEST_ID, 1))

        self.assertEqual(
            param.provide_input(STEP_ID, submission, action=ACTION_DECLARATION),
            "stored",
        )
        self.assertEqual(param.inputs[STEP_ID], submission)
        self.assertEqual(param.states[STEP_ID], "running")
        self.assertEqual(param.actions[STEP_ID]["status"], "accepted")
        self.assertEqual(param.actions[STEP_ID]["attempt"], 1)

    def test_progress_is_absorbed_without_burning_an_attempt(self):
        param = self.make_param()
        param.set_state(STEP_ID, "awaiting_input")
        action_id = action_id_for(STEP_ID, REQUEST_ID, 1)

        progress = {"action_id": action_id, "status": "running", "progress": {"percent": 10}}
        self.assertEqual(
            param.provide_input(STEP_ID, progress, action=ACTION_DECLARATION),
            "absorbed",
        )
        self.assertNotIn(STEP_ID, param.inputs)
        self.assertEqual(param.states[STEP_ID], "awaiting_input")
        self.assertEqual(param.actions[STEP_ID]["attempt"], 1)
        self.assertEqual(param.actions[STEP_ID]["progress"], progress)

        unknown = {"action_id": action_id, "status": "unknown"}
        self.assertEqual(
            param.provide_input(STEP_ID, unknown, action=ACTION_DECLARATION),
            "absorbed",
        )
        self.assertTrue(param.actions[STEP_ID]["resolution_required"])
        self.assertEqual(param.actions[STEP_ID]["attempt"], 1)

    def test_rejection_issues_a_new_action_id_and_keeps_waiting(self):
        param = self.make_param()
        param.set_state(STEP_ID, "awaiting_input")
        first = action_id_for(STEP_ID, REQUEST_ID, 1)
        bad = {"action_id": first, "status": "completed", "artifacts": []}

        self.assertEqual(
            param.provide_input(STEP_ID, bad, action=ACTION_DECLARATION),
            "rejected",
        )
        state = param.actions[STEP_ID]
        self.assertEqual(state["attempt"], 2)
        self.assertEqual(state["action_id"], action_id_for(STEP_ID, REQUEST_ID, 2))
        self.assertEqual(state["findings"][0]["path"], "/artifacts")
        self.assertIn(first, state["retired_action_ids"])
        self.assertNotIn(STEP_ID, param.inputs)
        self.assertEqual(param.states[STEP_ID], "awaiting_input")

        stale = terminal(first)
        self.assertEqual(
            param.provide_input(STEP_ID, stale, action=ACTION_DECLARATION),
            "rejected",
        )
        self.assertEqual(
            param.actions[STEP_ID]["findings"][0]["code"],
            "ACTION_ID_STALE",
        )

    def test_replay_and_already_completed(self):
        param = self.make_param()
        param.set_state(STEP_ID, "awaiting_input")
        first = action_id_for(STEP_ID, REQUEST_ID, 1)
        submission = terminal(first)

        self.assertEqual(
            param.provide_input(STEP_ID, submission, action=ACTION_DECLARATION),
            "stored",
        )
        self.assertEqual(
            param.provide_input(STEP_ID, submission, action=ACTION_DECLARATION),
            "replayed",
        )
        self.assertEqual(param.inputs[STEP_ID], submission)

        different = {**terminal(first), "artifacts": []}
        self.assertEqual(
            param.provide_input(STEP_ID, different, action=ACTION_DECLARATION),
            "rejected",
        )
        self.assertEqual(
            param.actions[STEP_ID]["findings"][0]["code"],
            "ACTION_ALREADY_COMPLETED",
        )

    def test_attempts_exhausted_fails_the_step(self):
        param = self.make_param()
        param.set_state(STEP_ID, "awaiting_input")
        template = {**ACTION_DECLARATION, "policy": {"max_attempts": 2}}
        bad = {"action_id": action_id_for(STEP_ID, REQUEST_ID, 1), "status": "completed"}

        self.assertEqual(param.provide_input(STEP_ID, bad, action=template), "rejected")
        bad = {"action_id": action_id_for(STEP_ID, REQUEST_ID, 2), "status": "completed"}
        self.assertEqual(param.provide_input(STEP_ID, bad, action=template), "exhausted")
        self.assertEqual(param.states[STEP_ID], "failed")
        self.assertEqual(param.failure.getCode(), 2001)
        self.assertIn("attempts exhausted", param.failure.getInfo())

    def test_clear_resets_actions(self):
        param = self.make_param()
        param.provide_input(
            STEP_ID,
            {"action_id": action_id_for(STEP_ID, REQUEST_ID, 1), "status": "running"},
            action=ACTION_DECLARATION,
        )
        self.assertTrue(param.actions)

        param.clear()
        self.assertEqual(param.actions, {})


class EngineActionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.nodes = (UpstreamNode, ActionNode)
        graph_json = json.dumps(
            {
                "nodes": [
                    {"name": "upstream"},
                    {"name": STEP_ID, "depends": ["upstream"]},
                ]
            }
        )
        cls.pool = WorkflowPipelinePool(
            pipeline_json=graph_json,
            node_classes={node.STEP_ID: node for node in cls.nodes},
            size=2,
        )

    @classmethod
    def tearDownClass(cls):
        cls.pool.close()

    def setUp(self):
        UpstreamNode.executed.clear()
        ActionNode.executed.clear()
        self.engine = WorkflowEngine(
            graph_config_id="test",
            steps_meta=[node.step_meta() for node in self.nodes],
            pool=self.pool,
        )

    def tearDown(self):
        self.engine.close()

    def test_first_pause_carries_the_bound_action(self):
        result = self.engine.run("pause")

        self.assertEqual(result.status, "awaiting_input")
        self.assertEqual(result.awaiting["id"], STEP_ID)
        action = result.action
        self.assertIsNotNone(action)
        self.assertEqual(action["action_id"], action_id_for(STEP_ID, "pause", 1))
        self.assertEqual(action["attempt"], 1)
        self.assertEqual(
            action["arguments"],
            {"prompt": "ready", "outputDirectory": "out/dir", "workflow": "test"},
        )
        self.assertEqual(action["findings"], [])
        self.assertEqual(self.engine.awaiting_action("pause"), action)

    def test_completed_submission_is_stored_and_the_step_runs(self):
        result = self.engine.run("complete")
        submission = terminal(result.action["action_id"])

        result = self.engine.answer("complete", submission)

        self.assertEqual(result.status, "completed")
        self.assertEqual(len(ActionNode.executed), 1)
        self.assertEqual(json.loads(ActionNode.executed[0][1]), submission)
        self.assertIsNone(self.engine.awaiting_action("complete"))

    def test_progress_keeps_the_run_waiting(self):
        result = self.engine.run("progress")
        action_id = result.action["action_id"]

        result = self.engine.answer(
            "progress",
            {"action_id": action_id, "status": "running", "progress": {"percent": 40}},
        )
        self.assertEqual(result.status, "awaiting_input")
        self.assertEqual(result.action["action_id"], action_id)
        self.assertEqual(result.action["attempt"], 1)
        self.assertEqual(result.action["progress"]["progress"], {"percent": 40})

        result = self.engine.answer("progress", {"action_id": action_id, "status": "unknown"})
        self.assertEqual(result.status, "awaiting_input")
        self.assertTrue(result.action["resolution_required"])
        self.assertEqual(ActionNode.executed, [])

    def test_replayed_submission_does_not_rerun_the_step(self):
        result = self.engine.run("replay")
        submission = terminal(result.action["action_id"])
        param = self.engine._runs["replay"].param

        self.assertEqual(
            param.provide_input(STEP_ID, submission, action=ACTION_DECLARATION),
            "stored",
        )
        self.assertEqual(
            param.provide_input(STEP_ID, submission, action=ACTION_DECLARATION),
            "replayed",
        )
        result = self.engine.run("replay", resume=True)
        self.assertEqual(result.status, "completed")
        self.assertEqual(len(ActionNode.executed), 1)

    def test_rejection_reports_findings_and_next_action_id(self):
        result = self.engine.run("reject")
        first = result.action["action_id"]

        result = self.engine.answer(
            "reject",
            {"action_id": first, "status": "completed", "artifacts": []},
        )
        self.assertEqual(result.status, "awaiting_input")
        self.assertEqual(result.action["attempt"], 2)
        self.assertEqual(result.action["action_id"], action_id_for(STEP_ID, "reject", 2))
        self.assertEqual(
            result.action["findings"][0],
            {
                "code": "ACTION_RESPONSE_INVALID",
                "path": "/artifacts",
                "message": "expected at least 1 items",
            },
        )
        self.assertEqual(self.engine.awaiting_input("reject"), STEP_ID)
        self.assertEqual(ActionNode.executed, [])

        stale = terminal(first)
        result = self.engine.answer("reject", stale)
        self.assertEqual(result.action["attempt"], 3)
        self.assertEqual(result.action["findings"][0]["code"], "ACTION_ID_STALE")
        self.assertEqual(
            result.action["findings"][0]["expected_action_id"],
            action_id_for(STEP_ID, "reject", 2),
        )

    def test_invalid_artifact_shape_carries_a_json_pointer(self):
        result = self.engine.run("shape")
        submission = terminal(result.action["action_id"], artifacts=[{"provider": "demo"}])

        result = self.engine.answer("shape", submission)

        self.assertEqual(result.status, "awaiting_input")
        self.assertEqual(result.action["findings"][0]["path"], "/artifacts/0/path")

    def test_attempts_exhausted_fails_the_run(self):
        result = self.engine.run("exhaust")
        for _ in range(3):
            result = self.engine.answer(
                "exhaust",
                {"action_id": result.action["action_id"], "status": "completed"},
            )

        self.assertEqual(result.status, "failed")
        self.assertEqual(result.failed_step, STEP_ID)
        self.assertEqual(result.code, 2001)
        self.assertIn("attempts exhausted", result.error)
        self.assertEqual(ActionNode.executed, [])

    def test_events_and_finish_payload_carry_the_action(self):
        events = parse_sse(list(self.engine.events("stream")))

        custom = next(
            event
            for event in events
            if event.get("type") == "CUSTOM" and event.get("name") == "input_required"
        )
        self.assertEqual(
            custom["value"]["action"]["action_id"],
            action_id_for(STEP_ID, "stream", 1),
        )

        finished = next(event for event in events if event.get("type") == "RUN_FINISHED")
        self.assertEqual(finished["result"]["awaitingInput"], STEP_ID)
        self.assertEqual(
            finished["result"]["action"]["action_id"],
            custom["value"]["action"]["action_id"],
        )

    def test_answer_and_events_share_the_disposition(self):
        result = self.engine.run("via-answer")
        answered = self.engine.answer(
            "via-answer",
            {"action_id": result.action["action_id"], "status": "completed", "artifacts": []},
        )

        payloads = list(
            self.engine.events(
                "via-events",
                {
                    STEP_ID: {
                        "action_id": action_id_for(STEP_ID, "via-events", 1),
                        "status": "completed",
                        "artifacts": [],
                    }
                },
            )
        )
        events = parse_sse(payloads)
        custom = next(
            event
            for event in events
            if event.get("type") == "CUSTOM" and event.get("name") == "input_required"
        )

        self.assertEqual(answered.status, "awaiting_input")
        self.assertEqual(custom["value"]["action"]["attempt"], answered.action["attempt"])
        self.assertEqual(
            [item["code"] for item in custom["value"]["action"]["findings"]],
            [item["code"] for item in answered.action["findings"]],
        )
        self.engine.close("via-events")

    def test_pool_reuse_starts_with_clean_action_state(self):
        result = self.engine.run("first")
        self.engine.answer(
            "first",
            {"action_id": result.action["action_id"], "status": "completed"},
        )
        self.engine.close("first")

        result = self.engine.run("second")
        self.assertEqual(result.action["attempt"], 1)
        self.assertEqual(result.action["action_id"], action_id_for(STEP_ID, "second", 1))
        param = self.engine._runs["second"].param
        self.assertEqual(set(param.actions), {STEP_ID})
        self.assertNotIn("retired_action_ids", param.actions[STEP_ID])


class BrokenBindingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.nodes = (UpstreamNode, BrokenActionNode)
        graph_json = json.dumps(
            {
                "nodes": [
                    {"name": "upstream"},
                    {"name": "broken", "depends": ["upstream"]},
                ]
            }
        )
        cls.pool = WorkflowPipelinePool(
            pipeline_json=graph_json,
            node_classes={node.STEP_ID: node for node in cls.nodes},
        )

    @classmethod
    def tearDownClass(cls):
        cls.pool.close()

    def test_unresolvable_reference_fails_the_step(self):
        engine = WorkflowEngine(
            graph_config_id="broken",
            steps_meta=[node.step_meta() for node in self.nodes],
            pool=self.pool,
        )
        try:
            result = engine.run("broken")
        finally:
            engine.close()

        self.assertEqual(result.status, "failed")
        self.assertEqual(result.failed_step, "broken")
        self.assertIn("arguments.missing", result.error)
        self.assertIsNone(result.action)


if __name__ == "__main__":
    unittest.main()
