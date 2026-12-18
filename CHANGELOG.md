# Changelog

## 0.3.0

Optional step tracing and seeded replay — additive and opt-in.

- New `TRACE_PROTOCOL_VERSION` and `trace` module with `TraceSink`, `TraceContext`,
  `StepTraceEvent` and `StateAccess`.
- `WorkflowEngine(trace_sink=...)` (or `engine.trace_sink = sink`) records one trace
  event per `WorkflowStepNode` / `WorkflowFileNode` execution: normalized input,
  dependency outputs, output card/derived, digests, status, exception traceback,
  timing, loop/attempt counters and `session_state` key access. Tracing is off by
  default; AG-UI events are unchanged.
- `WorkflowParam.configure_trace(...)` attaches the per-run trace context and upgrades
  `param.state` to `TrackedSessionState` for top-level read/write/delete tracking.
- New `seeded_outputs` argument on `WorkflowEngine.run` / `WorkflowEngine.events` and
  `WorkflowParam.seed_outputs(...)`: recorded upstream outputs are marked complete so
  only the downstream subgraph executes. Seeded steps are skipped even when
  `REPEATABLE`, are excluded from `new_steps`, and rejected when resuming a run.

No engine call without a trace sink or seeded outputs changes behavior.

## 0.2.0

Host action protocol v1 — additive and opt-in.

- New `ACTION_PROTOCOL_VERSION` (exported from `ag_ui_workflow`).
- `StepMeta.action` carries a node's `ACTION` declaration (omitted when the node
  declares none, so historical `STEP_CHAIN` payloads do not gain `"action": null`).
- `RunResult.action` carries the bound action instance of the awaited step.
  `input_required` and `RUN_FINISHED` events include that instance; `awaitingInput`
  is unchanged.
- `WorkflowParam.provide_input` now returns a disposition (`stored`, `absorbed`,
  `rejected`, `replayed` or `exhausted`) and validates submissions for nodes that
  declare `ACTION`.
- New `actions` module (standard library only): `bind`, `validate_response`,
  `payload_digest`, `action_id_for`, `evaluate_submission` and
  `ARTIFACT_REF_SCHEMA`.
- New `WorkflowEngine.awaiting_action(request_id)` query.

No node that does not declare `ACTION` changes behavior: event payloads, state
transitions and `provide_input` semantics are byte-for-byte compatible.
