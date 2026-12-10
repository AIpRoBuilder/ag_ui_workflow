# Changelog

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
