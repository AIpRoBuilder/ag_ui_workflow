"""Host action protocol (v1) helpers.

Standard library only. This module knows nothing about products, hosts, files,
the network, or the graph runtime: it binds a node's ``ACTION`` declaration to
one request, validates narrow-dialect response schemas, and classifies host
submissions.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from .workflow_types import ACTION_PROTOCOL_VERSION, StepRunInput, StepRunOutput


#: Submission statuses that end an attempt.
TERMINAL_STATUSES = frozenset({"completed", "failed", "cancelled"})
#: Submission statuses that only report progress.
PROGRESS_STATUSES = frozenset({"queued", "running", "unknown"})
#: One bound argument larger than this must be passed by reference instead.
MAX_BOUND_FIELD_BYTES = 64 * 1024

#: Built-in schema that ``{"$artifact": true}`` expands to.
ARTIFACT_REF_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": ["provider", "path"],
    "properties": {
        "provider": {"type": "string"},
        "path": {"type": "string"},
        "mime": {"type": "string"},
        "sha256": {"type": "string"},
    },
}


class ActionBindingError(ValueError):
    """An ``ACTION`` argument cannot be bound.

    The message names the argument path (and reference target) only, never the
    resolved value, so it is safe to report as a step failure.
    """


def action_id_for(
    step_id: str,
    request_id: str,
    attempt: int,
    schema_version: int = 1,
) -> str:
    """Stable action id for one step, run, attempt and protocol version."""
    raw = f"{schema_version}|{request_id}|{step_id}|{attempt}".encode()
    return "act_" + hashlib.sha256(raw).hexdigest()[:24]


def payload_digest(value: Any) -> str:
    """sha256 of the canonical JSON encoding of ``value``."""
    raw = _canonical_json(value).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def bind(
    template: Mapping[str, Any],
    *,
    inputs: Mapping[str, StepRunInput],
    outputs: Mapping[str, StepRunOutput],
    step_id: str,
    request_id: str,
    attempt: int,
    context: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Bind an ``ACTION`` declaration into the instance sent to the host.

    ``context`` carries run-context references (``workflow.id``,
    ``workflow.version``, ``session.id``) that the declaration may reference.
    It is never written into the bound instance.
    """
    if not isinstance(template, Mapping):
        raise ActionBindingError("action declaration must be an object")

    try:
        schema_version = int(template.get("schema_version", ACTION_PROTOCOL_VERSION))
    except (TypeError, ValueError) as exc:
        raise ActionBindingError("action schema_version must be an integer") from exc

    arguments = _bind_arguments(
        template.get("arguments") or {},
        inputs=inputs,
        outputs=outputs,
        step_id=step_id,
        request_id=request_id,
        context=context,
    )
    policy_declaration = template.get("policy") or {}
    if not isinstance(policy_declaration, Mapping):
        raise ActionBindingError("action policy must be an object")
    policy = deepcopy(dict(policy_declaration))
    response = deepcopy(template.get("response") or {})

    now = datetime.now(timezone.utc)
    expires_at = None
    ttl = policy.get("expires_after_seconds")
    if isinstance(ttl, (int, float)) and not isinstance(ttl, bool) and ttl > 0:
        expires_at = _format_timestamp(now + timedelta(seconds=float(ttl)))

    return {
        "schema_version": schema_version,
        "action_id": action_id_for(step_id, request_id, attempt, schema_version),
        "attempt": attempt,
        "source": str(template.get("source", "")),
        "capability": str(template.get("capability", "")),
        "tool": str(template.get("tool", "")),
        "arguments": arguments,
        "response": response,
        "policy": policy,
        "issued_at": _format_timestamp(now),
        "expires_at": expires_at,
        "findings": [],
    }


def validate_response(schema: Any, value: Any) -> list[dict[str, Any]]:
    """Validate ``value`` against the narrow dialect; return findings (empty when valid).

    Every finding carries an RFC 6901 JSON pointer in ``path`` and the
    ``ACTION_RESPONSE_INVALID`` code. Unsupported keywords are ignored; the
    dialect is a hardcoded allowlist.
    """
    findings: list[dict[str, Any]] = []
    if schema is None or schema == {}:
        return findings
    _validate(schema, value, "", findings)
    return findings


def evaluate_submission(
    template: Any,
    submission: Any,
    state: Mapping[str, Any],
) -> Verdict:
    """Classify one host submission against the current action state.

    Never raises for malformed submissions: parse problems become a
    ``rejected`` verdict with a finding.
    """
    if not isinstance(submission, Mapping):
        return Verdict("rejected", findings=[_malformed_finding("submission must be a mapping")])

    action_id = submission.get("action_id")
    if not isinstance(action_id, str) or not action_id.strip():
        return Verdict("rejected", findings=[_malformed_finding("submission has no action_id")])

    current_id = str(state.get("action_id", ""))
    if action_id != current_id:
        if action_id in _retired_ids(state):
            return Verdict(
                "rejected",
                findings=[
                    {
                        "code": "ACTION_ID_STALE",
                        "path": "/action_id",
                        "message": "submission belongs to an earlier attempt",
                        "expected_action_id": current_id,
                    }
                ],
            )
        return Verdict(
            "rejected",
            findings=[
                {
                    "code": "ACTION_UNKNOWN_ID",
                    "path": "/action_id",
                    "message": "action_id matches nothing for this run and step",
                    "expected_action_id": current_id,
                }
            ],
        )

    try:
        digest = payload_digest(submission)
    except (TypeError, ValueError):
        return Verdict("rejected", findings=[_malformed_finding("submission is not JSON-serializable")])

    if state.get("status") == "accepted":
        if state.get("digest") == digest:
            return Verdict("replayed", digest=digest)
        return Verdict(
            "rejected",
            findings=[
                {
                    "code": "ACTION_ALREADY_COMPLETED",
                    "path": "/action_id",
                    "message": "action was already accepted with a different payload",
                }
            ],
        )

    status = submission.get("status")
    if isinstance(status, str) and status in PROGRESS_STATUSES:
        return Verdict(
            "absorbed",
            progress=dict(submission),
            resolution_required=status == "unknown",
        )
    if not isinstance(status, str) or status not in TERMINAL_STATUSES:
        return Verdict(
            "rejected",
            findings=[
                _malformed_finding(
                    "status must be completed, failed, cancelled, queued, running or unknown"
                )
            ],
        )

    response_schema = template.get("response") if isinstance(template, Mapping) else None
    findings = validate_response(response_schema, submission)
    if findings:
        return Verdict("rejected", findings=findings)
    return Verdict("stored", value=dict(submission), digest=digest)


@dataclass(slots=True)
class Verdict:
    """Disposition of one host submission."""

    kind: str  # "stored", "absorbed", "rejected" or "replayed"
    value: StepRunInput = None
    digest: str = ""
    findings: list[dict[str, Any]] = field(default_factory=list)
    progress: dict[str, Any] | None = None
    resolution_required: bool = False


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _format_timestamp(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _retired_ids(state: Mapping[str, Any]) -> frozenset[str]:
    retired = state.get("retired_action_ids")
    if not isinstance(retired, list):
        return frozenset()
    return frozenset(item for item in retired if isinstance(item, str))


def _malformed_finding(message: str) -> dict[str, Any]:
    return {"code": "ACTION_SUBMISSION_MALFORMED", "path": "/", "message": message}


def _bind_arguments(
    declaration: Any,
    *,
    inputs: Mapping[str, StepRunInput],
    outputs: Mapping[str, StepRunOutput],
    step_id: str,
    request_id: str,
    context: Mapping[str, Any] | None,
) -> dict[str, Any]:
    if not isinstance(declaration, Mapping):
        raise ActionBindingError("action arguments must be an object")

    bound: dict[str, Any] = {}
    for name, spec in declaration.items():
        path = f"arguments.{name}"
        if not isinstance(spec, Mapping) or ("$literal" in spec) == ("$ref" in spec):
            raise ActionBindingError(f"action argument '{path}' must be a $literal or $ref object")
        if "$literal" in spec:
            value = deepcopy(spec["$literal"])
        else:
            ref = spec["$ref"]
            if not isinstance(ref, str) or not ref:
                raise ActionBindingError(f"action argument '{path}' has an invalid $ref")
            value = deepcopy(
                _resolve_ref(
                    ref,
                    path=path,
                    inputs=inputs,
                    outputs=outputs,
                    step_id=step_id,
                    request_id=request_id,
                    context=context,
                )
            )
        _check_bound_size(path, value)
        bound[name] = value
    return bound


def _check_bound_size(path: str, value: Any) -> None:
    try:
        size = len(_canonical_json(value).encode("utf-8"))
    except (TypeError, ValueError) as exc:
        raise ActionBindingError(f"action argument '{path}' is not JSON-serializable") from exc
    if size > MAX_BOUND_FIELD_BYTES:
        raise ActionBindingError(
            f"action argument '{path}' exceeds {MAX_BOUND_FIELD_BYTES // 1024} KB; "
            "pass a reference instead"
        )


def _resolve_ref(
    ref: str,
    *,
    path: str,
    inputs: Mapping[str, StepRunInput],
    outputs: Mapping[str, StepRunOutput],
    step_id: str,
    request_id: str,
    context: Mapping[str, Any] | None,
) -> Any:
    if context is not None and ref in context:
        return context[ref]
    if ref == "run.id":
        return request_id
    if ref in ("workflow.id", "workflow.version", "session.id"):
        raise ActionBindingError(f"cannot resolve $ref '{ref}' for action argument '{path}'")

    if ref.startswith("input."):
        return _walk(
            inputs.get(step_id),
            ref[len("input.") :].split("."),
            ref=ref,
            path=path,
        )

    if ref.startswith("step."):
        parts = ref.split(".")
        if len(parts) >= 4 and parts[2] == "derived":
            output = outputs.get(parts[1])
            return _walk(getattr(output, "derived", None), parts[3:], ref=ref, path=path)

    raise ActionBindingError(f"cannot resolve $ref '{ref}' for action argument '{path}'")


def _walk(value: Any, parts: list[str], *, ref: str, path: str) -> Any:
    for part in parts:
        if isinstance(value, Mapping) and part in value:
            value = value[part]
        else:
            raise ActionBindingError(f"cannot resolve $ref '{ref}' for action argument '{path}'")
    return value


_TYPE_CHECKS = {
    "object": lambda value: isinstance(value, Mapping),
    "array": lambda value: isinstance(value, list),
    "string": lambda value: isinstance(value, str),
    "number": lambda value: isinstance(value, (int, float)) and not isinstance(value, bool),
    "integer": lambda value: (
        (isinstance(value, int) and not isinstance(value, bool))
        or (isinstance(value, float) and value.is_integer())
    ),
    "boolean": lambda value: isinstance(value, bool),
    "null": lambda value: value is None,
}


def _validate(schema: Any, value: Any, path: str, findings: list[dict[str, Any]]) -> None:
    if not isinstance(schema, Mapping):
        _add_finding(findings, path, "response schema must be an object")
        return

    if schema.get("$artifact") is True:
        schema = ARTIFACT_REF_SCHEMA

    one_of = schema.get("oneOf")
    if isinstance(one_of, list):
        matches = 0
        for option in one_of:
            trial: list[dict[str, Any]] = []
            _validate(option, value, path, trial)
            if not trial:
                matches += 1
        if matches != 1:
            _add_finding(findings, path, "value must match exactly one oneOf schema")
            return

    expected = schema.get("type")
    if expected is not None and not _type_matches(expected, value):
        _add_finding(findings, path, f"expected type {expected}")
        return

    enum = schema.get("enum")
    if isinstance(enum, list) and not any(_json_equal(value, option) for option in enum):
        _add_finding(findings, path, "value is not one of the allowed enum values")

    if isinstance(value, Mapping):
        required = schema.get("required")
        if isinstance(required, list):
            for name in required:
                if isinstance(name, str) and name not in value:
                    _add_finding(findings, _join_pointer(path, name), "is required")
        properties = schema.get("properties")
        if isinstance(properties, Mapping):
            for name, subschema in properties.items():
                if isinstance(name, str) and name in value:
                    _validate(subschema, value[name], _join_pointer(path, name), findings)

    if isinstance(value, list):
        items = schema.get("items")
        if isinstance(items, Mapping):
            for index, item in enumerate(value):
                _validate(items, item, _join_pointer(path, str(index)), findings)
        min_items = schema.get("minItems")
        if isinstance(min_items, int) and not isinstance(min_items, bool) and len(value) < min_items:
            _add_finding(findings, path, f"expected at least {min_items} items")
        max_items = schema.get("maxItems")
        if isinstance(max_items, int) and not isinstance(max_items, bool) and len(value) > max_items:
            _add_finding(findings, path, f"expected at most {max_items} items")

    pattern = schema.get("pattern")
    if isinstance(pattern, str) and isinstance(value, str):
        try:
            matched = re.search(pattern, value) is not None
        except re.error:
            _add_finding(findings, path, "response schema has an invalid pattern")
        else:
            if not matched:
                _add_finding(findings, path, "value does not match the required pattern")


def _type_matches(expected: Any, value: Any) -> bool:
    if isinstance(expected, list):
        return any(_type_matches(item, value) for item in expected)
    check = _TYPE_CHECKS.get(expected) if isinstance(expected, str) else None
    return True if check is None else check(value)


def _json_equal(left: Any, right: Any) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return isinstance(left, bool) and isinstance(right, bool) and left == right
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return left == right
    if isinstance(left, Mapping) and isinstance(right, Mapping):
        return left.keys() == right.keys() and all(
            _json_equal(left[key], right[key]) for key in left
        )
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(
            _json_equal(item, other) for item, other in zip(left, right)
        )
    return type(left) is type(right) and left == right


def _add_finding(findings: list[dict[str, Any]], path: str, message: str) -> None:
    findings.append(
        {
            "code": "ACTION_RESPONSE_INVALID",
            "path": path or "/",
            "message": message,
        }
    )


def _join_pointer(path: str, token: str) -> str:
    escaped = str(token).replace("~", "~0").replace("/", "~1")
    return f"/{escaped}" if path in ("", "/") else f"{path}/{escaped}"
