from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass, field
from threading import Lock, Thread
from typing import Any, Iterator, cast

from pydaograph import CStatus, GPipeline, StdFutureCStatus

from .actions import ActionBindingError, bind
from .events import WorkflowEventFactory
from .graph import GraphSpec, merge_graphs
from .loops import GRAPH_LOOP_TARGET, LoopPolicy, LoopPolicyBinding
from .params import SeededOutputs, WorkflowParam
from .pool import WorkflowPipelinePool
from .streaming import to_sse_payload
from .trace import TraceContext, TraceSink, TrackedSessionState
from .workflow_types import StepMeta, StepRunInput, StepRunOutput, step_output_text


@dataclass(slots=True)
class RunResult:
    """What one request saw of its run: the steps it completed and what the run waits for."""

    request_id: str
    status: str  # "completed", "awaiting_input" or "failed"
    new_steps: list[str]  # steps completed during this request, in order
    outputs: dict[str, StepRunOutput]  # every step completed so far
    states: dict[str, str]
    awaiting: StepMeta | None = None  # meta of the step the run waits on
    action: dict[str, Any] | None = None  # bound action instance of the awaited step
    error: str = ""
    code: int = 0
    failed_step: str = ""
    deltas: dict[str, list[str]] = field(default_factory=dict)
    loop_iterations: dict[str, int] = field(default_factory=dict)  # loop key -> passes


def _action_declaration(
    steps: Mapping[str, StepMeta],
    step_id: str,
) -> dict[str, Any] | None:
    """Return the ``ACTION`` declaration of ``step_id``, if it has one."""
    step = steps.get(step_id)
    if not step:
        return None
    action = step.get("action")
    return action if isinstance(action, dict) else None


class _Run:
    """One leased pipeline and its native asyncRun future, retained across requests."""

    def __init__(self) -> None:
        self.lock = Lock()
        self.lease = ExitStack()
        self.pipeline: GPipeline | None = None
        self.param: WorkflowParam | None = None
        self.future: StdFutureCStatus | None = None
        self.completion: Thread | None = None
        self.reported = 0
        self.event_cursor = 0
        self.ended = False

    def start(
        self,
        pool: WorkflowPipelinePool,
        request_id: str,
        inputs: dict[str, StepRunInput],
        steps: Mapping[str, StepMeta],
        *,
        seeded_outputs: SeededOutputs | None = None,
        trace_sink: TraceSink | None = None,
        workflow_id: str = "",
    ) -> None:
        self.pipeline, self.param = self.lease.enter_context(pool.lease())
        self.param.request_id = request_id
        self.param.reset_loop_progress()
        if trace_sink is not None:
            self.param.configure_trace(
                TraceContext(sink=trace_sink, workflow_id=workflow_id, trace_id=request_id)
            )
        elif isinstance(self.param.trace, TraceContext) and not isinstance(
            self.param.state, TrackedSessionState
        ):
            # A custom pool lease may attach the trace context before the run starts.
            self.param.configure_trace(self.param.trace)
        if seeded_outputs is not None:
            self.param.seed_outputs(seeded_outputs)
        for step_id, value in inputs.items():
            self.param.provide_input(
                step_id,
                value,
                action=_action_declaration(steps, step_id),
            )
        self.future = self.pipeline.asyncRun()
        # Native futures expose get()/wait(), not callbacks or done(). This watcher only reports completion.
        self.completion = Thread(target=self._finish, name=f"workflow-result-{request_id}", daemon=True)
        self.completion.start()

    def _finish(self) -> None:
        try:
            status = self.future.get()
        except Exception as exc:
            status = CStatus(-1, f"pipeline run failed: {exc}")
        self.param.finish(status)

    def _ensure_bound_action(
        self,
        steps: Mapping[str, StepMeta],
        context: Mapping[str, Any] | None,
    ) -> None:
        """Bind the awaited step's ``ACTION`` once so results and events can carry it.

        Binding stays out of ``StepMeta``: that mapping is shared by every run, and
        writing one request's ``action_id`` into it would leak across runs.
        """
        param = self.param
        if param.finished or param.failure is not None:
            return
        awaiting = param.awaiting
        if not awaiting:
            return
        step_id = awaiting[0]
        template = _action_declaration(steps, step_id)
        if template is None:
            return
        state = param.actions.get(step_id)
        if state is not None and "arguments" in state:
            return
        attempt = 1 if state is None else int(state.get("attempt", 1))
        try:
            bound = bind(
                template,
                inputs=param.inputs,
                outputs=param.outputs,
                step_id=step_id,
                request_id=param.request_id,
                attempt=attempt,
                context=context,
            )
        except ActionBindingError as exc:
            param.fail(step_id, f"step {step_id} failed: {exc}")
            return
        if state is None:
            param.actions[step_id] = bound
            return
        for key, value in bound.items():
            state.setdefault(key, value)

    def result(
        self,
        steps: dict[str, StepMeta],
        context: Mapping[str, Any] | None = None,
    ) -> RunResult:
        """Observe reported pauses or native completion; never invoke the wait function."""
        param = self.param
        with param.condition:
            param.condition.wait_for(param.is_settled)
            self._ensure_bound_action(steps, context)
            failure = param.failure
            if failure is None and param.finished and not param.run_status.isOK():
                failure = param.run_status
            awaiting = param.awaiting if not param.finished and failure is None else []
            step_id = awaiting[0] if awaiting else ""
            result = RunResult(
                request_id=param.request_id,
                status="failed" if failure is not None else "awaiting_input" if awaiting else "completed",
                new_steps=param.completed[self.reported:],
                outputs=dict(param.outputs),
                states=dict(param.states),
                awaiting=steps.get(step_id, {"id": step_id, "dependencies": []}) if awaiting else None,
                action=param.actions.get(step_id) if awaiting else None,
                error=failure.getInfo() if failure is not None else "",
                code=failure.getCode() if failure is not None else 0,
                failed_step=param.failed_step,
                deltas=dict(param.streamed_text_deltas),
                loop_iterations=dict(param.loop_iterations),
            )
            self.reported = len(param.completed)
            self.event_cursor = len(param.events)
            return result

    def end(self) -> None:
        """Cancel the pipeline if it still runs, then hand it back to the pool."""
        self.ended = True
        # A cancel before native execution starts is reset; repeat until its future has completed.
        while self.completion is not None and self.completion.is_alive():
            if not self.param.finished:
                self.pipeline.cancel()
            self.completion.join(0.05)
        self.lease.close()


class WorkflowEngine:
    """Runs the steps of one graph config on pipelines leased from a shared pool.

    A run is identified by its ``request_id``. The first ``run`` with an id leases a pipeline
    and calls ``asyncRun()`` once. Subclasses explicitly install ``setWaitFunc(wait_function)``;
    the native graph pauses while that function returns False. The engine only observes
    states reported through WorkflowParam, posts input, and collects native completion.
    Callbacks that do not report a pause simply keep this call open until the graph finishes.

    ``steps_meta`` is optional. It supplies step titles/prompts for events and dependency
    information used to detect terminal steps. Empty metadata still runs normally, but step
    cards contain only ids and ``isFinal`` is never set.

    ``graph`` retains the :class:`GraphSpec` this engine was built from. It is required for
    :meth:`merge`; use :meth:`from_graph_spec` to create a mergeable engine. ``owns_pool``
    marks a pool created by the engine, which :meth:`close` releases with the engine.

    ``trace_sink`` optionally receives one ``StepTraceEvent`` per step execution through the
    per-run trace context on ``WorkflowParam``. It defaults to ``None``: tracing stays off
    and node behavior is unchanged. ``run`` and ``events`` accept ``seeded_outputs`` on a
    fresh run to skip recorded upstream steps and execute only their downstream subgraph.
    """

    def __init__(
        self,
        *,
        graph_config_id: str,
        steps_meta: Sequence[StepMeta] | None = None,
        pool: WorkflowPipelinePool,
        graph: GraphSpec | None = None,
        owns_pool: bool = False,
        trace_sink: TraceSink | None = None,
    ) -> None:
        if trace_sink is not None and not callable(getattr(trace_sink, "record_step", None)):
            raise TypeError("trace_sink must provide a record_step(event) method")
        self.graph_config_id = graph_config_id
        self.pool = pool
        self.graph = graph
        self._owns_pool = owns_pool
        self.trace_sink: TraceSink | None = trace_sink
        self.steps_meta = self._normalize_steps_meta(steps_meta or [])
        self._step_map: dict[str, StepMeta] = {step["id"]: step for step in self.steps_meta}
        self._events = WorkflowEventFactory()

        self._loop_bindings: dict[str, LoopPolicyBinding] = dict(
            graph.loop_bindings if graph else {}
        )
        self.loop_key = graph.loop_key if graph else GRAPH_LOOP_TARGET

        self._lock = Lock()  # guards _runs; each run has its own lock for its requests
        self._runs: dict[str, _Run] = {}

    @classmethod
    def from_graph_spec(
        cls,
        graph: GraphSpec,
        *,
        graph_config_id: str,
        size: int = 1,
    ) -> WorkflowEngine:
        """Build an engine and its own pipeline pool from ``graph``.

        The spec remains available on :attr:`graph`, so the engine can later be
        merged with :meth:`merge`. The engine owns the pool it creates: calling
        :meth:`close` without a ``request_id`` closes that pool too.
        """
        pool = WorkflowPipelinePool(
            pipeline_json=graph.pipeline_json,
            node_classes=graph.node_classes,
            size=size,
        )
        try:
            return cls(
                graph_config_id=graph_config_id,
                steps_meta=graph.steps_meta,
                pool=pool,
                graph=graph,
                owns_pool=True,
            )
        except BaseException:
            pool.close()
            raise

    @classmethod
    def merge(
        cls,
        left: WorkflowEngine,
        right: WorkflowEngine,
        *,
        bridges: Mapping[str, Sequence[str]] | None = None,
        rename: Callable[[str, str], str] | None = None,
        loops: Mapping[str, int] | None = None,
        loop_policies: Mapping[str, LoopPolicy] | None = None,
        graph_config_id: str | None = None,
        size: int | None = None,
    ) -> WorkflowEngine:
        """Merge two graph-backed engines into a new engine and pool.

        Both engines must retain a :class:`GraphSpec`: build them with
        :meth:`from_graph_spec` or pass ``graph=...``. The merged engine gets a
        fresh pool built from the merged spec; the source engines and their pools
        are left unchanged. ``size`` defaults to the larger source pool size.

        ``loop_bindings`` are taken from each engine before merging, so policies
        redefined through :meth:`set_loop_policy` are carried into the merged
        engine. ``loop_policies`` overrides the merged policies by final loop
        key. Source engines remain independent.

        The returned engine owns its pool, so ``merged.close()`` without a
        ``request_id`` closes both its runs and that pool.
        """
        if left.graph is None or right.graph is None:
            raise ValueError(
                "WorkflowEngine.merge requires engines created from a GraphSpec; "
                "use WorkflowEngine.from_graph_spec(...) or pass graph=<GraphSpec>"
            )
        merged_graph = merge_graphs(
            left.graph,
            right.graph,
            bridges=bridges,
            rename=rename,
            loops=loops,
            loop_policies=loop_policies,
            loop_bindings={
                "left": left._loop_bindings,
                "right": right._loop_bindings,
            },
        )
        merged_id = (
            graph_config_id
            if graph_config_id is not None
            else f"{left.graph_config_id}+{right.graph_config_id}"
        )
        merged_size = size if size is not None else max(left.pool.size, right.pool.size)
        return cls.from_graph_spec(
            merged_graph,
            graph_config_id=merged_id,
            size=merged_size,
        )

    def step_loop_key(self, step_id: str) -> str:
        """Return the loop key used by a step node."""
        return step_id

    def graph_loop_key(self) -> str:
        """Return the loop key used by this engine's graph-level loop."""
        return self.loop_key

    def loop_policy(self, target: str) -> LoopPolicy | None:
        """Current policy bound to ``target``, or ``None``."""
        binding = self._loop_bindings.get(target)
        return None if binding is None else binding.snapshot()[0]

    def set_loop_policy(
        self,
        target: str,
        policy: LoopPolicy | None,
        *,
        reset_progress: bool = True,
    ) -> None:
        """Redefine a loop policy for all pipelines built from this engine.

        The pipeline elements hold the same binding objects, so this takes
        effect on the next ``isHold`` evaluation. ``None`` disables the loop.
        """
        binding = self._loop_bindings.get(target)
        if binding is None:
            raise KeyError(f"no loop policy binding for target {target!r}")
        binding.set(policy, reset_progress=reset_progress)

    def _normalize_steps_meta(self, steps_meta: Sequence[StepMeta]) -> list[StepMeta]:
        normalized_steps: list[StepMeta] = []
        for raw_step in steps_meta:
            if not isinstance(raw_step, dict):
                continue

            step = cast(StepMeta, dict(raw_step))
            step_id = str(step.get("id", "")).strip()
            if not step_id:
                continue

            dependencies_raw = step.get("dependencies") or []
            if isinstance(dependencies_raw, (str, bytes)):
                dependencies_raw = [dependencies_raw]
            if not isinstance(dependencies_raw, list):
                dependencies_raw = []

            step["id"] = step_id
            step["dependencies"] = [str(dep).strip() for dep in dependencies_raw if str(dep).strip()]
            normalized_steps.append(step)

        return normalized_steps

    def _terminal_step_ids(self) -> set[str]:
        parents = {dep for step in self.steps_meta for dep in step["dependencies"]}
        return {step["id"] for step in self.steps_meta if step["id"] not in parents}

    def awaiting_input(self, request_id: str) -> str | None:
        """Step the run of this request id waits on, if any."""
        with self._lock:
            run = self._runs.get(request_id)
        if run and run.param:
            with run.param.condition:
                return next(iter(run.param.awaiting), None)
        return None

    def awaiting_action(self, request_id: str) -> dict[str, Any] | None:
        """Bound action instance the run of this request id waits on, if it declares one."""
        with self._lock:
            run = self._runs.get(request_id)
        if run and run.param:
            with run.param.condition:
                step_id = next(iter(run.param.awaiting), None)
                if step_id is None:
                    return None
                action = run.param.actions.get(step_id)
                return dict(action) if action is not None else None
        return None

    def _action_context(self) -> dict[str, Any]:
        """Run-context values for ``workflow.*`` and ``session.*`` argument references."""
        return {"workflow.id": self.graph_config_id, "session.id": self.graph_config_id}

    def run(
        self,
        request_id: str,
        inputs: dict[str, StepRunInput] | None = None,
        *,
        resume: bool = False,
        seeded_outputs: SeededOutputs | None = None,
    ) -> RunResult:
        """Start the run of ``request_id``, or continue it, feeding ``inputs`` by step id.

        With ``resume`` a run must already exist, otherwise ``LookupError`` is raised.
        A user wait function reports ``awaiting_input`` through ``param.set_state`` if this
        call should return while paused. Inputs are not validated or interpreted here.

        ``seeded_outputs`` maps step ids to recorded outputs for a fresh run: those
        steps are treated as already complete, so only their downstream subgraph
        executes. Passing it for an existing run raises ``ValueError``.
        """
        while True:
            with self._lock:
                run = self._runs.get(request_id)
                if run is None:
                    if resume:
                        raise LookupError(f"no run exists for request {request_id}")
                    run = self._runs[request_id] = _Run()
            # A full pool may block this request, but never holds the global registry lock.
            with run.lock:
                if run.ended:
                    continue
                if run.future is not None and seeded_outputs is not None:
                    raise ValueError("seeded_outputs can only be provided when a run starts")
                try:
                    if run.future is None:
                        run.start(
                            self.pool,
                            request_id,
                            inputs or {},
                            self._step_map,
                            seeded_outputs=seeded_outputs,
                            trace_sink=self.trace_sink,
                            workflow_id=self.graph_config_id,
                        )
                    else:
                        for step_id, value in (inputs or {}).items():
                            run.param.provide_input(
                                step_id,
                                value,
                                action=_action_declaration(self._step_map, step_id),
                            )
                    result = run.result(self._step_map, self._action_context())
                except BaseException:
                    self._drop(request_id, run)
                    raise
                if result.status != "awaiting_input":
                    self._drop(request_id, run)
                return result

    def answer(self, request_id: str, user_input: StepRunInput) -> RunResult:
        """Continue the run waiting on ``request_id`` with the user's input for its waiting step."""
        step_id = self.awaiting_input(request_id)
        if step_id is None:
            raise LookupError(f"no run is waiting for request {request_id}")
        return self.run(request_id, {step_id: user_input}, resume=True)

    def events(
        self,
        request_id: str,
        inputs: dict[str, StepRunInput] | None = None,
        *,
        resume: bool = False,
        seeded_outputs: SeededOutputs | None = None,
    ) -> Iterator[str]:
        """``run`` as a live stream of AG-UI events (server-sent event payloads).

        Step start, card, and finish events are yielded incrementally as each step
        executes on the native pipeline rather than buffered until the graph settles.
        ``seeded_outputs`` follows the same start-only rule as :meth:`run`.
        """
        yield to_sse_payload(self._events.start_event(self.graph_config_id, request_id))
        while True:
            with self._lock:
                run = self._runs.get(request_id)
                if run is None:
                    if resume:
                        raise LookupError(f"no run exists for request {request_id}")
                    run = self._runs[request_id] = _Run()
            with run.lock:
                if run.ended:
                    continue
                if run.future is not None and seeded_outputs is not None:
                    raise ValueError("seeded_outputs can only be provided when a run starts")
                started_steps: set[str] = set()
                terminal_ids = self._terminal_step_ids()
                result: RunResult | None = None
                try:
                    if run.future is None:
                        run.start(
                            self.pool,
                            request_id,
                            inputs or {},
                            self._step_map,
                            seeded_outputs=seeded_outputs,
                            trace_sink=self.trace_sink,
                            workflow_id=self.graph_config_id,
                        )
                    else:
                        for step_id, value in (inputs or {}).items():
                            run.param.provide_input(
                                step_id,
                                value,
                                action=_action_declaration(self._step_map, step_id),
                            )
                    param = run.param
                    while True:
                        with param.condition:
                            param.condition.wait_for(
                                lambda: len(param.events) > run.event_cursor or param.is_settled()
                            )
                            batch = param.events[run.event_cursor :]
                            run.event_cursor = len(param.events)
                            settled = param.is_settled()
                            deltas_snapshot = {
                                key: list(val) for key, val in param.streamed_text_deltas.items()
                            }
                        for kind, step_id, payload in batch:
                            if kind == "started":
                                if step_id not in started_steps:
                                    started_steps.add(step_id)
                                    yield to_sse_payload(
                                        self._events.step_started_event(step_name=step_id)
                                    )
                            elif kind == "completed":
                                output, state = payload
                                if step_id not in started_steps:
                                    yield to_sse_payload(
                                        self._events.step_started_event(step_name=step_id)
                                    )
                                started_steps.discard(step_id)
                                for event in self._events.message_events(
                                    content=step_output_text(output),
                                    deltas=deltas_snapshot.get(step_id),
                                ):
                                    yield to_sse_payload(event)
                                yield to_sse_payload(
                                    self._events.step_card_event(
                                        step=self._step_map.get(
                                            step_id, {"id": step_id, "dependencies": []}
                                        ),
                                        output=output,
                                        state=state,
                                        unlocked=True,
                                        is_final=(step_id in terminal_ids),
                                    )
                                )
                                yield to_sse_payload(
                                    self._events.step_finished_event(step_name=step_id)
                                )
                        if settled:
                            result = run.result(self._step_map, self._action_context())
                            break
                except BaseException:
                    self._drop(request_id, run)
                    raise
                if result.status != "awaiting_input":
                    self._drop(request_id, run)
                if result.awaiting is not None:
                    yield to_sse_payload(
                        self._events.input_required_event(
                            step=result.awaiting,
                            action=result.action,
                        )
                    )
                if result.status == "failed":
                    yield to_sse_payload(
                        self._events.error_event(message=result.error, code=str(result.code))
                    )
                yield to_sse_payload(
                    self._events.finish_event(
                        self.graph_config_id,
                        request_id,
                        result=self._finish_payload(result),
                    )
                )
                return

    def close(self, request_id: str | None = None) -> None:
        """Abandon runs that wait for input (one request id, or all) and return their pipelines.

        When ``request_id`` is ``None`` and this engine owns its pool, the pool is
        closed too after its leases are released.
        """
        with self._lock:
            runs = [(rid, run) for rid, run in self._runs.items() if request_id in (None, rid)]
        # Runs that already hold a pipeline go first: one still waiting for a pipeline needs them freed.
        for rid, run in sorted(runs, key=lambda item: item[1].future is None):
            # An unreported native gate keeps run() inside its lock. Cancel before waiting for it.
            while not run.lock.acquire(timeout=0.05):
                if not run.ended and run.pipeline is not None:
                    run.pipeline.cancel()
            try:
                self._drop(rid, run)
            finally:
                run.lock.release()

        if request_id is None and self._owns_pool:
            self.pool.close()
            self._owns_pool = False

    def _drop(self, request_id: str, run: _Run) -> None:
        run.end()
        with self._lock:
            if self._runs.get(request_id) is run:
                del self._runs[request_id]

    def _step_events(self, result: RunResult) -> Iterator[str]:
        terminal_ids = self._terminal_step_ids()
        for step_id in result.new_steps:
            output = result.outputs[step_id]
            yield to_sse_payload(self._events.step_started_event(step_name=step_id))
            for event in self._events.message_events(
                content=step_output_text(output),
                deltas=result.deltas.get(step_id),
            ):
                yield to_sse_payload(event)
            yield to_sse_payload(
                self._events.step_card_event(
                    step=self._step_map.get(step_id, {"id": step_id, "dependencies": []}),
                    output=output,
                    state=result.states.get(step_id, "completed"),
                    unlocked=True,
                    is_final=(step_id in terminal_ids),
                )
            )
            yield to_sse_payload(self._events.step_finished_event(step_name=step_id))

    def _finish_payload(self, result: RunResult) -> dict[str, Any]:
        if result.status == "failed":
            return {"ok": False, "stepId": result.failed_step}

        last_step_id = result.new_steps[-1] if result.new_steps else ""
        payload: dict[str, Any] = {
            "ok": True,
            "stepId": last_step_id,
            "isFinal": last_step_id in self._terminal_step_ids(),
            "completedSteps": list(result.outputs),
        }
        if payload["isFinal"]:
            payload["final"] = result.outputs[last_step_id].derived
        if result.action is not None:
            payload["action"] = result.action
        if result.awaiting is not None:
            payload["awaitingInput"] = result.awaiting["id"]  # old key kept
        return payload
