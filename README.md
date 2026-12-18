# ag-ui-workflow

`ag-ui-workflow` provides workflow runtime components for AG UI pipelines.

## Requirements

- Python 3.10 or newer
- `git`
- `pip`, `uv`, or Poetry
- A working C++ build toolchain because `pydaograph` is installed from source

On macOS, install Xcode Command Line Tools first:

```bash
xcode-select --install
```

## Install

### pip

Install from a local checkout:

```bash
python3.10 -m pip install .
```

### uv

Install from a local checkout:

```bash
uv venv .venv
source .venv/bin/activate
uv pip install .
```

### Poetry

Add the local checkout to an existing Poetry project:

```bash
poetry add /absolute/path/to/ag_ui_worflow
```

If you want to install from inside this checkout using Poetry's environment:

```bash
poetry env use python3.10
poetry run pip install .
```

Poetry 2.x is recommended.

## Quick Check

```python
from ag_ui_workflow import WorkflowEngine, WorkflowPipelinePool
```

## Usage

A `WorkflowPipelinePool` holds a fixed number of pipelines and hands them out one run at a
time. Build it once per process from node classes (listed after their dependencies), a graph
JSON string with its explicit class map (`pipeline_json=` and `node_classes=`), or ready-made
`pipelines=`, and share it between engines:

```python
nodes = [AskNameNode, GreetNode]
pool = WorkflowPipelinePool(nodes=nodes, size=4)
engine = WorkflowEngine(graph_config_id="demo", steps_meta=[n.step_meta() for n in nodes], pool=pool)
```

For an existing graph configuration, pass its JSON content and a mapping from
**JSON node names** to Python classes (or zero-argument factories):

```python
import json

graph_json = json.dumps({
    "nodes": [
        {"name": "ask_name"},
        {"name": "greet", "depends": ["ask_name"]},
    ]
})
node_classes = {"ask_name": AskNameNode, "greet": GreetNode}
pool = WorkflowPipelinePool(pipeline_json=graph_json, node_classes=node_classes, size=4)
```

This calls `GPipeline.buildFromJsonStr(graph_json, node_classes)` for each pooled
pipeline. Every constructor must return a fresh `GElement`; use a factory such as
`lambda: ConfiguredNode(config)` when arguments are needed. Native pydaograph retains
the Python instances and their overrides. **Global node registration is not supported**:
do not use `pydaograph.register`, `register_class`, or `GElement.registerClass` for workflow
nodes. Workflow base nodes have no registry `clone()` hooks.
The map is keyed by `name`, not `type`; JSON `type` is optional and ignored.
`pipeline_json=` without `node_classes=` raises `ValueError` before allocating pipelines.
An explicit empty map is valid only for an empty graph; every declared node needs a map
entry, with no fallback to a global registry. `nodes=` constructs the supplied classes
directly; `registerGElement` attaches instances to that pipeline, not to a global registry.

To ship a new graph without interrupting running requests, call `pool.reload(...)` with the
same sources as the constructor (`pipeline_json=` and `node_classes=`, `nodes=` or `pipelines=`):

```python
pool.reload(pipeline_json=new_graph_json, node_classes=new_node_classes)
```

The new pipelines are built first, so a failed build leaves the current graph serving. Leases
already out, including runs paused for input, finish on the graph they started on, which is
destroyed with its last lease. New and queued requests use the new graph. An engine needs no
change when step ids, dependencies and metadata stay the same.

To combine two graph definitions, merge them before building a pipeline. pydaograph has no
runtime pipeline merge: elements belong to one pipeline and cannot be moved. `GraphSpec`
wraps one graph's JSON nodes, class map and optional `steps_meta`; `merge_graphs` rewrites
names and dependencies, validates that the result is acyclic, and adds `bridges` from a
right-side node to the left-side nodes it must wait for:

```python
from ag_ui_workflow import GraphSpec, merge_graphs

left = GraphSpec.from_json(left_json, left_classes, steps_meta=left_meta)
right = GraphSpec.from_json(right_json, right_classes, steps_meta=right_meta)

merged = merge_graphs(left, right, bridges={"right_entry": ["left_exit"]})
pool.reload_graph(merged)  # or pool.reload(pipeline_json=merged.pipeline_json,
                           #                 node_classes=merged.node_classes)
engine = WorkflowEngine(graph_config_id="merged", steps_meta=merged.steps_meta, pool=pool)
```

If both graphs reuse node names, pass `rename=lambda side, name: f"{side}:{name}"`.
A renamed `WorkflowStepNode` must also change its class-level identity, and bridge
dependencies must be visible to `param.can_run(...)`: create a subclass with
`rebind_step_class(cls, step_id="new", dependencies=[...])`. Names must stay unique,
and every node needs a factory because the JSON builder constructs each element fresh.

Set `loop` on a `GraphSpec`, or override it at merge time, to repeat one side:

```python
left = GraphSpec.from_json(left_json, left_classes, steps_meta=left_meta, loop=3)
merged = merge_graphs(left, right, bridges={"right_entry": ["left_exit"]})

# equivalent per-merge override
merged = merge_graphs(left, right, bridges={"right_entry": ["left_exit"]},
                      loops={"left": 3})
```

A looped side is materialized as one native `GRegion` node with a group loop, so its
whole internal DAG runs N times. Bridges involving a looped side attach to the wrapper
node, at group granularity. `GRegion` is used instead of `GCluster` because it preserves
dependency order on every pass. `WorkflowStepNode` subclasses inside a looped side must
set `REPEATABLE = True`; they then rerun and overwrite their output each pass. Custom wait
functions should call `param.can_run(..., repeat=self.REPEATABLE)`.

For a conditional loop, bind a `LoopPolicy` to a step id or to the graph's `loop_key`
instead of using a fixed `loop` count. The native `isHold` hook evaluates the policy
after each pass; `stop_when` returning `True` ends the loop, and `max_iterations` is a
hard cap:

```python
from ag_ui_workflow import LoopPolicy

spec = GraphSpec.from_json(
    graph_json,
    node_classes,
    steps_meta=steps_meta,
    loop_policies={
        "refine": LoopPolicy(
            max_iterations=6,
            stop_when=lambda ctx: ctx.state.get("done", False),
        ),
        # graph-level policy (materialized as WorkflowLoopRegion)
        "review_graph": LoopPolicy(
            max_iterations=4,
            stop_when=lambda ctx: ctx.state.get("approved", False),
        ),
    },
    loop_key="review_graph",
)

engine = WorkflowEngine.from_graph_spec(spec, graph_config_id="review")
engine.set_loop_policy(
    "refine",
    LoopPolicy(max_iterations=10, stop_when=lambda ctx: ctx.state.get("done", False)),
)
```

A step loop requires `REPEATABLE = True`. A graph-level policy requires native
`loop=1` and is mutually exclusive with `loop > 1`. The engine updates the same
`LoopPolicyBinding` held by the nodes/regions, so redefinition takes effect on the next
`isHold` evaluation without rebuilding the pipeline. `RunResult.loop_iterations` reports
the current per-target iteration counts. `WorkflowEngine.merge` carries the current
bindings from both source engines into the merged engine.

`GraphSpec.steps_meta` and `WorkflowEngine.steps_meta` use the `StepMeta` contract:
`id` and `dependencies` are required; `title`, `prompt`, `repeatable`, and descriptor
fields are optional. `WorkflowStepNode.step_meta()` is a convenience that also includes
the descriptor document, but minimal metadata such as
`{"id": "step", "dependencies": []}` is valid. `WorkflowEngine` may be constructed without
metadata; runs still work, but step cards contain only ids and `isFinal` is not set.

`WorkflowEngine` can also merge two graph-backed engines. Build each engine with
`from_graph_spec`, then call `WorkflowEngine.merge`:

```python
left_engine = WorkflowEngine.from_graph_spec(left, graph_config_id="left", size=2)
right_engine = WorkflowEngine.from_graph_spec(right, graph_config_id="right", size=2)

merged_engine = WorkflowEngine.merge(
    left_engine,
    right_engine,
    bridges={"right_entry": ["left_exit"]},
)

merged_engine.close()   # merged engine owns the pool it created
left_engine.close()     # source engines own their pools too
right_engine.close()
```

Merging requires both engines to retain a `GraphSpec` (`from_graph_spec(...)` or
`graph=<GraphSpec>`). It builds a fresh pool from the merged spec; source engines and
their pools are unchanged. `size` defaults to the larger source pool size, and
`graph_config_id` defaults to `"left+right"`. Engines created by `from_graph_spec` or
`merge` own their pools, so `close()` with no request id closes the pool as well.

For workflow node subclasses, JSON `name` must match `STEP_ID`, and JSON `depends`
should match `DEPENDENCIES` for ordinary output-producing dependencies.
JSON declaration order need not be topological. Optional `loop` on a JSON node controls
native run repetitions; a `WorkflowStepNode` only accepts re-entry when `REPEATABLE = True`.
Native condition groups need
`meta_type: "GCondition"` and a mapped `GCondition` subclass; branch nodes list the
condition's name in `depends`, in branch-selection order.

Condition edges need extra care: `DEPENDENCIES` lists required **workflow outputs**,
whereas JSON `depends` controls native scheduling. A plain `GCondition` does not record
a workflow output. Branches should require only upstream outputs that actually exist,
unless the custom condition explicitly records its own output. A merge can list both
branches in JSON `depends` (pydaograph promotes them to the owning condition), but must
not require both alternative outputs in `DEPENDENCIES`; consume the selected branch's
output in its implementation instead.

A run is identified by its `request_id`. `engine.run(request_id)` leases a pipeline and
calls native `asyncRun()` once. The engine retains that future and lease across requests;
a completion watcher collects its final status. It does not install, wrap, or invoke wait
functions. A subclass registers its own `setWaitFunc` callback: returning `False` pauses
native execution before the node runs, and `True` releases it.

Base step, file, and condition nodes install **no** wait callback.
`INPUT_REQUIRED` is UI metadata only. If a subclass needs to wait, define a
`wait_function(self) -> bool` method inside the subclass and register it with
`self.setWaitFunc(self.wait_function)`. To make the engine
return a `RunResult` while paused, report `"awaiting_input"` through `param.set_state`;
report `"running"` when released. Without pause reporting, the engine call stays open
until native completion, which supports ordinary event/breakpoint callbacks.

```python
result = engine.run("req-1")                # starts the run; status "awaiting_input"
print(result.awaiting["prompt"])            # what the run asks for
result = engine.answer("req-1", "Ada")      # same run goes on; status "completed"
print(result.new_steps, result.outputs)     # steps finished by this call, and all outputs
```

`answer` gives the input to the step the run waits on and raises `LookupError` when no run
waits for that id, so it never starts a new run. `run(request_id, {step_id: input})` feeds
inputs by step id (also before a step is reached), and a finished run is forgotten, so its id
starts a fresh run. `engine.events(...)` takes the same arguments and yields AG-UI events: an
`input_required` custom event where the run waits, then `RUN_FINISHED`.

Define the native wait function inside the subclass, not in the engine:

```python
from ag_ui_workflow import StepRunOutput, WorkflowStepNode


class AskNameNode(WorkflowStepNode):
    STEP_ID = "ask_name"
    TITLE = "Ask Name"
    PROMPT = "What is your name?"

    def __init__(self):
        super().__init__()
        self.setWaitFunc(self.wait_function)

    def wait_function(self) -> bool:
        param = self.get_workflow_param()
        with param.condition:
            if not param.can_run(self.STEP_ID, self.DEPENDENCIES):
                return True
            name = param.inputs.get(self.STEP_ID)
            ready = isinstance(name, str) and bool(name.strip())
            if ready:
                param.inputs[self.STEP_ID] = name.strip()
            param.set_state(self.STEP_ID, "running" if ready else "awaiting_input")
            return ready

    def process_input(self, user_input, dependency_results, session_state):
        return StepRunOutput(card={"summary": user_input}, derived={"name": user_input})
```

The bound method is a non-blocking `() -> bool` callback polled by pydaograph. Pass
`self.wait_function`, not `self.wait_function()`, to `setWaitFunc`.
Input acquisition, validation, and release conditions are entirely user-defined: read posted
input, a queue, or a `threading.Event`. Call the base node's `self.get_workflow_param()` inside the
callback, after the pool attaches it. Protect input/state access with `param.condition`.
Return `True` for skipped nodes so failed dependencies do not leave a gate waiting forever.
Reset event-based gates for each run or store them in `param.state`, because pooled nodes
are reused. The engine never reruns completed steps to resume a paused graph.

The [console example](tests/debug_engine.py) collects input outside the engine and forwards
it with `answer()`. The [FastAPI example](tests/debug_engine_server.py) uses one global
engine and two POST endpoints; the [client](tests/debug_engine_client.py) supplies input
with the same `requestId`.

A waiting run keeps its pipeline, so give the pool enough pipelines for the runs that can
wait at once. `engine.close(request_id)` (or `engine.close()` for all) cancels waiting runs
natively and returns their pipelines; close the engine before the pool.

Nodes read and write run data with `self.get_workflow_param()`: `inputs` (user input per
step), `outputs`, `cards`, `states`, `state` and `streamed_text_deltas`. They skip themselves
when an upstream step did not finish.

## File bytes

`WorkflowFileNode` is an abstract file-mapping input node. Implement
`process_input(files, dependency_results, session_state)` and return a `StepRunOutput`.
The base accepts a non-empty `dict[str, bytes | bytearray]` mapping file names to binary
payloads (normalizing `bytearray` values to `bytes`), records the output, and reports
errors. It does not install a wait function, parse upload formats, read paths, or
choose/save to a local or remote storage backend.

```python
from ag_ui_workflow import StepRunOutput, WorkflowEngine, WorkflowFileNode, WorkflowPipelinePool


class FileInfoNode(WorkflowFileNode):
    STEP_ID = "file"
    TITLE = "Receive files"

    def process_input(self, files, dependency_results, session_state):
        session_state["files"] = files
        total_bytes = sum(len(data) for data in files.values())
        return StepRunOutput(
            card={"summary": f"Received {len(files)} file(s) ({total_bytes} bytes)."},
            derived={"fileNames": list(files), "byteSize": total_bytes},
        )


with WorkflowPipelinePool(nodes=[FileInfoNode]) as pool:
    engine = WorkflowEngine(graph_config_id="file-demo", steps_meta=[FileInfoNode.step_meta()], pool=pool)
    try:
        result = engine.run("file-1", {"file": {"image.png": b"\x00\xff\x89PNG"}})
        print(result.outputs["file"].derived["byteSize"])
    finally:
        engine.close()
```

For interactive uploads, register a subclass-bound `wait_function` as described above;
post a `{file_name: file_bytes}` mapping with `answer(request_id, files)` once it reports
`"awaiting_input"`. Decode base64/JSON, read paths, or acquire bytes from a queue in that
callback or in the caller, assigning the `dict[str, bytes]` mapping to
`param.inputs[STEP_ID]` before returning `True`.
See the [file-node descriptor example](nodes/file_node/descriptor_prompt.md).
Empty `b""` file contents are valid; content/size validation belongs to the subclass.
Without a wait callback, missing input, an empty dict `{}`, blank/non-string file names,
or nonbinary values fail rather than waiting automatically.

Previous `save_files` and `build_step_output` overrides must be replaced with
`process_input`; automatic storage and upload parsing have been removed. Keep binary
data in `session_state` when later nodes need it, and return JSON-serializable card/derived
metadata for AG-UI events. No global node registration or cloning is supported.

## Step trace and seeded replay

`ag_ui_workflow` exposes two opt-in observation/replay hooks for external diagnosis and
evaluation. Neither changes AG-UI SSE events.

### TraceSink

Set `trace_sink` on a `WorkflowEngine` (or pass it to the constructor) to receive one
`StepTraceEvent` per step execution. Probe the capability with
`from ag_ui_workflow import TRACE_PROTOCOL_VERSION` (an older engine has no such export);
without a sink, no trace context is attached and `param.state` stays a plain `dict`.

```python
from ag_ui_workflow import TRACE_PROTOCOL_VERSION, WorkflowEngine

assert TRACE_PROTOCOL_VERSION >= 1  # 0 or ImportError means the engine predates traces


class JsonlSink:
    def record_step(self, event):
        print(event.to_dict())


engine = WorkflowEngine(
    graph_config_id="demo",
    steps_meta=[node.step_meta() for node in nodes],
    pool=pool,
    trace_sink=JsonlSink(),
)
result = engine.run("req-1")
```

A `StepTraceEvent` records the workflow/run/step ids, normalized input and digest,
dependency outputs with digests, `StepRunOutput.card`/`derived` and digest, status
(`completed`, `failed` or `seeded`), exception type/message/traceback, timing
(`started_at`, `finished_at`, `duration_ms`), loop/attempt counters, and
`session_state` key access. `event.to_dict()` returns a JSON-serializable payload where
binary values become `{"$bytes": {"sha256": ..., "size": ...}}` references; use the live
`event.input`, `event.dependencies` and `event.output` for blob storage. Sinks may be
called from concurrent step threads and their errors are ignored so tracing never fails a
run.

When tracing is enabled, `param.state` is upgraded to a `TrackedSessionState` (a `dict`
subclass) that reports top-level key reads, writes, deletes and before/after key sets for
the active step. Mutations inside nested values are not tracked separately; the parent
key is reported as read.

### Seeded outputs / downstream replay

Pass `seeded_outputs` to `engine.run(...)` or `engine.events(...)` to start a run with
recorded upstream outputs already complete:

```python
from ag_ui_workflow import StepRunOutput

recorded = StepRunOutput(card={"summary": "recorded"}, derived={"value": 7})
# or: {"source": {"card": {...}, "derived": {...}}}
result = engine.run("replay-1", seeded_outputs={"source": recorded})
```

Seeded steps satisfy dependency checks and are visible in `result.outputs` and
`result.states` (with their cards in `param.cards`), but their nodes never execute (even
when `REPEATABLE = True`), they are not appended to `result.new_steps`, and only their
downstream subgraph runs. With tracing on, each seeded step emits a `seeded` trace
event. `seeded_outputs` is only valid when starting a run; passing it for an existing
run raises `ValueError`. `WorkflowParam.seed_outputs(...)` provides the same mechanism
inside a leased pipeline (for example in a pool subclass).

## License

Apache License 2.0. See [LICENSE](LICENSE).