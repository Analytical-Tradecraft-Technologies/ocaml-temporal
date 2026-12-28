# Public API map

The supported OCaml API is the wrapped `Temporal` library. The source of truth
for its module list is [`lib/public/temporal.ml`](../../lib/public/temporal.ml):
that file is an explicit allow-list, not an automatic export of every
implementation file in `lib/public/`. The map below groups the same modules by
where application code normally uses them.

## Choose a module by execution context

| Context | Modules | Use them for |
| --- | --- | --- |
| Workflow code | `Temporal.Workflow`, `Temporal.Activity`, `Temporal.Child_workflow`, `Temporal.Future`, `Temporal.Condition`, `Temporal.Scope`, `Temporal.Workflow_context`, `Temporal.Time`, `Temporal.Duration` | Defining deterministic work, making replay-safe time and pseudo-random choices, scheduling Temporal operations, waiting for results, and keeping execution-local state |
| Application startup and shutdown | `Temporal.Client`, `Temporal.Worker`, `Temporal.Runtime`, `Temporal.Runtime_info` | Connecting to Temporal, registering executable definitions, running the worker, optionally sharing background I/O threads, and checking the linked bridge |
| Values crossing a Temporal boundary | `Temporal.Codec`, `Temporal.Payload`, `Temporal.Search_attribute`, `Temporal.Error`, `Temporal.Result_syntax` | Encoding typed values and search attributes, inspecting opaque payloads, representing expected failures, and composing `result` values |
| Operation policies | `Temporal.Retry_policy` | Validating the retry policy passed to activities, child workflows and client starts, and reading the effective policy a run reports |
| Signals, queries, and updates | `Temporal.Signal`, `Temporal.Query`, `Temporal.Update`, `Temporal.Interaction` | Defining typed interactions, registering handlers, and testing deterministic local dispatch |
| Application tests | `Temporal.Testing` | Running registered workflows and activities in-process with a time-skipping virtual clock, stubbing activities and child workflows, and driving signals, queries, updates, and cancellation without a Temporal Server |
| Compatibility checks | `Temporal.Replay` | Replaying recorded workflow histories offline against the application's current workflow definitions before deploying a change |

The same module can be used by a workflow helper and by registration code when
its contract allows it, but the execution context still matters. In
particular, workflow code must remain deterministic: it must not read the host
clock, perform I/O, use randomness, or mutate process-global state. See the
[workflow guide](../guides/workflows.md) and the [runtime invariants](runtime-invariants.md)
for those rules.

## Public module responsibilities

### Authoring and scheduling

- `Temporal.Workflow` defines local or remote workflows. `start_sleep` creates
  a durable timer and returns a future; `sleep` is its wait-and-return
  convenience form. Both take `~scope` so cancelling a scope cancels its
  pending timers. `set_cancellation_policy` selects how this run responds to
  [workflow cancellation](durable-operation-policies.md#workflow-cancellation).
  `Immediate` closes the run by default. `Propagate` applies the cancellation
  types of pending remote activities and child workflows before closure.
  `Workflow.now ()` reads the activation timestamp supplied
  by Temporal and never falls back to host wall-clock time. `random_int ~bound`
  makes a replay-safe pseudo-random choice from the execution-local stream.
  `current_deployment_version ()` reports the deployment and build identity
  selected for the current task, or `None` when no versioned task metadata is
  available; it is diagnostic metadata, not a replacement for replay-safe
  patching. `info ()` returns an abstract `Workflow.Info.t` with the run's
  identity (workflow and run IDs, first run ID, type, namespace, task queue,
  attempt, parent, start time), the start policy recorded for the run
  (`execution_timeout`, `run_timeout`, `task_timeout`, and `retry_policy` as
  a `Retry_policy.t`), its continuation provenance
  (`continued_from_run_id` and `continuation_initiator`: `` `Continue_as_new ``,
  `` `Retry ``, or `` `Cron_schedule ``), the cron schedule and server-applied
  first-task backoff of the run (`cron_schedule`,
  `first_workflow_task_backoff`, #1158), and the current
  activation's replay flag, history length and size, and continue-as-new
  suggestion and its reasons, all taken from Temporal's activations (#512).
  `start_metadata ()` returns the start memo, search attributes, and execution
  expiration. `is_replaying ()` is the shorthand for replay-aware logging.
  `upsert_search_attributes` merges encoded values into the
  execution's indexed search attributes; the update becomes visible after the
  workflow task is accepted. `upsert_typed_search_attributes` does the same
  from typed `Temporal.Search_attribute` updates, and `upsert_memo` merges
  values into the run's memo, which a later `continue_as_new` carries to the
  successor (#1154). `continue_as_new` ends the current run and starts
  a successor; its optional `?task_queue`, `?run_timeout`, `?task_timeout`,
  `?retry_policy`, `?memo`, `?search_attributes` and
  `?initial_versioning_behavior` change the successor, and omitting them all
  emits the command earlier releases emitted (#1153). `patched ~id`
  introduces a new deterministic branch while allowing histories created
  before that marker to replay the old branch. `deprecate_patch ~id` is the
  later unit-returning lifecycle marker used while phasing that branch gate
  out; see [workflow patching](workflow-patching.md).
- `Temporal.Activity` defines local, remote, context-aware, and asynchronous
  activities. `start` schedules an activity without waiting; `execute` is the
  convenience composition of `start` and `Future.await`. Keep the handle from
  `start_handle` when the workflow may need to cancel one exact activity or
  inspect its future separately; `Retry_policy` and the cancellation policy
  control the durable command options described in the [operation policy
  reference](durable-operation-policies.md). `Priority` adds validated
  scheduling metadata: a lower positive priority key is preferred, while an
  optional fairness key and weight guide best-effort queue fairness. Activity
  callbacks are the boundary for external I/O. Their context/heartbeat rules
  are described in the [activity reference](native-activity-execution.md). An
  asynchronous callback
  returns `Completed`, `Failed`, or `Will_complete_async`; after the handoff,
  `Async_handle` provides terminal `complete`, `fail`, and `cancel` operations
  plus non-terminal `heartbeat`, while `Async_context` is only used to obtain
  that retained capability and, through `Async_context.info`, the same
  `Activity.Info.t` that a synchronous callback reads. The attempt-scoped
  `Context` instead supplies
  copied heartbeat details (raw, or decoded with `Context.details_as`) and
  timeout metadata for callbacks that complete
  during dispatch, and `Context.info` returns an abstract `Activity.Info.t`
  with the namespace, scheduling workflow, activity ID and type, attempt,
  local-activity flag, Core-reported scheduling timestamps, and effective
  schedule-to-close, start-to-close, and heartbeat timeouts (rounded up to
  whole milliseconds). Cancellation is cooperative: `Context.cancellation`
  returns the `Activity.Cancellation.t` (a typed `reason` such as `Requested`,
  `Timed_out` or `Not_found`) that the worker delivered at a heartbeat, a
  heartbeat returns a `` `Cancelled `` error once one has been delivered, and
  returning that error completes the attempt as cancelled.
  `Context.is_worker_shutting_down` reports that the worker has begun to stop.
- `Temporal.Child_workflow` schedules a child workflow and exposes its typed
  future. Use its operation handle when the parent must cancel one exact child;
  child retry and cancellation policies, timeouts, ID reuse policy, memo and
  search attributes are passed to the durable command; see the
  [operation policy reference](durable-operation-policies.md) for their
  parent-side behavior.
  Child scheduling and completion are durable workflow operations, not ordinary
  function calls; the [workflow guide](../guides/workflows.md) marks the
  authoring/native-support boundary.
- `Temporal.Future` combines and observes workflow-owned results. A future is
  tied to the execution that created it; `await` suspends the current workflow
  fiber rather than blocking an OS thread. `Temporal.Condition` waits on
  replay-safe OCaml state, while `Temporal.Scope` adds typed cancellation to
  observation of futures. Remote and local activities, child workflows and
  durable timers started with `~scope` also register exactly-once
  cancellation hooks (a scoped timer emits `Cancel_timer`); unscoped
  operations remain observation-only. See the
  [workflow-local cancellation scope reference](workflow-scopes.md).
- `Temporal.Workflow_context` provides execution-local values for workflow
  state. Use it instead of module-level mutable state when the value belongs
  to one workflow execution.

### Boundaries and failure values

- `Temporal.Codec` pairs an OCaml type with a payload encoding. The standard
  codecs are convenient defaults, not a requirement that all payloads be
  JSON; `Temporal.Payload` remains opaque bytes plus encoding metadata.
- `Temporal.Search_attribute` (#1154) names a registered search attribute
  with its indexed type (`text`, `keyword`, `int64`, `double`, `bool`,
  `datetime`, `keyword_list`), so `encode` writes the `json/plain` payload
  and `type` metadata Temporal Server decodes for that type, and `decode`
  reads a value back from `Workflow.start_metadata` or
  `Client.describe`. `set` and `unset` build the updates that
  `Workflow.upsert_typed_search_attributes` applies; for `Client.start`,
  pass the encoded list as `~search_attributes`. The raw
  `(string * Payload.t) list` parameters remain the escape hatch.
- `Temporal.Error.t` is the typed failure channel for expected operational
  failures. Use `Error.view`, `Error.kind`, and `Error.message` for stable
  inspection, and `Error.origin` (with `Error.timeout_type` and
  `Error.last_heartbeat_details`) to tell a received timeout, application,
  or server failure apart. Use [`Error.forward`](workflow-failures.md#forwarding-a-failure)
  to fail the workflow with the cause chain received from an activity or child.
  Exceptions are for programmer defects or violated internal
  invariants, not normal Temporal outcomes.
- `Temporal.Result_syntax` supplies ordinary `result` composition. It does
  not introduce workflow effects or change error ownership.
- `Temporal.Time` and `Temporal.Duration` make timestamp and timer units
  explicit. Workflow time is integer seconds plus normalized nanoseconds;
  workflow timer durations are non-negative whole milliseconds.
  `Time.add`, `Time.diff`, and `Duration.add` are total, saturating
  arithmetic. See the [workflow-time reference](workflow-time.md).

### Application lifecycle and interactions

- `Temporal.Client` starts typed workflow executions, optionally attaching
  validated `memo` and `search_attributes` payloads. A caller-owned
  `request_id` makes an uncertain start safe to retry as the same logical
  request. `?id_conflict_policy` (`` `Fail `` by default, `` `Use_existing ``,
  or `` `Terminate_existing ``) chooses what happens when the workflow ID
  already has a running execution: a typed already-started error whose
  existing run `Client.already_started` returns, a handle for the running
  execution (`Client.started` is `false`), or termination of that execution
  and a new run. `?id_reuse_policy` (`` `Allow_duplicate `` by default,
  `` `Allow_duplicate_failed_only ``, or `` `Reject_duplicate ``) decides
  whether a closed run's ID may be reused, and `?execution_timeout`,
  `?run_timeout`, `?task_timeout`, and `?retry_policy` set server-side
  execution policies (#499). `?start_delay` holds the first workflow task
  for a positive duration and `?cron_schedule` makes the start a cron chain
  whose runs Temporal starts on schedule (#1158); they are mutually
  exclusive, as in Temporal. Start and the other bounded operations accept a
  per-call `?rpc_timeout`; an expired start deadline is recognized by
  `Client.is_start_outcome_uncertain`, and `Client.uncertain_start_request_id`
  returns the request ID to retry it with. The client retains the exact workflow/run identity, rebuilds a
  typed handle for a successor (from `Continued_as_new`, or the optional
  `successor` of `Completed { output; successor }`, `Failed`, or `Timed_out`)
  with `Client.follow`, and requests cancellation, reset, or termination.
  `Client.get_handle client ~workflow ~id ()` builds a handle from a workflow
  ID without contacting Temporal, for a process that did not start the
  workflow. With `~run_id` it addresses that exact run; without it the handle
  addresses the workflow's current run: every operation lets Temporal resolve
  the latest run, so the handle keeps working across continue-as-new,
  `Client.run_id` returns `None`, and `Client.wait` follows continued-as-new,
  cron, and retry successors to the last run, like the official SDKs' result
  methods. `Client.reset`
  stops an exact run at a workflow-task event boundary and returns a new
  execution identity; call `Client.follow` explicitly if you want to await
  that successor. The client also sends typed signals and output-only or
  exactly-one-input queries. `Client.query_with_input` encodes the typed query
  argument before transport; the client lists bounded visibility results and
  waits for typed terminal outcomes. `Client.describe handle` returns a
  snapshot of one run without waiting for it (#1152): identity, type, task
  queue, the same `Client.execution_status` a visibility row carries, start
  and close times, history length, memo, search attributes, and pending
  activities and child workflows; `Client.count client ~query ()` counts the
  executions a visibility query matches. `Client.start_update` waits until Temporal
  accepts one typed workflow update and returns an opaque handle;
  `Client.wait_update` polls that
  exact update until it has a typed outcome, while `Client.update_id` exposes
  the server-correlated update ID for diagnostics and retry bookkeeping.
  `Client.signal_with_start` and `Client.update_with_start` (#1151) take
  every start option (update-with-start excepting `?cron_schedule` and
  `?start_delay`, which Temporal refuses there) and deliver a typed signal or update to the workflow,
  starting it first when its ID has no open run, as one atomic Temporal
  operation. Signal-with-start returns the exact-run handle that received the
  signal (`Client.started` tells whether it was created) and accepts only the
  `` `Use_existing `` (default) and `` `Terminate_existing `` conflict
  policies; update-with-start requires a conflict policy and returns the
  run handle beside the update's own `start_update`-shaped result, so a
  validator rejection still reports the run that was started.
  `Client.follow`
  only validates and combines the existing client, workflow definition, and
  successor identity; it does not start or implicitly follow a run. A
  successful cancel, terminate, or signal acknowledges the server request; it
  does not claim that workflow code has already processed an asynchronous
  request. A query returns the decoded output-only or typed-input handler
  result or a typed error. Call `Client.shutdown` when the client is no longer
  needed to release
  its native graph; shutdown is idempotent and retains a teardown failure so
  cleanup problems are not silently discarded. Shutdown does not wait for or
  fail because of a concurrent `Client.start`: an in-flight native start is
  aborted, and that caller receives a non-retryable `bridge` error saying
  Temporal did not prove whether the start was accepted, including its
  workflow and request IDs for reconciliation. One native client keeps at
  most 64 starts in flight, waits on at most 64 distinct runs, and has at
  most 4,096 calls in flight at once; `Client.create ?max_pending_starts
  ?max_pending_waits ?max_in_flight_calls` changes these per client (#796;
  1..4,096, 1..4,096, and 1..65,536, otherwise a typed defect). A call beyond
  a bound is rejected before reaching Temporal with a retryable `bridge`
  error that `Client.is_at_capacity` recognizes, and the client stays
  usable. A Temporal RPC failure is classified by
  `Client.rpc_status` (one variant per gRPC status, plus
  `` `Termination_outcome_uncertain ``); the same error carries a stable
  PascalCase `Error.error_type` such as `"NotFound"` and is `non_retryable`
  exactly for permanent conditions (invalid argument, not found, already
  exists, failed precondition, permission denied, unauthenticated,
  unimplemented, uncertain termination). A failed workflow query handler is a
  non-retryable `workflow` error with type `"QueryFailed"` and the handler's
  bounded message, recognized by `Client.is_query_failed`.
- `Client.create` and `Worker.create` accept `?io_threads`, an upper bound on
  the background threads each instance uses for network I/O and server
  communication; the SDK may use fewer (#832). The default is the host's
  available parallelism capped at 4; a value outside 1..256 is a typed defect
  returned before anything is allocated. The bound applies per client and per
  worker.
- `Temporal.Runtime` is an explicit, shareable background I/O runtime (#832).
  `Runtime.create ?io_threads ()` starts it, and passing it as `?runtime` to
  `Client.create` and `Worker.create` makes those instances share its threads
  instead of starting their own (`?runtime` together with `?io_threads` is a
  typed defect). Each attached client or worker stays attached until its own
  `shutdown` returns; `Runtime.attached` reports the count, and
  `Runtime.shutdown` returns a typed defect while it is non-zero, so
  instances must be shut down before their runtime. A shut-down runtime
  rejects new attachments with a typed defect. Without `?runtime`, behavior
  is unchanged.
- `Runtime.create ?metrics` exports Temporal Core's built-in worker and
  client metrics (#500). `Runtime.Metrics.prometheus ~bind_address ()`
  validates a Prometheus scrape endpoint (IP socket address, optional
  bounded global tags, and Core's counter, unit, and duration naming
  switches); the endpoint is bound before `create` returns, a busy address
  is a typed `Bridge` error, and `Runtime.metrics_address` reports the bound
  address. Every client and worker attached to the runtime reports there.
  `Runtime.Metrics.otlp ~endpoint ?headers ?period ?protocol ?temporality
  ()` instead pushes the same metrics to an OTLP collector over gRPC or
  HTTP/protobuf (#1161), with credential headers that are never logged and
  one final export at `Runtime.shutdown`; `Runtime.metrics_address` is then
  `None`. Metric names and labels match the official SDKs; see
  [observability](observability.md#worker-metrics) and
  [OTLP export](observability.md#otlp-export).
- `Temporal.Worker` registers workflows, activities, and the signal, query, and
  update handlers attached to each workflow registration. It owns one
  supervisor graph, runs the poll loops, and performs idempotent shutdown.
  `Worker.request_shutdown` is the signal-handler-safe way to make `run`
  return; call `Worker.shutdown` afterwards to release the worker.
  `Worker.shutdown_with_report` is the same bounded shutdown (#495) returning
  a `Worker.Shutdown_report.t`: elapsed time, whether both lanes stopped,
  the abandoned activity callbacks and workflow activations, and whether
  native teardown completed or was left `` `Detached `` in the background.
  `Temporal.Worker.Options` provides typed, immutable resource and worker
  routing settings, including legacy build-ID and deployment-based versioning;
  see the [worker versioning reference](worker-versioning.md).
  `Options.make` also takes the resource and shutdown settings of #498:
  `?max_concurrent_workflow_tasks`, `?workflow_task_pollers`
  (`Fixed n` or `Autoscaling { minimum; maximum; initial }`),
  `?sticky_queue_schedule_to_start_timeout`, `?graceful_shutdown_period`,
  `?shutdown_teardown_timeout` (#495), `?max_heartbeat_throttle_interval`, `?default_heartbeat_throttle_interval`
  (each a `Duration.t`), `?max_worker_activities_per_second` and
  `?max_task_queue_activities_per_second`. Each invalid, overflowing or
  contradictory value is a typed defect returned before anything is
  allocated. For example, a caching worker with fewer than two workflow task
  slots or two fixed pollers is rejected, and so is a per-worker activity
  rate below one per day. A fixed poller count is a total that Core splits
  between the sticky and normal queues, while autoscaling bounds apply to
  each queue. One accessor per setting reports the
  effective value, defaults included, and `Worker.options` returns the
  options a worker was created with. Activity slot counts are not options:
  the serial activity executor fixes them at one (#777).
  `Options.make ?workflow_activation_deadline` (`` `After `` a positive
  `Duration.t` up to one hour, default two seconds, or `` `Disabled ``)
  configures the non-yielding workflow watchdog, and the lock-free
  `Worker.health` returns `Healthy` or a sticky `Stuck_workflow_activation`
  report for liveness probes; see the
  [watchdog reference](native-worker-execution.md#non-yielding-workflow-watchdog). A
  successfully shut-down worker is not reusable: calling `Worker.run` again
  returns a typed `bridge` error ("worker is shut down") on both the mock and
  native backends without polling. Create a new worker for a new polling
  lifecycle. The interaction handler registration modes and their
  current native limitations are described in the [interactive-workflow reference](interactive-workflows.md).
  The final executable remains an OCaml application; Rust is a private linked
  implementation detail.
- `Temporal.Runtime_info` is for installation and diagnostics. Its ABI check
  confirms that the Rust bridge linked into the executable matches the OCaml
  package expectation; it is not a worker health probe.
- `Temporal.Signal`, `Temporal.Query`, and `Temporal.Update` define typed
  interaction names and codecs. Queries may be output-only or accept exactly
  one typed input; their handlers remain synchronous and read-only.
  `Temporal.Interaction` is the deterministic,
  synchronous local dispatcher for tests. Native interaction delivery has a
  narrower experimental boundary; see the [interactive-workflow reference](interactive-workflows.md).
- `Temporal.Testing` is the in-process workflow test environment. It drives
  the same private workflow runtime as a native worker against a
  deterministic server simulator, skipping virtual time whenever every
  workflow is blocked on a timer or activity retry. `mock_activity`,
  `mock_async_activity`, and `mock_workflow` stub definitions by name;
  `start`, `signal`, `query`, `update`, `cancel`, `skip`, and `result` drive a
  workflow step by step, and `start` accepts the `Client.start` memo, search
  attribute, ID policy, timeout, and retry options. In the `` `Retry ``
  workflow-task-failure mode, `workflow_task_failure` reports a failing task
  and `retry_workflow_tasks` retries it. It is
  independent of `Client` and `Worker`, whose `mock://` target remains a
  plumbing-only backend that never runs workflow code. The simulated
  semantics and their limits are listed in the module documentation and the
  [workflow guide](../guides/workflows.md#test-workflows-in-process).
- `Temporal.Replay` replays one recorded history per call through Temporal
  Core's replay worker and the same workflow adapter a native worker uses,
  without a server. `History.of_protobuf` accepts a binary `History` protobuf
  and its workflow ID; `replay` and `replay_all` return `Ok ()` or a typed
  `failure` (`Nondeterminism`, `Workflow_task_failed`, `Invalid_history`,
  `Unsupported_history`, or `Replay_error`). `Nondeterminism` carries a
  `mismatch` record with the workflow ID and type and, when Core's text
  states them, the first mismatching recorded event and the command it was
  matched against. Each call owns and releases its own native graph. See the
  [workflow guide](../guides/workflows.md#replay-recorded-histories-before-deploying)
  and the [replay bridge reference](replay-bridge.md).

## What is not public

Source files such as `Backend`, `Native_worker`, the private
`Temporal_sdk_kernel` library, the runtime libraries, the mailbox, the
supervisor, and the Rust/C bridge may be needed to build the package, but they
are not supported application modules. Do not depend on
their records, constructors, JSON documents, Rust handles, protobuf values, or
generated interfaces. The installed-package rules and regression test are
described in the [package-boundary reference](package-boundary.md).

When a feature is missing from this map, first check whether it belongs in an
existing public module. Publishing a private implementation module is a
package-surface change that requires an explicit design decision, updated
boundary tests, and documentation of its ownership and compatibility
contract.
