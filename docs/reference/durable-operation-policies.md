# Durable operation retry and cancellation policies

`Temporal.Activity` and `Temporal.Child_workflow` expose retry and
cancellation options as part of the durable operation command. These options
are not mutable worker state and they are not a local retry loop: Temporal Core
records the command and owns the retry state machine. Workflow code must choose
them from deterministic values so replay emits the same command.

This page covers the public policy surface. The [activity execution
reference](native-activity-execution.md) and [native execution
translation](native-execution-translation.md) describe the lower-level bridge
and worker behavior; the [activity retry ADR](../decisions/0007-activity-retry-policy.md)
records the wire-format decision.

## Retry policy

`Temporal.Retry_policy.make` constructs one immutable policy. The
same policy type is accepted by activity and child-workflow operations:

```ocaml
(* An activity marks a business failure with an application error type. The
   error itself stays retryable; the caller's policy decides. *)
let validate_order =
  Temporal.Activity.define ~name:"validate_order"
    ~input:Temporal.Codec.string ~output:Temporal.Codec.string (fun order ->
      if String.equal order "" then
        Error
          (Temporal.Error.make ~error_type:"InvalidInput" ~category:`Activity
             ~message:"order must not be empty" ())
      else Ok order)

let run_with_retry activity child input =
  let open Temporal.Result_syntax in
  let* retry_policy =
    Temporal.Retry_policy.make
      ~initial_interval:(Temporal.Duration.of_ms 100L)
      ~backoff_coefficient:2.0
      ~maximum_interval:(Temporal.Duration.of_ms 10_000L)
      ~maximum_attempts:3
      ~non_retryable_error_types:["InvalidInput"]
      ()
  in
  let* activity_result =
    Temporal.Activity.execute ~retry_policy activity input
  in
  Temporal.Child_workflow.execute ~retry_policy
    ~id:"follow-up" child activity_result
```

Every labelled argument is optional. A field you omit is sent as unset and
Temporal applies its own default: a 1 second initial interval, a backoff
coefficient of 2.0, a maximum interval of 100 times the initial interval,
and no attempt limit (for a local activity, Temporal Core applies the same
defaults). Operators can change the server defaults, which is why the SDK
never substitutes them itself. Overriding only the attempt count therefore
keeps Temporal's backoff:

```ocaml
let three_attempts () = Temporal.Retry_policy.make ~maximum_attempts:3 ()
```

The constructor validates before a command is emitted and returns a typed
`Error.t` for invalid configuration. Its fields have these meanings:

- `initial_interval` and `maximum_interval` are positive whole-millisecond
  durations. When both are given the maximum must not be smaller than the
  initial interval. A `maximum_interval` given alone must be at least 1
  second, the server's default initial interval, because Temporal would
  otherwise reject every command carrying the policy; set
  `initial_interval` too for a shorter maximum.
- `backoff_coefficient` is finite and at least `1.0`. Temporal applies it
  between attempts, subject to the maximum interval.
- `maximum_attempts` is between `0` and `Int32.max_int` (2,147,483,647),
  the range of Temporal's signed 32-bit field. Positive values include the
  initial attempt. `0`, like omitting it, selects the server default, which
  is unlimited unless the operator configured a limit; the wire format
  cannot tell the two apart.
- `non_retryable_error_types` is a copied list of Temporal application error
  type names. A matching application failure is not retried by this policy.
  Temporal compares each name with the failure's
  `ApplicationFailureInfo.type` (use the exact spelling; Core's local-activity
  check ignores case, but do not rely on that): for an OCaml activity that is the
  `~error_type` given to `Temporal.Error.make` (`"InvalidInput"` in
  `validate_order` above), or the lowercase category name (`Error.kind`, for
  example `"activity"`) when no type was set. A category name therefore
  matches every untyped error of that category. Names must satisfy the same
  strict text constraints as other values crossing the native boundary.

The accessor functions return
copies or immutable scalar values, so changing a caller-owned list after
construction cannot change a command already selected by workflow code. The
interval and coefficient accessors return `None` for a field left to the
server default.

On the wire an unset interval or coefficient is the protocol's zero value,
which Temporal reads as "use the default"; the Rust bridge sends an unset
interval to Core as absent, because Core's local-activity retry logic
substitutes its default only for an absent interval. The policy Temporal
actually applied is visible to the workflow it governs:
`Temporal.Workflow.Info.retry_policy` returns the effective policy from the
start event, with the server's defaults filled in.
Passing no `~retry_policy` leaves the option absent; it does not create an
OCaml policy or silently replace the service's default with a language-level
one.

Do not construct a policy from `Unix.gettimeofday`, `Random`, environment
state, or mutable process-global configuration in workflow code. If retry
configuration must be discovered from the outside world, obtain it in an
activity and pass the resulting value through a replay-safe workflow decision.

## Cancellation policy

An operation's `~cancellation_type` controls how its future settles when
the workflow cancels it through a handle or scope. A separate
[workflow policy](#workflow-cancellation) determines whether a request
to cancel the run itself should reach pending operations.

### Activities

Pass `~cancellation_type` to `Activity.start`, `Activity.start_handle`, or
`Activity.execute`. The default is `Try_cancel`.

| `Temporal.Activity.cancellation_type` | Parent-side behavior |
| --- | --- |
| `Try_cancel` | Ask the activity worker to stop when possible and report according to Core's cancellation transition. |
| `Wait_cancellation_completed` | Wait for the activity worker's cancellation acknowledgement before the operation settles. |
| `Abandon` | Leave the activity running and settle the parent operation without waiting for that activity to stop. |

Use `start_handle` when the workflow needs to retain one exact activity and
possibly cancel it later:

```ocaml
let start_and_wait activity input =
  let handle = Temporal.Activity.start_handle activity input in
  Temporal.Future.await (Temporal.Activity.future handle)

let request_stop handle =
  Temporal.Activity.cancel handle
```

`Activity.cancel` is owner-checked and idempotent. A repeated call, or a call
after natural activity completion or a failed start, does not emit a second
operation. The activity cancellation command is identified by the private
sequence attached to the handle; callers do not supply a cancellation reason.

### Child workflows

Pass `~cancellation_type` to `Child_workflow.start`, `start_handle`, or
`execute`. The default is `Try_cancel`.

| `Temporal.Child_workflow.cancellation_type` | Parent-side behavior |
| --- | --- |
| `Try_cancel` | Request child cancellation and report the parent operation immediately. |
| `Wait_cancellation_completed` | Wait for the child cancellation to complete before settling the parent operation. |
| `Wait_cancellation_requested` | Wait until Core confirms that the cancellation request was accepted. |
| `Abandon` | Report the parent operation immediately without asking the child worker to stop. |

Use the child handle when the parent must cancel one exact child. A supplied
`?reason` is copied into the durable cancellation command and must be selected
from replay-safe data. Repeated cancellation is idempotent, including after a
natural child completion or a failed child start. The child's own retry policy
still belongs to the child-start command; cancelling the parent handle does
not convert a retryable child failure into an application retry loop.

### Routing and parent closure

`Child_workflow.start`, `start_handle`, and `execute` accept `~task_queue` to
route a child to a different worker, including a worker implemented by another
SDK. Omission inherits the parent queue. Empty, malformed UTF-8, NUL-containing,
and oversized queues are rejected before input encoding or command allocation.

`~parent_close_policy:Child_workflow.Parent_close_policy.Abandon` asks the
server to leave an accepted child running when its parent closes. `Terminate`
and `Request_cancel` select the other explicit policies; omission retains the
server default. Parent-close policy is independent of `~cancellation_type`,
which controls requests made through a child handle, scope or workflow
cancellation propagation.

### Child timeouts and ID reuse

`Child_workflow.start`, `start_handle`, and `execute` also accept
`~execution_timeout`, `~run_timeout`, `~task_timeout` and `~id_reuse_policy`
(#1135). The timeouts obey exactly the `Client.start` rules, through one
shared validator: each must be positive, `run_timeout` no larger than
`execution_timeout`, and `task_timeout` at most 120 seconds and no larger than
`run_timeout` (or `execution_timeout` without a run timeout). A violation is a
typed defect returned as a ready failed handle before input encoding or any
command, and the OCaml protocol encoder and the Rust bridge re-check the same
rules. `~id_reuse_policy` takes the `Client.id_reuse_policy` choices
(`Allow_duplicate`, `Allow_duplicate_failed_only`, `Reject_duplicate`); a
refused start settles `started` and the result future with the start failure.
Omitted options are left out of the command entirely, so existing child starts
and their recorded histories are unchanged. The
[child start options regression](../../test/integration/child_start_options/README.md)
checks the timeouts, a run timeout ending a child as `Timed_out`, and both
reuse outcomes against a live server. The child reads its timeouts
through `Workflow.Info`. `Temporal.Testing` records but does not enforce child
timeouts or reuse policies.

### Child memo and search attributes

`Child_workflow.start`, `start_handle`, and `execute` also accept `~memo` and
`~search_attributes` (#1135), the same raw `(string * Payload.t)` lists as
`Client.start`; build typed search attributes with
`Temporal.Search_attribute.encode`. Keys follow the rules shared with
`Workflow.upsert_memo` and the continue-as-new options: non-empty, valid
UTF-8, free of NUL, at most 65,536 bytes, and unique within a map. A
violation is a typed defect returned as a ready failed handle before input
encoding or any command; the OCaml protocol encoder and the Rust bridge check
the keys again. An omitted or empty map is left out of the command, so existing
child starts are unchanged. Temporal records both maps on the child's start
event: the child reads them through `Workflow.start_metadata`, `Client.describe`
reports them, and visibility queries such as `Client.list_visibility` filter
on the search attributes, which must be registered in the namespace, since
Temporal refuses an attribute it does not know.
`Temporal.Testing` passes both maps to the child's start metadata. The
[child start options regression](../../test/integration/child_start_options/README.md)
checks the child's view across worker replacement, a visibility query by a
registered keyword, and `describe`.

Temporal Server does not start a child whose parent has already closed, even
under `Abandon`: the start-child transfer task finds the parent closed and
drops the child. A parent that schedules a child and completes in the same
workflow task therefore loses it silently. `Child_workflow.started` exposes
Core's child-start acknowledgement (`ResolveChildWorkflowExecutionStart`) as a
future of the child's run ID, so a parent awaits it before returning when the
child must outlive it. A start failure or a cancellation before the start
settles it with the same typed error as the result future. This matches the
official SDKs: Go's `GetChildWorkflowExecution().Get` and Java's
`Workflow.getWorkflowExecution(child).get()` wait for the start, and the
Python and TypeScript `start_child` calls return only once the child started.

The deterministic runtime and bilateral bridge tests cover all three policies,
queue validation, default compatibility, and lossless Core conversion. This
coverage does not claim a live cross-queue server acceptance test.

### Workflow cancellation

Call `Temporal.Workflow.set_cancellation_policy` in workflow code before
starting work. It returns `(unit, Temporal.Error.t) result`. Calling it
outside a writable workflow turn, including in a query or update validator,
returns a typed defect. Each run starts with `Workflow.Immediate`, which
closes the run on cancellation without issuing per-operation requests.
Cancellation in the initial activation can close the run before the
workflow body starts.

The last selection before cancellation applies to the whole run.
`Workflow.Propagate` uses the `~cancellation_type` of each pending remote
activity and child workflow, including operations started without a scope.
Local activities and timers are excluded.

| Cancellation type | Action before closing the run as cancelled |
| --- | --- |
| `Try_cancel` (default) | Request cancellation and continue without waiting. |
| `Wait_cancellation_requested` (child only) | Request cancellation and wait for Core to report acceptance or the child to settle. |
| `Wait_cancellation_completed` | Request cancellation and wait for Core to resolve the operation. |
| `Abandon` | Skip the operation. The server still applies the child's parent-close policy when the run closes. |

For children, `Try_cancel` is best effort. Closing the parent in the same
workflow task can prevent the server from delivering the request. Choose
`Wait_cancellation_requested` when delivery matters or
`Wait_cancellation_completed` when the parent must wait for the child to
finish. The [parent-close policy](#routing-and-parent-closure) still applies
if the child is running when the parent closes.

The runtime first applies resolutions from the same activation, then
requests cancellation in scheduling order. An earlier request through a
handle or scope counts toward the same wait and is never sent twice.
Even if an operation finishes successfully while cancellation is pending,
the run still closes as cancelled. A child start acknowledgement alone
does not release either wait. `Temporal.Testing` reports the child's outcome
for both wait policies because it has no separate request acknowledgement.

Use `Workflow.Propagate_until_child_failure filter` only when all children with
`Wait_cancellation_completed` belong to one group. The runtime requests
cancellation in the same order as `Propagate`. A successful child releases
only its own wait. The first child error in the group, including cancellation,
releases all remaining group waits. Cancellation closes the parent as
cancelled. Any other first error passes through
`filter` once and fails the parent with its result. Use the same pure
function as for normal child errors. It runs read-only and must neither
suspend nor schedule work. For example, pass
`Error.forward_filtered ~message:"child failed"` to retain wrapper and
retry metadata while dropping upstream diagnostics.
Activity waits and child request acknowledgements still have to settle.
If the filter raises, the workflow task fails immediately. The task failure
omits the exception text because it may contain upstream diagnostics.

Group membership is determined on entry to the activation that requests
cancellation. A child failure in the same activation counts even when
it precedes the cancellation job. If any member still lacks a start
acknowledgement on entry, the runtime skips the group wait entirely, even
if that acknowledgement arrives in this activation. The runtime sends
requests only for outstanding operations after processing the jobs.

Choose `Propagate` if every child must finish cleanup,
since early parent closure can terminate a sibling under its parent-close
policy. Update exhaustive matches on `cancellation_policy` for the new case.

The setter emits no command, but propagation changes the commands emitted
on cancellation. Use a [patch](workflow-patching.md) when adopting it for
workflows that must replay histories recorded under the old behavior.
See the [workflow example](../guides/workflows.md#propagate-a-workflow-cancellation-request).

## Choosing the right mechanism

These mechanisms affect different owners:

| Goal | Mechanism | Does it emit a Temporal command? |
| --- | --- | --- |
| Stop a workflow fiber from observing a future | `Temporal.Scope.await` after `Temporal.Scope.cancel` | Resolves the private scope signal; scoped activities and children also emit their registered cancellation command |
| Stop or abandon one scheduled activity | Activity cancellation type plus `Activity.cancel` | Yes, according to the selected Core policy |
| Stop or abandon one child workflow | Child cancellation type plus `Child_workflow.cancel` | Yes, according to the selected Core policy |
| Forward a run cancellation to pending remote activities and children | `Workflow.set_cancellation_policy Workflow.Propagate` | The setter emits nothing. Cancellation triggers the requests above. |
| Cancel an exact client execution | `Temporal.Client.cancel` | Yes, through the native client path |
| Retry a failed activity or child according to history | `~retry_policy` | The command carries policy data; Core owns later attempts |

Cancelling a scope affects scoped waits and the activities, children and
timers started with that scope. To cancel one activity or child independently,
retain its handle and use its cancellation policy.

## Current boundary and evidence

Operation policy values are copied across the OCaml/runtime/Rust boundary
and validated before Core conversion. The retry coefficient is preserved by its exact IEEE
754 bit representation in the private protocol; application code never sees
that wire detail. Activity policy construction and malformed-input handling
are covered by [`test_activity_retry_policy.ml`](../../test/unit/test_activity_retry_policy.ml),
the runtime [`test_activity_retry_policy.ml`](../../test/runtime/test_activity_retry_policy.ml),
and the bilateral protocol tests. The public scope distinction and ownership
rules are covered by [`test_scope.ml`](../../test/runtime/test_scope.ml).

Live acceptance proves selected activity retry and cancellation paths, but it
does not imply that every Core cancellation mode or child recovery scenario is
live-verified. Consult the current acceptance references before treating a
focused or historical run as coverage for a new policy combination.
