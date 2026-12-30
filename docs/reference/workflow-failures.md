# Workflow task and execution failures

Before stable v1, workflow workers change their default failure behavior:
repairable code and SDK defects fail the current **workflow task** and leave
its workflow execution open. A compatible corrected worker can replay and
complete the same workflow ID and run ID. Applications must no longer use
`Error.defect` as shorthand for a deliberate business failure.

| Origin | Completion behavior |
| --- | --- |
| Workflow body returns `Error.make ~category:Workflow ...` | Terminal workflow failure; preserves `non_retryable` and details |
| Workflow propagates an expected activity, child, cancellation, or timeout error | Existing terminal failure/cancellation semantics remain |
| Unexpected body/scheduler/signal exception, or a propagated `Defect`, `Bridge`, or `Codec` error | Failed workflow task, no commands |
| Signal with no registered handler, an undecodable signal payload, or more than one signal payload | Failed workflow task, no commands; the run waits for a compatible worker, reset, or termination ([fail-closed signal policy](interactive-workflows.md#unknown-and-undecodable-signals)) |
| Signal handler returns a typed non-task error such as `Workflow` | Terminal workflow failure |
| Workflow result encoder returns an error or raises | Failed workflow task, regardless of the encoder's error category |
| `Workflow.continue_as_new` input encoder returns an error | Failed workflow task, no continue-as-new command |
| Missing workflow registration, malformed activation, invalid resolver state, adapter exception before submission | Failed workflow task, no commands |
| Query lookup, handler, or codec failure | Failed query answer for the original query ID; does not fail the workflow |
| Missing update handler, input rejection, any validator error (returned in any category, or raised), or deliberate typed handler failure | Rejected update response; does not fail the workflow |
| Unexpected update handler exception/invariant failure after acceptance, or codec failure after acceptance | Failed workflow task; discard speculative acceptance and commands |
| Eviction | Successful empty acknowledgement |

For example, a business rule that should close the execution returns:

```ocaml
Error
  (Temporal.Error.make ~category:`Workflow ~non_retryable:true
     ~error_type:"OrderRejected" ~message:"order rejected" ())
```

The optional `~error_type` becomes the failure's Temporal
`ApplicationFailureInfo.type`, which parents, clients, the Temporal UI, and
code written with other Temporal SDKs use to identify a business failure.
Without it the SDK sends the lowercase category name (`Error.kind`, here
`"workflow"`), which was the only type available before `~error_type`
existed. Activity failures follow the same rule, and a retry policy's
`non_retryable_error_types` is matched against this type (see the [durable
operation policies](durable-operation-policies.md#retry-policy)). In the other
direction, `Error.error_type` walks an error received from an activity,
child workflow, update or client `wait` from the outside inward. It reports
the type of the first application failure it finds, even under an activity
or child-workflow wrapper. The category still describes the wrapper. Because
that type was written by another SDK, worker or history, it is not held to
`Error.make`'s rules: the SDK rewrites it deterministically so that it never
raises (#1011). Malformed UTF-8 becomes U+FFFD, each ASCII control character
becomes a visible `\uXXXX` escape (a Python type `"Invalid\tInput"` reads as
`"Invalid\u0009Input"`), and a type whose encoded length exceeds 65,536
characters is cut at a character boundary and ends in `...`. Valid types are
unchanged, and replay always yields the same text.

An inbound error also records where the failure originated (#1143), so
workflow code can tell a timeout from a business failure or a server failure
without parsing `Error.message`. `Error.origin` walks the cause chain from
the outside inward past the wrappers that only name the failed operation
(activity, child workflow, Nexus operation) and classifies the first other
layer. The category is unchanged, so an activity timeout is still
`` `Activity ``:

| First non-wrapper layer | `Error.origin` | Notes |
| --- | --- | --- |
| Application failure, any SDK | `` Some `Application `` | `Error.error_type` names it |
| Timeout | `` Some (`Timeout t) `` | `t` is `` `Start_to_close ``, `` `Schedule_to_start ``, `` `Schedule_to_close ``, `` `Heartbeat `` or `` `Unspecified ``; `Error.timeout_type` returns it. A child's run or execution timeout arrives as `` `Start_to_close `` |
| Server failure | `` Some `Server `` | For example a result over a namespace limit |
| Cancellation, termination | `` Some `Cancelled ``, `` Some `Terminated `` | |
| Reset, Nexus handler error, a kind a newer server adds, or wrappers only | `` Some `Other `` | |
| Not received from Temporal | `None` | Unless the application passed `~origin` to `Error.make`, which it may do to test such branches |

A timeout that ends an activity's retries still wraps the last attempt's
failure, so `Error.error_type` may name that application failure while
`Error.origin` is the timeout. `(Error.view e).details` holds only
application and cancellation details. The `last_heartbeat_details` that
Temporal records on a timeout or reset layer are returned separately by
`Error.last_heartbeat_details`, so an activity's error-details codec never
decodes a heartbeat payload. The same classification applies to failures a
client `wait` or `wait_update` decodes, and a `wait` that ends cancelled,
terminated or timed out reports `` `Cancelled ``, `` `Terminated `` or
`` `Timeout `Unspecified `` (Temporal does not record which workflow timeout
expired). `Temporal.Testing` simulates activity
start-to-close, schedule-to-close and heartbeat timeouts in virtual time
(#1160) and reports them in this shape: category `Activity`, origin
`` `Timeout t ``, no application type, and the last heartbeat's details; a
final application failure has origin `` `Application ``. Cancellations
have origin `` `Cancelled ``. By default a child failure has origin
`` `Cancelled `` when the child failed with a `Cancelled` error and
`` `Application `` otherwise (#1215). When a child forwards an activity
failure, the simulated parent sees the activity's origin, application type
and heartbeat details. The simulator has no wire failure or history event
IDs. Other virtual-deadline errors (an execute or result `?timeout`, a
condition timeout) are created by the SDK, so their origin is `None`.

The official-SDK interoperability regression (`test/integration/sdk_interop`)
exercises this shape across SDKs. A pinned Python SDK activity heartbeats
and then outlives a start-to-close timeout set by the OCaml workflow. The
workflow recognizes the timeout through `Error.timeout_type` and reads the
Python heartbeat through `Error.last_heartbeat_details`. The Python and
OCaml clients both decode the timeout kind and heartbeat payloads that the
workflow includes in a new `PricingTimedOut` application failure.

## Recognizing a direct application failure

`(Error.view error).details` combines payloads from every application and
cancellation layer. A child that forwards an activity failure can expose
the same application type and origin as a child that fails directly.
Before decoding details with the operation's codec, check
`Error.is_direct_application_failure error` and the expected type.

The predicate requires exactly one wrapper matching the failed activity
or child workflow, followed by one application failure with no further
cause. It describes the chain received by this workflow. A child may
have created a fresh application failure with details copied from another
error. The same rule applies in `Temporal.Testing`.

`Error.make` and `Error.forward_filtered` produce local diagnostics and
return false under this check. `Error.forward` leaves the current result
unchanged. When the parent receives the forwarded failure, the additional
child wrapper makes the check false.

`Error.direct_application_message error` returns the application cause's
own message when the check succeeds. An empty message gives `Some ""`.
All other cases give `None`. This lets a workflow recognize fixed text
without parsing a formatted diagnostic or a simulator prefix. The SDK
reads the message field as received and does not decode encoded attributes.
Treat the text as untrusted. Check the type and details first, and use a
locally defined public message if a caller needs a filtered explanation.

## Duplicate child starts

Use `Error.is_child_workflow_already_started` to distinguish a rejected
start from a failed child execution. A running workflow can own the ID,
or the requested reuse policy can exclude a closed run. The predicate
recognizes the rejection on both the start and result futures. It cannot
identify a conflict by inspecting a message or a failure received from
another workflow.

Returning the rejection normally produces a non-retryable application
failure of type `child_workflow`. If a caller expects an untyped failure
for this specific rejection, choose a short public message.

```ocaml
let submit_order ~id child input =
  Temporal.Child_workflow.execute ~id child input
  |> Result.map_error
       (Temporal.Error.untyped_child_start_conflict
          ~message:"Order workflow already started")
```

All other errors pass through unchanged. At workflow completion the
replacement emits a failure with no failure info, cause or details.
A retry policy can now retry the workflow even if it excludes the
application type `child_workflow`. Bound the attempts if the same ID
could still be in use. This operation neither attaches to the existing
workflow nor cancels it.

## Forwarding a failure

By default, returning `Error error` from a workflow after an activity or
child workflow fails creates a new application failure. Its source is
`"ocaml-temporal"`. Its message includes a bounded diagnostic of the causes,
but the failure has no structured `cause`. The SDK sends the application
type, retryability and details. The origin and heartbeat details are local
observations.

Use `Temporal.Error.forward` when the caller needs the cause chain.
For example, if the activity times out, the client can still read the timeout
kind and heartbeat payloads from the workflow failure.

```ocaml
let run_activity activity input =
  Temporal.Activity.execute activity input
  |> Result.map_error Temporal.Error.forward
```

The same pattern works with `Temporal.Child_workflow.execute ~id child input`.
Each parent that wants to pass on the chain must call `Error.forward` on
the error it receives. The returned error has the same public view. The
original stays unchanged, and calling `forward` twice has the same effect
as calling it once.

Only a failed activity (remote or local) or a failed child execution carries
a failure to forward. For cancellation, rejected child starts, errors built
with `Error.make` and other errors, `forward` returns the error unchanged.
Only the terminal workflow failure command uses the retained chain. Task
failures, query answers, update responses and activity completions keep
their usual encoding.

**Check who can read the workflow history before forwarding.** The chain
can contain sensitive messages, stack traces, worker identities, encoded
attributes, application details and heartbeat payloads. Forwarding preserves
the fields that survived [inbound conversion](core-protocol.md#inbound-degradation-of-server-valid-activations),
including the received application type even if `Error.error_type` escapes
it for display. To disclose only selected information, return a fresh
`Error.make` with a safe message and details.

When the caller needs the retry behavior of the wrapper, use
`Error.forward_filtered` with a message you control. For example,

```ocaml
let public_failure =
  Temporal.Error.forward_filtered ~message:"Inventory lookup failed"
    ~error_type:"InventoryUnavailable"
```

Apply this with `Result.map_error public_failure` at each forwarding boundary.
The wrapper still identifies the operation, including its namespace, IDs
and type names. Only use this option if those identifiers may be shared.
It drops the upstream diagnostics and heartbeat data and stops at the first
non-wrapper cause. For an application cause, the new type defaults to the
operation category and details default to an empty list. The application
retry flag survives independently of the wrapper's retry state. Filtering
cannot remove data already recorded in history and leaves local errors
unchanged. Calling `forward` again cannot undo the filter.

## Workflow retries

Temporal evaluates workflow retries against the top-level failure.
When the outer failure is an activity or child wrapper, the workflow can
retry even if the activity exhausted its attempts or the nested application
failure matches `non_retryable_error_types` or sets `non_retryable`. To
prevent the workflow itself from retrying, use `Error.make` with
`~non_retryable:true`, as in the `OrderRejected` example above.

`non_retryable=false` permits Temporal's configured workflow retry policy to
start another run. It does not itself install a retry policy: pass one with
`Client.start ?retry_policy` (#499) or a child's `?retry_policy`, which are
sent to Temporal unchanged. Absent a retry policy, either flag closes the
original run. A defect's
`non_retryable` diagnostic field does **not** prevent workflow-task retries,
since it is no longer emitted as a workflow-execution failure. There is no
worker-wide opt-in to make unexpected defects terminal. A workflow that
intentionally converts an error to category `Workflow` makes that decision
explicitly in its own application code.

## Protocol and ownership

The private completion object retains `run_id` and `commands`. Optional
`task_failure` carries the existing structured failure type. Absent or null
means a successful command completion, preserving existing successful JSON.
A non-null value requires `commands=[]`; both OCaml and Rust validate this.
C continues transporting the same owned JSON buffer through the existing ABI.
Rust maps this to pinned Core `WorkflowActivationCompletion::fail`, with
`WorkflowWorkerUnhandledFailure`, rather than a successful completion holding
`FailWorkflowExecution`. Query-only and eviction completions reject this
failed status at the activation-aware Core boundary.

A failed task shuts down its unsafe OCaml generation immediately: pending
updates, continuations, local state, and every buffered command are discarded.
The run-map ownership record and retained completion bytes remain until acknowledgement;
Core's subsequent eviction/initialization reconstructs a fresh execution.
Native conversion/decode rejection already uses Core task failure and keeps its
existing exact-document lease rules.

A completion exception can occur after Core accepted the value. The adapter
therefore retains the exact completion, never substitutes a failure command,
and never reruns workflow code. The supervisor's existing explicit retryability
classification decides whether retry is allowed. Terminal native shutdown
releases unresolved ownership before the OCaml pending map is discarded.

## Regression and live recovery gates

`make test-workflow-task-failure` runs the bilateral JSON/Core conversion tests,
OCaml runtime/adapter/observability/supervisor regressions, and Core retry-policy
tests. These cover command discard, fresh sequences on reconstruction, query
and update rejection, business retryability, failed-task acknowledgement retry,
and an accepted completion whose acknowledgement is lost. The existing Rust
`replay_abi` suite also replays five retained synthetic live histories with the
corrected timer/result commands and intentional business failures. It rejects
unexpected eviction reasons and requires natural replay finalization.

`make test-temporal-task-failure-live OCAML_VERSION=5.5` builds three separate
executables and runs the pinned Temporal/PostgreSQL Compose stack. Use a fresh
`TEMPORAL_COMPOSE_PROJECT` and, for concurrent local work, an unused
`TEMPORAL_FRONTEND_PORT`. The controller refuses an existing project's
containers or volumes. It stops and removes only its own processes and stack.
`TASK_FAILURE_DEV_IMAGE` may select an already built development image; use the
matching Make `COMPOSE_RUN` override to compile against that same image.

The broken worker raises after a committed timer and a speculative second
timer, raises from another workflow's output encoder, and omits a third
workflow's registration. The controller requires each exact run to remain
running with a durable workflow-task failure and no terminal event. It then
replaces the worker with the independently linked corrected executable. The
client keeps its original handles; all three original runs must complete.
The first two runs replay their committed timer prefix in the fresh process,
and no speculative second timer may appear. Two other workflows deliberately
return typed application errors, exercising both retryability flags without
an installed retry policy.

The one-shot client publishes `completed.tsv` before shutting down. The
controller samples its container state before reading that marker, so a clean
exit during polling cannot hide completed results. It still requires identical
accepted/completed identities and exit zero; worker readiness markers continue
to require a live producer. `make test-task-failure-markers` exercises these
publication/exit cases without Docker.

Each invocation retains raw initial/terminal histories, separate exact-run
`describe` responses, client identities, process/server logs, SDK commit and
diff hash, binary SHA-256 hashes, Core revision, pinned image configuration,
and teardown verdict in `_build/task-failure-live/<timestamp>/`. These fixture
histories contain only synthetic inputs. CI uploads that directory even when
the live gate fails. The live gate exercises fresh OCaml worker replay; the
retained-history regression separately exercises offline Core replay. These
bounded cases do not establish exhaustive mixed-deployment qualification.
