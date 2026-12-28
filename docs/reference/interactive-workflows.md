# Signals, queries, and updates

This page explains the first public slice of workflow interactions in the
OCaml API. It is written for someone defining a workflow or a test for the
first time, so it separates three things that are easy to confuse:

| Piece | What it describes | What it does not do yet |
| --- | --- | --- |
| `Signal.t`, `Query.t`, or `Update.t` | A name and the codecs for its typed values | Contact Temporal by itself |
| A `Handler.t` | The OCaml function that handles one definition | Register a handler for a different interaction kind |
| `Temporal.Interaction.t` | An immutable, in-memory dispatcher for local tests | Deliver a message from a live Temporal Server |

The definitions and handler types are available in `Temporal.Signal`,
`Temporal.Query`, and `Temporal.Update`. `Temporal.Interaction` provides the
deterministic local routing path for tests. Native workflow signal delivery is
now available when a handler is attached to `Temporal.Worker.workflow`. Native
query delivery is also implemented at the bridge boundary. Native
updates have an experimental typed slice: a registered one-input handler may
 suspend on a workflow future; acceptance is emitted before it parks and
 completion is emitted when it resumes. PR #266 provides the first focused live proof of the typed
signal/condition path; the recorded seventeen-result Compose baseline is
also covered by the [PR #289 Actions run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29339077368).
The [PR #302 Actions run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29351689638)
first verifies the later long-backoff extension, and the complete [PR #439
Actions run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29824441578)
retains both paths in its historical baseline. The [current evidence audit](live-acceptance-coverage.md)
records the later successful source snapshot and the distinction between
signal-dependent completion and focused tests of already-parked condition wake-up.
The [PR #406 Actions run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29557704643)
also proves an output-only client query against the exact signal-condition run
while it is parked. The complete [PR #434 Actions run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29684113836)
also proves the typed-input query against that parked run, while the [PR #428
Actions run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29676120429)
proves typed update admission and completion. The `interaction_recovery`
live regression (#530) covers queries and an accepted, suspended update after
sticky-cache eviction and after worker replacement; see
[Recovery after eviction and restart](#recovery-after-eviction-and-restart).
The `update_run_close` live regression (#520) pins the typed result every
update caller receives when the run completes, is cancelled, or is terminated
before the update finishes; see
[Update callers when the run closes](#update-callers-when-the-run-closes).
A query is bounded by `Client.query ?rpc_timeout` (default 30 seconds; see
the [client protocol](client-protocol.md#rpc-deadlines-499)); broader
interaction coverage remains future work.

`Temporal.Client.query` is a separate control-plane operation: it asks an
already registered workflow for an output-only query through an exact
workflow/run handle and returns the typed result. `Temporal.Client.query_with_input`
does the same for a query defined with `Query.define_with_input`; it encodes
exactly one argument before transport. Neither method registers or invokes a
handler locally. See the [native client JSON protocol](client-protocol.md) for
the request/response shape and exact-run semantics; output-only query
acceptance is recorded in PR #406 and both query forms are live-verified by PR
#434. Typed update admission/completion is live-verified by PR #428; rejected
unknown updates are covered by PR #432.

## Current status: local handlers and a partial native boundary

`Temporal.Interaction` remains the public, deterministic path for exercising
all three interaction kinds locally. The native bridge accepts a Core
`SignalWorkflow` activation, validates and copies its ordered payloads,
identity, and headers, and dispatches it to the matching handler registered on
the workflow. The callback is queued on that execution's scheduler, so it can
use deterministic workflow APIs and follows the same source ordering as root,
timer, activity, and child continuations.

The native public handler accepts one payload. An activation with zero
payloads, which the Temporal CLI, Web UI, and other SDKs send for a
no-argument signal, is decoded as the canonical `binary/null` unit payload, the
same rule used for workflow start input; a handler whose codec rejects unit
reports its decode error. An activation with multiple payloads is reported as
a `Codec` error instead of dropping data or choosing an arbitrary element.

Signal delivery is deliberately fail-closed in v1 (see
[unknown and undecodable signals](#unknown-and-undecodable-signals)): a signal
with no matching handler, a payload that fails to decode, and a payload list
with more than one element all fail the **workflow task**, not the run. Identity and headers are
validated and retained by the runtime, but the first public handler API exposes
only the typed payload; a later API can add those metadata fields without
changing the transport contract.

Query activations are delivered to a registered handler on the execution owner
Domain and produce a matching query result. `Query.define` creates an
output-only handler; `Query.define_with_input` creates a handler that decodes
exactly one argument. Zero or multiple arguments for a typed handler, and any
non-empty argument list for an output-only handler, produce a typed
non-retryable query failure rather than silently dropping data. Query callbacks
are synchronous and non-suspending; they do not enter the workflow scheduler.

Native update activations are validated and copied in the same way, then routed
by update name to a typed `Temporal.Update.Handler.t`.
`Update.Handler.dispatch_payloads` applies the signal arity rule: zero
payloads, which the Temporal CLI, Web UI, other SDKs, and this SDK's client
send for a no-argument update, decode as the canonical `binary/null` unit
payload; multiple payloads are rejected before validation. It runs the
validator when Core requests it, skips
validation on replay, and emits accepted before invoking the handler. A handler
that awaits a workflow future retains its continuation in the execution-owned
pending map; a later activation emits completed or rejected and removes that
entry. Before acceptance, missing handlers, unsupported input arity, input
codec failures, duplicate pending protocol IDs, and every validator error
become typed rejections, including an `Error.defect` returned by the validator
or an exception it raises: only the read-only validator has run, so nothing
needs to be discarded. After acceptance, a typed non-defect handler error is a
rejection, while a handler exception or defect fails the workflow task and
discards the speculative acceptance and buffered commands (see
[workflow failures](workflow-failures.md)). Focused
native tests prove this behavior; live typed admission/completion and the
missing-handler rejection are verified by PRs #428 and #432.

## The three-step model

An interaction is assembled in three steps:

1. Define a stable name and the codec for each value that crosses the
   interaction boundary.
2. Pair that definition with a typed OCaml callback to make a handler. Update
   callbacks may use ordinary workflow helpers such as `Future.await`.
3. Attach signal, typed query, and/or update handlers to a worker workflow, or
   put handlers in an `Interaction` dispatcher when writing a local test.

The definition and handler preserve the relationship between a Temporal name,
its codec, and its OCaml type. A caller cannot accidentally pass a string to a
handler that was defined for bytes without receiving a typed codec error. The
native transport and the remaining handler/response lifecycles are described
in the [native interaction design](../design/native-interactions.md). Signal
and typed query activation delivery plus two-phase update responses are
implemented. Output-only query acceptance is live-verified by PR #406, both
query forms by PR #434, typed update admission/completion by PR #428, and
query and suspended-update recovery after eviction and restart by the #530
regression. The remaining live boundaries are query deadlines and broader
handler policies.

## Definitions

Each definition pairs a validated Temporal name with the codec for values that
cross the interaction boundary:

```ocaml
let approval =
  Temporal.Signal.define
    ~name:"approval"
    ~input:Temporal.Codec.string

let status =
  Temporal.Query.define
    ~name:"status"
    ~output:Temporal.Codec.string

let status_for_user =
  Temporal.Query.define_with_input
    ~name:"status-for-user"
    ~input:Temporal.Codec.string
    ~output:Temporal.Codec.string

let add_tool =
  Temporal.Update.define
    ~name:"add-tool"
    ~input:Temporal.Codec.string
    ~output:Temporal.Codec.string
```

The public shapes are:

```text
Signal.define : name:string -> input:'a Codec.t -> 'a Signal.t
Query.define  : name:string -> output:'b Codec.t -> 'b Query.t
Query.define_with_input : name:string -> input:'a Codec.t ->
                          output:'b Codec.t -> ('a, 'b) Query.typed
Update.define : name:string -> input:'a Codec.t -> output:'b Codec.t
                -> ('a, 'b) Update.t
```

The name must be non-empty, NUL-free, valid UTF-8, and no longer than the
bridge's 65,536-byte identifier limit. Constructing a definition does not
register a worker or contact Temporal. It creates an immutable typed
description that can be reused by ordinary helper functions and handler
registration. An invalid name raises `Invalid_argument` because it is a
programmer or configuration defect detected while building the workflow,
not a routine runtime failure.

Signals carry one input and do not return a result. Output-only queries return
one typed value; typed queries receive exactly one typed input and return one
typed value. Updates carry one input, run an optional validator, and return one
typed result.

### Codecs and payloads

A codec is the explicit boundary between an OCaml value and the payload that
the interaction dispatcher routes. On the way into a handler, the dispatcher
encodes the caller's value and the handler decodes that payload. On the way
out, it encodes the handler's result and the caller decodes it with its
definition. Encoding metadata is checked before a decoder runs, so a caller
using a definition with a different encoding receives `Error` instead of
silently interpreting the bytes as another type.

`Temporal.Codec.string` uses Temporal's `json/plain` payload encoding. That is
one payload choice, not a requirement that Temporal or the private OCaml/Rust
bridge use JSON for every message. Applications can define another payload
codec with `Temporal.Codec.make` when the value needs a different encoding.

## Handlers and ordinary helper functions

Handlers are ordinary OCaml functions returning `result` values. They can be
wrapped by normal helpers without a registration-specific class or callback
interface:

```ocaml
let approvals = ref []

let approve state value =
  state := value :: !state;
  Ok ()

let approval_handler =
  Temporal.Signal.Handler.make approval (approve approvals)

let status_handler =
  Temporal.Query.Handler.make status (fun () ->
      Ok (String.concat "," !approvals))

let non_empty_tool_handler update run =
  Temporal.Update.Handler.make
    ~validator:(fun value ->
      if String.equal value "" then
        Error (Temporal.Error.defect ~message:"tool name is empty")
      else Ok ())
    update run

let add_tool_handler =
  non_empty_tool_handler add_tool (fun value ->
    Ok (String.uppercase_ascii value))
```

To deliver a signal through a native workflow worker, attach its handler when
registering the workflow:

```ocaml
let workflow =
  Temporal.Workflow.define ~name:"agent" ~input:Temporal.Codec.unit
    ~output:Temporal.Codec.string (fun () -> Ok "ready")

let registered =
  Temporal.Worker.workflow
    ~signals:[ approval_handler ]
    ~queries:[ status_handler ]
    ~updates:[ add_tool_handler ]
    workflow
```

The same `Temporal.Worker.workflow` registration accepts all three handler
lists independently. Each list is optional, and a handler is private to this
workflow registration; a name is not made available to every workflow in the
worker. The execution mode depends on the interaction kind:

- A matching signal activation is queued on the workflow's owner scheduler,
  never called from Rust or a native callback thread. Signal handlers return
  `(unit, Temporal.Error.t) result` and can call deterministic workflow
  helpers, including operations that suspend. Their commands are included in
  the containing workflow-task completion.
- A query handler is invoked synchronously on the execution owner Domain with
  that execution's context installed, so it can read execution-local state
  through `Temporal.Workflow_context.Local.get`. It does not enter the
  workflow scheduler and runs in the SDK's read-only mode (see
  [Read-only enforcement](#read-only-enforcement)): it cannot await a
  pending future, schedule an activity or timer, or change SDK-managed
  workflow state. Its encoded result is returned as the query response
  rather than as a workflow-task command.
- An update handler currently has one input. Its validator runs before the
  implementation for a live request, in the same read-only mode as a query,
  and is skipped when Core replays an already-validated update. The runtime emits acceptance before a handler can
  suspend, then retains only the suspended continuation keyed by Core's
  `protocol_instance_id` until a later activation completes it.

The `ref` above is deliberately small synthetic-test state. It demonstrates
that a handler can close over ordinary OCaml values; it is not a substitute
for replay-safe workflow state and it is not synchronized for concurrent
Domains. Keep a local `Interaction` dispatcher and its callback-owned mutable
state on one Domain. The native worker already runs each registered handler on
its execution's owner scheduler, but a module-level value captured by a handler
is still shared by every execution the worker runs and is not reconstructed by
replay.

For state that belongs to each workflow execution, use
`Temporal.Workflow_context.Local` instead of a module-level mutable value:

```ocaml
let approval_state = Temporal.Workflow_context.Local.create ()

let approval_handler =
  Temporal.Signal.Handler.make approval (fun value ->
    Temporal.Workflow_context.Local.set approval_state value)
```

The key is created alongside the workflow definition, but its value is stored
in the current execution context. `Local.get` and `Local.set` return typed
errors when called outside workflow execution. Values must remain deterministic
and replay-safe: do not use a local slot to hide wall-clock reads, randomness,
I/O, or process-global state.

The definition and callback are existentially paired inside each handler. A
registry can therefore store handlers for different OCaml types without an
unsafe cast, while each handler still decodes with the codec that belongs to
its definition.

## Dispatch order and results

The local dispatcher follows a fixed sequence. Native signal delivery preserves
the same name lookup, codec, callback, and typed-error rules while adding
scheduler ownership:

| Operation | Local sequence | Result |
| --- | --- | --- |
| Signal | Encode input, find the named handler, decode input, invoke the callback | `(unit, Error.t) result` |
| Query | Find the named handler, invoke its read-only callback, encode its output, decode it with the caller's definition | `('output, Error.t) result` |
| Update | Encode input, find the named handler, decode input, run the validator, invoke the implementation, encode output, decode it with the caller's definition | `('output, Error.t) result` |

An update validator runs after input decoding and before the implementation. A
validator that returns `Error` prevents the implementation from running, so
the rejected request cannot perform an update-side state change. Validators
must be read-only and non-suspending. Query callbacks have the same
read-only, non-suspending contract. The dispatcher cannot make a callback safe
by blocking an OS thread or by silently moving it to another scheduler; a
native worker instead runs both callbacks in the read-only mode described
next.

### Read-only enforcement

Replay never runs a query and skips every validator, so any state a query
handler or validator changed would exist on the live path only, and a later
command would then differ from the one replay produces. A native worker
therefore runs both callbacks in one read-only mode (#513) that rejects
every SDK operation that would change replay-sensitive state, emit a
command, or suspend, before it changes anything:

| Operation in a query handler or validator | Result |
| --- | --- |
| `Workflow.set_cancellation_policy` | Typed defect. The run keeps its current policy. |
| `Workflow_context.Local.set`, `Workflow.random_int`, `random_float`, `random_bytes`, `uuid4` | Typed defect; the value and the random stream are unchanged |
| `Workflow.start_sleep` and `sleep` (scoped or not, zero duration included), `Activity.start`/`start_handle`/`start_local`, `Child_workflow.start`/`start_handle`, `Workflow.signal_external_workflow`, `Workflow.cancel_external_workflow` | Ready future or handle holding a typed defect; no command and no sequence number |
| `Activity.cancel`, `Child_workflow.cancel` of a pending operation, `Scope.create`, `Scope.cancel`, `Scope.on_cancel`, `Scope.await`, `Condition.wait_until` | Typed defect; nothing is cancelled, created, or waited on |
| `Future.await` of a pending future | The future's outside-scheduler error; the callback never suspends |
| `Workflow.patched`, `deprecate_patch`, `upsert_search_attributes`, `upsert_typed_search_attributes`, `upsert_memo`, `continue_as_new` | `Invalid_argument`, as for their other programmer misuse; no decision, marker, or command |
| `Future.map`, `map_error`, `both`, `all`, `race`, `first` over a workflow future | `Invalid_argument`; no callback is registered or queued |

A raised rejection is caught at the callback boundary: the query fails or
the update is rejected, and the workflow task is unaffected. Reads keep
working: `Local.get`, a ready future's result, `Future.peek`,
`Scope.is_cancelled` and `Scope.check` on the execution's own scopes,
`Workflow.info`, `now`, `start_metadata`, and `is_replaying`. The mode ends
when the callback returns or raises, so an accepted update's implementation
runs normally and may mutate state, emit commands, and suspend.

The boundary is the SDK's own state. The SDK cannot intercept an OCaml
`ref`, a mutable record or object, a module-level value, I/O, or a foreign
call made by the callback, so application authors still owe read-only,
deterministic handlers; this is not a language sandbox. Keep replay-relevant
state in `Workflow_context.Local`, which the mode protects.
`test/runtime/test_read_only_mode.ml` checks that queries and rejected or
raising validators leave the durable commands of a run unchanged, live,
after eviction, and on replay with validation skipped.

Expected operational failures are returned as `Error error` values. Callback
exceptions are caught at the handler boundary and converted to a non-retryable
`Defect`; they must not escape through the dispatch loop.

## Building and calling a dispatcher

`Interaction.create` copies each handler list into a persistent map. It either
returns a complete dispatcher or returns an error; it never returns a partial
registry:

```ocaml
let run_local_test () =
  match Temporal.Interaction.create
          ~signals:[ approval_handler ]
          ~queries:[ status_handler ]
          ~updates:[ add_tool_handler ]
          () with
  | Error error -> Error error
  | Ok interactions ->
      let accepted = Temporal.Interaction.signal interactions approval "yes" in
      let current = Temporal.Interaction.query interactions status in
      let changed = Temporal.Interaction.update interactions add_tool "search" in
      Ok (accepted, current, changed)
```

In a real test, match each result and assert the expected value or inspect
`Temporal.Error.view error`. The example returns results rather than using
`failwith`, because routine interaction failures belong in the typed error
channel. Exceptions are reserved for programmer defects and violated internal
invariants.

Registration and routing have these rules:

- Names must be unique within signals, within queries, and within updates.
  The same string may be used once in each kind because Temporal treats the
  three kinds as separate namespaces.
- A call made with a definition whose name has no local handler returns a
  non-retryable `Workflow` error for signals and queries, or an `Update` error
  for updates.
- A name match with incompatible *input* encoding metadata returns a typed
  `Codec` error before the callback is invoked, because the handler decodes
  its input before calling it.
- A name match with incompatible *output* encoding metadata is detected only
  after the handler has run, when the caller decodes the result. For a query
  the read-only callback has already executed; for an update the validator and
  implementation have already run and any state change they made stands, even
  though the caller receives a typed `Codec` error instead of the result.
- A duplicate registration returns a non-retryable `Defect` from
  `Interaction.create`.
- A validator's own `Error` is returned unchanged and its implementation is
  not called. A callback exception is translated to a non-retryable `Defect`.

Calls on one owning Domain are synchronous and are observed in submission
order. `Interaction` does not add a hidden queue, background thread, fiber, or
lock. Its maps are immutable after construction, but callback-owned mutable
state is not synchronized; do not invoke one dispatcher concurrently from
multiple Domains. This local module is a deterministic routing primitive, not
the SDK's supervisor actor or a replacement for the future workflow scheduler.

## Native delivery boundary

The first native signal-handler slice is implemented. `Worker.workflow` carries
its handler list into the private runtime registration, and each
`SignalWorkflow` activation is validated before the matching callback is queued
on the execution scheduler. The handler sees exactly one decoded payload in the
public API. A missing name, malformed arity, or a codec failure fails the
workflow task under the fail-closed policy below; a typed error returned by the
callback keeps its own classification. The handler's ordinary workflow commands
are returned in that activation's completion.

The supervisor remains the sole owner of the Rust handle graph, and native
readiness is observed through its scheduler-safe boundary. Rust never calls an
OCaml closure. The focused runtime tests prove scheduler delivery, metadata
retention, and fail-closed handling. PR #266 established the first focused
live signal/condition acceptance, and the recorded seventeen-result baseline
is covered by the [PR #289 Actions run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29339077368).
Native query delivery now uses the same private registration path:
query IDs, repeated arguments, and headers are retained, handlers run
synchronously on the owner Domain, and argument arity is checked by the
registered output-only or typed handler rather than discarded. The remaining native
interaction work is:

- live checks that a graceful worker shutdown releases suspended update
  handlers (recovery after eviction and worker replacement is covered, see
  below);
- query deadlines;
- live update deadline and retry scenarios beyond the verified admission,
  completion, rejection, and recovery paths.

### Recovery after eviction and restart

`test/integration/interaction_recovery` (#530, run by
`make test-temporal-live-regressions`) verifies against a live server that:

- a query answers from state rebuilt by replay, both after Core evicts the run
  from a one-entry sticky cache and in a fresh worker process;
- an update accepted while its handler is suspended stays accepted and not
  completed across eviction and replacement, then completes exactly once on
  the same run with the same update ID once the signal it waits for arrives;
  a handle re-attached with that update ID returns the same result;
- replaying an accepted update does not run its validator again, while new
  requests are still validated (Core passes `run_validator = false` for
  updates replayed from history);
- queries and validator-rejected updates add no history events: apart from
  workflow-task events, the recovered runs' histories, including payloads,
  update outcomes and the timer duration, equal a control run that had none
  of them.

No runtime defect was found by this suite.

### Unknown and undecodable signals

The v1 policy is fail-closed. Any client that can signal the namespace can
record a signal in a run's history, and the SDK will not silently drop one it
cannot apply:

| Signal delivered to a native worker | Outcome |
| --- | --- |
| No handler registered under the signal's name | Failed workflow task (`Defect`), no commands |
| Payload the handler's codec cannot decode, including zero payloads for a non-unit codec | Failed workflow task (`Codec`), callback not run |
| More than one payload | Failed workflow task (`Codec`), callback not run |
| Callback raises or returns a `Defect`, `Bridge`, or `Codec` error | Failed workflow task |
| Callback returns any other typed error, such as a `Workflow` error | Terminal workflow failure; the run closes as Failed |

A failed task discards that activation's commands and leaves the run open,
with a bounded diagnostic (an unknown signal's name is quoted up to 256 bytes)
in the workflow-task failure. Because the signal is already in history, every
replay fails the same way, so the run makes no progress until a worker with a
matching handler and codec is deployed, or an operator resets the run to an
event before the signal or terminates it. Treat a mistyped signal name or a
payload sent with another encoding as a deployment incident: the
`workflow_signal_unhandled` and `workflow_task_failed` events (see
[observability](observability.md)) identify it.

Fail-closed is chosen over dropping or buffering because a worker that
silently ignores a signal another worker version applies would let the two
diverge on replay, and because the typed handler API has no channel for a
signal it cannot type. Wrong arity is classified with decode failures rather
than as a terminal workflow failure so that a malformed sender can never close
a run that a corrected worker could still complete.

### Handler races with completion and cancellation

The SDK does not wait for unfinished handlers. With
[`Workflow.Propagate`](durable-operation-policies.md#workflow-cancellation),
the run can stay open for operation cancellations. From the activation
that delivers cancellation, the runtime ignores signals, rejects incoming
updates with a `Cancelled` error and continues to serve read-only queries.
Suspended handlers cannot resume to run cleanup ([#514]).

The following cancellation rows describe the default
`Workflow.Immediate` policy. The deterministic race matrix in
[`test/runtime/test_race_matrix.ml`](../../test/runtime/test_race_matrix.ml)
feeds scripted Core activations to the workflow runtime and pins these
outcomes. "Same activation" means Core delivered the jobs in one workflow
task; Core orders signal and update jobs before timer, activity, child, and
cancellation jobs.

| Ordering | Worker commands | Update outcome |
| --- | --- | --- |
| Suspended update finishes before the root completes | `accepted`, then `completed`, then `Complete_workflow` | Completed |
| Handler and root timers fire in one activation, handler's first | `completed`, `Complete_workflow` | Completed |
| Non-suspending update and root completion in one activation | `accepted`, `completed`, `Complete_workflow` | Completed |
| Validator rejects in the activation where the root completes | `rejected`, `Complete_workflow` | Rejected |
| Suspended update when the root completes or the run is cancelled | `accepted` earlier; then only the terminal command | Abandoned |
| Handler and root timers fire in one activation, root's first | `Complete_workflow` only | Abandoned (known gap [#962]) |
| Update and `Cancel_workflow` in one activation | `Cancel_workflow_execution` only; handler not invoked | Unanswered (known gap [#962]) |
| Signal and `Cancel_workflow` in one activation | `Cancel_workflow_execution` only; handler not invoked | n/a (known gap [#962]) |

An abandoned update is accepted, and its completion is never sent. When the run
closes, the Temporal Server fails the caller's pending update request; see
[Update callers when the run closes](#update-callers-when-the-run-closes). A
replay with `run_validator = false` reproduces each accepted row exactly even
when the validator would now reject, because a replayed update follows its
recorded acceptance.

### Update callers when the run closes

`test/integration/update_run_close` (#520, run by
`make test-temporal-live-regressions`) closes real runs against Temporal
Server 1.32 while an update is unfinished, and pins what every caller
receives. No caller hangs: each result arrives within 10 seconds of the close
(in practice well under one second), and the suite fails with a named error
otherwise.

| Update state when the run closes | How the run closes | Caller result |
| --- | --- | --- |
| Accepted, handler suspended | Body completes (`Completed`) | `Error`: category `` `Update ``, non-retryable, `error_type = Some "AcceptedUpdateCompletedWorkflow"`, no RPC status |
| Accepted, handler suspended | Cancellation (`Cancelled`) | Same as above |
| Accepted, handler suspended | Termination (`Terminated`) | Same as above |
| Admitted, not yet accepted | Termination | `Error`: category `` `Bridge ``, non-retryable, RPC status `` `Not_found `` |

The accepted-update failure is the update's own outcome, set by the server
with the message "Workflow Update failed because the Workflow completed before
the Update completed." The same result is returned to a `wait_update` that was
already polling when the run closed, to a later `wait_update` on the same
handle, and to a `start_update` that re-attaches with the same update ID after
the close. History records the acceptance and no completion. The suite closes
the run only after the SDK's `temporal.sdk.bridge` debug records show the
first caller's poll submitted to the native transport and still unanswered
after a full one-second await slice, with no other client call in between.
That proves `wait_update` is blocked on an outstanding poll RPC when the close
is sent. It does not prove the server had registered the poll, because
Temporal does not expose pending update polls.

For an admitted update the server aborts the in-flight request ("workflow
update was aborted by closing workflow", gRPC `aborted`). Temporal Core's
client retries `aborted` as transient, so the retried request finds the run
closed and the caller receives `` `Not_found ``, as does any later
`start_update` with that update ID. The update was never accepted, history
has no update event, and no retry can make it run. The suite makes the
admitted state observable without timing: the run's only worker is stopped
after its first task, so the pending workflow task `describe` then reports
can only be the speculative task the server schedules for the update. The
same caller result is expected for the unanswered [#962] ordering (an update
in the activation that cancels the workflow), but that ordering is not
produced live.

[#514]: https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/issues/514
[#962]: https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/issues/962
