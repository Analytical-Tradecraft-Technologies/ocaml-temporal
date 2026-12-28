# Writing workflows in OCaml

The public API is the `Temporal` module. You write a workflow as an ordinary
OCaml function from a typed input to `('output, Temporal.Error.t) result`, then
register that function with a `Temporal.Workflow.t`. Activities use the same
function shape. There is no workflow base class, callback interface, or special
syntax to learn.

The one unusual part is waiting. A call such as `Temporal.Future.await` looks
like a normal function call, but when its value is not ready the SDK suspends
only the current workflow fiber. It does not block an operating-system thread,
and the workflow author never handles an effect constructor or a saved
continuation. OCaml 5 algebraic effects implement that suspension privately.

This guide describes the API that compiles today and labels its execution
boundary honestly:

| Target | What it is useful for today |
| --- | --- |
| `Temporal.Testing` | Unit tests of workflow logic: runs registered workflows, activities (real or stubbed), timers, child workflows, signals, queries, updates, and continue-as-new in-process with a time-skipping virtual clock. See [Test workflows in-process](#test-workflows-in-process). |
| `mock://...` | Fast in-memory checks of client and worker plumbing: request validation, registration, codecs, and handle lifecycle. It is **not** a workflow test environment; see below. |
| `http://...` or `https://...` | The OCaml-owned native client/worker path backed by Rust Temporal Core. The current native command slice handles activity, timer, terminal, cancellation, cache, and two-stage child-resolution paths. It is covered by focused bridge and adapter tests. |
| Live Compose acceptance | Real PostgreSQL and Temporal Server validation with two separate OCaml binaries: a public worker and a public client driver. It asserts a fan-out activity result, a timer-then-activity result, and a parent awaiting a timer-owning child workflow. |

`mock://` is not a workflow test environment. A mock client records each start
and `Temporal.Client.wait` echoes the encoded start input back as the output,
without running any workflow; it returns `Completed` only when the workflow's
output codec can decode that echoed input, and a codec error otherwise. A mock worker dispatches one
synthetic task per registered definition with an empty `binary/null` payload,
unrelated to anything a mock client started. If the implementation's input
codec accepts that payload (for example `Codec.unit`), the worker calls the
implementation, so its side effects do run, but outside a workflow context: `Activity.start`, `Workflow.sleep`, `Scope.create`,
and similar operations return an "outside a workflow" defect (`Workflow.patched`
and `Workflow.upsert_search_attributes` raise `Invalid_argument`), and a
`Codec.string` input fails to decode. Queries and updates against a mock
client return typed errors. A `mock://` test that appears to pass therefore
says nothing about workflow logic.

To unit-test workflow code, use `Temporal.Testing`, described in [Test
workflows in-process](#test-workflows-in-process): it runs the same workflow
runtime as a native worker without a server. For end-to-end confidence, run a
worker with an `http://` or `https://` target against a real Temporal Server,
such as a local development server or the repository's PostgreSQL Compose
stack (`make test-temporal-integration`). The live Compose target proves the
listed paths through a real Temporal Server; it does not yet cover every
failure, recovery, or child-workflow scenario.

## The direct-style model

There are three values to keep distinct:

- A `result` is an ordinary OCaml value. `Ok value` means the operation
  succeeded and `Error error` means it produced an expected SDK or Temporal
  failure.
- A `Temporal.Future.t` is a workflow-owned value that may become a result in
  a later response from Temporal. Creating one schedules work; it does not
  wait.
- `Temporal.Future.await future` turns that future into a result. If the future
  is already ready, it returns immediately. Otherwise the private scheduler
  suspends the current workflow fiber and resumes it when Temporal supplies the
  matching completion.

This lets workflow code read from top to bottom while retaining Temporal's
durable execution model:

The `summarize` value below is the typed activity reference defined later in
this guide.

```ocaml
let summarize_document document =
  let open Temporal.Result_syntax in
  let* summary = Temporal.Activity.execute summarize document in
  let* () = Temporal.Workflow.sleep (Temporal.Duration.of_ms 10L) in
  Ok summary
```

`Activity.execute` is the convenient form of “start this activity, then await
it”. If the activity is still running, the function above is suspended at that
line and the worker can run other workflow fibers. It is not equivalent to
holding a mutex or sleeping a native thread. The same rule applies to
`Workflow.sleep` and `Child_workflow.execute`.

`Temporal.Result_syntax` provides only the standard `result` operators. Its
`let*` makes it easy to stop on the first expected error; it does not add a
second monad or expose the effect scheduler.

### Future ownership and shutdown

Every `Temporal.Future.t` belongs to the workflow execution that created it.
It is a handle to that execution's deterministic completion, not a general
purpose promise that can be shared with application threads or retained as a
long-lived cache entry. Combinators such as `Future.map`, `Future.both`, and
`Future.all` preserve the same workflow ownership.

When an execution completes, is evicted, is cancelled, or shuts down, its
pending futures and captured continuations are disposed. Callback work that is
already queued for that owner becomes inert; it must not run workflow code
after the owner has ended. This is part of the scheduler's cleanup contract,
not a signal that a queued callback can safely be reused by another execution.

Drop future handles when their workflow ends. Do not call `Future.await`,
register more composition, or use a retained handle to coordinate unrelated
work after its owner has shut down. If code needs a result outside the
workflow, have the owning workflow return that result through its normal
completion path and keep the application-level value rather than the future
handle.

### Workflow-local conditions

`Temporal.Condition.wait_until` is the direct-style way to wait for
workflow-local state. It is deliberately different from a timer or a future
returned by an activity: it emits no Temporal command and creates no history
event. The SDK checks the predicate immediately. If it is false, only the
current workflow fiber is parked; the activation can continue running other
fibers and handlers.

```ocaml
let wait_for_approval approved_by_signal =
  let open Temporal.Result_syntax in
  let* () =
    Temporal.Condition.wait_until (fun () ->
      Option.is_some !approved_by_signal)
  in
  Ok (Option.get !approved_by_signal)
```

The predicate should be a quick, deterministic read of workflow state. A
signal handler or another runnable workflow fiber can mutate that state; after
the activation's queued work drains, the SDK rechecks waiting predicates in
registration order. A predicate that becomes true in that same activation
therefore resumes before the activation is returned to Temporal. If the state
has not changed, the waiter remains pending for a later activation. Do not
perform network I/O, read wall-clock time, sleep an OS thread, or call a
suspending SDK operation from a condition predicate; use an activity, child
workflow, timer, or future for those operations.

When a predicate can report an expected application failure, use
`Temporal.Condition.wait_until_result`:

```ocaml
let wait_for_valid_state state =
  Temporal.Condition.wait_until_result (fun () ->
    if valid_state !state then Ok true
    else Error (Temporal.Error.codec ~message:"state is invalid"))
```

Both forms return `(unit, Temporal.Error.t) result`. An exception raised by a
predicate is contained and returned as a typed non-retryable defect.

To give up after a while, pass `~timeout` (#1134). The bound is a durable
workflow timer, so it is the one case where a condition records history: a
`` `Timeout `` error ("workflow condition timed out") is returned if the timer
fires while the predicate is still false, and a wait that is satisfied first
cancels its timer (`TimerCanceled`), leaving nothing pending:

```ocaml
let wait_for_approval_or_give_up approved_by_signal =
  match
    Temporal.Condition.wait_until
      ~timeout:(Temporal.Duration.of_minutes 30L)
      (fun () -> Option.is_some !approved_by_signal)
  with
  | Ok () -> Ok (Some (Option.get !approved_by_signal))
  | Error error when Temporal.Error.kind error = "timeout" -> Ok None
  | Error error -> Error error
```

If the predicate holds when the waiter wakes, the wait succeeds even when the
timer fired in the same activation. A zero timeout records no timer and
checks the predicate once. A
condition is owned by one workflow execution and is removed when that
execution completes, is evicted, or shuts down; stale callbacks cannot wake a
finished workflow or retain its state.

Child-workflow code is valid in the synthetic runtime and the semantic command
translator. The native adapter also represents the complete two-stage
resolution lifecycle: a successful start acknowledgment records the child run
ID, and a later terminal resolution resumes the parent future. Focused tests
cover success, start failure, final-before-start, duplicate sequences, and
lease retirement. The live Compose fixture now also covers one parent calling
`Child_workflow.execute` and receiving a successful child result after the
child's durable timer. The live Compose fixture also covers propagated child
failure, child cancellation, child retry, and duplicate-ID child-start failure;
the complete [PR #351
run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29434016013) additionally
verifies exact parent and child replay through worker replacement. Broader
child failure recovery remains a separate acceptance scenario.

## 1. Write a deterministic OCaml function

Start with ordinary functions and return expected failures as values:

```ocaml
let normalize name = String.trim name

let greeting input =
  let name = normalize input in
  if String.equal name "" then
    Error
      (Temporal.Error.make ~category:`Workflow ~non_retryable:true
         ~message:"name must not be empty" ())
  else
    Ok ("Hello, " ^ name)

let greeting_workflow =
  Temporal.Workflow.define
    ~name:"greeting"
    ~input:Temporal.Codec.string
    ~output:Temporal.Codec.string
    greeting
```

`Workflow.define` pairs the stable Temporal workflow type name with input and
output codecs and the local implementation. `normalize` is just a helper
function; it needs no registration or special syntax. `Workflow.remote` makes
a typed reference to workflow code owned by another worker and has no local
implementation, so it cannot be registered in `Temporal.Worker.create`.
`Temporal.Result_syntax` supplies `let*` for sequencing these ordinary
`result` values; it does not introduce a second effect system.

The function above returns an `Error.t` value instead of raising an exception.
Its `Workflow` category makes the empty name a deliberate business failure:
the workflow execution fails and `Temporal.Client.wait` returns its `Failed`
outcome. Do not use
`Error.defect` for input validation. A propagated `Defect`, `Bridge`, or
`Codec` error fails only the current workflow task, which Temporal retries
while the run stays open so that corrected code can replay it. See
[Workflow task and execution failures](../reference/workflow-failures.md).

That is the normal way to report an expected workflow failure. Pattern-match
when the caller needs to choose a recovery path, or use `let*` when the error
should finish the workflow:

```ocaml
let greet_or_explain input =
  match greeting input with
  | Ok value -> Ok value
  | Error error ->
      Ok ("The greeting could not be created: " ^ Temporal.Error.message error)
```

If a caller needs the original cause chain, use
[`Temporal.Error.forward`](../reference/workflow-failures.md#forwarding-a-failure)
on the error from a failed activity or child workflow. This can expose
sensitive details in workflow history and change which failures trigger
a workflow retry.

Exceptions are reserved for programmer defects and broken internal invariants.
The worker boundary catches an unexpected exception and reports a structured
failure; workflow code should not use exceptions as its ordinary branch or
retry mechanism. In activity code, an exception escaping the callback becomes
a **non-retryable** application failure of type `ocaml_exception`: the retry
policy does not apply, so the first raise fails the activity. Catch exceptions
from libraries that raise on transient conditions (for example
`Unix.Unix_error` or `Sys_error`) and return a retryable `Error` instead. The
failure includes the OCaml backtrace when `Printexc.record_backtrace` is on.

Workflow code must be deterministic during replay. Temporal may run the same
function again from its recorded history, so a different decision on the
second run would produce a different workflow. In workflow code, prefer pure
OCaml values and SDK operations:

| Safe in a workflow | Put it in an activity (or wait for a replay-safe SDK API) |
| --- | --- |
| String/list calculations and immutable data | Network calls, filesystem access, or subprocesses |
| `Activity.start`, `Child_workflow.start`, timers, and future combinators | `Unix.gettimeofday`, `Random`, or another unrecorded clock/random source |
| IDs derived from workflow input and explicit constants | Reading mutable process-global state or environment to choose a command |
| Iteration over an ordered list | Iteration over a hash table or other unordered collection when order affects commands |

Activities are the place for external work such as calling an LLM. The
activity result is recorded by Temporal, so replay can use that recorded result
without calling the external service again.

### Random values and generated IDs

`Workflow.random_int`, `random_float`, `random_bytes` and `uuid4` draw from a
stream that Temporal seeds for each run (#1155). Replay sees exactly the same
values, and a workflow reset continues with the reset's recorded seed, so
these are the replay-safe replacements for `Random`. A common use is a fan-out
whose child workflow IDs must differ between runs but stay identical on
replay:

```ocaml
let summarize_all documents =
  let open Temporal.Result_syntax in
  let* children =
    List.fold_left
      (fun children document ->
        let* children = children in
        let* id = Temporal.Workflow.uuid4 () in
        Ok
          (Temporal.Child_workflow.start ~id:("summarize-" ^ id) summarize_child
             document
          :: children))
      (Ok []) documents
  in
  Temporal.Future.await (Temporal.Future.all (List.rev children))
```

Draw in a deterministic order (here, the order of the input list:
`List.fold_left` draws and starts each child in turn, and `List.rev` restores
that order for the results), because
the stream is shared by every draw in the run. A UUID drawn this way is not a
security token: the seed is recorded in the run's history. There is no
generic "side effect" API for reading the outside world; run such code in a
local activity, whose result is recorded.

### Update indexed search attributes and the memo

Workflows can publish indexed search attributes by emitting one deterministic
merge command. Temporal Server decodes search-attribute values itself, with
its default converter rather than the worker's codecs, so each value must be
the `json/plain` encoding of the attribute's registered type. A typed
`Temporal.Search_attribute` key (#1154) pairs the registered name with that
type and always produces the right encoding:

```ocaml
let agent_status = Temporal.Search_attribute.keyword "agent_status"
let review_count = Temporal.Search_attribute.int64 "review_count"

let classify_workflow () =
  Temporal.Workflow.upsert_typed_search_attributes
    [ Temporal.Search_attribute.set agent_status "ready";
      Temporal.Search_attribute.set review_count 2L ];
  Ok "classified"
```

The keys cover every indexed type: `text`, `keyword`, `int64`, `double`,
`bool`, `datetime` (an RFC 3339 UTC timestamp) and `keyword_list`.
`Search_attribute.unset` removes an attribute. `Search_attribute.encode`
produces the raw list for `Client.start ~search_attributes`, and
`Search_attribute.decode` reads a typed value back from
`Workflow.start_metadata` or `Client.describe`. A key does not register its
name: register it in the namespace first, for example with
`temporal operator search-attribute create`.

`Temporal.Workflow.upsert_search_attributes` remains the raw escape hatch:
its values are ordinary `Temporal.Payload.t` values, such as the output of
`Temporal.Codec.string`, `Temporal.Codec.int`, or `Temporal.Codec.bool`. A
`binary/null` payload, such as `Temporal.Codec.option` encoding `None`, removes
the key. A custom codec made with `~encoding:"json/plain"` that emits valid
JSON of the registered type is accepted like a built-in one. Any other
encoding, such as `Temporal.Codec.bytes` (`binary/plain`) or a custom encoding
name, is rejected by the server with `BAD_SEARCH_ATTRIBUTES`; that fails the
workflow task on every retry until the workflow code is corrected. Keys must
be unique, non-empty, valid UTF-8 strings no longer than 65,536 bytes; invalid
keys, and typed updates that cannot be encoded, are programmer errors and are
rejected before the command is buffered. Upserting an empty list is a no-op
and emits no command, so a filtered list of changed attributes can be passed
directly.

`Temporal.Workflow.upsert_memo` merges values into the run's memo the same
way, through Core's `ModifyWorkflowProperties` command. Memo values are not
indexed or decoded by the server, so any codec may write them; the exact
`binary/null` payload removes a key. A later `continue_as_new` gives the
successor the merged memo, which `Client.describe` and the successor's
`Workflow.start_metadata` then report.

Both updates are recorded in workflow history, replayed from it, and become
visible to `Client.describe` and Temporal's visibility layer after the
workflow task completion is accepted. Calling them does not perform network
I/O, read wall-clock time, or mutate process-global state, which keeps replay
deterministic. The [typed search-attribute
regression](../../test/integration/search_attributes/README.md) checks them
against a live server.

### Introduce a new branch with a patch marker

When deployed workflow code must make a new command-producing decision, guard
the change with one stable patch ID:

```ocaml
if Temporal.Workflow.patched ~id:"agent.add-review-step.v1" then
  review_draft draft
else Ok draft
```

New executions take the `true` branch and record the marker. Replay of a
history that already contains the marker also takes that branch; replay of an
older history without it takes the `false` branch. A helper can call
`patched` like an ordinary OCaml function because the SDK keeps the decision
inside the current workflow execution.

Treat the ID as permanent history data: use a source-code constant, never
reuse it for a different change, and do not derive it from configuration or
other mutable state. After marker-free histories can no longer replay through
this point, replace the conditional with
`Temporal.Workflow.deprecate_patch ~id:"agent.add-review-step.v1"` and keep the
new behavior unconditional. Removing that deprecation call is a later step,
after every non-deprecated marker history has been drained, migrated, or
otherwise proven safe. See
[workflow patching](../reference/workflow-patching.md) for both migration gates,
the bridge contract, and the current live-evidence boundary.

## 2. Use typed codecs

Temporal stores values as payloads: bytes plus metadata naming the encoding.
Temporal does not require JSON and does not inspect the payload body. The
built-in codecs are:

- `Temporal.Codec.string`, `int`, `int64`, `bool`, and `float`, using the
  interoperable `json/plain` encoding (one JSON value per payload, as the
  default data converters of the other Temporal SDKs write it);
- `Temporal.Codec.json` for an arbitrary `Yojson.Safe.t` document, and
  `Temporal.Codec.json_conv ~to_json ~of_json` for application types such as
  records, lists, or pairs that convert to and from `Yojson.Safe.t`, both also
  `json/plain`;
- `Temporal.Codec.bytes`, using `binary/plain`;
- `Temporal.Codec.unit`, using `binary/null`; and
- `Temporal.Codec.option codec`, which uses the nested codec for `Some` and
  `binary/null` for `None`. When the nested codec would itself produce a
  `binary/null` payload — as `unit` and a nested `option`'s own `None` do — the
  `Some` value is wrapped in a distinct `binary/x-ocaml-optional` envelope so that
  `Some ()`, `Some None`, and `None` remain distinguishable on decode. Ordinary
  values such as `Some "text"` keep their interoperable encoding untouched.

`Codec.option` is deliberately *injective*: decoding always recovers the exact
value that was encoded. For every option type that another-language SDK can
represent — `string option`, `int option`, and so on — this is also the fully
interoperable representation (`None` is the standard `binary/null` nil; `Some v`
is the inner codec's own encoding). As an input, `None` is sent as one
`binary/null` argument, as the other SDKs send a nil value, so a Python
activity declared `def lookup(customer_id: Optional[str])` receives `None`.
Only `Codec.unit` inputs are sent with no argument payloads, matching a
handler that takes no parameters. The private `binary/x-ocaml-optional`
envelope appears only for `unit option` and nested `option`, types that have no
counterpart in most other SDKs; a non-OCaml worker or client that received one
would report an unknown-encoding error rather than silently reading it as `None`.

If you instead need an option that collapses onto a foreign *nullable* — for
example an OCaml activity result read by a Go worker, where you accept that a
present-but-empty value is indistinguishable from absent — do not reach for
`Codec.option`. Build that exact wire representation with `Codec.make`, which
lets you choose the encoding name and byte layout the non-OCaml counterpart
expects. Keeping the collapse out of `Codec.option` means the default anyone
picks stays round-trip-safe.

The JSON codecs encode strict standard JSON and decode strictly, returning a
typed codec error rather than raising:

- `int` accepts only JSON integer literals (no fraction or exponent) within the
  native OCaml range, which is 63-bit on 64-bit platforms. A value from another
  SDK above `2^62 - 1` is rejected rather than truncated; use `int64` for the
  full signed 64-bit range.
- `float` refuses to encode `nan`, `infinity`, and `neg_infinity`, because JSON
  cannot represent them, and rejects the non-standard `NaN`/`Infinity` tokens
  and overflowing literals such as `1e400` on decode. It accepts integer
  literals, which other SDKs write for integral floats. Finite floats round-trip
  exactly, including `-0.0`.
- `json` and `json_conv` validate every value: floats must be finite, strings
  and object keys must be valid UTF-8, and `` `Intlit `` text must be a JSON
  integer. `json_conv`'s decoder sees only a validated value.

For example, a record codec built from conversion functions:

```ocaml
type order = { id : string; quantity : int }

let order =
  Temporal.Codec.json_conv
    ~to_json:(fun { id; quantity } ->
      `Assoc [ ("id", `String id); ("quantity", `Int quantity) ])
    ~of_json:(function
      | `Assoc [ ("id", `String id); ("quantity", `Int quantity) ] ->
          Ok { id; quantity }
      | _ -> Error (Temporal.Error.codec ~message:"expected an order"))
```

Functions generated by a Yojson deriver can be passed the same way after
mapping their error to `Temporal.Error.codec`.

Payload metadata is object-like on the Temporal wire, so each metadata name
must occur at most once. The public and private codecs reject duplicate names
with a typed codec error before invoking application conversion code; this
keeps manually constructed payloads subject to the same invariant as payloads
received through the strict bridge protocol.

JSON here is a payload choice, not the private OCaml/Rust bridge protocol and
not the format sent to Temporal Server. The bridge's Rust side converts its
strict semantic JSON records to Temporal Core protobuf; see the [protocol
reference](../reference/core-protocol.md).

Codec operations return `result`, because a remote payload can be malformed or
encoded with the wrong name:

```ocaml
let encode_prompt prompt =
  Temporal.Codec.encode Temporal.Codec.string prompt

let decode_prompt payload =
  Temporal.Codec.decode Temporal.Codec.string payload
```

Define a custom deterministic codec when another encoding is more appropriate:

```ocaml
let positive_integer =
  Temporal.Codec.make
    ~encoding:"example/positive-integer"
    ~encode:(fun value ->
      if value > 0 then Ok (Bytes.of_string (string_of_int value))
      else Error (Temporal.Error.codec ~message:"integer must be positive"))
    ~decode:(fun bytes ->
      match int_of_string_opt (Bytes.to_string bytes) with
      | Some value when value > 0 -> Ok value
      | _ -> Error (Temporal.Error.codec ~message:"invalid positive integer"))
```

Changing a codec for an existing workflow is a compatibility change: old
history can contain payloads written by the previous codec.

## 3. Choose between an activity and a child workflow

Starting either operation returns a typed future, but the two operations
represent different Temporal resources. The `execute` forms are convenience
functions that start and immediately await that future:

| Use an activity when… | Use a child workflow when… |
| --- | --- |
| One task should perform external or nondeterministic work, such as an LLM call. | The work is itself a durable workflow with its own workflow type and history. |
| An activity worker, possibly written in another language, should execute the task. | You want to start another workflow execution explicitly and identify it with a durable child ID. |
| The parent needs one typed result from that task. | The parent wants a separate workflow boundary and may await that child result. |

Calling an ordinary helper function creates neither resource. A child exists
only when code explicitly calls `Child_workflow.start` or
`Child_workflow.execute`; an activity exists only when code explicitly calls
`Activity.start` or `Activity.execute`.

Define a local implementation when this worker should execute the operation:

```ocaml
let summarize_activity =
  Temporal.Activity.define
    ~name:"summarize"
    ~input:Temporal.Codec.string
    ~output:Temporal.Codec.string
    (fun document -> Ok (String.trim document))
```

For work that must finish after the worker callback returns, use the explicit
asynchronous form. The callback receives a typed capability, returns
`Will_complete_async`, and hands the capability to the code that will finish
the activity. Later operations return `(unit, Error.t) result`; they do not
raise for an expired task token or a transport failure. Do not retain the
ordinary contextual activity value: it is intentionally invalid after the
callback returns.

```ocaml
(* Retries a handle call while its error is retryable: the worker may not have
   accepted the handoff yet, or the RPC outcome may be uncertain. The budget
   bounds the loop; a real completer would usually back off further. *)
let rec deliver ?(attempts = 100) submit =
  match submit () with
  | Error error
    when attempts > 1 && not (Temporal.Error.view error).non_retryable ->
      Thread.delay 0.05;
      deliver ~attempts:(attempts - 1) submit
  | result -> result

let delayed_summary =
  Temporal.Activity.define_async
    ~name:"delayed_summary"
    ~input:Temporal.Codec.string
    ~output:Temporal.Codec.string
    (fun context document ->
      let handle = Temporal.Activity.Async_context.handle context in
      ignore
        (Thread.create
           (fun () ->
             let value = String.trim document in
             match
               deliver (fun () ->
                   Temporal.Activity.Async_handle.complete handle value)
             with
             | Ok () -> ()
             | Error error ->
                 Logs.err (fun report ->
                     report "delayed_summary completion failed: %s"
                       (Temporal.Error.message error)))
           ());
      Temporal.Activity.Will_complete_async handle)
```

The completer usually starts before the worker has accepted the
`Will_complete_async` handoff, and a call made then returns a retryable error
without sending anything, so it must retry rather than give up after one
attempt. The example uses a system thread (the `threads.posix` library)
rather than a `Domain` per activity, because the number of Domains is small
and fixed; in production, hand the work to an existing pool or event loop.

The handle is tied to one activity attempt and one output codec. A completion
or failure can be submitted once; heartbeat calls keep the lease non-terminal.
The worker first acknowledges the asynchronous handoff to Temporal Core, then
the retained handle uses the namespace-bound client operation. If a
`complete`, `fail`, or `cancel` hits a transient failure (for example the
server is unavailable or the deadline expires), the call returns a retryable
error and the handle stays live; retry with the identical call until it
receives a definitive answer. If the server definitively rejects the request
(for example a `cancel` when no cancellation was requested), the handle also
stays live and you may call a different operation, such as `fail`. A result
larger than the server's blob-size limit is different: Temporal fails the
activity itself and acknowledges `complete`, which then returns `Ok`. A failed `heartbeat` is reported and forgotten: it never blocks
a later heartbeat or the terminal call. Only acceptance of a terminal call, or
the server reporting that the activity no longer exists, closes the handle, so
a later call fails predictably instead of leaving worker shutdown blocked.

Every handle must eventually be completed, failed, or cancelled. Until then
the worker keeps a lease for it, and a worker shutdown waits for that lease
for the whole graceful shutdown period and then reports it as lost. A handle
that is never finished expires a few seconds after Temporal must have timed
its attempt out (its start-to-close or schedule-to-close timeout, or its
heartbeat timeout since the last heartbeat); the worker then closes it
without contacting the server, and later calls return a non-retryable error.

Activity cancellation and worker shutdown are cooperative: the worker never
interrupts activity code, so a long-running activity must ask whether it
should stop. Temporal delivers a cancellation, pause or reset only in the
response to a heartbeat, so schedule such an activity with a
`heartbeat_timeout` and heartbeat regularly:

- A synchronous activity from `Activity.define_with_context` calls
  `Activity.Context.heartbeat`, which returns a `` `Cancelled `` error once a
  cancellation has been delivered; `Activity.Context.cancellation` then gives
  the reason. Returning that error completes the attempt as cancelled.
  `Activity.Context.is_worker_shutting_down` turns `true` when the worker
  begins to stop; the callback then has the worker's graceful shutdown period
  to finish, for example by returning a retryable error so that another
  worker retries it.
- An asynchronous activity learns of it from `Activity.Async_handle.heartbeat`:
  a non-retryable `` `Cancelled `` error is a requested cancellation, to be
  acknowledged with `Async_handle.cancel`, and a retryable one is a pause or
  reset, to be reported with `Async_handle.fail` and that error. The heartbeat
  is still recorded and the handle stays live until one of those calls.
  Once the worker begins to stop, `Async_handle.is_worker_shutting_down` (and
  `Async_context.is_worker_shutting_down` during the callback) returns `true`,
  and a heartbeat that would otherwise succeed returns a retryable
  `` `Cancelled `` error of type `"WorkerShutdown"` (#1157). Failing the handle
  with that error before the graceful shutdown period ends hands the attempt
  back for Temporal to retry, normally on another worker. A worker shutdown
  waits for an unfinished handle for the graceful shutdown period and then
  closes it as a lost completion; a handle that is never finished expires once Temporal must
  have timed its attempt out (#1043). Later handle calls return a
  non-retryable error, and Temporal retries the attempt after its heartbeat,
  start-to-close or schedule-to-close timeout.

Clean up before reporting the outcome, so a workflow that schedules the
activity with `~cancellation_type:Wait_cancellation_completed` knows the
cleanup ran once the activity's future resolves as cancelled. Make every
external side effect idempotent and key it by the business operation it
performs. Every retry of one scheduled activity shares its workflow run ID and
activity ID, so those two (or a business key passed in the input, when the
work must happen at most once across runs) identify it; the workflow ID alone
does not, because a closed run's ID can be reused. Temporal delivers an
activity at least once, and an attempt that ignores the signal past the grace period is
abandoned and retried while its own code still runs. The runnable
[cooperative cancellation example](../../examples/README.md#cancel-activities-cooperatively)
shows both forms releasing a reservation on cancellation, and the synchronous
form on worker shutdown, and is run against Temporal Server in CI.

Use `Activity.remote` or `Workflow.remote` when another worker owns the
implementation. A remote definition keeps the name and codecs needed to
encode and decode the call, but it cannot be registered as a local worker
implementation.

## 4. Schedule activities and wait directly

Use a local activity definition when this worker will execute the task, or a
remote activity reference when another worker owns it:

```ocaml
let summarize =
  Temporal.Activity.remote
    ~name:"summarize"
    ~input:Temporal.Codec.string
    ~output:Temporal.Codec.string

let summarize_document document =
  let open Temporal.Result_syntax in
  let summary_future = Temporal.Activity.start summarize document in
  let timer_future =
    Temporal.Workflow.start_sleep (Temporal.Duration.of_ms 10L)
  in
  let* summary, () =
    Temporal.Future.await (Temporal.Future.both summary_future timer_future)
  in
  Ok summary

let summarize_workflow =
  Temporal.Workflow.define
    ~name:"summarize_document"
    ~input:Temporal.Codec.string
    ~output:Temporal.Codec.string
    summarize_document
```

For a valid call, `Activity.start` emits a command and returns a future
immediately. Starting the timer before waiting demonstrates the important
pattern: schedule independent work first, then await a combined future.
Temporal can process the activity and timer independently, while the workflow
still receives their results in a deterministic way. `Activity.execute` is the
short form for `start` followed by `Future.await` when no other work needs to
be started first.

Activity scheduling accepts labelled options for a stable activity ID, task
queue, timeout values, cancellation policy, eager-execution preference, and an
optional retry policy:

```ocaml
let policy =
  Temporal.Retry_policy.make
    ~initial_interval:(Temporal.Duration.of_ms 1_000L)
    ~backoff_coefficient:1.5
    ~maximum_interval:(Temporal.Duration.of_ms 60_000L)
    ~maximum_attempts:4 ()

let result =
  match policy with
  | Error error -> Error error
  | Ok retry_policy ->
      Temporal.Activity.execute ~retry_policy remote_activity input
```

The constructor validates positive intervals, a finite coefficient of at least
`1.0`, and a non-negative signed 32-bit attempt limit; `0` means unlimited
attempts. Invalid identifiers, payloads, or options produce a typed future
error before a history command is emitted. Omitting `~retry_policy` is
different from supplying one: the private protocol carries an explicit JSON
`null`, so Temporal's default policy remains distinguishable from a concrete
policy during replay. `Temporal.Workflow.start_sleep` creates a durable timer
without waiting; `Temporal.Workflow.sleep` is the start-and-wait form. Both
accept `~scope`: cancelling that scope while the timer is pending records
`TimerCanceled` and settles the timer with a `Cancelled` error.

When a workflow must decide later whether to stop an activity, keep the opaque
handle returned by `Activity.start_handle` instead of discarding it:

```ocaml
let lookup =
  Temporal.Activity.start_handle
    ~cancellation_type:Temporal.Activity.Try_cancel
    summarize document

let maybe_stop should_stop =
  if should_stop then Temporal.Activity.cancel lookup else Ok ()

let result = Temporal.Future.await (Temporal.Activity.future lookup)
```

`Activity.cancel` identifies exactly one scheduled activity and returns a typed
`result`. It emits at most one deterministic `Request_cancel_activity` command;
repeated calls and calls after the activity has completed are idempotent. The
handle cannot be forged for another activity, and calls made outside its owning
workflow return a typed lifecycle defect. The command has no user-supplied
reason field, so cancellation is intentionally parameterless. Use the
activity's structured result or application payload to carry any domain-level
explanation. Invalid activity options or input encoding produce a ready failed
handle and emit no schedule or cancellation command.

## 5. Combine futures

A `Temporal.Future.t` belongs to the workflow execution that created it. It is
not a general-purpose operating-system promise. The common combinators are:

```ocaml
let await_both first second =
  Temporal.Future.both first second |> Temporal.Future.await

let await_all pending =
  Temporal.Future.all pending |> Temporal.Future.await

let await_fastest left right =
  Temporal.Future.race left right |> Temporal.Future.await
```

`both` and `all` wait for every input and preserve deterministic input ordering;
they do not cancel siblings implicitly. If several inputs fail, `all` returns
the first error in the input list after all siblings have settled. `race` can
combine different output types and returns `Left value` or `Right value`;
`first` is the homogeneous non-empty-list form. An error is a completion, so it
may win a race. The combinator itself does not cancel losing operations; they
continue according to their normal Temporal lifecycle. Once a winner is
selected, the aggregate releases its captured resolver and result immediately;
an unfinished loser therefore cannot keep the winner's value alive until the
loser completes or the workflow shuts down.

All inputs to a combinator must belong to the same workflow execution. A
future from another execution is not silently adopted: the result is a ready
structured defect. This ownership rule prevents one workflow's scheduler from
resuming another workflow's continuation.

When a future is not ready, `Future.await` suspends only the current workflow
fiber. Other runnable workflow fibers and the worker process can continue. The
effect machinery is private, so workflow authors write direct-style OCaml.
`Future.peek` and `Future.is_ready` are available when code needs to inspect a
future without waiting, but they do not make an incomplete operation complete.

### Cancellation scopes

`Temporal.Scope` adds a workflow-local, structured boundary around observation
of futures:

```ocaml
let run_with_deadline input =
  Temporal.Scope.with_scope (fun scope ->
    let result = Temporal.Activity.start summarize input in
    Temporal.Scope.await scope result)
```

`Scope.create` and `Scope.with_scope` return ordinary typed `result` values.
`Scope.cancel` is idempotent when repeated by the owning scheduler,
`Scope.check` is a non-blocking cancellation check, and `Scope.await` returns
an `Error.t` with category `Cancelled` when the scope has been cancelled before
the observed future completes. `Scope.is_cancelled` is also typed because
status reads must be serialized with the owning workflow Domain. A synchronous
query for the same live execution may call `Scope.is_cancelled` or `Scope.check`
while the scheduler is paused; cancellation and awaiting still require an owner
scheduler turn. Other calls between scheduler runs, calls from another OCaml
Domain, and calls after shutdown return a typed ownership defect. This keeps
signal delivery deterministic and prevents a cancellation request or status
read from racing the queue that owns the scope.

Scope cancellation is cooperative for local observation and structured for
selected durable operations. Starting an activity or child workflow with
`~scope` registers a server-cancellation hook that runs exactly once when the
scope is cancelled, using that operation's configured cancellation policy; a
timer started with `Workflow.start_sleep ~scope` is cancelled the same way.
Cancelling a scope leaves operations started without it alone. Retain
their handles when they must be controlled independently. Losing futures in
`Future.race` remain ordinary observations unless the caller starts them with
`~scope` inside `Scope.with_scope`, whose cleanup then cancels the losers.

### Propagate a workflow cancellation request

By default (`Workflow.Immediate`), a request from `Client.cancel` or a
parent closes the run as cancelled in the activation that delivers it.
To ask pending remote activities and child workflows to stop first, set
`Workflow.Propagate` at the start of the workflow. It covers operations
with and without a scope.

```ocaml
let summarize_until_cancelled document =
  let open Temporal.Result_syntax in
  let* () =
    Temporal.Workflow.set_cancellation_policy Temporal.Workflow.Propagate
  in
  Temporal.Activity.execute
    ~heartbeat_timeout:(Temporal.Duration.of_ms 10_000L)
    ~schedule_to_close_timeout:(Temporal.Duration.of_ms 60_000L)
    ~cancellation_type:Temporal.Activity.Wait_cancellation_completed
    summarize document
```

Here the run stays open until the activity settles. A running activity
must heartbeat to receive cancellation, so choose timeouts that bound the
wait. The default `Try_cancel` requests cancellation without delaying
closure. For children, that can close the parent before the server
delivers the request. See [workflow cancellation policies](../reference/durable-operation-policies.md#workflow-cancellation)
for the two child wait options, exclusions and replay guidance.

Neither policy resumes workflow code to run cleanup. For compensation,
model the stop request as a signal or update and run cleanup activities
before returning normally. Cooperative workflow cleanup remains outside
the proposed [v1 scope](../reference/v1-support-policy.md)
([#514](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/issues/514)).

## 6. Child workflows: authoring versus native support

Child-workflow references use the same typed shape as activities:

```ocaml
let review =
  Temporal.Workflow.remote
    ~name:"review_document"
    ~input:Temporal.Codec.string
    ~output:Temporal.Codec.string

let start_review document =
  Temporal.Child_workflow.start
    ~id:"document-review"
    review
    document
```

The ID is durable Temporal identity. It must be non-empty, valid UTF-8, free of
NUL bytes, and within the bridge's bounded length. `Child_workflow.execute`
starts and waits in one call. Child retries are configured with the same
validated policy type used by activities; Temporal Core owns the retry state
machine, so replay does not run an OCaml retry loop:

```ocaml
let retry_policy =
  Temporal.Retry_policy.make
    ~initial_interval:(Temporal.Duration.of_ms 1_000L)
    ~backoff_coefficient:2.0
    ~maximum_interval:(Temporal.Duration.of_ms 5_000L)
    ~maximum_attempts:3 ()

let run_review document =
  match retry_policy with
  | Error error -> Error error
  | Ok retry_policy ->
      Temporal.Child_workflow.execute ~retry_policy
        ~id:"document-review" review document
```

The policy's intervals are exact durations and its coefficient is carried as
lossless IEEE-754 bits through the private JSON protocol. Omitting
`~retry_policy` emits `null`, which selects Core's default child policy.
Focused tests verify command construction and the bilateral Core conversion,
and the live Compose fixture runs a child whose first attempt fails retryably
and whose second attempt, scheduled by Temporal under the parent's child
retry policy, succeeds (see the coverage summary at the end of this section).

When a workflow needs to keep the child operation alongside other work, retain
the opaque handle returned by `start_handle`:

```ocaml
let child =
  Temporal.Child_workflow.start_handle
    ~cancellation_type:Temporal.Child_workflow.Try_cancel
    ~id:"document-review" review document

let stop_child () =
  Temporal.Child_workflow.cancel ~reason:"review no longer needed" child

let result = Temporal.Future.await (Temporal.Child_workflow.future child)
```

`cancel` returns a typed result and is idempotent for one handle, including a
valid call made after the child naturally completes or its start fails; it does
not raise for an expected Temporal failure. The `Try_cancel` policy asks Core to
request cancellation and report the child result promptly. Use
`Wait_cancellation_completed` or `Wait_cancellation_requested` when the parent
must remain pending until Core observes that stage, or `Abandon` when no child
request should be sent. `Try_cancel` is the default for `start_handle`, `start`,
and `execute`, so an ordinary `cancel` call requests cancellation; select
`Abandon` explicitly when the child should keep running. The reason is
validated before it becomes a durable command, and the handle cannot be forged
for another child sequence.

`Temporal.Child_workflow.started child` resolves with the child's run ID once
Temporal has started it, without waiting for the result; if the child never
starts, it resolves with the same error as the result future. A parent that
starts a child with `~parent_close_policy:Abandon` so the child outlives it
must await `started` before returning: Temporal Server does not start a child
whose parent has already closed, so a child scheduled in the parent's last
workflow task is otherwise silently never started. The Go and Java SDKs make
the same requirement through their child-execution futures, and the Python and
TypeScript `start_child` calls wait for the start themselves.

The definitions and calls above compile, and the synthetic runtime tests cover
child scheduling and deterministic future resolution. The native protocol and
worker adapter also carry the child-start acknowledgment and terminal
resolution required to resume the parent. A child cancelled by the workflow
before it started resolves with the typed cancellation error. The adapter
rejects any other final-before-start result, and duplicate or unknown
sequences, as typed bridge failures, preserving
the parent lease rather than acknowledging an unsafe completion. Focused tests
cover the complete lifecycle. The live Compose fixture covers the parent/child
success path, propagated failure, child cancellation, and child retry: the
parent calls `Child_workflow.execute`, the registered child waits on a durable
timer, and the driver asserts the parent's exact result. The complete [PR #289
CI run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29333761719) also
live-verifies duplicate-ID child-start failure. The complete [PR #351
run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29434016013) verifies
the exact parent and child replay path. The separate
[child-failure-after-replay acceptance](../reference/child-failure-replay-acceptance.md)
is live-verified by the complete [PR #361 CI run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29475615866):
it requires both replay observations before the typed child failure and the
parent's `SMOKE:PARENT:CHILD:FAILURE_RECOVERED` result. Additional child
failure and recovery permutations remain separate acceptance work.

### Signal or cancel another workflow

Workflow code can address another execution without leaving the direct-style
OCaml API. Define the signal's input codec once, then use the returned future
like any other workflow operation:

```ocaml
let refresh_signal =
  Temporal.Signal.define ~name:"refresh" ~input:Temporal.Codec.string

let notify_refresh ?run_id workflow_id reason =
  Temporal.Workflow.signal_external_workflow
    ~workflow_id ?run_id ~signal:refresh_signal ~input:reason ()

let stop_other_workflow ~run_id workflow_id =
  Temporal.Workflow.cancel_external_workflow
    ~workflow_id ~run_id ~reason:"superseded by a newer execution" ()
```

Both operations emit a deterministic command and suspend the current workflow
until Core reports an acknowledgement or structured failure. They do not make
network calls from OCaml or block an Eio fiber or Domain. Omit `?run_id` to
address the current execution for the workflow ID; supplying the exact run ID
is safer when a workflow must never affect a replacement run. An explicit
`run_id` must be a valid non-empty identifier: `""` is a typed defect, not a
"latest run" alias.
Input and headers are copied through the private JSON bridge; invalid names,
payloads, NUL bytes, and duplicate sequence resolutions become typed errors.
See the [external workflow protocol reference](../reference/core-protocol.md#external-workflow-operations)
for the wire shapes and Core target mapping.

### Continue a run with fresh history

Use `Temporal.Workflow.continue_as_new` when the current execution should end
and Temporal should start the same workflow type with a new input and a fresh
history. The operation is terminal: it never returns to the current workflow
fiber, so code after the call is unreachable. The input is encoded with the
definition's codec before the command is emitted. The fiber ends through a
private exception, so `Fun.protect ~finally` cleanup still runs, but do not
wrap the call in a catch-all `try ... with _ ->`. The run still continues as
new, and the result such a handler returns is ignored with a
`workflow_result_after_abort_ignored` warning (#1225).

```ocaml
let process_batch batch =
  if List.length batch >= 1_000 then
    Temporal.Workflow.continue_as_new process_batch_workflow []
  else
    process_items batch
```

The successor input must be deterministic workflow data. A codec failure while
encoding that input is not raised as an ordinary exception and does not end
the current run: it fails only the current workflow task, emits no
continue-as-new command, and leaves the run open so corrected code can replay
it (see [workflow failures](../reference/workflow-failures.md)).
Calling this function outside a running workflow is programmer misuse and is
reported as `Invalid_argument`. The private completion protocol represents the
operation as a terminal `continue_as_new` command with a workflow type and an
ordered payload list. The bridge maps it to Temporal Core's
`ContinueAsNewWorkflowExecution` command, fills only explicit Core defaults,
and rejects unsupported non-default options instead of silently dropping them.

By default the successor keeps the current task queue, run and task
timeouts, retry policy, search attributes (including upserts) and memo
(including `upsert_memo` changes). Optional arguments change them for the
successor and, because a successor inherits from its predecessor, for later
runs too (#1153):

```ocaml
Temporal.Workflow.continue_as_new
  ~task_queue:"batch-v2"
  ~run_timeout:(Temporal.Duration.of_minutes 30L)
  ~task_timeout:(Temporal.Duration.of_seconds 20L)
  ~retry_policy
  ~memo:[ ("phase", phase_payload) ]
  ~search_attributes:(Result.get_ok (Temporal.Search_attribute.encode [ set phase_key "two" ]))
  process_batch_workflow next_batch
```

`~search_attributes` replaces the successor's search attributes, so
`~search_attributes:[]` clears them; `~memo` replaces its memo, but Temporal
cannot express an empty one, so `~memo:[]` behaves as omitted. The execution
timeout set by `Client.start` bounds the whole chain and cannot be changed.
`~initial_versioning_behavior` (Temporal marks it experimental) picks the
deployment version of the successor's first workflow task on a versioned
worker. An invalid option, such as a task timeout above 120 seconds or above
the run timeout, or a malformed key, fails the workflow task with a typed
`Defect` exactly like an input encoding failure, and continue-as-new is
rejected with `Invalid_argument` inside an update validator or query
handler.

Long-running workflows should not count events by hand. `Temporal.Workflow.info ()`
returns a snapshot whose `Info.continue_as_new_suggested`,
`Info.history_length`, and `Info.history_size_bytes` report what Temporal sent
with the current activation, so a loop can continue as new at a safe point
once the server suggests it:

```ocaml
let rec drain queue =
  match Temporal.Workflow.info () with
  | Ok info when Temporal.Workflow.Info.continue_as_new_suggested info ->
      Temporal.Workflow.continue_as_new drain_workflow queue
  | Ok _ -> (* process one item, then *) drain queue
  | Error error -> Error error
```

`Info.continue_as_new_reasons` says why the server made the suggestion:
`` `History_size_too_large ``, `` `Too_many_history_events ``, or
`` `Too_many_updates ``, in the order Temporal reported them. The list is
empty when no suggestion was made and may be empty with a suggestion from
servers that do not name a reason, so branch on
`Info.continue_as_new_suggested` and use the reasons for logging or for
choosing what state to carry into the successor.

The same snapshot carries the run's identity (workflow ID, run ID, first run
ID of the chain, type, namespace, task queue, retry attempt, parent, and start
time), taken from Temporal's activations and the worker's own configuration
(the namespace and task queue) rather than host state. Identity is fixed
for the run; history facts and `Info.is_replaying` describe the activation
current when `info` was called, so call it again after a suspension. It also
carries the start policy the client recorded: `Info.execution_timeout`,
`Info.run_timeout`, `Info.task_timeout`, and `Info.retry_policy`. A successor
run names its predecessor through `Info.continued_from_run_id`, and
`Info.continuation_initiator` tells a `` `Retry `` apart from a
`` `Continue_as_new `` or a `` `Cron_schedule `` run. A run started with
`Client.start ~cron_schedule` reads the schedule through
`Info.cron_schedule`, and a run whose first task Temporal held (a
`~start_delay`, or a cron run waiting for its scheduled time) reads that
delay through `Info.first_workflow_task_backoff`; it has already elapsed when
workflow code runs (#1158). Start memo and search attributes come from
`Temporal.Workflow.start_metadata` ([start metadata](../reference/workflow-start-metadata.md)).
`Temporal.Workflow.is_replaying ()` is the shorthand for side effects outside
workflow state, such as suppressing duplicate log lines during replay. Never
choose a workflow command from the replay flag: replay must take the same
branch as the original execution.

`Temporal.Client.wait` treats the current run as terminal and returns its
typed continued-as-new outcome with the successor execution reference; it does
not follow the successor automatically. The complete [PR #253 CI run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29286560471)
live-verified the successor-following path in Compose; longer continuation
chains and other advanced history-management features remain separate work.

## 7. Compose ordinary helpers

Workflow starters and futures are ordinary values. Helpers can accept or return
them without registration or a special SDK base class:

```ocaml
let fan_out starters input =
  List.map (fun start -> start input) starters
  |> Temporal.Future.all

let fastest left right input =
  Temporal.Future.race (left input) (right input)

let run_helpers input =
  let starts =
    [ (fun value -> Temporal.Activity.start summarize value);
      (fun value ->
        Temporal.Activity.start summarize (value ^ ":backup")) ]
  in
  fan_out starts input |> Temporal.Future.await
```

These helpers still make their callers' Temporal boundaries visible: the
caller chooses when each operation starts and when to await it. Calling a
normal OCaml helper does not create a history event.

Helpers can also add ordinary application behavior around one operation. They
do not need a registration entry or a special return type:

```ocaml
let summarize_with_label document =
  let open Temporal.Result_syntax in
  let* summary = Temporal.Activity.execute summarize document in
  Ok ("summary: " ^ summary)

let run_two_summaries document =
  let first = Temporal.Activity.start summarize document in
  let second = Temporal.Activity.start summarize (document ^ ":backup") in
  Temporal.Future.all [ first; second ]
  |> Temporal.Future.await
```

`run_two_summaries` is still just an OCaml function. The two activity commands
are emitted when it is called, and the caller decides whether to await both,
race them, or map their result. This is the intended way to build a small
library of reusable orchestration helpers.

## 8. Register a worker

The worker registration boundary packs heterogeneous typed definitions while
keeping each implementation and its codecs together:

```ocaml
let summarize_activity =
  Temporal.Activity.define
    ~name:"summarize"
    ~input:Temporal.Codec.string
    ~output:Temporal.Codec.string
    (fun input -> Ok input)

let worker_result =
  Temporal.Worker.create
    ~target_url:"http://127.0.0.1:7233"
    ~namespace:"default"
    ~task_queue:"summaries"
    ~workflows:[ Temporal.Worker.workflow summarize_workflow ]
    ~activities:[ Temporal.Worker.activity summarize_activity ]
    ()
  |> fun created -> Result.bind created Temporal.Worker.run
```

Use `http://` or `https://` for a real native worker. `mock://` does not
contact Temporal Server and does not run workflow code in a workflow context
(see the start of this guide). Registration
rejects duplicate names and remote-only definitions before a native graph is
created. `Temporal.Worker.run` is a blocking lifecycle loop; call it from an
ordinary dedicated OCaml Domain or system thread rather than directly from a
cooperative Eio/Lwt scheduler fiber. `Temporal.Worker.shutdown` is idempotent
and drains retryable completions before releasing the native graph. Call it
from any other Domain or system thread, including a sibling thread on the
Domain running `Temporal.Worker.run`; concurrent callers all wait for the same
teardown and return its cached result. A call from the thread running
`Temporal.Worker.run`, such as one of the worker's own workflow or activity
callbacks, cannot wait for its own loop: it returns a defect `Error` instead of
deadlocking, but first requests a stop so `run` returns, after which a further
`shutdown` completes teardown.

To stop a worker from a `SIGTERM` or `SIGINT` handler, call
`Temporal.Worker.request_shutdown` there. It is a single atomic write with no
lock, I/O, or native call, so it is safe whichever Domain or thread the OCaml
runtime uses to run the handler, including the thread blocked in
`Temporal.Worker.run` in a single-Domain program. `run` then returns `Ok ()`
once each lane finishes its current task, or once the worker's grace period
has elapsed for an activity callback that has not finished, and the
application calls `Temporal.Worker.shutdown` (or `shutdown_with_report`) to
drain and release the worker within its bound (#495). Do not call the
blocking `shutdown` from the handler itself.

```ocaml
let serve worker =
  let stop _signal = Temporal.Worker.request_shutdown worker in
  let previous_term = Sys.signal Sys.sigterm (Sys.Signal_handle stop) in
  let previous_int = Sys.signal Sys.sigint (Sys.Signal_handle stop) in
  (* Signal handlers are process-global: restore the previous ones so a later
     signal is not swallowed by this already shut-down worker. *)
  Fun.protect
    ~finally:(fun () ->
      Sys.set_signal Sys.sigterm previous_term;
      Sys.set_signal Sys.sigint previous_int)
    (fun () ->
      let run_result = Temporal.Worker.run worker in
      let shutdown_result = Temporal.Worker.shutdown worker in
      Result.bind run_result (fun () -> shutdown_result))
```

### Workflow code that stops yielding

Workflow code runs on the worker's single workflow lane until it returns or
awaits a workflow operation. A CPU loop, `Unix.sleepf`, a blocking socket or
file call, or waiting on a `Mutex` or `Condition` in workflow code (including
codecs and signal, query, and update handlers) therefore stops every workflow
on that worker. Move such work into an activity, and use `Temporal.Workflow`
timers and futures to wait.

The worker detects the mistake but cannot undo it. When an activation runs
for longer than its deadline (two seconds by default) without yielding, a
watchdog fails that workflow task so Temporal retries it, normally on another
worker (a stuck query-only activation instead has its queries answered with
failures, and a stuck eviction is acknowledged; `Stuck_workflow_activation`'s
`abandoned` field says which happened), logs one `workflow_activation_deadline_exceeded` error naming the
workflow type, workflow ID, and run ID, and makes `Temporal.Worker.health`
report `Stuck_workflow_activation`. OCaml code cannot be safely interrupted,
so the stuck code keeps running and `run` cannot return while it does, and
the state stays unhealthy even if the code later returns.
`Temporal.Worker.shutdown_with_report`, called from another thread, still
returns within the grace period plus the teardown timeout and counts the
activation in `abandoned_workflow_activations`, but the process must then
exit. Recovery is to restart the process from an external supervisor
(Kubernetes, systemd, or similar). Configure the deadline, or disable it while
stepping through code in a debugger, with `Temporal.Worker.Options`:

```ocaml
let options =
  Temporal.Worker.Options.make
    ~workflow_activation_deadline:(`After (Temporal.Duration.of_ms 5_000L))
    ()
```

Wire `health` into the process's liveness probe. Refresh a heartbeat from a
thread that is not the worker's, and fail the probe when the heartbeat is
stale or the worker is stuck; the staleness check also covers a process whose
whole runtime is blocked:

```ocaml
let liveness_loop worker ~heartbeat_file =
  let rec loop () =
    match Temporal.Worker.health worker with
    | Temporal.Worker.Health.Stuck_workflow_activation _ ->
        (* Stop refreshing: the probe fails and the supervisor restarts us. *)
        ()
    | Temporal.Worker.Health.Healthy ->
        Out_channel.with_open_text heartbeat_file (fun channel ->
            Out_channel.output_string channel
              (string_of_float (Unix.gettimeofday ())));
        Thread.delay 1.0;
        loop ()
  in
  Thread.create loop ()
```

A Kubernetes `livenessProbe` can then check that the file's timestamp is a
few seconds old at most, or the application can serve the same check from an
HTTP endpoint. Liveness probes should restart the process; readiness probes
alone only stop routing traffic, which a Temporal worker does not receive.

#### Avoid, diagnose, and recover

Never do any of the following inside workflow code, its codecs, or its
handlers; each holds the workflow lane without yielding:

- unbounded or data-dependent CPU loops, including retry loops that poll a
  value instead of awaiting a `Temporal.Workflow` condition or timer;
- `Unix.sleepf`, `Thread.delay`, or any other wall-clock wait (use
  `Temporal.Workflow.sleep`);
- network, file, or database I/O, subprocesses, and blocking C calls (use an
  activity);
- `Mutex.lock`, `Condition.wait`, `Domain.join`, or waiting on an Eio/Lwt
  promise owned by another scheduler.

The two-second default leaves room for legitimate CPU-heavy activations. If
an activation really needs longer, raise the deadline for that worker rather
than disabling it, and move the work into an activity when it grows further.
Replay does not need a larger deadline: Core replays a history one historical
workflow task per activation, so a long history is many short activations.
When a stuck activation was replaying, `Stuck_workflow_activation.is_replaying`
is `true`, which points at code that loops on recorded data rather than at a
slow new step. The deadline only fails the workflow task; it never adds a
command to history, so a deadline that is too short for a heavy activation
shows up as repeated workflow-task failures, never as divergent commands.

To diagnose a detected activation, use the three views of the same event:

- `Temporal.Worker.health` returns the workflow type, workflow ID, run ID,
  replay flag, and a lower bound on how long the activation had run;
- the `workflow_activation_deadline_exceeded` log record carries the same
  identifiers and duration as tags ([observability](../reference/observability.md));
- the run's history in the Temporal UI or CLI shows a `WorkflowTaskFailed`
  event from the stuck worker's identity whose failure message names the
  activation deadline.

None of them includes a payload, so the stuck run's input and state stay out
of logs. Take a stack sample of the stuck process (for example with
`perf`, `gdb`, or `lldb`) before it is restarted if the looping code is not
obvious.

After the task fails, Temporal schedules a new workflow-task attempt for the
same run. The attempt replays the run from history on whichever worker polls
it, so the run recovers as soon as a worker with corrected code (a fixed build,
or a `Temporal.Workflow.patched` branch around the change) serves its task
queue. Until then, every attempt that reaches broken code fails again in the
same way. While a worker is
stuck, workflow tasks Core had already received for it wait for their
workflow-task timeout before they are retried elsewhere. The [non-yielding
live regression](../../test/integration/non_yielding_workflow/regression.ml)
exercises this sequence end to end against Temporal Server.

Both `Temporal.Worker.create` and `Temporal.Client.create` accept an optional
`~identity`, which Temporal records in history events and task-queue poller
listings. An explicit identity is used unchanged. When it is omitted, the SDK
uses `<pid>@<hostname>`, the same convention as the official Temporal SDKs,
computed once at creation time so separate processes stay distinguishable.
Host names are restricted to printable ASCII and at most 255 bytes, and an
unavailable host name becomes `unknown-host`, so the default is always a valid
identity.

This restriction applies to the worker lifecycle call, not to
`Future.await` inside a workflow. The worker's native readiness wait releases
the OCaml runtime lock, but `Worker.run` still owns a blocking loop. Keep it on
the dedicated worker Domain and let workflow fibers use the private scheduler
for their durable waits.

The native path keeps Rust/Core and its protobufs private. The OCaml worker
receives checked descriptions of work, runs the typed function, and sends a
checked result back through the private supervisor.

## 9. Start, control, and wait from a client

`Temporal.Client` is useful when an application needs to submit an execution
cancel or signal one exact execution, and wait for its result without running
workflow code itself. It retains the exact workflow ID and server-issued run
ID:

```ocaml
let result =
  let open Temporal.Result_syntax in
  let* client =
    Temporal.Client.create
      ~target_url:"http://127.0.0.1:7233"
      ~namespace:"default"
      ()
  in
  let* handle =
    Temporal.Client.start client
      ~workflow:summarize_workflow
      ~task_queue:"summaries"
      ~id:"summary-1"
      ~input:"document"
      ()
  in
  Temporal.Client.wait handle
```

`Temporal.Client.wait` does not silently follow continue-as-new. It returns a
typed terminal outcome so the application can decide whether to follow the
successor. Pass a stable `~request_id` when retrying an uncertain start; reuse
that ID only for the same logical start. As with the worker, expected failures
are `result` values. Exceptions are reserved for programmer defects and are
contained at the worker boundary.

Client identifier fields are checked before transport selection: they must be
non-empty, valid UTF-8, NUL-free strings no longer than 65,536 bytes. Malformed
identifiers therefore return a typed defect consistently with either the
deterministic mock or the native JSON bridge. This includes keys in both the
`~memo` and `~search_attributes` collections.

When the result is `Continued_as_new successor` (or a `Completed`, `Failed`,
or `Timed_out` result whose `successor` is `Some` run started by a cron
schedule or retry policy), use `Temporal.Client.follow` to make an exact-run
handle for that successor:

```ocaml
let open Temporal.Result_syntax in
match Temporal.Client.wait handle with
| Ok (Temporal.Client.Continued_as_new successor) ->
    let* successor_handle =
      Temporal.Client.follow client ~workflow:summarize_workflow successor
    in
    Temporal.Client.wait successor_handle
| Ok terminal -> Ok terminal
| Error error -> Error error
```

`follow` is local handle construction; it does not start a workflow, perform a
second server lookup, or silently choose the latest run. It validates the
successor's namespace, workflow, and run IDs, rejects a successor from a
different client namespace, retains the original client's ownership and the
supplied workflow's codecs, and returns a typed error if the client has already
been shut down or the identity is malformed. The caller therefore chooses
explicitly whether to observe one successor, build a loop over a chain, or
stop after the original run.

### Addressing a workflow by ID

A process that did not start a workflow, such as a web service signalling a
long-running entity workflow by its business ID, builds a handle with
`Temporal.Client.get_handle`. Without `~run_id` the handle addresses the
workflow's current run: every operation sends an empty run ID and Temporal
resolves the latest run when it handles the request, so the handle keeps
working after the workflow continues as new.

```ocaml
let open Temporal.Result_syntax in
let* handle =
  Temporal.Client.get_handle client ~workflow:account_workflow ~id:"account-42" ()
in
let* () = Temporal.Client.signal handle ~signal:deposit ~input:100 in
Temporal.Client.wait handle
```

`wait` on such a handle follows the run chain like the official SDKs'
result methods: it waits on each continued-as-new, cron, or retry successor
until a run closes without one, so it never returns `Continued_as_new`.
`Temporal.Client.run_id` returns `None` for it. Pass `~run_id` to address one
exact run instead; that handle behaves like one built by `follow`. Building a
handle sends nothing to Temporal, so an unknown workflow ID surfaces from the
first operation as an error whose `Temporal.Client.rpc_status` is
``Some `Not_found``.

`Temporal.Client.cancel` sends a cancellation request for the exact run held by
the handle and returns after Temporal acknowledges that request. It does not
wait for workflow code to stop; call `Temporal.Client.wait` afterward to
observe the typed `Cancelled` terminal result. Supply a stable `~request_id`
when retrying an uncertain control operation, just as for a workflow start.

`Temporal.Client.signal` similarly targets the exact run and encodes its input
with the typed `Temporal.Signal` definition before sending the request. A
successful call acknowledges Temporal's signal RPC, not the later execution of
the worker-side handler. The handler must be registered on the worker through
the workflow definition; the [interactive workflow reference](../reference/interactive-workflows.md)
describes the typed definition and deterministic handler boundary. The client
signal bridge and mock lifecycle are focused-tested at this baseline. The
complete [PR #266 CI
run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29311239247) live-verifies
typed signal delivery and signal-dependent completion, and the expanded [PR #289 CI
run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29333761719) retains those
assertions in the historical seventeen-result baseline. The [PR #302 CI
run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29351689638) first
verified the long-backoff retry extension, and the complete [PR #439 CI
run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29824441578) retains
the signal and retry paths in its historical baseline. See the
[current evidence audit](../reference/live-acceptance-coverage.md) for the
later successful source snapshot and remaining condition/recovery limits. A successful
signal call still acknowledges Temporal's RPC
rather than the later execution of the worker-side handler.

## Process and linking constraints

Two properties of the hosting process are fixed by OCaml 5 and by how the
native bridge is packaged. Neither is reported as a typed `Temporal.Error.t`;
violating them fails at fork time or at link/load time.

**Fork before creating a native client or worker.** Every `Client` or `Worker`
with an `http://` or `https://` target owns an SDK supervisor that runs on its
own OCaml Domain. OCaml 5 forbids `Unix.fork` once any Domain has ever been
spawned in the process, even after that Domain has been joined, so a fork after
`Client.create` or `Worker.create` raises
`Failure "Unix.fork may not be called after any domain has been spawned"`.
This holds after `Client.shutdown` as well. Daemonise, use a pre-fork server
model, or fork test processes before the first native SDK value is created, and
create the client or worker in the child. Starting a separate program with
`Unix.create_process`, `Unix.open_process_in`, or a similar spawn API remains
available at any time, because those calls do not duplicate the OCaml runtime.
This applies to Unix platforms such as Linux and macOS. On Windows,
`Unix.fork` is not implemented at all and raises `Invalid_argument` whether or
not the SDK has started; use `Unix.create_process` or `Unix.open_process*` to
run other processes there.

**Link a native or bytecode executable.** The private Rust bridge and its C
stubs are installed only as static archives; no shared library is installed
for the bytecode runtime to load. These link modes are supported:

- native executables (`ocamlfind ocamlopt ... -linkpkg`, or Dune executables
  in the default native mode);
- bytecode executables, including Dune `(modes byte)` executables and
  `ocamlfind ocamlc -package temporal-sdk -linkpkg`. The installed bridge
  library forces `-custom`, so `ocamlc` always builds a custom runtime that
  embeds the static archives. Such an executable runs without
  `dllocaml_temporal_core_bridge` and needs no `dune-workspace` setting in your
  project;
- Dune `(modes byte_complete)` executables.

The toplevel or utop (`#require "temporal-sdk";;`) cannot load the bridge and
fails with a shared-library loading error, because loading a library into a
running bytecode interpreter needs the shared stub library that is not
installed. Native plugins (`.cmxs`) are also unsupported. The design reasons are recorded in the
[Core bridge reference](../reference/core-bridge.md#supported-link-modes).

## Use the SDK from Eio and Lwt applications

The SDK has no Eio or Lwt dependency, and it does not need one. Every
`Temporal.Client` call and `Temporal.Worker.run` blocks its calling *system
thread*. It releases the OCaml runtime lock while it waits, but it never
yields to a cooperative scheduler. Called directly on an Eio or Lwt fiber, it
therefore stalls every other fiber on that scheduler until it returns. The
rules below keep the scheduler responsive (#1141). Workflow code is a separate
matter. It runs under the SDK's own deterministic scheduler and must never use
Eio, Lwt or any other I/O, as described in section 1.

[`examples/eio`](../../examples/README.md#use-the-sdk-from-an-eio-program) is
a compiled, self-checking program built from the two Eio patterns below. CI
builds it and runs it against Temporal Server, and it checks that the client
calls ran concurrently with other fibers and that the hosted worker shut down
before its fiber finished. It uses `Eio_posix.run` where these snippets use
`Eio_main.run`; both work.

### Client calls from Eio fibers

Run each blocking client call in a system thread with
`Eio_unix.run_in_systhread`. That includes `Client.create` and
`Worker.create`: they connect to the server and wait for the handshake, which
can take up to the connect timeout. Either create the handles before entering
`Eio_main.run` or offload the constructors too, as below. The fiber suspends while the thread waits, so
other fibers keep running. One client may be shared by any number of threads,
and its calls proceed concurrently (see the concurrency section of
`client.mli`). Concurrent fibers therefore each get their own thread and their
own in-flight call:

```ocaml
let greet_from_eio client name =
  Eio_unix.run_in_systhread ~label:"temporal-client" (fun () ->
      let ( let* ) = Result.bind in
      let* handle =
        Temporal.Client.start client ~workflow:greet ~task_queue:"greetings"
          ~id:("greet-" ^ name) ~input:name ()
      in
      match Temporal.Client.wait ~timeout:(Temporal.Duration.of_seconds 30L) handle with
      | Ok (Temporal.Client.Completed { output; _ }) -> Ok output
      | Ok _ -> Error (Temporal.Error.defect ~message:"greet did not complete")
      | Error error -> Error error)

let () =
  Eio_main.run @@ fun _env ->
  match
    Eio_unix.run_in_systhread ~label:"temporal-connect" (fun () ->
        Temporal.Client.create ~target_url:"http://127.0.0.1:7233"
          ~namespace:"default" ())
  with
  | Error error -> prerr_endline (Temporal.Error.message error)
  | Ok client ->
      Fun.protect
        ~finally:(fun () ->
          Eio_unix.run_in_systhread ~label:"temporal-shutdown" (fun () ->
              ignore (Temporal.Client.shutdown client)))
        (fun () ->
          (* Three workflows start and complete concurrently with each other
             and with any other fiber of this program. *)
          Eio.Fiber.List.map (greet_from_eio client) [ "Ada"; "Grace"; "Alan" ]
          |> List.iter (function
               | Ok greeting -> print_endline greeting
               | Error error -> prerr_endline (Temporal.Error.message error)))
```

- **Bound waits with the SDK's own options.** Eio cannot interrupt a system
  thread. `Eio.Time.with_timeout` or a cancelled switch around
  `run_in_systhread` returns control to the fiber only after the blocking call
  itself returns. Use `Client.wait ?timeout`, `?rpc_timeout` and the client's
  `max_in_flight_calls` for the bounds that matter; an Eio timeout is no
  substitute for them.
- **Threads are cheap but not free.** `run_in_systhread` starts a new thread
  whenever its pool is busy. A program that fans out thousands of concurrent
  `wait`s should bound its own concurrency, for example with an
  `Eio.Semaphore`, well below the client's `max_in_flight_calls`.
- **Shut the client down outside the fibers that use it.** `Client.shutdown`
  ends calls still in flight with the closed-client error. Calling it while
  no fiber still needs the client avoids surprising those fibers.

### Host a worker in an Eio program

`Worker.run` holds its thread for the worker's whole life. Give it a Domain of
its own with `Eio.Domain_manager.run`, and turn Eio cancellation into
`Worker.request_shutdown`. That call is a single atomic write and is safe from
any fiber, thread or Domain:

```ocaml
(* Runs [worker] on a new Domain until the calling fiber is cancelled, then
   drains and releases it. Eio cannot interrupt [Worker.run] (it is not Eio
   code), so a daemon fiber requests the stop instead. [on_stopped] receives
   the run and shutdown result on the hosting Domain. *)
let serve_worker ~domain_mgr ~on_stopped worker =
  Eio.Switch.run @@ fun sw ->
  Eio.Fiber.fork_daemon ~sw (fun () ->
      Fun.protect
        ~finally:(fun () -> Temporal.Worker.request_shutdown worker)
        Eio.Fiber.await_cancel);
  Eio.Domain_manager.run domain_mgr (fun () ->
      let run_result = Temporal.Worker.run worker in
      let shutdown_result = Temporal.Worker.shutdown worker in
      let result = Result.bind run_result (fun () -> shutdown_result) in
      on_stopped result;
      result)

let report_stopped = function
  | Ok () -> ()
  | Error error -> prerr_endline (Temporal.Error.message error)

let () =
  Eio_main.run @@ fun env ->
  let stop, _resolve_stop = Eio.Promise.create () in
  match
    (* [Worker.create] connects to the server, so it runs off the Eio
       thread like any other blocking SDK call. *)
    Eio_unix.run_in_systhread ~label:"temporal-connect" (fun () ->
        Temporal.Worker.create ~target_url:"http://127.0.0.1:7233"
          ~namespace:"default" ~task_queue:"greetings"
          ~workflows:[ Temporal.Worker.workflow greet ]
          ~activities:[] ())
  with
  | Error error -> prerr_endline (Temporal.Error.message error)
  | Ok worker ->
      (* Resolving [stop] (for example from an admin endpoint) cancels the
         worker fiber, which requests the stop; [Fiber.first] returns once
         the worker Domain has shut the worker down. *)
      Eio.Fiber.first
        (fun () ->
          ignore
            (serve_worker ~domain_mgr:(Eio.Stdenv.domain_mgr env)
               ~on_stopped:report_stopped worker))
        (fun () -> Eio.Promise.await stop)
```

When the calling fiber is cancelled, the daemon fiber is cancelled with it and
requests the stop. `Worker.run` returns once each lane has finished its
current task, or once the worker's grace period has elapsed for an activity
callback, and the same Domain then runs the bounded `Worker.shutdown`.
`Domain_manager.run` returns only after both have finished, so the worker
never outlives the switch. The cancelled fiber then ends with Eio's
`Cancelled` exception instead of `serve_worker`'s return value, so a failed
drain or release would go unseen; `on_stopped` reports the result in every
case, including when the worker stops on its own. For `SIGTERM`, keep the `Sys.signal` handler of
[section 8](#8-register-a-worker) that calls `Worker.request_shutdown`. It
works unchanged in an Eio program, because the handler does no I/O.

### Activity callbacks that want Eio or Lwt I/O

An activity callback runs on the worker's activity Domain (for a worker that
registers activities), outside any Eio or Lwt scheduler. Ordinary blocking I/O
there is fine, because it holds up neither workflow tasks nor your
application's fibers. The callback may also use your own thread-safe client
libraries. If a callback must use an Eio- or Lwt-only library:

- do not start a fresh `Eio_main.run` or `Lwt_main.run` inside every callback.
  Each one builds and tears down a whole event loop per attempt, and resources
  such as connection pools cannot outlive it;
- run one long-lived event loop on a Domain or system thread of your own.
  Have the callback hand it a request and block on a `Mutex`/`Condition` or
  similar result cell until the loop answers. While it waits, heartbeat
  periodically and check `Activity.Context.cancellation` and
  `Activity.Context.is_worker_shutting_down`, so cancellation and worker
  shutdown still reach the attempt.

### Lwt

The same rules apply with Lwt's primitives. Make each client call, including
`Client.create`, `Worker.create` and `Client.shutdown`, through
`Lwt_preemptive.detach`, whose pool size bounds concurrent client calls. Run
`Worker.run` and then `Worker.shutdown` on a `Thread.t` or a `Domain.t` of
their own, and call `Worker.request_shutdown` when your application's stop
promise resolves. Never call either on the thread that runs `Lwt_main.run`.

### Domain budget

Every native client, replay runner and worker holds a supervisor Domain, and a
worker that polls activities holds an activity Domain while `run` is active
(see the Domain budget in `worker.mli`). Pools you create count against the
same per-process limit:

- each `Eio.Domain_manager.run` holds one Domain while its function runs, so
  the worker hosted above costs one Domain more than the worker itself;
- a Domainslib pool of *n* workers holds *n* Domains.

`run_in_systhread`, `Lwt_preemptive` and plain `Thread.t` threads cost no
Domain. A program with one client, one activity worker hosted as above and an
eight-Domain Domainslib pool therefore uses 1 (main) + 1 (client) + 1
(worker supervisor) + 1 (activity lane) + 1 (hosting Domain) + 8 = 13 Domains.

## Test workflows in-process

`Temporal.Testing` is the supported way to unit-test workflow logic. It runs
registered workflows on the same private scheduler and command runtime that a
native worker uses, and replaces Temporal Server and Core with a small
deterministic simulator: activities run when they are scheduled, child
workflows start in the same environment, signals and cancellations are routed
between workflows, and timers fire in **virtual time**. Whenever every
workflow is blocked on a timer or an activity retry, `Testing.result` jumps
the clock to the next one, so a workflow that sleeps for a week finishes
immediately and `Workflow.now` observes the skipped time.

```ocaml
let test_summarize () =
  let open Temporal.Result_syntax in
  let* env =
    Temporal.Testing.create
      ~workflows:[ Temporal.Testing.workflow summarize_workflow ]
      ~activities:
        [ Temporal.Testing.mock_activity summarize (fun document ->
              Ok ("summary of " ^ document)) ]
      ()
  in
  Fun.protect
    ~finally:(fun () -> Temporal.Testing.shutdown env)
    (fun () -> Temporal.Testing.execute env summarize_workflow "document")
```

Register definitions with `Testing.workflow` and `Testing.activity`, which
take the same definitions and handlers as `Temporal.Worker`.
`Testing.mock_activity` and `Testing.mock_workflow` register a stub under an
existing definition's name and codecs and replace any other registration of
that name, so a test can reuse an application's registration list and swap
out the activities that perform I/O or a child implemented by another
worker. A remote reference registered with `Testing.activity` cannot run
in-process and fails with a message asking for a mock.

For interactive workflows, start the workflow and drive it step by step:

```ocaml
let* handle = Temporal.Testing.start env cart_workflow () in
let* () = Temporal.Testing.signal handle add_item "apple" in
let* count = Temporal.Testing.update handle add_item_update "pear" in
let* latest = Temporal.Testing.query handle latest_item in
let* () = Temporal.Testing.skip env (Temporal.Duration.of_ms 60_000L) in
Temporal.Testing.result handle
```

`start`, `signal`, and `cancel` run the workflow until it is blocked without
moving the clock; `skip` advances it by an exact amount, which exposes
intermediate states; `result` and `update` skip time as needed and accept a
virtual `?timeout`. A workflow blocked with nothing scheduled, such as one
waiting for a signal no one sends, makes `result` return a defect rather
than hang. Activity retry policies are honored with backoff in virtual time;
an unlimited policy, including the server default, is capped by
`create ?max_activity_attempts` (default 10). Workflow IDs, run IDs, and the
`Workflow.random_int` seed are deterministic counters and the clock starts at
2024-01-01T00:00:00Z unless `?start_time` is given, so repeated runs observe
identical values.

An activity attempt takes zero virtual time unless its registration declares
`~durations` (on `Testing.activity` or `Testing.mock_activity`, one entry per
attempt with the last repeating). Start-to-close, schedule-to-close and
heartbeat timeouts then expire in virtual time with the same typed error a
server produces (`Error.timeout_type` names the timeout), and are retried
under the activity's retry policy; the callback itself still runs at the
attempt's start, so its heartbeats all happen then. This test makes the first
attempt time out after a virtual minute and the retry succeed:

```ocaml
Temporal.Testing.mock_activity charge
  ~durations:[ Temporal.Duration.of_minutes 5L; Temporal.Duration.of_ms 0L ]
  (fun order -> Ok (receipt order))
```

An asynchronous activity (`Activity.define_async`, or a stub registered
with `Testing.mock_async_activity`) runs in-process too. An attempt that
returns `Will_complete_async` stays pending until the test finishes the
handle the callback handed off, through the ordinary
`Activity.Async_handle` functions: `complete` resolves the activity, `fail`
fails the attempt (retried under the policy with a new handle), `heartbeat`
restarts the heartbeat timeout and reports a cancellation request, and
`cancel` reports a requested cancellation. Its timeouts expire in virtual
time while it is pending, so finish the handle before waiting on `result`:

```ocaml
let pending = ref None in
let charge_stub =
  Temporal.Testing.mock_async_activity charge (fun context _order ->
      let handle = Temporal.Activity.Async_context.handle context in
      pending := Some handle;
      Temporal.Activity.Will_complete_async handle)
in
(* ... create the environment with charge_stub and start the workflow ... *)
let* () = Temporal.Activity.Async_handle.complete (Option.get !pending) receipt in
Temporal.Testing.result handle
```

`Testing.start` and `Testing.execute` take the `Client.start` options a test
usually needs. `?memo` and `?search_attributes` are the run's start maps;
upserts are merged into them and carried across continue-as-new, and
`Testing.memo` and `Testing.search_attributes` read them back.
`?id_conflict_policy` and `?id_reuse_policy` apply to a workflow ID that is
running or closed, and a refused start returns the error
`Client.already_started` recognizes (a child start applies its own reuse
policy). `?execution_timeout` and `?run_timeout`, and a child's timeouts,
expire in virtual time with an error whose `Error.timeout_type` is
`` `Start_to_close ``; a run timeout is retried under `?retry_policy`.

By default a workflow task failure (an exception or a `Defect`, `Codec`, or
`Bridge` error) ends the run with that error, so `result` reports it at
once. Create the environment with `~workflow_task_failure:`Retry` to keep the
run open instead, as a server does: `result` returns the failure,
`Testing.workflow_task_failure` reports it, queries answer from the state
before the failing task, and signals queue up. After fixing what the
workflow reads, `Testing.retry_workflow_tasks` replays the run's completed
tasks against a fresh execution and delivers the failed one again:

```ocaml
let* env =
  Temporal.Testing.create ~workflow_task_failure:`Retry ~workflows ~activities ()
in
let* handle = Temporal.Testing.start env order_workflow order in
(match Temporal.Testing.result handle with
 | Error _ -> assert (Temporal.Testing.workflow_task_failure handle <> None)
 | Ok _ -> assert false);
fix_the_bug ();
let* () = Temporal.Testing.retry_workflow_tasks env in
Temporal.Testing.result handle
```

The simulator is not a server. Schedule-to-start timeouts never expire, a
workflow task timeout is only reported, task retries happen only when the
test asks, and the replay does not check for nondeterminism; child
cancellation types are not distinguished; and Nexus and visibility queries
are not simulated. `Testing`'s interface lists every remaining difference.
An environment must be used from one system
thread. [`examples/testing`](../../examples/testing/example_workflow_test.ml)
tests the example application's workflow this way, with both its real and a
stubbed activity.

## Replay recorded histories before deploying

`Temporal.Testing` checks what new code does; `Temporal.Replay` checks that
changed code is still compatible with executions that already ran. It feeds a
recorded history to Temporal Core's replay worker, entirely offline, and
reports whether the registered OCaml workflow produced the same commands as
the original run. Use it in unit tests or a pre-deployment CI job with
histories exported from the executions you must not break:

```ocaml
let check_compatibility () =
  let bytes = In_channel.with_open_bin "order-123.pb" In_channel.input_all in
  match
    Temporal.Replay.History.of_protobuf ~workflow_id:"order-123" bytes
  with
  | Error error -> failwith (Temporal.Error.message error)
  | Ok history -> (
      match
        Temporal.Replay.replay
          ~workflows:
            [ Temporal.Replay.workflow ~signals:[ cancel_handler ] order_workflow ]
          history
      with
      | Ok () -> ()
      | Error failure ->
          prerr_endline (Temporal.Replay.failure_message failure);
          exit 1)
```

Register workflows with `Replay.workflow`, which takes the same definitions
and handlers as `Temporal.Worker.workflow`; codecs travel with the
definitions. Only workflow code runs: recorded activity and child-workflow
results come from the history. `Replay.replay_all` replays a list of
histories, each in an isolated native graph, and keeps every result.

The input is the binary protobuf encoding of one complete
`temporal.api.history.v1.History` message plus the execution's workflow ID,
which the workflow observes through `Workflow.info` during replay. Histories
from Temporal Server 1.21 or later also record the ID in their start event;
replay then requires the two to match and reports `Invalid_history` otherwise,
so one execution's history cannot be replayed under another's ID. A single
`GetWorkflowExecutionHistory` response is one page: fetch and concatenate
every page, because a truncated history can still pass while covering only
its first tasks. From an OCaml program connected to the server,
`Temporal.Client.fetch_history` does all of this: it fetches every page of a
run's history and returns a `Replay.History.t`, so no export or conversion
is needed:

```ocaml
let check_run handle =
  match Temporal.Client.fetch_history handle with
  | Error error -> Error (Temporal.Error.message error)
  | Ok history -> (
      match
        Temporal.Replay.replay
          ~workflows:[ Temporal.Replay.workflow ~signals:[ cancel_handler ] order_workflow ]
          history
      with
      | Ok () -> Ok ()
      | Error failure -> Error (Temporal.Replay.failure_message failure))
```

For files exported elsewhere, `temporal workflow show --output json` produces the
protobuf **JSON** form, so convert it with a protobuf library that has the
Temporal API descriptors, for example Python's
`google.protobuf.json_format.Parse` followed by `SerializeToString`; the
[replay example](../../examples/README.md#export-a-history) has a converter
that also accepts the legacy Web UI and `tctl` JSON shape and several pages.
Exported histories contain workflow inputs, results, and signal payloads;
treat them as production data, and prefer synthetic or scrubbed executions in
a repository. Scrub payloads only: every event must keep its `eventId` and
`eventTime`.

The result distinguishes:

- `Ok ()`: Core started the recorded run, delivered it to the registered
  workflow, and accepted every recorded workflow task, including runs that
  recorded failed tasks or a deliberate workflow failure.
- `Nondeterminism`: the code produced a different command sequence, for
  example a removed timer. `message` is Core's complete description, and
  `mismatch` gives the workflow ID and type, the first mismatching recorded
  event and the command it was matched against when Core names them, and
  Core's own sentence (see the troubleshooting example below).
- `Workflow_task_failed`: the workflow code raised, returned a defect, could
  not decode its input, or its type is not registered.
- `Invalid_history` and `Unsupported_history`: the input is not a valid
  history, or it uses a feature this SDK cannot replay yet.
- `Replay_error`: the replay could not run (an invalid registration or an
  SDK/runtime failure); the history's verdict is unknown.

### Locate an incompatible change

Suppose a deployed version waited for a review timer before completing, and
a refactor drops the timer:

```ocaml
(* Recorded executions ran this. *)
let publish draft =
  let open Temporal.Result_syntax in
  let* () = Temporal.Workflow.sleep review_delay in
  Ok (finalize draft)

(* The candidate release runs this. *)
let publish draft = Ok (finalize draft)
```

Replaying a history recorded by the old version prints one line (wrapped
here):

```text
nondeterminism (run 01a1...): workflow agent.publish (ID publish-42):
recorded event 5 (TimerStarted) does not match the current code's Complete
workflow command; Core: [TMPRL1100] Nondeterminism error: Complete workflow
machine does not handle this event: HistoryEvent(id: 5, TimerStarted); guard
intentional command changes with Temporal.Workflow.patched
```

Read it as: at recorded event 5 the original run started a timer, but the
current code completed the workflow instead. Open the history at that event
(`temporal workflow show --workflow-id publish-42`, or the Temporal UI) to see
which timer, activity, or child workflow the original code issued there and
which workflow task (the `WorkflowTaskCompleted` before it) produced it; then
find the command in the current code that now takes its place. The same
fields are available to programs:

```ocaml
match Temporal.Replay.replay ~workflows history with
| Error (Temporal.Replay.Nondeterminism { mismatch; _ }) ->
    Option.iter (Printf.printf "first mismatch at event %Ld\n")
      mismatch.event_id
| Error _ | Ok () -> ()
```

The line is always single and bounded: control characters in a workflow ID
or type are escaped (`\n`, `\xHH`), and each value is cut to 256 bytes
(Core's reason to 1,024) with `...(N bytes truncated)`; the `mismatch`
fields keep the exact values. `event_id`, `event_type`, and `command` are
`None` whenever Core's text does
not state them, for example when Core reports a recorded patch marker that
no `patched` call claimed; the SDK never guesses an event or an OCaml source
location. If the change is intentional, keep the old commands for recorded
executions behind a
[patch marker](#introduce-a-new-branch-with-a-patch-marker), and replay
histories recorded both before and after the change.

A clean replay is evidence only for the paths those histories recorded. A
branch no recorded execution has reached yet, such as an error handler or a
rarely sent signal, can still be incompatible, so keep histories that cover
the branches you change.

A successful replay covers only the paths the recorded history took, and Core
compares command shapes, not payload values: a changed activity argument or
result replays successfully. Guard intentional command changes with
[patch markers](#introduce-a-new-branch-with-a-patch-marker) and replay
histories recorded before and after the change. `replay` blocks the calling
thread; do not call it from workflow or activity code. Every call releases
its native resources before returning, on success and on every failure.

### Run a replay check before deploying

[`examples/replay`](../../examples/replay) is a small command to copy into an
application and run as the pre-deployment gate. Its reusable
`replay_command.ml` reads binary history files, replays each one offline,
prints one `PASS` or `FAIL` line per history, and exits with a distinct status
for nondeterminism (1), a failed workflow task (2), an invalid (3) or
unsupported (4) history, a replay that could not run (5), a usage error (64)
and an unreadable file (66). The application supplies only the entry point,
which must link the same workflow definitions, codecs, and handlers as the
production worker:

```ocaml
let () =
  Replay_command.main
    ~workflows:
      [
        Temporal.Replay.workflow ~signals:[ cancel_handler ] order_workflow;
        Temporal.Replay.workflow invoice_workflow;
      ]
```

```sh
order_replay.exe --workflow-id order-123 histories/order-123.pb \
  --workflow-id order-456 histories/order-456.pb
```

Run it in the job that builds the release candidate and fail the job on any
non-zero status. The command needs no server or credentials, only history
files exported with read access to the namespace. The
[examples guide](../../examples/README.md#export-a-history) gives the complete
`temporal workflow show --output json` export and JSON-to-protobuf conversion
steps, and the exit status table.

## 10. Validate locally

From the repository root, the focused Make targets are:

```sh
make test-unit
make test-runtime
make verify
make test-temporal-integration
```

The first two use deterministic test seams and do not require a running
server; `make test-unit` includes the `Temporal.Testing` suite. The integration target starts a fresh PostgreSQL and Temporal Server
Compose project, checks the schemas and frontend, runs the OCaml-owned Core
lifecycle executable, then runs a public worker and a separate public driver.
The worker executes registered workflows and activities. The driver is a
one-shot test runner, not a worker. Its current implementation stages 26
top-level workflow starts covering fan-out, timers, local and remote
activities, continue-as-new, the retry variants, delayed asynchronous
completion, child success/failure/cancellation/retry/start rejection, typed
workflow failure, direct cancellation and termination, queries, updates,
direct and workflow-to-workflow signals, and external cancellation. Readiness
markers guard control operations, and the start-to-close and heartbeat-timeout
retries remain serialized after the shorter heartbeat path. The complete [PR
#439 CI run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29824441578)
passed all current terminal assertions against Temporal Server 1.31 and
PostgreSQL. The historical [PR #289 CI
run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29333761719) verifies
the earlier seventeen-result baseline, and [PR #302](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29351689638)
first verifies its long-backoff extension. The
[PR #266 CI
run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29311239247) remains focused
evidence for typed signal delivery and condition wake-up, while the historical
[PR #210 CI run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29221151859)
remains evidence for the earlier nine-scenario slice. The implementation scope
and evidence boundary are described in the [acceptance design](../reference/two-ocaml-binary-e2e-acceptance.md)
and [live acceptance coverage](../reference/live-acceptance-coverage.md).

For the complete ownership and protocol rules, read the [runtime
invariants](../reference/runtime-invariants.md), [Core bridge reference](../reference/core-bridge.md),
and [native worker execution reference](../reference/native-worker-execution.md).
