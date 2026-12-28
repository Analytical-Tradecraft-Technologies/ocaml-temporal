(** Immutable metadata recorded on this run's start event. Payload bytes are
    copied on installation and observation; later search-attribute upserts do
    not change this historical snapshot. [None] and [Some []] remain distinct. *)
type start_metadata = {
  memo : (string * Temporal_base.Payload.t) list option;
  search_attributes : (string * Temporal_base.Payload.t) list option;
  execution_expiration_time : Temporal_protocol.Workflow_protocol.timestamp option;
}

(** Run-stable identity and start policy copied from Core's initialization
    job and the activation that carried it. [first_execution_run_id] is empty
    when Core omitted the initialization context. [parent] is [None] for a
    top-level workflow. [start_time] is the server's run start time when
    reported. The three timeouts and [retry_policy] are the exact values the
    server recorded on this run's start event ([None] when absent); they are
    metadata only and the runtime never schedules them.
    [first_workflow_task_backoff] is the delay the server already applied
    before this run's first task (a start delay, the wait for the next cron
    time, or continuation throttling) and [cron_schedule] the cron schedule
    recorded on the start event (#1158); both are [None] when absent and the
    runtime never acts on them. [continued_from]
    pairs the predecessor run ID with Core's reason for creating this run and
    is [None] for the first run of a chain, including a Temporal Schedule
    action whose continuation carries an empty run ID (#1015); a [Some]
    always names a real predecessor run. All fields are immutable values
    from history, so live execution and replay observe the same record. *)
type run_info = {
  workflow_id : string;
  run_id : string;
  workflow_type : string;
  attempt : int;
  first_execution_run_id : string;
  parent : Temporal_protocol.Workflow_protocol.namespaced_workflow_execution option;
  start_time : Temporal_protocol.Workflow_protocol.timestamp option;
  execution_timeout : Temporal_protocol.Workflow_protocol.duration option;
  run_timeout : Temporal_protocol.Workflow_protocol.duration option;
  task_timeout : Temporal_protocol.Workflow_protocol.duration option;
  retry_policy : Temporal_protocol.Workflow_protocol.retry_policy option;
  first_workflow_task_backoff : Temporal_protocol.Workflow_protocol.duration option;
  cron_schedule : string option;
  continued_from :
    (string * Temporal_protocol.Workflow_protocol.continue_as_new_initiator)
    option;
}

(** History facts reported with one activation. [history_size_bytes] is
    [None] when the activation carried no metadata, and
    [continue_as_new_suggested] is then [false] and
    [continue_as_new_reasons] empty. [continue_as_new_reasons] keeps Core's
    order and omits the protocol's [Suggest_unspecified] placeholder, which
    names no reason. *)
type activation_history = {
  history_length : int;
  history_size_bytes : int option;
  continue_as_new_suggested : bool;
  continue_as_new_reasons :
    Temporal_protocol.Workflow_protocol.suggest_continue_as_new_reason list;
}

(** The activities, timers, and commands belonging to one workflow execution.
    The runtime temporarily makes this context current while running that
    workflow's OCaml code. *)
type t

(** A typed key for one value stored separately in every workflow execution. *)
type 'a local

(** Creates an empty context whose futures use [scheduler]. [task_queue] is the
    deterministic default used by activities that do not override their queue;
    a worker supplies its own queue when it creates an execution. [namespace]
    is the worker's Temporal namespace, reported by [Temporal.Workflow.info];
    both default to ["default"] and are checked by {!validate_task_queue} and
    {!validate_namespace}, raising [Invalid_argument] on a defect. *)
val create :
  ?task_queue:string ->
  ?namespace:string ->
  ?randomness_seed:string ->
  Scheduler.t ->
  t

(** Checks a worker's implicit activity queue without allocating a context.
    [Ok ()] means that the byte string is non-empty, contains no NUL byte, is
    at most 65,536 bytes, and is valid UTF-8. The worker adapter uses this
    result to reject invalid configuration before accepting a worker; direct
    [create] callers still receive [Invalid_argument] for the same defect. *)
val validate_task_queue : string -> (unit, string) result

(** Checks a worker namespace with the same rules as {!validate_task_queue},
    so the worker adapter can reject it as typed configuration. *)
val validate_namespace : string -> (unit, string) result

(** Returns the context installed for the calling system thread, if any.
    Sibling threads of one Domain never observe each other's context. *)
val current : unit -> t option

(** True only while a synchronous read-only callback on this thread (a query
    handler or a live update validator, see {!with_read_only}) inspects the
    live execution whose scheduler has [owner_id]. Does not grant scheduler
    ownership or permission to mutate workflow state. *)
val query_read_owner_matches : int -> bool

(** True only in the current execution's scheduler turn, outside a read-only
    callback. Scoped command starts use this before allocating durable state. *)
val in_owner_turn : t -> bool

(** Response to a workflow cancellation job, local to this execution. *)
type cancellation_policy =
  | Immediate
  | Propagate
  | Propagate_until_child_failure of (Temporal_base.Error.t -> Temporal_base.Error.t)

(** Sets the run policy from a writable workflow turn. Defaults to [Immediate]. *)
val set_cancellation_policy : t -> cancellation_policy -> unit

(** Returns whether the current activation should process resolutions and
    queries without running any workflow fibers. Recognizes a new cancellation
    under either propagation policy and preserves a cancellation already in progress. *)
val prepare_cancellation : t -> Activation.job list -> bool

(** After the job pass, sends pending cancellations once in schedule order.
    Returns [None] while waiting, then cancellation or a grouped failure. *)
val cancellation_outcome : t -> (unit, Temporal_base.Error.t) result option

(** Allocates a key for execution-local workflow state. The key itself may be
    retained by a workflow definition and its registered interaction handlers;
    values written through it never cross execution-context boundaries. *)
val create_local : unit -> 'a local

(** Reads a key from one execution context, returning [None] until that run has
    assigned a value. *)
val get_local : t -> 'a local -> 'a option

(** Writes a key in one execution context. Raises [Invalid_argument] inside a
    read-only callback (see {!with_read_only}) before the value changes; the
    public setter returns a typed defect there instead of reaching this. *)
val set_local : t -> 'a local -> 'a -> unit

(** True while [t] runs a read-only callback: a live update validator or a
    query handler, inside {!with_read_only}. *)
val is_read_only : t -> bool

(** Returns [Ok ()], or inside a read-only callback (see {!with_read_only}) a
    non-retryable defect naming [what]. Public operations whose contract
    returns a result or future call it before validating, encoding, or
    allocating anything, so a rejected call mutates nothing. *)
val check_writable : t -> what:string -> (unit, Temporal_base.Error.t) result

(** Installs this run's start snapshot before workflow code executes. *)
val set_start_metadata : t -> start_metadata option -> unit

(** Returns a copy of the historical start snapshot, or [None] when this is a
    synthetic execution without initialization metadata. *)
val start_metadata : t -> start_metadata option

(** Records the timestamp attached to the activation that is about to run user
    workflow code. [None] is used for synthetic runtime activations, such as
    cache eviction, where no workflow clock is available. *)
val set_activation_timestamp :
  t -> Temporal_protocol.Workflow_protocol.timestamp option -> unit

(** Returns the timestamp captured for the current activation, if one exists.
    The public [Temporal.Workflow.now] wrapper converts it to its abstract
    deterministic time type. *)
val activation_timestamp :
  t -> Temporal_protocol.Workflow_protocol.timestamp option

(** Records the deployment/build identity attached to the current activation;
    [None] clears the value so metadata cannot leak between tasks. *)
val set_activation_deployment_version : t -> (string * string) option -> unit

(** Returns the deployment/build identity for the current activation, if Core
    supplied one. *)
val activation_deployment_version : t -> (string * string) option

(** Records whether Core is replaying history for the activation about to run.
    This must be installed before patch notifications and workflow dispatch. *)
val set_activation_is_replaying : t -> bool -> unit

(** Returns the replay status installed for the current activation; [false]
    before any activation has been installed. *)
val activation_is_replaying : t -> bool

(** Replaces the task-local history facts for the activation about to run.
    The native adapter calls this before dispatching jobs. *)
val set_activation_history : t -> activation_history -> unit

(** Returns the history facts installed for the current activation. *)
val activation_history : t -> activation_history

(** Installs the run identity before workflow code runs. Later activations
    omit initialization and retain the same value. *)
val set_run_info : t -> run_info option -> unit

(** Returns the run identity, or [None] for a synthetic execution that never
    received an initialization activation. *)
val run_info : t -> run_info option

(** Returns the validated worker task queue that owns this execution. *)
val task_queue : t -> string

(** Returns the validated namespace of the worker that owns this execution.
    Core activations do not carry the namespace, so it is worker
    configuration fixed for the execution's lifetime. *)
val namespace : t -> string

(** Records authoritative history evidence that [patch_id] is present for this
    execution. The evidence seeds only an ID that workflow code has not yet
    consulted; a decision already returned by [patched] or acted on by
    [deprecate_patch] is never changed. The ID has already passed the closed
    protocol validator and is copied before this execution retains it. *)
val notify_has_patch : t -> patch_id:string -> unit

(** Returns this execution's deterministic decision for [patch_id]. The first
    call fixes the decision for the run: true in live execution and false
    during replay unless Core previously notified the marker. Every call whose
    decision is true emits a non-deprecated marker command. A false decision
    emits one only after Core reported the marker following that decision, so
    Core can consume it; otherwise it emits nothing. The ID is copied before retention and emission. Calling this
    after shutdown, or inside a read-only callback (see {!with_read_only})
    where it could fix the run's decision, raises [Invalid_argument] before
    any decision or command changes. *)
val patched : t -> patch_id:string -> bool

(** Emits a deprecated marker command for [patch_id] when its retained
    decision is true, sharing the execution-local decision state used by
    [patched]; replay of a marker-free history emits nothing. Repeated
    deprecation calls are allowed. Mixing [patched] and [deprecate_patch] for one ID in the same
    execution raises [Invalid_argument] before a conflicting command is emitted;
    Core would otherwise keep only the first mode. The ID is copied before
    retention and emission, and calls after shutdown or inside a read-only
    callback raise [Invalid_argument], as for {!patched}. *)
val deprecate_patch : t -> patch_id:string -> unit

(** Replaces the deterministic stream with Core's reset seed. The activation
    adapter validates the canonical uint64 decimal before this job is applied.
    Raises [Invalid_argument] for malformed seeds or after shutdown. *)
val update_random_seed : t -> randomness_seed:string -> unit

(** Draws one deterministic integer [n] with [0 <= n < bound]. The stream is seeded from
    Temporal's initialization or reset metadata and advances only in this execution's
    owner Domain.  Invalid bounds and lifecycle misuse are typed defects. *)
val random_int : t -> bound:int -> (int, Temporal_base.Error.t) result

(** Draws a float [x] with [0. <= x < 1.] from the same stream (#1155): the
    top 53 bits of one (finalized) word scaled by 2{^-53}. Lifecycle misuse is a typed
    defect, as for {!random_int}. The float, bytes and UUID draws see each
    stream word through the SplitMix64 output finalizer; {!random_int}
    keeps the raw words. *)
val random_float : t -> (float, Temporal_base.Error.t) result

(** Largest length {!random_bytes} accepts. *)
val max_random_bytes : int

(** Draws [length] bytes (0 to {!max_random_bytes}) from the same stream,
    one word per eight bytes, little-endian (#1155). An out-of-range length
    and lifecycle misuse are typed defects. *)
val random_bytes : t -> length:int -> (string, Temporal_base.Error.t) result

(** Draws a version-4 UUID from the same stream (#1155), as 36 lowercase
    hexadecimal characters with hyphens, built from one {!random_bytes} draw
    of 16 bytes with the RFC 9562 version and variant bits set. *)
val uuid4 : t -> (string, Temporal_base.Error.t) result

(** Runs [action] in the read-only mode shared by live update validators and
    query handlers (#513). While it runs, every SDK-managed mutation of [t]
    is rejected before it changes state: random draws, timer, activity and
    child cancellation, and the public start operations return a typed
    defect; local writes, patch calls, upserts, sequence allocation, command
    emission and terminal commands raise [Invalid_argument]. The scheduler
    owner id is cleared, so no future can suspend and owner-checked scope
    and condition operations fail closed, and scheduler work, pending
    futures and observers cannot be created (see
    {!Future_store.with_read_only}). The callback may still read execution
    state, including its own scopes' status through
    {!query_read_owner_matches}. The previous mode is restored when [action]
    returns or raises, so nested extents and the update implementation that
    follows a successful validator are unaffected. This guards only state
    the SDK manages: OCaml references, objects, I/O and foreign calls in
    the callback are the application's responsibility. *)
val with_read_only : t -> (unit -> 'value) -> 'value

(** Emits one durable command that merges encoded values into the workflow's
    indexed search attributes. Keys and payloads are validated by the strict
    protocol encoder before Core receives the completion. An empty list emits
    no command, because Temporal Server rejects an empty upsert and replay
    would repeat the rejection on every task retry. Raises [Invalid_argument]
    after the execution has ended or inside a read-only callback (an update
    validator or query handler, see {!with_read_only}), even for an
    empty list, before any state changes. *)
val upsert_search_attributes :
   t -> (string * Temporal_base.Codec.payload) list -> unit

(** Emits one durable [ModifyWorkflowProperties] command that merges encoded
    values into the workflow memo (#1154), and folds them into the run's
    current memo, seeded from the start snapshot: an exact [binary/null]
    value removes its key. {!continue_as_new} passes that current memo to the
    successor once any memo upsert has run. Payloads are copied. An empty
    list emits no command and leaves the current memo unchanged. Raises
    [Invalid_argument] after the execution has ended or inside a read-only
    callback (an update validator or query handler), even for an empty list,
    before the current memo or command buffer changes. *)
val upsert_memo : t -> (string * Temporal_base.Codec.payload) list -> unit

(** [merge_upsert current upserted] applies one memo or search-attribute
    upsert as Temporal Server merges it: a value that is exactly the
    canonical [binary/null] payload removes its key, and any other value
    replaces an existing key in place or is appended. Neither list is
    mutated. The test environment uses it to simulate both maps. *)
val merge_upsert :
  (string * Temporal_base.Codec.payload) list ->
  (string * Temporal_base.Codec.payload) list ->
  (string * Temporal_base.Codec.payload) list

(** Runs [action] with [t] installed for the calling system thread and restores the previous
    context even if [action] raises. Nested calls are supported. *)
val with_context : t -> (unit -> 'value) -> 'value

(** Installs [t] for one synchronous query callback and runs it in the
    read-only mode of {!with_read_only}, which permits owner-checked scope
    status reads. Restores the previous thread-local bindings even if the
    callback raises. *)
val with_read_only_query : t -> (unit -> 'value) -> 'value

(** Runs [action] with no workflow context installed and restores the previous
    context afterward. Infrastructure callbacks that must not re-enter
    deterministic workflow state use this boundary. *)
val without_context : (unit -> 'value) -> 'value

(** Sum of the threads on the calling Domain that hold a current-context
    binding, a read-only callback marker, or a read-only future marker. It
    is zero whenever no [with_context], [with_read_only],
    [with_read_only_query], or [without_context] extent is active on the
    Domain; tests use it to detect leaked bindings. *)
val bound_thread_count : unit -> int

(** Creates an already-resolved future owned by the context scheduler. It is
    permitted inside a read-only callback, which uses it for typed
    rejections, because it leaves no scheduler state behind. *)
val resolved :
  t ->
  ('value, Temporal_base.Error.t) result ->
  ('value, Temporal_base.Error.t) Future_store.t

(** Creates a pending, scheduler-owned notification future and its resolver.
    This is an internal coordination primitive for deterministic workflow
    helpers such as cancellation scopes; it emits no Temporal command and is
    closed automatically with the workflow context. Raises [Invalid_argument]
    inside a read-only callback, where the pending future would outlive the
    callback on the live path only. *)
val create_signal :
  t ->
  (unit, Temporal_base.Error.t) Future_store.t
  * (unit, Temporal_base.Error.t) Future_store.resolver

(** Evaluates a condition predicate immediately and, if false, suspends the
    current workflow fiber on the execution's private condition store. *)
val wait_until :
  t ->
  predicate:(unit -> (bool, Temporal_base.Error.t) result) ->
  (unit, Temporal_base.Error.t) result

(** Re-evaluates all false condition predicates in deterministic registration
    order and reports whether any waiter was settled. *)
val notify_conditions : t -> bool

(** Creates a detached failed future for an operation attempted without an
    active workflow context. *)
val detached_error :
  message:string -> ('value, Temporal_base.Error.t) Future_store.t

(** Assigns a sequence number, records how to decode the eventual result,
    produces a complete schedule-activity command, and returns the decoded
    output future together with an owner-checked cancellation operation.
    [activity_id] and [task_queue] default deterministically; when all timeout
    options are absent, a 60-second start-to-close timeout is used because
    Temporal requires at least one activity timeout. The cancellation operation
    emits at most one activity-cancellation command for its sequence and
    remains a valid no-op after a terminal result or activity-start failure.
    Calls made without this context current are typed lifecycle defects, and
    so is a cancellation from a read-only callback, which changes nothing.
    Scheduling itself raises [Invalid_argument] inside a read-only callback
    (the public layer rejects that case first with {!check_writable}).
    [input] is the exact argument list sent to Core; the public layer decides
    it from the input codec ([Codec_private.encode_arguments]). *)
val schedule_activity :
  t ->
  name:string ->
  input:Temporal_base.Codec.payload list ->
  ?activity_id:string ->
  ?task_queue:string ->
  ?schedule_to_close_timeout:int64 ->
  ?schedule_to_start_timeout:int64 ->
  ?start_to_close_timeout:int64 ->
  ?heartbeat_timeout:int64 ->
  ?retry_policy:Activation.retry_policy ->
  ?priority:Activation.priority ->
  ?cancellation_type:Activation.activity_cancellation_type ->
  ?do_not_eagerly_execute:bool ->
  ?local:bool ->
  decode:(Temporal_base.Codec.payload -> ('output, Temporal_base.Error.t) result) ->
  unit ->
  ( ('output, Temporal_base.Error.t) Future_store.t
  * (unit -> (unit, Temporal_base.Error.t) result) )

(** Schedules one local activity through Temporal Core's local-activity lane.
    Unlike [schedule_activity], this command has no remote task queue,
    heartbeat timeout, priority, or eager-execution setting; Core retries it
    locally and records the result in workflow history for replay. Core can
    delegate long retry delays to language-owned workflow timers. Cancellation
    during such a delay removes the timer and settles the original future with
    [Cancelled] under every policy, since no attempt is running. Cancellation
    of a running attempt still follows Core's selected policy. *)
val schedule_local_activity :
  t ->
  name:string ->
  input:Temporal_base.Codec.payload list ->
  ?activity_id:string ->
  ?schedule_to_close_timeout:int64 ->
  ?schedule_to_start_timeout:int64 ->
  ?start_to_close_timeout:int64 ->
  ?retry_policy:Activation.retry_policy ->
  ?cancellation_type:Activation.activity_cancellation_type ->
  decode:(Temporal_base.Codec.payload -> ('output, Temporal_base.Error.t) result) ->
  unit ->
  ( ('output, Temporal_base.Error.t) Future_store.t
  * (unit -> (unit, Temporal_base.Error.t) result) )

(** Assigns a private correlation sequence, records how to decode the child
    result, emits a command containing the application-supplied durable [id]
    and optional Core-owned retry policy, and returns the child result future,
    the start-stage future, and a cancellation operation. The start-stage
    future resolves with the child's run ID when Core reports the start
    acknowledgment, or with the start failure (or pre-start cancellation)
    that also resolves the result future; it never waits for the child to
    finish.
    The default policy is [Child_try_cancel], so cancellation requests the
    child unless a caller explicitly chooses [Child_abandon]. The operation is
    valid only while this context is current; it emits at most one cancellation
    command and leaves Core to resolve the future. A repeated valid call is a
    no-op, including after Core has delivered a terminal result or start
    failure; a call after context shutdown remains a typed lifecycle defect,
    as does a cancellation from a read-only callback, which emits nothing.
    Starting a child raises [Invalid_argument] inside a read-only callback,
    as for [schedule_activity]. [input] is the exact argument list sent to Core, as for
    [schedule_activity]. The optional timeouts are exact milliseconds that
    the caller has already validated; they, [id_reuse_policy], and the
    [memo] and [search_attributes] maps (#1135, keys validated and payloads
    copied by the caller) are placed in the command, and omitting them keeps
    the command unchanged. *)
val start_child_workflow :
  t ->
  id:string ->
  name:string ->
  input:Temporal_base.Codec.payload list ->
  ?retry_policy:Activation.retry_policy ->
  ?task_queue:string ->
  ?parent_close_policy:Activation.child_workflow_parent_close_policy ->
  ?execution_timeout:int64 ->
  ?run_timeout:int64 ->
  ?task_timeout:int64 ->
  ?id_reuse_policy:Activation.child_workflow_id_reuse_policy ->
  ?memo:(string * Temporal_base.Codec.payload) list ->
  ?search_attributes:(string * Temporal_base.Codec.payload) list ->
  ?cancellation_type:Activation.child_workflow_cancellation_type ->
  decode:(Temporal_base.Codec.payload -> ('output, Temporal_base.Error.t) result) ->
  unit ->
  ( ('output, Temporal_base.Error.t) Future_store.t
  * (string, Temporal_base.Error.t) Future_store.t
  * (reason:string -> (unit, Temporal_base.Error.t) result) )

(** Sends a signal to an external workflow and returns a future resolved by
    Core's delivery acknowledgement or structured failure. Raises
    [Invalid_argument] inside a read-only callback, before a sequence is
    allocated. *)
val signal_external_workflow :
  t ->
  workflow_id:string ->
  run_id:string ->
  signal_name:string ->
  input:Temporal_base.Codec.payload list ->
  ?child_workflow_only:bool ->
  ?headers:(string * Temporal_base.Codec.payload) list ->
  unit ->
  (unit, Temporal_base.Error.t) Future_store.t

(** Requests cancellation of an external workflow and returns a future for
    Core's asynchronous resolution. Raises [Invalid_argument] inside a
    read-only callback, before a sequence is allocated. *)
val cancel_external_workflow :
  t ->
  workflow_id:string ->
  run_id:string ->
  reason:string ->
  unit ->
  (unit, Temporal_base.Error.t) Future_store.t

(** Emits a durable timer command and returns a future resolved by [fire_timer]
    together with its cancellation operation. The duration is an exact
    non-negative millisecond count. Cancelling a pending timer emits
    [Cancel_timer] once and settles the future with a [`Cancelled] error;
    cancelling after it fired or was already cancelled is [Ok ()] with no
    command, as is any cancellation after a terminal command sealed the
    context. Cancellation outside this execution, or of a pending timer from
    a read-only callback, is a typed defect that changes nothing. Starting a
    timer raises [Invalid_argument] inside a read-only callback. *)
val start_timer :
  t ->
  int64 ->
  (unit, Temporal_base.Error.t) Future_store.t
  * (unit -> (unit, Temporal_base.Error.t) result)

(** Retires an activity and supplies its result to the pending future.
    During cancellation propagation this only releases the corresponding
    wait, without decoding the payload. Unknown or repeated numbers return a
    non-retryable bridge error. *)
val resolve_activity :
  t ->
  seq:int64 ->
  (Temporal_base.Codec.payload, Temporal_base.Error.t) result ->
  (unit, Temporal_base.Error.t) result

(** Retains a pending local activity while scheduling the workflow timer Core
    requested for a long retry backoff. The job is validated immediately, but
    the timer's sequence allocation and [Start_timer] command are queued on the
    execution scheduler, so they follow commands from fibers woken by earlier
    jobs of the same activation; this keeps command order identical when Core
    merges live activations on replay. When the timer fires, queued work
    likewise re-emits the same activity sequence with the supplied attempt and
    original schedule timestamp. Callers must run the scheduler to observe
    either command. Terminal resolution remains responsible for completing the
    activity future. *)
val resolve_local_activity_backoff :
  t ->
  seq:int64 ->
  attempt:int64 ->
  backoff_milliseconds:int64 ->
  original_schedule_time:Temporal_protocol.Workflow_protocol.timestamp option ->
  (unit, Temporal_base.Error.t) result

(** Completes and removes the pending child workflow with this private
    correlation sequence. Cancellation propagation settles the wait without
    resuming the workflow. If the group failure filter raises, returns a
    defect so the caller fails the task immediately.
    Unknown and repeated numbers are bridge defects, as
    is a terminal result before the start acknowledgment, except for a
    [`Cancelled] error after the workflow requested cancellation: Core resolves
    a [Try_cancel] or [Abandon] child cancelled between start initiation and
    start acknowledgment that way without a separate start resolution. *)
val resolve_child_workflow :
  t ->
  seq:int64 ->
  (Temporal_base.Codec.payload, Temporal_base.Error.t) result ->
  (unit, Temporal_base.Error.t) result

(** Completes one external workflow signal/cancellation operation. *)
val resolve_external_workflow :
  t ->
  operation:[ `Cancel | `Signal ] ->
  seq:int64 ->
  (unit, Temporal_base.Error.t) result ->
  (unit, Temporal_base.Error.t) result

(** Records a child start acknowledgment. [Ok run_id] advances the pending
    child without resolving its result future; [Error] retires the child and
    resolves that future with the typed start failure or releases a pending
    workflow cancellation wait. *)
val resolve_child_workflow_start :
  t ->
  seq:int64 ->
  (string, Temporal_base.Error.t) result ->
  (unit, Temporal_base.Error.t) result

(** Completes and removes the pending timer with this sequence number. *)
val fire_timer : t -> seq:int64 -> (unit, Temporal_base.Error.t) result

(** Appends a command to the current activation output buffer. Once sealed,
    only query responses can be appended; durable commands remain suppressed.
    Inside a read-only callback any command other than a query response
    raises [Invalid_argument] before the buffer changes. *)
val emit : t -> Activation.command -> unit

(** Raises [Invalid_argument] naming [what] when [context] is running a
    read-only callback (a live update validator or a query handler, see
    {!with_read_only}), and returns otherwise. A terminal public
    operation calls it before any validation or encoding whose failure would
    call {!terminate}: terminating there would seal the context and fail the
    whole workflow task from a path that replay skips, instead of rejecting
    only the query or update. *)
val reject_in_read_only_callback : t -> what:string -> unit

(** Buffers a terminal command and stops the current workflow fiber. This is a
    package-private control boundary used by terminal workflow operations.
    Raises [Invalid_argument] inside a read-only callback before the command
    is buffered or the context sealed. *)
val terminate : t -> Activation.command -> 'value

(** Buffers a continue-as-new command and stops the current workflow fiber.
    The successor input is encoded into its argument list before it reaches
    this private operation. A non-empty [memo] (#1153) becomes the
    successor's memo and is copied; otherwise the command carries the current
    memo after an {!upsert_memo}, and an empty memo (Core reuses the start
    memo) when there was none. [options] (default
    {!Activation.Continue_as_new_options.none}) holds the other successor
    settings, already validated by the public API. Raises [Invalid_argument]
    inside a read-only callback (see {!with_read_only}) before
    anything is buffered, as {!upsert_memo} does. *)
val continue_as_new :
  ?memo:(string * Temporal_base.Codec.payload) list ->
  ?options:Activation.Continue_as_new_options.t ->
  t -> workflow_type:string -> input:Temporal_base.Codec.payload list -> 'value

(** True when the pending command buffer already holds a terminal workflow
    command such as complete, fail, cancel, or continue-as-new. *)
val has_buffered_terminal : t -> bool

(** Returns buffered commands in emission order and atomically clears them. *)
val take_commands : t -> Activation.command list

(** Closes the scheduler and removes all saved activity, child workflow, and
    timer callbacks. Calling it more than once is safe. *)
val shutdown : t -> unit
