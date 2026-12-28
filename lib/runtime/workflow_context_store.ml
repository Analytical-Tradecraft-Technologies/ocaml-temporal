(** Immutable metadata recorded on this run's start event. Payload bytes are
    copied on installation and observation; later search-attribute upserts do
    not change this historical snapshot. [None] and [Some []] remain distinct. *)
type start_metadata = {
  memo : (string * Temporal_base.Payload.t) list option;
  search_attributes : (string * Temporal_base.Payload.t) list option;
  execution_expiration_time : Temporal_protocol.Workflow_protocol.timestamp option;
}

(** Run-stable identity and start policy reported by Core's initialization
    job; see the interface. *)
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

(** History facts reported with one activation; see the interface. *)
type activation_history = {
  history_length : int;
  history_size_bytes : int option;
  continue_as_new_suggested : bool;
  continue_as_new_reasons :
    Temporal_protocol.Workflow_protocol.suggest_continue_as_new_reason list;
}

(** Workflow cancellation is immediate unless the run explicitly opts in. *)
type cancellation_policy =
  | Immediate
  | Propagate
  | Propagate_until_child_failure of (Temporal_base.Error.t -> Temporal_base.Error.t)

(** Completion waits for children may form one group. Activity waits and
    request acknowledgements always settle independently. *)
type cancellation_wait =
  | Independent
  | Child_group of (Temporal_base.Error.t -> Temporal_base.Error.t)

(** Completion obligations are fixed before a cancellation batch resolves
    any starts. Independent waits can outlive the first child error. *)
type cancellation_drain = {
  waiting : (int64, cancellation_wait) Hashtbl.t;
  mutable failure : Temporal_base.Error.t option;
}

(** [Requested] suppresses normal work while the activation's resolutions
    retire operations. [Draining] tracks only sequences whose cancellation
    policy requires a Core resolution, including previously cancelled work. *)
type cancellation_state =
  | Running of cancellation_policy
  | Requested of cancellation_drain
  | Draining of cancellation_drain

(** Function saved for each pending activity. It receives the raw payload,
    decodes it to the activity's declared output type, and completes the future
    returned to workflow code. *)
type activity_resolution =
  (Temporal_base.Codec.payload, Temporal_base.Error.t) result -> unit

(** The remote cancellation flag is shared with both the handle and its
    scope. Local activities have their own backoff and cancellation state. *)
type activity_state = {
  resolve_activity_result : activity_resolution;
  remote_cancellation : (Activation.activity_cancellation_type * bool ref) option;
}

(** Language-owned retry phase of one local activity (#809). Core's backoff
    job and the backoff timer's firing are both applied during the activation
    job pass, but their commands are emitted by scheduler work queued at that
    point, exactly where a fiber woken by the same job would run. Commands
    therefore keep their relative order with commands from fibers woken by
    earlier jobs whether Core delivers those jobs in one activation or several,
    which is what makes the live history replayable.

    - [Backoff_idle]: no retry delay is in progress; an attempt is either
      running in Core or the activity is about to be resolved.
    - [Backoff_timer_queued]: Core requested a backoff and the work that
      allocates the timer sequence and emits [Start_timer] is queued.
    - [Backoff_timer seq]: the retry timer with sequence [seq] is outstanding.
    - [Backoff_retry_queued]: the timer fired and the work that re-emits
      [Schedule_local_activity] is queued.

    Every non-idle phase rejects a further Core backoff job for the sequence
    and lets cancellation settle the operation without involving Core: no
    [Request_cancel_local_activity] is emitted then, because Core no longer
    owns an attempt and rejects the cancel (#1208). *)
type local_activity_backoff =
  | Backoff_idle
  | Backoff_timer_queued
  | Backoff_timer of int64
  | Backoff_retry_queued

(** Retains the immutable request fields needed to re-emit one local activity
    after Core asks the language layer to back off. The resolver remains in the
    ordinary activity table so terminal completions use the same lifecycle;
    [backoff] tracks the language-owned retry delay and makes duplicate Core
    backoff jobs fail closed. [cancellation_requested] shares the handle's
    decision so a later backoff job cannot revive a cancelled operation. *)
type local_activity_state = {
  activity_id : string;
  activity_type : string;
  arguments : Temporal_base.Codec.payload list;
  schedule_to_close_timeout : int64 option;
  schedule_to_start_timeout : int64 option;
  start_to_close_timeout : int64 option;
  retry_policy : Activation.retry_policy option;
  local_retry_threshold : int64 option;
  cancellation_type : Activation.activity_cancellation_type;
  cancellation_requested : bool ref;
  mutable attempt : int64;
  mutable original_schedule_time :
    Temporal_protocol.Workflow_protocol.timestamp option;
  mutable backoff : local_activity_backoff;
}

(** Function saved for each pending child workflow. Child and activity
    resolutions have the same wire payload shape but remain in separate tables,
    preventing one job kind from resolving an operation of the other kind. *)
type child_workflow_resolution =
  (Temporal_base.Codec.payload, Temporal_base.Error.t) result -> unit

(** A child resolver survives its start acknowledgment. Core first reports the
    assigned run ID, then later reports the terminal payload or failure. Keeping
    both pieces in one table entry prevents a successful start from being
    mistaken for completion and gives duplicate acknowledgments a typed error.
    [cancellation_requested] is the same cell the public handle's [cancel]
    closure sets; sharing it lets the resolver accept Core's cancelled
    resolution for a child that never reported a start acknowledgment.
    [resolve_started] settles the handle's start-stage future exactly once:
    with the run ID on acknowledgment, or with the same error as the result
    future when the child never starts (#1040). *)
type child_workflow_state = {
  resolve : child_workflow_resolution;
  resolve_started : (string, Temporal_base.Error.t) result -> unit;
  mutable start_run_id : string option;
  cancellation_type : Activation.child_workflow_cancellation_type;
  cancellation_requested : bool ref;
}

(** Resolver retained for one external signal or cancellation command. The
    command future resolves only after Core reports delivery or a structured
    failure, preserving Temporal's asynchronous semantics. *)
type external_workflow_resolution =
  (unit, Temporal_base.Error.t) result -> unit

(** The Core job kind is retained with each external resolver. Signal and
    cancellation completions have the same payload type, so checking this
    discriminator prevents a malformed or reordered activation from resolving
    the wrong workflow future. *)
type external_operation = [ `Signal | `Cancel ]

type external_workflow_state = {
  operation : external_operation;
  resolve : external_workflow_resolution;
}

(** Identifies the one language-level patch operation selected for a durable
    patch ID during this reconstructed execution. Temporal Core keeps the first
    marker command for an ID, so silently mixing active and deprecated commands
    would make source order determine durable history. *)
type patch_mode = Active | Deprecated

(** Replay evidence and source-level API mode retained for one durable patch
    ID. [mode = None] means no local patch call has run yet; in that state
    [decision] only records that Core reported the marker and may still be
    seeded by [notify_has_patch]. Once the first local call selects [mode],
    [decision] has been returned to (or acted on by) workflow code and is
    immutable for the rest of this execution. [marker_reported] records
    separately that Core reported a history marker for the ID, even after the
    decision was fixed at [false]: Core requires a [SetPatchMarker] command to
    consume a non-deprecated history marker, so a later call must still emit
    one without changing the branch already taken. *)
type patch_state = {
  mutable decision : bool;
  mutable mode : patch_mode option;
  mutable marker_reported : bool;
}

(** A typed key for one workflow-local value. The integer is allocated once at
    key creation; each execution context stores its own value under that key,
    so two workflow runs cannot observe one another's mutable state. The
    representation is private because the runtime is the only code allowed to
    associate a key with an erased value in the execution store. *)
type 'a local = { id : int }

(** Allocates unique identities for workflow-local keys without sharing any
    application value between executions. *)
let next_local_id = Atomic.make 0

(** State shared by SDK operations in one workflow execution. Activities and
    timers use increasing sequence numbers so later activation jobs can identify
    the command they complete. Commands are stored in reverse order because
    adding to the front of an OCaml list is constant time. *)
type t = {
  scheduler : Scheduler.t;
  task_queue : string;
  (* Validated namespace of the worker that owns this execution. Activations
     do not carry it, so the worker adapter supplies it at construction. *)
  namespace : string;
  mutable start_metadata : start_metadata option;
  (* The run's memo after its own [upsert_memo] calls, or [None] before the
     first one. It is derived only from the start snapshot and the run's
     deterministic upserts, so replay rebuilds the same value, and
     [continue_as_new] passes it to the successor because Core would
     otherwise reuse the start memo and drop the upserts (#1154). *)
  mutable current_memo : (string * Temporal_base.Payload.t) list option;
  (* Installed once from the initialization activation; strings are
     immutable copies owned by the protocol decoder, so they can be shared. *)
  mutable run_info : run_info option;
  conditions : Condition_store.t;
  mutable activation_timestamp :
    Temporal_protocol.Workflow_protocol.timestamp option;
  (* Deployment metadata is task-local. Core may route successive tasks for
     one run to different builds, so replace it before every activation. *)
  mutable activation_deployment_version : (string * string) option;
  (* Replaced before every activation. Patch decisions use this flag only when
     their ID has neither been notified nor consulted in this execution. *)
  mutable activation_is_replaying : bool;
  (* Task-local history facts, replaced before every activation like the
     replay flag so a later task never observes stale continue-as-new
     advice. *)
  mutable activation_history : activation_history;
  (* Patch decisions are execution-local durable-language state. A cached
     [false] is as significant as [true], because replay without a marker must
     continue taking the pre-patch branch for the lifetime of this run. *)
  patches : (string, patch_state) Hashtbl.t;
  mutable next_sequence : int64;
  mutable cancellation : cancellation_state;
  activities : (int64, activity_state) Hashtbl.t;
  local_activities : (int64, local_activity_state) Hashtbl.t;
  child_workflows : (int64, child_workflow_state) Hashtbl.t;
  external_workflows : (int64, external_workflow_state) Hashtbl.t;
  timers : (int64, unit -> unit) Hashtbl.t;
  (* Values keyed here belong only to this execution context. The [Obj]
     boundary is private and safe because callers can only use the same
     existentially typed key returned by [create_local]. *)
  locals : (int, Obj.t) Hashtbl.t;
  (* Seeded deterministic pseudo-random state. Temporal supplies the initial
     seed and replacements after reset; keeping the state in the execution context
     makes repeated calls replay identically without consulting process-global
     randomness or the host clock. *)
  mutable random_state : int64;
  (* True only while a read-only callback runs: a live update validator,
     which replay skips, or a query handler, whose activation records no
     command (#513). Every SDK-managed mutation of this context (local
     values, the random stream, patch decisions, sequence allocation,
     command emission, upserts, terminal operations) is rejected while it
     is set, before any state changes. [with_read_only] owns the flag and
     restores the previous value on return or exception. *)
  mutable read_only : bool;
  mutable commands_rev : Activation.command list;
  (* Once true, [emit] ignores new commands. Set at the start of [shutdown]
     before waiters are discontinued so Fun.protect finally blocks cannot
     append cancel commands after a terminal command. *)
  mutable sealed : bool;
}

(** Validates a worker-scoped name (the task queue or namespace) before it is
    retained by an execution; [field] names the value in the diagnostic.
    Queue names cross the strict JSON boundary even when workflow code omits
    [~task_queue], so rejecting an empty, NUL-containing, oversized, or
    non-UTF-8 default at execution construction keeps configuration failures
    out of the later workflow command path. The result carries the stable
    diagnostic so worker construction can reject the same value without
    catching an exception. *)
let validate_worker_name ~field value =
  if String.equal value "" then
    Error (field ^ " must not be empty")
  else if String.contains value '\000' then
    Error (field ^ " must not contain NUL")
  else if String.length value > 65_536 then
    Error (field ^ " exceeds 65536 bytes")
  else if not (Temporal_base.Codec.valid_utf_8 value) then
    Error (field ^ " must be valid UTF-8")
  else Ok ()

(** Applies the shared worker-name rules to the implicit activity queue. *)
let validate_task_queue task_queue =
  validate_worker_name ~field:"task_queue" task_queue

(** Applies the same rules to the worker namespace before it is exposed
    through [Temporal.Workflow.Info.namespace]. *)
let validate_namespace namespace =
  validate_worker_name ~field:"namespace" namespace

(** Converts canonical uint64 decimal text into the generator's bit pattern.
    Zero retains the existing nonzero fallback required by xorshift. *)
let seed_of_decimal seed =
  let maximum = "18446744073709551615" in
  if String.length seed = 0
     || (String.length seed > 1 && Char.equal seed.[0] '0')
     || not (String.for_all (function '0' .. '9' -> true | _ -> false) seed)
     || String.length seed > String.length maximum
     || (String.length seed = String.length maximum
        && String.compare seed maximum > 0)
  then invalid_arg "randomness seed must be an unsigned decimal string";
  (* Arithmetic on [Int64] deliberately wraps modulo 2^64.  The protocol
     validator already bounds the input to uint64, so this parser accepts the
     full Core range without an intermediate signed conversion. *)
  let state =
    String.fold_left
      (fun state digit ->
        Int64.add (Int64.mul state 10L)
          (Int64.of_int (Char.code digit - Char.code '0')))
      0L seed
  in
  if Int64.equal state 0L then 1L else state

(** History facts used before any activation has been installed, and for
    synthetic activations that carry no metadata. *)
let empty_activation_history =
  { history_length = 0; history_size_bytes = None;
    continue_as_new_suggested = false; continue_as_new_reasons = [] }

(** Creates empty activity and timer tables. The tables grow normally if a
    workflow has more than the small initial capacity. *)
let create ?(task_queue = "default") ?(namespace = "default")
    ?(randomness_seed = "0") scheduler =
  match
    Result.bind (validate_task_queue task_queue) (fun () ->
        validate_namespace namespace)
  with
  | Error message ->
      (* Preserve the existing execution-construction contract for callers
         that create a runtime directly: invalid worker configuration is a
         programmer defect at this lower-level API. The worker adapter uses
         [validate_task_queue] and [validate_namespace] directly and returns
         a typed configuration error before it publishes any execution
         state. *)
      invalid_arg message
  | Ok () ->
      {
        scheduler;
        task_queue;
        namespace;
        start_metadata = None;
        current_memo = None;
        run_info = None;
        conditions = Condition_store.create scheduler;
        activation_timestamp = None;
        activation_deployment_version = None;
        activation_is_replaying = false;
        activation_history = empty_activation_history;
        patches = Hashtbl.create 8;
        next_sequence = 0L;
        cancellation = Running Immediate;
        activities = Hashtbl.create 16;
        local_activities = Hashtbl.create 16;
        child_workflows = Hashtbl.create 16;
        external_workflows = Hashtbl.create 16;
        timers = Hashtbl.create 16;
        locals = Hashtbl.create 8;
        random_state = seed_of_decimal randomness_seed;
        read_only = false;
        commands_rev = [];
        sealed = false;
      }

(** Copies the mutable payload bodies in the run's start snapshot. Metadata
    strings and timestamps are immutable and can safely be shared. *)
let copy_start_metadata (value : start_metadata) =
  let copy = Option.map (List.map (fun (key, (payload : Temporal_base.Payload.t)) ->
    (key, { payload with data = Bytes.copy payload.data }))) in
  { value with memo = copy value.memo; search_attributes = copy value.search_attributes }

(** Installs the snapshot before the first workflow fiber runs. Later
    activations omit initialization and retain the same run-local value. *)
let set_start_metadata context value =
  context.start_metadata <- Option.map copy_start_metadata value

(** Returns an independently owned snapshot so workflow code cannot mutate
    the value observed by another handler or later activation. *)
let start_metadata context = Option.map copy_start_metadata context.start_metadata

(** Stores the currently running workflow separately for each system thread
    of each OCaml Domain. Keying by Domain alone is insufficient: workers hosted
    on sibling threads of one Domain may interleave activations, and a shared
    slot would let one record commands in the other's execution (#765). *)
let current_binding = Thread_binding.create ()

(** Reads the calling thread's installed workflow context. *)
let current () = Thread_binding.get current_binding

(** Marks the synchronous read-only callback (a query handler or, since #513,
    a live update validator) allowed to read immutable observations of its
    own live execution. This is separate from the scheduler owner marker:
    read-only callbacks must never gain permission to mutate scopes or resume
    fibers. *)
let query_read_binding = Thread_binding.create ()

(** Accepts a scope status read only in the marked read-only callback for its
    owning live execution. Both dynamic bindings are thread-local, and the sealed check
    rejects a scope retained after terminal workflow completion. *)
let query_read_owner_matches owner_id =
  match (Thread_binding.get query_read_binding, current ()) with
  | Some query_context, Some current_context
    when query_context == current_context
         && not query_context.sealed
         && Scheduler.is_active query_context.scheduler ->
      Scheduler.id query_context.scheduler = owner_id
  | _ -> false

(** Commands attached to a scope must originate in a scheduler turn, even
    though a read-only callback may read that scope's status. Reject the
    read-only marker as well as a paused or sealed scheduler before
    allocation. *)
let in_owner_turn context =
  match (Thread_binding.get query_read_binding, current ()) with
  | None, Some current_context when current_context == context ->
      not context.sealed
      && Scheduler.is_active context.scheduler
      && Future_store.current_owner_matches (Scheduler.id context.scheduler)
  | _ -> false

(** Reports whether [context] is running a read-only callback, an update
    validator or a query handler (see {!with_read_only}). *)
let is_read_only context = context.read_only

(** Rejects an SDK operation from a read-only callback (#513) with
    [Invalid_argument] naming [what], before any state or command buffer
    changes. The callbacks are read-only because replay cannot reproduce
    their effects: update validators run only for live requests and are
    skipped on replay, and a query activation records no commands. Public
    operations whose contract already raises for programmer misuse (patching,
    upserts, continue-as-new) rely on this directly; operations that return a
    result call {!check_writable} first, and the private operations below
    keep this as their backstop. *)
let reject_in_read_only_callback context ~what =
  if context.read_only then
    invalid_arg
      ("Temporal workflow " ^ what
     ^ " cannot be used in a read-only update validator or query handler")

(** Typed form of {!reject_in_read_only_callback} for operations whose public
    contract returns a result or a future: a read-only callback receives a
    non-retryable defect naming [what] and nothing is mutated. *)
let check_writable context ~what =
  if context.read_only then
    Error
      (Temporal_base.Error.defect
         ~message:
           ("Temporal workflow " ^ what
          ^ " cannot be used in a read-only update validator or query handler"))
  else Ok ()

(** Selects the replay-sensitive policy before any cancellation is delivered. *)
let set_cancellation_policy context policy =
  reject_in_read_only_callback context ~what:"cancellation policy";
  context.cancellation <- Running policy

(** A caller waiting for a group of child starts can leave that wait on
    cancellation. Still request cancellation for every sibling. Neither
    abandoned children nor request-only waits belong to the group. *)
let child_completion_wait context = function
  | Immediate | Propagate -> Some Independent
  | Propagate_until_child_failure filter ->
      let starting (child : child_workflow_state) =
        child.cancellation_type = Activation.Child_wait_cancellation_completed
        && Option.is_none child.start_run_id
      in
      if Seq.exists starting (Hashtbl.to_seq_values context.child_workflows)
      then None
      else Some (Child_group filter)

(** Capture the group that workflow code was awaiting on entry. A start
    acknowledgement later in this batch cannot change that phase. *)
let begin_cancellation context policy =
  let waiting = Hashtbl.create 8 in
  Option.iter
    (fun wait ->
      Hashtbl.iter
        (fun seq (child : child_workflow_state) ->
          if child.cancellation_type = Activation.Child_wait_cancellation_completed
          then Hashtbl.add waiting seq wait)
        context.child_workflows)
    (child_completion_wait context policy);
  Requested { waiting; failure = None }

(** Recognize cancellation before dispatching interactions in the same batch.
    Core can deliver those before the cancel job. A repeated request must
    never replace an existing set of pending resolutions. *)
let prepare_cancellation context jobs =
  match context.cancellation with
  | Running Immediate -> false
  | Running policy ->
      let requested =
        List.exists (function Activation.Cancel_workflow -> true | _ -> false) jobs
      in
      if requested then context.cancellation <- begin_cancellation context policy;
      requested
  | Requested _ | Draining _ -> true

(** Creates a key whose value, when set, is retained only in each execution's
    private context. Key creation is allowed outside workflow code so one
    definition can share the key between its workflow body and registered
    interaction handlers. *)
let create_local () =
  { id = Atomic.fetch_and_add next_local_id 1 }

(** Reads one execution-local value without consulting process-global mutable
    state. The caller must have obtained [key] from [create_local]; the private
    representation preserves the corresponding OCaml type. *)
let get_local context key =
  Option.map Obj.obj (Hashtbl.find_opt context.locals key.id)

(** Stores one value in the current execution context. Replacing a value is
    deterministic because the owner Domain serializes workflow and interaction
    handler callbacks for that execution. A read-only callback cannot store a
    value, because replay would not repeat the write: the public setter
    returns a typed defect first, and reaching this raises
    [Invalid_argument]. *)
let set_local context key value =
  reject_in_read_only_callback context ~what:"local value";
  Hashtbl.replace context.locals key.id (Obj.repr value)

(** Stores the deterministic clock value for the activation being dispatched.
    The field is mutable because one execution context is reused across many
    workflow tasks; replacing it before dispatch prevents a later activation
    from observing the previous task's timestamp. *)
let set_activation_timestamp context timestamp =
  context.activation_timestamp <- timestamp

(** Reads the timestamp most recently installed for this execution context. *)
let activation_timestamp context = context.activation_timestamp

(** Stores the deployment/build identity attached to the current task. [None]
    clears stale metadata for unversioned or synthetic activations. *)
let set_activation_deployment_version context version =
  context.activation_deployment_version <- version

(** Returns the deployment/build identity supplied for the current task. *)
let activation_deployment_version context =
  context.activation_deployment_version

(** Stores Core's replay status for the activation about to run. The value is
    task-local; previously established patch decisions remain execution-local
    and therefore are not cleared here. *)
let set_activation_is_replaying context is_replaying =
  context.activation_is_replaying <- is_replaying

(** Returns Core's replay status for the activation currently running. *)
let activation_is_replaying context = context.activation_is_replaying

(** Replaces the task-local history facts before an activation is applied. *)
let set_activation_history context history =
  context.activation_history <- history

(** Returns the history facts installed for the current activation. *)
let activation_history context = context.activation_history

(** Installs the run identity once initialization has been translated. *)
let set_run_info context info = context.run_info <- info

(** Returns the run identity; the record is immutable and safely shared. *)
let run_info context = context.run_info

(** Returns the worker queue this execution uses as its activity default,
    which is also the queue that delivered its workflow tasks. *)
let task_queue context = context.task_queue

(** Returns the worker namespace captured at construction. *)
let namespace context = context.namespace

(** Copies a protocol identifier before retaining it in execution state or an
    emitted command. Although OCaml strings are normally immutable, callers at
    private/native boundaries can construct aliases with [Bytes.unsafe_to_string].
    A private copy keeps later mutation from corrupting a hash-table key or
    changing a command after the runtime has accepted it. *)
let snapshot_identifier value = Bytes.to_string (Bytes.of_string value)

(** Applies passive patch metadata before workflow fibers run. A notification
    seeds only an ID that workflow code has not consulted yet. Once a local
    call has fixed the decision it is never replaced: a later notification can
    only describe a marker recorded after that point (for example by a later
    task), and flipping an answer the workflow already branched on would make
    a subsequent call in the same run diverge from the original execution.
    This mirrors the memoization in Temporal's official SDKs. The ID is copied
    because this execution retains it beyond the activation adapter. *)
let notify_has_patch context ~patch_id =
  let patch_id = snapshot_identifier patch_id in
  match Hashtbl.find_opt context.patches patch_id with
  | Some ({ mode = Some _; _ } as state) ->
      (* The branch is fixed, but the marker must still be consumed. *)
      state.marker_reported <- true
  | Some state ->
      state.decision <- true;
      state.marker_reported <- true
  | None ->
      Hashtbl.add context.patches patch_id
        { decision = true; mode = None; marker_reported = true }

(** Evaluates one patch operation. The first call for an ID fixes its decision:
    [true] when a Core notification already reported the marker or the current
    activation is not replaying, otherwise [false]. A marker command is emitted
    while that decision is [true], or once Core has reported a history marker
    for the ID after the decision was fixed at [false] (so the marker is
    consumed while the branch stays fixed). Emitting a marker for a [false]
    replay decision without such a report would let Core record a marker
    contradicting the branch actually taken: during replay Core creates a real
    [RecordMarker] command for every [SetPatchMarker] and keeps it queued
    unless later history displaces it.

    Repeated calls with a [true] decision emit repeated same-mode commands;
    Core skips IDs for which it has already created a marker command. A
    conflicting mode is rejected before emission: Core retains the first
    command for an ID, so accepting both would silently make durable
    deprecation depend on call order. *)
let call_patch_api context ~patch_id ~mode =
  if context.sealed then
    invalid_arg "Temporal workflow patch API used after workflow execution ended";
  (* The first call fixes the decision for the run and may emit a marker, so
     a read-only callback must not be the call that does either (#513). *)
  reject_in_read_only_callback context ~what:"patch API";
  let patch_id = snapshot_identifier patch_id in
  let state =
    match Hashtbl.find_opt context.patches patch_id with
    | Some state -> state
    | None ->
        let state =
          {
            decision = not context.activation_is_replaying;
            mode = None;
            marker_reported = false;
          }
        in
        Hashtbl.add context.patches patch_id state;
        state
  in
  (match state.mode with
  | Some existing when existing <> mode ->
      invalid_arg
        "Temporal workflow patch ID cannot be both active and deprecated in one execution"
  | Some _ -> ()
  | None -> state.mode <- Some mode);
  (* A marker is emitted for a [true] decision, and also when Core reported a
     history marker after the decision was fixed at [false]; otherwise Core
     would meet that non-deprecated marker with no matching command and fail
     the task as nondeterministic. The returned decision never changes. *)
  if state.decision || state.marker_reported then
    context.commands_rev <-
      Activation.Set_patch_marker
        { patch_id; deprecated = (mode = Deprecated) }
      :: context.commands_rev;
  state.decision

(** Returns the deterministic branch decision for one active patch ID. *)
let patched context ~patch_id =
  call_patch_api context ~patch_id ~mode:Active

(** Marks one patch ID as deprecated without exposing a branch decision. The
    internal decision is fixed exactly as for [patched], so replay of a history
    without the marker emits no deprecated marker, matching Core's "call
    allowed" outcome and the official SDKs. *)
let deprecate_patch context ~patch_id =
  ignore (call_patch_api context ~patch_id ~mode:Deprecated)

(** Installs Core's reset seed during the ordered activation job pass, before
    any resumed fiber can draw from the stream. Parsing finishes before mutation. *)
let update_random_seed context ~randomness_seed =
  if context.sealed then invalid_arg "cannot update randomness after shutdown";
  context.random_state <- seed_of_decimal randomness_seed

(** Advances the execution-local xorshift generator.  The generator is not
    exposed publicly: its only contract is that a given Temporal seed and call
    order produce the same stream during live execution and replay. *)
let next_random_word context =
  let value = context.random_state in
  let value = Int64.logxor value (Int64.shift_left value 13) in
  let value = Int64.logxor value (Int64.shift_right_logical value 7) in
  let value = Int64.logxor value (Int64.shift_left value 17) in
  let value = if Int64.equal value 0L then 1L else value in
  context.random_state <- value;
  value

(** Rejects a draw after shutdown or inside a read-only callback (an update
    validator or a query handler), where advancing the stream would change
    later draws on the live path only. *)
let check_randomness context =
  if context.sealed then
    Error
      (Temporal_base.Error.defect
         ~message:"workflow randomness used after workflow execution ended")
  else if context.read_only then
    Error
      (Temporal_base.Error.defect
         ~message:
           "workflow randomness is unavailable in a read-only update validator or query handler")
  else Ok ()

(** Returns one unbiased integer below [bound] from the deterministic stream.
    Rejection sampling avoids the modulo bias that would otherwise make the
    same workflow produce a skewed distribution for non-power-of-two bounds. *)
let random_int context ~bound =
  match check_randomness context with
  | Error error -> Error error
  | Ok () when bound <= 0 ->
    Error
      (Temporal_base.Error.defect
         ~message:"workflow random_int bound must be positive")
  | Ok () ->
    let bound64 = Int64.of_int bound in
    let remainder = Int64.rem Int64.max_int bound64 in
    let limit = Int64.sub Int64.max_int remainder in
    let rec draw () =
      let sample = Int64.logand (next_random_word context) Int64.max_int in
      if Int64.compare sample limit >= 0 then draw ()
      else Ok (Int64.to_int (Int64.rem sample bound64))
    in
    draw ()

(** The SplitMix64 output finalizer. The float, bytes and UUID draws pass
    each stream word through it, so every output bit depends on every state
    bit even right after a small seed. It changes only the new draws' view
    of the stream: [random_int] keeps the raw words, so histories recorded
    before #1155 replay unchanged. *)
let mix word =
  let word = Int64.logxor word (Int64.shift_right_logical word 30) in
  let word = Int64.mul word 0xbf58476d1ce4e5b9L in
  let word = Int64.logxor word (Int64.shift_right_logical word 27) in
  let word = Int64.mul word 0x94d049bb133111ebL in
  Int64.logxor word (Int64.shift_right_logical word 31)

(** Returns a float in \[0, 1) built from the top 53 bits of one word, so
    every value is an exact multiple of 2{^-53} and the result never
    reaches 1. *)
let random_float context =
  Result.map
    (fun () ->
      let bits = Int64.shift_right_logical (mix (next_random_word context)) 11 in
      Int64.to_float bits *. 0x1p-53)
    (check_randomness context)

(** Largest [random_bytes] length, matching the protocol string bound so a
    drawn value can always be passed to an activity or child as text. *)
let max_random_bytes = 65_536

(** Fills [length] bytes from consecutive words, little-endian, discarding
    the unused tail of the last word. *)
let random_bytes context ~length =
  match check_randomness context with
  | Error _ as error -> error
  | Ok () when length < 0 || length > max_random_bytes ->
      Error
        (Temporal_base.Error.defect
           ~message:"workflow random_bytes length must be between 0 and 65536")
  | Ok () ->
      let output = Bytes.create length in
      let rec fill offset =
        if offset < length then (
          let word = mix (next_random_word context) in
          for index = 0 to min 8 (length - offset) - 1 do
            Bytes.set output (offset + index)
              (Char.chr
                 (Int64.to_int
                    (Int64.logand (Int64.shift_right_logical word (8 * index)) 0xffL)))
          done;
          fill (offset + 8))
      in
      fill 0;
      Ok (Bytes.unsafe_to_string output)

(** Formats 16 drawn bytes as an RFC 9562 version-4 UUID: the version nibble
    is 4 and the variant bits are 10, the other 122 bits come from the
    deterministic stream. *)
let uuid4 context =
  Result.map
    (fun raw ->
      let byte index = Char.code raw.[index] in
      let byte index =
        match index with
        | 6 -> (byte 6 land 0x0f) lor 0x40
        | 8 -> (byte 8 land 0x3f) lor 0x80
        | _ -> byte index
      in
      let hex = Buffer.create 36 in
      for index = 0 to 15 do
        if index = 4 || index = 6 || index = 8 || index = 10 then Buffer.add_char hex '-';
        Buffer.add_string hex (Printf.sprintf "%02x" (byte index))
      done;
      Buffer.contents hex)
    (random_bytes context ~length:16)

(** Runs [action] as a read-only callback of [context] (#513), the one mode
    shared by update validators and query handlers. For the extent of
    [action]:
    - [context.read_only] is set, so every SDK-managed mutation of the
      context is rejected before it changes state;
    - the read-only marker of {!query_read_binding} names [context], so the
      callback may read its own scopes' status while {!in_owner_turn} fails;
    - {!Future_store.with_read_only} clears the scheduler owner id and marks
      the thread, so no future can suspend and no scheduler work, pending
      future, or observer can be created.
    All three are restored when [action] returns or raises, and nested
    extents restore in LIFO order, so the update implementation that runs
    after a successful validator, and the next workflow fiber, see the
    previous mode. Update validators are evaluated only on live requests and
    are deliberately not replayed; query activations record no commands. *)
let with_read_only context action =
  let previous = context.read_only in
  context.read_only <- true;
  Fun.protect
    ~finally:(fun () -> context.read_only <- previous)
    (fun () ->
      Thread_binding.with_value query_read_binding (Some context) (fun () ->
          Future_store.with_read_only action))

(** Buffers a search-attribute merge without consulting wall-clock or process
    state. The payload list is copied at the public boundary before this
    command is retained by the execution context.

    An empty list buffers nothing (#1033). Temporal Server rejects an upsert
    command whose indexed fields are empty with [BAD_SEARCH_ATTRIBUTES], and
    replay would emit the same command again, so every retry of the workflow
    task would fail. Skipping it is replay-safe because a rejected command is
    never recorded in history, and an empty merge has no observable effect.
    The sealed check still runs first, so use after the execution ended stays
    a programmer error whether or not the list is empty. *)
let upsert_search_attributes context search_attributes =
  if context.sealed then
    invalid_arg
      "Temporal workflow search attributes used after workflow execution ended";
  reject_in_read_only_callback context ~what:"search attributes";
  match search_attributes with
  | [] -> ()
  | _ :: _ ->
      let copied =
        List.map
          (fun (key, { Temporal_base.Payload.metadata; data }) ->
            (snapshot_identifier key,
             { Temporal_base.Payload.metadata = List.map Fun.id metadata;
               data = Bytes.copy data }))
          search_attributes
      in
      context.commands_rev <-
        Activation.Upsert_search_attributes { search_attributes = copied }
        :: context.commands_rev

(** Reports whether [payload] is exactly the canonical [binary/null] value,
    which Temporal Server treats as a removal when it merges a memo or
    search-attribute upsert. The server compares the whole payload, so a
    [binary/null] payload with extra metadata or data is an ordinary value. *)
let is_removal (payload : Temporal_base.Payload.t) =
  Bytes.length payload.data = 0
  && (match payload.metadata with
     | [ ("encoding", "binary/null") ] -> true
     | _ -> false)

(** Applies one memo or search-attribute upsert to [memo] as the server
    does: a removal deletes its key, any other value replaces an existing key
    in place or is appended. *)
let merge_upsert memo upserted =
  List.fold_left
    (fun memo (key, payload) ->
      if is_removal payload then List.filter (fun (name, _) -> not (String.equal name key)) memo
      else if List.mem_assoc key memo then
        List.map (fun ((name, _) as entry) -> if String.equal name key then (key, payload) else entry) memo
      else memo @ [ (key, payload) ])
    memo upserted

(** Buffers one memo merge (#1154) and folds it into [current_memo], seeded
    from the start snapshot on first use. Like a search-attribute upsert, an
    empty list emits nothing, and the sealed check runs first so use after
    the execution ended stays a programmer error. *)
let upsert_memo context upserted =
  if context.sealed then
    invalid_arg "Temporal workflow memo used after workflow execution ended";
  reject_in_read_only_callback context ~what:"memo";
  match upserted with
  | [] -> ()
  | _ :: _ ->
      let copied =
        List.map
          (fun (key, { Temporal_base.Payload.metadata; data }) ->
            (snapshot_identifier key,
             { Temporal_base.Payload.metadata = List.map Fun.id metadata;
               data = Bytes.copy data }))
          upserted
      in
      let current =
        match context.current_memo with
        | Some memo -> memo
        | None -> (
            match context.start_metadata with
            | Some { memo = Some memo; _ } -> memo
            | Some { memo = None; _ } | None -> [])
      in
      context.current_memo <- Some (merge_upsert current copied);
      context.commands_rev <-
        Activation.Modify_workflow_properties { upserted_memo = copied }
        :: context.commands_rev

(** Makes [context] current on the calling thread while [action] runs, then
    restores the previous value even if [action] raises. This prevents later
    code on the same thread from mistakenly appearing to run inside a workflow,
    and code on any other thread from observing this context at all. *)
let with_context context action =
  Thread_binding.with_value current_binding (Some context) action

(** Runs a query with its execution context installed, in the read-only mode
    of {!with_read_only}. Every binding is restored even when the handler
    raises; unlike a scheduler owner turn the mode grants no cancellation or
    future permissions. *)
let with_read_only_query context action =
  with_context context (fun () -> with_read_only context action)

(** Runs infrastructure code with no workflow installed on the calling thread,
    then restores the previous context. This prevents re-entrant callbacks such
    as application log reporters from mutating deterministic workflow state. *)
let without_context action =
  Thread_binding.with_value current_binding None action

(** Counts threads on the calling Domain that hold a context, read-only
    callback, or read-only future marker binding, so tests can prove that
    every extent removed its entry. *)
let bound_thread_count () =
  Thread_binding.bound_count current_binding
  + Thread_binding.bound_count query_read_binding
  + Future_store.bound_read_only_count ()

(** Builds the error returned when code waits for a workflow future from the
    wrong scheduler or after workflow execution has ended. *)
let outside_error () =
  Temporal_base.Error.defect
    ~message:"future awaited outside its workflow scheduler"

(** Creates a future through the normal scheduler path and immediately supplies
    its result, keeping the pending-future count correct. It is permitted in
    a read-only callback, which uses it to return a typed rejection. *)
let resolved context result =
  Scheduler.resolved context.scheduler ~outside_error result

(** Allocates a scheduler-owned notification future without adding a history
    command. The normal scheduler teardown releases it if the workflow ends
    before the owning helper signals it. *)
let create_signal context = Scheduler.promise context.scheduler ~outside_error

(** Evaluates a workflow-local condition and suspends its current fiber only
    when the predicate is false.  Keeping this wrapper beside the other
    scheduler-owned operations prevents public code from reaching into the
    condition store or retaining its callbacks directly. *)
let wait_until context ~predicate =
  Condition_store.wait_until context.conditions ~predicate

(** Rechecks all condition predicates after one activation drain.  The boolean
    tells the execution loop whether it must drain newly queued continuations
    before completing the activation. *)
let notify_conditions context = Condition_store.notify context.conditions

(** Returns an already-failed future when an SDK operation is called without an
    active workflow, without creating fake global workflow state. *)
let detached_error ~message =
  Future_store.resolved ~outside_error
    (Error (Temporal_base.Error.defect ~message))

(** Returns the next command number. Zero is reserved, so the first is one.
    A read-only callback must not consume a number: every later command
    would then carry a different sequence on the live path than on replay. *)
let allocate_sequence context =
  reject_in_read_only_callback context ~what:"command sequence";
  context.next_sequence <- Int64.succ context.next_sequence;
  context.next_sequence

(** Adds a command to the front of the internal list; [take_commands] restores
    creation order before returning it. After [shutdown] or [terminate] has
    sealed the context, only query responses are allowed. Discontinued waiters
    cannot append durable commands after a terminal completion, while Core can
    still query the retained final state without reopening the scheduler.
    Inside a read-only callback any other command raises [Invalid_argument]
    before the buffer changes (#513): the callback's own response is emitted
    by the runtime after the callback returns, and every public operation
    that could reach here from such a callback is rejected earlier, so this
    check is the backstop for the whole command path. *)
let emit context command =
  match command with
  | Activation.Query_result _ ->
      context.commands_rev <- command :: context.commands_rev
  | _ ->
      reject_in_read_only_callback context ~what:"command";
      if not context.sealed then
        context.commands_rev <- command :: context.commands_rev

(** Records a terminal command before aborting the current scheduler. The
    command is therefore retained even though the calling continuation is not
    resumed. The context is sealed before the abort unwinds the fiber, exactly
    as [emit_terminal]/[shutdown] seal the sibling terminal path, so a
    [Fun.protect] cleanup running during that unwind cannot append a command
    after this terminal one. A read-only callback cannot end the run: the
    call raises [Invalid_argument] before the command is buffered or the
    context sealed. *)
let terminate context command =
  reject_in_read_only_callback context ~what:"terminal command";
  emit context command;
  context.sealed <- true;
  Scheduler.abort_workflow ()

(** Records the successor command before aborting the current scheduler. The
    command must be visible even though the terminal effect never resumes its
    caller. A non-empty explicit [memo] (#1153) replaces the successor's memo
    and is copied here. Otherwise, after a memo upsert the successor receives
    the merged memo, and without one the memo is left empty so Core reuses
    the start memo; those payloads are shared with [current_memo], which
    nothing mutates once the run has ended. [options] are already validated
    and owned by the caller. Inside a read-only callback (an update validator
    or query handler) the call raises [Invalid_argument] before anything is
    buffered: the successor command, and the memo and search attributes it
    carries, would reach history on the live path only. *)
let continue_as_new ?memo ?(options = Activation.Continue_as_new_options.none)
    context ~workflow_type ~input =
  reject_in_read_only_callback context ~what:"run (continue-as-new)";
  let memo =
    match memo with
    | Some (_ :: _ as memo) ->
        List.map
          (fun (key, { Temporal_base.Payload.metadata; data }) ->
            (snapshot_identifier key,
             { Temporal_base.Payload.metadata = List.map Fun.id metadata;
               data = Bytes.copy data }))
          memo
    | Some [] | None -> Option.value context.current_memo ~default:[]
  in
  terminate context
    (Activation.Continue_as_new { workflow_type; input; memo; options })

(** Builds an error indicating that Core and the OCaml runtime disagree about
    which operation sequence is pending or that a bridge lifecycle rule was
    violated. *)
let bridge_error message =
  Temporal_base.Error.make ~non_retryable:true ~category:`Bridge ~message ()

(** Snapshot the unresolved operations after the job pass. Both tables
    share one monotonic sequence, so sorting across them reproduces schedule
    order regardless of hash iteration. A prior handle or scope cancellation
    suppresses the command but leaves any wait obligation intact. *)
let propagate_cancellation context drain =
  let activities =
    Hashtbl.fold
      (fun seq state pending ->
        match state.remote_cancellation with
        | None | Some (Activation.Abandon, _) -> pending
        | Some (policy, requested) ->
            let wait =
              if policy = Activation.Wait_cancellation_completed then Some Independent
              else None
            in
            (seq, requested, wait,
             Activation.Request_cancel_activity { seq }) :: pending)
      context.activities []
  in
  let operations =
    Hashtbl.fold
      (fun seq (state : child_workflow_state) pending ->
        (* Every non-abandoned child receives the same command, even if
           another child has already released the group's wait. *)
        let request wait =
          (seq, state.cancellation_requested, wait,
           Activation.Cancel_child_workflow
             { seq; reason = "cancelled by workflow" }) :: pending
        in
        match state.cancellation_type with
        | Activation.Child_abandon -> pending
        | Child_try_cancel -> request None
        | Child_wait_cancellation_requested -> request (Some Independent)
        | Child_wait_cancellation_completed -> request None)
      context.child_workflows activities
    |> List.sort (fun (a, _, _, _) (b, _, _, _) -> Int64.compare a b)
  in
  let waiting = drain.waiting in
  List.iter
    (fun (seq, requested, wait, command) ->
      Option.iter (Hashtbl.add waiting seq) wait;
      if not !requested then (
        requested := true;
        emit context command))
    operations;
  context.cancellation <- Draining drain

(** Called instead of running fibers after each cancellation job pass. *)
let cancellation_outcome context =
  let outcome drain =
    if Hashtbl.length drain.waiting > 0 then None
    else Some (match drain.failure with Some error -> Error error | None -> Ok ())
  in
  match context.cancellation with
  | Requested drain ->
      propagate_cancellation context drain;
      outcome drain
  | Draining drain -> outcome drain
  | Running _ -> None

(** The usual resolution path validates and retires each operation. While
    cancelling, consume the result without decoding user payloads or waking
    workflow fibers. A filter exception must reach the task failure path
    immediately, even if independent waits still prevent parent closure. *)
let settle_operation context ~seq resolve result =
  match context.cancellation with
  | Running _ ->
      resolve result;
      Ok ()
  | Requested drain | Draining drain ->
      let waiting = drain.waiting in
      (match Hashtbl.find_opt waiting seq, result with
      | Some (Child_group filter), Error error ->
          Hashtbl.filter_map_inplace
            (fun _ -> function Child_group _ -> None | Independent -> Some Independent)
            waiting;
          if (Temporal_base.Error.view error).category = `Cancelled then Ok ()
          else (
            match with_read_only_query context (fun () -> filter error) with
            | filtered ->
                drain.failure <- Some filtered;
                Ok ()
            | exception _ ->
                (* Exception text can contain the diagnostics being filtered. *)
                Error (Temporal_base.Error.defect ~message:"child failure filter raised"))
      | _ ->
          Hashtbl.remove waiting seq;
          Ok ())

(** Removes the activity before invoking its resolver. If resolving triggers a
    repeated completion immediately, the repeated sequence is rejected instead
    of completing the same future twice. *)
let resolve_activity context ~seq result =
  match Hashtbl.find_opt context.activities seq with
  | None ->
      Error
        (bridge_error
           (Printf.sprintf "unknown or duplicate activity sequence %Ld" seq))
  | Some state ->
      Hashtbl.remove context.activities seq;
      Hashtbl.remove context.local_activities seq;
      settle_operation context ~seq state.resolve_activity_result result

(** Cancels a language-owned retry delay and settles the original operation.
    Core has already completed the preceding attempt, so there is no running
    attempt to acknowledge cancellation under any of the cancellation policies.
    Removing the timer callback before resolving also prevents another attempt
    from being scheduled by a stale timer. Work queued for a
    [Backoff_timer_queued] or [Backoff_retry_queued] phase finds the activity
    removed from [local_activities] and becomes a no-op, so neither a timer nor
    a retry is emitted after cancellation. *)
let cancel_local_activity_backoff context ~seq state =
  (match state.backoff with
  | Backoff_timer timer_seq ->
      Hashtbl.remove context.timers timer_seq;
      emit context (Activation.Cancel_timer { seq = timer_seq })
  | Backoff_idle | Backoff_timer_queued | Backoff_retry_queued -> ());
  state.backoff <- Backoff_idle;
  resolve_activity context ~seq
    (Error
       (Temporal_base.Error.make ~category:`Cancelled
          ~message:"local activity cancelled during retry backoff" ()))

(** Saves the future resolver before emitting the schedule command. This order
    ensures even an immediate synthetic result can find the pending activity.
    The returned cancellation operation closes over the activity's terminal
    state, so a late retry remains idempotent after the resolver is removed. *)
let schedule_activity context ~name ~input ?activity_id ?task_queue
    ?schedule_to_close_timeout ?schedule_to_start_timeout ?start_to_close_timeout
    ?heartbeat_timeout ?retry_policy ?priority
    ?(cancellation_type = Activation.Try_cancel)
    ?(do_not_eagerly_execute = false) ?(local = false) ~decode () =
  let seq = allocate_sequence context in
  (* The handle retains these flags after Core removes the activity entry,
     so it can recognize valid late cancellation retries. The pending entry
     shares the request flag for workflow-wide cancellation. *)
  let cancellation_requested = ref false in
  let terminal = ref false in
  let future, resolve = Scheduler.promise context.scheduler ~outside_error in
  let resolve_activity_result result =
    terminal := true;
    match result with
    | Error error -> resolve (Error error)
    | Ok payload ->
        (* User/codec decoders must not escape job processing half-applied.
           Contain unexpected exceptions as structured defects. *)
        (match decode payload with
        | result -> resolve result
        | exception exn ->
            resolve
              (Error
                 (Temporal_base.Error.defect
                    ~message:
                      ("activity result decoder raised: "
                      ^ Printexc.to_string exn))))
  in
  let remote_cancellation =
    if local then None else Some (cancellation_type, cancellation_requested)
  in
  Hashtbl.add context.activities seq { resolve_activity_result; remote_cancellation };
  let activity_id =
    match activity_id with
    | Some value -> value
    | None -> "ocaml-activity-" ^ Int64.to_string seq
  in
  let task_queue = Option.value task_queue ~default:context.task_queue in
  (* Temporal requires at least one activity timeout. A deterministic
     start-to-close default keeps the long-standing [Activity.start] call
     usable while labelled timeout arguments remain available for workflows
     that need a different policy. *)
  let start_to_close_timeout =
    match (schedule_to_close_timeout, start_to_close_timeout) with
    | None, None -> Some 60_000L
    | _, value -> value
  in
  (* [input] is already the argument list: the public layer sends a
     [Codec.unit] input as zero arguments so a zero-parameter activity in
     another SDK is not given a surplus [null], and every other input,
     including an option's [None], as one payload (#1012). OCaml activity
     workers decode [[]] back to the canonical unit payload. Core does not
     compare arguments when replaying ScheduleActivityTask or local-activity
     markers, so histories recorded under either rule still replay. *)
  if local then begin
    let local_state =
      {
        activity_id;
        activity_type = name;
        arguments = input;
        schedule_to_close_timeout;
        schedule_to_start_timeout;
        start_to_close_timeout;
        retry_policy;
        local_retry_threshold = None;
        cancellation_type;
        cancellation_requested;
        attempt = 1L;
        original_schedule_time = None;
        backoff = Backoff_idle;
      }
    in
    Hashtbl.add context.local_activities seq local_state;
    emit context
      (Activation.Schedule_local_activity
         {
           seq;
           activity_id;
           activity_type = name;
           attempt = 1L;
           original_schedule_time = None;
           arguments = input;
           schedule_to_close_timeout;
           schedule_to_start_timeout;
           start_to_close_timeout;
           retry_policy;
           local_retry_threshold = None;
           cancellation_type;
         })
  end
  else
    emit context
      (Activation.Schedule_activity
         {
           seq;
           activity_id;
           activity_type = name;
           task_queue;
           arguments = input;
           schedule_to_close_timeout;
           schedule_to_start_timeout;
           start_to_close_timeout;
           heartbeat_timeout;
           retry_policy;
           priority;
           cancellation_type;
           do_not_eagerly_execute;
         });
  let cancel () =
    match current () with
    | Some current when current == context -> (
        match Hashtbl.find_opt context.activities seq with
        | None when not !terminal && not !cancellation_requested ->
            Error
              (bridge_error
                 (Printf.sprintf
                    "unknown or completed activity sequence %Ld" seq))
        | None -> Ok ()
        | Some _ when !cancellation_requested -> Ok ()
        | Some _ when context.read_only ->
            (* A read-only callback must not request cancellation: the
               command and the handle's cancelled state would exist on the
               live path only (#513). *)
            check_writable context ~what:"activity cancellation"
        | Some _ -> (
            cancellation_requested := true;
            match Hashtbl.find_opt context.local_activities seq with
            | Some ({ backoff = Backoff_timer_queued | Backoff_timer _
                              | Backoff_retry_queued; _ } as state) ->
                (* A local activity in a language-owned retry backoff has no
                   attempt in Core: after reporting [DoBackoff], Core's
                   local-activity machine has left [RequestSent], and in the
                   same workflow task it rejects a cancel as an invalid
                   transition, which fails the task as nondeterministic
                   (#1208). The language layer owns the operation now, so it
                   cancels the backoff timer and settles the future itself.
                   The cancel command records no history event, so omitting
                   it keeps every recorded history replayable. *)
                cancel_local_activity_backoff context ~seq state
            | Some { backoff = Backoff_idle; _ } | None ->
                (* Core's request-cancel command identifies the activity by
                   sequence only, so the handle exposes no ignored reason
                   argument. *)
                emit context
                  (if local then
                     Activation.Request_cancel_local_activity { seq }
                   else Activation.Request_cancel_activity { seq });
                Ok ()))
    | _ ->
        Error
          (Temporal_base.Error.defect
             ~message:"activity cancellation used outside its workflow")
  in
  (future, cancel)

(** Schedules a local activity through Core's local activity manager. The
    callback still runs through the worker's typed activity registry. Core
    records results as history markers and delegates long retry delays to
    language-owned workflow timers.
    Local activities intentionally ignore remote-only task queue, heartbeat,
    priority, and eager-execution controls. *)
let schedule_local_activity context ~name ~input ?activity_id
    ?schedule_to_close_timeout ?schedule_to_start_timeout ?start_to_close_timeout
    ?retry_policy ?(cancellation_type = Activation.Wait_cancellation_completed)
    ~decode () =
  schedule_activity context ~name ~input ?activity_id
    ?schedule_to_close_timeout ?schedule_to_start_timeout ?start_to_close_timeout
    ?retry_policy ~cancellation_type ~local:true ~decode ()

(** Saves a child resolver before emitting its command. The explicit [id] is
    application-owned durable identity; an optional retry policy is copied
    into the command for Core's durable retry state machine; the private [seq]
    only correlates Core completion jobs with this in-memory execution. Both
    returned futures are allocated before the command so the start stage and
    the result share the sequence's lifetime. Timeouts are exact milliseconds
    already validated by the public layer; they, the ID reuse policy, and the
    memo and search-attribute maps (#1135, keys likewise validated, payloads
    already copied) are placed in the command unchanged. *)
let start_child_workflow context ~id ~name ~input
    ?retry_policy ?task_queue ?parent_close_policy ?execution_timeout
    ?run_timeout ?task_timeout ?id_reuse_policy ?memo ?search_attributes
    ?(cancellation_type = Activation.Child_try_cancel) ~decode () =
  let seq = allocate_sequence context in
  (* The handle closure owns this cell so a repeated cancel remains idempotent
    even after Core has removed the child state while delivering its terminal
    result. The pending table entry shares the same cell so
    [resolve_child_workflow] can recognise Core's cancelled-before-started
    resolution. *)
  let cancellation_requested = ref false in
  (* Core removes the table entry before the resolver runs. Retain this
     terminal marker in the handle closure so a valid cancellation arriving
     after natural completion or a start failure is the documented no-op,
     while a cancellation after an unrelated shutdown still reports a bridge
     defect. *)
  let terminal = ref false in
  let future, resolve = Scheduler.promise context.scheduler ~outside_error in
  let started, resolve_started =
    Scheduler.promise context.scheduler ~outside_error
  in
  Hashtbl.add context.child_workflows seq
    {
      resolve_started;
      resolve =
        (fun result ->
          terminal := true;
          match result with
          | Error error -> resolve (Error error)
          | Ok payload -> (
              match decode payload with
              | result -> resolve result
              | exception exn ->
                  resolve
                    (Error
                       (Temporal_base.Error.defect
                          ~message:
                            ("child workflow result decoder raised: "
                            ^ Printexc.to_string exn)))));
      start_run_id = None;
      cancellation_type;
      cancellation_requested;
    };
  emit context
    (Activation.Start_child_workflow
       { seq; id; name; input; retry_policy; cancellation_type; task_queue;
         parent_close_policy; execution_timeout; run_timeout; task_timeout;
         id_reuse_policy; memo; search_attributes });
  let cancel ~reason =
    match current () with
    | Some current when current == context -> (
        match
          Temporal_base.Codec.validate_cancellation_reason ~subject:"child"
            reason
        with
        | Error _ as invalid -> invalid
        | Ok () -> (
          match Hashtbl.find_opt context.child_workflows seq with
          | None when not !terminal && not !cancellation_requested ->
              Error
                (bridge_error
                   (Printf.sprintf
                      "unknown or completed child workflow sequence %Ld" seq))
          | None -> Ok ()
          | Some _ when !cancellation_requested -> Ok ()
          | Some _ when context.read_only ->
              check_writable context ~what:"child workflow cancellation"
          | Some _ ->
              emit context (Activation.Cancel_child_workflow { seq; reason });
              cancellation_requested := true;
              Ok ()))
    | _ ->
        Error
          (Temporal_base.Error.defect
             ~message:"child workflow cancellation used outside its workflow")
  in
  (future, started, cancel)

(** Starts a timer whose future completes with [()] because a timer firing has
    no result payload, and returns the operation that cancels it.

    The pending [timers] entry is the single source of truth for whether the
    timer can still be cancelled. [fire_timer] removes it before resolving, so
    a cancellation after the firing job (in the same or a later activation)
    finds no entry and is an idempotent [Ok ()] without a command. Otherwise
    cancellation removes the entry, emits [Cancel_timer] exactly once, and
    settles the future with a typed [`Cancelled] error. Core's timer machine
    delivers no completion job for a cancelled timer, and a cancellation
    buffered in the same activation as the start is folded by Core into
    neither command reaching history. After a terminal command sealed the
    context, cancellation is a no-op, matching activity cancellation whose
    late command [emit] drops. Cancellation from any other execution or
    Domain returns a typed defect and emits nothing. *)
let start_timer context milliseconds =
  let seq = allocate_sequence context in
  let future, resolve = Scheduler.promise context.scheduler ~outside_error in
  Hashtbl.add context.timers seq (fun () -> resolve (Ok ()));
  emit context (Activation.Start_timer { seq; milliseconds });
  let cancel () =
    match current () with
    | Some current when current == context -> (
        match Hashtbl.find_opt context.timers seq with
        (* A sealed context already holds its terminal command, and [emit]
           would drop the cancellation; leaving the future untouched keeps
           cleanup after continue-as-new or teardown from waking fibers. *)
        | _ when context.sealed -> Ok ()
        | None -> Ok ()
        | Some _ when context.read_only ->
            check_writable context ~what:"timer cancellation"
        | Some _ ->
            Hashtbl.remove context.timers seq;
            emit context (Activation.Cancel_timer { seq });
            resolve
              (Error
                 (Temporal_base.Error.make ~category:`Cancelled
                    ~message:"workflow timer cancelled" ()));
            Ok ())
    | _ ->
        Error
          (Temporal_base.Error.defect
             ~message:"timer cancellation used outside its workflow")
  in
  (future, cancel)

(** Schedules one external workflow signal and retains a resolver until Core
    acknowledges delivery. *)
let signal_external_workflow context ~workflow_id ~run_id ~signal_name ~input
    ?(child_workflow_only = false) ?(headers = []) () =
  let seq = allocate_sequence context in
  let future, resolve = Scheduler.promise context.scheduler ~outside_error in
  Hashtbl.add context.external_workflows seq
    { operation = `Signal; resolve };
  emit context
    (Activation.Signal_external_workflow
       { seq; workflow_id; run_id; signal_name; input; child_workflow_only; headers });
  future

(** Schedules one external workflow cancellation request and waits for Core's
    matching resolution job. *)
let cancel_external_workflow context ~workflow_id ~run_id ~reason () =
  let seq = allocate_sequence context in
  let future, resolve = Scheduler.promise context.scheduler ~outside_error in
  Hashtbl.add context.external_workflows seq
    { operation = `Cancel; resolve };
  emit context
    (Activation.Request_cancel_external_workflow
       { seq; workflow_id; run_id; reason });
  future

(** Returns the local activity state only while it is still in the expected
    retry [phase]. Queued backoff work uses this to become a no-op after a
    cancellation, terminal resolution, or shutdown removed or reset the
    activity before the work reached the front of the scheduler queue. *)
let local_activity_in_phase context ~seq phase =
  match Hashtbl.find_opt context.local_activities seq with
  | Some state when state.backoff = phase -> Some state
  | Some _ | None -> None

(** Accepts the retry delay Core requested for a local activity and queues the
    language-owned timer behind work already runnable in this activation.

    Validation and the phase change happen during the job pass so malformed or
    duplicate Core jobs fail the activation immediately. The timer sequence is
    allocated and [Start_timer] emitted only when the queued work runs: emitting
    it inline would place it before commands from fibers woken by earlier jobs
    in the same activation, and Core may merge jobs that were delivered in
    separate activations live into one activation on replay (#809). Queuing at
    the job's position is also how the TypeScript and Python SDKs behave,
    where the backoff is handled by the coroutine awaiting the activity.

    When the timer fires, its callback likewise queues the work that updates
    the attempt metadata and re-emits the same local activity sequence with
    Core's supplied provenance. The original activity sequence stays pending
    throughout; only a terminal resolution or cancellation completes it. *)
let resolve_local_activity_backoff context ~seq ~attempt ~backoff_milliseconds
    ~original_schedule_time =
  match Hashtbl.find_opt context.local_activities seq with
  | None ->
      Error
        (bridge_error
           (Printf.sprintf
              "local activity backoff references unknown sequence %Ld" seq))
  | Some
      { backoff = Backoff_timer_queued | Backoff_timer _ | Backoff_retry_queued;
        _ } ->
      Error
        (bridge_error
           (Printf.sprintf "duplicate local activity backoff sequence %Ld" seq))
  | Some _ when attempt <= 0L ->
      Error
        (bridge_error
           (Printf.sprintf
              "local activity backoff attempt %Ld must be positive" attempt))
  | Some _ when backoff_milliseconds < 0L ->
      Error
        (bridge_error
           (Printf.sprintf
              "local activity backoff duration %Ld must be non-negative"
              backoff_milliseconds))
  | Some state when Int64.compare attempt state.attempt <= 0 ->
      Error
        (bridge_error
           (Printf.sprintf
              "local activity backoff attempt %Ld does not advance sequence %Ld"
              attempt seq))
  | Some state when !(state.cancellation_requested) ->
      cancel_local_activity_backoff context ~seq state
  | Some state ->
      (* Re-emits the next attempt once the timer has fired and every fiber
         queued before the firing job has run. *)
      let retry () =
        match local_activity_in_phase context ~seq Backoff_retry_queued with
        | None -> ()
        | Some state ->
            state.backoff <- Backoff_idle;
            state.attempt <- attempt;
            state.original_schedule_time <- original_schedule_time;
            emit context
              (Activation.Schedule_local_activity
                 {
                   seq;
                   activity_id = state.activity_id;
                   activity_type = state.activity_type;
                   attempt = state.attempt;
                   original_schedule_time = state.original_schedule_time;
                   arguments = state.arguments;
                   schedule_to_close_timeout = state.schedule_to_close_timeout;
                   schedule_to_start_timeout = state.schedule_to_start_timeout;
                   start_to_close_timeout = state.start_to_close_timeout;
                   retry_policy = state.retry_policy;
                   local_retry_threshold = state.local_retry_threshold;
                   cancellation_type = state.cancellation_type;
                 })
      in
      (* Runs from [fire_timer] during the job pass, so it only records the
         phase and queues [retry]. *)
      let on_timer_fired () =
        match Hashtbl.find_opt context.local_activities seq with
        | Some ({ backoff = Backoff_timer _; _ } as state) ->
            state.backoff <- Backoff_retry_queued;
            Scheduler.spawn context.scheduler retry
        | Some _ | None -> ()
      in
      (* Allocates the timer sequence in scheduler order, after fibers woken
         by earlier jobs of this activation have emitted their commands. *)
      let start_timer () =
        match local_activity_in_phase context ~seq Backoff_timer_queued with
        | None -> ()
        | Some state ->
            let timer_seq = allocate_sequence context in
            state.backoff <- Backoff_timer timer_seq;
            Hashtbl.add context.timers timer_seq on_timer_fired;
            emit context
              (Activation.Start_timer
                 { seq = timer_seq; milliseconds = backoff_milliseconds })
      in
      state.backoff <- Backoff_timer_queued;
      Scheduler.spawn context.scheduler start_timer;
      Ok ()

(** Records the start acknowledgment, settling the start-stage future with the
    run ID, or removes the child resolver on a start failure, settling both
    futures with the failure. Once a run ID is recorded, every later start result is rejected so
    a conflicting acknowledgment cannot complete or discard the child future. *)
let resolve_child_workflow_start context ~seq result =
  match Hashtbl.find_opt context.child_workflows seq with
  | None ->
      Error
        (bridge_error
           (Printf.sprintf
              "unknown or duplicate child workflow start sequence %Ld" seq))
  | Some state -> (
      match (state.start_run_id, result) with
      | Some _, _ ->
          Error
            (bridge_error
               (Printf.sprintf
                  "duplicate child workflow start sequence %Ld" seq))
      | None, Ok run_id ->
          if String.equal run_id "" then
            Error (bridge_error "child workflow start returned an empty run ID")
          else (
            state.start_run_id <- Some run_id;
            state.resolve_started (Ok run_id);
            Ok ())
      | _, Error error ->
          Hashtbl.remove context.child_workflows seq;
          state.resolve_started (Error error);
          settle_operation context ~seq state.resolve (Error error))

(** Completes the child future with Core's terminal result. A child normally
    needs a recorded start acknowledgment first. The one exception is a
    cancellation the workflow itself requested: when a [Try_cancel] or
    [Abandon] child is cancelled after [StartChildWorkflowExecutionInitiated]
    but before [ChildWorkflowExecutionStarted], pinned Temporal Core resolves
    it directly as cancelled without ever sending a start resolution. That
    sequence is accepted only for a [`Cancelled] error after this handle
    emitted [Cancel_child_workflow]; any other pre-start terminal result is
    still a bridge defect. The decision depends only on activation contents
    and earlier workflow commands, so it is identical under replay. *)
let resolve_child_workflow context ~seq result =
  match Hashtbl.find_opt context.child_workflows seq with
  | None ->
      Error
        (bridge_error
           (Printf.sprintf "unknown or duplicate child workflow sequence %Ld" seq))
  | Some state -> (
      let cancelled_before_start =
        !(state.cancellation_requested)
        &&
        match result with
        | Error error -> (Temporal_base.Error.view error).category = `Cancelled
        | Ok _ -> false
      in
      match state.start_run_id with
      | None when cancelled_before_start ->
          Hashtbl.remove context.child_workflows seq;
          (* The child never started, so its start stage settles with the
             same cancellation error as the result. *)
          (match result with
          | Error error -> state.resolve_started (Error error)
          | Ok _ -> ());
          settle_operation context ~seq state.resolve result
      | None ->
          Error
            (bridge_error
               (Printf.sprintf
                  "child workflow sequence %Ld resolved before start acknowledgment"
                  seq))
      | Some _ ->
          Hashtbl.remove context.child_workflows seq;
          settle_operation context ~seq state.resolve result)

(** Completes one external workflow operation and rejects duplicate or unknown
    sequence numbers as bridge defects instead of dropping a Core event. *)
let resolve_external_workflow context ~operation ~seq result =
  match Hashtbl.find_opt context.external_workflows seq with
  | None ->
      Error
        (bridge_error
           (Printf.sprintf
              "unknown or duplicate external workflow sequence %Ld" seq))
  | Some state ->
      if state.operation <> operation then
        Error
          (bridge_error
             (Printf.sprintf
                "external workflow sequence %Ld resolved with the wrong operation"
                seq))
      else (
        Hashtbl.remove context.external_workflows seq;
        state.resolve result;
        Ok ())

(** Removes a timer before completing its future, matching activity handling. *)
let fire_timer context ~seq =
  match Hashtbl.find_opt context.timers seq with
  | None ->
      Error
        (bridge_error (Printf.sprintf "unknown or duplicate timer sequence %Ld" seq))
  | Some fire ->
      Hashtbl.remove context.timers seq;
      fire ();
      Ok ()


(** Reports whether the command buffer already contains a workflow-terminal
    command. Used by the activation loop to avoid appending a second terminal
    when the scheduler reports a sibling fiber exception after continue-as-new
    or terminate has already buffered a terminal command. *)
let has_buffered_terminal context =
  List.exists
    (function
      | Activation.Complete_workflow _
      | Fail_workflow _
      | Cancel_workflow_execution
      | Continue_as_new _ -> true
      | _ -> false)
    context.commands_rev

(** Returns commands created so far and clears the buffer. Commands created
    later are returned by the next call. *)
let take_commands context =
  let commands = List.rev context.commands_rev in
  context.commands_rev <- [];
  commands

(** Closes pending futures before clearing activity and timer callbacks. This
    releases paused workflow fibers and the OCaml values they reference. The
    context is sealed first so discontinued waiters cannot emit new commands
    while their Fun.protect cleanups run. *)
let shutdown context =
  context.sealed <- true;
  Condition_store.shutdown context.conditions;
  Scheduler.shutdown context.scheduler;
  (match context.cancellation with
  | Draining drain | Requested drain ->
      Hashtbl.clear drain.waiting;
      drain.failure <- None
  | Running _ -> ());
  Hashtbl.clear context.activities;
  Hashtbl.clear context.local_activities;
  Hashtbl.clear context.child_workflows;
  Hashtbl.clear context.external_workflows;
  Hashtbl.clear context.timers;
  Hashtbl.clear context.patches
