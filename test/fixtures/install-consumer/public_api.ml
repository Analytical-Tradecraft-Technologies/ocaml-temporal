(* This module is a compile-time compatibility witness for the installed
   package.  The annotations deliberately spell out the supported types at
   the consumer boundary instead of inferring them from [Temporal] itself.
   A removed value, changed label, changed result type, or accidentally hidden
   module therefore fails the installed-consumer build before a release can be
   published.  The witness has no side effects and is not a runtime test. *)

module T = Temporal

(* The root module is the public allow-list.  These aliases make every intended
   module name part of the consumer compilation while private implementation
   modules remain absent from the fixture's include path. *)
module Activity = T.Activity
module Child_workflow = T.Child_workflow
module Client = T.Client
module Codec = T.Codec
module Condition = T.Condition
module Duration = T.Duration
module Error = T.Error
module Future = T.Future
module Interaction = T.Interaction
module Payload = T.Payload
module Query = T.Query
module Replay = T.Replay
module Result_syntax = T.Result_syntax
module Runtime = T.Runtime
module Runtime_info = T.Runtime_info
module Scope = T.Scope
module Search_attribute = T.Search_attribute
module Signal = T.Signal
module Testing = T.Testing
module Time = T.Time
module Update = T.Update
module Worker = T.Worker
module Workflow = T.Workflow
module Workflow_context = T.Workflow_context

(* Core value definitions and their accessors are the stable authoring
   boundary.  Keep the type variables explicit: an annotation that silently
   becomes monomorphic would make this witness weaker than a real consumer. *)
let _activity_define :
    'input 'output.
    name:string ->
    input:'input T.Codec.t ->
    output:'output T.Codec.t ->
    ('input -> ('output, T.Error.t) result) ->
    ('input, 'output) T.Activity.t =
  T.Activity.define

let _activity_define_with_context :
    'input 'output.
    name:string ->
    input:'input T.Codec.t ->
    output:'output T.Codec.t ->
    (T.Activity.context ->
     'input ->
     ('output, T.Error.t) result) ->
    ('input, 'output) T.Activity.t =
  T.Activity.define_with_context

let _activity_remote :
    'input 'output.
    name:string ->
    input:'input T.Codec.t ->
    output:'output T.Codec.t ->
    ('input, 'output) T.Activity.t =
  T.Activity.remote

let _activity_define_async :
    'input 'output.
    name:string ->
    input:'input T.Codec.t ->
    output:'output T.Codec.t ->
    ('input, 'output) T.Activity.async_implementation ->
    ('input, 'output) T.Activity.t =
  T.Activity.define_async

let _activity_name : 'input 'output. ('input, 'output) T.Activity.t -> string = T.Activity.name

let _activity_input :
    'input 'output.
    ('input, 'output) T.Activity.t -> 'input T.Codec.t =
  T.Activity.input

let _activity_output :
    'input 'output.
    ('input, 'output) T.Activity.t -> 'output T.Codec.t =
  T.Activity.output

let _activity_implementation :
    'input 'output.
    ('input, 'output) T.Activity.t ->
    ('input, 'output) T.Activity.implementation option =
  T.Activity.implementation

let _activity_implementation_with_context :
    'input 'output.
    ('input, 'output) T.Activity.t ->
    ('input, 'output) T.Activity.contextual_implementation option =
  T.Activity.implementation_with_context

let _activity_implementation_async :
    'input 'output.
    ('input, 'output) T.Activity.t ->
    ('input, 'output) T.Activity.async_implementation option =
  T.Activity.implementation_async

let _activity_async_handle_complete :
    'output.
    'output T.Activity.async_handle -> 'output -> (unit, T.Error.t) result =
  T.Activity.Async_handle.complete

let _activity_async_handle_fail :
    'output.
    'output T.Activity.async_handle -> T.Error.t -> (unit, T.Error.t) result =
  T.Activity.Async_handle.fail

let _activity_async_handle_cancel :
    'output.
    'output T.Activity.async_handle -> T.Payload.t list -> (unit, T.Error.t) result =
  T.Activity.Async_handle.cancel

let _activity_async_handle_heartbeat :
    'output.
    'output T.Activity.async_handle -> T.Payload.t list -> (unit, T.Error.t) result =
  T.Activity.Async_handle.heartbeat

let _activity_async_handle_is_worker_shutting_down :
    'output.
    'output T.Activity.async_handle -> bool =
  T.Activity.Async_handle.is_worker_shutting_down

let _activity_async_context_is_worker_shutting_down :
    'output.
    'output T.Activity.async_context -> bool =
  T.Activity.Async_context.is_worker_shutting_down

let _activity_async_context_handle :
    'output.
    'output T.Activity.async_context -> 'output T.Activity.async_handle =
  T.Activity.Async_context.handle

let _activity_context_heartbeat_payloads :
    T.Activity.context -> T.Payload.t list -> (unit, T.Error.t) result =
  T.Activity.Context.heartbeat_payloads

let _activity_context_heartbeat :
    'a.
    T.Activity.context -> 'a T.Codec.t -> 'a -> (unit, T.Error.t) result =
  T.Activity.Context.heartbeat

let _activity_context_details : T.Activity.context -> T.Payload.t list =
  T.Activity.Context.details

let _activity_context_details_as :
    'a.
    T.Activity.context -> 'a T.Codec.t -> ('a option, T.Error.t) result =
  T.Activity.Context.details_as

let _activity_context_heartbeat_timeout :
    T.Activity.context -> T.Duration.t option =
  T.Activity.Context.heartbeat_timeout

let _activity_context_info :
    T.Activity.context -> (T.Activity.Info.t, T.Error.t) result =
  T.Activity.Context.info

let _activity_context_cancellation :
    T.Activity.context -> T.Activity.Cancellation.t option =
  T.Activity.Context.cancellation

let _activity_context_is_worker_shutting_down : T.Activity.context -> bool =
  T.Activity.Context.is_worker_shutting_down

let _activity_cancellation_reason :
    T.Activity.Cancellation.t -> T.Activity.Cancellation.reason =
  T.Activity.Cancellation.reason

let _activity_cancellation_reasons :
    T.Activity.Cancellation.t -> T.Activity.Cancellation.reason list =
  T.Activity.Cancellation.reasons

let _activity_cancellation_to_error : T.Activity.Cancellation.t -> T.Error.t =
  T.Activity.Cancellation.to_error

(* The reason variant is closed and exhaustively matchable. *)
let _activity_cancellation_reason_label :
    T.Activity.Cancellation.reason -> string = function
  | T.Activity.Cancellation.Requested -> "requested"
  | Timed_out -> "timed_out"
  | Not_found -> "not_found"
  | Worker_shutdown -> "worker_shutdown"
  | Paused -> "paused"
  | Reset -> "reset"

let _activity_info_namespace : T.Activity.Info.t -> string =
  T.Activity.Info.namespace

let _activity_info_workflow :
    T.Activity.Info.t -> T.Activity.Info.workflow =
  T.Activity.Info.workflow

let _activity_info_activity_id : T.Activity.Info.t -> string =
  T.Activity.Info.activity_id

let _activity_info_activity_type : T.Activity.Info.t -> string =
  T.Activity.Info.activity_type

let _activity_info_attempt : T.Activity.Info.t -> int = T.Activity.Info.attempt
let _activity_info_is_local : T.Activity.Info.t -> bool = T.Activity.Info.is_local

let _activity_info_scheduled_time : T.Activity.Info.t -> T.Time.t option =
  T.Activity.Info.scheduled_time

let _activity_info_current_attempt_scheduled_time :
    T.Activity.Info.t -> T.Time.t option =
  T.Activity.Info.current_attempt_scheduled_time

let _activity_info_started_time : T.Activity.Info.t -> T.Time.t option =
  T.Activity.Info.started_time

let _activity_info_schedule_to_close_timeout :
    T.Activity.Info.t -> T.Duration.t option =
  T.Activity.Info.schedule_to_close_timeout

let _activity_info_start_to_close_timeout :
    T.Activity.Info.t -> T.Duration.t option =
  T.Activity.Info.start_to_close_timeout

let _activity_info_heartbeat_timeout : T.Activity.Info.t -> T.Duration.t option =
  T.Activity.Info.heartbeat_timeout

let _activity_async_context_info :
    unit T.Activity.async_context -> (T.Activity.Info.t, T.Error.t) result =
  T.Activity.Async_context.info

(* Record fields of the public workflow identity are part of the contract. *)
let _activity_info_workflow_fields
    ({ workflow_id; run_id; workflow_type } : T.Activity.Info.workflow) =
  ignore (workflow_id : string);
  ignore (run_id : string);
  ignore (workflow_type : string)

let _activity_execute :
    'input 'output.
    ?scope:T.Scope.t ->
    ?activity_id:string ->
    ?task_queue:string ->
    ?schedule_to_close_timeout:T.Duration.t ->
    ?schedule_to_start_timeout:T.Duration.t ->
    ?start_to_close_timeout:T.Duration.t ->
    ?heartbeat_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    ?priority:T.Activity.Priority.t ->
    ?cancellation_type:T.Activity.cancellation_type ->
    ?do_not_eagerly_execute:bool ->
    ('input, 'output) T.Activity.t ->
    'input ->
    ('output, T.Error.t) result =
  T.Activity.execute

let _activity_future :
    'output.
    'output T.Activity.handle -> ('output, T.Error.t) T.Future.t =
  T.Activity.future

let _activity_cancel :
    'output.
    'output T.Activity.handle -> (unit, T.Error.t) result =
  T.Activity.cancel

let _activity_retry_policy_make :
    ?initial_interval:T.Duration.t ->
    ?backoff_coefficient:float ->
    ?maximum_interval:T.Duration.t ->
    ?maximum_attempts:int ->
    ?non_retryable_error_types:string list ->
    unit -> (T.Retry_policy.t, T.Error.t) result =
  T.Retry_policy.make

(* Every field is optional so a caller can override one and keep Temporal's
   server defaults for the rest (#1145). *)
let _activity_retry_policy_partial : (T.Retry_policy.t, T.Error.t) result =
  T.Retry_policy.make ~maximum_attempts:3 ()

let _activity_retry_policy_initial_interval :
    T.Retry_policy.t -> T.Duration.t option =
  T.Retry_policy.initial_interval

let _activity_retry_policy_backoff :
    T.Retry_policy.t -> float option =
  T.Retry_policy.backoff_coefficient

let _activity_retry_policy_maximum_interval :
    T.Retry_policy.t -> T.Duration.t option =
  T.Retry_policy.maximum_interval

let _activity_retry_policy_maximum_attempts :
    T.Retry_policy.t -> int =
  T.Retry_policy.maximum_attempts

let _activity_retry_policy_non_retryable :
    T.Retry_policy.t -> string list =
  T.Retry_policy.non_retryable_error_types

let _activity_start_handle :
    'input 'output.
    ?scope:T.Scope.t ->
    ?activity_id:string ->
    ?task_queue:string ->
    ?schedule_to_close_timeout:T.Duration.t ->
    ?schedule_to_start_timeout:T.Duration.t ->
    ?start_to_close_timeout:T.Duration.t ->
    ?heartbeat_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    ?priority:T.Activity.Priority.t ->
    ?cancellation_type:T.Activity.cancellation_type ->
    ?do_not_eagerly_execute:bool ->
    ('input, 'output) T.Activity.t ->
    'input -> 'output T.Activity.handle =
  T.Activity.start_handle

let _activity_start :
    'input 'output.
    ?scope:T.Scope.t ->
    ?activity_id:string ->
    ?task_queue:string ->
    ?schedule_to_close_timeout:T.Duration.t ->
    ?schedule_to_start_timeout:T.Duration.t ->
    ?start_to_close_timeout:T.Duration.t ->
    ?heartbeat_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    ?priority:T.Activity.Priority.t ->
    ?cancellation_type:T.Activity.cancellation_type ->
    ?do_not_eagerly_execute:bool ->
    ('input, 'output) T.Activity.t ->
    'input -> ('output, T.Error.t) T.Future.t =
  T.Activity.start

let _child_start :
    'input 'output.
    ?scope:T.Scope.t ->
    ?cancellation_type:T.Child_workflow.cancellation_type ->
    ?retry_policy:T.Retry_policy.t ->
    ?task_queue:string ->
    ?parent_close_policy:T.Child_workflow.Parent_close_policy.t ->
    ?execution_timeout:T.Duration.t ->
    ?run_timeout:T.Duration.t ->
    ?task_timeout:T.Duration.t ->
    ?id_reuse_policy:T.Child_workflow.id_reuse_policy ->
    ?memo:(string * T.Payload.t) list ->
    ?search_attributes:(string * T.Payload.t) list ->
    id:string ->
    ('input, 'output) T.Workflow.t ->
    'input ->
    ('output, T.Error.t) T.Future.t =
  T.Child_workflow.start

let _child_start_handle :
    'input 'output.
    ?scope:T.Scope.t ->
    ?cancellation_type:T.Child_workflow.cancellation_type ->
    ?retry_policy:T.Retry_policy.t ->
    ?task_queue:string ->
    ?parent_close_policy:T.Child_workflow.Parent_close_policy.t ->
    ?execution_timeout:T.Duration.t ->
    ?run_timeout:T.Duration.t ->
    ?task_timeout:T.Duration.t ->
    ?id_reuse_policy:T.Child_workflow.id_reuse_policy ->
    ?memo:(string * T.Payload.t) list ->
    ?search_attributes:(string * T.Payload.t) list ->
    id:string ->
    ('input, 'output) T.Workflow.t ->
    'input -> 'output T.Child_workflow.handle =
  T.Child_workflow.start_handle

let _child_future :
    'output.
    'output T.Child_workflow.handle -> ('output, T.Error.t) T.Future.t =
  T.Child_workflow.future

let _child_started :
    'output.
    'output T.Child_workflow.handle -> (string, T.Error.t) T.Future.t =
  T.Child_workflow.started

let _child_cancel :
    'output.
    ?reason:string ->
    'output T.Child_workflow.handle -> (unit, T.Error.t) result =
  T.Child_workflow.cancel

let _child_execute :
    'input 'output.
    ?scope:T.Scope.t ->
    ?cancellation_type:T.Child_workflow.cancellation_type ->
    ?retry_policy:T.Retry_policy.t ->
    ?task_queue:string ->
    ?parent_close_policy:T.Child_workflow.Parent_close_policy.t ->
    ?execution_timeout:T.Duration.t ->
    ?run_timeout:T.Duration.t ->
    ?task_timeout:T.Duration.t ->
    ?id_reuse_policy:T.Child_workflow.id_reuse_policy ->
    ?memo:(string * T.Payload.t) list ->
    ?search_attributes:(string * T.Payload.t) list ->
    id:string ->
    ('input, 'output) T.Workflow.t ->
    'input ->
    ('output, T.Error.t) result =
  T.Child_workflow.execute

(* Codec construction and the built-in codecs define the payload boundary
   shared by workflows, activities, and the client. *)
let _codec_make :
    'a.
    encoding:string ->
    encode:('a -> (bytes, T.Error.t) result) ->
    decode:(bytes -> ('a, T.Error.t) result) ->
    'a T.Codec.t =
  T.Codec.make

let _codec_encode :
    'a.
    'a T.Codec.t -> 'a -> (T.Codec.payload, T.Error.t) result =
  T.Codec.encode

let _codec_decode :
    'a.
    'a T.Codec.t -> T.Codec.payload -> ('a, T.Error.t) result =
  T.Codec.decode

let _codec_option : 'a. 'a T.Codec.t -> 'a option T.Codec.t = T.Codec.option
let _codec_string : string T.Codec.t = T.Codec.string
let _codec_bytes : bytes T.Codec.t = T.Codec.bytes
let _codec_unit : unit T.Codec.t = T.Codec.unit
let _codec_is_unit : 'a. 'a T.Codec.t -> bool = T.Codec.is_unit
let _codec_int : int T.Codec.t = T.Codec.int
let _codec_int64 : int64 T.Codec.t = T.Codec.int64
let _codec_bool : bool T.Codec.t = T.Codec.bool
let _codec_float : float T.Codec.t = T.Codec.float
let _codec_json : Yojson.Safe.t T.Codec.t = T.Codec.json

let _codec_json_conv :
    'a.
    to_json:('a -> Yojson.Safe.t) ->
    of_json:(Yojson.Safe.t -> ('a, T.Error.t) result) ->
    'a T.Codec.t =
  T.Codec.json_conv

let _duration_of_ms : int64 -> T.Duration.t = T.Duration.of_ms
let _duration_of_seconds : int64 -> T.Duration.t = T.Duration.of_seconds
let _duration_of_minutes : int64 -> T.Duration.t = T.Duration.of_minutes
let _duration_of_hours : int64 -> T.Duration.t = T.Duration.of_hours
let _duration_to_ms : T.Duration.t -> int64 = T.Duration.to_ms
let _duration_of_days : int64 -> T.Duration.t = T.Duration.of_days
let _duration_maximum : T.Duration.t = T.Duration.maximum
let _duration_add : T.Duration.t -> T.Duration.t -> T.Duration.t =
  T.Duration.add
let _duration_compare : T.Duration.t -> T.Duration.t -> int = T.Duration.compare
let _duration_to_seconds : T.Duration.t -> int64 = T.Duration.to_seconds

let _error_make :
    ?non_retryable:bool ->
    ?error_type:string ->
    ?details:T.Payload.t list ->
    ?origin:T.Error.origin ->
    ?last_heartbeat_details:T.Payload.t list ->
    category:T.Error.category ->
    message:string ->
    unit -> T.Error.t =
  T.Error.make

(** Both replacement fields are optional on received failures. *)
let _error_forward_filtered :
    ?error_type:string -> ?details:T.Payload.t list -> message:string ->
    T.Error.t -> T.Error.t = T.Error.forward_filtered

let _error_forward : T.Error.t -> T.Error.t = T.Error.forward
let _error_origin : T.Error.t -> T.Error.origin option = T.Error.origin
let _error_is_direct_application_failure : T.Error.t -> bool =
  T.Error.is_direct_application_failure

(** Installed clients can inspect the message without unwrapping a private failure. *)
let _error_direct_application_message : T.Error.t -> string option =
  T.Error.direct_application_message

(** Consumers can recognize a duplicate start and choose a public failure. *)
let _error_already_started : T.Error.t -> bool = T.Error.is_child_workflow_already_started

let _error_untyped_conflict : message:string -> T.Error.t -> T.Error.t =
  T.Error.untyped_child_start_conflict

let _error_timeout_type : T.Error.t -> T.Error.timeout_type option =
  T.Error.timeout_type
let _error_last_heartbeat_details : T.Error.t -> T.Payload.t list =
  T.Error.last_heartbeat_details

let _error_origin_cases : T.Error.origin -> int = function
  | `Application -> 1
  | `Timeout `Start_to_close -> 2
  | `Timeout `Schedule_to_start -> 3
  | `Timeout `Schedule_to_close -> 4
  | `Timeout `Heartbeat -> 5
  | `Timeout `Unspecified -> 6
  | `Server -> 7
  | `Cancelled -> 8
  | `Terminated -> 9
  | `Other -> 10

let _error_view : T.Error.t -> T.Error.view = T.Error.view
let _error_kind : T.Error.t -> string = T.Error.kind
let _error_message : T.Error.t -> string = T.Error.message
let _error_error_type : T.Error.t -> string option = T.Error.error_type

(* The application failure type is also part of the inspectable view record. *)
let _error_view_error_type (view : T.Error.view) : string option =
  view.error_type
let _error_codec : message:string -> T.Error.t = T.Error.codec
let _error_defect : message:string -> T.Error.t = T.Error.defect

(* The future combinators are intentionally checked separately from workflow
   command starters: they are the public direct-style composition vocabulary. *)
let _future_await :
    'value 'error.
    ('value, 'error) T.Future.t -> ('value, 'error) result =
  T.Future.await

let _future_map :
    'value 'mapped 'error.
    ('value -> 'mapped) ->
    ('value, 'error) T.Future.t ->
    ('mapped, 'error) T.Future.t =
  T.Future.map

let _future_map_error :
    'error 'mapped_error 'value.
    ('error -> 'mapped_error) ->
    ('value, 'error) T.Future.t ->
    ('value, 'mapped_error) T.Future.t =
  T.Future.map_error

let _future_both :
    'left 'right.
    ('left, T.Error.t) T.Future.t ->
    ('right, T.Error.t) T.Future.t ->
    ('left * 'right, T.Error.t) T.Future.t =
  T.Future.both

let _future_all :
    'value.
    ('value, T.Error.t) T.Future.t list ->
    ('value list, T.Error.t) T.Future.t =
  T.Future.all

let _future_race :
    'left 'right.
    ('left, T.Error.t) T.Future.t ->
    ('right, T.Error.t) T.Future.t ->
    (('left, 'right) T.Future.race, T.Error.t) T.Future.t =
  T.Future.race

let _future_first :
    'value.
    ('value, T.Error.t) T.Future.t ->
    ('value, T.Error.t) T.Future.t list ->
    ('value, T.Error.t) T.Future.t =
  T.Future.first

let _future_is_ready : 'value 'error. ('value, 'error) T.Future.t -> bool = T.Future.is_ready
let _future_peek :
    'value 'error.
    ('value, 'error) T.Future.t -> ('value, 'error) result option =
  T.Future.peek

(* Workflow and interaction definitions are ordinary typed values.  Their
   annotations protect the direct-style authoring API and handler registration
   types without attempting to execute a workflow in this consumer fixture. *)
let _workflow_define :
    'input 'output.
    name:string ->
    input:'input T.Codec.t ->
    output:'output T.Codec.t ->
    ('input -> ('output, T.Error.t) result) ->
    ('input, 'output) T.Workflow.t =
  T.Workflow.define

let _workflow_remote :
    'input 'output.
    name:string ->
    input:'input T.Codec.t ->
    output:'output T.Codec.t ->
    ('input, 'output) T.Workflow.t =
  T.Workflow.remote

let _workflow_name : 'input 'output. ('input, 'output) T.Workflow.t -> string = T.Workflow.name
let _workflow_input : 'input 'output. ('input, 'output) T.Workflow.t -> 'input T.Codec.t = T.Workflow.input
let _workflow_output : 'input 'output. ('input, 'output) T.Workflow.t -> 'output T.Codec.t = T.Workflow.output
let _workflow_implementation :
    'input 'output.
    ('input, 'output) T.Workflow.t ->
    ('input, 'output) T.Workflow.implementation option =
  T.Workflow.implementation

(** All cancellation policies must be available to an installed consumer. *)
let _workflow_cancellation_policies : T.Workflow.cancellation_policy list =
  [ T.Workflow.Immediate; T.Workflow.Propagate; T.Workflow.Propagate_until_child_failure Fun.id ]

(** Installing a policy reports misuse via the public error type. *)
let _workflow_set_cancellation_policy :
    T.Workflow.cancellation_policy -> (unit, T.Error.t) result =
  T.Workflow.set_cancellation_policy

let _workflow_start_sleep :
    ?scope:T.Scope.t -> T.Duration.t -> (unit, T.Error.t) T.Future.t =
  T.Workflow.start_sleep

let _workflow_sleep :
    ?scope:T.Scope.t -> T.Duration.t -> (unit, T.Error.t) result =
  T.Workflow.sleep
let _workflow_now : unit -> (T.Time.t, T.Error.t) result = T.Workflow.now
let _workflow_patched : id:string -> bool = T.Workflow.patched
let _workflow_deprecate_patch : id:string -> unit = T.Workflow.deprecate_patch
let _workflow_random_int : bound:int -> (int, T.Error.t) result =
  T.Workflow.random_int

let _workflow_random_float : unit -> (float, T.Error.t) result =
  T.Workflow.random_float

let _workflow_random_bytes : length:int -> (string, T.Error.t) result =
  T.Workflow.random_bytes

let _workflow_uuid4 : unit -> (string, T.Error.t) result = T.Workflow.uuid4
let _workflow_continue_as_new :
    'input 'output 'value.
    ?task_queue:string ->
    ?run_timeout:T.Duration.t ->
    ?task_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    ?memo:(string * T.Payload.t) list ->
    ?search_attributes:(string * T.Payload.t) list ->
    ?initial_versioning_behavior:[ `Auto_upgrade | `Use_ramping_version ] ->
    ('input, 'output) T.Workflow.t -> 'input -> 'value =
  T.Workflow.continue_as_new

(* Omitting every continue-as-new option keeps the earlier two-argument
   call shape (#1153). *)
let _workflow_continue_as_new_without_options :
    'input 'output 'value. ('input, 'output) T.Workflow.t -> 'input -> 'value =
 fun definition input -> T.Workflow.continue_as_new definition input

let _signal_define :
    'input.
    name:string -> input:'input T.Codec.t -> 'input T.Signal.t =
  T.Signal.define

let _signal_name : 'input. 'input T.Signal.t -> string = T.Signal.name
let _signal_input : 'input. 'input T.Signal.t -> 'input T.Codec.t = T.Signal.input

let _signal_handler_make :
    'input.
    'input T.Signal.t ->
    ('input -> (unit, T.Error.t) result) ->
    T.Signal.Handler.t =
  T.Signal.Handler.make

let _signal_handler_handle :
    'input.
    'input T.Signal.t ->
    ('input -> (unit, T.Error.t) result) ->
    T.Signal.Handler.t =
  T.Signal.Handler.handle
let _signal_handler_name : T.Signal.Handler.t -> string = T.Signal.Handler.name
let _signal_handler_dispatch :
    T.Signal.Handler.t -> T.Payload.t -> (unit, T.Error.t) result =
  T.Signal.Handler.dispatch
let _signal_handler_dispatch_payloads :
    T.Signal.Handler.t -> T.Payload.t list -> (unit, T.Error.t) result =
  T.Signal.Handler.dispatch_payloads

let _query_define :
    'output.
    name:string -> output:'output T.Codec.t -> 'output T.Query.t =
  T.Query.define

let _query_define_with_input :
    'input 'output.
    name:string ->
    input:'input T.Codec.t ->
    output:'output T.Codec.t ->
    ('input, 'output) T.Query.typed =
  T.Query.define_with_input

let _query_name : 'output. 'output T.Query.t -> string = T.Query.name
let _query_output : 'output. 'output T.Query.t -> 'output T.Codec.t = T.Query.output
let _query_name_with_input : 'input 'output. ('input, 'output) T.Query.typed -> string =
  T.Query.name_with_input
let _query_input : 'input 'output. ('input, 'output) T.Query.typed -> 'input T.Codec.t =
  T.Query.input
let _query_output_with_input :
    'input 'output.
    ('input, 'output) T.Query.typed -> 'output T.Codec.t =
  T.Query.output_with_input

let _query_handler_make :
    'output.
    'output T.Query.t ->
    (unit -> ('output, T.Error.t) result) ->
    T.Query.Handler.t =
  T.Query.Handler.make

let _query_handler_handle :
    'output.
    'output T.Query.t ->
    (unit -> ('output, T.Error.t) result) ->
    T.Query.Handler.t =
  T.Query.Handler.handle
let _query_handler_make_with_input :
    'input 'output.
    ('input, 'output) T.Query.typed ->
    ('input -> ('output, T.Error.t) result) ->
    T.Query.Handler.t =
  T.Query.Handler.make_with_input
let _query_handler_handle_with_input :
    'input 'output.
    ('input, 'output) T.Query.typed ->
    ('input -> ('output, T.Error.t) result) ->
    T.Query.Handler.t =
  T.Query.Handler.handle_with_input
let _query_handler_name : T.Query.Handler.t -> string = T.Query.Handler.name
let _query_handler_dispatch :
    T.Query.Handler.t -> (T.Payload.t, T.Error.t) result =
  T.Query.Handler.dispatch
let _query_handler_dispatch_payloads :
    T.Query.Handler.t -> T.Payload.t list -> (T.Payload.t, T.Error.t) result =
  T.Query.Handler.dispatch_payloads

let _update_define :
    'input 'output.
    name:string ->
    input:'input T.Codec.t ->
    output:'output T.Codec.t ->
    ('input, 'output) T.Update.t =
  T.Update.define

let _update_name : 'input 'output. ('input, 'output) T.Update.t -> string = T.Update.name
let _update_input : 'input 'output. ('input, 'output) T.Update.t -> 'input T.Codec.t = T.Update.input
let _update_output : 'input 'output. ('input, 'output) T.Update.t -> 'output T.Codec.t = T.Update.output

let _update_handler_make :
    'input 'output.
    ?validator:('input -> (unit, T.Error.t) result) ->
    ('input, 'output) T.Update.t ->
    ('input -> ('output, T.Error.t) result) ->
    T.Update.Handler.t =
  T.Update.Handler.make

let _update_handler_handle :
    'input 'output.
    ?validator:('input -> (unit, T.Error.t) result) ->
    ('input, 'output) T.Update.t ->
    ('input -> ('output, T.Error.t) result) ->
    T.Update.Handler.t =
  T.Update.Handler.handle
let _update_handler_name : T.Update.Handler.t -> string = T.Update.Handler.name
let _update_handler_dispatch :
    ?run_validator:bool ->
    ?on_validated:(unit -> unit) ->
    T.Update.Handler.t -> T.Payload.t -> (T.Payload.t, T.Error.t) result =
  T.Update.Handler.dispatch
let _update_handler_dispatch_payloads :
    ?run_validator:bool ->
    ?on_validated:(unit -> unit) ->
    T.Update.Handler.t -> T.Payload.t list -> (T.Payload.t, T.Error.t) result =
  T.Update.Handler.dispatch_payloads

let _interaction_create :
    ?signals:T.Signal.Handler.t list ->
    ?queries:T.Query.Handler.t list ->
    ?updates:T.Update.Handler.t list ->
    unit -> (T.Interaction.t, T.Error.t) result =
  T.Interaction.create

let _interaction_signal :
    'input.
    T.Interaction.t -> 'input T.Signal.t -> 'input -> (unit, T.Error.t) result =
  T.Interaction.signal

let _interaction_query :
    'output.
    T.Interaction.t -> 'output T.Query.t -> ('output, T.Error.t) result =
  T.Interaction.query

let _interaction_query_with_input :
    'input 'output.
    T.Interaction.t ->
    ('input, 'output) T.Query.typed ->
    'input -> ('output, T.Error.t) result =
  T.Interaction.query_with_input

let _interaction_update :
    'input 'output.
    T.Interaction.t ->
    ('input, 'output) T.Update.t ->
    'input -> ('output, T.Error.t) result =
  T.Interaction.update

(* Client and worker annotations make the process lifecycle contract explicit;
   these are the operations an installed consumer must be able to compose. *)
let _client_create :
    ?identity:string ->
    ?io_threads:int ->
    ?runtime:T.Runtime.t ->
    ?max_pending_waits:int ->
    ?max_pending_starts:int ->
    ?max_in_flight_calls:int ->
    target_url:string ->
    namespace:string ->
    unit -> (T.Client.t, T.Error.t) result =
  T.Client.create

let _client_start :
    'input 'output.
    T.Client.t ->
    ?request_id:string ->
    ?memo:(string * T.Payload.t) list ->
    ?search_attributes:(string * T.Payload.t) list ->
    ?id_conflict_policy:T.Client.id_conflict_policy ->
    ?id_reuse_policy:T.Client.id_reuse_policy ->
    ?execution_timeout:T.Duration.t ->
    ?run_timeout:T.Duration.t ->
    ?task_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    ?cron_schedule:string ->
    ?start_delay:T.Duration.t ->
    ?rpc_timeout:T.Duration.t ->
    workflow:('input, 'output) T.Workflow.t ->
    task_queue:string ->
    id:string ->
    input:'input ->
    unit -> (('input, 'output) T.Client.handle, T.Error.t) result =
  T.Client.start

let _client_signal_with_start :
    'input 'output 'signal.
    T.Client.t ->
    ?request_id:string ->
    ?memo:(string * T.Payload.t) list ->
    ?search_attributes:(string * T.Payload.t) list ->
    ?id_conflict_policy:[ `Use_existing | `Terminate_existing ] ->
    ?id_reuse_policy:T.Client.id_reuse_policy ->
    ?execution_timeout:T.Duration.t ->
    ?run_timeout:T.Duration.t ->
    ?task_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    ?cron_schedule:string ->
    ?start_delay:T.Duration.t ->
    ?rpc_timeout:T.Duration.t ->
    workflow:('input, 'output) T.Workflow.t ->
    task_queue:string ->
    id:string ->
    input:'input ->
    signal:'signal T.Signal.t ->
    signal_input:'signal ->
    unit -> (('input, 'output) T.Client.handle, T.Error.t) result =
  T.Client.signal_with_start

let _client_update_with_start :
    'input 'output 'update_input 'update_output.
    T.Client.t ->
    ?request_id:string ->
    ?memo:(string * T.Payload.t) list ->
    ?search_attributes:(string * T.Payload.t) list ->
    id_conflict_policy:T.Client.id_conflict_policy ->
    ?id_reuse_policy:T.Client.id_reuse_policy ->
    ?execution_timeout:T.Duration.t ->
    ?run_timeout:T.Duration.t ->
    ?task_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    ?update_id:string ->
    ?rpc_timeout:T.Duration.t ->
    workflow:('input, 'output) T.Workflow.t ->
    task_queue:string ->
    id:string ->
    input:'input ->
    update:('update_input, 'update_output) T.Update.t ->
    update_input:'update_input ->
    unit ->
    ( ('input, 'output) T.Client.handle
      * (('update_input, 'update_output) T.Client.update_handle, T.Error.t) result,
      T.Error.t )
    result =
  T.Client.update_with_start

(* The conflict policy is a closed polymorphic variant, so an exhaustive
   match here breaks if a constructor is added or renamed. *)
let _client_id_conflict_policy_name : T.Client.id_conflict_policy -> string =
  function
  | `Fail -> "fail"
  | `Use_existing -> "use_existing"
  | `Terminate_existing -> "terminate_existing"

(* The reuse policy is closed in the same way (#499). *)
let _client_id_reuse_policy_name : T.Client.id_reuse_policy -> string =
  function
  | `Allow_duplicate -> "allow_duplicate"
  | `Allow_duplicate_failed_only -> "allow_duplicate_failed_only"
  | `Reject_duplicate -> "reject_duplicate"

let _client_follow :
    'input 'output.
    T.Client.t ->
    workflow:('input, 'output) T.Workflow.t ->
    T.Client.execution ->
    (('input, 'output) T.Client.handle, T.Error.t) result =
  T.Client.follow

let _client_get_handle :
    'input 'output.
    T.Client.t ->
    ?run_id:string ->
    workflow:('input, 'output) T.Workflow.t ->
    id:string ->
    unit ->
    (('input, 'output) T.Client.handle, T.Error.t) result =
  T.Client.get_handle

(* A completed result carries its output and the optional cron or retry
   successor as an inline record, like the failed and timed-out results. *)
let _client_completed_fields :
    'output.
    'output T.Client.terminal_result -> ('output * T.Client.execution option) option =
  function
  | T.Client.Completed { output; successor } -> Some (output, successor)
  | _ -> None

let _client_execution_fields (execution : T.Client.execution) : string * string * string =
  (execution.namespace, execution.workflow_id, execution.run_id)

let _client_wait :
    'input 'output.
    ?timeout:T.Duration.t ->
    ('input, 'output) T.Client.handle ->
    ('output T.Client.terminal_result, T.Error.t) result =
  T.Client.wait

let _client_cancel :
    'input 'output.
    ?request_id:string ->
    ?reason:string ->
    ?rpc_timeout:T.Duration.t ->
    ('input, 'output) T.Client.handle ->
    (unit, T.Error.t) result =
  T.Client.cancel

let _client_reset :
    'input 'output.
    ?request_id:string ->
    ?reason:string ->
    ?rpc_timeout:T.Duration.t ->
    workflow_task_finish_event_id:int64 ->
    ('input, 'output) T.Client.handle ->
    (T.Client.execution, T.Error.t) result =
  T.Client.reset

let _client_signal :
    'workflow_input 'workflow_output 'signal.
    ?request_id:string ->
    ?rpc_timeout:T.Duration.t ->
    ('workflow_input, 'workflow_output) T.Client.handle ->
    signal:'signal T.Signal.t ->
    input:'signal ->
    (unit, T.Error.t) result =
  T.Client.signal

let _client_query :
    'workflow_input 'workflow_output 'query.
    ?rpc_timeout:T.Duration.t ->
    ('workflow_input, 'workflow_output) T.Client.handle ->
    query:'query T.Query.t ->
    ('query, T.Error.t) result =
  T.Client.query

let _client_query_with_input :
    'workflow_input 'workflow_output 'input 'query.
    ?rpc_timeout:T.Duration.t ->
    ('workflow_input, 'workflow_output) T.Client.handle ->
    query:('input, 'query) T.Query.typed ->
    input:'input -> ('query, T.Error.t) result =
  T.Client.query_with_input

let _client_workflow_id :
    'input 'output.
    ('input, 'output) T.Client.handle -> string =
  T.Client.workflow_id

let _client_run_id : 'input 'output. ('input, 'output) T.Client.handle -> string option =
  T.Client.run_id
let _client_started : 'input 'output. ('input, 'output) T.Client.handle -> bool = T.Client.started
let _client_already_started : T.Error.t -> T.Client.execution option =
  T.Client.already_started
let _client_is_at_capacity : T.Error.t -> bool = T.Client.is_at_capacity
let _client_is_start_outcome_uncertain : T.Error.t -> bool =
  T.Client.is_start_outcome_uncertain
let _client_uncertain_start_request_id : T.Error.t -> string option =
  T.Client.uncertain_start_request_id
let _client_is_query_failed : T.Error.t -> bool = T.Client.is_query_failed
let _client_rpc_status : T.Error.t -> T.Client.rpc_status option =
  T.Client.rpc_status

(** Witnesses every [Client.rpc_status] constructor, so removing or renaming
    one breaks this installed-consumer build. *)
let _client_rpc_status_name : T.Client.rpc_status -> string = function
  | `Cancelled -> "Cancelled"
  | `Unknown -> "Unknown"
  | `Invalid_argument -> "InvalidArgument"
  | `Deadline_exceeded -> "DeadlineExceeded"
  | `Not_found -> "NotFound"
  | `Already_exists -> "AlreadyExists"
  | `Permission_denied -> "PermissionDenied"
  | `Resource_exhausted -> "ResourceExhausted"
  | `Failed_precondition -> "FailedPrecondition"
  | `Aborted -> "Aborted"
  | `Out_of_range -> "OutOfRange"
  | `Unimplemented -> "Unimplemented"
  | `Internal -> "Internal"
  | `Unavailable -> "Unavailable"
  | `Data_loss -> "DataLoss"
  | `Unauthenticated -> "Unauthenticated"
  | `Termination_outcome_uncertain -> "TerminationOutcomeUncertain"
let _client_shutdown : T.Client.t -> (unit, T.Error.t) result = T.Client.shutdown

let _worker_workflow :
    'input 'output.
    ?signals:T.Signal.Handler.t list ->
    ?queries:T.Query.Handler.t list ->
    ?updates:T.Update.Handler.t list ->
    ?versioning_behavior:[ `Pinned | `Auto_upgrade ] ->
    ('input, 'output) T.Workflow.t -> T.Worker.registered_workflow =
  T.Worker.workflow

let _worker_activity :
    'input 'output.
    ('input, 'output) T.Activity.t -> T.Worker.registered_activity =
  T.Worker.activity

let _worker_create :
    ?identity:string ->
    ?options:T.Worker.Options.t ->
    ?io_threads:int ->
    ?runtime:T.Runtime.t ->
    target_url:string ->
    namespace:string ->
    task_queue:string ->
    workflows:T.Worker.registered_workflow list ->
    activities:T.Worker.registered_activity list ->
    unit -> (T.Worker.t, T.Error.t) result =
  T.Worker.create

let _workflow_current_deployment_version :
    unit -> T.Workflow.deployment_version option =
  T.Workflow.current_deployment_version

let _workflow_info : unit -> (T.Workflow.Info.t, T.Error.t) result =
  T.Workflow.info

let _workflow_is_replaying : unit -> bool = T.Workflow.is_replaying
let _workflow_info_workflow_id : T.Workflow.Info.t -> string =
  T.Workflow.Info.workflow_id
let _workflow_info_run_id : T.Workflow.Info.t -> string = T.Workflow.Info.run_id

let _workflow_info_first_execution_run_id : T.Workflow.Info.t -> string option =
  T.Workflow.Info.first_execution_run_id

let _workflow_info_workflow_type : T.Workflow.Info.t -> string =
  T.Workflow.Info.workflow_type

let _workflow_info_namespace : T.Workflow.Info.t -> string =
  T.Workflow.Info.namespace

let _workflow_info_task_queue : T.Workflow.Info.t -> string =
  T.Workflow.Info.task_queue

let _workflow_info_attempt : T.Workflow.Info.t -> int = T.Workflow.Info.attempt

let _workflow_info_continued_from_run_id : T.Workflow.Info.t -> string option =
  T.Workflow.Info.continued_from_run_id

let _workflow_info_continuation_initiator :
    T.Workflow.Info.t -> T.Workflow.Info.continuation_initiator option =
  T.Workflow.Info.continuation_initiator

(* Exhaustive match: adding an initiator must be a visible API change. *)
let _workflow_info_continuation_initiator_name :
    T.Workflow.Info.continuation_initiator -> string = function
  | `Continue_as_new -> "continue-as-new"
  | `Retry -> "retry"
  | `Cron_schedule -> "cron"

let _workflow_info_execution_timeout : T.Workflow.Info.t -> T.Duration.t option =
  T.Workflow.Info.execution_timeout

let _workflow_info_run_timeout : T.Workflow.Info.t -> T.Duration.t option =
  T.Workflow.Info.run_timeout

let _workflow_info_task_timeout : T.Workflow.Info.t -> T.Duration.t option =
  T.Workflow.Info.task_timeout

let _workflow_info_retry_policy :
    T.Workflow.Info.t -> T.Retry_policy.t option =
  T.Workflow.Info.retry_policy

(* The cron schedule and server-applied first-task delay of a run (#1158). *)
let _workflow_info_cron_schedule : T.Workflow.Info.t -> string option =
  T.Workflow.Info.cron_schedule

let _workflow_info_first_workflow_task_backoff :
    T.Workflow.Info.t -> T.Duration.t option =
  T.Workflow.Info.first_workflow_task_backoff

let _workflow_info_parent : T.Workflow.Info.t -> T.Workflow.Info.parent option =
  T.Workflow.Info.parent

let _workflow_info_start_time : T.Workflow.Info.t -> T.Time.t option =
  T.Workflow.Info.start_time

let _workflow_info_is_replaying : T.Workflow.Info.t -> bool =
  T.Workflow.Info.is_replaying

let _workflow_info_history_length : T.Workflow.Info.t -> int =
  T.Workflow.Info.history_length

let _workflow_info_history_size_bytes : T.Workflow.Info.t -> int option =
  T.Workflow.Info.history_size_bytes

let _workflow_info_continue_as_new_suggested : T.Workflow.Info.t -> bool =
  T.Workflow.Info.continue_as_new_suggested

let _workflow_info_continue_as_new_reasons :
    T.Workflow.Info.t -> T.Workflow.Info.continue_as_new_reason list =
  T.Workflow.Info.continue_as_new_reasons

(* The reason variant is closed; an exhaustive match pins its constructors. *)
let _workflow_info_continue_as_new_reason_name :
    T.Workflow.Info.continue_as_new_reason -> string = function
  | `History_size_too_large -> "history_size_too_large"
  | `Too_many_history_events -> "too_many_history_events"
  | `Too_many_updates -> "too_many_updates"

(* Record fields of the public parent identity are part of the contract. *)
let _workflow_info_parent_fields
    ({ namespace; workflow_id; run_id } : T.Workflow.Info.parent) =
  ignore (namespace : string);
  ignore (workflow_id : string);
  ignore (run_id : string)

let _worker_run : T.Worker.t -> (unit, T.Error.t) result = T.Worker.run
let _worker_shutdown : T.Worker.t -> (unit, T.Error.t) result = T.Worker.shutdown

(* Bounded shutdown report (#495). The record is destructured and the
   teardown variant matched exhaustively, so a changed field or a new
   constructor is a visible API change. *)
let _worker_shutdown_with_report :
    T.Worker.t -> (T.Worker.Shutdown_report.t, T.Error.t) result =
  T.Worker.shutdown_with_report

let _worker_shutdown_report_is_clean : T.Worker.Shutdown_report.t -> bool =
  T.Worker.Shutdown_report.is_clean

let _worker_shutdown_report_fields
    ({
       elapsed;
       lanes_stopped;
       abandoned_activity_callbacks;
       abandoned_workflow_activations;
       native_teardown;
     } :
      T.Worker.Shutdown_report.t) =
  ignore (elapsed : T.Duration.t);
  ignore (lanes_stopped : bool);
  ignore (abandoned_activity_callbacks : int);
  ignore (abandoned_workflow_activations : int);
  match (native_teardown : T.Worker.Shutdown_report.teardown) with
  | `Completed -> "completed"
  | `Detached -> "detached"
let _worker_request_shutdown : T.Worker.t -> unit = T.Worker.request_shutdown

(* The remaining small modules still participate in the public contract. *)
let _condition_wait_until :
    ?timeout:T.Duration.t -> (unit -> bool) -> (unit, T.Error.t) result =
  T.Condition.wait_until

let _condition_wait_until_result :
    ?timeout:T.Duration.t -> T.Condition.predicate -> (unit, T.Error.t) result =
  T.Condition.wait_until_result

let _runtime_abi_version : unit -> (int32, T.Error.t) result =
  T.Runtime_info.native_bridge_abi_version

(* A shared runtime is an explicit resource: created, counted, and shut down
   by the application, with typed results on every path (#832). *)
let _runtime_create :
    ?io_threads:int ->
    ?metrics:T.Runtime.Metrics.t ->
    unit ->
    (T.Runtime.t, T.Error.t) result =
  T.Runtime.create
let _runtime_attached : T.Runtime.t -> int = T.Runtime.attached

(* Opt-in Prometheus export of Core's worker and client metrics (#500). *)
let _runtime_metrics_prometheus :
    ?global_tags:(string * string) list ->
    ?counters_total_suffix:bool ->
    ?unit_suffix:bool ->
    ?durations_as_seconds:bool ->
    bind_address:string ->
    unit ->
    (T.Runtime.Metrics.t, T.Error.t) result =
  T.Runtime.Metrics.prometheus

(* Opt-in OTLP push export of the same metrics (#1161). *)
let _runtime_metrics_otlp :
    ?headers:(string * string) list ->
    ?period:T.Duration.t ->
    ?protocol:[ `Grpc | `Http_protobuf ] ->
    ?temporality:[ `Cumulative | `Delta ] ->
    ?global_tags:(string * string) list ->
    ?durations_as_seconds:bool ->
    endpoint:string ->
    unit ->
    (T.Runtime.Metrics.t, T.Error.t) result =
  T.Runtime.Metrics.otlp
let _runtime_metrics_otlp_protocol : T.Runtime.Metrics.otlp_protocol list =
  [ `Grpc; `Http_protobuf ]
let _runtime_metrics_temporality : T.Runtime.Metrics.temporality list =
  [ `Cumulative; `Delta ]
let _runtime_metrics_address : T.Runtime.t -> string option =
  T.Runtime.metrics_address
let _runtime_shutdown : T.Runtime.t -> (unit, T.Error.t) result =
  T.Runtime.shutdown

let _scope_create : unit -> (T.Scope.t, T.Error.t) result = T.Scope.create
let _scope_with_scope :
    'value.
    (T.Scope.t -> ('value, T.Error.t) result) ->
    ('value, T.Error.t) result =
  T.Scope.with_scope
let _scope_cancel : T.Scope.t -> (unit, T.Error.t) result = T.Scope.cancel
let _scope_is_cancelled : T.Scope.t -> (bool, T.Error.t) result = T.Scope.is_cancelled
let _scope_check : T.Scope.t -> (unit, T.Error.t) result = T.Scope.check
let _scope_await :
    'value.
    T.Scope.t -> ('value, T.Error.t) T.Future.t -> ('value, T.Error.t) result =
  T.Scope.await

let _time_of_unix :
    seconds:int64 -> nanoseconds:int -> (T.Time.t, T.Error.t) result =
  T.Time.of_unix

let _time_compare : T.Time.t -> T.Time.t -> int = T.Time.compare
let _time_seconds : T.Time.t -> int64 = T.Time.seconds
let _time_nanoseconds : T.Time.t -> int = T.Time.nanoseconds
let _time_equal : T.Time.t -> T.Time.t -> bool = T.Time.equal
let _time_add : T.Time.t -> T.Duration.t -> T.Time.t = T.Time.add
let _time_diff : T.Time.t -> T.Time.t -> T.Duration.t = T.Time.diff
let _workflow_context_active : unit -> bool = T.Workflow_context.is_active

let _workflow_local_create : 'a. unit -> 'a T.Workflow_context.Local.t =
  T.Workflow_context.Local.create
let _workflow_local_get :
    'a.
    'a T.Workflow_context.Local.t -> ('a option, T.Error.t) result =
  T.Workflow_context.Local.get
let _workflow_local_set :
    'a.
    'a T.Workflow_context.Local.t -> 'a -> (unit, T.Error.t) result =
  T.Workflow_context.Local.set

(* Keep the public payload record and result syntax visible to a real consumer.
   These expressions are never evaluated by the test executable; they only
   force the installed CMI to expose the documented record fields and operator
   types. *)
let _payload_fields (payload : T.Payload.t) : (string * string) list * bytes =
  (payload.metadata, payload.data)

let _result_bind :
    'a 'error 'b.
    ('a, 'error) result ->
    ('a -> ('b, 'error) result) ->
    ('b, 'error) result =
  T.Result_syntax.( let* )

let _result_map : 'a 'error 'b. ('a, 'error) result -> ('a -> 'b) -> ('b, 'error) result =
  T.Result_syntax.( let+ )

(** Installed consumers can inspect start metadata without private types. *)
let _workflow_start_metadata : unit -> (T.Workflow.start_metadata, T.Error.t) result =
  T.Workflow.start_metadata

(** Compiles explicit child routing and lifecycle options through the installed
    public package, so private type leakage cannot hide in source-tree tests. *)
let _routed_child definition input =
  T.Child_workflow.start ~id:"cross-sdk-child" ~task_queue:"go-llm-worker"
    ~parent_close_policy:T.Child_workflow.Parent_close_policy.Abandon
    definition input

(* Values below completed the witness for #841.  Since then the in-tree
   [test/api_witness] gate fails `dune runtest` when any value exported by a
   public interface is not referenced here, so a new public value must gain an
   explicit annotation in the same change that exports it. *)

(* Activity priorities and local activities. *)
let _activity_priority_make :
    ?priority_key:int ->
    ?fairness_key:string ->
    ?fairness_weight:float ->
    unit -> (T.Activity.Priority.t, T.Error.t) result =
  T.Activity.Priority.make

let _activity_priority_key : T.Activity.Priority.t -> int option =
  T.Activity.Priority.priority_key

let _activity_priority_fairness_key : T.Activity.Priority.t -> string option =
  T.Activity.Priority.fairness_key

let _activity_priority_fairness_weight :
    T.Activity.Priority.t -> float option =
  T.Activity.Priority.fairness_weight

let _activity_start_local :
    'input 'output.
    ?scope:T.Scope.t ->
    ?activity_id:string ->
    ?schedule_to_close_timeout:T.Duration.t ->
    ?schedule_to_start_timeout:T.Duration.t ->
    ?start_to_close_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    ?cancellation_type:T.Activity.cancellation_type ->
    ('input, 'output) T.Activity.t ->
    'input -> ('output, T.Error.t) T.Future.t =
  T.Activity.start_local

let _activity_start_local_handle :
    'input 'output.
    ?scope:T.Scope.t ->
    ?activity_id:string ->
    ?schedule_to_close_timeout:T.Duration.t ->
    ?schedule_to_start_timeout:T.Duration.t ->
    ?start_to_close_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    ?cancellation_type:T.Activity.cancellation_type ->
    ('input, 'output) T.Activity.t ->
    'input -> 'output T.Activity.handle =
  T.Activity.start_local_handle

let _activity_execute_local :
    'input 'output.
    ?scope:T.Scope.t ->
    ?activity_id:string ->
    ?schedule_to_close_timeout:T.Duration.t ->
    ?schedule_to_start_timeout:T.Duration.t ->
    ?start_to_close_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    ?cancellation_type:T.Activity.cancellation_type ->
    ('input, 'output) T.Activity.t ->
    'input -> ('output, T.Error.t) result =
  T.Activity.execute_local

(* Client termination, visibility listing, and workflow updates. *)
let _client_terminate :
    'input 'output.
    ?reason:string ->
    ?rpc_timeout:T.Duration.t ->
    ('input, 'output) T.Client.handle -> (unit, T.Error.t) result =
  T.Client.terminate

let _client_fetch_history :
    'input 'output.
    ?page_size:int ->
    ?rpc_timeout:T.Duration.t ->
    ('input, 'output) T.Client.handle -> (T.Replay.History.t, T.Error.t) result =
  T.Client.fetch_history

let _client_list_visibility :
    ?page_size:int ->
    ?page_token:string ->
    ?rpc_timeout:T.Duration.t ->
    T.Client.t ->
    query:string ->
    unit -> (T.Client.visibility_page, T.Error.t) result =
  T.Client.list_visibility

let _client_execution_status_cases : T.Client.execution_status -> int = function
  | `Running -> 1
  | `Completed -> 2
  | `Failed -> 3
  | `Canceled -> 4
  | `Terminated -> 5
  | `Continued_as_new -> 6
  | `Timed_out -> 7
  | `Paused -> 8
  | `Unknown value -> value

let _client_visibility_page_fields (page : T.Client.visibility_page) :
    (string * string * string * string * T.Client.execution_status) list
    * string option =
  ( List.map
      (fun (execution : T.Client.visibility_execution) ->
        ( execution.workflow_id,
          execution.run_id,
          execution.workflow_type,
          execution.task_queue,
          execution.status ))
      page.executions,
    page.next_page_token )

let _client_describe :
    'input 'output.
    ?rpc_timeout:T.Duration.t ->
    ('input, 'output) T.Client.handle ->
    (T.Client.execution_description, T.Error.t) result =
  T.Client.describe

let _client_count :
    ?rpc_timeout:T.Duration.t ->
    T.Client.t -> query:string -> unit -> (int64, T.Error.t) result =
  T.Client.count

let _client_pending_activity_state_cases :
    T.Client.pending_activity_state -> int = function
  | `Scheduled -> 1
  | `Started -> 2
  | `Cancel_requested -> 3
  | `Paused -> 4
  | `Pause_requested -> 5
  | `Unknown value -> value

let _client_execution_description_fields
    (description : T.Client.execution_description) =
  let ({ namespace; workflow_id; run_id } : T.Client.execution) =
    description.execution
  in
  ( (namespace, workflow_id, run_id),
    (description.workflow_type, description.task_queue),
    (description.status : T.Client.execution_status),
    ((description.start_time : T.Time.t), (description.close_time : T.Time.t option)),
    (description.history_length : int64),
    ((description.memo : (string * T.Payload.t) list),
     (description.search_attributes : (string * T.Payload.t) list)),
    List.map
      (fun (activity : T.Client.pending_activity) ->
        ( activity.activity_id,
          activity.activity_type,
          (activity.state : T.Client.pending_activity_state),
          (activity.attempt : int) ))
      description.pending_activities,
    List.map
      (fun (child : T.Client.pending_child) ->
        (child.child_workflow_id, (child.child_run_id : string option), child.child_workflow_type))
      description.pending_children )

let _client_start_update :
    'workflow_input 'workflow_output 'input 'output.
    ?update_id:string ->
    ?rpc_timeout:T.Duration.t ->
    ('workflow_input, 'workflow_output) T.Client.handle ->
    update:('input, 'output) T.Update.t ->
    input:'input ->
    unit -> (('input, 'output) T.Client.update_handle, T.Error.t) result =
  T.Client.start_update

let _client_wait_update :
    'input 'output.
    ?timeout:T.Duration.t ->
    ('input, 'output) T.Client.update_handle -> ('output, T.Error.t) result =
  T.Client.wait_update

let _client_update_id : 'input 'output. ('input, 'output) T.Client.update_handle -> string =
  T.Client.update_id

(* Scope cancellation callbacks. *)
let _scope_on_cancel :
    'value 'error.
    ?until:('value, 'error) T.Future.t ->
    T.Scope.t ->
    (unit -> (unit, T.Error.t) result) ->
    (unit, T.Error.t) result =
  T.Scope.on_cancel

(* Worker options. *)
let _worker_options_default : T.Worker.Options.t = T.Worker.Options.default

let _worker_options_make :
    ?versioning:T.Worker.Options.versioning ->
    ?max_cached_workflows:int ->
    ?workflow_activation_deadline:T.Worker.Options.activation_deadline ->
    ?max_concurrent_workflow_tasks:int ->
    ?workflow_task_pollers:T.Worker.Options.workflow_task_pollers ->
    ?sticky_queue_schedule_to_start_timeout:T.Duration.t ->
    ?graceful_shutdown_period:T.Duration.t ->
    ?shutdown_teardown_timeout:T.Duration.t ->
    ?max_heartbeat_throttle_interval:T.Duration.t ->
    ?default_heartbeat_throttle_interval:T.Duration.t ->
    ?max_worker_activities_per_second:float ->
    ?max_task_queue_activities_per_second:float ->
    unit -> (T.Worker.Options.t, T.Error.t) result =
  T.Worker.Options.make

let _worker_options_versioning :
    T.Worker.Options.t -> T.Worker.Options.versioning =
  T.Worker.Options.versioning

let _worker_options_max_cached_workflows : T.Worker.Options.t -> int option =
  T.Worker.Options.max_cached_workflows

let _worker_options_workflow_activation_deadline :
    T.Worker.Options.t -> [ `After of T.Duration.t | `Disabled ] =
  T.Worker.Options.workflow_activation_deadline

(* Worker resource and shutdown options (#498). The poller variant is
   matched exhaustively so a new constructor is a visible API change. *)
let _worker_options_workflow_task_pollers :
    T.Worker.Options.t -> T.Worker.Options.workflow_task_pollers =
  T.Worker.Options.workflow_task_pollers

let _worker_options_workflow_task_pollers_shape :
    T.Worker.Options.workflow_task_pollers -> int * int * int = function
  | T.Worker.Options.Fixed count -> (count, count, count)
  | T.Worker.Options.Autoscaling { minimum; maximum; initial } ->
      (minimum, maximum, initial)

let _worker_options_max_concurrent_workflow_tasks : T.Worker.Options.t -> int =
  T.Worker.Options.max_concurrent_workflow_tasks

let _worker_options_sticky_queue_schedule_to_start_timeout :
    T.Worker.Options.t -> T.Duration.t =
  T.Worker.Options.sticky_queue_schedule_to_start_timeout

let _worker_options_graceful_shutdown_period :
    T.Worker.Options.t -> T.Duration.t =
  T.Worker.Options.graceful_shutdown_period

let _worker_options_shutdown_teardown_timeout :
    T.Worker.Options.t -> T.Duration.t =
  T.Worker.Options.shutdown_teardown_timeout

let _worker_options_max_heartbeat_throttle_interval :
    T.Worker.Options.t -> T.Duration.t =
  T.Worker.Options.max_heartbeat_throttle_interval

let _worker_options_default_heartbeat_throttle_interval :
    T.Worker.Options.t -> T.Duration.t =
  T.Worker.Options.default_heartbeat_throttle_interval

let _worker_options_max_worker_activities_per_second :
    T.Worker.Options.t -> float option =
  T.Worker.Options.max_worker_activities_per_second

let _worker_options_max_task_queue_activities_per_second :
    T.Worker.Options.t -> float option =
  T.Worker.Options.max_task_queue_activities_per_second

let _worker_options : T.Worker.t -> T.Worker.Options.t = T.Worker.options

(* Workflow activation watchdog health for liveness probes. *)
let _worker_health : T.Worker.t -> T.Worker.Health.t = T.Worker.health

let _worker_health_fields : T.Worker.Health.t -> string option =
  function
  | T.Worker.Health.Healthy -> None
  | T.Worker.Health.Stuck_workflow_activation
      {
        workflow_type = _;
        workflow_id = _;
        run_id;
        is_replaying = _;
        elapsed = _;
        abandoned = _;
      } ->
      Some run_id

let _worker_health_abandonment : T.Worker.Health.abandonment -> string =
  function
  | `Task_failed -> "task failed"
  | `Queries_failed -> "queries failed"
  | `Eviction_acknowledged -> "eviction acknowledged"
  | `Not_acknowledged -> "not acknowledged"

(* External workflow commands and search attributes from workflow code. *)
let _workflow_signal_external_workflow :
    'input.
    workflow_id:string ->
    ?run_id:string ->
    signal:'input T.Signal.t ->
    input:'input -> unit -> (unit, T.Error.t) T.Future.t =
  T.Workflow.signal_external_workflow

let _workflow_cancel_external_workflow :
    workflow_id:string ->
    ?run_id:string ->
    reason:string -> unit -> (unit, T.Error.t) T.Future.t =
  T.Workflow.cancel_external_workflow

let _workflow_upsert_search_attributes :
    (string * T.Payload.t) list -> unit =
  T.Workflow.upsert_search_attributes

let _workflow_upsert_typed_search_attributes :
    T.Search_attribute.update list -> unit =
  T.Workflow.upsert_typed_search_attributes

let _workflow_upsert_memo : (string * T.Payload.t) list -> unit =
  T.Workflow.upsert_memo

(* Typed search-attribute keys (#1154). The kind match names every
   constructor so a removed or renamed indexed type fails compilation. *)
let _search_attribute_kind_name : T.Search_attribute.kind -> string = function
  | `Text -> "Text"
  | `Keyword -> "Keyword"
  | `Int -> "Int"
  | `Double -> "Double"
  | `Bool -> "Bool"
  | `Datetime -> "Datetime"
  | `Keyword_list -> "KeywordList"

let _search_attribute_text : string -> string T.Search_attribute.key =
  T.Search_attribute.text

let _search_attribute_keyword : string -> string T.Search_attribute.key =
  T.Search_attribute.keyword

let _search_attribute_int64 : string -> int64 T.Search_attribute.key =
  T.Search_attribute.int64

let _search_attribute_double : string -> float T.Search_attribute.key =
  T.Search_attribute.double

let _search_attribute_bool : string -> bool T.Search_attribute.key =
  T.Search_attribute.bool

let _search_attribute_datetime : string -> T.Time.t T.Search_attribute.key =
  T.Search_attribute.datetime

let _search_attribute_keyword_list :
    string -> string list T.Search_attribute.key =
  T.Search_attribute.keyword_list

let _search_attribute_name : 'value. 'value T.Search_attribute.key -> string =
  T.Search_attribute.name

let _search_attribute_kind :
    'value. 'value T.Search_attribute.key -> T.Search_attribute.kind =
  T.Search_attribute.kind

let _search_attribute_set :
    'value. 'value T.Search_attribute.key -> 'value -> T.Search_attribute.update =
  T.Search_attribute.set

let _search_attribute_unset :
    'value. 'value T.Search_attribute.key -> T.Search_attribute.update =
  T.Search_attribute.unset

let _search_attribute_encode :
    T.Search_attribute.update list ->
    ((string * T.Payload.t) list, T.Error.t) result =
  T.Search_attribute.encode

let _search_attribute_decode :
    'value.
    'value T.Search_attribute.key ->
    (string * T.Payload.t) list ->
    ('value option, T.Error.t) result =
  T.Search_attribute.decode

(* In-process, time-skipping workflow test environment. *)
let _testing_workflow :
    'input 'output.
    ?signals:T.Signal.Handler.t list ->
    ?queries:T.Query.Handler.t list ->
    ?updates:T.Update.Handler.t list ->
    ('input, 'output) T.Workflow.t -> T.Testing.registered_workflow =
  T.Testing.workflow

let _testing_mock_workflow :
    'input 'output.
    ?signals:T.Signal.Handler.t list ->
    ?queries:T.Query.Handler.t list ->
    ?updates:T.Update.Handler.t list ->
    ('input, 'output) T.Workflow.t ->
    ('input -> ('output, T.Error.t) result) ->
    T.Testing.registered_workflow =
  T.Testing.mock_workflow

let _testing_activity :
    'input 'output.
    ?durations:T.Duration.t list ->
    ('input, 'output) T.Activity.t ->
    T.Testing.registered_activity =
  T.Testing.activity

let _testing_mock_activity :
    'input 'output.
    ?durations:T.Duration.t list ->
    ('input, 'output) T.Activity.t ->
    ('input -> ('output, T.Error.t) result) ->
    T.Testing.registered_activity =
  T.Testing.mock_activity

let _testing_mock_async_activity :
    'input 'output.
    ?durations:T.Duration.t list ->
    ('input, 'output) T.Activity.t ->
    ('output T.Activity.async_context -> 'input -> 'output T.Activity.async_result) ->
    T.Testing.registered_activity =
  T.Testing.mock_async_activity

(* The task-failure modes are matched exhaustively so a renamed or added
   mode breaks the consumer build. *)
let _testing_workflow_task_failure : T.Testing.workflow_task_failure -> string =
  function
  | `Fail_run -> "fail_run"
  | `Retry -> "retry"

let _testing_create :
    ?namespace:string ->
    ?task_queue:string ->
    ?start_time:T.Time.t ->
    ?max_activity_attempts:int ->
    ?workflow_task_failure:T.Testing.workflow_task_failure ->
    workflows:T.Testing.registered_workflow list ->
    activities:T.Testing.registered_activity list ->
    unit -> (T.Testing.t, T.Error.t) result =
  T.Testing.create

let _testing_shutdown : T.Testing.t -> unit = T.Testing.shutdown
let _testing_now : T.Testing.t -> T.Time.t = T.Testing.now

let _testing_skip : T.Testing.t -> T.Duration.t -> (unit, T.Error.t) result =
  T.Testing.skip

let _testing_start :
    'input 'output.
    ?id:string ->
    ?memo:(string * T.Payload.t) list ->
    ?search_attributes:(string * T.Payload.t) list ->
    ?id_conflict_policy:T.Client.id_conflict_policy ->
    ?id_reuse_policy:T.Client.id_reuse_policy ->
    ?execution_timeout:T.Duration.t ->
    ?run_timeout:T.Duration.t ->
    ?task_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    T.Testing.t ->
    ('input, 'output) T.Workflow.t ->
    'input -> (('input, 'output) T.Testing.handle, T.Error.t) result =
  T.Testing.start

let _testing_result :
    'input 'output.
    ?timeout:T.Duration.t ->
    ('input, 'output) T.Testing.handle -> ('output, T.Error.t) result =
  T.Testing.result

let _testing_execute :
    'input 'output.
    ?id:string ->
    ?memo:(string * T.Payload.t) list ->
    ?search_attributes:(string * T.Payload.t) list ->
    ?id_conflict_policy:T.Client.id_conflict_policy ->
    ?id_reuse_policy:T.Client.id_reuse_policy ->
    ?execution_timeout:T.Duration.t ->
    ?run_timeout:T.Duration.t ->
    ?task_timeout:T.Duration.t ->
    ?retry_policy:T.Retry_policy.t ->
    ?timeout:T.Duration.t ->
    T.Testing.t ->
    ('input, 'output) T.Workflow.t -> 'input -> ('output, T.Error.t) result =
  T.Testing.execute

let _testing_signal :
    'input 'output 'signal.
    ('input, 'output) T.Testing.handle ->
    'signal T.Signal.t -> 'signal -> (unit, T.Error.t) result =
  T.Testing.signal

let _testing_query :
    'input 'output 'query.
    ('input, 'output) T.Testing.handle ->
    'query T.Query.t -> ('query, T.Error.t) result =
  T.Testing.query

let _testing_query_with_input :
    'input 'output 'query_input 'query.
    ('input, 'output) T.Testing.handle ->
    ('query_input, 'query) T.Query.typed ->
    'query_input -> ('query, T.Error.t) result =
  T.Testing.query_with_input

let _testing_update :
    'input 'output 'update_input 'update_output.
    ?timeout:T.Duration.t ->
    ('input, 'output) T.Testing.handle ->
    ('update_input, 'update_output) T.Update.t ->
    'update_input -> ('update_output, T.Error.t) result =
  T.Testing.update

let _testing_cancel :
    'input 'output.
    ('input, 'output) T.Testing.handle -> (unit, T.Error.t) result =
  T.Testing.cancel

let _testing_workflow_id : 'input 'output. ('input, 'output) T.Testing.handle -> string =
  T.Testing.workflow_id

let _testing_run_id : 'input 'output. ('input, 'output) T.Testing.handle -> string =
  T.Testing.run_id

let _testing_started : 'input 'output. ('input, 'output) T.Testing.handle -> bool =
  T.Testing.started

let _testing_task_failure :
    'input 'output. ('input, 'output) T.Testing.handle -> T.Error.t option =
  T.Testing.workflow_task_failure

let _testing_retry_workflow_tasks : T.Testing.t -> (unit, T.Error.t) result =
  T.Testing.retry_workflow_tasks

let _testing_memo :
    'input 'output. ('input, 'output) T.Testing.handle -> (string * T.Payload.t) list =
  T.Testing.memo

let _testing_search_attributes :
    'input 'output. ('input, 'output) T.Testing.handle -> (string * T.Payload.t) list =
  T.Testing.search_attributes

(* Offline history replay against registered workflow definitions. The
   failure match names every constructor so a removed or renamed verdict
   breaks the consumer build. *)
let _replay_workflow :
    'input 'output.
    ?signals:T.Signal.Handler.t list ->
    ?queries:T.Query.Handler.t list ->
    ?updates:T.Update.Handler.t list ->
    ('input, 'output) T.Workflow.t -> T.Replay.registered_workflow =
  T.Replay.workflow

let _replay_history_max_bytes : int = T.Replay.History.max_bytes

let _replay_history_of_protobuf :
    workflow_id:string -> string -> (T.Replay.History.t, T.Error.t) result =
  T.Replay.History.of_protobuf

let _replay_history_workflow_id : T.Replay.History.t -> string =
  T.Replay.History.workflow_id

let _replay_failure_message : T.Replay.failure -> string =
  T.Replay.failure_message

let _replay_failure_kind : T.Replay.failure -> string = function
  | T.Replay.Nondeterminism
      {
        run_id = (_ : string);
        message = (_ : string);
        mismatch =
          {
            T.Replay.workflow_id = (_ : string);
            workflow_type = (_ : string option);
            event_id = (_ : int64 option);
            event_type = (_ : string option);
            command = (_ : string option);
            reason = (_ : string);
          };
      } ->
      "nondeterminism"
  | T.Replay.Workflow_task_failed
      { run_id = (_ : string option); message = (_ : string) } ->
      "workflow_task_failed"
  | T.Replay.Invalid_history { message = (_ : string) } -> "invalid_history"
  | T.Replay.Unsupported_history { message = (_ : string) } ->
      "unsupported_history"
  | T.Replay.Replay_error (_ : T.Error.t) -> "replay_error"

let _replay :
    ?namespace:string ->
    ?task_queue:string ->
    workflows:T.Replay.registered_workflow list ->
    T.Replay.History.t -> (unit, T.Replay.failure) result =
  T.Replay.replay

let _replay_all :
    ?namespace:string ->
    ?task_queue:string ->
    workflows:T.Replay.registered_workflow list ->
    T.Replay.History.t list ->
    (T.Replay.History.t * (unit, T.Replay.failure) result) list =
  T.Replay.replay_all
