(** The public error shares an abstract, immutable value with the runtime.
    Only the public view and payload types cross the application boundary. *)
type category =
  [ `Activity
  | `Bridge
  | `Cancelled
  | `Child_workflow
  | `Codec
  | `Defect
  | `Nexus
  | `Terminated
  | `Timeout
  | `Update
  | `Workflow ]

type view = {
  category : category;
  message : string;
  non_retryable : bool;
  details : Payload.t list;
  error_type : string option;
}

type timeout_type =
  [ `Start_to_close | `Schedule_to_start | `Schedule_to_close | `Heartbeat | `Unspecified ]

type origin =
  [ `Application | `Timeout of timeout_type | `Server | `Cancelled | `Terminated | `Other ]

(** Sharing the abstract value preserves a received failure through result
    and future adapters without exposing its private representation. *)
type t = Temporal_base.Error.t

(** The base constructor snapshots each payload and its accessors return
    fresh copies. These record conversions need no second copy of the data. *)
let base_detail (payload : Payload.t) : Temporal_base.Payload.t =
  { metadata = payload.metadata; data = payload.data }

(** Converts a detached detail returned by the base error. *)
let public_detail (payload : Temporal_base.Payload.t) : Payload.t =
  { metadata = payload.metadata; data = payload.data }

(** A fresh error carries no received failure, even if all the fields came
    from an earlier view. *)
let make ?non_retryable ?error_type ?details ?origin ?last_heartbeat_details
    ~category ~message () =
  Temporal_base.Error.make ?non_retryable ?error_type
    ?details:(Option.map (List.map base_detail) details) ?origin
    ?last_heartbeat_details:(Option.map (List.map base_detail) last_heartbeat_details)
    ~category ~message ()

(** Projects the stable application-facing fields, leaving the original
    failure available for an explicit [forward]. *)
let view error =
  let fields = Temporal_base.Error.view error in
  {
    category = fields.category;
    message = fields.message;
    non_retryable = fields.non_retryable;
    details = List.map public_detail fields.details;
    error_type = fields.error_type;
  }

let forward = Temporal_base.Error.forward

(** Snapshot only the replacement payloads chosen by the caller. *)
let forward_filtered ?error_type ?details ~message error =
  Temporal_base.Error.forward_filtered ?error_type
    ?details:(Option.map (List.map base_detail) details) ~message error

let kind = Temporal_base.Error.kind
let message = Temporal_base.Error.message
let error_type = Temporal_base.Error.error_type
let origin = Temporal_base.Error.origin

(** Preserve the start cause across the public boundary without exposing
    the runtime's error representation. *)
let is_child_workflow_already_started =
  Temporal_base.Error.is_child_workflow_already_started

(** Explicit opt-in for workflow callers expecting an untyped rejection. *)
let untyped_child_start_conflict = Temporal_base.Error.untyped_child_start_conflict

(** Check the received shape before decoding the view's combined details. *)
let is_direct_application_failure = Temporal_base.Error.is_direct_application_failure

(** Expose the leaf message only for the same direct operation failures. *)
let direct_application_message = Temporal_base.Error.direct_application_message

let timeout_type = Temporal_base.Error.timeout_type

(** Returns detached heartbeat payloads, separate from application details. *)
let last_heartbeat_details error =
  List.map public_detail (Temporal_base.Error.last_heartbeat_details error)

let codec = Temporal_base.Error.codec
let defect = Temporal_base.Error.defect
