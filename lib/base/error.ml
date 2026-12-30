(** Lists the broad error categories exposed by the public SDK. Keep it in sync
    with the public interface and with conversions from Temporal failures. *)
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


(** Which Temporal timeout expired; see the public interface. *)
type timeout_type =
  [ `Start_to_close | `Schedule_to_start | `Schedule_to_close | `Heartbeat | `Unspecified ]

(** Where a failure received from Temporal originated; see the public
    interface. *)
type origin =
  [ `Application | `Timeout of timeout_type | `Server | `Cancelled | `Terminated | `Other ]

(** The runtime owns the representations of received failures. Keeping their
    constructors there lets the base library remain independent of the wire
    protocol and lets the test environment model a wrapper without inventing
    history event IDs. *)
type received_failure = ..

(** Only an explicit forwarding request selects the retained failure. Reconstructing
    an error with [make], even from a received view, starts fresh. *)
type forwarding =
  | Local
  | Child_workflow_already_started of [ `Default | `Untyped ]
  | Received of received_failure
  | Forward of received_failure * [ `Original | `Filtered ]

(** The public facts and private provenance of one immutable error. *)
type t = {
  fields : view;
  origin : origin option;
  direct_application_message : string option;
  last_heartbeat_details : Payload.t list;
  forwarding : forwarding;
}

(** Copies one detail payload so [make] never aliases a caller's mutable
    [bytes] buffer. *)
let copy_detail (payload : Payload.t) : Payload.t =
  {
    Payload.metadata = List.map (fun (key, value) -> (key, value)) payload.metadata;
    data = Bytes.copy payload.data;
  }

(** Matches the Rust bridge's [MAX_STRING_BYTES]; see [error.mli]. *)
let max_error_type_bytes = 65_536

(** Counts the characters [value] occupies once JSON-escaped by the bridge
    transport, whose string limit is measured on that encoded form: a double
    quote or a backslash takes two characters; every other byte of an accepted
    type (control characters are rejected first) takes one. *)
let encoded_error_type_length value =
  String.fold_left
    (fun length character ->
      match character with '"' | '\\' -> length + 2 | _ -> length + 1)
    0 value

(** Normalizes an optional application error type. Empty means "no type" so
    that callers forwarding a possibly-empty wire value need no special case.
    Invalid text is rejected eagerly: deferring the check to the transport
    boundary would turn a construction mistake into an unrelated completion
    failure far from its source. Control characters are rejected because a
    type is an identifier and because each would expand to a six-character
    JSON escape, so a type within the byte limit could still exceed the
    transport's encoded string limit. *)
let normalize_error_type = function
  | None | Some "" -> None
  | Some value ->
      if not (String.is_valid_utf_8 value) then
        invalid_arg "Error.make: error_type is not valid UTF-8"
      else if String.exists (fun c -> Char.code c < 0x20 || Char.code c = 0x7f) value
      then invalid_arg "Error.make: error_type contains a control character"
      else if encoded_error_type_length value > max_error_type_bytes then
        invalid_arg "Error.make: error_type exceeds 65536 encoded characters"
      else Some value

(** Creates an error with the common defaults: retryable, untyped and without
    details. Detail payloads are deep-copied so later mutation of a caller's
    [bytes] cannot change an error already retained by the SDK. *)
let make ?(non_retryable = false) ?error_type ?(details = []) ?origin
    ?(last_heartbeat_details = []) ~category ~message () =
  {
    fields =
      {
        category;
        message;
        non_retryable;
        details = List.map copy_detail details;
        error_type = normalize_error_type error_type;
      };
    origin;
    direct_application_message = None;
    last_heartbeat_details = List.map copy_detail last_heartbeat_details;
    forwarding = Local;
  }

(** A rejected start has no execution failure to forward. Keep the specific
    rejection local while preserving the usual child error on the wire. *)
let child_workflow_already_started ~message =
  let error = make ~category:`Child_workflow ~non_retryable:true ~message () in
  { error with forwarding = Child_workflow_already_started `Default }

(** Only the start resolution establishes the cause. The same diagnostic
    in an application error or a subsequent child failure is insufficient. *)
let is_child_workflow_already_started error =
  match error.forwarding with
  | Child_workflow_already_started _ -> true
  | Local | Received _ | Forward _ -> false

(** A start rejection has no received failure. Construct a new diagnostic
    for the caller, discarding the ID and the local non-retryable flag. *)
let untyped_child_start_conflict ~message error =
  if is_child_workflow_already_started error then
    let safe = make ~category:`Child_workflow ~message () in
    { safe with forwarding = Child_workflow_already_started `Untyped }
  else error

(** Only workflow completion converts this marker to absent failure info. *)
let untyped_child_start_message error =
  match error.forwarding with
  | Child_workflow_already_started `Untyped -> Some error.fields.message
  | _ -> None

(** Record the shape alongside the snapshot. Neither a local error with
    the same origin nor a filtered replacement proves where its details
    came from. A parent must opt in again to forward the new wrapper. *)
let with_failure ?direct_application_message failure error =
  { error with direct_application_message; forwarding = Received failure }

(** Keep the original text separate from the formatted wrapper diagnostic. *)
let direct_application_message error = error.direct_application_message

(** An empty application message still identifies a direct failure. *)
let is_direct_application_failure error = Option.is_some error.direct_application_message

(** Selects the original failure for a terminal workflow failure only. *)
let forward error =
  match error.forwarding with
  | Received failure -> { error with forwarding = Forward (failure, `Original) }
  | Local | Child_workflow_already_started _ | Forward _ -> error

(** Converts a category to the lowercase name used in logs and metrics. *)
let kind error =
  match error.fields.category with
  | `Activity -> "activity"
  | `Bridge -> "bridge"
  | `Cancelled -> "cancelled"
  | `Child_workflow -> "child_workflow"
  | `Codec -> "codec"
  | `Defect -> "defect"
  | `Nexus -> "nexus"
  | `Terminated -> "terminated"
  | `Timeout -> "timeout"
  | `Update -> "update"
  | `Workflow -> "workflow"

(** Replace diagnostics immediately, including those visible to local callers.
    The runtime needs the snapshot for wrapper IDs and independent retry states.
    Calling [forward] later cannot undo filtering. *)
let forward_filtered ?error_type ?(details = []) ~message error =
  match error.forwarding with
  | Local | Child_workflow_already_started _ -> error
  | Received failure | Forward (failure, _) ->
      let error_type, details =
        match error.origin with
        | Some `Application ->
            let name = Option.value (normalize_error_type error_type) ~default:(kind error) in
            Some name, details
        | _ -> None, []
      in
      let safe =
        make ?error_type ~details ~category:error.fields.category
          ~non_retryable:error.fields.non_retryable ?origin:error.origin ~message ()
      in
      { safe with forwarding = Forward (failure, `Filtered) }

(** Exposes a selected snapshot only to the runtime that owns it. *)
let forwarded_failure error =
  match error.forwarding with
  | Forward (failure, mode) -> Some (failure, mode)
  | Local | Child_workflow_already_started _ | Received _ -> None

(** Returns a detached public view. Detail bytes stay mutable for application
    decoders, so copy them before crossing the abstract error boundary rather
    than allowing one inspection to mutate the retained error. *)
let view { fields; _ } = { fields with details = List.map copy_detail fields.details }

(** Provides the common field access and constructors used throughout the SDK. *)
let message error = error.fields.message
let error_type error = error.fields.error_type

(** Return the received-failure facts; detail bytes are copied as for
    [view]. *)
let origin error = error.origin
let timeout_type error =
  match error.origin with Some (`Timeout timeout) -> Some timeout | Some _ | None -> None
let last_heartbeat_details error = List.map copy_detail error.last_heartbeat_details

(** Falls back to the category label so untyped errors keep the wire type they
    had before explicit types existed. *)
let application_failure_type error =
  match error.fields.error_type with Some value -> value | None -> kind error

let codec ~message = make ~category:`Codec ~message ()
let defect ~message = make ~non_retryable:true ~category:`Defect ~message ()
