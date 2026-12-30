(** Broad categories describing what failed. They are less specific than
    individual Temporal failure messages, so the SDK can add diagnostic detail
    without breaking existing OCaml pattern matches. *)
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

(** Fields application code may inspect. [details] keeps any additional raw
    Temporal payloads for application-specific decoding. [non_retryable]
    records whether Temporal should avoid retrying the failure. [error_type] is
    the application-defined Temporal failure type ([ApplicationFailureInfo.type]
    on the wire), or [None] when the error carries no explicit type. *)
type view = {
  category : category;
  message : string;
  non_retryable : bool;
  details : Payload.t list;
  error_type : string option;
}

(** Which Temporal timeout expired; mirrors the public [Error.timeout_type]. *)
type timeout_type =
  [ `Start_to_close | `Schedule_to_start | `Schedule_to_close | `Heartbeat | `Unspecified ]

(** Where a failure received from Temporal originated; mirrors the public
    [Error.origin]. *)
type origin =
  [ `Application | `Timeout of timeout_type | `Server | `Cancelled | `Terminated | `Other ]

(** An abstract structured error. Expected Temporal failures travel as this
    type inside [result], never as control-flow exceptions. *)
type t

(** Constructs an error at a subsystem boundary. Details default to none and
    failures remain retryable unless the caller explicitly says otherwise.
    [error_type] defaults to absent; an empty string is normalized to absent.
    Raises [Invalid_argument] when [error_type] is not valid UTF-8, contains an
    ASCII control character, or exceeds {!max_error_type_bytes} once
    JSON-escaped (a double quote or backslash counts twice), because such a
    value could never cross the Core bridge and indicates a programming error. *)
val make :
  ?non_retryable:bool ->
  ?error_type:string ->
  ?details:Payload.t list ->
  ?origin:origin ->
  ?last_heartbeat_details:Payload.t list ->
  category:category ->
  message:string ->
  unit ->
  t

(** Construct the non-retryable child start rejection for a workflow ID
    conflict. Only use this for the explicit already-exists cause. *)
val child_workflow_already_started : message:string -> t

(** Recognize the local rejection before a new failure wraps it. *)
val is_child_workflow_already_started : t -> bool

(** Replace a genuine child ID conflict for untyped workflow completion. *)
val untyped_child_start_conflict : message:string -> t -> t

(** Message selected by [untyped_child_start_conflict], if any. *)
val untyped_child_start_message : t -> string option

(** Opaque failure snapshots defined by the runtime. Constructors must
    retain only owned, immutable data, never a live activation or execution. *)
type received_failure = ..

(** Attach the failure underlying an activity or child resolution without
    selecting it for forwarding. Supply the leaf's [direct_application_message]
    only for a matching operation wrapper around a single application leaf. *)
val with_failure : ?direct_application_message:string -> received_failure -> t -> t

(** The application leaf's own message, before diagnostic formatting. *)
val direct_application_message : t -> string option

(** True when the view still describes that direct application failure. *)
val is_direct_application_failure : t -> bool

(** Selects a received failure for terminal workflow failure, idempotently.
    Errors made locally are unchanged. *)
val forward : t -> t

(** Select the received wrappers but replace diagnostics in the local view
    and when building the terminal workflow failure. *)
val forward_filtered :
  ?error_type:string -> ?details:Payload.t list -> message:string -> t -> t

(** Only the adapter owning a snapshot may encode it. In filtered mode
    rebuild the wrapper chain with the replacement diagnostic fields. *)
val forwarded_failure : t -> (received_failure * [ `Original | `Filtered ]) option

(** Returns all fields that application code may inspect. Detail payloads are
    copied, so mutating bytes in the returned view cannot change the error or a
    later view. *)
val view : t -> view

(** Returns a lowercase wire/log label for the error category. *)
val kind : t -> string

(** Returns the explicit application error type, if any. *)
val error_type : t -> string option

(** Returns where a failure received from Temporal originated, or [None] for
    an error the SDK or application created (#1143). *)
val origin : t -> origin option

(** Returns the timeout of a [`Timeout] origin, or [None]. *)
val timeout_type : t -> timeout_type option

(** Returns the heartbeat details recorded with a timeout or reset, kept
    apart from [details]; copied as for [view]. *)
val last_heartbeat_details : t -> Payload.t list

(** Returns the Temporal [ApplicationFailureInfo.type] emitted for this error:
    the explicit [error_type] when present, otherwise {!kind}. Keeping the
    category fallback preserves the wire type of errors that never set a type. *)
val application_failure_type : t -> string

(** Largest accepted [error_type] in bytes. It equals the bridge's protocol
    string limit, so an accepted type always fits in a Core completion. *)
val max_error_type_bytes : int

(** Applies {!make}'s [error_type] rules: [None] and [""] give [None], a valid
    type is returned unchanged, and an invalid one raises [Invalid_argument].
    Shared so the public error layer accepts exactly what this layer does. *)
val normalize_error_type : string option -> string option

(** Returns the human-readable diagnostic without discarding structure. *)
val message : t -> string

(** Constructs a retryable serialization or payload-validation failure. *)
val codec : message:string -> t

(** Creates a non-retryable error for an SDK bug or violated API requirement. *)
val defect : message:string -> t
