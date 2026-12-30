(** The checked, pure-OCaml half of the workflow activation boundary.

    Rust owns Core's protobuf and network machinery. This module intentionally
    stays below the supervisor: it validates a semantic activation, converts its
    payloads into the deterministic runtime representation, runs an existing
    [Execution.t], and converts only exactly representable commands back to the
    semantic protocol. In particular, it never invents activity timeouts, task
    queues, or child-workflow options that are absent from the semantic
    protocol merely to make a command fit an older protocol shape. *)

module Protocol = Temporal_protocol.Workflow_protocol
module Failure_diagnostic = Temporal_protocol.Failure_diagnostic
module Encoded_completion = Temporal_protocol.Encoded_workflow_completion

(** See the interface. The wrapper is the single place the adapter invokes
    the completion encoder, so live codec attribution counts every pass. *)
let encode_completion completion =
  Temporal_base.Observability.debug_timed
    ~src:Temporal_base.Observability.Source.bridge
    ~operation:"workflow_completion_encode" (fun () ->
      Encoded_completion.encode completion)

(** Result-bind notation keeps every boundary conversion on the typed error
    path; no protocol or runtime input is handled with an exception. *)
let ( let* ) = Result.bind

type error = { code : string; path : string; message : string }
(** Translation errors are immutable and contain no payload bytes. The private
    representation lets us change internal constructors without changing the
    diagnostics consumed by a worker loop. *)

(** Publicly safe projection of [error]. Keeping this record separate from the
    private error value prevents callers from depending on internal
    construction details while allowing stable logging and assertions. *)
type error_view = { code : string; path : string; message : string }

type initialization = {
  workflow_id : string;
  workflow_type : string;
  arguments : Protocol.payload list;
  randomness_seed : string;
  attempt : int;
  context : Protocol.initialize_context option;
}
(** Initialization data retained while the runtime uses a smaller start marker.
*)

type cache_removal = { message : string; reason : Protocol.eviction_reason }
(** Cache-removal facts retained next to the runtime eviction marker. *)

type translated_activation = {
  run_id : string;
  timestamp : Protocol.timestamp option;
  is_replaying : bool;
  history_length : int64;
  metadata : Protocol.activation_metadata option;
  initialization : initialization option;
  cancellation_reason : string option;
  cache_removal : cache_removal option;
  jobs : Activation.job list;
  source : Protocol.activation;
}
(** A protocol activation after its jobs have been converted to runtime jobs.
    [source] is the validated activation the record was built from; it is kept
    by reference (no copy) so [activate_translated] can check query answers
    against it without translating or validating the activation again. *)

type encoded_completion = {
  completion : Protocol.completion;
  encoded : Encoded_completion.t;
}
(** A checked completion together with the canonical bytes its single encoder
    pass produced. [completion] still aliases payload buffers owned by the
    execution; [encoded] is an immutable snapshot and is what a worker submits
    and retains. *)

(** Copies a translation error into its stable public diagnostic shape. *)
let error_view (error : error) : error_view =
  { code = error.code; path = error.path; message = error.message }

(** Creates one bounded diagnostic. Callers pass only constant or already
    validated descriptions; source payload bytes never enter the message. *)
let make_error code path message : error = { code; path; message }

(** Errors caused by a malformed value constructed by the caller or decoded by a
    peer. The protocol validator supplies the same code for JSON failures. *)
let invalid path message = make_error "invalid_message" path message

(** Converts the protocol module's privacy-safe diagnostic without exposing any
    of its internal error representation. *)
let protocol_error error =
  let view = Protocol.error_view error in
  make_error view.code view.path view.message

(** Keeps sequence conversion explicit. Core uses an unsigned 32-bit sequence
    number while the OCaml runtime uses [int64] to avoid platform narrowing. *)
let validate_sequence path sequence : (unit, error) result =
  if Int64.compare sequence 0L < 0 then
    Error (invalid path "sequence number must not be negative")
  else if Int64.compare sequence 4_294_967_295L > 0 then
    Error (invalid path "sequence number is outside unsigned 32-bit range")
  else Ok ()

(** Identifiers in runtime commands are checked here as well as by the protocol
    encoder, because callers may invoke [command_to_protocol] directly without
    first constructing a completion. *)
let validate_identifier path value : (unit, error) result =
  if String.length value = 0 then
    Error (invalid path "identifier must not be empty")
  else if String.contains value '\000' then
    Error (invalid path "identifier must not contain NUL")
  else if String.length value > 65_536 then
    Error (invalid path "identifier exceeds 65536 bytes")
  else if not (Temporal_base.Codec.valid_utf_8 value) then
    Error (invalid path "identifier must be valid UTF-8")
  else Ok ()

(** Validates an outbound payload metadata key against the bridge protocol's
    own rule: non-empty, valid UTF-8 and at most 65536 bytes. Unlike a
    Temporal identifier, a key may contain NUL, because the inbound
    conversion carries keys written by other SDKs unchanged (#1048) and such
    a payload must be returnable, heartbeated or reused without rejection. *)
let validate_metadata_key path value : (unit, error) result =
  if String.length value = 0 then
    Error (invalid path "metadata key must not be empty")
  else if String.length value > 65_536 then
    Error (invalid path "metadata key exceeds 65536 bytes")
  else if not (Temporal_base.Codec.valid_utf_8 value) then
    Error (invalid path "metadata key must be valid UTF-8")
  else Ok ()

(** Validates a bounded text field whose empty value is meaningful.  Signal
    identities are supplied by Core as text but are not Temporal identifiers;
    keeping this check local to the runtime prevents malformed bytes assembled
    by an OCaml caller from being retained in a runtime job if the protocol
    encoder is ever bypassed or extended. *)
let validate_bounded_text path value : (unit, error) result =
  if String.length value > 65_536 then
    Error (invalid path "text exceeds 65536 bytes")
  else if String.contains value '\000' then
    Error (invalid path "text must not contain NUL")
  else if not (Temporal_base.Codec.valid_utf_8 value) then
    Error (invalid path "text must be valid UTF-8")
  else Ok ()

(** Applies the stricter text contract used for cancellation reasons.  Reasons
    are stored in Temporal history, so accepting malformed or empty text here
    would make replay and the Rust boundary disagree about one command. *)
let validate_cancellation_reason path value : (unit, error) result =
  if String.length value = 0 then
    Error (invalid path "reason must not be empty")
  else if String.contains value '\000' then
    Error (invalid path "reason must not contain NUL")
  else if String.length value > 65_536 then
    Error (invalid path "reason exceeds 65536 bytes")
  else if not (Temporal_base.Codec.valid_utf_8 value) then
    Error (invalid path "reason must be valid UTF-8")
  else Ok ()

(** Bounds human-readable failure diagnostics before they are copied into
    protocol string fields. Runtime errors can include application text or
    server-supplied identifiers that were valid by themselves; this helper keeps
    the combined message within the protocol encoder's 65,536-byte string limit
    without splitting a UTF-8 code point. *)
let bounded_protocol_message value =
  let maximum = 65_536 in
  let fallback = "invalid workflow failure diagnostic" in
  if not (Temporal_base.Codec.valid_utf_8 value) then fallback
  else if String.length value <= maximum then value
  else
    let rec prefix length =
      if length <= 0 then fallback
      else
        let candidate = String.sub value 0 length in
        if Temporal_base.Codec.valid_utf_8 candidate then candidate ^ "..."
        else prefix (length - 1)
    in
    prefix (maximum - 3)

(** Copies a protocol payload before retaining it in translated activation
    metadata. Protocol payload bodies and metadata values are mutable [bytes],
    so retaining the caller's record directly would let a later mutation alter
    replay inputs after validation. *)
let copy_protocol_payload (value : Protocol.payload) : Protocol.payload =
  Protocol.
    {
      metadata =
        List.map (fun (key, bytes) -> (key, Bytes.copy bytes)) value.metadata;
      data = Bytes.copy value.data;
    }

(** Copies payload lists while retaining their order. *)
let copy_payloads values = List.map copy_protocol_payload values

(** Deep-copies a protocol failure so errors and continuations never retain
    caller-owned payload bytes through encoded attributes, details, or causes. *)
let rec copy_failure (value : Protocol.failure) : Protocol.failure =
  let info =
    match value.info with
    | Protocol.Application ({ details; _ } as info) ->
        Protocol.Application { info with details = copy_payloads details }
    | Protocol.Canceled ({ details; _ } as info) ->
        Protocol.Canceled { info with details = copy_payloads details }
    | Protocol.Timeout_failure ({ last_heartbeat_details; _ } as info) ->
        Protocol.Timeout_failure
          { info with last_heartbeat_details = copy_payloads last_heartbeat_details }
    | Protocol.Reset_workflow { last_heartbeat_details } ->
        Protocol.Reset_workflow
          { last_heartbeat_details = copy_payloads last_heartbeat_details }
    | Protocol.Activity _ as info -> info
    | Protocol.Terminated _ as info -> info
    | Protocol.Child_workflow _ as info -> info
    | ( Protocol.Server _ | Protocol.Nexus_operation _ | Protocol.Nexus_handler _
      | Protocol.Absent ) as info ->
        info
  in
  Protocol.
    {
      value with
      encoded_attributes = Option.map copy_protocol_payload value.encoded_attributes;
      cause = Option.map copy_failure value.cause;
      info;
    }

(** Copies continuation metadata, including optional failure and completion
    payloads, before it is retained by the runtime execution. *)
let copy_continuation (value : Protocol.continuation) : Protocol.continuation =
  Protocol.
    {
      value with
      continued_failure = Option.map copy_failure value.continued_failure;
      last_completion_result = Option.map copy_payloads value.last_completion_result;
    }

(** Copies every payload-bearing part of initialization context. The remaining
    context fields, including the immutable retry policy, are immutable
    strings, options, integers, and small records, so a record copy is
    sufficient for them. *)
let copy_initialize_context (value : Protocol.initialize_context) =
  Protocol.
    {
      value with
      headers =
        List.map
          (fun (key, payload) -> (key, copy_protocol_payload payload))
          value.headers;
      memo = Option.map (List.map (fun (key, payload) ->
        (key, copy_protocol_payload payload))) value.memo;
      search_attributes = Option.map (List.map (fun (key, payload) ->
        (key, copy_protocol_payload payload))) value.search_attributes;
      continuation = Option.map copy_continuation value.continuation;
    }

(** Converts one protocol payload into the runtime payload type.

    Temporal payload metadata values are arbitrary bytes, and an OCaml
    [string] is a byte string, so every value is carried losslessly (#1048).
    Keys are copied as the protocol decoder accepted them: it has already
    bounded their length, and a key written by another SDK may legitimately
    contain bytes the outbound identifier rule forbids. Rejecting such a
    payload here would fail every workflow task of the run, because the same
    immutable history is replayed on each retry, so inbound conversion never
    fails. *)
let runtime_payload _path (value : Protocol.payload) =
  let metadata =
    List.map (fun (key, bytes) -> (key, Bytes.to_string bytes)) value.metadata
  in
  Ok { Temporal_base.Payload.metadata; data = Bytes.copy value.data }

(** Converts a runtime payload back to the protocol's binary-safe payload.
    Copying both metadata bytes and the body makes ownership independent of the
    mutable [bytes] values held by workflow code. Keys keep the strict
    identifier rule for values the SDK sends; values may be any bytes, so a
    payload received from Temporal can be returned or forwarded unchanged. *)
let protocol_payload path (value : Temporal_base.Codec.payload) =
  let rec metadata_loop reversed = function
    | [] -> Ok (List.rev reversed)
    | (key, text) :: rest ->
        let* () = validate_metadata_key (path ^ ".metadata.key") key in
        metadata_loop ((key, Bytes.of_string text) :: reversed) rest
  in
  let* metadata = metadata_loop [] value.metadata in
  Ok { Protocol.metadata; data = Bytes.copy value.data }

(** Canonical payload used when Core reports a completed operation without a
    result. It is the same representation produced by [Codec.unit] and keeps the
    optional protocol field's [None] semantics deterministic. *)
let null_runtime_payload : Temporal_base.Codec.payload =
  {
    Temporal_base.Payload.metadata = [ ("encoding", "binary/null") ];
    data = Bytes.empty;
  }

(** Converts the argument list of a child-workflow or continue-as-new command
    into Core's repeated input payloads, validating each one. The public layer
    has already applied the codec-decided rule: a [Codec.unit] input is zero
    payloads, matching other SDKs, and any other input (an option's [None]
    included) is one payload (#1012). OCaml workflow starts decode [[]] back
    to the unit payload. Core compares only the workflow type when replaying
    these commands, so histories recorded under either rule still replay. *)
let protocol_input path input =
  let rec loop reversed = function
    | [] -> Ok (List.rev reversed)
    | payload :: rest ->
        let* payload = protocol_payload path payload in
        loop (payload :: reversed) rest
  in
  loop [] input

(** Recognizes the same canonical null marker after conversion to protocol
    payload bytes. *)
let is_null_protocol_payload (value : Protocol.payload) =
  Bytes.length value.data = 0
  &&
  match value.metadata with
  | [ ("encoding", bytes) ] -> Bytes.equal bytes (Bytes.of_string "binary/null")
  | _ -> false

(** An owned snapshot of the failure delivered by Core. The constructor
    stays private to this adapter, which copies mutable payloads both when
    retaining an activation result and when building a completion. *)
type Temporal_base.Error.received_failure += Native_failure of Protocol.failure

(** Converts one protocol failure to the broad typed error used by workflow
    futures. The error view retains the primary category, application and
    cancellation details, and the first application failure type (so
    OCaml code can branch on a business error type raised by an activity or
    child in any SDK). The failure's origin and its heartbeat details, kept
    apart from [details], are recorded too (#1143), while the protocol's
    richer recursive fields are included in its diagnostic. Only a failed
    activity or child result can be forwarded by the workflow. *)
let runtime_error_of_failure path ~category (failure : Protocol.failure) =
  let rec details_loop reversed = function
    | [] -> Ok (List.rev reversed)
    | payload :: rest ->
        let* payload = runtime_payload (path ^ ".details") payload in
        details_loop (payload :: reversed) rest
  in
  let* details = details_loop [] (Failure_diagnostic.failure_details failure) in
  let* last_heartbeat_details =
    details_loop [] (Failure_diagnostic.last_heartbeat_details failure)
  in
  let non_retryable = Protocol.failure_non_retryable failure in
  let error_type = Failure_diagnostic.application_failure_type failure in
  let error =
    Temporal_base.Error.make ~non_retryable ?error_type ~details
      ~origin:(Failure_diagnostic.failure_origin failure)
      ~last_heartbeat_details ~category
      ~message:(Failure_diagnostic.failure_diagnostic failure)
      ()
  in
  match category with
  | `Activity | `Child_workflow ->
      (* The origin skips wrappers and the view combines details from every
         cause. Check the operation and both layers on the original chain. *)
      let direct_application_message =
        match category, failure.info, failure.cause with
        | (`Activity, Protocol.Activity _,
           Some { info = Protocol.Application _; cause = None; message; _ })
        | (`Child_workflow, Protocol.Child_workflow _,
           Some { info = Protocol.Application _; cause = None; message; _ }) ->
            Some message
        | _ -> None
      in
      let snapshot = Native_failure (copy_failure failure) in
      Ok (Temporal_base.Error.with_failure ?direct_application_message snapshot error)
  | _ -> Ok error

(** Converts a protocol activity result while preserving the distinction between
    a successful empty result and a failure. *)
let runtime_activity_result path result =
  match result with
  | Protocol.Completed None -> Ok (Ok null_runtime_payload)
  | Protocol.Completed (Some payload) ->
      let* payload = runtime_payload (path ^ ".payload") payload in
      Ok (Ok payload)
  | Protocol.Failed failure ->
      let* error =
        runtime_error_of_failure (path ^ ".failure") ~category:`Activity failure
      in
      Ok (Error error)
  | Protocol.Cancelled failure ->
      let* error =
        runtime_error_of_failure (path ^ ".failure") ~category:`Cancelled
          failure
      in
      Ok (Error error)
  | Protocol.Backoff _ ->
      Error (invalid path "local activity backoff must be handled as a retry job")

(** Converts a Core retry delay to the runtime's millisecond timer unit. Core
    currently reports retry delays at millisecond precision, but rounding any
    future sub-millisecond value upward avoids firing the retry before Core's
    requested deadline. *)
let milliseconds_of_duration path (duration : Protocol.duration) =
  if Int64.compare duration.seconds 0L < 0 then
    Error (invalid path "duration must not be negative")
  else if duration.nanoseconds < 0 || duration.nanoseconds >= 1_000_000_000 then
    Error (invalid path "duration nanoseconds are outside protobuf range")
  else if Int64.compare duration.seconds (Int64.div Int64.max_int 1_000L) > 0 then
    Error (invalid path "duration exceeds runtime timer range")
  else
    let seconds_ms = Int64.mul duration.seconds 1_000L in
    let fractional_ms =
      Int64.of_int ((duration.nanoseconds + 999_999) / 1_000_000)
    in
    if Int64.compare seconds_ms (Int64.sub Int64.max_int fractional_ms) > 0 then
      Error (invalid path "duration exceeds runtime timer range")
    else Ok (Int64.add seconds_ms fractional_ms)

(** Converts the child-start acknowledgment. A successful run ID advances the
    per-sequence lifecycle without completing the child future; start failures
    become typed child/cancellation errors so no child remains indefinitely
    pending. *)
let runtime_child_workflow_start_result path result =
  match result with
  | Protocol.Child_start_succeeded run_id ->
      let* () = validate_identifier (path ^ ".run_id") run_id in
      Ok (Ok run_id)
  | Protocol.Child_start_failed { workflow_id; workflow_type; cause } ->
      (* Preserve the diagnostic for both causes. Only the explicit Core
         cause identifies an ID conflict, regardless of the ID or type text. *)
      let message cause =
        Printf.sprintf "child workflow start failed: id=%s type=%s cause=%s"
          workflow_id workflow_type cause
      in
      let error =
        match cause with
        | Protocol.Child_start_unspecified ->
            Temporal_base.Error.make ~non_retryable:true
              ~category:`Child_workflow ~message:(message "unspecified") ()
        | Child_start_workflow_already_exists ->
            Temporal_base.Error.child_workflow_already_started
              ~message:(message "workflow_already_exists")
      in
      Ok (Error error)
  | Protocol.Child_start_cancelled failure ->
      let* error =
        runtime_error_of_failure (path ^ ".failure") ~category:`Cancelled
          failure
      in
      Ok (Error error)

(** Converts the terminal child result while retaining the same null-payload
    convention as activity completion. *)
let runtime_child_workflow_result path result =
  match result with
  | Protocol.Child_completed None -> Ok (Ok null_runtime_payload)
  | Protocol.Child_completed (Some payload) ->
      let* payload = runtime_payload (path ^ ".payload") payload in
      Ok (Ok payload)
  | Protocol.Child_failed failure ->
      let* error =
        runtime_error_of_failure (path ^ ".failure") ~category:`Child_workflow
          failure
      in
      Ok (Error error)
  | Protocol.Child_cancelled failure ->
      let* error =
        runtime_error_of_failure (path ^ ".failure") ~category:`Cancelled
          failure
      in
      Ok (Error error)

(** Converts an external workflow acknowledgement. Core's absent failure is a
    successful delivery; a populated failure is returned as a typed workflow
    error so user code can decide whether to retry or compensate. *)
let runtime_external_workflow_result path result =
  match result with
  | Ok () -> Ok (Ok ())
  | Error failure ->
      let* error =
        runtime_error_of_failure (path ^ ".failure") ~category:`Workflow failure
      in
      Ok (Error error)

(** Operation families that may consume a Core sequence number. A child
    workflow intentionally has two entries—start acknowledgement and terminal
    result—while all other families must appear at most once per activation. *)
type sequence_kind =
  | Activity
  | Child_start
  | Child_result
  | External_signal
  | External_cancel
  | Timer

(** Converts an activation job and checks its sequence number before any
    mutable execution state is touched. The optional tuple fields retain
    initialization, cancellation, and eviction facts that the compact runtime
    job algebra cannot carry directly. *)
let runtime_job path = function
  | Protocol.Initialize_workflow
      {
        workflow_id;
        workflow_type;
        arguments;
        randomness_seed;
        attempt;
        context;
      } ->
      let* () = validate_identifier (path ^ ".workflow_id") workflow_id in
      let* () = validate_identifier (path ^ ".workflow_type") workflow_type in
      if attempt < 1 then
        Error (invalid (path ^ ".attempt") "attempt must be positive")
      else
        Ok
          ( Activation.Start_workflow,
            Some
              {
                workflow_id;
                workflow_type;
                arguments = List.map copy_protocol_payload arguments;
                randomness_seed;
                attempt;
                context = Option.map copy_initialize_context context;
              },
            None,
            None,
            None )
  | Protocol.Resolve_activity { seq; result } ->
      let* () = validate_sequence (path ^ ".seq") seq in
      begin match result with
      | Protocol.Backoff { attempt; backoff_duration; original_schedule_time } ->
          if Int64.compare attempt 0L <= 0 then
            Error (invalid (path ^ ".result.attempt") "local activity backoff attempt must be positive")
          else
            let* backoff_milliseconds =
              milliseconds_of_duration (path ^ ".result.backoff_duration") backoff_duration
            in
            Ok
              ( Activation.Resolve_local_activity_backoff
                  { seq; attempt; backoff_milliseconds; original_schedule_time },
                None, None, None, Some (Activity, seq) )
      | (Protocol.Completed _ | Protocol.Failed _ | Protocol.Cancelled _) as result ->
          let* result = runtime_activity_result (path ^ ".result") result in
          Ok
            ( Activation.Resolve_activity { seq; result }, None, None, None,
              Some (Activity, seq) )
      end
  | Protocol.Resolve_child_workflow_start { seq; result } ->
      let* () = validate_sequence (path ^ ".seq") seq in
      let* result =
        runtime_child_workflow_start_result (path ^ ".result") result
      in
      Ok
        ( Activation.Resolve_child_workflow_start { seq; result }, None, None,
          None, Some (Child_start, seq) )
  | Protocol.Resolve_child_workflow { seq; result } ->
      let* () = validate_sequence (path ^ ".seq") seq in
      let* result = runtime_child_workflow_result (path ^ ".result") result in
      Ok
        ( Activation.Resolve_child_workflow { seq; result }, None, None, None,
          Some (Child_result, seq) )
  | Protocol.Resolve_signal_external_workflow { seq; result } ->
      let* () = validate_sequence (path ^ ".seq") seq in
      let* result = runtime_external_workflow_result (path ^ ".result") result in
      Ok
        ( Activation.Resolve_signal_external_workflow { seq; result }, None, None,
          None, Some (External_signal, seq) )
  | Protocol.Resolve_request_cancel_external_workflow { seq; result } ->
      let* () = validate_sequence (path ^ ".seq") seq in
      let* result = runtime_external_workflow_result (path ^ ".result") result in
      Ok
        ( Activation.Resolve_request_cancel_external_workflow { seq; result }, None,
          None, None, Some (External_cancel, seq) )
  | Protocol.Query_workflow { query_id; query_type; arguments; headers } ->
      (* Query payloads are copied into runtime-owned values, retaining every
         repeated argument and sorted header. The public adapter may reject
         arguments later, but this layer never drops them silently. *)
      let* () = validate_identifier (path ^ ".query_id") query_id in
      let* () = validate_identifier (path ^ ".query_type") query_type in
      let rec payloads_loop index reversed = function
        | [] -> Ok (List.rev reversed)
        | payload :: rest ->
            let* payload =
              runtime_payload
                (Printf.sprintf "%s.arguments[%d]" path index)
                payload
            in
            payloads_loop (index + 1) (payload :: reversed) rest
      in
      let rec headers_loop reversed = function
        | [] -> Ok (List.rev reversed)
        | (key, payload) :: rest ->
            let* () = validate_identifier (path ^ ".headers.key") key in
            let* payload = runtime_payload (path ^ ".headers." ^ key) payload in
            headers_loop ((key, payload) :: reversed) rest
      in
      let* arguments = payloads_loop 0 [] arguments in
      let* headers = headers_loop [] headers in
      Ok (Activation.Query_workflow { query_id; query_type; arguments; headers }, None,
          None, None, None)
  | Protocol.Do_update
      {
        id;
        protocol_instance_id;
        name;
        input;
        headers;
        meta;
        run_validator;
      } ->
      let* () = validate_identifier (path ^ ".id") id in
      let* () =
        validate_identifier (path ^ ".protocol_instance_id") protocol_instance_id
      in
      let* () = validate_identifier (path ^ ".name") name in
      let* () = validate_identifier (path ^ ".meta.update_id") meta.update_id in
      let* () = validate_bounded_text (path ^ ".meta.identity") meta.identity in
      if not (String.equal id meta.update_id) then
        Error (invalid (path ^ ".meta.update_id") "must match update id")
      else
        let rec payloads_loop index reversed = function
          | [] -> Ok (List.rev reversed)
          | payload :: rest ->
              let* payload =
                runtime_payload
                  (Printf.sprintf "%s.input[%d]" path index)
                  payload
              in
              payloads_loop (index + 1) (payload :: reversed) rest
        in
        let rec headers_loop reversed = function
          | [] -> Ok (List.rev reversed)
          | (key, payload) :: rest ->
              let* () = validate_identifier (path ^ ".headers.key") key in
              let* payload = runtime_payload (path ^ ".headers." ^ key) payload in
              headers_loop ((key, payload) :: reversed) rest
        in
        let* input = payloads_loop 0 [] input in
        let* headers = headers_loop [] headers in
        Ok
          ( Activation.Do_update
              {
                id;
                protocol_instance_id;
                name;
                input;
                headers;
                identity = meta.identity;
                update_id = meta.update_id;
                run_validator;
              },
            None,
            None,
            None,
            None )
  | Protocol.Signal_workflow { signal_name; input; identity; headers } ->
      let* () = validate_identifier (path ^ ".signal_name") signal_name in
      let* () = validate_bounded_text (path ^ ".identity") identity in
      let rec payloads_loop index reversed = function
        | [] -> Ok (List.rev reversed)
        | payload :: rest ->
            let* payload =
              runtime_payload
                (Printf.sprintf "%s.input[%d]" path index)
                payload
            in
            payloads_loop (index + 1) (payload :: reversed) rest
      in
      let rec headers_loop reversed = function
        | [] -> Ok (List.rev reversed)
        | (key, payload) :: rest ->
            let* () = validate_identifier (path ^ ".headers.key") key in
            let* payload = runtime_payload (path ^ ".headers." ^ key) payload in
            headers_loop ((key, payload) :: reversed) rest
      in
      let* input = payloads_loop 0 [] input in
      let* headers = headers_loop [] headers in
      Ok
        ( Activation.Signal_workflow { signal_name; input; identity; headers },
          None,
          None,
          None,
          None )
  | Protocol.Notify_has_patch { patch_id } ->
      let* () = validate_identifier (path ^ ".patch_id") patch_id in
      Ok
        ( Activation.Notify_has_patch { patch_id },
          None,
          None,
          None,
          None )
  | Protocol.Update_random_seed { randomness_seed } ->
      Ok
        ( Activation.Update_random_seed { randomness_seed },
          None,
          None,
          None,
          None )
  | Protocol.Fire_timer { seq } ->
      let* () = validate_sequence (path ^ ".seq") seq in
      Ok
        (Activation.Fire_timer { seq }, None, None, None, Some (Timer, seq))
  | Protocol.Cancel_workflow { reason } ->
      Ok (Activation.Cancel_workflow, None, Some reason, None, None)
  | Protocol.Remove_from_cache { message; reason } ->
      Ok
        ( Activation.Remove_from_cache,
          None,
          None,
          Some { message; reason },
          None )

(** Validates one activation through the canonical semantic codec. This keeps
    direct OCaml construction subject to the same closed-object, payload-size,
    timestamp, and ordering rules as Rust input. It runs once per
    [translate_activation] call, and the worker translates each activation
    once. *)
let validate_activation value =
  match Protocol.encode_activation value with
  | Ok _ -> Ok ()
  | Error error -> Error (protocol_error error)

(** Translates the entire activation while preserving source order and all
    protocol metadata that the runtime's smaller algebra cannot carry. *)
let translate_activation (value : Protocol.activation) =
  let* () = validate_activation value in
  (* Core normally allocates one sequence namespace for all commands.  Child
     resolution is the deliberate exception: the same sequence appears once
     for the start acknowledgment and once for the terminal result.  Keep the
     accepted kinds per sequence so every other cross-kind collision remains a
     protocol error. *)
  let seen_sequences = Hashtbl.create (List.length value.jobs) in
  let initialization = ref None in
  let cancellation_reason = ref None in
  let cache_removal = ref None in
  let rec loop index reversed = function
    | [] ->
        Ok
          {
            run_id = value.run_id;
            timestamp = value.timestamp;
            is_replaying = value.is_replaying;
            history_length = value.history_length;
            metadata = value.metadata;
            initialization = !initialization;
            cancellation_reason = !cancellation_reason;
            cache_removal = !cache_removal;
            jobs = List.rev reversed;
            source = value;
          }
    | job :: rest ->
        let path = Printf.sprintf "$.jobs[%d]" index in
        let* runtime, init, cancel, eviction, sequence = runtime_job path job in
        let* () =
          match sequence with
          | None -> Ok ()
          | Some (kind, sequence) ->
              let previous =
                match Hashtbl.find_opt seen_sequences sequence with
                | None -> []
                | Some kinds -> kinds
              in
              let child_pair_allowed =
                match (kind, previous) with
                | Child_start, [ Child_result ]
                | Child_result, [ Child_start ] -> true
                | _ -> false
              in
              if previous <> [] && not child_pair_allowed then
                Error
                  (invalid (path ^ ".seq")
                     "duplicate activation sequence for a different operation")
              else if List.mem kind previous then
                Error
                  (invalid (path ^ ".seq")
                     "duplicate activation sequence for the same operation kind")
              else (
                Hashtbl.replace seen_sequences sequence (kind :: previous);
                Ok ())
        in
        begin match init with
        | None -> ()
        | Some value -> initialization := Some value
        end;
        begin match cancel with
        | None -> ()
        | Some value -> cancellation_reason := Some value
        end;
        begin match eviction with
        | None -> ()
        | Some value -> cache_removal := Some value
        end;
        loop (index + 1) (runtime :: reversed) rest
  in
  loop 0 [] value.jobs

(** Projects the checked translation to only its runtime jobs. *)
let activation_jobs value =
  Result.map (fun translated -> translated.jobs) (translate_activation value)

(** Converts milliseconds into the normalized nonnegative protocol duration
    without floating-point rounding. *)
let duration_of_milliseconds path milliseconds =
  if Int64.compare milliseconds 0L < 0 then
    Error (invalid path "timer duration must not be negative")
  else
    let seconds = Int64.div milliseconds 1_000L in
    let remainder = Int64.rem milliseconds 1_000L in
    let nanoseconds = Int64.to_int (Int64.mul remainder 1_000_000L) in
    Ok Protocol.{ seconds; nanoseconds }

(** Converts an optional runtime timeout without losing the distinction between
    an omitted policy and an exact zero duration. *)
let optional_duration_of_milliseconds path = function
  | None -> Ok None
  | Some milliseconds ->
      let* duration = duration_of_milliseconds path milliseconds in
      Ok (Some duration)

(** Maps the runtime cancellation policy to the checked semantic protocol. *)
let protocol_cancellation_type = function
  | Activation.Try_cancel -> Protocol.Try_cancel
  | Activation.Wait_cancellation_completed -> Protocol.Wait_cancellation_completed
  | Activation.Abandon -> Protocol.Abandon

(** Maps the runtime child policy to the semantic protocol without allowing the
    activity-only policy type to leak across the module boundary. *)
let protocol_child_cancellation_type = function
  | Activation.Child_try_cancel -> Protocol.Child_try_cancel
  | Activation.Child_wait_cancellation_completed ->
      Protocol.Child_wait_cancellation_completed
  | Activation.Child_abandon -> Protocol.Child_abandon
  | Activation.Child_wait_cancellation_requested ->
      Protocol.Child_wait_cancellation_requested

(** Converts the broad runtime error into the protocol's structured failure
    shape. Retryability remains explicit in the application-info variant, and
    its [type] is the error's explicit application type or, when absent, the
    category label, so untyped errors keep their historical wire type. Details
    are copied as binary-safe protocol payloads. [source] is the SDK-wide
    ["ocaml-temporal"] marker shared with activity failures. *)
let protocol_failure path (error : Temporal_base.Error.t) =
  let view = Temporal_base.Error.view error in
  let rec details_loop reversed = function
    | [] -> Ok (List.rev reversed)
    | payload :: rest ->
        let* payload = protocol_payload (path ^ ".details") payload in
        details_loop (payload :: reversed) rest
  in
  let* details = details_loop [] view.details in
  let failure_info =
    match view.category with
    | `Cancelled -> Protocol.Canceled { details; identity = "ocaml" }
    | _ ->
        Protocol.Application
          {
            type_name = Temporal_base.Error.application_failure_type error;
            non_retryable = view.non_retryable;
            details;
            category = Protocol.Application_category_unspecified;
            next_retry_delay = None;
          }
  in
  Ok
    Protocol.
      {
        message = bounded_protocol_message view.message;
        source = "ocaml-temporal";
        stack_trace = "";
        encoded_attributes = None;
        cause = None;
        info = failure_info;
      }

(** Rebuild only the structural wrappers. The replacement application
    diagnostic goes on the first application cause, never on each nested
    exception. The outer retry state and the leaf retry flag are independent.
    Keep operation identifiers because clients use them to identify failures. *)
let filtered_failure error received =
  let* safe = protocol_failure "$.command.failure" error in
  let rec rebuild (failure : Protocol.failure) =
    (* If the chain ends here, keep the replacement message on this
       wrapper without introducing an application cause. *)
    let wrapper message info =
      match failure.cause with
      | None -> { safe with Protocol.info }
      | Some cause -> { safe with Protocol.message; info; cause = Some (rebuild cause) }
    in
    match failure.info with
    | Protocol.Activity activity ->
        wrapper "Activity task failed"
          (Protocol.Activity { activity with identity = "" })
    | Protocol.Child_workflow _ ->
        wrapper "Child Workflow execution failed" failure.info
    | Protocol.Application original ->
        (match safe.info with
        | Protocol.Application replacement ->
            { safe with info = Protocol.Application
                { replacement with non_retryable = original.non_retryable } }
        | _ -> safe)
    | Protocol.Timeout_failure { timeout_type; _ } ->
        { safe with info = Protocol.Timeout_failure
            { timeout_type; last_heartbeat_details = [] } }
    | Protocol.Server _ -> { safe with info = failure.info }
    | Protocol.Canceled _ ->
        { safe with info = Protocol.Canceled { identity = ""; details = [] } }
    | Protocol.Terminated _ ->
        { safe with info = Protocol.Terminated { identity = "" } }
    | Protocol.Nexus_operation _ | Protocol.Absent ->
        (* Match [failure_origin]: neither layer determines the cause.
           Drop the wrapper (including any operation token), but preserve
           the first meaningful cause and its independent retry flag. *)
        (match failure.cause with Some cause -> rebuild cause | None -> safe)
    | Protocol.Reset_workflow _ | Protocol.Nexus_handler _ -> safe
  in
  Ok (rebuild received)

(** Converts an optional runtime retry policy at ["$.command.retry_policy"]
    for an activity, child, or continue-as-new command, rebuilding the exact
    protocol durations and checking the result with the protocol's strict
    retry-policy validator, so a policy the bridge would reject never leaves
    the runtime. *)
let optional_protocol_retry_policy (retry_policy : Activation.retry_policy option) =
  match retry_policy with
  | None -> Ok None
  | Some value ->
      let* initial_interval =
        duration_of_milliseconds "$.command.retry_policy.initial_interval"
          value.initial_interval
      in
      let* maximum_interval =
        duration_of_milliseconds "$.command.retry_policy.maximum_interval"
          value.maximum_interval
      in
      let policy =
        Protocol.
          {
            initial_interval;
            backoff_coefficient_bits = value.backoff_coefficient_bits;
            maximum_interval;
            maximum_attempts = value.maximum_attempts;
            non_retryable_error_types =
              List.map Fun.id value.non_retryable_error_types;
          }
      in
      let* () =
        Protocol.validate_retry_policy policy |> Result.map_error protocol_error
      in
      Ok (Some policy)

(** Converts a search-attribute or memo map to protocol payloads, in order,
    after checking every key with the strict identifier rule and rejecting a
    repeated key, which the protocol's JSON object could not represent.
    [path] locates the map in diagnostics and [label] names it. *)
let protocol_payload_map ~path ~label values =
  let rec convert seen reversed = function
    | [] -> Ok (List.rev reversed)
    | (key, payload) :: rest ->
        let* () = validate_identifier path key in
        if List.mem key seen then
          Error (invalid path (label ^ " keys must be unique"))
        else
          let* payload = protocol_payload path payload in
          convert (key :: seen) ((key, payload) :: reversed) rest
  in
  convert [] [] values

(** Converts continue-as-new successor settings (#1153) without inventing
    values: every [None] stays [None], so a command without options encodes
    exactly as before. Timeouts become exact protocol durations, and the
    search-attribute map gets the same key checks as an upsert. *)
let protocol_continue_as_new_options (options : Activation.Continue_as_new_options.t) =
  let* () =
    match options.task_queue with
    | None -> Ok ()
    | Some queue -> validate_identifier "$.command.task_queue" queue
  in
  let* run_timeout =
    optional_duration_of_milliseconds "$.command.run_timeout" options.run_timeout
  in
  let* task_timeout =
    optional_duration_of_milliseconds "$.command.task_timeout" options.task_timeout
  in
  let* retry_policy = optional_protocol_retry_policy options.retry_policy in
  let* search_attributes =
    match options.search_attributes with
    | None -> Ok None
    | Some values ->
        let* values =
          protocol_payload_map ~path:"$.command.search_attributes"
            ~label:"search-attribute" values
        in
        Ok (Some values)
  in
  Ok
    {
      Protocol.Continue_as_new_options.task_queue = options.task_queue;
      run_timeout;
      task_timeout;
      retry_policy;
      search_attributes;
      initial_versioning_behavior = options.initial_versioning_behavior;
    }

(** Converts one command without fabricating fields. Activity commands already
    carry all Core-required identifiers, arguments, timeout policies, and
    cancellation options; the final semantic encoder below performs a second
    closed-object and range check before the command reaches Rust. *)
let command_to_protocol command =
  match command with
  | Activation.Schedule_activity
      {
        seq;
        activity_id;
        activity_type;
        task_queue;
        arguments;
        schedule_to_close_timeout;
        schedule_to_start_timeout;
        start_to_close_timeout;
        heartbeat_timeout;
        retry_policy;
        priority;
        cancellation_type;
        do_not_eagerly_execute;
      } ->
      let* () = validate_sequence "$.command.seq" seq in
      let* () = validate_identifier "$.command.activity_id" activity_id in
      let* () = validate_identifier "$.command.activity_type" activity_type in
      let* () = validate_identifier "$.command.task_queue" task_queue in
      let rec arguments_loop reversed index = function
        | [] -> Ok (List.rev reversed)
        | payload :: rest ->
            let* payload =
              protocol_payload
                (Printf.sprintf "$.command.arguments[%d]" index)
                payload
            in
            arguments_loop (payload :: reversed) (index + 1) rest
      in
      let* arguments = arguments_loop [] 0 arguments in
      let* schedule_to_close_timeout =
        optional_duration_of_milliseconds
          "$.command.schedule_to_close_timeout" schedule_to_close_timeout
      in
      let* schedule_to_start_timeout =
        optional_duration_of_milliseconds
          "$.command.schedule_to_start_timeout" schedule_to_start_timeout
      in
      let* start_to_close_timeout =
        optional_duration_of_milliseconds
          "$.command.start_to_close_timeout" start_to_close_timeout
      in
      let* heartbeat_timeout =
        optional_duration_of_milliseconds "$.command.heartbeat_timeout"
          heartbeat_timeout
      in
      let* retry_policy = optional_protocol_retry_policy retry_policy in
      let priority =
        Option.map
          (fun value ->
            Protocol.
              {
                priority_key = Int32.to_int (Temporal_base.Priority.priority_key value);
                fairness_key = Temporal_base.Priority.fairness_key value;
                fairness_weight_bits =
                  Int64.of_int32
                    (Temporal_base.Priority.fairness_weight_bits value);
              })
          priority
      in
      if Option.is_none schedule_to_close_timeout
         && Option.is_none start_to_close_timeout
      then
        Error
          (invalid "$.command"
             "activity requires schedule-to-close or start-to-close timeout")
      else
        Ok
          (Protocol.Schedule_activity
             {
               seq;
               activity_id;
               activity_type;
               task_queue;
               arguments;
               schedule_to_close_timeout;
               schedule_to_start_timeout;
               start_to_close_timeout;
               heartbeat_timeout;
               retry_policy;
               priority;
               cancellation_type = protocol_cancellation_type cancellation_type;
               do_not_eagerly_execute;
             })
  | Activation.Schedule_local_activity
      {
        seq;
        activity_id;
        activity_type;
        attempt;
        original_schedule_time;
        arguments;
        schedule_to_close_timeout;
        schedule_to_start_timeout;
        start_to_close_timeout;
        retry_policy;
        local_retry_threshold;
        cancellation_type;
      } ->
      let* () = validate_sequence "$.command.seq" seq in
      let* () = validate_identifier "$.command.activity_id" activity_id in
      let* () = validate_identifier "$.command.activity_type" activity_type in
      let* arguments =
        let rec loop index reversed = function
          | [] -> Ok (List.rev reversed)
          | payload :: rest ->
              let* payload =
                protocol_payload
                  (Printf.sprintf "$.command.arguments[%d]" index)
                  payload
              in
              loop (index + 1) (payload :: reversed) rest
        in
        loop 0 [] arguments
      in
      let* schedule_to_close_timeout =
        optional_duration_of_milliseconds
          "$.command.schedule_to_close_timeout" schedule_to_close_timeout
      in
      let* schedule_to_start_timeout =
        optional_duration_of_milliseconds
          "$.command.schedule_to_start_timeout" schedule_to_start_timeout
      in
      let* start_to_close_timeout =
        optional_duration_of_milliseconds
          "$.command.start_to_close_timeout" start_to_close_timeout
      in
      let* local_retry_threshold =
        optional_duration_of_milliseconds
          "$.command.local_retry_threshold" local_retry_threshold
      in
      let* retry_policy = optional_protocol_retry_policy retry_policy in
      let original_schedule_time =
        match original_schedule_time with
        | None -> None
        | Some value ->
            Some
              ({ Protocol.seconds = value.seconds; nanoseconds = value.nanoseconds }
                : Protocol.timestamp)
      in
      if Int64.compare attempt 0L <= 0 then
        Error (invalid "$.command.attempt" "local activity attempt must be positive")
      else if Option.is_none schedule_to_close_timeout
              && Option.is_none start_to_close_timeout
      then
        Error
          (invalid "$.command"
             "local activity requires schedule-to-close or start-to-close timeout")
      else
        Ok
          (Protocol.Schedule_local_activity
             {
               seq;
               activity_id;
               activity_type;
               attempt;
               original_schedule_time;
               arguments;
               schedule_to_close_timeout;
               schedule_to_start_timeout;
               start_to_close_timeout;
               retry_policy;
               local_retry_threshold;
               cancellation_type = protocol_cancellation_type cancellation_type;
             })
  | Activation.Start_child_workflow
      { seq; id; name; input; retry_policy; cancellation_type; task_queue;
        parent_close_policy; execution_timeout; run_timeout; task_timeout;
        id_reuse_policy; memo; search_attributes } ->
      let* () = validate_sequence "$.command.seq" seq in
      let* () = validate_identifier "$.command.id" id in
      let* () = validate_identifier "$.command.name" name in
      let* () = match task_queue with None -> Ok () | Some queue -> validate_identifier "$.command.task_queue" queue in
      let parent_close_policy = Option.map (function
        | Activation.Parent_terminate -> Protocol.Parent_terminate
        | Activation.Parent_abandon -> Protocol.Parent_abandon
        | Activation.Parent_request_cancel -> Protocol.Parent_request_cancel) parent_close_policy in
      let* input = protocol_input "$.command.input" input in
      let* retry_policy = optional_protocol_retry_policy retry_policy in
      let* execution_timeout =
        optional_duration_of_milliseconds "$.command.execution_timeout"
          execution_timeout
      in
      let* run_timeout =
        optional_duration_of_milliseconds "$.command.run_timeout" run_timeout
      in
      let* task_timeout =
        optional_duration_of_milliseconds "$.command.task_timeout" task_timeout
      in
      let id_reuse_policy =
        Option.map
          (function
            | Activation.Reuse_allow_duplicate -> Protocol.Reuse_allow_duplicate
            | Activation.Reuse_allow_duplicate_failed_only ->
                Protocol.Reuse_allow_duplicate_failed_only
            | Activation.Reuse_reject_duplicate -> Protocol.Reuse_reject_duplicate)
          id_reuse_policy
      in
      (* An unset map stays [None] so the command encodes as before. *)
      let optional_map ~path ~label = function
        | None -> Ok None
        | Some values ->
            let* values = protocol_payload_map ~path ~label values in
            Ok (Some values)
      in
      let* memo = optional_map ~path:"$.command.memo" ~label:"memo" memo in
      let* search_attributes =
        optional_map ~path:"$.command.search_attributes"
          ~label:"search-attribute" search_attributes
      in
      Ok
        (Protocol.Start_child_workflow
           {
             seq;
             workflow_id = id;
             workflow_type = name;
             task_queue; parent_close_policy;
             input;
             retry_policy;
             cancellation_type = protocol_child_cancellation_type cancellation_type;
             execution_timeout;
             run_timeout;
             task_timeout;
             id_reuse_policy;
             memo;
             search_attributes;
           })
  | Activation.Cancel_child_workflow { seq; reason } ->
      let* () = validate_sequence "$.command.seq" seq in
      let* () = validate_cancellation_reason "$.command.reason" reason in
      Ok (Protocol.Cancel_child_workflow { seq; reason })
  | Activation.Signal_external_workflow
      { seq; workflow_id; run_id; signal_name; input; child_workflow_only; headers }
    ->
      let* () = validate_sequence "$.command.seq" seq in
      let* () = validate_identifier "$.command.workflow_id" workflow_id in
      let* () = validate_bounded_text "$.command.run_id" run_id in
      let* () = validate_identifier "$.command.signal_name" signal_name in
      let rec payloads_loop index reversed = function
        | [] -> Ok (List.rev reversed)
        | payload :: rest ->
            let* payload = protocol_payload
              (Printf.sprintf "$.command.input[%d]" index) payload
            in
            payloads_loop (index + 1) (payload :: reversed) rest
      in
      let rec headers_loop reversed = function
        | [] -> Ok (List.rev reversed)
        | (key, payload) :: rest ->
            let* () = validate_identifier "$.command.headers.key" key in
            let* payload = protocol_payload ("$.command.headers." ^ key) payload in
            headers_loop ((key, payload) :: reversed) rest
      in
      let* input = payloads_loop 0 [] input in
      let* headers = headers_loop [] headers in
      Ok
        (Protocol.Signal_external_workflow
           { seq; workflow_id; run_id; signal_name; input; child_workflow_only; headers })
  | Activation.Request_cancel_external_workflow
      { seq; workflow_id; run_id; reason } ->
      let* () = validate_sequence "$.command.seq" seq in
      let* () = validate_identifier "$.command.workflow_id" workflow_id in
      let* () = validate_bounded_text "$.command.run_id" run_id in
      let* () = validate_cancellation_reason "$.command.reason" reason in
      Ok
        (Protocol.Request_cancel_external_workflow
           { seq; workflow_id; run_id; reason })
  | Activation.Request_cancel_activity { seq } ->
      let* () = validate_sequence "$.command.seq" seq in
      Ok (Protocol.Request_cancel_activity { seq })
  | Activation.Request_cancel_local_activity { seq } ->
      let* () = validate_sequence "$.command.seq" seq in
      Ok (Protocol.Request_cancel_local_activity { seq })
  | Activation.Start_timer { seq; milliseconds } ->
      let* () = validate_sequence "$.command.seq" seq in
      let* start_to_fire_timeout =
        duration_of_milliseconds "$.command.milliseconds" milliseconds
      in
      Ok (Protocol.Start_timer { seq; start_to_fire_timeout })
  | Activation.Cancel_timer { seq } ->
      let* () = validate_sequence "$.command.seq" seq in
      Ok (Protocol.Cancel_timer { seq })
  | Activation.Query_result { query_id; result } ->
      let* () = validate_identifier "$.command.query_id" query_id in
      let* result =
        match result with
        | Ok payload ->
            let* payload = protocol_payload "$.command.result.payload" payload in
            Ok (Protocol.Query_succeeded payload)
        | Error error ->
            let* failure = protocol_failure "$.command.result.failure" error in
            Ok (Protocol.Query_failed failure)
      in
      Ok (Protocol.Query_result { query_id; result })
  | Activation.Update_response { protocol_instance_id; response } ->
      let* () =
        validate_identifier "$.command.protocol_instance_id" protocol_instance_id
      in
      let* response =
        match response with
        | `Accepted -> Ok Protocol.Update_accepted
        | `Rejected error ->
            let* failure = protocol_failure "$.command.response.failure" error in
            Ok (Protocol.Update_rejected failure)
        | `Completed payload ->
            let* payload = protocol_payload "$.command.response.payload" payload in
            Ok (Protocol.Update_completed payload)
      in
      Ok (Protocol.Update_response { protocol_instance_id; response })
  | Activation.Set_patch_marker { patch_id; deprecated } ->
      let* () = validate_identifier "$.command.patch_id" patch_id in
      Ok (Protocol.Set_patch_marker { patch_id; deprecated })
  | Activation.Upsert_search_attributes { search_attributes } ->
      let* search_attributes =
        protocol_payload_map ~path:"$.command.search_attributes"
          ~label:"search-attribute" search_attributes
      in
      Ok (Protocol.Upsert_search_attributes { search_attributes })
  | Activation.Modify_workflow_properties { upserted_memo } ->
      let* upserted_memo =
        protocol_payload_map ~path:"$.command.upserted_memo" ~label:"memo"
          upserted_memo
      in
      Ok (Protocol.Modify_workflow_properties { upserted_memo })
  | Activation.Complete_workflow payload ->
      let* payload = protocol_payload "$.command.result" payload in
      let result =
        if is_null_protocol_payload payload then None else Some payload
      in
      Ok (Protocol.Complete_workflow { result })
  | Activation.Fail_workflow error ->
      (* Only a terminal workflow failure honors [Error.forward]. The
         original outer layer determines workflow retry behavior. Query,
         update and task failures still use [protocol_failure]. *)
      let* failure =
        match Temporal_base.Error.forwarded_failure error with
        | Some (Native_failure failure, `Original) -> Ok (copy_failure failure)
        | Some (Native_failure failure, `Filtered) -> filtered_failure error failure
        | None | Some _ -> (
            match Temporal_base.Error.untyped_child_start_message error with
            | None -> protocol_failure "$.command.failure" error
            | Some message ->
                Ok
                  Protocol.
                    {
                      message = bounded_protocol_message message;
                      source = "ocaml-temporal";
                      stack_trace = "";
                      encoded_attributes = None;
                      cause = None;
                      info = Absent;
                    })
      in
      Ok (Protocol.Fail_workflow { failure })
  | Activation.Continue_as_new { workflow_type; input; memo; options } ->
      let* () = validate_identifier "$.command.workflow_type" workflow_type in
      let* input = protocol_input "$.command.input" input in
      let* memo = protocol_payload_map ~path:"$.command.memo" ~label:"memo" memo in
      let* options = protocol_continue_as_new_options options in
      Ok (Protocol.Continue_as_new { workflow_type; input; memo; options })
  | Activation.Cancel_workflow_execution ->
      Ok Protocol.Cancel_workflow_execution

(** Converts an ordered command list into a completion and runs the canonical
    protocol encoder over it exactly once. The encoder re-checks terminal
    ordering, run-id bounds, payload limits, and all nested fields; its output
    is kept so the worker can submit those same bytes instead of encoding the
    completion a second time in the supervisor (issue #846). *)
let encoded_completion_of_commands ?versioning_behavior ~run_id commands =
  let rec loop reversed = function
    | [] -> Ok (List.rev reversed)
    | command :: rest ->
        let* command = command_to_protocol command in
        loop (command :: reversed) rest
  in
  let* commands = loop [] commands in
  let completion = Protocol.{ run_id; versioning_behavior; task_failure = None; commands } in
  match encode_completion completion with
  | Ok encoded -> Ok { completion; encoded }
  | Error error -> Error (protocol_error error)

(** Typed projection of [encoded_completion_of_commands] for callers that do
    not submit the bytes. The validation is identical; only the canonical
    document is dropped. *)
let completion_of_commands ~run_id commands =
  Result.map
    (fun (checked : encoded_completion) -> checked.completion)
    (encoded_completion_of_commands ~run_id commands)

(** Checks that query answers belong to the activation being acknowledged.

    Rust repeats this check before handing a completion to Temporal Core, but
    the OCaml boundary performs it first so a malformed in-process completion
    cannot cross the supervisor boundary. Query activations must return one
    answer for every query ID and no ordinary workflow command; ordinary
    activations must not contain a query answer at all. Sorting copies only
    bounded identifiers and gives duplicate/missing/extra IDs one deterministic
    comparison without retaining payload bytes. *)
let validate_completion_for_activation activation completion =
  let query_ids =
    List.filter_map
      (function
        | Protocol.Query_workflow { query_id; _ } -> Some query_id
        | _ -> None)
      activation.Protocol.jobs
  in
  let result_ids =
    List.filter_map
      (function
        | Protocol.Query_result { query_id; _ } -> Some query_id
        | _ -> None)
      completion.Protocol.commands
  in
  let rec has_duplicate seen = function
    | [] -> false
    | id :: rest -> List.mem id seen || has_duplicate (id :: seen) rest
  in
  if query_ids = [] then
    if result_ids = [] then Ok ()
    else
      Error
        (invalid "$.commands"
           "query result command requires a query activation")
  else if List.length query_ids <> List.length activation.Protocol.jobs then
    Error
      (invalid "$.jobs"
         "query activation cannot contain ordinary workflow jobs")
  else if has_duplicate [] query_ids then
    Error (invalid "$.jobs" "query activation contains a duplicate query ID")
  else if has_duplicate [] result_ids then
    Error
      (invalid "$.commands"
         "query completion contains a duplicate query ID")
  else if
    List.length result_ids <> List.length completion.Protocol.commands
    || List.sort String.compare query_ids <> List.sort String.compare result_ids
  then
    Error
      (invalid "$.commands"
         "query completion identifiers must exactly match the activation")
  else Ok ()

(** Applies one already translated activation to a pre-created deterministic
    execution. Initialization data remains available from [translate_activation]
    for the caller that constructs the typed [Execution.t]; this function only
    feeds the runtime jobs and translates its resulting command batch.

    Taking the translation rather than the protocol value is what lets the
    native worker translate (and therefore validate) each activation once: it
    already needs the translation for registry lookup and observer metadata
    before it can choose an execution (issue #846). [translated_activation] is
    private, so the argument can only have come from [translate_activation]. *)
let activate_translated ?versioning_behavior execution
    (translated : translated_activation) =
  let activation = translated.source in
  let* () =
    match translated.initialization with
    | None -> Ok ()
    | Some initialization ->
        let* metadata = match initialization.context with
          | None -> Ok None
          | Some context ->
              let payloads path = function
                | None -> Ok None
                | Some values ->
                    let rec loop reversed = function
                      | [] -> Ok (Some (List.rev reversed))
                      | (key, value) :: rest ->
                          let* value = runtime_payload (path ^ "." ^ key) value in
                          loop ((key, value) :: reversed) rest
                    in loop [] values
              in
              let* memo = payloads "$.jobs.context.memo" context.memo in
              let* search_attributes = payloads "$.jobs.context.search_attributes" context.search_attributes in
              Ok (Some Workflow_context_store.{ memo; search_attributes;
                execution_expiration_time = context.workflow_execution_expiration_time })
        in
        Execution.set_start_metadata execution metadata;
        let context = initialization.context in
        Execution.set_run_info execution
          (Some
             Workflow_context_store.
               {
                 workflow_id = initialization.workflow_id;
                 run_id = translated.run_id;
                 workflow_type = initialization.workflow_type;
                 attempt = initialization.attempt;
                 first_execution_run_id =
                   Option.fold ~none:"" context
                     ~some:(fun (context : Protocol.initialize_context) ->
                       context.first_execution_run_id);
                 parent =
                   Option.bind context
                     (fun (context : Protocol.initialize_context) ->
                       context.parent_workflow);
                 start_time =
                   Option.bind context
                     (fun (context : Protocol.initialize_context) ->
                       context.start_time);
                 execution_timeout =
                   Option.bind context
                     (fun (context : Protocol.initialize_context) ->
                       context.workflow_execution_timeout);
                 run_timeout =
                   Option.bind context
                     (fun (context : Protocol.initialize_context) ->
                       context.workflow_run_timeout);
                 task_timeout =
                   Option.bind context
                     (fun (context : Protocol.initialize_context) ->
                       context.workflow_task_timeout);
                 retry_policy =
                   Option.bind context
                     (fun (context : Protocol.initialize_context) ->
                       context.retry_policy);
                 first_workflow_task_backoff =
                   Option.bind context
                     (fun (context : Protocol.initialize_context) ->
                       context.first_workflow_task_backoff);
                 cron_schedule =
                   Option.bind context
                     (fun (context : Protocol.initialize_context) ->
                       context.cron_schedule);
                 (* Only provenance is retained: the predecessor's failure and
                    completion payloads are not part of the public run info,
                    so their mutable payload bytes are never shared here. A
                    Temporal Schedule action carries the previous action's
                    result or failure with an empty run ID (#1015); it has no
                    predecessor run, so it is stored as [None] to keep the
                    store's "[None] for a first run" invariant. *)
                 continued_from =
                   Option.bind context
                     (fun (context : Protocol.initialize_context) ->
                       Option.bind context.continuation
                         (fun (continuation : Protocol.continuation) ->
                           if String.equal
                                continuation.continued_from_execution_run_id ""
                           then None
                           else
                             Some
                               ( continuation.continued_from_execution_run_id,
                                 continuation.initiator )));
               });
        Ok ()
  in
  (* Install the activation's deterministic clock before entering user code.
     The execution context is reused across tasks, so synthetic activations
     explicitly clear the previous value rather than leaving stale time
     visible to [Temporal.Workflow.now]. *)
  Execution.set_activation_timestamp execution translated.timestamp;
  let deployment_version =
    Option.map
      (fun (version : Protocol.worker_deployment_version) ->
        (version.deployment_name, version.build_id))
      (Option.bind translated.metadata (fun metadata ->
           metadata.deployment_version_for_current_task))
  in
  Execution.set_activation_deployment_version execution deployment_version;
  Execution.set_activation_is_replaying execution translated.is_replaying;
  (* History facts are task-local like the replay flag: a synthetic activation
     without metadata clears continue-as-new advice and its reasons instead of
     keeping the previous task's value. The unspecified reason is Core's
     protobuf zero value and names no cause, so it is not reported. The
     decoder bounds the length to uint32, which fits [int] on supported 64-bit
     targets, and the size to uint64; a size beyond OCaml's native [int] range
     is reported as absent rather than wrapped. *)
  Execution.set_activation_history execution
    Workflow_context_store.
      {
        history_length = Int64.to_int translated.history_length;
        history_size_bytes =
          Option.bind translated.metadata
            (fun (metadata : Protocol.activation_metadata) ->
              int_of_string_opt metadata.history_size_bytes);
        continue_as_new_suggested =
          Option.fold ~none:false translated.metadata
            ~some:(fun (metadata : Protocol.activation_metadata) ->
              metadata.continue_as_new_suggested);
        continue_as_new_reasons =
          Option.fold ~none:[] translated.metadata
            ~some:(fun (metadata : Protocol.activation_metadata) ->
              List.filter
                (function
                  | Protocol.Suggest_unspecified -> false
                  | Protocol.History_size_too_large
                  | Protocol.Too_many_history_events
                  | Protocol.Too_many_updates -> true)
                metadata.suggest_continue_as_new_reasons);
      };
  let commands = Execution.activate execution translated.jobs in
  (* The single canonical encoder pass for this completion. Its checks run
     before the query and eviction checks below, in the same order as before
     the encoded bytes were retained. *)
  let* checked =
    match (translated.cache_removal, Execution.task_failure execution) with
    | None, None ->
        (* Only a successful completion declares the workflow type's
           versioning behavior (#1159); an eviction or a failed task does
           not. *)
        encoded_completion_of_commands ?versioning_behavior
          ~run_id:translated.run_id commands
    | Some _, _ ->
        (* A pure cache eviction is always acknowledged with an empty
           completion: Core rejects anything else, and because workflow
           completions are not retried, a failure here would stop the worker
           with the eviction lease outstanding (#1021). The execution already
           drops errors raised while evicted fibers unwind; ignoring
           [task_failure] here keeps that rule even for a failure recorded
           earlier, and the commands check below rejects anything else. *)
        encoded_completion_of_commands ~run_id:translated.run_id commands
    | None, Some error ->
        let* failure = protocol_failure "$.task_failure" error in
        let completion = Protocol.{
          run_id = translated.run_id; commands = []; versioning_behavior = None; task_failure = Some failure
        } in
        let* encoded =
          encode_completion completion |> Result.map_error protocol_error
        in
        Ok { completion; encoded }
  in
  let* () = validate_completion_for_activation activation checked.completion in
  match translated.cache_removal with
  | Some _ when checked.completion.commands <> [] ->
      Error
        (invalid "$.commands"
           "cache eviction must acknowledge the activation with no workflow \
            commands")
  | _ -> Ok checked

(** Translates and applies one protocol activation, returning only the typed
    completion. This is the convenience form for callers that hold a protocol
    value and do not submit bytes; it performs exactly one translation and one
    completion encode, like the worker path. *)
let activate execution activation =
  let* translated = translate_activation activation in
  Result.map
    (fun (checked : encoded_completion) -> checked.completion)
    (activate_translated execution translated)
