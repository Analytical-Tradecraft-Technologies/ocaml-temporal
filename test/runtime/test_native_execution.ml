module Protocol = Temporal_protocol.Workflow_protocol
module Activation = Temporal_runtime.Activation
module Execution = Temporal_runtime.Execution
module Native_execution = Temporal_runtime.Native_execution

(** Returns an owned protocol payload containing the supplied bytes. *)
let protocol_payload text : Protocol.payload =
  { Protocol.metadata = []; data = Bytes.of_string text }

(** Returns the same bytes in the base payload representation consumed by the
    private execution state machine. This test intentionally bypasses the
    public opaque adapter because it exercises the low-level translator. *)
let runtime_payload text : Temporal_base.Codec.payload =
  { Temporal_base.Payload.metadata = []; data = Bytes.of_string text }

(** Returns a unit payload in the base representation used by the translator. *)
let runtime_unit_payload () =
  match Temporal_base.Codec.encode Temporal_base.Codec.unit () with
  | Ok payload -> payload
  | Error error -> failwith (Temporal_base.Error.message error)

(** Copies a public payload into the private representation consumed by the
    execution fixture. The native execution tests otherwise stay below the
    public worker adapter, so this explicit copy makes ownership at that seam
    visible and prevents a test from accidentally retaining mutable caller
    bytes. *)
let base_payload (payload : Temporal.Payload.t) : Temporal_base.Codec.payload =
  {
    Temporal_base.Payload.metadata =
      List.map (fun (key, value) -> (key, value)) payload.metadata;
    data = Bytes.copy payload.data;
  }

(** Copies a private payload back into the public record required by a codec.
    Keeping this conversion next to [base_payload] makes the test's ownership
    boundary symmetric in both directions. *)
let public_payload (payload : Temporal_base.Codec.payload) : Temporal.Payload.t =
  {
    Temporal.Payload.metadata =
      List.map (fun (key, value) -> (key, value)) payload.metadata;
    data = Bytes.copy payload.data;
  }

(** Retains the same opaque error as the worker adapter. Rebuilding it from
    its public view would discard the original failure and forwarding choice. *)
let base_error (error : Temporal.Error.t) : Temporal_base.Error.t = error

(** Adapts a public codec to the private codec record expected by
    [Temporal_runtime.Execution]. Codec failures are translated to the same
    base error type as the production public/private adapter. *)
let base_codec (codec : 'a Temporal.Codec.t) : 'a Temporal_base.Codec.t =
  Temporal_base.Codec.of_payload
    ~encode:(fun value ->
      match Temporal.Codec.encode codec value with
      | Ok payload -> Ok (base_payload payload)
      | Error error -> Error (base_error error))
    ~decode:(fun payload ->
      match Temporal.Codec.decode codec (public_payload payload) with
      | Ok value -> Ok value
      | Error error -> Error (base_error error))

(** Rebuilds a public workflow as the private definition accepted by the
    low-level execution fixture. This helper is test-only; production callers
    use the opaque public worker registration path instead. *)
let base_workflow (definition : ('input, 'output) Temporal.Workflow.t) =
  let implementation =
    Option.map
      (fun implementation input ->
        Result.map_error base_error (implementation input))
      (Temporal.Workflow.implementation definition)
  in
  Temporal_base.Definition.make ~name:(Temporal.Workflow.name definition)
    ~input:(base_codec (Temporal.Workflow.input definition))
    ~output:(base_codec (Temporal.Workflow.output definition)) ~implementation

(** Returns a protocol payload using the standard JSON string encoding. Native
    update tests use this instead of an untagged byte payload so the public
    codec can prove that the input and output encoding names match. *)
let json_protocol_payload text : Protocol.payload =
  {
    Protocol.metadata = [ ("encoding", Bytes.of_string "json/plain") ];
    data = Bytes.of_string (Yojson.Safe.to_string (`String text));
  }

(** Fails with the stable translation diagnostic when a result was expected. *)
let unwrap label = function
  | Ok value -> value
  | Error error ->
      let view = Native_execution.error_view error in
      failwith
        (Printf.sprintf "%s: %s at %s (%s)" label view.message view.path
           view.code)

(** Creates a valid ordinary activation envelope around an ordered job list. *)
let default_timestamp : Protocol.timestamp = { seconds = 1L; nanoseconds = 0 }

let activation ?(timestamp = Some default_timestamp) ?(is_replaying = true)
    ?metadata jobs :
    Protocol.activation =
  {
    run_id = "run-native-translation";
    timestamp;
    is_replaying;
    history_length = 7L;
    jobs;
    metadata;
  }

(** Checks that one translation error has the expected stable classification. *)
let expect_error_code label code = function
  | Ok _ -> failwith (label ^ " unexpectedly succeeded")
  | Error error ->
      let view = Native_execution.error_view error in
      if not (String.equal view.code code) then
        failwith
          (Printf.sprintf "%s returned %s instead of %s" label view.code code)

(** Confirms initialization, replay metadata, and source ordering survive the
    conversion even though the runtime job algebra uses a small start marker. *)
let test_activation_metadata_and_order () =
  let metadata =
    Some
      {
        Protocol.available_internal_flags = [ 2L; 5L ];
        history_size_bytes = "42";
        continue_as_new_suggested = false;
        deployment_version_for_current_task = None;
        last_sdk_version = "test";
        suggest_continue_as_new_reasons = [];
        target_worker_deployment_version_changed = false;
      }
  in
  let value =
    activation ?metadata
      [
        Protocol.Initialize_workflow
          {
            workflow_id = "workflow-native";
            workflow_type = "native";
            arguments = [ protocol_payload "input" ];
            randomness_seed = "1";
            attempt = 1;
            context = None;
          };
        Protocol.Resolve_activity
          {
            seq = 3L;
            result = Protocol.Completed (Some (protocol_payload "ok"));
          };
        Protocol.Notify_has_patch { patch_id = "native.patch" };
        Protocol.Fire_timer { seq = 4L };
      ]
  in
  let translated =
    unwrap "activation translation"
      (Native_execution.translate_activation value)
  in
  if
    translated.jobs
    <> [
         Activation.Start_workflow;
         Activation.Resolve_activity
           { seq = 3L; result = Ok (runtime_payload "ok") };
         Activation.Notify_has_patch { patch_id = "native.patch" };
         Activation.Fire_timer { seq = 4L };
       ]
  then failwith "activation job order or payload conversion differed";
  if not (translated.is_replaying && translated.history_length = 7L) then
    failwith "replay metadata was not retained";
  if translated.metadata <> metadata then
    failwith "activation metadata was not retained";
  match translated.initialization with
  | Some initialization
    when initialization.workflow_id = "workflow-native"
         && initialization.workflow_type = "native"
         && initialization.arguments = [ protocol_payload "input" ] ->
      ()
  | _ -> failwith "initialization metadata was not retained"

(** Confirms that retained protocol payloads are independent of mutable input
    bytes. This guards the Domain/lifetime boundary used by a later worker loop:
    validation must not turn caller-owned buffers into shared replay state. *)
let test_retained_payloads_are_copied () =
  let argument = protocol_payload "input" in
  let header = protocol_payload "header" in
  let memo = protocol_payload "memo" in
  let search = protocol_payload "search" in
  let continuation_attributes = protocol_payload "attributes" in
  let continuation_detail = protocol_payload "detail" in
  let continuation_result = protocol_payload "result" in
  let continuation_failure : Protocol.failure =
    {
      message = "continued failure";
      source = "core";
      stack_trace = "stack";
      encoded_attributes = Some continuation_attributes;
      cause = None;
      info =
        Protocol.Application
          {
            type_name = "continued";
            non_retryable = false;
            details = [ continuation_detail ];
            category = Protocol.Application_category_unspecified;
            next_retry_delay = None;
          };
    }
  in
  let context : Protocol.initialize_context =
    {
      headers = [ ("request", header) ];
      identity = "worker";
      parent_workflow = None;
      workflow_execution_timeout = None;
      workflow_run_timeout = None;
      workflow_task_timeout = None;
      memo = Some [ ("note", memo) ];
      search_attributes = Some [ ("CustomKeywordField", search) ];
      workflow_execution_expiration_time = None;
      first_workflow_task_backoff = None;
      cron_schedule = None;
      first_execution_run_id = "first-run";
      start_time = None;
      root_workflow = None;
      priority = None;
      retry_policy = None;
      continuation =
        Some
          {
            continued_from_execution_run_id = "previous-run";
            initiator = Protocol.Continue_as_new_workflow;
            continued_failure = Some continuation_failure;
            last_completion_result = Some [ continuation_result ];
          };
    }
  in
  let translated =
    unwrap "payload copy translation"
      (Native_execution.translate_activation
         (activation
            [
              Protocol.Initialize_workflow
                {
                  workflow_id = "workflow-copy";
                  workflow_type = "copy";
                  arguments = [ argument ];
                  randomness_seed = "1";
                  attempt = 1;
                  context = Some context;
                };
            ]))
  in
  Bytes.set argument.data 0 'X';
  Bytes.set header.data 0 'Y';
  Bytes.set memo.data 0 'X';
  Bytes.set search.data 0 'X';
  Bytes.set continuation_attributes.data 0 'X';
  Bytes.set continuation_detail.data 0 'X';
  Bytes.set continuation_result.data 0 'X';
  match translated.initialization with
  | Some { arguments = [ argument_copy ]; context = Some context_copy; _ } ->
      let header_copy =
        match context_copy.headers with
        | [ (_, payload) ] -> payload
        | _ -> failwith "copied context header disappeared"
      in
      if Bytes.to_string argument_copy.data <> "input" then
        failwith "initialization argument retained caller-owned bytes";
      if Bytes.to_string header_copy.data <> "header" then
        failwith "initialization context retained caller-owned bytes";
      List.iter (fun (expected, values) ->
        match values with
        | Some [ (_, value) ] when Bytes.to_string value.Protocol.data = expected -> ()
        | _ -> failwith "start metadata retained caller-owned bytes")
        [ ("memo", context_copy.memo); ("search", context_copy.search_attributes) ];
      begin match context_copy.continuation with
      | Some
          {
            continued_failure =
              Some
                {
                  encoded_attributes = Some attributes;
                  info = Protocol.Application { details = [ detail ]; _ };
                  _;
                };
            last_completion_result = Some [ result ];
            _;
          }
        when Bytes.to_string attributes.data = "attributes"
             && Bytes.to_string detail.data = "detail"
             && Bytes.to_string result.data = "result" ->
          ()
      | _ -> failwith "continuation metadata retained caller-owned bytes"
      end
  | _ -> failwith "initialization payload copies were not retained"

(** Exercises the public historical snapshot through real native translation,
    then reconstructs a fresh execution from the same activation as replay. *)
let test_start_metadata_snapshot () =
  let read () = match Temporal.Workflow.start_metadata () with
    | Ok value -> value
    | Error error -> failwith (Temporal.Error.message error)
  in
  let text (value : Temporal.Workflow.start_metadata) =
    let one = function
      | Some [ (_, (payload : Temporal.Payload.t)) ] -> Bytes.to_string payload.data
      | _ -> failwith "missing metadata payload"
    in
    let expiration = Option.get value.execution_expiration_time in
    if Temporal.Time.seconds expiration <> 1_800_000_000L
       || Temporal.Time.nanoseconds expiration <> 123 then
      failwith "expiration lost timestamp precision";
    one value.memo ^ ":" ^ one value.search_attributes
  in
  let workflow = Temporal.Workflow.define ~name:"metadata_snapshot"
      ~input:Temporal.Codec.unit ~output:Temporal.Codec.string (fun () ->
    let open Temporal.Result_syntax in
    let initial = read () in
    let expected = text initial in
    let payload = List.assoc "note" (Option.get initial.memo) in
    Bytes.fill payload.data 0 (Bytes.length payload.data) 'X';
    if text (read ()) <> expected then failwith "accessor returned borrowed bytes";
    let duration = Temporal.Duration.of_ms 1L in
    let* () = Temporal.Workflow.sleep duration in
    let after = text (read ()) in
    if after <> expected then failwith "later activation lost start snapshot";
    Ok after)
  in
  let make_initial is_replaying =
    let context : Protocol.initialize_context = {
      headers = []; memo = Some [ ("note", protocol_payload "memo") ];
      search_attributes = Some [ ("CustomKeywordField", protocol_payload "search") ];
      workflow_execution_expiration_time = Some { seconds = 1_800_000_000L; nanoseconds = 123 };
      first_workflow_task_backoff = None;
      cron_schedule = None;
      identity = "client"; parent_workflow = None;
      workflow_execution_timeout = None; workflow_run_timeout = None;
      workflow_task_timeout = None; first_execution_run_id = "first-run";
      start_time = None; root_workflow = None; priority = None;
      retry_policy = None; continuation = None;
    } in
    (context, activation ~is_replaying [ Protocol.Initialize_workflow {
      workflow_id = "metadata-1"; workflow_type = "metadata_snapshot";
      arguments = []; randomness_seed = "1"; attempt = 1; context = Some context } ])
  in
  let run is_replaying =
    let context, initial = make_initial is_replaying in
    let execution = Execution.start (base_workflow workflow) () in
    let completion = unwrap "metadata start" (Native_execution.activate execution initial) in
    (match completion.commands with
     | [ Protocol.Start_timer { seq = 1L; _ } ] -> ()
     | _ -> failwith "metadata workflow did not suspend on a durable timer");
    let original = List.assoc "note" (Option.get context.memo) in
    Bytes.fill original.data 0 (Bytes.length original.data) 'Y';
    let completed = unwrap "metadata resume" (Native_execution.activate execution
      (activation ~is_replaying [ Protocol.Fire_timer { seq = 1L } ])) in
    match completed.commands with
    | [ Protocol.Complete_workflow { result = Some payload } ] ->
        if Bytes.to_string payload.data <> "\"memo:search\"" then
          failwith "metadata workflow returned changed bytes"
    | _ -> failwith "metadata workflow did not complete"
  in
  run false;
  run true;
  match Temporal.Workflow.start_metadata () with
  | Error error when Temporal.Error.kind error = "defect" -> ()
  | _ -> failwith "detached metadata observation did not fail closed"

(** Confirms that application details survive the common Temporal shape where an
    activity failure wraps the application failure in [cause]. Forwarding must
    own the failure separately from the inbound and outbound mutable buffers. *)
let test_activity_failure_details_are_preserved () =
  let attributes = protocol_payload "attributes" in
  let failure : Protocol.failure =
    {
      message = "activity wrapper";
      source = "core";
      stack_trace = "";
      encoded_attributes = Some attributes;
      cause =
        Some
          {
            message = "application failure";
            source = "worker";
            stack_trace = "";
            encoded_attributes = None;
            cause = None;
            info =
              Protocol.Application
                {
                  type_name = "mock_failure";
                  non_retryable = false;
                  details = [ protocol_payload "failure-details" ];
                  category = Protocol.Application_category_unspecified;
                  next_retry_delay = None;
                };
          };
      info =
        Protocol.Activity
          {
            scheduled_event_id = 1L;
            started_event_id = 2L;
            identity = "worker";
            activity_type = "mock";
            activity_id = "activity-1";
            retry_state = Protocol.Timeout;
          };
    }
  in
  let translated =
    unwrap "activity failure translation"
      (Native_execution.translate_activation
         (activation
            [ Protocol.Resolve_activity { seq = 6L; result = Failed failure } ]))
  in
  match translated.jobs with
  | [ Activation.Resolve_activity { result = Error error; _ } ] ->
      let view = Temporal_base.Error.view error in
      begin match view.details with
      | [ payload ] when Bytes.to_string payload.data = "failure-details" -> ()
      | _ -> failwith "wrapped activity failure details were discarded"
      end;
      (* The application type nested under the activity wrapper is the one
         workflow code can branch on, not the wrapper's activity type. *)
      if view.error_type <> Some "mock_failure" then
        failwith "wrapped activity application type was not preserved";
      Bytes.set attributes.data 0 'X';
      let forwarded = Temporal.Error.forward error in
      (* Each translation must produce fresh attributes from the snapshot. *)
      let emitted_attributes () =
        match unwrap "forward activity"
                (Native_execution.command_to_protocol (Activation.Fail_workflow forwarded)) with
        | Protocol.Fail_workflow { failure = { encoded_attributes = Some payload; _ } }
          when Bytes.to_string payload.data = "attributes" -> payload.data
        | _ -> failwith "forwarded failure lost or aliased its encoded attributes"
      in
      Bytes.set (emitted_attributes ()) 0 'Y';
      ignore (emitted_attributes ());
      (* Interactions can report the same error but must not relay the chain. *)
      let query = Activation.Query_result { query_id = "query"; result = Error forwarded } in
      let update = Activation.Update_response
          { protocol_instance_id = "update"; response = `Rejected forwarded } in
      (match unwrap "query failure" (Native_execution.command_to_protocol query),
             unwrap "update failure" (Native_execution.command_to_protocol update) with
      | Protocol.Query_result { result = Protocol.Query_failed failure; _ },
        Protocol.Update_response { response = Protocol.Update_rejected rejection; _ }
        when failure = rejection && failure.cause = None && failure.encoded_attributes = None -> ()
      | _ -> failwith "query or update forwarded a terminal failure chain")
  | _ -> failwith "activity failure did not become a typed runtime error"

(** Payload metadata values are arbitrary bytes in Temporal's protocol, and
    another SDK's codec may store a raw nonce or key ID there (#1048). Before
    the fix every inbound copy of such a payload failed translation, which on
    a live worker failed every workflow task of the run. An activity result, a
    signal input and header, and a failure detail must all carry the bytes
    unchanged. *)
let test_binary_metadata_is_lossless () =
  let binary text : Protocol.payload =
    {
      Protocol.metadata =
        [
          ("encoding", Bytes.of_string "binary/plain");
          ("nonce", Bytes.of_string "\xff\x00");
        ];
      data = Bytes.of_string text;
    }
  in
  let expected text : Temporal_base.Codec.payload =
    {
      Temporal_base.Payload.metadata =
        [ ("encoding", "binary/plain"); ("nonce", "\xff\x00") ];
      data = Bytes.of_string text;
    }
  in
  let failure : Protocol.failure =
    {
      message = "failed";
      source = "GoSDK";
      stack_trace = "";
      encoded_attributes = None;
      cause = None;
      info =
        Protocol.Application
          {
            type_name = "Rejected";
            non_retryable = true;
            details = [ binary "detail" ];
            category = Protocol.Application_category_unspecified;
            next_retry_delay = None;
          };
    }
  in
  let translated =
    unwrap "binary metadata translation"
      (Native_execution.translate_activation
         (activation
            [
              Protocol.Resolve_activity
                { seq = 1L; result = Protocol.Completed (Some (binary "result")) };
              Protocol.Resolve_activity { seq = 2L; result = Failed failure };
              Protocol.Signal_workflow
                {
                  signal_name = "binary";
                  input = [ binary "signal" ];
                  identity = "go";
                  headers = [ ("trace", binary "header") ];
                };
            ]))
  in
  begin match translated.jobs with
  | [
   Activation.Resolve_activity { seq = 1L; result = Ok result };
   Activation.Resolve_activity { seq = 2L; result = Error error };
   Activation.Signal_workflow
     { input = [ input ]; headers = [ ("trace", header) ]; _ };
  ] ->
      if result <> expected "result" then
        failwith "activity result metadata was not carried losslessly";
      if (Temporal_base.Error.view error).details <> [ expected "detail" ] then
        failwith "failure detail metadata was not carried losslessly";
      if input <> expected "signal" || header <> expected "header" then
        failwith "signal metadata was not carried losslessly"
  | _ -> failwith "binary metadata changed the translated jobs"
  end

(** Confirms a child-workflow failure exposes the type of the application
    failure nested under Core's child-workflow wrapper, and that a failure with
    no application layer leaves the type absent instead of inventing one. *)
let test_child_failure_application_type () =
  let application_failure : Protocol.failure =
    {
      message = "child business failure";
      source = "GoSDK";
      stack_trace = "";
      encoded_attributes = None;
      cause = None;
      info =
        Protocol.Application
          {
            type_name = "OrderRejected";
            non_retryable = true;
            details = [];
            category = Protocol.Application_category_unspecified;
            next_retry_delay = None;
          };
    }
  in
  let child_wrapper cause : Protocol.failure =
    {
      message = "child workflow failed";
      source = "core";
      stack_trace = "";
      encoded_attributes = None;
      cause;
      info =
        Protocol.Child_workflow
          {
            namespace = "default";
            workflow_id = "child";
            run_id = "child-run";
            workflow_type = "child_type";
            initiated_event_id = 1L;
            started_event_id = 2L;
            retry_state = Protocol.Non_retryable_failure;
          };
    }
  in
  let resolve seq failure =
    let translated =
      unwrap "child failure translation"
        (Native_execution.translate_activation
           (activation
              [
                Protocol.Resolve_child_workflow
                  { seq; result = Protocol.Child_failed failure };
              ]))
    in
    match translated.jobs with
    | [ Activation.Resolve_child_workflow { result = Error error; _ } ] ->
        Temporal_base.Error.view error
    | _ -> failwith "child failure did not become a typed runtime error"
  in
  let typed = resolve 9L (child_wrapper (Some application_failure)) in
  if typed.category <> `Child_workflow then
    failwith "child failure category changed";
  if typed.error_type <> Some "OrderRejected" then
    failwith "nested child application type was not preserved";
  let untyped = resolve 10L (child_wrapper None) in
  if untyped.error_type <> None then
    failwith "child failure without an application layer invented a type"

(** Runs a workflow that returns [error] and returns the single
    [Fail_workflow] failure it produces. *)
let fail_workflow_failure ~label error =
  let workflow =
    Temporal_base.Definition.make ~name:label ~input:Temporal_base.Codec.unit
      ~output:Temporal_base.Codec.unit
      ~implementation:(Some (fun () -> Error error))
  in
  let execution = Execution.start workflow () in
  let completion =
    unwrap label
      (Native_execution.activate execution
         (activation
            [
              Protocol.Initialize_workflow
                {
                  workflow_id = label;
                  workflow_type = label;
                  arguments = [];
                  randomness_seed = "1";
                  attempt = 1;
                  context = None;
                };
            ]))
  in
  Execution.shutdown execution;
  match completion.commands with
  | [ Protocol.Fail_workflow { failure } ] -> failure
  | _ -> failwith (label ^ " did not fail the workflow")

(** Confirms a workflow failure carries the error's explicit application type
    as [ApplicationFailureInfo.type], falls back to the category label when the
    error is untyped, and uses the SDK-wide failure source. *)
let test_workflow_failure_application_type () =
  let typed =
    fail_workflow_failure ~label:"typed_failure"
      (Temporal_base.Error.make ~error_type:"InvalidInput" ~non_retryable:true
         ~category:`Workflow ~message:"bad input" ())
  in
  (match typed.info with
  | Protocol.Application { type_name = "InvalidInput"; non_retryable = true; _ }
    ->
      ()
  | _ -> failwith "workflow failure did not carry its explicit type");
  if typed.source <> "ocaml-temporal" then
    failwith "workflow failure used an unexpected source";
  let untyped =
    fail_workflow_failure ~label:"untyped_failure"
      (Temporal_base.Error.make ~category:`Workflow ~message:"failed" ())
  in
  match untyped.info with
  | Protocol.Application { type_name = "workflow"; _ } -> ()
  | _ -> failwith "untyped workflow failure did not fall back to its category"

(** Runs a public operation to suspension and returns the failure decoded from
    the actual completion bytes. The result passes through [map_error] while
    still in workflow code, before the terminal command is emitted. *)
let propagated_failure ~invoke ~resolve map_error =
  let name = "propagate_failure" in
  let workflow =
    Temporal.Workflow.define ~name ~input:Temporal.Codec.unit
      ~output:Temporal.Codec.unit (fun () -> Result.map_error map_error (invoke ()))
  in
  let execution = Execution.start (base_workflow workflow) () in
  let initial =
    Protocol.Initialize_workflow
      { workflow_id = name; workflow_type = name; arguments = [];
        randomness_seed = "1"; attempt = 1; context = None }
  in
  let started =
    unwrap "start operation" (Native_execution.activate execution (activation [ initial ]))
  in
  let jobs = resolve started.commands in
  let inbound =
    match Result.bind (Protocol.encode_activation (activation jobs)) Protocol.decode_activation with
    | Ok value -> value
    | Error _ -> failwith "failure activation did not round-trip"
  in
  let translated =
    unwrap "translate failure" (Native_execution.translate_activation inbound)
  in
  let checked =
    unwrap "propagate failure" (Native_execution.activate_translated execution translated)
  in
  Execution.shutdown execution;
  let submitted = Temporal_protocol.Encoded_workflow_completion.to_string checked.encoded in
  match Protocol.decode_completion submitted with
  | Ok { commands = [ Protocol.Fail_workflow { failure } ]; task_failure = None; _ } ->
      failure
  | _ -> failwith "expected one terminal failure in the submitted completion"

(** Check the submitted workflow failure, since only the terminal command
    honors the parent's choice to omit application failure information. *)
let test_untyped_child_start_conflict () =
  let child =
    Temporal.Workflow.remote ~name:"lookup" ~input:Temporal.Codec.unit
      ~output:Temporal.Codec.unit
  in
  (* Resolve the actual start command without a subsequent child result. *)
  let reject cause map_error =
    propagated_failure map_error
      ~invoke:(fun () -> Temporal.Child_workflow.execute ~id:"child-1" child ())
      ~resolve:(function
        | [ Protocol.Start_child_workflow { seq; workflow_id; workflow_type; _ } ] ->
            [ Protocol.Resolve_child_workflow_start
                { seq; result = Protocol.Child_start_failed
                    { workflow_id; workflow_type; cause } } ]
        | _ -> failwith "expected one child start")
  in
  (* Ordinary rejections keep their original diagnostic and retry policy. *)
  let expect_application cause (failure : Protocol.failure) =
    let expected =
      "child workflow start failed: id=child-1 type=lookup cause=" ^ cause
    in
    match failure.info with
    | Protocol.Application
        { type_name = "child_workflow"; non_retryable = true; details = []; _ }
      when String.equal failure.message expected -> ()
    | _ -> failwith ("unexpected child rejection failure for " ^ cause)
  in
  let conflict = Protocol.Child_start_workflow_already_exists in
  let opt_in = Temporal.Error.untyped_child_start_conflict ~message:"already running" in
  expect_application "workflow_already_exists" (reject conflict Fun.id);
  expect_application "unspecified" (reject Protocol.Child_start_unspecified opt_in);
  match reject conflict opt_in with
  | { message = "already running"; info = Protocol.Absent; cause = None;
      encoded_attributes = None; stack_trace = ""; _ } -> ()
  | _ -> failwith "opted-in child start conflict retained failure information"

(** Pass an activity's failure through its workflow, then through the parent.
    The wrappers have distinct retry states and the leaf is retryable even
    though the activity has exhausted its attempts. Structural equality checks
    every layer, including event IDs, stack traces and opaque payload bytes. *)
let test_forward_failure_chain () =
  let detail : Protocol.payload =
    { metadata = [ ("encoding", Bytes.of_string "binary/plain");
                   ("key", Bytes.of_string "\000\255") ];
      data = Bytes.of_string "\255\000detail" }
  in
  let application : Protocol.failure =
    { message = "unavailable"; source = "remote-sdk"; stack_trace = "lookup\nfetch";
      encoded_attributes = Some (protocol_payload "\000attributes\255");
      cause = None;
      info = Protocol.Application
        { type_name = "Unavailable"; non_retryable = false; details = [ detail ];
          category = Protocol.Application_category_benign;
          next_retry_delay = Some { seconds = 3L; nanoseconds = 17 } } }
  in
  let activity : Protocol.failure =
    { message = "activity failed"; source = "core"; stack_trace = "";
      encoded_attributes = None; cause = Some application;
      info = Protocol.Activity
        { scheduled_event_id = 12L; started_event_id = 19L; identity = "worker-2";
          activity_type = "fetch"; activity_id = "fetch-1";
          retry_state = Protocol.Maximum_attempts_reached } }
  in
  let fetch =
    Temporal.Activity.remote ~name:"fetch" ~input:Temporal.Codec.unit ~output:Temporal.Codec.unit
  in
  (* The application message excludes wrapper text and the remote stack
     trace. An empty message still identifies a direct application cause. *)
  let check_message label expected error =
    if Temporal.Error.is_direct_application_failure error <> Option.is_some expected then
      failwith ("unexpected direct application failure classification: " ^ label);
    if Temporal.Error.direct_application_message error <> expected then
      failwith ("unexpected direct application message: " ^ label)
  in
  check_message "local application origin" None
    (Temporal.Error.make ~category:`Activity ~origin:`Application
       ~message:application.message ());
  let forwarded =
    propagated_failure (fun error ->
        check_message "direct activity" (Some application.message) error;
        Temporal.Error.forward error)
      ~invoke:(fun () -> Temporal.Activity.execute ~activity_id:"fetch-1" fetch ())
      ~resolve:(function
        | [ Protocol.Schedule_activity { seq; _ } ] ->
            [ Protocol.Resolve_activity { seq; result = Protocol.Failed activity } ]
        | _ -> failwith "expected one activity schedule")
  in
  if forwarded <> activity then failwith "forwarding changed the activity failure";
  let child : Protocol.failure =
    { message = "child failed"; source = "core"; stack_trace = "";
      encoded_attributes = Some (protocol_payload "child attributes"); cause = Some forwarded;
      info = Protocol.Child_workflow
        { namespace = "orders"; workflow_id = "child-1"; run_id = "child-run";
          workflow_type = "lookup"; initiated_event_id = 5L; started_event_id = 6L;
          retry_state = Protocol.Retry_policy_not_set } }
  in
  let lookup =
    Temporal.Workflow.remote ~name:"lookup" ~input:Temporal.Codec.unit ~output:Temporal.Codec.unit
  in
  (* Reuse the same history for each choice the parent can make. *)
  let parent ?(failure = child) map_error =
    propagated_failure map_error
      ~invoke:(fun () -> Temporal.Child_workflow.execute ~id:"child-1" lookup ())
      ~resolve:(function
        | [ Protocol.Start_child_workflow { seq; _ } ] ->
            [ Protocol.Resolve_child_workflow_start
                { seq; result = Protocol.Child_start_succeeded "child-run" };
              Protocol.Resolve_child_workflow { seq; result = Protocol.Child_failed failure } ]
        | _ -> failwith "expected one child start")
  in
  (* Inspect the actual child resolution before its terminal command.
     A matching type or application origin alone cannot prove directness. *)
  let check_direct label failure expected =
    ignore (parent ~failure (fun error ->
        (* Selecting the original for forwarding leaves the current view intact. *)
        check_message label expected error;
        check_message label expected (Temporal.Error.forward error);
        let filtered = Temporal.Error.forward_filtered ~message:"offline" error in
        check_message ("filtered " ^ label) None filtered;
        check_message ("forwarded filtered " ^ label) None (Temporal.Error.forward filtered);
        error))
  in
  check_direct "direct child" { child with cause = Some application } (Some application.message);
  check_direct "empty message" { child with cause = Some { application with message = "" } }
    (Some "");
  (* The diagnostic may abbreviate a long remote message. The accessor must
     preserve its full contents, including whitespace and embedded NULs. *)
  let message = "  coût\n" ^ String.make 8192 'x' ^ "\000end  " in
  check_direct "verbatim message" { child with cause = Some { application with message } }
    (Some message);
  check_direct "forwarded activity" child None;
  check_direct "missing cause" { child with cause = None } None;
  check_direct "missing wrapper" application None;
  check_direct "wrong operation" activity None;
  let nested = { application with cause = Some application } in
  check_direct "nested application" { child with cause = Some nested } None;
  let preserved =
    parent (fun error ->
        (* Application code owns this view, including its mutable detail bytes. *)
        let view = Temporal.Error.view error in
        (match view.details with
        | [ payload ] -> Bytes.set payload.data 0 'X'
        | _ -> failwith "child error lost its detail");
        Temporal.Error.forward (Temporal.Error.forward error))
  in
  if preserved <> child then failwith "forwarding changed the child failure chain";
  (* Neither forwarding again nor mutating a supplied replacement payload
     can revive the original application or leak its diagnostics. *)
  let filtered =
    parent (fun error ->
        let replacement = Temporal.Payload.{ metadata = []; data = Bytes.of_string "allowed" } in
        let safe =
          Temporal.Error.forward_filtered ~message:"unavailable"
            ~error_type:"Public" ~details:[ replacement ] (Temporal.Error.forward error)
        in
        Bytes.set replacement.data 0 'X';
        if Temporal.Error.message safe <> "unavailable"
           || Temporal.Error.error_type safe <> Some "Public"
        then failwith "unfiltered error view";
        Temporal.Error.forward safe)
  in
  let expected : Protocol.failure =
    { message = "unavailable"; source = "ocaml-temporal"; stack_trace = "";
      encoded_attributes = None; cause = None;
      info = Protocol.Application
        { type_name = "Public"; non_retryable = false;
          details = [ { metadata = []; data = Bytes.of_string "allowed" } ];
          category = Protocol.Application_category_unspecified; next_retry_delay = None } }
  in
  let sanitized_activity =
    { expected with message = "Activity task failed"; cause = Some expected;
      info = Protocol.Activity
        { scheduled_event_id = 12L; started_event_id = 19L; identity = "";
          activity_type = "fetch"; activity_id = "fetch-1";
          retry_state = Protocol.Maximum_attempts_reached } }
  in
  let sanitized_child =
    { expected with message = "Child Workflow execution failed";
      cause = Some sanitized_activity; info = child.info }
  in
  if filtered <> sanitized_child then failwith "unexpected filtered wrapper or cause";
  (* A wrapper can itself be the last failure. Only that last wrapper
     should carry the caller's diagnostic, with no invented cause. *)
  let filtered_child =
    parent ~failure:{ child with cause = None }
      (Temporal.Error.forward_filtered ~message:"offline")
  in
  if filtered_child <> { sanitized_child with message = "offline"; cause = None }
  then failwith "filter lost the diagnostic on a child without a cause";
  let filtered_nested =
    parent ~failure:{ child with cause = Some { activity with cause = None } }
      (Temporal.Error.forward_filtered ~message:"offline")
  in
  let leaf = { sanitized_activity with message = "offline"; cause = None } in
  if filtered_nested <> { sanitized_child with cause = Some leaf }
  then failwith "filter lost the diagnostic on an activity without a cause";
  (match parent (Temporal.Error.forward_filtered ~message:"offline") with
  | { cause = Some { cause = Some
        { info = Protocol.Application { type_name = "child_workflow"; details = []; _ };
          message = "offline"; _ }; _ }; _ } -> ()
  | _ -> failwith "default filter retained application details or type");
  (* A layer without failure info must not replace the retryable leaf
     with the outer activity's exhausted retry state. *)
  let absent = { activity with info = Protocol.Absent } in
  check_direct "missing failure info" { child with cause = Some absent } None;
  let failure = { child with cause = Some { activity with cause = Some absent } } in
  (match parent ~failure (Temporal.Error.forward_filtered ~message:"offline") with
  | { cause = Some { cause = Some
        { info = Protocol.Application { non_retryable = false; _ }; _ }; _ }; _ } -> ()
  | _ -> failwith "filter lost the retry flag behind an absent layer");
  (* An operation token must not cross the boundary, but the public timeout
     classification must agree with the filtered wire cause. *)
  let timeout =
    { application with info = Protocol.Timeout_failure
        { timeout_type = Protocol.Timeout_heartbeat; last_heartbeat_details = [ detail ] } }
  in
  let nexus =
    { application with cause = Some timeout; info = Protocol.Nexus_operation
        { scheduled_event_id = 7L; endpoint = "warehouse"; service = "stock";
          operation = "count"; operation_id = ""; operation_token = "private" } }
  in
  check_direct "timeout" { child with cause = Some timeout } None;
  let failure = { child with cause = Some nexus } in
  let filtered_timeout =
    parent ~failure (fun error ->
        let safe = Temporal.Error.forward_filtered ~message:"expired" error in
        if Temporal.Error.origin safe <> Some (`Timeout `Heartbeat) then
          failwith "filter changed the timeout origin";
        safe)
  in
  let expected_timeout =
    { expected with message = "expired"; info = Protocol.Timeout_failure
        { timeout_type = Protocol.Timeout_heartbeat; last_heartbeat_details = [] } }
  in
  if filtered_timeout <> { sanitized_child with cause = Some expected_timeout } then
    failwith "filter lost the timeout behind a Nexus operation";
  if parent Temporal.Error.forward <> child then failwith "filter mutated history";
  (match parent (fun error -> ignore (Temporal.Error.forward error); error) with
  | { source = "ocaml-temporal"; cause = None; encoded_attributes = None;
      info = Protocol.Application
        { type_name = "Unavailable"; non_retryable = true; details = [ payload ];
          category = Protocol.Application_category_unspecified; next_retry_delay = None }; _ }
    when payload = detail -> ()
  | _ -> failwith "forward changed the default encoding of the original error");
  match parent (fun _ ->
      Temporal.Error.forward
        (Temporal.Error.make ~category:`Workflow ~error_type:"Replacement" ~message:"local" ())) with
  | { message = "local"; cause = None; encoded_attributes = None;
      info = Protocol.Application
        { type_name = "Replacement"; non_retryable = false; details = []; _ }; _ } -> ()
  | _ -> failwith "forwarding a replacement revived the child failure"

(** Confirms child start and terminal resolutions remain distinct jobs while
    sharing one Core sequence number. A repeated start or repeated terminal
    result is still rejected, but the valid two-stage pair is accepted. *)
let test_child_resolution_translation () =
  let translated =
    unwrap "child resolution translation"
      (Native_execution.translate_activation
         (activation
            [
              Protocol.Resolve_child_workflow_start
                {
                  seq = 8L;
                  result = Protocol.Child_start_succeeded "child-run";
                };
              Protocol.Resolve_child_workflow
                {
                  seq = 8L;
                  result = Protocol.Child_completed (Some (protocol_payload "ok"));
                };
            ]))
  in
  if
    translated.jobs
    <> [
         Activation.Resolve_child_workflow_start
           { seq = 8L; result = Ok "child-run" };
         Activation.Resolve_child_workflow
           { seq = 8L; result = Ok (runtime_payload "ok") };
       ]
  then failwith "child start and terminal jobs were not preserved in order";
  expect_error_code "duplicate child start sequence" "invalid_message"
    (Native_execution.translate_activation
       (activation
          [
            Protocol.Resolve_child_workflow_start
              { seq = 8L; result = Protocol.Child_start_succeeded "run-1" };
            Protocol.Resolve_child_workflow_start
              { seq = 8L; result = Protocol.Child_start_succeeded "run-2" };
          ]));
  expect_error_code "duplicate child terminal sequence" "invalid_message"
    (Native_execution.translate_activation
       (activation
          [
            Protocol.Resolve_child_workflow
              { seq = 8L; result = Protocol.Child_completed None };
            Protocol.Resolve_child_workflow
              { seq = 8L; result = Protocol.Child_completed None };
          ]))

(** Converts Core's local-activity backoff result into the dedicated runtime
    job and rounds a sub-millisecond fraction upward so the retry timer cannot
    fire earlier than the requested delay. *)
let test_local_activity_backoff_translation () =
  let translated =
    unwrap "local activity backoff translation"
      (Native_execution.translate_activation
         (activation
            [ Protocol.Resolve_activity
                {
                  seq = 9L;
                  result =
                    Protocol.Backoff
                      {
                        attempt = 2L;
                        backoff_duration = { seconds = 1L; nanoseconds = 1 };
                        original_schedule_time = Some default_timestamp;
                      };
                } ]))
  in
  match translated.jobs with
  | [ Activation.Resolve_local_activity_backoff
        { seq = 9L; attempt = 2L; backoff_milliseconds = 1_001L; _ } ] -> ()
  | _ -> failwith "local activity backoff did not become a retry job"

(** Confirms that a Core signal keeps its complete payload envelope while it
    crosses the semantic bridge. An execution without a matching registration
    fails closed instead of silently acknowledging an event that workflow code
    could not observe; this protects replay by making the missing handler an
    explicit non-retryable workflow failure. *)
let test_signal_workflow_translation_and_activation () =
  let signal_input = protocol_payload "signal-input" in
  let signal_header = protocol_payload "signal-header" in
  let signal =
    Protocol.Signal_workflow
      {
        signal_name = "order_updated";
        input = [ signal_input ];
        identity = "sender";
        headers = [ ("trace", signal_header) ];
      }
  in
  let translated =
    unwrap "signal translation"
      (Native_execution.translate_activation (activation [ signal ]))
  in
  begin match translated.jobs with
  | [
   Activation.Signal_workflow
     {
       signal_name = "order_updated";
       input = [ input ];
       identity = "sender";
       headers = [ ("trace", header) ];
     } ] ->
      if input <> runtime_payload "signal-input" then
        failwith "signal input payload was changed during translation";
      if header <> runtime_payload "signal-header" then
        failwith "signal header payload was changed during translation"
  | _ -> failwith "signal activation did not retain its complete runtime job"
  end;
  let workflow =
    Temporal_base.Definition.make ~name:"native_signal"
      ~input:Temporal_base.Codec.unit ~output:Temporal_base.Codec.unit
      ~implementation:(Some (fun () -> Ok ()))
  in
  let execution = Execution.start workflow () in
  let completion =
    unwrap "signal activation"
      (Native_execution.activate execution (activation [ signal ]))
  in
  begin match completion.commands, completion.task_failure with
  | [], Some { message; _ }
    when String.starts_with ~prefix:"unhandled workflow signal: order_updated "
           message -> ()
  | _ -> failwith "unhandled signal did not fail only the workflow task"
  end

(** Proves the native query slice preserves query identity and executes the
    handler synchronously without running the workflow scheduler. A second
    handler demonstrates that non-empty arguments become a failed query
    result, not a dropped field or workflow failure. *)
let test_query_workflow_translation_and_activation () =
  let query_protocol_payload text = protocol_payload text in
  let query_runtime_payload text = runtime_payload text in
  let query_job ?(arguments = []) ?(headers = []) query_id query_type =
    Protocol.Query_workflow { query_id; query_type; arguments; headers }
  in
  let translated =
    unwrap "query translation"
      (Native_execution.translate_activation
         (activation
            [
              query_job
                ~headers:[ ("trace", query_protocol_payload "header") ]
                "legacy_query"
                "current-state";
            ]))
  in
  begin match translated.jobs with
  | [
   Activation.Query_workflow
     {
       query_id = "legacy_query";
       query_type = "current-state";
       arguments = [];
       headers = [ ("trace", header) ];
     } ] when header = query_runtime_payload "header" ->
      ()
  | _ -> failwith "query activation did not preserve ID, type, or headers"
  end;
  let workflow =
    Temporal_base.Definition.make ~name:"native_query" ~input:Temporal_base.Codec.unit
      ~output:Temporal_base.Codec.unit ~implementation:(Some (fun () -> Ok ()))
  in
  let handler =
    Execution.make_query_handler ~name:"current-state" ~dispatch:(fun query ->
        match query.arguments with
        | [] -> Ok (query_runtime_payload "answer")
        | _ ->
            Error
              (Temporal_base.Error.make ~non_retryable:true ~category:`Workflow
                 ~message:"query arguments are unsupported" ()))
  in
  let execution = Execution.start ~query_handlers:[ handler ] workflow () in
  let completion =
    unwrap "query activation"
      (Native_execution.activate execution
         (activation [ query_job "query-1" "current-state" ]))
  in
  begin match completion.commands with
  | [ Protocol.Query_result { query_id = "query-1"; result = Query_succeeded payload } ]
    when payload = { Protocol.metadata = []; data = Bytes.of_string "answer" } ->
      ()
  | _ -> failwith "query handler did not return a successful query result"
  end;
  let rejected =
    unwrap "query argument rejection"
      (Native_execution.activate execution
         (activation
            [ query_job
                ~arguments:[ query_protocol_payload "unexpected" ] "query-2"
                "current-state" ]))
  in
  begin match rejected.commands with
  | [ Protocol.Query_result { query_id = "query-2"; result = Query_failed failure } ]
    when Protocol.failure_non_retryable failure ->
      ()
  | _ -> failwith "query arguments were not returned as a failed query result"
  end;
  let query_activation =
    activation [ query_job "query-expected" "current-state" ]
  in
  let query_completion query_id =
    Protocol.
      {
        run_id = "run-native-translation";
        versioning_behavior = None; task_failure = None;
        commands =
          [ Query_result
              { query_id; result = Query_succeeded (protocol_payload "answer") } ];
      }
  in
  expect_error_code "stray query result" "invalid_message"
    (Native_execution.validate_completion_for_activation
       (activation [ Protocol.Fire_timer { seq = 1L } ])
       (query_completion "query-expected"));
  expect_error_code "missing query result" "invalid_message"
    (Native_execution.validate_completion_for_activation query_activation
       { Protocol.run_id = "run-native-translation"; versioning_behavior = None; task_failure = None; commands = [] });
  expect_error_code "mismatched query result" "invalid_message"
    (Native_execution.validate_completion_for_activation query_activation
       (query_completion "query-other"));
  expect_error_code "mixed query activation" "invalid_message"
    (Native_execution.validate_completion_for_activation
       (activation
          [ query_job "query-expected" "current-state";
            Protocol.Fire_timer { seq = 9L } ])
       (query_completion "query-expected"));
  expect_error_code "duplicate query activation ID" "invalid_message"
    (Native_execution.validate_completion_for_activation
       (activation
          [ query_job "query-expected" "current-state";
            query_job "query-expected" "current-state" ])
       (query_completion "query-expected"));
  expect_error_code "extra query result" "invalid_message"
    (Native_execution.validate_completion_for_activation query_activation
       {
         Protocol.run_id = "run-native-translation";
         versioning_behavior = None; task_failure = None;
         commands =
           [ Query_result
               {
                 query_id = "query-expected";
                 result = Query_succeeded (protocol_payload "one");
               };
             Query_result
               {
                 query_id = "query-expected";
                 result = Query_succeeded (protocol_payload "two");
               } ];
       })

(** A query can inspect the owning live scope without draining a paused fiber.
    Both state reads work before and after cancellation; mutation, scoped
    command starts, and cross-Domain reads remain disallowed, and the retained
    handle becomes stale after workflow completion. *)
let test_query_reads_live_scope_status () =
  let scope_ref = ref None in
  let resumes = ref 0 in
  let activity =
    Temporal.Activity.remote ~name:"query-scope-activity"
      ~input:Temporal.Codec.unit ~output:Temporal.Codec.unit
  in
  let child =
    Temporal.Workflow.remote ~name:"query-scope-child"
      ~input:Temporal.Codec.unit ~output:Temporal.Codec.unit
  in
  let workflow =
    Temporal.Workflow.define ~name:"query_scope_status"
      ~input:Temporal.Codec.unit ~output:Temporal.Codec.unit (fun () ->
        match Temporal.Scope.create () with
        | Error error -> Error error
        | Ok scope ->
            scope_ref := Some scope;
            (match Temporal.Workflow.sleep (Temporal.Duration.of_ms 1L) with
            | Error error -> Error error
            | Ok () ->
                incr resumes;
                (match Temporal.Scope.cancel scope with
                | Error error -> Error error
                | Ok () ->
                    Temporal.Workflow.sleep (Temporal.Duration.of_ms 1L))))
  in
  let scope () =
    match !scope_ref with
    | Some scope -> scope
    | None -> failwith "workflow did not create its scope"
  in
  let status_handler =
    Execution.make_query_handler ~name:"scope-status" ~dispatch:(fun _ ->
        match Temporal.Scope.is_cancelled (scope ()) with
        | Ok cancelled -> Ok (runtime_payload (string_of_bool cancelled))
        | Error error -> Error (base_error error))
  in
  let check_handler =
    Execution.make_query_handler ~name:"scope-check" ~dispatch:(fun _ ->
        match Temporal.Scope.check (scope ()) with
        | Ok () -> Ok (runtime_payload "active")
        | Error error when (Temporal.Error.view error).category = `Cancelled ->
            Ok (runtime_payload "cancelled")
        | Error error -> Error (base_error error))
  in
  let read_only_handler =
    Execution.make_query_handler ~name:"scope-read-only" ~dispatch:(fun _ ->
        let scope = scope () in
        let mutation_rejected =
          match Temporal.Scope.cancel scope with Error _ -> true | Ok () -> false
        in
        let scoped_activity_rejected =
          match Temporal.Future.peek (Temporal.Activity.start ~scope activity ()) with
          | Some (Error error) ->
              (Temporal.Error.view error).category = `Defect
          | Some (Ok ()) | None -> false
        in
        let scoped_child_rejected =
          match
            Temporal.Future.peek
              (Temporal.Child_workflow.start ~scope ~id:"query-scope-child" child ())
          with
          | Some (Error error) ->
              (Temporal.Error.view error).category = `Defect
          | Some (Ok ()) | None -> false
        in
        let foreign_read_rejected =
          match Domain.join (Domain.spawn (fun () -> Temporal.Scope.is_cancelled scope)) with
          | Error _ -> true
          | Ok _ -> false
        in
        let foreign_check_rejected =
          match Domain.join (Domain.spawn (fun () -> Temporal.Scope.check scope)) with
          | Error _ -> true
          | Ok () -> false
        in
        if mutation_rejected && scoped_activity_rejected && scoped_child_rejected
           && foreign_read_rejected && foreign_check_rejected then
          Ok (runtime_payload "rejected")
        else
          Error
            (Temporal_base.Error.defect
               ~message:"query bypassed scope ownership"))
  in
  let execution =
    Execution.start ~query_handlers:[ status_handler; check_handler; read_only_handler ]
      (base_workflow workflow) ()
  in
  let activate jobs =
    unwrap "scope query activation"
      (Native_execution.activate execution (activation jobs))
  in
  let expect_timer label (completion : Protocol.completion) =
    match (completion.commands, completion.task_failure) with
    | [ Protocol.Start_timer { seq; _ } ], None -> seq
    | _ -> failwith (label ^ " did not start exactly one timer")
  in
  let expect_query label expected query_type =
    let completion =
      activate
        [ Protocol.Query_workflow
            { query_id = label; query_type; arguments = []; headers = [] } ]
    in
    match (completion.commands, completion.task_failure) with
    | [ Protocol.Query_result
          { query_id; result = Query_succeeded payload } ], None
      when String.equal query_id label
           && payload = protocol_payload expected -> ()
    | _ -> failwith (label ^ " did not return only its query result")
  in
  let first_timer =
    expect_timer "initial scope workflow"
      (activate
         [ Protocol.Initialize_workflow
             {
               workflow_id = "query-scope-workflow";
               workflow_type = "query_scope_status";
               arguments = [];
               randomness_seed = "1";
               attempt = 1;
               context = None;
             } ])
  in
  expect_query "scope-before-cancel" "false" "scope-status";
  expect_query "scope-check-before-cancel" "active" "scope-check";
  expect_query "scope-ownership" "rejected" "scope-read-only";
  if !resumes <> 0 then failwith "query resumed the paused workflow fiber";
  let second_timer =
    expect_timer "scope cancellation"
      (activate [ Protocol.Fire_timer { seq = first_timer } ])
  in
  if !resumes <> 1 then failwith "timer did not resume the workflow once";
  expect_query "scope-after-cancel" "true" "scope-status";
  expect_query "scope-check-after-cancel" "cancelled" "scope-check";
  if !resumes <> 1 then failwith "query resumed the cancelled workflow fiber";
  let finished = activate [ Protocol.Fire_timer { seq = second_timer } ] in
  (match (finished.commands, finished.task_failure) with
  | [ Protocol.Complete_workflow { result = None } ], None -> ()
  | _ -> failwith "scope workflow did not complete after its final timer");
  let stale =
    activate
      [ Protocol.Query_workflow
          { query_id = "scope-stale"; query_type = "scope-status";
            arguments = []; headers = [] } ]
  in
  (match (stale.commands, stale.task_failure) with
  | [ Protocol.Query_result
        { query_id = "scope-stale"; result = Query_failed _ } ], None -> ()
  | _ -> failwith "query accepted a stale scope after workflow completion");
  let stale_check =
    activate
      [ Protocol.Query_workflow
          { query_id = "scope-check-stale"; query_type = "scope-check";
            arguments = []; headers = [] } ]
  in
  (match (stale_check.commands, stale_check.task_failure) with
  | [ Protocol.Query_result
        { query_id = "scope-check-stale"; result = Query_failed _ } ], None -> ()
  | _ -> failwith "query accepted a stale scope check after workflow completion");
  Execution.shutdown execution

(** Proves a native update is translated with its Core correlation fields and
    dispatched through the scheduler boundary. The two jobs exercise
    both validator modes: replay asks the handler to skip validation, while a
    live-style job requests it. The runtime must emit one accepted response and
    one completed response for each update, preserving protocol IDs and output
    payload bytes in source order. *)
let test_update_workflow_translation_and_activation () =
  let validator_runs = ref [] in
  let workflow =
    Temporal_base.Definition.make ~name:"native_update"
      ~input:Temporal_base.Codec.unit ~output:Temporal_base.Codec.unit
      ~implementation:(Some (fun () -> Ok ()))
  in
  let handler =
    Execution.make_update_handler ~name:"set_status"
      ~dispatch:(fun ~run_validator ~on_validated update ->
        on_validated ();
        validator_runs := (update.id, run_validator) :: !validator_runs;
        match update.input with
        | [ payload ] -> (
            match Temporal_base.Codec.decode Temporal_base.Codec.string payload with
            | Error error -> Error error
            | Ok value ->
                Temporal_base.Codec.encode Temporal_base.Codec.string
                  (String.uppercase_ascii value))
        | _ ->
            Error
              (Temporal_base.Error.make ~non_retryable:true ~category:`Workflow
                 ~message:"update input arity was not one" ()))
  in
  let execution = Execution.start ~update_handlers:[ handler ] workflow () in
  let update ~id ~protocol_instance_id ~run_validator =
    Protocol.Do_update
      {
        id;
        protocol_instance_id;
        name = "set_status";
        input = [ json_protocol_payload "ready" ];
        headers = [ ("trace", json_protocol_payload "header") ];
        meta = { Protocol.identity = "client"; update_id = id };
        run_validator;
      }
  in
  let completion =
    unwrap "update activation"
      (Native_execution.activate execution
         (activation
            [ update ~id:"update-live" ~protocol_instance_id:"protocol-live"
                ~run_validator:true;
              update ~id:"update-replay" ~protocol_instance_id:"protocol-replay"
                ~run_validator:false ]))
  in
  let expected_payload = json_protocol_payload "READY" in
  begin match completion.commands with
  | [ Protocol.Update_response
        { protocol_instance_id = "protocol-live"; response = Update_accepted };
      Protocol.Update_response
        {
          protocol_instance_id = "protocol-live";
          response = Update_completed live_payload;
        };
      Protocol.Update_response
        { protocol_instance_id = "protocol-replay"; response = Update_accepted };
      Protocol.Update_response
        {
          protocol_instance_id = "protocol-replay";
          response = Update_completed replay_payload;
        } ]
    when live_payload = expected_payload && replay_payload = expected_payload ->
      ()
  | _ -> failwith "update handler did not emit ordered accepted/completed pairs"
  end;
  let observed = List.sort compare !validator_runs in
  if observed <> [ ("update-live", true); ("update-replay", false) ] then
    failwith "update validator replay flag was not forwarded exactly"

(** Proves that an update is queued behind a resolver that appeared earlier in
    the same activation. The workflow resumes from its first activity, records
    that progress, and parks on a second activity; the update handler must then
    observe that progress and a live workflow context. Inline dispatch would
    see [resumed = false] and would run outside [Workflow_context]. *)
let test_update_dispatch_preserves_activation_order () =
  let resumed = ref false in
  let handler_saw_context = ref false in
  let activity =
    Temporal.Activity.remote ~name:"native_ordering_activity"
      ~input:Temporal.Codec.unit ~output:Temporal.Codec.unit
  in
  let workflow =
    Temporal.Workflow.define ~name:"native_update_order"
      ~input:Temporal.Codec.unit ~output:Temporal.Codec.unit (fun () ->
        let open Temporal.Result_syntax in
        let first = Temporal.Activity.start activity () in
        let* () = Temporal.Future.await first in
        resumed := true;
        let second = Temporal.Activity.start activity () in
        let* () = Temporal.Future.await second in
        Ok ())
  in
  let handler =
    Execution.make_update_handler ~name:"observe_order"
      ~dispatch:(fun ~run_validator:_ ~on_validated _update ->
        on_validated ();
        handler_saw_context := Temporal.Workflow_context.is_active ();
        Temporal_base.Codec.encode Temporal_base.Codec.string "handled")
  in
  let execution =
    Execution.start ~update_handlers:[ handler ] (base_workflow workflow) ()
  in
  let initial =
    unwrap "ordering workflow start"
      (Native_execution.activate execution
         (activation
            [ Protocol.Initialize_workflow
                {
                  workflow_id = "workflow-order";
                  workflow_type = "native_update_order";
                  arguments = [];
                  randomness_seed = "1";
                  attempt = 1;
                  context = None;
                } ]))
  in
  begin match initial.commands with
  | [ Protocol.Schedule_activity { seq = 1L; activity_type; _ } ]
    when String.equal activity_type "native_ordering_activity" ->
      ()
  | _ -> failwith "ordering workflow did not schedule its first activity"
  end;
  if !resumed then failwith "workflow resumed before its first activity resolved";
  let update =
    Protocol.Do_update
      {
        id = "update-order";
        protocol_instance_id = "protocol-order";
        name = "observe_order";
        input = [];
        headers = [];
        meta = { Protocol.identity = "client"; update_id = "update-order" };
        run_validator = true;
      }
  in
  let next =
    unwrap "ordering workflow resolution"
      (Native_execution.activate execution
         (activation
            [ Protocol.Resolve_activity { seq = 1L; result = Protocol.Completed None };
              update ]))
  in
  if not !resumed then
    failwith "resolver continuation did not run before the update handler";
  if not !handler_saw_context then
    failwith "update handler ran outside the workflow context";
  begin match next.commands with
  | [ Protocol.Schedule_activity { seq = 2L; _ };
      Protocol.Update_response
        { protocol_instance_id = "protocol-order"; response = Update_accepted };
      Protocol.Update_response
        {
          protocol_instance_id = "protocol-order";
          response = Update_completed _;
        } ] ->
      ()
  | _ -> failwith "resolver and update commands were not emitted in order"
  end

(** Verifies the two-phase update lifecycle. Validation acknowledgement is
    emitted in the activation that starts a handler, while the handler's
    completion is held until a future it owns resolves in a later activation.
    This is the regression test for the scheduler-owned pending-update map. *)
let test_update_handler_can_suspend () =
  let activity =
    Temporal.Activity.remote ~name:"suspended_update_activity"
      ~input:Temporal.Codec.unit ~output:Temporal.Codec.unit
  in
  let workflow =
    Temporal.Workflow.define ~name:"suspended_update_workflow"
      ~input:Temporal.Codec.unit ~output:Temporal.Codec.unit (fun () ->
        let open Temporal.Result_syntax in
        let* () = Temporal.Future.await (Temporal.Activity.start activity ()) in
        Ok ())
  in
  let handler =
    Execution.make_update_handler ~name:"wait_for_activity"
      ~dispatch:(fun ~run_validator:_ ~on_validated _update ->
        on_validated ();
        match Temporal.Future.await (Temporal.Activity.start activity ()) with
        | Error error -> Error (base_error error)
        | Ok () ->
            Temporal_base.Codec.encode Temporal_base.Codec.string "finished")
  in
  let execution =
    Execution.start ~update_handlers:[ handler ] (base_workflow workflow) ()
  in
  let initial =
    unwrap "suspended update workflow start"
      (Native_execution.activate execution
         (activation
            [ Protocol.Initialize_workflow
                {
                  workflow_id = "suspended-update-workflow";
                  workflow_type = "suspended_update_workflow";
                  arguments = [];
                  randomness_seed = "1";
                  attempt = 1;
                  context = None;
                } ]))
  in
  begin match initial.commands with
  | [ Protocol.Schedule_activity { seq = 1L; _ } ] -> ()
  | _ -> failwith "suspended update workflow did not schedule its first activity"
  end;
  let waiting =
    unwrap "suspended update acknowledgement"
      (Native_execution.activate execution
         (activation
            [ Protocol.Do_update
                {
                  id = "suspended-update";
                  protocol_instance_id = "suspended-update-protocol";
                  name = "wait_for_activity";
                  input = [];
                  headers = [];
                  meta =
                    { Protocol.identity = "client"; update_id = "suspended-update" };
                  run_validator = true;
                } ]))
  in
  begin match waiting.commands with
  | [ Protocol.Update_response
        { protocol_instance_id = "suspended-update-protocol";
          response = Update_accepted };
      Protocol.Schedule_activity { seq = 2L; _ } ] ->
      ()
  | _ ->
      failwith
        "suspended update did not emit activity and acceptance before parking"
  end;
  let duplicate =
    unwrap "duplicate suspended update rejection"
      (Native_execution.activate execution
         (activation
            [ Protocol.Do_update
                {
                  id = "suspended-update-duplicate";
                  protocol_instance_id = "suspended-update-protocol";
                  name = "wait_for_activity";
                  input = [];
                  headers = [];
                  meta =
                    { Protocol.identity = "client";
                      update_id = "suspended-update-duplicate" };
                  run_validator = true;
                } ]))
  in
  begin match duplicate.commands with
  | [ Protocol.Update_response
        { protocol_instance_id = "suspended-update-protocol";
          response = Update_rejected _ } ] ->
      ()
  | _ -> failwith "duplicate pending update protocol ID was not rejected"
  end;
  let resumed =
    unwrap "suspended update completion"
      (Native_execution.activate execution
         (activation
            [ Protocol.Resolve_activity { seq = 2L; result = Protocol.Completed None } ]))
  in
  begin match resumed.commands with
  | [ Protocol.Update_response
        { protocol_instance_id = "suspended-update-protocol";
          response = Update_completed payload } ]
    when payload = json_protocol_payload "finished" ->
      ()
  | _ -> failwith "suspended update did not complete after its future resolved"
  end

(** Confirms that both malformed identity forms are rejected before a signal
    can become runtime state.  OCaml strings may contain arbitrary bytes, so
    this exercises the boundary that JSON received from Rust cannot express
    for invalid UTF-8 but an in-process caller could otherwise bypass. *)
let test_signal_identity_validation () =
  let signal identity =
    Protocol.Signal_workflow
      {
        signal_name = "order_updated";
        input = [];
        identity;
        headers = [];
      }
  in
  let expect_rejected label identity =
    match Native_execution.translate_activation (activation [ signal identity ]) with
    | Ok _ -> failwith (label ^ " signal identity was accepted")
    | Error error ->
        let view = Native_execution.error_view error in
        if not (String.equal view.code "invalid_message") then
          failwith (label ^ " returned the wrong error code");
        (* Invalid UTF-8 is rejected by the lower-level JSON foundation, which
           retains the exact array element and field location. *)
        if not (String.equal view.path "$.jobs[0].identity") then
          failwith (label ^ " returned the wrong error path")
  in
  expect_rejected "NUL" "sender\000";
  expect_rejected "invalid UTF-8" (String.make 1 (Char.chr 0xff))

(** Confirms cancellation and cache-removal facts are retained instead of being
    silently lost by marker-only runtime jobs. *)
let test_cancellation_and_eviction () =
  let cancelled =
    activation
      [
        Protocol.Cancel_workflow { reason = "operator requested cancellation" };
      ]
  in
  let translated =
    unwrap "cancellation translation"
      (Native_execution.translate_activation cancelled)
  in
  if translated.jobs <> [ Activation.Cancel_workflow ] then
    failwith "cancellation job was not translated";
  if translated.cancellation_reason <> Some "operator requested cancellation"
  then failwith "cancellation reason was discarded";
  let eviction =
    activation ~timestamp:None
      [
        Protocol.Remove_from_cache
          { message = "cache pressure"; reason = Protocol.Cache_full };
      ]
  in
  let translated =
    unwrap "eviction translation"
      (Native_execution.translate_activation eviction)
  in
  if translated.jobs <> [ Activation.Remove_from_cache ] then
    failwith "eviction marker was not translated";
  match translated.cache_removal with
  | Some
      {
        Native_execution.message = "cache pressure";
        reason = Protocol.Cache_full;
      } ->
      ()
  | _ -> failwith "eviction details were discarded"

(** A completed activation through the runtime produces the protocol's nullable
    result for the canonical unit payload. *)
let test_activate_terminal_completion () =
  let workflow =
    Temporal_base.Definition.make ~name:"native_terminal"
      ~input:Temporal_base.Codec.unit ~output:Temporal_base.Codec.unit
      ~implementation:(Some (fun () -> Ok ()))
  in
  let execution = Execution.start workflow () in
  let completion =
    unwrap "terminal activation"
      (Native_execution.activate execution
         (activation
            [
              Protocol.Initialize_workflow
                {
                  workflow_id = "workflow-native";
                  workflow_type = "native_terminal";
                  arguments = [];
                  randomness_seed = "1";
                  attempt = 1;
                  context = None;
                };
            ]))
  in
  match completion.commands with
  | [ Protocol.Complete_workflow { result = None } ] -> ()
  | _ -> failwith "unit workflow did not produce nullable protocol completion"

(** Runs a public unit workflow through the production native activation
    adapter, including a second activation when the workflow starts a timer.
    A successful case must emit a terminal completion, never a task failure. *)
let run_map_error_native_case ~label ~expects_timer implementation =
  let workflow =
    Temporal.Workflow.define ~name:label ~input:Temporal.Codec.unit
      ~output:Temporal.Codec.unit implementation
  in
  let execution = Execution.start (base_workflow workflow) () in
  let activate jobs =
    unwrap label
      (Native_execution.activate execution (activation ~is_replaying:false jobs))
  in
  let initial =
    activate
      [ Protocol.Initialize_workflow
          {
            workflow_id = label;
            workflow_type = label;
            arguments = [];
            randomness_seed = "1";
            attempt = 1;
            context = None;
          } ]
  in
  let completion =
    if expects_timer then
      match (initial.commands, initial.task_failure) with
      | [ Protocol.Start_timer { seq; _ } ], None ->
          activate [ Protocol.Fire_timer { seq } ]
      | _, Some failure ->
          failwith (label ^ " failed before its timer: " ^ failure.message)
      | _ -> failwith (label ^ " did not start exactly one timer")
    else initial
  in
  (match (completion.commands, completion.task_failure) with
  | [ Protocol.Complete_workflow { result = None } ], None -> ()
  | _, Some failure ->
      failwith (label ^ " failed its workflow task: " ^ failure.message)
  | _ -> failwith (label ^ " did not complete successfully"));
  Execution.shutdown execution

(** A mapped successful future must not call an error-only callback, whether
    it is awaited before the observer runs or after another activation. The
    callback raises to expose a false invocation as a workflow task failure. *)
let test_future_map_error_success () =
  List.iter
    (fun ready_before_await ->
      let mapper_calls = ref 0 in
      let label =
        if ready_before_await then "map_error_ready_success"
        else "map_error_pending_success"
      in
      run_map_error_native_case ~label ~expects_timer:ready_before_await
        (fun () ->
          let mapped =
            Temporal.Future.map_error
              (fun _error ->
                incr mapper_calls;
                failwith "map_error invoked on a successful future")
              (Temporal.Future.all [])
          in
          let open Temporal.Result_syntax in
          let* () =
            if ready_before_await then
              Temporal.Workflow.sleep (Temporal.Duration.of_ms 1L)
            else Ok ()
          in
          match Temporal.Future.await mapped with
          | Ok [] -> Ok ()
          | Ok _ -> failwith "empty aggregate returned a value"
          | Error error -> Error error);
      if !mapper_calls <> 0 then
        failwith (label ^ " invoked its error mapper"))
    [ false; true ];
  let run_delayed ~nested =
    let mapper_calls = ref 0 in
    let label =
      if nested then "map_error_nested_delayed_success"
      else "map_error_delayed_success"
    in
    run_map_error_native_case ~label ~expects_timer:true (fun () ->
        let source =
          Temporal.Workflow.start_sleep (Temporal.Duration.of_ms 1L)
        in
        let source =
          if nested then Temporal.Future.map Fun.id source else source
        in
        let mapped =
          Temporal.Future.map_error
            (fun _error ->
              incr mapper_calls;
              failwith "map_error invoked on a successful timer")
            source
        in
        let mapped =
          if nested then Temporal.Future.map Fun.id mapped else mapped
        in
        match Temporal.Future.await mapped with
        | Ok () -> Ok ()
        | Error error -> Error error);
    if !mapper_calls <> 0 then
      failwith (label ^ " invoked its error mapper")
  in
  run_delayed ~nested:false;
  run_delayed ~nested:true

(** A real ready failure still runs the mapper exactly once and propagates its
    chosen typed error through the native workflow completion. *)
let test_future_map_error_failure () =
  let activity =
    Temporal.Activity.remote ~name:"map_error_invalid_queue"
      ~input:Temporal.Codec.unit ~output:Temporal.Codec.unit
  in
  let mapper_calls = ref 0 in
  run_map_error_native_case ~label:"map_error_real_failure"
    ~expects_timer:false (fun () ->
      let mapped =
        Temporal.Future.map_error
          (fun _error ->
            incr mapper_calls;
            Temporal.Error.defect ~message:"mapped invalid task queue")
          (Temporal.Activity.start ~task_queue:"" activity ())
      in
      match Temporal.Future.await mapped with
      | Error error
        when String.equal (Temporal.Error.message error)
               "mapped invalid task queue" ->
          Ok ()
      | Error _ -> failwith "error mapper returned an unexpected error"
      | Ok () -> failwith "invalid activity queue unexpectedly succeeded");
  if !mapper_calls <> 1 then
    failwith "real failure did not invoke its mapper exactly once"

(** Proves that the native activation adapter installs Core's deterministic
    timestamp before the workflow implementation runs. The implementation
    reads the public [Temporal.Workflow.now] API and compares both integer
    components, so a missing or stale context timestamp produces a workflow
    failure rather than a false-positive completion. *)
let test_activate_installs_workflow_time () =
  let timestamp : Protocol.timestamp =
    { seconds = 123L; nanoseconds = 456_789_012 }
  in
  let workflow =
    Temporal_base.Definition.make ~name:"native_workflow_time"
      ~input:Temporal_base.Codec.unit ~output:Temporal_base.Codec.unit
      ~implementation:
        (Some
           (fun () ->
             match Temporal.Workflow.now () with
             | Error error ->
                 Error
                   (Temporal_base.Error.defect
                      ~message:
                        ("workflow clock was unavailable: "
                        ^ Temporal.Error.message error))
             | Ok instant
               when Int64.equal (Temporal.Time.seconds instant) timestamp.seconds
                    && Int.equal (Temporal.Time.nanoseconds instant)
                         timestamp.nanoseconds ->
                 Ok ()
             | Ok _ ->
                 Error
                   (Temporal_base.Error.defect
                      ~message:
                        "workflow clock did not match the activation timestamp")))
  in
  let execution = Execution.start workflow () in
  let completion =
    unwrap "workflow time activation"
      (Native_execution.activate execution
         (activation ~timestamp:(Some timestamp)
            [
              Protocol.Initialize_workflow
                {
                  workflow_id = "workflow-time";
                  workflow_type = "native_workflow_time";
                  arguments = [];
                  randomness_seed = "1";
                  attempt = 1;
                  context = None;
                };
            ]))
  in
  match completion.commands with
  | [ Protocol.Complete_workflow { result = None } ] -> ()
  | [ Protocol.Fail_workflow { failure } ] ->
      failwith ("workflow time implementation failed: " ^ failure.message)
  | _ -> failwith "workflow time activation did not complete with unit result"

(** Proves the native adapter installs task-local worker deployment metadata
    before workflow code runs. *)
let test_activate_installs_deployment_metadata () =
  let metadata =
    Some
      {
        Protocol.available_internal_flags = [];
        history_size_bytes = "0";
        continue_as_new_suggested = false;
        deployment_version_for_current_task =
          Some { deployment_name = "orders"; build_id = "build-42" };
        last_sdk_version = "test";
        suggest_continue_as_new_reasons = [];
        target_worker_deployment_version_changed = false;
      }
  in
  let observed = ref [] in
  let workflow =
    Temporal_base.Definition.make ~name:"native_workflow_deployment"
      ~input:Temporal_base.Codec.unit ~output:Temporal_base.Codec.unit
      ~implementation:
        (Some
           (fun () ->
             observed :=
               !observed @ [ Temporal.Workflow.current_deployment_version () ];
             match Temporal.Workflow.sleep (Temporal.Duration.of_ms 1L) with
             | Ok () ->
                 observed :=
                   !observed
                   @ [ Temporal.Workflow.current_deployment_version () ];
                 Ok ()
             | Error error ->
                 Error
                   (Temporal_base.Error.defect
                      ~message:(Temporal.Error.message error))))
  in
  let execution = Execution.start workflow () in
  let first_completion =
    unwrap "workflow deployment activation"
      (Native_execution.activate execution
         (activation ?metadata
            [ Protocol.Initialize_workflow
                {
                  workflow_id = "workflow-deployment";
                  workflow_type = "native_workflow_deployment";
                  arguments = [];
                  randomness_seed = "1";
                  attempt = 1;
                  context = None;
                } ]))
  in
  begin match !observed with
  | [ Some { Temporal.Workflow.deployment_name = "orders"; build_id = "build-42" } ] -> ()
  | _ -> failwith "native adapter did not install deployment metadata"
  end;
  let second_completion =
    unwrap "workflow deployment timer activation"
      (Native_execution.activate execution
         (activation ?metadata:None [ Protocol.Fire_timer { seq = 1L } ]))
  in
  begin match first_completion.commands with
  | [ Protocol.Start_timer { seq = 1L; _ } ] -> ()
  | _ -> failwith "deployment metadata workflow did not schedule its timer"
  end;
  begin match second_completion.commands, !observed with
  | [ Protocol.Complete_workflow { result = None } ],
    [ Some { Temporal.Workflow.deployment_name = "orders"; build_id = "build-42" }; None ] -> ()
  | _ -> failwith "native adapter retained stale deployment metadata"
  end

(** Proves the native adapter installs replay state and patch notifications
    before entering workflow code. The replayed body must take the new branch
    only because Core supplied the marker, then return the marker command in
    the same activation completion. *)
let test_activate_installs_workflow_patch_state () =
  let observed = ref None in
  let workflow =
    Temporal_base.Definition.make ~name:"native_workflow_patch"
      ~input:Temporal_base.Codec.unit ~output:Temporal_base.Codec.unit
      ~implementation:
        (Some
           (fun () ->
             observed := Some (Temporal.Workflow.patched ~id:"native.patch");
             Ok ()))
  in
  let execution = Execution.start workflow () in
  let completion =
    unwrap "workflow patch activation"
      (Native_execution.activate execution
         (activation ~is_replaying:true
            [ Protocol.Initialize_workflow
                {
                  workflow_id = "workflow-patch";
                  workflow_type = "native_workflow_patch";
                  arguments = [];
                  randomness_seed = "1";
                  attempt = 1;
                  context = None;
                };
              Protocol.Notify_has_patch { patch_id = "native.patch" } ]))
  in
  if !observed <> Some true then
    failwith "native adapter did not install replay patch state before workflow code";
  match completion.commands with
  | [ Protocol.Set_patch_marker
        { patch_id = "native.patch"; deprecated = false };
      Protocol.Complete_workflow { result = None } ] -> ()
  | _ -> failwith "native patch activation emitted unexpected commands"

(** Proves the native adapter preserves the deprecated marker bit emitted by
    the public lifecycle API. A history notification may precede deprecation:
    it selects replay state without fixing which marker mode new code emits. *)
let test_activate_emits_deprecated_workflow_patch () =
  let workflow =
    Temporal_base.Definition.make ~name:"native_workflow_patch_deprecation"
      ~input:Temporal_base.Codec.unit ~output:Temporal_base.Codec.unit
      ~implementation:
        (Some
           (fun () ->
             Temporal.Workflow.deprecate_patch ~id:"native.patch";
             Ok ()))
  in
  let execution = Execution.start workflow () in
  let completion =
    unwrap "workflow patch deprecation activation"
      (Native_execution.activate execution
         (activation ~is_replaying:true
            [ Protocol.Initialize_workflow
                {
                  workflow_id = "workflow-patch-deprecation";
                  workflow_type = "native_workflow_patch_deprecation";
                  arguments = [];
                  randomness_seed = "1";
                  attempt = 1;
                  context = None;
                };
              Protocol.Notify_has_patch { patch_id = "native.patch" } ]))
  in
  match completion.commands with
  | [ Protocol.Set_patch_marker
        { patch_id = "native.patch"; deprecated = true };
      Protocol.Complete_workflow { result = None } ] -> ()
  | _ -> failwith "native patch deprecation emitted unexpected commands"

(** Cache eviction acknowledges Core without running or emitting workflow
    commands, while retaining the exact run identity. *)
let test_activate_eviction_completion () =
  let workflow =
    Temporal_base.Definition.make ~name:"native_eviction"
      ~input:Temporal_base.Codec.unit ~output:Temporal_base.Codec.unit
      ~implementation:(Some (fun () -> Ok ()))
  in
  let execution = Execution.start workflow () in
  let completion =
    unwrap "eviction activation"
      (Native_execution.activate execution
         (activation ~timestamp:None
            [
              Protocol.Remove_from_cache
                { message = "cache miss"; reason = Protocol.Cache_miss };
            ]))
  in
  if completion.run_id <> "run-native-translation" || completion.commands <> []
  then failwith "eviction completion did not preserve the empty acknowledgement"

(** Confirms timer conversion keeps exact millisecond ordering and rejects
    negative or out-of-range sequence values without exceptions. *)
let test_command_order_and_validation () =
  let commands =
    Native_execution.completion_of_commands ~run_id:"run-native-translation"
      [
        Activation.Start_timer { seq = 9L; milliseconds = 1_234L };
        Activation.Cancel_timer { seq = 9L };
        Activation.Cancel_workflow_execution;
      ]
  in
  let completion = unwrap "timer command conversion" commands in
  begin match completion.commands with
  | [
   Protocol.Start_timer
     {
       seq = 9L;
       start_to_fire_timeout = { seconds = 1L; nanoseconds = 234_000_000 };
     };
   Protocol.Cancel_timer { seq = 9L };
   Protocol.Cancel_workflow_execution;
  ] ->
      ()
  | _ -> failwith "command order or duration conversion differed"
  end;
  expect_error_code "negative timer" "invalid_message"
    (Native_execution.command_to_protocol
       (Activation.Start_timer { seq = 1L; milliseconds = -1L }));
  expect_error_code "too-large sequence" "invalid_message"
    (Native_execution.command_to_protocol
       (Activation.Cancel_timer { seq = 4_294_967_296L }))

  ;
  let continue_completion =
    unwrap "continue-as-new command conversion"
      (Native_execution.completion_of_commands ~run_id:"run-native-translation"
         [ Activation.Continue_as_new
             { workflow_type = "native"; input = []; memo = [];
               options = Activation.Continue_as_new_options.none } ])
  in
  (* A unit continue-as-new input arrives as zero arguments (#819), matching
     other SDKs; the next run's start decodes [[]] back to unit. *)
  (match continue_completion.commands with
  | [ Protocol.Continue_as_new { workflow_type = "native"; input = []; memo = []; options } ]
    when options = Protocol.Continue_as_new_options.none ->
      ()
  | _ -> failwith "continue-as-new command was not translated as terminal");
  (* A non-unit argument whose bytes are [binary/null], such as an option's
     [None], is forwarded as one payload rather than collapsed (#1012). *)
  (match
     (unwrap "continue-as-new command with a null argument"
        (Native_execution.completion_of_commands
           ~run_id:"run-native-translation"
           [
             Activation.Continue_as_new
               { workflow_type = "native"; input = [ runtime_unit_payload () ]; memo = [];
                 options = Activation.Continue_as_new_options.none };
           ]))
       .commands
   with
  | [ Protocol.Continue_as_new { workflow_type = "native"; input = [ null ]; memo = []; options } ]
    when options = Protocol.Continue_as_new_options.none
         && null.Protocol.metadata = [ ("encoding", Bytes.of_string "binary/null") ]
         && Bytes.length null.data = 0 ->
      ()
  | _ -> failwith "continue-as-new collapsed a null argument");
  let continue_completion =
    unwrap "continue-as-new command with input"
      (Native_execution.completion_of_commands ~run_id:"run-native-translation"
         [
           Activation.Continue_as_new
             { workflow_type = "native"; input = [ runtime_payload "next" ]; memo = [];
               options = Activation.Continue_as_new_options.none };
         ])
  in
  (match continue_completion.commands with
  | [ Protocol.Continue_as_new { workflow_type = "native"; input = [ next ]; memo = []; options } ]
    when options = Protocol.Continue_as_new_options.none
         && next = protocol_payload "next" ->
      ()
  | _ -> failwith "continue-as-new command did not keep its non-unit input");
  (* A memo upsert and the merged memo a successor carries (#1154) cross the
     protocol with their keys and bytes. A repeated or empty key is
     rejected before Core sees it. *)
  (match
     (unwrap "memo upsert and continue-as-new memo"
        (Native_execution.completion_of_commands ~run_id:"run-native-translation"
           [
             Activation.Modify_workflow_properties
               { upserted_memo = [ ("note", runtime_payload "n"); ("draft", runtime_unit_payload ()) ] };
             Activation.Continue_as_new
               { workflow_type = "native"; input = [];
                 memo = [ ("note", runtime_payload "n") ];
                 options = Activation.Continue_as_new_options.none };
           ]))
       .commands
   with
  | [ Protocol.Modify_workflow_properties { upserted_memo };
      Protocol.Continue_as_new { memo = [ ("note", carried) ]; _ } ]
    when List.sort compare (List.map fst upserted_memo) = [ "draft"; "note" ]
         && List.assoc "note" upserted_memo = protocol_payload "n"
         && carried = protocol_payload "n" ->
      ()
  | _ -> failwith "memo commands were not translated");
  expect_error_code "repeated memo key" "invalid_message"
    (Native_execution.command_to_protocol
       (Activation.Modify_workflow_properties
          { upserted_memo = [ ("k", runtime_payload "a"); ("k", runtime_payload "b") ] }));
  expect_error_code "empty continue-as-new memo key" "invalid_message"
    (Native_execution.command_to_protocol
       (Activation.Continue_as_new
          { workflow_type = "native"; input = []; memo = [ ("", runtime_payload "a") ];
            options = Activation.Continue_as_new_options.none }))

(** Activity commands retain every Core-required field through translation, and
    malformed timeout/identity options fail before a completion is returned. *)
let test_activity_command_translation_and_validation () =
  let input = runtime_unit_payload () in
  let command =
    Activation.Schedule_activity
      {
        seq = 1L;
        activity_id = "lookup-1";
        activity_type = "lookup";
        task_queue = "activities";
        arguments = [ input ];
        schedule_to_close_timeout = Some 30_000L;
        schedule_to_start_timeout = None;
        start_to_close_timeout = Some 10_000L;
        heartbeat_timeout = None;
        retry_policy = None;
        priority = None;
        cancellation_type = Activation.Wait_cancellation_completed;
        do_not_eagerly_execute = true;
      }
  in
  let translated =
    unwrap "activity command translation"
      (Native_execution.command_to_protocol command)
  in
  begin match translated with
  | Protocol.Schedule_activity
      {
        seq = 1L;
        activity_id = "lookup-1";
        activity_type = "lookup";
        task_queue = "activities";
        arguments = [ argument ];
        schedule_to_close_timeout =
          Some { seconds = 30L; nanoseconds = 0 };
        schedule_to_start_timeout = None;
        start_to_close_timeout = Some { seconds = 10L; nanoseconds = 0 };
        heartbeat_timeout = None;
        retry_policy = None;
        priority = None;
        cancellation_type = Protocol.Wait_cancellation_completed;
        do_not_eagerly_execute = true;
      }
    when argument =
      {
        Protocol.metadata = [ ("encoding", Bytes.of_string "binary/null") ];
        data = Bytes.empty;
      } ->
      ()
  | _ -> failwith "activity command fields were not preserved"
  end;
  expect_error_code "activity timeout requirement" "invalid_message"
    (Native_execution.command_to_protocol
       (Activation.Schedule_activity
          {
            seq = 2L;
            activity_id = "lookup-2";
            activity_type = "lookup";
            task_queue = "activities";
            arguments = [ input ];
            schedule_to_close_timeout = None;
            schedule_to_start_timeout = None;
            start_to_close_timeout = None;
            heartbeat_timeout = None;
            retry_policy = None;
            priority = None;
            cancellation_type = Activation.Try_cancel;
            do_not_eagerly_execute = false;
          }));
  expect_error_code "negative activity timeout" "invalid_message"
    (Native_execution.command_to_protocol
       (Activation.Schedule_activity
          {
            seq = 3L;
            activity_id = "lookup-3";
            activity_type = "lookup";
            task_queue = "activities";
            arguments = [ input ];
            schedule_to_close_timeout = None;
            schedule_to_start_timeout = None;
            start_to_close_timeout = Some (-1L);
            heartbeat_timeout = None;
            retry_policy = None;
            priority = None;
            cancellation_type = Activation.Try_cancel;
            do_not_eagerly_execute = false;
          }));
  expect_error_code "empty activity queue" "invalid_message"
    (Native_execution.command_to_protocol
       (Activation.Schedule_activity
          {
            seq = 4L;
            activity_id = "lookup-4";
            activity_type = "lookup";
            task_queue = "";
            arguments = [ input ];
            schedule_to_close_timeout = Some 1L;
            schedule_to_start_timeout = None;
            start_to_close_timeout = None;
            heartbeat_timeout = None;
            retry_policy = None;
            priority = None;
            cancellation_type = Activation.Try_cancel;
            do_not_eagerly_execute = false;
          }));
  expect_error_code "invalid UTF-8 activity queue" "invalid_message"
    (Native_execution.command_to_protocol
       (Activation.Schedule_activity
          {
            seq = 5L;
            activity_id = "lookup-5";
            activity_type = "lookup";
            task_queue = String.make 1 (Char.chr 0xff);
            arguments = [ input ];
            schedule_to_close_timeout = Some 1L;
            schedule_to_start_timeout = None;
            start_to_close_timeout = None;
            heartbeat_timeout = None;
            retry_policy = None;
            priority = None;
            cancellation_type = Activation.Try_cancel;
            do_not_eagerly_execute = false;
          }));
  expect_error_code "overlong activity ID" "invalid_message"
    (Native_execution.command_to_protocol
       (Activation.Schedule_activity
          {
            seq = 6L;
            activity_id = String.make 65_537 'x';
            activity_type = "lookup";
            task_queue = "activities";
            arguments = [ input ];
            schedule_to_close_timeout = Some 1L;
            schedule_to_start_timeout = None;
            start_to_close_timeout = None;
            heartbeat_timeout = None;
            retry_policy = None;
            priority = None;
            cancellation_type = Activation.Try_cancel;
            do_not_eagerly_execute = false;
          }));
  begin match
    unwrap "child command translation"
      (Native_execution.command_to_protocol
         (Activation.Start_child_workflow
            { task_queue = None; parent_close_policy = None;
              seq = 2L;
              id = "child/1";
              name = "child";
              input = [];
              retry_policy = None;
              cancellation_type = Activation.Child_abandon;
              execution_timeout = None; run_timeout = None; task_timeout = None; id_reuse_policy = None;
          memo = None; search_attributes = None;
            }))
  with
  | Protocol.Start_child_workflow
      { task_queue = None; parent_close_policy = None;
        seq = 2L;
        workflow_id = "child/1";
        workflow_type = "child";
        (* A unit child input is sent as zero payloads (#819). *)
        input = [];
        retry_policy = None;
        cancellation_type = Protocol.Child_abandon;
        execution_timeout = None; run_timeout = None; task_timeout = None; id_reuse_policy = None;
          memo = None; search_attributes = None;
      } ->
      ()
  | _ -> failwith "child command fields were not preserved"
  end;
  begin match
    unwrap "child command translation with input"
      (Native_execution.command_to_protocol
         (Activation.Start_child_workflow
            { task_queue = None; parent_close_policy = None;
              seq = 3L;
              id = "child/2";
              name = "child";
              input = [ runtime_payload "argument" ];
              retry_policy = None;
              cancellation_type = Activation.Child_abandon;
              execution_timeout = None; run_timeout = None; task_timeout = None; id_reuse_policy = None;
          memo = None; search_attributes = None;
            }))
  with
  | Protocol.Start_child_workflow { input = [ child_input ]; _ }
    when child_input = protocol_payload "argument" ->
      ()
  | _ -> failwith "child command did not keep its non-unit input"
  end;
  begin match
    unwrap "child cancellation translation"
      (Native_execution.command_to_protocol
         (Activation.Cancel_child_workflow
            { seq = 2L; reason = "stop child" }))
  with
  | Protocol.Cancel_child_workflow { seq = 2L; reason = "stop child" } -> ()
  | _ -> failwith "child cancellation fields were not preserved"
  end;
  expect_error_code "empty child cancellation reason" "invalid_message"
    (Native_execution.command_to_protocol
       (Activation.Cancel_child_workflow { seq = 2L; reason = "" }));
  (* Metadata values are arbitrary bytes (#1048): a payload received with a
     binary value can be returned unchanged, while keys keep the outbound
     identifier rule. *)
  let binary_metadata : Temporal_base.Codec.payload =
    {
      Temporal_base.Payload.metadata =
        [ ("encoding", "binary/plain"); ("nonce", "\255\000") ];
      data = Bytes.empty;
    }
  in
  begin match
    unwrap "binary metadata completion"
      (Native_execution.command_to_protocol
         (Activation.Complete_workflow binary_metadata))
  with
  | Protocol.Complete_workflow { result = Some { metadata; _ } }
    when List.assoc_opt "nonce" metadata = Some (Bytes.of_string "\255\000") ->
      ()
  | _ -> failwith "binary metadata value was not sent losslessly"
  end;
  (* A NUL in a key satisfies the bridge protocol's key rule, so a payload
     received from another SDK can be returned unchanged (#1048). *)
  let nul_metadata_key : Temporal_base.Codec.payload =
    {
      Temporal_base.Payload.metadata = [ ("nul\000key", "value") ];
      data = Bytes.empty;
    }
  in
  begin match
    unwrap "NUL metadata key completion"
      (Native_execution.command_to_protocol
         (Activation.Complete_workflow nul_metadata_key))
  with
  | Protocol.Complete_workflow { result = Some { metadata; _ } }
    when List.assoc_opt "nul\000key" metadata = Some (Bytes.of_string "value") ->
      ()
  | _ -> failwith "metadata key with NUL was not sent unchanged"
  end;
  let invalid_metadata_key : Temporal_base.Codec.payload =
    {
      Temporal_base.Payload.metadata = [ ("bad\255key", "value") ];
      data = Bytes.empty;
    }
  in
  expect_error_code "metadata key that is not UTF-8" "invalid_message"
    (Native_execution.command_to_protocol
       (Activation.Complete_workflow invalid_metadata_key));
  let duplicate_metadata : Temporal_base.Codec.payload =
    {
      Temporal_base.Payload.metadata =
        [ ("encoding", "binary/plain"); ("encoding", "binary/plain") ];
      data = Bytes.of_string "payload";
    }
  in
  (match Temporal_base.Codec.decode Temporal_base.Codec.bytes duplicate_metadata with
  | Error _ -> ()
  | Ok _ -> failwith "base codec accepted duplicate payload metadata")

(** Duplicate sequence numbers in one protocol activation are rejected before an
    execution can be mutated. *)
let test_duplicate_sequence_rejected () =
  expect_error_code "duplicate sequence" "invalid_message"
    (Native_execution.translate_activation
       (activation
          [
            Protocol.Fire_timer { seq = 5L };
            Protocol.Resolve_activity
              { seq = 5L; result = Protocol.Completed None };
          ]))

(** An unknown sequence delivered to an already-created runtime becomes one
    typed workflow-task failure, preserving the execution for replay. *)
let test_unknown_sequence_becomes_failure () =
  let workflow =
    Temporal_base.Definition.make ~name:"native_unknown"
      ~input:Temporal_base.Codec.unit ~output:Temporal_base.Codec.unit
      ~implementation:(Some (fun () -> Ok ()))
  in
  let execution = Execution.start workflow () in
  let completion =
    unwrap "unknown sequence activation"
      (Native_execution.activate execution
         (activation [ Protocol.Fire_timer { seq = 99L } ]))
  in
  match completion.commands, completion.task_failure with
  | [], Some { info = Protocol.Application _; _ } ->
      ()
  | _ -> failwith "unknown sequence did not become a protocol failure"

(** Issue #846: [activate_translated] consumes one translation and encodes its
    completion once, returning those canonical bytes. The bytes must equal what
    [Workflow_protocol.encode_completion] produces for the typed completion
    (the document the supervisor used to build by encoding a second time), the
    [activate] convenience path must agree with it, and the bytes must be a
    snapshot that later mutation of the typed completion's payload buffers
    cannot change. *)
let test_activate_translated_encodes_once () =
  (* Every byte value, so the canonical base64 output covers padding and the
     full alphabet rather than only ASCII text. *)
  let output = Bytes.init (64 * 1024 + 1) (fun index -> Char.chr (index land 0xff)) in
  let workflow =
    Temporal_base.Definition.make ~name:"native_single_encode"
      ~input:Temporal_base.Codec.unit ~output:Temporal_base.Codec.bytes
      ~implementation:(Some (fun () -> Ok (Bytes.copy output)))
  in
  let start =
    activation
      [
        Protocol.Initialize_workflow
          {
            workflow_id = "workflow-single-encode";
            workflow_type = "native_single_encode";
            arguments = [];
            randomness_seed = "1";
            attempt = 1;
            context = None;
          };
      ]
  in
  let translated =
    unwrap "single-encode translation" (Native_execution.translate_activation start)
  in
  if translated.source != start then
    failwith "translation did not retain its source activation by reference";
  let checked =
    unwrap "single-encode activation"
      (Native_execution.activate_translated (Execution.start workflow ()) translated)
  in
  let submitted =
    Temporal_protocol.Encoded_workflow_completion.to_string checked.encoded
  in
  (match Protocol.encode_completion checked.completion with
  | Ok expected when String.equal expected submitted -> ()
  | Ok _ -> failwith "retained completion bytes differ from the canonical encoder"
  | Error _ -> failwith "checked completion no longer encodes");
  (* The convenience path translates and activates once more on a fresh
     execution; it must produce the same completion, hence the same bytes. *)
  let typed =
    unwrap "convenience activation" (Native_execution.activate (Execution.start workflow ()) start)
  in
  if typed <> checked.completion then
    failwith "activate and activate_translated produced different completions";
  (match checked.completion.commands with
  | [ Protocol.Complete_workflow { result = Some payload } ] ->
      if not (Bytes.equal payload.data output) then
        failwith "completion payload changed during translation";
      Bytes.fill payload.data 0 (Bytes.length payload.data) 'Z'
  | _ -> failwith "single-encode workflow did not complete with its payload");
  if
    not
      (String.equal submitted
         (Temporal_protocol.Encoded_workflow_completion.to_string checked.encoded))
  then failwith "mutating a typed payload changed the retained completion bytes";
  match Protocol.decode_completion submitted with
  | Ok
      { commands = [ Protocol.Complete_workflow { result = Some payload } ]; _ }
    when Bytes.equal payload.data output ->
      ()
  | _ -> failwith "retained completion bytes do not decode to the original payload"

(** Runs every native-execution translation assertion. *)
let () =
  test_binary_metadata_is_lossless ();
  test_start_metadata_snapshot ();
  test_activation_metadata_and_order ();
  test_retained_payloads_are_copied ();
  test_activity_failure_details_are_preserved ();
  test_child_failure_application_type ();
  test_workflow_failure_application_type ();
  test_untyped_child_start_conflict ();
  test_forward_failure_chain ();
  test_child_resolution_translation ();
  test_local_activity_backoff_translation ();
  test_signal_workflow_translation_and_activation ();
  test_query_workflow_translation_and_activation ();
  test_query_reads_live_scope_status ();
  test_update_workflow_translation_and_activation ();
  test_update_dispatch_preserves_activation_order ();
  test_update_handler_can_suspend ();
  test_signal_identity_validation ();
  test_cancellation_and_eviction ();
  test_activate_terminal_completion ();
  test_future_map_error_success ();
  test_future_map_error_failure ();
  test_activate_installs_workflow_time ();
  test_activate_installs_deployment_metadata ();
  test_activate_installs_workflow_patch_state ();
  test_activate_emits_deprecated_workflow_patch ();
  test_activate_eviction_completion ();
  test_command_order_and_validation ();
  test_activity_command_translation_and_validation ();
  test_duplicate_sequence_rejected ();
  test_unknown_sequence_becomes_failure ();
  test_activate_translated_encodes_once ()
