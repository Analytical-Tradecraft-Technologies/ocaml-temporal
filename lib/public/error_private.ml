(** Adapters between the public and package-private error vocabularies.
    Both name the same immutable error. Rebuilding from its public view here
    would lose the original failure chain and the caller's forwarding choice. *)

(** Passes through a runtime error. Mutable payloads are copied by accessors. *)
let of_base (error : Temporal_base.Error.t) : Error.t = error

(** Retains an opaque error when a callback returns it to the runtime. *)
let to_base (error : Error.t) : Temporal_base.Error.t = error

(** Returns [Ok ()] unless the calling thread runs a read-only callback (an
    update validator or a query handler) of the current workflow, in which
    case the public operation named by [what] receives the runtime's typed
    defect (#513). Operations whose contract returns a result or future call
    this before validating, encoding, or allocating anything, so a rejected
    call mutates nothing; without a current workflow the operation's own
    outside-workflow error applies instead. *)
let check_writable ~what =
  match Temporal_sdk_kernel.Workflow_context_store.current () with
  | None -> Ok ()
  | Some context ->
      Temporal_sdk_kernel.Workflow_context_store.check_writable context ~what
      |> Result.map_error of_base
