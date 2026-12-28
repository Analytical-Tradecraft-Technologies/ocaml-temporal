# OCaml Temporal SDK

[![Build](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/workflows/build.yml/badge.svg?branch=master)](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/workflows/build.yml)

> **Community-maintained and unofficial. Not affiliated with or endorsed by Temporal Technologies, Inc.**

OCaml Temporal SDK is an experimental, pre-`0.1.0` implementation of a
Temporal SDK for OCaml 5. It is intended to let an OCaml application own a
worker that runs deterministic workflow code as well as activities. It is not
only a client for starting a workflow and reading its result.

The API and the native boundary may change while the worker implementation is
completed. The repository is useful today for experimenting with workflow
authoring, deterministic scheduling, typed payloads, the OCaml/Rust bridge,
and the first native worker command slice. It is not yet a drop-in replacement
for the mature Temporal SDKs.

## Architecture in one picture

The final application artifact is an OCaml executable. Rust is a private
static-library implementation detail of that executable; it is not a sidecar
process and it does not own the OCaml application.

```mermaid
flowchart LR
    A["OCaml application<br/>Temporal.Client / Temporal.Worker"]
    B["OCaml workflow runtime<br/>and owner supervisor"]
    C["C stubs<br/>owned byte copies"]
    D["Rust static library<br/>Temporal Core"]
    E["Temporal Server<br/>gRPC and protobuf"]
    A --> B --> C --> D --> E
```

One supervisor owns the Rust runtime, Temporal client, optional worker, and
their native lifetimes for one SDK instance. Public OCaml values do not expose
Rust handles, pointers, Tokio futures, or protobuf types.

OCaml and Rust exchange a small, private, strictly validated JSON protocol.
Both sides validate the complete document, copy bytes at the ownership
boundary, and return bounded typed errors. This JSON is an internal ABI choice:
it is not JSON sent to Temporal Server. Rust alone converts between the private
semantic records and Temporal Core's protobuf/gRPC messages. A workflow payload
may itself use the standard `json/plain` encoding, but Temporal payloads are
opaque bytes and applications may choose another deterministic codec.

## What works now

The live evidence was last audited at master [`7963a9a68e3c`](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/commit/7963a9a68e3c31c876a4c883b290064d40ff9ddc)
(#1142). Its [November 10 Build run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/42926120004)
passed the Linux/native build matrix and the three sharded Linux OCaml 5.5
Temporal/PostgreSQL live jobs. The [live evidence reference](docs/reference/live-acceptance-coverage.md)
links the exact tests, controller commands, and limits; build success on other
platforms does not establish live compatibility there.

| Area | Current evidence and boundary |
| --- | --- |
| Workflow authoring | Typed definitions, codecs, direct-style suspension, futures, conditions, deterministic time/randomness, and cancellation scopes have focused unit/runtime tests. Live fixtures exercise timer/activity/child waits and selected replay paths. |
| Activities | Remote execution, retries, heartbeat details/timeouts, non-immediate retry, retained asynchronous completion, and cooperative cancellation observed at heartbeats (with a worker-shutdown flag) have live scenarios. `smoke.local_activity` live-verifies local activity success; local retry/backoff and cancellation variants have focused tests, not a complete live conformance suite. |
| Child workflows | Success, propagated failure, explicit child cancellation, child retry, and duplicate-ID start failure are live-tested. Separate controllers verify exact parent/child replay after worker replacement and a child failing after replay while its parent recovers. |
| Client and interactions | Exact-run start/wait/cancel/terminate, continue-as-new following, direct and external signals, both query forms, typed update completion, unknown-handler rejection, and external cancellation have live assertions. External signal rejection against a completed target and wrong-run cancellation rejection are also exercised. Reset, visibility, and interaction recovery/deadline coverage remain incomplete. |
| Recovery and patching | Live controllers exercise graceful replacement, forced crash recovery, sticky-cache eviction, parent/child recovery, and marker-free to active, active to deprecated, and deprecated to removed patch histories. These fixtures do not establish arbitrary-history compatibility. |
| Cancellation | [`Temporal.Scope`](docs/reference/workflow-scopes.md) wakes observers and invokes exactly-once cancellation hooks for remote and local activities, child workflows and durable timers started with `~scope` (a scoped timer is cancelled with `Cancel_timer`). This is implemented and focused-tested; it does not preempt an activity callback, and unscoped operations and losing futures are not cancelled implicitly. |
| Native boundary | An OCaml-owned supervisor manages the private C/Rust/Core graph. Focused tests cover copied payloads, strict protocol validation, handle ownership, retryable completion drainage, and shutdown. |

## What is deliberately still pending

- The SDK remains experimental and pre-`0.1.0`. A v1 support/compatibility
  decision is tracked in [#489](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/issues/489);
  implemented or live-tested behavior is not a production support promise.
- HTTP(S) endpoint configuration exists, but public authentication, custom
  trust/mTLS/API-key configuration and secure-endpoint acceptance remain work.
  The live fixture uses a local plaintext Temporal endpoint.
- Running activity callbacks are serialized. A synchronous callback observes
  cancellation only cooperatively, at its heartbeats, and worker shutdown
  through `Activity.Context.is_worker_shutting_down`; an asynchronous handle
  observes cancellation, pause and reset only through the result of
  `Activity.Async_handle.heartbeat`, and worker shutdown through
  `Async_handle.is_worker_shutting_down` and a retryable `"WorkerShutdown"`
  heartbeat error (#1157). Bounded operational shutdown qualification remains
  incomplete.
- By default, `Client.cancel` closes a workflow immediately. A workflow can
  [opt into propagation](docs/reference/durable-operation-policies.md#workflow-cancellation)
  to cancel outstanding remote activities and children according to their
  cancellation policies. Running user compensation code during cancellation
  remains outside the [v1 support policy](docs/reference/v1-support-policy.md)
  ([#514](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/issues/514)).
- Offline replay of binary histories is available through
  [`Temporal.Replay`](docs/guides/workflows.md#replay-recorded-histories-before-deploying)
  and the copyable [replay command example](examples/README.md#replay-recorded-histories-before-deploying);
  JSON-history input, wider history and Server/Core compatibility corpora,
  local-activity recovery, worker deployment routing acceptance,
  suspended-update recovery, and broader failure/load testing remain open.
- Schedules, Nexus, interceptors, workflow side effects, and other parity work
  remain incomplete. Release preflight and package tests exist; release delivery,
  provenance, upgrade rehearsal, and operational qualification are separate gates.

See [feature coverage](docs/reference/feature-coverage.md) for the focused-test
boundary and [live acceptance coverage](docs/reference/live-acceptance-coverage.md)
for named scenarios and reproducible commands. The [generated inventory](docs/reference/live-acceptance-inventory.md)
tracks current controller and fixture definitions without repeating stale start
totals throughout the documentation.

## Quick start

Requirements: Docker with Compose v2 and GNU Make. The normal build and test
path does not require OCaml, Dune, Rust, or Python installed on the host.
Give the Docker VM at least 8 GiB of memory and 20 GB or more of free disk: the
development image is about 4 GB and a full `make verify` grows the bind-mounted
`_build` to roughly 8-9 GB.

```sh
make build                    # build OCaml and the pinned Rust bridge
make test-unit                # codecs, definitions, client/worker API tests
make test-runtime             # deterministic runtime and native adapter tests
make verify                   # version check, lint, all Dune/Rust/bridge tests
make quality                  # pinned Rust quality and spelling tools
make license-check            # permissive dependency audit
make test-temporal-integration # real PostgreSQL + Temporal + two OCaml binaries
make test-temporal-workflow-patching # contract plus three-stage patch lifecycle replay
make test-temporal-parent-child-restart # bilateral exact-run recovery target
```

The default development image uses OCaml 5.2. To try another supported image,
pass `OCAML_VERSION`, for example `make verify OCAML_VERSION=5.5`. The
[quality and security gates](docs/reference/quality-gates.md) are the
authoritative reference for CI triggers, required PR and merge-group checks,
the `master` matrix, Rust artifact sharing, and local checks while Actions is
queued. Each compatibility lane publishes a tested
[compiled OCaml SDK bundle](docs/reference/prebuilt-ocaml.md) for compatible
downstream applications to link without rebuilding the SDK.

Every Dune build, test, and `dune exec` that the Makefile runs is bounded by
`DUNE_JOBS`, because each test executable links the large Rust static library
and parallel links can exhaust a Docker VM's memory. Make also exports the
limit, and the install, prebuilt-consumer and vendored-build checks and the
long-lived Compose workers pass it to their own Dune runs as `-j`, so they use
the same bound on every supported Dune release. Local runs default to
`DUNE_JOBS=2`, chosen for an 8 GiB VM; CI keeps Dune's automatic job count.
On a 4-6 GiB VM, use `DUNE_JOBS=1 CARGO_BUILD_JOBS=2`, for example
`make verify DUNE_JOBS=1 CARGO_BUILD_JOBS=2`; on a large one, `DUNE_JOBS=auto`
restores Dune's default. An explicit `CARGO_BUILD_JOBS` bounds the Rust bridge
build, which otherwise uses Cargo's default parallelism.

### Install from a source checkout

The checked-in package version is `0.1.0~rc.1` (Git tag `v0.1.0-rc.1`).
See the [release workflow guide](docs/reference/release-preflight.md) for build
coverage, prebuilt Rust/OCaml assets, and automated publication. To install the checkout into
an existing OPAM switch, use OCaml 5.2 or newer, Dune 3.18 or newer, and Rust
1.95 or newer, with the Protocol Buffers compiler (`protoc`) available, then
run:

```sh
opam install --with-test .
```

Cargo downloads the locked Rust dependencies during that build, so installing
from a Git checkout needs network access, which opam's default build sandbox
denies. Each release's `ocaml-temporal-<tag>-source.tar.gz` asset vendors those
dependencies and builds offline inside the sandbox; see
[Offline opam source builds](docs/reference/package-boundary.md#offline-opam-source-builds).

The OPAM metadata depends on `conf-rust-2024` and `conf-protoc`, so dependency
resolution checks that `cargo`, a compiler supporting Rust edition 2024, and
`protoc` are available before Dune builds the private native bridge. Cargo
still enforces the package's more specific Rust 1.95 minimum from
`rust/Cargo.toml`. `opam install` builds with Dune's release profile, which
compiles the private Rust bridge with Cargo's optimized release profile; a
plain `dune build` of the checkout uses Cargo's faster-to-build, unoptimized
dev profile. Applications link only the installed `temporal-sdk` library
and use the wrapped `Temporal` module; the native build tools are prerequisites,
not part of the public OCaml API.

Two process constraints apply to applications that link the SDK (see
[Process and linking constraints](docs/guides/workflows.md#process-and-linking-constraints)):

- On Linux and macOS, fork or daemonise before creating any native `Client` or
  `Worker`. Each one spawns an OCaml Domain (a running worker that registers
  activities uses one more; see the Domain budget in `Temporal.Worker`), and
  OCaml 5 rejects `Unix.fork` for
  the rest of the process once any Domain has been spawned. Starting
  subprocesses with `Unix.create_process` or `Unix.open_process*` still works,
  and is the only option on Windows, where `Unix.fork` is unavailable.
- Build native executables or bytecode executables. The Rust bridge is
  installed only as a static archive, so the SDK makes every bytecode link
  (Dune `(modes byte)`, `ocamlfind ocamlc -linkpkg`) use a custom runtime that
  embeds it, with or without a project `dune-workspace`. The toplevel
  (`#require "temporal-sdk"`) and native plugins are not supported.

### The real Temporal smoke

`make test-temporal-integration` starts the pinned Temporal Server and
PostgreSQL containers from a fresh Compose project, checks SQL/frontend health,
runs the Core lifecycle test, then runs a public OCaml worker and an independent
public OCaml client driver. The driver stages the workflows in the
[generated inventory](docs/reference/live-acceptance-inventory.md), waits for
worker-visible readiness before control operations, and checks exact-run terminal
outcomes. The timeout retry fixtures are serialized after the shorter heartbeat
path so a busy callback lane cannot masquerade as a server timeout test.

The audited live jobs passed with Temporal Server 1.32.2 and PostgreSQL 18.6 on
Linux OCaml 5.5. Besides the baseline driver, they executed the restart, crash
recovery, cache eviction, patching, parent/child restart,
child-failure-after-replay, start-metadata, task-failure and shipped-example
controllers and the 22 live regression suites. See the
[live evidence reference](docs/reference/live-acceptance-coverage.md) for
commit-pinned definitions and the exact assertion boundaries.

Each controller owns fixture cleanup. The baseline checks client shutdown and
the worker's graceful-stop marker, and removes the PostgreSQL volume before and
after acceptance. These checks do not measure a shutdown deadline or demonstrate
production durability across infrastructure replacement.

### Workflow-patch replay acceptance

`make test-temporal-workflow-patching` is separate from the baseline smoke. It
first runs `make test-temporal-workflow-patching-contract`, then starts the
same isolated PostgreSQL and Temporal Server topology with a client-only OCaml
driver and separate OCaml worker processes. The driver starts and waits for
exact workflow/run handles; it never registers workflow or activity code.

The live controller proves three real source-replacement cases for one stable
patch ID. First, a legacy worker whose workflow definition contains
no `patched` call reaches a durable timer. Its normalized initial and terminal
histories must contain no patch marker; a fresh patch-aware replacement worker
must report replay and complete the legacy activity branch. Second, a patched
worker starts a new run, whose initial and terminal histories must contain one
non-deprecated marker; a deprecation-only replacement must report replay,
preserve that false marker, and complete the new behavior. Third, a deprecation
worker creates a true marker before a separately compiled source containing no
patch API replays and completes it. Each case uses distinct worker containers,
and the driver requires the exact branch-specific terminal result.

The Docker-free companion checks the checked-in normalized-history,
diagnostics, and controller fixtures and their rejection paths. It does not
build workers, start containers, contact Temporal Server, or establish that a
replay occurred. The complete [PR #348 CI
run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29411260374) is the
corresponding real-server evidence for the original cases; the complete [PR
#356 run](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/29469232271)
verifies the expanded lifecycle cases. Deployment-based routing, arbitrary
historical compatibility, and migration tooling remain separate; legacy
build-ID worker routing is covered by bilateral bridge tests but still needs a
dedicated live routing gate.
See [workflow patching](docs/reference/workflow-patching.md)
for the authoring and replay contract.

### Parent/child restart and replay acceptance

`make test-temporal-parent-child-restart` runs a client-only OCaml binary and
two sequential instances of a worker-only OCaml binary. The controller derives
the exact child run from the exact parent's server history, replaces the worker
while both executions are pending, and validates replay plus terminal
correlation for both runs. The
[acceptance reference](docs/reference/parent-child-restart-replay-acceptance.md)
documents its private checkpoint and evidence boundary. The
[audited live job](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/actions/runs/35469570419/job/105967951226)
also runs `make test-temporal-parent-child-failure-replay`: both executions must
replay before the child fails and the parent returns its recovered result.
The [failure acceptance reference](docs/reference/child-failure-replay-acceptance.md)
explains the additional history assertions.

For manual inspection, use `make temporal-start`, `make temporal-health`,
`make temporal-status`, `make temporal-logs`, and `make temporal-clean`.
Running Compose directly from the repository root is unsupported; the Makefile
selects the fixture and its project directory for you. See the [local stack
reference](docs/reference/local-temporal-stack.md) for the exact acceptance
boundary and cleanup behavior.

## A small workflow example

Workflow code is direct-style OCaml. This example turns one name into a short
two-line message: it asks a separate activity worker to render a greeting and
a next step, records a durable pause, and returns their results together. A
future represents a result that may arrive in a later Temporal activation;
`Future.await` suspends only the current workflow fiber. Expected operational
failures are values, so helpers compose with `result` rather than using
exceptions for control flow.

```ocaml
let render_message =
  Temporal.Activity.remote
    ~name:"ocaml-temporal-example.render-message"
    ~input:Temporal.Codec.string
    ~output:Temporal.Codec.string

let compose_message name =
  let open Temporal.Result_syntax in
  let name = String.trim name in
  if String.equal name "" then
    (* A [`Workflow] error fails the workflow; [Error.defect] would instead
       fail only the workflow task and leave the run retrying. *)
    Error
      (Temporal.Error.make ~category:`Workflow ~non_retryable:true
         ~message:"a name is required" ())
  else
    let greeting =
      Temporal.Activity.start render_message ("greeting:" ^ name)
    in
    let next_step =
      Temporal.Activity.start render_message ("next-step:" ^ name)
    in
    let pause =
      Temporal.Workflow.start_sleep (Temporal.Duration.of_ms 250L)
    in
    let* messages, () =
      Temporal.Future.await
        (Temporal.Future.both (Temporal.Future.all [ greeting; next_step ])
           pause)
    in
    Ok (String.concat "\n" messages)

let compose_message_workflow =
  Temporal.Workflow.define
    ~name:"ocaml-temporal-example.compose-message"
    ~input:Temporal.Codec.string
    ~output:Temporal.Codec.string
    compose_message
```

Both activities and the timer are started before anything is awaited, so
Temporal can make independent progress while replay always sees the same command
order. `compose_message` and its ordinary helpers are just OCaml functions;
only explicit SDK operations such as activity scheduling or a durable timer
create Temporal history commands. This example is covered by the deterministic
runtime and the current native activity/timer command slice; it is not a claim
that every future Temporal feature is complete.

The complete, buildable version is split the way a real deployment often is:

- [Workflow worker](examples/workflow_worker/workflow_worker.ml) registers the
  deterministic workflow and shuts down gracefully on `SIGINT` or `SIGTERM`.
- [Activity worker](examples/activity_worker/activity_worker.ml) registers the
  activity implementation, the appropriate boundary for external work.
- [Client](examples/client/client.ml) connects, starts one exact workflow run,
  waits for its typed terminal result, prints it, and releases the connection.

A separate, self-checking [cancellation example](examples/README.md#cancel-activities-cooperatively)
shows synchronous and asynchronous activities that release an external
reservation idempotently when a workflow cancels them, and a synchronous
activity doing so when its worker shuts down.

A self-checking [idempotency example](examples/README.md#make-side-effects-idempotent)
posts payments to an external ledger that deduplicates by idempotency key
atomically, so a redelivered activity attempt never posts twice and two
identical charges are both posted.

See the [examples guide](examples/README.md) for the startup order, connection
settings, and commands. CI compiles every example executable on every Docker
and native build, except the [Eio example](examples/README.md#use-the-sdk-from-an-eio-program),
whose CI-only dependencies are installed only for the Linux smoke build and
the macOS lane. The Linux live job runs them all against Temporal Server with
`make test-temporal-examples-live`.

See [Writing Workflows in OCaml](docs/guides/workflows.md) for codecs, worker
registration, client handles, child-workflow boundaries, futures, and
determinism rules.

## Logging

The SDK reports application-configurable events through the OCaml `logs`
library. Stable sources include `temporal.sdk.lifecycle`,
`temporal.sdk.bridge`, and `temporal.sdk.workflow`, with structural operation,
error-kind, and elapsed-time tags. The library does not install a reporter or
choose a global log level. Payload bytes, workflow arguments, and bridge JSON
are excluded from log messages. See the [observability reference](docs/reference/observability.md).

## Further documentation

- [Documentation guide and glossary](docs/README.md)
- [Supported public API map](docs/reference/public-api-map.md)
- [Workflow authoring guide](docs/guides/workflows.md)
- [Worker sizing guide](docs/guides/worker-sizing.md)
- [Architecture specification](docs/design/sdk-architecture.md)
- [Implementation roadmap](docs/implementation-roadmap.md)
- [Runtime invariants](docs/reference/runtime-invariants.md)
- [Native Core bridge and ownership](docs/reference/core-bridge.md)
- [Private JSON control protocol](docs/reference/core-protocol.md)
- [Native client JSON protocol](docs/reference/client-protocol.md)
- [Native workflow execution](docs/reference/native-worker-execution.md)
- [Native execution translation](docs/reference/native-execution-translation.md)
- [Native activity protocol and execution](docs/reference/activity-protocol.md)
  and [activity execution lifecycle](docs/reference/native-activity-execution.md)
- [Deterministic workflow time](docs/reference/workflow-time.md)
- [Interactive workflows](docs/reference/interactive-workflows.md) and the
  [native interaction design](docs/design/native-interactions.md)
- [Logging and observability](docs/reference/observability.md)
- [Feature coverage and implementation status](docs/reference/feature-coverage.md)
- [Workflow patching and replay contract](docs/reference/workflow-patching.md)
- [Worker versioning](docs/reference/worker-versioning.md)
- [Live acceptance coverage](docs/reference/live-acceptance-coverage.md)
- [Worker restart and replay acceptance](docs/reference/worker-restart-replay-acceptance.md)
- [Worker restart/replay diagnostic contract](docs/reference/worker-restart-replay-diagnostics.md)
- [Replay bridge](docs/reference/replay-bridge.md)
- [Installed package boundary](docs/reference/package-boundary.md)
- [Local Temporal and PostgreSQL stack](docs/reference/local-temporal-stack.md)
- [Quality and security gates](docs/reference/quality-gates.md)
- [Release checklist and bad-release remediation](docs/reference/release-checklist.md)
- [Dependency and license inventory](docs/dependencies.md)
- [Verified progress](docs/progress.md)
- [Contributing guide](CONTRIBUTING.md) (draft pending maintainer adoption,
  #1140)

## License

Project source is licensed under [Apache-2.0](LICENSE). Dependencies must pass
the repository's permissive-license policy; ordinary GPL, AGPL, LGPL, and
other copyleft or source-available dependencies are prohibited. The only
standing exception is the narrowly reviewed OCaml linking exception documented
in the dependency inventory.

## AI disclosure

AI coding tools were used to generate substantial portions of this project.
All committed code in published releases has been reviewed by the maintainer,
who accepts responsibility for its correctness, security, licensing, and
ongoing maintenance. No unreviewed model output is released.

AI models used to help build this project:

### OpenAI
- GPT-6
- GPT-6.3 Astra
- GPT-6.1 Sol
- GPT-5
- GPT-5.5
- GPT 5.6 Sol
- GPT 5.6 Terra
- GPT 5.6 Luna

### xAI
- Grok 4.5

### Anthropic
- Fable 5
- Fable 5.1
- Opus 4.8
- Opus 5.5
- Sonnet 5
