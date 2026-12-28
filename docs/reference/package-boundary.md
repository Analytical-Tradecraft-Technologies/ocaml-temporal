# Installed package boundary

`temporal-sdk` has one supported OCaml API: the wrapped `Temporal` library.
The native worker implementation, runtime, JSON protocol, mailbox, supervisor,
and C/Rust bridge are implementation details of that library. An application
links `temporal-sdk` and writes ordinary `Temporal.Client`, `Temporal.Worker`,
workflow, activity, and codec code; it does not depend on the implementation
libraries directly.

The [public API map](public-api-map.md) groups every supported `Temporal`
module by execution context and explains which source modules are deliberately
private. Use it alongside this boundary reference when deciding where a new
public helper belongs.

## Three implementation layers

The package dependency graph has three reviewable layers:

1. The native transport layer contains the strict JSON protocol, project-owned
   C ABI, Rust bridge, and Temporal Core integration. It owns foreign memory,
   opaque native handles, Tokio, protobuf conversion, and server I/O.
2. The private OCaml kernel contains the deterministic activation scheduler,
   execution-local state, future kernel, mailbox, and one-owner-Domain SDK
   supervisor. `temporal_sdk_kernel` is the explicit module allow-list through
   which the public implementation reaches that layer and the native layer
   beneath it.
3. The public facade is the installed `Temporal` library. It owns typed codecs,
   labelled arguments, abstract handles, `result`-based failures, and the
   direct-style workflow helpers application authors use.

`lib/public` must not name `Temporal_core_bridge`, `Temporal_protocol`,
`Temporal_runtime`, `Temporal_future_kernel`, or `Sdk_supervisor` directly.
That rule keeps the facade independently readable and prevents a convenient
new helper from quietly acquiring a JSON, native-handle, scheduler-state, or
mailbox dependency. The private `Backend` and `Native_worker` modules translate
between public values and the kernel allow-list; Dune excludes both from the
generated public signature.

## Dune invariant

Every implementation library linked by `lib/public/dune` is declared with:

```lisp
(package temporal-sdk)
```

and has no `public_name`. This applies to:

- `temporal_base`;
- `temporal_protocol`;
- `temporal_core_bridge`;
- `temporal_runtime`;
- `temporal_future_kernel`;
- `temporal_mailbox_processor`;
- `temporal_sdk_kernel`; and
- `temporal_sdk_supervisor`.

Dune therefore installs their archives and interfaces below the package's
reserved `__private__/` directory. They are package-private dependencies of
`temporal-sdk`, not separately installable public Findlib libraries. The public
library remains the only top-level package name an application should request.
The private modules may still be present in an installed artifact because the
public archive needs them at link time; their location and package metadata
prevent normal consumers from importing them by module or library name.

`private_modules` in `lib/public/dune` is complementary: it keeps selected
modules out of the generated `Temporal` signature. It is not a substitute for
the package-private dependency declaration because it cannot hide a separate
library's archive or interface.

The explicit `lib/public/temporal.ml` root is the allow-list for modules
re-exported through `Temporal`; `private_modules` complements that list by
keeping selected implementation files out of the generated signature.

The mailbox and supervisor are not public actor APIs. One supervisor owner
Domain per SDK instance serializes operations on the complete Rust
runtime/client/worker graph; individual client or worker handles do not receive
separate actors. Producer Domains submit typed operations to that owner, and
the blocking supervisor and mailbox entry points must stay off cooperative
workflow or Eio scheduler fibers.

The native bridge follows the same rule. The installed artifact contains the
static archive needed to link an OCaml-owned executable, but does not install
the C header or Rust source. No public type exposes a Rust handle, protobuf,
JSON bridge record, mailbox, supervisor state, or an implementation-library
record. `Payload.t` is intentionally a public record containing codec metadata
and data bytes, so application codecs can construct and inspect payloads
without a private CMI. `Duration.t`, `Codec.t`, `Workflow.t`, and
`Activity.t` are abstract in the installed `Temporal` signature. Worker
adapters use the documented `name`, `input`, `output`, and `implementation`
accessors; they do not rely on record layout.

Seven public types deliberately keep a type equality with a package-private
library so private runtime adapters can pass SDK-owned values through the
facade without unsafe casts:

- `Error.t` equals `Temporal_base.Error.t`. This lets an error carry a private
  snapshot of a received failure through workflow code for
  [`Error.forward`](workflow-failures.md#forwarding-a-failure). Applications
  can inspect its public view but cannot construct or edit the snapshot.
- `Future.t` equals `Temporal_sdk_kernel.Future.t`, an alias of the generic
  `temporal_future_kernel` future;
- `Runtime.t` equals `Temporal_sdk_kernel.Shared_runtime.t`, the shared
  Core runtime handle owned by the application: `Runtime.create` makes it,
  the application releases it with `Runtime.shutdown` after every attached
  client and worker has shut down, and each attached supervisor holds only
  a lease on it;
- `Activity.context` equals `Temporal_base.Activity_context.t`;
- `Activity.async_handle` and `Activity.async_context` equal
  `Temporal_base.Async_activity.handle` and `.context`;
- `Activity.Cancellation.reason` re-exports the variant
  `Temporal_base.Activity_context.cancel_reason`, constructors included.

The first six target types are abstract in their private interfaces. The
public `Temporal` root does not re-export those modules or expose the
representation of those types. Applications can build their own errors
with `Error.make`. `Runtime.t` values come only from `Runtime.create`.
`Activity.Cancellation.reason` has public constructors so activity code
can match on why it was cancelled. The equality lets the private activity
runtime report a reason without a conversion. `Future.mli` exposes no callback or
scheduler lifecycle operation. `Activity.mli` deliberately exposes the
supported activity operations on values the SDK supplies: the context
operations, `Async_context.handle`, and the `Async_handle` completion,
failure, cancellation, and heartbeat functions. [#793](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/issues/793)
tracks auditing these equalities before the v1 freeze. The private libraries
are unavailable through the supported `temporal-sdk` dependency and are not
part of the public API. Public
future values originate from SDK operations such as timers, activities, and
child workflows, or from public combinators over those values. An application
cannot fabricate an arbitrary scheduler-owned future or access its callbacks
or continuations.

## Vendored source builds

An application may build the SDK from source inside its own Dune workspace
instead of installing it, for example as a Git submodule, in a monorepo, or
through `opam monorepo`:

```lisp
; consumer/dune
(vendored_dirs vendor)
```

with this repository at `vendor/temporal/` and executables depending on
`(libraries temporal-sdk)`. In that layout Dune's workspace root is the
consumer's project, which contains neither the bridge scripts nor the Rust
workspace. The bridge rule in `lib/core_bridge/dune` therefore resolves every
path relative to its own directory (`../..` is always the SDK root), and its
writable Cargo fallback is `../../rust-target`, inside the SDK's own build
directory rather than the consumer's build root. An explicit `CARGO_TARGET_DIR`
remains authoritative exactly as in the in-repository build, and
`TEMPORAL_RUST_BRIDGE_DIR`/`TEMPORAL_RUST_BRIDGE_KEY` still select a verified
prebuilt bundle. Building from source requires the same Rust toolchain and
`protoc` as any other source build. The bridge rule forwards Dune's
`%{profile}`: the release profile builds Cargo's optimized `[profile.release]`
and every other profile, including the default dev profile, builds Cargo's dev
profile. Consumers that ship a vendored worker should therefore build it with
`--profile release` (or `-p`).

A vendored SDK's `dune-workspace` is ignored, so the consumer does not inherit
its `(disable_dynamically_linked_foreign_archives true)` context setting. On
Linux and macOS the default is harmless: the bridge rule also produces the
dynamic archive Dune expects, and every Temporal executable links the bridge
statically. On Windows, FlexDLL cannot consume Rust's GNU-style native linker
flags while building that unneeded DLL stub, so Windows consumers must add the
setting to their own `dune-workspace`:

```lisp
(lang dune 3.18)
(context
 (default
  (disable_dynamically_linked_foreign_archives true)))
```

`make test-vendored` (or `make native-test-vendored` on the host) builds and
runs a scratch consumer that vendors a copy of the current checkout this way,
calls the linked bridge through `Temporal.Runtime_info`, and checks that the
fallback Cargo directory did not escape into the consumer's build root. It
compiles the Rust bridge in a fresh workspace, so it is an opt-in check rather
than part of `make test` or the per-commit CI matrix.

## Offline opam source builds

opam runs package builds in a sandbox that denies network access, so a source
build cannot let Cargo download the locked crates or the pinned Temporal Core
Git revision (#778). Each GitHub release therefore publishes
`ocaml-temporal-<tag>-source.tar.gz`, produced by
`scripts/create-source-archive.sh`: the committed tree plus

- `rust/vendor.tar`, the `cargo vendor --locked --versioned-dirs` output for
  exactly the `rust/Cargo.lock` graph, including Temporal Core;
- `rust/vendor-config.toml`, the matching Cargo source replacement for
  crates.io and the Temporal Core Git source, pointing at the relative
  directory `vendor`; and
- `THIRD-PARTY-NOTICES.txt`, the audited licence texts of the redistributed
  Rust packages.

When both `rust/` files are present, `scripts/build-rust-bridge.sh` unpacks
the archive afresh into `vendored-sources/` below the Cargo target directory,
copies the replacement to `vendored-sources/.cargo/config.toml`, and runs every
Cargo command with `--frozen --config <that file>` and
`CARGO_NET_OFFLINE=true`. Cargo then verifies each crate against its vendored
checksums and fails instead of contacting the network if anything is missing.
If only one of the two files is present the archive is incomplete and the build
fails before Cargo runs. A Git checkout has neither file and keeps the normal
`--locked` build, which fetches on first use.

The crates stay in an uncompressed tar file rather than an unpacked `vendor/`
directory because Dune's `source_tree` dependency omits directories whose
names begin with `.` or `_`. Many crates publish such directories (for example
`.github`), and Cargo's checksum verification would reject the incomplete
copy that Dune hands to the bridge rule.

To install a release from source inside the sandbox:

```sh
curl -LO https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/releases/download/<tag>/ocaml-temporal-<tag>-source.tar.gz
# check the file against the release's SHA256SUMS, then:
tar -xzf ocaml-temporal-<tag>-source.tar.gz
opam install ./ocaml-temporal-<version>
```

An opam-repository package uses the same archive as its `url` with the
published SHA-256. The archive needs no Rust download, but the build still
needs the Rust toolchain and `protoc` that `conf-rust-2024` and `conf-protoc`
require. Running `opam install .` from a Git checkout still needs network
access for Cargo, so it works only where the build may reach the network;
installing a release archive is the supported sandboxed path.

CI proves that path with `scripts/check-opam-source-archive.sh`, which unpacks
an archive and runs the package's opam build command,
`dune build -p temporal-sdk -j <jobs>`, inside an opam build sandbox. It uses
opam's own wrapper, `<opam root>/opam-init/hooks/sandbox.sh build`, when the
switch has sandboxing enabled, and otherwise the same macOS `sandbox-exec`
policy: network denied except Unix sockets, and writes denied outside the build
directory, the temporary directories, and the Dune cache. Before building, the
script sends a request to crates.io through the same wrapper and fails if it
succeeds, so a sandbox that does not isolate the network cannot produce a pass.
Cargo runs with a fresh, empty `CARGO_HOME` inside the build directory, as for
a user who has never run Cargo, so a home warmed by the `cargo vendor` that
created the archive cannot hide a source the archive's replacement omits. The
script also clears `CARGO_TARGET_DIR`, `TEMPORAL_RUST_BRIDGE_DIR`/`KEY`, and
`CARGO_NET_OFFLINE`, and fails unless the build leaves a
`temporal-sdk.install` that lists the Rust bridge.

`scripts/check-source-archive-consumer.sh` then takes the downstream view of
that same build (#510). It runs `dune install -p temporal-sdk` from the
unpacked archive into a fresh prefix, as `opam install` copies the
`temporal-sdk.install` files into a switch, and builds the archive's own
`test/fixtures/install-consumer` in a separate Dune root with only that prefix
added to `OCAMLPATH`. The consumer runs the public API witness natively and as
a Dune `(modes byte)` program, the worker-environment probe, and offline replay
of a frozen history. It refuses a switch that already provides `temporal-sdk`,
which could otherwise satisfy the consumer instead of the archive.

The Release workflow gates publication on the exact published file: its
`source-archive` job creates the archive and audited notices once and uploads
them as the `release-source` artifact with the archive's SHA-256; the
`source-archive-check` job (macOS ARM64, OCaml 5.5) and the
`source-archive-check-linux` job (Linux amd64) download that artifact,
confirm the digest, and run both checks; and `publish`, which needs them all,
confirms the digest again before adding the same file to the release. The
Linux job runs under opam's bubblewrap sandbox with
`OCAML_TEMPORAL_OPAM_CHECK_READ_ONLY_CARGO_HOME` set, so Cargo's home is
read-only during the build, as a user's default home is under `opam install`
(#1148). `build-pr.yml` runs the same Linux check as
`opam-source-sandbox-linux` on every tier, pull requests included, because
Linux is the live-qualified platform; the macOS `opam-source-offline` job
runs on master builds only, because of the full optimized Rust build. Run the checks locally with
`opam exec -- sh scripts/check-opam-source-archive.sh <archive> <work-dir>`
followed by `opam exec -- sh scripts/check-source-archive-consumer.sh
<work-dir>`; they need the
locked opam dependencies, Rust and `protoc`, and several gigabytes.
`test/smoke/test_opam_source_archive_check.sh` and
`test/smoke/test_source_archive_consumer_check.sh` check the scripts' own
decisions on every `dune runtest` with stand-ins for opam, its hook, curl, and
dune.

## Regression evidence

The installed-package smoke test is deliberately run against a fresh consumer
directory rather than against the repository source tree:

```sh
make test-install
```

The public signature and module-export policy enforced by that consumer is
described in [Public API compatibility](api-stability.md). The package-boundary
checks below protect installation layout and privacy; the typed witness in
that reference protects the source contract visible to downstream OCaml code.

`test/bridge/test_install.sh` checks both sides of the boundary:

1. it verifies that every implementation archive is below
   `temporal-sdk/__private__/` and that no matching top-level artifact exists;
2. it builds and runs a small consumer that constructs and uses every public
   core value family (payloads, codecs, durations, errors, workflow and
   activity definitions, futures, client operations, and worker lifecycle),
   including `Temporal.Runtime_info`, proving that the public package and
   linked static bridge remain usable; and
3. it separately compiles fixtures that try to name the base, runtime,
   protocol, native-worker, backend, future-kernel, mailbox, supervisor, and
   C/Rust bridge modules through only `(libraries temporal-sdk)`. Each
   compilation must fail because those module paths are not part of the
   consumer's normal include path. The future-kernel fixture specifically
   protects the internal type-identity exception described above.

The repository smoke test also checks each currently listed internal Dune stanza
for the `(package temporal-sdk)` declaration and rejects a future
`public_name`. It rejects direct lower-layer module references or Dune
dependencies from `lib/public`, and it compiles a negative consumer fixture for
`Temporal_sdk_kernel` so the kernel cannot silently become application API.
The normal Dune `runtest` alias, including the OPAM test phase, runs the
install-consumer metadata contract. It parses both OPAM manifests and the Dune
package declaration to require `conf-rust-2024` and `conf-protoc`. This makes
the Cargo/Rust and Protocol Buffers compiler prerequisites explicit during
source-install dependency resolution rather than letting the private bridge
build fail later with a missing executable.
The formatter selects Dune language 3.18 explicitly, matching `dune-project`,
to avoid initializing another workspace and scheduler inside the test action.
Concurrent formatters must not contend over `_build/.lock`. Native tool output
is captured in workspace-local files before CRLF normalization so a failing
parser cannot be hidden by a successful pipeline consumer. Mutation fixtures
cover complete-looking output followed by a tool failure, unavailable project
extensions, CRLF output, and dependency pins attached to the wrong package.
Changes that intentionally publish an implementation component must update
this document, the public API review, and the install regression rather than
silently widening the package surface.
