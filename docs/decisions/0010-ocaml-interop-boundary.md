# ADR 0010: Move the OCaml/Rust boundary to ocaml-interop

- Status: proposed
- Date: 2026-12-01
- Revised: 2026-12-02, after a review against the fork's master at `73cc0e9`
- Decision owners: OCaml Temporal maintainers

## Context

[ADR 0001](0001-temporal-core-c-boundary.md) placed a project-owned C ABI
between OCaml and the Rust bridge. OCaml declares `external`s that call
hand-written stubs in `lib/core_bridge/native_stubs.c`, and those stubs call
the `ocaml_temporal_core_v4_*` functions that `rust/core-bridge/src/abi.rs`
exports. The C layer is about 1,400 lines, and every one of the 66 stubs
repeats the same work: copying inputs, releasing the runtime lock, copying the
owned result into OCaml, and freeing it. It is the only part of the bridge that
neither compiler checks for ownership or GC safety.

[ocaml-interop](https://github.com/Analytical-Tradecraft-Technologies/ocaml-interop)
lets Rust functions be OCaml `external`s directly, with typed conversions and
GC rooting checked by the Rust compiler. The project uses its own fork of the
library. The first draft of this record described the fork at `9f941c6`,
identical to upstream release 0.12.0. By `73cc0e9` the fork had added, among
other fixes:

- `c/lib`, a Dune library named `ocaml_interop_c` that compiles Boxroot and
  the `ocaml-sys` helpers per OCaml version, with a MinGW patch and a CI check
  that the copy matches the `ocaml-boxroot-sys` crate. Its CI builds the Rust
  archive once, without OCaml, and links it with 5.2 through 5.5.
- Releasing the runtime lock without running pending signal handlers, in
  `OCamlRuntime::releasing_runtime` and everywhere else the library releases
  it.
- `OCamlExecutor`, which lets threads that must not enter OCaml submit jobs
  to an OCaml-owned thread.
- `DynBox` values must be `Send + Sync`, and a panic caught by `export` no
  longer leaks its payload.

The repository builds one Rust archive per platform and shares it across every
supported OCaml compiler (5.2 to 5.5). Any replacement must keep that property.
By default, ocaml-interop's dependencies run `ocamlopt` in their Cargo build
scripts and compile C against that compiler's headers, which would tie the Rust
archive to a single OCaml version.

## Decision

Move the boundary to ocaml-interop incrementally, under these rules:

1. **Rust is built once per platform.** The bridge depends on the fork pinned
   by commit, with `default-features = false` and the `without-ocamlopt`
   feature, so Cargo never runs or reads an OCaml compiler. The Rust archive
   then refers to OCaml's runtime API, to Boxroot's functions, and to five
   `ocaml-sys` helpers. The fork's Rust code also declares one runtime
   internal, `caml_num_domains_running`. A per-version C helper must replace
   that declaration before the bridge depends on the fork (see
   [prerequisites](#prerequisites-in-the-fork)), because a renamed internal
   would break every platform's archive and no per-version C could repair it.
2. **The exports live in their own crate.** Every ocaml-interop export
   refers to OCaml runtime symbols that only the final OCaml link provides.
   macOS refuses undefined symbols in executables and shared libraries by
   default, and a Windows DLL cannot have any. The bridge therefore splits in
   two:
   - a pure Rust library that holds all bridge logic and that the Rust
     integration tests link, and
   - a thin crate, built only as a `staticlib`, that holds the exports.

   Neither crate is built as a `cdylib`. No executable loads the
   `dllocaml_temporal_core_bridge` shared library: the SDK links statically
   and builds bytecode executables with `-custom`. Dune still expects that
   file when a vendoring consumer's workspace keeps dynamically linked foreign
   archives enabled, which is the default on Linux and macOS (see the
   [package boundary](../reference/package-boundary.md)). The bridge rule
   therefore produces it without the exports, either as a stub shared library
   or, on macOS, as the export crate linked with `-undefined dynamic_lookup`.
   Migration step 2 chooses between these, and `make test-vendored` must keep
   passing.
3. **Version-specific C is compiled by Dune, per compiler.** The fork's
   `c/lib` is copied at the pinned commit into a private library of this
   repository, as `native_stubs.c` is built today. It keeps the module that
   stops GNU ld from dropping the C, and its check that the copy matches
   `ocaml-boxroot-sys` 0.4.0 runs in CI. The library gets a name of its own
   rather than `ocaml_interop_c`, so that an application that also uses the
   fork does not get two Dune libraries with one name.
4. **Boxroot stays.** ocaml-interop roots values with Boxroot. OCaml's public
   generational global roots were measured as an alternative (Apple M4 Pro,
   OCaml 5.4.1) and rejected:
   - A root costs 40 to 61 ns to create and delete, against 2 to 3 ns with
     Boxroot. A single global mutex serializes every operation, so eight
     Domains creating roots in parallel ran about 400 times slower than with
     Boxroot.
   - `caml_remove_generational_global_root` checks whether a root is young or
     old before it takes the roots mutex. When called without the runtime
     lock, a concurrent minor GC can move the root to the old list between
     that check and the deletion. The root then stays registered after its
     memory is freed. Boxroot allows deletion without the runtime lock.

   Boxroot reads OCaml runtime internals, so a future compiler release can
   break its build. The CI compiler matrix detects that.
5. **Typed results stay the failure contract.** Every export passes through a
   single Rust helper, derived from today's `invoke`, which contains panics and
   blocks SIGPIPE ([#1041](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/issues/1041)).
   It returns `result` values whose errors carry the existing status variants.
   The panic handler built into ocaml-interop's `export` macro, which raises an
   OCaml exception, stays only as a backstop for defects in conversion code.
   `export(noalloc)` turns that handler off, and a panic that leaves an
   `extern "C"` function aborts the process, so the `noalloc` metric exports
   call the helper's panic containment themselves.
6. **The runtime lock is released without running signal handlers.** The
   bridge keeps the `_no_pending` behavior from
   [#1018](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/issues/1018).
   The fork's `OCamlRuntime::releasing_runtime` now provides it, so the bridge
   uses that function and needs no helper of its own. The #1018 regression
   test, a signal handler that raises during a blocking call, moves with the
   calls and guards against a fork change that weakens this.
7. **Tokio threads never enter the OCaml runtime.** The rule from ADR 0001 is
   unchanged. Clippy's `disallowed-methods` forbids
   `OCamlRuntime::with_domain_lock` and `OCamlRuntime::init` in the bridge
   crates, because both register or start the runtime from an arbitrary
   thread. If Rust later needs OCaml callbacks, the fork's `OCamlExecutor` is
   the starting point: Tokio submits a job and awaits it, and a thread that
   OCaml owns runs it. That design gets its own record.
8. **Native handles keep one explicit release path.** ocaml-interop has no API
   for a custom block with its own custom operations, so runtime, shared
   runtime, and metric meter handles are each stored as a `DynBox` holding an
   `Arc` of an owner. For runtimes and shared runtimes, explicit close remains
   the release path: it detaches the native state and waits for admitted
   calls, as the C owners do today. A metric meter keeps only Rust memory and,
   as today, is freed only when the GC collects it. The
   owner's `Drop`, which the GC runs as the block's finalizer, stays a
   defensive barrier with the contract that
   [ADR 0004](0004-sdk-instance-supervisor.md) and the
   [runtime invariants](../reference/runtime-invariants.md) give C finalizers:
   it may hand remaining native state to the existing cleanup thread, and it
   never blocks on a lock or calls into OCaml.

   `DynBox` gives only shared references and requires `Send + Sync`, so the
   runtime's state moves behind a mutex. The supervisor already serializes
   calls, so the mutex is uncontended in normal operation. Entry points that
   other Domains may call, such as awaiting or releasing a submitted call,
   keep using the call registry and never take the runtime mutex.
9. **A stale Rust archive fails to link.** Nothing checks an OCaml `external`
   against the Rust function it names, and the SDK reuses prebuilt
   per-platform archives (for example through `TEMPORAL_RUST_BRIDGE_DIR`). Once
   `check_abi_version` is gone, an archive from another release could
   otherwise link and corrupt memory. Every export name therefore carries the
   bridge ABI version, which is bumped whenever any export's signature or
   meaning changes.
10. **Externals use boxed arguments only.** The fork's `export(bytecode = ...)`
    wrapper always uses the `argv`/`argn` convention, which OCaml uses only
    for primitives with more than five arguments, and every bridge external
    takes three or fewer. Externals therefore avoid `[@unboxed]` and
    `[@untagged]`, so one symbol serves both bytecode and native code, unless
    the fork's wrapper is fixed first.
11. **Rust tests stay independent of OCaml.** Bridge logic lives in safe Rust
    functions that take and return Rust types, in the library from rule 2.
    Rust integration tests call those functions directly, and OCaml tests
    cover the exports.

The strict JSON protocol from [ADR 0002](0002-strict-json-core-adapter.md) is
unchanged by this decision. Replacing it with typed conversions would be a
separate decision.

## Prerequisites in the fork

These changes go to the fork only, as small pull requests:

1. Read `caml_num_domains_running` through a C helper in `c/lib` instead of
   declaring it in Rust (rule 1). This is required.
2. Generate bytecode wrappers that take arguments directly for primitives with
   five or fewer arguments, with a bytecode test. This is needed only if a
   bridge external is to use unboxed or untagged arguments (rule 10).

The fork's CI covers Linux amd64, macOS ARM with OCaml 5.5, and Windows, all
in native code. It does not cover Linux arm64, musl, or bytecode executables,
so this repository's matrix is the first place those combinations run.

## Migration

Each step is one pull request, and each step is merged before the next one
that depends on it begins.

1. Split panic and SIGPIPE containment out of `invoke` so that it does not
   depend on the C result struct. This is a refactor with no change in
   behavior.
2. Split the bridge into the logic library and the export crate (rule 2),
   drop the `cdylib` crate type, and produce the shared library Dune expects
   another way. The export crate still holds today's C ABI functions, so this
   step does not depend on the fork.
3. Add the pinned fork (after its first prerequisite), the copied `c/lib`, and
   the license inventory entries, and move `echo` to an ocaml-interop export.
   This proves the build-once layout on every CI platform and compiler,
   including a bytecode executable that calls `echo`.
4. Add the `disallowed-methods` configuration, and move the calls that wait
   without a runtime handle.
5. Move the remaining entry points one area at a time (runtime lifecycle,
   client calls, worker polling and completion, replay, telemetry). Each step
   removes the matching C stubs and switches the Rust tests to the safe
   functions. About 36 of the 50 Rust integration test files call the C ABI
   functions today.
6. Remove the C header and `check_abi_version` once the versioned export
   names from rule 9 are in place, and mark ADR 0001 superseded.

## Consequences

- The C stubs, their manual ownership code, and the response custom block
  with its borrow gate are removed. Exports return OCaml `result` values
  directly. GC safety moves into Rust, where ocaml-interop's lifetimes check
  most of it, and the runtime invariants document is updated as each area
  moves.
- The project maintains the fork. Upstream has had no commits since May 2025.
- Rust warnings in the fork do not affect this repository, because Cargo caps
  lints for dependencies.
- New Rust crates need the dependency-license audit: `ocaml-interop`,
  `ocaml-interop-derive`, and `ocaml-boxroot-sys` (MIT), `ocaml-sys` (ISC),
  and `cty`, `static_assertions`, and a second `heck` version (MIT OR
  Apache-2.0). The fork's Git source needs an `allow-git` entry in
  `deny.toml`.
- The copied Boxroot C is MIT-licensed third-party code and is listed in
  the third-party notices.
- Boxroot's C symbols (`boxroot_*`) and the fork's `ocaml_interop_setup` and
  `ocaml_interop_teardown` have no project prefix. An application that links
  another copy of Boxroot or ocaml-interop, for example through another Rust
  library, gets duplicate symbols at link time. The SDK documents this
  limitation rather than renaming the fork's symbols.
- Runtime handle state is reached through a mutex instead of a raw pointer
  whose exclusive use the supervisor guaranteed, so the Rust compiler checks
  the aliasing that was previously a convention.
