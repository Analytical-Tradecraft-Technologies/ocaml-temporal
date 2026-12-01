# ADR 0010: Move the OCaml/Rust boundary to ocaml-interop

- Status: proposed
- Date: 2026-12-01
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
library. At commit `9f941c6` the fork is identical to upstream release 0.12.0.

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
   then refers only to OCaml's public runtime API, to Boxroot's functions, and
   to four small `ocaml-sys` helpers.
2. **Version-specific C is compiled by Dune, per compiler.** Boxroot's C
   (`boxroot.c`, `ocaml_hooks.c`, `platform.c`) and the 12-line `ocaml-sys`
   helper file are vendored into `lib/core_bridge` and built as foreign stubs,
   as `native_stubs.c` is today. They ship in the per-compiler SDK bundles, and
   source builds compile them at install time. The vendored copy is pinned to
   `ocaml-boxroot-sys` 0.4.0. It adds a `_WIN32` branch to Boxroot's pool
   allocator, which uses `posix_memalign`, a function MinGW does not provide.
3. **Boxroot stays.** ocaml-interop roots values with Boxroot. OCaml's public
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
4. **Typed results stay the failure contract.** Every export passes through a
   single Rust helper, derived from today's `invoke`, which contains panics and
   blocks SIGPIPE ([#1041](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/issues/1041)).
   It returns `result` values whose errors carry the existing status variants.
   The panic handler built into ocaml-interop's `export` macro, which raises an
   OCaml exception, stays only as a backstop for defects in conversion code.
5. **The runtime lock is released without running signal handlers.** Bridge
   code never calls ocaml-interop's `releasing_runtime`. That function uses
   `caml_enter_blocking_section`, which can raise from a pending signal
   handler while the bridge owns resources, so the bridge keeps the
   `_no_pending` behavior from [#1018](https://github.com/Analytical-Tradecraft-Technologies/ocaml-temporal/issues/1018).
6. **Tokio threads never enter the OCaml runtime.** The rule from ADR 0001 is
   unchanged. Clippy's `disallowed-methods` forbids
   `OCamlRuntime::with_domain_lock` and `OCamlRuntime::init` in the bridge
   crate, because both register or start the runtime from an arbitrary thread.
   If Rust later needs OCaml callbacks, a dedicated OCaml-owned thread runs the
   jobs that Tokio submits through a channel, and Tokio awaits each result.
   That design gets its own record.
7. **Native handles keep one explicit release path.** Runtime, client, and
   worker handles are never stored in an ocaml-interop `DynBox` whose drop
   would run inside GC finalization. Finalizers stay defensive barriers, as
   [ADR 0004](0004-sdk-instance-supervisor.md) and the
   [runtime invariants](../reference/runtime-invariants.md) require.
8. **Rust tests stay independent of OCaml.** Bridge logic lives in safe Rust
   functions that take and return Rust types. Exports are thin wrappers, Rust
   integration tests call the functions directly, and OCaml tests cover the
   wrappers.

The strict JSON protocol from [ADR 0002](0002-strict-json-core-adapter.md) is
unchanged by this decision. Replacing it with typed conversions would be a
separate decision.

## Migration

Each step is one pull request, and each step is merged before the next one
that depends on it begins.

1. Split panic and SIGPIPE containment out of `invoke` so that it does not
   depend on the C result struct. This is a refactor with no change in
   behavior.
2. Add the pinned fork, the vendored Boxroot and `ocaml-sys` helpers, and the
   license inventory entries, and move `echo` to an ocaml-interop export. This
   proves the build-once layout on every CI platform and compiler.
3. Add the bridge's own lock-release helper and the `disallowed-methods`
   configuration, and move the calls that wait without a runtime handle.
4. Move the remaining entry points one area at a time (runtime lifecycle,
   client calls, worker polling and completion, replay, telemetry). Each step
   removes the matching C stubs and switches the Rust tests to the safe
   functions.
5. Remove the C header and the ABI version negotiation, and mark ADR 0001
   superseded.

## Consequences

- The C stubs and their manual ownership code are removed. GC safety moves
  into Rust, where ocaml-interop's lifetimes check most of it, and the runtime
  invariants document is updated as each area moves.
- The project maintains the fork. Upstream has had no commits since May 2025.
- Rust warnings in the fork do not affect this repository, because Cargo caps
  lints for dependencies.
- New Rust crates need the dependency-license audit: `ocaml-interop`,
  `ocaml-interop-derive`, and `ocaml-boxroot-sys` (MIT), `ocaml-sys` (ISC),
  and `cty`, `static_assertions`, and a second `heck` version (MIT OR
  Apache-2.0). The fork's Git source needs an `allow-git` entry in
  `deny.toml`.
- The vendored Boxroot C is MIT-licensed third-party code and is listed in
  the third-party notices.
