---
name: architecture-review
description: "Review vykar's architecture: crate and module boundaries, format and protocol compatibility surfaces, the sync/async split, error and output discipline, feature gating and test strategy."
disable-model-invocation: true
---

# vykar Architecture Review

Use this skill to review a change, a plan or the whole tree for structural
problems. It is a checklist of the decisions this codebase has already made,
so a finding is a place where code departs from one of them, or a reasoned
case that one of them no longer holds.

Read first, and treat as authoritative over this file:

- `AGENTS.md` — crate list, dependency direction, format conventions, verification.
- `docs/src/content/docs/architecture.md` — formats, pipelines, sessions, signals.
- `docs/src/content/docs/server-internals.md` — REST API and server behaviour.
- The root `Cargo.toml` — workspace dependencies, lints, profiles.

Out of scope here: performance (`performance-review`), and security including
dependency auditing, licences and unsafe-code audits (`security-review`).

Prioritise findings in the order of the sections below. Style and lint
preferences are not findings: the workspace lint table already decides them.

## 1. Crate boundaries

- Dependency direction is `vykar-core` -> `vykar-storage` -> `vykar-protocol`
  -> `vykar-types`. `vykar-types` is a leaf (IDs, errors, hash primitives) and
  depends on nothing internal; anything that must cross a layer lives there.
  Flag a new internal edge that points the other way or skips into a lower
  crate's internals.
- Wire types between client and server belong in `vykar-protocol`, so both
  sides agree by construction. Flag a DTO or key shape defined twice.
- Product crates (`vykar-cli`, `vykar-gui`) reach storage only through
  `vykar_core::storage`. A direct `vykar-storage` dependency is for tests.
- `vykar-server` does not depend on `vykar-core`. Keep it that way.
- Binaries stay thin: `main.rs` sets up process-wide state and calls the
  library's `run`. Logic in `main.rs` is a finding.
- A new crate needs a reason the module system cannot serve (a different
  dependency set, a leaf both sides must share, a separate binary).
- Shared dependencies are declared once in `[workspace.dependencies]`; every
  crate sets `[lints] workspace = true`.

## 2. Module boundaries inside vykar-core

`scripts/check-module-boundaries.sh` (run by `make lint`) enforces:

- engine modules (`repo`, `index`, `compress`, `chunker`) do not use
  `commands` or `app`; `commands` does not use `app`;
- `index` uses `repo` only through `repo::format`, which is a leaf;
- `repo`, `index`, `compress`, `chunker`, `storage`, `snapshot` do not use `config`;
- `platform` uses no other vykar-core module.

The script is a text match. It does not see `super::{..}` groups, paths broken
across lines or paths built by macros, so check those by hand in a diff. A new
layering rule belongs in the script, not only in a comment.

Module shape is a judgment call, not a rule: split a file when it holds two
responsibilities, not at a line count. `mod.rs`, `pub(super)` and deep paths
are all in use and are not findings. Do flag `pub` on an item no other crate
uses, and `pub(crate)` used to reach around a boundary above.

## 3. Formats and protocol

Everything written to a repository or sent over the wire is read by other
versions. For any change that touches a serialized type, a key shape or a
timing constant, check the rules in `AGENTS.md` ("Conventions") one by one:

- positional msgpack arrays: no added, removed, reordered or conditionally
  skipped field;
- msgpack maps (`config`, index head): new field has `#[serde(default)]`, and
  a `features` name if it must survive a rewrite by an older binary;
- v6 protocol pins (`crates/vykar-core/src/tests/protocol_v6.rs`) are changed
  only together with a new feature name, never just updated;
- frozen fixtures are not regenerated;
- an older binary refuses the new bytes by version, not with a parse error.

Choices that look like tuning but are format decisions: the chunk/pack hash,
chunker parameters, compression framing, pack layout. Suggesting a different
one is a format proposal and must be labelled as such.

## 4. Sync and async

- The client is synchronous: OS threads, `crossbeam-channel` / `std::sync::mpsc`,
  `ureq` for HTTP. Do not suggest moving it to an async runtime or to rayon.
- tokio is confined to `vykar-server`, the SFTP backend (`backend-sftp`) and
  `mount`. In `vykar-core` and `vykar-storage` it is an optional dependency
  behind those features. Flag async types leaking into a signature outside
  them, and a feature that starts to pull tokio into the default build.
- Inside the async parts: blocking work (filesystem, hashing) goes through
  `spawn_blocking` or a dedicated thread, and a handler future that is dropped
  must leave no debris.
- Pipelines need backpressure. A bounded channel is the default; an unbounded
  one must be bounded by something else that the code names (a byte budget, a
  permit, a fixed number of producers). Flag an unbounded queue with no such
  bound.
- Cancellation follows "Signal Handling" in `architecture.md`: loops poll the
  shutdown flag and return `VykarError::Interrupted`; an aborted backup still
  flushes and journals. A new long-running loop must poll.

## 5. Errors and output

- Errors are `thiserror` enums: `VykarError` in `vykar-types` for the engine,
  `OpsError` in `vykar-core::app` for the ops layer, a few narrow ones
  elsewhere. No `anyhow`. A new variant is justified by a caller that handles
  it differently or by a message the user needs; do not add one per failure
  site, and do not classify errors by matching message text when a variant
  can carry the fact.
- `vykar-core` never prints. It reports through return values, progress
  events/callbacks and `tracing`. `vykar-cli` writes results and tables to
  stdout, status and errors to stderr. `print_stdout` / `print_stderr` are
  linted; a local `#[allow]` needs a reason.
- `main` returns an `ExitCode` and formats errors itself. Exit codes are part
  of the CLI contract.
- No panics on data: `unwrap`, `panic!`, `unreachable!`, `todo!` are denied
  outside tests. Flag a new `expect` or index on input that comes from disk,
  the network or the user.
- `unsafe_code` is `deny`, with a local `#[allow(unsafe_code)]` and a
  `// SAFETY:` comment where the platform needs it. Flag unsafe that a safe
  API would replace; leave the soundness audit to `security-review`.

## 6. Configuration and state

- Configuration is YAML, parsed only through `config::yaml::from_str`, then
  validated and resolved in `vykar-core/src/config`. Engine modules receive
  resolved values, never the config types (section 2).
- CLI flags are clap derive structs in `vykar-cli/src/cli.rs`. The CLI and the
  GUI both drive `vykar-core::app`; behaviour implemented in one front end
  that the other also needs belongs in core.
- Backends are used as `dyn StorageBackend`. A capability difference between
  backends is expressed through the trait and its profile, not by matching on
  the backend kind higher up.
- No mutable globals beyond process-wide flags (shutdown, reload) and
  `OnceLock` initialisation. Flag state that two commands in one process
  (daemon, GUI) could trip over.

## 7. Features and build

- `testing` and `fuzzing` are test support, not API, and never reach a product
  build; `scripts/check-product-features.sh` checks the dependency graph. Flag
  product logic behind either, and a `cfg(feature = "testing")` branch that
  changes behaviour a test then relies on to mean something about production.
- Product features (`mount`, `backend-sftp`) are additive and optional
  dependencies stay optional.
- `fuzz/` is outside the workspace with its own lockfile: a change to
  anything it uses needs `cargo check --bins` there.
- Platform code sits in `platform` modules or behind `cfg`, and CI tests
  Linux, macOS and Windows. Flag a Unix assumption in shared code.

## 8. Tests

The test strategy is described in `docs/src/content/docs/testing.md`. Check
that a change is covered at the right layer:

- format or wire change: a pin or byte-golden test, plus a frozen-fixture
  read where a released format is involved;
- commit, compact, session or listing-index logic: the simulator
  (`vykar-core/src/sim`, `src/tests/sim*.rs`) and its regressions;
- a new parser of untrusted bytes: a fuzz target in `fuzz/fuzz_targets`;
- backend behaviour: the storage conformance suite, so every backend gets it;
- REST behaviour: the in-process `vykar-server` tests, not a mock;
- CLI contract (flags, exit codes, JSON): `crates/vykar-cli/tests/cli_integration.rs`;
- invariants over many inputs: proptest.

Flag a seam added only for a test that production code could bypass, a test
that asserts on an implementation detail instead of the contract, and a slow
test (over about 10 s) without `#[ignore = "slow: runs in CI"]`. Format and
protocol pins, frozen-fixture tests and `cli_integration` tests are never
ignored for speed.

## Output

Report findings grouped by the sections above, most structural first. For
each: the file and line, which decision it departs from, the concrete
consequence, and the smallest change that fixes it. Say separately when the
finding is a proposal to change one of the decisions, and what it would cost
(format bump, protocol feature name, CI time). If a section has no findings,
say so in one line.
