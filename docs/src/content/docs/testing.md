---
title: "Testing"
---

A single bug in serialization, encryption, or reference tracking can silently destroy data. vykar's testing strategy uses layered tiers so that each tier catches a different class of defect — from logic errors in individual functions through multi-client protocol races and multi-backend stress workflows.

```mermaid
flowchart TB
    subgraph PR["Push to main & PR (CI)"]
        Unit["Unit Tests (isolated subsystems)"]
        Prop["Property Tests (proptest invariants)"]
        SimFast["Protocol Simulation (scripted, DFS K=1, 64 random, seeds)"]
        Matrix["Corruption Matrix (detect & repair)"]
        Int["Integration & Memory Regression"]
    end

    subgraph PostPush["After a protocol or parser change on main (separate CI workflows, not gating)"]
        SimLong["Simulation Campaign (DFS K=2-4 + random, 35 min, resumes)"]
        Fuzz["Fuzz Campaign (20 libFuzzer targets, 3 shards of ~10 min; ~30 min every 5 days)"]
    end

    subgraph Manual["On-Demand / Release"]
        Bench["Testbench Scenarios & Stress (Local, REST, S3, SFTP)"]
        Probe["Put-if-Absent Backend Probe"]
    end

    PR --> PostPush --> Manual
```

| Tier | Primary defect class | How to run | Cadence |
|---|---|---|---|
| [Unit Tests](#unit-tests) | Logic errors in isolated subsystems | `make pre-commit` / `cargo test` | Every PR |
| [Property Tests](#property-tests) | Boundary, serde, crypto, and index edge cases | `make pre-commit` / `cargo test` | Every PR |
| [Protocol Simulation](#protocol-simulation) | Multi-client concurrency, crash, and fault bugs | `make pre-commit` (smoke), `make pre-commit-full` (bounded searches, random exploration), `make sim-campaign` (long) | Every PR & after protocol changes on main |
| [Corruption Matrix](#corruption-matrix-tests) | On-disk corruption detection and repair | `make pre-commit` / `cargo test` | Every PR |
| [Fuzz Tests](#fuzz-tests) | Crashes, hangs, and OOM on untrusted bytes | `make fuzz-check` / `make fuzz` / `fuzz/campaign.sh` (long) | After parser changes on main & every 5 days (nightly toolchain); PRs check that targets compile |
| [Integration Tests](#integration-tests) | End-to-end command, CLI, and RSS regressions | `make pre-commit` / `cargo test` | Every PR |
| [Scenario & Stress Tests](#scenario--stress-tests) | Multi-backend drift and long-cycle accumulation | `scripts/testbench` (`uv run ...`) | On-demand / release |

## Local and CI test tiers

| Gate | What it runs |
|---|---|
| `make pre-commit` | Format check, module boundaries, product features, clippy `-D warnings`, `cargo test --workspace` (no ignored tests); about 5 minutes warm on 8 cores |
| `make pre-commit-full` | Adds `make doc-check` and runs `cargo test --workspace -- --include-ignored`: the same checks as CI |
| CI (`.github/workflows/ci.yml`) | Lint job with the doc check on Ubuntu; the full suite including ignored tests on Ubuntu, macOS and Windows, on every push to main and every pull request against main |

Slow tests carry `#[ignore = "slow: runs in CI"]`: most bounded searches in `tests::sim_exhaustive`, the random explorations in `tests::sim_explore`, the skew-invariance seeds, the crash-at-every-sweep-write search, the stepped compact replay, listing-index equivalence checks, the mount lazy-tree check, the non-UTF-8 pipeline round trip, two backup transaction tests and the nested backup-restore proptest. Other ignored tests need a privilege or an external service (`apply_process_nice_renices_all_threads`; `conformance_real_sftp` and `conformance_real_s3`, which return at once without their env vars) and also run under `--include-ignored`.

## Unit Tests

Unit tests in `vykar-core` cover each subsystem in isolation. Fast feedback (seconds), deterministic, no I/O side effects beyond tempdirs.

| Category | Focus |
|----------|-------|
| Format & serialization | RepoObj envelope round-trips, pack header parsing, item serde, frozen format fixtures (`tests/fixtures/`) |
| Chunk index | Add/remove, the mapped base table, applied segments and edits |
| Sessions | Marker registration and refresh, stale reaping, exclusive sessions and their write check, the v2/v3 upgrade's legacy lock key |
| Prune & retention | Policy evaluation (keep-last, keep-daily/weekly/monthly/yearly) |
| Repair | Plan-only vs apply modes, post-repair cleanliness assertions |
| Compact | Pack analysis, repack candidate selection, crash-safety ordering |
| Snapshot lifecycle | Manifest operations, delete ordering, multi-source configs |

## Property Tests

9 `proptest` blocks catch edge cases that hand-written examples miss — off-by-one chunk boundaries, serde field-order regressions, AEAD context-binding failures, and segmented index consistency across folds and sweeps. Regressions are reproducible via proptest's seed persistence.

| Property | Cases | Invariant verified |
|---|:-:|---|
| Encryption round-trip | 1,000 | `decrypt(encrypt(P, ctx), ctx) == P` for both AES-256-GCM and ChaCha20-Poly1305; wrong-context decryption fails |
| Item serde round-trip | 1,000 | Arbitrary files, directories, and symlinks survive msgpack positional encode/decode |
| Legacy index blob round-trip | 1,000 | Legacy refcounts, pack offsets, and generation numbers survive encode/decode (the v2/v3 wire format) |
| Chunker completeness & determinism | 1,000 | No gaps or overlaps; same input always produces same boundaries; size bounds respected; stream and slice APIs agree |
| Compression round-trip | 1,000 | `decompress(compress(codec, data)) == data` for all codecs (None, LZ4, ZSTD, Auto); output within size bound; a stored chunk payload decodes back and never exceeds 1 + the data length or the codec output |
| IndexDelta state machine | 500 | Additions applied once; a file's reuse stage restores the reused set exactly |
| Session chunk table | 300 | Lookups, promotions, stored IDs, the new entries in order and the journal match the three-map model |
| Backup-restore round-trip | 16 | Arbitrary nested file trees (empty, small, large files; nested directories) restore byte-identical |
| Segmented index consistency | 16 | Random store/remove/relocate/sweep/fold/backup/age sequences match a cold reload from disk |

## Protocol Simulation

The protocol simulator (`vykar-core/src/sim`, compiled only for vykar-core's unit tests) runs multiple logical clients running real vykar commands over a shared, deterministic in-memory store (`SimStore`). Clients run on virtual time with independent host identities (`HostEnv`) and per-client cache directories, while `SimStore` logs every operation, maintains its own server clock for object `mtime`s, and injects faults. Every run uses an encrypted repository (AES-256-GCM with a fast KDF so object names stay fresh without slowing down searches).

```mermaid
flowchart LR
    subgraph Env["Simulated Environment"]
        Store["SimStore (StoreKind, OpLog, Faults)"]
        Clock["HostEnv (Virtual Clock, Host Identities)"]
    end

    subgraph Modes["Execution & Exploration"]
        Runner["Scripted Runner (Gates & Hazards)"]
        Driver["Deterministic Driver (Steppable Commit Machines)"]
        Proptest["Random Exploration (proptest + shrinking)"]
        DFS["Bounded DFS (at most K preemptions)"]
        Seeds["Regression Seeds (sim-regressions)"]
        Campaign["Long Campaign (make sim-campaign)"]
    end

    subgraph Verify["Verification"]
        Checker["Invariant Checker (Invariants 1-4, 8-13)"]
        Classifier["Signature Classifier (Known vs Unknown)"]
    end

    Env --> Runner
    Env --> Driver
    Proptest --> Driver
    DFS --> Driver
    Seeds --> Driver
    Campaign --> DFS
    Campaign --> Proptest
    Runner --> Checker
    Driver --> Checker
    Checker --> Classifier
```

### Store Models & Faults

`SimStore` models five backend behaviors (`StoreKind`) via vykar-storage's `Verifier` check and conditional-write semantics:

| `StoreKind` | Put-if-absent | Plain head overwrite | Real-world equivalent |
|---|---|---|---|
| `Plain` | Unsupported | Allowed | S3 without conditional writes, SFTP without hardlink; single-writer mode |
| `Conditional` | Honoured | Refused (409) | `vykar-server` (multi-writer mode) |
| `ConditionalOverwrite` | Honoured | Allowed (renews `mtime`) | Local, OpenSSH SFTP, AWS S3 (multi-writer mode) |
| `Ignoring` | Overwrites & returns yes | Allowed | Garage (init check detects & falls back to single-writer) |
| `RacyRelease` | Passes sequential check, racy on late landing | Allowed | IDrive e2 (known hazard `H-racy`) |

Injected fault actions (`FaultAction`):

| Fault | Behavior |
|---|---|
| `Fail` | Operation is not applied and returns `Err` |
| `FailApplied` | Write is applied to the store, then returns `Err` ("outcome unknown") |
| `Delay` | Returns `Err` now; effect is parked and applied at a later scheduler step |
| `Duplicate` | Applied now (`Ok`) and parked to land a second time later |
| `Crash` | Client's future operations fail without effect and its PID becomes dead |

### Checked Invariants

After every run, the checker evaluates the store and operation log against the protocol invariants and classifies any violation into a known damage `Signature` (any `Signature::Unknown`, or a closed signature on a multi-writer store, fails the test):

| # | Invariant | What it verifies | Scope |
|---|---|---|---|
| 1 | `CommittedSnapshotsRestore` | Every listed snapshot decodes and restores byte-for-byte against its recorded source tree | All stores |
| 2 | `AcknowledgedCommitsDurable` | Every backup returning `Ok` remains present unless deleted or pruned | All stores |
| 3 | `NoSilentRemoval` | Snapshots disappear only via a `delete` or `prune` that targeted them | All stores |
| 4 | `IndexIntegrity` | Head decodes, all live `index.d/` objects exist with expected sizes, and no absent packs are named | Latest head (`Plain`); latest − 16 retained heads (multi-writer) |
| 8 | `AllowedErrors` | Every failed run ends with an expected typed error (`Locked`, `ActiveSessions`, `StaleChunksDuringCommit`, injected storage error, etc.) | All stores |
| 9 | `NoPermanentWedge` | After markers age out, a fresh `backup` and `compact` both succeed | Scripted checks |
| 10 | `OrphanGrace` | No pack (except repack sources) is deleted younger than 12 h or while its writer's session marker is live | All stores |
| 11 | `MarkerGapCommit` | No backup publishes a head after a marker reap or gap with packs past the commit age limit | All stores |
| 12 | `HeadsImmutable` | No stored head is replaced by different bytes, and each retained head carries forward its predecessor's live objects (repair/upgrade/init exempt) | Multi-writer stores |
| 13 | `ExclusiveSessions` | Exclusive runs write only while holding the sole entered exclusive session; no other writer mutates protected keys while an exclusive hold is active | All stores |

### Test Modes & Schedule

CI (every push to main and pull request against main) and `make pre-commit-full` run the first four modes in full; `make pre-commit` runs the scripted scenarios, the regression seeds (`regression_seeds_hold`), one gate-stepped and one driver search (`exclusive_registrations_race`, `backup_against_compact_is_clean`) and the replay check of random exploration (`random_cases_replay_identically`); the long campaign runs for 35 minutes after each push to main that touches the code it simulates (`.github/workflows/sim.yml`, a separate workflow that gates nothing; runs queue and are never cancelled, since a cancelled run saves no resume point; no schedule), or on demand via `make sim-campaign`; long local runs (hours, all scenarios and millions of random cases) belong after protocol changes and before releases. The CI job cannot reach the end of the scenario list, so each run resumes where the last one stopped (a cached `VYKAR_SIM_RESUME_FILE`; the cheap `pair-distinct-k2` search always runs first), runs with `TMPDIR` on tmpfs, and uploads its report (`sim-report`: the log, with the random cases' yield per shape, and the next start). Its deadline is checked only between random rounds, and the single-writer searches are not bound by it at all, so they set the campaign's floor; the CI length (and `FULL_BUDGET` with it) is to be tuned from the first runs' job durations.

| Mode | Module | What it explores |
|---|---|---|
| Scripted & gated scenarios | `sim::hazards`, `sim::interleavings`, `tests::single_writer`, `tests::multi_writer`, `tests::maintenance_sessions`, `tests::sim_exclusion` | Targeted pause points (`GateRule`) on protocol keys, clock steps, and known hazard reproductions |
| Random exploration | `tests::sim_explore` | Proptest-generated cases (clients, commands, faults, crashes, time jumps, choice sequences) with automatic shrinking; fixed seed by default |
| Bounded exhaustive DFS | `sim::explore`, `tests::sim_exhaustive` | Every schedule of small scenarios up to `K` preemptions (`K = 1` for driver scenarios; `K = 2–3` for gate-stepped exclusive, single-writer, and suspend-rule races) |
| Regression seeds | `crates/vykar-core/tests/sim-regressions/*.json`, `tests::sim_regressions` | Committed cases asserting exact signatures, non-drifted decisions, run outcomes, and multi-hour client clock-skew invariance |
| Long campaign | `tests::sim_campaign` | Wider DFS (`K = 2–4`, fault placements, 3 clients, stepped compacts) for 60% of the budget, then clock-seeded random proptest rounds for 40% across all cores |

- **Driver cases** fork a template containing a control snapshot `c0` aged > 12 h (so its segment is foldable and sweepable; `Template::young` keeps it young). Backups step through commit protection (`list-writers`, `mark-committing`, `list-exclusive`, suspend rule) and the `BackupCommit` state machine; `compact` runs whole or gate-stepped per protocol-key operation (`sessions/`, `index.h/`, `index.d/`, `snapshots/`, `packmaps/`, pack deletes, and first pack-shard listing) while its heartbeat runs in the background.
- **Known residual hazards** are explicitly tracked as expected signatures so protocol changes cannot silently regress them: `H3` / `H3-compact` (late head overwrite on `Plain`, closed on conditional stores), `H1-late-clone` (same-hostname late-booting clone reaping an exclusive session), `H-committing-reaped` (committing marker reaped by age during a compact sweep), `H-late-head-single` (single-writer head PUT stalled 46 min past `EXISTS` across a compact or mode switch; repairable via `check --repair`), and `H-racy` (racy conditional create on `RacyRelease`).

### Running & Debugging

| Command / Variable | Purpose |
|---|---|
| `make sim-campaign` | Run the long campaign (`SIM_SECONDS=3600`, `SIM_TRACE_DIR=target/sim-campaign`, `VYKAR_SIM_JOBS`); CI runs 2100 s, `FULL_BUDGET`, from which a coverage gap fails the campaign |
| `VYKAR_SIM_RESUME_FILE=<file>` | Start the campaign's scenario lists where the JSON file says (missing or unreadable: from the start) and write the next start to it at the end |
| `VYKAR_SIM_REPLAY=<trace>` | Replay a failing trace via `tests::sim_driver::replay_from_env` |
| `VYKAR_SIM_PROMOTE=<trace>` | Format a trace as a regression seed JSON via `tests::sim_regressions::promote_from_env` |
| `VYKAR_SIM_SEED` / `VYKAR_SIM_CASES` | Override the default seed or case count in `tests::sim_explore` |
| `VYKAR_SIM_MEASURE=1` | Print per-case latency and replay stats via `tests::sim_explore::measure` |

## Corruption Matrix Tests

9 corruption types tested against detection, repair, and resilience paths using `test-case` parametrization. Each corruption is applied to a known-good repository, then `check`, `repair`, and follow-up `backup` are run with assertions on the outcome.

| Corruption | `check` detects | `repair` fixes | Backup succeeds after |
|------------|:-:|:-:|:-:|
| BitFlipInPack | yes (Ok + errors) | yes | yes |
| BitFlipInBlob | yes (Ok + errors) | yes | yes |
| TruncatePack | yes (Ok + errors) | yes | yes |
| ZeroFillRegion | yes (Ok + errors) | yes | yes |
| DeletePack | yes (Ok + errors) | yes | yes |
| CorruptSnapshot | yes (Ok + errors) | yes | yes |
| DeleteIndex | yes (Ok + errors) | — | — |
| TruncateIndex | yes (Err) | not possible (Err) | — |
| CorruptConfig | yes (Err) | not possible (Err) | — |

*Legend: `yes (Ok + errors)` means the repository opens and `check` reports integrity errors; `yes (Err)` means opening or decoding fails outright; `—` means not applicable.*

## Fuzz Tests

20 coverage-guided fuzz targets via `cargo-fuzz` (libFuzzer). Each target feeds adversarial byte sequences into a parser, deserializer, or decrypt path, mutating from committed corpus seeds toward crashes, hangs, and OOM. Complements proptest by running for hours/days and optimizing for code-path coverage rather than round-trip invariants.

| Layer | Target | Function under test | Risk surface |
|---|---|---|---|
| Packs & compression | `fuzz_pack_scan` | `scan_pack_blobs_bytes` | Integer overflow in length fields, truncated frames |
| Packs & compression | `fuzz_pack_trailer` | `PackTrailer::decode_body`, `parse_footer`, `open_trailer_frame`, `read_trailer_from_pack_bytes` (deterministic AEAD) | Lying footer/frame lengths, entry counts, overlapping offsets, non-canonical bodies |
| Packs & compression | `fuzz_pack_map` | `PackMap::decode_body` | Lying pack/entry counts, unsorted or overlapping entries, oversized maps, non-canonical bodies |
| Packs & compression | `fuzz_decompress` | `decompress`, `decompress_metadata`, streaming zstd metadata reader | Decompression bombs, corrupt LZ4/Zstd frames, streaming vs buffered disagreement |
| Index & metadata | `fuzz_index_head` | `IndexHead::decode` | Head framing, round-trip |
| Index & metadata | `fuzz_index_base_v2` | `validate_base_body`, `BaseWriter` | Fixed-width base body: counts vs length, sort order, pack slots, unreferenced packs, re-encode identity |
| Index & metadata | `fuzz_index_segment_v2` | `SegmentBody::decode` | Keyed segment: header counts before allocation, sections, kinds, pack table, re-encode identity |
| Index & metadata | `fuzz_sweep_record` | `SweepRecord::decode`, `encode` | Lying lengths and counts in sweep records, re-encode identity |
| Index & metadata | `fuzz_index_object` | Store-level segment/base decode of `index.d/` objects (deterministic AEAD) | Name check, zstd streaming, decode bounds, damage classification |
| Index & metadata | `fuzz_metadata_msgpack` | `decode_metadata_msgpack::<IndexBlob>` | Streaming msgpack decode disagreeing with buffered path |
| Index & metadata | `fuzz_file_cache_decode` | `FileCache::decode_from_plaintext` (+ skipping variant) | Manual msgpack marker parsing, allocation cap, legacy fallback |
| Snapshots & restore | `fuzz_msgpack_snapshot_meta` | `from_slice::<SnapshotMeta>` | Large collection size declarations |
| Snapshots & restore | `fuzz_listing_ext` | `decode_ext`, `check_ext`, the listing writer's index builder | Repository-controlled `ext`: lying counts and lengths, unknown versions and orders, invalid segment tables; `check` agreeing with decode; the writer's index always passing `check` |
| Snapshots & restore | `fuzz_item_stream` | `for_each_decoded_item` | Streaming framing via `Deserializer::position()`, EOF handling |
| Snapshots & restore | `fuzz_restore_paths` | `sanitize_item_into`, symlink target audit over an item stream | Path traversal on restore, raw non-UTF-8 names, against an independent model |
| Crypto, config & wire | `fuzz_unpack_object` | `unpack_object_expect_with_context` (+ in-place) | AEAD envelope parse, nonce extraction, context/AAD wiring, tag authentication |
| Crypto, config & wire | `fuzz_repo_config` | `RepoConfig::decode` (map & positional), `DecodedConfig::validate`, chunker gate & both chunkers | Unauthenticated `config`: unknown versions, pack-size limits, FastCDC params, resumable vs fastcdc disagreement |
| Crypto, config & wire | `fuzz_key_blob` | `inspect_key_blob` | Unauthenticated KDF parameters out of bounds (KDF never runs) |
| Crypto, config & wire | `fuzz_pending_journal` | `decode_pending_journal`, recovery seeding | `sessions/<id>.index` from other clients: version 3, version 2 and legacy shapes |
| Crypto, config & wire | `fuzz_protocol_keys` | Storage-key validators, pack-key temp paths, `parse_byte_range`, `validate_pack_header` | Server keys escaping repository root, `Range` header parsing |

Corpus seeds are committed and deterministic. `.github/workflows/fuzz.yml` runs `fuzz/campaign.sh` in three parallel shards after a push to main that touches the fuzzed crates (about 10 minutes each) and every 5 days (about 30), with the grown corpus and the unfixed findings kept in a GitHub Actions cache. A finding fails that run and every later one until it is fixed (see `fuzz/README.md`). Long campaigns run locally. Locally: `make fuzz` (60s per target), `make fuzz-check` (replay corpus without new fuzzing), and `make fuzz-list`.

## Integration Tests

| Level | Location | What it verifies |
|---|---|---|
| In-process | `vykar-core/tests/` | Full `init → backup → list → restore → delete → prune → compact → check` cycles via the `commands` API: encryption modes, multi-source configs, lifecycle transitions, concurrent sessions, and crash-recovery journals |
| CLI-level | `vykar-cli/tests/` | Spawns the `vykar` binary and asserts exit codes, stdout/stderr, config parsing, multi-repo selection, and restored file contents |
| Memory regression | `vykar-cli/tests/` | Backup and restore of a controlled corpus with RSS sampling; asserts peak RSS stays below fixed caps (512 MiB backup, 384 MiB restore) |

## Scenario & Stress Tests

The YAML-driven testbench (`scripts/testbench`) runs multi-phase workflows against all four real storage backends (**local**, **REST**, **S3/MinIO**, and **SFTP**) so storage-abstraction bugs cannot hide behind the local filesystem. Every run works on a repository of its own (a fresh directory or S3 prefix per run) and removes only that; scenarios and stress share one phase executor, so `verify` (restore + `diff --no-dereference`) means the same in both.

| Mode | Workflow & coverage |
|---|---|
| Scenarios | A generated corpus defined in the scenario YAML through `init → backup → verify (restore + diff) → check → churn → prune → compact → cleanup`. Each `churn` switches to the next generation of the corpus (adds, deletes, appends, mid-file inserts and overwrites, truncations, touches, file and directory renames), so incremental backup and deduplication see realistic change; `--ephemeral` generates the corpus from a random seed for broader coverage |
| Stress mode | Up to 1,000 iterations of `backup → list → restore → verify → delete previous snapshot → compact → prune` with periodic `check` (and optional `check --verify-data`), cycling through the corpus generations so every iteration backs up changed data. Catches state-accumulation bugs (leaking index entries, index bloat, stale caches) |

All of them back up generated corpora: deterministic from a spec and a seed (long-tailed file sizes, a deep tree, text, structured, incompressible, partially compressible and sparse content, controlled duplication), built once under `~/corpora` by `uv run corpus build`, with successive generations sharing unchanged files through hardlinks and switched in under one stable path so successive backups are real incrementals. The same package holds the measuring tools: `benchmark` (vykar vs restic, rustic, borg and kopia, on local disk or S3/MinIO at a simulated 40 ms RTT), `mem-ab` and `net-ab` (interleaved A/B comparisons of vykar binaries) and `profile` (heaptrack/perf). They share one sweep engine that runs every subject once per round in a rotated order, since measurements are only comparable within one sweep, and one `results.json` format; see `scripts/README.md`.

### Put-if-Absent Probe

`uv run probe` (in `scripts/testbench`) builds the `put_if_absent_probe` example and tests conditional-create semantics against loopback targets (local, `sftp-exec`, S3/MinIO, and SFTP with `--sftp-url`; non-loopback S3/SFTP requires `--allow-remote`), saving per-target JSON reports and a Markdown summary table under `<runtime_root>/probe-runs`.
