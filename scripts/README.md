# Scripts

This directory contains the `testbench` Python project — a unified suite for testing, benchmarking, profiling, and stress-testing `vykar`. Run with `uv` from the repository root.

## Layout

One package (`testbench/vykar_testbench`), thin frontends over shared modules:

| Module | What it holds |
|---|---|
| `host` | `measure()` — the one way a command is run and measured (`wait4` rusage of exactly that child, a `/proc/<pid>/status` poller for RssAnon/RssFile/threads peaks, optional timeout, log file, kill + reap on Ctrl-C/SIGTERM); page-cache drop, storage settle, host-wide locks, netem shaping of one loopback port and socket-buffer checks |
| `backends` | `local`, `s3` (MinIO), `rest` (vykar-server), `sftp`: every run gets its own directory/prefix and cleans only that |
| `tools` | one adapter per tool (`vykar`, `restic`, `rustic`, `borg`, `kopia`): init / backup / restore / stats commands, env, cache dir, supported backends. A vykar A/B variant is just another `VykarTool` (binary, limits, env) |
| `corpus` | the deterministic generator: generation 0 (long-tailed sizes, deep tree, content kinds of different compressibility, controlled duplication) and churn generations |
| `store` | generated corpora on disk: specs, manifest, generations sharing unchanged files by hardlink, the stable `live/` path, lock, verify, repair; the `corpus` command |
| `workloads` | `full`, `incremental`, `unchanged`, `restore` (+ vykar-only `compact`/`prune`/`check` for `profile`) on corpus generations: untimed setup steps plus one timed step |
| `sweep` | the engine: subjects x workloads x rounds, interleaved with a rotated order per round, one `results.json` schema, medians + round-paired-delta summary |
| `phases` | correctness phases (backup, list, verify = restore + diff against the generation backed up, check, compact, prune, delete snapshot, churn = next generation) shared by `scenario` and `stress` |
| `config` | environment defaults and the single vykar config writer |

Every frontend backs up a generated corpus (see [Corpora](#corpora)) under `$CORPUS_ROOT` (default `~/corpora`, refused under `/mnt/repos`); local repositories always live under `/mnt/repos` (`$REPO_ROOT` inside it), so the corpus and the repository stay on separate SSDs. Each frontend uses its own namespace there (`bench/`, `scenario/`, `stress/`, `net-ab/`, `mem-ab/`) and, except `mem-ab`'s fixed work dir, a fresh `<run-id>` directory below it. If `/mnt/repos` is root-owned, create the namespace once, e.g. `sudo install -d -o $USER -g $USER /mnt/repos/scenario`. MinIO and vykar-server data (`MINIO_DATA_DIR`, `REST_DATA_DIR`, default `/mnt/repos/bench-vger/...`) are never deleted, and runs refuse work directories that overlap them.

Every measured run in `benchmark`, `mem-ab`, `net-ab` and `profile` writes the same `results.json` (`{"schema": "vykar-testbench-results/1", "meta": ..., "runs": [...]}`; `meta` holds tool versions and exact commands, each run wall, user/sys CPU, `maxrss_kb` (the command's own peak RSS: its last polled `VmHWM`), poller peaks, repository bytes and, on a shaped link, wire bytes and bandwidth statistics) plus a flat `results.tsv`.

## Corpora

All tests and measurements use generated corpora: a corpus is a pure function of its spec, its seed and the generator version, so it can be rebuilt byte for byte on any host instead of being kept or fetched.

- **Specs** live in `scripts/corpora/<name>.yaml`: `default` (~10 GiB gen-0, ~100k files, 3 churn generations; the default of `benchmark`, `mem-ab`, `net-ab`, `profile` and `stress`), `small` (~256 MiB, for smoke runs: `--corpus small`) and `large` (~40 GiB gen-0, ~400k files, 3 churn generations: `--corpus large`). `--corpus` also takes a path to a spec YAML. Keys (all optional; see `corpus.DEFAULT_SPEC`): `seed`, `generations` (churn rounds after gen-0), `size` (gen-0 bytes), `files` (`median`, `sigma`, `min`, `max` of the lognormal file size), `large` (`count` files between `min` and `max`, of `kinds`), `mix` (weights of the kinds `text`, `source`, `structured`, `binary`, `mixed`, `sparse`, `archive`), `scale` (per-kind size multiplier), `tree` (`files_per_dir`, `max_depth`), `duplicates` (`copies`: fraction of byte-identical copies; `shared`: fraction of large binary/mixed files embedding 4 MiB blocks from a shared pool) and `churn` (fractions of the files per generation: `add`, `delete`, `append`, `insert`, `overwrite`, `truncate`, `touch`, `rename`; counts: `new_dirs`, `rename_dirs`, `delete_dirs`, `large_modify`). Unknown keys are an error.
- **Content**: file sizes are long-tailed (median a few KB, a few large files); the tree is deep with varied names (spaces and a few non-ASCII names included); text and source are lines drawn from fixed pools (compress about 3.5x with zstd, no tiled blocks); structured files are csv/json/xml/yaml rows; binary is incompressible, `mixed` alternates random, low-entropy, text, zero and pattern runs, `sparse` has long zero runs (written, not holes), `archive` is an uncompressed tar. Every file has its own PRNG stream derived from the corpus seed; mtimes (2020-2022 for gen-0, later weeks for each generation), modes (0644/0755) and directory mtimes are fixed, so the tree is identical whatever the number of writer processes.
- **Generations**: gen-0 is the base, gen-1..N successive churn rounds, all kept on disk. Churn adds, deletes, appends, inserts mid-file (shifting the rest: exercises content-defined chunking), overwrites, truncates, touches (same bytes, new inode, new mtime), renames/moves files and directories, deletes small directory trees, creates directories and overwrites ranges of large files. **A file is never modified in place**: unchanged and renamed files are hardlinks of the previous generation's file (same inode, same mtime), every changed file is a new file. Caveat: unchanged files therefore have `nlink > 1`, which tools that track hardlinks (borg, restic, kopia) notice; within one generation no two paths share an inode (copies are real copies).
- **On disk** (`<root>/<name>/`): `manifest.json` (format, spec and its hash, seed, generator version, how generations share data, per generation file/dir/byte counts, linked vs new files and bytes, the churn counts, per-kind counts, a size distribution, a quick checksum over paths+sizes+mtimes and a tree checksum over paths+sizes+content hashes), `listings/gen-<k>.tsv.gz` (per file: path, size, mtime, content hash, kind, link source), `gen-<k>/`, and `live/`.
- **The stable path**: an incremental needs the same source path for successive backups, so every frontend backs up `<root>/<name>/live`. Switching it to generation k moves the live generation back to `gen-<j>/` and `gen-<k>/` to `live/` (two renames bracketed by `state.json`). An interrupted switch is detected and repaired from the directories on the next open, and `<root>/<name>.lock` (flock) keeps a second run (or `corpus` command) out while one uses the corpus; a run fails fast instead of waiting.
- **Use**: a frontend's `--corpus NAME` (default `default`) builds a missing corpus first (check the free space: the default needs ~13 GiB), refuses one whose manifest does not match its spec or the generator version (rebuild with `corpus build NAME --force`), and quick-verifies every generation before it starts.

```bash
uv run --project scripts/testbench corpus build                 # the default corpus (minutes); --force rebuilds
uv run --project scripts/testbench corpus build small
uv run --project scripts/testbench corpus list                  # specs and built corpora, status, live generation
uv run --project scripts/testbench corpus verify default        # paths, sizes, mtimes, hardlink sharing; --full also hashes contents
uv run --project scripts/testbench corpus repair default        # fix an interrupted switch, drop an unfinished build; --park also un-lives
```

`verify` works whichever generation is live. Do not edit files under a corpus: everything is hardlinked across generations, and a changed corpus no longer verifies.

## Entry points

### `scenario` — YAML-driven end-to-end scenario runner

```bash
uv run --project scripts/testbench scenario scripts/scenarios/simple-backup.yaml
uv run --project scripts/testbench scenario scripts/scenarios/5xchurn.yaml --backend local --runs 3
uv run --project scripts/testbench scenario scripts/scenarios/5xchurn.yaml --backend local --ephemeral   # random seed
```

A scenario's `corpus` section is a corpus spec (as above) and its `churn` section the per-generation churn; the corpus gets one generation per `churn` phase. By default it is built once into the corpus store as `scenario-<name>-<hash>` (keyed by the spec and the seed: `--seed`, else the spec's `seed`, else 0) and reused by later runs; `--ephemeral` builds it with a random seed (or `--seed`) in a temporary directory under `$CORPUS_ROOT` and deletes it afterwards, for broader coverage. `--corpus-gb` overrides the gen-0 size. Every run starts at gen-0; `churn` switches the backed-up path to the next generation, and `verify` diffs the restore against the generation the latest snapshot backed up. Each run gets its own repository (local: `<REPO_ROOT>/scenario/<run-id>/run-NNN.repo`; s3: `vykar-scenario/scenario/<run-id>/run-NNN`; rest: the server must be empty) that is removed after the run. Per-phase logs are under `<output>/<name>/<stamp>/run-NNN/logs/`.

### `benchmark` — comparative benchmark harness

Compares `vykar` with `restic`, `rustic`, `borg`, and `kopia`. Every round runs each tool once, in an order rotated per round (the host drifts ~10% between sweeps, so tools are only compared side by side); per tool and round the workloads run as a chain on a fresh repository, every backup reading the corpus's `live/` path. Before every timed step storage is settled (sync, fstrim, nvme flush, 20 s cooldown; `--no-settle`) and the page cache dropped (`--no-drop-caches`). Restores are cold: the tool's cache (pinned inside the run directory) is wiped first.

```bash
uv run --project scripts/testbench benchmark --runs 3
uv run --project scripts/testbench benchmark --runs 5 --tool vykar
uv run --project scripts/testbench benchmark --runs 1 --corpus small --no-settle --no-drop-caches   # smoke run
uv run --project scripts/testbench benchmark --runs 3 --backend s3                 # MinIO at 40 ms RTT
uv run --project scripts/testbench benchmark --runs 3 --backend s3 --delay-ms 0 --workload full,unchanged,restore
uv run --project scripts/testbench benchmark --runs 3 --backend rest               # vykar-server at 40 ms RTT, vykar only
```

- `--corpus`: the generated corpus (default `default`; see [Corpora](#corpora)).
- `--workload`: comma-separated, of `full` (timed backup of gen-0 into an empty repository), `incremental` (untimed backup of gen-0, then timed backup of gen-1: changed data, same path), `unchanged` (untimed backup, then a timed no-change backup of the same generation), `restore` (timed cold restore of the latest snapshot). A workload reuses the repository the previous one left when it holds the right generation, so the default `full,incremental,restore` (every backend) runs each backup once per tool and round, and `restore` restores gen-1.
- `--backend local`: repositories under `<REPO_ROOT>/bench/<run-id>/`, removed at the end.
- `--backend s3`: vykar, restic, rustic and kopia (borg 1.4 has no S3 support: skipped, `--tool borg` is an error) against MinIO on loopback over HTTP (`S3_ENDPOINT`, credentials from the environment). One bucket (`--s3-bucket`, default `vykar-bench`, created if missing and removed at the end only if this run created it and it is empty), a prefix `bench/<run-id>/r<N>.<tool>` per tool and round, cleaned up by prefix. Every tool runs with its own concurrency defaults. netem shapes the endpoint port only (`--delay-ms` per direction, default 20 = 40 ms RTT; `--rate`; `--keep-netem`), restored on exit as in `net-ab`. With latency on, `net.core.rmem_max`/`wmem_max` or the `tcp_rmem`/`tcp_wmem` maxima below 4 MiB are a **hard error** (the message gives the `sysctl` command; restart MinIO afterwards).
- `--backend rest`: vykar alone (no other tool speaks vykar-server's protocol; the others are skipped, `--tool <other>` is an error) against vykar-server on loopback (`REST_URL`, `REST_TOKEN`). vykar-server serves a single repository, so the server must be empty at the start; each tool-and-round chain uses it and is cleaned up (`vykar delete` plus an HTTP DELETE of anything left) before the next. `--rest-stash-existing` instead saves a small repository already on the server under the out dir and puts it back at the end (as in `net-ab`). Shaping, `--delay-ms`/`--rate`/`--keep-netem` and the socket-buffer hard error are as for s3 (restart vykar-server after raising the limits); the storage settle also covers `REST_DATA_DIR`'s mount.
- `--tool X` with backfill: the reports (`reports/`, not `summary.txt`) fill every other tool from the newest earlier run at or below `$RUNTIME_ROOT/benchmarks` (nested directories such as `overnight-*/s3` included) that ran under the same conditions: backend, corpus spec hash and generator version, RTT, rate, cold restore, page-cache drop and storage settle. Only the workloads of this run are filled. Backfilled tools get a `*` on the chart and a note naming their source run, and `reports/summary.json` lists the sources used and the runs skipped with the reason. `--backfill-from DIR` (repeatable) searches DIR instead; `--no-backfill` reports only the selected tool. `bench-report` takes the same as `--backfill-root DIR` (`--backfill-mode nonselected|missing`, `--selected-tool`; default: the run's only tool).
- Outputs in `$RUNTIME_ROOT/benchmarks/<stamp>/` (`--out`): `results.json`/`results.tsv`, `summary.txt` (medians and round-paired deltas vs vykar), `commands.txt` (versions and exact commands), `repo-sizes.txt` and `<tool>.stats.txt` (taken from each tool's last-round repository before it is removed), `runs/<workload>.r<N>.<tool>.{log,timeline.tsv}`, `runs/r<N>.<tool>.setup.log`, and `reports/` from `bench-report all`.

### `bench-report` — benchmark chart generation

Reads `<root>/results.json` and writes `reports/summary.{tsv,md,json}` (per tool and workload: mean and standard deviation of wall, throughput, CPU, peak RSS, context switches, block I/O, repository size, wire bytes; ops `<tool>_backup` = `full`, `<tool>_incremental`, `<tool>_unchanged`, `<tool>_restore`) and `reports/benchmark.summary.png` (backup vs restore per tool). Run directories from before the `results.json` format are not readable.

```bash
uv run --project scripts/testbench bench-report all ~/runtime/benchmarks/<STAMP>
uv run --project scripts/testbench bench-report chart ~/runtime/benchmarks/<STAMP>
```

### `stress` — autonomous stress tester

Runs repeated `backup → list → restore + verify → delete previous snapshot → compact → prune` iterations (plus periodic `check` / `check --verify-data`) through the same phases as `scenario`, on a repository of its own (local: `<REPO_ROOT>/stress/<run-id>/`). Iteration i backs up generation (i - 1) mod N of the corpus (`--corpus`, default `default`) through its `live/` path, so every iteration backs up changed data, and each iteration keeps only its own snapshot. The first failing phase stops the run and keeps the repository and logs (`$STRESS_ROOT`, default `$RUNTIME_ROOT/stress/<backend>/work`); `--time-v` writes each step's wall/CPU/maxrss next to its log and keeps the logs.

```bash
uv run --project scripts/testbench stress --iterations 100 --backend local
uv run --project scripts/testbench stress --iterations 8 --corpus small
uv run --project scripts/testbench stress --iterations 50 --check-every 5 --verify-data-every 10
```

### `profile` — heaptrack/perf profiler wrapper

```bash
uv run --project scripts/testbench profile --mode backup --backend local
uv run --project scripts/testbench profile --mode backup --profiler perf --skip-build
uv run --project scripts/testbench profile --mode backup-incremental --skip-build
uv run --project scripts/testbench profile --mode backup-unchanged --skip-build --corpus small
uv run --project scripts/testbench profile --mode restore --profiler both --vykar-bin target/release/vykar
```

`backup` profiles the `full` workload (gen-0 into an empty repository), `backup-incremental` the `incremental` one (gen-1 on top of gen-0), `backup-unchanged` the `unchanged` one (repo open, cache-hit walk, commit), `restore` the `restore` one; `compact` (backups of gen-0 and gen-1, gen-0's snapshot deleted), `prune` and `check` run vykar-only setups. `--corpus` picks the corpus (default `default`). Each profiler (heaptrack, perf stat, perf record) wraps only the timed step and gets its own fresh repository with the same untimed setup. `--backend s3` uses `vykar-profile/profile/<run-id>/` and removes only that prefix.

### `mem-ab` — interleaved A/B peak-RSS comparison

Peak RSS drifts between sweeps and varies run to run, so binaries are only comparable within one sweep. `mem-ab` runs every variant once per round, rotates the order, restores the same repository and cache snapshot before each run, and reports medians plus round-paired deltas against the first variant. Run it with two copies of the same binary first to see the noise floor.

```bash
uv run --project scripts/testbench mem-ab --variant base=/path/to/vykar-base --variant cand=target/profiling/vykar
uv run --project scripts/testbench mem-ab --variant base=a --variant cand=b --workload incremental,unchanged --rounds 8
uv run --project scripts/testbench mem-ab --variant base=a --variant cand=a --corpus small --rounds 2
```

Sweeps take a host-wide lock (`/tmp/vykar-mem-ab.lock`), so concurrent invocations queue instead of perturbing each other.

`--workload` is comma-separated, of `full` (the template is the initialised empty repository; timed backup of gen-0), `incremental` (the template holds a backup of gen-0; timed backup of gen-1) and `unchanged` (same template; timed no-change backup of gen-0); `both` (the default) means `full,incremental`. The data is `--corpus` (default `default`). `--workload restore` (on its own) backs up gen-0 once and measures `vykar restore -R mem-ab latest <dest>`. The repository is not copied per run (restore does not change it); only the small cache directory is reset, and `<dest>` (`--restore-dest`, default `$RUNTIME_ROOT/mem-ab-restore-dest`, so not on `/mnt/repos`) is recreated empty before and deleted after every run. `--reuse-work-dir` (implies `--keep`) reuses a work dir seeded by an earlier restore sweep, or seeds it if absent:

```bash
uv run --project scripts/testbench mem-ab --workload restore --work-dir /mnt/repos/mem-ab-restore --reuse-work-dir \
  --variant base=~/runtime/restore-mem/bin/vykar-base --variant cand=target/profiling/vykar --rounds 5
```

Every run also polls `/proc/<pid>/status` every 50 ms: `results.json`/`results.tsv` carry peak VmRSS/RssAnon/RssFile/RssShmem/Threads, the summary shows median peak RssAnon and RssFile+RssShmem, and `<workload>.r<N>.<variant>.timeline.tsv` holds the samples. Polled peaks can miss spikes shorter than the interval; `maxrss_kb` is the last polled `VmHWM`, the kernel's high-water mark, so it only misses growth in the final interval. (`ru_maxrss` from `wait4` is not used for polled runs: it is never below the harness's own RSS at spawn time, because exec carries the forked address space's high-water mark over.)

### `net-ab` — interleaved A/B over a shaped network link

Runs `vykar backup` against a network backend with simulated WAN latency on loopback and compares binaries the same way `mem-ab` does (each variant once per round, order rotated, medians plus round-paired deltas against the first variant). `--backend` is `s3` (MinIO), `rest` (vykar-server), `sftp` (sshd) or `local` (unshaped reference). Every run gets a fresh repository (`init`, then the `--workload` chain: default `full` = timed backup of gen-0 of `--corpus`; `incremental` = timed backup of gen-1 on top of it, also added by `--incremental`; `unchanged`; `restore`), which is deleted afterwards.

```bash
uv run --project scripts/testbench net-ab --backend s3 --variant base=/path/to/vykar-base --variant cand=target/release/vykar
uv run --project scripts/testbench net-ab --backend sftp --variant base=a --variant cand=b --rounds 5 --delay-ms 20 --rate 1gbit
uv run --project scripts/testbench net-ab --backend rest --variant base=a --variant cand=a --variant-conn cand=8 --incremental
```

- **Shaping**: only the backend's TCP port (taken from the repository URL: MinIO 9000, `REST_URL` 8585, `SFTP_PORT` 22 by default) is routed through netem on `lo` (prio qdisc with 4 bands, u32 sport/dport filters into band 4). `--delay-ms` is per direction, so RTT = 2x (default 20 → 40 ms RTT); `--rate` adds a netem rate limit. `--delay-ms 0` adds no delay but still routes the port through a count-only `pfifo` so bandwidth is measured. The `local` backend never touches `tc`. Uses passwordless `sudo /sbin/tc`; IPv4 loopback endpoints only.
- **netem state** is read first and put back on exit, also on error, Ctrl-C and SIGTERM (`--keep-netem` leaves the shaping in place). An unshaped `lo` gets its qdisc removed; an existing setup in the same layout is rebuilt with its port, delay and rate. Any other qdisc on `lo` makes `net-ab` (and `benchmark --backend s3`/`rest`) refuse to run.
- **Locking**: `net-ab` and `benchmark` take `/tmp/vykar-s3bench.lock` and then `/tmp/vykar-mem-ab.lock`, so they queue behind (and block) `mem-ab` and each other.
- **Repositories**: `s3` uses `s3+http://<endpoint>/<--s3-bucket>/net-ab/<run-id>/r<N>.<variant>` (endpoint `$S3_ENDPOINT`, default `http://127.0.0.1:9000`); the bucket (default `vykar-net-ab`) is created if missing and removed at the end if `net-ab` created it and it is empty; cleanup deletes the objects under the run's prefix. `rest`: vykar-server serves one repository, so the server must be empty — `net-ab` refuses otherwise, or with `--rest-stash-existing` downloads a small pack-less repository into the out dir, and re-creates it (layout + objects) at the end; cleanup is `vykar delete` plus deleting whatever the run left. `sftp` uses `$SFTP_BASE_DIR/net-ab-sftp/<run-id>/r<N>.<variant>`; on loopback the run directory is removed locally (a `vykar delete` over a 40 ms SFTP link takes minutes), otherwise with `vykar delete`. `local` repos and every run's cache live in `--work-dir` (default `/mnt/repos/net-ab/<run-id>`), removed at the end.
- **Measurements** (per run, in `--out`, default `$RUNTIME_ROOT/net-ab/<stamp>`): wall and user/sys CPU from `wait4`; peak RSS (`VmHWM`), peak RssAnon and threads from a 100 ms `/proc` poller; the shaped band's byte counter (both directions, that port only) sampled every 100 ms into `<workload>.r<N>.<variant>.timeline.tsv` and ~250 ms MiB/s buckets in `.bw.tsv`, summarised as mean / p10 / p50 / p90 / max / cv / idle fraction over the active span, plus `avg_mibs` = bytes / wall. `results.json` holds all runs, `summary.txt` the table. Binaries that honour `$VYKAR_HTTP_TRACE` (a measurement-only patch, not in the tree) get a per-request summary in each run's `http` field; an empty or missing trace (always for SFTP) is ignored.

**Socket buffer limits.** At 40 ms RTT a TCP connection can move at most window / RTT. MinIO pins its buffers with `SO_RCVBUF`, which the kernel caps at `net.core.rmem_max`; with the Debian default (212992) every S3 measurement is capped at ~21 MiB/s until `net.core.rmem_max` (and `wmem_max`) are raised to 4194304. `net-ab` warns, without changing anything, when `net.core.rmem_max`, `net.core.wmem_max` or the `tcp_rmem`/`tcp_wmem` maxima are below 4 MiB while latency is on; `benchmark --backend s3` refuses to run. To raise them for a session: `sudo sysctl -w net.core.rmem_max=4194304 net.core.wmem_max=4194304`, then restart MinIO (`systemctl --user restart minio.service`), which sizes its sockets at startup. SFTP is additionally bounded by the SSH channel window the server advertises (OpenSSH: 2 MiB) per connection.

### `probe` — put-if-absent probe

Builds (or takes, `--probe-bin`) the `put_if_absent_probe` example and runs it against loopback targets; see `uv run --project scripts/testbench probe --help`.

## Tests

```bash
uv run --project scripts/testbench --with pytest pytest scripts/testbench/tests/
```
