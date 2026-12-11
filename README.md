# Vykar Backup

The fastest and most resource-efficient encrypted, deduplicated backup tool we have benchmarked. Written in Rust and centered around a friendly YAML config file.

Inspired by [BorgBackup](https://github.com/borgbackup/borg/), [Borgmatic](https://torsion.org/borgmatic/), [Restic](https://github.com/restic/restic), and [Rustic](https://github.com/rustic-rs/rustic). Vykar uses its own on-disk format and is not compatible with Borg or Restic repositories.

**⚠️ Don't use for production backups yet, but do test it along other backup tools.**

## Benchmarks

On a 49 GiB / 367k-file corpus, Vykar backs up 1.4x faster than the next-fastest tool (2.4x faster than Restic) and uses the least CPU and the least memory of all tools tested — for both backup and restore.

![Backup Tool Benchmark: Vykar is fastest with the lowest CPU and memory use compared to Restic, Rustic, Borg and Kopia](docs/public/images/benchmark.summary.png)

All benchmarks were run 5x on the same idle Intel i7-6700 CPU @ 3.40GHz machine with 2x Samsung PM981 NVMe drives, with results averaged across all runs. Compression settings were chosen to keep resulting repository sizes comparable. The sample corpus is a mix of small and large files with varying compressibility. See [detailed results](docs/public/images/summary.json) or our [benchmark script](https://github.com/borgbase/vykar/tree/main/scripts) for full details.


## Features

- **Fast and lean** — fastest backup and restore of the tools we benchmarked, with the lowest CPU and memory use
- **Encrypted by default** — client-side AES-256-GCM or ChaCha20-Poly1305; the storage never sees your keys
- **Deduplicated and compressed** — content-defined chunking with LZ4 or Zstandard keeps incremental backups small
- **One YAML file** — repositories, sources, retention, excludes, and schedule, with hooks for monitoring and command dumps for databases
- **Storage backends** — local filesystem, S3 (any compatible provider), SFTP, or the dedicated REST server
- **Verifiable** — full or sampled integrity checks, repair, a redundant repository key, and restore that salvages around damage
- **Append-only storage** — REST server with append-only enforcement, quotas, and server-side compaction, or S3 Object Lock
- **Find and restore** — search files across snapshots, browse via built-in WebDAV and web UI, or use the desktop GUI
- **Runs unattended** — built-in scheduler (interval or cron) with a [read-only HTTP status page](docs/src/content/docs/daemon.md#read-only-status-page), resource limits, and concurrent backups from multiple machines
- **Cross-platform** — Linux, macOS, and Windows; single binary, Docker image, Ansible role


## Quick start

```bash
curl -fsSL https://vykar.borgbase.com/install.sh | sh
```

Or download the latest release for your platform from the [releases page](https://github.com/borgbase/vykar/releases). A [Docker image](https://vykar.borgbase.com/install#docker) is also available.

```bash
# Generate a starter config and edit it
vykar config

# Initialize the repository and run a backup
vykar init
vykar backup

# List snapshots
vykar list
```

See the [full documentation](https://vykar.borgbase.com) for storage backends, restore, maintenance, and more.


## Desktop UI

<p align="center">
  <img src="docs/public/images/gui-screenshot.webp" alt="Vykar GUI" width="380">
</p>

`vykar-gui` is a Slint-based desktop app that uses `vykar-core` directly (it does not shell out to the CLI).

- Run backups on demand
- List snapshots and browse snapshot contents
- Extract snapshot contents
- Run in the system tray with periodic background backups
- Uses `vykar.yaml` as the source of truth; edits made in the GUI apply on save, edits made elsewhere on Reload

Periodic GUI scheduling is configured in `vykar.yaml` via:

```yaml
schedule:
  enabled: true
  every: "24h"
  on_startup: false
  jitter_seconds: 0
```

## Security

To report a security vulnerability, please email [hello@borgbase.com](mailto:hello@borgbase.com).

## License

GNU General Public License v3.0
