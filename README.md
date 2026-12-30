# Vykar Backup

Fast, resource-efficient, encrypted, deduplicated backups in Rust — with a native desktop app, single-binary CLI, and built-in daemon sharing one YAML config.

Inspired by [BorgBackup](https://github.com/borgbackup/borg/), [Borgmatic](https://torsion.org/borgmatic/), [Restic](https://github.com/restic/restic), and [Rustic](https://github.com/rustic-rs/rustic). Uses its own repository format (not compatible with Borg or Restic).

<p align="center">
  <a href="https://vykar.borgbase.com/install/gui">
    <img src="docs/public/images/gui-screenshot-simple.webp" alt="Vykar desktop app summary showing recent snapshots, stored data and automation" width="700">
  </a>
</p>

Desktop app for macOS, Linux, and Windows — setup wizard, structured settings, cross-snapshot search and restore, tray scheduling, and a built-in YAML editor.

## Benchmarks

On a 49 GiB / 367k-file corpus, Vykar backs up 1.4x faster than the next-fastest tool (2.4x faster than Restic) with the lowest CPU and memory use for both backup and restore.

![Backup Tool Benchmark: Vykar is fastest with the lowest CPU and memory use compared to Restic, Rustic, Borg and Kopia](docs/public/images/benchmark.summary.png)

Averaged over 5 runs on an idle Intel i7-6700 with 2x Samsung PM981 NVMe drives, using matched compression settings on a mixed-file corpus. See [detailed results](docs/public/images/summary.json) and the [benchmark scripts](https://github.com/borgbase/vykar/tree/main/scripts).

## Features

- **Fast and lean** — Rust, FastCDC chunking, keyed BLAKE3, and adaptive Zstd/LZ4 compression
- **All-in-one, no wrappers** — Desktop app, CLI, and daemon share one YAML config with scheduling (interval/cron, per-repo cadence), hooks, command dumps, retention, and a [status page](https://vykar.borgbase.com/daemon#read-only-status-page)
- **Zero-dependency restore** — Search, diff, and restore in the desktop app, CLI, or built-in WebDAV server and web UI (no FUSE needed)
- **Encrypted by default** — Client-side AES-256-GCM or ChaCha20-Poly1305, Argon2id key wrapping, keyed chunk IDs, and redundant key copies
- **Ransomware-resistant and resilient** — Append-only via [`vykar-server`](https://vykar.borgbase.com/server-setup) (with quotas and server-side compaction) or S3 Object Lock, concurrent multi-machine backups, and index repair from packs
- **Flexible storage** — Local disk, S3/S3-compatible, SFTP, or `vykar-server`; runs on Linux, macOS, Windows, and Docker

See [Design Goals](https://vykar.borgbase.com/goals) and the [comparison with Borg, Restic, Rustic, and Kopia](https://vykar.borgbase.com/comparison).

## Get Started

**Download Vykar Desktop** · [Installation guide](https://vykar.borgbase.com/install/gui)

[macOS (Apple Silicon)](https://github.com/borgbase/vykar/releases/latest/download/Vykar-macOS-arm64.zip) ·
[Windows (x64)](https://github.com/borgbase/vykar/releases/latest/download/Vykar-Windows-x64.exe) ·
[Linux (x86_64 AppImage)](https://github.com/borgbase/vykar/releases/latest/download/Vykar-Linux-x86_64.AppImage)

**Command Line:**

```bash
curl -fsSL https://vykar.borgbase.com/install.sh | sh
```

Or download a binary from [Releases](https://github.com/borgbase/vykar/releases) ([CLI guide](https://vykar.borgbase.com/install/cli)).

```bash
vykar config          # generate and edit starter config
vykar init            # initialize repository
vykar backup          # run a backup
vykar list            # list snapshots
```

**Docker:** Run scheduled backups with the web status page via `ghcr.io/borgbase/vykar` ([Docker guide](https://vykar.borgbase.com/install/docker)).

Full documentation: [vykar.borgbase.com](https://vykar.borgbase.com)

## Security

To report a security vulnerability, please email [hello@borgbase.com](mailto:hello@borgbase.com).

## License

GNU General Public License v3.0
