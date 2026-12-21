---
title: "Comparison"
tableOfContents: false
---

<span class="wide-page" hidden></span>

How Vykar compares with Borg, Restic, Rustic, Kopia, Arq and the Backblaze Computer Backup client. Other tools change, so check each project's documentation for current details.

## Workflow & UX

| Aspect | Borg | Restic | Rustic | Kopia | Arq | Backblaze | Vykar |
|--------|------|--------|--------|-------|-----|--------|-------|
| **Configuration** | CLI (YAML via Borgmatic) | CLI (YAML via ResticProfile) | TOML config file | JSON config + CLI policies | GUI backup plans (`arqc` CLI runs plans, cannot create them) | GUI preferences (`bzcli` and JSON for admin deployment) | YAML config with env-var expansion |
| **Scheduling** | Via Borgmatic | Via ResticProfile | External (cron/systemd) | Built-in (interval, cron) | Built-in (hourly, daily, weekly, on drive connect) | Built-in (continuous, daily, manual) | Built-in (`vykar daemon`) |
| **Storage** | borgstore + SSH RPC | Local, S3, SFTP, REST, rclone | Local, S3, SFTP, REST | Local, S3, Azure, GCS, B2, SFTP, WebDAV, Rclone | [Local, NAS, SFTP, S3 (incl. Glacier), B2, GCS, cloud drives](https://www.arqbackup.com/documentation/arq7/English.lproj/storageLocations.html) | Backblaze cloud only, [one region per account](https://www.backblaze.com/computer-backup/docs/select-a-data-region) | Local, S3, SFTP, REST + vykar-server |
| **Automation** | Via Borgmatic (hooks + DB dumps) | Via ResticProfile (hooks only) | Native hooks | Native (before/after actions) | Pre/post-backup scripts | None | Native hooks + generic command capture |
| **Restore UX** | FUSE mount + Vorta (third-party) | FUSE mount + Backrest (third-party) | FUSE mount | FUSE mount or WebDAV + built-in UI | Built-in GUI browser (no mount) | [Web ZIP download, restore app, USB drive by mail](https://www.backblaze.com/computer-backup/docs/create-a-restore) | Built-in WebDAV + desktop GUI |
| **Compression** | LZ4, Zstd, Zlib, LZMA, None | Zstd, None | Zstd, None | Gzip, Zstd, S2, LZ4, Deflate, Pgzip | LZ4 | [ZIP (lossless)](https://www.backblaze.com/computer-backup/docs/en/supported-backup-data) | LZ4, Zstd, None |

## Repository Operations & Recovery

| Aspect | Borg | Restic | Rustic | Kopia | Arq | Backblaze | Vykar |
|--------|------|--------|--------|-------|-----|--------|-------|
| **Concurrent backups** | v1: exclusive; v2: shared locks | Shared locks for backup | [Lock-free](https://rustic.cli.rs/docs/commands/backup.html) | [Concurrent multi-client](https://kopia.io/docs/advanced/architecture/) | One writer per backup set (no locking documented) | One client per computer backup | Session-based; concurrent commits on storage with put-if-absent, one at a time otherwise |
| **Repository access** | SSH, append-only | rest-server, append-only | Via rustic-server | Built-in server with ACLs | Storage credentials; [object lock](https://www.arqbackup.com/documentation/arq7/English.lproj/objectLock.html) for backup records | Vendor-managed; [Safety Freeze](https://www.backblaze.com/computer-backup/docs/safety-freeze) blocks deletion on state mismatch | REST server, append-only, quotas |
| **Crash recovery** | Checkpoints, rollback | Atomic rename | Atomic rename ([caveats](https://github.com/rustic-rs/rustic/discussions/1537)) | Atomic blobs ([caveats](https://github.com/kopia/kopia/issues/4305)) | Not documented | Not documented | Journals + two-phase commit |
| **Prune / GC safety** | Exclusive lock | Exclusive lock | Two-phase delete (23h) | Time-based GC (24h min) | [Unreferenced data removed after each backup](https://www.arqbackup.com/documentation/arq7/English.lproj/removeUnreferencedData.html); no lock documented | Vendor-side, by [version history](https://www.backblaze.com/cloud-backup/features/extended-version-history) window (30 d, 1 y, forever) | Mark-and-sweep in sessions; 12 h grace for unreferenced packs (no lock) |
| **Data verification** | `check --repair`, full verify | `check --read-data`, repair | Restic-compat check | Verify + optional ECC | [Back up and Validate](https://www.arqbackup.com/documentation/arq7/English.lproj/validate.html) (local, NAS, SFTP, pCloud only) | Not documented (no user-run check) | `check --verify-data`, server offload |
| **Unchanged-file reuse** | Persistent local filecache (v1 repo-wide; v2 per-series) | Parent snapshot tree | Parent snapshot tree(s) | Previous snapshot manifests/dirs | Local cache plus file-system change events | Periodic rescan (about hourly); files over 100 MB in fixed 10 MB chunks | Per-source local filecache with parent-snapshot fallback |

## Security Model

| Aspect | Borg | Restic | Rustic | Kopia | Arq | Backblaze | Vykar |
|--------|------|--------|--------|-------|-----|--------|-------|
| **Crypto construction** | [v1: AES-CTR + HMAC (E&M); v2: AEAD](https://borgbackup.readthedocs.io/en/stable/internals/security.html) | [AES-CTR + Poly1305 (E-t-M)](https://restic.readthedocs.io/en/stable/100_references.html#keys-encryption-and-mac) | AES-CTR + Poly1305 (Restic-compat) | [AES-GCM / ChaCha20 (AEAD)](https://kopia.io/docs/advanced/architecture/) | [AES-256-CBC + HMAC-SHA256 (E-t-M), optional](https://www.arqbackup.com/documentation/arq7/English.lproj/dataFormat.html) | [AES-128 per file, key wrapped with RSA-2048](https://www.backblaze.com/cloud-backup/features/backup-encryption); web restores decrypt server-side | AES-GCM / ChaCha20 (AEAD, AAD) |
| **Key derivation** | v1: PBKDF2; v2: Argon2 | scrypt (fixed params) | scrypt (Restic-compat) | scrypt | PBKDF2-SHA256 (200,000 rounds) | Not documented (optional private encryption key passphrase) | Argon2id (fixed params) |
| **Content addressing** | Keyed HMAC-SHA-256 / BLAKE2b | [SHA-256](https://restic.readthedocs.io/en/stable/100_references.html#backups-and-deduplication) | SHA-256 (Restic-compat) | Keyed hash (BLAKE2B-256-128 default) | Salted SHA-256 | Not documented | Keyed BLAKE3 (repo format v3; keyed BLAKE2b-256 in v2) |
| **Key zeroization** | Python GC (non-deterministic) | Go GC (non-deterministic) | Rust `zeroize` | Go GC (non-deterministic) | Not documented | Not documented | `ZeroizeOnDrop` on all key types |
| **Implementation safety** | Python + C extensions | Go (GC, bounds-checked) | Rust (minimal unsafe) | Go (GC, bounds-checked) | Closed source (Objective-C, .NET) | Closed source | Rust (minimal unsafe) |

<small>

**Crypto construction**: AEAD (Authenticated Encryption with Associated Data) provides confidentiality and integrity in a single pass. Encrypt-and-MAC (E&M) and Encrypt-then-MAC (E-t-M) are older two-step constructions. Domain-separated AAD binds ciphertext to its intended object type and identity, preventing cross-object substitution.

**Content addressing**: In a confirmation-of-file attack, an adversary who knows a file's content computes its expected chunk ID to confirm the file exists in the repository. A keyed hash rules this out by construction: without the repository key the ID cannot be computed. Tools that use an unkeyed hash (Restic, Rustic) are not exposed by that choice alone — they keep the plaintext hashes inside encrypted indexes and pack headers, so the defence rests on those staying confidential rather than on the hash itself.

**Key zeroization**: `ZeroizeOnDrop` overwrites key material in memory immediately when it goes out of scope. Garbage-collected runtimes (Go, Python) may leave key bytes in memory until the GC reclaims the allocation.

</small>


## Inspired by

- [BorgBackup](https://github.com/borgbackup/borg/): architecture, chunking strategy, repository concept, and overall backup pipeline.
- [Borgmatic](https://torsion.org/borgmatic/): YAML configuration approach, pipe-based database dumps.
- [Rustic](https://github.com/rustic-rs/rustic): pack file design and architectural references from a mature Rust backup tool.
- **Name**: From Latin *vicarius* ("substitute, stand-in") — because a backup is literally a substitute for lost data.
