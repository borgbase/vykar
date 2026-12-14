---
title: "Schedule Backups"
---

`vykar daemon` runs scheduled backup cycles as a foreground process. Each cycle executes the default actions (`backup → prune → compact → check`) for the repositories that are due, sequentially. The shutdown flag is checked between steps.

- **Scheduling**: a fixed interval (`schedule.every`) or a cron expression (`schedule.cron`), with optional random jitter. See [Configuration → Schedule](/configuration#schedule) for all fields.
- **Passphrase**: every repository needs a non-interactive passphrase source (`passcommand`, `passphrase`, or `VYKAR_PASSPHRASE` env); the daemon cannot prompt. At startup and on reload it only checks that a source is configured. A `passcommand` first runs in the repository's cycle, after its `before` hooks; a failure there is a failed step (`failed` and `finally` hooks run).
- **Scheduler lock**: the daemon and GUI share a process-wide scheduler lock under the local config directory so only one scheduler is active at a time. On Unix this uses `flock(2)`, on Windows `LockFileEx`; the OS releases it when the process exits.

A minimal schedule:

```yaml
schedule:
  enabled: true
  every: "6h"                  # fixed interval
  # cron: "0 3 * * *"         # OR 5-field cron (mutually exclusive with every)
```

The [desktop GUI](/install/gui) uses the same `schedule` block when it runs in the tray.

## Per-repository cadence

Each repository can override the global stanza with its own `schedule:` block —
hourly to a local NAS, daily to a remote server. See
[Per-repository schedules](/configuration#per-repository-schedules) for the
config shape and its rules.

```yaml
schedule:
  enabled: true
  every: "1d"

repositories:
  - url: sftp://backup@remote/srv/vykar
    label: remote
  - url: /mnt/nas/vykar
    label: nas
    schedule:
      enabled: true
      every: "1h"
```

How the daemon runs this:

- The loop sleeps until the **earliest** upcoming per-repo run, then runs a cycle
  for only the repositories whose slot has arrived. Each is rescheduled to
  `now + interval` after it runs (drift, not fixed slots).
- The GUI schedules by the same rules.
- The daemon starts as long as **at least one** repository has an enabled
  schedule; otherwise it exits with `schedule.enabled is false for all
  repositories`.
- Repositories with a disabled schedule stay loaded: skipped by the timer, but
  still covered by `SIGUSR1` cycles, the status page, and the startup check
  for a passphrase source.
- `on_startup` is per repository — only the repos that set it back up at start.
- An `every` or `cron` that does not parse is refused when the config loads.
  A repository whose cadence still cannot be computed (a cron expression with
  no upcoming match) is logged as a warning and dropped from the timer; the
  others keep running.

**Cycles are serial.** A repository that takes three hours to back up delays the
others' slots for that long — a missed slot fires on the next pass rather than
being skipped or run in parallel. This was always true; per-repository cadences
just make it visible. Keep the shortest interval comfortably longer than the
slowest repository's cycle.

## Read-only status page

<figure>
<a href="/images/daemon-status-page.webp"><img src="/images/daemon-status-page.webp" width="2198" height="1512" alt="Vykar daemon read-only status page" /></a>
<figcaption>The daemon's optional read-only status page: a basic overview of backup status on server machines.</figcaption>
</figure>

The daemon can serve a small read-only HTML page that mirrors the GUI overview — repository list, recent snapshots, sources, last cycle outcome, next scheduled run. It is **disabled by default**; opt in with `--http-listen` (or the `VYKAR_HTTP_LISTEN` environment variable):

```bash
vykar daemon --http-listen 127.0.0.1:7575
```

The flag takes a full `host:port` address. There is no implicit default — passing the flag without a value is an error. Port `7575` is the recommended convention but is not assumed.

What the page shows:
- Process info: hostname, pid, version, uptime, next scheduled run — the **earliest** across repositories, which is what the loop wakes at
- Schedule summary (interval / cron expression / `Off`, or `per-repo` when repositories have different cadences)
- Per-repository snapshot count, last snapshot time, total stored size, that repository's own next run (`Off` when its schedule is disabled), and a status: `pending` (not fetched yet), `ok`, `skipped` (its last cycle was skipped by a hook, or its repository was unavailable) or `error` (the last status fetch failed; the previous numbers are kept), with the time the row was last refreshed
- The 10 most recent snapshots across all repositories
- Configured sources and their target repositories
- Last cycle: started/finished timestamps, duration, outcome (`ok` / `partial` / `errors` / `skipped`). `skipped` means every attempted repository was [skipped by a hook](/configuration#skipping-a-run) or [unavailable](/configuration#unavailable-local-repositories)

The page auto-refreshes every 30 seconds via a `<meta http-equiv="refresh">` tag — no JavaScript, no external assets, no cache. Repository data is refreshed in the background, so a slow or unreachable repository never delays the page or a backup cycle: after each cycle for the repositories that ran, on a SIGHUP reload for new or failed repositories, and when a 60-second check finds the set of snapshots changed (for example after a `delete` or `prune` from the CLI). At startup each repository is fetched once, after the first cycle when `on_startup` is set. A repository with a `passcommand` is fetched only after a cycle has run it, with the passphrase that cycle accepted; the status page never runs a `passcommand`, so the row shows `pending` until the repository's first cycle (for a repository with a disabled schedule, its first `SIGUSR1` cycle), and stays `pending` if that cycle could not resolve the passphrase. When a reload changes a repository's passphrase source, or a cycle could not resolve it, the row keeps its last status and numbers and is not refreshed until a later cycle accepts a passphrase. Repositories in `skipped` or `error` are not contacted again until their next cycle. See [Daemon status refresh](/configuration#skipping-a-run).

Endpoints:
- `GET /` — HTML overview
- `GET /healthz` — `200 OK` plain text, suitable for Docker / Kubernetes liveness probes
- `GET /api/status.json` — the data of `/` as raw values, JSON-serialized

The JSON carries `"schema": 1`, the same version as [`--json`](/commands#json-output), with the same rules: RFC 3339 UTC timestamps, sizes in bytes, `null` for absent values, and fields only added within a version. Its field set changed with schema 1; earlier versions served formatted strings.

- `process`: `hostname` (the short system hostname, as recorded in snapshots without a [`hostname`](/configuration#hostname) override), `pid`, `version`, `started_at`, `uptime_seconds` and `next_run_at` (the earliest scheduled run, `null` when nothing is scheduled).
- `schedule_brief`: the cadence shared by all repositories, `"Off"`, or the literal `"per-repo"` when they differ.
- `repos`: one entry per repository with `name` (the label when there is one, else the url; the same value as `repository.name` in `--json`), `url`, `snapshot_count`, `last_snapshot_at`, `unique_stored_size` (the three are `null` until the first fetch), its own `next_run_at` (`null` when it is not scheduled), a `status` (`pending` / `ok` / `skipped` / `failed`) and `refreshed_at` (`null` until the first successful fetch).
- `recent_snapshots`: the newest snapshots across repositories, each with `repo_name` and the fields of a snapshot in `vykar list --json`.
- `sources`: each configured source with its `source_label`, `source_paths`, `exclude`, `exclude_if_present`, `target_repos` (empty: all repositories), `options`, `hooks`, `retention` and `command_dumps`.
- `last_cycle`: `started_at`, `finished_at`, `status` (`running` / `ok` / `partial` / `failed` / `skipped`, `null` before the first cycle), `duration_seconds`, `had_error`, `had_partial`, and `repos`: the repositories the last finished cycle reached, each with `name`, `url` and `steps` such as `{"step": "backup", "status": "failed", "kind": "hook"}`. `status` and `kind` are the names of [`--json`](/commands#json-output), and `kind` is always present: `null` for `ok` and `partial`; the step's message is not included, because it can hold hook command lines (often ping URLs with tokens) and error text, which stay in the daemon's log. While a cycle runs, `repos` still shows the previous cycle's steps.

There are no write actions: no "Run Backup" button, no config edits, no authentication. The page is purely an inspection surface.

### Bind safety

Non-loopback bind addresses (anything outside `127.0.0.0/8` and `::1`, including `0.0.0.0` and `::`) are **rejected at startup** unless you also pass `--http-allow-public` (or set `VYKAR_HTTP_ALLOW_PUBLIC=1`):

```bash
vykar daemon --http-listen 0.0.0.0:7575 --http-allow-public
```

The page exposes repository names, URLs, snapshot identifiers, and source paths — information that is sensitive on most deployments. The two-flag rule prevents accidentally exposing this on a public interface. If you need to expose it beyond the host, terminate TLS and add authentication in a reverse proxy (nginx, Caddy, Traefik) — vykar speaks plain HTTP only.

```text
+----------------+   loopback   +------------+   public TLS   +------+
| vykar daemon   | <----------- | reverse    | <------------- | user |
| 127.0.0.1:7575 |              | proxy      |                +------+
+----------------+              +------------+
```

## Config reload via SIGHUP

Send `SIGHUP` to the daemon process to reload the configuration file without restarting:

```bash
kill -HUP $(pidof vykar)
```

Reload behavior:
- The reload takes effect **between backup cycles** — a cycle in progress runs to completion first
- `on_startup` is ignored on reload; every repository's next run is recalculated from its schedule relative to now
- If the new config is **invalid** (parse error, empty repositories, no repository with `schedule.enabled: true`, a repository without a passphrase source), the daemon logs a warning and continues with the previous config
- If the new config is **valid**, repos and schedules are replaced and the next run times are recalculated
- The daemon keeps a passphrase only after a repository accepted it, and drops it when that repository's `encryption` passphrase settings change on reload. If the repository refuses a kept passphrase, the daemon resolves it again from the configuration, so a passphrase changed together with its `passcommand` secret is picked up on the next cycle without `SIGHUP`

## Ad-hoc backup via SIGUSR1

Send `SIGUSR1` to the daemon to trigger an immediate backup cycle:

```bash
kill -USR1 $(pidof vykar)
```

- The cycle covers **all** configured repositories, regardless of their individual cadence (including repos whose schedule is disabled)
- The cycle runs **between scheduled backups** — a cycle in progress runs to completion first, then the triggered cycle starts
- Each repository's existing slot is **preserved** when the ad-hoc cycle finishes before it; only slots the ad-hoc cycle overran are recalculated from the current time (same as after any regular cycle)
- With systemd: `systemctl kill -s USR1 vykar`

## Deployment

### systemd

Create a unit file at `/etc/systemd/system/vykar.service`:

```ini
[Unit]
Description=Vykar Backup Daemon
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=/usr/local/bin/vykar --config /etc/vykar/config.yaml daemon
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
RestartSec=60

# Writable state, created by systemd before the service starts:
# /var/cache/vykar (file cache, repository identity pins) and
# /var/lib/vykar (scheduler lock, installation ID).
CacheDirectory=vykar
StateDirectory=vykar
Environment=XDG_CACHE_HOME=/var/cache
Environment=XDG_CONFIG_HOME=/var/lib

# Security hardening
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=read-only
PrivateTmp=true
PrivateDevices=true
# If backing up to a local path, make it writable, e.g.:
# ReadWritePaths=/mnt/backup/vykar

# Passphrase via environment file (optional)
# EnvironmentFile=/etc/vykar/env

[Install]
WantedBy=multi-user.target
```

> **Do not use `ReadWritePaths=%h/.cache/vykar`**: systemd builds the unit's mount namespace *before* running any `ExecStartPre=` command, and every path in `ReadWritePaths=` must already exist at that point. On a fresh install `~/.cache/vykar` does not, so the unit fails with `Failed to set up mount namespacing … status=226/NAMESPACE` — and an `ExecStartPre=` that creates the directory runs too late to help. `CacheDirectory=`/`StateDirectory=` avoid this: systemd creates those directories itself and makes them writable automatically.

The two `Environment=` lines are what point vykar at them — it follows the XDG base directory spec on Linux. Without them it would use `~/.cache/vykar`, which `ProtectHome=read-only` makes unwritable; the daemon still runs, but silently loses its file cache and repository identity pinning. With `User=` set, the same unit works unchanged — systemd creates the directories owned by that user.

> **Local repositories**: the `ProtectSystem=strict` directive makes the filesystem read-only by default. If any repository target is a local path, add it to `ReadWritePaths` or the backup will fail with "Read-only file system".

> **Snapshot hooks**: `PrivateDevices=true` hides physical block devices and `ProtectSystem=strict` blocks mounting, so the ZFS/Btrfs/LVM snapshot patterns in [Recipes](/recipes) need both relaxed to work from inside the unit.

Then enable and start:

```bash
systemctl daemon-reload
systemctl enable --now vykar
```

Reload configuration after editing the config file:

```bash
systemctl reload vykar
```

Check status and logs:

```bash
systemctl status vykar
journalctl -u vykar -f
```

### launchd (macOS)

Scheduled backups on macOS need **Full Disk Access** (FDA), or vykar silently skips
everything under `~/Documents`, `~/Desktop`, `~/Library`, and Time Machine volumes.
Two macOS rules decide whether that grant sticks:

> **Use the bundled binary, not `/usr/local/bin/vykar`.** Apple's position is that FDA
> "has only ever been *fully* supported for bundled executables" — TCC identifies a
> client by its `CFBundleIdentifier`, and a bare command-line binary has none. Grants
> made to a loose binary are keyed by path and code hash instead, and quietly stop
> applying when the binary is replaced. The macOS archive therefore ships `vykar`
> inside the app bundle as well (added after v0.19.0).

Install the bundle once, then point launchd at the copy inside it:

```bash
tar xzf vykar-*-aarch64-apple-darwin.tar.gz
sudo cp -R "Vykar Backup.app" /Applications/
"/Applications/Vykar Backup.app/Contents/MacOS/vykar" --version
```

Grant FDA to **`/Applications/Vykar Backup.app`** in System Settings → Privacy &
Security → Full Disk Access. The bundled `vykar` inherits the bundle's identity, so the
grant survives updates as long as the bundle keeps its Developer ID signature.

A per-user agent at `~/Library/LaunchAgents/com.borgbase.vykar.plist`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.borgbase.vykar</string>
    <key>ProgramArguments</key>
    <array>
        <string>/Applications/Vykar Backup.app/Contents/MacOS/vykar</string>
        <string>--config</string>
        <string>/Users/USERNAME/.config/vykar/config.yaml</string>
        <string>daemon</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>/Users/USERNAME/Library/Logs/vykar.log</string>
    <key>StandardErrorPath</key>
    <string>/Users/USERNAME/Library/Logs/vykar.log</string>
</dict>
</plist>
```

```bash
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.borgbase.vykar.plist
launchctl print gui/$(id -u)/com.borgbase.vykar     # state, last exit status
launchctl bootout gui/$(id -u)/com.borgbase.vykar   # stop and unload
```

This runs `vykar daemon`, which keeps its own schedule (`schedule.every` or
`schedule.cron`) in one long-lived process. To have launchd do the scheduling instead,
replace `daemon` with `backup`, drop `KeepAlive`, and add a `StartCalendarInterval`
dictionary — but note that a launchd agent only runs while the user is logged in, and a
missed slot fires at the next login rather than being caught up.

The passphrase must come from `passcommand`, `passphrase`, or `VYKAR_PASSPHRASE`; a
launchd job cannot answer an interactive prompt. `passcommand` reading from the login
keychain is the usual choice. A `passcommand` that uses the 1Password desktop app
integration fails whenever the 1Password app is locked; use a 1Password service account
instead (see [Password managers](/configuration#password-managers)).

**Do not use cron on macOS.** TCC attributes a cron job's file access to
`/usr/sbin/cron`, not to the program it runs, so granting FDA to vykar has no effect —
you would have to grant it to `cron` itself, which hands full disk access to every job
in every user's crontab.

**Do not ad-hoc sign vykar** (`codesign --sign - /usr/local/bin/vykar`). It replaces the
Developer ID identity with one whose code hash changes on every update, so the FDA grant
breaks each time you upgrade and has to be toggled off and on again. If macOS kills
vykar on launch with `Killed: 9`, the signature is invalid — check with
`codesign --verify --strict --verbose=2` and reinstall rather than re-signing.

Backups run from a background launchd job also cannot list cloud-only (dataless)
directories; see [Cloud-only content on macOS](/backup#cloud-only-content-on-macos-icloud-drive-dropbox-onedrive) for what that omits.

### Docker

The default Docker entrypoint runs `vykar daemon`. See [Installing — Docker](/install/docker) for container setup, volume mounts, and Docker Compose examples.

To enable the read-only status page in Docker, set `VYKAR_HTTP_LISTEN` (and `VYKAR_HTTP_ALLOW_PUBLIC=1` if binding to `0.0.0.0`) and publish port 7575 — the entrypoint and CMD do not need to change:

```bash
docker run -d --name vykar-daemon \
  -p 7575:7575 \
  -e VYKAR_HTTP_LISTEN=0.0.0.0:7575 \
  -e VYKAR_HTTP_ALLOW_PUBLIC=1 \
  -v /etc/vykar:/etc/vykar:ro \
  ghcr.io/borgbase/vykar
```

Compose equivalent:

```yaml
services:
  vykar:
    image: ghcr.io/borgbase/vykar
    environment:
      VYKAR_HTTP_LISTEN: "0.0.0.0:7575"
      VYKAR_HTTP_ALLOW_PUBLIC: "1"
    ports:
      - "7575:7575"
    volumes:
      - /etc/vykar:/etc/vykar:ro
```

Environment variables recognised by the daemon:

| Variable | Equivalent flag | Purpose |
|---|---|---|
| `VYKAR_HTTP_LISTEN` | `--http-listen ADDR` | Bind a read-only HTTP status page (e.g. `0.0.0.0:7575`); unset means disabled |
| `VYKAR_HTTP_ALLOW_PUBLIC` | `--http-allow-public` | Permit non-loopback bind addresses |
| `VYKAR_CONFIG` | `--config PATH` | Override config file path |
| `VYKAR_PASSPHRASE` | — | Repository passphrase (skips interactive prompt) |

To reload configuration in a running container:

```bash
docker kill --signal=HUP vykar-daemon
# or with Compose:
docker compose kill -s HUP vykar
```

To trigger an immediate backup:

```bash
docker kill --signal=USR1 vykar-daemon
# or with Compose:
docker compose kill -s USR1 vykar
```

Next: [Maintain the Repository](/maintenance)
