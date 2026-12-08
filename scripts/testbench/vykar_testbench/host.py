"""Host-level helpers shared by every testbench frontend.

- `measure`: the one way a command is run and measured: `wait4` rusage of
  exactly that child, a /proc/<pid>/status poller for RSS breakdown peaks, an
  optional timeout, output to a log file, and kill + reap of the child when
  this process is interrupted.
- page-cache drop, storage settle (sync / fstrim / nvme flush / cooldown),
  host-wide benchmark locks, signal shielding for cleanup;
- loopback netem shaping of one TCP port (prio qdisc + u32 filters), its byte
  counter and bandwidth statistics, and socket-buffer limit checks;
- small filesystem helpers (guarded child paths, sizes, free space).
"""

from __future__ import annotations

import contextlib
import fcntl
import ipaddress
import json
import os
import re
import shlex
import shutil
import signal
import statistics
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field

# Host-wide locks: one sweep at a time per host, since concurrent sweeps
# perturb each other's measurements. Frontends always take them in this order.
NET_LOCK_PATH = "/tmp/vykar-s3bench.lock"
MEM_LOCK_PATH = "/tmp/vykar-mem-ab.lock"
BENCH_LOCK_PATHS = (NET_LOCK_PATH, MEM_LOCK_PATH)

# /proc/<pid>/status fields sampled by the poller, all in kB except Threads.
STATUS_FIELDS = ("VmRSS", "RssAnon", "RssFile", "RssShmem", "VmHWM", "Threads")
POLL_INTERVAL_S = 0.05
TIMEOUT_RC = 124


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------


def log(msg: str) -> None:
    print(msg, flush=True)


def warn(msg: str) -> None:
    print(f"WARNING: {msg}", file=sys.stderr, flush=True)


def die(msg: str, code: int = 1) -> None:
    print(f"ERROR: {msg}", file=sys.stderr, flush=True)
    sys.exit(code)


# ---------------------------------------------------------------------------
# Measuring a command
# ---------------------------------------------------------------------------


def parse_proc_status(text: str) -> dict[str, int]:
    """Extract `STATUS_FIELDS` from a /proc/<pid>/status dump (kB / counts)."""
    out: dict[str, int] = {}
    for line in text.splitlines():
        key, sep, rest = line.partition(":")
        if sep and key in STATUS_FIELDS:
            parts = rest.split()
            if parts:
                out[key] = int(parts[0])
    return out


def peak_of(samples: list[dict[str, int]]) -> dict[str, int]:
    """Per-field maximum over poller samples (fields may be missing in some)."""
    peaks: dict[str, int] = {}
    for sample in samples:
        for key, value in sample.items():
            if key != "t_ms" and value > peaks.get(key, 0):
                peaks[key] = value
    return peaks


class ProcPoller:
    """Sample /proc/<pid>/status every `interval` seconds into a timeline TSV.

    Peaks are only as fine as the interval. VmHWM is the kernel's own high-water
    mark of the command's address space, so its last sample misses at most the
    growth of the final interval.
    """

    def __init__(
        self,
        pid: int,
        timeline_path: str | None,
        interval: float = POLL_INTERVAL_S,
        extra: Callable[[], dict[str, int]] | None = None,
        extra_fields: tuple[str, ...] = (),
    ) -> None:
        self.pid = pid
        self.interval = interval
        self.timeline_path = timeline_path
        # Optional extra per-sample probe (e.g. a network byte counter); its
        # keys are listed in `extra_fields` so the timeline gets columns for them.
        self.extra = extra
        self.fields = (*STATUS_FIELDS, *extra_fields)
        self.samples: list[dict[str, int]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self._start = time.monotonic()
        self._thread.start()

    def _run(self) -> None:
        path = f"/proc/{self.pid}/status"
        while not self._stop.is_set():
            try:
                with open(path) as f:
                    sample = parse_proc_status(f.read())
            except OSError:
                break
            if not sample:  # zombie: the status file no longer carries memory fields
                break
            if self.extra is not None:
                sample.update(self.extra())
            sample["t_ms"] = int((time.monotonic() - self._start) * 1000)
            self.samples.append(sample)
            self._stop.wait(self.interval)

    def stop(self) -> dict[str, int]:
        self._stop.set()
        self._thread.join()
        if self.timeline_path:
            with open(self.timeline_path, "w") as f:
                f.write("t_ms\t" + "\t".join(self.fields) + "\n")
                for s in self.samples:
                    f.write(f"{s['t_ms']}\t" + "\t".join(str(s.get(k, "")) for k in self.fields) + "\n")
        return peak_of(self.samples)


@dataclass
class Measurement:
    """What `measure` observed for one command."""

    argv: list[str]
    returncode: int
    wall_s: float = 0.0
    user_s: float = 0.0
    sys_s: float = 0.0
    maxrss_kb: int = 0
    voluntary_ctx_switches: int = 0
    involuntary_ctx_switches: int = 0
    fs_in: int = 0
    fs_out: int = 0
    peaks: dict[str, int] = field(default_factory=dict)
    samples: list[dict[str, int]] = field(default_factory=list)
    timed_out: bool = False
    log_path: str = ""

    @property
    def cpu_s(self) -> float:
        return self.user_s + self.sys_s

    def output(self) -> str:
        """The command's combined stdout/stderr (the whole log file)."""
        try:
            with open(self.log_path, errors="replace") as f:
                return f.read()
        except OSError:
            return ""

    def tail(self, n: int = 500) -> str:
        return self.output()[-n:]


def measure(
    argv: list[str],
    *,
    log_path: str,
    env: dict[str, str] | None = None,
    cwd: str | None = None,
    timeout: float | None = None,
    timeline_path: str | None = None,
    poll: bool = True,
    interval: float = POLL_INTERVAL_S,
    extra: Callable[[], dict[str, int]] | None = None,
    extra_fields: tuple[str, ...] = (),
    append: bool = False,
) -> Measurement:
    """Run `argv` with stdout+stderr in `log_path` and measure it.

    Uses `wait4` so the figures cover exactly this child, not earlier ones.
    `maxrss_kb` is the last polled VmHWM (`ru_maxrss` without a poller).
    The poller reads the still-unreaped child, so it never races a reused pid.
    `extra`/`extra_fields` add probe columns to every sample. On timeout the
    child is killed and the returncode is `TIMEOUT_RC`. If this process is
    interrupted (Ctrl-C, SIGTERM -> SystemExit) the child is killed and reaped
    before the exception propagates, so cleanup never races a live command.
    `append` adds to the log (prefixed by the command line) instead of
    replacing it, for setup steps that share one log.
    """
    result = Measurement(argv=list(argv), returncode=1, log_path=log_path)
    with open(log_path, "a" if append else "w") as logf:
        if append:
            logf.write(f"$ {shlex.join(argv)}\n")
            logf.flush()
        start = time.monotonic()
        try:
            proc = subprocess.Popen(argv, env=env, cwd=cwd, stdin=subprocess.DEVNULL,
                                    stdout=logf, stderr=subprocess.STDOUT)
        except OSError as exc:
            logf.write(f"cannot run {argv[0]}: {exc}\n")
            result.returncode = 127
            return result
        can_wait_nohang = hasattr(os, "waitid") and os.path.isdir(f"/proc/{proc.pid}")
        poller = ProcPoller(proc.pid, timeline_path, interval, extra, extra_fields) \
            if poll and can_wait_nohang else None
        reap_lock = threading.Lock()
        reaped = False
        timed_out = threading.Event()

        def on_timeout() -> None:
            with reap_lock:
                if not reaped:
                    timed_out.set()
                    proc.kill()

        timer = threading.Timer(timeout, on_timeout) if timeout else None
        if poller:
            poller.start()
        if timer:
            timer.daemon = True
            timer.start()
        status = usage = None
        try:
            if can_wait_nohang:
                # Wait for exit without reaping, so the poller can never read a
                # recycled pid; then reap with wait4 for the rusage.
                os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT)
            else:  # no waitid (macOS): reap directly, no poller
                with reap_lock:
                    _, status, usage = os.wait4(proc.pid, 0)
                    reaped = True
        except BaseException:
            if timer:
                timer.cancel()
            proc.kill()
            proc.wait()
            if poller:
                poller.stop()
            raise
        if poller:
            result.peaks = poller.stop()
            result.samples = poller.samples
        with reap_lock:
            if timer:
                timer.cancel()
            if usage is None:
                _, status, usage = os.wait4(proc.pid, 0)
            reaped = True
        result.wall_s = time.monotonic() - start
        proc.returncode = os.waitstatus_to_exitcode(status)
        if timed_out.is_set():
            logf.write(f"\nCommand timed out after {timeout:g} seconds: {shlex.join(argv)}\n")
    result.returncode = TIMEOUT_RC if timed_out.is_set() else proc.returncode
    result.timed_out = timed_out.is_set()
    result.user_s = usage.ru_utime
    result.sys_s = usage.ru_stime
    # ru_maxrss is not the command's own peak: exec carries over the high-water
    # mark of the address space the child was forked from, so every command
    # reports at least this harness's RSS at spawn time. The polled VmHWM starts
    # at exec; ru_maxrss is only the fallback for an unpolled or unsampled run.
    result.maxrss_kb = result.peaks.get("VmHWM") or usage.ru_maxrss
    result.voluntary_ctx_switches = usage.ru_nvcsw
    result.involuntary_ctx_switches = usage.ru_nivcsw
    result.fs_in = usage.ru_inblock
    result.fs_out = usage.ru_oublock
    return result


def run_logged(argv: list[str], log_path: str, *, env: dict[str, str] | None = None,
               cwd: str | None = None, timeout: float | None = None) -> Measurement:
    """An untimed setup/cleanup command appended to a shared log (no poller)."""
    return measure(argv, log_path=log_path, env=env, cwd=cwd, timeout=timeout, poll=False, append=True)


def capture(argv: list[str], env: dict[str, str] | None = None) -> str:
    """stdout+stderr of a short command, "" if it cannot run."""
    try:
        r = subprocess.run(argv, env=env, capture_output=True, text=True, check=False, timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return (r.stdout + r.stderr).strip()


# ---------------------------------------------------------------------------
# Caches, storage settle
# ---------------------------------------------------------------------------


def _sudo_ok() -> bool:
    return subprocess.run(["sudo", "-n", "true"], check=False, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL).returncode == 0


def _note(log_path: str | None, msg: str) -> None:
    if log_path:
        with open(log_path, "a") as f:
            f.write(msg + "\n")


def drop_caches(log_path: str | None = None) -> bool:
    """sync, then drop page/dentry/inode caches. Needs Linux + passwordless sudo.

    Returns whether the caches were dropped; skips silently (noting it in
    `log_path`) on macOS or without sudo.
    """
    subprocess.run(["sync"], check=False)
    if not os.path.exists("/proc/sys/vm/drop_caches"):
        return False
    if not _sudo_ok():
        _note(log_path, "drop_caches: passwordless sudo unavailable; skipping")
        return False
    r = subprocess.run(["sudo", "-n", "tee", "/proc/sys/vm/drop_caches"], input="3\n", text=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    _note(log_path, "drop_caches: done" if r.returncode == 0 else f"drop_caches: failed rc={r.returncode}")
    return r.returncode == 0


def _findmnt(path: str, column: str) -> str | None:
    if shutil.which("findmnt"):
        out = capture(["findmnt", "-n", "-o", column, "--target", path])
        return out.splitlines()[0] if out else None
    lines = capture(["df", "-P", path]).splitlines()
    if len(lines) < 2:
        return None
    parts = lines[1].split()
    if column == "TARGET":
        return parts[5] if len(parts) >= 6 else None
    return parts[0] if parts else None


def nvme_namespace_for_source(source: str | None) -> str | None:
    if not source or not source.startswith("/dev/nvme"):
        return None
    return source.rsplit("p", 1)[0] if "p" in source[len("/dev/nvme"):] else source


def storage_settle_targets(paths: list[str]) -> tuple[list[str], list[str]]:
    """Mount points to fstrim and nvme namespaces to flush for `paths`."""
    mounts: list[str] = []
    devices: list[str] = []
    for path in paths:
        while not os.path.exists(path):
            path = os.path.dirname(path)
        mount = _findmnt(path, "TARGET")
        if mount and mount not in mounts:
            mounts.append(mount)
        dev = nvme_namespace_for_source(_findmnt(path, "SOURCE"))
        if dev and dev not in devices:
            devices.append(dev)
    return mounts, devices


def storage_settle(log_path: str, mounts: list[str], devices: list[str], cooldown_s: float = 20) -> None:
    """sync + fstrim + nvme flush (each skipped without sudo) + cooldown sleep."""
    _note(log_path, "[settle] sync")
    subprocess.run(["sync"], check=False)
    sudo = _sudo_ok()
    for mount in mounts:
        ok = sudo and run_logged(["sudo", "-n", "fstrim", "-v", mount], log_path).returncode == 0
        if not ok:
            _note(log_path, f"[settle] fstrim skipped/failed mount={mount}")
    if shutil.which("nvme"):
        for dev in devices:
            ok = sudo and run_logged(["sudo", "-n", "nvme", "flush", dev], log_path).returncode == 0
            if not ok:
                _note(log_path, f"[settle] nvme flush skipped/failed device={dev}")
    if cooldown_s > 0:
        _note(log_path, f"[settle] cooldown sleep {cooldown_s:g}s")
        time.sleep(cooldown_s)


# ---------------------------------------------------------------------------
# Locks and signals
# ---------------------------------------------------------------------------


@contextlib.contextmanager
def host_locks(paths: tuple[str, ...] = BENCH_LOCK_PATHS) -> Iterator[None]:
    """Hold the host-wide benchmark locks (in the given, fixed order)."""
    held = []
    try:
        for path in paths:
            lock = open(path, "a")
            log(f"waiting for {path} ...")
            fcntl.flock(lock, fcntl.LOCK_EX)
            held.append(lock)
        yield
    finally:
        for lock in reversed(held):
            fcntl.flock(lock, fcntl.LOCK_UN)
            lock.close()


def _raise_exit(signum: int, _frame) -> None:
    raise SystemExit(128 + signum)


def install_exit_signals() -> None:
    """Turn SIGTERM/SIGHUP into SystemExit so `finally` cleanup runs."""
    signal.signal(signal.SIGTERM, _raise_exit)
    signal.signal(signal.SIGHUP, _raise_exit)


@contextlib.contextmanager
def shielded() -> Iterator[None]:
    """Ignore SIGINT/SIGTERM/SIGHUP while cleanup runs, so a second Ctrl-C cannot cut it short."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    sigs = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    old = {s: signal.signal(s, signal.SIG_IGN) for s in sigs}
    try:
        yield
    finally:
        for s, h in old.items():
            signal.signal(s, h)


# ---------------------------------------------------------------------------
# Filesystem helpers
# ---------------------------------------------------------------------------


def checked_child(parent: str, name: str) -> str:
    """parent/name, refusing empty or path-like components (guards every rmtree)."""
    if not parent or not os.path.isabs(parent) or os.path.realpath(parent) == "/":
        raise ValueError(f"refusing unsafe parent directory: {parent!r}")
    if not name or "/" in name or name in (".", ".."):
        raise ValueError(f"refusing unsafe path component: {name!r}")
    return os.path.join(parent, name)


def check_disjoint(path: str, protected: list[str], what: str = "directory") -> None:
    """Refuse `path` if it is /, or is inside / contains / equals a protected path."""
    d = os.path.realpath(path)
    if d == "/":
        raise ValueError(f"{what} must not be /")
    for p in protected:
        if not p:
            continue
        p = os.path.realpath(p)
        if d == p or d.startswith(p.rstrip("/") + "/") or p.startswith(d.rstrip("/") + "/"):
            raise ValueError(f"{what} {path} overlaps {p}")


def reset_dir(path: str) -> None:
    if os.path.exists(path):
        shutil.rmtree(path)
    os.makedirs(path)


def copy_tree(src: str, dst: str) -> None:
    if os.path.exists(dst):
        shutil.rmtree(dst)
    subprocess.run(["cp", "-a", "--reflink=auto", src, dst], check=True)


def du_bytes(path: str) -> int:
    """Apparent size of a tree in bytes; 0 if it does not exist."""
    r = subprocess.run(["du", "-sb", path], capture_output=True, text=True, check=False)
    parts = r.stdout.split()
    return int(parts[0]) if r.returncode == 0 and parts else 0


def tree_stats(path: str) -> tuple[int, int]:
    """(apparent bytes, regular file count) of a tree."""
    files = 0
    for _root, _dirs, names in os.walk(path):
        files += len(names)
    return du_bytes(path), files


def free_bytes(path: str) -> int:
    """Free bytes on the filesystem holding `path` (or its nearest existing parent)."""
    while not os.path.exists(path):
        path = os.path.dirname(path)
    st = os.statvfs(path)
    return st.f_bavail * st.f_frsize


def _device(path: str) -> int:
    while not os.path.exists(path):
        path = os.path.dirname(path)
    return os.stat(path).st_dev


def space_shortfall(needs: dict[str, int], margin: float = 1.1, free=free_bytes, device=_device) -> str:
    """Return a message if the paths' filesystems lack room for `needs` (bytes), else "".

    Needs of paths on the same filesystem add up.
    """
    by_dev: dict[int, tuple[list[str], int]] = {}
    for path, need in needs.items():
        paths, total = by_dev.get(device(path), ([], 0))
        by_dev[device(path)] = ([*paths, path], total + need)
    problems = []
    for paths, total in by_dev.values():
        have = free(paths[0])
        if have < total * margin:
            problems.append(f"{', '.join(paths)}: need ~{total * margin / 2**30:.1f} GiB, have {have / 2**30:.1f} GiB")
    return "; ".join(problems)


def median(values: list[float | None]) -> float | None:
    clean = [v for v in values if v is not None]
    return statistics.median(clean) if clean else None


# ---------------------------------------------------------------------------
# Loopback shaping (tc / netem)
# ---------------------------------------------------------------------------

TC = "/sbin/tc"
DEV = "lo"
SHAPED_CLASS = "1:4"  # band 4 of the prio qdisc; the default priomap only uses bands 1-3
LEAF_HANDLE = "40:"
NETEM_LIMIT = 200000  # packets; the netem default (1000) drops at high BDP
BUCKET_MS = 250  # bandwidth bucket for the stability stats
# Below this, a socket that pins its buffer with SO_RCVBUF/SO_SNDBUF (MinIO
# does) is window-capped at about value / RTT per connection.
SOCKET_BUFFER_MIN = 4 * 2**20


def is_ipv4_loopback(host: str) -> bool:
    """The u32 filters match IPv4 only and netem shapes `lo` only."""
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        return False
    return addr.version == 4 and addr.is_loopback


@dataclass(frozen=True)
class Shaping:
    """Shaping of `ports` on lo. delay_ms == 0 and no rate = count-only leaf (pfifo)."""

    ports: tuple[int, ...]
    delay_ms: float = 0.0
    rate: str | None = None
    limit: int = NETEM_LIMIT

    def __post_init__(self) -> None:
        # tc prints rates in its own case ("1Gbit" for "1gbit"); compare case-insensitively.
        if self.rate is not None:
            object.__setattr__(self, "rate", self.rate.lower())

    @property
    def shapes(self) -> bool:
        return self.delay_ms > 0 or self.rate is not None


def tc_teardown_command() -> list[str]:
    return ["qdisc", "del", "dev", DEV, "root"]


def tc_setup_commands(sh: Shaping) -> list[list[str]]:
    """tc argv lists (without the `sudo tc` prefix) that build `sh` on a bare lo."""
    cmds = [["qdisc", "add", "dev", DEV, "root", "handle", "1:", "prio", "bands", "4"]]
    leaf = ["qdisc", "add", "dev", DEV, "parent", SHAPED_CLASS, "handle", LEAF_HANDLE]
    if sh.shapes:
        leaf += ["netem", "delay", f"{sh.delay_ms:g}ms", "limit", str(sh.limit)]
        if sh.rate:
            leaf += ["rate", sh.rate]
    else:
        leaf += ["pfifo", "limit", str(sh.limit)]
    cmds.append(leaf)
    for port in sh.ports:
        for direction in ("dport", "sport"):
            cmds.append([
                "filter", "add", "dev", DEV, "protocol", "ip", "parent", "1:0", "prio", "1", "u32",
                "match", "ip", "protocol", "6", "0xff", "match", "ip", direction, str(port), "0xffff",
                "flowid", SHAPED_CLASS,
            ])
    return cmds


_DELAY_UNITS = {"us": 0.001, "ms": 1.0, "s": 1000.0}


def _parse_delay_ms(text: str) -> float:
    m = re.fullmatch(r"(\d+(?:\.\d+)?)(us|ms|s)", text)
    if not m:
        raise ValueError(f"unrecognised netem delay: {text}")
    return float(m.group(1)) * _DELAY_UNITS[m.group(2)]


def parse_lo_state(qdisc_text: str, filter_text: str) -> Shaping | None:
    """Recognise the lo state from `tc qdisc show` / `tc filter show` output.

    Returns None for an unshaped lo (noqueue / nothing), a `Shaping` for a
    setup in the layout `tc_setup_commands` (and netem.sh) builds, and raises
    ValueError for anything else, which the testbench then refuses to touch.
    """
    qdiscs = [line.split() for line in qdisc_text.splitlines() if line.startswith("qdisc ")]
    if all(q[1] == "noqueue" for q in qdiscs):
        return None
    roots = [q for q in qdiscs if "root" in q]
    if len(roots) != 1 or roots[0][1:3] != ["prio", "1:"] or "bands" not in roots[0] \
            or roots[0][roots[0].index("bands") + 1] != "4":
        raise ValueError(f"unrecognised root qdisc on {DEV}: {' '.join(roots[0]) if roots else qdisc_text!r}")
    children = [q for q in qdiscs if "root" not in q]
    if len(children) != 1 or children[0][2] != LEAF_HANDLE or children[0][3:5] != ["parent", SHAPED_CLASS]:
        raise ValueError(f"unrecognised child qdiscs on {DEV}: {[' '.join(c) for c in children]}")
    leaf = children[0]
    kind, opts = leaf[1], leaf[5:]
    if len(opts) % 2:
        raise ValueError(f"unrecognised leaf qdisc options: {' '.join(leaf)}")
    pairs = dict(zip(opts[::2], opts[1::2]))
    allowed = {"netem": {"limit", "delay", "rate", "seed"}, "pfifo": {"limit"}}.get(kind)
    if allowed is None or set(pairs) - allowed:
        raise ValueError(f"unrecognised leaf qdisc: {' '.join(leaf)}")
    limit = int(str(pairs.get("limit", NETEM_LIMIT)).rstrip("p"))  # pfifo prints "200000p"
    delay_ms = _parse_delay_ms(pairs["delay"]) if "delay" in pairs else 0.0
    rate = pairs.get("rate")
    if kind == "netem" and delay_ms == 0 and rate is None:
        raise ValueError(f"netem leaf without delay or rate is not a layout the testbench builds: {' '.join(leaf)}")

    ports: set[int] = set()
    current: list[str] | None = None
    entry_matches: list[tuple[int, int, int]] = []

    def close_entry() -> None:
        if current is None:
            return
        if "flowid" not in current or current[current.index("flowid") + 1] != SHAPED_CLASS:
            raise ValueError(f"unrecognised filter: {' '.join(current)}")
        if (0x60000, 0xFF0000, 8) not in entry_matches or len(entry_matches) != 2:
            raise ValueError(f"unrecognised filter matches: {entry_matches}")
        for value, mask, off in entry_matches:
            if off != 20:
                continue
            if mask == 0x0000FFFF:
                ports.add(value & 0xFFFF)
            elif mask == 0xFFFF0000:
                ports.add(value >> 16)
            else:
                raise ValueError(f"unrecognised port match mask: {mask:08x}")

    for line in filter_text.splitlines():
        words = line.split()
        if not words:
            continue
        if words[0] == "filter":
            close_entry()
            # Only "fh 800::NNN" lines are actual match entries; the others are
            # the u32 hash-table headers.
            current = words if "fh" in words and "::" in words[words.index("fh") + 1] else None
            entry_matches = []
        elif words[0] == "match" and current is not None:
            vm, at, off = words[1], words[2], words[3]
            value, _, mask = vm.partition("/")
            if at != "at":
                raise ValueError(f"unrecognised filter line: {line}")
            entry_matches.append((int(value, 16), int(mask, 16), int(off)))
    close_entry()
    return Shaping(tuple(sorted(ports)), delay_ms, rate, limit)


def _tc_show(*what: str) -> str:
    return subprocess.run([TC, *what, "show", "dev", DEV], check=True, capture_output=True, text=True).stdout


def read_lo_state() -> Shaping | None:
    return parse_lo_state(_tc_show("qdisc"), _tc_show("filter"))


def _sudo_tc(args: list[str], check: bool = True) -> None:
    r = subprocess.run(["sudo", "-n", TC, *args], capture_output=True, text=True, check=False)
    if check and r.returncode != 0:
        raise RuntimeError(f"tc {' '.join(args)} failed: {r.stderr.strip()}")


def apply_lo_state(state: Shaping | None) -> None:
    """Replace whatever is on lo by `state` (None = the kernel default)."""
    _sudo_tc(tc_teardown_command(), check=False)  # fails harmlessly when lo is bare
    if state is not None:
        for cmd in tc_setup_commands(state):
            _sudo_tc(cmd)
    got = read_lo_state()
    if got != state:
        raise RuntimeError(f"lo state after apply is {got}, expected {state}")


def describe_state(state: Shaping | None) -> str:
    if state is None:
        return f"{DEV}: no qdisc (unshaped)"
    what = f"delay {state.delay_ms:g} ms each way" if state.delay_ms else "no delay (count-only)"
    if state.rate:
        what += f", rate {state.rate}"
    return f"{DEV}: tcp ports {','.join(map(str, state.ports)) or '-'}: {what}"


def leaf_bytes() -> int | None:
    """Byte counter of the shaped band's leaf qdisc (both directions, the shaped port only)."""
    r = subprocess.run([TC, "-s", "-j", "qdisc", "show", "dev", DEV], capture_output=True, text=True, check=False)
    try:
        for q in json.loads(r.stdout):
            if q.get("handle") == LEAF_HANDLE and q.get("parent") == SHAPED_CLASS:
                return int(q["bytes"])
    except (ValueError, KeyError, TypeError):
        pass
    return None


@contextlib.contextmanager
def shaped(want: Shaping, keep: bool = False) -> Iterator[Shaping | None]:
    """Put `want` on lo for the duration of the block; yields the previous state.

    The previous state is read first (a foreign qdisc layout is refused) and
    put back on exit, also on error / Ctrl-C / SIGTERM (with
    `install_exit_signals`), unless `keep`.
    """
    try:
        previous = read_lo_state()
    except ValueError as exc:
        raise RuntimeError(f"refusing to modify {DEV}: {exc}") from exc
    log(f"[netem] previous state: {describe_state(previous)}")
    touched = previous != want
    try:
        if touched:
            apply_lo_state(want)
        log(f"[netem] now: {describe_state(want)}")
        if leaf_bytes() is None:
            raise RuntimeError("shaped band byte counter not readable")
        yield previous
    finally:
        with shielded():
            if touched and not keep:
                try:
                    apply_lo_state(previous)
                    log(f"[netem] restored: {describe_state(previous)}")
                except Exception as exc:  # noqa: BLE001 - report, never mask the original error
                    warn(f"could not restore {DEV}: {exc}; previous state was {describe_state(previous)}")
            else:
                log(f"[netem] left as: {describe_state(want)}")


# ---------------------------------------------------------------------------
# Socket buffer limits
# ---------------------------------------------------------------------------


def _read_sysctl(name: str) -> list[int] | None:
    try:
        with open("/proc/sys/" + name.replace(".", "/")) as f:
            return [int(x) for x in f.read().split()]
    except (OSError, ValueError):
        return None


def socket_buffer_limits() -> dict[str, int | None]:
    def last(name: str) -> int | None:
        v = _read_sysctl(name)
        return v[-1] if v else None

    return {
        "net.core.rmem_max": last("net.core.rmem_max"),
        "net.core.wmem_max": last("net.core.wmem_max"),
        "net.ipv4.tcp_rmem[max]": last("net.ipv4.tcp_rmem"),
        "net.ipv4.tcp_wmem[max]": last("net.ipv4.tcp_wmem"),
    }


def window_warnings(values: dict[str, int | None], rtt_ms: float, threshold: int = SOCKET_BUFFER_MIN) -> list[str]:
    """Warnings for socket buffer limits that would window-cap a high-BDP link."""
    if rtt_ms <= 0:
        return []
    out = []
    for name, value in values.items():
        if value is not None and value < threshold:
            cap = value / (rtt_ms / 1000) / 2**20
            out.append(f"{name}={value} is below {threshold}: a socket limited by it is window-capped "
                       f"at ~{cap:.1f} MiB/s per connection at {rtt_ms:g} ms RTT")
    return out


def sysctl_fix_command(values: dict[str, int | None], threshold: int = SOCKET_BUFFER_MIN) -> str:
    """The sysctl invocation that raises every limit in `values` below `threshold`."""
    args = []
    for name, value in values.items():
        if value is None or value >= threshold:
            continue
        if name.endswith("[max]"):
            key = name[: -len("[max]")]
            current = _read_sysctl(key) or [4096, 131072, value]
            args.append(f"{key}='{current[0]} {current[1]} {threshold}'")
        else:
            args.append(f"{name}={threshold}")
    return "sudo sysctl -w " + " ".join(args) if args else ""


def socket_buffer_error(values: dict[str, int | None], rtt_ms: float, threshold: int = SOCKET_BUFFER_MIN,
                        restart_hint: str = "restart MinIO (it sizes its sockets at startup): "
                                            "systemctl --user restart minio.service") -> str:
    """"" when the limits are fine for `rtt_ms`, else the hard-error message (benchmark)."""
    problems = window_warnings(values, rtt_ms, threshold)
    if not problems:
        return ""
    return ("socket buffer limits would cap throughput at this RTT, so the comparison would measure the "
            "kernel limit rather than the tools:\n  " + "\n  ".join(problems)
            + f"\nraise them with:\n  {sysctl_fix_command(values, threshold)}"
            + f"\nthen {restart_hint}")


# ---------------------------------------------------------------------------
# Bandwidth statistics
# ---------------------------------------------------------------------------


def bw_stats(
    samples: list[tuple[float, int]], bucket_ms: int = BUCKET_MS
) -> tuple[dict[str, float], list[tuple[float, float]]]:
    """Bucket a (t_s, cumulative bytes) counter into MiB/s windows; stats over the active span.

    A bucket closes at the first sample at least `bucket_ms` after it opened,
    so buckets are slightly longer than `bucket_ms`; the returned series holds
    (bucket start t_s, MiB/s) pairs.

    The active span runs from the first to the last bucket above 1 MiB/s, so
    the idle start (process startup, repo open) and tail do not dilute it.
    """
    if len(samples) < 3:
        return {}, []
    timed: list[tuple[float, float]] = []
    t_start, b_start = samples[0]
    nxt = t_start + bucket_ms / 1000
    for t, b in samples[1:]:
        if t >= nxt:
            timed.append((t_start, (b - b_start) / (t - t_start) / 2**20))
            t_start, b_start = t, b
            nxt = t + bucket_ms / 1000
    if not timed:
        return {}, []
    series = [v for _, v in timed]
    active = [i for i, v in enumerate(series) if v > 1.0]
    core = series[active[0]:active[-1] + 1] if active else series
    mean = statistics.fmean(core)
    srt = sorted(core)

    def pct(p: float) -> float:
        return srt[min(len(srt) - 1, int(p * len(srt)))]

    return {
        "mean_mibs": mean,
        "p10_mibs": pct(0.10),
        "p50_mibs": pct(0.50),
        "p90_mibs": pct(0.90),
        "max_mibs": srt[-1],
        "cv": (statistics.pstdev(core) / mean) if mean else 0.0,
        "idle_frac": sum(1 for v in core if v < 0.1 * srt[-1]) / len(core),
    }, timed
