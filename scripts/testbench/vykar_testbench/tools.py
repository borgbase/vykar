"""One adapter per backup tool: how to initialise, back up, restore, inspect.

Every adapter works on a `RepoContext`: a `backends.Target` (a local path,
or an S3 endpoint/bucket/prefix with credentials) plus a per-run state
directory that holds the tool's cache and config, so nothing leaks into
`~/.cache` and the cache can be wiped before a cold restore.

The S3 syntax per tool (checked against the installed tools' --help):
- vykar: `s3+http://host:port/bucket/prefix` in its YAML config.
- restic: `RESTIC_REPOSITORY=s3:http://host:port/bucket/prefix`, keys in
  `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`, `-o s3.region=...`,
  `-o s3.bucket-lookup=path`, `--cache-dir`.
- rustic: `RUSTIC_REPOSITORY=opendal:s3` with the opendal options in
  `RUSTIC_REPO_OPT_<KEY>` (endpoint, bucket, root, region; path-style is
  opendal's default), keys in `AWS_*` (rustic maps `RUSTIC_REPO_OPT_ACCESS_KEY_ID`
  to `access-key-id`, which opendal does not know), `--cache-dir`.
- kopia: `repository create s3 --endpoint host:port --disable-tls --bucket
  --prefix prefix/ --region`, keys in `AWS_*`, `--cache-directory`.
- borg 1.4: local repositories only.

Concurrency is left at every tool's own default.
"""

from __future__ import annotations

import os
import re
import shlex
from dataclasses import dataclass, field

from . import config as cfg
from . import host
from .backends import Target

TOOL_NAMES = ("vykar", "restic", "rustic", "borg", "kopia")
SECRET_ENV = ("PASSWORD", "PASSPHRASE", "SECRET", "TOKEN", "ACCESS_KEY")
_SNAPSHOT_RE = re.compile(r"Snapshot created: (\S+)")


@dataclass
class Command:
    argv: list[str]
    env: dict[str, str] = field(default_factory=dict)
    cwd: str | None = None

    def display(self, base_env: dict[str, str] | None = None) -> str:
        """The command line with its environment, secrets redacted."""
        merged = {**(base_env or {}), **self.env}
        env = " ".join(f"{k}={redact(k, v)}" for k, v in sorted(merged.items()))
        cwd = f"(cd {shlex.quote(self.cwd)}) " if self.cwd else ""
        return f"{cwd}{env + ' ' if env else ''}{shlex.join(self.argv)}"


def redact(key: str, value: str) -> str:
    return "***" if any(s in key.upper() for s in SECRET_ENV) else value


@dataclass
class RepoContext:
    """One repository as one tool sees it, plus what earlier steps left behind."""

    target: Target
    state_dir: str
    passphrase: str
    cache_dir: str | None = None  # overrides <state_dir>/cache
    last_source: str = ""
    last_name: str = ""
    snapshots: dict[str, str] = field(default_factory=dict)  # backup name -> snapshot id (vykar)

    @property
    def cache(self) -> str:
        return self.cache_dir or os.path.join(self.state_dir, "cache")


class Tool:
    """Base adapter. Subclasses build commands; they never run anything themselves."""

    name = ""
    backends: frozenset[str] = frozenset({"local"})
    version_args: tuple[str, ...] = ("--version",)

    def __init__(self, binary: str | None = None) -> None:
        self.binary = binary or self.name

    def supports(self, backend: str) -> bool:
        return backend in self.backends

    def check_target(self, ctx: RepoContext) -> None:
        if not self.supports(ctx.target.backend):
            raise ValueError(f"{self.name} does not support the {ctx.target.backend} backend")

    def env(self, ctx: RepoContext) -> dict[str, str]:
        return {}

    def prepare(self, ctx: RepoContext) -> None:
        """Create the state directory (and any config file) before `init`."""
        self.check_target(ctx)
        os.makedirs(ctx.state_dir, exist_ok=True)
        os.makedirs(ctx.cache, exist_ok=True)

    def init(self, ctx: RepoContext) -> list[Command]:
        raise NotImplementedError

    def backup(self, ctx: RepoContext, source: str, name: str) -> Command:
        raise NotImplementedError

    def restore(self, ctx: RepoContext, dest: str) -> Command:
        raise NotImplementedError

    def stats(self, ctx: RepoContext) -> list[Command]:
        return []

    def delete(self, ctx: RepoContext) -> Command | None:
        """The tool's own repository delete, used where the backend cannot just remove files."""
        return None

    def cache_dirs(self, ctx: RepoContext) -> list[str]:
        return [ctx.cache]

    def after_backup(self, ctx: RepoContext, source: str, name: str, output: str) -> None:
        ctx.last_source = source
        ctx.last_name = name

    def measure_env(self, stem: str) -> dict[str, str]:
        """Extra environment for a measured run whose files start with `stem`."""
        return {}

    def measure_extras(self, stem: str) -> dict:
        """Extra fields for a measured run's record (read after it ended)."""
        return {}

    def version(self) -> str:
        out = host.capture([self.binary, *self.version_args])
        return out.splitlines()[0] if out else "unknown"


class VykarTool(Tool):
    """vykar; `binary`, limits and env make each A/B variant just another instance."""

    name = "vykar"
    backends = frozenset({"local", "s3", "rest", "sftp"})

    def __init__(
        self,
        binary: str | None = None,
        *,
        defaults: cfg.Defaults | None = None,
        repo_label: str = "bench",
        snapshot_label: str = "bench",
        threads: int | None = None,
        connections: int | None = None,
        env: dict[str, str] | None = None,
        minimal_config: bool = True,
        source: str | None = None,
        http_trace: bool = False,
    ) -> None:
        super().__init__(binary)
        self.defaults = defaults or cfg.load_defaults()
        self.repo_label = repo_label
        self.snapshot_label = snapshot_label
        self.threads = threads
        self.connections = connections
        self.extra_env = dict(env or {})
        self.minimal_config = minimal_config
        self.source = source
        self.http_trace = http_trace

    def config_path(self, ctx: RepoContext) -> str:
        return os.path.join(ctx.state_dir, "vykar.yaml")

    def env(self, ctx: RepoContext) -> dict[str, str]:
        return {"VYKAR_PASSPHRASE": ctx.passphrase, **self.extra_env}

    def prepare(self, ctx: RepoContext) -> None:
        super().prepare(ctx)
        cfg.write_vykar_config(self.config_path(ctx), backend=ctx.target.backend, repo_url=ctx.target.url,
                               repo_label=self.repo_label, defaults=self.defaults, source=self.source,
                               cache_dir=ctx.cache, threads=self.threads, connections=self.connections,
                               minimal=self.minimal_config)

    def command(self, ctx: RepoContext, *args: str) -> Command:
        return Command([self.binary, "--config", self.config_path(ctx), *args])

    def init(self, ctx: RepoContext) -> list[Command]:
        return [self.command(ctx, "init", "-R", self.repo_label)]

    def backup(self, ctx: RepoContext, source: str, name: str) -> Command:
        return self.command(ctx, "backup", "-R", self.repo_label, "-l", self.snapshot_label, source)

    def restore(self, ctx: RepoContext, dest: str) -> Command:
        return self.command(ctx, "restore", "-R", self.repo_label, "latest", dest)

    def stats(self, ctx: RepoContext) -> list[Command]:
        return [self.command(ctx, "info", "-R", self.repo_label),
                self.command(ctx, "list", "-R", self.repo_label)]

    def delete(self, ctx: RepoContext) -> Command | None:
        return self.command(ctx, "delete", "-R", self.repo_label, "--yes-delete-this-repo")

    def after_backup(self, ctx: RepoContext, source: str, name: str, output: str) -> None:
        super().after_backup(ctx, source, name, output)
        snap = extract_snapshot_id(output)
        if snap:
            ctx.snapshots[name] = snap

    def measure_env(self, stem: str) -> dict[str, str]:
        return {"VYKAR_HTTP_TRACE": stem + ".http.tsv"} if self.http_trace else {}

    def measure_extras(self, stem: str) -> dict:
        if not self.http_trace:
            return {}
        trace = stem + ".http.tsv"
        summary = trace_summary(trace)
        if not summary and os.path.exists(trace) and os.path.getsize(trace) == 0:
            os.unlink(trace)
        return {"http": summary}


class ResticTool(Tool):
    name = "restic"
    backends = frozenset({"local", "s3"})
    version_args = ("version",)

    def env(self, ctx: RepoContext) -> dict[str, str]:
        t = ctx.target
        env = {"RESTIC_PASSWORD": ctx.passphrase}
        if t.s3 is not None:
            env.update({"RESTIC_REPOSITORY": f"s3:{t.s3.http_endpoint}/{t.s3.bucket}/{t.s3.prefix}",
                        "AWS_ACCESS_KEY_ID": t.s3.access_key, "AWS_SECRET_ACCESS_KEY": t.s3.secret_key})
        else:
            env["RESTIC_REPOSITORY"] = t.path or t.url
        return env

    def _base(self, ctx: RepoContext) -> list[str]:
        argv = [self.binary, "--cache-dir", ctx.cache]
        if ctx.target.s3 is not None:
            argv += ["-o", f"s3.region={ctx.target.s3.region}", "-o", "s3.bucket-lookup=path"]
        return argv

    def init(self, ctx: RepoContext) -> list[Command]:
        return [Command([*self._base(ctx), "init"])]

    def backup(self, ctx: RepoContext, source: str, name: str) -> Command:
        return Command([*self._base(ctx), "backup", source])

    def restore(self, ctx: RepoContext, dest: str) -> Command:
        return Command([*self._base(ctx), "restore", "latest", "--target", dest])

    def stats(self, ctx: RepoContext) -> list[Command]:
        return [Command([*self._base(ctx), "snapshots"]), Command([*self._base(ctx), "stats", "--mode", "raw-data"])]


class RusticTool(Tool):
    name = "rustic"
    backends = frozenset({"local", "s3"})

    def env(self, ctx: RepoContext) -> dict[str, str]:
        t = ctx.target
        env = {"RUSTIC_PASSWORD": ctx.passphrase}
        if t.s3 is not None:
            env.update({
                "RUSTIC_REPOSITORY": "opendal:s3",
                "RUSTIC_REPO_OPT_ENDPOINT": t.s3.http_endpoint,
                "RUSTIC_REPO_OPT_BUCKET": t.s3.bucket,
                "RUSTIC_REPO_OPT_ROOT": "/" + t.s3.prefix,
                "RUSTIC_REPO_OPT_REGION": t.s3.region,
                # Not RUSTIC_REPO_OPT_ACCESS_KEY_ID: rustic turns the env name into
                # the option `access-key-id`, which opendal ignores (it then asks the
                # EC2 metadata service and times out). opendal reads AWS_* itself.
                "AWS_ACCESS_KEY_ID": t.s3.access_key,
                "AWS_SECRET_ACCESS_KEY": t.s3.secret_key,
            })
        else:
            env["RUSTIC_REPOSITORY"] = t.path or t.url
        return env

    def _cmd(self, ctx: RepoContext, *args: str) -> Command:
        # Run in the state dir: rustic also reads ./rustic.toml from its cwd.
        return Command([self.binary, "--cache-dir", ctx.cache, *args], cwd=ctx.state_dir)

    def init(self, ctx: RepoContext) -> list[Command]:
        return [self._cmd(ctx, "init")]

    def backup(self, ctx: RepoContext, source: str, name: str) -> Command:
        return self._cmd(ctx, "backup", source)

    def restore(self, ctx: RepoContext, dest: str) -> Command:
        return self._cmd(ctx, "restore", "latest", dest)

    def stats(self, ctx: RepoContext) -> list[Command]:
        return [self._cmd(ctx, "snapshots"), self._cmd(ctx, "repoinfo")]


class BorgTool(Tool):
    """borg 1.4: local repositories only. BORG_BASE_DIR pins its cache/config/security dirs."""

    name = "borg"
    backends = frozenset({"local"})

    def env(self, ctx: RepoContext) -> dict[str, str]:
        return {"BORG_REPO": ctx.target.path or ctx.target.url, "BORG_PASSPHRASE": ctx.passphrase,
                "BORG_BASE_DIR": ctx.state_dir}

    def init(self, ctx: RepoContext) -> list[Command]:
        return [Command([self.binary, "init", "--encryption=repokey-blake2"])]

    def backup(self, ctx: RepoContext, source: str, name: str) -> Command:
        return Command([self.binary, "create", "--compression", "zstd,3", f"::{name}", source])

    def restore(self, ctx: RepoContext, dest: str) -> Command:
        if not ctx.last_name:
            raise RuntimeError("borg restore needs an archive created earlier in this run")
        return Command([self.binary, "extract", f"::{ctx.last_name}"], cwd=dest)

    def stats(self, ctx: RepoContext) -> list[Command]:
        return [Command([self.binary, "info"]), Command([self.binary, "list"])]

    def cache_dirs(self, ctx: RepoContext) -> list[str]:
        return [os.path.join(ctx.state_dir, ".cache", "borg")]


class KopiaTool(Tool):
    name = "kopia"
    backends = frozenset({"local", "s3"})

    def config_file(self, ctx: RepoContext) -> str:
        return os.path.join(ctx.state_dir, "kopia.repository.config")

    def env(self, ctx: RepoContext) -> dict[str, str]:
        env = {"KOPIA_PASSWORD": ctx.passphrase, "KOPIA_LOG_DIR": os.path.join(ctx.state_dir, "logs"),
               "KOPIA_CHECK_FOR_UPDATES": "false"}
        if ctx.target.s3 is not None:
            env.update({"AWS_ACCESS_KEY_ID": ctx.target.s3.access_key,
                        "AWS_SECRET_ACCESS_KEY": ctx.target.s3.secret_key})
        return env

    def _cmd(self, ctx: RepoContext, *args: str) -> Command:
        return Command([self.binary, "--config-file", self.config_file(ctx), *args])

    def init(self, ctx: RepoContext) -> list[Command]:
        t = ctx.target
        if t.s3 is not None:
            create = ["repository", "create", "s3", f"--bucket={t.s3.bucket}", f"--endpoint={t.s3.endpoint}",
                      f"--prefix={t.s3.prefix}/", f"--region={t.s3.region}"]
            if not t.s3.secure:
                create.append("--disable-tls")
        else:
            create = ["repository", "create", "filesystem", f"--path={t.path or t.url}"]
        return [self._cmd(ctx, *create, f"--cache-directory={ctx.cache}"),
                self._cmd(ctx, "policy", "set", "--global", "--compression=zstd")]

    def backup(self, ctx: RepoContext, source: str, name: str) -> Command:
        return self._cmd(ctx, "snapshot", "create", source)

    def restore(self, ctx: RepoContext, dest: str) -> Command:
        if not ctx.last_source:
            raise RuntimeError("kopia restore needs a source backed up earlier in this run")
        return self._cmd(ctx, "snapshot", "restore", ctx.last_source, dest, "--snapshot-time", "latest")

    def stats(self, ctx: RepoContext) -> list[Command]:
        return [self._cmd(ctx, "repository", "status"), self._cmd(ctx, "snapshot", "list"),
                self._cmd(ctx, "content", "stats")]


TOOL_CLASSES: dict[str, type[Tool]] = {
    "vykar": VykarTool, "restic": ResticTool, "rustic": RusticTool, "borg": BorgTool, "kopia": KopiaTool,
}


def make_tool(name: str, defaults: cfg.Defaults | None = None) -> Tool:
    """A tool adapter with that tool's defaults (vykar: the minimal benchmark config)."""
    if name == "vykar":
        return VykarTool(defaults=defaults)
    try:
        return TOOL_CLASSES[name]()
    except KeyError:
        raise ValueError(f"unknown tool: {name}") from None


def extract_snapshot_id(output: str) -> str | None:
    """Snapshot ID from `vykar backup` output."""
    m = _SNAPSHOT_RE.search(output)
    return m.group(1) if m else None


def trace_summary(path: str) -> dict[str, dict[str, float]]:
    """Aggregate a $VYKAR_HTTP_TRACE file by op class; {} when missing or empty.

    Binaries carrying the measurement-only http trace patch (not in the tree)
    write one line per request: start_epoch_us, dur_us, thread, attempt, ok,
    op (tab-separated).
    """
    try:
        if os.path.getsize(path) == 0:
            return {}
    except OSError:
        return {}
    agg: dict[str, list[float]] = {}
    with open(path) as f:
        for line in f:
            p = line.rstrip("\n").split("\t")
            if len(p) < 6:
                continue
            try:
                dur = int(p[1]) / 1e6
            except ValueError:
                continue
            w = p[5].split()
            if not w:
                continue
            verb, key = w[0], (w[1] if len(w) > 1 else "")
            cls = verb
            if "part" in w:
                cls = "PUT-part"
            elif verb == "PUT" and key.startswith("packs/"):
                cls = "PUT-pack-single"
            elif verb in ("PUT", "GET", "HEAD", "DELETE", "LIST"):
                cls = f"{verb}-{key.split('/')[0]}"
            a = agg.setdefault(cls, [0, 0.0, 0.0])
            a[0] += 1
            a[1] += dur
            a[2] = max(a[2], dur)
    return {k: {"n": int(v[0]), "sum_s": round(v[1], 3), "max_s": round(v[2], 3)} for k, v in agg.items()}
