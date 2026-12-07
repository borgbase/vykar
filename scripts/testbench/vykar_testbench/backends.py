"""Storage backends: every run gets its own repository location and cleans only that.

- `local`: `<root>/<tag>.repo` under a per-run root directory the backend
  creates (and removes at the end).
- `s3`: `<bucket>/<namespace>/<run-id>/<tag>` on the MinIO endpoint; the
  bucket is created if missing and removed at the end only if this run
  created it and it is empty; cleanup deletes exactly the run's prefix.
- `rest`: vykar-server serves ONE repository, so the server must be empty
  (or its small repository stashed and put back, see `RestBackend`).
- `sftp`: `<SFTP_BASE_DIR>/<namespace>-sftp/<run-id>/<tag>`.

A `Target` describes one repository location in the terms the tool adapters
need (a local path, or an S3 endpoint/bucket/prefix with credentials).
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass

from . import config as cfg
from . import host

BACKENDS = ("local", "s3", "rest", "sftp")
DEFAULT_PORTS = {"s3+http": 80, "s3+https": 443, "s3": 443, "http": 80, "https": 443, "sftp": 22}
REST_STASH_MAX_BYTES = 16 * 2**20
_BUCKET_RE = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")


@dataclass(frozen=True)
class S3Location:
    endpoint: str  # host:port
    secure: bool
    bucket: str
    prefix: str  # no leading or trailing slash
    region: str
    access_key: str
    secret_key: str

    @property
    def http_endpoint(self) -> str:
        return f"{'https' if self.secure else 'http'}://{self.endpoint}"

    @property
    def vykar_url(self) -> str:
        return f"{'s3' if self.secure else 's3+http'}://{self.endpoint}/{self.bucket}/{self.prefix}"


@dataclass(frozen=True)
class Target:
    """One repository location. `url` is what vykar's config takes."""

    backend: str
    url: str
    path: str | None = None  # local repositories
    s3: S3Location | None = None


def backend_endpoint(backend: str, url: str) -> tuple[str, int] | None:
    """(host, port) a backend's repository URL talks to; None for `local`."""
    if backend == "local":
        return None
    parsed = urllib.parse.urlparse(url)
    if not parsed.hostname:
        raise ValueError(f"no host in {backend} URL: {url}")
    try:
        port = parsed.port
    except ValueError:
        raise ValueError(f"invalid port in {backend} URL: {url}") from None
    if port is None:
        port = DEFAULT_PORTS.get(parsed.scheme)
    if port is None:
        raise ValueError(f"cannot derive a port from {backend} URL: {url}")
    return parsed.hostname, port


def _minio_client(netloc: str, secure: bool, defaults: cfg.Defaults):
    try:
        from minio import Minio
    except ImportError as exc:
        raise RuntimeError("minio package is not installed; required for S3 bucket setup") from exc
    return Minio(netloc, access_key=defaults.s3_access_key, secret_key=defaults.s3_secret_key,
                 secure=secure, region=defaults.s3_region)


def ensure_s3_bucket(repo_url: str, defaults: cfg.Defaults | None = None) -> bool:
    """Create the bucket of an s3:// / s3+http:// URL if missing; True if created."""
    defaults = defaults or cfg.load_defaults()
    parsed = urllib.parse.urlparse(repo_url.replace("s3+http://", "http://", 1).replace("s3://", "https://", 1))
    bucket = parsed.path.lstrip("/").split("/", 1)[0]
    if not parsed.netloc or not bucket:
        raise ValueError(f"unable to parse S3 bucket from URL: {repo_url}")
    client = _minio_client(parsed.netloc, parsed.scheme == "https", defaults)
    if client.bucket_exists(bucket):
        return False
    client.make_bucket(bucket)
    return True


class Backend:
    name = ""

    def target(self, tag: str) -> Target:
        raise NotImplementedError

    def endpoint(self) -> tuple[str, int] | None:
        """(host, port) the backend talks to, the port to shape; None for local."""
        return None

    def preflight(self, out_dir: str) -> None:
        """Check the service is up (and set up the run's namespace) before any run."""

    def prepare(self, tag: str) -> None:
        """Called before a tool initialises run `tag`'s repository."""

    def repo_bytes(self, tag: str) -> int:
        return 0

    def cleanup(self, tag: str, delete_repo: Callable[[], object] | None = None) -> None:
        """Remove run `tag`'s repository. `delete_repo` runs the tool's own delete, if any."""
        raise NotImplementedError

    def finish(self) -> None:
        """Called once at the end (after every cleanup)."""

    def describe(self) -> str:
        return self.name


class LocalBackend(Backend):
    """Repositories at `<root>/<tag>.repo`. `root` is per run and created by `preflight`."""

    name = "local"

    def __init__(self, root: str, defaults: cfg.Defaults | None = None) -> None:
        self.root = os.path.abspath(root)
        self.defaults = defaults or cfg.load_defaults()
        self.created: list[str] = []

    def path(self, tag: str) -> str:
        return host.checked_child(self.root, f"{tag}.repo")

    def target(self, tag: str) -> Target:
        path = self.path(tag)
        return Target("local", path, path=path)

    def preflight(self, out_dir: str) -> None:
        host.check_disjoint(self.root, self.defaults.service_data_dirs(), "local repository root")
        missing: list[str] = []
        d = self.root
        while not os.path.exists(d):
            missing.append(d)
            d = os.path.dirname(d)
        if not missing:
            raise RuntimeError(f"local repository root {self.root} already exists; it must be new to this run")
        # `vykar init` (and the other tools) need write access to create the
        # repository; /mnt/repos is root-owned on test hosts. Fail once here
        # instead of failing init identically in every run.
        if not os.access(d, os.W_OK):
            raise RuntimeError(
                f"local repository root {self.root} does not exist and {d} is not writable; "
                f"create it once: sudo install -d -o $USER -g $USER {missing[-1]}"
            )
        for path in reversed(missing):
            os.mkdir(path)
            self.created.append(path)

    def prepare(self, tag: str) -> None:
        os.makedirs(self.path(tag))  # fails if it exists: the directory must be ours

    def repo_bytes(self, tag: str) -> int:
        return host.du_bytes(self.path(tag))

    def cleanup(self, tag: str, delete_repo: Callable[[], object] | None = None) -> None:
        shutil.rmtree(self.path(tag), ignore_errors=True)

    def finish(self) -> None:
        if self.created:
            shutil.rmtree(self.root, ignore_errors=True)
            for d in reversed(self.created[:-1]):
                with contextlib.suppress(OSError):
                    os.rmdir(d)  # only succeeds when empty

    def describe(self) -> str:
        return f"local ({self.root})"


class S3Backend(Backend):
    """Repositories at `<endpoint>/<bucket>/<namespace>/<run-id>/<tag>`."""

    name = "s3"

    def __init__(self, defaults: cfg.Defaults, run_id: str, bucket: str, namespace: str) -> None:
        self.defaults = defaults
        ref = urllib.parse.urlparse(defaults.s3_endpoint)
        if ref.scheme not in ("http", "https") or not ref.netloc:
            raise ValueError(f"S3_ENDPOINT must be http(s)://host:port, got {defaults.s3_endpoint!r}")
        self.secure = ref.scheme == "https"
        self.netloc = ref.netloc
        if not _BUCKET_RE.fullmatch(bucket):
            raise ValueError(f"invalid S3 bucket name: {bucket!r}")
        for part in (namespace, run_id):
            if not part or "/" in part:
                raise ValueError(f"refusing unsafe S3 prefix component: {part!r}")
        self.bucket = bucket
        self.base = f"{namespace}/{run_id}"
        self.created_bucket = False
        self._client = None

    def prefix(self, tag: str) -> str:
        if not tag or "/" in tag:
            raise ValueError(f"refusing unsafe S3 prefix component: {tag!r}")
        return f"{self.base}/{tag}"

    def location(self, tag: str) -> S3Location:
        d = self.defaults
        return S3Location(self.netloc, self.secure, self.bucket, self.prefix(tag), d.s3_region,
                          d.s3_access_key, d.s3_secret_key)

    def target(self, tag: str) -> Target:
        loc = self.location(tag)
        return Target("s3", loc.vykar_url, s3=loc)

    def endpoint(self) -> tuple[str, int] | None:
        return backend_endpoint("s3", f"{'https' if self.secure else 'http'}://{self.netloc}")

    def client(self):
        if self._client is None:
            self._client = _minio_client(self.netloc, self.secure, self.defaults)
        return self._client

    def preflight(self, out_dir: str) -> None:
        scheme = "https" if self.secure else "http"
        try:
            urllib.request.urlopen(f"{scheme}://{self.netloc}/minio/health/live", timeout=10).close()
        except OSError as exc:
            raise RuntimeError(f"S3 endpoint {self.netloc} is not healthy: {exc}") from exc
        if not self.client().bucket_exists(self.bucket):
            self.client().make_bucket(self.bucket)
            self.created_bucket = True
            host.log(f"[s3] created bucket {self.bucket} (removed again at the end if empty)")

    def _objects(self, prefix: str):
        return self.client().list_objects(self.bucket, prefix=prefix + "/", recursive=True)

    def repo_bytes(self, tag: str) -> int:
        return sum(o.size or 0 for o in self._objects(self.prefix(tag)))

    def _delete_prefix(self, prefix: str) -> None:
        from minio.deleteobjects import DeleteObject

        names = [o.object_name for o in self._objects(prefix)]
        for e in self.client().remove_objects(self.bucket, [DeleteObject(n) for n in names]):
            host.warn(f"[s3] could not delete {e.name}: {e.message}")
        left = sum(1 for _ in self._objects(prefix))
        if left:
            host.warn(f"[s3] {left} objects left under {self.bucket}/{prefix}/")

    def cleanup(self, tag: str, delete_repo: Callable[[], object] | None = None) -> None:
        self._delete_prefix(self.prefix(tag))

    def finish(self) -> None:
        if self._client is None:
            return
        # Anything a crashed cleanup left under this run's namespace is ours too.
        self._delete_prefix(self.base)
        if self.created_bucket:
            if any(True for _ in self.client().list_objects(self.bucket, recursive=True)):
                host.warn(f"[s3] bucket {self.bucket} is not empty; leaving it")
            else:
                self.client().remove_bucket(self.bucket)
                host.log(f"[s3] removed bucket {self.bucket}")

    def describe(self) -> str:
        return f"s3 ({self.netloc}/{self.bucket}/{self.base})"


class RestBackend(Backend):
    """vykar-server serves ONE repository at its root, so every run reuses it.

    The server must be empty at the start: a repository already there is
    either refused (default) or, with `stash_existing`, downloaded into the
    out dir before the first run and uploaded again at the end. Cleanup is
    `vykar delete` plus an HTTP DELETE of anything the run left behind,
    which is safe because the server held nothing else.
    """

    name = "rest"

    def __init__(self, defaults: cfg.Defaults, stash_existing: bool = False) -> None:
        self.defaults = defaults
        self.base = defaults.rest_url.rstrip("/")
        self.token = defaults.rest_token
        self.stash_existing = stash_existing
        self.stash_dir: str | None = None
        self.stashed: list[str] = []
        self.original: set[str] = set()

    def target(self, tag: str) -> Target:
        return Target("rest", self.defaults.rest_url)

    def endpoint(self) -> tuple[str, int] | None:
        return backend_endpoint("rest", self.defaults.rest_url)

    def _request(self, method: str, key: str, data: bytes | None = None, query: str = "") -> tuple[int, bytes]:
        url = f"{self.base}/{urllib.parse.quote(key, safe='/')}" + (f"?{query}" if query else "")
        req = urllib.request.Request(url, data=data, method=method,
                                     headers={"Authorization": f"Bearer {self.token}"})
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def list_sized(self) -> list[dict]:
        status, body = self._request("GET", "", query="list&sized")
        if status != 200:
            raise RuntimeError(f"REST list failed: HTTP {status} {body[:200]!r}")
        return json.loads(body)

    def preflight(self, out_dir: str) -> None:
        try:
            urllib.request.urlopen(f"{self.base}/health", timeout=10).close()
        except OSError as exc:
            raise RuntimeError(f"REST server {self.base} is not healthy: {exc}") from exc
        keys = self.list_sized()
        if not keys:
            return
        if not self.stash_existing:
            raise RuntimeError(
                f"the REST server at {self.base} already holds {len(keys)} objects (a repository?). vykar-server "
                "serves a single repository and every run needs it; empty the server yourself, or (net-ab) re-run "
                "with --rest-stash-existing to save it under the out dir and put it back afterwards")
        total = sum(k["size"] for k in keys)
        if any(k["key"].startswith("packs/") for k in keys) or total > REST_STASH_MAX_BYTES:
            raise RuntimeError(f"refusing to stash the existing REST repository ({len(keys)} objects, {total} bytes, "
                               "packs present or too large); empty the server yourself")
        self.stash_dir = os.path.join(out_dir, "rest-stash")
        for k in keys:
            status, body = self._request("GET", k["key"])
            if status != 200:
                raise RuntimeError(f"REST stash: GET {k['key']} -> HTTP {status}")
            path = os.path.join(self.stash_dir, k["key"])
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as f:
                f.write(body)
        with open(os.path.join(out_dir, "rest-stash.json"), "w") as f:
            json.dump(keys, f, indent=1)
        # Delete only after every object is safely on disk.
        self.original = {k["key"] for k in keys}
        for k in keys:
            status, _ = self._request("DELETE", k["key"])
            if status not in (200, 204, 404):
                raise RuntimeError(f"REST stash: DELETE {k['key']} -> HTTP {status}")
            self.stashed.append(k["key"])
        host.log(f"[rest] stashed the existing repository ({len(keys)} objects, {total} bytes) in {self.stash_dir}")

    def repo_bytes(self, tag: str) -> int:
        return sum(k["size"] for k in self.list_sized())

    def cleanup(self, tag: str, delete_repo: Callable[[], object] | None = None) -> None:
        if delete_repo is not None:
            delete_repo()
        for k in self.list_sized():
            self._request("DELETE", k["key"])
        left = self.list_sized()
        if left:
            raise RuntimeError(f"REST server still holds {len(left)} objects after cleanup of {tag}")

    def finish(self) -> None:
        if not self.stashed or not self.stash_dir:
            return
        # Objects of the original repository that were never deleted (an
        # interrupted stash) may still be there; anything else is foreign.
        foreign = [k["key"] for k in self.list_sized() if k["key"] not in self.original]
        if foreign:
            host.warn(f"[rest] server holds {len(foreign)} unexpected objects; NOT restoring the stashed repository "
                      f"(kept in {self.stash_dir})")
            return
        if "config" in self.stashed:
            # Recreate the server-side layout `vykar init` produced (keys/,
            # snapshots/, locks/, packs/00..ff; sessions/ appears on first
            # use): `vykar delete` removed the empty directories and a plain
            # PUT only creates the parents of the keys it writes.
            for key, query in (("", "init"), ("sessions", "mkdir")):
                status, body = self._request("POST", key, data=b"", query=query)
                if status not in (200, 201, 204):
                    host.warn(f"[rest] POST {key}?{query} -> HTTP {status} {body[:200]!r}")
        for key in self.stashed:
            with open(os.path.join(self.stash_dir, key), "rb") as f:
                status, body = self._request("PUT", key, data=f.read())
            if status not in (200, 201, 204):
                host.warn(f"[rest] restoring {key} failed: HTTP {status} {body[:200]!r} "
                          f"(stash kept in {self.stash_dir})")
                return
        host.log(f"[rest] restored the stashed repository ({len(self.stashed)} objects)")

    def describe(self) -> str:
        return f"rest ({self.base})"


class SftpBackend(Backend):
    """Repositories at `sftp://user@host:port<base>/<namespace>-sftp/<run-id>/<tag>`.

    When the SFTP host is loopback and the base dir exists locally (the usual
    testbench setup: same filesystem, no chroot), the run directory is created
    and removed locally: a `vykar delete` over a 40 ms SFTP link takes
    minutes, one round trip per object and directory. Otherwise cleanup is
    the tool's own delete. The per-run and namespace parents are rmdir'ed at
    the end when empty and ours.
    """

    name = "sftp"

    def __init__(self, defaults: cfg.Defaults, run_id: str, namespace: str) -> None:
        self.defaults = defaults
        self.base = defaults.sftp_base_dir.rstrip("/")
        if not self.base.startswith("/"):
            raise ValueError(f"SFTP_BASE_DIR must be absolute, got {defaults.sftp_base_dir!r}")
        self.parent = host.checked_child(self.base, f"{namespace}-sftp")
        self.run_dir = host.checked_child(self.parent, run_id)
        self.local = host.is_ipv4_loopback(defaults.sftp_host) and os.path.isdir(self.base)
        self.created: list[str] = []

    def path(self, tag: str) -> str:
        return host.checked_child(self.run_dir, tag)

    def target(self, tag: str) -> Target:
        d = self.defaults
        return Target("sftp", f"sftp://{d.sftp_user}@{d.sftp_host}:{d.sftp_port}{self.path(tag)}")

    def endpoint(self) -> tuple[str, int] | None:
        return backend_endpoint("sftp", self.target("probe").url)

    def preflight(self, out_dir: str) -> None:
        if self.local:
            host.check_disjoint(self.run_dir, self.defaults.service_data_dirs(), "sftp run directory")

    def prepare(self, tag: str) -> None:
        if not self.local:
            return
        for d in (self.parent, self.run_dir):
            if not os.path.isdir(d):
                os.mkdir(d)
                self.created.append(d)
        os.mkdir(self.path(tag))  # fails if it exists: the directory must be ours

    def repo_bytes(self, tag: str) -> int:
        return host.du_bytes(self.path(tag)) if self.local else 0

    def cleanup(self, tag: str, delete_repo: Callable[[], object] | None = None) -> None:
        if self.local:
            shutil.rmtree(self.path(tag), ignore_errors=True)
        elif delete_repo is not None:
            delete_repo()

    def finish(self) -> None:
        for d in reversed(self.created):
            with contextlib.suppress(OSError):
                os.rmdir(d)  # only succeeds when empty

    def describe(self) -> str:
        return f"sftp ({self.target('<tag>').url.rsplit('/', 1)[0]})"


def make_backend(
    name: str,
    *,
    defaults: cfg.Defaults,
    run_id: str,
    namespace: str,
    local_root: str,
    s3_bucket: str,
    rest_stash_existing: bool = False,
) -> Backend:
    """The backend `name` scoped to this run (`run_id`) under `namespace`."""
    if name == "local":
        return LocalBackend(local_root, defaults)
    if name == "s3":
        return S3Backend(defaults, run_id, s3_bucket, namespace)
    if name == "rest":
        return RestBackend(defaults, rest_stash_existing)
    if name == "sftp":
        return SftpBackend(defaults, run_id, namespace)
    raise ValueError(f"unknown backend: {name}")
