"""Shared defaults and the vykar config writer.

Environment variables override every default (see `load_defaults`). Local
repositories always live under /mnt/repos (or `$REPO_ROOT` inside it) and
generated corpora under `$CORPUS_ROOT` (default ~/corpora, never under
/mnt/repos; see `store`), so the data and the repository stay on separate SSDs.
"""

import os
from dataclasses import dataclass
from pathlib import Path

import yaml

LOCAL_REPO_ROOT = Path("/mnt/repos")


@dataclass(frozen=True)
class Defaults:
    """Environment-based defaults."""

    # Paths
    repo_root: str
    corpus_root: str
    runtime_root: str
    passphrase: str

    # REST backend
    rest_url: str
    rest_token: str
    # Where vykar-server keeps its data. Informational: the testbench never
    # deletes it, and refuses work directories that overlap it.
    rest_data_dir: str

    # S3 / MinIO
    s3_endpoint: str
    s3_region: str
    s3_access_key: str
    s3_secret_key: str
    # Where MinIO keeps its data; same rule as rest_data_dir.
    minio_data_dir: str

    # SFTP
    sftp_host: str
    sftp_port: str
    sftp_user: str
    sftp_base_dir: str
    sftp_key: str
    sftp_known_hosts: str
    sftp_max_connections: str

    def service_data_dirs(self) -> list[str]:
        """Directories holding backend service data, which no run may touch."""
        return [d for d in (self.rest_data_dir, self.minio_data_dir) if d]


def load_defaults() -> Defaults:
    """Load defaults from environment variables with hardcoded fallbacks."""
    return Defaults(
        repo_root=str(resolve_local_repo_root()),
        corpus_root=os.environ.get("CORPUS_ROOT", os.path.expanduser("~/corpora")),
        runtime_root=os.environ.get("RUNTIME_ROOT", os.path.expanduser("~/runtime")),
        passphrase=os.environ.get("PASSPHRASE", "123"),
        rest_url=os.environ.get("REST_URL", "http://127.0.0.1:8585"),
        rest_token=os.environ.get(
            "REST_TOKEN",
            os.environ.get(
                "VYKAR_REST_TOKEN",
                os.environ.get(
                    "VYKAR_TOKEN",
                    os.environ.get("VGER_TOKEN", "vger-e2e-local-token"),
                ),
            ),
        ),
        rest_data_dir=os.environ.get("REST_DATA_DIR", "/mnt/repos/bench-vger/vger-server-data"),
        s3_endpoint=os.environ.get("S3_ENDPOINT", "http://127.0.0.1:9000"),
        s3_region=os.environ.get("AWS_REGION", os.environ.get("AWS_DEFAULT_REGION", "us-east-1")),
        s3_access_key=os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
        s3_secret_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        minio_data_dir=os.environ.get("MINIO_DATA_DIR", "/mnt/repos/bench-vger/minio-data"),
        sftp_host=os.environ.get("SFTP_HOST", "127.0.0.1"),
        sftp_port=os.environ.get("SFTP_PORT", "22"),
        sftp_user=os.environ.get("SFTP_USER", os.environ.get("USER", "root")),
        sftp_base_dir=os.environ.get("SFTP_BASE_DIR", "/mnt/repos"),
        sftp_key=os.environ.get("SFTP_KEY", os.path.expanduser("~/.ssh/id_ed25519")),
        sftp_known_hosts=os.environ.get("SFTP_KNOWN_HOSTS", ""),
        sftp_max_connections=os.environ.get("SFTP_MAX_CONNECTIONS", ""),
    )


def _normalize_local_repo_root(raw_value: str | None) -> Path:
    if not raw_value:
        return LOCAL_REPO_ROOT
    candidate = Path(raw_value).expanduser()
    if not candidate.is_absolute():
        return LOCAL_REPO_ROOT / candidate
    if candidate == LOCAL_REPO_ROOT:
        return LOCAL_REPO_ROOT
    if LOCAL_REPO_ROOT in candidate.parents:
        return candidate
    return LOCAL_REPO_ROOT / candidate.name


def resolve_local_repo_root() -> Path:
    """Return the root under which local benchmark/test repos must live."""
    return _normalize_local_repo_root(os.environ.get("REPO_ROOT"))


def write_vykar_config(
    out_path: str,
    *,
    backend: str,
    repo_url: str,
    repo_label: str,
    defaults: Defaults | None = None,
    source: str | None = None,
    cache_dir: str | None = None,
    threads: int | None = None,
    connections: int | None = None,
    minimal: bool = False,
) -> None:
    """Write a vykar YAML config for one repository.

    The default (testbench) config pins zstd level 3, `keep_last: 1`
    retention, no git-ignore handling and no xattrs, with `source` as the
    configured source. `minimal` writes only the repository, zstd at vykar's
    default level, and the cache/limits overrides, so vykar runs with its own
    defaults like the other tools in the comparative benchmark.
    """
    if defaults is None:
        defaults = load_defaults()

    repo_entry: dict = {"label": repo_label, "url": repo_url}
    if repo_url.startswith("http://") or repo_url.startswith("s3+http://"):
        repo_entry["allow_insecure_http"] = True
    if backend == "rest":
        repo_entry["access_token"] = defaults.rest_token
    if backend == "s3":
        repo_entry["region"] = defaults.s3_region
        repo_entry["access_key_id"] = defaults.s3_access_key
        repo_entry["secret_access_key"] = defaults.s3_secret_key
    if backend == "sftp":
        if defaults.sftp_key:
            repo_entry["sftp_key"] = defaults.sftp_key
        if defaults.sftp_known_hosts:
            repo_entry["sftp_known_hosts"] = defaults.sftp_known_hosts

    config: dict = {"repositories": [repo_entry]}
    if minimal:
        config["compression"] = {"algorithm": "zstd"}
    else:
        config.update({
            "encryption": {"mode": "auto", "passphrase": defaults.passphrase},
            "compression": {"algorithm": "zstd", "zstd_level": 3},
            "retention": {"keep_last": 1},
            "git_ignore": False,
            "xattrs": {"enabled": False},
        })
    if source is not None:
        config["sources"] = [{"path": source, "label": "corpus"}]
    if cache_dir is not None:
        config["cache_dir"] = cache_dir

    limits: dict = {}
    if backend == "sftp" and defaults.sftp_max_connections:
        limits["connections"] = int(defaults.sftp_max_connections)
    if threads is not None:
        limits["threads"] = threads
    if connections is not None:
        limits["connections"] = connections
    if limits:
        config["limits"] = limits

    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    with open(out_path, "w") as f:
        yaml.safe_dump(config, f, default_flow_style=False, sort_keys=False)
    os.chmod(out_path, 0o600)
