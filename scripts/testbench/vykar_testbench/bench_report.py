"""Benchmark report: summary tables and the comparison chart from results.json.

Reads `<root>/results.json` (written by `benchmark`; one record per run) and
aggregates per tool and workload (mean and standard deviation over rounds):
wall time, throughput (dataset size / wall), CPU, peak RSS (maxrss_kb),
context switches, block I/O, repository size and, for shaped S3 runs, the
bytes on the wire. Ops are named `<tool>_<phase>`: `backup` (the `full`
workload), `incremental`, `unchanged` and `restore`.

`--backfill-root DIR` fills tools this run has no data for (by default every
tool but the one it measured) from the newest earlier results.json at or
below DIR that ran under the same conditions (`run_conditions`); backfilled
tools get a `*` on the chart and a note naming their source run.
"""

from __future__ import annotations

import argparse
import datetime
import json
import math
import os
import pathlib
import re
import statistics
import sys
from typing import List

from . import sweep as sw

TOOLS: List[str] = ["vykar", "restic", "rustic", "borg", "kopia"]
PHASE_OF = {"full": "backup", "incremental": "incremental", "unchanged": "unchanged", "restore": "restore"}
PHASE_ORDER = ["backup", "incremental", "unchanged", "restore"]

# (header, record key, digits; None = integer/str formatting)
TABLE_COLUMNS = [
    ("op", "op", "s"), ("runs", "run_count", "i"), ("failed_runs", "failed_runs", "i"),
    ("duration_s", "duration_s", 2), ("duration_s_std", "duration_s_std", 2),
    ("throughput_mib_s", "throughput_mib_s", 1), ("throughput_mib_s_std", "throughput_mib_s_std", 1),
    ("cpu%", "cpu_pct_raw", "s"), ("cpu_pct_std", "cpu_pct_std", 1),
    ("user_s", "user_s", 2), ("user_s_std", "user_s_std", 2), ("sys_s", "sys_s", 2), ("sys_s_std", "sys_s_std", 2),
    ("maxrss_kb", "maxrss_kb", 0), ("maxrss_kb_std", "maxrss_kb_std", 0),
    ("fs_in", "fs_in", 0), ("fs_in_std", "fs_in_std", 0), ("fs_out", "fs_out", 0), ("fs_out_std", "fs_out_std", 0),
    ("vol_ctx_sw", "voluntary_ctx_switches", 0), ("vol_ctx_sw_std", "voluntary_ctx_switches_std", 0),
    ("invol_ctx_sw", "involuntary_ctx_switches", 0), ("invol_ctx_sw_std", "involuntary_ctx_switches_std", 0),
    ("repo_size_bytes", "repo_size_bytes", 0), ("repo_size_bytes_std", "repo_size_bytes_std", 0),
    ("net_bytes", "net_bytes", 0), ("net_bytes_std", "net_bytes_std", 0),
    ("repo_size", "repo_size", "s"), ("exit", "exit_status", "i"),
]
METRICS = ["duration_s", "throughput_mib_s", "cpu_pct_value", "user_s", "sys_s", "cpu_s", "maxrss_kb",
           "voluntary_ctx_switches", "involuntary_ctx_switches", "fs_in", "fs_out", "repo_size_bytes", "net_bytes"]


def mean_std(values: List[float | None]) -> tuple[float | None, float | None]:
    clean = [v for v in values if v is not None]
    if not clean:
        return None, None
    mean = float(statistics.fmean(clean))
    if len(clean) == 1:
        return mean, 0.0
    return mean, float(statistics.stdev(clean))


def fmt_size(n: float | None) -> str:
    """du -h style size (1024-based, one decimal below 10)."""
    if n is None:
        return "NA"
    for unit in ("", "K", "M", "G", "T"):
        if n < 1024 or unit == "T":
            return f"{n:.0f}{unit}" if unit == "" or n >= 10 else f"{n:.1f}{unit}"
        n /= 1024
    return "NA"


def fmt_cpu_pct(v: float | None) -> str:
    return "NA" if v is None else f"{v:.1f}%"


def op_phase(workload: str) -> str:
    return PHASE_OF.get(workload, workload)


def load_meta(root: pathlib.Path) -> dict:
    try:
        meta, _runs = sw.load_results(str(root / "results.json"))
    except (OSError, ValueError):
        return {}
    return meta


def _run_metrics(run: dict, dataset_mib: float | None) -> dict:
    wall = run.get("wall_s")
    cpu = run.get("cpu_s")
    return {
        "duration_s": wall,
        "throughput_mib_s": dataset_mib / wall if dataset_mib is not None and wall else None,
        "cpu_pct_value": 100.0 * cpu / wall if wall and cpu is not None else None,
        "user_s": run.get("user_s"),
        "sys_s": run.get("sys_s"),
        "cpu_s": cpu,
        "maxrss_kb": run.get("maxrss_kb"),
        "voluntary_ctx_switches": run.get("voluntary_ctx_switches"),
        "involuntary_ctx_switches": run.get("involuntary_ctx_switches"),
        "fs_in": run.get("fs_in"),
        "fs_out": run.get("fs_out"),
        "repo_size_bytes": run.get("repo_bytes"),
        "net_bytes": run.get("net_bytes"),
    }


def records_from_results(meta: dict, runs: List[dict]) -> List[dict]:
    """One aggregate record per (tool, workload), in the run's tool and workload order."""
    dataset_bytes = meta.get("dataset_bytes")
    dataset_mib = dataset_bytes / 2**20 if dataset_bytes else None
    subjects = [s["name"] for s in meta.get("subjects", [])] or sorted({r["subject"] for r in runs})
    workloads = [w["name"] for w in meta.get("workloads", [])] or sorted({r["workload"] for r in runs})
    records: List[dict] = []
    for subject in subjects:
        for workload in workloads:
            rows = [r for r in runs if r["subject"] == subject and r["workload"] == workload]
            measured = [_run_metrics(r, dataset_mib) for r in rows if r.get("rc") == 0]
            rec: dict = {"op": f"{subject}_{op_phase(workload)}", "tool": subject, "phase": op_phase(workload),
                         "workload": workload}
            for metric in METRICS:
                rec[metric], rec[f"{metric}_std"] = mean_std(
                    [None if m[metric] is None else float(m[metric]) for m in measured])
            rec["cpu_pct_raw"] = fmt_cpu_pct(rec["cpu_pct_value"])
            rec["cpu_pct_std"] = rec.pop("cpu_pct_value_std")
            rec["repo_size"] = fmt_size(rec["repo_size_bytes"])
            failed = [r.get("rc") for r in rows if r.get("rc") != 0]
            rec["run_count"] = len(rows)
            rec["failed_runs"] = len(failed)
            nonzero = [rc for rc in failed if rc]
            rec["exit_status"] = None if not rows else (max(nonzero) if nonzero else (1 if failed else 0))
            records.append(rec)
    return records


def build_records(root: pathlib.Path) -> tuple[List[dict], int | None, int | None]:
    meta, runs = sw.load_results(str(root / "results.json"))
    return records_from_results(meta, runs), meta.get("dataset_bytes"), meta.get("dataset_files")


def _record_has_data(record: dict | None) -> bool:
    if not record:
        return False
    return int(record.get("run_count", 0) or 0) - int(record.get("failed_runs", 0) or 0) > 0


# ---------------------------------------------------------------------------
# Backfill: tools missing from this run, taken from earlier runs under the same conditions
# ---------------------------------------------------------------------------

BACKFILL_MODES = ("nonselected", "missing")
_SKIP_DIRS = {"runs", "reports", "restore", "logs"}


def run_conditions(meta: dict) -> dict:
    """What has to match before results from two runs can sit side by side."""
    corpus = meta.get("corpus") or {}
    return {
        "kind": meta.get("kind"),
        "backend": meta.get("backend"),
        "corpus": corpus.get("spec_hash"),
        "generator_version": corpus.get("generator_version"),
        "rtt_ms": meta.get("rtt_ms"),
        "rate": meta.get("rate"),
        "cold_restore": meta.get("cold_restore"),
        "drop_caches": meta.get("drop_caches"),
        "storage_settle": meta.get("storage_settle"),
    }


def condition_mismatches(current: dict, other: dict) -> list[str]:
    """Conditions that differ between two runs' meta ("key other != current"); empty when they match."""
    a, b = run_conditions(current), run_conditions(other)
    if a["corpus"] is None:
        return ["current run has no corpus spec hash"]
    return [f"{k} {b[k]!r} != {a[k]!r}" for k in a if a[k] != b[k]]


def _run_started(root: pathlib.Path, meta: dict) -> str:
    return meta.get("started_utc") or infer_run_timestamp_utc(root) or ""


def find_result_roots(paths: list[str], exclude: pathlib.Path | None = None) -> list[tuple[pathlib.Path, dict, list]]:
    """Every readable results.json at or below `paths`, as (root, meta, runs), newest run first."""
    found: dict = {}
    skip = exclude.resolve() if exclude is not None else None
    for p in paths:
        base = pathlib.Path(p).expanduser()
        if not base.is_dir():
            raise ValueError(f"backfill root dir not found: {base}")
        for dirpath, dirnames, filenames in os.walk(base):
            dirnames[:] = sorted(d for d in dirnames if d not in _SKIP_DIRS)
            if "results.json" not in filenames:
                continue
            root = pathlib.Path(dirpath).resolve()
            if root == skip or root in found:
                continue
            try:
                meta, runs = sw.load_results(str(root / "results.json"))
            except (OSError, ValueError):
                continue
            found[root] = (root, meta, runs)
    return sorted(found.values(), key=lambda t: _run_started(t[0], t[1]), reverse=True)


def _sort_records(records: list[dict]) -> list[dict]:
    def key(r: dict) -> tuple:
        tool = r.get("tool", "")
        phase = r.get("phase", "")
        return (TOOLS.index(tool) if tool in TOOLS else len(TOOLS), tool,
                PHASE_ORDER.index(phase) if phase in PHASE_ORDER else len(PHASE_ORDER))
    return sorted(records, key=key)


def apply_backfill(
    records: list[dict],
    meta: dict,
    root: pathlib.Path,
    backfill_roots: list[str],
    mode: str = "nonselected",
    selected_tool: str | None = None,
) -> tuple[list[dict], list[dict], list[str]]:
    """Fill (tool, workload) records without data from the newest earlier run under the same conditions.

    `nonselected` fills every tool but `selected_tool` (the one this run measured); `missing` fills
    any tool. Only the workloads this run selected are filled, and only from runs that started before
    it. Returns (records, sources used as {root, started_utc, ops}, skipped runs with the reason).
    """
    if mode not in BACKFILL_MODES:
        raise ValueError(f"unsupported backfill mode: {mode}")
    if not backfill_roots:
        return records, [], []
    if mode == "nonselected" and not selected_tool:
        raise ValueError("--selected-tool is required for the nonselected backfill mode")
    started = _run_started(root, meta)
    workloads = {w["name"] for w in meta.get("workloads", [])} or {r["workload"] for r in records}
    by_op = {r["op"]: r for r in records}
    used: list[dict] = []
    skipped: list[str] = []
    for other_root, other_meta, other_runs in find_result_roots(backfill_roots, exclude=root):
        other_started = _run_started(other_root, other_meta)
        if started and other_started >= started:
            continue
        mismatches = condition_mismatches(meta, other_meta)
        if mismatches:
            skipped.append(f"{other_root}: {', '.join(mismatches)}")
            continue
        taken: list[str] = []
        for rec in records_from_results(other_meta, other_runs):
            if not _record_has_data(rec) or rec["workload"] not in workloads:
                continue
            if mode == "nonselected" and rec["tool"] == selected_tool:
                continue
            if _record_has_data(by_op.get(rec["op"])):
                continue
            by_op[rec["op"]] = {**rec, "backfill": {"root": str(other_root), "started_utc": other_started}}
            taken.append(rec["op"])
        if taken:
            used.append({"root": str(other_root), "started_utc": other_started, "ops": taken})
    return _sort_records(list(by_op.values())), used, skipped


def backfilled_tools(records: list[dict]) -> set:
    return {r["tool"] for r in records if r.get("backfill")}


def backfill_note(records: list[dict]) -> str:
    """One line naming the source of every backfilled tool ('' when none is), for the chart and summaries."""
    sources: dict = {}
    for r in records:
        src = r.get("backfill")
        if src:
            tools = sources.setdefault((src["root"], src["started_utc"]), [])
            if r["tool"] not in tools:
                tools.append(r["tool"])
    parts = [f"{', '.join(tools)} from {root} ({started})" for (root, started), tools in sources.items()]
    return "* earlier run, same conditions: " + "; ".join(parts) if parts else ""


def backend_label(meta: dict) -> str:
    if meta.get("backend") != "s3":
        return ""
    label = "  ·  S3 (MinIO)"
    if meta.get("rtt_ms"):
        label += f", {meta['rtt_ms']:g} ms RTT"
    if meta.get("rate"):
        label += f", {meta['rate']}"
    return label


def infer_run_timestamp_utc(root: pathlib.Path, meta: dict | None = None) -> str | None:
    m = re.match(r"^(\d{8}T\d{6}Z)$", root.name)
    if m:
        try:
            dt = datetime.datetime.strptime(m.group(1), "%Y%m%dT%H%M%SZ").replace(tzinfo=datetime.timezone.utc)
            return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        except ValueError:
            pass
    return (meta or {}).get("started_utc")


def _cell(record: dict, key: str, fmt) -> str:
    v = record.get(key)
    if fmt == "s":
        return "NA" if v is None else str(v)
    if fmt == "i":
        return "NA" if v is None else str(int(v))
    return "NA" if v is None else f"{v:.{fmt}f}"


def _rows(records: List[dict]) -> List[List[str]]:
    return [[_cell(r, key, fmt) for _h, key, fmt in TABLE_COLUMNS] for r in records]


def records_tsv(records: List[dict]) -> str:
    lines = ["\t".join(h for h, _k, _f in TABLE_COLUMNS)] + ["\t".join(row) for row in _rows(records)]
    return "\n".join(lines) + "\n"


def records_markdown(records: List[dict]) -> str:
    lines = ["| " + " | ".join(h for h, _k, _f in TABLE_COLUMNS) + " |",
             "|---|" + "---:|" * (len(TABLE_COLUMNS) - 1)]
    lines += ["| " + " | ".join(row) + " |" for row in _rows(records)]
    return "\n".join(lines) + "\n"


def write_summary_outputs(
    out_dir: pathlib.Path,
    records: List[dict],
    dataset_bytes: int | None,
    dataset_files: int | None,
    summary_meta: dict | None = None,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "summary.tsv").write_text(records_tsv(records))
    note = backfill_note(records)
    (out_dir / "summary.md").write_text(records_markdown(records) + (f"\n{note}\n" if note else ""))
    payload = {"dataset_bytes": dataset_bytes, "dataset_files": dataset_files, "records": records}
    if summary_meta:
        payload.update(summary_meta)
    (out_dir / "summary.json").write_text(json.dumps(payload, indent=2))


def print_summary(root: pathlib.Path, records: List[dict], dataset_bytes: int | None, dataset_files: int | None) -> None:
    print(f"root: {root}")
    if dataset_bytes is not None:
        print(f"dataset_bytes: {dataset_bytes}")
    if dataset_files is not None:
        print(f"dataset_files: {dataset_files}")
    print(records_tsv(records), end="")
    note = backfill_note(records)
    if note:
        print(note)


def chart_tools(records: List[dict]) -> List[str]:
    """Tools with data, in the canonical order (others after); all of TOOLS when none has data."""
    present = [r["tool"] for r in records if _record_has_data(r)]
    ordered = [t for t in TOOLS if t in present] + sorted({t for t in present if t not in TOOLS})
    return ordered or list(TOOLS)


def _chart_values(records: List[dict], metric: str, tools: List[str] | None = None) -> dict:
    by_tool_phase: dict = {(r["tool"], r["phase"]): r for r in records if _record_has_data(r)}
    backup: List[float] = []
    restore: List[float] = []
    for tool in tools or TOOLS:
        b = by_tool_phase.get((tool, "backup"))
        r = by_tool_phase.get((tool, "restore"))
        bv = b.get(metric) if b else None
        rv = r.get(metric) if r else None
        backup.append(float(bv) if bv is not None else math.nan)
        restore.append(float(rv) if rv is not None else math.nan)
    return {"backup": backup, "restore": restore}


BROKEN_AXIS_RATIO = 3.0


def broken_axis_split(values: List[float], ratio: float = BROKEN_AXIS_RATIO) -> tuple[float, float, float] | None:
    """Axis ranges (lower_cap, upper_min, upper_max) for a broken bar panel, or None for a plain one.

    Sorted descending, the largest step down between neighbouring values separates outliers
    from the rest; the axis breaks when that step is at least `ratio` and the outliers are
    fewer than the values below them. The lower axis ends just above the largest inlier and
    the upper one spans the outliers.
    """
    finite = sorted((v for v in values if v is not None and math.isfinite(v) and v > 0), reverse=True)
    if len(finite) < 3:
        return None
    step, cut = max((finite[i] / finite[i + 1], i) for i in range(len(finite) - 1))
    if step < ratio or 2 * (cut + 1) >= len(finite):
        return None
    lower_cap = finite[cut + 1] * 1.18
    upper_min = max(lower_cap * 1.2, finite[cut] * 0.9)
    upper_max = max(upper_min * 1.1, finite[0] * 1.06)
    return lower_cap, upper_min, upper_max


def generate_chart_with_deps(
    root: pathlib.Path,
    out_file: pathlib.Path,
    records: List[dict],
    meta: dict | None = None,
) -> int:
    try:
        import matplotlib.gridspec as gridspec
        import matplotlib.pyplot as plt
        import numpy as np
        from matplotlib.patches import Patch
        from matplotlib.ticker import FuncFormatter
    except ModuleNotFoundError as e:
        print(f"chart dependencies missing: {e}", file=sys.stderr)
        return 2

    meta = meta if meta is not None else load_meta(root)
    tools = chart_tools(records)
    tools_display = [t.capitalize() for t in tools]
    marked = backfilled_tools(records)
    tick_labels = [f"{t.capitalize()}*" if t in marked else t.capitalize() for t in tools]
    duration = _chart_values(records, "duration_s", tools)
    cpu_seconds = _chart_values(records, "cpu_s", tools)
    user_seconds = _chart_values(records, "user_s", tools)
    sys_seconds = _chart_values(records, "sys_s", tools)
    memory = _chart_values(records, "maxrss_kb", tools)
    repo_size_gb = _chart_values(records, "repo_size_bytes", tools)
    memory["backup"] = [v / 1024.0 if not math.isnan(v) else v for v in memory["backup"]]
    memory["restore"] = [v / 1024.0 if not math.isnan(v) else v for v in memory["restore"]]
    repo_size_gb["backup"] = [v / 1_000_000_000.0 if not math.isnan(v) else v for v in repo_size_gb["backup"]]
    repo_size_gb["restore"] = [v / 1_000_000_000.0 if not math.isnan(v) else v for v in repo_size_gb["restore"]]

    # Match the original benchmark chart style.
    VYKAR = "#fb8c00"
    VYKAR_LIGHT = "#ffb74d"
    OTHER = "#546e7a"
    OTHER_LIGHT = "#78909c"
    BG = "#1a2327"

    plt.rcParams.update(
        {
            "font.family": "monospace",
            "figure.facecolor": BG,
            "axes.facecolor": BG,
            "text.color": "#eceff1",
            "axes.labelcolor": "#b0bec5",
            "xtick.color": "#90a4ae",
            "ytick.color": "#90a4ae",
        }
    )

    x = np.arange(len(tools))
    w = 0.32

    backup_colors = [VYKAR if t == "Vykar" else OTHER for t in tools_display]
    restore_colors = [VYKAR_LIGHT if t == "Vykar" else OTHER_LIGHT for t in tools_display]
    backup_top_colors = ["#f57c00" if t == "Vykar" else "#455a64" for t in tools_display]
    restore_top_colors = ["#ffa726" if t == "Vykar" else "#607d8b" for t in tools_display]

    def style_axis(
        ax,
        title: str,
        higher_is_better: bool,
        qualifier_override: str | None = None,
        show_arrow: bool = True,
    ) -> None:
        ax.set_xticks(x)
        ax.set_xticklabels(tick_labels, fontsize=10)
        for label in ax.get_xticklabels():
            if "Vykar" in label.get_text():
                label.set_color(VYKAR)
                label.set_fontweight("bold")
        arrow = "↑" if higher_is_better else "↓"
        qualifier = qualifier_override if qualifier_override is not None else (
            "higher is better" if higher_is_better else "lower is better"
        )
        if show_arrow:
            subtitle = f"{arrow} {qualifier}"
        else:
            subtitle = qualifier
        ax.set_title(f"{title}  ({subtitle})", fontsize=10, color="#cfd8dc", pad=10)
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#2e3d44", linewidth=0.5)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
        ax.spines["left"].set_color("#2a2a40")
        ax.spines["bottom"].set_color("#2a2a40")

    def draw_standard_panel(
        ax,
        title: str,
        vals: dict,
        higher_is_better: bool,
        use_k_labels: bool = False,
        label_decimals: int | None = None,
        qualifier_override: str | None = None,
        show_arrow: bool = True,
    ) -> None:
        backup_vals = np.array(vals["backup"], dtype=float)
        restore_vals = np.array(vals["restore"], dtype=float)
        bars1 = ax.bar(x - w / 2, backup_vals, w, color=backup_colors, zorder=3)
        bars2 = ax.bar(x + w / 2, restore_vals, w, color=restore_colors, zorder=3)

        finite = np.concatenate([backup_vals[np.isfinite(backup_vals)], restore_vals[np.isfinite(restore_vals)]])
        ymax = float(finite.max()) if finite.size else 1.0
        ax.set_ylim(0, ymax * 1.18)

        for bars in (bars1, bars2):
            for bar in bars:
                h = float(bar.get_height())
                if not np.isfinite(h):
                    continue
                if label_decimals is not None:
                    label = f"{h:.{label_decimals}f}"
                elif use_k_labels:
                    label = f"{h / 1000.0:.1f}k"
                else:
                    label = f"{h:.0f}" if h >= 10 else f"{h:.1f}"
                ax.text(
                    bar.get_x() + bar.get_width() / 2,
                    h + ymax * 0.01,
                    label,
                    ha="center",
                    va="bottom",
                    fontsize=7.5,
                    color="#b0bec5",
                    fontweight="bold",
                )

        if use_k_labels:
            ax.yaxis.set_major_formatter(FuncFormatter(lambda y, _pos: f"{y / 1000.0:.0f}k"))

        style_axis(
            ax,
            title,
            higher_is_better,
            qualifier_override=qualifier_override,
            show_arrow=show_arrow,
        )

    def draw_cpu_seconds_stacked_panel(ax) -> None:
        user_backup = np.array(user_seconds["backup"], dtype=float)
        user_restore = np.array(user_seconds["restore"], dtype=float)
        sys_backup = np.array(sys_seconds["backup"], dtype=float)
        sys_restore = np.array(sys_seconds["restore"], dtype=float)
        total_backup = np.array(cpu_seconds["backup"], dtype=float)
        total_restore = np.array(cpu_seconds["restore"], dtype=float)

        bars_user_backup = ax.bar(x - w / 2, user_backup, w, color=backup_colors, zorder=3)
        bars_user_restore = ax.bar(x + w / 2, user_restore, w, color=restore_colors, zorder=3)
        ax.bar(x - w / 2, sys_backup, w, bottom=user_backup, color=backup_top_colors, zorder=3)
        ax.bar(x + w / 2, sys_restore, w, bottom=user_restore, color=restore_top_colors, zorder=3)

        finite = np.concatenate([total_backup[np.isfinite(total_backup)], total_restore[np.isfinite(total_restore)]])
        ymax = float(finite.max()) if finite.size else 1.0
        ax.set_ylim(0, ymax * 1.20)

        for bars, totals in ((bars_user_backup, total_backup), (bars_user_restore, total_restore)):
            for i, bar in enumerate(bars):
                h = float(totals[i])
                if not np.isfinite(h):
                    continue
                label = f"{h:.0f}" if h >= 10 else f"{h:.1f}"
                ax.text(
                    bar.get_x() + bar.get_width() / 2,
                    h + ymax * 0.012,
                    label,
                    ha="center",
                    va="bottom",
                    fontsize=7.5,
                    color="#b0bec5",
                    fontweight="bold",
                )

        ax.text(
            0.01,
            0.98,
            "bottom: user_s\ntop: sys_s",
            transform=ax.transAxes,
            ha="left",
            va="top",
            fontsize=8.0,
            color="#90a4ae",
        )
        style_axis(ax, "CPU Seconds (s)", False)

    def draw_broken_panel(ax_top, ax_bot, title: str, vals: dict, split: tuple[float, float, float]) -> None:
        backup_vals = np.array(vals["backup"], dtype=float)
        restore_vals = np.array(vals["restore"], dtype=float)

        for ax in (ax_top, ax_bot):
            ax.bar(x - w / 2, backup_vals, w, color=backup_colors, zorder=3)
            ax.bar(x + w / 2, restore_vals, w, color=restore_colors, zorder=3)

        lower_cap, upper_min, upper_max = split

        ax_bot.set_ylim(0, lower_cap)
        ax_top.set_ylim(upper_min, upper_max)

        ax_top.spines["bottom"].set_visible(False)
        ax_bot.spines["top"].set_visible(False)
        ax_top.tick_params(bottom=False, labelbottom=False)

        zigzag_n = 12
        zx = np.linspace(-0.6, len(tools_display) - 0.4, zigzag_n * 2 + 1)
        zy_amp_b = (ax_bot.get_ylim()[1] - ax_bot.get_ylim()[0]) * 0.018
        zy_bot = [ax_bot.get_ylim()[1] + (zy_amp_b if i % 2 == 0 else -zy_amp_b) for i in range(len(zx))]
        ax_bot.plot(zx, zy_bot, color="#78909c", linewidth=0.7, clip_on=False, zorder=10)

        zy_amp_t = (ax_top.get_ylim()[1] - ax_top.get_ylim()[0]) * 0.018
        zy_top = [ax_top.get_ylim()[0] + (zy_amp_t if i % 2 == 0 else -zy_amp_t) for i in range(len(zx))]
        ax_top.plot(zx, zy_top, color="#78909c", linewidth=0.7, clip_on=False, zorder=10)

        for i in range(len(tools_display)):
            for values, x_off in ((backup_vals, -w / 2), (restore_vals, w / 2)):
                v = float(values[i])
                if not np.isfinite(v):
                    continue
                if v > lower_cap:
                    label_y = max(v, upper_min) + (upper_max - upper_min) * 0.03
                    ax_top.text(
                        x[i] + x_off,
                        label_y,
                        f"{v:.0f}",
                        ha="center",
                        va="bottom",
                        fontsize=7.5,
                        color="#ff6666",
                        fontweight="bold",
                        clip_on=False,
                    )
                else:
                    ax_bot.text(
                        x[i] + x_off,
                        v + lower_cap * 0.012,
                        f"{v:.0f}" if v >= 10 else f"{v:.1f}",
                        ha="center",
                        va="bottom",
                        fontsize=7.5,
                        color="#b0bec5",
                        fontweight="bold",
                    )

        ax_bot.set_xticks(x)
        ax_bot.set_xticklabels(tick_labels, fontsize=10)
        for label in ax_bot.get_xticklabels():
            if "Vykar" in label.get_text():
                label.set_color(VYKAR)
                label.set_fontweight("bold")
        ax_top.set_xticks([])
        ax_top.set_title(f"{title}  (↓ lower is better)", fontsize=10, color="#cfd8dc", pad=10)

        for ax in (ax_top, ax_bot):
            ax.set_axisbelow(True)
            ax.grid(axis="y", color="#2e3d44", linewidth=0.5)
            ax.spines["top"].set_visible(False)
            ax.spines["right"].set_visible(False)
            ax.spines["left"].set_color("#2a2a40")
            ax.spines["bottom"].set_color("#2a2a40")
        ax_top.spines["bottom"].set_visible(False)
        ax_bot.spines["top"].set_visible(False)

    def draw_panel(spec, title: str, vals: dict) -> None:
        """A lower-is-better panel; split into a broken axis when one value dwarfs the rest."""
        split = broken_axis_split(vals["backup"] + vals["restore"])
        if split is None:
            draw_standard_panel(fig.add_subplot(spec), title, vals, False)
            return
        inner = gridspec.GridSpecFromSubplotSpec(2, 1, subplot_spec=spec, height_ratios=[1, 3], hspace=0.08)
        draw_broken_panel(fig.add_subplot(inner[0]), fig.add_subplot(inner[1]), title, vals, split)

    dataset_bytes = meta.get("dataset_bytes")
    dataset_files = meta.get("dataset_files")
    dataset_gib = (dataset_bytes / (1024.0 ** 3)) if dataset_bytes else None
    if dataset_files is None:
        files_label = None
    elif dataset_files >= 1_000_000:
        files_label = f"{dataset_files / 1_000_000.0:.1f}M"
    elif dataset_files >= 1_000:
        files_label = f"{dataset_files / 1_000.0:.0f}k"
    else:
        files_label = str(dataset_files)
    if dataset_gib is not None and files_label is not None:
        dataset_label = f"{dataset_gib:.0f} GiB / {files_label} files"
    elif dataset_gib is not None:
        dataset_label = f"{dataset_gib:.0f} GiB dataset"
    else:
        dataset_label = "dataset"

    fig = plt.figure(figsize=(12.5, 8.5))
    fig.suptitle(
        f"Backup Tool Benchmark  ·  {dataset_label}{backend_label(meta)}",
        fontsize=16,
        fontweight="bold",
        color="#e8e8f0",
        y=0.97,
    )

    outer = gridspec.GridSpec(
        2, 2, figure=fig, hspace=0.38, wspace=0.28, left=0.06, right=0.97, top=0.90, bottom=0.09
    )
    draw_panel(outer[0, 0], "Duration (s)", duration)
    draw_panel(outer[0, 1], "Peak Memory (MiB)", memory)
    draw_cpu_seconds_stacked_panel(fig.add_subplot(outer[1, 0]))
    draw_standard_panel(
        fig.add_subplot(outer[1, 1]),
        "Repo Size (GB)",
        repo_size_gb,
        False,
        label_decimals=1,
        qualifier_override="equivalent zstd compression",
        show_arrow=False,
    )

    legend_elements = [
        Patch(facecolor=VYKAR, label="Vykar backup"),
        Patch(facecolor=VYKAR_LIGHT, label="Vykar restore"),
        Patch(facecolor=OTHER, label="Others backup"),
        Patch(facecolor=OTHER_LIGHT, label="Others restore"),
    ]
    fig.legend(
        handles=legend_elements,
        loc="lower center",
        ncol=4,
        frameon=True,
        fontsize=9,
        fancybox=False,
        edgecolor="#4a5d66",
        facecolor="#2c3940",
        labelcolor="#c8c8d4",
        bbox_to_anchor=(0.5, 0.005),
    )

    run_timestamp_utc = infer_run_timestamp_utc(root, meta)
    if run_timestamp_utc:
        fig.text(
            0.995,
            0.003,
            f"run: {run_timestamp_utc}",
            ha="right",
            va="bottom",
            fontsize=6.5,
            color="#78909c",
        )

    note = backfill_note(records)
    if note:
        fig.text(0.5, -0.005, note, ha="center", va="top", fontsize=6.5, color="#78909c", wrap=True)

    out_file.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_file, dpi=200, bbox_inches="tight")
    plt.close(fig)
    print(f"chart: {out_file}")
    return 0


def _load(args: argparse.Namespace) -> tuple[pathlib.Path, tuple] | int:
    root = pathlib.Path(args.root).expanduser()
    if not root.is_dir():
        print(f"root dir not found: {root}", file=sys.stderr)
        return 2
    try:
        records, dataset_bytes, dataset_files = build_records(root)
    except (OSError, ValueError) as exc:
        print(f"cannot read {root / 'results.json'}: {exc}", file=sys.stderr)
        return 2
    args.backfill_used, args.backfill_skipped = [], []
    if getattr(args, "backfill_root", None):
        meta = load_meta(root)
        selected = args.selected_tool
        if not selected and args.backfill_mode == "nonselected":
            subjects = [s["name"] for s in meta.get("subjects", [])]
            selected = subjects[0] if len(subjects) == 1 else ""
        try:
            records, args.backfill_used, args.backfill_skipped = apply_backfill(
                records, meta, root, args.backfill_root, args.backfill_mode, selected or None)
        except ValueError as exc:
            print(f"backfill: {exc}", file=sys.stderr)
            return 2
        for src in args.backfill_used:
            print(f"backfill: {', '.join(src['ops'])} from {src['root']} ({src['started_utc']})")
        if args.backfill_skipped:
            print(f"backfill: skipped {len(args.backfill_skipped)} earlier run(s) under other conditions "
                  f"(see summary.json)")
    return root, (records, dataset_bytes, dataset_files)


def cmd_summary(args: argparse.Namespace) -> int:
    loaded = _load(args)
    if isinstance(loaded, int):
        return loaded
    root, (records, dataset_bytes, dataset_files) = loaded
    print_summary(root, records, dataset_bytes, dataset_files)
    if args.write_files:
        out_dir = pathlib.Path(args.out_dir).expanduser()
        write_summary_outputs(out_dir, records, dataset_bytes, dataset_files,
                              summary_meta={"backfill": args.backfill_used,
                                            "backfill_skipped": args.backfill_skipped})
        print(f"summary files: {out_dir}")
    return 0


def cmd_chart(args: argparse.Namespace) -> int:
    loaded = _load(args)
    if isinstance(loaded, int):
        return loaded
    root, (records, _dataset_bytes, _dataset_files) = loaded
    return generate_chart_with_deps(root, pathlib.Path(args.chart_file).expanduser(), records)


def cmd_all(args: argparse.Namespace) -> int:
    loaded = _load(args)
    if isinstance(loaded, int):
        return loaded
    root, (records, dataset_bytes, dataset_files) = loaded
    out_dir = pathlib.Path(args.out_dir).expanduser()
    out_dir.mkdir(parents=True, exist_ok=True)
    meta = load_meta(root)
    print_summary(root, records, dataset_bytes, dataset_files)
    write_summary_outputs(out_dir, records, dataset_bytes, dataset_files,
                          summary_meta={"backend": meta.get("backend"), "rtt_ms": meta.get("rtt_ms"),
                                        "rate": meta.get("rate"), "rounds": meta.get("rounds"),
                                        "backfill": args.backfill_used,
                                        "backfill_skipped": args.backfill_skipped})
    print(f"summary files: {out_dir}")
    rc = generate_chart_with_deps(root, pathlib.Path(args.chart_file).expanduser(), records, meta)
    if rc != 0:
        (out_dir / "chart_error.txt").write_text("failed to generate chart\n")
        return rc
    return 0


def add_backfill_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--backfill-root", action="append", default=[],
                   help="directory searched (recursively) for earlier results.json to fill tools this run lacks; "
                        "only runs that started earlier under the same conditions (backend, corpus spec, RTT, "
                        "rate, cache/settle settings) are used, newest first (repeatable)")
    p.add_argument("--backfill-mode", default="nonselected", choices=BACKFILL_MODES,
                   help="nonselected: fill every tool but --selected-tool; missing: fill any tool without data")
    p.add_argument("--selected-tool", default="",
                   help="the tool this run measured (default: the run's only tool, if it has one)")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="bench-report", description="Benchmark summary/chart reporter (reads <root>/results.json)")
    sub = p.add_subparsers(dest="command", required=True)

    ps = sub.add_parser("summary", help="print and optionally write summary tables")
    ps.add_argument("root", help="benchmark root directory")
    ps.add_argument("--out-dir", default="", help="output dir for summary files")
    ps.add_argument("--write-files", action="store_true", help="write summary.{md,tsv,json}")
    add_backfill_args(ps)
    ps.set_defaults(func=cmd_summary)

    pc = sub.add_parser("chart", help="generate chart PNG")
    pc.add_argument("root", help="benchmark root directory")
    pc.add_argument("--chart-file", default="", help="output chart path (default: <root>/reports/benchmark.summary.png)")
    add_backfill_args(pc)
    pc.set_defaults(func=cmd_chart)

    pa = sub.add_parser("all", help="summary + chart")
    pa.add_argument("root", help="benchmark root directory")
    pa.add_argument("--out-dir", default="", help="output dir for report files")
    pa.add_argument("--chart-file", default="", help="output chart path (default: <out-dir>/benchmark.summary.png)")
    add_backfill_args(pa)
    pa.set_defaults(func=cmd_all)

    return p


def main(argv: List[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    root = pathlib.Path(getattr(args, "root", ".")).expanduser()
    default_out_dir = root / "reports"
    if hasattr(args, "out_dir") and not args.out_dir:
        args.out_dir = str(default_out_dir)
    if hasattr(args, "chart_file") and not args.chart_file:
        if hasattr(args, "out_dir") and args.out_dir:
            args.chart_file = str(pathlib.Path(args.out_dir).expanduser() / "benchmark.summary.png")
        else:
            args.chart_file = str(default_out_dir / "benchmark.summary.png")

    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
