#!/usr/bin/env bash
# Long unattended fuzzing: every target in turn, growing a work corpus
# outside the repository so the committed seeds stay generator-only.
#
#   fuzz/campaign.sh [BASE_SECONDS] [TARGET...]
#
# Each target runs for a multiple of BASE_SECONDS (default 900), see
# budget_for. FUZZ_FLAT=1 gives every target exactly BASE_SECONDS.
#
# Environment: FUZZ_WORK (default ~/fuzz-work), FUZZ_JOBS (default 6),
# FUZZ_RSS_MB (per worker, default 4096). FUZZ_SHARD=K/N runs only the
# K-th (from 0) of N shards (see select_shard). FUZZ_PLAN=1 prints each
# selected target and its seconds, and the total, then exits without
# building. FUZZ_MERGE=1 minimises each target's work corpus after its
# run (libFuzzer -merge=1), which keeps a cached corpus bounded.
# FUZZ_TOTAL_SECS=S scales BASE_SECONDS down so the selected targets'
# budgets add up to at most S (a CI job with less time left than planned
# shortens every target instead of being stopped in the middle of one).
#
# Before a target is fuzzed, every finding already in its artifacts
# directory (from an earlier run, or restored by CI) is replayed: one that
# still fails stays there and fails this run too, so every later run
# fails until it is fixed; one that passes now moves to
# $FUZZ_WORK/fixed/<target>/.
#
# Exits 1 if any target found something (a new file in its artifacts
# directory), still fails on an earlier finding, or its run failed (a
# non-zero exit, or overran its time by GRACE seconds and was stopped);
# every target still runs. On GitHub Actions each of these is also an
# error annotation.
set -u

# Tiers from the 2026-11-28 campaign (BASE_SECONDS 1250, on the previous
# tiers), by feature growth over the second half of each target's run.
# Re-derive them from the logs when targets change.
budget_for() {
  if [ "${FUZZ_FLAT:-0}" = 1 ]; then
    echo "$per"
    return
  fi
  case "$1" in
    # Still growing (+3.5% features or more over the second half).
    fuzz_item_stream | fuzz_sweep_record | fuzz_repo_config | \
      fuzz_listing_ext | fuzz_metadata_msgpack | fuzz_file_cache_decode)
      echo $((per * 4)) ;;
    # Flat (under +1%, most of them +0%).
    fuzz_pack_scan | fuzz_unpack_object | fuzz_protocol_keys | \
      fuzz_pack_trailer | fuzz_index_object | fuzz_key_blob | fuzz_decompress)
      echo $((per / 3)) ;;
    *) echo "$per" ;;
  esac
}

# FUZZ_SHARD=K/N: keep the targets of shard K. Targets are ordered by
# budget (largest first), then by name, and dealt out in turn, so every
# shard computes the same split, each target is in exactly one shard and
# each shard gets a like share of every tier.
select_shard() {
  local spec=$1 k n i=0 t
  if ! [[ $spec =~ ^([0-9]+)/([0-9]+)$ ]] || [ "${BASH_REMATCH[1]}" -ge "${BASH_REMATCH[2]}" ]; then
    echo "FUZZ_SHARD must be K/N with 0 <= K < N, not '$spec'" >&2
    exit 2
  fi
  k=${BASH_REMATCH[1]}
  n=${BASH_REMATCH[2]}
  local ordered=()
  while read -r _ t; do
    ordered+=("$t")
  done < <(for t in "${targets[@]}"; do echo "$(budget_for "$t") $t"; done |
    LC_ALL=C sort -k1,1nr -k2,2)
  targets=()
  for t in "${ordered[@]}"; do
    if [ $((i % n)) -eq "$k" ]; then
      targets+=("$t")
    fi
    i=$((i + 1))
  done
}

cd "$(dirname "$0")/.." || exit 1

per=${1:-900}
shift $(($# > 0 ? 1 : 0))
work=${FUZZ_WORK:-$HOME/fuzz-work}
jobs=${FUZZ_JOBS:-6}
rss=${FUZZ_RSS_MB:-4096}
# How long past its budget a target may run before it is stopped.
GRACE=180

if [ $# -gt 0 ]; then
  targets=("$@")
else
  targets=()
  for f in fuzz/fuzz_targets/fuzz_*.rs; do
    targets+=("$(basename "$f" .rs)")
  done
fi
if [ -n "${FUZZ_SHARD:-}" ]; then
  select_shard "$FUZZ_SHARD"
fi

total_for() {
  local t sum=0
  for t in "${targets[@]}"; do
    sum=$((sum + $(budget_for "$t")))
  done
  echo "$sum"
}

total=$(total_for)
if [ -n "${FUZZ_TOTAL_SECS:-}" ] && [ "$total" -gt "$FUZZ_TOTAL_SECS" ]; then
  # At least 3, so the tier of a third still gets a second.
  scaled=$((per * FUZZ_TOTAL_SECS / total))
  [ "$scaled" -ge 3 ] || scaled=3
  echo "$(date -Is) only ${FUZZ_TOTAL_SECS}s left for ${total}s: BASE_SECONDS $per -> $scaled" >&2
  per=$scaled
  total=$(total_for)
fi

if [ "${FUZZ_PLAN:-0}" = 1 ]; then
  for t in "${targets[@]}"; do
    echo "$t $(budget_for "$t")"
  done
  echo "total $total"
  exit 0
fi

echo "$(date -Is) ${#targets[@]} targets, $((total / 60)) min in total"

cargo +nightly fuzz build || exit 1

# An error annotation on GitHub Actions, and the line in any case.
report() {
  if [ -n "${GITHUB_ACTIONS:-}" ]; then
    echo "::error title=fuzz $1::$2"
  fi
  echo "$(date -Is) $1: $2"
}

# Replays target $1's earlier findings, one at a time; sets known to how
# many still fail.
replay_known() {
  local t=$1 f
  known=0
  for f in "$work/artifacts/$t"/*; do
    [ -f "$f" ] || continue
    if timeout --kill-after=30 300 \
      cargo +nightly fuzz run "$t" "$f" -- \
      -rss_limit_mb="$rss" -max_len=1048576 -timeout=10 \
      >>"$work/logs/$t.replay.log" 2>&1; then
      mkdir -p "$work/fixed/$t"
      mv "$f" "$work/fixed/$t/"
      echo "$(date -Is) $t: $(basename "$f") passes now, moved to fixed/"
    else
      known=$((known + 1))
      report "$t" "earlier finding $(basename "$f") still fails"
    fi
  done
}

failed=()
for t in "${targets[@]}"; do
  secs=$(budget_for "$t")
  mkdir -p "$work/corpus/$t" "$work/artifacts/$t" "$work/logs"
  log="$work/logs/$t.log"
  : >"$work/logs/$t.replay.log"
  replay_known "$t"
  before=$(find "$work/artifacts/$t" -type f | wc -l)
  echo "$(date -Is) start $t (${secs}s)"
  # The first corpus dir receives new inputs. -ignore_* keep a fork run
  # going after a finding, so every crash is collected. timeout stops the
  # whole process group of a run that overruns.
  timeout --kill-after=30 $((secs + GRACE)) \
    cargo +nightly fuzz run "$t" "$work/corpus/$t" "fuzz/corpus/$t" -- \
    -artifact_prefix="$work/artifacts/$t/" -fork="$jobs" -max_total_time="$secs" \
    -rss_limit_mb="$rss" -max_len=1048576 -timeout=10 \
    -ignore_crashes=1 -ignore_timeouts=1 -ignore_ooms=1 \
    >"$log" 2>&1
  status=$?
  found=$(($(find "$work/artifacts/$t" -type f | wc -l) - before))
  echo "$(date -Is) done $t, exit $status, new artifacts: $found"
  grep -E '^#[0-9]+' "$log" | tail -n 1
  if [ "$found" -gt 0 ]; then
    report "$t" "$found new finding(s) in artifacts/$t"
  elif [ "$status" -ne 0 ]; then
    report "$t" "run failed (exit $status)"
  fi
  if [ "$status" -ne 0 ] || [ "$found" -gt 0 ] || [ "$known" -gt 0 ]; then
    failed+=("$t")
    tail -n 40 "$log"
  fi
  if [ "${FUZZ_MERGE:-0}" = 1 ]; then
    merged="$work/merge/$t"
    rm -rf "$merged"
    mkdir -p "$merged"
    n_before=$(find "$work/corpus/$t" -type f | wc -l)
    if timeout --kill-after=30 600 \
      cargo +nightly fuzz run "$t" "$merged" "$work/corpus/$t" -- \
      -merge=1 -artifact_prefix="$work/artifacts/$t/" \
      -rss_limit_mb="$rss" -max_len=1048576 -timeout=10 \
      >"$work/logs/$t.merge.log" 2>&1; then
      rm -rf "$work/corpus/$t"
      mv "$merged" "$work/corpus/$t"
      echo "$(date -Is) merged $t: $n_before -> $(find "$work/corpus/$t" -type f | wc -l) inputs"
    else
      rm -rf "$merged"
      echo "$(date -Is) merge of $t failed, keeping its corpus unmerged (see $t.merge.log)"
    fi
  fi
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "$(date -Is) findings or failed runs: ${failed[*]}"
  exit 1
fi
