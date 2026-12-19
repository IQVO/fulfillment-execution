#!/usr/bin/env bash
# fuzz-smoke.sh [fuzztime]: run every Fuzz* target in the repo for a short, bounded time.
#
# `go test -fuzz` accepts exactly ONE package and ONE target per invocation, so this lists the targets
# (`go test -list`) and runs them one by one. Targets behind a build tag (integration) are not listed.
# A crashing input is written to <pkg>/testdata/fuzz/<Target>/ by the go tool: commit it as a regression
# seed in the PR that fixes the bug (it then runs on every plain `go test`).
#
# A TOTAL budget keeps the nightly inside its job timeout however many targets a repo grows: with
# FUZZ_BUDGET=100m and 25 targets, `5m` each (125m) would be cancelled at the 120 minute job limit before the last
# targets ran (last-mile-delivery, 2026-12-19). The per-target time becomes min(FUZZTIME, FUZZ_BUDGET / targets - overhead),
# never below 10s, and the script says so. Unset = no cap (the PR gate: 10s x targets is always small).
#
# Usage: scripts/fuzz-smoke.sh                       # 10s per target (PR gate)
#        scripts/fuzz-smoke.sh 5m                    # nightly, 5m per target
#        FUZZ_BUDGET=100m scripts/fuzz-smoke.sh 5m   # nightly, but the whole run fits in 100 minutes
#        scripts/fuzz-smoke.sh --list                    # print the `<package> <Target>` lines and exit
#        FUZZ_TARGETS_FILE=f scripts/fuzz-smoke.sh 5m    # one nightly shard: only the lines in f
#
# The nightly (fuzz-nightly.yml) lists the targets once, splits them into shards with scripts/fuzz_split.py
# (which fails if a target is left out) and runs every shard as its own job, the full 5 minutes per target.
# The nightly does NOT set FUZZ_BUDGET: it never shrinks the per-target time to fit, it adds a shard. The
# budget stays for local or ad-hoc runs that must end by a deadline.
set -euo pipefail

FUZZTIME="${1:-10s}"
GO="${GO:-go}"
FUZZ_BUDGET="${FUZZ_BUDGET:-}"
# Build + baseline coverage per target is not part of -fuzztime; measured 20-40s, reserve 45s.
FUZZ_OVERHEAD_SECONDS="${FUZZ_OVERHEAD_SECONDS:-45}"

LIST_ONLY=0
if [[ "$FUZZTIME" == "--list" ]]; then
  LIST_ONLY=1
fi

# to_seconds <go duration made of h/m/s parts, e.g. 90s, 5m, 1h30m> -> whole seconds (floor).
to_seconds() {
  local d="$1" total=0 num unit
  [[ "$d" =~ ^([0-9]+[hms])+$ ]] || { echo "fuzz-smoke: bad duration '$d' (use 90s, 5m, 1h30m)" >&2; return 1; }
  while [[ "$d" =~ ^([0-9]+)([hms])(.*)$ ]]; do
    num="${BASH_REMATCH[1]}"; unit="${BASH_REMATCH[2]}"; d="${BASH_REMATCH[3]}"
    case "$unit" in h) total=$((total + num * 3600));; m) total=$((total + num * 60));; s) total=$((total + num));; esac
  done
  echo "$total"
}

if [[ -n "${FUZZ_TARGETS_FILE:-}" ]]; then
  # One nightly shard: the plan job already listed and split the targets.
  targets="$(grep -v '^[[:space:]]*$' "$FUZZ_TARGETS_FILE" || true)"
else
  targets="$("$GO" test -list '^Fuzz' ./... | awk '
    /^Fuzz[A-Za-z0-9_]*$/ { names[++n] = $0; next }
    /^ok[ \t]/            { for (i = 1; i <= n; i++) print $2 " " names[i]; n = 0; next }
    /^\?[ \t]/            { n = 0 }
  ')"
fi

if [[ -z "$targets" ]]; then
  echo "fuzz-smoke: no Fuzz* targets found (fleet rule: every service has at least one)" >&2
  exit 1
fi

if [[ $LIST_ONLY -eq 1 ]]; then
  printf '%s\n' "$targets"
  exit 0
fi

total_targets="$(grep -c . <<< "$targets")"
per_target="$FUZZTIME"
if [[ -n "$FUZZ_BUDGET" ]]; then
  # separate assignments: a failing command substitution inside $(( )) does not stop `set -e`
  want="$(to_seconds "$FUZZTIME")" || exit 1
  budget_seconds="$(to_seconds "$FUZZ_BUDGET")" || exit 1
  share=$(( budget_seconds / total_targets - FUZZ_OVERHEAD_SECONDS ))
  (( share < 10 )) && share=10
  if (( share < want )); then
    per_target="${share}s"
    echo "fuzz-smoke: $total_targets targets do not fit $FUZZTIME each in a $FUZZ_BUDGET budget: ${per_target} per target"
  fi
fi

failed=0
count=0
while read -r pkg name; do
  count=$((count + 1))
  echo "==> fuzz $pkg $name ($per_target)"
  if ! "$GO" test "$pkg" -run '^$' -fuzz "^${name}\$" -fuzztime "$per_target"; then
    echo "::error::fuzz target $name in $pkg failed; the crashing input is under testdata/fuzz/$name/" >&2
    failed=1
  fi
done <<< "$targets"

echo "fuzz-smoke: $count target(s), $([[ $failed -eq 0 ]] && echo ok || echo FAILED)"
exit "$failed"
