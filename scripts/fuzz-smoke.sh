#!/usr/bin/env bash
# fuzz-smoke.sh [fuzztime]: run every Fuzz* target in the repo for a short, bounded time.
#
# `go test -fuzz` accepts exactly ONE package and ONE target per invocation, so this lists the targets
# (`go test -list`) and runs them one by one. Targets behind a build tag (integration) are not listed.
# A crashing input is written to <pkg>/testdata/fuzz/<Target>/ by the go tool: commit it as a regression
# seed in the PR that fixes the bug (it then runs on every plain `go test`).
#
# Usage: scripts/fuzz-smoke.sh            # 10s per target (PR gate)
#        scripts/fuzz-smoke.sh 5m         # nightly
#        scripts/fuzz-smoke.sh --list     # print the `<package> <Target>` lines and exit
#        FUZZ_TARGETS_FILE=f scripts/fuzz-smoke.sh 5m   # one nightly shard: only the lines in f
#
# The nightly (fuzz-nightly.yml) lists the targets once, splits them into shards with scripts/fuzz_split.py
# (which fails if a target is left out) and runs every shard as its own job, 5 minutes per target.
set -euo pipefail

FUZZTIME="${1:-10s}"
GO="${GO:-go}"

LIST_ONLY=0
if [[ "$FUZZTIME" == "--list" ]]; then
  LIST_ONLY=1
fi

if [[ -n "${FUZZ_TARGETS_FILE:-}" ]]; then
  # One nightly shard: the plan job already listed and split the targets.
  targets="$(grep -v '^[[:space:]]*$' "$FUZZ_TARGETS_FILE" || true)"
else
  # The module root is the godog black-box suite: its TestMain runs the scenarios (a live fleet), even for
  # `-list`, so it is left out. Every other package is offline.
  pkgs="$("$GO" list ./... | awk -v root="$("$GO" list -m)" '$0 != root')"

  # shellcheck disable=SC2086
  targets="$("$GO" test -list '^Fuzz' $pkgs | awk '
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

failed=0
count=0
while read -r pkg name; do
  count=$((count + 1))
  echo "==> fuzz $pkg $name ($FUZZTIME)"
  if ! "$GO" test "$pkg" -run '^$' -fuzz "^${name}\$" -fuzztime "$FUZZTIME"; then
    echo "::error::fuzz target $name in $pkg failed; the crashing input is under testdata/fuzz/$name/" >&2
    failed=1
  fi
done <<< "$targets"

echo "fuzz-smoke: $count target(s), $([[ $failed -eq 0 ]] && echo ok || echo FAILED)"
exit "$failed"
