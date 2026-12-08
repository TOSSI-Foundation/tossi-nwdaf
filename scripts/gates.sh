#!/bin/bash
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
# gates.sh <log dir> <gate>...: runs the named repository gates, one log each, and
# appends one summary line per gate (exit code, duration, load, PASS/FAIL counts) to summary.txt.
# Gates: fmt vet lint reuse diffcheck unit tools contract integration fakepeer realnrf mongo mtlf
# mtlfinterop.
# fmt and diffcheck cover untracked files too (git ls-files --others --exclude-standard: new files
# not yet added, .gitignore respected), so a new file is checked before it is staged; vet, lint,
# unit and reuse read the working tree anyway. mtlf runs the MTLF (Python) tests.
# UE identifiers in logs (imsi-…, suci-…) are redacted after each run.
set -u
cd "$(dirname "$0")/.." || exit 1
export TOOLS_PREFIX=${TOOLS_PREFIX:-$HOME/.local/nwdaf}
source scripts/devenv.sh > /dev/null 2>&1
L=$(mkdir -p "$1" && cd "$1" && pwd); shift; S=$L/summary.txt
declare -A CMD=(
  [fmt]='test -z "$(gofmt -l $(git ls-files --cached --others --exclude-standard "*.go"))"'
  [vet]='go vet ./...'
  [lint]='make lint'
  [reuse]='reuse lint'
  [diffcheck]='git diff --check HEAD && test -z "$(git ls-files --others --exclude-standard -z | xargs -0 -r grep -IlE "[[:blank:]]+$|^(<<<<<<<|>>>>>>>)( |$)")"'
  [unit]='make unit-test'
  [tools]='go -C tools test ./...'
  [contract]='make contract-test'
  [integration]='make integration-test'
  [fakepeer]='make fake-peer-test'
  [realnrf]='make realnrf-test'
  [mongo]='make mongo-test'
  [mtlf]='make mtlf-test'
  [mtlfinterop]='make mtlf-interop-test'
)
for g in "$@"; do
  t0=$(date +%s); echo "$(date -u +%FT%TZ) start $g (load $(cut -d' ' -f1 /proc/loadavg))" >> "$S"
  bash -c "${CMD[$g]}" > "$L/$g.log" 2>&1; rc=$?
  sed -i -E 's/imsi-[0-9]+/imsi-REDACTED/g; s/(suci-0-[0-9]+-[0-9]+-[0-9]+-[0-9]+-[0-9]+-)[0-9]+/\1REDACTED/g' "$L/$g.log"
  echo "$(date -u +%FT%TZ) $g exit $rc $(( $(date +%s) - t0 ))s (load $(cut -d' ' -f1 /proc/loadavg)); PASS $(grep -c -- '--- PASS' "$L/$g.log"), FAIL $(grep -c -- '--- FAIL' "$L/$g.log")" | tee -a "$S"
done
