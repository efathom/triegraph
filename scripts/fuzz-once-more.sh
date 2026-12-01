#!/usr/bin/env bash
# Runs a `go test -fuzz` command, retrying it once when the fuzz engine ends
# with a bare "context deadline exceeded" and no failing input.
#
# That ending is the engine, not a finding: the -fuzztime deadline can land
# while a worker is still minimizing a new interesting (coverage) input, and
# the run is then reported as failed although nothing failed. A failing
# input, any other error, or the same deadline twice still fails.
#
# Usage: scripts/fuzz-once-more.sh go test ./pkg -run '^$' -fuzz FuzzX ...
set -u
for try in 1 2; do
  out="$("$@" 2>&1)"
  rc=$?
  printf '%s\n' "$out" | tail -n 30
  if [ "$rc" -eq 0 ]; then
    exit 0
  fi
  if [ "$try" -eq 1 ] &&
    printf '%s\n' "$out" | grep -q 'context deadline exceeded' &&
    ! printf '%s\n' "$out" | grep -q 'Failing input'; then
    echo "fuzz: engine deadline with no failing input; retrying once"
    continue
  fi
  exit "$rc"
done
