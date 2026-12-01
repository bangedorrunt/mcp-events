#!/usr/bin/env bash
set -uo pipefail
cd "$(dirname "$0")/../.." || exit 1

src=src/delivery-log.ts
test_file=test/host/manager.test.ts
backup=$(mktemp)
cp "$src" "$backup"
trap 'cp "$backup" "$src"; rm -f "$backup"' EXIT

run_mutation() {
  local id=$1 label=$2 needle=$3 replacement=$4 test_name=$5
  cp "$backup" "$src"
  NEEDLE="$needle" REPL="$replacement" perl -0pi -e 'BEGIN {$n = $ENV{NEEDLE}; $r = $ENV{REPL}} s/\Q$n\E/$r/' "$src"
  local output
  output=$(npx vitest run "$test_file" 2>&1)
  cp "$backup" "$src"
  if printf '%s\n' "$output" | grep -F "$test_name" | grep -Eq 'FAILED|FAIL|×'; then
    echo "$id $label RED"
  else
    echo "$id $label GREEN"
  fi
}

run_mutation M1 'row skipped' \
  'if (!path) return;' \
  'if (true) return;' \
  'logs accepted events only when MCP_EVENTS_DELIVERY_LOG is set'

run_mutation M2 'row after checkpoint' \
  'appendFileSync(path, `${JSON.stringify(row)}\n`);' \
  'queueMicrotask(() => appendFileSync(path, `${JSON.stringify(row)}\n`));' \
  'writes the delivery row before the cursor checkpoint'
