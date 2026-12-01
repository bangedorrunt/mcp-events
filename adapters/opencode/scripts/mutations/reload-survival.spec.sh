#!/usr/bin/env bash
set -u

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root" || exit 1

MGR_SRC=src/manager.ts
WIRE_SRC=../../packages/core/src/wire.ts
TEST=test/reload-survival.test.ts
mgr_backup=$(mktemp)
wire_backup=$(mktemp)
output=$(mktemp)
cp "$MGR_SRC" "$mgr_backup"
cp "$WIRE_SRC" "$wire_backup"
trap 'cp "$mgr_backup" "$MGR_SRC"; cp "$wire_backup" "$WIRE_SRC"; rm -f "$mgr_backup" "$wire_backup" "$output"' EXIT

red() {
  grep -Eq "(FAIL|FAILED).*$1" "$output" || grep -Eq "$1.*(FAIL|FAILED)" "$output"
}

check_applied() {
  if cmp -s "$1" "$2"; then
    echo "mutation did not apply to $1"
    exit 1
  fi
}

perl -0pi -e 's/await entry\.store\.setCursor\(entry\.deferredCursor\)/void 0/' "$MGR_SRC"
check_applied "$MGR_SRC" "$mgr_backup"
npx vitest run "$TEST" -t 'T1 keeps one active stream' > "$output" 2>&1
if red 'keeps one active stream per watch'; then
  echo "M1 deferred cursor dropped RED"
else
  echo "M1 deferred cursor dropped GREEN"
fi
cp "$mgr_backup" "$MGR_SRC"

perl -0pi -e 's/const abort = \(\) => \{ cancel\(\); end\(signal\.reason\); \};/const abort = () => {};/' "$WIRE_SRC"
check_applied "$WIRE_SRC" "$wire_backup"
npx vitest run "$TEST" -t 'T2 deactivate aborts' > "$output" 2>&1
if red 'deactivate aborts a pending subscribe'; then
  echo "M2 subscribe abort skipped RED"
else
  echo "M2 subscribe abort skipped GREEN"
fi
cp "$wire_backup" "$WIRE_SRC"

perl -0pi -e 's/await withAbort\(entry\.store\.setStatus\("starting"\), signal\)/await Promise.resolve()/' "$MGR_SRC"
check_applied "$MGR_SRC" "$mgr_backup"
npx vitest run "$TEST" -t 'T3 writes the starting snapshot' > "$output" 2>&1
if red 'writes the starting snapshot before the stream opens'; then
  echo "M3 starting snapshot skipped RED"
else
  echo "M3 starting snapshot skipped GREEN"
fi
cp "$mgr_backup" "$MGR_SRC"

perl -0pi -e 's/await this\.stopEntry\(entry, false\)\n          entry\.runtimeStopped/await this.stopEntry(entry, true)\n          entry.runtimeStopped/' "$MGR_SRC"
check_applied "$MGR_SRC" "$mgr_backup"
npx vitest run "$TEST" -t 'T6 removing a configured watch' > "$output" 2>&1
if red 'removing a configured watch stops it without persisting a user stop'; then
  echo "M4 config removal persists stopped RED"
else
  echo "M4 config removal persists stopped GREEN"
fi
cp "$mgr_backup" "$MGR_SRC"
