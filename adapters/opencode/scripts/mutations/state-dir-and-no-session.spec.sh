#!/usr/bin/env bash
set -u

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root" || exit 1

STATE_SRC=src/state.ts
MGR_SRC=src/manager.ts
state_backup=$(mktemp)
mgr_backup=$(mktemp)
output=$(mktemp)
cp "$STATE_SRC" "$state_backup"
cp "$MGR_SRC" "$mgr_backup"
trap 'cp "$state_backup" "$STATE_SRC"; cp "$mgr_backup" "$MGR_SRC"; rm -f "$state_backup" "$mgr_backup" "$output"' EXIT

red() {
  grep -Eq "(FAIL|FAILED).*$1" "$output" || grep -Eq "$1.*(FAIL|FAILED)" "$output"
}

check_applied() {
  if cmp -s "$1" "$2"; then
    echo "mutation did not apply to $1"
    exit 1
  fi
}

perl -0pi -e 's/      writeFileSync\(tmp,/      if \(false\) writeFileSync(tmp,/' "$STATE_SRC"
check_applied "$STATE_SRC" "$state_backup"
npx vitest run test/state.test.ts > "$output" 2>&1
if red "writes the watch state into the seat stateDir as JSON"; then
  echo "M1 stateDir file skipped RED"
else
  echo "M1 stateDir file skipped GREEN"
fi
cp "$state_backup" "$STATE_SRC"

perl -0pi -e 's/if \(retry && entry\.accepting && !entry\.store\.stopped && entry\.store\.pendingCount > 0\)/if (false)/' "$MGR_SRC"
check_applied "$MGR_SRC" "$mgr_backup"
npx vitest run test/manager-flush.test.ts > "$output" 2>&1
if red "keeps a pre-session batch pending and delivers it once a root session exists"; then
  echo "M2 pre-session batch not retried RED"
else
  echo "M2 pre-session batch not retried GREEN"
fi
cp "$mgr_backup" "$MGR_SRC"
