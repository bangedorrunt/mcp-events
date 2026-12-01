#!/usr/bin/env bash
set -u
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root" || exit 1
src=src/load-marker.ts
backup=$(mktemp)
out=$(mktemp)
trap 'cp "$backup" "$src"; rm -f "$backup" "$out"' EXIT
cp "$src" "$backup"
perl -0pi -e 's/  mkdirSync\(directory, \{ recursive: true \}\)/  return/' "$src"
if cmp -s "$src" "$backup"; then echo "mutation did not apply"; exit 1; fi
npx vitest run test/load-marker.test.ts > "$out" 2>&1
if grep -Eq '(FAIL|FAILED).*records the pinned build id|records the pinned build id.*(FAIL|FAILED)' "$out"; then
  echo "M1 load marker skipped RED"
else
  echo "M1 load marker skipped GREEN"
fi
cp "$backup" "$src"

perl -0pi -e 's/pid: process\.pid, ppid: process\.ppid/pid: 0, ppid: process.ppid/' "$src"
if cmp -s "$src" "$backup"; then echo "mutation did not apply"; exit 1; fi
npx vitest run test/load-marker.test.ts > "$out" 2>&1
if grep -Eq '(FAIL|FAILED).*records the pinned build id|records the pinned build id.*(FAIL|FAILED)' "$out"; then
  echo "M2 load marker pid dropped RED"
else
  echo "M2 load marker pid dropped GREEN"
fi
