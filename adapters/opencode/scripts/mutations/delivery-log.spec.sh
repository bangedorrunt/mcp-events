#!/usr/bin/env bash
set -u

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root" || exit 1

src=src/delivery-log.ts
test=test/delivery-log.test.ts
backup=$(mktemp)
output=$(mktemp)
cp "$src" "$backup"
trap 'cp "$backup" "$src"; rm -f "$backup" "$output"' EXIT

red() {
  grep -Eq "(FAIL|FAILED).*$1" "$output" || grep -Eq "$1.*(FAIL|FAILED)" "$output"
}

check_applied() {
  if cmp -s "$src" "$backup"; then
    echo "mutation did not apply to $src"
    exit 1
  fi
}

perl -0pi -e 's/if \(!path\) return;?/if (true) return;/' "$src"
check_applied
npx vitest run "$test" > "$output" 2>&1
if red "writes one row when MCP_EVENTS_DELIVERY_LOG is set and none when it is unset"; then
  echo "M1 row skipped RED"
else
  echo "M1 row skipped GREEN"
fi
cp "$backup" "$src"

perl -0pi -e 's/appendFileSync\(path, `\$\{JSON\.stringify\(row\)\}\\n`\);?/queueMicrotask(() => appendFileSync(path, `\${JSON.stringify(row)}\\n`));/' "$src"
check_applied
npx vitest run "$test" > "$output" 2>&1
if red "writes the row before the checkpoint"; then
  echo "M2 row after checkpoint RED"
else
  echo "M2 row after checkpoint GREEN"
fi
cp "$backup" "$src"
