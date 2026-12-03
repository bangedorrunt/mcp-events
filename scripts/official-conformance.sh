#!/bin/bash
# Official MCP Events conformance rerun (bd-k6jfk item 4).
#
# Runs modelcontextprotocol/conformance PR #521 (server scenarios) against a
# SANDBOX toron daemon and PR #541 (client scenarios) against
# @mcp-events/core via packages/conformance/official-client.mjs.
#
# Usage: scripts/official-conformance.sh [--conformance-dir DIR] [--toron-port PORT] [--proxy-port PORT] [--skip-client|--skip-server] [--scenario NAME]
#
# --scenario runs only the matching server and/or client scenarios (substring
# match, e.g. --scenario events-discovery or --scenario events-client-poll).
#
# Sandbox only: spare ports (never :18080), temp HOME/XDG/TORON_DATA_DIR.
# The runner sends no Authorization header and toron gates events/* behind a
# bearer token, so this script mints a sandbox token and fronts the daemon
# with a loopback proxy that injects it. Nothing here touches the live store.
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CONF_DIR="${CONFORMANCE_DIR:-/tmp/conf/conformance}"
TORON_PORT="${TORON_PORT:-18981}"
PROXY_PORT="${PROXY_PORT:-18982}"
MODE="both"
FILTER=""
while [ $# -gt 0 ]; do
  case "$1" in
    --conformance-dir) CONF_DIR="$2"; shift 2;;
    --toron-port) TORON_PORT="$2"; shift 2;;
    --proxy-port) PROXY_PORT="$2"; shift 2;;
    --skip-client) MODE="server"; shift;;
    --skip-server) MODE="client"; shift;;
    --scenario) FILTER="$2"; shift 2;;
    *) echo "unknown flag: $1" >&2; exit 2;;
  esac
done

export HOME="${CF_HOME:-$(mktemp -d)}"
export XDG_STATE_HOME="$HOME/.local/state"
export XDG_CONFIG_HOME="$HOME/.config"
export TORON_DATA_DIR="${CF_TORON_DIR:-$(mktemp -d)}"
mkdir -p "$XDG_STATE_HOME" "$XDG_CONFIG_HOME" "$TORON_DATA_DIR"
export TORON_MCP_URL="http://127.0.0.1:$PROXY_PORT/mcp"

cleanup() {
  kill "$DAEMON_PID" "$PROXY_PID" "$SEED_PID" 2>/dev/null
}
trap cleanup EXIT

echo "== sandbox toron on 127.0.0.1:$TORON_PORT (store $TORON_DATA_DIR)"
env -u TORON_MCP_URL toron serve --mcp-http "127.0.0.1:$TORON_PORT" >"$HOME/toron-serve.log" 2>&1 &
DAEMON_PID=$!
sleep 3
TOKEN="$(toron events token mint --operator --json | python3 -c 'import json,sys; print(json.load(sys.stdin)["token"])')"
export CF_TORON_TOKEN="$TOKEN" CF_PROXY_PORT="$PROXY_PORT" CF_TORON_PORT="$TORON_PORT"
cat >"$HOME/cf-auth-proxy.mjs" <<'EOF'
import http from 'node:http';
const targetPort = Number(process.env.CF_TORON_PORT);
const listenPort = Number(process.env.CF_PROXY_PORT);
const token = process.env.CF_TORON_TOKEN ?? '';
const server = http.createServer((req, res) => {
  const headers = { ...req.headers, host: `127.0.0.1:${targetPort}` };
  if (!headers.authorization && token) headers.authorization = `Bearer ${token}`;
  delete headers['content-length'];
  const proxy = http.request(
    { host: '127.0.0.1', port: targetPort, path: req.url, method: req.method, headers },
    (pres) => {
      res.writeHead(pres.statusCode ?? 502, pres.headers);
      pres.pipe(res, { end: true });
    },
  );
  proxy.on('error', (e) => {
    res.writeHead(502, { 'content-type': 'text/plain' });
    res.end(`proxy error: ${e.message}`);
  });
  req.pipe(proxy, { end: true });
});
server.listen(listenPort, '127.0.0.1', () => console.log('proxy up'));
EOF
node "$HOME/cf-auth-proxy.mjs" >"$HOME/proxy.log" 2>&1 &
PROXY_PID=$!
sleep 2

echo "== seed project conftest + mail flow"
toron project ensure conftest --json >/dev/null
toron agent bootstrap --project conftest --as ConftestAlice --json >/dev/null
toron agent bootstrap --project conftest --as ConftestBob --json >/dev/null
(
  for i in $(seq 1 60); do
    toron mail send --project conftest --as ConftestAlice --to ConftestBob \
      --subject "tick $i" --body "payload $i" --json >/dev/null 2>&1
    sleep 5
  done
) &
SEED_PID=$!

RUNNER="npx tsx src/index.ts"
SERVER_SCENARIOS="events-discovery events-poll events-push events-webhook events-webhook-delivery"
CLIENT_SCENARIOS="events-client-no-extension events-client-poll events-client-push events-client-webhook"
CLIENT_CMD="node $ROOT/packages/conformance/official-client.mjs"

run_server() {
  if [ "$MODE" = "client" ]; then return 0; fi
  echo "== server suite against sandbox toron (proxy :$PROXY_PORT)"
  for s in $SERVER_SCENARIOS; do
    if [ -n "$FILTER" ]; then case "$s" in *"$FILTER"*) ;; *) continue;; esac; fi
    echo "--- server $s"
    (cd "$CONF_DIR" && EVENTS_ARGUMENTS='{"mail.addressed":{"project":"conftest"}}' \
      $RUNNER server --url "http://127.0.0.1:$PROXY_PORT/mcp" \
      --scenario "$s" --timeout 120000) 2>&1 | grep -E "Passed:|OVERALL|did not complete" | head -4
  done
}

run_client() {
  if [ "$MODE" = "server" ]; then return 0; fi
  echo "== client suite against @mcp-events/core"
  for s in $CLIENT_SCENARIOS; do
    if [ -n "$FILTER" ]; then case "$s" in *"$FILTER"*) ;; *) continue;; esac; fi
    echo "--- client $s"
    (cd "$CONF_DIR" && $RUNNER client --command "$CLIENT_CMD" --scenario "$s") 2>&1 \
      | grep -E "Passed:|OVERALL|Client exited" | head -4
  done
}

run_server
run_client
echo "== done (logs: $HOME/toron-serve.log $HOME/proxy.log)"
