#!/usr/bin/env bash
# CI only: installs the background service for real on a throwaway runner (launchd on
# macOS, systemd --user on Linux), then checks that a crash is restarted, that `up` defers
# to the service, and that restart and uninstall work. It installs and removes a login
# item, so it refuses to run outside CI.
set -euo pipefail
[ "${CI:-}" = true ] || { echo "CI only: this installs a login item" >&2; exit 1; }

mkdir -p "$HOME/.local/bin"
cp target/debug/agentlan "$HOME/.local/bin/agentlan"
B="$HOME/.local/bin/agentlan"
H=$(mktemp -d "${RUNNER_TEMP:-/tmp}/agl-svc.XXXX")
ADDR=127.0.0.1:47861
st() { "$B" --home "$H" service status --json; }
node_up() { "$B" --home "$H" status --json >/dev/null 2>&1; }
fail() { echo "FAIL: $*" >&2; cat "$H/service.log" >&2 2>/dev/null || journalctl --user -u agentlan --no-pager >&2 2>/dev/null || true; exit 1; }

echo "== one-time setup, as on a real server PC: agentlan up, then stop it"
"$B" --home "$H" up --name ci --listen "$ADDR" --advertise "$ADDR" --alias ci-srv >"$H/up.log" 2>&1 &
UP=$!
for _ in $(seq 1 100); do node_up && break; sleep 0.2; done
node_up || fail "agentlan up didn't start"
kill "$UP"; wait "$UP" 2>/dev/null || true
for _ in $(seq 1 50); do node_up || break; sleep 0.2; done

echo "== install"
"$B" --home "$H" service install
"$B" --home "$H" service status
pid1=$(st | jq -r '.pid // empty')
[ -n "$pid1" ] || fail "no pid after install"
st | jq -e '.running == true and .server.answering == true and .node.withServer == true' >/dev/null || fail "not running as expected: $(st)"

echo "== a crash (SIGKILL) is restarted by the manager"
kill -9 "$pid1"
pid2=""
for _ in $(seq 1 80); do
  pid2=$(st | jq -r '.pid // empty')
  if [ -n "$pid2" ] && [ "$pid2" != "$pid1" ] && node_up; then break; fi
  pid2=""; sleep 0.5
done
[ -n "$pid2" ] || fail "not restarted after a crash"
echo "restarted: pid $pid1 -> $pid2"

echo "== agentlan up defers to the service (prints a join code, exit 0)"
"$B" --home "$H" up --advertise "$ADDR" | tee "$H/up2.log"
grep -q "agentlan connect AGENTLAN1-" "$H/up2.log" || fail "up didn't print a join code"

echo "== restart"
"$B" --home "$H" service restart
pid3=$(st | jq -r '.pid // empty')
[ -n "$pid3" ] && [ "$pid3" != "$pid2" ] || fail "restart didn't start a new process ($pid2 -> $pid3)"

echo "== uninstall"
"$B" --home "$H" service uninstall
"$B" --home "$H" service status | grep -q "not installed" || fail "still installed"
for _ in $(seq 1 50); do node_up || break; sleep 0.2; done
node_up && fail "the node still runs after uninstall"
grep -q "stopped" "$H/service.log" 2>/dev/null || [ "$(uname -s)" = Linux ] || fail "no clean stop in the log"
echo "OK"
