#!/usr/bin/env bash
# Go grpc-gateway's browser tests (examples/internal/browser: swagger-client in Chromium through
# Playwright) against this gateway. Run conformance/run.sh first: it clones Go and builds the
# descriptor set. Needs go, node and npm; npm install downloads Chromium for Playwright.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$ROOT/conformance/target"
GO="$WORK/grpc-gateway"
BROWSER="$GO/examples/internal/browser"
PYTHON="${PYTHON:-python}"
test -f "$WORK/go-examples.pb" || { echo "run conformance/run.sh first"; exit 1; }

# PAGE_PORT moves the test page off :8000 when that port is taken. CHROME_PATH runs an installed
# Chrome instead of downloading Playwright's Chromium (that download can hang in CI).
# gulp still builds and starts Go's gRPC server on :9090; skip Go's gateway when EXTERNAL_GATEWAY is set.
grep -q CHROME_PATH "$BROWSER/gulpfile.js" || sed -i \
  -e 's|^    await startGateway();|    if (!process.env.EXTERNAL_GATEWAY) await startGateway();|' \
  -e 's|server.listen(8000,|server.listen(process.env.PAGE_PORT \|\| 8000,|' \
  -e 's|chromium.launch({ headless: true })|chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH \|\| undefined })|' \
  -e "s|page.goto('http://localhost:8000')|page.goto('http://localhost:' + (process.env.PAGE_PORT \|\| 8000))|" \
  "$BROWSER/gulpfile.js"
# Go's package.json runs "playwright install chromium" as postinstall: skip it when Chrome is given.
(cd "$BROWSER" && npm install --no-audit --no-fund --loglevel=error ${CHROME_PATH:+--ignore-scripts})

"$PYTHON" "$ROOT/conformance/browser_gateway.py" "$WORK/go-examples.pb" \
  "$GO/examples/internal/proto/examplepb/standalone_echo_service.yaml" \
  "$GO/examples/internal/proto/examplepb" > "$WORK/browser-gateway.log" 2>&1 &
GATEWAY=$!
trap 'kill $GATEWAY 2>/dev/null || true' EXIT

STATUS=0
(cd "$BROWSER" && EXTERNAL_GATEWAY=1 PAGE_PORT="${PAGE_PORT:-8000}" timeout 600 npx gulp) > "$WORK/browser-test.log" 2>&1 || STATUS=1
grep -E "Spec done|FAILED:|Test Results|Total specs" "$WORK/browser-test.log" || true
echo "browser tests: $([ $STATUS = 0 ] && echo passed || echo FAILED)  ($WORK/browser-test.log)"
exit $STATUS
