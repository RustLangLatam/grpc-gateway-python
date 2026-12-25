#!/usr/bin/env bash
# Runs the integration suite of Go grpc-gateway (examples/internal/integration) against this Python
# gateway: Go's example gRPC server on :9090, the Python gateway on :8088 instead of Go's.
# Needs: go, git, and this package installed with its dev dependencies (pip install -e . --group dev).
set -euo pipefail

GO_REF="${GO_REF:-4f818d5e}"   # grpc-gateway commit the suite was checked against
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$ROOT/conformance/target"
GO="${GO_DIR:-$WORK/grpc-gateway}"
PYTHON="${PYTHON:-python}"
mkdir -p "$WORK"

if [ ! -d "$GO" ]; then
  git clone -q https://github.com/grpc-ecosystem/grpc-gateway.git "$GO"
fi
git -C "$GO" checkout -q "$GO_REF"
# Let the external gateway own :8088: skip Go's gateway when EXTERNAL_GATEWAY is set (idempotent patch).
grep -q EXTERNAL_GATEWAY "$GO/examples/internal/integration/main_test.go" || sed -i \
  's|\t\tif err := runGateway(ctx, ":8088"); err != nil {|\t\tif os.Getenv("EXTERNAL_GATEWAY") != "" {\n\t\t\treturn\n\t\t}\n&|' \
  "$GO/examples/internal/integration/main_test.go"

INC=$("$PYTHON" -c 'import pathlib, google.api.annotations_pb2 as a; print(pathlib.Path(a.__file__).parents[2])')
WKT=$("$PYTHON" -c 'import pathlib, grpc_tools; print(pathlib.Path(grpc_tools.__file__).parent / "_proto")')
(cd "$GO" && "$PYTHON" -m grpc_tools.protoc -I . -I "$INC" -I "$WKT" --include_imports \
  --descriptor_set_out="$WORK/go-examples.pb" $(find examples/internal/proto examples/internal/helloworld -name '*.proto' | sort))

# Known gaps per ASGI server. Go's tests read Grpc-Trailer-* as real HTTP/1.1 trailers; uvicorn has no
# ASGI trailers extension and Hypercorn offers it only over HTTP/2, so TestEcho and TestABE fail there.
declare -A KNOWN_FAILURES=([uvicorn]="TestEcho TestABE" [hypercorn]="TestEcho TestABE")
STATUS=0
for SERVER in ${SERVERS:-uvicorn hypercorn}; do
  "$PYTHON" "$ROOT/conformance/gateway.py" "$WORK/go-examples.pb" \
    "$GO/examples/internal/proto/examplepb/standalone_echo_service.yaml" "$SERVER" > "$WORK/gateway-$SERVER.log" 2>&1 &
  GATEWAY=$!
  for _ in $(seq 1 60); do curl -s localhost:8088/healthz -o /dev/null && break; sleep 1; done

  LOG="$WORK/go-test-$SERVER.log"
  (cd "$GO" && EXTERNAL_GATEWAY=1 go test ./examples/internal/integration/ -count=1 -v > "$LOG" 2>&1) || true
  kill $GATEWAY; wait $GATEWAY 2>/dev/null || true

  PASSED=$(grep -cE '^--- PASS' "$LOG" || true)
  FAILED=$(grep -E '^--- FAIL' "$LOG" | awk '{print $3}' || true)
  echo "$SERVER: passed $PASSED, failed $(echo "$FAILED" | grep -c . || true)  ($LOG)"
  UNEXPECTED=$(echo "$FAILED" | grep -vxF -f <(tr ' ' '\n' <<< "${KNOWN_FAILURES[$SERVER]}") || true)
  if [ "$PASSED" -eq 0 ] || [ -n "$UNEXPECTED" ]; then
    echo "  unexpected failures: ${UNEXPECTED:-suite did not run}"; tail -20 "$LOG"; STATUS=1
  fi
done

# Services Go's suite does not cover (Go has no server for them): every binding against an echo server.
"$PYTHON" "$ROOT/conformance/go_examples.py" "$WORK/go-examples.pb" || STATUS=1
exit $STATUS
