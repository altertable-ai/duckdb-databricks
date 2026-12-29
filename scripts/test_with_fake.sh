#!/usr/bin/env bash
# Start the fake Databricks server and run test/sql/fake.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT}"

BUILD="${SMOKE_BUILD:-release}"
UNITTEST="./build/${BUILD}/test/unittest"
if [[ ! -x "${UNITTEST}" ]]; then
	echo "ERROR: ${UNITTEST} not found; run 'make ${BUILD}' first." >&2
	exit 1
fi

PYTHON="${FAKE_DATABRICKS_PYTHON:-python3}"
if ! "${PYTHON}" -c "import pyarrow" >/dev/null 2>&1; then
	echo "ERROR: ${PYTHON} cannot import pyarrow. Set FAKE_DATABRICKS_PYTHON." >&2
	exit 1
fi

TMP="$(mktemp -d)"
cleanup() {
	if [[ -n "${SERVER_PID:-}" ]]; then
		kill "${SERVER_PID}" >/dev/null 2>&1 || true
		wait "${SERVER_PID}" >/dev/null 2>&1 || true
	fi
	rm -rf "${TMP}"
}
trap cleanup EXIT

# The certificate signs itself, so it is also the CA bundle
CERTIFICATE="${TMP}/certificate.pem"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=127.0.0.1" -addext "subjectAltName=IP:127.0.0.1" \
	-keyout "${TMP}/key.pem" -out "${CERTIFICATE}" 2>/dev/null
cat "${CERTIFICATE}" "${TMP}/key.pem" >"${TMP}/server.pem"

"${PYTHON}" "${ROOT}/scripts/fake_databricks/server.py" "${TMP}/server.pem" >"${TMP}/port" 2>"${TMP}/server.log" &
SERVER_PID=$!
for _ in $(seq 1 50); do
	if [[ -s "${TMP}/port" ]]; then
		break
	fi
	if ! kill -0 "${SERVER_PID}" >/dev/null 2>&1; then
		echo "ERROR: fake Databricks server exited" >&2
		cat "${TMP}/server.log" >&2
		exit 1
	fi
	sleep 0.1
done
read -r PORT TLS_PORT <"${TMP}/port" || true
if [[ -z "${PORT:-}" || -z "${TLS_PORT:-}" ]]; then
	echo "ERROR: fake Databricks server did not report its ports" >&2
	cat "${TMP}/server.log" >&2
	exit 1
fi
export FAKE_DATABRICKS_PORT="${PORT}"
export FAKE_DATABRICKS_TLS_PORT="${TLS_PORT}"
export FAKE_DATABRICKS_CA="${CERTIFICATE}"
# Only for hostile_server.test, which checks when the proxy is ignored
export http_proxy="http://127.0.0.1:${PORT}" no_proxy="127.0.0.1"

OUTPUT="${TMP}/output"
set +e
"${UNITTEST}" "test/sql/fake/*" 2>&1 | tee "${OUTPUT}"
STATUS="${PIPESTATUS[0]}"
set -e
if grep -q "No tests ran" "${OUTPUT}"; then
	echo "ERROR: no fake Databricks tests ran" >&2
	exit 1
fi
exit "${STATUS}"
