#!/usr/bin/env bash
# Run sqllogictests against a real Databricks warehouse.
#
# Required: DATABRICKS_HOST, DATABRICKS_WAREHOUSE_ID, DATABRICKS_TEST_CATALOG,
# and either DATABRICKS_TOKEN or DATABRICKS_CLIENT_ID plus DATABRICKS_CLIENT_SECRET.
# Creates duckdb_test_<run id> in the test catalog and drops it on exit.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT}"

BUILD="${SMOKE_BUILD:-release}"
UNITTEST="./build/${BUILD}/test/unittest"
DUCKDB="./build/${BUILD}/duckdb"
EXTENSION="./build/${BUILD}/extension/databricks/databricks.duckdb_extension"

for name in DATABRICKS_HOST DATABRICKS_WAREHOUSE_ID DATABRICKS_TEST_CATALOG; do
	if [[ -z "${!name:-}" ]]; then
		echo "ERROR: ${name} is not set" >&2
		exit 1
	fi
done
if [[ -z "${DATABRICKS_TOKEN:-}" && ( -z "${DATABRICKS_CLIENT_ID:-}" || -z "${DATABRICKS_CLIENT_SECRET:-}" ) ]]; then
	echo "ERROR: set DATABRICKS_TOKEN, or DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET" >&2
	exit 1
fi
if [[ ! -x "${UNITTEST}" || ! -x "${DUCKDB}" ]]; then
	echo "ERROR: ${UNITTEST} not found; run 'make ${BUILD}' first." >&2
	exit 1
fi

RUN_ID="$(date +%Y%m%d%H%M%S)_$$"
export DATABRICKS_TEST_SCHEMA="duckdb_test_${RUN_ID}"

if [[ -n "${DATABRICKS_TOKEN:-}" ]]; then
	AUTH="TOKEN getenv('DATABRICKS_TOKEN')"
else
	AUTH="CLIENT_ID getenv('DATABRICKS_CLIENT_ID'), CLIENT_SECRET getenv('DATABRICKS_CLIENT_SECRET')"
fi

# Run one statement in the warehouse
warehouse() {
	"${DUCKDB}" -unsigned -c "
LOAD '${EXTENSION}';
CREATE SECRET dbx (TYPE databricks, HOST getenv('DATABRICKS_HOST'), WAREHOUSE_ID getenv('DATABRICKS_WAREHOUSE_ID'), ${AUTH}, CATALOG getenv('DATABRICKS_TEST_CATALOG'));
ATTACH '' AS db (TYPE databricks, SECRET dbx);
CALL databricks_execute('db', '$1');
" >/dev/null
}

OUTPUT="$(mktemp)"
cleanup() {
	rm -f "${OUTPUT}"
	if ! warehouse "DROP SCHEMA IF EXISTS ${DATABRICKS_TEST_SCHEMA} CASCADE"; then
		echo "WARNING: could not drop schema ${DATABRICKS_TEST_SCHEMA}" >&2
	fi
}
trap cleanup EXIT

echo "==> Creating schema ${DATABRICKS_TEST_SCHEMA}"
warehouse "CREATE SCHEMA IF NOT EXISTS ${DATABRICKS_TEST_SCHEMA}"

set +e
"${UNITTEST}" "${@:-test/sql/*}" 2>&1 | tee "${OUTPUT}"
STATUS="${PIPESTATUS[0]}"
set -e
if grep -q "No tests ran" "${OUTPUT}"; then
	echo "ERROR: no tests ran" >&2
	exit 1
fi
exit "${STATUS}"
