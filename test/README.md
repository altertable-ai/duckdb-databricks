# Tests

The tests are [sqllogictests](https://duckdb.org/docs/stable/dev/sqllogictest/intro).

- `sql/databricks` needs no server. Run it with `make test`.
- `sql/fake` runs against `scripts/fake_databricks/server.py`. Run it with `make test-fake`.
- `sql/public_addresses` runs against a build with `EXT_FLAGS=-DDUCKDB_DATABRICKS_PUBLIC_ADDRESSES_ONLY=ON`. Run it with `make test-public-addresses`.
- `sql/live` runs against a real warehouse. Run it with `make smoke`.

The README in the repository root lists what each target needs.
