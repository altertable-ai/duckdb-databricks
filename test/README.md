# Tests

The tests are [sqllogictests](https://duckdb.org/docs/stable/dev/sqllogictest/intro).

- `sql/databricks` needs no server. Run it with `make test`.
- `sql/fake` runs against `scripts/fake_databricks/server.py`. Run it with `make test-fake`.
- `sql/live` runs against a real warehouse. Run it with `make smoke`.

The README in the repository root lists what each target needs.
