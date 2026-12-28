#pragma once

#include "databricks_statement.hpp"
#include "databricks_types.hpp"
#include "duckdb/function/table_function.hpp"

namespace duckdb {
class TableCatalogEntry;

struct DatabricksScanBindData : public TableFunctionData {
	shared_ptr<DatabricksSession> session;
	vector<DatabricksColumn> columns;

	//! Set for databricks_query(). The statement already ran, and result describes its output.
	string query;
	DatabricksStatementResult result;

	//! Set for a table scan. The statement is built and run when the scan starts.
	optional_ptr<TableCatalogEntry> table_entry;
	string schema;
	string table;
	bool filter_pushdown = false;
	//! Predicate captured by pushdown_complex_filter, without a WHERE keyword.
	string extra_filter;
	//! Set by the optimizer. Both include the leading space.
	string order_by_clause;
	string limit_clause;
	//! SQL of the latest scan, for EXPLAIN ANALYZE output.
	mutable string last_sql;

	//! True when the warehouse evaluates filters on this column. DuckDB then does not check them again.
	bool SupportsFilterPushdown(idx_t column_id) const;

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

class DatabricksScanFunction : public TableFunction {
public:
	static constexpr const char *NAME = "databricks_scan";

	DatabricksScanFunction();

	static void SetScanCallbacks(TableFunction &function);
};

} // namespace duckdb
