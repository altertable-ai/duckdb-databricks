#pragma once

#include "databricks_types.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/table_filter_set.hpp"

namespace duckdb {
class LogicalGet;

//! Translates bound DuckDB expressions to Databricks SQL.
//!
//! A pushed filter is not checked again in DuckDB, so filters only translate what both engines evaluate alike.
//! UPDATE and DELETE have no local fallback, so they also translate casts and common functions.
class DatabricksExpressions {
public:
	//! True when a filter on this column can be sent to Databricks and not re-checked locally.
	static bool SupportsFilterPushdown(const DatabricksColumn &column);
	//! The quoted name of the scan column behind binding. Empty when filters and ORDER BY on it must stay in DuckDB.
	static string PushdownColumn(const LogicalGet &get, const ColumnBinding &binding);
	//! One predicate per filter that restricts rows. filters is keyed by position in column_ids.
	static vector<string> TranslateTableFilters(const vector<column_t> &column_ids,
	                                            optional_ptr<TableFilterSet> filters,
	                                            const vector<DatabricksColumn> &columns);
	//! A filter above the scan. Returns false when it must stay in DuckDB.
	static bool TryTranslateFilter(const LogicalGet &get, const Expression &expr, string &sql);
	//! An expression of an UPDATE or DELETE whose input is an operator on top of the scan of its target table.
	//! Throws when the expression cannot be sent.
	static string TranslateDml(LogicalOperator &input, const LogicalGet &get, const Expression &expr);
};

} // namespace duckdb
