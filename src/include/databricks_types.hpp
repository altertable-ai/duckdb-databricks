#pragma once

#include "duckdb/common/types.hpp"

namespace duckdb {

struct DatabricksColumn {
	string name;
	string type_text;
	LogicalType type;
};

struct DatabricksTypes {
	//! Databricks type text (full_data_type or a manifest type_text) to a DuckDB type.
	//! GEOMETRY, GEOGRAPHY, OBJECT, and anything unrecognised become VARCHAR. VOID becomes INTEGER.
	static LogicalType Parse(const string &type_text);
};

} // namespace duckdb
