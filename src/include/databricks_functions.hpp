#pragma once

#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"

namespace duckdb {

struct DatabricksFunctions {
	//! databricks_query(database, sql): the rows of any statement
	static TableFunction Query();
	//! databricks_execute(database, sql): runs a write and clears the database's metadata cache
	static TableFunction Execute();
	//! databricks_clear_cache(): clears the metadata cache of every attached Databricks database
	static TableFunction ClearCache();
	//! databricks_type_mapping(type_text): the DuckDB type name for a Databricks type
	static ScalarFunction TypeMapping();
};

} // namespace duckdb
