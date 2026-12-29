#pragma once

#include "duckdb/common/string.hpp"

namespace duckdb {

//! Whether a Databricks SQL statement certainly only reads. False when that is not clear from its text.
bool DatabricksIsReadStatement(const string &sql);

} // namespace duckdb
