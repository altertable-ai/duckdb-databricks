#include "storage/databricks_table_entry.hpp"

#include "databricks_scanner.hpp"
#include "databricks_utils.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/planner/column_binding.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/storage/table_storage_info.hpp"
#include "storage/databricks_catalog.hpp"

namespace duckdb {

DatabricksTableEntry::DatabricksTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info,
                                           vector<DatabricksColumn> columns_p, string column_collision_p)
    : TableCatalogEntry(catalog, schema, info), column_list(std::move(info.columns)), columns(std::move(columns_p)),
      column_collision(std::move(column_collision_p)) {
}

void DatabricksTableEntry::ThrowIfColumnsCollide() const {
	if (column_collision.empty()) {
		return;
	}
	throw InvalidInputException("Databricks table \"%s\".\"%s\" has columns whose names differ only in case (%s), "
	                            "which DuckDB cannot tell apart; read the table with databricks_query()",
	                            schema.name.GetIdentifierName(), name.GetIdentifierName(), column_collision);
}

unique_ptr<BaseStatistics> DatabricksTableEntry::GetStatistics(ClientContext &, column_t) {
	return nullptr;
}

TableFunction DatabricksTableEntry::GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) {
	ThrowIfColumnsCollide();
	auto result = make_uniq<DatabricksScanBindData>();
	result->session = catalog.Cast<DatabricksCatalog>().GetSession();
	result->table_entry = this;
	result->schema = schema.name.GetIdentifierName();
	result->table = name.GetIdentifierName();
	result->columns = columns;
	result->filter_pushdown = DatabricksSetting<bool>(context, "dbx_filter_pushdown");
	bind_data = std::move(result);
	return DatabricksScanFunction();
}

unique_ptr<Expression> DatabricksTableEntry::GetDefaultExpressionForColumn(ClientContext &context,
                                                                           const LogicalType &input_type,
                                                                           const LogicalType &result_type,
                                                                           ColumnBinding binding,
                                                                           const Expression &constant_value) const {
	auto expr =
	    TableCatalogEntry::GetDefaultExpressionForColumn(context, input_type, result_type, binding, constant_value);
	expr->SetAlias(USER_ASSIGNMENT_ALIAS);
	return expr;
}

TableStorageInfo DatabricksTableEntry::GetStorageInfo(ClientContext &) {
	return TableStorageInfo();
}

} // namespace duckdb
