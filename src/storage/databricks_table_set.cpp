#include "storage/databricks_table_set.hpp"

#include "databricks_types.hpp"
#include "databricks_utils.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "storage/databricks_catalog.hpp"
#include "storage/databricks_table_entry.hpp"

namespace duckdb {

DatabricksTableSet::DatabricksTableSet(SchemaCatalogEntry &schema, Catalog &catalog)
    : DatabricksCatalogSet(catalog), schema(schema) {
}

vector<shared_ptr<CatalogEntry>> DatabricksTableSet::LoadEntries(ClientContext &context) {
	auto &dbx_catalog = catalog.Cast<DatabricksCatalog>();
	auto information_schema = DatabricksQuoteIdentifier(dbx_catalog.GetConfig().catalog) + ".information_schema";
	auto &schema_name = schema.name.GetIdentifierName();
	// The LEFT JOIN keeps tables without columns. Rows of one table are adjacent.
	auto sql = "SELECT t.table_name, t.comment AS table_comment, c.column_name, c.full_data_type, c.is_nullable, "
	           "c.comment AS column_comment FROM " +
	           information_schema + ".tables t LEFT JOIN " + information_schema +
	           ".columns c ON t.table_schema = c.table_schema AND t.table_name = c.table_name "
	           "WHERE t.table_schema = :schema ORDER BY t.table_name, c.ordinal_position";
	auto result = dbx_catalog.GetSession()->Execute(context, DatabricksStatementMode::SMALL, sql, schema_name,
	                                                {{"schema", schema_name}});
	vector<shared_ptr<CatalogEntry>> entries;
	idx_t row = 0;
	while (row < result.rows.size()) {
		auto table_name = result.Cell(row, "table_name").value_or(string());
		CreateTableInfo info(schema, Identifier(table_name));
		auto table_comment = result.Cell(row, "table_comment");
		if (table_comment && !table_comment->empty()) {
			info.comment = Value(*table_comment);
		}
		vector<DatabricksColumn> columns;
		string column_collision;
		for (; row < result.rows.size() && result.Cell(row, "table_name") == table_name; row++) {
			auto column_name = result.Cell(row, "column_name");
			auto type_text = result.Cell(row, "full_data_type");
			if (!column_name || !type_text) {
				continue;
			}
			Identifier identifier(*column_name);
			if (info.columns.ColumnExists(identifier)) {
				auto &previous = info.columns.GetColumn(identifier).Name().GetIdentifierName();
				column_collision = "\"" + previous + "\" and \"" + *column_name + "\"";
				continue;
			}
			ColumnDefinition column(identifier, DatabricksTypes::Parse(*type_text));
			auto column_comment = result.Cell(row, "column_comment");
			if (column_comment && !column_comment->empty()) {
				column.SetComment(Value(*column_comment));
			}
			if (result.Cell(row, "is_nullable") == string("NO")) {
				info.constraints.push_back(make_uniq<NotNullConstraint>(LogicalIndex(columns.size())));
			}
			columns.push_back({*column_name, *type_text, column.Type()});
			info.columns.AddColumn(std::move(column));
		}
		entries.push_back(make_shared_ptr<DatabricksTableEntry>(catalog, schema, info, std::move(columns),
		                                                        std::move(column_collision)));
	}
	return entries;
}

} // namespace duckdb
