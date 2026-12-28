#include "storage/databricks_table_set.hpp"

#include "databricks_types.hpp"
#include "databricks_utils.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "storage/databricks_catalog.hpp"
#include "storage/databricks_table_entry.hpp"

namespace duckdb {

DatabricksTableSet::DatabricksTableSet(SchemaCatalogEntry &schema, Catalog &catalog)
    : DatabricksCatalogSet(catalog), schema(schema) {
}

namespace {

struct ListedColumn {
	DatabricksColumn column;
	string comment;
	bool nullable = true;
};

//! Unity Catalog lists no information_schema.columns rows, or rows without a type, for some views, for example one
//! with a VOID column. DESCRIBE TABLE still returns their columns. Empty when they cannot be described or parsed,
//! because one such table must not fail the whole schema.
vector<ListedColumn> DescribeColumns(ClientContext &context, DatabricksCatalog &catalog, const string &schema_name,
                                     const string &table_name) {
	auto sql = "DESCRIBE TABLE " + DatabricksQualifiedName(catalog.GetConfig().catalog, schema_name, table_name);
	vector<ListedColumn> columns;
	try {
		auto result = catalog.GetSession()->Execute(context, DatabricksStatementMode::SMALL, sql, schema_name);
		for (idx_t row = 0; row < result.rows.size(); row++) {
			auto name = result.Cell(row, "col_name").value_or(string());
			if (name.empty() || name[0] == '#') {
				// The partition and detail sections follow the columns
				break;
			}
			auto type_text = result.Cell(row, "data_type");
			if (!type_text) {
				continue;
			}
			ListedColumn column;
			column.column = {name, *type_text, DatabricksTypes::Parse(*type_text)};
			column.comment = result.Cell(row, "comment").value_or(string());
			columns.push_back(std::move(column));
		}
	} catch (const InterruptException &) {
		throw;
	} catch (const std::exception &) {
		return {};
	}
	return columns;
}

} // namespace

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
		vector<ListedColumn> listed;
		auto complete = true;
		for (; row < result.rows.size() && result.Cell(row, "table_name") == table_name; row++) {
			auto column_name = result.Cell(row, "column_name");
			auto type_text = result.Cell(row, "full_data_type");
			if (!column_name || !type_text) {
				complete = false;
				continue;
			}
			ListedColumn column;
			column.column = {*column_name, *type_text, DatabricksTypes::Parse(*type_text)};
			column.comment = result.Cell(row, "column_comment").value_or(string());
			column.nullable = result.Cell(row, "is_nullable") != string("NO");
			listed.push_back(std::move(column));
		}
		if (!complete) {
			auto described = DescribeColumns(context, dbx_catalog, schema_name, table_name);
			if (!described.empty()) {
				listed = std::move(described);
			}
		}
		vector<DatabricksColumn> columns;
		string column_collision;
		for (auto &column : listed) {
			auto &column_name = column.column.name;
			Identifier identifier(column_name);
			if (info.columns.ColumnExists(identifier)) {
				auto &previous = info.columns.GetColumn(identifier).Name().GetIdentifierName();
				column_collision = "\"" + previous + "\" and \"" + column_name + "\"";
				continue;
			}
			ColumnDefinition definition(identifier, column.column.type);
			if (!column.comment.empty()) {
				definition.SetComment(Value(column.comment));
			}
			if (!column.nullable) {
				info.constraints.push_back(make_uniq<NotNullConstraint>(LogicalIndex(columns.size())));
			}
			info.columns.AddColumn(std::move(definition));
			columns.push_back(std::move(column.column));
		}
		entries.push_back(make_shared_ptr<DatabricksTableEntry>(catalog, schema, info, std::move(columns),
		                                                        std::move(column_collision)));
	}
	return entries;
}

} // namespace duckdb
