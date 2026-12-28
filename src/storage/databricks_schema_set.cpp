#include "storage/databricks_schema_set.hpp"

#include "databricks_utils.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "storage/databricks_catalog.hpp"
#include "storage/databricks_schema_entry.hpp"

namespace duckdb {

vector<shared_ptr<CatalogEntry>> DatabricksSchemaSet::LoadEntries(ClientContext &context) {
	auto &dbx_catalog = catalog.Cast<DatabricksCatalog>();
	auto result = dbx_catalog.GetSession()->Execute(context, DatabricksStatementMode::SMALL,
	                                                "SELECT schema_name, comment FROM " +
	                                                    DatabricksQuoteIdentifier(dbx_catalog.GetConfig().catalog) +
	                                                    ".information_schema.schemata",
	                                                dbx_catalog.DefaultSchemaName());
	auto &attached_schema = dbx_catalog.GetAttachedSchema();
	vector<shared_ptr<CatalogEntry>> entries;
	for (idx_t row = 0; row < result.rows.size(); row++) {
		Identifier name(result.Cell(row, "schema_name").value_or(string()));
		if (name == "information_schema" || (!attached_schema.empty() && name != attached_schema)) {
			continue;
		}
		CreateSchemaInfo info;
		info.SetQualifiedName(QualifiedName({name}, Identifier()));
		info.internal = false;
		auto comment = result.Cell(row, "comment");
		if (comment && !comment->empty()) {
			info.comment = Value(*comment);
		}
		entries.push_back(make_shared_ptr<DatabricksSchemaEntry>(catalog, info));
	}
	return entries;
}

} // namespace duckdb
