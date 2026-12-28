#pragma once

#include "storage/databricks_catalog_set.hpp"

namespace duckdb {
class SchemaCatalogEntry;

class DatabricksTableSet : public DatabricksCatalogSet {
public:
	DatabricksTableSet(SchemaCatalogEntry &schema, Catalog &catalog);

protected:
	vector<shared_ptr<CatalogEntry>> LoadEntries(ClientContext &context) override;

private:
	SchemaCatalogEntry &schema;
};

} // namespace duckdb
