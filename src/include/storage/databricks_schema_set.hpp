#pragma once

#include "storage/databricks_catalog_set.hpp"

namespace duckdb {

class DatabricksSchemaSet : public DatabricksCatalogSet {
public:
	using DatabricksCatalogSet::DatabricksCatalogSet;

protected:
	vector<shared_ptr<CatalogEntry>> LoadEntries(ClientContext &context) override;
};

} // namespace duckdb
