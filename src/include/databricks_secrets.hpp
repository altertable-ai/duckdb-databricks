#pragma once

#include "databricks_config.hpp"
#include "duckdb/main/secret/secret.hpp"

namespace duckdb {

class DatabricksSecrets {
public:
	static constexpr const char *TYPE_NAME = "databricks";
	static constexpr const char *DEFAULT_SECRET_NAME = "__default_databricks";

	static SecretType CreateType();
	static CreateSecretFunction CreateFunction();
	//! The options of the named secret. An empty name means the default secret, which may be missing.
	static DatabricksConfig Load(ClientContext &context, const string &secret_name);
};

} // namespace duckdb
