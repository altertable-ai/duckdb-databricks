#include "databricks_secrets.hpp"

#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

namespace duckdb {

namespace {

struct SecretOption {
	const char *name;
	string DatabricksConfig::*member;
};

constexpr SecretOption SECRET_OPTIONS[] = {{"host", &DatabricksConfig::base_url},
                                           {"warehouse_id", &DatabricksConfig::warehouse_id},
                                           {"token", &DatabricksConfig::token},
                                           {"client_id", &DatabricksConfig::client_id},
                                           {"client_secret", &DatabricksConfig::client_secret},
                                           {"catalog", &DatabricksConfig::catalog}};

DatabricksConfig ToConfig(const KeyValueSecret &secret) {
	DatabricksConfig config;
	for (auto &option : SECRET_OPTIONS) {
		auto value = secret.TryGetValue(option.name);
		if (!value.IsNull()) {
			config.*option.member = value.ToString();
		}
	}
	config.SetHost(config.base_url);
	return config;
}

unique_ptr<BaseSecret> CreateSecret(ClientContext &, CreateSecretInput &input) {
	auto result = make_uniq<KeyValueSecret>(vector<string>(), DatabricksSecrets::TYPE_NAME, "config", input.name);
	for (auto &option : input.options) {
		result->secret_map[Identifier(StringUtil::Lower(option.first))] = option.second.ToString();
	}
	result->redact_keys = {"token", "client_secret"};
	ToConfig(*result).ValidateAuth();
	return std::move(result);
}

} // namespace

SecretType DatabricksSecrets::CreateType() {
	SecretType secret_type;
	secret_type.name = TYPE_NAME;
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";
	return secret_type;
}

CreateSecretFunction DatabricksSecrets::CreateFunction() {
	CreateSecretFunction function = {TYPE_NAME, "config", CreateSecret};
	for (auto &option : SECRET_OPTIONS) {
		function.named_parameters[option.name] = LogicalType::VARCHAR;
	}
	return function;
}

DatabricksConfig DatabricksSecrets::Load(ClientContext &context, const string &secret_name) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	auto name = secret_name.empty() ? string(DEFAULT_SECRET_NAME) : secret_name;
	auto entry = SecretManager::Get(context).GetSecretByName(transaction, name);
	if (!entry) {
		if (!secret_name.empty()) {
			throw BinderException("Secret with name \"%s\" not found", secret_name);
		}
		return DatabricksConfig();
	}
	if (entry->secret->GetType() != TYPE_NAME) {
		throw BinderException("Secret \"%s\" is not a Databricks secret (it has type \"%s\")", name,
		                      entry->secret->GetType().GetIdentifierName());
	}
	return ToConfig(dynamic_cast<const KeyValueSecret &>(*entry->secret));
}

} // namespace duckdb
