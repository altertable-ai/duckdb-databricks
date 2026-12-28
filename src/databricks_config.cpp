#include "databricks_config.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

void DatabricksConfig::SetHost(string host) {
	StringUtil::Trim(host);
	string scheme = "https://";
	auto scheme_end = host.find("://");
	if (scheme_end != string::npos) {
		scheme = StringUtil::Lower(host.substr(0, scheme_end + 3));
		host = host.substr(scheme_end + 3);
	}
	if (scheme != "https://" && scheme != "http://") {
		throw InvalidInputException("HOST must be a hostname or an https:// URL");
	}
	host = host.substr(0, host.find('/'));
	if (host.empty()) {
		throw InvalidInputException("HOST is required");
	}
	base_url = scheme + host;
}

void DatabricksConfig::ValidateAuth() const {
	if (base_url.empty()) {
		throw InvalidInputException("HOST is required");
	}
	if (!token.empty()) {
		if (!client_id.empty() || !client_secret.empty()) {
			throw InvalidInputException("TOKEN cannot be combined with CLIENT_ID");
		}
		return;
	}
	if (client_id.empty() && client_secret.empty()) {
		throw InvalidInputException("Specify TOKEN, or CLIENT_ID and CLIENT_SECRET");
	}
	if (client_id.empty() || client_secret.empty()) {
		throw InvalidInputException("CLIENT_ID and CLIENT_SECRET must both be set");
	}
}

void DatabricksConfig::ValidateAttach() const {
	ValidateAuth();
	if (warehouse_id.empty()) {
		throw BinderException("WAREHOUSE_ID is required on the secret or on ATTACH");
	}
	if (catalog.empty()) {
		throw BinderException("ATTACH requires a catalog name, or CATALOG on the secret");
	}
}

} // namespace duckdb
