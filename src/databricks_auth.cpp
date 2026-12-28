#include "databricks_auth.hpp"

#include "databricks_http.hpp"
#include "databricks_json.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/types/string_type.hpp"

namespace duckdb {

DatabricksAuth::DatabricksAuth(const DatabricksConfig &config) : config(config) {
}

bool DatabricksAuth::Invalidate() {
	if (!config.token.empty()) {
		return false;
	}
	lock_guard<mutex> guard(lock);
	expires_at = {};
	return true;
}

void DatabricksAuth::Refresh(ClientContext &context) {
	DatabricksHttpRequest request;
	request.step = "auth";
	request.method = "POST";
	request.url = config.base_url + "/oidc/v1/token";
	request.headers = {"Content-Type: application/x-www-form-urlencoded",
	                   "Authorization: Basic " +
	                       Blob::ToBase64(string_t(config.client_id + ":" + config.client_secret))};
	request.body = "grant_type=client_credentials&scope=all-apis";
	auto response = DatabricksHttp::Send(context, request);
	if (!response.Ok()) {
		DatabricksHttp::ThrowApiError(response, "token request failed");
	}
	auto parsed = nlohmann::json::parse(response.body, nullptr, false);
	access_token = DatabricksJsonString(parsed, "access_token");
	if (access_token.empty()) {
		throw IOException("Databricks transport error during auth: token response has no access_token");
	}
	expires_at =
	    std::chrono::steady_clock::now() + std::chrono::seconds(DatabricksJsonIndex(parsed, "expires_in", 3600));
}

string DatabricksAuth::AuthorizationHeader(ClientContext &context) {
	if (!config.token.empty()) {
		return "Authorization: Bearer " + config.token;
	}
	lock_guard<mutex> guard(lock);
	if (std::chrono::steady_clock::now() + std::chrono::seconds(60) >= expires_at) {
		Refresh(context);
	}
	return "Authorization: Bearer " + access_token;
}

} // namespace duckdb
