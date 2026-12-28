#pragma once

#include "databricks_config.hpp"
#include "duckdb/common/mutex.hpp"

#include <chrono>

namespace duckdb {
class ClientContext;

class DatabricksAuth {
public:
	//! config must outlive this object
	explicit DatabricksAuth(const DatabricksConfig &config);

	//! "Authorization: Bearer ..." header line. A service principal's token is fetched on first use and again
	//! within 60 seconds of its expiry.
	string AuthorizationHeader(ClientContext &context);
	//! Forgets a token the server rejected. Returns false when there is no way to get another one.
	bool Invalidate();

private:
	void Refresh(ClientContext &context);

	const DatabricksConfig &config;
	mutex lock;
	string access_token;
	//! Holds the epoch while there is no token
	std::chrono::steady_clock::time_point expires_at;
};

} // namespace duckdb
