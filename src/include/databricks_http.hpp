#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
class ClientContext;

struct DatabricksHttpRequest {
	//! Named in errors: auth, submit, poll, chunk download, or cancel
	string step;
	string method;
	string url;
	//! "Name: value" lines
	vector<string> headers;
	string body;
	//! False when sending the request twice could apply it twice. It is then only sent again when the server
	//! cannot have acted on it.
	bool idempotent = true;
	bool allow_interrupt = true;
	//! Refuse http:// URLs. No other scheme than http and https is ever allowed.
	bool https_only = false;
};

struct DatabricksHttpResponse {
	int64_t status = 0;
	string body;

	bool Ok() const {
		return status >= 200 && status < 300;
	}
};

struct DatabricksHttp {
	//! Retries 429, 503, and transport failures. Throws when no response arrives. Returns redirects without following
	//! them.
	static DatabricksHttpResponse Send(ClientContext &context, const DatabricksHttpRequest &request);
	//! Throws InterruptException when the query is canceled meanwhile, unless allow_interrupt is false
	static void Sleep(ClientContext &context, idx_t delay_ms, bool allow_interrupt = true);
	//! Throws the error code and message in a Databricks error body, or fallback when it has none
	[[noreturn]] static void ThrowApiError(const DatabricksHttpResponse &response, const string &fallback);
};

} // namespace duckdb
