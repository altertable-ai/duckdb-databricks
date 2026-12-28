#pragma once

#include "databricks_auth.hpp"
#include "databricks_config.hpp"
#include "databricks_http.hpp"

#include <optional>

namespace duckdb {

//! SMALL returns text rows with the response. SCAN returns links to Arrow streams, for DownloadChunk().
enum class DatabricksStatementMode : uint8_t { SMALL, SCAN };

struct DatabricksParameter {
	string name;
	string value;
};

//! Presigned download of one part of a result chunk
struct DatabricksChunkLink {
	idx_t chunk_index;
	string url;
	string expiration;
	//! "Name: value" lines the download must send
	vector<string> headers;
};

struct DatabricksResultColumn {
	string name;
	string type_text;
};

struct DatabricksStatementResult {
	string statement_id;
	vector<DatabricksResultColumn> columns;
	idx_t total_chunk_count = 0;
	//! Every row in SMALL mode. NULL cells are nullopt
	vector<vector<std::optional<string>>> rows;
	//! In SCAN mode, links for the chunks the response described, usually only the first
	vector<DatabricksChunkLink> links;

	std::optional<string> Cell(idx_t row, const string &column) const;
};

//! Runs statements on one warehouse. Safe to use from several threads.
class DatabricksSession {
public:
	explicit DatabricksSession(DatabricksConfig config);

	const DatabricksConfig &Config() const {
		return config;
	}

	//! Waits for the statement to finish. Cancels it on an interrupt or on dbx_statement_timeout_ms.
	DatabricksStatementResult Execute(ClientContext &context, DatabricksStatementMode mode, const string &sql,
	                                  const string &schema, const vector<DatabricksParameter> &parameters = {});
	//! Arrow streams of one SCAN chunk. Replaces a missing, expired, or rejected link.
	vector<string> DownloadChunk(ClientContext &context, const DatabricksStatementResult &result, idx_t chunk_index);

private:
	DatabricksHttpResponse SendAuthorized(ClientContext &context, DatabricksHttpRequest request);
	//! One chunk of a finished statement, as described by the API's ResultData object
	void FetchChunk(ClientContext &context, idx_t chunk_index, DatabricksStatementResult &result);
	void Cancel(ClientContext &context, const string &statement_id);
	string StatementUrl(const string &statement_id) const;

	const DatabricksConfig config;
	DatabricksAuth auth;
};

} // namespace duckdb
