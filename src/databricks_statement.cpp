#include "databricks_statement.hpp"

#include "databricks_json.hpp"
#include "databricks_utils.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"

#include <algorithm>
#include <chrono>
#include <thread>

namespace duckdb {

namespace {

bool LinkExpired(const DatabricksChunkLink &link) {
	Value expiration(link.expiration);
	return expiration.DefaultTryCastAs(LogicalType::TIMESTAMP_TZ) &&
	       expiration.GetValue<timestamp_t>() <= Timestamp::GetCurrentTimestamp();
}

vector<DatabricksChunkLink> LinksForChunk(const DatabricksStatementResult &result, idx_t chunk_index) {
	vector<DatabricksChunkLink> links;
	for (auto &link : result.links) {
		if (link.chunk_index == chunk_index) {
			links.push_back(link);
		}
	}
	return links;
}

//! Appends the rows or links of a ResultData object
void AppendResultData(const nlohmann::json &data, DatabricksStatementResult &result) {
	for (auto &link : DatabricksJsonMember(data, "external_links")) {
		DatabricksChunkLink parsed;
		parsed.chunk_index = DatabricksJsonIndex(link, "chunk_index");
		parsed.url = DatabricksJsonString(link, "external_link");
		parsed.expiration = DatabricksJsonString(link, "expiration");
		for (auto &header : DatabricksJsonMember(link, "http_headers").items()) {
			if (header.value().is_string()) {
				parsed.headers.push_back(header.key() + ": " + header.value().get<string>());
			}
		}
		result.links.push_back(std::move(parsed));
	}
	for (auto &row : DatabricksJsonMember(data, "data_array")) {
		vector<std::optional<string>> cells;
		for (auto &cell : row) {
			if (cell.is_null()) {
				cells.emplace_back();
			} else {
				cells.emplace_back(cell.is_string() ? cell.get<string>() : cell.dump());
			}
		}
		result.rows.push_back(std::move(cells));
	}
}

nlohmann::json ParseJson(const string &step, const DatabricksHttpResponse &response) {
	auto parsed = nlohmann::json::parse(response.body, nullptr, false);
	if (parsed.is_discarded()) {
		throw IOException("Databricks transport error during %s: response was not JSON", step);
	}
	return parsed;
}

} // namespace

std::optional<string> DatabricksStatementResult::Cell(idx_t row, const string &column) const {
	for (idx_t i = 0; i < columns.size(); i++) {
		if (StringUtil::CIEquals(columns[i].name, column)) {
			return rows[row][i];
		}
	}
	throw InternalException("Databricks result has no column \"%s\"", column);
}

DatabricksSession::DatabricksSession(DatabricksConfig config_p) : config(std::move(config_p)), auth(config) {
}

string DatabricksSession::StatementUrl(const string &statement_id) const {
	return config.base_url + "/api/2.0/sql/statements/" + statement_id;
}

DatabricksHttpResponse DatabricksSession::SendAuthorized(ClientContext &context, DatabricksHttpRequest request) {
	request.headers = {"Content-Type: application/json", auth.AuthorizationHeader(context)};
	auto response = DatabricksHttp::Send(context, request);
	if (response.status == 401 && auth.Invalidate()) {
		request.headers.back() = auth.AuthorizationHeader(context);
		response = DatabricksHttp::Send(context, request);
	}
	if (!response.Ok()) {
		DatabricksHttp::ThrowApiError(response, request.step + " failed");
	}
	return response;
}

void DatabricksSession::Cancel(ClientContext &context, const string &statement_id) {
	DatabricksHttpRequest request;
	request.step = "cancel";
	request.method = "POST";
	request.url = StatementUrl(statement_id) + "/cancel";
	request.body = "{}";
	request.allow_interrupt = false;
	try {
		SendAuthorized(context, std::move(request));
	} catch (const std::exception &) {
		// The caller already throws the reason for canceling
	}
}

DatabricksStatementResult DatabricksSession::Execute(ClientContext &context, DatabricksStatementMode mode,
                                                     const string &sql, const string &schema,
                                                     const vector<DatabricksParameter> &parameters) {
	auto small = mode == DatabricksStatementMode::SMALL;
	nlohmann::json payload = {{"warehouse_id", config.warehouse_id},
	                          {"catalog", config.catalog},
	                          {"schema", schema},
	                          {"statement", sql},
	                          {"wait_timeout", "10s"},
	                          {"on_wait_timeout", "CONTINUE"},
	                          {"disposition", small ? "INLINE" : "EXTERNAL_LINKS"},
	                          {"format", small ? "JSON_ARRAY" : "ARROW_STREAM"}};
	for (auto &parameter : parameters) {
		payload["parameters"].push_back({{"name", parameter.name}, {"value", parameter.value}, {"type", "STRING"}});
	}
	DatabricksHttpRequest submit;
	submit.step = "submit";
	submit.method = "POST";
	submit.url = config.base_url + "/api/2.0/sql/statements";
	submit.body = payload.dump();
	// The API has no way to recognize a statement it already received
	submit.idempotent = false;
	auto response = SendAuthorized(context, std::move(submit));
	auto statement = ParseJson("submit", response);

	DatabricksStatementResult result;
	result.statement_id = DatabricksJsonString(statement, "statement_id");
	if (DatabricksSetting<bool>(context, "dbx_debug_show_queries")) {
		Printer::Print(StringUtil::Format("databricks statement %s: %s", result.statement_id, sql));
	}

	auto statement_state = [&]() {
		return DatabricksJsonString(DatabricksJsonMember(statement, "status"), "state");
	};
	auto timeout_ms = DatabricksSetting<idx_t>(context, "dbx_statement_timeout_ms");
	auto started = std::chrono::steady_clock::now();
	idx_t delay_ms = 100;
	auto state = statement_state();
	try {
		while (state == "PENDING" || state == "RUNNING") {
			auto waited = std::chrono::steady_clock::now() - started;
			if (timeout_ms > 0 && waited >= std::chrono::milliseconds(timeout_ms)) {
				Cancel(context, result.statement_id);
				throw IOException("Databricks statement timed out after %llu ms and was canceled", timeout_ms);
			}
			DatabricksHttp::Sleep(context, delay_ms);
			delay_ms = std::min<idx_t>(delay_ms * 2, 2000);
			DatabricksHttpRequest poll;
			poll.step = "poll";
			poll.method = "GET";
			poll.url = StatementUrl(result.statement_id);
			response = SendAuthorized(context, std::move(poll));
			statement = ParseJson("poll", response);
			state = statement_state();
		}
	} catch (const InterruptException &) {
		Cancel(context, result.statement_id);
		throw;
	}
	if (state != "SUCCEEDED") {
		DatabricksHttp::ThrowApiError(response, "statement did not succeed: " + state);
	}

	auto &manifest = DatabricksJsonMember(statement, "manifest");
	result.total_chunk_count = DatabricksJsonIndex(manifest, "total_chunk_count");
	for (auto &column : DatabricksJsonMember(DatabricksJsonMember(manifest, "schema"), "columns")) {
		result.columns.push_back(
		    {DatabricksJsonString(column, "name"),
		     DatabricksJsonString(column, "type_text", DatabricksJsonString(column, "type_name"))});
	}
	AppendResultData(DatabricksJsonMember(statement, "result"), result);
	if (small) {
		for (idx_t chunk_index = 1; chunk_index < result.total_chunk_count; chunk_index++) {
			FetchChunk(context, chunk_index, result);
		}
	}
	return result;
}

void DatabricksSession::FetchChunk(ClientContext &context, idx_t chunk_index, DatabricksStatementResult &result) {
	DatabricksHttpRequest request;
	request.step = "chunk download";
	request.method = "GET";
	request.url = StatementUrl(result.statement_id) + "/result/chunks/" + to_string(chunk_index);
	auto response = SendAuthorized(context, request);
	AppendResultData(ParseJson(request.step, response), result);
}

vector<string> DatabricksSession::DownloadChunk(ClientContext &context, const DatabricksStatementResult &result,
                                                idx_t chunk_index) {
	auto links = LinksForChunk(result, chunk_index);
	auto usable = !links.empty() && std::none_of(links.begin(), links.end(), LinkExpired);
	// A link can still be rejected, for example when it expires during the download. Fetch new ones once.
	for (auto refreshed = false;; refreshed = true) {
		if (refreshed || !usable) {
			DatabricksStatementResult chunk;
			chunk.statement_id = result.statement_id;
			FetchChunk(context, chunk_index, chunk);
			links = LinksForChunk(chunk, chunk_index);
			if (links.empty()) {
				throw IOException("Databricks transport error during chunk download: chunk %llu has no links",
				                  chunk_index);
			}
		}
		vector<string> payloads;
		for (auto &link : links) {
			DatabricksHttpRequest request;
			request.step = "chunk download";
			request.method = "GET";
			request.url = link.url;
			request.headers = link.headers;
			request.https_only = StringUtil::StartsWith(config.base_url, "https://");
			auto response = DatabricksHttp::Send(context, request);
			if (response.status == 403 && !refreshed) {
				break;
			}
			if (!response.Ok()) {
				throw IOException("Databricks transport error during chunk download: HTTP %lld for %s", response.status,
				                  DatabricksRedactUrl(link.url));
			}
			payloads.push_back(std::move(response.body));
		}
		if (payloads.size() == links.size()) {
			return payloads;
		}
	}
}

} // namespace duckdb
