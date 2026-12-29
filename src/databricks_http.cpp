#include "databricks_http.hpp"

#include "databricks_address.hpp"
#include "databricks_json.hpp"
#include "databricks_utils.hpp"
#include "duckdb/common/exception.hpp"

#include <algorithm>
#include <chrono>
#include <curl/curl.h>
#include <mutex>
#include <random>
#include <thread>

namespace duckdb {

namespace {

//! Each thread has a handle that pools the connections to every host it talks to. Requests that may only use public
//! addresses have their own, because the address of a pooled connection is not checked again.
CURL *ThreadHandle(bool public_addresses_only) {
	struct EasyHandle {
		EasyHandle() {
			static std::once_flag once;
			std::call_once(once, [] { curl_global_init(CURL_GLOBAL_DEFAULT); });
			easy = curl_easy_init();
		}
		~EasyHandle() {
			curl_easy_cleanup(easy);
		}
		CURL *easy;
	};
	thread_local EasyHandle handles[2];
	auto &handle = handles[public_addresses_only ? 1 : 0];
	if (!handle.easy) {
		throw IOException("Databricks transport error during init: curl_easy_init failed");
	}
	curl_easy_reset(handle.easy);
	return handle.easy;
}

size_t WriteBody(char *ptr, size_t size, size_t nmemb, void *userdata) {
	static_cast<string *>(userdata)->append(ptr, size * nmemb);
	return size * nmemb;
}

int AbortWhenInterrupted(void *clientp, curl_off_t, curl_off_t, curl_off_t, curl_off_t) {
	try {
		static_cast<ClientContext *>(clientp)->BlockingInterruptCheck();
		return 0;
	} catch (const InterruptException &) {
		return 1;
	}
}

//! curl calls this with the address it is about to connect to, so a DNS name cannot hide where it leads
curl_socket_t OpenPublicSocket(void *refused, curlsocktype, curl_sockaddr *address) {
	if (!DatabricksIsPublicAddress(address->addr)) {
		*static_cast<bool *>(refused) = true;
		return CURL_SOCKET_BAD;
	}
	return socket(address->family, address->socktype, address->protocol);
}

bool ShouldRetry(CURLcode code, bool idempotent) {
	switch (code) {
	case CURLE_COULDNT_RESOLVE_HOST:
	case CURLE_COULDNT_CONNECT:
		return true;
	case CURLE_OPERATION_TIMEDOUT:
	case CURLE_RECV_ERROR:
	case CURLE_SEND_ERROR:
	case CURLE_GOT_NOTHING:
	case CURLE_PARTIAL_FILE:
	case CURLE_WEIRD_SERVER_REPLY:
		// The server may have acted on the request before the connection failed
		return idempotent;
	default:
		return false;
	}
}

//! Doubles from 100 ms to 2 s, plus up to half of that as jitter. A Retry-After header wins, up to 30 s.
idx_t BackoffMs(CURL *easy, idx_t attempt) {
	curl_off_t retry_after = 0;
	curl_easy_getinfo(easy, CURLINFO_RETRY_AFTER, &retry_after);
	if (retry_after > 0) {
		return std::min<idx_t>(static_cast<idx_t>(retry_after), 30) * 1000;
	}
	auto delay = std::min<idx_t>(idx_t(100) << std::min<idx_t>(attempt, 5), 2000);
	thread_local std::mt19937 rng {std::random_device {}()};
	return delay + std::uniform_int_distribution<idx_t>(0, delay / 2)(rng);
}

} // namespace

void DatabricksHttp::Sleep(ClientContext &context, idx_t delay_ms, bool allow_interrupt) {
	auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(delay_ms);
	while (std::chrono::steady_clock::now() < until) {
		if (allow_interrupt) {
			context.BlockingInterruptCheck();
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(std::min<idx_t>(delay_ms, 50)));
	}
}

DatabricksHttpResponse DatabricksHttp::Send(ClientContext &context, const DatabricksHttpRequest &request) {
	auto retries = DatabricksSetting<idx_t>(context, "dbx_http_retries");
	auto timeout_ms = DatabricksSetting<idx_t>(context, "dbx_http_timeout_ms");
	auto ca_cert = DatabricksSetting<string>(context, "dbx_ca_cert");
	auto public_addresses_only = DatabricksSetting<bool>(context, "dbx_public_addresses_only");
	for (idx_t attempt = 0;; attempt++) {
		if (request.allow_interrupt) {
			context.BlockingInterruptCheck();
		}
		auto *easy = ThreadHandle(public_addresses_only);
		DatabricksHttpResponse response;
		curl_easy_setopt(easy, CURLOPT_URL, request.url.c_str());
		curl_easy_setopt(easy, CURLOPT_CUSTOMREQUEST, request.method.c_str());
		curl_easy_setopt(easy, CURLOPT_WRITEFUNCTION, WriteBody);
		curl_easy_setopt(easy, CURLOPT_WRITEDATA, &response.body);
		curl_easy_setopt(easy, CURLOPT_TIMEOUT_MS, static_cast<long>(timeout_ms));
		curl_easy_setopt(easy, CURLOPT_NOSIGNAL, 1L);
		curl_easy_setopt(easy, CURLOPT_TCP_KEEPALIVE, 1L);
		// The server chooses redirect targets and chunk links, so neither may reach other protocols or services
		curl_easy_setopt(easy, CURLOPT_FOLLOWLOCATION, 0L);
		if (curl_easy_setopt(easy, CURLOPT_PROTOCOLS_STR, request.https_only ? "https" : "http,https") != CURLE_OK) {
			throw IOException("Databricks transport error during %s: curl cannot restrict protocols", request.step);
		}
		auto refused = false;
		if (public_addresses_only) {
			curl_easy_setopt(easy, CURLOPT_OPENSOCKETFUNCTION, OpenPublicSocket);
			curl_easy_setopt(easy, CURLOPT_OPENSOCKETDATA, &refused);
			// A proxy from the environment would connect in our place, to an address we do not see
			curl_easy_setopt(easy, CURLOPT_PROXY, "");
		}
		curl_easy_setopt(easy, CURLOPT_HTTP_VERSION, CURL_HTTP_VERSION_2TLS);
		curl_easy_setopt(easy, CURLOPT_ACCEPT_ENCODING, "");
		// curl silently resends any request when a reused connection turns out to be closed
		curl_easy_setopt(easy, CURLOPT_FRESH_CONNECT, request.idempotent ? 0L : 1L);
		curl_easy_setopt(easy, CURLOPT_USERAGENT, "duckdb-databricks");
		if (request.allow_interrupt) {
			curl_easy_setopt(easy, CURLOPT_NOPROGRESS, 0L);
			curl_easy_setopt(easy, CURLOPT_XFERINFOFUNCTION, AbortWhenInterrupted);
			curl_easy_setopt(easy, CURLOPT_XFERINFODATA, &context);
		}
		if (!ca_cert.empty() && ca_cert != "system") {
			curl_easy_setopt(easy, CURLOPT_CAINFO, ca_cert.c_str());
		}
		if (request.method == "POST") {
			curl_easy_setopt(easy, CURLOPT_POSTFIELDS, request.body.c_str());
			curl_easy_setopt(easy, CURLOPT_POSTFIELDSIZE_LARGE, static_cast<curl_off_t>(request.body.size()));
		}
		std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)> headers(nullptr, curl_slist_free_all);
		for (auto &header : request.headers) {
			if (header.find_first_of("\r\n") != string::npos) {
				throw IOException("Databricks transport error during %s: a request header contains a line break",
				                  request.step);
			}
			headers.reset(curl_slist_append(headers.release(), header.c_str()));
		}
		curl_easy_setopt(easy, CURLOPT_HTTPHEADER, headers.get());

		auto code = curl_easy_perform(easy);
		if (code == CURLE_ABORTED_BY_CALLBACK) {
			context.BlockingInterruptCheck();
			throw InterruptException();
		}
		if (code != CURLE_OK && refused) {
			throw IOException("Databricks transport error during %s: the server does not have a public address",
			                  request.step);
		}
		bool retry;
		if (code == CURLE_OK) {
			long status = 0; // NOLINT(google-runtime-int) curl writes a long
			curl_easy_getinfo(easy, CURLINFO_RESPONSE_CODE, &status);
			response.status = status;
			retry = status == 429 || status == 503;
		} else {
			retry = ShouldRetry(code, request.idempotent);
		}
		if (retry && attempt < retries) {
			Sleep(context, BackoffMs(easy, attempt), request.allow_interrupt);
			continue;
		}
		if (code != CURLE_OK) {
			throw IOException("Databricks transport error during %s: %s", request.step, curl_easy_strerror(code));
		}
		return response;
	}
}

void DatabricksHttp::ThrowApiError(const DatabricksHttpResponse &response, const string &fallback) {
	auto parsed = nlohmann::json::parse(response.body, nullptr, false);
	// A failed request has the error at the top level, a failed statement has it under status
	auto &statement_error = DatabricksJsonMember(DatabricksJsonMember(parsed, "status"), "error");
	auto &error = statement_error.is_null() ? parsed : statement_error;
	throw IOException("Databricks error %s: %s (HTTP %lld)", DatabricksJsonString(error, "error_code", "HTTP"),
	                  DatabricksJsonString(error, "message", fallback), response.status);
}

} // namespace duckdb
