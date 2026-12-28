#pragma once

#include "duckdb/common/string.hpp"

namespace duckdb {

struct DatabricksConfig {
	//! scheme://host, without a trailing slash
	string base_url;
	string warehouse_id;
	string catalog;
	string token;
	string client_id;
	string client_secret;

	//! Accepts a hostname or a workspace URL. The scheme defaults to https, and any path is dropped.
	void SetHost(string host);
	void ValidateAuth() const;
	void ValidateAttach() const;
};

} // namespace duckdb
