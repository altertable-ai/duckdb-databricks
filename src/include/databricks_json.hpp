#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"

#include "nlohmann/json.hpp"

namespace duckdb {

//! The member called key, or JSON null when parent is not an object or has no such member
inline const nlohmann::json &DatabricksJsonMember(const nlohmann::json &parent, const char *key) {
	static const nlohmann::json MISSING;
	auto member = parent.find(key);
	return member == parent.end() ? MISSING : *member;
}

inline string DatabricksJsonString(const nlohmann::json &parent, const char *key, const string &fallback = string()) {
	auto &member = DatabricksJsonMember(parent, key);
	return member.is_string() ? member.get<string>() : fallback;
}

inline idx_t DatabricksJsonIndex(const nlohmann::json &parent, const char *key, idx_t fallback = 0) {
	auto &member = DatabricksJsonMember(parent, key);
	return member.is_number_unsigned() ? member.get<idx_t>() : fallback;
}

} // namespace duckdb
