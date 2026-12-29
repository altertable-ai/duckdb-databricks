#include "databricks_read_statement.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/typedefs.hpp"

#include <algorithm>
#include <cstring>
#include <iterator>

namespace duckdb {

namespace {

constexpr const char *READ_KEYWORDS[] = {"SELECT", "WITH",     "FROM", "VALUES",  "TABLE",
                                         "SHOW",   "DESCRIBE", "DESC", "EXPLAIN", "LIST"};
//! These can follow WITH ... or FROM ... in a statement that writes
constexpr const char *WRITE_KEYWORDS[] = {"INSERT", "UPDATE", "DELETE", "MERGE"};

template <size_t N>
bool IsOneOf(const char *const (&keywords)[N], const string &word) {
	return std::any_of(std::begin(keywords), std::end(keywords),
	                   [&](const char *keyword) { return StringUtil::CIEquals(word, keyword); });
}

bool IsWordCharacter(char ch) {
	return StringUtil::CharacterIsAlphaNumeric(ch) || ch == '_';
}

//! The position after the quoted text that starts at pos, or npos when it does not end. A doubled quote reads as two
//! quoted texts in a row, which ends at the same place.
idx_t SkipQuoted(const string &sql, idx_t pos, bool backslash_escapes) {
	auto quote = sql[pos++];
	while (pos < sql.size() && sql[pos] != quote) {
		pos += backslash_escapes && sql[pos] == '\\' ? 2 : 1;
	}
	return pos < sql.size() ? pos + 1 : string::npos;
}

//! The position after the comment that starts at pos, or npos when it is not certain where it ends
idx_t SkipComment(const string &sql, idx_t pos) {
	if (sql[pos] == '-') {
		auto end = sql.find_first_of("\r\n", pos);
		if (end == string::npos) {
			return sql.size();
		}
		// A backslash continues the comment on the next line
		return sql[end - 1] == '\\' ? string::npos : end;
	}
	auto end = sql.find("*/", pos + 2);
	// Comments nest
	if (end == string::npos || sql.find("/*", pos + 2) < end) {
		return string::npos;
	}
	return end + 2;
}

} // namespace

// This follows the lexer of Spark SQL. Text that Databricks could split differently is rejected, because a write could
// hide in the difference.
bool DatabricksIsReadStatement(const string &sql) {
	auto found_statement = false;
	auto statement_ended = false;
	auto in_hint = false;
	idx_t pos = 0;
	auto at = [&](const char *token) {
		return sql.compare(pos, strlen(token), token) == 0;
	};
	while (pos < sql.size()) {
		auto ch = sql[pos];
		if (at("/*+")) {
			// Hints are not comments: a quote in a hint starts a string
			in_hint = true;
			pos += 3;
		} else if (in_hint && at("*/")) {
			in_hint = false;
			pos += 2;
		} else if (at("--") || at("/*")) {
			pos = SkipComment(sql, pos);
		} else if (ch == '\'' || ch == '"') {
			pos = SkipQuoted(sql, pos, true);
		} else if (ch == '`') {
			pos = SkipQuoted(sql, pos, false);
		} else if (IsWordCharacter(ch)) {
			auto start = pos;
			while (pos < sql.size() && IsWordCharacter(sql[pos])) {
				pos++;
			}
			auto word = sql.substr(start, pos - start);
			if (StringUtil::CIEquals(word, "r") && (at("'") || at("\""))) {
				// Raw string
				pos = SkipQuoted(sql, pos, false);
			} else if (!in_hint) {
				if (statement_ended || IsOneOf(WRITE_KEYWORDS, word)) {
					return false;
				}
				if (!found_statement && !IsOneOf(READ_KEYWORDS, word)) {
					return false;
				}
				found_statement = true;
			}
		} else if (static_cast<unsigned char>(ch) >= 0x80 || ch == '$' || at("://")) {
			// Unicode spaces, dollar-quoted strings, and paths, in which -- is not a comment
			return false;
		} else {
			statement_ended = statement_ended || ch == ';';
			pos++;
		}
		if (pos == string::npos) {
			return false;
		}
	}
	return found_statement && !in_hint;
}

} // namespace duckdb
