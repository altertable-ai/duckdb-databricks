#pragma once

#include "duckdb/common/identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"

namespace duckdb {

inline string DatabricksQuoteIdentifier(const string &name) {
	return "`" + StringUtil::Replace(name, "`", "``") + "`";
}

inline string DatabricksQuoteIdentifier(const Identifier &name) {
	return DatabricksQuoteIdentifier(name.GetIdentifierName());
}

//! Databricks string literal. Backslash and quote are escaped; other bytes are copied.
inline string DatabricksQuoteString(const string &value) {
	string result = "'";
	for (auto ch : value) {
		if (ch == '\\' || ch == '\'') {
			result.push_back('\\');
		}
		result.push_back(ch);
	}
	result.push_back('\'');
	return result;
}

inline string DatabricksQualifiedName(const string &catalog, const string &schema, const string &table) {
	return DatabricksQuoteIdentifier(catalog) + "." + DatabricksQuoteIdentifier(schema) + "." +
	       DatabricksQuoteIdentifier(table);
}

inline string DatabricksQualifiedName(const string &catalog, const Identifier &schema, const Identifier &table) {
	return DatabricksQualifiedName(catalog, schema.GetIdentifierName(), table.GetIdentifierName());
}

inline string DatabricksRedactUrl(const string &url) {
	auto query = url.find('?');
	if (query == string::npos) {
		return url;
	}
	return url.substr(0, query) + "?redacted";
}

//! The current value of a dbx_ setting. A setting that was set to NULL has its default value.
template <class T>
T DatabricksSetting(ClientContext &context, const char *name) {
	Value value;
	if (!context.TryGetCurrentSetting(Identifier(name), value) || value.IsNull()) {
		ExtensionOption option;
		if (!DBConfig::GetConfig(context).TryGetExtensionOption(Identifier(name), option)) {
			throw InternalException("Databricks setting \"%s\" is not registered", name);
		}
		value = option.default_value;
	}
	return value.GetValue<T>();
}

} // namespace duckdb
