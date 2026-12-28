#include "databricks_types.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

#include <cctype>

namespace duckdb {

namespace {

class TypeParser {
public:
	explicit TypeParser(const string &input) : input(input) {
	}

	LogicalType Parse() {
		auto type = ParseType();
		Skip();
		if (i != input.size()) {
			throw InvalidInputException("Unrecognized trailing input in Databricks type \"%s\"", input);
		}
		return type;
	}

private:
	const string &input;
	idx_t i = 0;

	void Skip() {
		while (i < input.size() && std::isspace(static_cast<unsigned char>(input[i]))) {
			i++;
		}
	}

	bool IsWordChar(char ch) const {
		return std::isalnum(static_cast<unsigned char>(ch)) || ch == '_';
	}

	//! The next word in upper case, without consuming it. Empty when the next token is not a word.
	string PeekWord() {
		Skip();
		if (i < input.size() && std::isdigit(static_cast<unsigned char>(input[i]))) {
			return string();
		}
		auto end = i;
		while (end < input.size() && IsWordChar(input[end])) {
			end++;
		}
		return StringUtil::Upper(input.substr(i, end - i));
	}

	//! The next word as written
	string ReadWord() {
		auto length = PeekWord().size();
		if (length == 0) {
			throw InvalidInputException("Expected a name in Databricks type \"%s\"", input);
		}
		i += length;
		return input.substr(i - length, length);
	}

	bool ConsumeWord(const char *expected) {
		auto word = PeekWord();
		if (word != expected) {
			return false;
		}
		i += word.size();
		return true;
	}

	bool Consume(char expected) {
		Skip();
		if (i < input.size() && input[i] == expected) {
			i++;
			return true;
		}
		return false;
	}

	void Expect(char expected) {
		if (!Consume(expected)) {
			throw InvalidInputException("Expected '%c' in Databricks type \"%s\"", expected, input);
		}
	}

	int64_t ReadInt() {
		Skip();
		if (i >= input.size() || !std::isdigit(static_cast<unsigned char>(input[i]))) {
			throw InvalidInputException("Expected a number in Databricks type \"%s\"", input);
		}
		int64_t value = 0;
		while (i < input.size() && std::isdigit(static_cast<unsigned char>(input[i]))) {
			value = value * 10 + (input[i] - '0');
			i++;
		}
		return value;
	}

	string ReadFieldName() {
		Skip();
		if (i < input.size() && input[i] == '`') {
			i++;
			string name;
			while (i < input.size()) {
				if (input[i] == '`') {
					if (i + 1 < input.size() && input[i + 1] == '`') {
						name.push_back('`');
						i += 2;
						continue;
					}
					i++;
					return name;
				}
				name.push_back(input[i]);
				i++;
			}
			throw InvalidInputException("Unterminated quoted identifier in Databricks type \"%s\"", input);
		}
		return ReadWord();
	}

	//! (10), (4326), (ANY) and similar parameters that do not change the DuckDB type
	void SkipParameters() {
		if (!Consume('(')) {
			return;
		}
		auto end = input.find(')', i);
		if (end == string::npos) {
			throw InvalidInputException("Expected ')' in Databricks type \"%s\"", input);
		}
		i = end + 1;
	}

	LogicalType ParseType() {
		auto word = StringUtil::Upper(ReadWord());
		LogicalType result;
		if (word == "ARRAY") {
			Expect('<');
			auto child = ParseType();
			Expect('>');
			result = LogicalType::LIST(child);
		} else if (word == "MAP") {
			Expect('<');
			auto key = ParseType();
			Expect(',');
			auto value = ParseType();
			Expect('>');
			result = LogicalType::MAP(key, value);
		} else if (word == "STRUCT") {
			Expect('<');
			child_list_t<LogicalType> children;
			if (!Consume('>')) {
				do {
					auto name = ReadFieldName();
					Expect(':');
					children.emplace_back(std::move(name), ParseType());
				} while (Consume(','));
				Expect('>');
			}
			result = LogicalType::STRUCT(std::move(children));
		} else if (word == "DECIMAL" || word == "DEC" || word == "NUMERIC") {
			int64_t width = 38;
			int64_t scale = 0;
			if (Consume('(')) {
				width = ReadInt();
				if (Consume(',')) {
					scale = ReadInt();
				}
				Expect(')');
			}
			if (width < 1 || width > 38 || scale > width) {
				throw InvalidInputException("Decimal precision or scale is out of range in Databricks type \"%s\"",
				                            input);
			}
			result = LogicalType::DECIMAL(static_cast<uint8_t>(width), static_cast<uint8_t>(scale));
		} else if (word == "INTERVAL") {
			while (ConsumeWord("YEAR") || ConsumeWord("MONTH") || ConsumeWord("DAY") || ConsumeWord("HOUR") ||
			       ConsumeWord("MINUTE") || ConsumeWord("SECOND") || ConsumeWord("TO")) {
			}
			result = LogicalType::INTERVAL;
		} else if (word == "BOOLEAN" || word == "BOOL") {
			result = LogicalType::BOOLEAN;
		} else if (word == "TINYINT" || word == "BYTE") {
			result = LogicalType::TINYINT;
		} else if (word == "SMALLINT" || word == "SHORT") {
			result = LogicalType::SMALLINT;
		} else if (word == "INT" || word == "INTEGER") {
			result = LogicalType::INTEGER;
		} else if (word == "BIGINT" || word == "LONG") {
			result = LogicalType::BIGINT;
		} else if (word == "FLOAT" || word == "REAL") {
			result = LogicalType::FLOAT;
		} else if (word == "DOUBLE") {
			result = LogicalType::DOUBLE;
		} else if (word == "DATE") {
			result = LogicalType::DATE;
		} else if (word == "TIMESTAMP_NTZ") {
			result = LogicalType::TIMESTAMP;
		} else if (word == "TIMESTAMP" || word == "TIMESTAMP_LTZ") {
			result = LogicalType::TIMESTAMP_TZ;
		} else if (word == "BINARY" || word == "VARBINARY") {
			result = LogicalType::BLOB;
		} else if (word == "VARIANT") {
			result = LogicalType::JSON();
		} else if (word == "VOID") {
			result = LogicalType::INTEGER;
		} else {
			// STRING, CHAR, VARCHAR, GEOMETRY, GEOGRAPHY, OBJECT, and anything else the warehouse adds
			SkipParameters();
			if (ConsumeWord("COLLATE")) {
				ReadFieldName();
			}
			result = LogicalType::VARCHAR;
		}
		if (ConsumeWord("NOT") && !ConsumeWord("NULL")) {
			throw InvalidInputException("Expected NULL after NOT in Databricks type \"%s\"", input);
		}
		return result;
	}
};

} // namespace

LogicalType DatabricksTypes::Parse(const string &type_text) {
	if (type_text.empty()) {
		throw InvalidInputException("Databricks type text is empty");
	}
	return TypeParser(type_text).Parse();
}

} // namespace duckdb
