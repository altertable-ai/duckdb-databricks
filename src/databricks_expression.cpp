#include "databricks_expression.hpp"

#include "databricks_literal.hpp"
#include "databricks_scanner.hpp"
#include "databricks_utils.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/function/scalar/tablefilter_functions.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include <functional>

namespace duckdb {

bool DatabricksExpressions::SupportsFilterPushdown(const DatabricksColumn &column) {
	if (column.type.IsJSONType()) {
		return false;
	}
	if (StringUtil::Contains(StringUtil::Upper(column.type_text), "COLLATE")) {
		return false;
	}
	switch (column.type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return true;
	default:
		// FLOAT/DOUBLE stay in DuckDB so NaN is not compared in the warehouse.
		return false;
	}
}

static string ComparisonOperator(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return "=";
	case ExpressionType::COMPARE_NOTEQUAL:
		return "!=";
	case ExpressionType::COMPARE_LESSTHAN:
		return "<";
	case ExpressionType::COMPARE_GREATERTHAN:
		return ">";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return "<=";
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ">=";
	default:
		// IS [NOT] DISTINCT FROM
		return string();
	}
}

//! A constant, or a cast of one. DuckDB binds LIKE string literals as CAST('...' AS VARCHAR), which stays
//! unfolded when the expression rewriter is off; the cast is applied here as constant folding would.
static optional<Value> ConstantValue(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		return expr.Cast<BoundConstantExpression>().GetValue();
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION || !BoundCastExpression::IsCast(expr)) {
		return {};
	}
	auto &cast_expr = expr.Cast<BoundFunctionExpression>();
	auto &child = BoundCastExpression::Child(cast_expr);
	if (BoundCastExpression::IsTryCast(cast_expr) || child.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return {};
	}
	return child.Cast<BoundConstantExpression>().GetValue().DefaultTryCastAs(cast_expr.GetReturnType(), nullptr, true);
}

//! DuckDB LIKE has no default escape. Databricks LIKE in this extension always uses backslash.
static string ReescapeLikePattern(const string &pattern, char escape) {
	string result;
	for (idx_t i = 0; i < pattern.size(); i++) {
		auto ch = pattern[i];
		if (escape != '\0' && ch == escape) {
			if (i + 1 >= pattern.size()) {
				throw InvalidInputException("LIKE pattern ends with an escape character");
			}
			ch = pattern[++i];
			if (ch == '\\' || ch == '%' || ch == '_') {
				result.push_back('\\');
			}
			result.push_back(ch);
			continue;
		}
		if (ch == '\\') {
			result += "\\\\";
		} else {
			result.push_back(ch);
		}
	}
	return result;
}

//! prefix% with no other wildcard. The prefix itself may not be empty.
static bool IsPrefixPattern(const string &pattern) {
	return pattern.size() > 1 && pattern.find_first_of("%_") == pattern.size() - 1 && pattern.back() == '%';
}

namespace {

//! What a translated expression may contain
enum class TranslateScope { FILTER, DML };

class Translator {
public:
	//! resolve returns the SQL of a column, or an empty string when expr is not a column that can be sent
	Translator(TranslateScope scope, std::function<string(const Expression &expr)> resolve)
	    : scope(scope), resolve(std::move(resolve)) {
	}

	//! The result can stand alone or in a list. Use Operand() next to an operator.
	string Translate(const Expression &expr) const;

private:
	[[noreturn]] static void Fail(const string &what) {
		throw NotImplementedException("%s is not supported for Databricks tables; use databricks_execute() with MERGE",
		                              what);
	}
	string Operand(const Expression &expr) const;
	string TranslateList(const vector<unique_ptr<Expression>> &children, idx_t start = 0) const;
	string TranslateOperator(const BoundOperatorExpression &expr) const;
	string TranslateFunction(const BoundFunctionExpression &func) const;
	string TranslateLike(const vector<unique_ptr<Expression>> &children, const string &keyword) const;

	TranslateScope scope;
	std::function<string(const Expression &expr)> resolve;
};

string Translator::Operand(const Expression &expr) const {
	auto sql = Translate(expr);
	auto predicate =
	    expr.GetReturnType().id() == LogicalTypeId::BOOLEAN && resolve(expr).empty() && !ConstantValue(expr);
	return predicate ? "(" + sql + ")" : sql;
}

string Translator::TranslateList(const vector<unique_ptr<Expression>> &children, idx_t start) const {
	vector<string> items;
	for (idx_t i = start; i < children.size(); i++) {
		items.push_back(Translate(*children[i]));
	}
	return StringUtil::Join(items, ", ");
}

string Translator::TranslateLike(const vector<unique_ptr<Expression>> &children, const string &keyword) const {
	char escape = '\0';
	if (children.size() == 3) {
		auto constant = ConstantValue(*children[2]);
		if (!constant || constant->IsNull() || constant->ToString().size() > 1) {
			Fail("This LIKE ESCAPE");
		}
		auto text = constant->ToString();
		escape = text.empty() ? '\0' : text[0];
	}
	auto pattern = ConstantValue(*children[1]);
	string pattern_sql;
	if (pattern && !pattern->IsNull()) {
		auto text = pattern->ToString();
		if (scope == TranslateScope::FILTER && (escape != '\0' || !IsPrefixPattern(text))) {
			Fail("This LIKE pattern");
		}
		pattern_sql = DatabricksQuoteString(ReescapeLikePattern(text, escape));
	} else if (escape == '\\') {
		pattern_sql = Operand(*children[1]);
	} else if (escape == '\0') {
		pattern_sql = "replace(" + Translate(*children[1]) + ", " + DatabricksQuoteString("\\") + ", " +
		              DatabricksQuoteString("\\\\") + ")";
	} else {
		Fail("This LIKE ESCAPE");
	}
	return Operand(*children[0]) + " " + keyword + " " + pattern_sql + " ESCAPE " + DatabricksQuoteString("\\");
}

string Translator::TranslateFunction(const BoundFunctionExpression &func) const {
	auto &name = func.Function().GetName().GetIdentifierName();
	auto &children = func.GetChildren();
	if (name == "~~") {
		return TranslateLike(children, "LIKE");
	}
	if (scope == TranslateScope::FILTER) {
		Fail("Function " + name);
	}
	static const unordered_map<string, string> LIKE_KEYWORDS = {
	    {"like_escape", "LIKE"},   {"!~~", "NOT LIKE"},   {"not_like_escape", "NOT LIKE"},  {"~~*", "ILIKE"},
	    {"ilike_escape", "ILIKE"}, {"!~~*", "NOT ILIKE"}, {"not_ilike_escape", "NOT ILIKE"}};
	auto keyword = LIKE_KEYWORDS.find(name);
	if (keyword != LIKE_KEYWORDS.end()) {
		return TranslateLike(children, keyword->second);
	}
	if (name == "+" || name == "-" || name == "*" || name == "/" || name == "%") {
		if (children.size() == 1) {
			return "(" + name + Operand(*children[0]) + ")";
		}
		return "(" + Operand(*children[0]) + " " + name + " " + Operand(*children[1]) + ")";
	}
	if (children.size() == 2 && (name == "trim" || name == "ltrim" || name == "rtrim")) {
		auto side = name == "ltrim" ? "LEADING " : name == "rtrim" ? "TRAILING " : "";
		return string("trim(") + side + Operand(*children[1]) + " FROM " + Operand(*children[0]) + ")";
	}
	if (name == "concat") {
		// DuckDB's concat skips NULL arguments, and Databricks' concat does not
		return "concat_ws('', " + TranslateList(children) + ")";
	}
	static const unordered_map<string, string> FUNCTIONS = {{"//", "div"},
	                                                        {"divide", "div"},
	                                                        {"||", "concat"},
	                                                        {"lower", "lower"},
	                                                        {"lcase", "lower"},
	                                                        {"upper", "upper"},
	                                                        {"ucase", "upper"},
	                                                        {"length", "length"},
	                                                        {"len", "length"},
	                                                        {"char_length", "length"},
	                                                        {"character_length", "length"},
	                                                        {"strlen", "octet_length"},
	                                                        {"substring", "substring"},
	                                                        {"substr", "substring"},
	                                                        {"prefix", "startswith"},
	                                                        {"starts_with", "startswith"},
	                                                        {"suffix", "endswith"},
	                                                        {"ends_with", "endswith"},
	                                                        {"contains", "contains"},
	                                                        {"replace", "replace"},
	                                                        {"trim", "trim"},
	                                                        {"ltrim", "ltrim"},
	                                                        {"rtrim", "rtrim"},
	                                                        {"abs", "abs"},
	                                                        {"round", "round"},
	                                                        {"floor", "floor"},
	                                                        {"ceil", "ceil"},
	                                                        {"ceiling", "ceil"},
	                                                        {"isnan", "isnan"}};
	auto function = FUNCTIONS.find(name);
	if (function == FUNCTIONS.end()) {
		Fail("Function " + name);
	}
	return function->second + "(" + TranslateList(children) + ")";
}

string Translator::TranslateOperator(const BoundOperatorExpression &expr) const {
	auto &children = expr.GetChildren();
	switch (expr.GetExpressionType()) {
	case ExpressionType::OPERATOR_NOT:
		return "NOT (" + Translate(*children[0]) + ")";
	case ExpressionType::OPERATOR_IS_NULL:
		return Operand(*children[0]) + " IS NULL";
	case ExpressionType::OPERATOR_IS_NOT_NULL:
		return Operand(*children[0]) + " IS NOT NULL";
	case ExpressionType::COMPARE_IN:
		return Operand(*children[0]) + " IN (" + TranslateList(children, 1) + ")";
	case ExpressionType::COMPARE_NOT_IN:
		return Operand(*children[0]) + " NOT IN (" + TranslateList(children, 1) + ")";
	case ExpressionType::OPERATOR_COALESCE:
		if (scope == TranslateScope::DML) {
			return "coalesce(" + TranslateList(children) + ")";
		}
		break;
	default:
		break;
	}
	Fail("This expression");
}

string Translator::Translate(const Expression &expr) const {
	auto constant = ConstantValue(expr);
	if (constant) {
		return DatabricksLiteral::Render(*constant);
	}
	auto column = resolve(expr);
	if (!column.empty()) {
		return column;
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_CONJUNCTION: {
		vector<string> parts;
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			parts.push_back(Translate(*child));
		}
		return "(" +
		       StringUtil::Join(parts, expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND ? " AND " : " OR ") +
		       ")";
	}
	case ExpressionClass::BOUND_OPERATOR:
		return TranslateOperator(expr.Cast<BoundOperatorExpression>());
	case ExpressionClass::BOUND_FUNCTION: {
		auto &func = expr.Cast<BoundFunctionExpression>();
		if (BoundComparisonExpression::IsComparison(func)) {
			auto comparison = ComparisonOperator(expr.GetExpressionType());
			if (comparison.empty()) {
				break;
			}
			return Operand(BoundComparisonExpression::Left(func)) + " " + comparison + " " +
			       Operand(BoundComparisonExpression::Right(func));
		}
		if (expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
			auto input = Operand(BoundBetweenExpression::Input(func));
			auto lower = BoundBetweenExpression::LowerInclusive(func) ? " >= " : " > ";
			auto upper = BoundBetweenExpression::UpperInclusive(func) ? " <= " : " < ";
			return "(" + input + lower + Operand(BoundBetweenExpression::LowerBound(func)) + " AND " + input + upper +
			       Operand(BoundBetweenExpression::UpperBound(func)) + ")";
		}
		if (!BoundCastExpression::IsCast(func)) {
			return TranslateFunction(func);
		}
		if (scope == TranslateScope::FILTER) {
			break;
		}
		return string(BoundCastExpression::IsTryCast(func) ? "TRY_CAST(" : "CAST(") +
		       Translate(BoundCastExpression::Child(func)) + " AS " +
		       DatabricksLiteral::TypeName(expr.GetReturnType()) + ")";
	}
	case ExpressionClass::BOUND_CASE: {
		if (scope == TranslateScope::FILTER) {
			break;
		}
		auto &case_expr = expr.Cast<BoundCaseExpression>();
		string sql = "CASE";
		for (auto &check : case_expr.CaseChecks()) {
			sql += " WHEN " + Translate(*check.when_expr) + " THEN " + Translate(*check.then_expr);
		}
		if (case_expr.ElseExpression()) {
			sql += " ELSE " + Translate(*case_expr.ElseExpression());
		}
		return sql + " END";
	}
	default:
		break;
	}
	Fail("This expression");
}

} // namespace

string DatabricksExpressions::PushdownColumn(const LogicalGet &get, const ColumnBinding &binding) {
	auto &column_ids = get.GetColumnIds();
	if (binding.table_index != get.table_index || binding.column_index >= column_ids.size()) {
		return string();
	}
	auto &bind_data = get.bind_data->Cast<DatabricksScanBindData>();
	auto column_id = column_ids[binding.column_index].GetPrimaryIndex();
	if (!bind_data.SupportsFilterPushdown(column_id)) {
		return string();
	}
	return DatabricksQuoteIdentifier(bind_data.columns[column_id].name);
}

bool DatabricksExpressions::TryTranslateFilter(const LogicalGet &get, const Expression &expr, string &sql) {
	Translator translator(TranslateScope::FILTER, [&](const Expression &child) {
		if (child.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return string();
		}
		return PushdownColumn(get, child.Cast<BoundColumnRefExpression>().Binding());
	});
	try {
		sql = translator.Translate(expr);
		return true;
	} catch (const NotImplementedException &) {
		return false;
	} catch (const InvalidInputException &) {
		// A constant that Databricks cannot represent, such as an infinite timestamp
		return false;
	}
}

string DatabricksExpressions::TranslateDml(LogicalOperator &input, const LogicalGet &get, const Expression &expr) {
	auto bindings = input.GetColumnBindings();
	Translator translator(TranslateScope::DML, [&](const Expression &child) {
		if (child.GetExpressionClass() != ExpressionClass::BOUND_REF) {
			return string();
		}
		auto &binding = bindings[child.Cast<BoundReferenceExpression>().Index()];
		auto &column_index = get.GetColumnIds()[binding.column_index];
		if (column_index.IsVirtualColumn()) {
			throw NotImplementedException("rowid is not supported for Databricks tables");
		}
		return DatabricksQuoteIdentifier(get.GetColumnName(column_index));
	});
	return translator.Translate(expr);
}

//! Splits a conjunction and drops the parts that only exist to skip data, such as join filters.
static void CollectRequiredFilters(const Expression &expr, vector<reference<const Expression>> &required) {
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			CollectRequiredFilters(*child, required);
		}
		return;
	}
	for (auto hint : {TableFilterOptionalFun::Name, TableFilterSelectivityOptionalFun::Name,
	                  TableFilterDynamicFun::Name, TableFilterBloomFilterFun::Name, TableFilterPrefixRangeFun::Name}) {
		if (ExpressionFilter::ContainsInternalFunction(expr, hint)) {
			return;
		}
	}
	required.push_back(expr);
}

vector<string> DatabricksExpressions::TranslateTableFilters(const vector<column_t> &column_ids,
                                                            optional_ptr<TableFilterSet> filters,
                                                            const vector<DatabricksColumn> &columns) {
	vector<string> predicates;
	if (!filters) {
		return predicates;
	}
	for (auto &entry : *filters) {
		auto column = DatabricksQuoteIdentifier(columns[column_ids[entry.GetIndex().GetIndex()]].name);
		// DuckDB decided to push this filter from the column type alone, so any function in it has to be sent
		Translator translator(TranslateScope::DML, [&](const Expression &child) {
			return ExpressionFilter::IsSimpleFilterColumnRef(child) ? column : string();
		});
		vector<reference<const Expression>> required;
		CollectRequiredFilters(*ExpressionFilter::GetExpressionFilter(entry.Filter(), "databricks").expr, required);
		vector<string> parts;
		for (auto &filter : required) {
			parts.push_back(translator.Translate(filter.get()));
		}
		if (!parts.empty()) {
			auto predicate = StringUtil::Join(parts, " AND ");
			predicates.push_back(parts.size() > 1 ? "(" + predicate + ")" : predicate);
		}
	}
	return predicates;
}

} // namespace duckdb
