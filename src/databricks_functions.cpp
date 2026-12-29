#include "databricks_functions.hpp"

#include "databricks_scanner.hpp"
#include "databricks_types.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/planner/binder.hpp"
#include "storage/databricks_catalog.hpp"

namespace duckdb {

namespace {

//! Checks the (database, sql) arguments of databricks_query and databricks_execute
void CheckStatementArguments(ClientContext &context, const TableFunctionBindInput &input, const string &function) {
	if (!Settings::Get<EnableExternalAccessSetting>(context)) {
		throw PermissionException("%s is disabled through configuration", function);
	}
	for (auto &value : input.inputs) {
		if (value.IsNull()) {
			throw BinderException("Parameters to %s cannot be NULL", function);
		}
	}
}

//! A statement that the warehouse only runs when it reads. In Databricks SQL, a write can start with WITH or FROM, but
//! only a query can start with a parenthesis. That leaves the decision to the parser of the warehouse.
string ReadOnlyStatement(string sql) {
	while (!sql.empty() && (sql.back() == ';' || StringUtil::CharacterIsSpace(sql.back()))) {
		sql.pop_back();
	}
	if (StringUtil::Contains(sql, ";")) {
		throw InvalidInputException(
		    "databricks_query only accepts a semicolon at the end of the statement on a read-only database");
	}
	StringUtil::Trim(sql);
	// These only read, and cannot be in parentheses
	auto keyword = StringUtil::Upper(sql.substr(0, sql.find_first_of(" \t\r\n")));
	for (auto read : {"SHOW", "DESCRIBE", "DESC", "EXPLAIN", "LIST"}) {
		if (keyword == read) {
			return sql;
		}
	}
	// The line break ends a comment on the last line
	return "(" + sql + "\n)";
}

unique_ptr<FunctionData> QueryBind(ClientContext &context, TableFunctionBindInput &input,
                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
	CheckStatementArguments(context, input, "databricks_query");
	auto &catalog =
	    DatabricksCatalog::GetAttachedDatabase(context, StringValue::Get(input.inputs[0]), "databricks_query");
	auto result = make_uniq<DatabricksScanBindData>();
	result->session = catalog.GetSession();
	result->query = StringValue::Get(input.inputs[1]);
	if (catalog.GetAttached().IsReadOnly()) {
		result->query = ReadOnlyStatement(std::move(result->query));
	}
	// The statement has to run to know its columns. Rebinding runs it again for each EXECUTE of a prepared query.
	input.binder->SetAlwaysRequireRebind();
	result->result =
	    result->session->Execute(context, DatabricksStatementMode::SCAN, result->query, catalog.DefaultSchemaName());
	if (result->result.columns.empty()) {
		throw BinderException("Databricks query returned no schema");
	}
	for (auto &column : result->result.columns) {
		names.push_back(Identifier(column.name));
		return_types.push_back(DatabricksTypes::Parse(column.type_text));
	}
	return std::move(result);
}

//! State of a function that does its work once per execution and returns one row
struct RunOnceState : public GlobalTableFunctionState {
	bool finished = false;

	static unique_ptr<GlobalTableFunctionState> Init(ClientContext &, TableFunctionInitInput &) {
		return make_uniq<RunOnceState>();
	}
	static void Finish(TableFunctionInput &input, DataChunk &output) {
		input.global_state->Cast<RunOnceState>().finished = true;
		output.data[0].Append(Value::BOOLEAN(true));
	}
};

void SuccessColumn(vector<LogicalType> &return_types, vector<Identifier> &names) {
	return_types.push_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");
}

struct ExecuteBindData : public TableFunctionData {
	string database_name;
	string sql;
};

unique_ptr<FunctionData> ExecuteBind(ClientContext &context, TableFunctionBindInput &input,
                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
	CheckStatementArguments(context, input, "databricks_execute");
	auto result = make_uniq<ExecuteBindData>();
	result->database_name = StringValue::Get(input.inputs[0]);
	result->sql = StringValue::Get(input.inputs[1]);
	SuccessColumn(return_types, names);
	return std::move(result);
}

void ExecuteFunction(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	if (input.global_state->Cast<RunOnceState>().finished) {
		return;
	}
	auto &data = input.bind_data->Cast<ExecuteBindData>();
	auto &catalog = DatabricksCatalog::GetAttachedDatabase(context, data.database_name, "databricks_execute");
	catalog.ExecuteWrite(context, data.sql, catalog.DefaultSchemaName());
	catalog.ClearCache();
	RunOnceState::Finish(input, output);
}

unique_ptr<FunctionData> ClearCacheBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &return_types,
                                        vector<Identifier> &names) {
	SuccessColumn(return_types, names);
	return make_uniq<TableFunctionData>();
}

void ClearCacheFunction(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	if (input.global_state->Cast<RunOnceState>().finished) {
		return;
	}
	for (auto &database : DatabaseManager::Get(context).GetDatabases(context)) {
		auto &catalog = database->GetCatalog();
		if (catalog.GetCatalogType() == DatabricksCatalog::CATALOG_TYPE) {
			catalog.Cast<DatabricksCatalog>().ClearCache();
		}
	}
	RunOnceState::Finish(input, output);
}

void TypeMappingFunction(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t type_text) {
		return StringVector::AddString(result, DatabricksTypes::Parse(type_text.GetString()).ToString());
	});
}

} // namespace

TableFunction DatabricksFunctions::Query() {
	TableFunction function("databricks_query", {LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr, QueryBind);
	DatabricksScanFunction::SetScanCallbacks(function);
	return function;
}

TableFunction DatabricksFunctions::Execute() {
	return TableFunction("databricks_execute", {LogicalType::VARCHAR, LogicalType::VARCHAR}, ExecuteFunction,
	                     ExecuteBind, RunOnceState::Init);
}

TableFunction DatabricksFunctions::ClearCache() {
	return TableFunction("databricks_clear_cache", {}, ClearCacheFunction, ClearCacheBind, RunOnceState::Init);
}

ScalarFunction DatabricksFunctions::TypeMapping() {
	ScalarFunction function("databricks_type_mapping", {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                        TypeMappingFunction);
	function.SetFallible();
	return function;
}

} // namespace duckdb
