#include "storage/databricks_dml.hpp"

#include "databricks_expression.hpp"
#include "databricks_scanner.hpp"
#include "databricks_utils.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "storage/databricks_catalog.hpp"
#include "storage/databricks_table_entry.hpp"

namespace duckdb {

DatabricksDml::DatabricksDml(PhysicalPlan &physical_plan, LogicalOperator &op, DatabricksCatalog &catalog,
                             Identifier schema_p, string sql_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), catalog(catalog),
      schema(std::move(schema_p)), sql(std::move(sql_p)) {
}

[[noreturn]] static void RejectDml(const string &what) {
	throw NotImplementedException("%s is not supported for Databricks tables; use databricks_execute() with MERGE",
	                              what);
}

//! Follows the filters below an UPDATE or DELETE to the scan of its target, and collects their predicates.
static LogicalGet &FindTarget(LogicalOperator &op, vector<string> &predicates) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto &bind_data = get.bind_data->Cast<DatabricksScanBindData>();
		vector<column_t> column_ids;
		for (auto &column_index : get.GetColumnIds()) {
			column_ids.push_back(column_index.GetPrimaryIndex());
		}
		predicates = DatabricksExpressions::TranslateTableFilters(column_ids, &get.table_filters, bind_data.columns);
		if (!bind_data.extra_filter.empty()) {
			predicates.push_back(bind_data.extra_filter);
		}
		return get;
	}
	if (op.type != LogicalOperatorType::LOGICAL_FILTER) {
		RejectDml("A join or subquery");
	}
	auto &input = *op.children[0];
	auto &get = FindTarget(input, predicates);
	for (auto &expr : op.expressions) {
		predicates.push_back(DatabricksExpressions::TranslateDml(input, get, *expr));
	}
	return get;
}

static string WhereSql(const vector<string> &predicates) {
	return predicates.empty() ? string() : " WHERE " + StringUtil::Join(predicates, " AND ");
}

static string QualifiedTable(const TableCatalogEntry &table) {
	auto &catalog = table.catalog.Cast<DatabricksCatalog>();
	return DatabricksQualifiedName(catalog.GetConfig().catalog, table.schema.name, table.name);
}

string DatabricksDml::DeleteSql(LogicalDelete &op) {
	if (op.return_chunk) {
		RejectDml("RETURNING");
	}
	if (op.children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
		return string();
	}
	vector<string> predicates;
	FindTarget(*op.children[0], predicates);
	return "DELETE FROM " + QualifiedTable(op.table) + WhereSql(predicates);
}

//! SET col = DEFAULT is bound as a reference to the column's bound default. User values carry the alias set by
//! DatabricksTableEntry::GetDefaultExpressionForColumn.
static bool IsSetDefault(const LogicalUpdate &op, idx_t index, const Expression &expr, const Expression &value) {
	if (value.GetExpressionClass() == ExpressionClass::BOUND_DEFAULT) {
		return true;
	}
	if (expr.GetAlias() == DatabricksTableEntry::USER_ASSIGNMENT_ALIAS) {
		return false;
	}
	auto storage_index = op.columns[index].index;
	return storage_index < op.bound_defaults.size() && op.bound_defaults[storage_index] &&
	       value.Equals(*op.bound_defaults[storage_index]);
}

string DatabricksDml::UpdateSql(LogicalUpdate &op) {
	if (op.return_chunk) {
		RejectDml("RETURNING");
	}
	auto &projection = *op.children[0];
	if (projection.type == LogicalOperatorType::LOGICAL_EMPTY_RESULT ||
	    (projection.type == LogicalOperatorType::LOGICAL_PROJECTION &&
	     projection.children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT)) {
		return string();
	}
	if (projection.type != LogicalOperatorType::LOGICAL_PROJECTION) {
		RejectDml("This UPDATE");
	}
	auto &input = *projection.children[0];
	vector<string> predicates;
	auto &get = FindTarget(input, predicates);
	vector<string> assignments;
	for (idx_t i = 0; i < op.columns.size(); i++) {
		auto &expr = *op.expressions[i];
		reference<const Expression> value = expr;
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
			value = *projection.expressions[expr.Cast<BoundReferenceExpression>().Index()];
		}
		auto sql = IsSetDefault(op, i, expr, value.get())
		               ? "DEFAULT"
		               : DatabricksExpressions::TranslateDml(input, get, value.get());
		assignments.push_back(DatabricksQuoteIdentifier(op.table.GetColumns().GetColumn(op.columns[i]).Name()) + " = " +
		                      sql);
	}
	return "UPDATE " + QualifiedTable(op.table) + " SET " + StringUtil::Join(assignments, ", ") + WhereSql(predicates);
}

SourceResultType DatabricksDml::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                OperatorSourceInput &) const {
	Value affected = Value::BIGINT(0);
	if (!sql.empty()) {
		auto result = catalog.ExecuteWrite(context.client, sql, schema.GetIdentifierName());
		if (!result.rows.empty() && StringUtil::CIEquals(result.columns[0].name, "num_affected_rows")) {
			affected = Value(result.rows[0][0].value_or("0")).DefaultCastAs(LogicalType::BIGINT);
		}
	}
	chunk.data[0].Append(affected);
	return SourceResultType::FINISHED;
}

string DatabricksDml::GetName() const {
	return "DATABRICKS_DML";
}

InsertionOrderPreservingMap<string> DatabricksDml::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["SQL"] = sql;
	return result;
}

} // namespace duckdb
