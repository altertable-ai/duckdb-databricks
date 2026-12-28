#include "storage/databricks_optimizer.hpp"

#include "databricks_expression.hpp"
#include "databricks_scanner.hpp"
#include "databricks_utils.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

namespace duckdb {

static optional_ptr<LogicalGet> FindDatabricksScan(LogicalOperator &op) {
	reference<LogicalOperator> current = op;
	while (current.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
		current = *current.get().children[0];
	}
	if (current.get().type != LogicalOperatorType::LOGICAL_GET) {
		return nullptr;
	}
	auto &get = current.get().Cast<LogicalGet>();
	if (get.function.GetName() != DatabricksScanFunction::NAME) {
		return nullptr;
	}
	return &get;
}

//! DuckDB checks a filter on an unsupported column above the scan, so a LIMIT in the scan would come too early.
static bool AllFiltersPushed(const LogicalGet &get, const DatabricksScanBindData &bind_data) {
	for (auto &entry : get.table_filters) {
		auto &column_index = get.GetColumnIds()[entry.GetIndex().GetIndex()];
		if (!bind_data.SupportsFilterPushdown(column_index.GetPrimaryIndex())) {
			return false;
		}
	}
	return true;
}

//! Follows a column through the projections between child and the scan. Empty when it cannot be sorted remotely.
static string TraceColumn(const Expression &expr, const LogicalOperator &child, const LogicalGet &get) {
	reference<const Expression> column = expr;
	reference<const LogicalOperator> current = child;
	while (column.get().GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &binding = column.get().Cast<BoundColumnRefExpression>().Binding();
		if (current.get().type != LogicalOperatorType::LOGICAL_PROJECTION) {
			return DatabricksExpressions::PushdownColumn(get, binding);
		}
		column = *current.get().expressions[binding.column_index];
		current = *current.get().children[0];
	}
	return string();
}

static string OrderBySql(const vector<BoundOrderByNode> &orders, const LogicalOperator &child, const LogicalGet &get) {
	vector<string> keys;
	for (auto &order : orders) {
		auto column = TraceColumn(*order.expression, child, get);
		if (column.empty()) {
			return string();
		}
		keys.push_back(column + (order.type == OrderType::DESCENDING ? " DESC" : " ASC") +
		               (order.null_order == OrderByNullType::NULLS_FIRST ? " NULLS FIRST" : " NULLS LAST"));
	}
	return " ORDER BY " + StringUtil::Join(keys, ", ");
}

static string LimitSql(idx_t limit, idx_t offset) {
	auto sql = " LIMIT " + to_string(limit);
	if (offset > 0) {
		sql += " OFFSET " + to_string(offset);
	}
	return sql;
}

//! Moves the LIMIT or TOP_N in op into the scan below it. Returns false when it has to stay in DuckDB.
static bool TryPushLimit(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_LIMIT && op.type != LogicalOperatorType::LOGICAL_TOP_N) {
		return false;
	}
	auto &child = *op.children[0];
	auto get = FindDatabricksScan(child);
	if (!get) {
		return false;
	}
	auto &bind_data = get->bind_data->Cast<DatabricksScanBindData>();
	if (!bind_data.limit_clause.empty() || !AllFiltersPushed(*get, bind_data)) {
		return false;
	}
	if (op.type == LogicalOperatorType::LOGICAL_TOP_N) {
		auto &top_n = op.Cast<LogicalTopN>();
		auto order_by = OrderBySql(top_n.orders, child, *get);
		if (order_by.empty()) {
			return false;
		}
		bind_data.order_by_clause = order_by;
		bind_data.limit_clause = LimitSql(top_n.limit, top_n.offset);
		get->function.order_preservation_type = OrderPreservationType::FIXED_ORDER;
		return true;
	}
	auto &limit = op.Cast<LogicalLimit>();
	auto has_offset = limit.offset_val.Type() != LimitNodeType::UNSET;
	if (limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE ||
	    (has_offset && limit.offset_val.Type() != LimitNodeType::CONSTANT_VALUE)) {
		return false;
	}
	bind_data.limit_clause =
	    LimitSql(limit.limit_val.GetConstantValue(), has_offset ? limit.offset_val.GetConstantValue() : 0);
	return true;
}

static void PushLimits(unique_ptr<LogicalOperator> &op) {
	if (TryPushLimit(*op)) {
		op = std::move(op->children[0]);
		return;
	}
	for (auto &child : op->children) {
		PushLimits(child);
	}
}

void DatabricksOptimizer::Optimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	if (DatabricksSetting<bool>(input.context, "dbx_order_pushdown")) {
		PushLimits(plan);
	}
}

} // namespace duckdb
