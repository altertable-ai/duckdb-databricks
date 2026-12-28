#pragma once

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {
class DatabricksCatalog;
class LogicalDelete;
class LogicalUpdate;

class DatabricksDml : public PhysicalOperator {
public:
	DatabricksDml(PhysicalPlan &physical_plan, LogicalOperator &op, DatabricksCatalog &catalog, Identifier schema,
	              string sql);

	//! Both are empty when the WHERE clause is known to match nothing
	static string UpdateSql(LogicalUpdate &op);
	static string DeleteSql(LogicalDelete &op);

	DatabricksCatalog &catalog;
	Identifier schema;
	string sql;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;
	bool IsSource() const override {
		return true;
	}

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;
};

} // namespace duckdb
