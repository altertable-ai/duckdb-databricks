#pragma once

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {
class DatabricksCatalog;
class DatabricksTableEntry;
class LogicalInsert;
struct CreateTableInfo;

struct DatabricksInsertColumn {
	Identifier name;
	//! Position in the rows the source operator produces
	idx_t source_index;
};

//! INSERT, or CREATE TABLE AS when create_info is set. Sends one INSERT ... VALUES statement per batch.
class DatabricksInsert : public PhysicalOperator {
public:
	DatabricksInsert(PhysicalPlan &physical_plan, LogicalOperator &op, DatabricksCatalog &catalog, Identifier schema,
	                 Identifier table, vector<DatabricksInsertColumn> columns,
	                 unique_ptr<CreateTableInfo> create_info = nullptr);

	//! The columns an INSERT lists. The others are left out of the statement, so the warehouse fills in their default.
	static vector<DatabricksInsertColumn> GetInsertColumns(const LogicalInsert &op);

	DatabricksCatalog &catalog;
	Identifier schema;
	Identifier table;
	vector<DatabricksInsertColumn> columns;
	unique_ptr<CreateTableInfo> create_info;
	string insert_prefix;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;
	bool IsSource() const override {
		return true;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return true;
	}

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;
};

} // namespace duckdb
