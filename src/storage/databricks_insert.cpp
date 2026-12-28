#include "storage/databricks_insert.hpp"

#include "databricks_literal.hpp"
#include "databricks_utils.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "storage/databricks_catalog.hpp"
#include "databricks_ddl.hpp"
#include "storage/databricks_table_entry.hpp"

namespace duckdb {

DatabricksInsert::DatabricksInsert(PhysicalPlan &physical_plan, LogicalOperator &op, DatabricksCatalog &catalog,
                                   Identifier schema_p, Identifier table_p, vector<DatabricksInsertColumn> columns_p,
                                   unique_ptr<CreateTableInfo> create_info_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), catalog(catalog),
      schema(std::move(schema_p)), table(std::move(table_p)), columns(std::move(columns_p)),
      create_info(std::move(create_info_p)) {
	vector<string> names;
	for (auto &column : columns) {
		names.push_back(DatabricksQuoteIdentifier(column.name));
	}
	insert_prefix = "INSERT INTO " + DatabricksQualifiedName(catalog.GetConfig().catalog, schema, table) + " (" +
	                StringUtil::Join(names, ", ") + ") VALUES ";
}

vector<DatabricksInsertColumn> DatabricksInsert::GetInsertColumns(const LogicalInsert &op) {
	op.table.Cast<DatabricksTableEntry>().ThrowIfColumnsCollide();
	vector<DatabricksInsertColumn> result;
	for (auto &column : op.table.GetColumns().Physical()) {
		// The source has every column. Planning moved the default of each column that is not listed into the source.
		auto index = column.StorageOid();
		if (index >= op.bound_defaults.size() || op.bound_defaults[index]) {
			result.push_back({column.Name(), index});
		}
	}
	if (result.empty()) {
		throw NotImplementedException("INSERT into Databricks table \"%s\" must write at least one column",
		                              op.table.name.GetIdentifierName());
	}
	return result;
}

namespace {

struct DatabricksInsertGlobalState : public GlobalSinkState {
	idx_t max_bytes;
	atomic<idx_t> rows_sent {0};
	mutex create_lock;
	//! CREATE TABLE AS only: whether CreateTarget() is done, and whether it found an existing table to leave alone
	bool created = false;
	bool skip = false;
};

struct DatabricksInsertLocalState : public LocalSinkState {
	string values;
	idx_t rows = 0;
};

//! Creates the table of a CREATE TABLE AS once. Called for the first rows, so a source that fails before it
//! produces any leaves no table behind. Returns false when IF NOT EXISTS found a table.
bool CreateTarget(const DatabricksInsert &op, ClientContext &context, DatabricksInsertGlobalState &gstate) {
	lock_guard<mutex> guard(gstate.create_lock);
	if (gstate.created) {
		return !gstate.skip;
	}
	if (op.create_info->on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
		// The cached list may miss a table created elsewhere, and inserting would then append to it
		op.catalog.InvalidateTables(op.schema);
		EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(op.table));
		auto transaction = op.catalog.GetCatalogTransaction(context);
		auto schema =
		    op.catalog.LookupSchema(transaction, EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName(op.schema)),
		                            OnEntryNotFound::THROW_EXCEPTION);
		gstate.skip = schema->LookupEntry(transaction, lookup) != nullptr;
	}
	if (!gstate.skip) {
		DatabricksDdl::CreateTable(context, op.catalog, op.schema, *op.create_info);
	}
	gstate.created = true;
	return !gstate.skip;
}

void Flush(const DatabricksInsert &op, ClientContext &context, DatabricksInsertGlobalState &gstate,
           DatabricksInsertLocalState &local) {
	if (local.rows == 0) {
		return;
	}
	try {
		op.catalog.ExecuteWrite(context, op.insert_prefix + local.values, op.schema.GetIdentifierName());
	} catch (std::exception &) {
		if (op.create_info) {
			try {
				DatabricksDdl::DropTable(context, op.catalog, op.schema, op.table, OnEntryNotFound::RETURN_NULL);
			} catch (std::exception &drop_error) {
				DUCKDB_LOG_WARNING(context,
				                   "Databricks CREATE TABLE AS failed and the new table could not be dropped: %s",
				                   drop_error.what());
			}
		}
		throw;
	}
	gstate.rows_sent += local.rows;
	local.values.clear();
	local.rows = 0;
}

string RenderRow(DataChunk &chunk, idx_t row, const vector<DatabricksInsertColumn> &columns) {
	vector<string> values;
	for (auto &column : columns) {
		values.push_back(DatabricksLiteral::Render(chunk.data[column.source_index].GetValue(row)));
	}
	return "(" + StringUtil::Join(values, ", ") + ")";
}

} // namespace

unique_ptr<GlobalSinkState> DatabricksInsert::GetGlobalSinkState(ClientContext &context) const {
	auto result = make_uniq<DatabricksInsertGlobalState>();
	result->max_bytes = DatabricksSetting<idx_t>(context, "dbx_insert_max_statement_bytes");
	return std::move(result);
}

unique_ptr<LocalSinkState> DatabricksInsert::GetLocalSinkState(ExecutionContext &) const {
	return make_uniq<DatabricksInsertLocalState>();
}

SinkResultType DatabricksInsert::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<DatabricksInsertGlobalState>();
	auto &local = input.local_state.Cast<DatabricksInsertLocalState>();
	if (create_info && !CreateTarget(*this, context.client, gstate)) {
		return SinkResultType::FINISHED;
	}
	static const string SEPARATOR = ", ";
	for (idx_t row = 0; row < chunk.size(); row++) {
		auto rendered = RenderRow(chunk, row, columns);
		if (insert_prefix.size() + rendered.size() > gstate.max_bytes) {
			throw InvalidInputException(
			    "A single Databricks INSERT row is larger than dbx_insert_max_statement_bytes (%llu)",
			    gstate.max_bytes);
		}
		if (insert_prefix.size() + local.values.size() + SEPARATOR.size() + rendered.size() > gstate.max_bytes) {
			Flush(*this, context.client, gstate, local);
		}
		if (local.rows > 0) {
			local.values += SEPARATOR;
		}
		local.values += rendered;
		local.rows++;
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType DatabricksInsert::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	Flush(*this, context.client, input.global_state.Cast<DatabricksInsertGlobalState>(),
	      input.local_state.Cast<DatabricksInsertLocalState>());
	return SinkCombineResultType::FINISHED;
}

SinkFinalizeType DatabricksInsert::Finalize(Pipeline &, Event &, ClientContext &context,
                                            OperatorSinkFinalizeInput &input) const {
	if (create_info) {
		// The source had no rows
		CreateTarget(*this, context, input.global_state.Cast<DatabricksInsertGlobalState>());
	}
	return SinkFinalizeType::READY;
}

SourceResultType DatabricksInsert::GetDataInternal(ExecutionContext &, DataChunk &chunk, OperatorSourceInput &) const {
	auto rows_sent = sink_state->Cast<DatabricksInsertGlobalState>().rows_sent.load();
	chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(rows_sent)));
	return SourceResultType::FINISHED;
}

string DatabricksInsert::GetName() const {
	return create_info ? "DATABRICKS_CREATE_TABLE_AS" : "DATABRICKS_INSERT";
}

InsertionOrderPreservingMap<string> DatabricksInsert::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table"] = schema.GetIdentifierName() + "." + table.GetIdentifierName();
	return result;
}

} // namespace duckdb
