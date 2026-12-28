#include "databricks_scanner.hpp"

#include "databricks_arrow.hpp"
#include "databricks_expression.hpp"
#include "databricks_utils.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/table_column.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include <algorithm>

namespace duckdb {

bool DatabricksScanBindData::SupportsFilterPushdown(idx_t column_id) const {
	return filter_pushdown && column_id < columns.size() &&
	       DatabricksExpressions::SupportsFilterPushdown(columns[column_id]);
}

unique_ptr<FunctionData> DatabricksScanBindData::Copy() const {
	return make_uniq<DatabricksScanBindData>(*this);
}

bool DatabricksScanBindData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<DatabricksScanBindData>();
	return session == other.session && query == other.query && result.statement_id == other.result.statement_id &&
	       schema == other.schema && table == other.table && filter_pushdown == other.filter_pushdown &&
	       extra_filter == other.extra_filter && order_by_clause == other.order_by_clause &&
	       limit_clause == other.limit_clause;
}

namespace {

string BuildQuery(const DatabricksScanBindData &bind_data, const vector<column_t> &column_ids,
                  optional_ptr<TableFilterSet> filters) {
	vector<string> select_list;
	for (auto column_id : column_ids) {
		if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
			// Read when a query needs no column, as COUNT(*) does
			select_list.push_back("CAST(NULL AS BIGINT)");
			continue;
		}
		auto &column = bind_data.columns[column_id];
		if (StringUtil::CIEquals(column.type_text, "VOID")) {
			select_list.push_back("CAST(NULL AS INT)");
		} else {
			select_list.push_back(DatabricksQuoteIdentifier(column.name));
		}
	}
	auto sql = "SELECT " + StringUtil::Join(select_list, ", ") + " FROM " +
	           DatabricksQualifiedName(bind_data.session->Config().catalog, bind_data.schema, bind_data.table);
	auto predicates = DatabricksExpressions::TranslateTableFilters(column_ids, filters, bind_data.columns);
	if (!bind_data.extra_filter.empty()) {
		predicates.push_back(bind_data.extra_filter);
	}
	if (!predicates.empty()) {
		sql += " WHERE " + StringUtil::Join(predicates, " AND ");
	}
	return sql + bind_data.order_by_clause + bind_data.limit_clause;
}

struct DatabricksScanGlobalState : public GlobalTableFunctionState {
	DatabricksStatementResult result;
	atomic<idx_t> next_chunk {0};
	//! The result column that each output column reads
	vector<column_t> result_columns;
	idx_t max_threads = 1;

	idx_t MaxThreads() const override {
		return max_threads;
	}
};

struct DatabricksScanLocalState : public LocalTableFunctionState {
	vector<DatabricksArrowBatch> batches;
	idx_t next_batch = 0;
	//! Position in batches[next_batch - 1]. Null before the first batch
	unique_ptr<ArrowScanLocalState> position;
};

//! Filters known at plan time. input.filters also has dynamic join filters, which the warehouse does not get.
optional_ptr<TableFilterSet> StaticScanFilters(TableFunctionInitInput &input) {
	if (input.op) {
		return input.op->Cast<PhysicalTableScan>().table_filters.get();
	}
	return input.filters;
}

unique_ptr<GlobalTableFunctionState> ScanInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<DatabricksScanBindData>();
	auto result = make_uniq<DatabricksScanGlobalState>();
	vector<column_t> scanned;
	if (!bind_data.query.empty()) {
		bind_data.last_sql = bind_data.query;
		result->result = bind_data.result;
		scanned = input.column_ids;
	} else {
		bind_data.last_sql = BuildQuery(bind_data, input.column_ids, StaticScanFilters(input));
		result->result =
		    bind_data.session->Execute(context, DatabricksStatementMode::SCAN, bind_data.last_sql, bind_data.schema);
		// The statement selects exactly column_ids
		for (idx_t i = 0; i < input.column_ids.size(); i++) {
			scanned.push_back(i);
		}
	}
	if (input.projection_ids.empty()) {
		result->result_columns = std::move(scanned);
	} else {
		for (auto projection_id : input.projection_ids) {
			result->result_columns.push_back(scanned[projection_id]);
		}
	}
	if (bind_data.order_by_clause.empty()) {
		result->max_threads = std::max<idx_t>(result->result.total_chunk_count, 1);
	}
	return std::move(result);
}

unique_ptr<LocalTableFunctionState> ScanInitLocal(ExecutionContext &, TableFunctionInitInput &,
                                                  GlobalTableFunctionState *) {
	return make_uniq<DatabricksScanLocalState>();
}

//! Moves local to the start of its next batch, downloading chunks as needed. False at the end of the result.
bool NextBatch(ClientContext &context, const DatabricksScanBindData &bind_data, DatabricksScanGlobalState &global,
               DatabricksScanLocalState &local) {
	while (local.next_batch >= local.batches.size()) {
		auto chunk_index = global.next_chunk++;
		if (chunk_index >= global.result.total_chunk_count) {
			return false;
		}
		local.batches.clear();
		local.next_batch = 0;
		for (auto &payload : bind_data.session->DownloadChunk(context, global.result, chunk_index)) {
			for (auto &batch : DatabricksDecodeArrow(context, std::move(payload))) {
				local.batches.push_back(std::move(batch));
			}
		}
	}
	auto &batch = local.batches[local.next_batch++];
	local.position = make_uniq<ArrowScanLocalState>(std::move(batch.array), context);
	local.position->column_ids = global.result_columns;
	return true;
}

void ScanFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<DatabricksScanBindData>();
	auto &global = data.global_state->Cast<DatabricksScanGlobalState>();
	auto &local = data.local_state->Cast<DatabricksScanLocalState>();
	auto rows_left = [&]() {
		return local.position
		           ? NumericCast<idx_t>(local.position->chunk->arrow_array.length) - local.position->chunk_offset
		           : 0;
	};
	if (rows_left() == 0 && !NextBatch(context, bind_data, global, local)) {
		return;
	}
	auto count = std::min<idx_t>(rows_left(), STANDARD_VECTOR_SIZE);
	output.SetChildCardinality(count);
	auto &schema = local.batches[local.next_batch - 1].schema;
	ArrowTableFunction::ArrowToDuckDB(*local.position, schema.GetColumns(), output, false);
	local.position->chunk_offset += count;
}

InsertionOrderPreservingMap<string> ScanToString(TableFunctionToStringInput &input) {
	InsertionOrderPreservingMap<string> result;
	auto &bind_data = input.bind_data->Cast<DatabricksScanBindData>();
	if (!bind_data.last_sql.empty()) {
		result["SQL"] = bind_data.last_sql;
	}
	if (bind_data.query.empty()) {
		result["Table"] = bind_data.session->Config().catalog + "." + bind_data.schema + "." + bind_data.table;
	} else {
		result["Query"] = bind_data.query;
	}
	auto pushed = bind_data.order_by_clause + bind_data.limit_clause;
	StringUtil::Trim(pushed);
	if (!pushed.empty()) {
		result["Pushed Down"] = std::move(pushed);
	}
	return result;
}

bool SupportsPushdownType(const FunctionData &bind_data, idx_t column_index) {
	return bind_data.Cast<DatabricksScanBindData>().SupportsFilterPushdown(column_index);
}

void PushdownComplexFilter(ClientContext &, LogicalGet &get, FunctionData *bind_data_p,
                           vector<unique_ptr<Expression>> &filters) {
	auto &bind_data = bind_data_p->Cast<DatabricksScanBindData>();
	vector<unique_ptr<Expression>> remaining;
	for (auto &filter : filters) {
		string sql;
		if (!DatabricksExpressions::TryTranslateFilter(get, *filter, sql)) {
			remaining.push_back(std::move(filter));
			continue;
		}
		if (!bind_data.extra_filter.empty()) {
			bind_data.extra_filter += " AND ";
		}
		bind_data.extra_filter += sql;
	}
	filters = std::move(remaining);
}

optional_ptr<TableCatalogEntry> GetTableEntry(optional_ptr<const FunctionData> bind_data) {
	return bind_data ? bind_data->Cast<DatabricksScanBindData>().table_entry : nullptr;
}

virtual_column_map_t GetVirtualColumns(ClientContext &, optional_ptr<FunctionData>) {
	virtual_column_map_t result;
	result.emplace(COLUMN_IDENTIFIER_ROW_ID, TableColumn("rowid", LogicalType::BIGINT));
	return result;
}

} // namespace

void DatabricksScanFunction::SetScanCallbacks(TableFunction &function) {
	function.init_global = ScanInitGlobal;
	function.init_local = ScanInitLocal;
	function.function = ScanFunction;
	function.to_string = ScanToString;
	function.get_table_entry = GetTableEntry;
	function.projection_pushdown = true;
	function.filter_pushdown = true;
	function.filter_prune = true;
	function.supports_pushdown_type = SupportsPushdownType;
	function.pushdown_complex_filter = PushdownComplexFilter;
	function.get_virtual_columns = GetVirtualColumns;
}

DatabricksScanFunction::DatabricksScanFunction() : TableFunction(NAME, {}, ScanFunction, nullptr) {
	SetScanCallbacks(*this);
}

} // namespace duckdb
