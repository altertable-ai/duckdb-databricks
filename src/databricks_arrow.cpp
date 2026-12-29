#include "databricks_arrow.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/function/table/arrow.hpp"

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>

namespace duckdb {

//! Arrow's own message is left out because it can quote bytes of the response, which may not come from Databricks
[[noreturn]] static void ThrowInvalidStream() {
	throw IOException("Databricks transport error during chunk download: the response is not a valid Arrow stream");
}

vector<DatabricksArrowBatch> DatabricksDecodeArrow(ClientContext &context, string bytes) {
	auto buffer = arrow::Buffer::FromString(std::move(bytes));
	auto input = std::make_shared<arrow::io::BufferReader>(buffer);
	auto opened = arrow::ipc::RecordBatchStreamReader::Open(input);
	if (!opened.ok()) {
		ThrowInvalidStream();
	}
	auto &reader = *opened;
	vector<DatabricksArrowBatch> batches;
	while (true) {
		std::shared_ptr<arrow::RecordBatch> batch;
		if (!reader->ReadNext(&batch).ok()) {
			ThrowInvalidStream();
		}
		if (!batch) {
			break;
		}
		if (batch->num_rows() == 0) {
			continue;
		}
		DatabricksArrowBatch decoded;
		decoded.array = make_uniq<ArrowArrayWrapper>();
		ArrowSchemaWrapper schema;
		if (!arrow::ExportRecordBatch(*batch, &decoded.array->arrow_array, &schema.arrow_schema).ok()) {
			ThrowInvalidStream();
		}
		ArrowTableFunction::PopulateArrowTableSchema(context, decoded.schema, schema.arrow_schema);
		batches.push_back(std::move(decoded));
	}
	return batches;
}

} // namespace duckdb
