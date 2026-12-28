#include "storage/databricks_catalog.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/storage/database_size.hpp"
#include "databricks_ddl.hpp"
#include "storage/databricks_dml.hpp"
#include "storage/databricks_insert.hpp"
#include "storage/databricks_schema_entry.hpp"
#include "storage/databricks_transaction.hpp"

namespace duckdb {

DatabricksCatalog::DatabricksCatalog(AttachedDatabase &db, DatabricksConfig config, string attached_schema_p,
                                     ClientContext &context)
    : Catalog(db), attached_schema(std::move(attached_schema_p)),
      session(make_shared_ptr<DatabricksSession>(std::move(config))), schemas(*this) {
	auto &name = GetConfig().catalog;
	auto catalogs =
	    session->Execute(context, DatabricksStatementMode::SMALL,
	                     "SELECT catalog_name FROM system.information_schema.catalogs WHERE catalog_name = :catalog",
	                     DefaultSchemaName(), {{"catalog", name}});
	if (catalogs.rows.empty()) {
		throw BinderException("Databricks catalog \"%s\" was not found", name);
	}
	if (!attached_schema.empty()) {
		schemas.Load(context);
		if (!schemas.Find(Identifier(attached_schema))) {
			throw BinderException("Databricks schema \"%s\" was not found in catalog \"%s\"", attached_schema, name);
		}
	}
}

DatabricksCatalog::~DatabricksCatalog() = default;

DatabricksCatalog &DatabricksCatalog::GetAttachedDatabase(ClientContext &context, const string &database_name,
                                                          const string &function_name) {
	auto database = DatabaseManager::Get(context).GetDatabase(context, Identifier(database_name));
	if (!database) {
		throw BinderException("Failed to find attached database \"%s\" referenced in %s", database_name, function_name);
	}
	auto &catalog = database->GetCatalog();
	if (catalog.GetCatalogType() != CATALOG_TYPE) {
		throw BinderException("Attached database \"%s\" is not a Databricks database", database_name);
	}
	return catalog.Cast<DatabricksCatalog>();
}

void DatabricksCatalog::Initialize(bool) {
}

optional_ptr<CatalogEntry> DatabricksCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	DatabricksDdl::CreateSchema(transaction.GetContext(), *this, info);
	return schemas.GetEntry(transaction.GetContext(), info.SchemaName());
}

void DatabricksCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	DatabricksDdl::DropSchema(context, *this, info);
}

void DatabricksCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	schemas.Scan(context, [&](CatalogEntry &entry) { callback(entry.Cast<SchemaCatalogEntry>()); });
}

optional_ptr<SchemaCatalogEntry> DatabricksCatalog::LookupSchema(CatalogTransaction transaction,
                                                                 const EntryLookupInfo &schema_lookup,
                                                                 OnEntryNotFound if_not_found) {
	auto entry = schemas.GetEntry(transaction.GetContext(), Identifier(schema_lookup.GetEntryName()));
	if (!entry) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		throw BinderException("Databricks schema \"%s\" was not found in catalog \"%s\"", schema_lookup.GetEntryName(),
		                      GetConfig().catalog);
	}
	return &entry->Cast<SchemaCatalogEntry>();
}

void DatabricksCatalog::ThrowIfReadOnly() const {
	if (GetAttached().IsReadOnly()) {
		throw InvalidInputException("Cannot write to a read-only Databricks database");
	}
}

DatabricksStatementResult DatabricksCatalog::ExecuteWrite(ClientContext &context, const string &sql,
                                                          const string &schema) {
	ThrowIfReadOnly();
	auto result = session->Execute(context, DatabricksStatementMode::SMALL, sql, schema);
	DatabricksTransaction::Get(context, *this).MarkWritten();
	return result;
}

void DatabricksCatalog::ClearCache() {
	schemas.ClearEntries();
}

void DatabricksCatalog::EraseSchema(const Identifier &schema_name) {
	schemas.Erase(schema_name);
}

void DatabricksCatalog::EraseTable(const Identifier &schema_name, const Identifier &table_name) {
	auto schema = schemas.Find(schema_name);
	if (schema) {
		schema->Cast<DatabricksSchemaEntry>().Tables().Erase(table_name);
	}
}

void DatabricksCatalog::InvalidateTables(const Identifier &schema_name) {
	auto schema = schemas.Find(schema_name);
	if (schema) {
		schema->Cast<DatabricksSchemaEntry>().Tables().ClearEntries();
	}
}

void DatabricksCatalog::RetireEntries(vector<shared_ptr<CatalogEntry>> entries) {
	GetAttached().GetTransactionManager().Cast<DatabricksTransactionManager>().RetireEntries(std::move(entries));
}

[[noreturn]] static void ThrowWriteNotImplemented(const string &statement) {
	throw NotImplementedException("%s is not supported for Databricks tables; use databricks_execute()", statement);
}

PhysicalOperator &DatabricksCatalog::PlanCreateTableAs(ClientContext &, PhysicalPlanGenerator &planner,
                                                       LogicalCreateTable &op, PhysicalOperator &plan) {
	ThrowIfReadOnly();
	auto create_info = unique_ptr_cast<CreateInfo, CreateTableInfo>(std::move(op.info->base));
	vector<DatabricksInsertColumn> columns;
	for (auto &column : create_info->columns.Logical()) {
		columns.push_back({column.Name(), columns.size()});
	}
	auto table_name = create_info->GetTableName();
	auto &insert = planner.Make<DatabricksInsert>(op, *this, op.schema.name, std::move(table_name), std::move(columns),
	                                              std::move(create_info));
	insert.children.push_back(plan);
	return insert;
}
PhysicalOperator &DatabricksCatalog::PlanInsert(ClientContext &, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                                optional_ptr<PhysicalOperator> plan) {
	ThrowIfReadOnly();
	if (op.return_chunk) {
		throw NotImplementedException(
		    "RETURNING is not supported for Databricks tables; use databricks_execute() with MERGE");
	}
	if (op.on_conflict_info.action_type != OnConflictAction::THROW) {
		throw NotImplementedException(
		    "ON CONFLICT is not supported for Databricks tables; use databricks_execute() with MERGE");
	}
	if (!plan) {
		throw NotImplementedException("INSERT is not supported for Databricks tables; use databricks_execute()");
	}
	auto &insert = planner.Make<DatabricksInsert>(op, *this, op.table.schema.name, op.table.name,
	                                              DatabricksInsert::GetInsertColumns(op));
	insert.children.push_back(*plan);
	return insert;
}
PhysicalOperator &DatabricksCatalog::PlanDelete(ClientContext &, PhysicalPlanGenerator &planner, LogicalDelete &op) {
	ThrowIfReadOnly();
	return planner.Make<DatabricksDml>(op, *this, op.table.schema.name, DatabricksDml::DeleteSql(op));
}
PhysicalOperator &DatabricksCatalog::PlanDelete(ClientContext &, PhysicalPlanGenerator &, LogicalDelete &,
                                                PhysicalOperator &) {
	ThrowWriteNotImplemented("DELETE");
}
PhysicalOperator &DatabricksCatalog::PlanUpdate(ClientContext &, PhysicalPlanGenerator &planner, LogicalUpdate &op) {
	ThrowIfReadOnly();
	return planner.Make<DatabricksDml>(op, *this, op.table.schema.name, DatabricksDml::UpdateSql(op));
}
PhysicalOperator &DatabricksCatalog::PlanUpdate(ClientContext &, PhysicalPlanGenerator &, LogicalUpdate &,
                                                PhysicalOperator &) {
	ThrowWriteNotImplemented("UPDATE");
}
PhysicalOperator &DatabricksCatalog::PlanMergeInto(ClientContext &, PhysicalPlanGenerator &, LogicalMergeInto &,
                                                   PhysicalOperator &) {
	ThrowWriteNotImplemented("MERGE");
}

unique_ptr<LogicalOperator> DatabricksCatalog::BindCreateIndex(Binder &, CreateStatement &, TableCatalogEntry &,
                                                               unique_ptr<LogicalOperator>) {
	ThrowWriteNotImplemented("Indexes");
}
unique_ptr<LogicalOperator> DatabricksCatalog::BindAlterAddIndex(Binder &, TableCatalogEntry &,
                                                                 unique_ptr<LogicalOperator>,
                                                                 unique_ptr<CreateIndexInfo>,
                                                                 unique_ptr<AlterTableInfo>) {
	ThrowWriteNotImplemented("Indexes");
}

DatabaseSize DatabricksCatalog::GetDatabaseSize(ClientContext &) {
	return DatabaseSize();
}

} // namespace duckdb
