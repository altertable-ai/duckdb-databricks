#pragma once

#include "databricks_config.hpp"
#include "databricks_statement.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "storage/databricks_schema_set.hpp"

namespace duckdb {

class DatabricksCatalog : public Catalog {
public:
	//! attached_schema is the only schema to expose. Empty means every schema except information_schema.
	DatabricksCatalog(AttachedDatabase &db, DatabricksConfig config, string attached_schema, ClientContext &context);
	~DatabricksCatalog() override;

	static constexpr const char *CATALOG_TYPE = "databricks";

	static DatabricksCatalog &GetAttachedDatabase(ClientContext &context, const string &database_name,
	                                              const string &function_name);

	const DatabricksConfig &GetConfig() const {
		return session->Config();
	}
	const string &GetAttachedSchema() const {
		return attached_schema;
	}
	shared_ptr<DatabricksSession> GetSession() {
		return session;
	}
	void ThrowIfReadOnly() const;
	//! Runs SQL, then records that this transaction wrote to the warehouse.
	DatabricksStatementResult ExecuteWrite(ClientContext &context, const string &sql, const string &schema);
	void ClearCache();
	//! Lists the tables of one schema again on their next use. The schema list stays.
	void InvalidateTables(const Identifier &schema_name);
	void EraseSchema(const Identifier &schema_name);
	void EraseTable(const Identifier &schema_name, const Identifier &table_name);
	//! Keeps entries alive until every transaction that could have seen them has ended
	void RetireEntries(vector<shared_ptr<CatalogEntry>> entries);

	void Initialize(bool load_builtin) override;
	string GetCatalogType() override {
		return CATALOG_TYPE;
	}
	string DefaultSchemaName() const {
		return attached_schema.empty() ? "default" : attached_schema;
	}
	optional<Identifier> GetDefaultSchema() const override {
		return Identifier(DefaultSchemaName());
	}
	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) override;
	void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) override;
	optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup,
	                                              OnEntryNotFound if_not_found) override;
	PhysicalOperator &PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner, LogicalCreateTable &op,
	                                    PhysicalOperator &plan) override;
	PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                             optional_ptr<PhysicalOperator> plan) override;
	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op) override;
	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op) override;
	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner, LogicalMergeInto &op,
	                                PhysicalOperator &plan) override;
	unique_ptr<LogicalOperator> BindCreateIndex(Binder &binder, CreateStatement &stmt, TableCatalogEntry &table,
	                                            unique_ptr<LogicalOperator> plan) override;
	unique_ptr<LogicalOperator> BindAlterAddIndex(Binder &binder, TableCatalogEntry &table_entry,
	                                              unique_ptr<LogicalOperator> plan,
	                                              unique_ptr<CreateIndexInfo> create_info,
	                                              unique_ptr<AlterTableInfo> alter_info) override;
	DatabaseSize GetDatabaseSize(ClientContext &context) override;
	bool InMemory() override {
		return false;
	}
	string GetDBPath() override {
		return GetConfig().base_url + "/" + GetConfig().catalog;
	}

private:
	void DropSchema(ClientContext &context, DropInfo &info) override;

	const string attached_schema;
	shared_ptr<DatabricksSession> session;
	DatabricksSchemaSet schemas;
};

} // namespace duckdb
