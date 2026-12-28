#pragma once

#include "duckdb/common/enums/on_entry_not_found.hpp"
#include "duckdb/common/identifier.hpp"

namespace duckdb {
class ClientContext;
class DatabricksCatalog;
struct AlterTableInfo;
struct CreateSchemaInfo;
struct CreateTableInfo;
struct DropInfo;

struct DatabricksDdl {
	static void CreateSchema(ClientContext &context, DatabricksCatalog &catalog, CreateSchemaInfo &info);
	static void DropSchema(ClientContext &context, DatabricksCatalog &catalog, DropInfo &info);
	static void CreateTable(ClientContext &context, DatabricksCatalog &catalog, const Identifier &schema,
	                        CreateTableInfo &info);
	static void DropTable(ClientContext &context, DatabricksCatalog &catalog, const Identifier &schema,
	                      const Identifier &table, OnEntryNotFound if_not_found);
	static void Alter(ClientContext &context, DatabricksCatalog &catalog, const Identifier &schema,
	                  AlterTableInfo &info);
};

} // namespace duckdb
