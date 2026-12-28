#include "databricks_ddl.hpp"

#include "databricks_literal.hpp"
#include "databricks_utils.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/parser/constraints/check_constraint.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_binder/constant_binder.hpp"
#include "storage/databricks_catalog.hpp"

namespace duckdb {

//! target_type INVALID keeps the expression's own type.
static string RenderDefault(ClientContext &context, const ParsedExpression &expr, const LogicalType &target_type) {
	auto expression = expr.Copy();
	auto binder = Binder::CreateBinder(context);
	ConstantBinder constant_binder(*binder, context, "DEFAULT value");
	if (target_type.id() != LogicalTypeId::INVALID) {
		constant_binder.target_type = target_type;
	}
	auto bound = constant_binder.Bind(expression);
	// IsConsistent() rejects now() and similar, which are foldable within one query only
	if (!bound->IsFoldable() || !bound->IsConsistent()) {
		throw NotImplementedException("This DEFAULT expression is not a constant; create it with databricks_execute()");
	}
	return DatabricksLiteral::Render(ExpressionExecutor::EvaluateScalar(context, *bound));
}

static string ColumnSql(ClientContext &context, const ColumnDefinition &column, bool not_null) {
	auto sql = DatabricksQuoteIdentifier(column.Name()) + " " + DatabricksLiteral::TypeName(column.Type());
	if (not_null) {
		sql += " NOT NULL";
	}
	if (column.HasDefaultValue()) {
		sql += " DEFAULT " + RenderDefault(context, column.DefaultValue(), column.Type());
	}
	return sql;
}

//! The column an ALTER COLUMN names. Struct field paths are not supported.
static string AlteredColumn(const vector<Identifier> &column_path) {
	if (column_path.size() != 1) {
		throw NotImplementedException(
		    "Altering a struct field is not supported for Databricks tables; use databricks_execute()");
	}
	return DatabricksQuoteIdentifier(column_path[0]);
}

static string CreateTableSql(ClientContext &context, const DatabricksCatalog &catalog, const Identifier &schema,
                             CreateTableInfo &info) {
	if (info.temporary) {
		throw NotImplementedException("Temporary tables are not supported for Databricks; use databricks_execute()");
	}
	if (!info.partition_keys.empty() || !info.sort_keys.empty() || !info.options.empty()) {
		throw NotImplementedException("PARTITION BY, SORTED BY and WITH options are not supported for Databricks "
		                              "tables; use databricks_execute()");
	}
	unordered_set<idx_t> not_null;
	vector<Identifier> primary_key;
	for (auto &constraint : info.constraints) {
		switch (constraint->type) {
		case ConstraintType::NOT_NULL:
			not_null.insert(constraint->Cast<NotNullConstraint>().index.index);
			break;
		case ConstraintType::UNIQUE: {
			auto &unique = constraint->Cast<UniqueConstraint>();
			if (!unique.IsPrimaryKey()) {
				throw NotImplementedException(
				    "UNIQUE constraints are not supported for Databricks tables; use databricks_execute()");
			}
			if (unique.HasIndex()) {
				primary_key.push_back(info.columns.GetColumn(unique.GetIndex()).Name());
			} else {
				primary_key = unique.GetColumnNames();
			}
			break;
		}
		case ConstraintType::CHECK:
			throw NotImplementedException(
			    "CHECK constraints are not supported for Databricks tables; use databricks_execute()");
		case ConstraintType::FOREIGN_KEY:
			throw NotImplementedException(
			    "FOREIGN KEY constraints are not supported for Databricks tables; use databricks_execute()");
		default:
			throw NotImplementedException(
			    "This constraint is not supported for Databricks tables; use databricks_execute()");
		}
	}
	for (auto &key : primary_key) {
		not_null.insert(info.columns.GetColumn(key).Logical().index);
	}
	bool any_default = false;
	vector<string> columns;
	for (auto &column : info.columns.Logical()) {
		any_default = any_default || column.HasDefaultValue();
		auto required = not_null.find(column.Logical().index) != not_null.end();
		columns.push_back(ColumnSql(context, column, required));
	}
	if (!primary_key.empty()) {
		vector<string> keys;
		for (auto &key : primary_key) {
			keys.push_back(DatabricksQuoteIdentifier(info.columns.GetColumn(key).Name()));
		}
		columns.push_back("CONSTRAINT " + DatabricksQuoteIdentifier(info.GetTableName() + "_pk") + " PRIMARY KEY (" +
		                  StringUtil::Join(keys, ", ") + ")");
	}
	string sql = "CREATE ";
	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		sql += "OR REPLACE ";
	}
	sql += "TABLE ";
	if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
		sql += "IF NOT EXISTS ";
	}
	sql += DatabricksQualifiedName(catalog.GetConfig().catalog, schema, info.GetTableName()) + " (" +
	       StringUtil::Join(columns, ", ") + ") TBLPROPERTIES ('delta.columnMapping.mode' = 'name'";
	if (any_default) {
		sql += ", 'delta.feature.allowColumnDefaults' = 'supported'";
	}
	return sql + ")";
}

void DatabricksDdl::CreateSchema(ClientContext &context, DatabricksCatalog &catalog, CreateSchemaInfo &info) {
	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		throw NotImplementedException("CREATE OR REPLACE SCHEMA is not supported; use databricks_execute()");
	}
	string sql = "CREATE SCHEMA ";
	if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
		sql += "IF NOT EXISTS ";
	}
	sql += DatabricksQuoteIdentifier(catalog.GetConfig().catalog) + "." + DatabricksQuoteIdentifier(info.SchemaName());
	catalog.ExecuteWrite(context, sql, catalog.DefaultSchemaName());
	catalog.ClearCache();
}

void DatabricksDdl::DropSchema(ClientContext &context, DatabricksCatalog &catalog, DropInfo &info) {
	string sql = "DROP SCHEMA ";
	if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
		sql += "IF EXISTS ";
	}
	auto &schema = info.GetQualifiedName().Name();
	sql += DatabricksQuoteIdentifier(catalog.GetConfig().catalog) + "." + DatabricksQuoteIdentifier(schema);
	if (info.cascade) {
		sql += " CASCADE";
	}
	catalog.ExecuteWrite(context, sql, catalog.DefaultSchemaName());
	catalog.EraseSchema(schema);
}

void DatabricksDdl::CreateTable(ClientContext &context, DatabricksCatalog &catalog, const Identifier &schema,
                                CreateTableInfo &info) {
	catalog.ExecuteWrite(context, CreateTableSql(context, catalog, schema, info), schema.GetIdentifierName());
	catalog.InvalidateTables(schema);
}

void DatabricksDdl::DropTable(ClientContext &context, DatabricksCatalog &catalog, const Identifier &schema,
                              const Identifier &table, OnEntryNotFound if_not_found) {
	string sql = "DROP TABLE ";
	if (if_not_found == OnEntryNotFound::RETURN_NULL) {
		sql += "IF EXISTS ";
	}
	sql += DatabricksQualifiedName(catalog.GetConfig().catalog, schema, table);
	catalog.ExecuteWrite(context, sql, schema.GetIdentifierName());
	catalog.EraseTable(schema, table);
}

//! What follows ALTER TABLE <name>
static string AlterTableAction(ClientContext &context, AlterTableInfo &info) {
	switch (info.alter_table_type) {
	case AlterTableType::ADD_COLUMN: {
		auto &add = info.Cast<AddColumnInfo>();
		if (add.if_column_not_exists) {
			throw NotImplementedException("ADD COLUMN IF NOT EXISTS is not supported; use databricks_execute()");
		}
		return "ADD COLUMN " + ColumnSql(context, add.new_column, false);
	}
	case AlterTableType::REMOVE_COLUMN: {
		auto &drop = info.Cast<RemoveColumnInfo>();
		return string("DROP COLUMN ") + (drop.if_column_exists ? "IF EXISTS " : "") +
		       DatabricksQuoteIdentifier(drop.removed_column);
	}
	case AlterTableType::RENAME_COLUMN: {
		auto &rename = info.Cast<RenameColumnInfo>();
		return "RENAME COLUMN " + DatabricksQuoteIdentifier(rename.old_name) + " TO " +
		       DatabricksQuoteIdentifier(rename.new_name);
	}
	case AlterTableType::RENAME_TABLE:
		return "RENAME TO " + DatabricksQuoteIdentifier(info.Cast<RenameTableInfo>().new_table_name);
	case AlterTableType::SET_NOT_NULL:
		return "ALTER COLUMN " + AlteredColumn(info.Cast<SetNotNullInfo>().column_path) + " SET NOT NULL";
	case AlterTableType::DROP_NOT_NULL:
		return "ALTER COLUMN " + AlteredColumn(info.Cast<DropNotNullInfo>().column_path) + " DROP NOT NULL";
	case AlterTableType::SET_DEFAULT: {
		auto &set = info.Cast<SetDefaultInfo>();
		auto column = "ALTER COLUMN " + AlteredColumn(set.column_path);
		if (!set.expression) {
			return column + " DROP DEFAULT";
		}
		return column + " SET DEFAULT " + RenderDefault(context, *set.expression, LogicalType::INVALID);
	}
	case AlterTableType::ALTER_COLUMN_TYPE: {
		auto &change = info.Cast<ChangeColumnTypeInfo>();
		return "ALTER COLUMN " + AlteredColumn(change.column_path) + " TYPE " +
		       DatabricksLiteral::TypeName(change.target_type);
	}
	default:
		throw NotImplementedException(
		    "This ALTER TABLE is not supported for Databricks tables; use databricks_execute()");
	}
}

void DatabricksDdl::Alter(ClientContext &context, DatabricksCatalog &catalog, const Identifier &schema,
                          AlterTableInfo &info) {
	auto table = DatabricksQualifiedName(catalog.GetConfig().catalog, schema, info.GetQualifiedName().Name());
	// The new name of a renamed table is resolved in the statement's schema
	catalog.ExecuteWrite(context, "ALTER TABLE " + table + " " + AlterTableAction(context, info),
	                     schema.GetIdentifierName());
	catalog.InvalidateTables(schema);
}

} // namespace duckdb
