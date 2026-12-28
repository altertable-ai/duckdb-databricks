# DuckDB's build includes this file to find the extensions to build
duckdb_extension_load(databricks
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
)
