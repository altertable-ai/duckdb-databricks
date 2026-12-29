PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Configuration of extension
EXT_NAME=databricks
EXT_CONFIG=${PROJ_DIR}extension_config.cmake

# Include the Makefile from extension-ci-tools
include extension-ci-tools/makefiles/duckdb_extension.Makefile

.PHONY: test-fake test-public-addresses smoke
test-fake:
	$(PROJ_DIR)scripts/test_with_fake.sh

# Needs a build with EXT_FLAGS=-DDUCKDB_DATABRICKS_PUBLIC_ADDRESSES_ONLY=ON. The proxy must not be used.
test-public-addresses:
	DATABRICKS_PUBLIC_ADDRESSES_ONLY=1 http_proxy=http://127.0.0.1:9 \
		$(PROJ_DIR)build/release/test/unittest "test/sql/public_addresses/*"

smoke:
	$(PROJ_DIR)scripts/test_with_databricks.sh