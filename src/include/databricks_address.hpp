#pragma once

struct sockaddr;

namespace duckdb {

//! False for loopback, link-local, private, and cloud metadata addresses, and for anything that is not IPv4 or IPv6
bool DatabricksIsPublicAddress(const sockaddr &address);

} // namespace duckdb
