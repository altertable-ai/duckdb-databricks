#include "databricks_address.hpp"

#include <algorithm>
#include <cstdint>
#include <iterator>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <netinet/in.h>
#include <sys/socket.h>
#endif

namespace duckdb {

namespace {

struct Ipv4Range {
	uint32_t network;
	uint32_t prefix_length;
};

constexpr Ipv4Range NOT_PUBLIC[] = {
    {0x00000000, 8},  // 0.0.0.0/8, this host
    {0x0A000000, 8},  // 10.0.0.0/8, private
    {0x64400000, 10}, // 100.64.0.0/10, shared between a provider and its customers
    {0x7F000000, 8},  // 127.0.0.0/8, loopback
    {0xA83F8110, 32}, // 168.63.129.16, the Azure platform endpoint
    {0xA9FE0000, 16}, // 169.254.0.0/16, link-local and cloud metadata
    {0xAC100000, 12}, // 172.16.0.0/12, private
    {0xC0000000, 24}, // 192.0.0.0/24, protocol assignments
    {0xC0A80000, 16}, // 192.168.0.0/16, private
    {0xC6120000, 15}, // 198.18.0.0/15, benchmarking
    {0xE0000000, 3},  // 224.0.0.0/3, multicast, reserved, and broadcast
};

bool IsPublicIpv4(const uint8_t *bytes) {
	auto address = uint32_t(bytes[0]) << 24 | uint32_t(bytes[1]) << 16 | uint32_t(bytes[2]) << 8 | uint32_t(bytes[3]);
	return std::none_of(std::begin(NOT_PUBLIC), std::end(NOT_PUBLIC), [&](const Ipv4Range &range) {
		return (address ^ range.network) >> (32 - range.prefix_length) == 0;
	});
}

template <size_t N>
bool HasPrefix(const uint8_t *bytes, const uint8_t (&prefix)[N]) {
	return std::equal(prefix, prefix + N, bytes);
}

bool IsPublicIpv6(const uint8_t *bytes) {
	// ::ffff:0:0/96 is IPv4 itself, and 64:ff9b::/96 reaches IPv4 through a NAT64 gateway
	constexpr uint8_t mapped[] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF};
	constexpr uint8_t nat64[] = {0, 0x64, 0xFF, 0x9B, 0, 0, 0, 0, 0, 0, 0, 0};
	if (HasPrefix(bytes, mapped) || HasPrefix(bytes, nat64)) {
		return IsPublicIpv4(bytes + 12);
	}
	// Teredo and 6to4 tunnel to an IPv4 address that is part of the IPv6 address
	constexpr uint8_t teredo[] = {0x20, 0x01, 0, 0};
	constexpr uint8_t six_to_four[] = {0x20, 0x02};
	if (HasPrefix(bytes, teredo) || HasPrefix(bytes, six_to_four)) {
		return false;
	}
	// 2000::/3 holds every global unicast address
	return (bytes[0] & 0xE0) == 0x20;
}

} // namespace

bool DatabricksIsPublicAddress(const sockaddr &address) {
	if (address.sa_family == AF_INET) {
		auto &ipv4 = reinterpret_cast<const sockaddr_in &>(address);
		return IsPublicIpv4(reinterpret_cast<const uint8_t *>(&ipv4.sin_addr));
	}
	if (address.sa_family == AF_INET6) {
		auto &ipv6 = reinterpret_cast<const sockaddr_in6 &>(address);
		return IsPublicIpv6(reinterpret_cast<const uint8_t *>(&ipv6.sin6_addr));
	}
	return false;
}

} // namespace duckdb
