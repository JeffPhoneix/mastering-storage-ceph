#ifndef CEPH_IPADDR_H
#define CEPH_IPADDR_H

class entity_addr_t;

/*
 * Check if an IP address that is in the wanted subnet.
 */
// 选址时排除无地址或地址族不同的接口，再按相同前缀位数比较两端。
bool matches_ipv4_in_subnet(const struct ifaddrs& addrs,
                            const struct sockaddr_in* net,
                            unsigned int prefix_len);
// IPv6 接口还要排除链路本地地址，即使前缀相同也不入选。
bool matches_ipv6_in_subnet(const struct ifaddrs& addrs,
                            const struct sockaddr_in6* net,
                            unsigned int prefix_len);

/*
 * Validate and parse IPv4 or IPv6 network
 *
 * Given a network (e.g. "192.168.0.0/24") and pointers to a sockaddr_storage
 * struct and an unsigned int:
 *
 * if the network string is valid, return true and populate sockaddr_storage
 * and prefix_len;
 *
 * if the network string is invalid, return false.
 */
// 前缀长度以位计，地址解析失败前可能已写入长度，只有成功时才能使用两项输出。
// 解析成功也未校验地址族对应的位数上限，例如 IPv4 的 /33 在计算掩码时按 /32 处理。
bool parse_network(const char *s,
		   struct sockaddr_storage *network,
		   unsigned int *prefix_len);
// 先解析到临时套接字地址，成功后才写入旧版类型标记和地址。
bool parse_network(const char *s,
		   entity_addr_t *network,
		   unsigned int *prefix_len);

// 保留前缀高位并清零主机位，超过一百二十八位按完整地址处理。
void netmask_ipv6(const struct in6_addr *addr,
		  unsigned int prefix_len,
		  struct in6_addr *out);

// 掩码按网络字节序应用，零位清空地址，至少三十二位保留全部位。
void netmask_ipv4(const struct in_addr *addr,
		  unsigned int prefix_len,
		  struct in_addr *out);

// 权限检查只比较同族地址的网络部分，不把端口或连接标识纳入前缀。
bool network_contains(
	const struct entity_addr_t& network,
	unsigned int prefix_len,
	const struct entity_addr_t& addr);

#endif
