// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_PICK_ADDRESS_H
#define CEPH_PICK_ADDRESS_H

#include <string>
#include <list>

#include "include/common_fwd.h"

struct entity_addr_t;
class entity_addrvec_t;


// 选择公共通信地址，向量接口要求三种地址用途恰选其一。
#define CEPH_PICK_ADDRESS_PUBLIC      0x01
// 选择集群内部通信地址，缺少集群网段时可沿用公共网段。
#define CEPH_PICK_ADDRESS_CLUSTER     0x02
// 请求传统消息协议的端点，可与第二版同时启用。
#define CEPH_PICK_ADDRESS_MSGR1       0x04
// 请求第二版消息协议，双协议时同一 IP 先列第二版。
#define CEPH_PICK_ADDRESS_MSGR2       0x08
// 要求生成 IPv4 地址，显式指定地址族会跳过配置中的族选择。
#define CEPH_PICK_ADDRESS_IPV4        0x10
// 要求生成 IPv6 地址，可与 IPv4 合用。
#define CEPH_PICK_ADDRESS_IPV6        0x20
// 双栈时将 IPv4 排在前面，未指定地址族时由配置重定此位。
#define CEPH_PICK_ADDRESS_PREFER_IPV4 0x40
// 同时生成两版消息端点时按协议写入监视器默认端口。
#define CEPH_PICK_ADDRESS_DEFAULT_MON_PORTS  0x80
// 单独读取公共监听地址，未配置具体 IP 时返回 -ENOENT。
#define CEPH_PICK_ADDRESS_PUBLIC_BIND 0x100

// 非 Crimson 的双参数入口按需回填配置，允许同时请求公共和集群地址。
#ifndef WITH_CRIMSON
/*
  Pick addresses based on subnets if needed.

  If an address is not explicitly given, and a list of subnets is
  given, find an assigned IP address in the subnets and set that.

  cluster_addr is set based on cluster_network, public_addr is set
  based on public_network.

  cluster_network and public_network are a list of ip/prefix pairs.

  All IP addresses assigned to all local network interfaces are
  potential matches.

  If multiple IP addresses match the subnet, one of them will be
  picked, effectively randomly.

  This function will exit on error.
 */
void pick_addresses(CephContext *cct, int needs);

#endif	// !WITH_CRIMSON

// 自行枚举和释放接口，成功返回零，负值时调用方应放弃输出。
int pick_addresses(CephContext *cct, unsigned flags, entity_addrvec_t *addrs,
		   int preferred_numa_node = -1);
// 借用调用方的接口链并重建地址向量，首选节点为负数表示无 NUMA 偏好。
int pick_addresses(CephContext *cct, unsigned flags, struct ifaddrs *ifa,
		   entity_addrvec_t *addrs,
		   int preferred_numa_node = -1);

// 按完整 IP 寻找首个匹配接口，枚举失败或无匹配时返回空串。
/**
 * Find a network interface whose address matches the address/netmask
 * in `network`.
 */
std::string pick_iface(CephContext *cct, const struct sockaddr_storage &network);

// 命中时把候选列表中的原地址复制给 match，保留其端口和消息类型。
/**
 * check for a locally configured address
 *
 * check if any of the listed addresses is configured on the local host.
 *
 * @param cct context
 * @param ls list of addresses
 * @param match [out] pointer to match, if an item in @a ls is found configured locally.
 */
bool have_local_addr(CephContext *cct, const std::list<entity_addr_t>& ls, entity_addr_t *match);

// 返回指向接口链内部的借用地址，释放链后失效，同分保留先遇到的正分项。
// 只指定接口名而不提供网段会终止进程，空网段列表也不会按地址族过滤。
/**
 * filter the addresses in @c ifa with specified interfaces, networks and IPv
 *
 * @param cct
 * @param ifa a list of network interface addresses to be filtered
 * @param ipv bitmask of CEPH_PICK_ADDRESS_IPV4 and CEPH_PICK_ADDRESS_IPV6.
 *        it is used to filter the @c networks
 * @param networks a comma separated list of networks as the allow list. only
 *        the addresses in the specified networks are allowed. all addresses
 *        are accepted if it is empty.
 * @param interfaces a comma separated list of interfaces for the allow list.
 *        all addresses are accepted if it is empty
 * @param exclude_lo_iface filter out network interface named "lo"
 */
const struct sockaddr *find_ip_in_subnet_list(
  CephContext *cct,
  const struct ifaddrs *ifa,
  unsigned ipv,
  const std::string &networks,
  const std::string &interfaces,
  int numa_node=-1);

// 查询设备所在节点，返回值表示读取状态，输出为 -2 表示聚合端口发生节点冲突。
int get_iface_numa_node(
  const std::string& iface,
  int *node);

// 要求至少一个网段，按接口选址规则检查给定地址能否匹配其中任一项。
bool is_addr_in_subnet(
  CephContext *cct,
  const std::string &networks,
  const entity_addr_t &addr);

#endif
