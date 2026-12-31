// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2012 Inktank
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/pick_address.h"

#include <bitset>
#include <ifaddrs.h> // for struct ifaddrs
#include <netdb.h>
#include <netinet/in.h>
#ifdef _WIN32
#include <ws2ipdef.h>
#else
#include <arpa/inet.h> // inet_pton()
#include <net/if.h> // IFF_UP
#endif
#include <string>
#include <string.h>
#include <vector>

#include <boost/algorithm/string/predicate.hpp>
#include <fmt/format.h>

#include "include/ipaddr.h"
#include "include/str_list.h"
#include "common/ceph_context.h"
#ifndef WITH_CRIMSON
#include "common/config.h"
#include "common/config_obs.h"
#endif
#include "common/debug.h"
#include "common/errno.h"
#include "common/numa.h"
#include "common/safe_io.h"

#ifndef HAVE_IN_ADDR_T
typedef uint32_t in_addr_t;
#endif

#ifndef IN_LOOPBACKNET
#define IN_LOOPBACKNET 127
#endif

#define dout_subsys ceph_subsys_

using std::string;
using std::vector;

namespace {

// 按完整接口名匹配白名单，名称前缀相同不足以命中。
bool matches_with_name(const ifaddrs& ifa, const std::string& if_name)
{
  return if_name.compare(ifa.ifa_name) == 0;
}

// 将地址分为回环、非回环和不支持的地址族，供评分阶段区分。
static int is_loopback_addr(sockaddr* addr)
{
  // IPv4 按首字节判断整个回环网段。
  if (addr->sa_family == AF_INET) {
    const sockaddr_in* sin = (struct sockaddr_in *)(addr);
    // 先转成主机字节序，再右移取最高八位。
    const in_addr_t net = ntohl(sin->sin_addr.s_addr) >> IN_CLASSA_NSHIFT;
    return net == IN_LOOPBACKNET ? 1 : 0;
  // IPv6 使用完整地址判断是否为回环地址。
  } else if (addr->sa_family == AF_INET6) {
    sockaddr_in6* sin6 = (struct sockaddr_in6 *)(addr);
    return IN6_IS_ADDR_LOOPBACK(&sin6->sin6_addr) ? 1 : 0;
  } else {
    // 其他地址族无法作为消息端点，交由评分函数淘汰。
    return -1;
  }
}

// 把接口启用状态和地址是否回环折算为可比较的基础分。
static int grade_addr(const ifaddrs& ifa)
{
  // 没有地址的记录直接淘汰，避免解引用空指针。
  if (ifa.ifa_addr == nullptr) {
    return -1;
  }
  int score = 0;
  // 启用接口加四分，优先级高于非回环与 NUMA 两项加分之和。
  if (ifa.ifa_flags & IFF_UP) {
    score += 4;
  }
  // 按地址本身识别回环，不依赖接口是否名为 lo。
  switch (is_loopback_addr(ifa.ifa_addr)) {
  case 0:
    // prefer non-loopback addresses
    // 非回环地址加两分，足以压过单独的节点偏好。
    score += 2;
    break;
  case 1:
    // 回环保留已有分数，仍可能在没有更优候选时入选。
    score += 0;
    break;
  default:
    // 不支持的地址族即使接口已启用也要排除。
    score = -1;
    break;
  }
  return score;
}

// 按目标网段的地址族分派前缀比较，同时遵守调用方请求的族掩码。
bool matches_with_net(const ifaddrs& ifa,
                      const sockaddr* net,
                      unsigned int prefix_len,
                      unsigned ipv)
{
  switch (net->sa_family) {
  case AF_INET:
    // 允许 IPv4 时才检查接口是否具有匹配的 IPv4 前缀。
    if (ipv & CEPH_PICK_ADDRESS_IPV4) {
      return matches_ipv4_in_subnet(ifa, (struct sockaddr_in*)net, prefix_len);
    }
    break;
  case AF_INET6:
    // 允许 IPv6 时进入会排除链路本地地址的接口比较。
    if (ipv & CEPH_PICK_ADDRESS_IPV6) {
      return matches_ipv6_in_subnet(ifa, (struct sockaddr_in6*)net, prefix_len);
    }
    break;
  }
  // 未请求的地址族和无法识别的网段均不匹配。
  return false;
}

// 把当前白名单项解析成网络地址和位数，再与一条接口记录比较。
bool matches_with_net(CephContext *cct,
                      const ifaddrs& ifa,
                      const std::string& s,
                      unsigned ipv)
{
  struct sockaddr_storage net;
  unsigned int prefix_len;
  // 遇到无法解析的网段会终止进程，调用方收不到普通的不匹配结果。
  if (!parse_network(s.c_str(), &net, &prefix_len)) {
    lderr(cct) << "unable to parse network: " << s << dendl;
    exit(1);
  }
  // 解析出的地址存放在栈上，仅在这次同步比较期间借用。
  return matches_with_net(ifa, (sockaddr*)&net, prefix_len, ipv);
}

// 节点偏好只提供一分，不能改变接口启用状态或回环属性决定的优先级。
int grade_with_numa_node(const ifaddrs& ifa, int numa_node)
{
// Crimson 和 Windows 跳过节点评分，其他构建也只在指定非负节点且查询成功并相等时加分。
#if defined(WITH_CRIMSON) || defined(_WIN32)
  return 0;
#else
  if (numa_node < 0) {
    return 0;
  }
  int if_node = -1;
  int r = get_iface_numa_node(ifa.ifa_name, &if_node);
  if (r < 0) {
    return 0;
  }
  return if_node == numa_node ? 1 : 0;
#endif
}
}

// 在调用方持有的接口链上筛选最高分地址，不复制套接字存储。
const struct sockaddr *find_ip_in_subnet_list(
  CephContext *cct,
  const struct ifaddrs *ifa,
  unsigned ipv,
  const std::string &networks,
  const std::string &interfaces,
  int numa_node)
{
  // 分别拆开接口名和网段，两组限制都需满足，组内任意一项命中即可。
  const auto ifs = get_str_list(interfaces);
  const auto nets = get_str_list(networks);
  // 单独给出接口名被视为配置错误，不能用它代替网段。
  if (!ifs.empty() && nets.empty()) {
      lderr(cct) << "interface names specified but not network names" << dendl;
      exit(1);
  }

  // 以零为门槛，全程没有正分候选时返回空指针。
  int best_score = 0;
  const sockaddr* best_addr = nullptr;
  // 按系统枚举顺序逐条检查，同一接口上的不同地址各自评分。
  for (const auto* addr = ifa; addr != nullptr; addr = addr->ifa_next) {
    // 指定接口列表后，未命中任何名称就跳过该地址。
    if (!ifs.empty() &&
	std::none_of(std::begin(ifs), std::end(ifs),
                     [&](const auto& if_name) {
                       return matches_with_name(*addr, if_name);
                     })) {
      continue;
    }
    // 网段列表为空时跳过整组比较，地址族掩码也只在这组比较中生效。
    if (!nets.empty() &&
	std::none_of(std::begin(nets), std::end(nets),
                     [&](const auto& net) {
                       return matches_with_net(cct, *addr, net, ipv);
                     })) {
      continue;
    }
    // 先算基础分，排除无地址和非 IP 记录后再查询设备节点。
    int score = grade_addr(*addr);
    if (score < 0) {
      continue;
    }
    // 节点相同只用于区分基础分相同的候选。
    score += grade_with_numa_node(*addr, numa_node);
    // 严格高于当前最高分才替换，同分保留先遇到的地址。
    if (score > best_score) {
      best_score = score;
      // 记录接口链内的地址指针，调用方须在释放链之前消费。
      best_addr = addr->ifa_addr;
    }
  }
  return best_addr;
}

// 非 Crimson 的配置回填路径临时注册只跟踪目标键的观察者，回调本身不修改配置。
// 每次回填同时允许两种地址族，将胜出地址转为数字主机串，未命中或转换失败时退出。
// 先注册栈上观察者，再写入配置并应用变更，返回前注销以免配置层保留悬空指针。
// 双参数入口共用一次接口枚举，枚举失败时退出，正常离开作用域时归还接口链。
// 只补齐请求中 IP 为空且有可用网段的地址，集群网段缺失时沿用公共网段及接口限制。
#ifndef WITH_CRIMSON
// observe this change
struct Observer : public md_config_obs_t {
  const std::string key;
  explicit Observer(const char *c) : key(c) {}

  std::vector<std::string> get_tracked_keys() const noexcept override {
    return std::vector<std::string>{key};
  }
  void handle_conf_change(const ConfigProxy& conf,
			  const std::set <std::string> &changed) override {
    // do nothing.
  }
};

static void fill_in_one_address(CephContext *cct,
				const struct ifaddrs *ifa,
				const string &networks,
				const string &interfaces,
				const char *conf_var,
				int numa_node = -1)
{
  const struct sockaddr *found = find_ip_in_subnet_list(
    cct,
    ifa,
    CEPH_PICK_ADDRESS_IPV4|CEPH_PICK_ADDRESS_IPV6,
    networks,
    interfaces,
    numa_node);
  if (!found) {
    lderr(cct) << "unable to find any IP address in networks '" << networks
	       << "' interfaces '" << interfaces << "'" << dendl;
    exit(1);
  }

  char buf[INET6_ADDRSTRLEN];
  int err;

  err = getnameinfo(found,
		    (found->sa_family == AF_INET)
		    ? sizeof(struct sockaddr_in)
		    : sizeof(struct sockaddr_in6),

		    buf, sizeof(buf),
		    nullptr, 0,
		    NI_NUMERICHOST);
  if (err != 0) {
    lderr(cct) << "unable to convert chosen address to string: " << gai_strerror(err) << dendl;
    exit(1);
  }

  Observer obs(conf_var);

  cct->_conf.add_observer(&obs);

  cct->_conf.set_val_or_die(conf_var, buf);
  cct->_conf.apply_changes(nullptr);

  cct->_conf.remove_observer(&obs);
}

void pick_addresses(CephContext *cct, int needs)
{
  auto public_addr = cct->_conf.get_val<entity_addr_t>("public_addr");
  auto public_network = cct->_conf.get_val<std::string>("public_network");
  auto public_network_interface =
    cct->_conf.get_val<std::string>("public_network_interface");
  auto cluster_addr = cct->_conf.get_val<entity_addr_t>("cluster_addr");
  auto cluster_network = cct->_conf.get_val<std::string>("cluster_network");
  auto cluster_network_interface =
    cct->_conf.get_val<std::string>("cluster_network_interface");

  struct ifaddrs *ifa;
  int r = getifaddrs(&ifa);
  if (r < 0) {
    string err = cpp_strerror(errno);
    lderr(cct) << "unable to fetch interfaces and addresses: " << err << dendl;
    exit(1);
  }
  auto free_ifa = make_scope_guard([ifa] { freeifaddrs(ifa); });
  if ((needs & CEPH_PICK_ADDRESS_PUBLIC) &&
    public_addr.is_blank_ip() && !public_network.empty()) {
    fill_in_one_address(cct, ifa, public_network, public_network_interface,
			"public_addr");
  }

  if ((needs & CEPH_PICK_ADDRESS_CLUSTER) && cluster_addr.is_blank_ip()) {
    if (!cluster_network.empty()) {
      fill_in_one_address(cct, ifa, cluster_network, cluster_network_interface,
			  "cluster_addr");
    } else {
      if (!public_network.empty()) {
        lderr(cct) << "Public network was set, but cluster network was not set " << dendl;
        lderr(cct) << "    Using public network also for cluster network" << dendl;
        fill_in_one_address(cct, ifa, public_network, public_network_interface,
			    "cluster_addr");
      }
    }
  }
}
#endif	// !WITH_CRIMSON

// 把选中的借用地址转换成可脱离接口链保存的实体地址。
static std::optional<entity_addr_t> get_one_address(
  CephContext *cct,
  const struct ifaddrs *ifa,
  unsigned ipv,
  const string &networks,
  const string &interfaces,
  int numa_node = -1)
{
  // 按本轮地址族、网段、接口名与节点偏好共同选址。
  const struct sockaddr *found = find_ip_in_subnet_list(cct, ifa, ipv,
							networks,
							interfaces,
							numa_node);
  // 没有正分匹配时返回空结果，由向量接口判定本轮选址失败。
  if (!found) {
    std::string_view ip_type;
    if ((ipv & CEPH_PICK_ADDRESS_IPV4) && (ipv & CEPH_PICK_ADDRESS_IPV6)) {
      ip_type = "IPv4 or IPv6";
    } else if (ipv & CEPH_PICK_ADDRESS_IPV4) {
      ip_type = "IPv4";
    } else {
      ip_type = "IPv6";
    }
    lderr(cct) << "unable to find any " << ip_type << " address in networks '"
               << networks << "' interfaces '" << interfaces << "'" << dendl;
    return {};
  }

  char buf[INET6_ADDRSTRLEN];
  int err;

  // 按实际地址族提供结构长度，只取数字主机文本，不解析服务名。
  err = getnameinfo(found,
		    (found->sa_family == AF_INET)
		    ? sizeof(struct sockaddr_in)
		    : sizeof(struct sockaddr_in6),

		    buf, sizeof(buf),
		    nullptr, 0,
		    NI_NUMERICHOST);
  // 转换失败时不能继续解析缓冲区，向上层返回空结果。
  if (err != 0) {
    lderr(cct) << "unable to convert chosen address to string: " << gai_strerror(err) << dendl;
    return {};
  }

  entity_addr_t addr;
  // 解析成功后按值返回，后续协议和端口由向量生成阶段决定。
  if (addr.parse(buf)) {
    return addr;
  } else {
    // 文本无法转换为实体地址时与未找到候选使用同一失败信号。
    return {};
  }
}

// 从指定用途的配置生成端点向量，先选地址族，再展开消息协议。
int pick_addresses(
  CephContext *cct,
  unsigned flags,
  struct ifaddrs *ifa,
  entity_addrvec_t *addrs,
  int preferred_numa_node)
{
  // 先清空旧结果，后续失败不会恢复调用前的内容。
  addrs->v.clear();

  // 只提取用途位，协议、地址族和排序选项不参与互斥检查。
  unsigned addrt = (flags & (CEPH_PICK_ADDRESS_PUBLIC |
			     CEPH_PICK_ADDRESS_PUBLIC_BIND |
			     CEPH_PICK_ADDRESS_CLUSTER));
  // TODO: move to std::popcount when it's available for all release lines
  // we are interested in (quincy was a blocker at the time of writing)
  // 缺少用途或同时指定多个用途都无法确定配置来源。
  if (std::bitset<sizeof(addrt)*CHAR_BIT>(addrt).count() != 1) {
    // these flags are mutually exclusive and one of them must be
    // always set (in other words: it's mode selection).
    return -EINVAL;
  }
  // 显式协议位优先，只有两位都缺省时才读取绑定配置。
  unsigned msgrv = flags & (CEPH_PICK_ADDRESS_MSGR1 |
			    CEPH_PICK_ADDRESS_MSGR2);
  if (msgrv == 0) {
    // 允许传统协议时保留第一版端点。
    if (cct->_conf.get_val<bool>("ms_bind_msgr1")) {
      msgrv |= CEPH_PICK_ADDRESS_MSGR1;
    }
    // 第二版可独立启用，也可与第一版共同启用。
    if (cct->_conf.get_val<bool>("ms_bind_msgr2")) {
      msgrv |= CEPH_PICK_ADDRESS_MSGR2;
    }
    // 配置没有启用任何消息协议时拒绝生成空协议集合。
    if (msgrv == 0) {
      return -EINVAL;
    }
  }
  // 地址族与消息协议分别选择，两个维度均可同时启用两项。
  unsigned ipv = flags & (CEPH_PICK_ADDRESS_IPV4 |
			  CEPH_PICK_ADDRESS_IPV6);
  // 仅在未显式指定地址族时使用配置中的双栈开关和优先顺序。
  if (ipv == 0) {
    // 启用 IPv4 后需要为该族生成端点。
    if (cct->_conf.get_val<bool>("ms_bind_ipv4")) {
      ipv |= CEPH_PICK_ADDRESS_IPV4;
    }
    // 独立检查 IPv6，使双栈配置能保留两个地址族。
    if (cct->_conf.get_val<bool>("ms_bind_ipv6")) {
      ipv |= CEPH_PICK_ADDRESS_IPV6;
    }
    // 两个地址族都被禁用时没有可生成的 IP 端点。
    if (ipv == 0) {
      return -EINVAL;
    }
    // 走配置路径时用配置值覆盖传入的 IPv4 优先位。
    if (cct->_conf.get_val<bool>("ms_bind_prefer_ipv4")) {
      flags |= CEPH_PICK_ADDRESS_PREFER_IPV4;
    } else {
      // 关闭 IPv4 优先会让后续排序把 IPv6 放在前面。
      flags &= ~CEPH_PICK_ADDRESS_PREFER_IPV4;
    }
  }

  entity_addr_t addr;
  string networks;
  string interfaces;
  // 公共地址同时读取具体地址、候选网段和接口限制。
  if (addrt & CEPH_PICK_ADDRESS_PUBLIC) {
    addr = cct->_conf.get_val<entity_addr_t>("public_addr");
    networks = cct->_conf.get_val<std::string>("public_network");
    interfaces =
      cct->_conf.get_val<std::string>("public_network_interface");
  // 独立监听用途只读取显式绑定地址。
  } else if (addrt & CEPH_PICK_ADDRESS_PUBLIC_BIND) {
    addr = cct->_conf.get_val<entity_addr_t>("public_bind_addr");
    // XXX: we don't support _network nor _network_interface for
    // the public_bind addrs yet.
    // 缺少监听 IP 时返回专用错误，OSD 据此改用公共地址向量。
    if (addr.is_blank_ip()) {
      return -ENOENT;
    }
  } else {
    // 集群通信先使用自身的地址与筛选条件。
    addr = cct->_conf.get_val<entity_addr_t>("cluster_addr");
    networks = cct->_conf.get_val<std::string>("cluster_network");
    interfaces =
      cct->_conf.get_val<std::string>("cluster_network_interface");
    // 未指定集群网段时成对借用公共网段和接口限制，仍保留原集群地址。
    if (networks.empty()) {
      lderr(cct) << "Falling back to public interface" << dendl;
      // fall back to public_ network and interface if cluster is not set
      networks = cct->_conf.get_val<std::string>("public_network");
      interfaces =
	cct->_conf.get_val<std::string>("public_network_interface");
    }
  }
  // 仅在 IP 为空且有网段约束时枚举候选，显式 IP 跳过网段匹配。
  if (addr.is_blank_ip() &&
      !networks.empty()) {
    // note: pass in ipv to filter the matching addresses
    // 按 IPv4、IPv6 顺序分别选择，最终展示顺序稍后再排。
    for (auto pick_mask :  {CEPH_PICK_ADDRESS_IPV4, CEPH_PICK_ADDRESS_IPV6}) {
      // 未请求的地址族不参与选择，也不要求存在对应接口。
      if (ipv & pick_mask) {
        // 每轮只允许一个地址族，避免两轮选中同一族的最高分地址。
        auto ip_addr = get_one_address(cct, ifa, pick_mask,
                                       networks, interfaces,
                                       preferred_numa_node);
        // 当前族成功后立即把独立的实体地址追加到输出。
        if (ip_addr) {
          addrs->v.push_back(*ip_addr);
        } else {
          // picked but not found
          // 任一请求族缺失即失败，先前已追加的地址仍在向量中。
          return -1;
        }
      }
    }
  }

  // note: we may have a blank addr here

  // ipv4 and/or ipv6?
  // 未按网段选址时，以配置地址或通配地址为模板。
  if (addrs->v.empty()) {
    // 先给模板设置临时协议类型，稍后按实际协议集合统一调整。
    addr.set_type(entity_addr_t::TYPE_MSGR2);
    // 为每个请求的地址族保存一份模板副本。
    for (auto pick_mask : {CEPH_PICK_ADDRESS_IPV4, CEPH_PICK_ADDRESS_IPV6}) {
      if (ipv & pick_mask) {
        // 这里只改地址族字段，不会把具体 IPv4 地址转换成等价的 IPv6 地址。
        addr.set_family(pick_mask == CEPH_PICK_ADDRESS_IPV4 ? AF_INET : AF_INET6);
        addrs->v.push_back(addr);
      }
    }
  }

  // 先确定地址族顺序，再让同一 IP 的两版协议相邻。
  std::sort(addrs->v.begin(), addrs->v.end(),
	    [flags] (entity_addr_t& lhs, entity_addr_t& rhs) {
	      // 设置优先位时仅把 IPv4 排在 IPv6 前面。
	      if (flags & CEPH_PICK_ADDRESS_PREFER_IPV4) {
		return lhs.is_ipv4() && rhs.is_ipv6();
	      } else {
		// 默认顺序让 IPv6 先于 IPv4。
		return lhs.is_ipv6() && rhs.is_ipv4();
	      }
	    });

  // msgr2 or legacy or both?
  // 两版同时启用时，每个已排序地址扩展成两个端点。
  if (msgrv == (CEPH_PICK_ADDRESS_MSGR1 | CEPH_PICK_ADDRESS_MSGR2)) {
    vector<entity_addr_t> v;
    // 移出原向量后再向空向量追加，避免扩容使遍历对象失效。
    v.swap(addrs->v);
    // 逐份修改地址副本，同一 IP 先输出第二版再输出传统版。
    for (auto a : v) {
      a.set_type(entity_addr_t::TYPE_MSGR2);
      // 请求监视器默认端口时覆盖第二版端点的原端口。
      if (flags & CEPH_PICK_ADDRESS_DEFAULT_MON_PORTS) {
	a.set_port(CEPH_MON_PORT_IANA);
      }
      // 先保存第二版副本，再复用局部地址构造传统端点。
      addrs->v.push_back(a);
      a.set_type(entity_addr_t::TYPE_LEGACY);
      // 传统端点使用另一默认端口，未请求默认值时保留原端口。
      if (flags & CEPH_PICK_ADDRESS_DEFAULT_MON_PORTS) {
	a.set_port(CEPH_MON_PORT_LEGACY);
      }
      addrs->v.push_back(a);
    }
  // 只启用传统协议时原地改类型，单协议路径不填监视器默认端口。
  } else if (msgrv == CEPH_PICK_ADDRESS_MSGR1) {
    for (auto& a : addrs->v) {
      a.set_type(entity_addr_t::TYPE_LEGACY);
    }
  } else {
    // 剩下的有效选择只有第二版，同样保留现有端口。
    for (auto& a : addrs->v) {
      a.set_type(entity_addr_t::TYPE_MSGR2);
    }
  }

  // 到此仅完成地址向量构造，实际监听由调用方继续执行。
  return 0;
}

// 为没有接口快照的调用方管理一次枚举和释放。
int pick_addresses(
  CephContext *cct,
  unsigned flags,
  entity_addrvec_t *addrs,
  int preferred_numa_node)
{
  struct ifaddrs *ifa;
  // 取得当前接口链，供同一轮的各地址族共同使用。
  int r = getifaddrs(&ifa);
  // 枚举失败时还未进入清空向量的重载，原输出保持不变。
  if (r < 0) {
    // 先保存负错误码，避免后续日志操作影响返回值。
    r = -errno;
    string err = cpp_strerror(r);
    lderr(cct) << "unable to fetch interfaces and addresses: "
	       <<  cpp_strerror(r) << dendl;
    return r;
  }
  // 把接口链借给选址重载，返回的实体地址已独立保存。
  r = pick_addresses(cct, flags, ifa, addrs, preferred_numa_node);
  // 无论内部返回成功还是负值，都在传回状态前归还接口链。
  freeifaddrs(ifa);
  return r;
}

// 从完整 IP 反查本机接口名，供 OSD 继续查询设备的 NUMA 节点。
std::string pick_iface(CephContext *cct, const struct sockaddr_storage &network)
{
  struct ifaddrs *ifa;
  // 枚举本机各接口当前持有的地址。
  int r = getifaddrs(&ifa);
  // 枚举错误和找不到对应接口都用空字符串表示。
  if (r < 0) {
    string err = cpp_strerror(errno);
    lderr(cct) << "unable to fetch interfaces and addresses: " << err << dendl;
    return {};
  }
  // 命中时会从循环内返回，作用域守卫负责释放整条链。
  auto free_ifa = make_scope_guard([ifa] { freeifaddrs(ifa); });
  // 取较宽地址的位数作为前缀，IPv4 掩码函数会将其截到 32 位。
  const unsigned int prefix_len = std::max(sizeof(in_addr::s_addr), sizeof(in6_addr::s6_addr)) * CHAR_BIT;
  // 依次检查接口地址，首个匹配即停止，不走选址评分。
  for (auto addr = ifa; addr != nullptr; addr = addr->ifa_next) {
    // 两种地址族均可参与，IPv6 仍受链路本地地址排除规则约束。
    if (matches_with_net(*addr, (const struct sockaddr *) &network, prefix_len,
			 CEPH_PICK_ADDRESS_IPV4 | CEPH_PICK_ADDRESS_IPV6)) {
      // 先复制接口名，再由守卫释放其所在的接口记录。
      return addr->ifa_name;
    }
  }
  // 所有记录都未匹配目标 IP。
  return {};
}


// 在给定候选中找出本机拥有的地址，供监视器识别本地成员。
bool have_local_addr(CephContext *cct, const std::list<entity_addr_t>& ls, entity_addr_t *match)
{
  struct ifaddrs *ifa;
  // 以系统接口地址为外层遍历依据。
  int r = getifaddrs(&ifa);
  // 无法枚举本机地址时直接退出，避免把系统错误当成没有本地成员。
  if (r < 0) {
    lderr(cct) << "unable to fetch interfaces and addresses: " << cpp_strerror(errno) << dendl;
    exit(1);
  }
  // 成功早退和遍历结束共用同一释放路径。
  auto free_ifa = make_scope_guard([ifa] { freeifaddrs(ifa); });

  // 先按接口记录顺序查找，再按候选列表顺序比较。
  for (struct ifaddrs *addrs = ifa; addrs != nullptr; addrs = addrs->ifa_next) {
    // 跳过没有套接字地址的接口记录。
    if (addrs->ifa_addr) {
      entity_addr_t a;
      // 将本地套接字地址复制到临时实体，供统一的主机比较接口使用。
      a.set_sockaddr(addrs->ifa_addr);
      for (auto& p : ls) {
        // 仅比较地址族和 IP，消息类型、端口和随机标识不影响命中。
        if (a.is_same_host(p)) {
          // 将候选原值交还调用方，保留该成员声明的端口。
          *match = p;
          return true;
        }
      }
    }
  }
  // 未找到相同主机时不写入输出参数。
  return false;
}

// 从系统设备信息读取节点编号，聚合接口则递归核对成员端口。
int get_iface_numa_node(
  const std::string& iface,
  int *node)
{
  // 记录当前文件的内容类型，决定读到的是节点号还是成员名列表。
  enum class iface_t {
    PHY_PORT,
    BOND_PORT
  } ifatype = iface_t::PHY_PORT;
  // 借用接口名的字符存储，只调整视图范围。
  std::string_view ifa{iface};
  // 去掉冒号开始的接口别名后缀，用底层设备名定位系统文件。
  if (auto pos = ifa.find(":"); pos != ifa.npos) {
    ifa.remove_suffix(ifa.size() - pos);
  }
  // 先按物理设备查找节点属性。
  string fn = fmt::format("/sys/class/net/{}/device/numa_node", ifa);
  int fd = ::open(fn.c_str(), O_RDONLY);
  // 节点文件打开失败时再尝试读取聚合接口的成员列表。
  if (fd < 0) {
    fn = fmt::format("/sys/class/net/{}/bonding/slaves", ifa);
    fd = ::open(fn.c_str(), O_RDONLY);
    // 两个路径都打不开时返回最后一次打开的负错误码。
    if (fd < 0) {
      return -errno;
    }
    // 成员文件打开成功后切换到聚合解析分支。
    ifatype = iface_t::BOND_PORT;
  }

  int r = 0;
  char buf[1024];
  char *endptr = 0;
  // 按字节读取到文件结束或缓冲区满，读取助手会重试被信号中断的操作。
  r = safe_read(fd, &buf, sizeof(buf));
  // 读取出错时保留负错误码，跳到共用的描述符关闭位置。
  if (r < 0) {
    goto out;
  }
  // 补结束符依赖读取字节数小于数组长度，读满时此下标越界。
  buf[r] = 0;
  // 从末尾向前去掉换行等空白，避免影响数字校验或成员名。
  while (r > 0 && ::isspace(buf[--r])) {
    buf[r] = 0;
  }

  switch (ifatype) {
  case iface_t::PHY_PORT:
    // 把十进制节点号写入输出，设备返回的负节点号与函数错误码分开表示。
    *node = strtoll(buf, &endptr, 10);
    // 若转换后仍有未消费字符则报格式错误，调用方不能使用已写入的节点值。
    if (endptr != buf + strlen(buf)) {
      r = -EINVAL;
      goto out;
    }
    // 成功状态归零，实际节点号由输出参数传回。
    r = 0;
    break;
  case iface_t::BOND_PORT:
    // 以 -1 表示尚未确定聚合节点，后续成员仍可替换这个值。
    int bond_node = -1;
    std::vector<std::string> sv;
    std::string ifacestr = buf;
    // 按空格拆分成员名，逐个查询它们的设备节点。
    get_str_vec(ifacestr, " ", sv);
    for (auto& iter : sv) {
      int bn = -1;
      // 递归调用独立管理成员文件，当前聚合文件留到本层退出时关闭。
      r = get_iface_numa_node(iter, &bn);
      // 先判断查询状态，再解释成员节点值。
      if (r >= 0) {
        // 尚无确定值时接纳当前节点，已有确定值时要求一致。
        if (bond_node == -1 || bn == bond_node) {
          bond_node = bn;
        } else {
          // 发现冲突时通过输出值 -2 标记，返回状态仍沿用成功的成员查询。
          *node = -2;
          goto out;
        }
      } else {
        // 成员查询失败时直接向上传递错误，不再尝试其余成员。
        goto out;
      }
    }
    // 遍历结束后传回聚合结果，空列表保留初始值 -1。
    *node = bond_node;
    break;
  }

  out:
  // 所有已打开文件的正常与错误路径都在这里关闭本层描述符。
  ::close(fd);
  return r;
}

// 复用接口的子网匹配规则，检查给定实体 IP 能否落入任一配置网段。
bool is_addr_in_subnet(
  CephContext *cct,
  const std::string &networks,
  const entity_addr_t &addr)
{
  // 先拆分网段列表，断言要求拆分结果非空，网段格式留到匹配时检查。
  const auto nets = get_str_list(networks);
  ceph_assert(!nets.empty());
  // 默认按 IPv4 检查，成功解析 IPv6 后再切换掩码。
  unsigned ipv = CEPH_PICK_ADDRESS_IPV4;
  struct sockaddr_in6 public_addr6;
  struct sockaddr_in public_addr4;

  // 只取实体的 IP 文本，去掉协议、端口等与前缀比较无关的内容。
  if (addr.is_ipv4() &&
      inet_pton(AF_INET, addr.ip_only_to_str().c_str(), &public_addr4.sin_addr) == 1) {
    public_addr4.sin_family = AF_INET;
  // IPv6 使用独立的套接字结构，地址族和筛选位需同步切换。
  } else if (addr.is_ipv6() &&
      inet_pton(AF_INET6, addr.ip_only_to_str().c_str(), &public_addr6.sin6_addr) == 1) {
    public_addr6.sin6_family = AF_INET6;
    ipv = CEPH_PICK_ADDRESS_IPV6;
  } else {
    // 地址族不受支持或数字转换失败时直接拒绝。
    std::string_view addr_type = addr.is_ipv4() ? "IPv4" : "IPv6";
    lderr(cct) << "IP address " << addr << " is not parseable as " << addr_type << dendl;
    return false;
  }

  // 逐个尝试网段，首个命中后无需解析后续条目。
  for (const auto &net : nets) {
    struct ifaddrs ifa;
    // 构造只含当前地址的临时接口记录，无需枚举本机设备。
    memset(&ifa, 0, sizeof(ifa));
    ifa.ifa_next = nullptr;
    // 按已验证的地址族借用对应栈上结构，仅在本轮同步比较中有效。
    if (addr.is_ipv4()) {
      ifa.ifa_addr = (struct sockaddr*)&public_addr4;
    } else if (addr.is_ipv6()) {
      ifa.ifa_addr = (struct sockaddr*)&public_addr6;
    }

    // 沿用网段解析和前缀比较，遇到格式错误的网段会退出进程。
    if(matches_with_net(cct, ifa, net, ipv)) {
      return true;
    }
  }
  lderr(cct) << "address " << addr << " is not in networks '" << networks << "'" << dendl;
  // 遍历完仍没有匹配网段，向上层报告该地址不在配置范围内。
  return false;
}
