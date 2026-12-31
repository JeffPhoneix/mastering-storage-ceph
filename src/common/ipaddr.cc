// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <arpa/inet.h>
#include <ifaddrs.h>
#include <stdlib.h>
#include <string.h>
#if defined(__FreeBSD__)
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#endif

#include "include/ipaddr.h"
#include "msg/msg_types.h"
#include "common/pick_address.h"

using std::string;

// 按前缀位数保留 IPv4 网络部分，输入和输出均使用网络字节序。
void netmask_ipv4(const struct in_addr *addr,
			 unsigned int prefix_len,
			 struct in_addr *out) {
  uint32_t mask;

  // 达到或超过地址宽度时保留全部位，也避免对 32 位整数右移 32 位。
  if (prefix_len >= 32) {
    // also handle 32 in this branch, because >>32 is not defined by
    // the C standards
    mask = ~uint32_t(0);
  } else {
    // 先生成高位为一的掩码再转为网络序，零前缀会清空全部地址位。
    mask = htonl(~(~uint32_t(0) >> prefix_len));
  }
  // 直接对网络序地址按位与，结果可用于比较两端前缀。
  out->s_addr = addr->s_addr & mask;
}

// 判断本地接口的 IPv4 地址能否进入指定子网的候选集。
bool matches_ipv4_in_subnet(const struct ifaddrs& addrs,
			  const struct sockaddr_in* net,
			  unsigned int prefix_len)
{
  // 接口记录可能只有名称而没有地址，不能继续读取地址族。
  if (addrs.ifa_addr == nullptr)
    return false;

  // 先验证地址族相同，再按 IPv4 布局取地址。
  if (addrs.ifa_addr->sa_family != net->sin_family)
      return false;
  struct in_addr want;
  // 配置中的网络也可能带主机位，先将其清除。
  netmask_ipv4(&net->sin_addr, prefix_len, &want);
  struct in_addr *cur = &((struct sockaddr_in*)addrs.ifa_addr)->sin_addr;
  struct in_addr temp;
  // 对接口地址使用配置给出的同一前缀，忽略接口自身的掩码。
  netmask_ipv4(cur, prefix_len, &temp);
  // 只比较网络部分，端口不影响选址。
  return temp.s_addr == want.s_addr;
}

// 按网络字节顺序逐字节提取 IPv6 前缀，剩余主机位清零。
void netmask_ipv6(const struct in6_addr *addr,
		  unsigned int prefix_len,
		  struct in6_addr *out) {
  // 限制复制范围为 16 字节，超长前缀按完整地址处理。
  if (prefix_len > 128)
    prefix_len = 128;

  // 先复制完全落入前缀的字节。
  memcpy(out->s6_addr, addr->s6_addr, prefix_len/8);
  // 不足 128 位时单独处理边界字节，整字节对齐时该字节全部清零。
  if (prefix_len < 128)
    out->s6_addr[prefix_len/8] = addr->s6_addr[prefix_len/8] & ~( 0xFF >> (prefix_len % 8) );
  // 边界字节之后还有空间时，清空其余整字节。
  if (prefix_len/8 < 15)
    memset(out->s6_addr+prefix_len/8+1, 0, 16-prefix_len/8-1);
}

// 筛选 IPv6 接口时额外排除链路本地地址。
bool matches_ipv6_in_subnet(const struct ifaddrs& addrs,
			    const struct sockaddr_in6* net,
			    unsigned int prefix_len)
{
  // 没有地址的接口记录不能参与子网比较。
  if (addrs.ifa_addr == nullptr)
    return false;

  // 不同地址族的记录不能按同一种套接字布局解释。
  if (addrs.ifa_addr->sa_family != net->sin6_family)
    return false;
  struct in6_addr want;
  // 先提取目标网络的有效前缀。
  netmask_ipv6(&net->sin6_addr, prefix_len, &want);
  struct in6_addr temp;
  struct in6_addr *cur = &((struct sockaddr_in6*)addrs.ifa_addr)->sin6_addr;
  // 即便配置为零前缀，链路本地地址也不会通过此筛选。
  if (IN6_IS_ADDR_LINKLOCAL(cur))
    return false;
  // 用同样的位数遮去接口地址中的主机部分。
  netmask_ipv6(cur, prefix_len, &temp);
  // 比较全部 16 字节，此时两侧主机位均为零。
  return IN6_ARE_ADDR_EQUAL(&temp, &want);
}

// 把带斜杠的数字网络拆成套接字地址和前缀位数，调用方仅在成功后使用输出。
bool parse_network(const char *s, struct sockaddr_storage *network, unsigned int *prefix_len) {
  char *slash = strchr((char*)s, '/');
  // 必须显式指定前缀，单独的主机地址没有默认掩码。
  if (!slash) {
    // no slash
    return false;
  }
  // 末尾斜杠缺少位数，不能与显式的零前缀混用。
  if (*(slash+1) == '\0') {
    // slash is the last character
    return false;
  }

  char *end;
  // 按十进制读取位数，保留终止位置供完整性检查。
  long int num = strtol(slash+1, &end, 10);
  // 数字之后还有字符时拒绝整项，包括尾随空格。
  if (*end != '\0') {
    // junk after the prefix_len
    return false;
  }
  // 在写入无符号输出前排除负值。
  if (num < 0) {
    return false;
  }
  // 这里未按地址族校验上限，后续地址解析失败时该输出也已写入。
  *prefix_len = num;

  // copy the part before slash to get nil termination
  // 在栈上为斜杠前的文本和结束符留空间，无需改写输入串。
  char *addr = (char*)alloca(slash-s + 1);
  strncpy(addr, s, slash-s);
  addr[slash-s] = '\0';

  // caller expects ports etc to be zero
  // 整块清零让未由地址解析填充的端口等字段保持为零。
  memset(network, 0, sizeof(*network));

  // try parsing as ipv4
  int ok;
  // 先尝试 IPv4 数字形式，直接写入对应的网络序地址字段。
  ok = inet_pton(AF_INET, addr, &((struct sockaddr_in*)network)->sin_addr);
  // 识别成功后标注地址族，后续据此选择掩码函数。
  if (ok) {
    network->ss_family = AF_INET;
    return true;
  }

  // try parsing as ipv6
  // IPv4 未命中时再按 IPv6 布局解析相同文本。
  ok = inet_pton(AF_INET6, addr, &((struct sockaddr_in6*)network)->sin6_addr);
  if (ok) {
    // 保存 IPv6 地址族以便调用方读取完整的 128 位地址。
    network->ss_family = AF_INET6;
    return true;
  }

  // 两种数字形式均不匹配时直接失败，不执行主机名解析。
  return false;
}

// 为授权规则提供实体地址形式的网络，同时单独返回前缀长度。
bool parse_network(const char *s,
		   entity_addr_t *network,
		   unsigned int *prefix_len)
{
  sockaddr_storage ss;
  // 先在临时存储中完成解析，失败时不改写实体地址。
  bool ret = parse_network(s, &ss, prefix_len);
  if (ret) {
    // 用传统消息类型封装解析结果，子网判断只读取地址族和 IP。
    network->set_type(entity_addr_t::TYPE_LEGACY);
    // 复制套接字地址，使输出不依赖临时存储的生命周期。
    network->set_sockaddr((sockaddr *)&ss);
  }
  return ret;
}

// 检查对端 IP 是否落在授权规则的网络内，匹配后仍需上层检查操作权限。
bool network_contains(
  const struct entity_addr_t& network,
  unsigned int prefix_len,
  const struct entity_addr_t& addr)
{
  // 地址族不同时即使前缀为零也不匹配。
  if (addr.get_family() != network.get_family()) {
    return false;
  }
  switch (network.get_family()) {
  case AF_INET:
    {
      struct in_addr a, b;
      // 从规则的 IPv4 地址中提取网络位。
      netmask_ipv4(
	&((const sockaddr_in*)network.get_sockaddr())->sin_addr, prefix_len, &a);
      // 按相同位数截取对端 IPv4 地址。
      netmask_ipv4(
	&((const sockaddr_in*)addr.get_sockaddr())->sin_addr, prefix_len, &b);
      // 只比较掩码后的四个字节，不检查消息协议与端口。
      if (memcmp(&a, &b, sizeof(a)) == 0) {
	return true;
      }
    }
    break;
  case AF_INET6:
    {
      struct in6_addr a, b;
      // 授权路径直接提取 IPv6 前缀，没有接口选址时的链路本地排除步骤。
      netmask_ipv6(
	&((const sockaddr_in6*)network.get_sockaddr())->sin6_addr, prefix_len, &a);
      // 对端地址使用规则指定的前缀长度。
      netmask_ipv6(
	&((const sockaddr_in6*)addr.get_sockaddr())->sin6_addr, prefix_len, &b);
      // 两侧网络部分相同即满足此项网络限制。
      if (memcmp(&a, &b, sizeof(a)) == 0) {
	return true;
      }
    }
    break;
  }
  // 未知地址族和已知地址族的前缀不匹配都返回失败。
  return false;
}
