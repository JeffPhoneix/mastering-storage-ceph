// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MSG_TYPES_H
#define CEPH_MSG_TYPES_H

#include <algorithm> // for std::min()
#include <set>
#include <string>

#include <netinet/in.h>
#include "common/fmt_common.h"
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "include/ceph_features.h"
#include "include/blobhash.h"
#include "include/encoding.h"
#include "include/msgr.h" // for CEPH_ENTITY_TYPE_*

// 文本端口的最大值对应套接字中的十六位无符号字段。
#define MAX_PORT_NUMBER 65535

#ifdef _WIN32
// ceph_sockaddr_storage matches the Linux format.
#define AF_INET6_LINUX 10
#endif

namespace ceph {
  class Formatter;
}

std::ostream& operator<<(std::ostream& out, const sockaddr_storage &ss);
std::ostream& operator<<(std::ostream& out, const sockaddr *sa);

// 实体名描述逻辑角色和编号，同一实体可在不同地址上出现。
class entity_name_t {
public:
  // 角色参与身份比较，也用于选择连接策略。
  entity_type_t _type;
  // 编号在角色内解释，负值表示尚未分配。
  int64_t _num;

public:
  // 监视器角色用于建立监视器会话。
  static const int TYPE_MON = CEPH_ENTITY_TYPE_MON;
  // 元数据服务角色与存储服务分开选择策略。
  static const int TYPE_MDS = CEPH_ENTITY_TYPE_MDS;
  // 存储守护进程的编号标识具体存储节点。
  static const int TYPE_OSD = CEPH_ENTITY_TYPE_OSD;
  // 客户端可先以待分配编号创建消息端点。
  static const int TYPE_CLIENT = CEPH_ENTITY_TYPE_CLIENT;
  // 管理器使用单独的通信角色。
  static const int TYPE_MGR = CEPH_ENTITY_TYPE_MGR;

  // 各角色工厂省略编号时使用负一作为占位值。
  static const int64_t NEW = -1;

  // cons
  // 默认构造产生全零身份，与已知角色但尚未分配编号的身份不同。
  entity_name_t() : _type(0), _num(0) { }
  // 用给定角色和编号构造逻辑身份，不携带网络地址。
  entity_name_t(int t, int64_t n) : _type(t), _num(n) { }
  // 从协议结构恢复角色和编号，地址由实例结构另行保存。
  explicit entity_name_t(const ceph_entity_name &n) :
    _type(n.type), _num(n.num) { }

  // static cons
  // 构造监视器身份，省略编号时只确定角色。
  static entity_name_t MON(int64_t i=NEW) { return entity_name_t(TYPE_MON, i); }
  // 为元数据服务编号加上角色，避免与其他角色的同号实体混淆。
  static entity_name_t MDS(int64_t i=NEW) { return entity_name_t(TYPE_MDS, i); }
  // 将存储节点编号映射为消息层使用的实体名。
  static entity_name_t OSD(int64_t i=NEW) { return entity_name_t(TYPE_OSD, i); }
  // 客户端端点创建时可暂不提供最终编号。
  static entity_name_t CLIENT(int64_t i=NEW) { return entity_name_t(TYPE_CLIENT, i); }
  // 管理器身份也允许在获得编号前创建。
  static entity_name_t MGR(int64_t i=NEW) { return entity_name_t(TYPE_MGR, i); }

  // 返回有符号编号，保留待分配状态。
  int64_t num() const { return _num; }
  // 提取协议角色值，供按类型选择策略的调用方使用。
  int type() const { return _type; }
  // 从协议角色表查找文本名称。
  const char *type_str() const {
    return ceph_entity_type_name(type());
  }

  // 所有负编号都算未分配，判断范围包括负一以外的值。
  bool is_new() const { return num() < 0; }

  // 仅按角色识别客户端，尚未分配编号也能匹配。
  bool is_client() const { return type() == TYPE_CLIENT; }
  // 判断是否为元数据服务，不涉及具体地址。
  bool is_mds() const { return type() == TYPE_MDS; }
  // 识别存储服务角色，不要求已有有效节点编号。
  bool is_osd() const { return type() == TYPE_OSD; }
  // 检查监视器角色，和监视器在映射中的顺序无关。
  bool is_mon() const { return type() == TYPE_MON; }
  // 识别管理器身份，不区分当前是否活跃。
  bool is_mgr() const { return type() == TYPE_MGR; }

  // 生成协议结构时将编号写成小端六十四位值。
  operator ceph_entity_name() const {
    ceph_entity_name n = { _type, ceph_le64(_num) };
    return n;
  }

  // 解析角色与十进制编号，要求数字后没有未消费字符。
  bool parse(std::string_view s);

  // 编码和解码共用先角色后编号的字段次序。
  DENC(entity_name_t, v, p) {
    denc(v._type, p);
    denc(v._num, p);
  }
  void dump(ceph::Formatter *f) const;

  template <typename FormatContext>
  auto fmt_print_ctx(FormatContext& ctx) const {
    if (is_new() || _num < 0) {
      return fmt::format_to(ctx.out(), "{}.?", type_str());
    } else {
      return fmt::format_to(ctx.out(), "{}.{}",type_str(), _num);
    }
  }

  static std::list<entity_name_t> generate_test_instances();
};
WRITE_CLASS_DENC(entity_name_t)

// 角色与编号都相同才代表同一逻辑实体。
inline bool operator== (const entity_name_t& l, const entity_name_t& r) {
  return (l.type() == r.type()) && (l.num() == r.num()); }
// 任一身份分量不同即可区分两个实体。
inline bool operator!= (const entity_name_t& l, const entity_name_t& r) {
  return (l.type() != r.type()) || (l.num() != r.num()); }
// 有序容器先按角色分组，再按角色内编号排序。
inline bool operator< (const entity_name_t& l, const entity_name_t& r) {
  return (l.type() < r.type()) || (l.type() == r.type() && l.num() < r.num()); }

inline std::ostream& operator<<(std::ostream& out, const entity_name_t& addr) {
  //if (addr.is_namer()) return out << "namer";
  if (addr.is_new() || addr.num() < 0)
    return out << addr.type_str() << ".?";
  else
    return out << addr.type_str() << '.' << addr.num();
}
inline std::ostream& operator<<(std::ostream& out, const ceph_entity_name& addr) {
  return out << entity_name_t{addr.type, static_cast<int64_t>(addr.num)};
}

namespace std {
  // 为按逻辑身份索引的散列表组合角色与编号。
  template<> struct hash< entity_name_t >
  {
    size_t operator()( const entity_name_t &m ) const
    {
      // 混合后仍可能碰撞，键相等性由完整身份比较判定。
      return rjhash32(m.type() ^ m.num());
    }
  };
} // namespace std

// define a wire format for sockaddr that matches Linux's.
// 固定旧格式套接字地址的布局，避免依赖各平台本地结构大小。
struct ceph_sockaddr_storage {
  // 地址族占两个字节，旧编码另行转换为网络字节序。
  ceph_le16 ss_family;
  // 其余空间容纳端口、地址等内容，补足固定的一百二十八字节。
  __u8 __ss_padding[128 - sizeof(ceph_le16)];

  // 在局部副本上转换地址族，保留调用者的本机表示。
  void encode(ceph::buffer::list& bl) const {
    struct ceph_sockaddr_storage ss = *this;
    ss.ss_family = htons(ss.ss_family);
    // 连同剩余地址字节一次写入固定长度记录。
    ceph::encode_raw(ss, bl);
  }

  // 先读满整条记录再将地址族转换回本机表示。
  void decode(ceph::buffer::list::const_iterator& bl) {
    struct ceph_sockaddr_storage ss;
    ceph::decode_raw(ss, bl);
    ss.ss_family = ntohs(ss.ss_family);
    // 转换完成后才覆盖目标对象。
    *this = ss;
  }
} __attribute__ ((__packed__));
WRITE_CLASS_ENCODER(ceph_sockaddr_storage)

/*
 * encode sockaddr.ss_family as network byte order
 */
// 旧编码统一采用固定布局，平台分支负责处理长度字段和地址族编号差异。
static inline void encode(const sockaddr_storage& a, ceph::buffer::list& bl) {
#if defined(__linux__)
  struct sockaddr_storage ss = a;
  ss.ss_family = htons(ss.ss_family);
  ceph::encode_raw(ss, bl);
#elif defined(__FreeBSD__) || defined(__APPLE__)
  ceph_sockaddr_storage ss{};
  auto src = (unsigned char const *)&a;
  auto dst = (unsigned char *)&ss;
  src += sizeof(a.ss_len);
  ss.ss_family = a.ss_family;
  src += sizeof(a.ss_family);
  dst += sizeof(ss.ss_family);
  const auto copy_size = std::min((unsigned char*)(&a + 1) - src,
				  (unsigned char*)(&ss + 1) - dst);
  ::memcpy(dst, src, copy_size);
  encode(ss, bl);
#elif defined(_WIN32)
  ceph_sockaddr_storage ss{};
  ::memcpy(&ss, &a, std::min(sizeof(ss), sizeof(a)));
  // The Windows AF_INET6 definition doesn't match the Linux one.
  if (a.ss_family == AF_INET6) {
    ss.ss_family = AF_INET6_LINUX;
  }
  encode(ss, bl);
#else
  ceph_sockaddr_storage ss;
  ::memset(&ss, '\0', sizeof(ss));
  ::memcpy(&ss, &a, std::min(sizeof(ss), sizeof(a)));
  encode(ss, bl);
#endif
}
// 按旧布局还原本机套接字结构，平台分支负责恢复本地地址族表示。
static inline void decode(sockaddr_storage& a,
			  ceph::buffer::list::const_iterator& bl) {
#if defined(__linux__)
  ceph::decode_raw(a, bl);
  a.ss_family = ntohs(a.ss_family);
#elif defined(__FreeBSD__) || defined(__APPLE__)
  ceph_sockaddr_storage ss{};
  decode(ss, bl);
  auto src = (unsigned char const *)&ss;
  auto dst = (unsigned char *)&a;
  a.ss_len = 0;
  dst += sizeof(a.ss_len);
  a.ss_family = ss.ss_family;
  src += sizeof(ss.ss_family);
  dst += sizeof(a.ss_family);
  auto const copy_size = std::min((unsigned char*)(&ss + 1) - src,
				  (unsigned char*)(&a + 1) - dst);
  ::memcpy(dst, src, copy_size);
#elif defined(_WIN32)
  ceph_sockaddr_storage ss{};
  decode(ss, bl);
  ::memcpy(&a, &ss, std::min(sizeof(ss), sizeof(a)));
  if (a.ss_family == AF_INET6_LINUX) {
    a.ss_family = AF_INET6;
  }
#else
  ceph_sockaddr_storage ss{};
  decode(ss, bl);
  ::memcpy(&a, &ss, std::min(sizeof(ss), sizeof(a)));
#endif
}

/*
 * an entity's network address.
 * includes a random value that prevents it from being reused.
 * thus identifies a particular process instance.
 *
 * This also happens to work to support cidr ranges, in which
 * case the nonce contains the netmask. It's great!
 */
// 单个网络端点由协议类型、实例标识和套接字地址共同确定。
struct entity_addr_t {
  // 协议标签决定如何解释地址，与区分 IPv4 和 IPv6 的地址族相互独立。
  typedef enum {
    // 空地址可表示按指定协议查找失败。
    TYPE_NONE = 0,
    // 旧协议端点用于一代连接和兼容编码。
    TYPE_LEGACY = 1,  ///< legacy msgr1 protocol (ceph jewel and older)
    // 二代端点可供异步连接选择二代协议状态机。
    TYPE_MSGR2 = 2,   ///< msgr2 protocol (new in ceph kraken)
    // 协议未定的地址可在具体版本缺少可用地址时作为候选。
    TYPE_ANY = 3,  ///< ambiguous
    // 网段条目复用地址结构，以实例标识字段承载掩码信息。
    TYPE_CIDR = 4,
  } type_t;
  // 文本未给出前缀且调用者未覆盖默认值时按二代协议解析。
  static const type_t TYPE_DEFAULT = TYPE_MSGR2;
  // 将协议标签映射到文本前缀，未知值保留可辨认的占位符。
  static std::string_view get_type_name(int t) {
    switch (t) {
    case TYPE_NONE: return "none";
    case TYPE_LEGACY: return "v1";
    case TYPE_MSGR2: return "v2";
    case TYPE_ANY: return "any";
    case TYPE_CIDR: return "cidr";
    default: return "???";
    }
  };

  // 协议标签也参与地址的严格比较。
  __u32 type;
  // 实例标识占三十二位，用于区分复用同一主机和端口的进程实例。
  __u32 nonce;
  // 多种地址族共享存储，访问具体视图前要看地址族。
  union {
    // 通用视图提供地址族和套接字调用入口。
    sockaddr sa;
    // IPv4 视图保存四字节主机地址和网络序端口。
    sockaddr_in sin;
    // IPv6 视图还容纳流信息和作用域编号。
    sockaddr_in6 sin6;
  } u;

  // 空地址将联合体全部清零，严格比较和散列也会读取未用字节。
  entity_addr_t() : type(0), nonce(0) {
    memset(&u, 0, sizeof(u));
  }
  // 只指定协议和实例时，主机与端口仍留待填充。
  entity_addr_t(__u32 _type, __u32 _nonce) : type(_type), nonce(_nonce) {
    memset(&u, 0, sizeof(u));
  }
  // 从协议结构复制地址主体，地址族的字节序转换依平台而定。
  explicit entity_addr_t(const ceph_entity_addr &o) {
    type = o.type;
    nonce = o.nonce;
    memcpy(&u, &o.in_addr, sizeof(u));
#if !defined(__FreeBSD__)
    u.sa.sa_family = ntohs(u.sa.sa_family);
#endif
  }

  // 取得协议标签，不能用它推断主机地址族。
  uint32_t get_type() const { return type; }
  // 只改协议标签，不改变主机、端口或实例标识。
  void set_type(uint32_t t) { type = t; }
  // 仅显式标为旧协议的地址命中，不包含协议未定项。
  bool is_legacy() const { return type == TYPE_LEGACY; }
  // 判断地址能否作为显式二代端点参与筛选。
  bool is_msgr2() const { return type == TYPE_MSGR2; }
  // 识别允许后续指定协议的地址。
  bool is_any() const { return type == TYPE_ANY; }
  // this isn't a guarantee; some client addrs will match it
  // 零端口配非零实例标识只能提示可能是网段，也可能来自客户端。
  bool maybe_cidr() const { return get_port() == 0 && nonce != 0; }

  // 读取用于区分同址实例的无符号值。
  __u32 get_nonce() const { return nonce; }
  // 更新实例标识时保留协议和整个套接字地址。
  void set_nonce(__u32 n) { nonce = n; }

  // 从通用视图读取地址族，决定后续使用哪个结构。
  int get_family() const {
    return u.sa.sa_family;
  }
  // 只写入地址族，不执行两种主机地址之间的转换。
  void set_family(int f) {
    u.sa.sa_family = f;
  }

  // 检查能否按四字节主机地址解释联合体。
  bool is_ipv4() const {
    return u.sa.sa_family == AF_INET;
  }
  // 检查能否使用十六字节主机地址视图。
  bool is_ipv6() const {
    return u.sa.sa_family == AF_INET6;
  }

  // 返回可写的 IPv4 视图，由调用者确保地址族匹配。
  sockaddr_in &in4_addr() {
    return u.sin;
  }
  // 只读访问 IPv4 内容，不复制套接字结构。
  const sockaddr_in &in4_addr() const{
    return u.sin;
  }
  // 允许调用者直接填充 IPv6 地址和作用域。
  sockaddr_in6 &in6_addr(){
    return u.sin6;
  }
  // 只读引用仍由当前地址对象持有。
  const sockaddr_in6 &in6_addr() const{
    return u.sin6;
  }
  // 返回内部通用地址指针，传给套接字接口时配合实际长度使用。
  const sockaddr *get_sockaddr() const {
    return &u.sa;
  }
  // 按地址族计算整个套接字结构所占字节数。
  size_t get_sockaddr_len() const {
    switch (u.sa.sa_family) {
    // IPv4 只传较短的结构，不带联合体剩余空间。
    case AF_INET:
      return sizeof(u.sin);
    // IPv6 使用含作用域字段的完整结构长度。
    case AF_INET6:
      return sizeof(u.sin6);
    }
    // 未知地址族回退到联合体容量，空地址在此也不返回零。
    return sizeof(u);
  }
  // 从指定地址族复制套接字部分，保留协议类型和实例标识。
  bool set_sockaddr(const struct sockaddr *sa)
  {
    switch (sa->sa_family) {
    // 复制 IPv4 前清除旧的较长地址可能留下的尾部字节。
    case AF_INET:
      // pre-zero, since we're only copying a portion of the source
      memset(&u, 0, sizeof(u));
      memcpy(&u.sin, sa, sizeof(u.sin));
      break;
    // IPv6 按自身结构长度复制，不读取外层存储的填充区。
    case AF_INET6:
      // pre-zero, since we're only copying a portion of the source
      memset(&u, 0, sizeof(u));
      memcpy(&u.sin6, sa, sizeof(u.sin6));
      break;
    // 未指定地址族表示清空套接字部分，也算设置成功。
    case AF_UNSPEC:
      memset(&u, 0, sizeof(u));
      break;
    default:
      // 不能识别的地址族返回失败，原联合体保持不变。
      return false;
    }
    return true;
  }

  // 为旧版固定宽度编码生成完整套接字存储副本。
  sockaddr_storage get_sockaddr_storage() const {
    sockaddr_storage ss;
    memcpy(&ss, &u, sizeof(u));
    // 清零联合体之后的空间，避免把未初始化字节写入消息。
    memset((char*)&ss + sizeof(u), 0, sizeof(ss) - sizeof(u));
    return ss;
  }

  // 按内存中的地址字节次序设置 IPv4 的一段，调用者负责将下标限制在零到三。
  void set_in4_quad(int pos, int val) {
    u.sin.sin_family = AF_INET;
    unsigned char *ipq = (unsigned char*)&u.sin.sin_addr.s_addr;
    ipq[pos] = val;
  }
  // 接受主机序端口，按地址族写入相应的网络序字段。
  void set_port(int port) {
    switch (u.sa.sa_family) {
    // IPv4 端口在写入前转换为网络字节序。
    case AF_INET:
      u.sin.sin_port = htons(port);
      break;
    // IPv6 端口使用同样的十六位转换。
    case AF_INET6:
      u.sin6.sin6_port = htons(port);
      break;
    default:
      // 未先指定支持的地址族就设置端口会终止进程。
      ceph_abort();
    }
  }
  // 读取时将两种地址族的端口都换回主机字节序。
  int get_port() const {
    switch (u.sa.sa_family) {
    case AF_INET:
      return ntohs(u.sin.sin_port);
    case AF_INET6:
      return ntohs(u.sin6.sin6_port);
    }
    // 未知地址族按零端口返回，与设置端口时的失败方式不同。
    return 0;
  }

  // 转为旧协议结构时保留实例和套接字内容，类型字段固定写零。
  operator ceph_entity_addr() const {
    ceph_entity_addr a;
    a.type = 0;
    a.nonce = nonce;
    // 先生成补零的完整副本，再按平台要求转换地址族。
    a.in_addr = get_sockaddr_storage();
#if !defined(__FreeBSD__)
    a.in_addr.ss_family = htons(a.in_addr.ss_family);
#endif
    return a;
  }

  // 宽松比较用于主机地址可能尚未补齐的场合，不比较协议标签。
  bool probably_equals(const entity_addr_t &o) const {
    // 即使主机未知，端口也必须一致。
    if (get_port() != o.get_port())
      return false;
    // 同一端口上不同实例不能因地址空白而被视为匹配。
    if (get_nonce() != o.get_nonce())
      return false;
    // 任一方主机空白时，上述两个条件已经足够。
    if (is_blank_ip() || o.is_blank_ip())
      return true;
    // 两边主机都明确时要求整个套接字联合体逐字节相同。
    if (memcmp(&u, &o.u, sizeof(u)) == 0)
      return true;
    return false;
  }

  // 只比较同族主机地址，忽略端口、实例和协议标签。
  bool is_same_host(const entity_addr_t &o) const {
    // 不对不同地址族做映射转换。
    if (u.sa.sa_family != o.u.sa.sa_family)
      return false;
    // 四字节地址可以直接比较整个地址值。
    if (u.sa.sa_family == AF_INET)
      return u.sin.sin_addr.s_addr == o.u.sin.sin_addr.s_addr;
    // 只取 IPv6 主机地址的十六个字节，不比较作用域编号。
    if (u.sa.sa_family == AF_INET6)
      return memcmp(u.sin6.sin6_addr.s6_addr,
		    o.u.sin6.sin6_addr.s6_addr,
		    sizeof(u.sin6.sin6_addr.s6_addr)) == 0;
    // 即使两个未知地址族相同，也不能据此判为同一主机。
    return false;
  }

  // 判断本端是否仍需要从其他地址补齐主机部分。
  bool is_blank_ip() const {
    switch (u.sa.sa_family) {
    // IPv4 的全零通配地址尚未指定具体主机。
    case AF_INET:
      return u.sin.sin_addr.s_addr == INADDR_ANY;
    // IPv6 用完整地址与全零通配值比较。
    case AF_INET6:
      return memcmp(&u.sin6.sin6_addr, &in6addr_any, sizeof(in6addr_any)) == 0;
    // 未知地址族也视为空白，便于查找候选地址时回退。
    default:
      return true;
    }
  }

  // 只检查是否属于支持的两种地址族，通配地址也能通过。
  bool is_ip() const {
    switch (u.sa.sa_family) {
    case AF_INET:
    case AF_INET6:
      return true;
    default:
      return false;
    }
  }

  // 只导出数字主机部分，无法转换时返回空字符串。
  std::string ip_only_to_str() const;
  // 输出主机和端口，IPv6 主机用方括号包围。
  std::string ip_n_port_to_str() const;

  // 生成不带协议前缀但保留实例标识的旧式地址文本。
  std::string get_legacy_str() const;

  // 视图入口要求消费全部输入，默认协议可由调用者覆盖。
  bool parse(const std::string_view s, int default_type=TYPE_DEFAULT);
  // 指针入口允许只解析前缀，可选输出指向首个未消费字符。
  bool parse(const char *s, const char **end = 0, int default_type=TYPE_DEFAULT);

  // 旧格式的第一个零字节已被外层读取，从剩余占位字段继续。
  void decode_legacy_addr_after_marker(ceph::buffer::list::const_iterator& bl)
  {
    using ceph::decode;
    __u8 marker;
    __u16 rest;
    // 再消费一字节和两字节，使游标越过四字节旧类型字段。
    decode(marker, bl);
    decode(rest, bl);
    // 实例标识位于固定大小套接字记录之前。
    decode(nonce, bl);
    sockaddr_storage ss;
    // 先恢复平台地址布局，再将有效地址部分装入联合体。
    decode(ss, bl);
    set_sockaddr((sockaddr*)&ss);
    // 旧格式没有可用协议标签，按地址族是否指定区分空地址和旧协议。
    if (get_family() == AF_UNSPEC) {
      type = TYPE_NONE;
    } else {
      type = TYPE_LEGACY;
    }
  }

  // Right now, these only deal with sockaddr_storage that have only family and content.
  // Apparently on BSD there is also an ss_len that we need to handle; this requires
  // broader study

  // 编码布局由对端能力位控制，不能只看本地址的协议标签。
  void encode(ceph::buffer::list& bl, uint64_t features) const {
    using ceph::encode;
    // 缺少新地址能力时沿用固定长度布局，写完直接返回。
    if ((features & CEPH_FEATURE_MSG_ADDR2) == 0) {
      // 旧类型占位值为四字节零，首字节同时供解码器识别格式。
      encode((__u32)0, bl);
      encode(nonce, bl);
      // 将实际地址扩充为固定宽度的套接字记录。
      sockaddr_storage ss = get_sockaddr_storage();
      encode(ss, bl);
      return;
    }
    // 标记一引出带版本头的单个地址。
    encode((__u8)1, bl);
    ENCODE_START(1, 1, bl);
    // 支持相应版本的接收方可以直接识别原协议标签。
    if (HAVE_FEATURE(features, SERVER_NAUTILUS)) {
      encode(type, bl);
    } else {
      // map any -> legacy for old clients.  this is primary for the benefit
      // of OSDMap's blocklist, but is reasonable in general since any: is
      // meaningless for pre-nautilus clients or daemons.
      // 兼容转换只修改副本，不影响本地地址表。
      auto t = type;
      // 旧端无法解释未定协议时把它映射成旧协议。
      if (t == TYPE_ANY) {
	t = TYPE_LEGACY;
      }
      encode(t, bl);
    }
    // 实例标识紧随类型，随后写入含地址族在内的结构字节数。
    encode(nonce, bl);
    __u32 elen = get_sockaddr_len();
    encode(elen, bl);
    if (elen) {
      // 单独编码地址族，平台编号差异在写入前处理。
      uint16_t ss_family = u.sa.sa_family;
#if defined(_WIN32)
      if (ss_family == AF_INET6) {
        ss_family = AF_INET6_LINUX;
      }
#endif
      encode(ss_family, bl);
      // 从数据字段起追加剩余字节，避免重复写入地址族。
      bl.append(u.sa.sa_data, elen - offsetof(struct sockaddr, sa_data));
    }
    ENCODE_FINISH(bl);
  }
  // 先识别格式标记，再按对应布局恢复单地址。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 marker;
    decode(marker, bl);
    // 零标记转交旧格式续读入口，避免重复消费标记。
    if (marker == 0) {
      decode_legacy_addr_after_marker(bl);
      return;
    }
    // 单地址入口拒绝向量标记和其他未知格式。
    if (marker != 1)
      throw ceph::buffer::malformed_input("entity_addr_t marker != 1");
    DECODE_START(1, bl);
    // 版本头之后先恢复协议和实例，再处理变长地址。
    decode(type, bl);
    decode(nonce, bl);
    __u32 elen;
    decode(elen, bl);
    // 长度为零时跳过套接字部分，不会主动清除原有内容。
    if (elen) {
#if defined(__FreeBSD__) || defined(__APPLE__)
      u.sa.sa_len = 0;
#endif
      uint16_t ss_family;
      // 非零长度必须足够读取两字节地址族。
      if (elen < sizeof(ss_family)) {
	throw ceph::buffer::malformed_input("elen smaller than family len");
      }
      decode(ss_family, bl);
#if defined(_WIN32)
      if (ss_family == AF_INET6_LINUX) {
        ss_family = AF_INET6;
      }
#endif
      // 确定本机地址族后才能选取目标结构的容量。
      u.sa.sa_family = ss_family;
      // 从总长度扣除已读取的族字段，只校验剩余数据。
      elen -= sizeof(ss_family);
      // 若超出对应结构的数据区，抛出格式异常而不执行拷贝。
      if (elen > get_sockaddr_len() - offsetof(struct sockaddr, sa_data)) {
	throw ceph::buffer::malformed_input("elen exceeds sockaddr len");
      }
      // 只覆盖输入声明的字节范围，未额外清零剩余空间。
      bl.copy(elen, u.sa.sa_data);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  std::string fmt_print() const; ///< used by the default fmt formatter

  static std::list<entity_addr_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(entity_addr_t)

std::ostream& operator<<(std::ostream& out, const entity_addr_t &addr);

// 严格相等要求整块表示相同，协议、实例和未用字节也参与比较。
inline bool operator==(const entity_addr_t& a, const entity_addr_t& b) { return memcmp(&a, &b, sizeof(a)) == 0; }
// 任一字节不同即视为不同端点。
inline bool operator!=(const entity_addr_t& a, const entity_addr_t& b) { return memcmp(&a, &b, sizeof(a)) != 0; }
// 用对象字节序列建立顺序，并非按主机序端口数值排序。
inline bool operator<(const entity_addr_t& a, const entity_addr_t& b) { return memcmp(&a, &b, sizeof(a)) < 0; }
// 非严格排序允许两端点的字节表示完全相同。
inline bool operator<=(const entity_addr_t& a, const entity_addr_t& b) { return memcmp(&a, &b, sizeof(a)) <= 0; }
// 反向比较仍遵循同一套字节顺序。
inline bool operator>(const entity_addr_t& a, const entity_addr_t& b) { return memcmp(&a, &b, sizeof(a)) > 0; }
// 大于等于也包含所有字节都一致的情况。
inline bool operator>=(const entity_addr_t& a, const entity_addr_t& b) { return memcmp(&a, &b, sizeof(a)) >= 0; }

namespace std {
// 散列覆盖与严格相等相同的整块地址表示。
template<> struct hash<entity_addr_t> {
  size_t operator()( const entity_addr_t& x ) const {
    static blobhash H;
    return H(&x, sizeof(x));
  }
};
} // namespace std

// 同一实体可公布多个协议地址，向量的顺序参与连接查找。
struct entity_addrvec_t {
  // 保存原始候选顺序，首项在多个回退路径中有特殊意义。
  std::vector<entity_addr_t> v;

  // 默认没有任何候选地址。
  entity_addrvec_t() {}
  // 显式包装单地址时保留该项，即使它本身为空地址。
  explicit entity_addrvec_t(const entity_addr_t& a) : v({ a }) {}

  // 统计候选条目数，不检查各条目的主机是否有效。
  unsigned size() const { return v.size(); }
  // 判断是否缺少全部目标，异步发送入口会拒绝空向量。
  bool empty() const { return v.empty(); }

  // 严格查找首个旧协议地址，缺失时返回空地址。
  entity_addr_t legacy_addr() const {
    return addr_of_type(entity_addr_t::TYPE_LEGACY);
  }
  // 为只接受旧协议表示的调用者生成副本，未必存在真实旧协议监听。
  entity_addr_t as_legacy_addr() const {
    // 按原顺序查找，先出现的未定协议项也可能早于显式旧地址被选中。
    for (auto& a : v) {
      // 已是旧协议的条目可以直接返回。
      if (a.is_legacy()) {
	return a;
      }
      // 未定协议只在返回副本上改成旧协议。
      if (a.is_any()) {
	auto b = a;
	b.set_type(entity_addr_t::TYPE_LEGACY);
	return b;
      }
    }
    // hrm... lie!
    // 找不到上述两类时强制改写首项副本，空向量也会得到带旧标签的默认地址。
    auto a = front();
    a.set_type(entity_addr_t::TYPE_LEGACY);
    return a;
  }
  // 按值提供首个候选，调用者不必直接解引用空向量。
  entity_addr_t front() const {
    if (!v.empty()) {
      return v.front();
    }
    // 无候选时返回默认空地址。
    return entity_addr_t();
  }
  // 优先选择显式旧地址，回退时保留首项的原协议标签。
  entity_addr_t legacy_or_front_addr() const {
    for (auto& a : v) {
      // 略过所有非旧协议条目，包括协议未定的地址。
      if (a.type == entity_addr_t::TYPE_LEGACY) {
	return a;
      }
    }
    // 全部未命中时才交给首项接口处理空向量。
    return front();
  }
  // 从旧地址或原首项生成省略协议标签的文本。
  std::string get_legacy_str() const {
    return legacy_or_front_addr().get_legacy_str();
  }

  // 精确查找二代地址，不用未定协议代替。
  entity_addr_t msgr2_addr() const {
    return addr_of_type(entity_addr_t::TYPE_MSGR2);
  }
  // 异步端已绑定时据此判断是否保留目标中的二代地址。
  bool has_msgr2() const {
    for (auto& a : v) {
      // 只需有一条显式二代地址就返回真。
      if (a.is_msgr2()) {
	return true;
      }
    }
    return false;
  }

  // 按请求协议选择候选，具体版本没有明确主机时允许回退到未定协议。
  entity_addr_t pick_addr(uint32_t type) const {
    entity_addr_t picked_addr;
    switch (type) {
    case entity_addr_t::TYPE_LEGACY:
      [[fallthrough]];
    case entity_addr_t::TYPE_MSGR2:
      // 两个具体版本都先精确查找对应类型。
      picked_addr = addr_of_type(type);
      break;
    case entity_addr_t::TYPE_ANY:
      // 请求方不限定协议时直接取首项，不再筛选主机。
      return front();
    default:
      // 未支持的请求类型直接返回空地址。
      return {};
    }
    // 精确匹配还要有非空主机才优先使用。
    if (!picked_addr.is_blank_ip()) {
      return picked_addr;
    } else {
      // 缺失或主机空白时只再查找未定协议项，不改选另一个具体版本。
      return addr_of_type(entity_addr_t::TYPE_ANY);
    }
  }

  // 线性查找指定标签，多个同类条目中只返回第一项。
  entity_addr_t addr_of_type(uint32_t type) const {
    for (auto &a : v) {
      if (a.type == type) {
        return a;
      }
    }
    // 未命中时返回默认值，和明确存在的通配地址需按场景区分。
    return entity_addr_t();
  }

  // 支持单地址与方括号列表，失败时不保留已读列表前缀。
  bool parse(const char *s, const char **end = 0);

  // 将各候选端口并入调用者已有集合，重复端口自动合并。
  void get_ports(std::set<int> *ports) const {
    for (auto& a : v) {
      // 未指定端口返回的零值也会进入集合。
      ports->insert(a.get_port());
    }
  }
  // 从空集合开始收集本向量使用的端口。
  std::set<int> get_ports() const {
    std::set<int> r;
    get_ports(&r);
    return r;
  }

  // 根据能力编码完整向量或单个显式旧地址。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 接受两种单地址格式以及带标记的向量格式。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<entity_addrvec_t> generate_test_instances();

  // 兼容只知道一个旧端点的对端，同时保留完整向量的严格匹配。
  bool legacy_equals(const entity_addrvec_t& o) const {
    // 包括空向量在内，顺序和内容都相同即可匹配。
    if (v == o.v) {
      return true;
    }
    // 本端仅有一个旧地址时只要求对方首个旧地址与之相等。
    if (v.size() == 1 &&
	front().is_legacy() &&
	front() == o.legacy_addr()) {
      return true;
    }
    // 反向也允许对方只持有一个相同的旧地址。
    if (o.v.size() == 1 &&
	o.front().is_legacy() &&
	o.front() == legacy_addr()) {
      return true;
    }
    return false;
  }

  // 逐位置宽松匹配，调用者须保证对方至少有本端这么多项。
  bool probably_equals(const entity_addrvec_t& o) const {
    // 只遍历本端长度，本端为空时直接视为匹配。
    for (unsigned i = 0; i < v.size(); ++i) {
      // 任一位置的端口、实例或已知主机不匹配就提前失败。
      if (!v[i].probably_equals(o.v[i])) {
	return false;
      }
    }
    return true;
  }
  // 按完整地址查找成员，异步端据此识别指向自身单个地址的目标。
  bool contains(const entity_addr_t& a) const {
    for (auto& i : v) {
      // 严格相等才命中，只有主机相同不足以走回环。
      if (a == i) {
	return true;
      }
    }
    return false;
  }
  // 向量中任一地址与目标同族且主机相同即可。
  bool is_same_host(const entity_addr_t& a) const {
    for (auto& i : v) {
      // 此处忽略端口和实例，适用于只关心主机的判断。
      if (i.is_same_host(a)) {
	return true;
      }
    }
    return false;
  }

  friend std::ostream& operator<<(std::ostream& out, const entity_addrvec_t& av);

  // 严格向量相等要求条数、位置和每个地址都一致。
  friend bool operator==(const entity_addrvec_t& l, const entity_addrvec_t& r) {
    return l.v == r.v;
  }
  // 即使候选集合相同，排列不同也视为不同向量。
  friend bool operator!=(const entity_addrvec_t& l, const entity_addrvec_t& r) {
    return l.v != r.v;
  }
  // 逐项按字典序比较，共同前缀相同时较短者在前。
  friend bool operator<(const entity_addrvec_t& l, const entity_addrvec_t& r) {
    return l.v < r.v;  // see lexicographical_compare()
  }
  // 反向排序同样保留候选顺序的意义。
  friend bool operator>(const entity_addrvec_t& l, const entity_addrvec_t& r) {
    return l.v > r.v;  // see lexicographical_compare()
  }
};
WRITE_CLASS_ENCODER_FEATURES(entity_addrvec_t);
#if FMT_VERSION >= 90000
template <> struct fmt::formatter<entity_addrvec_t> : fmt::ostream_formatter {};
#endif

namespace std {
// 为向量键逐项累加完整地址散列。
template<> struct hash<entity_addrvec_t> {
  size_t operator()( const entity_addrvec_t& x) const {
    static blobhash H;
    size_t r = 0;
    // 加法不区分排列，发生碰撞时仍需比较有序向量。
    for (auto& i : x.v) {
      r += H((const char*)&i, sizeof(i));
    }
    return r;
  }
};
} // namespace std

/*
 * a particular entity instance
 */
// 将逻辑身份与一个具体端点配对，表示某次运行的实体实例。
struct entity_inst_t {
  // 名称决定角色和编号，地址变化不必改变它。
  entity_name_t name;
  // 单地址中的实例标识可区分同名实体的不同启动周期。
  entity_addr_t addr;
  // 默认由两个成员分别构造空身份和空地址。
  entity_inst_t() {}
  // 将给定逻辑名与端点复制到同一个实例中。
  entity_inst_t(entity_name_t n, const entity_addr_t& a) : name(n), addr(a) {}
  // 从协议实例分别恢复身份和地址两个成员。
  // cppcheck-suppress noExplicitConstructor
  entity_inst_t(const ceph_entity_inst& i) : name(i.name), addr(i.addr) { }
  // 也可由分开传入的两个协议字段构造实例。
  entity_inst_t(const ceph_entity_name& n, const ceph_entity_addr &a) : name(n), addr(a) {}
  // 转回协议实例时沿用各成员的旧结构转换规则。
  operator ceph_entity_inst() {
    ceph_entity_inst i = {name, addr};
    return i;
  }

  // 先写逻辑身份，再按接收方能力选择单地址布局。
  void encode(ceph::buffer::list& bl, uint64_t features) const {
    using ceph::encode;
    encode(name, bl);
    // 能力位仅传给地址编码器，名称字段次序固定。
    encode(addr, bl, features);
  }
  // 按相同次序恢复身份和地址，由地址首字节区分布局。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    decode(name, bl);
    decode(addr, bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<entity_inst_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(entity_inst_t)


// 同名且完整端点一致才视为同一实例。
inline bool operator==(const entity_inst_t& a, const entity_inst_t& b) {
  return a.name == b.name && a.addr == b.addr;
}
// 名称或地址任一改变都能区分实例。
inline bool operator!=(const entity_inst_t& a, const entity_inst_t& b) {
  return a.name != b.name || a.addr != b.addr;
}
// 实例先按逻辑名排序，同名时再用完整地址打破平局。
inline bool operator<(const entity_inst_t& a, const entity_inst_t& b) {
  return a.name < b.name || (a.name == b.name && a.addr < b.addr);
}
// 同名实例由地址的非严格比较决定先后。
inline bool operator<=(const entity_inst_t& a, const entity_inst_t& b) {
  return a.name < b.name || (a.name == b.name && a.addr <= b.addr);
}
// 交换操作数复用小于关系，保持两种方向的顺序一致。
inline bool operator>(const entity_inst_t& a, const entity_inst_t& b) { return b < a; }
// 反向的非严格比较也允许完全相同的实例。
inline bool operator>=(const entity_inst_t& a, const entity_inst_t& b) { return b <= a; }

namespace std {
  // 实例散列同时使用身份键和端点键。
  template<> struct hash< entity_inst_t >
  {
    size_t operator()( const entity_inst_t& x ) const
    {
      static hash< entity_name_t > H;
      static hash< entity_addr_t > I;
      // 异或合并两部分散列，最终仍按名称和完整地址判等。
      return H(x.name) ^ I(x.addr);
    }
  };
} // namespace std


inline std::ostream& operator<<(std::ostream& out, const entity_inst_t &i)
{
  return out << i.name << " " << i.addr;
}
inline std::ostream& operator<<(std::ostream& out, const ceph_entity_inst &i)
{
  entity_inst_t n = i;
  return out << n;
}

#endif
