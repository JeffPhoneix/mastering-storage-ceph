// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#include "msg_types.h"

#include <arpa/inet.h>
#include <stdlib.h>
#include <string.h>
#include <netdb.h>

#include <sstream>

#include <fmt/format.h>

#include "common/Formatter.h"
#include "include/container_ios.h"

// 从带角色前缀的名称解析逻辑身份，失败时可能已经改写部分字段。
bool entity_name_t::parse(std::string_view s)
{
  // 让指针越过匹配的角色和点号，剩余部分交给十进制转换。
  const char* start = s.data();
  // 监视器前缀必须从输入首字符开始。
  if (s.find("mon.") == 0) {
    _type = TYPE_MON;
    start += 4;
  // 存储守护进程与元数据服务器即使编号相同也分属不同角色。
  } else if (s.find("osd.") == 0) {
    _type = TYPE_OSD;
    start += 4;
  // 识别元数据服务器后从点号后的首字符读取编号。
  } else if (s.find("mds.") == 0) {
    _type = TYPE_MDS;
    start += 4;
  // 客户端前缀较长，连同点号共跳过七个字符。
  } else if (s.find("client.") == 0) {
    _type = TYPE_CLIENT;
    start += 7;
  // 管理器使用独立类型，不能按监视器身份查找。
  } else if (s.find("mgr.") == 0) {
    _type = TYPE_MGR;
    start += 4;
  } else {
    // 未知前缀直接失败，不尝试只解析数字。
    return false;
  }
  // 拒绝点号后紧跟空白，避免数字转换自动跳过它。
  if (isspace(*start))
    return false;
  char *end = nullptr;
  // 按有符号十进制写入编号，负数会被身份接口视作尚未分配。
  _num = strtoll(start, &end, 10);
  // 未消费任何数字就不能构成完整身份。
  if (end == nullptr || end == start) {
    return false;
  } else {
    // 数字结束位置必须恰好落在视图末端，不接受额外后缀。
    return end == s.data() + s.size();
  }
}

void entity_name_t::dump(ceph::Formatter *f) const
{
  f->dump_string("type", type_str());
  f->dump_unsigned("num", num());
}

void entity_addr_t::dump(ceph::Formatter *f) const
{
  f->dump_string("type", get_type_name(type));
  f->dump_stream("addr") << get_sockaddr();
  f->dump_unsigned("nonce", nonce);
}

void entity_inst_t::dump(ceph::Formatter *f) const
{
  f->dump_object("name", name);
  f->dump_object("addr", addr);
}

std::list<entity_name_t> entity_name_t::generate_test_instances()
{
  std::list<entity_name_t> o;
  o.push_back(entity_name_t(entity_name_t::MON()));
  o.push_back(entity_name_t(entity_name_t::MON(1)));
  o.push_back(entity_name_t(entity_name_t::OSD(1)));
  o.push_back(entity_name_t(entity_name_t::CLIENT(1)));
  return o;
}

std::list<entity_addr_t> entity_addr_t::generate_test_instances()
{
  std::list<entity_addr_t> o;
  o.push_back(entity_addr_t());
  entity_addr_t a;
  a.set_nonce(1);
  o.push_back(a);
  entity_addr_t b;
  b.set_type(entity_addr_t::TYPE_LEGACY);
  b.set_nonce(5);
  b.set_family(AF_INET);
  b.set_in4_quad(0, 127);
  b.set_in4_quad(1, 0);
  b.set_in4_quad(2, 1);
  b.set_in4_quad(3, 2);
  b.set_port(2);
  o.push_back(b);
  return o;
}

std::list<entity_inst_t> entity_inst_t::generate_test_instances()
{
  std::list<entity_inst_t> o;
  o.push_back(entity_inst_t());
  entity_name_t name;
  entity_addr_t addr;
  entity_inst_t a(name, addr);
  o.push_back(std::move(a));
  return o;
}

// 视图重载要求整个输入恰好表示一个地址。
bool entity_addr_t::parse(const std::string_view s, int default_type)
{
  const char* start = s.data();
  const char* end = nullptr;
  // 借用指针重载报告的停止位置，底层仍按以零结尾的字符序列扫描。
  bool got = parse(start, &end, default_type);
  // 即使前缀有效，只要还有字符未消费就拒绝整段输入。
  return got && end == start + s.size();
}

// 解析单个地址前缀，按需把未消费部分交回地址列表解析器。
bool entity_addr_t::parse(const char *s, const char **end, int default_type)
{
  // 先清除旧地址，未提供的端口和实例标识因此从零开始。
  *this = entity_addr_t();

  const char *start = s;
  // 调用者需要停止位置时先指向起点，失败时不报告部分进度。
  if (end) {
    *end = s;
  }

  // 未写协议前缀时沿用调用者指定的默认类型。
  int newtype = default_type;
  // 显式旧协议前缀覆盖默认值，后面的字符才是主机地址。
  if (strncmp("v1:", s, 3) == 0) {
    start += 3;
    newtype = TYPE_LEGACY;
  // 显式二代协议地址不再受默认协议选择影响。
  } else if (strncmp("v2:", s, 3) == 0) {
    start += 3;
    newtype = TYPE_MSGR2;
  // 保留协议未定的语义，供后续按需选择具体版本。
  } else if (strncmp("any:", s, 4) == 0) {
    start += 4;
    newtype = TYPE_ANY;
  // 单个短横线表示空地址，此时对象仍是刚重置的默认值。
  } else if (*s == '-') {
    newtype = TYPE_NONE;
    // 前缀模式只消费短横线，把后续分隔符留给上层。
    if (end) {
      *end = s + 1;
    }
    return true;
  }

  bool brackets = false;
  // 记住左方括号，解析主机后必须先匹配右括号才能读取端口。
  if (*start == '[') {
    start++;
    brackets = true;
  }
  
  // inet_pton() requires a null terminated input, so let's fill two
  // buffers, one with ipv4 allowed characters, and one with ipv6, and
  // then see which parses.
  char buf4[39];
  char *o = buf4;
  const char *p = start;
  // 从主机起点收集数字和点，遇到端口冒号即停止。
  while (o < buf4 + sizeof(buf4) &&
	 *p && ((*p == '.') ||
		(*p >= '0' && *p <= '9'))) {
    *o++ = *p++;
  }
  *o = 0;

  char buf6[64];  // actually 39 + null is sufficient.
  o = buf6;
  // 从同一起点重新扫描，避免沿用前一次候选的结束位置。
  p = start;
  // IPv6 候选允许十六进制字符和冒号，右方括号可明确主机边界。
  while (o < buf6 + sizeof(buf6) &&
	 *p && ((*p == ':') ||
		(*p >= '0' && *p <= '9') ||
		(*p >= 'a' && *p <= 'f') ||
		(*p >= 'A' && *p <= 'F'))) {
    *o++ = *p++;
  }
  *o = 0;
  //cout << "buf4 is '" << buf4 << "', buf6 is '" << buf6 << "'" << std::endl;

  // ipv4?
  struct in_addr a4;
  struct in6_addr a6;
  // 优先验证点分地址，成功后按实际匹配长度定位后缀。
  if (inet_pton(AF_INET, buf4, &a4)) {
    u.sin.sin_addr.s_addr = a4.s_addr;
    u.sa.sa_family = AF_INET;
    p = start + strlen(buf4);
  // 点分地址不成立时再验证 IPv6，并保存完整的十六字节地址。
  } else if (inet_pton(AF_INET6, buf6, &a6)) {
    u.sa.sa_family = AF_INET6;
    memcpy(&u.sin6.sin6_addr, &a6, sizeof(a6));
    p = start + strlen(buf6);
  } else {
    // 两种数字地址都无法识别时直接失败，不进行域名解析。
    return false;
  }

  // 开头使用括号时只接受紧跟主机的闭括号。
  if (brackets) {
    if (*p != ']')
      return false;
    p++;
  }
  
  //cout << "p is " << *p << std::endl;
  // 仅在主机后还有冒号时解析端口，否则保持零值。
  if (*p == ':') {
    // parse a port, too!
    p++;
    // 数值转换与游标推进分开，空数字串也可能被转换为零。
    int port = atoi(p);
    // 此处只检查端口上界，超出十六位范围即停止解析。
    if (port > MAX_PORT_NUMBER) {
      return false;
    }
    // 由地址族决定写入哪个网络字节序端口字段。
    set_port(port);
    // 只越过连续数字，后面的斜线或列表分隔符留给下一步。
    while (*p && *p >= '0' && *p <= '9')
      p++;
  }

  // 斜线引出实例标识，省略时保留初始零值。
  if (*p == '/') {
    // parse nonce, too
    p++;
    int non = atoi(p);
    // 标识按地址字段的无符号宽度保存，游标仍只跨过数字。
    set_nonce(non);
    while (*p && *p >= '0' && *p <= '9')
      p++;
  }

  // 成功时返回首个未消费字符，调用者可继续解析同一字符串。
  if (end)
    *end = p;

  // 地址主体和可选后缀均处理完才写入选定的协议类型。
  type = newtype;

  //cout << *this << std::endl;
  return true;
}

std::ostream& operator<<(std::ostream& out, const entity_addr_t &addr)
{
  if (addr.type == entity_addr_t::TYPE_NONE) {
    return out << "-";
  }
  if (addr.type != entity_addr_t::TYPE_ANY) {
    out << entity_addr_t::get_type_name(addr.type) << ":";
  }
  out << addr.get_sockaddr() << '/' << addr.nonce;
  return out;
}

std::string entity_addr_t::fmt_print() const
{
  if (type == entity_addr_t::TYPE_NONE) {
    return "-";
  }
  std::ostringstream out;  //< \todo use fmt::format
  out << get_sockaddr();

  if (type == entity_addr_t::TYPE_ANY) {
    return fmt::format("{}/{}", out.str(), nonce);
  } else {
    return fmt::format("{}:{}/{}", get_type_name(type), out.str(), nonce);
  }
}

std::ostream& operator<<(std::ostream& out, const sockaddr *psa)
{
  char buf[NI_MAXHOST] = { 0 };

  switch (psa->sa_family) {
  case AF_INET:
    {
      const sockaddr_in *sa = (const sockaddr_in*)psa;
      inet_ntop(AF_INET, &sa->sin_addr, buf, NI_MAXHOST);
      return out << buf << ':'
		 << ntohs(sa->sin_port);
    }
  case AF_INET6:
    {
      const sockaddr_in6 *sa = (const sockaddr_in6*)psa;
      inet_ntop(AF_INET6, &sa->sin6_addr, buf, NI_MAXHOST);
      return out << '[' << buf << "]:"
		 << ntohs(sa->sin6_port);
    }
  default:
    return out << "(unrecognized address family " << psa->sa_family << ")";
  }
}

std::ostream& operator<<(std::ostream& out, const sockaddr_storage &ss)
{
  return out << (const sockaddr*)&ss;
}


// entity_addrvec_t

// 解析单地址或带方括号的地址列表，并返回已消费的范围。
bool entity_addrvec_t::parse(const char *s, const char **end)
{
  // 保存最初位置，以便列表中途失败时撤销整段进度。
  const char *orig_s = s;
  const char *static_end;
  // 即使调用者不需要结束位置，循环仍需用它定位下一项。
  if (!end) {
    end = &static_end;
  } else {
    *end = s;
  }
  // 每次重新建立向量，解析失败不会恢复调用前的内容。
  v.clear();
  bool brackets = false;
  // 首字符为左方括号时，先区分单个 IPv6 主机和列表外框。
  if (*s == '[') {
    // weirdness: make sure this isn't an IPV6 addr!
    entity_addr_t a;
    const char *p;
    // 只有不能解析为带括号的单个 IPv6 地址时才消费列表左括号。
    if (!a.parse(s, &p) || !a.is_ipv6()) {
      // it's not
      brackets = true;
      ++s;
    }
  }
  // 每轮从当前游标尝试读取一个地址及其可选端口和实例标识。
  while (*s) {
    entity_addr_t a;
    // 使用前缀解析，让逗号或列表右括号留在停止位置。
    bool r = a.parse(s, end);
    if (!r) {
      // 列表内任一项失败都清空已收集的地址并回退到原始起点。
      if (brackets) {
	v.clear();
	*end = orig_s;
	return false;
      }
      // 单地址失败时直接结束，最终由空向量给出失败结果。
      break;
    }
    // 按输入顺序保存地址，首项可能参与后续协议选择。
    v.push_back(a);
    s = *end;
    // 没有列表外框时只取一项，不吞掉外层调用者的分隔符。
    if (!brackets) {
      break;
    }
    // 列表中只有逗号表示还有下一项，其他字符转交闭括号检查。
    if (*s != ',') {
      break;
    }
    ++s;
  }
  if (brackets) {
    // 确认右括号后将停止位置推进到整个列表之后。
    if (*s == ']') {
      ++s;
      *end = s;
    } else {
      // 缺少闭括号时撤销已读前缀，不能把残缺列表当成成功结果。
      *end = orig_s;
      v.clear();
      return false;
    }
  }
  // 至少解析到一个地址才算成功。
  return !v.empty();
}

// 按接收方地址编码能力选择单个旧地址或完整有序向量。
void entity_addrvec_t::encode(ceph::buffer::list& bl, uint64_t features) const
{
  using ceph::encode;
  // 缺少多地址能力时仅查找显式旧协议地址，未找到则编码空地址。
  if ((features & CEPH_FEATURE_MSG_ADDR2) == 0) {
    // encode a single legacy entity_addr_t for unfeatured peers
    // 将能力掩码置零，强制单地址编码器使用旧版固定布局。
    encode(legacy_addr(), bl, 0);
    return;
  }
  // 标记二表示后续是向量，区别于零和一表示的单地址。
  encode((__u8)2, bl);
  // 向每个元素继续传递能力位，以便按对端版本转换类型。
  encode(v, bl, features);
}

// 从首字节判断发送方写入的是旧单地址、新单地址还是向量。
void entity_addrvec_t::decode(ceph::buffer::list::const_iterator& bl)
{
  using ceph::decode;
  __u8 marker;
  decode(marker, bl);
  // 零标记已经消费，旧格式解码器从剩余三个占位字节开始。
  if (marker == 0) {
    // legacy!
    entity_addr_t addr;
    addr.decode_legacy_addr_after_marker(bl);
    // 单地址解码完成后用它替换整个旧向量。
    v.clear();
    v.push_back(addr);
    return;
  }
  // 标记一的单地址已读过首字节，直接从版本头续读。
  if (marker == 1) {
    entity_addr_t addr;
    DECODE_START(1, bl);
    // 先恢复协议类型和实例标识，再读取套接字地址字节数。
    decode(addr.type, bl);
    decode(addr.nonce, bl);
    __u32 elen;
    decode(elen, bl);
    // 长度为零时保留新建地址中已清零的联合体。
    if (elen) {
      struct sockaddr *sa = (struct sockaddr *)addr.get_sockaddr();
#if defined(__FreeBSD__) || defined(__APPLE__)
      sa->sa_len = 0;
#endif
      uint16_t ss_family;
      // 非空地址至少要容纳地址族字段，否则按畸形输入退出。
      if (elen < sizeof(ss_family)) {
        throw ceph::buffer::malformed_input("elen smaller than family len");
      }
      // 先读出地址族，才能计算对应结构允许的最大数据长度。
      decode(ss_family, bl);
      sa->sa_family = ss_family;
      // 已经消费的地址族字节不再计入后续拷贝。
      elen -= sizeof(ss_family);
      // 声明的剩余长度超过该地址族容量时抛错，避免覆盖目标结构之外的内存。
      if (elen > addr.get_sockaddr_len() - offsetof(struct sockaddr, sa_data)) {
        throw ceph::buffer::malformed_input("elen exceeds sockaddr len");
      }
      // 仅复制声明范围内的地址内容，未写到的区域保持初始值。
      bl.copy(elen, sa->sa_data);
    }
    DECODE_FINISH(bl);
    // 版本段读取完毕后才发布仅含这一项的新向量。
    v.clear();
    v.push_back(addr);
    return;
  }
  // 超出已知三种标记的输入不能按向量猜测解码。
  if (marker > 2)
    throw ceph::buffer::malformed_input("entity_addrvec_marker > 2");
  // 余下唯一合法标记为二，按容器格式读取元素数量和各地址。
  decode(v, bl);
}

void entity_addrvec_t::dump(ceph::Formatter *f) const
{
  f->open_array_section("addrvec");
  for (auto p = v.begin(); p != v.end(); ++p) {
    f->dump_object("addr", *p);
  }
  f->close_section();
}

std::list<entity_addrvec_t> entity_addrvec_t::generate_test_instances()
{
  std::list<entity_addrvec_t> ls;
  ls.push_back(entity_addrvec_t());
  ls.push_back(entity_addrvec_t());
  ls.back().v.push_back(entity_addr_t());
  ls.push_back(entity_addrvec_t());
  ls.back().v.push_back(entity_addr_t());
  ls.back().v.push_back(entity_addr_t());
  return ls;
}

std::ostream& operator<<(std::ostream& out, const entity_addrvec_t& av) {
  if (av.v.empty()) {
    return out;
  } else if (av.v.size() == 1) {
    return out << av.v[0];
  } else {
    return out << av.v;
  }
}

// 提取纯数字主机地址，供只需要主机部分的调用者使用。
std::string entity_addr_t::ip_only_to_str() const 
{
  const char *host_ip = NULL;
  char addr_buf[INET6_ADDRSTRLEN];
  switch (get_family()) {
  // IPv4 只传入地址字段，省去端口和实例标识。
  case AF_INET:
    host_ip = inet_ntop(AF_INET, &in4_addr().sin_addr, 
                        addr_buf, INET_ADDRSTRLEN);
    break;
  // IPv6 使用能容纳完整文本的缓冲区长度。
  case AF_INET6:
    host_ip = inet_ntop(AF_INET6, &in6_addr().sin6_addr, 
                        addr_buf, INET6_ADDRSTRLEN);
    break;
  default:
    break;
  }
  // 无法转换或地址族未知时返回空字符串。
  return host_ip ? host_ip : "";
}

// 组合供网络调用者使用的主机和端口，不带协议前缀及实例标识。
std::string entity_addr_t::ip_n_port_to_str() const
{
  // 用方括号隔开 IPv6 内部冒号和端口分隔符。
  if (is_ipv6()) {
    return fmt::format("[{}]:{}", ip_only_to_str(), get_port());
  } else {
    return fmt::format("{}:{}", ip_only_to_str(), get_port());
  }
}

// 旧格式保留端口和实例标识，省去协议类型前缀。
std::string entity_addr_t::get_legacy_str() const {
  std::ostringstream ss;
  ss << get_sockaddr() << "/" << get_nonce();
  return ss.str();
}
