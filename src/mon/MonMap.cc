// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "MonMap.h"

#include <algorithm>
#include <limits>
#include <sstream>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>

#ifdef WITH_CRIMSON
#include <seastar/core/fstream.hh>
#include <seastar/core/reactor.hh>
#include <seastar/net/dns.hh>
#include "crimson/common/config_proxy.h"
#endif

#include "common/Formatter.h"

#include "include/ceph_fs.h"
#include "include/ceph_features.h"
#include "include/container_ios.h"
#include "include/addr_parsing.h"
#include "auth/Crypto.h"
#include "common/ceph_argparse.h"
#include "common/ceph_json.h"
#include "common/ceph_time_fmt.h"
#include "common/dns_resolve.h"
#include "common/errno.h"
#include "common/dout.h"
#include "common/Clock.h"
#include "mon/health_check.h"

using std::list;
using std::map;
using std::ostream;
using std::ostringstream;
using std::set;
using std::string;
using std::vector;

using ceph::DNSResolver;
using ceph::Formatter;

#ifdef WITH_CRIMSON
namespace {
  seastar::logger& logger()
  {
    return crimson::get_logger(ceph_subsys_monc);
  }
}
#endif

// 根据接收方特性追加一条带版本和长度的成员记录。
void mon_info_t::encode(ceph::buffer::list& bl, uint64_t features) const
{
  // 默认写第六版，最低兼容版本仍允许旧读者只取前缀。
  uint8_t v = 6;
  uint8_t min_v = 1;
  // 即使带有故障域位置也保留原兼容下限，设置位置的限制由上层检查。
  if (!crush_loc.empty()) {
    // we added crush_loc in version 5, but need to let old clients decode it
    // so just leave the min_v at version 1. Monitors are protected
    // from misunderstandings about location because setting it is blocked
    // on FEATURE_PINGING
    min_v = 1;
  }
  // 缺少 Nautilus 能力时声明为第二版，使对端按单地址布局读取。
  if (!HAVE_FEATURE(features, SERVER_NAUTILUS)) {
    v = 2;
  }
  // 先写记录头，结束时再回填整个记录的长度。
  ENCODE_START(v, min_v, bl);
  // 成员短名在所有版本中都位于地址之前。
  encode(name, bl);
  // 旧布局只能容纳一个端点，不能直接发送地址向量。
  if (v < 3) {
    ceph_assert(min_v == 1);
    // 优先选取成员实际登记的旧协议地址。
    auto a = public_addrs.legacy_addr();
    // 找到旧协议端点时按连接支持的地址格式编码。
    if (a != entity_addr_t()) {
      encode(a, bl, features);
    } else {
      // note: we don't have a legacy addr here, so lie so that it looks
      // like one, just so that old clients get a valid-looking map.
      // they won't be able to talk to the v2 mons, but that's better
      // than nothing.
      // 仅转换地址表示，无法让只监听新协议的成员接受旧连接。
      encode(public_addrs.as_legacy_addr(), bl, features);
    }
  } else {
    // 新布局保留同一成员的多个协议端点。
    encode(public_addrs, bl, features);
  }
  // 优先级属于第二版前缀，后续字段即便写出也由读者按声明版本取舍。
  encode(priority, bl);
  encode(weight, bl);
  encode(crush_loc, bl);
  encode(time_added, bl);
  // 封好长度边界，使旧读者能跳过不识别的尾部。
  ENCODE_FINISH(bl);
}

// 按记录自身的版本恢复成员信息，外层成员图另有版本号。
void mon_info_t::decode(ceph::buffer::list::const_iterator& p)
{
  // 检查兼容版本并确定本条记录的结束位置。
  DECODE_START(6, p);
  decode(name, p);
  // 地址向量解码器也能接收旧格式的单地址。
  decode(public_addrs, p);
  // 第一版没有选址优先级，不能从后续字节补读。
  if (struct_v >= 2) {
    decode(priority, p);
  }
  // 从第四版起才将权重作为有效字段读取。
  if (struct_v >= 4) {
    decode(weight, p);
  }
  // 第五版增加按层级保存的故障域位置。
  if (struct_v >= 5) {
    decode(crush_loc, p);
  }
  // 第六版才有加入时间，旧记录不会覆盖该字段。
  if (struct_v >= 6) {
    decode(time_added, p);
  }
  // 校验读取边界并越过剩余扩展字段，定位到下一条记录。
  DECODE_FINISH(p);
}

void mon_info_t::print(ostream& out) const
{
  out << "mon." << name
      << "(addrs " << public_addrs
      << " priority " << priority
      << " weight " << weight
      << " crush_location " << crush_loc
      << " added " << time_added
      << ")";
}

void mon_info_t::dump(ceph::Formatter *f) const
{
  f->dump_string("name", name);
  f->dump_object("public_addrs", public_addrs);
  f->dump_stream("addr") << public_addrs.get_legacy_str(); /* sigh: backwards compat */
  f->dump_string("public_addr", public_addrs.get_legacy_str()); /* sighhhhh */
  f->dump_int("priority", priority);
  f->dump_float("weight", weight);
  f->dump_string("time_added", fmt::format("{}", time_added));
  encode_json("crush_location", crush_loc, f);
}

list<mon_info_t> mon_info_t::generate_test_instances()
{
  list<mon_info_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().name = "noname";
  ls.back().public_addrs.parse("v1:1.2.3.4:567/890");
  ls.back().priority = 1;
  ls.back().weight = 1.0;
  ls.back().crush_loc.emplace("root", "default");
  ls.back().crush_loc.emplace("host", "foo");
  ls.back().time_added = ceph::real_clock::from_time_t(1);
  return ls;
}
namespace {
  // 旧图未显式保存编号，各节点需用相同的比较规则重建顺序。
  struct rank_cmp {
    // 比较时优先选旧协议地址，缺失时退到地址向量首项。
    bool operator()(const mon_info_t &a, const mon_info_t &b) const {
      // 排序地址相同仍按名字区分，避免有序集合合并不同成员。
      if (a.public_addrs.legacy_or_front_addr() == b.public_addrs.legacy_or_front_addr())
        return a.name < b.name;
      return a.public_addrs.legacy_or_front_addr() < b.public_addrs.legacy_or_front_addr();
    }
  };
}

// 从成员记录重新推导旧式编号，覆盖此前的显式顺序。
void MonMap::calc_legacy_ranks()
{
  // 每个成员占一个从零开始的连续下标。
  ranks.resize(mon_info.size());

  // Used to order entries according to public_addr, because that's
  // how the ranks are expected to be ordered by. We may expand this
  // later on, according to some other criteria, by specifying a
  // different comparator.
  //
  // Please note that we use a 'set' here instead of resorting to
  // std::sort() because we need more info than that's available in
  // the vector. The vector will thus be ordered by, e.g., public_addr
  // while only containing the names of each individual monitor.
  // The only way of achieving this with std::sort() would be to first
  // insert every mon_info_t entry into a vector 'foo', std::sort() 'foo'
  // with custom comparison functions, and then copy each invidual entry
  // to a new vector. Unless there's a simpler way, we don't think the
  // added complexity makes up for the additional memory usage of a 'set'.
  // 临时集合保留完整记录，比较器才可同时使用地址和名字。
  set<mon_info_t, rank_cmp> tmp;

  // 遍历按名字组织的主表，逐个插入后改由地址决定顺序。
  for (auto p = mon_info.begin(); p != mon_info.end(); ++p) {
    mon_info_t &m = p->second;
    tmp.insert(m);
  }

  // map the set to the actual ranks etc
  unsigned i = 0;
  // 按排序结果依次写回短名，向量下标就是旧式 rank。
  for (auto p = tmp.begin(); p != tmp.end(); ++p, ++i) {
    ranks[i] = p->name;
  }
}

// 从当前成员表重建端点索引，供选举和探测消息反查来源。
void MonMap::calc_addr_mons() {
  // populate addr_mons
  // 先清除已删除成员或旧地址留下的映射。
  addr_mons.clear();
  // 同一成员的每个协议端点都要能独立反查到它。
  for (auto& p : mon_info) {
    for (auto& a : p.second.public_addrs.v) {
      // 同一地址只能映射到一个名字，新增成员时会检查冲突。
      addr_mons[a] = p.first;
    }
  }
}

// 展开各成员地址并追加到已有列表，不清空调用方先前收集的内容。
void MonMap::list_addrs(std::list<entity_addr_t>& ls) const {
  // 外层按成员短名遍历，内层保留该成员的端点顺序。
  for (auto& i : mon_info) {
    for (auto& j : i.second.public_addrs.v) {
      ls.push_back(j);
    }
  }
}

// 从本图移除成员，保留旧编号供应用新图时调整连通性记录。
void MonMap::remove(const std::string &name) {
  // this must match what we do in ConnectionTracker::notify_rank_removed
  // 调用方须先确认成员存在，重复删除会触发断言。
  ceph_assert(mon_info.count(name));
  // 在压缩编号表前保存被删除者的位置。
  int rank = get_rank(name);
  // 从主表和禁任名单同步去掉这个名字。
  mon_info.erase(name);
  disallowed_leaders.erase(name);
  ceph_assert(mon_info.count(name) == 0);
  // 仅记录实际找到的编号，避免把负一写入无符号集合。
  if (rank >= 0 ) {
    removed_ranks.insert(rank);
  }
  // 支持显式编号时保留其他成员的相对次序。
  if (get_required_features().contains_all(
        ceph::features::mon::FEATURE_NAUTILUS)) {
    // 删除一个槽位，后续成员的编号统一减一。
    ranks.erase(std::find(ranks.begin(), ranks.end(), name));
    // 编号表与成员表必须仍然一一对应。
    ceph_assert(ranks.size() == mon_info.size());
  } else {
    // 旧图按余下成员的地址重新确定编号。
    calc_legacy_ranks();
  }
  // 一次清除该成员名下的所有协议端点。
  calc_addr_mons();
}

// 将记录转移到新键，并同步记录内部及索引中的名字。
void MonMap::rename(std::string oldname, std::string newname) {
  // 源名必须存在且目标名未被占用，防止覆盖另一成员。
  ceph_assert(contains(oldname));
  ceph_assert(!contains(newname));
  // 先复制完整记录再删旧键，保留原地址、位置和加入时间。
  mon_info[newname] = mon_info[oldname];
  mon_info.erase(oldname);
  // 编码会写出记录内的名字，需要与新键一致。
  mon_info[newname].name = newname;
  // 显式编号允许改名后继续占用原槽位。
  if (get_required_features().contains_all(
        ceph::features::mon::FEATURE_NAUTILUS)) {
    *std::find(ranks.begin(), ranks.end(), oldname) = newname;
    ceph_assert(ranks.size() == mon_info.size());
  } else {
    // 旧式排序用名字打破地址相同的平局，改名后需重排。
    calc_legacy_ranks();
  }
  // 地址不变，但按地址查询时应返回新名字。
  calc_addr_mons();
}

// 在编号向量内移动一个成员，区间内其他成员顺次补位。
int MonMap::set_rank(const std::string& name, int rank) {
  // 先定位旧槽位，缺少该名字时不改动向量。
  int oldrank = get_rank(name);
  // 找不到成员时优先报告名字不存在。
  if (oldrank < 0) {
    return -ENOENT;
  }
  // 目标必须落在原有编号区间内，不能借此扩容。
  if (rank < 0 || rank >= (int)ranks.size()) {
    return -EINVAL;
  }
  // 目标与原位置相同也算成功，无需移动。
  if (oldrank != rank) {
    // 先移除旧项再按最终下标插入，避免同一名字占两个槽位。
    ranks.erase(ranks.begin() + oldrank);
    ranks.insert(ranks.begin() + rank, name);
  }
  return 0;
}

// 按成员表判断短名是否存在，无需遍历编号。
bool MonMap::contains(const std::string& name) const {
  return mon_info.count(name);
}

// 从主表逐个核对端点，允许调用方只检查归属而不取名字。
bool MonMap::contains(const entity_addr_t &a, std::string *name) const {
  // 一个成员可能同时登记新旧协议地址，任一地址相等即可返回。
  for (auto& i : mon_info) {
    for (auto& j : i.second.public_addrs.v) {
      if (j == a) {
        // 只有提供了输出位置才复制命中的成员短名。
        if (name) {
          *name = i.first;
        }
        return true;
      }
    }
  }
  // 未命中时不改写调用方原有名字。
  return false;
}

// 判断输入与任一成员的地址集合是否相交。
bool MonMap::contains(const entity_addrvec_t &av, std::string *name) const {
  // 先按成员表顺序查找，因此跨成员匹配时以先遇到的成员为准。
  for (auto& i : mon_info) {
    for (auto& j : i.second.public_addrs.v) {
      // 将每个已登记端点与输入向量逐项比对。
      for (auto& k : av.v) {
        // 命中一对就结束，无需两个向量顺序或长度相同。
        if (j == k) {
          // 输出指针为空时只返回匹配结果。
          if (name) {
            *name = i.first;
          }
          return true;
        }
      }
    }
  }
  // 空向量或全部端点均不相符时返回失败。
  return false;
}

// 从反向索引查单个端点，未登记时用空串表示缺失。
std::string MonMap::get_name(const entity_addr_t& a) const {
  std::map<entity_addr_t, std::string>::const_iterator p = addr_mons.find(a);
  // 查询失败不在索引中创建占位记录。
  if (p == addr_mons.end())
    return std::string();
  else
    return p->second;
}

// 按来访者提供的地址顺序查找所属成员。
std::string MonMap::get_name(const entity_addrvec_t& av) const {
  // 逐个尝试协议端点，首个已登记地址决定返回值。
  for (auto& i : av.v) {
    std::map<entity_addr_t, std::string>::const_iterator p = addr_mons.find(i);
    if (p != addr_mons.end())
      return p->second;
  }
  // 所有地址均未知时返回空串。
  return std::string();
}

// 从当前编号表查找短名，不使用主表的字典顺序。
int MonMap::get_rank(const std::string& n) const {
  if (auto found = std::find(ranks.begin(), ranks.end(), n);
      found != ranks.end()) {
    // 向量起点到命中位置的距离就是从零开始的编号。
    return std::distance(ranks.begin(), found);
  } else {
    // 负一表示成员未列入当前编号表。
    return -1;
  }
}

// 将消息来源地址转为当前成员编号。
int MonMap::get_rank(const entity_addr_t& a) const {
  std::string n = get_name(a);
  // 仅在反查到非空短名后才搜索编号表。
  if (!n.empty()) {
    return get_rank(n);
  }
  return -1;
}

// 通过地址组定位成员，允许只匹配其中一个协议端点。
int MonMap::get_rank(const entity_addrvec_t& av) const {
  std::string n = get_name(av);
  // 没有已知地址时沿用查找失败的负一哨兵。
  if (!n.empty()) {
    return get_rank(n);
  }
  return -1;
}

// 通过输出参数取回端点所属名字，返回值单独表示是否命中。
bool MonMap::get_addr_name(const entity_addr_t& a, std::string& name) {
  // 先查存在性，避免下标访问为未知地址创建空名字。
  if (addr_mons.count(a) == 0)
    return false;
  name = addr_mons[a];
  return true;
}

// 借用成员表中的地址组，调用方应先确认名字有效。
const entity_addrvec_t& MonMap::get_addrs(const std::string& n) const {
  // 此接口要求成员已登记，无法用空地址表示查找失败。
  ceph_assert(mon_info.count(n));
  std::map<std::string,mon_info_t>::const_iterator p = mon_info.find(n);
  return p->second.public_addrs;
}

// 按当前编号解析发送目标，向量下标必须仍在范围内。
const entity_addrvec_t& MonMap::get_addrs(unsigned m) const {
  ceph_assert(m < ranks.size());
  // 经短名转到主表，复用按名字取地址的检查。
  return get_addrs(ranks[m]);
}

// 已知成员更换整组地址时保留现有编号顺序。
void MonMap::set_addrvec(const std::string& n, const entity_addrvec_t& a) {
  // 不允许通过替换端点隐式创建新成员。
  ceph_assert(mon_info.count(n));
  mon_info[n].public_addrs = a;
  // 清除旧端点并登记新端点，此处不会重算旧式编号。
  calc_addr_mons();
}

// 读取已知成员的优先级，数值越小客户端越先尝试。
uint16_t MonMap::get_priority(const std::string& n) const {
  auto it = mon_info.find(n);
  // 未知名字不能按默认优先级零参与选址。
  ceph_assert(it != mon_info.end());
  return it->second.priority;
}

// 返回客户端对同一优先级成员做加权随机排序时使用的权重。
uint16_t MonMap::get_weight(const std::string& n) const {
  auto it = mon_info.find(n);
  // 名字缺失与已登记但权重为零是两种情况。
  ceph_assert(it != mon_info.end());
  return it->second.weight;
}

// 仅更新成员记录中的选址权重，不改变多数门槛。
void MonMap::set_weight(const std::string& n, uint16_t v) {
  auto it = mon_info.find(n);
  // 要求名字已存在，避免引入没有地址和编号的记录。
  ceph_assert(it != mon_info.end());
  it->second.weight = v;
}

// 按连接能力选择整图布局，待提交图由 MonmapMonitor 传入当前 quorum 的共同连接特性。
void MonMap::encode(ceph::buffer::list& blist, uint64_t con_features) const
{
  // 不支持成员短名的对端只能读取第一版实例数组。
  if ((con_features & CEPH_FEATURE_MONNAMES) == 0) {
    using ceph::encode;
    // 最早的版本号占两个字节，后接原始集群标识和图版本。
    __u16 v = 1;
    encode(v, blist);
    ceph::encode_raw(fsid, blist);
    encode(epoch, blist);
    // 按编号预留实例槽位，不能按名字顺序发送。
    vector<entity_inst_t> mon_inst(ranks.size());
    // 用数字编号构造实例名，每个实例只带旧协议地址。
    for (unsigned n = 0; n < ranks.size(); n++) {
      mon_inst[n].name = entity_name_t::MON(n);
      mon_inst[n].addr = get_addrs(n).legacy_addr();
    }
    // 数组和两个时间戳写完即结束，后续布局不再追加。
    encode(mon_inst, blist, con_features);
    encode(last_changed, blist);
    encode(created, blist);
    return;
  }

  // 只有仍需单地址表的版本才构造这份兼容数据。
  map<string,entity_addr_t> legacy_mon_addr;
  if (!HAVE_FEATURE(con_features, MONENC) ||
      !HAVE_FEATURE(con_features, SERVER_NAUTILUS)) {
    // 每个短名只选一个旧协议端点。
    for (auto& [name, info] : mon_info) {
      // see note in mon_info_t::encode()
      auto addr = info.public_addrs.legacy_addr();
      // 没有旧端点时转换表示以便旧读者解析，不保证连接成功。
      if (addr == entity_addr_t()) {
        addr = info.public_addrs.as_legacy_addr();
      }
      legacy_mon_addr[name] = addr;
    }
  }

  // 支持名字但不支持 MONENC 时只发送第二版的短名到地址映射。
  if (!HAVE_FEATURE(con_features, MONENC)) {
    /* we keep the mon_addr map when encoding to ensure compatibility
       * with clients and other monitors that do not yet support the 'mons'
       * map. This map keeps its original behavior, containing a mapping of
       * monitor id (i.e., 'foo' in 'mon.foo') to the monitor's public
       * address -- which is obtained from the public address of each entry
       * in the 'mons' map.
       */
    using ceph::encode;
    __u16 v = 2;
    encode(v, blist);
    ceph::encode_raw(fsid, blist);
    encode(epoch, blist);
    // 该布局没有完整成员记录，接收端需自行重建编号。
    encode(legacy_mon_addr, blist, con_features);
    encode(last_changed, blist);
    encode(created, blist);
    return;
  }

  // 支持 MONENC 但缺少 Nautilus 能力时使用第五版兼容布局。
  if (!HAVE_FEATURE(con_features, SERVER_NAUTILUS)) {
    ENCODE_START(5, 3, blist);
    ceph::encode_raw(fsid, blist);
    encode(epoch, blist);
    // 先保留旧地址表，让只能识别早期字段的读者正常定位时间戳。
    encode(legacy_mon_addr, blist, con_features);
    encode(last_changed, blist);
    encode(created, blist);
    // 分别保存两类能力，便于区分永久要求和可关闭要求。
    encode(persistent_features, blist);
    encode(optional_features, blist);
    // 再写完整成员表，内层记录也按同一连接特性选择布局。
    encode(mon_info, blist, con_features);
    ENCODE_FINISH(blist);
    return;
  }

  // 当前布局从第六版起省略旧地址表，最低读者须理解显式编号。
  ENCODE_START(10, 6, blist);
  ceph::encode_raw(fsid, blist);
  encode(epoch, blist);
  encode(last_changed, blist);
  encode(created, blist);
  encode(persistent_features, blist);
  encode(optional_features, blist);
  // 成员详情按名字组织，另写编号向量才能保留指定的选举顺序。
  encode(mon_info, blist, con_features);
  encode(ranks, blist);
  // 最低发行版与本次删除的旧编号均随图传递。
  encode(min_mon_release, blist);
  encode(removed_ranks, blist);
  // 固定用一个字节表示选举策略，避免依赖枚举的内存宽度。
  uint8_t t = strategy;
  encode(t, blist);
  // 禁任名单按名字保存，应用图时再解析成编号。
  encode(disallowed_leaders, blist);
  // 拉伸模式、仲裁者和暂时失联的成员共同决定跨站点选举约束。
  encode(stretch_mode_enabled, blist);
  encode(tiebreaker_mon, blist);
  encode(stretch_marked_down_mons, blist);

  /*
   * We do not check quorum features here before encoding v10 fields. Older
   * monitors will safely skip these with compat_v < 10. Furthermore, if the
   * AES256K feature is actively configured, the INCOMPAT flag is set, strictly
   * preventing older monitors from joining the quorum and potentially dropping
   * these fields if they were to become leader.
   */
  // 第十版把认证版本与算法配置放在可跳过的尾部。
  encode(auth_epoch, blist);
  encode(auth_service_cipher, blist);
  {
    // 排序副本使相同允许集合得到稳定的编码，原向量保持不变。
    auto v = auth_allowed_ciphers;
    std::sort(v.begin(), v.end());
    encode(v, blist);
  }
  // 首选算法独立编码，不能从排序后的首项推断。
  encode(auth_preferred_cipher, blist);
  ENCODE_FINISH(blist);
}

// 根据整图版本恢复成员、编号和选举约束，最后重建本地派生索引。
void MonMap::decode(ceph::buffer::list::const_iterator& p)
{
  map<string,entity_addr_t> mon_addr;
  // 兼容早期双字节版本头，从第三版起解析兼容版本和长度。
  DECODE_START_LEGACY_COMPAT_LEN_16(10, 3, 3, p);
  // 先恢复集群标识和图版本，选举器解码对端图后会比较双方版本。
  ceph::decode_raw(fsid, p);
  decode(epoch, p);
  // 第一版仅有实例向量，需要合成名字才能转为现有主表。
  if (struct_v == 1) {
    vector<entity_inst_t> mon_inst;
    decode(mon_inst, p);
    // 按数组下标加字符零生成单字符名，沿用历史命名规则。
    for (unsigned i = 0; i < mon_inst.size(); i++) {
      char n[2];
      n[0] = '0' + i;
      n[1] = 0;
      string name = n;
      mon_addr[name] = mon_inst[i].addr;
    }
  // 第二至第五版在时间戳前保留单地址映射。
  } else if (struct_v < 6) {
    decode(mon_addr, p);
  }
  decode(last_changed, p);
  decode(created, p);
  // 第四版起才携带永久能力与可选能力。
  if (struct_v >= 4) {
    decode(persistent_features, p);
    decode(optional_features, p);
  }
  // 早于第五版的图只能从单地址表补出成员记录。
  if (struct_v < 5) {
    // generate mon_info from legacy mon_addr
    // 每个旧地址包装成仅含一个端点的地址向量。
    for (auto& [name, addr] : mon_addr) {
      mon_info_t &m = mon_info[name];
      m.name = name;
      m.public_addrs = entity_addrvec_t(addr);
    }
  } else {
    // 第五版起以完整成员表为准，不再从兼容地址表构造。
    decode(mon_info, p);
  }
  // 第六版以前需从地址推导编号，不能直接沿用主表遍历顺序。
  if (struct_v < 6) {
    calc_legacy_ranks();
  } else {
    // 新版必须保留发送方给出的顺序，否则相同编号可能指向不同成员。
    decode(ranks, p);
  }
  // 第七版起直接使用图中规定的最低发行版。
  if (struct_v >= 7) {
    decode(min_mon_release, p);
  } else {
    // 旧图缺少版本门槛，改从不可撤销的能力推断。
    min_mon_release = infer_ceph_release_from_mon_features(persistent_features);
  }
  // 第八版起才恢复删除记录、选举策略和禁任名单。
  if (struct_v >= 8) {
    decode(removed_ranks, p);
    uint8_t t;
    decode(t, p);
    // 将线上单字节值还原为本地策略枚举。
    strategy = static_cast<election_strategy>(t);
    decode(disallowed_leaders, p);
  }
  // 第九版开始保存拉伸模式相关状态。
  if (struct_v >= 9) {
    decode(stretch_mode_enabled, p);
    decode(tiebreaker_mon, p);
    decode(stretch_marked_down_mons, p);
  } else {
    // 复用对象读取旧图时显式清掉先前的拉伸配置。
    stretch_mode_enabled = false;
    tiebreaker_mon = "";
    stretch_marked_down_mons.clear();
  }
  // 第十版起以图中的认证版本和算法选择为准。
  if (struct_v >= 10) {
    decode(auth_epoch, p);
    decode(auth_service_cipher, p);
    decode(auth_allowed_ciphers, p);
    decode(auth_preferred_cipher, p);
  } else {
    /* When decoding an old MonMap, choose defaults reasonable for an existing
     * cluster:
     */
    // 旧集群从认证版本零开始，允许两种算法但仍首选原有的 AES。
    auth_epoch = 0;
    auth_service_cipher = CEPH_CRYPTO_AES;
    auth_allowed_ciphers = {CEPH_CRYPTO_AES, CEPH_CRYPTO_AES256KRB5};
    auth_preferred_cipher = CEPH_CRYPTO_AES;
  }
  // 反向索引不在编码中，必须按本次读取的成员地址重新生成。
  calc_addr_mons();
  // 校验当前图的长度边界并跳过未知扩展。
  DECODE_FINISH(p);
}

list<MonMap> MonMap::generate_test_instances()
{
  list<MonMap> o;

  o.emplace_back(); /* empty */

  {
    auto& map = o.emplace_back();
    map.epoch = 1;
    map.last_changed = utime_t(123, 456);
    map.created = utime_t(789, 101112);
    auto& info = map.add("one", entity_addrvec_t());
    info.time_added = ceph::real_clock::from_time_t(2468);
  }

  {
    MonMap m;
    m.epoch = 1;
    m.last_changed = utime_t(123, 456);

    {
      entity_addrvec_t empty_addr_one = entity_addrvec_t(entity_addr_t());
      empty_addr_one.v[0].set_nonce(1);
      auto& info = m.add("empty_addr_one", empty_addr_one);
      info.time_added = ceph::real_clock::from_time_t(123456);
    }

    {
      entity_addrvec_t empty_addr_two = entity_addrvec_t(entity_addr_t());
      empty_addr_two.v[0].set_nonce(2);
      auto& info = m.add("empty_addr_two", empty_addr_two);
      info.time_added = ceph::real_clock::from_time_t(100000);
    }

    const char *local_pub_addr_s = "127.0.1.2";

    const char *end_p = local_pub_addr_s + strlen(local_pub_addr_s);
    entity_addrvec_t local_pub_addr;
    local_pub_addr.parse(local_pub_addr_s, &end_p);

    {
      auto& info = m.add(mon_info_t("filled_pub_addr", entity_addrvec_t(local_pub_addr), 1, 1));
      info.time_added = ceph::real_clock::from_time_t(1);
    }

    {
      auto& info = m.add("empty_addr_zero", entity_addrvec_t());
      info.time_added = ceph::real_clock::from_time_t(1);
    }
    o.push_back(std::move(m));
  }
  return o;
}

// read from/write to a file
// 将当前图写成独立文件，此操作不推进 Paxos 提交版本。
int MonMap::write(const char *fn) 
{
  // encode
  ceph::buffer::list bl;
  // 本地文件使用全部支持的特性，保留显式编号和扩展字段。
  encode(bl, CEPH_FEATURES_ALL);
  
  // 直接把文件写入结果交给调用方。
  return bl.write_file(fn);
}

// 先读完整文件再解码，区分文件访问错误与格式异常。
int MonMap::read(const char *fn) 
{
  // read
  ceph::buffer::list bl;
  std::string error;
  // 读取错误由负返回值报告，失败时不尝试解释缓冲区。
  int r = bl.read_file(fn, &error);
  if (r < 0)
    return r;
  // 解码异常向上传递，由引导入口决定如何报告。
  decode(bl);
  return 0;
}

// 将一个新成员移入主表并维护与当前特性匹配的编号顺序。
mon_info_t& MonMap::add(mon_info_t&& m)
{
  // 已有短名必须先移除，避免覆盖记录却重复增加编号。
  ceph_assert(mon_info.count(m.name) == 0);
  // 逐个确认端点未归属其他成员，防止反查时混淆身份。
  for (auto& a : m.public_addrs.v) {
    ceph_assert(addr_mons.count(a) == 0);
  }
  // 以本次入图的墙钟时间覆盖传入时间。
  m.time_added = ceph::real_clock::now();
  // 移动前先用原名定位表项，随后由表项持有成员数据。
  auto& info = mon_info[m.name];
  info = std::move(m);
  // 具备显式编号能力时，新成员排在末尾，原成员编号不变。
  if (get_required_features().contains_all(ceph::features::mon::FEATURE_NAUTILUS)) {
    ranks.push_back(info.name);
    // 每次追加后核对编号数量与成员数量。
    ceph_assert(ranks.size() == mon_info.size());
  } else {
    // 旧式编号取决于地址，新成员可能插入现有顺序中间。
    calc_legacy_ranks();
  }
  // 先让所有新端点可被反查，再返回表内记录供调用方补充属性。
  calc_addr_mons();
  return info;
}

void MonMap::print_summary(ostream& out) const
{
  out << "e" << epoch << ": "
      << mon_info.size() << " mons at {";
  // the map that we used to print, as it was, no longer
  // maps strings to the monitor's public address, but to
  // mon_info_t instead. As such, print the map in a way
  // that keeps the expected format.
  bool has_printed = false;
  for (auto p = mon_info.begin(); p != mon_info.end(); ++p) {
    if (has_printed)
      out << ",";
    out << p->first << "=" << p->second.public_addrs;
    has_printed = true;
  }
  out << "}" << " removed_ranks: {" << removed_ranks << "}";
  out << " disallowed_leaders: {" << disallowed_leaders << "}";
}
 
void MonMap::print(ostream& out) const
{
  out << "epoch " << epoch << "\n";
  out << "fsid " << fsid << "\n";
  out << "last_changed " << last_changed << "\n";
  out << "created " << created << "\n";
  out << "min_mon_release " << to_integer<unsigned>(min_mon_release)
      << " (" << min_mon_release << ")\n";
  out << "election_strategy: " << strategy << "\n";
  if (stretch_mode_enabled) {
    out << "stretch_mode_enabled " << stretch_mode_enabled << "\n";
    out << "tiebreaker_mon " << tiebreaker_mon << "\n";
  }
  if (stretch_mode_enabled ||
      !disallowed_leaders.empty()) {
    out << "disallowed_leaders " << disallowed_leaders << "\n";
  }
  for (unsigned rank = 0; auto& name : ranks) {
    auto& info = get(name);
    out << rank++ << ": " << info.public_addrs << " mon." << name;
    if (!info.crush_loc.empty()) {
      out << "; crush_location " << info.crush_loc;
    }
    out << "\n";
  }
  out << "auth_epoch " << auth_epoch << "\n";
  out << "auth_service_cipher " << CryptoManager::get_key_type_name(auth_service_cipher) << "\n";
  {
    out << "auth_allowed_ciphers ";
    bool first = true;
    for (auto& c : auth_allowed_ciphers) {
      if (!first) out << ", ";
      out << CryptoManager::get_key_type_name(c);
      first = false;
    }
    out << "\n";
  }
  out << "auth_preferred_cipher " << CryptoManager::get_key_type_name(auth_preferred_cipher) << "\n";
}

void MonMap::dump(Formatter *f) const
{
  f->dump_unsigned("epoch", epoch);
  f->dump_unsigned("auth_epoch", auth_epoch);

  f->open_object_section("auth_service_cipher");
  f->dump_string("name", CryptoManager::get_key_type_name(auth_service_cipher));
  f->dump_int("value", auth_service_cipher);
  f->close_section();

  f->open_array_section("auth_allowed_ciphers");
  for (auto const& k : auth_allowed_ciphers) {
    f->open_object_section("key_type");
    f->dump_string("name", CryptoManager::get_key_type_name(k));
    f->dump_int("value", k);
    f->close_section();
  }
  f->close_section();

  f->open_object_section("auth_preferred_cipher");
  f->dump_string("name", CryptoManager::get_key_type_name(auth_preferred_cipher));
  f->dump_int("value", auth_preferred_cipher);
  f->close_section();

  f->dump_stream("fsid") <<  fsid;
  last_changed.gmtime(f->dump_stream("modified"));
  created.gmtime(f->dump_stream("created"));
  f->dump_unsigned("min_mon_release", to_integer<unsigned>(min_mon_release));
  f->dump_string("min_mon_release_name", to_string(min_mon_release));
  f->dump_int ("election_strategy", strategy);
  f->dump_stream("disallowed_leaders") << disallowed_leaders;
  f->dump_bool("stretch_mode", stretch_mode_enabled);
  f->dump_string("tiebreaker_mon", tiebreaker_mon);
  f->dump_stream("removed_ranks") << removed_ranks;
  f->open_object_section("features");
  persistent_features.dump(f, "persistent");
  optional_features.dump(f, "optional");
  f->close_section();
  f->open_array_section("mons");
  for (unsigned rank = 0; auto& name : ranks) {
    auto const& info = get(name);
    f->open_object_section("mon");
    f->dump_int("rank", rank++);
    info.dump(f);
    f->close_section();
  }
  f->close_section();
}

void MonMap::dump_summary(Formatter *f) const
{
  f->dump_unsigned("epoch", epoch);
  f->dump_string("min_mon_release_name", to_string(min_mon_release));
  f->dump_unsigned("num_mons", ranks.size());
}

// 将单个引导地址扩展为连接候选，按值传入便于分别改写协议与端口。
// an ambiguous mon addr may be legacy or may be msgr2--we aren' sure.
// when that happens we need to try them both (unless we can
// reasonably infer from the port number which it is).
void MonMap::_add_ambiguous_addr(const string& name,
                                 entity_addr_t addr,
                                 int priority,
                                 int weight,
                                 bool for_mkfs)
{
  // 已指定协议时尊重该选择，不再尝试另一种协议。
  if (addr.get_type() != entity_addr_t::TYPE_ANY) {
    // a v1: or v2: prefix was specified
    // 端口为零表示缺省，根据协议选用对应的标准端口。
    if (addr.get_port() == 0) {
      // use default port
      // 旧协议使用传统 Monitor 端口。
      if (addr.get_type() == entity_addr_t::TYPE_LEGACY) {
	addr.set_port(CEPH_MON_PORT_LEGACY);
      // 新协议使用 IANA 分配的 Monitor 端口。
      } else if (addr.get_type() == entity_addr_t::TYPE_MSGR2) {
	addr.set_port(CEPH_MON_PORT_IANA);
      } else {
	// wth
	// 无法推断此类型的默认端口，放弃这条地址。
	return;
      }
      // 补齐端口后再查重，避免与显式给出默认端口的记录冲突。
      if (!contains(addr)) {
	add(name, entity_addrvec_t(addr), priority, weight);
      }
    } else {
      // 协议和端口都已给出时直接按原端点去重。
      if (!contains(addr)) {
	add(name, entity_addrvec_t(addr), priority, weight);
      }
    }
  } else {
    // no v1: or v2: prefix specified
    // 未指定协议时先用传统端口识别旧协议。
    if (addr.get_port() == CEPH_MON_PORT_LEGACY) {
      // legacy port implies legacy addr
      addr.set_type(entity_addr_t::TYPE_LEGACY);
      // 同一旧协议端点只登记一次。
      if (!contains(addr)) {
	// 临时寻址为推断出的旧端点加后缀，建库则保留原成员名。
	if (!for_mkfs) {
	  add(name + "-legacy", entity_addrvec_t(addr), priority, weight);
	} else {
	  add(name, entity_addrvec_t(addr), priority, weight);
	}
      }
    // 新协议标准端口足以确定类型，不再生成旧协议候选。
    } else if (addr.get_port() == CEPH_MON_PORT_IANA) {
      // iana port implies msgr2 addr
      addr.set_type(entity_addr_t::TYPE_MSGR2);
      // 类型确定后只添加尚未登记的端点。
      if (!contains(addr)) {
	add(name, entity_addrvec_t(addr), priority, weight);
      }
    // 协议和端口都缺失时需要同时考虑两个默认端点。
    } else if (addr.get_port() == 0) {
      // no port; include both msgr2 and legacy ports
      // 临时图把两种连接尝试分开登记，各自独立查重。
      if (!for_mkfs) {
	addr.set_type(entity_addr_t::TYPE_MSGR2);
	addr.set_port(CEPH_MON_PORT_IANA);
	// 新协议候选沿用临时名。
	if (!contains(addr)) {
	  add(name, entity_addrvec_t(addr), priority, weight);
	}
	// 复用地址副本时同时更换协议和端口。
	addr.set_type(entity_addr_t::TYPE_LEGACY);
	addr.set_port(CEPH_MON_PORT_LEGACY);
	// 旧协议候选使用不同名字，避免覆盖新协议记录。
	if (!contains(addr)) {
	  add(name + "-legacy", entity_addrvec_t(addr), priority, weight);
	}
      } else {
	// 建库时两个端点属于同一成员，只应占一个编号。
	entity_addrvec_t av;
	addr.set_type(entity_addr_t::TYPE_MSGR2);
	addr.set_port(CEPH_MON_PORT_IANA);
	// 先放新协议端点，再追加旧协议端点。
	av.v.push_back(addr);
	addr.set_type(entity_addr_t::TYPE_LEGACY);
	addr.set_port(CEPH_MON_PORT_LEGACY);
	av.v.push_back(addr);
	// 任一端点已经登记就跳过整组，不拆出部分成员。
	if (!contains(av)) {
	  add(name, av, priority, weight);
	}
      }
    } else {
      // 非标准端口无法区分协议，先按新协议登记且保留端口。
      addr.set_type(entity_addr_t::TYPE_MSGR2);
      if (!contains(addr)) {
	add(name, entity_addrvec_t(addr), priority, weight);
      }
      // 只有临时寻址才在同一非标准端口再尝试旧协议。
      if (!for_mkfs) {
	// try legacy on same port too
	addr.set_type(entity_addr_t::TYPE_LEGACY);
	// 旧协议类型也参与端点比较，可以与同端口的新协议候选并存。
	if (!contains(addr)) {
	  add(name + "-legacy", entity_addrvec_t(addr), priority, weight);
	}
      }
    }
  }
}

// 为引导地址组分配临时名，保留调用方给定的前缀。
void MonMap::init_with_addrs(const std::vector<entity_addrvec_t>& addrs,
                             bool for_mkfs,
                             std::string_view prefix)
{
  char id = 'a';
  // 每组输入消耗一个字母，即使后面因地址重复而跳过。
  for (auto& addr : addrs) {
    string name{prefix};
    name += id++;
    // 单端点可能缺少协议或端口，按建库标志决定如何展开。
    if (addr.v.size() == 1) {
      _add_ambiguous_addr(name, addr.front(), 0, 0, for_mkfs);
    } else {
      // they specified an addrvec, so let's assume they also specified
      // the addr *type* and *port*.  (we could possibly improve this?)
      // 多端点输入视为同一成员的完整地址组，不再逐个推断。
      add(name, addr, 0);
    }
  }
}

// 尝试将引导字符串整体解释为数字地址列表。
int MonMap::init_with_ips(const std::string& ips,
			  bool for_mkfs,
			  std::string_view prefix)
{
  vector<entity_addrvec_t> addrs;
  // 保留未指定的协议类型，待后续结合端口判定。
  if (!parse_ip_port_vec(
	ips.c_str(), addrs,
	entity_addr_t::TYPE_ANY)) {
    // 语法不符时返回参数错误，让调用方有机会再按主机名解析。
    return -EINVAL;
  }
  // 合法但为空的结果单独报告为未找到。
  if (addrs.empty())
    return -ENOENT;
  // 解析成功后才修改成员表，避免加入部分解析结果。
  init_with_addrs(addrs, for_mkfs, prefix);
  return 0;
}

// 将主机名解析成地址文本，再沿用地址组的建图规则。
int MonMap::init_with_hosts(const std::string& hostlist,
			    bool for_mkfs,
			    std::string_view prefix)
{
  // maybe they passed us a DNS-resolvable name
  // 解析器返回的临时字符串由本函数释放。
  char *hosts = resolve_addrs(hostlist.c_str());
  // 无法解析主机名时直接报告参数错误。
  if (!hosts)
    return -EINVAL;

  vector<entity_addrvec_t> addrs;
  // 将解析出的文本转换为独立地址组，仍允许协议未指定。
  bool success = parse_ip_port_vec(
    hosts, addrs,
    entity_addr_t::TYPE_ANY);
  // 无论二次解析成功与否，都已不再需要临时字符串。
  free(hosts);
  // 区分格式错误与解析成功但没有端点两种失败。
  if (!success)
    return -EINVAL;
  if (addrs.empty())
    return -ENOENT;
  // 将解析结果加入引导图，再按旧式地址规则统一编号。
  init_with_addrs(addrs, for_mkfs, prefix);
  calc_legacy_ranks();
  return 0;
}

// 以指定初始名单为准裁剪引导图，再为尚未发现的成员补位。
void MonMap::set_initial_members(CephContext *cct,
				 list<std::string>& initial_members,
				 string my_name,
				 const entity_addrvec_t& my_addrs,
				 set<entity_addrvec_t> *removed)
{
  // remove non-initial members
  unsigned i = 0;
  // 每轮按当前规模检查编号，因为删除会缩短向量。
  while (i < size()) {
    // 删除会使原槽位失效，先复制名字。
    string n = get_name(i);
    // 名单中已有的成员保留原地址，只有保留时才前进到下一项。
    if (std::find(initial_members.begin(), initial_members.end(), n)
	!= initial_members.end()) {
      lgeneric_dout(cct, 1) << " keeping " << n << " " << get_addrs(i) << dendl;
      i++;
      continue;
    }

    lgeneric_dout(cct, 1) << " removing " << get_name(i) << " " << get_addrs(i)
			  << dendl;
    // 调用方要求收集被删端点时，须在删除前复制整组地址。
    if (removed) {
      removed->insert(get_addrs(i));
    }
    // 删除后重新检查同一下标，避免跳过前移的成员。
    remove(n);
    ceph_assert(!contains(n));
  }

  // add missing initial members
  // 按初始名单逐个补齐缺项，重复名字不会再次添加。
  for (auto& p : initial_members) {
    if (!contains(p)) {
      // 缺失的是本机时可直接登记已知的本机地址组。
      if (p == my_name) {
	lgeneric_dout(cct, 1) << " adding self " << p << " " << my_addrs
			      << dendl;
	add(p, my_addrs);
      } else {
	// 远端尚无地址，先构造空白的旧协议 IPv4 端点。
	entity_addr_t a;
	a.set_type(entity_addr_t::TYPE_LEGACY);
	a.set_family(AF_INET);
	// 从一开始试探未占用的 nonce，使多个空白地址仍可区分。
	for (int n=1; ; n++) {
	  a.set_nonce(n);
	  // 找到不与任何现有端点相等的占位地址即可停止。
	  if (!contains(a))
	    break;
	}
	lgeneric_dout(cct, 1) << " adding " << p << " " << a << dendl;
	// 占位成员也进入主表，初始多数计算会包含它。
	add(p, entity_addrvec_t(a));
      }
      // 确认真实地址和占位地址两条路径都已登记成员。
      ceph_assert(contains(p));
    }
  }
  // 全部增删完成后按旧式地址顺序统一编号。
  calc_legacy_ranks();
}

// 从具名配置段补充引导成员，单个成员配置有误时继续扫描。
int MonMap::init_with_config_file(const ConfigProxy& conf,
                                  std::ostream& errout)
{
  std::vector<std::string> sections;
  // 先获得全部段名，枚举失败时无法确定候选名单。
  int ret = conf.get_all_sections(sections);
  if (ret) {
    errout << "Unable to find any monitors in the configuration "
         << "file, because there was an error listing the sections. error "
	 << ret << std::endl;
    // 保留原始错误信息，对调用方统一报告未找到。
    return -ENOENT;
  }
  std::vector<std::string> mon_names;
  // 只从带非空后缀的成员段提取短名，跳过通用配置段。
  for (const auto& section : sections) {
    if (section.substr(0, 4) == "mon." && section.size() > 4) {
      mon_names.push_back(section.substr(4));
    }
  }

  // Find an address for each monitor in the config file.
  // 为每个短名单独构造配置查找顺序，防止沿用上一成员的专属配置。
  for (const auto& mon_name : mon_names) {
    std::vector<std::string> sections;
    std::string m_name("mon");
    m_name += ".";
    m_name += mon_name;
    // 优先查专属段，再查 Monitor 公共段和全局段。
    sections.push_back(m_name);
    sections.push_back("mon");
    sections.push_back("global");
    std::string val;
    // 读取旧式单地址配置，取值失败只跳过当前成员。
    int res = conf.get_val_from_conf_file(sections, "mon addr", val, true);
    if (res) {
      errout << "failed to get an address for mon." << mon_name
             << ": error " << res << std::endl;
      continue;
    }
    // the 'mon addr' field is a legacy field, so assume anything
    // there on a weird port is a v1 address, and do not handle
    // addrvecs.
    entity_addr_t addr;
    // 未指定协议时默认按旧协议解析，格式错误则放弃该记录。
    if (!addr.parse(val, entity_addr_t::TYPE_LEGACY)) {
      errout << "unable to parse address for mon." << mon_name
             << ": addr='" << val << "'" << std::endl;
      continue;
    }
    // 未填写端口时沿用旧协议的标准端口。
    if (addr.get_port() == 0) {
      addr.set_port(CEPH_MON_PORT_LEGACY);
    }
    // 未配置优先级时保留零，显式值转换失败则跳过该成员。
    uint16_t priority = 0;
    if (!conf.get_val_from_conf_file(sections, "mon priority", val, false)) {
      try {
        priority = std::stoul(val);
      // 捕获无效数字或超出转换函数范围的异常。
      } catch (std::logic_error&) {
        errout << "unable to parse priority for mon." << mon_name
               << ": priority='" << val << "'" << std::endl;
        continue;
      }
    }
    // 选址权重也默认为零，只有读到配置值才尝试转换。
    uint16_t weight = 0;
    if (!conf.get_val_from_conf_file(sections, "mon weight", val, false)) {
      try {
        weight = std::stoul(val);
      // 权重解析异常时不把这条不完整的配置加入图中。
      } catch (std::logic_error&) {
        errout << "unable to parse weight for mon." << mon_name
               << ": weight='" << val << "'"
               << std::endl;
        continue;
      }
    }

    // make sure this mon isn't already in the map
    // 先清除占用该地址的成员，再检查目标名字是否另有记录。
    if (contains(addr))
      remove(get_name(addr));
    // 同名但地址不同也要移除，满足新增时名字唯一的约束。
    if (contains(mon_name))
      remove(mon_name);
    // 用解析出的优先级和权重登记端点，这里固定采用临时寻址方式。
    _add_ambiguous_addr(mon_name, addr, priority, weight, false);
  }
  // 扫描成功仍可能没有有效成员，由引导入口检查是否需要查询 DNS。
  return 0;
}

void MonMap::check_health(health_check_map_t *checks) const
{
  if (stretch_mode_enabled) {
    list<string> detail;
    for (auto& p : mon_info) {
      if (p.second.crush_loc.empty()) {
	ostringstream ss;
	ss << "mon " << p.first << " has no location set while in stretch mode";
	detail.push_back(ss.str());
      }
    }
    if (!detail.empty()) {
      ostringstream ss;
      ss << detail.size() << " monitor(s) have no location set while in stretch mode"
	 << "; this may cause issues with failover, OSD connections, netsplit handling, etc";
      auto& d = checks->add("MON_LOCATION_NOT_SET", HEALTH_WARN,
			    ss.str(), detail.size());
      d.detail.swap(detail);
    }
  }
}

// 两种引导实现都先区分建库与临时寻址，前者初始化新认证策略，后者以最大认证版本避免首次收图触发轮换。
// 显式覆盖地址优先于图文件，普通实现还会在文件之前检查上下文提供的地址组。
// 指定文件时直接返回读取结果，普通实现将解码异常转为参数错误，异步实现等待读取和解码结束。
// 未指定文件时才从配置取集群标识，依次尝试主机列表、具名配置段和 DNS 服务发现。
// 两条服务发现路径都按临时寻址方式展开端点，保留服务记录中的优先级与权重。
// 异步路径并行解析各目标，忽略 DNS 系统错误后仍检查成员数，空图使后续步骤抛出异常。
// 普通路径在服务查询失败或最终没有成员时返回未找到，常规发现成功后才读取默认选举策略。
// 常规发现完成后设置创建与修改时间并重排编号，提前返回的覆盖地址和文件路径跳过这一步。
#ifdef WITH_CRIMSON

seastar::future<> MonMap::read_monmap(const std::string& monmap)
{
  using namespace seastar;
  return open_file_dma(monmap, open_flags::ro).then([this] (file f) {
    return f.size().then([this, f = std::move(f)](size_t s) {
      return do_with(make_file_input_stream(f), [this, s](input_stream<char>& in) {
        return in.read_exactly(s).then([this](temporary_buffer<char> buf) {
          ceph::buffer::list bl;
          bl.push_back(ceph::buffer::ptr_node::create(
            ceph::buffer::create(std::move(buf))));
          decode(bl);
        });
      });
    });
  });
}

seastar::future<> MonMap::init_with_dns_srv(bool for_mkfs, const std::string& name)
{
  logger().debug("{}: for_mkfs={}, name={}", __func__, for_mkfs, name);
  string domain;
  string service = name;
  // check if domain is also provided and extract it from srv_name
  size_t idx = name.find("_");
  if (idx != name.npos) {
    domain = name.substr(idx + 1);
    service = name.substr(0, idx);
  }
  return seastar::net::dns::get_srv_records(
      seastar::net::dns_resolver::srv_proto::tcp,
      service, domain).then([this](seastar::net::dns_resolver::srv_records records) {
    return seastar::parallel_for_each(records, [this](auto record) {
      return seastar::net::dns::resolve_name(record.target).then(
          [record,this](seastar::net::inet_address a) {
	// the resolved address does not contain ceph specific info like nonce
	// nonce or msgr proto (legacy, msgr2), so set entity_addr_t manually
	entity_addr_t addr;
	addr.set_type(entity_addr_t::TYPE_ANY);
	addr.set_family(int(a.in_family()));
	addr.set_port(record.port);
	switch (a.in_family()) {
	case seastar::net::inet_address::family::INET:
	  addr.in4_addr().sin_addr = a;
	  break;
	case seastar::net::inet_address::family::INET6:
	  addr.in6_addr().sin6_addr = a;
	  break;
	}
        _add_ambiguous_addr(record.target,
                            addr,
                            record.priority,
                            record.weight,
                            false);
      }).handle_exception_type([t=record.target](const std::system_error& e) {
        logger().debug("{}: unable to resolve name for {}: {}",
                       "init_with_dns_srv", t, e);
      });
    });
  }).handle_exception_type([name](const std::system_error& e) {
    logger().debug("{}: unable to get monitor info from DNS SRV with {}: {}",
                 "init_with_dns_srv", name, e);
    // ignore DNS failures
    return seastar::make_ready_future<>();
  });
}

bool MonMap::maybe_init_with_mon_host(const std::string& mon_host,
                                      const bool for_mkfs)
{
  if (!mon_host.empty()) {
    if (auto ret = init_with_ips(mon_host, for_mkfs, "noname-"); ret == 0) {
      return true;
    }
    // TODO: resolve_addrs() is a blocking call
    if (auto ret = init_with_hosts(mon_host, for_mkfs, "noname-"); ret == 0) {
      return true;
    } else {
      throw std::runtime_error(cpp_strerror(ret));
    }
  }
  return false;
}

seastar::future<> MonMap::build_monmap(const crimson::common::ConfigProxy& conf,
				       bool for_mkfs)
{
  logger().debug("{}: for_mkfs={}", __func__, for_mkfs);
  // -m foo?
  if (maybe_init_with_mon_host(conf.get_val<std::string>("mon_host"), for_mkfs)) {
    return seastar::make_ready_future<>();
  }

  // What monitors are in the config file?
  ostringstream errout;
  if (auto ret = init_with_config_file(conf, errout); ret < 0) {
    throw std::runtime_error(errout.str());
  }
  if (size() > 0) {
    return seastar::make_ready_future<>();
  }
  // no info found from conf options lets try use DNS SRV records
  const string srv_name = conf.get_val<std::string>("mon_dns_srv_name");
  return init_with_dns_srv(for_mkfs, srv_name).then([this] {
    if (size() == 0) {
      throw std::runtime_error("no monitors specified to connect to.");
    }
  });
}

MonMap::MonMap()
  : auth_service_cipher(CEPH_CRYPTO_NONE)
  , auth_allowed_ciphers{CEPH_CRYPTO_NONE}
  , auth_preferred_cipher(CEPH_CRYPTO_NONE)
{
}

seastar::future<> MonMap::build_initial(const crimson::common::ConfigProxy& conf, bool for_mkfs)
{
  if (for_mkfs) {
    auth_epoch = 0;
    auth_service_cipher = CEPH_CRYPTO_AES256KRB5;
    auth_allowed_ciphers = {CEPH_CRYPTO_AES256KRB5};
    auth_preferred_cipher = CEPH_CRYPTO_AES256KRB5;
  } else {
    /* an invalid epoch so the real monmap doesn't trigger rotation */
    auth_epoch = std::numeric_limits<decltype(auth_epoch)>::max();
    /* wait for real monmap */
    auth_service_cipher = CEPH_CRYPTO_NONE;
    auth_allowed_ciphers = {CEPH_CRYPTO_NONE};
    auth_preferred_cipher = CEPH_CRYPTO_NONE;
  }

  // mon_host_override?
  if (maybe_init_with_mon_host(conf.get_val<std::string>("mon_host_override"),
                               for_mkfs)) {
    return seastar::make_ready_future<>();
  }

  // file?
  if (const auto monmap = conf.get_val<std::string>("monmap");
      !monmap.empty()) {
    return read_monmap(monmap);
  } else {
    // fsid from conf?
    if (const auto new_fsid = conf.get_val<uuid_d>("fsid");
        !new_fsid.is_zero()) {
      fsid = new_fsid;
    }
    return build_monmap(conf, for_mkfs).then([this] {
      created = ceph_clock_now();
      last_changed = created;
      calc_legacy_ranks();
    });
  }
}

#else  // WITH_CRIMSON

MonMap::MonMap()
  : auth_service_cipher(CEPH_CRYPTO_NONE)
  , auth_allowed_ciphers{CEPH_CRYPTO_NONE}
  , auth_preferred_cipher(CEPH_CRYPTO_NONE)
{
}

int MonMap::init_with_monmap(const std::string& monmap, std::ostream& errout)
{
  int r;
  try {
    r = read(monmap.c_str());
  } catch (ceph::buffer::error&) {
    r = -EINVAL;
  }
  if (r >= 0)
    return 0;
  errout << "unable to read/decode monmap from " << monmap
         << ": " << cpp_strerror(-r) << std::endl;
  return r;
}

int MonMap::init_with_dns_srv(CephContext* cct,
                              std::string srv_name,
			      bool for_mkfs,
                              std::ostream& errout)
{
  lgeneric_dout(cct, 1) << __func__ << " srv_name: " << srv_name << dendl;

  string domain;
  // check if domain is also provided and extract it from srv_name
  size_t idx = srv_name.find("_");
  if (idx != string::npos) {
    domain = srv_name.substr(idx + 1);
    srv_name = srv_name.substr(0, idx);
  }

  map<string, DNSResolver::Record> records;
  if (DNSResolver::get_instance()->resolve_srv_hosts(cct, srv_name,
        DNSResolver::SRV_Protocol::TCP, domain, &records) != 0) {

    errout << "unable to get monitor info from DNS SRV with service name: "
           << "ceph-mon" << std::endl;
    return -1;
  } else {
    for (auto& record : records) {
      record.second.addr.set_type(entity_addr_t::TYPE_ANY);
      _add_ambiguous_addr(record.first,
                          record.second.addr,
                          record.second.priority,
                          record.second.weight,
                          false);
    }
    return 0;
  }
}

int MonMap::build_initial(CephContext *cct, bool for_mkfs, ostream& errout)
{
  lgeneric_dout(cct, 1) << __func__ << " for_mkfs: " << for_mkfs << dendl;
  const auto& conf = cct->_conf;

  if (for_mkfs) {
    auth_epoch = 0;
    auth_service_cipher = CEPH_CRYPTO_AES256KRB5;
    auth_allowed_ciphers = {CEPH_CRYPTO_AES256KRB5};
    auth_preferred_cipher = CEPH_CRYPTO_AES256KRB5;
  } else {
    /* an invalid epoch so the real monmap doesn't trigger rotation */
    auth_epoch = std::numeric_limits<decltype(auth_epoch)>::max();
    /* wait for real monmap */
    auth_service_cipher = CEPH_CRYPTO_NONE;
    auth_allowed_ciphers = {CEPH_CRYPTO_NONE};
    auth_preferred_cipher = CEPH_CRYPTO_NONE;
  }

  // mon_host_override?
  auto mon_host_override = conf.get_val<std::string>("mon_host_override");
  if (!mon_host_override.empty()) {
    lgeneric_dout(cct, 1) << "Using mon_host_override " << mon_host_override << dendl;
    auto ret = init_with_ips(mon_host_override, for_mkfs, "noname-");
    if (ret == -EINVAL) {
      ret = init_with_hosts(mon_host_override, for_mkfs, "noname-");
    }
    if (ret < 0) {
      errout << "unable to parse addrs in '" << mon_host_override << "'"
	     << std::endl;
    }
    return ret;
  }

  // cct?
  auto addrs = cct->get_mon_addrs();
  if (addrs != nullptr && (addrs->size() > 0)) {
    init_with_addrs(*addrs, for_mkfs, "noname-");
    return 0;
  }

  // file?
  if (const auto monmap = conf.get_val<std::string>("monmap");
      !monmap.empty()) {
    return init_with_monmap(monmap, errout);
  }

  // fsid from conf?
  if (const auto new_fsid = conf.get_val<uuid_d>("fsid");
      !new_fsid.is_zero()) {
    fsid = new_fsid;
  }
  // -m foo?
  if (const auto mon_host = conf.get_val<std::string>("mon_host");
      !mon_host.empty()) {
    auto ret = init_with_ips(mon_host, for_mkfs, "noname-");
    if (ret == -EINVAL) {
      ret = init_with_hosts(mon_host, for_mkfs, "noname-");
    }
    if (ret < 0) {
      errout << "unable to parse addrs in '" << mon_host << "'"
	     << std::endl;
      return ret;
    }
  }
  if (size() == 0) {
    // What monitors are in the config file?
    if (auto ret = init_with_config_file(conf, errout); ret < 0) {
      return ret;
    }
  }
  if (size() == 0) {
    // no info found from conf options lets try use DNS SRV records
    string srv_name = conf.get_val<std::string>("mon_dns_srv_name");
    if (auto ret = init_with_dns_srv(cct, srv_name, for_mkfs, errout); ret < 0) {
      return -ENOENT;
    }
  }
  if (size() == 0) {
    errout << "no monitors specified to connect to." << std::endl;
    return -ENOENT;
  }
  strategy = static_cast<election_strategy>(conf.get_val<uint64_t>("mon_election_default_strategy"));
  created = ceph_clock_now();
  last_changed = created;
  calc_legacy_ranks();
  return 0;
}
#endif	// WITH_CRIMSON
