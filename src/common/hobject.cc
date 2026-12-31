// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "hobject.h"
#include "common/Formatter.h"

#include <charconv>
#include <fmt/compile.h>
#include <fmt/core.h>

using std::list;
using std::ostream;
using std::set;
using std::string;

using ceph::bufferlist;
using ceph::Formatter;

namespace {
// 将单个字段追加到已有键前缀，调用者负责在字段之间写分隔符。
void escape_special_chars(const string& in, string* out)
{
  // 逐字节处理名称，普通字节保持原顺序。
  for (auto c : in) {
    // 百分号本身写成 %p，避免与后续转义混淆。
    if (c == '%') {
      out->push_back('%');
      out->push_back('p');
    // 点写成 %e，字段内容中的点不能充当分隔符。
    } else if (c == '.') {
      out->push_back('%');
      out->push_back('e');
    // 下划线按此键格式写成 %u。
    } else if (c == '_') {
      out->push_back('%');
      out->push_back('u');
    } else {
      out->push_back(c);
    }
  }
}
}  // namespace

// 为快照映射构造与指定哈希低位匹配的全部文本前缀。
set<string> hobject_t::get_prefixes(
  uint32_t bits,
  uint32_t mask,
  int64_t pool)
{
  uint32_t len = bits;
  // 向上补到四位的整数倍，使每个前缀都能截在完整十六进制位上。
  while (len % 4 /* nibbles */) len++;

  set<uint32_t> from;
  // 不足三十二位时只保留掩码中参与匹配的低位。
  if (bits < 32)
    from.insert(mask & ~((uint32_t)(~0) << bits));
  // 全宽时直接保留原值，避免移位数等于字长。
  else if (bits == 32)
    from.insert(mask);
  else
    // 超过哈希宽度属于调用约束错误，直接终止。
    ceph_abort();


  set<uint32_t> to;
  // 每个未受约束的补齐位都要枚举零和一，最多补三位。
  for (uint32_t i = bits; i < len; ++i) {
    // 本轮从上一轮所有候选派生新组合。
    for (set<uint32_t>::iterator j = from.begin();
	 j != from.end();
	 ++j) {
      // 分别加入该位置一和保持为零的候选。
      to.insert(*j | (1U << i));
      to.insert(*j);
    }
    // 交换后新结果成为下一轮输入，清掉旧集合以免混入短前缀。
    to.swap(from);
    to.clear();
  }

  char buf[20];
  char *t = buf;
  // 将池号按无符号位模式写成固定十六位大写十六进制数。
  uint64_t poolid(pool);
  t += snprintf(t, sizeof(buf), "%.*llX", 16, (long long unsigned)poolid);
  *(t++) = '.';
  // 截取到点号为止，和完整对象键共用池前缀。
  string poolstr(buf, t - buf);
  set<string> ret;
  // 每个补齐后的低位组合产生一个可直接匹配的字符串。
  for (set<uint32_t>::iterator i = from.begin();
       i != from.end();
       ++i) {
    // 倒转十六进制位，把原哈希低位移到文本开头。
    uint32_t revhash(hobject_t::_reverse_nibbles(*i));
    snprintf(buf, sizeof(buf), "%.*X", (int)(sizeof(revhash))*2, revhash);
    // 只取已经确定的数位，零位匹配时仅保留池前缀。
    ret.insert(poolstr + string(buf, len/4));
  }
  return ret;
}

// 生成快照映射中两种索引键共用的点分文本，分片前缀由调用方另加。
string hobject_t::to_str() const
{
  uint64_t poolid(pool);
  // 与前缀枚举使用相同的十六进制位倒序，最大哨兵不能走此入口。
  uint32_t revhash(get_nibblewise_key_u32());

  string out;
  // 当前版本使用固定单词，不把保留快照号写成数字。
  if (snap == CEPH_NOSNAP) {
    out = fmt::format(FMT_COMPILE("{:016X}.{:08X}.head."), poolid, revhash);
  // 快照目录另用专门标记。
  } else if (snap == CEPH_SNAPDIR) {
    out = fmt::format(FMT_COMPILE("{:016X}.{:08X}.snapdir."), poolid, revhash);
  } else {
    // 普通快照号使用小写十六进制，池号和哈希仍固定宽度。
    out = fmt::format(
	FMT_COMPILE("{:016X}.{:08X}.{:x}."), poolid, revhash,
	(unsigned long long)snap);
  }

  // 先追加转义后的对象名，区分共享定位键的对象。
  escape_special_chars(oid.name, &out);
  out.push_back('.');
  // 写入实际保存的定位键，空键仍保留两侧分隔符。
  escape_special_chars(get_key(), &out);
  out.push_back('.');
  // 最后追加命名空间，防止不同空间的同名对象冲突。
  escape_special_chars(nspace, &out);

  return out;
}

// 快照映射值先编码此标识再写快照集合，归置组日志也按同一布局嵌入标识。
void hobject_t::encode(bufferlist& bl) const
{
  // 第四版记录以第三版为最低兼容版本。
  ENCODE_START(4, 3, bl);
  // 先写可能为空的定位键，再写实际对象名和快照号。
  encode(key, bl);
  encode(oid, bl);
  encode(snap, bl);
  // 保存原始哈希即可，接收端能重建两份排序键。
  encode(hash, bl);
  encode(max, bl);
  // 第四版在最大标志之后加入命名空间和池号。
  encode(nspace, bl);
  encode(pool, bl);
  // 结束记录前校验上界没有携带普通对象字段。
  ceph_assert(!max || (*this == hobject_t(hobject_t::get_max())));
  // 回填本段长度，让外层解码能定位下一字段。
  ENCODE_FINISH(bl);
}

// 按版本原地恢复标识，读入异常时不回滚已赋值字段。
void hobject_t::decode(bufferlist::const_iterator& bl)
{
  // 从第三版开始解释兼容版本和长度，更早的记录按旧布局读取。
  DECODE_START_LEGACY_COMPAT_LEN(4, 3, 3, bl);
  // 第一版起键字段排在对象名之前。
  if (struct_v >= 1)
    decode(key, bl);
  // 所有版本都包含对象名、快照号和原始哈希。
  decode(oid, bl);
  decode(snap, bl);
  decode(hash, bl);
  // 第二版起才有最大标志，旧版按普通对象处理。
  if (struct_v >= 2)
    decode(max, bl);
  else
    max = false;
  // 第四版之前没有这两个字段，此处分支外不会重写它们。
  if (struct_v >= 4) {
    decode(nspace, bl);
    decode(pool, bl);
    // for compat with hammer, which did not handle the transition
    // from pool -1 -> pool INT64_MIN for MIN properly.  this object
    // name looks a bit like a pgmeta object for the meta collection,
    // but those do not ever exist (and is_pgmeta() pool >= 0).
    // 只有负一池、零快照、零哈希、非上界且空名的旧记录才按下界修复。
    if (pool == -1 &&
	snap == 0 &&
	hash == 0 &&
	!max &&
	oid.name.empty()) {
      // 将旧下界迁移到当前保留池号，随后检查构造约束。
      pool = INT64_MIN;
      ceph_assert(is_min());
    }

    // for compatibility with some earlier verisons which might encoded
    // a non-canonical max object
    // 在这一版本分支内将历史上携带多余字段的最大值统一为规范表示。
    if (max) {
      *this = hobject_t::get_max();
    }
  }
  // 有长度头时核对记录末端并跳过剩余字节，快照映射随后从这里读取快照集合。
  DECODE_FINISH(bl);
  // 等兼容修复完成后，再以最终哈希刷新排序缓存。
  build_hash_cache();
}

void hobject_t::decode(json_spirit::Value& v)
{
  using namespace json_spirit;
  Object& o = v.get_obj();
  for (Object::size_type i=0; i<o.size(); i++) {
    Pair& p = o[i];
    if (p.name_ == "oid")
      oid.name = p.value_.get_str();
    else if (p.name_ == "key")
      key = p.value_.get_str();
    else if (p.name_ == "snapid")
      snap = p.value_.get_uint64();
    else if (p.name_ == "hash")
      hash = p.value_.get_int();
    else if (p.name_ == "max")
      max = p.value_.get_int();
    else if (p.name_ == "pool")
      pool = p.value_.get_int();
    else if (p.name_ == "namespace")
      nspace = p.value_.get_str();
  }
  build_hash_cache();
}

void hobject_t::dump(Formatter *f) const
{
  f->dump_string("oid", oid.name);
  f->dump_string("key", key);
  f->dump_int("snapid", snap);
  f->dump_int("hash", hash);
  f->dump_int("max", (int)max);
  f->dump_int("pool", pool);
  f->dump_string("namespace", nspace);
}

list<hobject_t> hobject_t::generate_test_instances()
{
  list<hobject_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().max = true;
  o.push_back(hobject_t(object_t("oname"), string(), 1, 234, -1, ""));
  o.push_back(hobject_t(object_t("oname2"), string("okey"), CEPH_NOSNAP,
	67, 0, "n1"));
  o.push_back(hobject_t(object_t("oname3"), string("oname3"),
	CEPH_SNAPDIR, 910, 1, "n2"));
  return o;
}

static void append_out_escaped(const string &in, string *out)
{
  for (auto c : in) {
    int i = (int)(unsigned char)(c);
    if (i <= 0x0f) {
      char buf[4] = {'%', '0'};
      std::to_chars(buf + 2, buf + 3, i, 16);
      out->append(buf);
    } else if (i < 32 || i >= 127 || i == '%' || i == ':' || i == '/') {
      char buf[4] = {'%'};
      std::to_chars(buf + 1, buf + 3, i, 16);
      out->append(buf);
    } else {
      out->push_back(c);
    }
  }
}

static const char *decode_out_escaped(const char *in, string *out)
{
  while (*in && *in != ':') {
    if (*in == '%') {
      ++in;
      char buf[3];
      buf[0] = *in;
      ++in;
      buf[1] = *in;
      buf[2] = 0;
      int v = strtol(buf, NULL, 16);
      out->push_back(v);
    } else {
      out->push_back(*in);
    }
    ++in;
  }
  return in;
}

ostream& operator<<(ostream& out, const hobject_t& o)
{
  if (o == hobject_t())
    return out << "MIN";
  if (o.is_max())
    return out << "MAX";
  out << o.pool << ':';
  out << std::hex;
  out.width(8);
  out.fill('0');
  out << o.get_bitwise_key_u32(); // << '~' << o.get_hash();
  out.width(0);
  out.fill(' ');
  out << std::dec;
  out << ':';
  string v;
  append_out_escaped(o.nspace, &v);
  v.push_back(':');
  append_out_escaped(o.get_key(), &v);
  v.push_back(':');
  append_out_escaped(o.oid.name, &v);
  out << v << ':' << o.snap;
  return out;
}

bool hobject_t::parse(const string &s)
{
  if (s == "MIN") {
    *this = hobject_t();
    return true;
  }
  if (s == "MAX") {
    *this = hobject_t::get_max();
    return true;
  }

  const char *start = s.c_str();
  long long po;
  unsigned h;
  int r = sscanf(start, "%lld:%x:", &po, &h);
  if (r != 2)
    return false;
  for (; *start && *start != ':'; ++start) ;
  for (++start; *start && isxdigit(*start); ++start) ;
  if (*start != ':')
    return false;

  string ns, k, name;
  const char *p = decode_out_escaped(start + 1, &ns);
  if (*p != ':')
    return false;
  p = decode_out_escaped(p + 1, &k);
  if (*p != ':')
    return false;
  p = decode_out_escaped(p + 1, &name);
  if (*p != ':')
    return false;
  start = p + 1;

  unsigned long long sn;
  if (strncmp(start, "head", 4) == 0) {
    sn = CEPH_NOSNAP;
    start += 4;
    if (*start != 0)
      return false;
  } else {
    r = sscanf(start, "%llx", &sn);
    if (r != 1)
      return false;
    for (++start; *start && isxdigit(*start); ++start) ;
    if (*start)
      return false;
  }

  max = false;
  pool = po;
  set_hash(_reverse_bits(h));
  nspace = ns;
  oid.name = name;
  set_key(k);
  snap = sn;
  return true;
}

// 与三路比较保持相同排序，首个有差异的字段决定返回符号。
int cmp(const hobject_t& l, const hobject_t& r)
{
  // 上界标志压过其余所有字段。
  if (l.max < r.max)
    return -1;
  if (l.max > r.max)
    return 1;
  // 普通对象先按有符号池号分组。
  if (l.pool < r.pool)
    return -1;
  if (l.pool > r.pool)
    return 1;
  // 池内按逐位反转值比较，使原哈希低位优先。
  if (l.get_bitwise_key() < r.get_bitwise_key())
    return -1;
  if (l.get_bitwise_key() > r.get_bitwise_key())
    return 1;
  // 相同哈希下先区分命名空间。
  if (l.nspace < r.nspace)
    return -1;
  if (l.nspace > r.nspace)
    return 1;
  // 都没有显式键时省去与对象名重复的一轮比较。
  if (!(l.get_key().empty() && r.get_key().empty())) {
    // 一方省略键时用其对象名参与有效键比较。
    if (l.get_effective_key() < r.get_effective_key()) {
      return -1;
    }
    if (l.get_effective_key() > r.get_effective_key()) {
      return 1;
    }
  }
  // 共享定位键的对象仍需按实际名称区分。
  if (l.oid < r.oid)
    return -1;
  if (l.oid > r.oid)
    return 1;
  // 同一对象最后按快照号排序，全部一致才返回零。
  if (l.snap < r.snap)
    return -1;
  if (l.snap > r.snap)
    return 1;
  return 0;
}



// This is compatible with decode for hobject_t prior to
// version 5.
// 分片标识沿用逻辑对象的字段前缀，整个记录只写一次版本头。
void ghobject_t::encode(bufferlist& bl) const
{
  // when changing this, remember to update encoded_size() too.
  // 第六版保留第三版兼容下限，扩展字段追加在公共前缀之后。
  ENCODE_START(6, 3, bl);
  // 按逻辑对象编码次序展开成员，避免插入内层版本头。
  encode(hobj.key, bl);
  encode(hobj.oid, bl);
  encode(hobj.snap, bl);
  encode(hobj.hash, bl);
  // 内层最大标志仍处于哈希和命名空间之间。
  encode(hobj.max, bl);
  encode(hobj.nspace, bl);
  encode(hobj.pool, bl);
  // 第五版扩展依次保存代号和分片。
  encode(generation, bl);
  encode(shard_id, bl);
  // 第六版单独保存外层上界，不能由内层标志推断。
  encode(max, bl);
  // 记录长度包含扩展，旧读取方可跳过不认识的尾部。
  ENCODE_FINISH(bl);
}

// 计算当前分片标识的编码字节数，不包括外层容器开销。
size_t ghobject_t::encoded_size() const
{
  // this is not in order of encoding or appearance, but rather
  // in order of known constants first, so it can be (mostly) computed
  // at compile time.
  //  - encoding header + 3 string lengths
  // 起始值包括长度、两个版本字节和三个字符串的长度前缀。
  size_t r = sizeof(ceph_le32) + 2 * sizeof(__u8) + 3 * sizeof(__u32);

  // hobj.snap
  // 固定部分依次计入快照号、哈希、内层标志和池号。
  r += sizeof(uint64_t);

  // hobj.hash
  r += sizeof(uint32_t);

  // hobj.max
  r += sizeof(bool);

  // hobj.pool
  r += sizeof(uint64_t);

  // hobj.generation
  // 扩展部分另计代号、单字节分片号和外层标志。
  r += sizeof(uint64_t);

  // hobj.shard_id
  r += sizeof(int8_t);

  // max
  r += sizeof(bool);

  // hobj.key
  // 三个字符串按实际内容字节数累加，不计结尾零。
  r += hobj.key.size();

  // hobj.oid
  r += hobj.oid.name.size();

  // hobj.nspace
  r += hobj.nspace.size();

  return r;
}

// 从同一记录中恢复公共字段及版本允许的分片扩展。
void ghobject_t::decode(bufferlist::const_iterator& bl)
{
  // 兼容第三版之前没有完整版本头的布局。
  DECODE_START_LEGACY_COMPAT_LEN(6, 3, 3, bl);
  // 第一版开始读取显式定位键，之后是各版共有的对象字段。
  if (struct_v >= 1)
    decode(hobj.key, bl);
  decode(hobj.oid, bl);
  decode(hobj.snap, bl);
  decode(hobj.hash, bl);
  // 缺少第二版内层标志时显式清零。
  if (struct_v >= 2)
    decode(hobj.max, bl);
  else
    hobj.max = false;
  // 第四版起才有命名空间和池号可供兼容修复。
  if (struct_v >= 4) {
    decode(hobj.nspace, bl);
    decode(hobj.pool, bl);
    // for compat with hammer, which did not handle the transition from
    // pool -1 -> pool INT64_MIN for MIN properly (see hobject_t::decode()).
    // 按逻辑标识的旧下界特征识别，不能把所有负一池对象都改写。
    if (hobj.pool == -1 &&
	hobj.snap == 0 &&
	hobj.hash == 0 &&
	!hobj.max &&
	hobj.oid.name.empty()) {
      // 修正池号后验证内层已满足最小值条件。
      hobj.pool = INT64_MIN;
      ceph_assert(hobj.is_min());
    }
  }
  // 第五版起从公共字段之后取出代号和分片。
  if (struct_v >= 5) {
    decode(generation, bl);
    decode(shard_id, bl);
  } else {
    // 旧记录显式恢复两个缺省值，避免复用对象时残留上次的分片。
    generation = ghobject_t::NO_GEN;
    shard_id = shard_id_t::NO_SHARD;
  }
  // 第六版起才单独记录外层最大值，旧版默认关闭。
  if (struct_v >= 6) {
    decode(max, bl);
  } else {
    max = false;
  }
  // 完成边界检查后再重建内层的两种排序缓存。
  DECODE_FINISH(bl);
  hobj.build_hash_cache();
}

void ghobject_t::decode(json_spirit::Value& v)
{
  hobj.decode(v);
  using namespace json_spirit;
  Object& o = v.get_obj();
  for (Object::size_type i=0; i<o.size(); i++) {
    Pair& p = o[i];
    if (p.name_ == "generation")
      generation = p.value_.get_uint64();
    else if (p.name_ == "shard_id")
      shard_id.id = p.value_.get_int();
    else if (p.name_ == "max")
      max = p.value_.get_int();
  }
}

void ghobject_t::dump(Formatter *f) const
{
  hobj.dump(f);
  if (generation != NO_GEN)
    f->dump_int("generation", generation);
  if (shard_id != shard_id_t::NO_SHARD)
    f->dump_int("shard_id", int(shard_id));
  f->dump_int("max", (int)max);
}

list<ghobject_t> ghobject_t::generate_test_instances()
{
  list<ghobject_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().hobj.max = true;
  o.push_back(ghobject_t(hobject_t(object_t("oname"), string(), 1, 234, -1, "")));

  o.push_back(ghobject_t(hobject_t(object_t("oname2"), string("okey"), CEPH_NOSNAP,
        67, 0, "n1"), 1, shard_id_t(0)));
  o.push_back(ghobject_t(hobject_t(object_t("oname2"), string("okey"), CEPH_NOSNAP,
        67, 0, "n1"), 1, shard_id_t(1)));
  o.push_back(ghobject_t(hobject_t(object_t("oname2"), string("okey"), CEPH_NOSNAP,
        67, 0, "n1"), 1, shard_id_t(2)));
  o.push_back(ghobject_t(hobject_t(object_t("oname3"), string("oname3"),
        CEPH_SNAPDIR, 910, 1, "n2"), 1, shard_id_t(0)));
  o.push_back(ghobject_t(hobject_t(object_t("oname3"), string("oname3"),
        CEPH_SNAPDIR, 910, 1, "n2"), 2, shard_id_t(0)));
  o.push_back(ghobject_t(hobject_t(object_t("oname3"), string("oname3"),
        CEPH_SNAPDIR, 910, 1, "n2"), 3, shard_id_t(0)));
  o.push_back(ghobject_t(hobject_t(object_t("oname3"), string("oname3"),
        CEPH_SNAPDIR, 910, 1, "n2"), 3, shard_id_t(1)));
  o.push_back(ghobject_t(hobject_t(object_t("oname3"), string("oname3"),
        CEPH_SNAPDIR, 910, 1, "n2"), 3, shard_id_t(2)));
  return o;
}

ostream& operator<<(ostream& out, const ghobject_t& o)
{
  if (o == ghobject_t())
    return out << "GHMIN";
  if (o.is_max())
    return out << "GHMAX";
  if (o.shard_id != shard_id_t::NO_SHARD)
    out << std::hex << o.shard_id << std::dec;
  out << '#' << o.hobj << '#';
  if (o.generation != ghobject_t::NO_GEN)
    out << std::hex << (unsigned long long)(o.generation) << std::dec;
  return out;
}

bool ghobject_t::parse(const string& s)
{
  if (s == "GHMIN") {
    *this = ghobject_t();
    return true;
  }
  if (s == "GHMAX") {
    *this = ghobject_t::get_max();
    return true;
  }

  // look for shard# prefix
  const char *start = s.c_str();
  const char *p;
  shard_id_t sh = shard_id_t::NO_SHARD;
  for (p = start; *p && isxdigit(*p); ++p) ;
  if (!*p && *p != '#')
    return false;
  if (p > start) {
    unsigned int sh_i;
    int r = sscanf(s.c_str(), "%x", &sh_i);
    if (r < 1)
      return false;
    sh = shard_id_t(sh_i);
    start = p + 1;
  } else {
    ++start;
  }

  // look for #generation suffix
  long long unsigned g = NO_GEN;
  const char *last = start + strlen(start) - 1;
  p = last;
  while (isxdigit(*p))
    p--;
  if (*p != '#')
    return false;
  if (p < last) {
    sscanf(p + 1, "%llx", &g);
  }

  string inner(start, p - start);
  hobject_t h;
  if (!h.parse(inner)) {
    return false;
  }

  shard_id = shard_id_t(sh);
  hobj = h;
  generation = g;
  max = false;
  return true;
}

// 按外层成员的声明顺序比较，保持与默认三路比较一致。
int cmp(const ghobject_t& l, const ghobject_t& r)
{
  // 外层最大标志先于分片参与排序。
  if (l.max < r.max)
    return -1;
  if (l.max > r.max)
    return 1;
  // 分片不同即可决定顺序，无需比较内层对象。
  if (l.shard_id < r.shard_id)
    return -1;
  if (l.shard_id > r.shard_id)
    return 1;
  // 同分片复用逻辑对象顺序，非零结果直接向上传递。
  int ret = cmp(l.hobj, r.hobj);
  if (ret != 0)
    return ret;
  // 只有内层标识完全相同时才按代号区分存储实例。
  if (l.generation < r.generation)
    return -1;
  if (l.generation > r.generation)
    return 1;
  return 0;
}
