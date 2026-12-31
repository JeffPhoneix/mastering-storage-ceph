// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <bit>
#include <iomanip>  // for std::fixed, std::setprecision
#include <random>
#include <utility>
#include <memory>
#include <unistd.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <algorithm>

#include <boost/container/flat_set.hpp>
#include <boost/algorithm/string.hpp>
#include <boost/endian/conversion.hpp>
#include <boost/random/mersenne_twister.hpp>
#include <boost/random/uniform_real.hpp>

#include "common/dout.h"
#include "include/ceph_assert.h"
#include "include/cpp-btree/btree_set.h"

#include "BlueStore.h"
#include "BlueStore_objects.h"
#include "BlueStore_inlines.h"
#include "BlueStore_components.h"
#include "bluestore_common.h"
#include "simple_bitmap.h"
#include "os/kv.h"
#include "include/compat.h"
#include "include/intarith.h"
#include "include/stringify.h"
#include "include/str_map.h"
#include "include/util.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/JSONFormatter.h"
#include "common/safe_io.h"
#include "common/PriorityCache.h"
#include "common/url_escape.h"
#include "Allocator.h"
#include "FreelistManager.h"
#include "BlueFS.h"
#include "BlueRocksEnv.h"
#include "auth/Crypto.h"
#include "common/EventTrace.h"
#include "perfglue/heap_profiler.h"
#include "common/blkdev.h"
#include "common/numa.h"
#include "common/pretty_binary.h"
#include "common/WorkQueue.h"
#include "kv/KeyValueHistogram.h"
#include "Writer.h"
#include "Compression.h"
#include "BlueAdmin.h"
#include "extblkdev/ExtBlkDevPlugin.h"

#ifdef WITH_CPUTRACE
#include "common/cputrace.h"
#endif

#if defined(WITH_LTTNG)
#define TRACEPOINT_DEFINE
#define TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#include "tracing/bluestore.h"
#undef TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#undef TRACEPOINT_DEFINE
#else
#define tracepoint(...)
#endif

#define dout_context cct
#define dout_subsys ceph_subsys_bluestore

// bluestore_cache_onode
MEMPOOL_DEFINE_OBJECT_FACTORY(BlueStore::Onode, bluestore_onode,
			      bluestore_cache_onode);

MEMPOOL_DEFINE_OBJECT_FACTORY(BlueStore::Buffer, bluestore_buffer,
			      bluestore_cache_buffer);
MEMPOOL_DEFINE_OBJECT_FACTORY(BlueStore::Extent, bluestore_extent,
			      bluestore_extent);
MEMPOOL_DEFINE_OBJECT_FACTORY(BlueStore::Blob, bluestore_blob,
			      bluestore_blob);
MEMPOOL_DEFINE_OBJECT_FACTORY(BlueStore::SharedBlob, bluestore_shared_blob,
			      bluestore_shared_blob);

// bluestore_txc
MEMPOOL_DEFINE_OBJECT_FACTORY(BlueStore::TransContext, bluestore_transcontext,
			      bluestore_txc);
using std::byte;
using std::deque;
using std::min;
using std::make_pair;
using std::numeric_limits;
using std::pair;
using std::less;
using std::list;
using std::make_unique;
using std::map;
using std::max;
using std::ostream;
using std::ostringstream;
using std::set;
using std::string;
using std::stringstream;
using std::unique_ptr;
using std::vector;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::coarse_mono_clock;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;
using ceph::JSONFormatter;
using ceph::make_timespan;
using ceph::mono_clock;
using ceph::mono_time;
using ceph::timespan_str;

using namespace std::literals;
using namespace bluestore;

// kv store prefixes
const std::string PREFIX_SUPER = "S";       // field -> value
const std::string PREFIX_STAT = "T";        // field -> value(int64 array)
const std::string PREFIX_COLL = "C";        // collection name -> cnode_t
const std::string PREFIX_OBJ = "O";         // object name -> onode_t
const std::string PREFIX_OMAP = "M";        // u64 + keyname -> value
const std::string PREFIX_PGMETA_OMAP = "P"; // u64 + keyname -> value(for meta coll)
const std::string PREFIX_PERPOOL_OMAP = "m"; // s64 + u64 + keyname -> value
const std::string PREFIX_PERPG_OMAP = "p";   // u64(pool) + u32(hash) + u64(id) + keyname -> value
const std::string PREFIX_DEFERRED = "L";    // id -> deferred_transaction_t
const std::string PREFIX_ALLOC = "B";       // u64 offset -> u64 length (freelist)
const std::string PREFIX_ALLOC_BITMAP = "b";// (see BitmapFreelistManager)
const std::string PREFIX_SHARED_BLOB = "X"; // u64 SB id -> shared_blob_t

const std::string BLUESTORE_GLOBAL_STATFS_KEY = "bluestore_statfs";

// Label offsets where they might be replicated. It is possible on previous versions where these offsets
// were already used so labels won't exist there.
static constexpr uint64_t _1G = uint64_t(1024)*1024*1024;
const vector<uint64_t> bdev_label_positions = {
  BDEV_FIRST_LABEL_POSITION,
  _1G,
  10*_1G,
  100*_1G,
  1000*_1G};

#ifdef BLUESTORE_COMMON_CPUTRACE
cpucounter_group BlueStore::cputrace_bluestore("bluestore");
#endif

/*
 * string encoding in the key
 *
 * The key string needs to lexicographically sort the same way that
 * ghobject_t does.  We do this by escaping anything <= to '#' with #
 * plus a 2 digit hex string, and anything >= '~' with ~ plus the two
 * hex digits.
 *
 * We use ! as a terminator for strings; this works because it is < #
 * and will get escaped if it is present in the string.
 *
 * NOTE: There is a bug in this implementation: due to implicit
 * character type conversion in comparison it may produce unexpected
 * ordering. Unfortunately fixing the bug would mean invalidating the
 * keys in existing deployments. Instead we do additional sorting
 * where it is needed.
 */
// 把一个变长字段追加到对象键，后续字段可从结束符之后继续解析。
template<typename S>
static void append_escaped(const string &in, S *out)
{
  // 最坏情况下每个输入字节占三个字符，末尾还要留一个分隔符。
  char hexbyte[in.length() * 3 + 1];
  // 用指针记录本字段已占用的编码长度，最后一次性追加到已有键。
  char* ptr = &hexbyte[0];
  // 按字符串长度遍历，嵌入的零字节也必须参与编码。
  for (string::const_iterator i = in.begin(); i != in.end(); ++i) {
    // 按 char 比较，若它有符号，最高位为一的字节也会走井号分支，影响旧键排序。
    if (*i <= '#') { // bug: unexpected result for *i > 0x7f
      *ptr++ = '#';
      // 先写高四位再写低四位，解码端固定读取两位。
      *ptr++ = "0123456789abcdef"[(*i >> 4) & 0x0f];
      *ptr++ = "0123456789abcdef"[*i & 0x0f];
    // 高端分支用另一种前缀，使编码串排在普通字符之后。
    } else if (*i >= '~') { // bug: unexpected result for *i > 0x7f
      *ptr++ = '~';
      *ptr++ = "0123456789abcdef"[(*i >> 4) & 0x0f];
      *ptr++ = "0123456789abcdef"[*i & 0x0f];
    } else {
      // 中间区间不含转义前缀和结束符，可以原样复制。
      *ptr++  = *i;
    }
  }
  // 空字段也写入结束符，避免与下一个字段合并。
  *ptr++ = '!';
  out->append(hexbyte, ptr - &hexbyte[0]);
}

// 将单个十六进制字符还原为数值，非法值要能穿过移位和按位或检查。
inline unsigned h2i(char c)
{
  if ((c >= '0') && (c <= '9')) {
    return c - 0x30;
  // 写端输出小写，读端同时接受大写。
  } else if ((c >= 'a') && (c <= 'f')) {
    return c - 'a' + 10;
  } else if ((c >= 'A') && (c <= 'F')) {
    return c - 'A' + 10;
  } else {
    // 第九位标记错误，避免把非法字符截成有效字节。
    return 256; // make it always larger than 255
  }
}

// 追加解码结果，成功返回消耗的编码字节数，分隔符留给调用方跳过。
static int decode_escaped(const char *p, string *out)
{
  char buff[256];
  char* ptr = &buff[0];
  char* max = &buff[252];
  // 保留输入起点，转义后输出长度不能用来推进键指针。
  const char *orig_p = p;
  // 遇到字符串末尾也会停下，返回非负值本身不能证明存在结束符。
  while (*p && *p != '!') {
    // 两种前缀只影响排序，后面的两位都还原成同一个字节。
    if (*p == '#' || *p == '~') {
      unsigned hex = 0;
      p++;
      hex = h2i(*p++) << 4;
      // 高位非法时立即退出，避免继续取下一字符。
      if (hex > 255) {
        return -EINVAL;
      }
      hex |= h2i(*p++);
      // 合并低位后仍用宽整数检查，验证通过才缩窄到一个字节。
      if (hex > 255) {
        return -EINVAL;
      }
      *ptr++ = hex;
    } else {
      *ptr++ = *p++;
    }
    // 长字段分批追加，后续出错不会撤回已写入的部分。
    if (ptr > max) {
       out->append(buff, ptr-buff);
       ptr = &buff[0];
    }
  }
  // 补上未达到分批阈值的尾段。
  if (ptr != buff) {
     out->append(buff, ptr-buff);
  }
  return p - orig_p;
}

// 将有符号分片号平移到单字节键空间，保留负值与普通分片的先后关系。
template<typename T>
static void _key_encode_shard(shard_id_t shard, T *key)
{
  key->push_back((char)((uint8_t)shard.id + (uint8_t)0x80));
}

// 撤销分片偏移并返回紧随其后的池编号位置。
static const char *_key_decode_shard(const char *key, shard_id_t *pshard)
{
  pshard->id = (uint8_t)*key - (uint8_t)0x80;
  return key + 1;
}

// 为集合枚举计算临时对象和普通对象各自的键范围。
static void get_coll_range(const coll_t& cid, int bits,
  ghobject_t *temp_start, ghobject_t *temp_end,
  ghobject_t *start, ghobject_t *end, bool legacy)
{
  spg_t pgid;
  constexpr uint32_t MAX_HASH = std::numeric_limits<uint32_t>::max();
  // use different nspaces due to we use different schemes when encoding
  // keys for listing objects
  // 旧版枚举沿用较小的命名空间上界，影响最大哈希处的截断位置。
  const std::string_view MAX_NSPACE = legacy ? "\x7f" : "\xff";
  if (cid.is_pg(&pgid)) {
    // 两段共用分片号，靠池编号区分临时对象和普通对象。
    start->shard_id = pgid.shard;
    *temp_start = *start;

    start->hobj.pool = pgid.pool();
    // 临时池从负二向下映射，避开元数据池的负一。
    temp_start->hobj.pool = -2ll - pgid.pool();

    *end = *start;
    *temp_end = *temp_start;

    // 把划分归置组的低位翻到高位，使同一前缀在键空间中连续。
    uint32_t reverse_hash = hobject_t::_reverse_bits(pgid.ps());
    start->hobj.set_bitwise_key_u32(reverse_hash);
    temp_start->hobj.set_bitwise_key_u32(reverse_hash);

    // 用六十四位计算下一前缀，零位前缀的跨度也能表示。
    uint64_t end_hash = reverse_hash  + (1ull << (32 - bits));
    // 最后一段不能把上界截断回零，改用最大哈希并单独设置普通段的命名空间。
    if (end_hash > MAX_HASH) {
      // make sure end hobj is even greater than the maximum possible hobj
      end->hobj.set_bitwise_key_u32(MAX_HASH);
      temp_end->hobj.set_bitwise_key_u32(MAX_HASH);
      end->hobj.nspace = MAX_NSPACE;
    } else {
      // 未溢出时两段都以相邻前缀作为边界。
      end->hobj.set_bitwise_key_u32(end_hash);
      temp_end->hobj.set_bitwise_key_u32(end_hash);
    }
  } else {
    // 元数据集合没有分片，覆盖负一号池的哈希空间。
    start->shard_id = shard_id_t::NO_SHARD;
    start->hobj.pool = -1ull;

    *end = *start;
    start->hobj.set_bitwise_key_u32(0);
    end->hobj.set_bitwise_key_u32(MAX_HASH);
    end->hobj.nspace = MAX_NSPACE;
    // no separate temp section
    // 令临时段首尾重合，枚举时无需扫描第二个池。
    *temp_start = *end;
    *temp_end = *end;
  }

  // 把四个边界的代次统一放到零，避免沿用传入对象的代次。
  start->generation = 0;
  end->generation = 0;
  temp_start->generation = 0;
  temp_end->generation = 0;
}

// 对象键先按分片、池和反转哈希排列，集合扫描可以共用这段前缀。
template<typename S>
static void _key_encode_prefix(const ghobject_t& oid, S *key)
{
  _key_encode_shard(oid.shard_id, key);
  // 池号加上符号位偏移，使负池号在无符号编码下仍排在普通池之前。
  _key_encode_u64(oid.hobj.pool + 0x8000000000000000ull, key);
  _key_encode_u32(oid.hobj.get_bitwise_key_u32(), key);
}

// 读完定长前缀后把指针交给命名空间解码器。
static const char *_key_decode_prefix(const char *p, ghobject_t *oid)
{
  p = _key_decode_shard(p, &oid->shard_id);

  uint64_t pool;
  p = _key_decode_u64(p, &pool);
  oid->hobj.pool = pool - 0x8000000000000000ull;

  unsigned hash;
  p = _key_decode_u32(p, &hash);

  // 盘上存放的是反转后的哈希，按位序键写回对象标识。
  oid->hobj.set_bitwise_key_u32(hash);

  return p;
}


#define ENCODED_KEY_PREFIX_LEN (1 + 8 + 4)

// 逐段还原对象标识，用不同负值指出失败的字段。
static int _get_key_object(const char *p, ghobject_t *oid)
{
  int r;

  p = _key_decode_prefix(p, oid);

  // 第一段变长字符串始终是命名空间。
  r = decode_escaped(p, &oid->hobj.nspace);
  if (r < 0)
    return -2;
  // 返回长度不含感叹号，额外跨过一个字节才到下一字段。
  p += r + 1;

  string k;
  // 先保留有效定位键，后面的比较符决定是否另有对象名。
  r = decode_escaped(p, &k);
  if (r < 0)
    return -3;
  p += r + 1;
  // 等号表示对象名与有效定位键相同，只存了一份字符串。
  if (*p == '=') {
    // no key
    ++p;
    oid->hobj.oid.name = k;
  } else if (*p == '<' || *p == '>') {
    // key + name
    ++p;
    // 定位键与名字不同时还要读出独立的对象名。
    r = decode_escaped(p, &oid->hobj.oid.name);
    if (r < 0)
      return -5;
    p += r + 1;
    oid->hobj.set_key(k);
  } else {
    // malformed
    // 未识别出比较符就无法确定快照字段的位置。
    return -6;
  }

  // 快照和代次使用固定宽度，区分同名对象的不同版本。
  p = _key_decode_u64(p, &oid->hobj.snap.val);
  p = _key_decode_u64(p, &oid->generation);

  // 校验对象主记录的类型标记。
  if (*p != ONODE_KEY_SUFFIX) {
    return -7;
  }
  p++;
  // 主记录之后仍有内容时拒绝把扩展键当成对象键。
  if (*p) {
    // if we get something other than a null terminator here,
    // something goes wrong.
    return -8;
  }

  return 0;
}

// 这里只排除短于定长前缀的键，后续解码仍依赖完整的变长字段和后缀。
template<typename S>
int get_key_object(const S& key, ghobject_t *oid)
{
  if (key.length() < ENCODED_KEY_PREFIX_LEN)
    return -1;
  if (key.length() == ENCODED_KEY_PREFIX_LEN)
    return -2;
  const char *p = key.c_str();
  return _get_key_object(p, oid);
}

template int get_key_object(const string& key, ghobject_t *oid);

// 按枚举依赖的顺序拼接对象主键，字符串按最坏转义长度预留空间。
template<typename S>
static void _get_object_key(const ghobject_t& oid, S *key)
{
  size_t max_len = ENCODED_KEY_PREFIX_LEN +
                  (oid.hobj.nspace.length() * 3 + 1) +
                  (oid.hobj.get_key().length() * 3 + 1) +
                   1 + // for '<', '=', or '>'
                  (oid.hobj.oid.name.length() * 3 + 1) +
                   8 + 8 + 1;
  key->reserve(max_len);

  _key_encode_prefix(oid, key);

  // 命名空间先于定位键参与同一哈希内的排序。
  append_escaped(oid.hobj.nspace, key);

  if (oid.hobj.get_key().length()) {
    // is a key... could be < = or >.
    append_escaped(oid.hobj.get_key(), key);
    // (ASCII chars < = and > sort in that order, yay)
    // 比较符记录定位键与对象名的相对顺序，相等时省去重复名字。
    int r = oid.hobj.get_key().compare(oid.hobj.oid.name);
    if (r) {
      key->append(r > 0 ? ">" : "<");
      append_escaped(oid.hobj.oid.name, key);
    } else {
      // same as no key
      key->append("=");
    }
  } else {
    // no key
    // 没有显式定位键时直接以对象名充当有效键。
    append_escaped(oid.hobj.oid.name, key);
    key->append("=");
  }

  _key_encode_u64(oid.hobj.snap, key);
  _key_encode_u64(oid.generation, key);

  // 主键后缀也会被保留在对应的映射分片键中。
  key->push_back(ONODE_KEY_SUFFIX);
}

// 清空可复用的输出串，再编码当前对象以免串入上一个键。
template<typename S>
void get_object_key(CephContext *cct, const ghobject_t& oid, S *key)
{
  key->clear();
  _get_object_key(oid, key);

  // sanity check
  if (true) {
    ghobject_t t;
    int r = get_key_object(*key, &t);
    if (r || t != oid) {
      derr << "  r " << r << dendl;
      derr << "key " << pretty_binary_string(*key) << dendl;
      derr << "oid " << oid << dendl;
      derr << "  t " << t << dendl;
      ceph_assert(r == 0 && t == oid);
    }
  }
}

// extent shard keys are the onode key, plus a u32, plus 'x'.  the trailing
// char lets us quickly test whether it is a shard key without decoding any
// of the prefix bytes.
// 在完整主键后追加分片的逻辑起始字节偏移和类型标记。
template<typename S>
static void get_extent_shard_key(const S& onode_key, uint32_t offset,
				 string *key)
{
  key->clear();
  key->reserve(onode_key.length() + 4 + 1);
  key->append(onode_key.c_str(), onode_key.size());
  _key_encode_u32(offset, key);
  key->push_back(EXTENT_SHARD_KEY_SUFFIX);
}

// 同一对象连续访问多个分片时只替换末尾标记前的四字节偏移。
static void rewrite_extent_shard_key(uint32_t offset, string *key)
{
  ceph_assert(key->size() > sizeof(uint32_t) + 1);
  ceph_assert(*key->rbegin() == EXTENT_SHARD_KEY_SUFFIX);
  _key_encode_u32(offset, key->size() - sizeof(uint32_t) - 1, key);
}

// 用调用方保存的键缓冲逐片执行操作，换对象前须清空缓冲。
template<typename S>
void generate_extent_shard_key_and_apply(
  const S& onode_key,
  uint32_t offset,
  string *key,
  std::function<void(const string& final_key)> apply)
{
  // 首片需要完整对象前缀，后续分片沿用已构造的前缀。
  if (key->empty()) { // make full key
    ceph_assert(!onode_key.empty());
    get_extent_shard_key(onode_key, offset, key);
  } else {
    rewrite_extent_shard_key(offset, key);
  }
  apply(*key);
}

// 用事务序号标识延迟写记录，提交和清理必须使用同一个键。
static void get_deferred_key(uint64_t seq, string *out)
{
  _key_encode_u64(seq, out);
}

// 把池编号编码成统计增量的合并键。
static void get_pool_stat_key(int64_t pool_id, string *key)
{
  key->clear();
  _key_encode_u64(pool_id, key);
}

// 读取统计键的池编号，长度不足时不能读取完整的八字节值。
static int get_key_pool_stat(const string& key, uint64_t* pool_id)
{
  const char *p = key.c_str();
  if (key.length() < sizeof(uint64_t))
    return -1;
  _key_decode_u64(p, pool_id);
  return 0;
}

template <int LogLevelV>
void _dump_transaction(CephContext *cct, ObjectStore::Transaction *t)
{
  dout(LogLevelV) << __func__ << " transaction dump:\n";
  JSONFormatter f(true);
  f.open_object_section("transaction");
  t->dump(&f);
  f.close_section();
  f.flush(*_dout);
  *_dout << dendl;
}

// Buffer

ostream& operator<<(ostream& out, const BlueStore::Buffer& b)
{
  out << "buffer(" << &b << " space " << b.space << " 0x" << std::hex
      << b.offset << "~" << b.length << std::dec
      << " " << BlueStore::Buffer::get_state_name(b.state);
  if (b.flags)
    out << " " << BlueStore::Buffer::get_flag_name(b.flags);
  return out << ")";
}

//pool_fsck_stats_t

std::ostream& operator<<(std::ostream& out, const BlueStore::pool_fsck_stats_t& s)
{
  out << "(" << s.num_objects << " objects, "
      << s.shared_blobs << " shared blobs, "
      << s.omaps << " omaps, "
      << s.omap_key_size << " bytes in omap keys, "
      << s.omap_val_size << " bytes in omap vals, "
      << s.stored << " bytes stored, "
      << s.allocated << " bytes allocated"
      << ")";
  return out;
}

namespace {

/*
 * Due to a bug in key string encoding (see a comment for append_escaped)
 * the KeyValueDB iterator does not lexicographically sort the same
 * way that ghobject_t does: objects with the same hash may have wrong order.
 *
 * This is the iterator wrapper that fixes the keys order.
 */

// 为集合枚举提供对象级游标，隐藏同一对象附带的映射分片记录。
class CollectionListIterator {
public:
  CollectionListIterator(const KeyValueDB::Iterator &it)
    : m_it(it) {
  }
  virtual ~CollectionListIterator() {
  }

  // 只有当前游标指向有效对象时才允许取标识或继续前进。
  virtual bool valid() const = 0;
  virtual const ghobject_t &oid() const = 0;
  // 两种定位分别保留或跳过恰好相等的对象。
  virtual void lower_bound(const ghobject_t &oid) = 0;
  virtual void upper_bound(const ghobject_t &oid) = 0;
  virtual void next() = 0;

  // 比较规则由实现决定，兼容路径按原始键比较。
  virtual int cmp(const ghobject_t &oid) const = 0;

  bool is_ge(const ghobject_t &oid) const {
    return cmp(oid) >= 0;
  }

  bool is_lt(const ghobject_t &oid) const {
    return cmp(oid) < 0;
  }

protected:
  // 底层游标按数据库字节序前进，可能领先于当前输出对象。
  KeyValueDB::Iterator m_it;
};

// 旧版枚举直接沿编码键前进，保留历史字节排序行为。
class SimpleCollectionListIterator : public CollectionListIterator {
public:
  SimpleCollectionListIterator(CephContext *cct, const KeyValueDB::Iterator &it)
    : CollectionListIterator(it), m_cct(cct) {
  }

  bool valid() const override {
    return m_it->valid();
  }

  const ghobject_t &oid() const override {
    ceph_assert(valid());

    return m_oid;
  }

  // 以完整对象键定位首个不小于目标的记录，再跳过分片键。
  void lower_bound(const ghobject_t &oid) override {
    string key;
    get_object_key(m_cct, oid, &key);

    m_it->lower_bound(key);
    get_oid();
  }

  // 从严格大于目标键的位置继续，避免重复返回边界对象。
  void upper_bound(const ghobject_t &oid) override {
    string key;
    get_object_key(m_cct, oid, &key);

    m_it->upper_bound(key);
    get_oid();
  }

  // 底层移动一次后还需跳过该对象后面的映射分片。
  void next() override {
    ceph_assert(valid());

    m_it->next();
    get_oid();
  }

  // 把比较目标编码成同样的磁盘格式，避免混用两套顺序。
  int cmp(const ghobject_t &oid) const override {
    ceph_assert(valid());

    string key;
    get_object_key(m_cct, oid, &key);

    return m_it->key().compare(key);
  }

private:
  CephContext *m_cct;
  // 保存当前位置解码出的对象标识，底层移动后重新填充。
  ghobject_t m_oid;

  // 重置已有标识再解码，防止变长字段追加到上一个对象。
  void get_oid() {
    m_oid = ghobject_t();
    // 分片键与主键共用前缀，不能单独作为对象返回。
    while (m_it->valid() && is_extent_shard_key(m_it->key())) {
      m_it->next();
    }
    if (!valid()) {
      return;
    }

    int r = get_key_object(m_it->key(), &m_oid);
    ceph_assert(r == 0);
  }
};

// 对同一分片、池和哈希的主记录按对象比较规则重新排序。
class SortedCollectionListIterator : public CollectionListIterator {
public:
  SortedCollectionListIterator(const KeyValueDB::Iterator &it)
    : CollectionListIterator(it), m_chunk_iter(m_chunk.end()) {
  }

  // 当前组仍有对象时，即使底层已读到末尾也可继续返回。
  bool valid() const override {
    return m_chunk_iter != m_chunk.end();
  }

  const ghobject_t &oid() const override {
    ceph_assert(valid());

    return m_chunk_iter->first;
  }

  // 从定长前缀开始加载整组，避免按变长键定位时漏掉排序靠后的对象。
  void lower_bound(const ghobject_t &oid) override {
    std::string key;
    _key_encode_prefix(oid, &key);

    m_it->lower_bound(key);
    m_chunk_iter = m_chunk.end();
    if (!get_next_chunk()) {
      return;
    }

    // 首组前缀已不同说明目标组不存在，直接保留下一组首项。
    if (this->oid().shard_id != oid.shard_id ||
        this->oid().hobj.pool != oid.hobj.pool ||
        this->oid().hobj.get_bitwise_key_u32() != oid.hobj.get_bitwise_key_u32()) {
      return;
    }

    // 前缀相同才在组内按完整对象标识定位，组内耗尽再换组。
    m_chunk_iter = m_chunk.lower_bound(oid);
    if (m_chunk_iter == m_chunk.end()) {
      get_next_chunk();
    }
  }

  // 在包含边界的定位结果上跳过相等项，得到严格上界。
  void upper_bound(const ghobject_t &oid) override {
    lower_bound(oid);

    if (valid() && this->oid() == oid) {
      next();
    }
  }

  // 先消费有序组，只有当前组结束后才继续扫描数据库。
  void next() override {
    ceph_assert(valid());

    m_chunk_iter++;
    if (m_chunk_iter == m_chunk.end()) {
      get_next_chunk();
    }
  }

  // 比较解码后的对象标识，消除转义字节对同哈希排序的影响。
  int cmp(const ghobject_t &oid) const override {
    ceph_assert(valid());

    if (this->oid() < oid) {
      return -1;
    }
    if (this->oid() > oid) {
      return 1;
    }
    return 0;
  }

private:
  // 组内以对象标识为排序键，保留对应的原始数据库键。
  std::map<ghobject_t, std::string> m_chunk;
  // 当前输出位置与已经预读到下一组的数据库游标分开维护。
  std::map<ghobject_t, std::string>::iterator m_chunk_iter;

  // 收集一个定长前缀下的全部主记录，停在下一组的第一条记录上。
  bool get_next_chunk() {
    // 跳过不代表独立对象的映射分片，耗尽时不再创建新组。
    while (m_it->valid() && is_extent_shard_key(m_it->key())) {
      m_it->next();
    }

    if (!m_it->valid()) {
      return false;
    }

    ghobject_t oid;
    int r = get_key_object(m_it->key(), &oid);
    ceph_assert(r == 0);

    m_chunk.clear();
    while (true) {
      // 插入有序容器，由对象比较规则决定本组输出顺序。
      m_chunk.insert({oid, m_it->key()});

      do {
        m_it->next();
      } while (m_it->valid() && is_extent_shard_key(m_it->key()));

      if (!m_it->valid()) {
        break;
      }

      ghobject_t next;
      r = get_key_object(m_it->key(), &next);
      ceph_assert(r == 0);
      // 任一前缀字段变化就停止预读，当前底层记录留给下一组。
      if (next.shard_id != oid.shard_id ||
          next.hobj.pool != oid.hobj.pool ||
          next.hobj.get_bitwise_key_u32() != oid.hobj.get_bitwise_key_u32()) {
        break;
      }
      oid = next;
    }

    m_chunk_iter = m_chunk.begin();
    return true;
  }
};

} // anonymous namespace

// LruBufferCacheShard
// 单队列缓存按最近访问顺序保留干净数据。
struct LruBufferCacheShard : public BlueStore::BufferCacheShard {
  typedef boost::intrusive::list<
    BlueStore::Buffer,
    boost::intrusive::member_hook<
      BlueStore::Buffer,
      boost::intrusive::list_member_hook<>,
      &BlueStore::Buffer::lru_item> > list_t;
  // 链首较新，容量不足时优先淘汰链尾。
  list_t lru;

  explicit LruBufferCacheShard(BlueStore* store) : BlueStore::BufferCacheShard(store) {}

  // 拆分缓冲沿用相邻位置，普通插入按优先级选择首尾。
  void _add(BlueStore::Buffer *b, int level, BlueStore::Buffer *near) override {
    if (near && !near->is_writing()) {
      auto q = lru.iterator_to(*near);
      lru.insert(q, *b);
    } else if (level > 0) {
      lru.push_front(*b);
    } else {
      lru.push_back(*b);
    }
    // 同时更新分片总字节数和当前年龄桶的用量。
    buffer_bytes += b->length;
    b->cache_age_bin = age_bins.front();
    *(b->cache_age_bin) += b->length;
    num = lru.size();
  }
  // 解除链表关联前先从分片和原年龄桶扣除整段字节数。
  void _rm(BlueStore::Buffer *b) override {
    ceph_assert(buffer_bytes >= b->length);
    buffer_bytes -= b->length;
    ceph_assert(*(b->cache_age_bin) >= b->length);
    *(b->cache_age_bin) -= b->length;
    auto q = lru.iterator_to(*b);
    lru.erase(q);
    num = lru.size();
  }
  // 跨分片迁移时先撤销源记账，再按低优先级加入目标。
  void _move(BlueStore::BufferCacheShard *src, BlueStore::Buffer *b) override {
    src->_rm(b);
    _add(b, 0, nullptr);
  }
  // 缓冲原地缩短时按有符号字节差修正用量，无需移动链表节点。
  void _adjust_size(BlueStore::Buffer *b, int64_t delta) override {
    ceph_assert((int64_t)buffer_bytes + delta >= 0);
    buffer_bytes += delta;
    ceph_assert(*(b->cache_age_bin) + delta >= 0);
    *(b->cache_age_bin) += delta;
  }
  // 命中后移到链首，并把数据从原年龄桶转入最新桶。
  void _touch(BlueStore::Buffer *b) override {
    auto p = lru.iterator_to(*b);
    lru.erase(p);
    lru.push_front(*b);
    *(b->cache_age_bin) -= b->length;
    b->cache_age_bin = age_bins.front();
    *(b->cache_age_bin) += b->length;
    num = lru.size();
    _audit("_touch_buffer end");
  }

  // 从最久未访问的一端释放干净缓冲，直到满足字节预算或队列耗尽。
  void _trim_to(uint64_t max) override
  {
    while (buffer_bytes > max) {
      auto i = lru.rbegin();
      if (i == lru.rend()) {
        // stop if lru is now empty
        break;
      }

      BlueStore::Buffer *b = &*i;
      ceph_assert(b->is_clean());
      dout(20) << __func__ << " rm " << *b << dendl;
      // 通过所属对象移除节点，同时清除对象偏移索引。
      b->space->_rm_buffer(this, b);
    }
    num = lru.size();
  }

  void add_stats(uint64_t *extents,
                 uint64_t *blobs,
                 uint64_t *buffers,
                 uint64_t *bytes) override {
    std::lock_guard l(lock);
    *extents += num_extents;
    *blobs += num_blobs;
    *buffers += num;
    *bytes += buffer_bytes;
  }
#ifdef DEBUG_CACHE
  void _audit(const char *when) override
  {
    dout(10) << __func__ << " " << when << " start" << dendl;
    uint64_t s = 0;
    for (auto i = lru.begin(); i != lru.end(); ++i) {
      s += i->length;
    }
    if (s != buffer_bytes) {
      derr << __func__ << " buffer_size " << buffer_bytes << " actual " << s
           << dendl;
      for (auto i = lru.begin(); i != lru.end(); ++i) {
        derr << __func__ << " " << *i << dendl;
      }
      ceph_assert(s == buffer_bytes);
    }
    dout(20) << __func__ << " " << when << " buffer_bytes " << buffer_bytes
             << " ok" << dendl;
  }
#endif
};

// TwoQBufferCacheShard

// 双队列策略将首次访问和重复访问分开，用空条目保留近期淘汰历史。
struct TwoQBufferCacheShard : public BlueStore::BufferCacheShard {
  typedef boost::intrusive::list<
    BlueStore::Buffer,
    boost::intrusive::member_hook<
      BlueStore::Buffer,
      boost::intrusive::list_member_hook<>,
      &BlueStore::Buffer::lru_item> > list_t;
  // 热队列保留再次命中的数据，按最近访问顺序淘汰。
  list_t hot;      ///< "Am" hot buffers
  // 新进入缓存的数据先在此等待复用。
  list_t warm_in;  ///< "A1in" newly warm buffers
  // 只记录被淘汰的区间，不再持有对应的数据字节。
  list_t warm_out; ///< "A1out" empty buffers we've evicted

  // 缓冲携带队列类别，拆分和重新插入时据此恢复访问历史。
  enum {
    BUFFER_NEW = 0,
    BUFFER_WARM_IN,   ///< in warm_in
    BUFFER_WARM_OUT,  ///< in warm_out
    BUFFER_HOT,       ///< in hot
    BUFFER_TYPE_MAX
  };

  // 按类别累计驻留字节，空历史条目另按个数控制。
  uint64_t list_bytes[BUFFER_TYPE_MAX] = {0}; ///< bytes per type

public:
  explicit TwoQBufferCacheShard(BlueStore* store) : BufferCacheShard(store) {}

  // 按相邻节点或上次淘汰留下的类别决定缓冲入队位置。
  void _add(BlueStore::Buffer *b, int level, BlueStore::Buffer *near) override
  {
    dout(20) << __func__ << " level " << level << " near " << near
             << " on " << *b
             << " which has cache_private " << b->cache_private << dendl;
    ceph_assert(b->is_clean() || b->is_empty());
    // 拆分出的片段继承原缓冲类别，避免凭空提高访问热度。
    if (near) {
      b->cache_private = near->cache_private;
    }
    // 只有不在写入的邻居才拥有可用于插入的队列位置。
    if (near && !near->is_writing()) {
      switch (b->cache_private) {
      case BUFFER_WARM_IN:
        warm_in.insert(warm_in.iterator_to(*near), *b);
        break;
      case BUFFER_WARM_OUT:
        ceph_assert(b->is_empty());
        warm_out.insert(warm_out.iterator_to(*near), *b);
        break;
      case BUFFER_HOT:
        hot.insert(hot.iterator_to(*near), *b);
        break;
      default:
        ceph_abort_msg("bad cache_private");
      }
    } else {
      // we got a hint from discard
      switch (b->cache_private) {
      // 首次出现的区间进入新数据队列，优先级决定放在首端还是尾端。
      case BUFFER_NEW:
        b->cache_private = BUFFER_WARM_IN;
        if (level > 0) {
          warm_in.push_front(*b);
        } else {
          // take caller hint to start at the back of the warm queue
          warm_in.push_back(*b);
        }
        break;
      case BUFFER_WARM_IN:
        // stay in warm_in.  move to front, even though 2Q doesn't actually
        // do this.
        dout(20) << __func__ << " move to front of warm " << *b << dendl;
        warm_in.push_front(*b);
        break;
      // 被淘汰的区间重新获得数据时晋升热队列。
      case BUFFER_WARM_OUT:
        b->cache_private = BUFFER_HOT;
        // move to hot.  fall-thru
      case BUFFER_HOT:
        dout(20) << __func__ << " move to front of hot " << *b << dendl;
        hot.push_front(*b);
        break;
      default:
        ceph_abort_msg("bad cache_private");
      }
    }
    b->cache_age_bin = age_bins.front();
    // 仅有实际数据的条目占用字节预算，历史占位不计入驻留数。
    if (!b->is_empty()) {
      buffer_bytes += b->length;
      list_bytes[b->cache_private] += b->length;
      *(b->cache_age_bin) += b->length;
    }
    num = hot.size() + warm_in.size();
  }

  // 根据缓冲记录的类别从对应队列摘除并撤销驻留记账。
  void _rm(BlueStore::Buffer *b) override
  {
    dout(20) << __func__ << " " << *b << dendl;
    if (!b->is_empty()) {
      ceph_assert(buffer_bytes >= b->length);
      buffer_bytes -= b->length;
      ceph_assert(list_bytes[b->cache_private] >= b->length);
      list_bytes[b->cache_private] -= b->length;
      ceph_assert(*(b->cache_age_bin) >= b->length);
      *(b->cache_age_bin) -= b->length;
    }
    // 空历史条目虽然不占数据预算，仍需解除链表关联。
    switch (b->cache_private) {
    case BUFFER_WARM_IN:
      warm_in.erase(warm_in.iterator_to(*b));
      break;
    case BUFFER_WARM_OUT:
      warm_out.erase(warm_out.iterator_to(*b));
      break;
    case BUFFER_HOT:
      hot.erase(hot.iterator_to(*b));
      break;
    default:
      ceph_abort_msg("bad cache_private");
    }
    num = hot.size() + warm_in.size();
  }

  // 跨缓存分片移动时保留队列类别，避免把迁移当成新访问。
  void _move(BlueStore::BufferCacheShard *srcc, BlueStore::Buffer *b) override
  {
    TwoQBufferCacheShard *src = static_cast<TwoQBufferCacheShard*>(srcc);
    // 先撤销源队列和年龄桶记账，再按原类别挂到目标队尾。
    src->_rm(b);

    // preserve which list we're on (even if we can't preserve the order!)
    switch (b->cache_private) {
    case BUFFER_WARM_IN:
      ceph_assert(!b->is_empty());
      warm_in.push_back(*b);
      break;
    case BUFFER_WARM_OUT:
      ceph_assert(b->is_empty());
      warm_out.push_back(*b);
      break;
    case BUFFER_HOT:
      ceph_assert(!b->is_empty());
      hot.push_back(*b);
      break;
    default:
      ceph_abort_msg("bad cache_private");
    }
    // It is technically possible to preserve original depth of age bin, but
    // it is not worth it. This puts the buffer in our newest age bin.
    // 新分片使用自己的年龄桶，历史占位仍不计入字节数。
    b->cache_age_bin = age_bins.front();
    if (!b->is_empty()) {
      buffer_bytes += b->length;
      list_bytes[b->cache_private] += b->length;
      *(b->cache_age_bin) += b->length;
    }
    num = hot.size() + warm_in.size();
  }

  // 缩短驻留缓冲时同步修正总量、所属队列和年龄桶。
  void _adjust_size(BlueStore::Buffer *b, int64_t delta) override
  {
    dout(20) << __func__ << " delta " << delta << " on " << *b << dendl;
    if (!b->is_empty()) {
      ceph_assert((int64_t)buffer_bytes + delta >= 0);
      buffer_bytes += delta;
      ceph_assert((int64_t)list_bytes[b->cache_private] + delta >= 0);
      list_bytes[b->cache_private] += delta;
      ceph_assert(*(b->cache_age_bin) + delta >= 0);
      *(b->cache_age_bin) += delta;
    }
  }

  // 热数据命中后移到队首，新数据命中只更新年龄记账。
  void _touch(BlueStore::Buffer *b) override {
    switch (b->cache_private) {
    case BUFFER_WARM_IN:
      // do nothing (somewhat counter-intuitively!)
      break;
    // 空历史条目没有可读内容，重新装入时通过插入路径晋升。
    case BUFFER_WARM_OUT:
      // move from warm_out to hot LRU
      ceph_abort_msg("this happens via discard hint");
      break;
    case BUFFER_HOT:
      // move to front of hot LRU
      hot.erase(hot.iterator_to(*b));
      hot.push_front(*b);
      break;
    }
    *(b->cache_age_bin) -= b->length;
    b->cache_age_bin = age_bins.front();
    *(b->cache_age_bin) += b->length;
    num = hot.size() + warm_in.size();
    _audit("_touch_buffer end");
  }

  // 按字节预算裁剪驻留数据，再按条目数限制淘汰历史。
  void _trim_to(uint64_t max) override
  {
    if (buffer_bytes > max) {
      // 先按配置比例划分新数据和热数据的字节额度。
      uint64_t kin = max * cct->_conf->bluestore_2q_cache_kin_ratio;
      uint64_t khot = max - kin;

      // pre-calculate kout based on average buffer size too,
      // which is typical(the warm_in and hot lists may change later)
      uint64_t kout = 0;
      uint64_t buffer_num = hot.size() + warm_in.size();
      // 用平均缓冲大小把字节上限折算成历史条目数量。
      if (buffer_num) {
        uint64_t avg_size = buffer_bytes / buffer_num;
        ceph_assert(avg_size);
        uint64_t calculated_num = max / avg_size;
        kout = calculated_num * cct->_conf->bluestore_2q_cache_kout_ratio;
      }

      // 一侧未用完的额度可让给另一侧，避免提前淘汰仍有空间的数据。
      if (list_bytes[BUFFER_HOT] < khot) {
        // hot is small, give slack to warm_in
        kin += khot - list_bytes[BUFFER_HOT];
      } else if (list_bytes[BUFFER_WARM_IN] < kin) {
        // warm_in is small, give slack to hot
        khot += kin - list_bytes[BUFFER_WARM_IN];
      }

      // adjust warm_in list
      int64_t to_evict_bytes = list_bytes[BUFFER_WARM_IN] - kin;
      uint64_t evicted = 0;

      // 从新数据队尾开始扣减超出预算的字节。
      while (to_evict_bytes > 0) {
        auto p = warm_in.rbegin();
        if (p == warm_in.rend()) {
          // stop if warm_in list is now empty
          break;
        }

        BlueStore::Buffer *b = &*p;
        ceph_assert(b->is_clean());
        dout(20) << __func__ << " buffer_warm_in -> out " << *b << dendl;
        ceph_assert(buffer_bytes >= b->length);
        buffer_bytes -= b->length;
        ceph_assert(list_bytes[BUFFER_WARM_IN] >= b->length);
        list_bytes[BUFFER_WARM_IN] -= b->length;
        ceph_assert(*(b->cache_age_bin) >= b->length);
        *(b->cache_age_bin) -= b->length;
	to_evict_bytes -= b->length;
        evicted += b->length;
        // 清空负载但保留偏移索引，将历史条目放到最近淘汰的一端。
        b->state = BlueStore::Buffer::STATE_EMPTY;
        b->data.clear();
        warm_in.erase(warm_in.iterator_to(*b));
        warm_out.push_front(*b);
        b->cache_private = BUFFER_WARM_OUT;
      }

      if (evicted > 0) {
        dout(20) << __func__ << " evicted " << byte_u_t(evicted)
                 << " from warm_in list, done evicting warm_in buffers"
                 << dendl;
      }

      // adjust hot list
      to_evict_bytes = list_bytes[BUFFER_HOT] - khot;
      evicted = 0;

      // 热队列超限时从尾部直接删除，避免再次生成历史条目。
      while (to_evict_bytes > 0) {
        auto p = hot.rbegin();
        if (p == hot.rend()) {
          // stop if hot list is now empty
          break;
        }

        BlueStore::Buffer *b = &*p;
        dout(20) << __func__ << " buffer_hot rm " << *b << dendl;
        ceph_assert(b->is_clean());
        // adjust evict size before buffer goes invalid
        to_evict_bytes -= b->length;
        evicted += b->length;
        b->space->_rm_buffer(this, b);
      }

      if (evicted > 0) {
        dout(20) << __func__ << " evicted " << byte_u_t(evicted)
                 << " from hot list, done evicting hot buffers"
                 << dendl;
      }

      // adjust warm out list too, if necessary
      // 最后清理超出个数限制的空条目，释放其索引节点。
      int64_t n = warm_out.size() - kout;
      while (n-- > 0) {
        BlueStore::Buffer *b = &*warm_out.rbegin();
        ceph_assert(b->is_empty());
        dout(20) << __func__ << " buffer_warm_out rm " << *b << dendl;
        b->space->_rm_buffer(this, b);
      }
    }
    num = hot.size() + warm_in.size();
  }

  void add_stats(uint64_t *extents,
                 uint64_t *blobs,
                 uint64_t *buffers,
                 uint64_t *bytes) override {
    std::lock_guard l(lock);
    *extents += num_extents;
    *blobs += num_blobs;
    *buffers += num;
    *bytes += buffer_bytes;
  }

#ifdef DEBUG_CACHE
  void _audit(const char *when) override
  {
    dout(10) << __func__ << " " << when <<  " start" << dendl;
    uint64_t s = 0;
    for (auto i = hot.begin(); i != hot.end(); ++i) {
      ceph_assert(i->cache_private == BUFFER_HOT);
      s += i->length;
    }

    uint64_t hot_bytes = s;
    if (hot_bytes != list_bytes[BUFFER_HOT]) {
      derr << __func__ << " hot_list_bytes "
           << list_bytes[BUFFER_HOT]
           << " != actual " << hot_bytes
           << dendl;
      ceph_assert(hot_bytes == list_bytes[BUFFER_HOT]);
    }

    for (auto i = warm_in.begin(); i != warm_in.end(); ++i) {
      ceph_assert(i->cache_private == BUFFER_WARM_IN);
      s += i->length;
    }

    uint64_t warm_in_bytes = s - hot_bytes;
    if (warm_in_bytes != list_bytes[BUFFER_WARM_IN]) {
      derr << __func__ << " warm_in_list_bytes "
           << list_bytes[BUFFER_WARM_IN]
           << " != actual " << warm_in_bytes
           << dendl;
      ceph_assert(warm_in_bytes == list_bytes[BUFFER_WARM_IN]);
    }

    if (s != buffer_bytes) {
      derr << __func__ << " buffer_bytes " << buffer_bytes << " actual " << s
           << dendl;
      ceph_assert(s == buffer_bytes);
    }

    for (auto i = warm_out.begin(); i != warm_out.end(); ++i) {
      ceph_assert(i->cache_private == BUFFER_WARM_OUT);
      ceph_assert(i->is_empty());
    }
    dout(20) << __func__ << " " << when << " buffer_bytes " << buffer_bytes
             << " ok" << dendl;
  }
#endif
};

// BuferCacheShard

// 按配置构造每个数据缓存分片，未知淘汰策略会中止初始化。
BlueStore::BufferCacheShard *BlueStore::BufferCacheShard::create(
    BlueStore* store,
    string type,
    PerfCounters *logger)
{
  BufferCacheShard *c = nullptr;
  if (type == "lru")
    c = new LruBufferCacheShard(store);
  else if (type == "2q")
    c = new TwoQBufferCacheShard(store);
  else
    ceph_abort_msg("unrecognized cache type");
  c->logger = logger;
  return c;
}

// Buffer
// 全局计数跟踪仍存活的缓冲节点，关闭缓存时应归零。
std::atomic<uint64_t> BlueStore::Buffer::total = 0;

// BufferSpace

#undef dout_prefix
#define dout_prefix *_dout << "bluestore.BufferSpace(" << this << " in " << cache << ") "

// 把对象字节区间挂入缓存，写入中的区间先由所属事务跟踪。
void BlueStore::BufferSpace::_add_buffer(BufferCacheShard* cache,
                                         Buffer* b,
                                         uint16_t cache_private, int level,
                                         Buffer *near)
{
  ldout(cache->cct, 20) << __func__ << "? " << b << dendl;
  cache->_audit("_add_buffer start");
  ceph_assert(!b->set_item.is_linked());
  // illegal to provide both near and cache_private
  ceph_assert(!(near && cache_private != 0));
  bool add_to_map = true;
  if (b->is_writing()) {
    ceph_assert(b->txc);
    // we might get already cached data for which resetting mempool is inppropriate
    // hence calling try_assign_to_mempool
    // 收尾线程可能已取走写入清单，登记结果决定谁负责结束写入状态。
    if (b->txc->add_writing(&onode, b->offset, b->length)) {
      b->data.try_assign_to_mempool(mempool::mempool_bluestore_writing);
    // 无法再登记且不要求留存时直接销毁，避免留下无人清理的区间。
    } else if (b->flags & Buffer::FLAG_NOCACHE) {
      //txc is being finished and hence it hasn't added us to writing list.
      // And we don't need to cache this buffer.
      // So we delete it.
      ldout(cache->cct, 20) << __func__ <<
                            " not added to writing, releasing " << b
                            << dendl;
      delete b;
      b = nullptr;
      add_to_map = false;
    } else {
      //txc is being finished and hence it hasn't added us to writing list.
      // So we can cache it
      // 收尾已开始但数据仍需缓存时直接转为干净状态并解除事务引用。
      b->state = Buffer::STATE_CLEAN;
      b->txc = nullptr;
      b->maybe_rebuild();
    }
  }
  if (add_to_map) {
    ldout(cache->cct, 20) << __func__ << " added " << b << dendl;
    b->cache_private = cache_private;
    // 对象偏移索引包含在写数据，淘汰队列只接收已结束写入的缓冲。
    buffer_map.insert(*b);
    if (!b->is_writing()) {
      b->data.reassign_to_mempool(mempool::mempool_bluestore_cache_data);
      cache->_add(b, level, near);
    }
  }
  cache->_audit("_add_buffer end");
}

// 移除对象区间时同时撤销其在缓存淘汰策略中的登记。
void BlueStore::BufferSpace::__rm_buffer(BufferCacheShard* cache,
                                         Buffer* b)
{
  ceph_assert(b);
  cache->_audit("_rm_buffer start");
  // 写入中的区间没有进入淘汰队列，不能重复扣除缓存用量。
  if (!b->is_writing()) {
    cache->_rm(b);
  }
  ldout(cache->cct, 20) << __func__ << " erasing " << b << dendl;
  __erase_from_map(b);
  cache->_audit("_rm_buffer end");
}

// 从侵入式索引摘除节点后释放缓冲本身。
void BlueStore::BufferSpace::__erase_from_map(Buffer* b)
{
  ceph_assert(b);
  buffer_map.erase(buffer_map.iterator_to(*b));
  delete b;
}

// 反复移除首段，确保清空对象时同步更新缓存记账。
void BlueStore::BufferSpace::_clear(BufferCacheShard* cache)
{
  // note: we already hold cache->lock
  ldout(cache->cct, 20) << __func__ << dendl;
  while (!buffer_map.empty()) {
    __rm_buffer(cache, &*buffer_map.begin());
  }
}

// 覆盖或截断时只删除相交字节，把原缓存策略标记返回给替换者。
int BlueStore::BufferSpace::_discard(BufferCacheShard* cache,
                                     uint32_t offset, uint32_t length)
{
  // note: we already hold cache->lock
  ldout(cache->cct, 20) << __func__ << std::hex << " 0x" << offset << "~" << length 
                        << std::dec << dendl;
  int cache_private = 0;
  cache->_audit("discard start");
  // 从可能跨过起点的区间开始，不能只看起点右侧的缓冲。
  auto i = _data_lower_bound(offset);
  uint32_t end = offset + length;
  while (i != buffer_map.end()) {
    Buffer* b = &*i;
    // First iteration either finds a buffer that contains the offset or the next buffer after it.
    // Subsequent iterations are either buffers inside range or after the range.
    // If we already found a buffer that doesn't overlaps with the range, we can break, as it must be next to the range.
    bool overlaps = offset < b->end() && end > b->offset;
    // 区间按偏移有序，离开相交范围后后续缓冲无需再看。
    if (!overlaps) {
      break;
    }
    // 多段被替换时保留其中最大的策略标记。
    if (b->cache_private > cache_private) {
      cache_private = b->cache_private;
    }
    if (b->offset < offset) {
      int64_t front = offset - b->offset;
      // 删除范围落在缓冲内部时拆出尾段，原节点保留前段。
      if (b->end() > end) {
	// drop middle (split)
	uint32_t tail = b->end() - end;
	// 有实际数据就切片，没有数据的占位条目只复制长度和状态。
	if (b->data.length()) {
	  bufferlist bl;
	  bl.substr_of(b->data, b->length - tail, tail);
	  _add_buffer(cache,
	              new Buffer(this, b->state, b->txc, end, bl, b->flags),
	              0, 0, b);
	} else {
	  _add_buffer(cache,
	              new Buffer(this, b->state, b->txc, end, tail, b->flags),
	              0, 0, b);
	}
	// 只有进入淘汰队列的条目才需要按缩短量修正容量。
	if (!b->is_writing()) {
	  cache->_adjust_size(b, front - (int64_t)b->length);
	}
	b->truncate(front);
	b->maybe_rebuild();
	cache->_audit("discard end 1");
	break;
      } else {
	// drop tail
	// 删除范围跨过当前尾部时仅保留前缀，再检查下一段。
	if (!b->is_writing()) {
	  cache->_adjust_size(b, front - (int64_t)b->length);
	}
	b->truncate(front);
	b->maybe_rebuild();
	++i;
	continue;
      }
    }
    // 整段被覆盖时先推进迭代器，删除会销毁当前节点。
    if (b->end() <= end) {
      // drop entire buffer
      auto i0 = i++;
      __rm_buffer(cache, &*i0);
      continue;
    }
    // drop front
    // 只剩右侧后缀时按新起点重新插入，避免原地改变排序键。
    uint32_t keep = b->end() - end;
    if (b->data.length()) {
      bufferlist bl;
      bl.substr_of(b->data, b->length - keep, keep);
      _add_buffer(cache,
                  new Buffer(this, b->state, b->txc, end, bl, b->flags), 0, 0, b);
    } else {
      _add_buffer(cache,
                  new Buffer(this, b->state, b->txc, end, keep, b->flags), 0, 0, b);
    }
    // 后缀已接管保留部分，移除旧节点后本次删除结束。
    __rm_buffer(cache, &*i);
    cache->_audit("discard end 2");
    break;
  }
  return cache_private;
}

// 按对象逻辑偏移返回缓存命中的数据与区间，空缺留给设备读取路径。
void BlueStore::BufferSpace::read(
  BufferCacheShard* cache, 
  uint32_t offset,
  uint32_t length,
  BlueStore::ready_regions_t& res,
  interval_set<uint32_t>& res_intervals,
  int flags)
{
  res.clear();
  res_intervals.clear();
  uint32_t want_bytes = length;
  uint32_t end = offset + length;

  {
    // 分片锁同时保护区间遍历和命中后的淘汰顺序更新。
    std::lock_guard l(cache->lock);
    for (auto i = _data_lower_bound(offset);
         i != buffer_map.end() && offset < end && i->offset < end; ++i) {
      Buffer* b = &*i;
      ceph_assert(b->end() > offset);

      bool val = false;
      // 绕过干净缓存仍须读取在写数据，否则延迟覆盖期间会读到设备旧值。
      if (flags & BYPASS_CLEAN_CACHE)
        val = b->is_writing();
      else
        val = b->is_writing() || b->is_clean();
      if (val) {
        // 起点落在缓冲内部时跳过前缀，只截取请求范围内的字节。
        if (b->offset < offset) {
	  uint32_t skip = offset - b->offset;
	  uint32_t l = min(length, b->length - skip);
	  res[offset].substr_of(b->data, skip, l);
	  res_intervals.insert(offset, l);
	  offset += l;
	  length -= l;
	  // 在写数据不参与淘汰，只有干净数据需要刷新访问位置。
	  if (!b->is_writing()) {
	    cache->_touch(b);
          }
	  continue;
        }
        // 跳过未命中的间隙，不把它登记为已读数据。
        if (b->offset > offset) {
	  uint32_t gap = b->offset - offset;
	  // 剩余请求全部落在间隙内就停止扫描。
	  if (length <= gap) {
	    break;
	  }
	  offset += gap;
	  length -= gap;
        }
        if (!b->is_writing()) {
	  cache->_touch(b);
        }
        // 最后一个缓冲超出请求时只返回其前缀。
        if (b->length > length) {
	  res[offset].substr_of(b->data, 0, length);
	  res_intervals.insert(offset, length);
          break;
        } else {
	  // 整段命中时共享原数据并同步登记逻辑覆盖区间。
	  res[offset].append(b->data);
	  res_intervals.insert(offset, b->length);
          if (b->length == length)
            break;
	  offset += b->length;
	  length -= b->length;
        }
      }
    }
  }

  uint64_t hit_bytes = res_intervals.size();
  ceph_assert(hit_bytes <= want_bytes);
  uint64_t miss_bytes = want_bytes - hit_bytes;
  cache->logger->inc(l_bluestore_buffer_hit_bytes, hit_bytes);
  cache->logger->inc(l_bluestore_buffer_miss_bytes, miss_bytes);
}

// 收尾时按事务身份核对原写区间，避免误清后继覆盖写。
void BlueStore::BufferSpace::_finish_write(BufferCacheShard* cache,
                                           TransContext* txc,
                                           uint32_t offset, uint32_t len)
{
  ldout(cache->cct, 10) << __func__ << " txc " << txc
                        << std::hex << " 0x" << offset << "~" << len << std::dec
                        << dendl;

  uint32_t end = offset + len;
  // 与写入替换和缓存读共用分片锁，检查归属后才能改变状态。
  std::lock_guard l(cache->lock);
  auto i = _data_lower_bound(offset);
  while (i != buffer_map.end() && offset < end && i->offset < end) {
    Buffer* b = &*i;
    // 当前节点可能被删除，先保存下一位置。
    i++;
    ceph_assert(b->end() > offset);
    // 相同偏移可能已经归属新事务，只结束仍属于本事务的写入。
    if (b->txc == txc && b->is_writing()) {
      ldout(cache->cct, 20) << __func__ << " finish " << *b
                            << dendl;
      // 不留缓存的写入到此才移除，之前仍可服务并发读。
      if (b->flags & Buffer::FLAG_NOCACHE) {
        __erase_from_map(b);
      } else {
        // 需要留存的缓冲解除事务引用，转入普通缓存并参与淘汰。
        b->state = Buffer::STATE_CLEAN;
        b->txc = nullptr;
        b->maybe_rebuild();
        b->data.reassign_to_mempool(mempool::mempool_bluestore_cache_data);
        cache->_add(b, 1, nullptr);
      }
    }
  }
  // 新转入的干净数据可能超出预算，按分片策略回收。
  cache->_trim();
  cache->_audit("finish_write end");
 ldout(cache->cct, 20) << __func__ << " done." << dendl;
}

/*
  copy Buffers that are in writing queue
*/
// 克隆时把尚未写稳的缓存交集复制到目标节点，继续跟随原写事务。
void BlueStore::BufferSpace::_dup_writing(TransContext* txc, Collection* collection, OnodeRef onode, uint32_t offset, uint32_t length)
{
  uint64_t end = offset + length;
  BufferSpace &to = onode->bc;
  BufferCacheShard *cache = collection->cache;
  ldout(cache->cct, 20) << __func__ << " offset=" << std::hex << offset << " length=" << std::hex << length << dendl; 
  for (auto i = _data_lower_bound(offset);
       i != buffer_map.end() && offset < end && i->offset < end; ++i) {
    Buffer *b = &*i;
    // 已完成写入的区间能从底层读取，无需复制这份缓存。
    if (!b->is_writing()) {
      continue;
    }

    bufferlist buffer_to_copy;
    uint32_t offset_to_copy = 0;
    if (b->offset >= offset) {
      // 右边界落在缓冲内部时裁去超出克隆范围的尾部。
      if (b->end() > end) {
        // take head
        uint64_t tail = b->end() - end;
        auto new_length = b->data.length() - tail;
        buffer_to_copy.substr_of(b->data, 0, new_length);
        offset_to_copy = b->offset;
      } else {
        // take whole buffer
        buffer_to_copy = b->data;
        offset_to_copy = b->offset;
      }
    } else {
      // 起点位于缓冲内部时还需扣除左侧未选中的字节。
      if (b->end() > end) {
        uint64_t front = offset - b->offset;
        uint64_t tail = b->end() - end;
        // take middle
        uint64_t new_length = b->data.length() - front - tail;
        buffer_to_copy.substr_of(b->data, front, new_length);
        offset_to_copy = b->offset + front;
      } else {
        // take tail
        uint64_t front = offset - b->offset;
        uint64_t new_length = b->data.length() - front;
        buffer_to_copy.substr_of(b->data, front, new_length);
        offset_to_copy = b->offset + front;
      }
    }
    // 副本沿用源事务，若其写入清单已被取走，_add_buffer 会就地转干净或丢弃副本。
    Buffer* to_b = new Buffer(&onode->bc, b->state, b->txc, offset_to_copy,
                              std::move(buffer_to_copy), b->flags);
    ldout(cache->cct, 20) << __func__ << " offset=" << std::hex << offset
                          << " length=" << std::hex << length << " buffer=" << *to_b << dendl;
    ceph_assert(to_b->is_writing());
    // 先清除目标旧区间再登记副本，保持偏移索引互不重叠。
    to._discard(collection->cache, to_b->offset, to_b->length);
    to._add_buffer(collection->cache, to_b, to_b->cache_private, 0, nullptr);
  } // for
}

// lists content of BufferSpace
// BufferSpace must be under exclusive access
std::ostream& operator<<(std::ostream& out, const BlueStore::BufferSpace& bc)
{
  for (auto& b : bc.buffer_map) {
    out << " [0x" << std::hex << b.offset << "]=" << b << std::dec;
  }
  return out;
}

// =======================================================

// MempoolThread

// 各元数据分片使用相同的年龄桶数量，从首个分片读取即可。
uint32_t BlueStore::MempoolThread::MetaCache::get_bin_count() const
{
  return store->onode_cache_shards[0]->get_bin_count();
}
// 将新桶数同步到所有元数据分片，保持汇总时的下标一致。
void BlueStore::MempoolThread::MetaCache::set_bin_count(uint32_t count)
{
  for (auto i : store->onode_cache_shards) {
    i->set_bin_count(count);
  }
}
// 推进各分片的年龄窗口，区分近期访问与较早访问。
void BlueStore::MempoolThread::MetaCache::shift_bins()
{
  for (auto i : store->onode_cache_shards) {
    i->shift_bins();
  }
}
// 先跨分片合计指定桶内的节点数，再按平均节点大小估算字节数。
uint64_t BlueStore::MempoolThread::MetaCache::_sum_bins(uint32_t start, uint32_t end) const
{
  uint64_t onodes = 0;
  for (auto i : store->onode_cache_shards) {
    onodes += i->sum_bins(start, end);
  }
  return onodes * get_bytes_per_onode();
}

#undef dout_prefix
#define dout_prefix *_dout << "bluestore.MempoolThread "
#undef dout_context
#define dout_context store->cct

// 后台线程调整缓存预算，也负责在写入稀少时推动延迟批次提交。
void *BlueStore::MempoolThread::entry()
{
  // 循环与停止请求共用线程锁，定时等待期间会释放它。
  std::unique_lock l{lock};

  uint32_t prev_config_change = store->config_changed.load();
  uint64_t base = store->osd_memory_base;
  double fragmentation = store->osd_memory_expected_fragmentation;
  uint64_t target = store->osd_memory_target;
  uint64_t min = store->osd_memory_cache_min;
  uint64_t max = min;

  // When setting the maximum amount of memory to use for cache, first 
  // assume some base amount of memory for the OSD and then fudge in
  // some overhead for fragmentation that scales with cache usage.
  // 从内存目标扣除预计碎片和基础用量，可用额度最低保持在缓存下限。
  uint64_t ltarget = (1.0 - fragmentation) * target;
  if (ltarget > base + min) {
    max = ltarget - base;
  }

  // 分别取得普通数据库缓存与对象键专用缓存，后者可能不存在。
  binned_kv_cache = store->db->get_priority_cache();
  binned_kv_onode_cache = store->db->get_priority_cache(PREFIX_OBJ);
  // 只有数据库提供优先级缓存且启用自动调节时才创建统一管理器。
  if (store->cache_autotune && binned_kv_cache != nullptr) {
    pcm = std::make_shared<PriorityCache::Manager>(
        store->cct, min, max, target, true, "bluestore-pricache");
    pcm->insert("kv", binned_kv_cache, true);
    pcm->insert("meta", meta_cache, true);
    pcm->insert("data", data_cache, true);
    // 对象键缓存可独立管理时才单列其预算。
    if (binned_kv_onode_cache != nullptr) {
      pcm->insert("kv_onode", binned_kv_onode_cache, true);
    }
  }

  utime_t next_balance = ceph_clock_now();
  utime_t next_resize = ceph_clock_now();
  utime_t next_bin_rotation = ceph_clock_now();
  // 单独跟踪下一次延迟写检查时间，避免与缓存调节周期绑定。
  utime_t next_deferred_force_submit = ceph_clock_now();
  utime_t alloc_stats_dump_clock = ceph_clock_now();

  bool interval_stats_trim = false;
  while (!stop) {
    // Update pcm cache settings if related configuration was changed
    uint32_t cur_config_change = store->config_changed.load();
    // 发现内存配置版本变化后刷新管理器上下限。
    if (cur_config_change != prev_config_change) {
      _update_cache_settings();
      prev_config_change = cur_config_change;
    }

    // define various intervals for background work
    double age_bin_interval = store->cache_age_bin_interval;
    double autotune_interval = store->cache_autotune_interval;
    double resize_interval = store->osd_memory_cache_resize_interval;
    double max_defer_interval = store->max_defer_interval;
    double alloc_stats_dump_interval =
      store->cct->_conf->bluestore_alloc_stats_dump_interval;

    // alloc stats dump
    if (alloc_stats_dump_interval > 0 &&
        alloc_stats_dump_clock + alloc_stats_dump_interval < ceph_clock_now()) {
      store->_record_allocation_stats();
      alloc_stats_dump_clock = ceph_clock_now();
    }
    // cache age binning
    // 轮转前导入各类缓存的年龄分桶配置。
    if (age_bin_interval > 0 && next_bin_rotation < ceph_clock_now()) {
      if (binned_kv_cache != nullptr) {
        binned_kv_cache->import_bins(store->kv_bins);
      }
      if (binned_kv_onode_cache != nullptr) {
        binned_kv_onode_cache->import_bins(store->kv_onode_bins);
      }
      meta_cache->import_bins(store->meta_bins);
      data_cache->import_bins(store->data_bins);

      if (pcm != nullptr) {
        pcm->shift_bins();
      }
      next_bin_rotation = ceph_clock_now();
      next_bin_rotation += age_bin_interval;
    }
    // cache balancing
    // 到达再平衡时间时刷新各缓存权重，重新分配预算。
    if (autotune_interval > 0 && next_balance < ceph_clock_now()) {
      if (binned_kv_cache != nullptr) {
        binned_kv_cache->set_cache_ratio(store->cache_kv_ratio);
      }
      if (binned_kv_onode_cache != nullptr) {
        binned_kv_onode_cache->set_cache_ratio(store->cache_kv_onode_ratio);
      }
      meta_cache->set_cache_ratio(store->cache_meta_ratio);
      data_cache->set_cache_ratio(store->cache_data_ratio);

      // Log events at 5 instead of 20 when balance happens.
      interval_stats_trim = true;

      if (pcm != nullptr) {
        pcm->balance();
      }

      next_balance = ceph_clock_now();
      next_balance += autotune_interval;
    }
    // memory resizing (ie autotuning)
    // 调整总内存的周期与各缓存之间的再平衡周期相互独立。
    if (resize_interval > 0 && next_resize < ceph_clock_now()) {
      if (ceph_using_tcmalloc() && pcm != nullptr) {
        pcm->tune_memory();
      }
      next_resize = ceph_clock_now();
      next_resize += resize_interval;
    }
    // deferred force submit
    // 只有最大延迟间隔为正时才启用定时检查。
    if (max_defer_interval > 0 &&
	next_deferred_force_submit < ceph_clock_now()) {
      // 依据上次尝试提交的时间判断，低流量时无需一直等到批次填满。
      if (store->get_deferred_last_submitted() + max_defer_interval <
	  ceph_clock_now()) {
	store->deferred_try_submit();
      }
      // 下次检查间隔取配置时长的三分之一，实际检查还取决于线程唤醒时间。
      next_deferred_force_submit = ceph_clock_now();
      next_deferred_force_submit += max_defer_interval/3;
    }

    // Now Resize the shards 
    // 将当前预算落实到每个缓存分片。
    _resize_shards(interval_stats_trim);
    interval_stats_trim = false;

    store->refresh_perf_counters();
    uint64_t period = store->cct->_conf.get_val<uint64_t>("bluestore_fragmentation_check_period");
    if (period != 0 && store->alloc) {
      auto now = mono_clock::now();
      timespan elapsed = now - last_fragmentation_check;
      if (elapsed > make_timespan(period)) {
        last_fragmentation_check = now;
        double score;
        score = store->alloc->get_fragmentation_score();
        store->logger->set(l_bluestore_fragmentation, score * 1e6);
        now = mono_clock::now();
        elapsed = now - last_fragmentation_check;
        auto seconds = elapsed.count() * 1e-9;
        dout(0) << std::fixed << std::setprecision(6)
          << "fragmentation_score=" << score << " took=" << seconds << "s" << dendl;
      }
    }

    auto wait = ceph::make_timespan(
      store->cct->_conf->bluestore_cache_trim_interval);
    // 等待下一轮裁剪或停止通知，重新持锁后复查退出标志。
    cond.wait_for(l, wait);
  }
  // do final dump
  store->_record_allocation_stats();
  stop = false;
  pcm = nullptr;
  return NULL;
}

// 将各类缓存的字节预算换算成节点数上限和数据分片字节上限。
void BlueStore::MempoolThread::_resize_shards(bool interval_stats)
{
  size_t onode_shards = store->onode_cache_shards.size();
  size_t buffer_shards = store->buffer_cache_shards.size();
  int64_t kv_used = store->db->get_cache_usage();
  int64_t kv_onode_used = store->db->get_cache_usage(PREFIX_OBJ);
  int64_t meta_used = meta_cache->_get_used_bytes();
  int64_t data_used = data_cache->_get_used_bytes();

  // 先按固定比例计算预算，供未启用自动调节的路径使用。
  uint64_t cache_size = store->cache_size;
  int64_t kv_alloc =
     static_cast<int64_t>(store->cache_kv_ratio * cache_size);
  int64_t kv_onode_alloc =
     static_cast<int64_t>(store->cache_kv_onode_ratio * cache_size);
  int64_t meta_alloc =
     static_cast<int64_t>(store->cache_meta_ratio * cache_size);
  int64_t data_alloc =
     static_cast<int64_t>(store->cache_data_ratio * cache_size);

  // 自动调节生效时使用管理器已经确定的各类额度。
  if (pcm != nullptr && binned_kv_cache != nullptr) {
    cache_size = pcm->get_tuned_mem();
    kv_alloc = binned_kv_cache->get_committed_size();
    meta_alloc = meta_cache->get_committed_size();
    data_alloc = data_cache->get_committed_size();
    if (binned_kv_onode_cache != nullptr) {
      kv_onode_alloc = binned_kv_onode_cache->get_committed_size();
    }
  }
  
  if (interval_stats) {
    dout(5) << __func__  << " cache_size: " << cache_size
                  << " kv_alloc: " << kv_alloc
                  << " kv_used: " << kv_used
                  << " kv_onode_alloc: " << kv_onode_alloc
                  << " kv_onode_used: " << kv_onode_used
                  << " meta_alloc: " << meta_alloc
                  << " meta_used: " << meta_used
                  << " data_alloc: " << data_alloc
                  << " data_used: " << data_used << dendl;
  } else {
    dout(20) << __func__  << " cache_size: " << cache_size
                   << " kv_alloc: " << kv_alloc
                   << " kv_used: " << kv_used
                   << " kv_onode_alloc: " << kv_onode_alloc
                   << " kv_onode_used: " << kv_onode_used
                   << " meta_alloc: " << meta_alloc
                   << " meta_used: " << meta_used
                   << " data_alloc: " << data_alloc
                   << " data_used: " << data_used << dendl;
  }

  // 元数据分片按节点数限额，需把平均分配的字节数除以单节点成本。
  uint64_t max_shard_onodes = static_cast<uint64_t>(
      (meta_alloc / (double) onode_shards) / meta_cache->get_bytes_per_onode());

  // A collection maps to buffer shard pg seed % shards, so the shards fill
  // unevenly.  If weighted, each shard keeps 1/8 of the even split and the
  // rest goes by the bytes each shard holds; the limits still sum to at most
  // data_alloc, and an evenly loaded OSD keeps the even split.
  // 数据额度最低取零，避免负值转换成很大的无符号上限。
  uint64_t buffer_alloc = std::max<int64_t>(data_alloc, 0);
  std::vector<uint64_t> limits;
  // 启用加权分配时按分片当前占用计算上限，否则均分预算。
  if (store->cache_data_shard_weighted) {
    std::vector<uint64_t> held;
    held.reserve(buffer_shards);
    for (auto i : store->buffer_cache_shards) {
      // lockless, like DataCache::_get_used_bytes()
      held.push_back(i->_get_bytes());
    }
    limits = DataCache::weighted_limits(buffer_alloc, held);
  } else {
    limits.assign(buffer_shards, buffer_alloc / buffer_shards);
  }

  dout(30) << __func__ << " max_shard_onodes: " << max_shard_onodes
           << " buffer_alloc: " << buffer_alloc << dendl;
  dout(20) << __func__ << " buffer shard limits: " << limits << dendl;

  // 分别下发元数据节点数量和数据字节数，二者单位不同。
  for (auto i : store->onode_cache_shards) {
    i->set_max(max_shard_onodes);
  }
  for (size_t s = 0; s < buffer_shards; ++s) {
    store->buffer_cache_shards[s]->set_max(limits[s]);
  }
}

// 配置变化后重新估算自动调节可用的缓存容量区间。
void BlueStore::MempoolThread::_update_cache_settings()
{
  // Nothing to do if pcm is not used.
  // 没有统一管理器时固定比例路径不需要这组动态限制。
  if (pcm == nullptr) {
    return;
  }

  uint64_t target = store->osd_memory_target;
  uint64_t base = store->osd_memory_base;
  uint64_t min = store->osd_memory_cache_min;
  uint64_t max = min;
  double fragmentation = store->osd_memory_expected_fragmentation;

  // 只把扣除预期碎片与基础占用后的剩余容量用于提高上限。
  uint64_t ltarget = (1.0 - fragmentation) * target;
  if (ltarget > base + min) {
    max = ltarget - base;
  }

  // set pcm cache levels
  pcm->set_target_memory(target);
  pcm->set_min_memory(min);
  pcm->set_max_memory(max);

  dout(5) << __func__  << " updated pcm target: " << target
                << " pcm min: " << min
                << " pcm max: " << max
                << dendl;
}

// =====================================

#undef dout_prefix
#define dout_prefix *_dout << "bluestore(" << path << ") "
#undef dout_context
#define dout_context cct

// 设备把原上下文交还给虚函数，由普通事务或延迟批次选择各自的完成路径。
static void aio_cb(void *priv, void *priv2)
{
  BlueStore *store = static_cast<BlueStore*>(priv);
  bluestore::AioContext *c = static_cast<bluestore::AioContext*>(priv2);
  c->aio_finish(store);
}

// 异步丢弃完成后才把对应物理区间交回存储实例。
static void discard_cb(void *priv, void *priv2)
{
  BlueStore *store = static_cast<BlueStore*>(priv);
  interval_set<uint64_t> *tmp = static_cast<interval_set<uint64_t>*>(priv2);
  store->handle_discard(*tmp);
}

// 设备不再操作这些区间后，分配器才能把它们交给新写入。
void BlueStore::handle_discard(interval_set<uint64_t>& to_release)
{
  dout(10) << __func__ << dendl;
  ceph_assert(alloc);
  alloc->release(to_release);
}

BlueStore::BlueStore(CephContext *cct, const string& path)
  : BlueStore(cct, path, 0) {}

BlueStore::BlueStore(CephContext *cct,
  const string& path,
  uint64_t _min_alloc_size)
  : ObjectStore(cct, path),
    throttle(cct),
    deferred_queue(new deferred_osr_queue_t),
    finisher(cct, "commit_finisher", "cfin"),
    kv_sync_thread(this),
    kv_finalize_thread(this),
    min_alloc_size(_min_alloc_size),
    min_alloc_size_order(std::countr_zero(_min_alloc_size)),
    mempool_thread(this),
    claim_range_stress_thread(this)
{
  _init_logger();
  cct->_conf.add_observer(this);
  set_cache_shards(1);
  bluestore_bdev_label_require_all = cct->_conf.get_val<bool>("bluestore_bdev_label_require_all");
  asok_hook = new SocketHook(*this);
}

BlueStore::~BlueStore()
{
  delete asok_hook;
  asok_hook = nullptr;
  cct->_conf.remove_observer(this);
  _shutdown_logger();
  ceph_assert(!mounted);
  ceph_assert(db == NULL);
  ceph_assert(bluefs == NULL);
  ceph_assert(fsid_fd < 0);
  ceph_assert(path_fd < 0);
  for (auto i : onode_cache_shards) {
    delete i;
  }
  for (auto i : buffer_cache_shards) {
    delete i;
  }
  onode_cache_shards.clear();
  buffer_cache_shards.clear();
}

std::vector<std::string> BlueStore::get_tracked_keys() const noexcept
{
  return {
    "bluestore_csum_type"s,
    "bluestore_compression_mode"s,
    "bluestore_compression_algorithm"s,
    "bluestore_compression_min_blob_size"s,
    "bluestore_compression_min_blob_size_ssd"s,
    "bluestore_compression_min_blob_size_hdd"s,
    "bluestore_compression_max_blob_size"s,
    "bluestore_compression_max_blob_size_ssd"s,
    "bluestore_compression_max_blob_size_hdd"s,
    "bluestore_compression_required_ratio"s,
    "bluestore_max_alloc_size"s,
    "bluestore_prefer_deferred_size"s,
    "bluestore_prefer_deferred_size_hdd"s,
    "bluestore_prefer_deferred_size_ssd"s,
    "bluestore_deferred_batch_ops"s,
    "bluestore_deferred_batch_ops_hdd"s,
    "bluestore_deferred_batch_ops_ssd"s,
    "bluestore_throttle_bytes"s,
    "bluestore_throttle_deferred_bytes"s,
    "bluestore_throttle_trace_rate"s,
    "bluestore_throttle_cost_per_io_hdd"s,
    "bluestore_throttle_cost_per_io_ssd"s,
    "bluestore_throttle_cost_per_io"s,
    "bluestore_max_blob_size"s,
    "bluestore_max_blob_size_ssd"s,
    "bluestore_max_blob_size_hdd"s,
    "osd_memory_target"s,
    "osd_memory_target_cgroup_limit_ratio"s,
    "osd_memory_base"s,
    "osd_memory_cache_min"s,
    "osd_memory_expected_fragmentation"s,
    "bluestore_cache_autotune"s,
    "bluestore_cache_autotune_interval"s,
    "bluestore_cache_age_bin_interval"s,
    "bluestore_cache_kv_age_bins"s,
    "bluestore_cache_kv_onode_age_bins"s,
    "bluestore_cache_meta_age_bins"s,
    "bluestore_cache_data_age_bins"s,
    "bluestore_cache_data_shard_weighted"s,
    "bluestore_warn_on_legacy_statfs"s,
    "bluestore_warn_on_no_per_pool_omap"s,
    "bluestore_warn_on_no_per_pg_omap"s,
    "bluestore_warn_on_no_db_sharding"s,
    "bluestore_warn_on_legacy_min_alloc_size"s,
    "bluestore_min_alloc_size"s,
    "bluestore_min_alloc_size_hdd"s,
    "bluestore_min_alloc_size_ssd"s,
    "bluestore_use_optimal_io_size_for_min_alloc_size"s,
    "bluestore_max_defer_interval"s,
    "bluestore_onode_segment_size"s,
    "bluestore_allocator_lookup_policy"s,
    "bluestore_volume_selection_reserved_factor"s,
    "bluestore_volume_selection_reserved"s,
    "bluefs_spillover_cleaner"s
  };
}

// 根据发生变化的配置项刷新写入策略和后台缓存管理参数。
void BlueStore::handle_conf_change(const ConfigProxy& conf,
				   const std::set<std::string> &changed)
{
  if (changed.count("bluestore_warn_on_legacy_statfs")) {
    _check_legacy_statfs_alert();
  }
  if (changed.count("bluestore_warn_on_no_per_pool_omap") ||
      changed.count("bluestore_warn_on_no_per_pg_omap")) {
    _check_no_per_pg_or_pool_omap_alert();
  }
  if (changed.count("bluestore_warn_on_no_db_sharding")) {
    _check_no_db_sharding_alert();
  }
  if (changed.count("bluestore_warn_on_legacy_min_alloc_size") ||
      changed.count("bluestore_min_alloc_size") ||
      changed.count("bluestore_min_alloc_size_hdd") ||
      changed.count("bluestore_min_alloc_size_ssd") ||
      changed.count("bluestore_use_optimal_io_size_for_min_alloc_size")) {
    _check_legacy_min_alloc_size_alert();
  }

  // 新写入重新选择校验算法，读取已有块仍按块内记录验证。
  if (changed.count("bluestore_csum_type")) {
    _set_csum();
  }
  if (changed.count("bluestore_compression_mode") ||
      changed.count("bluestore_compression_algorithm") ||
      changed.count("bluestore_compression_min_blob_size") ||
      changed.count("bluestore_compression_min_blob_size_hdd") ||
      changed.count("bluestore_compression_min_blob_size_ssd") ||
      changed.count("bluestore_compression_max_blob_size") ||
      changed.count("bluestore_compression_max_blob_size_hdd") ||
      changed.count("bluestore_compression_max_blob_size_ssd")) {
    // 介质类型影响压缩目标大小，设备未打开时留待初始化。
    if (bdev) {
      _set_compression();
    }
  }
  // 更新实例使用的对象分段大小，写路径还会查询对象自身的分段字段。
  if (changed.count("bluestore_onode_segment_size")) {
    segment_size = (cct->_conf.get_val<Option::size_t>("bluestore_onode_segment_size"));
  }
  if (changed.count("bluestore_max_blob_size") ||
      changed.count("bluestore_max_blob_size_ssd") ||
      changed.count("bluestore_max_blob_size_hdd")) {
    if (bdev) {
      // only after startup
      _set_blob_size();
    }
  }
  // 延迟写字节阈值和批次触发数量由同一次配置刷新更新。
  if (changed.count("bluestore_prefer_deferred_size") ||
      changed.count("bluestore_prefer_deferred_size_hdd") ||
      changed.count("bluestore_prefer_deferred_size_ssd") ||
      changed.count("bluestore_max_alloc_size") ||
      changed.count("bluestore_deferred_batch_ops") ||
      changed.count("bluestore_deferred_batch_ops_hdd") ||
      changed.count("bluestore_deferred_batch_ops_ssd")) {
    if (bdev) {
      // only after startup
      _set_alloc_sizes();
    }
  }
  // 每次设备操作折算的成本与限流总额度分别配置。
  if (changed.count("bluestore_throttle_cost_per_io") ||
      changed.count("bluestore_throttle_cost_per_io_hdd") ||
      changed.count("bluestore_throttle_cost_per_io_ssd")) {
    if (bdev) {
      _set_throttle_params();
    }
  }
  if (changed.count("bluestore_throttle_bytes") ||
      changed.count("bluestore_throttle_deferred_bytes") ||
      changed.count("bluestore_throttle_trace_rate")) {
    // 将普通写和延迟写的额度变化交给限流器。
    throttle.reset_throttle(conf);
  }
  if (changed.count("bluestore_cache_data_shard_weighted")) {
    cache_data_shard_weighted =
      conf.get_val<bool>("bluestore_cache_data_shard_weighted");
  }
  // 后台线程按更新后的最大间隔检查低流量延迟写。
  if (changed.count("bluestore_max_defer_interval")) {
    if (bdev) {
      _set_max_defer_interval();
    }
  }
  if (changed.count("osd_memory_target") ||
      changed.count("osd_memory_base") ||
      changed.count("osd_memory_cache_min") ||
      changed.count("osd_memory_expected_fragmentation")) {
    // 发布新的内存配置版本，供后台线程下一轮读取。
    _update_osd_memory_options();
  }
  if (changed.count("bluestore_allocator_lookup_policy")) {
    // 后续分配请求按新策略决定是否沿用上次查找位置。
    _update_allocator_lookup_policy();
  }
  if (changed.count("bluestore_volume_selection_reserved_factor") ||
    changed.count("bluestore_volume_selection_reserved")) {
    if (bluefs)
      bluefs->update_volume_selector_from_config();
  }
  if (changed.count("bluefs_spillover_cleaner")) {
    if (bluefs) {
      bluefs->update_spillover_cleaner_from_config();
    }
  }
}

// 解析压缩模式、目标块大小和默认算法，建立按算法编号访问的实现表。
void BlueStore::_set_compression()
{
  auto m = Compressor::get_comp_mode_type(cct->_conf->bluestore_compression_mode);
  if (m) {
    _clear_compression_alert();
    comp_mode = *m;
  } else {
    derr << __func__ << " unrecognized value '"
         << cct->_conf->bluestore_compression_mode
         << "' for bluestore_compression_mode, reverting to 'none'"
         << dendl;
    // 未识别的模式禁用压缩，避免沿用先前的有效模式。
    comp_mode = Compressor::COMP_NONE;
    string s("unknown mode: ");
    s += cct->_conf->bluestore_compression_mode;
    _set_compression_alert(true, s.c_str());
  }

  // 显式最小块长优先，零值表示改用介质对应的默认值。
  if (cct->_conf->bluestore_compression_min_blob_size) {
    comp_min_blob_size = cct->_conf->bluestore_compression_min_blob_size;
  } else {
    ceph_assert(bdev);
    if (_use_rotational_settings()) {
      comp_min_blob_size = cct->_conf->bluestore_compression_min_blob_size_hdd;
    } else {
      comp_min_blob_size = cct->_conf->bluestore_compression_min_blob_size_ssd;
    }
  }

  // 最大块长独立取值，顺序访问提示会用到这一档。
  if (cct->_conf->bluestore_compression_max_blob_size) {
    comp_max_blob_size = cct->_conf->bluestore_compression_max_blob_size;
  } else {
    ceph_assert(bdev);
    if (_use_rotational_settings()) {
      comp_max_blob_size = cct->_conf->bluestore_compression_max_blob_size_hdd;
    } else {
      comp_max_blob_size = cct->_conf->bluestore_compression_max_blob_size_ssd;
    }
  }
  // 首次初始化时按算法编号建立表，以便读取使用不同算法的历史块。
  if (compressors.size() == 0) {
    compressors.resize(Compressor::COMP_ALG_LAST);
    compressors[Compressor::COMP_ALG_NONE] = nullptr;
    int alg = Compressor::COMP_ALG_NONE + 1;
    while (alg < Compressor::COMP_ALG_LAST) {
      compressors[alg] = Compressor::create(cct, alg);
      ++alg;
    }
  }
  auto alg_name = cct->_conf->bluestore_compression_algorithm;
  CompressorRef c =
   !alg_name.empty() ? Compressor::create(cct, alg_name) : CompressorRef();
  // 默认压缩器创建成功后保存实际算法编号。
  if (c) {
    ceph_assert(c->get_type() < int(compressors.size()));
    def_compressor_alg = c->get_type();
    alg_name = c->get_type_name(); // let's use actual resulting alg name
  } else {
    if (!alg_name.empty()) {
      derr << __func__ << " unable to initialize " << alg_name.c_str() << " compressor"
           << dendl;
      _set_compression_alert(false, alg_name.c_str());
    } else {
      _clear_compression_alert();
    }
    // 未指定算法或加载失败时回退到无压缩实现。
    def_compressor_alg = Compressor::COMP_ALG_NONE;
    alg_name = "(none)";
  }
  dout(10) << __func__ << " mode " << Compressor::get_comp_mode_name(comp_mode)
	   << " alg " << alg_name
	   << " min_blob " << comp_min_blob_size
	   << " max_blob " << comp_max_blob_size
           << " segment_size " << segment_size
	   << dendl;
}

// 先恢复无校验默认值，仅在配置能解析出有效算法时覆盖。
void BlueStore::_set_csum()
{
  csum_type = Checksummer::CSUM_NONE;
  // 算法名解析结果必须大于无校验枚举值才会被采用。
  int t = Checksummer::get_csum_string_type(cct->_conf->bluestore_csum_type);
  if (t > Checksummer::CSUM_NONE)
    csum_type = t;

  dout(10) << __func__ << " csum_type "
	   << Checksummer::get_csum_type_string(csum_type)
	   << dendl;
}

// 设置单次设备操作折算的限流字节成本，零配置按介质选择。
void BlueStore::_set_throttle_params()
{
  if (cct->_conf->bluestore_throttle_cost_per_io) {
    throttle_cost_per_io = cct->_conf->bluestore_throttle_cost_per_io;
  } else {
    ceph_assert(bdev);
    if (_use_rotational_settings()) {
      throttle_cost_per_io = cct->_conf->bluestore_throttle_cost_per_io_hdd;
    } else {
      throttle_cost_per_io = cct->_conf->bluestore_throttle_cost_per_io_ssd;
    }
  }

  dout(10) << __func__ << " throttle_cost_per_io " << throttle_cost_per_io
	   << dendl;
}
// 确定写入拆分和邻域复用搜索使用的最大块长。
void BlueStore::_set_blob_size()
{
  if (cct->_conf->bluestore_max_blob_size) {
    max_blob_size = cct->_conf->bluestore_max_blob_size;
  } else {
    ceph_assert(bdev);
    if (_use_rotational_settings()) {
      max_blob_size = cct->_conf->bluestore_max_blob_size_hdd;
    } else {
      max_blob_size = cct->_conf->bluestore_max_blob_size_ssd;
    }
  }
  dout(10) << __func__ << " max_blob_size 0x" << std::hex << max_blob_size
           << std::dec << dendl;
}

// 先更新目标、基础占用、碎片预估和下限，再递增配置版本。
void BlueStore::_update_osd_memory_options()
{
  osd_memory_target = cct->_conf.get_val<Option::size_t>("osd_memory_target");
  osd_memory_base = cct->_conf.get_val<Option::size_t>("osd_memory_base");
  osd_memory_expected_fragmentation = cct->_conf.get_val<double>("osd_memory_expected_fragmentation");
  osd_memory_cache_min = cct->_conf.get_val<Option::size_t>("osd_memory_cache_min");
  config_changed++;
  dout(10) << __func__
           << " osd_memory_target " << osd_memory_target
           << " osd_memory_base " << osd_memory_base
           << " osd_memory_expected_fragmentation " << osd_memory_expected_fragmentation
           << " osd_memory_cache_min " << osd_memory_cache_min
           << dendl;
}


// 控制分配请求使用上次查找位置还是从零开始查找。
void BlueStore::_update_allocator_lookup_policy()
{
  auto policy = cct->_conf.get_val<string>("bluestore_allocator_lookup_policy");
  if (policy == "hdd_optimized") {
    use_last_allocator_lookup_position = true;
  } else if (policy == "ssd_optimized") {
    use_last_allocator_lookup_position = false;
  } else {
    // Apply "auto" policy for everything else.
    // Which means reusing last lookup position for hdds.
    use_last_allocator_lookup_position = _use_rotational_settings();
  }
  dout(5) << __func__
          << " use_last_lookup_position " << use_last_allocator_lookup_position
          << dendl;
}

// 载入缓存总量与分配比例，保留扣除元数据和数据库预算后的数据份额。
int BlueStore::_set_cache_sizes()
{
  ceph_assert(bdev);
  cache_autotune = cct->_conf.get_val<bool>("bluestore_cache_autotune");
  cache_autotune_interval =
      cct->_conf.get_val<double>("bluestore_cache_autotune_interval");
  cache_age_bin_interval =
      cct->_conf.get_val<double>("bluestore_cache_age_bin_interval");
  cache_data_shard_weighted =
      cct->_conf.get_val<bool>("bluestore_cache_data_shard_weighted");
  // 分别解析各类缓存的年龄区间，后台线程会据此轮转访问历史。
  auto _set_bin = [&](std::string conf_name, std::vector<uint64_t>* intervals)
  {
    std::string intervals_str = cct->_conf.get_val<std::string>(conf_name);
    std::istringstream interval_stream(intervals_str);
    std::copy(
      std::istream_iterator<uint64_t>(interval_stream),
      std::istream_iterator<uint64_t>(),
      std::back_inserter(*intervals));
  };
  _set_bin("bluestore_cache_age_bins_kv", &kv_bins);
  _set_bin("bluestore_cache_age_bins_kv_onode", &kv_onode_bins);
  _set_bin("bluestore_cache_age_bins_meta", &meta_bins);
  _set_bin("bluestore_cache_age_bins_data", &data_bins);

  osd_memory_target = cct->_conf.get_val<Option::size_t>("osd_memory_target");
  osd_memory_base = cct->_conf.get_val<Option::size_t>("osd_memory_base");
  osd_memory_expected_fragmentation =
      cct->_conf.get_val<double>("osd_memory_expected_fragmentation");
  osd_memory_cache_min = cct->_conf.get_val<Option::size_t>("osd_memory_cache_min");
  osd_memory_cache_resize_interval = 
      cct->_conf.get_val<double>("osd_memory_cache_resize_interval");

  // 总预算未显式指定时根据介质类型选择默认字节数。
  if (cct->_conf->bluestore_cache_size) {
    cache_size = cct->_conf->bluestore_cache_size;
  } else {
    // choose global cache size based on backend type
    if (_use_rotational_settings()) {
      cache_size = cct->_conf->bluestore_cache_size_hdd;
    } else {
      cache_size = cct->_conf->bluestore_cache_size_ssd;
    }
  }

  cache_meta_ratio = cct->_conf.get_val<double>("bluestore_cache_meta_ratio");
  // 各类比例必须在零到一之间，越界会导致设备初始化失败。
  if (cache_meta_ratio < 0 || cache_meta_ratio > 1.0) {
    derr << __func__ << " bluestore_cache_meta_ratio (" << cache_meta_ratio
         << ") must be in range [0,1.0]" << dendl;
    return -EINVAL;
  }

  cache_kv_ratio = cct->_conf.get_val<double>("bluestore_cache_kv_ratio");
  if (cache_kv_ratio < 0 || cache_kv_ratio > 1.0) {
    derr << __func__ << " bluestore_cache_kv_ratio (" << cache_kv_ratio
         << ") must be in range [0,1.0]" << dendl;
    return -EINVAL;
  }

  cache_kv_onode_ratio = cct->_conf.get_val<double>("bluestore_cache_kv_onode_ratio");
  if (cache_kv_onode_ratio < 0 || cache_kv_onode_ratio > 1.0) {
    derr << __func__ << " bluestore_cache_kv_onode_ratio (" << cache_kv_onode_ratio
         << ") must be in range [0,1.0]" << dendl;
    return -EINVAL;
  }

  // 即使单项合法，总和超过全部预算也要拒绝。
  if (cache_meta_ratio + cache_kv_ratio + cache_kv_onode_ratio > 1.0) {
    derr << __func__ << " bluestore_cache_meta_ratio (" << cache_meta_ratio
         << ") + bluestore_cache_kv_ratio (" << cache_kv_ratio
         << ") + bluestore_cache_kv_onode_ratio (" << cache_kv_onode_ratio
         << ") = " << cache_meta_ratio + cache_kv_ratio + cache_kv_onode_ratio << "; must be <= 1.0"
         << dendl;
    return -EINVAL;
  }

  // 剩余额度供对象数据使用，浮点舍入产生的负尾差按零处理。
  cache_data_ratio = (double)1.0 - 
                     (double)cache_meta_ratio - 
                     (double)cache_kv_ratio - 
                     (double)cache_kv_onode_ratio;
  if (cache_data_ratio < 0) {
    // deal with floating point imprecision
    cache_data_ratio = 0;
  }
    
  dout(1) << __func__ << " cache_size " << cache_size
          << " meta " << cache_meta_ratio
	  << " kv " << cache_kv_ratio
	  << " kv_onode " << cache_kv_onode_ratio
	  << " data " << cache_data_ratio
	  << dendl;
  return 0;
}

int BlueStore::write_meta(const std::string& key, const std::string& value)
{
  if (!bdev || !bdev->supported_bdev_label()) {
    // skip bdev label section if not supported
    return ObjectStore::write_meta(key, value);
  }
  string p = path + "/block";
  if (bdev_label_valid_locations.empty()) {
    _read_multi_bdev_label(cct, bdev, p, fsid, &bdev_label, &bdev_label_valid_locations,
      &bdev_label_multi, &bdev_label_epoch);
  }
  if (!bdev_label_valid_locations.empty()) {
    bdev_label.meta[key] = value;
    if (bdev_label_multi) {
      bdev_label_epoch++;
      bdev_label.meta["epoch"] = std::to_string(bdev_label_epoch);
    }
    int r = _write_bdev_label(cct, bdev, p, bdev_label, bdev_label_valid_locations);
    ceph_assert(r == 0);
  }
  return ObjectStore::write_meta(key, value);
}

int BlueStore::read_meta(const std::string& key, std::string *value)
{
  BlockDevice* local_bdev = bdev;
  auto close_bdev = make_scope_guard([&] {
    if (!bdev && local_bdev) {
      local_bdev->close();
      delete local_bdev;
    }
  });
  if (!local_bdev) {
    string p = path + "/block";
    local_bdev = BlockDevice::create(cct, p, nullptr, nullptr, nullptr, nullptr);
    int r = local_bdev->open(p);
    if (r < 0) {
      delete local_bdev;
      local_bdev = nullptr;
    }
  }
  if (!local_bdev || !local_bdev->supported_bdev_label()) {
    // skip bdev label section if not supported
    return ObjectStore::read_meta(key, value);
  }
  string p = path + "/block";
  if (bdev_label_valid_locations.empty()) {
    _read_multi_bdev_label(cct, local_bdev, p, fsid, &bdev_label, &bdev_label_valid_locations,
      &bdev_label_multi, &bdev_label_epoch);
  }
  if (!bdev_label_valid_locations.empty()) {
    auto i = bdev_label.meta.find(key);
    if (i != bdev_label.meta.end()) {
      *value = i->second;
      return 0;
    }
  }
  return ObjectStore::read_meta(key, value);
}


// Reads configuration.
// Validates values.
//
// In future this should be the only place that reads meta,
// except initialization of components, like BlueFS, FreeListManager
//
// NOTE: Any configuration settings that affect data layout on disk
//       must be persisted to meta.
int BlueStore::read_meta_conf_check_env()
{
  int r = 0;
  std::string esb;
  r = read_meta("elastic_shared_blobs",&esb);
  if (r == 0) {
    if (esb != "1" && esb != "0") {
      derr << __func__ << " wrong meta.elastic_shared_blobs=" << esb << dendl;
      r = -EIO;
    } else {
      elastic_shared_blobs = esb == "1";
    }
  } else {
    if (r == -ENOENT) {
      dout(1) << __func__ << " meta.elastic_shared_blobs not set, using legacy mode" << dendl;
      elastic_shared_blobs = false;
      r = 0;
    }
  }
  return r;
}


void BlueStore::_init_logger()
{
  PerfCountersBuilder b(cct, "bluestore",
                        l_bluestore_first, l_bluestore_last);

  // space utilization stats
  //****************************************
  b.add_u64(l_bluestore_allocated, "allocated",
	    "Sum for allocated bytes",
	    "al_b",
	    PerfCountersBuilder::PRIO_CRITICAL,
	    unit_t(UNIT_BYTES));
  b.add_u64(l_bluestore_stored, "stored",
	    "Sum for stored bytes",
	    "st_b",
	    PerfCountersBuilder::PRIO_CRITICAL,
	    unit_t(UNIT_BYTES));
  b.add_u64(l_bluestore_omap, "omap_bytes",
	    "Sum of bytes in OMAPs",
	    "omap",
	    PerfCountersBuilder::PRIO_INTERESTING,
	    unit_t(UNIT_BYTES));
  b.add_u64(l_bluestore_fragmentation, "fragmentation_micros",
            "How fragmented bluestore free space is (free extents / max possible number of free extents) * 1000",
	    "fbss",
	    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64(l_bluestore_alloc_unit, "alloc_unit",
	    "allocation unit size in bytes",
	    "au_b",
	    PerfCountersBuilder::PRIO_CRITICAL,
	    unit_t(UNIT_BYTES));
  //****************************************

  // Update op processing state latencies
  //****************************************
  b.add_time_avg(l_bluestore_state_prepare_lat, "state_prepare_lat",
		 "Average prepare state latency",
		 "sprl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_state_aio_wait_lat, "state_aio_wait_lat",
		 "Average aio_wait state latency",
		 "sawl", PerfCountersBuilder::PRIO_INTERESTING);
  b.add_time_avg(l_bluestore_state_io_done_lat, "state_io_done_lat",
		 "Average io_done state latency",
		 "sidl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_state_kv_queued_lat, "state_kv_queued_lat",
		"Average kv_queued state latency",
		"skql", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_state_kv_committing_lat, "state_kv_commiting_lat",
		 "Average kv_commiting state latency",
		 "skcl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_state_kv_done_lat, "state_kv_done_lat",
		 "Average kv_done state latency",
		 "skdl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_state_finishing_lat, "state_finishing_lat",
		 "Average finishing state latency",
		 "sfnl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_state_done_lat, "state_done_lat",
		 "Average done state latency",
		 "sdnl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_state_deferred_queued_lat, "state_deferred_queued_lat",
		 "Average deferred_queued state latency",
		 "sdql", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_state_deferred_aio_wait_lat, "state_deferred_aio_wait_lat",
		 "Average aio_wait state latency",
		 "sdal", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_state_deferred_cleanup_lat, "state_deferred_cleanup_lat",
		 "Average cleanup state latency",
		 "sdcl", PerfCountersBuilder::PRIO_USEFUL);
  //****************************************

  // Update Transaction stats
  //****************************************
  b.add_time_avg(l_bluestore_throttle_lat, "txc_throttle_lat",
		 "Average submit throttle latency",
		 "th_l", PerfCountersBuilder::PRIO_CRITICAL);
  b.add_time_avg(l_bluestore_submit_lat, "txc_submit_lat",
		 "Average submit latency",
		 "s_l", PerfCountersBuilder::PRIO_CRITICAL);
  b.add_time_avg(l_bluestore_commit_lat, "txc_commit_lat",
		 "Average commit latency",
		 "c_l", PerfCountersBuilder::PRIO_CRITICAL);
  b.add_u64_counter(l_bluestore_txc, "txc_count", "Transactions committed");
  //****************************************

  // Read op stats
  //****************************************
  b.add_time_avg(l_bluestore_read_onode_meta_lat, "read_onode_meta_lat",
		 "Average read onode metadata latency",
		 "roml", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_read_wait_aio_lat, "read_wait_aio_lat",
		 "Average read I/O waiting latency",
		 "rwal", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_csum_lat, "csum_lat",
		 "Average checksum latency",
		 "csml", PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluestore_read_eio, "read_eio",
                    "Read EIO errors propagated to high level callers");
  b.add_u64_counter(l_bluestore_reads_with_retries, "reads_with_retries",
                    "Read operations that required at least one retry due to failed checksum validation",
		    "rd_r", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_read_lat, "read_lat",
		 "Average read latency",
		 "r_l", PerfCountersBuilder::PRIO_CRITICAL);
  //****************************************

  // kv_thread latencies
  //****************************************
  b.add_time_avg(l_bluestore_kv_flush_lat, "kv_flush_lat",
		 "Average kv_thread flush latency",
		 "kfsl", PerfCountersBuilder::PRIO_INTERESTING);
  b.add_time_avg(l_bluestore_kv_commit_lat, "kv_commit_lat",
		 "Average kv_thread commit latency",
		 "kcol", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_kv_sync_lat, "kv_sync_lat",
		 "Average kv_sync thread latency",
		 "kscl", PerfCountersBuilder::PRIO_INTERESTING);
  b.add_time_avg(l_bluestore_kv_final_lat, "kv_final_lat",
		 "Average kv_finalize thread latency",
		 "kfll", PerfCountersBuilder::PRIO_INTERESTING);
  //****************************************

  // write op stats
  //****************************************
  b.add_time_avg(l_bluestore_write_lat, "write_lat",
	    "write_op average execution time",
	    "aw", PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluestore_write_big, "write_big",
		    "Large aligned writes into fresh blobs");
  b.add_u64_counter(l_bluestore_write_big_bytes, "write_big_bytes",
		    "Large aligned writes into fresh blobs (bytes)",
		    NULL,
		    PerfCountersBuilder::PRIO_DEBUGONLY,
		    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluestore_write_big_blobs, "write_big_blobs",
		    "Large aligned writes into fresh blobs (blobs)");
  b.add_u64_counter(l_bluestore_write_big_deferred,
		    "write_big_deferred",
		    "Big overwrites using deferred");

  b.add_u64_counter(l_bluestore_write_small, "write_small",
		    "Small writes into existing or sparse small blobs");
  b.add_u64_counter(l_bluestore_write_small_bytes, "write_small_bytes",
		    "Small writes into existing or sparse small blobs (bytes)",
		    NULL,
		    PerfCountersBuilder::PRIO_DEBUGONLY,
		    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluestore_write_small_unused,
		    "write_small_unused",
		    "Small writes into unused portion of existing blob");
  b.add_u64_counter(l_bluestore_write_small_pre_read,
		    "write_small_pre_read",
		    "Small writes that required we read some data (possibly "
		    "cached) to fill out the block");

  b.add_u64_counter(l_bluestore_write_pad_bytes, "write_pad_bytes",
		    "Sum for write-op padded bytes",
		    NULL,
		    PerfCountersBuilder::PRIO_DEBUGONLY,
		    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluestore_write_penalty_read_ops, "write_penalty_read_ops",
		    "Sum for write penalty read ops");
  b.add_u64_counter(l_bluestore_write_new, "write_new",
		    "Write into new blob");

  b.add_u64_counter(l_bluestore_issued_deferred_writes,
		    "issued_deferred_writes",
		    "Total deferred writes issued");
  b.add_u64_counter(l_bluestore_issued_deferred_write_bytes,
		    "issued_deferred_write_bytes",
		    "Total bytes in issued deferred writes",
		    NULL,
		    PerfCountersBuilder::PRIO_DEBUGONLY,
		    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluestore_submitted_deferred_writes,
		    "submitted_deferred_writes",
		    "Total deferred writes submitted to disk");
  b.add_u64_counter(l_bluestore_submitted_deferred_write_bytes,
		    "submitted_deferred_write_bytes",
		    "Total bytes submitted to disk by deferred writes",
		    NULL,
		    PerfCountersBuilder::PRIO_DEBUGONLY,
		    unit_t(UNIT_BYTES));

  b.add_u64_counter(l_bluestore_write_big_skipped_blobs,
      "write_big_skipped_blobs",
      "Large aligned writes into fresh blobs skipped due to zero detection (blobs)");
  b.add_u64_counter(l_bluestore_write_big_skipped_bytes,
      "write_big_skipped_bytes",
      "Large aligned writes into fresh blobs skipped due to zero detection (bytes)");
  b.add_u64_counter(l_bluestore_write_small_skipped,
      "write_small_skipped",
      "Small writes into existing or sparse small blobs skipped due to zero detection");
  b.add_u64_counter(l_bluestore_write_small_skipped_bytes,
      "write_small_skipped_bytes",
      "Small writes into existing or sparse small blobs skipped due to zero detection (bytes)");

  b.add_time_avg(l_bluestore_buffer_miss_lat, "buffer_miss_lat", "Avg data cache miss disk latency"); //bluestore data buffer

  

  b.add_time_avg(l_bluestore_onode_miss_lat, "onode_miss_lat",
      "Average onode miss latency",
      "ro_l");

  b.add_time_avg(l_bluestore_onode_shard_miss_lat,
               "onode_shard_miss_lat",
               "Average onode shard miss latency"); 
  //****************************************

  // compressions stats
  //****************************************
  b.add_u64(l_bluestore_compressed, "compressed",
	    "Sum for stored compressed bytes",
	    "c", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64(l_bluestore_compressed_allocated, "compressed_allocated",
	    "Sum for bytes allocated for compressed data",
	    "c_a", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64(l_bluestore_compressed_original, "compressed_original",
	    "Sum for original bytes that were compressed",
	    "c_o", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_time_avg(l_bluestore_compress_lat, "compress_lat",
	    "Average compress latency",
	    "_cpl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_decompress_lat, "decompress_lat",
	    "Average decompress latency",
	    "dcpl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluestore_compress_success_count, "compress_success_count",
	    "Sum for beneficial compress ops");
  b.add_u64_counter(l_bluestore_compress_rejected_count, "compress_rejected_count",
	    "Sum for compress ops rejected due to low net gain of space");
  //****************************************

  // onode cache stats
  //****************************************
  b.add_u64(l_bluestore_onodes, "onodes",
	    "Number of onodes in cache");
  b.add_u64(l_bluestore_pinned_onodes, "onodes_pinned",
            "Number of pinned onodes in cache");
  b.add_u64_counter(l_bluestore_onode_hits, "onode_hits",
		    "Count of onode cache lookup hits",
		    "o_ht", PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluestore_onode_misses, "onode_misses",
		    "Count of onode cache lookup misses",
		    "o_ms", PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluestore_onode_shard_hits, "onode_shard_hits",
		    "Count of onode shard cache lookups hits");
  b.add_u64_counter(l_bluestore_onode_shard_misses,
		    "onode_shard_misses",
		    "Count of onode shard cache lookups misses");
  b.add_u64(l_bluestore_extents, "onode_extents",
	    "Number of extents in cache");
  b.add_u64(l_bluestore_blobs, "onode_blobs",
	    "Number of blobs in cache");
  b.add_u64(l_bluestore_spanning_blobs, "onode_spanning_blobs",
            "Number of spanning blobs in loaded onodes");
  //****************************************

  // buffer cache stats
  //****************************************
  b.add_u64(l_bluestore_buffers, "buffers",
	    "Number of buffers in cache");
  b.add_u64(l_bluestore_buffer_bytes, "buffer_bytes",
	    "Number of buffer bytes in cache",
	     NULL,
	     PerfCountersBuilder::PRIO_DEBUGONLY,
	     unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluestore_buffer_hit_bytes, "buffer_hit_bytes",
	    "Sum for bytes of read hit in the cache",
	    NULL,
	    PerfCountersBuilder::PRIO_DEBUGONLY,
	    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluestore_buffer_miss_bytes, "buffer_miss_bytes",
     "Sum for bytes of read missed in the cache",
     NULL,
     PerfCountersBuilder::PRIO_DEBUGONLY,
     unit_t(UNIT_BYTES));
  //****************************************

  // internal stats
  //****************************************
  b.add_u64_counter(l_bluestore_onode_reshard, "onode_reshard",
		    "Onode extent map reshard events");
  b.add_u64_counter(l_bluestore_blob_split, "blob_split",
		    "Sum for blob splitting due to resharding");
  b.add_u64_counter(l_bluestore_extent_compress, "extent_compress",
		    "Sum for extents that have been removed due to compression");
  b.add_u64_counter(l_bluestore_gc_merged, "gc_merged",
		    "Sum for extents that have been merged due to garbage "
		    "collection");
  //****************************************
  // misc
  //****************************************
  b.add_u64_counter(l_bluestore_omap_iterator_count, "omap_iterator_count",
    "Open omap iterators count");
  b.add_u64_counter(l_bluestore_omap_setheader_count, "omap_setheader_count",
    "amount of omap setheader calls");
  b.add_u64_counter(l_bluestore_omap_setheader_bytes, "omap_setheader_bytes",
    "amount of bytes set by omap setheader calls");
  b.add_u64_counter(l_bluestore_omap_setkeys_count, "omap_setkeys_count",
    "amount of omap setkeys calls");
  b.add_u64_counter(l_bluestore_omap_setkeys_records, "omap_setkeys_records",
    "amount of keys set by omap setkeys calls");
  b.add_u64_counter(l_bluestore_omap_setkeys_bytes, "omap_setkeys_bytes",
    "amount of bytes set by omap setkeys calls");
  b.add_u64_counter(l_bluestore_omap_rmkeys_count, "omap_rmkeys_count",
    "amount of omap keys removed via rmkeys");
  b.add_u64_counter(l_bluestore_omap_rmkey_ranges_count, "omap_rmkey_range_count",
    "amount of omap key ranges removed via rmkeys");

  //****************************************
  // other client ops latencies
  //****************************************
  b.add_time_avg(l_bluestore_omap_upper_bound_lat, "omap_upper_bound_lat",
    "Average omap iterator upper_bound call latency",
    "oubl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_omap_lower_bound_lat, "omap_lower_bound_lat",
    "Average omap iterator lower_bound call latency",
    "olbl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_omap_next_lat, "omap_next_lat",
    "Average omap iterator next call latency",
    "onxl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_omap_get_keys_lat, "omap_get_keys_lat",
    "Average omap get_keys call latency",
    "ogkl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_omap_get_values_lat, "omap_get_values_lat",
    "Average omap get_values call latency",
    "ogvl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_omap_clear_lat, "omap_clear_lat",
    "Average omap clear call latency");
  b.add_time_avg(l_bluestore_clist_lat, "clist_lat",
    "Average collection listing latency",
    "cl_l", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_remove_lat, "remove_lat",
    "Average removal latency",
    "rm_l", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_truncate_lat, "truncate_lat",
    "Average truncate latency",
    "tr_l", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_exists_lat, "exists_lat",
    "Average exists call latency",
    "exst", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_stat_lat, "stat_lat",
    "Average stat call latency",
    "stat", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_getattr_lat, "getattr_lat",
    "Average getattr/getattrs call latency",
    "gatr", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_fiemap_lat, "fiemap_lat",
    "Average fiemap call latency",
    "fmap", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_omap_get_lat, "omap_get_lat",
    "Average omap read (omap_get/omap_get_header/omap_check_keys) latency",
    "omgt", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_clone_lat, "clone_lat",
    "Average clone/clone_range operation latency",
    "clon", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_change_attr_lat, "chgattr_lat",
    "Average setattr/setattrs/rmattr/rmattrs latency",
    "chg", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_touch_lat, "touch_lat",
    "Average touch latency",
    "tuch", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_zero_lat, "zero_lat",
    "Average zero latency",
    "zero", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_omap_set_lat, "omap_set_lat",
    "Average omap write (setkeys/setheader/rmkeys/rmkey_range) latency",
    "omst", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_rename_lat, "rename_lat",
    "Average rename latency",
    "rnam", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_collection_lat, "collection_lat",
    "Average collection metadata query latency (list/exists/bits)",
    "coll", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_other_ops_lat, "other_ops_lat",
    "Average latency of other/rare write ops (set_alloc_hint, set_collection_opts, collection create)",
    "otho", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_split_collection_lat, "split_collection_lat",
    "Average split_collection latency",
    "spcl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_merge_collection_lat, "merge_collection_lat",
    "Average merge_collection latency",
    "mgcl", PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_remove_collection_lat, "remove_collection_lat",
    "Average remove_collection latency",
    "rmcl", PerfCountersBuilder::PRIO_USEFUL);
  //****************************************

  // slow op count
  //****************************************
  b.add_u64_counter(l_bluestore_slow_aio_wait_count,
    "slow_aio_wait_count",
    "Slow op count for aio wait",
    "sawc",
    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluestore_slow_committed_kv_count,
    "slow_committed_kv_count",
    "Slow op count for committed kv",
    "sckc",
    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluestore_slow_read_onode_meta_count,
    "slow_read_onode_meta_count",
    "Slow op count for read onode meta",
    "sroc",
    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluestore_slow_read_wait_aio_count,
    "slow_read_wait_aio_count",
    "Slow op count for read wait aio",
    "srwc",
    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluestore_slow_op_normal_count,
    "slow_op_normal_count",
    "Slow Normal op count in BlueStore",
    "snoc",
    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluestore_slow_op_scrub_count,
    "slow_op_scrub_count",
    "Slow Scrub op count in BlueStore",
    "ssoc",
    PerfCountersBuilder::PRIO_USEFUL);

  // Resulting size axis configuration for op histograms, values are in bytes
  PerfHistogramCommon::axis_config_d alloc_hist_x_axis_config{
    "Given size (bytes)",
    PerfHistogramCommon::SCALE_LOG2, ///< Request size in logarithmic scale
    0,                               ///< Start at 0
    4096,                            ///< Quantization unit
    13,                               ///< Enough to cover 4+M requests
  };
  // Req size axis configuration for op histograms, values are in bytes
  PerfHistogramCommon::axis_config_d alloc_hist_y_axis_config{
    "Request size (bytes)",
    PerfHistogramCommon::SCALE_LOG2, ///< Request size in logarithmic scale
    0,                               ///< Start at 0
    4096,                            ///< Quantization unit
    13,                               ///< Enough to cover 4+M requests
  };
  b.add_u64_counter_histogram(
    l_bluestore_allocate_hist, "allocate_histogram",
    alloc_hist_x_axis_config, alloc_hist_y_axis_config,
    "Histogram of requested block allocations vs. given ones");
  b.add_time_avg(l_bluestore_allocator_lat, "allocator_lat",
    "Average bluestore allocator latency",
    "bsal",
    PerfCountersBuilder::PRIO_USEFUL);

  // Fragmentation Tracking counters
  //****************************************
  b.add_time_avg(l_bluestore_runtime_frag_lat,
    "runtime_frag_lat",
    "Latency of runtime fragmentation measurement",
    "rfl",
    PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluestore_static_frag_lat,
    "static_frag_lat",
    "Latency of static fragmentation measurement during scrub",
    "sfl",
    PerfCountersBuilder::PRIO_USEFUL);

  logger = b.create_perf_counters();
  cct->get_perfcounters_collection()->add(logger);
}

int BlueStore::_reload_logger()
{
  struct store_statfs_t store_statfs;
  int r = statfs(&store_statfs);
  if (r >= 0) {
    logger->set(l_bluestore_allocated, store_statfs.allocated);
    logger->set(l_bluestore_stored, store_statfs.data_stored);
    logger->set(l_bluestore_compressed, store_statfs.data_compressed);
    logger->set(l_bluestore_compressed_allocated, store_statfs.data_compressed_allocated);
    logger->set(l_bluestore_compressed_original, store_statfs.data_compressed_original);
  }
  return r;
}

void BlueStore::_shutdown_logger()
{
  cct->get_perfcounters_collection()->remove(logger);
  delete logger;
}

int BlueStore::get_block_device_fsid(CephContext* cct, const string& path,
				     uuid_d *fsid)
{
  bluestore_bdev_label_t label;
  string bdev_path = path + "/block";
  unique_ptr<BlockDevice> bdev(BlockDevice::create(cct, bdev_path, nullptr, nullptr, nullptr, nullptr));
  int r = bdev->open(bdev_path);
  if (r == 0) {
    r = _read_multi_bdev_label(cct, bdev.get(), bdev_path, uuid_d(), &label);
  }
  if (r == 0) {
    *fsid = label.osd_uuid;
  }
  bdev->close();
  return r;
}

int BlueStore::_open_path()
{
  // sanity check(s)
  ceph_assert(path_fd < 0);
  path_fd = TEMP_FAILURE_RETRY(::open(path.c_str(), O_DIRECTORY|O_CLOEXEC));
  if (path_fd < 0) {
    int r = -errno;
    derr << __func__ << " unable to open " << path << ": " << cpp_strerror(r)
	 << dendl;
    return r;
  }
  return 0;
}

void BlueStore::_close_path()
{
  VOID_TEMP_FAILURE_RETRY(::close(path_fd));
  path_fd = -1;
}

int BlueStore::_write_bdev_label(
  CephContext *cct,
  BlockDevice* bdev,
  const string &path,
  bluestore_bdev_label_t label,
  std::vector<uint64_t> locations)
{
  dout(10) << __func__ << " path " << path << " label " << label
    << " locations " << locations << dendl;
  bufferlist bl;
  encode(label, bl);
  uint32_t crc = bl.crc32c(-1);
  encode(crc, bl);
  ceph_assert(bl.length() <= BDEV_LABEL_BLOCK_SIZE);
  bufferptr z(BDEV_LABEL_BLOCK_SIZE - bl.length());
  z.zero();
  bl.append(std::move(z));

  bl.rebuild_aligned_size_and_memory(BDEV_LABEL_BLOCK_SIZE, BDEV_LABEL_BLOCK_SIZE, IOV_MAX);
  int r = 0;
  ceph_assert(locations.size() > 0);
  uint64_t dev_size = bdev->get_size();
  int failed_r = 0;
  bool wrote_at_least_one = false;
  for (uint64_t position : locations) {
    if (position + BDEV_LABEL_BLOCK_SIZE <= dev_size) {
      r = bdev->write(position, bl, false);
      if (r == 0) {
        wrote_at_least_one = true;
      } else {
        derr << __func__ << " failed to write to " << path
          << " at location 0x" << std::hex << position << std::dec
          << ": " << cpp_strerror(r) << dendl;
        failed_r = r;
      }
    }
  }
  if (!wrote_at_least_one) {
    derr << __func__ << " failed to write to any of bdev locations" << dendl;
    r = failed_r;
    goto out;
  }
  r = bdev->flush();
  if (r < 0) {
    derr << __func__ << " failed to fsync " << path
      << ": " << cpp_strerror(r) << dendl;
  }
out:
  return r;
}
/*
  Reads bdev label at specific position.

  Returns:
  0 - label read successful
  1 - position outside device
  <0 - error
*/
int BlueStore::_read_bdev_label(
  CephContext* cct,
  BlockDevice* bdev,
  const std::string &path,
  bluestore_bdev_label_t *label,
  uint64_t disk_position)
{
  dout(10) << __func__ << " position=0x" << std::hex << disk_position << std::dec << dendl;
  ceph_assert(bdev);
  bufferlist bl;
  unique_ptr<char[]> buf(new char[BDEV_LABEL_BLOCK_SIZE]);
  uint64_t dev_size = bdev->get_size();
  if (dev_size < disk_position + BDEV_LABEL_BLOCK_SIZE) {
    dout(10) << __func__ << " position=0x" << std::hex << disk_position
      << " dev size=0x" << dev_size << std::dec << dendl;
    return 1;
  }
  int r = bdev->read_random(disk_position, BDEV_LABEL_BLOCK_SIZE, buf.get(), false);
  if (r < 0) {
    derr << __func__ << " failed to read from " << path
         << " at 0x" << std::hex << disk_position << std::dec
         <<": " << cpp_strerror(r) << dendl;
    return -EIO;
  }

  bl.append(buf.get(), BDEV_LABEL_BLOCK_SIZE);
  uint32_t crc, expected_crc;
  auto p = bl.cbegin();
  try {
    decode(*label, p);
    bufferlist t;
    t.substr_of(bl, 0, p.get_off());
    crc = t.crc32c(-1);
    decode(expected_crc, p);
  }
  catch (ceph::buffer::error& e) {
    // We can still get here in non-erroneous scenarios,
    // hence do not log that as an error
    dout(0) << __func__ << " " << path.c_str() << " data at 0x" << std::hex << disk_position
      << std::dec << ", " << "unable to decode label "
      << dendl;
    return -ENOENT;
  }
  if (crc != expected_crc) {
    // We can still get here in non-erroneousscenarios,
    // hence do not log that as an error
    dout(0) << __func__ << " bad crc on label, expected " << expected_crc
	    << " != actual " << crc << dendl;
    return -EIO;
  }
  dout(10) << __func__ << " got " << *label << dendl;
  return 0;
}

/**
  Reads device label.
  fsid            - Fsid to look for. If zero, accept any.
  *out_label      - Filled if reading of label is considered successful.
  *out_valid_positions - List of locations that contained valid labels.
  *out_is_multi  -  Whether the label is regular or multi label with epoch.
  *out_epoch     -  Epoch of label.

  Returns:
  0    When all label are read
  1    When some, but not all labels are read
  -ENOENT Otherwise
*/
int BlueStore::_read_multi_bdev_label(
  CephContext* cct,
  BlockDevice* bdev,
  const string& path,
  uuid_d fsid,
  bluestore_bdev_label_t *out_label,
  std::vector<uint64_t>* out_valid_positions,
  bool* out_is_multi,
  int64_t* out_epoch)
{
  dout(10) << __func__ << dendl;
  ceph_assert(bdev);
  ceph_assert(out_label);
  // go and try read all possible bdev labels.
  // if only first bdev label is correct, it must not have "multi=yes" key.
  bool any_fsid = cct->_conf->bluestore_debug_permit_any_bdev_label;
  int64_t epoch = -1;
  bool all_labels_valid = true;
  for (uint64_t position : bdev_label_positions) {
    bluestore_bdev_label_t label;
    int r = _read_bdev_label(cct, bdev, path, &label, position);
    if (r == 0 && (fsid.is_zero() || label.osd_uuid == fsid || any_fsid)) {
      auto i = label.meta.find("multi");
      bool is_multi = i != label.meta.end() && i->second == "yes";
      if (position == BDEV_FIRST_LABEL_POSITION && !is_multi) {
        // we have a single-label case
        *out_label = label;
        if (out_is_multi) {
          *out_is_multi = false;
        }
        if(out_valid_positions) {
          out_valid_positions->push_back(position);
        }
        goto done;
      }
      if (!is_multi) {
        // for not base bdev position, it has to be cloned to be considered
        continue;
      }
      //from now on, only accept same fsid, unless overriden by config
      fsid = label.osd_uuid;
      i = label.meta.find("epoch");
      if (i != label.meta.end()) {
        int64_t v = atoll(i->second.c_str());
        if (v > epoch) {
          epoch = v;
          *out_label = label;
          if(out_valid_positions) {
            // clear out old versions
            out_valid_positions->clear();
          }
        } else if (v < epoch) {
          derr << __func__ << " label at 0x" << std::hex << position << std::dec
               << " has outdated epoch=" << v << " current=" << epoch << dendl;
        }
        if(v == epoch && out_valid_positions) {
          out_valid_positions->push_back(position);
        }
      } else {
        derr << __func__ << " label at 0x" << std::hex << position << std::dec
             << " is multi=yes but no epoch" << dendl;
      }
    } else if (r == 0) {
      derr << __func__ << " label at 0x" << std::hex << position << std::dec
        << " correct, but osd_uuid=" << label.osd_uuid << " need=" << fsid << dendl;
      all_labels_valid = false;
    } else if (r == 1) {
      // tried to read but no disk
    } else {
      all_labels_valid = false;
    }
  }
  if (epoch != -1) {
    if (out_epoch) {
      *out_epoch = epoch;
    }
    if (out_is_multi) {
      *out_is_multi = true;
    }
  } else {
    // not even one label read properly
    derr << "No valid bdev label found" << dendl;
    return -ENOENT;
  }
  done:
  dout(10) << __func__ << " got " << *out_label
           << (all_labels_valid ? " all labels valid " : " some labels missing ")
           << dendl;
  return all_labels_valid ? 0 : 1;
}

void BlueStore::_main_bdev_label_try_reserve()
{
  // Try to mark bdev label locations as used.
  // This is possible if location is not allocated.
  // If location us used, remove it from list of places to write label.
  // We operate on BlueStore's main device allocator `alloc`.
  ceph_assert(alloc);
  ceph_assert(bdev);
  ceph_assert(bdev_label_multi == true);
  vector<uint64_t> candidate_positions;
  vector<uint64_t> accepted_positions;
  dout(20) << __func__ << " input " << bdev_label_valid_locations << dendl;
  uint64_t lsize = std::max(BDEV_LABEL_BLOCK_SIZE, min_alloc_size);
  for (uint64_t location : bdev_label_valid_locations) {
    if (location != BDEV_FIRST_LABEL_POSITION) {
      candidate_positions.push_back(location);
    }
  }
  auto look_for_bdev = [&](uint64_t free_location, uint64_t free_length) {
    for (size_t i = 0; i < candidate_positions.size();) {
      uint64_t location = candidate_positions[i];
      if (free_location <= location &&
          location + lsize <= free_location + free_length) {
        accepted_positions.push_back(location);
        candidate_positions.erase(candidate_positions.begin() + i);
      } else {
        ++i;
      }
    }
  };
  // Iterating over free is very inefficient.
  // We can do it here only because its only on init, otherwise it would be unacceptable.
  // Here we could use some API like: alloc->allocate_at().
  // When we create it, replace code.
  alloc->foreach(look_for_bdev);
  for (auto& location : accepted_positions) {
    alloc->init_rm_free(location, lsize);
  }

  for (size_t i = 0; i < candidate_positions.size(); i++) {
    uint64_t location = candidate_positions[i];
    derr << __func__ << " bdev label location 0x" << std::hex << location << std::dec
         << " occupied by BlueStore object or BlueFS file, disabling" << dendl;
    std::erase(bdev_label_valid_locations, candidate_positions[i]);
  }
  dout(20) << __func__ << " result " << bdev_label_valid_locations << dendl;
}

void BlueStore::_main_bdev_label_remove(Allocator* an_alloc)
{
  ceph_assert(bdev_label_multi == true);
  uint64_t lsize = std::max(BDEV_LABEL_BLOCK_SIZE, min_alloc_size);
  for (size_t location : bdev_label_valid_locations) {
    if (location != BDEV_FIRST_LABEL_POSITION)
      an_alloc->init_add_free(location, lsize);
  }
}

int BlueStore::_check_or_set_bdev_label(
  BlockDevice* bdev, const string& path,
  const string& desc, bool create)
{
  bluestore_bdev_label_t label;
  if (create) {
    label.osd_uuid = fsid;
    label.size = bdev->get_size();
    label.btime = ceph_clock_now();
    label.description = desc;
    int r = _write_bdev_label(cct, bdev, path, label, {BDEV_FIRST_LABEL_POSITION});
    if (r < 0)
      return r;
  } else {
    int r = _read_bdev_label(cct, bdev, path, &label, BDEV_FIRST_LABEL_POSITION);
    if (r < 0)
      return r;
    if (cct->_conf->bluestore_debug_permit_any_bdev_label) {
      dout(20) << __func__ << " bdev " << path << " fsid " << label.osd_uuid
	   << " and fsid " << fsid << " check bypassed" << dendl;
    } else if (label.osd_uuid != fsid) {
      derr << __func__ << " bdev " << path << " fsid " << label.osd_uuid
	   << " does not match our fsid " << fsid << dendl;
      return -EIO;
    }
  }
  return 0;
}

int BlueStore::_set_main_bdev_label()
{
  uint64_t size = bdev->get_size();
  bdev_label_valid_locations.clear();
  bluestore_bdev_label_t& label = bdev_label;
  label.osd_uuid = fsid;
  label.size = size;
  label.btime = ceph_clock_now();
  label.description = "main";
  if (cct->_conf.get_val<bool>("bluestore_bdev_label_multi")) {
    label.meta["multi"] = "yes";
    label.meta["epoch"] = "1";
    bdev_label_multi = true;
    bdev_label_epoch = 1;
    for (uint64_t position : bdev_label_positions) {
      if (position + BDEV_LABEL_BLOCK_SIZE <= size) {
        bdev_label_valid_locations.push_back(position);
      }
    }
  } else {
    bdev_label_valid_locations.push_back(BDEV_FIRST_LABEL_POSITION);
  }
  int r = _write_bdev_label(cct, bdev, path + "/block", label, bdev_label_valid_locations);
  if (r < 0)
    return r;
  return 0;
}

int BlueStore::_check_main_bdev_label()
{
  string block_path = path + "/block";
  int r = _read_multi_bdev_label(cct, bdev, block_path, fsid, &bdev_label,
    &bdev_label_valid_locations, &bdev_label_multi, &bdev_label_epoch);
  if (r < 0)
    return r;
  if (cct->_conf->bluestore_debug_permit_any_bdev_label) {
    dout(20) << __func__ << " bdev " << block_path << " fsid " << bdev_label.osd_uuid
      << " and fsid " << fsid << " check bypassed" << dendl;
  } else if (bdev_label.osd_uuid != fsid) {
    derr << __func__ << " bdev " << block_path << " fsid " << bdev_label.osd_uuid
      << " does not match our fsid " << fsid << dendl;
    return -EIO;
  }
  if (bluestore_bdev_label_require_all && r != 0) {
    // We are about to complain that some labels failed.
    // But in case if we expanded block device some labels will not be good.
    uint64_t lsize = std::max(BDEV_LABEL_BLOCK_SIZE, min_alloc_size);
    uint32_t valid_locations = 0;
    for (uint64_t loc : bdev_label_positions) {
      if (loc + lsize <= bdev_label.size) {
        ++valid_locations;
      }
    }
    if (valid_locations > bdev_label_valid_locations.size()) {
      derr << __func__ << " not all labels read properly, "
           << valid_locations << "!=" << bdev_label_valid_locations.size()
           << dendl;
      return -EIO;
    }
  }
  return 0;
}

int BlueStore::read_bdev_label_at_pos(
  CephContext* cct,
  const std::string &bdev_path,
  uint64_t disk_position,
  bluestore_bdev_label_t *label)
{
  unique_ptr<BlockDevice> bdev(BlockDevice::create(
    cct, bdev_path, nullptr, nullptr, nullptr, nullptr));
  if (!bdev) {
    return -EIO;
  }
  bdev->set_no_exclusive_lock();
  int r = bdev->open(bdev_path);
  if (r < 0)
    return r;
  r = _read_bdev_label(cct, bdev.get(), bdev_path, label, disk_position);
  bdev->close();
  return r;
}

int BlueStore::read_bdev_label(
  CephContext* cct,
  const std::string &path,
  bluestore_bdev_label_t* out_label,
  std::vector<uint64_t>* out_valid_positions,
  bool* out_is_multi,
  int64_t* out_epoch)
{
  unique_ptr<BlockDevice> bdev(BlockDevice::create(
    cct, path, nullptr, nullptr, nullptr, nullptr));
  if (!bdev) {
    return -EIO;
  }
  bdev->set_no_exclusive_lock();
  int r = bdev->open(path);
  if (r < 0)
    return r;
  uuid_d fsid;
  r = BlueStore::_read_multi_bdev_label(
    cct, bdev.get(), path, fsid, out_label, out_valid_positions, out_is_multi, out_epoch);
  bdev->close();
  return r;
}
int BlueStore::write_bdev_label(
  CephContext* cct, const std::string &path,
  const bluestore_bdev_label_t& label, uint64_t disk_position)
{
  unique_ptr<BlockDevice> bdev(BlockDevice::create(
    cct, path, nullptr, nullptr, nullptr, nullptr));
  int r = bdev->open(path);
  if (r < 0)
    return r;
  r = BlueStore::_write_bdev_label(
    cct, bdev.get(), path, label, {disk_position});
  bdev->close();
  return r;
}


// 设定物理分配上限、延迟写字节阈值和待发事务数量阈值。
void BlueStore::_set_alloc_sizes(void)
{
  max_alloc_size = cct->_conf->bluestore_max_alloc_size;

  // 显式值为零时按介质选择阈值，不能直接据此断定关闭了延迟写。
  if (cct->_conf->bluestore_prefer_deferred_size) {
    prefer_deferred_size = cct->_conf->bluestore_prefer_deferred_size;
  } else {
    if (_use_rotational_settings()) {
      prefer_deferred_size = cct->_conf->bluestore_prefer_deferred_size_hdd;
    } else {
      prefer_deferred_size = cct->_conf->bluestore_prefer_deferred_size_ssd;
    }
  }

  // 批次阈值按积压事务数量比较，与单次写入的字节阈值分开配置。
  if (cct->_conf->bluestore_deferred_batch_ops) {
    deferred_batch_ops = cct->_conf->bluestore_deferred_batch_ops;
  } else {
    if (_use_rotational_settings()) {
      deferred_batch_ops = cct->_conf->bluestore_deferred_batch_ops_hdd;
    } else {
      deferred_batch_ops = cct->_conf->bluestore_deferred_batch_ops_ssd;
    }
  }

  dout(10) << __func__ << " min_alloc_size 0x" << std::hex << min_alloc_size
	   << std::dec << " order " << (int)min_alloc_size_order
	   << " max_alloc_size 0x" << std::hex << max_alloc_size
	   << " prefer_deferred_size 0x" << prefer_deferred_size
	   << std::dec
	   << " deferred_batch_ops " << deferred_batch_ops
	   << dendl;
}

// 打开对象数据设备，并把写入完成与空间丢弃完成接到不同回调。
int BlueStore::_open_bdev(bool create)
{
  ceph_assert(bdev == NULL);
  string p = path + "/block";
  // 两类回调都以当前存储实例为私有参数，另一参数由具体请求提供。
  bdev = BlockDevice::create(cct, p, aio_cb, static_cast<void*>(this), discard_cb, static_cast<void*>(this), "bluestore");
  int r = 0;
  int plugin_preload_r = 0;
  if (cct->_conf->bluestore_use_ebd) {
    //load plugins
    plugin_preload_r = extblkdev::preload(cct);
    // do not complain yet. wait until we check "extblkdev" meta.
  }

  r = bdev->open(p);
  if (r < 0)
    goto fail;

  if (create &&
      cct->_conf.get_val<bool>("bluestore_discard_on_mkfs")) {
    interval_set<uint64_t> whole_device;
    dout(5) << __func__ << " trimming device:" << p << dendl;
    whole_device.insert(0, bdev->get_size());
    bdev->try_discard(whole_device, false, true);
    dout(5) << __func__ << " trimmed device:" << p << dendl;
  }

  if (!create && cct->_conf->bluestore_use_ebd) {
    // for regular bdev opens check if it was deployed with plugin
    ebd_health_alert.clear();
    string meta_plugin_id;
    r = read_meta("extblkdev", &meta_plugin_id);
    if (r == 0) {
      // plugin selection fixed to meta, plugins must be loaded
      if (plugin_preload_r != 0) {
        // we will complain twice - once generally about not loading plugins,
        // and later that specific plugin is not ready
        derr << "Failed preloading extblkdev plugins, error code: " << plugin_preload_r << dendl;
      }
      string bdev_plugin_id;
      r = bdev->detect_ebd(bdev_plugin_id);
      if (r != 0) {
        ebd_health_alert = "plugin '" + meta_plugin_id + "' not loaded";
        derr << __func__ << " plugin " << meta_plugin_id << " not loaded" << dendl;
      } else {
        if (meta_plugin_id != bdev_plugin_id) {
          ebd_health_alert = " plugin '" + meta_plugin_id + "' used on mkfs, "
            "but now uses plugin '" + bdev_plugin_id + "'";
          derr << __func__ << " plugin '" << meta_plugin_id << "' used on mkfs, "
            << "but now uses plugin '" << bdev_plugin_id << "'" << dendl;
        }
      }
    }
  }

  if (bdev->supported_bdev_label()) {
    if (create) {
      r = _set_main_bdev_label();
    } else {
      r = _check_main_bdev_label();
    }
    if (r < 0)
      goto fail_close;
  }

  // initialize global block parameters
  // 设备块大小决定补齐和校验的基础粒度，后续位运算要求它是二的幂。
  block_size = bdev->get_block_size();
  block_mask = ~(block_size - 1);
  block_size_order = std::countr_zero(block_size);
  ceph_assert(block_size == 1u << block_size_order);
  _set_max_defer_interval();
  // and set cache_size based on device type
  // 缓存预算校验失败时先关闭已打开的设备，再释放设备实例。
  r = _set_cache_sizes();
  if (r < 0) {
    goto fail_close;
  }
  // get block dev optimal io size
  optimal_io_size = bdev->get_optimal_io_size();

  return 0;

 fail_close:
  bdev->close();
 fail:
  // 打开失败与后续初始化失败共用销毁路径，清空指针后返回原错误。
  delete bdev;
  bdev = NULL;
  return r;
}

// 校验设备在扣除盘上保留区域后仍有可用空间。
void BlueStore::_validate_bdev()
{
  ceph_assert(bdev);
  uint64_t dev_size = bdev->get_size();
  ceph_assert(dev_size > _get_ondisk_reserved());
}

// 关闭底层设备后清除实例指针，避免后续配置刷新继续使用它。
void BlueStore::_close_bdev()
{
  ceph_assert(bdev);
  bdev->close();
  delete bdev;
  bdev = NULL;
}

int BlueStore::_open_fm(KeyValueDB::Transaction t,
                        bool read_only,
                        bool db_avail,
                        bool fm_restore)
{
  int r;

  dout(5) << __func__ << "::NCB::freelist_type=" << freelist_type << dendl;
  ceph_assert(fm == NULL);
  // fm_restore means we are transitioning from null-fm to bitmap-fm
  ceph_assert(!fm_restore || (freelist_type != "null"));
  // fm restore must pass in a valid transaction
  ceph_assert(!fm_restore || (t != nullptr));

  // when function is called in repair mode (to_repair=true) we skip db->open()/create()
  bool can_have_null_fm = !is_db_rotational() &&
                          !read_only &&
                          db_avail &&
                          cct->_conf->bluestore_allocation_from_file;

  // When allocation-info is stored in a single file we set freelist_type to "null"
  if (can_have_null_fm) {
    freelist_type = "null";
    need_to_destage_allocation_file = true;
  }
  fm = FreelistManager::create(cct, freelist_type, PREFIX_ALLOC);
  ceph_assert(fm);
  if (t) {
    // create mode. initialize freespace
    dout(20) << __func__ << " initializing freespace" << dendl;
    {
      bufferlist bl;
      bl.append(freelist_type);
      t->set(PREFIX_SUPER, "freelist_type", bl);
    }
    // being able to allocate in units less than bdev block size 
    // seems to be a bad idea.
    ceph_assert(cct->_conf->bdev_block_size <= min_alloc_size);

    uint64_t alloc_size = min_alloc_size;
    fm->create(bdev->get_size(), alloc_size, t);

    auto reserved = _get_ondisk_reserved();
    if (fm_restore) {
      // we need to allocate the full space in restore case
      // as later we will add free-space marked in the allocator file
      fm->allocate(0, bdev->get_size(), t);
    } else {
      // allocate bdev label + bluefs superblock reserved space.
      fm->allocate(BDEV_FIRST_LABEL_POSITION, reserved, t);
      // we do not mark other label positions
    }
    r = _write_out_fm_meta(0);
    ceph_assert(r == 0);
  } else {
    if (can_have_null_fm) {
      commit_to_null_manager();
    }
    r = fm->init(db, read_only,
      [&](const std::string& key, std::string* result) {
        return read_meta(key, result);
    });
    if (r < 0) {
      derr << __func__ << " failed: " << cpp_strerror(r) << dendl;
      delete fm;
      fm = NULL;
      return r;
    }
  }
  dout(1) << __func__ << " effective freelist_type = " << freelist_type << std::hex
          << ", freelist_alloc_size = 0x" << fm->get_alloc_size()
          << ", min_alloc_size = 0x" << min_alloc_size
          << std::dec << dendl;
  if (!fm->validate(min_alloc_size)) {
    derr << __func__ << " freelist validation failed, unable to proceed." << dendl;
    ceph_assert(false);
  }
  // if space size tracked by free list manager is that higher than actual
  // dev size one can hit out-of-space allocation which will result
  // in data loss and/or assertions
  // Probably user altered the device size somehow.
  // The only fix for now is to redeploy OSD.
  if (fm->get_size() >= bdev->get_size() + min_alloc_size) {
    ostringstream ss;
    ss << "slow device size mismatch detected, "
	<< " fm size(" << fm->get_size()
	<< ") > slow device size(" << bdev->get_size()
	<< "), Please stop using this OSD as it might cause data loss.";
    _set_disk_size_mismatch_alert(ss.str());
  }
  return 0;
}

void BlueStore::_close_fm()
{
  dout(10) << __func__ << dendl;
  ceph_assert(fm);
  fm->shutdown();
  delete fm;
  fm = NULL;
}

int BlueStore::_write_out_fm_meta(uint64_t target_size)
{
  int r = 0;
  string p = path + "/block";

  std::vector<std::pair<string, string>> fm_meta;
  fm->get_meta(target_size, &fm_meta);

  for (auto& m : fm_meta) {
    r = write_meta(m.first, m.second);
    ceph_assert(r == 0);
  }
  return r;
}

int BlueStore::_create_alloc()
{
  ceph_assert(alloc == NULL);
  ceph_assert(shared_alloc.a == NULL);
  ceph_assert(bdev->get_size());

  uint64_t alloc_size = min_alloc_size;

  std::string allocator_type = cct->_conf->bluestore_allocator;

  alloc = Allocator::create(
    cct, allocator_type,
    bdev->get_size(),
    alloc_size,
    "block");
  if (!alloc) {
    lderr(cct) << __func__ << " failed to create " << allocator_type << " allocator"
	       << dendl;
    return -EINVAL;
  }

  // BlueFS will share the same allocator
  shared_alloc.set(alloc, alloc_size);

  return 0;
}

int BlueStore::_init_alloc()
{
  int r = _create_alloc();
  if (r < 0) {
    return r;
  }
  ceph_assert(alloc != NULL);

  uint64_t num = 0, bytes = 0;
  utime_t start_time = ceph_clock_now();
  if (!fm->is_null_manager()) {
    // This is the original path - loading allocation map from RocksDB and feeding into the allocator
    dout(5) << __func__ << "::NCB::loading allocation from FM -> alloc" << dendl;
    // initialize from freelist
    fm->enumerate_reset();
    uint64_t offset, length;
    while (fm->enumerate_next(db, &offset, &length)) {
      alloc->init_add_free(offset, length);
      ++num;
      bytes += length;
    }
    fm->enumerate_reset();

    utime_t duration = ceph_clock_now() - start_time;
    dout(5) << __func__ << "::num_entries=" << num << " free_size=" << bytes << " alloc_size=" <<
      alloc->get_capacity() - bytes << " time=" << duration << " seconds" << dendl;
  } else {
    // This is the new path reading the allocation map from a flat bluefs file and feeding them into the allocator

    if (!cct->_conf->bluestore_allocation_from_file) {
      derr << __func__ << "::NCB::cct->_conf->bluestore_allocation_from_file is set to FALSE with an active NULL-FM" << dendl;
      derr << __func__ << "::NCB::Please change the value of bluestore_allocation_from_file to TRUE in your ceph.conf file" << dendl;
      return -ENOTSUP; // Operation not supported
    }
    if (restore_allocator(alloc, &num, &bytes) == 0) {
      dout(5) << __func__ << "::NCB::restore_allocator() completed successfully alloc=" << alloc << dendl;

      if (before_expansion_bdev_size > 0 &&
          before_expansion_bdev_size < bdev_label.size) {
        // we grow the allocation range, must reflect it in the allocation file
        size_t delta = bdev_label.size - before_expansion_bdev_size;
        dout(10) << __func__ << " expanding allocator with 0x" << std::hex
                 << before_expansion_bdev_size << "~" << delta
                 << std::dec << dendl;
        alloc->init_add_free(before_expansion_bdev_size,
                             delta);
        need_to_destage_allocation_file = true;
      }
    } else {
      // This must mean that we had an unplanned shutdown and didn't manage to destage the allocator
      dout(0) << __func__ << "::NCB::restore_allocator() failed! Run Full Recovery from ONodes (might take a while) ..." << dendl;
      // if failed must recover from on-disk ONode internal state
      if (read_allocation_from_drive_on_startup() != 0) {
	derr << __func__ << "::NCB::Failed Recovery" << dendl;
	derr << __func__ << "::NCB::Ceph-OSD won't start, make sure your drives are connected and readable" << dendl;
	derr << __func__ << "::NCB::If no HW fault is found, please report failure and consider redeploying OSD" << dendl;
	return -ENOTRECOVERABLE;
      }
    }
  }
  before_expansion_bdev_size = 0;

  dout(1) << __func__
          << " loaded " << byte_u_t(bytes) << " in " << num << " extents"
          << std::hex
          << ", allocator type " << alloc->get_type()
          << ", capacity 0x" << alloc->get_capacity()
          << ", block size 0x" << alloc->get_block_size()
          << ", free 0x" << alloc->get_free()
          << ", fragmentation " << alloc->get_fragmentation()
          << std::dec << dendl;
  dtr_init_alloc_done();
  return 0;
}

void BlueStore::_post_init_alloc()
{
  int r = 0;
  if (fm->is_null_manager()) {
    // Now that we load the allocation map we need to invalidate the file as new allocation won't be reflected
    // Changes to the allocation map (alloc/release) are not updated inline and will only be stored on umount()
    // This means that we should not use the existing file on failure case (unplanned shutdown) and must resort
    //  to recovery from RocksDB::ONodes
    r = invalidate_allocation_file_on_bluefs();
  }
  ceph_assert(r >= 0);
}

void BlueStore::_close_alloc()
{
  ceph_assert(bdev);
  bdev->discard_drain();

  ceph_assert(alloc);
  alloc->shutdown();
  delete alloc;

  ceph_assert(shared_alloc.a);
  if (alloc != shared_alloc.a) {
    shared_alloc.a->shutdown();
    delete shared_alloc.a;
  }

  shared_alloc.reset();
  alloc = nullptr;
}

int BlueStore::_open_fsid(bool create)
{
  ceph_assert(fsid_fd < 0);
  int flags = O_RDWR|O_CLOEXEC;
  if (create)
    flags |= O_CREAT;
  fsid_fd = ::openat(path_fd, "fsid", flags, 0644);
  if (fsid_fd < 0) {
    int err = -errno;
    derr << __func__ << " " << cpp_strerror(err) << dendl;
    return err;
  }
  return 0;
}

int BlueStore::_read_fsid(uuid_d *uuid)
{
  char fsid_str[40];
  memset(fsid_str, 0, sizeof(fsid_str));
  int ret = safe_read(fsid_fd, fsid_str, sizeof(fsid_str));
  if (ret < 0) {
    derr << __func__ << " failed: " << cpp_strerror(ret) << dendl;
    return ret;
  }
  if (ret > 36)
    fsid_str[36] = 0;
  else
    fsid_str[ret] = 0;
  if (!uuid->parse(fsid_str)) {
    derr << __func__ << " unparsable uuid " << fsid_str << dendl;
    return -EINVAL;
  }
  return 0;
}

int BlueStore::_write_fsid()
{
  int r = ::ftruncate(fsid_fd, 0);
  if (r < 0) {
    r = -errno;
    derr << __func__ << " fsid truncate failed: " << cpp_strerror(r) << dendl;
    return r;
  }
  string str = stringify(fsid) + "\n";
  r = safe_write(fsid_fd, str.c_str(), str.length());
  if (r < 0) {
    derr << __func__ << " fsid write failed: " << cpp_strerror(r) << dendl;
    return r;
  }
  r = ::fsync(fsid_fd);
  if (r < 0) {
    r = -errno;
    derr << __func__ << " fsid fsync failed: " << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
}

void BlueStore::_close_fsid()
{
  VOID_TEMP_FAILURE_RETRY(::close(fsid_fd));
  fsid_fd = -1;
}

int BlueStore::_lock_fsid()
{
  struct flock l;
  memset(&l, 0, sizeof(l));
  l.l_type = F_WRLCK;
  l.l_whence = SEEK_SET;
  int r = ::fcntl(fsid_fd, F_SETLK, &l);
  if (r < 0) {
    int err = errno;
    derr << __func__ << " failed to lock " << path << "/fsid"
	 << " (is another ceph-osd still running?)"
	 << cpp_strerror(err) << dendl;
    return -err;
  }
  return 0;
}

bool BlueStore::_is_main_rotational()
{
  if (bdev) {
    return bdev->is_rotational();
  }

  // Do open main devicet if not yet opened.
  bool rotational = true;
  int r = _open_path();
  if (r < 0)
    goto out;
  r = _open_fsid(false);
  if (r < 0)
    goto out_path;
  r = _read_fsid(&fsid);
  if (r < 0)
    goto out_fsid;
  r = _lock_fsid();
  if (r < 0)
    goto out_fsid;
  r = _open_bdev(false);
  if (r < 0)
    goto out_fsid;
  rotational = bdev->is_rotational();
  _close_bdev();
 out_fsid:
  _close_fsid();
 out_path:
  _close_path();
  out:
  return rotational;
}

bool BlueStore::is_rotational()
{
  return _use_rotational_settings();
}

bool BlueStore::is_journal_rotational()
{
  if (!bluefs) {
    dout(5) << __func__ << " bluefs disabled, default to main device type"
            << dendl;
    return _use_rotational_settings();
  }
  if (cct->_conf->bluestore_debug_enforce_settings == "ssd" ||
             cct->_conf->bluestore_debug_enforce_settings == "hybrid") {
    dout(10) << __func__ << " overriden to ssd mode." << dendl;
    return false;
  }
  bool r = bluefs->wal_is_rotational();
  dout(10) << __func__ << " " << (int)r << dendl;
  return r;
}

bool BlueStore::is_db_rotational()
{
  if (!bluefs) {
    dout(5) << __func__ << " bluefs disabled, default to main device type"
            << dendl;
    return _use_rotational_settings();
  }
  if (cct->_conf->bluestore_debug_enforce_settings == "ssd" ||
             cct->_conf->bluestore_debug_enforce_settings == "hybrid") {
    dout(10) << __func__ << " overriden to ssd mode." << dendl;
    return false;
  }
  bool r = bluefs->db_is_rotational();
  dout(10) << __func__ << " " << (int)r << dendl;
  return r;
}

bool BlueStore::_use_rotational_settings()
{
  if (cct->_conf->bluestore_debug_enforce_settings == "ssd") {
    dout(10) << __func__ << " overriden to ssd." << dendl;
    return false;
  }
  if (cct->_conf->bluestore_debug_enforce_settings == "hybrid") {
    dout(10) << __func__ << " overriden to hdd." << dendl;
    return true;
  }
  bool r = _is_main_rotational();
  dout(0) << __func__ << " returns " << r << dendl;
  return r;
}

bool BlueStore::is_statfs_recoverable() const
{
  // abuse fm for now
  return has_null_manager();
}

bool BlueStore::_alloc_recovery_tolerates_corruption() const
{
  auto level = cct->_conf.get_val<std::string>(
    "bluestore_accept_corrupted_onode_recovery");
  if (level == "never") {
    return false;
  }
  // "read-only": only the fsck analysis path may skip undecodable onodes.
  // Its recovered allocation is never destaged, so a skipped onode cannot
  // wrongly free its blocks.
  return alloc_recovery_policy == alloc_recovery_policy_t::tolerate_corrupt_onodes;
}

bool BlueStore::test_mount_in_use()
{
  // most error conditions mean the mount is not in use (e.g., because
  // it doesn't exist).  only if we fail to lock do we conclude it is
  // in use.
  bool ret = false;
  int r = _open_path();
  if (r < 0)
    return false;
  r = _open_fsid(false);
  if (r < 0)
    goto out_path;
  r = _lock_fsid();
  if (r < 0)
    ret = true; // if we can't lock, it is in use
  _close_fsid();
 out_path:
  _close_path();
  return ret;
}

int BlueStore::_minimal_open_bluefs(bool create)
{
  int r;
  bluefs = new BlueFS(cct);

  string bfn;
  struct stat st;

  bfn = path + "/block.db";
  bool trim_db_wal =
    create && cct->_conf.get_val<bool>("bluestore_discard_on_mkfs");
  if (::stat(bfn.c_str(), &st) == 0) {
    r = bluefs->add_block_device(BlueFS::BDEV_DB, bfn, trim_db_wal);
    if (r < 0) {
      derr << __func__ << " add block device(" << bfn << ") returned: "
            << cpp_strerror(r) << dendl;
      goto free_bluefs;
    }

    if (bluefs->bdev_support_label(BlueFS::BDEV_DB)) {
      r = _check_or_set_bdev_label(
        bluefs->get_block_device(BlueFS::BDEV_DB),
        bfn,
        "bluefs db", create);
      if (r < 0) {
        derr << __func__ << " check block device(" << bfn
             << ") label returned: " << cpp_strerror(r) << dendl;
        goto free_bluefs;
      }
    }
    bluefs_layout.shared_bdev = BlueFS::BDEV_SLOW;
    bluefs_layout.dedicated_db = true;
  } else {
    r = -errno;
    if (::lstat(bfn.c_str(), &st) == -1) {
      r = 0;
      bluefs_layout.shared_bdev = BlueFS::BDEV_DB;
    } else {
      derr << __func__ << " " << bfn << " symlink exists but target unusable: "
	    << cpp_strerror(r) << dendl;
      goto free_bluefs;
    }
  }

  // shared device
  bfn = path + "/block";
  // never trim here
  r = bluefs->add_block_device(bluefs_layout.shared_bdev, bfn, false,
                               &shared_alloc);
  if (r < 0) {
    derr << __func__ << " add block device(" << bfn << ") returned: "
	  << cpp_strerror(r) << dendl;
    goto free_bluefs;
  }

  bfn = path + "/block.wal";
  if (::stat(bfn.c_str(), &st) == 0) {
    r = bluefs->add_block_device(BlueFS::BDEV_WAL, bfn, trim_db_wal);
    if (r < 0) {
      derr << __func__ << " add block device(" << bfn << ") returned: "
	    << cpp_strerror(r) << dendl;
      goto free_bluefs;
    }

    if (bluefs->bdev_support_label(BlueFS::BDEV_WAL)) {
      r = _check_or_set_bdev_label(
        bluefs->get_block_device(BlueFS::BDEV_WAL),
        bfn,
        "bluefs wal", create);
      if (r < 0) {
        derr << __func__ << " check block device(" << bfn
             << ") label returned: " << cpp_strerror(r) << dendl;
        goto free_bluefs;
      }
    }

    bluefs_layout.dedicated_wal = true;
  } else {
    r = 0;
    if (::lstat(bfn.c_str(), &st) != -1) {
      r = -errno;
      derr << __func__ << " " << bfn << " symlink exists but target unusable: "
           << cpp_strerror(r) << dendl;
      goto free_bluefs;
    }
  }
  return 0;

free_bluefs:
  ceph_assert(bluefs);
  delete bluefs;
  bluefs = NULL;
  return r;
}

int BlueStore::_open_bluefs(bool create, bool read_only)
{
  int r = _minimal_open_bluefs(create);
  if (r < 0) {
    return r;
  }
  BlueFSVolumeSelector* vselector = nullptr;
  if (bluefs_layout.shared_bdev == BlueFS::BDEV_SLOW ||
      cct->_conf->bluestore_volume_selection_policy == "use_some_extra_enforced" ||
      cct->_conf->bluestore_volume_selection_policy == "fit_to_fast") {

    string options = cct->_conf->bluestore_rocksdb_options;
    string options_annex = cct->_conf->bluestore_rocksdb_options_annex;
    if (!options_annex.empty()) {
      if (!options.empty() &&
        *options.rbegin() != ',') {
        options += ',';
      }
      options += options_annex;
    }

    rocksdb::Options rocks_opts;
    r = RocksDBStore::ParseOptionsFromStringStatic(
      cct,
      options,
      rocks_opts,
      nullptr);
    if (r < 0) {
      return r;
    }
    if (cct->_conf->bluestore_volume_selection_policy == "fit_to_fast") {
      vselector = new FitToFastVolumeSelector(
        bluefs->get_block_device_size(BlueFS::BDEV_WAL) * 95 / 100,
        bluefs->get_block_device_size(BlueFS::BDEV_DB) * 95 / 100,
        bluefs->get_block_device_size(BlueFS::BDEV_SLOW) * 95 / 100);
    } else {
      vselector = new RocksDBBlueFSVolumeSelector(
	bluefs->get_block_device_size(BlueFS::BDEV_WAL) * 95 / 100,
	bluefs->get_block_device_size(BlueFS::BDEV_DB) * 95 / 100,
	bluefs->get_block_device_size(BlueFS::BDEV_SLOW) * 95 / 100,
	rocks_opts.write_buffer_size * rocks_opts.max_write_buffer_number,
	rocks_opts.max_bytes_for_level_base,
	rocks_opts.max_bytes_for_level_multiplier,
	cct->_conf->bluestore_volume_selection_policy.find("use_some_extra") == 0);
    }    
    vselector->update_from_config(cct);
  }
  if (create) {
    bluefs->mkfs(fsid, bluefs_layout);
  }
  bluefs->set_volume_selector(vselector);
  r = bluefs->mount();
  if (r < 0) {
    derr << __func__ << " failed bluefs mount: " << cpp_strerror(r) << dendl;
  }
  ceph_assert_always(bluefs->maybe_verify_layout(bluefs_layout) == 0);
  return r;
}

void BlueStore::_close_bluefs()
{
  bluefs->umount(db_was_opened_read_only);
  _minimal_close_bluefs();
}

void BlueStore::_minimal_close_bluefs()
{
  delete bluefs;
  bluefs = NULL;
}

int BlueStore::_is_bluefs(bool create, bool* ret)
{
  if (create) {
    *ret = cct->_conf->bluestore_bluefs;
  } else {
    string s;
    int r = read_meta("bluefs", &s);
    if (r < 0) {
      derr << __func__ << " unable to read 'bluefs' meta" << dendl;
      return -EIO;
    }
    if (s == "1") {
      *ret = true;
    } else if (s == "0") {
      *ret = false;
    } else {
      derr << __func__ << " bluefs = " << s << " : not 0 or 1, aborting"
	   << dendl;
      return -EIO;
    }
  }
  return 0;
}

/*
* opens both DB and dependant super_meta, FreelistManager and allocator
* in the proper order
*/
// 按依赖顺序打开设备、数据库和分配器，为可写挂载准备日志重放窗口。
int BlueStore::_open_db_and_around(
  bool read_only,
  bool to_repair,
  alloc_recovery_policy_t policy,
  bool replay_deferred)
{
  dout(5) << __func__ << "read_only=" << read_only
          << ", to_repair=" << to_repair
          << ", deferred=" << (replay_deferred?"apply,remove":"no action")
          << dendl;
  // 此入口只在可写模式重放并清理日志，首次打开数据库仍采用只读模式。
  ceph_assert(read_only == false || replay_deferred == false);
  std::vector<std::string> keys_to_remove;
  alloc_recovery_policy = policy;
  alloc_recovery_skipped_onodes = 0;
  {
    string type;
    int r = read_meta("type", &type);
    if (r < 0) {
      derr << __func__ << " failed to load os-type: " << cpp_strerror(r)
        << dendl;
      return r;
    }

    // 存储类型不匹配时不能按本格式解释后续元数据。
    if (type != "bluestore") {
      derr << __func__ << " expected bluestore, but type is " << type << dendl;
      return -EIO;
    }
  }

  int r = _open_path();
  if (r < 0)
    return r;
  r = _open_fsid(false);
  if (r < 0)
    goto out_path;

  r = _read_fsid(&fsid);
  if (r < 0)
    goto out_fsid;

  // 先取得实例标识文件锁，避免另一进程同时接管同一存储目录。
  r = _lock_fsid();
  if (r < 0)
    goto out_fsid;

  // 打开已有数据设备，随后才能建立数据库与分配器。
  r = _open_bdev(false);
  if (r < 0)
    goto out_fsid;

  // GBH: can probably skip open_db step in REad-Only mode when operating in NULL-FM mode
  // (might need to open if failed to restore from file)

  // open in read-only first to read FM list and init allocator
  // as they might be needed for some BlueFS procedures
  // 第一次只读打开数据库，避免重放期间数据库自行分配新空间。
  r = _open_db(false, false, true);
  if (r < 0)
    goto out_bdev;

  // 先读取存储格式和编号上界，再按现有布局恢复空闲空间信息。
  r = _open_super_meta();
  if (r < 0) {
    goto out_db;
  }

  r = _open_fm(nullptr, true, false);
  if (r < 0)
    goto out_db;

  // 初始化分配器失败时从空闲空间管理器开始反向清理。
  r = _init_alloc();
  if (r < 0)
    goto out_fm;

  // 多标签设备还要保留副本位置，防止分配给对象数据。
  if (bdev_label_multi) {
    _main_bdev_label_try_reserve();
  }
  // This is the place where we can apply deferred writes
  // without risk of some interaction with RocksDB allocating.
  // 可写挂载不检查重放返回的 -EIO，解码失败的键仍会随已收集的键进入清理步骤。
  if (replay_deferred) {
    _deferred_replay(&keys_to_remove);
  }

  // Re-open in the proper mode(s).

  // Can't simply bypass second open for read-only mode as we need to
  // load allocated extents from bluefs into allocator.
  // And now it's time to do that
  //
  // 恢复后关闭只读实例，按调用方要求重新打开数据库。
  _close_db();
  r = _open_db(false, to_repair, read_only);
  if (r < 0) {
    goto out_alloc;
  }

  if (!read_only) {
    _post_init_alloc();
  }

  // 重开成功后按收集的键清理日志，收集发生在每条记录解码之前。
  if (replay_deferred && !keys_to_remove.empty()) {
    KeyValueDB::Transaction deferred_keys_remove_txn = db->get_transaction();
    for (auto& s : keys_to_remove) {
      deferred_keys_remove_txn->rm_single_key(PREFIX_DEFERRED, s);
    }
    // 同步提交待删键，此处也没有检查同步提交的返回值。
    db->submit_transaction_sync(deferred_keys_remove_txn);
  }

  // when function is called in repair mode (to_repair=true) we skip db->open()/create()
  // we can't change bluestore allocation so no need to invlidate allocation-file
  if (fm->is_null_manager() && !read_only && !to_repair) {
    // Now that we load the allocation map we need to invalidate the file as new allocation won't be reflected
    // Changes to the allocation map (alloc/release) are not updated inline and will only be stored on umount()
    // This means that we should not use the existing file on failure case (unplanned shutdown) and must resort
    //  to recovery from RocksDB::ONodes
    // 可写期间不会逐笔更新分配文件，必须使旧快照失效以免异常重启误用。
    r = invalidate_allocation_file_on_bluefs();
    if (r != 0) {
      derr << __func__ << "::NCB::invalidate_allocation_file_on_bluefs() failed!" << dendl;
      goto out_alloc;
    }
  }

  // when function is called in repair mode (to_repair=true) we skip db->open()/create()
  if (!is_db_rotational() && !read_only && !to_repair && cct->_conf->bluestore_allocation_from_file) {
    dout(5) << __func__ << "::NCB::Commit to Null-Manager" << dendl;
    commit_to_null_manager();
    need_to_destage_allocation_file = true;
    dout(10) << __func__ << "::NCB::need_to_destage_allocation_file was set" << dendl;
  }

  return 0;

// 按已完成的初始化阶段逆序释放资源，保留触发退出的错误码。
out_alloc:
  _close_alloc();
out_fm:
  _close_fm();
 out_db:
  _close_db();
 out_bdev:
  _close_bdev();
 out_fsid:
  _close_fsid();
 out_path:
  _close_path();
  return r;
}

void BlueStore::_close_db_and_around()
{
  if (db) {
    _close_db();
  }
  _close_around_db();
}

void BlueStore::_close_around_db()
{
  if (bluefs) {
    _close_bluefs();
  }
  _close_fm();
  _close_alloc();
  _close_bdev();
  _close_fsid();
  _close_path();
}

int BlueStore::open_db_environment(KeyValueDB **pdb, bool read_only, bool to_repair)
{
  _kv_only = true;
  int r = _open_db_and_around(read_only, to_repair);
  if (r == 0) {
    *pdb = db;
  } else {
    *pdb = nullptr;
  }
  return r;
}

int BlueStore::close_db_environment()
{
  if (db) {
    delete db;
    db = nullptr;
  }
  _close_around_db();
  return 0;
}

/* gets access to bluefs supporting RocksDB */
BlueFS* BlueStore::get_bluefs() {
  return bluefs;
}

int BlueStore::_prepare_db_environment(bool create, bool read_only,
				       std::string* _fn, std::string* _kv_backend)
{
  int r;
  ceph_assert(!db);
  std::string& fn=*_fn;
  std::string& kv_backend=*_kv_backend;
  fn = path + "/db";
  std::shared_ptr<Int64ArrayMergeOperator> merge_op(new Int64ArrayMergeOperator);

  if (create) {
    kv_backend = cct->_conf->bluestore_kvbackend;
  } else {
    r = read_meta("kv_backend", &kv_backend);
    if (r < 0) {
      derr << __func__ << " unable to read 'kv_backend' meta" << dendl;
      return -EIO;
    }
  }
  dout(10) << __func__ << " kv_backend = " << kv_backend << dendl;

  bool do_bluefs;
  r = _is_bluefs(create, &do_bluefs);
  if (r < 0) {
    return r;
  }
  dout(10) << __func__ << " do_bluefs = " << do_bluefs << dendl;

  map<string,string> kv_options;
  // force separate wal dir for all new deployments.
  kv_options["separate_wal_dir"] = 1;
  rocksdb::Env *env = NULL;
  if (do_bluefs) {
    dout(10) << __func__ << " initializing bluefs" << dendl;
    if (kv_backend != "rocksdb") {
      derr << " backend must be rocksdb to use bluefs" << dendl;
      return -EINVAL;
    }

    r = _open_bluefs(create, read_only);
    if (r < 0) {
      return r;
    }

    if (cct->_conf->bluestore_bluefs_env_mirror) {
      rocksdb::Env* a = new BlueRocksEnv(bluefs);
      rocksdb::Env* b = rocksdb::Env::Default();
      if (create) {
        string cmd = "rm -rf " + path + "/db " +
          path + "/db.slow " +
          path + "/db.wal";
        int r = system(cmd.c_str());
        (void)r;
      }
      env = new rocksdb::EnvMirror(b, a, false, true);
    } else {
      env = new BlueRocksEnv(bluefs);

      // simplify the dir names, too, as "seen" by rocksdb
      fn = "db";
    }
    BlueFSVolumeSelector::paths paths;
    bluefs->get_vselector_paths(fn, paths);

    {
      ostringstream db_paths;
      bool first = true;
      for (auto& p : paths) {
        if (!first) {
          db_paths << " ";
        }
        first = false;
        db_paths << p.first << "," << p.second;

      }
      kv_options["db_paths"] = db_paths.str();
      dout(1) << __func__ << " set db_paths to " << db_paths.str() << dendl;
    }

    if (create) {
      for (auto& p : paths) {
        env->CreateDir(p.first);
      }
      // Selectors don't provide wal path so far hence create explicitly
      env->CreateDir(fn + ".wal");
    } else {
      std::vector<std::string> res;
      // check for dir presence
      auto r = env->GetChildren(fn+".wal", &res);
      if (r.IsNotFound()) {
	kv_options.erase("separate_wal_dir");
      }
    }
  } else {
    string walfn = path + "/db.wal";

    if (create) {
      int r = ::mkdir(fn.c_str(), 0755);
      if (r < 0)
	r = -errno;
      if (r < 0 && r != -EEXIST) {
	derr << __func__ << " failed to create " << fn << ": " << cpp_strerror(r)
	     << dendl;
	return r;
      }

      // wal_dir, too!
      r = ::mkdir(walfn.c_str(), 0755);
      if (r < 0)
	r = -errno;
      if (r < 0 && r != -EEXIST) {
	derr << __func__ << " failed to create " << walfn
	  << ": " << cpp_strerror(r)
	  << dendl;
	return r;
      }
    } else {
      struct stat st;
      r = ::stat(walfn.c_str(), &st);
      if (r < 0 && errno == ENOENT) {
	kv_options.erase("separate_wal_dir");
      }
    }
  }


  db = KeyValueDB::create(cct,
			  kv_backend,
			  fn,
			  kv_options,
			  static_cast<void*>(env));
  if (!db) {
    derr << __func__ << " error creating db" << dendl;
    if (bluefs) {
      _close_bluefs();
    }
    // delete env manually here since we can't depend on db to do this
    // under this case
    delete env;
    env = NULL;
    return -EIO;
  }

  FreelistManager::setup_merge_operators(db, freelist_type);
  db->set_merge_operator(PREFIX_STAT, merge_op);
  db->set_cache_size(cache_kv_ratio * cache_size);
  return 0;
}

int BlueStore::_open_db(bool create, bool to_repair_db, bool read_only)
{
  int r;
  ceph_assert(!(create && read_only));
  string options;
  string options_annex;
  stringstream err;
  string kv_dir_fn;
  string kv_backend;
  std::string sharding_def;
  // prevent write attempts to BlueFS in case we failed before BlueFS was opened
  db_was_opened_read_only = true;
  r = _prepare_db_environment(create, read_only, &kv_dir_fn, &kv_backend);
  if (r < 0) {
    derr << __func__ << " failed to prepare db environment: " << err.str() << dendl;
    return -EIO;
  }
  // if reached here then BlueFS is already opened
  db_was_opened_read_only = read_only;
  dout(10) << __func__ << "::db_was_opened_read_only was set to " << read_only << dendl;
  if (kv_backend == "rocksdb") {
    options = cct->_conf->bluestore_rocksdb_options;
    options_annex = cct->_conf->bluestore_rocksdb_options_annex;
    if (!options_annex.empty()) {
      if (!options.empty() &&
        *options.rbegin() != ',') {
        options += ',';
      }
      options += options_annex;
    }

    if (cct->_conf.get_val<bool>("bluestore_rocksdb_cf")) {
      sharding_def = cct->_conf.get_val<std::string>("bluestore_rocksdb_cfs");
    }
  }

  db->init(options);
  if (to_repair_db)
    return 0;
  if (create) {
    r = db->create_and_open(err, sharding_def);
  } else {
    // we pass in cf list here, but it is only used if the db already has
    // column families created.
    r = read_only ?
      db->open_read_only(err, sharding_def) :
      db->open(err, sharding_def);
  }
  if (r) {
    derr << __func__ << " erroring opening db: " << err.str() << dendl;
    _close_db();
    return -EIO;
  }
  dout(1) << __func__ << " opened " << kv_backend
	  << " path " << kv_dir_fn << " options " << options << dendl;
  KeyValueDB::Iterator it = db->get_iterator(PREFIX_DEFERRED);
  if (it) {
    it->seek_to_first();
    dout(10) << __func__ << " Listing L start" << dendl;
    while (it->valid()) {
      dout(10) << __func__ << " " << pretty_binary_string(it->key()) << dendl;
      it->next();
    }
    dout(10) << __func__ << " Listing L end" << dendl;
  }
  return 0;
}

void BlueStore::_close_db()
{
  dout(10) << __func__ << ":read_only=" << db_was_opened_read_only
           << " fm=" << fm
           << " destage_alloc_file=" << need_to_destage_allocation_file
           << " per_pool=" << per_pool_stat_collection
           << " pool stats=" << osd_pools.size()
           << dendl;
  bool do_destage = !db_was_opened_read_only && need_to_destage_allocation_file;
  if (do_destage && is_statfs_recoverable()) {
    auto t = db->get_transaction();
    store_statfs_t s;
    if (per_pool_stat_collection) {
      KeyValueDB::Iterator it = db->get_iterator(PREFIX_STAT, KeyValueDB::ITERATOR_NOCACHE);
      uint64_t pool_id;
      for (it->upper_bound(string()); it->valid(); it->next()) {
        int r = get_key_pool_stat(it->key(), &pool_id);
        if (r >= 0) {
          dout(10) << __func__ << " wiping statfs for: " << pool_id << dendl;
        } else {
          derr << __func__ << " wiping invalid statfs key: " << it->key() << dendl;
        }
        t->rmkey(PREFIX_STAT, it->key());
      }

      std::lock_guard l(vstatfs_lock);
      for(auto &p : osd_pools) {
        string key;
        get_pool_stat_key(p.first, &key);
        bufferlist bl;
        if (!p.second.is_empty()) {
          p.second.encode(bl);
          p.second.publish(&s);
          t->set(PREFIX_STAT, key, bl);
          dout(10) << __func__ << " persisting: "
                   << p.first << "->"  << s
                   << dendl;
        }
      }
    } else {
      bufferlist bl;
      {
        std::lock_guard l(vstatfs_lock);
        vstatfs.encode(bl);
        vstatfs.publish(&s);
      }
      t->set(PREFIX_STAT, BLUESTORE_GLOBAL_STATFS_KEY, bl);
      dout(10) << __func__ << "persisting: " << s << dendl;
    }
    int r = db->submit_transaction_sync(t);
    dout(10) << __func__ << " statfs persisted." << dendl;
    ceph_assert(r >= 0);
  }
  ceph_assert(db);
  delete db;
  db = nullptr;

  if (do_destage && fm && fm->is_null_manager()) {
    if (cct->_conf->osd_fast_shutdown) {
      interval_set<uint64_t> discard_queued;
      bdev->swap_discard_queued(discard_queued);
      dout(10) << __func__ << "::discard_drain: size=" << discard_queued.size()
	       << " num_intervals=" << discard_queued.num_intervals() << dendl;
      // copy discard_queued to the allocator before storing it
      for (auto p = discard_queued.begin(); p != discard_queued.end(); ++p) {
	dout(20) << __func__ << "::discarded-extent=[" << p.get_start()
		 << ", " << p.get_len() << "]" << dendl;
	alloc->init_add_free(p.get_start(), p.get_len());
      }
    }

    // When we reach here it is either a graceful shutdown (so can drain the full discards-queue)
    //   or it was a fast shutdown, but we already moved the main discards-queue to the allocator
    //   and only need to wait for the threads local discard_processing queues to drain
    bdev->discard_drain();
    int ret = store_allocator(alloc);
    if (unlikely(ret != 0)) {
      derr << __func__ << "::NCB::store_allocator() failed (we will need to rebuild it on startup)" << dendl;
    }
  }

  if (bluefs) {
    _close_bluefs();
  }
}

void BlueStore::_dump_alloc_on_failure()
{
  auto dump_interval =
    cct->_conf->bluestore_bluefs_alloc_failure_dump_interval;
  if (dump_interval > 0 &&
    next_dump_on_bluefs_alloc_failure <= ceph_clock_now()) {
    shared_alloc.a->dump();
    next_dump_on_bluefs_alloc_failure = ceph_clock_now();
    next_dump_on_bluefs_alloc_failure += dump_interval;
  }
}

// 从集合记录恢复内存集合、缓存归属和事务排序器。
int BlueStore::_open_collections()
{
  // 集合表已有内容时直接沿用，不重复创建排序队列。
  if (!coll_map.empty()) {
    // could be opened from another path
    dout(20) << __func__ << "::NCB::collections are already opened, nothing to do" << dendl;
    return 0;
  }

  dout(10) << __func__ << dendl;
  collections_had_errors = false;
  // 只扫描集合前缀，具体对象留到访问时再加载。
  KeyValueDB::Iterator it = db->get_iterator(PREFIX_COLL);
  size_t load_cnt = 0;
  for (it->upper_bound(string());
       it->valid();
       it->next()) {
    coll_t cid;
    if (cid.parse(it->key())) {
      // 按集合标识选取缓存分片，与新建集合时保持一致。
      auto c = ceph::make_ref<Collection>(
	  this,
	  onode_cache_shards[cid.hash_to_shard(onode_cache_shards.size())],
          buffer_cache_shards[cid.hash_to_shard(buffer_cache_shards.size())],
	  cid);
      bufferlist bl = it->value();
      auto p = bl.cbegin();
      try {
        // 解码集合前缀位数等元数据，内容损坏时返回读取错误。
        decode(c->cnode, p);
      } catch (ceph::buffer::error& e) {
        derr << __func__ << " failed to decode cnode, key:"
             << pretty_binary_string(it->key()) << dendl;
        return -EIO;
      }   
      dout(20) << __func__ << " opened " << cid << " " << c
	       << " " << c->cnode << dendl;
      // 在发布到活跃表前接好排序器，后续事务可直接使用集合句柄。
      _osr_attach(c.get());
      coll_map[cid] = c;
      load_cnt++;
    } else {
      derr << __func__ << " unrecognized collection " << it->key() << dendl;
      // 集合名解析失败仅记录异常并继续扫描，与集合值解码失败不同。
      collections_had_errors = true;
    }
  }
  dout(10) << __func__ << " collections loaded: " << load_cnt
           <<  dendl;
  return 0;
}

void BlueStore::_fsck_collections(int64_t* errors)
{
  if (collections_had_errors) {
    dout(10) << __func__ << dendl;
    KeyValueDB::Iterator it = db->get_iterator(PREFIX_COLL, KeyValueDB::ITERATOR_NOCACHE);
    for (it->upper_bound(string());
      it->valid();
      it->next()) {
      coll_t cid;
      if (!cid.parse(it->key())) {
        derr << __func__ << " unrecognized collection " << it->key() << dendl;
        if (errors) {
          (*errors)++;
        }
      }
    }
  }
}

// 从存储元数据恢复映射表布局，没有显式记录时沿用旧布局。
void BlueStore::_set_per_pool_omap()
{
  per_pool_omap = OMAP_BULK;
  bufferlist bl;
  db->get(PREFIX_SUPER, "per_pool_omap", &bl);
  if (bl.length()) {
    auto s = bl.to_str();
    if (s == stringify(OMAP_PER_POOL)) {
      per_pool_omap = OMAP_PER_POOL;
    } else if (s == stringify(OMAP_PER_PG)) {
      per_pool_omap = OMAP_PER_PG;
    } else {
      ceph_assert(s == stringify(OMAP_BULK));
    }
    dout(10) << __func__ << " per_pool_omap = " << per_pool_omap << dendl;
  } else {
    dout(10) << __func__ << " per_pool_omap not present" << dendl;
  }
  _check_no_per_pg_or_pool_omap_alert();
}

void BlueStore::_open_statfs()
{
  osd_pools.clear();
  vstatfs.reset();

  bufferlist bl;
  int r = db->get(PREFIX_STAT, BLUESTORE_GLOBAL_STATFS_KEY, &bl);
  if (r >= 0) {
    per_pool_stat_collection = false;
    if (size_t(bl.length()) >= sizeof(vstatfs.values)) {
      auto it = bl.cbegin();
      vstatfs.decode(it);
      dout(10) << __func__ << " store_statfs is found" << dendl;
    } else {
      dout(10) << __func__ << " store_statfs is corrupt, using empty" << dendl;
    }
    _check_legacy_statfs_alert();
  } else {
    per_pool_stat_collection = true;
    dout(10) << __func__ << " per-pool statfs is enabled" << dendl;
    KeyValueDB::Iterator it = db->get_iterator(PREFIX_STAT, KeyValueDB::ITERATOR_NOCACHE);
    for (it->upper_bound(string());
	 it->valid();
	 it->next()) {

      uint64_t pool_id;
      int r = get_key_pool_stat(it->key(), &pool_id);
      ceph_assert(r == 0);

      bufferlist bl;
      bl = it->value();
      auto p = bl.cbegin();
      auto& st = osd_pools[pool_id];
      try {
        st.decode(p);
        vstatfs += st;

        dout(10) << __func__ << " pool " << std::hex << pool_id
		 << " statfs(hex) " << st
		 << std::dec << dendl;
      } catch (ceph::buffer::error& e) {
        derr << __func__ << " failed to decode pool stats, key:"
             << pretty_binary_string(it->key()) << dendl;
      }   
    }
  }
  dout(10) << __func__ << " statfs " << std::hex
           << vstatfs  << std::dec << dendl;

}

int BlueStore::_setup_block_symlink_or_file(
  string name,
  string epath,
  uint64_t size,
  bool create)
{
  dout(20) << __func__ << " name " << name << " path " << epath
	   << " size " << size << " create=" << (int)create << dendl;
  int r = 0;
  int flags = O_RDWR|O_CLOEXEC;
  if (create)
    flags |= O_CREAT;
  if (epath.length()) {
    r = ::symlinkat(epath.c_str(), path_fd, name.c_str());
    if (r < 0) {
      r = -errno;
      derr << __func__ << " failed to create " << name << " symlink to "
           << epath << ": " << cpp_strerror(r) << dendl;
      return r;
    }

    if (!epath.compare(0, strlen(SPDK_PREFIX), SPDK_PREFIX)) {
      int fd = ::openat(path_fd, epath.c_str(), flags, 0644);
      if (fd < 0) {
	r = -errno;
	derr << __func__ << " failed to open " << epath << " file: "
	     << cpp_strerror(r) << dendl;
	return r;
      }
      // write the Transport ID of the NVMe device
      // a transport id for PCIe looks like: "trtype:PCIe traddr:0000:02:00.0"
      // where "0000:02:00.0" is the selector of a PCI device, see
      // the first column of "lspci -mm -n -D"
      // a transport id for tcp looks like: "trype:TCP adrfam:IPv4 traddr:172.31.89.152 trsvcid:4420"
      string trid = epath.substr(strlen(SPDK_PREFIX));
      r = ::write(fd, trid.c_str(), trid.size());
      ceph_assert(r == static_cast<int>(trid.size()));
      dout(1) << __func__ << " created " << name << " symlink to "
              << epath << dendl;
      VOID_TEMP_FAILURE_RETRY(::close(fd));
    }
  }
  if (size) {
    int fd = ::openat(path_fd, name.c_str(), flags, 0644);
    if (fd >= 0) {
      // block file is present
      struct stat st;
      int r = ::fstat(fd, &st);
      if (r == 0 &&
	  S_ISREG(st.st_mode) &&   // if it is a regular file
	  st.st_size == 0) {       // and is 0 bytes
	r = ::ftruncate(fd, size);
	if (r < 0) {
	  r = -errno;
	  derr << __func__ << " failed to resize " << name << " file to "
	       << size << ": " << cpp_strerror(r) << dendl;
	  VOID_TEMP_FAILURE_RETRY(::close(fd));
	  return r;
	}

	if (cct->_conf->bluestore_block_preallocate_file) {
          r = ::ceph_posix_fallocate(fd, 0, size);
          if (r > 0) {
	    derr << __func__ << " failed to prefallocate " << name << " file to "
	      << size << ": " << cpp_strerror(r) << dendl;
	    VOID_TEMP_FAILURE_RETRY(::close(fd));
	    return -r;
	  }
	}
	dout(1) << __func__ << " resized " << name << " file to "
		<< byte_u_t(size) << dendl;
      }
      VOID_TEMP_FAILURE_RETRY(::close(fd));
    } else {
      int r = -errno;
      if (r != -ENOENT) {
	derr << __func__ << " failed to open " << name << " file: "
	     << cpp_strerror(r) << dendl;
	return r;
      }
    }
  }
  return 0;
}

int BlueStore::mkfs()
{
  dout(1) << __func__ << " path " << path << dendl;
  int r;
  uuid_d old_fsid;
  uint64_t reserved;
  if (cct->_conf->osd_max_object_size > OBJECT_MAX_SIZE) {
    derr << __func__ << " osd_max_object_size "
	 << cct->_conf->osd_max_object_size << " > bluestore max "
	 << OBJECT_MAX_SIZE << dendl;
    return -EINVAL;
  }

  {
    string done;
    r = read_meta("mkfs_done", &done);
    if (r == 0) {
      dout(1) << __func__ << " already created" << dendl;
      if (cct->_conf->bluestore_fsck_on_mkfs) {
        r = fsck(cct->_conf->bluestore_fsck_on_mkfs_deep);
        if (r < 0) {
          derr << __func__ << " fsck found fatal error: " << cpp_strerror(r)
               << dendl;
          return r;
        }
        if (r > 0) {
          derr << __func__ << " fsck found " << r << " errors" << dendl;
          r = -EIO;
        }
      }
      return r; // idempotent
    }
  }
  r = _open_path();
  if (r < 0)
    return r;

  r = _open_fsid(true);
  if (r < 0)
    goto out_path_fd;

  r = _lock_fsid();
  if (r < 0)
    goto out_close_fsid;

  r = _read_fsid(&old_fsid);
  if (r < 0 || old_fsid.is_zero()) {
    if (fsid.is_zero()) {
      fsid.generate_random();
      dout(1) << __func__ << " generated fsid " << fsid << dendl;
    } else {
      dout(1) << __func__ << " using provided fsid " << fsid << dendl;
    }
    // we'll write it later.
  } else {
    if (!fsid.is_zero() && fsid != old_fsid) {
      derr << __func__ << " on-disk fsid " << old_fsid
	   << " != provided " << fsid << dendl;
      r = -EINVAL;
      goto out_close_fsid;
    }
    fsid = old_fsid;
  }

  r = _setup_block_symlink_or_file("block", cct->_conf->bluestore_block_path,
				   cct->_conf->bluestore_block_size,
				   cct->_conf->bluestore_block_create);
  if (r < 0)
    goto out_close_fsid;
  if (cct->_conf->bluestore_bluefs) {
    r = _setup_block_symlink_or_file("block.wal", cct->_conf->bluestore_block_wal_path,
	cct->_conf->bluestore_block_wal_size,
	cct->_conf->bluestore_block_wal_create);
    if (r < 0)
      goto out_close_fsid;
    r = _setup_block_symlink_or_file("block.db", cct->_conf->bluestore_block_db_path,
	cct->_conf->bluestore_block_db_size,
	cct->_conf->bluestore_block_db_create);
    if (r < 0)
      goto out_close_fsid;
  }

  r = _open_bdev(true);
  if (r < 0)
    goto out_close_fsid;
  {
    string type;
    r = read_meta("type", &type);
    if (r == 0) {
      if (type != "bluestore") {
	derr << __func__ << " expected bluestore, but type is " << type << dendl;
	return -EIO;
      }
    } else {
      r = write_meta("type", "bluestore");
      if (r < 0)
        return r;
    }
  }
  if (cct->_conf->bluestore_use_ebd) {
    // check if EBD plugin is enabled
    string plugin_id;
    r = bdev->detect_ebd(plugin_id);
    if (r == 0) {
      // retrieved name, save plugin into bdev metadata
      r = write_meta("extblkdev", plugin_id);
      if (r < 0)
        return r;
    } else {
      // Non zero result is not a problem, it just means we do not have EBD plugin.
      r = 0;
    }
  }

  freelist_type = "bitmap";
  dout(10) << " freelist_type " << freelist_type << dendl;

  // choose min_alloc_size
  dout(5) << __func__ << " optimal_io_size 0x" << std::hex << optimal_io_size
	  << " block_size: 0x" << block_size << std::dec << dendl;
  min_alloc_size = _get_default_min_alloc_size();
  _validate_bdev();

  // make sure min_alloc_size is power of 2 aligned.
  if (!std::has_single_bit(min_alloc_size)) {
    derr << __func__ << " min_alloc_size 0x"
	 << std::hex << min_alloc_size << std::dec
	 << " is not power of 2 aligned!"
	 << dendl;
    r = -EINVAL;
    goto out_close_bdev;
  }

  // make sure min_alloc_size is >= and aligned with block size
  if (min_alloc_size % block_size != 0) {
    derr << __func__ << " min_alloc_size 0x"
	 << std::hex << min_alloc_size
	 << " is less or not aligned with block_size: 0x"
	 << block_size << std::dec <<  dendl;
    r = -EINVAL;
    goto out_close_bdev;
  }

  r = _create_alloc();
  if (r < 0) {
    goto out_close_bdev;
  }

  // initialize alloc, remove regions taken
  reserved = _get_ondisk_reserved();
  // full free
  alloc->init_add_free(0, p2align(bdev->get_size(), min_alloc_size));
  // allocate bdev label + bluefs superblock reserved space.
  alloc->init_rm_free(BDEV_FIRST_LABEL_POSITION, reserved);

  // take possible bdev locations, so it will not be used
  if (cct->_conf.get_val<bool>("bluestore_bdev_label_multi")) {
    // take space for other bdev label copies
    for (size_t i = 1; i < bdev_label_positions.size(); i++) {
      uint64_t location = bdev_label_positions[i];
      uint64_t size = p2roundup(BDEV_LABEL_BLOCK_SIZE, min_alloc_size);
      if (location + size > bdev->get_size()) continue;
      ceph_assert(p2align(location, min_alloc_size) == location);
      alloc->init_rm_free(location, size);
    }
  }

  r = _open_db(true);
  if (r < 0)
    goto out_close_alloc;

  {
    KeyValueDB::Transaction t = db->get_transaction();
    r = _open_fm(t, false, true);
    if (r < 0)
      goto out_close_db;
    {
      bufferlist bl;
      encode((uint64_t)0, bl);
      t->set(PREFIX_SUPER, "nid_max", bl);
      t->set(PREFIX_SUPER, "blobid_max", bl);
    }

    {
      bufferlist bl;
      encode((uint64_t)min_alloc_size, bl);
      t->set(PREFIX_SUPER, "min_alloc_size", bl);
    }
    {
      bufferlist bl;
      if (cct->_conf.get_val<bool>("bluestore_debug_legacy_omap")) {
	bl.append(stringify(OMAP_BULK));
      } else {
	bl.append(stringify(OMAP_PER_PG));
      }
      t->set(PREFIX_SUPER, "per_pool_omap", bl);
    }

    ondisk_format = latest_ondisk_format;
    _prepare_ondisk_format_super(t);
    db->submit_transaction_sync(t);
  }

  r = write_meta("kv_backend", cct->_conf->bluestore_kvbackend);
  if (r < 0)
    goto out_close_fm;

  r = write_meta("bluefs", stringify(bluefs ? 1 : 0));
  if (r < 0)
    goto out_close_fm;

  r = write_meta("elastic_shared_blobs",
		 cct->_conf.get_val<bool>("bluestore_elastic_shared_blobs") ? "1" : "0");
  if (r < 0)
    goto out_close_fm;

  if (fsid != old_fsid) {
    r = _write_fsid();
    if (r < 0) {
      derr << __func__ << " error writing fsid: " << cpp_strerror(r) << dendl;
      goto out_close_fm;
    }
  }

 out_close_fm:
  _close_fm();
 out_close_db:
  _close_db();
 out_close_alloc:
  _close_alloc();
 out_close_bdev:
  _close_bdev();
 out_close_fsid:
  _close_fsid();
 out_path_fd:
  _close_path();

  if (r == 0 &&
      cct->_conf->bluestore_fsck_on_mkfs) {
    int rc = fsck(cct->_conf->bluestore_fsck_on_mkfs_deep);
    if (rc < 0)
      return rc;
    if (rc > 0) {
      derr << __func__ << " fsck found " << rc << " errors" << dendl;
      r = -EIO;
    }
  }

  if (r == 0) {
    // indicate success by writing the 'mkfs_done' file
    r = write_meta("mkfs_done", "yes");
  }

  if (r < 0) {
    derr << __func__ << " failed, " << cpp_strerror(r) << dendl;
  } else {
    dout(0) << __func__ << " success" << dendl;
  }
  return r;
}

int BlueStore::add_new_bluefs_device(int id, const string& dev_path)
{
  dout(10) << __func__ << " path " << dev_path << " id:" << id << dendl;
  int r;
  ceph_assert(path_fd < 0);

  ceph_assert(id == BlueFS::BDEV_NEWWAL || id == BlueFS::BDEV_NEWDB);

  if (!cct->_conf->bluestore_bluefs) {
    derr << __func__ << " bluefs isn't configured, can't add new device " << dendl;
    return -EIO;
  }
  dout(5) << __func__ << "::NCB::calling open_db_and_around(read-only)" << dendl;
  r = _open_db_and_around(true);
  if (r < 0) {
    return r;
  }

  if (id == BlueFS::BDEV_NEWWAL) {
    string p = path + "/block.wal";
    r = _setup_block_symlink_or_file("block.wal", dev_path,
	cct->_conf->bluestore_block_wal_size,
	true);
    ceph_assert(r == 0);

    r = bluefs->add_block_device(BlueFS::BDEV_NEWWAL, p,
				 cct->_conf->bdev_enable_discard);
    ceph_assert(r == 0);

    if (bluefs->bdev_support_label(BlueFS::BDEV_NEWWAL)) {
      r = _check_or_set_bdev_label(
        bluefs->get_block_device(BlueFS::BDEV_NEWWAL),
        p,
        "bluefs wal",
	true);
      ceph_assert(r == 0);
    }

    bluefs_layout.dedicated_wal = true;
  } else if (id == BlueFS::BDEV_NEWDB) {
    string p = path + "/block.db";
    r = _setup_block_symlink_or_file("block.db", dev_path,
	cct->_conf->bluestore_block_db_size,
	true);
    ceph_assert(r == 0);

    r = bluefs->add_block_device(BlueFS::BDEV_NEWDB, p,
				 cct->_conf->bdev_enable_discard);
    ceph_assert(r == 0);

    if (bluefs->bdev_support_label(BlueFS::BDEV_NEWDB)) {
      r = _check_or_set_bdev_label(
        bluefs->get_block_device(BlueFS::BDEV_NEWDB),
        p,
        "bluefs db",
	true);
      ceph_assert(r == 0);
    }
    bluefs_layout.shared_bdev = BlueFS::BDEV_SLOW;
    bluefs_layout.dedicated_db = true;
  }
  bluefs->umount();
  bluefs->mount();

  r = bluefs->prepare_new_device(id, bluefs_layout);
  ceph_assert(r == 0);

  if (r < 0) {
    derr << __func__ << " failed, " << cpp_strerror(r) << dendl;
  } else {
    dout(0) << __func__ << " success" << dendl;
  }

  _close_db_and_around();
  return r;
}

int BlueStore::migrate_to_existing_bluefs_device(const set<int>& devs_source,
  int id)
{
  dout(10) << __func__ << " id:" << id << dendl;
  ceph_assert(path_fd < 0);

  ceph_assert(id == BlueFS::BDEV_SLOW || id == BlueFS::BDEV_DB);

  if (!cct->_conf->bluestore_bluefs) {
    derr << __func__ << " bluefs isn't configured, can't add new device " << dendl;
    return -EIO;
  }

  int r = _open_db_and_around(true);
  if (r < 0) {
    return r;
  }
  auto close_db = make_scope_guard([&] {
    _close_db_and_around();
  });
  uint64_t used_space = 0;
  for(auto src_id : devs_source) {
    used_space += bluefs->get_used(src_id);
  }
  uint64_t target_free = bluefs->get_free(id);
  if (target_free < used_space) {
    derr << __func__
         << " can't migrate, free space at target: " << target_free
	 << " is less than required space: " << used_space
	 << dendl;
    return -ENOSPC;
  }
  if (devs_source.count(BlueFS::BDEV_DB)) {
    bluefs_layout.shared_bdev = BlueFS::BDEV_DB;
    bluefs_layout.dedicated_db = false;
  }
  if (devs_source.count(BlueFS::BDEV_WAL)) {
    bluefs_layout.dedicated_wal = false;
  }
  r = bluefs->device_migrate_to_existing(cct, devs_source, id, bluefs_layout);
  if (r < 0) {
    derr << __func__ << " failed during BlueFS migration, " << cpp_strerror(r) << dendl;
    return r;
  }

  if (devs_source.count(BlueFS::BDEV_DB)) {
    r = unlink(string(path + "/block.db").c_str());
    ceph_assert(r == 0);
  }
  if (devs_source.count(BlueFS::BDEV_WAL)) {
    r = unlink(string(path + "/block.wal").c_str());
    ceph_assert(r == 0);
  }
  return r;
}

int BlueStore::migrate_to_new_bluefs_device(const set<int>& devs_source,
  int id,
  const string& dev_path)
{
  dout(10) << __func__ << " path " << dev_path << " id:" << id << dendl;
  ceph_assert(path_fd < 0);

  ceph_assert(id == BlueFS::BDEV_NEWWAL || id == BlueFS::BDEV_NEWDB);

  if (!cct->_conf->bluestore_bluefs) {
    derr << __func__ << " bluefs isn't configured, can't add new device " << dendl;
    return -EIO;
  }

  int r = _open_db_and_around(true);
  if (r < 0) {
    return r;
  }
  auto close_db = make_scope_guard([&] {
    _close_db_and_around();
  });

  string link_db;
  string link_wal;
  if (devs_source.count(BlueFS::BDEV_DB) &&
      bluefs_layout.shared_bdev != BlueFS::BDEV_DB) {
    link_db = path + "/block.db";
    bluefs_layout.shared_bdev = BlueFS::BDEV_DB;
    bluefs_layout.dedicated_db = false;
  }
  if (devs_source.count(BlueFS::BDEV_WAL)) {
    link_wal = path + "/block.wal";
    bluefs_layout.dedicated_wal = false;
  }

  size_t target_size = 0;
  string target_name;
  if (id == BlueFS::BDEV_NEWWAL) {
    target_name = "block.wal";
    target_size = cct->_conf->bluestore_block_wal_size;
    bluefs_layout.dedicated_wal = true;

    r = bluefs->add_block_device(BlueFS::BDEV_NEWWAL, dev_path,
				 cct->_conf->bdev_enable_discard);
    ceph_assert(r == 0);

    if (bluefs->bdev_support_label(BlueFS::BDEV_NEWWAL)) {
      r = _check_or_set_bdev_label(
        bluefs->get_block_device(BlueFS::BDEV_NEWWAL),
        dev_path,
        "bluefs wal",
	true);
      ceph_assert(r == 0);
    }
  } else if (id == BlueFS::BDEV_NEWDB) {
    target_name = "block.db";
    target_size = cct->_conf->bluestore_block_db_size;
    bluefs_layout.shared_bdev = BlueFS::BDEV_SLOW;
    bluefs_layout.dedicated_db = true;

    r = bluefs->add_block_device(BlueFS::BDEV_NEWDB, dev_path,
				 cct->_conf->bdev_enable_discard);
    ceph_assert(r == 0);

    if (bluefs->bdev_support_label(BlueFS::BDEV_NEWDB)) {
      r = _check_or_set_bdev_label(
        bluefs->get_block_device(BlueFS::BDEV_NEWDB),
        dev_path,
        "bluefs db",
	true);
      ceph_assert(r == 0);
    }
  }

  bluefs->umount();
  bluefs->mount();

  r = bluefs->device_migrate_to_new(cct, devs_source, id, bluefs_layout);

  if (r < 0) {
    derr << __func__ << " failed during BlueFS migration, " << cpp_strerror(r) << dendl;
    return r;
  }

  if (!link_db.empty()) {
    r = unlink(link_db.c_str());
    ceph_assert(r == 0);
  }
  if (!link_wal.empty()) {
    r = unlink(link_wal.c_str());
    ceph_assert(r == 0);
  }
  r = _setup_block_symlink_or_file(
    target_name,
    dev_path,
    target_size,
    true);
  ceph_assert(r == 0);
  dout(0) << __func__ << " success" << dendl;

  return r;
}

string BlueStore::get_device_path(unsigned id)
{
  string res;
  if (id < BlueFS::MAX_BDEV) {
    switch (id) {
    case BlueFS::BDEV_WAL:
      res = path + "/block.wal";
      break;
    case BlueFS::BDEV_DB:
      if (id == bluefs_layout.shared_bdev) {
	res = path + "/block";
      } else {
	res = path + "/block.db";
      }
      break;
    case BlueFS::BDEV_SLOW:
      res = path + "/block";
      break;
    }
  }
  return res;
}

bool BlueStore::get_db_sharding(std::string& res_sharding)
{
  bool ret = false;
  RocksDBStore* rdb = dynamic_cast<RocksDBStore*>(db);
  if (rdb) {
    ret = rdb->get_sharding(res_sharding);
  }
  return ret;
}

int BlueStore::expand_devices(ostream& out)
{
  bool need_to_close = false;
  int r = 0;

  if (!mounted) {
    // let's open in read-only mode first to be able to recover
    // from the out-of-space state at DB/shared volume(s)
    // Opening in R/W mode might cause extra space allocation
    // which is effectively a show stopper for volume expansion.
    r = _open_db_and_around(true);
    ceph_assert(r == 0);
    need_to_close = true;
  }

  bluefs->dump_block_extents(out);
  out << "Expanding DB/WAL..." << std::endl;

  // updating dedicated devices first
  for (auto devid : { BlueFS::BDEV_WAL, BlueFS::BDEV_DB}) {
    if (devid == bluefs_layout.shared_bdev) {
      continue;
    }

    auto my_bdev = bluefs->get_block_device(devid);
    if (!my_bdev) {
      continue;
    }
    my_bdev->refresh_size();
    uint64_t size = my_bdev->get_size();

    if (size == 0) {
      // no bdev
      continue;
    }
    if (my_bdev->supported_bdev_label()) {
      string my_path = get_device_path(devid);
      bluestore_bdev_label_t my_label;
      r = _read_bdev_label(cct, my_bdev, my_path, &my_label, BDEV_FIRST_LABEL_POSITION);
      if (r < 0) {
        derr << "unable to read label for " << my_path << ": "
              << cpp_strerror(r) << dendl;
        continue;
      } else {
        if (size == my_label.size) {
          // no need to expand
          out << devid
	      << " : nothing to do, skipped"
	      << std::endl;
          continue;
        } else if (size < my_label.size) {
          // something weird in bdev label
          out << devid
	      <<" : ERROR: bdev label is above device size, skipped"
	      << std::endl;
          continue;
        } else {
          uint64_t old_size = my_label.size;
          my_label.size = size;
          out << devid
	      << " : Expanding to 0x" << std::hex << size
	      << std::dec << "(" << byte_u_t(size) << ")"
	      << std::endl;
          r = _write_bdev_label(cct, my_bdev, my_path, my_label,
                {BDEV_FIRST_LABEL_POSITION});
          if (r < 0) {
            derr << "unable to write label for " << my_path << ": "
                  << cpp_strerror(r) << dendl;
          } else {
            out << devid
                << " : size updated to 0x" << std::hex << size
                << std::dec << "(" << byte_u_t(size) << ")"
                << std::endl;
            // online expand needs to update BlueFS allocator(s) now
            // offline does not need this as update will happen
            // on next open
            if (!need_to_close)
              bluefs->expand_device(devid, size, old_size);
          }
        }
      }
    }
  }
  auto devid = bluefs_layout.shared_bdev;
  // bluestore and bluefs hold separate instances so we need to
  // refresh both to figure out if there is a new size
  bluefs->get_block_device(devid)->refresh_size();
  bdev->refresh_size();

  uint64_t size0 = fm->get_size();
  uint64_t size = bdev->get_size();
  auto aligned_size = p2align(size, min_alloc_size);
  r = 0;
  if (aligned_size == size0) {
    // no need to expand
    out << devid
        << " : nothing to do, skipped"
        << std::endl;
  } else if (aligned_size < size0) {
    // something weird in bdev label
    out << devid
        << " : ERROR: previous device size is above the current one, skipped"
	<< std::endl;
  } else {
    auto my_path = get_device_path(devid);
    out << devid
	<<" : Expanding to 0x" << std::hex << size
	<< std::dec << "(" << byte_u_t(size) << ")"
	<< std::endl;
    // label copies added by this expansion; they live in the new space
    std::vector<uint64_t> new_label_locations;
    uint64_t lsize = std::max(BDEV_LABEL_BLOCK_SIZE, min_alloc_size);
    r = _write_out_fm_meta(size);
    if (r != 0) {
      derr << "unable to write out fm meta for " << my_path << ": "
           << cpp_strerror(r) << dendl;
    } else if (bdev->supported_bdev_label()) {
      bdev_label.size = size;
      if (bdev_label_multi) {
        for (uint64_t loc : bdev_label_positions) {
          if ((loc >= size0) && (loc + lsize <= size)) {
            bdev_label_valid_locations.push_back(loc);
            new_label_locations.push_back(loc);
          }
        }
      }
      r = _write_bdev_label(cct, bdev, my_path,
        bdev_label, bdev_label_valid_locations);
      if (r != 0) {
        derr << "unable to write label(s) for " << my_path << ": "
             << cpp_strerror(r) << dendl;
      }
    }
    if (r == 0) {
      out << devid
          << " : size updated to 0x" << std::hex << size
          << std::dec << "(" << byte_u_t(size) << ")"
          << std::endl;

      if (need_to_close) {
        _close_db_and_around();
        //
        // Mount in read/write to sync expansion changes
        // and make sure everything is all right.
        //
        before_expansion_bdev_size = size0; // preserve orignal size to permit
                                            // following _db_open_and_around()
                                            // do some post-init stuff on opened
                                            // allocator.
        r = _open_db_and_around(false);
        ceph_assert(r == 0);
      } else {
        fm->expand(aligned_size, db);
        alloc->expand(aligned_size);
        uint64_t aligned_size0 = p2roundup(size0, min_alloc_size);
        // The new label copies were written into the new space. The offline
        // path reserves them on re-open in _main_bdev_label_try_reserve();
        // here the OSD keeps running, so never hand them to the allocator,
        // or object data gets allocated over them and later label writes
        // clobber that data.
        interval_set<uint64_t> new_free;
        new_free.insert(aligned_size0, aligned_size - aligned_size0);
        for (uint64_t loc : new_label_locations) {
          new_free.erase(loc, lsize);
        }
        for (auto p = new_free.begin(); p != new_free.end(); ++p) {
          alloc->init_add_free(p.get_start(), p.get_len());
        }
      }

      dout(1) << __func__
              << " : size updated to 0x" << std::hex << size
              << std::dec << "(" << byte_u_t(size) << ")"
              << ", allocator type " << alloc->get_type()
              << ", capacity 0x" << std::hex << alloc->get_capacity()
              << ", block size 0x" << alloc->get_block_size()
              << ", free 0x" << alloc->get_free()
              << std::dec
              << ", fragmentation " << alloc->get_fragmentation()
              << dendl;
    }
  }

  if (need_to_close) {
    _close_db_and_around();
  }
  return r;
}

int BlueStore::dump_bluefs_sizes(ostream& out)
{
  int r = _open_db_and_around(true);
  ceph_assert(r == 0);
  bluefs->dump_block_extents(out);
  _close_db_and_around();
  return r;
}

void BlueStore::trim_free_space(const string& type, std::ostream& outss)
{
  auto iterated_allocation = [&](size_t off, size_t len) {
    ceph_assert(len > 0);
    interval_set<uint64_t> to_discard;
    to_discard.union_insert(off, len);
    bdev->try_discard(to_discard, false, true);
  };
  if (type == "bdev-block") {
    if (!bdev->is_discard_supported()) {
      outss << "device " << type << " does not support trim";
      return;
    }
    shared_alloc.a->foreach(iterated_allocation);
    outss << "device " << type << " trim done";
  } else {
    bluefs->trim_free_space(type, outss);
  }
}

int BlueStore::zap_device(CephContext* cct, const string& dev)
{
  string path = dev; // dummy var for dout
  uint64_t brush_size;
  dout(5) << __func__ << " " << dev << dendl;
  unique_ptr<BlockDevice>
    _bdev(BlockDevice::create(cct, dev, nullptr, nullptr, nullptr, nullptr));
  int r = _bdev->open(dev);
  if (r < 0)
    goto fail;
  brush_size = std::max(_bdev->get_block_size(), BDEV_LABEL_BLOCK_SIZE);

  for (auto off : bdev_label_positions) {
    uint64_t end = std::min(off + brush_size, _bdev->get_size());
    if (end > off) {
      uint64_t l = end - off;
      bufferlist bl;
      bl.append_zero(l);
      dout(10) << __func__ << " writing 0x"
               << std::hex << off << "~" << l
               << std::dec << " to " << dev
               <<  dendl;
      r = _bdev->write(off, bl, false);
      if (r < 0) {
        derr << __func__ << " error writing 0x"
             << std::hex << off << "~" << l
             << std::dec << " to " << dev
             << " : " << cpp_strerror(r) <<  dendl;
        break;
      }
    } else {
      break;
    }
  }

  _bdev->close();

fail:
  return r;
}

void BlueStore::set_cache_shards(unsigned num)
{
  dout(10) << __func__ << " " << num << dendl;
  size_t oold = onode_cache_shards.size();
  size_t bold = buffer_cache_shards.size();
  ceph_assert(num >= oold && num >= bold);
  onode_cache_shards.resize(num);
  buffer_cache_shards.resize(num);
  for (unsigned i = oold; i < num; ++i) {
    onode_cache_shards[i] = 
        OnodeCacheShard::create(cct, cct->_conf->bluestore_cache_type,
                                 logger);
  }
  for (unsigned i = bold; i < num; ++i) {
    buffer_cache_shards[i] = 
        BufferCacheShard::create(this, cct->_conf->bluestore_cache_type,
                                 logger);
  }
}
void BlueStore::dump_cache_stats(ceph::Formatter* f)
{
  int onode_count = 0, buffers_bytes = 0;
  for (auto i : onode_cache_shards) {
    onode_count += i->_get_num();
  }
  for (auto i : buffer_cache_shards) {
    buffers_bytes += i->_get_bytes();
  }
  f->dump_int("bluestore_onode", onode_count);
  f->dump_int("bluestore_buffers", buffers_bytes);
}
void BlueStore::dump_cache_stats(std::ostream& ss)
{
  int onode_count = 0, buffers_bytes = 0;
  for (auto i : onode_cache_shards) {
    onode_count += i->_get_num();
  }
  for (auto i : buffer_cache_shards) {
    buffers_bytes += i->_get_bytes();
  }
  ss << "bluestore_onode: " << onode_count;
  ss << "bluestore_buffers: " << buffers_bytes;
}

//---------------------------------------------
bool BlueStore::has_null_manager() const
{
  return (fm && fm->is_null_manager());
}

int BlueStore::mount_readonly()
{
  int r = _mount_readonly();
  if (r < 0) {
    return r;
  }
  r = _open_collections();
  if (r < 0) {
    return r;
  }
  auto shutdown_cache = make_scope_guard([&] {
    if (!mounted) {
      _shutdown_cache();
    }
  });

  // replay pending deferred, but do not prepare keys for removal
  // 这里保留日志键并向上返回重放错误，失败时不发布已挂载状态。
  r = _deferred_replay(nullptr);
  if (r < 0) {
    return r;
  }
  mempool_thread.init();
  mounted = true;
  return r;
}

int BlueStore::_mount_readonly()
{
  dout(5) << __func__ << dendl;
  {
    string type;
    int r = read_meta("type", &type);
    if (r < 0) {
      derr << __func__ << " failed to load os-type: " << cpp_strerror(r)
	   << dendl;
      return r;
     }

     if (type != "bluestore") {
       derr << __func__ << " expected bluestore, but type is " << type << dendl;
       return -EIO;
     }
   }

  int r = _open_path();
  if (r < 0)
    return r;
  r = _open_fsid(false);
  if (r < 0)
    goto out_path;

  r = _read_fsid(&fsid);
  if (r < 0)
    goto out_fsid;

  r = _lock_fsid();
  if (r < 0)
    goto out_fsid;

  r = _open_bdev(false);
  if (r < 0)
    goto out_fsid;

  r = _open_db(false, false, true);
  if (r < 0)
    goto out_bdev;

  r = _open_super_meta();
  if (r < 0) {
    goto out_db;
  }
  return 0;

out_db:
  _close_db();
out_bdev:
  _close_bdev();
  out_fsid:
  _close_fsid();
out_path:
  _close_path();
  return r;
}

int BlueStore::umount_readonly()
{
  ceph_assert(_kv_only || mounted);
  _osr_drain_all();

  mounted = false;

  if (!_kv_only) {
    mempool_thread.shutdown();
    // skip cache cleanup step on fast shutdown
    if (likely(!m_fast_shutdown)) {
      _shutdown_cache();
    }
    dout(20) << __func__ << " closing" << dendl;
  }
  return _umount_readonly();
}

int BlueStore::_umount_readonly()
{
  dout(5) << __func__ << dendl;
  if (db) {
    _close_db();
  }
  if (bluefs) {
    _close_bluefs();
  }
  _close_bdev();
  _close_fsid();
  _close_path();
  return 0;
}

// 可写挂载先恢复存储布局和延迟数据，再启动事务处理线程。
int BlueStore::_mount()
{
  dout(5) << __func__ << " path " << path << dendl;

  {
    int r = read_meta_conf_check_env();
    if (r < 0) {
      return r;
    }
  }
  // 挂载时选定写入实现，后续对象写入按此开关分流。
  use_write_v2 = cct->_conf.get_val<bool>("bluestore_write_v2");
  if (cct->_conf.get_val<bool>("bluestore_write_v2_random")) {
    srand(time(NULL) * 11 + 3);
    use_write_v2 = rand() % 2;
  }
  segment_size = (cct->_conf.get_val<Option::size_t>("bluestore_onode_segment_size"));
  if (cct->_conf.get_val<bool>("bluestore_debug_onode_segmentation_random")) {
    srand(time(NULL) * 13 + 5);
    if (rand() % 2) {
      segment_size = 0;
    }
  }
  debug_extent_map_encode_check = cct->_conf.get_val<bool>("bluestore_debug_extent_map_encode_check");
  _kv_only = false;
  if (cct->_conf->bluestore_fsck_on_mount) {
    int rc = fsck(cct->_conf->bluestore_fsck_on_mount_deep);
    if (rc < 0)
      return rc;
    if (rc > 0) {
      derr << __func__ << " fsck found " << rc << " errors" << dendl;
      return -EIO;
    }
  }

  // 上层允许的对象大小不能超出本存储实现能表示的范围。
  if (cct->_conf->osd_max_object_size > OBJECT_MAX_SIZE) {
    derr << __func__ << " osd_max_object_size "
	 << cct->_conf->osd_max_object_size << " > bluestore max "
	 << OBJECT_MAX_SIZE << dendl;
    return -EINVAL;
  }

  // 最后一个参数要求在打开集合前尝试重放延迟写，并在数据库重开后清理记录。
  int r = _open_db_and_around(false, false, alloc_recovery_policy_t::strict, true);
  if (r < 0) {
    return r;
  }
  // 后续任一步失败都由作用域守卫关闭已打开的资源。
  auto close_db = make_scope_guard([&] {
    if (!mounted) {
      _close_db_and_around();
    }
  });

  // 先升级存储元数据，再按当前格式加载集合。
  r = _upgrade_super();
  if (r < 0) {
    return r;
  }

  // The recovery process for allocation-map needs to open collection early
  // 为已有集合恢复内存节点和排序器。
  r = _open_collections();
  if (r < 0) {
    return r;
  }
  auto shutdown_cache = make_scope_guard([&] {
    if (!mounted) {
      _shutdown_cache();
    }
  });

  r = _reload_logger();
  if (r < 0) {
    return r;
  }

  // 数据库与集合就绪后启动同步、收尾和回调线程。
  _kv_start();
  auto stop_kv = make_scope_guard([&] {
    if (!mounted) {
      _kv_stop();
    }
  });

  mempool_thread.init();

  if ((!per_pool_stat_collection || per_pool_omap != OMAP_PER_PG) &&
    cct->_conf->bluestore_fsck_quick_fix_on_mount == true) {

    auto was_per_pool_omap = per_pool_omap;

    dout(1) << __func__ << " quick-fix on mount" << dendl;
    _fsck_on_open(FSCK_SHALLOW, true, nullptr);

    //set again as hopefully it has been fixed
    if (was_per_pool_omap != OMAP_PER_PG) {
      _set_per_pool_omap();
    }
  }

  if (bluefs && cct->_conf.get_val<bool>("bluefs_spillover_cleaner")) {
    bluefs->spillover_cleaner_start();
  }

  claim_range_stress_thread.init();

  // 最后发布挂载成功，取消前面各层守卫的失败清理。
  mounted = true;
  return 0;
}

// 卸载先排空在途事务，再关闭负责提交的线程和底层资源。
int BlueStore::umount()
{
  dout(5) << __func__ << dendl;
  ceph_assert(_kv_only || mounted);
  claim_range_stress_thread.shutdown();
  // 此时同步与收尾线程仍需运行，才能完成最后的延迟写和回收。
  _osr_drain_all();

  if (bluefs) {
    bluefs->spillover_cleaner_stop();
  }

  mounted = false;

  ceph_assert(alloc);

  if (!_kv_only) {
    mempool_thread.shutdown();
    dout(20) << __func__ << " stopping kv thread" << dendl;
    // 排空后停止数据库工作线程，等待已移交的回调执行完。
    _kv_stop();
    // skip cache cleanup step on fast shutdown
    // 快速关闭模式跳过常规缓存清空，数据库关闭仍会执行。
    if (likely(!m_fast_shutdown)) {
      _shutdown_cache();
    }
    dout(20) << __func__ << " closing" << dendl;
  }
  _close_db_and_around();
  // disable fsck on fast-shutdown
  if (cct->_conf->bluestore_fsck_on_umount && !m_fast_shutdown) {
    int rc = fsck(cct->_conf->bluestore_fsck_on_umount_deep);
    if (rc < 0)
      return rc;
    if (rc > 0) {
      derr << __func__ << " fsck found " << rc << " errors" << dendl;
      return -EIO;
    }
  }
  return 0;
}

int BlueStore::cold_open()
{
  return _open_db_and_around(true);
}

int BlueStore::cold_close()
{
  _close_db_and_around();
  return 0;
}

// derr wrapper to limit enormous output and avoid log flooding.
// Of limited use where such output is expected for now
#define fsck_derr(err_cnt, threshold) \
  if (err_cnt <= threshold) {         \
    bool need_skip_print = err_cnt == threshold; \
    derr

#define fsck_dendl \
    dendl;          \
    if (need_skip_print) \
      derr << "more error lines skipped..." << dendl; \
  }

int _fsck_sum_extents(
  const PExtentVector& extents,
  bool compressed,
  store_statfs_t& expected_statfs,
  BlueStore::pool_fsck_stats_t& pool_fsck_stat)
{
  for (auto e : extents) {
    if (!e.is_valid())
      continue;
    expected_statfs.allocated += e.length;
    pool_fsck_stat.allocated += e.length;
    if (compressed) {
      expected_statfs.data_compressed_allocated += e.length;
    }
  }
  return 0;
}

int BlueStore::_fsck_check_extents(
  std::string_view ctx_descr,
  const PExtentVector& extents,
  bool compressed,
  mempool_dynamic_bitset &used_blocks,
  uint64_t granularity,
  BlueStoreRepairer* repairer,
  store_statfs_t& expected_statfs,
  BlueStore::pool_fsck_stats_t& pool_fsck_stat,
  FSCKDepth depth)
{
  dout(30) << __func__ << " " << ctx_descr << ", extents " << extents << dendl;
  int errors = 0;
  for (auto e : extents) {
    if (!e.is_valid())
      continue;
    expected_statfs.allocated += e.length;
    pool_fsck_stat.allocated += e.length;
    if (compressed) {
      expected_statfs.data_compressed_allocated += e.length;
    }
    if (depth != FSCK_SHALLOW) {
      bool already = false;
      apply_for_bitset_range(
        e.offset, e.length, granularity, used_blocks,
        [&](uint64_t pos, mempool_dynamic_bitset &bs) {
	  if (bs.test(pos)) {
	    if (repairer) {
	      repairer->note_misreference(
	        pos * min_alloc_size, min_alloc_size, !already);
	    }
            if (!already) {
              derr << __func__ << "::fsck error: " << ctx_descr << ", extent " << e
		   << " or a subset is already allocated (misreferenced)" << dendl;
	      ++errors;
	      already = true;
	    }
	  }
	  else
	    bs.set(pos);
        });

      if (e.end() > bdev->get_size()) {
        derr << "fsck error:  " << ctx_descr << ", extent " << e
	     << " past end of block device" << dendl;
        ++errors;
      }
    }
  }
  return errors;
}

void BlueStore::_fsck_check_statfs(
  const store_statfs_t& expected_statfs,
  const per_pool_statfs& expected_pool_statfs,
  int64_t& errors,
  int64_t& warnings,
  BlueStoreRepairer* repairer)
{
  string key;
  store_statfs_t actual_statfs;
  store_statfs_t s;
  {
    // make a copy
    per_pool_statfs my_expected_pool_statfs(expected_pool_statfs);
    auto op = osd_pools.begin();
    while (op != osd_pools.end()) {
      get_pool_stat_key(op->first, &key);
      op->second.publish(&s);
      auto it_expected = my_expected_pool_statfs.find(op->first);
      if (it_expected == my_expected_pool_statfs.end()) {
        auto op0 = op++;
        if (op0->second.is_empty()) {
          // It's OK to lack relevant empty statfs record
          continue;
        }
        derr << __func__ << "::fsck error: " << std::hex
             << "pool " << op0->first << " has got no statfs to match against: "
             << s
             << std::dec << dendl;
        ++errors;
        if (repairer) {
          osd_pools.erase(op0);
          repairer->remove_key(db, PREFIX_STAT, key);
        }
      } else {
        if (!(s == it_expected->second)) {
          derr << "fsck error: actual " << s
	       << " != expected " << it_expected->second
	       << " for pool "
	       << std::hex << op->first << std::dec << dendl;
	  ++errors;
	  if (repairer) {
	    // repair in-memory in a hope this would be flushed properly on shutdown
	    s = it_expected->second;
	    op->second = it_expected->second;
	    repairer->fix_statfs(db, key, it_expected->second);
	  }
	}
        actual_statfs.add(s);
        my_expected_pool_statfs.erase(it_expected);
        ++op;
      }
    }
    // check stats that lack matching entities in osd_pools
    for (auto &p : my_expected_pool_statfs) {
      if (p.second.is_zero()) {
        // It's OK to lack relevant empty statfs record
        continue;
      }
      get_pool_stat_key(p.first, &key);
      derr << __func__ << "::fsck error: " << std::hex
           << "pool " << p.first << " has got no actual statfs: "
           << std::dec << p.second
           << dendl;
      ++errors;
      if (repairer) {
	osd_pools[p.first] = p.second;
        repairer->fix_statfs(db, key, p.second);
        actual_statfs.add(p.second);
      }
    }
  }
  // process global statfs
  if (repairer) {
    if (!per_pool_stat_collection) {
      // by virtue of running this method, we correct the top-level
      // error of having global stats
      repairer->remove_key(db, PREFIX_STAT, BLUESTORE_GLOBAL_STATFS_KEY);
      per_pool_stat_collection = true;
    }
    vstatfs = actual_statfs;
    dout(20) << __func__ << " setting vstatfs to " << actual_statfs << dendl;
  } else if (!per_pool_stat_collection) {
    // check global stats only if fscking (not repairing) w/o per-pool stats
    vstatfs.publish(&s);
    if (!(s == expected_statfs)) {
      derr << "fsck error: actual " << s
           << " != expected " << expected_statfs << dendl;
      ++errors;
    }
  }
}

void BlueStore::_fsck_foreach_shared_blob(
  std::function< bool (coll_t, ghobject_t, uint64_t, const bluestore_blob_t&)> cb) {
  auto it = db->get_iterator(PREFIX_OBJ, KeyValueDB::ITERATOR_NOCACHE);
  if (it) {
    CollectionRef c;
    spg_t pgid;
    for (it->lower_bound(string()); it->valid(); it->next()) {
      dout(30) << __func__ << " key "
	       << pretty_binary_string(it->key())
	       << dendl;
      if (is_extent_shard_key(it->key())) {
	continue;
      }

      ghobject_t oid;
      int r = get_key_object(it->key(), &oid);
      if (r < 0) {
	continue;
      }

      if (!c ||
	  oid.shard_id != pgid.shard ||
	  oid.hobj.get_logical_pool() != (int64_t)pgid.pool() ||
	  !c->contains(oid)) {
	c = nullptr;
	for (auto& p : coll_map) {
	  if (p.second->contains(oid)) {
	    c = p.second;
	    break;
	  }
	}
	if (!c) {
	  continue;
	}
      }
      dout(20) << __func__
	       << " inspecting shared blob refs for col:" << c->cid
	       << " obj:" << oid
	       << dendl;

      OnodeRef o;
      try {
        bluestore_decode::throwing_guard g;
        o.reset(Onode::create_decode(c, oid, it->key(), it->value(), false, segment_size != 0));
        o->extent_map.fault_range(db, 0, OBJECT_MAX_SIZE);
      } catch (const ceph::buffer::error& e) {
        derr << "fsck error: " << oid << " corrupted onode encoding: "
             << e.what() << dendl;
        continue;     // already reported by the shallow pass; skip here
      }

      _dump_onode<30>(cct, *o);

      mempool::bluestore_fsck::set<BlobRef> passed_sbs;
      for (auto& e : o->extent_map.extent_map) {
	auto& b = e.blob->get_blob();
	if (b.is_shared() && passed_sbs.count(e.blob) == 0) {
	  auto sbid = e.blob->get_sbid();
	  if (cb(c->cid, oid, sbid, b) == false) {
	    goto stop_iterating;
	  }
	  passed_sbs.emplace(e.blob);
	}
      } // for ... extent_map
    } // for ... it->valid
  } //if (it(PREFIX_OBJ))
 stop_iterating:;
}

void BlueStore::_fsck_repair_shared_blobs(
  BlueStoreRepairer& repairer,
  shared_blob_2hash_tracker_t& sb_ref_counts,
  sb_info_space_efficient_map_t& sb_info)
{
  auto sb_ref_mismatches = sb_ref_counts.count_non_zero();
  dout(1) << __func__ << " repairing shared_blobs, ref mismatch estimate: "
	  << sb_ref_mismatches << dendl;
  if (!sb_ref_mismatches) // not expected to succeed, just in case
    return;

  mempool::bluestore_fsck::map<uint64_t, bluestore_extent_ref_map_t> refs_map;

  // first iteration over objects to identify all the broken sbids
  _fsck_foreach_shared_blob( [&](coll_t cid,
                           ghobject_t oid,
                           uint64_t sbid,
                           const bluestore_blob_t& b) {
    auto it = refs_map.lower_bound(sbid);
    if(it != refs_map.end() && it->first == sbid) {
      return true;
    }
    for (auto& p : b.get_extents()) {
      if (p.is_valid() &&
	  !sb_ref_counts.test_all_zero_range(sbid,
					     p.offset,
					     p.length)) {
	refs_map.emplace_hint(it, sbid, bluestore_extent_ref_map_t());
        dout(20) << __func__
                 << " broken shared blob found for col:" << cid
	         << " obj:" << oid
	         << " sbid 0x" << std::hex << sbid << std::dec
	         << dendl;
	break;
      }
    }
    return true;
  });

  // second iteration over objects to build new ref map for the broken sbids
  _fsck_foreach_shared_blob( [&](coll_t cid,
                           ghobject_t oid,
                           uint64_t sbid,
                           const bluestore_blob_t& b) {
    auto it = refs_map.find(sbid);
    if(it == refs_map.end()) {
      return true;
    }
    // every valid pextent holds a reference
    for (auto& p : b.get_extents()) {
      if (p.is_valid()) {
	it->second.get(p.offset, p.length);
      }
    }
    return true;
  });

  // update shared blob records
  auto ref_it = refs_map.begin();
  while (ref_it != refs_map.end()) {
    size_t cnt = 0;
    const size_t max_transactions = 4096;
    KeyValueDB::Transaction txn = db->get_transaction();
    for (cnt = 0;
      cnt < max_transactions && ref_it != refs_map.end();
      ref_it++) {
      auto sbid = ref_it->first;
      dout(20) << __func__ << " repaired shared_blob 0x"
	<< std::hex << sbid << std::dec
	<< ref_it->second << dendl;
      repairer.fix_shared_blob(txn, sbid, &ref_it->second, 0);
      cnt++;
    }
    if (cnt) {
      db->submit_transaction_sync(txn);
      cnt = 0;
    }
  }
  // remove stray shared blob records
  size_t cnt = 0;
  const size_t max_transactions = 4096;
  KeyValueDB::Transaction txn = db->get_transaction();
  sb_info.foreach_stray([&](const sb_info_t& sbi) {
    auto sbid = sbi.get_sbid();
    dout(20) << __func__ << " removing stray shared_blob 0x"
      << std::hex << sbid << std::dec
      << dendl;
    repairer.fix_shared_blob(txn, sbid, nullptr, 0);
    cnt++;
    if (cnt >= max_transactions) {}
      db->submit_transaction_sync(txn);
      txn = db->get_transaction();
      cnt = 0;
    });
  if (cnt > 0) {
    db->submit_transaction_sync(txn);
  }

  // amount of repairs to report to be equal to previously
  // determined error estimation, not the actual number of updated shared blobs
  repairer.inc_repaired(sb_ref_mismatches);
}

BlueStore::OnodeRef BlueStore::fsck_check_objects_shallow(
  BlueStore::FSCKDepth depth,
  int64_t pool_id,
  BlueStore::CollectionRef c,
  const ghobject_t& oid,
  const string& key,
  const bufferlist& value,
  mempool::bluestore_fsck::list<string>* expecting_shards,
  map<BlobRef, bluestore_blob_t::unused_t>* referenced,
  BlueStore::FSCK_ObjectCtx& ctx)
{
  auto& errors = ctx.errors;
  auto& num_objects = ctx.num_objects;
  auto& num_extents = ctx.num_extents;
  auto& num_blobs = ctx.num_blobs;
  auto& num_sharded_objects = ctx.num_sharded_objects;
  auto& num_spanning_blobs = ctx.num_spanning_blobs;
  auto used_blocks = ctx.used_blocks;
  auto sb_info_lock = ctx.sb_info_lock;
  auto& sb_info = ctx.sb_info;
  auto& sb_ref_counts = ctx.sb_ref_counts;
  auto repairer = ctx.repairer;
  pool_fsck_stats_t* pool_fsck_stat =
    &ctx.per_pool_fsck_stats[c->cid.is_pg() ? c->cid.pool() : META_POOL_ID];

  store_statfs_t* res_statfs = (per_pool_stat_collection || repairer) ?
    &ctx.expected_pool_statfs[pool_id] :
    &ctx.expected_store_statfs;


  dout(10) << __func__ << "  " << oid << dendl;
  OnodeRef o;
  try {
    bluestore_decode::throwing_guard g;
    o.reset(Onode::create_decode(c, oid, key, value, false, segment_size != 0));
    o->extent_map.fault_range(db, 0, OBJECT_MAX_SIZE);
  } catch (const ceph::buffer::error& e) {
    derr << "fsck error: " << oid << " corrupted onode encoding: "
         << e.what() << dendl;
    ++errors;
    // NOTE(https://tracker.ceph.com/issues/77325): report-only. Physically
    // removing the onode key would orphan its blocks — the extent map is
    // undecodable, so fsck can't reclaim them (leaked extents + statfs drift).
    // Removal/logical -EIO reclamation is the follow-up.
    return OnodeRef();
  }
  ++num_objects;
  ++pool_fsck_stat->num_objects;
  num_spanning_blobs += o->extent_map.spanning_blob_map.size();
  _dump_onode<30>(cct, *o);

  // shards
  if (!o->extent_map.shards.empty()) {
    ++num_sharded_objects;
    if (depth != FSCK_SHALLOW) {
      ceph_assert(expecting_shards);
      for (auto& s : o->extent_map.shards) {
        dout(20) << __func__ << "    shard " << *s.shard_info << dendl;
        expecting_shards->push_back(string());
        get_extent_shard_key(o->key, s.shard_info->offset,
          &expecting_shards->back());
        if (s.shard_info->offset >= o->onode.size) {
          derr << "fsck error: " << oid << " shard 0x" << std::hex
            << s.shard_info->offset << " past EOF at 0x" << o->onode.size
            << std::dec << dendl;
          ++errors;
        }
      }
    }
  }

  // lextents
  uint64_t pos = 0;
  mempool::bluestore_fsck::map<BlobRef,
    bluestore_blob_use_tracker_t> ref_map;
  for (auto& l : o->extent_map.extent_map) {
    dout(20) << __func__ << "    " << l << dendl;
    if (l.logical_offset < pos) {
      derr << "fsck error: " << oid << " lextent at 0x"
        << std::hex << l.logical_offset
        << " overlaps with the previous, which ends at 0x" << pos
        << std::dec << dendl;
      ++errors;
    }
    if (depth != FSCK_SHALLOW &&
      o->extent_map.spans_shard(l.logical_offset, l.length)) {
      derr << "fsck error: " << oid << " lextent at 0x"
        << std::hex << l.logical_offset << "~" << l.length
        << " spans a shard boundary"
        << std::dec << dendl;
      ++errors;
    }
    pos = l.logical_offset + l.length;
    res_statfs->data_stored += l.length;
    pool_fsck_stat->stored += l.length;
    ceph_assert(l.blob);
    const bluestore_blob_t& blob = l.blob->get_blob();

    auto& ref = ref_map[l.blob];
    if (ref.is_empty()) {
      uint32_t min_release_size = blob.get_release_size(min_alloc_size);
      uint32_t l = blob.get_logical_length();
      ref.init(l, min_release_size);
    }
    ref.get(
      l.blob_offset,
      l.length);
    ++num_extents;
    if (depth != FSCK_SHALLOW &&
      blob.has_unused()) {
      ceph_assert(referenced);
      auto p = referenced->find(l.blob);
      bluestore_blob_t::unused_t* pu;
      if (p == referenced->end()) {
        pu = &(*referenced)[l.blob];
      }
      else {
        pu = &p->second;
      }
      uint64_t blob_len = blob.get_logical_length();
      ceph_assert((blob_len % (sizeof(*pu) * 8)) == 0);
      ceph_assert(l.blob_offset + l.length <= blob_len);
      uint64_t chunk_size = blob_len / (sizeof(*pu) * 8);
      uint64_t start = l.blob_offset / chunk_size;
      uint64_t end =
        round_up_to(l.blob_offset + l.length, chunk_size) / chunk_size;
      for (auto i = start; i < end; ++i) {
        (*pu) |= (1u << i);
      }
    }
  } //for (auto& l : o->extent_map.extent_map)

  for (auto& i : ref_map) {
    ++num_blobs;
    const bluestore_blob_t& blob = i.first->get_blob();
    bool equal =
      depth == FSCK_SHALLOW ? true :
      i.first->get_blob_use_tracker().equal(i.second);
    if (!equal) {
      derr << "fsck error: " << oid << " blob " << *i.first
        << " doesn't match expected ref_map " << i.second << dendl;
      ++errors;
    }
    if (blob.is_compressed()) {
      res_statfs->data_compressed += blob.get_compressed_payload_length();
      res_statfs->data_compressed_original +=
        i.first->get_referenced_bytes();
    }
    if (depth != FSCK_SHALLOW && repairer) {
      for (auto e : blob.get_extents()) {
	if (!e.is_valid())
	  continue;
	repairer->set_space_used(e.offset, e.length, c->cid, oid);
      }
    }
    if (blob.is_shared()) {
      if (i.first->get_sbid() > blobid_max) {
        derr << "fsck error: " << oid << " blob " << blob
          << " sbid " << i.first->get_sbid() << " > blobid_max "
          << blobid_max << dendl;
        ++errors;
      } else if (i.first->get_sbid() == 0) {
        derr << "fsck error: " << oid << " blob " << blob
          << " marked as shared but has uninitialized sbid"
          << dendl;
        ++errors;
      }
      // the below lock is optional and provided in multithreading mode only
      if (sb_info_lock) {
        sb_info_lock->lock();
      }
      auto sbid = i.first->get_sbid();
      sb_info_t& sbi = sb_info.add_or_adopt(i.first->get_sbid());
      ceph_assert(sbi.pool_id == sb_info_t::INVALID_POOL_ID ||
        sbi.pool_id == oid.hobj.get_logical_pool());
      sbi.pool_id = oid.hobj.get_logical_pool();
      bool compressed = blob.is_compressed();
      for (auto e : blob.get_extents()) {
        if (e.is_valid()) {
	  if (compressed) {
	    ceph_assert(sbi.allocated_chunks <= 0);
	    sbi.allocated_chunks -= (e.length >> min_alloc_size_order);
	  } else {
	    ceph_assert(sbi.allocated_chunks >= 0);
	    sbi.allocated_chunks += (e.length >> min_alloc_size_order);
	  }
	  sb_ref_counts.inc_range(sbid, e.offset, e.length, 1);
        }
      }
      if (sb_info_lock) {
        sb_info_lock->unlock();
      }
    } else if (depth != FSCK_SHALLOW) {
      ceph_assert(used_blocks);
      string ctx_descr = " oid " + stringify(oid);
      errors += _fsck_check_extents(ctx_descr,
	blob.get_extents(),
        blob.is_compressed(),
        *used_blocks,
        fm->get_alloc_size(),
        repairer,
        *res_statfs,
        *pool_fsck_stat,
        depth);
    } else {
      errors += _fsck_sum_extents(
        blob.get_extents(),
        blob.is_compressed(),
        *res_statfs,
        *pool_fsck_stat);
    }
  } // for (auto& i : ref_map)

  {
    auto &sbm = o->extent_map.spanning_blob_map;
    size_t broken = 0;
    BlobRef first_broken;
    for (auto it = sbm.begin(); it != sbm.end();) {
      auto it1 = it++;
      if (ref_map.count(it1->second) == 0) {
        if (!broken) {
          first_broken = it1->second;
          ++errors;
          derr << "fsck error:" << " stray spanning blob found:" << it1->first
               << dendl;
        }
        broken++;
        if (repairer) {
          sbm.erase(it1);
        }
      }
    }

    if (broken) {
      derr << "fsck error: " << oid << " - " << broken
           << " zombie spanning blob(s) found, the first one: "
           << *first_broken << dendl;
      if(repairer) {
        repairer->fix_spanning_blobs(
	  db,
	  [&](KeyValueDB::Transaction txn) {
	    _record_onode(o, txn);
	  });
      }
    }
  }

  if (o->onode.has_omap()) {
    _fsck_check_object_omap(depth, o, ctx);
  }

  return o;
}

class ShallowFSCKThreadPool : public ThreadPool
{
public:
  ShallowFSCKThreadPool(CephContext* cct_, std::string nm, std::string tn, int n) :
    ThreadPool(cct_, nm, tn, n) {
  }
  void worker(ThreadPool::WorkThread* wt) override {
    int next_wq = 0;
    while (!_stop) {
      next_wq %= work_queues.size();
      WorkQueue_ *wq = work_queues[next_wq++];

      void* item = wq->_void_dequeue();
      if (item) {
        processing++;
        TPHandle tp_handle(cct, nullptr, wq->timeout_interval.load(), wq->suicide_interval.load());
        wq->_void_process(item, tp_handle);
        processing--;
      }
    }
  }
  template <size_t BatchLen>
  struct FSCKWorkQueue : public ThreadPool::WorkQueue_
  {
    struct Entry {
      int64_t pool_id;
      BlueStore::CollectionRef c;
      ghobject_t oid;
      string key;
      bufferlist value;
    };
    struct Batch {
      std::atomic<size_t> running = { 0 };
      size_t entry_count = 0;
      std::array<Entry, BatchLen> entries;

      int64_t errors = 0;
      int64_t warnings = 0;
      uint64_t num_objects = 0;
      uint64_t num_extents = 0;
      uint64_t num_blobs = 0;
      uint64_t num_sharded_objects = 0;
      uint64_t num_spanning_blobs = 0;
      store_statfs_t expected_store_statfs;
      BlueStore::per_pool_statfs expected_pool_statfs;
      BlueStore::per_pool_fsck_stats_t per_pool_fsck_stats;
    };

    size_t batchCount;
    BlueStore* store = nullptr;

    ceph::mutex* sb_info_lock = nullptr;
    sb_info_space_efficient_map_t* sb_info = nullptr;
    shared_blob_2hash_tracker_t* sb_ref_counts = nullptr;
    BlueStoreRepairer* repairer = nullptr;

    Batch* batches = nullptr;
    size_t last_batch_pos = 0;
    bool batch_acquired = false;

    FSCKWorkQueue(std::string n,
                  size_t _batchCount,
                  BlueStore* _store,
                  ceph::mutex* _sb_info_lock,
                  sb_info_space_efficient_map_t& _sb_info,
		  shared_blob_2hash_tracker_t& _sb_ref_counts,
                  BlueStoreRepairer* _repairer) :
      WorkQueue_(n, ceph::timespan::zero(), ceph::timespan::zero()),
      batchCount(_batchCount),
      store(_store),
      sb_info_lock(_sb_info_lock),
      sb_info(&_sb_info),
      sb_ref_counts(&_sb_ref_counts),
      repairer(_repairer)
    {
      batches = new Batch[batchCount];
    }
    ~FSCKWorkQueue() {
      delete[] batches;
    }

    /// Remove all work items from the queue.
    void _clear() override {
      //do nothing
    }
    /// Check whether there is anything to do.
    bool _empty() override {
      ceph_abort();
    }

    /// Get the next work item to process.
    void* _void_dequeue() override {
      size_t pos = rand() % batchCount;
      size_t pos0 = pos;
      do {
        auto& batch = batches[pos];
        if (batch.running.fetch_add(1) == 0) {
          if (batch.entry_count) {
            return &batch;
          }
        }
        batch.running--;
        pos++;
        pos %= batchCount;
      } while (pos != pos0);
      return nullptr;
    }
    /** @brief Process the work item.
     * This function will be called several times in parallel
     * and must therefore be thread-safe. */
    void _void_process(void* item, TPHandle& handle) override {
      Batch* batch = (Batch*)item;

      BlueStore::FSCK_ObjectCtx ctx(
        batch->errors,
        batch->warnings,
        batch->num_objects,
        batch->num_extents,
        batch->num_blobs,
        batch->num_sharded_objects,
        batch->num_spanning_blobs,
        nullptr, // used_blocks
        nullptr, //used_omap_head
	nullptr,
        sb_info_lock,
        *sb_info,
	*sb_ref_counts,
        batch->expected_store_statfs,
        batch->expected_pool_statfs,
        batch->per_pool_fsck_stats,
        repairer);

      for (size_t i = 0; i < batch->entry_count; i++) {
        auto& entry = batch->entries[i];

        store->fsck_check_objects_shallow(
          BlueStore::FSCK_SHALLOW,
          entry.pool_id,
          entry.c,
          entry.oid,
          entry.key,
          entry.value,
          nullptr, // expecting_shards - this will need a protection if passed
          nullptr, // referenced
          ctx);
      }
      batch->entry_count = 0;
      batch->running--;
    }
    /** @brief Synchronously finish processing a work item.
     * This function is called after _void_process with the global thread pool lock held,
     * so at most one copy will execute simultaneously for a given thread pool.
     * It can be used for non-thread-safe finalization. */
    void _void_process_finish(void*) override {
      ceph_abort();
    }

    bool queue(
      int64_t pool_id,
      BlueStore::CollectionRef c,
      const ghobject_t& oid,
      const string& key,
      const bufferlist& value) {
      bool res = false;
      size_t pos0 = last_batch_pos;
      if (!batch_acquired) {
        do {
          auto& batch = batches[last_batch_pos];
          if (batch.running.fetch_add(1) == 0) {
            if (batch.entry_count < BatchLen) {
              batch_acquired = true;
              break;
            }
          }
          batch.running.fetch_sub(1);
          last_batch_pos++;
          last_batch_pos %= batchCount;
        } while (last_batch_pos != pos0);
      }
      if (batch_acquired) {
        auto& batch = batches[last_batch_pos];
        ceph_assert(batch.running);
        ceph_assert(batch.entry_count < BatchLen);

        auto& entry = batch.entries[batch.entry_count];
        entry.pool_id = pool_id;
        entry.c = c;
        entry.oid = oid;
        entry.key = key;
        entry.value = value;

        ++batch.entry_count;
        if (batch.entry_count == BatchLen) {
          batch_acquired = false;
          batch.running.fetch_sub(1);
          last_batch_pos++;
          last_batch_pos %= batchCount;
        }
        res = true;
      }
      return res;
    }

    void finalize(ThreadPool& tp,
                  BlueStore::FSCK_ObjectCtx& ctx) {
      if (batch_acquired) {
        auto& batch = batches[last_batch_pos];
        ceph_assert(batch.running);
        batch.running.fetch_sub(1);
      }
      tp.stop();

      for (size_t i = 0; i < batchCount; i++) {
        auto& batch = batches[i];

        //process leftovers if any
        if (batch.entry_count) {
          TPHandle tp_handle(store->cct,
            nullptr,
            timeout_interval.load(),
            suicide_interval.load());
          ceph_assert(batch.running == 0);

          batch.running++; // just to be on-par with the regular call
          _void_process(&batch, tp_handle);
        }
        ceph_assert(batch.entry_count == 0);

        ctx.errors += batch.errors;
        ctx.warnings += batch.warnings;
        ctx.num_objects += batch.num_objects;
        ctx.num_extents += batch.num_extents;
        ctx.num_blobs += batch.num_blobs;
        ctx.num_sharded_objects += batch.num_sharded_objects;
        ctx.num_spanning_blobs += batch.num_spanning_blobs;

        ctx.expected_store_statfs.add(batch.expected_store_statfs);

        for (auto it = batch.expected_pool_statfs.begin();
          it != batch.expected_pool_statfs.end();
          it++) {
          ctx.expected_pool_statfs[it->first].add(it->second);
        }
        for (auto it = batch.per_pool_fsck_stats.begin();
          it != batch.per_pool_fsck_stats.end();
          it++) {
          ctx.per_pool_fsck_stats[it->first].add(it->second);
	}
      }
    }
  };
};

void BlueStore::_fsck_check_object_omap(FSCKDepth depth,
  OnodeRef& o,
  const BlueStore::FSCK_ObjectCtx& ctx)
{
  auto& errors = ctx.errors;
  auto& warnings = ctx.warnings;
  auto repairer = ctx.repairer;

  ceph_assert(o->onode.has_omap());
  if (!o->onode.is_perpool_omap() && !o->onode.is_pgmeta_omap()) {
    if (per_pool_omap == OMAP_PER_POOL) {
      fsck_derr(errors, MAX_FSCK_ERROR_LINES)
        << "fsck error: " << o->oid
        << " has omap that is not per-pool or pgmeta"
        << fsck_dendl;
      ++errors;
    } else {
      const char* w;
      int64_t num;
      if (cct->_conf->bluestore_fsck_error_on_no_per_pool_omap) {
        ++errors;
        num = errors;
        w = "error";
      } else {
        ++warnings;
        num = warnings;
        w = "warning";
      }
      fsck_derr(num, MAX_FSCK_ERROR_LINES)
        << "fsck " << w << ": " << o->oid
        << " has omap that is not per-pool or pgmeta"
        << fsck_dendl;
    }
  } else if (!o->onode.is_perpg_omap() && !o->onode.is_pgmeta_omap()) {
    if (per_pool_omap == OMAP_PER_PG) {
      fsck_derr(errors, MAX_FSCK_ERROR_LINES)
        << "fsck error: " << o->oid
        << " has omap that is not per-pg or pgmeta"
        << fsck_dendl;
      ++errors;
    } else {
      const char* w;
      int64_t num;
      if (cct->_conf->bluestore_fsck_error_on_no_per_pg_omap) {
        ++errors;
        num = errors;
        w = "error";
      } else {
        ++warnings;
        num = warnings;
        w = "warning";
      }
      fsck_derr(num, MAX_FSCK_ERROR_LINES)
        << "fsck " << w << ": " << o->oid
        << " has omap that is not per-pg or pgmeta"
        << fsck_dendl;
    }
  }
  if (repairer &&
    !o->onode.is_perpg_omap() &&
    !o->onode.is_pgmeta_omap()) {
    dout(10) << "fsck converting " << o->oid << " omap to per-pg" << dendl;
    bufferlist header;
    map<string, bufferlist> kv;
    {
      KeyValueDB::Transaction txn = db->get_transaction();
      uint64_t txn_cost = 0;
      const string& prefix = Onode::calc_omap_prefix(o->onode.flags);
      uint8_t new_flags = o->onode.flags |
	bluestore_onode_t::FLAG_PERPOOL_OMAP |
	bluestore_onode_t::FLAG_PERPG_OMAP;
      const string& new_omap_prefix = Onode::calc_omap_prefix(new_flags);

      KeyValueDB::Iterator it = db->get_iterator(prefix);
      string head, tail;
      o->get_omap_header(&head);
      o->get_omap_tail(&tail);
      it->lower_bound(head);
      // head
      if (it->valid() && it->key() == head) {
	dout(30) << __func__ << "  got header" << dendl;
	header = it->value();
	if (header.length()) {
	  string new_head;
	  Onode::calc_omap_header(new_flags, o.get(), &new_head);
	  txn->set(new_omap_prefix, new_head, header);
	  txn_cost += new_head.length() + header.length();
	}
	it->next();
      }
      // tail
      {
	string new_tail;
	Onode::calc_omap_tail(new_flags, o.get(), &new_tail);
	bufferlist empty;
	txn->set(new_omap_prefix, new_tail, empty);
	txn_cost += new_tail.length() + new_tail.length();
      }
      // values
      string final_key;
      Onode::calc_omap_key(new_flags, o.get(), string(), &final_key);
      size_t base_key_len = final_key.size();
      while (it->valid() && it->key() < tail) {
	string user_key;
	o->decode_omap_key(it->key(), &user_key);
	dout(20) << __func__ << "  got " << pretty_binary_string(it->key())
	  << " -> " << user_key << dendl;

	final_key.resize(base_key_len);
	final_key += user_key;
	auto v = it->value();
	txn->set(new_omap_prefix, final_key, v);
	txn_cost += final_key.length() + v.length();

	// submit a portion if cost exceeds 16MB
	if (txn_cost >= 16 * (1 << 20) ) {
	  db->submit_transaction_sync(txn);
	  txn = db->get_transaction();
	  txn_cost = 0;
	}
	it->next();
      }
      if (txn_cost > 0) {
	db->submit_transaction_sync(txn);
      }
    }
    // finalize: remove legacy data
    {
      KeyValueDB::Transaction txn = db->get_transaction();
      // remove old keys
      const string& old_omap_prefix = o->get_omap_prefix();
      string old_head, old_tail;
      o->get_omap_header(&old_head);
      o->get_omap_tail(&old_tail);
      txn->rm_range_keys(old_omap_prefix, old_head, old_tail);
      txn->rmkey(old_omap_prefix, old_tail);
      // set flag
      o->onode.set_flag(bluestore_onode_t::FLAG_PERPOOL_OMAP | bluestore_onode_t::FLAG_PERPG_OMAP);
      _record_onode(o, txn);
      db->submit_transaction_sync(txn);
      repairer->inc_repaired();
      repairer->request_compaction();
    }
  }
}

void BlueStore::_fsck_check_objects(
  FSCKDepth depth,
  BlueStore::FSCK_ObjectCtx& ctx)
{
  auto& errors = ctx.errors;
  auto sb_info_lock = ctx.sb_info_lock;
  auto& sb_info = ctx.sb_info;
  auto& sb_ref_counts = ctx.sb_ref_counts;
  auto repairer = ctx.repairer;

  uint64_t_btree_t used_nids;

  size_t processed_myself = 0;

  auto it = db->get_iterator(PREFIX_OBJ, KeyValueDB::ITERATOR_NOCACHE);
  mempool::bluestore_fsck::list<string> expecting_shards;
  if (it) {
    const size_t thread_count = cct->_conf->bluestore_fsck_quick_fix_threads;
    typedef ShallowFSCKThreadPool::FSCKWorkQueue<256> WQ;
    std::unique_ptr<WQ> wq(
      new WQ(
        "FSCKWorkQueue",
        (thread_count ? : 1) * 32,
        this,
        sb_info_lock,
        sb_info,
	sb_ref_counts,
        repairer));

    ShallowFSCKThreadPool thread_pool(cct, "ShallowFSCKThreadPool", "ShallowFSCK", thread_count);

    thread_pool.add_work_queue(wq.get());
    if (depth == FSCK_SHALLOW && thread_count > 0) {
      //not the best place but let's check anyway
      ceph_assert(sb_info_lock);
      thread_pool.start();
    }

    // fill global if not overriden below
    CollectionRef c;
    int64_t pool_id = -1;
    spg_t pgid;
    for (it->lower_bound(string()); it->valid(); it->next()) {
      dout(30) << __func__ << " key "
        << pretty_binary_string(it->key()) << dendl;
      if (is_extent_shard_key(it->key())) {
        if (depth == FSCK_SHALLOW) {
          continue;
        }
        while (!expecting_shards.empty() &&
          expecting_shards.front() < it->key()) {
          derr << "fsck error: missing shard key "
            << pretty_binary_string(expecting_shards.front())
            << dendl;
          ++errors;
          expecting_shards.pop_front();
        }
        if (!expecting_shards.empty() &&
          expecting_shards.front() == it->key()) {
          // all good
          expecting_shards.pop_front();
          continue;
        }

        uint32_t offset;
        string okey;
        get_key_extent_shard(it->key(), &okey, &offset);
        derr << "fsck error: stray shard 0x" << std::hex << offset
          << std::dec << dendl;
        if (expecting_shards.empty()) {
          derr << "fsck error: " << pretty_binary_string(it->key())
            << " is unexpected" << dendl;
          ++errors;
          if (repairer) {
            repairer->remove_key(db, PREFIX_OBJ, it->key());
          }
          continue;
        }
        if (expecting_shards.front() > it->key()) {
          derr << "fsck error:   saw " << pretty_binary_string(it->key())
            << dendl;
          derr << "fsck error:   exp "
            << pretty_binary_string(expecting_shards.front()) << dendl;
          ++errors;
          if (repairer) {
            repairer->remove_key(db, PREFIX_OBJ, it->key());
          }
        }
        continue;
      }

      ghobject_t oid;
      int r = get_key_object(it->key(), &oid);
      if (r < 0) {
        derr << "fsck error: bad object key "
          << pretty_binary_string(it->key()) << dendl;
        ++errors;
        continue;
      }
      if (!c ||
        oid.shard_id != pgid.shard ||
        oid.hobj.get_logical_pool() != (int64_t)pgid.pool() ||
        !c->contains(oid)) {
        c = nullptr;
        for (auto& p : coll_map) {
          if (p.second->contains(oid)) {
            c = p.second;
            break;
          }
        }
        if (!c) {
          derr << "fsck error: stray object " << oid
            << " not owned by any collection" << dendl;
          ++errors;
          continue;
        }
        pool_id = c->cid.is_pg(&pgid) ? pgid.pool() : META_POOL_ID;
        dout(20) << __func__ << "  collection " << c->cid << " " << c->cnode
          << dendl;
      }

      if (depth != FSCK_SHALLOW &&
        !expecting_shards.empty()) {
        for (auto& k : expecting_shards) {
          derr << "fsck error: missing shard key "
            << pretty_binary_string(k) << dendl;
        }
        ++errors;
        expecting_shards.clear();
      }

      bool queued = false;
      if (depth == FSCK_SHALLOW && thread_count > 0) {
        queued = wq->queue(
          pool_id,
          c,
          oid,
          it->key(),
          it->value());
      }
      OnodeRef o;
      map<BlobRef, bluestore_blob_t::unused_t> referenced;

      if (!queued) {
        ++processed_myself;
         o = fsck_check_objects_shallow(
          depth,
          pool_id,
          c,
          oid,
          it->key(),
          it->value(),
          &expecting_shards,
          &referenced,
          ctx);
      }

      if (depth != FSCK_SHALLOW) {
        if (!o) {
          // corrupted onode encoding: reported and skipped by the shallow check
          continue;
        }
        if (o->onode.nid) {
          if (o->onode.nid > nid_max) {
            derr << "fsck error: " << oid << " nid " << o->onode.nid
              << " > nid_max " << nid_max << dendl;
            ++errors;
          }
          if (used_nids.count(o->onode.nid)) {
            derr << "fsck error: " << oid << " nid " << o->onode.nid
              << " already in use" << dendl;
            ++errors;
            continue; // go for next object
          }
          used_nids.insert(o->onode.nid);
        }
        for (auto& i : referenced) {
          dout(20) << __func__ << "  referenced 0x" << std::hex << i.second
            << std::dec << " for " << *i.first << dendl;
          const bluestore_blob_t& blob = i.first->get_blob();
          if (i.second & blob.unused) {
            derr << "fsck error: " << oid << " blob claims unused 0x"
              << std::hex << blob.unused
              << " but extents reference 0x" << i.second << std::dec
              << " on blob " << *i.first << dendl;
            ++errors;
          }
          if (blob.has_csum()) {
            uint64_t blob_len = blob.get_logical_length();
            uint64_t unused_chunk_size = blob_len / (sizeof(blob.unused) * 8);
            unsigned csum_count = blob.get_csum_count();
            unsigned csum_chunk_size = blob.get_csum_chunk_size();
            for (unsigned p = 0; p < csum_count; ++p) {
              unsigned pos = p * csum_chunk_size;
              unsigned firstbit = pos / unused_chunk_size;    // [firstbit,lastbit]
              unsigned lastbit = (pos + csum_chunk_size - 1) / unused_chunk_size;
              unsigned mask = 1u << firstbit;
              for (unsigned b = firstbit + 1; b <= lastbit; ++b) {
                mask |= 1u << b;
              }
              if ((blob.unused & mask) == mask) {
                // this csum chunk region is marked unused
                if (blob.get_csum_item(p) != 0) {
                  derr << "fsck error: " << oid
                    << " blob claims csum chunk 0x" << std::hex << pos
                    << "~" << csum_chunk_size
                    << " is unused (mask 0x" << mask << " of unused 0x"
                    << blob.unused << ") but csum is non-zero 0x"
                    << blob.get_csum_item(p) << std::dec << " on blob "
                    << *i.first << dendl;
                  ++errors;
                }
              }
            }
          }
        }
        // omap
        if (o->onode.has_omap()) {
          ceph_assert(ctx.used_omap_head);
          if (ctx.used_omap_head->count(o->onode.nid)) {
            derr << "fsck error: " << o->oid << " omap_head " << o->onode.nid
                 << " already in use" << dendl;
            ++errors;
          } else {
            ctx.used_omap_head->insert(o->onode.nid);
          }
        } // if (o->onode.has_omap())
        if (depth == FSCK_DEEP) {
          bufferlist bl;
          uint64_t max_read_block = cct->_conf->bluestore_fsck_read_bytes_cap;
          uint64_t offset = 0;
          do {
            uint64_t l = std::min(uint64_t(o->onode.size - offset), max_read_block);
            int r = _do_read(c.get(), o, offset, l, bl,
              CEPH_OSD_OP_FLAG_FADVISE_NOCACHE);
            if (r < 0) {
              ++errors;
              derr << "fsck error: " << oid << std::hex
                << " error during read: "
                << " " << offset << "~" << l
                << " " << cpp_strerror(r) << std::dec
                << dendl;
              break;
            }
            offset += l;
          } while (offset < o->onode.size);
        } // deep
      } //if (depth != FSCK_SHALLOW)
    } // for (it->lower_bound(string()); it->valid(); it->next())
    if (depth == FSCK_SHALLOW && thread_count > 0) {
      wq->finalize(thread_pool, ctx);
      if (processed_myself) {
        // may be needs more threads?
        dout(0) << __func__ << " partial offload"
                << ", done myself " << processed_myself
                << " of " << ctx.num_objects
                << "objects, threads " << thread_count
                << dendl;
      }
    }
  } // if (it)
}
/**
An overview for currently implemented repair logics 
performed in fsck in two stages: detection(+preparation) and commit.
Detection stage (in processing order):
  (Issue -> Repair action to schedule)
  - Detect undecodable keys for Shared Blobs -> Remove
  - Detect undecodable records for Shared Blobs -> Remove 
    (might trigger missed Shared Blob detection below)
  - Detect stray records for Shared Blobs -> Remove
  - Detect misreferenced pextents -> Fix
    Prepare Bloom-like filter to track cid/oid -> pextent 
    Prepare list of extents that are improperly referenced
    Enumerate Onode records that might use 'misreferenced' pextents
    (Bloom-like filter applied to reduce computation)
      Per each questinable Onode enumerate all blobs and identify broken ones 
      (i.e. blobs having 'misreferences')
      Rewrite each broken blob data by allocating another extents and 
      copying data there
      If blob is shared - unshare it and mark corresponding Shared Blob 
      for removal
      Release previously allocated space
      Update Extent Map
  - Detect missed Shared Blobs -> Recreate
  - Detect undecodable deferred transaction -> Remove
  - Detect Freelist Manager's 'false free' entries -> Mark as used
  - Detect Freelist Manager's leaked entries -> Mark as free
  - Detect statfs inconsistency - Update
  Commit stage (separate DB commit per each step):
  - Apply leaked FM entries fix
  - Apply 'false free' FM entries fix
  - Apply 'Remove' actions
  - Apply fix for misreference pextents
  - Apply Shared Blob recreate 
    (can be merged with the step above if misreferences were dectected)
  - Apply StatFS update
*/
int BlueStore::_fsck(BlueStore::FSCKDepth depth, bool repair, bluestore_stats_t *store_stats)
{
  dout(5) << __func__
    << (repair ? " repair" : " check")
    << (depth == FSCK_DEEP ? " (deep)" :
      depth == FSCK_SHALLOW ? " (shallow)" : " (regular)")
    << dendl;

  // hack - sanitize check for bdev label
  bluestore_bdev_label_require_all = false;
  auto restore_option = make_scope_guard([&] {
    bluestore_bdev_label_require_all = cct->_conf.get_val<bool>("bluestore_bdev_label_require_all");
  });

  // in deep mode we need R/W write access to be able to replay deferred ops
  const bool read_only = !(repair || depth == FSCK_DEEP);
  int r = _open_db_and_around(
    read_only, false,
    read_only ? alloc_recovery_policy_t::tolerate_corrupt_onodes
              : alloc_recovery_policy_t::strict,
    !read_only);
  if (r < 0) {
    return r;
  }
  auto close_db = make_scope_guard([&] {
    _close_db_and_around();
  });

  if (!read_only) {
    r = _upgrade_super();
    if (r < 0) {
      return r;
    }
  }

  // NullFreelistManager needs to open collection early
  r = _open_collections();
  if (r < 0) {
    return r;
  }

  mempool_thread.init();
  auto stop_mempool = make_scope_guard([&] {
    mempool_thread.shutdown();
    _shutdown_cache();
  });
  return _fsck_on_open(depth, repair, store_stats);
}

int BlueStore::revert_wal_to_plain() {
  int r = cold_open();
  if (r != 0) {
    dout(1) << __func__ << "failed to open db / allocator" << dendl;
    goto out;
  }
  bluefs->revert_wal_to_plain();
  cold_close();
  out:
  return r;
}

int BlueStore::_fsck_on_open(BlueStore::FSCKDepth depth, bool repair, bluestore_stats_t *store_stats)
{
  uint64_t sb_hash_size = uint64_t(
    cct->_conf.get_val<Option::size_t>("osd_memory_target") *
    cct->_conf.get_val<double>(
      "bluestore_fsck_shared_blob_tracker_size"));

  dout(1) << __func__
	  << " <<<START>>>"
	  << (repair ? " repair" : " check")
	  << (depth == FSCK_DEEP ? " (deep)" :
                depth == FSCK_SHALLOW ? " (shallow)" : " (regular)")
          << " start sb_tracker_hash_size:" << sb_hash_size
          << dendl;
  int64_t errors = 0;
  if (uint64_t skipped = alloc_recovery_skipped_onodes.load(); skipped > 0) {
    derr << __func__ << " " << skipped
         << " onode(s) skipped during allocation recovery" << dendl;
    errors += skipped;
  }
  int64_t warnings = 0;
  unsigned repaired = 0;

  std::vector<uint64_t> bdev_labels_broken;
  std::vector<uint64_t> bdev_labels_in_repair;
  uint64_t_btree_t used_omap_head;
  uint64_t_btree_t used_sbids;

  mempool_dynamic_bitset used_blocks, bluefs_used_blocks;
  KeyValueDB::Iterator it;
  store_statfs_t expected_store_statfs;
  per_pool_statfs expected_pool_statfs;
  per_pool_fsck_stats_t per_pool_fsck_stats;

  sb_info_space_efficient_map_t sb_info;
  shared_blob_2hash_tracker_t sb_ref_counts(
    sb_hash_size,
    min_alloc_size);
  size_t sb_ref_mismatches = 0;

  /// map of oid -> (first_)offset for each zone
  std::vector<std::unordered_map<ghobject_t, uint64_t>> zone_refs;   // FIXME: this may be a lot of RAM!

  uint64_t num_objects = 0;
  uint64_t num_extents = 0;
  uint64_t num_blobs = 0;
  uint64_t num_spanning_blobs = 0;
  uint64_t num_shared_blobs = 0;
  uint64_t num_sharded_objects = 0;
  BlueStoreRepairer repairer;

  auto alloc_size = fm->get_alloc_size();

  if (bdev->supported_bdev_label() && bdev_label_multi
    && bdev_label_valid_locations.empty()) {
    derr << __func__ << " fsck error: no valid block device label found" << dendl;
    return -EIO;
  }
  // Delayed action, we could not do it in _fsck().
  if (bdev->supported_bdev_label() && repair && !bdev_label_multi &&
    cct->_conf.get_val<bool>("bluestore_bdev_label_multi_upgrade")) {
    // upgrade to multi
    bdev_label.meta["multi"] = "yes";
    bdev_label.meta["epoch"] = "1";
    bdev_label_multi = true;
    bdev_labels_broken.push_back(BDEV_FIRST_LABEL_POSITION);
    errors++;
  }
  if (bdev->supported_bdev_label() && bdev_label_multi) {
    for (size_t i = 0; i < bdev_label_positions.size(); i++) {
      uint64_t location = bdev_label_positions[i];
      if (location + BDEV_LABEL_BLOCK_SIZE > bdev_label.size) {
        continue;
      }
      if (std::find(
        bdev_label_valid_locations.begin(),
        bdev_label_valid_locations.end(),
        location) == bdev_label_valid_locations.end()) {
        derr << "fsck error: bdev label at 0x" << std::hex << location << std::dec
             << " corrupted" << dendl;
        errors++;
        bdev_labels_broken.push_back(location);
      }
    }
    // We have to wait for allocations check to know if we can fix.
  }

  utime_t start = ceph_clock_now();

  _fsck_collections(&errors);
  used_blocks.resize(fm->get_alloc_units());

  if (bluefs) {
    interval_set<uint64_t> bluefs_extents;
    bluefs->foreach_block_extents(
      bluefs_layout.shared_bdev,
      [&](uint64_t start, uint32_t len) {
        apply_for_bitset_range(start, len, alloc_size, used_blocks,
          [&](uint64_t pos, mempool_dynamic_bitset& bs) {
            ceph_assert(pos < bs.size());
            bs.set(pos);
          }
        );
      }
    );
  }

  bluefs_used_blocks = used_blocks;

  if (bdev->supported_bdev_label() && bdev_label_multi) {
    // Forcibly mark regions of bdev label clones as used.
    // If an object happens to be using it we will get an error and a repair applied.
    // We can move away data only if it was allocated for object in BlueStore,
    // we are unable to move away BlueFS data.

    // skip first bdev label in this check
    for (uint64_t position : bdev_labels_broken) {
      uint64_t length = std::max<uint64_t>(BDEV_LABEL_BLOCK_SIZE, alloc_size);
      bool is_taken_by_bluefs = false;
      apply_for_bitset_range(position, length, alloc_size, bluefs_used_blocks,
        [&](uint64_t pos, mempool_dynamic_bitset& bs) {
          is_taken_by_bluefs |= bs.test(pos);
        }
      );
      if (is_taken_by_bluefs) {
        // We are unable to fix it.
        dout(1) << "fsck bdev label at 0x" << std::hex << position << std::dec
                <<  "taken by bluefs, cannot be fixed" << dendl;
      } else {
        // Mark blocks so we could move offending objects away.
        bdev_labels_in_repair.push_back(position);
      }
    }
    // Mark locations of those bdev labels that are not taken by bluefs.
    for (size_t i = 0; i < bdev_label_positions.size(); i++) {
      uint64_t position = bdev_label_positions[i];
      uint64_t length = std::max<uint64_t>(BDEV_LABEL_BLOCK_SIZE, alloc_size);
      if (position + length <= bdev_label.size) {
        apply_for_bitset_range(position, length, alloc_size, used_blocks,
          [&](uint64_t pos, mempool_dynamic_bitset& bs) {
            bs.set(pos);
          }
        );
      }
    }
  }

  apply_for_bitset_range(
    BDEV_FIRST_LABEL_POSITION, std::max<uint64_t>(min_alloc_size, SUPER_RESERVED), alloc_size, used_blocks,
    [&](uint64_t pos, mempool_dynamic_bitset &bs) {
      bs.set(pos);
    }
  );


  if (repair) {
    repairer.init_space_usage_tracker(
      bdev->get_size(),
      min_alloc_size);
  }

  if (bluefs) {
    int r = bluefs->fsck();
    if (r < 0) {
      return r;
    }
    if (r > 0)
      errors += r;
  }

  if (!per_pool_stat_collection) {
    const char *w;
    if (cct->_conf->bluestore_fsck_error_on_no_per_pool_stats) {
      w = "error";
      ++errors;
    } else {
      w = "warning";
      ++warnings;
    }
    derr << "fsck " << w << ": store not yet converted to per-pool stats"
	 << dendl;
  }
  if (per_pool_omap != OMAP_PER_PG) {
    const char *w;
    if (cct->_conf->bluestore_fsck_error_on_no_per_pool_omap) {
      w = "error";
      ++errors;
    } else {
      w = "warning";
      ++warnings;
    }
    derr << "fsck " << w << ": store not yet converted to per-pg omap"
	 << dendl;
  }

  if (g_conf()->bluestore_debug_fsck_abort) {
    dout(1) << __func__ << " debug abort" << dendl;
    goto out_scan;
  }

  dout(1) << __func__ << " checking shared_blobs (phase 1)" << dendl;
  it = db->get_iterator(PREFIX_SHARED_BLOB, KeyValueDB::ITERATOR_NOCACHE);
  if (it) {
    for (it->lower_bound(string()); it->valid(); it->next()) {
      string key = it->key();
      uint64_t sbid;
      if (get_key_shared_blob(key, &sbid) < 0) {
        // Failed to parse the key.
	// This gonna to be handled at the second stage
	continue;
      }
      bluestore_shared_blob_t shared_blob(sbid);
      bufferlist bl = it->value();
      auto blp = bl.cbegin();
      try {
	decode(shared_blob, blp);
      }
      catch (ceph::buffer::error& e) {
	// this gonna to be handled at the second stage
	continue;
      }
      dout(20) << __func__ << "  " << shared_blob << dendl;
      auto& sbi = sb_info.add_maybe_stray(sbid);

      // primarily to silent the 'unused' warning
      ceph_assert(sbi.pool_id == sb_info_t::INVALID_POOL_ID);

      for (auto& r : shared_blob.ref_map.ref_map) {
	sb_ref_counts.inc_range(
	  sbid,
	  r.first,
	  r.second.length,
	  -r.second.refs);
      }
    }
  } // if (it) //checking shared_blobs (phase1)

  // walk PREFIX_OBJ
  {
    dout(1) << __func__ << " walking object keyspace" << dendl;
    ceph::mutex sb_info_lock =  ceph::make_mutex("BlueStore::fsck::sbinfo_lock");
    BlueStore::FSCK_ObjectCtx ctx(
      errors,
      warnings,
      num_objects,
      num_extents,
      num_blobs,
      num_sharded_objects,
      num_spanning_blobs,
      &used_blocks,
      &used_omap_head,
      &zone_refs,
      //no need for the below lock when in non-shallow mode as
      // there is no multithreading in this case
      depth == FSCK_SHALLOW ? &sb_info_lock : nullptr,
      sb_info,
      sb_ref_counts,
      expected_store_statfs,
      expected_pool_statfs,
      per_pool_fsck_stats,
      repair ? &repairer : nullptr);

    _fsck_check_objects(depth, ctx);
  }

  sb_ref_mismatches = sb_ref_counts.count_non_zero();
  if (sb_ref_mismatches != 0) {
    derr << "fsck error:" << "*" << sb_ref_mismatches
         << " shared blob references aren't matching, at least "
         << sb_ref_mismatches << " found" << dendl;
    errors += sb_ref_mismatches;
    if (!repair) {
      uint32_t cnts = 0;
      _fsck_foreach_shared_blob( [&](coll_t cid,
				     ghobject_t oid,
				     uint64_t sbid,
				     const bluestore_blob_t& b) {
	for (auto& p : b.get_extents()) {
	  if (p.is_valid() &&
	      !sb_ref_counts.test_all_zero_range(sbid,
						 p.offset,
						 p.length)) {
	    derr << "fsck possibly broken shared blob found for col:" << cid
		 << " obj:" << oid
		 << " sbid 0x" << std::hex << sbid << std::dec
		 << " " << p
		 << dendl;
	    ++cnts;
	    break;
	  }
	}
	return cnts <= MAX_FSCK_ERROR_LINES;
      });
    }
  }

  if (depth != FSCK_SHALLOW && repair) {
    _fsck_repair_shared_blobs(repairer, sb_ref_counts, sb_info);
  }
  dout(1) << __func__ << " checking shared_blobs (phase 2)" << dendl;
  it = db->get_iterator(PREFIX_SHARED_BLOB, KeyValueDB::ITERATOR_NOCACHE);
  if (it) {
    // FIXME minor: perhaps simplify for shallow mode?
    // fill global if not overriden below
    auto expected_statfs = &expected_store_statfs;
    for (it->lower_bound(string()); it->valid(); it->next()) {
      string key = it->key();
      uint64_t sbid;
      if (get_key_shared_blob(key, &sbid)) {
	derr << "fsck error: bad key '" << key
	  << "' in shared blob namespace" << dendl;
	if (repair) {
	  repairer.remove_key(db, PREFIX_SHARED_BLOB, key);
	}
	++errors;
	continue;
      }
      auto p = sb_info.find(sbid);
      if (p == sb_info.end()) {
        if (sb_ref_mismatches > 0) {
	  // highly likely this has been already reported before, ignoring...
	  dout(5) << __func__ << " found duplicate(?) stray shared blob data for sbid 0x"
	    << std::hex << sbid << std::dec << dendl;
	} else {
	  derr<< "fsck error: found stray shared blob data for sbid 0x"
	    << std::hex << sbid << std::dec << dendl;
	  ++errors;
	  if (repair) {
	    repairer.remove_key(db, PREFIX_SHARED_BLOB, key);
	  }
	}
      } else {
	++num_shared_blobs;
	sb_info_t& sbi = *p;
	bluestore_shared_blob_t shared_blob(sbid);
	bufferlist bl = it->value();
	auto blp = bl.cbegin();
	try {
	  decode(shared_blob, blp);
	}
	catch (ceph::buffer::error& e) {
	  ++errors;

	  derr << "fsck error: failed to decode Shared Blob"
	    << pretty_binary_string(key) << dendl;
	  if (repair) {
	    dout(20) << __func__ << " undecodable Shared Blob, key:'"
	      << pretty_binary_string(key)
	      << "', removing" << dendl;
	    repairer.remove_key(db, PREFIX_SHARED_BLOB, key);
	  }
	  continue;
	}
	dout(20) << __func__ << "  " << shared_blob << dendl;
	PExtentVector extents;
	for (auto& r : shared_blob.ref_map.ref_map) {
	  extents.emplace_back(bluestore_pextent_t(r.first, r.second.length));
	}
	if (sbi.pool_id != sb_info_t::INVALID_POOL_ID &&
	    (per_pool_stat_collection || repair)) {
	  expected_statfs = &expected_pool_statfs[sbi.pool_id];
	}
	std::stringstream ss;
	ss << "sbid 0x" << std::hex << sbid << std::dec;

	pool_fsck_stats_t& ppfs = per_pool_fsck_stats[sbi.pool_id];
	ppfs.shared_blobs++;
	errors += _fsck_check_extents(ss.str(),
	  extents,
	  sbi.allocated_chunks < 0,
	  used_blocks,
	  fm->get_alloc_size(),
	  repair ? &repairer : nullptr,
	  *expected_statfs,
	  ppfs,
	  depth);
      }
    }
  } // if (it) /* checking shared_blobs (phase 2)*/

  if (repair && repairer.preprocess_misreference(db)) {

    dout(1) << __func__ << " sorting out misreferenced extents" << dendl;
    auto& misref_extents = repairer.get_misreferences();
    interval_set<uint64_t> to_release;
    it = db->get_iterator(PREFIX_OBJ, KeyValueDB::ITERATOR_NOCACHE);
    if (it) {
      // fill global if not overriden below
      auto expected_statfs = &expected_store_statfs;

      CollectionRef c;
      spg_t pgid;
      KeyValueDB::Transaction txn = repairer.get_fix_misreferences_txn();
      bool bypass_rest = false;
      for (it->lower_bound(string()); it->valid() && !bypass_rest;
	   it->next()) {
	dout(30) << __func__ << " key "
		 << pretty_binary_string(it->key()) << dendl;
	if (is_extent_shard_key(it->key())) {
	  continue;
	}

	ghobject_t oid;
	int r = get_key_object(it->key(), &oid);
	if (r < 0 || !repairer.is_used(oid)) {
	  continue;
	}

	if (!c ||
	    oid.shard_id != pgid.shard ||
	    oid.hobj.get_logical_pool() != (int64_t)pgid.pool() ||
	    !c->contains(oid)) {
	  c = nullptr;
	  for (auto& p : coll_map) {
	    if (p.second->contains(oid)) {
	      c = p.second;
	      break;
	    }
	  }
	  if (!c) {
	    continue;
	  }
	  if (per_pool_stat_collection || repair) {
	    auto pool_id = c->cid.is_pg(&pgid) ? pgid.pool() : META_POOL_ID;
	    expected_statfs = &expected_pool_statfs[pool_id];
	  }
	}
	if (!repairer.is_used(c->cid)) {
	  continue;
	}

	dout(20) << __func__ << " check misreference for col:" << c->cid
		  << " obj:" << oid << dendl;

  OnodeRef o;
  try {
    bluestore_decode::throwing_guard g;
    o.reset(Onode::create_decode(c, oid, it->key(), it->value(), false, segment_size != 0));
    o->extent_map.fault_range(db, 0, OBJECT_MAX_SIZE);
  } catch (const ceph::buffer::error& e) {
    derr << "fsck error: " << oid << " corrupted onode encoding: " << e.what() << dendl;
    continue;
  }
	mempool::bluestore_fsck::set<BlobRef> blobs;

	for (auto& e : o->extent_map.extent_map) {
	  blobs.insert(e.blob);
	}
	bool need_onode_update = false;
	bool first_dump = true;
	for(auto b : blobs) {
	  bool broken_blob = false;
	  auto& pextents = b->dirty_blob().dirty_extents();
	  for (auto& e : pextents) {
	    if (!e.is_valid()) {
	      continue;
	    }
	    // for the sake of simplicity and proper shared blob handling
	    // always rewrite the whole blob even when it's partially
	    // misreferenced.
	    if (misref_extents.intersects(e.offset, e.length)) {
	      if (first_dump) {
		first_dump = false;
		_dump_onode<10>(cct, *o);
	      }
	      broken_blob = true;
	      break;
	    }
	  }
	  if (!broken_blob)
	    continue;
	  bool compressed = b->get_blob().is_compressed();
          need_onode_update = true;
	  dout(10) << __func__
		    << " fix misreferences in oid:" << oid
		    << " " << *b << dendl;
	  uint64_t b_off = 0;
	  PExtentVector pext_to_release;
	  pext_to_release.reserve(pextents.size());
	  // rewriting all valid pextents
	  for (auto e = pextents.begin(); e != pextents.end();
	         e++) {
	    auto b_off_cur = b_off;
	    b_off += e->length;
	    if (!e->is_valid()) {
	      continue;
	    }
	    PExtentVector exts;
	    dout(5) << __func__ << "::NCB::(F)alloc=" << alloc << ", length=" << e->length << dendl;
	    int64_t alloc_len =
              alloc->allocate(e->length, min_alloc_size,
				       0, -1, &exts);
	    if (alloc_len < 0 || alloc_len < (int64_t)e->length) {
	      derr << __func__
	           << " failed to allocate 0x" << std::hex << e->length
		   << " allocated 0x " << (alloc_len < 0 ? 0 : alloc_len)
		   << " min_alloc_size 0x" << min_alloc_size
		   << " available 0x " << alloc->get_free()
		   << std::dec << dendl;
	      if (exts.size()) {
                alloc->release(exts);
	      }
	      bypass_rest = true;
	      break;
	    }
            expected_statfs->allocated += e->length;
	    if (compressed) {
	      expected_statfs->data_compressed_allocated += e->length;
	    }

	    bufferlist bl;
	    IOContext ioc(cct, NULL, !cct->_conf->bluestore_fail_eio);
	    r = bdev->read(e->offset, e->length, &bl, &ioc, false);
	    if (r < 0) {
	      derr << __func__ << " failed to read from 0x" << std::hex << e->offset
		    <<"~" << e->length << std::dec << dendl;
	      ceph_abort_msg("read failed, wtf");
	    }
	    pext_to_release.push_back(*e);
	    e = pextents.erase(e);
    	    e = pextents.insert(e, exts.begin(), exts.end());
	    b->get_blob().map_bl(
	      b_off_cur, bl,
	      [&](uint64_t offset, bufferlist& t) {
		int r = bdev->write(offset, t, false);
		ceph_assert(r == 0);
	      });
	    e += exts.size() - 1;
            for (auto& p : exts) {
	      fm->allocate(p.offset, p.length, txn);
	    }
	  } // for (auto e = pextents.begin(); e != pextents.end(); e++) {

	  if (b->get_blob().is_shared()) {
            b->dirty_blob().clear_flag(bluestore_blob_t::FLAG_SHARED);

	    auto sbid = b->get_sbid();
	    auto sb_it = sb_info.find(sbid);
	    ceph_assert(sb_it != sb_info.end());
	    sb_info_t& sbi = *sb_it;

	    if (sbi.allocated_chunks < 0) {
	      // NB: it's crucial to use compressed_allocated_chunks from sb_info_t
	      // as we originally used that value while accumulating
	      // expected_statfs
	      expected_statfs->allocated -= uint64_t(-sbi.allocated_chunks) << min_alloc_size_order;
	      expected_statfs->data_compressed_allocated -=
		uint64_t(-sbi.allocated_chunks) << min_alloc_size_order;
	    } else {
	      expected_statfs->allocated -= uint64_t(sbi.allocated_chunks) << min_alloc_size_order;
	    }
	    sbi.allocated_chunks = 0;
	    repairer.fix_shared_blob(txn, sbid, nullptr, 0);

	    // relying on blob's pextents to decide what to release.
	    for (auto& p : pext_to_release) {
	      to_release.union_insert(p.offset, p.length);
	    }
	  } else {
	    for (auto& p : pext_to_release) {
	      expected_statfs->allocated -= p.length;
	      if (compressed) {
		expected_statfs->data_compressed_allocated -= p.length;
	      }
	      to_release.union_insert(p.offset, p.length);
	    }
	  }
	  if (bypass_rest) {
	    break;
	  }
	} // for(auto b : blobs) 
	if (need_onode_update) {
	  o->extent_map.dirty_range(0, OBJECT_MAX_SIZE);
	  _record_onode(o, txn);
	}
      } // for (it->lower_bound(string()); it->valid(); it->next())

      for (auto it = to_release.begin(); it != to_release.end(); ++it) {
	dout(10) << __func__ << " release 0x" << std::hex << it.get_start()
		 << "~" << it.get_len() << std::dec << dendl;
	fm->release(it.get_start(), it.get_len(), txn);
      }
      alloc->release(to_release);
      to_release.clear();
    } // if (it) {
  } //if (repair && repairer.preprocess_misreference()) {
  sb_info.clear();
  sb_ref_counts.reset();

  dout(1) << __func__ << " checking pool_statfs" << dendl;
  _fsck_check_statfs(expected_store_statfs, expected_pool_statfs,
    errors, warnings, repair ? &repairer : nullptr);
  if (depth != FSCK_SHALLOW) {
    dout(1) << __func__ << " checking for stray omap data " << dendl;
    it = db->get_iterator(PREFIX_OMAP, KeyValueDB::ITERATOR_NOCACHE);
    if (it) {
      uint64_t last_omap_head = 0;
      for (it->lower_bound(string()); it->valid(); it->next()) {
        uint64_t omap_head;

        _key_decode_u64(it->key().c_str(), &omap_head);

        if (used_omap_head.count(omap_head) == 0 &&
           omap_head != last_omap_head) {
          pair<string,string> rk = it->raw_key();
          fsck_derr(errors, MAX_FSCK_ERROR_LINES)
            << "fsck error: found stray omap data on omap_head "
            << omap_head << " " << last_omap_head
            << " prefix/key: " << url_escape(rk.first)
            << " " << url_escape(rk.second)
            << fsck_dendl;
          ++errors;
          last_omap_head = omap_head;
        }
      }
    }
    it = db->get_iterator(PREFIX_PGMETA_OMAP, KeyValueDB::ITERATOR_NOCACHE);
    if (it) {
      uint64_t last_omap_head = 0;
      pool_fsck_stats_t& ppfs = per_pool_fsck_stats[META_POOL_ID];
      for (it->lower_bound(string()); it->valid(); it->next()) {
        uint64_t omap_head;
        _key_decode_u64(it->key().c_str(), &omap_head);
        ppfs.omaps++;
        ppfs.omap_key_size += it->key().size();
        ppfs.omap_val_size += it->value().length();
        if (used_omap_head.count(omap_head) == 0 &&
	    omap_head != last_omap_head) {
          pair<string,string> rk = it->raw_key();
          fsck_derr(errors, MAX_FSCK_ERROR_LINES)
            << "fsck error: found stray (pgmeta) omap data on omap_head "
            << omap_head << " " << last_omap_head
            << " prefix/key: " << url_escape(rk.first)
            << " " << url_escape(rk.second)
            << fsck_dendl;
          last_omap_head = omap_head;
	  ++errors;
        }
      }
    }
    it = db->get_iterator(PREFIX_PERPOOL_OMAP, KeyValueDB::ITERATOR_NOCACHE);
    if (it) {
      uint64_t last_omap_head = 0;
      for (it->lower_bound(string()); it->valid(); it->next()) {
        uint64_t pool;
        uint64_t omap_head;
        string k = it->key();
        const char *c = k.c_str();
        c = _key_decode_u64(c, &pool);
        c = _key_decode_u64(c, &omap_head);
        auto p =
	  pool > 0 ? pool : META_POOL_ID; // we erroneously use pool==0 for
	                                  // meta (aka pool==-1) objects
					  // (see #64153)
					  // hence treat it as meta
        pool_fsck_stats_t& ppfs = per_pool_fsck_stats[p];
        ppfs.omaps++;
        ppfs.omap_key_size += it->key().size();
        ppfs.omap_val_size += it->value().length();
        if (used_omap_head.count(omap_head) == 0 &&
          omap_head != last_omap_head) {
          pair<string,string> rk = it->raw_key();
          fsck_derr(errors, MAX_FSCK_ERROR_LINES)
            << "fsck error: found stray (per-pool) omap data on omap_head "
            << omap_head << " " << last_omap_head
            << " prefix/key: " << url_escape(rk.first)
            << " " << url_escape(rk.second)
            << fsck_dendl;
          ++errors;
          last_omap_head = omap_head;
        }
      }
    }
    it = db->get_iterator(PREFIX_PERPG_OMAP, KeyValueDB::ITERATOR_NOCACHE);
    if (it) {
      uint64_t last_omap_head = 0;
      for (it->lower_bound(string()); it->valid(); it->next()) {
        uint64_t pool;
        uint32_t hash;
        uint64_t omap_head;
        string k = it->key();
        const char* c = k.c_str();
        c = _key_decode_u64(c, &pool);
        c = _key_decode_u32(c, &hash);
        c = _key_decode_u64(c, &omap_head);
        auto p =
	  pool > 0 ? pool : META_POOL_ID; // we erroneously use pool==0 for
	                                  // meta (aka pool==-1) objects
					  // (see #64153)
					  // hence treat it as meta
        pool_fsck_stats_t& ppfs = per_pool_fsck_stats[p];
        ppfs.omaps++;
        ppfs.omap_key_size += it->key().size();
        ppfs.omap_val_size += it->value().length();
        if (used_omap_head.count(omap_head) == 0 &&
          omap_head != last_omap_head) {
          fsck_derr(errors, MAX_FSCK_ERROR_LINES)
            << "fsck error: found stray (per-pg) omap data on omap_head "
	    << " key " << pretty_binary_string(it->key())
            << omap_head << " " << last_omap_head << " " << used_omap_head.count(omap_head) << fsck_dendl;
          ++errors;
          last_omap_head = omap_head;
        }
      }
    }
    dout(1) << __func__ << " checking deferred events" << dendl;
    it = db->get_iterator(PREFIX_DEFERRED, KeyValueDB::ITERATOR_NOCACHE);
    if (it) {
      for (it->lower_bound(string()); it->valid(); it->next()) {
        bufferlist bl = it->value();
        auto p = bl.cbegin();
        bluestore_deferred_transaction_t wt;
        try {
	  decode(wt, p);
        } catch (ceph::buffer::error& e) {
	  derr << "fsck error: failed to decode deferred txn "
	       << pretty_binary_string(it->key()) << dendl;
	  if (repair) {
            dout(20) << __func__ << " undecodable deferred TXN record, key: '"
		     << pretty_binary_string(it->key())
		     << "', removing" << dendl;
	    repairer.remove_key(db, PREFIX_DEFERRED, it->key());
	  }
	  continue;
        }
        dout(20) << __func__ << "  deferred " << wt.seq
	         << " ops " << wt.ops.size()
	         << " released 0x" << std::hex << wt.released << std::dec << dendl;
        for (auto e = wt.released.begin(); e != wt.released.end(); ++e) {
          apply_for_bitset_range(
            e.get_start(), e.get_len(), alloc_size, used_blocks,
            [&](uint64_t pos, mempool_dynamic_bitset &bs) {
              bs.set(pos);
            }
          );
        }
      }
    }

    // skip freelist vs allocated compare when we have Null fm
    if (!fm->is_null_manager()) {
      dout(1) << __func__ << " checking freelist vs allocated" << dendl;
      if (!bdev->supported_bdev_label()) {
        // it should be 0 labels if labels are not supported
        ceph_assert(bdev_label_valid_locations.empty());
      }
      //unmark extra bdev copies, will collide with the check

      std::vector<uint64_t> sum = bdev_label_valid_locations;
      sum.insert(sum.end(), bdev_labels_in_repair.begin(), bdev_labels_in_repair.end());
      for (uint64_t location : sum) {
        uint64_t length = std::max<uint64_t>(BDEV_LABEL_BLOCK_SIZE, alloc_size);
        if (location != BDEV_FIRST_LABEL_POSITION) {
          apply_for_bitset_range(location, length, alloc_size, used_blocks,
            [&](uint64_t pos, mempool_dynamic_bitset& bs) {
              bs.reset(pos);
            }
          );
        }
      }
      fm->enumerate_reset();
      uint64_t offset, length;
      while (fm->enumerate_next(db, &offset, &length)) {
        bool intersects = false;
        apply_for_bitset_range(
          offset, length, alloc_size, used_blocks,
          [&](uint64_t pos, mempool_dynamic_bitset &bs) {
            ceph_assert(pos < bs.size());
            if (bs.test(pos) && !bluefs_used_blocks.test(pos)) {
              if (offset == SUPER_RESERVED &&
                  length == min_alloc_size - SUPER_RESERVED) {
                // this is due to the change just after luminous to min_alloc_size
                // granularity allocations, and our baked in assumption at the top
                // of _fsck that 0~round_up_to(SUPER_RESERVED,min_alloc_size) is used
                // (vs luminous's round_up_to(SUPER_RESERVED,block_size)).  harmless,
                // since we will never allocate this region below min_alloc_size.
                dout(10) << __func__ << " ignoring free extent between SUPER_RESERVED"
                         << " and min_alloc_size, 0x" << std::hex << offset << "~"
                         << length << std::dec << dendl;
              } else {
                intersects = true;
                if (repair) {
                  repairer.fix_false_free(db, fm,
                                          pos * min_alloc_size,
                                          min_alloc_size);
                }
              }
            } else {
              bs.set(pos);
            }
          }
          );
        if (intersects) {
          derr << "fsck error: free extent 0x" << std::hex << offset
               << "~" << length << std::dec
               << " intersects allocated blocks" << dendl;
          ++errors;
        }
      }
      fm->enumerate_reset();

      // check for leaked extents
      size_t count = used_blocks.count();
      if (used_blocks.size() != count) {
        ceph_assert(used_blocks.size() > count);
        used_blocks.flip();
        size_t start = used_blocks.find_first();
        while (start != decltype(used_blocks)::npos) {
          size_t cur = start;
          while (true) {
            size_t next = used_blocks.find_next(cur);
            if (next != cur + 1) {
              ++errors;
              derr << "fsck error: leaked extent 0x" << std::hex
                   << ((uint64_t)start * fm->get_alloc_size()) << "~"
                   << ((cur + 1 - start) * fm->get_alloc_size()) << std::dec
                   << dendl;
              if (repair) {
                repairer.fix_leaked(db,
                                    fm,
                                    start * min_alloc_size,
                                    (cur + 1 - start) * min_alloc_size);
              }
              start = next;
              break;
            }
            cur = next;
          }
        }
        used_blocks.flip();
      }
    }
  }
  if (repair) {
    if (per_pool_omap != OMAP_PER_PG) {
      dout(5) << __func__ << " fixing per_pg_omap" << dendl;
      repairer.fix_per_pool_omap(db, OMAP_PER_PG);
    }

    dout(5) << __func__ << " applying repair results" << dendl;
    repaired = repairer.apply(db);
    dout(5) << __func__ << " repair applied" << dendl;
  }
  if (repair && bdev_labels_in_repair.size() > 0) {
    // should not happen when labels are disabled
    ceph_assert(bdev->supported_bdev_label());
    // Now fix bdev_labels that were detected to be broken & repairable.
    string p = path + "/block";
    _write_bdev_label(cct, bdev, p, bdev_label, bdev_labels_in_repair);
    for (uint64_t pos : bdev_labels_in_repair) {
      bdev_label_valid_locations.push_back(pos);
    }
    repaired += bdev_labels_in_repair.size();
  }

out_scan:
  dout(2) << __func__ << " " << num_objects << " objects, "
	  << num_sharded_objects << " of them sharded.  "
	  << dendl;
  dout(2) << __func__ << " " << num_extents << " extents to "
	  << num_blobs << " blobs, "
	  << num_spanning_blobs << " spanning, "
	  << num_shared_blobs << " shared."
	  << dendl;
  dout(2) << __func__ << " Per-pool stats:"
    << dendl;
  for (auto& p : per_pool_fsck_stats) {
    dout(2) << __func__
            << " pool "
            << p.first << " -> " << p.second
            << dendl;
  }

  utime_t duration = ceph_clock_now() - start;
  dout(1) << __func__ << " <<<FINISH>>> with " << errors << " errors, "
	  << warnings << " warnings, "
	  << repaired << " repaired, "
	  << (errors + warnings - (int)repaired) << " remaining in "
	  << duration << " seconds" << dendl;
  if (store_stats) {
    store_stats->num_objects = num_objects;
    store_stats->num_sharded_objects = num_sharded_objects;
    store_stats->num_extents = num_extents;
    store_stats->num_blobs = num_blobs;
    store_stats->num_spanning_blobs = num_spanning_blobs;
    store_stats->num_shared_blobs = num_shared_blobs;
    store_stats->warnings_found = warnings;
    store_stats->errors_found = errors;
  }

  // In non-repair mode we should return error count only as
  // it indicates if store status is OK.
  // In repair mode both errors and warnings are taken into account
  // since repaired counter relates to them both.
  return repair ? errors + warnings - (int)repaired : errors;
}

int BlueStore::get_shared_blob(const string& key,
			        bufferlist& bl)
{
  return db->get(PREFIX_SHARED_BLOB, key, &bl);
};

/// methods to inject various errors fsck can repair
void BlueStore::inject_broken_shared_blob_key(const string& key,
				  const bufferlist& bl)
{
  KeyValueDB::Transaction txn;
  txn = db->get_transaction();
  txn->set(PREFIX_SHARED_BLOB, key, bl);
  db->submit_transaction_sync(txn);
};

void BlueStore::inject_no_shared_blob_key()
{
  KeyValueDB::Transaction txn;
  txn = db->get_transaction();
  ceph_assert(blobid_last > 0);
  // kill the last used sbid, this can be broken due to blobid preallocation
  // in rare cases, leaving as-is for the sake of simplicity
  uint64_t sbid = blobid_last;

  string key;
  dout(5) << __func__<< " " << sbid << dendl;
  get_shared_blob_key(sbid, &key);
  txn->rmkey(PREFIX_SHARED_BLOB, key);
  db->submit_transaction_sync(txn);
};

void BlueStore::inject_stray_shared_blob_key(uint64_t sbid)
{
  KeyValueDB::Transaction txn;
  txn = db->get_transaction();

  dout(5) << __func__ << " " << sbid << dendl;

  string key;
  get_shared_blob_key(sbid, &key);
  bluestore_shared_blob_t persistent(sbid);
  persistent.ref_map.get(0xdead0000, min_alloc_size);
  bufferlist bl;
  encode(persistent, bl);
  dout(20) << __func__ << " sbid " << sbid
    << " takes " << bl.length() << " bytes, updating"
    << dendl;

  txn->set(PREFIX_SHARED_BLOB, key, bl);
  db->submit_transaction_sync(txn);
};


void BlueStore::inject_leaked(uint64_t len)
{
  PExtentVector exts;
  int64_t alloc_len = alloc->allocate(len, min_alloc_size,
					   min_alloc_size * 256, -1, &exts);
  ceph_assert(alloc_len >= 0); // generally we do not expect any errors
  if (fm->is_null_manager()) {
    return;
  }

  KeyValueDB::Transaction txn;
  txn = db->get_transaction();

  ceph_assert(alloc_len >= (int64_t)len);
  for (auto& p : exts) {
    fm->allocate(p.offset, p.length, txn);
  }
  db->submit_transaction_sync(txn);
}

void BlueStore::inject_false_free(coll_t cid, ghobject_t oid)
{
  ceph_assert(!fm->is_null_manager());

  KeyValueDB::Transaction txn;
  OnodeRef o;
  CollectionRef c = _get_collection(cid);
  ceph_assert(c);
  {
    std::unique_lock l{c->lock}; // just to avoid internal asserts
    o = c->get_onode(oid, false);
    ceph_assert(o);
    o->extent_map.fault_range(db, 0, OBJECT_MAX_SIZE);
  }

  bool injected = false;
  txn = db->get_transaction();
  auto& em = o->extent_map.extent_map;
  std::vector<const PExtentVector*> v;
  if (em.size()) {
    v.push_back(&em.begin()->blob->get_blob().get_extents());
  }
  if (em.size() > 1) {
    auto it = em.end();
    --it;
    v.push_back(&(it->blob->get_blob().get_extents()));
  }
  for (auto pext : v) {
    if (pext->size()) {
      auto p = pext->begin();
      while (p != pext->end()) {
	if (p->is_valid()) {
	  dout(20) << __func__ << " release 0x" << std::hex << p->offset
	           << "~" << p->length << std::dec << dendl;
	  fm->release(p->offset, p->length, txn);
	  injected = true;
	  break;
	}
	++p;
      }
    }
  }
  ceph_assert(injected);
  db->submit_transaction_sync(txn);
}

void BlueStore::inject_legacy_omap()
{
  dout(1) << __func__ << dendl;
  per_pool_omap = OMAP_BULK;
  KeyValueDB::Transaction txn;
  txn = db->get_transaction();
  txn->rmkey(PREFIX_SUPER, "per_pool_omap");
  db->submit_transaction_sync(txn);
}

void BlueStore::inject_legacy_omap(coll_t cid, ghobject_t oid)
{
  dout(1) << __func__ << " "
          << cid << " " << oid
          <<dendl;
  KeyValueDB::Transaction txn;
  OnodeRef o;
  CollectionRef c = _get_collection(cid);
  ceph_assert(c);
  {
    std::unique_lock l{ c->lock }; // just to avoid internal asserts
    o = c->get_onode(oid, false);
    ceph_assert(o);
  }
  o->onode.clear_flag(
    bluestore_onode_t::FLAG_PERPG_OMAP |
    bluestore_onode_t::FLAG_PERPOOL_OMAP |
    bluestore_onode_t::FLAG_PGMETA_OMAP);
  txn = db->get_transaction();
  _record_onode(o, txn);
  db->submit_transaction_sync(txn);
}

void BlueStore::inject_stray_omap(uint64_t head, const string& name)
{
  dout(1) << __func__ << dendl;
  KeyValueDB::Transaction txn = db->get_transaction();

  string key;
  bufferlist bl;
  _key_encode_u64(head, &key);
  key.append(name);
  txn->set(PREFIX_OMAP, key, bl);

  db->submit_transaction_sync(txn);
}

void BlueStore::inject_statfs(const string& key, const store_statfs_t& new_statfs)
{
  BlueStoreRepairer repairer;
  repairer.fix_statfs(db, key, new_statfs);
  repairer.apply(db);
}

void BlueStore::inject_global_statfs(const store_statfs_t& new_statfs)
{
  KeyValueDB::Transaction t = db->get_transaction();
  volatile_statfs v;
  v = new_statfs;
  bufferlist bl;
  v.encode(bl);
  t->set(PREFIX_STAT, BLUESTORE_GLOBAL_STATFS_KEY, bl);
  db->submit_transaction_sync(t);
  // must set these; are needed at _close_db() statfs persisting
  per_pool_stat_collection = false;
  vstatfs = new_statfs;
}

void BlueStore::inject_misreference(coll_t cid1, ghobject_t oid1,
				    coll_t cid2, ghobject_t oid2,
				    uint64_t offset)
{
  OnodeRef o1;
  CollectionRef c1 = _get_collection(cid1);
  ceph_assert(c1);
  {
    std::unique_lock l{c1->lock}; // just to avoid internal asserts
    o1 = c1->get_onode(oid1, false);
    ceph_assert(o1);
    o1->extent_map.fault_range(db, offset, OBJECT_MAX_SIZE);
  }
  OnodeRef o2;
  CollectionRef c2 = _get_collection(cid2);
  ceph_assert(c2);
  {
    std::unique_lock l{c2->lock}; // just to avoid internal asserts
    o2 = c2->get_onode(oid2, false);
    ceph_assert(o2);
    o2->extent_map.fault_range(db, offset, OBJECT_MAX_SIZE);
  }
  Extent& e1 = *(o1->extent_map.seek_lextent(offset));
  Extent& e2 = *(o2->extent_map.seek_lextent(offset));

  // require onode/extent layout to be the same (and simple)
  // to make things easier
  ceph_assert(o1->onode.extent_map_shards.empty());
  ceph_assert(o2->onode.extent_map_shards.empty());
  ceph_assert(o1->extent_map.spanning_blob_map.size() == 0);
  ceph_assert(o2->extent_map.spanning_blob_map.size() == 0);
  ceph_assert(e1.logical_offset == e2.logical_offset);
  ceph_assert(e1.length == e2.length);
  ceph_assert(e1.blob_offset == e2.blob_offset);

  KeyValueDB::Transaction txn;
  txn = db->get_transaction();

  // along with misreference error this will create space leaks errors
  e2.blob->dirty_blob() = e1.blob->get_blob();
  o2->extent_map.dirty_range(offset, e2.length);
  o2->extent_map.update(txn, false);

  _record_onode(o2, txn);
  db->submit_transaction_sync(txn);
}

void BlueStore::inject_zombie_spanning_blob(coll_t cid, ghobject_t oid,
                                            int16_t blob_id)
{
  OnodeRef o;
  CollectionRef c = _get_collection(cid);
  ceph_assert(c);
  {
    std::unique_lock l{ c->lock }; // just to avoid internal asserts
    o = c->get_onode(oid, false);
    ceph_assert(o);
    o->extent_map.fault_range(db, 0, OBJECT_MAX_SIZE);
  }

  BlobRef b = c ? c->new_blob() : new Blob(nullptr);
  b->id = blob_id;
  o->extent_map.spanning_blob_map[blob_id] = b;

  KeyValueDB::Transaction txn;
  txn = db->get_transaction();

  _record_onode(o, txn);
  db->submit_transaction_sync(txn);
}

void BlueStore::inject_bluefs_file(std::string_view dir, std::string_view name, size_t new_size)
{
  ceph_assert(bluefs);

  BlueFS::FileWriter* p_handle = nullptr;
  auto ret = bluefs->open_for_write(dir, name, &p_handle, false);
  ceph_assert(ret == 0);

  std::string s(new_size, '0');
  bufferlist bl;
  bl.append(s);
  p_handle->append(bl);

  bluefs->fsync(p_handle);
  bluefs->close_writer(p_handle);
}

// Applies selected reshard scheme.
// The function modifies onode and writes it directly to db
// without sequencer; requires prior operations to onodes be
// fully committed to db.
void BlueStore::debug_force_reshard(
  coll_t cid, ghobject_t oid,
  const std::vector<bluestore_onode_t::shard_info>& new_shard_info,
  unsigned shard_index_begin,
  unsigned shard_index_end,
  uint32_t spanning_scan_begin,
  uint32_t spanning_scan_end)
{
  bluestore::ExtentMap::ReshardPlan rp(
    new_shard_info, shard_index_begin, shard_index_end, spanning_scan_begin, spanning_scan_end);
  OnodeRef o;
  CollectionRef c = _get_collection(cid);
  ceph_assert(c);
  {
    std::unique_lock l{ c->lock }; // just to avoid internal asserts
    o = c->get_onode(oid, false);
    ceph_assert(o);
    o->extent_map.fault_range(db, 0, OBJECT_MAX_SIZE);
  }
  KeyValueDB::Transaction txn;
  txn = db->get_transaction();
  o->extent_map.request_reshard(0, OBJECT_MAX_SIZE);
  o->extent_map.reshard_action(rp, db, txn);
  _record_onode(o, txn);
  db->submit_transaction_sync(txn);
}

int BlueStore::compact()
{
  int r = 0;
  ceph_assert(db);
  if (cct->_conf.get_val<bool>("bluestore_async_db_compaction")) {
    dout(1) << __func__ << " starting async.." << dendl;
    db->compact_async();
    r = -EINPROGRESS;
  } else {
    dout(1) << __func__ << " starting sync.." << dendl;
    db->compact();
    dout(1) << __func__ << " finished." << dendl;
  }
  return r;
}

void BlueStore::collect_metadata(map<string,string> *pm)
{
  dout(10) << __func__ << dendl;
  bdev->collect_metadata("bluestore_bdev_", pm);
  if (bluefs) {
    (*pm)["bluefs"] = "1";
    // this value is for backward compatibility only
    (*pm)["bluefs_single_shared_device"] = \
      stringify((int)bluefs_layout.single_shared_device());
    (*pm)["bluefs_dedicated_db"] = \
       stringify((int)bluefs_layout.dedicated_db);
    (*pm)["bluefs_dedicated_wal"] = \
       stringify((int)bluefs_layout.dedicated_wal);
    bluefs->collect_metadata(pm, bluefs_layout.shared_bdev);
  } else {
    (*pm)["bluefs"] = "0";
  }

  // report numa mapping for underlying devices
  int node = -1;
  set<int> nodes;
  set<string> failed;
  int r = get_numa_node(&node, &nodes, &failed);
  if (r >= 0) {
    if (!failed.empty()) {
      (*pm)["objectstore_numa_unknown_devices"] = stringify(failed);
    }
    if (!nodes.empty()) {
      dout(1) << __func__ << " devices span numa nodes " << nodes << dendl;
      (*pm)["objectstore_numa_nodes"] = stringify(nodes);
    }
    if (node >= 0) {
      (*pm)["objectstore_numa_node"] = stringify(node);
    }
  }
  (*pm)["bluestore_min_alloc_size"] = stringify(min_alloc_size);
  (*pm)["bluestore_allocation_from_file"] = stringify(fm && fm->is_null_manager());
  (*pm)["bluestore_allocator"] = alloc ? alloc->get_type() : "null";
  (*pm)["bluestore_write_mode"] = use_write_v2 ? "new" : "classic";
  (*pm)["bluestore_elastic_shared_blobs"] = elastic_shared_blobs ? "on" : "off";
  (*pm)["bluestore_onode_segmentation"] = segment_size == 0 ? "inactive" : "active";
  std::string sharding;
  if (get_db_sharding(sharding)) {
    (*pm)["bluestore_db_sharding"] = sharding;
  }
}

int BlueStore::get_numa_node(
  int *final_node,
  set<int> *out_nodes,
  set<string> *out_failed)
{
  int node = -1;
  set<string> devices;
  get_devices(&devices);
  set<int> nodes;
  set<string> failed;
  for (auto& devname : devices) {
    int n;
    BlkDev bdev(devname);
    int r = bdev.get_numa_node(&n);
    if (r < 0) {
      dout(10) << __func__ << " bdev " << devname << " can't detect numa_node"
	       << dendl;
      failed.insert(devname);
      continue;
    }
    dout(10) << __func__ << " bdev " << devname << " on numa_node " << n
	     << dendl;
    nodes.insert(n);
    if (node < 0) {
      node = n;
    }
  }
  if (node >= 0 && nodes.size() == 1 && failed.empty()) {
    *final_node = node;
  }
  if (out_nodes) {
    *out_nodes = nodes;
  }
  if (out_failed) {
    *out_failed = failed;
  }
  return 0;
}

void BlueStore::prepare_for_fast_shutdown()
{
  m_fast_shutdown = true;
}

int BlueStore::get_devices(set<string> *ls)
{
  if (bdev) {
    bdev->get_devices(ls);
    if (bluefs) {
      bluefs->get_devices(ls);
    }
    return 0;
  }

  // grumble, we haven't started up yet.
  if (int r = _open_path(); r < 0) {
    return r;
  }
  auto close_path = make_scope_guard([&] {
    _close_path();
  });
  if (int r = _open_fsid(false); r < 0) {
    return r;
  }
  auto close_fsid = make_scope_guard([&] {
    _close_fsid();
  });
  if (int r = _read_fsid(&fsid); r < 0) {
    return r;
  }
  if (int r = _lock_fsid(); r < 0) {
    return r;
  }
  if (int r = _open_bdev(false); r < 0) {
    return r;
  }
  auto close_bdev = make_scope_guard([&] {
    _close_bdev();
  });
  if (int r = _minimal_open_bluefs(false); r < 0) {
    return r;
  }
  bdev->get_devices(ls);
  if (bluefs) {
    bluefs->get_devices(ls);
  }
  _minimal_close_bluefs();
  return 0;
}

void BlueStore::_get_statfs_overall(struct store_statfs_t *buf)
{
  buf->reset();

  auto prefix = per_pool_omap == OMAP_BULK ?
    PREFIX_OMAP :
    per_pool_omap == OMAP_PER_POOL ?
      PREFIX_PERPOOL_OMAP :
      PREFIX_PERPG_OMAP;
  buf->omap_allocated =
    db->estimate_prefix_size(prefix, string());

  uint64_t bfree = alloc->get_free();

  if (bluefs) {
    buf->internally_reserved = 0;
    // include dedicated db, too, if that isn't the shared device.
    if (bluefs_layout.shared_bdev != BlueFS::BDEV_DB) {
      buf->total += bluefs->get_block_device_size(BlueFS::BDEV_DB);
    }
    // call any non-omap bluefs space "internal metadata"
    buf->internal_metadata =
      bluefs->get_used()
      - buf->omap_allocated;
  }

  ExtBlkDevState ebd_state;
  int rc = bdev->get_ebd_state(ebd_state);
  if (rc == 0) {
    buf->total += ebd_state.get_physical_total();

    // we are limited by both the size of the virtual device and the
    // underlying physical device.
    bfree = std::min(bfree, ebd_state.get_physical_avail());

    buf->allocated = ebd_state.get_physical_total() - ebd_state.get_physical_avail();;
  } else {
    buf->total += bdev->get_size();
  }
  buf->available = bfree;

  logger->set(l_bluestore_omap, buf->omap_allocated);
}

int BlueStore::statfs(struct store_statfs_t *buf,
		      osd_alert_list_t* alerts)
{
  if (alerts) {
    alerts->clear();
    _log_alerts(*alerts);
  }
  _get_statfs_overall(buf);
  {
    std::lock_guard l(vstatfs_lock);
    buf->allocated = vstatfs.allocated();
    buf->data_stored = vstatfs.stored();
    buf->data_compressed = vstatfs.compressed();
    buf->data_compressed_original = vstatfs.compressed_original();
    buf->data_compressed_allocated = vstatfs.compressed_allocated();
  }

  dout(20) << __func__ << " " << *buf << dendl;
  return 0;
}

int BlueStore::pool_statfs(uint64_t pool_id, struct store_statfs_t *buf,
			   bool *out_per_pool_omap)
{
  dout(20) << __func__ << " pool " << pool_id<< dendl;

  if (!per_pool_stat_collection) {
    dout(20) << __func__ << " not supported in legacy mode " << dendl;
    return -ENOTSUP;
  }
  buf->reset();

  {
    std::lock_guard l(vstatfs_lock);
    osd_pools[pool_id].publish(buf);
  }

  string key_prefix;
  _key_encode_u64(pool_id, &key_prefix);
  *out_per_pool_omap = per_pool_omap != OMAP_BULK;
  // stop calls after db was closed
  if (*out_per_pool_omap && db) {
    auto prefix = per_pool_omap == OMAP_PER_POOL ?
      PREFIX_PERPOOL_OMAP :
      PREFIX_PERPG_OMAP;
    buf->omap_allocated = db->estimate_prefix_size(prefix, key_prefix);
  }

  dout(10) << __func__ << *buf << dendl;
  return 0;
}

void BlueStore::_check_legacy_statfs_alert()
{
  string s;
  if (!per_pool_stat_collection &&
      cct->_conf->bluestore_warn_on_legacy_statfs) {
    s = "legacy statfs reporting detected, "
        "suggest to run store repair to get consistent statistic reports";
  }
  std::lock_guard l(qlock);
  legacy_statfs_alert = s;
}

void BlueStore::_check_no_per_pg_or_pool_omap_alert()
{
  string per_pg, per_pool;
  if (per_pool_omap != OMAP_PER_PG) {
    if (cct->_conf->bluestore_warn_on_no_per_pg_omap) {
      per_pg = "legacy (not per-pg) omap detected, "
	"suggest to run store repair to benefit from faster PG removal";
    }
    if (per_pool_omap != OMAP_PER_POOL) {
      if (cct->_conf->bluestore_warn_on_no_per_pool_omap) {
	per_pool = "legacy (not per-pool) omap detected, "
	  "suggest to run store repair to benefit from per-pool omap usage statistics";
      }
    }
  }
  std::lock_guard l(qlock);
  no_per_pg_omap_alert = per_pg;
  no_per_pool_omap_alert = per_pool;
}

void BlueStore::_check_no_db_sharding_alert()
{
  string s;
  if (db && cct->_conf->bluestore_warn_on_no_db_sharding) {
    std::string sharding;
    if (!get_db_sharding(sharding)) {
      s = "no RocksDB column family sharding detected, "
	"suggest to run 'ceph-bluestore-tool reshard' to benefit from "
	"a sharded RocksDB layout";
    }
  }
  std::lock_guard l(qlock);
  no_db_sharding_alert = s;
}

uint64_t BlueStore::_get_default_min_alloc_size()
{
  // the allocation unit that mkfs() would select for a new OSD on
  // this device with the current configuration
  if (cct->_conf->bluestore_use_optimal_io_size_for_min_alloc_size &&
      optimal_io_size != 0) {
    return optimal_io_size;
  } else if (cct->_conf->bluestore_min_alloc_size) {
    return cct->_conf->bluestore_min_alloc_size;
  } else {
    ceph_assert(bdev);
    if (_use_rotational_settings()) {
      return cct->_conf->bluestore_min_alloc_size_hdd;
    } else {
      return cct->_conf->bluestore_min_alloc_size_ssd;
    }
  }
}

void BlueStore::_check_legacy_min_alloc_size_alert()
{
  // Warn if this OSD uses an allocation unit that differs from the
  // one a newly deployed OSD would get on the same device with the
  // current configuration, e.g. the legacy 64 KiB unit of HDD-backed
  // OSDs deployed prior to Pacific (current default: 4 KiB), which
  // causes increased space amplification. Deliberate choices (an
  // explicitly configured bluestore_min_alloc_size or a value derived
  // from the device optimal IO size, e.g. to align with the coarse
  // indirection unit of some QLC NVMe devices) are part of the
  // configuration the on-disk value is compared against and do not
  // raise the alert.
  string s;
  if (bdev && cct->_conf->bluestore_warn_on_legacy_min_alloc_size) {
    uint64_t default_min_alloc_size = _get_default_min_alloc_size();
    if (default_min_alloc_size > 0 &&
	min_alloc_size != default_min_alloc_size) {
      ostringstream ss;
      ss << "min_alloc_size " << byte_u_t(min_alloc_size)
	 << " differs from the expected default "
	 << byte_u_t(default_min_alloc_size)
	 << ", suggest to redeploy this OSD";
      s = ss.str();
    }
  }
  std::lock_guard l(qlock);
  legacy_min_alloc_size_alert = s;
}

// ---------------
// cache

// 在集合表读锁下取得活跃集合引用，未发布或已删除时返回空引用。
BlueStore::CollectionRef BlueStore::_get_collection(const coll_t& cid)
{
  std::shared_lock l(coll_lock);
  auto cp = coll_map.find(cid);
  if (cp == coll_map.end())
    return CollectionRef();
  return cp->second;
}

// 按对象归属在活跃归置组集合中查找匹配项。
BlueStore::CollectionRef BlueStore::_get_collection_by_oid(const ghobject_t& oid)
{
  std::shared_lock l(coll_lock);

  // FIXME: we must replace this with something more efficient

  for (auto& i : coll_map) {
    spg_t spgid;
    if (i.first.is_pg(&spgid) &&
	i.second->contains(oid)) {
      return i.second;
    }
  }
  return CollectionRef();
}

// 事务收尾时暂存被移除集合的引用，稍后统一检查残留对象。
void BlueStore::_queue_reap_collection(CollectionRef& c)
{
  dout(10) << __func__ << " " << c << " " << c->cid << dendl;
  // _reap_collections and this in the same thread,
  // so no need a lock.
  removed_collections.push_back(c);
}

// 在收尾线程中回收没有待提交对象的集合。
void BlueStore::_reap_collections()
{

  list<CollectionRef> removed_colls;
  {
    // _queue_reap_collection and this in the same thread.
    // So no need a lock.
    // 先取走本轮待检查列表，仍忙的集合留待下一轮。
    if (!removed_collections.empty())
      removed_colls.swap(removed_collections);
    else
      return;
  }

  list<CollectionRef>::iterator p = removed_colls.begin();
  while (p != removed_colls.end()) {
    CollectionRef c = *p;
    dout(10) << __func__ << " " << c << " " << c->cid << dendl;
    if (c->onode_space.map_any([&](Onode* o) {
	  ceph_assert(!o->exists);
	  // 已删除的节点也可能有未提交变更，遇到一个就保留整个集合。
	  if (o->flushing_count.load()) {
	    dout(10) << __func__ << " " << c << " " << c->cid << " " << o->oid
		     << " flush_txns " << o->flushing_count << dendl;
	    return true;
	  }
	  return false;
	})) {
      ++p;
      continue;
    }
    // 所有节点均无待提交变化后清空缓存并释放本轮引用。
    c->onode_space.clear();
    p = removed_colls.erase(p);
    dout(10) << __func__ << " " << c << " " << c->cid << " done" << dendl;
  }
  if (removed_colls.empty()) {
    dout(10) << __func__ << " all reaped" << dendl;
  } else {
    // 把无法回收的集合放回列表，下次收尾时再次检查。
    removed_collections.splice(removed_collections.begin(), removed_colls);
  }
}

void BlueStore::refresh_perf_counters()
{
  uint64_t num_onodes = 0;
  uint64_t num_pinned_onodes = 0;
  uint64_t num_extents = 0;
  uint64_t num_blobs = 0;
  uint64_t num_buffers = 0;
  uint64_t num_buffer_bytes = 0;
  for (auto c : onode_cache_shards) {
    c->add_stats(&num_onodes, &num_pinned_onodes);
  }
  for (auto c : buffer_cache_shards) {
    c->add_stats(&num_extents, &num_blobs,
                 &num_buffers, &num_buffer_bytes);
  }
  logger->set(l_bluestore_onodes, num_onodes);
  logger->set(l_bluestore_pinned_onodes, num_pinned_onodes);
  logger->set(l_bluestore_extents, num_extents);
  logger->set(l_bluestore_blobs, num_blobs);
  logger->set(l_bluestore_buffers, num_buffers);
  logger->set(l_bluestore_buffer_bytes, num_buffer_bytes);
}

// ---------------
// read operations

// 打开已有集合仅查活跃表，不会隐式创建新集合。
ObjectStore::CollectionHandle BlueStore::open_collection(const coll_t& cid)
{
  return _get_collection(cid);
}

// 为建集合事务预留句柄，正式发布要等创建操作执行。
ObjectStore::CollectionHandle BlueStore::create_new_collection(
  const coll_t& cid)
{
  // 在表写锁内绑定缓存、暂存句柄和接续同名排序器。
  std::unique_lock l{coll_lock};
  auto c = ceph::make_ref<Collection>(
    this,
    // 按集合哈希分别选择元数据和对象数据缓存分片。
    onode_cache_shards[cid.hash_to_shard(onode_cache_shards.size())],
    buffer_cache_shards[cid.hash_to_shard(buffer_cache_shards.size())],
    cid);
  new_coll_map[cid] = c;
  _osr_attach(c.get());
  return c;
}

// 为活跃或尚待创建的集合设置应用与提交回调的接收队列。
void BlueStore::set_collection_commit_queue(
    const coll_t& cid,
    ContextQueue *commit_queue)
{
  // 空指针不会清除已有队列，未配置时排队路径使用默认完成线程。
  if (commit_queue) {
    std::shared_lock l(coll_lock);
    if (coll_map.count(cid)) {
      coll_map[cid]->commit_queue = commit_queue;
    } else if (new_coll_map.count(cid)) {
      new_coll_map[cid]->commit_queue = commit_queue;
    }
  }
}


bool BlueStore::exists(CollectionHandle &c_, const ghobject_t& oid)
{
  Collection *c = static_cast<Collection *>(c_.get());
  dout(10) << __func__ << " " << c->cid << " " << oid << dendl;
  if (!c->exists)
    return false;

  auto start = mono_clock::now();
  bool r = true;

  {
    std::shared_lock l(c->lock);
    OnodeRef o = c->get_onode(oid, false);
    if (!o || !o->exists)
      r = false;
  }
  logger->tinc_with_max(l_bluestore_exists_lat, mono_clock::now() - start);
  return r;
}

int BlueStore::stat(
  CollectionHandle &c_,
  const ghobject_t& oid,
  struct stat *st,
  bool allow_eio)
{
  Collection *c = static_cast<Collection *>(c_.get());
  if (!c->exists)
    return -ENOENT;
  dout(10) << __func__ << " " << c->get_cid() << " " << oid << dendl;
  auto start = mono_clock::now();

  {
    std::shared_lock l(c->lock);
    OnodeRef o = c->get_onode(oid, false);
    if (!o || !o->exists) {
      logger->tinc_with_max(l_bluestore_stat_lat, mono_clock::now() - start);
      return -ENOENT;
    }
    st->st_size = o->onode.size;
    st->st_blksize = 4096;
    st->st_blocks = (st->st_size + st->st_blksize - 1) / st->st_blksize;
    st->st_nlink = 1;
  }

  int r = 0;
  if (_debug_mdata_eio(oid)) {
    r = -EIO;
    derr << __func__ << " " << c->cid << " " << oid << " INJECT EIO" << dendl;
  }
  logger->tinc_with_max(l_bluestore_stat_lat, mono_clock::now() - start);
  return r;
}

int BlueStore::set_collection_opts(
  CollectionHandle& ch,
  const pool_opts_t& opts)
{
  Collection *c = static_cast<Collection *>(ch.get());
  dout(15) << __func__ << " " << ch->cid << " options " << opts << dendl;
  if (!c->exists)
    return -ENOENT;
  auto start = mono_clock::now();
  std::unique_lock l{c->lock};
  c->pool_opts = opts;

  string val;
  c->compression_algorithm.reset();
  if (c->pool_opts.get(pool_opts_t::COMPRESSION_ALGORITHM, &val)) {
    auto alg = Compressor::get_comp_alg_type(val);
    CompressorRef cp;
    if (alg.has_value() && *alg != Compressor::COMP_ALG_NONE) {
      cp = *alg < compressors.size() ? compressors[*alg] : cp;
      if (!cp) {
        _set_compression_alert(false, val.c_str());
        derr << __func__ << " unable to load compressor plugin for " << val.c_str()
             << dendl;
      } else {
        ceph_assert(cp->get_type() == *alg);
        c->compression_algorithm = cp->get_type();
      }
    }
  }
  c->compression_mode.reset();
  if (c->pool_opts.get(pool_opts_t::COMPRESSION_MODE, &val)) {
    auto cm = Compressor::get_comp_mode_type(val);
    if (!cm) {
      derr << __func__ << " unrecognized compression mode: " << val.c_str()
           << dendl;
    } else {
      c->compression_mode = cm;
    }
  }
  int64_t ival;
  c->csum_type.reset();
  if (c->pool_opts.get(pool_opts_t::CSUM_TYPE, &ival)) {
    if (ival >= Checksummer::CSUM_MAX) {
      derr << __func__ << " unrecognized checksum type: " << ival
           << dendl;
    } else {
      c->csum_type = Checksummer::CSumType(ival);
    }
  }
  c->comp_min_blob_size.reset();
  if (c->pool_opts.get(pool_opts_t::COMPRESSION_MIN_BLOB_SIZE, &ival)) {
    if (ival <= 0) {
      derr << __func__ << " invalid min compression blob size: " << ival
           << dendl;
    } else {
      c->comp_min_blob_size = ival;
    }
  }
  c->comp_max_blob_size.reset();
  if (c->pool_opts.get(pool_opts_t::COMPRESSION_MAX_BLOB_SIZE, &ival)) {
    if (ival <= 0) {
      derr << __func__ << " invalid max compression blob size: " << ival
           << dendl;
    } else {
      c->comp_max_blob_size = ival;
    }
  }
  double dval;
  c->compression_req_ratio.reset();
  if (c->pool_opts.get(pool_opts_t::COMPRESSION_REQUIRED_RATIO, &dval)) {
    c->compression_req_ratio = dval;
  }
  logger->tinc_with_max(l_bluestore_other_ops_lat, mono_clock::now() - start);
  return 0;
}

// 在集合读锁保护下查找对象，并按逻辑范围读取当前内容。
int BlueStore::read(
  CollectionHandle &c_,
  const ghobject_t& oid,
  uint64_t offset,
  size_t length,
  bufferlist& bl,
  uint32_t op_flags)
{
  auto start = mono_clock::now();
  Collection *c = static_cast<Collection *>(c_.get());
  const coll_t &cid = c->get_cid();
  dout(15) << __func__ << " " << cid << " " << oid
	   << " 0x" << std::hex << offset << "~" << length << std::dec
	   << dendl;
  // 集合已删除时直接返回不存在，无需查找节点。
  if (!c->exists)
    return -ENOENT;

  bl.clear();
  int r;
  {
    // 与对象写操作互斥，保持从节点查找到数据拼装期间的映射一致。
    std::shared_lock l(c->lock);
    auto start1 = mono_clock::now();
    OnodeRef o = c->get_onode(oid, false);
    log_latency("get_onode@read",
      l_bluestore_read_onode_meta_lat,
      mono_clock::now() - start1,
      cct->_conf->bluestore_log_op_age,
      "", l_bluestore_slow_read_onode_meta_count);
    // 缓存可能保存已删除对象的占位节点，取得引用后仍须检查存在标志。
    if (!o || !o->exists) {
      r = -ENOENT;
      goto out;
    }

    // 起点和长度同时为零约定为读取整个对象。
    if (offset == length && offset == 0)
      length = o->onode.size;

    r = _do_read(c, o, offset, length, bl, op_flags);
    if (r == -EIO) {
      logger->inc(l_bluestore_read_eio);
    }
  }

 out:
  if (r >= 0 && _debug_data_eio(oid)) {
    r = -EIO;
    derr << __func__ << " " << c->cid << " " << oid << " INJECT EIO" << dendl;
  } else if (oid.hobj.pool > 0 &&  /* FIXME, see #23029 */
	     cct->_conf->bluestore_debug_random_read_err &&
	     (rand() % (int)(cct->_conf->bluestore_debug_random_read_err *
			     100.0)) == 0) {
    dout(0) << __func__ << ": inject random EIO" << dendl;
    r = -EIO;
  }
  dout(10) << __func__ << " " << cid << " " << oid
	   << " 0x" << std::hex << offset << "~" << length << std::dec
	   << " = " << r << dendl;

  if (op_flags & CEPH_OSD_OP_FLAG_SCRUB) {
    log_latency_scrub(__func__,
      l_bluestore_read_lat,
      mono_clock::now() - start,
      cct->_conf->bluestore_log_scrub_op_age);
  } else {
    log_latency(__func__,
      l_bluestore_read_lat,
      mono_clock::now() - start,
      cct->_conf->bluestore_log_op_age);
  }
  return r;
}

// 按逻辑映射拆分读请求，缓存命中直接交付，缺口按底层块归组。
void BlueStore::_read_cache(
  OnodeRef& o,
  uint64_t offset,
  size_t length,
  int read_cache_policy,
  ready_regions_t& ready_regions,
  blobs2read_t& blobs2read)
{
  // build blob-wise list to of stuff read (that isn't cached)
  unsigned left = length;
  uint64_t pos = offset;
  auto lp = o->extent_map.seek_lextent(offset);
  while (left > 0 && lp != o->extent_map.extent_map.end()) {
    // 跳过未映射的空洞，最终拼装时按逻辑位置补零。
    if (pos < lp->logical_offset) {
      unsigned hole = lp->logical_offset - pos;
      if (hole >= left) {
        break;
      }
      dout(30) << __func__ << "  hole 0x" << std::hex << pos << "~" << hole
               << std::dec << dendl;
      pos += hole;
      left -= hole;
    }
    BlobRef& bptr = lp->blob;
    // 把当前对象位置换算成块内偏移，单次查询不跨越本条映射。
    unsigned l_off = pos - lp->logical_offset;
    unsigned b_off = l_off + lp->blob_offset;
    unsigned b_len = std::min(left, lp->length - l_off);

    ready_regions_t cache_res;
    interval_set<uint32_t> cache_interval;
    // 缓存按对象偏移索引，可以读到尚未写回设备的新数据。
    o->bc.read(
      o->c->cache, pos, b_len, cache_res, cache_interval,
      read_cache_policy);
    dout(20) << __func__ << "  blob " << *bptr << std::hex
             << " need 0x" << pos << "~" << b_len
             << " cache has 0x" << cache_interval
             << std::dec << dendl;

    auto pc = cache_res.begin();
    uint64_t chunk_size = bptr->get_blob().get_chunk_size(block_size);
    while (b_len > 0) {
      unsigned l;
      // 已命中当前位置就直接转移数据，不再为这些字节生成读请求。
      if (pc != cache_res.end() &&
          pc->first == pos) {
        l = pc->second.length();
        ready_regions[pos] = std::move(pc->second);
        dout(30) << __func__ << "    use cache 0x" << std::hex << pos << ": 0x"
                 << pos << "~" << l << std::dec << dendl;
        ++pc;
      } else {
        l = b_len;
        // 缺口止于下一处命中，避免设备旧值覆盖缓存内容。
        if (pc != cache_res.end()) {
          ceph_assert(pc->first > pos);
          l = pc->first - pos;
        }
        dout(30) << __func__ << "    will read 0x" << std::hex << pos << ": 0x"
                 << b_off << "~" << l << std::dec << dendl;
        // merge regions
        {
          uint64_t r_off = b_off;
          uint64_t r_len = l;
          // 向前后扩大到校验块边界，同时保留原请求在读缓冲内的位置。
          uint64_t front = r_off % chunk_size;
          if (front) {
            r_off -= front;
            r_len += front;
          }
          unsigned tail = r_len % chunk_size;
          if (tail) {
            r_len += chunk_size - tail;
          }
          bool merged = false;
          regions2read_t& r2r = blobs2read[bptr];
          if (r2r.size()) {
            read_req_t& pre = r2r.back();
            // 相邻或重叠的对齐读合并，分别保留各逻辑片段的截取参数。
            if (r_off <= (pre.r_off + pre.r_len)) {
              front += (r_off - pre.r_off);
              pre.r_len += (r_off + r_len - pre.r_off - pre.r_len);
              pre.regs.emplace_back(region_t(pos, b_off, l, front));
              merged = true;
            }
          }
          // 无法合并时为该块新建一段设备读取计划。
          if (!merged) {
            read_req_t req(r_off, r_len);
            req.regs.emplace_back(region_t(pos, b_off, l, front));
            r2r.emplace_back(std::move(req));
          }
        }
      }
      // 同时推进对象位置和块内位置，耗尽当前映射后再切换。
      pos += l;
      b_off += l;
      left -= l;
      b_len -= l;
    }
    ++lp;
  }
}

// 将缓存缺口转换成设备读取，压缩块和普通块使用不同结果缓冲。
int BlueStore::_prepare_read_ioc(
  blobs2read_t& blobs2read,
  vector<bufferlist>* compressed_blob_bls,
  IOContext* ioc)
{
  for (auto& p : blobs2read) {
    const BlobRef& bptr = p.first;
    regions2read_t& r2r = p.second;
    dout(20) << __func__ << "  blob " << *bptr << " need "
             << r2r << dendl;
    // 压缩数据须读取整个盘上块，解压后才能按逻辑偏移切片。
    if (bptr->get_blob().is_compressed()) {
      // read the whole thing
      if (compressed_blob_bls->empty()) {
        // ensure we avoid any reallocation on subsequent blobs
        // 预留结果容器容量，避免后续扩容移动已交给设备的缓冲对象。
        compressed_blob_bls->reserve(blobs2read.size());
      }
      compressed_blob_bls->push_back(bufferlist());
      bufferlist& bl = compressed_blob_bls->back();
      // 展开物理映射，每个区间的读取结果汇入同一压缩缓冲。
      auto r = bptr->get_blob().map(
        0, bptr->get_blob().get_ondisk_size(),
        [&](uint64_t offset, uint64_t length) {
          int r = bdev->aio_read(offset, length, &bl, ioc);
          if (r < 0)
            return r;
          return 0;
        });
      if (r < 0) {
        derr << __func__ << " bdev-read failed: " << cpp_strerror(r) << dendl;
        // 设备读取错误向上传递，其他非预期返回值触发断言。
        if (r == -EIO) {
          // propagate EIO to caller
          return r;
        }
        ceph_assert(r == 0);
      }
    } else {
      // read the pieces
      // 普通块只需读取合并后的对齐区间，每段保留独立结果。
      for (auto& req : r2r) {
        dout(20) << __func__ << "    region 0x" << std::hex
                 << req.regs.front().logical_offset
                 << ": 0x" << req.regs.front().blob_xoffset
                 << " reading 0x" << req.r_off
                 << "~" << req.r_len << std::dec
                 << dendl;

        // read it
        auto r = bptr->get_blob().map(
          req.r_off, req.r_len,
          [&](uint64_t offset, uint64_t length) {
            int r = bdev->aio_read(offset, length, &req.bl, ioc);
            if (r < 0)
              return r;
            return 0;
          });
        if (r < 0) {
          derr << __func__ << " bdev-read failed: " << cpp_strerror(r)
               << dendl;
          if (r == -EIO) {
            // propagate EIO to caller
            return r;
          }
          ceph_assert(r == 0);
        }
        ceph_assert(req.bl.length() == req.r_len);
      }
    }
  }
  return 0;
}

// 校验设备数据并还原逻辑片段，最后与缓存命中和空洞按序拼接。
int BlueStore::_generate_read_result_bl(
  OnodeRef& o,
  uint64_t offset,
  size_t length,
  ready_regions_t& ready_regions,
  vector<bufferlist>& compressed_blob_bls,
  blobs2read_t& blobs2read,
  bool buffered,
  bool* csum_error,
  bufferlist& bl)
{
 // enumerate and decompress desired blobs
  auto p = compressed_blob_bls.begin();
  blobs2read_t::iterator b2r_it = blobs2read.begin();
  while (b2r_it != blobs2read.end()) {
    const BlobRef& bptr = b2r_it->first;
    regions2read_t& r2r = b2r_it->second;
    dout(20) << __func__ << "  blob " << *bptr << " need "
             << r2r << dendl;
    // 压缩结果按准备请求时相同的块遍历次序取出。
    if (bptr->get_blob().is_compressed()) {
      ceph_assert(p != compressed_blob_bls.end());
      bufferlist& compressed_bl = *p++;
      uint32_t offset = r2r.front().regs.front().logical_offset;
      uint32_t blob_offset = r2r.front().regs.front().blob_xoffset;
      uint32_t length = r2r.front().regs.front().length;
      // 先校验盘上压缩字节，失败时显式标记供调用方决定是否重读。
      if (_verify_csum(o, &bptr->get_blob(), 0, compressed_bl, offset) < 0) {
        *csum_error = true;
        return -EIO;
      }
      bufferlist raw_bl;
      // 校验通过后解压，解压错误直接返回且不设置校验错误标志。
      auto r = _decompress(compressed_bl, &raw_bl);
      if (r < 0)
        return r;
      // 允许回填时取首个请求片段写入对象缓存。
      if (buffered) {
        bufferlist region_buffer;
        region_buffer.substr_of(raw_bl, blob_offset, length);
        o->bc.did_read(o->c->cache, offset, std::move(region_buffer));
      }
      // 同一压缩块只解压一次，各请求再按块内逻辑偏移取数。
      for (auto& req : r2r) {
        for (auto& r : req.regs) {
          ready_regions[r.logical_offset].substr_of(
            raw_bl, r.blob_xoffset, r.length);
        }
      }
    } else {
      for (auto& req : r2r) {
        uint64_t offset = r2r.front().regs.front().logical_offset;
        // 普通块按实际设备读取起点校验，包含为对齐额外读取的字节。
        if (_verify_csum(o, &bptr->get_blob(), req.r_off, req.bl, offset) < 0) {
          *csum_error = true;
          return -EIO;
        }

        // prune and keep result
        // 按各自的前缀长度裁去对齐部分，只交付实际需要的区间。
        for (const auto& r : req.regs) {
          if (buffered) {
            bufferlist region_buffer;
            region_buffer.substr_of(req.bl, r.front, r.length);
            // need offset before padding
            o->bc.did_read(o->c->cache, r.logical_offset, std::move(region_buffer));
          }
          ready_regions[r.logical_offset].substr_of(req.bl, r.front, r.length);
        }
      }
    }
    ++b2r_it;
  }

  // generate a resulting buffer
  auto pr = ready_regions.begin();
  auto pr_end = ready_regions.end();
  uint64_t pos = 0;
  // 按逻辑位置合并来自缓存和设备的片段，直到覆盖整个请求。
  while (pos < length) {
    if (pr != pr_end && pr->first == pos + offset) {
      dout(30) << __func__ << " assemble 0x" << std::hex << pos
               << ": data from 0x" << pr->first << "~" << pr->second.length()
               << std::dec << dendl;
      pos += pr->second.length();
      bl.claim_append(pr->second);
      ++pr;
    } else {
      uint64_t l = length - pos;
      // 下一个片段尚未开始时补零到其起点，没有后续片段就补到请求末尾。
      if (pr != pr_end) {
        ceph_assert(pr->first > pos + offset);
        l = pr->first - (pos + offset);
      }
      dout(30) << __func__ << " assemble 0x" << std::hex << pos
               << ": zeros for 0x" << (pos + offset) << "~" << l
               << std::dec << dendl;
      bl.append_zero(l);
      pos += l;
    }
  }
  // 最终长度和消费位置必须一致，不能留下未拼入的片段。
  ceph_assert(bl.length() == length);
  ceph_assert(pos == length);
  ceph_assert(pr == pr_end);
  return 0;
}

void BlueStore::_measure_runtime_frag(
  Collection *c,
  const blobs2read_t& blobs2read)
{
  auto start = mono_clock::now();
  FragMetric frag;
  for (auto& p : blobs2read) {
    const BlobRef& bptr = p.first;
    const regions2read_t& r2r = p.second;
    for (auto req : r2r) {
      bptr->get_blob().map(
        req.r_off, req.r_len,
        [&](uint64_t offset, uint64_t length) {
          frag.note(offset, length);
          return 0;
        });
    }
  }
  if (frag.frag_score > 0) {
    c->runtime_read_samples.fetch_add(1, std::memory_order_relaxed);
    c->runtime_frag_count.fetch_add(frag.frag_score, std::memory_order_relaxed);
  }
  auto finish = mono_clock::now();
  logger->tinc_with_max(l_bluestore_runtime_frag_lat, finish - start);
}

void BlueStore::_measure_static_frag(
  Collection *c,
  const OnodeRef& o)
{
  auto start = mono_clock::now();
  auto read_samples = c->object_read_samples.load(std::memory_order_relaxed);
  auto frag_score = o->get_fragmentation_score();
  if (read_samples == 0) {
    c->static_frag_score.store(frag_score, std::memory_order_relaxed);
    c->object_read_samples.store(1, std::memory_order_relaxed);
  } else {
    c->static_frag_score.fetch_add(frag_score, std::memory_order_relaxed);
    c->object_read_samples.fetch_add(1, std::memory_order_relaxed);
  }
  auto finish = mono_clock::now();
  logger->tinc_with_max(l_bluestore_static_frag_lat, finish - start);
}

// 从当前对象视图读取指定范围，校验失败时按配置限制重新读取次数。
int BlueStore::_do_read(
  Collection *c,
  OnodeRef& o,
  uint64_t offset,
  size_t length,
  bufferlist& bl,
  uint32_t op_flags,
  uint64_t retry_count)
{
  FUNCTRACE(cct);
  int r = 0;
  int read_cache_policy = 0; // do not bypass clean or dirty cache

  dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
           << " size 0x" << o->onode.size << " (" << std::dec
           << o->onode.size << ")" << dendl;
  bl.clear();

  // 起点已到对象末尾时返回零字节，读改写调用方可自行补齐。
  if (offset >= o->onode.size) {
    return r;
  }

  // generally, don't buffer anything, unless the client explicitly requests
  // it.
  bool buffered = false;
  // 访问建议决定是否回填新读数据，已有写缓冲的可见性另行判断。
  if (op_flags & CEPH_OSD_OP_FLAG_FADVISE_WILLNEED) {
    dout(20) << __func__ << " will do buffered read" << dendl;
    buffered = true;
  } else if (cct->_conf->bluestore_default_buffered_read &&
	     (op_flags & (CEPH_OSD_OP_FLAG_FADVISE_DONTNEED |
			  CEPH_OSD_OP_FLAG_FADVISE_NOCACHE)) == 0) {
    dout(20) << __func__ << " defaulting to buffered read" << dendl;
    buffered = true;
  }

  // 将请求裁到对象末尾，避免返回末尾之外的空洞。
  if (offset + length > o->onode.size) {
    length = o->onode.size - offset;
  }

  auto start = mono_clock::now();
  // 根据逻辑范围载入需要的映射分片。
  o->extent_map.fault_range(db, offset, length);
  log_latency(__func__,
    l_bluestore_read_onode_meta_lat,
    mono_clock::now() - start,
    cct->_conf->bluestore_log_op_age,
    "", l_bluestore_slow_read_onode_meta_count);
  _dump_onode<30>(cct, *o);

  // for deep-scrub, we only read dirty cache and bypass clean cache in
  // order to read underlying block device in case there are silent disk errors.
  // 巡检绕过干净缓存，仍需保留尚未完成的写入结果。
  if (op_flags & CEPH_OSD_OP_FLAG_SCRUB) {
    dout(20) << __func__ << " will bypass cache and do direct read" << dendl;
    read_cache_policy = BufferSpace::BYPASS_CLEAN_CACHE;
  }

  // build blob-wise list to of stuff read (that isn't cached)
  ready_regions_t ready_regions;
  blobs2read_t blobs2read;
  // 区分已就绪的缓存片段与仍需读取的物理范围。
  _read_cache(o, offset, length, read_cache_policy, ready_regions, blobs2read);

  bool is_miss = !blobs2read.empty();
  ceph::mono_clock::time_point miss_start_time;


  // read raw blob data.
  start = mono_clock::now(); // for the sake of simplicity
                             // measure the whole block below.
                             // The error isn't that much...
  vector<bufferlist> compressed_blob_bls;
  IOContext ioc(cct, NULL, !cct->_conf->bluestore_fail_eio);
  // 先准备所有缺口的设备请求，准备失败时直接返回错误。
  r = _prepare_read_ioc(blobs2read, &compressed_blob_bls, &ioc);
  // we always issue aio for reading, so errors other than EIO are not allowed
  if (r < 0)
    return r;

  int64_t num_ios = blobs2read.size();
  // 全部命中或只有空洞时无需提交设备请求。
  if (ioc.has_pending_aios()) {
    num_ios = ioc.get_num_ios();
    
    if (is_miss) {
      miss_start_time = ceph::mono_clock::now();
    }

    // 批量提交后等待完成，缓冲就绪才能校验和拼接。
    bdev->aio_submit(&ioc);
    dout(20) << __func__ << " waiting for aio" << dendl;
    ioc.aio_wait();
    if (is_miss) {
      logger->tinc(l_bluestore_buffer_miss_lat, ceph::mono_clock::now() - miss_start_time);
    }

    // 设备返回的读取错误直接上报，不走下面的校验重试。
    r = ioc.get_return_value();
    if (r < 0) {
      ceph_assert(r == -EIO); // no other errors allowed
      return -EIO;
    }
  }
  if (op_flags & CEPH_OSD_OP_FLAG_SCRUB) {
    log_latency_fn_scrub(__func__,
      l_bluestore_read_wait_aio_lat,
      mono_clock::now() - start,
      cct->_conf->bluestore_log_scrub_op_age,
      [&](auto lat) { return ", num_ios = " + stringify(num_ios); },
      l_bluestore_slow_read_wait_aio_count
    );
  } else {
    log_latency_fn(__func__,
      l_bluestore_read_wait_aio_lat,
      mono_clock::now() - start,
      cct->_conf->bluestore_log_op_age,
      [&](auto lat) { return ", num_ios = " + stringify(num_ios); },
      l_bluestore_slow_read_wait_aio_count
    );
  }

  if (cct->_conf->bluestore_frag_runtime) {
    _measure_runtime_frag(c, blobs2read);
  }

  if ((op_flags & CEPH_OSD_OP_FLAG_SCRUB) && cct->_conf->bluestore_frag_static) {
    if (!o->extent_map.extent_map.empty()) {
      o->extent_map.fault_range(db, 0, OBJECT_MAX_SIZE);
      auto it = o->extent_map.extent_map.begin();
      uint64_t first_extent_offset = it->logical_offset;
      if (offset <= first_extent_offset && first_extent_offset < offset + length) {
        _measure_static_frag(c, o);
      }
    }
  }

  bool csum_error = false;
  // 拼装时同时传入回填策略和独立的校验错误标志。
  r = _generate_read_result_bl(o, offset, length, ready_regions,
                              compressed_blob_bls, blobs2read,
                              buffered && !ioc.skip_cache(),
                              &csum_error, bl);
  // 这里依据校验标志决定重试，其他拼装错误没有进入该分支。
  if (csum_error) {
    // Handles spurious read errors caused by a kernel bug.
    // We sometimes get all-zero pages as a result of the read under
    // high memory pressure. Retrying the failing read succeeds in most 
    // cases.
    // See also: http://tracker.ceph.com/issues/22464
    // 耗尽重试次数后上报读错误，否则重新走完整读取路径。
    if (retry_count >= cct->_conf->bluestore_retry_disk_reads) {
      return -EIO;
    }
    return _do_read(c, o, offset, length, bl, op_flags, retry_count + 1);
  }
  // 解压失败也可能未置校验标志，此时拼装返回的负值会被缓冲长度覆盖。
  r = bl.length();
  if (retry_count) {
    logger->inc(l_bluestore_reads_with_retries);
    dout(5) << __func__ << " read at 0x" << std::hex << offset << "~" << length
            << " failed " << std::dec << retry_count << " times before succeeding" << dendl;
    stringstream s;
    s << " reads with retries: " << logger->get(l_bluestore_reads_with_retries);
    _set_spurious_read_errors_alert(s.str());
  }
  return r;
}

// 读改写需要固定长度，读取未覆盖到的末尾按零填充。
void inline BlueStore::_do_read_and_pad(
  Collection* c,
  OnodeRef& o,
  uint32_t offset,
  uint32_t length,
  ceph::buffer::list& bl)
{
  int r = _do_read(c, o, offset, length, bl, 0);
  // 读改写只允许成功短读后补零，负值会触发断言。
  ceph_assert(r >= 0 && r <= (int)length);
  size_t zlen = length - r;
  if (zlen > 0) {
    bl.append_zero(zlen);
    logger->inc(l_bluestore_write_pad_bytes, zlen);
  }
}

// 按块内偏移验证盘上数据，保留出错位置供定位。
int BlueStore::_verify_csum(OnodeRef& o,
			    const bluestore_blob_t* blob, uint64_t blob_xoffset,
			    const bufferlist& bl,
			    uint64_t logical_offset)
{
  int bad;
  uint64_t bad_csum;
  auto start = mono_clock::now();
  int r = blob->verify_csum(blob_xoffset, bl, &bad, &bad_csum);
  if (cct->_conf->bluestore_debug_inject_csum_err_probability > 0 &&
      (rand() % 10000) < cct->_conf->bluestore_debug_inject_csum_err_probability * 10000.0) {
    derr << __func__ << " injecting bluestore checksum verifcation error" << dendl;
    bad = blob_xoffset;
    r = -1;
    bad_csum = 0xDEADBEEF;
  }
  if (r < 0) {
    if (r == -1) {
      PExtentVector pex;
      blob->map(
	bad,
	blob->get_csum_chunk_size(),
	[&](uint64_t offset, uint64_t length) {
	  pex.emplace_back(bluestore_pextent_t(offset, length));
          return 0;
	});
      derr << __func__ << " bad "
	   << Checksummer::get_csum_type_string(blob->csum_type)
	   << "/0x" << std::hex << blob->get_csum_chunk_size()
	   << " checksum at blob offset 0x" << bad
	   << ", got 0x" << bad_csum << ", expected 0x"
	   << blob->get_csum_item(bad / blob->get_csum_chunk_size()) << std::dec
	   << ", device location " << pex
	   << ", logical extent 0x" << std::hex
	   << (logical_offset + bad - blob_xoffset) << "~"
	   << blob->get_csum_chunk_size() << std::dec
	   << ", object " << o->oid
	   << dendl;
    } else {
      derr << __func__ << " failed with exit code: " << cpp_strerror(r) << dendl;
    }
  }
  log_latency(__func__,
    l_bluestore_csum_lat,
    mono_clock::now() - start,
    cct->_conf->bluestore_log_op_age);
  // 启用忽略校验错误时向拼装路径返回成功，因此不会触发校验重试。
  if (cct->_conf->bluestore_ignore_data_csum) {
    return 0;
  }
  return r;
}

// 按盘上压缩头选择解压器，不能套用当前写入的默认算法。
int BlueStore::_decompress(bufferlist& source, bufferlist* result)
{
  int r = 0;
  auto start = mono_clock::now();
  auto i = source.cbegin();
  bluestore_compression_header_t chdr;
  // 先消费压缩头，迭代器随后指向压缩负载。
  decode(chdr, i);
  int alg = int(chdr.type);
  CompressorRef cp =
    alg < int(compressors.size()) ? compressors[alg] : CompressorRef();
  if (!cp.get()) {
    // 需要解压却找不到对应实现时报告读取失败。
    if (alg != Compressor::COMP_ALG_NONE) {
      // if compressor isn't available - error, because cannot return
      // decompressed data?
      const char* alg_name = Compressor::get_comp_alg_name(alg);
      derr << __func__ << " can't locate compressor plugin for " << alg_name
           << dendl;
      _set_compression_alert(false, alg_name);
      r = -EIO;
    } else {
      dout(0) << __func__
              << " [warn] Compressed Blob has got no alg in the header "
              << dendl;
      // 无压缩算法标记表示剩余内容可原样取出。
      i.copy_all(*result);
    }
  } else {
    ceph_assert((int)cp->get_type() == alg);
    // 使用头中记录的有效长度解压，避免把设备对齐填充当作负载。
    r = cp->decompress(i, chdr.length, *result, chdr.compressor_message);
    if (r < 0) {
      derr << __func__ << " decompression failed with exit code " << r << dendl;
      r = -EIO;
    }
  }
  log_latency(__func__,
    l_bluestore_decompress_lat,
    mono_clock::now() - start,
    cct->_conf->bluestore_log_op_age);
  return r;
}

// this stores fiemap into interval_set, other variations
// use it internally
// 收集请求范围内有映射的对象逻辑区间，省略空洞，供稀疏读取使用。
int BlueStore::_fiemap(
  CollectionHandle &c_,
  const ghobject_t& oid,
  uint64_t offset,
  size_t length,
  interval_set<uint64_t>& destset)
{
  Collection *c = static_cast<Collection *>(c_.get());
  if (!c->exists)
    return -ENOENT;
  auto start = mono_clock::now();
  {
    std::shared_lock l(c->lock);

    OnodeRef o = c->get_onode(oid, false);
    if (!o || !o->exists) {
      logger->tinc_with_max(l_bluestore_fiemap_lat, mono_clock::now() - start);
      return -ENOENT;
    }
    _dump_onode<30>(cct, *o);

    dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
	     << " size 0x" << o->onode.size << std::dec << dendl;

    boost::intrusive::set<Extent>::iterator ep, eend;
    // 已到对象末尾时成功返回空结果，区别于上面找不到对象的情况。
    if (offset >= o->onode.size)
      goto out;

    // 按当前对象大小裁剪，满足 readv 对区间上界的要求。
    if (offset + length > o->onode.size) {
      length = o->onode.size - offset;
    }

    // 只调入相交的映射分片，枚举过程无需读取对象数据。
    o->extent_map.fault_range(db, offset, length);
    eend = o->extent_map.extent_map.end();
    ep = o->extent_map.seek_lextent(offset);
    while (length > 0) {
      dout(20) << __func__ << " offset " << offset << dendl;
      if (ep != eend && ep->logical_offset + ep->length <= offset) {
        ++ep;
        continue;
      }

      uint64_t x_len = length;
      if (ep != eend && ep->logical_offset <= offset) {
        uint64_t x_off = offset - ep->logical_offset;
        x_len = std::min(x_len, ep->length - x_off);
        dout(30) << __func__ << " lextent 0x" << std::hex << offset << "~"
	         << x_len << std::dec << " blob " << ep->blob << dendl;
        // 只记录映射与剩余请求的交集，相邻区间由集合合并。
        destset.insert(offset, x_len);
        length -= x_len;
        offset += x_len;
        if (x_off + x_len == ep->length)
	  ++ep;
        continue;
      }
      // 空洞只推进游标，下一条映射在请求之外时跳过全部余量。
      if (ep != eend &&
	  ep->logical_offset > offset &&
	  ep->logical_offset - offset < x_len) {
        x_len = ep->logical_offset - offset;
      }
      offset += x_len;
      length -= x_len;
    }
  }

 out:
  logger->tinc_with_max(l_bluestore_fiemap_lat, mono_clock::now() - start);
  dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
	   << " size = 0x(" << destset << ")" << std::dec << dendl;
  return 0;
}

// 成功后编码逻辑区间集合，失败时不向输出追加内容。
int BlueStore::fiemap(
  CollectionHandle &c_,
  const ghobject_t& oid,
  uint64_t offset,
  size_t length,
  bufferlist& bl)
{
  interval_set<uint64_t> m;
  int r = _fiemap(c_, oid, offset, length, m);
  if (r >= 0) {
    encode(m, bl);
  }
  return r;
}

// 将区间索引移交给需要按起点查找长度的调用方。
int BlueStore::fiemap(
  CollectionHandle &c_,
  const ghobject_t& oid,
  uint64_t offset,
  size_t length,
  map<uint64_t, uint64_t>& destmap)
{
  interval_set<uint64_t> m;
  int r = _fiemap(c_, oid, offset, length, m);
  if (r >= 0) {
    destmap = std::move(m).detach();
  }
  return r;
}

// 按区间顺序拼接对象数据，未请求的间隙不占输出字节。
int BlueStore::readv(
  CollectionHandle &c_,
  const ghobject_t& oid,
  interval_set<uint64_t>& m,
  bufferlist& bl,
  uint32_t op_flags)
{
  auto start = mono_clock::now();
  Collection *c = static_cast<Collection *>(c_.get());
  const coll_t &cid = c->get_cid();
  dout(15) << __func__ << " " << cid << " " << oid
           << " fiemap " << m
           << dendl;
  if (!c->exists)
    return -ENOENT;

  bl.clear();
  int r;
  {
    // 持集合读锁完成查找和整组读取，避免写入在不同区间之间替换映射。
    std::shared_lock l(c->lock);
    auto start1 = mono_clock::now();
    OnodeRef o = c->get_onode(oid, false);
    log_latency("get_onode@read",
      l_bluestore_read_onode_meta_lat,
      mono_clock::now() - start1,
      cct->_conf->bluestore_log_op_age);
    if (!o || !o->exists) {
      r = -ENOENT;
      goto out;
    }

    // 即使没有区间也先检查对象是否存在，空集合不能再取首尾边界。
    if (m.empty()) {
      r = 0;
      goto out;
    }

    // 所有区间共享一次读取的重试预算。
    r = _do_readv(c, o, m, bl, op_flags);
    if (r == -EIO) {
      logger->inc(l_bluestore_read_eio);
    }
  }

 out:
  if (r >= 0 && _debug_data_eio(oid)) {
    r = -EIO;
    derr << __func__ << " " << c->cid << " " << oid << " INJECT EIO" << dendl;
  } else if (oid.hobj.pool > 0 &&  /* FIXME, see #23029 */
             cct->_conf->bluestore_debug_random_read_err &&
             (rand() % (int)(cct->_conf->bluestore_debug_random_read_err *
                             100.0)) == 0) {
    dout(0) << __func__ << ": inject random EIO" << dendl;
    r = -EIO;
  }
  dout(10) << __func__ << " " << cid << " " << oid
           << " fiemap " << m << std::dec
           << " = " << r << dendl;
  if (op_flags & CEPH_OSD_OP_FLAG_SCRUB) {
    log_latency_scrub(__func__,
      l_bluestore_read_lat,
      mono_clock::now() - start,
      cct->_conf->bluestore_log_scrub_op_age);
  } else {
    log_latency(__func__,
      l_bluestore_read_lat,
      mono_clock::now() - start,
      cct->_conf->bluestore_log_op_age);
  }
  return r;
}

// 分区间保存缓存命中和设备读结果，合并提交后再逐段校验。
int BlueStore::_do_readv(
  Collection *c,
  OnodeRef& o,
  const interval_set<uint64_t>& m,
  bufferlist& bl,
  uint32_t op_flags,
  uint64_t retry_count)
{
  FUNCTRACE(cct);
  int r = 0;
  int read_cache_policy = 0; // do not bypass clean or dirty cache

  dout(20) << __func__ << " fiemap " << m << std::hex
           << " size 0x" << o->onode.size << " (" << std::dec
           << o->onode.size << ")" << dendl;

  // generally, don't buffer anything, unless the client explicitly requests
  // it.
  bool buffered = false;
  if (op_flags & CEPH_OSD_OP_FLAG_FADVISE_WILLNEED) {
    dout(20) << __func__ << " will do buffered read" << dendl;
    buffered = true;
  } else if (cct->_conf->bluestore_default_buffered_read &&
             (op_flags & (CEPH_OSD_OP_FLAG_FADVISE_DONTNEED |
                          CEPH_OSD_OP_FLAG_FADVISE_NOCACHE)) == 0) {
    dout(20) << __func__ << " defaulting to buffered read" << dendl;
    buffered = true;
  }
  // this method must be idempotent since we may call it several times
  // before we finally read the expected result.
  // 后段校验失败会重读整组，先清掉上一轮已拼接的前缀。
  bl.clear();

  // call fiemap first!
  // 调用方须先限制区间边界，这里越过对象末尾会触发断言。
  ceph_assert(m.range_start() <= o->onode.size);
  ceph_assert(m.range_end() <= o->onode.size);
  auto start = mono_clock::now();
  o->extent_map.fault_range(db, m.range_start(), m.range_end() - m.range_start());
  log_latency(__func__,
    l_bluestore_read_onode_meta_lat,
    mono_clock::now() - start,
    cct->_conf->bluestore_log_op_age,
    "", l_bluestore_slow_read_onode_meta_count);
  _dump_onode<30>(cct, *o);

  IOContext ioc(cct, NULL, !cct->_conf->bluestore_fail_eio);
  vector<std::tuple<ready_regions_t, vector<bufferlist>, blobs2read_t>> raw_results;
  // 每个区间保留独立的就绪片段、压缩数据和待读块，两次遍历按相同下标对应。
  raw_results.reserve(m.num_intervals());
  int i = 0;
  for (auto p = m.begin(); p != m.end(); p++, i++) {
    raw_results.push_back({});
    // 先取本段缓存，再把缺口的设备请求加入整组共用的上下文。
    _read_cache(o, p.get_start(), p.get_len(), read_cache_policy,
                std::get<0>(raw_results[i]), std::get<2>(raw_results[i]));
    r = _prepare_read_ioc(std::get<2>(raw_results[i]), &std::get<1>(raw_results[i]), &ioc);
    // we always issue aio for reading, so errors other than EIO are not allowed
    if (r < 0)
      return r;
    if (cct->_conf->bluestore_frag_runtime) {
      _measure_runtime_frag(c, std::get<2>(raw_results[i]));
    }
  }

  auto num_ios = m.size();
  // 有待发请求才提交并等待，设备报错直接返回，不消耗校验重试次数。
  if (ioc.has_pending_aios()) {
    num_ios = ioc.get_num_ios();
    ceph::mono_clock::time_point miss_start_time = ceph::mono_clock::now();

    bdev->aio_submit(&ioc);
    dout(20) << __func__ << " waiting for aio" << dendl;
    ioc.aio_wait();

    logger->tinc(l_bluestore_buffer_miss_lat, ceph::mono_clock::now() - miss_start_time);
    r = ioc.get_return_value();
    if (r < 0) {
      ceph_assert(r == -EIO); // no other errors allowed
      return -EIO;
    }
  }
  if (op_flags & CEPH_OSD_OP_FLAG_SCRUB) {
    log_latency_fn_scrub(__func__,
      l_bluestore_read_wait_aio_lat,
      mono_clock::now() - start,
      cct->_conf->bluestore_log_scrub_op_age,
      [&](auto lat) { return ", num_ios = " + stringify(num_ios); },
      l_bluestore_slow_read_wait_aio_count
    );
  } else {
    log_latency_fn(__func__,
      l_bluestore_read_wait_aio_lat,
      mono_clock::now() - start,
      cct->_conf->bluestore_log_op_age,
      [&](auto lat) { return ", num_ios = " + stringify(num_ios); },
      l_bluestore_slow_read_wait_aio_count
    );
  }

  if ((op_flags & CEPH_OSD_OP_FLAG_SCRUB) && cct->_conf->bluestore_frag_static) {
    if (!o->extent_map.extent_map.empty()) {
      o->extent_map.fault_range(db, 0, OBJECT_MAX_SIZE);
      auto it = o->extent_map.extent_map.begin();
      uint64_t first_extent_offset = it->logical_offset;
      for (auto& p : m) {
        uint64_t off = p.first;
        uint64_t len = p.second;

        if (off <= first_extent_offset &&
            first_extent_offset < off + len) {
          _measure_static_frag(c, o);
          break;
        }
      }
    }
  }

  ceph_assert(raw_results.size() == (size_t)m.num_intervals());
  i = 0;
  for (auto p = m.begin(); p != m.end(); p++, i++) {
    bool csum_error = false;
    bufferlist t;
    // 这里仅用校验标志决定重读，拼装函数返回的其他负值未被单独检查。
    r = _generate_read_result_bl(o, p.get_start(), p.get_len(),
                                 std::get<0>(raw_results[i]),
                                 std::get<1>(raw_results[i]),
                                 std::get<2>(raw_results[i]),
                                 buffered, &csum_error, t);
    if (csum_error) {
      // Handles spurious read errors caused by a kernel bug.
      // We sometimes get all-zero pages as a result of the read under
      // high memory pressure. Retrying the failing read succeeds in most
      // cases.
      // See also: http://tracker.ceph.com/issues/22464
      if (retry_count >= cct->_conf->bluestore_retry_disk_reads) {
        return -EIO;
      }
      // 仍有预算就从第一个区间重来，已回填的缓存仍可命中。
      return _do_readv(c, o, m, bl, op_flags, retry_count + 1);
    }
    // 只追加当前区间的结果，调用方用原区间表恢复各段的对象偏移。
    bl.claim_append(t);
  }
  if (retry_count) {
    logger->inc(l_bluestore_reads_with_retries);
    dout(5) << __func__ << " read fiemap " << m
            << " failed " << retry_count << " times before succeeding"
            << dendl;
  }
  return bl.length();
}

int BlueStore::dump_onode(CollectionHandle &c_,
  const ghobject_t& oid,
  const string& section_name,
  Formatter *f)
{
  Collection *c = static_cast<Collection *>(c_.get());
  dout(15) << __func__ << " " << c->cid << " " << oid << dendl;
  if (!c->exists)
    return -ENOENT;

  int r;
  {
    std::shared_lock l(c->lock);

    OnodeRef o = c->get_onode(oid, false);
    if (!o || !o->exists) {
      r = -ENOENT;
      goto out;
    }
    // FIXME minor: actually the next line isn't enough to
    // load shared blobs. Leaving as is for now..
    //
    o->extent_map.fault_range(db, 0, OBJECT_MAX_SIZE);

    _dump_onode<0>(cct, *o);
    f->open_object_section(section_name.c_str());
    o->dump(f);
    f->close_section();
    r = 0;
  }
 out:
  dout(10) << __func__ << " " << c->cid << " " << oid
	   << " = " << r << dendl;
  return r;
}

int BlueStore::getattr(
  CollectionHandle &c_,
  const ghobject_t& oid,
  const char *name,
  bufferptr& value)
{
  Collection *c = static_cast<Collection *>(c_.get());
  dout(15) << __func__ << " " << c->cid << " " << oid << " " << name << dendl;
  if (!c->exists)
    return -ENOENT;
  auto start = mono_clock::now();
  int r;
  {
    std::shared_lock l(c->lock);
    mempool::bluestore_cache_meta::string k(name);

    OnodeRef o = c->get_onode(oid, false);
    if (!o || !o->exists) {
      r = -ENOENT;
      goto out;
    }

    if (!o->onode.attrs.count(k)) {
      r = -ENODATA;
      goto out;
    }
    value = o->onode.attrs[k];
    r = 0;
  }
 out:
  if (r == 0 && _debug_mdata_eio(oid)) {
    r = -EIO;
    derr << __func__ << " " << c->cid << " " << oid << " INJECT EIO" << dendl;
  }
  logger->tinc_with_max(l_bluestore_getattr_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << oid << " " << name
	   << " = " << r << dendl;
  return r;
}

int BlueStore::getattrs(
  CollectionHandle &c_,
  const ghobject_t& oid,
  map<string,bufferptr,less<>>& aset)
{
  Collection *c = static_cast<Collection *>(c_.get());
  dout(15) << __func__ << " " << c->cid << " " << oid << dendl;
  if (!c->exists)
    return -ENOENT;
  auto start = mono_clock::now();
  int r;
  {
    std::shared_lock l(c->lock);

    OnodeRef o = c->get_onode(oid, false);
    if (!o || !o->exists) {
      r = -ENOENT;
      goto out;
    }
    aset.clear();
    for (auto& i : o->onode.attrs) {
      aset.emplace(i.first.c_str(), i.second);
    }
    r = 0;
  }

 out:
  if (r == 0 && _debug_mdata_eio(oid)) {
    r = -EIO;
    derr << __func__ << " " << c->cid << " " << oid << " INJECT EIO" << dendl;
  }
  logger->tinc_with_max(l_bluestore_getattr_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << oid
	   << " = " << r << dendl;
  return r;
}

int BlueStore::list_collections(vector<coll_t>& ls)
{
  auto start = mono_clock::now();
  std::shared_lock l(coll_lock);
  ls.reserve(coll_map.size());
  for (auto p = coll_map.begin(); p != coll_map.end(); ++p)
    ls.push_back(p->first);
  logger->tinc_with_max(l_bluestore_collection_lat, mono_clock::now() - start);
  return 0;
}

bool BlueStore::collection_exists(const coll_t& c)
{
  auto start = mono_clock::now();
  std::shared_lock l(coll_lock);
  bool exists = coll_map.count(c);
  logger->tinc_with_max(l_bluestore_collection_lat, mono_clock::now() - start);
  return exists;
}

int BlueStore::collection_empty(CollectionHandle& ch, bool *empty)
{
  // collection_empty delegates to collection_list; measuring both would double-count.
  dout(15) << __func__ << " " << ch->cid << dendl;
  vector<ghobject_t> ls;
  ghobject_t next;
  int r = collection_list(ch, ghobject_t(), ghobject_t::get_max(), 1,
			  &ls, &next);
  if (r < 0) {
    derr << __func__ << " collection_list returned: " << cpp_strerror(r)
         << dendl;
    return r;
  }
  *empty = ls.empty();
  dout(10) << __func__ << " " << ch->cid << " = " << (int)(*empty) << dendl;
  return 0;
}

int BlueStore::collection_bits(CollectionHandle& ch)
{
  dout(15) << __func__ << " " << ch->cid << dendl;
  auto start = mono_clock::now();
  Collection *c = static_cast<Collection*>(ch.get());
  std::shared_lock l(c->lock);
  logger->tinc_with_max(l_bluestore_collection_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << ch->cid << " = " << c->cnode.bits << dendl;
  return c->cnode.bits;
}

// 按对象比较顺序分页列举集合，返回下一页起点。
int BlueStore::collection_list(
  CollectionHandle &c_, const ghobject_t& start, const ghobject_t& end, int max,
  vector<ghobject_t> *ls, ghobject_t *pnext)
{
  Collection *c = static_cast<Collection *>(c_.get());
  // 在取得集合读锁前等先前变更提交，数据库枚举才能见到对应主键。
  c->flush();
  dout(15) << __func__ << " " << c->cid
           << " start " << start << " end " << end << " max " << max << dendl;
  int r;
  {
    std::shared_lock l(c->lock);
    r = _collection_list(c, start, end, max, false, ls, pnext);
  }

  dout(10) << __func__ << " " << c->cid
    << " start " << start << " end " << end << " max " << max
    << " = " << r << ", ls.size() = " << ls->size()
    << ", next = " << (pnext ? *pnext : ghobject_t())  << dendl;
  return r;
}

// 兼容入口保留历史键顺序及边界选取方式。
int BlueStore::collection_list_legacy(
  CollectionHandle &c_, const ghobject_t& start, const ghobject_t& end, int max,
  vector<ghobject_t> *ls, ghobject_t *pnext)
{
  Collection *c = static_cast<Collection *>(c_.get());
  c->flush();
  dout(15) << __func__ << " " << c->cid
           << " start " << start << " end " << end << " max " << max << dendl;
  int r;
  {
    std::shared_lock l(c->lock);
    r = _collection_list(c, start, end, max, true, ls, pnext);
  }

  dout(10) << __func__ << " " << c->cid
    << " start " << start << " end " << end << " max " << max
    << " = " << r << ", ls.size() = " << ls->size()
    << ", next = " << (pnext ? *pnext : ghobject_t())  << dendl;
  return r;
}

// 对集合可见范围与调用方区间求交，排除分片记录并控制分页。
int BlueStore::_collection_list(
  Collection *c, const ghobject_t& start, const ghobject_t& end, int max,
  bool legacy, vector<ghobject_t> *ls, ghobject_t *pnext)
{
  if (!c->exists)
    return -ENOENT;

  ghobject_t static_next;
  std::unique_ptr<CollectionListIterator> it;
  ghobject_t coll_range_temp_start, coll_range_temp_end;
  ghobject_t coll_range_start, coll_range_end;
  std::vector<std::tuple<ghobject_t, ghobject_t>> ranges;

  // 调用方不需要续读位置时使用局部变量接收。
  if (!pnext)
    pnext = &static_next;

  auto log_latency = make_scope_guard(
    [&, start_time = mono_clock::now(), func_name = __func__] {
    log_latency_fn(
      func_name,
      l_bluestore_clist_lat,
      mono_clock::now() - start_time,
      cct->_conf->bluestore_log_collection_list_age,
      [&](const ceph::timespan& lat) {
	ostringstream ostr;
	ostr << ", lat = " << timespan_str(lat)
	     << " cid =" << c->cid
	     << " start " << start << " end " << end
	     << " max " << max;
	return ostr.str();
      });
  });

  // 最大对象标识表示枚举已结束，无需再构造数据库游标。
  if (start.is_max() || start.hobj.is_max()) {
    *pnext = ghobject_t::get_max();
    return 0;
  }
  // 结合集合当前前缀位数计算临时池和普通池的独立边界。
  get_coll_range(c->cid, c->cnode.bits, &coll_range_temp_start,
                 &coll_range_temp_end, &coll_range_start, &coll_range_end, legacy);
  dout(20) << __func__
    << " range " << coll_range_temp_start
    << " to " << coll_range_temp_end
    << " and " << coll_range_start
    << " to " << coll_range_end
    << " start " << start << dendl;

  // if specified start is not specifically in the pg normal range, we should start with temp iter
 // 从集合开头或临时对象开始时才需要先扫描非空临时段。
 if ((start == ghobject_t() ||
      start.hobj == hobject_t() ||
      start == c->cid.get_min_hobj() ||
      start.hobj.is_temp())
    && coll_range_temp_start != coll_range_temp_end) {
    ranges.push_back(std::tuple(std::move(coll_range_temp_start), std::move(coll_range_temp_end)));
  }
  // if end param is in temp section, then we do not need to proceed to the normal section
  // 若请求上界仍在临时池中，就不用再访问普通对象。
  if (!end.hobj.is_temp()) {
    ranges.push_back(std::tuple(std::move(coll_range_start), std::move(coll_range_end)));
  }

  for (const auto & [cur_range_start, cur_range_end] : ranges) {
    dout(30) << __func__ << " cur_range " << cur_range_start << " to " << cur_range_end << dendl;

    // 按两端较严格的边界裁剪，交集为空则换下一段。
    const ghobject_t low = start > cur_range_start ? start : cur_range_start;
    const ghobject_t high = end < cur_range_end ? end : cur_range_end;
    if (low >= high) {
      continue;
    }

    std::string kv_low_key, kv_high_key;
    // 数据库只按定长前缀粗筛，完整对象边界在迭代时判断。
    _key_encode_prefix(low, &kv_low_key);
    _key_encode_prefix(high, &kv_high_key);
    kv_high_key.push_back('\xff');
    dout(30) << __func__ << " kv_low_key: " << kv_low_key << " kv_high_key: " << kv_high_key << dendl;
    const KeyValueDB::IteratorBounds bounds = KeyValueDB::IteratorBounds{std::move(kv_low_key), std::move(kv_high_key)};
    // 兼容路径沿原键序遍历，新路径修正同哈希内的对象顺序。
    if (legacy) {
      it = std::make_unique<SimpleCollectionListIterator>(
              cct, db->get_iterator(PREFIX_OBJ, 0, std::move(bounds)));
    } else {
      it = std::make_unique<SortedCollectionListIterator>(
              db->get_iterator(PREFIX_OBJ, 0, std::move(bounds)));
    }
    it->lower_bound(low);
    while (it->valid()) {
      // 跳过下界之前的记录，到上界之后停止本段。
      if (it->oid() < low) {
        it->next();
        continue;
      }
      if (it->oid() > high) {
        break;
      }
      // 满页或恰遇排除的上界时返回当前未消费的对象作为续读位置。
      if (ls->size() >= (unsigned)max || it->oid() == high) {
        *pnext = it->oid();
        return 0;
      }
      dout(20) << __func__ << " oid " << it->oid() << dendl;
      ls->push_back(it->oid());
      it->next();
    }
  }
  // 所有区间均已走完时返回最大标识。
  *pnext = ghobject_t::get_max();
  return 0;
}

// 一次读取对象映射表的头部和全部用户键值。
int BlueStore::omap_get(
  CollectionHandle &c_,    ///< [in] Collection containing oid
  const ghobject_t &oid,   ///< [in] Object containing omap
  bufferlist *header,      ///< [out] omap header
  map<string, bufferlist> *out /// < [out] Key to value map
  )
{
  Collection *c = static_cast<Collection *>(c_.get());
  auto start = mono_clock::now();
  int r = _omap_get(c, oid, header, out);
  logger->tinc_with_max(l_bluestore_omap_get_lat, mono_clock::now() - start);
  return r;
}

// 持集合读锁取得有效节点，防止遍历时对象被删除或换名。
int BlueStore::_omap_get(
  Collection *c,    ///< [in] Collection containing oid
  const ghobject_t &oid,   ///< [in] Object containing omap
  bufferlist *header,      ///< [out] omap header
  map<string, bufferlist> *out /// < [out] Key to value map
  )
{
  dout(15) << __func__ << " " << c->get_cid() << " oid " << oid << dendl;
  if (!c->exists)
    return -ENOENT;
  std::shared_lock l(c->lock);
  int r = 0;
  OnodeRef o = c->get_onode(oid, false);
  if (!o || !o->exists) {
    r = -ENOENT;
    goto out;
  }
  r = _onode_omap_get(o, header, out);
 out:
  dout(10) << __func__ << " " << c->get_cid() << " oid " << oid << " = " << r
	   << dendl;
  return r;
}

// 以对象头键和尾键为界扫描数据库，将内部键转换回用户键。
int BlueStore::_onode_omap_get(
  const OnodeRef &o,           ///< [in] Object containing omap
  bufferlist *header,          ///< [out] omap header
  map<string, bufferlist> *out /// < [out] Key to value map
)
{
  int r = 0;
  if (!o || !o->exists) {
    r = -ENOENT;
    goto out;
  }
  // 对象存在但没有映射表时直接成功，无需访问数据库。
  if (!o->onode.has_omap())
    goto out;
  // 等待先前对象变更提交，附属键不会从对象数据缓存中读取。
  o->flush();
  {
    const string& prefix = o->get_omap_prefix();
    string head, tail;
    o->get_omap_header(&head);
    o->get_omap_tail(&tail);
    KeyValueDB::Iterator it = db->get_iterator(prefix, 0, KeyValueDB::IteratorBounds{head, tail});
    it->lower_bound(head);
    while (it->valid()) {
      // 头键单独返回，遇到尾标记时停止，普通条目去掉内部前缀。
      if (it->key() == head) {
        dout(30) << __func__ << "  got header" << dendl;
        *header = it->value();
      } else if (it->key() >= tail) {
        dout(30) << __func__ << "  reached tail" << dendl;
        break;
      } else {
        string user_key;
        o->decode_omap_key(it->key(), &user_key);
        dout(20) << __func__ << "  got " << pretty_binary_string(it->key())
          << " -> " << user_key << dendl;
        (*out)[user_key] = it->value();
      }
      it->next();
    }
  }
out:
  return r;
}

// 仅读取映射表头部，缺少对象与对象尚无映射表分别处理。
int BlueStore::omap_get_header(
  CollectionHandle &c_,                ///< [in] Collection containing oid
  const ghobject_t &oid,   ///< [in] Object containing omap
  bufferlist *header,      ///< [out] omap header
  bool allow_eio ///< [in] don't assert on eio
  )
{
  Collection *c = static_cast<Collection *>(c_.get());
  dout(15) << __func__ << " " << c->get_cid() << " oid " << oid << dendl;
  if (!c->exists)
    return -ENOENT;
  auto start = mono_clock::now();
  std::shared_lock l(c->lock);
  int r = 0;
  OnodeRef o = c->get_onode(oid, false);
  if (!o || !o->exists) {
    r = -ENOENT;
    goto out;
  }
  if (!o->onode.has_omap())
    goto out;
  // 主记录指示已有映射表时，先等待附属键提交再查头键。
  o->flush();
  {
    string head;
    o->get_omap_header(&head);
    if (db->get(o->get_omap_prefix(), head, header) >= 0) {
      dout(30) << __func__ << "  got header" << dendl;
    } else {
      dout(30) << __func__ << "  no header" << dendl;
    }
  }
 out:
  logger->tinc_with_max(l_bluestore_omap_get_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->get_cid() << " oid " << oid << " = " << r
	   << dendl;
  return r;
}

// 按给定用户键集合读取值，结果仅包含成功查到的条目。
int BlueStore::omap_get_values(
  CollectionHandle &c_,        ///< [in] Collection containing oid
  const ghobject_t &oid,       ///< [in] Object containing omap
  const set<string> &keys,     ///< [in] Keys to get
  map<string, bufferlist> *out ///< [out] Returned keys and values
  )
{
  Collection *c = static_cast<Collection *>(c_.get());
  dout(15) << __func__ << " " << c->get_cid() << " oid " << oid << dendl;
  if (!c->exists)
    return -ENOENT;
  std::shared_lock l(c->lock);
  auto start1 = mono_clock::now();
  int r = 0;
  string final_key;
  OnodeRef o = c->get_onode(oid, false);
  if (!o || !o->exists) {
    r = -ENOENT;
    goto out;
  }
  if (!o->onode.has_omap()) {
    goto out;
  }
  // 等待对象变更提交一次，随后复用同一对象的数据库键前缀。
  o->flush();
  {
    const string& prefix = o->get_omap_prefix();
    o->get_omap_key(string(), &final_key);
    size_t base_key_len = final_key.size();
    // 每轮恢复公共前缀长度，再拼入当前用户键。
    for (set<string>::const_iterator p = keys.begin(); p != keys.end(); ++p) {
      final_key.resize(base_key_len); // keep prefix
      final_key += *p;
      bufferlist val;
      if (db->get(prefix, final_key, &val) >= 0) {
	dout(30) << __func__ << "  got " << pretty_binary_string(final_key)
		 << " -> " << *p << dendl;
	out->insert(make_pair(*p, val));
      }
    }
  }
 out:
  c->store->log_latency(
    __func__,
    l_bluestore_omap_get_values_lat,
    mono_clock::now() - start1,
    c->store->cct->_conf->bluestore_log_omap_iterator_age);

  dout(10) << __func__ << " " << c->get_cid() << " oid " << oid << " = " << r
	   << dendl;
  return r;
}

// 逐项检查用户键是否存在，只返回命中的键名。
int BlueStore::omap_check_keys(
  CollectionHandle &c_,    ///< [in] Collection containing oid
  const ghobject_t &oid,   ///< [in] Object containing omap
  const set<string> &keys, ///< [in] Keys to check
  set<string> *out         ///< [out] Subset of keys defined on oid
  )
{
  Collection *c = static_cast<Collection *>(c_.get());
  dout(15) << __func__ << " " << c->get_cid() << " oid " << oid << dendl;
  if (!c->exists)
    return -ENOENT;
  auto start = mono_clock::now();
  std::shared_lock l(c->lock);
  int r = 0;
  string final_key;
  OnodeRef o = c->get_onode(oid, false);
  if (!o || !o->exists) {
    r = -ENOENT;
    goto out;
  }
  if (!o->onode.has_omap()) {
    goto out;
  }
  // 等待已有映射表的修改提交，避免按旧视图判断键是否存在。
  o->flush();
  {
    const string& prefix = o->get_omap_prefix();
    o->get_omap_key(string(), &final_key);
    size_t base_key_len = final_key.size();
    for (set<string>::const_iterator p = keys.begin(); p != keys.end(); ++p) {
      final_key.resize(base_key_len); // keep prefix
      final_key += *p;
      bufferlist val;
      if (db->get(prefix, final_key, &val) >= 0) {
	dout(30) << __func__ << "  have " << pretty_binary_string(final_key)
		 << " -> " << *p << dendl;
	out->insert(*p);
      } else {
	dout(30) << __func__ << "  miss " << pretty_binary_string(final_key)
		 << " -> " << *p << dendl;
      }
    }
  }
 out:
  logger->tinc_with_max(l_bluestore_omap_get_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->get_cid() << " oid " << oid << " = " << r
	   << dendl;
  return r;
}

// 按指定起点遍历对象用户键，由回调决定继续还是停止。
int BlueStore::omap_iterate(
  CollectionHandle &c_,   ///< [in] collection
  const ghobject_t &oid, ///< [in] object
  ObjectStore::omap_iter_seek_t start_from, ///< [in] where the iterator should point to at the beginning
  std::function<omap_iter_ret_t(std::string_view, std::string_view)> f
  )
{
  Collection *c = static_cast<Collection *>(c_.get());
  dout(10) << __func__ << " " << c->get_cid() << " " << oid << dendl;
  if (!c->exists) {
    return -ENOENT;
  }

  KeyValueDB::Iterator it;
  std::string tail;
  std::string seek_key;
  std::string_view::size_type userkey_offset_in_dbkey;
  {
    // 在集合读锁内取得对象、等待提交并建立有界游标。
    std::shared_lock l(c->lock);

    OnodeRef o = c->get_onode(oid, false);
    if (!o || !o->exists) {
      dout(10) << __func__ << " " << oid << "doesn't exist" <<dendl;
      return -ENOENT;
    }
    o->flush();
    dout(10) << __func__ << " has_omap = " << (int)o->onode.has_omap() <<dendl;
    if (!o->onode.has_omap()) {
      return 0; // nothing to do
    }

    // acquire data depedencies for seek & iterate
    // 保存定位键、尾界和用户键起点，离开锁后无需再访问对象节点。
    o->get_omap_key(start_from.seek_position, &seek_key);
    o->get_omap_tail(&tail);
    userkey_offset_in_dbkey = o->calc_userkey_offset_in_omap_key();

    // acquire the iterator
    {
      auto bounds = KeyValueDB::IteratorBounds();
      std::string lower_bound, upper_bound;
      // 从空用户键而非头键开始，排除映射表头部。
      o->get_omap_key(string(), &lower_bound);
      o->get_omap_tail(&upper_bound);
      bounds.lower_bound = std::move(lower_bound);
      bounds.upper_bound = std::move(upper_bound);
      it = db->get_iterator(o->get_omap_prefix(), 0, std::move(bounds));
    }
  }

  // seek the iterator
  {
    auto start = ceph::mono_clock::now();
    // 下界定位包含相等项，上界定位从严格较大的键继续。
    if (start_from.seek_type == omap_iter_seek_t::LOWER_BOUND) {
      it->lower_bound(seek_key);
      c->store->log_latency(
        __func__,
        l_bluestore_omap_lower_bound_lat,
        ceph::mono_clock::now() - start,
        c->store->cct->_conf->bluestore_log_omap_iterator_age);
    } else {
      it->upper_bound(seek_key);
      c->store->log_latency(
        __func__,
        l_bluestore_omap_upper_bound_lat,
        ceph::mono_clock::now() - start,
        c->store->cct->_conf->bluestore_log_omap_iterator_age);
    }
  }

  // iterate!
  bool more = false;
  ceph::timespan next_lat_acc{0};
  while (it->valid()) {
    const auto& db_key = it->raw_key_as_sv().second;
    // 到达尾键时结束，禁止把相邻对象的键交给回调。
    if (db_key >= tail) {
      break;
    }
    std::string_view user_key = db_key.substr(userkey_offset_in_dbkey);
    // 回调使用当前游标的键值视图，决定是否推进游标。
    omap_iter_ret_t ret = f(user_key, it->value_as_sv());
    if (ret == omap_iter_ret_t::STOP) {
      // 返回标记表示回调主动停止，此处没有预读下一条来确认是否还有键。
      more = true;
      break;
    } else if (ret == omap_iter_ret_t::NEXT) {
      ceph::time_guard<ceph::mono_clock> measure_next{next_lat_acc};
      it->next();
    } else {
      ceph_abort();
    }
  }
  c->store->log_latency(
    __func__,
    l_bluestore_omap_next_lat,
    next_lat_acc,
    c->store->cct->_conf->bluestore_log_omap_iterator_age);
  return more;
}

// -----------------
// write helpers

uint64_t BlueStore::_get_ondisk_reserved() const {
  static_assert(BDEV_FIRST_LABEL_POSITION == 0);
  ceph_assert(min_alloc_size);
  uint64_t size = p2roundup(SUPER_RESERVED, min_alloc_size);
  return size;
}

void BlueStore::_prepare_ondisk_format_super(KeyValueDB::Transaction& t)
{
  dout(10) << __func__ << " ondisk_format " << ondisk_format
	   << " min_compat_ondisk_format " << min_compat_ondisk_format
	   << dendl;
  ceph_assert(ondisk_format == latest_ondisk_format);
  {
    bufferlist bl;
    encode(ondisk_format, bl);
    t->set(PREFIX_SUPER, "ondisk_format", bl);
  }
  {
    bufferlist bl;
    encode(min_compat_ondisk_format, bl);
    t->set(PREFIX_SUPER, "min_compat_ondisk_format", bl);
  }
}

// 恢复编号预留上界、磁盘格式和分配粒度，随后初始化写入策略。
int BlueStore::_open_super_meta()
{
  // nid
  {
    nid_max = 0;
    bufferlist bl;
    // 从超级块读取对象编号上界，解码失败时不能安全分配新编号。
    db->get(PREFIX_SUPER, "nid_max", &bl);
    auto p = bl.cbegin();
    try {
      uint64_t v;
      decode(v, p);
      nid_max = v;
    } catch (ceph::buffer::error& e) {
      derr << __func__ << " unable to read nid_max" << dendl;
      return -EIO;
    }
    dout(1) << __func__ << " old nid_max " << nid_max << dendl;
    // 重启后从已持久化的上界继续递增，跳过上次未用完的预留编号。
    nid_last = nid_max.load();
  }

  // blobid
  {
    blobid_max = 0;
    bufferlist bl;
    // 共享块使用独立的持久编号空间，恢复时也需读取它的预留上界。
    db->get(PREFIX_SUPER, "blobid_max", &bl);
    auto p = bl.cbegin();
    try {
      uint64_t v;
      decode(v, p);
      blobid_max = v;
    } catch (ceph::buffer::error& e) {
      derr << __func__ << " unable to read blobid_max" << dendl;
      return -EIO;
    }
    dout(1) << __func__ << " old blobid_max " << blobid_max << dendl;
    // 让下一次共享块分配越过旧的预留范围。
    blobid_last = blobid_max.load();
  }

  // freelist
  {
    bufferlist bl;
    db->get(PREFIX_SUPER, "freelist_type", &bl);
    // 必须有可识别的空闲表类型，缺失时不再支持旧的区间管理方式。
    if (bl.length()) {
      freelist_type = std::string(bl.c_str(), bl.length());
    } else {
      ceph_abort_msg("Not Support extent freelist manager");
    }
    dout(5) << __func__ << "::NCB::freelist_type=" << freelist_type << dendl;
  }
  // ondisk format
  int32_t compat_ondisk_format = 0;
  {
    bufferlist bl;
    int r = db->get(PREFIX_SUPER, "ondisk_format", &bl);
    // 读不到格式键时按第一版布局处理，已有键解码失败则返回错误。
    if (r < 0) {
      // base case: kraken bluestore is v1 and readable by v1
      dout(20) << __func__ << " missing ondisk_format; assuming kraken"
	       << dendl;
      ondisk_format = 1;
      compat_ondisk_format = 1;
    } else {
      auto p = bl.cbegin();
      try {
	decode(ondisk_format, p);
      } catch (ceph::buffer::error& e) {
	derr << __func__ << " unable to read ondisk_format" << dendl;
	return -EIO;
      }
      bl.clear();
      {
	// 当前格式与最低兼容格式分别记录，后者决定本实现能否打开。
	r = db->get(PREFIX_SUPER, "min_compat_ondisk_format", &bl);
	ceph_assert(!r);
	auto p = bl.cbegin();
	try {
	  decode(compat_ondisk_format, p);
	} catch (ceph::buffer::error& e) {
	  derr << __func__ << " unable to read compat_ondisk_format" << dendl;
	  return -EIO;
	}
      }
    }
    dout(1) << __func__ << " ondisk_format " << ondisk_format
	     << " compat_ondisk_format " << compat_ondisk_format
	     << dendl;
  }

  // 最低兼容版本高于本实现支持的最新版本时拒绝挂载。
  if (latest_ondisk_format < compat_ondisk_format) {
    derr << __func__ << " compat_ondisk_format is "
	 << compat_ondisk_format << " but we only understand version "
	 << latest_ondisk_format << dendl;
    return -EPERM;
  }

  {
    if(cct->_conf->bluestore_debug_enforce_min_alloc_size == 0) {
      bufferlist bl;
      // 正常挂载从盘上读取最小分配字节数，已有映射依赖这个粒度。
      db->get(PREFIX_SUPER, "min_alloc_size", &bl);
      auto p = bl.cbegin();
      try {
        uint64_t val;
        decode(val, p);
        min_alloc_size = val;
        // 计算对齐阶数与低位掩码，并验证分配粒度是二的幂。
        min_alloc_size_order = std::countr_zero(val);
        min_alloc_size_mask  = min_alloc_size - 1;

        ceph_assert(min_alloc_size == 1u << min_alloc_size_order);
      } catch (ceph::buffer::error& e) {
        derr << __func__ << " unable to read min_alloc_size" << dendl;
        return -EIO;
      }
    } else {
      min_alloc_size = cct->_conf->bluestore_debug_enforce_min_alloc_size;
      min_alloc_size_order = std::countr_zero(min_alloc_size);
      min_alloc_size_mask  = min_alloc_size - 1;
    }
    dout(1) << __func__ << " min_alloc_size 0x" << std::hex << min_alloc_size
	     << std::dec << dendl;
    logger->set(l_bluestore_alloc_unit, min_alloc_size);
  }

  _check_no_db_sharding_alert();
  _check_legacy_min_alloc_size_alert();

  // 先恢复映射表和统计布局，再选择设备相关的写入参数。
  _set_per_pool_omap();

  _open_statfs();
  _set_alloc_sizes();
  _set_throttle_params();

  // 初始化校验、压缩、块长和分配搜索策略，供事务准备阶段使用。
  _set_csum();
  _set_compression();
  _set_blob_size();
  _update_allocator_lookup_policy();

  _validate_bdev();
  return 0;
}

int BlueStore::_upgrade_super()
{
  dout(1) << __func__ << " from " << ondisk_format << ", latest "
	  << latest_ondisk_format << dendl;
  if (ondisk_format < latest_ondisk_format) {
    ceph_assert(ondisk_format > 0);
    ceph_assert(ondisk_format < latest_ondisk_format);

    KeyValueDB::Transaction t = db->get_transaction();
    if (ondisk_format == 1) {
      // changes:
      // - super: added ondisk_format
      // - super: added min_readable_ondisk_format
      // - super: added min_compat_ondisk_format
      // - super: added min_alloc_size
      // - super: removed min_min_alloc_size
      {
	bufferlist bl;
	db->get(PREFIX_SUPER, "min_min_alloc_size", &bl);
	auto p = bl.cbegin();
	try {
	  uint64_t val;
	  decode(val, p);
	  min_alloc_size = val;
	} catch (ceph::buffer::error& e) {
	  derr << __func__ << " failed to read min_min_alloc_size" << dendl;
	  return -EIO;
	}
	t->set(PREFIX_SUPER, "min_alloc_size", bl);
	t->rmkey(PREFIX_SUPER, "min_min_alloc_size");
      }
      ondisk_format = 2;
    }
    if (ondisk_format == 2) {
      // changes:
      // - onode has FLAG_PERPOOL_OMAP.  Note that we do not know that *all*
      //   oondes are using the per-pool prefix until a repair is run; at that
      //   point the per_pool_omap=1 key will be set.
      // - super: added per_pool_omap key, which indicates that *all* objects
      //   are using the new prefix and key format
      ondisk_format = 3;
    }
    if (ondisk_format == 3) {
      // changes:
      // - FreelistManager keeps meta within bdev label
      int r = _write_out_fm_meta(0);
      ceph_assert(r == 0);
      ondisk_format = 4;
    }
    // This to be the last operation
    _prepare_ondisk_format_super(t);
    int r = db->submit_transaction_sync(t);
    ceph_assert(r == 0);
  }
  // done
  dout(1) << __func__ << " done" << dendl;
  return 0;
}

// 首次创建对象时分配内部编号，后续修改沿用原编号。
void BlueStore::_assign_nid(TransContext *txc, OnodeRef& o)
{
  if (o->onode.nid) {
    ceph_assert(o->exists);
    return;
  }
  // 递增的是实例内的编号计数器，持久预留范围由同步线程另行维护。
  uint64_t nid = ++nid_last;
  dout(20) << __func__ << " " << nid << dendl;
  o->onode.nid = nid;
  // 记录本事务用到的新编号，提交前要检查持久化的预留上界。
  txc->last_nid = nid;
  o->exists = true;
}

// 为共享数据块分配编号，并让提交线程能判断是否需要扩展预留范围。
uint64_t BlueStore::_assign_blobid(TransContext *txc)
{
  uint64_t bid = ++blobid_last;
  dout(20) << __func__ << " " << bid << dendl;
  txc->last_blobid = bid;
  return bid;
}

void BlueStore::get_db_statistics(Formatter *f)
{
  if (db == nullptr) {
    return;
  }
  db->get_statistics(f);
}

// 为整批操作创建一个上下文，持有提交回调和共同的数据库事务。
BlueStore::TransContext *BlueStore::_txc_create(
  Collection *c, OpSequencer *osr, //FIXME: osr is redundant, could be taken from c
  list<Context*> *on_commits,
  TrackedOpRef osd_op)
{
  // 构造时交换提交回调列表，入口的局部列表销毁后回调仍由事务持有。
  TransContext *txc = new TransContext(cct, c, osr, on_commits);
  // 整批对象操作共用此数据库事务，后续还会追加空间变化和延迟日志。
  txc->t = db->get_transaction();

#ifdef WITH_BLKIN
  if (osd_op && osd_op->pg_trace) {
    txc->trace.init("TransContext", &trace_endpoint,
                    &osd_op->pg_trace);
    txc->trace.event("txc create");
    //txc->trace.keyval("txc seq", txc->seq);
    txc->trace.keyval("txc", txc);
  }
#endif

  // 先排定同一集合的 KV 提交顺序，设备请求可以乱序完成。
  osr->queue_new(txc);
  dout(20) << __func__ << " osr " << osr << " = " << txc
           << dendl;
  return txc;
}

// 按输入事务的编码字节数和预计操作次数折算限流开销。
void BlueStore::_txc_calc_cost(TransContext *txc)
{
  // one "io" for the kv commit
  // 除数据请求外再计一次数据库操作，无直接写入时仍有成本。
  auto ios = 1 + txc->ioc.get_num_ios();
  auto cost = throttle_cost_per_io.load();
  // 固定成本以字节计，延迟批次稍后才组装，当前设备上下文不含其请求。
  txc->cost = ios * cost + txc->bytes;
  txc->ios = ios;
  dout(10) << __func__ << " " << txc << " cost " << txc->cost << " ("
	   << ios << " ios * " << cost << " + " << txc->bytes
	   << " bytes)" << dendl;
}

// 将本事务空间增量并入内存统计，按存储模式决定是否同时写入数据库。
void BlueStore::_txc_update_store_statfs(TransContext *txc)
{
  // 没有变化就跳过合并和统计锁。
  if (txc->statfs_delta.is_empty())
    return;

  logger->inc(l_bluestore_allocated, txc->statfs_delta.allocated());
  logger->inc(l_bluestore_stored, txc->statfs_delta.stored());
  logger->inc(l_bluestore_compressed, txc->statfs_delta.compressed());
  logger->inc(l_bluestore_compressed_allocated, txc->statfs_delta.compressed_allocated());
  logger->inc(l_bluestore_compressed_original, txc->statfs_delta.compressed_original());

  if (per_pool_stat_collection) {
    // 无法从其他信息恢复统计时才把池增量随对象一起持久化。
    if (!is_statfs_recoverable()) {
      bufferlist bl;
      txc->statfs_delta.encode(bl);
      string key;
      get_pool_stat_key(txc->osd_pool_id, &key);
      txc->t->merge(PREFIX_STAT, key, bl);
    }

    // 在同一临界区更新池和全局视图，避免并发查询读到半次更新。
    std::lock_guard l(vstatfs_lock);
    auto& stats = osd_pools[txc->osd_pool_id];
    stats += txc->statfs_delta;
    
    vstatfs += txc->statfs_delta; //non-persistent in this mode

  } else {
    // 未启用分池统计时只需合并到全局键。
    if (!is_statfs_recoverable()) {
      bufferlist bl;
      txc->statfs_delta.encode(bl);
      txc->t->merge(PREFIX_STAT, BLUESTORE_GLOBAL_STATFS_KEY, bl);
    }

    std::lock_guard l(vstatfs_lock);
    vstatfs += txc->statfs_delta;
  } 
  // 清空已计入的增量，防止后续重复累加。
  txc->statfs_delta.reset();
}

// 由排队线程、设备回调和提交收尾线程在各自的交接点推进同一事务。
void BlueStore::_txc_state_proc(TransContext *txc)
{
  BLUE_SCOPE(txc_state_proc);
  while (true) {
    dout(10) << __func__ << " txc " << txc
	     << " " << txc->get_state_name() << dendl;
    switch (txc->get_state()) {
    case TransContext::STATE_PREPARE:
      throttle.log_state_latency(*txc, logger, l_bluestore_state_prepare_lat);
      // 有待发的直接写时先发布等待状态，设备回调才能从正确位置继续。
      if (txc->ioc.has_pending_aios()) {
	txc->set_state(TransContext::STATE_AIO_WAIT);
#ifdef WITH_BLKIN
        if (txc->trace) {
          txc->trace.keyval("pending aios", txc->ioc.num_pending.load());
        }
#endif
	// 记住本事务需要设备刷盘，即使稍后释放了请求描述符也能判断。
	txc->had_ios = true;
	// 设备完成回调会重新进入状态机，提交线程在此交出推进权。
	_txc_aio_submit(txc);
	return;
      }
      // ** fall-thru **

    // 纯延迟写或后端已同步写完时也没有待发请求，仍须检查队列前驱。
    case TransContext::STATE_AIO_WAIT:
      {
	mono_clock::duration lat = throttle.log_state_latency(
	  *txc, logger, l_bluestore_state_aio_wait_lat);
	if (ceph::to_seconds<double>(lat) >= cct->_conf->bluestore_log_op_age) {
	  logger->inc(l_bluestore_slow_aio_wait_count);
	  dout(0) << __func__ << " slow aio_wait, txc = " << txc
		  << ", latency = " << lat
		  << dendl;
	}
      }

      // 进入有序提交检查后由该路径负责继续推进，当前调用到此返回。
      _txc_finish_io(txc);  // may trigger blocked txc's too
      return;

    case TransContext::STATE_IO_DONE:
      // 只有持有集合队列锁的完成路径才能按入队次序进入这一阶段。
      ceph_assert(ceph_mutex_is_locked(txc->osr->qlock));  // see _txc_finish_io
      if (txc->had_ios) {
	// 把尚未刷稳的事务计入本队列，阻止后继抢先提交元数据。
	++txc->osr->txc_with_unstable_io;
      }
      throttle.log_state_latency(*txc, logger, l_bluestore_state_io_done_lat);
      txc->set_state(TransContext::STATE_KV_QUEUED);
      // 允许当前线程提交时仍须逐项排除依赖同步线程的情况。
      if (cct->_conf->bluestore_sync_submit_transaction) {
	// 新编号触及预留上界时必须让同步线程先安排上界更新。
	if (txc->last_nid >= nid_max ||
	    txc->last_blobid >= blobid_max) {
	  dout(20) << __func__
		   << " last_{nid,blobid} exceeds max, submit via kv thread"
		   << dendl;
	// 同一队列已有待串行提交的前驱，后继不能绕过它。
	} else if (txc->osr->kv_committing_serially) {
	  dout(20) << __func__ << " prior txc submitted via kv thread, us too"
		   << dendl;
	  // note: this is starvation-prone.  once we have a txc in a busy
	  // sequencer that is committing serially it is possible to keep
	  // submitting new transactions fast enough that we get stuck doing
	  // so.  the alternative is to block here... fixme?
	// 计数包含本事务，哪怕它是队首，带异步直接写也要等同步线程刷盘。
	} else if (txc->osr->txc_with_unstable_io) {
	  dout(20) << __func__ << " prior txc(s) with unstable ios "
		   << txc->osr->txc_with_unstable_io.load() << dendl;
	} else if (cct->_conf->bluestore_debug_randomize_serial_transaction &&
		   rand() % cct->_conf->bluestore_debug_randomize_serial_transaction
		   == 0) {
	  dout(20) << __func__ << " DEBUG randomly forcing submit via kv thread"
		   << dendl;
	} else {
	  // 通过检查后可在持锁状态下提交数据库事务，仍需加入同步批次。
	  _txc_apply_kv(txc, true);
	}
      }
      {
	// 在同步线程取走队列前一起登记事务、待提交子集和限流成本。
	std::lock_guard l(kv_lock);
	// 即使当前线程已提交数据库变更，也要排入本轮同步和回调队列。
	kv_queue.push_back(txc);
	// 空闲线程只需唤醒一次，忙碌时会在下一轮重新检查队列。
	if (!kv_sync_in_progress) {
	  kv_sync_in_progress = true;
	  kv_cond.notify_one();
	}
	// 已提交的事务只等同步，其余事务还要阻止同队列后继提前提交。
	if (txc->get_state() != TransContext::STATE_KV_SUBMITTED) {
	  // 只有尚未提交的子集能承载同步线程补写的编号上界。
	  kv_queue_unsubmitted.push_back(txc);
	  ++txc->osr->kv_committing_serially;
	}
	// 按带直接写的事务计数，供同步线程判断是否需要刷设备。
	if (txc->had_ios)
	  kv_ios++;
	kv_throttle_costs += txc->cost;
	++kv_throttle_txcs;
      }
      return;
    // 收尾线程在批量同步返回后重新进入此分支，才可分发提交通知。
    case TransContext::STATE_KV_SUBMITTED:
      _txc_committed_kv(txc);
      // ** fall-thru **

    case TransContext::STATE_KV_DONE:
      throttle.log_state_latency(*txc, logger, l_bluestore_state_kv_done_lat);
      // 提交时持久化的日志允许数据稍后写回，此时仍须保留事务和缓存。
      if (txc->deferred_txn) {
	txc->set_state(TransContext::STATE_DEFERRED_QUEUED);
	// 此处才把已记录的延迟数据交给批次，提交回调此前已入队。
	_deferred_queue(txc);
	return;
      }
      // 没有延迟数据时直接转入资源收尾。
      txc->set_state(TransContext::STATE_FINISHING);
      break;

    // 延迟写稳定且日志删除已同步后才从此处继续。
    case TransContext::STATE_DEFERRED_CLEANUP:
      throttle.log_state_latency(*txc, logger, l_bluestore_state_deferred_cleanup_lat);
      txc->set_state(TransContext::STATE_FINISHING);
      // ** fall-thru **

    case TransContext::STATE_FINISHING:
      throttle.log_state_latency(*txc, logger, l_bluestore_state_finishing_lat);
      // 收尾可能销毁当前上下文，返回后不能再沿状态机访问它。
      _txc_finish(txc);
      return;

    default:
      derr << __func__ << " unexpected txc " << txc
	   << " state " << txc->get_state_name() << dendl;
      // 其他等待状态需要各自的完成事件，意外重入视为内部错误。
      ceph_abort_msg("unexpected txc state");
      return;
    }
  }
}

// 把乱序完成的设备请求转换为同一集合内连续有序的数据库提交。
void BlueStore::_txc_finish_io(TransContext *txc)
{
  dout(20) << __func__ << " " << txc << dendl;

  /*
   * we need to preserve the order of kv transactions,
   * even though aio will complete in any order.
   */

  OpSequencer *osr = txc->osr.get();
  // 持锁标记完成并检查前驱，避免两个回调同时推进同一段队列。
  std::lock_guard l(osr->qlock);
  // 先标记本项完成，前驱稍后返回时才能识别可一起推进的后继。
  txc->set_state(TransContext::STATE_IO_DONE);
  // 释放已完成的请求描述符，事务本身仍留在排序队列中。
  txc->ioc.release_running_aios();
  OpSequencer::q_list_t::iterator p = osr->q.iterator_to(*txc);
  // 从本项向前寻找连续完成段的起点。
  while (p != osr->q.begin()) {
    --p;
    // 前驱仍在准备或等待设备时停下，等它完成后带动本项。
    if (p->get_state() < TransContext::STATE_IO_DONE) {
      dout(20) << __func__ << " " << txc << " blocked by " << &*p << " "
	       << p->get_state_name() << dendl;
      return;
    }
    // 已经进入数据库阶段的前驱无需重复推进，从它的下一项开始。
    if (p->get_state() > TransContext::STATE_IO_DONE) {
      ++p;
      break;
    }
  }
  // 一直处理到队尾或第一个尚未完成的缺口，包括先返回的后继。
  do {
    // 例如第二笔先完成时会停在缺口，第一笔返回后才能依次推进两笔。
    _txc_state_proc(&*p++);
  } while (p != osr->q.end() &&
	   p->get_state() == TransContext::STATE_IO_DONE);

  // 唤醒等待提交的线程，由等待方重新检查目标状态。
  if (osr->kv_submitted_waiters) {
    osr->qcond.notify_all();
  }
}

// 把最终对象映射和共享引用写入同一批次，并登记对象级提交等待。
void BlueStore::_txc_write_nodes(TransContext *txc, KeyValueDB::Transaction t)
{
  BLUE_SCOPE(txc_write_nodes);
  dout(20) << __func__ << " txc " << txc
	   << " onodes " << txc->onodes
	   << " shared_blobs " << txc->shared_blobs
	   << dendl;

  // finalize onodes
  for (auto o : txc->onodes) {
    // 各操作已修改内存映射，此时按对象汇总编码最终版本。
    _record_onode(o, t);
    int16_t spanning_change =
      o->extent_map.spanning_blob_map.size() - o->prev_spanning_cnt;
    if (spanning_change != 0) {
      o->prev_spanning_cnt = o->extent_map.spanning_blob_map.size();
      logger->inc(l_bluestore_spanning_blobs, spanning_change);
    }
    // 每个待写对象增加一次计数，在数据库接收事务后配对递减。
    o->flushing_count++;
  }

  // objects we modified but didn't affect the onode
  auto p = txc->modified_objects.begin();
  while (p != txc->modified_objects.end()) {
    // 仅改了附属键的对象也需要等待提交，即使主记录无需重写。
    if (txc->onodes.count(*p) == 0) {
      (*p)->flushing_count++;
      ++p;
    } else {
      // remove dups with onodes list to avoid problems in _txc_finish
      // 已登记主记录的对象从附属变更列表移除，避免提交时重复扣减。
      p = txc->modified_objects.erase(p);
    }
  }

  // finalize shared_blobs
  for (auto sb : txc->shared_blobs) {
    string key;
    auto sbid = sb->get_sbid();
    get_shared_blob_key(sbid, &key);
    // 共享引用耗尽就移除记录，否则写回更新后的引用分布。
    if (sb->persistent->empty()) {
      dout(20) << __func__ << " shared_blob 0x"
               << std::hex << sbid << std::dec
	       << " is empty" << dendl;
      t->rmkey(PREFIX_SHARED_BLOB, key);
    } else {
      bufferlist bl;
      encode(*(sb->persistent), bl);
      dout(20) << __func__ << " shared_blob 0x"
               << std::hex << sbid << std::dec
	       << " is " << bl.length() << " " << *sb << dendl;
      t->set(PREFIX_SHARED_BLOB, key, bl);
    }
  }
}

void BlueStore::BSPerfTracker::update_from_perfcounters(
  PerfCounters &logger)
{
  os_commit_latency_ns.consume_next(
    logger.get_tavg_ns(
      l_bluestore_commit_lat));
  os_apply_latency_ns.consume_next(
    logger.get_tavg_ns(
      l_bluestore_commit_lat));
}

// 将物理空间净变化和统计增量纳入对象所在的数据库事务。
void BlueStore::_txc_finalize_kv(TransContext *txc, KeyValueDB::Transaction t)
{
  BLUE_SCOPE(txc_finalize_kv);
  dout(20) << __func__ << " txc " << txc << std::hex
	   << " allocated 0x" << txc->allocated
	   << " released 0x" << txc->released
	   << std::dec << dendl;

  // 不维护持久空闲表时跳过位图更新，仍需更新空间统计。
  if (!fm->is_null_manager())
  {
    // We have to handle the case where we allocate *and* deallocate the
    // same region in this transaction.  The freelist doesn't like that.
    // (Actually, the only thing that cares is the BitmapFreelistManager
    // debug check. But that's important.)
    interval_set<uint64_t> tmp_allocated, tmp_released;
    interval_set<uint64_t> *pallocated = &txc->allocated;
    interval_set<uint64_t> *preleased = &txc->released;
    if (!txc->allocated.empty() && !txc->released.empty()) {
      interval_set<uint64_t> overlap;
      // 同一事务既分配又释放的区间对持久空闲表没有净影响。
      overlap.intersection_of(txc->allocated, txc->released);
      if (!overlap.empty()) {
	// 只在副本上抵消交集，原释放集合还要在事务按序出队时归还分配器。
	tmp_allocated = txc->allocated;
	tmp_allocated.subtract(overlap);
	tmp_released = txc->released;
	tmp_released.subtract(overlap);
	dout(20) << __func__ << "  overlap 0x" << std::hex << overlap
		 << ", new allocated 0x" << tmp_allocated
		 << " released 0x" << tmp_released << std::dec
		 << dendl;
	pallocated = &tmp_allocated;
	preleased = &tmp_released;
      }
    }

    // update freelist with non-overlap sets
    for (interval_set<uint64_t>::iterator p = pallocated->begin();
	 p != pallocated->end();
	 ++p) {
      // 按物理起点和字节长度记录占用，与新映射共同提交。
      fm->allocate(p.get_start(), p.get_len(), t);
    }
    for (interval_set<uint64_t>::iterator p = preleased->begin();
	 p != preleased->end();
	 ++p) {
      dout(20) << __func__ << " release 0x" << std::hex << p.get_start()
	       << "~" << p.get_len() << std::dec << dendl;
      // 写入空闲表变化，此时尚不能让其他事务复用这些块。
      fm->release(p.get_start(), p.get_len(), t);
    }
  }

  _txc_update_store_statfs(txc);
}

// 将排队中的变更交给数据库，解除依赖已提交视图的等待。
void BlueStore::_txc_apply_kv(TransContext *txc, bool osr_lock_held)
{
  ceph_assert(txc->get_state() == TransContext::STATE_KV_QUEUED);
  {
#if defined(WITH_LTTNG)
    auto start = mono_clock::now();
#endif

#ifdef WITH_BLKIN
    if (txc->trace) {
      txc->trace.event("db async submit");
    }
#endif

    // 常规路径要求异步提交成功，失败会触发断言，没有本地重试。
    int r = cct->_conf->bluestore_debug_omit_kv_commit ? 0 : db->submit_transaction(txc->t);
    ceph_assert(r == 0);
    // 排序器等待者可据此判断数据库已接收变更，持久化通知还要等同步。
    txc->set_state(TransContext::STATE_KV_SUBMITTED);
    // 这里唤醒的是等待 KV_SUBMITTED 的线程，flush_commit 另看队尾是否达到 KV_DONE。
    if (txc->osr->kv_submitted_waiters) {
      // 直接提交路径已持有队列锁，不能再次获取同一把锁。
      if (osr_lock_held) {
        // We already have the lock
        txc->osr->qcond.notify_all();
      } else {
        // We need to take a lock.
        // 同步线程从队列外提交，补取锁与等待者检查条件的过程配对。
        std::lock_guard l(txc->osr->qlock);
        txc->osr->qcond.notify_all();
      }
    }

#if defined(WITH_LTTNG)
    if (txc->tracing) {
      tracepoint(
	bluestore,
	transaction_kv_submit_latency,
	txc->osr->get_sequencer_id(),
	(uint64_t)txc,
	osr_lock_held,
	ceph::to_seconds<double>(mono_clock::now() - start));
    }
#endif
  }

  // 遍历去重后的两组对象，配平写节点时登记的在途计数。
  for (auto ls : { &txc->onodes, &txc->modified_objects }) {
    for (auto& o : *ls) {
      dout(20) << __func__ << " onode " << o << " had " << o->flushing_count
	       << dendl;
      // 计数归零即可让对象等待者读取数据库中的新键值，无需等本批同步。
      if (--o->flushing_count == 0 && o->waiting_count.load()) {
        // 等待方在同一把锁内循环复查计数，防止在检查和休眠之间漏掉通知。
        std::lock_guard l(o->flush_lock);
	o->flush_cond.notify_all();
      }
    }
  }
}

// 数据库同步完成后发布提交状态，把回调移交给异步执行队列。
void BlueStore::_txc_committed_kv(TransContext *txc)
{
  dout(20) << __func__ << " txc " << txc << dendl;
  throttle.complete_kv(*txc);
  {
    // 与追加提交等待者共用队列锁，避免状态已变而回调遗漏。
    std::lock_guard l(txc->osr->qlock);
    // flush_commit 检查队尾，若已有后继，仅本事务达到 KV_DONE 还不够。
    txc->set_state(TransContext::STATE_KV_DONE);
    // 优先使用集合指定的回调队列，未配置时由存储实例的完成线程接管。
    if (txc->ch->commit_queue) {
      // 这里只交出回调列表，实际执行时间由接收队列决定。
      txc->ch->commit_queue->queue(txc->oncommits);
    } else {
      finisher.queue(txc->oncommits);
    }
  }
  throttle.log_state_latency(*txc, logger, l_bluestore_state_kv_committing_lat);
  log_latency_fn(
    __func__,
    l_bluestore_commit_lat,
    mono_clock::now() - txc->start,
    cct->_conf->bluestore_log_op_age,
    [&](auto lat) {
      bool v = cct->_conf->bluestore_log_op_verbose_kv_txc;
      return ", txc = " + stringify(txc) +
             ", txc bytes = " + stringify(txc->bytes) +
             ", txc ios = " + stringify(txc->ios) +
             ", txc cost = " + stringify(txc->cost) +
             ", txc onodes = " + stringify(txc->onodes.size()) +
             ", DB ops = '" + stringify(txc->t->get_summary_string(v)) + "'"
             ", DB updates = " + stringify(txc->t->get_count()) +
             ", DB bytes = " + stringify(txc->t->get_size_bytes()) +
             ", cost max = " + stringify(throttle.bytes_observed_max) +
               " on " + stringify(throttle.bytes_max_ts) +
             ", txc max = " + stringify(throttle.transactions_observed_max) +
               " on " + stringify(throttle.transactions_max_ts)
             ;
    },
    l_bluestore_slow_committed_kv_count
  );
}

// 收束缓存写入并按集合队列顺序回收事务持有的资源。
void BlueStore::_txc_finish(TransContext *txc)
{
  dout(20) << __func__ << " " << txc << " onodes " << txc->onodes << dendl;
  ceph_assert(txc->get_state() == TransContext::STATE_FINISHING);

  // 普通写在提交后、延迟写在日志清理后，才结束相应缓存区间的写入状态。
  txc->finish_writing();

  // 将已删除集合交给后续回收检查，避免在此处强行释放在途引用。
  while (!txc->removed_collections.empty()) {
    _queue_reap_collection(txc->removed_collections.front());
    txc->removed_collections.pop_front();
  }

  // 保留排序器引用，最后一个事务销毁后还要检查僵尸队列。
  OpSequencerRef osr = txc->osr;
  bool empty = false;
  bool submit_deferred = false;
  OpSequencer::q_list_t releasing_txc;
  {
    // 与乱序完成回调互斥，只摘下队首连续完成的事务。
    std::lock_guard l(osr->qlock);
    txc->set_state(TransContext::STATE_DONE);
    bool notify = false;
    while (!osr->q.empty()) {
      TransContext *txc = &osr->q.front();
      dout(20) << __func__ << "  txc " << txc << " " << txc->get_state_name()
	       << dendl;
      // 碰到未完成前驱就停止，后面的空闲块仍不能提前重用。
      if (txc->get_state() != TransContext::STATE_DONE) {
	// 排空前驱时当前事务可能仍在准备，成为队首即可唤醒等待者。
	if (txc->get_state() == TransContext::STATE_PREPARE &&
	  deferred_aggressive) {
	  // for _osr_drain_preceding()
          notify = true;
	}
	// 延迟写堵住过长队列时记下提交需求，离开队列锁再执行。
	if (txc->get_state() == TransContext::STATE_DEFERRED_QUEUED &&
	    osr->q.size() > g_conf()->bluestore_max_deferred_txc) {
	  submit_deferred = true;
	}
        break;
      }

      // 摘下连续完成的队首项，保留临时链表供解锁后销毁。
      osr->q.pop_front();
      releasing_txc.push_back(*txc);
    }

    if (osr->q.empty()) {
      dout(20) << __func__ << " osr " << osr << " q now empty" << dendl;
      empty = true;
    }

    // only drain()/drain_preceding() need wakeup,
    // other cases use kv_submitted_waiters
    // 队列已空或前驱已排尽时唤醒相应等待者。
    if (notify || empty) {
      osr->qcond.notify_all();
    }
  }

  // 在队列锁外归还空间并销毁上下文，事务占用的限流额度此前已归还。
  while (!releasing_txc.empty()) {
    // release to allocator only after all preceding txc's have also
    // finished any deferred writes that potentially land in these
    // blocks
    auto txc = &releasing_txc.front();
    // 按出队次序处理空间归还，避免后续事务释放的块被更早的延迟写覆盖。
    _txc_release_alloc(txc);
    releasing_txc.pop_front();
    throttle.log_state_latency(*txc, logger, l_bluestore_state_done_lat);
    throttle.complete(*txc);
    // 上下文至此失效，后面只能使用先前保留的排序器引用。
    delete txc;
  }

  // 尝试提交积压的延迟批次，让被挡住的后继有机会释放资源。
  if (submit_deferred) {
    // we're pinning memory; flush!  we could be more fine-grained here but
    // i'm not sure it's worth the bother.
    deferred_try_submit();
  }

  // 空队列若仍属已删除集合，在僵尸表锁下撤销登记。
  if (empty && osr->zombie) {
    std::lock_guard l(zombie_osr_lock);
    if (zombie_osr_set.erase(osr->cid)) {
      dout(10) << __func__ << " reaping empty zombie osr " << osr << dendl;
    } else {
      dout(10) << __func__ << " empty zombie osr " << osr << " already reaped"
	       << dendl;
    }
  }
}

// 根据设备是否接管丢弃请求决定由谁归还物理空间。
void BlueStore::_txc_release_alloc(TransContext *txc)
{
  bool discard_queued = false;
  // it's expected we're called with lazy_release_lock already taken!
  // 禁止复用、无释放区间或分配器不存在时只清理事务记账。
  if (unlikely(cct->_conf->bluestore_debug_no_reuse_blocks ||
               txc->released.size() == 0 ||
               !alloc)) {
      goto out;
  }
  // 丢弃成功排队时由设备回调归还，提前复用可能丢掉新数据。
  discard_queued = bdev->try_discard(txc->released);
  // if async discard succeeded, will do alloc->release when discard callback
  // else we should release here
  // 设备没有接管时由当前线程直接归还。
  if (!discard_queued) {
      dout(10) << __func__ << "(sync) " << txc << " " << std::hex
               << txc->released << std::dec << dendl;
      alloc->release(txc->released);
  }

out:
  // 无论释放任务由谁接管，本事务都不再保留分配和释放区间。
  txc->allocated.clear();
  txc->released.clear();
}

// 为集合接续同名集合尚未完成的事务顺序。
void BlueStore::_osr_attach(Collection *c)
{
  // note: caller has coll_lock
  auto q = coll_map.find(c->cid);
  // 活跃集合已有排序器时直接共享其队列。
  if (q != coll_map.end()) {
    c->osr = q->second->osr;
    ldout(cct, 10) << __func__ << " " << c->cid
		   << " reusing osr " << c->osr << " from existing coll "
		   << q->second << dendl;
  } else {
    // 与删除和最终回收互斥，避免同一集合同时拥有两条独立队列。
    std::lock_guard l(zombie_osr_lock);
    auto p = zombie_osr_set.find(c->cid);
    // 没有遗留事务才分配新的排序器编号。
    if (p == zombie_osr_set.end()) {
      c->osr = ceph::make_ref<OpSequencer>(this, next_sequencer_id++, c->cid);
      ldout(cct, 10) << __func__ << " " << c->cid
		     << " fresh osr " << c->osr << dendl;
    } else {
      // 接回旧队列并撤销僵尸标志，使新写排在旧写之后。
      c->osr = p->second;
      zombie_osr_set.erase(p);
      ldout(cct, 10) << __func__ << " " << c->cid
		     << " resurrecting zombie osr " << c->osr << dendl;
      c->osr->zombie = false;
    }
  }
}

// 集合摘除后按集合标识暂存排序器，供排空或同名重建查找。
void BlueStore::_osr_register_zombie(OpSequencer *osr)
{
  std::lock_guard l(zombie_osr_lock);
  dout(10) << __func__ << " " << osr << " " << osr->cid << dendl;
  osr->zombie = true;
  auto i = zombie_osr_set.emplace(osr->cid, osr);
  // this is either a new insertion or the same osr is already there
  // 同一标识重复登记只能指向原排序器。
  ceph_assert(i.second || i.first->second == osr);
}

// 等待当前事务之前的请求退出，当前请求本身还需要继续准备。
void BlueStore::_osr_drain_preceding(TransContext *txc)
{
  OpSequencer *osr = txc->osr.get();
  dout(10) << __func__ << " " << txc << " osr " << osr << dendl;
  // 等待期间主动推进零散延迟写，避免因未达到批量阈值而停滞。
  ++deferred_aggressive; // FIXME: maybe osr-local aggressive flag?
  {
    // submit anything pending
    osr->deferred_lock.lock();
    // 只在没有运行批次时接管待发批次，提交函数负责解锁。
    if (osr->deferred_pending && !osr->deferred_running) {
      _deferred_submit_unlock(osr);
    } else {
      osr->deferred_lock.unlock();
    }
  }
  {
    // wake up any previously finished deferred events
    // 若同步线程已休眠，唤醒它处理延迟写完成队列。
    std::lock_guard l(kv_lock);
    if (!kv_sync_in_progress) {
      kv_sync_in_progress = true;
      kv_cond.notify_one();
    }
  }
  // 不持有提交锁等待前驱，否则完成线程无法使队列前进。
  osr->drain_preceding(txc);
  --deferred_aggressive;
  dout(10) << __func__ << " " << osr << " done" << dendl;
}

// 排空指定集合的整个排序队列，包括尚未清理的延迟写。
void BlueStore::_osr_drain(OpSequencer *osr)
{
  dout(10) << __func__ << " " << osr << dendl;
  ++deferred_aggressive; // FIXME: maybe osr-local aggressive flag?
  {
    // submit anything pending
    // 锁住批次切换，防止与设备回调同时启动下一批。
    osr->deferred_lock.lock();
    if (osr->deferred_pending && !osr->deferred_running) {
      _deferred_submit_unlock(osr);
    } else {
      osr->deferred_lock.unlock();
    }
  }
  {
    // wake up any previously finished deferred events
    // 在检查同步线程状态和发出唤醒之间禁止其进入休眠。
    std::lock_guard l(kv_lock);
    if (!kv_sync_in_progress) {
      kv_sync_in_progress = true;
      kv_cond.notify_one();
    }
  }
  // 等到队列清空后再撤销本次主动提交请求。
  osr->drain();
  --deferred_aggressive;
  dout(10) << __func__ << " " << osr << " done" << dendl;
}

// 汇总活跃和已删除集合，等待所有已收集的排序器排空。
void BlueStore::_osr_drain_all()
{
  dout(10) << __func__ << dendl;

  set<OpSequencerRef> s;
  vector<OpSequencerRef> zombies;
  {
    // 在集合读锁下保留引用，等待期间无需阻止集合表更新。
    std::shared_lock l(coll_lock);
    for (auto& i : coll_map) {
      s.insert(i.second->osr);
    }
  }
  {
    // 僵尸表另有锁，单独保存快照用于排空后复查。
    std::lock_guard l(zombie_osr_lock);
    for (auto& i : zombie_osr_set) {
      s.insert(i.second);
      zombies.push_back(i.second);
    }
  }
  dout(20) << __func__ << " osr_set " << s << dendl;

  ++deferred_aggressive;
  {
    // submit anything pending
    // 先投递剩余写入，再唤醒负责同步与回收的两条线程。
    deferred_try_submit();
  }
  {
    // wake up any previously finished deferred events
    std::lock_guard l(kv_lock);
    kv_cond.notify_one();
  }
  {
    std::lock_guard l(kv_finalize_lock);
    kv_finalize_cond.notify_one();
  }
  // 同一排序器即使出现在两张表中也只等待一次。
  for (auto osr : s) {
    dout(20) << __func__ << " drain " << osr << dendl;
    osr->drain();
  }
  --deferred_aggressive;

  {
    std::lock_guard l(zombie_osr_lock);
    for (auto& osr : zombies) {
      // 重新检查登记，等待期间队列可能已被收尾线程摘除或被重建集合接管。
      if (zombie_osr_set.erase(osr->cid)) {
	dout(10) << __func__ << " reaping empty zombie osr " << osr << dendl;
	ceph_assert(osr->q.empty());
      } else if (osr->zombie) {
	dout(10) << __func__ << " empty zombie osr " << osr
		 << " already reaped" << dendl;
	ceph_assert(osr->q.empty());
      } else {
	dout(10) << __func__ << " empty zombie osr " << osr
		 << " resurrected" << dendl;
      }
    }
  }

  dout(10) << __func__ << " done" << dendl;
}


// 启动回调执行器以及分别负责持久化和事务收尾的线程。
void BlueStore::_kv_start()
{
  dout(10) << __func__ << dendl;

  finisher.start();
  // 同步线程负责批量刷盘和数据库提交，收尾线程负责分发通知及资源回收。
  kv_sync_thread.create("bstore_kv_sync");
  kv_finalize_thread.create("bstore_kv_final");
}

// 分别通知两个工作循环退出，最后等已分发的回调执行完。
void BlueStore::_kv_stop()
{
  dout(10) << __func__ << dendl;
  {
    std::unique_lock l{kv_lock};
    // 等待启动标志发布，防止停止通知早于线程初始化。
    while (!kv_sync_started) {
      kv_cond.wait(l);
    }
    kv_stop = true;
    kv_cond.notify_all();
  }
  {
    std::unique_lock l{kv_finalize_lock};
    // 收尾线程使用独立的启动条件和停止标志。
    while (!kv_finalize_started) {
      kv_finalize_cond.wait(l);
    }
    kv_finalize_stop = true;
    kv_finalize_cond.notify_all();
  }
  // 两个生产回调的线程都退出后才能关闭完成队列。
  kv_sync_thread.join();
  kv_finalize_thread.join();
  ceph_assert(removed_collections.empty());
  {
    std::lock_guard l(kv_lock);
    kv_stop = false;
  }
  {
    std::lock_guard l(kv_finalize_lock);
    kv_finalize_stop = false;
  }
  dout(10) << __func__ << " stopping finishers" << dendl;
  // 已入队的通知仍须执行，不能直接丢弃。
  finisher.wait_for_empty();
  finisher.stop();
  dout(10) << __func__ << " stopped" << dendl;
}

// 批量刷稳直接写、同步数据库，并安排已稳定延迟写的日志清理。
void BlueStore::_kv_sync_thread()
{
  dout(10) << __func__ << " start" << dendl;
  deque<DeferredBatch*> deferred_stable_queue; ///< deferred ios done + stable
  // 同步线程持锁取走生产者积累的队列，耗时设备操作在锁外完成。
  std::unique_lock l{kv_lock};
  ceph_assert(!kv_sync_started);
  ceph_assert(!db_was_opened_read_only);
  kv_sync_started = true;
  kv_cond.notify_all();

  auto t0 = mono_clock::now();
  timespan twait = ceph::make_timespan(0);
  size_t kv_submitted = 0;

  while (true) {
    auto period = cct->_conf->bluestore_kv_sync_util_logging_s;
    auto observation_period =
      ceph::make_timespan(period);
    auto elapsed = mono_clock::now() - t0;
    if (period && elapsed >= observation_period) {
      dout(5) << __func__ << " utilization: idle "
	      << twait << " of " << elapsed
	      << ", submitted: " << kv_submitted
	      <<dendl;
      t0 = mono_clock::now();
      twait = ceph::make_timespan(0);
      kv_submitted = 0;
    }
    ceph_assert(kv_committing.empty());
    // 普通模式允许延迟写清理等到下一批事务，主动排空时单独推进。
    if (kv_queue.empty() &&
	((deferred_done_queue.empty() && deferred_stable_queue.empty()) ||
	 !deferred_aggressive)) {
      if (kv_stop)
	break;
      dout(20) << __func__ << " sleep" << dendl;
      auto t = mono_clock::now();
      // 持锁撤销忙碌标记再等待，入队方据此决定是否需要唤醒。
      kv_sync_in_progress = false;
      kv_cond.wait(l);
      twait += mono_clock::now() - t;

      dout(20) << __func__ << " wake" << dendl;
    } else {
      deque<TransContext*> kv_submitting;
      deque<DeferredBatch*> deferred_done, deferred_stable;
      uint64_t aios = 0, costs = 0, txcs = 0;

      dout(20) << __func__ << " committing " << kv_queue.size()
	       << " submitting " << kv_queue_unsubmitted.size()
	       << " deferred done " << deferred_done_queue.size()
	       << " stable " << deferred_stable_queue.size()
	       << dendl;
      // 取走完整批次和其中尚未提交的子集，保留原有先后次序。
      kv_committing.swap(kv_queue);
      kv_submitting.swap(kv_queue_unsubmitted);
      // 分开保存仅收到完成回调与已确认稳定的两类批次。
      deferred_done.swap(deferred_done_queue);
      deferred_stable.swap(deferred_stable_queue);
      aios = kv_ios;
      costs = kv_throttle_costs;
      txcs = kv_throttle_txcs;
      // 清零本轮计数后释放锁，让后续入队计入下一批。
      kv_ios = 0;
      kv_throttle_costs = 0;
      kv_throttle_txcs = 0;
      // 新入队事务从此进入下一批，不会混入正在刷盘的队列。
      l.unlock();

      dout(30) << __func__ << " committing " << kv_committing << dendl;
      dout(30) << __func__ << " submitting " << kv_submitting << dendl;
      dout(30) << __func__ << " deferred_done " << deferred_done << dendl;
      dout(30) << __func__ << " deferred_stable " << deferred_stable << dendl;

      auto start = mono_clock::now();

      bool force_flush = false;
      // if bluefs is sharing the same device as data (only), then we
      // can rely on the bluefs commit to flush the device and make
      // deferred aios stable.  that means that if we do have done deferred
      // txcs AND we are not on a single device, we need to force a flush.
      // 数据与数据库共用唯一设备时，部分延迟写可借本轮数据库同步刷稳。
      if (bluefs && bluefs_layout.single_shared_device()) {
	// 有直接写时必须先刷设备，再让新映射进入数据库。
	if (aios) {
	  force_flush = true;
	// 本轮无业务提交也无日志清理可带动刷盘时，显式刷稳延迟数据。
	} else if (kv_committing.empty() && deferred_stable.empty()) {
	  force_flush = true;  // there's nothing else to commit!
	// 主动排空时不再等待下一轮同步。
	} else if (deferred_aggressive) {
	  force_flush = true;
	}
      } else {
	// 未用 BlueFS 或并非单设备共享布局时，不能依赖数据库同步刷稳数据设备。
      	if (aios || !deferred_done.empty()) {
	  force_flush = true;
      	} else {
	  dout(20) << __func__ << " skipping flush (no aios, no deferred_done)" << dendl;
      	}
      }

      if (force_flush) {
	dout(20) << __func__ << " num_aios=" << aios
		 << " force_flush=" << (int)force_flush
		 << ", flushing, deferred done->stable" << dendl;
	// flush/barrier on block device
	// 等待此前的数据写稳定后，才允许清除其恢复记录。
	bdev->flush();

        // if we flush then deferred done are now deferred stable
        // 将本轮刷稳的批次并入可清理列表，保留上轮已稳定的部分。
        if (deferred_stable.empty()) {
          deferred_stable.swap(deferred_done);
        } else {
          deferred_stable.insert(deferred_stable.end(), deferred_done.begin(),
                                 deferred_done.end());
          deferred_done.clear();
        }
      }
      auto after_flush = mono_clock::now();

      // we will use one final transaction to force a sync
      // 即使业务变更已异步提交，仍需一次同步事务界定本轮持久化范围。
      KeyValueDB::Transaction synct = db->get_transaction();

      // increase {nid,blobid}_max?  note that this covers both the
      // case where we are approaching the max and the case we passed
      // it.  in either case, we increase the max in the earlier txn
      // we submit.
      uint64_t new_nid_max = 0, new_blobid_max = 0;
      // 预留编号余量不足一半时提前扩展，优先随首笔待提交事务写入上界。
      if (nid_last + cct->_conf->bluestore_nid_prealloc/2 > nid_max) {
	KeyValueDB::Transaction t =
	  kv_submitting.empty() ? synct : kv_submitting.front()->t;
	new_nid_max = nid_last + cct->_conf->bluestore_nid_prealloc;
	bufferlist bl;
	encode(new_nid_max, bl);
	t->set(PREFIX_SUPER, "nid_max", bl);
	dout(10) << __func__ << " new_nid_max " << new_nid_max << dendl;
      }
      // 共享块编号独立预留，不能用对象编号上界代替。
      if (blobid_last + cct->_conf->bluestore_blobid_prealloc/2 > blobid_max) {
	KeyValueDB::Transaction t =
	  kv_submitting.empty() ? synct : kv_submitting.front()->t;
	new_blobid_max = blobid_last + cct->_conf->bluestore_blobid_prealloc;
	bufferlist bl;
	encode(new_blobid_max, bl);
	t->set(PREFIX_SUPER, "blobid_max", bl);
	dout(10) << __func__ << " new_blobid_max " << new_blobid_max << dendl;
      }

      // 按入队顺序补交等待中的事务，已提交的只参与本轮同步。
      for (auto txc : kv_committing) {
	throttle.log_state_latency(*txc, logger, l_bluestore_state_kv_queued_lat);
	if (txc->get_state() == TransContext::STATE_KV_QUEUED) {
	  ++kv_submitted;
	  // 这里调用时没有持有排序器锁，通知等待者前由提交函数补取。
	  _txc_apply_kv(txc, false);
	  // 提交完成后解除该事务对同队列快速提交的限制。
	  --txc->osr->kv_committing_serially;
	} else {
	  ceph_assert(txc->get_state() == TransContext::STATE_KV_SUBMITTED);
	}
	// 设备已经刷稳，逐笔撤销直接写的阻塞计数。
	if (txc->had_ios) {
	  --txc->osr->txc_with_unstable_io;
	}
      }

      // release throttle *before* we commit.  this allows new ops
      // to be prepared and enter pipeline while we are waiting on
      // the kv commit sync/flush.  then hopefully on the next
      // iteration there will already be ops awake.  otherwise, we
      // end up going to sleep, and then wake up when the very first
      // transaction is ready for commit.
      // 此处归还限流额度，提交回调还须等待下面的同步操作。
      throttle.release_kv_throttle(costs, txcs);

      // cleanup sync deferred keys
      // 只删除已稳定批次的日志，避免崩溃后既无数据也无重放依据。
      for (auto b : deferred_stable) {
	for (auto& txc : b->txcs) {
	  bluestore_deferred_transaction_t& wt = *txc.deferred_txn;
	  ceph_assert(wt.released.empty()); // only kraken did this
	  string key;
	  // 按原事务序号逐条删除，即使物理写入已合并为一个批次。
	  get_deferred_key(wt.seq, &key);
	  // 删除动作随本轮同步事务生效，不能仅凭设备回调就移除日志。
	  synct->rm_single_key(PREFIX_DEFERRED, key);
	}
      }

#if defined(WITH_LTTNG)
      auto sync_start = mono_clock::now();
#endif
      // submit synct synchronously (block and wait for it to commit)
      // 常规路径以同步提交成功作为整批交接条件，返回错误触发断言。
      int r = cct->_conf->bluestore_debug_omit_kv_commit ?
	0 : db->submit_transaction_sync(synct);
      ceph_assert(r == 0);

#ifdef WITH_BLKIN
      for (auto txc : kv_committing) {
        if (txc->trace) {
          txc->trace.event("db sync submit");
          txc->trace.keyval("kv_committing size", kv_committing.size());
        }
      }
#endif

      int committing_size = kv_committing.size();
      int deferred_size = deferred_stable.size();

#if defined(WITH_LTTNG)
      double sync_latency = ceph::to_seconds<double>(mono_clock::now() - sync_start);
      for (auto txc: kv_committing) {
	if (txc->tracing) {
	  tracepoint(
	    bluestore,
	    transaction_kv_sync_latency,
	    txc->osr->get_sequencer_id(),
	    (uint64_t)txc,
	    kv_committing.size(),
	    deferred_done.size(),
	    deferred_stable.size(),
	    sync_latency);
	}
      }
#endif

      {
	// 在收尾锁下同时交接新提交事务和已清日志的批次。
	std::unique_lock m{kv_finalize_lock};
	if (kv_committing_to_finalize.empty()) {
	  kv_committing_to_finalize.swap(kv_committing);
	} else {
	  // 前一批尚未被取走时追加到尾部，保持回调分发次序。
	  kv_committing_to_finalize.insert(
	      kv_committing_to_finalize.end(),
	      kv_committing.begin(),
	      kv_committing.end());
	  kv_committing.clear();
	}
	// 日志清理完成的事务有独立队列，无需再次发送提交通知。
	if (deferred_stable_to_finalize.empty()) {
	  deferred_stable_to_finalize.swap(deferred_stable);
	} else {
	  deferred_stable_to_finalize.insert(
	      deferred_stable_to_finalize.end(),
	      deferred_stable.begin(),
	      deferred_stable.end());
	  deferred_stable.clear();
	}
	// 收尾线程已在运行时会自行复查，无需重复唤醒。
	if (!kv_finalize_in_progress) {
	  kv_finalize_in_progress = true;
	  kv_finalize_cond.notify_one();
	}
      }

      // 上界更新同步成功后才向直接提交路径公布可用范围。
      if (new_nid_max) {
	nid_max = new_nid_max;
	dout(10) << __func__ << " nid_max now " << nid_max << dendl;
      }
      if (new_blobid_max) {
	blobid_max = new_blobid_max;
	dout(10) << __func__ << " blobid_max now " << blobid_max << dendl;
      }

      {
	auto finish = mono_clock::now();
	ceph::timespan dur_flush = after_flush - start;
	ceph::timespan dur_kv = finish - after_flush;
	ceph::timespan dur = finish - start;
	dout(20) << __func__ << " committed " << committing_size
	  << " cleaned " << deferred_size
	  << " in " << dur
	  << " (" << dur_flush << " flush + " << dur_kv << " kv commit)"
	  << dendl;
	log_latency("kv_flush",
	  l_bluestore_kv_flush_lat,
	  dur_flush,
	  cct->_conf->bluestore_log_op_age);
	log_latency("kv_commit",
	  l_bluestore_kv_commit_lat,
	  dur_kv,
	  cct->_conf->bluestore_log_op_age);
	log_latency("kv_sync",
	  l_bluestore_kv_sync_lat,
	  dur,
	  cct->_conf->bluestore_log_op_age);
      }

      // 重新取得队列锁，接收刷盘期间入队的新事务。
      l.lock();
      // previously deferred "done" are now "stable" by virtue of this
      // commit cycle.
      // 借数据库同步才刷稳的数据留到下一轮删除日志。
      deferred_stable_queue.swap(deferred_done);
    }
  }
  dout(10) << __func__ << " finish" << dendl;
  kv_sync_started = false;
}

// 接收同步完成的两类工作，分别推进提交通知与延迟写回收。
void BlueStore::_kv_finalize_thread()
{
  deque<TransContext*> kv_committed;
  deque<DeferredBatch*> deferred_stable;
  dout(10) << __func__ << " start" << dendl;
  std::unique_lock l(kv_finalize_lock);
  ceph_assert(!kv_finalize_started);
  kv_finalize_started = true;
  kv_finalize_cond.notify_all();
  while (true) {
    ceph_assert(kv_committed.empty());
    ceph_assert(deferred_stable.empty());
    // 两条交接队列都为空时才允许休眠或响应退出。
    if (kv_committing_to_finalize.empty() &&
	deferred_stable_to_finalize.empty()) {
      if (kv_finalize_stop)
	break;
      dout(20) << __func__ << " sleep" << dendl;
      kv_finalize_in_progress = false;
      kv_finalize_cond.wait(l);
      dout(20) << __func__ << " wake" << dendl;
    } else {
      // 在锁内交换队列，锁外推进状态机以便同步线程继续交接。
      kv_committed.swap(kv_committing_to_finalize);
      deferred_stable.swap(deferred_stable_to_finalize);
      // 接管两类队列后释放交接锁，避免执行回调分发时阻塞下一批同步。
      l.unlock();
      dout(20) << __func__ << " kv_committed " << kv_committed << dendl;
      dout(20) << __func__ << " deferred_stable " << deferred_stable << dendl;

      auto start = mono_clock::now();

      while (!kv_committed.empty()) {
	TransContext *txc = kv_committed.front();
	ceph_assert(txc->get_state() == TransContext::STATE_KV_SUBMITTED);
	// 从已提交状态进入提交回调分发，可能继续排队延迟写。
	_txc_state_proc(txc);
	kv_committed.pop_front();
      }

      // 这些事务的提交回调先前已入队，清日志后只做收尾，无需等待回调执行。
      for (auto b : deferred_stable) {
	auto p = b->txcs.begin();
	while (p != b->txcs.end()) {
	  TransContext *txc = &*p;
	  // 先从侵入式链表脱钩，状态机收尾时可能立即释放该事务。
	  p = b->txcs.erase(p); // unlink here because
	  _txc_state_proc(txc); // this may destroy txc
	}
	delete b;
      }
      deferred_stable.clear();

      // 常规模式按积压数量或限流压力发起写回，主动模式另有触发点。
      if (!deferred_aggressive) {
	if (deferred_queue_size >= deferred_batch_ops.load() ||
	    throttle.should_submit_deferred()) {
	  deferred_try_submit();
	}
      }

      // this is as good a place as any ...
      // 事务引用释放后再检查已移除集合能否回收。
      _reap_collections();
      log_latency("kv_final",
	l_bluestore_kv_final_lat,
	mono_clock::now() - start,
	cct->_conf->bluestore_log_op_age);

      l.lock();
    }
  }
  dout(10) << __func__ << " finish" << dendl;
  kv_finalize_started = false;
}


// 按需创建事务级延迟日志，多个写操作共用同一序号。
bluestore_deferred_op_t *BlueStore::_get_deferred_op(
  TransContext *txc, uint64_t len)
{
  // 第一次需要延迟写才分配日志容器，纯直接写不会产生恢复键。
  if (!txc->deferred_txn) {
    txc->deferred_txn = new bluestore_deferred_transaction_t;
  }
  // 追加独立操作槽，由调用方填入物理区间和对应数据。
  txc->deferred_txn->ops.push_back(bluestore_deferred_op_t());
  logger->inc(l_bluestore_issued_deferred_writes);
  logger->inc(l_bluestore_issued_deferred_write_bytes, len);
  return &txc->deferred_txn->ops.back();
}

// 把已提交日志中的写操作合并到所属排序器的待发批次。
void BlueStore::_deferred_queue(TransContext *txc)
{
  dout(20) << __func__ << " txc " << txc << " osr " << txc->osr << dendl;

  DeferredBatch *tmp;
  // 与提交和完成路径互斥，保证构造期间待发批次不会被取走。
  txc->osr->deferred_lock.lock();
  {
    if (!txc->osr->deferred_pending) {
      tmp = new DeferredBatch(cct, txc->osr.get());
    } else {
      tmp  = txc->osr->deferred_pending;
    }
  }

  // 即使重叠写被合并，也要保留每笔事务以便分别清日志和回收。
  tmp->txcs.push_back(*txc);
  bluestore_deferred_transaction_t& wt = *txc->deferred_txn;
  for (auto opi = wt.ops.begin(); opi != wt.ops.end(); ++opi) {
    const auto& op = *opi;
    // 此处仅接受延迟写，按物理区间次序消耗同一条数据流。
    ceph_assert(op.op == bluestore_deferred_op_t::OP_WRITE);
    bufferlist::const_iterator p = op.data.begin();
    for (auto e : op.extents) {
      // 用序号和物理偏移登记片段，后写可替代重叠的旧数据。
      tmp->prepare_write(cct, wt.seq, e.offset, e.length, p);
    }
  }

  {
    // 全局积压量按事务计数，合并后实际设备请求数可能更少。
    ++deferred_queue_size;
    txc->osr->deferred_pending = tmp;
    // condition "tmp->txcs.size() == 1" mean deferred_pending was originally empty.
    // So we should add osr into deferred_queue.
    // 没有运行批次且首次积累待发事务时才把排序器挂入全局列表。
    if (!txc->osr->deferred_running && (tmp->txcs.size() == 1)) {
      deferred_lock.lock();
      deferred_queue->push_back(*txc->osr);
      deferred_lock.unlock();
    }

    // 主动模式下立即启动空闲排序器，提交函数接手释放局部锁。
    if (deferred_aggressive &&
	!txc->osr->deferred_running) {
      _deferred_submit_unlock(txc->osr.get());
    } else {
      txc->osr->deferred_lock.unlock();
    }
  }
 }

// 对全局列表取引用快照，再逐个检查排序器能否发出下一批。
void BlueStore::deferred_try_submit()
{
  dout(20) << __func__ << " " << deferred_queue->size() << " osrs, "
	   << deferred_queue_size << " txcs" << dendl;
  vector<OpSequencerRef> osrs;

  {
    // 只在复制引用时持有全局锁，避免与先取局部锁的入队路径形成锁环。
    std::lock_guard l(deferred_lock);
    osrs.reserve(deferred_queue->size());
    for (auto& osr : *deferred_queue) {
      osrs.push_back(&osr);
    }
  }

  for (auto& osr : osrs) {
    // 快照之后批次可能已被其他线程取走，必须持局部锁重查。
    osr->deferred_lock.lock();
    if (osr->deferred_pending) {
      // 同一排序器一次只运行一批，防止重叠写在设备上乱序覆盖。
      if (!osr->deferred_running) {
	_deferred_submit_unlock(osr.get());
      } else {
	osr->deferred_lock.unlock();
	dout(20) << __func__ << "  osr " << osr << " already has running"
		 << dendl;
      }
    } else {
      osr->deferred_lock.unlock();
      dout(20) << __func__ << "  osr " << osr << " has no pending" << dendl;
    }
  }

  {
    // 用全局锁保护最近一次尝试提交的时间。
    std::lock_guard l(deferred_lock);
    deferred_last_submitted = ceph_clock_now();
  }
}

// 将待发批次切换为运行批次，解锁后按连续物理地址合并写入。
void BlueStore::_deferred_submit_unlock(OpSequencer *osr)
{
  dout(10) << __func__ << " osr " << osr
	   << " " << osr->deferred_pending->iomap.size() << " ios pending "
	   << dendl;
  ceph_assert(osr->deferred_pending);
  ceph_assert(!osr->deferred_running);

  auto b = osr->deferred_pending;
  // 已接管的事务不再计入待发积压。
  deferred_queue_size -= b->txcs.size();
  ceph_assert(deferred_queue_size >= 0);

  // 先发布运行批次再解锁，允许新写进入另一个待发批次。
  osr->deferred_running = osr->deferred_pending;
  osr->deferred_pending = nullptr;

  osr->deferred_lock.unlock();

  for (auto& txc : b->txcs) {
    throttle.log_state_latency(txc, logger, l_bluestore_state_deferred_queued_lat);
  }
  uint64_t start = 0, pos = 0;
  bufferlist bl;
  auto i = b->iomap.begin();
  while (true) {
    // 地址断开或抵达末尾时，把此前连续的字节合成一次写。
    if (i == b->iomap.end() || i->first != pos) {
      if (bl.length()) {
	dout(20) << __func__ << " write 0x" << std::hex
		 << start << "~" << bl.length()
		 << " crc " << bl.crc32c(-1) << std::dec << dendl;
	if (!g_conf()->bluestore_debug_omit_block_device_write) {
	  logger->inc(l_bluestore_submitted_deferred_writes);
	  logger->inc(l_bluestore_submitted_deferred_write_bytes, bl.length());
	  // 使用批次自己的设备上下文，完成时统一交给延迟写回调。
	  int r = bdev->aio_write(start, bl, &b->ioc, false);
	  ceph_assert(r == 0);
	}
      }
      // 末段发出后退出，不能再解引用尾迭代器。
      if (i == b->iomap.end()) {
	break;
      }
      start = 0;
      pos = i->first;
      bl.clear();
    }
    dout(20) << __func__ << "   seq " << i->second.seq << " 0x"
	     << std::hex << pos << "~" << i->second.bl.length() << std::dec
	     << dendl;
    // 新连续段以首个片段的物理地址为起点。
    if (!bl.length()) {
      start = pos;
    }
    // 推进下一段期望地址并接管当前片段的数据。
    pos += i->second.bl.length();
    bl.claim_append(i->second.bl);
    ++i;
  }

  // 异步请求完成后由批次回调接手，恢复日志要等数据刷稳后才能删除。
  bdev->aio_submit(&b->ioc);
}

// 把再次尝试提交的工作转交完成线程，避免在设备回调中直接重入。
struct C_DeferredTrySubmit : public Context {
  // 保存发起提交的存储实例，完成线程执行时重新检查各队列。
  BlueStore *store;
  C_DeferredTrySubmit(BlueStore *s) : store(s) {}
  // 不依赖上一批的返回参数，实际是否可提交由排序器锁内的状态决定。
  void finish(int r) {
    store->deferred_try_submit();
  }
};

// 延迟批次设备请求完成后腾出运行槽，等待同步线程确认数据稳定。
void BlueStore::_deferred_aio_finish(OpSequencer *osr)
{
  dout(10) << __func__ << " osr " << osr << dendl;
  ceph_assert(osr->deferred_running);
  DeferredBatch *b = osr->deferred_running;

  {
    // 与新写入队互斥，检查运行期间是否积累了下一批。
    osr->deferred_lock.lock();
    ceph_assert(osr->deferred_running == b);
    osr->deferred_running = nullptr;
    if (!osr->deferred_pending) {
      dout(20) << __func__ << " dequeueing" << dendl;
      {
	// 没有待发事务才从全局列表移除，避免漏掉下一批。
	deferred_lock.lock();
	auto q = deferred_queue->iterator_to(*osr);
	deferred_queue->erase(q);
	deferred_lock.unlock();
      }
      osr->deferred_lock.unlock();
    } else {
      osr->deferred_lock.unlock();
      // 主动排空且有后续写入时安排完成线程再次扫描。
      if (deferred_aggressive) {
	dout(20) << __func__ << " queuing async deferred_try_submit" << dendl;
	finisher.queue(new C_DeferredTrySubmit(this));
      } else {
	dout(20) << __func__ << " leaving queued, more pending" << dendl;
      }
    }
  }

  {
    uint64_t costs = 0;
    {
      for (auto& i : b->txcs) {
	TransContext *txc = &i;
	throttle.log_state_latency(*txc, logger, l_bluestore_state_deferred_aio_wait_lat);
	// 标记为待清理，仅收到设备完成信号还不能释放事务。
	txc->set_state(TransContext::STATE_DEFERRED_CLEANUP);
	costs += txc->cost;
      }
    }
    // 设备请求已完成，可先归还延迟写额度。
    throttle.release_deferred_throttle(costs);
  }

  {
    // 在同步队列锁内交接批次，防止同步线程漏取完成事件。
    std::lock_guard l(kv_lock);
    // 交给同步线程的是已完成设备请求的批次，仍需区分是否已经刷稳。
    deferred_done_queue.emplace_back(b);

    // in the normal case, do not bother waking up the kv thread; it will
    // catch us on the next commit anyway.
    // 主动排空时唤醒空闲同步线程，正常情况可等下一轮业务提交。
    if (deferred_aggressive && !kv_sync_in_progress) {
	kv_sync_in_progress = true;
	kv_cond.notify_one();
    }
  }
}

// 按日志键顺序重放尚未清理的物理写入，可选地收集待删键。
int BlueStore::_deferred_replay(std::vector<std::string>* keys_to_remove)
{
  dout(10) << __func__ << " start" << dendl;
  int count = 0;
  int r = 0;
  interval_set<uint64_t> bluefs_extents;
  if (bluefs) {
    // 收集共享设备上现归文件系统使用的区间，避免旧日志覆盖新用途。
    bluefs->foreach_block_extents(
      bluefs_layout.shared_bdev,
      [&] (uint64_t start, uint32_t len) {
        bluefs_extents.insert(start, len);
      }
    );
  }
  dtr_deferred_replay_start();
  IOContext ioctx(cct, nullptr);
  // 从延迟日志前缀的第一条记录开始扫描。
  KeyValueDB::Iterator it = db->get_iterator(PREFIX_DEFERRED);
  for (it->lower_bound(string()); it->valid(); /*iterator update outside*/) {
    dout(20) << __func__ << " replay " << pretty_binary_string(it->key())
	     << dendl;
    // 调用方要求清理时先记录键，因此解码失败的键也会进入列表。
    if (keys_to_remove) {
      keys_to_remove->push_back(it->key());
    }
    bluestore_deferred_transaction_t deferred_txn;
    bufferlist bl = it->value();
    auto p = bl.cbegin();
    try {
      decode(deferred_txn, p);

      // 剔除已经转归文件系统的字节，只重写仍然有效的部分。
      bool has_some = _eliminate_outdated_deferred(&deferred_txn, bluefs_extents);
      if (has_some) {
        dtr_deferred_replay_track(deferred_txn);
        for (auto& op: deferred_txn.ops) {
          dout(10) << __func__ << std::hex << " 0x" << op.data.length()
            << std::dec << " writing to " << op.extents << dendl;
          for (auto& e : op.extents) {
            bufferlist t;
            // 物理区间与数据串顺序对应，每次从头取走当前区间的字节数。
            op.data.splice(0, e.length, &t);
            // 重放直接写入日志指定的物理位置，不再经过对象布局和分配流程。
            bdev->aio_write(e.offset, t, &ioctx, false);
          }
        }
      } else {
        dout(10) << __func__ << deferred_txn.seq << " fully eliminated" << dendl;
      }
    // 保留错误码并继续扫描其余记录，循环末尾统一返回。
    } catch (ceph::buffer::error& e) {
      derr << __func__ << " failed to decode deferred txn "
	   << pretty_binary_string(it->key()) << dendl;
      r = -EIO;
    }
    // update loop iteration here, so we can inject action
    ++count;
    it->next();
    // 有待发请求就逐条提交并等待，避免后续重叠写先于旧写完成。
    if (ioctx.num_pending.load() >= 1 || !it->valid()) {
      // must submit after each deferred, see https://tracker.ceph.com/issues/70581
      dout(20) << __func__ << " submitting IO batch" << dendl;
      bdev->aio_submit(&ioctx);
      ioctx.aio_wait();
      dout(20) << __func__ << " wait done" << dendl;
      // 等待完成之后才释放请求描述符供下一轮使用。
      ioctx.release_running_aios();
    }
  }
  // the callers remove the keys of these writes next, and the DB may be
  // on another device: make the data stable first
  // 返回前刷稳已重放的数据，日志键的删除由调用方决定。
  bdev->flush();
  dtr_deferred_replay_end();
  dout(10) << __func__ << " completed " << count << " events" << dendl;
  return r;
}

// 从旧日志中扣除当前文件系统占用范围，保持数据与物理区间一一对应。
bool BlueStore::_eliminate_outdated_deferred(bluestore_deferred_transaction_t* deferred_txn,
					     interval_set<uint64_t>& bluefs_extents)
{
  bool has_some = false;
  dout(30) << __func__ << " bluefs_extents: " << std::hex << bluefs_extents << std::dec << dendl;
  auto it = deferred_txn->ops.begin();
  while (it != deferred_txn->ops.end()) {
    // We process a pair of _data_/_extents_ (here: it->data/it->extents)
    // by eliminating _extents_ that belong to bluefs, removing relevant parts of _data_
    // example:
    // +------------+---------------+---------------+---------------+
    // | data       | aaaaaaaabbbbb | bbbbcccccdddd | ddddeeeeeefff |
    // | extent     | 40000 - 44000 | 50000 - 58000 | 58000 - 60000 |
    // | in bluefs? |       no      |      yes      |       no      |
    // +------------+---------------+---------------+---------------+
    // result:
    // +------------+---------------+---------------+
    // | data       | aaaaaaaabbbbb | ddddeeeeeefff |
    // | extent     | 40000 - 44000 | 58000 - 60000 |
    // +------------+---------------+---------------+
    PExtentVector new_extents;
    ceph::buffer::list new_data;
    // 记录原始数据串中的字节位置，被剔除的部分也要计入推进量。
    uint32_t data_offset = 0; // this tracks location of extent 'e' inside it->data
    dout(10) << __func__ << " input extents: " << it->extents << dendl;
    for (auto& e: it->extents) {
      interval_set<uint64_t> region;
      region.insert(e.offset, e.length);

      auto mi = bluefs_extents.lower_bound(e.offset);
      // 检查前一个区间是否跨过写入起点，避免只查起点之后的占用。
      if (mi != bluefs_extents.begin()) {
	--mi;
	if (mi.get_end() <= e.offset) {
	  ++mi;
	}
      }
      // 扫描到原区间末尾为止，逐个扣除相交的占用范围。
      while (mi != bluefs_extents.end() && mi.get_start() < e.offset + e.length) {
	// The interval_set does not like (asserts) when we erase interval that does not exist.
	// Hence we do we implement (region-mi) by ((region+mi)-mi).
	// 先并入再删除完整占用段，使跨越原写入边界的部分也可安全扣除。
	region.union_insert(mi.get_start(), mi.get_len());
	region.erase(mi.get_start(), mi.get_len());
	++mi;
      }
      // 'region' is now a subset of e, without parts used by bluefs
      // we trim coresponding parts from it->data (actally constructing new_data / new_extents)
      // 按物理顺序重建剩余片段，用相对原起点的偏移切取对应数据。
      for (auto ki = region.begin(); ki != region.end(); ki++) {
	ceph::buffer::list chunk;
	// A chunk from it->data; data_offset is a an offset where 'e' was located;
	// 'ki.get_start() - e.offset' is an offset of ki inside 'e'.
	chunk.substr_of(it->data, data_offset + (ki.get_start() - e.offset), ki.get_len());
	new_data.claim_append(chunk);
	new_extents.emplace_back(bluestore_pextent_t(ki.get_start(), ki.get_len()));
      }
      // 下一段起点按原长度推进，不能按保留长度推进。
      data_offset += e.length;
    }
    dout(10) << __func__ << " output extents: " << new_extents << dendl;
    if (it->data.length() != new_data.length()) {
      dout(10) << __func__ << " trimmed deferred extents: " << it->extents << "->" << new_extents << dendl;
    }
    // 全部失效就删掉该操作并接续返回的迭代器。
    if (new_extents.size() == 0) {
      it = deferred_txn->ops.erase(it);
    } else {
      // 至少一段有效才需要重放，同时替换区间列表和数据串。
      has_some = true;
      std::swap(it->extents, new_extents);
      std::swap(it->data, new_data);
      ++it;
    }
  }
  return has_some;
}

// ---------------------------
// transactions

// 将同一批对象事务汇入一个排序位置，分别交接应用通知和提交通知。
int BlueStore::queue_transactions(
  CollectionHandle& ch,
  vector<Transaction>& tls,
  TrackedOpRef op,
  ThreadPool::TPHandle *handle)
{
  FUNCTRACE(cct);
  list<Context *> on_applied, on_commit, on_applied_sync;
  // 按输入顺序移走三类回调，提交回调随事务上下文继续流转。
  ObjectStore::Transaction::collect_contexts(
    tls, &on_applied, &on_commit, &on_applied_sync);

  auto start = mono_clock::now();

  Collection *c = static_cast<Collection*>(ch.get());
  // 使用集合绑定的排序器，让同一集合的写入按队列次序提交。
  OpSequencer *osr = c->osr.get();
  dout(10) << __func__ << " ch " << c << " " << c->cid << dendl;

  // prepare
  // 先登记队列位置再解释操作，后到的设备回调不能越过本批。
  TransContext *txc = _txc_create(static_cast<Collection*>(ch.get()), osr,
				  &on_commit, op);

  // 每个输入事务有自己的操作索引，共享本批数据库事务和设备上下文。
  for (vector<Transaction>::iterator p = tls.begin(); p != tls.end(); ++p) {
    // 编码大小还包括操作头和索引，不能拿用户写入长度代替限流字节数。
    txc->bytes += (*p).get_num_bytes();
    // 解释过程中即可修改内存节点并准备设备请求，此时还没有发出提交回调。
    _txc_add_transaction(txc, &(*p));
  }
  // 直接写请求已准备好，此时才能把请求次数折入限流成本。
  _txc_calc_cost(txc);

  // 汇总对象和共享块的最终状态，建立等待数据库提交的对象计数。
  _txc_write_nodes(txc, txc->t);

  // journal deferred items
  // 需要延迟覆盖时将重放数据与新映射放进同一数据库事务。
  if (txc->deferred_txn) {
    // 整笔延迟事务只取一个序号，恢复扫描与正常清理共用它。
    txc->deferred_txn->seq = ++deferred_seq;
    bufferlist bl;
    encode(*txc->deferred_txn, bl);
    string key;
    get_deferred_key(txc->deferred_txn->seq, &key);
    // 恢复时可以从同一条记录取回目标物理区间与对应写入内容。
    txc->t->set(PREFIX_DEFERRED, key, bl);
  }

  // 把空闲空间和统计变化并入同一批次后再申请限流额度。
  _txc_finalize_kv(txc, txc->t);

#ifdef WITH_BLKIN
  if (txc->trace) {
    txc->trace.event("txc encode finished");
  }
#endif

  // 限流等待可能很长，暂时挂起工作线程超时检查。
  if (handle)
    handle->suspend_tp_timeout();

  auto tstart = mono_clock::now();

  // 普通额度可能阻塞，只有延迟写额度尝试失败才进入主动提交分支。
  if (!throttle.try_start_transaction(
	*db,
	*txc,
	tstart)) {
    // ensure we do not block here because of deferred writes
    dout(10) << __func__ << " failed get throttle_deferred_bytes, aggressive"
	     << dendl;
    // 临时启用主动提交，让不足一批的延迟写也有机会完成。
    ++deferred_aggressive;
    deferred_try_submit();
    {
      // wake up any previously finished deferred events
      // 唤醒空闲同步线程，使已完成的写入能继续清日志和回收。
      std::lock_guard l(kv_lock);
      if (!kv_sync_in_progress) {
	kv_sync_in_progress = true;
	kv_cond.notify_one();
      }
    }
    // 等到额度到手再撤销本次主动提交请求。
    throttle.finish_start_transaction(*db, *txc, tstart);
    --deferred_aggressive;
  }
  auto tend = mono_clock::now();

  // 离开限流区后恢复工作线程超时计时。
  if (handle)
    handle->reset_tp_timeout();

  logger->inc(l_bluestore_txc);

  // execute (start)
  // 首次推进可能停在设备等待或数据库队列，后续由对应完成路径继续。
  _txc_state_proc(txc);

  // we're immediately readable (unlike FileStore)
  // 同步应用回调在当前线程执行，无需等待数据库同步。
  for (auto c : on_applied_sync) {
    c->complete(0);
  }
  // 普通应用回调只移交执行队列，即使与提交回调共用队列也有不同触发条件。
  if (!on_applied.empty()) {
    // 与提交回调使用同一选择规则，不能从所用队列推断通知阶段。
    if (c->commit_queue) {
      c->commit_queue->queue(on_applied);
    } else {
      finisher.queue(on_applied);
    }
  }

#ifdef WITH_BLKIN
  if (txc->trace) {
    txc->trace.event("txc applied");
  }
#endif

  log_latency("submit_transact",
    l_bluestore_submit_lat,
    mono_clock::now() - start,
    cct->_conf->bluestore_log_op_age);
  log_latency("throttle_transact",
    l_bluestore_throttle_lat,
    tend - tstart,
    cct->_conf->bluestore_log_op_age);
  // 返回成功表示本批已交接，不能据此判断提交回调已经执行。
  return 0;
}

// 发出本事务准备的直接写，设备经事务上下文回到等待状态。
void BlueStore::_txc_aio_submit(TransContext *txc)
{
  dout(10) << __func__ << " txc " << txc << dendl;
  bdev->aio_submit(&txc->ioc);
}


// 按编码次序解释单个事务，集合和对象索引只在这次遍历中有效。
void BlueStore::_txc_add_transaction(TransContext *txc, Transaction *t)
{
  BLUE_SCOPE(txc_add_transaction);
  Transaction::iterator i = t->begin();

  _dump_transaction<30>(cct, t);

  // 先把集合编号解析为引用，创建和移除操作会改写对应槽位。
  vector<CollectionRef> cvec(i.colls.size());
  unsigned j = 0;
  for (vector<coll_t>::iterator p = i.colls.begin(); p != i.colls.end();
       ++p, ++j) {
    cvec[j] = _get_collection(*p);
  }
  
  // 同一对象的后续操作复用前面取得的内存节点。
  vector<OnodeRef> ovec(i.objects.size());

  // 逐条消费操作头，变长负载由对应分支从数据流取出。
  for (int pos = 0; i.have_op(); ++pos) {
    Transaction::Op *op = i.decode_op();
    int r = 0;

    // no coll or obj
    // 空操作不需要有效集合或对象索引。
    if (op->op == Transaction::OP_NOP)
      continue;


    // collection operations
    CollectionRef &c = cvec[op->cid];

    // initialize osd_pool_id and do a smoke test that all collections belong
    // to the same pool
    spg_t pgid;
    // 归置组集合提供分池记账依据，同一批不能混入另一个普通池。
    if (!!c ? c->cid.is_pg(&pgid) : false) {
      ceph_assert(txc->osd_pool_id == META_POOL_ID ||
                  txc->osd_pool_id == pgid.pool());
      txc->osd_pool_id = pgid.pool();
    }

    // 集合级操作成功后直接进入下一轮，避免按对象操作查找节点。
    switch (op->op) {
    case Transaction::OP_RMCOLL:
      {
        const coll_t &cid = i.get_cid(op->cid);
	// 删除成功时同步更新集合引用槽，后续操作不能继续使用旧集合。
	r = _remove_collection(txc, cid, &c);
	if (!r)
	  continue;
      }
      break;

    case Transaction::OP_MKCOLL:
      {
	ceph_assert(!c);
	const coll_t &cid = i.get_cid(op->cid);
	// 创建时填回集合引用，允许本事务随后向新集合写入。
	r = _create_collection(txc, cid, op->split_bits, &c);
	if (!r)
	  continue;
      }
      break;

    case Transaction::OP_SPLIT_COLLECTION:
      ceph_abort_msg("deprecated");
      break;

    case Transaction::OP_SPLIT_COLLECTION2:
      {
        uint32_t bits = op->split_bits;
        uint32_t rem = op->split_rem;
	// 按新的前缀位数划分源和目标集合。
	r = _split_collection(txc, c, cvec[op->dest_cid], bits, rem);
	if (!r)
	  continue;
      }
      break;

    case Transaction::OP_MERGE_COLLECTION:
      {
        uint32_t bits = op->split_bits;
	// 合并完成后源集合退出，保留目标集合承接对象。
	r = _merge_collection(txc, &c, cvec[op->dest_cid], bits);
	if (!r)
	  continue;
      }
      break;

    case Transaction::OP_COLL_HINT:
      {
        uint32_t type = op->hint;
        bufferlist hint;
        // 即使不认识提示类型也要消费负载，保证下一操作正确解码。
        i.decode_bl(hint);
        auto hiter = hint.cbegin();
        if (type == Transaction::COLL_HINT_EXPECTED_NUM_OBJECTS) {
          uint32_t pg_num;
          uint64_t num_objs;
          decode(pg_num, hiter);
          decode(num_objs, hiter);
          dout(10) << __func__ << " collection hint objects is a no-op, "
		   << " pg_num " << pg_num << " num_objects " << num_objs
		   << dendl;
        } else {
          // Ignore the hint
          dout(10) << __func__ << " unknown collection hint " << type << dendl;
        }
	continue;
      }
      break;

    case Transaction::OP_COLL_SETATTR:
      r = -EOPNOTSUPP;
      break;

    case Transaction::OP_COLL_RMATTR:
      r = -EOPNOTSUPP;
      break;

    case Transaction::OP_COLL_RENAME:
      ceph_abort_msg("not implemented");
      break;
    }
    // 集合操作失败直接进入异常路径，不使用对象级缺失容忍规则。
    if (r < 0) {
      derr << __func__ << " error " << cpp_strerror(r)
           << " not handled on operation " << op->op
           << " (op " << pos << ", counting from 0)" << dendl;
      _dump_transaction<0>(cct, t);
      if (!g_conf().get_val<bool>("objectstore_debug_throw_on_failed_txc")) {
	ceph_abort_msg("unexpected error");
      } else {
	txc->osr->undo_queue(txc);
	delete txc;
	throw r;
      }
    }

    // these operations implicity create the object
    // 只有允许隐式创建的操作才可为缺失对象准备节点。
    bool create = false;
    if (op->op == Transaction::OP_TOUCH ||
        op->op == Transaction::OP_TOUCH_TEMP ||
	op->op == Transaction::OP_CREATE ||
	op->op == Transaction::OP_WRITE ||
	op->op == Transaction::OP_ZERO) {
      create = true;
    }

    // object operations
    // 在集合写锁内查找并修改节点，避免并发读取看到本条操作的中间映射。
    std::unique_lock l(c->lock);
    OnodeRef &o = ovec[op->oid];
    if (!o) {
      ghobject_t oid = i.get_oid(op->oid);
      // 首次访问才查缓存或数据库，显式创建另行传入创建标志。
      o = c->get_onode(oid, create, op->op == Transaction::OP_CREATE);
    }
    // 缺失且不允许创建时交给统一错误判定，不能解引用空节点。
    if (!create && (!o || !o->exists)) {
      dout(10) << __func__ << " op " << op->op << " got ENOENT on "
	       << i.get_oid(op->oid) << dendl;
      r = -ENOENT;
      goto endop;
    }

    switch (op->op) {
    case Transaction::OP_CREATE:
    case Transaction::OP_TOUCH:
    case Transaction::OP_TOUCH_TEMP:
      // 只建立对象身份并登记主记录，无需生成数据写入。
      r = _touch(txc, c, o);
      break;

    case Transaction::OP_WRITE:
      {
        // 偏移和长度以对象逻辑字节为单位，缓存建议取自整个输入事务。
        uint64_t off = op->off;
        uint64_t len = op->len;
	uint32_t fadvise_flags = i.get_fadvise_flags();
        bufferlist bl;
        // 取出本条写负载后交给写路径选择布局和提交方式。
        i.decode_bl(bl);
	// 后端若留下待发请求，整批编码完成后才由状态机统一提交。
	r = _write(txc, c, o, off, len, bl, fadvise_flags);
      }
      break;

    case Transaction::OP_ZERO:
      {
        uint64_t off = op->off;
        uint64_t len = op->len;
	// 置零允许通过移除映射形成空洞。
	r = _zero(txc, c, o, off, len);
      }
      break;

    case Transaction::OP_TRIMCACHE:
      {
        // deprecated, no-op
      }
      break;

    case Transaction::OP_TRUNCATE:
      {
        uint64_t off = op->off;
	// 截断操作把偏移字段解释为目标大小。
	r = _truncate(txc, c, o, off);
      }
      break;

    case Transaction::OP_REMOVE:
      {
	// 删除时同时处理数据映射和对象附属记录。
	r = _remove(txc, c, o);
      }
      break;

    case Transaction::OP_SETATTR:
      {
        string name = i.decode_string();
        bufferlist bl;
        i.decode_bl(bl);
	// 单属性负载依次包含名字和值，修改后随主记录编码。
	r = _setattr(txc, c, o, name, bl);
      }
      break;

    case Transaction::OP_SETATTRS:
      {
        map<string, bufferptr> aset;
        i.decode_attrset(aset);
	// 批量属性一次解码后合并到现有属性表。
	r = _setattrs(txc, c, o, aset);
      }
      break;

    case Transaction::OP_RMATTR:
      {
	string name = i.decode_string();
	// 删除指定属性时保留其余属性。
	r = _rmattr(txc, c, o, name);
      }
      break;

    case Transaction::OP_RMATTRS:
      {
	// 清空节点上的整张属性表。
	r = _rmattrs(txc, c, o);
      }
      break;

    case Transaction::OP_CLONE:
      {
	// 完整克隆允许创建目标节点，源节点必须已经存在。
	OnodeRef& no = ovec[op->dest_oid];
	if (!no) {
          const ghobject_t& noid = i.get_oid(op->dest_oid);
	  no = c->get_onode(noid, true);
	}
	r = _clone(txc, c, o, no);
      }
      break;

    case Transaction::OP_CLONERANGE:
      ceph_abort_msg("deprecated");
      break;

    case Transaction::OP_CLONERANGE2:
      {
	OnodeRef& no = ovec[op->dest_oid];
	if (!no) {
	  const ghobject_t& noid = i.get_oid(op->dest_oid);
	  no = c->get_onode(noid, true);
	}
        // 范围克隆分别使用源和目标的逻辑偏移。
        uint64_t srcoff = op->off;
        uint64_t len = op->len;
        uint64_t dstoff = op->dest_off;
	r = _clone_range(txc, c, o, no, srcoff, len, dstoff);
      }
      break;

    case Transaction::OP_COLL_ADD:
      ceph_abort_msg("not implemented");
      break;

    case Transaction::OP_COLL_REMOVE:
      ceph_abort_msg("not implemented");
      break;

    case Transaction::OP_COLL_MOVE:
      ceph_abort_msg("deprecated");
      break;

    case Transaction::OP_COLL_MOVE_RENAME:
    case Transaction::OP_TRY_RENAME:
      {
	// 重命名只接受同集合目标，目标查找不隐式创建对象。
	ceph_assert(op->cid == op->dest_cid);
	const ghobject_t& noid = i.get_oid(op->dest_oid);
	OnodeRef& no = ovec[op->dest_oid];
	if (!no) {
	  no = c->get_onode(noid, false);
	}
	r = _rename(txc, c, o, no, noid);
      }
      break;

    case Transaction::OP_OMAP_CLEAR:
      {
	// 清除对象映射表及其头部记录。
	r = _omap_clear(txc, c, o);
      }
      break;
    case Transaction::OP_OMAP_SETKEYS:
      {
	bufferlist aset_bl;
        // 保留键值集的编码形式，由写入函数逐项生成数据库键。
        i.decode_attrset_bl(&aset_bl);
	r = _omap_setkeys(txc, c, o, aset_bl);
      }
      break;
    case Transaction::OP_OMAP_RMKEYS:
      {
	bufferlist keys_bl;
        i.decode_keyset_bl(&keys_bl);
	// 按给定键集合删除，保留未列出的条目。
	r = _omap_rmkeys(txc, c, o, keys_bl);
      }
      break;
    case Transaction::OP_OMAP_RMKEYRANGE:
      {
        string first, last;
        first = i.decode_string();
        last = i.decode_string();
	// 范围删除使用首键包含、尾键排除的边界。
	r = _omap_rmkey_range(txc, c, o, first, last);
      }
      break;
    case Transaction::OP_OMAP_SETHEADER:
      {
        bufferlist bl;
        i.decode_bl(bl);
	// 头部使用独立数据库键，与普通条目分开更新。
	r = _omap_setheader(txc, c, o, bl);
      }
      break;

    case Transaction::OP_SETALLOCHINT:
      {
	// 保存预期对象大小、写入粒度和访问提示，供后续写入选择布局。
	r = _set_alloc_hint(txc, c, o,
			    op->expected_object_size,
			    op->expected_write_size,
			    op->hint);
      }
      break;

    default:
      derr << __func__ << " bad op " << op->op << dendl;
      ceph_abort();
    }

  endop:
    if (r < 0) {
      bool ok = false;

      // 删除缺失对象等操作可以继续，克隆和列出的属性操作则依赖已有对象。
      if (r == -ENOENT && !(op->op == Transaction::OP_CLONERANGE ||
			    op->op == Transaction::OP_CLONE ||
			    op->op == Transaction::OP_CLONERANGE2 ||
			    op->op == Transaction::OP_COLL_ADD ||
			    op->op == Transaction::OP_SETATTR ||
			    op->op == Transaction::OP_SETATTRS ||
			    op->op == Transaction::OP_RMATTR ||
			    op->op == Transaction::OP_OMAP_SETKEYS ||
			    op->op == Transaction::OP_OMAP_RMKEYS ||
			    op->op == Transaction::OP_OMAP_RMKEYRANGE ||
			    op->op == Transaction::OP_OMAP_SETHEADER))
	// -ENOENT is usually okay
	ok = true;
      // 缺少指定属性允许继续执行后面的操作。
      if (r == -ENODATA)
	ok = true;

      // 只有明确容忍的错误能跳过，其他错误不会作为普通排队结果返回。
      if (!ok) {
	const char *msg = "unexpected error code";

	if (r == -ENOENT && (op->op == Transaction::OP_CLONERANGE ||
			     op->op == Transaction::OP_CLONE ||
			     op->op == Transaction::OP_CLONERANGE2))
	  msg = "ENOENT on clone suggests osd bug";

	// 空间不足不会在此重新分配或转成成功，仍进入未处理错误路径。
	if (r == -ENOSPC)
	  // For now, if we hit _any_ ENOSPC, crash, before we do any damage
	  // by partially applying transactions.
	  msg = "ENOSPC from bluestore, misconfigured cluster";

	if (r == -ENOTEMPTY) {
	  msg = "ENOTEMPTY suggests garbage data in osd data dir";
	}

        derr << __func__ << " error " << cpp_strerror(r)
             << " not handled on operation " << op->op
             << " (op " << pos << ", counting from 0)"
             << dendl;
        derr << msg << dendl;
        _dump_transaction<0>(cct, t);
	// 常规路径遇到未处理错误会中止，调试抛错路径先撤销排队再销毁上下文。
	if (!g_conf().get_val<bool>("objectstore_debug_throw_on_failed_txc")) {
	  ceph_abort_msg("unexpected error");
	} else {
	  txc->osr->undo_queue(txc);
	  delete txc;
	  throw r;
	}
      }
    }
  }
}



// -----------------
// write operations

// 确保对象有内部编号，即使没有数据也将主记录纳入事务。
int BlueStore::_touch(TransContext *txc,
		      CollectionRef& c,
		      OnodeRef& o)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid << dendl;
  int r = 0;
  auto start = mono_clock::now();
  _assign_nid(txc, o);
  txc->write_onode(o);
  logger->tinc_with_max(l_bluestore_touch_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << o->oid << " = " << r << dendl;
  return r;
}

// 将写入首尾补到指定块边界，同时把起始偏移回退到对齐位置。
void BlueStore::_pad_zeros(
  bufferlist *bl, uint64_t *offset,
  uint64_t chunk_size)
{
  auto length = bl->length();
  dout(30) << __func__ << " 0x" << std::hex << *offset << "~" << length
	   << " chunk_size 0x" << chunk_size << std::dec << dendl;
  dout(40) << "before:\n";
  bl->hexdump(*_dout);
  *_dout << dendl;
  // front
  size_t front_pad = *offset % chunk_size;
  size_t back_pad = 0;
  size_t pad_count = 0;
  // 首块缺前缀时分配整块，在零前缀之后复制有效数据。
  if (front_pad) {
    size_t front_copy = std::min<uint64_t>(chunk_size - front_pad, length);
    bufferptr z = ceph::buffer::create_small_page_aligned(chunk_size);
    z.zero(0, front_pad, false);
    pad_count += front_pad;
    bl->begin().copy(front_copy, z.c_str() + front_pad);
    // 数据全部落在首块内时顺带补齐尾部，后面无需再补。
    if (front_copy + front_pad < chunk_size) {
      back_pad = chunk_size - (length + front_pad);
      z.zero(front_pad + length, back_pad, false);
      pad_count += back_pad;
    }
    bufferlist old, t;
    // 只重建首块，其余数据沿用原缓冲切片。
    old.swap(*bl);
    t.substr_of(old, front_copy, length - front_copy);
    bl->append(z);
    bl->claim_append(t);
    // 偏移和长度一起调整，保证原始字节仍位于同一逻辑位置。
    *offset -= front_pad;
    length += pad_count;
  }

  // back
  uint64_t end = *offset + length;
  unsigned back_copy = end % chunk_size;
  // 末块未满时复制有效尾部并补零，不改动中间完整块。
  if (back_copy) {
    ceph_assert(back_pad == 0);
    back_pad = chunk_size - back_copy;
    ceph_assert(back_copy <= length);
    bufferptr tail(chunk_size);
    bl->begin(length - back_copy).copy(back_copy, tail.c_str());
    tail.zero(back_copy, back_pad, false);
    bufferlist old;
    old.swap(*bl);
    bl->substr_of(old, 0, length - back_copy);
    bl->append(tail);
    length += back_pad;
    pad_count += back_pad;
  }
  dout(20) << __func__ << " pad 0x" << std::hex << front_pad << " + 0x"
	   << back_pad << " on front/back, now 0x" << *offset << "~"
	   << length << std::dec << dendl;
  dout(40) << "after:\n";
  bl->hexdump(*_dout);
  *_dout << dendl;
  if (pad_count)
    logger->inc(l_bluestore_write_pad_bytes, pad_count);
  // 校验补齐后的字节数与重新计算的长度一致。
  ceph_assert(bl->length() == length);
}

// 为不足一个分配单元的片段选择复用、单独分配或保留空洞。
void BlueStore::_do_write_small(
    TransContext *txc,
    CollectionRef &c,
    OnodeRef& o,
    uint64_t offset, uint64_t length,
    bufferlist::iterator& blp,
    WriteContext *wctx)
{
  dout(10) << __func__ << " 0x" << std::hex << offset << "~" << length
	   << std::dec << dendl;
  ceph_assert(length < min_alloc_size);

  logger->inc(l_bluestore_write_small);
  logger->inc(l_bluestore_write_small_bytes, length);

  bufferlist bl;
  // 从共享迭代器消费本段，后续中段和尾段从新位置继续。
  blp.copy(length, bl);

  uint32_t alloc_len = min_alloc_size;

  auto max_bsize = std::max(wctx->target_blob_size, min_alloc_size);
  // 左侧搜索范围在对象零偏移截断，避免无符号减法回绕。
  auto min_off = offset >= max_bsize ? offset - max_bsize : 0;

  // search suitable extent in both forward and reverse direction in
  // [offset - target_max_blob_size, offset + target_max_blob_size] range
  // then check if blob can be reused via can_reuse_blob func or apply
  // direct/deferred write (the latter for extents including or higher
  // than 'offset' only).
  // 先载入相邻映射，复用候选可能从本次覆盖区之前开始。
  o->extent_map.fault_range(db, min_off, offset + max_bsize - min_off);

  // 整对象覆盖跳过旧块复用搜索，其他写入先尝试就地安排。
  if (!wctx->full_write) {
    alloc_len = _do_write_small_with_maybe_blob_reuse(txc,
      c, o, offset, length, bl, wctx);
  }
  // 非零返回值表示仍需为本段安排新空间。
  if (alloc_len) {
    // we still need new blob allocation
    uint64_t b_off = p2phase<uint64_t>(offset, alloc_len);
    uint64_t b_off0 = b_off;
    // 先撤掉旧映射并保留释放信息，全零写跳过分配时也能形成空洞。
    o->extent_map.punch_hole(c, offset, length, &wctx->old_extents);

    // Zero detection -- small block
    // 只有启用全零识别且内容全零时才省略新写入。
    if (!cct->_conf->bluestore_zero_block_detection || !bl.is_zero()) {
      // new blob.
      BlobRef b = c->new_blob();
      // 对齐设备块时单独保留原始块内偏移，映射只覆盖用户字节。
      _pad_zeros(&bl, &b_off0, block_size);
      // 登记待分配写，分配粒度较大时还需标记未使用区域。
      wctx->write(offset, b, alloc_len, b_off0, bl, b_off, length,
	  min_alloc_size != block_size, // use 'unused' bitmap when alloc granularity
					// doesn't match disk one only
	  true);
    } else { // if (bl.is_zero())
      dout(20) << __func__ << " skip small zero block " << std::hex
	<< " (0x" << b_off0 << "~" << bl.length() << ")"
	<< " (0x" << b_off << "~" << length << ")"
	<< std::dec << dendl;
      logger->inc(l_bluestore_write_small_skipped);
      logger->inc(l_bluestore_write_small_skipped_bytes, length);
    }
  }
}

// 在邻近映射中寻找可复用块，返回零表示本段已安排完毕。
uint32_t BlueStore::_do_write_small_with_maybe_blob_reuse(
      TransContext* txc,
      CollectionRef& c,
      OnodeRef& o,
      uint64_t offset, uint64_t length,
      bufferlist& bl,
      WriteContext* wctx)
{
  uint32_t alloc_len = min_alloc_size;
  // 以分配单元起点检查复用冲突，逻辑写入本身可以不对齐。
  auto offset0 = p2align<uint64_t>(offset, alloc_len);

  auto max_bsize = std::max(wctx->target_blob_size, min_alloc_size);
  auto min_off = offset >= max_bsize ? offset - max_bsize : 0;

  uint64_t end_offs = offset + length;

  // Look for an existing mutable blob we can use.
  auto begin = o->extent_map.extent_map.begin();
  auto end = o->extent_map.extent_map.end();
  auto ep = o->extent_map.seek_lextent(offset);
  // 前一映射虽在左侧结束，其底层块仍可能延伸至当前偏移。
  if (ep != begin) {
    --ep;
    if (ep->blob_end() <= offset) {
      ++ep;
    }
  }
  auto prev_ep = end;
  if (ep != begin) {
    prev_ep = ep;
    --prev_ep;
  }

  // 按底层块去重统计搜索密度，避免同一块的多个映射重复计数。
  boost::container::flat_set<const bluestore_blob_t*> inspected_blobs;
  // We don't want to have more blobs than min alloc units fit
  // into 2 max blobs
  size_t blob_threshold = max_blob_size / min_alloc_size * 2 + 1;
  bool above_blob_threshold = false;

  inspected_blobs.reserve(blob_threshold);

  uint64_t max_off = 0;
  auto start_ep = ep;
  auto end_ep = ep; // exclusively
  bool any_change;
  // 从写入位置向两侧交替推进，两个方向都无法前进时退出。
  do {
    any_change = false;

    // 只检查目标块大小限定的右侧窗口。
    if (ep != end && ep->logical_offset < offset + max_bsize) {
      BlobRef b = ep->blob;
      if (!above_blob_threshold) {
	inspected_blobs.insert(&b->get_blob());
	above_blob_threshold = inspected_blobs.size() >= blob_threshold;
      }
      max_off = ep->logical_end();
      auto bstart = ep->blob_start();

      dout(20) << __func__ << " considering " << *b
	       << " bstart 0x" << std::hex << bstart << std::dec << dendl;
      // 排除起点太靠后、不可修改或逻辑与块内对齐位置不一致的候选。
      if (bstart >= end_offs) {
	dout(20) << __func__ << " ignoring distant " << *b << dendl;
      } else if (!b->get_blob().is_mutable()) {
	dout(20) << __func__ << " ignoring immutable " << *b << dendl;
      } else if (ep->logical_offset % min_alloc_size !=
		  ep->blob_offset % min_alloc_size) {
	dout(20) << __func__ << " ignoring offset-skewed " << *b << dendl;
      } else {
	// 复用写必须满足现有块的设备和校验粒度。
	uint64_t chunk_size = b->get_blob().get_chunk_size(block_size);
	// can we pad our head/tail out with zeros?
	uint64_t head_pad, tail_pad;
	head_pad = p2phase(offset, chunk_size);
	tail_pad = p2nphase(end_offs, chunk_size);
	// 补齐范围可能跨映射分片，先载入再判断能否用零填充。
	if (head_pad || tail_pad) {
	  o->extent_map.fault_range(db, offset - head_pad,
				    end_offs - offset + head_pad + tail_pad);
	}
	// 前缀存在有效映射时禁止补零，后面需要保留旧字节。
	if (head_pad &&
	    o->extent_map.has_any_lextents(offset - head_pad, head_pad)) {
	  head_pad = 0;
	}
	// 尾部同样只能用空洞补齐，不能破坏相邻映射。
	if (tail_pad && o->extent_map.has_any_lextents(end_offs, tail_pad)) {
	  tail_pad = 0;
	}

	uint64_t b_off = offset - head_pad - bstart;
	uint64_t b_len = length + head_pad + tail_pad;

        // direct write into unused blocks of an existing mutable blob?
        // 对齐范围已分配且从未使用时，可直接利用现有空间。
        if ((b_off % chunk_size == 0 && b_len % chunk_size == 0) &&
            b->get_blob().get_ondisk_capacity() >= b_off + b_len &&
            b->get_blob().is_unused(b_off, b_len) &&
            b->get_blob().is_allocated(b_off, b_len)) {
          // 先缓存原请求，再给设备数据补齐前后空洞。
          _buffer_cache_write(txc, o, offset, bl,
                              wctx->buffered ? 0 : Buffer::FLAG_NOCACHE);
          _apply_padding(head_pad, tail_pad, bl);

          dout(20) << __func__ << "  write to unused 0x" << std::hex << b_off
                   << "~" << b_len << " pad 0x" << head_pad << " + 0x"
                   << tail_pad << std::dec << " of mutable " << *b << dendl;

          if (!g_conf()->bluestore_debug_omit_block_device_write) {
            // 按补齐后的长度选择延迟记录或直接设备写。
            if (b_len < prefer_deferred_size) {
              dout(20) << __func__ << " deferring small 0x" << std::hex
                       << b_len << std::dec << " unused write via deferred" << dendl;
              bluestore_deferred_op_t *op = _get_deferred_op(txc, bl.length());
              op->op = bluestore_deferred_op_t::OP_WRITE;
              // 将块内范围展开成按数据顺序排列的物理区间。
              b->get_blob().map(
                b_off, b_len,
                [&](uint64_t offset, uint64_t length) {
                  op->extents.emplace_back(bluestore_pextent_t(offset, length));
                  return 0;
                });
              // 日志保存已经补齐的数据，长度须与前面展开的物理区间对应。
              op->data = bl;
            } else {
              // 按物理边界切分数据，每段沿用本次写入的缓冲策略。
              b->get_blob().map_bl(
                b_off, bl,
                [&](uint64_t offset, bufferlist& t) {
                  // KernelDevice 在缓冲写时走同步路径，此调用不一定增加待发请求。
                  bdev->aio_write(offset, t, &txc->ioc, wctx->buffered);
              });
            }
          }
          // 按实际写入的完整块更新校验值。
          b->dirty_blob().calc_csum(b_off, bl);
          dout(20) << __func__ << "  lex old " << *ep << dendl;
          // 逻辑映射跳过补齐前缀，只把用户请求长度计入已存数据。
          Extent *le = o->extent_map.set_lextent(c, offset, b_off + head_pad, length,
						 b,
						 &wctx->old_extents);
	  b->dirty_blob().mark_used(le->blob_offset, le->length);

	  txc->statfs_delta.stored() += le->length;
	  dout(20) << __func__ << "  lex " << *le << dendl;
	  logger->inc(l_bluestore_write_small_unused);
	  return 0;
	}
	// read some data to fill out the chunk?
	// 未能直接复用时计算读改写所需保留的两侧字节。
	uint64_t head_read = p2phase(b_off, chunk_size);
	uint64_t tail_read = p2nphase(b_off + b_len, chunk_size);
	// 仅在容量足够且额外读取小于一个分配单元时扩大写入范围。
	if ((head_read || tail_read) &&
	    (b->get_blob().get_ondisk_capacity() >= b_off + b_len + tail_read) &&
	    head_read + tail_read < min_alloc_size) {
	  b_off -= head_read;
	  b_len += head_read + tail_read;

	} else {
	  head_read = tail_read = 0;
	}

	// chunk-aligned deferred overwrite?
	// 只有对齐后的整段已有物理分配才可走覆盖路径。
	if (b->get_blob().get_ondisk_capacity() >= b_off + b_len &&
	    b_off % chunk_size == 0 &&
	    b_len % chunk_size == 0 &&
	    b->get_blob().is_allocated(b_off, b_len)) {

	  _apply_padding(head_pad, tail_pad, bl);

	  dout(20) << __func__ << "  reading head 0x" << std::hex << head_read
		   << " and tail 0x" << tail_read << std::dec << dendl;
	  // 读回首部旧数据，短读部分按零补齐到校验边界。
	  if (head_read) {
	    bufferlist head_bl;
	    int r = _do_read(c.get(), o, offset - head_pad - head_read, head_read,
			     head_bl, 0);
	    ceph_assert(r >= 0 && r <= (int)head_read);
	    size_t zlen = head_read - r;
	    if (zlen) {
	      head_bl.append_zero(zlen);
	      logger->inc(l_bluestore_write_pad_bytes, zlen);
	    }
	    head_bl.claim_append(bl);
	    bl.swap(head_bl);
	    logger->inc(l_bluestore_write_penalty_read_ops);
	  }
	  // 尾部从用户数据和补零之后读取，再拼回完整块。
	  if (tail_read) {
	    bufferlist tail_bl;
	    int r = _do_read(c.get(), o, offset + length + tail_pad, tail_read,
			     tail_bl, 0);
	    ceph_assert(r >= 0 && r <= (int)tail_read);
	    size_t zlen = tail_read - r;
	    if (zlen) {
	      tail_bl.append_zero(zlen);
	      logger->inc(l_bluestore_write_pad_bytes, zlen);
	    }
	    bl.claim_append(tail_bl);
	    logger->inc(l_bluestore_write_penalty_read_ops);
	  }
          logger->inc(l_bluestore_write_small_pre_read);

          // 缓存读改写的完整结果，后续读无需等待设备覆盖完成。
          _buffer_cache_write(txc, o, offset - head_read - head_pad, bl,
                              wctx->buffered ? 0 : Buffer::FLAG_NOCACHE);

          b->dirty_blob().calc_csum(b_off, bl);

          if (!g_conf()->bluestore_debug_omit_block_device_write) {
            // 已有数据的原位覆盖要先记延迟日志，避免新元数据提交前破坏旧内容。
            bluestore_deferred_op_t *op = _get_deferred_op(txc, bl.length());
            op->op = bluestore_deferred_op_t::OP_WRITE;
            int r = b->get_blob().map(
              b_off, b_len,
              [&](uint64_t offset, uint64_t length) {
                op->extents.emplace_back(bluestore_pextent_t(offset, length));
                return 0;
              });
            ceph_assert(r == 0);
            // 把完整块交给日志保存，不能只保留本次修改的字节。
            op->data = std::move(bl);
            dout(20) << __func__ << "  deferred write 0x" << std::hex << b_off
                     << "~" << b_len << std::dec << " of mutable " << *b << " at "
                     << op->extents << dendl;
          }

          // 仅替换用户区间的映射，两侧读回数据仍沿用原映射。
          Extent *le = o->extent_map.set_lextent(c, offset, offset - bstart, length,
						 b, &wctx->old_extents);
          b->dirty_blob().mark_used(le->blob_offset, le->length);
          txc->statfs_delta.stored() += le->length;
          dout(20) << __func__ << "  lex " << *le << dendl;
          return 0;
        }
        // try to reuse blob if we can
        // 不能直接覆盖时再检查能否在原块内安排新的分配单元。
        if (b->can_reuse_blob(min_alloc_size,
			      max_bsize,
			      offset0 - bstart,
			      &alloc_len)) {
	  ceph_assert(alloc_len == min_alloc_size); // expecting data always
                                                    // fit into reused blob
	  // Need to check for pending writes desiring to
	  // reuse the same pextent. The rationale is that during GC two chunks
	  // from garbage blobs(compressed?) can share logical space within the same
	  // AU. That's in turn might be caused by unaligned len in clone_range2.
	  // Hence the second write will fail in an attempt to reuse blob at
	  // do_alloc_write().
	  // 排除同一写上下文中已占用相同分配单元的计划。
	  if (!wctx->has_conflict(b,
				  offset0,
				  offset0 + alloc_len, 
				  min_alloc_size)) {

	    // we can't reuse pad_head/pad_tail since they might be truncated 
	    // due to existent extents
	    uint64_t b_off = offset - bstart;
	    uint64_t b_off0 = b_off;
	    // 移除旧逻辑范围，把可能释放的物理区间留待统一结算。
	    o->extent_map.punch_hole(c, offset, length, &wctx->old_extents);

	    // Zero detection -- small block
	    if (!cct->_conf->bluestore_zero_block_detection || !bl.is_zero()) {
	      // 按复用块既有校验粒度补齐，不能另选新粒度。
	      _pad_zeros(&bl, &b_off0, chunk_size);

	      dout(20) << __func__ << " reuse blob " << *b << std::hex
		       << " (0x" << b_off0 << "~" << bl.length() << ")"
		       << " (0x" << b_off << "~" << length << ")"
		       << std::dec << dendl;

	      // 复用现有块结构，物理空间稍后统一分配。
	      wctx->write(offset, b, alloc_len, b_off0, bl, b_off, length,
		  false, false);
	      logger->inc(l_bluestore_write_small_unused);
	    } else { // if (bl.is_zero())
	      dout(20) << __func__ << " skip small zero block " << std::hex
                << " (0x" << b_off0 << "~" << bl.length() << ")"
                << " (0x" << b_off << "~" << length << ")"
                << std::dec << dendl;
	      logger->inc(l_bluestore_write_small_skipped);
	      logger->inc(l_bluestore_write_small_skipped_bytes, length);
	    }
	    return 0;
	  }
	}
      }
      ++ep;
      end_ep = ep;
      any_change = true;
    } // if (ep != end && ep->logical_offset < offset + max_bsize)

    // check extent for reuse in reverse order
    // 向左查找起点较早但仍可承载本次分配的块。
    if (prev_ep != end && prev_ep->logical_offset >= min_off) {
      BlobRef b = prev_ep->blob;
      if (!above_blob_threshold) {
	inspected_blobs.insert(&b->get_blob());
	above_blob_threshold = inspected_blobs.size() >= blob_threshold;
      }
      start_ep = prev_ep;
      auto bstart = prev_ep->blob_start();
      dout(20) << __func__ << " considering " << *b
	       << " bstart 0x" << std::hex << bstart << std::dec << dendl;
      if (b->can_reuse_blob(min_alloc_size,
			    max_bsize,
                            offset0 - bstart,
                            &alloc_len)) {
	ceph_assert(alloc_len == min_alloc_size); // expecting data always
						  // fit into reused blob
	// Need to check for pending writes desiring to
	// reuse the same pextent. The rationale is that during GC two chunks
	// from garbage blobs(compressed?) can share logical space within the same
	// AU. That's in turn might be caused by unaligned len in clone_range2.
	// Hence the second write will fail in an attempt to reuse blob at
	// do_alloc_write().
	// 左侧候选也要与前面已经排定的写入检查分配冲突。
	if (!wctx->has_conflict(b,
				offset0,
				offset0 + alloc_len, 
				min_alloc_size)) {

	  uint64_t b_off = offset - bstart;
	  uint64_t b_off0 = b_off;
	  // 只撤销本次覆盖的映射，保留相邻数据。
	  o->extent_map.punch_hole(c, offset, length, &wctx->old_extents);

	  // Zero detection -- small block
	  if (!cct->_conf->bluestore_zero_block_detection || !bl.is_zero()) {
	    uint64_t chunk_size = b->get_blob().get_chunk_size(block_size);
	    _pad_zeros(&bl, &b_off0, chunk_size);

	    dout(20) << __func__ << " reuse blob " << *b << std::hex
	      << " (0x" << b_off0 << "~" << bl.length() << ")"
	      << " (0x" << b_off << "~" << length << ")"
	      << std::dec << dendl;

	    // 记录相对于左侧块起点的偏移以及补齐前的逻辑长度。
	    wctx->write(offset, b, alloc_len, b_off0, bl, b_off, length,
		false, false);
	    logger->inc(l_bluestore_write_small_unused);
	  } else { // if (bl.is_zero())
	    dout(20) << __func__ << " skip small zero block " << std::hex
	      << " (0x" << b_off0 << "~" << bl.length() << ")"
	      << " (0x" << b_off << "~" << length << ")"
	      << std::dec << dendl;
	    logger->inc(l_bluestore_write_small_skipped);
	    logger->inc(l_bluestore_write_small_skipped_bytes, length);
	  }

	  return 0;
	}
      } 
      // 到达首项后用尾迭代器标记左侧已耗尽。
      if (prev_ep != begin) {
	--prev_ep;
	any_change = true;
      } else {
	prev_ep = end; // to avoid useless first extent re-check
      }
    } // if (prev_ep != end && prev_ep->logical_offset >= min_off) 
  } while (any_change);

  // 窗口内独立块过多时把碎片区并入后续回收范围。
  if (above_blob_threshold) {
    dout(10) << __func__ << " request GC, blobs >= " << inspected_blobs.size()
            << " " << std::hex << min_off << "~" << max_off << std::dec
	    << dendl;
    ceph_assert(start_ep != end_ep);
    for (auto ep = start_ep; ep != end_ep; ++ep) {
      dout(20) << __func__ << " inserting for GC "
              << std::hex << ep->logical_offset << "~" << ep->length
	      << std::dec << dendl;

      wctx->extents_to_gc.union_insert(ep->logical_offset, ep->length);
    }
    // insert newly written extent to GC
    // 将新写区域也纳入整理，避免只回收周边旧映射。
    wctx->extents_to_gc.union_insert(offset, length);
      dout(20) << __func__ << " inserting (last) for GC "
              << std::hex << offset << "~" << length
	      << std::dec << dendl;
  }
  // 没有可用候选时让调用者按分配单元新建块。
  return alloc_len;
}

// 将大块写入中可原位更新的片段拼成完整校验块并登记延迟日志。
void BlueStore::_do_write_big_apply_deferred(
    TransContext* txc,
    CollectionRef& c,
    OnodeRef& o,
    BigDeferredWriteContext& dctx,
    bufferlist::iterator& blp,
    WriteContext* wctx)
{
  bufferlist bl;
  dout(20) << __func__ << "  reading head 0x" << std::hex << dctx.head_read
    << " and tail 0x" << dctx.tail_read << std::dec << dendl;
  // 保留首个校验块中写入起点之前的旧字节。
  if (dctx.head_read) {
    int r = _do_read(c.get(), o,
      dctx.off - dctx.head_read,
      dctx.head_read,
      bl,
      0);
    ceph_assert(r >= 0 && r <= (int)dctx.head_read);
    size_t zlen = dctx.head_read - r;
    if (zlen) {
      bl.append_zero(zlen);
      logger->inc(l_bluestore_write_pad_bytes, zlen);
    }
    logger->inc(l_bluestore_write_penalty_read_ops);
  }
  // 每个候选只消耗自己覆盖的输入，余量留给下一候选。
  blp.copy(dctx.used, bl);

  // 末块未全覆盖时读回后缀，短读部分按零补足。
  if (dctx.tail_read) {
    bufferlist tail_bl;
    int r = _do_read(c.get(), o,
      dctx.off + dctx.used, dctx.tail_read,
      tail_bl, 0);
    ceph_assert(r >= 0 && r <= (int)dctx.tail_read);
    size_t zlen = dctx.tail_read - r;
    if (zlen) {
      tail_bl.append_zero(zlen);
      logger->inc(l_bluestore_write_pad_bytes, zlen);
    }
    bl.claim_append(tail_bl);
    logger->inc(l_bluestore_write_penalty_read_ops);
  }
  auto& b0 = dctx.blob_ref;
  // 缓存和校验覆盖整个读改写范围。
  _buffer_cache_write(txc, o, dctx.off - dctx.head_read, bl,
    wctx->buffered ? 0 : Buffer::FLAG_NOCACHE);

  b0->dirty_blob().calc_csum(dctx.b_off, bl);

  // 映射变更只覆盖本次消费的用户数据。
  Extent* le = o->extent_map.set_lextent(c, dctx.off,
    dctx.off - dctx.blob_start, dctx.used, b0, &wctx->old_extents);

  // in fact this is a no-op for big writes but left here to maintain
  // uniformity and avoid missing after some refactor.
  b0->dirty_blob().mark_used(le->blob_offset, le->length);
  txc->statfs_delta.stored() += le->length;

  if (!g_conf()->bluestore_debug_omit_block_device_write) {
    // 将预先确认的物理区间与拼好的数据一起移入延迟记录。
    bluestore_deferred_op_t* op = _get_deferred_op(txc, bl.length());
    op->op = bluestore_deferred_op_t::OP_WRITE;
    op->extents.swap(dctx.res_extents);
    op->data = std::move(bl);
  }
}

// 按目标块大小拆分对齐中段，逐段尝试延迟覆盖或重新分配。
void BlueStore::_do_write_big(
    TransContext *txc,
    CollectionRef &c,
    OnodeRef& o,
    uint64_t offset, uint64_t length,
    bufferlist::iterator& blp,
    WriteContext *wctx)
{
  dout(10) << __func__ << " 0x" << std::hex << offset << "~" << length
	   << " target_blob_size 0x" << wctx->target_blob_size << std::dec
	   << " compress " << (int)wctx->compress
	   << dendl;
  logger->inc(l_bluestore_write_big);
  logger->inc(l_bluestore_write_big_bytes, length);
  auto max_bsize = std::max(wctx->target_blob_size, min_alloc_size);
  // 本轮循环沿用同一阈值，避免两段候选按不同配置判断。
  uint64_t prefer_deferred_size_snapshot = prefer_deferred_size.load();
  while (length > 0) {
    bool new_blob = false;
    BlobRef b;
    uint32_t b_off = 0;
    uint32_t l = 0;

    //attempting to reuse existing blob
    // 压缩写和整对象覆盖跳过旧块搜索。
    if (!wctx->compress && !wctx->full_write) {
      // enforce target blob alignment with max_bsize
      // 首段止于目标块边界，且不得越过剩余请求末尾。
      l = max_bsize - p2phase(offset, max_bsize);
      l = std::min(uint64_t(l), length);

      auto end = o->extent_map.extent_map.end();

      dout(20) << __func__ << " may be defer: 0x" << std::hex
	       << offset << "~" << l
               << std::dec << dendl;

      // 至多尝试两个延迟片段，超过两倍阈值就走重新分配路径。
      if (prefer_deferred_size_snapshot &&
          l <= prefer_deferred_size_snapshot * 2) {
        // Single write that spans two adjusted existing blobs can result
        // in up to two deferred blocks of 'prefer_deferred_size'
        // So we're trying to minimize the amount of resulting blobs
        // and preserve 2 blobs rather than inserting one more in between
        // E.g. write 0x10000~20000 over existing blobs
        // (0x0~20000 and 0x20000~20000) is better (from subsequent reading
        // performance point of view) to result in two deferred writes to
        // existing blobs than having 3 blobs: 0x0~10000, 0x10000~20000, 0x30000~10000

        // look for an existing mutable blob we can write into
        auto ep = o->extent_map.seek_lextent(offset);
        auto ep_next = end;
        BigDeferredWriteContext head_info, tail_info;

        // 先计算首个候选能覆盖多少字节，再判断是否需要第二段。
        bool will_defer = ep != end ?
          head_info.can_defer(ep,
            prefer_deferred_size_snapshot,
            block_size,
            offset,
            l) :
          false;
        auto offset_next = offset + head_info.used;
        auto remaining = l - head_info.used;
        // 首段无法覆盖全部时，必须验证余量可由下一个候选完整承接。
        if (will_defer && remaining) {
          will_defer = false;
          if (remaining <= prefer_deferred_size_snapshot) {
            ep_next = o->extent_map.seek_lextent(offset_next);
            // check if we can defer remaining totally
            will_defer = ep_next == end ?
              false :
              tail_info.can_defer(ep_next,
                prefer_deferred_size_snapshot,
                block_size,
                offset_next,
                remaining);
            // 第二段仍有缺口就放弃本次组合。
            will_defer = will_defer && remaining == tail_info.used;
          }
        }
        if (will_defer) {
          dout(20) << __func__ << " " << *(head_info.blob_ref)
            << " deferring big " << std::hex
            << " (0x" << head_info.b_off << "~" << head_info.blob_aligned_len() << ")"
            << std::dec << " write via deferred"
            << dendl;
          if (remaining) {
            dout(20) << __func__ << " " << *(tail_info.blob_ref)
              << " deferring big " << std::hex
              << " (0x" << tail_info.b_off << "~" << tail_info.blob_aligned_len() << ")"
              << std::dec << " write via deferred"
              << dendl;
          }

          // 先落实首段映射，有余量时还要落实尾段映射。
          will_defer = head_info.apply_defer();
          if (!will_defer) {
            dout(20) << __func__
              << " deferring big fell back, head isn't continuous"
              << dendl;
          } else if (remaining) {
            will_defer = tail_info.apply_defer();
            if (!will_defer) {
              dout(20) << __func__
                << " deferring big fell back, tail isn't continuous"
                << dendl;
            }
          }
        }
        // 所有候选均成功后才消费输入，失败仍可按完整长度重新安排。
        if (will_defer) {
          _do_write_big_apply_deferred(txc, c, o, head_info, blp, wctx);
          if (remaining) {
            _do_write_big_apply_deferred(txc, c, o, tail_info,
              blp, wctx);
          }
	  dout(20) << __func__ << " defer big: 0x" << std::hex
		   << offset << "~" << l
		   << std::dec << dendl;
          // 两段合计推进本轮长度，跳过后面的新空间分配。
          offset += l;
          length -= l;
          logger->inc(l_bluestore_write_big_blobs, remaining ? 2 : 1);
          logger->inc(l_bluestore_write_big_deferred, remaining ? 2 : 1);
          continue;
        }
      }
      dout(20) << __func__ << " lookup for blocks to reuse..." << dendl;

      // 延迟覆盖不可行时先移除旧映射，再寻找可复用的相邻块。
      o->extent_map.punch_hole(c, offset, l, &wctx->old_extents);

      // seek again as punch_hole could invalidate ep
      auto ep = o->extent_map.seek_lextent(offset);
      auto begin = o->extent_map.extent_map.begin();
      auto prev_ep = end;
      if (ep != begin) {
        prev_ep = ep;
        --prev_ep;
      }

      auto min_off = offset >= max_bsize ? offset - max_bsize : 0;
      // search suitable extent in both forward and reverse direction in
      // [offset - target_max_blob_size, offset + target_max_blob_size] range
      // then check if blob can be reused via can_reuse_blob func.
      bool any_change;
      do {
	any_change = false;
	// 优先检查右侧映射对应的底层块能否容纳当前偏移。
	if (ep != end && ep->logical_offset < offset + max_bsize) {
          dout(20) << __func__ << " considering " << *ep
                   << " bstart 0x" << std::hex << ep->blob_start() << std::dec << dendl;

          if (offset >= ep->blob_start() &&
              ep->blob->can_reuse_blob(min_alloc_size, max_bsize,
	                               offset - ep->blob_start(),
	                               &l)) {
	    b = ep->blob;
            b_off = offset - ep->blob_start();
            // 已找到候选就跳过本轮左侧查找。
            prev_ep = end; // to avoid check below
	    dout(20) << __func__ << " reuse blob " << *b << std::hex
		     << " (0x" << b_off << "~" << l << ")" << std::dec << dendl;
	  } else {
	    ++ep;
	    any_change = true;
	  }
	}

	// 从左侧相邻映射往前搜索，超出窗口后停止。
	if (prev_ep != end && prev_ep->logical_offset >= min_off) {
          dout(20) << __func__ << " considering rev " << *prev_ep
                   << " bstart 0x" << std::hex << prev_ep->blob_start() << std::dec << dendl;
          if (prev_ep->blob->can_reuse_blob(min_alloc_size, max_bsize,
                                    	    offset - prev_ep->blob_start(),
                                    	    &l)) {
	    b = prev_ep->blob;
	    b_off = offset - prev_ep->blob_start();
	    dout(20) << __func__ << " reuse blob " << *b << std::hex
		     << " (0x" << b_off << "~" << l << ")" << std::dec << dendl;
	  } else if (prev_ep != begin) {
	    --prev_ep;
	    any_change = true;
	  } else {
	    prev_ep = end; // to avoid useless first extent re-check
	  }
	}
      } while (b == nullptr && any_change);
    } else {
      // trying to utilize as longer chunk as permitted in case of compression.
      // 压缩或整对象写直接按最大块长分段，撤销被覆盖的映射。
      l = std::min(max_bsize, length);
      o->extent_map.punch_hole(c, offset, l, &wctx->old_extents);
    } // if (!wctx->compress)

    // 找不到可复用布局时从新块的零偏移开始写。
    if (b == nullptr) {
      b = c->new_blob();
      b_off = 0;
      new_blob = true;
    }
    bufferlist t;
    blp.copy(l, t);

    // Zero detection -- big block
    // 全零检测命中时保留空洞，否则把本段交给统一分配。
    if (!cct->_conf->bluestore_zero_block_detection || !t.is_zero()) {
      wctx->write(offset, b, l, b_off, t, b_off, l, false, new_blob);

      dout(20) << __func__ << " schedule write big: 0x"
      << std::hex << offset << "~" << l << std::dec
      << (new_blob ? " new " : " reuse ")
      << *b << dendl;

      logger->inc(l_bluestore_write_big_blobs);
    } else { // if (!t.is_zero())
      dout(20) << __func__ << " skip big zero block " << std::hex
        << " (0x" << b_off << "~" << t.length() << ")"
        << " (0x" << b_off << "~" << l << ")"
        << std::dec << dendl;
      logger->inc(l_bluestore_write_big_skipped_blobs);
      logger->inc(l_bluestore_write_big_skipped_bytes, l);
    }

    // 无论是否省去实际写入，都要消费本段逻辑长度。
    offset += l;
    length -= l;
  }
}

// 汇总待写数据的实际空间需求，再把分配结果分发给各个块。
int BlueStore::_do_alloc_write(
  TransContext *txc,
  CollectionRef coll,
  OnodeRef& o,
  WriteContext *wctx)
{
  dout(20) << __func__ << " txc " << txc
	   << " " << wctx->writes.size() << " blobs"
	   << dendl;
  // 全部由复用或空洞满足时无需向分配器请求空间。
  if (wctx->writes.empty()) {
    return 0;
  }

  // checksum
  int64_t csum = wctx->csum_type;

  // compress (as needed) and calc needed space
  // 分开累计要分配的字节与实际写入字节，小写可能只写分配区的一部分。
  uint64_t need = 0;
  uint64_t data_size = 0;
  // 'need' is amount of space that must be provided by allocator.
  // 'data_size' is a size of data that will be transferred to disk.
  // Note that data_size is always <= need. This comes from:
  // - write to blob was unaligned, and there is free space
  // - data has been compressed
  //
  // We make one decision and apply it to all blobs.
  // All blobs will be deferred or none will.
  // We assume that allocator does its best to provide contiguous space,
  // and the condition is : (data_size < deferred).

  auto max_bsize = std::max(wctx->target_blob_size, min_alloc_size);
  for (auto& wi : wctx->writes) {
    // 单个分配单元即使压缩也无法少占一个单元。
    if (wctx->compressor && wi.blob_length > min_alloc_size) {
      auto start = mono_clock::now();

      // compress
      ceph_assert(wi.b_off == 0);
      ceph_assert(wi.blob_length == wi.bl.length());

      // FIXME: memory alignment here is bad
      bufferlist t;
      std::optional<int32_t> compressor_message;
      // 先试压缩，允许的目标长度按要求比例向上对齐到分配粒度。
      int r = wctx->compressor->compress(wi.bl, t, compressor_message);
      uint64_t want_len_raw = wi.blob_length * wctx->crr;
      uint64_t want_len = p2roundup(want_len_raw, min_alloc_size);
      bool rejected = false;
      uint64_t compressed_len = t.length();
      // do an approximate (fast) estimation for resulting blob size
      // that doesn't take header overhead  into account
      uint64_t result_len = p2roundup(compressed_len, min_alloc_size);
      // 只有满足比例且能节省实际空间才尝试附加压缩头。
      if (r == 0 && result_len <= want_len && result_len < wi.blob_length) {
	bluestore_compression_header_t chdr;
	chdr.type = wctx->compressor->get_type();
	chdr.length = t.length();
	chdr.compressor_message = compressor_message;
	// 把算法、长度和可选参数放在压缩负载之前，供读路径解码。
	encode(chdr, wi.compressed_bl);
	wi.compressed_bl.claim_append(t);

	compressed_len = wi.compressed_bl.length();
	result_len = p2roundup(compressed_len, min_alloc_size);
	// 加头后重新按分配单元比较，跨过边界可能抵消全部收益。
	if (result_len <= want_len && result_len < wi.blob_length) {
	  // Cool. We compressed at least as much as we were hoping to.
	  // pad out to min_alloc_size
	  // 尾部补零到分配长度，另存不含填充的压缩长度。
	  wi.compressed_bl.append_zero(result_len - compressed_len);
	  wi.compressed_len = compressed_len;
	  wi.compressed = true;
	  logger->inc(l_bluestore_write_pad_bytes, result_len - compressed_len);
	  dout(20) << __func__ << std::hex << "  compressed 0x" << wi.blob_length
		   << " -> 0x" << compressed_len << " => 0x" << result_len
		   << " with " << wctx->compressor->get_type()
		   << std::dec << dendl;
	  // 分别统计压缩有效字节、原始字节和实际占用字节。
	  txc->statfs_delta.compressed() += compressed_len;
	  txc->statfs_delta.compressed_original() += wi.blob_length;
	  txc->statfs_delta.compressed_allocated() += result_len;
	  logger->inc(l_bluestore_compress_success_count);
	  need += result_len;
	  data_size += result_len;
	} else {
	  rejected = true;
	}
      // 压缩失败时按原始布局计入需求，仍可继续写入。
      } else if (r != 0) {
	dout(5) << __func__ << std::hex << "  0x" << wi.blob_length
		 << " bytes compressed using " << wctx->compressor->get_type_name()
		 << std::dec
		 << " failed with errcode = " << r
		 << ", leaving uncompressed"
		 << dendl;
	logger->inc(l_bluestore_compress_rejected_count);
	need += wi.blob_length;
	data_size += wi.bl.length();
      } else {
	rejected = true;
      }

      // 压缩成功但收益不足时同样采用原始数据。
      if (rejected) {
	dout(20) << __func__ << std::hex << "  0x" << wi.blob_length
		 << " compressed to 0x" << compressed_len << " -> 0x" << result_len
		 << " with " << wctx->compressor->get_type()
		 << ", which is more than required 0x" << want_len_raw
		 << " -> 0x" << want_len
		 << ", leaving uncompressed"
		 << std::dec << dendl;
	logger->inc(l_bluestore_compress_rejected_count);
	need += wi.blob_length;
	data_size += wi.bl.length();
      }
      log_latency("compress@_do_alloc_write",
	l_bluestore_compress_lat,
        mono_clock::now() - start,
	cct->_conf->bluestore_log_op_age );
    } else {
      need += wi.blob_length;
      data_size += wi.bl.length();
    }
  }
  PExtentVector prealloc;
  prealloc.reserve(2 * wctx->writes.size());
  int64_t prealloc_left = 0;
  auto start = mono_clock::now();
  // 一次申请所有待写块所需的物理区间，返回值以字节计。
  prealloc_left = alloc->allocate(
    need, min_alloc_size, need,
    use_last_allocator_lookup_position ? -1 : 0,
    &prealloc);
  log_latency("allocator@_do_alloc_write",
    l_bluestore_allocator_lat,
    mono_clock::now() - start,
    cct->_conf->bluestore_log_op_age);
  // 分配器报错或只给出部分空间都不能完成本批写。
  if (prealloc_left < 0 || prealloc_left < (int64_t)need) {
    derr << __func__ << " failed to allocate 0x" << std::hex << need
         << " allocated 0x " << (prealloc_left < 0 ? 0 : prealloc_left)
         << " min_alloc_size 0x" << min_alloc_size
         << " available 0x " << alloc->get_free()
         << std::dec << dendl;
    // 先归还已取得的区间，再向事务解释层报告空间不足。
    if (prealloc.size()) {
      alloc->release(prealloc);
    }
    return -ENOSPC;
  }
  _collect_allocation_stats(need, min_alloc_size, prealloc);

  dout(20) << __func__ << std::hex << " need=0x" << need << " data=0x" << data_size
	   << " prealloc " << prealloc << dendl;
  auto prealloc_pos = prealloc.begin();
  ceph_assert(prealloc_pos != prealloc.end());

  // 按写计划依次切分预分配区间，跨块保留尚未消费的余量。
  for (auto& wi : wctx->writes) {
    bluestore_blob_t& dblob = wi.b->dirty_blob();
    uint64_t b_off = wi.b_off;
    bufferlist *l = &wi.bl;
    uint64_t final_length = wi.blob_length;
    uint64_t csum_length = wi.blob_length;
    // 压缩块按补齐后的实际存储内容计算校验，另记原始逻辑长度。
    if (wi.compressed) {
      final_length = wi.compressed_bl.length();
      csum_length = final_length;
      unsigned csum_order = std::countr_zero(csum_length);
      l = &wi.compressed_bl;
      dblob.set_compressed(wi.blob_length, wi.compressed_len);
      if (csum != Checksummer::CSUM_NONE) {
        dout(20) << __func__
		 << " initialize csum setting for compressed blob " << *wi.b
                 << " csum_type " << Checksummer::get_csum_type_string(csum)
                 << " csum_order " << csum_order
                 << " csum_length 0x" << std::hex << csum_length
                 << " blob_length 0x" << wi.blob_length
                 << " compressed_length 0x" << wi.compressed_len << std::dec
                 << dendl;
        dblob.init_csum(csum, csum_order, csum_length);
      }
    } else if (wi.new_blob) {
      unsigned csum_order;
      // initialize newly created blob only
      ceph_assert(dblob.is_mutable());
      // 新块只写部分数据时采用设备块粒度，便于后续独立更新。
      if (l->length() != wi.blob_length) {
        // hrm, maybe we could do better here, but let's not bother.
        dout(20) << __func__ << " forcing csum_order to block_size_order "
                << block_size_order << dendl;
	csum_order = block_size_order;
      } else {
        // 完整写入的校验粒度不能超过数据长度允许的对齐阶数。
        csum_order = std::min<unsigned>(wctx->csum_order, std::countr_zero(l->length()));
      }
      // try to align blob with max_blob_size to improve
      // its reuse ratio, e.g. in case of reverse write
      uint32_t suggested_boff =
       (wi.logical_offset - (wi.b_off0 - wi.b_off)) % max_bsize;
      // 建议偏移必须符合校验对齐且不会把写入推过目标块末端。
      if ((suggested_boff % (1 << csum_order)) == 0 &&
           suggested_boff + final_length <= max_bsize &&
           suggested_boff > b_off) {
        dout(20) << __func__ << " forcing blob_offset to 0x"
                 << std::hex << suggested_boff << std::dec << dendl;
        ceph_assert(suggested_boff >= b_off);
        // 为块内起点向后移动留下的前缀扩展校验数组覆盖范围。
        csum_length += suggested_boff - b_off;
        b_off = suggested_boff;
      }
      if (csum != Checksummer::CSUM_NONE) {
        dout(20) << __func__
		 << " initialize csum setting for new blob " << *wi.b
                 << " csum_type " << Checksummer::get_csum_type_string(csum)
                 << " csum_order " << csum_order
                 << " csum_length 0x" << std::hex << csum_length << std::dec
                 << dendl;
        dblob.init_csum(csum, csum_order, csum_length);
      }
    }

    PExtentVector extents;
    int64_t left = final_length;
    // 各项共用整份写计划的传输字节数，阈值却在每轮重新读取。
    auto prefer_deferred_size_snapshot = prefer_deferred_size.load();
    // 逐个消费物理区间直到满足当前块的最终分配长度。
    while (left > 0) {
      ceph_assert(prealloc_left > 0);
      // 当前区间可全部用掉时直接转交并推进迭代器。
      if (prealloc_pos->length <= left) {
	prealloc_left -= prealloc_pos->length;
	left -= prealloc_pos->length;
	txc->statfs_delta.allocated() += prealloc_pos->length;
	extents.push_back(*prealloc_pos);
	++prealloc_pos;
      } else {
	// 只取所需前缀，剩余区间原地调整起点供下一个块使用。
	extents.emplace_back(prealloc_pos->offset, left);
	prealloc_pos->offset += left;
	prealloc_pos->length -= left;
	prealloc_left -= left;
	txc->statfs_delta.allocated() += left;
	left = 0;
	break;
      }
    }
    // 登记事务新增的物理区间，供空闲表结算。
    for (auto& p : extents) {
      txc->allocated.insert(p.offset, p.length);
    }
    // 按分配单元对齐块内起点，建立到物理区间的映射。
    dblob.allocated(p2align(b_off, min_alloc_size), final_length, extents);

    dout(20) << __func__ << " blob " << *wi.b << dendl;
    // 对最终交给设备或日志的字节计算校验。
    if (dblob.has_csum()) {
      dblob.calc_csum(b_off, *l);
    }

    // 大分配小写入时标记未用前后缀，之后可供小写复用。
    if (wi.mark_unused) {
      ceph_assert(!dblob.is_compressed());
      auto b_end = b_off + wi.bl.length();
      if (b_off) {
        dblob.add_unused(0, b_off);
      }
      uint64_t llen = dblob.get_logical_length();
      if (b_end < llen) {
        dblob.add_unused(b_end, llen - b_end);
      }
    }

    // 用原始偏移与补齐偏移的差恢复逻辑起点，排除填充字节。
    Extent *le = o->extent_map.set_lextent(coll, wi.logical_offset,
                                           b_off + (wi.b_off0 - wi.b_off),
                                           wi.length0,
                                           wi.b,
                                           nullptr);
    // 按用户可见的逻辑长度记账，压缩量和物理占用另行统计。
    wi.b->dirty_blob().mark_used(le->blob_offset, le->length);
    txc->statfs_delta.stored() += le->length;
    dout(20) << __func__ << "  lex " << *le << dendl;
    bufferlist without_pad;
    // 缓存取未压缩的用户数据，读命中时无需解压或裁剪填充。
    without_pad.substr_of(wi.bl, wi.b_off0-wi.b_off, wi.length0);
    _buffer_cache_write(txc, o, wi.logical_offset, std::move(without_pad),
                        wctx->buffered ? 0 : Buffer::FLAG_NOCACHE);

    // queue io
    if (!g_conf()->bluestore_debug_omit_block_device_write) {
      // 比较本次写计划的总数据量与阈值，不能只凭当前片段长度判断。
      if (data_size < prefer_deferred_size_snapshot) {
	dout(20) << __func__ << " deferring 0x" << std::hex
		 << l->length()  << " write via deferred, pds=0x"
                 << prefer_deferred_size_snapshot
                 << std::dec<< dendl;
	bluestore_deferred_op_t *op = _get_deferred_op(txc, l->length());
	op->op = bluestore_deferred_op_t::OP_WRITE;
	// 延迟路径按物理区间登记地址，日志保存实际设备格式的数据。
	int r = wi.b->get_blob().map(
	  b_off, l->length(),
	  [&](uint64_t offset, uint64_t length) {
	    op->extents.emplace_back(bluestore_pextent_t(offset, length));
	    return 0;
	  });
        ceph_assert(r == 0);
        // 保存与物理映射匹配的最终负载，压缩写不能用缓存里的原始数据替代。
        op->data = *l;
      } else {
	// 达到阈值就按物理映射切片，交给设备后端处理。
	wi.b->get_blob().map_bl(
	  b_off, *l,
	  [&](uint64_t offset, bufferlist& t) {
	    // 各片段共用事务的设备上下文，有待发请求时才经完成回调恢复状态机。
	    bdev->aio_write(offset, t, &txc->ioc, false);
	  });
	logger->inc(l_bluestore_write_new);
      }
    }
  }
  // 所有计划完成后预分配区间和剩余字节必须同时耗尽。
  ceph_assert(prealloc_pos == prealloc.end());
  ceph_assert(prealloc_left == 0);
  return 0;
}

// 结算被替换的旧映射，区分逻辑引用减少与物理空间真正释放。
void BlueStore::_wctx_finish(
  TransContext *txc,
  CollectionRef& c,
  OnodeRef& o,
  WriteContext *wctx,
  set<SharedBlob*> *maybe_unshared_blobs)
{
  auto oep = wctx->old_extents.begin();
  while (oep != wctx->old_extents.end()) {
    auto &lo = *oep;
    // 先从旧映射列表摘除，结算结束后再销毁条目。
    oep = wctx->old_extents.erase(oep);
    dout(20) << __func__ << " lex_old " << lo.e << dendl;
    BlobRef b = lo.e.blob;
    const bluestore_blob_t& blob = b->get_blob();
    if (blob.is_compressed()) {
      // 压缩块完全失去引用才扣除整块负载，原始长度按移除的映射扣除。
      if (lo.blob_empty) {
        txc->statfs_delta.compressed() -= blob.get_compressed_payload_length();
      }
      txc->statfs_delta.compressed_original() -= lo.e.length;
    }
    auto& r = lo.r;
    // 每移除一段都减少逻辑存储量，即使物理块仍被克隆引用。
    txc->statfs_delta.stored() -= lo.e.length;
    if (!r.empty()) {
      dout(20) << __func__ << "  blob " << *b << " release " << r << dendl;
      if (blob.is_shared()) {
	PExtentVector final;
        // 载入共享引用表，不能仅凭当前对象的引用消失就释放空间。
        c->load_shared_blob(b->get_shared_blob());
	bool unshare = false;
	// 仅在调用方请求且本地引用已空时收集可能解除共享的块。
	bool* unshare_ptr =
	  !maybe_unshared_blobs || b->is_referenced() ? nullptr : &unshare;
	for (auto e : r) {
	  // 逐段扣减共享引用，只把最终无人引用的区间放入释放列表。
	  b->get_shared_blob()->put_ref(
	    e.offset, e.length, &final,
	    unshare_ptr);
	}
	if (unshare) {
	  ceph_assert(maybe_unshared_blobs);
	  maybe_unshared_blobs->insert(b->get_shared_blob().get());
	}
	dout(20) << __func__ << "  shared_blob release " << final
		 << " from " << *b->get_shared_blob() << dendl;
	// 共享引用变化与对象映射一起提交。
	txc->write_shared_blob(b->get_shared_blob());
	r.clear();
	r.swap(final);
      }
    }

    // 尝试裁掉块尾无效部分，再逐段结算物理空间。
    b->maybe_prune_tail();
    for (auto e : r) {
      dout(20) << __func__ << "  release " << e << dendl;
      // 此处登记待释放区间，实际归还还要等排序队列允许回收。
      txc->released.insert(e.offset, e.length);
      txc->statfs_delta.allocated() -= e.length;
      if (blob.is_compressed()) {
        txc->statfs_delta.compressed_allocated() -= e.length;
      }
    }

    // 跨分片块已空且没有引用时从对象级索引移除。
    if (b->is_spanning() && !b->is_referenced() && lo.blob_empty) {
      dout(20) << __func__ << "  spanning_blob_map removing empty " << *b
	       << dendl;
      o->extent_map.spanning_blob_map.erase(b->id);
    }
    delete &lo;
  }
}

// 按最小分配单元把逻辑写拆为不足一单元的首尾和对齐中段。
void BlueStore::_do_write_data(
  TransContext *txc,
  CollectionRef& c,
  OnodeRef& o,
  uint64_t offset,
  uint64_t length,
  bufferlist& bl,
  WriteContext *wctx)
{
  uint64_t end = offset + length;
  bufferlist::iterator p = bl.begin();

  // 从零开始且覆盖原长度时无需为保留旧内容搜索复用块。
  wctx->full_write = offset == 0 && length >= o->onode.size;

  // 首尾落在同一单元的非整块写只处理一次，避免两次消费同一数据。
  if (offset / min_alloc_size == (end - 1) / min_alloc_size &&
      (length != min_alloc_size)) {
    // we fall within the same block
    _do_write_small(txc, c, o, offset, length, p, wctx);
  } else {
    uint64_t head_offset, head_length;
    uint64_t middle_offset, middle_length;
    uint64_t tail_offset, tail_length;

    head_offset = offset;
    // 头部取到下一个分配边界，尾部从结束位置向下对齐。
    head_length = p2nphase(offset, min_alloc_size);

    tail_offset = p2align(end, min_alloc_size);
    tail_length = p2phase(end, min_alloc_size);

    middle_offset = head_offset + head_length;
    // 扣除首尾后剩余字节均可按完整分配单元处理。
    middle_length = length - head_length - tail_length;

    // 所有片段共用输入迭代器，必须按逻辑顺序消费。
    if (head_length) {
      _do_write_small(txc, c, o, head_offset, head_length, p, wctx);
    }
    uint32_t segment_size = o->onode.segment_size;
    // 对象指定分段大小时再按段边界切开中段。
    if (segment_size) {
      // split data to chunks
      uint64_t write_offset = middle_offset;
      while (write_offset < middle_offset + middle_length) {
	// 从当前位置加一再向上对齐，恰在边界时也能推进。
	uint64_t segment_end = std::min(
	  p2roundup<uint64_t>(write_offset + 1, segment_size),
	  middle_offset + middle_length);
	_do_write_big(txc, c, o, write_offset, segment_end - write_offset, p, wctx);
	write_offset = segment_end;
      }
    } else {
      _do_write_big(txc, c, o, middle_offset, middle_length, p, wctx);
    }

    // 最后处理未满一个分配单元的尾部。
    if (tail_length) {
      _do_write_small(txc, c, o, tail_offset, tail_length, p, wctx);
    }
  }
}

// 把访问建议、对象分配提示和集合策略合成为本次写入选项。
void BlueStore::_choose_write_options(
   CollectionRef& c,
   OnodeRef& o,
   uint32_t fadvise_flags,
   WriteContext *wctx)
{
  // 明确要求近期重用时优先保留写缓存。
  if (fadvise_flags & CEPH_OSD_OP_FLAG_FADVISE_WILLNEED) {
    dout(20) << __func__ << " will do buffered write" << dendl;
    wctx->buffered = true;
  // 默认缓存仅在没有显式拒绝缓存的提示时生效。
  } else if (cct->_conf->bluestore_default_buffered_write &&
	     (fadvise_flags & (CEPH_OSD_OP_FLAG_FADVISE_DONTNEED |
			       CEPH_OSD_OP_FLAG_FADVISE_NOCACHE)) == 0) {
    dout(20) << __func__ << " defaulting to buffered write" << dendl;
    wctx->buffered = true;
  }

  // apply basic csum block size
  wctx->csum_order = block_size_order;

  // checksum
  // 集合指定的校验算法优先于存储实例默认值。
  wctx->csum_type= c->csum_type.has_value() ?
    *(c->csum_type):
    csum_type.load();

  // compression parameters
  unsigned alloc_hints = o->onode.alloc_hint_flags;

  auto cm = c->compression_mode.has_value() ?
    *(c->compression_mode) :
    comp_mode.load();

  // 强制模式直接尝试压缩，积极模式排除不可压缩提示，被动模式要求明确允许。
  wctx->compress = (cm != Compressor::COMP_NONE) &&
    ((cm == Compressor::COMP_FORCE) ||
     (cm == Compressor::COMP_AGGRESSIVE &&
      (alloc_hints & CEPH_OSD_ALLOC_HINT_FLAG_INCOMPRESSIBLE) == 0) ||
     (cm == Compressor::COMP_PASSIVE &&
      (alloc_hints & CEPH_OSD_ALLOC_HINT_FLAG_COMPRESSIBLE)));

  // 顺序读且只追加或不可变、没有随机访问提示时可采用较大粒度。
  if ((alloc_hints & CEPH_OSD_ALLOC_HINT_FLAG_SEQUENTIAL_READ) &&
      (alloc_hints & CEPH_OSD_ALLOC_HINT_FLAG_RANDOM_READ) == 0 &&
      (alloc_hints & (CEPH_OSD_ALLOC_HINT_FLAG_IMMUTABLE |
                      CEPH_OSD_ALLOC_HINT_FLAG_APPEND_ONLY)) &&
      (alloc_hints & CEPH_OSD_ALLOC_HINT_FLAG_RANDOM_WRITE) == 0) {

    dout(20) << __func__ << " will prefer large blob and csum sizes" << dendl;

    // 用预期写入大小的二进制对齐阶数选择校验粒度，至少覆盖一个分配单元。
    if (o->onode.expected_write_size) {
      wctx->csum_order = std::max(min_alloc_size_order,
			          (uint8_t)std::countr_zero(o->onode.expected_write_size));
    } else {
      wctx->csum_order = min_alloc_size_order;
    }

    // 顺序场景取较大的压缩目标块，其他场景采用较小目标。
    if (wctx->compress) {
      wctx->target_blob_size = c->comp_max_blob_size.has_value() ?
        *(c->comp_max_blob_size):
        comp_max_blob_size.load();
    }
  } else {
    if (wctx->compress) {
      wctx->target_blob_size = c->comp_min_blob_size.has_value() ?
        *(c->comp_min_blob_size):
        comp_min_blob_size.load();
    }
  }

  uint64_t max_bsize = max_blob_size.load();
  // 未指定或超出全局限制时先采用全局最大块长。
  if (wctx->target_blob_size == 0 || wctx->target_blob_size > max_bsize) {
    wctx->target_blob_size = max_bsize;
  }

  // set the min blob size floor at 2x the min_alloc_size, or else we
  // won't be able to allocate a smaller extent for the compressed
  // data.
  // 压缩至少需要两个分配单元，才可能省下一个完整单元。
  if (wctx->compress &&
      wctx->target_blob_size < min_alloc_size * 2) {
    wctx->target_blob_size = min_alloc_size * 2;
  }
  if (wctx->compress) {
    // 选定压缩器和可接受的压缩比例，具体收益在压缩后复查。
    wctx->compressor = c->compression_algorithm.has_value() ?
      compressors[*(c->compression_algorithm)]:
      compressors[def_compressor_alg];
    wctx->crr = c->compression_req_ratio.has_value() ?
      *(c->compression_req_ratio) :
      cct->_conf->bluestore_compression_required_ratio;
  }

  dout(20) << __func__ << " prefer csum_order " << wctx->csum_order
           << " target_blob_size 0x" << std::hex << wctx->target_blob_size
	   << " compress=" << (int)wctx->compress
	   << " buffered=" << (int)wctx->buffered
           << std::dec << dendl;
}

// 重写碎片整理选中的逻辑区间，并把额外修改纳入原事务脏范围。
int BlueStore::_do_gc(
  TransContext *txc,
  CollectionRef& c,
  OnodeRef& o,
  const WriteContext& wctx,
  uint64_t *dirty_start,
  uint64_t *dirty_end)
{

  bool dirty_range_updated = false;
  WriteContext wctx_gc;
  // 继承原写入策略，另用一组待写计划和旧映射记录。
  wctx_gc.fork(wctx); // make a clone for garbage collection

  auto & extents_to_collect = wctx.extents_to_gc;
  for (auto it = extents_to_collect.begin();
       it != extents_to_collect.end();
       ++it) {
    bufferlist bl;
    auto offset = (*it).first;
    auto length = (*it).second;
    dout(20) << __func__ << " processing " << std::hex
            << offset << "~" << length << std::dec
	    << dendl;
    // 从当前对象视图读回完整区间，包含本事务刚写入的缓存内容。
    int r = _do_read(c.get(), o, offset, length, bl, 0);
    ceph_assert(r == (int)length);

    // 重新拆分有效数据以便集中分配，后续同时扩大左右脏边界。
    _do_write_data(txc, c, o, offset, length, bl, &wctx_gc);
    logger->inc(l_bluestore_gc_merged, length);

    if (*dirty_start > offset) {
      *dirty_start = offset;
      dirty_range_updated = true;
    }

    if (*dirty_end < offset + length) {
      *dirty_end = offset + length;
      dirty_range_updated = true;
    }
  }
  // 整理超出原写范围时补载涉及的映射分片。
  if (dirty_range_updated) {
    o->extent_map.fault_range(db, *dirty_start, *dirty_end - *dirty_start);
  }

  dout(30) << __func__ << " alloc write" << dendl;
  // 所有区间准备完后统一分配，失败直接向写路径返回错误。
  int r = _do_alloc_write(txc, c, o, &wctx_gc);
  if (r < 0) {
    derr << __func__ << " _do_alloc_write failed with " << cpp_strerror(r)
         << dendl;
    return r;
  }

  // 新布局安排成功后再结算整理替换掉的旧映射。
  _wctx_finish(txc, c, o, &wctx_gc);
  return 0;
}

// 传统写路径先选布局并安排数据，再结算旧映射和可选的碎片整理。
int BlueStore::_do_write(
  TransContext *txc,
  CollectionRef& c,
  OnodeRef& o,
  uint64_t offset,
  uint64_t length,
  bufferlist& bl,
  uint32_t fadvise_flags)
{
  int r = 0;

  dout(20) << __func__
	   << " " << o->oid
	   << " 0x" << std::hex << offset << "~" << length
	   << " - have 0x" << o->onode.size
	   << " (" << std::dec << o->onode.size << ")"
	   << " bytes" << std::hex
	   << " fadvise_flags 0x" << fadvise_flags
	   << " alloc_hint 0x" << o->onode.alloc_hint_flags
           << " expected_object_size " << o->onode.expected_object_size
           << " expected_write_size " << o->onode.expected_write_size
           << std::dec
	   << dendl;
  _dump_onode<30>(cct, *o);

  // 空写无需修改映射，外层仍会登记对象主记录。
  if (length == 0) {
    return 0;
  }

  uint64_t end = offset + length;

  GarbageCollector gc(c->store->cct);
  int64_t benefit = 0;
  // 初始脏范围等于用户写范围，后续整理可能向两侧扩展。
  auto dirty_start = offset;
  auto dirty_end = end;

  WriteContext wctx;
  // 根据集合策略和访问提示决定缓存、压缩与校验粒度。
  _choose_write_options(c, o, fadvise_flags, &wctx);
  // 载入相交分片后才能拆分旧逻辑映射。
  o->extent_map.fault_range(db, offset, length);
  // 把输入拆成可复用的覆盖写和待分配的新写。
  _do_write_data(txc, c, o, offset, length, bl, &wctx);
  // 统一申请剩余空间，失败时跳过后续整理并向外返回。
  r = _do_alloc_write(txc, c, o, &wctx);
  if (r < 0) {
    derr << __func__ << " _do_alloc_write failed with " << cpp_strerror(r)
	 << dendl;
    goto out;
  }

  // 已选整理范围的首尾未包住本次写入时，再估算回收收益。
  if (wctx.extents_to_gc.empty() ||
      wctx.extents_to_gc.range_start() > offset ||
      wctx.extents_to_gc.range_end() < offset + length) {
    benefit = gc.estimate(offset,
			  length,
			  o->extent_map,
			  wctx.old_extents,
			  min_alloc_size);
  }

  // NB: _wctx_finish() will empty old_extents
  // so we must do gc estimation before that
  // 估算已使用旧映射信息，现在可以结算引用和释放区间。
  _wctx_finish(txc, c, o, &wctx);
  // 只有越过原末尾才扩展逻辑大小，内部覆盖不会截短对象。
  if (end > o->onode.size) {
    dout(20) << __func__ << " extending size to 0x" << std::hex << end
             << std::dec << dendl;
    o->onode.size = end;
  }

  // 收益达到配置阈值时合并额外回收候选。
  if (benefit >= g_conf()->bluestore_gc_enable_total_threshold) {
    wctx.extents_to_gc.union_of(gc.get_extents_to_collect());
    dout(20) << __func__
             << " perform garbage collection for compressed extents, "
             << "expected benefit = " << benefit << " AUs" << dendl;
  }
  // 已有碎片候选也能触发整理，不依赖本次收益估算通过。
  if (!wctx.extents_to_gc.empty()) {
    dout(20) << __func__ << " perform garbage collection" << dendl;

    r = _do_gc(txc, c, o,
      wctx,
      &dirty_start, &dirty_end);
    // 整理重写失败时保留错误码交给上层事务解释器。
    if (r < 0) {
      derr << __func__ << " _do_gc failed with " << cpp_strerror(r)
            << dendl;
      goto out;
    }
    dout(20)<<__func__<<" gc range is " << std::hex << dirty_start
	    << "~" << dirty_end - dirty_start << std::dec << dendl;
  }
  // 合并可合并的逻辑映射，再按最终修改范围标记待编码分片。
  o->extent_map.compress_extent_map(dirty_start, dirty_end - dirty_start);
  o->extent_map.dirty_range(dirty_start, dirty_end - dirty_start);

  r = 0;

 out:
  return r;
}

// 第二版写路径按压缩器是否可用选择邻域重写或直接交给写入器。
int BlueStore::_do_write_v2(
  TransContext *txc,
  CollectionRef& c,
  OnodeRef& o,
  uint64_t offset,
  uint64_t length,
  bufferlist& bl,
  uint32_t fadvise_flags)
{
  int r = 0;

  dout(20) << __func__
	   << " " << o->oid
	   << " 0x" << std::hex << offset << "~" << length
	   << " - have 0x" << o->onode.size
	   << " (" << std::dec << o->onode.size << ")"
	   << " bytes" << std::hex
	   << " fadvise_flags 0x" << fadvise_flags
	   << " alloc_hint 0x" << o->onode.alloc_hint_flags
           << " expected_object_size " << o->onode.expected_object_size
           << " expected_write_size " << o->onode.expected_write_size
           << std::dec
	   << dendl;
  _dump_onode<30>(cct, *o);
  // 空请求无需构造写入器或扫描相邻映射。
  if (length == 0) {
    return 0;
  }

  // 输入含额外尾部时截到声明长度，后续按实际缓冲长度写入。
  if (bl.length() != length) {
    bl.splice(length, bl.length() - length);
  }

  WriteContext wctx;
  _choose_write_options(c, o, fadvise_flags, &wctx);
  // 需要压缩估算时先界定允许一起改写的邻域。
  if (wctx.compressor) {
    uint32_t end = offset + length;
    uint32_t segment_size = o->onode.segment_size;
    // 对象启用分段时各段独立估算，扫描不能跨越当前段边界。
    if (segment_size) {
      // split data into segments
      // first and last segments will do lookaround scan
      uint32_t write_offset = offset;
      while (write_offset != end) {
        uint32_t this_segment_begin = p2align(write_offset, segment_size);
        uint32_t this_segment_end = this_segment_begin + segment_size;
        // 取本段与剩余请求的交集，每轮只从输入头部移走这部分。
        uint32_t write_length = std::min(this_segment_end, end) - write_offset;
        bufferlist chunk;
        bl.splice(0, write_length, &chunk);
        _do_write_v2_compressed(txc, c, o, wctx, write_offset, write_length, chunk,
                                this_segment_begin, this_segment_end);
        write_offset += write_length;
      };
    } else {
      // 无固定分段时向两侧各扩展 128 KiB，左端最低为零。
      const uint32_t scan_range = 0x20000; //128kB
      uint32_t scan_left = offset < scan_range ? 0: offset - scan_range;
      uint32_t scan_right = end + scan_range;
      _do_write_v2_compressed(txc, c, o, wctx, offset, length, bl,
                              scan_left, scan_right);
    }
  } else {
    // normal uncompressed path
    // 非压缩路径向两侧扩到分配边界，给写入器提供完整映射范围。
    uint64_t start = p2align(offset, min_alloc_size);
    uint64_t end = p2roundup(offset + length, min_alloc_size);
    BlueStore::Writer wr(this, txc, &wctx, o, start, end);
    // 载入映射的同时记录实际分片边界，供写入器约束修改。
    std::tie(wr.left_shard_bound, wr.right_shard_bound) =
      o->extent_map.fault_range_ex(db, start, end - start);
    // 传入原始逻辑起点，随后依据实际受影响范围标脏并检查重分片。
    wr.do_write(offset, bl);
    o->extent_map.dirty_range(wr.left_affected_range, wr.right_affected_range - wr.left_affected_range);
    o->extent_map.maybe_reshard(wr.left_affected_range, wr.right_affected_range);
  }
  return r;
}

// 估算相邻映射的重写范围，逐区比较压缩和原样存储的物理代价。
int BlueStore::_do_write_v2_compressed(
  TransContext *txc,
  CollectionRef &c,
  OnodeRef& o,
  WriteContext& wctx,
  uint32_t offset, uint32_t length,
  ceph::buffer::list& input_bl,
  uint32_t scan_left, uint32_t scan_right)
{
  // 预载整个扫描窗口，估算器可能选中用户写范围以外的旧数据。
  o->extent_map.fault_range(db, scan_left, scan_right - scan_left);
  // 集合复用估算器，每笔写入重新绑定当前写策略。
  if (!c->estimator) c->estimator.reset(create_estimator());
  Estimator* estimator = c->estimator.get();
  estimator->set_wctx(&wctx);
  Scanner scanner(this);
  // 扫描新写两侧的布局，取回需要共同改写的有序区间。
  scanner.write_lookaround(o.get(), offset, length, scan_left, scan_right, estimator);
  std::vector<Estimator::region_t> regions;
  estimator->get_regions(regions);
  dout(15) << __func__ << " " << std::hex << offset << "~" << length << " -> ";
  for (const auto& i : regions) {
    *_dout << i.offset << "~" << i.length << " ";
  }
  *_dout << std::dec << dendl;
  // 用首尾候选初始化修改边界，实际写入可能继续扩大范围。
  uint32_t changes_start = regions.front().offset;
  uint32_t changes_end = regions.back().offset + regions.back().length;
  for (const auto& i : regions) {
    ceph::buffer::list data_bl;
    // 包含写入起点的区间必须容纳全部新数据，其余部分由旧内容补齐。
    if (i.offset <= offset && offset < i.offset + i.length) {
      // the starting point is withing the region, so the end must too
      ceph_assert(offset + length <= i.offset + i.length);
      if (i.offset < offset) {
        // 读取左侧保留字节，超出原对象的部分补零。
        _do_read_and_pad(c.get(), o, i.offset, offset - i.offset, data_bl);
      }
      // 新输入只移交一次，后续区间从对象原有内容重建。
      data_bl.claim_append(input_bl);
      if (offset + length < i.offset + i.length) {
        ceph::buffer::list right_bl;
        // 在新数据之后拼接右侧仍需保留的字节。
        _do_read_and_pad(c.get(), o, offset + length,
          i.offset + i.length - (offset + length), right_bl);
        data_bl.claim_append(right_bl);
      }
    } else {
      // the starting point is not within region, so the end is not allowed either
      ceph_assert(offset + length < i.offset || offset + length >= i.offset + i.length);
      // 没有新数据的邻接区间也可能因重新布局而整段重写。
      _do_read_and_pad(c.get(), o, i.offset, i.length, data_bl);
    }
    ceph_assert(data_bl.length() == i.length);
    Writer::blob_vec bd;
    int32_t disk_for_compressed;
    int32_t disk_for_raw;
    uint32_t au_size = min_alloc_size;
    // 试分块压缩后按分配边界计算原样写的占用，比较实际空间成本。
    disk_for_compressed = estimator->split_and_compress(data_bl, bd);
    disk_for_raw = p2roundup(i.offset + i.length, au_size) - p2align(i.offset, au_size);
    BlueStore::Writer wr(this, txc, &wctx, o);
    // 只有严格节省空间才使用压缩输出，占用相同则写原始数据。
    if (disk_for_compressed < disk_for_raw) {
      wr.do_write_with_blobs(i.offset, i.offset + i.length, i.offset + i.length, bd);
    } else {
      wr.do_write(i.offset, data_bl);
    }
    // 汇总每次写入真正触及的范围，避免漏掉相邻映射的变化。
    changes_start = std::min(changes_start, wr.left_affected_range);
    changes_end = std::max(changes_end, wr.right_affected_range);
  }
  // 结束本轮估算后合并映射并登记需要重新编码的分片。
  estimator->finish();
  o->extent_map.compress_extent_map(changes_start, changes_end - changes_start);
  o->extent_map.dirty_range(changes_start, changes_end - changes_start);
  o->extent_map.maybe_reshard(changes_start, changes_end);
  return 0;
}

// 检查对象逻辑上界，分配身份并按挂载时选定的实现安排写入。
int BlueStore::_write(TransContext *txc,
		      CollectionRef& c,
		      OnodeRef& o,
		      uint64_t offset, size_t length,
		      bufferlist& bl,
		      uint32_t fadvise_flags)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid
	   << " 0x" << std::hex << offset << "~" << length << std::dec
	   << dendl;
  auto start = mono_clock::now();
  int r = 0;
  // 结束偏移等于上限也会被拒绝，此分支不会分配对象编号。
  if (offset + length >= OBJECT_MAX_SIZE) {
    r = -E2BIG;
  } else {
    // 在数据路径检查空写之前建立对象身份，因此空写也可能创建对象。
    _assign_nid(txc, o);
    // 第二版交给 Writer，经典路径才会对待分配的写入按 _do_alloc_write 的阈值分流。
    if (use_write_v2) {
      r = _do_write_v2(txc, c, o, offset, length, bl, fadvise_flags);
    } else {
      r = _do_write(txc, c, o, offset, length, bl, fadvise_flags);
    }
    // 即使内部写函数返回错误也会登记节点，错误随后由事务解释器判定。
    txc->write_onode(o);
  }
  auto finish = mono_clock::now();
  logger->tinc_with_max(l_bluestore_write_lat, finish - start);
  dout(10) << __func__ << " " << c->cid << " " << o->oid
	   << " 0x" << std::hex << offset << "~" << length << std::dec
	   << " = " << r << dendl;
  return r;
}

// 按写入相同的大小限制检查置零请求，允许隐式创建对象。
int BlueStore::_zero(TransContext *txc,
		     CollectionRef& c,
		     OnodeRef& o,
		     uint64_t offset, size_t length)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid
	   << " 0x" << std::hex << offset << "~" << length << std::dec
	   << dendl;
  auto start = mono_clock::now();
  int r = 0;
  // 越界直接返回对象过大，避免提前修改对象身份。
  if (offset + length >= OBJECT_MAX_SIZE) {
    r = -E2BIG;
  } else {
    _assign_nid(txc, o);
    r = _do_zero(txc, c, o, offset, length);
  }
  logger->tinc_with_max(l_bluestore_zero_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << o->oid
	   << " 0x" << std::hex << offset << "~" << length << std::dec
	   << " = " << r << dendl;
  return r;
}

// 通过撤销逻辑映射表示零区间，同时使旧缓存失效。
int BlueStore::_do_zero(TransContext *txc,
			CollectionRef& c,
			OnodeRef& o,
			uint64_t offset, size_t length)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid
	   << " 0x" << std::hex << offset << "~" << length << std::dec
	   << dendl;
  int r = 0;

  _dump_onode<30>(cct, *o);

  WriteContext wctx;
  // 载入原映射后打洞，收集被替换的区间供引用结算。
  o->extent_map.fault_range(db, offset, length);
  o->extent_map.punch_hole(c, offset, length, &wctx.old_extents);
  // 丢掉重叠缓存并标脏映射，后续读从空洞补零。
  o->bc.discard(o->c->cache, offset, length);
  o->extent_map.dirty_range(offset, length);
  // 结算旧区间的共享引用和空间变化。
  _wctx_finish(txc, c, o, &wctx);

  // 非空置零可扩展对象，零长度请求不改变大小。
  if (length > 0 && offset + length > o->onode.size) {
    o->onode.size = offset + length;
    dout(20) << __func__ << " extending size to " << offset + length
	     << dendl;
  }
  // 即使无需写设备数据，也要提交新的对象元数据。
  txc->write_onode(o);

  dout(10) << __func__ << " " << c->cid << " " << o->oid
	   << " 0x" << std::hex << offset << "~" << length << std::dec
	   << " = " << r << dendl;
  return r;
}

// 将对象调整到目标字节数，缩短时同时撤掉尾部缓存和映射。
void BlueStore::_do_truncate(
  TransContext *txc, CollectionRef& c, OnodeRef& o, uint64_t offset,
  set<SharedBlob*> *maybe_unshared_blobs)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid
	   << " 0x" << std::hex << offset << std::dec << dendl;

  _dump_onode<30>(cct, *o);

  // 大小未变时不产生额外元数据写入。
  if (offset == o->onode.size)
    return;

  WriteContext wctx;
  // 只有缩短需要处理旧尾部，扩展部分天然是空洞。
  if (offset < o->onode.size) {
    uint64_t length = o->onode.size - offset;
    // 先使尾部缓存失效，再载入涉及的分片并收集打洞结果。
    o->bc.discard(o->c->cache, offset, length);
    o->extent_map.fault_range(db, offset, length);
    o->extent_map.punch_hole(c, offset, length, &wctx.old_extents);
    o->extent_map.dirty_range(offset, length);

    // 删除快照时还可向调用方返回可能解除共享的块。
    _wctx_finish(txc, c, o, &wctx, maybe_unshared_blobs);

    // if we have shards past EOF, ask for a reshard
    // 尾部分片起点已超出新对象范围时请求重新划分。
    if (!o->onode.extent_map_shards.empty() &&
	o->onode.extent_map_shards.back().offset >= offset) {
      dout(10) << __func__ << "  request reshard past EOF" << dendl;
      // 非空对象从最后一个保留字节开始整理，截到零时避免偏移下溢。
      if (offset) {
	o->extent_map.request_reshard(offset - 1, offset + length);
      } else {
	o->extent_map.request_reshard(0, length);
      }
    }
  }

  // 收缩和扩展都要记录新的对象大小。
  o->onode.size = offset;

  txc->write_onode(o);
}

// 在修改映射之前拒绝达到对象上限的目标大小。
int BlueStore::_truncate(TransContext *txc,
			 CollectionRef& c,
			 OnodeRef& o,
			 uint64_t offset)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid
	   << " 0x" << std::hex << offset << std::dec
	   << dendl;

  auto start_time = mono_clock::now();
  int r = 0;
  if (offset >= OBJECT_MAX_SIZE) {
    r = -E2BIG;
  } else {
    _do_truncate(txc, c, o, offset);
  }
  log_latency_fn(
    __func__,
    l_bluestore_truncate_lat,
    mono_clock::now() - start_time,
    cct->_conf->bluestore_log_op_age,
    [&](const ceph::timespan& lat) {
      ostringstream ostr;
      ostr << ", lat = " << timespan_str(lat)
        << " cid =" << c->cid
        << " oid =" << o->oid;
      return ostr.str();
    }
  );
  dout(10) << __func__ << " " << c->cid << " " << o->oid
	   << " 0x" << std::hex << offset << std::dec
	   << " = " << r << dendl;
  return r;
}

// 删除对象的数据、附属键与主键，再检查剩余对象能否独占原共享块。
int BlueStore::_do_remove(
  TransContext *txc,
  CollectionRef& c,
  OnodeRef& o)
{
  set<SharedBlob*> maybe_unshared_blobs;
  bool is_gen = !o->oid.is_no_gen();
  bool is_snap = o->oid.hobj.is_snap();
  // 带代次或快照的对象才收集解除共享候选，普通删除只结算空间。
  _do_truncate(txc, c, o, 0, (is_gen || is_snap) ? &maybe_unshared_blobs : nullptr);
  if (o->onode.has_omap()) {
    // 等待先前对象变更进入数据库，再删除整段映射表键。
    o->flush();
    _do_omap_clear(txc, o);
  }
  // 先在内存中标记不存在，防止后续操作把空节点当作有效对象。
  o->exists = false;
  string key;
  // 逐片删除扩展键，单独删除主键不会覆盖这些记录。
  for (auto &s : o->extent_map.shards) {
    dout(20) << __func__ << "  removing shard 0x" << std::hex
	     << s.shard_info->offset << std::dec << dendl;
    generate_extent_shard_key_and_apply(o->key, s.shard_info->offset, &key,
      [&](const string& final_key) {
        txc->t->rmkey(PREFIX_OBJ, final_key);
      }
    );
  }
  txc->t->rmkey(PREFIX_OBJ, o->key.c_str(), o->key.size());
  // 登记删除并重置内存布局，避免批末重新编码已删除的旧内容。
  txc->note_removed_object(o);
  o->extent_map.clear();
  o->onode = bluestore_onode_t();
  _debug_obj_on_delete(o->oid);

  // 没有可能独占的共享块就无需查找对应对象。
  if (maybe_unshared_blobs.empty()) {
    return 0;
  }

  // see if we can unshare blobs still referenced by the head
  dout(10) << __func__ << " gen and maybe_unshared_blobs "
	   << maybe_unshared_blobs << dendl;
  ghobject_t nogen = o->oid;
  // 先尝试去掉代次，否则从快照定位当前版本。
  if (is_gen)
    nogen.generation = ghobject_t::NO_GEN;
  else if (is_snap)
    nogen.hobj.snap = CEPH_NOSNAP;
  OnodeRef h = c->get_onode(nogen, false);

  // 只有对应对象仍存在时才能核对其实际引用。
  if (h && h->exists) {
    return _maybe_unshare_on_remove(txc, c, h, std::move(maybe_unshared_blobs));
  }
  return 0;
}

// 对比剩余对象所需引用与持久引用表，完全一致才撤销共享。
int BlueStore::_maybe_unshare_on_remove(
  TransContext *txc,
  CollectionRef& c,
  OnodeRef& h,
  std::set<SharedBlob*>&& maybe_unshared_blobs)
{
  //Populate the extent map structure from DB; required for shared blob processing below.
  // 载入全对象映射，局部视图无法证明其他分片没有引用。
  h->extent_map.fault_range(db, 0, h->onode.size);
  // Set maybe_unshared_blobs contains those shared blobs that have all nref=1.
  // Is .head object is using all those segments?
  // If it is using all, then no one else can use the shared blob,
  // and we can fallback to regular non-shared blob.

  // Note. We only process loaded shared blobs.
  // This is very smart optimization - there is no way that we can unshare blob
  // that is not yet loaded! We must have had inspected it to even check nrefs.
  dout(20) << __func__ << " checking for unshareable blobs on " << h
	   << " " << h->oid << dendl;
  map<const Blob*, bluestore_extent_ref_map_t> expect;
  for (auto& e : h->extent_map.extent_map) {
    const Blob* B = e.blob.get();
    const bluestore_blob_t& b = B->get_blob();
    SharedBlob *sb = B->get_shared_blob().get();
    // 只检查删除过程中已加载并列为候选的共享块。
    if (b.is_shared() && sb->loaded && maybe_unshared_blobs.count(sb)) {
      for (const auto& e: b.get_extents()) {
        // 跳过物理空洞，按有效区间构造预期引用表。
        if (e.is_valid()) {
          expect[B].get(e.offset, e.length);
        }
      }
      // 同一块可被多个逻辑区间引用，统计完即移出候选集合。
      maybe_unshared_blobs.erase(sb);
    }
  }

  // expect has now refs set exactly as .head is using it
  vector<SharedBlob*> unshared_blobs;
  unshared_blobs.reserve(expect.size());
  for (const auto& [B, expect_refs] : expect) {
    SharedBlob* sb = B->get_shared_blob().get();
    dout(20) << __func__ << " ? " << *sb << " vs " << expect_refs << dendl;
    // 若还有其他引用则必须保留共享记录。
    if (sb->persistent->ref_map == expect_refs) {
      // yup, .head is only one that is using the shared blob now
      dout(20) << __func__ << "  unsharing " << *sb << dendl;
      unshared_blobs.push_back(sb);
      // 从待写共享集合撤销登记，并移除原共享编号对应的数据库键。
      txc->unshare_blob(sb);
      uint64_t sbid = c->make_blob_unshared(sb);
      string key;
      get_shared_blob_key(sbid, &key);
      txc->t->rmkey(PREFIX_SHARED_BLOB, key);
    }
  }

  // 没有任何块转为独占时无需重写剩余对象。
  if (unshared_blobs.empty()) {
    return 0;
  }

  // And now a run through .head extents to clear up freshly unshared blobs.
  // 再遍历所有受影响的逻辑映射，清除共享标志并标脏相应分片。
  for (auto& e : h->extent_map.extent_map) {
    const bluestore_blob_t& b = e.blob->get_blob();
    SharedBlob *sb = e.blob->get_shared_blob().get();
    if (b.is_shared() &&
        std::find(unshared_blobs.begin(), unshared_blobs.end(),
                  sb) != unshared_blobs.end()) {
      dout(20) << __func__ << "  unsharing " << e << dendl;
      bluestore_blob_t& blob = e.blob->dirty_blob();
      blob.clear_flag(bluestore_blob_t::FLAG_SHARED);
      e.blob->get_dirty_shared_blob() = nullptr;
      h->extent_map.dirty_range(e.logical_offset, e.length);
    }
  }
  // 让新的独占布局和共享键删除在同一事务生效。
  txc->write_onode(h);

  return 0;
}

// 将对象删除和可能的解除共享结果交还事务解释器。
int BlueStore::_remove(TransContext *txc,
		       CollectionRef& c,
		       OnodeRef& o)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid
	   << " onode " << o.get()
	   << " txc "<< txc << dendl;
 auto start_time = mono_clock::now();
  int r = _do_remove(txc, c, o);

  log_latency_fn(
    __func__,
    l_bluestore_remove_lat,
    mono_clock::now() - start_time,
    cct->_conf->bluestore_log_op_age,
    [&](const ceph::timespan& lat) {
      ostringstream ostr;
      ostr << ", lat = " << timespan_str(lat)
        << " cid =" << c->cid
        << " oid =" << o->oid;
      return ostr.str();
    }
  );

  dout(10) << __func__ << " " << c->cid << " " << o->oid << " = " << r << dendl;
  return r;
}



// 在对象主记录中保存单个属性，值为空也保留属性名。
int BlueStore::_setattr(TransContext *txc,
			CollectionRef& c,
			OnodeRef& o,
			const string& name,
			bufferlist& val)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid
	   << " " << name << " (" << val.length() << " bytes)"
	   << dendl;
  auto start = mono_clock::now();
  int r = 0;
  auto& b = o->onode.attrs[name.c_str()];
  if (val.length() == 0) {
    b = bufferptr("", 0);
  } else {
    // 分散或只引用部分底层缓冲时先重建，确保单个缓冲能表示完整属性。
    if (!val.is_contiguous() || val.front().is_partial()) {
      val.rebuild();
    }
    b = val.front();
  }
  // 属性随元数据缓存计费，修改后登记主记录。
  b.reassign_to_mempool(mempool::mempool_bluestore_cache_meta);

  txc->write_onode(o);
  logger->tinc_with_max(l_bluestore_change_attr_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << o->oid
	   << " " << name << " (" << val.length() << " bytes)"
	   << " = " << r << dendl;
  return r;
}

// 逐项覆盖传入的属性，未提及的属性保持不变。
int BlueStore::_setattrs(TransContext *txc,
			 CollectionRef& c,
			 OnodeRef& o,
			 const map<string,bufferptr>& aset)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid
	   << " " << aset.size() << " keys"
	   << dendl;
  auto start = mono_clock::now();
  int r = 0;
  for (map<string,bufferptr>::const_iterator p = aset.begin();
       p != aset.end(); ++p) {
    // 部分切片单独复制，避免长期持有更大的原始缓冲。
    if (p->second.is_partial()) {
      auto& b = o->onode.attrs[p->first.c_str()] =
	bufferptr(p->second.c_str(), p->second.length());
      b.reassign_to_mempool(mempool::mempool_bluestore_cache_meta);
    } else {
      // 完整缓冲可直接引用并转入元数据内存池。
      auto& b = o->onode.attrs[p->first.c_str()] = p->second;
      b.reassign_to_mempool(mempool::mempool_bluestore_cache_meta);
    }
  }
  // 整批更新完成后只登记一次对象写入。
  txc->write_onode(o);
  logger->tinc_with_max(l_bluestore_change_attr_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << o->oid
	   << " " << aset.size() << " keys"
	   << " = " << r << dendl;
  return r;
}


// 删除单个属性，找不到指定名字时仍返回成功。
int BlueStore::_rmattr(TransContext *txc,
		       CollectionRef& c,
		       OnodeRef& o,
		       const string& name)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid
	   << " " << name << dendl;
  auto start = mono_clock::now();
  int r = 0;
  auto it = o->onode.attrs.find(name.c_str());
  // 缺失时跳过主记录更新，重复删除不会增加写入。
  if (it == o->onode.attrs.end())
    goto out;

  o->onode.attrs.erase(it);
  txc->write_onode(o);

out:
  logger->tinc_with_max(l_bluestore_change_attr_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << o->oid
	   << " " << name << " = " << r << dendl;
  return r;
}

// 清除全部属性，已有空表时避免重复编码。
int BlueStore::_rmattrs(TransContext *txc,
			CollectionRef& c,
			OnodeRef& o)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid << dendl;
  auto start = mono_clock::now();
  int r = 0;

  if (o->onode.attrs.empty())
    goto out;

  o->onode.attrs.clear();
  txc->write_onode(o);

 out:
  logger->tinc_with_max(l_bluestore_change_attr_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << o->oid << " = " << r << dendl;
  return r;
}

// 将对象映射表从头键到尾标记完整移除，同时清除节点标志。
void BlueStore::_do_omap_clear(TransContext *txc, OnodeRef& o)
{
  const string& omap_prefix = o->get_omap_prefix();
  string prefix, tail;
  o->get_omap_header(&prefix);
  o->get_omap_tail(&tail);
  // 范围删除不包含右端点，尾标记要单独删除。
  txc->t->rm_range_keys(omap_prefix, prefix, tail);
  txc->t->rmkey(omap_prefix, tail);
  o->onode.clear_omap_flag();
  dout(20) << __func__ << " remove range start: "
           << pretty_binary_string(prefix) << " end: "
           << pretty_binary_string(tail) << dendl;
}

// 对已建立映射表的对象执行清空并持久化标志变化。
int BlueStore::_omap_clear(TransContext *txc,
			   CollectionRef& c,
			   OnodeRef& o)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid << dendl;
  auto t0 = mono_clock::now();

  int r = 0;
  if (o->onode.has_omap()) {
    // 等先前变更提交后再安排范围删除，避免遗漏较早写入的键。
    o->flush();
    _do_omap_clear(txc, o);
    txc->write_onode(o);
  }
  logger->tinc_with_max(l_bluestore_omap_clear_lat, mono_clock::now() - t0);

  dout(10) << __func__ << " " << c->cid << " " << o->oid << " = " << r << dendl;
  return r;
}

// 按对象所属键空间批量设置映射表条目。
int BlueStore::_omap_setkeys(TransContext *txc,
			     CollectionRef& c,
			     OnodeRef& o,
			     bufferlist &bl)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid << dendl;
  auto start = mono_clock::now();
  int r;
  auto p = bl.cbegin();
  __u32 num;
  // 首次写入需要在主记录中确定布局并创建尾标记。
  if (!o->onode.has_omap()) {
    // 归置组元数据使用专用布局，普通对象按当前映射表模式选择。
    if (o->oid.is_pgmeta()) {
      o->onode.set_omap_flags_pgmeta();
    } else {
      o->onode.set_omap_flags(per_pool_omap == OMAP_BULK);
    }
    txc->write_onode(o);

    const string& prefix = o->get_omap_prefix();
    string key_tail;
    bufferlist tail;
    o->get_omap_tail(&key_tail);
    // 空值尾键界定本对象的键区间，后续扫描到此停止。
    txc->t->set(prefix, key_tail, tail);
  } else {
    // 已有映射表时只登记附属键变化，仍需参与对象提交等待。
    txc->note_modified_object(o);
  }
  const string& prefix = o->get_omap_prefix();
  string final_key;
  // 先编码一次对象前缀，循环内只替换用户键后缀。
  o->get_omap_key(string(), &final_key);
  size_t base_key_len = final_key.size();
  decode(num, p);
  auto num0 = num;
  uint64_t total_bytes = 0;
  // 按负载声明的条目数解码，每轮取一对键和值。
  while (num--) {
    string key;
    bufferlist value;
    decode(key, p);
    decode(value, p);
    // 截掉上一个用户键，防止相邻条目的名字串接。
    final_key.resize(base_key_len); // keep prefix
    final_key += key;
    dout(20) << __func__ << "  " << pretty_binary_string(final_key)
	     << " <- " << key << dendl;
    txc->t->set(prefix, final_key, value);
    total_bytes += value.length();
  }
  logger->inc(l_bluestore_omap_setkeys_count);
  logger->inc(l_bluestore_omap_setkeys_records, num0);
  logger->inc(l_bluestore_omap_setkeys_bytes, total_bytes);
  r = 0;
  logger->tinc_with_max(l_bluestore_omap_set_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << o->oid << " = " << r << dendl;
  return r;
}

// 单独更新映射表头部，允许先有头部再写普通键。
int BlueStore::_omap_setheader(TransContext *txc,
			       CollectionRef& c,
			       OnodeRef& o,
			       bufferlist& bl)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid << dendl;
  auto start = mono_clock::now();
  int r;
  string key;
  // 首次设置头部同样要选定键空间并创建尾标记。
  if (!o->onode.has_omap()) {
    if (o->oid.is_pgmeta()) {
      o->onode.set_omap_flags_pgmeta();
    } else {
      o->onode.set_omap_flags(per_pool_omap == OMAP_BULK);
    }
    txc->write_onode(o);

    const string& prefix = o->get_omap_prefix();
    string key_tail;
    bufferlist tail;
    o->get_omap_tail(&key_tail);
    txc->t->set(prefix, key_tail, tail);
  } else {
    // 已有布局只更新独立键，登记等待而无需重写主记录。
    txc->note_modified_object(o);
  }
  const string& prefix = o->get_omap_prefix();
  // 头键与普通用户键分开编码，空用户键也不会代替头部。
  o->get_omap_header(&key);
  txc->t->set(prefix, key, bl);
  logger->inc(l_bluestore_omap_setheader_count);
  logger->inc(l_bluestore_omap_setheader_bytes, bl.length());
  r = 0;
  logger->tinc_with_max(l_bluestore_omap_set_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << o->oid << " = " << r << dendl;
  return r;
}

// 按输入键集逐项删除，保留映射表头部和尾标记。
int BlueStore::_omap_rmkeys(TransContext *txc,
			    CollectionRef& c,
			    OnodeRef& o,
			    bufferlist& bl)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid << dendl;
  auto start = mono_clock::now();
  int r = 0;
  auto p = bl.cbegin();
  __u32 num;
  string final_key;
  // 对象没有映射表时删除请求直接成功。
  if (!o->onode.has_omap()) {
    goto out;
  }
  {
    const string& prefix = o->get_omap_prefix();
    o->get_omap_key(string(), &final_key);
    size_t base_key_len = final_key.size();
    decode(num, p);
    logger->inc(l_bluestore_omap_rmkeys_count, num);
    // 每轮复用对象前缀，只替换要删除的用户键。
    while (num--) {
      string key;
      decode(key, p);
      final_key.resize(base_key_len); // keep prefix
      final_key += key;
      dout(20) << __func__ << "  rm " << pretty_binary_string(final_key)
	       << " <- " << key << dendl;
      txc->t->rmkey(prefix, final_key);
    }
  }
  // 主记录未变，也要让后续读取等到这些删除已提交。
  txc->note_modified_object(o);

 out:
  logger->tinc_with_max(l_bluestore_omap_set_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << o->oid << " = " << r << dendl;
  return r;
}

// 将用户键的半开区间转换为对象专属的数据库键区间。
int BlueStore::_omap_rmkey_range(TransContext *txc,
				 CollectionRef& c,
				 OnodeRef& o,
				 const string& first, const string& last)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid << dendl;
  auto start = mono_clock::now();
  string key_first, key_last;
  int r = 0;
  // 没有映射表就没有待删键，直接结束。
  if (!o->onode.has_omap()) {
    goto out;
  }
  {
    const string& prefix = o->get_omap_prefix();
    // 等先前键更新进入数据库，再构造本对象内的范围边界。
    o->flush();
    o->get_omap_key(first, &key_first);
    o->get_omap_key(last, &key_last);
    logger->inc(l_bluestore_omap_rmkey_ranges_count);
    txc->t->rm_range_keys(prefix, key_first, key_last);
    dout(20) << __func__ << " remove range start: "
             << pretty_binary_string(key_first) << " end: "
             << pretty_binary_string(key_last) << dendl;
  }
  // 登记附属键变化，后续对象等待会覆盖本次范围删除。
  txc->note_modified_object(o);

 out:
  logger->tinc_with_max(l_bluestore_omap_set_lat, mono_clock::now() - start);
  return r;
}

// 将对象大小、预期写入字节数与访问提示随节点保存，供后续选取写策略。
int BlueStore::_set_alloc_hint(
  TransContext *txc,
  CollectionRef& c,
  OnodeRef& o,
  uint64_t expected_object_size,
  uint64_t expected_write_size,
  uint32_t flags)
{
  dout(15) << __func__ << " " << c->cid << " " << o->oid
	   << " object_size " << expected_object_size
	   << " write_size " << expected_write_size
	   << " flags " << ceph_osd_alloc_hint_flag_string(flags)
	   << dendl;
  auto start = mono_clock::now();
  int r = 0;
  o->onode.expected_object_size = expected_object_size;
  o->onode.expected_write_size = expected_write_size;
  o->onode.alloc_hint_flags = flags;
  txc->write_onode(o);
  logger->tinc_with_max(l_bluestore_other_ops_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << o->oid
	   << " object_size " << expected_object_size
	   << " write_size " << expected_write_size
	   << " flags " << ceph_osd_alloc_hint_flag_string(flags)
	   << " = " << r << dendl;
  return r;
}

// 完整克隆复制数据、属性与映射表，要求源和目标具有相同哈希。
int BlueStore::_clone(TransContext *txc,
		      CollectionRef& c,
		      OnodeRef& oldo,
		      OnodeRef& newo)
{
  dout(15) << __func__ << " " << c->cid << " " << oldo->oid << " -> "
	   << newo->oid << dendl;
  int r = 0;
  // 哈希不同时在改动目标前返回参数错误。
  if (oldo->oid.hobj.get_hash() != newo->oid.hobj.get_hash()) {
    derr << __func__ << " mismatched hash on " << oldo->oid
	 << " and " << newo->oid << dendl;
    return -EINVAL;
  }
  auto start = mono_clock::now();
  _assign_nid(txc, newo);

  // clone data
  // 先等待源对象的数据库变更，再清除目标原有数据。
  oldo->flush();
  _do_truncate(txc, c, newo, 0);
  // 启用写时复制时共享范围映射，否则读取源数据重新写入。
  if (cct->_conf->bluestore_clone_cow) {
    _do_clone_range(txc, c, oldo, newo, 0, oldo->onode.size, 0);
  } else {
    bufferlist bl;
    r = _do_read(c.get(), oldo, 0, oldo->onode.size, bl, 0);
    // 读取失败就跳过后续复制，保留错误交给事务解释器。
    if (r < 0)
      goto out;
    // 实体复制在这里直接调用传统写路径。
    r = _do_write(txc, c, newo, 0, oldo->onode.size, bl, 0);
    if (r < 0)
      goto out;
  }

  // clone attrs
  // 数据安排成功后以源属性完整替换目标属性。
  newo->onode.attrs = oldo->onode.attrs;

  // clone omap
  // 先删除目标旧映射表，避免保留源对象没有的键。
  if (newo->onode.has_omap()) {
    dout(20) << __func__ << " clearing old omap data" << dendl;
    newo->flush();
    _do_omap_clear(txc, newo);
  }
  if (oldo->onode.has_omap()) {
    dout(20) << __func__ << " copying omap data" << dendl;
    // 按目标身份重建布局，源与目标的映射表标志必须一致。
    if (newo->oid.is_pgmeta()) {
      newo->onode.set_omap_flags_pgmeta();
    } else {
      newo->onode.set_omap_flags(per_pool_omap == OMAP_BULK);
    }
    // check if prefix for omap key is exactly the same size for both objects
    // otherwise rewrite_omap_key will corrupt data
    ceph_assert(oldo->onode.flags == newo->onode.flags);
    const string& prefix = newo->get_omap_prefix();
    string head, tail;
    oldo->get_omap_header(&head);
    oldo->get_omap_tail(&tail);
    // 只扫描源对象头键到尾键之间的记录。
    KeyValueDB::Iterator it = db->get_iterator(prefix, 0, KeyValueDB::IteratorBounds{head, tail});
    it->lower_bound(head);
    while (it->valid()) {
      if (it->key() >= tail) {
	dout(30) << __func__ << "  reached tail" << dendl;
	break;
      } else {
	dout(30) << __func__ << "  got header/data "
		 << pretty_binary_string(it->key()) << dendl;
        string key;
	// 将源键改写到目标对象名下，值保持原样。
	newo->rewrite_omap_key(it->key(), &key);
	txc->t->set(prefix, key, it->value());
      }
      it->next();
    }
    string new_tail;
    bufferlist new_tail_value;
    // 源尾键未参与复制，需为目标补建独立尾标记。
    newo->get_omap_tail(&new_tail);
    txc->t->set(prefix, new_tail, new_tail_value);
  }

  // 最后登记目标主记录，使属性与映射表标志一起提交。
  txc->write_onode(newo);
  r = 0;

 out:
  logger->tinc_with_max(l_bluestore_clone_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << oldo->oid << " -> "
	   << newo->oid << " = " << r << dendl;
  return r;
}

// 载入源和目标映射后按共享块模式复制指定逻辑范围。
int BlueStore::_do_clone_range(
  TransContext *txc,
  CollectionRef& c,
  OnodeRef& oldo,
  OnodeRef& newo,
  uint64_t srcoff,
  uint64_t length,
  uint64_t dstoff)
{
  dout(15) << __func__ << " " << c->cid << " " << oldo->oid << " -> "
	   << newo->oid
	   << " 0x" << std::hex << srcoff << "~" << length << " -> "
	   << " 0x" << dstoff << "~" << length << std::dec << dendl;
  oldo->extent_map.fault_range(db, srcoff, length);
  newo->extent_map.fault_range(db, dstoff, length);
  // it is possible the onode had previous buffers written
  // 共享新映射之前先丢弃目标旧缓存，避免命中被覆盖的数据。
  newo->bc.discard(c->cache, dstoff, length);
  _dump_onode<30>(cct, *oldo);
  _dump_onode<30>(cct, *newo);

  // 根据弹性共享配置选择对应的映射复制实现。
  if (elastic_shared_blobs) {
    oldo->extent_map.dup_esb(this, txc, c, oldo, newo, srcoff, length, dstoff);
  } else {
    oldo->extent_map.dup(this, txc, c, oldo, newo, srcoff, length, dstoff);
  }

  _dump_onode<30>(cct, *oldo);
  _dump_onode<30>(cct, *newo);
  return 0;
}

// 范围克隆分别校验源与目标边界，仅更新指定的数据区间。
int BlueStore::_clone_range(TransContext *txc,
			    CollectionRef& c,
			    OnodeRef& oldo,
			    OnodeRef& newo,
			    uint64_t srcoff, uint64_t length, uint64_t dstoff)
{
  dout(15) << __func__ << " " << c->cid << " " << oldo->oid << " -> "
	   << newo->oid << " from 0x" << std::hex << srcoff << "~" << length
	   << " to offset 0x" << dstoff << std::dec << dendl;
  int r = 0;
  auto start = mono_clock::now();
  // 任一端达到对象大小上限都不能继续。
  if (srcoff + length >= OBJECT_MAX_SIZE ||
      dstoff + length >= OBJECT_MAX_SIZE) {
    r = -E2BIG;
    goto out;
  }
  // 源范围越过实际末尾属于参数错误，不能自行补零。
  if (srcoff + length > oldo->onode.size) {
    r = -EINVAL;
    goto out;
  }

  // 长度为零也先建立目标身份，随后跳过数据复制。
  _assign_nid(txc, newo);

  if (length > 0) {
    if (cct->_conf->bluestore_clone_cow) {
      // 先清空目标区间，保证源中的空洞不会留下目标旧数据。
      _do_zero(txc, c, newo, dstoff, length);
      _do_clone_range(txc, c, oldo, newo, srcoff, length, dstoff);
    } else {
      bufferlist bl;
      // 关闭写时复制时按源偏移读取，按目标偏移写回实际读到的字节。
      r = _do_read(c.get(), oldo, srcoff, length, bl, 0);
      if (r < 0)
	goto out;
      r = _do_write(txc, c, newo, dstoff, bl.length(), bl, 0);
      if (r < 0)
	goto out;
    }
  }

  // 成功后登记目标节点，保留范围外其他内容。
  txc->write_onode(newo);
  r = 0;

 out:
  logger->tinc_with_max(l_bluestore_clone_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << oldo->oid << " -> "
	   << newo->oid << " from 0x" << std::hex << srcoff << "~" << length
	   << " to offset 0x" << dstoff << std::dec
	   << " = " << r << dendl;
  return r;
}

// 在同一集合中迁移对象主键、映射分片键和缓存索引。
int BlueStore::_rename(TransContext *txc,
		       CollectionRef& c,
		       OnodeRef& oldo,
		       OnodeRef& newo,
		       const ghobject_t& new_oid)
{
  dout(15) << __func__ << " " << c->cid << " " << oldo->oid << " -> "
	   << new_oid << dendl;
  auto start = mono_clock::now();
  int r;
  ghobject_t old_oid = oldo->oid;
  mempool::bluestore_cache_meta::string new_okey;

  if (newo) {
    // 目标已存在时拒绝覆盖，尚未删除任何源键。
    if (newo->exists) {
      r = -EEXIST;
      goto out;
    }
    ceph_assert(txc->onodes.count(newo) == 0);
  }

  // 旧主键加入删除批次，新主键将在节点汇总编码时写入。
  txc->t->rmkey(PREFIX_OBJ, oldo->key.c_str(), oldo->key.size());

  // rewrite shards
  {
    // 换名前必须按旧键载入所有分片，否则改名后无法再按原位置读取。
    oldo->extent_map.fault_range(db, 0, oldo->onode.size);
    get_object_key(cct, new_oid, &new_okey);
    string key;
    // 删除旧分片键并逐一标脏，使它们按新前缀重新编码。
    for (auto &s : oldo->extent_map.shards) {
      generate_extent_shard_key_and_apply(oldo->key, s.shard_info->offset, &key,
        [&](const string& final_key) {
          txc->t->rmkey(PREFIX_OBJ, final_key);
        }
      );
      s.dirty = true;
    }
  }

  // 目标槽接管原节点，缓存改名会在源槽留下空节点。
  newo = oldo;
  txc->write_onode(newo);

  // this adjusts oldo->{oid,key}, and reset oldo to a fresh empty
  // Onode in the old slot
  c->onode_space.rename(oldo, old_oid, new_oid, new_okey);
  r = 0;

  // hold a ref to new Onode in old name position, to ensure we don't drop
  // it from the cache before this txc commits (or else someone may come along
  // and read newo's metadata via the old name).
  // 保留旧名占位节点，阻止提交前从数据库重新读出旧对象。
  txc->note_modified_object(oldo);

 out:
  logger->tinc_with_max(l_bluestore_rename_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " " << old_oid << " -> "
	   << new_oid << " = " << r << dendl;
  return r;
}

// collections

// 将预创建的集合从暂存表移入活跃表，持久化其前缀位数。
int BlueStore::_create_collection(
  TransContext *txc,
  const coll_t &cid,
  unsigned bits,
  CollectionRef *c)
{
  dout(15) << __func__ << " " << cid << " bits " << bits << dendl;
  auto start = mono_clock::now();
  int r;
  bufferlist bl;

  {
    // 用集合表写锁覆盖查重、发布和移出暂存表的整个过程。
    std::unique_lock l(coll_lock);
    if (*c) {
      r = -EEXIST;
      goto out;
    }
    // 创建操作必须已有对应句柄，沿用预先绑定的排序器与缓存分片。
    auto p = new_coll_map.find(cid);
    ceph_assert(p != new_coll_map.end());
    *c = p->second;
    (*c)->cnode.bits = bits;
    coll_map[cid] = *c;
    new_coll_map.erase(p);
  }
  // 把集合元数据加入当前事务，内存发布先于数据库同步。
  encode((*c)->cnode, bl);
  txc->t->set(PREFIX_COLL, stringify(cid), bl);
  r = 0;

 out:
  logger->tinc_with_max(l_bluestore_other_ops_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << cid << " bits " << bits << " = " << r << dendl;
  return r;
}

// 结合缓存与数据库枚举判断集合是否已空，避免误删仍有对象的集合。
int BlueStore::_remove_collection(TransContext *txc, const coll_t &cid,
				  CollectionRef *c)
{
  dout(15) << __func__ << " " << cid << dendl;
  auto start = mono_clock::now();
  int r;

  // 排除当前事务，只等待前序事务提交后再检查集合内容。
  (*c)->flush_all_but_last();
  {
    // 在集合表写锁内完成判空与摘除，阻止同名集合并发替换。
    std::unique_lock l(coll_lock);
    if (!*c) {
      r = -ENOENT;
      goto out;
    }
    size_t nonexistent_count = 0;
    ceph_assert((*c)->exists);
    // 缓存中发现有效对象即可拒绝删除，同时统计已不存在的占位节点。
    if ((*c)->onode_space.map_any([&](Onode* o) {
      if (o->exists) {
        dout(1) << __func__ << " " << o->oid << " " << o
	        << " exists in onode_map" << dendl;
          return true;
      }
      ++nonexistent_count;
      return false;
    })) {
      r = -ENOTEMPTY;
      goto out;
    }
    vector<ghobject_t> ls;
    ghobject_t next;
    // Enumerate onodes in db, up to nonexistent_count + 1
    // then check if all of them are marked as non-existent.
    // Bypass the check if (next != ghobject_t::get_max())
    // 多取一个对象，区分全部旧键都已有删除占位与仍有其他对象两种情况。
    r = _collection_list(c->get(), ghobject_t(), ghobject_t::get_max(),
                         nonexistent_count + 1, false, &ls, &next);
    if (r >= 0) {
      // If true mean collecton has more objects than nonexistent_count,
      // so bypass check.
      // 存在下一页时无法证明集合为空，当前页也需逐项核对缓存。
      bool exists = (!next.is_max());
      for (auto it = ls.begin(); !exists && it < ls.end(); ++it) {
        dout(10) << __func__ << " oid " << *it << dendl;
        auto onode = (*c)->onode_space.lookup(*it);
        // 只有缓存明确表示已删除时才能忽略数据库中尚存的旧键。
        exists = !onode || onode->exists;
        if (exists) {
          dout(1) << __func__ << " " << *it
	  << " exists in db, "
	  << (!onode ? "not present in ram" : "present in ram")
	  << dendl;
        }
      }
      // 确认没有存活对象后才进入实际摘除流程。
      if (!exists) {
        _do_remove_collection(txc, c);
        r = 0;
      } else {
        dout(10) << __func__ << " " << cid
                 << " is non-empty" << dendl;
	r = -ENOTEMPTY;
      }
    }
  }
out:
  logger->tinc_with_max(l_bluestore_remove_collection_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << cid << " = " << r << dendl;
  return r;
}

// 从活跃表摘除集合，保留引用供事务结束后的延迟回收。
void BlueStore::_do_remove_collection(TransContext *txc,
				      CollectionRef *c)
{
  coll_map.erase((*c)->cid);
  txc->removed_collections.push_back(*c);
  (*c)->exists = false;
  // 排序器单独登记，防止同名集合重建时绕过尚未结束的事务。
  _osr_register_zombie((*c)->osr.get());
  txc->t->rmkey(PREFIX_COLL, stringify((*c)->cid));
  // 清空操作索引中的集合引用，后续操作不能沿用旧句柄。
  c->reset();
}

// 按新的归置组位数拆分集合，迁移缓存并更新源集合记录。
int BlueStore::_split_collection(TransContext *txc,
				CollectionRef& c,
				CollectionRef& d,
				unsigned bits, int rem)
{
  dout(15) << __func__ << " " << c->cid << " to " << d->cid << " "
	   << " bits " << bits << dendl;
  auto start = mono_clock::now();
  // 依次锁住源和目标，防止对象在迁移期间按旧归属被修改。
  std::unique_lock l(c->lock);
  std::unique_lock l2(d->lock);
  int r;

  // flush all previous deferred writes on this sequencer.  this is a bit
  // heavyweight, but we need to make sure all deferred writes complete
  // before we split as the new collection's sequencer may need to order
  // this after those writes, and we don't bother with the complexity of
  // moving those TransContexts over to the new osr.
  // 当前事务仍在源队列中，只能等它之前的事务排尽。
  _osr_drain_preceding(txc);

  // move any cached items (onodes and referenced shared blobs) that will
  // belong to the child collection post-split.  leave everything else behind.
  // this may include things that don't strictly belong to the now-smaller
  // parent split, but the OSD will always send us a split for every new
  // child.

  spg_t pgid, dest_pgid;
  bool is_pg = c->cid.is_pg(&pgid);
  ceph_assert(is_pg);
  is_pg = d->cid.is_pg(&dest_pgid);
  ceph_assert(is_pg);

  // the destination should initially be empty.
  // 目标必须是按新位数准备好的空集合，不能混入旧缓存。
  ceph_assert(d->onode_space.empty());
  ceph_assert(d->shared_blob_set.empty());
  ceph_assert(d->cnode.bits == bits);

  // 先按目标边界迁移缓存，再缩小源集合的覆盖范围。
  c->split_cache(d.get());

  // adjust bits.  note that this will be redundant for all but the first
  // split call for this parent (first child).
  c->cnode.bits = bits;
  ceph_assert(d->cnode.bits == bits);
  r = 0;

  bufferlist bl;
  // 目标位数已在创建时设置，此处只重写源集合元数据。
  encode(c->cnode, bl);
  txc->t->set(PREFIX_COLL, stringify(c->cid), bl);

  logger->tinc_with_max(l_bluestore_split_collection_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << c->cid << " to " << d->cid << " "
	   << " bits " << bits << " = " << r << dendl;
  return r;
}

// 合并时先排尽源队列，再将对象缓存移交给覆盖范围扩大的目标。
int BlueStore::_merge_collection(
  TransContext *txc,
  CollectionRef *c,
  CollectionRef& d,
  unsigned bits)
{
  dout(15) << __func__ << " " << (*c)->cid << " to " << d->cid
	   << " bits " << bits << dendl;
  auto start = mono_clock::now();
  // 同时持有源与目标写锁，使位数变化和缓存迁移对集合读写互斥。
  std::unique_lock l((*c)->lock);
  std::unique_lock l2(d->lock);
  int r;

  coll_t cid = (*c)->cid;

  // flush all previous deferred writes on the source collection to ensure
  // that all deferred writes complete before we merge as the target collection's
  // sequencer may need to order new ops after those writes.

  // 合并需要等待源排序器整体排空，避免旧写仍在访问迁移中的缓存。
  _osr_drain((*c)->osr.get());

  // move any cached items (onodes and referenced shared blobs) that will
  // belong to the child collection post-split.  leave everything else behind.
  // this may include things that don't strictly belong to the now-smaller
  // parent split, but the OSD will always send us a split for every new
  // child.

  spg_t pgid, dest_pgid;
  bool is_pg = cid.is_pg(&pgid);
  ceph_assert(is_pg);
  is_pg = d->cid.is_pg(&dest_pgid);
  ceph_assert(is_pg);

  // adjust bits.  note that this will be redundant for all but the first
  // merge call for the parent/target.
  // 先扩大目标覆盖范围，迁移时才能接收待合并集合的全部对象。
  d->cnode.bits = bits;

  // behavior depends on target (d) bits, so this after that is updated.
  (*c)->split_cache(d.get());

  // remove source collection
  {
    // 修改全局集合表时再取表锁，删除源记录并保留其回收引用。
    std::unique_lock l3(coll_lock);
    _do_remove_collection(txc, c);
  }

  r = 0;

  bufferlist bl;
  // 目标的新边界与源集合删除一起写入当前事务。
  encode(d->cnode, bl);
  txc->t->set(PREFIX_COLL, stringify(d->cid), bl);

  logger->tinc_with_max(l_bluestore_merge_collection_lat, mono_clock::now() - start);
  dout(10) << __func__ << " " << cid << " to " << d->cid << " "
	   << " bits " << bits << " = " << r << dendl;
  return r;
}

std::pair<size_t, size_t> BlueStore::_trim_slow_op_event_queue(
  mono_clock::time_point cur_time)
{
  ceph_assert(ceph_mutex_is_locked(qlock));
  auto warn_duration = std::chrono::seconds(cct->_conf->bluestore_slow_ops_warn_lifetime);
  while (!slow_op_event_queue.empty() && 
    ((slow_op_event_queue.front().first < cur_time - warn_duration) ||
      (slow_op_event_count > cct->_conf->bluestore_slow_ops_warn_threshold) ||
        (slow_scrub_op_event_count > cct->_conf->bluestore_slow_scrub_ops_warn_threshold))) {
      if (!slow_op_event_queue.front().second) {
        slow_op_event_count--;
        logger->dec(l_bluestore_slow_op_normal_count);
      } else {
        slow_scrub_op_event_count--;
        logger->dec(l_bluestore_slow_op_scrub_count);
      }
      slow_op_event_queue.pop();
  }
  return {slow_op_event_count, slow_scrub_op_event_count};
}

void BlueStore::_add_slow_op_event() {
  if (!cct->_conf->bluestore_slow_ops_warn_threshold) {
    return;
  }
  std::lock_guard lock(qlock);
  auto cur_time = mono_clock::now();
  slow_op_event_queue.push({cur_time, false});
  slow_op_event_count++;
  logger->inc(l_bluestore_slow_op_normal_count);
  _trim_slow_op_event_queue(cur_time);
}

void BlueStore::_add_slow_scrub_op_event() {
  if (!cct->_conf->bluestore_slow_scrub_ops_warn_threshold) {
    return;
  }
  std::lock_guard lock(qlock);
  auto cur_time = mono_clock::now();
  slow_op_event_queue.push({cur_time, true});
  slow_scrub_op_event_count++;
  logger->inc(l_bluestore_slow_op_scrub_count);
  _trim_slow_op_event_queue(cur_time);
}

bluestore::OnodeRef BlueStore::debug_get_onode(const coll_t& cid, const ghobject_t& hoid)
{
  std::shared_lock l(coll_lock);
  auto cp = coll_map.find(cid);
  if (cp == coll_map.end())
    return OnodeRef();
  auto& c = cp->second;
  std::shared_lock ll(c->lock);
  OnodeRef o = c->get_onode(hoid, false);
  return o;
}

void BlueStore::debug_punch_hole(
  CollectionRef& c,
  OnodeRef& o,
  uint32_t off,
  uint32_t len)
{
  BlueStore::TransContext txc(cct, c.get(), nullptr, nullptr);
  BlueStore::WriteContext wctx;
  o->extent_map.punch_hole(c, off, len, &wctx.old_extents);
  _wctx_finish(&txc, c, o, &wctx, nullptr);
}

void BlueStore::debug_punch_hole_2(
  CollectionRef& c,
  OnodeRef& o,
  uint32_t offset,
  uint32_t length,
  PExtentVector& released,
  std::vector<BlobRef>& pruned_blobs,
  std::set<SharedBlobRef>& shared_changed,
  volatile_statfs& statfs_delta)
{
  o->extent_map.punch_hole_2(c.get(), o, offset, length, released,
    pruned_blobs, shared_changed, statfs_delta);
}

void BlueStore::log_latency(
  const char* name,
  int idx,
  const ceph::timespan& l,
  double lat_threshold,
  const char* info,
  int idx2)
{
  logger->tinc_with_max(idx, l);
  if (lat_threshold > 0.0 &&
      l >= make_timespan(lat_threshold)) {
    dout(0) << __func__ << " slow operation observed for " << name
      << ", latency = " << l
      << info
      << dendl;
    _add_slow_op_event();
    if (idx2 > l_bluestore_first && idx2 < l_bluestore_last) {
      logger->inc(idx2);
    }
  }
}

void BlueStore::log_latency_scrub(
  const char* name,
  int idx,
  const ceph::timespan& l,
  double lat_threshold,
  const char* info,
  int idx2)
{
  logger->tinc_with_max(idx, l);
  if (lat_threshold > 0.0 &&
      l >= make_timespan(lat_threshold)) {
    dout(0) << __func__ << " slow operation observed in scrub for " << name
      << ", latency = " << l
      << info
      << dendl;
    _add_slow_scrub_op_event();
    if (idx2 > l_bluestore_first && idx2 < l_bluestore_last) {
      logger->inc(idx2);
    }
  }
}

void BlueStore::log_latency_fn(
  const char* name,
  int idx,
  const ceph::timespan& l,
  double lat_threshold,
  std::function<string (const ceph::timespan& lat)> fn,
  int idx2)
{
  logger->tinc_with_max(idx, l);
  if (lat_threshold > 0.0 &&
      l >= make_timespan(lat_threshold)) {
    dout(0) << __func__ << " slow operation observed for " << name
      << ", latency = " << l
      << fn(l)
      << dendl;
    _add_slow_op_event();
    if (idx2 > l_bluestore_first && idx2 < l_bluestore_last) {
      logger->inc(idx2);
    }
  }
}

void BlueStore::log_latency_fn_scrub(
  const char* name,
  int idx,
  const ceph::timespan& l,
  double lat_threshold,
  std::function<string (const ceph::timespan& lat)> fn,
  int idx2)
{
  logger->tinc_with_max(idx, l);
  if (lat_threshold > 0.0 &&
      l >= make_timespan(lat_threshold)) {
    dout(0) << __func__ << " slow operation observed in scrub for " << name
      << ", latency = " << l
      << fn(l)
      << dendl;
    _add_slow_scrub_op_event();
    if (idx2 > l_bluestore_first && idx2 < l_bluestore_last) {
      logger->inc(idx2);
    }
  }
}

#if defined(WITH_LTTNG)
static bool txc_tracepoints_enabled()
{
#if defined(WITH_EVENTTRACE)
  return true;
#else
  return tracepoint_enabled(bluestore, transaction_initial_state) ||
    tracepoint_enabled(bluestore, transaction_initial_state_rocksdb) ||
    tracepoint_enabled(bluestore, transaction_state_duration) ||
    tracepoint_enabled(bluestore, transaction_kv_submit_latency) ||
    tracepoint_enabled(bluestore, transaction_kv_sync_latency) ||
    tracepoint_enabled(bluestore, transaction_commit_latency) ||
    tracepoint_enabled(bluestore, transaction_total_duration);
#endif
}

void BlueStore::BlueStoreThrottle::emit_initial_tracepoint(
  KeyValueDB &db,
  TransContext &txc,
  mono_clock::time_point start_throttle_acquire)
{
  pending_kv_ios += txc.ios;
  if (txc.deferred_txn) {
    pending_deferred_ios += txc.ios;
  }

  if (!txc_tracepoints_enabled()) {
    return;
  }

  uint64_t started = 0;
  uint64_t completed = 0;
  if (should_trace(&started, &completed)) {
    txc.tracing = true;
    tracepoint(
      bluestore,
      transaction_initial_state,
      txc.osr->get_sequencer_id(),
      (uint64_t)&txc,
      throttle_bytes.get_current(),
      throttle_deferred_bytes.get_current(),
      pending_kv_ios,
      pending_deferred_ios,
      started,
      completed,
      ceph::to_seconds<double>(mono_clock::now() - start_throttle_acquire));

    if (tracepoint_enabled(bluestore, transaction_initial_state_rocksdb)) {
      uint64_t rocksdb_base_level = 0,
        rocksdb_estimate_pending_compaction_bytes = 0,
        rocksdb_cur_size_all_mem_tables = 0,
        rocksdb_compaction_pending = 0,
        rocksdb_mem_table_flush_pending = 0,
        rocksdb_num_running_compactions = 0,
        rocksdb_num_running_flushes = 0,
        rocksdb_actual_delayed_write_rate = 0;
      db.get_property(
        "rocksdb.base-level",
        &rocksdb_base_level);
      db.get_property(
        "rocksdb.estimate-pending-compaction-bytes",
        &rocksdb_estimate_pending_compaction_bytes);
      db.get_property(
        "rocksdb.cur-size-all-mem-tables",
        &rocksdb_cur_size_all_mem_tables);
      db.get_property(
        "rocksdb.compaction-pending",
        &rocksdb_compaction_pending);
      db.get_property(
        "rocksdb.mem-table-flush-pending",
        &rocksdb_mem_table_flush_pending);
      db.get_property(
        "rocksdb.num-running-compactions",
        &rocksdb_num_running_compactions);
      db.get_property(
        "rocksdb.num-running-flushes",
        &rocksdb_num_running_flushes);
      db.get_property(
        "rocksdb.actual-delayed-write-rate",
        &rocksdb_actual_delayed_write_rate);
      do_tracepoint(
        bluestore,
        transaction_initial_state_rocksdb,
        txc.osr->get_sequencer_id(),
        (uint64_t)&txc,
        rocksdb_base_level,
        rocksdb_estimate_pending_compaction_bytes,
        rocksdb_cur_size_all_mem_tables,
        rocksdb_compaction_pending,
        rocksdb_mem_table_flush_pending,
        rocksdb_num_running_compactions,
        rocksdb_num_running_flushes,
        rocksdb_actual_delayed_write_rate);
    }
  }
}
#endif

mono_clock::duration BlueStore::BlueStoreThrottle::log_state_latency(
  TransContext &txc, PerfCounters *logger, int state)
{
  mono_clock::time_point now = mono_clock::now();
  mono_clock::duration lat = now - txc.last_stamp;
  logger->tinc_with_max(state, lat);
#if defined(WITH_LTTNG)
  if (txc.tracing &&
      state >= l_bluestore_state_prepare_lat &&
      state <= l_bluestore_state_done_lat) {
    OID_ELAPSED("", lat.to_nsec() / 1000.0, txc.get_state_latency_name(state));
    tracepoint(
      bluestore,
      transaction_state_duration,
      txc.osr->get_sequencer_id(),
      (uint64_t)&txc,
      state,
      ceph::to_seconds<double>(lat));
  }
#endif
  txc.last_stamp = now;
  return lat;
}

// 先取得普通额度，仅对延迟写额度使用非阻塞尝试。
bool BlueStore::BlueStoreThrottle::try_start_transaction(
  KeyValueDB &db,
  TransContext &txc,
  mono_clock::time_point start_throttle_acquire)
{
  {
    std::lock_guard l(lock);
    auto cost0 = throttle_bytes.get_current();
    if (std::cmp_greater(cost0 + txc.cost, bytes_observed_max)) {
      bytes_observed_max = cost0 + txc.cost;
      bytes_max_ts = ceph_clock_now();
    }
    auto txcs = ++transactions;
    if (txcs > transactions_observed_max) {
      transactions_observed_max = txcs;
      transactions_max_ts = ceph_clock_now();
    }
  }

  // 普通额度这里就可能阻塞，函数名中的尝试只针对下一项。
  throttle_bytes.get(txc.cost);

  // 无延迟日志时无需第二份额度，申请失败时仍持有普通额度。
  if (!txc.deferred_txn || throttle_deferred_bytes.get_or_fail(txc.cost)) {
    emit_initial_tracepoint(db, txc, start_throttle_acquire);
    return true;
  } else {
    return false;
  }
}

// 调用方已推动旧延迟批次提交，此处只等待尚缺的延迟写额度。
void BlueStore::BlueStoreThrottle::finish_start_transaction(
  KeyValueDB &db,
  TransContext &txc,
  mono_clock::time_point start_throttle_acquire)
{
  ceph_assert(txc.deferred_txn);
  // 按同一事务成本申请，设备完成后由延迟写回调归还。
  throttle_deferred_bytes.get(txc.cost);
  emit_initial_tracepoint(db, txc, start_throttle_acquire);
}

#if defined(WITH_LTTNG)
void BlueStore::BlueStoreThrottle::complete_kv(TransContext &txc)
{
  pending_kv_ios -= 1;
  if (txc_tracepoints_enabled()) {
    ios_completed_since_last_traced++;
  }
  if (txc.tracing) {
    tracepoint(
      bluestore,
      transaction_commit_latency,
      txc.osr->get_sequencer_id(),
      (uint64_t)&txc,
      ceph::to_seconds<double>(mono_clock::now() - txc.start));
  }
}
#endif

#if defined(WITH_LTTNG)
void BlueStore::BlueStoreThrottle::complete(TransContext &txc)
{
  if (txc.deferred_txn) {
    pending_deferred_ios -= 1;
  }
  if (txc.tracing) {
    mono_clock::time_point now = mono_clock::now();
    mono_clock::duration lat = now - txc.start;
    tracepoint(
      bluestore,
      transaction_total_duration,
      txc.osr->get_sequencer_id(),
      (uint64_t)&txc,
      ceph::to_seconds<double>(lat));
  }
}
#endif

const string prefix_onode = "o";
const string prefix_onode_shard = "x";
const string prefix_other = "Z";
//Itrerates through the db and collects the stats
void BlueStore::generate_db_histogram(Formatter *f)
{
  if (db == nullptr) {
    return;
  }

  //globals
  uint64_t num_onodes = 0;
  uint64_t num_shards = 0;
  uint64_t num_super = 0;
  uint64_t num_coll = 0;
  uint64_t num_omap = 0;
  uint64_t num_pgmeta_omap = 0;
  uint64_t num_deferred = 0;
  uint64_t num_alloc = 0;
  uint64_t num_stat = 0;
  uint64_t num_others = 0;
  uint64_t num_shared_shards = 0;
  size_t max_key_size =0, max_value_size = 0;
  uint64_t total_key_size = 0, total_value_size = 0;
  size_t key_size = 0, value_size = 0;
  KeyValueHistogram hist;

  auto start = coarse_mono_clock::now();

  KeyValueDB::WholeSpaceIterator iter = db->get_wholespace_iterator();
  iter->seek_to_first();
  while (iter->valid()) {
    dout(30) << __func__ << " Key: " << iter->key() << dendl;
    key_size = iter->key_size();
    value_size = iter->value_size();
    hist.value_hist[hist.get_value_slab(value_size)]++;
    max_key_size = std::max(max_key_size, key_size);
    max_value_size = std::max(max_value_size, value_size);
    total_key_size += key_size;
    total_value_size += value_size;

    pair<string,string> key(iter->raw_key());

    if (key.first == PREFIX_SUPER) {
	hist.update_hist_entry(hist.key_hist, PREFIX_SUPER, key_size, value_size);
	num_super++;
    } else if (key.first == PREFIX_STAT) {
	hist.update_hist_entry(hist.key_hist, PREFIX_STAT, key_size, value_size);
	num_stat++;
    } else if (key.first == PREFIX_COLL) {
	hist.update_hist_entry(hist.key_hist, PREFIX_COLL, key_size, value_size);
	num_coll++;
    } else if (key.first == PREFIX_OBJ) {
      if (key.second.back() == ONODE_KEY_SUFFIX) {
	hist.update_hist_entry(hist.key_hist, prefix_onode, key_size, value_size);
	num_onodes++;
      } else {
	hist.update_hist_entry(hist.key_hist, prefix_onode_shard, key_size, value_size);
	num_shards++;
      }
    } else if (key.first == PREFIX_OMAP) {
	hist.update_hist_entry(hist.key_hist, PREFIX_OMAP, key_size, value_size);
	num_omap++;
    } else if (key.first == PREFIX_PERPOOL_OMAP) {
	hist.update_hist_entry(hist.key_hist, PREFIX_PERPOOL_OMAP, key_size, value_size);
	num_omap++;
    } else if (key.first == PREFIX_PERPG_OMAP) {
	hist.update_hist_entry(hist.key_hist, PREFIX_PERPG_OMAP, key_size, value_size);
	num_omap++;
    } else if (key.first == PREFIX_PGMETA_OMAP) {
	hist.update_hist_entry(hist.key_hist, PREFIX_PGMETA_OMAP, key_size, value_size);
	num_pgmeta_omap++;
    } else if (key.first == PREFIX_DEFERRED) {
	hist.update_hist_entry(hist.key_hist, PREFIX_DEFERRED, key_size, value_size);
	num_deferred++;
    } else if (key.first == PREFIX_ALLOC || key.first == PREFIX_ALLOC_BITMAP) {
	hist.update_hist_entry(hist.key_hist, PREFIX_ALLOC, key_size, value_size);
	num_alloc++;
    } else if (key.first == PREFIX_SHARED_BLOB) {
	hist.update_hist_entry(hist.key_hist, PREFIX_SHARED_BLOB, key_size, value_size);
	num_shared_shards++;
    } else {
	hist.update_hist_entry(hist.key_hist, prefix_other, key_size, value_size);
	num_others++;
    }
    iter->next();
  }

  ceph::timespan duration = coarse_mono_clock::now() - start;
  f->open_object_section("rocksdb_key_value_stats");
  f->dump_unsigned("num_onodes", num_onodes);
  f->dump_unsigned("num_shards", num_shards);
  f->dump_unsigned("num_super", num_super);
  f->dump_unsigned("num_coll", num_coll);
  f->dump_unsigned("num_omap", num_omap);
  f->dump_unsigned("num_pgmeta_omap", num_pgmeta_omap);
  f->dump_unsigned("num_deferred", num_deferred);
  f->dump_unsigned("num_alloc", num_alloc);
  f->dump_unsigned("num_stat", num_stat);
  f->dump_unsigned("num_shared_shards", num_shared_shards);
  f->dump_unsigned("num_others", num_others);
  f->dump_unsigned("max_key_size", max_key_size);
  f->dump_unsigned("max_value_size", max_value_size);
  f->dump_unsigned("total_key_size", total_key_size);
  f->dump_unsigned("total_value_size", total_value_size);
  f->close_section();

  hist.dump(f);

  dout(20) << __func__ << " finished in " << duration << " seconds" << dendl;

}

// 关闭时先清空数据缓存，再释放持有映射和共享引用的对象节点。
void BlueStore::_shutdown_cache()
{
  dout(10) << __func__ << dendl;
  for (auto i : buffer_cache_shards) {
    i->flush();
    ceph_assert(i->empty());
  }
  for (auto& p : coll_map) {
    // Clear deferred write buffers before clearing up Onodes
    // 在集合写锁下清理节点，随后检查是否仍有共享块或额外集合引用。
    std::unique_lock l(p.second->lock);

    p.second->onode_space.clear();
    if (!p.second->shared_blob_set.empty()) {
      derr << __func__ << " stray shared blobs on " << p.first << dendl;
      p.second->shared_blob_set.dump<0>(cct);
    }
    ceph_assert(p.second->onode_space.empty());
    ceph_assert(p.second->shared_blob_set.empty());
    ceph_assert(p.second->get_nref() == 1);
  }
  coll_map.clear();
  for (auto i : onode_cache_shards) {
    ceph_assert(i->empty());
  }
  ceph_assert(Buffer::total == 0);
}

// For external caller.
// We use a best-effort policy instead, e.g.,
// we don't care if there are still some pinned onodes/data in the cache
// after this command is completed.
int BlueStore::flush_cache(ostream *os)
{
  dout(10) << __func__ << dendl;
  for (auto i : onode_cache_shards) {
    i->flush();
  }
  for (auto i : buffer_cache_shards) {
    i->flush();
  }

  return 0;
}

// 将已确认是空洞的首尾字节补零，构成对齐写入数据。
void BlueStore::_apply_padding(uint64_t head_pad,
			       uint64_t tail_pad,
			       bufferlist& padded)
{
  if (head_pad) {
    padded.prepend_zero(head_pad);
  }
  if (tail_pad) {
    padded.append_zero(tail_pad);
  }
  if (head_pad || tail_pad) {
    dout(20) << __func__ << "  can pad head 0x" << std::hex << head_pad
	      << " tail 0x" << tail_pad << std::dec << dendl;
    logger->inc(l_bluestore_write_pad_bytes, head_pad + tail_pad);
  }
}

// 汇总对象映射后编码主记录，确保分片索引与本次写出的分片一致。
void BlueStore::_record_onode(OnodeRef& o, KeyValueDB::Transaction &txn)
{
  // finalize extent_map shards
  // 先尝试按现有边界更新，再按编码结果判断是否需要重新分片。
  o->extent_map.update(txn, false);
  if (o->extent_map.needs_reshard()) {
    // 按对象分段约束重新划分，并强制写回新的分片布局。
    o->extent_map.reshard(db, txn, o->onode.segment_size);
    o->extent_map.update(txn, true);
    if (o->extent_map.needs_reshard()) {
      dout(20) << __func__ << " warning: still wants reshard, check options?"
		<< dendl;
      // 第二次仍请求调整时清除请求，本次不会无限重复分片。
      o->extent_map.clear_needs_reshard();
    }
    logger->inc(l_bluestore_onode_reshard);
  }

  // bound encode
  size_t bound = 0;
  uint64_t flag = segment_size != 0 ? 0 : bluestore_onode_t::FLAG_DEBUG_FORCE_V2;
  // 预估主记录与跨分片块编码容量，分配时一次留足空间。
  denc(o->onode, bound, flag);
  o->extent_map.bound_encode_spanning_blobs(bound);
  // 无外部分片时逻辑映射直接存入主记录。
  if (o->onode.extent_map_shards.empty()) {
    denc(o->extent_map.inline_bl, bound);
  }

  // encode
  bufferlist bl;
  unsigned onode_part, blob_part, extent_part;
  {
    auto p = bl.get_contiguous_appender(bound, true);
    // 按估算时相同的格式写入对象元数据，再编码跨分片引用的块。
    denc(o->onode, p, flag);
    onode_part = p.get_logical_offset();
    o->extent_map.encode_spanning_blobs(p);
    blob_part = p.get_logical_offset() - onode_part;
    // 只有未分片的对象才追加内联映射内容。
    if (o->onode.extent_map_shards.empty()) {
      denc(o->extent_map.inline_bl, p);
    }
    extent_part = p.get_logical_offset() - onode_part - blob_part;
  }

  dout(20) << __func__  << " onode " << o->oid << " is " << bl.length()
	    << " (" << onode_part << " bytes onode + "
	    << blob_part << " bytes spanning blobs + "
	    << extent_part << " bytes inline extents)"
	    << dendl;


  // 以包含二进制字段的完整键和显式长度写入当前数据库事务。
  txn->set(PREFIX_OBJ, o->key.c_str(), o->key.size(), bl);
}

void BlueStore::_log_alerts(osd_alert_list_t& alerts)
{
  std::lock_guard l(qlock);
  size_t used = bluefs && bluefs_layout.shared_bdev == BlueFS::BDEV_SLOW ?
    bluefs->get_used(BlueFS::BDEV_SLOW) : 0;
  if (used > 0) {
      auto db_used = bluefs->get_used(BlueFS::BDEV_DB);
      auto db_total = bluefs->get_block_device_size(BlueFS::BDEV_DB);
      ostringstream ss;
      ss << "spilled over " << byte_u_t(used)
         << " metadata from 'db' device (" << byte_u_t(db_used)
         << " used of " << byte_u_t(db_total) << ") to slow device";
      spillover_alert = ss.str();
  } else if (!spillover_alert.empty()){
    spillover_alert.clear();
  }
  // CHECK: BlueFS usage relative to main device size
  if (bluefs) {
    uint64_t db_used = bluefs->get_used(BlueFS::BDEV_DB);
    uint64_t wal_used = bluefs->get_used(BlueFS::BDEV_WAL);
    uint64_t slow_used = bluefs->get_used(BlueFS::BDEV_SLOW);
    uint64_t main_size = bdev->get_size();

    if (main_size > 0) {
      uint64_t total_bluefs_usage = db_used + wal_used + slow_used;
      double ratio = static_cast<double>(total_bluefs_usage) /
                     static_cast<double>(main_size);
      double warn_ratio =
        cct->_conf.get_val<double>("bluestore_bluefs_warn_ratio");

      if (ratio > warn_ratio) {
        ostringstream ss;
        ss << "BlueFS usage (" << byte_u_t(total_bluefs_usage)
           << ") exceeds " << std::fixed << std::setprecision(4)
           << (warn_ratio * 100.0) << "% of main device ("
           << byte_u_t(main_size) << ", "
           << std::fixed << std::setprecision(2)
           << ratio * 100.0 << "%)";
        alerts.emplace("BLUESTORE_BLUEFS_OVERSIZED", ss.str());
      }
    }
  }
  if (cct->_conf->bluestore_slow_ops_warn_threshold) {
    auto [qsize, scrub_qsize] = _trim_slow_op_event_queue(mono_clock::now());
    if (qsize >= cct->_conf->bluestore_slow_ops_warn_threshold ||
        scrub_qsize >= cct->_conf->bluestore_slow_scrub_ops_warn_threshold) {
      ostringstream ss;
      ss << "observed slow operation indications in BlueStore";
      alerts.emplace("BLUESTORE_SLOW_OP_ALERT", ss.str());
    }
  }
  bdev->collect_alerts(alerts, "BLOCK");
  bluefs->collect_alerts(alerts);
  if (!spurious_read_errors_alert.empty() &&
      cct->_conf->bluestore_warn_on_spurious_read_errors) {
    alerts.emplace(
      "BLUESTORE_SPURIOUS_READ_ERRORS",
      spurious_read_errors_alert);
  }
  if (!disk_size_mismatch_alert.empty()) {
    alerts.emplace(
      "BLUESTORE_DISK_SIZE_MISMATCH",
      disk_size_mismatch_alert);
  }
  if (!legacy_statfs_alert.empty()) {
    alerts.emplace(
      "BLUESTORE_LEGACY_STATFS",
      legacy_statfs_alert);
  }
  if (!spillover_alert.empty() &&
      cct->_conf->bluestore_warn_on_bluefs_spillover) {
    alerts.emplace(
      "BLUEFS_SPILLOVER",
      spillover_alert);
  }
  if (!no_per_pg_omap_alert.empty()) {
    alerts.emplace(
      "BLUESTORE_NO_PER_PG_OMAP",
      no_per_pg_omap_alert);
  }
  if (!no_per_pool_omap_alert.empty()) {
    alerts.emplace(
      "BLUESTORE_NO_PER_POOL_OMAP",
      no_per_pool_omap_alert);
  }
  if (!no_db_sharding_alert.empty()) {
    alerts.emplace(
      "BLUESTORE_NO_DB_SHARDING",
      no_db_sharding_alert);
  }
  if (!legacy_min_alloc_size_alert.empty()) {
    alerts.emplace(
      "BLUESTORE_LEGACY_MIN_ALLOC_SIZE",
      legacy_min_alloc_size_alert);
  }
  string s0(failed_cmode);

  if (!failed_compressors.empty()) {
    if (!s0.empty()) {
      s0 += ", ";
    }
    s0 += "unable to load:";
    bool first = true;
    for (auto& s : failed_compressors) {
      if (first) {
	first = false;
      } else {
	s0 += ", ";
      }
      s0 += s;
    }
    alerts.emplace(
      "BLUESTORE_NO_COMPRESSION",
      s0);
  }
  if (logger->get(l_bluestore_fragmentation) >
    cct->_conf.get_val<double>("bluestore_warn_on_free_fragmentation") * 1e6) {
    alerts.emplace("BLUESTORE_FREE_FRAGMENTATION",
      fmt::format("{0:.6f}", logger->get(l_bluestore_fragmentation) * 1e-6));
  }
  if (!ebd_health_alert.empty()) {
    std::string& v = alerts["EXTBLKDEV"];
    if (!v.empty()) {
      v += "; ";
    }
    v.append(ebd_health_alert);
  }
}

void BlueStore::_collect_allocation_stats(uint64_t need, uint32_t alloc_size,
                                          const PExtentVector& extents)
{
  if (alloc_size != min_alloc_size) {
    alloc_stats_count++;
    alloc_stats_fragments += extents.size();
    alloc_stats_size += need;
  }

  for (auto& e : extents) {
    logger->hinc(l_bluestore_allocate_hist, e.length, need);
  }
}

void BlueStore::_record_allocation_stats()
{
  // don't care about data consistency,
  // fields can be partially modified while making the tuple
  auto t0 = std::make_tuple(
    alloc_stats_count.exchange(0),
    alloc_stats_fragments.exchange(0),
    alloc_stats_size.exchange(0));

  dout(0) << " allocation stats probe "
    << probe_count << ":"
    << " cnt: " << std::get<0>(t0)
    << " frags: " << std::get<1>(t0)
    << " size: " << std::get<2>(t0)
    << dendl;


  //
  // Keep the history for probes from the power-of-two sequence:
  // -1, -2, -4, -8, -16
  // 
  size_t base = 1;
  for (auto& t : alloc_stats_history) {
    dout(0) << " probe -"
      << base + (probe_count % base) << ": "
      << std::get<0>(t)
      << ",  " << std::get<1>(t)
      << ", " << std::get<2>(t)
      << dendl;
    base <<= 1;
  }
  dout(0) << "------------" << dendl;

  ++ probe_count;

  for (ssize_t i = alloc_stats_history.size() - 1 ; i > 0 ; --i) {
    if ((probe_count % (1 << i)) == 0) {
      alloc_stats_history[i] = alloc_stats_history[i - 1];
    }
  }
  alloc_stats_history[0].swap(t0);
}

// ===========================================
// BlueStoreRepairer

size_t BlueStoreRepairer::StoreSpaceTracker::filter_out(
  const interval_set<uint64_t>& extents)
{
  ceph_assert(granularity); // initialized
  // can't call for the second time
  ceph_assert(!was_filtered_out);
  ceph_assert(collections_bfs.size() == objects_bfs.size());

  uint64_t prev_pos = 0;
  uint64_t npos = collections_bfs.size();

  bloom_vector collections_reduced;
  bloom_vector objects_reduced;

  for (auto e : extents) {
    if (e.second == 0) {
      continue;
    }
    uint64_t pos = max(e.first / granularity, prev_pos);
    uint64_t end_pos = 1 + (e.first + e.second - 1) / granularity;
    while (pos != npos && pos < end_pos)  {
        ceph_assert( collections_bfs[pos].element_count() ==
          objects_bfs[pos].element_count());
        if (collections_bfs[pos].element_count()) {
          collections_reduced.push_back(std::move(collections_bfs[pos]));
          objects_reduced.push_back(std::move(objects_bfs[pos]));
        }
        ++pos;
    }
    prev_pos = end_pos;
  }
  collections_reduced.swap(collections_bfs);
  objects_reduced.swap(objects_bfs);
  was_filtered_out = true;
  return collections_bfs.size();
}

bool BlueStoreRepairer::remove_key(KeyValueDB *db,
				   const string& prefix,
				   const string& key)
{
  std::lock_guard l(lock);
  if (!remove_key_txn) {
    remove_key_txn = db->get_transaction();
  }
  ++to_repair_cnt;
  remove_key_txn->rmkey(prefix, key);

  return true;
}

void BlueStoreRepairer::fix_per_pool_omap(KeyValueDB *db, int val)
{
  std::lock_guard l(lock); // possibly redundant
  ceph_assert(fix_per_pool_omap_txn == nullptr);
  fix_per_pool_omap_txn = db->get_transaction();
  ++to_repair_cnt;
  bufferlist bl;
  bl.append(stringify(val));
  fix_per_pool_omap_txn->set(PREFIX_SUPER, "per_pool_omap", bl);
}

bool BlueStoreRepairer::fix_shared_blob(
  KeyValueDB::Transaction txn,
  uint64_t sbid,
  bluestore_extent_ref_map_t* ref_map,
  size_t repaired)
{
  string key;
  get_shared_blob_key(sbid, &key);
  if (ref_map) {
    bluestore_shared_blob_t persistent(sbid, std::move(*ref_map));
    bufferlist bl;
    encode(persistent, bl);
    txn->set(PREFIX_SHARED_BLOB, key, bl);
  } else {
    txn->rmkey(PREFIX_SHARED_BLOB, key);
  }
  to_repair_cnt += repaired;
  return true;
}

bool BlueStoreRepairer::fix_statfs(KeyValueDB *db,
				   const string& key,
				   const store_statfs_t& new_statfs)
{
  std::lock_guard l(lock);
  if (!fix_statfs_txn) {
    fix_statfs_txn = db->get_transaction();
  }
  volatile_statfs vstatfs;
  vstatfs = new_statfs;
  bufferlist bl;
  vstatfs.encode(bl);
  ++to_repair_cnt;
  fix_statfs_txn->set(PREFIX_STAT, key, bl);
  return true;
}

bool BlueStoreRepairer::fix_leaked(KeyValueDB *db,
				   FreelistManager* fm,
				   uint64_t offset, uint64_t len)
{
  std::lock_guard l(lock);
  ceph_assert(!fm->is_null_manager());

  if (!fix_fm_leaked_txn) {
    fix_fm_leaked_txn = db->get_transaction();
  }
  ++to_repair_cnt;
  fm->release(offset, len, fix_fm_leaked_txn);
  return true;
}
bool BlueStoreRepairer::fix_false_free(KeyValueDB *db,
				       FreelistManager* fm,
				       uint64_t offset, uint64_t len)
{
  std::lock_guard l(lock);
  ceph_assert(!fm->is_null_manager());

  if (!fix_fm_false_free_txn) {
    fix_fm_false_free_txn = db->get_transaction();
  }
  ++to_repair_cnt;
  fm->allocate(offset, len, fix_fm_false_free_txn);
  return true;
}

bool BlueStoreRepairer::fix_spanning_blobs(
  KeyValueDB* db,
  std::function<void(KeyValueDB::Transaction)> f)
{
  std::lock_guard l(lock);
  if (!fix_onode_txn) {
    fix_onode_txn = db->get_transaction();
  }
  f(fix_onode_txn);
  ++to_repair_cnt;
  return true;
}

bool BlueStoreRepairer::preprocess_misreference(KeyValueDB *db)
{
  //NB: not for use in multithreading mode!!!
  if (misreferenced_extents.size()) {
    size_t n = space_usage_tracker.filter_out(misreferenced_extents);
    ceph_assert(n > 0);
    if (!fix_misreferences_txn) {
      fix_misreferences_txn = db->get_transaction();
    }
    return true;
  }
  return false;
}

unsigned BlueStoreRepairer::apply(KeyValueDB* db)
{
  //NB: not for use in multithreading mode!!!
  if (fix_per_pool_omap_txn) {
    auto ok = db->submit_transaction_sync(fix_per_pool_omap_txn) == 0;
    ceph_assert(ok);
    fix_per_pool_omap_txn = nullptr;
  }
  if (fix_fm_leaked_txn) {
    auto ok = db->submit_transaction_sync(fix_fm_leaked_txn) == 0;
    ceph_assert(ok);
    fix_fm_leaked_txn = nullptr;
  }
  if (fix_fm_false_free_txn) {
    auto ok = db->submit_transaction_sync(fix_fm_false_free_txn) == 0;
    ceph_assert(ok);
    fix_fm_false_free_txn = nullptr;
  }
  if (remove_key_txn) {
    auto ok = db->submit_transaction_sync(remove_key_txn) == 0;
    ceph_assert(ok);
    remove_key_txn = nullptr;
  }
  if (fix_misreferences_txn) {
    auto ok = db->submit_transaction_sync(fix_misreferences_txn) == 0;
    ceph_assert(ok);
    fix_misreferences_txn = nullptr;
  }
  if (fix_onode_txn) {
    auto ok = db->submit_transaction_sync(fix_onode_txn) == 0;
    ceph_assert(ok);
    fix_onode_txn = nullptr;
  }
  if (fix_shared_blob_txn) {
    auto ok = db->submit_transaction_sync(fix_shared_blob_txn) == 0;
    ceph_assert(ok);
    fix_shared_blob_txn = nullptr;
  }
  if (fix_statfs_txn) {
    auto ok = db->submit_transaction_sync(fix_statfs_txn) == 0;
    ceph_assert(ok);
    fix_statfs_txn = nullptr;
  }
  if (need_compact) {
    db->compact();
    need_compact = false;
  }
  unsigned repaired = to_repair_cnt;
  to_repair_cnt = 0;
  return repaired;
}

