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

#ifndef CEPH_OSD_BLUESTORE_BLUESTORE_TYPES_H
#define CEPH_OSD_BLUESTORE_BLUESTORE_TYPES_H

#include <bit>
#include <limits>
#include <ostream>
#include <type_traits>
#include <vector>
#include <array>
#include "include/mempool.h"
#include "include/interval_set.h"
#include "include/utime.h"
#include "compressor/Compressor.h"
#include "common/Checksummer.h"
#include "common/Formatter.h"
#include "include/ceph_hash.h"
#include "include/intarith.h" // for round_up_to()

#include "include/ceph_assert.h"

// Decode-failure tolerance for BlueStore fsck/repair (tracker #77325).
// Regular I/O still crashes on corrupt decode; a caller can opt in via
// throwing_guard to get ceph::buffer::malformed_input instead, so it can
// catch and report the failure rather than aborting.
namespace bluestore_decode {
// 解码失败策略按线程隔离，其他线程的正常读写仍沿用默认断言行为。
extern thread_local bool throw_on_failure;
struct throwing_guard {
  explicit throwing_guard(bool enable = true) : active(enable) {
    if (active) {
      ceph_assert(!throw_on_failure);
      throw_on_failure = true;
    }
  }
  ~throwing_guard() {
    if (active) {
      throw_on_failure = false;
    }
  }
private:
  bool active;
};
  // 把失败表达式及调用位置交给统一入口，由当前线程的策略决定是否抛出异常。
  void assert_fail(const char* assertion, const char* file,
                   int line, const char* func);
} // namespace bluestore_decode

// 只有使用此宏的检查才允许切换失败策略，普通断言仍按原路径终止。
#define ceph_assert_decode(expr)                                           \
  do {                                                                     \
    ((expr))                                                               \
    ? _CEPH_ASSERT_VOID_CAST (0)                                           \
      : ::bluestore_decode::assert_fail(__STRING(expr), __FILE__,          \
                                        __LINE__, __CEPH_ASSERT_FUNCTION); \
  } while (false)

namespace ceph {
  class Formatter;
}

struct store_statfs_t;
// 事务用有符号字节差量同时表达新增和回收，汇总后再发布空间统计。
struct volatile_statfs {
  // 枚举顺序也是持久化顺序，增减字段会影响逐槽解码。
  enum {
    // 按实际占用的设备空间记账，包含分配对齐开销。
    STATFS_ALLOCATED = 0,
    // 按对象逻辑区间记账，同一物理数据可被多处引用。
    STATFS_STORED,
    // 统计压缩区间对应的原始逻辑字节。
    STATFS_COMPRESSED_ORIGINAL,
    // 单独记录压缩后的有效长度，排除分配尾部填充。
    STATFS_COMPRESSED,
    // 只累计压缩数据占用的设备分配量。
    STATFS_COMPRESSED_ALLOCATED,
    STATFS_LAST
  };
  // 每个槽位独立累加，释放空间时相应差量可以为负。
  int64_t values[STATFS_LAST];
  // 新事务从全零差量开始。
  volatile_statfs() {
    memset(this, 0, sizeof(volatile_statfs));
  }
  // 丢弃所有槽位的旧值，供下一轮统计复用。
  void reset() {
    *this = volatile_statfs();
  }
  // 逐项判断能否省略本次统计更新。
  bool empty() const {
    for (size_t i = 0; i < STATFS_LAST; ++i) {
      // 任一项有变化就不能靠不同槽位的正负抵消跳过更新。
      if (values[i]) {
	return false;
      }
    }
    return true;
  }
  // 将五项计数写入通用空间统计结构。
  void publish(store_statfs_t* buf) const;

  // 按相同口径合并本次差量，保留其他事务已累计的值。
  volatile_statfs& operator+=(const volatile_statfs& other) {
    for (size_t i = 0; i < STATFS_LAST; ++i) {
      values[i] += other.values[i];
    }
    return *this;
  }
  // 分配或释放物理段时通过此引用调整设备用量。
  int64_t& allocated() {
    return values[STATFS_ALLOCATED];
  }
  // 增删逻辑映射时调整存储字节数。
  int64_t& stored() {
    return values[STATFS_STORED];
  }
  // 压缩前的引用长度随逻辑映射变化。
  int64_t& compressed_original() {
    return values[STATFS_COMPRESSED_ORIGINAL];
  }
  // 压缩载荷按实际编码长度增减。
  int64_t& compressed() {
    return values[STATFS_COMPRESSED];
  }
  // 对齐后的压缩分配量另计，便于区分填充开销。
  int64_t& compressed_allocated() {
    return values[STATFS_COMPRESSED_ALLOCATED];
  }
  // 读取设备分配总量或当前事务的分配差量。
  int64_t allocated() const {
    return values[STATFS_ALLOCATED];
  }
  // 读取对象逻辑数据量，空洞没有对应的数据映射。
  int64_t stored() const {
    return values[STATFS_STORED];
  }
  // 读取压缩数据还原后的逻辑计量。
  int64_t compressed_original() const {
    return values[STATFS_COMPRESSED_ORIGINAL];
  }
  // 读取压缩载荷的字节计量。
  int64_t compressed() const {
    return values[STATFS_COMPRESSED];
  }
  // 读取压缩数据对应的物理分配量。
  int64_t compressed_allocated() const {
    return values[STATFS_COMPRESSED_ALLOCATED];
  }
  // 从通用统计中取回这五项，忽略设备总容量等外部字段。
  volatile_statfs& operator=(const store_statfs_t& st);
  // 只有每种计量都一致才视为同一份统计。
  bool operator==(const volatile_statfs& rhs) const {
    return
      values[STATFS_ALLOCATED] == rhs.values[STATFS_ALLOCATED] &&
      values[STATFS_STORED] == rhs.values[STATFS_STORED] &&
      values[STATFS_COMPRESSED_ORIGINAL] == rhs.values[STATFS_COMPRESSED_ORIGINAL] &&
      values[STATFS_COMPRESSED] == rhs.values[STATFS_COMPRESSED] &&
      values[STATFS_COMPRESSED_ALLOCATED] == rhs.values[STATFS_COMPRESSED_ALLOCATED];
  }
  // 所有分项均为零才表示没有待计入的变化。
  bool is_empty() {
    return values[STATFS_ALLOCATED] == 0 &&
      values[STATFS_STORED] == 0 &&
      values[STATFS_COMPRESSED] == 0 &&
      values[STATFS_COMPRESSED_ORIGINAL] == 0 &&
      values[STATFS_COMPRESSED_ALLOCATED] == 0;
  }
  // 输入没有逐项标签，必须按写入时的槽位顺序读取。
  void decode(ceph::buffer::list::const_iterator& it) {
    using ceph::decode;
    for (size_t i = 0; i < STATFS_LAST; i++) {
      decode(values[i], it);
    }
  }

  // 逐个编码有符号计数，避免依赖结构体的内存布局。
  void encode(ceph::buffer::list& bl) {
    using ceph::encode;
    for (size_t i = 0; i < STATFS_LAST; i++) {
      encode(values[i], bl);
    }
  }
};

std::ostream& operator<<(std::ostream& out, const volatile_statfs& s);

struct bluestore_stats_t
{
  uint64_t num_objects = 0;
  uint64_t num_sharded_objects = 0;
  uint64_t num_extents = 0;
  uint64_t num_blobs = 0;
  uint64_t num_spanning_blobs = 0;
  uint64_t num_shared_blobs = 0;
  uint64_t warnings_found = 0;
  uint64_t errors_found = 0;

  void dump(ceph::Formatter* f) const;
  friend std::ostream& operator<<(std::ostream& out, const bluestore_stats_t& s);
};


// 标签同时保存可直接辨认的设备归属和带版本的二进制元数据。
/// label for block device
struct bluestore_bdev_label_t {
  // 同一 OSD 的设备通过此标识核对归属。
  uuid_d osd_uuid;     ///< osd uuid
  // 记录标签所描述的设备字节数，实际设备大小由块设备接口另取。
  uint64_t size = 0;   ///< device size
  // 保留创建设备标签时的时间。
  utime_t btime;       ///< birth time
  // 区分主设备及数据库、日志等设备用途。
  std::string description;  ///< device description

  // 版本二起携带键值元数据，供对象存储读写元信息。
  std::map<std::string,std::string> meta; ///< {read,write}_meta() content from ObjectStore

  // 向缓冲区追加标签主体，校验码和块填充由设备写入方追加。
  void encode(ceph::buffer::list& bl) const;
  // 从标签开头消费固定前缀，再按记录版本恢复字段。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<bluestore_bdev_label_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(bluestore_bdev_label_t)

std::ostream& operator<<(std::ostream& out, const bluestore_bdev_label_t& l);

// 集合记录保存划分对象哈希范围所需的有效位数。
/// collection metadata
struct bluestore_cnode_t {
  // 分裂集合时据此判断哪些哈希位参与归属判定。
  uint32_t bits;   ///< how many bits of coll pgid are significant

  // 默认零位不对哈希前缀施加额外限制。
  explicit bluestore_cnode_t(int b=0) : bits(b) {}

  // 版本一的集合值只编码有效位数，集合标识由键提供。
  DENC(bluestore_cnode_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.bits, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<bluestore_cnode_t> generate_test_instances();
};
WRITE_CLASS_DENC(bluestore_cnode_t)

std::ostream& operator<<(std::ostream& out, const bluestore_cnode_t& l);

// 用起点和字节长度描述半开区间，允许地址与长度采用不同位宽。
template <typename OFFS_TYPE, typename LEN_TYPE>
struct bluestore_interval_t
{
  // 全一地址表示没有设备映射，仍须保留其覆盖长度。
  static constexpr uint64_t INVALID_OFFSET = ~0ull;

  // 起点零是合法地址，不能用来表示空洞。
  OFFS_TYPE offset = 0;
  // 长度也参与后续区间的相对位置计算。
  LEN_TYPE length = 0;

  // 默认构造得到从零开始的空区间。
  bluestore_interval_t(){}
  // 调用方需确保起点和长度适合目标字段位宽。
  bluestore_interval_t(uint64_t o, uint64_t l) : offset(o), length(l) {}

  // 只检查地址哨兵，长度为零与无映射是两个判断。
  bool is_valid() const {
    return offset != INVALID_OFFSET;
  }
  // 有效区间返回右开端点，空洞保留哨兵以免地址加法回绕。
  uint64_t end() const {
    return offset != INVALID_OFFSET ? offset + length : INVALID_OFFSET;
  }

  // 起点与覆盖长度都相同才表示同一区间。
  bool operator==(const bluestore_interval_t& other) const {
    return offset == other.offset && length == other.length;
  }

};

// 物理段用六十四位设备字节地址和三十二位字节长度描述。
/// pextent: physical extent
struct bluestore_pextent_t : public bluestore_interval_t<uint64_t, uint32_t> 
{
  // 为解码预留尚未填入地址和长度的槽位。
  bluestore_pextent_t() {}
  // 按设备地址和跨度建立映射，也可传入空洞哨兵。
  bluestore_pextent_t(uint64_t o, uint64_t l) : bluestore_interval_t(o, l) {}
  // 从通用区间复制边界，不改变地址坐标。
  bluestore_pextent_t(const bluestore_interval_t &ext) :
    bluestore_interval_t(ext.offset, ext.length) {}

  // 地址采用块地址编码，长度利用低位连续零压缩对齐值。
  DENC(bluestore_pextent_t, v, p) {
    denc_lba(v.offset, p);
    denc_varint_lowz(v.length, p);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<bluestore_pextent_t> generate_test_instances();
};
WRITE_CLASS_DENC(bluestore_pextent_t)

std::ostream& operator<<(std::ostream& out, const bluestore_pextent_t& o);

// 同一容器也承载待释放区间，偏移坐标由具体接口约定。
typedef mempool::bluestore_cache_other::vector<bluestore_pextent_t> PExtentVector;

// 为物理段序列定制连续缓冲区编码，元素个数决定总长度。
template<>
struct denc_traits<PExtentVector> {
  static constexpr bool supported = true;
  static constexpr bool bounded = false;
  static constexpr bool featured = false;
  static constexpr bool need_contiguous = true;
  // 先为段数留空间，再按单段编码上界估算数组大小。
  static void bound_encode(const PExtentVector& v, size_t& p) {
    p += sizeof(uint32_t);
    const auto size = v.size();
    // 空序列只有计数，不能取首元素估算。
    if (size) {
      size_t per = 0;
      denc(v.front(), per);
      p +=  per * size;
    }
  }
  // 按映射顺序写入各段，设备地址无需单调递增。
  static void encode(const PExtentVector& v,
		     ceph::buffer::list::contiguous_appender& p) {
    // 用变长整数保存段数，随后紧跟相同数量的段记录。
    denc_varint(v.size(), p);
    for (auto& i : v) {
      denc(i, p);
    }
  }
  // 将输入恢复成新的映射序列，原有元素会被清空。
  static void decode(PExtentVector& v, ceph::buffer::ptr::const_iterator& p) {
    unsigned num;
    denc_varint(num, p);
    v.clear();
    // 每段至少消费一个字节，先用剩余字节数排除明显失真的段数。
    ceph_assert_decode(num <= unsigned(p.get_end() - p.get_pos())); 
    v.resize(num);
    // 各段实际占用的字节由地址和长度编码决定。
    for (unsigned i=0; i<num; ++i) {
      denc(v[i], p);
    }
  }
};

// 共享映射以设备地址为键，把引用数相同的连续字节归为一段。
/// extent_map: a std::map of reference counted extents
struct bluestore_extent_ref_map_t {
  // 一条记录内的所有字节共享同一个引用计数。
  struct record_t {
    // 从映射键起连续覆盖的字节数。
    uint32_t length;
    // 最后一个引用撤销后删除记录，向上层报告可释放段。
    uint32_t refs;
    // 新覆盖的区间由插入方显式传入初始引用数。
    record_t(uint32_t l=0, uint32_t r=0) : length(l), refs(r) {}
    // 对齐长度和引用次数采用不同的变长编码。
    DENC(bluestore_extent_ref_map_t::record_t, v, p) {
      denc_varint_lowz(v.length, p);
      denc_varint(v.refs, p);
    }
    void dump(ceph::Formatter *f) const {
      f->dump_unsigned("length", length);
      f->dump_unsigned("refs", refs);
    }
    static std::list<record_t> generate_test_instances() {
      std::list<record_t> o;
      o.emplace_back();
      o.push_back(record_t(123, 456));
      return o;
    }
  };

  // 按设备起点排序，便于从前驱查找跨越请求起点的段。
  typedef mempool::bluestore_cache_other::map<uint64_t,record_t> map_t;
  // 空隙没有引用记录，不能直接在那里扣减计数。
  map_t ref_map;

  void _check() const;
  // 合并成功会把调用方的迭代器移到保留下来的左段。
  void _maybe_merge_left(map_t::iterator& p);

  // 仅清除引用记录，设备空间回收需另行记账。
  void clear() {
    ref_map.clear();
  }
  // 事务据此决定是否删除共享记录的键。
  bool empty() const {
    return ref_map.empty();
  }

  // 给整个范围增加一次引用，空隙首次建段。
  void get(uint64_t offset, uint32_t len);
  // 向可选输出追加归零的物理段，并可检查余下各段是否都只有一次引用。
  void put(uint64_t offset, uint32_t len, PExtentVector *release,
	   bool *maybe_unshared);
  struct debug_len_cnt {
    uint32_t len; // length for which cnt is valid
    uint32_t cnt; // reference count for the region
  };
  debug_len_cnt debug_peek(uint64_t offset) const;

  // 要求整个查询区间连续有引用，允许跨越不同计数的相邻段。
  bool contains(uint64_t offset, uint32_t len) const;
  // 只需与一段有引用的字节相交即可命中。
  bool intersects(uint64_t offset, uint32_t len) const;

  // 将段数、每段起点及记录内容计入编码空间上界。
  void bound_encode(size_t& p) const {
    denc_varint((uint32_t)0, p);
    // 非空时才可从首条记录估算单项开销。
    if (!ref_map.empty()) {
      size_t elem_size = 0;
      denc_varint_lowz((uint64_t)0, elem_size);
      ref_map.begin()->second.bound_encode(elem_size);
      p += elem_size * ref_map.size();
    }
  }
  // 首段使用绝对地址，其余起点相对前一个起点编码。
  void encode(ceph::buffer::list::contiguous_appender& p) const {
    const uint32_t n = ref_map.size();
    denc_varint(n, p);
    // 零条记录时没有首地址或后续差值。
    if (n) {
      auto i = ref_map.begin();
      denc_varint_lowz(i->first, p);
      i->second.encode(p);
      int64_t pos = i->first;
      // 差值包含前段长度和可能的间隙，不能只写间隙大小。
      while (++i != ref_map.end()) {
	denc_varint_lowz((int64_t)i->first - pos, p);
	i->second.encode(p);
	// 本轮起点成为下一轮计算差值的基准。
	pos = i->first;
      }
    }
  }
  // 在目标表内按地址恢复记录，调用者需提供空表以免遗留旧键。
  void decode(ceph::buffer::ptr::const_iterator& p) {
    uint32_t n;
    denc_varint(n, p);
    // 计数为零时不读取地址，也不清空已有映射。
    if (n) {
      int64_t pos;
      denc_varint_lowz(pos, p);
      ref_map[pos].decode(p);
      // 首条已消费，逐条累加差值还原后续设备地址。
      while (--n) {
	int64_t delta;
	denc_varint_lowz(delta, p);
	pos += delta;
	// 以恢复的绝对起点为键读入长度与引用数。
	ref_map[pos].decode(p);
      }
    }
  }

  void dump(ceph::Formatter *f) const;
  static std::list<bluestore_extent_ref_map_t> generate_test_instances();
};
WRITE_CLASS_DENC(bluestore_extent_ref_map_t)
WRITE_CLASS_DENC(bluestore_extent_ref_map_t::record_t)

std::ostream& operator<<(std::ostream& out, const bluestore_extent_ref_map_t& rm);
// 比较同一起点下的段长度和引用次数。
static inline bool operator==(const bluestore_extent_ref_map_t::record_t& l,
			      const bluestore_extent_ref_map_t::record_t& r) {
  return l.length == r.length && l.refs == r.refs;
}
// 逐键比较规范化后的分段及计数。
static inline bool operator==(const bluestore_extent_ref_map_t& l,
			      const bluestore_extent_ref_map_t& r) {
  return l.ref_map == r.ref_map;
}
// 任一起点、长度或次数不同都会使两张表不等。
static inline bool operator!=(const bluestore_extent_ref_map_t& l,
			      const bluestore_extent_ref_map_t& r) {
  return !(l == r);
}

// 按可独立回收的粒度累计 Blob 内被引用的字节，重复引用会重复计数。
/// blob_use_tracker: a set of per-alloc unit ref buckets to track blob usage
struct bluestore_blob_use_tracker_t {
  // N.B.: There is no need to minimize au_size/num_au
  //   as much as possible (e.g. have just a single byte for au_size) since:
  //   1) Struct isn't packed hence it's padded. And even if it's packed see 2)
  //   2) Mem manager has its own granularity, most probably >= 8 bytes
  //
  // 每个跟踪单元覆盖的逻辑字节数，零表示尚未建立计量。
  uint32_t au_size;  // Allocation (=tracking) unit size,
                     // == 0 if uninitialized
  // 非零时限定可访问的数组范围，零时改读内嵌总量。
  uint32_t num_au;   // Amount of allocation units tracked
                     // == 0 if single unit or the whole blob is tracked
  // 保留实际分配的槽数，裁短有效范围后仍按原容量释放内存。
  uint32_t alloc_au; // Amount of allocation units allocated
                       
  // 同一位置按计数模式保存数组地址或单个字节计数。
  union {
    // 第几个单元由 Blob 内字节偏移除以单元大小得到。
    uint32_t* bytes_per_au;
    // 整块跟踪时仅当总引用字节归零才能回收。
    uint32_t total_bytes;
  };
  
  // 空跟踪器不持有数组，首次引用前需确定粒度。
  bluestore_blob_use_tracker_t()
    : au_size(0), num_au(0), alloc_au(0), bytes_per_au(nullptr) {
  }
  // 复制有效计数，两个跟踪器独立持有数组。
  bluestore_blob_use_tracker_t(const bluestore_blob_use_tracker_t& tracker);
  // 赋值时先处理自赋值，再替换旧计量。
  bluestore_blob_use_tracker_t& operator=(const bluestore_blob_use_tracker_t& rhs);
  // 销毁时同步归还数组及其内存池计量。
  ~bluestore_blob_use_tracker_t() {
    clear();
  }

  // 清除引用状态并退回未初始化模式。
  void clear() {
    // 用实际容量判断是否有数组，不能将内嵌字节数当作地址释放。
    release(alloc_au, bytes_per_au);
    num_au = 0;
    alloc_au = 0;
    bytes_per_au = 0;
    au_size = 0;
  }

  // 汇总引用字节，结果可以超过 Blob 的逻辑长度。
  uint32_t get_referenced_bytes() const {
    uint32_t total = 0;
    // 单计数模式可直接取总量。
    if (!num_au) {
      total = total_bytes;
    } else {
      // 只累加有效单元，忽略裁尾留下的额外容量。
      for (size_t i = 0; i < num_au; ++i) {
	total += bytes_per_au[i];
      }
    }
    return total;
  }
  // 判断是否仍有任何引用，命中一个非零单元即可停止。
  bool is_not_empty() const {
    // 内嵌模式只有一个计数需要检查。
    if (!num_au) {
      return total_bytes != 0;
    } else {
      for (size_t i = 0; i < num_au; ++i) {
	// 数组中任一非零值都阻止整块回收。
	if (bytes_per_au[i]) {
	  return true;
	}
      }
    }
    return false;
  }
  // 用于重新初始化前确认没有活跃引用。
  bool is_empty() const {
    return !is_not_empty();
  }
  // Returns how many allocation units are currently tracked.
  // Simplifies logic when num_au = 0, but in reality we track just one
  // 向遍历方统一提供槽数，内嵌计数也占一个逻辑槽。
  uint32_t get_num_au() const {
    return num_au == 0 ? 1 : num_au;
  }
  // Returns array of used sizes per au.
  // It has at least get_num_au() elements.
  // 返回只读计数视图，数组重分配后需重新获取。
  const uint32_t* get_au_array() const {
    if (num_au > 0) {
      return bytes_per_au;
    } else {
      // 以内嵌成员地址提供单元素视图。
      return &total_bytes;
    }
  }
  // Returns array of used sizes per au.
  // It has at least get_num_au() elements.
  // 允许调用者原地修改计数，不改变跟踪粒度。
  uint32_t* dirty_au_array() {
    if (num_au > 0) {
      return bytes_per_au;
    } else {
      // 单槽写入直接更新总引用字节数。
      return &total_bytes;
    }
  }
  // 缩短数组的有效范围，调用者应先保证被裁掉的单元已无引用。
  void prune_tail(uint32_t new_len) {
    // 内嵌计数没有可单独裁掉的数组尾部。
    if (num_au) {
      // 末尾只覆盖部分单元也要保留其计数。
      new_len = round_up_to(new_len, au_size);
      uint32_t _num_au = new_len / au_size;
      // 裁剪不能扩张跟踪范围。
      ceph_assert(_num_au <= num_au);
      // 仍有单元时只改变有效槽数，避免重新分配。
      if (_num_au) {
        num_au = _num_au; // bytes_per_au array is left unmodified
      } else {
        // 缩至零时连同原数组一起释放。
        clear();
      }
    }
  }
  // 扩展可跟踪的逻辑范围，保留旧引用并将新增单元置空。
  void add_tail(uint32_t new_len, uint32_t _au_size) {
    // 内嵌模式也按一个完整单元计算现有覆盖范围。
    auto full_size = au_size * (num_au ? num_au : 1);
    ceph_assert(new_len >= full_size);
    // 恰好到达现有右边界时无需额外分配。
    if (new_len == full_size) {
      return;
    }
    // 从单槽切换到数组前先保存联合体里的总量。
    if (!num_au) {
      uint32_t old_total = total_bytes;
      total_bytes = 0;
      // 用新长度初始化多槽布局，再将旧引用归入首槽。
      init(new_len, _au_size);
      ceph_assert(num_au);
      bytes_per_au[0] = old_total;
    } else {
      // 已有数组的槽下标依赖原粒度，扩容不能改变它。
      ceph_assert(_au_size == au_size);
      new_len = round_up_to(new_len, au_size);
      uint32_t _num_au = new_len / au_size;
      ceph_assert(_num_au >= num_au);
      // 只有覆盖范围增加到新单元时才迁移数组。
      if (_num_au > num_au) {
	// 保存旧数组、有效长度和真实容量，分别用于复制和释放。
	auto old_bytes = bytes_per_au;
	auto old_num_au = num_au;
	auto old_alloc_au = alloc_au;
	// 暂时解除旧数组与当前对象的关联，满足新分配的前提。
	alloc_au = num_au = 0; // to bypass an assertion in allocate()
	bytes_per_au = nullptr;
	// 为扩展后的完整范围建立新数组。
	allocate(_num_au);
	// 旧单元仍对应原来的 Blob 内偏移。
	for (size_t i = 0; i < old_num_au; i++) {
	  bytes_per_au[i] = old_bytes[i];
	}
	// 新增单元没有历史引用。
	for (size_t i = old_num_au; i < num_au; i++) {
	  bytes_per_au[i] = 0;
	}
	// 旧数据迁移完成后按旧容量冲销内存池账目。
	release(old_alloc_au, old_bytes);
      }
    }
  }

  // 根据完整逻辑长度和回收粒度建立空计数。
  void init(
    uint32_t full_length,
    uint32_t _au_size);

  // 整段写入时一次建立所有单元并记满引用。
  inline void init_and_ref(
    uint32_t full_length,
    uint32_t tracked_chunk);

  // 压缩数据按原始逻辑长度整体记一次引用。
  inline void init_and_ref_compressed(
    uint32_t logical_length);

  // 从 Blob 内偏移开始，按各单元实际覆盖量增加引用字节。
  void get(
    uint32_t offset,
    uint32_t len);

  // 扣减后若整块已空则返回真，否则可选输出仅列出本次归零的相对区间。
  /// put: return true if the blob has no references any more after the call,
  /// no release_units is filled for the sake of performance.
  /// return false if there are some references to the blob,
  /// in this case release_units contains pextents
  /// (identified by their offsets relative to the blob start)
  ///  that are not used any more and can be safely deallocated.
  bool put(
    uint32_t offset,
    uint32_t len,
    PExtentVector *release);

  // 简化路径只返回一段连续可回收范围，完整中间单元必须恰好被引用一次。
  /// Puts back references in region [offset~length].
  /// It is different, simpler version of put,
  /// as it does not allow for overprovisioning.
  /// Releasing off=0x500 len=0x2000 from {0x1000,0x1004,0x1000} will fail,
  /// while the other one behaves properly
  std::pair<uint32_t, uint32_t> put_simple(
    uint32_t offset,
    uint32_t length);

  // 只有按单元分开计量才能把引用拆给左右两块。
  bool can_split() const;
  // 切点须落在单元边界并给右侧留下空间。
  bool can_split_at(uint32_t blob_offset) const;
  // 左侧原地保留，右侧从偏移零重新计量。
  void split(
    uint32_t blob_offset,
    bluestore_blob_use_tracker_t* r);
  // 按源单元下标复制指定范围，保留前面的空槽。
  void dup(const bluestore_blob_use_tracker_t& from,
	   uint32_t start, uint32_t len);
  // 同为数组时逐槽比较，混合表示只能比较引用总量。
  bool equal(
    const bluestore_blob_use_tracker_t& other) const;
    
  // 编码上界随有效槽数变化，预留容量不写入磁盘。
  void bound_encode(size_t& p) const {
    denc_varint(au_size, p);
    // 粒度为零只需编码未初始化标记。
    if (au_size) {
      denc_varint(num_au, p);
      // 单槽预留一个总量，多槽按每个变长整数的上界累加。
      if (!num_au) {
        denc_varint(total_bytes, p);
      } else {
        size_t elem_size = 0;
        denc_varint((uint32_t)0, elem_size);
        p += elem_size * num_au;
      }
    }
  }
  // 按粒度、模式和引用量的顺序保存跟踪状态。
  void encode(ceph::buffer::list::contiguous_appender& p) const {
    denc_varint(au_size, p);
    // 未初始化时省去计数及其内容。
    if (au_size) {
      denc_varint(num_au, p);
      // 零槽数后紧跟内嵌计数，不代表没有引用。
      if (!num_au) {
        denc_varint(total_bytes, p);
      } else {
        size_t elem_size = 0;
        denc_varint((uint32_t)0, elem_size);
        // 只写有效槽位，顺序与逻辑单元一致。
        for (size_t i = 0; i < num_au; ++i) {
          denc_varint(bytes_per_au[i], p);
        }
      }
    }
  }
  // 从持久化计数重建跟踪器，旧状态会先被释放。
  void decode(ceph::buffer::ptr::const_iterator& p) {
    clear();
    denc_varint(au_size, p);
    // 读到零粒度就保持清空后的状态。
    if (au_size) {
      uint32_t _num_au;
      denc_varint(_num_au, p);
      // 无数组时直接从输入恢复总引用量。
      if (!_num_au) {
        num_au = 0;
        denc_varint(total_bytes, p);
      } else {
        // 每个变长计数至少占一字节，先限制损坏输入引起的数组分配。
        ceph_assert_decode(_num_au <= size_t(p.get_end() - p.get_pos()));
        // 按有效槽数重建容量，再逐项恢复引用字节。
        allocate(_num_au);
        for (size_t i = 0; i < _num_au; ++i) {
	  denc_varint(bytes_per_au[i], p);
        }
      }
    }
  }

  void dump(ceph::Formatter *f) const;
  static std::list<bluestore_blob_use_tracker_t> generate_test_instances();
private:
  // 仅在没有旧数组时建立多槽计数，并登记内存占用。
  void allocate(uint32_t _num_au);
  // 释放指定容量的旧数组，容量为零时忽略指针值。
  void release(uint32_t _num_au, uint32_t* ptr);
};
WRITE_CLASS_DENC(bluestore_blob_use_tracker_t)
std::ostream& operator<<(std::ostream& out, const bluestore_blob_use_tracker_t& rm);

// Blob 描述一段数据的设备布局，外层逻辑区间另存对象偏移和块内偏移。
/// blob: a piece of data on disk
struct bluestore_blob_t {
private:
  // 按块内顺序排列设备段，空洞也占据对应的偏移跨度。
  PExtentVector extents;              ///< raw data position on device
  // 逻辑字节数按压缩前计算，不能从压缩后的分配量推算。
  uint32_t logical_length = 0;        ///< original length of data stored in the blob
  // 压缩编码的有效字节数包含压缩头，不计设备对齐填充。
  uint32_t compressed_length = 0;     ///< compressed length if any

public:
  // 标志位决定哪些可选字段跟随物理段表写入。
  enum {
    // 旧格式保留位，当前可写性由压缩和共享状态判断。
    LEGACY_FLAG_MUTABLE = 1,  ///< [legacy] blob can be overwritten or split
    // 启用后必须单独保存原长和压缩长度。
    FLAG_COMPRESSED = 2,      ///< blob is compressed
    // 标记校验算法、分块粒度和校验值数组存在。
    FLAG_CSUM = 4,            ///< blob has checksums
    // 启用后才能用位图判断从未写入的区间。
    FLAG_HAS_UNUSED = 8,      ///< blob has unused std::map
    // 物理引用由外部共享记录统一维护。
    FLAG_SHARED = 16,         ///< blob is shared; see external SharedBlob
  };
  static std::string get_flags_string(unsigned flags);

  // 各项属性可以并存，更新其中一位要保留其余属性。
  uint32_t flags = 0;                 ///< FLAG_*

  // 将整个逻辑范围等分为十六份，每份对应一位。
  typedef uint16_t unused_t;
  // 置位表示该份从未使用，清零也可能只是无法证明它未写入。
  unused_t unused = 0;     ///< portion that has never been written to (bitmap)

  // 算法同时决定校验值宽度及读写时的计算方式。
  uint8_t csum_type = Checksummer::CSUM_NONE;      ///< CSUM_*
  // 以二为底的指数表示每个校验块覆盖的字节数。
  uint8_t csum_chunk_order = 0;       ///< csum block size is 1<<block_order bytes

  // 按块序号连续存放校验值，块内偏移决定访问位置。
  ceph::buffer::ptr csum_data;                ///< opaque std::vector of csum data

  // 初始只有调用方指定的属性，物理映射随后建立。
  bluestore_blob_t(uint32_t f = 0) : flags(f) {}

  // 复制物理布局和校验元数据，不在此增加共享引用。
  void dup(const bluestore_blob_t& from);

  // 为复制源块的一段前缀建立长度和校验信息，物理段由调用者补齐。
  // initialize blob to accomodate data from other blob, but do not copy yet
  void adjust_to(const bluestore_blob_t& other, uint32_t new_logical_length);

  // 提供按块内位置排列的只读映射。
  const PExtentVector& get_extents() const {
    return extents;
  }
  // 直接修改段表的调用者需同步维护长度与引用计量。
  PExtentVector& dirty_extents() {
    return extents;
  }

  DENC_HELPERS;
  // 按所有可选字段都存在的情形估算编码上界。
  void bound_encode(size_t& p, uint64_t struct_v) const {
    // 外层传入的 Blob 格式版本仅允许一或二。
    ceph_assert(struct_v == 1 || struct_v == 2);
    // 段表和属性是解码后续可选字段的基础。
    denc(extents, p);
    denc_varint(flags, p);
    // 即使普通块省略长度，也为压缩布局预留两项长度。
    denc_varint_lowz(logical_length, p);
    denc_varint_lowz(compressed_length, p);
    denc(csum_type, p);
    denc(csum_chunk_order, p);
    // 校验数组需同时容纳长度前缀和实际字节。
    denc_varint(csum_data.length(), p);
    p += csum_data.length();
    // 最后为可选的未用位图预留固定宽度。
    p += sizeof(unused_t);
  }

  // 根据标志紧凑写出 Blob，格式版本由外层提供。
  void encode(ceph::buffer::list::contiguous_appender& p, uint64_t struct_v) const {
    ceph_assert(struct_v == 1 || struct_v == 2);
    // 先写设备段及标志，使读者能决定后续字段布局。
    denc(extents, p);
    denc_varint(flags, p);
    // 压缩后设备跨度无法表达原始长度，必须显式写出两种长度。
    if (is_compressed()) {
      denc_varint_lowz(logical_length, p);
      denc_varint_lowz(compressed_length, p);
    }
    // 先写算法和分块指数，再写按字节计量的校验数组。
    if (has_csum()) {
      denc(csum_type, p);
      denc(csum_chunk_order, p);
      denc_varint(csum_data.length(), p);
      // 从连续输出区取得相应长度并同步推进写游标。
      memcpy(p.get_pos_add(csum_data.length()), csum_data.c_str(),
	     csum_data.length());
    }
    // 缺少位图标志时省略整个位图字段。
    if (has_unused()) {
      denc(unused, p);
    }
  }
  // 默认解码不要求调用方携带额外上下文。
  struct empty_context_t {};
  // 允许仅扫描映射的调用方跳过校验值内容，同时消费相同的输入长度。
  template <bool decode_csum = true, typename context_t = empty_context_t>
  void decode(ceph::buffer::ptr::const_iterator& p, uint64_t struct_v,
    context_t context = empty_context_t()) {
    ceph_assert(struct_v == 1 || struct_v == 2);
    // 先恢复段表与属性，再据此解释后续字节。
    denc(extents, p);
    denc_varint(flags, p);
    // 压缩块直接使用记录中的原始长度和压缩长度。
    if (is_compressed()) {
      denc_varint_lowz(logical_length, p);
      denc_varint_lowz(compressed_length, p);
    } else {
      // 普通块按包含空洞的段表跨度重建逻辑长度。
      logical_length = get_ondisk_capacity();
    }
    // 即使跳过校验数据，也要先读出算法、粒度和数组字节数。
    if (has_csum()) {
      denc(csum_type, p);
      denc(csum_chunk_order, p);
      int len;
      denc_varint(len, p);
      // 需要数据时取得对应缓冲区并计入 BlueStore 缓存内存池。
      if (decode_csum) {
        csum_data = p.get_ptr(len);
        csum_data.reassign_to_mempool(mempool::mempool_bluestore_cache_other);
      } else {
        // 仅推进游标，后续可选位图仍从正确位置读取。
        p += len;
      }
    }
    // 只有标志置位时输入中才有未用区域记录。
    if (has_unused()) {
      denc(unused, p);
    }
  }

  // 共享、压缩或带未用位图的块不能直接分割其布局。
  bool can_split() const {
    return
      !has_flag(FLAG_SHARED) &&
      !has_flag(FLAG_COMPRESSED) &&
      !has_flag(FLAG_HAS_UNUSED);     // splitting unused set is complex
  }
  // 此处只核对校验块边界，引用跟踪器还要检查回收单元边界。
  bool can_split_at(uint32_t blob_offset) const {
    return !has_csum() || blob_offset % get_csum_chunk_size() == 0;
  }

  void dump(ceph::Formatter *f) const;
  static std::list<bluestore_blob_t> generate_test_instances();

  // 掩码中任一属性已置位就返回真。
  bool has_flag(unsigned f) const {
    return flags & f;
  }
  // 增加属性时保留现有布局标志。
  void set_flag(unsigned f) {
    flags |= f;
  }
  // 仅清除指定属性，不释放关联缓冲区。
  void clear_flag(unsigned f) {
    flags &= ~f;
  }
  std::string get_flags_string() const {
    return get_flags_string(flags);
  }

  // 先记住压缩前后长度，后续分配设备段不能覆盖原长。
  void set_compressed(uint64_t clen_orig, uint64_t clen) {
    set_flag(FLAG_COMPRESSED);
    logical_length = clen_orig;
    compressed_length = clen;
  }
  // 可原地修改要求数据未压缩且没有共享持有者。
  bool is_mutable() const {
    return !is_compressed() && !is_shared();
  }
  // 压缩标记决定长度解释和整体释放规则。
  bool is_compressed() const {
    return has_flag(FLAG_COMPRESSED);
  }
  // 只有存在校验标志时才按校验粒度约束读写。
  bool has_csum() const {
    return has_flag(FLAG_CSUM);
  }
  // 只有位图有效时才能利用未写入信息。
  bool has_unused() const {
    return has_flag(FLAG_HAS_UNUSED);
  }
  // 共享块移除映射后还需核对共享引用表。
  bool is_shared() const {
    return has_flag(FLAG_SHARED);
  }
  // 要求段表非空且连续空洞已合并，单个空洞代表没有设备空间。
  bool has_disk() const {
    return extents.size() > 1 || extents.begin()->is_valid();
  }
  // 最小读粒度需同时满足设备块和完整校验块的要求。
  /// return chunk (i.e. min readable block) size for the blob
  uint64_t get_chunk_size(uint64_t dev_block_size) const {
    return has_csum() ?
      std::max<uint64_t>(dev_block_size, get_csum_chunk_size()) : dev_block_size;
  }
  // 将存储的分块指数还原成字节数。
  uint32_t get_csum_chunk_size() const {
    return 1 << csum_chunk_order;
  }
  // 未压缩块对压缩用量的贡献为零。
  uint32_t get_compressed_payload_length() const {
    return is_compressed() ? compressed_length : 0;
  }
  // 将块内位置换算成设备地址，调用方需保证命中有效段。
  uint64_t calc_offset(uint64_t x_off, uint64_t *plen) const {
    auto p = extents.begin();
    ceph_assert(p != extents.end());
    // 每越过一段都扣除其跨度，直到偏移成为段内位置。
    while (x_off >= p->length) {
      x_off -= p->length;
      ++p;
      ceph_assert(p != extents.end());
    }
    // 可选返回从当前位置到本段末尾的连续字节数。
    if (plen)
      *plen = p->length - x_off;
    return p->offset + x_off;
  }

  // 要求正长度范围全部符合指定分配状态，超出段表也会失败。
  // validate whether or not the status of pextents within the given range
  // meets the requirement(allocated or unallocated).
  bool _validate_range(uint64_t b_off, uint64_t b_len,
                       bool require_allocated) const {
    auto p = extents.begin();
    ceph_assert(p != extents.end());
    // 先把起点换算为首个相交段内的偏移。
    while (b_off >= p->length) {
      b_off -= p->length;
      // 起点越过所有段时无法证明范围有效。
      if (++p == extents.end())
        return false;
    }
    // 将首段跳过的前缀计入跨度，后续即可按整段扣减。
    b_len += b_off;
    while (b_len) {
      // 只要有一段与要求的已分配或空洞状态相反就失败。
      if (require_allocated != p->is_valid()) {
        return false;
      }
      // 当前段已覆盖剩余范围，后续状态不影响结果。
      if (p->length >= b_len) {
        return true;
      }
      b_len -= p->length;
      // 剩余长度仍非零却耗尽了段表，范围越界。
      if (++p == extents.end())
        return false;
    }
    // 正常非空请求应已在匹配、冲突或越界分支返回。
    ceph_abort_msg("we should not get here");
    return false;
  }

  // 只有全程都有设备映射才允许按已分配范围使用。
  /// return true if the entire range is allocated
  /// (mapped to extents on disk)
  bool is_allocated(uint64_t b_off, uint64_t b_len) const {
    return _validate_range(b_off, b_len, true);
  }

  // 仅当整段都是空洞时才可直接填入新分配。
  /// return true if the entire range is unallocated
  /// (not mapped to extents on disk)
  bool is_unallocated(uint64_t b_off, uint64_t b_len) const {
    return _validate_range(b_off, b_len, false);
  }

  // 只有查询触及的每一份都标为未用才可跳过旧数据处理。
  /// return true if the logical range has never been used
  bool is_unused(uint64_t offset, uint64_t length) const {
    // 没有位图时保守地视为可能已写过。
    if (!has_unused()) {
      return false;
    }
    // 位图按未压缩逻辑长度等分，查询不得越过块尾。
    ceph_assert(!is_compressed());
    uint64_t blob_len = get_logical_length();
    ceph_assert((blob_len % (sizeof(unused)*8)) == 0);
    ceph_assert(offset + length <= blob_len);
    uint64_t chunk_size = blob_len / (sizeof(unused)*8);
    // 起点向下、终点向上取整，部分相交的份额也要检查。
    uint64_t start = offset / chunk_size;
    uint64_t end = round_up_to(offset + length, chunk_size) / chunk_size;
    auto i = start;
    // 遇到首个无法确认未写入的位就停止。
    while (i < end && (unused & (1u << i))) {
      i++;
    }
    // 扫到右开边界才说明整个范围均未使用。
    return i >= end;
  }

  // 只为被指定范围完整包含的份额登记未写入状态。
  /// mark a range that has never been used
  void add_unused(uint64_t offset, uint64_t length) {
    ceph_assert(!is_compressed());
    uint64_t blob_len = get_logical_length();
    // 等分后的每一位必须覆盖整数个字节。
    ceph_assert((blob_len % (sizeof(unused)*8)) == 0);
    ceph_assert(offset + length <= blob_len);
    uint64_t chunk_size = blob_len / (sizeof(unused)*8);
    // 两端向区间内部收缩，不能把边缘未覆盖的字节误标为未用。
    uint64_t start = round_up_to(offset, chunk_size) / chunk_size;
    uint64_t end = (offset + length) / chunk_size;
    // 逐位置一并保留先前已知未用的其他份额。
    for (auto i = start; i < end; ++i) {
      unused |= (1u << i);
    }
    // 按两端下标是否不同决定是否启用位图。
    if (start != end) {
      set_flag(FLAG_HAS_UNUSED);
    }
  }

  // 新块全部可用时一次启用并置满十六位。
  /// mark everything as unused
  void add_unused_all() {
    set_flag(FLAG_HAS_UNUSED);
    unused = ~0;
  }

  // 写入触及某份的任意字节就撤销整份的未用保证。
  /// indicate that a range has (now) been used.
  void mark_used(uint64_t offset, uint64_t length) {
    // 没有未用信息时无须更新。
    if (has_unused()) {
      ceph_assert(!is_compressed());
      uint64_t blob_len = get_logical_length();
      ceph_assert((blob_len % (sizeof(unused)*8)) == 0);
      ceph_assert(offset + length <= blob_len);
      uint64_t chunk_size = blob_len / (sizeof(unused)*8);
      // 两端向外取整，覆盖所有与写入相交的位。
      uint64_t start = offset / chunk_size;
      uint64_t end = round_up_to(offset + length, chunk_size) / chunk_size;
      // 只清除本次写入触及的份额。
      for (auto i = start; i < end; ++i) {
        unused &= ~(1u << i);
      }
      // 没有剩余未用位时，后续编码可省略位图。
      if (unused == 0) {
        clear_flag(FLAG_HAS_UNUSED);
      }
    }
  }

  // 关闭位图解释即可让全部查询按可能已用处理。
  ///mark everything as used
  void mark_used_all() {
    clear_flag(FLAG_HAS_UNUSED);
  }

  // 将十六份未用信息转换为从指定偏移开始、每个 I/O 块一位的掩码。
  /// create bitmap mask, io_chunk_size per bit
  /// bit 0 is offset, bit 1 is offset + io_chunk_size, ....
  uint64_t get_unused_mask(uint32_t offset, uint32_t length, uint32_t io_chunk_size) {
    if (has_unused()) {
      uint32_t blob_len = get_logical_length();
      ceph_assert((blob_len % (sizeof(unused)*8)) == 0);
      ceph_assert(offset + length <= blob_len);
      // 起点和长度都必须按输出粒度对齐。
      ceph_assert((offset % io_chunk_size) == 0);
      ceph_assert((length % io_chunk_size) == 0);
      // 超出六十四位能表达的范围时放弃未用优化。
      if (length / io_chunk_size > 64) {
        // the result cannot fit 64 bits, pretend all is used
        return 0;
      }
      // 输入按整个 Blob 等分，输出按本次设备写入粒度划分。
      uint32_t chunk_size = blob_len / (sizeof(unused)*8);
      uint16_t i = offset / chunk_size;
      uint16_t j = 0;
      // 先累计可能已用的块，任一重叠份额已用就不能跳过。
      uint64_t io_used = 0;
      // 两个游标分别记录下一处位图边界和 I/O 块边界。
      uint64_t next_u = round_down_to(offset + chunk_size, chunk_size);
      uint64_t next_io = round_down_to(offset + io_chunk_size, io_chunk_size);
      // The algorithm here is iterating 2 sequences that have different "speeds":
      // unused bit speed (chunk_size) and output disk region speed (io_chunk_size)
      // unused_bits : aaaaabbbbbcccccdddddeeeeefffffggggghhhhh
      // disk_io_chnk:    AAABBBCCCDDDEEEFFFGGGHHHIIIJJJ
      // But we operate on "used" logic, as it allows for easier summation, and return the inverse.
      // We apply restriction from i-th unused bit to j-th io_chunk.
      // The relative sizes of chunk_size and io_chunk_size determine
      // how fast we increase i and j respectively.
      // 每轮处理两个当前区间的交集，直到输出覆盖请求长度。
      for (; next_io < offset + length + io_chunk_size; ) {
        //produce io_mask bit, by copying state from unused bit
        // 一个输出块可能跨多个输入位，已用状态一旦置位就保留。
        (!(unused & (1 << i))) ? io_used |= uint64_t(1) << j : 0;
        auto le = next_u <= next_io;
        // 先到输出边界时切换到下一输出位。
        if (next_u >= next_io) {
          j++;
          next_io += io_chunk_size;
        }
        // 先到输入边界时推进未用位，边界重合则两者一起推进。
        if (le) {
          i++;
          next_u += chunk_size;
        }
      }
      // 取反得到未用掩码，调用者只应读取请求覆盖的低位。
      return ~io_used;
    } else {
      // 缺少位图时没有任何可确认未用的输出块。
      return 0;
    }
  }

  // 只需要设备地址和长度的回调可直接收集延迟写目标段。
  // map_f_invoke templates intended to mask parameters which are not expected
  // by the provided callback
  template<class F, typename std::enable_if<std::is_invocable_r_v<
    int,
    F,
    uint64_t,
    uint64_t>>::type* = nullptr>
  int map_f_invoke(uint64_t lo,
    const bluestore_pextent_t& p,
    uint64_t o,
    uint64_t l, F&& f) const{
    return f(o, l);
  }

  // 需要定位源数据的回调还接收当前片段的 Blob 内偏移。
  template<class F, typename std::enable_if<std::is_invocable_r_v<
    int,
    F,
    uint64_t,
    uint64_t,
    uint64_t>>::type * = nullptr>
  int map_f_invoke(uint64_t lo,
    const bluestore_pextent_t& p,
    uint64_t o,
    uint64_t l, F&& f) const {
    return f(lo, o, l);
  }

  // 需要核对原段属性的回调同时拿到完整段和裁剪后的地址、长度。
  template<class F, typename std::enable_if<std::is_invocable_r_v<
    int,
    F,
    const bluestore_pextent_t&,
    uint64_t,
    uint64_t>>::type * = nullptr>
    int map_f_invoke(uint64_t lo,
      const bluestore_pextent_t& p,
      uint64_t o,
      uint64_t l, F&& f) const {
    return f(p, o, l);
  }

  // 按段同步调用映射回调，回调自行决定收集地址还是发起操作。
  template<class F>
  int map(uint64_t x_off, uint64_t x_len, F&& f) const {
    // 保留块内绝对游标，另用相对偏移在段内定位。
    auto x_off0 = x_off;
    auto p = extents.begin();
    ceph_assert(p != extents.end());
    // 起点必须落在段表内，整段跳过时扣减相应跨度。
    while (x_off >= p->length) {
      x_off -= p->length;
      ++p;
      ceph_assert(p != extents.end());
    }
    // 遇到段表末尾也会退出，调用方应预先保证请求范围完整可映射。
    while (x_len > 0 && p != extents.end()) {
      // 本次片段受当前段剩余空间和请求余量共同限制。
      uint64_t l = std::min(p->length - x_off, x_len);
      // 按回调签名交付片段，映射过程本身不检查空洞。
      int r = map_f_invoke(x_off0, *p, p->offset + x_off, l, f);
      // 首个负返回值会中止遍历，已经执行的回调不会回滚。
      if (r < 0)
        return r;
      // 后续段从零开始，同时推进块内绝对游标。
      x_off = 0;
      x_len -= l;
      x_off0 += l;
      ++p;
    }
    // 返回零只说明遍历未收到负值，不能据此判断设备完成。
    return 0;
  }

  // 按物理段切分输入缓冲链，把每片数据和设备起点交给回调。
  template<class F>
  void map_bl(uint64_t x_off,
	      ceph::buffer::list& bl,
	      F&& f) const {
    static_assert(std::is_invocable_v<F, uint64_t, ceph::buffer::list&>);

    auto p = extents.begin();
    ceph_assert(p != extents.end());
    // 逐段跳过写入起点前的映射，保留首段内部偏移。
    while (x_off >= p->length) {
      x_off -= p->length;
      ++p;
      ceph_assert(p != extents.end());
    }
    // 使用一个持续前移的输入迭代器，跨段时不重复读取前缀。
    ceph::buffer::list::iterator it = bl.begin();
    uint64_t x_len = bl.length();
    // 必须分发完全部输入，段表提前耗尽会触发断言。
    while (x_len > 0) {
      ceph_assert(p != extents.end());
      // 每片数据最多写到当前设备段末尾。
      uint64_t l = std::min(p->length - x_off, x_len);
      ceph::buffer::list t;
      // 取出与本次设备范围等长的数据并推进迭代器。
      it.copy(l, t);
      // 直接写路径在回调中登记异步写，提交和等待由外层负责。
      f(p->offset + x_off, t);
      // 仅首段可能从中间开始，后续按整段继续。
      x_off = 0;
      x_len -= l;
      ++p;
    }
  }

  // 累加全部段长得到布局容量，空洞仍占据块内地址空间。
  /// Count blob's capacity for data
  /// It returns how much data blob can hold without resizing.
  /// Compressed blobs cannot be modified, so actual disk usage is returned.
  uint32_t get_ondisk_capacity() const {
    uint32_t len = 0;
    for (auto &p : extents) {
      len += p.length;
    }
    return len;
  }

  // 只累计有效映射占用的设备字节，共享情况还需上层去重。
  /// Count blob's usage of disk
  /// For compressed blobs get_ondisk_capacity == get_ondisk_size.
  /// It is similar to get_ondisk_capacity() except unmapped extents do not count.
  uint32_t get_ondisk_size() const {
    uint32_t len = 0;
    for (auto &p : extents) {
      // 跳过空洞，防止将已经释放的跨度计入用量。
      if (p.is_valid()) {
        len += p.length;
      }
    }
    return len;
  }

  // 读取原始逻辑跨度，压缩时可能大于设备容量。
  uint32_t get_logical_length() const {
    return logical_length;
  }
  // 由算法确定单项校验值的字节宽度。
  size_t get_csum_value_size() const;

  // 从实际校验缓冲区长度推算可用项数。
  size_t get_csum_count() const {
    size_t vs = get_csum_value_size();
    // 无有效宽度时返回零，避免用零作除数。
    if (!vs)
      return 0;
    return csum_data.length() / vs;
  }
  // 按校验块下标读取小端数值，调用者负责保证下标有效。
  uint64_t get_csum_item(unsigned i) const {
    size_t cs = get_csum_value_size();
    const char *p = csum_data.c_str();
    switch (cs) {
    // 没有校验项时不能按下标取值。
    case 0:
      ceph_abort_msg("no csum data, bad index");
    // 单字节无需换序，多字节按对应的小端宽度取值。
    case 1:
      return reinterpret_cast<const uint8_t*>(p)[i];
    case 2:
      return reinterpret_cast<const ceph_le16*>(p)[i];
    case 4:
      return reinterpret_cast<const ceph_le32*>(p)[i];
    case 8:
      return reinterpret_cast<const ceph_le64*>(p)[i];
    // 未知宽度无法解释磁盘格式，直接终止。
    default:
      ceph_abort_msg("unrecognized csum word size");
    }
  }
  // 按算法指定的宽度写入一个校验值，调用方应先分配数组。
  void set_csum_item(unsigned i, uint64_t val)  {
    size_t cs = get_csum_value_size();
    char *p = csum_data.c_str();
    switch (cs) {
    // 无校验数据时写入属于调用错误。
    case 0:
      ceph_abort_msg("no csum data, bad index");
    // 根据槽宽保存相应低位，多字节值按小端布局存放。
    case 1:
      reinterpret_cast<uint8_t*>(p)[i] = val;
      break;
    case 2:
      reinterpret_cast<ceph_le16*>(p)[i] = val;
      break;
    case 4:
      reinterpret_cast<ceph_le32*>(p)[i] = val;
      break;
    case 8:
      reinterpret_cast<ceph_le64*>(p)[i] = val;
      break;
    // 不支持的宽度不能猜测其编码方式。
    default:
      ceph_abort_msg("unrecognized csum word size");
    }
  }
  // 按单项字节数将索引换算成只读缓冲区地址。
  const char *get_csum_item_ptr(unsigned i) const {
    size_t cs = get_csum_value_size();
    return csum_data.c_str() + (cs * i);
  }
  // 返回可写槽地址，替换校验缓冲区后旧地址不再适用。
  char *get_csum_item_ptr(unsigned i) {
    size_t cs = get_csum_value_size();
    return csum_data.c_str() + (cs * i);
  }

  // 为按校验粒度对齐的数据长度建立校验数组。
  void init_csum(unsigned type, unsigned order, unsigned len) {
    flags |= FLAG_CSUM;
    csum_type = type;
    csum_chunk_order = order;
    // 按完整校验块数和单项宽度分配存储。
    csum_data = ceph::buffer::create(get_csum_value_size() * len / get_csum_chunk_size());
    // 初始槽位先清零，实际数据写入后再计算校验值。
    csum_data.zero();
    // 将新缓冲区的占用归入缓存内存池。
    csum_data.reassign_to_mempool(mempool::mempool_bluestore_cache_other);
  }

  // 从给定块内偏移对应的校验槽开始更新。
  /// calculate csum for the buffer at the given b_off
  void calc_csum(uint64_t b_off, const ceph::buffer::list& bl);

  // 区分算法不支持与数据失配，后者还可返回首个坏块位置和实算值。
  /// verify csum: return -EOPNOTSUPP for unsupported checksum type;
  /// return -1 and valid(nonnegative) b_bad_off for checksum error;
  /// return 0 if all is well.
  int verify_csum(uint64_t b_off, const ceph::buffer::list& bl, int* b_bad_off,
		  uint64_t *bad_csum) const;

  // 仅允许裁去普通独占块末端的空洞，且不能破坏未用位图的粒度。
  bool can_prune_tail() const {
    return
      !is_shared() &&
      !is_compressed() &&
      extents.size() > 1 &&  // if it's all invalid it's not pruning.
      !extents.back().is_valid() &&
      !has_unused();
  }
  // 删除尾洞并同步缩减逻辑跨度和校验数组。
  void prune_tail() {
    const auto &p = extents.back();
    logical_length -= p.length;
    extents.pop_back();
    // 启用校验时只保留新长度覆盖的校验项。
    if (has_csum()) {
      ceph::buffer::ptr t;
      // 先保存旧缓冲区，使复制前缀期间源数据仍有效。
      t.swap(csum_data);
      csum_data = ceph::buffer::ptr(t.c_str(),
			    get_logical_length() / get_csum_chunk_size() *
			    get_csum_value_size());
      // 将裁短后的新缓冲区重新计入缓存。
      csum_data.reassign_to_mempool(mempool::mempool_bluestore_cache_other);
    }
  }
  // 追加空洞扩展块内地址空间，实际分配由后续写入完成。
  void add_tail(uint32_t new_len) {
    // 加长会改变未用位图每位的含义，要求原块不携带该信息。
    ceph_assert(!has_unused());
    ceph_assert(new_len > logical_length);
    // 空表或最后一段有映射时另建尾洞。
    if (extents.size() == 0 || extents.back().is_valid()) {
      extents.emplace_back(
        bluestore_pextent_t(
          bluestore_pextent_t::INVALID_OFFSET,
          new_len - logical_length));
    } else {
      // 末段已经是空洞时直接延长，避免两个相邻空洞。
      extents.back().length += new_len - logical_length;
    }
    logical_length = new_len;
    // 按新逻辑长度扩充校验数组，已覆盖的数据不必重新计算。
    if (has_csum()) {
      ceph::buffer::ptr t;
      t.swap(csum_data);
      csum_data = ceph::buffer::create(
	get_csum_value_size() * logical_length / get_csum_chunk_size());
      // 原有校验值原样保留，新尾部的槽先清零。
      csum_data.copy_in(0, t.length(), t.c_str());
      csum_data.zero(t.length(), csum_data.length() - t.length());
      // 替换缓冲区后恢复缓存内存池归属。
      csum_data.reassign_to_mempool(mempool::mempool_bluestore_cache_other);
    }
  }
  // 计算可独立回收的逻辑单元大小，供引用跟踪器初始化。
  uint32_t get_release_size(uint32_t min_alloc_size) const {
    // 压缩流只能整体回收，按压缩前的逻辑长度跟踪。
    if (is_compressed()) {
      return get_logical_length();
    }
    uint32_t res = get_csum_chunk_size();
    // 普通块不能拆开校验块，也不能小于最小设备分配单元。
    if (!has_csum() || res < min_alloc_size) {
      res = min_alloc_size;
    }
    return res;
  }

  // 在合法边界拆分布局和校验值，右侧写入独立的目标块。
  void split(uint32_t blob_offset, bluestore_blob_t& rb);
  // 将已经取得的设备段填入指定块内范围。
  void allocated(uint32_t b_off, uint32_t length, const PExtentVector& allocs);
  // 新块一次接管完整段表，并由调用者提供逻辑长度。
  void allocated_full(uint32_t length, PExtentVector&& allocs);
  void allocated_test(const bluestore_pextent_t& alloc); // intended for UT only
  // 用特殊返回值区分块内空洞和有效设备地址零。
  static constexpr uint64_t NO_ALLOCATION = std::numeric_limits<uint64_t>::max();
  // 查询一个块内位置，命中空洞时返回无分配标记。
  uint64_t get_allocation_at(uint32_t in_blob_offset) {
    uint32_t loc = in_blob_offset;
    // 逐段消去前缀，包含目标字节的段决定查询结果。
    for (auto e : extents) {
      if (loc < e.length) {
        //ceph_assert(e.is_valid());
        // 只有有效映射才能把段内偏移加到设备起点。
        if (e.is_valid()) {
          return e.offset + loc;
        } else {
          return NO_ALLOCATION;
        }
      }
      loc -= e.length;
    }
    // 超出布局范围属于调用错误，不能当作块内空洞。
    ceph_abort();
  };

  // 整块释放由布尔参数指定，部分释放则按相对区间列表重建映射。
  /// updates blob's pextents container and return unused pextents eligible
  /// for release.
  /// all - indicates that the whole blob to be released.
  /// logical - specifies set of logical extents within blob's
  /// to be released
  /// Returns true if blob has no more valid pextents
  bool release_extents(
    bool all,
    const PExtentVector& logical,
    PExtentVector* r);

  // 从一段连续块内范围移除映射，返回移出的设备字节数并追加设备段。
  /// Remove blob's pextents.
  /// [offset~length] - range to remove, in local blob space
  /// released_disk   - a vector of disk allocation units that are no longer in use;
  ///                   appends to it
  /// returns:
  ///   size of released disk
  uint32_t release_extents(
    uint32_t offset,
    uint32_t length,
    PExtentVector* released_disk
  );
};
WRITE_CLASS_DENC_FEATURED(bluestore_blob_t)

std::ostream& operator<<(std::ostream& out, const bluestore_blob_t& o);


// 同一共享标识下的物理段按地址分别计数，事务统一写回引用表。
/// shared blob state
struct bluestore_shared_blob_t {
  MEMPOOL_CLASS_HELPERS();
  // 标识用于生成独立的共享键，值中不重复编码。
  uint64_t sbid;                       ///> shared blob id
  // 多个 Blob 指向相同设备范围时在这里维护剩余引用。
  bluestore_extent_ref_map_t ref_map;  ///< shared blob extents

  // 默认标识为零，恢复实际标识需要外层键信息。
  bluestore_shared_blob_t() : sbid(0) {}
  // 按已知共享标识构造空表，供随后解码或增加引用。
  bluestore_shared_blob_t(uint64_t _sbid) : sbid(_sbid) {}
  // 接管已构建的引用表，避免逐段复制。
  bluestore_shared_blob_t(uint64_t _sbid,
			  bluestore_extent_ref_map_t&& _ref_map ) 
    : sbid(_sbid), ref_map(std::move(_ref_map)) {}

  // 键已经标识共享对象，版本一的值只保存物理引用表。
  DENC(bluestore_shared_blob_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.ref_map, p);
    DENC_FINISH(p);
  }


  void dump(ceph::Formatter *f) const;
  static std::list<bluestore_shared_blob_t> generate_test_instances();

  // 表空时事务删除对应的共享键，否则写回更新后的值。
  bool empty() const {
    return ref_map.empty();
  }
};
WRITE_CLASS_DENC(bluestore_shared_blob_t)

std::ostream& operator<<(std::ostream& out, const bluestore_shared_blob_t& o);

// 每个对象的持久化元数据由事务与区间映射一起写入键值库。
/// onode: per-object metadata
struct bluestore_onode_t {
  // 本地对象编号用于构造该对象的 OMAP 键。
  uint64_t nid = 0;                    ///< numeric id (locally unique)
  // 对象逻辑末尾的字节位置，包含稀疏空洞。
  uint64_t size = 0;                   ///< object size
  // mempool to be assigned to buffer::ptr manually
  // 属性名映射到二进制属性值，值缓冲区另行指定内存池。
  std::map<mempool::bluestore_cache_meta::string, ceph::buffer::ptr> attrs;

  // 每项定位一片外置区间映射，并记录该片的编码开销。
  struct shard_info {
    // 从对象起点计算的逻辑字节偏移，参与构造分片键。
    uint32_t offset = 0;  ///< logical offset for start of shard
    // 保存编码字节数，不能据此推出分片覆盖的对象长度。
    uint32_t bytes = 0;   ///< encoded bytes
    // 起点和编码长度均按变长整数保存。
    DENC(shard_info, v, p) {
      denc_varint(v.offset, p);
      denc_varint(v.bytes, p);
    }
    void dump(ceph::Formatter *f) const;
    static std::list<shard_info> generate_test_instances();
  };
  // 空目录表示映射随对象内联保存，否则按目录定位分片。
  std::vector<shard_info> extent_map_shards; ///< extent std::map shards (if any)

  // 预期对象字节数属于分配提示，不改变实际对象大小。
  uint32_t expected_object_size = 0;
  // 预期单次写入字节数可用于选择校验分块粒度。
  uint32_t expected_write_size = 0;
  // 调用者给出的访问模式等提示参与写入策略选择。
  uint32_t alloc_hint_flags = 0;
  // 非零时按此字节间隔划分段边界，旧对象可保留零以禁用分段。
  uint32_t segment_size = 0; ///< mandatory segment lines to never cross; helps with sharding

  // 记录是否可能有 OMAP 数据以及应采用哪类键布局。
  uint8_t flags = 0;

  // 按区域编号保存对应偏移，版本二起随对象元数据编码。
  std::map<uint32_t, uint64_t> zone_offset_refs;  ///< (zone, offset) refs to this onode

  // 多个布局位可同时存在，选择前缀时先看 PG 元数据，再看按 PG 和按池的布局。
  enum {
    // 置位只表示可能存在键值，不能推断键的数量。
    FLAG_OMAP = 1,         ///< object may have omap data
    // PG 元数据使用独立前缀。
    FLAG_PGMETA_OMAP = 2,  ///< omap data is in meta omap prefix
    // 按池布局在对象编号前加入池标识。
    FLAG_PERPOOL_OMAP = 4, ///< omap data is in per-pool prefix; per-pool keys
    // 按 PG 布局还要包含对象哈希信息。
    FLAG_PERPG_OMAP = 8,   ///< omap data is in per-pg prefix; per-pg keys
  };

  std::string get_flags_string() const {
    std::string s;
    if (flags & FLAG_OMAP) {
      s = "omap";
    }
    if (flags & FLAG_PGMETA_OMAP) {
      s += "+pgmeta_omap";
    }
    if (flags & FLAG_PERPOOL_OMAP) {
      s += "+per_pool_omap";
    }
    if (flags & FLAG_PERPG_OMAP) {
      s += "+per_pg_omap";
    }
    return s;
  }

  // 任一指定属性存在即命中，查询不会改变布局。
  bool has_flag(unsigned f) const {
    return flags & f;
  }

  // 追加属性位，未指定的位保持不变。
  void set_flag(unsigned f) {
    flags |= f;
  }

  // 只撤销掩码指定的属性。
  void clear_flag(unsigned f) {
    flags &= ~f;
  }

  // 读取 OMAP 前先判断有无访问对应键空间的必要。
  bool has_omap() const {
    return has_flag(FLAG_OMAP);
  }

  // 从给定标志快照判断是否走 PG 元数据前缀。
  static bool is_pgmeta_omap(uint8_t flags) {
    return flags & FLAG_PGMETA_OMAP;
  }
  // 判断快照是否携带按池组织键的标记。
  static bool is_perpool_omap(uint8_t flags) {
    return flags & FLAG_PERPOOL_OMAP;
  }
  // 判断快照是否要求在键中加入 PG 定位信息。
  static bool is_perpg_omap(uint8_t flags) {
    return flags & FLAG_PERPG_OMAP;
  }
  // 对当前对象检查 PG 元数据布局。
  bool is_pgmeta_omap() const {
    return has_flag(FLAG_PGMETA_OMAP);
  }
  // 当前对象有按池标志时还需考虑优先级更高的按 PG 布局。
  bool is_perpool_omap() const {
    return has_flag(FLAG_PERPOOL_OMAP);
  }
  // 检查当前对象是否采用按 PG 组织的键。
  bool is_perpg_omap() const {
    return has_flag(FLAG_PERPG_OMAP);
  }

  // 旧布局只追加存在位，新布局同时置上按池和按 PG 两位。
  void set_omap_flags(bool legacy) {
    set_flag(FLAG_OMAP | (legacy ? 0 : (FLAG_PERPOOL_OMAP | FLAG_PERPG_OMAP)));
  }
  // PG 元数据对象同时标记可能有值和专用键前缀。
  void set_omap_flags_pgmeta() {
    set_flag(FLAG_OMAP | FLAG_PGMETA_OMAP);
  }

  // 清除 OMAP 时一并撤销布局位，避免后续沿用先前的键格式。
  void clear_omap_flag() {
    clear_flag(FLAG_OMAP |
	       FLAG_PGMETA_OMAP |
	       FLAG_PERPOOL_OMAP |
	       FLAG_PERPG_OMAP);
  }

  // 估算、编码和解码共用字段顺序，版本只影响尾部扩展项。
  template<typename T, typename P>
  friend std::enable_if_t<std::is_same_v<T, bluestore_onode_t> ||
                          std::is_same_v<T, const bluestore_onode_t>>
  _denc_friend(T& v, P& p, __u8& struct_v)
  {
    // 先保存对象编号和大小，再跟随属性与键布局标志。
    denc_varint(v.nid, p);
    denc_varint(v.size, p);
    denc(v.attrs, p);
    denc(v.flags, p);
    // 这里只处理分片目录，实际映射由外层另行编码。
    denc(v.extent_map_shards, p);
    // 分配提示随对象保留，重新加载后仍可用来选择写策略。
    denc_varint(v.expected_object_size, p);
    denc_varint(v.expected_write_size, p);
    denc_varint(v.alloc_hint_flags, p);
    // 版本一没有区域偏移表，不能从后续内容中误读。
    if (struct_v >= 2) {
      denc(v.zone_offset_refs, p);
    }
    // 只有版本三及以上携带分段大小，旧格式新建解码目标默认禁用分段。
    if (struct_v >= 3) {
      denc(v.segment_size, p);
    }
  }

  enum {
    FLAG_DEBUG_FORCE_V2 = 1, // debug runtime flag to test transistions v2 <-> v3
  };

  // Creation:
  // Object created on Tentacle+, gets v3 version.
  // Object gets its segment_size field initialized from bluestore_onode_segment_size.
  // If pool opt `compression_max_blob_size` is set and it is larger, it will be used.
  //
  // Upgrade:
  // Object created on earlier versions, when read on Tentacle+ get segment_size = 0.
  // This disables segmentation for the object. Tentacle will operate in legacy mode,
  // When object is written, it will be encoded in v3, with segment_size = 0.
  // In this mode spanning blobs are expected to be created.
  //
  // Downgrade:
  // When older BlueStore reads an object it skips v3 specific segment_size setting.
  // There is no change in any other encoding, object will be read without troubles.
  // Object that is only read, does not lose its v3 version.
  // When object is written back, its encoded in v2, losing its segment_size setting.

  DENC_HELPERS
  // 按实际将要写出的版本估算对象头空间。
  void bound_encode(size_t& p, uint64_t features) const {
    __u8 struct_v_to_use = 3;
    // 外层禁用分段时可要求使用版本二，估算时也跳过分段字段。
    if ((features & FLAG_DEBUG_FORCE_V2) != 0) {
      struct_v_to_use = 2;
    }
    DENC_START_UNCHECKED(struct_v_to_use, 1, p);
    // 按同一字段遍历规则为所选版本预留空间。
    _denc_friend(*this, p, struct_v_to_use);
    DENC_FINISH(p);
  }
  // 写出带版本的对象头，跨分片 Blob 和内联映射由外层继续追加。
  void encode(::ceph::buffer::list::contiguous_appender& p, uint64_t features) const {
    DENC_DUMP_PRE(bluestore_onode_t);
    __u8 struct_v_to_use = 3;
    // 强制旧布局时不写分段大小，使字段集合与版本号一致。
    if ((features & FLAG_DEBUG_FORCE_V2) != 0) {
      struct_v_to_use = 2;
    }
    DENC_START_UNCHECKED(struct_v_to_use, 1, p);
    // 按选定版本写入公共字段和允许的扩展项。
    _denc_friend(*this, p, struct_v_to_use);
    DENC_FINISH(p);
  }
  // 先依照磁盘上的实际版本消费输入，再应用本地分段策略。
  void decode(::ceph::buffer::ptr::const_iterator& p, uint64_t features = 0) {
    DENC_START_UNCHECKED(3, 1, p);
    // 读取时不能因本地使用旧布局就少消费版本三字段。
    _denc_friend(*this, p, struct_v); //decode what is
    // 禁用分段时清零已读入的分段大小，后续按旧规则操作。
    if ((features & FLAG_DEBUG_FORCE_V2) != 0) {
      this->segment_size = 0;
    }
    DENC_FINISH(p);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<bluestore_onode_t> generate_test_instances();
};
WRITE_CLASS_DENC(bluestore_onode_t::shard_info)
WRITE_CLASS_DENC_FEATURED(bluestore_onode_t)

std::ostream& operator<<(std::ostream& out, const bluestore_onode_t::shard_info& si);

// 延迟写记录保存重放所需的设备地址和字节内容，不依赖对象缓存继续存在。
/// writeahead-logged op
struct bluestore_deferred_op_t {
  // 操作类型写入日志，当前延迟队列只接受设备写。
  typedef enum {
    OP_WRITE = 1,
  } type_t;
  // 零是未填写状态，写入方创建操作后须显式指定写类型。
  __u8 op = 0;

  // 按数据消费顺序排列目标设备段，各段地址可以不连续。
  PExtentVector extents;
  // 保存实际待写字节，重放时按每段长度依次切取。
  ceph::buffer::list data;

  // 将操作码、物理段和数据一起编码，解码后可按原顺序重建写入。
  DENC(bluestore_deferred_op_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.op, p);
    // 每段的长度同时确定下一片数据在缓冲链中的起点。
    denc(v.extents, p);
    // 数据随日志进入键值事务，此处尚未提交目标设备写。
    denc(v.data, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<bluestore_deferred_op_t> generate_test_instances();
};
WRITE_CLASS_DENC(bluestore_deferred_op_t)


// 同一事务的延迟写随对象元数据一并提交，提交回调入队后再安排设备写。
/// writeahead-logged transaction
struct bluestore_deferred_transaction_t {
  // 入库前分配递增序号，用来生成日志键，稳定后按同一键清理。
  uint64_t seq = 0;
  // 队列按操作顺序准备写入，恢复时也逐项消费这些数据。
  std::list<bluestore_deferred_op_t> ops;
  // 为旧格式保留的释放集合，当前清理路径要求为空，事务释放另行跟踪。
  interval_set<uint64_t> released;  ///< allocations to release after tx

  // 新记录尚未分配正式日志序号。
  bluestore_deferred_transaction_t() : seq(0) {}

  // 保存可重放的事务内容，缓存写状态和完成回调仅留在运行时。
  DENC(bluestore_deferred_transaction_t, v, p) {
    DENC_START(1, 1, p);
    // 序号随值保存，正常清理时可据此重建日志键。
    denc(v.seq, p);
    // 设备写尚未稳定时，恢复路径可从日志重新取得操作及数据。
    denc(v.ops, p);
    // 即使当前集合为空也要保留旧格式中的字段位置。
    denc(v.released, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<bluestore_deferred_transaction_t> generate_test_instances();
};
WRITE_CLASS_DENC(bluestore_deferred_transaction_t)

// 压缩流前的头部给出解压算法和输入边界，设备填充不进入解压器。
struct bluestore_compression_header_t {
  // 解压时按此编号选取算法，默认未指定压缩算法。
  uint8_t type = Compressor::COMP_ALG_NONE;
  // 只计头部之后的压缩数据字节，不包含头部自身或对齐填充。
  uint32_t length = 0;
  // 保存压缩器交给解压器的可选参数，缺省与数值零分开表示。
  std::optional<int32_t> compressor_message;

  // 解码目标从空载荷和无附加参数开始。
  bluestore_compression_header_t() {}
  // 已选定算法时先设置编号，编码后再补充压缩长度。
  bluestore_compression_header_t(uint8_t _type)
    : type(_type) {}

  // 版本二在算法和长度之后扩展了可选的压缩器参数。
  DENC(bluestore_compression_header_t, v, p) {
    DENC_START(2, 1, p);
    denc(v.type, p);
    denc(v.length, p);
    // 解析旧版头部时跳过新字段，避免吞掉压缩流开头。
    if (struct_v >= 2) {
      denc(v.compressor_message, p);
    }
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<bluestore_compression_header_t> generate_test_instances();
};
WRITE_CLASS_DENC(bluestore_compression_header_t)

template <template <typename> typename V, class COUNTER_TYPE = int32_t>
class ref_counter_2hash_tracker_t {
  size_t num_non_zero = 0;
  size_t num_buckets = 0;
  V<COUNTER_TYPE> buckets1;
  V<COUNTER_TYPE> buckets2;

public:
  ref_counter_2hash_tracker_t(uint64_t mem_cap) {
    num_buckets = mem_cap / sizeof(COUNTER_TYPE) / 2;
    ceph_assert(num_buckets);
    buckets1.resize(num_buckets);
    buckets2.resize(num_buckets);
    reset();
  }

  size_t get_num_buckets() const {
    return num_buckets;
  }

  void inc(const char* hash_val, size_t hash_val_len, int n) {
    auto h = ceph_str_hash_rjenkins((const char*)hash_val, hash_val_len) %
      num_buckets;
    if (buckets1[h] == 0 && n) {
      ++num_non_zero;
    } else if (buckets1[h] == -n) {
      --num_non_zero;
    }
    buckets1[h] += n;
    h = ceph_str_hash_linux((const char*)hash_val, hash_val_len) % num_buckets;
    if (buckets2[h] == 0 && n) {
      ++num_non_zero;
    } else if (buckets2[h] == -n) {
      --num_non_zero;
    }
    buckets2[h] += n;
  }

  bool test_hash_conflict(
    const char* hash_val1,
    const char* hash_val2,
    size_t hash_val_len) const {

    auto h1 = ceph_str_hash_rjenkins((const char*)hash_val1, hash_val_len);
    auto h2 = ceph_str_hash_rjenkins((const char*)hash_val2, hash_val_len);
    auto h3 = ceph_str_hash_linux((const char*)hash_val1, hash_val_len);
    auto h4 = ceph_str_hash_linux((const char*)hash_val2, hash_val_len);
    return ((h1 % num_buckets) == (h2 % num_buckets)) &&
      ((h3 % num_buckets) == (h4 % num_buckets));
  }

  bool test_all_zero(const char* hash_val, size_t hash_val_len) const {
    auto h = ceph_str_hash_rjenkins((const char*)hash_val, hash_val_len);
    if (buckets1[h % num_buckets] != 0) {
      return false;
    }
    h = ceph_str_hash_linux((const char*)hash_val, hash_val_len);
    return buckets2[h % num_buckets] == 0;
  }

  // returns number of mismatching buckets
  size_t count_non_zero() const {
    return num_non_zero;
  }
  void reset() {
    for (size_t i = 0; i < num_buckets; i++) {
      buckets1[i] = 0;
      buckets2[i] = 0;
    }
    num_non_zero = 0;
  }
};

class shared_blob_2hash_tracker_t
  : public ref_counter_2hash_tracker_t<mempool::bluestore_fsck::vector> {

  static const size_t hash_input_len = 3;

  typedef std::array<uint64_t, hash_input_len> hash_input_t;

  static size_t get_hash_input_size() {
    return hash_input_len * sizeof(hash_input_t::value_type);
  }

  inline hash_input_t build_hash_input(uint64_t sbid, uint64_t offset) const;

  size_t au_void_bits = 0;


public:
  shared_blob_2hash_tracker_t(uint64_t mem_cap, size_t alloc_unit)
    : ref_counter_2hash_tracker_t(mem_cap) {
    ceph_assert(alloc_unit);
    ceph_assert(std::has_single_bit(alloc_unit));
    au_void_bits = std::countr_zero(alloc_unit);
  }
  void inc(uint64_t sbid, uint64_t offset, int n);
  void inc_range(uint64_t sbid, uint64_t offset, uint32_t len, int n);

  bool test_hash_conflict(
    uint64_t sbid,
    uint64_t offset,
    uint64_t sbid2,
    uint64_t offset2) const;
  bool test_all_zero(
    uint64_t sbid,
    uint64_t offset) const;
  bool test_all_zero_range(
    uint64_t sbid,
    uint64_t offset,
    uint32_t len) const;
};

// 分配恢复按共享编号暂存物理用量，扫描对象时再确定所属池。
class sb_info_t {
  // subzero value indicates (potentially) stray blob,
  // i.e. blob that has got no real references from onodes
  // 排序和查找取编号绝对值，符号另作状态标记。
  int64_t sbid = 0;

public:
  enum {
    // 用特殊值区分尚未归属的记录和已经计入某池的记录。
    INVALID_POOL_ID = INT64_MIN
  };

  // 首次遇到引用对象时填入池号，后续引用无需重复计入同一分配量。
  int64_t pool_id = INVALID_POOL_ID;
  // subzero value indicates compressed_allocated as well
  // 按最小分配单元计数，恢复时左移相应位数换回字节。
  int32_t allocated_chunks = 0;

  // 创建条目时保留传入编号的状态位，池号仍待确定。
  sb_info_t(int64_t _sbid = 0) : sbid(_sbid)
  {
  }
  // 两条记录仅按真实共享编号排序。
  bool operator< (const sb_info_t& other) const {
    return std::abs(sbid) < std::abs(other.sbid);
  }
  // 与查询键比较时也忽略内部符号，供二分定位使用。
  bool operator< (const uint64_t& other_sbid) const {
    return uint64_t(std::abs(sbid)) < other_sbid;
  }
  bool is_stray() const {
    return sbid < 0;
  }
  // 提供与磁盘键一致的无符号编号。
  uint64_t get_sbid() const {
    return uint64_t(std::abs(sbid));
  }
  // 确认归属状态时仅消去符号，已有计量和排序位置不变。
  void adopt() {
    sbid = std::abs(sbid);
  }
} __attribute__((packed));

// 利用共享键扫描通常有序的特点，把顺序输入和少量乱序输入分开保存。
// Space-efficient container to keep a set of sb_info structures
// given that the majority of entries are appended in a proper id-sorted
// order. Hence one can keep them in a regular vector and apply binary search
// whenever specific entry to be found.
// For the rare occasions when out-of-order append takes place - an auxilliary
// regular map is used.
struct sb_info_space_efficient_map_t {
  // large array sorted by the user
  // 主数组只按递增编号追加，便于紧凑保存大量记录。
  mempool::bluestore_fsck::vector<sb_info_t> items;
  // small additional set of items we maintain sorting ourselves
  // this would never keep an entry with id > items.back().id
  // 小数组接收乱序编号，自行维持有序以便二分查找。
  mempool::bluestore_fsck::vector<sb_info_t> aux_items;

  sb_info_t& add_maybe_stray(uint64_t sbid) {
    return _add(-int64_t(sbid));
  }
  // 恢复扫描按共享编号取得唯一条目，已存在时保留先前累计值。
  sb_info_t& add_or_adopt(uint64_t sbid) {
    auto& r = _add(sbid);
    // 统一为正编号后再交给调用者登记分配单元。
    r.adopt();
    return r;
  }
  // 先查主数组，再查乱序数组，未命中统一返回主数组尾后位置。
  auto find(uint64_t id) {
    // 主数组为空时还不会有乱序条目。
    if (items.size() != 0) {
      // 把末元素留作可解引用的候选位置，随后用编号核对是否真正命中。
      auto it = std::lower_bound(
	items.begin(),
	items.end() - 1,
	id,
	[](const sb_info_t& a, const uint64_t& b) {
	  return a < b;
	});
      // 即使查询编号大于最大值也要经过相等判断。
      if (it->get_sbid() == id) {
	return it;
      }
      // 主数组未命中且有乱序输入时才做第二次二分。
      if (aux_items.size() != 0) {
	auto it = std::lower_bound(
	  aux_items.begin(),
	  aux_items.end() - 1,
	  id,
	  [](const sb_info_t& a, const uint64_t& b) {
	    return a < b;
	  });
        // 返回实际命中的辅助数组元素，供调用者直接更新。
        if (it->get_sbid() == id) {
	  return it;
	}
      }
    }
    // 两处都没有记录，恢复方可退回扫描对象自身的物理段。
    return items.end();
  }
  // enumerates strays, order isn't guaranteed.
  void foreach_stray(std::function<void(const sb_info_t&)> cb) {
    for (auto& sbi : items) {
      if (sbi.is_stray()) {
	cb(sbi);
      }
    }
    for (auto& sbi : aux_items) {
      if (sbi.is_stray()) {
	cb(sbi);
      }
    }
  }
  // 对外用主数组尾后位置表示未找到共享编号。
  auto end() {
    return items.end();
  }

  // 扫描完成后可请求收缩两组数组的闲置容量。
  void shrink() {
    items.shrink_to_fit();
    aux_items.shrink_to_fit();
  }
  // 清除两处记录，再请求归还不再需要的容量。
  void clear() {
    items.clear();
    aux_items.clear();
    shrink();
  }
private:
  // 按真实编号选择顺序追加、复用旧条目或在辅助数组插入。
  sb_info_t& _add(int64_t id) {
    uint64_t n_id = uint64_t(std::abs(id));
    // 首项和刷新最大编号的项直接追加，不移动已有记录的相对顺序。
    if (items.size() == 0 || n_id > items.back().get_sbid()) {
      return items.emplace_back(id);
    }
    // 非递增输入可能重复，先查两组数组以免建立两份账目。
    auto it = find(n_id);
    if (it != items.end()) {
      return *it;
    }
    // 大于辅助数组末项时仍可直接追加。
    if (aux_items.size() == 0 || n_id > aux_items.back().get_sbid()) {
      return aux_items.emplace_back(id);
    }
    // do sorted insertion, may be expensive!
    // 其余乱序编号按绝对值二分定位，插入可能移动后续元素。
    it = std::upper_bound(
      aux_items.begin(),
      aux_items.end(),
      n_id,
      [](const uint64_t& a, const sb_info_t& b) {
	return a < b.get_sbid();
      });
    // 返回新条目的引用，数组再次扩容后需重新查找。
    return *aux_items.emplace(it, id);
  }
};

// 重建分配信息时分别汇总扫描进度与按池恢复的空间计量。
struct  read_alloc_stats_t {
  // 累计扫描的对象元数据记录数。
  uint32_t onode_count             = 0;
  // 单独统计外置区间映射分片，避免与对象数混计。
  uint32_t shard_count             = 0;

  // 恢复位图时跳过的无效设备映射数，空洞也会进入该计数。
  uint32_t skipped_illegal_extent  = 0;

  // 从共享记录恢复并计量的共享块数。
  uint64_t shared_blob_count      = 0;
  // 记录扫描中识别出的压缩块数。
  uint64_t compressed_blob_count   = 0;
  // 跨分片保存的 Blob 单独计数。
  uint64_t spanning_blob_count     = 0;
  uint64_t insert_count            = 0;
  // 按处理的区间累计，不能直接用它推算设备用量。
  uint64_t extent_count            = 0;

  // 按逻辑池号分开累计，避免共享物理段因多次引用重复入账。
  std::map<uint64_t, volatile_statfs> actual_pool_vstatfs;
  // 汇合各池的恢复结果，供存储层更新空间统计。
  volatile_statfs actual_store_vstatfs;
};
std::ostream& operator<<(std::ostream& out, const read_alloc_stats_t& stats);

#endif
