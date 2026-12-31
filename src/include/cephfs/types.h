// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */
#ifndef CEPH_CEPHFS_TYPES_H
#define CEPH_CEPHFS_TYPES_H

#include <algorithm> // for std::find_if()
#include <cstdint>
#include <list>
#include <map>
#include <ostream>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "include/client_t.h"
#include "include/compact_set.h"
#include "include/encoding.h"
#include "include/fs_types.h"
#include "include/ceph_fs.h"
#include "include/ceph_fs_encoder.h"
#include "include/object.h" // for snapid_t
#include "include/types.h" // for version_t
#include "include/utime.h"

#include "include/ceph_assert.h"
#include <boost/serialization/strong_typedef.hpp>

// MDS 读取基础 inode 等持久化记录时先核对这个格式标识。
#define CEPH_FS_ONDISK_MAGIC "ceph fs volume v011"
// 内部 inode 编号按此上限为各个 MDS rank 预留位置。
#define MAX_MDS                   0x100

namespace ceph { class Formatter; }
class JSONObj;

// 全局编号标识一个 MDS 实例，同一 rank 可先后由不同实例承担。
BOOST_STRONG_TYPEDEF(uint64_t, mds_gid_t)
// 零值表示未指定 MDS 实例。
extern const mds_gid_t MDS_GID_NONE;

// 让按实例索引的哈希表直接使用底层整数的散列值。
template <>
struct std::hash<mds_gid_t> {
  // 只对全局编号求散列，不引入实例当前承担的 rank。
  size_t operator()(const mds_gid_t& gid) const
  {
    return hash<uint64_t> {}(gid);
  }
};

// 按原始 64 位整数写出实例编号，布局不随特性位变化。
inline void encode(const mds_gid_t &v, bufferlist& bl, uint64_t features = 0) {
  uint64_t vv = v;
  encode_raw(vv, bl);
}

// 先读完整的原始整数，再赋给强类型的实例编号。
inline void decode(mds_gid_t &v, bufferlist::const_iterator& p) {
  uint64_t vv;
  decode_raw(vv, p);
  v = vv;
}

// 文件系统编号用于区分同一集群内的多个 CephFS 命名空间。
typedef int32_t fs_cluster_id_t;
// 负一表示未指定文件系统，零仍可指向旧系统的匿名文件系统。
constexpr fs_cluster_id_t FS_CLUSTER_ID_NONE = -1;

// The namespace ID of the anonymous default filesystem from legacy systems
constexpr fs_cluster_id_t FS_CLUSTER_ID_ANONYMOUS = 0;

// 非负 rank 标识文件系统内的 MDS 职位，负值另作策略标记。
typedef int32_t mds_rank_t;
// 目录没有显式绑定目标时使用此值。
constexpr mds_rank_t MDS_RANK_NONE		= -1;
// 分布式临时绑定由目录分布策略选择目标。
constexpr mds_rank_t MDS_RANK_EPHEMERAL_DIST	= -2;
// 随机临时绑定用此标志区别于显式目标。
constexpr mds_rank_t MDS_RANK_EPHEMERAL_RAND	= -3;
// 未单独绑定但受均衡掩码约束的目录也可成为辅助子树。
constexpr mds_rank_t MDS_RANK_MASK              = -4;

// 目录分片汇总和递归汇总各自维护统计版本。
struct scatter_info_t {
  // 汇总方用已入账版本核对增量基线，初始版本为零。
  version_t version = 0;
};

// 一个目录分片的直属条目统计也可作为整个目录的汇总值。
struct frag_info_t : public scatter_info_t {
  // 直属文件和子目录各算一项，不下钻子目录。
  int64_t size() const { return nfiles + nsubdirs; }

  // 重新汇总前连同版本、时间和变更属性一起复位。
  void zero() {
    *this = frag_info_t();
  }

  // 把分片相对已入账副本的净变化并入目录，基线由调用方更新。
  // *this += cur - acc;
  void add_delta(const frag_info_t &cur, const frag_info_t &acc, bool *touched_mtime=0, bool *touched_chattr=0) {
    // 多个分片可乱序汇入，只有更晚的修改时间才能推进目录时间。
    if (cur.mtime > mtime) {
      mtime = cur.mtime;
      // 可选输出只置真，保留此前分片已触发的时间更新。
      if (touched_mtime)
	*touched_mtime = true;
    }
    // 变更属性独立取最大值，即使时间相同也可能推进。
    if (cur.change_attr > change_attr) {
      change_attr = cur.change_attr;
      // 调用方可据此决定是否递增目录 inode 的变更属性。
      if (touched_chattr)
	*touched_chattr = true;
    }
    // 两类计数分别扣除已入账部分，删除条目时差值可以为负。
    nfiles += cur.nfiles - acc.nfiles;
    nsubdirs += cur.nsubdirs - acc.nsubdirs;
  }

  // 全量重算时每个分片贡献一次完整计数。
  void add(const frag_info_t& other) {
    // 汇总时间取各分片最新值，避免最后遍历的旧分片覆盖它。
    if (other.mtime > mtime)
      mtime = other.mtime;
    // 选择最大的变更属性，避免把各分片的序号相加。
    if (other.change_attr > change_attr)
      change_attr = other.change_attr;
    // 直属文件和子目录分别累计，供目录统计校验。
    nfiles += other.nfiles;
    nsubdirs += other.nsubdirs;
  }

  // 校验重算值时允许右侧记录更新，版本和变更属性不参与判断。
  bool same_sums(const frag_info_t &o) const {
    return mtime <= o.mtime &&
	nfiles == o.nfiles &&
	nsubdirs == o.nsubdirs;
  }

  // 将统计版本、时间、两类计数和变更属性写入分片记录。
  void encode(ceph::buffer::list &bl) const;
  // 读取早于第三版的记录时将缺失的变更属性补为零。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
  static std::list<frag_info_t>  generate_test_instances();

  // this frag
  // 分片内条目变化的修改时间，用于推进目录的时间。
  utime_t mtime;
  // 分片记录的变更属性可在时间未推进时标识变化。
  uint64_t change_attr = 0;
  // 直属非目录条目数，远程链接也可贡献此计数。
  int64_t nfiles = 0;        // files
  // 只计直接挂在本层的子目录。
  int64_t nsubdirs = 0;      // subdirs
};
WRITE_CLASS_ENCODER(frag_info_t)

// 完整比较覆盖统计版本和变更属性，条件比核对计数更严格。
inline bool operator==(const frag_info_t &l, const frag_info_t &r) {
  return memcmp(&l, &r, sizeof(l)) == 0;
}
// 任一对象表示字节不同都会判为分片统计有差异。
inline bool operator!=(const frag_info_t &l, const frag_info_t &r) {
  return !(l == r);
}

std::ostream& operator<<(std::ostream &out, const frag_info_t &f);

// 递归统计沿目录树向上传递，供配额检查和子树用量核算。
struct nest_info_t : public scatter_info_t {
  // 文件数配额合计递归文件和目录，快照数单独记账。
  int64_t rsize() const { return rfiles + rsubdirs; }

  // 清空整份递归统计，重算目录时由调用方计入目录自身。
  void zero() {
    *this = nest_info_t();
  }

  // 移除一棵子树的计数贡献时仍保留较新的变更时间。
  void sub(const nest_info_t &other) {
    add(other, -1);
  }
  // 用系数决定加减方向，默认并入一份完整的子树用量。
  void add(const nest_info_t &other, int fac=1) {
    // 时间只向前推进，即使本次扣除的是最新变更的子树。
    if (other.rctime > rctime)
      rctime = other.rctime;
    // 字节、文件、目录和快照四项按同一方向调整。
    rbytes += fac*other.rbytes;
    rfiles += fac*other.rfiles;
    rsubdirs += fac*other.rsubdirs;
    rsnaps += fac*other.rsnaps;
  }

  // 只传播当前用量与已入账用量之差，避免重复累计整棵子树。
  // *this += cur - acc;
  void add_delta(const nest_info_t &cur, const nest_info_t &acc) {
    // 递归变更时间取较新值，不随用量减少而回退。
    if (cur.rctime > rctime)
      rctime = cur.rctime;
    // 每个维度独立扣除基线，文件长度变化无需改变文件数。
    rbytes += cur.rbytes - acc.rbytes;
    rfiles += cur.rfiles - acc.rfiles;
    rsubdirs += cur.rsubdirs - acc.rsubdirs;
    rsnaps += cur.rsnaps - acc.rsnaps;
  }

  // 四项用量须相同，右侧时间可以更晚，统计版本不参与校验。
  bool same_sums(const nest_info_t &o) const {
    return rctime <= o.rctime &&
        rbytes == o.rbytes &&
        rfiles == o.rfiles &&
        rsubdirs == o.rsubdirs &&
        rsnaps == o.rsnaps;
  }

  // 序列化递归统计时保留旧字段的占位以维持后续字段偏移。
  void encode(ceph::buffer::list &bl) const;
  // 读回各项用量并消费已废弃的锚点计数字段。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
  static std::list<nest_info_t> generate_test_instances();

  // this frag + children
  // 子树中汇入的最新 inode 变更时间。
  utime_t rctime;
  // 递归统计的逻辑字节数，供字节配额检查。
  int64_t rbytes = 0;
  // 子树内计入递归统计的文件数。
  int64_t rfiles = 0;
  // 目录 inode 汇总时包含自身，单个目录分片只汇入所辖子项。
  int64_t rsubdirs = 0;
  // 子树快照数独立于文件和目录计数。
  int64_t rsnaps = 0;
};
WRITE_CLASS_ENCODER(nest_info_t)

// 比较整个递归统计的对象表示，版本变化也会影响结果。
inline bool operator==(const nest_info_t &l, const nest_info_t &r) {
  return memcmp(&l, &r, sizeof(l)) == 0;
}
// 与已入账副本逐字节比较可发现尚未同步的差异。
inline bool operator!=(const nest_info_t &l, const nest_info_t &r) {
  return !(l == r);
}

std::ostream& operator<<(std::ostream &out, const nest_info_t &n);

// 客户端以 inode 号和快照号共同定位缓存中的文件视图。
struct vinodeno_t {
  // 默认构造留下两个成员各自的初值，供后续解码填充。
  vinodeno_t() {}
  // 调用方显式传入视图，当前版本使用 CEPH_NOSNAP。
  vinodeno_t(inodeno_t i, snapid_t s) : ino(i), snapid(s) {}

  // 固定先写 inode 号再写快照号，使同一文件的多个视图可区分。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    encode(ino, bl);
    encode(snapid, bl);
  }
  // 按写入顺序消费两个编号，恢复完整的缓存键。
  void decode(ceph::buffer::list::const_iterator& p) {
    using ceph::decode;
    decode(ino, p);
    decode(snapid, p);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<vinodeno_t> generate_test_instances() {
    std::list<vinodeno_t> ls;
    ls.emplace_back();
    ls.push_back(vinodeno_t(1, 2));
    return ls;
  }
  // 同一文件的不同快照可共享此 inode 号。
  inodeno_t ino;
  // 快照号区分历史视图、当前视图和快照目录。
  snapid_t snapid;
};
WRITE_CLASS_ENCODER(vinodeno_t)

// 只有文件身份和快照视图都相同才能命中同一个键。
inline bool operator==(const vinodeno_t &l, const vinodeno_t &r) {
  return l.ino == r.ino && l.snapid == r.snapid;
}
// 同一 inode 的不同快照也判为不同键。
inline bool operator!=(const vinodeno_t &l, const vinodeno_t &r) {
  return !(l == r);
}
// 先按 inode 聚集同一文件的各个视图，再按快照号排序。
inline bool operator<(const vinodeno_t &l, const vinodeno_t &r) {
  return
    l.ino < r.ino ||
    (l.ino == r.ino && l.snapid < r.snapid);
}

// 目录名映射规则随元数据传递，字符串使用宿主指定的分配器。
template<template<typename> class Allocator>
class charmap_md_t {
public:
  // 当前格式将大小写策略、规范化形式和字符编码一起保存。
  static constexpr int STRUCT_V = 1;
  // 解码此格式至少需要支持第一版。
  static constexpr int COMPAT_V = 1;

  // 两个规则名称均由当前对象持有，分配方式与宿主一致。
  using str_t = std::basic_string<char, std::char_traits<char>, Allocator<char>>;

  // 新规则默认区分大小写并采用预设的规范化和编码方式。
  charmap_md_t() = default;
  // 从提供同名字段的规则对象复制三项配置。
  charmap_md_t(auto const& cimd) {
    casesensitive = cimd.casesensitive;
    normalization = cimd.normalization;
    encoding = cimd.encoding;
  }
  // 通过访问器复制规则，目标字符串接管视图中的内容。
  charmap_md_t<Allocator>& operator=(auto const& other) {
    casesensitive = other.is_casesensitive();
    normalization = other.get_normalization();
    encoding = other.get_encoding();
    return *this;
  }

  // 将三项规则封装为带版本和长度的独立载荷。
  void encode(ceph::buffer::list& bl, uint64_t features) const {
    ENCODE_START(STRUCT_V, COMPAT_V, bl);
    ceph::encode(casesensitive, bl);
    ceph::encode(normalization, bl);
    ceph::encode(encoding, bl);
    ENCODE_FINISH(bl);
  }
  // 先校验载荷头，再按约定顺序恢复名称处理规则。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(STRUCT_V, p);
    ceph::decode(casesensitive, p);
    ceph::decode(normalization, p);
    ceph::decode(encoding, p);
    DECODE_FINISH(p);
  }

  void print(std::ostream& os) const {
    os << "charmap_md_t(s=" << casesensitive << " f=" << normalization << " e=" << encoding << ")";
  }

  // 返回借用内部字符串的规范化名称，修改源字符串后需重新获取。
  std::string_view get_normalization() const {
    return std::string_view(normalization);
  }
  // 编码名称视图的有效期受当前对象及其字符串存储限制。
  std::string_view get_encoding() const {
    return std::string_view(encoding);
  }
  // 复制规范化名称，调用方无需保留传入的视图。
  void set_normalization(std::string_view sv) {
    normalization = sv;
  }
  // 保存字符编码名称，此处不执行字符转换。
  void set_encoding(std::string_view sv) {
    encoding = sv;
  }
  // 将大小写差异保留为名称匹配条件。
  void mark_casesensitive() {
    casesensitive = true;
  }
  // 将目录标为按不区分大小写的规则匹配名称。
  void mark_caseinsensitive() {
    casesensitive = false;
  }
  // 查询当前策略，供调用方选择名称处理方式。
  bool is_casesensitive() const {
    return casesensitive;
  }

  void dump(ceph::Formatter* f) const;

  // 读取预设规范化形式，不受当前目录覆盖值影响。
  constexpr std::string_view get_default_normalization() const {
    return DEFAULT_NORMALIZATION;
  }

  // 读取预设字符编码，供恢复默认配置时使用。
  constexpr std::string_view get_default_encoding() const {
    return DEFAULT_ENCODING;
  }

private:
  // 默认使用 Unicode 规范分解形式。
  static constexpr std::string_view DEFAULT_NORMALIZATION = "nfd";
  // 默认按 UTF-8 解释名称。
  static constexpr std::string_view DEFAULT_ENCODING = "utf8";

  // 大小写策略独立于规范化形式。
  bool casesensitive = true;
  // 保存当前目录采用的规范化形式名称。
  str_t normalization{DEFAULT_NORMALIZATION};
  // 保存当前目录采用的字符编码名称。
  str_t encoding{DEFAULT_ENCODING};
};



// 指定查询哪一类配额是否启用。
typedef enum {
  // 仅检查递归文件和目录总数上限。
  QUOTA_MAX_FILES,
  // 仅检查递归逻辑字节上限。
  QUOTA_MAX_BYTES,
  // 任一维度设有限额即可命中。
  QUOTA_ANY
} quota_max_t;

// 目录配额只保存上限，实际用量来自递归统计。
struct quota_info_t
{
  // 按字节上限、数量上限的顺序写出配额记录。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(max_bytes, bl);
    encode(max_files, bl);
    ENCODE_FINISH(bl);
  }
  // 在版本和长度约束下读回两个有符号上限。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, p);
    decode(max_bytes, p);
    decode(max_files, p);
    DECODE_FINISH(p);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<quota_info_t> generate_test_instances();

  // 两项都必须非负，零表示该维度不限额。
  bool is_valid() const {
    return max_bytes >=0 && max_files >=0;
  }
  // 只检查指定上限是否非零，负值须由有效性检查另行拒绝。
  bool is_enabled(quota_max_t type=QUOTA_ANY) const {
    switch (type) {
    // 数量配额不受字节上限影响。
    case QUOTA_MAX_FILES:
      return !!max_files;
    // 字节配额不受数量上限影响。
    case QUOTA_MAX_BYTES:
      return !!max_bytes;
    // 默认查询接受任一非零上限。
    case QUOTA_ANY:
    default:
      return !!max_bytes || !!max_files;
    }
  }
  void decode_json(JSONObj *obj);

  // 非零时，递归用量加上新增字节超过此值才触发客户端配额拒绝。
  int64_t max_bytes = 0;
  // 递归文件和目录总数达到非零上限即可阻止继续创建。
  int64_t max_files = 0;
};
WRITE_CLASS_ENCODER(quota_info_t)

// 配额相等要求两个上限的对象表示一致。
inline bool operator==(const quota_info_t &l, const quota_info_t &r) {
  return memcmp(&l, &r, sizeof(l)) == 0;
}

std::ostream& operator<<(std::ostream &out, const quota_info_t &n);

// MDS 按客户端记录可写范围和已刷新的快照边界。
struct client_writeable_range_t {
  // 旧版 inode 只保存字节范围，缺少快照进度。
  struct byte_range_t {
    // 起点和上界以字节计，MDS 用上界作为客户端的最大文件长度。
    uint64_t first = 0, last = 0;    // interval client can write to
    // 默认零范围尚未授予增长空间。
    byte_range_t() {}
    void decode_json(JSONObj *obj);
  };

  // 将字节范围和快照进度作为同一条客户端记录保存。
  void encode(ceph::buffer::list &bl) const;
  // 按起点、上界、快照进度的顺序还原记录。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<client_writeable_range_t> generate_test_instances();

  // 该客户端获准写入的文件范围。
  byte_range_t range;
  // 数据和元数据已刷至的快照号，用于裁剪历史版本的范围记录。
  snapid_t follows = 0;     // aka "data+metadata flushed thru"
};

// 兼容旧版客户端映射，只从输入消费两个范围端点。
inline void decode(client_writeable_range_t::byte_range_t& range, ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  decode(range.first, bl);
  decode(range.last, bl);
}

WRITE_CLASS_ENCODER(client_writeable_range_t)

std::ostream& operator<<(std::ostream& out, const client_writeable_range_t& r);

// 即使可写上界相同，快照刷新进度不同也不能视为同一记录。
inline bool operator==(const client_writeable_range_t& l,
		       const client_writeable_range_t& r) {
  return l.range.first == r.range.first && l.range.last == r.range.last &&
    l.follows == r.follows;
}

// 内联数据把内容和版本分开管理，空文件无需分配缓冲链表。
struct inline_data_t {
public:
  // 初始状态只有版本号，首次设置内容时才分配容器。
  inline_data_t() {}
  // 复制版本并按需建立独立的缓冲链表容器。
  inline_data_t(const inline_data_t& o) : version(o.version) {
    // 源对象未分配容器时保留默认空指针。
    if (o.blp)
      set_data(*o.blp);
  }
  // 赋值同时替换版本与内容，避免沿用目标的旧字节。
  inline_data_t& operator=(const inline_data_t& o) {
    version = o.version;
    // 源对象带有缓冲链表时复用目标已有容器。
    if (o.blp)
      set_data(*o.blp);
    else
      // 源对象没有内容容器时释放目标原有容器。
      free_data();
    return *this;
  }

  // 仅释放内容，是否停用内联数据由版本单独表示。
  void free_data() {
    blp.reset();
  }
  // 用当前内容覆盖输出，允许调用方重复使用同一缓冲链表。
  void get_data(ceph::buffer::list& ret) const {
    // 存在容器时复制链表，底层数据缓冲区仍可共享。
    if (blp)
      ret = *blp;
    else
      // 缺少容器时清空输出，防止调用方读到上次结果。
      ret.clear();
  }
  // 保存传入链表，版本推进由外层更新逻辑负责。
  void set_data(const ceph::buffer::list& bl) {
    // 仅首次写入或释放后重写才需要分配链表。
    if (!blp)
      blp.reset(new ceph::buffer::list);
    *blp = bl;
  }
  // 返回内联内容的字节数，未分配和空链表都算零。
  size_t length() const { return blp ? blp->length() : 0; }

  // 只比较内容，长度相同且为零时短路，避免解引用空指针。
  bool operator==(const inline_data_t& o) const {
   return length() == o.length() &&
	  (length() == 0 ||
	   (*const_cast<ceph::buffer::list*>(blp.get()) == *const_cast<ceph::buffer::list*>(o.blp.get())));
  }
  // 内容版本不同本身不会导致此处判为不等。
  bool operator!=(const inline_data_t& o) const {
    return !(*this == o);
  }
  // 写出版本和带长度的内容，未分配时也写入空链表。
  void encode(ceph::buffer::list &bl) const;
  // 按记录长度恢复内容，零长度会释放旧容器。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<inline_data_t> generate_test_instances();
  // 初始版本为 1，CEPH_INLINE_NONE 表示不使用内联数据。
  version_t version = 1;

private:
  // 独占链表容器的生命周期，按需分配以节省 inode 空间。
  std::unique_ptr<ceph::buffer::list> blp;
};
WRITE_CLASS_ENCODER(inline_data_t)

// 区分普通统计、递归统计和目录分片树三类损坏。
enum {
  DAMAGE_STATS,     // statistics (dirstat, size, etc)
  DAMAGE_RSTATS,    // recursive statistics (rstat, accounted_rstat)
  DAMAGE_FRAGTREE   // fragtree -- repair by searching
};


// 保存当前实现无法解释的可选元数据，供重新编码时透传。
template<template<typename> class Allocator>
class unknown_md_t {
public:
  // 载荷已带结构头，直接写出可避免额外添加向量长度。
  void encode(ceph::buffer::list& bl, uint64_t features) const {
    encode_nohead(payload, bl);
  }
  // 依据未知结构自身的长度消费一项，保留下一个选项的起点。
  void decode(ceph::buffer::list::const_iterator& p) {
    bufferlist bl;
    // 校验长度并保留版本、兼容版本、长度和正文。
    DECODE_UNKNOWN(bl, p);
    auto blp = bl.cbegin();
    // 将完整记录复制到由宿主分配器管理的字节数组。
    blp.copy(blp.get_remaining(), payload);
  }

  void print(std::ostream& os) const {
    os << "unknown_md_t(len=" << payload.size() << ")";
  }
  void dump(ceph::Formatter* f) const;

private:
  // 保存含结构头的原始记录，类型编号另存在外层。
  std::vector<uint8_t,Allocator<uint8_t>> payload;
};

// 隔离选项记录启用状态及设置时间，供子卷隔离检查使用。
template<template<typename> class Allocator>
class quarantine_md_t {
public:
  // 第一版同时写入开关和两个时间分量。
  static constexpr int STRUCT_V = 1;
  // 读取隔离选项至少需要支持第一版。
  static constexpr int COMPAT_V = 1;

  // 新建此选项默认启用，缺少整个选项时 inode 视为未隔离。
  bool enabled = true;
  // 隔离时间的整秒部分。
  uint64_t quarantined_at_sec = 0;
  // 不足一秒的余量以纳秒保存。
  uint32_t quarantined_at_nsec = 0;

  // 默认构造不会读取时钟，设置方另行填入时间。
  quarantine_md_t() = default;

  // 按启用位、秒、纳秒的顺序持久化隔离状态。
  void encode(ceph::buffer::list& bl, uint64_t features) const {
    ENCODE_START(STRUCT_V, COMPAT_V, bl);
    ceph::encode(enabled, bl);
    ceph::encode(quarantined_at_sec, bl);
    ceph::encode(quarantined_at_nsec, bl);
    ENCODE_FINISH(bl);
  }
  // 从同一版本化记录还原开关及隔离时间。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(STRUCT_V, p);
    ceph::decode(enabled, p);
    ceph::decode(quarantined_at_sec, p);
    ceph::decode(quarantined_at_nsec, p);
    DECODE_FINISH(p);
  }

  // 分开保存时间的整秒和秒内余量，避免丢失精度。
  void set_timestamp(utime_t t) {
    quarantined_at_sec = t.sec();
    quarantined_at_nsec = t.nsec();
  }
  // 将两个分量合并为调用方使用的 Ceph 时间值。
  utime_t get_timestamp() const {
    return utime_t(quarantined_at_sec, quarantined_at_nsec);
  }

  void print(std::ostream& os) const {
    os << "quarantine_md_t(enabled=" << enabled
       << " at=" << utime_t(quarantined_at_sec, quarantined_at_nsec) << ")";
  }
  void dump(ceph::Formatter* f) const;
};

// 服务端选项表规定持久化类型编号与具体载荷的对应关系。
template<template<typename> class Allocator>
struct optmetadata_server_t {
  // 候选类型的排列必须与下方枚举编号一致。
  using opts = std::variant<
    unknown_md_t<Allocator>,
    charmap_md_t<Allocator>,
    quarantine_md_t<Allocator>
  >;
  // 编号零留给未知载荷，末尾哨兵只表示候选数量。
  enum kind_t : uint64_t {
    UNKNOWN,
    CHARMAP,
    QUARANTINE,
    _MAX
  };
};

// 客户端独立声明可识别的选项，已知编号须与服务端对齐。
template<template<typename> class Allocator>
struct optmetadata_client_t {
  // 解码按下标选取载荷类型，首项接收未知格式。
  using opts = std::variant<
    unknown_md_t<Allocator>,
    charmap_md_t<Allocator>,
    quarantine_md_t<Allocator>
  >;
  // 名称映射和隔离沿用服务端的编号顺序。
  enum kind_t : uint64_t {
    UNKNOWN,
    CHARMAP,
    QUARANTINE,
    _MAX
  };
};

// 按运行时编号选取默认对象，调用方须保证下标小于候选数。
template<typename... Ts>
void defconstruct_type(std::variant<Ts...>& v, std::size_t i)
{
  constexpr auto N = sizeof...(Ts);
  // 每个候选类型提供一个默认值，查表时复制到目标变体。
  static const std::array<std::variant<Ts...>, N> lookup = {Ts{}...};
  v = lookup[i];
}

// 单个可选项同时保存原始编号和本端能够处理的载荷。
template<typename M, template<typename> class Allocator>
struct optmetadata_singleton {
  // 由客户端或服务端的类型表决定可用载荷。
  using optmetadata_t = typename M::opts;
  // 使用与载荷表配套的编号枚举。
  using kind_t = typename M::kind_t;

  // 构造时保留原始编号，仅在选择本地载荷时转换类型。
  optmetadata_singleton(kind_t kind = kind_t::UNKNOWN)
  {
    u64kind = (uint64_t)kind;
    // 按本端识别的类型初始化变体，供后续访问或解码。
    defconstruct_type(optmetadata, get_kind());
  }

  // 将原始编号映射到本端枚举，未知编号仍可用于回写。
  auto get_kind() const {
    constexpr auto optsmax = std::variant_size_v<optmetadata_t>;
    // 编译期核对候选数和未知项位置，具体枚举顺序仍须人工保持一致。
    static_assert(kind_t::_MAX == optsmax);
    static_assert(kind_t::UNKNOWN == 0);
    // 严格大于才回退，等于候选数时仍会返回不能用于查表的哨兵。
    if (u64kind > optsmax) {
      return kind_t::UNKNOWN;
    } else {
      return (kind_t)u64kind;
    }
  }
  // 按具体类型取得可写引用，类型与当前载荷不符时访问失败。
  template<template< template<typename> class > class T>
  auto& get_meta() {
    return std::get< T<Allocator> >(optmetadata);
  }
  // 只读访问同样要求调用方预先确定当前载荷类型。
  template<template< template<typename> class > class T>
  auto& get_meta() const {
    return std::get< T<Allocator> >(optmetadata);
  }

  void print(std::ostream& os) const {
    os << "(k=" << u64kind << " m=";
    std::visit([&os](auto& o) { o.print(os); }, optmetadata);
    os << ")";
  }
  void dump(ceph::Formatter* f) const;

  // 单项不另套版本头，先写原始编号再写载荷自己的格式。
  void encode(ceph::buffer::list& bl, uint64_t features) const {
    // no versioning, use optmetadata
    ceph::encode(u64kind, bl);
    // 由当前变体选择编码器，未知项仍写回保存的字节。
    std::visit([&bl, features](auto& o) { o.encode(bl, features); }, optmetadata);
  }

  // 解码时先读类型编号，再决定如何消费其后的载荷。
  void decode(ceph::buffer::list::const_iterator& p) {
    ceph::decode(u64kind, p);
    // 重建对应类型的默认对象，替换上一次解码留下的状态。
    *this = optmetadata_singleton((kind_t)u64kind);
    // 将同一个输入迭代器交给选中的载荷解码器继续推进。
    std::visit([&p](auto& o) { o.decode(p); }, optmetadata);
  }

  // 插入排序依据原始编号，未识别的不同编号仍有各自的位置。
  bool operator<(const optmetadata_singleton& other) const {
    return u64kind < other.u64kind;
  }

  // 相等判断先比较本地识别的类型，再比较载荷对象表示。
  bool operator == (const optmetadata_singleton& other) const {
    // 两端映射出的类型不同就无需访问各自载荷。
    if (this->get_kind() != other.get_kind()) {
      return false;
    }

    // 两个未知编号都可映射到未知类型，此处不会再比较原始编号。
    return std::visit(
      [](auto& this_optmetadata, auto& other_optmetadata)
      {
	// FIXME: optmetadata's can be an instance of unknown_md_t or
	// charmap_md_t. former should memcmp() since there's no other way but
	// latter should not. See https://tracker.ceph.com/issues/73382.
        // 此处比较对象自身的字节，不能据此推断动态分配的内容相等。
	return memcmp(&this_optmetadata, &other_optmetadata, sizeof(this_optmetadata)) == 0;
      },
      optmetadata, other.optmetadata);
  }

  // 不等判断沿用单项比较对类型和对象表示的约束。
  bool operator != (const optmetadata_singleton& other) const {
    return !(*this == other);
  }

private:
  // 保留线上原始编号，避免透传时把未知类型改写为零。
  uint64_t u64kind = 0;
  // 活动成员决定实际采用的编解码和访问方式。
  optmetadata_t optmetadata;
};

// 一个 inode 的可选项集中存放，按编号有序插入。
template<typename Singleton, template<typename> class Allocator>
struct optmetadata_multiton {
  // 集合外层版本独立于每个选项的载荷版本。
  static constexpr int STRUCT_V = 1;
  // 第一版读取方即可识别当前集合封装。
  static constexpr int COMPAT_V = 1;

  // 查找接口沿用单项定义的类型编号。
  using optkind_t = typename Singleton::kind_t;
  // 顺序容器使用宿主分配器，插入移动元素时可能使旧引用失效。
  using optvec_t = std::vector<Singleton,Allocator<Singleton>>;

  // 在集合版本头内写入选项序列，各项自行保存类型编号。
  void encode(ceph::buffer::list& bl, uint64_t features) const {
    // no versioning, use payload
    ENCODE_START(STRUCT_V, COMPAT_V, bl);
    ceph::encode(opts, bl);
    ENCODE_FINISH(bl);
  }
  // 按输入顺序恢复选项，此处不重新排序或去重。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(STRUCT_V, p);
    ceph::decode(opts, p);
    DECODE_FINISH(p);
  }

  void print(std::ostream& os) const {
    os << "optm(len=" << opts.size() << " " << opts << ")";
  }
  void dump(ceph::Formatter* f) const;

  // 按本端识别的类型查找，首次命中即可确认存在。
  bool has_opt(optkind_t kind) const {
    auto f = [kind](auto& o) {
      return o.get_kind() == kind;
    };
    auto it = std::find_if(opts.begin(), opts.end(), std::move(f));
    return it != opts.end();
  }
  // 只读查询直接解引用首个匹配项，调用前须确认存在。
  auto& get_opt(optkind_t kind) const {
    auto f = [kind](auto& o) {
      return o.get_kind() == kind;
    };
    auto it = std::find_if(opts.begin(), opts.end(), std::move(f));
    return *it;
  }
  // 可写查询不会补建缺项，调用方须先检查或使用创建接口。
  auto& get_opt(optkind_t kind) {
    auto f = [kind](auto& o) {
      return o.get_kind() == kind;
    };
    auto it = std::find_if(opts.begin(), opts.end(), std::move(f));
    return *it;
  }
  // 复用已有配置，缺失时才按编号插入默认载荷。
  auto& get_or_create_opt(optkind_t kind) {
    auto f = [kind](auto& o) {
      return o.get_kind() == kind;
    };
    // 首次命中即返回原对象，避免重置已配置的字段。
    if (auto it = std::find_if(opts.begin(), opts.end(), std::move(f)); it != opts.end()) {
      return *it;
    }
    // 在已排序序列中找到首个不小于目标编号的位置。
    auto it = std::lower_bound(opts.begin(), opts.end(), kind);
    // 插入可能使原迭代器失效，使用容器返回的新位置。
    it = opts.emplace(it, kind);
    return *it;
  }
  // 删除所有映射到指定类型的选项，缺失时保持集合不变。
  void del_opt(optkind_t kind) {
    auto f = [kind](auto& o) {
      return o.get_kind() == kind;
    };
    // 先将保留项前移，再一次性擦除尾部区间。
    auto it = std::remove_if(opts.begin(), opts.end(), std::move(f));
    opts.erase(it, opts.end());
  }

  // 返回实际保存的选项条数，包含未知载荷。
  auto size() const {
    return opts.size();
  }

  // 按存储顺序与服务端选项集合逐项比较。
  bool operator == (const optmetadata_multiton<optmetadata_singleton<optmetadata_server_t<Allocator>,Allocator>, Allocator>& other) const
  {
    // 条数不同就无法逐项对应。
    if (size() != other.size())
      return false;

    auto it_this = opts.begin();
    auto it_other = other.opts.begin();
    // 两个迭代器同步前进，每轮核对同一位置的选项。
    while (it_this != opts.end() && it_other != opts.end()) {
      // 任意一项不同即可终止比较。
      if (*it_this != *it_other) {
        return false;
      }

      ++it_this;
      ++it_other;
    }

    // 等长序列全部通过单项比较后才视为相等。
    return true;
  }

  // 集合差异沿用顺序敏感的相等判断。
  bool operator != (const optmetadata_multiton<optmetadata_singleton<optmetadata_server_t<Allocator>,Allocator>, Allocator>& other) const
  {
    return !(*this == other);
  }

private:
  // 保存各项本体，查询返回的引用指向此向量内部。
  optvec_t opts;
};

// 为容器编码提供单项入口，将特性位传给具体载荷。
template<typename T, template<typename> class Allocator>
static inline void encode(optmetadata_singleton<T, Allocator> const& o, ::ceph::buffer::list& bl, uint64_t features=0)
{
  ENCODE_DUMP_PRE();
  o.encode(bl, features);
  ENCODE_DUMP_POST(cl);
}
// 让容器解码器按单项编号恢复对应载荷。
template<typename T, template<typename> class Allocator>
static inline void decode(optmetadata_singleton<T, Allocator>& o, ::ceph::buffer::list::const_iterator& p)
{
  o.decode(p);
}

// 为 inode 编码提供完整选项集合的写入入口。
template<typename Singleton, template<typename> class Allocator>
static inline void encode(optmetadata_multiton<Singleton,Allocator> const& o, ::ceph::buffer::list& bl, uint64_t features=0)
{
  ENCODE_DUMP_PRE();
  o.encode(bl, features);
  ENCODE_DUMP_POST(cl);
}
// 从当前位置解码整个选项集合并推进输入迭代器。
template<typename Singleton, template<typename> class Allocator>
static inline void decode(optmetadata_multiton<Singleton,Allocator>& o, ::ceph::buffer::list::const_iterator& p)
{
  o.decode(p);
}

// MDS 用这份 inode 记录保存命名空间属性、数据布局和可恢复的更新状态。
template<template<typename> class Allocator = std::allocator>
struct inode_t {

  /**
   * ***************
   * XXX Do not forget to add any new fields to the compare() function.
   * ***************
   */

  // 持久化选项使用服务端类型表和当前 inode 的分配器。
  using optmetadata_singleton_server_t = optmetadata_singleton<optmetadata_server_t<Allocator>,Allocator>;
  // 以客户端编号索引可写字节范围和快照刷新进度。
  using client_range_map = std::map<client_t,client_writeable_range_t,std::less<client_t>,Allocator<std::pair<const client_t,client_writeable_range_t>>>;

  // 最低位沿用旧版分布式临时绑定的布尔值。
  static const uint8_t F_EPHEMERAL_DISTRIBUTED_PIN = (1<<0);
  // 第二位标记静默操作在此 inode 受阻。
  static const uint8_t F_QUIESCE_BLOCK             = (1<<1);

  // 新 inode 从空布局开始，后续由创建路径设置或继承布局。
  inode_t()
  {
    // 统一使用默认构造值作为未设置布局的标记。
    clear_layout();
  }

  // file type
  // 只检查模式中的类型位，识别需要解析链接目标的符号链接。
  bool is_symlink() const { return (mode & S_IFMT) == S_IFLNK; }
  // 目录类型决定是否使用目录分片和目录布局。
  bool is_dir()     const { return (mode & S_IFMT) == S_IFDIR; }
  // 只匹配普通文件，设备和符号链接均不命中。
  bool is_file()    const { return (mode & S_IFMT) == S_IFREG; }

  // 非零表示仍有截断待收尾，后续缩短请求须等待。
  bool is_truncating() const { return (truncate_pending > 0); }
  // 设置长度时也走此重载，若有加密尾块则保留载荷供异步阶段使用。
  void truncate(uint64_t old_size, uint64_t new_size, ::ceph::buffer::list::const_iterator fblp) {
    // 先登记逻辑长度和截断序号，沿用普通截断的记账规则。
    truncate(old_size, new_size);
    // 复制迭代器剩余的全部字节，使尾块信息可随 inode 保存。
    fblp.copy(fblp.get_remaining(), fscrypt_last_block);
  }
  // 登记一次待执行的截断，实际对象操作由 MDCache 后续发起。
  void truncate(uint64_t old_size, uint64_t new_size) {
    // 禁止扩长，带加密尾块时对齐后的新旧长度可以相等。
    ceph_assert(new_size <= old_size);
    // 缩短前记住历史长度高水位，避免被较小的新长度覆盖。
    if (old_size > max_size_ever)
      max_size_ever = old_size;
    // 保存旧末端，供后续按字节计算需要裁剪的区间。
    truncate_from = old_size;
    // 同步调整逻辑长度和递归字节数，供父目录按差量记账。
    size = new_size;
    rstat.rbytes = new_size;
    // 单独保存此次截断目标，后续文件增长也能区分原截断边界。
    truncate_size = size;
    // 为对象截断请求分配新序号，区分先后两次截断。
    truncate_seq++;
    // MDCache 在对象操作回调后扣减计数，应用完成日志后才唤醒等待者。
    truncate_pending++;
  }

  // 这里只判断是否偏离空布局，不负责校验条带参数是否合法。
  bool has_layout() const {
    return layout != file_layout_t();
  }

  // 还原为空布局，清除当前条带参数和存储池选择。
  void clear_layout() {
    layout = file_layout_t();
  }

  // MDS 按一个布局周期向上对齐客户端可写上界。
  uint64_t get_layout_size_increment() const {
    // 一个周期覆盖条带数乘以单个对象大小的字节数。
    return layout.get_period();
  }

  // 当前递归统计与父目录已记账副本有任何差异就需要同步。
  bool is_dirty_rstat() const { return !(rstat == accounted_rstat); }

  // 查询指定客户端获准使用的最大文件长度，单位为字节。
  uint64_t get_client_range(client_t client) const {
    auto it = client_ranges.find(client);
    // 没有授权记录时返回零，不借用其他客户端的范围。
    return it != client_ranges.end() ? it->second.range.last : 0;
  }

  // 汇总所有客户端的最大可写上界，空表返回零。
  uint64_t get_max_size() const {
    uint64_t max = 0;
      // 逐个检查现有授权，保留覆盖范围最远的末端。
      for (std::map<client_t,client_writeable_range_t>::const_iterator p = client_ranges.begin();
	   p != client_ranges.end();
	   ++p)
	if (p->second.range.last > max)
	  max = p->second.range.last;
      return max;
  }
  // 统一调整已有客户端的上界，不为新客户端创建记录。
  void set_max_size(uint64_t new_max) {
    // 零上界撤销整张范围表，同时丢弃各条快照进度。
    if (new_max == 0) {
      client_ranges.clear();
    } else {
      // 非零时只改每项末端，保留起点和刷新进度。
      for (std::map<client_t,client_writeable_range_t>::iterator p = client_ranges.begin();
	   p != client_ranges.end();
	   ++p)
	p->second.range.last = new_max;
    }
  }

  // 生成历史 inode 时裁去已刷过该快照区间的客户端记录。
  void trim_client_ranges(snapid_t last) {
    std::map<client_t, client_writeable_range_t>::iterator p = client_ranges.begin();
    // 遍历期间可能删除当前节点，每轮只向前推进一次。
    while (p != client_ranges.end()) {
      // 刷新进度已覆盖区间末尾时，历史副本无需再跟踪该客户端。
      if (p->second.follows >= last)
        // 先取得下一位置再删除旧节点，避免继续使用失效迭代器。
	client_ranges.erase(p++);
      else
	++p;
    }
  }

  // 用版本相等判断本轮是否标记了反向路径更新，不能据此确认已写入对象。
  bool is_backtrace_updated() const {
    return backtrace_version == version;
  }
  // 可指定投影版本，传零时使用当前 inode 版本。
  void update_backtrace(version_t pv=0) {
    backtrace_version = pv ? pv : version;
  }

  // 文件切换数据池时记住旧池，并标记本版需更新反向路径。
  void add_old_pool(int64_t l) {
    backtrace_version = version;
    // 集合按池编号去重，重复经过同一个池不会新增记录。
    old_pools.insert(l);
  }

  // 只更新指定掩码覆盖的位，保留同一字节中的其他策略。
  void set_flag(bool v, uint8_t flag) {
    // 开启时合并掩码，关闭时仅清除目标位。
    if (v) {
      flags |= flag;
    } else {
      flags &= ~(flag);
    }
  }
  // 掩码覆盖范围内任一位置位即返回真。
  bool get_flag(uint8_t flag) const {
    return flags&flag;
  }
  // 控制目录是否采用分布式临时绑定策略。
  void set_ephemeral_distributed_pin(bool v) {
    set_flag(v, F_EPHEMERAL_DISTRIBUTED_PIN);
  }
  // 查询分布式临时绑定开关，不涉及随机绑定概率。
  bool get_ephemeral_distributed_pin() const {
    return get_flag(F_EPHEMERAL_DISTRIBUTED_PIN);
  }
  // 设置静默请求在此 inode 上的阻断标记。
  void set_quiesce_block(bool v) {
    set_flag(v, F_QUIESCE_BLOCK);
  }
  // MDS 据此决定是否停止在此 inode 上继续静默操作。
  bool get_quiesce_block() const {
    return get_flag(F_QUIESCE_BLOCK);
  }

  // 查询名称映射选项是否存在，读取前须先确认。
  bool has_charmap() const {
    return optmetadata.has_opt(optmetadata_singleton_server_t::kind_t::CHARMAP);
  }
  // 返回既有名称映射的只读引用，缺项时不能直接调用。
  auto& get_charmap() const {
    auto& opt = optmetadata.get_opt(optmetadata_singleton_server_t::kind_t::CHARMAP);
    // 从已定位的选项取出具体规则，避免复制字符串。
    return opt.template get_meta< charmap_md_t >();
  }
  // 返回可修改的现有规则，调用方须保证选项存在。
  auto& get_charmap() {
    auto& opt = optmetadata.get_opt(optmetadata_singleton_server_t::kind_t::CHARMAP);
    // 修改此引用会直接更新向量中保存的名称映射。
    return opt.template get_meta< charmap_md_t >();
  }
  // 获取或新建名称映射，已有的目录规则会保留。
  auto& set_charmap() {
    auto& opt = optmetadata.get_or_create_opt(optmetadata_singleton_server_t::kind_t::CHARMAP);
    // 返回具体载荷供调用方填写策略和编码。
    return opt.template get_meta< charmap_md_t >();
  }
  // 删除名称映射选项后不能再沿用指向它的引用。
  void del_charmap() {
    optmetadata.del_opt(optmetadata_singleton_server_t::kind_t::CHARMAP);
  }

  // 查询本 inode 记录的隔离状态，祖先隔离由外层遍历判断。
  bool has_quarantined() const {
    // 缺少选项时直接返回未隔离，避免解引用查找末尾。
    if (!optmetadata.has_opt(optmetadata_singleton_server_t::kind_t::QUARANTINE))
      return false;
    // 存在记录时仍须检查开关，不能只凭类型认定已隔离。
    auto& opt = optmetadata.get_opt(optmetadata_singleton_server_t::kind_t::QUARANTINE);
    return opt.template get_meta< quarantine_md_t >().enabled;
  }

  // 取得可写隔离配置，新建时默认启用，已有项保持原状态。
  auto& set_quarantine() {
    auto& opt = optmetadata.get_or_create_opt(optmetadata_singleton_server_t::kind_t::QUARANTINE);
    // 调用方通过返回的引用设置隔离时间和开关。
    return opt.template get_meta< quarantine_md_t >();
  }

  // 移除本地隔离记录，使后续查询走缺项分支。
  void del_quarantine() {
    optmetadata.del_opt(optmetadata_singleton_server_t::kind_t::QUARANTINE);
  }

  // 按特性位写出可持久化的 inode 字段。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 从版本化记录恢复 inode，兼容旧字段布局。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static void client_ranges_cb(client_range_map& c, JSONObj *obj);
  static void old_pools_cb(compact_set<int64_t, std::less<int64_t>, Allocator<int64_t> >& c, JSONObj *obj);
  void decode_json(JSONObj *obj);
  static std::list<inode_t> generate_test_instances();
  // 对同一 inode 分别报告版本先后和内容是否分歧。
  /**
   * Compare this inode_t with another that represent *the same inode*
   * at different points in time.
   * @pre The inodes are the same ino
   *
   * @param other The inode_t to compare ourselves with
   * @param divergent A bool pointer which will be set to true
   * if the values are different in a way that can't be explained
   * by one being a newer version than the other.
   *
   * @returns 1 if we are newer than the other, 0 if equal, -1 if older.
   */
  int compare(const inode_t &other, bool *divergent) const;

  // base (immutable)
  // 文件系统内的 inode 号，比较不同版本时必须一致。
  inodeno_t ino = 0;
  // 特殊文件对应的设备编号。
  uint32_t   rdev = 0;    // if special file

  // affected by any inode change...
  // inode 属性的变更时间，目录汇总也可能推进此值。
  utime_t    ctime;   // inode change time
  // 创建时间独立保存，不随普通属性修改而更新。
  utime_t    btime;   // birth time

  // perm (namespace permissions)
  // 高位标识文件类型，权限位参与命名空间访问检查。
  uint32_t   mode = 0;
  // 所有者用户编号，用于选择属主权限。
  uid_t      uid = 0;
  // 所属组编号，用于判断调用者是否适用组权限。
  gid_t      gid = 0;

  // nlink
  // 记录指向该 inode 的硬链接计数。
  int32_t    nlink = 0;

  // file (data access)
  // 目录布局指定目录项名称的散列方式。
  ceph_dir_layout dir_layout = {};    // [dir only]
  // 文件布局保存条带单元、条带数、对象大小和数据池信息。
  file_layout_t layout;
  // 保留曾使用的池编号，供更新旧池中的反向路径信息。
  compact_set<int64_t, std::less<int64_t>, Allocator<int64_t>> old_pools;
  // 普通文件以字节记录逻辑长度，目录条目数另有分片统计。
  uint64_t   size = 0;        // on directory, # dentries
  // 保存历史最大长度，当前文件缩短时仍需保留。
  uint64_t   max_size_ever = 0; // max size the file has ever been
  // 传给对象层的截断序号，用于区分不同轮次。
  uint32_t   truncate_seq = 0;
  // 分别记录本次截断的目标长度和原始长度，单位为字节。
  uint64_t   truncate_size = 0, truncate_from = 0;
  // 尚待完成的截断次数，完成日志应用前仍可能有请求等待。
  uint32_t   truncate_pending = 0;
  // 文件数据修改时间，目录也可由分片汇总推进。
  utime_t    mtime;   // file data modify time.
  // 保存最近访问时间，显式设置时间时可向前或向后调整。
  utime_t    atime;   // file data access time.
  // 显式改时间时递增，用序号区分主动回拨和陈旧时间。
  uint32_t   time_warp_seq = 0;  // count of (potential) mtime/atime timewarps (i.e., utimes())
  // 小文件内容可随 inode 保存，版本标明是否仍使用内联数据。
  inline_data_t inline_data; // FIXME check

  // change attribute
  // 变更序号使时间戳相同的属性修改仍可区分。
  uint64_t   change_attr = 0;

  // 逐客户端跟踪上界，不能用全局最大值代替单个客户端的授权。
  client_range_map client_ranges;  // client(s) can write to these ranges

  // dirfrag, recursive accountin
  // 本 inode 的文件锁保护直属统计，汇总分片时按已记账版本取差。
  frag_info_t dirstat;         // protected by my filelock
  // 本 inode 的嵌套统计锁保护当前子树用量。
  nest_info_t rstat;           // protected by my nestlock
  // 父目录的嵌套统计锁保护这份已入账基线，避免重复上报。
  nest_info_t accounted_rstat; // protected by parent's nestlock

  // 两项上限与当前递归用量分开保存。
  quota_info_t quota;

  // 目录显式绑定的 MDS rank，默认没有指定目标。
  mds_rank_t export_pin = MDS_RANK_NONE;

  // 随机临时绑定概率，零表示不按此概率选取。
  double export_ephemeral_random_pin = 0;
  /**
   * N.B. previously this was a bool for distributed_ephemeral_pin which is
   * encoded as a __u8. We take advantage of that to harness the remaining 7
   * bits to avoid adding yet another field to this struct. This is safe also
   * because the integral conversion of a bool to int (__u8) is well-defined
   * per the standard as 0 (false) and 1 (true):
   *
   *     [conv.integral]
   *     If the destination type is bool, see [conv.bool]. If the source type is
   *     bool, the value false is converted to zero and the value true is converted
   *     to one.
   *
   * So we can be certain the other bits have not be set during
   * encoding/decoding due to implementation defined compiler behavior.
   *
   */
  // 复用旧布尔字段的字节，同时容纳分布式绑定和静默阻断位。
  uint8_t flags = 0;

  // special stuff
  // 权威端的 inode 版本，决定比较时哪份记录更新。
  version_t version = 0;           // auth only
  // 权威端单独维护的数据版本，参与跨版本一致性检查。
  version_t file_data_version = 0; // auth only
  // 扩展属性版本可独立于其他 inode 属性推进。
  version_t xattr_version = 0;

  // 保存最近一次完整检查开始时的时间戳。
  utime_t last_scrub_stamp;    // start time of last complete scrub
  // 与检查时间配对，标识该次完整检查开始时的版本。
  version_t last_scrub_version = 0;// (parent) start version of last complete scrub

  // 标记最近需要更新反向路径的 inode 版本。
  version_t backtrace_version = 0;

  // 此处预留最早快照号，inode 编码序列未写入它，CInode 另存快照边界。
  snapid_t oldest_snap;

  // 记录解除链接前的路径，供移入孤立目录后追溯。
  std::basic_string<char,std::char_traits<char>,Allocator<char>> stray_prior_path; //stores path before unlink

  // 保存随权限属性传递的文件系统加密元数据。
  std::vector<uint8_t,Allocator<uint8_t>> fscrypt_auth;
  // 保存随文件属性更新的加密元数据。
  std::vector<uint8_t,Allocator<uint8_t>> fscrypt_file;
  // 保存截断请求的尾块头和可能存在的数据，完成时清除。
  std::vector<uint8_t,Allocator<uint8_t>> fscrypt_last_block;

  // 可扩展选项集中存放名称映射、隔离及未识别的载荷。
  optmetadata_multiton<optmetadata_singleton_server_t,Allocator> optmetadata;

private:
  // 由较新副本检查旧副本的高水位和序号是否出现倒退。
  bool older_is_consistent(const inode_t &other) const;
};

// 比较二进制字段时先核对长度，再按字节检查内容。
template<template<typename> class Allocator>
inline bool operator==(std::vector<uint8_t,Allocator<uint8_t>> l,
	          std::vector<uint8_t,Allocator<uint8_t>> r) {
  return l.size() == r.size() && memcmp(l.data(), r.data(), l.size()) == 0;
}

// 长度不同直接判异，避免按较长数组的长度读取较短数组。
template<template<typename> class Allocator>
inline bool operator!=(std::vector<uint8_t,Allocator<uint8_t>> l,
	          std::vector<uint8_t,Allocator<uint8_t>> r) {
  return l.size() != r.size() || memcmp(l.data(), r.data(), l.size()) != 0;
}

// These methods may be moved back to mdstypes.cc when we have pmr
// 按固定顺序编码 inode，新增尾部字段须与解码版本分支对应。
template<template<typename> class Allocator>
void inode_t<Allocator>::encode(ceph::buffer::list &bl, uint64_t features) const
{
  // 写出第二十版结构头，最低兼容版本为六。
  ENCODE_START(20, 6, bl);

  // 先写文件身份、设备号和属性变更时间。
  encode(ino, bl);
  encode(rdev, bl);
  encode(ctime, bl);

  // 连续写入模式、属主、属组，保留权限判断所需信息。
  encode(mode, bl);
  encode(uid, bl);
  encode(gid, bl);

  // 链接数之后仍须为旧版锚定标志保留位置。
  encode(nlink, bl);
  {
    // removed field
    bool anchored = 0;
    // 即使不再使用该字段也写入假值，以免布局字段错位。
    encode(anchored, bl);
  }

  // 目录散列布局与文件条带布局分别保存。
  encode(dir_layout, bl);
  // 将特性位传给文件布局编码器以选择兼容格式。
  encode(layout, bl, features);
  // 当前长度与截断序号、目标、起点和待完成次数一同保存。
  encode(size, bl);
  encode(truncate_seq, bl);
  encode(truncate_size, bl);
  encode(truncate_from, bl);
  encode(truncate_pending, bl);
  // 访问和修改时间之后保存显式时间调整序号。
  encode(mtime, bl);
  encode(atime, bl);
  encode(time_warp_seq, bl);
  // 保留各客户端的写入范围及对应的快照进度。
  encode(client_ranges, bl);

  // 同时持久化当前统计和已入账基线，恢复后仍可计算净变化。
  encode(dirstat, bl);
  encode(rstat, bl);
  encode(accounted_rstat, bl);

  // 分别保留 inode、数据、扩展属性和反向路径的版本。
  encode(version, bl);
  encode(file_data_version, bl);
  encode(xattr_version, bl);
  encode(backtrace_version, bl);
  // 旧池集合和长度高水位记录当前布局与长度无法表达的历史。
  encode(old_pools, bl);
  encode(max_size_ever, bl);
  // 内联记录携带自己的版本，随后写入目录配额。
  encode(inline_data, bl);
  encode(quota, bl);

  // 保留移动到孤立目录前的路径。
  encode(stray_prior_path, bl);

  // 将完整检查的起始版本和时间配对写入。
  encode(last_scrub_version, bl);
  encode(last_scrub_stamp, bl);

  // 创建时间与变更属性沿用第十四版追加的位置。
  encode(btime, bl);
  encode(change_attr, bl);

  // 显式绑定目标先于后续版本新增的临时策略。
  encode(export_pin, bl);

  // 随机概率与复用旧布尔字段的标志字节分别编码。
  encode(export_ephemeral_random_pin, bl);
  encode(flags, bl);

  // 保留第十七版的加密标志，后面的向量即使为空也要编码。
  encode(!fscrypt_auth.empty(), bl);
  // 权限和文件载荷分开保存，尾块信息用于恢复截断。
  encode(fscrypt_auth, bl);
  encode(fscrypt_file, bl);
  encode(fscrypt_last_block, bl);

  // 在固定字段之后追加带独立版本头的可选项集合。
  encode(optmetadata, bl, features);

  // 回填结构长度，让兼容的读取方可以跳过不认识的尾部。
  ENCODE_FINISH(bl);
}

// 按记录自身的版本恢复字段，旧格式缺失的部分按各分支处理。
template<template<typename> class Allocator>
void inode_t<Allocator>::decode(ceph::buffer::list::const_iterator &p)
{
  // 第六版起检查长度及兼容版本，第二十版记录要求的最低版本为六，可通过十九的兼容检查。
  DECODE_START_LEGACY_COMPAT_LEN(19, 6, 6, p);

  // 先恢复文件身份和变更时间，顺序须与写入端一致。
  decode(ino, p);
  decode(rdev, p);
  decode(ctime, p);

  // 读取模式和属主信息，恢复命名空间权限属性。
  decode(mode, p);
  decode(uid, p);
  decode(gid, p);

  // 链接数之后消费旧锚定标志，其值不再用于 inode 状态。
  decode(nlink, p);
  {
    bool anchored;
    decode(anchored, p);
  }

  // 第四版才有目录布局，更早的记录从文件布局继续读取。
  if (struct_v >= 4)
    decode(dir_layout, p);
  else {
    // FIPS zeroization audit 20191117: this memset is not security related.
    // 旧记录没有目录散列配置，显式清空该结构。
    memset(&dir_layout, 0, sizeof(dir_layout));
  }
  // 读取文件布局、逻辑长度和本轮截断的两个边界及序号。
  decode(layout, p);
  decode(size, p);
  decode(truncate_seq, p);
  decode(truncate_size, p);
  decode(truncate_from, p);
  // 第五版起保存待完成次数，旧版按没有在途截断处理。
  if (struct_v >= 5)
    decode(truncate_pending, p);
  else
    truncate_pending = 0;
  // 时间值与调整序号一起恢复，以便识别显式改时。
  decode(mtime, p);
  decode(atime, p);
  decode(time_warp_seq, p);
  // 第三版起每个客户端的范围记录还包含快照进度。
  if (struct_v >= 3) {
    decode(client_ranges, p);
  } else {
    // 旧版映射的值只有两个字节偏移，须按旧值类型解码。
    std::map<client_t, client_writeable_range_t::byte_range_t> m;
    decode(m, p);
    // 按客户端编号逐项补入范围，新建记录的快照进度保持零。
    for (auto q = m.begin(); q != m.end(); ++q)
      client_ranges[q->first].range = q->second;
  }

  // 先还原直属统计，再配对恢复递归用量及已入账副本。
  decode(dirstat, p);
  decode(rstat, p);
  decode(accounted_rstat, p);

  // 分别恢复 inode、文件数据和扩展属性版本。
  decode(version, p);
  decode(file_data_version, p);
  decode(xattr_version, p);
  // 第二版起须消费反向路径版本，即使稍后会将旧值作废。
  if (struct_v >= 2)
    decode(backtrace_version, p);
  // 第七版起可以恢复布局变更前使用过的池。
  if (struct_v >= 7)
    decode(old_pools, p);
  // 第八版起单独记录历史长度高水位。
  if (struct_v >= 8)
    decode(max_size_ever, p);
  // 第九版起记录可包含内联内容及其版本。
  if (struct_v >= 9) {
    decode(inline_data, p);
  } else {
    // 更早的文件按未使用内联数据处理，避免误用初始版本。
    inline_data.version = CEPH_INLINE_NONE;
  }
  // 第十版以前的反向路径版本不可信，置零以触发更新。
  if (struct_v < 10)
    backtrace_version = 0; // force update backtrace
  // 第十一版起才从输入读取目录配额。
  if (struct_v >= 11)
    decode(quota, p);

  // 第十二版起保留解除链接前的原路径。
  if (struct_v >= 12) {
    std::string tmp;
    decode(tmp, p);
    // 在临时字符串析构前复制到使用 inode 分配器的成员中。
    stray_prior_path = std::string_view(tmp);
  }

  // 第十三版起读取最近完整检查的版本与时间。
  if (struct_v >= 13) {
    decode(last_scrub_version, p);
    decode(last_scrub_stamp, p);
  }
  // 第十四版起有创建时间和变更属性，旧记录将两者复位。
  if (struct_v >= 14) {
    decode(btime, p);
    decode(change_attr, p);
  } else {
    btime = utime_t();
    change_attr = 0;
  }

  // 第十五版起保存显式绑定目标，旧记录不能默认为 rank 零。
  if (struct_v >= 15) {
    decode(export_pin, p);
  } else {
    export_pin = MDS_RANK_NONE;
  }

  // 第十六版起读取随机绑定概率和策略位，旧记录关闭这些策略。
  if (struct_v >= 16) {
    decode(export_ephemeral_random_pin, p);
    decode(flags, p);
  } else {
    export_ephemeral_random_pin = 0;
    flags = 0;
  }

  // 第十七版的加密标志仅占位，不决定后续字段是否存在。
  if (struct_v >= 17) {
    bool fscrypt_flag;
    decode(fscrypt_flag, p); // ignored
  }

  // 第十八版起按版本读取两份加密元数据，即使旧标志为假。
  if (struct_v >= 18) {
    decode(fscrypt_auth, p);
    decode(fscrypt_file, p);
  }

  // 第十九版起恢复截断时留存的加密尾块信息。
  if (struct_v >= 19) {
    decode(fscrypt_last_block, p);
  }

  // 第二十版起从固定字段之后解码可选元数据集合。
  if (struct_v >= 20) {
    decode(optmetadata, p);
  }

  // 对带长度的记录检查越界并跳过尚未识别的尾部。
  DECODE_FINISH(p);
}

template<template<typename> class Allocator>
auto inode_t<Allocator>::generate_test_instances() -> std::list<inode_t>
{
  std::list<inode_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().ino = 1;
  // i am lazy.
  return ls;
}

// 返回值只描述版本先后，调用方还须读取分歧标志。
template<template<typename> class Allocator>
int inode_t<Allocator>::compare(const inode_t<Allocator> &other, bool *divergent) const
{
  // 只有同一 inode 的历史版本才能按这些条件比较。
  ceph_assert(ino == other.ino);
  // 输出指针必须有效，每次比较都重新判定是否分歧。
  *divergent = false;
  // 版本相同就核对下列字段，不能用版本先后解释其差异。
  if (version == other.version) {
    // 核对范围由此列表限定，例如配额和导出绑定没有参与。
    if (rdev != other.rdev ||
        ctime != other.ctime ||
        btime != other.btime ||
        mode != other.mode ||
        uid != other.uid ||
        gid != other.gid ||
        nlink != other.nlink ||
        memcmp(&dir_layout, &other.dir_layout, sizeof(dir_layout)) ||
        layout != other.layout ||
        old_pools != other.old_pools ||
        size != other.size ||
        max_size_ever != other.max_size_ever ||
        truncate_seq != other.truncate_seq ||
        truncate_size != other.truncate_size ||
        truncate_from != other.truncate_from ||
        truncate_pending != other.truncate_pending ||
        mtime != other.mtime ||
        atime != other.atime ||
        time_warp_seq != other.time_warp_seq ||
        // 内联数据相等只比较内容，此处不单独核对内联版本。
        inline_data != other.inline_data ||
	change_attr != other.change_attr ||
        // 各客户端的范围和快照进度以及统计基线都影响一致性。
        client_ranges != other.client_ranges ||
        dirstat != other.dirstat ||
        rstat != other.rstat ||
        accounted_rstat != other.accounted_rstat ||
        file_data_version != other.file_data_version ||
        xattr_version != other.xattr_version ||
        backtrace_version != other.backtrace_version ||
        // 加密载荷和可选项分别沿用各自的不等判断。
	fscrypt_auth != other.fscrypt_auth ||
	fscrypt_file != other.fscrypt_file ||
	fscrypt_last_block != other.fscrypt_last_block ||
	optmetadata != other.optmetadata) {
      // 任一受检字段不符即标记同版分歧。
      *divergent = true;
    }
    // 即使发现分歧，同版的顺序结果仍为零。
    return 0;
  // 本端较新时只检查按约定不能回退的字段。
  } else if (version > other.version) {
    // 旧副本若有更大的序号或高水位，就无法用正常更新解释。
    *divergent = !older_is_consistent(other);
    return 1;
  } else {
    ceph_assert(version < other.version);
    // 对端较新时交换检查方向，仍由较新者核对较旧者。
    *divergent = !other.older_is_consistent(*this);
    return -1;
  }
}

// 验证新旧版本间的单调性，允许当前长度等可变字段缩小。
template<template<typename> class Allocator>
bool inode_t<Allocator>::older_is_consistent(const inode_t<Allocator> &other) const
{
  // 历史最大长度、截断序号和时间调整序号不能随版本倒退。
  if (max_size_ever < other.max_size_ever ||
      truncate_seq < other.truncate_seq ||
      time_warp_seq < other.time_warp_seq ||
      // 内联内容可以改变，但内联版本和各项统计版本不能降低。
      inline_data.version < other.inline_data.version ||
      dirstat.version < other.dirstat.version ||
      rstat.version < other.rstat.version ||
      accounted_rstat.version < other.accounted_rstat.version ||
      // 数据、扩展属性和反向路径版本也分别检查是否回退。
      file_data_version < other.file_data_version ||
      xattr_version < other.xattr_version ||
      backtrace_version < other.backtrace_version) {
    // 任一受检值倒退都足以判定版本演进不一致。
    return false;
  }
  // 通过只表示未发现上述倒退，不要求两份内容相同。
  return true;
}

// 通用编码入口将协商特性透传给 inode 和文件布局。
template<template<typename> class Allocator>
inline void encode(const inode_t<Allocator> &c, ::ceph::buffer::list &bl, uint64_t features)
{
  ENCODE_DUMP_PRE();
  c.encode(bl, features);
  ENCODE_DUMP_POST(cl);
}
// 通用解码入口沿用 inode 内部的版本兼容规则。
template<template<typename> class Allocator>
inline void decode(inode_t<Allocator> &c, ::ceph::buffer::list::const_iterator &p)
{
  c.decode(p);
}

// 隔离操作码区分无操作、设置和解除，供请求处理选择动作。
enum {
  // 当前请求不改变隔离状态。
  QUARANTINE_NONE = 0,
  // 请求为目标添加隔离。
  QUARANTINE_ADD  = 1,
  // 请求移除目标的隔离。
  QUARANTINE_DEL  = 2
};
#endif
