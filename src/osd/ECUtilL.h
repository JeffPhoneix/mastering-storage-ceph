// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <ostream>
#include "erasure-code/ErasureCodeInterface.h"
#include "include/buffer_fwd.h"
#include "include/ceph_assert.h"
#include "include/encoding.h"
#include "common/Formatter.h"

namespace ECLegacy {
namespace ECUtilL {

// 兼容后端按整条带组织编解码，在对象和单片两套字节坐标间换算。
class stripe_info_t {
  // 一个条带承载的对象数据字节数，不计校验块。
  const uint64_t stripe_width;
  // 每条带在每个分片上占用的字节数。
  const uint64_t chunk_size;
  // 数据块数量决定对象长度与整条带单片长度的倍率。
  const unsigned int k; // Can be calculated with a division from above. Better to cache.
  // 校验块数量计入布局表容量。
  const unsigned int m;
  // 按编码顺序查实际分片号。
  const std::vector<int> chunk_mapping;
  // 按实际分片号反查块在编码布局中的序号。
  const std::vector<unsigned int> chunk_mapping_reverse;
private:
  // 把插件提供的映射扩展到所有数据块和校验块。
  static std::vector<int> complete_chunk_mapping(
    std::vector<shard_id_t> _chunk_mapping, unsigned int n)
  {
    unsigned int size = _chunk_mapping.size();
    std::vector<int> chunk_mapping(n);
    // 逐个填入原始块号对应的分片号。
    for (unsigned int i = 0; i < n; i++) {
      // 插件已指定的位置优先使用其排列。
      if (size > i) {
        chunk_mapping.at(i) = int(_chunk_mapping.at(i));
      } else {
        // 缺少的尾项沿用相同编号，随后统一检查是否重复。
        chunk_mapping.at(i) = static_cast<int>(i);
      }
    }
    return chunk_mapping;
  }
  // 构造逆排列，使收到分片后可以定位其编码角色。
  static std::vector<unsigned int> reverse_chunk_mapping(
    std::vector<int> chunk_mapping)
  {
    unsigned int size = chunk_mapping.size();
    std::vector<unsigned int> reverse(size);
    // 每个目标分片只允许被一个原始块占用。
    std::vector<bool> used(size,false);
    // 遍历正向映射，以目标编号作为反向表下标。
    for (unsigned int i = 0; i < size; i++) {
      int index = chunk_mapping.at(i);
      // Mapping must be a bijection and a permutation
      // 越界会触发受检访问失败，重复映射则违反断言。
      ceph_assert(!used.at(index));
      used.at(index) = true;
      // 记录该分片对应的原始块号。
      reverse.at(index) = i;
    }
    return reverse;
  }
public:
  // 用池的条带宽度和插件的块数、排列建立兼容布局。
  stripe_info_t(ErasureCodeInterfaceRef ec_impl, uint64_t stripe_width)
    : stripe_width(stripe_width),
      chunk_size(stripe_width / ec_impl->get_data_chunk_count()),
      k(ec_impl->get_data_chunk_count()),
      m(ec_impl->get_coding_chunk_count()),
      // 先补全正向表，反查才能覆盖插件未列出的校验片。
      chunk_mapping(complete_chunk_mapping(ec_impl->get_chunk_mapping(),
					   k + m)),
      chunk_mapping_reverse(reverse_chunk_mapping(chunk_mapping)) {
    // 条带必须能等分给所有数据片。
    ceph_assert(stripe_width % k == 0);
  }
  // Simpler constructors for unit tests
  stripe_info_t(unsigned int k, unsigned int m, uint64_t stripe_width)
    : stripe_width(stripe_width),
      chunk_size(stripe_width / k),
      k(k),
      m(m),
      chunk_mapping(complete_chunk_mapping(std::vector<shard_id_t>(), k + m)),
      chunk_mapping_reverse(reverse_chunk_mapping(chunk_mapping)) {
    ceph_assert(stripe_width % k == 0);
  }
  stripe_info_t(unsigned int k, unsigned int m, uint64_t stripe_width,
		std::vector<shard_id_t> _chunk_mapping)
    : stripe_width(stripe_width),
      chunk_size(stripe_width / k),
      k(k),
      m(m),
      chunk_mapping(complete_chunk_mapping(_chunk_mapping, k + m)),
      chunk_mapping_reverse(reverse_chunk_mapping(chunk_mapping)) {
    ceph_assert(stripe_width % k == 0);
  }
  // 余数为零时可以直接按整条带换算逻辑位置。
  bool logical_offset_is_stripe_aligned(uint64_t logical) const {
    return (logical % stripe_width) == 0;
  }
  // 返回每条带的对象字节跨度。
  uint64_t get_stripe_width() const {
    return stripe_width;
  }
  // 返回单片上相邻条带的字节间距。
  uint64_t get_chunk_size() const {
    return chunk_size;
  }
  // 获取每条带的校验块数。
  unsigned int get_m() const {
    return m;
  }
  // 获取承载对象数据的块数。
  unsigned int get_k() const {
    return k;
  }
  // 遍历所有分片时包含数据片和校验片。
  unsigned int get_k_plus_m() const {
    return k + m;
  }
  // 从原始块号定位实际分片。
  int get_shard(unsigned int raw_shard) const {
    return chunk_mapping[raw_shard];
  }
  // 从分片号恢复原始排列位置。
  unsigned int get_raw_shard(int shard) const {
    return chunk_mapping_reverse[shard];
  }
  // 取所在条带在单片上的起点。
  uint64_t logical_to_prev_chunk_offset(uint64_t offset) const {
    return (offset / stripe_width) * chunk_size;
  }
  // 将逻辑终点向上取整到条带边界，再换成单片终点。
  uint64_t logical_to_next_chunk_offset(uint64_t offset) const {
    return ((offset + stripe_width - 1)/ stripe_width) * chunk_size;
  }
  // 回退到当前条带的逻辑起点。
  uint64_t logical_to_prev_stripe_offset(uint64_t offset) const {
    return offset - (offset % stripe_width);
  }
  // 已对齐时保持原位，否则进到下一条带。
  uint64_t logical_to_next_stripe_offset(uint64_t offset) const {
    return ((offset % stripe_width) ?
      (offset - (offset % stripe_width) + stripe_width) :
      offset);
  }
  // 仅接受整条带边界，按条带数换算单片偏移。
  uint64_t aligned_logical_offset_to_chunk_offset(uint64_t offset) const {
    ceph_assert(offset % stripe_width == 0);
    return (offset / stripe_width) * chunk_size;
  }
  // 允许从条带中间的块边界开始，换算时舍去条带内位置。
  uint64_t chunk_aligned_logical_offset_to_chunk_offset(uint64_t offset) const {
    [[maybe_unused]] const auto residue_in_stripe = offset % stripe_width;
    // 非整块偏移不能按此接口截断。
    ceph_assert(residue_in_stripe % chunk_size == 0);
    ceph_assert(stripe_width % chunk_size == 0);
    // this rounds down
    return (offset / stripe_width) * chunk_size;
  }
  // 将整块逻辑长度向上折算成覆盖它所需的单片字节数。
  uint64_t chunk_aligned_logical_size_to_chunk_size(uint64_t len) const {
    [[maybe_unused]] const auto residue_in_stripe = len % stripe_width;
    // 即使最后一条带不满，输入也必须由完整块组成。
    ceph_assert(residue_in_stripe % chunk_size == 0);
    ceph_assert(stripe_width % chunk_size == 0);
    // this rounds up
    return ((len + stripe_width - 1) / stripe_width) * chunk_size;
  }
  // 单片每过一个完整块，对象位置就跨过一条带。
  uint64_t aligned_chunk_offset_to_logical_offset(uint64_t offset) const {
    ceph_assert(offset % chunk_size == 0);
    return (offset / chunk_size) * stripe_width;
  }
  // 返回覆盖输入范围的单片起点和长度。
  std::pair<uint64_t, uint64_t> chunk_aligned_offset_len_to_chunk(
    std::pair<uint64_t, uint64_t> in) const;
  // 向外扩到条带边界，结果仍用对象字节表示。
  std::pair<uint64_t, uint64_t> offset_len_to_stripe_bounds(
    std::pair<uint64_t, uint64_t> in) const {
    uint64_t off = logical_to_prev_stripe_offset(in.first);
    // 把起点回退的前缀纳入长度，防止遗漏末条带。
    uint64_t len = logical_to_next_stripe_offset(
      (in.first - off) + in.second);
    return std::make_pair(off, len);
  }
  // 只扩到数据块边界，保留所在条带内的块位置。
  std::pair<uint64_t, uint64_t> offset_len_to_chunk_bounds(
    std::pair<uint64_t, uint64_t> in) const {
    uint64_t off = in.first - (in.first % chunk_size);
    // 加上首块前缀后再判断尾块是否完整。
    uint64_t tmp_len = (in.first - off) + in.second;
    uint64_t len = ((tmp_len % chunk_size) ?
      (tmp_len - (tmp_len % chunk_size) + chunk_size) :
      tmp_len);
    return std::make_pair(off, len);
  }
  // 返回对象内连续数据块的左闭右开编号范围。
  std::pair<uint64_t, uint64_t> offset_length_to_data_chunk_indices(
    uint64_t off, uint64_t len) const {
    ceph_assert(chunk_size > 0);
    const auto first_chunk_idx = (off / chunk_size);
    // 排他终点恰在块边界时无需再多取一块。
    const auto last_chunk_idx = (chunk_size - 1 + off + len) / chunk_size;
    return {first_chunk_idx, last_chunk_idx};
  }
  // 判断请求能否限制在单条带内。
  bool offset_length_is_same_stripe(
    uint64_t off, uint64_t len) const {
    // 空范围视为同条带，避免计算末字节时下溢。
    if (len == 0) {
      return true;
    }
    ceph_assert(chunk_size > 0);
    const auto first_stripe_idx = off / stripe_width;
    // 用最后一个实际字节判断跨界，排他终点可以落在下一条带起点。
    const auto last_inc_stripe_idx = (off + len - 1) / stripe_width;
    return first_stripe_idx == last_inc_stripe_idx;
  }
};

// 普通读按条带拼接所需数据块，调用者提供空输出链。
int decode(
  const stripe_info_t &sinfo,
  ceph::ErasureCodeInterfaceRef &ec_impl,
  const std::set<int> want_to_read,
  std::map<int, ceph::buffer::list> &to_decode,
  ceph::buffer::list *out);

// 修复读按目标分片分别返回完整块，输出指针由调用者持有。
int decode(
  const stripe_info_t &sinfo,
  ceph::ErasureCodeInterfaceRef &ec_impl,
  std::map<int, ceph::buffer::list> &to_decode,
  std::map<int, ceph::buffer::list*> &out);

// 把整条带输入编码成按分片号索引的连续块链。
int encode(
  const stripe_info_t &sinfo,
  ceph::ErasureCodeInterfaceRef &ec_impl,
  ceph::buffer::list &in,
  const std::set<int> &want,
  std::map<int, ceph::buffer::list> *out);

// 兼容后端把单片长度和各片累计校验值一起保存为对象属性。
class HashInfo {
  // 当前记录的每片字节数，包含整条带填充。
  uint64_t total_chunk_size = 0;
  // 以分片号索引累计 CRC32C，空向量表示不维护校验值。
  std::vector<uint32_t> cumulative_shard_hashes;

  // purely ephemeral, represents the size once all in-flight ops commit
  // 在途操作全部提交后的预计单片长度，仅在内存中维护。
  uint64_t projected_total_chunk_size = 0;
public:
  // 默认不分配校验槽，可供随后解码属性。
  HashInfo() {}
  // 为每个分片设置全一的初始校验值。
  explicit HashInfo(unsigned num_chunks) :
    cumulative_shard_hashes(num_chunks, -1) {}
  // 从已有单片末尾续算校验并增长记录长度。
  void append(uint64_t old_size, std::map<int, ceph::buffer::list> &to_append);
  // 清零当前长度并按原槽数重置校验，保留在途预计长度。
  void clear() {
    total_chunk_size = 0;
    cumulative_shard_hashes = std::vector<uint32_t>(
      cumulative_shard_hashes.size(),
      -1);
  }
  // 只持久化当前长度和累计校验。
  void encode(ceph::buffer::list &bl) const;
  // 从属性恢复后以当前长度初始化预计长度。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<HashInfo> generate_test_instances();
  // 仅在存在对应校验槽时按分片号取值。
  uint32_t get_chunk_hash(int shard) const {
    ceph_assert((unsigned)shard < cumulative_shard_hashes.size());
    return cumulative_shard_hashes[shard];
  }
  // 读取当前单片字节数。
  uint64_t get_total_chunk_size() const {
    return total_chunk_size;
  }
  // 获取包含在途操作影响的单片长度。
  uint64_t get_projected_total_chunk_size() const {
    return projected_total_chunk_size;
  }
  // 按数据片数还原整条带覆盖的逻辑长度。
  uint64_t get_total_logical_size(const stripe_info_t &sinfo) const {
    return get_total_chunk_size() *
      (sinfo.get_stripe_width()/sinfo.get_chunk_size());
  }
  // 用预计长度计算后续操作看到的逻辑边界。
  uint64_t get_projected_total_logical_size(const stripe_info_t &sinfo) const {
    return get_projected_total_chunk_size() *
      (sinfo.get_stripe_width()/sinfo.get_chunk_size());
  }
  // 把写计划给出的逻辑边界记录为预计单片长度。
  void set_projected_total_logical_size(
    const stripe_info_t &sinfo,
    uint64_t logical_size) {
    // 预计长度须已按条带补齐，避免丢掉尾部块。
    ceph_assert(sinfo.logical_offset_is_stripe_aligned(logical_size));
    projected_total_chunk_size = sinfo.aligned_logical_offset_to_chunk_offset(
      logical_size);
  }
  // 更新单片长度时一并废弃不可再续算的累计校验。
  void set_total_chunk_size_clear_hash(uint64_t new_chunk_size) {
    cumulative_shard_hashes.clear();
    total_chunk_size = new_chunk_size;
  }
  // 以校验槽是否存在区分无校验和值恰为零。
  bool has_chunk_hash() const {
    return !cumulative_shard_hashes.empty();
  }
  // 接收另一份长度和校验状态，保留本地后续操作的预计进度。
  void update_to(const HashInfo &rhs) {
    // 先保存预计值，避免整体赋值回退在途写的长度。
    auto ptcs = projected_total_chunk_size;
    *this = rhs;
    projected_total_chunk_size = ptcs;
  }
  friend std::ostream& operator<<(std::ostream& out, const HashInfo& hi);
};

// 允许多个操作共享同一份长度和校验状态。
typedef std::shared_ptr<HashInfo> HashInfoRef;

// 识别兼容后端内部保存校验信息的属性名。
bool is_hinfo_key_string(const std::string &key);
// 供读写属性时取得相同的固定键。
const std::string &get_hinfo_key();

WRITE_CLASS_ENCODER(ECUtilL::HashInfo)
}
}
