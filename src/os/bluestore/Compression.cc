// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "Compression.h"
#include "BlueStore_components.h"
#include "BlueStore_inlines.h"
#include "include/intarith.h"
#include "common/debug.h" // for dout()
#include "common/Formatter.h"
#include <limits>

template <typename Char>
struct basic_ostream_formatter : fmt::formatter<std::basic_string_view<Char>, Char> {
  template <typename T, typename OutputIt>
  auto format(const T& value, fmt::basic_format_context<OutputIt, Char>& ctx) const
      -> OutputIt {
    std::basic_stringstream<Char> ss;
    ss << value;
    return fmt::formatter<std::basic_string_view<Char>, Char>::format(
        ss.view(), ctx);
  }
};
using ostream_formatter = basic_ostream_formatter<char>;

template <> struct fmt::formatter<BlueStore::Blob::printer>
  : ostream_formatter {};
template <> struct fmt::formatter<BlueStore::Extent::printer>
  : ostream_formatter {};

#define dout_context bluestore->cct
#define dout_subsys ceph_subsys_bluestore_compression
#undef  dout_prefix
#define dout_prefix *_dout << "bluecompr "

using Extent = BlueStore::Extent;
using ExtentMap = BlueStore::ExtentMap;
using Blob = BlueStore::Blob;
using exmp_cit = bluestore::extent_map_t::const_iterator;
using exmp_it = bluestore::extent_map_t::iterator;
using Scanner = BlueStore::Scanner;
using Scan = BlueStore::Scanner::Scan;
using P = BlueStore::printer;
using Estimator = BlueStore::Estimator;
using P = BlueStore::printer;

// 集合会复用估算器，反馈结束后只保留学到的预测系数。
void Estimator::cleanup()
{
  // 断开指向调用方栈上写选项的指针。
  wctx = nullptr;
  // 主写长度和当前批次的成本、收益从零重算。
  new_size = 0;
  uncompressed_size = 0;
  compressed_occupied = 0;
  compressed_size = 0;
  compressed_area = 0;
  // 已接受批次的统计不能混入下次写的反馈权重。
  total_uncompressed_size = 0;
  total_compressed_occupied = 0;
  total_compressed_size = 0;
  // 清空本轮各区域试压的填充前后长度。
  actual_compressed = 0;
  actual_compressed_plus_pad = 0;
  // 下次扫描可能针对另一对象，旧偏移和 Blob 身份都要丢弃。
  extra_recompress.clear();
  single_compressed_blob = true;
  last_blob = nullptr;
}

// 每轮扫描前借用本次写选定的压缩器和目标大小。
void Estimator::set_wctx(const WriteContext* wctx)
{
  this->wctx = wctx;
}

// 试算一段旧映射的重写成本，此时还不改变待写区域。
inline void Estimator::batch(const BlueStore::Extent* e, uint32_t gain)
{
  const Blob *h_Blob = &(*e->blob);
  const bluestore_blob_t &h_bblob = h_Blob->get_blob();
  // 压缩段按原有载荷估算，整块能释放多少由扫描器另算。
  if (h_bblob.is_compressed()) {
    // 与本轮首个压缩 Blob 比较，多个映射可能引用同一块。
    if (last_blob) {
      if (h_Blob != last_blob) {
        // 一旦跨块，后续批次也不再套用单块拆分代价。
        single_compressed_blob = false;
      }
    } else {
      // 只在第一次遇到压缩段时保存比较基准。
      last_blob = h_Blob;
    }
    // 按段占原逻辑长度的比例分摊压缩载荷，整数除法舍去余数。
    compressed_size += e->length * h_bblob.get_compressed_payload_length() / h_bblob.get_logical_length();
    // 另计逻辑覆盖量，为单块拆分代价提供权重。
    compressed_area += e->length;
    // 未收齐全部引用时传入零，避免逐段重复计算整块空间。
    compressed_occupied += gain;
  } else {
    // 普通段按原长度累计，结算时才乘预测压缩率。
    uncompressed_size += e->length;
  }
  dout(20) << fmt::format("Estimator::batch {} gain {:#x}", e->print(P::NICK), gain) << dendl;
  dout(20) << fmt::format("Estimator::batch non-compr={:#x} compr-occup={:#x} compr-size?={:#x}",
    uncompressed_size, compressed_occupied, compressed_size) << dendl;
}

// 比较本批可释放空间与预测重写代价，并结算本批计数。
inline bool Estimator::is_worth()
{
  // 原始数据和已压缩数据分别使用各自的预测系数。
  uint32_t cost = uncompressed_size * expected_compression_factor +
                  compressed_size * expected_recompression_error;
  // 没有普通段且尚未见过不同压缩块时，额外考虑重新切块的浪费。
  if (uncompressed_size == 0 && single_compressed_blob) {
    // The special case if all extents are from compressed blobs.
    // We want to avoid the case of recompressing into exactly the same.
    // The cost should increase proportionally to blob size;
    // the rationale is that recompressing small blob is likely to provide gain,
    // but recompressing whole large blob isn't.
    // 求估算载荷补齐到最小分配单位还差多少字节。
    uint64_t padding_size = p2nphase<uint64_t>(compressed_size, bluestore->min_alloc_size);
    // 用累计逻辑覆盖量占目标块大小的比例折算填充代价。
    uint32_t split_tax = padding_size * compressed_area / wctx->target_blob_size;
    cost += split_tax;
  }
  // 普通段按逻辑长度计收益，压缩段只算能整块释放的空间。
  uint32_t gain = uncompressed_size + compressed_occupied;
  // 读取本次判断要求的最低收益倍数。
  double need_ratio = bluestore->cct->_conf->bluestore_recompression_min_gain;
  // 刚好达到门槛仍拒绝，避免只有临界收益时扩大重写。
  bool take = gain > cost * need_ratio;
  // 仅把接受的试算量带入本轮汇总。
  if (take) {
    total_uncompressed_size += uncompressed_size;
    total_compressed_occupied += compressed_occupied;
    total_compressed_size += compressed_size;
  }
  // 无论取舍都清空三个批次量，覆盖量和首块身份留到本轮结束。
  uncompressed_size = 0;
  compressed_occupied = 0;
  compressed_size = 0;
  return take;
}

// 直接扩入的普通邻段独立记账，不触发批次结算。
inline bool Estimator::is_worth(const BlueStore::Extent* e)
{
  const Blob *h_Blob = &(*e->blob);
  const bluestore_blob_t &h_bblob = h_Blob->get_blob();
  // 两侧扩展必须先过滤压缩块和共享块。
  ceph_assert(!h_bblob.is_compressed());
  ceph_assert(!h_bblob.is_shared());
  // for now assume it always worth
  // 当前策略接受所有通过过滤的邻段，并增加原文反馈权重。
  total_uncompressed_size += e->length;
  return true;
}

// 只记录旧数据的位置，实际读回由调用方按合并后的区域完成。
inline void Estimator::mark_recompress(const BlueStore::Extent* e)
{
  // 同一起点重复登记会让试算字节与实际读回量不符。
  ceph_assert(!extra_recompress.contains(e->logical_offset));
  dout(25) << "recompress: " << e->print(P::NICK + P::JUSTID) << dendl;
  extra_recompress.emplace(e->logical_offset, e->length);
}

// 主写与旧段一起排序，组装时用输入缓冲替换该区间。
inline void Estimator::mark_main(uint32_t location, uint32_t length)
{
  // 主写的起点只能登记一次。
  ceph_assert(!extra_recompress.contains(location));
  dout(25) << "main data compress: " << std::hex
    << location << "~" << length << std::dec << dendl;
  extra_recompress.emplace(location, length);
  // 反馈时主写按新数据计价，不沿用被覆盖内容的压缩率。
  new_size = length;
}

// 将按起点排序的映射合并成可分别试压的连续区域。
void Estimator::get_regions(std::vector<region_t>& regions)
{
  // 用特殊末端值表示下一个条目需要开启新区间。
  constexpr uint32_t unset = std::numeric_limits<uint32_t>::max();
  // walk extents to form continous regions
  region_t* r = nullptr;
  uint32_t end = unset;
  auto i = extra_recompress.begin();
  // 按对象偏移递增遍历，空洞或跳过的共享段会隔开两个区域。
  while (i != extra_recompress.end()) {
    dout(25) << std::hex << i->first
      << "~" << i->second << dendl;
    // 首段或出现间隙后，向输出追加独立区域。
    if (end == unset) {
      regions.emplace_back();
      // 追加可能使旧指针失效，重新取得当前尾项。
      r = &regions.back();
      r->offset = i->first;
      r->length = i->second;
      end = i->first + i->second;
    } else {
      // 只有首尾相接的条目才能直接拼接原文。
      if (i->first == end) {
        r->length += i->second;
        end = i->first + i->second;
      }
    }
    ++i;
    // 提前识别断点，下一轮从新起点开始计算长度。
    if (i == extra_recompress.end() || i->first != end) {
      end = unset;
    }
  }
}

// 按分配粒度均分原文，构造供 Writer 选择的压缩表示。
int32_t Estimator::split_and_compress(
  ceph::buffer::list& data_bl,
  Writer::blob_vec& bd)
{
  // 磁盘占用以最小分配单位向上取整。
  uint32_t au_size = bluestore->min_alloc_size;
  uint32_t size = data_bl.length();
  // 空输入会使下方计算平均长度时除以零。
  ceph_assert(size > 0);
  // 先按目标上限向上取整得到块数，再将平均长度补齐。
  uint32_t blobs = (size + wctx->target_blob_size - 1) / wctx->target_blob_size;
  uint32_t blob_size = p2roundup((size + blobs - 1) / blobs, au_size);
  // dividing 'size' to 'blobs'
  // blobs[*] = blob_size; blobs[last] = whatever remains from 'size'
  std::vector<uint32_t> blob_sizes(blobs, blob_size);
  // 前面的块使用统一长度，尾块只取尚未消费的原文。
  blob_sizes.back() = size - blob_size * (blobs - 1);
  int32_t disk_needed = 0;
  uint32_t bl_src_off = 0;
  // 逐块生成独立压缩流，源偏移始终按原文字节推进。
  for (auto& i: blob_sizes) {
    bd.emplace_back();
    // 保留逻辑长度，后面构造磁盘流时不改变对象覆盖量。
    bd.back().real_length = i;
    bd.back().compressed_length = 0;
    // 原文切片供压缩和缓存使用，保留完整输入以便调用方回退到原样写。
    bd.back().object_data.substr_of(data_bl, bl_src_off, i);
    bl_src_off += i;
    // FIXME: memory alignment here is bad
    bufferlist t;
    std::optional<int32_t> compressor_message;
    // 让当前压缩器同时返回解压可能需要的附加信息。
    int r = wctx->compressor->compress(bd.back().object_data, t, compressor_message);
    // 编码失败触发断言，只有正常产出后才会比较空间收益。
    ceph_assert(r == 0);
    bluestore_compression_header_t chdr;
    // 头部记录算法、纯载荷长度和压缩器附加信息。
    chdr.type = wctx->compressor->get_type();
    chdr.length = t.length();
    chdr.compressor_message = compressor_message;
    // 先编码头，再接管载荷，读端可据头部定位有效流。
    encode(chdr, bd.back().disk_data);
    bd.back().disk_data.claim_append(t);
    uint32_t len = bd.back().disk_data.length();
    // 有效压缩长度含头，末尾补零不计入该长度。
    bd.back().compressed_length = len;
    // 每个块独立补齐，不能只对整个区域做一次取整。
    uint32_t rem = p2nphase(len, au_size);
    if (rem > 0) {
      // 补零只写入磁盘表示，缓存仍使用原文。
      bd.back().disk_data.append_zero(rem);
    }
    // 反馈分别观察有效长度和实际分配量。
    actual_compressed += len;
    actual_compressed_plus_pad += len + rem;
    // 调用方用整个区域的含填充总量与原样写占用比较。
    disk_needed += len + rem;
  }
  return disk_needed;
}

// 用本轮试压观测值更新集合的预测系数，再清理临时状态。
void Estimator::finish()
{
  dout(25) << "new_size=" << new_size
          << " unc_size=" << total_uncompressed_size
          << " comp_cost=" << total_compressed_size << dendl;
  // 按两类预测输入的字节总和归一化各自权重。
  uint32_t sum = new_size + total_uncompressed_size + total_compressed_size;
  // 预测值不含对齐填充，与含头的试压结果比较。
  double expected =
    (new_size + total_uncompressed_size) * expected_compression_factor +
    total_compressed_size * expected_recompression_error;
  // 预测偏大时误差为正，下面相应下调预测系数。
  double size_misprediction = double(expected - actual_compressed) / actual_compressed;
  // 每轮只吸收百分之一的相对误差，再按两类数据量分配。
  double size_misprediction_weighted = 1.0 / sum * size_misprediction * 0.01;
  expected_compression_factor -= (new_size + total_uncompressed_size) * size_misprediction_weighted;
  expected_recompression_error -= total_compressed_size * size_misprediction_weighted;

  // 单独估算对齐开销，避免把末尾补零归因于压缩算法。
  double expected_pad = actual_compressed * expected_pad_expansion;
  double pad_misprediction = (expected_pad - actual_compressed_plus_pad) / actual_compressed;
  expected_pad_expansion -= pad_misprediction * 0.01;
  dout(25) << "exp_comp_factor=" << expected_compression_factor
           << " exp_recomp_err=" << expected_recompression_error
           << " exp_pad_exp=" << expected_pad_expansion << dendl;
  // 所有区域共用一次反馈，之后才能开始下一轮。
  cleanup();
}

void Estimator::dump(Formatter *f) const {
  f->dump_float("expected_compression_now", expected_compression_factor);
  f->dump_float("expected_recompression_error", expected_recompression_error);
  f->dump_float("expected_pad_expansion", expected_pad_expansion);
}

// 返回由集合接管的估算器，供后续写复用。
Estimator* BlueStore::create_estimator()
{
  return new Estimator(this);
}

// 以单个压缩块为单位区分已看到的引用和准备替换的引用。
struct scan_blob_element_t {
  // 引用跟踪器给出的总逻辑字节数，是整块可释放的判断基准。
  uint32_t blob_use_size = 0;    // how many bytes in object logical mapping are covered by this blob
  // 扫描经过的各段长度之和，看到不代表已选中。
  uint32_t visited_size = 0;     // updated during scanning, will be either commited to consumed or reverted from consumed
  // 主写覆盖量加上已接受或正在试算的段长。
  uint32_t consumed_size = 0;    // updated during merging
  // 本次扩展前的消费量，拒绝时按块恢复。
  uint32_t consumed_saved_size = 0;
  // 从映射反推的整块对象起点，可能早于首个存活段。
  uint32_t blob_left = 0;        // beginning of blob in object logical space
  // 整块的对象尾后位置，可能落在扫描窗口外。
  uint32_t blob_right = 0;       // end of blob in object logical space
  // 已见引用中最靠左的一段，决定向左试算的起点。
  exmp_cit leftmost_extent;      // leftmost extent that refers the blob
  // 已见引用中最靠右的一段，决定向右试算的终点。
  exmp_cit rightmost_extent;     // rightmost extent that refers the blob
  // 拒绝后不再主动选它，较大的候选仍可能把它包在内。
  bool     rejected = false;     // blob checked and rejected for recompression
  // 初见时由同一段初始化两端游标，后续扫描再向两侧修正。
  scan_blob_element_t(
    uint32_t blob_use_size,
    uint32_t visited_size,
    uint32_t consumed_size,
    uint32_t consumed_saved_size,
    uint32_t blob_left,
    uint32_t blob_right,
    exmp_cit leftmost_extent,
    exmp_cit rightmost_extent,
    bool rejected = false)
    : blob_use_size(blob_use_size)
    , visited_size(visited_size)
    , consumed_size(consumed_size)
    , consumed_saved_size(consumed_saved_size)
    , blob_left(blob_left)
    , blob_right(blob_right)
    , leftmost_extent(leftmost_extent)
    , rightmost_extent(rightmost_extent)
    , rejected(rejected) {}
};
// 同一块的分散映射按地址归并，避免重复领取整块收益。
using object_scan_info_t = std::map<const Blob*, scan_blob_element_t>;

// 扫描状态只在一次写的映射分析期间有效。
class BlueStore::Scanner::Scan {
public:
  // 借用存储上下文供本次扫描使用。
  BlueStore* bluestore;
  // 当前对象持有被扫描的映射。
  BlueStore::Onode* onode;
  // 所有边界游标均来自这同一张映射表。
  ExtentMap* extent_map;
  // 由集合持有，接收试算量和最终选中的区间。
  Estimator* estimator;
  // 从对象绑定映射，扫描过程中不复制整张表。
  Scan(
    BlueStore* bluestore,
    BlueStore::Onode* onode,
    Estimator* estimator)
  : bluestore(bluestore)
  , onode(onode)
  , extent_map(&onode->extent_map)
  , estimator(estimator) {}
  // 暂存非共享压缩块的引用进度和拒绝标记。
  object_scan_info_t scanned_blobs;
  // 先考察主写覆盖的块，再反复向外寻找可合并的引用。
  void on_write_start(
    uint32_t offset, uint32_t length,
    uint32_t left_limit, uint32_t right_limit);
  struct exmp_logical_offset {
    const Scan &ow;
    const exmp_cit &cit;
    exmp_logical_offset(const Scan& ow, const exmp_cit& cit)
    : ow(ow), cit(cit) {}
  };
  friend std::ostream &operator<<(std::ostream &out,
                                  const exmp_logical_offset &lo);

private:
  // 右扫可到达尾后游标，解引用前须识别它。
  bool is_end(const exmp_cit &it) const {
    return it == extent_map->extent_map.end();
  }
  // range that has aready been processed
  // 已选范围的最小对象偏移，内部仍可能有空洞。
  uint32_t done_left;
  // 已选范围的尾后字节位置。
  uint32_t done_right;
  // range that is allowed for processing
  // 调用方给定的最左扫描位置。
  uint32_t limit_left;
  // 调用方给定的右侧边界。
  uint32_t limit_right;
  // range that has already been scanned for blobs
  // 已检查窗口的起点，可早于已选区间。
  uint32_t scanned_left;
  // 已检查窗口的尾后位置，不一定存在对应映射。
  uint32_t scanned_right;
  // 左侧补扫在此游标前停止，防止重复累计。
  exmp_cit scanned_left_it;  // <- points to first in scanned range
  // 右侧补扫从这个尚未处理的游标开始。
  exmp_cit scanned_right_it; // <- points to first outside scanned range
  // 在左闭右开的游标区间内累计压缩块引用。
  void scan_for_compressed_blobs(exmp_cit start, exmp_cit finish);
  // 考察边界处的块，更新下一轮待扫描的字节范围。
  bool maybe_expand_scan_range(const exmp_cit &it, uint32_t &left, uint32_t &right);
  // 剔除仅靠主写就会失去全部引用的块。
  void remove_consumed_blobs();
  // 此接口只有声明，主写覆盖量实际由 remove_consumed_blobs 转入消费量。
  void move_visited_to_consumed();
  // 此接口只有声明，试算通过的候选由扫描主循环直接移除。
  void remove_fully_consumed_blobs();
  // 保存所有候选的试算起点。
  void save_consumed();
  // 撤回本次试算对各块消费量的修改。
  void restore_consumed();
  // 选择使已选范围增加字节最少的未拒绝块。
  object_scan_info_t::iterator find_least_expanding();
  // 对一段引用试算重写代价和可能释放的空间。
  void candidate(const Extent *e);
  // 从左侧候选起点算到已选范围之前。
  void estimate_gain_left(exmp_cit left, uint32_t right);
  // 从已选范围右端算到指定的最后一段。
  void estimate_gain_right(uint32_t left, exmp_cit right);
  // 确认左侧通过试算的非共享段。
  void add_compress_left(exmp_cit left, uint32_t right);
  // 确认右侧通过试算的非共享段。
  void add_compress_right(uint32_t left, exmp_cit right);
  // 向前吸收普通段，返回已处理侧的游标。
  void expand_left(exmp_cit &it);
  // 向后吸收普通段，返回首个未接受的游标。
  void expand_right(exmp_cit &it);
  exmp_logical_offset lo(const exmp_cit &it) {
    return exmp_logical_offset(*this, it);
  }
};
template <> struct fmt::formatter<BlueStore::Scanner::Scan::exmp_logical_offset>
  : ostream_formatter {};

// 在栈上隔离本次扫描的候选和回退状态。
void Scanner::write_lookaround(
  BlueStore::Onode* onode,
  uint32_t offset, uint32_t length,
  uint32_t left_limit, uint32_t right_limit,
  Estimator* estimator)
{
  Scan on_write(bluestore, onode, estimator);
  // 调用方已载入指定窗口，扫描只向估算器交付选区。
  on_write.on_write_start(offset, length, left_limit, right_limit);
}

std::ostream& operator<<(
  std::ostream& out, const scan_blob_element_t& b)
{
  out << fmt::format("blob=[{:#x}-{:x}] extent=[{:#x}-{:x}] {:#x}/{:x}/{:x}({:x}){}",
    b.blob_left, b.blob_right,
    b.leftmost_extent->logical_offset, b.rightmost_extent->logical_offset,
    b.blob_use_size, b.visited_size, b.consumed_size, b.consumed_saved_size,
    b.rejected?" rejected":"");
  return out;
}

std::ostream& operator<<(
  std::ostream& out, const object_scan_info_t& scanned_blobs)
{
  out << "[";
  for (const auto& it : scanned_blobs) {
    out << std::endl;
    out << it.first->print(P::NICK + P::JUSTID) << " ==> " << it.second;
  }
  out << "]";
  return out;
}

std::ostream& operator<<(
  std::ostream& out,
  const Scan::exmp_logical_offset& lo)
{
  if (lo.ow.is_end(lo.cit)) {
    out << "end";
  } else {
    out << std::hex << lo.cit->logical_offset << std::dec;
  }
  return out;
}

// Action to do after initial scan_for_compressed_blobs on write region.
// The compressed blobs that are completely visited are removed, because
// those blob will no longer exist.
// The visited size becomes consumed size, because relevant extents will be
// overwritten with new data.
// 将主写必然覆盖的引用作为后续试算的初始消费量。
void Scan::remove_consumed_blobs()
{
  // 逐块检查主写覆盖量，删除时直接沿返回的游标继续。
  for (auto i = scanned_blobs.begin(); i != scanned_blobs.end();) {
    // 全部引用都将被覆盖，读回旧数据不会再释放额外空间。
    if (i->second.visited_size == i->second.blob_use_size) {
      i = scanned_blobs.erase(i);
    } else {
      // 仅部分被覆盖时，后续候选只需补足剩下的引用。
      i->second.consumed_size = i->second.visited_size;
      ++i;
    }
  }
}

// 一次向外扩展可能跨过多块，试算前为每块保存进度。
inline void Scan::save_consumed()
{
  for (auto& i : scanned_blobs) {
    i.second.consumed_saved_size = i.second.consumed_size;
  }
};

// 拒绝整批扩展时恢复各块消费量，保留已扫描到的边界。
inline void Scan::restore_consumed()
{
  for (auto& i : scanned_blobs) {
    i.second.consumed_size = i.second.consumed_saved_size;
  }
};

// Scan to take info on compressed blobs in specified range.
// It can be used for initial cover for punch_hole() region,
// or as subsequent scan to fully cover compressed blobs that
// we intend to become candidates for recompression.
// start - first extent of region to scan
// finish - the first extent outside scan region
// 汇总本次新扫到的非共享压缩段，更新各块的可见范围。
void Scan::scan_for_compressed_blobs(
  exmp_cit start, exmp_cit finish)
{
  dout(20) << "scan.compr range " << lo(start) << "-" << lo(finish) << dendl;
  // 每个映射只在新增的扫描区间中累计一次。
  for (auto it = start; it != finish; ++it) {
    const Blob* h_Blob = &(*it->blob);
    const bluestore_blob_t& h_bblob = h_Blob->get_blob();
    // 其他对象可能仍引用共享空间，不能凭本对象的覆盖量估算释放。
    if (h_bblob.is_shared()) {
      // Do not analyze shared blobs, even compressed ones.
      // It seems improbable that recompressing it would yield benefits.
      dout(20) << "scan.compr " << h_Blob->print(P::NICK | P::JUSTID) << " shared, rejected" << dendl;
      continue;
    }
    // 普通段可以稍后直接扩入，无须跟踪整块压缩收益。
    if (!h_bblob.is_compressed()) {
      dout(20) << "scan.compr " << h_Blob->print(P::NICK | P::JUSTID) << " non-compressed, rejected" << dendl;
      continue;
    }
    // 同一块可能被覆盖切成多段，先查是否已有记录。
    auto bit = scanned_blobs.find(h_Blob);
    if (bit == scanned_blobs.end()) {
      // first time we see this blob
      dout(20) << fmt::format("scan.compr {} new, range [{:#x}-{:x}]",
        h_Blob->print(P::NICK | P::JUSTID), it->logical_offset, it->logical_end()) << dendl;
      // 初见时以整块引用量为目标，只把当前段计入已访问量。
      scanned_blobs.emplace(
          h_Blob,
          scan_blob_element_t(
              h_Blob->get_blob_use_tracker().get_referenced_bytes(),
              it->length, 0, 0, it->blob_start(), it->blob_end(), it, it));
      // Do not care that blob_start() or blob_end() might be outside limit_left
      // or limit_right. It is possible that no extent is on the outside and we
      // still can fully scan blob.
    } else {
      // we are already processing this blob, just update
      scan_blob_element_t &info = bit->second;
      // 后补扫的段可能来自任意一侧，分别校正两个极值游标。
      info.visited_size += it->length;
      if (it->logical_offset > info.rightmost_extent->logical_offset) {
        info.rightmost_extent = it;
      }
      if (it->logical_offset < info.leftmost_extent->logical_offset) {
        info.leftmost_extent = it;
      }
      dout(20) << fmt::format("scan.compr {} updated range [{:#x}-{:x}]",
        h_Blob->print(P::NICK | P::JUSTID),
        info.leftmost_extent->logical_offset, info.rightmost_extent->logical_end()) << dendl;
      // 同块各映射反推出的原始对象范围应一致。
      ceph_assert(info.blob_left == it->blob_start());
      ceph_assert(info.blob_right == it->blob_end());
    }
  }
  dout(30) << "scan.compr done" << dendl;
}

// Takes a compressed extent `it` and expands scan range
// so it would surely encompass all extents that refer to the same blob.
// 根据边界邻块提出下一轮补扫窗口，实际补扫由外层完成。
bool Scan::maybe_expand_scan_range(
  const exmp_cit& it, uint32_t& left, uint32_t& right)
{
  bool expanded = false;
  const Blob *h_Blob = &(*it->blob);
  const bluestore_blob_t &h_bblob = h_Blob->get_blob();
  // we made left_walk up to here, it must be compressed blob
  // 共享块停止该侧探索，即使压缩也不纳入候选。
  if (h_bblob.is_shared()) {
    dout(30) << "maybe_expand rejecting shared " << h_Blob->print(P::NICK + P::JUSTID) << dendl;
  } else {
    // 普通非共享段应已由前面的逐段扩展处理。
    ceph_assert(h_bblob.is_compressed());
    auto i = scanned_blobs.find(h_Blob);
    // 未见过或尚未拒绝的块都可要求再扫描。
    if (i == scanned_blobs.end() || i->second.rejected == false) {
      // We only accept blobs we have not seen before,
      // or ones that are not fully scanned yet.
      // 先并入整块的理论范围，再按调用方窗口裁剪两端。
      left = std::min(left, it->blob_start());
      left = std::max(limit_left, left);
      right = std::max(right, it->blob_end());
      right = std::min(limit_right, right);
      dout(20) << fmt::format("maybe_expand take {} range=[{:#x}-{:x}]",
        h_Blob->print(P::NICK + P::SDISK + P::SUSE + P::SCHK), left, right) << dendl;
      // 此标志表示接受扩展请求，外层还要判断有无新增范围。
      expanded = true;
    } else {
      dout(30) << "maybe_expand blob aready scanned and rejected" << dendl;
    }
  }
  return expanded;
}

// Calculate gain and cost of recompressing an extent
// 将一段加入试算，压缩块只在收齐引用的那一步计收益。
void Scan::candidate(const Extent* e)
{
  const Blob *h_Blob = &(*e->blob);
  const bluestore_blob_t &h_bblob = h_Blob->get_blob();
  uint32_t gain = 0;
  dout(30) << "candidate " << e->print(P::NICK + P::JUSTID) << dendl;
  // 扩展跨度可以越过共享段，但该段不参与成本和收益。
  if (h_bblob.is_shared()) {
    dout(30) << "candidate ignoring shared " << h_Blob->print(P::NICK + P::JUSTID) << dendl;
  } else if (h_bblob.is_compressed()) {
    // 非共享压缩段应已在前面的范围扫描中建档。
    auto bit = scanned_blobs.find(h_Blob);
    if (bit != scanned_blobs.end()) {
      // 消费量先试加，整个候选被拒绝时再统一恢复。
      bit->second.consumed_size += e->length;
      // 即使只缺一个引用也不能把整块磁盘空间算作收益。
      if (bit->second.consumed_size == bit->second.blob_use_size) {
        // Seen all extents of the blob, can take gain.
        gain = h_bblob.get_ondisk_size();
      }
      // 尚无释放收益的压缩段也要计入重写成本。
      estimator->batch(e, gain);
    } else {
      derr << "candidate blob not scanned before! " << h_Blob->print(P::NICK + P::SUSE) << dendl;
      // This blob was seen, but removed as completely consumed?
      // Is it even possible?
      // 缺少引用进度无法可靠计价，按内部状态异常终止。
      ceph_assert(false);
    }
  } else {
    // not compressed
    // 普通段直接按逻辑字节计价，不需等整块引用耗尽。
    gain = e->length;
    estimator->batch(e, gain);
  }
};

// left side variant of estimate
// 'left' is extent that is the leftmost extent to be analyzed.
// 'right' is the leftmost logical offset of area already marked for recompression
// 从左侧最远候选开始，按对象偏移正向试算到已选左界。
void Scan::estimate_gain_left(
  exmp_cit left, uint32_t right)
{
  auto i = left;
  uint32_t last_offset = i->logical_offset;
  // 只看起点在已选范围之前的段，避免重复计入主写。
  for (; i != extent_map->extent_map.end() && i->logical_offset < right; ++i) {
    // 已按主写边界切段，各段应有序且互不重叠。
    ceph_assert(i->logical_offset >= last_offset);
    // 段间空洞目前不增加成本或收益。
    if (last_offset < i->logical_offset) {
      // Here we have a hole.
      // TODO something has to be done with it....
      // Does it influence compression gain/cost?
    }
    // 逐段更新所引用块的试算进度，并记下下一个可能的起点。
    candidate(&(*i));
    last_offset = i->logical_end();
  }
  // 末段与已选区间之间的空洞也不计价。
  if (last_offset < right) {
    // Here we have a hole
    // TODO somehow factor it in compression gain/cost.
  }
};

// right side variant of estimate
// 'left' is the first byte after rightmost logical offset that has already marked for recompression
// 'right' is extent that is the last that should be analyzed.
// 沿右侧新增区间逐段试算，终点游标自身也参与。
void Scan::estimate_gain_right(
  uint32_t left, exmp_cit right)
{
  uint32_t last_offset = left;
  // 从已选尾后位置查找第一段，右端候选保证有终点。
  for (auto i = extent_map->seek_lextent(left);;) {
    ceph_assert(i->logical_offset >= last_offset);
    // 若两段不连续，只为实际映射计价。
    if (i->logical_offset > last_offset) {
      // here we have hole
      // TODO something has to be done with it....
    }
    // 先计入当前段，再判断是否到达最右候选。
    candidate(&(*i));
    last_offset = i->logical_end();
    if (i == right)
      break; // stop once right is processed
    ++i;
  };
};

// Add extents to recompress. Left side variant.
// 'left' is extent that is the leftmost extent to add.
// 'right' is the leftmost logical offset of area already marked for recompression
// 批次通过后重走左侧区间，将需要读回的旧段登记到估算器。
void Scan::add_compress_left(
  exmp_cit left, uint32_t right)
{
  // 左端必须指向真实候选，才能确定新增范围。
  ceph_assert(left != extent_map->extent_map.end());
  dout(30) << fmt::format("add_compress_left extents {:#x}(include) .. {:#x}",
    left->logical_offset, right) << dendl;
  ceph_assert(!left->blob->get_blob().is_shared());
  // 以已选左界为排他终点，与试算时保持相同遍历范围。
  for (auto i = left; i != extent_map->extent_map.end() && i->logical_offset < right; ++i) {
    // 跳过中途的共享段，让它在最终区域之间形成间隔。
    if (!i->blob->get_blob().is_shared()) {
      // we only process not shared blobs
      estimator->mark_recompress(&(*i));
    }
  }
}

// Add extents to recompress. Right side variant.
// 'left' is the first byte after rightmost logical offset 
//        that has already been marked for recompression
// 'right' is the rightmost extent that should be added
// 批次通过后登记右侧旧段，包含最右候选。
void Scan::add_compress_right(
  uint32_t left, exmp_cit right) {
  // 右端必须是存在的非共享映射。
  ceph_assert(right != extent_map->extent_map.end());
  dout(30) << fmt::format("add_compress_right {:#x} .. {:#x}(include)",
    left, right->logical_offset) << dendl;
  ceph_assert(!right->blob->get_blob().is_shared());
  // 从旧右界向后重走试算范围，途中可能遇到共享段。
  for (auto i = extent_map->seek_lextent(left);;) {
    ceph_assert(i != extent_map->extent_map.end());
    // 只把本对象可独立替换的映射交给估算器。
    if (!i->blob->get_blob().is_shared()) {
      // we only process not shared blobs
      estimator->mark_recompress(&(*i));
    }
    // 登记完终点再停，避免漏掉触发扩展的引用。
    if (i == right)
      break; // stop once right is processed
    ++i;
  }
}

// Argument `it` points to extent that has already been processed
// Returned `it` points to extent that has been processed
// 由已处理位置向左吸收普通映射，遇到压缩块交回外层。
void Scan::expand_left(exmp_cit& it)
{
  dout(30) << "expand_left start it=" << lo(it) << dendl;
  uint16_t mode = P::NICK + P::SDISK + P::SUSE;
  // 每次先退到前一段，首段没有前驱。
  for (; it != extent_map->extent_map.begin();) {
    --it;
    const Blob *h_Blob = &(*it->blob);
    const bluestore_blob_t &h_bblob = h_Blob->get_blob();
    // 越过左界、共享或压缩都不能走普通邻段路径。
    if (it->logical_offset < limit_left || h_bblob.is_shared() || h_bblob.is_compressed()) {
      dout(30) << "expand_left stops at " << it->print(mode) << dendl;
      // 回到已处理侧，外层会再取前驱判断能否补扫。
      ++it; //back out
      break;
    }
    // 记录已经检查到的位置，单独维护已选范围。
    scanned_left_it = it;
    scanned_left = it->logical_offset;
    // 此处调用单段判断，当前策略直接接受合格普通段。
    if (estimator->is_worth(&(*it))) {
      dout(20) << "expand_left take " << it->print(mode) << dendl;
      // 登记后才把已选左界移到这段的起点。
      estimator->mark_recompress(&(*it));
      done_left = it->logical_offset;
    } else {
      dout(20) << "expand_left rejected " << it->print(mode) << dendl;
      // 单段被拒绝时停止继续向左寻找。
      break;
    }
  }
  dout(30) << "expand_left done it=" << lo(it) << dendl;
}

// Argument `it` points to extent that is a candidate
// Returned `it` points to extent that has been rejected
// 从首个未处理的右邻段向后吸收普通映射。
void Scan::expand_right(exmp_cit& it)
{
  uint16_t mode = P::NICK + P::SDISK + P::SUSE;
  dout(30) << "expand_right start it=" << lo(it) << dendl;
  // 每接受一段便向后推进，允许走到映射表末尾。
  for (; !is_end(it); ++it) {
    const Blob *h_Blob = &(*it->blob);
    const bluestore_blob_t &h_bblob = h_Blob->get_blob();
    // 要求整段位于右界以内，遇共享或压缩段保留当前游标。
    if (it->logical_end() > limit_right || h_bblob.is_shared() || h_bblob.is_compressed()) {
      dout(30) << "expand_right stops at " << it->print(mode) << dendl;
      break;
    }
    // 普通段单独计入反馈，不和下一块压缩数据一起试算。
    if (estimator->is_worth(&(*it))) {
      dout(20) << "expand_right take " << it->print(mode) << dendl;
      // 登记后把已选右界推进到该段末尾。
      estimator->mark_recompress(&(*it));
      done_right = it->logical_end();
    } else {
      dout(20) << "expand_right rejected " << it->print(mode) << dendl;
      // 拒绝时保留首个未接受的位置。
      break;
    }
  }
  // 后续右扫从停止处继续，末尾无段可取时以窗口右界代替。
  scanned_right_it = it;
  scanned_right = is_end(it) ? limit_right : it->logical_offset;
  dout(30) << "expand_right done it=" << lo(it) << dendl;
}

// Searches in `scanned_blobs` for a blob that causes least expansion of recompress range.
// Never selects "rejected" blobs.
// Uses `done_left` and `done_right` to measure expansion ratio.
// 按需要额外覆盖的对象字节数挑选下一块，收益留待后续判断。
object_scan_info_t::iterator Scanner::Scan::find_least_expanding()
{
  // 两端只累计超出已选范围的部分，内部空洞也占跨度。
  auto expansion_size = [&](object_scan_info_t::const_iterator i) -> uint32_t {
    return done_left - std::min(i->second.leftmost_extent->logical_offset, done_left) +
           std::max(i->second.rightmost_extent->logical_end(), done_right) - done_right;
  };
  // 空表用尾后游标通知外层结束试算。
  if (scanned_blobs.empty()) {
    return scanned_blobs.end();
  }
  // find first non-rejected
  auto imin = scanned_blobs.begin();
  // 跳过此前拒绝的块，全部拒绝时自然到达末尾。
  for (; imin != scanned_blobs.end() && imin->second.rejected; ++imin) {
  }
  // 以首个有效块为基准，避免对尾后游标求跨度。
  if (imin != scanned_blobs.end()) {
    uint32_t vmin = expansion_size(imin);
    auto i = imin;
    ++i;
    // 扫描余下未拒绝项，仅在严格更小时替换当前选择。
    for (; i != scanned_blobs.end(); ++i) {
      if (!i->second.rejected) {
        uint32_t v = expansion_size(i);
        if (v < vmin) {
          vmin = v;
          imin = i;
        }
      }
    }
  }
  return imin;
};

// 1. Scan write region for compressed blobs
// 2. Some compressed blobs might stick out of write region, calculate range that covers them
// 3. Scan expanded region to make sure compressed blobs are fully scanned
//              WRITEWRITE
//           AAaaAaAA  CCCCccCC
//             BB E        DD
//     FFFFFFF
// A, B, C blobs partialy scanned during 1)
// E blob fully scanned during 1)
// A - E blobs fully scanned during 3)
// F blob partially scanned during 3)
//
// 4. Order observed compressed blobs from smallest to largest.
//    Check if melding gives space benefits. Meld.
// NOTE - partially scanned blobs from step 3 are never necessary for
// recompression of write region
// Proof:
// Notice that compressed blobs cannot cross each other
// AAABBBAAABBB <- not possible, A or B has to be written first:
// AAABBBBBBBBB or AAAAAAAAABBB <- only possible overlaps
// So, when we find outermost extents of compressed blobs:
//              WRITEWRITE
//           A BB   A  C       C
//    F       F            D  D
//            ^impossible  ^possible
//            (FAFA)       (CDDC)
// In the result if we find additional compressed blobs during step 3
// it will be fully inside range calculated in step 2.
// 5. When we consumed all compressed blob candidates, 
//    try to expand on previously non-compressed extents.
// 6. If blob on left and right are compressed, 
//    expand scan region and goto 3
// 先切出主写范围，再交替试算压缩块和吸收普通邻段。
void Scan::on_write_start(
  uint32_t offset, uint32_t length,
  uint32_t _limit_left, uint32_t _limit_right)
{
  // 主写必定保留，即使没有任何旧映射也能形成一个区域。
  estimator->mark_main(offset, length);
  // 已选区间从主写起步，外层限制则约束后续扩展。
  done_left = offset;
  done_right = offset + length;
  limit_left = _limit_left;
  limit_right = _limit_right;
  dout(10) << fmt::format("on_write #1 [{:#x}-{:x}] limit=({:#x}-{:x})",
    done_left, done_right, limit_left, limit_right) << dendl;
  dout(20) << "on_write #1 on: "
    << onode->print(P::NICK + P::SDISK + P::SUSE, limit_left, limit_right) << dendl;

  // 要求调用方给出的扫描窗口完整包含写入区间。
  ceph_assert(limit_left <= done_left && done_right <= limit_right);

  // 在两端切开跨界映射，初扫只统计将被覆盖的字节。
  exmp_cit start = extent_map->maybe_split_at(done_left);
  exmp_cit finish = extent_map->maybe_split_at(done_right);
  
  // STEP 1.
  // Scan blobs in write punch_hole() region.
  // 先查明哪些非共享压缩块会因主写失去引用。
  scan_for_compressed_blobs(start, finish);
  // The region under write will release previous content.
  // Remove those blobs that will not exist after punch_hole().
  // 完全覆盖的块不需要读回，部分覆盖的块保留初始消费量。
  remove_consumed_blobs();

  // 同时记录字节边界和游标，空洞中可能找不到恰好同偏移的段。
  scanned_left_it = start;
  scanned_right_it = finish;
  scanned_left = done_left;
  scanned_right = done_right;
  // Note. It is possible that:
  // scanned_left_it->logical_offset != scanned_left
  // scanned_right_it->logical_offset != scanned_right
  // STEP 2.
  dout(15) << fmt::format("on_write #2 scan=[{:#x}-{:x}] it={}-{}",
    scanned_left, scanned_right, lo(scanned_left_it), lo(scanned_right_it)) << dendl;

  // 用反向极值初始化，没有残留候选时不会触发首次补扫。
  uint32_t left = std::numeric_limits<uint32_t>::max();
  uint32_t right = std::numeric_limits<uint32_t>::min();
  // Find maximum reach of blobs we scanned.
  // 合并所有残留块的理论跨度，寻找主写之外的引用。
  for (auto& i: scanned_blobs) {
    ceph_assert(i.second.blob_use_size != i.second.consumed_size);
    left = std::min(left, i.second.blob_left);
    right = std::max(right, i.second.blob_right);
  }
  // Keep scan range withing limit.
  // 超出调用方窗口的引用不能靠扩大本次扫描来收齐。
  left = std::max(left, limit_left);
  right = std::min(right, limit_right);
  // STEP 3.
  // `left`, `right` cannot be iterators, because original begin/end of compressed blob
  // could be overwritten, so there would be no extent that left_it->logical_offset == left.
  step3:
  // 仅在出现未访问区间时补扫并重新评估候选。
  if (left < scanned_left || scanned_right < right) {
    dout(15) << fmt::format("on_write #3 expand [{:#x}-{:x}] to [{:#x}-{:x}]",
      scanned_left, scanned_right, left, right) << dendl;
    // 左边新增范围在原首游标之前结束。
    if (left < scanned_left) {
      // 从起点不小于左界的映射开始，避免重复扫描横跨左界的旧段。
      exmp_cit s = extent_map->seek_nextent(left); //get precisely or next
      // 先登记新增引用，再移动窗口边界。
      scan_for_compressed_blobs(s, scanned_left_it);
      scanned_left = left;
      scanned_left_it = s;
    }
    // scan right side
    // 右边从原尾后游标接续，避免再次统计先前的段。
    if (scanned_right < right) {
      //exmp_cit s = extent_map->seek_lextent(done_right);
      // 取右界处或其后的第一段作排他终点。
      exmp_cit f = extent_map->seek_nextent(right);
      // 将右侧发现的引用并入同一候选表。
      scan_for_compressed_blobs(scanned_right_it, f);
      scanned_right = right;
      scanned_right_it = f;
    }
    // Now, compressed blobs in write range should be fully visible,
    // as should compressed blobs from step 6.
    // The exception is if some extents fell outside processing limit.

    // STEP 4.
    // We are ready to take blobs in expanding order.
    // There can be 2 blobs that are same least expanding.
    // But it is impossible that 2 extents start or end at the same position.
    dout(20) << "on_write #4 scanned_blobs=" << scanned_blobs << dendl;
    object_scan_info_t::iterator b_it;
    // 每轮接受后已选范围会变化，需重新比较各块的额外跨度。
    while (true) {
      b_it = find_least_expanding();
      // 所有候选均已处理或拒绝时转向普通邻段。
      if (b_it == scanned_blobs.end()) {
        break;
      }
      dout(25) << "on_write #4 test expand " << b_it->first->print(P::NICK | P::JUSTID)
        << ", " << b_it->second << dendl;
      // 试算可能修改沿途其他块的消费量，拒绝时需要整体撤销。
      save_consumed();
      // now check if we want to merge this blob that requires least expanding
      // 左端伸出才试算左侧，已选部分不再计价。
      if (b_it->second.leftmost_extent->logical_offset < done_left) {
        estimate_gain_left(b_it->second.leftmost_extent, done_left);
      }
      // 同一块也可能伸到右侧，两侧合为一次收益判断。
      if (done_right < b_it->second.rightmost_extent->logical_end()) {
        estimate_gain_right(done_right, b_it->second.rightmost_extent);
      }
      // 只有整批收益过门槛才把试算结果变成读回计划。
      if (estimator->is_worth()) {
        // meld this new blob into re-write region
        // 先按旧左界登记新增段，再向左移动已选边界。
        if (b_it->second.leftmost_extent->logical_offset < done_left) {
          add_compress_left(b_it->second.leftmost_extent, done_left);
          done_left = b_it->second.leftmost_extent->logical_offset;
        }
        // 右端同样以旧边界为起点，避免遗漏中间映射。
        if (done_right < b_it->second.rightmost_extent->logical_end()) {
          add_compress_right(done_right, b_it->second.rightmost_extent);
          done_right = b_it->second.rightmost_extent->logical_end();
        }
        // 保留沿途各块的消费进度，移除已合入的候选。
        scanned_blobs.erase(b_it);
      } else {
        // We do not want to recompress this blob yet.
        // 恢复各块进度，下一次试算不能沿用失败批次的收益。
        restore_consumed();
        // Do not select this blob again.
        // 只禁止再次主动挑选，后续跨度仍可经过这块。
        b_it->second.rejected = true;
        // It might get recompressed as a part of larger recompress though.
      }
    }
  } else {
    dout(15) << fmt::format("on_write #3 scanned=[{:#x}-{:x}]", scanned_left, scanned_right) << dendl;
  }
  // STEP 5.
  // All compressed blobs are within the range we already scanned.
  // We are free to expand onto uncompressed blobs.
  // 重新按已选范围找两侧邻段，扫描窗口可能比它更大。
  exmp_cit right_it = extent_map->seek_nextent(done_right);
  exmp_cit left_it = extent_map->seek_nextent(done_left);
  dout(15) << "on_write #5 left=" << lo(left_it) << " right=" << lo(right_it) << dendl;
  // 右游标直接指向待检查段，末尾无须再扩。
  if (!is_end(right_it)) {
    expand_right(right_it);
  }
  // 左游标需有前驱才能向左探索。
  if (left_it != extent_map->extent_map.begin()) {
    expand_left(left_it);
  }
  
  // STEP 6.
  // now left_it & right_it are either compressed or at allowed limit
  // attempt to expand scan range
  dout(15) << "on_write #6 left=" << lo(left_it) << " right=" << lo(right_it) << dendl;
  // 两侧共用下一轮窗口，任一侧提出请求都要回到补扫步骤。
  bool has_expanded = false;
  if (right_it != extent_map->extent_map.end()) {
    // 右邻段末端严格小于上限才会触发新一轮压缩块探索。
    if (right_it->logical_end() < limit_right) {
      dout(30) << "right maybe expand" << dendl;
      // 合并右侧请求，保留左侧继续扩展同一窗口的机会。
      has_expanded |= maybe_expand_scan_range(right_it, left, right);
    }
  }
  if (left_it != extent_map->extent_map.begin()) {
    // 左扫返回已处理侧，需再退一段才能检查阻挡它的邻块。
    --left_it; // left_walk points to processes extent
    // 左邻段起点可以等于下限。
    if (limit_left <= left_it->logical_offset) {
      dout(30) << "left maybe expand" << dendl;
      // 合并左侧请求，不覆盖右侧已给出的结果。
      has_expanded |= maybe_expand_scan_range(left_it, left, right);
    }
    ++left_it; //give it back
  }
  dout(15) << "on_write #6 expanded=" << has_expanded << dendl;
  // 若还有可探索的邻块，复用现有候选表只补扫新增部分。
  if (has_expanded) {
    goto step3;
  }
  dout(10) << "on_write done" << dendl;
}
