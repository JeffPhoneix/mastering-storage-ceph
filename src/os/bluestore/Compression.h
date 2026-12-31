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

#ifndef COMPRESSION_H_INCLUDED
#define COMPRESSION_H_INCLUDED

#include <map>
#include <vector>

#include "BlueStore.h"
#include "Writer.h"

// 集合复用估算系数，单次扫描选出的旧数据只保留到本次写结束。
class BlueStore::Estimator {
public:
  // 借用存储实例取得最小分配单位和收益门槛。
  Estimator(BlueStore* bluestore)
  :bluestore(bluestore) {}

  // Each estimator run needs specific WriteContext
  // 绑定本轮写选项，压缩器和目标大小须在所有区域处理完前有效。
  void set_wctx(const WriteContext* wctx);

  // Inform estimator that an extent is a candidate for recompression.
  // Estimator has to calculate (guess) the cost (size) of the referenced data.
  // 'gain' is the size that will be released should extent be recompressed.
  // 逐段累计试算成本，只有覆盖最后一份引用时才传入整块压缩空间收益。
  void batch(const BlueStore::Extent* candidate, uint32_t gain);
  // Lets estimator decide if extents previously passed by batch()
  // are worth recompressing.
  // If so (returns true), extents will be added by mark_recompress().
  // 结算本批试算，返回真时扫描器才登记两侧新增的范围。
  bool is_worth();
  // Lets estimator decide if an uncompressed neighbor should be
  // recompressed. The extent passed is always uncompressed and
  // always a direct neighbor to already accepted recompression batch.
  // If so (returns true), extents will be added by mark_recompress().
  // 单独判断相邻的非共享原始数据，不走整批收益比较。
  bool is_worth(const BlueStore::Extent* uncompressed_neighbor);

  // 登记需读回的旧映射，调用者须排除重复起点。
  void mark_recompress(const BlueStore::Extent* e);
  // 登记本次输入覆盖的区间，并单独记录新数据量。
  void mark_main(uint32_t location, uint32_t length);
  // 每个连续区间独立组装数据、压缩并与原样写比较。
  struct region_t {
    // 对象内首字节位置。
    uint32_t offset; // offset of region
    // 连续字节数，不跨过未选中的间隙。
    uint32_t length; // size of region
  };
  // 按对象偏移向输出追加合并后的区间。
  void get_regions(std::vector<region_t>& regions);

  // 保留原文并追加压缩候选，返回含头和对齐填充的总字节数。
  int32_t split_and_compress(
    ceph::buffer::list& data_bl,
    Writer::blob_vec& bd);

  // 用所有试压结果修正系数，再解除本轮写上下文绑定。
  void finish();
  void dump(Formatter *f) const;
private:
  // 存储实例由集合所属的 BlueStore 持有。
  BlueStore* bluestore;
  // 以新数据和未压缩旧数据的字节数预测压缩长度。
  double expected_compression_factor = 0.5;
  // 修正按旧压缩载荷比例推算的重压长度。
  double expected_recompression_error = 1.1;
  // 跟踪填充后的膨胀倍数，批次是否值得重压另行判断。
  double expected_pad_expansion = 1.1;
  // 尚未绑定或本次反馈完成时为空。
  const WriteContext* wctx = nullptr;
  // 主写入的原文字节数，不含读回的邻段。
  uint32_t new_size = 0;              // fresh data to write
  // 当前批次中按原文计价的旧字节数。
  uint32_t uncompressed_size = 0;     // data that was not compressed
  // 当前批次按引用比例分摊的旧压缩载荷字节数。
  uint32_t compressed_size = 0;       // estimated size of compressed data
  // 本轮见过的压缩段逻辑字节累计值，跨批次用于估算拆分代价。
  uint32_t compressed_area = 0;       // area that is compressed
  // 当前批次可整块释放的压缩磁盘字节数。
  uint32_t compressed_occupied = 0;   // disk size that will be freed
  // 已接受的普通旧数据总字节数，包含单独扩入的邻段。
  uint32_t total_uncompressed_size = 0;
  // 已接受各批的估算载荷总字节数，用作反馈权重。
  uint32_t total_compressed_size = 0;
  // 已接受各批估计可释放的压缩空间总字节数。
  uint32_t total_compressed_occupied = 0;
  // accumulated size of compressed, used in feedback learn stage
  // 本轮各区域试压所得的含头字节数，包含最终改写原文的区域。
  uint32_t actual_compressed = 0;
  // 同一批试压结果按分配单位补齐后的字节数。
  uint32_t actual_compressed_plus_pad = 0;
  // 以对象字节偏移为键、长度为值，主写入也在有序表中。
  std::map<uint32_t, uint32_t> extra_recompress;
  // 本轮尚未见到两个不同的压缩 Blob 时保持为真。
  bool single_compressed_blob = true;
  // 仅记住首个压缩 Blob 的地址以供比较，不持有引用。
  const Blob* last_blob = nullptr;
  // Prepare for new write
  // 清除单次写状态，保留跨写学习的三个系数。
  void cleanup();
};


// 在调用方已载入的对象映射中寻找可以一起重写的旧段。
class BlueStore::Scanner {
  // 将存储实例传给每次独立创建的扫描状态。
  BlueStore* bluestore;
public:
  // 扫描器自身不保存上次写的候选表。
  Scanner(BlueStore* bluestore)
  :bluestore(bluestore) {}

  // 以主写为起点在给定左右界内扩展，结果写入估算器。
  void write_lookaround(
    BlueStore::Onode* onode,
    uint32_t offset, uint32_t length,
    uint32_t left_limit, uint32_t right_limit,
    Estimator* estimator);
  // 每次扫描独占游标、候选及试算快照。
  class Scan;
};
#endif
