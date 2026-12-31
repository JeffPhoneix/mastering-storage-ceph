// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 */

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>
#include <sys/types.h>

#include "rgw_compression_types.h"
#include "rgw_crypt.h"

// Stateless range projection: plaintext byte range -> on-disk byte range
// 将本层输入区间与下层实际读取区间分开记录，所有偏移和长度均按字节计。
struct DiskRange {
  // 下层从包含请求首字节的完整块起点开始读。
  off_t ofs = 0;        // disk start offset
  // 末字节也要读取，默认负值使新建区间为空。
  off_t end = -1;       // disk end offset (inclusive); end < ofs means empty
  // 还原首块后先丢掉请求起点之前的前缀。
  off_t skip = 0;       // bytes to skip in first decompressed/decrypted block
  // 保留扩展到整块之前的长度，不能用磁盘读量替代。
  uint64_t length = 0;  // original plaintext request length
  // 解密过滤器用这个块内偏移反推对齐后的逻辑起点。
  size_t enc_begin_skip = 0; // plaintext offset within the starting encryption block

  // 两个端点相等时仍有一个字节。
  bool empty() const { return end < ofs; }
  // 先排除空区间，避免负差值转成巨大的无符号读量。
  uint64_t disk_bytes() const { return empty() ? 0 : end - ofs + 1; }
};

// DiskRange plus block indices for decompression filter init
// 解压过滤器还需要块表位置，才能按块消耗压缩输入。
struct DecompressRange : DiskRange {
  // 首块下标相对整个压缩块表。
  size_t first_block_idx = 0;
  // 末块下标指向最后一个要解压的块本身。
  size_t last_block_idx = 0;
  // 首次输出从解压结果的这个位置开始。
  off_t q_ofs = 0;    // offset within first decompressed block
  // 过滤器每次输出后扣除已交付字节数。
  uint64_t q_len = 0; // plaintext bytes requested
};

// Map plaintext range to compressed on-disk blocks.
// 调用者提供按原始偏移排列的非空块表和已确定的逻辑闭区间。
inline DecompressRange project_compress_range(
    off_t ofs, off_t end,
    const RGWCompressionInfo& cs_info,
    bool partial_content)
{
  DecompressRange r;
  // 在替换读区间之前保存原始输出字节数。
  r.length = end + 1 - ofs;

  size_t first_idx = 0;
  size_t last_idx = 0;

  // 只有范围读取需要定位边界，整对象读取直接覆盖全部块。
  if (partial_content) {
    // user set a range — find the blocks that bracket it
    first_idx = 0;
    last_idx = 0;
    // 单块对象两端都落在第零块，省去二分查找。
    if (cs_info.blocks.size() > 1) {
      // 按压缩前的逻辑位置查找首个起点严格大于请求起点的块。
      auto cmp_u = [](off_t o, const compression_block& e) {
        return (uint64_t)o < e.old_ofs;
      };
      // 末端是闭区间，起点恰等于末端的块也须包含。
      auto cmp_l = [](const compression_block& e, off_t o) {
        return e.old_ofs <= (uint64_t)o;
      };
      // 保留第零块作候选，从第二块起查找右侧边界。
      auto fb = std::upper_bound(cs_info.blocks.begin() + 1,
                                 cs_info.blocks.end(),
                                 ofs, cmp_u);
      // 回退一块就是覆盖首字节的块，即使查找返回表尾也成立。
      first_idx = (fb - 1) - cs_info.blocks.begin();

      // 从首块之后继续查，若没有跨块则两次查找得到相同边界。
      auto lb = std::lower_bound(fb,
                                 cs_info.blocks.end(),
                                 end, cmp_l);
      // 最后一个起点不超过请求末端的块决定实际读取终点。
      last_idx = (lb - 1) - cs_info.blocks.begin();
    }
  } else {
    // full object — use first and last blocks
    first_idx = 0;
    last_idx = cs_info.blocks.size() - 1;
  }

  // 从同一对块记录中分别取逻辑位置和压缩后位置。
  const auto& first_block = cs_info.blocks[first_idx];
  const auto& last_block = cs_info.blocks[last_idx];

  // 下游用下标在原表中恢复首尾迭代器。
  r.first_block_idx = first_idx;
  r.last_block_idx = last_idx;
  // 减去首块原始起点得到解压后应跳过的前缀。
  r.q_ofs = ofs - first_block.old_ofs;
  // 只交付请求长度，最后一块多解出的尾部不计入响应。
  r.q_len = end + 1 - ofs;
  r.skip = r.q_ofs;

  // 按压缩后起点和末块实际长度扩展为完整的压缩块区间。
  r.ofs = first_block.new_ofs;
  r.end = last_block.new_ofs + last_block.len - 1;

  return r;
}

// Find which multipart part contains a given plaintext offset.
// 从对象起点逐段换算，同时返回分段下标、段内明文偏移和此前密文总长。
inline void find_part_for_offset(
    off_t plaintext_ofs,
    const std::vector<uint64_t>& parts_len,
    size_t block_size,
    size_t enc_block_size,
    bool clamp_to_last,
    size_t& part_idx,
    off_t& offset_in_part,
    off_t& cumulative_encrypted)
{
  // 尚未跨过任何分段时，段内剩余偏移等于对象内偏移。
  part_idx = 0;
  offset_in_part = plaintext_ofs;
  cumulative_encrypted = 0;

  // 定位末端时保留最后一段供后续裁剪，起点查找允许越过表尾。
  size_t limit = (clamp_to_last && parts_len.size() > 0)
                 ? (parts_len.size() - 1)
                 : parts_len.size();

  // 每跨过一段都要分别推进明文和密文两个坐标。
  while (part_idx < limit) {
    // 段长表存的是密文字节数，先按两种块长换算可容纳的明文。
    size_t part_plain = crypt_enc_to_plaintext_size(
        parts_len[part_idx], block_size, enc_block_size);
    // 偏移等于段长时已指向下一段首字节。
    if (offset_in_part < (off_t)part_plain) {
      break;
    }
    // 从目标偏移扣除明文长度，磁盘基址则累加原始密文长度。
    offset_in_part -= part_plain;
    cumulative_encrypted += parts_len[part_idx];
    part_idx++;
  }
}

// Map plaintext range to encrypted on-disk bytes.
// 按加密前的闭区间选择完整密文块，位掩码对齐要求明文块大小为二的幂。
inline DiskRange project_encrypt_range(
    off_t ofs, off_t end,
    size_t block_size,
    size_t enc_block_size,
    uint64_t encrypted_total_size,
    const std::vector<uint64_t>& parts_len)
{
  DiskRange r;
  // 扩读首尾块不会增加请求所需的逻辑长度。
  r.length = end + 1 - ofs;

  // 有分段表时每段独立对齐，不能使用对象全局偏移直接取模。
  if (parts_len.size() > 0) {
    // multipart object
    size_t start_part_idx;
    off_t start_offset_in_part;
    off_t start_cumulative;
    // 起点只需段内余量和先前各段的密文总长。
    find_part_for_offset(ofs, parts_len, block_size, enc_block_size,
                         false, start_part_idx, start_offset_in_part,
                         start_cumulative);

    size_t end_part_idx;
    off_t end_offset_in_part;
    off_t end_cumulative;
    // 末端可能跨段，单独定位并确保下标可用于读取末段长度。
    find_part_for_offset(end, parts_len, block_size, enc_block_size,
                         true, end_part_idx, end_offset_in_part,
                         end_cumulative);

    // block-align end within its part (in plaintext space)
    // 从末段实际密文长度反推可用明文边界。
    size_t part_plaintext_end = crypt_enc_to_plaintext_size(
        parts_len[end_part_idx], block_size, enc_block_size);
    // 先扩到本块末字节，再限制在该分段的最后一个明文字节。
    off_t rounded_end = std::min(
        (off_t)((end_offset_in_part & ~(block_size - 1)) + (block_size - 1)),
        (off_t)(part_plaintext_end - 1));

    // enc_begin_skip is offset within the starting block
    // 首段内偏移的低位给出解密后应舍弃的字节数。
    r.enc_begin_skip = start_offset_in_part & (block_size - 1);
    r.skip = r.enc_begin_skip;

    // convert end offset: plaintext -> encrypted, align to encrypted block
    // 把段内逻辑末端换到密文坐标，再包含完整加密块的尾部。
    off_t enc_end = crypt_align_enc_block_end(
        crypt_logical_to_enc_offset(rounded_end, block_size, enc_block_size),
        block_size, enc_block_size);
    // 短尾块不能越过分段边界，裁剪后再加回前段密文总长。
    enc_end = std::min(enc_end, (off_t)(parts_len[end_part_idx] - 1));
    r.end = end_cumulative + enc_end;

    // convert start offset: align in plaintext, then to encrypted
    // 减掉块内前缀后从明文块首换算，避免从密文块中部开始解密。
    off_t aligned_start = std::max((off_t)0,
        start_offset_in_part - (off_t)r.enc_begin_skip);
    r.ofs = start_cumulative +
        crypt_logical_to_enc_offset(aligned_start, block_size, enc_block_size);

    // clamp start to end (handles invalid ranges)
    // 这里只把起点收至末端，起止相等仍代表一个磁盘字节。
    r.ofs = std::min(r.ofs, r.end);
  } else {
    // simple (non-multipart) object
    // 无分段时直接用对象内偏移求首块跳过量。
    r.enc_begin_skip = ofs & (block_size - 1);
    r.skip = r.enc_begin_skip;

    // block-align in plaintext space
    // 清除低位得到块首，末端再向后覆盖整个明文块。
    off_t aligned_start = ofs & ~(block_size - 1);
    off_t aligned_end = (end & ~(block_size - 1)) + (block_size - 1);

    // convert to encrypted offsets
    // 起点按块换算，终点还需纳入加密引入的额外字节。
    r.ofs = crypt_logical_to_enc_offset(aligned_start, block_size, enc_block_size);
    r.end = crypt_align_enc_block_end(
        crypt_logical_to_enc_offset(aligned_end, block_size, enc_block_size),
        block_size, enc_block_size);

    // clamp to actual encrypted object size
    // 总密文长度为零时不执行这一步上界裁剪。
    if (encrypted_total_size > 0 && r.end >= (off_t)encrypted_total_size) {
      r.end = encrypted_total_size - 1;
    }
  }

  return r;
}

// Recover a multipart part's plaintext start offset from its on-disk position,
// for Content-Range on a partNumber read. A part starts on a compression block
// boundary: its new_ofs matches that block, whose old_ofs is the plaintext start;
// nullopt (no exact match) omits it.
// 按分段号读取时，仅凭压缩块的精确起点恢复响应所需的逻辑位置。
inline std::optional<uint64_t> compress_block_plaintext_offset(
    uint64_t compressed_ofs, const RGWCompressionInfo& cs_info)
{
  // blocks are sorted by new_ofs, so binary-search for an exact start match.
  // 比较压缩后偏移，不能用未压缩的块起点搜索。
  auto less = [](const compression_block& b, uint64_t ofs) {
    return b.new_ofs < ofs;
  };
  // 定位首个起点不小于给定磁盘位置的块。
  auto b = std::lower_bound(cs_info.blocks.begin(), cs_info.blocks.end(),
                            compressed_ofs, less);
  // 落在块内或表尾时没有可靠映射，交给调用者省略该位置。
  if (b == cs_info.blocks.end() || b->new_ofs != compressed_ofs) {
    return std::nullopt;
  }
  // 精确命中后返回同一块在未压缩对象中的起点。
  return b->old_ofs;
}

