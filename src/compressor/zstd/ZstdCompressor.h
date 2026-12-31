// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_ZSTDCOMPRESSOR_H
#define CEPH_ZSTDCOMPRESSOR_H

#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>

#include <limits>
#include <memory>
#include "include/buffer.h"
#include "include/encoding.h"
#include "compressor/Compressor.h"

// Zstd 载荷以四字节原文长度开头，非空原文的所有缓冲段共用一个帧。
class ZstdCompressor : public Compressor {
 public:
  // BlueStore 将算法编号写入外层压缩头，读回时据此选择解压器。
  ZstdCompressor(CephContext *cct) : Compressor(COMP_ALG_ZSTD, "zstd"), cct(cct) {}

  // 同步向 dst 追加压缩载荷，格式所需的长度已内嵌，无需改写 compressor_message。
  int compress(const ceph::buffer::list &src, ceph::buffer::list &dst, std::optional<int32_t> &compressor_message) override {
    // ZSTD_freeCCtx accepts NULL.
    // 每次调用独占帧状态，正常结束和中途返回都会释放上下文。
    std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> s(
      ZSTD_createCCtx(), &ZSTD_freeCCtx);
    // 上下文分配失败时尚未向目标列表写入任何字节。
    if (s.get() == nullptr) {
      return -ENOMEM;
    }

    // 按本次调用时的配置设置压缩级别，库拒绝参数时返回 -EINVAL。
    if (ZSTD_isError(ZSTD_CCtx_setParameter(s.get(), ZSTD_c_compressionLevel, cct->_conf->compressor_zstd_level))) {
      return -EINVAL;
    }
    // 向编码器声明整帧的原文字节数，设置失败就停止，不能按单段长度建帧。
    if (ZSTD_isError(ZSTD_CCtx_setPledgedSrcSize(s.get(), src.length()))) {
      return -EINVAL;
    }
    // left 只统计迭代器尚未交出的字节，当前段的消费进度另由 inbuf.pos 记录。
    auto p = src.begin();
    size_t left = src.length();

    // the decompressed length is encoded as a uint32_t prefix below
    // 编译期确认列表长度的整个取值范围都能无损写入前缀。
    static_assert(std::numeric_limits<decltype(src.length())>::max() <=
                  std::numeric_limits<uint32_t>::max());

    // 为整帧一次预留输出空间，四字节前缀稍后另写入 dst。
    size_t const out_max = ZSTD_compressBound(left);
    // 先排除库返回的错误码，避免把它当成分配字节数。
    if (ZSTD_isError(out_max)) {
      return -EINVAL;
    }
    // 用页对齐的临时缓冲区承接帧，出错时可直接丢弃已产生的部分。
    ceph::buffer::ptr outptr = ceph::buffer::create_small_page_aligned(out_max);
    // 所有输入段共用输出游标，pos 从零累计实际写入的字节数。
    ZSTD_outBuffer_s outbuf;
    outbuf.dst = outptr.c_str();
    outbuf.size = outptr.length();
    outbuf.pos = 0;

    // 空输入跳过整个帧编码循环，最终只追加值为零的长度前缀。
    size_t r = 0;
    while (left) {
      // 只要还有字节待取，迭代器就应能定位到源列表中的缓冲段。
      ceph_assert(!p.end());
      // 每个新段从头消费，直接借用源缓冲区，避免拼接整份原文。
      struct ZSTD_inBuffer_s inbuf;
      inbuf.pos = 0;
      // 迭代器按实际取得的连续字节数前移，可能还需跨段取完原文。
      inbuf.size = p.get_ptr_and_advance(left, (const char**)&inbuf.src);
      left -= inbuf.size;
      // 仅最后一段要求结束帧，中间段允许编码器保留尚未输出的数据。
      ZSTD_EndDirective const zed = (left==0) ? ZSTD_e_end : ZSTD_e_continue;
      // zstd doesn't guarantee consuming all input (or, for ZSTD_e_end,
      // completing the frame) in one call, so loop until it does
      while (true) {
        // 记录两端游标，输入不动但仍在排出帧尾时也算有进展。
        size_t const prev_in_pos = inbuf.pos;
        size_t const prev_out_pos = outbuf.pos;
        // 沿用本段的结束指令和两端游标，返回值用于判断帧是否排空。
        r = ZSTD_compressStream2(s.get(), &outbuf, &inbuf, zed);
        // 库报错时不追加半帧，BlueStore 的 _do_alloc_write 可回退到原文，v2 的 split_and_compress 则断言成功。
        if (ZSTD_isError(r)) {
          return -EINVAL;
        }
        // 中间段耗尽即可换段，末段还须等返回零才能确认帧尾已写完。
        if (inbuf.pos == inbuf.size && (zed != ZSTD_e_end || r == 0)) {
          break;
        }
        // 尚未完成且两端都停滞时，重复使用同一缓冲区无法推进。
        if (inbuf.pos == prev_in_pos && outbuf.pos == prev_out_pos) {
          // no progress: outbuf is full, which ZSTD_compressBound() should prevent
          return -EINVAL;
        }
      }
    }
    // 核对手工扣减的剩余量与源迭代器一致。
    ceph_assert(p.get_remaining() == 0);

    // prefix with decompressed length
    // 解压端按小端序前缀分配原文空间，BlueStore 外层头另记整个载荷长度。
    ceph::encode((uint32_t)src.length(), dst);
    // 只追加实际产出的帧字节，压缩成功后仍由上层判断是否节省分配空间。
    dst.append(outptr, 0, outbuf.pos);
    return 0;
  }

  // 将整个列表视为一份载荷，局部迭代器的推进不会改变调用方的读取位置。
  int decompress(const ceph::buffer::list &src, ceph::buffer::list &dst, std::optional<int32_t> compressor_message) override {
    auto i = std::cbegin(src);
    // 复用限长入口的帧尾和原文长度校验，原样传回解压结果。
    return decompress(i, src.length(), dst, compressor_message);
  }

  // 从 p 读取指定字节数，BlueStore 传入的长度包含原文长度前缀，排除外层头和对齐填充。
  int decompress(ceph::buffer::list::const_iterator &p,
		 size_t compressed_len,
		 ceph::buffer::list &dst,
		 std::optional<int32_t> compressor_message) override {
    // 声明长度连前缀都容不下时直接拒绝，避免无符号减法下溢。
    if (compressed_len < 4) {
      return -EINVAL;
    }
    // 扣除前缀后只跟踪尚待取出的帧字节，解码无需额外的 compressor_message。
    compressed_len -= 4;
    uint32_t dst_len;
    // 此处要求 p 实际可读四字节，缓冲区不足时 decode 的异常不会在这里转成错误码。
    ceph::decode(dst_len, p);

    // 按前缀声明的原文字节数准备临时空间，完整性检查通过前不修改 dst。
    ceph::buffer::ptr dstptr(dst_len);
    // 用声明长度限制输出，跨段保留 pos 以便最终核对实际原文长度。
    ZSTD_outBuffer_s outbuf;
    outbuf.dst = dstptr.c_str();
    outbuf.size = dstptr.length();
    outbuf.pos = 0;

    // ZSTD_freeDStream accepts NULL.
    // 同一载荷的各段共用解压状态，离开函数时自动释放。
    std::unique_ptr<ZSTD_DStream, decltype(&ZSTD_freeDStream)> s(
      ZSTD_createDStream(), &ZSTD_freeDStream);
    // 创建失败返回 -ENOMEM，此时调用方的迭代器已越过前缀。
    if (s.get() == nullptr) {
      return -ENOMEM;
    }

    // stays 0 for an empty payload, which is what compress() emits for empty
    // input (just the length prefix, no zstd frame)
    // 没有帧字节时保留完成状态，末尾仍要求前缀声明的长度为零。
    size_t r = 0;
    // 每轮最多取到声明的载荷边界，留给调用方处理后续字节。
    while (compressed_len > 0) {
      // 声明范围尚未取完而列表已结束，拒绝缺失数据的载荷。
      if (p.end()) {
        // compressed_len exceeds the buffer
        return -EINVAL;
      }
      // 取段时就推进外部迭代器，之后解压失败也不会回退到帧首。
      ZSTD_inBuffer_s inbuf;
      inbuf.pos = 0;
      inbuf.size = p.get_ptr_and_advance(compressed_len,
					 (const char**)&inbuf.src);
      // 剩余量不含刚取出的段，段内未消费的字节另看 inbuf.pos。
      compressed_len -= inbuf.size;

      // 一个连续段可能分多次消费，解压器和输出位置跨调用延续。
      while (inbuf.pos < inbuf.size) {
        // 保存输入和输出位置，用于区分仍有进展与输出空间不足导致的停滞。
        size_t const prev_in_pos = inbuf.pos;
        size_t const prev_out_pos = outbuf.pos;
        // 将当前段解到原文缓冲区，先识别错误码再判断帧是否结束。
        r = ZSTD_decompressStream(s.get(), &outbuf, &inbuf);
        if (ZSTD_isError(r)) {
          return -EINVAL;
        }
        // 返回零表示已到帧尾，载荷范围内不允许再拼接第二帧。
        if (r == 0) {
          // the frame ended; there must be no trailing data
          // 同时检查本段尾部和迭代器尚未取出的部分，任一有余量都拒绝。
          if (inbuf.pos != inbuf.size || compressed_len > 0) {
            return -EINVAL;
          }
          break;
        }
        // 帧未结束且两端都不动时退出，避免在固定大小的输出区上空转。
        if (inbuf.pos == prev_in_pos && outbuf.pos == prev_out_pos) {
          // no progress: outbuf is full, so dst_len understated the size
          return -EINVAL;
        }
      }
    }

    // r != 0: truncated frame; short output: dst_len overstated the size
    // 声明范围已耗尽但解压器还需要数据，即便已产出预期字节数也不能接受。
    if (r != 0) {
      return -EINVAL;
    }
    // 帧完整也要核对长度，防止把前缀多报的空间当作有效原文。
    if (outbuf.pos != dst_len) {
      return -EINVAL;
    }

    // 两项校验均通过才追加原文，保留目标列表已有内容。
    dst.append(dstptr, 0, outbuf.pos);
    return 0;
  }
 private:
  // 借用插件传入的上下文读取压缩配置，调用期间上下文须保持有效。
  CephContext *const cct;
};

#endif
