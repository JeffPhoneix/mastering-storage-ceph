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

#ifndef CEPH_SNAPPYCOMPRESSOR_H
#define CEPH_SNAPPYCOMPRESSOR_H

#include <snappy.h>
#include <snappy-sinksource.h>
#include "common/config.h"
#include "compressor/Compressor.h"
#include "include/buffer.h"

// 把分段的 bufferlist 暴露为有长度上限的 Snappy 输入流，无需先拼成连续内存。
class CEPH_BUFFER_API BufferlistSource : public snappy::Source {
  // 保存下一未消费字节的位置，底层数据须由调用方保持有效。
  ceph::bufferlist::const_iterator pb;
  // 从当前位置到本次输入边界的剩余字节数，可能跨越多个缓冲段。
  size_t remaining;

 public:
  // 复制起始游标，让每个输入流独立记录消费进度。
  explicit BufferlistSource(ceph::bufferlist::const_iterator _pb, size_t _input_len)
    : pb(_pb),
      remaining(_input_len) {
    // 请求长度超过实际余量时只暴露现有字节，这一步不判定压缩流是否完整。
    remaining = std::min(remaining, (size_t)pb.get_remaining());
  }
  // 返回整个受限区间的可读字节数，单次 Peek 可能只能提供其中一段。
  size_t Available() const override {
    return remaining;
  }
  // 借出当前连续片段，重复查看时保持消费位置不变。
  const char *Peek(size_t *len) override {
    // 输入耗尽时同时返回空指针和零长度，避免沿用上次的片段长度。
    const char *data = NULL;
    *len = 0;
    // 即使底层列表还有后续数据，也只能查看本次输入范围内的字节。
    size_t avail = Available();
    if (avail) {
      // 取指针的接口会推进迭代器，因此只在副本上调用。
      auto ptmp = pb;
      // 实际长度取当前段余量与输入余量的较小值，data 直接指向原段。
      *len = ptmp.get_ptr_and_advance(avail, &data);
    }
    return data;
  }
  // Snappy 通过 Skip 确认已消费的字节数，允许一次跨过多个缓冲段。
  void Skip(size_t n) override {
    // 越过输入边界属于调用契约错误，先断言以免剩余计数下溢。
    ceph_assert(n <= remaining);
    // 游标前移多少字节就扣除多少余量，保持输入终点不变。
    pb += n;
    remaining -= n;
  }

  // 返回实际消费后的位置，供解压成功时更新调用方的游标。
  ceph::bufferlist::const_iterator get_pos() const {
    return pb;
  }
};

// 在 Ceph 的追加式输出接口与 Snappy 的连续输出缓冲区之间转换。
class SnappyCompressor : public Compressor {
 public:
  // BlueStore 写压缩头时使用算法编号，按名称加载插件时使用 snappy。
  SnappyCompressor(CephContext* cct) : Compressor(COMP_ALG_SNAPPY, "snappy") {
  }

  // 同步追加一条 Snappy 压缩流，本算法不改写额外的 compressor_message。
  int compress(const ceph::bufferlist &src, ceph::bufferlist &dst, std::optional<int32_t> &compressor_message) override {
    // 从首段开始读取整个源列表，适配器内部只通过只读迭代器访问数据。
    BufferlistSource source(const_cast<ceph::bufferlist&>(src).begin(), src.length());
    // 按最坏情况下的压缩字节数预留页对齐空间，满足下方无边界检查的写入要求。
    ceph::bufferptr ptr = ceph::buffer::create_small_page_aligned(
      snappy::MaxCompressedLength(src.length()));
    // 输出从缓冲区首地址开始，写入过程中由 sink 维护下一个可写位置。
    snappy::UncheckedByteArraySink sink(ptr.c_str());
    // Snappy 逐段消费输入并把原始长度编码在压缩流中。
    snappy::Compress(&source, &sink);
    // 只追加写指针走过的字节，避免把预留空间的空闲尾部计入压缩长度。
    dst.append(ptr, 0, sink.CurrentDestination() - ptr.c_str());
    // 返回零只表示编码完成，BlueStore 还要核算加头和对齐后的空间收益。
    return 0;
  }

  // 整表解压使用局部游标，复用区间解压的输出和错误约定。
  int decompress(const ceph::bufferlist &src, ceph::bufferlist &dst, std::optional<int32_t> compressor_message) override {
    auto i = src.begin();
    // 整个列表都作为压缩输入，调用方无需管理消费位置。
    return decompress(i, src.length(), dst, compressor_message);
  }

  // 从 p 开始最多读取 compressed_len 字节，Snappy 解码无需额外的算法消息。
  int decompress(ceph::bufferlist::const_iterator &p,
		 size_t compressed_len,
		 ceph::bufferlist &dst,
		 std::optional<int32_t> compressor_message) override {
    // BlueStore 已跳过外层压缩头，传入的载荷长度把尾部对齐填充排除在外。
    BufferlistSource source_1(p, compressed_len);
    // 这里记录流内声明的原文字节数，与传入的压缩字节数分开计量。
    uint32_t res_len = 0;
    // 探测长度会消费流头，失败时返回 -1，调用方的游标和输出均未改变。
    if (!snappy::GetUncompressedLength(&source_1, &res_len)) {
      return -1;
    }
    // 完整解码需要重新读取流头，所以从原游标另建输入流。
    BufferlistSource source_2(p, compressed_len);
    // 按声明长度分配临时输出，解码过程中产生的部分数据暂不交给调用方。
    ceph::bufferptr ptr(res_len);
    // 长度可读仍可能遇到损坏的载荷，只有完整解码成功才交付结果。
    if (snappy::RawUncompress(&source_2, ptr.c_str())) {
      // 按解码器实际消费的位置回写游标，不能直接按请求上限推进。
      p = source_2.get_pos();
      // 将原文追加到已有内容之后，由目标列表继续持有缓冲区。
      dst.append(ptr);
      return 0;
    }
    // 解码失败时临时缓冲区随作用域释放，p 和 dst 保持原状，BlueStore 将负值转为 -EIO。
    return -2;
  }
};

#endif
