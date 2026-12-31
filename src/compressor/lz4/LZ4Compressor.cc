// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 *
 */

#include "LZ4Compressor.h"
#include "common/ceph_context.h"
#ifdef HAVE_QATZIP
  #include "compressor/QatAccel.h"
#endif

// 单独为 LZ4 定义共享加速器，其他算法实例的初始化状态不会传到这里。
#ifdef HAVE_QATZIP
QatAccel LZ4Compressor::qat_accel;
#endif

// 让插件名 lz4 对应 BlueStore 压缩头中记录的算法编号 COMP_ALG_LZ4。
LZ4Compressor::LZ4Compressor(CephContext* cct)
  : Compressor(COMP_ALG_LZ4, "lz4")
{
  // 配置开启且初始化成功才启用加速，当前 QatAccel::init 首次初始化只接受 zlib，传入 lz4 会走软件路径。
#ifdef HAVE_QATZIP
  if (cct->_conf->qat_compressor_enabled && qat_accel.init("lz4"))
    qat_enabled = true;
  else
    qat_enabled = false;
#endif
}

// 同步生成候选压缩数据，BlueStore 随后还要比较分配空间才能决定是否采用。
int LZ4Compressor::compress(const ceph::buffer::list &src,
                            ceph::buffer::list &dst,
                            std::optional<int32_t> &compressor_message)
{
  // older versions of liblz4 introduce bit errors when compressing
  // fragmented buffers.  this was fixed in lz4 commit
  // af127334670a5e7b710bbd6adb71aa7c3ef0cd72, which first
  // appeared in v1.8.2.
  //
  // workaround: rebuild if not contiguous.
  // 多段输入先合并，避免旧版库跨不连续地址压缩时产生错误数据。
  if (!src.is_contiguous()) {
    // 在副本上调整分段，调用方仍可用原始列表写缓存或回退到未压缩写入。
    ceph::buffer::list new_src = src;
    // 重建后最多只剩一段，再次进入时会跳过这个分支。
    new_src.rebuild();
    // 此时还未向目标写入段数，递归调用只会生成一份记录。
    return compress(new_src, dst, compressor_message);
  }

  // 若加速已启用，直接交回其状态和附加消息，失败也不在同一目标上重试。
#ifdef HAVE_QATZIP
  if (qat_enabled)
    return qat_accel.compress(src, dst, compressor_message);
#endif
  // 按压缩上界预留载荷区，容量不足一页时按缓冲区分配单元对齐，否则按页对齐。
  ceph::buffer::ptr outptr = ceph::buffer::create_small_page_aligned(
    LZ4_compressBound(src.length()));
  // 压缩流只属于本次调用，复用插件实例时各记录之间不共享字典。
  LZ4_stream_t lz4_stream;
  LZ4_resetStream(&lz4_stream);

  using ceph::encode;

  // p 指向下一个输入片段，left 按尚未压缩的原文字节计数。
  auto p = src.begin();
  size_t left = src.length();
  // pos 是载荷区的下一个写入偏移，不含分段表的字节数。
  int pos = 0;
  const char *data;
  // 表头先写 32 位段数，非空输入经过连续化后通常只有一段。
  unsigned num = src.get_num_buffers();
  encode((uint32_t)num, dst);
  // 每轮消耗一个连续片段，把长度对写入表中，压缩字节暂存在载荷区。
  while (left) {
    // 取出当前片段的可读地址并推进游标，返回值是本轮原文字节数。
    uint32_t origin_len = p.get_ptr_and_advance(left, &data);
    // 沿用本记录的流状态，从 pos 处写入，输出容量限定为剩余字节数，加速参数取 1。
    int compressed_len = LZ4_compress_fast_continue(
      &lz4_stream, data, outptr.c_str()+pos, origin_len,
      outptr.length()-pos, 1);
    // 未产生有效压缩块时返回失败，dst 中已写入的表头不会撤销。
    if (compressed_len <= 0)
      return -1;
    // 输出按压缩长度推进，输入按原长度扣减，二者不能混用。
    pos += compressed_len;
    left -= origin_len;
    // 解压端依次将这两个 32 位字节数用作输出容量和输入块大小。
    encode(origin_len, dst);
    encode((uint32_t)compressed_len, dst);
  }
  // 原文字节数耗尽时，游标也应恰好越过最后一个片段。
  ceph_assert(p.end());

  // 所有长度对之后才是连续载荷，只追加实际写入的 pos 字节。
  dst.append(outptr, 0, pos);
  return 0;
}

// 整表入口使用局部游标，调用方无需维护读取位置。
int LZ4Compressor::decompress(const ceph::buffer::list &src,
                              ceph::buffer::list &dst,
                              std::optional<int32_t> compressor_message)
{
  // 已启用加速时由对应后端解释整份输入和附加消息。
#ifdef HAVE_QATZIP
  if (qat_enabled)
    return qat_accel.decompress(src, dst, compressor_message);
#endif
  // 软件路径以列表首字节为段数起点，整表长度包含分段表。
  auto i = std::cbegin(src);
  return decompress(i, src.length(), dst, compressor_message);
}

// BlueStore 已读过外层压缩头，传入的字节范围只覆盖压缩器生成的记录。
int LZ4Compressor::decompress(ceph::buffer::list::const_iterator &p,
                              size_t compressed_len,
                              ceph::buffer::list &dst,
                              std::optional<int32_t> compressor_message)
{
  // 加速分支直接接管调用方的游标和长度，软件分支只依赖记录内的长度表。
#ifdef HAVE_QATZIP
  if (qat_enabled)
    return qat_accel.decompress(p, compressed_len, dst, compressor_message);
#endif
  using ceph::decode;
  // 先读段数以确定后续长度对的个数，输入截断时 decode 可直接抛出缓冲区异常。
  uint32_t count;
  decode(count, p);
  // 保留每段的原长和压缩长，等游标越过整张表后再依次取块。
  std::vector<std::pair<uint32_t, uint32_t> > compressed_pairs(count);
  // 用 32 位累计原文字节数，依赖整份原文长度在其可表示范围内。
  uint32_t total_origin = 0;
  // 每对先读解压输出容量，再读本段占用的压缩字节数。
  for (auto& [dst_size, src_size] : compressed_pairs) {
    decode(dst_size, p);
    decode(src_size, p);
    // 所有段共用一块连续输出区，按原长求和确定分配大小。
    total_origin += dst_size;
  }
  // 扣除段数和每段两个长度字段，减法前未检查传入长度能否容纳整张表。
  compressed_len -= (sizeof(uint32_t) + sizeof(uint32_t) * count * 2);

  // 先在局部缓冲区还原，避免中途失败时向 dst 暴露部分原文。
  ceph::buffer::ptr dstptr(total_origin);
  // 以空字典开始本条记录，后续段可引用同一输出区内已解出的内容。
  LZ4_streamDecode_t lz4_stream_decode;
  LZ4_setStreamDecode(&lz4_stream_decode, nullptr, 0);

  ceph::buffer::list indata;
  // this does a shallow copy
  // 先推进 p 取完指定载荷，后续块解压失败时游标已越过本条记录。
  p.copy(compressed_len, indata);
  // if the input isn't fragmented, c_str() costs almost nothing.
  // otherwise rectifying copy will be taken
  // 仅在载荷跨缓冲区时合并，使块内字节可按地址连续访问。
  const char* c_in = indata.c_str();
  char *c_out = dstptr.c_str();
  // 按表中顺序恢复各段，此处未另行核对各段压缩长度之和与载荷长度是否一致。
  for (unsigned i = 0; i < count; ++i) {
    // 用当前段的压缩长度限定读取量，用原长限定输出容量。
    int r = LZ4_decompress_safe_continue(
        &lz4_stream_decode, c_in, c_out, compressed_pairs[i].second, compressed_pairs[i].first);
    // 只有实际产出与声明原长一致时，才按各自的字节数移动输入和输出指针。
    if (r == (int)compressed_pairs[i].first) {
      c_in += compressed_pairs[i].second;
      c_out += compressed_pairs[i].first;
    } else if (r < 0) {
      // 库返回负值表示解码失败，丢弃本次调用的临时输出。
      return -1;
    } else {
      // 库已返回非负长度但与表中原长不符，单独以 -2 报告。
      return -2;
    }
  }
  // 全部段都通过长度检查后才移交原文，BlueStore 可据此截取请求区间。
  dst.push_back(std::move(dstptr));
  return 0;
}
