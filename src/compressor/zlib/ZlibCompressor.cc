/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Mirantis, Inc.
 *
 * Author: Alyona Kiseleva <akiselyova@mirantis.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

// -----------------------------------------------------------------------------
#include "common/debug.h"
#include "ZlibCompressor.h"
#include "osd/osd_types.h"
#ifdef HAVE_ISAL
#include "isa-l/include/igzip_lib.h"
#endif
#ifdef HAVE_QATZIP
  #include "compressor/QatAccel.h"
#endif
#ifdef HAVE_UADK
  #include "compressor/UadkAccel.h"
#endif
// -----------------------------------------------------------------------------

#include <zlib.h>

// -----------------------------------------------------------------------------
#define dout_context cct
#define dout_subsys ceph_subsys_compressor
#undef dout_prefix
#define dout_prefix _prefix(_dout)
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------

using std::ostream;

using ceph::bufferlist;
using ceph::bufferptr;

static ostream&
_prefix(std::ostream* _dout)
{
  return *_dout << "ZlibCompressor: ";
}
// -----------------------------------------------------------------------------

// 每轮按一个 Ceph 页的字节数分配输出空间，单个输入片段可以产生多页。
#define MAX_LEN (CEPH_PAGE_SIZE)

// default window size for Zlib 1.2.8, negated for raw deflate
#define ZLIB_DEFAULT_WIN_SIZE -15
// 在窗口位数上加 16 表示 gzip 封装，供解压分派识别 QAT 使用的格式。
#define GZIP_WRAPPER 16

// desired memory usage level. increasing to 9 doesn't speed things up
// significantly (helps only on >=16K blocks) and sometimes degrades
// compression ratio.
#define ZLIB_MEMORY_LEVEL 8

// 各后端只定义一份静态加速器，替换插件缓存的压缩器时仍共享这些对象。
#ifdef HAVE_QATZIP
QatAccel ZlibCompressor::qat_accel;
#endif
#ifdef HAVE_UADK
UadkAccel ZlibCompressor::uadk_accel;
#endif

// 向调用者统一报告 zlib 算法编号，并在构造时确定各加速后端的可用性。
ZlibCompressor::ZlibCompressor(CephContext *cct, bool isal)
  : Compressor(COMP_ALG_ZLIB, "zlib"), isal_enabled(isal), cct(cct)
{

  // 工厂探测通过但未编入 ISA-L 时只告警，压缩分派中没有对应入口。
#ifndef HAVE_ISAL
  if (isal_enabled) {
    derr << "WARN: ISA-L enabled (compressor_zlib_isal=true) but not supported"
         << dendl;
  }
#endif

  // QAT 开关打开才按 zlib 格式初始化，失败时本实例跳过 QAT。
#ifdef HAVE_QATZIP
  if (cct->_conf->qat_compressor_enabled && qat_accel.init("zlib"))
    qat_enabled = true;
  else
    qat_enabled = false;
#endif
  // UADK 独立检查开关和初始化结果，即便 QAT 可用也可接手另一种格式的解压。
#ifdef HAVE_UADK
  if (cct->_conf->uadk_compressor_enabled && uadk_accel.init())
    uadk_enabled = true;
  else
    uadk_enabled = false;
#endif
}

// 用一个 deflate 流连续压缩各输入片段，按页向调用者追加候选载荷。
int ZlibCompressor::zlib_compress(const bufferlist &in, bufferlist &out, std::optional<int32_t> &compressor_message)
{
  int ret;
  unsigned have;
  z_stream strm;
  unsigned char* c_in;
  // 仅第一页为 Ceph 的变体标记预留一个字节，后续页面全部用于压缩流。
  int begin = 1;

  /* allocate deflate state */
  // 让 zlib 配对分配和释放本次调用的流状态。
  strm.zalloc = Z_NULL;
  strm.zfree = Z_NULL;
  strm.opaque = Z_NULL;
  // 压缩级别决定压缩工作量，窗口参数还决定输出流是否带封装。
  ret = deflateInit2(&strm, cct->_conf->compressor_zlib_level, Z_DEFLATED, cct->_conf->compressor_zlib_winsize, ZLIB_MEMORY_LEVEL, Z_DEFAULT_STRATEGY);
  // 初始化失败时尚未追加数据，也未向调用者写入窗口参数。
  if (ret != Z_OK) {
    dout(1) << "Compression init error: init return "
         << ret << " instead of Z_OK" << dendl;
    return -1;
  }
  // BlueStore 采纳结果时会把窗口参数编码进压缩头，读端无需依赖当时的配置。
  compressor_message = cct->_conf->compressor_zlib_winsize;

  // 直接遍历分散的缓冲区，保留跨片段的压缩历史。
  for (ceph::bufferlist::buffers_t::const_iterator i = in.buffers().begin();
      i != in.buffers().end();) {

    // 先取得当前连续区的地址和字节数，再前移迭代器判断是否到达末段。
    c_in = (unsigned char*) (*i).c_str();
    long unsigned int len = (*i).length();
    ++i;

    strm.avail_in = len;
    // 中间片段允许暂存输出，只有最后一段要求写出流尾。
    int flush = i != in.buffers().end() ? Z_NO_FLUSH : Z_FINISH;

    strm.next_in = c_in;
    do {
      // 每次换页只重设输出区，未消费的输入仍由流中的指针和余量跟踪。
      bufferptr ptr = ceph::buffer::create_page_aligned(MAX_LEN);
      strm.next_out = (unsigned char*)ptr.c_str() + begin;
      strm.avail_out = MAX_LEN - begin;
      // 预留区已从可写容量扣除，写完标记即可取消下一页的偏移。
      if (begin) {
        // put a compressor variation mark in front of compressed stream, not used at the moment
        ptr.c_str()[0] = 0;
        begin = 0;
      }
      // 让 zlib 更新输入和输出的剩余字节数，供本轮计数及下一轮续写。
      ret = deflate(&strm, flush);    /* no bad return value */
      // 流状态错误时释放内部资源，之前追加到 out 的页面由调用者舍弃。
      if (ret == Z_STREAM_ERROR) {
         dout(1) << "Compression error: compress return Z_STREAM_ERROR("
              << ret << ")" << dendl;
         deflateEnd(&strm);
         return -1;
      }
      // 用整页容量减去剩余空间，第一页的有效长度自然包含标记。
      have = MAX_LEN - strm.avail_out;
      // 只追加已写入的前缀，页面恰好写满时再给同一段一次输出机会。
      out.append(ptr, 0, have);
    } while (strm.avail_out == 0);
    // 输出已有余量却仍有输入未消费，继续切换片段会丢失这些字节。
    if (strm.avail_in != 0) {
      dout(10) << "Compression error: unused input" << dendl;
      deflateEnd(&strm);
      return -1;
    }
  }

  // 释放流状态后返回，是否值得采用这份载荷仍由写入方判断。
  deflateEnd(&strm);
  return 0;
}

// ISA-L 初始化本地流并回传 -15，表示解码时使用无封装的 DEFLATE。
// 每次先取当前片段再判断是否为末段，只有末段置 end_of_stream，所有片段均设置 FINISH_FLUSH。
// 首次分配的页为标记 1 留出一字节，按整页减去余量计算追加长度，页满就继续输出。
// isal_deflate 返回非 COMP_OK 或换段前仍有输入时返回 -1，已追加的前缀不会撤回。
#ifdef HAVE_ISAL
int ZlibCompressor::isal_compress(const bufferlist &in, bufferlist &out, std::optional<int32_t> &compressor_message)
{
  int ret;
  unsigned have;
  isal_zstream strm;
  unsigned char* c_in;
  int begin = 1;

  /* allocate deflate state */
  isal_deflate_init(&strm);
  strm.end_of_stream = 0;
  compressor_message = ZLIB_DEFAULT_WIN_SIZE;

  for (ceph::bufferlist::buffers_t::const_iterator i = in.buffers().begin();
      i != in.buffers().end();) {

    c_in = (unsigned char*) (*i).c_str();
    long unsigned int len = (*i).length();
    ++i;

    strm.avail_in = len;
    strm.end_of_stream = (i == in.buffers().end());
    strm.flush = FINISH_FLUSH;

    strm.next_in = c_in;

    do {
      bufferptr ptr = ceph::buffer::create_page_aligned(MAX_LEN);
      strm.next_out = (unsigned char*)ptr.c_str() + begin;
      strm.avail_out = MAX_LEN - begin;
      if (begin) {
        // put a compressor variation mark in front of compressed stream, not used at the moment
        ptr.c_str()[0] = 1;
        begin = 0;
      }
      ret = isal_deflate(&strm);
      if (ret != COMP_OK) {
         dout(1) << "Compression error: isal_deflate return error ("
              << ret << ")" << dendl;
         return -1;
      }
      have = MAX_LEN - strm.avail_out;
      out.append(ptr, 0, have);
    } while (strm.avail_out == 0);
    if (strm.avail_in != 0) {
      dout(10) << "Compression error: unused input" << dendl;
      return -1;
    }
  }

  return 0;  
}
#endif

// 按 QAT、UADK、ISA-L、标准 zlib 的顺序选取首个可用实现，直接返回其结果，失败不再换后端重试。
int ZlibCompressor::compress(const bufferlist &in, bufferlist &out, std::optional<int32_t> &compressor_message)
{
  // QAT 回传 gzip 窗口参数，UADK 不接收消息引用，BlueStore 传入的空消息会保持为空。
#ifdef HAVE_QATZIP
  if (qat_enabled)
    return qat_accel.compress(in, out, compressor_message);
#endif
#ifdef HAVE_UADK
  if (uadk_enabled)
    return uadk_accel.compress(in, out);
#endif
#ifdef HAVE_ISAL
  if (isal_enabled)
    return isal_compress(in, out, compressor_message);
  else
    return zlib_compress(in, out, compressor_message);
#else
  return zlib_compress(in, out, compressor_message);
#endif
}

// 从压缩头之后的游标开始解码，按写入时保存的格式选择可用后端。
int ZlibCompressor::decompress(bufferlist::const_iterator &p, size_t compressed_size, bufferlist &out, std::optional<int32_t> compressor_message)
{
  // QAT 只接收显式指定 gzip 最大窗口的载荷，匹配后直接返回其解压结果。
#ifdef HAVE_QATZIP
  // QAT can only decompress with existing header, only for 'QZ_DEFLATE_GZIP_EXT'
  if (qat_enabled && compressor_message.has_value() && *compressor_message == GZIP_WRAPPER + MAX_WBITS)
    return qat_accel.decompress(p, compressed_size, out, compressor_message);
#endif
  // UADK 接收未带消息或明确指定 -15 的原始流，其余格式交给下方的软件路径。
#ifdef HAVE_UADK
  if (uadk_enabled && (!compressor_message || *compressor_message == ZLIB_DEFAULT_WIN_SIZE))
    return uadk_accel.decompress(p, compressed_size, out);
#endif

  int ret;
  unsigned have;
  z_stream strm;
  const char* c_in;
  // 首段跳过一个变体字节，后续片段和同一载荷里的后续流都不再跳过。
  int begin = 1;
  // 仅当本段已到流尾且段内还有输入时，才在当前缓冲区继续解下一条流。
  bool multisteam = false;

  /* allocate inflate state */
  // 使用默认分配器，首次从迭代器取数前没有可消费的输入。
  strm.zalloc = Z_NULL;
  strm.zfree = Z_NULL;
  strm.opaque = Z_NULL;
  strm.avail_in = 0;
  strm.next_in = Z_NULL;

  // choose the variation of compressor
  // 兼容未保存窗口消息的载荷，按原始 DEFLATE 解码，无需检查变体字节的值。
  if (!compressor_message)
    compressor_message = ZLIB_DEFAULT_WIN_SIZE;

  // 在推进调用者的游标前建立解压流，窗口参数不被接受时直接报错。
  ret = inflateInit2(&strm, *compressor_message);
  if (ret != Z_OK) {
    dout(1) << "Decompression init error: init return "
         << ret << " instead of Z_OK" << dendl;
    return -1;
  }

  // 取实际可读量和声明长度的较小值，避免读入 BlueStore 在载荷后补齐的字节。
  size_t remaining = std::min<size_t>(p.get_remaining(), compressed_size);

  // 每轮取一个连续片段，剩余预算只统计尚未从迭代器取出的字节。
  while(remaining) {
    // 取地址时就推进 p，即使随后解码失败也不会退回片段起点。
    long unsigned int len = p.get_ptr_and_advance(remaining, &c_in);
    remaining -= len;
    // 标记计入载荷总长度，但不交给 inflate，首段只有标记时本轮输入为零。
    strm.avail_in = len - begin;
    strm.next_in = (unsigned char*)c_in + begin;
    begin = 0;

    do {
      // 一小段压缩数据可能展开成多页，每轮给解码器一整页新空间。
      strm.avail_out = MAX_LEN;
      bufferptr ptr = ceph::buffer::create_page_aligned(MAX_LEN);
      strm.next_out = (unsigned char*)ptr.c_str();
      // 沿用流中尚未消费的输入，直到需要换页或取得下一个片段。
      ret = inflate(&strm, Z_NO_FLUSH);
      // Z_BUF_ERROR 表示本轮无法推进，允许继续取数，其他未列出的错误则释放流并保留已追加的输出。
      if (ret != Z_OK && ret != Z_STREAM_END && ret != Z_BUF_ERROR) {
       dout(1) << "Decompression error: decompress return "
            << ret << dendl;
       inflateEnd(&strm);
       return -1;
      }
      // 解压输出不含变体字节，按本页实际生成的字节数追加。
      have = MAX_LEN - strm.avail_out;
      out.append(ptr, 0, have);
      // There may be mutil stream to decompress
      // 只检查当前片段的余量，流尾恰在片段边界时不会因外层还有数据而重置。
      multisteam = (strm.avail_in != 0 && ret == Z_STREAM_END);
      // 重置解码历史后沿用剩余输入，页满或发现下一条流都需要再分配输出页。
      if (multisteam) inflateReset(&strm);
    } while (strm.avail_out == 0 || multisteam);
  }

  /* clean up and return */
  // 用尽输入预算即清理并返回零，未额外要求最后一次解码到达 Z_STREAM_END。
  (void)inflateEnd(&strm);
  return 0;
}

// 整表入口将首字节视为变体标记，复用按字节数限制输入的解压路径。
int ZlibCompressor::decompress(const bufferlist &in, bufferlist &out, std::optional<int32_t> compressor_message)
{
  // 使用局部游标，解压过程中推进的位置无需传回调用者。
  auto i = std::cbegin(in);
  return decompress(i, in.length(), out, compressor_message);
}
