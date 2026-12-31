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

#ifndef CEPH_COMPRESSOR_H
#define CEPH_COMPRESSOR_H

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include "include/ceph_assert.h"    // boost clobbers this
#include "include/common_fwd.h"
#include "include/buffer.h"
#include "include/int_types.h"

namespace TOPNSPC {

// 前置声明使工厂和调用方可以先约定共享引用类型。
class Compressor;
// 插件缓存和 BlueStore 算法表可同时持有同一压缩器。
typedef std::shared_ptr<Compressor> CompressorRef;

// 统一各算法的缓冲区编解码接口，存储层另行决定是否采用压缩结果。
class Compressor {
public:
  // BlueStore 把算法编号写入压缩头，读回时据此选择解码器。
  enum CompressionAlgorithm {
    // 零号代表无压缩，BlueStore 在算法表的这一槽保留空引用。
    COMP_ALG_NONE = 0,
    // 固定各算法的编号，按构建选项加入的 LZ4 和 Brotli 分别占用 4 和 5。
    COMP_ALG_SNAPPY = 1,
    COMP_ALG_ZLIB = 2,
    COMP_ALG_ZSTD = 3,
#ifdef HAVE_LZ4
    COMP_ALG_LZ4 = 4,
#endif
#ifdef HAVE_BROTLI
    COMP_ALG_BROTLI = 5,
#endif
    // 上界随最后一个编入的算法变化，范围内的编号未必都有实现。
    COMP_ALG_LAST   //the last value for range checks
  };

  // 将插件名与压缩头编号配对，供两个方向的查询共用。
  using pair_type = std::pair<const char*, CompressionAlgorithm>;
  // 表中只列当前构建认识的名称，实际插件还需由注册表加载。
  static constexpr std::initializer_list<pair_type> compression_algorithms {
	{ "none",	COMP_ALG_NONE },
	{ "snappy",	COMP_ALG_SNAPPY },
	{ "zlib",	COMP_ALG_ZLIB },
	{ "zstd",	COMP_ALG_ZSTD },
#ifdef HAVE_LZ4
	{ "lz4",	COMP_ALG_LZ4 },
#endif
#ifdef HAVE_BROTLI
	{ "brotli",	COMP_ALG_BROTLI },
#endif
  };

  // compression options
  // 模式控制是否尝试压缩，不能用作读回数据时的算法编号。
  enum CompressionMode {
    COMP_NONE,                  ///< compress never
    COMP_PASSIVE,               ///< compress if hinted COMPRESSIBLE
    COMP_AGGRESSIVE,            ///< compress unless hinted INCOMPRESSIBLE
    COMP_FORCE                  ///< compress always
  };

  // 编号没有对应表项时返回问号占位串。
  static const char* get_comp_alg_name(int a);
  // 未识别的算法名返回空值，区别于有效的 none。
  static std::optional<CompressionAlgorithm> get_comp_alg_type(std::string_view s);

  // 将压缩策略转成名称，未知编号返回问号占位串。
  static const char *get_comp_mode_name(int m);
  // 仅接受已定义的模式名，解析失败时不代选默认值。
  static std::optional<CompressionMode> get_comp_mode_type(std::string_view s);

  // 具体实现同时提供持久化编号和可读名称。
  Compressor(CompressionAlgorithm a, const char* t) : alg(a), type(t) {
  }
  // 允许共享引用通过基类释放具体算法持有的资源。
  virtual ~Compressor() {}
  // 返回实例内的名称引用，使用期间需保持实例存活。
  const std::string& get_type_name() const {
    return type;
  }
  // 写入端用此编号标记数据，读回时可与头部核对。
  CompressionAlgorithm get_type() const {
    return alg;
  }
  // 压缩成功返回零，可通过引用附带解码参数，失败时不能采用部分输出。
  // 压缩出错时 BlueStore 的 _do_alloc_write 会改用原始数据，V2 路径的 split_and_compress 则断言返回值为零。
  virtual int compress(const ceph::bufferlist &in, ceph::bufferlist &out, std::optional<int32_t> &compressor_message) = 0;
  // 整表解压使用写入时保存的可选参数，负值表示失败。
  virtual int decompress(const ceph::bufferlist &in, ceph::bufferlist &out, std::optional<int32_t> compressor_message) = 0;
  // this is a bit weird but we need non-const iterator to be in
  // alignment with decode methods
  // 从当前位置解压指定字节数的载荷，迭代器的实际推进量取决于实现。
  virtual int decompress(ceph::bufferlist::const_iterator &p, size_t compressed_len, ceph::bufferlist &out, std::optional<int32_t> compressor_message) = 0;

  // 按插件名称请求实例，调用方需检查空引用。
  static CompressorRef create(CephContext *cct, const std::string &type);
  // 按算法编号请求实例，越界时直接返回空引用。
  static CompressorRef create(CephContext *cct, int alg);

protected:
  // 算法编号供存储层写入压缩头。
  CompressionAlgorithm alg;
  // 实例持有名称副本，供调用方标识所用算法。
  std::string type;

};

} // namespace TOPNSPC
#endif
