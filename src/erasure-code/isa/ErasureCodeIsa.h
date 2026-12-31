/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 CERN (Switzerland)
 *
 * Author: Andreas-Joachim Peters <Andreas.Joachim.Peters@cern.ch>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

/**
 * @file   ErasureCodeIsa.cc
 *
 * @brief  Erasure Code CODEC using the INTEL ISA-L library.
 *
 * The INTEL ISA-L library supports two pre-defined encoding matrices (cauchy = default, reed_sol_van = default)
 * The default CODEC implementation using these two matrices is implemented in class ErasureCodeIsaDefault.
 * ISA-L allows to use custom matrices which might be added later as implementations deriving from the base class ErasoreCodeIsa.
 */

#ifndef CEPH_ERASURE_CODE_ISA_L_H
#define CEPH_ERASURE_CODE_ISA_L_H

// -----------------------------------------------------------------------------
#include <string_view>
#include "erasure-code/ErasureCode.h"
#include "ErasureCodeIsaTableCache.h"
// -----------------------------------------------------------------------------

using namespace std::literals;

// 默认分片长度按此字节数补齐，异或路径还会单独检查各地址。
#define EC_ISA_ADDRESS_ALIGNMENT 32u

// 用地址余数判断能否把缓冲区交给对齐版本的异或函数。
#define is_aligned(POINTER, BYTE_COUNT) \
  (((uintptr_t)(const void *)(POINTER)) % (BYTE_COUNT) == 0)

// 将两套分片接口转换为按数据片和校验片分组的连续缓冲区指针。
class ErasureCodeIsa : public ceph::ErasureCode {
public:

  // 矩阵类型同时决定系数生成方式和共享缓存的第一层键。
  enum eMatrix {
    kVandermonde = 0, kCauchy = 1
  };

  // 异或输入数组最多容纳这么多源片，范德蒙参数解析也检查此上限。
  static constexpr int MAX_K = 32;
  // 校验片数超过此值时初始化返回参数错误。
  static constexpr int MAX_M = 32;

  // 每条带的数据片数，也是首个校验片的逻辑编号。
  int k;
  // 每条带的校验片数，解码时用作缺片数上限。
  int m;
  // 此实现将字宽字段置零，生成矩阵时不读取它。
  int w;

  // 引用工厂持有的缓存，所有借用表的实例都依赖其寿命。
  ErasureCodeIsaTableCache &tcache;
  // 保留构造时的技术名，解析期间改选矩阵不会同步修改此副本。
  std::string technique;
  // 能力位在构造时确定，供上层查询可用的优化。
  uint64_t flags;

  // 先保存工厂参数，实际的分片数量要等初始化解析后才有效。
  ErasureCodeIsa(const std::string &_technique,
                 ErasureCodeIsaTableCache &_tcache,
                 const std::string &_m = "0") :
  k(0),
  m(0),
  w(0),
  tcache(_tcache),
  technique(_technique)
  {
    // 两种矩阵都声明支持局部读写、零输入优化、增量校验和直接读取。
    flags = FLAG_EC_PLUGIN_OPTIMIZED_SUPPORTED |
            FLAG_EC_PLUGIN_PARTIAL_READ_OPTIMIZATION |
            FLAG_EC_PLUGIN_PARTIAL_WRITE_OPTIMIZATION |
            FLAG_EC_PLUGIN_ZERO_INPUT_ZERO_OUTPUT_OPTIMIZATION |
            FLAG_EC_PLUGIN_PARITY_DELTA_OPTIMIZATION |
            FLAG_EC_PLUGIN_DIRECT_READS;

    // 按传入的技术名声明校验和编解码能力，此处还未进行矩阵回退。
    if (technique == "reed_sol_van"sv) {
       flags |= FLAG_EC_PLUGIN_CRC_ENCODE_DECODE_SUPPORT;
    // 柯西方案仅在校验片数字符串恰为单个数字 1 时追加该能力。
    } else if (technique == "cauchy"sv && _m == "1"sv) {
       flags |= FLAG_EC_PLUGIN_CRC_ENCODE_DECODE_SUPPORT;
    }
  }

  
  // 实例不负责释放插件持有的共享表。
  ~ErasureCodeIsa() override
  {
  }

  // 返回构造时设置的能力位，具体后端仍由池配置选择。
  uint64_t get_supported_optimizations() const override {
    return flags;
  }

  // 上层按数据片和校验片总数预留分片槽位。
  unsigned int
  get_chunk_count() const override
  {
    return k + m;
  }

  // 条带的有效数据只分布在前面的数据片中。
  unsigned int
  get_data_chunk_count() const override
  {
    return k;
  }

  // 给出容纳整条带所需的单片字节数，含末尾对齐填充。
  unsigned int get_chunk_size(unsigned int stripe_width) const override;

  // 旧接口要求映射已含全部缓冲区，由调用方在编码后筛选所需分片。
  [[deprecated]]
  int encode_chunks(const std::set<int> &want_to_encode,
                    std::map<int, ceph::buffer::list> *encoded) override;
  // 分片接口从输入取数据，在调用方给出的输出缓冲区内生成校验。
  int encode_chunks(const shard_id_map<bufferptr> &in,
                    shard_id_map<bufferptr> &out) override;

  // 旧接口以已有分片的键判断缺失位置，在准备好的完整映射上重建。
  [[deprecated]]
  int decode_chunks(const std::set<int> &want_to_read,
                            const std::map<int, ceph::buffer::list> &chunks,
                            std::map<int, ceph::buffer::list> *decoded) override;
  // 分片接口将输出编号列为缺片，其他缺席位置也参与恢复计数。
  int decode_chunks(const shard_id_set &want_to_read,
                    shard_id_map<bufferptr> &in,
                    shard_id_map<bufferptr> &out) override;

  // 参数解析通过后才准备矩阵，最终返回通用配置的初始化结果。
  int init(ceph::ErasureCodeProfile &profile, std::ostream *ss) override;

  // 对等长源片异或，按所有源和目标的地址选择实现。
  void isa_xor(char **data, char *coding, int blocksize, int data_vectors);

  // 地址不满足对齐条件时逐字节计算，数组末槽接收结果。
  void byte_xor(int data_vects, int blocksize, char **array);

  // 子类按每片字节数读取全部数据并写入校验片。
  virtual void isa_encode(char **data,
                          char **coding,
                          int blocksize) = 0;

  // 子类按以负一结尾的缺片编号表就地填充目标，失败返回负值。
  virtual int isa_decode(int *erasures,
                         char **data,
                         char **coding,
                         int blocksize) = 0;

  // 返回计算分片长度时采用的字节对齐粒度。
  virtual unsigned get_alignment() const = 0;

  // 使用最终矩阵类型和分片数取得可复用的编码资源。
  virtual void prepare() = 0;

 private:
  // 子类在分配表之前校验配置，并将原因写入调用方的错误流。
  virtual int parse(ceph::ErasureCodeProfile &profile,
                    std::ostream *ss) = 0;
};

// -----------------------------------------------------------------------------

// 两种内置矩阵共用增量更新与按缺片模式缓存的恢复流程。
class ErasureCodeIsaDefault : public ErasureCodeIsa {
private:
  // 保存解析后实际用于查表和选择异或路径的矩阵类型。
  int matrixtype;

public:

  // 缺省数据片数以字符串形式交给通用配置解析器。
  static const std::string DEFAULT_K;
  // 缺省校验片数也供工厂在构造前判断能力。
  static const std::string DEFAULT_M;

  // 借用完整生成矩阵，解码时按幸存片编号抽取行。
  unsigned char* encode_coeff; // encoding coefficient
  // 借用校验行展开后的乘法表，供整片编码和增量更新使用。
  unsigned char* encode_tbls; // encoding table

  // 先记录候选矩阵，两份表指针在准备阶段才绑定到缓存。
  ErasureCodeIsaDefault(ErasureCodeIsaTableCache &_tcache,
                        const std::string& technique,
                        int matrix = kVandermonde,
                        const std::string &_m = "0") :
  ErasureCodeIsa(technique, _tcache, _m),
  encode_coeff(0), encode_tbls(0)
  {
    matrixtype = matrix;
  }

  // 析构时保留共享数组，其他实例仍可继续使用。
  ~ErasureCodeIsaDefault() override
  {

  }

  // 单校验直接异或，多校验使用展开表一次生成各行。
  void isa_encode(char **data,
                          char **coding,
                          int blocksize) override;

  // 在带结束标记的缺片表中按全局分片号查找。
  virtual bool erasure_contains(int *erasures, int i);

  // 从幸存片重建所有缺片，所选行不可逆时返回失败。
  int isa_decode(int *erasures,
                         char **data,
                         char **coding,
                         int blocksize) override;

  // 新旧数据按位异或得到差量，调用方可提供原地写入的目标。
  void encode_delta(const ceph::bufferptr &old_data,
                    const ceph::bufferptr &new_data,
                    ceph::bufferptr *delta_maybe_in_place) override;

  // 把每个数据片差量依次累加到输出中已有的校验内容上。
  void apply_delta(const shard_id_map<ceph::bufferptr> &in,
                   shard_id_map<ceph::bufferptr> &out);

  // 默认实现使用与异或地址检查相同的对齐字节数。
  unsigned get_alignment() const override;

  // 局部更新校验的最小粒度为一字节，与整片长度对齐要求分开。
  size_t get_minimum_granularity() override
  {
    return 1;
  }

  // 取出或生成由插件统一持有的系数和编码表。
  void prepare() override;

 private:
  // 检查分片数量，必要时将实际采用的柯西方案写回配置。
  int parse(ceph::ErasureCodeProfile &profile,
            std::ostream *ss) override;
};
// 编译时确认工厂可以直接实例化这个默认实现。
static_assert(!std::is_abstract<ErasureCodeIsaDefault>());

#endif
