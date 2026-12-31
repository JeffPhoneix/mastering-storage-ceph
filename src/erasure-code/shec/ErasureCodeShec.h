// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 FUJITSU LIMITED
 * Copyright (C) 2013, 2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Takanori Nakao <nakao.takanori@jp.fujitsu.com>
 * Author: Takeshi Miyamae <miyamae.takeshi@jp.fujitsu.com>
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#ifndef CEPH_ERASURE_CODE_SHEC_H
#define CEPH_ERASURE_CODE_SHEC_H

#include "erasure-code/ErasureCode.h"
#include "ErasureCodeShecTableCache.h"

// 将两套分片接口接到同一套稀疏矩阵编码和恢复算法。
class ErasureCodeShec : public ceph::ErasureCode {

public:
  // 枚举值也直接作为建表时的单组标志和缓存的首层索引。
  enum {
    // 零允许搜索分组方案，其中也包含只用一组的候选。
    MULTIPLE = 0,
    // 非零固定为一组，跳过恢复代价比较。
    SINGLE = 1
  };

  // 借用插件级缓存，其寿命须覆盖本实例对矩阵的访问。
  ErasureCodeShecTableCache &tcache;
  // 每条带的数据分片数，也是编码矩阵的列数。
  int k;
  // 三项布局参数全省略时取四个数据分片。
  int DEFAULT_K;
  // 每条带的校验分片数，校验编号从 k 开始。
  int m;
  // 默认生成三行校验系数。
  int DEFAULT_M;
  // 分配给各组的覆盖参数之和，决定每行参与编码的数据范围。
  int c;
  // 默认覆盖参数为二，不能超过校验行数。
  int DEFAULT_C;
  // 有限域元素的位宽，参与乘法选择和条带对齐计算。
  int w;
  // 未指定或不支持的字宽回退到八位。
  int DEFAULT_W;
  // 工厂选定的分组方式，同一布局在两种模式下分开缓存。
  int technique;
  // 借用按行存储的 m×k 系数表，零系数表示该校验不依赖对应数据。
  int *matrix;

  // 构造时只保存模式和默认值，实际维度与矩阵由初始化阶段填入。
  ErasureCodeShec(const int _technique,
		  ErasureCodeShecTableCache &_tcache) :
    tcache(_tcache),
    k(0),
    DEFAULT_K(4),
    m(0),
    DEFAULT_M(3),
    c(0),
    DEFAULT_C(2),
    w(0),
    DEFAULT_W(8),
    technique(_technique),
    matrix(nullptr)
  {}

  // 编码矩阵由缓存统一回收，实例析构时无需释放。
  ~ErasureCodeShec() override {}

  // 向上层声明局部读写、零输入、增量校验和 CRC 编解码能力。
  uint64_t get_supported_optimizations() const override {
    // 返回值未包含优化后端支持位，监视器据此拒绝为该配置开启池级纠删码优化。
    return FLAG_EC_PLUGIN_PARTIAL_READ_OPTIMIZATION |
      FLAG_EC_PLUGIN_PARTIAL_WRITE_OPTIMIZATION |
      FLAG_EC_PLUGIN_ZERO_INPUT_ZERO_OUTPUT_OPTIMIZATION |
      FLAG_EC_PLUGIN_PARITY_DELTA_OPTIMIZATION |
      FLAG_EC_PLUGIN_CRC_ENCODE_DECODE_SUPPORT;
  }

  // 返回数据与校验合计占用的分片槽数。
  unsigned int get_chunk_count() const override {
    return k + m;
  }

  // 返回条带中承载原始数据的槽数。
  unsigned int get_data_chunk_count() const override {
    return k;
  }

  // 将条带宽度按字节向上对齐，再均分给数据分片。
  unsigned int get_chunk_size(unsigned int stripe_width) const override;

  // 保留基类同名重载，兼容两种分片编号容器。
  using ErasureCode::_minimum_to_decode;
  // 旧接口把整数编号的目标和可用集合转换成待读集合。
  [[deprecated]]
  int _minimum_to_decode(const std::set<int> &want_to_read,
			 const std::set<int> &available_chunks,
			 std::set<int> *minimum) override;

  // 仅规划所需分片，无法找到恢复方案时返回负错误码。
  int _minimum_to_decode(const shard_id_set &want_to_read,
			 const shard_id_set &available_chunks,
			 shard_id_set *minimum) override;

  // 旧接口只采纳代价表中的分片编号。
  [[deprecated]]
  int minimum_to_decode_with_cost(const std::set<int> &want_to_read,
				  const std::map<int, int> &available,
				  std::set<int> *minimum) override;

  // 代价数值不参与排序，选片仍由稀疏矩阵决定。
  int minimum_to_decode_with_cost(const shard_id_set &want_to_read,
				  const shard_id_map<int> &available,
				  shard_id_set *minimum) override;

  // 保留基类按新容器组织输入和输出的编码入口。
  using ErasureCode::encode;
  // 旧入口接收连续逻辑数据，返回指定编号的编码结果。
  [[deprecated]]
  int encode(const std::set<int> &want_to_encode,
		     const ceph::buffer::list &in,
		     std::map<int, ceph::buffer::list> *encoded) override;


  // 旧分片入口要求同一张表中已备齐数据和校验缓冲区。
  [[deprecated]]
  int encode_chunks(const std::set<int> &want_to_encode,
			    std::map<int, ceph::buffer::list> *encoded) override;
  // 新入口从输入表取数据，在调用者提供的输出缓冲区中生成校验。
  int encode_chunks(const shard_id_map<bufferptr> &in,
                    shard_id_map<bufferptr> &out) override;

  // 让基类继续提供按新分片类型准备缓冲区的解码路径。
  using ErasureCode::_decode;
  // 旧入口可直接返回已有目标，发生缺失时再为恢复分配空间。
  [[deprecated]]
  int _decode(const std::set<int> &want_to_read,
	      const std::map<int, ceph::buffer::list> &chunks,
	      std::map<int, ceph::buffer::list> *decoded) override;
  // 旧分片入口用原始输入表判断可用性，用结果表提供工作区。
  [[deprecated]]
  int decode_chunks(const std::set<int> &want_to_read,
		    const std::map<int, ceph::buffer::list> &chunks,
		    std::map<int, ceph::buffer::list> *decoded) override;
  // 输入和输出共同描述分片槽，只有请求的缺失项触发恢复。
  int decode_chunks(const shard_id_set &want_to_read,
                    shard_id_map<bufferptr> &in,
                    shard_id_map<bufferptr> &out) override;

  // 先验证布局再取得矩阵，最后返回基类初始化结果。
  int init(ceph::ErasureCodeProfile &profile, std::ostream *ss) override;
  // 对等长数据块编码，块长按单个分片的字节数传入。
  virtual void shec_encode(char **data,
			   char **coding,
			   int blocksize) = 0;
  // 分别传入待恢复标记和可用标记，未请求的缺片仍可能参与求解。
  virtual int shec_decode(int *erasures,
			  int *avails,
			  char **data,
			  char **coding,
			  int blocksize) = 0;
  // 取整个逻辑条带所需的字节对齐量。
  virtual unsigned get_alignment() const = 0;
  // 为当前布局绑定插件缓存中的编码矩阵。
  virtual void prepare() = 0;

  // 先恢复方程所需的数据，再重算请求的缺失校验。
  virtual int shec_matrix_decode(int *erased, int *avails,
                                 char **data_ptrs, char **coding_ptrs, int size);
  // 从范德蒙系数表中清除各校验行覆盖范围外的系数。
  virtual int* shec_reedsolomon_coding_matrix(int is_single);

private:
  // 具体算法负责从配置解析布局和有限域字宽。
  virtual int parse(const ceph::ErasureCodeProfile &profile) = 0;

  // 估算给定分组下单个分片丢失时平均需读多少片。
  virtual double shec_calc_recovery_efficiency1(int k, int m1, int m2, int c1, int c2);
  // 规划模式只需返回读集合，实际恢复还需逆矩阵及行列映射。
  virtual int shec_make_decoding_matrix(bool prepare,
                                        int *want, int *avails,
                                        int *decoding_matrix,
                                        int *dm_row, int *dm_column,
                                        int *minimum);
};

// 用范德蒙矩阵的非零系数实现整块编码和差量更新。
class ErasureCodeShecReedSolomonVandermonde final : public ErasureCodeShec {
public:

  // 缺省允许分组搜索，工厂也可显式指定单组模式。
  ErasureCodeShecReedSolomonVandermonde(ErasureCodeShecTableCache &_tcache,
					int technique = MULTIPLE) :
    ErasureCodeShec(technique, _tcache)
  {}

  // 派生类没有独占的矩阵资源。
  ~ErasureCodeShecReedSolomonVandermonde() override {
  }

  // 将数据和校验指针数组交给 Jerasure 批量编码。
  void shec_encode(char **data,
			   char **coding,
			   int blocksize) override;
  // 将分片缺失状态交给共享的矩阵恢复流程。
  int shec_decode(int *erasures,
			  int *avails,
			  char **data,
			  char **coding,
			  int blocksize) override;

  // 计算新旧数据的异或差量，允许复用旧数据缓冲区。
  void encode_delta(const ceph::bufferptr &old_data,
                    const ceph::bufferptr &new_data,
                    ceph::bufferptr *delta_maybe_in_place) override;
  // 把各数据差量按编码系数累加到现有校验块。
  void apply_delta(const shard_id_map<ceph::bufferptr> &in,
	           shard_id_map<ceph::bufferptr> &out) override;

  // 按数据片数、字宽和整数大小确定条带对齐量。
  unsigned get_alignment() const override;
  // 对外声明最小粒度为一个字节，条带补齐另行计算。
  size_t get_minimum_granularity() override
  {
    return 1;
  }
  // 查找或构造当前分组方式对应的共享系数表。
  void prepare() override;
private:
  // 校验成组出现的布局参数，独立处理可回退的字宽。
  int parse(const ceph::ErasureCodeProfile &profile) override;
};
// 编译期确认工厂所构造的具体类已实现全部纯虚接口。
static_assert(!std::is_abstract<ErasureCodeShecReedSolomonVandermonde>());

#endif
