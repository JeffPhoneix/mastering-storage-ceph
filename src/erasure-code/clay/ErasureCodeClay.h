// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Indian Institute of Science <office.ece@iisc.ac.in>
 *
 * Author: Myna Vajha <mynaramana@gmail.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#ifndef CEPH_ERASURE_CODE_CLAY_H
#define CEPH_ERASURE_CODE_CLAY_H

#include "include/err.h"
#include "include/buffer_fwd.h"
#include "erasure-code/ErasureCode.h"

// Clay 将每片拆成多个平面，在平面内纠删，再跨平面成对变换。
class ErasureCodeClay final : public ceph::ErasureCode {
public:
  // 未指定 k 时，每条带承载四个数据分片。
  std::string DEFAULT_K{"4"};
  // 未指定 m 时，每条带另有两个校验分片。
  std::string DEFAULT_M{"2"};
  // 保留字宽默认值，解析时两个子插件的 w 都直接设为 8。
  std::string DEFAULT_W{"8"};
  // k、m 只计实际分片，d 是单片修复计划所需的助手数，w 表示字宽。
  int k = 0, m = 0, d = 0, w = 8;
  // 每列有 q 个位置，共 t 列，nu 是补齐最后一列所需的虚拟节点数。
  int q = 0, t = 0, nu = 0;
  // 每片含 q 的 t 次方个等长子块，平面号就是片内子块下标。
  int sub_chunk_no = 0;

  // 按内部节点号缓存解耦数据，跨调用复用，实例内没有为并发改写加锁。
  std::map<int, ceph::bufferlist> U_buf;

  // 将子插件的配置与工厂返回的实例保存在一起。
  struct ScalarMDS {
    // 持有标量码实例，供每个平面的同步计算复用。
    ceph::ErasureCodeInterfaceRef erasure_code;
    // 两个子码各自保存参数，避免不同的 k、m 相互覆盖。
    ceph::ErasureCodeProfile profile;
  };
  // 平面内用 k+nu 个数据位置和 m 个校验位置做纠删。
  ScalarMDS mds;
  // 每对跨平面子块用二加二标量码在耦合值和解耦值间转换。
  ScalarMDS pft;
  // 保留外层插件目录，供初始化时查找两个子插件。
  const std::string directory;

  // 构造只保存目录，调用方还需用配置完成初始化。
  explicit ErasureCodeClay(const std::string& dir)
    : directory(dir)
  {}

  // 销毁时释放各内部节点持有的解耦缓冲区引用。
  ~ErasureCodeClay() override;

  // 返回值缺少 OPTIMIZED_SUPPORTED 位，监视器据此拒绝为该配置开启优化后端。
  uint64_t get_supported_optimizations() const override {
    // 这里保留单校验能力分支，但当前解析要求 d 至少为 k+1，m 为一时无解。
    if (m == 1) {
      // PARTIAL_WRITE optimization can be supported in
      // the corner case of m = 1
      return FLAG_EC_PLUGIN_PARTIAL_READ_OPTIMIZATION |
	FLAG_EC_PLUGIN_PARTIAL_WRITE_OPTIMIZATION |
        FLAG_EC_PLUGIN_REQUIRE_SUB_CHUNKS |
        FLAG_EC_PLUGIN_CRC_ENCODE_DECODE_SUPPORT;
    }
    // 常规配置声明支持部分读且需要子块信息，单片修复另由 is_repair 判定。
    return FLAG_EC_PLUGIN_PARTIAL_READ_OPTIMIZATION |
      FLAG_EC_PLUGIN_REQUIRE_SUB_CHUNKS;
  }

  // 向放置和读写层报告的分片总数排除本地补零位置。
  unsigned int get_chunk_count() const override {
    return k+m;
  }

  // 条带有效数据由前 k 个数据分片承载。
  unsigned int get_data_chunk_count() const override {
    return k;
  }

  // 读计划用这个数量表示一个完整分片覆盖的子块范围。
  int get_sub_chunk_count() override {
    return sub_chunk_no;
  }

  // 将条带数据字节数换算为满足子块对齐的单片字节数。
  unsigned int get_chunk_size(unsigned int stripe_width) const override;

  // 最小处理粒度沿用平面内标量码的约束。
  size_t get_minimum_granularity() override;

  // 保留基类按分片集合规划读取的其他重载。
  using ErasureCode::minimum_to_decode;
  // 旧接口按分片号返回若干对起始子块下标和连续子块数。
  int minimum_to_decode(const std::set<int> &want_to_read,
			const std::set<int> &available,
			std::map<int, std::vector<std::pair<int, int>>> *minimum) override;

  // 保留基类其他解码入口，避免被下方重载隐藏。
  using ErasureCode::decode;
  // 输入按实际分片号索引，末参给出一片完整数据的字节数。
  int decode(const std::set<int> &want_to_read,
             const std::map<int, ceph::bufferlist> &chunks,
             std::map<int, ceph::bufferlist> *decoded, int chunk_size) override;

  // 旧接口在基类准备好的缓冲区内计算全部校验片。
  [[deprecated]]
  int encode_chunks(const std::set<int> &want_to_encode,
	            std::map<int, ceph::bufferlist> *encoded) override;

  // Stub for new encode chunks interface. Can be deleted once new EC is
  // supported for all plugins.
  // 新接口直接终止进程，调用方不能据部分写标志推断该入口可用。
  int encode_chunks(const shard_id_map<bufferptr> &in,
                          shard_id_map<bufferptr> &out) override
  {
    ceph_abort_msg("Not implemented for this plugin");
  }

  // 旧接口从输入键集识别缺片，在基类备好的输出中原地重建。
  [[deprecated]]
  int decode_chunks(const std::set<int> &want_to_read,
		    const std::map<int, ceph::bufferlist> &chunks,
		    std::map<int, ceph::bufferlist> *decoded) override;


  // Stub for new encode chunks interface. Can be deleted once new EC is
  // supported for all plugins.
  // 按分片标识映射传入的解码请求同样没有可执行实现。
  virtual int decode_chunks(const shard_id_set &want_to_read,
                          shard_id_map<bufferptr> &in,
                          shard_id_map<bufferptr> &out)
  {
    ceph_abort_msg("Not implemented for this plugin");
  }

  // 完成公共配置和两个标量码的初始化后才能用于读写。
  int init(ceph::ErasureCodeProfile &profile, std::ostream *ss) override;

  // 当前固定拒绝子块修复，调用方走普通整片读取与解码。
  int is_repair(const std::set<int> &want_to_read,
                const std::set<int> &available_chunks);

  // 计算至少命中一个目标位置的平面数，单个目标对应总数的 q 分之一。
  int get_repair_sub_chunk_count(const std::set<int> &want_to_read);

  // 校验外部参数并推导内部布局及两份子码配置。
  virtual int parse(ceph::ErasureCodeProfile &profile, std::ostream *ss);

private:
  // 保留的修复规划要求优先选同列助手，再补足 d 个实际分片。
  int minimum_to_repair(const std::set<int> &want_to_read,
                        const std::set<int> &available_chunks,
                        std::map<int, std::vector<std::pair<int, int>>> *minimum);

  // 将压缩排列的助手子块还原为一片完整数据。
  int repair(const std::set<int> &want_to_read,
             const std::map<int, ceph::bufferlist> &chunks,
             std::map<int, ceph::bufferlist> *recovered, int chunk_size);

  // 编码和整片重建共用此入口，传入的擦除集合可能被补到 m 项。
  int decode_layered(std::set<int>& erased_chunks, std::map<int, ceph::bufferlist>* chunks);

  // 按依赖顺序解开修复平面，把配对结果写回唯一丢失片。
  int repair_one_lost_chunk(std::map<int, ceph::bufferlist> &recovered_data, std::set<int> &aloof_nodes,
                            std::map<int, ceph::bufferlist> &helper_data, int repair_blocksize,
                            std::vector<std::pair<int,int>> &repair_sub_chunks_ind);

  // 按内部节点坐标追加修复区间，区间单位为子块。
  void get_repair_subchunks(const int &lost_node,
			    std::vector<std::pair<int, int>> &repair_sub_chunks_ind);

  // 从可用耦合数据准备一个平面的输入并解出该平面的擦除项。
  int decode_erasures(const std::set<int>& erased_chunks, int z,
                      std::map<int, ceph::bufferlist>* chunks, int sc_size);

  // 用平面内标量码将缺失的解耦值直接写入缓存切片。
  int decode_uncoupled(const std::set<int>& erasures, int z, int ss_size);

  // 为每个平面记录它选中的擦除节点数，决定处理先后。
  void set_planes_sequential_decoding_order(int* order, std::set<int>& erasures);

  // 配对中仅一端缺失时，结合另一端的耦合值恢复这一端。
  void recover_type1_erasure(std::map<int, ceph::bufferlist>* chunks, int x, int y, int z,
                             int* z_vec, int sc_size);

  // 用一对耦合值同时求出两端对应的解耦值。
  void get_uncoupled_from_coupled(std::map<int, ceph::bufferlist>* chunks, int x, int y, int z,
                                  int* z_vec, int sc_size);

  // 两端均缺失时，用已经解出的两个值同时回填耦合数据。
  void get_coupled_from_uncoupled(std::map<int, ceph::bufferlist>* chunks, int x, int y, int z,
                                  int* z_vec, int sc_size);

  // 将平面号展开为高位在前的 t 个 q 进制数字。
  void get_plane_vector(int z, int* z_vec);

  // 用包含擦除节点的列数限定平面处理轮数。
  int get_max_iscore(std::set<int>& erased_chunks);
};

#endif
