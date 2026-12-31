// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * Copyright (C) 2014 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#ifndef CEPH_ERASURE_CODE_H
#define CEPH_ERASURE_CODE_H

/*! @file ErasureCode.h
    @brief Base class for erasure code plugins implementors

 */

#include "ErasureCodeInterface.h"
 #include "include/ceph_assert.h"

namespace ceph {

// 为具体纠删码算法复用配置、分片准备和重建逻辑，实际校验运算交给插件。
class ErasureCode : public ErasureCodeInterface {
 public:
  // 分片缓冲区起始地址的对齐要求，单位为字节。
  static const unsigned SIMD_ALIGN;

  // 下标按原始数据片在前、校验片在后排列，值是对应的实际分片号。
  std::vector<shard_id_t> chunk_mapping;
  // 保存初始化成功时已补齐默认项的配置，供注册表核对。
  ErasureCodeProfile _profile;

  // for CRUSH rule
  // 未显式覆盖时从这个 CRUSH 根节点开始选取设备。
  std::string rule_root;
  // 指定分散 OSD 的故障域类型，默认按主机隔离。
  std::string rule_osd_failure_domain;
  // 规则继承的设备类别，空串表示不限定类别。
  std::string rule_device_class;
  // 每个故障域选取的 OSD 数，初始化默认写入零，大于一才走多设备分支。
  int rule_osds_per_failure_domain = -1;
  // 规则要求的故障域数，初值为负，配置缺省时改为零。
  int rule_num_osd_failure_domains = -1;

  // 通过接口释放派生实例时基类成员随对象一并销毁。
  ~ErasureCode() override {
  }

  // 读取通用放置参数并保存配置，算法参数由具体插件解析。
  int init(ceph::ErasureCodeProfile &profile, std::ostream *ss) override;

  // 返回实例持有的配置快照，引用的有效期受实例限制。
  const ErasureCodeProfile &get_profile() const override {
    return _profile;
  }

  // 保留接口提供的单区域便捷重载。
  using ErasureCodeInterface::create_rule;
  // 按区域数和域内设备数选择 CRUSH 建规则方式，成功返回规则编号。
  int create_rule(const std::string &name,
                  int num_zones,
                  const std::string &root,
                  const std::string &zone_failure_domain,
                  const std::string &osd_failure_domain,
                  const std::optional<std::string> &device_class,
                  CrushWrapper &crush,
                  std::ostream *ss) const override;

  // 校验数据片、校验片的数量下限及分片编号范围，错误写入调用方提供的流。
  int sanity_check_k_m(int k, int m, std::ostream *ss);

  // 从总片数扣除数据片，余下均计入编码冗余。
  unsigned int get_coding_chunk_count() const override {
    return get_chunk_count() - get_data_chunk_count();
  }

  // 标量编码默认每片只有一个子块，细分布局可覆盖此值。
  virtual int get_sub_chunk_count() override {
    return 1;
  }

  // 兼容整数片号的选片入口，派生算法可以改变恢复所需的片集合。
  [[deprecated]]
  virtual int _minimum_to_decode(const std::set<int> &want_to_read,
                                 const std::set<int> &available_chunks,
                                 std::set<int> *minimum);

  // 默认优先直接读齐目标，否则选取可用于重建的前 k 片。
  virtual int _minimum_to_decode(const shard_id_set &want_to_read,
                                 const shard_id_set &available_chunks,
                                 shard_id_set *minimum);

  // 兼容路径把选中的片号展开为子块起点与数量列表。
  [[deprecated]]
  int minimum_to_decode(const std::set<int> &want_to_read,
                        const std::set<int> &available,
                        std::map<int,
                                 std::vector<std::pair<int,
                                                       int>>> *minimum) override;

  // 将实际需要读取的分片号写入调用者准备的空集合。
  int minimum_to_decode(const shard_id_set &want_to_read,
                        const shard_id_set &available,
                        shard_id_set &minimum_set) override;

  // 旧接口接受整数片号和代价，基类只取其中可用的片号。
  [[deprecated]]
  int minimum_to_decode_with_cost(const std::set<int> &want_to_read,
                                  const std::map<int, int> &available,
                                  std::set<int> *minimum) override;

  // 需要按代价择优的插件应重写此方法，基类按普通选片规则处理。
  int minimum_to_decode_with_cost(const shard_id_set &want_to_read,
                                  const mini_flat_map<shard_id_t, int> &available,
                                  shard_id_set *minimum) override;

  // 将连续逻辑输入切成等长数据片并为校验片准备可写空间。
  int encode_prepare(const bufferlist &raw,
                     mini_flat_map<shard_id_t, bufferlist> &encoded) const;

  // 为使用整数键的旧算法准备同样的对齐布局。
  [[deprecated]]
  int encode_prepare(const bufferlist &raw,
                     std::map<int, bufferlist> &encoded) const;

  // 输出表必须非空指针且初始无条目，编码后按请求保留分片。
  int encode(const shard_id_set &want_to_encode,
             const bufferlist &in,
             mini_flat_map<shard_id_t, bufferlist> *encoded) override;

  // 兼容路径在同一张整数键表中准备数据和写入校验结果。
  [[deprecated]]
  int encode(const std::set<int> &want_to_encode,
             const bufferlist &in,
             std::map<int, bufferlist> *encoded) override;

  // 将兼容解码请求交给可覆盖的整数键重建逻辑。
  [[deprecated]]
  int decode(const std::set<int> &want_to_read,
             const std::map<int, bufferlist> &chunks,
             std::map<int, bufferlist> *decoded,
             int chunk_size) override;

  // 基类按已有分片长度分配重建空间，要求输出表初始为空。
  int decode(const shard_id_set &want_to_read,
             const mini_flat_map<shard_id_t, bufferlist> &chunks,
             mini_flat_map<shard_id_t, bufferlist> *decoded, int chunk_size) override;

  // 旧算法可重写整片解码，直接命中时基类仅引用所需数据。
  [[deprecated]]
  virtual int _decode(const std::set<int> &want_to_read,
                      const std::map<int, bufferlist> &chunks,
                      std::map<int, bufferlist> *decoded);

  // 为缺片准备独立输出缓冲区，实际恢复运算由插件承担。
  virtual int _decode(const shard_id_set &want_to_read,
                      const mini_flat_map<shard_id_t, bufferlist> &chunks,
                      mini_flat_map<shard_id_t, bufferlist> *decoded);

  // 返回按编码顺序索引的分片号表，空表表示沿用原编号。
  const std::vector<shard_id_t> &get_chunk_mapping() const override;

  // 按配置中数据标记和其余位置建立映射，结果追加到成员向量。
  int to_mapping(const ErasureCodeProfile &profile, std::ostream *ss);

  // 按十进制读整数，转换失败时输出默认值并报告参数错误。
  static int to_int(const std::string &name,
                    ErasureCodeProfile &profile,
                    int *value,
                    const std::string &default_value,
                    std::ostream *ss);

  // 缺项先填默认串，只有小写 yes 和 true 会得到真值。
  static int to_bool(const std::string &name,
                     ErasureCodeProfile &profile,
                     bool *value,
                     const std::string &default_value,
                     std::ostream *ss);

  // 将缺失或空的字符串配置补全后同时写入目标字段。
  static int to_string(const std::string &name,
                       ErasureCodeProfile &profile,
                       std::string *value,
                       const std::string &default_value,
                       std::ostream *ss);

  // 只把请求集合内的数据片按原始顺序追加到结果中。
  [[deprecated]]
  int decode_concat(const std::set<int> &want_to_read,
                    const std::map<int, bufferlist> &chunks,
                    bufferlist *decoded) override;
  // 构造全部数据片的请求，用于拼回完整的带填充数据。
  [[deprecated]]
  int decode_concat(const std::map<int, bufferlist> &chunks,
                    bufferlist *decoded) override;

  // 只有实现差量计算的插件才能使用此入口，基类被调用会直接终止进程。
  void encode_delta(const bufferptr &old_data,
                    const bufferptr &new_data,
                    bufferptr *delta_maybe_in_place) override {
    ceph_abort("Not yet supported by this plugin");
  }

  // 更新校验片前须确认插件支持差量，基类没有回退实现。
  void apply_delta(const shard_id_map< bufferptr> &in,
                   shard_id_map< bufferptr> &out) override {
    ceph_abort("Not yet supported by this plugin");
  }

 protected:
  // 供派生插件在解析自身参数时调用，基类只读取分片映射。
  int parse(const ErasureCodeProfile &profile, std::ostream *ss);

 private:
  // 兼容旧整数下标，超出映射长度时保留原编号。
  [[deprecated]]
  unsigned int chunk_index(unsigned int i) const;
  // 将原始编码序号转换为实际分片号，未配置重排时同号返回。
  shard_id_t chunk_index(raw_shard_id_t i) const;
};
}

#endif
