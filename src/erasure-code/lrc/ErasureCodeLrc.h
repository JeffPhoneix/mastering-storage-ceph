// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#ifndef CEPH_ERASURE_CODE_LRC_H
#define CEPH_ERASURE_CODE_LRC_H

#include "include/err.h"
#include "json_spirit/json_spirit.h"
#include "erasure-code/ErasureCode.h"

// 层描述与规则解析使用超出常规错误号范围的负值，便于区分配置失败的原因。
#define ERROR_LRC_ARRAY			-(MAX_ERRNO + 1)
#define ERROR_LRC_OBJECT		-(MAX_ERRNO + 2)
#define ERROR_LRC_INT			-(MAX_ERRNO + 3)
#define ERROR_LRC_STR			-(MAX_ERRNO + 4)
#define ERROR_LRC_PLUGIN		-(MAX_ERRNO + 5)
#define ERROR_LRC_DESCRIPTION		-(MAX_ERRNO + 6)
#define ERROR_LRC_PARSE_JSON		-(MAX_ERRNO + 7)
#define ERROR_LRC_MAPPING		-(MAX_ERRNO + 8)
#define ERROR_LRC_MAPPING_SIZE		-(MAX_ERRNO + 9)
#define ERROR_LRC_FIRST_MAPPING		-(MAX_ERRNO + 10)
#define ERROR_LRC_COUNT_CONSTRAINT	-(MAX_ERRNO + 11)
#define ERROR_LRC_CONFIG_OPTIONS	-(MAX_ERRNO + 12)
#define ERROR_LRC_LAYERS_COUNT		-(MAX_ERRNO + 13)
#define ERROR_LRC_RULE_OP		-(MAX_ERRNO + 14)
#define ERROR_LRC_RULE_TYPE		-(MAX_ERRNO + 15)
#define ERROR_LRC_RULE_N		-(MAX_ERRNO + 16)
#define ERROR_LRC_ALL_OR_NOTHING	-(MAX_ERRNO + 17)
#define ERROR_LRC_GENERATED		-(MAX_ERRNO + 18)
#define ERROR_LRC_K_M_MODULO		-(MAX_ERRNO + 19)
#define ERROR_LRC_K_MODULO		-(MAX_ERRNO + 20)
#define ERROR_LRC_M_MODULO		-(MAX_ERRNO + 21)

// 将同一条带的分片组织成多个编码层，按层组合子插件的编码与修复能力。
class ErasureCodeLrc final : public ceph::ErasureCode {
public:
  // 简写参数缺省时使用字符串形式的负一，转换后据此判断是否需要展开。
  static const std::string DEFAULT_KML;

  // 每层用全局分片位置描述参与者，调用子插件时再换成层内连续编号。
  struct Layer {
    // 先保存布局串，等各层参数读完再建立索引。
    explicit Layer(const std::string &_chunks_map) : chunks_map(_chunks_map) { }
    // 持有按本层配置创建的子插件接口，提供校验能力和编解码操作。
    ceph::ErasureCodeInterfaceRef erasure_code;
    // 按出现顺序记录本层输入位置，可能包含全局层生成的校验片。
    std::vector<int> data;
    // 记录小写 c 对应的全局位置，作为本层校验片。
    std::vector<int> coding;
    // 层内编号以数据片在前、校验片在后，按此表反查全局位置。
    std::vector<int> chunks;
    // 分片编号接口用此集合求交集，判断本层涉及哪些缺片。
    shard_id_set chunks_as_shard_set;
    // 旧整数接口使用相同成员集合，顺序由集合自身维护。
    std::set<int> chunks_as_set;
    // 每个字符占一个全局位置，只有 D 和 c 参与本层运算。
    std::string chunks_map;
    // 保存本层独立的插件参数，未指定的片数由布局推导。
    ceph::ErasureCodeProfile profile;
  };
  // 配置顺序决定编码顺序，修复时从末层向首层尝试。
  std::vector<Layer> layers;
  // 从外层工厂继承的子插件查找目录。
  std::string directory;
  // 全局映射的字符数，含原始数据、全局校验和局部校验位置。
  unsigned int chunk_count;
  // 仅统计全局映射中的 D，局部层复用的输入不重复计数。
  unsigned int data_chunk_count;
  // 创建规则时查找的 CRUSH 起始节点名。
  std::string rule_root;
  // 非空时从根节点对应的设备类子树开始选取。
  std::string rule_device_class;
  // 一步选择描述保存配置中的名称，创建规则时才解析为 CRUSH 编号。
  struct Step {
    // 按操作、目标类型和数量保存一步，供后续按序写入规则。
    Step(const std::string &_op, const std::string &_type, int _n) :
      op(_op),
      type(_type),
      n(_n) {}
    // 只有 chooseleaf 会在选定故障域后继续选到叶设备。
    std::string op;
    // 目标桶类型名，例如机架或主机。
    std::string type;
    // 传给 CRUSH 的选择数量，零表示按所需结果数选择。
    int n;
  };
  // 仅保存选择步骤，重试设置、起点和输出由建规则时补齐。
  std::vector<Step> rule_steps;

  // 创建时尚未读取布局，两个分片计数都从零开始。
  explicit ErasureCodeLrc(const std::string &dir)
    : directory(dir),
      chunk_count(0), data_chunk_count(0), rule_root("default")
  {
    // 未指定其他选择步骤时，默认按主机隔离分片。
    rule_steps.push_back(Step("chooseleaf", "host", 0));
  }

  // 各层随容器析构，子插件引用由成员自动释放。
  ~ErasureCodeLrc() override {}

  // 旧接口返回所需整数位置中当前不可用的部分。
  [[deprecated]]
  std::set<int> get_erasures(const std::set<int> &need,
			const std::set<int> &available) const;

  // 按分片编号求目标与可用集合的差集。
  shard_id_set get_erasures(const shard_id_set &need,
			const shard_id_set &available) const;

  // 旧接口按整数位置推演读取集合，失败时不可使用部分结果。
  [[deprecated]]
  int _minimum_to_decode(const std::set<int> &want_to_read,
			 const std::set<int> &available,
			 std::set<int> *minimum) override;
  // 为后端选出可供解码的读取集合，必要时扩大到全部可用片。
  int _minimum_to_decode(const shard_id_set &want_to_read,
			 const shard_id_set &available,
			 shard_id_set *minimum) override;

  // 多区域请求会被拒绝，其余请求沿用实例配置的放置参数。
  int create_rule(const std::string &name,
                  int num_zones,
                  const std::string &root,
                  const std::string &zone_failure_domain,
                  const std::string &osd_failure_domain,
                  const std::optional<std::string> &device_class,
                  CrushWrapper &crush,
                  std::ostream *ss) const override;
  // 在给定 CRUSH 图中添加规则，成功返回规则编号，出错返回负值。
  int create_rule(const std::string &name,
                  CrushWrapper &crush,
                  std::ostream *ss) const override;

  // 声明实验性优化和分片读写能力，实际后端由池的优化开关选择。
  uint64_t get_supported_optimizations() const override {
    return FLAG_EC_PLUGIN_OPTIMIZED_EXPERIMENTAL |
      FLAG_EC_PLUGIN_PARTIAL_READ_OPTIMIZATION |
      FLAG_EC_PLUGIN_PARTIAL_WRITE_OPTIMIZATION |
      FLAG_EC_PLUGIN_ZERO_INPUT_ZERO_OUTPUT_OPTIMIZATION |
      FLAG_EC_PLUGIN_DIRECT_READS;
  }

  // 返回每个条带占用的全部分片位置数。
  unsigned int get_chunk_count() const override {
    return chunk_count;
  }

  // 返回承载原始条带数据的分片数。
  unsigned int get_data_chunk_count() const override {
    return data_chunk_count;
  }

  // 根据条带字节宽度向首层查询单片字节数。
  unsigned int get_chunk_size(unsigned int stripe_width) const override;

  // 由首层给出部分写入时更新校验片的最小字节数。
  size_t get_minimum_granularity() override;

  // 旧接口在同一张缓冲表中读取数据并写入校验内容。
  [[deprecated]]
  int encode_chunks(const std::set<int> &want_to_encode,
                  std::map<int, ceph::buffer::list> *encoded) override;
  // 按全局位置接收输入和输出缓冲区，子插件按层内编号写入。
  int encode_chunks(const shard_id_map<bufferptr> &in,
                    shard_id_map<bufferptr> &out);
  // 旧接口从已有块出发，逐层更新调用者准备的解码表。
  [[deprecated]]
  int decode_chunks(const std::set<int> &want_to_read,
		    const std::map<int, ceph::buffer::list> &chunks,
		    std::map<int, ceph::buffer::list> *decoded) override;
  // 用输入片和已恢复片填充输出缓冲区，目标集合决定何时提前结束。
  int decode_chunks(const shard_id_set &want_to_read,
                    shard_id_map<bufferptr> &in,
                    shard_id_map<bufferptr> &out) override;

  // 将配置展开为可执行的层和放置步骤，并保留对外可见的配置。
  int init(ceph::ErasureCodeProfile &profile, std::ostream *ss) override;

  // 解析全局编号映射及本实例的 CRUSH 参数。
  virtual int parse(ceph::ErasureCodeProfile &profile, std::ostream *ss);

  // 三项简写全部给出时生成布局，全部缺省时保留显式描述。
  int parse_kml(ceph::ErasureCodeProfile &profile, std::ostream *ss);

  // 读取根、设备类及可选的自定义选择步骤。
  int parse_rule(ceph::ErasureCodeProfile &profile, std::ostream *ss);

  // 按数组位置读取一个选择步骤并追加到当前规则。
  int parse_rule_step(const std::string &description_string,
		      json_spirit::mArray description,
		      std::ostream *ss);

  // 提取层描述的顶层数组，元素结构交给下一阶段检查。
  int layers_description(const ceph::ErasureCodeProfile &profile,
			 json_spirit::mArray *description,
			 std::ostream *ss) const;
  // 将每个子数组的布局和可选参数转成层记录。
  int layers_parse(const std::string &description_string,
		   json_spirit::mArray description,
		   std::ostream *ss);
  // 为每层建立编号转换表并通过注册表创建子插件。
  int layers_init(std::ostream *ss);
  // 检查至少存在一层且每层布局与全局映射等宽。
  int layers_sanity_checks(const std::string &description_string,
			   std::ostream *ss) const;
};
// 在编译期确认所有纯虚接口均已实现，工厂可以实例化此类。
static_assert(!std::is_abstract<ErasureCodeLrc>());

#endif
