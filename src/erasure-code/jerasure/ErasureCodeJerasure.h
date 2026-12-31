// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * Copyright (C) 2013, 2014 Cloudwatt <libre.licensing@cloudwatt.com>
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

#ifndef CEPH_ERASURE_CODE_JERASURE_H
#define CEPH_ERASURE_CODE_JERASURE_H

#include <string_view>

#include "common/ceph_mutex.h"
#include "erasure-code/ErasureCode.h"

using namespace std::literals;

// 统一把 Ceph 分片缓冲区转换成 Jerasure 地址数组，具体算法负责建表和计算。
class ErasureCodeJerasure : public ceph::ErasureCode {
public:
  // 条带中的数据片数，也是校验片在算法编号空间中的起点。
  int k;
  // 配置缺少 k 时使用的文本值，由具体算法设置。
  std::string DEFAULT_K;
  // 每条带额外生成的校验片数。
  int m;
  // 校验片数的缺省文本，双校验变体还用它检查显式配置。
  std::string DEFAULT_M;
  // 算法字宽，以位计，位矩阵调度中也表示一组的包数。
  int w;
  // 字宽缺省值随所选矩阵构造方法变化。
  std::string DEFAULT_W;
  // 借用构造时传入的算法名字面量，用于能力判断和配置回填。
  const char *technique;
  // 此同名成员与基类的规则根分开，基类初始化写入自己的成员。
  std::string rule_root;
  // 本模块未用此字段参与分片选择，故障域配置由基类处理。
  std::string rule_failure_domain;
  // 为真时先把条带分到各数据片再补齐，否则先补齐整个条带。
  bool per_chunk_alignment;
  // 对外公布的插件能力位，实际读写后端另由池配置选择。
  uint64_t flags;

  // 先建立通用缺省值，实际片数和字宽要等配置解析后才能使用。
  explicit ErasureCodeJerasure(const char *_technique)
      : k(0),
        DEFAULT_K("2"),
        m(0),
        DEFAULT_M("1"),
        w(0),
        DEFAULT_W("8"),
        technique(_technique),
        per_chunk_alignment(false) {
    // 各变体都声明部分读写、全零映射、校验差量和直接读能力。
    flags = FLAG_EC_PLUGIN_PARTIAL_READ_OPTIMIZATION |
      FLAG_EC_PLUGIN_PARTIAL_WRITE_OPTIMIZATION |
      FLAG_EC_PLUGIN_ZERO_INPUT_ZERO_OUTPUT_OPTIMIZATION |
      FLAG_EC_PLUGIN_PARITY_DELTA_OPTIMIZATION |
      FLAG_EC_PLUGIN_DIRECT_READS;

    // 仅范德蒙德变体在这里声明支持优化后端。
    if (technique == "reed_sol_van"sv) {
      flags |= FLAG_EC_PLUGIN_OPTIMIZED_SUPPORTED;
    // 其余变体除原始 Cauchy 外另标记可对校验和做编解码。
    } else if (technique != "cauchy_orig"sv) {
      flags |= FLAG_EC_PLUGIN_CRC_ENCODE_DECODE_SUPPORT;
    }
  }

  // 公共层只借用算法名，各算法自行释放建表资源。
  ~ErasureCodeJerasure() override {}

  // 返回构造时按算法名确定的能力组合，供上层判断能否启用优化。
  uint64_t get_supported_optimizations() const override {
    return flags;
  }

  // 返回完整条带的分片总数，包含校验位置。
  unsigned int get_chunk_count() const override {
    return k + m;
  }

  // 返回承载原始数据的分片数，基类据此判断缺片时的最少输入数。
  unsigned int get_data_chunk_count() const override {
    return k;
  }

  // 从条带逻辑字节数计算补齐后单片的字节数。
  unsigned int get_chunk_size(unsigned int stripe_width) const override;

  // 兼容入口要求全部地址已准备好，结果筛选由外层完成。
  [[deprecated]]
  int encode_chunks(const std::set<int> &want_to_encode,
        std::map<int, ceph::buffer::list> *encoded) override;
  // 按分片号读取等长数据切片，校验结果写入预留的输出。
  int encode_chunks(const shard_id_map<bufferptr> &in,
                    shard_id_map<bufferptr> &out) override;

  // 兼容入口用已有分片键集判缺，写入基类准备的完整缓冲区集合。
  [[deprecated]]
  int decode_chunks(const std::set<int> &want_to_read,
		    const std::map<int, ceph::buffer::list> &chunks,
		    std::map<int, ceph::buffer::list> *decoded) override;
  // 输入提供可用片，输出指定要保留的重建地址，返回底层解码状态。
  int decode_chunks(const shard_id_set &want_to_read,
                    shard_id_map<bufferptr> &in,
                    shard_id_map<bufferptr> &out) override;

  // 计算等长新旧区间的异或值，调用方可以复用旧区间存放差量。
  void encode_delta(const ceph::bufferptr &old_data,
                    const ceph::bufferptr &new_data,
                    ceph::bufferptr *delta_maybe_in_place);

  // 将输入差量叠加到输出中的旧校验片，调用前需保留旧校验内容。
  void apply_delta(const shard_id_map<ceph::bufferptr> &in,
                   shard_id_map<ceph::bufferptr> &out) = 0;

  // 校验并补全配置，完成算法准备和基类初始化后才可用于读写。
  int init(ceph::ErasureCodeProfile &profile, std::ostream *ss) override;

  // 数据和校验分别从下标零开始，长度按单片字节数传递。
  virtual void jerasure_encode(char **data,
                               char **coding,
                               int blocksize) = 0;
  // 缺片数组按统一编号列出并以负一结束，结果在对应地址原位生成。
  virtual int jerasure_decode(int *erasures,
                               char **data,
                               char **coding,
                               int blocksize) = 0;
  // 返回当前模式下单片或整条带的对齐字节数。
  virtual unsigned get_alignment() const = 0;
  // 参数校验通过后构造本实例持有的编码矩阵或调度表。
  virtual void prepare() = 0;
  // 在内置表中查找素数，供不同变体检查字宽。
  static bool is_prime(int value);

  // 按校验行、数据列定位系数，将输入差量乘加到指定校验片。
  void matrix_apply_delta(const shard_id_map<bufferptr> &in,
                          shard_id_map<bufferptr> &out,
                          int k, int w, int *matrix);

  // 按每组 w 个包遍历等长区间，使用简单表逐片更新。
  void schedule_apply_delta(const shard_id_map<bufferptr> &in,
                            shard_id_map<bufferptr> &out,
                            int k, int w, int packetsize,
                            int ** simple_schedule);

  // 在当前包组中只执行源片 s 到目标片 d 的异或操作。
  void do_scheduled_ops(char **ptrs, int **operations, int packetsize, int s, int d);

protected:
  // 解析共用布局后由派生类补充约束，错误描述写入调用方的流。
  virtual int parse(ceph::ErasureCodeProfile &profile, std::ostream *ss);

  // The Jerasure library has thread safety issues in functions
  // like cauchy_good_general_coding_matrix() which use global variables
  // without proper synchronization. This mutex serializes all prepare()
  // calls to prevent race conditions during initialization.
  // 注册表锁在创建实例前已经释放，所有变体通过此静态锁互斥建表。
  static ceph::mutex jerasure_init_mutex;
};
// 默认的范德蒙德编码器，整片计算、恢复和差量更新共享一张矩阵。
class ErasureCodeJerasureReedSolomonVandermonde : public ErasureCodeJerasure {
public:
  // 实例拥有的校验系数，按 m 行 k 列存放。
  int *matrix;

  // 未配置时采用七个数据片、三个校验片和八位字宽。
  ErasureCodeJerasureReedSolomonVandermonde() :
    ErasureCodeJerasure("reed_sol_van"),
    matrix(0)
  {
    DEFAULT_K = "7";
    DEFAULT_M = "3";
    DEFAULT_W = "8";
  }
  // 初始化提前失败时矩阵仍为空，只释放已生成的表。
  ~ErasureCodeJerasureReedSolomonVandermonde() override {
    if (matrix)
      free(matrix);
  }

  // 用全部数据片计算矩阵各行对应的校验。
  void jerasure_encode(char **data,
                               char **coding,
                               int blocksize) override;
  // 依据同一矩阵和缺片编号恢复丢失区间。
  int jerasure_decode(int *erasures,
                               char **data,
                               char **coding,
                               int blocksize) override;
  // 将变更列对每个目标行的贡献并入旧校验。
  void apply_delta(const shard_id_map<ceph::bufferptr> &in,
                   shard_id_map<ceph::bufferptr> &out) override;
  // 按逐片开关给出相应范围的对齐字节数。
  unsigned get_alignment() const override;
  // 对外报告校验局部更新的最小粒度为一字节。
  size_t get_minimum_granularity() override
  {
    return 1;
  }
  // 持共享锁创建范德蒙德系数表。
  void prepare() override;
private:
  // 只接受可做区间乘法的字宽，同时解析逐片对齐开关。
  int parse(ceph::ErasureCodeProfile& profile, std::ostream *ss) override;
};

// RAID6 用专门的双校验编码器，全量恢复仍走矩阵接口。
class ErasureCodeJerasureReedSolomonRAID6 : public ErasureCodeJerasure {
public:
  // 持有与专用编码规则配套的两行系数，供解码和差量写使用。
  int *matrix;

  // 默认七个数据片，校验片数固定为二。
  ErasureCodeJerasureReedSolomonRAID6() :
    ErasureCodeJerasure("reed_sol_r6_op"),
    matrix(0)
  {
    DEFAULT_K = "7";
    DEFAULT_M = "2";
    DEFAULT_W = "8";
  }
  // 工厂创建中途失败时也可安全销毁未建表的实例。
  ~ErasureCodeJerasureReedSolomonRAID6() override {
    if (matrix)
      free(matrix);
  }

  // 按 RAID6 固定布局生成两个校验区间。
  void jerasure_encode(char **data,
                               char **coding,
                               int blocksize) override;
  // 以双校验矩阵恢复缺片并返回库的状态。
  int jerasure_decode(int *erasures,
                               char **data,
                               char **coding,
                               int blocksize) override;
  // 按两行系数把差量加入请求更新的校验区间。
  void apply_delta(const shard_id_map<ceph::bufferptr> &in,
                   shard_id_map<ceph::bufferptr> &out) override;
  // 给出矩阵运算需要的对齐量，默认覆盖整条带。
  unsigned get_alignment() const override;
  // 局部更新最小字节数与整条带的对齐量分别报告。
  size_t get_minimum_granularity() override
  {
    return 1;
  }
  // 建立修复和校验增量写所需的双行矩阵。
  void prepare() override;
private:
  // 在通用检查之外约束校验片数和有限域字宽。
  int parse(ceph::ErasureCodeProfile& profile, std::ostream *ss) override;
};

// 位矩阵调度默认每包 2048 字节，配置解析器接收文本形式。
#define DEFAULT_PACKETSIZE "2048"

// 两种 Cauchy 变体共享包调度，只在初始系数选择上不同。
class ErasureCodeJerasureCauchy : public ErasureCodeJerasure {
public:
  // 保留展开后的位矩阵，用于按实际缺片组合生成恢复步骤。
  int *bitmatrix;
  // 整片编码复用的优化操作表。
  int **schedule;
  // 差量写按源片筛选的直接操作表。
  int **simple_schedule;
  // 单个包的字节数，组内地址偏移按此换算。
  int packetsize;

  // 初始化为空表，具体变体传入算法名并沿用七加三布局。
  explicit ErasureCodeJerasureCauchy(const char *technique) :
    ErasureCodeJerasure(technique),
    bitmatrix(0),
    schedule(0),
    simple_schedule(0),
    packetsize(0)
  {
    DEFAULT_K = "7";
    DEFAULT_M = "3";
    DEFAULT_W = "8";
  }
  // 归还位矩阵及两套独立的调度表。
  ~ErasureCodeJerasureCauchy() override;

  // 按优化调度对每个完整包组生成校验。
  void jerasure_encode(char **data,
                               char **coding,
                               int blocksize) override;
  // 用位矩阵按需生成当前缺片组合的解码调度。
  int jerasure_decode(int *erasures,
                               char **data,
                               char **coding,
                               int blocksize) override;
  // 用直接操作表把数据包变化叠加到旧校验包。
  void apply_delta(const shard_id_map<ceph::bufferptr> &in,
                   shard_id_map<ceph::bufferptr> &out) override;
  // 综合包组长度、向量宽度和逐片开关计算对齐量。
  unsigned get_alignment() const override;
  // 局部更新必须覆盖一整组包，返回该组的字节数。
  size_t get_minimum_granularity() override
  {
    return w * packetsize;
  }
  // 派生类持锁传入临时系数表，转换结束后可释放原表。
  void prepare_schedule(int *matrix);
private:
  // 在通用布局之外读取包长和逐片对齐配置。
  int parse(ceph::ErasureCodeProfile& profile, std::ostream *ss) override;
};

// 原始 Cauchy 变体使用库的原始系数生成规则。
class ErasureCodeJerasureCauchyOrig : public ErasureCodeJerasureCauchy {
public:
  // 固定配置中回填的名称，并据此选择能力位。
  ErasureCodeJerasureCauchyOrig() :
    ErasureCodeJerasureCauchy("cauchy_orig")
  {}

  // 将原始矩阵展开为共享实现需要的位矩阵和操作表。
  void prepare() override;
};

// 改良 Cauchy 变体使用另一套系数选择方法。
class ErasureCodeJerasureCauchyGood : public ErasureCodeJerasureCauchy {
public:
  // 用独立名称区分原始变体，确保重新打开时选择同一算法。
  ErasureCodeJerasureCauchyGood() :
    ErasureCodeJerasureCauchy("cauchy_good")
  {}

  // 串行生成改良系数并转换成执行表。
  void prepare() override;
};

// Liberation 系列直接构造位矩阵，共享包运算和参数检查。
class ErasureCodeJerasureLiberation : public ErasureCodeJerasure {
public:
  // 当前变体生成的位矩阵，缺片组合变化时可重新推导解码步骤。
  int *bitmatrix;
  // 全量编码用的优化包调度。
  int **schedule;
  // 按源片和目标片选择差量操作的简单调度。
  int **simple_schedule;
  // 每包字节数，决定包组跨度和局部更新粒度。
  int packetsize;

  // 默认使用七位字宽和双校验，派生变体可改动算法名及缺省值。
  explicit ErasureCodeJerasureLiberation(const char *technique = "liberation") :
    ErasureCodeJerasure(technique),
    bitmatrix(0),
    schedule(0),
    simple_schedule(0),
    packetsize(0)
  {
    DEFAULT_K = "2";
    DEFAULT_M = "2";
    DEFAULT_W = "7";
  }
  // 统一清理各变体建好的位矩阵与调度表。
  ~ErasureCodeJerasureLiberation() override;

  // 执行具体变体准备的优化编码操作。
  void jerasure_encode(char **data,
                               char **coding,
                               int blocksize) override;
  // 根据位矩阵和本次缺片清单恢复各片。
  int jerasure_decode(int *erasures,
                               char **data,
                               char **coding,
                               int blocksize) override;
  // 按简单调度把输入变化并入已有校验包。
  void apply_delta(const shard_id_map<ceph::bufferptr> &in,
                   shard_id_map<ceph::bufferptr> &out) override;
  // 以整条带为范围计算包调度的对齐量。
  unsigned get_alignment() const override;
  // 一组 w 个包是局部校验更新的最小字节范围。
  size_t get_minimum_granularity() override
  {
    return w * packetsize;
  }
  // 要求数据片数不超过字宽。
  virtual bool check_k(std::ostream *ss) const;
  // 默认检查字宽本身的素性，允许派生类替换条件。
  virtual bool check_w(std::ostream *ss) const;
  // 单独检查包长非零，供无需倍数检查的变体复用。
  virtual bool check_packetsize_set(std::ostream *ss) const;
  // 要求包长是整数存储宽度的倍数。
  virtual bool check_packetsize(std::ostream *ss) const;
  // 回填数据片数、字宽和包长，调用方仍需报告原校验错误。
  virtual int revert_to_default(ceph::ErasureCodeProfile& profile,
				std::ostream *ss);
  // 为默认变体构造位矩阵和全量、增量操作表。
  void prepare() override;
private:
  // 汇总通用布局和本系列约束，额外检查失败时回填默认值。
  int parse(ceph::ErasureCodeProfile& profile, std::ostream *ss) override;
};

// BlaumRoth 复用父类的包处理，替换字宽规则和位矩阵生成方法。
class ErasureCodeJerasureBlaumRoth : public ErasureCodeJerasureLiberation {
public:
  // 默认字宽六使加一后的值为素数。
  ErasureCodeJerasureBlaumRoth() :
    ErasureCodeJerasureLiberation("blaum_roth")
  {
    DEFAULT_W = "6"; //The recommended default value of w when using blaum-roth is 6, see Jerasure documentation for more details.
  }

  // 保留旧版字宽七，其他值检查加一后的素性及下限。
  bool check_w(std::ostream *ss) const override;
  // 生成 BlaumRoth 位矩阵和两种调度表。
  void prepare() override;
};

// Liber8tion 通过独立解析器限定八位字宽和双校验。
class ErasureCodeJerasureLiber8tion : public ErasureCodeJerasureLiberation {
public:
  // 设置固定布局所需的缺省参数，供校验和回填使用。
  ErasureCodeJerasureLiber8tion() :
    ErasureCodeJerasureLiberation("liber8tion")
  {
    DEFAULT_K = "2";
    DEFAULT_M = "2";
    DEFAULT_W = "8";
  }

  // 只需传入数据片数即可生成该变体的位矩阵。
  void prepare() override;
private:
  // 跳过父类的素数要求，另查固定参数、数据片上限和非零包长。
  int parse(ceph::ErasureCodeProfile& profile, std::ostream *ss) override;
};

#endif
