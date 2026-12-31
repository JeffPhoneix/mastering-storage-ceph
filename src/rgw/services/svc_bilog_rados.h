// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */


#pragma once

#include <map>
#include <optional>
#include <string>
#include <string_view>

#include "include/neorados/RADOS.hpp"
#include "include/rados/librados_fwd.hpp"
#include "driver/rados/rgw_service.h"
#include "rgw_bucket_layout.h"

// 桶日志服务按调用方指定的日志代操作，重分片后仍可访问旧代。
class RGWSI_BILog_RADOS : public RGWServiceInstance
{
protected:
  // 初始化时才取得客户端，派生后端和外部写入路径都要用它。
  std::optional<neorados::RADOS> rados_neo;

public:

  // 构造阶段仅绑定服务上下文，连接由服务装配阶段提供。
  explicit RGWSI_BILog_RADOS(CephContext *cct) : RGWServiceInstance(cct) {}
  // 允许通过统一接口析构具体后端。
  virtual ~RGWSI_BILog_RADOS() = default;

  // 调用前必须完成初始化，返回的引用依附于服务实例。
  neorados::RADOS& get_rados_neo() { return *rados_neo; }

  // 注入借用的索引服务和按值传入的异步客户端。
  virtual void init(RGWSI_BucketIndex_RADOS *bi_rados_svc,
                    neorados::RADOS rados_neo) = 0;

  // 请求在指定分片写入恢复同步标记，负分片号选择整代。
  virtual int log_start(const DoutPrefixProvider *dpp, optional_yield y,
                        const RGWBucketInfo& bucket_info,
                        const rgw::bucket_log_layout_generation& log_layout,
                        int shard_id) = 0;
  // 发布停止同步标记，返回时远端可能还没读到该记录。
  virtual int log_stop(const DoutPrefixProvider *dpp, optional_yield y,
                       const RGWBucketInfo& bucket_info,
                       const rgw::bucket_log_layout_generation& log_layout,
                       int shard_id) = 0;
  // 索引内裁剪排除起点并包含终点，缺少终点时删至日志末尾，FIFO 忽略起点并跳过无终点的片。
  virtual int log_trim(const DoutPrefixProvider *dpp, optional_yield y,
                       const RGWBucketInfo& bucket_info,
                       const rgw::bucket_log_layout_generation& log_layout,
                       int shard_id,
                       std::string_view start_marker,
                       std::string_view end_marker) = 0;
  // 从输入游标续读至多 max 条，回填格式取决于后端和分片选择，可能与末条标识不同。
  virtual int log_list(const DoutPrefixProvider *dpp, optional_yield y,
                       const RGWBucketInfo& bucket_info,
                       const rgw::bucket_log_layout_generation& log_layout,
                       int shard_id,
                       std::string& marker,
                       uint32_t max,
                       std::list<rgw_bi_log_entry>& result,
                       bool *truncated) = 0;
  // 按分片返回日志尾位置，不能据此推断对端已消费。
  virtual int get_log_status(const DoutPrefixProvider *dpp,
                             const RGWBucketInfo& bucket_info,
                             const rgw::bucket_log_layout_generation& log_layout,
                             int shard_id,
                             std::map<int, std::string> *markers,
                             optional_yield y) = 0;

  // async FIFO shard trim via AioCompletion.
  // 仅 FIFO 实现会提交异步请求，基类直接返回零且不触发完成通知。
  virtual int trim_shard(const DoutPrefixProvider* dpp,
                         const RGWBucketInfo& bucket_info,
                         const rgw::bucket_log_layout_generation& log_layout,
                         int shard_id,
                         std::string_view marker,
                         librados::AioCompletion* c) { return 0; }

  // 退役代清理由支持独立日志对象的后端实现，默认不做删除。
  virtual int remove_log_shards(const DoutPrefixProvider* dpp,
                                const RGWBucketInfo& bucket_info,
                                const rgw::bucket_log_layout_generation& log_layout,
                                librados::AioCompletion* c) { return 0; }
};

// In-index backend.
// 索引内日志与桶目录共用分片对象，通过对象类读写。
class RGWSI_BILog_RADOS_InIndex : public RGWSI_BILog_RADOS
{
  // 集中保存服务框架持有的依赖。
  struct Svc {
    // 由索引服务把日志代映射到实际池和对象名。
    RGWSI_BucketIndex_RADOS *bi{nullptr};
  } svc;

public:
  using RGWSI_BILog_RADOS::RGWSI_BILog_RADOS;

  // 绑定索引访问入口并保留客户端。
  void init(RGWSI_BucketIndex_RADOS *bi_rados_svc,
            neorados::RADOS rados_neo) override;

  // 让对象类同时写恢复记录并清除分片头的停止位。
  int log_start(const DoutPrefixProvider *dpp, optional_yield y,
                const RGWBucketInfo& bucket_info,
                const rgw::bucket_log_layout_generation& log_layout,
                int shard_id) override;
  // 在目标索引对象中记录停同步状态。
  int log_stop(const DoutPrefixProvider *dpp, optional_yield y,
               const RGWBucketInfo& bucket_info,
               const rgw::bucket_log_layout_generation& log_layout,
               int shard_id) override;
  // 反复提交同一区间，直到对象类报告无数据。
  int log_trim(const DoutPrefixProvider *dpp, optional_yield y,
               const RGWBucketInfo& bucket_info,
               const rgw::bucket_log_layout_generation& log_layout,
               int shard_id,
               std::string_view start_marker,
               std::string_view end_marker) override;
  // 轮流取各分片的下一条，合并成一个受总条数限制的页面。
  int log_list(const DoutPrefixProvider *dpp, optional_yield y,
               const RGWBucketInfo& bucket_info,
               const rgw::bucket_log_layout_generation& log_layout,
               int shard_id,
               std::string& marker,
               uint32_t max,
               std::list<rgw_bi_log_entry>& result,
               bool *truncated) override;
  // 读取分片目录头中的最大日志标记。
  int get_log_status(const DoutPrefixProvider *dpp,
                     const RGWBucketInfo& bucket_info,
                     const rgw::bucket_log_layout_generation& log_layout,
                     int shard_id,
                     std::map<int, std::string> *markers,
                     optional_yield y) override;
};

// FIFO (cls_fifo) backend.
// 独立队列存放在日志池，按桶实例、日志代和分片号寻址。
class RGWSI_BILog_RADOS_FIFO : public RGWSI_BILog_RADOS
{
  // 借用索引服务取得区域配置和集群连接。
  RGWSI_BucketIndex_RADOS *bi_{nullptr};
public:
  using RGWSI_BILog_RADOS::RGWSI_BILog_RADOS;

  // 准备普通池访问和异步队列访问所需的两种接口。
  void init(RGWSI_BucketIndex_RADOS *bi_rados_svc,
            neorados::RADOS rados_neo) override;

  // 向选中队列追加恢复控制记录。
  int log_start(const DoutPrefixProvider *dpp, optional_yield y,
                const RGWBucketInfo& bucket_info,
                const rgw::bucket_log_layout_generation& log_layout,
                int shard_id) override;
  // 逐队列追加停止记录，分片之间可能部分成功。
  int log_stop(const DoutPrefixProvider *dpp, optional_yield y,
               const RGWBucketInfo& bucket_info,
               const rgw::bucket_log_layout_generation& log_layout,
               int shard_id) override;
  // 按各队列的结束位置回收前缀，缺少终点的分片跳过。
  int log_trim(const DoutPrefixProvider *dpp, optional_yield y,
               const RGWBucketInfo& bucket_info,
               const rgw::bucket_log_layout_generation& log_layout,
               int shard_id,
               std::string_view start_marker,
               std::string_view end_marker) override;
  // 按分片号依次读取一批，返回各分片独立的续读位置。
  int log_list(const DoutPrefixProvider *dpp, optional_yield y,
               const RGWBucketInfo& bucket_info,
               const rgw::bucket_log_layout_generation& log_layout,
               int shard_id,
               std::string& marker,
               uint32_t max,
               std::list<rgw_bi_log_entry>& result,
               bool *truncated) override;
  // 从队列末条信息提取游标，时间戳不进入结果。
  int get_log_status(const DoutPrefixProvider *dpp,
                     const RGWBucketInfo& bucket_info,
                     const rgw::bucket_log_layout_generation& log_layout,
                     int shard_id,
                     std::map<int, std::string> *markers,
                     optional_yield y) override;

  // 对一个分片提交裁剪，完成码由调用方从完成对象取得。
  int trim_shard(const DoutPrefixProvider* dpp,
                 const RGWBucketInfo& bucket_info,
                 const rgw::bucket_log_layout_generation& log_layout,
                 int shard_id,
                 std::string_view marker,
                 librados::AioCompletion* c) override;

  // 返回负值时未提交，返回零后由完成对象报告退役代清理协程的结果。
  int remove_log_shards(const DoutPrefixProvider* dpp,
                        const RGWBucketInfo& bucket_info,
                        const rgw::bucket_log_layout_generation& log_layout,
                        librados::AioCompletion* c) override;
};

// BackendDispatcher: responsibility is to route calls to the correct
// concrete backend based on log_layout.layout.type
// 常规操作按代分派，两个异步清理入口专供 FIFO 使用。
class RGWSI_BILog_RADOS_BackendDispatcher : public RGWSI_BILog_RADOS
{
  // 服务内持有索引对象类实现。
  RGWSI_BILog_RADOS_InIndex backend_inindex;
  // 同时持有独立队列实现，允许不同代采用不同布局。
  RGWSI_BILog_RADOS_FIFO   backend_fifo;

  // 返回成员引用，调用方无需管理后端生命周期。
  RGWSI_BILog_RADOS& get_backend(
      const rgw::bucket_log_layout_generation& log_layout);

public:
  // 两种实现共用网关上下文。
  explicit RGWSI_BILog_RADOS_BackendDispatcher(CephContext *cct);

  // 将相同的索引服务和客户端交给两个后端。
  void init(RGWSI_BucketIndex_RADOS *bi_rados_svc,
            neorados::RADOS rados_neo) override;

  // 按该代存储类型发布恢复标记。
  int log_start(const DoutPrefixProvider *dpp, optional_yield y,
                const RGWBucketInfo& bucket_info,
                const rgw::bucket_log_layout_generation& log_layout,
                int shard_id) override;
  // 把停止范围原样交给该代后端。
  int log_stop(const DoutPrefixProvider *dpp, optional_yield y,
               const RGWBucketInfo& bucket_info,
               const rgw::bucket_log_layout_generation& log_layout,
               int shard_id) override;
  // 将上下界交由实际存储实现解释。
  int log_trim(const DoutPrefixProvider *dpp, optional_yield y,
               const RGWBucketInfo& bucket_info,
               const rgw::bucket_log_layout_generation& log_layout,
               int shard_id,
               std::string_view start_marker,
               std::string_view end_marker) override;
  // 允许选中的后端回写其分页格式。
  int log_list(const DoutPrefixProvider *dpp, optional_yield y,
               const RGWBucketInfo& bucket_info,
               const rgw::bucket_log_layout_generation& log_layout,
               int shard_id,
               std::string& marker,
               uint32_t max,
               std::list<rgw_bi_log_entry>& result,
               bool *truncated) override;
  // 查询指定代的尾位置集合。
  int get_log_status(const DoutPrefixProvider *dpp,
                     const RGWBucketInfo& bucket_info,
                     const rgw::bucket_log_layout_generation& log_layout,
                     int shard_id,
                     std::map<int, std::string> *markers,
                     optional_yield y) override;

  // 调用方应先确认目标为 FIFO 分片。
  int trim_shard(const DoutPrefixProvider* dpp,
                 const RGWBucketInfo& bucket_info,
                 const rgw::bucket_log_layout_generation& log_layout,
                 int shard_id,
                 std::string_view marker,
                 librados::AioCompletion* c) override;

  // 清理整代前由上层判断该 FIFO 代已可退役。
  int remove_log_shards(const DoutPrefixProvider* dpp,
                        const RGWBucketInfo& bucket_info,
                        const rgw::bucket_log_layout_generation& log_layout,
                        librados::AioCompletion* c) override;
};
