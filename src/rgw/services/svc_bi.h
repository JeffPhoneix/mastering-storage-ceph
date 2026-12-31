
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

#include "driver/rados/rgw_service.h"

class RGWBucketInfo;
struct RGWBucketEnt;


// 桶元数据服务通过此接口管理索引分片，重分片期间同一桶可同时有多代布局。
class RGWSI_BucketIndex : public RGWServiceInstance
{
public:
  // 构造时只绑定网关上下文，具体桶和布局由每次调用指定。
  RGWSI_BucketIndex(CephContext *cct) : RGWServiceInstance(cct) {}
  // 允许服务容器通过基类指针销毁具体索引服务。
  virtual ~RGWSI_BucketIndex() {}

  // 按指定代次和分片数初始化普通索引，RADOS 实现遇到已有分片时保留其内容。
  virtual int init_index(const DoutPrefixProvider *dpp, optional_yield y,
                         const RGWBucketInfo& bucket_info,
                         const rgw::bucket_index_layout_generation& idx_layout,
                         // 开启后通过新版初始化方法探测重分片日志支持，旧 OSD 可能返回不支持。
                         bool judge_support_logrecord = false) = 0;
  // 只清理指定布局生成的索引对象，回收旧代时不能误用当前布局。
  virtual int clean_index(const DoutPrefixProvider *dpp, optional_yield y,
                          const RGWBucketInfo& bucket_info,
                          const rgw::bucket_index_layout_generation& idx_layout) = 0;

  // 汇总当前代各分片头中主对象的数量、字节数和取整后的字节数。
  virtual int read_stats(const DoutPrefixProvider *dpp,
                         const RGWBucketInfo& bucket_info,
                         RGWBucketEnt *stats,
                         optional_yield y) = 0;

  // 覆盖桶信息时比较新旧数据同步标志，变化且有日志时先切换桶日志，再逐分片通知数据日志。
  virtual int handle_overwrite(const DoutPrefixProvider *dpp,
                               const RGWBucketInfo& info,
                               const RGWBucketInfo& orig_info,
                               optional_yield y) = 0;
};
