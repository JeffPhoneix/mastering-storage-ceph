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
#include "rgw_period_history.h"
#include "rgw_period_puller.h"


// 每个配置周期对应一份分片元数据日志。
class RGWMetadataLog;
// 持久化仍保留日志的最早周期标识及其域纪元。
class RGWMetadataLogHistory;
// 异步历史操作交给调用者的协程栈驱动。
class RGWCoroutine;

// 区域服务决定当前周期及是否需要同步。
class RGWSI_Zone;
// 系统对象服务保存跨进程共享的历史边界。
class RGWSI_SysObj;

namespace mdlog {
  // 读协程将持久化的纪元转换为内存游标。
  class ReadHistoryCR;
  // 写协程把目标游标保存到历史对象。
  class WriteHistoryCR;
}

// 维护按周期隔离的元数据日志及回收后仍可访问的历史起点。
class RGWSI_MDLog : public RGWServiceInstance
{
  // 允许历史读取协程直接查询服务持有的周期链。
  friend class mdlog::ReadHistoryCR;
  // 历史写入协程与服务共享内部访问权限。
  friend class mdlog::WriteHistoryCR;

  // maintain a separate metadata log for each period
  // 以周期标识为键持有日志实例，返回的日志指针借用表内元素。
  std::map<std::string, RGWMetadataLog> md_logs;

  // use the current period's log for mutating operations
  // 启动时指向当前周期，读取旧周期不会改写此指针。
  RGWMetadataLog* current_log{nullptr};

  // 控制启动时是否为同步初始化历史边界。
  bool run_sync;

  // pulls missing periods for period_history
  // 服务拥有拉取器，历史链借用它补齐缺失周期。
  std::unique_ptr<RGWPeriodPuller> period_puller;
  // maintains a connected history of periods
  // 保存可按域纪元查找的周期链，游标有效期受它约束。
  std::unique_ptr<RGWPeriodHistory> period_history;
  // 借用配置存储读取或保存周期定义。
  rgw::sal::ConfigStore* cfgstore{nullptr};

public:
  // 保存同步开关和配置存储，连接稍后注入。
  RGWSI_MDLog(CephContext *cct, bool run_sync, rgw::sal::ConfigStore* _cfgstore);
  // 释放周期链及表内日志，外部借用指针随之失效。
  virtual ~RGWSI_MDLog();

  // 外部传入的集群连接，服务不接管其寿命。
  librados::Rados* rados{nullptr};
  // 后台处理器执行历史对象的异步读写。
  RGWAsyncRadosProcessor* async_processor{nullptr};

  // 这组指针可按值复制进跨挂起点存活的协程。
  struct Svc {
    // 提供日志池位置及当前周期。
    RGWSI_Zone *zone{nullptr};
    // 用于访问最早周期记录。
    RGWSI_SysObj *sysobj{nullptr};
    // 回指本服务，供协程访问内存历史。
    RGWSI_MDLog *mdlog{nullptr};
    // 向各周期日志提供时间日志对象类接口。
    RGWSI_Cls *cls{nullptr};
  } svc;

  // 在启动前绑定存储连接、依赖服务及后台队列。
  int init(librados::Rados* rados_,
           RGWSI_Zone *_zone_svc,
           RGWSI_SysObj *_sysobj_svc,
           RGWSI_Cls *_cls_svc,
	   RGWAsyncRadosProcessor* async_processor_);

  // 建立当前日志和周期链，按需要初始化持久化起点。
  int do_start(optional_yield y, const DoutPrefixProvider *dpp) override;

  // traverse all the way back to the beginning of the period history, and
  // return a cursor to the first period in a fully attached history
  // 向前追溯周期，拉取失败时可能只返回已连接部分的起点。
  RGWPeriodHistory::Cursor find_oldest_period(const DoutPrefixProvider *dpp, optional_yield y, rgw::sal::ConfigStore* cfgstore);

  /// initialize the oldest log period if it doesn't exist, and attach it to
  /// our current history
  // 读取或创建历史对象，已有纪元不可查时尝试修复。
  RGWPeriodHistory::Cursor init_oldest_log_period(optional_yield y, const DoutPrefixProvider *dpp, rgw::sal::ConfigStore* cfgstore);

  /// read the oldest log period, and return a cursor to it in our existing
  /// period history
  // 仅在现有周期链中查找磁盘记录的起点。
  RGWPeriodHistory::Cursor read_oldest_log_period(optional_yield y, const DoutPrefixProvider *dpp) const;

  /// read the oldest log period asynchronously and write its result to the
  /// given cursor pointer
  // 返回待读协程，调用者须保持游标与版本输出有效至完成。
  RGWCoroutine* read_oldest_log_period_cr(const DoutPrefixProvider *dpp, 
                                          RGWPeriodHistory::Cursor *period,
                                          RGWObjVersionTracker *objv) const;

  /// try to advance the oldest log period when the given period is trimmed,
  /// using a rados lock to provide atomicity
  // 上层清理分片后传入仍有后继的周期和读版本，协程重读历史并尝试写入该周期的后继。
  RGWCoroutine* trim_log_period_cr(const DoutPrefixProvider *dpp, 
                                   RGWPeriodHistory::Cursor period,
                                   RGWObjVersionTracker *objv) const;
  // 同步读取历史，空对象会被删除并按缺失返回。
  int read_history(RGWMetadataLogHistory *state, RGWObjVersionTracker *objv_tracker,optional_yield y, const DoutPrefixProvider *dpp) const;
  // 可选择独占创建，普通更新可携带上次读取的版本。
  int write_history(const DoutPrefixProvider *dpp, 
                    const RGWMetadataLogHistory& state,
                    RGWObjVersionTracker *objv_tracker,
		    optional_yield y, bool exclusive = false);

  // 以散列键选择当前周期分片，分区名和条目键随载荷记录。
  int add_entry(const DoutPrefixProvider *dpp, const std::string& hash_key, const std::string& section, const std::string& key, bufferlist& bl, optional_yield y);

  // encode a RGWMetadataLogData with MDLOG_STATUS_COMPLETE and add it
  // 可附带元数据读写版本，区域无需记日志时也返回成功。
  int complete_entry(const DoutPrefixProvider* dpp, optional_yield y,
                     const std::string& section, const std::string& key,
                     const RGWObjVersionTracker* objv);

  // 按实际追加路径的散列规则查询分片号。
  int get_shard_id(const std::string& hash_key, int *shard_id);

  // 返回内部历史链的借用指针，不移交所有权。
  RGWPeriodHistory *get_period_history() {
    return period_history.get();
  }

  // 按周期标识获取配置，是否插入历史链由调用方决定。
  int pull_period(const DoutPrefixProvider *dpp, const std::string& period_id, RGWPeriod& period, optional_yield y, rgw::sal::ConfigStore* cfgstore);

  /// find or create the metadata log for the given period
  // 查找旧代时仍保留当前写日志的选择。
  RGWMetadataLog* get_log(const std::string& period);
};

