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

#include "include/rados/librados.hpp"

#include "common/RWLock.h"

#include "rgw_metadata.h"
#include "rgw_mdlog_types.h"
#include "rgw_tools.h"

#define META_LOG_OBJ_PREFIX "meta.log."

class RGWSI_Cls;
class RGWSI_Zone;

// 同步端查询单个元数据日志分片时取得的日志头摘要。
struct RGWMetadataLogInfo {
  // 来自日志头的最大标记，不表示对端已消费至此。
  std::string marker;
  // 日志头记录的最大实时时间，缺失对象时沿用默认值。
  real_time last_update;

  // 按跨站接口的时间格式输出分片进度。
  void dump(Formatter *f) const;
  // 把远端时间字段转回本地实时时钟类型。
  void decode_json(JSONObj *obj);
};

class RGWCompletionManager;

// 异步读日志头前额外持有一次引用，完成入口调用完用户回调后归还。
class RGWMetadataLogInfoCompletion : public RefCountedObject {
 public:
  // 回调先检查底层返回码，日志头引用只借给本次调用。
  using info_callback_t = std::function<void(int, const cls::log::header&)>;
 private:
  // 在请求存续期间为对象类的异步解码保留输出空间。
  cls::log::header header;
  // 将目标对象和访问上下文保留到异步读结束。
  rgw_rados_ref io_obj;
  // 构造时注册完成入口，析构时调用其 release 释放句柄。
  librados::AioCompletion *completion;
  // 取消与完成在同一把锁下决定能否执行用户回调。
  std::mutex mutex; //< protects callback between cancel/complete
  // 撤销回调后底层请求仍可完成并归还引用。
  boost::optional<info_callback_t> callback; //< cleared on cancel
 public:
  // 保存用户处理函数并把自身作为底层完成入口的参数。
  explicit RGWMetadataLogInfoCompletion(info_callback_t callback);
  // 最后一个引用释放后才销毁底层完成句柄。
  ~RGWMetadataLogInfoCompletion() override;

  // 供日志服务在提交前绑定目标对象。
  rgw_rados_ref& get_io_obj() { return io_obj; }
  // 把成员地址作为异步读取结果的落点。
  cls::log::header& get_header() { return header; }
  // 向提交方借出已绑定完成入口的句柄。
  librados::AioCompletion* get_completion() { return completion; }

  // 底层完成入口在归还额外引用之前调用此方法。
  void finish(librados::completion_t cb) {
    // 持锁覆盖回调执行，已进入的回调结束后取消方才能返回。
    std::lock_guard<std::mutex> lock(mutex);
    // 若取消先清空回调，仍由外层完成入口释放引用。
    if (callback) {
      // 从自身句柄取最终状态，连同成员中的日志头一起交付。
      (*callback)(completion->get_return_value(), header);
    }
  }
  // 仅停止向用户交付结果，不中断底层读取。
  void cancel() {
    // 与完成路径串行，回调自身不能重入这把互斥锁。
    std::lock_guard<std::mutex> lock(mutex);
    // 清空可调用对象并释放它捕获的资源。
    callback = boost::none;
  }
};

// 按时期组织元数据变更日志，每个分片单独列举、裁剪和加租约。
class RGWMetadataLog {
  // 借用网关上下文读取元数据日志分片数。
  CephContext *cct;
  // 构造时固定时期，避免后续操作切换到另一组对象。
  const std::string prefix;

  // 汇集由外部服务框架管理的非拥有指针。
  struct Svc {
    // 根据区域策略决定是否记录，并为租约提供日志池。
    RGWSI_Zone *zone{nullptr};
    // 通过对象类服务执行时间日志操作和分片锁操作。
    RGWSI_Cls *cls{nullptr};
  } svc;

  // 在生成分片对象名之前确定时期前缀。
  static std::string make_prefix(const std::string& period) {
    // 空时期兼容直接在公共前缀后写分片号的名称。
    if (period.empty())
      return META_LOG_OBJ_PREFIX;
    // 时期末尾的点将时期标识与十进制分片号隔开。
    return META_LOG_OBJ_PREFIX + period + ".";
  }

  // 进程内读写锁只保护待通知集合，跨网关互斥另用对象锁。
  RWLock lock;
  // 自上次取走通知以来标记过的分片，同一编号只保留一次。
  std::set<int> modified_shards;

  // 写日志前先用读锁查重，未命中再换写锁插入。
  void mark_modified(int shard_id);
public:
  // 绑定时期及服务，调用方需保证服务在日志使用期间有效。
  RGWMetadataLog(CephContext *_cct,
                 RGWSI_Zone *_zone_svc,
                 RGWSI_Cls *_cls_svc,
                 const std::string& period)
    : cct(_cct),
      prefix(make_prefix(period)),
      lock("RGWMetaLog::lock") {
    // 后续单条追加从区域服务查询记录策略。
    svc.zone = _zone_svc;
    // 同步和异步请求共用对象类服务。
    svc.cls = _cls_svc;
  }


  // 用已确定的分片号直接定位对象，无需再次散列业务键。
  void get_shard_oid(int id, std::string& oid) const {
    char buf[16];
    // 按十进制编码分片号，与追加路径的命名保持一致。
    snprintf(buf, sizeof(buf), "%d", id);
    oid = prefix + buf;
  }

  // 区域允许时按散列键选片，标记通知后写入类别、键和版本载荷。
  int add_entry(const DoutPrefixProvider *dpp, const std::string& hash_key, const std::string& section, const std::string& key, bufferlist& bl, optional_yield y);
  // 使用与单条追加相同的分片总数和散列键返回分片号。
  int get_shard_id(const std::string& hash_key, int *shard_id);
  // 批量写沿用指定分片，提交结果与完成句柄报告的最终状态分开。
  int store_entries_in_shard(const DoutPrefixProvider *dpp, std::vector<cls::log::entry>& entries, int shard_id, librados::AioCompletion *completion);

  // 一次分页读取持有一个上下文，跨页复用同一对象和时间范围。
  struct LogListCtx {
    // 初始化时指定分片，列举不会自动跨入下一片。
    int cur_shard;
    // 每次读取将对象类返回的下一标记存回此处。
    std::string marker;
    // 保存查询时间下界，后续页面沿用。
    real_time from_time;
    // 保存查询时间上界，限制本次扫描范围。
    real_time end_time;

    // 初始化时拼好的对象名，供每页读取复用。
    std::string cur_oid;

    // 当前列举实现通过输出截断标志告知进度，未更新此字段。
    bool done;

    // 创建后由初始化接口填写实际分片和游标。
    LogListCtx() : cur_shard(0), done(false) {}
  };

  // 分配上下文并经句柄交给调用者，结束时需配对释放。
  void init_list_entries(int shard_id, const real_time& from_time,
			 const real_time& end_time, const std::string& marker,
			 void **handle);
  // 删除列举上下文，之后不可再用同一句柄翻页。
  void complete_list_entries(void *handle);
  // 对象缺失按无后续页处理，其他读取错误在推进游标前返回。
  int list_entries(const DoutPrefixProvider *dpp,
                   void *handle,
                   int max_entries,
                   std::vector<cls::log::entry>& entries,
		   std::string *out_marker,
		   bool *truncated,
		   optional_yield y);

  // 把给定分片的时间范围和首尾标记交给时间日志服务裁剪。
  int trim(const DoutPrefixProvider *dpp, int shard_id, const real_time& from_time, const real_time& end_time, const std::string& start_marker, const std::string& end_marker, optional_yield y);
  // 同步读取分片头，缺失对象按默认日志头返回。
  int get_info(const DoutPrefixProvider *dpp, int shard_id, RGWMetadataLogInfo *info, optional_yield y);
  // 提交前为完成对象增持引用，异步入口负责在回调后归还。
  int get_info_async(const DoutPrefixProvider *dpp, int shard_id, RGWMetadataLogInfoCompletion *completion);
  // 在区域日志池中按对象申请限时独占锁，传入区域和持有者身份。
  int lock_exclusive(const DoutPrefixProvider *dpp, int shard_id, timespan duration, std::string&zone_id, std::string& owner_id);
  // 释放时沿用同一分片、区域和持有者标识。
  int unlock(const DoutPrefixProvider *dpp, int shard_id, std::string& zone_id, std::string& owner_id);

  // 此处只声明分片更新接口，通知集合另由读出接口交付。
  int update_shards(std::list<int>& shards);

  // 在写锁下交换集合并清空内部状态，调用方接管这一批分片。
  void read_clear_modified(std::set<int> &modified);
};

// 为元数据变更协议单独封装操作状态的文本表示。
struct LogStatusDump {
  // 保存本次编码的状态值，不依赖原记录的寿命。
  RGWMDLogStatus status;

  // 接收变更载荷中的操作状态快照。
  explicit LogStatusDump(RGWMDLogStatus _status) : status(_status) {}
  // 将状态映射为远端解码器识别的操作名称。
  void dump(Formatter *f) const;
};

// 元数据日志载荷把一次操作的版本信息和执行状态关联起来。
struct RGWMetadataLogData {
  // 记录版本跟踪器中读到的对象版本。
  obj_version read_version;
  // 记录版本跟踪器为写入指定的对象版本。
  obj_version write_version;
  // 标明这条记录对应的操作阶段，供同步端判读。
  RGWMDLogStatus status;

  // 未填充时不把记录当成已完成的变更。
  RGWMetadataLogData() : status(MDLOG_STATUS_UNKNOWN) {}

  // 将版本对和操作状态打包为时间日志载荷。
  void encode(bufferlist& bl) const;
  // 从日志载荷恢复操作版本和状态。
  void decode(bufferlist::const_iterator& bl);
  // 为跨站传输输出版本和状态字段。
  void dump(Formatter *f) const;
  // 将远端记录还原成本地元数据变更结构。
  void decode_json(JSONObj *obj);
  static std::list<RGWMetadataLogData> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWMetadataLogData)

// 通过独立历史对象记录仍保留的最早元数据日志时期。
struct RGWMetadataLogHistory {
  // 用域内时期序号比较历史边界的先后。
  epoch_t oldest_realm_epoch;
  // 以时期标识定位该边界对应的一组日志对象。
  std::string oldest_period_id;

  // 将序号和时期标识作为同一版本的历史记录保存。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(oldest_realm_epoch, bl);
    encode(oldest_period_id, bl);
    ENCODE_FINISH(bl);
  }
  // 按写入顺序恢复历史起点的两个字段。
  void decode(bufferlist::const_iterator& p) {
    DECODE_START(1, p);
    decode(oldest_realm_epoch, p);
    decode(oldest_period_id, p);
    DECODE_FINISH(p);
  }

  // 日志服务和裁剪任务通过同一个对象名读写历史边界。
  static const std::string oid;
};
WRITE_CLASS_ENCODER(RGWMetadataLogHistory)

