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

#include "cls/otp/cls_otp_types.h"
#include "cls/log/cls_log_types.h"

#include "driver/rados/rgw_service.h"

#include "driver/rados/rgw_tools.h"


// 集中封装 RADOS 对象类调用，供用户验证、元数据日志和分布式锁共用。
class RGWSI_Cls : public RGWServiceInstance
{
  // 借用区域服务，在操作时查询本区域的验证码池和日志池。
  RGWSI_Zone *zone_svc{nullptr};
  // 借用驱动持有的集群连接，各操作据此打开目标池。
  librados::Rados* rados{nullptr};

  // 子服务通过所属实例访问同一组后端依赖。
  class ClsSubService : public RGWServiceInstance {
    // 允许外层服务在组装时设置私有的反向引用。
    friend class RGWSI_Cls;

    // 指向包含本成员的服务，初始化前为空，不负责释放父实例。
    RGWSI_Cls *cls{nullptr};

    // 由父服务在注入后端连接后绑定，避免各子服务分别保存连接。
    void init(RGWSI_Cls *cls_) {
      cls = cls_;
    }

  public:
    // 先建立服务上下文，父实例指针稍后绑定。
    ClsSubService(CephContext *cct) : RGWServiceInstance(cct) {}
  };

public:
  // 同一用户的多个一次性口令设备共用一个对象，以设备编号区分条目。
  class MFA : public ClsSubService {
    // 按用户定位验证码对象，取得引用并不证明设备存在。
    int get_mfa_ref(const DoutPrefixProvider *dpp, const rgw_user& user, rgw_rados_ref *ref);

    // 把版本条件和修改时间附到待提交的写操作，允许调用方省略版本跟踪器。
    void prepare_mfa_write(librados::ObjectWriteOperation *op,
			   RGWObjVersionTracker *objv_tracker,
			   const ceph::real_time& mtime);

  public:
    // 构造时只接收上下文，设备数据在调用时按用户查找。
    MFA(CephContext *cct): ClsSubService(cct) {}

    // 把用户标识编码为验证码元数据使用的对象名。
    std::string get_mfa_oid(const rgw_user& user) {
      // 前缀标明记录归属用户，后缀保留完整用户标识。
      return std::string("user:") + user.to_str();
    }

    // 校验指定设备的动态口令，只有对象类明确返回验证成功时才返回零。
    int check_mfa(const DoutPrefixProvider *dpp, const rgw_user& user, const std::string& otp_id, const std::string& pin, optional_yield y);
    // 将单台设备的配置和用户验证码对象的版本变更一起写入。
    int create_mfa(const DoutPrefixProvider *dpp, const rgw_user& user, const rados::cls::otp::otp_info_t& config,
		   RGWObjVersionTracker *objv_tracker, const ceph::real_time& mtime, optional_yield y);
    // 按编号移除一台设备，保留同一用户的其他设备。
    int remove_mfa(const DoutPrefixProvider *dpp, 
                   const rgw_user& user, const std::string& id,
		   RGWObjVersionTracker *objv_tracker,
		   const ceph::real_time& mtime,
		   optional_yield y);
    // 查询单台设备的配置，未找到对应条目时返回不存在。
    int get_mfa(const DoutPrefixProvider *dpp, const rgw_user& user, const std::string& id, rados::cls::otp::otp_info_t *result, optional_yield y);
    // 按用户读取全部设备配置，无需同时获取对象版本。
    int list_mfa(const DoutPrefixProvider *dpp, const rgw_user& user, std::list<rados::cls::otp::otp_info_t> *result, optional_yield y);
    // 获取处理该用户验证码对象的 OSD 时间，供校准设备时钟使用。
    int otp_get_current_time(const DoutPrefixProvider *dpp, const rgw_user& user, ceph::real_time *result, optional_yield y);
    // 按元数据对象名写入设备列表，要求重置时先删除并重建对象。
    int set_mfa(const DoutPrefixProvider *dpp, const std::string& oid, const std::list<rados::cls::otp::otp_info_t>& entries,
		bool reset_obj, RGWObjVersionTracker *objv_tracker,
		const real_time& mtime, optional_yield y);
    // 按对象名读取设备列表，必须提供版本跟踪器，修改时间输出可省略。
    int list_mfa(const DoutPrefixProvider *dpp, const std::string& oid, std::list<rados::cls::otp::otp_info_t> *result,
		 RGWObjVersionTracker *objv_tracker, ceph::real_time *pmtime, optional_yield y);
  // 用户验证和验证码元数据同步共用此成员。
  } mfa;

  // 对指定日志对象追加、分页读取或裁剪记录，分片选择由上层完成。
  class TimeLog : public ClsSubService {
    // 将上层选定的日志对象名绑定到本区域日志池。
    int init_obj(const DoutPrefixProvider *dpp, const std::string& oid, rgw_rados_ref& obj);
  public:
    // 初始化日志服务上下文，暂不打开具体分片。
    TimeLog(CephContext *cct): ClsSubService(cct) {}

    // 在内存中组装条目，供调用方收集后批量提交。
    void prepare_entry(cls::log::entry& entry,
                       const real_time& ut,
                       const std::string& section,
                       const std::string& key,
                       bufferlist& bl);
    // 追加一条记录并等待操作结果，调用方可传入协程让出点。
    int add(const DoutPrefixProvider *dpp, 
            const std::string& oid,
            const real_time& ut,
            const std::string& section,
            const std::string& key,
            bufferlist& bl,
            optional_yield y);
    // 批量追加时可要求生成的索引时间不倒退，传入完成对象时返回提交状态。
    int add(const DoutPrefixProvider *dpp, 
            const std::string& oid,
            std::vector<cls::log::entry>& entries,
            librados::AioCompletion *completion,
            bool monotonic_inc,
            optional_yield y);
    // 按时间或续读游标取一页，截断标志指示是否应带输出游标继续。
    int list(const DoutPrefixProvider *dpp, 
             const std::string& oid,
             const real_time& start_time,
             const real_time& end_time,
             int max_entries, std::vector<cls::log::entry>& entries,
             const std::string& marker,
             std::string *out_marker,
             bool *truncated,
             optional_yield y);
    // 等待读取分片头，供上层获取最大游标和最大时间。
    int info(const DoutPrefixProvider *dpp, 
             const std::string& oid,
             cls::log::header *header,
             optional_yield y);
    // 提交异步读头请求，调用方须维持头部输出的有效期直至完成。
    int info_async(const DoutPrefixProvider *dpp,
                   rgw_rados_ref& obj,
                   const std::string& oid,
                   cls::log::header *header,
                   librados::AioCompletion *completion);
    // 按起止游标或时间裁剪日志，提供完成对象时由异步通知报告执行结果。
    int trim(const DoutPrefixProvider *dpp, 
             const std::string& oid,
             const real_time& start_time,
             const real_time& end_time,
             const std::string& from_marker,
             const std::string& to_marker,
             librados::AioCompletion *completion,
             optional_yield y);
  // 元数据日志各分片通过此成员访问各自的日志对象。
  } timelog;

  // 通过对象类协调不同客户端对同一对象上同名锁的独占访问。
  class Lock : public ClsSubService {
    // 此处仅声明对象定位接口，下面的加解锁路径直接使用传入的池。
    int init_obj(const std::string& oid, rgw_rados_ref& obj);
    public:
    // 构造锁服务不会占用任何对象锁。
    Lock(CephContext *cct): ClsSubService(cct) {}
    // 尝试取得或续期独占锁，未传锁名时使用默认日志锁。
    int lock_exclusive(const DoutPrefixProvider *dpp,
                       const rgw_pool& pool,
                       const std::string& oid,
                       timespan& duration,
                       std::string& zone_id,
                       std::string& owner_id,
                       std::optional<std::string> lock_name = std::nullopt);
    // 释放同一客户端以指定持有者标识取得的锁，锁名须与加锁时一致。
    int unlock(const DoutPrefixProvider *dpp,
               const rgw_pool& pool,
               const std::string& oid,
               std::string& zone_id,
               std::string& owner_id,
               std::optional<std::string> lock_name = std::nullopt);
  // 调用方通过这个成员显式配对加锁和解锁。
  } lock;

  // 三个内嵌服务与父实例共享上下文并随其一起销毁。
  RGWSI_Cls(CephContext *cct): RGWServiceInstance(cct), mfa(cct), timelog(cct), lock(cct) {}

  // 服务组装阶段先设置共享依赖，再让子服务回指本实例。
  void init(RGWSI_Zone *_zone_svc, librados::Rados* rados_) {
    // 保存驱动连接，供各池创建各自的 I/O 上下文。
    rados = rados_;
    // 记录区域配置来源，避免把池名固定在服务构造时。
    zone_svc = _zone_svc;

    // 验证码操作经父实例取得用户设备所在的池。
    mfa.init(this);
    // 日志操作经父实例取得分片所在的池。
    timelog.init(this);
    // 锁操作借用父实例的连接打开调用方指定的池。
    lock.init(this);
  }

  // 父服务启动时调用验证码子服务的启动钩子并向上传递错误。
  int do_start(optional_yield, const DoutPrefixProvider *dpp) override;
};
