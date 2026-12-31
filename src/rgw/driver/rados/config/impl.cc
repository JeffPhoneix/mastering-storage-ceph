// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "impl.h"

#include "common/async/yield_context.h"
#include "common/errno.h"
#include "rgw_string.h"
#include "rgw_zone.h"

namespace rgw::rados {

// default pool names
// 区域参数及其名称映射在未指定池时使用此根池。
constexpr std::string_view default_zone_root_pool = "rgw.root";
// 区域组可独立配置根池，缺省时与区域共用同一池。
constexpr std::string_view default_zonegroup_root_pool = "rgw.root";
// 域的控制对象也随域配置放在这个缺省池中。
constexpr std::string_view default_realm_root_pool = "rgw.root";
// 周期版本和最新版本指针共用周期根池的缺省值。
constexpr std::string_view default_period_root_pool = "rgw.root";

// 从配置值和缺省值中选出池名并复制给池描述符。
static rgw_pool default_pool(std::string_view name,
                             std::string_view default_name)
{
  // 显式构造字符串，使池名不依赖传入视图的存储期。
  return std::string{name_or_default(name, default_name)};
}

// 构造时分别确定四类配置的池，实际连接由存储工厂建立。
ConfigImpl::ConfigImpl(const ceph::common::ConfigProxy& conf)
  // 域的根池决定后续在哪个池查找默认域。
  : realm_pool(default_pool(conf->rgw_realm_root_pool,
                            default_realm_root_pool)),
    // 周期池单独取值，不能从所属域的池名推导。
    period_pool(default_pool(conf->rgw_period_root_pool,
                             default_period_root_pool)),
    // 区域组的默认项与详情一起使用区域组池。
    zonegroup_pool(default_pool(conf->rgw_zonegroup_root_pool,
                                default_zonegroup_root_pool)),
    // 区域池独立取值，即使四个选项都为空也能得到有效池名。
    zone_pool(default_pool(conf->rgw_zone_root_pool,
                           default_zone_root_pool))
{
}

// 在一次对象操作中读取配置内容和调用方需要的版本。
int ConfigImpl::read(const DoutPrefixProvider* dpp, optional_yield y,
                     const rgw_pool& pool, const std::string& oid,
                     bufferlist& bl, RGWObjVersionTracker* objv)
{
  librados::IoCtx ioctx;
  // 读路径也允许补建缺失的池，且不启用以键值映射为主的池调优。
  int r = rgw_init_ioctx(dpp, &rados, pool, ioctx, true, false);
  // 建池或打开上下文失败时保留原错误，此时尚未查找目标对象。
  if (r < 0) {
    return r;
  }
  librados::ObjectReadOperation op;
  // 只有传入跟踪器才需要读取对象版本。
  if (objv) {
    // 已有读版本时先要求版本相等，再把本次版本读回跟踪器。
    objv->prepare_op_for_read(&op);
  }
  // 从偏移零读取到对象末尾，结果直接写入调用方的缓冲区。
  op.read(0, 0, &bl, nullptr);
  // 有协程时让出执行权等待完成，否则阻塞等待，两条路径均返回操作结果。
  return rgw_rados_operate(dpp, ioctx, oid, std::move(op), nullptr, y);
}

// 把存在性条件、可选版本操作与整份配置写入合成一次单对象操作。
int ConfigImpl::write(const DoutPrefixProvider* dpp, optional_yield y,
                      const rgw_pool& pool, const std::string& oid,
                      Create create, const bufferlist& bl,
                      RGWObjVersionTracker* objv)
{
  librados::IoCtx ioctx;
  // 允许首次写入时创建根池，池的创建与下方对象的创建条件彼此独立。
  int r = rgw_init_ioctx(dpp, &rados, pool, ioctx, true, false);
  // 上下文初始化失败就退出，避免在错误的池上执行写入。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 将存在性判断交给存储端，避免先查询再写入期间对象被并发修改。
  switch (create) {
    // 独占创建遇到已有对象会返回已存在错误，保护先写入的记录。
    case Create::MustNotExist: op.create(true); break;
    // 允许创建或覆盖，若带有非零读版本则仍需通过版本检查。
    case Create::MayExist: op.create(false); break;
    // 更新已有配置时要求对象仍在，避免重新创建已被删除的记录。
    case Create::MustExist: op.assert_exists(); break;
  }
  // 未传跟踪器的默认项写入只受前面的存在性条件约束。
  if (objv) {
    // 有读版本时校验相等，随后设置指定写版本或递增存储端版本。
    objv->prepare_op_for_write(&op);
  }
  // 用编码后的全部字节替换旧内容，较短的新值也不会留下旧尾部。
  op.write_full(bl);

  // 移交组合操作并等到返回结果，协程恢复后才可更新本地版本。
  r = rgw_rados_operate(dpp, ioctx, oid, std::move(op), y);
  // 写失败时保留跟踪器原状态，让上层决定是否重读后重试。
  if (r >= 0 && objv) {
    // 按指定写版本或已校验的递增结果更新读版本，再清空写版本。
    objv->apply_write();
  }
  // 将独占创建冲突和版本冲突等结果原样交还调用方。
  return r;
}

// 删除指定配置对象，可用先前读写所得版本限制删除目标。
int ConfigImpl::remove(const DoutPrefixProvider* dpp, optional_yield y,
                       const rgw_pool& pool, const std::string& oid,
                       RGWObjVersionTracker* objv)
{
  librados::IoCtx ioctx;
  // 即使是清理路径也允许补建池，目标对象是否存在由删除操作判定。
  int r = rgw_init_ioctx(dpp, &rados, pool, ioctx, true, false);
  // 打开池失败时没有执行删除，错误直接交给清理方。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 调用方可省略跟踪器，此时不检查对象是否已被替换。
  if (objv) {
    // 补偿删除可带上刚写入的版本，防止误删其他写者的新版本。
    objv->prepare_op_for_write(&op);
  }
  // 让版本操作与删除作用于同一对象，一起提交。
  op.remove();

  // 等待存储端完成删除，是否忽略对象缺失由调用方决定。
  r = rgw_rados_operate(dpp, ioctx, oid, std::move(op), y);
  // 失败时跳过本地版本更新，保留原来的校验条件。
  if (r >= 0 && objv) {
    // 沿用写操作的跟踪器收尾逻辑，该状态不能证明对象仍然存在。
    objv->apply_write();
  }
  // 返回本次删除的结果，不在这里重试或清理其他关联对象。
  return r;
}

// 向指定对象的监听者发送已编码的通知并等待通知操作结束。
int ConfigImpl::notify(const DoutPrefixProvider* dpp, optional_yield y,
                       const rgw_pool& pool, const std::string& oid,
                       bufferlist& bl, uint64_t timeout_ms)
{
  librados::IoCtx ioctx;
  // 打开通知目标所在的池，允许建池并不意味着控制对象已经存在。
  int r = rgw_init_ioctx(dpp, &rados, pool, ioctx, true, false);
  // 无法取得上下文时直接返回，监听者尚未收到本次通知。
  if (r < 0) {
    return r;
  }
  // 超时按毫秒传入，零沿用客户端默认值，调用方只取状态而不收集回复内容。
  return rgw_rados_notify(dpp, ioctx, oid, bl, timeout_ms, nullptr, y);
}

} // namespace rgw::rados
