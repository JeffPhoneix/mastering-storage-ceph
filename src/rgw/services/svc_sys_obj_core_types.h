// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once


#include "driver/rados/rgw_tools.h"
#include "driver/rados/rgw_service.h"

#include "svc_sys_obj_types.h"



// 同一读操作的多次访问共享对象引用和版本基准。
struct RGWSI_SysObj_Core_GetObjState : public RGWSI_SysObj_Obj_GetObjState {
  // 缓存解析出的池上下文及对象定位信息，返回的指针借用此成员。
  rgw_rados_ref rados_obj;
  // 只有成功解析过对象才可跳过后续定位。
  bool has_rados_obj{false};
  // 零表示尚无可比较的 RADOS 版本，与用户元数据的逻辑版本分开。
  uint64_t last_ver{0};

  // 新读操作从未绑定对象且未记录版本的状态开始。
  RGWSI_SysObj_Core_GetObjState() {}

  // 首次定位失败可重试，成功后调用者须继续使用同一对象。
  int get_rados_obj(const DoutPrefixProvider *dpp,
                    librados::Rados* rados_svc,
                    RGWSI_Zone *zone_svc,
                    const rgw_raw_obj& obj,
                    rgw_rados_ref** pobj);
};

// 一次池枚举将打开的池和续读位置保留到下一页。
struct RGWSI_SysObj_Core_PoolListImplInfo : public RGWSI_SysObj_Pool_ListInfo {
  // 后续各页复用同一池的 I/O 上下文。
  librados::IoCtx pool;
  // 在池迭代期间筛选符合指定前缀的对象名。
  rgw::AccessListFilter filter;
  // 保存序列化的对象游标，不能用上一页末尾的对象名代替。
  std::string marker;

  // 初始化时固定前缀并接收上次导出的续读位置。
  RGWSI_SysObj_Core_PoolListImplInfo(const std::string& prefix,
                                     const std::string& marker)
    : filter(rgw::AccessListFilterPrefix(prefix)), marker(marker) {}
};
