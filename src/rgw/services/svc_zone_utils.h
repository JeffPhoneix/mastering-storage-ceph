// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "driver/rados/rgw_service.h"


class RGWSI_Zone;

// 将调用方分配的序号与站点及客户端身份组合成网关标识。
class RGWSI_ZoneUtils : public RGWServiceInstance
{
  // 允许服务集合在启动前接入两个外部依赖。
  friend struct RGWServices_Def;

  // 借用驱动的集群句柄，实例号取自该连接。
  librados::Rados* rados{nullptr};
  // 借用站点服务以区分站点名称、站点标识和所属组。
  RGWSI_Zone *zone_svc{nullptr};

  // 缓存经 URL 编码的实例号与站点名，供各请求复用。
  std::string trans_id_suffix;

  // 这里只保存指针，读取站点名推迟到服务启动时。
  void init(librados::Rados* rados_,
            RGWSI_Zone *_zone_svc) {
    rados = rados_;
    zone_svc = _zone_svc;
  }

  // 启动后生成的事务号会带上本站后缀。
  int do_start(optional_yield, const DoutPrefixProvider *dpp) override;

  // 将请求间不变的字段预先编码。
  void init_unique_trans_id_deps();

public:
  // 构造时尚未接入驱动的 RADOS 句柄。
  RGWSI_ZoneUtils(CephContext *cct): RGWServiceInstance(cct) {}

  // 生成驱动保存的主机标识，包含站点组名称。
  std::string gen_host_id();
  // 生成内部请求标识，序号由调用方提供。
  std::string unique_id(uint64_t unique_num);

  // 按 Swift 兼容格式生成带时间戳的事务标识。
  std::string unique_trans_id(const uint64_t unique_num);
};
