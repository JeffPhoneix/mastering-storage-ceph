// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 eNovance SAS <licensing@enovance.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "common/ceph_json.h"
#include "common/strtol.h"
#include "rgw_rest.h"
#include "rgw_op.h"
#include "rgw_rest_s3.h"
#include "rgw_rest_config.h"
#include "rgw_client_io.h"
#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/rgw_sal_rados.h"
#endif
#include "common/errno.h"
#include "include/ceph_assert.h"

#include "services/svc_zone.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 编入 RADOS 时按注册此路由的 RadosStore 取区域参数，仅成功时输出正文。
// 未编入 RADOS 时若调用此函数则回报不支持，能否命中路由仍取决于驱动注册。
void RGWOp_ZoneConfig_Get::send_response() {
#ifdef WITH_RADOSGW_RADOS
  const RGWZoneParams& zone_params = static_cast<rgw::sal::RadosStore*>(driver)->svc()->zone->get_zone_params();

  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  if (op_ret < 0)
    return;

  encode_json("zone_params", zone_params, s->formatter);
  flusher.flush();
#else
  // zone params live in the RADOS zone service; not available standalone
  set_req_state_err(s, -ENOTSUP);
  dump_errno(s);
  end_header(s);
#endif
}

// 从已解析的管理查询参数选择配置读取操作。
RGWOp* RGWHandler_Config::op_get() {
  bool exists;
  // 这里只比较参数值，缺少 type 与传入空串走同一路径。
  string type = s->info.args.get("type", &exists);

  // 仅小写 zone 命中，返回的操作还需经过认证和权限检查。
  if (type.compare("zone") == 0) {
    return new RGWOp_ZoneConfig_Get();
  }
  // 空操作使请求主流程按方法不允许提前回包。
  return nullptr;
}
