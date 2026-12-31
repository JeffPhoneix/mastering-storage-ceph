// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_period_puller.h"
#include "rgw_zone.h"
#include "rgw_rest_conn.h"
#include "rgw_http_errors.h"
#include "common/ceph_json.h"
#include "common/errno.h"
#include "rgw_sal_config.h"

#include "services/svc_zone.h"

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "rgw period puller: ")

// 借用服务指针，实际配置存储由每次拉取调用提供。
RGWPeriodPuller::RGWPeriodPuller(RGWSI_Zone *zone_svc, RGWSI_SysObj *sysobj_svc)
{
  // 运行上下文和主站点连接都来自站点服务。
  cct = zone_svc->ctx();
  svc.zone = zone_svc;
  svc.sysobj = sysobj_svc;
}

namespace {

// pull the given period over the connection
// 从指定连接请求某个领域中的周期并解码到输出对象。
int pull_period(const DoutPrefixProvider *dpp, RGWRESTConn* conn, const std::string& period_id,
                const std::string& realm_id, RGWPeriod& period,
		optional_yield y)
{
  rgw_user user;
  RGWEnv env;
  // 请求环境在转发期间保持有效。
  req_info info(conn->get_ctx(), &env);
  // 通过管理接口读取周期，未指定具体修订号。
  info.method = "GET";
  info.request_uri = "/admin/realm/period";

  // 同时限定领域和周期，避免把前驱标识当成本地当前周期。
  auto& params = info.args.get_params();
  params["realm_id"] = realm_id;
  params["period_id"] = period_id;

  // 响应体缓存在本次调用内，转发上限为 128 KiB。
  bufferlist data;
#define MAX_REST_RESPONSE (128 * 1024)
  // 传入挂起上下文等待转发结果，响应内容写入缓冲区。
  auto result = conn->forward(dpp, user, info, MAX_REST_RESPONSE, nullptr, &data, y);
  // 转发本身失败时直接传播错误，没有可供转换的响应状态。
  if (!result) {
    return result.error();
  }
  // 收到响应仍要把远端状态转换为本地错误码。
  int r = rgw_http_error_to_errno(*result);
  // 远端拒绝时不再按周期结构解码响应体。
  if (r < 0) {
    return r;
  }

  JSONParser parser;
  // 解析接口返回布尔值，赋给整数后只可能为零或一。
  r = parser.parse(data);
  // 负值检查无法捕获布尔假值，解析失败也会继续尝试解码。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "request failed: " << cpp_strerror(-r) << dendl;
    return r;
  }

  try {
    // 将字段写入传入的周期对象，后续历史插入还会核对身份冲突。
    decode_json_obj(period, &parser);
  // 字段解码异常统一报告为无效输入。
  } catch (const JSONDecoder::err& e) {
    ldpp_dout(dpp, -1) << "failed to decode JSON input: "
        << e.what() << dendl;
    return -EINVAL;
  }
  return 0;
}

} // anonymous namespace

// 为补链读取一个周期，本地命中时无需更新修订号或反映配置。
int RGWPeriodPuller::pull(const DoutPrefixProvider *dpp, const std::string& period_id, RGWPeriod& period,
			  optional_yield y, rgw::sal::ConfigStore* cfgstore)
{
  // try to read the period from rados
  // 输出对象可能来自上一轮补链，先设置本轮请求的标识。
  period.set_id(period_id);
  // 不指定修订号，按配置存储记录的最新版本读取。
  int r = cfgstore->read_period(dpp, y, period_id, std::nullopt, period);
  // 任意本地读取错误都会进入角色判断。
  if (r < 0) {
    // 元数据主站点自身没有可继续回退的上游。
    if (svc.zone->is_meta_master()) {
      // can't pull if we're the master
      ldpp_dout(dpp, 1) << "metadata master failed to read period "
          << period_id << " from local storage: " << cpp_strerror(r) << dendl;
      return r;
    }
    ldpp_dout(dpp, 14) << "pulling period " << period_id
        << " from master" << dendl;
    // request the period from the master zone
    // 非主站点通过主连接取回本领域指定周期。
    r = pull_period(dpp, svc.zone->get_master_conn(), period_id,
                    svc.zone->get_realm().get_id(), period, y);
    // 远端失败时不尝试创建本地记录。
    if (r < 0) {
      ldpp_dout(dpp, -1) << "failed to pull period " << period_id << dendl;
      return r;
    }
    // write the period to rados as pulled: it keeps the master's id and epoch
    // 排他创建避免覆盖其他拉取者已写入的周期内容。
    constexpr bool exclusive = true;
    r = cfgstore->create_period(dpp, y, exclusive, period);
    // 内容已存在仍须尝试推进最新修订号记录。
    if (r == -EEXIST) {
      r = 0;
    // 其他创建错误阻止发布新的修订号。
    } else if (r < 0) {
      ldpp_dout(dpp, -1) << "failed to store period " << period_id << dendl;
      return r;
    }
    // update latest epoch
    // 周期内容写入之后才更新独立的最新修订号。
    r = cfgstore->update_latest_epoch(dpp, y, period.get_id(), period.get_epoch());
    // 本地已有同等或更新修订时直接成功返回，跳过配置写回。
    if (r == -EEXIST) {
      // already have this epoch (or a more recent one)
      return 0;
    }
    // 更新失败不撤销已创建的周期内容。
    if (r < 0) {
      ldpp_dout(dpp, -1) << "failed to update latest_epoch for period "
          << period_id << dendl;
      return r;
    }
    // reflect period objects if this is the latest version
    // 只有领域当前指向该周期时才将其配置应用到本地。
    if (svc.zone->get_realm().get_current_period() == period_id) {
      // 写回周期配置和站点组，历史周期仅用于补链。
      r = rgw::reflect_period(dpp, y, cfgstore, period);
      // 写回失败原样上报，先前的周期和修订号更新不会回滚。
      if (r < 0) {
        return r;
      }
    }
    ldpp_dout(dpp, 14) << "period " << period_id
        << " pulled and written to local storage" << dendl;
  } else {
    ldpp_dout(dpp, 14) << "found period " << period_id
        << " in local storage" << dendl;
  }
  return 0;
}
