// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_sal.h"
#include "common/errno.h"
#include "rgw_sal_config.h"
#include "rgw_meta_sync_status.h"
#include "rgw_zone.h"
#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/rgw_sync.h"
#endif

using namespace std;
using namespace rgw_zone_defaults;

// 最新修订号记录使用独立于周期内容的对象名后缀。
std::string period_latest_epoch_info_oid = ".latest_epoch";
// 周期信息对象共用此前缀。
std::string period_info_oid_prefix = "periods.";

#define FIRST_EPOCH 1

// 在本周期保存的站点组快照中查找并复制结果。
int RGWPeriod::get_zonegroup(RGWZoneGroup& zonegroup,
                             const string& zonegroup_id) const
{
  map<string, RGWZoneGroup>::const_iterator iter;
  // 给出编号时只查指定项，查无结果不会改查默认组。
  if (!zonegroup_id.empty()) {
    iter = period_map.zonegroups.find(zonegroup_id);
  } else {
    // 空编号按字面键查找默认站点组。
    iter = period_map.zonegroups.find("default");
  }
  // 命中后才覆盖输出对象。
  if (iter != period_map.zonegroups.end()) {
    zonegroup = iter->second;
    return 0;
  }

  // 查找失败时保留调用者原有的站点组内容。
  return -ENOENT;
}

// 从本地读取元数据同步快照，只有启用相应后端才会调用具体读取接口。
static int read_sync_status(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver, rgw_meta_sync_status *sync_status)
{
  // 未编入对应后端时保留不支持错误。
  int r = -ENOTSUP;
#ifdef WITH_RADOSGW_RADOS
  auto *store = static_cast<rgw::sal::RadosStore*>(driver);
  r = rgw_read_local_meta_sync_status(dpp, store, sync_status);
#endif
  return r;
}

// 主站点变化时，为新周期记录旧周期各元数据分片的同步边界。
int RGWPeriod::update_sync_status(const DoutPrefixProvider *dpp,
                                  rgw::sal::Driver* driver, /* for now */
                                  const RGWPeriod &current_period,
                                  std::ostream& error_stream,
                                  bool force_if_stale)
{
  rgw_meta_sync_status status;
  // 先读本地已保存的同步位置，后续与当前领域代次对照。
  int r = read_sync_status(dpp, driver, &status);
  // 缺少状态记录可按初始快照继续，仍需通过后面的代次检查。
  if (r == -ENOENT) {
    // new zone joining might not have mdlog.sync-status created yet.
    r = 0;
  }
  // 其他读取错误不能靠强制切换选项绕过。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "period failed to read sync status: "
                      << cpp_strerror(-r) << dendl;
    return r;
  }

  // 先在局部向量收集边界，失败时不替换已有同步状态。
  std::vector<std::string> markers;

  // 比较的是切换前的领域代次，不是周期自身的修订号。
  const auto current_epoch = current_period.get_realm_epoch();
  // 全局代次不同意味着不能直接复用这批分片游标。
  if (current_epoch != status.sync_info.realm_epoch) {
    // no sync status markers for the current period
    // 此路径假定本地只可能落后，超前会触发断言。
    ceph_assert(current_epoch > status.sync_info.realm_epoch);
    const int behind = current_epoch - status.sync_info.realm_epoch;
    // 首代以外的落后状态须明确强制才允许继续。
    if (!force_if_stale && current_epoch > 1) {
      error_stream << "ERROR: This zone is " << behind << " period(s) behind "
          "the current master zone in metadata sync. If this zone is promoted "
          "to master, any metadata changes during that time are likely to "
          "be lost.\n"
          "Waiting for this zone to catch up on metadata sync (see "
          "'radosgw-admin sync status') is recommended.\n"
          "To promote this zone to master anyway, add the flag "
          "--yes-i-really-mean-it." << std::endl;
      // 拒绝晋升，让调用方等待追平后重新提交。
      return -EINVAL;
    }
    // empty sync status markers - other zones will skip this period during
    // incremental metadata sync
    // 放行落后状态时按分片数填空串，后续同步会跳过这些旧周期分片。
    markers.resize(status.sync_info.num_shards);
  } else {
    // 只预留容量，实际元素数由下面的分片记录决定。
    markers.reserve(status.sync_info.num_shards);
    // 按分片号顺序追加，按下标读取的一方依赖编号从零连续排列。
    for (auto& i : status.sync_markers) {
      auto& marker = i.second;
      // filter out markers from other periods
      // 全局代次一致也要逐片核实，异代位置不能作为本期上界。
      if (marker.realm_epoch != current_epoch) {
        marker.marker.clear();
      }
      // 空串也占一个位置，以保留该分片的槽位。
      markers.emplace_back(std::move(marker.marker));
    }
  }

  // 一次替换内存中的边界向量，周期对象由上层另行写入。
  std::swap(sync_status, markers);
  return 0;
}

std::list<RGWPeriod> RGWPeriod::generate_test_instances()
{
  std::list<RGWPeriod> o;
  o.emplace_back();
  o.emplace_back();
  return o;
}

// 返回周期对象命名使用的共享前缀。
const string& RGWPeriod::get_info_oid_prefix() const
{
  return period_info_oid_prefix;
}

// 在周期快照中按站点编号查找其所属站点组。
bool RGWPeriod::find_zone(const DoutPrefixProvider *dpp,
                          const rgw_zone_id& zid,
                          RGWZoneGroup *pzonegroup,
                          optional_yield y) const
{
  RGWZoneGroup zg;
  RGWZone zone;

  // 同一次映射查询取回站点及其所在组。
  bool found = period_map.find_zone_by_id(zid, &zg, &zone);
  // 仅在命中时写出站点组，调用方须提供有效输出位置。
  if (found) {
    *pzonegroup = zg;
  }

  return found;
}

// 选择保存周期信息的根池。
rgw_pool RGWPeriod::get_pool(CephContext *cct) const
{
  // 未显式配置池名时使用网关内置默认值。
  if (cct->_conf->rgw_period_root_pool.empty()) {
    return rgw_pool(RGW_DEFAULT_PERIOD_ROOT_POOL);
  }
  // 非空配置直接决定访问的池。
  return rgw_pool(cct->_conf->rgw_period_root_pool);
}

void RGWPeriod::dump(Formatter *f) const
{
  encode_json("id", id, f);
  encode_json("epoch", epoch , f);
  encode_json("predecessor_uuid", predecessor_uuid, f);
  encode_json("sync_status", sync_status, f);
  encode_json("period_map", period_map, f);
  encode_json("master_zonegroup", master_zonegroup, f);
  encode_json("master_zone", master_zone, f);
  encode_json("period_config", period_config, f);
  encode_json("realm_id", realm_id, f);
  encode_json("realm_epoch", realm_epoch, f);
}

// Reads internal fields /from/ JSONObj:
// 解码远端返回的周期身份、交接边界与站点配置。
void RGWPeriod::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj);
  // 周期内修订号用于判断同一标识的内容是否更新。
  JSONDecoder::decode_json("epoch", epoch, obj);
  // 前驱标识用于沿历史向旧周期补齐缺口。
  JSONDecoder::decode_json("predecessor_uuid", predecessor_uuid, obj);
  // 向量下标对应元数据分片号，保存上一周期的停止位置。
  JSONDecoder::decode_json("sync_status", sync_status, obj);
  // 恢复站点拓扑和负责元数据的主站点信息。
  JSONDecoder::decode_json("period_map", period_map, obj);
  JSONDecoder::decode_json("master_zonegroup", master_zonegroup, obj);
  JSONDecoder::decode_json("master_zone", master_zone, obj);
  // 周期配置与所属领域一起恢复，供当前周期写回本地配置。
  JSONDecoder::decode_json("period_config", period_config, obj);
  JSONDecoder::decode_json("realm_id", realm_id, obj);
  // 领域代次决定该周期在历史链中的位置。
  JSONDecoder::decode_json("realm_epoch", realm_epoch, obj);
}

