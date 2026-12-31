// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <optional>

#include "common/errno.h"

#include "rgw_zone.h"
#include "rgw_realm_watcher.h"
#include "rgw_meta_sync_status.h"
#include "rgw_sal_config.h"
#include "rgw_string.h"

#include "services/svc_zone.h"
#include "services/svc_sys_obj.h"

#include "common/ceph_json.h"
#include "common/Formatter.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

namespace rgw_zone_defaults {

// 领域信息对象以此为前缀，后接领域标识。
std::string realm_info_oid_prefix = "realms.";
// 名称索引使用独立前缀，避免和按标识寻址的信息对象混用。
std::string realm_names_oid_prefix = "realms_names.";
// 默认领域的指向保存在单独的对象中。
std::string default_realm_info_oid = "default.realm";
// 未指定领域根池时从该池定位领域对象。
std::string RGW_DEFAULT_REALM_ROOT_POOL = "rgw.root";

}

using namespace std;
using namespace rgw_zone_defaults;

// 根据进程配置选择领域元数据所在的存储池。
rgw_pool RGWRealm::get_pool(CephContext *cct) const
{
  // 空配置表示沿用内置根池名。
  if (cct->_conf->rgw_realm_root_pool.empty()) {
    return rgw_pool(RGW_DEFAULT_REALM_ROOT_POOL);
  }
  // 显式池名优先于默认值。
  return rgw_pool(cct->_conf->rgw_realm_root_pool);
}

// 新旧格式在这里共用同一信息对象前缀。
const string& RGWRealm::get_info_oid_prefix(bool old_format) const
{
  return realm_info_oid_prefix;
}

// 按领域标识派生控制对象名，供同一领域的网关监听变更。
string RGWRealm::get_control_oid() const
{
  // 追加控制后缀，将通知地址与信息对象本身区分开。
  return get_info_oid_prefix() + id + ".control";
}


// 在当前周期查找指定区域，用返回码和命中标志分别表达读取结果与成员关系。
int RGWRealm::find_zone(const DoutPrefixProvider *dpp,
                        const rgw_zone_id& zid,
                        RGWPeriod *pperiod,
                        RGWZoneGroup *pzonegroup,
                        bool *pfound,
                        rgw::sal::ConfigStore* cfgstore,
                        optional_yield y) const
{
  // 调用方须提供有效的命中标志，读取失败也会写回。
  auto& found = *pfound;

  // 先清除上次命中状态，避免读取出错时沿用旧结果。
  found = false;

  RGWPeriod period;
  // 固定当前周期标识，版本留空以读取该周期最新版本，并透传调用方的让出上下文。
  int r = cfgstore->read_period(dpp, y, current_period, std::nullopt, period);
  // 配置读取失败时保留底层错误码，两个对象输出均不更新。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "WARNING: period init failed: " << cpp_strerror(-r) << " ... skipping" << dendl;
    return r;
  }

  // 按区域标识检索周期映射，只有命中才会写入所属区域组。
  found = period.find_zone(dpp, zid, pzonegroup, y);
  // 命中时调用方还须提供周期输出，以便与区域组一起使用。
  if (found) {
    // 复制本次查找所用快照，避免再次读取时版本已经变化。
    *pperiod = period;
  }
  // 未找到区域也返回零，调用方仍须检查命中标志。
  return 0;
}

list<RGWRealm> RGWRealm::generate_test_instances()
{
  list<RGWRealm> o;
  o.emplace_back();
  o.emplace_back();
  return o;
}

// 领域查询响应只输出领域身份和当前周期引用，周期内容另行读取。
void RGWRealm::dump(Formatter *f) const
{
  // 同时给出稳定标识和可读名称，便于按不同方式定位领域。
  encode_json("id", id , f);
  encode_json("name", name , f);
  // 此处输出周期标识，随后的代次属于领域本身。
  encode_json("current_period", current_period, f);
  encode_json("epoch", epoch, f);
}


// 从领域的协议字段恢复本地对象，解码本身不触发配置重载。
void RGWRealm::decode_json(JSONObj *obj)
{
  // 分别恢复领域标识与名称，名称不参与控制对象名的拼接。
  JSONDecoder::decode_json("id", id, obj);
  JSONDecoder::decode_json("name", name, obj);
  // 读取当前周期引用及领域代次，周期内部版本需从周期对象取得。
  JSONDecoder::decode_json("current_period", current_period, obj);
  JSONDecoder::decode_json("epoch", epoch, obj);
}

