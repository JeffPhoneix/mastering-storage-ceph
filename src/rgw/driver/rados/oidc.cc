// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "oidc.h"

#include <limits>

#include "account.h"
#include "oidcs.h"
#include "common/errno.h"
#include "rgw_account.h"
#include "rgw_common.h"
#include "rgw_metadata.h"
#include "rgw_metadata_lister.h"
#include "rgw_oidc_provider.h"
#include "rgw_string.h"
#include "rgw_tools.h"
#include "rgw_zone.h"
#include "svc_mdlog.h"

namespace rgwrados::oidc {

// OIDCProviderInfo is stored in rados objects named "{tenant}oidc_url.{url}"
// 租户放在这段固定文本之前，跨租户列举时无法用它作统一开头。
static constexpr std::string_view oidc_url_oid_prefix = "oidc_url.";

// Metadata keys use '$' as separator: "{tenant}${url}"
// 元数据条目用单字符分隔租户与网址，区别于池内对象名。
static constexpr char metadata_key_separator = '$';

// Build the rados oid from tenant and url
// 拼出读取和删除共用的对象名，网址须已采用存储形式。
static std::string
get_oidc_oid(std::string_view tenant, std::string_view url)
{
  return string_cat_reserve(tenant, oidc_url_oid_prefix, url);
}

// Build the metadata key from tenant and url
// 用同一个条目键关联元数据日志与处理器查询。
std::string
get_oidc_metadata_key(std::string_view tenant, std::string_view url)
{
  return string_cat_reserve(
      tenant, std::string_view(&metadata_key_separator, 1), url);
}

// Parse metadata key "{tenant}${url}" into tenant and url
// 将管理器传来的条目拆成可直接寻址的两部分。
void
parse_oidc_metadata_key(
    const std::string& key,
    std::string& tenant,
    std::string& url)
{
  // 只匹配首个分隔符，保留网址中后续的同名字符。
  auto pos = key.find(metadata_key_separator);
  // 缺少分隔符时清空租户，整条键作为网址。
  if (pos == std::string::npos) {
    tenant.clear();
    url = key;
  } else {
    tenant = key.substr(0, pos);
    url = key.substr(pos + 1);
  }
}

// Convert rados oid "{tenant}oidc_url.{url}" to metadata key "{tenant}${url}"
// 将池扫描得到的对象名还原成管理器能再次解析的键。
static std::string
oid_to_metadata_key(const std::string& oid)
{
  // 以首次出现的固定文本为界，之前的部分允许为空。
  auto pos = oid.find(oidc_url_oid_prefix);
  // 找不到标记时保留原值，正常枚举已提前过滤这种对象。
  if (pos == std::string::npos) {
    return oid; // shouldn't happen
  }
  std::string tenant = oid.substr(0, pos);
  std::string url = oid.substr(pos + oidc_url_oid_prefix.size());
  // 重新组装时沿用日志键的分隔规则。
  return get_oidc_metadata_key(tenant, url);
}

// 定位区域的提供商主对象，账户目录则由账户池承载。
static rgw_raw_obj
get_oidc_obj(
    const RGWZoneParams& zone,
    std::string_view tenant,
    std::string_view url)
{
  return {zone.oidc_pool, get_oidc_oid(tenant, url)};
}


// 按租户与存储用网址直接读取提供商，无须先查目录。
int
read(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    RGWSI_SysObj& sysobj,
    const RGWZoneParams& zone,
    std::string_view tenant,
    std::string_view url,
    RGWOIDCProviderInfo& info,
    ceph::real_time* pmtime,
    RGWObjVersionTracker* pobjv)
{
  // 此处不会再次去除网址前缀，调用方须传入与写入时相同的键。
  const rgw_raw_obj& obj = get_oidc_obj(zone, tenant, url);

  bufferlist bl;
  // 需要导出元数据时可一并接收修改时间和读版本。
  int r = rgw_get_system_obj(
      &sysobj, obj.pool, obj.oid, bl, pobjv,
      pmtime, y, dpp);
  // 保留缺项错误，让账户枚举能够跳过残留目录项。
  if (r < 0) {
    return r;
  }

  try {
    auto p = bl.cbegin();
    // 从主记录还原完整配置，目录中的名称无法替代这一步。
    decode(info, p);
  } catch (const buffer::error&) {
    ldpp_dout(
        dpp, 0) << "ERROR: failed to decode OIDC provider info from pool: "
                      << obj.pool << ": " << obj.oid << dendl;
    // 数据损坏与记录缺失分开返回，列举时不能静默跳过损坏项。
    return -EIO;
  }

  return 0;
}

// 写入提供商配置后维护账户目录，并按需记录完成日志。
int
write(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    RGWSI_SysObj& sysobj,
    RGWSI_MDLog* mdlog,
    librados::Rados& rados,
    const RGWZoneParams& zone,
    const RGWOIDCProviderInfo& info,
    ceph::real_time mtime,
    bool exclusive,
    RGWObjVersionTracker* objv)
{
  // 只对寻址用的网址去前缀，编码时仍保留传入的完整配置。
  const std::string url = url_remove_prefix(info.provider_url);
  const rgw_raw_obj obj = get_oidc_obj(zone, info.tenant, url);

  bufferlist bl;
  // 将原始提供商信息作为主对象内容。
  encode(info, bl);

  // 主写遵循调用者给出的排他标志、版本条件和修改时间。
  int r = rgw_put_system_obj(
      dpp, &sysobj, obj.pool, obj.oid,
      bl, exclusive, objv, mtime, y);
  // 主写失败时既不更新目录也不追加完成日志。
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write OIDC provider obj " << obj.oid
        << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 仅在租户字段符合账户 ID 格式时维护账户资源条目。
  if (rgw::account::validate_id(info.tenant)) {
    // link the OIDC provider to its account
    // 账户资源列表位于另一个池对象，需单独提交。
    const auto& oidcs = account::get_oidcs_obj(zone, info.tenant);
    // 允许覆盖已有条目，新增数量上限取无符号整数最大值。
    r = oidcs::add(
        dpp, y, rados, oidcs, info, false,
        std::numeric_limits<uint32_t>::max());
    // 挂接失败只告警，后续仍可能记录完成并返回成功。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "WARNING: could not link OIDC provider to account "
          << info.tenant << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }

  // record in the mdlog on success
  // 没有日志服务时直接以主写成功结束。
  if (mdlog) {
    // 用去前缀后的网址构造日志键，使同步读取能找到同一主对象。
    const std::string oidc_key = get_oidc_metadata_key(info.tenant, url);
    // 传播日志写入结果，日志失败不会撤销已写入的配置。
    return mdlog->complete_entry(dpp, y, "oidc", oidc_key, objv);
  }
  return 0;
}

// 按存储键删除配置，随后尝试解绑账户并记录变更。
int
remove(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    RGWSI_SysObj& sysobj,
    RGWSI_MDLog* mdlog,
    librados::Rados& rados,
    const RGWZoneParams& zone,
    std::string_view tenant,
    std::string_view url,
    RGWObjVersionTracker* objv)
{
  // 先以同一个网址生成日志键和池内地址，删除路径不再去前缀。
  const std::string oidc_key = get_oidc_metadata_key(tenant, url);
  const rgw_raw_obj obj = get_oidc_obj(zone, tenant, url);

  // delete OIDC provider info
  // 传入版本跟踪器时可按版本删除，普通 SAL 删除也可省略它。
  int r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid, objv, y);
  // 连主对象缺失也会直接返回，不再尝试清理目录。
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to remove OIDC provider obj "
        << obj.oid << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 普通租户没有账户目录，跳过解绑步骤。
  if (rgw::account::validate_id(tenant)) {
    // unlink the OIDC provider from its account
    // 从账户池找到保存该账户网址列表的对象。
    const auto& oidcs = account::get_oidcs_obj(zone, std::string(tenant));
    // 仅删除当前网址条目，由对象类同步维护目录计数。
    r = oidcs::remove(dpp, y, rados, oidcs, url);
    // 解绑失败可能留下悬空条目，账户枚举会在回查时跳过缺项。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not unlink OIDC provider from account "
          << tenant << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }

  // record in the mdlog on success
  // 如果启用日志服务则继续报告删除完成，即使目录清理失败。
  if (mdlog) {
    // 返回日志操作状态，此时主对象已经删除。
    return mdlog->complete_entry(dpp, y, "oidc", oidc_key, objv);
  }
  return 0;
}

// 根据租户标识选择账户目录或按前缀扫描主对象。
int
list(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    RGWSI_SysObj& sysobj,
    librados::Rados& rados,
    const RGWZoneParams& zone,
    std::string_view tenant,
    std::vector<RGWOIDCProviderInfo>& providers)
{
  // Use optimized account index if tenant is an account
  // 账户直接使用专用目录，目录缺项时不会回退到扫池。
  if (rgw::account::validate_id(tenant)) {
    return list_account_oidcs(dpp, y, sysobj, rados, zone, tenant, providers);
  }

  // Prefix format: "{tenant}oidc_url." to match original implementation
  // 普通租户使用租户名与固定文本拼出的完整前缀。
  std::string prefix = string_cat_reserve(tenant, oidc_url_oid_prefix);
  auto& pool = zone.oidc_pool;

  // List all objects with the tenant prefix
  // 枚举操作引用池实例，池须覆盖整个分页循环。
  auto listing = sysobj.get_pool(pool);
  auto op = listing.op();
  // 从空游标开始扫描，初始化失败时还没有读取配置。
  int r = op.init(dpp, "", prefix);
  if (r < 0) {
    return r;
  }

  // 结果向量在循环外创建，下一轮取页前这里没有清空它。
  std::vector<std::string> oids;
  bool truncated = false;
  // 只要底层报告截断就继续使用同一游标。
  do {
    // 底层按向量现有长度判断一千项上限，满页后再次调用可能无法推进。
    r = op.get_next(dpp, 1000, &oids, &truncated);
    // 池迭代已到末尾时按成功结束。
    if (r == -ENOENT) {
      return 0;
    }
    // 其他扫描错误直接上报，已追加的提供商仍留在输出中。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: listing OIDC providers in pool "
          << pool << " with prefix " << prefix << ": " << cpp_strerror(r) <<
 dendl;
      return r;
    }

    // 遍历当前向量中的全部对象名，逐个读取完整配置。
    for (const auto& oid : oids) {
      bufferlist bl;
      // 已有池内对象名，可直接读取，无须再拆分租户和网址。
      r = rgw_get_system_obj(&sysobj, pool, oid, bl, nullptr, nullptr, y, dpp);
      // 普通租户扫描时若对象在回查前消失，缺项也会中断列举。
      if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to read OIDC provider " << oid
            << ": " << cpp_strerror(r) << dendl;
        return r;
      }

      RGWOIDCProviderInfo info;
      try {
        auto iter = bl.cbegin();
        // 只有成功解码的配置才会进入返回列表。
        decode(info, iter);
      } catch (const buffer::error& err) {
        ldpp_dout(dpp, 0) << "ERROR: failed to decode OIDC provider info from "
            << oid << dendl;
        // 无法解析的提供商记录使整次枚举返回读错误。
        return -EIO;
      }

      // 逐项转入调用方容器，失败时不会整体回滚。
      providers.push_back(std::move(info));
    }
  } while (truncated);

  return 0;
}

// 只取账户目录中的一页网址，不读取提供商配置。
int
list_oidc_urls(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    librados::Rados& rados,
    const RGWZoneParams& zone,
    std::string_view account_id,
    std::string_view marker,
    uint32_t max_items,
    std::vector<std::string>& urls,
    std::string& next_marker)
{
  // 以账户 ID 定位网址集合，分页不扫描整个提供商池。
  const rgw_raw_obj obj = account::get_oidcs_obj(zone, account_id);
  // 将扫描上限和续列键交给资源目录，保留其原始返回状态。
  return oidcs::list(dpp, y, rados, obj, marker, max_items, urls, next_marker);
}

// 逐页读取账户网址目录，再按每个网址加载完整配置。
int
list_account_oidcs(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    RGWSI_SysObj& sysobj,
    librados::Rados& rados,
    const RGWZoneParams& zone,
    std::string_view account_id,
    std::vector<RGWOIDCProviderInfo>& providers)
{
  // Use the account index to get OIDC provider URLs
  std::vector<std::string> urls;
  // 初始空键表示从目录头开始，后续使用上页返回的扫描键。
  std::string marker;
  std::string next_marker;

  do {
    // 目录接口会追加结果，每轮先清空上一页的网址。
    urls.clear();
    // 每次请求最多一千条资源，实际进度由返回的末键决定。
    int r = list_oidc_urls(dpp, y, rados, zone, account_id, marker,
                           1000, urls, next_marker);
    // 无法取得目录页时中止，不尝试按租户前缀重扫。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to list OIDC provider URLs for account "
          << account_id << ": " << cpp_strerror(r) << dendl;
      return r;
    }

    // 每条目录记录仅提供寻址信息，仍须逐个读取主对象。
    for (const auto& url : urls) {
      RGWOIDCProviderInfo info;
      // 用条目中的网址原文回查，不能以可能被转为小写的游标替代。
      r = read(dpp, y, sysobj, zone, account_id, url, info);
      // 允许目录滞后于删除，主记录缺失只跳过当前网址。
      if (r == -ENOENT) {
        // OIDC provider was deleted, skip it
        ldpp_dout(dpp, 10) << "OIDC provider " << url << " not found, skipping" << dendl;
        continue;
      }
      // 存储或解码错误仍会中断本次列举。
      if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to read OIDC provider " << url
            << ": " << cpp_strerror(r) << dendl;
        return r;
      }
      // 只追加实际读到的配置，保留之前各页的结果。
      providers.push_back(std::move(info));
    }

    // 非空末页也可能带键，继续取到空标记才停止。
    marker = next_marker;
  } while (!next_marker.empty());

  return 0;
}


// 将提供商快照适配为元数据管理器使用的带版本对象。
class MetadataObject : public RGWMetadataObject {
  // 对象持有配置副本，不依赖读取函数的局部变量。
  RGWOIDCProviderInfo info;

public:
  // 保留与这份配置对应的版本和修改时间。
  MetadataObject(
      const RGWOIDCProviderInfo& info,
      const obj_version& v,
      real_time m)
    : RGWMetadataObject(v, m), info(info)
  {
  }

  // 把配置字段写入元数据的数据部分。
  void
  dump(Formatter* f) const override
  {
    info.dump(f);
  }

  // 导入时借出内部配置以确定实际写入位置。
  RGWOIDCProviderInfo&
  get_oidc_info()
  {
    return info;
  }
};

// 跨租户扫描提供商池并转换成元数据条目。
class MetadataLister : public RGWMetadataLister {
public:
  using RGWMetadataLister::RGWMetadataLister;

  // 在取页之后过滤对象，输出数量可能小于底层扫描数量。
  void
  filter_transform(
      std::vector<std::string>& oids,
      std::list<std::string>& keys) override
  {
    // convert oid format "{tenant}oidc_url.{url}" to metadata key "{tenant}${url}"
    // filter out any objects that don't contain "oidc_url."
    // 对每个对象名检查租户之后可能出现的标记。
    for (const auto& oid : oids) {
      // 这里只要求包含固定文本，不要求它位于对象名起始处。
      if (oid.find(oidc_url_oid_prefix) != std::string::npos) {
        // 用转换后的条目供管理器按键回查。
        keys.push_back(oid_to_metadata_key(oid));
      }
    }
  }
};

// 将提供商元数据接入统一的读写、删除及列键接口。
class MetadataHandler : public RGWMetadataHandler {
  // 客户端负责提交账户资源目录操作。
  librados::Rados& rados;
  // 系统对象服务用于读写提供商主记录并枚举池对象。
  RGWSI_SysObj& sysobj;
  // 写入和删除通过此服务上报完成日志。
  RGWSI_MDLog& mdlog;
  // 区域配置决定提供商池与账户池的位置。
  const RGWZoneParams& zone;

public:
  // 处理器借用各项服务，创建者须维持其生命周期。
  MetadataHandler(
      librados::Rados& rados,
      RGWSI_SysObj& sysobj,
      RGWSI_MDLog& mdlog,
      const RGWZoneParams& zone)
    : rados(rados), sysobj(sysobj), mdlog(mdlog), zone(zone)
  {
  }

  // 该注册类型与完成日志使用的分区名一致。
  std::string
  get_type() final { return "oidc"; }

  // 把输入数据转换为管理器持有的提供商快照。
  RGWMetadataObject*
  get_meta_obj(
      JSONObj* jo,
      const obj_version& objv,
      const ceph::real_time& mtime) override
  {
    RGWOIDCProviderInfo info;

    try {
      // 按提供商格式读取字段，格式错误时返回空指针。
      info.decode_json(jo);
    } catch (JSONDecoder::err& e) {
      return nullptr;
    }

    // 复制解码结果，管理器调用写入后负责释放包装对象。
    return new MetadataObject(info, objv, mtime);
  }

  // 从条目键恢复主对象位置并导出带版本的配置。
  int
  get(
      std::string& entry,
      RGWMetadataObject** obj,
      optional_yield y,
      const DoutPrefixProvider* dpp) override
  {
    std::string tenant;
    std::string url;
    // 这里解析的是条目内的租户分隔符，类型已由管理器剥离。
    parse_oidc_metadata_key(entry, tenant, url);

    RGWOIDCProviderInfo info;
    ceph::real_time mtime;
    RGWObjVersionTracker objv;
    // 同时获取实际修改时间和读版本，读取失败不交付对象。
    int ret = read(dpp, y, sysobj, zone, tenant, url, info, &mtime, &objv);
    if (ret < 0) {
      return ret;
    }

    // 管理器删除前也会从这个快照取得读版本。
    *obj = new MetadataObject(info, objv.read_version, mtime);
    return 0;
  }

  // 导入时依据载荷中的租户和网址寻址，此处没有与条目键比对。
  int
  put(
      std::string& entry,
      RGWMetadataObject* obj,
      RGWObjVersionTracker& objv_tracker,
      optional_yield y,
      const DoutPrefixProvider* dpp,
      RGWMDLogSyncType type,
      bool from_remote_zone) override
  {
    auto robj = static_cast<MetadataObject*>(obj);
    // 提供商配置决定目标对象，外层修改时间用于保留输入时间。
    auto& info = robj->get_oidc_info();
    auto mtime = robj->get_mtime();

    constexpr bool exclusive = false;
    // 以非排他模式写入并传入日志服务与版本跟踪器。
    int ret = write(
        dpp, y, sysobj, &mdlog, rados, zone,
        info, mtime, exclusive, &objv_tracker);
    // 成功转成已应用状态，主写或日志错误则原样传出。
    return ret < 0 ? ret : STATUS_APPLIED;
  }

  // 用管理器提供的条目和版本执行条件删除。
  int
  remove(
      std::string& entry,
      RGWObjVersionTracker& objv_tracker,
      optional_yield y,
      const DoutPrefixProvider* dpp) override
  {
    std::string tenant;
    std::string url;
    // 删除以条目键为准，分解出主记录所需的租户和网址。
    parse_oidc_metadata_key(entry, tenant, url);

    // 复用解绑与完成日志路径，调用方会收到日志错误。
    return oidc::remove(
        dpp, y, sysobj, &mdlog, rados, zone,
        tenant, url, &objv_tracker);
  }

  // 此类型未实现通用变更接口，传入的回调不会运行。
  int
  mutate(
      const std::string& entry,
      const ceph::real_time& mtime,
      RGWObjVersionTracker* objv_tracker,
      optional_yield y,
      const DoutPrefixProvider* dpp,
      RGWMDLogStatus op_type,
      std::function<int()> f) override
  {
    return -ENOTSUP; // unused
  }

  // 创建跨租户的提供商池游标，实际筛选在读取每页之后进行。
  int
  list_keys_init(
      const DoutPrefixProvider* dpp,
      const std::string& marker,
      void** phandle) override
  {
    const auto& pool = zone.oidc_pool;
    // 枚举器持有池对象，确保内部操作引用在后续分页时仍有效。
    auto lister = std::make_unique<MetadataLister>(sysobj.get_pool(pool));
    // Use empty prefix - we filter by "oidc_url." presence in filter_transform
    // This is needed because OID format is "{tenant}oidc_url.{url}"
    // 以空前缀接收任意租户开头的对象名。
    int ret = lister->init(dpp, marker, "");
    // 初始化失败由局部智能指针回收，调用方拿不到有效句柄。
    if (ret < 0) {
      return ret;
    }
    // 成功后移交给管理器，在完成枚举时统一释放。
    *phandle = lister.release(); // release ownership
    return 0;
  }

  // 返回经类型过滤的一页键，是否续列仍看池扫描状态。
  int
  list_keys_next(
      const DoutPrefixProvider* dpp,
      void* handle,
      int max,
      std::list<std::string>& keys,
      bool* truncated) override
  {
    auto lister = static_cast<RGWMetadataLister*>(handle);
    return lister->get_next(dpp, max, keys, truncated);
  }

  // 经带虚析构的基类指针销毁提供商枚举器。
  void
  list_keys_complete(void* handle) override
  {
    delete static_cast<RGWMetadataLister*>(handle);
  }

  // 续列标记来自原始池游标，与转换后的条目文本无关。
  std::string
  get_marker(void* handle) override
  {
    auto lister = static_cast<RGWMetadataLister*>(handle);
    return lister->get_marker();
  }
};


// 为注册提供商元数据类型创建独占持有的处理器。
auto
create_metadata_handler(
    librados::Rados& rados,
    RGWSI_SysObj& sysobj,
    RGWSI_MDLog& mdlog,
    const RGWZoneParams& zone)
  -> std::unique_ptr<RGWMetadataHandler>
{
  return std::make_unique<MetadataHandler>(rados, sysobj, mdlog, zone);
}

} // rgwrados::oidc

