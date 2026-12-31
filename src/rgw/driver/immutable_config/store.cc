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

#include "store.h"
#include "rgw_realm_watcher.h"

namespace rgw::sal {

// 固定站点配置，后续读取只需访问实例自己的副本。
ImmutableConfigStore::ImmutableConfigStore(const RGWZoneGroup& zonegroup,
                                           const RGWZoneParams& zone,
                                           const RGWPeriodConfig& period_config)
    // 按值保存工厂传入的局部对象，工厂返回后不再依赖它们的生命周期。
    : zonegroup(zonegroup), zone(zone), period_config(period_config)
{
}

// Realm
// 默认域映射不可写，无论是否要求排他创建都返回只读错误。
int ImmutableConfigStore::write_default_realm_id(const DoutPrefixProvider* dpp,
                                                 optional_yield y, bool exclusive,
                                                 std::string_view realm_id)
{
  return -EROFS;
}

// 没有可供默认查找的域 ID，失败时不覆盖输出字符串。
int ImmutableConfigStore::read_default_realm_id(const DoutPrefixProvider* dpp,
                                                optional_yield y,
                                                std::string& realm_id)
{
  return -ENOENT;
}

// 删除映射属于修改操作，域缺失也不会让删除成功。
int ImmutableConfigStore::delete_default_realm_id(const DoutPrefixProvider* dpp,
                                                  optional_yield y)
{
  return -EROFS;
}


// 拒绝新增或覆盖域，保持调用者传入的写入句柄不变。
int ImmutableConfigStore::create_realm(const DoutPrefixProvider* dpp,
                                       optional_yield y, bool exclusive,
                                       const RGWRealm& info,
                                       std::unique_ptr<RealmWriter>* writer)
{
  return -EROFS;
}

// 区域携带的域 ID 无法在此解析，站点加载按 ID 追查时会失败。
int ImmutableConfigStore::read_realm_by_id(const DoutPrefixProvider* dpp,
                                           optional_yield y,
                                           std::string_view realm_id,
                                           RGWRealm& info,
                                           std::unique_ptr<RealmWriter>* writer)
{
  return -ENOENT;
}

// 显式指定的域名没有对应记录，站点加载会将查找错误向上传递。
int ImmutableConfigStore::read_realm_by_name(const DoutPrefixProvider* dpp,
                                             optional_yield y,
                                             std::string_view realm_name,
                                             RGWRealm& info,
                                             std::unique_ptr<RealmWriter>* writer)
{
  return -ENOENT;
}

// 未指定域名时，站点加载可据此清除域状态并继续查找本地区域。
int ImmutableConfigStore::read_default_realm(const DoutPrefixProvider* dpp,
                                             optional_yield y,
                                             RGWRealm& info,
                                             std::unique_ptr<RealmWriter>* writer)
{
  return -ENOENT;
}

// 没有域名映射可查，不能用区域组的名称推导域 ID。
int ImmutableConfigStore::read_realm_id(const DoutPrefixProvider* dpp,
                                        optional_yield y, std::string_view realm_name,
                                        std::string& realm_id)
{
  return -ENOENT;
}

// 此后端不提供周期变更通知，调用者能区分不支持通知和写入被拒。
int ImmutableConfigStore::realm_notify_new_period(const DoutPrefixProvider* dpp,
                                                  optional_yield y,
                                                  const RGWPeriod& period)
{
  return -ENOTSUP;
}

// 没有域变更事件源，返回空句柄且不注册回调。
auto ImmutableConfigStore::create_realm_watcher(const DoutPrefixProvider* dpp,
                                                optional_yield y,
                                                const RGWRealm& realm)
  -> std::unique_ptr<RGWRealmWatcher>
{
  return nullptr;
}

// 域集合为空，从任何标记开始枚举都能正常结束。
int ImmutableConfigStore::list_realm_names(const DoutPrefixProvider* dpp,
                                           optional_yield y, const std::string& marker,
                                           std::span<std::string> entries,
                                           ListResult<std::string>& result)
{
  // 清除调用者复用的续查标记，避免重复请求空页。
  result.next.clear();
  // 只返回输入缓冲区的零长视图，旧槽位中的名字不属于本页。
  result.entries = entries.first(0);
  return 0;
}


// Period
// 固定的周期参数不接受通过创建周期来替换。
int ImmutableConfigStore::create_period(const DoutPrefixProvider* dpp,
                                        optional_yield y, bool exclusive,
                                        const RGWPeriod& info)
{
  return -EROFS;
}

// 没有周期记录，指定版本或省略版本都无法读取。
int ImmutableConfigStore::read_period(const DoutPrefixProvider* dpp,
                                      optional_yield y, std::string_view period_id,
                                      std::optional<uint32_t> epoch, RGWPeriod& info)
{
  return -ENOENT;
}

// 删除周期先受只读限制，不检查给定 ID 是否存在。
int ImmutableConfigStore::delete_period(const DoutPrefixProvider* dpp,
                                        optional_yield y,
                                        std::string_view period_id)
{
  return -EROFS;
}

// 可单独读取周期参数并不意味着存在可列出的周期 ID。
int ImmutableConfigStore::list_period_ids(const DoutPrefixProvider* dpp,
                                          optional_yield y, const std::string& marker,
                                          std::span<std::string> entries,
                                          ListResult<std::string>& result)
{
  // 没有更多周期 ID，清空上次调用留下的标记。
  result.next.clear();
  // 以空视图表示本页无 ID，无需改写调用者的数组。
  result.entries = entries.first(0);
  return 0;
}

// 不能通过推进最新版本号发布周期，传入的版本值不会生效。
int ImmutableConfigStore::update_latest_epoch(const DoutPrefixProvider* dpp, optional_yield y,
                                              std::string_view period_id, uint32_t epoch)
{
  return -EROFS;
}


// ZoneGroup

// 读取区域组时可按接口约定返回句柄，所有修改在实际调用时被拒绝。
class ImmutableZoneGroupWriter : public ZoneGroupWriter {
 public:
  // 调用方对区域组副本的成员调整无法写回配置。
  int write(const DoutPrefixProvider* dpp, optional_yield y,
            const RGWZoneGroup& info) override
  {
    return -EROFS;
  }
  // 拒绝重命名，也不改动调用方持有的区域组名称。
  int rename(const DoutPrefixProvider* dpp, optional_yield y,
             RGWZoneGroup& info, std::string_view new_name) override
  {
    return -EROFS;
  }
  // 删除请求不会使后续查找失去这份区域组。
  int remove(const DoutPrefixProvider* dpp, optional_yield y) override
  {
    return -EROFS;
  }
};

// 拒绝设置默认区域组，排他标志不会触发存在性检查。
int ImmutableConfigStore::write_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                                     optional_yield y, bool exclusive,
                                                     std::string_view realm_id,
                                                     std::string_view zonegroup_id)
{
  return -EROFS;
}

// 查询默认区域组 ID 时区分全局默认值和指定域的默认值。
int ImmutableConfigStore::read_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                                    optional_yield y,
                                                    std::string_view realm_id,
                                                    std::string& zonegroup_id)
{
  // 指定域没有独立映射，提前返回以保留原输出值。
  if (!realm_id.empty()) {
    return -ENOENT;
  }
  // 空域直接取构造时传入的区域组 ID。
  zonegroup_id = zonegroup.id;
  return 0;
}

// 不允许解除默认区域组映射，即使指定的域没有记录。
int ImmutableConfigStore::delete_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                                      optional_yield y,
                                                      std::string_view realm_id)
{
  return -EROFS;
}


// 缺少默认组时，上层的排他补建也会得到只读错误。
int ImmutableConfigStore::create_zonegroup(const DoutPrefixProvider* dpp,
                                           optional_yield y, bool exclusive,
                                           const RGWZoneGroup& info,
                                           std::unique_ptr<ZoneGroupWriter>* writer)
{
  return -EROFS;
}

// 按区域组 ID 取副本，避免把其他组的请求导向本地配置。
int ImmutableConfigStore::read_zonegroup_by_id(const DoutPrefixProvider* dpp,
                                               optional_yield y,
                                               std::string_view zonegroup_id,
                                               RGWZoneGroup& info,
                                               std::unique_ptr<ZoneGroupWriter>* writer)
{
  // 唯一候选的 ID 不符时，两个输出参数都保持原值。
  if (zonegroup_id != zonegroup.id) {
    return -ENOENT;
  }

  // 将成员表和放置规则一起复制给调用方。
  info = zonegroup;

  // 仅在提供句柄输出位置时分配对象，由调用者独占。
  if (writer) {
    *writer = std::make_unique<ImmutableZoneGroupWriter>();
  }
  return 0;
}
// 站点加载可按显式组名或约定的默认组名选择本地组。
int ImmutableConfigStore::read_zonegroup_by_name(const DoutPrefixProvider* dpp,
                                                 optional_yield y,
                                                 std::string_view zonegroup_name,
                                                 RGWZoneGroup& info,
                                                 std::unique_ptr<ZoneGroupWriter>* writer)
{
  // 名称不匹配就报告缺失，不能因只有一个组而忽略名称。
  if (zonegroup_name != zonegroup.name) {
    return -ENOENT;
  }

  // 调用者可在副本上查找本地区域或调整成员。
  info = zonegroup;

  // 请求写入句柄的调用方能继续调用写接口并收到只读错误。
  if (writer) {
    *writer = std::make_unique<ImmutableZoneGroupWriter>();
  }
  return 0;
}

// 直接读取默认组时忽略域 ID，传入非空值也能取得完整区域组。
int ImmutableConfigStore::read_default_zonegroup(const DoutPrefixProvider* dpp,
                                                 optional_yield y,
                                                 std::string_view realm_id,
                                                 RGWZoneGroup& info,
                                                 std::unique_ptr<ZoneGroupWriter>* writer)
{
  // 直接复制唯一的组，成员是否包含本地区域由站点加载方检查。
  info = zonegroup;

  // 纯读取可传空指针，要求写回时才交付只读句柄。
  if (writer) {
    *writer = std::make_unique<ImmutableZoneGroupWriter>();
  }
  return 0;
}

// 按字典序列出唯一的区域组名，续查从上次返回的名字之后开始。
int ImmutableConfigStore::list_zonegroup_names(const DoutPrefixProvider* dpp,
                                               optional_yield y, const std::string& marker,
                                               std::span<std::string> entries,
                                               ListResult<std::string>& result)
{
  // 标记可能就是结果中的 next，先比较再更新，等于组名时不重复返回。
  if (marker < zonegroup.name) {
    // 命中时直接写第一个槽位，调用者必须提供非空缓冲区。
    entries[0] = zonegroup.name;
    // 以本次组名作为续查标记，下一次用它查询会得到空页。
    result.next = zonegroup.name;
    // 只暴露刚写入的一个名字，视图借用调用者的存储。
    result.entries = entries.first(1);
  } else {
    // 标记已到达或越过唯一组名，清空标记使调用方结束翻页。
    result.next.clear();
    // 空页不再引用上一页的有效条目。
    result.entries = entries.first(0);
  }
  return 0;
}

// Zone

// 区域读取成功后可取得这个句柄，但它不持有可修改的区域参数。
class ImmutableZoneWriter : public ZoneWriter {
 public:
  // 拒绝写回区域副本中的池配置等变更。
  int write(const DoutPrefixProvider* dpp, optional_yield y,
            const RGWZoneParams& info) override
  {
    return -EROFS;
  }
  // 改名失败时保留传入的区域名称。
  int rename(const DoutPrefixProvider* dpp, optional_yield y,
             RGWZoneParams& info, std::string_view new_name) override
  {
    return -EROFS;
  }
  // 不允许删除本地区域，后续读取仍可命中。
  int remove(const DoutPrefixProvider* dpp, optional_yield y) override
  {
    return -EROFS;
  }
};

// 无法为域设置另一个默认区域，排他与覆盖两种请求都被拒绝。
int ImmutableConfigStore::write_default_zone_id(const DoutPrefixProvider* dpp,
                                                optional_yield y, bool exclusive,
                                                std::string_view realm_id,
                                                std::string_view zone_id)
{
  return -EROFS;
}

// 默认区域 ID 查询与完整默认区域读取采用相反的空值判断。
int ImmutableConfigStore::read_default_zone_id(const DoutPrefixProvider* dpp,
                                               optional_yield y,
                                               std::string_view realm_id,
                                               std::string& zone_id)
{
  // 这里在域 ID 为空时返回缺失，保留调用者原有的区域 ID。
  if (realm_id.empty()) {
    return -ENOENT;
  }
  // 任何非空域 ID 都会得到同一区域 ID，未校验归属关系。
  zone_id = zone.id;
  return 0;
}

// 删除默认区域映射始终报只读错误，不按域 ID 判定是否存在。
int ImmutableConfigStore::delete_default_zone_id(const DoutPrefixProvider* dpp,
                                                 optional_yield y,
                                                 std::string_view realm_id)
{
  return -EROFS;
}


// 按名查找失败后的排他创建也不能为此实例添加区域。
int ImmutableConfigStore::create_zone(const DoutPrefixProvider* dpp,
                                      optional_yield y, bool exclusive,
                                      const RGWZoneParams& info,
                                      std::unique_ptr<ZoneWriter>* writer)
{
  return -EROFS;
}

// 通过唯一的区域 ID 选择本地参数。
int ImmutableConfigStore::read_zone_by_id(const DoutPrefixProvider* dpp,
                                          optional_yield y,
                                          std::string_view zone_id,
                                          RGWZoneParams& info,
                                          std::unique_ptr<ZoneWriter>* writer)
{
  // 找不到指定 ID 时直接退出，不分配句柄也不覆盖参数。
  if (zone_id != zone.id) {
    return -ENOENT;
  }

  // 复制区域参数，调用者对池映射的修改只影响自己的副本。
  info = zone;

  // 按需返回由调用者管理的句柄，实际写入会被拒绝。
  if (writer) {
    *writer = std::make_unique<ImmutableZoneWriter>();
  }
  return 0;
}

// 无域站点可用此入口按名称读取约定的默认区域。
int ImmutableConfigStore::read_zone_by_name(const DoutPrefixProvider* dpp,
                                            optional_yield y,
                                            std::string_view zone_name,
                                            RGWZoneParams& info,
                                            std::unique_ptr<ZoneWriter>* writer)
{
  // 只匹配区域名，传入不同的名称不会自动选中本地区域。
  if (zone_name != zone.name) {
    return -ENOENT;
  }

  // 将命中的参数复制给调用者，供后续按区域 ID 检查组成员关系。
  info = zone;

  // 站点加载只要参数，可传空指针跳过句柄分配。
  if (writer) {
    *writer = std::make_unique<ImmutableZoneWriter>();
  }
  return 0;
}

// 完整默认区域只在未指定域时提供。
int ImmutableConfigStore::read_default_zone(const DoutPrefixProvider* dpp,
                                            optional_yield y,
                                            std::string_view realm_id,
                                            RGWZoneParams& info,
                                            std::unique_ptr<ZoneWriter>* writer)
{
  // 指定域时即使能查到默认区域 ID，也无法在此取得完整参数。
  if (!realm_id.empty()) {
    return -ENOENT;
  }

  // 空域直接复制参数，不经过会拒绝空域的 ID 查询。
  info = zone;

  // 需要写入接口时交付独立句柄，配置副本仍无法写回。
  if (writer) {
    *writer = std::make_unique<ImmutableZoneWriter>();
  }
  return 0;
}

// 枚举区域配置名称，调用者可再按名读取对应的池参数。
int ImmutableConfigStore::list_zone_names(const DoutPrefixProvider* dpp,
                                          optional_yield y, const std::string& marker,
                                          std::span<std::string> entries,
                                          ListResult<std::string>& result)
{
  // 只有严格排在标记后的区域名才进入本页。
  if (marker < zone.name) {
    // 调用者须至少留出一个字符串槽位，这里不检查容量。
    entries[0] = zone.name;
    // 返回的名字兼作下次查询的排他起点，不保证后面还有区域。
    result.next = zone.name;
    // 结果视图只包含首个槽位，其有效期受输入缓冲区限制。
    result.entries = entries.first(1);
  } else {
    // 相等或已越过区域名时清空标记，通知枚举循环停止。
    result.next.clear();
    // 将有效范围缩为零，防止调用者再次处理旧名称。
    result.entries = entries.first(0);
  }
  return 0;
}


// PeriodConfig
// 区域服务没有当前周期时，可单独加载本地配额和限流配置。
int ImmutableConfigStore::read_period_config(const DoutPrefixProvider* dpp,
                                             optional_yield y,
                                             std::string_view realm_id,
                                             RGWPeriodConfig& info)
{
  // 指定域时报告缺失，区域服务启动允许该错误并保留原配置。
  if (!realm_id.empty()) {
    return -ENOENT;
  }

  // 空域取得构造时保存的参数，无需查找周期 ID 或版本。
  info = period_config;
  return 0;
}

// 无论是首次设置还是覆盖，周期参数都不能通过此接口改变。
int ImmutableConfigStore::write_period_config(const DoutPrefixProvider* dpp,
                                              optional_yield y, bool exclusive,
                                              std::string_view realm_id,
                                              const RGWPeriodConfig& info)
{
  return -EROFS;
}


// 供 JSON 配置后端把已检查的站点参数交给 SAL。
/// ImmutableConfigStore factory function
auto create_immutable_config_store(const DoutPrefixProvider* dpp,
                                   const RGWZoneGroup& zonegroup,
                                   const RGWZoneParams& zone,
                                   const RGWPeriodConfig& period_config)
  -> std::unique_ptr<ConfigStore>
{
  // 构造时复制参数并将实例所有权交给调用者，此处不再读取配置文件。
  return std::make_unique<ImmutableConfigStore>(zonegroup, zone, period_config);
}

} // namespace rgw::sal
