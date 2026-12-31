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

#pragma once

#include "rgw_sal_config.h"
#include "rgw_zone.h"

namespace rgw::sal {

// 站点加载时从这份只读配置取得放置规则和池参数，对象写入和桶索引更新由其他接口负责。
/// A read-only ConfigStore that serves the given default zonegroup and zone.
class ImmutableConfigStore : public ConfigStore {
 public:
  // 复制三份配置，调用者可在构造后释放原始对象。
  explicit ImmutableConfigStore(const RGWZoneGroup& zonegroup,
                                const RGWZoneParams& zone,
                                const RGWPeriodConfig& period_config);

  // Realm
  // 不允许设置集群默认域，即使只要求在缺失时创建。
  virtual int write_default_realm_id(const DoutPrefixProvider* dpp,
                                     optional_yield y, bool exclusive,
                                     std::string_view realm_id) override;
  // 没有默认域，查询失败时保留调用者的输出值。
  virtual int read_default_realm_id(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string& realm_id) override;
  // 删除默认域映射也按只读写入返回 -EROFS。
  virtual int delete_default_realm_id(const DoutPrefixProvider* dpp,
                                      optional_yield y) override;

  // 拒绝创建域，调用者不会取得新的域写入句柄。
  virtual int create_realm(const DoutPrefixProvider* dpp,
                           optional_yield y, bool exclusive,
                           const RGWRealm& info,
                           std::unique_ptr<RealmWriter>* writer) override;
  // 区域参数中即便带有域 ID，也无法在此解析出域对象。
  virtual int read_realm_by_id(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               std::string_view realm_id,
                               RGWRealm& info,
                               std::unique_ptr<RealmWriter>* writer) override;
  // 显式指定域名时，站点加载会收到 -ENOENT。
  virtual int read_realm_by_name(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 std::string_view realm_name,
                                 RGWRealm& info,
                                 std::unique_ptr<RealmWriter>* writer) override;
  // 未配置域名时，站点可将默认域缺失解释为无域运行。
  virtual int read_default_realm(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 RGWRealm& info,
                                 std::unique_ptr<RealmWriter>* writer) override;
  // 不维护从域名到域 ID 的映射。
  virtual int read_realm_id(const DoutPrefixProvider* dpp,
                            optional_yield y, std::string_view realm_name,
                            std::string& realm_id) override;
  // 不支持向域发布新周期，返回 -ENOTSUP。
  virtual int realm_notify_new_period(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      const RGWPeriod& period) override;
  // 无法订阅域变更，调用者需接受空指针。
  virtual auto create_realm_watcher(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    const RGWRealm& realm)
      -> std::unique_ptr<RGWRealmWatcher> override;
  // 枚举域名成功但结果为空，续查标记也为空。
  virtual int list_realm_names(const DoutPrefixProvider* dpp,
                               optional_yield y, const std::string& marker,
                               std::span<std::string> entries,
                               ListResult<std::string>& result) override;

  // Period
  // 配置中只保存周期参数，不允许创建周期记录。
  virtual int create_period(const DoutPrefixProvider* dpp,
                            optional_yield y, bool exclusive,
                            const RGWPeriod& info) override;
  // 指定版本和查询最新版本都找不到周期。
  virtual int read_period(const DoutPrefixProvider* dpp,
                          optional_yield y, std::string_view period_id,
                          std::optional<uint32_t> epoch, RGWPeriod& info) override;
  // 删除周期按只读错误返回，不区分目标是否存在。
  virtual int delete_period(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            std::string_view period_id) override;
  // 枚举周期 ID 总是返回空的最后一页。
  virtual int list_period_ids(const DoutPrefixProvider* dpp,
                              optional_yield y, const std::string& marker,
                              std::span<std::string> entries,
                              ListResult<std::string>& result) override;
  // 不能通过更新最新版本号切换生效的周期版本。
  virtual int update_latest_epoch(const DoutPrefixProvider* dpp, optional_yield y,
                                  std::string_view period_id, uint32_t epoch) override;

  // ZoneGroup
  // 区域组由构造参数固定，不能另设默认指向。
  virtual int write_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                         optional_yield y, bool exclusive,
                                         std::string_view realm_id,
                                         std::string_view zonegroup_id) override;
  // 仅空域 ID 能查到默认区域组 ID。
  virtual int read_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                        optional_yield y,
                                        std::string_view realm_id,
                                        std::string& zonegroup_id) override;
  // 不允许清除指定域的默认区域组设置。
  virtual int delete_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                          optional_yield y,
                                          std::string_view realm_id) override;

  // 不支持新建或覆盖区域组。
  virtual int create_zonegroup(const DoutPrefixProvider* dpp,
                               optional_yield y, bool exclusive,
                               const RGWZoneGroup& info,
                               std::unique_ptr<ZoneGroupWriter>* writer) override;
  // 按 ID 精确匹配后返回区域组副本，可选的写入句柄只会拒绝修改。
  virtual int read_zonegroup_by_id(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view zonegroup_id,
                                   RGWZoneGroup& info,
                                   std::unique_ptr<ZoneGroupWriter>* writer) override;
  // 按区域组名称匹配，找不到时不会回退到默认组。
  virtual int read_zonegroup_by_name(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view zonegroup_name,
                                     RGWZoneGroup& info,
                                     std::unique_ptr<ZoneGroupWriter>* writer) override;
  // 读取完整默认区域组时忽略域 ID，与只查 ID 的约束不同。
  virtual int read_default_zonegroup(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view realm_id,
                                     RGWZoneGroup& info,
                                     std::unique_ptr<ZoneGroupWriter>* writer) override;
  // 只列出标记之后的组名，调用者需为一个组名预留空间。
  virtual int list_zonegroup_names(const DoutPrefixProvider* dpp,
                                   optional_yield y, const std::string& marker,
                                   std::span<std::string> entries,
                                   ListResult<std::string>& result) override;

  // Zone
  // 不能更换指定域的默认区域。
  virtual int write_default_zone_id(const DoutPrefixProvider* dpp,
                                    optional_yield y, bool exclusive,
                                    std::string_view realm_id,
                                    std::string_view zone_id) override;
  // 只有非空域 ID 才返回区域 ID，且不校验该域是否存在。
  virtual int read_default_zone_id(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view realm_id,
                                   std::string& zone_id) override;
  // 默认区域映射无法通过删除接口清除。
  virtual int delete_default_zone_id(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view realm_id) override;

  // 即使默认区域缺失，也不能在此补建。
  virtual int create_zone(const DoutPrefixProvider* dpp,
                          optional_yield y, bool exclusive,
                          const RGWZoneParams& info,
                          std::unique_ptr<ZoneWriter>* writer) override;
  // 按区域 ID 读取本地参数副本，所请求的句柄无权写回。
  virtual int read_zone_by_id(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              std::string_view zone_id,
                              RGWZoneParams& info,
                              std::unique_ptr<ZoneWriter>* writer) override;
  // 按区域名精确查找，名称不匹配时返回 -ENOENT。
  virtual int read_zone_by_name(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                std::string_view zone_name,
                                RGWZoneParams& info,
                                std::unique_ptr<ZoneWriter>* writer) override;
  // 完整默认区域仅在域 ID 为空时可读。
  virtual int read_default_zone(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                std::string_view realm_id,
                                RGWZoneParams& info,
                                std::unique_ptr<ZoneWriter>* writer) override;
  // 返回标记之后的唯一候选区域名，命中时需要至少一个输出槽位。
  virtual int list_zone_names(const DoutPrefixProvider* dpp,
                              optional_yield y, const std::string& marker,
                              std::span<std::string> entries,
                              ListResult<std::string>& result) override;

  // PeriodConfig
  // 空域 ID 可单独读取配额和限流参数，无需先取得周期。
  virtual int read_period_config(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 std::string_view realm_id,
                                 RGWPeriodConfig& info) override;
  // 不允许通过写入周期配置调整当前配额或限流值。
  virtual int write_period_config(const DoutPrefixProvider* dpp,
                                  optional_yield y, bool exclusive,
                                  std::string_view realm_id,
                                  const RGWPeriodConfig& info) override;

 private:
  // 区域组副本提供成员关系、放置目标和默认放置规则。
  const RGWZoneGroup zonegroup;
  // 本地区域副本提供区域标识及放置规则对应的存储池。
  const RGWZoneParams zone;
  // 独立保存配额和限流设置，读取时不按周期版本选择。
  const RGWPeriodConfig period_config;
}; // ImmutableConfigStore


// 将三份已准备好的配置封装为由调用方独占的 SAL 配置存储。
/// ImmutableConfigStore factory function
auto create_immutable_config_store(const DoutPrefixProvider* dpp,
                                   const RGWZoneGroup& zonegroup,
                                   const RGWZoneParams& zone,
                                   const RGWPeriodConfig& period_config)
  -> std::unique_ptr<ConfigStore>;

} // namespace rgw::sal
