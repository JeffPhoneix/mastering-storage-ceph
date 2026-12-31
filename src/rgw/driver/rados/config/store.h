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

#include <list>
#include <memory>
#include <string>
#include "rgw_common.h"
#include "rgw_sal_config.h"

// 由调用方提供日志前缀及初始化客户端所需的进程上下文。
class DoutPrefixProvider;
// 允许底层对象操作在等待完成时让出当前协程。
class optional_yield;

namespace rgw::rados {

// 将客户端和池操作封装在实现类型中，接口只持有其指针。
struct ConfigImpl;

// 通过独立的配置对象实现多站点配置接口，名称映射指向配置标识。
class RadosConfigStore : public sal::ConfigStore {
 public:
  // 接收已完成连接的实现，独占其生命周期。
  explicit RadosConfigStore(std::unique_ptr<ConfigImpl> impl);
  // 析构时释放实现，借用实现的写入器须在此之前停止使用。
  virtual ~RadosConfigStore() override;

  // Realm
  // 写入默认域标识，独占模式拒绝替换已有的默认项。
  virtual int write_default_realm_id(const DoutPrefixProvider* dpp,
                                     optional_yield y, bool exclusive,
                                     std::string_view realm_id) override;
  // 只读取默认项保存的域标识，不验证对应域详情是否存在。
  virtual int read_default_realm_id(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string& realm_id) override;
  // 清除默认域指向，保留域详情、名称映射和控制对象。
  virtual int delete_default_realm_id(const DoutPrefixProvider* dpp,
                                      optional_yield y) override;

  // 依次写入域详情、名称映射和控制对象，后续步骤失败时尝试清理先前写入。
  virtual int create_realm(const DoutPrefixProvider* dpp,
                           optional_yield y, bool exclusive,
                           const RGWRealm& info,
                           std::unique_ptr<sal::RealmWriter>* writer) override;
  // 按域标识直读详情，可选写入器保留该详情的版本以校验后续修改。
  virtual int read_realm_by_id(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               std::string_view realm_id,
                               RGWRealm& info,
                               std::unique_ptr<sal::RealmWriter>* writer) override;
  // 先把域名解析成标识，再读取详情，任一步失败都无法交付完整域配置。
  virtual int read_realm_by_name(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 std::string_view realm_name,
                                 RGWRealm& info,
                                 std::unique_ptr<sal::RealmWriter>* writer) override;
  // 以默认项中的标识定位域详情，写入器跟踪详情对象的版本。
  virtual int read_default_realm(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 RGWRealm& info,
                                 std::unique_ptr<sal::RealmWriter>* writer) override;
  // 只解析域名映射，调用方无需为获取标识再读取域详情。
  virtual int read_realm_id(const DoutPrefixProvider* dpp,
                            optional_yield y, std::string_view realm_name,
                            std::string& realm_id) override;
  // 通过域控制对象通知监听者分发新周期并重新加载配置。
  virtual int realm_notify_new_period(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      const RGWPeriod& period) override;
  // 返回监听器实例，域标识为空或注册失败时实例仍可存在但未建立监听。
  virtual auto create_realm_watcher(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    const RGWRealm& realm)
      -> std::unique_ptr<RGWRealmWatcher> override;
  // 按名称映射对象的前缀筛出域名，续页使用返回的池游标。
  virtual int list_realm_names(const DoutPrefixProvider* dpp,
                               optional_yield y, const std::string& marker,
                               std::span<std::string> entries,
                               sal::ListResult<std::string>& result) override;

  // Period
  // 写入指定周期版本，独占模式禁止覆盖，最新版本指针须另行更新。
  virtual int create_period(const DoutPrefixProvider* dpp,
                            optional_yield y, bool exclusive,
                            const RGWPeriod& info) override;
  // 省略版本号时先查最新指针，指定版本号时直接定位内容对象。
  virtual int read_period(const DoutPrefixProvider* dpp,
                          optional_yield y, std::string_view period_id,
                          std::optional<uint32_t> epoch, RGWPeriod& info) override;
  // 逐个删除到最新版本为止的周期对象，最后按所读版本删除最新指针。
  virtual int delete_period(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            std::string_view period_id) override;
  // 从匹配最新版本标记的对象名提取周期标识，不逐个列出历史版本。
  virtual int list_period_ids(const DoutPrefixProvider* dpp,
                              optional_yield y, const std::string& marker,
                              std::span<std::string> entries,
                              sal::ListResult<std::string>& result) override;
  // 只推进到更高版本，遇到并发创建或版本冲突时最多尝试二十轮。
  virtual int update_latest_epoch(const DoutPrefixProvider* dpp, optional_yield y,
                                  std::string_view period_id, uint32_t epoch) override;

  // ZoneGroup
  // 按域保存默认区域组标识，独占约束仅作用于该域的默认项。
  virtual int write_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                         optional_yield y, bool exclusive,
                                         std::string_view realm_id,
                                         std::string_view zonegroup_id) override;
  // 读取指定域的默认区域组标识，成功后才填充输出字符串。
  virtual int read_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                        optional_yield y,
                                        std::string_view realm_id,
                                        std::string& zonegroup_id) override;
  // 删除该域的默认项，不删除其指向的区域组。
  virtual int delete_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                          optional_yield y,
                                          std::string_view realm_id) override;

  // 分别写区域组详情和名称映射，独占模式要求两者各自不存在。
  virtual int create_zonegroup(const DoutPrefixProvider* dpp,
                               optional_yield y, bool exclusive,
                               const RGWZoneGroup& info,
                               std::unique_ptr<sal::ZoneGroupWriter>* writer) override;
  // 按区域组标识读取详情，按需交回携带详情版本的写入器。
  virtual int read_zonegroup_by_id(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view zonegroup_id,
                                   RGWZoneGroup& info,
                                   std::unique_ptr<sal::ZoneGroupWriter>* writer) override;
  // 通过名称映射定位区域组，映射存在时仍可能读不到详情。
  virtual int read_zonegroup_by_name(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view zonegroup_name,
                                     RGWZoneGroup& info,
                                     std::unique_ptr<sal::ZoneGroupWriter>* writer) override;
  // 从指定域的默认项取得标识，再读取对应区域组及其版本。
  virtual int read_default_zonegroup(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view realm_id,
                                     RGWZoneGroup& info,
                                     std::unique_ptr<sal::ZoneGroupWriter>* writer) override;
  // 从区域组名称对象中提取名称，结果页复用调用方提供的空间。
  virtual int list_zonegroup_names(const DoutPrefixProvider* dpp,
                                   optional_yield y, const std::string& marker,
                                   std::span<std::string> entries,
                                   sal::ListResult<std::string>& result) override;

  // Zone
  // 为指定域记录默认区域，非独占写允许替换原有指向。
  virtual int write_default_zone_id(const DoutPrefixProvider* dpp,
                                    optional_yield y, bool exclusive,
                                    std::string_view realm_id,
                                    std::string_view zone_id) override;
  // 取得默认项中的区域标识，无需解码区域参数。
  virtual int read_default_zone_id(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view realm_id,
                                   std::string& zone_id) override;
  // 仅移除指定域的默认区域记录，其他域的默认项不受影响。
  virtual int delete_default_zone_id(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view realm_id) override;

  // 先写区域参数再写名称映射，映射失败时尝试按版本删除参数对象。
  virtual int create_zone(const DoutPrefixProvider* dpp,
                          optional_yield y, bool exclusive,
                          const RGWZoneParams& info,
                          std::unique_ptr<sal::ZoneWriter>* writer) override;
  // 直接按标识读取区域参数，需要继续修改时可同时取得写入器。
  virtual int read_zone_by_id(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              std::string_view zone_id,
                              RGWZoneParams& info,
                              std::unique_ptr<sal::ZoneWriter>* writer) override;
  // 将区域名解析为标识后读取参数，版本校验针对参数对象。
  virtual int read_zone_by_name(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                std::string_view zone_name,
                                RGWZoneParams& info,
                                std::unique_ptr<sal::ZoneWriter>* writer) override;
  // 先读取域下的默认区域标识，再据此加载区域参数。
  virtual int read_default_zone(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                std::string_view realm_id,
                                RGWZoneParams& info,
                                std::unique_ptr<sal::ZoneWriter>* writer) override;
  // 分页列举区域名称映射，空续页标记表示已扫描到池尾。
  virtual int list_zone_names(const DoutPrefixProvider* dpp,
                              optional_yield y, const std::string& marker,
                              std::span<std::string> entries,
                              sal::ListResult<std::string>& result) override;

  // PeriodConfig
  // 按域读取独立的周期配置，域标识为空时使用缺省键。
  virtual int read_period_config(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 std::string_view realm_id,
                                 RGWPeriodConfig& info) override;
  // 写入该域的周期配置，独占模式拒绝覆盖，与周期版本指针分别维护。
  virtual int write_period_config(const DoutPrefixProvider* dpp,
                                  optional_yield y, bool exclusive,
                                  std::string_view realm_id,
                                  const RGWPeriodConfig& info) override;

 private:
  // 唯一持有各配置操作共享的客户端和根池信息，写入器不会延长其寿命。
  std::unique_ptr<ConfigImpl> impl;
}; // RadosConfigStore


// 初始化或连接失败时返回空指针，成功后由调用方持有配置存储。
/// RadosConfigStore factory function
auto create_config_store(const DoutPrefixProvider* dpp)
    -> std::unique_ptr<RadosConfigStore>;

} // namespace rgw::rados
