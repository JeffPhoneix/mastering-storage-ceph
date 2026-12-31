// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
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

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include "rgw_sal_fwd.h"

class DoutPrefixProvider;
class optional_yield;
struct RGWPeriod;
struct RGWPeriodConfig;
struct RGWRealm;
struct RGWRealmWatcher;
struct RGWZoneGroup;
struct RGWZoneParams;

namespace rgw::sal {

// 配置列表复用调用方提供的缓冲区，翻页前应先消费当前页。
/// Results of a listing operation
template <typename T>
struct ListResult {
  /// The subspan of the input entries that contain results
  // 这里只借用已填充的那一段，底层数组失效后不能继续访问。
  std::span<T> entries;
  /// The next marker to resume listing, or empty
  // 非空时原样传回下一次查询，空串表示本次遍历结束。
  std::string next;
};

// 网关由这里读取多站点拓扑，具体对象和桶索引另由数据驱动访问。
/// Storage abstraction for realm/zonegroup/zone configuration
class ConfigStore {
 public:
  // 通过基类释放时也要销毁具体配置源持有的资源。
  virtual ~ConfigStore() {}

  /// @group Realm
  ///@{

  // 写入集群默认域的标识，要求独占创建时不能覆盖已有选择。
  /// Set the cluster-wide default realm id
  virtual int write_default_realm_id(const DoutPrefixProvider* dpp,
                                     optional_yield y, bool exclusive,
                                     std::string_view realm_id) = 0;
  // 只解析默认域标识，尚未加载域内的周期信息。
  /// Read the cluster's default realm id
  virtual int read_default_realm_id(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string& realm_id) = 0;
  // 解除集群默认指向，域记录另有删除入口。
  /// Delete the cluster's default realm id
  virtual int delete_default_realm_id(const DoutPrefixProvider* dpp,
                                      optional_yield y) = 0;

  // 创建域时可同时取得后续修改所需的独占句柄。
  /// Create a realm
  virtual int create_realm(const DoutPrefixProvider* dpp,
                           optional_yield y, bool exclusive,
                           const RGWRealm& info,
                           std::unique_ptr<RealmWriter>* writer) = 0;
  // 已知标识时直接取域信息，需要修改时再接收对应版本的写句柄。
  /// Read a realm by id
  virtual int read_realm_by_id(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               std::string_view realm_id,
                               RGWRealm& info,
                               std::unique_ptr<RealmWriter>* writer) = 0;
  // 使用名称查找域，输出信息中包含后续引用所需的标识。
  /// Read a realm by name
  virtual int read_realm_by_name(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 std::string_view realm_name,
                                 RGWRealm& info,
                                 std::unique_ptr<RealmWriter>* writer) = 0;
  // 未显式选择域时，读取默认指向所对应的完整记录。
  /// Read the cluster's default realm
  virtual int read_default_realm(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 RGWRealm& info,
                                 std::unique_ptr<RealmWriter>* writer) = 0;
  // 只需要引用域时可单独解析名称到标识的映射。
  /// Look up a realm id by its name
  virtual int read_realm_id(const DoutPrefixProvider* dpp,
                            optional_yield y, std::string_view realm_name,
                            std::string& realm_id) = 0;
  // 通知网关重新加载新周期，发送通知本身不代表各实例均已切换。
  /// Notify the cluster of a new period, so radosgws can reload with the new
  /// configuration
  virtual int realm_notify_new_period(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      const RGWPeriod& period) = 0;
  // 由调用方持有监听器，后端不支持通知时允许返回空指针。
  /// Create a RGWRealmWatcher that dispatches cluster notifications from
  /// realm_notify_new_period(). May return nullptr if not supported.
  virtual auto create_realm_watcher(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    const RGWRealm& realm)
      -> std::unique_ptr<RGWRealmWatcher> = 0;
  // 从给定游标列举域名，单页容量取决于传入的字符串槽位数。
  /// List up to 'entries.size()' realm names starting from the given marker
  virtual int list_realm_names(const DoutPrefixProvider* dpp,
                               optional_yield y, const std::string& marker,
                               std::span<std::string> entries,
                               ListResult<std::string>& result) = 0;
  ///@}

  /// @group Period
  ///@{

  // 保存周期快照并推进最新版本，独占写用于避免覆盖已有记录。
  /// Write a period and advance its latest epoch
  virtual int create_period(const DoutPrefixProvider* dpp,
                            optional_yield y, bool exclusive,
                            const RGWPeriod& info) = 0;
  // 周期标识固定时可指定历史版本，省略版本则读取最新快照。
  /// Read a period by id and epoch. If no epoch is given, read the latest
  virtual int read_period(const DoutPrefixProvider* dpp,
                          optional_yield y, std::string_view period_id,
                          std::optional<uint32_t> epoch, RGWPeriod& info) = 0;
  // 删除范围覆盖该周期标识下的所有版本。
  /// Delete all period epochs with the given period id
  virtual int delete_period(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            std::string_view period_id) = 0;
  // 按周期标识翻页，同一周期的版本通过读取接口选择。
  /// List up to 'entries.size()' period ids starting from the given marker
  virtual int list_period_ids(const DoutPrefixProvider* dpp,
                              optional_yield y, const std::string& marker,
                              std::span<std::string> entries,
                              ListResult<std::string>& result) = 0;
  // 单独推进周期的最新版本指向，后续无版本查询依赖该值。
  virtual int update_latest_epoch(const DoutPrefixProvider* dpp, optional_yield y,
                                  std::string_view period_id, uint32_t epoch) = 0;
  ///@}

  /// @group ZoneGroup
  ///@{

  // 在指定域内选择默认区域组，独占模式只允许首次设置。
  /// Set the cluster-wide default zonegroup id
  virtual int write_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                         optional_yield y, bool exclusive,
                                         std::string_view realm_id,
                                         std::string_view zonegroup_id) = 0;
  // 从域标识解析默认区域组标识，供后续按标识加载。
  /// Read the cluster's default zonegroup id
  virtual int read_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                        optional_yield y,
                                        std::string_view realm_id,
                                        std::string& zonegroup_id) = 0;
  // 只撤销这个域的默认区域组选择，保留组本身。
  /// Delete the cluster's default zonegroup id
  virtual int delete_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                          optional_yield y,
                                          std::string_view realm_id) = 0;

  // 保存区域组拓扑，需继续修改时可取回绑定该组的写句柄。
  /// Create a zonegroup
  virtual int create_zonegroup(const DoutPrefixProvider* dpp,
                               optional_yield y, bool exclusive,
                               const RGWZoneGroup& info,
                               std::unique_ptr<ZoneGroupWriter>* writer) = 0;
  // 用区域组标识读取成员区域及放置配置。
  /// Read a zonegroup by id
  virtual int read_zonegroup_by_id(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view zonegroup_id,
                                   RGWZoneGroup& info,
                                   std::unique_ptr<ZoneGroupWriter>* writer) = 0;
  // 名称查询返回完整区域组，可选择同时接收版本句柄。
  /// Read a zonegroup by name
  virtual int read_zonegroup_by_name(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view zonegroup_name,
                                     RGWZoneGroup& info,
                                     std::unique_ptr<ZoneGroupWriter>* writer) = 0;
  // 由域的默认指向加载区域组，无需调用方先解析组名。
  /// Read the cluster's default zonegroup
  virtual int read_default_zonegroup(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view realm_id,
                                     RGWZoneGroup& info,
                                     std::unique_ptr<ZoneGroupWriter>* writer) = 0;
  // 此页列出区域组名称，读取成员仍需加载对应记录。
  /// List up to 'entries.size()' zonegroup names starting from the given marker
  virtual int list_zonegroup_names(const DoutPrefixProvider* dpp,
                                   optional_yield y, const std::string& marker,
                                   std::span<std::string> entries,
                                   ListResult<std::string>& result) = 0;
  ///@}

  /// @group Zone
  ///@{

  // 按域记录默认区域标识，独占设置可防止覆盖既有默认值。
  /// Set the realm-wide default zone id
  virtual int write_default_zone_id(const DoutPrefixProvider* dpp,
                                    optional_yield y, bool exclusive,
                                    std::string_view realm_id,
                                    std::string_view zone_id) = 0;
  // 仅查询默认区域标识，适合继续按标识解析区域参数。
  /// Read the realm's default zone id
  virtual int read_default_zone_id(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view realm_id,
                                   std::string& zone_id) = 0;
  // 清除默认选择不会通过此接口删除区域参数。
  /// Delete the realm's default zone id
  virtual int delete_default_zone_id(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view realm_id) = 0;

  // 创建区域参数记录，返回的写句柄可用于后续条件更新。
  /// Create a zone
  virtual int create_zone(const DoutPrefixProvider* dpp,
                          optional_yield y, bool exclusive,
                          const RGWZoneParams& info,
                          std::unique_ptr<ZoneWriter>* writer) = 0;
  // 按区域标识加载本地存储池等参数。
  /// Read a zone by id
  virtual int read_zone_by_id(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              std::string_view zone_id,
                              RGWZoneParams& info,
                              std::unique_ptr<ZoneWriter>* writer) = 0;
  // 此入口接收区域名称，显式按标识和按域默认值读取各有独立接口。
  /// Read a zone by id or name. If both are empty, try to load the
  /// cluster's default zone
  virtual int read_zone_by_name(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                std::string_view zone_name,
                                RGWZoneParams& info,
                                std::unique_ptr<ZoneWriter>* writer) = 0;
  // 使用域标识选择默认区域并返回完整参数。
  /// Read the realm's default zone
  virtual int read_default_zone(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                std::string_view realm_id,
                                RGWZoneParams& info,
                                std::unique_ptr<ZoneWriter>* writer) = 0;
  // 传入上一页游标续列区域名，只消费结果视图中的有效项。
  /// List up to 'entries.size()' zone names starting from the given marker
  virtual int list_zone_names(const DoutPrefixProvider* dpp,
                              optional_yield y, const std::string& marker,
                              std::span<std::string> entries,
                              ListResult<std::string>& result) = 0;
  ///@}

  /// @group PeriodConfig
  ///@{

  // 按域读取周期配置，区别于按周期标识和版本读取拓扑快照。
  /// Read period config object
  virtual int read_period_config(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 std::string_view realm_id,
                                 RGWPeriodConfig& info) = 0;
  // 将周期配置写入对应域，独占创建时要求目标尚不存在。
  /// Write period config object
  virtual int write_period_config(const DoutPrefixProvider* dpp,
                                  optional_yield y, bool exclusive,
                                  std::string_view realm_id,
                                  const RGWPeriodConfig& info) = 0;
  ///@}

}; // ConfigStore


// 域写句柄保留读取时的版本，遇到并发更新返回 -ECANCELED 时需重读再决定如何修改。
/// A handle to manage the atomic updates of an existing realm object. This
/// is initialized on read, and any subsequent writes through this handle will
/// fail with -ECANCELED if another writer updates the object in the meantime.
class RealmWriter {
 public:
  virtual ~RealmWriter() {}

  // 覆盖域内容时保持标识和名称不变，避免绕开名称映射维护。
  /// Overwrite an existing realm. Must not change id or name
  virtual int write(const DoutPrefixProvider* dpp,
                    optional_yield y,
                    const RGWRealm& info) = 0;
  // 改名保留域标识，传入可修改的域信息以接收变更。
  /// Rename an existing realm. Must not change id
  virtual int rename(const DoutPrefixProvider* dpp,
                     optional_yield y,
                     RGWRealm& info,
                     std::string_view new_name) = 0;
  // 通过原句柄定位要删除的域，调用方无需再次按名称查找。
  /// Delete an existing realm
  virtual int remove(const DoutPrefixProvider* dpp,
                     optional_yield y) = 0;
};

// 区域组修改受读取版本约束，其他写者已更新时旧句柄可能返回 -ECANCELED。
/// A handle to manage the atomic updates of an existing zonegroup object. This
/// is initialized on read, and any subsequent writes through this handle will
/// fail with -ECANCELED if another writer updates the object in the meantime.
class ZoneGroupWriter {
 public:
  virtual ~ZoneGroupWriter() {}

  // 更新组内拓扑时保持名称和标识稳定。
  /// Overwrite an existing zonegroup. Must not change id or name
  virtual int write(const DoutPrefixProvider* dpp,
                    optional_yield y,
                    const RGWZoneGroup& info) = 0;
  // 通过专用改名入口改变查找名称，已有标识仍引用同一组。
  /// Rename an existing zonegroup. Must not change id
  virtual int rename(const DoutPrefixProvider* dpp,
                     optional_yield y,
                     RGWZoneGroup& info,
                     std::string_view new_name) = 0;
  // 删除句柄绑定的区域组，不能用它指定另一个目标。
  /// Delete an existing zonegroup
  virtual int remove(const DoutPrefixProvider* dpp,
                     optional_yield y) = 0;
};

// 区域参数按读取版本更新，发生 -ECANCELED 冲突后应重新取得参数和句柄。
/// A handle to manage the atomic updates of an existing zone object. This
/// is initialized on read, and any subsequent writes through this handle will
/// fail with -ECANCELED if another writer updates the object in the meantime.
class ZoneWriter {
 public:
  virtual ~ZoneWriter() {}

  // 保存区域参数变更时不能顺带改变区域名或标识。
  /// Overwrite an existing zone. Must not change id or name
  virtual int write(const DoutPrefixProvider* dpp,
                    optional_yield y,
                    const RGWZoneParams& info) = 0;
  // 以新名称更新区域，保持其他拓扑记录引用的区域标识不变。
  /// Rename an existing zone. Must not change id
  virtual int rename(const DoutPrefixProvider* dpp,
                     optional_yield y,
                     RGWZoneParams& info,
                     std::string_view new_name) = 0;
  // 移除句柄所对应的区域记录，区别于清除默认区域指向。
  /// Delete an existing zone
  virtual int remove(const DoutPrefixProvider* dpp,
                     optional_yield y) = 0;
};

} // namespace rgw::sal
