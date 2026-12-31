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

#include "rgw_sal_config.h"

// 由上层提供调用上下文，创建版本标签时从中取得 CephContext。
class DoutPrefixProvider;

namespace rgw::dbstore::config {

// 隐藏连接池类型，让配置接口的使用者无需包含 SQLite 头文件。
struct SQLiteImpl;

// 为站点配置提供同步读写，接口保留 optional_yield，借连接时仍可能阻塞线程。
class SQLiteConfigStore : public sal::ConfigStore {
 public:
  // 接管已经完成表结构迁移的连接池。
  explicit SQLiteConfigStore(std::unique_ptr<SQLiteImpl> impl);
  // 释放池及其语句缓存，调用方应先停用借用该池的写入器。
  ~SQLiteConfigStore() override;

  // 设置全局默认域，独占模式下已有默认值会报冲突。
  int write_default_realm_id(const DoutPrefixProvider* dpp,
                             optional_yield y, bool exclusive,
                             std::string_view realm_id) override;
  // 仅读取默认指向的标识，未查到行时本实现返回输入输出错误。
  int read_default_realm_id(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            std::string& realm_id) override;
  // 清除默认指向，保留域本身。
  int delete_default_realm_id(const DoutPrefixProvider* dpp,
                              optional_yield y) override;

  // 创建域的标识和名称，可要求返回用于随后关联周期的写入器。
  int create_realm(const DoutPrefixProvider* dpp,
                   optional_yield y, bool exclusive,
                   const RGWRealm& info,
                   std::unique_ptr<sal::RealmWriter>* writer) override;
  // 按主键读取域，可同时取得该行版本对应的写入器。
  int read_realm_by_id(const DoutPrefixProvider* dpp,
                       optional_yield y,
                       std::string_view realm_id,
                       RGWRealm& info,
                       std::unique_ptr<sal::RealmWriter>* writer) override;
  // 用唯一名称定位域，找不到时不回退到默认域。
  int read_realm_by_name(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view realm_name,
                         RGWRealm& info,
                         std::unique_ptr<sal::RealmWriter>* writer) override;
  // 返回默认映射能关联到的域，缺失时允许站点按无域路径加载。
  int read_default_realm(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         RGWRealm& info,
                         std::unique_ptr<sal::RealmWriter>* writer) override;
  // 从已知域名解析标识，无需向调用方交付整个域。
  int read_realm_id(const DoutPrefixProvider* dpp,
                    optional_yield y, std::string_view realm_name,
                    std::string& realm_id) override;
  // 此后端不支持向监听者广播新周期。
  int realm_notify_new_period(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              const RGWPeriod& period) override;
  // SQLite 不创建域监听器，调用方需接受空指针。
  auto create_realm_watcher(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            const RGWRealm& realm)
      -> std::unique_ptr<RGWRealmWatcher> override;
  // 用非空缓冲区接收严格排在游标之后的域名。
  int list_realm_names(const DoutPrefixProvider* dpp,
                       optional_yield y, const std::string& marker,
                       std::span<std::string> entries,
                       sal::ListResult<std::string>& result) override;

  // 以周期标识和期号为联合键保存完整周期，独占写禁止覆盖同一期。
  int create_period(const DoutPrefixProvider* dpp,
                    optional_yield y, bool exclusive,
                    const RGWPeriod& info) override;
  // 指定期号时精确查找，省略时读取该周期的最大期号。
  int read_period(const DoutPrefixProvider* dpp,
                  optional_yield y, std::string_view period_id,
                  std::optional<uint32_t> epoch, RGWPeriod& info) override;
  // 一次删除同一周期标识下的全部期号。
  int delete_period(const DoutPrefixProvider* dpp,
                    optional_yield y,
                    std::string_view period_id) override;
  // 按行列出周期标识，同一标识的多个期号可能占用多个位置。
  int list_period_ids(const DoutPrefixProvider* dpp,
                      optional_yield y, const std::string& marker,
                      std::span<std::string> entries,
                      sal::ListResult<std::string>& result) override;
  // 当前实现直接返回成功，最新期号由读取时排序决定。
  int update_latest_epoch(const DoutPrefixProvider* dpp, optional_yield y,
                          std::string_view period_id, uint32_t epoch) override;

  // 将默认区域组标识写入指定域的映射，独占时只尝试插入。
  int write_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                 optional_yield y, bool exclusive,
                                 std::string_view realm_id,
                                 std::string_view zonegroup_id) override;
  // 按域键取默认区域组标识，不读取区域组内容。
  int read_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                std::string_view realm_id,
                                std::string& zonegroup_id) override;
  // 删除域到默认区域组的映射，未命中时返回缺失。
  int delete_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                  optional_yield y,
                                  std::string_view realm_id) override;

  // 保存区域组及其版本，可按需交付后续条件写入器。
  int create_zonegroup(const DoutPrefixProvider* dpp,
                       optional_yield y, bool exclusive,
                       const RGWZoneGroup& info,
                       std::unique_ptr<sal::ZoneGroupWriter>* writer) override;
  // 按区域组标识解码配置，可同时取得绑定该版本的写入器。
  int read_zonegroup_by_id(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view zonegroup_id,
                           RGWZoneGroup& info,
                           std::unique_ptr<sal::ZoneGroupWriter>* writer) override;
  // 按名称列定位区域组，配置内容来自序列化数据。
  int read_zonegroup_by_name(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             std::string_view zonegroup_name,
                             RGWZoneGroup& info,
                             std::unique_ptr<sal::ZoneGroupWriter>* writer) override;
  // 读取默认映射关联的区域组，当前联表查询未按传入的域过滤。
  int read_default_zonegroup(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             std::string_view realm_id,
                             RGWZoneGroup& info,
                             std::unique_ptr<sal::ZoneGroupWriter>* writer) override;
  // 分页返回区域组名称，结果引用调用方提供的存储空间。
  int list_zonegroup_names(const DoutPrefixProvider* dpp,
                           optional_yield y, const std::string& marker,
                           std::span<std::string> entries,
                           sal::ListResult<std::string>& result) override;

  // 为域设置非空的默认区域标识，允许用非独占写替换已有映射。
  int write_default_zone_id(const DoutPrefixProvider* dpp,
                            optional_yield y, bool exclusive,
                            std::string_view realm_id,
                            std::string_view zone_id) override;
  // 按域读取默认区域标识，目标区域是否存在需另查。
  int read_default_zone_id(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           std::string_view realm_id,
                           std::string& zone_id) override;
  // 取消默认区域选择，不删除区域参数。
  int delete_default_zone_id(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             std::string_view realm_id) override;

  // 保存区域参数并按需返回持有初始版本的写入器。
  int create_zone(const DoutPrefixProvider* dpp,
                  optional_yield y, bool exclusive,
                  const RGWZoneParams& info,
                  std::unique_ptr<sal::ZoneWriter>* writer) override;
  // 用区域标识读取本地参数，可同时获取条件更新所需的版本。
  int read_zone_by_id(const DoutPrefixProvider* dpp,
                      optional_yield y,
                      std::string_view zone_id,
                      RGWZoneParams& info,
                      std::unique_ptr<sal::ZoneWriter>* writer) override;
  // 按配置中的区域名查找，名称为空时直接报参数错误。
  int read_zone_by_name(const DoutPrefixProvider* dpp,
                        optional_yield y,
                        std::string_view zone_name,
                        RGWZoneParams& info,
                        std::unique_ptr<sal::ZoneWriter>* writer) override;
  // 取一条能关联到区域的默认记录，查询未使用域参数。
  int read_default_zone(const DoutPrefixProvider* dpp,
                        optional_yield y,
                        std::string_view realm_id,
                        RGWZoneParams& info,
                        std::unique_ptr<sal::ZoneWriter>* writer) override;
  // 按名称升序填充一页区域名，满页时返回末项作为续查起点。
  int list_zone_names(const DoutPrefixProvider* dpp,
                      optional_yield y, const std::string& marker,
                      std::span<std::string> entries,
                      sal::ListResult<std::string>& result) override;

  // 按域读取独立保存的周期配置，无需指定周期或期号。
  int read_period_config(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         std::string_view realm_id,
                         RGWPeriodConfig& info) override;
  // 写入域级周期配置，独占创建遇到相同域键时返回已存在。
  int write_period_config(const DoutPrefixProvider* dpp,
                          optional_yield y, bool exclusive,
                          std::string_view realm_id,
                          const RGWPeriodConfig& info) override;

 private:
  // 连接池归配置存储独占，各写入器仅保存借用指针。
  std::unique_ptr<SQLiteImpl> impl;
}; // SQLiteConfigStore


// 打开 URI 指向的数据库，迁移成功后才交付配置存储。
auto create_sqlite_store(const DoutPrefixProvider* dpp, const std::string& uri)
  -> std::unique_ptr<config::SQLiteConfigStore>;

} // namespace rgw::dbstore::config
