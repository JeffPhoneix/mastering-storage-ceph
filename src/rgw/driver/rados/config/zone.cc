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

#include "common/dout.h"
#include "common/errno.h"
#include "rgw_zone.h"
#include "driver/rados/config/store.h"

#include "impl.h"

namespace rgw::rados {

// zone oids
// 区域参数以区域 ID 为键，包含本地使用的池与放置配置。
constexpr std::string_view zone_info_oid_prefix = "zone_info.";
// 名称索引单独存放，按名查找时先从这里取得区域 ID。
constexpr std::string_view zone_names_oid_prefix = "zone_names.";

// 用稳定 ID 构造参数对象名，区域改名不迁移该对象。
std::string zone_info_oid(std::string_view zone_id)
{
  return string_cat_reserve(zone_info_oid_prefix, zone_id);
}
// 调用方传入区域名称，尽管这里的形参名写作 zone_id。
std::string zone_name_oid(std::string_view zone_id)
{
  return string_cat_reserve(zone_names_oid_prefix, zone_id);
}
// 将默认区域选择限定到给定领域。
std::string default_zone_oid(const ceph::common::ConfigProxy& conf,
                             std::string_view realm_id)
{
  // 直接拼接配置值和领域 ID，空 ID 也会保留分隔点。
  return fmt::format("{}.{}", conf->rgw_default_zone_info_oid, realm_id);
}


// 写入某个领域所选的默认区域 ID。
int RadosConfigStore::write_default_zone_id(const DoutPrefixProvider* dpp,
                                            optional_yield y,
                                            bool exclusive,
                                            std::string_view realm_id,
                                            std::string_view zone_id)
{
  const auto& pool = impl->zone_pool;
  // 用领域 ID 选取默认记录，区域 ID 仅作为记录内容。
  const auto default_oid = default_zone_oid(dpp->get_cct()->_conf, realm_id);
  // 上层创建区域时采用独占写，避免并发创建者替换已有默认值。
  const auto create = exclusive ? Create::MustNotExist : Create::MayExist;

  RGWDefaultSystemMetaObjInfo default_info;
  // 存储 ID 引用，区域改名后仍可按此引用找到原参数。
  default_info.default_id = zone_id;

  // 不检查区域参数版本，默认选择和参数写入分别返回结果。
  return impl->write(dpp, y, pool, default_oid, create, default_info, nullptr);
}

// 只查询领域下的默认区域标识，不加载区域参数。
int RadosConfigStore::read_default_zone_id(const DoutPrefixProvider* dpp,
                                           optional_yield y,
                                           std::string_view realm_id,
                                           std::string& zone_id)
{
  const auto& pool = impl->zone_pool;
  // 与设置默认值时使用同一个领域键。
  const auto default_oid = default_zone_oid(dpp->get_cct()->_conf, realm_id);

  RGWDefaultSystemMetaObjInfo default_info;
  // 将默认对象解码为 ID 记录，找不到时由调用方选择回退路径。
  int r = impl->read(dpp, y, pool, default_oid, default_info, nullptr);
  // 读失败时不改变已有输出。
  if (r >= 0) {
    zone_id = default_info.default_id;
  }
  return r;
}

// 仅移除该领域的默认区域选择。
int RadosConfigStore::delete_default_zone_id(const DoutPrefixProvider* dpp,
                                             optional_yield y,
                                             std::string_view realm_id)
{
  const auto& pool = impl->zone_pool;
  // 按领域定位待删记录，无需读取它当前指向的区域。
  const auto default_oid = default_zone_oid(dpp->get_cct()->_conf, realm_id);

  // 不附带版本条件，区域参数与名称映射仍保留。
  return impl->remove(dpp, y, pool, default_oid, nullptr);
}


// 将一组区域参数及其版本绑定到后续修改操作。
class RadosZoneWriter : public sal::ZoneWriter {
  // 只借用后端，配置存储须比写入器活得更久。
  ConfigImpl* impl;
  // 参数对象的版本用于条件写和删除，不能用于校验名称索引。
  RGWObjVersionTracker objv;
  // 记录区域 ID，防止写入器被用于另一个区域。
  std::string zone_id;
  // 保存当前有效名称，后续改名和清理旧键都依赖它。
  std::string zone_name;
 public:
  // 移入版本跟踪器并复制身份字符串，不保留外部视图。
  RadosZoneWriter(ConfigImpl* impl, RGWObjVersionTracker objv,
                  std::string_view zone_id, std::string_view zone_name)
      : impl(impl), objv(std::move(objv)),
        zone_id(zone_id), zone_name(zone_name)
  {
  }

  // 更新区域参数时保持参数键和名称索引的对应关系。
  int write(const DoutPrefixProvider* dpp, optional_yield y,
            const RGWZoneParams& info) override
  {
    // 身份不匹配就拒绝写入，名称变更需单独维护索引。
    if (zone_id != info.get_id() || zone_name != info.get_name()) {
      return -EINVAL; // can't modify zone id or name directly
    }

    const auto& pool = impl->zone_pool;
    // 选择按 ID 建立的参数对象，名称不参与寻址。
    const auto info_oid = zone_info_oid(info.get_id());
    // 只更新仍存在的对象并校验已读版本，成功后跟踪器随写入推进。
    return impl->write(dpp, y, pool, info_oid, Create::MustExist, info, &objv);
  }

  // 为区域切换名称索引，参数对象仍沿用原 ID。
  int rename(const DoutPrefixProvider* dpp, optional_yield y,
             RGWZoneParams& info, std::string_view new_name) override
  {
    // 要求调用方传入改名前的身份，以便找准旧名称键。
    if (zone_id != info.get_id() || zone_name != info.get_name()) {
      return -EINVAL; // can't modify zone id or name directly
    }
    // 新名称为空时在写入任何对象之前退出。
    if (new_name.empty()) {
      ldpp_dout(dpp, 0) << "zone cannot have an empty name" << dendl;
      return -EINVAL;
    }

    const auto& pool = impl->zone_pool;
    // 新映射仍指向原区域，改名前先保留新旧两个索引键。
    const auto name = RGWNameToId{info.get_id()};
    const auto info_oid = zone_info_oid(info.get_id());
    const auto old_oid = zone_name_oid(info.get_name());
    const auto new_oid = zone_name_oid(new_name);

    // link the new name
    RGWObjVersionTracker new_objv;
    // 给本次建立的映射分配独立版本，供失败清理时识别。
    new_objv.generate_new_write_ver(dpp->get_cct());
    // 先独占新名称，已有映射即使指向同一区域也会冲突。
    int r = impl->write(dpp, y, pool, new_oid, Create::MustNotExist,
                        name, &new_objv);
    // 新名称不可用时保留旧索引和内存中的原名。
    if (r < 0) {
      return r;
    }

    // write the info with updated name
    // 先改传入的参数对象，写入失败后调用方仍会看到新名称。
    info.set_name(std::string{new_name});
    // 要求参数仍存在且已读版本匹配，防止覆盖并发配置更新。
    r = impl->write(dpp, y, pool, info_oid, Create::MustExist, info, &objv);
    // 失败时写入器仍持有旧名，旧索引也未删除。
    if (r < 0) {
      // on failure, unlink the new name
      // 仅尝试撤销本次版本的新映射，返回值保留参数写入错误。
      (void) impl->remove(dpp, y, pool, new_oid, &new_objv);
      return r;
    }

    // unlink the old name
    // 参数已改名，旧索引清理不带版本条件且失败不再回滚。
    (void) impl->remove(dpp, y, pool, old_oid, nullptr);

    // 记住新名，供同一写入器再次写入或删除时使用。
    zone_name = new_name;
    return 0;
  }

  // 删除本地参数和名称入口，不删除参数中引用的实际存储池。
  int remove(const DoutPrefixProvider* dpp, optional_yield y) override
  {
    const auto& pool = impl->zone_pool;
    const auto info_oid = zone_info_oid(zone_id);
    // 用已保存的版本约束删除，避免清掉另一次更新后的参数。
    int r = impl->remove(dpp, y, pool, info_oid, &objv);
    // 参数删除失败时保留名称入口供后续查找。
    if (r < 0) {
      return r;
    }
    const auto name_oid = zone_name_oid(zone_name);
    // 按当前名称尽力清理，残留映射不会改变方法返回值。
    (void) impl->remove(dpp, y, pool, name_oid, nullptr);
    return 0;
  }
}; // RadosZoneWriter


// 保存上层已分配 ID 并初始化池名的区域参数，同时建立名称索引。
int RadosConfigStore::create_zone(const DoutPrefixProvider* dpp,
                                  optional_yield y, bool exclusive,
                                  const RGWZoneParams& info,
                                  std::unique_ptr<sal::ZoneWriter>* writer)
{
  // 缺少 ID 则无法构造参数键或填写名称映射。
  if (info.get_id().empty()) {
    ldpp_dout(dpp, 0) << "zone cannot have an empty id" << dendl;
    return -EINVAL;
  }
  // 缺少名称时不能建立按名查询的入口。
  if (info.get_name().empty()) {
    ldpp_dout(dpp, 0) << "zone cannot have an empty name" << dendl;
    return -EINVAL;
  }

  const auto& pool = impl->zone_pool;
  // 两个对象分别执行排他创建或允许覆盖，操作之间没有跨对象事务。
  const auto create = exclusive ? Create::MustNotExist : Create::MayExist;

  // write the zone info
  const auto info_oid = zone_info_oid(info.get_id());
  RGWObjVersionTracker objv;
  // 新写版本既供后续修改使用，也用于名称发布失败时的清理。
  objv.generate_new_write_ver(dpp->get_cct());

  // 先写完整参数，再让按名查询有机会找到它。
  int r = impl->write(dpp, y, pool, info_oid, create, info, &objv);
  // 首次写入失败就停止，不建立指向缺失参数的新索引。
  if (r < 0) {
    return r;
  }

  // write the zone name
  const auto name_oid = zone_name_oid(info.get_name());
  // 名称映射只保存参数对象所对应的区域 ID。
  const auto name = RGWNameToId{info.get_id()};
  RGWObjVersionTracker name_objv;
  // 名称索引独立生成写版本，不与参数对象共用。
  name_objv.generate_new_write_ver(dpp->get_cct());

  // 使用相同的创建策略写名称索引，非独占时允许替换旧映射。
  r = impl->write(dpp, y, pool, name_oid, create, name, &name_objv);
  // 索引写入失败后按参数写版本尝试补偿。
  if (r < 0) {
    // 忽略清理结果并保留原始错误，覆盖写之前的旧内容不会恢复。
    (void) impl->remove(dpp, y, pool, info_oid, &objv);
    return r;
  }

  // 仅在两个对象均写成功且调用方需要修改时交出参数写入器。
  if (writer) {
    *writer = std::make_unique<RadosZoneWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 已知区域 ID 时直接加载本地参数，不依赖名称索引。
int RadosConfigStore::read_zone_by_id(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      std::string_view zone_id,
                                      RGWZoneParams& info,
                                      std::unique_ptr<sal::ZoneWriter>* writer)
{
  const auto& pool = impl->zone_pool;
  // 按 ID 在区域池中选择参数对象。
  const auto info_oid = zone_info_oid(zone_id);
  RGWObjVersionTracker objv;

  // 一次读取同时获取参数和可供后续修改校验的版本。
  int r = impl->read(dpp, y, pool, info_oid, info, &objv);
  // 读取或解码失败时不交付新的写入器。
  if (r < 0) {
    return r;
  }

  // 调用方需要写入器时，以读出的区域身份和版本初始化它。
  if (writer) {
    *writer = std::make_unique<RadosZoneWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 根据配置指定的区域名称解析本地参数。
int RadosConfigStore::read_zone_by_name(const DoutPrefixProvider* dpp,
                                        optional_yield y,
                                        std::string_view zone_name,
                                        RGWZoneParams& info,
                                        std::unique_ptr<sal::ZoneWriter>* writer)
{
  const auto& pool = impl->zone_pool;

  // look up zone id by name
  // 名称索引使用原始名称，不拼入领域 ID。
  const auto name_oid = zone_name_oid(zone_name);
  RGWNameToId name;
  // 先取映射值，后续参数更新不依赖该映射的版本。
  int r = impl->read(dpp, y, pool, name_oid, name, nullptr);
  // 查不到名称时直接上报，不在此处改用默认区域。
  if (r < 0) {
    return r;
  }

  // 根据索引里的 ID 转到参数对象，两次读之间可能发生改名。
  const auto info_oid = zone_info_oid(name.obj_id);
  RGWObjVersionTracker objv;
  // 为真正要修改的参数对象单独记录读版本。
  r = impl->read(dpp, y, pool, info_oid, info, &objv);
  // 名称入口仍在但参数已删除时，这一步仍会失败。
  if (r < 0) {
    return r;
  }

  // 后续身份检查以参数中保存的名称为准，不以查询名为准。
  if (writer) {
    *writer = std::make_unique<RadosZoneWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 未指定区域名时沿领域默认记录加载本地参数。
int RadosConfigStore::read_default_zone(const DoutPrefixProvider* dpp,
                                        optional_yield y,
                                        std::string_view realm_id,
                                        RGWZoneParams& info,
                                        std::unique_ptr<sal::ZoneWriter>* writer)
{
  const auto& pool = impl->zone_pool;

  // read default zone id
  // 由传入的领域决定默认入口，不重新查询全局默认领域。
  const auto default_oid = default_zone_oid(dpp->get_cct()->_conf, realm_id);
  RGWDefaultSystemMetaObjInfo default_info;
  // 先解析领域默认区域的 ID，不跟踪默认记录的版本。
  int r = impl->read(dpp, y, pool, default_oid, default_info, nullptr);
  // 缺失错误交给站点加载逻辑结合是否显式指定领域处理。
  if (r < 0) {
    return r;
  }

  // 用解析出的 ID 定位参数，后续切换默认值不会改变本次目标。
  const auto info_oid = zone_info_oid(default_info.default_id);
  RGWObjVersionTracker objv;
  // 获取的是具体区域参数的版本，默认选择没有被锁定。
  r = impl->read(dpp, y, pool, info_oid, info, &objv);
  // 默认引用失效时返回目标对象的读取错误。
  if (r < 0) {
    return r;
  }

  // 返回的写入器绑定到具体区域，修改默认记录需另走默认值接口。
  if (writer) {
    *writer = std::make_unique<RadosZoneWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 分页枚举区域名称，供上层逐个读取参数以收集已用池名。
int RadosConfigStore::list_zone_names(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      const std::string& marker,
                                      std::span<std::string> entries,
                                      sal::ListResult<std::string>& result)
{
  const auto& pool = impl->zone_pool;
  constexpr auto prefix = [] (std::string oid) -> std::string {
      // 跳过参数、默认记录及池内其他不带名称前缀的对象。
      if (!oid.starts_with(zone_names_oid_prefix)) {
        return {};
      }
      // 只剥离前缀，不读取索引内容或检查目标是否存在。
      return oid.substr(zone_names_oid_prefix.size());
    };
  // marker 表示池遍历位置，返回的条目视图指向调用方提供的空间。
  return impl->list(dpp, y, pool, marker, prefix, entries, result);
}

} // namespace rgw::rados
