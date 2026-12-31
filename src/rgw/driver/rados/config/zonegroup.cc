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

// zonegroup oids
// 名称映射供阶段组装时枚举和按名查找区域组。
constexpr std::string_view zonegroup_names_oid_prefix = "zonegroups_names.";
// 以 ID 区分区域组正文，其中保存成员区域与主区域等信息。
constexpr std::string_view zonegroup_info_oid_prefix = "zonegroup_info.";
// 默认区域组对象前缀可由配置覆盖。
constexpr std::string_view default_zonegroup_info_oid = "default.zonegroup";

// 区域组 ID 稳定，名称变化时仍更新同一正文对象。
static std::string zonegroup_info_oid(std::string_view zonegroup_id)
{
  return string_cat_reserve(zonegroup_info_oid_prefix, zonegroup_id);
}
// 这里的实参是区域组名称，决定按名反查的索引键。
static std::string zonegroup_name_oid(std::string_view zonegroup_id)
{
  return string_cat_reserve(zonegroup_names_oid_prefix, zonegroup_id);
}
// 每个领域单独保存默认区域组的引用。
static std::string default_zonegroup_oid(const ceph::common::ConfigProxy& conf,
                                         std::string_view realm_id)
{
  // 配置没有指定前缀时才使用内置名称。
  const auto prefix = name_or_default(conf->rgw_default_zonegroup_info_oid,
                                      default_zonegroup_info_oid);
  // 在前缀后附加领域 ID，空领域也保留分隔点。
  return fmt::format("{}.{}", prefix, realm_id);
}


// 指定领域的默认区域组，独占模式供阶段应用时尝试设置初值。
int RadosConfigStore::write_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                                 optional_yield y,
                                                 bool exclusive,
                                                 std::string_view realm_id,
                                                 std::string_view zonegroup_id)
{
  const auto& pool = impl->zonegroup_pool;
  // 领域 ID 决定默认记录的位置，不作为区域组正文键。
  const auto oid = default_zonegroup_oid(dpp->get_cct()->_conf, realm_id);
  // 已有默认选择时独占写会失败，非独占写允许替换。
  const auto create = exclusive ? Create::MustNotExist : Create::MayExist;

  RGWDefaultSystemMetaObjInfo default_info;
  // 记录区域组 ID，后续更名无需同步改写该引用。
  default_info.default_id = zonegroup_id;

  // 只写默认入口，不修改区域组中的主区域设置。
  return impl->write(dpp, y, pool, oid, create, default_info, nullptr);
}

// 读取指定领域选择的区域组 ID，暂不展开其成员。
int RadosConfigStore::read_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                                optional_yield y,
                                                std::string_view realm_id,
                                                std::string& zonegroup_id)
{
  const auto& pool = impl->zonegroup_pool;
  // 根据领域定位默认引用，避免混用其他领域的选择。
  const auto oid = default_zonegroup_oid(dpp->get_cct()->_conf, realm_id);

  RGWDefaultSystemMetaObjInfo default_info;
  // 从独立记录中解码 ID，不获取区域组正文的版本。
  int r = impl->read(dpp, y, pool, oid, default_info, nullptr);
  // 成功时才覆盖输出，失败则保留原值并向上传递错误。
  if (r >= 0) {
    zonegroup_id = default_info.default_id;
  }
  return r;
}

// 移除领域到默认区域组的引用，保留区域组及其成员信息。
int RadosConfigStore::delete_default_zonegroup_id(const DoutPrefixProvider* dpp,
                                                  optional_yield y,
                                                  std::string_view realm_id)
{
  const auto& pool = impl->zonegroup_pool;
  // 沿用建立默认选择时的命名规则。
  const auto oid = default_zonegroup_oid(dpp->get_cct()->_conf, realm_id);
  // 删除不核对当前保存的组 ID，直接返回底层结果。
  return impl->remove(dpp, y, pool, oid, nullptr);
}


// 将区域组的身份与已读版本保存在同一写入器中。
class RadosZoneGroupWriter : public sal::ZoneGroupWriter {
  // 借用配置存储来访问区域组池，写入器不持有存储所有权。
  ConfigImpl* impl;
  // 正文读版本约束下一次修改，成功写入后由底层更新。
  RGWObjVersionTracker objv;
  // 保存稳定的组 ID，拒绝跨组复用写入器。
  std::string zonegroup_id;
  // 保存最近一次成功读写对应的名称，用于核对旧索引。
  std::string zonegroup_name;
 public:
  // 复制组身份并接管版本跟踪器，独立于调用方的临时字符串。
  RadosZoneGroupWriter(ConfigImpl* impl, RGWObjVersionTracker objv,
                       std::string_view zonegroup_id,
                       std::string_view zonegroup_name)
    : impl(impl), objv(std::move(objv)),
      zonegroup_id(zonegroup_id), zonegroup_name(zonegroup_name)
  {
  }

  // 按原身份更新成员等信息，不在普通写入中重建索引。
  int write(const DoutPrefixProvider* dpp, optional_yield y,
            const RGWZoneGroup& info) override
  {
    // 组 ID 或名称改变时无法复用原有映射，拒绝直接提交。
    if (zonegroup_id != info.get_id() || zonegroup_name != info.get_name()) {
      return -EINVAL; // can't modify zonegroup id or name directly
    }

    const auto& pool = impl->zonegroup_pool;
    // 依照组 ID 找到原正文。
    const auto info_oid = zonegroup_info_oid(info.get_id());
    // 将存在性检查和版本操作与正文写入一并提交，避免重建已删除的组。
    return impl->write(dpp, y, pool, info_oid, Create::MustExist, info, &objv);
  }

  // 应用阶段中的区域组改名时，先取得新名称再切换正文。
  int rename(const DoutPrefixProvider* dpp, optional_yield y,
             RGWZoneGroup& info, std::string_view new_name) override
  {
    // reflect_period 会把本地旧名放回传入对象，以通过这里的身份核对。
    if (zonegroup_id != info.get_id() || zonegroup_name != info.get_name()) {
      return -EINVAL; // can't modify zonegroup id or name directly
    }
    // 拒绝把区域组改成无法枚举的空名称。
    if (new_name.empty()) {
      ldpp_dout(dpp, 0) << "zonegroup cannot have an empty name" << dendl;
      return -EINVAL;
    }

    const auto& pool = impl->zonegroup_pool;
    // 新旧名称都解析到相同的组 ID，正文键保持不变。
    const auto name = RGWNameToId{info.get_id()};
    const auto info_oid = zonegroup_info_oid(info.get_id());
    // 提前构造旧索引键，稍后传入对象的名称会改变。
    const auto old_oid = zonegroup_name_oid(info.get_name());
    const auto new_oid = zonegroup_name_oid(new_name);

    // link the new name
    RGWObjVersionTracker new_objv;
    // 为新映射设置独立版本，正文冲突时可限定清理目标。
    new_objv.generate_new_write_ver(dpp->get_cct());
    // 独占建立索引，防止改名抢占已有的区域组名称。
    int r = impl->write(dpp, y, pool, new_oid, Create::MustNotExist,
                        name, &new_objv);
    // 新索引创建失败时不触碰原正文和原索引。
    if (r < 0) {
      return r;
    }

    // write the info with updated name
    // 调用方提供的对象在写前已经改名，失败路径不会恢复其旧名。
    info.set_name(std::string{new_name});
    // 写入包含新名称的整份区域组，依赖原正文仍存在且版本检查通过。
    r = impl->write(dpp, y, pool, info_oid, Create::MustExist, info, &objv);
    // 原正文提交失败时旧名称入口仍保留。
    if (r < 0) {
      // on failure, unlink the new name
      // 尝试按新映射的版本删除它，补偿失败仍返回原写错误。
      (void) impl->remove(dpp, y, pool, new_oid, &new_objv);
      return r;
    }

    // unlink the old name
    // 清理旧入口时不检查其版本，失败可留下两个可查的名称。
    (void) impl->remove(dpp, y, pool, old_oid, nullptr);

    // 正文改名成功后按新名校验后续请求。
    zonegroup_name = new_name;
    return 0;
  }

  // 移除组正文和名称索引，不级联删除各成员区域的本地参数。
  int remove(const DoutPrefixProvider* dpp, optional_yield y) override
  {
    const auto& pool = impl->zonegroup_pool;
    const auto info_oid = zonegroup_info_oid(zonegroup_id);
    // 用已读版本约束删除，避免抹去并发更新后的成员信息。
    int r = impl->remove(dpp, y, pool, info_oid, &objv);
    // 无法删除正文时不清理名称入口。
    if (r < 0) {
      return r;
    }
    const auto name_oid = zonegroup_name_oid(zonegroup_name);
    // 正文已经删除，名称清理失败也不改变成功结果。
    (void) impl->remove(dpp, y, pool, name_oid, nullptr);
    return 0;
  }
}; // RadosZoneGroupWriter


// 保存区域组并发布名称映射，阶段应用路径允许覆盖本地副本。
int RadosConfigStore::create_zonegroup(const DoutPrefixProvider* dpp,
                                       optional_yield y, bool exclusive,
                                       const RGWZoneGroup& info,
                                       std::unique_ptr<sal::ZoneGroupWriter>* writer)
{
  // 组 ID 既是正文键的一部分，也是名称查找的返回值。
  if (info.get_id().empty()) {
    ldpp_dout(dpp, 0) << "zonegroup cannot have an empty id" << dendl;
    return -EINVAL;
  }
  // 空名称无法提供阶段组装所需的索引入口。
  if (info.get_name().empty()) {
    ldpp_dout(dpp, 0) << "zonegroup cannot have an empty name" << dendl;
    return -EINVAL;
  }

  const auto& pool = impl->zonegroup_pool;
  // 每次写入分别应用独占策略，非独占时可覆盖已有正文和映射。
  const auto create = exclusive ? Create::MustNotExist : Create::MayExist;

  // write the zonegroup info
  const auto info_oid = zonegroup_info_oid(info.get_id());
  RGWObjVersionTracker objv;
  // 为这次正文写入生成版本，失败清理时据此识别本次内容。
  objv.generate_new_write_ver(dpp->get_cct());

  // 先保存组配置，再提供按名称读取的入口。
  int r = impl->write(dpp, y, pool, info_oid, create, info, &objv);
  // 正文写失败时不会发布新名称映射。
  if (r < 0) {
    return r;
  }

  // write the zonegroup name
  // 索引使用组名作为后缀，内容只需指向组 ID。
  const auto name_oid = zonegroup_name_oid(info.get_name());
  const auto name = RGWNameToId{info.get_id()};
  RGWObjVersionTracker name_objv;
  // 单独设置名称对象的写版本，与正文版本相互独立。
  name_objv.generate_new_write_ver(dpp->get_cct());

  // 同名索引也按传入的独占策略写入。
  r = impl->write(dpp, y, pool, name_oid, create, name, &name_objv);
  // 索引失败时正文可能已经可见，需尝试补偿。
  if (r < 0) {
    // 按本次正文版本删除，既不恢复被覆盖的旧内容也不替换原错误。
    (void) impl->remove(dpp, y, pool, info_oid, &objv);
    return r;
  }

  // 两步完成后才按需返回能够继续修改正文的写入器。
  if (writer) {
    *writer = std::make_unique<RadosZoneGroupWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 按组 ID 读取本地副本，供阶段应用逻辑比对新旧组名。
int RadosConfigStore::read_zonegroup_by_id(const DoutPrefixProvider* dpp,
                                           optional_yield y,
                                           std::string_view zonegroup_id,
                                           RGWZoneGroup& info,
                                           std::unique_ptr<sal::ZoneGroupWriter>* writer)
{
  const auto& pool = impl->zonegroup_pool;
  // 按稳定 ID 查找，因此名称改变时也能找到旧配置。
  const auto info_oid = zonegroup_info_oid(zonegroup_id);
  RGWObjVersionTracker objv;

  // 读取正文时一并取得版本，改名时可据此发现并发变更。
  int r = impl->read(dpp, y, pool, info_oid, info, &objv);
  // 读取失败就交回错误，是否改走创建路径由上层决定。
  if (r < 0) {
    return r;
  }

  // 需要写入器时保留本地名称和版本，供后续改名时核对。
  if (writer) {
    *writer = std::make_unique<RadosZoneGroupWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 将枚举得到的区域组名解析为包含成员信息的完整配置。
int RadosConfigStore::read_zonegroup_by_name(const DoutPrefixProvider* dpp,
                                             optional_yield y,
                                             std::string_view zonegroup_name,
                                             RGWZoneGroup& info,
                                             std::unique_ptr<sal::ZoneGroupWriter>* writer)
{
  const auto& pool = impl->zonegroup_pool;

  // look up zonegroup id by name
  RGWNameToId name;
  // 以名称构造映射键，这一步尚未按领域筛选。
  const auto name_oid = zonegroup_name_oid(zonegroup_name);
  // 读取索引指向的组 ID，不保留索引写入条件。
  int r = impl->read(dpp, y, pool, name_oid, name, nullptr);
  // 索引已消失时直接上报，枚举与读取之间没有快照保证。
  if (r < 0) {
    return r;
  }

  // 切换到组 ID 对应的正文键。
  const auto info_oid = zonegroup_info_oid(name.obj_id);
  RGWObjVersionTracker objv;
  // 单独取得正文版本，后续修改只以这个版本为依据。
  r = impl->read(dpp, y, pool, info_oid, info, &objv);
  // 若索引残留而正文已删，则按本次读取的错误返回。
  if (r < 0) {
    return r;
  }

  // 创建写入器时取正文中的实际名称，不重新验证查询名。
  if (writer) {
    *writer = std::make_unique<RadosZoneGroupWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 根据领域选定的默认组加载配置，返回可选的正文写入器。
int RadosConfigStore::read_default_zonegroup(const DoutPrefixProvider* dpp,
                                             optional_yield y,
                                             std::string_view realm_id,
                                             RGWZoneGroup& info,
                                             std::unique_ptr<sal::ZoneGroupWriter>* writer)
{
  const auto& pool = impl->zonegroup_pool;

  // read default zonegroup id
  RGWDefaultSystemMetaObjInfo default_info;
  // 默认入口由指定领域决定，与直接按名称查询走不同的键。
  const auto default_oid = default_zonegroup_oid(dpp->get_cct()->_conf, realm_id);
  // 先读默认指针，不对它建立后续写入条件。
  int r = impl->read(dpp, y, pool, default_oid, default_info, nullptr);
  // 无默认入口时不自行推断哪个区域组是主组。
  if (r < 0) {
    return r;
  }

  // 将已解析的 ID 转换为正文对象名。
  const auto info_oid = zonegroup_info_oid(default_info.default_id);
  RGWObjVersionTracker objv;
  // 第二次读取得组配置及其版本，期间默认指针可能已改向。
  r = impl->read(dpp, y, pool, info_oid, info, &objv);
  // 引用存在而目标不可读时仍须返回错误。
  if (r < 0) {
    return r;
  }

  // 只移交选中组的写入器，不为默认指针提供版本保护。
  if (writer) {
    *writer = std::make_unique<RadosZoneGroupWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 组装阶段时分页收集所有区域组名称，所属领域由上层读取正文后判断。
int RadosConfigStore::list_zonegroup_names(const DoutPrefixProvider* dpp,
                                           optional_yield y,
                                           const std::string& marker,
                                           std::span<std::string> entries,
                                           sal::ListResult<std::string>& result)
{
  const auto& pool = impl->zonegroup_pool;
  constexpr auto prefix = [] (std::string oid) -> std::string {
      // 非名称对象返回空串，不占用调用方的条目名额。
      if (!oid.starts_with(zonegroup_names_oid_prefix)) {
        return {};
      }
      // 去除前缀后直接返回组名，尚未核对对应正文是否可读。
      return oid.substr(zonegroup_names_oid_prefix.size());
    };
  // 沿池对象游标继续扫描，结果借用 entries，遍历到末尾时清空下一页游标。
  return impl->list(dpp, y, pool, marker, prefix, entries, result);
}

} // namespace rgw::rados
