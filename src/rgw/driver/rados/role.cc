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

#include "role.h"

#include <optional>
#include <variant>

#include "common/errno.h"
#include "rgw_common.h"
#include "rgw_metadata.h"
#include "rgw_metadata_lister.h"
#include "rgw_role.h"
#include "rgw_string.h"
#include "rgw_tools.h"
#include "rgw_zone.h"
#include "svc_mdlog.h"

#include "account.h"
#include "roles.h"

namespace rgwrados::role {

// RGWRoleInfo is stored in rados objects named "roles.{id}",
// where ids are assumed to be globally unique
// 主记录按全局 ID 寻址，元数据枚举也用此前缀筛选对象。
static const std::string oid_prefix = "roles.";
// read_by_name() is enabled by rados objects
// "{tenant}role_names.{name}" for tenant roles, or
// "{account}role_names.{name}" for account roles
// 名称对象保存从所属范围内的名字到全局 ID 的映射。
constexpr std::string_view name_oid_prefix = "role_names.";
// list() by path/prefix is enabled by rados objects
// "{tenant}role_paths.{path}roles.{id}" for tenant roles.
// see rgwrados::roles::list() for account roles
// 租户列表扫描路径对象，账户列表则查询账户自己的资源表。
constexpr std::string_view path_oid_prefix = "role_paths.";


// 用区域配置选取角色池，按 ID 读取时无需先确定租户。
static rgw_raw_obj get_id_obj(const RGWZoneParams& zone,
                              std::string_view id)
{
  return {zone.roles_pool, string_cat_reserve(oid_prefix, id)};
}

// 从同一系统对象读取角色数据及标签，并按需交回版本、时间和缓存依赖。
static int read_info(const DoutPrefixProvider* dpp, optional_yield y,
                     RGWSI_SysObj& sysobj, const rgw_raw_obj& obj,
                     RGWRoleInfo& info, ceph::real_time* pmtime,
                     RGWObjVersionTracker* pobjv,
                     rgw_cache_entry_info* pcache_info)
{
  bufferlist bl;
  std::map<std::string, bufferlist> attrs;
  // "tagging" doesn't start with RGW_ATTR_PREFIX, don't filter it out
  // 保留没有 RGW 属性前缀的标签，否则读后再写可能丢失标签。
  constexpr bool raw_attrs = true;
  // 用调用方的版本跟踪器读主记录，允许通过 y 让出执行权等待结果。
  int r = rgw_get_system_obj(&sysobj, obj.pool, obj.oid, bl, pobjv,
                             pmtime, y, dpp, &attrs, pcache_info,
                             boost::none, raw_attrs);
  // 保留对象缺失等读取错误，供覆盖写和列举分别判断。
  if (r < 0) {
    return r;
  }

  try {
    auto p = bl.cbegin();
    // 先恢复主记录中的身份、路径和策略等字段。
    decode(info, p);
  } catch (const buffer::error&) {
    // 主记录格式损坏不能当作角色不存在。
    return -EIO;
  }

  // 只有属性中带有标签时才从独立缓冲区解码。
  if (auto i = attrs.find("tagging"); i != attrs.end()) {
    try {
      using ceph::decode;
      auto p = i->second.cbegin();
      // 将标签补入已解码的角色信息。
      decode(info.tags, p);
    } catch (const buffer::error&) {
      ldpp_dout(dpp, 0) << "ERROR: failed to decode attrs " << info.id << dendl;
      // 即使主记录可读，标签损坏也使整次读取失败。
      return -EIO;
    }
  }

  return 0;
}

// 直接按 ID 读取，绕过名称映射和路径列表。
int read_by_id(const DoutPrefixProvider* dpp, optional_yield y,
               RGWSI_SysObj& sysobj, const RGWZoneParams& zone,
               std::string_view role_id, RGWRoleInfo& info,
               ceph::real_time* pmtime, RGWObjVersionTracker* pobjv,
               rgw_cache_entry_info* pcache_info)
{
  // 用传入的 ID 确定主对象，不依赖输出结构中的旧值。
  const rgw_raw_obj& obj = get_id_obj(zone, role_id);
  // 把可选输出原样交给主记录读取逻辑。
  return read_info(dpp, y, sysobj, obj, info, pmtime, pobjv, pcache_info);
}

// 写入角色主记录及扩展属性，索引的建立和补偿留给外层。
static int write_info(const DoutPrefixProvider* dpp, optional_yield y,
                      RGWSI_SysObj& sysobj, const RGWZoneParams& zone,
                      const RGWRoleInfo& info, RGWObjVersionTracker& objv,
                      ceph::real_time mtime, bool exclusive)
{
  std::map<std::string, bufferlist> attrs;
  // 标签非空才构造独立的属性值。
  if (!info.tags.empty()) {
    using ceph::encode;
    bufferlist tagbl;
    // 将整组标签编码到属性缓冲区。
    encode(info.tags, tagbl);
    // 写入时沿用读取端按原始属性名查找的键。
    attrs.emplace("tagging", std::move(tagbl));
  }

  bufferlist bl;
  // 单独编码角色主体，名称和路径对象均不保存这份完整信息。
  encode(info, bl);

  // 以角色 ID 选择主对象，改名不会另建主记录。
  const rgw_raw_obj& obj = get_id_obj(zone, info.id);
  // 独占标志只约束这次系统对象写入，版本和修改时间也随本次写入传递。
  int r = rgw_put_system_obj(dpp, &sysobj, obj.pool, obj.oid,
                             bl, exclusive, &objv, mtime, y, &attrs);
  // 将主记录写入失败的错误码返回外层，以便尝试撤销已建索引。
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write role obj " << obj
        << " with: " << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
}

// 把单个索引对象的地址和版本放在一起，供写入或延后清理使用。
struct IndexObj {
  // 指向名称映射或租户路径占位对象。
  rgw_raw_obj obj;
  // 跟踪该索引自己的版本，不能借用角色主记录的版本。
  RGWObjVersionTracker objv;
};

// 根据所属范围构造名称键，查询和创建必须采用相同的大小写规则。
static rgw_raw_obj get_name_obj(const RGWZoneParams& zone,
                                std::string_view tenant,
                                const rgw_account_id& account,
                                std::string_view name)
{
  // 没有关联账户时，租户名限定查找范围并保留角色名原样。
  if (account.empty()) {
    // use tenant as prefix
    std::string oid = string_cat_reserve(tenant, name_oid_prefix, name);
    return {zone.roles_pool, std::move(oid)};
  } else {
    // names are case-insensitive, so store them in lower case
    // 复制后再转小写，以保留角色信息中的名字拼写。
    std::string lower_name{name};
    boost::algorithm::to_lower(lower_name);
    // use account id as prefix
    // 账户内不同大小写的同名角色会竞争同一个名称对象。
    std::string oid = string_cat_reserve(account, name_oid_prefix, lower_name);
    return {zone.roles_pool, std::move(oid)};
  }
}
// 从一份新旧角色快照中提取完整的名称定位信息。
static rgw_raw_obj get_name_obj(const RGWZoneParams& zone,
                                const RGWRoleInfo& info)
{
  return get_name_obj(zone, info.tenant, info.account_id, info.name);
}

// 独占创建名称映射，避免覆盖已占用该名称的角色。
static int write_name(const DoutPrefixProvider* dpp, optional_yield y,
                      RGWSI_SysObj& sysobj, const std::string& role_id,
                      IndexObj& index)
{
  RGWNameToId nameToId;
  // 映射只携带目标 ID，取完整角色仍需第二次读取。
  nameToId.obj_id = role_id;

  bufferlist bl;
  // 按名称查询端使用的映射格式编码。
  encode(nameToId, bl);

  // 即使主记录允许覆盖，这里也固定要求名称对象尚不存在。
  return rgw_put_system_obj(dpp, &sysobj, index.obj.pool, index.obj.oid, bl,
                            true, &index.objv, ceph::real_time(), y);
}

// 解析名称对象，同时保留该对象的版本以供改名后清理。
static int read_name(const DoutPrefixProvider* dpp, optional_yield y,
                     RGWSI_SysObj& sysobj, IndexObj& name,
                     RGWNameToId& name_to_id)
{
  bufferlist bl;
  // 读取映射时不取修改时间，版本写入索引自身的跟踪器。
  int r = rgw_get_system_obj(&sysobj, name.obj.pool, name.obj.oid,
                             bl, &name.objv, nullptr, y, dpp);
  // 上层需要区分旧映射已经消失和读取故障。
  if (r < 0) {
    ldpp_dout(dpp, 4) << "failed to read role name object " << name.obj
        << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  try {
    auto p = bl.cbegin();
    // 取出目标 ID，供按名查询或核对旧名字归属。
    decode(name_to_id, p);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 4) << "failed to decode role name object: "
        << e.what() << dendl;
    // 无法解析映射时禁止继续按未知 ID 访问主对象。
    return -EIO;
  }
  return 0;
}

// 删除单独存放的索引对象，由调用方决定是否忽略失败。
static int remove_index(const DoutPrefixProvider* dpp, optional_yield y,
                        RGWSI_SysObj& sysobj, IndexObj& index)
{
  // 若此前读过索引，删除时带上读版本以检查期间的变更。
  int r = rgw_delete_system_obj(dpp, &sysobj, index.obj.pool,
                                index.obj.oid, &index.objv, y);
  // 清理失败仍返回原错误，日志记录可能残留的对象。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "WARNING: failed to remove "
        << index.obj << " with " << cpp_strerror(r) << dendl;
  }
  return r;
}

// 空值表示本次没有需要撤销或淘汰的名称对象。
using NameIndex = std::optional<IndexObj>;

// 让未改名和改名路径共用同一套收尾步骤。
static int remove_index(const DoutPrefixProvider* dpp, optional_yield y,
                        RGWSI_SysObj& sysobj, NameIndex& index)
{
  // 仅在已记录目标时发出删除，空值直接视作清理完成。
  if (index) {
    return remove_index(dpp, y, sysobj, *index);
  }
  return 0;
}


// 把租户、路径和带前缀的角色 ID 拼进对象名，供前缀枚举反解。
static rgw_raw_obj get_tenant_path_obj(const RGWZoneParams& zone,
                                       const RGWRoleInfo& info)
{
  std::string oid = string_cat_reserve(info.tenant, path_oid_prefix,
                                       info.path, oid_prefix, info.id);
  return {zone.roles_pool, std::move(oid)};
}

// 独占创建租户路径占位对象，名称本身已包含列举所需的信息。
static int write_tenant_path(const DoutPrefixProvider* dpp, optional_yield y,
                             RGWSI_SysObj& sysobj, IndexObj& path)
{
  bufferlist bl;
  // 写入空内容并携带独立版本，已有同键对象会使创建失败。
  return rgw_put_system_obj(dpp, &sysobj, path.obj.pool, path.obj.oid, bl,
                            true, &path.objv, ceph::real_time(), y);
}

// 读取旧路径对象只为确认存在性和取得待删版本。
static int read_tenant_path(const DoutPrefixProvider* dpp, optional_yield y,
                            RGWSI_SysObj& sysobj, IndexObj& path)
{
  bufferlist bl;
  // 空内容无需解码，保留对象版本供稍后的条件删除。
  return rgw_get_system_obj(&sysobj, path.obj.pool, path.obj.oid,
                            bl, &path.objv, nullptr, y, dpp);
}

// 账户内的角色以共享资源表中的一条记录参与列举。
struct AccountIndex {
  // 指向整个账户的角色列表对象。
  rgw_raw_obj obj;
  // 借用角色快照中的名称，清理前快照必须保持有效。
  std::string_view name;
};

// 从账户列表按名称移除一项，保留其他角色。
static int remove_index(const DoutPrefixProvider* dpp,
                        optional_yield y, librados::Rados& rados,
                        const AccountIndex& index)
{
  // 调用资源表删除操作，此处不检查映射的角色 ID。
  return roles::remove(dpp, y, rados, index.obj, index.name);
}

// 空状态、租户路径对象和账户列表项分别对应三种清理动作。
using PathIndex = std::variant<std::monostate, IndexObj, AccountIndex>;

// 建立角色列举入口，仅在成功后交回可用于补偿的索引。
static int write_path(const DoutPrefixProvider* dpp, optional_yield y,
                      librados::Rados& rados, RGWSI_SysObj& sysobj,
                      const RGWZoneParams& zone, const RGWRoleInfo& info,
                      PathIndex& index)
{
  // 有账户的角色以名称为表键，路径作为列表过滤字段。
  if (!info.account_id.empty()) {
    // add the new role to its account
    AccountIndex path;
    // 选取该账户共享的角色表。
    path.obj = account::get_roles_obj(zone, info.account_id);
    // 保存删除该表项时要用的原始名称。
    path.name = info.name;

    // 账户表已有同名条目时拒绝替换。
    constexpr bool exclusive = true;
    // 此处用 uint32_t 的最大值作为账户角色条数上限。
    constexpr uint32_t no_limit = std::numeric_limits<uint32_t>::max();
    // 将名称、路径和角色 ID 作为一条资源记录写入。
    int r = roles::add(dpp, y, rados, path.obj, info, exclusive, no_limit);
    // 冲突或写失败时不登记待撤销项，避免删除原有条目。
    if (r < 0) {
      ldpp_dout(dpp, 1) << "failed to add role to account "
          << path.obj << " with: " << cpp_strerror(r) << dendl;
      return r;
    }
    // 保留表地址与名称，主记录写失败后可按名移除。
    index = std::move(path);
  } else {
    // write the new path object
    IndexObj path;
    // 租户路径由对象名表达，各角色分别占用自己的对象。
    path.obj = get_tenant_path_obj(zone, info);
    // 为路径对象生成独立写版本。
    path.objv.generate_new_write_ver(dpp->get_cct());

    // 先确认路径占位写成功，再允许外层写主记录。
    int r = write_tenant_path(dpp, y, sysobj, path);
    // 创建失败时由外层负责回收可能已建的名称映射。
    if (r < 0) {
      ldpp_dout(dpp, 1) << "failed to write role path obj "
          << path.obj << " with: " << cpp_strerror(r) << dendl;
      return r;
    }
    // 连同版本一起移交新路径对象。
    index = std::move(path);
  }
  return 0;
}

// 根据实际建成或查到的索引类型执行对应清理。
static int remove_index(const DoutPrefixProvider* dpp,
                        optional_yield y, librados::Rados& rados,
                        RGWSI_SysObj& sysobj, PathIndex& index)
{
  // 空状态直接成功，其他状态分别删除整个路径对象或单个账户表项。
  return std::visit(fu2::overload(
          [&] (std::monostate&) { return 0; },
          [&] (IndexObj& path) {
            // 租户路径走系统对象删除接口。
            return remove_index(dpp, y, sysobj, path);
          },
          [&] (AccountIndex& path) {
            // 账户路径只移除资源表里的同名键。
            return remove_index(dpp, y, rados, path);
          }), index);
}

// 按名称分两次读取，映射存在时主记录仍可能尚未写入或已经删除。
int read_by_name(const DoutPrefixProvider* dpp, optional_yield y,
                 RGWSI_SysObj& sysobj, const RGWZoneParams& zone,
                 std::string_view tenant, const rgw_account_id& account,
                 std::string_view name, RGWRoleInfo& info,
                 ceph::real_time* pmtime, RGWObjVersionTracker* pobjv,
                 rgw_cache_entry_info* pcache_info)
{
  IndexObj n;
  // 用调用方给出的所属范围确定名字所在的对象。
  n.obj = get_name_obj(zone, tenant, account, name);

  RGWNameToId name_to_id;
  // 先从名称映射取得角色 ID。
  int r = read_name(dpp, y, sysobj, n, name_to_id);
  // 映射读取失败时不再尝试扫描路径或主记录。
  if (r < 0) {
    return r;
  }

  // 以解析出的 ID 回读角色，时间、版本和缓存依赖均取自主对象。
  return read_by_id(dpp, y, sysobj, zone, name_to_id.obj_id,
                    info, pmtime, pobjv, pcache_info);
}

// 先占用新索引，再写角色主记录，最后清旧索引并按需记日志。
int write(const DoutPrefixProvider* dpp, optional_yield y,
          librados::Rados& rados, RGWSI_SysObj& sysobj, RGWSI_MDLog* mdlog,
          const RGWZoneParams& zone, const RGWRoleInfo& info,
          RGWObjVersionTracker& objv, ceph::real_time mtime,
          bool exclusive)
{
  int r = 0;

  // read existing info in case we need to remove its name/path
  RGWRoleInfo old;
  RGWRoleInfo* old_info = nullptr;
  // 独占创建不读取旧状态，非独占写才需要识别哪些索引可复用。
  if (!exclusive) {
    // 旧快照只用于比较和清理，不替换调用方传入的主对象版本。
    r = read_by_id(dpp, y, sysobj, zone, info.id, old);
    // 未找到旧记录时按新增准备索引。
    if (r == -ENOENT) {
    } else if (r < 0) {
      // 其他读取错误使旧索引归属不明，停止写入。
      return r;
    } else {
      // 只有读取成功才把旧快照交给后续比较。
      old_info = &old;
    }
  }

  // 原始名称、租户和账户必须都相同才能跳过名称写入。
  const bool same_name = old_info &&
      old_info->tenant == info.tenant &&
      old_info->account_id == info.account_id &&
      old_info->name == info.name;
  // 路径复用只比较所属范围和路径，单独改名不会触发此处的列表更新。
  const bool same_path = old_info &&
      old_info->tenant == info.tenant &&
      old_info->account_id == info.account_id &&
      old_info->path == info.path;

  // 旧索引先记下待删目标，主记录写成功前仍保留它们。
  NameIndex remove_name;
  PathIndex remove_path;
  // 只有旧快照存在才有可淘汰的索引。
  if (old_info) {
    // 防止用与寻址 ID 不符的旧记录推导删除目标。
    if (old_info->id != info.id) {
      ldpp_dout(dpp, 1) << "ERROR: can't modify role id" << dendl;
      return -EINVAL;
    }
    // 名称变化且旧名称非空时，先核实映射仍属于当前角色。
    if (!same_name && !old_info->name.empty()) {
      IndexObj name;
      // 用旧所属范围定位，避免跨账户变更时误查新名字。
      name.obj = get_name_obj(zone, *old_info);
      RGWNameToId name_to_id;
      // 同时取得当前映射的目标和版本。
      r = read_name(dpp, y, sysobj, name, name_to_id);
      // 映射已不存在就无需安排删除。
      if (r == -ENOENT) {
        // leave remove_name empty
      } else if (r < 0) {
        // 读取失败不能证明归属，直接终止修改。
        return r;
      // 只登记仍指向本角色的映射，跳过已改指其他 ID 的名称。
      } else if (name_to_id.obj_id == info.id) {
        remove_name = std::move(name);
      }
    }
    // 路径或所属范围改变时才准备清理旧列举入口。
    if (!same_path) {
      // 旧角色属于账户时保存原表和原名，不预读表项版本。
      if (!old_info->account_id.empty()) {
        AccountIndex path;
        // 旧账户决定删除发生在哪个列表中。
        path.obj = account::get_roles_obj(zone, old_info->account_id);
        // 名称视图借用函数内一直存活的旧快照。
        path.name = old_info->name;
        remove_path = std::move(path);
      } else {
        // look up tenant path
        IndexObj path;
        // 租户路径需要从旧路径和 ID 还原完整对象名。
        path.obj = get_tenant_path_obj(zone, *old_info);
        // 读取待删路径的版本，避免清理时沿用主对象版本。
        r = read_tenant_path(dpp, y, sysobj, path);
        // 旧路径缺失不阻止建立新路径。
        if (r == -ENOENT) {
          // leave remove_path empty
        } else if (r < 0) {
          // 其他失败发生在新索引写入之前，可直接返回。
          return r;
        } else {
          // 保存确实读到的路径供主记录更新后删除。
          remove_path = std::move(path);
        }
      }
    }
  } // old_info

  // write the new name object, fail on conflict
  NameIndex new_name;
  // 只有新名称非空且不可复用时才尝试占名。
  if (!same_name && !info.name.empty()) {
    IndexObj name;
    // 按新所属范围和名称计算实际竞争的键。
    name.obj = get_name_obj(zone, info);
    // 新名称对象使用独立于旧映射的写版本。
    name.objv.generate_new_write_ver(dpp->get_cct());

    // 独占写入名称到 ID 的映射，此时主对象尚未更新。
    r = write_name(dpp, y, sysobj, info.id, name);
    // 占名失败直接返回，保留原主记录和旧索引。
    if (r < 0) {
      ldpp_dout(dpp, 1) << "failed to write name obj "
          << name.obj << " with: " << cpp_strerror(r) << dendl;
      return r;
    }
    // 保存本次新建的映射，后续失败时只撤销这一项。
    new_name = std::move(name);
  }

  // check for path conflict
  PathIndex new_path;
  // 路径未变时沿用旧入口，否则先建立新列举入口。
  if (!same_path) {
    // 按角色所属范围选择租户占位对象或账户资源表。
    r = write_path(dpp, y, rados, sysobj, zone, info, new_path);
    // 列举入口创建失败时尚未写主记录。
    if (r < 0) {
      // roll back new name object
      // 尝试撤销新名称，清理错误不覆盖原始失败。
      std::ignore = remove_index(dpp, y, sysobj, new_name);
      return r;
    }
  }

  // write info by id
  // 索引准备完成后才写主对象，先看到索引的读者可能仍读到旧值或缺失。
  r = write_info(dpp, y, sysobj, zone, info, objv, mtime, exclusive);
  // 主记录写失败时保留旧索引，并分别尝试清理本次新增的两项。
  if (r < 0) {
    // roll back the new name/path indices
    // 即使名称回收失败也继续清理列举入口。
    std::ignore = remove_index(dpp, y, sysobj, new_name);
    // 路径清理结果同样不替换主记录的写错误。
    std::ignore = remove_index(dpp, y, rados, sysobj, new_path);
    return r;
  }

  // remove the old name/path indices
  // 主记录成功后才移除旧名称，失败可能留下额外映射。
  std::ignore = remove_index(dpp, y, sysobj, remove_name);
  // 旧列举入口清理失败也不回滚已写入的角色。
  std::ignore = remove_index(dpp, y, rados, sysobj, remove_path);

  // record in the mdlog on success
  // 未提供日志服务时直接以主记录写成功结束。
  if (mdlog) {
    // 以角色 ID 和主对象版本记录完成状态，日志失败会返回但不会撤销写入。
    return mdlog->complete_entry(dpp, y, "roles", info.id, &objv);
  }
  return 0;
}

// 按 ID 先删除角色主记录，再尽力清理名称和列举入口。
static int remove_by_id(const DoutPrefixProvider* dpp, optional_yield y,
                        librados::Rados& rados, RGWSI_SysObj& sysobj,
                        RGWSI_MDLog* mdlog, const RGWZoneParams& zone,
                        std::string_view role_id)
{
  // 用角色 ID 确定对象地址，后续读取和删除都使用该地址。
  const rgw_raw_obj& obj = get_id_obj(zone, role_id);

  RGWRoleInfo info;
  // 读取角色当前的名称、路径和主对象版本供删除使用。
  int r = read_info(dpp, y, sysobj, obj, info,
                    nullptr, &info.objv_tracker, nullptr);
  // 读取失败时没有可用快照，不能据此重建索引键。
  if (r < 0) {
    return r;
  }

  // delete role info
  // 传入刚读到的主对象版本，避免删除随后被更新的记录。
  r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid,
                            &info.objv_tracker, y);
  // 主对象删除失败时保留索引且不记录完成。
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to remove role "
        << info.id << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  // delete the name object
  // 空名称没有对应的名称索引需要回收。
  if (!info.name.empty()) {
    IndexObj name;
    // 按主记录中的名称构造索引，这里没有重新读取映射版本。
    name.obj = get_name_obj(zone, info);
    // 忽略名称删除失败，按名查到的 ID 可能已经失效。
    std::ignore = remove_index(dpp, y, sysobj, name);
  }

  // delete the path object
  // 根据删除前的所属范围选择账户列表或租户路径。
  if (!info.account_id.empty()) {
    AccountIndex path;
    // 账户角色共用列表对象，删除时还要指定角色名。
    path.obj = account::get_roles_obj(zone, info.account_id);
    path.name = info.name;
    // 移除单个表项失败不改变主记录删除结果。
    std::ignore = remove_index(dpp, y, rados, path);
  } else {
    IndexObj path;
    // 租户角色按原路径和 ID 找到独立占位对象。
    path.obj = get_tenant_path_obj(zone, info);
    // 路径清理失败留下的无主条目可在列举回读时跳过。
    std::ignore = remove_index(dpp, y, sysobj, path);
  }

  // record in the mdlog on success
  // 仅在提供日志服务时记录删除完成。
  if (mdlog) {
    // 返回记日志的结果，此时主记录已删除。
    return mdlog->complete_entry(dpp, y, "roles", info.id, &info.objv_tracker);
  }
  return 0;
}

// 按名称删除时先解析 ID，真正删除使用随后读取的主记录版本。
int remove(const DoutPrefixProvider* dpp, optional_yield y,
           librados::Rados& rados, RGWSI_SysObj& sysobj, RGWSI_MDLog* mdlog,
           const RGWZoneParams& zone, std::string_view tenant,
           const rgw_account_id& account, std::string_view name)
{
  IndexObj n;
  // 使用与查询一致的名称归一化规则。
  n.obj = get_name_obj(zone, tenant, account, name);
  RGWNameToId name_to_id;

  // 从名称对象取得待删角色 ID。
  int r = read_name(dpp, y, sysobj, n, name_to_id);
  // 名称不存在或无法解码时原样返回错误。
  if (r < 0) {
    return r;
  }

  // 转入按 ID 删除，名称读取和主记录删除分属不同对象。
  return remove_by_id(dpp, y, rados, sysobj, mdlog, zone, name_to_id.obj_id);
}


// 从租户路径对象取一页候选 ID，逐项读取完整角色。
int list_tenant(const DoutPrefixProvider* dpp, optional_yield y,
                RGWSI_SysObj& sysobj, const RGWZoneParams& zone,
                std::string_view tenant, const std::string& marker,
                int max_items, std::string_view path_prefix,
                std::vector<RGWRoleInfo>& roles, std::string& next_marker)
{
  // List all roles if path prefix is empty
  std::string prefix;
  // 指定路径时将它拼到租户路径前缀后，缩小扫描范围。
  if (!path_prefix.empty()) {
    prefix = string_cat_reserve(tenant, path_oid_prefix, path_prefix);
  } else {
    // 未指定路径时以根路径匹配该租户的全部角色路径。
    prefix = string_cat_reserve(tenant, path_oid_prefix, "/");
  }

  // 从区域角色池取得枚举操作。
  auto pool = sysobj.get_pool(zone.roles_pool);
  auto listing = pool.op();
  // 用上页标记恢复扫描，并把范围限定在路径对象上。
  int r = listing.init(dpp, marker, prefix);
  // 初始化失败时不能继续取页。
  if (r < 0) {
    return r;
  }

  std::vector<std::string> oids;
  bool truncated = false;
  // 限制的是本次扫描所得对象数，过滤后实际返回的角色可能更少。
  r = listing.get_next(dpp, max_items, &oids, &truncated);
  // 取页失败时不解析尚未确认的对象名。
  if (r < 0) {
    return r;
  }

  // 每个候选路径对象都需从名称尾部恢复角色 ID。
  for (auto& oid : oids) {
    // remove the entire prefix
    // 去掉已匹配部分，避免将请求前缀本身误作 ID 分隔符。
    oid.erase(0, prefix.size());
    // verify that the entire oid_prefix is still present (path_prefix may have
    // matched part of it)
    // 从末尾定位分隔符，允许路径中也出现同样的文本。
    size_t pos = oid.rfind(oid_prefix);
    // 若过滤前缀吞掉部分分隔符，就跳过无法还原的候选。
    if (pos == std::string::npos) {
      continue;
    }
    // after trimming the oid_prefix, we should be left with just the role id
    // 删除路径余段和分隔符，只保留回读主记录的 ID。
    oid.erase(0, pos + oid_prefix.size());

    RGWRoleInfo info;
    // 列表返回完整角色，不能仅凭占位对象认定角色存在。
    r = read_by_id(dpp, y, sysobj, zone, oid, info, nullptr, nullptr, nullptr);
    // 并发删除或索引先于主记录出现都可能使回读落空。
    if (r == -ENOENT) {
      continue; // ok, listing race with deletion
    }
    // 其他错误中断列举，已追加的结果不会清空。
    if (r < 0) {
      return r;
    }
    // 只追加成功解码的角色。
    roles.push_back(std::move(info));
  }

  // 只有底层扫描截断时才设置输出标记，末页不主动清空它。
  if (truncated) {
    // 续查位置取自扫描器，与最后一个成功回读的角色无关。
    listing.get_marker(&next_marker);
  }
  return 0;
}


// 把角色快照及其版本、时间包装为通用元数据对象。
class MetadataObject : public RGWMetadataObject {
  // 自持角色信息副本，避免引用一次读取的局部变量。
  RGWRoleInfo info;
public:
  // 基类保存元数据版本和修改时间，派生类复制角色内容。
  MetadataObject(const RGWRoleInfo& info, const obj_version& v, real_time m)
    : RGWMetadataObject(v, m), info(info) {}

  // 按角色的元数据格式输出内容供元数据接口传输。
  void dump(Formatter *f) const override {
    info.dump(f);
  }

  // 允许写入路径在快照上补入元数据修改时间。
  RGWRoleInfo& get_role_info() {
    return info;
  }
};

// 将主记录对象名转换成元数据服务使用的角色 ID。
class MetadataLister : public RGWMetadataLister {
 public:
  // 沿用基类的池枚举上下文。
  using RGWMetadataLister::RGWMetadataLister;

  // 将一页已按主对象前缀筛选的对象名追加为元数据键。
  virtual void filter_transform(std::vector<std::string>& oids,
                                std::list<std::string>& keys) {
    // remove the oid prefix from keys
    constexpr auto trim = [] (const std::string& oid) {
      // 只剥离固定前缀，保留完整 ID。
      return oid.substr(oid_prefix.size());
    };
    // 按扫描次序输出，保留调用者已收集的键。
    std::transform(oids.begin(), oids.end(),
                   std::back_inserter(keys),
                   trim);
  }
};

// 为角色元数据的读取、同步写入、删除和分页提供统一入口。
class MetadataHandler : public RGWMetadataHandler {
  // 账户角色列表操作借用的集群连接。
  librados::Rados& rados;
  // 访问角色池的主记录和独立索引。
  RGWSI_SysObj& sysobj;
  // 用主对象版本记录元数据变更完成。
  RGWSI_MDLog& mdlog;
  // 提供当前区域的角色池和账户索引位置。
  const RGWZoneParams& zone;
 public:
  // 借用已初始化的服务，处理器自身不负责关闭它们。
  MetadataHandler(librados::Rados& rados, RGWSI_SysObj& sysobj,
                  RGWSI_MDLog& mdlog, const RGWZoneParams& zone)
    : rados(rados), sysobj(sysobj), mdlog(mdlog), zone(zone) {}

  // 注册类型与写入完成日志的分区名保持一致。
  std::string get_type() final { return "roles";  }

  // 从元数据请求中的角色内容和外部版本信息构造待写快照。
  RGWMetadataObject* get_meta_obj(JSONObj *jo,
                                  const obj_version& objv,
                                  const ceph::real_time& mtime) override
  {
    RGWRoleInfo info;

    try {
      // 先按角色结构解析请求体。
      info.decode_json(jo);
    } catch (JSONDecoder:: err& e) {
      // 格式不合法时用空指针拒绝构造元数据对象。
      return nullptr;
    }

    // 成功后由元数据调用方接管新对象。
    return new MetadataObject(info, objv, mtime);
  }

  // 将元数据键直接解释为角色 ID。
  int get(std::string& entry, RGWMetadataObject** obj,
          optional_yield y, const DoutPrefixProvider* dpp) override
  {
    RGWRoleInfo info;
    // 连同主记录一起取出读版本和修改时间。
    int ret = read_by_id(dpp, y, sysobj, zone, entry, info,
                         &info.mtime, &info.objv_tracker);
    // 读取失败不设置输出对象。
    if (ret < 0) {
      return ret;
    }

    // 用实际读版本封装结果，供调用方比较元数据状态。
    *obj = new MetadataObject(info, info.objv_tracker.read_version, info.mtime);
    return 0;
  }

  // 同步写允许覆盖，沿用角色写入的索引维护路径。
  int put(std::string& entry, RGWMetadataObject* obj,
          RGWObjVersionTracker& objv_tracker,
          optional_yield y, const DoutPrefixProvider* dpp,
          RGWMDLogSyncType type, bool from_remote_zone) override
  {
    auto robj = static_cast<MetadataObject*>(obj);
    // 从封装的角色信息取得写入目标，未另用入口键改写 ID。
    auto& info = robj->get_role_info();
    // 将外层元数据时间传给主记录写入操作。
    info.mtime = robj->get_mtime();

    // 非独占写会读取旧记录并比较索引。
    constexpr bool exclusive = false;
    // 这里传入角色自身的版本跟踪器，未使用形参中的跟踪器。
    int ret = write(dpp, y, rados, sysobj, &mdlog, zone, info,
                    info.objv_tracker, info.mtime, exclusive);
    // 仅成功时转换为元数据框架的已应用状态。
    return ret < 0 ? ret : STATUS_APPLIED;
  }

  // 按元数据键删除，主记录版本由删除过程重新读取。
  int remove(std::string& entry, RGWObjVersionTracker& objv_tracker,
             optional_yield y, const DoutPrefixProvider *dpp) override
  {
    return remove_by_id(dpp, y, rados, sysobj, &mdlog, zone, entry);
  }

  // 角色处理器不执行通用修改回调，调用方会收到不支持错误。
  int mutate(const std::string& entry, const ceph::real_time& mtime,
             RGWObjVersionTracker* objv_tracker, optional_yield y,
             const DoutPrefixProvider* dpp, RGWMDLogStatus op_type,
             std::function<int()> f) override
  {
    return -ENOTSUP; // unused
  }

  // 创建只扫描角色主记录的分页句柄。
  int list_keys_init(const DoutPrefixProvider* dpp,
                     const std::string& marker,
                     void** phandle) override
  {
    // 使用角色池而非账户资源列表作为枚举范围。
    const auto& pool = zone.roles_pool;
    // 初始化期间由局部智能指针持有扫描器。
    auto lister = std::make_unique<MetadataLister>(sysobj.get_pool(pool));
    // 从传入标记开始筛选主记录前缀。
    int ret = lister->init(dpp, marker, oid_prefix);
    // 失败直接返回，局部指针负责释放扫描器。
    if (ret < 0) {
      return ret;
    }
    // 成功后交由调用者持有，列举结束时须调用完成接口。
    *phandle = lister.release(); // release ownership
    return 0;
  }

  // 沿用上次扫描状态，返回至多一页键以及是否有后续页。
  int list_keys_next(const DoutPrefixProvider* dpp,
                     void* handle, int max,
                     std::list<std::string>& keys,
                     bool* truncated) override
  {
    auto lister = static_cast<RGWMetadataLister*>(handle);
    // 由基类取页并调用角色专用的键转换方法。
    return lister->get_next(dpp, max, keys, truncated);
  }

  // 释放初始化阶段交出的扫描器及其池枚举状态。
  void list_keys_complete(void *handle) override
  {
    delete static_cast<RGWMetadataLister*>(handle);
  }

  // 返回池枚举的续查位置，供后续重新初始化。
  std::string get_marker(void *handle) override
  {
    auto lister = static_cast<RGWMetadataLister*>(handle);
    return lister->get_marker();
  }
};


// 为服务注册表构造独占持有的角色元数据处理器。
auto create_metadata_handler(librados::Rados& rados,
                             RGWSI_SysObj& sysobj,
                             RGWSI_MDLog& mdlog,
                             const RGWZoneParams& zone)
    -> std::unique_ptr<RGWMetadataHandler>
{
  return std::make_unique<MetadataHandler>(rados, sysobj, mdlog, zone);
}

} // rgwrados::role
