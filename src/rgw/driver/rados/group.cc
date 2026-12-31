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

#include "group.h"

#include <boost/algorithm/string.hpp>
#include "common/errno.h"
#include "account.h"
#include "groups.h"
#include "rgw_common.h"
#include "rgw_metadata.h"
#include "rgw_metadata_lister.h"
#include "rgw_obj_types.h"
#include "rgw_string.h"
#include "rgw_tools.h"
#include "rgw_user.h"
#include "rgw_zone.h"
#include "services/svc_sys_obj.h"

namespace rgwrados::group {

// 元数据枚举用此标记筛选按组 ID 保存的主记录。
static constexpr std::string_view info_oid_prefix = "info.";
// 组名映射与主记录同池，按账户和小写名称寻址。
static constexpr std::string_view name_oid_prefix = "name.";
// 每个组另有一个用户目录，组改名不改变成员目录键。
static constexpr std::string_view users_oid_prefix = "users.";

// metadata keys/objects
// 用组 ID 生成成员目录键，避免依赖可变的组名。
std::string get_users_key(std::string_view group_id) {
  return string_cat_reserve(users_oid_prefix, group_id);
}
// 组池中的成员目录供列举组内用户使用。
rgw_raw_obj get_users_obj(const RGWZoneParams& zone,
                          std::string_view group_id) {
  return {zone.group_pool, get_users_key(group_id)};
}

// 主记录键不包含账户名或路径。
static std::string get_group_key(std::string_view group_id) {
  return string_cat_reserve(info_oid_prefix, group_id);
}
// 将组 ID 解析为当前区域组池中的主对象地址。
static rgw_raw_obj get_group_obj(const RGWZoneParams& zone,
                                 std::string_view group_id) {
  return {zone.group_pool, get_group_key(group_id)};
}

// 同一账户下不同大小写的组名会得到相同的映射键。
static std::string get_name_key(std::string_view account,
                                std::string_view name) {
  // names are case-insensitive, so store them in lower case
  std::string lower_name{name};
  // 只折叠名称部分，账户 ID 保持原样。
  boost::algorithm::to_lower(lower_name);
  return string_cat_reserve(name_oid_prefix, account, "$", lower_name);
}
// 把账户范围内的名称键定位到组池。
static rgw_raw_obj get_name_obj(const RGWZoneParams& zone,
                                std::string_view account,
                                std::string_view name) {
  return {zone.group_pool, get_name_key(account, name)};
}


// 保存名称映射的地址、目标及独立版本，供改名时核实归属。
struct NameObj {
  // 地址包含账户 ID 和规范化后的名称。
  rgw_raw_obj obj;
  // 载荷中的 ID 用于回查组信息。
  RGWUID data;
  // 删除旧映射时用其读版本检测并发替换。
  RGWObjVersionTracker objv;
};

// 从名称对象取得目标组 ID 与映射版本。
static int read_name(const DoutPrefixProvider* dpp,
                     optional_yield y,
                     RGWSI_SysObj& sysobj,
                     NameObj& name)
{
  bufferlist bl;
  // 只请求名称载荷和版本，组属性留给主记录读取。
  int r = rgw_get_system_obj(&sysobj, name.obj.pool, name.obj.oid,
                             bl, &name.objv, nullptr, y, dpp);
  // 把缺项和存储错误分别传给查找或重名检查路径。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "failed to read " << name.obj.oid
        << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  try {
    auto p = bl.cbegin();
    // 按标识对象格式解码，不能把映射内容当成组详情。
    decode(name.data, p);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode group name: "
        << e.what() << dendl;
    // 损坏的映射不允许当作空闲名称。
    return -EIO;
  }
  return 0;
}

// 用排他创建避免覆盖预检之后出现的同名映射。
static int write_name(const DoutPrefixProvider* dpp,
                      optional_yield y,
                      RGWSI_SysObj& sysobj,
                      NameObj& name)
{
  bufferlist bl;
  // 编码目标 ID，组名本身已包含在对象键中。
  encode(name.data, bl);

  constexpr bool exclusive = true;
  // 此处使用名称对象自己的版本，与组主写是否排他无关。
  return rgw_put_system_obj(dpp, &sysobj, name.obj.pool,
                            name.obj.oid, bl, exclusive,
                            &name.objv, ceph::real_time{}, y);
}


// 按 ID 读取组信息、属性和版本并检查主键一致性。
int read(const DoutPrefixProvider* dpp,
         optional_yield y,
         RGWSI_SysObj& sysobj,
         const RGWZoneParams& zone,
         std::string_view id,
         RGWGroupInfo& info,
         std::map<std::string, ceph::buffer::list>& attrs,
         ceph::real_time& mtime,
         RGWObjVersionTracker& objv)
{
  // 已知组 ID 时可绕过名称和账户目录。
  const rgw_raw_obj obj = get_group_obj(zone, id);

  bufferlist bl;
  // 同步取得修改时间与读版本供元数据导出和更新使用。
  int r = rgw_get_system_obj(&sysobj, obj.pool, obj.oid, bl,
                             &objv, &mtime, y, dpp, &attrs);
  // 缺失的主记录由列组调用方决定是否跳过。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "group lookup with id=" << id
        << " failed: " << cpp_strerror(r) << dendl;
    return r;
  }

  try {
    auto p = bl.cbegin();
    // 解码组字段，组成员列表不在这次读取范围内。
    decode(info, p);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode group info: "
        << e.what() << dendl;
    // 编码无效时向上报告数据错误。
    return -EIO;
  }
  // 载荷与请求 ID 不符时不能把该组交给调用者。
  if (info.id != id) {
    ldpp_dout(dpp, 0) << "ERROR: read group id mismatch "
        << info.id << " != " << id << dendl;
    return -EIO;
  }
  return 0;
}

// 分两次读取把账户内的组名解析成组快照。
int read_by_name(const DoutPrefixProvider* dpp,
                 optional_yield y,
                 RGWSI_SysObj& sysobj,
                 const RGWZoneParams& zone,
                 std::string_view tenant,
                 std::string_view name,
                 RGWGroupInfo& info,
                 std::map<std::string, ceph::buffer::list>& attrs,
                 RGWObjVersionTracker& objv)
{
  // 此处形参虽名为租户，SAL 实际传入账户 ID。
  auto nameobj = NameObj{.obj = get_name_obj(zone, tenant, name)};
  // 映射缺失时直接返回，不扫描账户组列表补查。
  int r = read_name(dpp, y, sysobj, nameobj);
  if (r < 0) {
    return r;
  }
  ceph::real_time mtime; // ignored
  // 第二次读取只校验组 ID，未重新比较当前组名。
  return read(dpp, y, sysobj, zone, nameobj.data.id, info, attrs, mtime, objv);
}


// 先检查新旧映射，再写组主记录并尽力维护两个查询入口。
int write(const DoutPrefixProvider* dpp,
          optional_yield y,
          RGWSI_SysObj& sysobj,
          librados::Rados& rados,
          const RGWZoneParams& zone,
          const RGWGroupInfo& info,
          const RGWGroupInfo* old_info,
          const std::map<std::string, ceph::buffer::list>& attrs,
          ceph::real_time mtime,
          bool exclusive,
          RGWObjVersionTracker& objv)
{
  // 以组 ID 选取主记录，更新不能改变这个 ID。
  const rgw_raw_obj obj = get_group_obj(zone, info.id);

  // 名称按原文比较且不包含路径，单改路径不会刷新账户目录项。
  const bool same_name = old_info
      && old_info->account_id == info.account_id
      && old_info->name == info.name;

  // 暂存确认仍属本组的旧映射，主写失败时无需恢复。
  std::optional<NameObj> remove_name;
  // 创建时没有旧快照，直接进入新名称检查。
  if (old_info) {
    // 禁止通过修改组信息将记录迁移到另一个 ID。
    if (old_info->id != info.id) {
      ldpp_dout(dpp, 1) << "ERROR: can't modify group id" << dendl;
      return -EINVAL;
    }
    // 仅在账户或名称变化且旧名非空时查旧键。
    if (!same_name && !old_info->name.empty()) {
      // read old group name object
      NameObj nameobj;
      nameobj.obj = get_name_obj(zone, old_info->account_id, old_info->name);
      // 读取旧映射的当前目标与用于条件删除的版本。
      int r = read_name(dpp, y, sysobj, nameobj);
      // 旧映射缺失时连后面的旧目录解绑也会跳过。
      if (r == -ENOENT) {
        // leave remove_name empty
      } else if (r < 0) {
        // 除缺项外的读取故障要在改写组之前返回。
        return r;
      } else if (nameobj.data.id == info.id) {
        // 其他组已占用旧键时不能把它列入删除计划。
        remove_name = std::move(nameobj);
      }
    }
  } // old_info

  // 只有要发布新的非空名称时才检查目标键。
  if (!same_name && !info.name.empty()) {
    // read new account name object
    NameObj nameobj;
    nameobj.obj = get_name_obj(zone, info.account_id, info.name);
    // 只改大小写也会查到原映射，读成功即按重名拒绝。
    int r = read_name(dpp, y, sysobj, nameobj);
    // 缺项只表明预检时可用，最终仍需排他创建。
    if (r == -ENOENT) {
      // write the new name object below
    } else if (r == 0) {
      ldpp_dout(dpp, 1) << "ERROR: group name obj " << nameobj.obj
          << " already taken for group id " << nameobj.data.id << dendl;
      return -EEXIST;
    } else if (r < 0) {
      // 无法解释的映射错误不能当作名称可用。
      return r;
    }
  }

  // encode/write the group info
  {
    bufferlist bl;
    // 保存原始名称和路径，名称键的小写转换不影响组内容。
    encode(info, bl);

    const rgw_raw_obj obj = get_group_obj(zone, info.id);
    // 用传入的排他标志和版本写主记录，扩展属性随本次写入传递。
    int r = rgw_put_system_obj(dpp, &sysobj, obj.pool, obj.oid, bl,
                               exclusive, &objv, mtime, y, &attrs);
    // 主写冲突直接返回，IAM 更新可在收到取消错误后重读重试。
    if (r < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to write group obj " << obj
          << " with: " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // 旧名清理与旧账户解绑都取决于预读时确认的归属。
  if (remove_name) {
    // remove the old name object, ignoring errors
    auto& nameobj = *remove_name;
    // 用映射读版本限制删除，避免覆盖预读后发生的变化。
    int r = rgw_delete_system_obj(dpp, &sysobj, nameobj.obj.pool,
                                  nameobj.obj.oid, &nameobj.objv, y);
    // 旧映射删除失败仍会继续移除旧目录条目。
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to remove old name obj "
          << nameobj.obj.oid << ": " << cpp_strerror(r) << dendl;
    } // not fatal
    // unlink the old name from its account
    // 此处定位旧账户的组目录，不能使用组内用户目录。
    const auto& users = account::get_groups_obj(zone, old_info->account_id);
    // 目录按旧组名删除，不携带前面名称对象的版本条件。
    r = groups::remove(dpp, y, rados, users, old_info->name);
    // 解绑失败可能让旧目录仍能列出这个组。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not unlink from account "
          << old_info->account_id << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }
  // 名称或账户有变化时才为非空新名建立两个入口。
  if (!same_name && !info.name.empty()) {
    // write the new name object
    NameObj nameobj;
    nameobj.obj = get_name_obj(zone, info.account_id, info.name);
    nameobj.data.id = info.id;
    // 新的名称对象独立生成写版本。
    nameobj.objv.generate_new_write_ver(dpp->get_cct());

    // 排他创建名称映射，防止覆盖并发请求的目标。
    int r = write_name(dpp, y, sysobj, nameobj);
    // 映射失败仍会写账户目录，因此列组和按名查询可能结果不同。
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to write name obj "
          << nameobj.obj << " with: " << cpp_strerror(r) << dendl;
    } // not fatal
    // link the new name to its account
    // 新条目属于新账户，不能复用旧账户的目录位置。
    const auto& users = account::get_groups_obj(zone, info.account_id);
    // 允许覆盖同名条目并以无符号整数上限作为数量限制。
    r = groups::add(dpp, y, rados, users, info, false,
                    std::numeric_limits<uint32_t>::max());
    // 目录失败不撤销主写，按 ID 可读的组可能无法列出。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not link to account "
          << info.account_id << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }

  // 常规 SAL 路径在本函数成功后另行写入组元数据日志。
  return 0;
}

// 删除组主记录后依次清理名称、成员目录和账户组条目。
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           RGWSI_SysObj& sysobj,
           librados::Rados& rados,
           const RGWZoneParams& zone,
           const RGWGroupInfo& info,
           RGWObjVersionTracker& objv)
{
  const rgw_raw_obj obj = get_group_obj(zone, info.id);
  // 用传入版本约束主记录删除，避免误删并发更新后的组。
  int r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid, &objv, y);
  // 主记录删除失败时不继续清理任何辅助对象。
  if (r < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to remove account obj "
          << obj << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  {
    // remove the name object
    // 依据快照中的账户和名称重建映射地址。
    const rgw_raw_obj obj = get_name_obj(zone, info.account_id, info.name);
    // 这里直接删键，没有改名路径中的映射版本检查。
    r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid, nullptr, y);
    // 即使名称残留也继续清理成员目录。
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to remove name obj "
        << obj << " with: " << cpp_strerror(r) << dendl;
    } // not fatal
  }
  {
    // remove the users object
    // 以稳定组 ID 定位成员目录，不能据此删除用户本身。
    const rgw_raw_obj obj = get_users_obj(zone, info.id);
    // 整体删除成员目录，不逐项改写用户信息。
    r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid, nullptr, y);
    // 成员目录清理失败不阻断账户解绑。
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to remove users obj "
        << obj << " with: " << cpp_strerror(r) << dendl;
    } // not fatal
  }
  {
    // unlink the name from its account
    // 最后转到账户池处理列组所用的目录。
    const auto& users = account::get_groups_obj(zone, info.account_id);
    // 只移除当前组名对应的资源条目，保留其他组。
    r = groups::remove(dpp, y, rados, users, info.name);
    // 解绑失败后，SAL 列组回查不到主记录时会跳过该项。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not unlink from account "
          << info.account_id << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }

  return 0;
}


// metadata abstraction

// 将组主记录和扩展属性组成可交换的元数据内容。
struct CompleteInfo {
  // 组信息携带 ID、所属账户、原始名称和路径。
  RGWGroupInfo info;
  // 属性表按名称保存二进制值，独立于组信息编码。
  std::map<std::string, bufferlist> attrs;
  // 记录输入是否包含属性字段，导入时未据此恢复旧属性。
  bool has_attrs = false;

  // 输出组字段和属性，供管理器放入数据部分。
  void dump(Formatter* f) const {
    info.dump(f);
    encode_json("attrs", attrs, f);
  }

  // 从同一输入中分别解出组信息与可选属性表。
  void decode_json(JSONObj* obj) {
    decode_json_obj(info, obj);
    has_attrs = JSONDecoder::decode_json("attrs", attrs, obj);
  }
};

// 把组载荷与元数据版本和修改时间放入同一对象。
class MetadataObject : public RGWMetadataObject {
  // 持有转入的组快照，避免引用临时解码结果。
  CompleteInfo aci;
 public:
  // 接管传入快照，调用者不能再依赖其原内容。
  MetadataObject(CompleteInfo& aci, const obj_version& v, ceph::real_time m)
    : RGWMetadataObject(v, m), aci(std::move(aci)) {}

  // 将组的数据部分委托给完整快照输出。
  void dump(Formatter *f) const override {
    aci.dump(f);
  }

  // 让导入路径直接访问对象内部的组和属性。
  CompleteInfo& get() { return aci; }
};

// 将组池中筛出的主记录名还原为组 ID。
class MetadataLister : public RGWMetadataLister {
 public:
  using RGWMetadataLister::RGWMetadataLister;

  // 只去掉主记录前缀，保留其后的完整标识。
  void filter_transform(std::vector<std::string>& oids,
                        std::list<std::string>& keys) override
  {
    // remove the oid prefix from keys
    constexpr auto trim = [] (const std::string& oid) {
      return oid.substr(info_oid_prefix.size());
    };
    // 按本页对象顺序生成供管理器回查的键。
    std::transform(oids.begin(), oids.end(),
                   std::back_inserter(keys),
                   trim);
  }
};

// 为元数据管理器提供组读写、删除与分页入口。
class MetadataHandler : public RGWMetadataHandler {
  // 主记录和名称映射通过借用的系统对象服务操作。
  RGWSI_SysObj& sysobj;
  // 账户组目录的对象类操作使用此客户端。
  librados::Rados& rados;
  // 区域配置同时提供组池和账户池的位置。
  const RGWZoneParams& zone;
 public:
  // 处理器仅保存引用，服务生命周期由外部管理。
  MetadataHandler(RGWSI_SysObj& sysobj, librados::Rados& rados,
                  const RGWZoneParams& zone)
    : sysobj(sysobj), rados(rados), zone(zone) {}

  // 注册类型决定哪些元数据键会进入组处理器。
  std::string get_type() override { return "group"; }

  // 将输入数据解码为管理器负责释放的组对象。
  RGWMetadataObject* get_meta_obj(JSONObj* obj,
                                  const obj_version& objv,
                                  const ceph::real_time& mtime) override
  {
    CompleteInfo aci;
    try {
      // 字段格式错误时返回空指针，管理器据此拒绝请求。
      decode_json_obj(aci, obj);
    } catch (const JSONDecoder::err&) {
      return nullptr;
    }
    return new MetadataObject(aci, objv, mtime);
  }

  // 把条目当作组 ID 读取当前元数据。
  int get(std::string& entry, RGWMetadataObject** obj,
          optional_yield y, const DoutPrefixProvider* dpp) override
  {
    const std::string& group_id = entry;
    CompleteInfo aci;
    RGWObjVersionTracker objv;
    ceph::real_time mtime;

    // 同时获取组内容和版本，失败时不构造结果。
    int r = read(dpp, y, sysobj, zone, group_id,
                 aci.info, aci.attrs, mtime, objv);
    if (r < 0) {
      return r;
    }

    // 转移组快照并保留实际读版本，供后续条件删除使用。
    *obj = new MetadataObject(aci, objv.read_version, mtime);
    return 0;
  }

  // 根据本地组状态导入新快照，复用普通组写入的索引维护逻辑。
  int put(std::string& entry, RGWMetadataObject* obj,
          RGWObjVersionTracker& objv, optional_yield y,
          const DoutPrefixProvider* dpp,
          RGWMDLogSyncType type, bool from_remote_zone) override
  {
    const std::string& group_id = entry;
    auto group_obj = static_cast<MetadataObject*>(obj);
    const auto& new_info = group_obj->get().info;

    // account id must match metadata key
    // 拒绝会写到另一组主键的输入。
    if (new_info.id != group_id) {
      return -EINVAL;
    }
    // 任何属性名不在 RGW 前缀下都会使整次导入失败。
    if (!rgw_metadata_attrs_valid(dpp, group_obj->get().attrs)) {
      return -EINVAL;
    }

    // read existing metadata
    RGWGroupInfo old_info;
    std::map<std::string, ceph::buffer::list> old_attrs;
    ceph::real_time old_mtime;
    // 本地旧账户和旧名称用于判断是否迁移目录项。
    int r = read(dpp, y, sysobj, zone, group_id,
                 old_info, old_attrs, old_mtime, objv);
    // 只有明确不存在时才可跳过旧映射处理。
    if (r < 0 && r != -ENOENT) {
      return r;
    }
    const RGWGroupInfo* pold_info = (r == -ENOENT ? nullptr : &old_info);

    // write/overwrite metadata
    constexpr bool exclusive = false;
    // 以非排他方式写入输入属性和时间，旧属性没有参与合并。
    return write(dpp, y, sysobj, rados, zone, new_info, pold_info,
                 group_obj->get().attrs, obj->get_mtime(),
                 exclusive, objv);
  }

  // 从待删组的当前快照提取辅助对象地址。
  int remove(std::string& entry, RGWObjVersionTracker& objv,
             optional_yield y, const DoutPrefixProvider* dpp) override
  {
    const std::string& group_id = entry;

    // read existing metadata
    RGWGroupInfo info;
    std::map<std::string, ceph::buffer::list> attrs;
    ceph::real_time mtime;
    // 读取组归属与名称，失败时不能仅凭 ID 清理目录。
    int r = read(dpp, y, sysobj, zone, group_id,
                 info, attrs, mtime, objv);
    if (r < 0) {
      return r;
    }

    // 传递读版本以检测读取之后发生的并发修改。
    return group::remove(dpp, y, sysobj, rados, zone, info, objv);
  }

  // 本处理器拒绝通用变更请求，不会调用传入函数。
  int mutate(const std::string& entry,
             const ceph::real_time& mtime,
             RGWObjVersionTracker* objv,
             optional_yield y,
             const DoutPrefixProvider* dpp,
             RGWMDLogStatus op_type,
             std::function<int()> f) override
  {
    return -ENOTSUP; // unused
  }

  // 建立限定在组主记录范围内的池枚举。
  int list_keys_init(const DoutPrefixProvider* dpp,
                     const std::string& marker, void** phandle) override
  {
    auto lister = std::make_unique<MetadataLister>(
        sysobj.get_pool(zone.group_pool));
    // 借助前缀排除名称映射和成员目录。
    int r = lister->init(dpp, marker, std::string{info_oid_prefix});
    if (r < 0) {
      return r;
    }
    // 仅成功初始化后才把迭代器交给管理器。
    *phandle = lister.release();
    return 0;
  }

  // 沿用句柄中的池游标返回一页组 ID。
  int list_keys_next(const DoutPrefixProvider* dpp, void* handle, int max,
                     std::list<std::string>& keys, bool* truncated) override
  {
    auto lister = static_cast<MetadataLister*>(handle);
    return lister->get_next(dpp, max, keys, truncated);
  }

  // 完成枚举后收回交出的组迭代器。
  void list_keys_complete(void* handle) override
  {
    delete static_cast<MetadataLister*>(handle);
  }

  // 导出底层扫描位置，供下次初始化时恢复。
  std::string get_marker(void* handle) override
  {
    auto lister = static_cast<MetadataLister*>(handle);
    return lister->get_marker();
  }
};

// 创建同时能访问组信息和账户目录的元数据处理器。
auto create_metadata_handler(RGWSI_SysObj& sysobj, librados::Rados& rados,
                             const RGWZoneParams& zone)
    -> std::unique_ptr<RGWMetadataHandler>
{
  return std::make_unique<MetadataHandler>(sysobj, rados, zone);
}

} // namespace rgwrados::group
