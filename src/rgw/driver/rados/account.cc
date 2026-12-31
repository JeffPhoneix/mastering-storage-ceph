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

#include "account.h"

#include <boost/algorithm/string.hpp>
#include "include/rados/librados.hpp"
#include "cls/user/cls_user_types.h"
#include "common/errno.h"
#include "rgw_account.h"
#include "rgw_common.h"
#include "rgw_metadata.h"
#include "rgw_metadata_lister.h"
#include "rgw_obj_types.h"
#include "rgw_string.h"
#include "rgw_tools.h"
#include "rgw_user.h"
#include "rgw_zone.h"
#include "services/svc_sys_obj.h"

namespace rgwrados::account {

// 普通桶目录按账户分开，桶内对象另有索引。
static constexpr std::string_view buckets_oid_prefix = "buckets.";
// 向量桶使用独立目录，避免混入普通桶列表。
static constexpr std::string_view vector_buckets_oid_prefix = "vectorbuckets.";
// 用户目录记录账户下的用户资源。
static constexpr std::string_view users_oid_prefix = "users.";
// 组目录保存可按路径筛选的组条目。
static constexpr std::string_view groups_oid_prefix = "groups.";
// 角色目录单独维护角色计数。
static constexpr std::string_view roles_oid_prefix = "roles.";
// 主题列表通过账户 ID 找到这个目录。
static constexpr std::string_view topics_oid_prefix = "topics.";
// 提供商目录只给出回查 OIDC 配置所需的名称。
static constexpr std::string_view oidcs_oid_prefix = "oidcs.";
// 元数据扫描只选这个前缀下的账户主记录。
static const std::string account_oid_prefix = "account.";
// 名称映射与账户主记录共池，靠前缀区分。
static constexpr std::string_view name_oid_prefix = "name.";

// metadata keys/objects
// 用稳定的账户 ID 构造桶目录键，改名不影响桶归属。
static std::string get_buckets_key(std::string_view account_id) {
  return string_cat_reserve(buckets_oid_prefix, account_id);
}
// 同一账户的向量桶键只在前缀上区别于普通桶键。
static std::string get_vector_buckets_key(std::string_view account_id) {
  return string_cat_reserve(vector_buckets_oid_prefix, account_id);
}
// 把桶目录定位到账户池，供按所有者列桶使用。
rgw_raw_obj get_buckets_obj(const RGWZoneParams& zone,
                            std::string_view account_id) {
  return {zone.account_pool, get_buckets_key(account_id)};
}

// 为向量桶枚举选取账户池中的专用对象。
rgw_raw_obj get_vector_buckets_obj(const RGWZoneParams& zone,
                            std::string_view account_id) {
  return {zone.account_pool, get_vector_buckets_key(account_id)};
}
// 用账户 ID 汇集该账户的用户条目。
static std::string get_users_key(std::string_view account_id) {
  return string_cat_reserve(users_oid_prefix, account_id);
}
// 用户枚举和计数共用这一个目录对象。
rgw_raw_obj get_users_obj(const RGWZoneParams& zone,
                          std::string_view account_id) {
  return {zone.account_pool, get_users_key(account_id)};
}

// 组目录按账户聚合，单个组的 ID 存在目录项里。
static std::string get_groups_key(std::string_view account_id) {
  return string_cat_reserve(groups_oid_prefix, account_id);
}
// 组增删和账户列组都要定位到同一个对象。
rgw_raw_obj get_groups_obj(const RGWZoneParams& zone,
                           std::string_view account_id) {
  return {zone.account_pool, get_groups_key(account_id)};
}

// 将角色集合与同账户其他资源分开寻址。
static std::string get_roles_key(std::string_view account_id) {
  return string_cat_reserve(roles_oid_prefix, account_id);
}
// 给角色计数和分页返回同一账户池位置。
rgw_raw_obj get_roles_obj(const RGWZoneParams& zone,
                          std::string_view account_id) {
  return {zone.account_pool, get_roles_key(account_id)};
}

// 按账户生成主题集合的对象名。
static std::string get_topics_key(std::string_view account_id) {
  return string_cat_reserve(topics_oid_prefix, account_id);
}
// 提供主题枚举入口，调用方再读取具体条目。
rgw_raw_obj get_topics_obj(const RGWZoneParams& zone,
                          std::string_view account_id) {
  return {zone.account_pool, get_topics_key(account_id)};
}

// 用账户 ID 构造提供商列表键，网址只参与条目寻址。
static std::string get_oidcs_key(std::string_view account_id) {
  return string_cat_reserve(oidcs_oid_prefix, account_id);
}
// 把提供商目录放在账户池，配置本身保存在 OIDC 池。
rgw_raw_obj get_oidcs_obj(const RGWZoneParams& zone,
                          std::string_view account_id) {
  return {zone.account_pool, get_oidcs_key(account_id)};
}

// 主键只依赖账户 ID，名称和邮箱都能独立变更。
static std::string get_account_key(std::string_view account_id) {
  return string_cat_reserve(account_oid_prefix, account_id);
}
// 按区域配置选择承载主记录的账户池。
static rgw_raw_obj get_account_obj(const RGWZoneParams& zone,
                                   std::string_view account_id) {
  return {zone.account_pool, get_account_key(account_id)};
}

// 保留名称大小写，用租户限定重名检查范围。
static std::string get_name_key(std::string_view tenant,
                                std::string_view name) {
  return string_cat_reserve(name_oid_prefix, tenant, "$", name);
}
// 将租户和名称解析为存放目标 ID 的系统对象地址。
static rgw_raw_obj get_name_obj(const RGWZoneParams& zone,
                                std::string_view tenant,
                                std::string_view name) {
  return {zone.account_pool, get_name_key(tenant, name)};
}

// store in lower case for case-insensitive matching
// 复制后再转小写，保留主记录里的原始邮箱拼写。
static std::string get_email_key(std::string_view email) {
  auto lower = std::string{email};
  boost::to_lower(lower);
  return lower;
}
// note that account email oids conflict with user email oids. this ensures
// that all emails are globally unique. we rely on rgw::account::validate_id()
// to distinguish between user and account ids
// 用户和账户在同一邮箱池竞争同一个小写键。
static rgw_raw_obj get_email_obj(const RGWZoneParams& zone,
                                 std::string_view email) {
  return {zone.user_email_pool, get_email_key(email)};
}


// 将一次映射操作的地址、目标和版本绑定，便于稍后按版本删除。
struct RedirectObj {
  // 地址决定本次操作针对账户池内的名称键还是共享邮箱键。
  rgw_raw_obj obj;
  // 映射载荷只需提供回查主记录的 ID。
  RGWUID data;
  // 映射有自己的版本，不能沿用账户主记录的版本。
  RGWObjVersionTracker objv;
};

// 同时取得映射目标和读版本，使后续清理能识别并发替换。
static int read_redirect(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         RGWSI_SysObj& sysobj,
                         RedirectObj& redirect)
{
  bufferlist bl;
  // 不取修改时间，保留读版本并把协程让出点传给系统对象服务。
  int r = rgw_get_system_obj(&sysobj, redirect.obj.pool, redirect.obj.oid,
                             bl, &redirect.objv, nullptr, y, dpp);
  // 保留缺项与读取故障的区别，写入预检只允许缺项。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "failed to read " << redirect.obj.oid
        << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  try {
    auto p = bl.cbegin();
    // 按共享的用户标识格式解释名称或邮箱指向的目标。
    decode(redirect.data, p);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode account redirect: "
        << e.what() << dendl;
    // 损坏的映射不能当作可用的空键。
    return -EIO;
  }
  return 0;
}

// 排他创建映射，防止覆盖预检后被其他请求占用的键。
static int write_redirect(const DoutPrefixProvider* dpp,
                          optional_yield y,
                          RGWSI_SysObj& sysobj,
                          RedirectObj& redirect)
{
  bufferlist bl;
  // 只编码目标标识，账户属性仍从主对象读取。
  encode(redirect.data, bl);

  constexpr bool exclusive = true;
  // 即使主记录允许覆盖，映射也必须独占创建。
  return rgw_put_system_obj(dpp, &sysobj, redirect.obj.pool,
                            redirect.obj.oid, bl, exclusive,
                            &redirect.objv, ceph::real_time{}, y);
}


// 按 ID 读取账户快照并核实载荷与对象键一致。
int read(const DoutPrefixProvider* dpp,
         optional_yield y,
         RGWSI_SysObj& sysobj,
         const RGWZoneParams& zone,
         std::string_view account_id,
         RGWAccountInfo& info,
         std::map<std::string, ceph::buffer::list>& attrs,
         ceph::real_time& mtime,
         RGWObjVersionTracker& objv)
{
  // 直接定位主记录，无须依赖可选的名称和邮箱。
  const rgw_raw_obj obj = get_account_obj(zone, account_id);

  bufferlist bl;
  // 同次读取返回属性、修改时间和用于条件更新的版本。
  int r = rgw_get_system_obj(&sysobj, obj.pool, obj.oid, bl,
                             &objv, &mtime, y, dpp, &attrs);
  // 让上层区分首次创建时的缺项和无法读取旧状态的错误。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "account lookup with id=" << account_id
        << " failed: " << cpp_strerror(r) << dendl;
    return r;
  }

  try {
    auto p = bl.cbegin();
    // 从系统对象内容恢复账户字段，扩展属性已另行取得。
    decode(info, p);
  } catch (const buffer::error& e) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode account info: "
        << e.what() << dendl;
    // 内容不可解码时禁止用不完整的账户信息继续更新。
    return -EIO;
  }
  // 即使解码成功，键与载荷指向不同账户也按损坏处理。
  if (info.id != account_id) {
    ldpp_dout(dpp, 0) << "ERROR: read account id mismatch "
        << info.id << " != " << account_id << dendl;
    return -EIO;
  }
  return 0;
}

// 按租户内的原始名称解析账户，再读取当前主记录。
int read_by_name(const DoutPrefixProvider* dpp,
                 optional_yield y,
                 RGWSI_SysObj& sysobj,
                 const RGWZoneParams& zone,
                 std::string_view tenant,
                 std::string_view name,
                 RGWAccountInfo& info,
                 std::map<std::string, ceph::buffer::list>& attrs,
                 RGWObjVersionTracker& objv)
{
  auto redirect = RedirectObj{.obj = get_name_obj(zone, tenant, name)};
  // 先读映射，失败时没有可供第二次查询的 ID。
  int r = read_redirect(dpp, y, sysobj, redirect);
  if (r < 0) {
    return r;
  }
  ceph::real_time mtime; // ignored
  // 只核对目标 ID，残留的旧名称也可能读到改名后的账户。
  return read(dpp, y, sysobj, zone, redirect.data.id, info, attrs, mtime, objv);
}

// 从全局邮箱映射中筛选账户目标。
int read_by_email(const DoutPrefixProvider* dpp,
                  optional_yield y,
                  RGWSI_SysObj& sysobj,
                  const RGWZoneParams& zone,
                  std::string_view email,
                  RGWAccountInfo& info,
                  std::map<std::string, ceph::buffer::list>& attrs,
                  RGWObjVersionTracker& objv)
{
  auto redirect = RedirectObj{.obj = get_email_obj(zone, email)};
  // 查询前已将邮箱转成小写，查询不受租户限制。
  int r = read_redirect(dpp, y, sysobj, redirect);
  if (r < 0) {
    return r;
  }
  // 用户也能占用该键，目标不符合账户 ID 格式时按账户不存在返回。
  if (!rgw::account::validate_id(redirect.data.id)) {
    // this index is used for a user, not an account
    return -ENOENT;
  }
  ceph::real_time mtime; // ignored
  // 返回账户本身的属性和版本，邮箱映射的版本到此为止。
  return read(dpp, y, sysobj, zone, redirect.data.id, info, attrs, mtime, objv);
}


// 预检名称与邮箱后先写主记录，再分别维护两种查找入口。
int write(const DoutPrefixProvider* dpp,
          optional_yield y,
          RGWSI_SysObj& sysobj,
          const RGWZoneParams& zone,
          const RGWAccountInfo& info,
          const RGWAccountInfo* old_info,
          const std::map<std::string, ceph::buffer::list>& attrs,
          ceph::real_time mtime,
          bool exclusive,
          RGWObjVersionTracker& objv)
{
  // 更新的寻址依据是新信息中的 ID。
  const rgw_raw_obj obj = get_account_obj(zone, info.id);

  // 租户变化也会改变名称键，即使名称文本相同。
  const bool same_name = old_info
      && old_info->tenant == info.tenant
      && old_info->name == info.name;
  // 仅改变邮箱大小写时可复用原映射。
  const bool same_email = old_info
      && boost::iequals(old_info->email, info.email);

  // 保存已确认归属的旧名称及读版本，延迟到主写成功再删。
  std::optional<RedirectObj> remove_name;
  // 旧邮箱独立判断，不能用名称的变更状态代替。
  std::optional<RedirectObj> remove_email;
  // 只有提供旧快照时才能识别应清理的映射。
  if (old_info) {
    // 拒绝借更新把同一账户迁到另一个主键。
    if (old_info->id != info.id) {
      ldpp_dout(dpp, 1) << "ERROR: can't modify account id" << dendl;
      return -EINVAL;
    }
    // 原名非空且键发生变化时才查找旧映射。
    if (!same_name && !old_info->name.empty()) {
      // read old account name object
      RedirectObj redirect;
      redirect.obj = get_name_obj(zone, old_info->tenant, old_info->name);
      // 按旧租户定位，避免把新租户中的同名对象列入清理。
      int r = read_redirect(dpp, y, sysobj, redirect);
      // 旧键已缺失无需删除，其他读取错误会阻止主写。
      if (r == -ENOENT) {
        // leave remove_name empty
      } else if (r < 0) {
        return r;
      } else if (redirect.data.id == info.id) {
        // 仅保留仍指向本账户的映射，跳过已被复用的旧名。
        remove_name = std::move(redirect);
      }
    }
    // 邮箱被替换或清空时才检查原邮箱的归属。
    if (!same_email && !old_info->email.empty()) {
      // read old account email object
      RedirectObj redirect;
      redirect.obj = get_email_obj(zone, old_info->email);
      // 在共享邮箱池取得当前目标，不能只凭旧快照删除。
      int r = read_redirect(dpp, y, sysobj, redirect);
      // 缺项可以继续，无法确认归属的读取故障直接上报。
      if (r == -ENOENT) {
        // leave remove_email empty
      } else if (r < 0) {
        return r;
      } else if (redirect.data.id == info.id) {
        // 目标匹配时连同读版本一起留待清理。
        remove_email = std::move(redirect);
      }
    }
  } // old_info

  // 新建或改名时检查非空目标，未变的名称不会在这里补建。
  if (!same_name && !info.name.empty()) {
    // read new account name object
    RedirectObj redirect;
    redirect.obj = get_name_obj(zone, info.tenant, info.name);
    // 预读只能发现当前冲突，尚未为本请求保留名称。
    int r = read_redirect(dpp, y, sysobj, redirect);
    // 只有缺项允许后续创建，读到任何目标都返回重名错误。
    if (r == -ENOENT) {
      // write the new name object below
    } else if (r == 0) {
      ldpp_dout(dpp, 1) << "ERROR: account name obj " << redirect.obj
          << " already taken for account id " << redirect.data.id << dendl;
      return -EEXIST;
    } else if (r < 0) {
      return r;
    }
  }

  // 仅为变化后的非空邮箱检查全局占用。
  if (!same_email && !info.email.empty()) {
    // read new account email object
    RedirectObj redirect;
    redirect.obj = get_email_obj(zone, info.email);
    // 这里检查键是否存在，用户和账户占用都会阻止写入。
    int r = read_redirect(dpp, y, sysobj, redirect);
    // 缺项才放行，解码失败等错误不能绕过唯一性检查。
    if (r == -ENOENT) {
      // write the new email object below
    } else if (r == 0) {
      ldpp_dout(dpp, 1) << "ERROR: account email obj " << redirect.obj
          << " already taken for " << redirect.data.id << dendl;
      return -EEXIST;
    } else if (r < 0) {
      return r;
    }
  }

  // encode/write the account info
  {
    bufferlist bl;
    // 将账户字段编码为主对象内容，属性交给单独的参数。
    encode(info, bl);

    const rgw_raw_obj obj = get_account_obj(zone, info.id);
    // 由调用方指定排他创建或更新，并携带主记录版本与修改时间。
    int r = rgw_put_system_obj(dpp, &sysobj, obj.pool, obj.oid, bl,
                               exclusive, &objv, mtime, y, &attrs);
    // 主写失败就退出，之前暂存的旧映射不会被删除。
    if (r < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to write account obj " << obj
          << " with: " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // 只有预读确认旧名称仍属于本账户才尝试清理。
  if (remove_name) {
    // remove the old name object, ignoring errors
    auto& redirect = *remove_name;
    // 带回映射读版本，防止删掉预读后被替换的对象。
    int r = rgw_delete_system_obj(dpp, &sysobj, redirect.obj.pool,
                                  redirect.obj.oid, &redirect.objv, y);
    // 清理失败可能留下旧名，仍继续创建新入口。
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to remove old name obj "
          << redirect.obj.oid << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }
  // 清空名称时只做前面的删除，不创建空名称键。
  if (!same_name && !info.name.empty()) {
    // write the new name object
    RedirectObj redirect;
    redirect.obj = get_name_obj(zone, info.tenant, info.name);
    redirect.data.id = info.id;
    // 新名称对象需要独立的初始写版本。
    redirect.objv.generate_new_write_ver(dpp->get_cct());

    // 再以排他写解决预检之后出现的同名竞争。
    int r = write_redirect(dpp, y, sysobj, redirect);
    // 新名创建失败不回滚主记录，按 ID 读取仍可能成功。
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to write name obj "
          << redirect.obj << " with: " << cpp_strerror(r) << dendl;
    } // not fatal
  }

  // 邮箱清理与名称写入结果无关，只看先前保留的目标。
  if (remove_email) {
    // remove the old email object, ignoring errors
    auto& redirect = *remove_email;
    // 用旧邮箱对象的版本约束删除，避免误删并发更新。
    int r = rgw_delete_system_obj(dpp, &sysobj, redirect.obj.pool,
                                  redirect.obj.oid, &redirect.objv, y);
    // 旧邮箱可能继续占用共享键，后续新邮箱写入仍会尝试。
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to remove old email obj "
          << redirect.obj.oid << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }
  // 只为变化后的非空邮箱建立反查入口。
  if (!same_email && !info.email.empty()) {
    // write the new email object
    RedirectObj redirect;
    redirect.obj = get_email_obj(zone, info.email);
    redirect.data.id = info.id;
    // 邮箱版本独立生成，不与名称对象共用。
    redirect.objv.generate_new_write_ver(dpp->get_cct());

    // 在共享池排他创建邮箱映射，避免覆盖并发注册的用户。
    int r = write_redirect(dpp, y, sysobj, redirect);
    // 邮箱不可查并不会把已成功的主写改为失败。
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to write email obj "
          << redirect.obj << " with: " << cpp_strerror(r) << dendl;
    } // not fatal
  }

  // 本层成功后，常规 SAL 写路径还会另记账户元数据日志。
  return 0;
}

// 先删除主记录，再尽力清理查找入口和用户目录。
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           RGWSI_SysObj& sysobj,
           const RGWZoneParams& zone,
           const RGWAccountInfo& info,
           RGWObjVersionTracker& objv)
{
  const rgw_raw_obj obj = get_account_obj(zone, info.id);
  // 传入账户版本，避免删除已被并发修改的主记录。
  int r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid, &objv, y);
  // 主对象删除失败时保留所有辅助对象并原样返回错误。
  if (r < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to remove account obj "
          << obj << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 非空名称才能从快照还原要删除的租户内名称键。
  if (!info.name.empty()) {
    // remove the name object
    const rgw_raw_obj obj = get_name_obj(zone, info.tenant, info.name);
    // 此处没有传入映射版本，也没有重新核对其目标。
    r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid, nullptr, y);
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to remove name obj "
        << obj << " with: " << cpp_strerror(r) << dendl;
    } // not fatal
  }
  // 邮箱有值时还需释放用户和账户共享的键。
  if (!info.email.empty()) {
    // remove the email object
    const rgw_raw_obj obj = get_email_obj(zone, info.email);
    // 按邮箱直接删除，失败只告警并继续清理目录。
    r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid, nullptr, y);
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to remove email obj "
        << obj << " with: " << cpp_strerror(r) << dendl;
    } // not fatal
  }
  {
    // remove the users object
    // 这里删除的是账户用户目录，不逐个删除用户主记录。
    const rgw_raw_obj obj = get_users_obj(zone, info.id);
    // 目录缺失或清理失败都不改变主记录删除结果。
    r = rgw_delete_system_obj(dpp, &sysobj, obj.pool, obj.oid, nullptr, y);
    if (r < 0) {
      ldpp_dout(dpp, 20) << "WARNING: failed to remove users obj "
        << obj << " with: " << cpp_strerror(r) << dendl;
    } // not fatal
  }

  return 0;
}

// read the resource count from cls_user_account_header
// 只读指定资源目录的头部计数，无须遍历并解码每个条目。
int resource_count(const DoutPrefixProvider* dpp,
                   optional_yield y,
                   librados::Rados& rados,
                   const rgw_raw_obj& obj,
                   uint32_t& count)
{
  rgw_rados_ref ref;
  // 先取得调用方所选资源对象的池上下文，失败直接上报。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  bufferlist bl;
  int ret = 0;
  // 将读取 OMAP 头加入操作，实际访问发生在后面的提交处。
  op.omap_get_header(&bl, &ret);

  // 等待操作结果后才解释缓冲区，这里没有单独检查子操作返回值。
  r = ref.operate(dpp, std::move(op), nullptr, y);
  // 尚未创建目录时按零项处理。
  if (r == -ENOENT) { // doesn't exist yet
    count = 0;
    return 0;
  }
  // 其他操作错误不能用零计数掩盖。
  if (r < 0) {
    return r;
  }

  // 空头与缺失目录对计数调用方具有相同含义。
  if (!bl.length()) { // exists but no header yet
    count = 0;
    return 0;
  }

  cls_user_account_header header;
  try {
    auto p = bl.cbegin();
    // 目录头非空时必须能按账户资源头格式解码。
    decode(header, p);
  } catch (const buffer::error&) {
    // 头部损坏返回读错误，避免把未知数量当作零。
    return -EIO;
  }

  // 返回目录记载的条目数，不回查各资源是否仍存在。
  count = header.count;
  return 0;
}


// metadata abstraction

// 汇集元数据导入导出所需的账户字段与扩展属性。
struct CompleteInfo {
  // 主记录包含账户 ID 以及生成映射所需的名称和邮箱。
  RGWAccountInfo info;
  // 属性名映射到原始二进制值，随账户一起传输。
  std::map<std::string, bufferlist> attrs;
  // 记录输入是否带属性字段，下面的写入路径不据此合并旧属性。
  bool has_attrs = false;

  // 在元数据的数据部分同时输出账户字段和属性表。
  void dump(Formatter* f) const {
    info.dump(f);
    encode_json("attrs", attrs, f);
  }

  // 先还原账户字段，再单独读取可选的属性表。
  void decode_json(JSONObj* obj) {
    decode_json_obj(info, obj);
    has_attrs = JSONDecoder::decode_json("attrs", attrs, obj);
  }
};

// 用通用版本和修改时间包装一份账户快照。
class MetadataObject : public RGWMetadataObject {
  // 按值持有内容，离开读取函数后仍可供管理器导出。
  CompleteInfo aci;
 public:
  // 复制传入快照并将版本和时间交给基类保存。
  MetadataObject(const CompleteInfo& aci, const obj_version& v,
                 ceph::real_time m)
    : RGWMetadataObject(v, m), aci(aci) {}

  // 只输出账户载荷，外层版本由管理器处理。
  void dump(Formatter *f) const override {
    aci.dump(f);
  }

  // 向写入处理器借出本对象持有的内容。
  CompleteInfo& get() { return aci; }
};


// 将账户池中的主对象名转换为可交给元数据处理器的账户 ID。
class MetadataLister : public RGWMetadataLister {
 public:
  using RGWMetadataLister::RGWMetadataLister;

  // 对已按主记录前缀筛过的一页逐项去掉固定前缀。
  void filter_transform(std::vector<std::string>& oids,
                        std::list<std::string>& keys) override
  {
    // remove the oid prefix from keys
    constexpr auto trim = [] (const std::string& oid) {
      return oid.substr(account_oid_prefix.size());
    };
    // 按池枚举顺序追加账户键，不把映射名混入结果。
    std::transform(oids.begin(), oids.end(),
                   std::back_inserter(keys),
                   trim);
  }
};

// 将账户元数据的导入、导出、删除与列举接到系统对象服务。
class MetadataHandler : public RGWMetadataHandler {
  // 借用系统对象服务执行带版本的账户读写。
  RGWSI_SysObj& sysobj;
  // 引用区域参数以定位账户池及共享邮箱池。
  const RGWZoneParams& zone;
 public:
  // 服务和区域配置均须在处理器使用期间有效。
  MetadataHandler(RGWSI_SysObj& sysobj, const RGWZoneParams& zone)
    : sysobj(sysobj), zone(zone) {}

  // 管理器按此类型分派账户键。
  std::string get_type() override { return "account"; }

  // 从输入数据构造由管理器负责释放的账户对象。
  RGWMetadataObject* get_meta_obj(JSONObj* obj,
                                  const obj_version& objv,
                                  const ceph::real_time& mtime) override
  {
    CompleteInfo aci;
    try {
      // 解码账户字段与属性，失败返回空指针供管理器拒绝输入。
      decode_json_obj(aci, obj);
    } catch (const JSONDecoder::err&) {
      return nullptr;
    }
    return new MetadataObject(aci, objv, mtime);
  }

  // 以元数据条目作为账户 ID，导出当前快照。
  int get(std::string& entry, RGWMetadataObject** obj,
          optional_yield y, const DoutPrefixProvider* dpp) override
  {
    const std::string& account_id = entry;
    CompleteInfo aci;
    RGWObjVersionTracker objv;
    ceph::real_time mtime;

    // 一并读取属性和主记录版本，读取失败不交付输出对象。
    int r = read(dpp, y, sysobj, zone, account_id,
                 aci.info, aci.attrs, mtime, objv);
    if (r < 0) {
      return r;
    }

    // 用实际读版本构造结果，管理器可将其作为删除条件。
    *obj = new MetadataObject(aci, objv.read_version, mtime);
    return 0;
  }

  // 导入前先验证目标与属性，再根据本地旧值决定如何调整映射。
  int put(std::string& entry, RGWMetadataObject* obj,
          RGWObjVersionTracker& objv, optional_yield y,
          const DoutPrefixProvider* dpp,
          RGWMDLogSyncType type, bool from_remote_zone) override
  {
    const std::string& account_id = entry;
    auto account_obj = static_cast<MetadataObject*>(obj);
    const auto& new_info = account_obj->get().info;

    // account id must match metadata key
    // 防止载荷指定的主键偏离管理器分派的账户。
    if (new_info.id != account_id) {
      return -EINVAL;
    }
    // 任一属性名越出 RGW 命名空间就拒绝整次导入。
    if (!rgw_metadata_attrs_valid(dpp, account_obj->get().attrs)) {
      return -EINVAL;
    }

    // read existing metadata
    RGWAccountInfo old_info;
    std::map<std::string, ceph::buffer::list> old_attrs;
    ceph::real_time old_mtime;
    // 获取本地读版本和旧映射来源，不能只依赖导入数据。
    int r = read(dpp, y, sysobj, zone, account_id,
                 old_info, old_attrs, old_mtime, objv);
    // 只有主记录不存在时才允许按无旧快照继续。
    if (r < 0 && r != -ENOENT) {
      return r;
    }
    const RGWAccountInfo* pold_info = (r == -ENOENT ? nullptr : &old_info);

    // write/overwrite metadata
    constexpr bool exclusive = false;
    // 允许覆盖并沿用输入修改时间，传入属性表未经旧值合并。
    return write(dpp, y, sysobj, zone, new_info, pold_info,
                 account_obj->get().attrs, obj->get_mtime(),
                 exclusive, objv);
  }

  // 通过主记录恢复仅凭条目 ID 无法确定的清理目标。
  int remove(std::string& entry, RGWObjVersionTracker& objv,
             optional_yield y, const DoutPrefixProvider* dpp) override
  {
    const std::string& account_id = entry;

    // read existing metadata
    RGWAccountInfo info;
    std::map<std::string, ceph::buffer::list> attrs;
    ceph::real_time mtime;
    // 读取当前名称与邮箱，失败时不猜测辅助对象地址。
    int r = read(dpp, y, sysobj, zone, account_id,
                 info, attrs, mtime, objv);
    if (r < 0) {
      return r;
    }

    // 连同版本交给账户删除路径，主对象失败会向上传播。
    return account::remove(dpp, y, sysobj, zone, info, objv);
  }

  // 此处理器不执行通用变更回调。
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

  // 从给定池游标开始只列账户主记录。
  int list_keys_init(const DoutPrefixProvider* dpp,
                     const std::string& marker, void** phandle) override
  {
    auto lister = std::make_unique<MetadataLister>(
        sysobj.get_pool(zone.account_pool));
    // 以主记录前缀排除同池的各类资源目录和名称映射。
    int r = lister->init(dpp, marker, account_oid_prefix);
    if (r < 0) {
      return r;
    }
    // 初始化成功才转移所有权，失败时局部智能指针负责回收。
    *phandle = lister.release();
    return 0;
  }

  // 从现有游标取得至多指定数量的账户键。
  int list_keys_next(const DoutPrefixProvider* dpp, void* handle, int max,
                     std::list<std::string>& keys, bool* truncated) override
  {
    auto lister = static_cast<MetadataLister*>(handle);
    return lister->get_next(dpp, max, keys, truncated);
  }

  // 枚举结束时销毁初始化阶段交出的账户迭代器。
  void list_keys_complete(void* handle) override
  {
    delete static_cast<MetadataLister*>(handle);
  }

  // 续列需要池游标，不能拿剥去前缀后的账户 ID 代替。
  std::string get_marker(void* handle) override
  {
    auto lister = static_cast<MetadataLister*>(handle);
    return lister->get_marker();
  }
};

// 创建可交由上层持有并注册的账户处理器。
auto create_metadata_handler(RGWSI_SysObj& sysobj, const RGWZoneParams& zone)
    -> std::unique_ptr<RGWMetadataHandler>
{
  return std::make_unique<MetadataHandler>(sysobj, zone);
}

} // namespace rgwrados::account
