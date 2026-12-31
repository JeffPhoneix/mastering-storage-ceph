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

#include "rgw_account.h"

#include <algorithm>
#include <fmt/format.h>

#include "common/random_string.h"
#include "common/utf8.h"

#include "rgw_arn.h"
#include "rgw_oidc_provider.h"
#include "rgw_quota.h"
#include "rgw_role.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::account {

// account ids start with 'RGW' followed by 17 numeric digits
// 账号标识固定以大写 RGW 开头，供租户和账号共用的入口识别。
static constexpr std::string_view id_prefix = "RGW";
// 总长按字节计算，包含三字节前缀。
static constexpr std::size_t id_len = 20;

// 生成符合格式的候选标识，此处不查询是否已占用。
std::string generate_id(CephContext* cct)
{
  // fill with random numeric digits
  // 先取足总长度的随机数字，替换前缀后仍保留十七位。
  std::string id = gen_rand_numeric(cct, id_len);
  // overwrite the prefix bytes
  std::copy(id_prefix.begin(), id_prefix.end(), id.begin());
  return id;
}

// 依次检查长度、前缀和数字后缀，遇到首个错误就返回。
bool validate_id(std::string_view id, std::string* err_msg)
{
  // 长度不符时无需再拆分后缀。
  if (id.size() != id_len) {
    // 只需要布尔结果的调用者可传空指针。
    if (err_msg) {
      *err_msg = fmt::format("account id must be {} bytes long", id_len);
    }
    return false;
  }
  // 从首字节精确匹配，大小写不同也视为非法。
  if (id.compare(0, id_prefix.size(), id_prefix) != 0) {
    if (err_msg) {
      *err_msg = fmt::format("account id must start with {}", id_prefix);
    }
    return false;
  }
  // 仅检查前缀以外的字节，保留数字串的前导零。
  auto suffix = id.substr(id_prefix.size());
  // all remaining bytes must be digits
  constexpr auto digit = [] (int c) { return std::isdigit(c); };
  // 任一位置不是数字就拒绝整个标识。
  if (!std::all_of(suffix.begin(), suffix.end(), digit)) {
    if (err_msg) {
      *err_msg = "account id must end with numeric digits";
    }
    return false;
  }
  return true;
}

// 过滤会破坏租户或元数据键解析的名称。
bool validate_name(std::string_view name, std::string* err_msg)
{
  // 显式校验时空名无效，创建入口可直接略过这次校验。
  if (name.empty()) {
    if (err_msg) {
      *err_msg = "account name must not be empty";
    }
    return false;
  }
  // must not contain the tenant delimiter $
  // 美元符号留给租户与名称之间的分隔位置。
  if (name.find('$') != name.npos) {
    if (err_msg) {
      *err_msg = "account name must not contain $";
    }
    return false;
  }
  // must not contain the metadata section delimeter :
  // 冒号用于划分元数据段，不能混入名称。
  if (name.find(':') != name.npos) {
    if (err_msg) {
      *err_msg = "account name must not contain :";
    }
    return false;
  }
  // must be valid utf8
  // 按视图的实际字节数校验编码，不依赖末尾空字符。
  if (check_utf8(name.data(), name.size()) != 0) {
    if (err_msg) {
      *err_msg = "account name must be valid utf8";
    }
    return false;
  }
  return true;
}

// 将账号本身表示为 IAM 根主体，资源段固定为 root。
ARN root_arn(std::string id)
{
  const std::string region; // empty
  return {Partition::aws, Service::iam, region, std::move(id), "root"};
}


// 创建账号前先校验输入并填充限制，最后交给驱动排他写入。
int create(const DoutPrefixProvider* dpp,
           rgw::sal::Driver* driver,
           AdminOpState& op_state,
           std::string& err_msg,
           RGWFormatterFlusher& flusher,
           optional_yield y)
{
  // validate account name if specified
  // 未指定名称时允许只靠标识创建账号。
  if (!op_state.account_name.empty() &&
      !validate_name(op_state.account_name, &err_msg)) {
    return -EINVAL;
  }

  // users in the account must share its tenant, so it has to be a valid
  // tenant name for them
  // 账号用户共享租户，因此沿用用户的租户字符限制。
  if (rgw_validate_tenant_name(op_state.tenant) < 0) {
    err_msg = "tenant name may only contain alphanumeric and _ characters";
    return -EINVAL;
  }

  // 先让未指定的数量限制采用账号结构的默认值。
  auto info = RGWAccountInfo{
    .tenant = op_state.tenant,
    .name = op_state.account_name,
    .email = op_state.email,
  };

  // 可选项判断的是是否提供，显式零值同样覆盖默认上限。
  if (op_state.max_users) {
    info.max_users = *op_state.max_users;
  }
  // 角色数量独立于用户数量配置。
  if (op_state.max_roles) {
    info.max_roles = *op_state.max_roles;
  }
  // 仅在指定组数时替换默认值。
  if (op_state.max_groups) {
    info.max_groups = *op_state.max_groups;
  }
  // 这里设置每个用户可持有的密钥数。
  if (op_state.max_access_keys) {
    info.max_access_keys = *op_state.max_access_keys;
  }
  // 指定桶数时以请求值为准。
  if (op_state.max_buckets) {
    info.max_buckets = *op_state.max_buckets;
  }

  // 从当前上下文取配置，分别初始化账号总配额和单桶配额。
  const ConfigProxy& conf = dpp->get_cct()->_conf;
  rgw_apply_default_account_quota(info.quota, conf);
  rgw_apply_default_bucket_quota(info.bucket_quota, conf);

  // account id is optional, but must be valid
  // 缺少标识才生成候选值，调用者指定的非法标识直接报错。
  if (op_state.account_id.empty()) {
    info.id = generate_id(dpp->get_cct());
  } else if (!validate_id(op_state.account_id, &err_msg)) {
    return -EINVAL;
  } else {
    // 保留调用方给出的合法标识，包括从主站取得的值。
    info.id = op_state.account_id;
  }

  // 没有旧记录可供替换，要求驱动拒绝覆盖同键账号。
  constexpr RGWAccountInfo* old_info = nullptr;
  constexpr bool exclusive = true;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;
  // 为首次写入生成版本，供后续更新辨别记录变化。
  objv.generate_new_write_ver(dpp->get_cct());

  // 将空属性集和新版本一起交给驱动，沿用请求的让出上下文。
  int ret = driver->store_account(dpp, y, exclusive, info,
                                  old_info, attrs, objv);
  // 标识冲突等错误原样上交，本层不换号重试。
  if (ret < 0) {
    return ret;
  }

  // 驱动成功后才开始输出，调用者可从结果取得生成的标识。
  flusher.start(0);
  encode_json("AccountInfo", info, flusher.get_formatter());
  flusher.flush();

  return 0;
}

// 在读出的账号副本上修改，保留未给出的属性和限制。
int modify(const DoutPrefixProvider* dpp,
           rgw::sal::Driver* driver,
           AdminOpState& op_state,
           std::string& err_msg,
           RGWFormatterFlusher& flusher,
           optional_yield y)
{
  int ret = 0;
  RGWAccountInfo info;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;
  // 三种定位方式只选一种，给出标识时名称和邮箱可用作新值。
  if (!op_state.account_id.empty()) {
    ret = driver->load_account_by_id(dpp, y, op_state.account_id,
                                     info, attrs, objv);
  // 未给标识时按租户内的名称查找。
  } else if (!op_state.account_name.empty()) {
    ret = driver->load_account_by_name(dpp, y, op_state.tenant,
                                       op_state.account_name,
                                       info, attrs, objv);
  // 只有前两项都为空才使用邮箱索引。
  } else if (!op_state.email.empty()) {
    ret = driver->load_account_by_email(dpp, y, op_state.email,
                                        info, attrs, objv);
  } else {
    // 没有定位条件就无法确定要改写的记录。
    err_msg = "requires --account-id or --account-name or --email";
    return -EINVAL;
  }
  // 已选索引查询失败直接返回，不再尝试其他键。
  if (ret < 0) {
    return ret;
  }
  // 保留修改前的记录，驱动可据此辨别需要更新的索引。
  const RGWAccountInfo old_info = info;

  // 非空租户只能与原值一致，避免改变现有用户的租户归属。
  if (!op_state.tenant.empty() && op_state.tenant != info.tenant) {
    err_msg = "cannot modify account tenant";
    return -EINVAL;
  }

  // 空字符串表示保留旧名，不能借此清空名称。
  if (!op_state.account_name.empty()) {
    // name must be valid
    // 新名也要遵守创建时的分隔符与编码约束。
    if (!validate_name(op_state.account_name, &err_msg)) {
      return -EINVAL;
    }
    info.name = op_state.account_name;
  }

  // 邮箱只在非空时替换。
  if (!op_state.email.empty()) {
    info.email = op_state.email;
  }

  // 用户数未指定时保留读到的限制。
  if (op_state.max_users) {
    info.max_users = *op_state.max_users;
  }
  // 单独调整角色上限不影响用户上限。
  if (op_state.max_roles) {
    info.max_roles = *op_state.max_roles;
  }
  // 只覆盖请求明确指定的组数。
  if (op_state.max_groups) {
    info.max_groups = *op_state.max_groups;
  }
  // 保留每用户密钥上限的显式零值。
  if (op_state.max_access_keys) {
    info.max_access_keys = *op_state.max_access_keys;
  }
  // 桶数限制独立于下方的存储配额。
  if (op_state.max_buckets) {
    info.max_buckets = *op_state.max_buckets;
  }

  // 先选择要修改的配额，未知范围使两组配额都保持原样。
  RGWQuotaInfo* pquota = nullptr;
  // 账号范围限制所有桶的合计用量。
  if (op_state.quota_scope == "account") {
    pquota = &info.quota;
  // 桶范围更新账号下的单桶限制。
  } else if (op_state.quota_scope == "bucket") {
    pquota = &info.bucket_quota;
  }
  // 只有识别出范围才应用传入的配额字段。
  if (pquota) {
    // 容量按字节直接赋值，不在这里换算。
    if (op_state.quota_max_size) {
      pquota->max_size = *op_state.quota_max_size;
    }
    // 对象数量与容量可分别调整。
    if (op_state.quota_max_objects) {
      pquota->max_objects = *op_state.quota_max_objects;
    }
    // 即使值为假，只要指定了开关就执行更新。
    if (op_state.quota_enabled) {
      pquota->enabled = *op_state.quota_enabled;
    }
  }

  // 更新允许写入已有账号，沿用读取时的版本跟踪器。
  constexpr bool exclusive = false;

  // 将新旧记录和原属性一并传回，避免丢失未编辑的属性。
  ret = driver->store_account(dpp, y, exclusive, info, &old_info, attrs, objv);
  // 写入失败时不输出本地改好的副本。
  if (ret < 0) {
    return ret;
  }

  // 写入成功后再返回完整账号信息。
  flusher.start(0);
  encode_json("AccountInfo", info, flusher.get_formatter());
  flusher.flush();

  return 0;
}

// 按资源类别依次检查或清理，全部通过才删除账号记录。
int remove(const DoutPrefixProvider* dpp,
           rgw::sal::Driver* driver,
           AdminOpState& op_state,
           std::string& err_msg,
           RGWFormatterFlusher& flusher,
           optional_yield y)
{
  int ret = 0;
  RGWAccountInfo info;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;

  // 优先按标识加载，并保留账号版本供末尾删除使用。
  if (!op_state.account_id.empty()) {
    ret = driver->load_account_by_id(dpp, y, op_state.account_id,
                                     info, attrs, objv);
  // 按名称删除时必须在给定租户内解析。
  } else if (!op_state.account_name.empty()) {
    ret = driver->load_account_by_name(dpp, y, op_state.tenant,
                                       op_state.account_name,
                                       info, attrs, objv);
  // 前两种键都缺失时才按邮箱查找。
  } else if (!op_state.email.empty()) {
    ret = driver->load_account_by_email(dpp, y, op_state.email,
                                        info, attrs, objv);
  } else {
    // 未指定目标时在枚举任何资源前退出。
    err_msg = "requires --account-id or --account-name or --email";
    return -EINVAL;
  }
  // 账号读取失败时没有可靠的资源归属信息。
  if (ret < 0) {
    return ret;
  }

  // make sure the account is empty
  // 空路径覆盖所有层级，各分页接口每次最多请求一百项。
  constexpr std::string_view path_prefix; // empty
  constexpr uint32_t max_items = 100;

  rgw::sal::BucketList vector_buckets;
  // 从空游标开始，每轮使用上页返回的向量桶标记。
  do {
    // the vector buckets of an account are kept in the namespace of the account
    // 向量桶查询的两个范围参数都使用账号标识。
    ret = driver->list_vector_buckets(dpp, info.id, info.id,
                                      vector_buckets.next_marker, "",
                                      max_items, vector_buckets, y);
    // 无法枚举时不能把账号当作空账号。
    if (ret < 0) {
      err_msg = "Unable to list account vector buckets";
      return ret;
    }

    // 未允许清理时，发现向量桶就以存在冲突退出。
    if (!vector_buckets.buckets.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all vector buckets are removed.";
      return -EEXIST; // change to code that maps to 409: conflict
    }

    // 逐个加载本页向量桶，取得可执行删除的存储对象。
    for (const auto& ent : vector_buckets.buckets) {
      std::unique_ptr<rgw::sal::VectorBucket> vector_bucket;
      ret = driver->load_vector_bucket(dpp, ent.bucket, &vector_bucket, y);
      // 加载失败时报告具体桶名，先前删除的桶不会恢复。
      if (ret < 0) {
        err_msg = fmt::format("unable to load vector bucket {}", ent.bucket.name);
        return ret;
      }

      // the indexes hold the data of the vector bucket, and are purged with it
      // 删除向量桶时要求连同其索引一起清理。
      constexpr bool delete_indexes = true;
      ret = vector_bucket->remove(dpp, delete_indexes, y);
      // 删除失败立即停止，后面的用户和普通桶尚未处理。
      if (ret < 0) {
        err_msg = fmt::format("unable to delete vector bucket {}", ent.bucket.name);
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account vector bucket {}", ent.bucket.name);
    }
  } while (!vector_buckets.next_marker.empty());

  rgw::sal::UserList users;
  // 用户使用独立游标，在账号所属租户下遍历所有路径。
  do {
    ret = driver->list_account_users(dpp, y, info.id, info.tenant, path_prefix,
                                     users.next_marker, max_items, users);
    // 列举失败时保留账号记录并返回驱动错误。
    if (ret < 0) {
      err_msg = "Unable to list account users";
      return ret;
    }
    // 未要求清理时，任一用户都会使账号被判为非空。
    if (!users.users.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all users are removed.";
      return -ENOTEMPTY;
    }

    // 以列表中的用户标识获取句柄，逐人执行删除。
    for (const auto& info : users.users) {
      auto user = driver->get_user(info.user_id);
      ret = user->remove_user(dpp, y);
      // 首个失败的用户会中止后续清理。
      if (ret < 0) {
        err_msg = fmt::format("unable to delete user {}", info.user_id.to_str());
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account user {}", info.user_id.to_str());
    }
  } while (!users.next_marker.empty());

  // 普通桶清理只需要桶标识，省去统计查询。
  constexpr bool need_stats = false;
  rgw::sal::BucketList buckets;
  // 按账号和实际租户翻页，直到普通桶游标为空。
  do {
    ret = driver->list_buckets(dpp, info.id, info.tenant,
                               buckets.next_marker, "",
                               max_items, need_stats, buckets, y);
    // 无法确认桶列表时停止，前一阶段可能已删除用户。
    if (ret < 0) {
      err_msg = "Unable to list account buckets";
      return ret;
    }

    // 普通桶和向量桶一样以存在冲突阻止非强制删除。
    if (!buckets.buckets.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all buckets are removed.";
      return -EEXIST; // change to code that maps to 409: conflict
    }

    // 将每项桶索引解析成可删除的桶句柄。
    for (const auto& ent : buckets.buckets) {
      std::unique_ptr<rgw::sal::Bucket> bucket;
      ret = driver->load_bucket(dpp, ent.bucket, &bucket, y);
      // 加载失败时不能跳过该桶继续删除账号。
      if (ret < 0) {
        err_msg = fmt::format("unable to load bucket {}", ent.bucket.name);
        return ret;
      }

      // 清理模式要求删除桶内对象，允许移除非空桶。
      constexpr bool delete_objects = true;
      ret = bucket->remove(dpp, delete_objects, y);
      // 将失败桶名交给调用方，已清理的对象不在此回滚。
      if (ret < 0) {
        err_msg = fmt::format("unable to delete bucket {}", ent.bucket.name);
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account bucket {}", ent.bucket.name);
    }
  } while (!buckets.next_marker.empty());

  rgw::sal::RoleList roles;
  // 按账号遍历各路径的角色，续页使用角色列表自己的标记。
  do {
    ret = driver->list_account_roles(dpp, y, info.id, path_prefix,
                                     roles.next_marker, max_items, roles);
    // 角色枚举失败不能继续到组清理阶段。
    if (ret < 0) {
      err_msg = "Unable to list account roles";
      return ret;
    }
    // 未要求级联删除时，有角色即返回账号非空。
    if (!roles.roles.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all roles are removed.";
      return -ENOTEMPTY;
    }

    // 用本页角色信息构造句柄并删除对应角色记录。
    for (const auto& info : roles.roles) {
      auto role = driver->get_role(info);
      ret = role->delete_obj(dpp, y);
      // 以角色资源名标明清理中断的位置。
      if (ret < 0) {
        err_msg = fmt::format("unable to delete role {}", info.arn);
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account role {}", info.arn);
    }
  } while (!roles.next_marker.empty());

  rgw::sal::GroupList groups;
  // 组列表从独立游标开始，空路径不限制组所在层级。
  do {
    ret = driver->list_account_groups(dpp, y, info.id, path_prefix,
                                      groups.next_marker, max_items, groups);
    // 组枚举失败时不再删除后续身份提供者。
    if (ret < 0) {
      err_msg = "Unable to list account groups";
      return ret;
    }
    // 未开启清理时只要仍有组就拒绝删除。
    if (!groups.groups.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all groups are removed.";
      return -ENOTEMPTY;
    }

    // 每个组使用单独的版本跟踪器，避免覆盖账号的读取版本。
    for (const auto& info : groups.groups) {
      RGWObjVersionTracker objv;
      ret = driver->remove_group(dpp, y, info, objv);
      // 删除失败时返回具体组标识和驱动错误。
      if (ret < 0) {
        err_msg = fmt::format("unable to delete group {}", info.id);
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account group {}", info.id);
    }
  } while (!groups.next_marker.empty());

  std::vector<RGWOIDCProviderInfo> providers;
  // 一次取回账号的身份提供者列表，此接口不使用分页标记。
  ret = driver->get_oidc_providers(dpp, y, info.id, providers);
  // 枚举失败不能等同于没有提供者。
  if (ret < 0) {
    err_msg = "Unable to list account oidc providers";
    return ret;
  }
  // 非清理模式下保留所有提供者并报告账号非空。
  if (!providers.empty() && !op_state.purge_data) {
    err_msg = "The account cannot be deleted until all OpenIDConnectProviders are removed.";
    return -ENOTEMPTY;
  }

  // 遍历提供者时去掉协议前缀，按账号与规范化地址删除。
  for (const auto& oidc : providers) {
    const auto url = url_remove_prefix(oidc.provider_url); // strip scheme://
    ret = driver->delete_oidc_provider(dpp, y, info.id, url);
    // 错误提示保留原始地址，便于定位失败项。
    if (ret < 0) {
      err_msg = fmt::format("unable to delete oidc provider {}", oidc.provider_url);
      return ret;
    }
    ldpp_dout_fmt(dpp, 1, "Deleted account oidc provider {}", oidc.provider_url);
  }

  rgw::sal::TopicList topics;
  // 主题列表按租户翻页，此处传入的是租户字段。
  do {
    ret = driver->list_account_topics(dpp, y, info.tenant,
                                      topics.next_marker, max_items, topics);
    // 主题枚举失败时保留账号，不能进入最终删除。
    if (ret < 0) {
      err_msg = "Unable to list account topics";
      return ret;
    }
    // 未允许清理时仍有主题就返回非空。
    if (!topics.topics.empty() && !op_state.purge_data) {
      err_msg = "The account cannot be deleted until all topics are removed.";
      return -ENOTEMPTY;
    }

    // 每个主题以名称和租户定位，删除版本独立于账号。
    for (const auto& topic_name : topics.topics) {
      RGWObjVersionTracker objv;
      ret = driver->remove_topic_v2(topic_name, info.tenant, objv, y, dpp);
      // 部分主题已删除时仍按首个失败项返回。
      if (ret < 0) {
        err_msg = fmt::format("unable to delete topic {}", topic_name);
        return ret;
      }
      ldpp_dout_fmt(dpp, 1, "Deleted account topic {}", topic_name);
    }
  } while (!topics.next_marker.empty());

  // 各类资源都检查完后才用初始读取的账号版本删除，重试需重新枚举。
  return driver->delete_account(dpp, y, info, objv);
}

// 查询单个账号，输出记录本身而不展开存储属性。
int info(const DoutPrefixProvider* dpp,
         rgw::sal::Driver* driver,
         AdminOpState& op_state,
         std::string& err_msg,
         RGWFormatterFlusher& flusher,
         optional_yield y)
{
  int ret = 0;
  RGWAccountInfo info;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;

  // 给出标识就直接查主记录。
  if (!op_state.account_id.empty()) {
    ret = driver->load_account_by_id(dpp, y, op_state.account_id,
                                     info, attrs, objv);
  // 名称查询受租户约束。
  } else if (!op_state.account_name.empty()) {
    ret = driver->load_account_by_name(dpp, y, op_state.tenant,
                                       op_state.account_name,
                                       info, attrs, objv);
  // 未指定标识和名称才使用邮箱。
  } else if (!op_state.email.empty()) {
    ret = driver->load_account_by_email(dpp, y, op_state.email,
                                        info, attrs, objv);
  } else {
    // 三种定位键全空时返回参数错误。
    err_msg = "requires --account-id or --account-name or --email";
    return -EINVAL;
  }
  // 查询失败时不启动成功响应。
  if (ret < 0) {
    return ret;
  }

  // 将读取到的账号信息作为一个完整结果刷新。
  flusher.start(0);
  encode_json("AccountInfo", info, flusher.get_formatter());
  flusher.flush();

  return 0;
}

// 可先同步或重置统计，再读取账号用量及时间戳。
int stats(const DoutPrefixProvider* dpp,
          rgw::sal::Driver* driver,
          AdminOpState& op_state,
          bool sync_stats,
          bool reset_stats,
          std::string& err_msg,
          RGWFormatterFlusher& flusher,
          optional_yield y)
{
  int ret = 0;
  RGWAccountInfo info;
  rgw::sal::Attrs attrs; // ignored
  RGWObjVersionTracker objv; // ignored

  // 统计查询优先使用标识，仍要加载记录取得实际租户。
  if (!op_state.account_id.empty()) {
    // look up account by id
    ret = driver->load_account_by_id(dpp, y, op_state.account_id,
                                     info, attrs, objv);
  // 备用定位方式仅支持租户内名称。
  } else if (!op_state.account_name.empty()) {
    // look up account by tenant/name
    ret = driver->load_account_by_name(dpp, y, op_state.tenant,
                                       op_state.account_name,
                                       info, attrs, objv);
  } else {
    // 单给邮箱不能发起统计查询。
    err_msg = "requires account id or name";
    return -EINVAL;
  }
  // 先区分账号加载失败和后续统计读取失败。
  if (ret < 0) {
    err_msg = "failed to load account";
    return ret;
  }

  // 用账号类型的所有者键读取汇总值，避免按用户统计。
  const rgw_owner owner = rgw_account_id{info.id};

  // 同步优先于重置，两者同时指定只会执行同步。
  if (sync_stats) {
    // 按所有者及租户汇总桶统计。
    ret = rgw_sync_all_stats(dpp, y, driver, owner, info.tenant);
    // 同步失败就返回，避免把旧值当作同步结果。
    if (ret < 0) {
      err_msg = "failed to sync account stats";
      return ret;
    }
  // 仅在没有请求同步时才重置该所有者的统计。
  } else if (reset_stats) {
    ret = driver->reset_stats(dpp, y, owner);
    // 重置失败不继续读取结果。
    if (ret < 0) {
      err_msg = "failed to reset account stats";
      return ret;
    }
  }

  RGWStorageStats stats;
  ceph::real_time last_synced;
  ceph::real_time last_updated;
  // 重新加载统计和两个时间戳，即使前面已经成功更新。
  ret = driver->load_stats(dpp, y, owner, stats,
                           last_synced, last_updated);
  // 读取失败不撤销先前完成的同步或重置。
  if (ret < 0) {
    return ret;
  }

  // 将汇总值、上次同步时间和上次更新时间一并返回。
  flusher.start(0);
  auto f = flusher.get_formatter();
  f->open_object_section("AccountStats");
  encode_json("stats", stats, f);
  encode_json("last_synced", last_synced, f);
  encode_json("last_updated", last_updated, f);
  f->close_section(); // AccountStats
  flusher.flush();

  return 0;
}

// 按路径列出账号用户，可限制扫描数量并筛选根用户。
int list_users(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
               AdminOpState& op_state, const std::string& path_prefix,
               const std::string& marker, bool max_entries_specified,
               int max_entries, bool root_only, std::string& err_msg,
               RGWFormatterFlusher& flusher, optional_yield y)
{
  int ret = 0;
  RGWAccountInfo info;
  rgw::sal::Attrs attrs; // ignored
  RGWObjVersionTracker objv; // ignored

  // 先按标识解析账号，以获取用户列表需要的租户。
  if (!op_state.account_id.empty()) {
    // look up account by id
    ret = driver->load_account_by_id(dpp, y, op_state.account_id,
                                     info, attrs, objv);
  // 无标识时用租户和账号名解析实际标识。
  } else if (!op_state.account_name.empty()) {
    // look up account by tenant/name
    ret = driver->load_account_by_name(dpp, y, op_state.tenant,
                                       op_state.account_name,
                                       info, attrs, objv);
  } else {
    // 这里不接受仅按邮箱列举用户。
    err_msg = "requires account id or name";
    return -EINVAL;
  }
  // 账号加载失败发生在打开结果数组之前。
  if (ret < 0) {
    err_msg = "failed to load account";
    return ret;
  }

  rgw::sal::UserList listing;
  // 首次查询沿用来访游标，后续由驱动回填下一页位置。
  listing.next_marker = marker;

  Formatter* formatter = flusher.get_formatter();
  flusher.start(0);

  // 未显式限量时以有符号三十二位整数上限作为扫描预算。
  int32_t remaining = std::numeric_limits<int32_t>::max();
  // 只有指定上限才在数组外包装可附带续页标记的结果对象。
  if (max_entries_specified) {
    remaining = max_entries;
    formatter->open_object_section("result");
  }
  formatter->open_array_section("keys");

  // 至少发起一次列举，每页最多请求一百项且不超过剩余预算。
  do {
    constexpr int32_t max_chunk = 100;
    int32_t count = std::min(max_chunk, remaining);

    // 路径过滤交给驱动，根用户类型留到本页返回后判断。
    ret = driver->list_account_users(dpp, y, info.id, info.tenant,
                                     path_prefix, listing.next_marker,
                                     count, listing);
    // 用户列表不存在按正常空结果处理。
    if (ret == -ENOENT) {
      ret = 0;
    // 其他错误立即返回，此前刷出的页面无法撤回。
    } else if (ret < 0) {
      err_msg = "failed to list users";
      return ret;
    }

    // 遍历本页用户，仅在要求根用户时跳过其他类型。
    for (const auto& user : listing.users) {
      if (root_only && user.type != TYPE_ROOT) {
        continue; // skip non-root users if requested
      }
      // 结果仅暴露用户标识，不输出完整用户资料。
      encode_json("key", user.user_id, formatter);
    }
    // 每页及时刷新，无需等到所有用户读取完毕。
    flusher.flush();

    // 按整页条数扣减预算，被筛掉的普通用户也占用名额。
    remaining -= listing.users.size();
  } while (!listing.next_marker.empty() && remaining > 0);

  formatter->close_section(); // keys

  // 限量请求只有在仍有后续页面时才附带续查位置。
  if (max_entries_specified) {
    if (!listing.next_marker.empty()) {
      encode_json("marker", listing.next_marker, formatter);
    }
    formatter->close_section(); // result
  }
  // 最后刷新数组结束部分和可能存在的游标。
  flusher.flush();
  return 0;
}

} // namespace rgw::account
