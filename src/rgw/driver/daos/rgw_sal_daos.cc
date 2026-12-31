// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=2 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * SAL implementation for the CORTX DAOS backend
 *
 * Copyright (C) 2022 Seagate Technology LLC and/or its Affiliates
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_sal_daos.h"

#include <errno.h>
#include <stdlib.h>
#include <unistd.h>

#include <filesystem>
#include <system_error>

#include "common/Clock.h"
#include "common/errno.h"
#include "rgw_bucket.h"
#include "rgw_compression.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw

using std::list;
using std::map;
using std::set;
using std::string;
using std::vector;

namespace fs = std::filesystem;

namespace rgw::sal {

using ::ceph::decode;
using ::ceph::encode;

// 按池连接分页列桶，这里没有按所有者、租户或结束标记再筛选。
int DaosStore::list_buckets(const DoutPrefixProvider* dpp,
                            const rgw_owner& owner, const std::string& tenant,
                            const string& marker, const string& end_marker,
                            uint64_t max, bool need_stats, BucketList& buckets,
                            optional_yield y) {
  ldpp_dout(dpp, 20) << "DEBUG: list_user_buckets: marker=" << marker
                     << " end_marker=" << end_marker << " max=" << max << dendl;
  int ret = 0;
  bool is_truncated = false;
  // 先清空上一页，查询失败时也不会留下旧桶。
  buckets.clear();
  // 按请求上限分配描述符，调用后计数表示实际返回的桶数。
  vector<struct ds3_bucket_info> bucket_infos(max);
  daos_size_t bcount = bucket_infos.size();
  // 每个桶各有一块编码缓冲区，描述符只保存地址和字节容量。
  vector<vector<uint8_t>> values(bcount, vector<uint8_t>(DS3_MAX_ENCODED_LEN));
  for (daos_size_t i = 0; i < bcount; i++) {
    bucket_infos[i].encoded = values[i].data();
    bucket_infos[i].encoded_length = values[i].size();
  }

  // 将起始标记复制到可写数组，后端对数组的修改不回传给调用者。
  char daos_marker[DS3_MAX_BUCKET_NAME];
  std::strncpy(daos_marker, marker.c_str(), sizeof(daos_marker));
  // 由 DS3 填入桶记录和截断标志，未请求额外的统计信息。
  ret = ds3_bucket_list(&bcount, bucket_infos.data(), daos_marker,
                        &is_truncated, ds3, nullptr);
  ldpp_dout(dpp, 20) << "DEBUG: ds3_bucket_list: bcount=" << bcount
                     << " ret=" << ret << dendl;
  // 查询报错就放弃整页，避免解码未填充的槽位。
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: ds3_bucket_list failed!" << ret << dendl;
    return ret;
  }

  // 仅保留实际返回的记录及其底层存储。
  bucket_infos.resize(bcount);
  values.resize(bcount);

  // 逐桶按返回的字节数解码，列表只取桶信息部分。
  for (const auto& bi : bucket_infos) {
    DaosBucketInfo dbinfo;
    bufferlist bl;
    bl.append(reinterpret_cast<char*>(bi.encoded), bi.encoded_length);
    auto iter = bl.cbegin();
    dbinfo.decode(iter);
    // 此处尝试追加桶包装，当前 SAL 的 BucketList 只声明了条目数组和续页标记。
    buckets.add(std::make_unique<DaosBucket>(this, dbinfo.info, this));
  }

  // 此处尝试传递截断状态，未构造当前 SAL 所需的下一页标记。
  buckets.set_truncated(is_truncated);
  return 0;
}

// 先查同名桶，再按是否存在选择复用或创建。
int DaosUser::create_bucket(
    const DoutPrefixProvider* dpp, const rgw_bucket& b,
    const std::string& zonegroup_id, rgw_placement_rule& placement_rule,
    std::string& swift_ver_location, const RGWQuotaInfo* pquota_info,
    const RGWAccessControlPolicy& policy, Attrs& attrs, RGWBucketInfo& info,
    obj_version& ep_objv, bool exclusive, bool obj_lock_enabled, bool* existed,
    req_info& req_info, std::unique_ptr<Bucket>* bucket_out, optional_yield y) {
  ldpp_dout(dpp, 20) << "DEBUG: create_bucket:" << b.name << dendl;
  int ret;
  std::unique_ptr<Bucket> bucket;

  // Look up the bucket. Create it if it doesn't exist.
  ret = this->store->load_bucket(dpp, this, b, &bucket, y);
  // 只有找不到桶才允许转入创建，其他读取错误直接上抛。
  if (ret != 0 && ret != -ENOENT) {
    return ret;
  }

  // 查到桶就向调用者报告已存在，这里不按 exclusive 拒绝复用。
  if (ret != -ENOENT) {
    *existed = true;
    // 请求未指定 Swift 版本位置时沿用已有配置。
    if (swift_ver_location.empty()) {
      swift_ver_location = bucket->get_info().swift_ver_location;
    }
    // 从旧桶补齐请求中缺失的放置参数。
    placement_rule.inherit_from(bucket->get_info().placement_rule);

    // TODO: ACL policy
    // // don't allow changes to the acl policy
    // RGWAccessControlPolicy old_policy(ctx());
    // int rc = rgw_op_get_bucket_policy_from_attr(
    //           dpp, this, u, bucket->get_attrs(), &old_policy, y);
    // if (rc >= 0 && old_policy != policy) {
    //    bucket_out->swap(bucket);
    //    return -EEXIST;
    //}
  } else {
    // 新桶固定使用默认放置目标和标准存储类。
    placement_rule.name = "default";
    placement_rule.storage_class = "STANDARD";
    // 先在内存中绑定创建者和请求属性，供稍后一起编码。
    bucket = std::make_unique<DaosBucket>(store, b, this);
    bucket->set_attrs(attrs);

    *existed = false;
  }

  // TODO: how to handle zone and multi-site.

  // 仅新桶需要组装持久化信息并调用 DS3 创建。
  if (!*existed) {
    info.placement_rule = placement_rule;
    info.bucket = b;
    // 以当前用户标识登记所有者，同时记录请求指定的区域组。
    info.owner = this->get_info().user_id;
    info.zonegroup = zonegroup_id;
    // 创建时间取本机实时时钟，和下方独立编码的修改时间分开。
    info.creation_time = ceph::real_clock::now();
    // 开启对象锁时同时设置版本控制标志。
    if (obj_lock_enabled)
      info.flags = BUCKET_VERSIONED | BUCKET_OBJ_LOCK_ENABLED;
    // 将入口版本和桶信息装入待编码的桶实例。
    bucket->set_version(ep_objv);
    bucket->get_info() = info;

    // Create a new bucket:
    DaosBucket* daos_bucket = static_cast<DaosBucket*>(bucket.get());
    bufferlist bl;
    // 编码结果借用 bl 的字节，创建调用返回前必须保留它。
    std::unique_ptr<struct ds3_bucket_info> bucket_info =
        daos_bucket->get_encoded_info(bl, ceph::real_time());
    // 按桶名在当前池创建，前面的存在性检查与本次调用分开执行。
    ret = ds3_bucket_create(bucket->get_name().c_str(), bucket_info.get(),
                            nullptr, store->ds3, nullptr);
    // 创建失败直接返回，不把临时桶交给调用者。
    if (ret != 0) {
      ldpp_dout(dpp, 0) << "ERROR: ds3_bucket_create failed! ret=" << ret
                        << dendl;
      return ret;
    }
  } else {
    // 已存在时用传入版本和信息覆盖内存副本，此处没有写回旧桶。
    bucket->set_version(ep_objv);
    bucket->get_info() = info;
  }

  // 成功后交换所有权，原输出对象随局部指针释放。
  bucket_out->swap(bucket);

  return ret;
}

// 单独读取属性只返回零，完整属性由加载用户的路径恢复。
int DaosUser::read_attrs(const DoutPrefixProvider* dpp, optional_yield y) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 此入口不填充用户统计及同步时间。
int DaosUser::read_stats(const DoutPrefixProvider* dpp, optional_yield y,
                         RGWStorageStats* stats,
                         ceph::real_time* last_stats_sync,
                         ceph::real_time* last_stats_update) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

/* stats - Not for first pass */
// 未安排异步统计，也不会调用传入的回调。
int DaosUser::read_stats_async(const DoutPrefixProvider* dpp,
                               boost::intrusive_ptr<ReadStatsCB> cb) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 这里没有等待中的用户统计刷新任务。
int DaosUser::complete_flush_stats(const DoutPrefixProvider* dpp,
                                   optional_yield y) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 用量查询不推进迭代器，也不填充结果。
int DaosUser::read_usage(const DoutPrefixProvider* dpp, uint64_t start_epoch,
                         uint64_t end_epoch, uint32_t max_entries,
                         bool* is_truncated, RGWUsageIter& usage_iter,
                         map<rgw_user_bucket, rgw_usage_log_entry>& usage) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 返回零时也没有删除指定时段的用量。
int DaosUser::trim_usage(const DoutPrefixProvider* dpp, uint64_t start_epoch,
                         uint64_t end_epoch) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 按当前用户标识加载资料、属性和后续更新所需的读版本。
int DaosUser::load_user(const DoutPrefixProvider* dpp, optional_yield y) {
  const string name = info.user_id.to_str();
  ldpp_dout(dpp, 20) << "DEBUG: load_user, name=" << name << dendl;

  DaosUserInfo duinfo;
  // 先读到临时记录，失败时保留原有内存状态。
  int ret = read_user(dpp, name, &duinfo);
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: load_user failed, name=" << name << dendl;
    return ret;
  }

  // 从同一条记录恢复资料和属性。
  info = duinfo.info;
  attrs = duinfo.attrs;
  // 保存读到的版本号，供写入前与后端版本比对。
  objv_tracker.read_version = duinfo.user_version;
  return 0;
}

// 以当前缓存为底合并用户属性，再走普通用户写入流程。
int DaosUser::merge_and_store_attrs(const DoutPrefixProvider* dpp,
                                    Attrs& new_attrs, optional_yield y) {
  ldpp_dout(dpp, 20) << "DEBUG: merge_and_store_attrs, new_attrs=" << new_attrs
                     << dendl;
  // 同名键由新值覆盖，未提及的键保留。
  for (auto& it : new_attrs) {
    attrs[it.first] = it.second;
  }
  // 允许更新已有记录，写入失败不会撤销上面的内存修改。
  return store_user(dpp, y, false);
}

// 重读用户并核对版本，再向 DS3 同时提供新记录和旧索引字段。
int DaosUser::store_user(const DoutPrefixProvider* dpp, optional_yield y,
                         bool exclusive, RGWUserInfo* old_info) {
  const string name = info.user_id.to_str();
  ldpp_dout(dpp, 10) << "DEBUG: Store_user(): User name=" << name << dendl;

  // Read user
  int ret = 0;
  struct DaosUserInfo duinfo;
  // 本次读与后面的写是两次调用，版本比较只针对这次读到的快照。
  ret = read_user(dpp, name, &duinfo);
  obj_version obj_ver = duinfo.user_version;
  std::unique_ptr<struct ds3_user_info> old_user_info;
  std::vector<const char*> old_access_ids;

  // Check if the user already exists
  // 只有读成功且版本号非零才按已有用户处理。
  if (ret == 0 && obj_ver.ver) {
    // already exists.

    // 如有需要，先返回旧资料，即使稍后发生版本冲突。
    if (old_info) {
      *old_info = duinfo.info;
    }

    // 只比较数字版本，发现缓存落后或不匹配就取消写入。
    if (objv_tracker.read_version.ver != obj_ver.ver) {
      // Object version mismatch.. return ECANCELED
      ret = -ECANCELED;
      ldpp_dout(dpp, 0) << "User Read version mismatch read_version="
                        << objv_tracker.read_version.ver
                        << " obj_ver=" << obj_ver.ver << dendl;
      return ret;
    }

    // 独占模式遇到版本相符的已有用户直接返回读成功，不覆盖记录。
    if (exclusive) {
      // return
      return ret;
    }
    // 非独占更新为待写记录递增版本号。
    obj_ver.ver++;

    // 收集旧访问键的标识，供后端区分更新前后的查询入口。
    for (auto const& [id, key] : duinfo.info.access_keys) {
      old_access_ids.push_back(id.c_str());
    }
    // 旧记录只携带索引字段，其中用户名来自临时字符串，指针寿命需留意。
    old_user_info.reset(
        new ds3_user_info{.name = duinfo.info.user_id.to_str().c_str(),
                          .email = duinfo.info.user_email.c_str(),
                          .access_ids = old_access_ids.data(),
                          .access_ids_nr = old_access_ids.size()});
  } else {
    // 读失败也会走初始版本分支，这里没有区分不存在和其他错误。
    obj_ver.ver = 1;
    obj_ver.tag = "UserTAG";
  }

  bufferlist bl;
  // 将新版本连同当前属性编码，缓冲区保留到写入返回。
  std::unique_ptr<struct ds3_user_info> user_info =
      get_encoded_info(bl, obj_ver);

  // 首次写入时旧描述符为空，更新时则同时传入旧索引字段。
  ret = ds3_user_set(name.c_str(), user_info.get(), old_user_info.get(),
                     store->ds3, nullptr);

  // 写入结果原样返回，此处没有同步推进本地读版本。
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "Error: ds3_user_set failed, name=" << name
                      << " ret=" << ret << dendl;
  }

  return ret;
}

// 根据用户名读取一条编码记录，不直接修改当前用户。
int DaosUser::read_user(const DoutPrefixProvider* dpp, std::string name,
                        DaosUserInfo* duinfo) {
  // Initialize ds3_user_info
  bufferlist bl;
  // 为 DS3 预留最大编码字节数，返回数据直接写入 bl。
  uint64_t size = DS3_MAX_ENCODED_LEN;
  struct ds3_user_info user_info = {.encoded = bl.append_hole(size).c_str(),
                                    .encoded_length = size};

  // 按传入名称查找，失败时跳过解码。
  int ret = ds3_user_get(name.c_str(), &user_info, store->ds3, nullptr);

  if (ret != 0) {
    ldpp_dout(dpp, 0) << "Error: ds3_user_get failed, name=" << name
                      << " ret=" << ret << dendl;
    return ret;
  }

  // Decode
  bufferlist& blr = bl;
  auto iter = blr.cbegin();
  // 按用户记录格式恢复资料、版本和属性。
  duinfo->decode(iter);
  return ret;
}

// 组装 DS3 用户描述符，编码区和索引数组由外部持有。
std::unique_ptr<struct ds3_user_info> DaosUser::get_encoded_info(
    bufferlist& bl, obj_version& obj_ver) {
  // Encode user data
  struct DaosUserInfo duinfo;
  duinfo.info = info;
  duinfo.attrs = attrs;
  // 使用本次准备写入的版本，避免把旧读版本写回。
  duinfo.user_version = obj_ver;
  duinfo.encode(bl);

  // Initialize ds3_user_info
  // 每次重建访问键指针数组，旧描述符不能跨重建复用。
  access_ids.clear();
  for (auto const& [id, key] : info.access_keys) {
    access_ids.push_back(id.c_str());
  }
  // 邮箱和访问键借用成员存储，而名称表达式产生的临时字符串不会随描述符保留。
  return std::unique_ptr<struct ds3_user_info>(
      new ds3_user_info{.name = info.user_id.to_str().c_str(),
                        .email = info.user_email.c_str(),
                        .access_ids = access_ids.data(),
                        .access_ids_nr = access_ids.size(),
                        .encoded = bl.c_str(),
                        .encoded_length = bl.length()});
}

// 按用户名和当前索引信息删除用户。
int DaosUser::remove_user(const DoutPrefixProvider* dpp, optional_yield y) {
  const string name = info.user_id.to_str();

  // TODO: the expectation is that the object version needs to be passed in as a
  // method arg see int DB::remove_user(const DoutPrefixProvider *dpp,
  // RGWUserInfo& uinfo, RGWObjVersionTracker *pobjv)
  // 此处使用默认版本，没有以加载时的版本作为删除条件。
  obj_version obj_ver;
  bufferlist bl;
  std::unique_ptr<struct ds3_user_info> user_info =
      get_encoded_info(bl, obj_ver);

  // Remove user
  // 删除结果直接交给调用者，本地资料仍在。
  int ret = ds3_user_remove(name.c_str(), user_info.get(), store->ds3, nullptr);
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "Error: ds3_user_set failed, name=" << name
                      << " ret=" << ret << dendl;
  }
  return ret;
}

// 析构时尝试关闭桶句柄，关闭错误无法经析构返回。
DaosBucket::~DaosBucket() { close(nullptr); }

// 按需打开桶，后续对象操作复用该实例的句柄。
int DaosBucket::open(const DoutPrefixProvider* dpp) {
  ldpp_dout(dpp, 20) << "DEBUG: open, name=" << info.bucket.name.c_str()
                     << dendl;
  // Idempotent
  // 非空句柄直接复用，不重新验证桶是否仍存在。
  if (is_open()) {
    return 0;
  }

  // 使用驱动的池连接按桶名取得 DS3 句柄。
  int ret = ds3_bucket_open(get_name().c_str(), &ds3b, store->ds3, nullptr);
  ldpp_dout(dpp, 20) << "DEBUG: ds3_bucket_open, name=" << get_name()
                     << ", ret=" << ret << dendl;

  return ret;
}

// 释放桶句柄，允许显式关闭后再析构。
int DaosBucket::close(const DoutPrefixProvider* dpp) {
  ldpp_dout(dpp, 20) << "DEBUG: close" << dendl;
  // Idempotent
  // 未打开或已关闭均无需再次调用后端。
  if (!is_open()) {
    return 0;
  }

  int ret = ds3_bucket_close(ds3b, nullptr);
  // 即使关闭报错也清空本地指针，后续关闭不会重试。
  ds3b = nullptr;
  ldpp_dout(dpp, 20) << "DEBUG: ds3_bucket_close ret=" << ret << dendl;

  return ret;
}

// 将桶信息、属性、修改时间及版本打包为一条记录。
std::unique_ptr<struct ds3_bucket_info> DaosBucket::get_encoded_info(
    bufferlist& bl, ceph::real_time _mtime) {
  DaosBucketInfo dbinfo;
  dbinfo.info = info;
  dbinfo.bucket_attrs = attrs;
  dbinfo.mtime = _mtime;
  dbinfo.bucket_version = bucket_version;
  // 先完成编码，随后才借用连续字节区。
  dbinfo.encode(bl);

  auto bucket_info = std::make_unique<struct ds3_bucket_info>();
  // 描述符保存地址和字节数，调用者负责维持 bl 的寿命。
  bucket_info->encoded = bl.c_str();
  bucket_info->encoded_length = bl.length();
  // 桶名另存于固定数组，供 DS3 在编码区外识别桶。
  std::strncpy(bucket_info->name, get_name().c_str(), sizeof(bucket_info->name));
  return bucket_info;
}

// 将是否连同子对象删除的决定交给调用者。
int DaosBucket::remove(const DoutPrefixProvider* dpp,
                       bool delete_children, optional_yield y) {
  ldpp_dout(dpp, 20) << "DEBUG: remove_bucket, delete_children="
                     << delete_children << dendl;

  return ds3_bucket_destroy(get_name().c_str(), delete_children, store->ds3,
                            nullptr);
}

// 绕过回收路径总是要求删除子对象，并发上限和索引选项未传给后端。
int DaosBucket::remove_bypass_gc(int concurrent_max,
                                 bool keep_index_consistent,
                                 optional_yield y,
                                 const DoutPrefixProvider* dpp) {
  ldpp_dout(dpp, 20) << "DEBUG: remove_bucket_bypass_gc, concurrent_max="
                    
                     << concurrent_max
                    
                     << " keep_index_consistent=" << keep_index_consistent
                    
                     << dendl;
  return ds3_bucket_destroy(get_name().c_str(), true, store->ds3, nullptr);
}

// 通过已打开的桶句柄覆盖桶元数据，不检查独占条件。
int DaosBucket::put_info(const DoutPrefixProvider* dpp, bool exclusive,
                         ceph::real_time _mtime) {
  ldpp_dout(dpp, 20) << "DEBUG: put_info(): bucket name=" << get_name()
                     << dendl;

  // 打开失败就停止，不能在无效句柄上更新。
  int ret = open(dpp);
  if (ret != 0) {
    return ret;
  }

  bufferlist bl;
  // 这里编码默认时间值，传入的修改时间没有参与写入。
  std::unique_ptr<struct ds3_bucket_info> bucket_info =
      get_encoded_info(bl, ceph::real_time());

  // 后端写入失败时返回其错误，缓存仍保留待写内容。
  ret = ds3_bucket_set_info(bucket_info.get(), ds3b, nullptr);
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: ds3_bucket_set_info failed: " << ret << dendl;
  }
  return ret;
}

// 打开桶并恢复持久化记录，再应用本驱动固定的放置规则。
int DaosBucket::load_bucket(const DoutPrefixProvider* dpp, optional_yield y) {
  ldpp_dout(dpp, 20) << "DEBUG: load_bucket(): bucket name=" << get_name()
                     << dendl;
  // 先取得句柄，找不到桶的错误也由此传回创建路径。
  int ret = open(dpp);
  if (ret != 0) {
    return ret;
  }

  bufferlist bl;
  DaosBucketInfo dbinfo;
  // 为整条桶记录预留字节空间，由 DS3 直接填充。
  uint64_t size = DS3_MAX_ENCODED_LEN;
  struct ds3_bucket_info bucket_info = {.encoded = bl.append_hole(size).c_str(),
                                        .encoded_length = size};

  // 读取失败不解码，也不在此处关闭已打开的桶。
  ret = ds3_bucket_get_info(&bucket_info, ds3b, nullptr);
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: ds3_bucket_get_info failed: " << ret << dendl;
    return ret;
  }

  auto iter = bl.cbegin();
  // 解码后先接收完整信息，再替换其中的放置配置。
  dbinfo.decode(iter);
  info = dbinfo.info;
  rgw_placement_rule placement_rule;
  // 即便记录中有其他规则，加载结果也使用默认目标和标准存储类。
  placement_rule.name = "default";
  placement_rule.storage_class = "STANDARD";
  info.placement_rule = placement_rule;

  // 属性、修改时间和桶版本沿用记录中的值。
  attrs = dbinfo.bucket_attrs;
  mtime = dbinfo.mtime;
  bucket_version = dbinfo.bucket_version;
  return ret;
}

/* stats - Not for first pass */
// 分片统计接口不生成类别计数或版本。
int DaosBucket::read_stats(const DoutPrefixProvider* dpp,
                           const bucket_index_layout_generation& idx_layout,
                           int shard_id, std::string* bucket_ver,
                           std::string* master_ver,
                           std::map<RGWObjCategory, RGWStorageStats>& stats,
                           std::string* max_marker, bool* syncstopped) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 这里返回零并不会触发分片统计回调。
int DaosBucket::read_stats_async(
    const DoutPrefixProvider* dpp,
    const bucket_index_layout_generation& idx_layout, int shard_id,
    boost::intrusive_ptr<ReadStatsCB> ctx) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 桶统计没有在此汇总到所有者。
int DaosBucket::sync_owner_stats(const DoutPrefixProvider* dpp,
                                 optional_yield y) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 不检查分片负载，也不发起重新分片。
int DaosBucket::check_bucket_shards(const DoutPrefixProvider* dpp) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 此入口没有持久化桶所有者变更。
int DaosBucket::chown(const DoutPrefixProvider* dpp,
                      const rgw_owner& new_user,
                      const std::string& new_owner_name,
                      optional_yield y) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

/* Make sure to call load_bucket() if you need it first */
// 只比较已加载的所有者与用户标识，不重新读桶。
bool DaosBucket::is_owner(User* user) {
  return (info.owner.compare(user->get_id()) == 0);
}

// 占位返回零，不能作为桶内确实无对象的证据。
int DaosBucket::check_empty(const DoutPrefixProvider* dpp, optional_yield y) {
  /* XXX: Check if bucket contains any objects */
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 未核算大小或对象数，这一层不会因超额而拒绝写入。
int DaosBucket::check_quota(const DoutPrefixProvider* dpp, RGWQuota& quota,
                            uint64_t obj_size, optional_yield y,
                            bool check_size_only) {
  /* Not Handled in the first pass as stats are also needed */
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 将请求属性覆盖到桶缓存，再整体写回桶记录。
int DaosBucket::merge_and_store_attrs(const DoutPrefixProvider* dpp,
                                      Attrs& new_attrs, optional_yield y) {
  ldpp_dout(dpp, 20) << "DEBUG: merge_and_store_attrs, new_attrs=" << new_attrs
                     << dendl;
  // 遍历新增和替换项，保留其余已有属性。
  for (auto& it : new_attrs) {
    attrs[it.first] = it.second;
  }

  // 写回失败也保留合并后的缓存，供调用者决定是否重载。
  return put_info(dpp, y, ceph::real_time());
}

// 不按修改时间刷新缓存，需要重新读取时使用加载路径。
int DaosBucket::try_refresh_info(const DoutPrefixProvider* dpp,
                                 ceph::real_time* pmtime) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

/* XXX: usage and stats not supported in the first pass */
// 此处不产生桶用量分页结果。
int DaosBucket::read_usage(const DoutPrefixProvider* dpp, uint64_t start_epoch,
                           uint64_t end_epoch, uint32_t max_entries,
                           bool* is_truncated, RGWUsageIter& usage_iter,
                           map<rgw_user_bucket, rgw_usage_log_entry>& usage) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 桶用量裁剪不会删除历史记录。
int DaosBucket::trim_usage(const DoutPrefixProvider* dpp, uint64_t start_epoch,
                           uint64_t end_epoch) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 没有独立的桶索引解绑操作，传入的对象也不会在此删除。
int DaosBucket::remove_objs_from_index(
    const DoutPrefixProvider* dpp,
    std::list<rgw_obj_index_key>& objs_to_unlink) {
  /* XXX: CHECK: Unlike RadosStore, there is no seperate bucket index table.
   * Delete all the object in the list from the object table of this
   * bucket
   */
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 此入口不计算或比较索引统计。
int DaosBucket::check_index(
    const DoutPrefixProvider* dpp,
    std::map<RGWObjCategory, RGWStorageStats>& existing_stats,
    std::map<RGWObjCategory, RGWStorageStats>& calculated_stats) {
  /* XXX: stats not supported yet */
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 驱动通过 DS3 列对象，没有在这里重建另一张索引表。
int DaosBucket::rebuild_index(const DoutPrefixProvider* dpp) {
  /* there is no index table in DAOS. Not applicable */
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 没有为桶内对象设置标签超时。
int DaosBucket::set_tag_timeout(const DoutPrefixProvider* dpp,
                                uint64_t timeout) {
  /* XXX: CHECK: set tag timeout for all the bucket objects? */
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 此接口未清理桶实例或其对象。
int DaosBucket::purge_instance(const DoutPrefixProvider* dpp) {
  /* XXX: CHECK: for DAOS only single instance supported.
   * Remove all the objects for that instance? Anything extra needed?
   */
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 更新内存中的访问策略，编码后的属性只写到局部副本。
int DaosBucket::set_acl(const DoutPrefixProvider* dpp,
                        RGWAccessControlPolicy& acl, optional_yield y) {
  ldpp_dout(dpp, 20) << "DEBUG: set_acl" << dendl;
  int ret = 0;
  bufferlist aclbl;

  // 策略成员立即生效，随后将策略序列化为属性值。
  acls = acl;
  acl.encode(aclbl);

  // 这里按值复制属性，返回前未调用桶信息写回接口。
  Attrs attrs = get_attrs();
  attrs[RGW_ATTR_ACL] = aclbl;

  return ret;
}

// 只绑定桶与对象键，查找或创建延迟到具体操作。
std::unique_ptr<Object> DaosBucket::get_object(const rgw_obj_key& k) {
  return std::make_unique<DaosObject>(this->store, k, this);
}

// 列表需要有序时按目录项的完整键比较。
bool compare_rgw_bucket_dir_entry(rgw_bucket_dir_entry& entry1,
                                  rgw_bucket_dir_entry& entry2) {
  return (entry1.key < entry2.key);
}

// 分段上传列表按对象键排序，未以上传标识作第二排序条件。
bool compare_multipart_upload(std::unique_ptr<MultipartUpload>& upload1,
                              std::unique_ptr<MultipartUpload>& upload2) {
  return (upload1->get_key() < upload2->get_key());
}

// 从 DS3 取一页对象元数据，按版本可见性筛选后交给 SAL。
int DaosBucket::list(const DoutPrefixProvider* dpp, ListParams& params, int max,
                     ListResults& results, optional_yield y) {
  ldpp_dout(dpp, 20) << "DEBUG: list bucket=" << get_name() << " max=" << max
                     << " params=" << params << dendl;
  // End
  // 零上限立即返回，不打开桶也不重置已有结果。
  if (max == 0) {
    return 0;
  }

  // 列对象依赖桶句柄，打开失败不发起列举。
  int ret = open(dpp);
  if (ret != 0) {
    return ret;
  }

  // Init needed structures
  // 为每个候选对象准备独立的元数据缓冲区。
  vector<struct ds3_object_info> object_infos(max);
  uint32_t nobj = object_infos.size();
  vector<vector<uint8_t>> values(nobj, vector<uint8_t>(DS3_MAX_ENCODED_LEN));
  // 将各槽的可写地址和字节容量交给 DS3。
  for (uint32_t i = 0; i < nobj; i++) {
    object_infos[i].encoded = values[i].data();
    object_infos[i].encoded_length = values[i].size();
  }

  // 公共前缀另有计数和输出区，不能按对象数遍历。
  vector<struct ds3_common_prefix_info> common_prefixes(max);
  uint32_t ncp = common_prefixes.size();

  // 用起始键初始化局部游标，未回填上层列桶操作读取的 results.next_marker。
  char daos_marker[DS3_MAX_KEY_BUFF];
  std::strncpy(daos_marker, params.marker.get_oid().c_str(), sizeof(daos_marker));

  // 将前缀、分隔符和版本选项交给后端，截断标志在本地过滤前产生。
  ret = ds3_bucket_list_obj(&nobj, object_infos.data(), &ncp,
                            common_prefixes.data(), params.prefix.c_str(),
                            params.delim.c_str(), daos_marker,
                            params.list_versions, &results.is_truncated, ds3b);

  // 列举失败直接返回，不消费可能只填了一部分的记录。
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: ds3_bucket_list_obj failed, name="
                      << get_name() << ", ret=" << ret << dendl;
    return ret;
  }

  // 分别按实际对象数和前缀数缩小结果范围。
  object_infos.resize(nobj);
  values.resize(nobj);
  common_prefixes.resize(ncp);

  // Fill common prefixes
  // 以公共前缀为键合并重复项。
  for (auto const& cp : common_prefixes) {
    results.common_prefixes[cp.prefix] = true;
  }

  // Decode objs
  // 逐条读取编码区开头的目录项，无需读对象正文或后续属性。
  for (auto const& obj : object_infos) {
    bufferlist bl;
    rgw_bucket_dir_entry ent;
    bl.append(reinterpret_cast<char*>(obj.encoded), obj.encoded_length);
    auto iter = bl.cbegin();
    ent.decode(iter);
    // 列版本时保留后端返回的全部条目，普通列举还要通过可见性判断。
    if (params.list_versions || ent.is_visible()) {
      results.objs.emplace_back(std::move(ent));
    }
  }

  // 要求有序时只对已收集的对象排序，不改变后端分页边界。
  if (!params.allow_unordered) {
    std::sort(results.objs.begin(), results.objs.end(),
              compare_rgw_bucket_dir_entry);
  }

  return ret;
}

// 按桶名列出未完成的分段上传，并从记录恢复发起人。
int DaosBucket::list_multiparts(
    const DoutPrefixProvider* dpp, const string& prefix, string& marker,
    const string& delim, const int& max_uploads,
    vector<std::unique_ptr<MultipartUpload>>& uploads,
    map<string, bool>* common_prefixes, bool* is_truncated) {
  ldpp_dout(dpp, 20) << "DEBUG: list_multiparts" << dendl;
  // End of uploading
  // 零上限明确清除截断标志，不请求后端。
  if (max_uploads == 0) {
    *is_truncated = false;
    return 0;
  }

  // Init needed structures
  // 按上传数上限为每条上传记录分配编码空间。
  vector<struct ds3_multipart_upload_info> multipart_upload_infos(max_uploads);
  uint32_t nmp = multipart_upload_infos.size();
  vector<vector<uint8_t>> values(nmp, vector<uint8_t>(DS3_MAX_ENCODED_LEN));
  // 逐槽登记可写缓冲区及其字节容量。
  for (uint32_t i = 0; i < nmp; i++) {
    multipart_upload_infos[i].encoded = values[i].data();
    multipart_upload_infos[i].encoded_length = values[i].size();
  }

  // 公共前缀与上传记录使用独立的输出数组。
  vector<struct ds3_common_prefix_info> cps(max_uploads);
  uint32_t ncp = cps.size();

  // 起始标记复制到本地，未将后端游标回写给调用者。
  char daos_marker[DS3_MAX_KEY_BUFF];
  std::strncpy(daos_marker, marker.c_str(), sizeof(daos_marker));

  // 由池连接按桶名、前缀和分隔符查询上传会话。
  int ret = ds3_bucket_list_multipart(
      get_name().c_str(), &nmp, multipart_upload_infos.data(), &ncp, cps.data(),
      prefix.c_str(), delim.c_str(), daos_marker, is_truncated, store->ds3);

  // 这里没有先检查返回码就使用计数，错误也要到函数末尾才返回。
  multipart_upload_infos.resize(nmp);
  values.resize(nmp);
  cps.resize(ncp);

  // Fill common prefixes
  // 将当前页的公共前缀合入调用方提供的映射。
  for (auto const& cp : cps) {
    (*common_prefixes)[cp.prefix] = true;
  }

  // 逐条解码上传元数据，上传标识另取自 DS3 描述符。
  for (auto const& mp : multipart_upload_infos) {
    // Decode the xattr
    bufferlist bl;
    rgw_bucket_dir_entry ent;
    bl.append(reinterpret_cast<char*>(mp.encoded), mp.encoded_length);
    auto iter = bl.cbegin();
    ent.decode(iter);
    string name = ent.key.name;

    // 用目录项的所有者标识和显示名恢复发起人。
    ACLOwner owner(rgw_user(ent.meta.owner));
    owner.set_name(ent.meta.owner_display_name);
    // 绑定原上传标识和时间，后续可据此列分段。
    uploads.push_back(this->get_multipart_upload(
        name, mp.upload_id, std::move(owner), ent.meta.mtime));
  }

  // Sort uploads
  // 按键整理上传列表，最后才返回列举状态。
  std::sort(uploads.begin(), uploads.end(), compare_multipart_upload);

  return ret;
}

// 桶级批量中止未实现，单次上传另有中止接口。
int DaosBucket::abort_multiparts(const DoutPrefixProvider* dpp,
                                 CephContext* cct) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 先断开池连接，再结束 DS3 库的使用。
void DaosStore::finalize(void) {
  ldout(cctx, 20) << "DEBUG: finalize" << dendl;
  int ret;

  ret = ds3_disconnect(ds3, nullptr);
  // 断开失败只记录错误，仍清空句柄并继续收尾。
  if (ret != 0) {
    ldout(cctx, 0) << "ERROR: ds3_disconnect() failed: " << ret << dendl;
  }
  ds3 = nullptr;

  // 库清理失败无法由这个无返回值的接口上报。
  ret = ds3_fini();
  if (ret != 0) {
    ldout(cctx, 0) << "ERROR: daos_fini() failed: " << ret << dendl;
  }
}

// 初始化 DS3 库并建立驱动共享的池连接。
int DaosStore::initialize(CephContext* cct, const DoutPrefixProvider* dpp) {
  ldpp_dout(dpp, 20) << "DEBUG: initialize" << dendl;
  int ret = ds3_init();

  // DS3 init failed, allow the case where init is already done
  // 除已初始化外的非零结果都会阻止连接。
  if (ret != 0 && ret != DER_ALREADY) {
    ldout(cct, 0) << "ERROR: ds3_init() failed: " << ret << dendl;
    return ret;
  }

  // XXX: these params should be taken from config settings and
  // cct somehow?
  // 从当前上下文读取要连接的池名。
  const auto& daos_pool = cct->_conf.get_val<std::string>("daos_pool");
  ldout(cct, 20) << "INFO: daos pool: " << daos_pool << dendl;

  // 连接句柄写入驱动成员，后续桶和用户操作共用。
  ret = ds3_connect(daos_pool.c_str(), nullptr, &ds3, nullptr);

  if (ret != 0) {
    ldout(cct, 0) << "ERROR: ds3_connect() failed: " << ret << dendl;
    // 连接失败时清理库状态，仍向上返回连接错误。
    ds3_fini();
  }

  return ret;
}

// 只在当前区域组的放置目标表中查找名称。
bool DaosZoneGroup::placement_target_exists(std::string& target) const {
  return !!group.placement_targets.count(target);
}

// 将配置的目标名并入调用者已有集合。
void DaosZoneGroup::get_placement_target_names(
    std::set<std::string>& names) const {
  for (const auto& target : group.placement_targets) {
    names.emplace(target.second.name);
  }
}

// 先定位放置目标，再按存储类选择具体层。
int DaosZoneGroup::get_placement_tier(const rgw_placement_rule& rule,
                                      std::unique_ptr<PlacementTier>* tier) {
  std::map<std::string, RGWZoneGroupPlacementTarget>::const_iterator titer;
  titer = group.placement_targets.find(rule.name);
  // 目标不存在时不能继续查存储类。
  if (titer == group.placement_targets.end()) {
    return -ENOENT;
  }

  const auto& target_rule = titer->second;
  std::map<std::string, RGWZoneGroupPlacementTier>::const_iterator ttier;
  // 在命中的目标内部查层，缺失时同样返回找不到。
  ttier = target_rule.tier_targets.find(rule.storage_class);
  if (ttier == target_rule.tier_targets.end()) {
    // not found
    return -ENOENT;
  }

  PlacementTier* t;
  // 包装命中的配置，成功后由输出指针独占管理。
  t = new DaosPlacementTier(store, ttier->second);
  if (!t) return -ENOMEM;

  tier->reset(t);
  return 0;
}

// 返回当前区域内嵌的区域组引用。
ZoneGroup& DaosZone::get_zonegroup() { return zonegroup; }

// 按标识查询也只复制当前区域组，不校验请求标识。
int DaosZone::get_zonegroup(const std::string& id,
                            std::unique_ptr<ZoneGroup>* group) {
  /* XXX: for now only one zonegroup supported */
  ZoneGroup* zg;
  zg = new DaosZoneGroup(store, zonegroup.get_group());

  // 将新包装的所有权交给调用方。
  group->reset(zg);
  return 0;
}

// 直接引用本地保存的区域标识。
const rgw_zone_id& DaosZone::get_id() { return cur_zone_id; }

// 区域名依赖已经设置的区域参数指针。
const std::string& DaosZone::get_name() const {
  return zone_params->get_name();
}

// 此实现始终将本区视为可写。
bool DaosZone::is_writeable() { return true; }

// 不提供重定向地址，输出字符串保持原值。
bool DaosZone::get_redirect_endpoint(std::string* endpoint) { return false; }

// 从当前周期对象借用标识，调用前需有有效周期。
const std::string& DaosZone::get_current_period_id() {
  return current_period->get_id();
}

// 为当前驱动构造脚本管理接口。
std::unique_ptr<LuaManager> DaosStore::get_lua_manager(const DoutPrefixProvider *dpp, const std::string& luarocks_path) {
  return std::make_unique<DaosLuaManager>(this, dpp, luarocks_path);
}

// 从目录项恢复对象状态，此处不另按 follow_olh 解析版本。
int DaosObject::load_obj_state(const DoutPrefixProvider* dpp,
                              optional_yield y, bool follow_olh) {
  // Get object's metadata (those stored in rgw_bucket_dir_entry)
  ldpp_dout(dpp, 20) << "DEBUG: load_obj_state" << dendl;
  rgw_bucket_dir_entry ent;

  // 目录信息读取失败就返回，不把对象标为已加载。
  int ret = get_dir_entry_attrs(dpp, &ent);
  if (ret != 0) {
    return ret;
  }

  // Set object state.
  // 成功读到目录项即设置存在标志，这里没有执行列表的可见性过滤。
  state.exists = true;
  state.size = ent.meta.size;
  // 计费大小也取目录项的 size，未另取 accounted_size。
  state.accounted_size = ent.meta.size;
  state.mtime = ent.meta.mtime;

  // 标记属性可用后仅在状态属性集中补入实体标签。
  state.has_attrs = true;
  bufferlist etag_bl;
  string& etag = ent.meta.etag;
  ldpp_dout(dpp, 20) << __func__ << ": object's etag:  " << ent.meta.etag
                     << dendl;
  etag_bl.append(etag);
  state.attrset[RGW_ATTR_ETAG] = etag_bl;
  return 0;
}

// 析构关闭对象句柄，不会删除已经写入的数据。
DaosObject::~DaosObject() { close(nullptr); }

// 保留原目录项，按指定属性集和删除清单重写元数据。
int DaosObject::set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs,
                              Attrs* delattrs, optional_yield y, uint32_t flags) {
  ldpp_dout(dpp, 20) << "DEBUG: DaosObject::set_obj_attrs()" << dendl;
  // TODO handle target_obj
  // Get object's metadata (those stored in rgw_bucket_dir_entry)
  rgw_bucket_dir_entry ent;
  // 先读取目录项，失败时不提交属性变更。
  int ret = get_dir_entry_attrs(dpp, &ent);
  if (ret != 0) {
    return ret;
  }

  // Update object metadata
  // 提供新集合时直接以它为底，否则复制当前缓存。
  Attrs updateattrs = setattrs == nullptr ? attrs : *setattrs;
  // 删除清单只看键名，删除优先于同一请求中设置的值。
  if (delattrs) {
    for (auto const& [attr, attrval] : *delattrs) {
      updateattrs.erase(attr);
    }
  }

  // 将处理后的整套属性与原目录项一起写回。
  ret = set_dir_entry_attrs(dpp, &ent, &updateattrs);
  return ret;
}

// 把当前对象的完整属性读入缓存，未切换到传入的目标对象。
int DaosObject::get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp,
                              rgw_obj* target_obj) {
  ldpp_dout(dpp, 20) << "DEBUG: DaosObject::get_obj_attrs()" << dendl;
  // TODO handle target_obj
  // Get object's metadata (those stored in rgw_bucket_dir_entry)
  rgw_bucket_dir_entry ent;
  int ret = get_dir_entry_attrs(dpp, &ent, &attrs);
  return ret;
}

// 修改单个属性前先取回整套属性，保留其他键。
int DaosObject::modify_obj_attrs(const char* attr_name, bufferlist& attr_val,
                                 optional_yield y,
                                 const DoutPrefixProvider* dpp, uint32_t flags) {
  // Get object's metadata (those stored in rgw_bucket_dir_entry)
  ldpp_dout(dpp, 20) << "DEBUG: modify_obj_attrs" << dendl;
  rgw_bucket_dir_entry ent;
  // 读取失败就停止，避免用不完整的缓存覆盖记录。
  int ret = get_dir_entry_attrs(dpp, &ent, &attrs);
  if (ret != 0) {
    return ret;
  }

  // Update object attrs
  // 设置本地原子标志，这里的读写仍是两次后端调用。
  set_atomic(true);
  attrs[attr_name] = attr_val;

  // 用原目录项和更新后的缓存重编码，失败不撤销缓存修改。
  ret = set_dir_entry_attrs(dpp, &ent, &attrs);
  return ret;
}

// 构造只含目标键的删除清单，交给批量属性接口。
int DaosObject::delete_obj_attrs(const DoutPrefixProvider* dpp,
                                 const char* attr_name, optional_yield y) {
  ldpp_dout(dpp, 20) << "DEBUG: delete_obj_attrs" << dendl;
  rgw_obj target = get_obj();
  Attrs rmattr;
  bufferlist bl;

  // 空值只作占位，实际删除依据属性名。
  rmattr[attr_name] = bl;
  // 未提供替换集合，保留哪些其他属性取决于当前缓存。
  return set_obj_attrs(dpp, nullptr, &rmattr, y, rgw::sal::FLAG_LOG_OP);
}

// 仅依据缓存中的删除时间判断过期，不执行删除。
bool DaosObject::is_expired() {
  auto iter = attrs.find(RGW_ATTR_DELETE_AT);
  // 缺少删除时间时默认未过期。
  if (iter != attrs.end()) {
    utime_t delete_at;
    try {
      auto bufit = iter->second.cbegin();
      // 按时间类型解码，格式错误时保守地判为未过期。
      decode(delete_at, bufit);
    } catch (buffer::error& err) {
      ldout(store->ctx(), 0)
          << "ERROR: " << __func__
          << ": failed to decode " RGW_ATTR_DELETE_AT " attr" << dendl;
      return false;
    }

    // 零时间表示不启用过期，非零时间到达当前时刻即生效。
    if (delete_at <= ceph_clock_now() && !delete_at.is_zero()) {
      return true;
    }
  }

  return false;
}

// Taken from rgw_rados.cc
// 为新对象版本生成随机实例名并写入内存键。
void DaosObject::gen_rand_obj_instance_name() {
  enum { OBJ_INSTANCE_LEN = 32 };
  char buf[OBJ_INSTANCE_LEN + 1];

  // 使用不含下划线的随机字符，缓冲区另留结束符空间。
  gen_rand_alphanumeric_no_underscore(store->ctx(), buf, OBJ_INSTANCE_LEN);
  state.obj.key.set_instance(buf);
}

// 按键查询不会填充对象映射值。
int DaosObject::omap_get_vals_by_keys(const DoutPrefixProvider* dpp,
                                      const std::string& oid,
                                      const std::set<std::string>& keys,
                                      Attrs* vals) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 映射写入未落实，也不检查键是否必须存在。
int DaosObject::omap_set_val_by_key(const DoutPrefixProvider* dpp,
                                    const std::string& key, bufferlist& val,
                                    bool must_exist, optional_yield y) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 这里返回成功但没有更改对象所有者。
int DaosObject::chown(User& new_user, const DoutPrefixProvider* dpp, optional_yield y) {
  return 0;
}

// 为分段上传构造串行化接口，具体互斥行为取决于其锁实现。
std::unique_ptr<MPSerializer> DaosObject::get_serializer(
    const DoutPrefixProvider* dpp, const std::string& lock_name) {
  return std::make_unique<MPDaosSerializer>(dpp, store, this, lock_name);
}

// 此处不执行对象放置层迁移。
int DaosObject::transition(Bucket* bucket,
                           const rgw_placement_rule& placement_rule,
                           const real_time& mtime, uint64_t olh_epoch,
                           const DoutPrefixProvider* dpp, optional_yield y,
                           uint32_t flags) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 不向云端复制对象或更新本地目录项。
int DaosObject::transition_to_cloud(
    Bucket* bucket, rgw::sal::PlacementTier* tier, rgw_bucket_dir_entry& o,
    std::set<std::string>& cloud_targets, CephContext* cct, bool update_object,
    const DoutPrefixProvider* dpp, optional_yield y) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 云端恢复入口未安排任务，也未填写进度与大小。
int DaosObject::restore_obj_from_cloud(Bucket* bucket,
          rgw::sal::PlacementTier* tier,
	  CephContext* cct,
          RGWObjTier& tier_config,
          uint64_t olh_epoch,
          std::optional<uint64_t> days,
	  bool& in_progress,
	  uint64_t& size,
          const DoutPrefixProvider* dpp, 
          optional_yield y)
{
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 单一放置配置下直接判为匹配，不逐字段比较。
bool DaosObject::placement_rules_match(rgw_placement_rule& r1,
                                       rgw_placement_rule& r2) {
  /* XXX: support single default zone and zonegroup for now */
  return true;
}

int DaosObject::dump_obj_layout(const DoutPrefixProvider* dpp, optional_yield y,
                                Formatter* f) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 为当前对象创建独立读操作，源对象仍由外部管理。
std::unique_ptr<Object::ReadOp> DaosObject::get_read_op() {
  return std::make_unique<DaosObject::DaosReadOp>(this);
}

// 读操作借用源对象，读完前调用方需保持它存活。
DaosObject::DaosReadOp::DaosReadOp(DaosObject* _source) : source(_source) {}

// 解析读取目标并用目录项补充响应所需的标签和长度。
int DaosObject::DaosReadOp::prepare(optional_yield y,
                                    const DoutPrefixProvider* dpp) {
  ldpp_dout(dpp, 20) << __func__
                     << ": bucket=" << source->get_bucket()->get_name()
                     << dendl;

  // 版本桶未指定实例时改查最新链接，显式指定的版本保持不变。
  if (source->get_bucket()->versioned() && !source->have_instance()) {
    // If the bucket is versioned and no version is specified, get the latest
    // version
    source->set_instance(DS3_LATEST_INSTANCE);
  }

  rgw_bucket_dir_entry ent;
  // 读取状态留到末尾返回，失败时下面的成员更新仍会执行。
  int ret = source->get_dir_entry_attrs(dpp, &ent);

  // Set source object's attrs. The attrs is key/value map and is used
  // in send_response_data() to set attributes, including etag.
  bufferlist etag_bl;
  string& etag = ent.meta.etag;
  ldpp_dout(dpp, 20) << __func__ << ": object's etag: " << ent.meta.etag
                     << dendl;
  // 按标签实际字节数插入属性，已有同名键不会被 emplace 覆盖。
  etag_bl.append(etag.c_str(), etag.size());
  source->get_attrs().emplace(std::move(RGW_ATTR_ETAG), std::move(etag_bl));

  // 将查到的目录键和正文大小写回源对象。
  source->set_key(ent.key);
  source->set_obj_size(ent.meta.size);
  ldpp_dout(dpp, 20) << __func__ << ": object's size: " << ent.meta.size
                     << dendl;

  return ret;
}

// 把含首尾的字节范围读入调用方缓冲区。
int DaosObject::DaosReadOp::read(int64_t off, int64_t end, bufferlist& bl,
                                 optional_yield y,
                                 const DoutPrefixProvider* dpp) {
  ldpp_dout(dpp, 20) << __func__ << ": off=" << off << " end=" << end << dendl;
  // 必须取得对象句柄才能读正文，查找失败直接返回。
  int ret = source->lookup(dpp);
  if (ret != 0) {
    return ret;
  }

  // Calculate size, end is inclusive
  // 两端都包含在内，调用者需提供有效的有序区间。
  uint64_t size = end - off + 1;

  // Read
  // 传入请求字节数，向上返回的是状态码。
  ret = source->read(dpp, bl, off, size);
  if (ret != 0) {
    return ret;
  }

  return ret;
}

// RGWGetObj::execute() calls ReadOp::iterate() to read object from 'off' to
// 'end'. The returned data is processed in 'cb' which is a chain of
// post-processing filters such as decompression, de-encryption and sending back
// data to client (RGWGetObj_CB::handle_dta which in turn calls
// RGWGetObj::get_data_cb() to send data back.).
//
// POC implements a simple sync version of iterate() function in which it reads
// a block of data each time and call 'cb' for post-processing.
// 一次读取整个指定区间，再同步交给下游过滤器。
int DaosObject::DaosReadOp::iterate(const DoutPrefixProvider* dpp, int64_t off,
                                    int64_t end, RGWGetDataCB* cb,
                                    optional_yield y) {
  ldpp_dout(dpp, 20) << __func__ << ": off=" << off << " end=" << end << dendl;
  // 查找失败时不会调用数据回调。
  int ret = source->lookup(dpp);
  if (ret != 0) {
    return ret;
  }

  // Calculate size, end is inclusive
  // 把含末字节的范围换算成一次读取的缓冲区长度。
  uint64_t size = end - off + 1;

  // Reserve buffers and read
  bufferlist bl;
  // 读取失败直接返回，成功时 size 接收后端回填的字节数。
  ret = source->read(dpp, bl, off, size);
  if (ret != 0) {
    return ret;
  }

  // Call cb to process returned data.
  ldpp_dout(dpp, 20) << __func__ << ": call cb to process data, actual=" << size
                     << dendl;
  // 将原始偏移和回填长度交给回调，函数仍返回读取状态，未传播回调结果。
  cb->handle_data(bl, off, size);
  return ret;
}

// 按名取属性时需留意这里对读取状态的判断方向。
int DaosObject::DaosReadOp::get_attr(const DoutPrefixProvider* dpp,
                                     const char* name, bufferlist& dest,
                                     optional_yield y) {
  Attrs attrs;
  // 省略目录项输出，内部仍会解码它以定位属性。
  int ret = source->get_dir_entry_attrs(dpp, nullptr, &attrs);
  // 读取返回零时反而立即报无数据，只有非零才继续查键。
  if (!ret) {
    return -ENODATA;
  }

  auto search = attrs.find(name);
  // 查不到指定键时也返回无数据。
  if (search == attrs.end()) {
    return -ENODATA;
  }

  // 只有命中键才替换调用方的输出缓冲区。
  dest = search->second;
  return 0;
}

// 将删除操作交给调用者，实际删除延迟至执行阶段。
std::unique_ptr<Object::DeleteOp> DaosObject::get_delete_op() {
  return std::make_unique<DaosObject::DaosDeleteOp>(this);
}

// 删除操作保留源对象指针，不接管其寿命。
DaosObject::DaosDeleteOp::DaosDeleteOp(DaosObject* _source) : source(_source) {}

// Implementation of DELETE OBJ also requires DaosObject::load_obj_state()
// to retrieve and set object's state from object's metadata.
//
// TODO:
// 1. The POC only deletes the Daos objects. It doesn't handle the
// DeleteOp::params. Delete::delete_obj() in rgw_rados.cc shows how rados
// backend process the params.
// 2. Delete an object when its versioning is turned on.
// 3. Handle empty directories
// 4. Fail when file doesn't exist
// 按规范化后的对象键直接请求 DS3 删除。
int DaosObject::DaosDeleteOp::delete_obj(const DoutPrefixProvider* dpp,
                                         optional_yield y, uint32_t flags) {
  ldpp_dout(dpp, 20) << "DaosDeleteOp::delete_obj "
                     << source->get_key().get_oid() << " from "
                     << source->get_bucket()->get_name() << dendl;
  // 将字面值 null 转为空实例，避免把它拼入后端键。
  if (source->get_instance() == "null") {
    source->clear_instance();
  }

  // Open bucket
  int ret = 0;
  // 先构造包含实例信息的后端名称，再打开所属桶。
  std::string key = source->get_key().get_oid();
  DaosBucket* daos_bucket = source->get_daos_bucket();
  ret = daos_bucket->open(dpp);
  // 桶不可用时停止，不尝试删除对象。
  if (ret != 0) {
    return ret;
  }

  // Remove the daos object
  // 删除结果直接返回，此处没有额外写删除标记或调整最新链接。
  ret = ds3_obj_destroy(key.c_str(), daos_bucket->ds3b);
  ldpp_dout(dpp, 20) << "DEBUG: ds3_obj_destroy key=" << key << " ret=" << ret
                     << dendl;

  // result.delete_marker = parent_op.result.delete_marker;
  // result.version_id = parent_op.result.version_id;

  return ret;
}

// 将对象级删除请求转交给同一套删除操作。
int DaosObject::delete_object(const DoutPrefixProvider* dpp, optional_yield y,
                              uint32_t flags, std::list<rgw_obj_index_key>* remove_objs,
                              RGWObjVersionTracker* objv) {
  ldpp_dout(dpp, 20) << "DEBUG: delete_object" << dendl;
  DaosObject::DaosDeleteOp del_op(this);
  // 填入桶所有者和版本状态，但当前删除实现没有据此分支。
  del_op.params.bucket_owner = bucket->get_info().owner;
  del_op.params.versioning_status = bucket->get_info().versioning_status();

  return del_op.delete_obj(dpp, y, flags);
}

// 复制入口仅返回占位结果，没有写目标对象或报告复制进度。
int DaosObject::copy_object(
    const ACLOwner& owner, const rgw_user& remote_user,
    req_info* info, const rgw_zone_id& source_zone,
    rgw::sal::Object* dest_object, rgw::sal::Bucket* dest_bucket,
    rgw::sal::Bucket* src_bucket, const rgw_placement_rule& dest_placement,
    ceph::real_time* src_mtime, ceph::real_time* mtime,
    const ceph::real_time* mod_ptr, const ceph::real_time* unmod_ptr,
    bool high_precision_time, const char* if_match, const char* if_nomatch,
    const char* dest_if_match, const char* dest_if_nomatch,
    AttrsMod attrs_mod, bool copy_if_newer, Attrs& attrs,
    RGWObjCategory category, uint64_t olh_epoch,
    boost::optional<ceph::real_time> delete_at, std::string* version_id,
    std::string* tag, std::string* etag, void (*progress_cb)(off_t, void*),
    void* progress_data, rgw::sal::DataProcessorFactory* dp_factory, const DoutPrefixProvider* dpp, optional_yield y) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 此处未恢复 Swift 历史版本，也未更新恢复标志。
int DaosObject::swift_versioning_restore(const ACLOwner& owner, const rgw_user& remote_user, bool& restored,
                                         const DoutPrefixProvider* dpp, optional_yield y) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 此处没有生成 Swift 版本副本。
int DaosObject::swift_versioning_copy(const ACLOwner& owner, const rgw_user& remote_user,
                                      const DoutPrefixProvider* dpp, optional_yield y) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 在绑定的桶内按对象键打开已有对象。
int DaosObject::lookup(const DoutPrefixProvider* dpp) {
  ldpp_dout(dpp, 20) << "DEBUG: lookup" << dendl;
  // 已有句柄直接复用，即使内存键变动也不重新查找。
  if (is_open()) {
    return 0;
  }

  // 显式空版本与无实例共用后端键表示。
  if (get_instance() == "null") {
    clear_instance();
  }

  int ret = 0;
  DaosBucket* daos_bucket = get_daos_bucket();
  // 先打开桶，失败就不再向 DS3 请求对象句柄。
  ret = daos_bucket->open(dpp);
  if (ret != 0) {
    return ret;
  }

  // 只打开已有对象，不存在时不会隐式创建。
  ret = ds3_obj_open(get_key().get_oid().c_str(), &ds3o, daos_bucket->ds3b);

  // 找不到和其他错误分别记录，返回码都原样保留。
  if (ret == -ENOENT) {
    ldpp_dout(dpp, 20) << "DEBUG: daos object (" << get_bucket()->get_name()
                       << ", " << get_key().get_oid()
                       << ") does not exist: ret=" << ret << dendl;
  } else if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to open daos object ("
                      << get_bucket()->get_name() << ", " << get_key().get_oid()
                      << "): ret=" << ret << dendl;
  }
  return ret;
}

// 为写入取得目标对象句柄，此时还没有写入目录项。
int DaosObject::create(const DoutPrefixProvider* dpp) {
  ldpp_dout(dpp, 20) << "DEBUG: create" << dendl;
  // 句柄已存在就跳过创建，也不会在这里重置正文。
  if (is_open()) {
    return 0;
  }

  // 创建与查找使用相同的空版本规范化规则。
  if (get_instance() == "null") {
    clear_instance();
  }

  int ret = 0;
  DaosBucket* daos_bucket = get_daos_bucket();
  // 桶打开失败时不能继续创建对象。
  ret = daos_bucket->open(dpp);
  if (ret != 0) {
    return ret;
  }

  // 按当前键创建，后续数据块复用返回的对象句柄。
  ret = ds3_obj_create(get_key().get_oid().c_str(), &ds3o, daos_bucket->ds3b);

  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to create daos object ("
                      << get_bucket()->get_name() << ", " << get_key().get_oid()
                      << "): ret=" << ret << dendl;
  }
  return ret;
}

// 关闭本地对象句柄，不影响所属桶句柄。
int DaosObject::close(const DoutPrefixProvider* dpp) {
  ldpp_dout(dpp, 20) << "DEBUG: close" << dendl;
  // 先前未打开或已关闭都可直接返回。
  if (!is_open()) {
    return 0;
  }

  int ret = ds3_obj_close(ds3o);
  // 关闭失败也丢弃本地句柄，不再经析构重试。
  ds3o = nullptr;
  ldpp_dout(dpp, 20) << "DEBUG: ds3_obj_close ret=" << ret << dendl;
  return ret;
}

// 在已打开的对象上按字节偏移写正文，不更新目录属性。
int DaosObject::write(const DoutPrefixProvider* dpp, bufferlist&& data,
                      uint64_t offset) {
  ldpp_dout(dpp, 20) << "DEBUG: write" << dendl;
  // 用输入长度初始化可回填的字节数。
  uint64_t size = data.length();
  // 未传异步事件，调用方只拿到状态码，未核对回填长度。
  int ret = ds3_obj_write(data.c_str(), offset, &size, get_daos_bucket()->ds3b,
                          ds3o, nullptr);
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to write into daos object ("
                      << get_bucket()->get_name() << ", " << get_key().get_oid()
                      << "): ret=" << ret << dendl;
  }
  return ret;
}

// 将指定偏移处的正文直接读到输出缓冲区尾部。
int DaosObject::read(const DoutPrefixProvider* dpp, bufferlist& data,
                     uint64_t offset, uint64_t& size) {
  ldpp_dout(dpp, 20) << "DEBUG: read" << dendl;
  // 按请求长度预留空间，实际字节数由 size 返回，短读时这里不裁剪缓冲区。
  int ret = ds3_obj_read(data.append_hole(size).c_str(), offset, &size,
                         get_daos_bucket()->ds3b, ds3o, nullptr);
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to read from daos object ("
                      << get_bucket()->get_name() << ", " << get_key().get_oid()
                      << "): ret=" << ret << dendl;
  }
  return ret;
}

// Get the object's dirent and attrs
// 按命名空间选择上传记录或普通对象记录，再按相同的前缀格式解码。
int DaosObject::get_dir_entry_attrs(const DoutPrefixProvider* dpp,
                                    rgw_bucket_dir_entry* ent,
                                    Attrs* getattrs) {
  ldpp_dout(dpp, 20) << "DEBUG: get_dir_entry_attrs" << dendl;
  int ret = 0;
  // 为后端编码记录准备固定上限的字节数组。
  vector<uint8_t> value(DS3_MAX_ENCODED_LEN);
  uint32_t size = value.size();

  // 分段元对象以桶名和上传键查会话，无需普通对象句柄。
  if (get_key().ns == RGW_OBJ_NS_MULTIPART) {
    struct ds3_multipart_upload_info ui = {.encoded = value.data(),
                                           .encoded_length = size};
    // 此分支未用返回长度更新 size，后续仍按初始容量构造解码缓冲区。
    ret = ds3_upload_get_info(&ui, bucket->get_name().c_str(),
                              get_key().get_oid().c_str(), store->ds3);
  } else {
    // 普通对象须先打开，查找失败不再取属性。
    ret = lookup(dpp);
    if (ret != 0) {
      return ret;
    }

    auto object_info = std::make_unique<struct ds3_object_info>();
    object_info->encoded = value.data();
    object_info->encoded_length = size;
    // 从对象句柄取回元数据，仅复制后端报告的有效字节。
    ret = ds3_obj_get_info(object_info.get(), get_daos_bucket()->ds3b, ds3o);
    size = object_info->encoded_length;
  }

  // 两条读取路径报错时都跳过解码。
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to get info of daos object ("
                      << get_bucket()->get_name() << ", " << get_key().get_oid()
                      << "): ret=" << ret << dendl;
    return ret;
  }

  rgw_bucket_dir_entry dummy_ent;
  // 只请求属性时仍需消费排在最前面的目录项。
  if (!ent) {
    // if ent is not passed, use a dummy ent
    ent = &dummy_ent;
  }

  bufferlist bl;
  bl.append(reinterpret_cast<char*>(value.data()), size);
  auto iter = bl.cbegin();
  // 目录项与属性共用迭代器，先解出可供列举的部分。
  ent->decode(iter);
  // 未请求完整属性时到目录项为止。
  if (getattrs) {
    decode(*getattrs, iter);
  }

  return ret;
}
// Set the object's dirent and attrs
// 把目录项和属性作为同一条对象元数据交给 DS3。
int DaosObject::set_dir_entry_attrs(const DoutPrefixProvider* dpp,
                                    rgw_bucket_dir_entry* ent,
                                    Attrs* setattrs) {
  ldpp_dout(dpp, 20) << "DEBUG: set_dir_entry_attrs" << dendl;
  // 需要已存在的对象，打开失败不会自动补建。
  int ret = lookup(dpp);
  if (ret != 0) {
    return ret;
  }

  // Set defaults
  // 编码区必须以目录项开头，缺少它时拒绝写入。
  if (!ent) {
    // if ent is not passed, return an error
    return -EINVAL;
  }

  // 未传属性集就沿用缓存，不能据此清空所有属性。
  if (!setattrs) {
    // if setattrs is not passed, use object attrs
    setattrs = &attrs;
  }

  bufferlist wbl;
  // 目录项先编码，列举路径才能只解码记录前缀。
  ent->encode(wbl);
  // 完整属性紧随目录项，供按键读取时继续解码。
  encode(*setattrs, wbl);

  // Write rgw_bucket_dir_entry into object xattr
  auto object_info = std::make_unique<struct ds3_object_info>();
  // 描述符借用本地编码区，字节数覆盖两部分。
  object_info->encoded = wbl.c_str();
  object_info->encoded_length = wbl.length();
  // 这里只更新对象信息，版本桶的最新链接还需单独切换。
  ret = ds3_obj_set_info(object_info.get(), get_daos_bucket()->ds3b, ds3o);
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to set info of daos object ("
                      << get_bucket()->get_name() << ", " << get_key().get_oid()
                      << "): ret=" << ret << dendl;
  }
  return ret;
}

// 先尝试撤销旧版本的当前标志，再让最新链接指向本次写入。
int DaosObject::mark_as_latest(const DoutPrefixProvider* dpp,
                               ceph::real_time set_mtime) {
  // TODO handle deletion
  // TODO understand race conditions
  ldpp_dout(dpp, 20) << "DEBUG: mark_as_latest" << dendl;

  // Get latest version so far
  // 用同一桶和对象名构造最新实例，保留当前写入对象的实际版本键。
  std::unique_ptr<DaosObject> latest_object = std::make_unique<DaosObject>(
      store, rgw_obj_key(get_name(), DS3_LATEST_INSTANCE), get_bucket());

  ldpp_dout(dpp, 20) << __func__ << ": key=" << get_key().get_oid()
                     << " latest_object_key= "
                     << latest_object->get_key().get_oid() << dendl;

  // 查找的任何非零结果都会跳过旧记录更新，随后仍会尝试切换链接。
  int ret = latest_object->lookup(dpp);
  if (ret == 0) {
    // Get metadata only if file exists
    rgw_bucket_dir_entry latest_ent;
    Attrs latest_attrs;
    // 同时取回旧属性，以便改标志时保留属性集。
    ret = latest_object->get_dir_entry_attrs(dpp, &latest_ent, &latest_attrs);
    // 找到了旧对象却读不到记录时直接退出，不切换链接。
    if (ret != 0) {
      return ret;
    }

    // Update flags
    // 用单独的版本标志覆盖原标志，普通列表不再视其为当前版本。
    latest_ent.flags = rgw_bucket_dir_entry::FLAG_VER;
    // 旧条目采用传入时间，即使该值为零也不在这里补当前时间。
    latest_ent.meta.mtime = set_mtime;
    // 在更新链接之前写回旧条目，失败则停止切换。
    ret = latest_object->set_dir_entry_attrs(dpp, &latest_ent, &latest_attrs);
    if (ret != 0) {
      return ret;
    }
  }

  // Get or create the link [latest], make it link to the current latest
  // version.
  // 两次更新之间没有本地互斥或回滚，切换失败不会恢复旧标志。
  ret =
      ds3_obj_mark_latest(get_key().get_oid().c_str(), get_daos_bucket()->ds3b);
  ldpp_dout(dpp, 20) << "DEBUG: ds3_obj_mark_latest ret=" << ret << dendl;
  return ret;
}

// 根据请求键和桶构造写入器自己的对象包装，单独管理其句柄。
DaosAtomicWriter::DaosAtomicWriter(
    const DoutPrefixProvider* dpp, optional_yield y,
    rgw::sal::Object* obj, DaosStore* _store,
    const rgw_user& _owner, const rgw_placement_rule* _ptail_placement_rule,
    uint64_t _olh_epoch, const std::string& _unique_tag)
    : StoreWriter(dpp, y),
      store(_store),
      owner(_owner),
      ptail_placement_rule(_ptail_placement_rule),
      olh_epoch(_olh_epoch),
      unique_tag(_unique_tag),
      obj(_store, obj->get_key(), obj->get_bucket()) {}

// 在接收正文前创建目标，向上返回创建状态。
int DaosAtomicWriter::prepare(optional_yield y) {
  ldpp_dout(dpp, 20) << "DEBUG: prepare" << dendl;
  int ret = obj.create(dpp);
  return ret;
}

// TODO: Handle concurrent writes, a unique object id is a possible solution, or
// use DAOS transactions
// XXX: Do we need to accumulate writes as motr does?
// 每次处理一个数据块，按调用方给出的偏移直接写入。
int DaosAtomicWriter::process(bufferlist&& data, uint64_t offset) {
  ldpp_dout(dpp, 20) << "DEBUG: process" << dendl;
  // 空块是过滤链的结束信号，在此不写正文也不提交元数据。
  if (data.length() == 0) {
    return 0;
  }

  int ret = 0;
  // 句柄未打开时只尝试查找，找不到就返回错误。
  if (!obj.is_open()) {
    ret = obj.lookup(dpp);
    if (ret != 0) {
      return ret;
    }
  }

  // XXX: Combine multiple streams into one as motr does
  // 在移交缓冲区前保存本次输入字节数。
  uint64_t data_size = data.length();
  ret = obj.write(dpp, std::move(data), offset);
  // 成功才累加输入长度，重叠写入也会重复计数。
  if (ret == 0) {
    total_data_size += data_size;
  }
  return ret;
}

// 此处按已写数据构造目录记录，形参与头文件声明的校验和及请求上下文不一致。
int DaosAtomicWriter::complete(
    size_t accounted_size, const std::string& etag, ceph::real_time* mtime,
    ceph::real_time set_mtime, std::map<std::string, bufferlist>& attrs,
    ceph::real_time delete_at, const char* if_match, const char* if_nomatch,
    const std::string* user_data, rgw_zone_set* zones_trace, bool* canceled,
    optional_yield y, uint32_t flags) {
  ldpp_dout(dpp, 20) << "DEBUG: complete" << dendl;
  bufferlist bl;
  rgw_bucket_dir_entry ent;
  int ret;

  // Set rgw_bucet_dir_entry. Some of the members of this structure may not
  // apply to daos.
  //
  // Checkout AtomicObjectProcessor::complete() in rgw_putobj_processor.cc
  // and RGWRados::Object::Write::write_meta() in rgw_rados.cc for what and
  // how to set the dir entry. Only set the basic ones for POC, no ACLs and
  // other attrs.
  // 把对象名和实例转换为列表解码所用的索引键。
  obj.get_key().get_index_key(&ent.key);
  // 正文长度取成功块的累计字节数，计费长度独立取自上层。
  ent.meta.size = total_data_size;
  ent.meta.accounted_size = accounted_size;
  // 未指定修改时间时用当前时间，这里没有回填 mtime 指针。
  ent.meta.mtime =
      real_clock::is_zero(set_mtime) ? ceph::real_clock::now() : set_mtime;
  // 标签取自请求，所有者标识与显示名分别来自写入者和桶所有者。
  ent.meta.etag = etag;
  ent.meta.owner = owner.to_str();
  ent.meta.owner_display_name =
      obj.get_bucket()->get_owner()->get_display_name();
  bool is_versioned = obj.get_bucket()->versioned();
  // 版本桶的新条目同时标为版本和当前项，供普通列表判断。
  if (is_versioned)
    ent.flags =
        rgw_bucket_dir_entry::FLAG_VER | rgw_bucket_dir_entry::FLAG_CURRENT;
  ldpp_dout(dpp, 20) << __func__ << ": key=" << obj.get_key().get_oid()
                     << " etag: " << etag << dendl;
  // 仅在调用方提供额外数据时才写入目录项。
  if (user_data) ent.meta.user_data = *user_data;

  RGWBucketInfo& info = obj.get_bucket()->get_info();
  // 启用对象锁且配置了默认规则时才尝试补保留属性。
  if (info.obj_lock_enabled() && info.obj_lock.has_rule()) {
    auto iter = attrs.find(RGW_ATTR_OBJECT_RETENTION);
    // 请求已带保留策略就不再覆盖。
    if (iter == attrs.end()) {
      // 按本次目录项的修改时间计算保留截止时间。
      real_time lock_until_date =
          info.obj_lock.get_lock_until_date(ent.meta.mtime);
      string mode = info.obj_lock.get_mode();
      // 将桶规则的模式与截止时间编码为对象保留属性。
      RGWObjectRetention obj_retention(mode, lock_until_date);
      bufferlist retention_bl;
      obj_retention.encode(retention_bl);
      attrs[RGW_ATTR_OBJECT_RETENTION] = retention_bl;
    }
  }

  // 正文写入和目录属性写入分开执行，后者失败不会撤回前者。
  ret = obj.set_dir_entry_attrs(dpp, &ent, &attrs);

  // 版本桶即使写属性失败也会继续，下一次赋值会覆盖该错误。
  if (is_versioned) {
    // 切换链接使用原始时间参数，未采用上面补出的当前时间。
    ret = obj.mark_as_latest(dpp, set_mtime);
    if (ret != 0) {
      return ret;
    }
  }

  // 非版本桶返回元数据写入状态，版本桶返回更新最新版本的状态。
  return ret;
}

// 按桶名和上传标识移除上传记录，返回后端处理结果。
int DaosMultipartUpload::abort(const DoutPrefixProvider* dpp,
                               CephContext* cct, optional_yield y) {
  // Remove upload from bucket multipart index
  ldpp_dout(dpp, 20) << "DEBUG: abort" << dendl;
  return ds3_upload_remove(bucket->get_name().c_str(), get_upload_id().c_str(),
                           store->ds3);
}

// 用上传标识构造分段命名空间的元对象，供属性读取识别。
std::unique_ptr<rgw::sal::Object> DaosMultipartUpload::get_meta_obj() {
  return bucket->get_object(
      rgw_obj_key(get_upload_id(), string(), RGW_OBJ_NS_MULTIPART));
}

// 建立分段上传会话，此时还没有合成为普通对象。
int DaosMultipartUpload::init(const DoutPrefixProvider* dpp, optional_yield y,
                              ACLOwner& _owner,
                              rgw_placement_rule& dest_placement,
                              rgw::sal::Attrs& attrs) {
  ldpp_dout(dpp, 20) << "DEBUG: init" << dendl;
  int ret;
  std::string oid = mp_obj.get_key();

  // Create an initial entry in the bucket. The entry will be
  // updated when multipart upload is completed, for example,
  // size, etag etc.
  bufferlist bl;
  rgw_bucket_dir_entry ent;
  // 上传目录项记录目标键和会话成员中的发起人。
  ent.key.name = oid;
  ent.meta.owner = owner.get_id().to_str();
  // 以分段元数据类别和当前时间标识这次初始化。
  ent.meta.category = RGWObjCategory::MultiMeta;
  ent.meta.mtime = ceph::real_clock::now();

  multipart_upload_info upload_info;
  // 记录后续分段要沿用的放置规则与校验类型。
  upload_info.dest_placement = dest_placement;
  upload_info.cksum_type = cksum_type;

  // 顺序写入目录项、属性和上传配置，读取时可以只解析前两段。
  ent.encode(bl);
  encode(attrs, bl);
  encode(upload_info, bl);

  struct ds3_multipart_upload_info ui;
  // 固定前缀区别上传标识，目标对象名另存于键字段。
  std::strcpy(ui.upload_id, MULTIPART_UPLOAD_ID_PREFIX);
  std::strncpy(ui.key, oid.c_str(), sizeof(ui.key));
  // 描述符借用编码区，重试时仅更换上传标识。
  ui.encoded = bl.c_str();
  ui.encoded_length = bl.length();
  int prefix_length = strlen(ui.upload_id);

  // 每轮在固定前缀后生成随机串，预留末尾结束符。
  do {
    gen_rand_alphanumeric(store->ctx(), ui.upload_id + prefix_length,
                          sizeof(ui.upload_id) - 1 - prefix_length);
    // 让会话内的标识与本次提交给 DS3 的标识一致。
    mp_obj.init(oid, ui.upload_id);
    // 仅标识已存在时重新生成并重试，其他错误直接结束循环。
    ret = ds3_upload_init(&ui, bucket->get_name().c_str(), store->ds3);
  } while (ret == -EEXIST);

  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to create multipart upload dir ("
                      << bucket->get_name() << "/" << get_upload_id()
                      << "): ret=" << ret << dendl;
  }
  return ret;
}

// 按分段号游标取一页，成功后替换会话中的分段映射。
int DaosMultipartUpload::list_parts(const DoutPrefixProvider* dpp,
                                    CephContext* cct, int num_parts, int marker,
                                    int* next_marker, bool* truncated,
                                    bool assume_unsorted) {
  ldpp_dout(dpp, 20) << "DEBUG: list_parts" << dendl;
  // Init needed structures
  // 以请求条数为上限准备分段描述符和编码区。
  vector<struct ds3_multipart_part_info> multipart_part_infos(num_parts);
  uint32_t npart = multipart_part_infos.size();
  vector<vector<uint8_t>> values(npart, vector<uint8_t>(DS3_MAX_ENCODED_LEN));
  // 每个分段各自持有一块可写空间，长度以字节计。
  for (uint32_t i = 0; i < npart; i++) {
    multipart_part_infos[i].encoded = values[i].data();
    multipart_part_infos[i].encoded_length = values[i].size();
  }

  // 由后端更新数字游标和截断状态。
  uint32_t daos_marker = marker;
  int ret = ds3_upload_list_parts(
      bucket->get_name().c_str(), get_upload_id().c_str(), &npart,
      multipart_part_infos.data(), &daos_marker, truncated, store->ds3);

  // 查询失败保留原有映射，找不到记录时转换为上传不存在。
  if (ret != 0) {
    if (ret == -ENOENT) {
      ret = -ERR_NO_SUCH_UPLOAD;
    }
    return ret;
  }

  // 仅处理实际返回的分段，丢弃未使用的槽位。
  multipart_part_infos.resize(npart);
  values.resize(npart);
  // 清除上一页，后续 get_parts 只能取得最近一次成功列举的页。
  parts.clear();

  // 逐项按有效字节数解码分段信息，后附属性不在此读取。
  for (auto const& pi : multipart_part_infos) {
    bufferlist bl;
    bl.append(reinterpret_cast<char*>(pi.encoded), pi.encoded_length);

    std::unique_ptr<DaosMultipartPart> part =
        std::make_unique<DaosMultipartPart>();
    auto iter = bl.cbegin();
    decode(part->info, iter);
    // 以描述符的分段号为键保存，遍历映射时按号排序。
    parts[pi.part_num] = std::move(part);
  }

  // 调用者需要续页时才写出后端返回的标记。
  if (next_marker) {
    *next_marker = daos_marker;
  }
  return ret;
}

// Heavily copied from rgw_sal_rados.cc
// 分页校验上传清单，随后复制分段正文并提交最终对象信息。
int DaosMultipartUpload::complete(
    const DoutPrefixProvider* dpp, optional_yield y, CephContext* cct,
    map<int, string>& part_etags, list<rgw_obj_index_key>& remove_objs,
    uint64_t& accounted_size, bool& compressed, RGWCompressionInfo& cs_info,
    off_t& off, std::string& tag, ACLOwner& owner, uint64_t olh_epoch,
    rgw::sal::Object* target_obj,
    prefix_map_t& processed_prefixes) {
  ldpp_dout(dpp, 20) << "DEBUG: complete" << dendl;
  // 最终实体标签由各段标签的二进制摘要按顺序计算。
  char final_etag[CEPH_CRYPTO_MD5_DIGESTSIZE];
  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  bool truncated;
  int ret;

  ldpp_dout(dpp, 20) << "DaosMultipartUpload::complete(): enter" << dendl;
  // 总段数用于末页核对，已处理段数用于识别最后一段。
  int total_parts = 0;
  int handled_parts = 0;
  // 每页最多列一千段，首次从零标记开始。
  int max_parts = 1000;
  int marker = 0;
  // 最小分段长度按字节比较，末段例外。
  uint64_t min_part_size = cct->_conf->rgw_multipart_min_part_size;
  // 请求清单迭代器跨页推进，目标属性直接在调用方对象上修改。
  auto etags_iter = part_etags.begin();
  rgw::sal::Attrs& attrs = target_obj->get_attrs();

  // 每轮用上页返回的标记继续，后端报告未截断时结束。
  do {
    ldpp_dout(dpp, 20) << "DaosMultipartUpload::complete(): list_parts()"
                       << dendl;
    // 读取下一页会替换 parts，前页只留下累计值和校验状态。
    ret = list_parts(dpp, cct, max_parts, marker, &marker, &truncated);
    // 找不到上传时返回对应的网关错误，其他列举错误也会终止合并。
    if (ret == -ENOENT) {
      ret = -ERR_NO_SUCH_UPLOAD;
    }
    if (ret != 0) return ret;

    // 跨页累计实际段数，到末页才与请求总数核对。
    total_parts += parts.size();
    if (!truncated && total_parts != (int)part_etags.size()) {
      ldpp_dout(dpp, 0) << "NOTICE: total parts mismatch: have: " << total_parts
                        << " expected: " << part_etags.size() << dendl;
      ret = -ERR_INVALID_PART;
      return ret;
    }
    ldpp_dout(dpp, 20) << "DaosMultipartUpload::complete(): parts.size()="
                       << parts.size() << dendl;

    // 把有序的请求清单与当前页逐段配对，任一端耗尽就退出本轮。
    for (auto obj_iter = parts.begin();
         etags_iter != part_etags.end() && obj_iter != parts.end();
         ++etags_iter, ++obj_iter, ++handled_parts) {
      DaosMultipartPart* part =
          dynamic_cast<rgw::sal::DaosMultipartPart*>(obj_iter->second.get());
      // 此处取的是分段计费字节数，可能与存储长度不同。
      uint64_t part_size = part->get_size();
      ldpp_dout(dpp, 20) << "DaosMultipartUpload::complete(): part_size="
                         << part_size << dendl;
      // 除请求中的最后一段外，长度不足即拒绝合并。
      if (handled_parts < (int)part_etags.size() - 1 &&
          part_size < min_part_size) {
        ret = -ERR_TOO_SMALL;
        return ret;
      }

      char petag[CEPH_CRYPTO_MD5_DIGESTSIZE];
      // 分段号必须逐一对应，不能仅凭段数相同就通过。
      if (etags_iter->first != (int)obj_iter->first) {
        ldpp_dout(dpp, 0) << "NOTICE: parts num mismatch: next requested: "
                          << etags_iter->first
                          << " next uploaded: " << obj_iter->first << dendl;
        ret = -ERR_INVALID_PART;
        return ret;
      }
      // 先去掉请求标签外层引号，再与存储的标签比较。
      string part_etag = rgw_string_unquote(etags_iter->second);
      if (part_etag.compare(part->get_etag()) != 0) {
        ldpp_dout(dpp, 0) << "NOTICE: etag mismatch: part: "
                          << etags_iter->first
                          << " etag: " << etags_iter->second << dendl;
        ret = -ERR_INVALID_PART;
        return ret;
      }

      // 将十六进制标签还原成摘要字节后参与整体标签计算。
      hex_to_buf(part->get_etag().c_str(), petag, CEPH_CRYPTO_MD5_DIGESTSIZE);
      hash.Update((const unsigned char*)petag, sizeof(petag));
      ldpp_dout(dpp, 20) << "DaosMultipartUpload::complete(): calc etag "
                         << dendl;

      RGWUploadPartInfo& obj_part = part->info;
      // 构造分段命名空间中的源键，稍后加入待移除列表。
      string oid = mp_obj.get_part(obj_part.num);
      rgw_obj src_obj;
      src_obj.init_ns(bucket->get_key(), oid, RGW_OBJ_NS_MULTIPART);

      // 从压缩类型判断本段是否需要合并压缩块信息。
      bool part_compressed = (obj_part.cs_info.compression_type != "none");
      // 后续段须匹配压缩状态和类型，已有压缩器消息时还要比较消息。
      if ((handled_parts > 0) &&
          ((part_compressed != compressed) ||
           (cs_info.compression_type != obj_part.cs_info.compression_type) ||
           (cs_info.compressor_message.has_value() &&
           (cs_info.compressor_message != obj_part.cs_info.compressor_message)))) {
        ldpp_dout(dpp, 0)
            << "ERROR: compression type or compressor message was changed during multipart upload ("
            << cs_info.compression_type << ">>" << obj_part.cs_info.compression_type << "),"
            << cs_info.compressor_message << ">>" << obj_part.cs_info.compressor_message << ") "
            << dendl;
        ret = -ERR_INVALID_PART;
        return ret;
      }

      ldpp_dout(dpp, 20) << "DaosMultipartUpload::complete(): part compression"
                         << dendl;
      // 压缩段需把段内偏移换算为整个对象的字节偏移。
      if (part_compressed) {
        int64_t new_ofs;  // offset in compression data for new part
        // 已有压缩块时从上一块末尾接续，否则从零开始。
        if (cs_info.blocks.size() > 0)
          new_ofs = cs_info.blocks.back().new_ofs + cs_info.blocks.back().len;
        else
          new_ofs = 0;
        // 按原顺序追加本段各块，分别维护压缩前后的坐标。
        for (const auto& block : obj_part.cs_info.blocks) {
          compression_block cb;
          // 原始偏移加上先前各段的未压缩总长度。
          cb.old_ofs = block.old_ofs + cs_info.orig_size;
          cb.new_ofs = new_ofs;
          cb.len = block.len;
          cs_info.blocks.push_back(cb);
          // 用本块压缩后的长度推进下一块的写入位置。
          new_ofs = cb.new_ofs + cb.len;
        }
        // 首个压缩段提供整对象的压缩类型和可选消息。
        if (!compressed) {
          cs_info.compression_type = obj_part.cs_info.compression_type;
          if (obj_part.cs_info.compressor_message.has_value())
            cs_info.compressor_message = obj_part.cs_info.compressor_message;
	}
        // 累计原始大小，下一段据此转换偏移。
        cs_info.orig_size += obj_part.cs_info.orig_size;
        compressed = true;
      }

      // We may not need to do the following as remove_objs are those
      // don't show when listing a bucket. As we store in-progress uploaded
      // object's metadata in a separate index, they are not shown when
      // listing a bucket.
      rgw_obj_index_key remove_key;
      // 将分段键转换为索引键，只加入输出清单，此处不删除数据。
      src_obj.key.get_index_key(&remove_key);

      remove_objs.push_back(remove_key);

      // 存储字节数和计费字节数分别累加，不能相互替代。
      off += obj_part.size;
      accounted_size += obj_part.accounted_size;
      ldpp_dout(dpp, 20) << "DaosMultipartUpload::complete(): off=" << off
                         << ", accounted_size = " << accounted_size << dendl;
    }
  } while (truncated);
  // 所有页校验结束后才取得最终摘要。
  hash.Final((unsigned char*)final_etag);


  // 将摘要转为十六进制并追加连字符和请求段数。
  append_bl(etag_bl, CEPH_CRYPTO_MD5_DIGESTSIZE * 2 + 16, [&](auto iter) {
    auto start = iter;
    iter = buf_to_hex(final_etag, iter);
    iter = fmt::format_to(iter, "-{}", part_etags.size());
    ldpp_dout(dpp, 10) << "calculated etag: " << std::string_view{start, iter} << dendl;
    return iter;
  });
  // 将合成标签放入目标属性，供后续元数据写入。
  attrs[RGW_ATTR_ETAG] = etag_bl;

  // 仅压缩对象需要保存重排后的块映射。
  if (compressed) {
    // write compression attribute to full object
    bufferlist tmp;
    encode(cs_info, tmp);
    attrs[RGW_ATTR_COMPRESSION] = tmp;
  }

  // Different from rgw_sal_rados.cc starts here
  // Read the object's multipart info
  bufferlist bl;
  uint64_t size = DS3_MAX_ENCODED_LEN;
  struct ds3_multipart_upload_info ui = {
      .encoded = bl.append_hole(size).c_str(), .encoded_length = size};
  // 按桶名和上传标识重读初始记录，以它为最终目录项的基础。
  ret = ds3_upload_get_info(&ui, bucket->get_name().c_str(),
                            get_upload_id().c_str(), store->ds3);
  ldpp_dout(dpp, 20) << "DEBUG: ds3_upload_get_info entry="
                     << bucket->get_name() << "/" << get_upload_id() << dendl;
  // 会话可能在列举后消失，读取失败时不再创建目标。
  if (ret != 0) {
    if (ret == -ENOENT) {
      ret = -ERR_NO_SUCH_UPLOAD;
    }
    return ret;
  }

  rgw_bucket_dir_entry ent;
  auto iter = bl.cbegin();
  // 只解出原目录项，最终属性使用目标对象的属性集。
  ent.decode(iter);

  // Update entry data and name
  // 用最终对象键和跨页累计的两种长度替换初始化信息。
  target_obj->get_key().get_index_key(&ent.key);
  ent.meta.size = off;
  ent.meta.accounted_size = accounted_size;
  ldpp_dout(dpp, 20) << "DaosMultipartUpload::complete(): obj size="
                     << ent.meta.size
                     << " obj accounted size=" << ent.meta.accounted_size
                     << dendl;
  // 切换为普通对象类别，修改时间取合并时刻。
  ent.meta.category = RGWObjCategory::Main;
  ent.meta.mtime = ceph::real_clock::now();
  bool is_versioned = target_obj->get_bucket()->versioned();
  // 版本桶先在新记录中设置当前版本标志。
  if (is_versioned)
    ent.flags =
        rgw_bucket_dir_entry::FLAG_VER | rgw_bucket_dir_entry::FLAG_CURRENT;
  // 目录标签另取 etag，本函数中未见从上面的 etag_bl 向它赋值。
  ent.meta.etag = etag;

  // Open object
  DaosObject* obj = static_cast<DaosObject*>(target_obj);
  // 先创建最终对象，失败时保留上传记录。
  ret = obj->create(dpp);
  if (ret != 0) {
    return ret;
  }

  // Copy data from parts to object
  // 复制从目标偏移零开始，独立于上面累计的总长度。
  uint64_t write_off = 0;
  // 这里只遍历最后保留的一页，跨页校验过的早先分段不会在此重新列出。
  for (auto const& [part_num, part] : get_parts()) {
    ds3_part_t* ds3p;
    // 以非创建模式打开已有分段，失败不会回滚前面已复制的数据。
    ret = ds3_part_open(get_bucket_name().c_str(), get_upload_id().c_str(),
                        part_num, false, &ds3p, store->ds3);
    if (ret != 0) {
      return ret;
    }

    // Reserve buffers and read
    // 读取缓冲区按分段计费长度预留，从段首开始读取。
    uint64_t size = part->get_size();
    bufferlist bl;
    ret = ds3_part_read(bl.append_hole(size).c_str(), 0, &size, ds3p,
                        store->ds3, nullptr);
    // 读取失败先关闭本段句柄，再返回读取错误。
    if (ret != 0) {
      ds3_part_close(ds3p);
      return ret;
    }

    ldpp_dout(dpp, 20) << "DaosMultipartUpload::complete(): part " << part_num
                       << " size is " << size << dendl;

    // write to obj
    // 这里未检查正文写入结果，失败后仍会继续关闭分段并推进偏移。
    obj->write(dpp, std::move(bl), write_off);
    ds3_part_close(ds3p);
    // 下一段按计费长度定位，没有使用读操作回填的实际长度。
    write_off += part->get_size();
  }

  // Set attributes
  // 提交合成目录项和属性，返回值未在后续操作前检查。
  ret = obj->set_dir_entry_attrs(dpp, &ent, &attrs);

  // 版本桶继续切换最新链接，切换报错则不移除上传记录。
  if (is_versioned) {
    ret = obj->mark_as_latest(dpp, ent.meta.mtime);
    if (ret != 0) {
      return ret;
    }
  }

  // Remove upload from bucket multipart index
  // 移除会话的结果成为最终返回值，先前的属性写入错误可能被覆盖。
  ret = ds3_upload_remove(get_bucket_name().c_str(), get_upload_id().c_str(),
                          store->ds3);
  return ret;
}

// 孤立分段清理明确返回不支持，未消费待移除清单。
int DaosMultipartUpload::cleanup_orphaned_parts(const DoutPrefixProvider *dpp,
    CephContext *cct, optional_yield y,
    const rgw_obj& obj,
    std::list<rgw_obj_index_key>& remove_objs,
    prefix_map_t& processed_prefixes)
{
  return -ENOTSUP;
}

// 按需返回上传属性和借自会话的放置规则。
int DaosMultipartUpload::get_info(const DoutPrefixProvider* dpp,
                                  optional_yield y, rgw_placement_rule** rule,
                                  rgw::sal::Attrs* attrs) {
  ldpp_dout(dpp, 20) << "DaosMultipartUpload::get_info(): enter" << dendl;
  // 两项输出都不需要时跳过后端查询。
  if (!rule && !attrs) {
    return 0;
  }

  // 只有调用者索取规则时才检查缓存。
  if (rule) {
    if (!placement.empty()) {
      *rule = &placement;
      // 规则已缓存且不需要属性时可直接返回。
      if (!attrs) {
        // Don't need attrs, done
        return 0;
      }
    } else {
      // 未命中缓存先置空，稍后据此判断是否还需解码规则。
      *rule = nullptr;
    }
  }

  // Read the multipart upload dirent from index
  bufferlist bl;
  uint64_t size = DS3_MAX_ENCODED_LEN;
  struct ds3_multipart_upload_info ui = {
      .encoded = bl.append_hole(size).c_str(), .encoded_length = size};
  // 从上传记录读取编码区，找不到时报告上传不存在。
  int ret = ds3_upload_get_info(&ui, bucket->get_name().c_str(),
                                get_upload_id().c_str(), store->ds3);

  if (ret != 0) {
    if (ret == -ENOENT) {
      ret = -ERR_NO_SUCH_UPLOAD;
    }
    return ret;
  }

  multipart_upload_info upload_info;
  rgw_bucket_dir_entry ent;
  Attrs decoded_attrs;
  auto iter = bl.cbegin();
  // 按初始化时的顺序越过目录项并取出属性。
  ent.decode(iter);
  decode(decoded_attrs, iter);
  ldpp_dout(dpp, 20) << "DEBUG: decoded_attrs=" << attrs << dendl;

  // 需要属性就先交付副本，避免返回局部对象的引用。
  if (attrs) {
    *attrs = decoded_attrs;
    // 没有请求规则或已有缓存时不再解码尾部配置。
    if (!rule || *rule != nullptr) {
      // placement was cached; don't actually read
      return 0;
    }
  }

  // Now decode the placement rule
  // 解码剩余的上传配置，同时刷新校验类型和规则缓存。
  decode(upload_info, iter);
  cksum_type = upload_info.cksum_type;
  placement = upload_info.dest_placement;
  // 返回成员地址，其有效期受上传会话限制。
  *rule = &placement;

  return 0;
}

// 为指定分段号创建写入器，后续写入仍属于本次上传。
std::unique_ptr<Writer> DaosMultipartUpload::get_writer(
    const DoutPrefixProvider* dpp, optional_yield y,
    rgw::sal::Object* obj, const ACLOwner& owner,
    const rgw_placement_rule* ptail_placement_rule, uint64_t part_num,
    const std::string& part_num_str) {
  ldpp_dout(dpp, 20) << "DaosMultipartUpload::get_writer(): enter part="
                     << part_num << " head_obj=" << _head_obj << dendl;
  return std::make_unique<DaosMultipartWriter>(
      dpp, y, this, obj, store, owner, ptail_placement_rule,
      part_num, part_num_str);
}

// 写入器销毁时关闭已打开的分段，不负责中止整个上传。
DaosMultipartWriter::~DaosMultipartWriter() {
  if (is_open()) ds3_part_close(ds3p);
}

// 在指定上传下以创建模式打开待写分段。
int DaosMultipartWriter::prepare(optional_yield y) {
  ldpp_dout(dpp, 20) << "DaosMultipartWriter::prepare(): enter part="
                     << part_num_str << dendl;
  // 此处仍通过会话指针取桶名，普通分段 PUT 的局部上传对象在准备前已离开作用域。
  int ret = ds3_part_open(get_bucket_name().c_str(), upload_id.c_str(),
                          part_num, true, &ds3p, store->ds3);
  // 找不到所属上传时转换成网关可识别的错误。
  if (ret == -ENOENT) {
    ret = -ERR_NO_SUCH_UPLOAD;
  }
  return ret;
}

// 桶名来自关联会话，写入器不另存桶副本。
const std::string& DaosMultipartWriter::get_bucket_name() {
  return static_cast<DaosMultipartUpload*>(upload)->get_bucket_name();
}

// 将数据块写到当前分段内的字节偏移。
int DaosMultipartWriter::process(bufferlist&& data, uint64_t offset) {
  ldpp_dout(dpp, 20) << "DaosMultipartWriter::process(): enter part="
                     << part_num_str << " offset=" << offset << dendl;
  // 空块直接结束本次处理，分段记录由完成阶段写入。
  if (data.length() == 0) {
    return 0;
  }

  uint64_t size = data.length();
  // 通过准备阶段取得的分段句柄写正文。
  int ret =
      ds3_part_write(data.c_str(), offset, &size, ds3p, store->ds3, nullptr);
  // 仅成功时累计后端回填的字节数。
  if (ret == 0) {
    // XXX: Combine multiple streams into one as motr does
    actual_part_size += size;
  } else {
    ldpp_dout(dpp, 0) << "ERROR: failed to write into part ("
                      << get_bucket_name() << ", " << upload_id << ", "
                      << part_num << "): ret=" << ret << dendl;
  }
  return ret;
}

// 此处仅提交单段元数据，校验和与上下文形参和头文件声明不一致。
int DaosMultipartWriter::complete(
    size_t accounted_size, const std::string& etag, ceph::real_time* mtime,
    ceph::real_time set_mtime, std::map<std::string, bufferlist>& attrs,
    ceph::real_time delete_at, const char* if_match, const char* if_nomatch,
    const std::string* user_data, rgw_zone_set* zones_trace, bool* canceled,
    const req_context& rctx, uint32_t flags) {
  ldpp_dout(dpp, 20) << "DaosMultipartWriter::complete(): enter part="
                     << part_num_str << dendl;

  // Add an entry into part index
  bufferlist bl;
  RGWUploadPartInfo info;
  // 保存分段号和标签，供完成上传时逐段核对。
  info.num = part_num;
  info.etag = etag;
  // 分开记录实际写入长度和上层计费长度。
  info.size = actual_part_size;
  info.accounted_size = accounted_size;
  // 修改时间取此刻，未采用传入的指定时间。
  info.modified = real_clock::now();

  bool compressed;
  // 从本段属性解析压缩信息，供合并时检查各段是否一致。
  int ret = rgw_compression_info_from_attrset(attrs, compressed, info.cs_info);
  ldpp_dout(dpp, 20) << "DaosMultipartWriter::complete(): compression ret="
                     << ret << dendl;
  // 解析失败就停止，不为已写正文提交分段记录。
  if (ret != 0) {
    ldpp_dout(dpp, 1) << "cannot get compression info" << dendl;
    return ret;
  }
  // 先写可供列分段直接读取的信息，再附完整属性。
  encode(info, bl);
  encode(attrs, bl);
  ldpp_dout(dpp, 20) << "DaosMultipartWriter::complete(): entry size"
                     << bl.length() << dendl;

  // 描述符绑定分段号并借用编码缓冲区。
  struct ds3_multipart_part_info part_info = {.part_num = part_num,
                                              .encoded = bl.c_str(),
                                              .encoded_length = bl.length()};

  // 将本段信息提交到已打开的句柄，不会在这里合并其他段。
  ret = ds3_part_set_info(&part_info, ds3p, store->ds3, nullptr);

  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to set part info (" << get_bucket_name()
                      << ", " << upload_id << ", " << part_num
                      << "): ret=" << ret << dendl;
    // 此处比较正的 ENOENT，与打开分段时检查的负值不同。
    if (ret == ENOENT) {
      ret = -ERR_NO_SUCH_UPLOAD;
    }
  }

  return ret;
}

// 不能从角色参数构造可用的 DAOS 角色，返回空指针。
std::unique_ptr<RGWRole> DaosStore::get_role(
    std::string name, std::string tenant, rgw_account_id account_id, std::string path,
    std::string trust_policy, std::string description, std::string max_session_duration_str,
    std::multimap<std::string, std::string> tags) {
  RGWRole* p = nullptr;
  return std::unique_ptr<RGWRole>(p);
}

// 即便已有角色资料，也没有对应的角色包装。
std::unique_ptr<RGWRole> DaosStore::get_role(const RGWRoleInfo& info) {
  RGWRole* p = nullptr;
  return std::unique_ptr<RGWRole>(p);
}

// 按角色标识查询没有访问后端，结果为空。
std::unique_ptr<RGWRole> DaosStore::get_role(std::string id) {
  RGWRole* p = nullptr;
  return std::unique_ptr<RGWRole>(p);
}

// 不填充角色列表或续页信息。
int DaosStore::list_roles(const DoutPrefixProvider *dpp,
                          optional_yield y,
                          const std::string& tenant,
                          const std::string& path_prefix,
                          const std::string& marker,
                          uint32_t max_items,
                          RoleList& listing) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 身份提供方资料未写入，独占条件和版本均未检查。
int DaosStore::store_oidc_provider(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   const RGWOIDCProviderInfo& info,
                                   bool exclusive,
                                   RGWObjVersionTracker* objv_tracker) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 查询不会恢复身份提供方资料或版本。
int DaosStore::load_oidc_provider(const DoutPrefixProvider* dpp,
                                  optional_yield y,
                                  std::string_view tenant,
                                  std::string_view url,
                                  RGWOIDCProviderInfo& info,
                                  RGWObjVersionTracker* objv_tracker)
{
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 未按租户和地址移除身份提供方。
int DaosStore::delete_oidc_provider(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view tenant,
                                    std::string_view url) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 列举不会向输出数组追加提供方。
int DaosStore::get_oidc_providers(const DoutPrefixProvider* dpp,
                                  optional_yield y,
                                  std::string_view tenant,
                                  std::vector<RGWOIDCProviderInfo>& providers) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 将目标键和可选上传标识绑定到当前桶，构造本地会话。
std::unique_ptr<MultipartUpload> DaosBucket::get_multipart_upload(
    const std::string& oid, std::optional<std::string> upload_id,
    ACLOwner owner, ceph::real_time mtime) {
  return std::make_unique<DaosMultipartUpload>(store, this, oid, upload_id,
                                               owner, mtime);
}

// 追加写入器不可用，返回空指针且不回填已有大小。
std::unique_ptr<Writer> DaosStore::get_append_writer(
    const DoutPrefixProvider* dpp, optional_yield y,
    rgw::sal::Object* obj, const ACLOwner& owner,
    const rgw_placement_rule* ptail_placement_rule,
    const std::string& unique_tag, uint64_t position,
    uint64_t* cur_accounted_size) {
  DAOS_NOT_IMPLEMENTED_LOG(dpp);
  return nullptr;
}

// 普通对象写入从这里取得写入器，创建对象延迟到准备阶段。
std::unique_ptr<Writer> DaosStore::get_atomic_writer(
    const DoutPrefixProvider* dpp, optional_yield y,
    rgw::sal::Object* obj, const ACLOwner& owner,
    const rgw_placement_rule* ptail_placement_rule, uint64_t olh_epoch,
    const std::string& unique_tag) {
  ldpp_dout(dpp, 20) << "get_atomic_writer" << dendl;
  return std::make_unique<DaosAtomicWriter>(dpp, y, obj, this,
                                            owner, ptail_placement_rule,
                                            olh_epoch, unique_tag);
}

// 依赖当前区域参数按放置规则选择压缩类型。
const std::string& DaosStore::get_compression_type(
    const rgw_placement_rule& rule) {
  return zone.zone_params->get_compression_type(rule);
}

// 将放置规则有效性检查委托给区域参数。
bool DaosStore::valid_placement(const rgw_placement_rule& rule) {
  return zone.zone_params->valid_placement(rule);
}

// 按标识构造用户包装，资料由加载接口另行读取。
std::unique_ptr<User> DaosStore::get_user(const rgw_user& u) {
  ldout(cctx, 20) << "DEBUG: bucket's user:  " << u.to_str() << dendl;
  return std::make_unique<DaosUser>(this, u);
}

// 通过访问键查找用户并交付资料副本。
int DaosStore::get_user_by_access_key(const DoutPrefixProvider* dpp,
                                      const std::string& key, optional_yield y,
                                      std::unique_ptr<User>* user) {
  // Initialize ds3_user_info
  bufferlist bl;
  // 按编码上限预留字节空间，供查询直接写入。
  uint64_t size = DS3_MAX_ENCODED_LEN;
  struct ds3_user_info user_info = {.encoded = bl.append_hole(size).c_str(),
                                    .encoded_length = size};

  // 使用访问键索引，查找失败不修改输出指针。
  int ret = ds3_user_get_by_key(key.c_str(), &user_info, ds3, nullptr);

  if (ret != 0) {
    ldpp_dout(dpp, 0) << "Error: ds3_user_get_by_key failed, key=" << key
                      << " ret=" << ret << dendl;
    return ret;
  }

  // Decode
  DaosUserInfo duinfo;
  bufferlist& blr = bl;
  auto iter = blr.cbegin();
  // 解码完整记录，但构造用户时只传资料，不传属性和读版本。
  duinfo.decode(iter);

  User* u = new DaosUser(this, duinfo.info);
  if (!u) {
    return -ENOMEM;
  }

  // 接管新用户并替换调用者原有的输出对象。
  user->reset(u);
  return 0;
}

// 按邮箱索引取回用户资料。
int DaosStore::get_user_by_email(const DoutPrefixProvider* dpp,
                                 const std::string& email, optional_yield y,
                                 std::unique_ptr<User>* user) {
  // Initialize ds3_user_info
  bufferlist bl;
  // 为整条用户记录分配接收空间。
  uint64_t size = DS3_MAX_ENCODED_LEN;
  struct ds3_user_info user_info = {.encoded = bl.append_hole(size).c_str(),
                                    .encoded_length = size};

  // 查找失败直接返回后端状态，不构造用户。
  int ret = ds3_user_get_by_email(email.c_str(), &user_info, ds3, nullptr);

  if (ret != 0) {
    ldpp_dout(dpp, 0) << "Error: ds3_user_get_by_email failed, email=" << email
                      << " ret=" << ret << dendl;
    return ret;
  }

  // Decode
  DaosUserInfo duinfo;
  bufferlist& blr = bl;
  auto iter = blr.cbegin();
  // 返回的包装仅使用解码后的用户资料，未装载读版本。
  duinfo.decode(iter);

  User* u = new DaosUser(this, duinfo.info);
  if (!u) {
    return -ENOMEM;
  }

  // 完成构造后再移交用户所有权。
  user->reset(u);
  return 0;
}

// Swift 子用户查询未填充结果，零返回值不代表找到用户。
int DaosStore::get_user_by_swift(const DoutPrefixProvider* dpp,
                                 const std::string& user_str, optional_yield y,
                                 std::unique_ptr<User>* user) {
  /* Swift keys and subusers are not supported for now */
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 这里只绑定键，访问 DS3 前还需要有效的所属桶。
std::unique_ptr<Object> DaosStore::get_object(const rgw_obj_key& k) {
  return std::make_unique<DaosObject>(this, k);
}

inline std::ostream& operator<<(std::ostream& out, const rgw_user* u) {
  std::string s;
  if (u != nullptr)
    u->to_str(s);
  else
    s = "(nullptr)";
  return out << s;
}

// 复用传入的桶信息构造包装，不读取后端属性。
std::unique_ptr<Bucket> DaosStore::get_bucket(User* u, const RGWBucketInfo& i) {
  /* Don't need to fetch the bucket info, use the provided one */
  return std::make_unique<DaosBucket>(this, i, u);
}

// 按桶键先设置输出对象，再请求加载完整记录。
int DaosStore::load_bucket(const DoutPrefixProvider* dpp, User* u,
                           const rgw_bucket& b, std::unique_ptr<Bucket>* bucket,
                           optional_yield y) {
  ldpp_dout(dpp, 20) << "DEBUG: get_bucket1: User: " << u << dendl;

  *bucket = std::make_unique<DaosBucket>(this, b, u);
  // 加载失败时输出仍可能非空，调用方须检查返回码。
  return (*bucket)->load_bucket(dpp, y);
}

// 本驱动固定把当前区域视作元数据主区。
bool DaosStore::is_meta_master() { return true; }

// 此处不根据输入序号生成区域唯一标识。
std::string DaosStore::zone_unique_id(uint64_t unique_num) { return ""; }

// 事务标识固定为空，不能用于区分请求。
std::string DaosStore::zone_unique_trans_id(const uint64_t unique_num) {
  return "";
}

// 不填充集群容量统计。
int DaosStore::cluster_stat(RGWClusterStat& stats) {
  return DAOS_NOT_IMPLEMENTED_LOG(nullptr);
}

// 生命周期管理器不可用，调用者得到空指针。
std::unique_ptr<Lifecycle> DaosStore::get_lifecycle(void) {
  DAOS_NOT_IMPLEMENTED_LOG(nullptr);
  return 0;
}

// 不为指定对象创建恢复任务。
std::unique_ptr<Restore> DaosStore::get_restore(const int n_objs,
				const std::vector<std::string_view>& obj_names) {
  DAOS_NOT_IMPLEMENTED_LOG(nullptr);
  return 0;
}

// 没有扫描过期对象，返回假。
bool DaosStore::process_expired_objects(const DoutPrefixProvider *dpp,
	       				optional_yield y) {
  DAOS_NOT_IMPLEMENTED_LOG(nullptr);
  return 0;
}

// 将单个事件包装成事件列表，构造通知接口。
std::unique_ptr<Notification> DaosStore::get_notification(
    rgw::sal::Object* obj, rgw::sal::Object* src_obj, struct req_state* s,
    rgw::notify::EventType event_type, const std::string* object_name) {
  rgw::notify::EventTypeList event_types = {event_type};
  return std::make_unique<DaosNotification>(obj, src_obj, event_types);
}

// 多事件入口也只绑定源对象、目标对象与事件列表。
std::unique_ptr<Notification> DaosStore::get_notification(
    const DoutPrefixProvider* dpp,
    Object* obj,
    Object* src_obj,
    const rgw::notify::EventTypeList& event_types,
    rgw::sal::Bucket* _bucket,
    std::string& _user_id,
    std::string& _user_tenant,
    std::string& _req_id,
    optional_yield y) {
  ldpp_dout(dpp, 20) << "get_notification" << dendl;
  return std::make_unique<DaosNotification>(obj, src_obj, event_types);
}

// 用量批次没有在此写入后端。
int DaosStore::log_usage(const DoutPrefixProvider* dpp,
                         map<rgw_user_bucket, RGWUsageBatch>& usage_info) {
  DAOS_NOT_IMPLEMENTED_LOG(dpp);
  return 0;
}

// 操作记录未持久化到指定对象。
int DaosStore::log_op(const DoutPrefixProvider* dpp, string& oid,
                      bufferlist& bl) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 不向服务映射注册守护进程信息。
int DaosStore::register_to_service_map(const DoutPrefixProvider* dpp,
                                       const string& daemon_type,
                                       const map<string, string>& meta) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 配额输出保留调用前的值。
void DaosStore::get_quota(RGWQuota& quota) {
  // XXX: Not handled for the first pass
  return;
}

// 各级限速配置均由调用方保留原值。
void DaosStore::get_ratelimit(RGWRateLimitInfo& bucket_ratelimit,
                              RGWRateLimitInfo& user_ratelimit,
                              RGWRateLimitInfo& account_ratelimit,
                              RGWRateLimitInfo& anon_ratelimit) {
  return;
}

// 此入口不批量改变桶的启用状态。
int DaosStore::set_buckets_enabled(const DoutPrefixProvider* dpp,
                                   std::vector<rgw_bucket>& buckets,
                                   bool enabled) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 未创建区域或桶的同步策略处理器。
int DaosStore::get_sync_policy_handler(const DoutPrefixProvider* dpp,
                                       std::optional<rgw_zone_id> zone,
                                       std::optional<rgw_bucket> bucket,
                                       RGWBucketSyncPolicyHandlerRef* phandler,
                                       optional_yield y) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 无可用的源区域数据同步管理器。
RGWDataSyncStatusManager* DaosStore::get_data_sync_manager(
    const rgw_zone_id& source_zone) {
  DAOS_NOT_IMPLEMENTED_LOG(nullptr);
  return 0;
}

// 全局用量查询不填充结果或更新分页状态。
int DaosStore::read_all_usage(
    const DoutPrefixProvider* dpp, uint64_t start_epoch, uint64_t end_epoch,
    uint32_t max_entries, bool* is_truncated, RGWUsageIter& usage_iter,
    map<rgw_user_bucket, rgw_usage_log_entry>& usage) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 全局用量裁剪不删除指定时间段的记录。
int DaosStore::trim_all_usage(const DoutPrefixProvider* dpp,
                              uint64_t start_epoch, uint64_t end_epoch) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 配置查询未向缓冲区写入键值。
int DaosStore::get_config_key_val(string name, bufferlist* bl) {
  return DAOS_NOT_IMPLEMENTED_LOG(nullptr);
}

// 元数据遍历没有分配迭代句柄。
int DaosStore::meta_list_keys_init(const DoutPrefixProvider* dpp,
                                   const string& section, const string& marker,
                                   void** phandle) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 不推进元数据游标，也不填充下一页键名。
int DaosStore::meta_list_keys_next(const DoutPrefixProvider* dpp, void* handle,
                                   int max, list<string>& keys,
                                   bool* truncated) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 遍历结束时没有后端资源要释放。
void DaosStore::meta_list_keys_complete(void* handle) { return; }

// 固定返回空标记，不能据此续读。
std::string DaosStore::meta_get_marker(void* handle) { return ""; }

// 元数据删除入口没有向 DS3 提交删除请求。
int DaosStore::meta_remove(const DoutPrefixProvider* dpp, string& metadata_key,
                           optional_yield y) {
  return DAOS_NOT_IMPLEMENTED_LOG(dpp);
}

// 集群标识查询只返回空字符串。
std::string DaosStore::get_cluster_id(const DoutPrefixProvider* dpp,
                                      optional_yield y) {
  DAOS_NOT_IMPLEMENTED_LOG(dpp);
  return "";
}

}  // namespace rgw::sal

extern "C" {

// 为驱动选择入口分配 DAOS 实例，池连接另由初始化阶段建立。
void* newDaosStore(CephContext* cct) {
  return new rgw::sal::DaosStore(cct);
}
}
