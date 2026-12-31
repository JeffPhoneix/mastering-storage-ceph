// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <cerrno>
#include <cstdlib>
#include <string>
#include <shared_mutex>

#include <unistd.h>

#include <boost/algorithm/string.hpp>

#include <fmt/core.h>

#include "common/async/blocked_completion.h"
#include "neorados/cls/fifo.h"

#include "common/ceph_time.h"
#include "common/Clock.h"
#include "common/errno.h"
#include "common/async/blocked_completion.h"

#include "librados/AioCompletionImpl.h"
#include "rgw_asio_thread.h"

#include "cls/rgw/cls_rgw_client.h"

#include "rgw_acl.h"
#include "rgw_aio_throttle.h"
#include "rgw_bucket.h"
#include "rgw_bucket_logging.h"
#include "rgw_crypt.h"
#include "rgw_bl_rados.h"
#include "rgw_lc.h"
#include "rgw_lc_tier.h"
#include "rgw_lc_tier.h"
#include "rgw_mdlog.h"
#include "rgw_multi.h"
#include "rgw_obj_types.h"
#include "rgw_oidc_provider.h"
#include "rgw_rados.h"
#include "rgw_rest_bucket.h"
#include "rgw_rest_config.h"
#include "rgw_rest_conn.h"
#include "rgw_rest_log.h"
#include "rgw_rest_metadata.h"
#include "rgw_rest_dedup.h"
#include "rgw_rest_ratelimit.h"
#include "rgw_rest_realm.h"
#include "rgw_rest_user.h"
#include "rgw_sal.h"
#include "rgw_sal_rados.h"
#ifdef WITH_RADOSGW_LANCEDB
#include "rgw_rest_vector_bucket.h"
#include "rgw_s3vector.h"
#include "rgw_s3vector_background.h"
#endif
#include "rgw_service.h"
#include "rgw_tools.h"
#include "rgw_tracer.h"
#include "rgw_zone.h"
#include "rgw_restore.h"
#include "rgw_multipart_meta_filter.h"
#include "yield_completion.h"

#include "services/svc_bilog_rados.h"
#include "services/svc_bi_rados.h"
#include "services/svc_cls.h"
#include "services/svc_config_key.h"
#include "services/svc_mdlog.h"
#include "services/svc_quota.h"
#include "services/svc_sys_obj.h"
#include "services/svc_sys_obj_cache.h"
#include "services/svc_tier_rados.h"
#include "services/svc_user.h"
#include "services/svc_zone.h"
#include "services/svc_zone_utils.h"

#include "account.h"
#include "buckets.h"
#include "group.h"
#include "groups.h"
#include "oidc.h"
#include "rgw_pubsub.h"
#include "role.h"
#include "roles.h"
#include "topic.h"
#include "topics.h"
#include "users.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 以独立命名空间区分上传中的元对象和用户可列举的成品。
static string mp_ns = RGW_OBJ_NS_MULTIPART;

namespace rgw::sal {

// default number of entries to list with each bucket listing call
// (use marker to bridge between calls)
// 绕过垃圾回收删桶时每页最多取一千条索引记录。
static constexpr size_t listing_max_entries = 1000;
// 租户主题表和桶通知表共用前缀，桶表再插入专用分隔段。
const std::string pubsub_oid_prefix = "pubsub.";
const std::string pubsub_bucket_oid_infix  = ".bucket.";

// 收割绕过垃圾回收时积累的异步删除请求。
static int drain_aio(std::list<librados::AioCompletion*>& handles)
{
  int ret = 0;
  // 按入队顺序取走句柄，即使其中一次删除失败也要等完本批。
  while (!handles.empty()) {
    librados::AioCompletion* handle = handles.front();
    handles.pop_front();
    // 等完成后才能取操作结果，先提交的请求未必先完成。
    handle->wait_for_complete();
    int r = handle->get_return_value();
    // 读出结果后释放本地引用，后面只保留错误码。
    handle->release();
    // 后续成功不会清掉错误，多个失败以遍历中最后一个为准。
    if (r < 0) {
      ret = r;
    }
  }
  return ret;
}

// return the {user}.buckets or {account}.buckets object
// 定位所有者的普通桶目录，目录项以桶为粒度。
static rgw_raw_obj get_owner_buckets_obj(RGWSI_User* svc_user,
                                         RGWSI_Zone* svc_zone,
                                         const rgw_owner& owner)
{
  // 借用两项服务，按所有者实际类型选择寻址规则。
  struct visitor {
    // 用户服务按用户标识定位桶目录。
    RGWSI_User* svc_user;
    // 区域服务提供账户目录所在的池配置。
    RGWSI_Zone* svc_zone;

    // 用户目录由用户服务根据完整用户标识定位。
    rgw_raw_obj operator()(const rgw_user& user) {
      return svc_user->get_buckets_obj(user);
    }
    // 账户目录按区域配置和账户标识定位，不依赖某个成员用户。
    rgw_raw_obj operator()(const rgw_account_id& id) {
      const RGWZoneParams& zone = svc_zone->get_zone_params();
      return rgwrados::account::get_buckets_obj(zone, id);
    }
  };
  // 直接按所有者变体分派，不需要先把账户转为用户。
  return std::visit(visitor{svc_user, svc_zone}, owner);
}

// 单独定位向量桶目录，避免与同名普通桶混列。
static rgw_raw_obj get_owner_vector_buckets_obj(RGWSI_User* svc_user,
                                         RGWSI_Zone* svc_zone,
                                         const rgw_owner& owner)
{
  // 访问器只在本次分派中使用服务指针。
  struct visitor {
    // 用户分支通过此服务定位用户的向量桶集合。
    RGWSI_User* svc_user;
    // 账户分支从这里取得本区域配置。
    RGWSI_Zone* svc_zone;

    // 用户分支选用向量桶专属对象。
    rgw_raw_obj operator()(const rgw_user& user) {
      return svc_user->get_vector_buckets_obj(user);
    }
    // 账户分支从当前区域取得目录所在的池配置。
    rgw_raw_obj operator()(const rgw_account_id& id) {
      const RGWZoneParams& zone = svc_zone->get_zone_params();
      return rgwrados::account::get_vector_buckets_obj(zone, id);
    }
  };
  // 保持调用方给出的所有者类型，避免把两个目录空间混用。
  return std::visit(visitor{svc_user, svc_zone}, owner);
}

// 按所有者翻页列桶，可选地补查本页各桶的统计值。
int RadosStore::list_buckets(const DoutPrefixProvider* dpp,
                             const rgw_owner& owner, const std::string& tenant,
                             const std::string& marker, const std::string& end_marker,
                             uint64_t max, bool need_stats,
                             BucketList& listing, optional_yield y)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  // 先选目录对象，此处没有访问桶内对象索引。
  const rgw_raw_obj& obj = get_owner_buckets_obj(svc()->user, svc()->zone, owner);

  // 起止标记与条数限制目录扫描，租户用于补全结果中的桶键。
  int ret = rgwrados::buckets::list(dpp, y, rados, obj, tenant,
                                    marker, end_marker, max, listing);
  // 底层已将目录缺失视作空页，其余读取错误阻止继续补查统计。
  if (ret < 0) {
    return ret;
  }

  // 只需要桶名的请求可以省去逐桶查询。
  if (need_stats) {
    ret = ctl()->bucket->read_buckets_stats(listing.buckets, y, dpp);
    // 列出后桶可能已被删除，缺失统计不使整页失败。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not get stats for buckets" << dendl;
      return ret;
    }
  }
  return 0;
}

// 先建立桶实例，再维护所有者目录并复核并发删除。
int RadosBucket::create(const DoutPrefixProvider* dpp,
                        const CreateParams& params,
                        optional_yield y)
{
  // 保留桶名和租户，用创建参数提供的标记与实例号构造候选键。
  rgw_bucket key = get_key();
  key.marker = params.marker;
  key.bucket_id = params.bucket_id;

  // 由底层按放置和索引布局建桶，回填入口版本与实际桶信息。
  int ret = store->getRados()->create_bucket(
      dpp, y, key, params.owner, params.zonegroup_id,
      params.placement_rule, params.zone_placement, params.attrs,
      params.obj_lock_enabled, params.swift_ver_location,
      params.quota, params.creation_time, params.index_type,
      params.index_shards, &bucket_version, info);

  bool existed = false;
  // 同名入口可能来自并发创建，先记住它并非本次新建。
  if (ret == -EEXIST) {
    existed = true;
    /* bucket already existed, might have raced with another bucket creation,
     * or might be partial bucket creation that never completed. Read existing
     * bucket info, verify that the reported bucket owner is the current user.
     * If all is ok then update the user's list of buckets.  Otherwise inform
     * client about a name conflict.
     */
    // 既有桶属于别人时不能替对方补挂目录。
    if (info.owner != params.owner) {
      return -ERR_BUCKET_EXISTS;
    }
    // prevent re-creation with different index type or shard count
    // 只核对调用者明确指定的索引类型和分片数。
    if ((params.index_type && *params.index_type !=
         info.layout.current_index.layout.type) ||
        (params.index_shards && *params.index_shards !=
         info.layout.current_index.layout.normal.num_shards)) {
      return -ERR_BUCKET_EXISTS;
    }
    ret = 0;
  // 其余创建错误直接上送，不尝试关联所有者目录。
  } else if (ret != 0) {
    return ret;
  }

  // 普通桶创建已处理入口，这一步只要求挂入所有者目录。
  ret = link(dpp, params.owner, y, false);
  // 仅为新建且非重名的失败尝试撤销关联。
  if (ret && !existed && ret != -EEXIST) {
    /* if it exists (or previously existed), don't remove it! */
    // 返回值被解绑结果覆盖，解绑成功时原关联错误不再上送。
    ret = unlink(dpp, params.owner, y);
    // 补偿也失败时只能记录警告并返回解绑错误。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "WARNING: failed to unlink bucket: ret=" << ret
		       << dendl;
    }
  // 目录冲突转换成网关的桶名冲突错误。
  } else if (ret == -EEXIST) {
    ret = -ERR_BUCKET_EXISTS;
  // 只有关联成功才复查入口，避免在挂接失败时误判并发删除。
  } else if (ret == 0) {
    /* this is to handle the following race condition:
     * a concurrent DELETE bucket request deletes the bucket entry point and
     * unlinks it (if the bucket pre-exists) before it's linked in this
     * bucket creation request. */

    // 已有桶即使补挂成功也先保留重名结果。
    if (existed) {
      ret = -ERR_BUCKET_EXISTS;
    }

    RGWBucketEntryPoint ep;
    RGWObjVersionTracker objv_tracker;
    // 再读入口，检查并发删除是否先于本次挂接完成。
    int r = store->ctl()->bucket->read_bucket_entrypoint_info(info.bucket,
                                                            &ep,
                                                            y,
                                                            dpp,
                                                            RGWBucketCtl::Bucket::GetParams()
                                                            .set_objv_tracker(&objv_tracker));
    // 只有明确缺失才按并发删除收尾，其他读取错误未赋给返回值。
    if (r == -ENOENT) {
      ret = 0;

      ldpp_dout(dpp, 5) << "WARNING: the bucket entry point has been deleted by a concurrent DELETE bucket request."
                        << " Unlinking the bucket." << dendl;
      // 清掉刚挂上的孤立目录项，失败只记日志。
      r = unlink(dpp, params.owner, y);
      if (r < 0) {
        ldpp_dout(dpp, 0) << "WARNING: failed to unlink bucket: ret=" << r << dendl;
      }
    }
  }

  return ret;
}

// 按用户标识一并读取扩展属性和版本，供后续条件写使用。
int RadosUser::read_attrs(const DoutPrefixProvider* dpp, optional_yield y)
{
  return store->ctl()->user->get_attrs_by_uid(dpp, get_id(), &attrs, y, &objv_tracker);
}

// 在当前用户属性快照上合并并持久化改动。
int RadosUser::merge_and_store_attrs(const DoutPrefixProvider* dpp, Attrs& new_attrs, optional_yield y)
{
  // 同名键由新值覆盖，未提供的键仍保留。
  for(auto& it : new_attrs) {
	  attrs[it.first] = it.second;
  }
  // 允许更新既有用户，失败时内存中的合并仍在。
  return store_user(dpp, y, false);
}

// 按时间窗口分页读取该用户所有桶的用量，迭代器交给下一页复用。
int RadosUser::read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch,
			       uint32_t max_entries, bool* is_truncated,
			       RGWUsageIter& usage_iter,
			       map<rgw_user_bucket, rgw_usage_log_entry>& usage)
{
  std::string bucket_name;
  return store->getRados()->read_usage(dpp, get_id(), bucket_name, start_epoch,
				       end_epoch, max_entries, is_truncated,
				       usage_iter, usage);
}

// 空桶名让清理范围覆盖该用户在指定时间段的所有桶。
int RadosUser::trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y)
{
  std::string bucket_name;

  return store->getRados()->trim_usage(dpp, get_id(), bucket_name, start_epoch, end_epoch, y);
}

// 将用户信息、属性和读取版本装入同一用户句柄。
int RadosUser::load_user(const DoutPrefixProvider* dpp, optional_yield y)
{
    return store->ctl()->user->get_info_by_uid(dpp, info.user_id, &info, y, RGWUserCtl::GetParams().set_objv_tracker(&objv_tracker).set_attrs(&attrs));
}

// 保存用户时传入版本和属性，排他模式限制为新建，旧信息可选。
int RadosUser::store_user(const DoutPrefixProvider* dpp, optional_yield y, bool exclusive, RGWUserInfo* old_info)
{
    return store->ctl()->user->store_info(dpp, info, y,
					  RGWUserCtl::PutParams().set_objv_tracker(&objv_tracker)
					  .set_exclusive(exclusive)
					  .set_attrs(&attrs)
					  .set_old_info(old_info));
}

// 携带已读版本移除用户，交由控制层校验并发修改。
int RadosUser::remove_user(const DoutPrefixProvider* dpp, optional_yield y)
{
    return store->ctl()->user->remove_info(dpp, info, y,
					  RGWUserCtl::RemoveParams().set_objv_tracker(&objv_tracker));
}

// 核实设备归属后再校验动态口令，只有成功才写出验证标志。
int RadosUser::verify_mfa(const std::string& mfa_str, bool* verified,
			  const DoutPrefixProvider* dpp, optional_yield y)
{
  vector<string> params;
  // 请求必须同时提供以空格分隔的设备序列号与口令。
  get_str_vec(mfa_str, " ", params);

  if (params.size() != 2) {
    ldpp_dout(dpp, 5) << "NOTICE: invalid mfa string provided: " << mfa_str << dendl;
    return -EINVAL;
  }

  string& serial = params[0];
  string& pin = params[1];

  // 未登记到当前用户的设备直接拒绝。
  auto i = info.mfa_ids.find(serial);
  if (i == info.mfa_ids.end()) {
    ldpp_dout(dpp, 5) << "NOTICE: user does not have mfa device with serial=" << serial << dendl;
    return -EACCES;
  }

  // 将用户、设备和口令交给对象类验证，负值统一映射为拒绝访问。
  int ret = store->svc()->cls->mfa.check_mfa(dpp, info.user_id, serial, pin, y);
  if (ret < 0) {
    ldpp_dout(dpp, 20) << "NOTICE: failed to check MFA, serial=" << serial << dendl;
    return -EACCES;
  }

  *verified = true;

  return 0;
}

// 按用户记录中的组标识顺序读取组详情。
int RadosUser::list_groups(const DoutPrefixProvider* dpp, optional_yield y,
                           std::string_view marker, uint32_t max_items,
                           GroupList& listing)
{
  RGWSI_SysObj& sysobj = *store->svc()->sysobj;
  const RGWZoneParams& zone = store->svc()->zone->get_zone_params();

  const auto& ids = info.group_ids;
  // 标记指向尚未返回的首个组，恢复时需要包含它。
  for (auto id = ids.lower_bound(marker); id != ids.end(); ++id) {
    // 满页就留下当前标识，不消耗下一页的位置。
    if (listing.groups.size() >= max_items) {
      listing.next_marker = *id;
      return 0;
    }

    RGWGroupInfo info;
    Attrs attrs_ignored;
    ceph::real_time mtime_ignored;
    RGWObjVersionTracker objv_ignored;
    // 只收集组信息，属性和版本不用于本次枚举。
    int r = rgwrados::group::read(dpp, y, sysobj, zone, *id, info,
                                  attrs_ignored, mtime_ignored, objv_ignored);
    // 组可能已删除，跳过悬空引用，其他读错中止分页。
    if (r == -ENOENT) {
      continue;
    }
    // 其他读取错误不能解释为成员已被移除。
    if (r < 0) {
      return r;
    }
    listing.groups.push_back(std::move(info));
  }

  // 遍历到底后清空标记，表示没有下一页。
  listing.next_marker.clear();
  return 0;
}

// 释放桶句柄本身不会触发持久化桶删除。
RadosBucket::~RadosBucket() {}

// 按区域组决定是否清空本地对象，再删除桶及外围关联。
int RadosBucket::remove(const DoutPrefixProvider* dpp,
			bool delete_children,
			optional_yield y)
{
  int ret;

  // Refresh info
  // 重新加载桶，取得删除所用的归属、布局和配置。
  ret = load_bucket(dpp, y);
  // 加载失败时无法判断本区域组是否应清理索引。
  if (ret < 0) {
    return ret;
  }

  ListParams params;
  // 删除须覆盖历史版本，允许跨分片无序列举。
  params.list_versions = true;
  params.allow_unordered = true;

  // 仅在桶所属区域组遍历其索引。
  const bool own_bucket = store->get_zone()->get_zonegroup().get_id() == info.zonegroup;

  ListResults results;
  results.is_truncated = own_bucket; // if we don't have the index, we're done

  // 每轮丢弃旧页，沿上次列举更新的标记继续。
  while (results.is_truncated) {
    results.objs.clear();

    ret = list(dpp, params, 1000, results, y);
    // 不能完整列举时停止，避免把读错当作桶已空。
    if (ret < 0) {
      return ret;
    }

    // 未获准递归删除时，任一版本都足以判定非空。
    if (!results.objs.empty() && !delete_children) {
      ldpp_dout(dpp, -1) << "ERROR: could not remove non-empty bucket " << info.bucket.name <<
	dendl;
      return -ENOTEMPTY;
    }

    // 对本页每个版本分别构造删除键，保留实例号。
    for (const auto& obj : results.objs) {
      rgw_obj_key key(obj.key);
      /* xxx dang */
      // 按索引给出的版本键删除，并发删除导致的缺失可以忽略。
      ret = rgw_remove_object(dpp, store, this, key, y);
      if (ret < 0 && ret != -ENOENT) {
	return ret;
      }
    }
  }

  // 有本地索引时还要中止未完成的分段上传。
  if (own_bucket) {
    ret = abort_multiparts(dpp, store->ctx(), y);
    // 中止上传失败会保留桶，已经删除的对象不恢复。
    if (ret < 0) {
      return ret;
    }
  }

  // remove lifecycle config, if any (XXX note could be made generic)
  // 尽力移除生命周期任务，桶即将删除，无需重写属性。
  if (get_attrs().count(RGW_ATTR_LC)) {
    constexpr bool update_attrs = false; // don't update xattrs, we're deleting
    (void) store->getRados()->get_lc()->remove_bucket_config(
      dpp, y, this, update_attrs);
  }

  // remove bucket-topic mapping
  // 从桶属性恢复通知配置，以便移除主题到桶的反向引用。
  auto iter = get_attrs().find(RGW_ATTR_BUCKET_NOTIFICATION);
  if (iter != get_attrs().end()) {
    rgw_pubsub_bucket_topics bucket_topics;
    try {
      const auto& bl = iter->second;
      auto biter = bl.cbegin();
      bucket_topics.decode(biter);
    // 解码异常只记录，桶删除流程仍继续。
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 1) << "ERROR: failed to decode bucket topics for bucket: "
                        << get_name() << dendl;
    }
    // 仅对已取得的主题解除映射，失败不阻断主删除。
    if (!bucket_topics.topics.empty()) {
      ret = store->remove_bucket_mapping_from_topics(
          bucket_topics, rgw_make_bucket_entry_name(get_tenant(), get_name()),
          y, dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 1)
            << "ERROR: unable to remove notifications from bucket "
            << get_name() << ". ret=" << ret << dendl;
      }
    }
  }

  librados::Rados& rados = *store->getRados()->get_rados_handle();
  // 本地索引仍可访问时尽力将统计同步给所有者。
  if (own_bucket) {
    ret = store->ctl()->bucket->sync_owner_stats(dpp, rados, info.owner, info, y, nullptr);
    if (ret < 0) {
      ldout(store->ctx(), 1) << "WARNING: failed sync user stats before bucket delete. ret=" <<  ret << dendl;
    }
  }

  RGWObjVersionTracker ot;

  // if we deleted children above we will force delete, as any that
  // remain is detritus from a prior bug
  // 禁止递归删除时要求底层再次检查是否为空。
  ret = store->getRados()->delete_bucket(info, get_attrs(), ot, y, dpp, !delete_children);
  // 删除桶失败立即返回，保留后续关联供重试。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: could not remove bucket " <<
      info.bucket.name << dendl;
    return ret;
  }

  // if bucket has notification definitions associated with it
  // they should be removed (note that any pending notifications on the bucket are still going to be sent)
  const RGWPubSub ps(store, info.bucket.tenant, *store->svc()->site);
  const RGWPubSub::Bucket ps_bucket(ps, this);
  // 清理通知配置时容忍已不存在的记录。
  const auto ps_ret = ps_bucket.remove_notifications(dpp, y);
  if (ps_ret < 0 && ps_ret != -ENOENT) {
    ldpp_dout(dpp, -1) << "ERROR: unable to remove notifications from bucket. ret=" << ps_ret << dendl;
  }

  // 日志清理出错仍会继续解绑，最终状态由解绑结果决定。
  if (ret = rgw::bucketlogging::bucket_deletion_cleanup(dpp, store, this, y); ret < 0) {
    ldpp_dout(dpp, 1) << "WARNING: could not cleanup bucket logging configuration and pending objects, ret = " << ret << dendl;
  }

  // 桶入口已删除，只需摘掉所有者目录中的桶。
  ret = store->ctl()->bucket->unlink_bucket(rados, info.owner,
                                            info.bucket, y, dpp, false);
  // 此时桶删除已经完成，目录解绑失败仍会返回错误。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: unable to remove user bucket information" << dendl;
  }

  return ret;
}

// 直接提交尾对象与头对象删除，最后仍走常规删桶流程。
int RadosBucket::remove_bypass_gc(int concurrent_max, bool
				  keep_index_consistent,
				  optional_yield y, const
				  DoutPrefixProvider *dpp)
{
  int ret;
  map<RGWObjCategory, RGWStorageStats> stats;
  map<string, bool> common_prefixes;
  RGWObjectCtx obj_ctx(store);
  CephContext *cct = store->ctx();

  string bucket_ver, master_ver;

  // 先确认实例，再针对当前索引代次读取所有分片的统计。
  ret = load_bucket(dpp, y);
  if (ret < 0)
    return ret;

  const auto& index = info.get_current_index();
  ret = read_stats(dpp, y, index, RGW_NO_SHARD, &bucket_ver, &master_ver, stats, NULL);
  // 即使已经加载桶，当前索引统计不可读也会中止快速删除。
  if (ret < 0)
    return ret;

  // 先终止上传，避免只按成品清单遍历而遗留上传分段。
  ret = abort_multiparts(dpp, cct, y);
  if (ret < 0) {
    return ret;
  }

  rgw::sal::Bucket::ListParams params;
  rgw::sal::Bucket::ListResults results;

  // 无序扫描所有版本，逐个还原底层对象位置。
  params.list_versions = true;
  params.allow_unordered = true;

  // 句柄列表跨对象累积，直到批次排空才释放相应引用。
  std::list<librados::AioCompletion*> handles;

  // 预算在遍历清单时扣减，不等于精确的在途请求数。
  int max_aio = concurrent_max;
  results.is_truncated = true;

  // 以上一页的截断状态决定是否继续，未排空的句柄跨页保存。
  while (results.is_truncated) {
    // 翻页失败直接返回，列表析构不会等待或释放上一页留下的裸指针句柄。
    ret = list(dpp, params, listing_max_entries, results, y);
    if (ret < 0)
      return ret;

    std::vector<rgw_bucket_dir_entry>::iterator it = results.objs.begin();
    // 每个索引条目都要结合桶键还原版本对象。
    for (; it != results.objs.end(); ++it) {
      RGWObjState *astate = NULL;
      RGWObjManifest *amanifest = nullptr;
      rgw_obj obj{get_key(), it->key};

      // 不跟随逻辑头，按当前索引项取得指定版本状态和清单。
      ret = store->getRados()->get_obj_state(dpp, &obj_ctx, get_info(),
					     obj, &astate, &amanifest,
					     false, y);
      // 并发删除留下的失效条目可跳过。
      if (ret == -ENOENT) {
        ldpp_dout(dpp, 1) << "WARNING: cannot find obj state for obj " << obj << dendl;
        continue;
      }
      // 除缺失外的状态读取错误直接退出，不经过末尾的统一等待。
      if (ret < 0) {
        ldpp_dout(dpp, -1) << "ERROR: get obj state returned with error " << ret << dendl;
        return ret;
      }

      // 有清单才进入这里的尾部和头部异步删除路径。
      if (amanifest) {
        RGWObjManifest& manifest = *amanifest;
        RGWObjManifest::obj_iterator miter = manifest.obj_begin(dpp);
        const rgw_obj head_obj = manifest.get_obj();
        rgw_raw_obj raw_head_obj;
        // 将头对象转换成物理位置，以便从尾部遍历中排除。
        store->get_raw_obj(manifest.get_head_placement_rule(), head_obj, &raw_head_obj);

        // tag for cls_refcount
        // 优先用尾部标签解除引用，旧对象缺少该标签时退回对象标签。
        const std::string tag = (astate->tail_tag.length() > 0
                               ? astate->tail_tag.to_str()
                               : astate->obj_tag.to_str());
        // 每访问一个清单位置就消耗预算，即便它随后被跳过。
        for (; miter != manifest.obj_end(dpp) && max_aio--; ++miter) {
          if (!max_aio) {
            // 先等已提交的批次，失败时不再提交当前位置。
            ret = drain_aio(handles);
            if (ret < 0) {
              ldpp_dout(dpp, -1) << "ERROR: could not drain handles as aio completion returned with " << ret << dendl;
              return ret;
            }
            max_aio = concurrent_max;
          }

          rgw_raw_obj last_obj = miter.get_location().get_raw_obj(store->getRados());
          // 头对象另有索引处理，不能当尾对象重复删除。
          if (last_obj == raw_head_obj) {
            // have the head obj deleted at the end
            continue;
          }

          // 按标签解除尾对象引用，共享条带仍有其他引用时可以保留。
          ret = store->getRados()->delete_tail_obj_aio(dpp, last_obj, tag, handles);
          // 底层提交失败会释放本次句柄，已入队的其他请求未在此排空。
          if (ret < 0) {
            ldpp_dout(dpp, -1) << "ERROR: delete obj aio failed with " << ret << dendl;
            return ret;
          }
        } // for all shadow objs

        // 要求维护索引时先准备删除，再提交头删除并登记句柄，随后删索引，无需等头删除完成。
        ret = store->getRados()->delete_obj_aio(dpp, head_obj, get_info(), astate,
                                                handles, keep_index_consistent, y);
        // 若索引删除出错，头删除可能已经入队，此处不会再统一等待。
        if (ret < 0) {
          ldpp_dout(dpp, -1) << "ERROR: delete obj aio failed with " << ret << dendl;
          return ret;
        }
      }

      // 对象边界若预算用尽也要排空并重置。
      if (!max_aio) {
        ret = drain_aio(handles);
        if (ret < 0) {
          ldpp_dout(dpp, -1) << "ERROR: could not drain handles as aio completion returned with " << ret << dendl;
          return ret;
        }
        max_aio = concurrent_max;
      }
      // 丢弃本次遍历缓存的对象状态，避免后续沿用删除前的视图。
      obj_ctx.invalidate(obj);
    } // for all RGW objects in results
  } // while is_truncated

  // 所有页提交完毕后收割不足一批的请求。
  ret = drain_aio(handles);
  // 批内有删除失败时不继续删桶和同步统计。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: could not drain handles as aio completion returned with " << ret << dendl;
    return ret;
  }

  // 统计同步的返回值未保存，下面检查的仍是排空结果。
  sync_owner_stats(dpp, y, nullptr);
  if (ret < 0) {
     ldpp_dout(dpp, 1) << "WARNING: failed sync user stats before bucket delete. ret=" <<  ret << dendl;
  }

  RGWObjVersionTracker objv_tracker;

  // this function can only be run if caller wanted children to be
  // deleted, so we can ignore the check for children as any that
  // remain are detritus from a prior bug
  // 允许递归清掉剩余条目，再执行常规桶元数据清理。
  ret = remove(dpp, true, y);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: could not remove bucket " << this << dendl;
    return ret;
  }

  return ret;
}

// 释放向量桶句柄不会清理其后端索引。
RadosVectorBucket::~RadosVectorBucket() = default;

// 通过向量桶控制器解绑，调用者决定是否同步修改入口。
int RadosVectorBucket::unlink(const DoutPrefixProvider* dpp, const rgw_owner& owner, optional_yield y, bool update_entrypoint)
{
  ldpp_dout(dpp, 20) << "s3vector --- RadosVectorBucket::unlink called" << dendl;
  librados::Rados& rados = *store->getRados()->get_rados_handle();
  return store->ctl()->vector_bucket->unlink_bucket(rados, owner, info.bucket,
                                             y, dpp, update_entrypoint);
}

// 启用 LanceDB 时先检查向量索引，只有递归删除才清理这些索引，后端缺失可继续。
int RadosVectorBucket::remove(const DoutPrefixProvider* dpp,
			bool delete_children,
			optional_yield y)
{
  ldpp_dout(dpp, 20) << "s3vector --- RadosVectorBucket::remove called" << dendl;

#ifdef WITH_RADOSGW_LANCEDB
  {
    // the namespace of the vector bucket takes the place of the tenant in its key
    rgw::s3vector::bucket_namespace_t ns;
    if (const auto* account_id = std::get_if<rgw_account_id>(&info.owner); account_id) {
      // the tenant of the vector bucket is the one of the account that owns it
      RGWAccountInfo account;
      Attrs account_attrs;
      RGWObjVersionTracker account_objv;
      if (const int r = store->load_account_by_id(dpp, y, *account_id, account,
                                                  account_attrs, account_objv); r < 0) {
        ldpp_dout(dpp, 1) << "ERROR: failed to load account " << *account_id <<
          " of s3vector bucket " << info.bucket << ". error: " << r << dendl;
        return r;
      }
      ns.account = *account_id;
      ns.tenant = account.tenant;
    } else {
      ns.tenant = info.bucket.tenant;
    }
    // the indexes hold the data of a vector bucket, like the objects of an ordinary
    // one: they are removed only when the caller asks for it, and prevent the removal
    // of the vector bucket otherwise
    const int r = rgw::s3vector::remove_indexes(dpp, store, ns,
                                                info.bucket.name, delete_children, y);
    if (r == -ENOENT) {
      // the backend of the vector bucket does not exist. this happens when the bucket
      // was created, but its backend was never initialized. the metadata should still
      // be removed, so that the bucket does not stay around forever
      ldpp_dout(dpp, 5) << "WARNING: s3vector bucket " << info.bucket <<
        " has no backend. removing its metadata" << dendl;
    } else if (r < 0) {
      return r;
    }
    // the data of the vector bucket is gone, and so should be its cached session
    rgw::s3vector::notify_session_delete(dpp, ns, info.bucket.name);
  }
#endif

  // Once no vector indexes remain, remove internal objects and uploads before
  // dropping the bucket index. A separate S3 backing bucket is left intact.
  // This is being indicated by the fact the vector bucket is indexless
  // 无索引向量桶使用独立的 S3 支撑桶，跳过这里的内部对象和上传清理。
  if (!info.is_indexless()) {
    ListParams params;
    params.list_versions = true;
    params.allow_unordered = true;
    ListResults results;
    // 逐页清空对象，直到返回页不再截断。
    do {
      results.objs.clear();
      int r = list(dpp, params, 1000, results, y);
      if (r < 0) {
        return r;
      }
      // 即使后端向量索引已经移除，桶中仍可能有底层对象版本。
      for (const auto& obj : results.objs) {
        rgw_obj_key key(obj.key);
        // 并发删除造成的缺失可忽略，其他错误阻止删除桶元数据。
        r = rgw_remove_object(dpp, store, this, key, y);
        if (r < 0 && r != -ENOENT) {
          return r;
        }
      }
    } while (results.is_truncated);
    // 清理未完成的上传，失败时仍保留桶。
    int r = abort_multiparts(dpp, store->ctx(), y);
    if (r < 0) {
      return r;
    }
  }

  RGWObjVersionTracker ot;

  // 先删向量桶元数据，成功后再解除所有者关联。
  int ret = store->getRados()->delete_vector_bucket(info, ot, y, dpp);
  // 元数据删除未成功时不能先从所有者目录摘掉桶。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: could not remove s3vector bucket " <<
      info.bucket.name << dendl;
    return ret;
  }

  librados::Rados& rados = *store->getRados()->get_rados_handle();
  // 解绑时不再更新已经删除的入口。
  ret = store->ctl()->vector_bucket->unlink_bucket(rados, info.owner,
                                            info.bucket, y, dpp, false);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: unable to remove user s3vector bucket information" << dendl;
  }

  return ret;
}

// 从桶名解析当前实例，或按明确的实例号直接加载。
int RadosBucket::load_bucket(const DoutPrefixProvider* dpp, optional_yield y)
{
  int ret;

  RGWObjVersionTracker ep_ot;
  // 缺少实例号时要经入口寻址，同时取得入口版本。
  if (info.bucket.bucket_id.empty()) {
    ret = store->ctl()->bucket->read_bucket_info(info.bucket, &info, y, dpp,
				      RGWBucketCtl::BucketInstance::GetParams()
				      .set_mtime(&mtime)
				      .set_attrs(&attrs),
				      &ep_ot);
  } else {
    // 指定实例时直接读取其属性和修改时间，不填入口版本跟踪器。
    ret  = store->ctl()->bucket->read_bucket_instance_info(info.bucket, &info, y, dpp,
				      RGWBucketCtl::BucketInstance::GetParams()
				      .set_mtime(&mtime)
				      .set_attrs(&attrs));
  }
  // 实例读取失败不发布入口版本。
  if (ret != 0) {
    return ret;
  }

  // 保存的是入口读取版本，直接读实例时这里取到默认值。
  bucket_version = ep_ot.read_version;

  return ret;
}

// 使用向量桶专属控制器加载实例和扩展属性。
int RadosVectorBucket::load_bucket(const DoutPrefixProvider* dpp, optional_yield y)
{
  ldpp_dout(dpp, 20) << "s3vector --- RadosVectorBucket::load_bucket called" << dendl;
  int ret;

  RGWObjVersionTracker ep_ot;
  // 仅有桶名时先解析入口并收集其版本。
  if (info.bucket.bucket_id.empty()) {
    ret = store->ctl()->vector_bucket->read_bucket_info(info.bucket, &info, y, dpp,
				      RGWBucketCtl::BucketInstance::GetParams()
				      .set_mtime(&mtime)
				      .set_attrs(&attrs),
				      &ep_ot);
  } else {
    // 已知实例号就绕开入口，直接取指定实例快照。
    ret  = store->ctl()->vector_bucket->read_bucket_instance_info(info.bucket, &info, y, dpp,
				      RGWBucketCtl::BucketInstance::GetParams()
				      .set_mtime(&mtime)
				      .set_attrs(&attrs));
  }
  // 只有成功解析向量桶实例后才更新句柄中的入口版本。
  if (ret != 0) {
    return ret;
  }

  // 成功后复制入口版本，直接读取实例的路径未设置该版本。
  bucket_version = ep_ot.read_version;

  return ret;
}

// 创建向量桶并将其挂入向量桶目录。
int RadosVectorBucket::create(const DoutPrefixProvider* dpp,
                        const CreateParams& params,
                        optional_yield y)
{
  ldpp_dout(dpp, 20) << "s3vector --- RadosVectorBucket::create called" << dendl;
  // 用请求指定的实例号和标记补全桶键。
  rgw_bucket key = get_key();
  key.marker = params.marker;
  key.bucket_id = params.bucket_id;

  // 将放置规则、配额和索引布局交给向量桶后端。
  int ret = store->getRados()->create_vector_bucket(
      dpp, y, key, params.owner, params.zonegroup_id, params.zone_placement,
      params.placement_rule, params.attrs,
      params.quota, params.creation_time, params.index_type,
      params.index_shards, &bucket_version, info);

  bool existed = false;
  // 已存在时保留原实例，检查是否允许补齐关联。
  if (ret == -EEXIST) {
    existed = true;
    /* bucket already existed, might have raced with another bucket creation,
     * or might be partial bucket creation that never completed. Read existing
     * bucket info, verify that the reported bucket owner is the current user.
     * If all is ok then update the user's list of buckets.  Otherwise inform
     * client about a name conflict.
     */
    // 跨所有者的同名桶不能复用。
    if (info.owner != params.owner) {
      return -ERR_BUCKET_EXISTS;
    }
    // prevent re-creation with different index type or shard count
    // 显式请求的布局与已有布局不符时拒绝补挂。
    if ((params.index_type && *params.index_type !=
         info.layout.current_index.layout.type) ||
        (params.index_shards && *params.index_shards !=
         info.layout.current_index.layout.normal.num_shards)) {
      return -ERR_BUCKET_EXISTS;
    }
    ret = 0;
  // 非重名的创建错误阻止向量桶目录写入。
  } else if (ret != 0) {
    return ret;
  }

  // 向量桶关联时同时要求更新入口。
  ret = link(dpp, params.owner, y, true);
  // 仅对本轮新建且没有目录冲突的桶尝试解绑，结果覆盖原错误。
  if (ret && !existed && ret != -EEXIST) {
    /* if it exists (or previously existed), don't remove it! */
    ret = unlink(dpp, params.owner, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "WARNING: failed to unlink bucket: ret=" << ret
		       << dendl;
    }
  // 已存在的目录关联按桶名冲突返回。
  } else if (ret == -EEXIST) {
    ret = -ERR_BUCKET_EXISTS;
  } else if (ret == 0) {
    /* this is to handle the following race condition:
     * a concurrent DELETE bucket request deletes the bucket entry point and
     * unlinks it (if the bucket pre-exists) before it's linked in this
     * bucket creation request. */

    // 即使挂接成功，复用旧实例仍先按重名处理。
    if (existed) {
      ret = -ERR_BUCKET_EXISTS;
    }

    RGWBucketEntryPoint ep;
    RGWObjVersionTracker objv_tracker;
    // 复查向量桶入口是否在挂接期间已被删除。
    int r = store->ctl()->vector_bucket->read_bucket_entrypoint_info(info.bucket,
                                                            &ep,
                                                            y,
                                                            dpp,
                                                            RGWBucketCtl::Bucket::GetParams()
                                                            .set_objv_tracker(&objv_tracker));
    // 入口缺失时取消冲突结果，并尝试移除孤立目录项。
    if (r == -ENOENT) {
      ret = 0;

      ldpp_dout(dpp, 5) << "WARNING: the bucket entry point has been deleted by a concurrent DELETE bucket request."
                        << " Unlinking the bucket." << dendl;
      // 解绑错误仅记录，不覆盖并发删除分支的成功状态。
      r = unlink(dpp, params.owner, y);
      if (r < 0) {
        ldpp_dout(dpp, 0) << "WARNING: failed to unlink bucket: ret=" << r << dendl;
      }
    }
  }

  return ret;
}

// 构造向量桶入口并把关联结果的版本按需交还调用者。
int RadosVectorBucket::link(const DoutPrefixProvider* dpp, const rgw_owner& new_owner, optional_yield y, bool update_entrypoint, RGWObjVersionTracker* objv) {
  ldpp_dout(dpp, 20) << "s3vector --- RadosVectorBucket::link called" << dendl;
  RGWBucketEntryPoint ep;
  // 入口记录实际实例、新所有者和原创建时间，标记为已关联。
  ep.bucket = info.bucket;
  ep.owner = new_owner;
  ep.creation_time = get_creation_time();
  ep.linked = true;
  Attrs ep_attrs;
  rgw_ep_info ep_data{ep, ep_attrs};

  librados::Rados& rados = *store->getRados()->get_rados_handle();
  // 由向量桶控制器决定是否按参数写入口并维护目录。
  int r = store->ctl()->vector_bucket->link_bucket(rados, new_owner, info.bucket,
					    get_creation_time(), y, dpp, update_entrypoint,
					    &ep_data);
  if (r < 0)
    return r;

  // 仅在关联成功且请求版本时复制入口版本跟踪器。
  if (objv)
    *objv = ep_data.ep_objv;

  return r;
}

// 按给定索引代次和分片读取分类统计，并按需返回版本及同步进度。
int RadosBucket::read_stats(const DoutPrefixProvider *dpp, optional_yield y,
			    const bucket_index_layout_generation& idx_layout,
			    int shard_id, std::string* bucket_ver, std::string* master_ver,
			    std::map<RGWObjCategory, RGWStorageStats>& stats,
			    std::string* max_marker, bool* syncstopped)
{
  return store->getRados()->get_bucket_stats(dpp, y, info, idx_layout, shard_id, bucket_ver, master_ver, stats, max_marker, syncstopped);
}

// 把分片统计请求和引用计数回调交给后端，结果由回调接收。
int RadosBucket::read_stats_async(const DoutPrefixProvider *dpp,
				  const bucket_index_layout_generation& idx_layout,
				  int shard_id, boost::intrusive_ptr<ReadStatsCB> ctx)
{
  // 汇总器在锁内累计分片结果，待响应计数归零才回调，部分提交后报错会禁用后续回调。
  return store->getRados()->get_bucket_stats_async(dpp, get_info(), idx_layout, shard_id, ctx);
}

// 将桶的统计汇入对应所有者目录，可选地回填桶条目。
int RadosBucket::sync_owner_stats(const DoutPrefixProvider *dpp, optional_yield y,
                                  RGWBucketEnt* ent)
{
  librados::Rados& rados = *store->getRados()->get_rados_handle();
  // This shared method handles both S3 and vector buckets.
  // 普通桶与向量桶各自维护所有者统计。
  auto* ctl = info.is_vector() ? store->ctl()->vector_bucket : store->ctl()->bucket;
  // 无索引向量桶没有可汇总的分片，直接成功。
  if (info.is_vector() && info.is_indexless()) {
    return 0;
  }
  return ctl->sync_owner_stats(dpp, rados, info.owner, info, y, ent);
}

// 将对象数量和当前桶布局交给后端判断分片是否合适。
int RadosBucket::check_bucket_shards(const DoutPrefixProvider* dpp,
                                     uint64_t num_objs, optional_yield y)
{
  return store->getRados()->check_bucket_shards(info, num_objs, dpp, y);
}

// 将桶实例挂入新所有者目录，可选择同时改写桶入口。
int RadosBucket::link(const DoutPrefixProvider* dpp, const rgw_owner& new_owner,
                      optional_yield y, bool update_entrypoint, RGWObjVersionTracker* objv)
{
  RGWBucketEntryPoint ep;
  // 用实际实例和创建时间构造已关联的入口记录。
  ep.bucket = info.bucket;
  ep.owner = new_owner;
  ep.creation_time = get_creation_time();
  ep.linked = true;
  Attrs ep_attrs;
  rgw_ep_info ep_data{ep, ep_attrs};

  librados::Rados& rados = *store->getRados()->get_rados_handle();
  // 控制器接收入口及属性，失败时不向调用者交付版本。
  int r = store->ctl()->bucket->link_bucket(rados, new_owner, info.bucket,
					    get_creation_time(), y, dpp, update_entrypoint,
					    &ep_data);
  if (r < 0)
    return r;

  // 仅按需拷贝关联操作得到的版本跟踪器。
  if (objv)
    *objv = ep_data.ep_objv;

  return r;
}

// 从指定所有者目录摘掉桶，是否改入口由上层决定。
int RadosBucket::unlink(const DoutPrefixProvider* dpp, const rgw_owner& owner, optional_yield y, bool update_entrypoint)
{
  librados::Rados& rados = *store->getRados()->get_rados_handle();
  return store->ctl()->bucket->unlink_bucket(rados, owner, info.bucket,
                                             y, dpp, update_entrypoint);
}

// 在保留其他授权的同时将所有者权限转给新主体。
static void chown_acl(const rgw_owner& new_owner,
                      const std::string& new_owner_name,
                      RGWAccessControlPolicy& policy)
{
  //Get the ACL from the policy
  RGWAccessControlList& acl = policy.get_acl();
  ACLOwner& owner = policy.get_owner();

  //Remove grant that is set to old owner
  // 修改拥有者标识前按旧标识移除规范用户授权。
  acl.remove_canon_user_grant(owner.id);

  //Create a grant and add grant
  ACLGrant grant;
  // 给新主体完整控制权限，再同步策略所有者的标识和显示名。
  grant.set_canon(new_owner, new_owner_name, RGW_PERM_FULL_CONTROL);
  acl.add_grant(grant);

  //Update the ACL owner to the new user
  owner.id = new_owner;
  owner.display_name = new_owner_name;
}

// 依次迁移桶目录关联和实例所有者，后一步失败不会自动撤销前一步。
int RadosBucket::chown(const DoutPrefixProvider* dpp,
                       const rgw_owner& new_owner,
                       const std::string& new_owner_name,
                       optional_yield y) {
  // unlink from the owner, but don't update the entrypoint until link()
  // 先摘旧目录，暂时保留桶入口。
  int r = this->unlink(dpp, info.owner, y, false);
  // 旧目录未能解除时不尝试挂入新所有者目录。
  if (r < 0) {
    return r;
  }

  // 新目录挂接失败会直接返回，此时旧关联已经解除。
  r = this->link(dpp, new_owner, y);
  if (r < 0) {
    return r;
  }

  // write updated owner to bucket instance metadata
  // 关联成功后才修改本地实例的所有者。
  info.owner = new_owner;

  // update ACLOwner
  // 仅在已有策略时尝试迁移授权。
  if (auto i = attrs.find(RGW_ATTR_ACL); i != attrs.end()) {
    try {
      auto p = i->second.cbegin();

      RGWAccessControlPolicy policy;
      decode(policy, p);

      // 在临时策略中修改权限，重新编码后才替换原属性。
      chown_acl(new_owner, new_owner_name, policy);

      bufferlist bl;
      encode(policy, bl);

      i->second = std::move(bl);
    // 解码失败保留原属性，仍继续保存实例所有者。
    } catch (const buffer::error&) {
      // not fatal
    }
  }

  constexpr bool exclusive = false;
  // 以当前时间覆盖已有实例信息。
  return put_info(dpp, exclusive, ceph::real_clock::now(), y);
}

// 将修改时间与完整属性一起写入普通桶实例。
int RadosBucket::put_info(const DoutPrefixProvider* dpp, bool exclusive, ceph::real_time _mtime, optional_yield y)
{
  mtime = _mtime;
  return store->getRados()->put_bucket_instance_info(info, exclusive, mtime, &attrs, dpp, y, store->ctl()->bucket);
}

// 向量桶实例写入使用独立控制器，沿用调用方的排他创建选项。
int RadosVectorBucket::put_info(const DoutPrefixProvider* dpp, bool exclusive, ceph::real_time _mtime, optional_yield y)
{
  mtime = _mtime;
  return store->getRados()->put_bucket_instance_info(info, exclusive, mtime, &attrs, dpp, y, store->ctl()->vector_bucket);
}

// 检查桶索引是否为空，无索引向量桶在此直接通过。
int RadosBucket::check_empty(const DoutPrefixProvider* dpp, optional_yield y)
{
  // Indexless vector buckets have no local objects to inspect.
  if (info.is_vector() && info.is_indexless()) {
    return 0;
  }
  return store->getRados()->check_bucket_empty(dpp, info, y);
}

// 按所有者和桶键检查配额，传入对象字节数及是否只检查容量。
int RadosBucket::check_quota(const DoutPrefixProvider *dpp, RGWQuota& quota, uint64_t obj_size,
				optional_yield y, bool check_size_only)
{
    return store->getRados()->check_quota(dpp, info.owner, get_key(),
					  quota, obj_size, y, check_size_only);
}

// 在缓存快照中逐键覆盖桶属性，再按实例版本写回。
int RadosBucket::merge_and_store_attrs(const DoutPrefixProvider* dpp, Attrs& new_attrs, optional_yield y)
{
  for(auto& it : new_attrs) {
	  attrs[it.first] = it.second;
  }
  // 使用实例自己的版本跟踪器，写入失败没有撤销内存修改。
  return store->ctl()->bucket->set_bucket_instance_attrs(get_info(),
				attrs, &get_info().objv_tracker, y, dpp);
}

// 通过普通桶控制器尝试刷新实例信息、时间和属性。
int RadosBucket::try_refresh_info(const DoutPrefixProvider* dpp, ceph::real_time* pmtime, optional_yield y)
{
  return store->getRados()->try_refresh_bucket_info(info, pmtime, dpp, y, &attrs, store->ctl()->bucket);
}

// 刷新向量桶时从向量桶元数据获取同一组字段。
int RadosVectorBucket::try_refresh_info(const DoutPrefixProvider* dpp, ceph::real_time* pmtime, optional_yield y)
{
  return store->getRados()->try_refresh_bucket_info(info, pmtime, dpp, y, &attrs, store->ctl()->vector_bucket);
}

// 用用户和桶名共同限定用量分页范围，账户所有者不支持此接口。
int RadosBucket::read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch,
			       uint32_t max_entries, bool* is_truncated,
			       RGWUsageIter& usage_iter,
			       map<rgw_user_bucket, rgw_usage_log_entry>& usage)
{
  const rgw_user* user = std::get_if<rgw_user>(&info.owner);
  if (!user) {
    return -ENOTSUP; // not supported for account owners
  }
  return store->getRados()->read_usage(dpp, *user, get_name(), start_epoch,
				       end_epoch, max_entries, is_truncated,
				       usage_iter, usage);
}

// 仅能按用户标识和桶名清理给定时间范围内的用量。
int RadosBucket::trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y)
{
  const rgw_user* user = std::get_if<rgw_user>(&info.owner);
  if (!user) {
    return -ENOTSUP; // not supported for account owners
  }
  return store->getRados()->trim_usage(dpp, *user, get_name(), start_epoch, end_epoch, y);
}

// 解除指定索引键的关联，这一步没有逐个删除正文。
int RadosBucket::remove_objs_from_index(const DoutPrefixProvider *dpp, std::list<rgw_obj_index_key>& objs_to_unlink)
{
  return store->getRados()->remove_objs_from_index(dpp, info, objs_to_unlink);
}

int RadosBucket::check_index(const DoutPrefixProvider *dpp, optional_yield y,
                             std::map<RGWObjCategory, RGWStorageStats>& existing_stats,
                             std::map<RGWObjCategory, RGWStorageStats>& calculated_stats)
{
  return store->getRados()->bucket_check_index(dpp, y, info, &existing_stats, &calculated_stats);
}

// 将当前桶的索引重建交给桶索引服务。
int RadosBucket::rebuild_index(const DoutPrefixProvider *dpp, optional_yield y)
{
  return store->svc()->bi_rados->rebuild_index(dpp, y, info);
}

// 设置桶索引待决操作标签的超时值。
int RadosBucket::set_tag_timeout(const DoutPrefixProvider *dpp, optional_yield y, uint64_t timeout)
{
  return store->svc()->bi_rados->set_tag_timeout(dpp, y, info, timeout);
}

// 逐个移除当前代次的桶索引对象，失败时已删除的分片不会恢复。
int RadosBucket::purge_instance(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 零分片布局仍有一个索引对象，使用特殊分片号负一。
  int max_shards = (info.layout.current_index.layout.normal.num_shards > 0 ? info.layout.current_index.layout.normal.num_shards : 1);
  // 每轮只定位并删除一个索引分片。
  for (int i = 0; i < max_shards; i++) {
    RGWRados::BucketShard bs(store->getRados());
    int shard_id = (info.layout.current_index.layout.normal.num_shards > 0  ? i : -1);
    // 先解析该代次的分片位置，失败不能继续执行删除。
    int ret = bs.init(dpp, info, info.layout.current_index, shard_id, y);
    if (ret < 0) {
      cerr << "ERROR: bs.init(bucket=" << info.bucket << ", shard=" << shard_id
           << "): " << cpp_strerror(-ret) << std::endl;
      return ret;
    }
    // 只移除当前定位的索引对象。
    ret = store->getRados()->bi_remove(dpp, bs);
    if (ret < 0) {
      cerr << "ERROR: failed to remove bucket index object: "
           << cpp_strerror(-ret) << std::endl;
      return ret;
    }
  }
  return 0;
}

// 将访问策略与策略声明的所有者一起写入桶实例。
int RadosBucket::set_acl(const DoutPrefixProvider* dpp, RGWAccessControlPolicy &acl, optional_yield y)
{
  bufferlist aclbl;

  // 同步内存策略和编码属性，以便后续读者使用同一份授权。
  acls = acl;
  acl.encode(aclbl);
  map<string, bufferlist>& attrs = get_attrs();

  attrs[RGW_ATTR_ACL] = aclbl;
  info.owner = acl.get_owner().id;

  // 将修改后的实例和属性一并提交，失败不回退本地缓存。
  int r = store->ctl()->bucket->store_bucket_instance_info(info.bucket,
                 info, y, dpp,
                 RGWBucketCtl::BucketInstance::PutParams().set_attrs(&attrs));
  if (r < 0) {
    cerr << "ERROR: failed to set bucket owner: " << cpp_strerror(-r) << std::endl;
    return r;
  }

  return 0;
}

// 为桶内的键构造对象句柄，此时尚未读取正文。
std::unique_ptr<Object> RadosBucket::get_object(const rgw_obj_key& k)
{
  return std::make_unique<RadosObject>(this->store, k, this);
}

// 按桶索引列出对象和公共前缀，成功后同时推进输入与输出游标。
int RadosBucket::list(const DoutPrefixProvider* dpp, ListParams& params, int max, ListResults& results, optional_yield y)
{
  RGWRados::Bucket target(store->getRados(), get_info());
  // 非负分片号才把列举限定到单个分片。
  if (params.shard_id >= 0) {
    target.set_shard_id(params.shard_id);
  }
  RGWRados::Bucket::List list_op(&target);

  // 前缀和分隔符决定分组，起止键限定扫描范围。
  list_op.params.prefix = params.prefix;
  list_op.params.delim = params.delim;
  list_op.params.marker = params.marker;
  list_op.params.ns = params.ns;
  list_op.params.end_marker = params.end_marker;
  list_op.params.ns = params.ns;
  // 将命名空间约束和条目过滤规则传给索引列举器。
  list_op.params.enforce_ns = params.enforce_ns;
  list_op.params.access_list_filter = params.access_list_filter;
  list_op.params.force_check_filter = params.force_check_filter;
  // 是否显示各版本与是否允许无序扫描是两个独立选项。
  list_op.params.list_versions = params.list_versions;
  list_op.params.allow_unordered = params.allow_unordered;

  // 由底层填充本页条目、公共前缀及截断状态。
  // 有序和无序列举遇到待决项都会回查对象状态，索引完成回调尚未到达也可能列出新名字。
  int ret = list_op.list_objects(dpp, max, &results.objs, &results.common_prefixes, &results.is_truncated, y);
  // 失败时不推进标记，调用者仍可从原位置重试。
  if (ret >= 0) {
    results.next_marker = list_op.get_next_marker();
    params.marker = results.next_marker;
  }

  return ret;
}

// 绑定桶、对象名和可选上传标识，创建一次分段上传的操作句柄。
std::unique_ptr<MultipartUpload> RadosBucket::get_multipart_upload(
				  const std::string& oid,
				  std::optional<std::string> upload_id,
				  ACLOwner owner, ceph::real_time mtime)
{
  return std::make_unique<RadosMultipartUpload>(this->store, this, oid, upload_id,
						std::move(owner), mtime);
}

// 通过桶索引中的上传元对象枚举未完成的上传。
int RadosBucket::list_multiparts(const DoutPrefixProvider *dpp,
				 const string& prefix,
				 string& marker,
				 const string& delim,
				 const int& max_uploads,
				 vector<std::unique_ptr<MultipartUpload>>& uploads,
				 map<string, bool> *common_prefixes,
				 bool *is_truncated, optional_yield y)
{
  rgw::sal::Bucket::ListParams params;
  rgw::sal::Bucket::ListResults results;

  params.prefix = prefix;
  params.delim = delim;
  params.marker = marker;
  // 限定上传命名空间并过滤掉各个数据分段。
  params.ns = RGW_OBJ_NS_MULTIPART;
  params.access_list_filter = MultipartMetaFilter;

  // 复用桶列表的分页与公共前缀规则。
  int ret = list(dpp, params, max_uploads, results, y);

  // 无法读取上传目录时不修改调用者的续页信息。
  if (ret < 0)
    return ret;

  if (!results.objs.empty()) {
    // 从每个目录项提取名称、所有者和修改时间。
    for (const rgw_bucket_dir_entry& dentry : results.objs) {
      rgw_obj_key key(dentry.key);
      const ACLOwner owner{
        .id = rgw_user(dentry.meta.owner),
        .display_name = dentry.meta.owner_display_name
      };
      // 元对象名已携带上传信息，构造句柄时不再另给上传标识。
      uploads.push_back(this->get_multipart_upload(key.name,
			std::nullopt, std::move(owner), dentry.meta.mtime));
    }
  }
  // 按需移交公共前缀，截断标志和下一页名称总是回填。
  if (common_prefixes) {
    *common_prefixes = std::move(results.common_prefixes);
  }
  *is_truncated = results.is_truncated;
  marker = params.marker.name;

  return 0;
}

// 分页中止桶内上传，允许上传在列出后被其他请求清理。
int RadosBucket::abort_multiparts(const DoutPrefixProvider* dpp,
				  CephContext* cct, optional_yield y)
{
  constexpr int max = 1000;
  int ret, num_deleted = 0;
  vector<std::unique_ptr<MultipartUpload>> uploads;
  string marker;
  bool is_truncated;

  const std::string empty_delim;
  const std::string empty_prefix;

  // 不限定前缀也不折叠目录，每页最多取一千项。
  do {
    ret = list_multiparts(dpp, empty_prefix, marker, empty_delim,
			  max, uploads, nullptr, &is_truncated, y);
    // 枚举失败时没有可靠的下一页位置，不能继续中止。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ <<
	" ERROR : calling list_bucket_multiparts; ret=" << ret <<
	"; bucket=\"" << this << "\"" << dendl;
      return ret;
    }
    ldpp_dout(dpp, 20) << __func__ <<
      " INFO: aborting and cleaning up multipart upload(s); bucket=\"" <<
      this << "\"; uploads.size()=" << uploads.size() <<
      "; is_truncated=" << is_truncated << dendl;

    if (!uploads.empty()) {
      // 上传容器跨页复用且此处未清空，先前条目可能再次被访问。
      for (const auto& upload : uploads) {
	// 每次中止都由上传句柄负责回收分段和元对象。
	ret = upload->abort(dpp, cct, y);
        if (ret < 0) {
	  // we're doing a best-effort; if something cannot be found,
	  // log it and keep moving forward
	  // 仅容忍对象或上传已消失，其他错误停止清理。
	  if (ret != -ENOENT && ret != -ERR_NO_SUCH_UPLOAD) {
	    ldpp_dout(dpp, 0) << __func__ <<
	      " ERROR : failed to abort and clean-up multipart upload \"" <<
	      upload->get_meta() << "\"" << dendl;
	    return ret;
	  } else {
	    ldpp_dout(dpp, 10) << __func__ <<
	      " NOTE : unable to find part(s) of "
	      "aborted multipart upload of \"" << upload->get_meta() <<
	      "\" for cleaning up" << dendl;
	  }
        }
        // 计数包含被容忍的缺失，不能当作实际删除的对象数。
        num_deleted++;
      }
      if (num_deleted) {
        ldpp_dout(dpp, 0) << __func__ <<
	  " WARNING : aborted " << num_deleted <<
	  " incomplete multipart uploads" << dendl;
      }
    }
  } while (is_truncated);

  return 0;
}

// 通知配置键带租户、桶名和桶标记，区分同名重建的实例。
std::string RadosBucket::topics_oid() const {
  return pubsub_oid_prefix + get_tenant() + pubsub_bucket_oid_infix + get_name() + "/" + get_marker();
}

// 优先读取桶通知缓存，未命中时从日志池加载。
int RadosBucket::read_topics(rgw_pubsub_bucket_topics& notifications,
    RGWObjVersionTracker* objv_tracker, optional_yield y, const DoutPrefixProvider *dpp)
{
  // read from cache
  auto cache = store->getRados()->get_topic_cache();
  // 将池名纳入缓存键，避免不同池内同名配置相互覆盖。
  const std::string key = store->svc()->zone->get_zone_params().log_pool.to_str() + topics_oid();
  // 命中只返回通知内容，不经系统对象读取来更新版本。
  if (auto e = cache->find(key)) {
    notifications = e->info;
    return 0;
  }

  bufferlist bl;
  rgw_cache_entry_info cache_info;
  // 未命中时同时取得系统对象版本和缓存依赖信息。
  const int ret = rgw_get_system_obj(store->svc()->sysobj,
                               store->svc()->zone->get_zone_params().log_pool,
                               topics_oid(),
                               bl,
                               objv_tracker, nullptr,
                               y, dpp, nullptr, &cache_info);
  // 缓存未命中时保留系统对象的读取错误，交给通知调用方判断。
  if (ret < 0) {
    return ret;
  }

  auto iter = bl.cbegin();
  try {
    // 反序列化失败按存储错误返回，不缓存损坏内容。
    decode(notifications, iter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 20) << " failed to decode bucket notifications from oid: " << topics_oid() << ". for bucket: "
      << get_name() << ". error: " << err.what() << dendl;
    return -EIO;
  }

  pubsub_bucket_topics_entry e;
  e.info = notifications;
  // 缓存依赖底层条目，插入失败也不影响已读到的配置。
  if (!cache->put(dpp, store->getRados()->svc.cache, key, &e, { &cache_info })) {
    ldpp_dout(dpp, 10) << "couldn't put bucket topics cache entry" << dendl;
  }
  return 0;
}

// 编码整份桶通知配置，携带版本写回日志池。
int RadosBucket::write_topics(const rgw_pubsub_bucket_topics& notifications,
    RGWObjVersionTracker* objv_tracker, optional_yield y, const DoutPrefixProvider *dpp) {
  bufferlist bl;
  encode(notifications, bl);

  return rgw_put_system_obj(dpp, store->svc()->sysobj,
      store->svc()->zone->get_zone_params().log_pool,
      topics_oid(),
      bl, false, objv_tracker, real_time(), y);
}

// 按桶实例对应的配置键和版本删除通知表。
int RadosBucket::remove_topics(RGWObjVersionTracker* objv_tracker,
    optional_yield y, const DoutPrefixProvider *dpp) {
  return rgw_delete_system_obj(dpp, store->svc()->sysobj,
      store->svc()->zone->get_zone_params().log_pool,
      topics_oid(),
      objv_tracker, y);
}


#define RGW_ATTR_COMMITTED_LOGGING_OBJ RGW_ATTR_PREFIX "committed-logging-obj"
#define RGW_ATTR_LOGGING_EC_POOL RGW_ATTR_PREFIX "logging-ec-pool"

// 从日志名称对象的属性读取上次提交的成品名。
int get_committed_logging_object(RadosStore* store,
    const std::string& obj_name_oid,
    const rgw_pool& data_pool,
    optional_yield y,
    const DoutPrefixProvider *dpp,
    std::string& last_committed) {
  librados::IoCtx io_ctx;
  // 打开数据池失败或上下文无效都转为输入输出错误。
  if (const int ret = rgw_init_ioctx(dpp, store->getRados()->get_rados_handle(), data_pool, io_ctx); ret < 0) {
    return -EIO;
  }
  if (!io_ctx.is_valid()) {
    return -EIO;
  }
  bufferlist bl;
  librados::ObjectReadOperation op;
  int rval;
  // 只取提交标记，属性缺失的错误由上层区分。
  op.getxattr(RGW_ATTR_COMMITTED_LOGGING_OBJ, &bl, &rval);
  // 物理读取成功后才把属性字节转换成提交名。
  if (const int ret = rgw_rados_operate(dpp, io_ctx, obj_name_oid, std::move(op), nullptr, y); ret < 0) {
    return ret;
  }
  last_committed = bl.to_str();
  return 0;
}

// 将已提交的日志名记回名称对象，供后续轮转读取。
int set_committed_logging_object(RadosStore* store,
    const std::string& obj_name_oid,
    const rgw_pool& data_pool,
    optional_yield y,
    const DoutPrefixProvider *dpp,
    const std::string& last_committed) {
  librados::IoCtx io_ctx;
  // 写入前确认数据池上下文可用。
  if (const int ret = rgw_init_ioctx(dpp, store->getRados()->get_rados_handle(), data_pool, io_ctx); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get IO context when setting last committed logging object name from data pool:" << data_pool.to_str() << dendl;
    return -EIO;
  }
  if (!io_ctx.is_valid()) {
    ldpp_dout(dpp, 1) << "ERROR: invalid IO context when setting last committed logging object name" << dendl;
    return -EIO;
  }

  bufferlist bl;
  bl.append(last_committed);
  librados::ObjectWriteOperation op;
  // if object does not exist, we should not create the attribute
  // 要求名称对象仍存在，避免轮转时重建已删除的记录。
  op.assert_exists();
  op.setxattr(RGW_ATTR_COMMITTED_LOGGING_OBJ, std::move(bl));
  return rgw_rados_operate(dpp, io_ctx, obj_name_oid, std::move(op), y);
}

// 根据目标池是否采用纠删码选择可追加日志的临时池。
int get_logging_temp_object_pool (const DoutPrefixProvider *dpp,
    RadosBucket* bucket,
    RadosStore* rados_store,
    const std::string& obj_name_oid,
    rgw_pool& data_pool, bool& is_ec_pool, optional_yield y) {

  int ret;
  // 借助桶放置规则和占位键解析目标数据池。
  rgw_obj obj {bucket->get_key(), "dummy"};
  if (!rados_store->getRados()->get_obj_data_pool(bucket->get_placement_rule(), obj, &data_pool)) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get data pool for bucket '" << bucket->get_key() <<
        "' when writing logging object" << dendl;
    return -EIO;
  }

  // Find out if the log bucket is on an EC pool
  // Use an attribute on the logging name object instead of the bucket so
  // it is not synced in a multi-site setup

  librados::Rados* rados = rados_store->getRados()->get_rados_handle();
  librados::IoCtx io_ctx;
  // 打开目标池以读取名称对象上缓存的池类型。
  if (ret = rgw_init_ioctx(dpp, rados, data_pool, io_ctx); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: get data pool ioctx for bucket '" << bucket->get_key() <<
        "' when writing logging object. ret = " << ret << dendl;
    return ret;
  }
  // 上下文无效时沿用初始化返回值，此处没有另设错误码。
  if (!io_ctx.is_valid()) {
    ldpp_dout(dpp, 1) << "ERROR: invalid data pool ioctx for bucket '" << bucket->get_key() <<
        "' when writing logging object" << dendl;
    return ret;
  }

  is_ec_pool = false;
  bufferlist bl;
  librados::ObjectReadOperation op;
  int rval;
  // 优先读本区域缓存的纠删码标志，减少监视器查询。
  op.getxattr(RGW_ATTR_LOGGING_EC_POOL, &bl, &rval);
  ret = rgw_rados_operate(dpp, io_ctx, obj_name_oid, std::move(op), nullptr, y);
  if (ret == 0) {
    try {
      // 缓存存在但编码损坏时返回参数错误。
      ceph::decode(is_ec_pool, bl);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 1) << "ERROR: failed to decode " << RGW_ATTR_LOGGING_EC_POOL
                        << " attr for bucket '" << bucket->get_key()
                        << "'. error = " << err.what() << dendl;
      return -EINVAL;
    }
  // 属性读取失败才向监视器查询池的纠删码配置。
  } else if (ret < 0){
    // Try to find out if it is an EC pool
    ret = rados->mon_command(
      "{\"prefix\": \"osd pool get\", \"pool\": \"" +
      data_pool.name + "\", \"var\": \"erasure_code_profile\"}",
      {}, NULL, NULL);
    // 这里按返回码推断池类型，拒绝访问按非纠删码处理，成功按纠删码处理。
    if (ret == -EACCES) {
      is_ec_pool = false;
    } else if (ret == 0){
      is_ec_pool = true;
    } else {
      ldpp_dout(dpp, 10) << __func__ << " ERROR: failed to find out if pool"
                         << data_pool.name << " is erasure coded. ret = "
                         << ret << dendl;
      return ret;
    }
    bufferlist bl;
    ceph::encode(is_ec_pool, bl);
    librados::ObjectWriteOperation op;
    // if object does not exist, we should not create the attribute
    // 只向仍存在的名称对象回填标志，缓存写失败不改变本轮选池。
    op.assert_exists();
    op.setxattr(RGW_ATTR_LOGGING_EC_POOL, std::move(bl));
    // 缓存更新出错只记日志，仍按刚查得的池类型继续。
    if (const int ret = rgw_rados_operate(dpp, io_ctx, obj_name_oid, std::move(op), y); ret < 0){
      // Don't return an error as we know if it is an ec pool
      ldpp_dout(dpp, 10) << "ERROR: failed to set is_ec_pool attr on :" << obj_name_oid
                         << " ret: " << ret << dendl;
    }
  }
  // If the target log bucket is on an EC pool, the temp
  // logging object will be created in the default.rgw.log pool
  // 纠删码目标改用区域专用日志池暂存追加内容。
  if (is_ec_pool) {
    data_pool = rados_store->svc()->zone->get_zone_params().bucket_logging_pool;
  }
  return 0;
}

// 按桶和前缀读取当前日志对象名，同时取得轮转所需的版本。
int RadosBucket::get_logging_object_name(std::string& obj_name,
    const std::string& prefix,
    optional_yield y,
    const DoutPrefixProvider *dpp,
    RGWObjVersionTracker* objv_tracker) {
  rgw_pool data_pool;
  // 名称记录放在桶的数据池，临时日志可能位于另一个池。
  const auto obj_name_oid = bucketlogging::object_name_oid(this, prefix);
  if (!store->getRados()->get_obj_data_pool(get_placement_rule(), rgw_obj{get_key(), obj_name_oid}, &data_pool)) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get data pool for bucket '" << get_key() <<
      "' when getting logging object name" << dendl;
    return -EIO;
  }
  bufferlist bl;
  // 读取名称记录正文，将缺失等错误原样交给调用者。
  if (const int ret = rgw_get_system_obj(store->svc()->sysobj,
                               data_pool,
                               obj_name_oid,
                               bl,
                               objv_tracker,
                               nullptr,
                               y,
                               dpp,
                               nullptr,
                               nullptr); ret < 0) {
    if (ret != -ENOENT) {
      ldpp_dout(dpp, 1) << "ERROR: failed to get logging object name from '" << obj_name_oid << "'. ret = " << ret << dendl;
    } else {
      ldpp_dout(dpp, 20) << "INFO: logging object name does not exist at '" << obj_name_oid << "'" << dendl;
    }
    return ret;
  }
  // 区分名称记录存在但内容为空与记录不存在。
  if (bl.length() == 0) {
    ldpp_dout(dpp, 1) << "ERROR: logging object name at '" << obj_name_oid << "' is empty" << dendl;
    return -ENODATA;
  }
  obj_name = bl.to_str();
  return 0;
}

// 创建或切换当前日志名，保留名称对象上已有的扩展属性。
int RadosBucket::set_logging_object_name(const std::string& obj_name,
    const std::string& prefix,
    optional_yield y,
    const DoutPrefixProvider *dpp,
    bool new_obj,
    RGWObjVersionTracker* objv_tracker) {
  rgw_pool data_pool;
  // 以相同前缀定位轮转参与者共用的名称记录。
  const auto obj_name_oid = bucketlogging::object_name_oid(this, prefix);
  // 放置规则无法解析时不尝试写入名称记录。
  if (!store->getRados()->get_obj_data_pool(get_placement_rule(), rgw_obj{get_key(), obj_name_oid}, &data_pool)) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get data pool for bucket '" << get_key() <<
      "' when setting logging object name"  << dendl;
    return -EIO;
  }
  bufferlist bl;
  bl.append(obj_name);
  // 新建时可要求排他，更新时携带版本以检测并发轮转。
  const int ret = rgw_put_system_obj(dpp, store->svc()->sysobj,
                               data_pool,
                               obj_name_oid,
                               bl,
                               new_obj,
                               objv_tracker,
                               ceph::real_time::clock::now(),
                               y,
                               no_change_attrs());
  // 已存在与版本冲突分别记录，均将原错误返回上层。
  if (ret == -EEXIST) {
    ldpp_dout(dpp, 20) << "INFO: race detected in initializing '" << obj_name_oid << "' with logging object name:'" << obj_name  << "'. ret = " << ret << dendl;
  } else if (ret == -ECANCELED) {
    ldpp_dout(dpp, 20) << "INFO: race detected in updating logging object name '" << obj_name << "' at '" << obj_name_oid << "'. ret = " << ret << dendl;
  } else if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to set logging object name '" << obj_name << "' at '" << obj_name_oid << "'. ret = " << ret << dendl;
  }
  return ret;
}

// 按前缀和版本移除名称记录，不在此删除日志内容。
int RadosBucket::remove_logging_object_name(const std::string& prefix,
    optional_yield y,
    const DoutPrefixProvider *dpp,
    RGWObjVersionTracker* objv_tracker) {
  rgw_pool data_pool;
  const auto obj_name_oid = bucketlogging::object_name_oid(this, prefix);
  if (!store->getRados()->get_obj_data_pool(get_placement_rule(), rgw_obj{get_key(), obj_name_oid}, &data_pool)) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get data pool for bucket '" << get_key() <<
      "' when setting logging object name"  << dendl;
    return -EIO;
  }
  // 只删除从桶放置规则解析出的名称对象。
  return rgw_delete_system_obj(dpp, store->svc()->sysobj,
      data_pool,
      obj_name_oid,
      objv_tracker,
      y);
}

// 按桶实例和日志名拼出清单首条尾部对象的物理名称。
std::string to_temp_object_name(const rgw::sal::Bucket* bucket, const std::string& obj_name) {
  return fmt::format("{}__shadow_{}0",
      bucket->get_bucket_id(),
      obj_name);
}

// 删除未提交的临时日志，按实际暂存池寻址。
int RadosBucket::remove_logging_object(const std::string& obj_name, const std::string& prefix, optional_yield y, const DoutPrefixProvider *dpp) {
  rgw_pool data_pool;
  const auto obj_name_oid = bucketlogging::object_name_oid(this, prefix);
  bool is_ec_pool;
  // 无法判定临时池时停止，避免误删目标池中的对象。
  auto ret = get_logging_temp_object_pool (dpp, this, store, obj_name_oid, data_pool, is_ec_pool, y);
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get temp data pool for bucket '" << get_key() <<
      "' when deleting logging object: " << obj_name << ". ret: " << ret << dendl;
    return -EIO;
  }

  const auto temp_obj_name = to_temp_object_name(this, obj_name);
  // 临时对象按物理名称直接删除，不带名称记录的版本。
  return rgw_delete_system_obj(dpp, store->svc()->sysobj,
      data_pool,
      temp_obj_name,
      nullptr,
      y);
}

// 将暂存日志交给后台提交，或就地创建引用其数据的对象头。
int RadosBucket::commit_logging_object(const std::string& obj_name,
    optional_yield y,
    const DoutPrefixProvider *dpp,
    const std::string& prefix,
    std::string* last_committed, bool async) {
  rgw_pool data_pool;
  const rgw_obj head_obj{get_key(), obj_name};
  const auto placement_rule = get_placement_rule();

  // 先定位最终对象的数据池，名称记录也在该池中。
  if (!store->getRados()->get_obj_data_pool(placement_rule, head_obj, &data_pool)) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get data pool for bucket '" << get_key() <<
      "' when committing logging object"  << dendl;
    return -EIO;
  }
  int ret;
  const auto obj_name_oid = bucketlogging::object_name_oid(this, prefix);
  // 仅在调用者要跟踪提交进度时读取上次提交名。
  if (last_committed) {
    if (ret = get_committed_logging_object(store,
          obj_name_oid,
          data_pool,
          y,
          dpp,
          *last_committed); ret < 0) {
      // 缺少属性表示暂无提交记录，其他错误阻止本次提交。
      if (ret != -ENODATA) {
        ldpp_dout(dpp, 1) << "ERROR: failed to get last committed logging object name from bucket '" << get_key() <<
          "' when committing logging object. ret = " << ret << dendl;
        return ret;
      }
      ldpp_dout(dpp, 5) << "WARNING: no last committed logging object name found for bucket '" << get_key() <<
          "' when committing logging object" << dendl;
      last_committed->clear();
    }
  }

  const auto temp_obj_name = to_temp_object_name(this, obj_name);
  rgw_pool temp_data_pool;
  bool is_ec_pool = false;

  // 确认临时对象所在池，纠删码目标可能需要跨池复制。
  ret = get_logging_temp_object_pool (dpp, this, store, obj_name_oid, temp_data_pool, is_ec_pool, y);
  // 无法确定暂存池时不能登记后台目标或构造成品。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get data pool for bucket '"
                      << get_key() << "' when committing logging object: "
                      << obj_name << ". ret: " << ret << dendl;
    return -EIO;
  }
  // 异步路径登记提交目标后即返回，此时尚未写成品对象头。
  if (async) {
    ret = rgw::bucketlogging::add_commit_target_entry(dpp, store, this, prefix,
                                                      obj_name, temp_obj_name,
                                                      temp_data_pool, y);
    // 登记失败原样返回，不自动改走同步提交。
    if (ret < 0){
      return ret;
    }

    ldpp_dout(dpp, 20) << "INFO: added logging object entry " << obj_name
                       << " to commit list object." << dendl;
    return 0;
  }

  std::map<string, bufferlist> obj_attrs;
  ceph::real_time mtime;
  bufferlist bl_data;
  // 同步路径读取暂存内容、属性及修改时间。
  if (ret = rgw_get_system_obj(store->svc()->sysobj,
                     temp_data_pool,
                     temp_obj_name,
                     bl_data,
                     nullptr,
                     &mtime,
                     y,
                     dpp,
                     &obj_attrs,
                     nullptr); ret < 0) {
    // 临时对象缺失时按空内容继续并取当前时间，其余错误直接返回。
    if (ret != -ENOENT) {
      ldpp_dout(dpp, 1) << "ERROR: failed to read logging data when committing object '" << temp_obj_name
        << ". error: " << ret << dendl;
      return ret;
    }
    mtime = ceph::real_time::clock::now();
    ldpp_dout(dpp, 20) << "INFO: temporary logging object '" << temp_obj_name << "' does not exist. committing it empty" << dendl;
  // 纠删码目标先把暂存内容排他复制到最终数据池。
  } else if (is_ec_pool) {
    if (ret = rgw_put_system_obj(dpp, store->svc()->sysobj,
                             data_pool,
                             temp_obj_name,
                             bl_data,
                             true,
                             nullptr,
                             mtime,
                             y,
                             &obj_attrs); ret < 0){

      // 排他复制遇到重名也返回原错误，本轮既不删除暂存副本，也不提交日志头。
      if (ret == -EEXIST) {
        ldpp_dout(dpp, 5) << "WARNING: race detected in committing logging object '" << temp_obj_name << dendl;
      } else {
        ldpp_dout(dpp, 1) << "ERROR: failed to write logging data when committing object '" << temp_obj_name
                          << ". error: " << ret << dendl;
      }
      return ret;
    }
    ldpp_dout(dpp, 20) << "INFO: wrote logging data when committing object '" << temp_obj_name << dendl;

    // 目标副本就绪后尽力删除源副本，已缺失也可继续。
    if (ret = rgw_delete_system_obj(dpp, store->svc()->sysobj,
                                temp_data_pool,
                                temp_obj_name,
                                nullptr,
                                y); ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 1) << "ERROR: failed to delete temp logging object when "
                        << "committing object '" << temp_obj_name
                        << ". error: " << ret << dendl;
    }
  }

  // 按实际字节数构造清单，头部不内联正文。
  uint64_t size = bl_data.length();
  const uint64_t max_obj_size = store->ctx()->_conf->osd_max_object_size;
  RGWObjManifest manifest;
  manifest.set_prefix(obj_name);
  // 尾部条带上限取单个存储对象允许的最大字节数。
  manifest.set_trivial_rule(0, max_obj_size);
  RGWObjManifest::generator manifest_gen;
  // 用最终放置规则和日志头键初始化清单生成器。
  if (const auto ret = manifest_gen.create_begin(store->ctx(), &manifest,
                                placement_rule,
                                nullptr, // no special placment for tail
                                get_key(),
                                head_obj); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to create manifest when committing logging object. error: " <<
      ret << dendl;
    return ret;
  }

  // 将清单推进到正文末尾，确定引用的数据范围。
  if (const auto ret = manifest_gen.create_next(size); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to add object to manifest when committing logging object. error: " <<
      ret << dendl;
    return ret;
  }

  // 核对生成的尾部名称，避免发布指向错误对象的清单。
  if (const auto expected_temp_obj = manifest_gen.get_cur_obj(store->getRados());
      temp_obj_name != expected_temp_obj.oid) {
    // TODO: cleanup temporary object, commit would never succeed
    ldpp_dout(dpp, 1) << "ERROR: temporary logging object name mismatch: '" <<
      temp_obj_name << "' != '" << expected_temp_obj.oid << "'" << dendl;
    return -EINVAL;
  }

  RGWObjectCtx obj_ctx(store);
  // 为日志头启用原子修改检查。
  obj_ctx.set_atomic(head_obj, true);
  const auto& bucket_info = get_info();
  RGWRados::Object rgw_head_obj(store->getRados(),
      bucket_info,
      obj_ctx,
      head_obj);
  // disable versioning on the logging objects
  // 此次日志写入禁用版本化，头部携带清单及桶归属。
  rgw_head_obj.set_versioning_disabled(true);
  RGWRados::Object::Write head_obj_wop(&rgw_head_obj);
  head_obj_wop.meta.manifest = &manifest;
  head_obj_wop.meta.bucket_owner = bucket_info.owner;
  head_obj_wop.meta.flags = PUT_OBJ_CREATE;
  head_obj_wop.meta.mtime = &mtime;
  // TODO: head_obj_wop.meta.ptag
  // the owner of the logging object is the bucket owner
  // not the user that wrote the log that triggered the commit
  // 默认取桶所有者，有桶策略时尝试从中补全身份。
  ACLOwner owner{bucket_info.owner, ""};
  if (auto i = get_attrs().find(RGW_ATTR_ACL); i != get_attrs().end()) {
    std::ignore = store->getRados()->decode_policy(dpp, i->second, &owner);
  }
  head_obj_wop.meta.owner = owner;
  // 用完整日志内容计算实体标签并加入属性。
  const auto etag = TOPNSPC::crypto::digest<TOPNSPC::crypto::MD5>(bl_data).to_str();
  bufferlist bl_etag;
  bl_etag.append(etag.c_str());
  obj_attrs.emplace(RGW_ATTR_ETAG, std::move(bl_etag));
  const req_context rctx{dpp, y, nullptr};
  jspan_context trace{false, false};
  // 以零头部数据长度和实际计费字节数提交元数据及索引更新。
  if (const auto ret = head_obj_wop.write_meta(0, size, obj_attrs, rctx, trace); ret < 0) {
  ldpp_dout(dpp, 1) << "ERROR: failed to commit logging object '" << temp_obj_name <<
    "' to bucket '" << get_key() <<"'. error: " << ret << dendl;
    return ret;
  }

  ldpp_dout(dpp, 20) << "INFO: committed logging object '" << temp_obj_name <<
    "' with size of " << size << " bytes, to bucket '" << get_key() << "' as '" <<
    obj_name << "'" << dendl;

  // 写元数据返回非负值就记录提交名，这里不另查竞争取消标志，标记写失败只记日志。
  if (const int ret = set_committed_logging_object(store,
        obj_name_oid,
        data_pool,
        y,
        dpp,
        obj_name); ret < 0) {
    ldpp_dout(dpp, 5) << "WARNING: object was committed, but we failed to set last committed logging object name. ret = " << ret << dendl;
  } else {
    ldpp_dout(dpp, 20) << "INFO: last committed logging object name was set to '" << obj_name << "'" << dendl;
  }
  // 即使持久化标记失败，调用者仍得到本次成品名。
  if (last_committed) {
    *last_committed = obj_name;
  }
  return 0;
}

// 异步追加回调需要独立于请求栈保存名称和长度。
struct BucketLoggingCompleteArg {
    // 复制提交时仍在栈上的信息，让回调可以晚于追加函数返回。
    BucketLoggingCompleteArg(const std::string& _obj_name, size_t _size, CephContext* _cct)
            : obj_name{_obj_name}, size{_size}, cct{_cct} {}
    // 拷贝临时对象名，避免回调引用已销毁的局部字符串。
    const std::string obj_name;
    // 记录原始内容字节数，不含追加时补上的换行。
    const size_t size;
    // 借用网关上下文供完成回调输出结果。
    CephContext* cct;
};

// 在异步操作完成时读取最终结果并回收回调参数。
void bucket_logging_completion(rados_completion_t completion, void* args) {
  auto* aio_comp = reinterpret_cast<librados::AioCompletionImpl*>(completion);
  // 重新接管提交方移交的参数，离开回调时自动释放。
  std::unique_ptr<BucketLoggingCompleteArg> logging_args(reinterpret_cast<BucketLoggingCompleteArg*>(args));
  // 此时提交者可能已经返回，失败只写日志。
  if (aio_comp->get_return_value() < 0) {
    ldout(logging_args->cct, 1) << "ERROR: failed to complete append to logging object '" << logging_args->obj_name <<
      "'. ret = " << aio_comp->get_return_value() << dendl;
  } else {
    ldout(logging_args->cct, 20) << "INFO: wrote " << logging_args->size << " bytes to logging object '" <<
      logging_args->obj_name << "'" << dendl;
  }
}

// 将单条记录追加到临时对象，成品发布由后续提交负责。
int RadosBucket::write_logging_object(const std::string& obj_name,
    const std::string& record,
    const std::string& prefix,
    optional_yield y,
    const DoutPrefixProvider *dpp,
    bool async_completion) {
  const auto temp_obj_name = to_temp_object_name(this, obj_name);
  rgw_pool data_pool;

  bool is_ec_pool = false;
  const auto obj_name_oid = bucketlogging::object_name_oid(this, prefix);
  // 按名称记录确定实际追加池。
  int ret = get_logging_temp_object_pool (dpp, this, store, obj_name_oid, data_pool, is_ec_pool, y);
  // 临时池解析失败统一按输入输出错误返回。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get data pool for bucket '"
                      << get_key() << "' when writing logging object "
                      << temp_obj_name << ", ret: " << ret << dendl;
    return -EIO;
  }

  librados::IoCtx io_ctx;
  // 追加前打开临时池，初始化失败按输入输出错误返回。
  if (const auto ret = rgw_init_ioctx(dpp, store->getRados()->get_rados_handle(), data_pool, io_ctx, true); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get IO context for logging object from data pool:" << data_pool.to_str() << dendl;
    return -EIO;
  }

  bufferlist bl;
  // 每条记录补一个换行，与内容一起追加。
  bl.append(record);
  bl.append("\n");
  // append the record to the temporary object
  // if this is the first record, the object will be created
  librados::ObjectWriteOperation op;
  op.append(bl);
  // 异步模式先注册完成回调，再提交追加请求。
  if (async_completion) {
    aio_completion_ptr completion{librados::Rados::aio_create_completion()};
    auto arg = std::make_unique<BucketLoggingCompleteArg>(temp_obj_name, record.length(), store->ctx());
    completion->set_complete_callback(arg.get(), bucket_logging_completion);
    // 提交失败时本地智能指针仍负责清理。
    if (const auto ret = io_ctx.aio_operate(temp_obj_name, completion.get(), &op); ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to append to logging object '" << temp_obj_name <<
        "'. ret = " << ret << dendl;
      return ret;
    }
    // 回调可能在提交返回前就已回收参数，成功路径只解除本地托管，不再访问参数。
    std::ignore = arg.release();
    // 此处也放弃完成句柄的所有权，回调只读取底层结果，返回零仅表示已提交。
    std::ignore = completion.release();
    return 0;
  }
  // 同步模式等待追加操作返回，直接上送写入错误。
  if (const auto ret = rgw_rados_operate(dpp, io_ctx, temp_obj_name, std::move(op), y); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to append to logging object '" << temp_obj_name <<
      "'. ret = " << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << "INFO: wrote " << record.length() << " bytes to logging object '" <<
    temp_obj_name << "'" << dendl;
  return 0;
}

// 仅用用户标识构造句柄，详情留给加载操作读取。
std::unique_ptr<User> RadosStore::get_user(const rgw_user &u)
{
  return std::make_unique<RadosUser>(this, u);
}

// 以底层集群的文件系统标识作为存储集群标识。
std::string RadosStore::get_cluster_id(const DoutPrefixProvider* dpp,  optional_yield y)
{
  return getRados()->get_cluster_fsid(dpp, y);
}

// 由访问密钥反查用户，成功后交付带版本的用户快照。
int RadosStore::get_user_by_access_key(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y, std::unique_ptr<User>* user)
{
  RGWUserInfo uinfo;
  User* u;
  RGWObjVersionTracker objv_tracker;
  Attrs attrs;

  // 一次请求用户信息、版本和扩展属性，查找失败保留原输出。
  int r = ctl()->user->get_info_by_access_key(
      dpp, key, &uinfo, y,
      RGWUserCtl::GetParams().set_objv_tracker(&objv_tracker)
                             .set_attrs(&attrs));
  if (r < 0)
    return r;

  // 用完整用户信息构造句柄，避免再按标识查一次。
  u = new RadosUser(this, uinfo);
  if (!u)
    return -ENOMEM;

  // 将读取版本与属性附到新句柄，再交给调用者独占持有。
  u->get_version_tracker() = objv_tracker;
  u->get_attrs() = std::move(attrs);

  user->reset(u);
  return 0;
}

// 通过邮箱索引解析用户并装载用户属性。
int RadosStore::get_user_by_email(const DoutPrefixProvider* dpp, const std::string& email, optional_yield y, std::unique_ptr<User>* user)
{
  RGWUserInfo uinfo;
  User* u;
  RGWObjVersionTracker objv_tracker;
  Attrs attrs;

  // 邮箱查询失败时不构造用户句柄。
  int r = ctl()->user->get_info_by_email(
      dpp, email, &uinfo, y,
      RGWUserCtl::GetParams().set_objv_tracker(&objv_tracker)
                             .set_attrs(&attrs));
  if (r < 0)
    return r;

  u = new RadosUser(this, uinfo);
  if (!u)
    return -ENOMEM;

  // 保留本次查询的版本，使后续更新可检查并发写入。
  u->get_version_tracker() = objv_tracker;
  u->get_attrs() = std::move(attrs);

  user->reset(u);
  return 0;
}

// 按 Swift 身份查询所属用户，连同属性返回。
int RadosStore::get_user_by_swift(const DoutPrefixProvider* dpp, const std::string& user_str, optional_yield y, std::unique_ptr<User>* user)
{
  RGWUserInfo uinfo;
  User* u;
  RGWObjVersionTracker objv_tracker;
  Attrs attrs;

  // 控制器负责从 Swift 名称定位主用户记录。
  int r = ctl()->user->get_info_by_swift(
      dpp, user_str, &uinfo, y,
      RGWUserCtl::GetParams().set_objv_tracker(&objv_tracker)
                             .set_attrs(&attrs));
  if (r < 0)
    return r;

  u = new RadosUser(this, uinfo);
  if (!u)
    return -ENOMEM;

  // 复制版本、移交属性后才替换调用方的用户指针。
  u->get_version_tracker() = objv_tracker;
  u->get_attrs() = std::move(attrs);

  user->reset(u);
  return 0;
}

// 按账户标识加载主记录和版本，本接口不向外返回修改时间。
int RadosStore::load_account_by_id(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view id,
                                   RGWAccountInfo& info,
                                   Attrs& attrs,
                                   RGWObjVersionTracker& objv)
{
  ceph::real_time mtime; // ignored
  return rgwrados::account::read(
      dpp, y, *svc()->sysobj,
      svc()->zone->get_zone_params(),
      id, info, attrs, mtime, objv);
}

// 在租户范围内按账户名查询，避免不同租户的同名账户混淆。
int RadosStore::load_account_by_name(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view tenant,
                                     std::string_view name,
                                     RGWAccountInfo& info,
                                     Attrs& attrs,
                                     RGWObjVersionTracker& objv)
{
  return rgwrados::account::read_by_name(
      dpp, y, *svc()->sysobj,
      svc()->zone->get_zone_params(),
      tenant, name, info, attrs, objv);
}

// 用邮箱定位账户记录，保留属性和版本供后续修改。
int RadosStore::load_account_by_email(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      std::string_view email,
                                      RGWAccountInfo& info,
                                      Attrs& attrs,
                                      RGWObjVersionTracker& objv)
{
  return rgwrados::account::read_by_email(
      dpp, y, *svc()->sysobj,
      svc()->zone->get_zone_params(),
      email, info, attrs, objv);
}

// 将一次已完成的元数据变更编码成同步日志条目。
static int write_mdlog_entry(const DoutPrefixProvider* dpp, optional_yield y,
                             RGWSI_MDLog& mdlog_svc,
                             const std::string& section,
                             const std::string& key,
                             const RGWObjVersionTracker& objv)
{
  RGWMetadataLogData entry;
  // 记录读写两个版本，标明此次变更已完成。
  entry.read_version = objv.read_version;
  entry.write_version = objv.write_version;
  entry.status = MDLOG_STATUS_COMPLETE;

  bufferlist bl;
  encode(entry, bl);

  // 用类型和主键共同决定日志分片，避免不同类型混用裸键。
  const std::string hash_key = fmt::format("{}:{}", section, key);
  return mdlog_svc.add_entry(dpp, hash_key, section, key, bl, y);
}

// 保存账户及其属性，成功后再登记元数据日志。
int RadosStore::store_account(const DoutPrefixProvider* dpp,
                              optional_yield y, bool exclusive,
                              const RGWAccountInfo& info,
                              const RGWAccountInfo* old_info,
                              const Attrs& attrs,
                              RGWObjVersionTracker& objv)
{
  ceph::real_time mtime = ceph::real_clock::now();
  // 旧信息和排他标志交给账户层区分更新与新建。
  int r = rgwrados::account::write(
      dpp, y, *svc()->sysobj, svc()->zone->get_zone_params(),
      info, old_info, attrs, mtime, exclusive, objv);
  // 账户写入失败不能登记完成状态。
  if (r < 0) {
    return r;
  }

  // 此处失败时账户写入已成功，本层没有回滚。
  return write_mdlog_entry(dpp, y, *svc()->mdlog, "account", info.id, objv);
}

// 按版本删除账户，删除失败时不发布完成记录。
int RadosStore::delete_account(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               const RGWAccountInfo& info,
                               RGWObjVersionTracker& objv)
{
  int r = rgwrados::account::remove(
      dpp, y, *svc()->sysobj,
      svc()->zone->get_zone_params(),
      info, objv);
  if (r < 0) {
    return r;
  }

  // 删除后仍用原账户标识定位元数据日志。
  return write_mdlog_entry(dpp, y, *svc()->mdlog, "account", info.id, objv);
}

// 从所有者桶目录读取汇总统计及最近同步、更新时间。
int RadosStore::load_stats(const DoutPrefixProvider* dpp,
                           optional_yield y,
                           const rgw_owner& owner,
                           RGWStorageStats& stats,
                           ceph::real_time& last_synced,
                           ceph::real_time& last_updated)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const rgw_raw_obj& obj = get_owner_buckets_obj(svc()->user, svc()->zone, owner);
  return rgwrados::buckets::read_stats(dpp, y, rados, obj, stats,
                                       &last_synced, &last_updated);
}

// 异步读取同一份目录统计，将回调引用移交给读取方。
int RadosStore::load_stats_async(const DoutPrefixProvider* dpp,
                                 const rgw_owner& owner,
                                 boost::intrusive_ptr<ReadStatsCB> cb)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const rgw_raw_obj& obj = get_owner_buckets_obj(svc()->user, svc()->zone, owner);
  // 提交失败时读取方销毁目录头回调包装器，成功则在收到响应后转发统计并释放回调引用。
  return rgwrados::buckets::read_stats_async(dpp, rados, obj, std::move(cb));
}

// 按用户或账户实际对应的目录重置汇总统计。
int RadosStore::reset_stats(const DoutPrefixProvider *dpp,
                            optional_yield y,
                            const rgw_owner& owner)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const rgw_raw_obj& obj = get_owner_buckets_obj(svc()->user, svc()->zone, owner);
  return rgwrados::buckets::reset_stats(dpp, y, rados, obj);
}

// 在所有者桶目录上标记本轮统计刷新完成。
int RadosStore::complete_flush_stats(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     const rgw_owner& owner)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const rgw_raw_obj& obj = get_owner_buckets_obj(svc()->user, svc()->zone, owner);
  return rgwrados::buckets::complete_flush_stats(dpp, y, rados, obj);
}

// 通过共享邮箱索引解析所有者，结果可能是用户或账户。
int RadosStore::load_owner_by_email(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view email,
                                    rgw_owner& owner)
{
  // the email index stores ids which can either be a user or account
  RGWUID uid;
  int r = svc()->user->read_email_index(dpp, y, email, uid);
  // 邮箱索引查询失败时保留原所有者输出。
  if (r < 0) {
    return r;
  }
  // 只在索引读取成功后根据标识格式区分主体类型。
  owner = parse_owner(uid.id);
  return 0;
}

// 在账户角色目录上直接计数，省去逐项加载角色。
int RadosStore::count_account_roles(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view account_id,
                                    uint32_t& count)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  const rgw_raw_obj& obj = rgwrados::account::get_roles_obj(zone, account_id);
  return rgwrados::account::resource_count(dpp, y, rados, obj, count);
}

// 从账户角色目录分页取标识，再逐项读取角色详情。
int RadosStore::list_account_roles(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view account_id,
                                   std::string_view path_prefix,
                                   std::string_view marker,
                                   uint32_t max_items,
                                   RoleList& listing)
{
  // fetch the list of role ids from cls_role
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  const rgw_raw_obj& obj = rgwrados::account::get_roles_obj(zone, account_id);
  std::vector<std::string> ids;
  // 路径过滤和续页位置由目录查询决定。
  int r = rgwrados::roles::list(dpp, y, rados, obj, marker, path_prefix,
                                max_items, ids, listing.next_marker);
  if (r < 0) {
    return r;
  }

  // load the role metadata for each
  // 按本页标识读取主记录，列表无需版本与属性。
  for (const auto& id : ids) {
    RGWRoleInfo info;
    r = rgwrados::role::read_by_id(dpp, y, *svc()->sysobj, zone, id,
                                   info, nullptr, nullptr, nullptr);
    // 已消失的角色可跳过，其他错误结束本页并保留先前结果。
    if (r == -ENOENT) {
      continue;
    }
    if (r < 0) {
      return r;
    }
    listing.roles.push_back(std::move(info));
  }

  return 0;
}

// 在账户内查用户名，再用租户与用户标识加载完整用户。
int RadosStore::load_account_user_by_name(const DoutPrefixProvider* dpp,
                                          optional_yield y,
                                          std::string_view account_id,
                                          std::string_view tenant,
                                          std::string_view username,
                                          std::unique_ptr<User>* user)
{
  rgw_user uid;
  uid.tenant = tenant;

  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  // 用户名只在指定账户的用户目录内解析。
  const rgw_raw_obj& obj = rgwrados::account::get_users_obj(zone, account_id);
  int r = rgwrados::users::get(dpp, y, rados, obj, username, uid.id);
  // 用户名未能解析时不再尝试按空标识读取。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "failed to find account username " << username
        << ": " << cpp_strerror(r) << dendl;
    return r;
  }

  // 查到目录项后仍需加载主记录，失败不替换输出指针。
  std::unique_ptr<User> u = get_user(uid);
  r = u->load_user(dpp, y);
  // 目录命中并不保证用户主记录仍在。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "failed to load account user " << uid
        << ": " << cpp_strerror(r) << dendl;
    return r;
  }
  *user = std::move(u);
  return 0;
}

// 从账户用户目录读取资源数量。
int RadosStore::count_account_users(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view account_id,
                                    uint32_t& count)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  const rgw_raw_obj& obj = rgwrados::account::get_users_obj(zone, account_id);
  return rgwrados::account::resource_count(dpp, y, rados, obj, count);
}

// 按账户和路径枚举用户，分页标记取自目录层。
int RadosStore::list_account_users(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view account_id,
                                   std::string_view tenant,
                                   std::string_view path_prefix,
                                   std::string_view marker,
                                   uint32_t max_items,
                                   UserList& listing)
{
  // fetch the list of user ids from cls_user
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  const rgw_raw_obj& obj = rgwrados::account::get_users_obj(zone, account_id);
  std::vector<std::string> ids;
  // 先取得受条数限制的一页用户标识。
  int r = rgwrados::users::list(dpp, y, rados, obj, marker, path_prefix,
                                max_items, ids, listing.next_marker);
  if (r < 0) {
    return r;
  }

  // load the user metadata for each
  // 为每个标识补全租户后才能查询用户主记录。
  for (auto& id : ids) {
    rgw_user uid;
    uid.tenant = tenant;
    uid.id = std::move(id);

    RGWUserInfo info;
    r = ctl()->user->get_info_by_uid(dpp, uid, &info, y);
    // 目录残留项不计入结果，也不为它额外补取下一页。
    if (r == -ENOENT) {
      continue;
    }
    // 其余加载错误会使本页失败，之前已移入的用户仍在输出中。
    if (r < 0) {
      return r;
    }
    listing.users.push_back(std::move(info));
  }

  return 0;
}

// 以组标识加载组及其扩展属性，保留并发更新所需版本。
int RadosStore::load_group_by_id(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 std::string_view id,
                                 RGWGroupInfo& info, Attrs& attrs,
                                 RGWObjVersionTracker& objv)
{
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  ceph::real_time mtime_ignored;
  return rgwrados::group::read(dpp, y, *svc()->sysobj, zone, id,
                               info, attrs, mtime_ignored, objv);
}

// 在账户范围内按名称解析组，避免跨账户重名。
int RadosStore::load_group_by_name(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view account_id,
                                   std::string_view name,
                                   RGWGroupInfo& info, Attrs& attrs,
                                   RGWObjVersionTracker& objv)
{
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  return rgwrados::group::read_by_name(dpp, y, *svc()->sysobj, zone, account_id,
                                       name, info, attrs, objv);
}

// 保存组信息后才向元数据日志发布变更。
int RadosStore::store_group(const DoutPrefixProvider* dpp, optional_yield y,
                            const RGWGroupInfo& info, const Attrs& attrs,
                            RGWObjVersionTracker& objv, bool exclusive,
                            const RGWGroupInfo* old_info)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  ceph::real_time mtime = ceph::real_clock::now();
  // 传入旧记录、当前时间和版本，以便后端维护组及关联目录。
  int r = rgwrados::group::write(dpp, y, *svc()->sysobj, rados, zone, info,
                                 old_info, attrs, mtime, exclusive, objv);
  if (r < 0) {
    return r;
  }

  // 日志失败会返回错误，此时组记录已写入。
  return write_mdlog_entry(dpp, y, *svc()->mdlog, "group", info.id, objv);
}

// 先按版本移除组及关联信息，再发布删除记录。
int RadosStore::remove_group(const DoutPrefixProvider* dpp, optional_yield y,
                             const RGWGroupInfo& info,
                             RGWObjVersionTracker& objv)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  int r = rgwrados::group::remove(dpp, y, *svc()->sysobj, rados, zone, info, objv);
  // 组删除失败时不产生表示已完成的日志。
  if (r < 0) {
    return r;
  }

  // 仅对成功的删除记录完成状态。
  return write_mdlog_entry(dpp, y, *svc()->mdlog, "group", info.id, objv);
}

// 从组成员目录分页加载用户，不按用户路径筛选。
int RadosStore::list_group_users(const DoutPrefixProvider* dpp,
                                 optional_yield y,
                                 std::string_view tenant,
                                 std::string_view id,
                                 std::string_view marker,
                                 uint32_t max_items,
                                 UserList& listing)
{
  // fetch the list of user ids from cls_user
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  // 目录由组标识定位，租户只用于后续读取用户。
  const rgw_raw_obj& obj = rgwrados::group::get_users_obj(zone, id);
  const std::string path_prefix; // empty
  std::vector<std::string> ids;
  // 下一页标记由成员目录返回，独立于主记录读取结果。
  int r = rgwrados::users::list(dpp, y, rados, obj, marker, path_prefix,
                                max_items, ids, listing.next_marker);
  if (r < 0) {
    return r;
  }

  // load the user metadata for each
  // 对每个成员补全租户，逐项加载用户信息。
  for (auto& id : ids) {
    rgw_user uid;
    uid.tenant = tenant;
    uid.id = std::move(id);

    RGWUserInfo info;
    r = ctl()->user->get_info_by_uid(dpp, uid, &info, y);
    // 成员主记录已删除时略过，其他负值直接上送。
    if (r == -ENOENT) {
      continue;
    }
    if (r < 0) {
      return r;
    }
    listing.users.push_back(std::move(info));
  }

  return 0;
}

// 在指定账户的组目录上统计组数。
int RadosStore::count_account_groups(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     std::string_view account_id,
                                     uint32_t& count)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  const rgw_raw_obj& obj = rgwrados::account::get_groups_obj(zone, account_id);
  return rgwrados::account::resource_count(dpp, y, rados, obj, count);
}

// 先按路径列举账户中的组，再将有效组详情加入结果。
int RadosStore::list_account_groups(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view account_id,
                                    std::string_view path_prefix,
                                    std::string_view marker,
                                    uint32_t max_items,
                                    GroupList& listing)
{
  // fetch the list of group ids from cls_user
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  const rgw_raw_obj& obj = rgwrados::account::get_groups_obj(zone, account_id);
  std::vector<std::string> ids;
  // 页大小和续页标记均针对组标识列表。
  int r = rgwrados::groups::list(dpp, y, rados, obj, marker, path_prefix,
                                 max_items, ids, listing.next_marker);
  // 枚举失败不能继续依据不完整的组标识集合查详情。
  if (r < 0) {
    return r;
  }

  // load the group metadata for each
  // 主记录逐个读取，仅组信息会被移入输出。
  for (auto& id : ids) {
    RGWGroupInfo info;
    Attrs attrs;
    ceph::real_time mtime_ignored;
    RGWObjVersionTracker objv;
    r = rgwrados::group::read(dpp, y, *svc()->sysobj, zone, id,
                              info, attrs, mtime_ignored, objv);
    // 组若在两次读取间消失则跳过，其他失败不推进到后续组。
    if (r == -ENOENT) {
      continue;
    }
    if (r < 0) {
      return r;
    }
    listing.groups.push_back(std::move(info));
  }

  return 0;
}

// 创建尚未关联具体桶的对象句柄。
std::unique_ptr<Object> RadosStore::get_object(const rgw_obj_key& k)
{
  return std::make_unique<RadosObject>(this, k);
}

// 复用已知的桶信息构造句柄，避免重新读取实例。
std::unique_ptr<Bucket> RadosStore::get_bucket(const RGWBucketInfo& i)
{
  /* Don't need to fetch the bucket info, use the provided one */
  return std::make_unique<RadosBucket>(this, i);
}

// 先设置输出句柄再加载桶，调用方须检查返回值判断是否可用。
int RadosStore::load_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                            std::unique_ptr<Bucket>* bucket, optional_yield y)
{
  *bucket = std::make_unique<RadosBucket>(this, b);
  return (*bucket)->load_bucket(dpp, y);
}

// 由区域服务判断本地是否负责主元数据写入。
bool RadosStore::is_meta_master()
{
  return svc()->zone->is_meta_master();
}

// 将调用方序号转换为带区域信息的唯一标识。
std::string RadosStore::zone_unique_id(uint64_t unique_num)
{
  return svc()->zone_utils->unique_id(unique_num);
}

// 用区域服务的事务格式生成请求跟踪标识。
std::string RadosStore::zone_unique_trans_id(const uint64_t unique_num)
{
  return svc()->zone_utils->unique_trans_id(unique_num);
}

// 按标识查询区域组配置，成功后包装成存储抽象层句柄。
int RadosStore::get_zonegroup(const std::string& id,
			      std::unique_ptr<ZoneGroup>* zonegroup)
{
  ZoneGroup* zg;
  RGWZoneGroup rzg;
  // 配置查询失败时不替换调用方已有的区域组。
  int r = svc()->zone->get_zonegroup(id, rzg);
  if (r < 0)
    return r;

  zg = new RadosZoneGroup(this, rzg);
  if (!zg)
    return -ENOMEM;

  zonegroup->reset(zg);
  return 0;
}

// 从区域服务列举区域标识，范围不限于当前区域组对象。
int RadosStore::list_all_zones(const DoutPrefixProvider* dpp, std::list<std::string>& zone_ids)
{
  return svc()->zone->list_zones(dpp, zone_ids);
}

int RadosStore::cluster_stat(RGWClusterStat& stats)
{
  rados_cluster_stat_t rados_stats;
  int ret;

  ret = rados->get_rados_handle()->cluster_stat(rados_stats);
  if (ret < 0)
    return ret;

  stats.kb = rados_stats.kb;
  stats.kb_used = rados_stats.kb_used;
  stats.kb_avail = rados_stats.kb_avail;
  stats.num_objects = rados_stats.num_objects;

  return ret;
}

// 为生命周期任务提供共享当前存储连接的后端。
std::unique_ptr<Lifecycle> RadosStore::get_lifecycle(void)
{
  return std::make_unique<RadosLifecycle>(this);
}

// 构造恢复队列接口，分片的打开留到初始化阶段。
std::unique_ptr<Restore> RadosStore::get_restore(void)	
{
  return std::make_unique<RadosRestore>(this);
}

// 由底层过期对象处理器消费到期任务并返回处理状态。
bool RadosStore::process_expired_objects(const DoutPrefixProvider *dpp,
	       				 optional_yield y)
{
  return getRados()->process_expired_objects(dpp, y);
}

// 从请求状态和单个事件构造通知，保留可选源对象及名称。
std::unique_ptr<Notification> RadosStore::get_notification(
  rgw::sal::Object* obj, rgw::sal::Object* src_obj, req_state* s, rgw::notify::EventType event_type, optional_yield y, const std::string* object_name)
{
  return std::make_unique<RadosNotification>(s, this, obj, src_obj, s, event_type, y, object_name);
}

// 无需完整请求状态时由调用者显式提供桶、身份和事件列表。
std::unique_ptr<Notification> RadosStore::get_notification(
    const DoutPrefixProvider* dpp,
    rgw::sal::Object* obj,
    rgw::sal::Object* src_obj,
    const rgw::notify::EventTypeList& event_types,
    rgw::sal::Bucket* _bucket,
    std::string& _user_id,
    std::string& _user_tenant,
    std::string& _req_id,
    optional_yield y) {
  return std::make_unique<RadosNotification>(dpp, this, obj, src_obj,
                                             event_types, _bucket, _user_id,
                                             _user_tenant, _req_id, y);
}

// 旧版主题按租户共用一个系统对象。
std::string RadosStore::topics_oid(const std::string& tenant) const {
  return pubsub_oid_prefix + tenant;
}

// 从日志池读取租户整张主题表及其版本。
int RadosStore::read_topics(const std::string& tenant, rgw_pubsub_topics& topics, RGWObjVersionTracker* objv_tracker,
        optional_yield y, const DoutPrefixProvider *dpp) {
  bufferlist bl;
  const int ret = rgw_get_system_obj(svc()->sysobj,
                               svc()->zone->get_zone_params().log_pool,
                               topics_oid(tenant),
                               bl,
                               objv_tracker,
                               nullptr, y, dpp, nullptr);
  // 存储层错误直接返回，只有读成功才尝试解码。
  if (ret < 0) {
    return ret;
  }

  auto iter = bl.cbegin();
  try {
    decode(topics, iter);
  // 内容损坏按输入输出错误上送。
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 20) << " failed to decode topics from oid: " << topics_oid(tenant) <<
      ". error: " << err.what() << dendl;
    return -EIO;
  }

  return 0;
}

// 只探测旧版主题表的存在状态，无需解码内容。
int RadosStore::stat_topics_v1(const std::string& tenant, optional_yield y, const DoutPrefixProvider *dpp) {
  return rgw_stat_system_obj(dpp, svc()->sysobj, svc()->zone->get_zone_params().log_pool, topics_oid(tenant), nullptr, nullptr, nullptr, y, nullptr);
}

// 将整个旧版主题表编码后按版本写入，允许覆盖。
int RadosStore::write_topics(const std::string& tenant, const rgw_pubsub_topics& topics, RGWObjVersionTracker* objv_tracker,
	optional_yield y, const DoutPrefixProvider *dpp) {
  bufferlist bl;
  encode(topics, bl);

  return rgw_put_system_obj(dpp, svc()->sysobj,
      svc()->zone->get_zone_params().log_pool,
      topics_oid(tenant),
      bl, false, objv_tracker, real_time(), y);
}

// 按租户键和版本移除旧版主题表。
int RadosStore::remove_topics(const std::string& tenant, RGWObjVersionTracker* objv_tracker,
        optional_yield y, const DoutPrefixProvider *dpp) {
  return rgw_delete_system_obj(dpp, svc()->sysobj,
      svc()->zone->get_zone_params().log_pool,
      topics_oid(tenant),
      objv_tracker, y);
}

// 新版以单个主题为读取单位，使用主题元数据缓存。
int RadosStore::read_topic_v2(const std::string& topic_name,
                              const std::string& tenant,
                              rgw_pubsub_topic& topic,
                              RGWObjVersionTracker* objv_tracker,
                              optional_yield y,
                              const DoutPrefixProvider* dpp)
{
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  // 租户与主题名一起构成独立元数据键。
  const std::string key = get_topic_metadata_key(tenant, topic_name);
  return rgwrados::topic::read(dpp, y, *svc()->sysobj, svc()->cache,
                               zone, key, topic, *ctl()->meta.topic_cache,
                               nullptr, objv_tracker);
}

// 新版主题写入由主题层接收排他标志、版本和日志服务。
int RadosStore::write_topic_v2(const rgw_pubsub_topic& topic, bool exclusive,
                               RGWObjVersionTracker& objv_tracker,
                               optional_yield y,
                               const DoutPrefixProvider* dpp)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  return rgwrados::topic::write(dpp, y, *svc()->sysobj, svc()->mdlog, rados,
                                zone, topic, objv_tracker, {}, exclusive);
}

// 按租户及名称删除单个主题，传入版本以约束目标记录。
int RadosStore::remove_topic_v2(const std::string& topic_name,
                                const std::string& tenant,
                                RGWObjVersionTracker& objv_tracker,
                                optional_yield y,
                                const DoutPrefixProvider* dpp)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  return rgwrados::topic::remove(dpp, y, *svc()->sysobj, svc()->mdlog,
                                 rados, zone, tenant, topic_name, objv_tracker);
}

// 在账户主题目录上分页，直接返回主题列表和续页标记。
int RadosStore::list_account_topics(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view account_id,
                                    std::string_view marker,
                                    uint32_t max_items,
                                    TopicList& listing)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  const rgw_raw_obj& obj = rgwrados::account::get_topics_obj(zone, account_id);
  return rgwrados::topics::list(dpp, y, rados, obj, marker, max_items,
                                listing.topics, listing.next_marker);
}

// 在通知池登记持久化主题队列。
int RadosStore::add_persistent_topic(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     const std::string& topic_queue)
{
  return rgw::notify::add_persistent_topic(
      dpp, getRados()->get_notif_pool_ctx(), topic_queue, y);
}

// 从通知池解除持久化队列，不在这里修改桶通知属性。
int RadosStore::remove_persistent_topic(const DoutPrefixProvider* dpp,
                                        optional_yield y,
                                        const std::string& topic_queue)
{
  return rgw::notify::remove_persistent_topic(
      dpp, getRados()->get_notif_pool_ctx(), topic_queue, y);
}

// 逐个解除主题对桶的引用，尽量处理完所有不同主题。
int RadosStore::remove_bucket_mapping_from_topics(
    const rgw_pubsub_bucket_topics& bucket_topics,
    const std::string& bucket_key,
    optional_yield y,
    const DoutPrefixProvider* dpp) {
  // remove the bucket name from  the topic-bucket omap for each topic
  // subscribed.
  std::unordered_set<std::string> topics_mapping_to_remove;
  int ret = 0;
  for (const auto& [_, topic_filter] : bucket_topics.topics) {
    // 多个过滤规则可指向同一主题，同名只尝试一次。
    if (!topics_mapping_to_remove.insert(topic_filter.topic.name).second) {
      continue;  // already removed.
    }
    // 传入删除方向，单项失败后继续并保留最后一个错误。
    int op_ret = update_bucket_topic_mapping(topic_filter.topic, bucket_key,
                                             /*add_mapping=*/false, y, dpp);
    if (op_ret < 0) {
      ret = op_ret;
    }
  }
  return ret;
}

// 按主题元数据键更新主题到桶的反向映射。
int RadosStore::update_bucket_topic_mapping(const rgw_pubsub_topic& topic,
                                            const std::string& bucket_key,
                                            bool add_mapping,
                                            optional_yield y,
                                            const DoutPrefixProvider* dpp) {
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  const std::string key = get_topic_metadata_key(topic);
  int ret = 0;
  // 新增时挂入桶键，撤销时只摘掉这一项。
  if (add_mapping) {
    ret = rgwrados::topic::link_bucket(dpp, y, rados, zone, key, bucket_key);
  } else {
    ret = rgwrados::topic::unlink_bucket(dpp, y, rados, zone, key, bucket_key);
  }
  // 关联或解绑出错时保留主题层的错误码。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to " << (add_mapping ? "add" : "remove")
                      << " topic bucket mapping for bucket: " << bucket_key
                      << " and topic: " << topic.name << " with ret:" << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << "Successfully " << (add_mapping ? "added" : "removed")
                     << " topic bucket mapping for bucket: " << bucket_key
                     << " and topic: " << topic.name << dendl;
  return ret;
}

// 分页收集订阅该主题的所有桶键。
int RadosStore::get_bucket_topic_mapping(const rgw_pubsub_topic& topic,
                                         std::set<std::string>& bucket_keys,
                                         optional_yield y,
                                         const DoutPrefixProvider* dpp)
{
  librados::Rados& rados = *getRados()->get_rados_handle();
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  const std::string key = get_topic_metadata_key(topic);
  constexpr int max_chunk = 1024;
  std::string marker;

  // 每轮最多取一千零二十四项，复用输出标记直到为空。
  do {
    int ret = rgwrados::topic::list_buckets(dpp, y, rados, zone, key, marker,
                                            max_chunk, bucket_keys, marker);
    // 某页失败直接返回，集合已有的桶键不会清空。
    if (ret < 0) {
      ldpp_dout(dpp, 1)
          << "ERROR: failed to read bucket topic mapping object for topic: "
          << topic.name << ", ret= " << ret << dendl;
      return ret;
    }
  } while (!marker.empty());

  return 0;
}

// 按池和物理对象名删除，调用者负责上层索引语义。
int RadosStore::delete_raw_obj(const DoutPrefixProvider *dpp, const rgw_raw_obj& obj, optional_yield y)
{
  return rados->delete_raw_obj(dpp, obj, y);
}

// 结合放置规则把逻辑对象转换为可直接操作的物理位置。
void RadosStore::get_raw_obj(const rgw_placement_rule& placement_rule, const rgw_obj& obj, rgw_raw_obj* raw_obj)
{
    rados->obj_to_raw(placement_rule, obj, raw_obj);
}

// 从实际数据池查询单块允许的最大字节数。
int RadosStore::get_raw_chunk_size(const DoutPrefixProvider* dpp, const rgw_raw_obj& obj, uint64_t* chunk_size)
{
  return rados->get_max_chunk_size(obj.pool, chunk_size, dpp);
}

// 以当前区域组配置构造本地区域句柄并移交区域组所有权。
int RadosStore::initialize(CephContext *cct, const DoutPrefixProvider *dpp)
{
  std::unique_ptr<ZoneGroup> zg =
    std::make_unique<RadosZoneGroup>(this, svc()->zone->get_zonegroup());
  zone = make_unique<RadosZone>(this, std::move(zg));
  return 0;
}

// 将按用户和桶聚合的用量批次交给后端记录。
int RadosStore::log_usage(const DoutPrefixProvider *dpp, map<rgw_user_bucket, RGWUsageBatch>& usage_info, optional_yield y)
{
    return rados->log_usage(dpp, usage_info, y);
}

// 向区域日志池异步追加操作记录，缺池时尝试补建。
int RadosStore::log_op(const DoutPrefixProvider *dpp, std::string& oid, bufferlist& bl)
{
  rgw_raw_obj obj(svc()->zone->get_zone_params().log_pool, oid);

  // 提交长度取缓冲区字节数，返回值反映追加提交状态。
  int ret = rados->append_async(dpp, obj, bl.length(), bl);
  // 只有缺失错误触发建池，建池失败直接返回。
  if (ret == -ENOENT) {
    ret = rados->create_pool(dpp, svc()->zone->get_zone_params().log_pool);
    if (ret < 0)
      return ret;
    // retry
    // 建池成功后只重试一次原始追加。
    ret = rados->append_async(dpp, obj, bl.length(), bl);
  }

  return ret;
}

// 将守护进程类型和元数据交给集群服务映射。
int RadosStore::register_to_service_map(const DoutPrefixProvider *dpp, const std::string& daemon_type,
					   const map<std::string, std::string>& meta)
{
  return rados->register_to_service_map(dpp, daemon_type, meta);
}

// 分别从配额服务取得桶和用户的配额配置。
void RadosStore::get_quota(RGWQuota& quota)
{
    quota.bucket_quota = svc()->quota->get_bucket_quota();
    quota.user_quota = svc()->quota->get_user_quota();
}

// 从当前周期配置读取桶、用户、匿名请求和账户四种限速。
void RadosStore::get_ratelimit(RGWRateLimitInfo& bucket_ratelimit, RGWRateLimitInfo& user_ratelimit, RGWRateLimitInfo& account_ratelimit, RGWRateLimitInfo& anon_ratelimit)
{
  bucket_ratelimit = svc()->zone->get_current_period().get_config().bucket_ratelimit;
  user_ratelimit = svc()->zone->get_current_period().get_config().user_ratelimit;
  anon_ratelimit = svc()->zone->get_current_period().get_config().anon_ratelimit;
  account_ratelimit = svc()->zone->get_current_period().get_config().account_ratelimit;
}

// 将整批桶及目标启用状态交给底层更新。
int RadosStore::set_buckets_enabled(const DoutPrefixProvider* dpp, vector<rgw_bucket>& buckets, bool enabled, optional_yield y)
{
    return rados->set_buckets_enabled(buckets, enabled, dpp, y);
}

// 按可选区域与桶范围解析同步策略处理器。
int RadosStore::get_sync_policy_handler(const DoutPrefixProvider* dpp,
					   std::optional<rgw_zone_id> zone,
					   std::optional<rgw_bucket> bucket,
					   RGWBucketSyncPolicyHandlerRef* phandler,
					   optional_yield y)
{
  return ctl()->bucket->get_sync_policy_handler(zone, bucket, phandler, y, dpp);
}

// 以来源区域为键借用对应的数据同步状态管理器。
RGWDataSyncStatusManager* RadosStore::get_data_sync_manager(const rgw_zone_id& source_zone)
{
  return rados->get_data_sync_manager(source_zone);
}

// 空用户和空桶名表示按时间范围跨用户分页读取用量。
int RadosStore::read_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch,
				  uint32_t max_entries, bool* is_truncated,
				  RGWUsageIter& usage_iter,
				  map<rgw_user_bucket, rgw_usage_log_entry>& usage)
{
  rgw_user uid;
  std::string bucket_name;

  return rados->read_usage(dpp, uid, bucket_name, start_epoch, end_epoch, max_entries,
			   is_truncated, usage_iter, usage);
}

// 清理指定时间段的全局用量，不附加用户和桶过滤条件。
int RadosStore::trim_all_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y)
{
  rgw_user uid;
  std::string bucket_name;

  return rados->trim_usage(dpp, uid, bucket_name, start_epoch, end_epoch, y);
}

// 通过配置键服务将指定名称的值读取到调用方缓冲区。
int RadosStore::get_config_key_val(std::string name, bufferlist* bl)
{
  return svc()->config_key->get(name, true, bl);
}

// 按元数据类别和起始标记创建遍历句柄。
int RadosStore::meta_list_keys_init(const DoutPrefixProvider *dpp, const std::string& section, const std::string& marker, void** phandle)
{
  return ctl()->meta.mgr->list_keys_init(dpp, section, marker, phandle);
}

// 复用遍历句柄取至多指定数量的键，并回填是否截断。
int RadosStore::meta_list_keys_next(const DoutPrefixProvider *dpp, void* handle, int max, list<std::string>& keys, bool* truncated)
{
  return ctl()->meta.mgr->list_keys_next(dpp, handle, max, keys, truncated);
}

// 遍历结束后由元数据管理器释放句柄状态。
void RadosStore::meta_list_keys_complete(void* handle)
{
  ctl()->meta.mgr->list_keys_complete(handle);
}

// 在释放句柄前提取当前续页位置。
std::string RadosStore::meta_get_marker(void* handle)
{
  return ctl()->meta.mgr->get_marker(handle);
}

// 让元数据管理器按完整键选择具体删除处理器。
int RadosStore::meta_remove(const DoutPrefixProvider* dpp, std::string& metadata_key, optional_yield y)
{
  return ctl()->meta.mgr->remove(metadata_key, y, dpp);
}

// 阻塞等待数据变更日志服务关闭。
void RadosStore::shutdown(void) {
  svc()->datalog_rados->blocking_shutdown();
  return;
}

// 仅在持有底层存储实例时执行最终清理。
void RadosStore::finalize(void)
{
  if (rados)
    rados->finalize();
}

// 将用户、桶及元数据等管理资源挂接到网关路由。
void RadosStore::register_admin_apis(RGWRESTMgr* mgr)
{
  mgr->register_resource("user", new RGWRESTMgr_User);
  mgr->register_resource("bucket", new RGWRESTMgr_Bucket);
#ifdef WITH_RADOSGW_LANCEDB
  mgr->register_resource("vectorbucket", new RGWRESTMgr_VectorBucket);
#endif
  /*Registering resource for /admin/metadata */
  mgr->register_resource("metadata", new RGWRESTMgr_Metadata);
  mgr->register_resource("log", new RGWRESTMgr_Log);
  /* XXX These may become global when cbodley is done with his zone work */
  mgr->register_resource("config", new RGWRESTMgr_Config);
  mgr->register_resource("realm", new RGWRESTMgr_Realm);
  mgr->register_resource("ratelimit", new RGWRESTMgr_Ratelimit);
  mgr->register_resource("dedup", new RGWRESTMgr_Dedup);
}

// 将脚本管理器绑定到当前存储和指定的包管理路径。
std::unique_ptr<LuaManager> RadosStore::get_lua_manager(const std::string& luarocks_path)
{
  return std::make_unique<RadosLuaManager>(this, luarocks_path);
}

// 用身份、信任策略、会话时长和标签构造待保存角色。
std::unique_ptr<RGWRole> RadosStore::get_role(std::string name,
					      std::string tenant,
					      rgw_account_id account_id,
					      std::string path,
					      std::string trust_policy,
					      std::string description,
					      std::string max_session_duration_str,
                std::multimap<std::string,std::string> tags)
{
  return std::make_unique<RadosRole>(this, name, tenant, std::move(account_id), path, trust_policy, std::move(description), max_session_duration_str, tags);
}

// 已知角色标识时只建立句柄，详情可随后读取。
std::unique_ptr<RGWRole> RadosStore::get_role(std::string id)
{
  return std::make_unique<RadosRole>(this, id);
}

// 用现有角色快照初始化句柄，省去按标识查询。
std::unique_ptr<RGWRole> RadosStore::get_role(const RGWRoleInfo& info)
{
  return std::make_unique<RadosRole>(this, info);
}

// 在租户范围按路径过滤角色并返回下一页标记。
int RadosStore::list_roles(const DoutPrefixProvider *dpp,
			   optional_yield y,
			   const std::string& tenant,
			   const std::string& path_prefix,
			   const std::string& marker,
			   uint32_t max_items,
			   RoleList& listing)
{
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  return rgwrados::role::list_tenant(dpp, y, *svc()->sysobj, zone,
                                     tenant, marker, max_items, path_prefix,
                                     listing.roles, listing.next_marker);
}

// 以当前时间写入身份提供者配置，支持排他创建和版本校验。
int RadosStore::store_oidc_provider(const DoutPrefixProvider *dpp,
                                    optional_yield y,
                                    const RGWOIDCProviderInfo& info,
                                    bool exclusive,
                                    RGWObjVersionTracker* objv_tracker)
{
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  return rgwrados::oidc::write(
      dpp, y, *svc()->sysobj, svc()->mdlog, *getRados()->get_rados_handle(),
      zone, info, ceph::real_clock::now(), exclusive, objv_tracker);
}

// 用账户和地址共同定位身份提供者，按需取得记录版本。
int RadosStore::load_oidc_provider(const DoutPrefixProvider *dpp,
                                   optional_yield y,
                                   std::string_view account,
                                   std::string_view url,
                                   RGWOIDCProviderInfo& info,
                                   RGWObjVersionTracker* objv_tracker)
{
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  return rgwrados::oidc::read(
      dpp, y, *svc()->sysobj, zone, account, url, info,
      nullptr, objv_tracker);
}

// 委托身份提供者后端移除配置并处理元数据日志。
int RadosStore::delete_oidc_provider(const DoutPrefixProvider *dpp,
                                     optional_yield y,
                                     std::string_view account,
                                     std::string_view url)
{
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  return rgwrados::oidc::remove(dpp, y, *svc()->sysobj, svc()->mdlog,
                                *getRados()->get_rados_handle(), zone,
                                account, url);
}

// 汇集指定租户可用的身份提供者记录。
int RadosStore::get_oidc_providers(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   std::string_view tenant,
                                   vector<RGWOIDCProviderInfo>& providers)
{
  const RGWZoneParams& zone = svc()->zone->get_zone_params();
  return rgwrados::oidc::list(dpp, y, *svc()->sysobj,
                              *getRados()->get_rados_handle(),
                              zone, tenant, providers);
}

// 为追加写保留请求位置和当前计费大小的输出位置。
std::unique_ptr<Writer> RadosStore::get_append_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  const std::string& unique_tag,
				  uint64_t position,
				  uint64_t *cur_accounted_size)
{
  // 复用目标桶布局和对象上下文，后续准备阶段据此核验追加位置。
  RGWBucketInfo& bucket_info = obj->get_bucket()->get_info();
  RGWObjectCtx& obj_ctx = static_cast<RadosObject*>(obj)->get_ctx();
  // 按配置的字节窗口限制异步写入，把节流器交给追加写入器。
  auto aio = rgw::make_throttle(ctx()->_conf->rgw_put_obj_min_window_size, y);
  return std::make_unique<RadosAppendWriter>(dpp, y,
				 bucket_info, obj_ctx, obj->get_obj(),
				 this, std::move(aio), owner,
				 ptail_placement_rule,
				 unique_tag, position,
				 cur_accounted_size, obj->get_trace());
}

// 普通整对象写从这里取得原子写入器，构造本身不会发布对象名。
std::unique_ptr<Writer> RadosStore::get_atomic_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t olh_epoch,
				  const std::string& unique_tag)
{
  // 从已绑定桶的目标对象取得布局与本次请求共享的状态缓存。
  RGWBucketInfo& bucket_info = obj->get_bucket()->get_info();
  RGWObjectCtx& obj_ctx = static_cast<RadosObject*>(obj)->get_ctx();
  // 用写窗口字节数和协程上下文创建本次写入的异步节流器。
  auto aio = rgw::make_throttle(ctx()->_conf->rgw_put_obj_min_window_size, y);
  // 写入器独占节流器，处理器借用它和对象上下文，析构时先处理未完成的写入。
  return std::make_unique<RadosAtomicWriter>(dpp, y,
				 bucket_info, obj_ctx, obj->get_obj(),
				 this, std::move(aio), owner,
				 ptail_placement_rule,
				 olh_epoch, unique_tag, obj->get_trace());
}

// 由当前区域的放置配置决定写入使用的压缩类型。
const std::string& RadosStore::get_compression_type(const rgw_placement_rule& rule)
{
      return svc()->zone->get_zone_params().get_compression_type(rule);
}

// 在本区域参数中校验目标放置规则。
bool RadosStore::valid_placement(const rgw_placement_rule& rule)
{
  return svc()->zone->get_zone_params().valid_placement(rule);
}

// 结合桶布局和对象键打开头对象所在池的操作上下文。
int RadosStore::get_obj_head_ioctx(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const rgw_obj& obj, librados::IoCtx* ioctx)
{
  return rados->get_obj_head_ioctx(dpp, bucket_info, obj, ioctx);
}

// 先构造向量桶句柄，再从其专属控制器读取实例。
int RadosStore::load_vector_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                            std::unique_ptr<VectorBucket>* bucket, optional_yield y) {
  *bucket = std::make_unique<RadosVectorBucket>(this, b);
  return (*bucket)->load_bucket(dpp, y);
}

// 在所有者的向量桶目录中分页，用传入的命名空间补全桶键。
int RadosStore::list_vector_buckets(const DoutPrefixProvider* dpp,
			     const rgw_owner& owner, const std::string& ns,
			     const std::string& marker, const std::string& end_marker,
			     uint64_t max, BucketList& listing,
			     optional_yield y) {
  librados::Rados& rados = *getRados()->get_rados_handle();
  // 根据所有者类型选择向量桶目录，不混入普通桶。
  const rgw_raw_obj& obj = get_owner_vector_buckets_obj(svc()->user, svc()->zone, owner);

  // the namespace takes the place of the tenant in the keys of the vector buckets
  // 复用通用桶目录分页接口，此处不额外加载统计。
  return rgwrados::buckets::list(dpp, y, rados, obj, ns,
                                    marker, end_marker, max, listing);
}

// 只释放句柄自己拥有的上下文，借用的上下文由外部管理。
RadosObject::~RadosObject()
{
  if (rados_ctx_owned)
    delete rados_ctx;
}

// 以对象所在分片最早保留的索引日志估计同步是否已越过修改时间。
bool RadosObject::is_sync_completed(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    const ceph::real_time& obj_mtime)
{
  const auto& bucket_info = get_bucket()->get_info();
  // 无索引桶缺乏判断依据，保守返回未完成。
  if (bucket_info.is_indexless()) {
    ldpp_dout(dpp, 0) << "ERROR: Trying to check object replication status for object in an indexless bucket. obj=" << get_key() << dendl;
    return false;
  }

  // 取日志布局队首的代次，用该代次的分片数计算位置。
  const auto& log_layout = bucket_info.layout.logs.front();
  const uint32_t shard_count = num_shards(log_layout);

  std::string marker;
  bool truncated;
  list<rgw_bi_log_entry> entries;

  // 只读对象键对应分片从空标记开始的第一条日志。
  const int shard_id = RGWSI_BucketIndex_RADOS::bucket_shard_index(get_key(), shard_count);

  int ret = store->svc()->bilog_rados->log_list(dpp, y, bucket_info, log_layout, shard_id,
    marker, 1, entries, &truncated);

  // 查询失败不能据此认定已经同步。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: Failed to retrieve bilog info for obj=" << get_key() << dendl;
    return false;
  }

  // 分片已无日志时视为完成。
  if (entries.empty()) {
    return true;
  }

  const rgw_bi_log_entry& earliest_marker = entries.front();
  // 最早时间必须严格晚于对象修改时间，相等仍返回未完成。
  return earliest_marker.timestamp > obj_mtime;
} /* is_sync_completed */

// 从成品对象的清单枚举逻辑分段，逐段回调而非逐条带返回。
int RadosObject::list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			   int max_parts, int marker, int* next_marker,
			   bool* truncated, list_parts_each_t&& each_func,
			   optional_yield y)
{
  int ret{0};

  /* require an object with a manifest, so call to get_obj_state() must precede this */
  // 调用前必须加载对象状态和清单，否则拒绝枚举。
  if (! manifest) {
    return -EINVAL;
  }

  RGWObjManifest::obj_iterator end = manifest->obj_end(dpp);
  // 终点分段号为零表示普通对象，没有分段可返回。
  if (end.get_cur_part_id() == 0) { // not multipart
    ldpp_dout(dpp, 20) << __func__ << " object does not have a multipart manifest"
		       << dendl;
    return 0;
  }

  auto end_part_id = end.get_cur_part_id();
  // 单段保留计数一，其他情况扣除清单终点占用的编号。
  auto parts_count = (end_part_id == 1) ? 1 : end_part_id - 1;
  // 标记已越过可返回范围时按空页成功。
  if (marker > (parts_count - 1)) {
    return 0;
  }

  RGWObjManifest::obj_iterator part_iter = manifest->obj_begin(dpp);

  // 非零标记表示已处理的位置，尝试从下一段开始。
  if (marker != 0) {
    ldpp_dout_fmt(dpp, 20,
		  "{} seeking to part #{} in the object manifest",
		  __func__, marker);

    part_iter  = manifest->obj_find_part(dpp, marker + 1);

    // 未找到目标分段也按空结果结束。
    if (part_iter == end) {
      ldpp_dout_fmt(dpp, 5,
		    "{} failed to find part #{} in the object manifest",
		    __func__, marker + 1);
      return 0;
    }
  }

  RGWObjectCtx& obj_ctx = get_ctx();
  RGWBucketInfo& bucket_info = get_bucket()->get_info();

  Object::Part obj_part{};
  // 清单按物理条带推进，同一逻辑段只取首个位置。
  for (; part_iter != manifest->obj_end(dpp); ++part_iter) {

    /* we're only interested in the first object in each logical part */
    auto cur_part_id = part_iter.get_cur_part_id();
    // 已回调过的段号不重复计入页大小。
    if (cur_part_id == obj_part.part_number) {
      continue;
    }

    // 遇到下一段时没有剩余名额才标记截断。
    if (max_parts < 1) {
      *truncated = true;
      break;
    }

    /* get_part_obj_state alters the passed manifest** to point to a part
     * manifest, which we don't want to leak out here */
    // 用局部指针接收分段清单，保留外层成品清单。
    RGWObjManifest* obj_m = manifest;
    RGWObjState* astate;
    bool part_prefetch = false;
    // 关闭正文预取，只需分段状态中的大小和校验属性。
    ret = RGWRados::get_part_obj_state(dpp, y, store->getRados(), bucket_info, &obj_ctx,
				       obj_m, cur_part_id, &parts_count,
				       nullptr, part_prefetch, &astate, &obj_m);

    // 读段出错停止迭代，已送出的回调不会撤回。
    if (ret < 0) {
      ldpp_dout_fmt(dpp, 4,
		    "{} get_part_obj_state() failed ret={}",
		    __func__, ret);
      break;
    }

    obj_part.part_number = part_iter.get_cur_part_id();
    // 返回分段的计费字节数，可能与物理长度不同。
    obj_part.part_size = astate->accounted_size;

    // 有校验属性时才更新复用的分段结构中的校验值。
    if (auto iter = astate->attrset.find(RGW_ATTR_CKSUM);
	iter != astate->attrset.end()) {
          try {
	    rgw::cksum::Cksum part_cksum;
	    auto ck_iter = iter->second.cbegin();
	    part_cksum.decode(ck_iter);
	    obj_part.cksum = std::move(part_cksum);
	  // 解码异常仅记录，仍会调用当前段的回调。
	  } catch (buffer::error& err) {
	    ldpp_dout_fmt(dpp, 4,
			  "WARN: {} could not decode stored cksum, "
			  "caught buffer::error",
			  __func__);
	  }
    }

    // 先交付本段，再按已返回段数推进标记并扣减额度。
    each_func(obj_part);
    *next_marker = ++marker;
    --max_parts;
  } /* each part */
  
  return ret;
} /* RadosObject::list_parts */

// 加载对象状态及清单，可选择跟随逻辑头解析当前版本。
int RadosObject::load_obj_state(const DoutPrefixProvider* dpp, optional_yield y, bool follow_olh)
{
  RGWObjState *pstate{nullptr};

  // 后端从对象上下文取得状态指针并回填清单。
  int ret = store->getRados()->get_obj_state(dpp, rados_ctx, bucket->get_info(), get_obj(), &pstate, &manifest, follow_olh, y);
  // 加载失败时不复制完整状态，只有缺失分支提取删除标志。
  if (ret < 0) {
    // 找不到对象时仍保留删除标记信息，便于上层解释缺失。
    if (ret == -ENOENT) {
      state.is_dm = pstate->is_dm;
    }
    return ret;
  }

  /* Don't overwrite obj, atomic, or prefetch */
  // 保存请求选择的键、原子写及预取设置，避免被缓存快照覆盖。
  rgw_obj obj = get_obj();
  bool is_atomic = state.is_atomic;
  bool prefetch_data = state.prefetch_data;

  // 复制底层状态后恢复上述请求局部设置。
  state = *pstate;

  state.obj = obj;
  state.is_atomic = is_atomic;
  state.prefetch_data = prefetch_data;
  return ret;
}

// 仅在逻辑头存在待决属性时推进版本关联。
int RadosObject::update_olh(const DoutPrefixProvider* dpp, optional_yield y, uint32_t flags)
{
  RGWObjState* s = nullptr;
  // 查询逻辑头本身，不能先跟随到它指向的数据版本。
  int r = store->getRados()->get_obj_state(dpp, rados_ctx, bucket->get_info(), get_obj(),
                                           &s, nullptr, false, y);
  // 逻辑头状态读取失败不能按没有待决操作处理。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to read olh state for obj=" << get_key()
                      << ": " << cpp_strerror(-r) << dendl;
    return r;
  }
  // 普通对象没有逻辑头日志需要应用。
  if (!s->is_olh) {
    return 0;
  }
  // 在有序属性表定位前缀下界，还要核对命中键确实带此前缀。
  auto iter = s->attrset.lower_bound(RGW_ATTR_OLH_PENDING_PREFIX);
  if (iter == s->attrset.end() ||
      !boost::algorithm::starts_with(iter->first, RGW_ATTR_OLH_PENDING_PREFIX)) {
    return 0;
  }
  // 是否记录操作由标志位决定，更新交给底层逻辑头处理器。
  r = store->getRados()->update_olh(dpp, *rados_ctx, s, bucket->get_info(), get_obj(), y,
                                    nullptr, false, flags & FLAG_LOG_OP);
  // 并发更新导致的取消在此视为可接受，其他错误照常上送。
  if (r < 0 && r != -ECANCELED) {
    ldpp_dout(dpp, 0) << "ERROR: failed to apply pending olh log for obj=" << get_key()
                      << ": " << cpp_strerror(-r) << dendl;
    return r;
  }
  return 0;
}

// 将属性读取结果直接绑定到对象状态并接收解析出的目标键。
int RadosObject::read_attrs(const DoutPrefixProvider* dpp, RGWRados::Object::Read &read_op, optional_yield y, rgw_obj* target_obj)
{
  read_op.params.attrs = &state.attrset;
  read_op.params.target_obj = target_obj;
  read_op.params.obj_size = &state.size;
  read_op.params.lastmod = &state.mtime;
  read_op.params.objv_tracker = &state.objv_tracker;

  // 借用读操作的准备阶段取得元数据，不读取正文范围。
  return read_op.prepare(y, dpp);
}

// 可同时设置与删除属性，操作日志由调用方标志控制。
int RadosObject::set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs, Attrs* delattrs, optional_yield y, uint32_t flags)
{
  Attrs empty;
  const bool log_op = flags & rgw::sal::FLAG_LOG_OP;
  // 缺少设置集合时传空表，删除集合则允许为空指针。
  return store->getRados()->set_attrs(dpp, rados_ctx,
			bucket->get_info(),
			get_obj(),
			setattrs ? *setattrs : empty,
			delattrs ? delattrs : nullptr,
			y, log_op);
}

// 读取属性并把对象句柄固定到本次解析出的版本。
int RadosObject::get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp)
{
  RGWRados::Object op_target(store->getRados(), bucket->get_info(), *rados_ctx, get_obj());
  RGWRados::Object::Read read_op(&op_target);
  rgw_obj target = get_obj();

  // 先在局部目标上解析版本，失败不改句柄的实例号。
  int r = read_attrs(dpp, read_op, y, &target);
  if (r < 0) {
    return r;
  }

  // 后续操作将使用读到的具体版本。
  set_instance(target.key.instance);

  return 0;
}

// 对读取时选定的实例执行单属性修改，再恢复原对象键。
int RadosObject::modify_obj_attrs(const char* attr_name, bufferlist& attr_val, optional_yield y, const DoutPrefixProvider* dpp, uint32_t flags)
{
  rgw_obj target = get_obj();
  rgw_obj save = get_obj();
  RGWRados::Object op_target(store->getRados(), bucket->get_info(), *rados_ctx, get_obj());
  RGWRados::Object::Read read_op(&op_target);

  // 先解析实际目标，失败时不能对未确认的版本写属性。
  int r = read_attrs(dpp, read_op, y, &target);
  if (r < 0) {
    return r;
  }

  /* Temporarily set target */
  // 临时切换目标并启用原子检查，只提交指定的一个属性。
  state.obj = target;
  set_atomic(true);

  Attrs mattr;
  mattr[attr_name] = attr_val;
  r = set_obj_attrs(dpp, &mattr, nullptr, y, flags);
  /* Restore target */
  // 即使写入失败也恢复键，原子标志不在这里复原。
  state.obj = save;

  return r;
}

// 用删除集合中的键指定待移除属性，并启用原子检查及操作日志。
int RadosObject::delete_obj_attrs(const DoutPrefixProvider* dpp, const char* attr_name, optional_yield y)
{
  Attrs rmattr;
  bufferlist bl;

  set_atomic(true);
  rmattr[attr_name] = bl;
  return set_obj_attrs(dpp, nullptr, &rmattr, y, rgw::sal::FLAG_LOG_OP);
}

// 根据已加载的定时删除属性判断是否到期。
bool RadosObject::is_expired() {
  auto iter = state.attrset.find(RGW_ATTR_DELETE_AT);
  // 无删除时间表示不由该属性触发过期。
  if (iter == state.attrset.end()) {
    return false;
  }
  utime_t delete_at;
  try {
    auto bufit = iter->second.cbegin();
    decode(delete_at, bufit);
  // 损坏的时间值不作为删除依据。
  } catch (buffer::error& err) {
    ldout(store->ctx(), 0) << "ERROR: " << __func__ << ": failed to decode " RGW_ATTR_DELETE_AT " attr" << dendl;
    return false;
  }

  // 零时间表示未设期限，其余时间到达即算过期。
  return delete_at <= ceph_clock_now() && !delete_at.is_zero();
}

// 为版本化写入生成随机实例号，保留逻辑名称。
void RadosObject::gen_rand_obj_instance_name()
{
  store->getRados()->gen_rand_obj_instance_name(&state.obj.key);
}

// 结合桶键反解物理对象名，仅替换句柄中的对象键。
void RadosObject::raw_obj_to_obj(const rgw_raw_obj& raw_obj)
{
  rgw_obj tobj = get_obj();
  RGWSI_Tier_RADOS::raw_obj_to_obj(get_bucket()->get_key(), raw_obj, &tobj);
  set_key(tobj.key);
}

// 按所属桶的放置规则解析当前对象的物理位置。
void RadosObject::get_raw_obj(rgw_raw_obj* raw_obj)
{
  store->getRados()->obj_to_raw((bucket->get_info()).placement_rule, get_obj(), raw_obj);
}

// 优先采用通用种子信息，失败时兼容旧的对象映射存储。
int RadosObject::get_torrent_info(const DoutPrefixProvider* dpp,
                                  optional_yield y, bufferlist& bl)
{
  // try to read torrent info from attr
  // 通用读取成功就直接返回，避免额外访问头对象。
  int ret = StoreObject::get_torrent_info(dpp, y, bl);
  if (ret >= 0) {
    return ret;
  }

  // try falling back to old torrent info stored in omap
  rgw_raw_obj raw_obj;
  get_raw_obj(&raw_obj);

  rgw_rados_ref ref;
  // 先取得物理对象引用，再在对应池中查询旧键。
  ret = store->getRados()->get_raw_obj_ref(dpp, raw_obj, &ref);
  if (ret < 0) {
    return ret;
  }

  const std::set<std::string> keys = {"rgw.torrent"};
  std::map<std::string, bufferlist> result;

  librados::ObjectReadOperation op;
  // 仅读取种子信息对应的单个映射项。
  op.omap_get_vals_by_keys(keys, &result, nullptr);

  ret = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), nullptr, y);
  // 区分映射查询本身失败与查询成功但键不存在。
  if (ret < 0) {
    return ret;
  }
  // 操作成功但没有命中键仍按缺失返回。
  if (result.empty()) { // omap key not found
    return -ENOENT;
  }
  bl = std::move(result.begin()->second);
  return 0;
}

// 在当前对象头所在池中按指定物理名称批量取映射值。
int RadosObject::omap_get_vals_by_keys(const DoutPrefixProvider *dpp, const std::string& oid,
					  const std::set<std::string>& keys,
					  Attrs* vals)
{
  int ret;
  rgw_raw_obj head_obj;
  librados::IoCtx cur_ioctx;
  rgw_obj obj = get_obj();

  store->getRados()->obj_to_raw(bucket->get_placement_rule(), obj, &head_obj);
  // 从当前桶和对象确定池上下文，打开失败不能继续查键。
  ret = store->get_obj_head_ioctx(dpp, bucket->get_info(), obj, &cur_ioctx);
  if (ret < 0) {
    return ret;
  }

  // 这里实际查询的是调用方传入的对象名。
  return cur_ioctx.omap_get_vals_by_keys(oid, keys, vals);
}

// 将单个键值写入目标物理对象的映射表。
int RadosObject::omap_set_val_by_key(const DoutPrefixProvider *dpp, const std::string& key, bufferlist& val,
					bool must_exist, optional_yield y)
{
  rgw_raw_obj raw_meta_obj;
  rgw_obj obj = get_obj();

  // 按桶放置规则取得系统对象句柄。
  store->getRados()->obj_to_raw(bucket->get_placement_rule(), obj, &raw_meta_obj);

  auto sysobj = store->svc()->sysobj->get_obj(raw_meta_obj);

  // 由调用者决定对象不存在时能否创建。
  return sysobj.omap().set_must_exist(must_exist).set(dpp, key, val, y);
}

// 修改对象策略中的所有者及授权，不移动桶目录。
int RadosObject::chown(const DoutPrefixProvider* dpp,
                       const rgw_owner& new_owner,
                       const std::string& new_owner_name,
                       optional_yield y)
{
  // 先读取实际版本上的策略，读取失败不能继续变更。
  int r = get_obj_attrs(y, dpp);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to read object attrs " << get_name() << cpp_strerror(-r) << dendl;
    return r;
  }

  const auto& aiter = get_attrs().find(RGW_ATTR_ACL);
  // 缺少策略时拒绝凭空构造原所有者授权。
  if (aiter == get_attrs().end()) {
    ldpp_dout(dpp, 0) << "ERROR: no acls found for object " << get_name() << dendl;
    return -EINVAL;
  }

  bufferlist& bl = aiter->second;
  RGWAccessControlPolicy policy;
  ACLOwner owner;
  auto bliter = bl.cbegin();
  try {
    // 解码已有策略以保留其他授权，损坏时返回存储错误。
    policy.decode(bliter);
    owner = policy.get_owner();
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: decode policy failed" << err.what()
      << dendl;
    return -EIO;
  }

  // 替换所有者授权后重新编码到原属性缓冲区。
  chown_acl(new_owner, new_owner_name, policy);

  bl.clear();
  encode(policy, bl);

  // 启用原子检查，只写策略属性并要求记录操作。
  set_atomic(true);
  map<string, bufferlist> attrs;
  attrs[RGW_ATTR_ACL] = bl;
  r = set_obj_attrs(dpp, &attrs, nullptr, y, rgw::sal::FLAG_LOG_OP);
  // 写入失败时内存中的授权策略已经重新编码。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: modify attr failed " << cpp_strerror(-r) << dendl;
    return r;
  }

  return 0;
}

// 为该对象上的指定锁名构造分段上传互斥器。
std::unique_ptr<MPSerializer> RadosObject::get_serializer(const DoutPrefixProvider *dpp, optional_yield y, const std::string& lock_name)
{
  return std::make_unique<MPRadosSerializer>(dpp, y, store, this, lock_name);
}

// 传入原修改时间和逻辑头代次，由后端执行存储类别迁移。
int RadosObject::transition(Bucket* bucket,
			    const rgw_placement_rule& placement_rule,
			    const real_time& mtime,
			    uint64_t olh_epoch,
			    const DoutPrefixProvider* dpp,
			    optional_yield y,
                            uint32_t flags)
{
  return store->getRados()->transition_obj(*rados_ctx, bucket->get_info(), get_obj(), placement_rule,
                                           mtime, olh_epoch, dpp, y, flags & FLAG_LOG_OP);
}

// 从云端取回对象，区分恢复仍在进行和本地副本已可用。
int RadosObject::restore_obj_from_cloud(Bucket* bucket,
                                  rgw::sal::PlacementTier* tier,
                          	  CephContext* cct,
                                  std::optional<uint64_t> days,
				  bool& in_progress,
				  uint64_t& size,
                                  const DoutPrefixProvider* dpp, 
                                  optional_yield y)
{
  /* init */
  // 从目标层读取端点、认证和寻址配置。
  rgw::sal::RadosPlacementTier* rtier = static_cast<rgw::sal::RadosPlacementTier*>(tier);
  string id = "cloudid";
  string endpoint = rtier->get_rt().t.s3.endpoint;
  RGWAccessKey key = rtier->get_rt().t.s3.key;
  string region = rtier->get_rt().t.s3.region;
  HostStyle host_style = rtier->get_rt().t.s3.host_style;
  const rgw::sal::ZoneGroup& zonegroup = store->get_zone()->get_zonegroup();
  // extract owner (user_id or account_id depending on ownership type)
  std::string owner;
  // 账户和用户分别提取标识，用于重建迁移时的远端桶名。
  if (const auto* acct = std::get_if<rgw_account_id>(&bucket->get_owner()); acct) {
    owner = *acct;
  } else if (const auto* user = std::get_if<rgw_user>(&bucket->get_owner()); user) {
    owner = user->id;
  }
  // 按区域组、存储类别和源桶身份套用目标桶命名规则。
  string bucket_name = rtier->get_rt().t.s3.make_target_bucket_name(
      zonegroup.get_name(),
      tier->get_storage_class(), bucket->get_name(),
      bucket->get_tenant(), owner);
  int ret = 0;

  auto& attrs = get_attrs();
  RGWObjTier tier_config;

  // 若保留清单则从中恢复对象级分层信息。
  auto attr_iter = attrs.find(RGW_ATTR_MANIFEST);
  if (attr_iter != attrs.end()) {
    RGWObjManifest m;
    try {
      using ceph::decode;
      decode(m, attr_iter->second);
      m.get_tier_config(&tier_config);
    // 无法解析清单时停止，避免按错误布局下载。
    } catch (const std::exception& e) {
      ldpp_dout(dpp, -1) << "Error reading manifest of object:" << get_key() << dendl;
      return -EIO;
    }
  }

  // update tier_config in case tier params are updated
  // 用当前层配置更新放置信息，保留清单中的其他对象信息。
  tier_config.tier_placement = rtier->get_rt();

  rgw_bucket_dir_entry ent;
  // 用现有对象键和大小构造云端恢复所需的目录项。
  ent.key.name = get_key().name;
  ent.key.instance = get_key().instance;
  ent.meta.accounted_size = ent.meta.size = get_size();
  ent.meta.etag = "" ;

  // 显式实例带版本标志，供远端寻址使用。
  if (!ent.key.instance.empty()) { // non-current versioned object
    ent.flags |= rgw_bucket_dir_entry::FLAG_VER;
  }

  /* Create RGW REST connection */
  // 为本次请求建立云端连接并绑定目标桶。
  S3RESTConn conn(cct, id, { endpoint }, key, zonegroup.get_id(), region, host_style);

  // save source cloudtier storage class
  // 恢复上下文同时保留本地桶和云端存储类别。
  RGWLCCloudTierCtx tier_ctx(cct, dpp, ent, store, bucket->get_info(),
           this, conn, bucket_name,
           rtier->get_rt().t.s3.target_storage_class,
           rtier->get_rt().t.s3.target_by_bucket, y);
  // 传递授权映射、分段阈值以及恢复后的目标存储类别。
  tier_ctx.acl_mappings = rtier->get_rt().t.s3.acl_mappings;
  tier_ctx.multipart_min_part_size = rtier->get_rt().t.s3.multipart_min_part_size;
  tier_ctx.multipart_sync_threshold = rtier->get_rt().t.s3.multipart_sync_threshold;
  tier_ctx.storage_class = tier->get_storage_class();
  tier_ctx.restore_storage_class = rtier->get_rt().restore_storage_class;
  tier_ctx.tier_type = rtier->get_rt().tier_type;
  tier_ctx.location_constraint = rtier->get_rt().t.s3.location_constraint;
  tier_ctx.retain_current_version = rtier->get_rt().retain_current_version;

  ldpp_dout(dpp, 20) << "Restoring object(" << get_key() << ") from the cloud endpoint(" << endpoint << ")" << dendl;

  // 显式零天会直接返回成功且不发起恢复，未指定天数则继续。
  if (days && days == 0) {
    ldpp_dout(dpp, 0) << "Days = 0 not valid; Not restoring object (" << get_key() << ") from the cloud endpoint(" << endpoint << ")" << dendl;
    return 0;
  }

  /* Restore object from the cloud endpoint.
   * All restore related status and attrs are set as part of object download to
   * avoid any races */
  // 下载过程中由后端一并更新恢复状态、进度和大小。
  ret = store->getRados()->restore_obj_from_cloud(tier_ctx, *rados_ctx,
                                bucket->get_info(), get_obj(),
                                tier_config, days, in_progress, size, dpp, y);

  // 恢复失败时尝试将本地头重置为云端对象。
  if (ret < 0) { //failed to restore
    ldpp_dout(dpp, 0) << "Restoring object(" << get_key() << ") from the cloud endpoint(" << endpoint << ") failed, ret=" << ret << dendl;

    rgw_placement_rule target_placement;
    // 继承桶放置目标，仅将存储类别改回云端类别。
    target_placement.inherit_from(tier_ctx.bucket_info.placement_rule);
    target_placement.storage_class = tier->get_storage_class();

    /* Reset HEAD object as CloudTiered. like the restore itself, only re-link
     * at an epoch recorded on the cloud object; an engaged 0 would promote
     * this version over the current one */
    std::optional<uint64_t> olh_epoch;
    // 只传已记录的非零代次，防止旧版本误成为当前版本。
    if (tier_ctx.o.versioned_epoch) {
      olh_epoch = tier_ctx.o.versioned_epoch;
    }
    // 重写云端占位头，重置失败仍返回最初的恢复错误。
    int reset_ret = write_cloud_tier(dpp, y, olh_epoch,
			   tier, tier_ctx.is_multipart_upload,
			   target_placement, tier_ctx.obj);

    if (reset_ret < 0) {
      ldpp_dout(dpp, 0) << " Reset to cloud_tier of object(" << get_key() << ") from the cloud endpoint(" << endpoint << ") failed, ret=" << reset_ret << dendl;
    }
    return ret;
  }

  ldpp_dout(dpp, 20) << "Successfully restored object(" << get_key() << ") from the cloud endpoint(" << endpoint << ")" << dendl;

  return ret;
}

// 先把内容迁移到云端，再按要求有条件地替换本地对象头。
int RadosObject::transition_to_cloud(Bucket* bucket,
			   rgw::sal::PlacementTier* tier,
			   rgw_bucket_dir_entry& o,
			   std::set<std::string>& cloud_targets,
			   CephContext* cct,
			   bool update_object,
			   const DoutPrefixProvider* dpp,
			   optional_yield y)
{
  /* init */
  // 从分层策略取得远端连接和请求寻址参数。
  rgw::sal::RadosPlacementTier* rtier = static_cast<rgw::sal::RadosPlacementTier*>(tier);
  string id = "cloudid";
  string endpoint = rtier->get_rt().t.s3.endpoint;
  RGWAccessKey key = rtier->get_rt().t.s3.key;
  string region = rtier->get_rt().t.s3.region;
  HostStyle host_style = rtier->get_rt().t.s3.host_style;
  const rgw::sal::ZoneGroup& zonegroup = store->get_zone()->get_zonegroup();
  // extract owner (user_id or account_id depending on ownership type)
  std::string owner;
  // 按所有者类型选取目标桶命名所需的标识。
  if (const auto* acct = std::get_if<rgw_account_id>(&bucket->get_owner()); acct) {
    owner = *acct;
  } else if (const auto* user = std::get_if<rgw_user>(&bucket->get_owner()); user) {
    owner = user->id;
  }
  // 与恢复流程使用同一组源桶字段推导远端桶名。
  string bucket_name = rtier->get_rt().t.s3.make_target_bucket_name(
      zonegroup.get_name(),
      tier->get_storage_class(), bucket->get_name(),
      bucket->get_tenant(), owner);

  /* Create RGW REST connection */
  // 将远端连接、目录项及本地对象绑定到本次迁移。
  S3RESTConn conn(cct, id, { endpoint }, key, zonegroup.get_id(), region, host_style);

  RGWLCCloudTierCtx tier_ctx(cct, dpp, o, store, bucket->get_info(),
			     this, conn, bucket_name,
			     rtier->get_rt().t.s3.target_storage_class,
			     rtier->get_rt().t.s3.target_by_bucket, y);
  // 配置权限映射、分段上传门槛和当前版本保留策略。
  tier_ctx.acl_mappings = rtier->get_rt().t.s3.acl_mappings;
  tier_ctx.multipart_min_part_size = rtier->get_rt().t.s3.multipart_min_part_size;
  tier_ctx.multipart_sync_threshold = rtier->get_rt().t.s3.multipart_sync_threshold;
  tier_ctx.storage_class = tier->get_storage_class();
  tier_ctx.location_constraint = rtier->get_rt().t.s3.location_constraint;
  tier_ctx.retain_current_version = rtier->get_rt().retain_current_version;

  ldpp_dout(dpp, 0) << "Transitioning object(" << o.key << ") to the cloud endpoint(" << endpoint << ")" << dendl;

  /* Transition object to cloud end point */
  // 远端传输出错时不把本地头改为云端占位对象。
  int ret = rgw_cloud_tier_transfer_object(tier_ctx, cloud_targets);

  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to transfer object(" << o.key << ") to the cloud endpoint(" << endpoint << ") ret=" << ret << dendl;
    return ret;
  }

  // 只有要求更新本地对象时才重新读取修改时间。
  if (update_object) {
    real_time read_mtime;

    std::unique_ptr<rgw::sal::Object::ReadOp> read_op(get_read_op());
    read_op->params.lastmod = &read_mtime;

    // 在远端写入之后重新准备读取，检查源对象是否已变化。
    ret = read_op->prepare(y, dpp);
    // 无法确认源对象当前状态时保留本地头，避免覆盖并发写入。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: Updating tier object(" << o.key << ") failed ret=" << ret << dendl;
      return ret;
    }

    // 时间不同说明与其他修改竞争，取消本地替换，远端传输已发生。
    if (read_mtime != tier_ctx.o.meta.mtime) {
      /* raced */
      ldpp_dout(dpp, 0) << "ERROR: Updating tier object(" << o.key << ") failed ret=" << -ECANCELED << dendl;
      return -ECANCELED;
    }

    rgw_placement_rule target_placement;
    // 保持桶放置目标，改用迁移后的存储类别。
    target_placement.inherit_from(tier_ctx.bucket_info.placement_rule);
    target_placement.storage_class = tier->get_storage_class();

    // 将版本代次及远端是否分段写入占位头。
    ret = write_cloud_tier(dpp, y, tier_ctx.o.versioned_epoch,
			   tier, tier_ctx.is_multipart_upload,
			   target_placement, tier_ctx.obj);

  }

  return ret;
}

/*
 * If the object is restored temporarily and is expired, delete the data and
 * reset the HEAD object as cloud-transitioned.
 */
// 到期的临时恢复副本退回云端状态，其他到期对象走普通删除。
int RadosObject::handle_obj_expiry(const DoutPrefixProvider* dpp, optional_yield y) {
  int ret = 0;

  /* once bucket versioning is enabled, the non-current entries with
   * instance empty should have instance set to "null" to be able
   * to correctly read its olh version entry.
   */
  rgw_obj_key& obj_key = get_key();
  rgw::sal::Bucket* bucket = get_bucket();

  // 版本桶用显式空版本标识定位原先没有实例号的版本。
  if (obj_key.instance.empty() && bucket->versioned()) {
    obj_key.instance = "null";
  }

  // 重新读取属性，避免仅凭过期任务入队时的信息删除。
  ret = get_obj_attrs(y, dpp);
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "handle_obj_expiry Obj:" << get_key() << 
	    ", getting object attrs failed ret=" << ret << dendl;
    return ret;
  }

  // 读取成功后将空版本标识还原为内部空串。
  if (obj_key.instance == "null") {
    obj_key.instance.clear();
  }

  // ensure object is not overwritten and is really expired
  // 若期限已变更或取消，本次任务无需删除。
  if (!is_expired()) {
    return 0;
  }

  // 启用原子修改并复制属性，准备按恢复类型选择写头或删除。
  set_atomic(true);
  map<string, bufferlist> attrs = get_attrs();
  RGWRados::Object op_target(store->getRados(), bucket->get_info(), *rados_ctx, get_obj());
  RGWRados::Object::Write obj_op(&op_target);
	Object* obj = (Object*)this;

  bufferlist bl;
  auto attr_iter = attrs.find(RGW_ATTR_RESTORE_TYPE);
  // 有恢复类型才进一步区分临时副本。
  if (attr_iter != attrs.end()) {
    using ceph::decode;
    rgw::sal::RGWRestoreType restore_type;
    decode(restore_type, attr_iter->second);
    // 临时副本分支独立返回，即使缺少清单也不会落入普通删除。
    if (restore_type == rgw::sal::RGWRestoreType::Temporary) {
      ldpp_dout(dpp, 10) << "Expiring temporary restored Obj:" << get_key() << dendl;

      attr_iter = attrs.find(RGW_ATTR_MANIFEST);
      // 临时副本只有保留了清单才能还原远端布局。
      if (attr_iter != attrs.end()) {
        RGWObjManifest m;
        try {
          using ceph::decode;
          // 从清单取回云端配置，重建不含本地正文的头。
          decode(m, attr_iter->second);
          // 允许替换旧尾部，禁止重新套用默认保留期限。
          obj_op.meta.modify_tail = true;
          obj_op.meta.flags = PUT_OBJ_CREATE;
          obj_op.meta.apply_default_retention = false;
          // 将类别设回云端并清空到期时间和内联数据。
          obj_op.meta.category = RGWObjCategory::CloudTiered;
          obj_op.meta.delete_at = real_time();
          bufferlist blo;
          obj_op.meta.data = &blo;
          obj_op.meta.if_match = NULL;
          obj_op.meta.if_nomatch = NULL;
          obj_op.meta.user_data = NULL;
          obj_op.meta.zones_trace = NULL;
          // 对外仍保留原对象修改时间。
          obj_op.meta.set_mtime = state.mtime;

          RGWObjManifest *pmanifest;
          pmanifest = &m;

          Object* head_obj = (Object*)this;
          RGWObjTier tier_config;
          // 用清单中的云端类别还原放置规则。
          m.get_tier_config(&tier_config);
	
          rgw_placement_rule target_placement(pmanifest->get_head_placement_rule(), tier_config.name);

          // 头部和清单的本地数据长度都归零。
          pmanifest->set_head(target_placement, head_obj->get_obj(), 0);
          pmanifest->set_tail_placement(target_placement, head_obj->get_obj().bucket);
          pmanifest->set_obj_size(0);
          obj_op.meta.manifest = pmanifest;

          // 若恢复时保存了版本代次，重新关联时沿用该值。
          auto v_iter = attrs.find(RGW_ATTR_RESTORE_VERSIONED_EPOCH);
          if (v_iter != attrs.end()) {
            uint64_t versioned_epoch;
            using ceph::decode;
            decode(versioned_epoch, v_iter->second);
            obj_op.meta.olh_epoch = versioned_epoch;
          }

          // erase restore attrs
          // 移除临时恢复状态、期限和定时删除信息。
          attrs.erase(RGW_ATTR_RESTORE_STATUS);
          attrs.erase(RGW_ATTR_RESTORE_TYPE);
          attrs.erase(RGW_ATTR_RESTORE_TIME);
          attrs.erase(RGW_ATTR_RESTORE_EXPIRY_DATE);
          attrs.erase(RGW_ATTR_CLOUDTIER_STORAGE_CLASS);
      	  attrs.erase(RGW_ATTR_RESTORE_VERSIONED_EPOCH);
      	  attrs.erase(RGW_ATTR_DELETE_AT);

          bufferlist bl;
          // 将外部存储类别改回云端层名称。
          bl.append(tier_config.name);
          attrs[RGW_ATTR_STORAGE_CLASS] = bl;
	  {
	    // 内部修改时间记录本次清理时刻，与原修改时间区分。
	    ceph::real_time deletion_time = real_clock::now();
	    bufferlist bl;
	    encode(deletion_time, bl);
	    attrs[RGW_ATTR_INTERNAL_MTIME] = std::move(bl);
	  }
          const req_context rctx{dpp, y, nullptr};
          // 以零长度重写元数据，此处显式关闭操作日志。
          ret = obj_op.write_meta(0, 0, attrs, rctx, head_obj->get_trace(), false);

          // send notification in case the temporary copy of restored obj is expired
          // 只有写头成功才发恢复副本过期通知。
          if (!ret) { //send notification
            string etag;
            attr_iter = attrs.find(RGW_ATTR_ETAG);
            // 缺少实体标签时仍以空标签发送过期通知。
            if (attr_iter != attrs.end()) {
              etag = rgw_bl_str(attr_iter->second);
            }
            // 将实体标签及实例号交给通知层，不用通知结果改写写入状态。
            store->get_rgwrestore()->send_notification(dpp, store, this, bucket, etag, 0,
                      get_obj().key.instance,
                      {rgw::notify::ObjectRestoreExpired}, y);

          }
        // 此处捕获的异常没有另设错误码，随后返回当前结果。
        } catch (const buffer::end_of_buffer&) {
          // ignore empty manifest; it's not cloud-tiered
        } catch (const std::exception& e) {
        }
      }
      return ret;
    }
  }
  // object is not restored/temporary; go for regular deletion
    ldpp_dout(dpp, 10) << "Deleting expired obj:" << get_key() << dendl;

    // 非临时副本执行常规删除并启用操作日志。
    ret = obj->delete_object(dpp, null_yield, rgw::sal::FLAG_LOG_OP, nullptr, nullptr);

  return ret;
}
// 建立记录云端位置和分段状态的本地占位头。
int RadosObject::write_cloud_tier(const DoutPrefixProvider* dpp,
				  optional_yield y,
				  std::optional<uint64_t> olh_epoch,
				  PlacementTier* tier,
				  bool is_multipart_upload,
				  rgw_placement_rule& target_placement,
				  Object* head_obj)
{
  rgw::sal::RadosPlacementTier* rtier = static_cast<rgw::sal::RadosPlacementTier*>(tier);
  map<string, bufferlist> attrs = get_attrs();
  rgw_obj_key& obj_key = get_key();
  // bi expects empty instance for the entries created when bucket versioning
  // is not enabled or suspended.
  // 将显式空版本转换为底层使用的空实例号。
  if (obj_key.instance == "null") {
      obj_key.instance.clear();
  }

  RGWRados::Object op_target(store->getRados(), bucket->get_info(), *rados_ctx, get_obj());
  RGWRados::Object::Write obj_op(&op_target);

  // 原子替换旧尾部，迁移不触发新的默认保留期。
  set_atomic(true);
  obj_op.meta.modify_tail = true;
  obj_op.meta.flags = PUT_OBJ_CREATE;
  obj_op.meta.apply_default_retention = false;
  // 云端占位头没有内联正文，也不沿用本地删除时间参数。
  obj_op.meta.category = RGWObjCategory::CloudTiered;
  obj_op.meta.delete_at = real_time();
  bufferlist blo;
  obj_op.meta.data = &blo;
  obj_op.meta.if_match = NULL;
  obj_op.meta.if_nomatch = NULL;
  obj_op.meta.user_data = NULL;
  obj_op.meta.zones_trace = NULL;
  // 保留调用方选择的逻辑头代次和原修改时间。
  obj_op.meta.olh_epoch = olh_epoch;
  obj_op.meta.set_mtime = head_obj->get_mtime();

  RGWObjManifest *pmanifest;
  RGWObjManifest manifest;

  pmanifest = &manifest;
  RGWObjTier tier_config;
  // 将存储类别、层配置和远端分段标志写入新清单。
  tier_config.name = tier->get_storage_class();
  tier_config.tier_placement = rtier->get_rt();
  tier_config.is_multipart_upload = is_multipart_upload;

  // 保存分层类型，后续恢复可据此识别远端布局。
  pmanifest->set_tier_type(rtier->get_rt().tier_type);
  pmanifest->set_tier_config(tier_config);

  /* check if its necessary */
  // 头尾均使用目标规则，本地数据长度记为零。
  pmanifest->set_head(target_placement, head_obj->get_obj(), 0);
  pmanifest->set_tail_placement(target_placement, head_obj->get_obj().bucket);
  pmanifest->set_obj_size(0);
  obj_op.meta.manifest = pmanifest;

  /* update storage class */
  bufferlist bl;
  // 将元数据中的存储类别同步为云端类别。
  bl.append(tier->get_storage_class());
  attrs[RGW_ATTR_STORAGE_CLASS] = bl;

  // 迁移时间和内部修改时间取同一时刻。
  ceph::real_time transition_time = real_clock::now();
  {
    bufferlist bl;
    encode(transition_time, bl);
    attrs[RGW_ATTR_TRANSITION_TIME] = attrs[RGW_ATTR_INTERNAL_MTIME] = std::move(bl);
  }

  // 去掉旧写入标签，避免新头继续携带原尾部身份。
  attrs.erase(RGW_ATTR_ID_TAG);
  attrs.erase(RGW_ATTR_TAIL_TAG);

  // erase restore attrs
  // 清理已不适用的恢复状态及期限属性。
  attrs.erase(RGW_ATTR_RESTORE_STATUS);
  attrs.erase(RGW_ATTR_RESTORE_TYPE);
  attrs.erase(RGW_ATTR_RESTORE_TIME);
  attrs.erase(RGW_ATTR_RESTORE_EXPIRY_DATE);
  attrs.erase(RGW_ATTR_CLOUDTIER_STORAGE_CLASS);

  const req_context rctx{dpp, y, nullptr};
  // 提交空正文和新清单，由写元数据路径联动更新索引。
  return obj_op.write_meta(0, 0, attrs, rctx, head_obj->get_trace());
}

// 按对象放置规则查询最大块字节数和对齐要求。
int RadosObject::get_max_chunk_size(const DoutPrefixProvider* dpp, rgw_placement_rule placement_rule, uint64_t* max_chunk_size, uint64_t* alignment)
{
  return store->getRados()->get_max_chunk_size(placement_rule, get_obj(), max_chunk_size, dpp, alignment);
}

// 计算给定字节上限内满足对齐要求的最大长度。
void RadosObject::get_max_aligned_size(uint64_t size, uint64_t alignment,
				     uint64_t* max_size)
{
  store->getRados()->get_max_aligned_size(size, alignment, max_size);
}

// 对同一对象比较两条放置规则最终指向的数据池。
bool RadosObject::placement_rules_match(rgw_placement_rule& r1, rgw_placement_rule& r2)
{
  rgw_obj obj;
  rgw_pool p1, p2;

  obj = get_obj();

  // 规则相同可直接判定匹配，无需查池。
  if (r1 == r2)
    return true;

  // 规则不同时任一池无法解析就不能确认匹配。
  if (!store->getRados()->get_obj_data_pool(r1, obj, &p1)) {
    return false;
  }
  if (!store->getRados()->get_obj_data_pool(r2, obj, &p2)) {
    return false;
  }

  // 不同规则仍可能落入相同的数据池。
  return p1 == p2;
}

int RadosObject::dump_obj_layout(const DoutPrefixProvider *dpp, optional_yield y, Formatter* f)
{
  int ret;
  RGWObjManifest *amanifest{nullptr};
  rgw_raw_obj head_obj;

  RGWRados::Object op_target(store->getRados(), bucket->get_info(), *rados_ctx, get_obj());
  RGWRados::Object::Read parent_op(&op_target);
  uint64_t obj_size;

  parent_op.params.obj_size = &obj_size;
  parent_op.params.attrs = &get_attrs();

  ret = parent_op.prepare(y, dpp);
  if (ret < 0) {
    return ret;
  }

  head_obj = parent_op.state.head_obj;

  ret = op_target.get_manifest(dpp, &amanifest, y);
  if (ret < 0) {
    return ret;
  }

  ::encode_json("head", head_obj, f);
  ::encode_json("manifest", *amanifest, f);
  f->open_array_section("data_location");
  for (auto miter = amanifest->obj_begin(dpp); miter != amanifest->obj_end(dpp); ++miter) {
    f->open_object_section("obj");
    rgw_raw_obj raw_loc = miter.get_location().get_raw_obj(store->getRados());
    uint64_t ofs = miter.get_ofs();
    uint64_t left = amanifest->get_obj_size() - ofs;
    ::encode_json("ofs", miter.get_ofs(), f);
    ::encode_json("loc", raw_loc, f);
    ::encode_json("loc_ofs", miter.location_ofs(), f);
    uint64_t loc_size = miter.get_stripe_size();
    if (loc_size > left) {
      loc_size = left;
    }
    ::encode_json("loc_size", loc_size, f);
    f->close_section();
  }
  f->close_section();

  return 0;
}

// 构造共享当前对象上下文的范围读取操作。
std::unique_ptr<Object::ReadOp> RadosObject::get_read_op()
{
  return std::make_unique<RadosObject::RadosReadOp>(this, rados_ctx);
}

// 借用源句柄及上下文，底层读操作绑定到成员中的目标对象。
RadosObject::RadosReadOp::RadosReadOp(RadosObject *_source, RGWObjectCtx *_octx) :
	source(_source),
	octx(_octx),
	op_target(_source->store->getRados(),
		  _source->get_bucket()->get_info(),
		  *static_cast<RGWObjectCtx *>(octx),
		  _source->get_obj()),
	parent_op(&op_target)
{ }

// 准备条件读取，成功后同步实际版本、长度和分段范围。
int RadosObject::RadosReadOp::prepare(optional_yield y, const DoutPrefixProvider* dpp)
{
  uint64_t obj_size;
  ceph::real_time mtime;

  // 调用者未提供时间输出时使用本次调用栈上的暂存值。
  if (!params.lastmod) {
    params.lastmod = &mtime;
  }

  // 时间条件连同精度、来源区域及版本信息一起下传。
  parent_op.conds.mod_ptr = params.mod_ptr;
  parent_op.conds.unmod_ptr = params.unmod_ptr;
  parent_op.conds.high_precision_time = params.high_precision_time;
  parent_op.conds.mod_zone_id = params.mod_zone_id;
  parent_op.conds.mod_pg_ver = params.mod_pg_ver;
  // 实体标签匹配与排除条件分别交给底层校验。
  parent_op.conds.if_match = params.if_match;
  parent_op.conds.if_nomatch = params.if_nomatch;
  parent_op.params.lastmod = params.lastmod;
  // 可选目标键和分段号决定实际读哪个实例及范围。
  parent_op.params.target_obj = params.target_obj;
  parent_op.params.part_num = params.part_num;
  parent_op.params.obj_size = &obj_size;
  parent_op.params.attrs = &source->get_attrs();

  // 条件检查或状态加载失败时不更新后面的源句柄字段。
  int ret = parent_op.prepare(y, dpp);
  if (ret < 0)
    return ret;

  // 将读到的实例和大小固定到源对象，供后续读操作使用。
  source->set_instance(parent_op.state.obj.key.instance);
  source->set_obj_size(obj_size);
  source->set_mtime(*params.lastmod);
  // 分段读取额外返回段数、段起始偏移及整对象大小。
  params.parts_count = parent_op.params.parts_count;
  params.part_ofs = parent_op.params.part_ofs;
  params.full_obj_size = parent_op.params.full_obj_size;

  return ret;
}

// 将起止字节偏移交给已准备的读操作，数据写入调用方缓冲区。
int RadosObject::RadosReadOp::read(int64_t ofs, int64_t end, bufferlist& bl, optional_yield y, const DoutPrefixProvider* dpp)
{
  return parent_op.read(ofs, end, bl, y, dpp);
}

// 从本次读操作对应的对象获取指定属性。
int RadosObject::RadosReadOp::get_attr(const DoutPrefixProvider* dpp, const char* name, bufferlist& dest, optional_yield y)
{
  return parent_op.get_attr(dpp, name, dest, y);
}

// 创建可单独设置版本和条件参数的删除操作。
std::unique_ptr<Object::DeleteOp> RadosObject::get_delete_op()
{
  return std::make_unique<RadosObject::RadosDeleteOp>(this);
}

// 借用源对象的桶与状态缓存，为底层删除对象保留稳定目标。
RadosObject::RadosDeleteOp::RadosDeleteOp(RadosObject *_source) :
	source(_source),
	op_target(_source->store->getRados(),
		  _source->get_bucket()->get_info(),
		  _source->get_ctx(),
		  _source->get_obj()),
	parent_op(&op_target)
{ }


// 将抽象层删除约束传给后端，并回传实际删除版本和标记类型。
int RadosObject::RadosDeleteOp::delete_obj(const DoutPrefixProvider* dpp, optional_yield y, uint32_t flags)
{
  // 桶所有者、版本状态和逻辑头代次决定版本删除语义。
  parent_op.params.bucket_owner = params.bucket_owner;
  parent_op.params.versioning_status = params.versioning_status;
  parent_op.params.obj_owner = params.obj_owner;
  parent_op.params.olh_epoch = params.olh_epoch;
  parent_op.params.marker_version_id = params.marker_version_id;
  // 索引日志标志及附带移除的键随本次删除提交。
  parent_op.params.bilog_flags = params.bilog_flags;
  parent_op.params.remove_objs = params.remove_objs;
  // 同时传递过期时间、修改时间、大小和实体标签条件。
  parent_op.params.expiration_time = params.expiration_time;
  parent_op.params.unmod_since = params.unmod_since;
  parent_op.params.last_mod_time_match = params.last_mod_time_match;
  parent_op.params.mtime = params.mtime;
  parent_op.params.size_match = params.size_match;
  parent_op.params.if_match = params.if_match;
  parent_op.params.high_precision_time = params.high_precision_time;
  parent_op.params.zones_trace = params.zones_trace;
  // 中止分段上传还需传递分段累计计费量。
  parent_op.params.abortmp = params.abortmp;
  parent_op.params.parts_accounted_size = params.parts_accounted_size;
  parent_op.params.null_verid = params.null_verid;
  // 有版本跟踪器时提取用于比较的版本，防止误删变化后的记录。
  if (params.objv_tracker) {
      parent_op.params.check_objv = params.objv_tracker->version_for_check();
  }

  // 记录日志、强制操作和跳过逻辑头更新由独立标志控制。
  int ret = parent_op.delete_obj(y, dpp, flags & FLAG_LOG_OP, flags & FLAG_FORCE_OP, flags & FLAG_SKIP_UPDATE_OLH);
  if (ret < 0) {
    return ret;
  }

  // 仅成功后才向上层交付删除标记及实际版本号。
  result.delete_marker = parent_op.result.delete_marker;
  result.version_id = parent_op.result.version_id;

  return ret;
} // RadosObject::RadosDeleteOp::delete_obj

// 使用所属桶的默认版本策略执行直接删除。
int RadosObject::delete_object(const DoutPrefixProvider* dpp,
			       optional_yield y,
			       uint32_t flags,
			       std::list<rgw_obj_index_key>* remove_objs,
			       RGWObjVersionTracker* objv)
{
  RGWRados::Object del_target(store->getRados(), bucket->get_info(), *rados_ctx, get_obj());
  RGWRados::Object::Delete del_op(&del_target);

  del_op.params.bucket_owner = bucket->get_info().owner;
  // 显式禁止版本化时清零版本状态，避免内部对象产生删除标记。
  del_op.params.versioning_status =
    (flags & FLAG_PREVENT_VERSIONING)
    ? 0
    : bucket->get_info().versioning_status();
  // 将要同步摘除的索引项和可选版本检查绑定到删除请求。
  del_op.params.remove_objs = remove_objs;
  // 仅有版本跟踪器时才附加底层版本条件。
  if (objv) {
      del_op.params.check_objv = objv->version_for_check();
  }

  // convert flags to bool params
  // 将三个独立操作开关交给底层，原样返回删除结果。
  return del_op.delete_obj(y, dpp, flags & FLAG_LOG_OP, flags & FLAG_FORCE_OP, flags & FLAG_SKIP_UPDATE_OLH);
} // RadosObject::delete_object

// 在源与目标各自的对象上下文之间复制，保留两侧独立的条件检查。
int RadosObject::copy_object(const ACLOwner& owner,
				const rgw_user& remote_user,
				req_info* info,
				const rgw_zone_id& source_zone,
				rgw::sal::Object* dest_object,
				rgw::sal::Bucket* dest_bucket,
				rgw::sal::Bucket* src_bucket,
				const rgw_placement_rule& dest_placement,
				ceph::real_time* src_mtime,
				ceph::real_time* mtime,
				const ceph::real_time* mod_ptr,
				const ceph::real_time* unmod_ptr,
				bool high_precision_time,
				const char* if_match,
				const char* if_nomatch,
				const char* dest_if_match,
				const char* dest_if_nomatch,
				AttrsMod attrs_mod,
				bool copy_if_newer,
				Attrs& attrs,
				RGWObjCategory category,
				uint64_t olh_epoch,
				boost::optional<ceph::real_time> delete_at,
				std::string* version_id,
				std::string* tag,
				std::string* etag,
				void (*progress_cb)(off_t, void *),
				void* progress_data,
				rgw::sal::DataProcessorFactory* dp_factory,
				const DoutPrefixProvider* dpp,
				optional_yield y)
{
  // 同时传递来源区域、两桶布局、目标放置和进度回调，未给删除时间时取零。
  return store->getRados()->copy_obj(*rados_ctx,
				     *static_cast<RadosObject*>(dest_object)->rados_ctx,
				     owner,
				     remote_user,
				     info,
				     source_zone,
				     dest_object->get_obj(),
				     get_obj(),
				     dest_bucket->get_info(),
				     src_bucket->get_info(),
				     dest_placement,
				     src_mtime,
				     mtime,
				     mod_ptr,
				     unmod_ptr,
				     high_precision_time,
				     if_match,
				     if_nomatch,
				     dest_if_match,
				     dest_if_nomatch,
				     static_cast<RGWRados::AttrsMod>(attrs_mod),
				     copy_if_newer,
				     attrs,
				     category,
				     olh_epoch,
				     (delete_at ? *delete_at : real_time()),
				     version_id,
				     tag,
				     etag,
				     progress_cb,
				     progress_data,
				     dp_factory,
				     dpp,
				     y,
                                     dest_object->get_trace());
}

// 按指定字节区间迭代读取，将各块交给调用方回调。
int RadosObject::RadosReadOp::iterate(const DoutPrefixProvider* dpp, int64_t ofs, int64_t end, RGWGetDataCB* cb, optional_yield y)
{
  return parent_op.iterate(dpp, ofs, end, cb, y);
}

// 尝试从 Swift 版本归档还原对象，单独返回是否实际恢复。
int RadosObject::swift_versioning_restore(const ACLOwner& owner, const rgw_user& remote_user, bool& restored,
					  const DoutPrefixProvider* dpp, optional_yield y)
{
  rgw_obj obj = get_obj();
  return store->getRados()->swift_versioning_restore(*rados_ctx,
						     owner, remote_user,
						     bucket->get_info(),
						     obj,
						     restored,
						     dpp, y);
}

// 按桶的 Swift 版本策略保存当前对象副本。
int RadosObject::swift_versioning_copy(const ACLOwner& owner, const rgw_user& remote_user,
                                       const DoutPrefixProvider* dpp, optional_yield y)
{
  return store->getRados()->swift_versioning_copy(*rados_ctx,
                                        owner, remote_user,
                                        bucket->get_info(),
                                        get_obj(),
                                        dpp,
                                        y);
}

// 成品提交后重新扫描上传记录，回收并发写入但未被成品引用的分段。
int RadosMultipartUpload::cleanup_orphaned_parts(const DoutPrefixProvider *dpp,
                                                 CephContext *cct, optional_yield y,
                                                 const rgw_obj& obj,
                                                 list<rgw_obj_index_key>& remove_objs,
                                                 prefix_map_t& processed_prefixes)
{
  bool truncated;
  int ret;
  // 从段号零开始，每页最多检查一千段，共用一条回收链。
  int max_parts = 1000;
  int marker = 0;
  cls_rgw_obj_chain chain;

  do {
    // 按返回的末段号续查，上传元对象消失时转成上传不存在。
    ret = list_parts(dpp, cct, max_parts, marker, &marker, &truncated, y);

    if (ret < 0) {
      ldpp_dout(dpp, 20) << __func__ << ": RadosMultipartUpload::list_parts returned " << ret << dendl;
      return (ret == -ENOENT) ? -ERR_NO_SUCH_UPLOAD : ret;
    }

    // 逐段与完成阶段保留的前缀集合比对。
    for (auto part_it = parts.begin(); part_it != parts.end(); ++part_it) {
      RadosMultipartPart* part = dynamic_cast<RadosMultipartPart*>(part_it->second.get());

      // 同一段号可被重复上传，需要按段号分别记住已使用的前缀。
      auto& part_prefixes = processed_prefixes[part->info.num];

      // 缺少清单时无法在此重建分段的物理位置。
      if (!part->info.manifest.empty()) {
        auto manifest_prefix = part->info.manifest.get_prefix();
        // 只有非空且未处理的前缀才视为额外写入，保护已合入成品的数据。
        if (not manifest_prefix.empty() && part_prefixes.find(manifest_prefix) == part_prefixes.end()) {
          // 将物理数据加入回收链，索引键另行收集。
          store->getRados()->update_gc_chain(dpp, obj, part->info.manifest, &chain);

          RGWObjManifest::obj_iterator oiter = part->info.manifest.obj_begin(dpp);
          // 有首个清单位置时才可反解分段头。
          if (oiter != part->info.manifest.obj_end(dpp)) {
            rgw_raw_obj raw_head = oiter.get_location().get_raw_obj(store->getRados());

            rgw_obj head_obj;
            // 由物理头键还原桶内对象键，供后续索引移除使用。
            RGWSI_Tier_RADOS::raw_obj_to_obj(bucket->get_key(), raw_head, &head_obj);

            rgw_obj_index_key remove_key;
            head_obj.key.get_index_key(&remove_key);
            remove_objs.push_back(remove_key);
          }
        }
      }
      // 另查同一段的历史前缀，此处未传播历史清理的返回值。
      cleanup_part_history(dpp, y, part, remove_objs, part_prefixes);
    }
  } while (truncated);

  // 未启用垃圾回收服务时直接按上传标识清理整条链。
  if (store->getRados()->get_gc() == nullptr) {
    //Delete objects inline if gc hasn't been initialised (in case when bypass gc is specified)
    store->getRados()->delete_objs_inline(dpp, chain, mp_obj.get_upload_id(), y);
  } else {
    /* use upload id as tag and do it synchronously */
    // 同步等待回收链提交，实际回收可由后台稍后执行。
    auto [ret, leftover_chain] = store->getRados()->send_chain_to_gc(chain, mp_obj.get_upload_id(), y);
    // 提交失败且返回剩余链时才走补偿分支。
    if (ret < 0 && leftover_chain) {
      ldpp_dout(dpp, 5) << __func__ << ": gc->send_chain() returned " << ret << dendl;
      // 缺失映射为上传不存在，其他失败只内联处理尚未交接的部分。
      if (ret == -ENOENT) {
        return -ERR_NO_SUCH_UPLOAD;
      }
      //Delete objects inline if send chain to gc fails
      store->getRados()->delete_objs_inline(dpp, *leftover_chain, mp_obj.get_upload_id(), y);
    }
  }
  return 0;
}

// 依据被覆盖分段留下的旧前缀重建索引键和物理回收链。
int RadosMultipartUpload::cleanup_part_history(const DoutPrefixProvider* dpp,
                                               optional_yield y,
                                               RadosMultipartPart *part,
                                               list<rgw_obj_index_key>& remove_objs,
                                               boost::container::flat_set<std::string>& processed_prefixes)
{
  cls_rgw_obj_chain chain;
  // 每轮尝试登记一个旧前缀，跳过成品使用或此前已处理的前缀。
  for (auto& ppfx : part->get_past_prefixes()) {
    auto [it, inserted] = processed_prefixes.emplace(ppfx);
    if (!inserted) {
      continue; // duplicate
    }

    rgw_obj past_obj;
    // 用旧前缀和原段号恢复上传命名空间中的头键。
    past_obj.init_ns(bucket->get_key(), ppfx + "." + std::to_string(part->info.num), mp_ns);
    rgw_obj_index_key past_key;
    past_obj.key.get_index_key(&past_key);
    // Remove past upload part objects from index, too.
    // 索引项留给调用者随元数据操作一起摘除。
    remove_objs.push_back(past_key);

    // 复制当前清单后替换前缀，避免改变仍在使用的清单。
    RGWObjManifest manifest = part->get_manifest();
    manifest.set_prefix(ppfx);
    RGWObjManifest::obj_iterator miter = manifest.obj_begin(dpp);
    // 枚举旧布局的每个物理位置，回收时需要池名、键和定位符。
    for (; miter != manifest.obj_end(dpp); ++miter) {
      rgw_raw_obj raw_part_obj = miter.get_location().get_raw_obj(store->getRados());
      cls_rgw_obj_key part_key(raw_part_obj.oid);
      chain.push_obj(raw_part_obj.pool.to_str(), part_key, raw_part_obj.loc);
    }
  }
  // 没有回收服务就直接处理这些旧条带。
  if (store->getRados()->get_gc() == nullptr) {
    // Delete objects inline if gc hasn't been initialised (in case when bypass gc is specified)
    store->getRados()->delete_objs_inline(dpp, chain, mp_obj.get_upload_id(), y);
  } else {
    // use upload id as tag and do it synchronously
    // 以同一上传标识提交旧数据，失败时检查是否还有未接收的对象。
    auto [ret, leftover_chain] = store->getRados()->send_chain_to_gc(chain, mp_obj.get_upload_id(), y);
    // 部分交接失败时只补偿剩余链，已入队的数据由回收服务接手。
    if (ret < 0 && leftover_chain) {
      ldpp_dout(dpp, 5) << __func__ << ": gc->send_chain() returned " << ret << dendl;
      // 缺失转为上传不存在，其余错误对剩余链就地补删。
      if (ret == -ENOENT) {
        return -ERR_NO_SUCH_UPLOAD;
      }
      // Delete objects inline if send chain to gc fails
      store->getRados()->delete_objs_inline(dpp, *leftover_chain, mp_obj.get_upload_id(), y);
    }
  }
  return 0;
}


// 中止上传时先回收分段，再以版本条件删除元对象并清理索引。
int RadosMultipartUpload::abort(const DoutPrefixProvider *dpp, CephContext *cct, optional_yield y)
{
  // 元对象位于额外数据区，按最终对象名选择索引分片。
  std::unique_ptr<rgw::sal::Object> meta_obj = get_meta_obj();
  meta_obj->set_in_extra_data(true);
  meta_obj->set_hash_source(mp_obj.get_key());
  // 物理对象链和待移除的索引键分别维护，二者用途不同。
  cls_rgw_obj_chain chain;
  list<rgw_obj_index_key> remove_objs;
  bool truncated;
  int marker = 0;
  int ret = 0;
  // 跨重试累计分段计费字节数，并保留各段已处理的前缀。
  uint64_t parts_accounted_size = 0;

  prefix_map_t processed_prefixes;

  static constexpr auto MAX_DELETE_RETRIES = 15u;
  // 最多尝试十五轮，每轮重新取得上传元对象属性。
  for (auto i = 0u; i < MAX_DELETE_RETRIES; i++) {
    ret = meta_obj->get_obj_attrs(y, dpp);
    // 上传已消失时按上传不存在返回，其他读错直接上送。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ << ": ERROR: failed to get obj attrs, obj=" << meta_obj
                        << " ret=" << ret << dendl;
      return (ret == -ENOENT) ? -ERR_NO_SUCH_UPLOAD : ret;
    }

    // 保存扫描前版本，用于检测扫描期间新完成的分段。
    RGWObjVersionTracker objv_tracker = meta_obj->get_version_tracker();

    do {
      // 逐页读取上传记录，元对象缺失时无法继续清理。
      ret = list_parts(dpp, cct, 1000, marker, &marker, &truncated, y);
      if (ret < 0) {
        ldpp_dout(dpp, 20) << __func__ << ": RadosMultipartUpload::list_parts returned " << ret << dendl;
        return (ret == -ENOENT) ? -ERR_NO_SUCH_UPLOAD : ret;
      }

      // 对每个已登记分段按有无清单选择删除方式。
      for (auto part_it = parts.begin(); part_it != parts.end(); ++part_it) {
        RadosMultipartPart* obj_part = dynamic_cast<RadosMultipartPart*>(part_it->second.get());

        // 无清单的分段直接用上传命名空间中的对象名删除。
        if (obj_part->info.manifest.empty()) {
          std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(
            rgw_obj_key(obj_part->oid, std::string(), RGW_OBJ_NS_MULTIPART));
          // 按原对象名分片，已被其他请求删除的分段不再报错。
          obj->set_hash_source(mp_obj.get_key());
          ret = obj->delete_object(dpp, y, 0, nullptr, nullptr);
          if (ret < 0 && ret != -ENOENT)
            return ret;
        } else {
          auto manifest_prefix = obj_part->info.manifest.get_prefix();
          // 每个段号维护独立前缀集合，允许同段号在重试时出现新版本。
          auto [it, inserted] = processed_prefixes.emplace(obj_part->info.num, boost::container::flat_set<std::string>{});
          if (not manifest_prefix.empty()) {
            // 已处理的非空前缀跳过回收和重复计费。
            if (it->second.find(manifest_prefix) != it->second.end()) {
              continue;
            }
            it->second.emplace(manifest_prefix);
          }

          auto target = meta_obj->get_obj();
          // 根据清单累积数据回收链，并从首个位置推导索引键。
          store->getRados()->update_gc_chain(dpp, target, obj_part->info.manifest, &chain);
          RGWObjManifest::obj_iterator oiter = obj_part->info.manifest.obj_begin(dpp);
          // 清单存在首条带时才提取用于摘除索引的分段头。
          if (oiter != obj_part->info.manifest.obj_end(dpp)) {
            std::unique_ptr<rgw::sal::Object> head = bucket->get_object(rgw_obj_key());
            rgw_raw_obj raw_head = oiter.get_location().get_raw_obj(store->getRados());
            // 将物理头转换成逻辑键，避免直接拿物理对象名删索引。
            dynamic_cast<rgw::sal::RadosObject*>(head.get())->raw_obj_to_obj(raw_head);

            rgw_obj_index_key key;
            head->get_key().get_index_key(&key);
            remove_objs.push_back(key);

            // 历史版本另行清理，此处未检查其返回值。
            cleanup_part_history(dpp, null_yield, obj_part, remove_objs, it->second);
          }
        }
        // 累加本轮实际走到此处的段计费量，供中止时扣账。
        parts_accounted_size += obj_part->info.accounted_size;
      }
    } while (truncated);

    // 无回收服务时在当前请求内删除链中对象。
    if (store->getRados()->get_gc() == nullptr) {
      //Delete objects inline if gc hasn't been initialised (in case when bypass gc is specified)
      store->getRados()->delete_objs_inline(dpp, chain, mp_obj.get_upload_id(), y);
    } else {
      /* use upload id as tag and do it synchronously */
      // 等待回收链提交结果，使用上传标识作为回收标签。
      auto [ret, leftover_chain] = store->getRados()->send_chain_to_gc(chain, mp_obj.get_upload_id(), y);
      // 失败且仍有剩余链时才处理未交接的部分。
      if (ret < 0 && leftover_chain) {
        ldpp_dout(dpp, 5) << __func__ << ": gc->send_chain() returned " << ret << dendl;
        if (ret == -ENOENT) {
          return -ERR_NO_SUCH_UPLOAD;
        }
        //Delete objects inline if send chain to gc fails
        // 除上传不存在外，尝试直接删除剩余对象。
        store->getRados()->delete_objs_inline(dpp, *leftover_chain, mp_obj.get_upload_id(), y);
      }
    }

    // 为上传元对象创建独立删除请求，明确关闭桶版本化语义。
    std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = meta_obj->get_delete_op();
    del_op->params.bucket_owner = bucket->get_info().owner;
    del_op->params.versioning_status = 0;
    // 附带移除分段头索引项，空列表无需传入。
    if (!remove_objs.empty()) {
      del_op->params.remove_objs = &remove_objs;
    }

    // 标记中止上传并传入累计计费量和扫描前的版本。
    del_op->params.abortmp = true;
    del_op->params.parts_accounted_size = parts_accounted_size;
    del_op->params.objv_tracker = &objv_tracker;

    // and also remove the metadata obj
    // 条件删除元对象，防止漏掉扫描期间并发登记的分段。
    ret = del_op->delete_obj(dpp, y, 0);
    // 只有版本竞争导致的取消才重试，其余情况保留本轮结果退出。
    if (ret != -ECANCELED) {
      if (ret < 0) {
        ldpp_dout(dpp, 20) << __func__ << ": del_op.delete_obj returned " << ret << dendl;
      }
      break;
    }
    ldpp_dout(dpp, 20) << "deleting meta_obj is cancelled due to mismatch cls_version: " << objv_tracker << dendl;
    // 清空本轮物理链并从头重列，已处理前缀和索引键仍保留。
    chain.objs.clear();
    marker = 0;
  }

  // 重试耗尽时保留取消错误，缺失则转换为上传不存在。
  return (ret == -ENOENT) ? -ERR_NO_SUCH_UPLOAD : ret;
}

// 在上传命名空间构造元对象句柄，不指定数据版本。
std::unique_ptr<rgw::sal::Object> RadosMultipartUpload::get_meta_obj()
{
  return bucket->get_object(rgw_obj_key(get_meta(), string(), mp_ns));
}

// 排他创建上传元对象，记录后续写段和完成时所需的配置。
int RadosMultipartUpload::init(const DoutPrefixProvider *dpp, optional_yield y, ACLOwner& owner, rgw_placement_rule& dest_placement, rgw::sal::Attrs& attrs)
{
  int ret;
  std::string oid = mp_obj.get_key();
  RGWObjectCtx obj_ctx(store);
  const req_context rctx{dpp, y, nullptr};

  // 每次重试都生成新的上传标识，避免覆盖同键下另一笔上传。
  do {
    char buf[33];
    string tmp_obj_name;
    std::unique_ptr<rgw::sal::Object> obj;
    // 将随机串接到新版上传标识前缀之后。
    gen_rand_alphanumeric(store->ctx(), buf, sizeof(buf) - 1);
    std::string upload_id = MULTIPART_UPLOAD_ID_PREFIX; /* v2 upload id */
    upload_id.append(buf);

    // 由原对象名和上传标识重新派生本轮元对象名。
    mp_obj.init(oid, upload_id);
    tmp_obj_name = mp_obj.get_meta();

    obj = bucket->get_object(rgw_obj_key(tmp_obj_name, string(), mp_ns));
    // the meta object will be indexed with 0 size, we c
    // 元对象使用额外数据区，索引分片沿用原对象名。
    obj->set_in_extra_data(true);
    obj->set_hash_source(oid);


    const RGWBucketInfo& bucket_info = obj->get_bucket()->get_info();

    // 绑定桶布局和本次上传上下文，准备写入元对象头。
    RGWRados::Object op_target(store->getRados(), bucket_info,
			       obj_ctx, obj->get_obj());
    RGWRados::Object::Write obj_op(&op_target);

    // 内部上传记录不参与桶版本化，单独记录上传人与桶所有者。
    op_target.set_versioning_disabled(true); /* no versioning for multipart meta */
    obj_op.meta.owner = owner;
    obj_op.meta.bucket_owner = bucket_info.owner;
    // 以分段元数据类别排他创建，并接收实际修改时间。
    obj_op.meta.category = RGWObjCategory::MultiMeta;
    obj_op.meta.flags = PUT_OBJ_CREATE_EXCL;
    obj_op.meta.mtime = &mtime;

    multipart_upload_info upload_info;
    // 将目标放置与校验设置编码到后续各段共享的上传信息中。
    upload_info.dest_placement = dest_placement;
    upload_info.cksum_type = cksum_type;
    upload_info.cksum_flags = cksum_flags;

    // 仅在显式提供法律保留设置时写入存在标志及其值。
    if (obj_legal_hold) {
      upload_info.obj_legal_hold_exist = true;
      upload_info.obj_legal_hold = (*obj_legal_hold);
    }
    // 保留期限也单独记录是否提供，完成时才复制到成品。
    if (obj_retention) {
      upload_info.obj_retention_exist = true;
      upload_info.obj_retention = (*obj_retention);
    }

    bufferlist bl;
    // 将上传配置作为元对象正文写入。
    encode(upload_info, bl);
    obj_op.meta.data = &bl;

    // 正文长度按编码字节数传入，计费量为零，重名才换标识重试。
    ret = obj_op.write_meta(bl.length(), 0, attrs, rctx, get_trace(), false);
  } while (ret == -EEXIST);

  return ret;
}

// 从上传元对象的映射表按段号分页，兼容键序不等于段号顺序的旧记录。
int RadosMultipartUpload::list_parts(const DoutPrefixProvider *dpp, CephContext *cct,
				     int num_parts, int marker,
				     int *next_marker, bool *truncated, optional_yield y,
				     bool assume_unsorted)
{
  map<string, bufferlist> parts_map;
  map<string, bufferlist>::iterator iter;

  // 在上传命名空间构造元对象键，并指定额外数据区。
  rgw_obj_key key(get_meta(), std::string(), RGW_OBJ_NS_MULTIPART);
  rgw_obj obj(bucket->get_key(), key);
  obj.in_extra_data = true;

  rgw_raw_obj raw_obj;
  // 根据放置规则取得物理元对象的映射表接口。
  store->getRados()->obj_to_raw(bucket->get_placement_rule(), obj, &raw_obj);
  auto sysobj = store->svc()->sysobj->get_obj(raw_obj);

  // 新版上传默认尝试有序读取，回退调用会显式禁用该假设。
  bool sorted_omap = is_v2_upload_id(get_upload_id()) && !assume_unsorted;

  // 每页重新填充分段容器，避免上页条目混入。
  parts.clear();

  int ret;
  // 有序路径将标记补齐为八位数字，使键的字典序对应段号顺序。
  if (sorted_omap) {
    string p;
    p = "part.";
    char buf[32];

    snprintf(buf, sizeof(buf), "%08d", marker);
    p.append(buf);

    // 从标记之后多取一项，用它判断本页是否截断。
    ret = sysobj.omap().get_vals(dpp, p, num_parts + 1, &parts_map,
                                 nullptr, y);
  } else {
    // 无法依赖键序时读取全部映射，再按解码后的段号排序。
    ret = sysobj.omap().get_all(dpp, &parts_map, y);
  }
  // 映射读取出错时本页分段容器已清空。
  if (ret < 0) {
    return ret;
  }

  int i;
  int last_num = 0;

  // 首个预期段号为上一页末段加一。
  uint32_t expected_next = marker + 1;

  // 有序路径只解码本页，无序路径必须检查全部候选。
  for (i = 0, iter = parts_map.begin();
       (i < num_parts || !sorted_omap) && iter != parts_map.end();
       ++iter, ++i) {
    bufferlist& bl = iter->second;
    auto bli = bl.cbegin();
    std::unique_ptr<RadosMultipartPart> part = std::make_unique<RadosMultipartPart>();
    try {
      // 不能解码分段记录时停止，避免用损坏清单完成上传。
      decode(part->info, bli);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: could not part info, caught buffer::error" <<
	dendl;
      return -EIO;
    }
    if (sorted_omap) {
      // 段号不连续可能是缺段或混用旧键，不能继续依赖范围查询。
      if (part->info.num != expected_next) {
        /* ouch, we expected a specific part num here, but we got a
         * different one. Either a part is missing, or it could be a
         * case of mixed rgw versions working on the same upload,
         * where one gateway doesn't support correctly sorted omap
         * keys for multipart upload just assume data is unsorted.
         */
        // 用原标记重新全量读取，强制无序模式避免重复回退。
        return list_parts(dpp, cct, num_parts, marker, next_marker, truncated, y, true);
      }
      expected_next++;
    }
    // 无序路径只保留标记之后的段，按数值段号插入有序容器。
    if (sorted_omap ||
      (int)part->info.num > marker) {
      last_num = part->info.num;
      parts[part->info.num] = std::move(part);
    }
  }

  // 有序路径根据预读项是否尚未消费判断截断。
  if (sorted_omap) {
    if (truncated) {
      *truncated = (iter != parts_map.end());
    }
  } else {
    /* rebuild a map with only num_parts entries */
    // 无序路径从排好序的容器移出本页，重新计算真正的末段号。
    std::map<uint32_t, std::unique_ptr<MultipartPart>> new_parts;
    std::map<uint32_t, std::unique_ptr<MultipartPart>>::iterator piter;
    // 按数值段号截取前若干项，同时保留最后实际返回的段号。
    for (i = 0, piter = parts.begin();
	 i < num_parts && piter != parts.end();
	 ++i, ++piter) {
      last_num = piter->first;
      new_parts[piter->first] = std::move(piter->second);
    }

    // 排序后仍有条目未移出才表示存在下一页。
    if (truncated) {
      *truncated = (piter != parts.end());
    }

    // 替换为裁剪后的页，丢弃本轮多读的条目。
    parts.swap(new_parts);
  }

  // 请求续页标记时返回最后保留的段号，未取到段时初值为零。
  if (next_marker) {
    *next_marker = last_num;
  }

  return 0;
}

// 校验分段列表并拼接清单，最后用成品头引用各段已有的数据。
int RadosMultipartUpload::complete(const DoutPrefixProvider *dpp,
				   optional_yield y, CephContext* cct,
				   map<int, string>& part_etags,
				   list<rgw_obj_index_key>& remove_objs,
				   uint64_t& accounted_size, bool& compressed,
				   RGWCompressionInfo& cs_info, off_t& ofs,
				   std::string& tag, ACLOwner& owner,
				   uint64_t olh_epoch,
				   rgw::sal::Object* target_obj,
				   prefix_map_t& processed_prefixes,
           const char *if_match,
           const char *if_nomatch)
{
  // 最终实体标签从各段摘要的二进制值计算，无需重读全部正文。
  char final_etag[CEPH_CRYPTO_MD5_DIGESTSIZE];
  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  bool truncated;
  int ret;

  // 总段数用于末页核对，已处理数用于跨页识别最后一段。
  int total_parts = 0;
  int handled_parts = 0;
  int max_parts = 1000;
  int marker = 0;
  // 最小段大小以字节计，请求提供的段号和标签按序遍历。
  uint64_t min_part_size = cct->_conf->rgw_multipart_min_part_size;
  auto etags_iter = part_etags.begin();
  rgw::sal::Attrs& attrs = target_obj->get_attrs();

  // Check if this is AEAD encryption to track plaintext size
  // 认证加密对象还需累计明文长度并保存各段解密信息。
  bool is_aead = false;
  uint64_t plaintext_ofs = 0;
  auto mode_iter = attrs.find(RGW_ATTR_CRYPT_MODE);
  // 从成品属性判断是否走分段认证加密路径。
  if (mode_iter != attrs.end()) {
    std::string crypt_mode = mode_iter->second.to_str();
    is_aead = is_aead_mode(crypt_mode);
  }
  // AEAD: (S3 part number, GCM salt) per selected part, in manifest-segment order.
  std::vector<std::pair<uint32_t, std::string>> part_keys;

  do {
    // 从上传元对象逐页读出实际分段，缺失转换为上传不存在。
    ret = list_parts(dpp, cct, max_parts, marker, &marker, &truncated, y);
    if (ret == -ENOENT) {
      ret = -ERR_NO_SUCH_UPLOAD;
    }
    if (ret < 0)
      return ret;

    // 全部页读完才能核对存储段数与请求段数是否一致。
    total_parts += parts.size();
    // 末页发现数量不等就拒绝发布，即使已处理的各段都通过校验。
    if (!truncated && total_parts != (int)part_etags.size()) {
      ldpp_dout(dpp, 0) << "NOTICE: total parts mismatch: have: " << total_parts
		       << " expected: " << part_etags.size() << dendl;
      ret = -ERR_INVALID_PART;
      return ret;
    }

    // 请求迭代器跨页保留，与本页按段号排序的记录同步前进。
    for (auto obj_iter = parts.begin(); etags_iter != part_etags.end() && obj_iter != parts.end(); ++etags_iter, ++obj_iter, ++handled_parts) {
      RadosMultipartPart* part = dynamic_cast<rgw::sal::RadosMultipartPart*>(obj_iter->second.get());
      uint64_t part_size = part->get_size();
      // 除请求最后一段外，按计费字节数检查最小段大小。
      if (handled_parts < (int)part_etags.size() - 1 &&
          part_size < min_part_size) {
        ret = -ERR_TOO_SMALL;
        return ret;
      }

      char petag[CEPH_CRYPTO_MD5_DIGESTSIZE];
      // 同一位置的段号必须相符，数量相同仍可能引用不同分段。
      if (etags_iter->first != (int)obj_iter->first) {
        ldpp_dout(dpp, 0) << "NOTICE: parts num mismatch: next requested: "
			 << etags_iter->first << " next uploaded: "
			 << obj_iter->first << dendl;
        ret = -ERR_INVALID_PART;
        return ret;
      }
      // 去掉请求标签的引号后与已存标签比较，拒绝被覆盖的旧段。
      string part_etag = rgw_string_unquote(etags_iter->second);
      if (part_etag.compare(part->get_etag()) != 0) {
        ldpp_dout(dpp, 0) << "NOTICE: etag mismatch: part: " << etags_iter->first
			 << " etag: " << etags_iter->second << dendl;
        ret = -ERR_INVALID_PART;
        return ret;
      }

      // 将十六进制标签还原成原始摘要字节再参与整体计算。
      hex_to_buf(part->get_etag().c_str(), petag,
		CEPH_CRYPTO_MD5_DIGESTSIZE);
      hash.Update((const unsigned char *)petag, sizeof(petag));

      RGWUploadPartInfo& obj_part = part->info;

      /* update manifest for part */
      // 先按默认上传命名方式构造待摘除的分段头键。
      string oid = mp_obj.get_part(part->info.num);
      rgw_obj src_obj;
      src_obj.init_ns(bucket->get_key(), oid, mp_ns);

      // 每个段号保留其有效前缀，供完成后的孤立分段清理识别。
      auto [it, inserted] = processed_prefixes.emplace(part->info.num, boost::container::flat_set<std::string>{});

      // 缺少清单就无法将这段数据接入成品，按非法分段返回。
      if (obj_part.manifest.empty()) {
        ldpp_dout(dpp, 0) << "ERROR: empty manifest for object part: obj="
			 << src_obj << dendl;
        ret = -ERR_INVALID_PART;
        return ret;
      } else {
        // 按段序拼接布局，成品直接复用已有条带。
        manifest.append(dpp, obj_part.manifest, store->svc()->zone->get_zonegroup(), store->svc()->zone->get_zone_params());
        auto manifest_prefix = part->info.manifest.get_prefix();
        // 非空清单前缀优先于默认名，实际头键与保护集合必须一致。
        if (not manifest_prefix.empty()) {
          // It has an explicit prefix. Override the default one.
          src_obj.init_ns(bucket->get_key(), manifest_prefix + "." + std::to_string(part->info.num), mp_ns);
	  it->second.emplace(manifest_prefix);
        }
      }

      // 由分段压缩类型判定是否需要合并压缩块表。
      bool part_compressed = (obj_part.cs_info.compression_type != "none");
      // 后续各段需匹配压缩状态、算法及已有的压缩器附加信息。
      if ((handled_parts > 0) &&
          ((part_compressed != compressed) ||
           (cs_info.compression_type != obj_part.cs_info.compression_type) ||
           (cs_info.compressor_message.has_value() &&
           (cs_info.compressor_message != obj_part.cs_info.compressor_message)))) {
          ldpp_dout(dpp, 0) << "ERROR: compression type or compressor message was changed during multipart upload ("
                            << cs_info.compression_type << ">>" << obj_part.cs_info.compression_type << "), "
                            << cs_info.compressor_message << ">>" << obj_part.cs_info.compressor_message << ") "
                            << dendl;
          ret = -ERR_INVALID_PART;
          return ret;
      }

      // 未压缩的段无需建立偏移映射。
      if (part_compressed) {
        int64_t new_ofs; // offset in compression data for new part
        // 新段的压缩偏移接在前一块末尾，首块从零开始。
        if (cs_info.blocks.size() > 0)
          new_ofs = cs_info.blocks.back().new_ofs + cs_info.blocks.back().len;
        else
          new_ofs = 0;
        // 每块原始偏移加上已累计的原文长度，压缩偏移按块长推进。
        for (const auto& block : obj_part.cs_info.blocks) {
          compression_block cb;
          cb.old_ofs = block.old_ofs + cs_info.orig_size;
          cb.new_ofs = new_ofs;
          cb.len = block.len;
          cs_info.blocks.push_back(cb);
          new_ofs = cb.new_ofs + cb.len;
        }
        // 首个压缩段确定成品算法和可选压缩器信息。
        if (!compressed) {
          cs_info.compression_type = obj_part.cs_info.compression_type;
          if (obj_part.cs_info.compressor_message.has_value())
            cs_info.compressor_message = obj_part.cs_info.compressor_message;
        }
        // 累计未压缩字节数，供下一段换算原始偏移。
        cs_info.orig_size += obj_part.cs_info.orig_size;
        compressed = true;
      }

      rgw_obj_index_key remove_key;
      // 只将当前段头的索引键加入移除列表，成品仍需引用其数据。
      src_obj.key.get_index_key(&remove_key);

      remove_objs.push_back(remove_key);

      // 另行清理被覆盖的旧前缀，这里没有检查清理返回值。
      cleanup_part_history(dpp, y, part, remove_objs, it->second);

      // 分别累加物理布局长度和计费长度，两者可能因压缩等不同。
      ofs += obj_part.size;
      accounted_size += obj_part.accounted_size;

      // Track plaintext size for AEAD encryption
      // 认证加密时保留实际段号和该段盐值，供按段读取。
      if (is_aead) {
        part_keys.push_back({obj_part.num, obj_part.crypt_salt});
        // 压缩段用计费长度，其他段按加密布局换算明文长度。
        if (part_compressed) {
          // For compressed parts, use the uncompressed size directly
          plaintext_ofs += obj_part.accounted_size;
        } else {
          plaintext_ofs += aead_encrypted_to_plaintext_size(obj_part.size);
        }
      }
    }
  } while (truncated);
  // 全部分段验证通过后才结束摘要计算。
  hash.Final((unsigned char *)final_etag);

  bufferlist etag_bl;
  append_bl(etag_bl, CEPH_CRYPTO_MD5_DIGESTSIZE * 2 + 16, [&](auto iter) {
    auto start = iter;
    // 十六进制摘要后接连字符及段数，形成分段对象实体标签。
    iter = buf_to_hex(final_etag, iter);
    iter = fmt::format_to(iter, "-{}", part_etags.size());
    ldpp_dout(dpp, 10) << "calculated etag: " << std::string_view{start, iter}
                       << dendl;
    return iter;
  });
  attrs[RGW_ATTR_ETAG] = std::move(etag_bl);

  rgw_placement_rule* ru;
  ru = &placement;
  // 单独接收上传属性，避免覆盖刚合成的目标属性。
  rgw::sal::Attrs mpu_attrs; // don't overwrite the target object attrs we are updating
  // 此处没有立即检查读取结果，后续写头会重新赋值给返回码。
  ret = RadosMultipartUpload::get_info(dpp, y, &ru, &mpu_attrs);

  // 上传时指定的保留期限需要编码进成品属性。
  if (upload_information.obj_retention_exist) {
    bufferlist obj_retention_bl;
    upload_information.obj_retention.encode(obj_retention_bl);
    attrs[RGW_ATTR_OBJECT_RETENTION] = std::move(obj_retention_bl);
  }
  // 法律保留独立于保留期限，存在时同样移交给成品。
  if (upload_information.obj_legal_hold_exist) {
    bufferlist obj_legal_hold_bl;
    upload_information.obj_legal_hold.encode(obj_legal_hold_bl);
    attrs[RGW_ATTR_OBJECT_LEGAL_HOLD] = std::move(obj_legal_hold_bl);
  }

  // 压缩对象保存合并后的块表，支持后续范围读取。
  if (compressed) {
    // write compression attribute to full object
    bufferlist tmp;
    encode(cs_info, tmp);
    attrs[RGW_ATTR_COMPRESSION] = tmp;
  }

  // For AEAD encryption: store total plaintext size (calculated during loop)
  // 认证加密对象以十进制字符串保存原始字节数。
  if (is_aead) {
    bufferlist bl;
    bl.append(std::to_string(plaintext_ofs));
    attrs[RGW_ATTR_CRYPT_ORIGINAL_SIZE] = std::move(bl);

    // Store (S3 part number, GCM salt) pairs (collected in selection order
    // above) for correct key derivation during decrypt.
    // 段号和盐值按清单顺序编码，不能用连续序号替代实际段号。
    bufferlist part_keys_bl;
    using ceph::encode;
    encode(part_keys, part_keys_bl);
    attrs[RGW_ATTR_CRYPT_PART_NUMS] = std::move(part_keys_bl);
    ldpp_dout(dpp, 20) << "Stored CRYPT_PART_NUMS with " << part_keys.size()
                       << " parts" << dendl;
  }

  // 在最终对象的上下文上启用原子写，避免把上传元对象当成目标。
  target_obj->set_atomic(true);

  const RGWBucketInfo& bucket_info = target_obj->get_bucket()->get_info();
  RGWRados::Object op_target(store->getRados(), bucket_info,
			     dynamic_cast<RadosObject*>(target_obj)->get_ctx(),
			     target_obj->get_obj());
  RGWRados::Object::Write obj_op(&op_target);

  // 同一写请求携带成品清单及需要从索引摘除的分段键。
  obj_op.meta.manifest = &manifest;
  obj_op.meta.remove_objs = &remove_objs;

  // 用请求标签关联本次修改，并区分成品所有者和桶所有者。
  obj_op.meta.ptag = &tag; /* use req_id as operation tag */
  obj_op.meta.owner = owner;
  obj_op.meta.bucket_owner = bucket_info.owner;
  obj_op.meta.flags = PUT_OBJ_CREATE;
  // 标明本次替换尾部且属于分段完成，交由底层处理相应计费。
  obj_op.meta.modify_tail = true;
  obj_op.meta.completeMultipart = true;
  // 传递逻辑头代次及对既有成品的匹配条件。
  obj_op.meta.olh_epoch = olh_epoch;
  obj_op.meta.if_match = if_match;
  obj_op.meta.if_nomatch = if_nomatch;

  const req_context rctx{dpp, y, nullptr};
  // 写成品头并发起索引更新，上传元对象仍由上层另行条件删除。
  ret = obj_op.write_meta(ofs, accounted_size, attrs, rctx, get_trace());
  // 提交失败由请求层停止后续的上传元对象删除。
  if (ret < 0)
    return ret;

  return ret;
}

// 分别满足放置与属性查询，缓存不足才读取上传元对象。
int RadosMultipartUpload::get_info(const DoutPrefixProvider *dpp, optional_yield y, rgw_placement_rule** rule, rgw::sal::Attrs* attrs)
{
  // 两项输出都不需要时不触发存储访问。
  if (!rule && !attrs) {
    return 0;
  }

  /* Handle caching */
  if (rule) {
    // 缓存命中时返回成员地址，其有效期受上传句柄限制。
    if (!placement.empty()) {
      *rule = &placement;
      // 只请求放置时无需再查属性。
      if (!attrs) {
	/* Don't need attrs, done */
	return 0;
      }
    } else {
      // 空指针标记仍需从元对象正文解码放置规则。
      *rule = nullptr;
    }
  }

  if (attrs) {
    // 仅非空属性缓存可命中，放置也已满足时才提前结束。
    if (!cached_attrs.empty()) {
      *attrs = cached_attrs;
      if (!rule || *rule != nullptr)
        return 0;
    }
  }

  /* We need either attributes or placement, so we need a read */
  std::unique_ptr<rgw::sal::Object> meta_obj;
  // 按上传元对象键定位额外数据区。
  meta_obj = get_meta_obj();
  meta_obj->set_in_extra_data(true);

  multipart_upload_info upload_info;
  bufferlist headbl;

  /* Read the obj head which contains the multipart_upload_info */
  // 准备读操作并请求预取头部配置。
  std::unique_ptr<rgw::sal::Object::ReadOp> read_op = meta_obj->get_read_op();
  meta_obj->set_prefetch_data();

  int ret = read_op->prepare(y, dpp);
  if (ret < 0) {
    // 元对象缺失转换为上传不存在，保留其他准备错误。
    if (ret == -ENOENT) {
      return -ERR_NO_SUCH_UPLOAD;
    }
    return ret;
  }

  /* Cache attrs filled in by prepare */
  // 先缓存准备阶段取得的属性并提取跟踪上下文。
  cached_attrs = meta_obj->get_attrs();

  extract_span_context(meta_obj->get_attrs(), trace_ctx);

  if (attrs) {
    *attrs = cached_attrs;
    // 仅需属性或放置已命中时跳过正文读取。
    if (!rule || *rule != nullptr) {
      /* placement was cached; don't actually read */
      return 0;
    }
  }

  /* Now read the placement from the head */
  // 从头部零偏移读取上传配置，读取上限来自网关块大小配置。
  ret = read_op->read(0, store->ctx()->_conf->rgw_max_chunk_size, headbl, y, dpp);
  if (ret < 0) {
    // 正文读取时对象也可能被并发移除。
    if (ret == -ENOENT) {
      return -ERR_NO_SUCH_UPLOAD;
    }
    return ret;
  }

  // 空头部没有有效上传配置，同样按上传不存在处理。
  if (headbl.length() <= 0) {
    return -ERR_NO_SUCH_UPLOAD;
  }

  /* Decode multipart_upload_info */
  auto hiter = headbl.cbegin();
  try {
    // 解码失败按存储错误返回，不发布未解析的规则。
    decode(upload_info, hiter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: failed to decode multipart upload info" << dendl;
    return -EIO;
  }
  // 缓存校验参数和完整上传信息，再返回内部放置规则地址。
  cksum_type = upload_info.cksum_type;
  cksum_flags = upload_info.cksum_flags;
  placement = upload_info.dest_placement;
  upload_information = upload_info;
  *rule = &placement;

  return 0;
}

// 为单个上传分段建立写入器，绑定上传标识和段号。
std::unique_ptr<Writer> RadosMultipartUpload::get_writer(
				  const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t part_num,
				  const std::string& part_num_str)
{
  // 复用目标桶信息和对象状态，单独分配本段的异步写窗口。
  RGWBucketInfo& bucket_info = obj->get_bucket()->get_info();
  RGWObjectCtx& obj_ctx = static_cast<RadosObject*>(obj)->get_ctx();
  auto aio = rgw::make_throttle(store->ctx()->_conf->rgw_put_obj_min_window_size, y);
  // 写入器接管节流器，并保留数值段号与原始字符串供命名使用。
  return std::make_unique<RadosMultipartWriter>(dpp, y, get_upload_id(),
				 bucket_info, obj_ctx,
				 obj->get_obj(), store, std::move(aio), owner,
				 ptail_placement_rule, part_num, part_num_str, obj->get_trace());
}

// 将分段互斥器绑定到元对象所在池和物理名称。
MPRadosSerializer::MPRadosSerializer(const DoutPrefixProvider *dpp, optional_yield y,
                                     RadosStore* store, RadosObject* obj,
                                     const std::string& lock_name)
  : dpp(dpp),
    y(y),
    lock_state(lock_name),
    // 续租协程、定时器和完成通知共用串行执行器。
    ex(boost::asio::make_strand(store->get_io_context())),
    timer(ex),
    cond(ex)
{
  rgw_pool meta_pool;
  rgw_raw_obj raw_obj;

  // 从逻辑对象取得物理名称，再按桶放置规则打开操作池。
  obj->get_raw_obj(&raw_obj);
  oid = raw_obj.oid;
  store->getRados()->get_obj_data_pool(obj->get_bucket()->get_placement_rule(),
				       obj->get_obj(), &meta_pool);
  store->getRados()->open_pool_ctx(dpp, meta_pool, ioctx, true, true);
}

// 析构前停止续租，避免后台协程继续使用成员引用。
MPRadosSerializer::~MPRadosSerializer()
{
  // stop the renewal coroutine if unlock() wasn't called
  stop_renewal();
}

// 在租约到期前周期性续租，失败后撤销本地持锁标志。
static void renewal(const DoutPrefixProvider* dpp,
                    rgw::sal::MPSerializer& serializer,
                    librados::IoCtx& ioctx,
                    const std::string& oid,
                    rados::cls::lock::Lock lock,
                    auto& timer,
                    ceph::timespan dur,
                    boost::asio::yield_context yield)
{
  // 每隔半个租期续一次，每次请求完整租期。
  const ceph::timespan renew_every = dur / 2;
  lock.set_duration(dur);
  // 只允许续已有锁，租约丢失后不能把重新抢锁误当成连续持有。
  lock.set_must_renew(true);

  // run the renewal loop until canceled
  // 每轮检查协程取消状态，定时等待出错也会结束循环。
  while (yield.get_cancellation_state().cancelled() == boost::asio::cancellation_type::none) {
    boost::system::error_code ec;
    timer.expires_after(renew_every);
    // 等待期间让出执行器，停止路径可投递取消信号。
    timer.async_wait(yield[ec]);
    // 定时器等待被取消或报错时退出，不再向远端续锁。
    if (ec) {
      break;
    }

    // for renewal testing, inject an error from lock renewal
    ceph_assert(dpp->get_cct());
    int ret = dpp->get_cct()->_conf.get_val<int64_t>("rgw_mp_lock_inject_renewal_error");
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "MPSerializer lock renewal on "
          << oid << " failed with injected error " << ret << dendl;
      serializer.clear_locked();
      return;
    }

    librados::ObjectWriteOperation op;
    // 要求元对象仍存在，避免续租重新创建已完成或中止的上传。
    op.assert_exists();
    lock.lock_exclusive(&op);
    // 在同一对象操作中检查存在并续独占锁。
    ret = rgw_rados_operate(dpp, ioctx, oid, std::move(op), yield);
    // 上层在调用合并前检查持锁标志，检查之后才发生的续租失败不会自动中断合并。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: MPSerializer lock renewal on "
          << oid << " failed with " << ret << ". If this upload completes, "
          "a racing request may overwrite and corrupt it." << dendl;
      serializer.clear_locked();
      return;
    }
  }
  ldpp_dout(dpp, 20) << "MPSerializer lock renewal canceled" << dendl;
}

// 启动可取消的续租协程，退出时唤醒停止方。
void MPRadosSerializer::start_renewal(ceph::timespan dur)
{
  // 本地互斥量保护启动和退出标志，远端上传互斥由对象锁负责。
  auto lock = std::lock_guard{mutex};
  renew_started = true;

  // spawn a cancellable lock renewal coroutine that notifies a condition
  // variable on completion
  // 完成处理器引用互斥器成员，停止方要等它发出通知。
  struct renewal_completion {
    // 与停止路径共用同一把锁，串行化状态检查和完成通知。
    std::mutex& mutex;
    // 条件变量用于等待协程退出，不代表远端锁已释放。
    ceph::async::async_cond<>& cond;
    // 该引用指向退出标志，正常结束和取消都会置位。
    bool& done;

    // 无论协程如何结束，都在锁内先标记完成再通知等待者。
    void operator()(std::exception_ptr) {
      auto lock = std::unique_lock{mutex};
      done = true;
      cond.notify(lock);
    }
  };
  auto completion = renewal_completion{mutex, cond, renew_canceled};

  using namespace boost::asio;
  // 在串行执行器启动协程并绑定取消槽及退出处理器。
  spawn(ex,
      [this, dur] (yield_context yield) {
        renewal(this->dpp, *this, ioctx, oid, lock_state, timer, dur, yield);
      }, bind_cancellation_slot(signal.slot(),
                                bind_executor(ex, std::move(completion))));
}

// 请求停止续租并等到协程不再访问本对象。
void MPRadosSerializer::stop_renewal()
{
  // 与启动和完成回调共用互斥量，避免检查后错过完成通知。
  auto lock = std::unique_lock{mutex};
  // 未启动或已结束时没有需要等待的续租任务。
  if (!renew_started || // never started
      renew_canceled) { // already done
    return;
  }

  // signal cancellation
  // 在续租所在执行器发送终止信号，投递本身不表示协程已经退出。
  boost::asio::post(ex, [this] {
      signal.emit(boost::asio::cancellation_type::terminal); });

  // wait for notification of completion
  boost::system::error_code ec_ignored;
  // 条件等待释放互斥量，让完成回调有机会置位并唤醒本方。
  // 通知方投递的等待处理器重新取得这把锁后才恢复等待者。
  cond.async_wait(lock, rgw::maybe_yield(dpp, y, ec_ignored));
}

// 在已存在的上传元对象上申请有限期独占锁。
int MPRadosSerializer::try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y)
{
  librados::ObjectWriteOperation op;
  // 将存在性检查与首次加锁合并，避免锁住已消失的上传。
  op.assert_exists();
  lock_state.set_duration(dur);
  // 首次获取不接受续租语义，防止把重复申请当作成功。
  lock_state.set_may_renew(false);
  lock_state.lock_exclusive(&op);
  int ret = rgw_rados_operate(dpp, ioctx, oid, std::move(op), y);
  // 远端加锁成功后才标记本地持锁并启动续租。
  if (! ret) {
    locked = true;

    start_renewal(dur);

    // for renewal testing, inject a delay after lock acquisition
    ceph_assert(dpp->get_cct());
    const auto inject_delay = dpp->get_cct()->_conf.get_val<int64_t>("rgw_mp_lock_inject_delay");
    if (inject_delay) {
      ldpp_dout(dpp, 10) << "MPSerializer injecting delay after lock..." << dendl;
      auto timer = Timer{ex, std::chrono::seconds(inject_delay)};
      if (y) {
        timer.async_wait(y.get_yield_context());
      } else {
        timer.wait();
      }
      ldpp_dout(dpp, 10) << "MPSerializer waking up after injected delay" << dendl;
    }
  }
  return ret;
}

// 先等待续租停止，再向元对象提交解锁操作。
int MPRadosSerializer::unlock(const DoutPrefixProvider *dpp, optional_yield y)
{
  // wait for the renewal coroutine to finish so it doesn't race with unlock
  stop_renewal();

  librados::ObjectWriteOperation op;
  // 元对象可能已被完成请求删除，解锁不应重新建对象。
  op.assert_exists();
  lock_state.unlock(&op);
  return rgw_rados_operate(dpp, ioctx, oid, std::move(op), y);
}

// 生命周期任务按对象名锁定工作对象，以持有者标识区分竞争者。
LCRadosSerializer::LCRadosSerializer(RadosStore* store, const std::string& _oid, const std::string& lock_name, const std::string& cookie) :
  StoreLCSerializer(_oid),
  lock(lock_name)
{
  ioctx = &store->getRados()->lc_pool_ctx;
  lock.set_cookie(cookie);
}

// 在生命周期池的指定对象上按给定租期申请独占锁。
int LCRadosSerializer::try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y)
{
  librados::ObjectWriteOperation op;
  lock.set_duration(dur);
  lock.lock_exclusive(&op);
  return rgw_rados_operate(dpp, *ioctx, oid, std::move(op), y);
}

// 只对仍存在的工作对象使用原持有者标识解锁。
int LCRadosSerializer::unlock(const DoutPrefixProvider *dpp, optional_yield y)
{
  librados::ObjectWriteOperation op;
  op.assert_exists();
  lock.unlock(&op);
  return rgw_rados_operate(dpp, *ioctx, oid, std::move(op), y);
}

// 按标记查询生命周期工作对象中的指定桶任务。
int RadosLifecycle::get_entry(const DoutPrefixProvider* dpp, optional_yield y,
                              const std::string& oid, const std::string& marker,
			      LCEntry& entry)
{
  librados::ObjectReadOperation op;
  bufferlist bl;
  // 构造对象类查询，响应先写入独立缓冲区。
  cls_rgw_lc_get_entry(op, marker, bl);

  auto& ioctx = *store->getRados()->get_lc_pool_ctx();
  // 在生命周期池执行读取，失败时不解码空响应。
  int ret = rgw_rados_operate(dpp, ioctx, oid, std::move(op), nullptr, y);
  if (ret < 0) {
    return ret;
  }

  cls_rgw_lc_entry cls_entry;
  // 另行检查对象类响应能否解码，再交付桶名、起始时间和状态。
  ret = cls_rgw_lc_get_entry_decode(bl, cls_entry);
  if (ret < 0) {
    return ret;
  }

  entry.bucket = std::move(cls_entry.bucket);
  entry.start_time = cls_entry.start_time;
  entry.status = cls_entry.status;
  return 0;
}

// 取标记之后的生命周期任务，供扫描器向前推进。
int RadosLifecycle::get_next_entry(const DoutPrefixProvider* dpp, optional_yield y,
                                   const std::string& oid, const std::string& marker,
				   LCEntry& entry)
{
  librados::ObjectReadOperation op;
  bufferlist bl;
  // 使用取下一项的对象类方法，避免重复取当前任务。
  cls_rgw_lc_get_next_entry(op, marker, bl);

  auto& ioctx = *store->getRados()->get_lc_pool_ctx();
  // 工作对象读取失败时保留调用者原来的输出。
  int ret = rgw_rados_operate(dpp, ioctx, oid, std::move(op), nullptr, y);
  if (ret < 0) {
    return ret;
  }

  cls_rgw_lc_entry cls_entry;
  // 解码成功后才把下一项的任务字段移入输出。
  ret = cls_rgw_lc_get_next_entry_decode(bl, cls_entry);
  if (ret < 0) {
    return ret;
  }

  entry.bucket = std::move(cls_entry.bucket);
  entry.start_time = cls_entry.start_time;
  entry.status = cls_entry.status;
  return 0;
}

// 将桶任务的开始时间和处理状态写入生命周期工作对象。
int RadosLifecycle::set_entry(const DoutPrefixProvider* dpp, optional_yield y,
                              const std::string& oid, const LCEntry& entry)
{
  cls_rgw_lc_entry cls_entry;

  // 按对象类记录格式复制任务字段，保留原始时间值。
  cls_entry.bucket = entry.bucket;
  cls_entry.start_time = entry.start_time;
  cls_entry.status = entry.status;

  librados::ObjectWriteOperation op;
  // 将设置条目的操作提交到指定生命周期分片。
  cls_rgw_lc_set_entry(op, cls_entry);

  auto& ioctx = *store->getRados()->get_lc_pool_ctx();
  return rgw_rados_operate(dpp, ioctx, oid, std::move(op), y);
}

// 从指定标记分页获取生命周期条目，每次替换输出列表。
int RadosLifecycle::list_entries(const DoutPrefixProvider* dpp, optional_yield y,
                                 const std::string& oid, const std::string& marker,
                                 uint32_t max_entries, std::vector<LCEntry>& entries)
{
  // 先清掉上页内容，读取失败时不会误用旧任务。
  entries.clear();

  librados::ObjectReadOperation op;
  bufferlist bl;
  // 由对象类根据标记和最大条数截取一页。
  cls_rgw_lc_list(op, marker, max_entries, bl);

  auto& ioctx = *store->getRados()->get_lc_pool_ctx();
  // 先检查分片读取结果，成功后再解析整页。
  int ret = rgw_rados_operate(dpp, ioctx, oid, std::move(op), nullptr, y);
  if (ret < 0) {
    return ret;
  }

  vector<cls_rgw_lc_entry> cls_entries;
  // 解码失败直接返回，不交付部分解析的记录。
  ret = cls_rgw_lc_list_decode(bl, cls_entries);
  if (ret < 0) {
    return ret;
  }

  // 按后端返回次序转换为生命周期任务。
  for (auto& entry : cls_entries) {
    entries.push_back(LCEntry{entry.bucket, entry.start_time, entry.status});
  }

  return ret;
}

// 从指定生命周期工作对象中移除桶任务。
int RadosLifecycle::rm_entry(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& oid, const LCEntry& entry)
{
  cls_rgw_lc_entry cls_entry;
  // 将待移除任务转换成对象类约定的条目格式。
  cls_entry.bucket = entry.bucket;
  cls_entry.start_time = entry.start_time;
  cls_entry.status = entry.status;

  librados::ObjectWriteOperation op;
  // 交由生命周期池中的目标对象执行删除并返回结果。
  cls_rgw_lc_rm_entry(op, cls_entry);

  auto& ioctx = *store->getRados()->get_lc_pool_ctx();
  return rgw_rados_operate(dpp, ioctx, oid, std::move(op), y);
}

// 读取生命周期分片的扫描进度及轮转时间。
int RadosLifecycle::get_head(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& oid, LCHead& head)
{
  librados::ObjectReadOperation op;
  bufferlist bl;
  // 头记录独立于桶任务，使用专门的对象类读取操作。
  cls_rgw_lc_get_head(op, bl);

  auto& ioctx = *store->getRados()->get_lc_pool_ctx();
  // 读取失败时不能用默认头覆盖调用者状态。
  int ret = rgw_rados_operate(dpp, ioctx, oid, std::move(op), nullptr, y);
  if (ret < 0) {
    return ret;
  }

  cls_rgw_lc_obj_head cls_head;
  // 仅解码成功才回填起始时间、分片轮转时间及继续扫描的位置。
  ret = cls_rgw_lc_get_head_decode(bl, cls_head);
  if (ret < 0) {
    return ret;
  }

  head.start_date = cls_head.start_date;
  head.shard_rollover_date = cls_head.shard_rollover_date;
  head.marker = std::move(cls_head.marker);
  return 0;
}

// 将生命周期扫描游标和本轮时间信息一并写回分片头。
int RadosLifecycle::put_head(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& oid, const LCHead& head)
{
  cls_rgw_lc_obj_head cls_head;

  // 保留标记与轮转时间的对应关系，供下次扫描继续使用。
  cls_head.marker = head.marker;
  cls_head.start_date = head.start_date;
  cls_head.shard_rollover_date = head.shard_rollover_date;

  librados::ObjectWriteOperation op;
  // 在对应生命周期分片执行头记录更新。
  cls_rgw_lc_put_head(op, cls_head);

  auto& ioctx = *store->getRados()->get_lc_pool_ctx();
  return rgw_rados_operate(dpp, ioctx, oid, std::move(op), y);
}

// 以分片对象、锁名和持有者标识构造生命周期互斥器。
std::unique_ptr<LCSerializer> RadosLifecycle::get_serializer(const std::string& lock_name,
							     const std::string& oid,
							     const std::string& cookie)
{
  return std::make_unique<LCRadosSerializer>(store, oid, lock_name, cookie);
}

// 将恢复任务的独占锁绑定到恢复池对象及持有者标识。
RadosRestoreSerializer::RadosRestoreSerializer(RadosStore* store, const std::string& _oid, const std::string& lock_name, const std::string& cookie) :
  StoreRestoreSerializer(_oid),
  ioctx(*store->getRados()->get_restore_pool_ctx()),
  lock(lock_name)
{
  lock.set_cookie(cookie);
}

// 设置租期后直接同步申请恢复对象的独占锁。
int RadosRestoreSerializer::try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y)
{
  lock.set_duration(dur);
  return lock.lock_exclusive((librados::IoCtx*)(&ioctx), oid);
}

// 在恢复对象仍存在的条件下按原持有者标识解锁。
int RadosRestoreSerializer::unlock(const DoutPrefixProvider *dpp, optional_yield y)
{
  librados::ObjectWriteOperation op;
  op.assert_exists();
  lock.unlock(&op);
  return rgw_rados_operate(dpp, ioctx, oid, std::move(op), y);
}

// 恢复服务同时保留传统池上下文及队列使用的新客户端上下文。
RadosRestore::RadosRestore(RadosStore* _st) : store(_st),
       	ioctx(*store->getRados()->get_restore_pool_ctx()),
	r(store->get_neorados()),
	neo_ioctx(*store->getRados()->get_restore_pool_neo_ctx()) {}

// 为指定恢复工作对象构造互斥器，竞争者使用各自的持有者标识。
std::unique_ptr<RestoreSerializer> RadosRestore::get_serializer(
							const std::string& lock_name,
							const std::string& oid,
							const std::string& cookie)
{
  return std::make_unique<RadosRestoreSerializer>(store, oid, lock_name, cookie);
}

// 按输入名称顺序创建恢复队列，后续以同一数组下标寻址。
int RadosRestore::initialize(const DoutPrefixProvider* dpp, optional_yield y,
		int n_objs, std::vector<std::string>& o_names)
{
  // 保存分片数和名称副本，名称向量须覆盖全部分片。
  num_objs = n_objs;
  obj_names = o_names;

  // 逐个创建队列，任何一项失败都会中止后续初始化。
  for (auto i=0; i < num_objs; i++) {
    std::unique_ptr<fifo::FIFO> fifo_tmp;
    try {
      // 将可选协程上下文交给队列创建操作。
      fifo_tmp = fifo::FIFO::create(dpp, r, obj_names[i], neo_ioctx, rgw::maybe_yield(dpp, y));
    // 系统异常转换成网关错误码，已加入的队列仍由本对象持有。
    } catch (const sys::system_error& e) {
      ldpp_dout(dpp, -1) << "creating fifo object for index=" << i
	   << ", objname=" << obj_names[i] << " failed : " << e.what() << dendl;
      return ceph::from_error_code(e.code());
    }

    // 空队列句柄单独按内存不足返回。
    if (!fifo_tmp) {
      return -ENOMEM;
    }
    ldpp_dout(dpp, 20) << "created fifo object for index=" << i
	   << ", objname=" << obj_names[i] << dendl;

    // 成功后才把队列所有权移入分片数组。
    fifos.push_back(std::move(fifo_tmp));
  }

  return 0;
}

// 清除名称并释放本地队列句柄，不在这里裁剪持久化任务。
void RadosRestore::finalize() {
  obj_names.clear();
  fifos.clear();
}


// 按输入顺序把恢复请求编码成独立队列项后批量提交。
int RadosRestore::add_entries(const DoutPrefixProvider* dpp, optional_yield y,
		int index, const std::vector<rgw::restore::RestoreEntry>& restore_entries) {
  std::deque<ceph::buffer::list> ent_list;

  // 每个请求使用独立缓冲区，便于消费者逐项解码。
  for (auto& entry : restore_entries) {
    bufferlist bl;

    encode(entry, bl);
    ent_list.push_back(std::move(bl));

  }

  ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__
		 << "Adding " << restore_entries.size() << " entries to FIFO:"
		 << obj_names[index] << dendl;

  // 整批进入同一分片，写入失败原样返回。
  int ret = push(dpp, y, index, std::move(ent_list));

  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: push() returned " << ret << dendl;
    return ret;
  }

  return 0;
}

// 将已编码的恢复任务批次推入指定队列。
int RadosRestore::push(const DoutPrefixProvider *dpp, optional_yield y,
		int index, std::deque<ceph::buffer::list>&& items) {
  ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__
		 << "Pushing entries to FIFO:" << obj_names[index] << dendl;
  try {
    // 下标由调用方选择，队列异常转换为负错误码。
    fifos[index]->push(dpp, items, rgw::maybe_yield(dpp, y));
  } catch (const sys::system_error& e) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
		 << ": unable to push to FIFO: " << obj_names[index]
		 << ": " << e.what() << dendl;
    return ceph::from_error_code(e.code());
  }
  return 0;
}

// 单条恢复任务直接移交编码缓冲区，无需组装批次。
int RadosRestore::push(const DoutPrefixProvider *dpp, optional_yield y,
		int index, ceph::buffer::list&& bl) {
  ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__
		 << "Pushing entry to FIFO:" << obj_names[index] << dendl;

  try {
    // 由对应分片接收任务，系统错误通过返回值传播。
    fifos[index]->push(dpp, std::move(bl), rgw::maybe_yield(dpp, y));
  } catch (const sys::system_error& e) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
		 << ": unable to push to FIFO: " << obj_names[index]
		 << ": " << e.what() << dendl;
    return ceph::from_error_code(e.code());
  }
  return 0;
}

// 将恢复任务与队列条目自带的标记和时间组合在一起。
struct rgw_restore_fifo_entry {
  // 队列标记标识消费位置，供后续裁剪使用。
  std::string id;
  // 记录队列项的修改时间，区别于被恢复对象的修改时间。
  ceph::real_time mtime;
  // 实际恢复请求从队列数据区解码。
  rgw::restore::RestoreEntry entry;
  // 允许先默认构造，再从队列项逐字段填充。
  rgw_restore_fifo_entry() {}

  // 按版本一的格式依次写入标记、时间和任务。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    encode(mtime, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  // 按相同字段次序读取带版本的完整记录。
  void decode(ceph::buffer::list::const_iterator& bl) {
     DECODE_START(1, bl);
     decode(id, bl);
     decode(mtime, bl);
     decode(entry, bl);
     DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  void decode_json(JSONObj* obj);
};
WRITE_CLASS_ENCODER(rgw_restore_fifo_entry)

// 从指定恢复分片取一页任务，分别报告末项标记和是否还有后续项。
int RadosRestore::list(const DoutPrefixProvider *dpp, optional_yield y,
	       	   int index, const std::string& marker, std::string* out_marker,
		   uint32_t max_entries, std::vector<rgw::restore::RestoreEntry>& entries,
		   bool* truncated)
{
  // 以最大条数准备接收空间，默认没有后续记录。
  std::vector<fifo::entry> restore_entries{max_entries};
  std::string omark = {};
  bool more = false;

  ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__
		 << "Listing entries from FIFO:" << obj_names[index] << dendl;

  try {
    // 从调用方标记继续读取，队列另行返回是否可续读的标记。
    auto [lentries, lmark] = fifos[index]->list(dpp, marker,
			  	 restore_entries, rgw::maybe_yield(dpp, y));
    // 读取成功后才清空旧输出，随后逐项填入任务。
    entries.clear();

    // 队列按顺序返回条目，每条只向外暴露其中的恢复请求。
    for (const auto& entry : lentries) {
      rgw_restore_fifo_entry r_entry;
      // 标记和时间来自队列封装，数据区只解码恢复请求。
      r_entry.id = entry.marker;
      r_entry.mtime = entry.mtime;

      auto liter = entry.data.cbegin();
      decode(r_entry.entry, liter);
      rgw::restore::RestoreEntry& e = r_entry.entry;
      // 仅把业务请求移入结果，另存最后一条的标记。
      entries.push_back(std::move(e));
      omark = entry.marker;
    }
    // 由队列返回的续页标记判断是否截断，不能只比较本页长度。
    if (!lmark.empty()) {
      more = true;
    }
  } catch (const sys::system_error& e) {
    // 队列缺失被容忍，此路径未执行上面的输出清空。
    if (e.code() == sys::errc::no_such_file_or_directory) {
    } else {
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
		 << ": unable to list FIFO: " << obj_names[index]
		 << ": " << e.what() << dendl;
      return ceph::from_error_code(e.code());
    }
  }

  // 按调用者需要分别回填截断标志和末项位置。
  if (truncated) {
    *truncated = more;
  }				 

  if (out_marker) {
    *out_marker = omark;
  }

  ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__
		 << "Listing from FIFO:" << obj_names[index] << ", returned:"
		 << restore_entries.size() << " entries, truncated:"
		 << (truncated ? *truncated : false) 
		 << ", out_marker:" << (out_marker ? *out_marker : "") << dendl;

  return 0;
}

// 检查分片下标上界后按消费标记裁剪恢复队列。
int RadosRestore::trim_entries(const DoutPrefixProvider *dpp, optional_yield y,
			int index, const std::string_view& marker)
{
  assert(index < num_objs);

  int ret = trim(dpp, y, index, marker);
  return ret;
}

// 将外部标记复制为队列接口需要的字符串再提交裁剪。
int RadosRestore::trim(const DoutPrefixProvider *dpp, optional_yield y,
		int index, const std::string_view& marker) {
  ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__
		 << "Trimming FIFO:" << obj_names[index] << " upto marker:" << marker << dendl;

  try {
    // 传入非排他边界，标记指向的队列项也一并裁掉。
    fifos[index]->trim(dpp, std::string(marker), false, rgw::maybe_yield(dpp, y));
  } catch (const sys::system_error& e) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
		 << ": unable to trim FIFO: " << obj_names[index]
		 << ": " << e.what() << dendl;
    return ceph::from_error_code(e.code());
  }
  return 0;
}

// 结合事件类型和对象标签预留通知资源，结果留在本通知句柄内。
int RadosNotification::publish_reserve(const DoutPrefixProvider *dpp, RGWObjTags* obj_tags)
{
  return rgw::notify::publish_reserve(dpp, *store->svc()->site, event_types, res, obj_tags);
}

// 写入成功后携带实际字节数、修改时间、实体标签和版本兑现预留通知。
int RadosNotification::publish_commit(const DoutPrefixProvider* dpp, uint64_t size,
				     const ceph::real_time& mtime, const std::string& etag, const std::string& version)
{
  return rgw::notify::publish_commit(obj, size, mtime, etag, version, res, dpp);
}

// 普通写入先按头尾所在池、内联配置及对齐要求准备条带布局。
int RadosAtomicWriter::prepare(optional_yield y)
{
  // 头尾跨池或同池明确禁用内联时，头部数据上限为零，正文从首个尾条带开始写。
  return processor.prepare(y);
}

// 按字节偏移移交过滤后的数据，处理器可保留首块并异步写入尾部。
int RadosAtomicWriter::process(bufferlist&& data, uint64_t offset)
{
  // 空缓冲区触发冲刷，返回成功不能证明对象名已经能从桶索引列出。
  return processor.process(std::move(data), offset);
}

// 收齐正文后等待尾部写入，封闭清单并提交包含首块和属性的对象头。
int RadosAtomicWriter::complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags)
{
  // 尾写排空失败就停止，成功才按实际字节数封闭清单，计费长度另由 accounted_size 传入。
  // 有索引时先登记待决项，无条件排他写头遇到重名可复用同一索引操作，重读状态再写一次。
  // 有索引的桶在写头后异步提交索引完成请求，返回时回调可能仍在途。
  // write_meta 超时会清空析构待删集合以保留尾对象，直接返回错误，不回填 canceled。
  // 部分竞争会转成成功，此时若已取消则保留待删集合，只有提供 canceled 才能取回该标志。
  return processor.complete(accounted_size, etag, mtime, set_mtime, attrs,
			    cksum, delete_at, if_match, if_nomatch,
			    user_data, zones_trace, canceled, rctx, flags);
}

// 追加前校验对象是否可追加，新对象位置须为零，已有对象须对齐计费长度。
int RadosAppendWriter::prepare(optional_yield y)
{
  // 旧对象还必须具备追加段号和可扩展清单，否则不能在原布局后续写。
  return processor.prepare(y);
}

// 传入本次追加数据流内的字节偏移，原对象长度由处理器另行维护。
int RadosAppendWriter::process(bufferlist&& data, uint64_t offset)
{
  return processor.process(std::move(data), offset);
}

// 等待新增条带并合并原清单，按累计长度更新可追加对象。
int RadosAppendWriter::complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags)
{
  // 实际长度和计费长度分别累加，写元数据返回非负值就增加调用方的计费长度，即使已标记取消。
  return processor.complete(accounted_size, etag, mtime, set_mtime, attrs,
			    cksum, delete_at, if_match, if_nomatch,
			    user_data, zones_trace, canceled, rctx, flags);
}

// 为指定上传和段号准备分段布局，尚未合并成品。
int RadosMultipartWriter::prepare(optional_yield y)
{
  // 处理器用目标名和上传标识构造分段前缀，随后准备分段头。
  return processor.prepare(y);
}

// 将段内偏移与数据缓冲区移交给本段的处理器。
int RadosMultipartWriter::process(bufferlist&& data, uint64_t offset)
{
  // 空缓冲区用于冲刷本段末尾不足整块的数据。
  return processor.process(std::move(data), offset);
}

// 先完成分段数据和段头，再更新上传元对象的段记录及版本。
int RadosMultipartWriter::complete(
		       size_t accounted_size,
		       const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags)
{
  // 后端不支持新版登记操作时改为直接写映射，两条路径都要求元对象存在并递增版本。
  // 登记超时会保留可能已被引用的分段，元对象缺失则返回上传不存在，登记成功仍需另行合并。
  return processor.complete(accounted_size, etag, mtime, set_mtime, attrs,
			    cksum, delete_at, if_match, if_nomatch,
			    user_data, zones_trace, canceled, rctx, flags);
}

// 按放置目标键判断区域组是否声明该目标。
bool RadosZoneGroup::placement_target_exists(std::string& target) const
{
  return !!group.placement_targets.count(target);
}

// 将所有配置中的目标名称加入调用方集合，自动合并同名项。
void RadosZoneGroup::get_placement_target_names(std::set<std::string>& names) const
{
  for (const auto& target : group.placement_targets) {
    names.emplace(target.second.name);
  }
}

// 先按放置目标再按存储类别解析具体分层配置。
int RadosZoneGroup::get_placement_tier(const rgw_placement_rule& rule,
				       std::unique_ptr<PlacementTier>* tier)
{
  std::map<std::string, RGWZoneGroupPlacementTarget>::const_iterator titer;
  // 目标名称不存在时无法继续查找其存储类别。
  titer = group.placement_targets.find(rule.name);
  if (titer == group.placement_targets.end()) {
    return -ENOENT;
  }

  const auto& target_rule = titer->second;
  std::map<std::string, RGWZoneGroupPlacementTier>::const_iterator ttier;
  // 已有目标也可能未给该存储类别配置分层。
  ttier = target_rule.tier_targets.find(rule.storage_class);
  if (ttier == target_rule.tier_targets.end()) {
    // not found
    return -ENOENT;
  }

  PlacementTier* t;
  // 两级都匹配后才构造分层句柄并移交所有权。
  t = new RadosPlacementTier(store, ttier->second);
  if (!t)
    return -ENOMEM;

  tier->reset(t);
  return 0;
}

// 按区域标识查配置，找不到时返回缺失。
int RadosZoneGroup::get_zone_by_id(const std::string& id, std::unique_ptr<Zone>* zone)
{
  RGWZone* rz = store->svc()->zone->find_zone(id);
  if (!rz)
    return -ENOENT;

  // 为返回的区域复制所属区域组，避免依赖当前句柄的寿命。
  Zone* z = new RadosZone(store, clone(), *rz);
  zone->reset(z);
  return 0;
}

// 先将区域名转换成标识，再加载对应区域配置。
int RadosZoneGroup::get_zone_by_name(const std::string& name, std::unique_ptr<Zone>* zone)
{
  rgw_zone_id id;
  // 名称解析失败保留区域服务原始错误。
  int ret = store->svc()->zone->find_zone_id_by_name(name, &id);
  if (ret < 0)
    return ret;

  // 即使名称已解析，仍须确认对应配置存在。
  RGWZone* rz = store->svc()->zone->find_zone(id.id);
  if (!rz)
    return -ENOENT;

  // 由新句柄持有区域组副本和查得的区域信息。
  Zone* z = new RadosZone(store, clone(), *rz);
  zone->reset(z);
  return 0;
}

// 只追加此区域组配置中登记的区域标识。
int RadosZoneGroup::list_zones(std::list<std::string>& zone_ids)
{
  for (const auto& entry : group.zones)
    {
      zone_ids.push_back(entry.second.id);
    }
  return 0;
}

// 克隆时保留本地区域动态查询和其他区域使用配置副本的区别。
std::unique_ptr<Zone> RadosZone::clone()
{
  if (local_zone)
    return std::make_unique<RadosZone>(store, group->clone());

  return std::make_unique<RadosZone>(store, group->clone(), rgw_zone);
}

// 本地标识从服务获取，其他区域使用保存的配置。
const std::string& RadosZone::get_id()
{
  if (local_zone)
    return store->svc()->zone->zone_id().id;

  return rgw_zone.id;
}

// 本地名称跟随区域服务，远端名称来自句柄中的区域记录。
const std::string& RadosZone::get_name() const
{
  if (local_zone)
    return store->svc()->zone->zone_name();

  return rgw_zone.name;
}

// 本地可写性由服务判定，其他区域取只读标志的反值。
bool RadosZone::is_writeable()
{
  if (local_zone)
    return store->svc()->zone->zone_is_writeable();

  return !rgw_zone.read_only;
}

// 本地重定向交给区域服务解析，其他区域走保存的配置分支。
bool RadosZone::get_redirect_endpoint(std::string* endpoint)
{
  if (local_zone)
    return store->svc()->zone->get_redirect_zone_endpoint_url(endpoint);

  // 此处只改变形参指针，返回成功也没有写入调用者提供的字符串。
  endpoint = &rgw_zone.redirect_zone;
  return true;
}

// 从存储所连区域服务取得当前周期标识。
const std::string& RadosZone::get_current_period_id()
{
  return store->svc()->zone->get_current_period_id();
}

// 借用本地区域参数中的系统身份，引用寿命依赖区域服务。
const RGWAccessKey& RadosZone::get_system_key()
{
  return store->svc()->zone->get_zone_params().system_key;
}

// 返回区域服务当前所属域的名称。
const std::string& RadosZone::get_realm_name()
{
  return store->svc()->zone->get_realm().get_name();
}

// 从同一域配置读取稳定标识。
const std::string& RadosZone::get_realm_id()
{
  return store->svc()->zone->get_realm().get_id();
}

// 分层类型返回字符串视图，本地取服务配置，其他区域取成员记录。
const std::string_view RadosZone::get_tier_type()
{
  if (local_zone)
    return store->svc()->zone->get_zone().tier_type;

  return rgw_zone.tier_type;
}

// 按当前句柄代表的区域标识选择桶同步策略。
RGWBucketSyncPolicyHandlerRef RadosZone::get_sync_policy_handler()
{
  return store->svc()->zone->get_sync_policy_handler(get_id());
}

// 分别绑定包和脚本监听器，脚本使用独立的日志池上下文。
RadosLuaManager::RadosLuaManager(RadosStore* _s, const std::string& _luarocks_path) :
  StoreLuaManager(_luarocks_path),
  store(_s),
  pool((store->svc() && store->svc()->zone) ? store->svc()->zone->get_zone_params().log_pool : rgw_pool()),
  ioctx(*store->getRados()->get_lc_pool_ctx()),
  packages_watcher(this),
  scripts_watcher(this)
{
  // 有日志池配置才初始化脚本上下文，这里未检查初始化结果。
  if (!pool.empty()) {
    //TODO: error check
    // The packages and script rados objects are in different namespaces
    rgw_init_ioctx(&scripts_watcher, store->getRados()->get_rados_handle(), pool, ioctx_scripts);
  }
}

// 用共享锁读取脚本名到监听句柄的映射，零表示未登记。
uint64_t RadosLuaManager::get_watch_handle_for_script(const std::string& script_oid) {
  // 复制句柄后释放读锁，后续远端操作期间映射仍可能变化。
  std::shared_lock<std::shared_mutex> lock(watch_mutex);
  auto search = script_watches.find(script_oid);
  if (search != script_watches.end()) {
    return search->second;
  }
  return 0;
}

// 回调以监听句柄反查脚本名，已摘除的句柄返回空串。
std::string RadosLuaManager::get_script_for_watch_handle(uint64_t handle) {
  // 共享锁防止读取反向表时与注册或注销的修改交错。
  std::shared_lock<std::shared_mutex> lock(watch_mutex);
  auto search = reverse_script_watches.find(handle);
  if (search != reverse_script_watches.end()) {
    return search->second;
  }
  return {};
}

// 为后台脚本缓存注册更新监听，未启用后台处理时跳过。
int RadosLuaManager::watch_script(const DoutPrefixProvider* dpp, const std::string& script_oid) {
  if(!lua_background) {
    return 0;
  }

  // 先查本地表，再在锁外向存储注册，检查与注册并非一个原子操作。
  if (get_watch_handle_for_script(script_oid) == 0) {
    uint64_t w_handle;
    // 远端成功后才取得可供回调反查的句柄。
    auto r = ioctx_scripts.watch2(script_oid, &w_handle, &scripts_watcher);
    // 注册失败时不写入双向表，后续请求仍可尝试监听。
    if (r < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to watch " << script_oid
                        << ". error: " << cpp_strerror(r) << dendl;
      // Let the background thread know to update the script cache
      // 监听失败仍提示后台刷新脚本缓存，并把注册错误返回上层。
      if (lua_background) {
        lua_background->process_script_add(script_oid);
      }
      return r;
    }
    ldpp_dout(dpp, 20) << "INFO: inited watch on " << script_oid  << " with handle " << w_handle << dendl;
    {
      // 独占锁内同时更新正反两张表，读者不会看到两次插入之间的状态。
      std::lock_guard<std::shared_mutex> lock(watch_mutex);
      script_watches.emplace(script_oid, w_handle);
      reverse_script_watches.emplace(w_handle, script_oid);
    }
  }
  return 0;
}

// 先解除远端监听，再删除本地双向映射。
int RadosLuaManager::unwatch_script(const DoutPrefixProvider* dpp, const std::string& script_oid) {
  // 后台未启用或上下文无效时直接返回。
  if(!lua_background) {
    return 0;
  }
  if (!ioctx_scripts.is_valid()) {
    ldpp_dout(dpp, 1) << "ERROR: invalid pool when unwatch Lua script " << script_oid << dendl;
    return 0;
  }

  // 未登记的脚本无需发起远端注销。
  auto w_handle = get_watch_handle_for_script(script_oid);
  if (w_handle == 0) {
    return 0;
  }

  // 不持映射锁等待远端操作，已经缺失也可继续清理本地记录。
  const auto r = ioctx_scripts.unwatch2(w_handle);
  // 其他注销错误保留本地映射供后续处理。
  if (r < 0 && r != -ENOENT) {
    ldpp_dout(dpp, 1) << "ERROR: failed to unwatch Lua script " << script_oid
        << ". error: " << cpp_strerror(r) << dendl;
    return r;
  }
  {
    // 在同一写锁内摘除两个查找方向，隔离正在反查的回调。
    std::lock_guard<std::shared_mutex> lock(watch_mutex);
    script_watches.erase(script_oid);
    reverse_script_watches.erase(w_handle);
  }
  ldpp_dout(dpp, 20) << "Stopped watching for updates of Lua script " << script_oid
    << " with handle: " << w_handle << dendl;

  return 0;
}

// 从日志池读取并解码脚本源码。
int RadosLuaManager::get_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, std::string& script)
{
  // 无脚本池时按成功返回，输出字符串保持原值。
  if (pool.empty()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when reading Lua script " << dendl;
    return 0;
  }
  bufferlist bl;

  // 系统对象读取失败时返回原始错误，不尝试解码。
  int r = rgw_get_system_obj(store->svc()->sysobj, pool, key, bl, nullptr, nullptr, y, dpp);
  if (r < 0) {
    return r;
  }

  auto iter = bl.cbegin();
  try {
    ceph::decode(script, iter);
  // 编码损坏按存储错误返回。
  } catch (buffer::error& err) {
    return -EIO;
  }

  return 0;
}

// 优先使用后台缓存的字节码，未命中再读取脚本源码。
std::tuple<rgw::lua::LuaCodeType, int> RadosLuaManager::get_script_or_bytecode(const DoutPrefixProvider* dpp, optional_yield y,
                                                                               const std::string& key)
{
  // 未配置池时用空源码和成功状态表示无需执行。
  if (pool.empty()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when reading Lua script " << dendl;
    return std::make_tuple("", 0);
  }

  // 只有启用后台缓存才尝试按脚本键取得字节码。
  if (lua_background) {
    std::vector<char> lua_bytecode;
    lua_bytecode.clear();
    // First try to get the bytecode
    int r = lua_background->get_script_bytecode(key, lua_bytecode);
    // 命中即可返回，失败则继续向存储取源码。
    if (r == 0) {
      return std::make_tuple(lua_bytecode, 0);
    }
  }
  std::string script;
  bufferlist bl;
  // 直接读取失败时随空源码返回底层错误码。
  int r = rgw_get_system_obj(store->svc()->sysobj, pool, key, bl, nullptr, nullptr, y, dpp);
  if (r < 0) {
    return std::make_tuple("", r);
  }

  // The bytecode has not been cached yet. Let the lua background know.
  // 后台缓存未命中时登记刷新，本次请求仍使用已读内容。
  if (lua_background) {
    lua_background->process_script_add(key);
  }

  auto iter = bl.cbegin();
  try {
    // 从系统对象解码源码，损坏时不返回可执行内容。
    ceph::decode(script, iter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 1) << "ERROR : failed to decode Lua script " << key
                      <<  ", error = " << err.what() << dendl;
    return std::make_tuple("", -EIO);
  }
  // 尝试监听后续修改，监听失败不影响本次源码返回。
  r = watch_script(dpp, key);
  if (r < 0) {
    ldpp_dout(dpp, 10) << "WARNING: failed to watch Lua script: " << key << ", err:"
                       << r << dendl;
  }

  return std::make_tuple(script, 0);
}

// 覆盖脚本成功后通知监听者刷新本地副本。
int RadosLuaManager::put_script(const DoutPrefixProvider* dpp, optional_yield y,
                                const std::string& key, const std::string& script)
{
  // 没有脚本池时跳过写入和通知。
  if (pool.empty()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when writing Lua script " << dendl;
    return 0;
  }
  bufferlist bl;
  ceph::encode(script, bl);

  // 将编码后的源码写入系统对象，失败时不发刷新通知。
  int r = rgw_put_system_obj(dpp, store->svc()->sysobj, pool, key, bl, false, nullptr, real_time(), y);
  if (r < 0) {
    return r;
  }

  // 此处通知错误会向上传播，此前已写入的脚本不会回滚。
  r = notify_script_update(dpp, key, y);
  if (r < 0) {
    ldpp_dout(dpp, 10) << "WARNING: failed to send Lua script update notification :" << key << ", err:" << r << dendl;
    return r;
  }
  return 0;
}

// 删除脚本时将未配置池和对象已缺失都视为无需再删。
int RadosLuaManager::del_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key)
{
  if (pool.empty()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when deleting Lua script " << dendl;
    return 0;
  }
  // 只传播缺失之外的删除错误。
  int r = rgw_delete_system_obj(dpp, store->svc()->sysobj, pool, key, nullptr, y);
  if (r < 0 && r != -ENOENT) {
    return r;
  }

  return 0;
}

// 将脚本更新处理状态回送给对应通知。
void RadosLuaManager::ack_script_update(const DoutPrefixProvider* dpp,
                                        uint64_t notify_id, uint64_t cookie,
                                        int update_status)
{
  // 上下文不可用时无法发送确认。
  if (!ioctx_scripts.is_valid()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when acking Lua script update" << dendl;
    return;
  }

  // 根据句柄重新查找脚本，监听已注销时放弃应答。
  std::string script_oid = get_script_for_watch_handle(cookie);
  if (script_oid.empty()) {
    ldpp_dout(dpp, 10) << "WARNING: failed to find script when acking Lua script update" << dendl;
    return;
  }

  bufferlist reply;
  // 将处理状态编码到应答，使用原通知号和监听句柄配对。
  ceph::encode(update_status, reply);
  ioctx_scripts.notify_ack(script_oid, notify_id, cookie, reply);
}

// 监听回调将脚本刷新交给后台，再确认已接收通知。
void RadosLuaManager::handle_script_update_notify(const DoutPrefixProvider* dpp,
                                                  optional_yield y, uint64_t notify_id,
                                                  uint64_t cookie)
{
  // 过期句柄没有对应脚本，不能用它确认其他监听。
  std::string key = get_script_for_watch_handle(cookie);
  if (key.empty()) {
    ldpp_dout(dpp, 10) << "WARNING: missing Lua script for watch handle: " << cookie << dendl;
    return;
  }
  // Let the background thread know to remove the bytecode from the cache
  // 后台刷新请求发出后即应答，未在此等待字节码生成。
  if (lua_background) {
    lua_background->process_script_add(key);
  }
  ack_script_update(dpp, notify_id, cookie, 0);
}

// 包白名单和重载通知共用同一个存储对象。
const std::string PACKAGE_LIST_OBJECT_NAME = "lua_package_allowlist";

// 以包名为映射键登记允许使用的包。
int RadosLuaManager::add_package(const DoutPrefixProvider *dpp, optional_yield y, const std::string& package_name)
{
  // 上下文无效时跳过添加并返回成功。
  if (!ioctx.is_valid()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when adding Lua package" << dendl;
    return 0;
  }
  // add package to list
  // 白名单只关心键是否存在，值使用空缓冲区。
  const bufferlist empty_bl;
  std::map<std::string, bufferlist> new_package{{package_name, empty_bl}};
  librados::ObjectWriteOperation op;
  op.omap_set(new_package);
  // 将单项修改提交到包白名单对象。
  return rgw_rados_operate(dpp, ioctx,
      PACKAGE_LIST_OBJECT_NAME, std::move(op), y);
}

// 带版本的包按完整键移除，仅给名称时匹配各版本。
int RadosLuaManager::remove_package(const DoutPrefixProvider *dpp, optional_yield y, const std::string& package_name)
{
  // 缺少有效上下文时按白名单不存在返回。
  if (!ioctx.is_valid()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when removing Lua package" << dendl;
    return -ENOENT;
  }
  librados::ObjectWriteOperation op;
  // 用空格判断是否指定版本，指定时无需列举其他包。
  size_t pos = package_name.find(" ");
  if (pos != package_name.npos) {
    // remove specific version of the the package
    op.omap_rm_keys(std::set<std::string>({package_name}));
    // 直接提交精确键删除，失败立即上送。
    auto ret = rgw_rados_operate(dpp, ioctx,
        PACKAGE_LIST_OBJECT_NAME, std::move(op), y);
    if (ret < 0) {
        return ret;
    }
    return 0;
  }
  // otherwise, remove any existing versions of the package
  rgw::lua::packages_t packages;
  // 未指定版本时读取白名单，列表不存在可按空集合继续。
  auto ret = list_packages(dpp, y, packages);
  if (ret < 0 && ret != -ENOENT) {
    return ret;
  }
  // 逐项剥离版本后比较包名，只删除名称相同的键。
  for(const auto& package : packages) {
    const std::string package_no_version = package.substr(0, package.find(" "));
    if (package_no_version.compare(package_name) == 0) {
        op.omap_rm_keys(std::set<std::string>({package}));
        // 每次匹配单独提交，后续失败不会撤销之前的删除。
        ret = rgw_rados_operate(dpp, ioctx,
            PACKAGE_LIST_OBJECT_NAME, std::move(op), y);
        if (ret < 0) {
            return ret;
        }
    }
  }
  return 0;
}

// 分页读取包白名单的所有键，合并到调用方集合。
int RadosLuaManager::list_packages(const DoutPrefixProvider *dpp, optional_yield y, rgw::lua::packages_t& packages)
{
  // 池上下文不可用时不能查询白名单。
  if (!ioctx.is_valid()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when listing Lua packages" << dendl;
    return -ENOENT;
  }
  constexpr auto max_chunk = 1024U;
  std::string start_after;
  bool more = true;
  int rval;
  // 每轮取至多一千零二十四个键，直到后端报告没有更多。
  while (more) {
    librados::ObjectReadOperation op;
    rgw::lua::packages_t packages_chunk;
    // 从上一页末键之后继续，避免重复包含边界键。
    op.omap_get_keys2(start_after, max_chunk, &packages_chunk, &more, &rval);
    const auto ret = rgw_rados_operate(dpp, ioctx,
      PACKAGE_LIST_OBJECT_NAME, std::move(op), nullptr, y);

    // 读取失败直接返回，保留此前已合并的页。
    if (ret < 0) {
      return ret;
    }
    // 合并会移走键，必须先保存当前页最大键作为续页位置。
    if (more) {
      start_after = *packages_chunk.rbegin();
    }
    packages.merge(packages_chunk);
  }

  return 0;
}

// 在白名单对象上建立包重载监听。
int RadosLuaManager::watch_reload(const DoutPrefixProvider* dpp)
{
  // 监听依赖有效的包池上下文。
  if (!ioctx.is_valid()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when watching reloads of Lua packages" << dendl;
    return -ENOENT;
  }
  // create the object to watch (object may already exist)
  librados::ObjectWriteOperation op;
  // 非排他创建确保监听目标存在，同时允许已有白名单。
  op.create(false);
  auto r = rgw_rados_operate(dpp, ioctx,
      PACKAGE_LIST_OBJECT_NAME, std::move(op), null_yield);
  // 不能确保白名单对象存在时，直接返回创建错误。
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to watch " << PACKAGE_LIST_OBJECT_NAME
        << ". cannot create object. error: " << cpp_strerror(r) << dendl;
    return r;
  }
  // 对象就绪后注册回调，保存句柄供验证通知和注销使用。
  r = ioctx.watch2(PACKAGE_LIST_OBJECT_NAME, &watch_handle, &packages_watcher);
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to watch " << PACKAGE_LIST_OBJECT_NAME
        << ". error: " << cpp_strerror(r) << dendl;
    return r;
  }
  ldpp_dout(dpp, 20) << "Started watching for reloads of  " << PACKAGE_LIST_OBJECT_NAME
    << " with handle: " << watch_handle << dendl;

  return 0;
}

// 使用登记的包监听句柄取消订阅。
int RadosLuaManager::unwatch_reload(const DoutPrefixProvider* dpp)
{
  // 零句柄表示无需注销。
  if (watch_handle == 0) {
    // nothing to unwatch
    return 0;
  }

  // 非零句柄仍需有效上下文才能发起注销。
  if (!ioctx.is_valid()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when unwatching reloads of Lua packages" << dendl;
    return -ENOENT;
  }
  // 将远端注销错误交给调用者，成功路径没有在此清零句柄。
  const auto r = ioctx.unwatch2(watch_handle);
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to unwatch " << PACKAGE_LIST_OBJECT_NAME
        << ". error: " << cpp_strerror(r) << dendl;
    return r;
  }
  ldpp_dout(dpp, 20) << "Stopped watching for reloads of " << PACKAGE_LIST_OBJECT_NAME
    << " with handle: " << watch_handle << dendl;

  return 0;
}

// 将重载状态编码为通知应答，池上下文无效时跳过。
void RadosLuaManager::ack_reload(const DoutPrefixProvider* dpp, uint64_t notify_id, uint64_t cookie, int reload_status) {
  if (!ioctx.is_valid()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when acking reload of Lua packages" << dendl;
    return;
  }
  bufferlist reply;
  ceph::encode(reload_status, reply);
  // 按原通知号和监听句柄把结果发回白名单对象。
  ioctx.notify_ack(PACKAGE_LIST_OBJECT_NAME, notify_id, cookie, reply);
}

// 只接受当前监听句柄的通知，按编译选项处理包重载并应答。
void RadosLuaManager::handle_reload_notify(const DoutPrefixProvider* dpp, optional_yield y, uint64_t notify_id, uint64_t cookie) {
  // 忽略旧监听遗留的回调，避免重复刷新。
  if (cookie != watch_handle) {
    return;
  }

#ifdef WITH_RADOSGW_LUA_PACKAGES
  rgw::lua::packages_t failed_packages;
  std::string install_dir;
  auto r = rgw::lua::install_packages(dpp, store,
      y, store->ctx()->_conf.get_val<std::string>("rgw_luarocks_location"),
      failed_packages, install_dir);
  if (r < 0) {
    ldpp_dout(dpp, 1) << "WARNING: failed to install Lua packages from allowlist. error code: " << r
            << dendl;
  }
  set_luarocks_path(install_dir);
  for (const auto &p : failed_packages) {
    ldpp_dout(dpp, 5) << "WARNING: failed to install Lua package: " << p
            << " from allowlist" << dendl;
  }
#else
  const int r = 0;
#endif
  // 回送本次重载状态，未启用包支持时返回零。
  ack_reload(dpp, notify_id, cookie, r);
}

// 通知白名单监听者重载并逐一检查应答。
int RadosLuaManager::reload_packages(const DoutPrefixProvider *dpp, optional_yield y)
{
  // 无有效上下文时无法向白名单对象广播。
  if (!ioctx.is_valid()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool trying to notify reload of Lua packages" << dendl;
    return -ENOENT;
  }
  bufferlist empty_bl;
  bufferlist reply_bl;
  // 通知超时参数以毫秒传递，此处传零并请求收集应答。
  const uint64_t timeout_ms = 0;
  auto r = rgw_rados_notify(dpp,
      ioctx,
      PACKAGE_LIST_OBJECT_NAME,
      empty_bl, timeout_ms, &reply_bl, y);
  // 广播调用本身失败时不解析返回缓冲区。
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify reload on " << PACKAGE_LIST_OBJECT_NAME
        << ". error: " << cpp_strerror(r) << dendl;
    return r;
  }

  std::vector<librados::notify_ack_t> acks;
  std::vector<librados::notify_timeout_t> timeouts;
  // 将已应答者和超时者分开，存在超时就提示稍后重试。
  ioctx.decode_notify_response(reply_bl, &acks, &timeouts);
  // 部分监听者可能已重载，超时返回不撤销它们的操作。
  if (timeouts.size() > 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify reload on " << PACKAGE_LIST_OBJECT_NAME
      << ". error: timeout" << dendl;
    return -EAGAIN;
  }
  // 逐条解码监听者上报的重载结果。
  for (auto& ack : acks) {
    try {
      auto iter = ack.payload_bl.cbegin();
      ceph::decode(r, iter);
    // 无法解析应答时返回参数错误。
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 1) << "ERROR: couldn't decode Lua packages reload status. error: " <<
        err.what() << dendl;
      return -EINVAL;
    }
    // 任一监听者报告失败就返回该错误。
    if (r < 0) {
      return r;
    }
  }

  return 0;
}

// 仅向目标脚本对象的监听者发送更新通知。
int RadosLuaManager::notify_script_update(const DoutPrefixProvider *dpp, const std::string& script_oid, optional_yield y)
{
  // 脚本池上下文不可用时返回缺失错误。
  if (!ioctx_scripts.is_valid()) {
    ldpp_dout(dpp, 10) << "WARNING: missing pool when attempting Lua script update notification" << dendl;
    return -ENOENT;
  }
  bufferlist empty_bl;
  bufferlist reply_bl;
  const uint64_t timeout_ms = 0;
  // 发送空载荷通知，监听者按句柄反查脚本名。
  auto r = rgw_rados_notify(dpp,
      ioctx_scripts,
      script_oid,
      empty_bl, timeout_ms, &reply_bl, y);
  // 通知发送失败时直接保留底层错误。
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify update on " << script_oid
        << ". error: " << cpp_strerror(r) << dendl;
    return r;
  }

  std::vector<librados::notify_ack_t> acks;
  std::vector<librados::notify_timeout_t> timeouts;
  // 拆分应答和超时列表，任一监听者超时都要求重试。
  ioctx_scripts.decode_notify_response(reply_bl, &acks, &timeouts);
  // 超时只说明没有收齐应答，不能据此断定脚本未更新。
  if (timeouts.size() > 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify update on " << script_oid
      << ". error: timeout" << dendl;
    return -EAGAIN;
  }
  // 逐个解析监听者返回的状态值。
  for (auto& ack : acks) {
    try {
      auto iter = ack.payload_bl.cbegin();
      ceph::decode(r, iter);
    // 应答格式损坏时无法确认更新，按参数错误返回。
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 1) << "ERROR: couldn't decode Lua script update status for "
                        << script_oid << ", error: " << err.what() << dendl;
      return -EINVAL;
    }
    // 遇到负状态立即上送，不用后续成功覆盖。
    if (r < 0) {
      return r;
    }
  }
  return 0;
}

// 将包通知的标识和句柄交给管理器处理并应答。
void RadosLuaManager::PackagesWatcher::handle_notify(uint64_t notify_id, uint64_t cookie, uint64_t notifier_id, bufferlist &bl)
{
  parent->handle_reload_notify(this, null_yield, notify_id, cookie);
}

// 包监听失效时仅为仍在使用的句柄重建监听。
void RadosLuaManager::PackagesWatcher::handle_error(uint64_t cookie, int err)
{
  // 旧句柄的迟到错误不能拆除新的监听。
  if (parent->watch_handle != cookie) {
    return;
  }
  ldpp_dout(this, 5) << "WARNING: restarting reload watch handler. error: " << err << dendl;

  // 先尝试注销再重新注册，回调不向外传播两次调用的错误。
  parent->unwatch_reload(this);
  parent->watch_reload(this);
}

CephContext* RadosLuaManager::PackagesWatcher::get_cct() const {
  return parent->store->ctx();
}

unsigned RadosLuaManager::PackagesWatcher::get_subsys() const {
  return dout_subsys;
}

std::ostream& RadosLuaManager::PackagesWatcher::gen_prefix(std::ostream& out) const {
  return out << "rgw lua package reloader: ";
}

CephContext* RadosLuaManager::ScriptsWatcher::get_cct() const {
  return parent->store->ctx();
}

unsigned RadosLuaManager::ScriptsWatcher::get_subsys() const {
  return dout_subsys;
}

std::ostream& RadosLuaManager::ScriptsWatcher::gen_prefix(std::ostream& out) const {
  return out << "rgw lua scripts watcher: ";
}

// 将脚本通知交给管理器按句柄定位待刷新脚本。
void RadosLuaManager::ScriptsWatcher::handle_notify(uint64_t notify_id, uint64_t cookie, uint64_t notifier_id, bufferlist &bl)
{
  parent->handle_script_update_notify(this, null_yield, notify_id, cookie);
}

// 监听异常时安排缓存刷新并尝试恢复该脚本的监听。
void RadosLuaManager::ScriptsWatcher::handle_error(uint64_t cookie, int err)
{
  // 已无映射的句柄不再重复注册。
  std::string script_oid = parent->get_script_for_watch_handle(cookie);
  if (script_oid.empty()) {
    ldpp_dout(this, 5) << "ERROR: failed to find the script for watch handle: "
                       << cookie << dendl;
    return;
  }

  // 先通知后台检查可能错过的修改。
  if (parent->lua_background) {
    parent->lua_background->process_script_add(script_oid);
  }
  ldpp_dout(this, 5) << "WARNING: restarting watch handler for script: "
                     << script_oid << ", err:" << err << dendl;

  // 依次注销并重新注册，任一步失败都没有在此循环重试。
  parent->unwatch_script(this, script_oid);
  parent->watch_script(this, script_oid);
}

// 携带角色版本和排他创建标志写入角色，日志服务交给角色后端。
int RadosRole::store_info(const DoutPrefixProvider *dpp, bool exclusive, optional_yield y)
{
  librados::Rados& rados = *store->getRados()->get_rados_handle();
  RGWServices* svc = store->svc();
  const RGWZoneParams& zone = svc->zone->get_zone_params();
  return rgwrados::role::write(dpp, y, rados, *svc->sysobj, svc->mdlog,
                               zone, info, info.objv_tracker,
                               ceph::real_time{}, exclusive);
}

// 在租户与账户范围内按角色名加载信息、修改时间和版本。
int RadosRole::load_by_name(const DoutPrefixProvider *dpp, optional_yield y)
{
  RGWServices* svc = store->svc();
  const RGWZoneParams& zone = svc->zone->get_zone_params();
  return rgwrados::role::read_by_name(dpp, y, *svc->sysobj, zone,
                                      info.tenant, info.account_id,
                                      info.name, info, &info.mtime,
                                      &info.objv_tracker);
}

// 已知角色标识时直接读取主记录，更新句柄中的时间及版本。
int RadosRole::load_by_id(const DoutPrefixProvider *dpp, optional_yield y)
{
  RGWServices* svc = store->svc();
  const RGWZoneParams& zone = svc->zone->get_zone_params();
  return rgwrados::role::read_by_id(dpp, y, *svc->sysobj, zone, info.id,
                                    info, &info.mtime, &info.objv_tracker);
}

// 以租户、账户和名称定位待删除角色，交由角色层维护关联。
int RadosRole::delete_obj(const DoutPrefixProvider *dpp, optional_yield y)
{
  librados::Rados& rados = *store->getRados()->get_rados_handle();
  RGWServices* svc = store->svc();
  const RGWZoneParams& zone = svc->zone->get_zone_params();
  return rgwrados::role::remove(dpp, y, rados, *svc->sysobj, svc->mdlog, zone,
                                info.tenant, info.account_id, info.name);
}

} // namespace rgw::sal

// 使用已有运行上下文阻塞创建客户端，异常转换为空结果。
std::optional<neorados::RADOS>
make_neorados(CephContext* cct, boost::asio::io_context& io_context,
              std::optional<std::string> objecter_admin_socket_name) {
  try {
    // 保持网关上下文引用，并复用调用者提供的异步执行环境。
    auto neorados = neorados::RADOS::make_with_cct(boost::intrusive_ptr{cct},
                                                   io_context,
                                                   ceph::async::use_blocked,
                                                   std::move(
                                                       objecter_admin_socket_name));
    return neorados;
  // 将创建客户端时捕获的标准异常转换为无结果。
  } catch (const std::exception& e) {
    ldout(cct, 0) << "Failed constructing neroados handle: " << e.what()
		  << dendl;
  }
  return std::nullopt;
}

extern "C" {

// 在外部传入的事件循环上构造存储驱动及底层对象。
void* newRadosStore(void* io_context_, CephContext* cct)
{
  // 恢复事件循环引用，要求该循环尚未停止。
  auto& io_context = *static_cast<boost::asio::io_context*>(io_context_);
  ceph_assert(!io_context.stopped());
  // 客户端创建失败或句柄无效时直接返回空指针。
  auto neorados = make_neorados(cct, io_context, "RadosStore");
  // 同时检查可选值是否存在以及内部客户端是否有效。
  if (!neorados || !*neorados) {
    return nullptr;
  }
  rgw::sal::RadosStore* store = nullptr;
    // 先创建抽象层存储，再创建与它相互引用的底层实现。
    store = new rgw::sal::RadosStore(*neorados);
  if (store) {
    RGWRados* rados = new RGWRados();

    // 底层实例为空时释放先前创建的存储对象。
    if (!rados) {
      delete store; store = nullptr;
    } else {
      // 双向绑定让抽象层能调用后端，也让后端能访问存储服务。
      store->setRados(rados);
      rados->set_store(store);
    }
  }

  return store;
}
}
