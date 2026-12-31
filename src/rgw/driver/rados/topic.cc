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

#include "topic.h"
#include "common/errno.h"
#include "account.h"
#include "rgw_account.h"
#include "rgw_common.h"
#include "rgw_metadata.h"
#include "rgw_metadata_lister.h"
#include "rgw_notify.h"
#include "rgw_pubsub.h"
#include "rgw_rados.h"
#include "rgw_string.h"
#include "rgw_tools.h"
#include "rgw_zone.h"
#include "svc_mdlog.h"
#include "svc_sys_obj_cache.h"
#include "topics.h"

namespace rgwrados::topic {

// 主题主配置使用独立前缀，元数据同步按此前缀扫描。
static const std::string oid_prefix = "topic.";
// 反向映射单独存放每个主题关联的桶键集合。
static constexpr std::string_view buckets_oid_prefix = "buckets.";

// 用带所属范围的元数据键定位第二版主题主对象。
static rgw_raw_obj get_topic_obj(const RGWZoneParams& zone,
                                 std::string_view metadata_key)
{
  // 仅在访问存储时添加对象前缀，缓存和日志仍使用原键。
  std::string oid = string_cat_reserve(oid_prefix, metadata_key);
  return {zone.topics_pool, std::move(oid)};
}

// 在同一主题池内定位关联桶列表，避免与配置对象混用。
static rgw_raw_obj get_buckets_obj(const RGWZoneParams& zone,
                                   std::string_view metadata_key)
{
  // 一个主题对应一个反向映射对象，具体桶键存入其映射表。
  std::string oid = string_cat_reserve(buckets_oid_prefix, metadata_key);
  return {zone.topics_pool, std::move(oid)};
}


// 读取第二版主题快照，通知预留时可借此刷新桶配置中保存的投递目标。
int read(const DoutPrefixProvider* dpp, optional_yield y,
         RGWSI_SysObj& sysobj, RGWSI_SysObj_Cache* cache_svc,
         const RGWZoneParams& zone, const std::string& topic_key,
         rgw_pubsub_topic& info, RGWChainedCacheImpl<cache_entry>& cache,
         ceph::real_time* pmtime, RGWObjVersionTracker* pobjv)
{
  // 缓存查找在共享锁内复制未过期条目，随后移交副本不影响缓存中的原值。
  if (auto e = cache.find(topic_key)) {
    // 仅在调用方索取时交回主题修改时间。
    if (pmtime) {
      *pmtime = e->mtime;
    }
    // 需要条件操作时取回与主题内容对应的版本。
    if (pobjv) {
      *pobjv = std::move(e->objv);
    }
    // 命中后无需再读主题池或重复解码。
    info = std::move(e->info);
    return 0;
  }

  // 缓存缺失或过期时按元数据键还原主对象地址。
  const rgw_raw_obj obj = get_topic_obj(zone, topic_key);

  bufferlist bl;
  cache_entry entry;
  // 保存底层缓存条目的依赖信息，用于关联失效。
  rgw_cache_entry_info cache_info;
  // 同一次读取取得内容、版本和修改时间，即使本次调用只需要内容。
  int r = rgw_get_system_obj(&sysobj, obj.pool, obj.oid, bl, &entry.objv,
                             &entry.mtime, y, dpp, nullptr, &cache_info);
  // 保留主题缺失与其他读错误的区别，通知预留时两者处理不同。
  if (r < 0) {
    return r;
  }

  try {
    auto p = bl.cbegin();
    // 在填入链式缓存前先解码完整的投递配置。
    decode(entry.info, p);
  } catch (const buffer::error&) {
    // 损坏的对象不能作为有效主题进入缓存。
    return -EIO;
  }

  // 由底层缓存持锁回调并在链式缓存写锁下复制快照，无法关联时本次读取仍成功。
  cache.put(dpp, cache_svc, topic_key, &entry, {&cache_info});

  // 未命中时同样按需输出主对象修改时间。
  if (pmtime) {
    *pmtime = entry.mtime;
  }
  // 缓存已尝试复制快照，此后可以移交本地跟踪器。
  if (pobjv) {
    *pobjv = std::move(entry.objv);
  }
  // 交回已解码主题，缓存登记结果不影响返回值。
  info = std::move(entry.info);
  return 0;
}

// 先持久化主题配置，再尝试登记账户列表并记录元数据变更。
int write(const DoutPrefixProvider* dpp, optional_yield y,
          RGWSI_SysObj& sysobj, RGWSI_MDLog* mdlog,
          librados::Rados& rados, const RGWZoneParams& zone,
          const rgw_pubsub_topic& info, RGWObjVersionTracker& objv,
          ceph::real_time mtime, bool exclusive)
{
  // 从所有者取账户 ID 或用户租户，与主题名用冒号连接。
  const std::string topic_key = get_topic_metadata_key(info);
  // 将同一元数据键映射到主题池中的主对象。
  const rgw_raw_obj obj = get_topic_obj(zone, topic_key);

  bufferlist bl;
  // 序列化完整主题，账户列表只需另外保存名称。
  encode(info, bl);

  // 按调用方的独占要求、版本和修改时间写主对象。
  int r = rgw_put_system_obj(dpp, &sysobj, obj.pool, obj.oid,
                             bl, exclusive, &objv, mtime, y);
  // 主对象写失败时停止，不登记列表也不记完成日志。
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write topic obj " << obj.oid
        << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 只有所有者类型为账户时才维护账户主题表。
  if (const auto* id = std::get_if<rgw_account_id>(&info.owner); id) {
    // link the topic to its account
    // 根据所有者 ID 选取账户共享的主题列表。
    const auto& topics = account::get_topics_obj(zone, *id);
    // 列表允许覆盖同名项，新增时以 uint32_t 的最大值限制总条数。
    r = topics::add(dpp, y, rados, topics, info, false,
                    std::numeric_limits<uint32_t>::max());
    // 关联失败只告警，按键可读的主题此时可能无法从账户列表发现。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "WARNING: could not link topic to account "
          << *id << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }

  // record in the mdlog on success
  // 没有日志服务时即使账户关联失败也返回成功。
  if (mdlog) {
    // 以主对象版本记录完成，日志错误会返回但不撤销配置写入。
    return mdlog->complete_entry(dpp, y, "topic", topic_key, &objv);
  }
  return 0;
}

// 删除主题配置后再清理派生关系，队列清理由更上层负责。
int remove(const DoutPrefixProvider* dpp, optional_yield y,
           RGWSI_SysObj& sysobj, RGWSI_MDLog* mdlog,
           librados::Rados& rados, const RGWZoneParams& zone,
           const std::string& tenant, const std::string& name,
           RGWObjVersionTracker& objv)
{
  // 这里的租户参数也可能承载账户 ID，必须与写入时的范围一致。
  const std::string topic_key = get_topic_metadata_key(tenant, name);

  // delete topic info
  // 以组合键定位要删除的主题配置。
  const rgw_raw_obj topic = get_topic_obj(zone, topic_key);
  // 删除主对象时传递调用方的版本跟踪器。
  int r = rgw_delete_system_obj(dpp, &sysobj, topic.pool, topic.oid, &objv, y);
  // 主对象删除失败就停止，避免继续拆除仍在使用的关联。
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to remove topic obj "
        << topic.oid << " with: " << cpp_strerror(r) << dendl;
    return r;
  }

  // delete the buckets object
  // 使用同一主题键定位整个关联桶表。
  const rgw_raw_obj buckets = get_buckets_obj(zone, topic_key);
  // 反向映射是独立对象，删除时不套用主题的版本。
  r = rgw_delete_system_obj(dpp, &sysobj, buckets.pool,
                            buckets.oid, nullptr, y);
  // 即使反向映射删除失败也继续处理账户关联。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "WARNING: failed to remove topic buckets obj "
        << buckets.oid << " with: " << cpp_strerror(r) << dendl;
  } // not fatal

  // 删除接口没有所有者变体，按传入范围是否符合账户 ID 格式判断。
  if (rgw::account::validate_id(tenant)) {
    // unlink the name from its account
    // 用该账户 ID 找到共享主题列表。
    const auto& topics = account::get_topics_obj(zone, tenant);
    // 按名称移除单个条目，不影响其他主题。
    r = topics::remove(dpp, y, rados, topics, name);
    // 解绑失败仅记录错误，主对象已经删除。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not unlink from account "
          << tenant << ": " << cpp_strerror(r) << dendl;
    } // not fatal
  }

  // record in the mdlog on success
  // 可选的完成日志仍以主对象为准。
  if (mdlog) {
    // 日志失败传给调用方，之前的删除不会自动恢复。
    return mdlog->complete_entry(dpp, y, "topic", topic_key, &objv);
  }
  return 0;
}


// 在主题的反向映射中建立一条桶关联。
int link_bucket(const DoutPrefixProvider* dpp, optional_yield y,
                librados::Rados& rados, const RGWZoneParams& zone,
                const std::string& topic_key,
                const std::string& bucket_key)
{
  // 按主题键选择承载桶集合的对象。
  const rgw_raw_obj obj = get_buckets_obj(zone, topic_key);

  rgw_rados_ref ref;
  // 取得目标池的操作上下文和对象地址。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 定位失败时没有提交新关联。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 以桶键是否存在表示关联，重复设置同一键不会新增副本。
  op.omap_set({{bucket_key, bufferlist{}}});

  // 提交并等待这次映射写入，桶通知属性另行维护。
  return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
}

// 解除单个桶关联，保留主题及其余桶键。
int unlink_bucket(const DoutPrefixProvider* dpp, optional_yield y,
                  librados::Rados& rados, const RGWZoneParams& zone,
                  const std::string& topic_key,
                  const std::string& bucket_key)
{
  // 选择与建立关联时相同的反向映射对象。
  const rgw_raw_obj obj = get_buckets_obj(zone, topic_key);

  rgw_rados_ref ref;
  // 在主题池中解析待修改的对象引用。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 不能取得引用时把错误交回解除关联的调用者。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 只删除给定桶键，无需读取其空值。
  op.omap_rm_keys({{bucket_key}});

  // 返回映射删除操作的结果，不在此处吞掉缺失错误。
  return rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), y);
}

// 按映射键顺序分页收集订阅某个主题的桶。
int list_buckets(const DoutPrefixProvider* dpp, optional_yield y,
                 librados::Rados& rados, const RGWZoneParams& zone,
                 const std::string& topic_key,
                 const std::string& marker, int max_items,
                 std::set<std::string>& bucket_keys,
                 std::string& next_marker)
{
  // 枚举目标为桶映射对象，无需读取主题配置。
  const rgw_raw_obj obj = get_buckets_obj(zone, topic_key);

  rgw_rados_ref ref;
  // 获取执行映射键查询所需的池上下文。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 打开引用失败时不改变已有输出。
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  // 先把本页存入独立有序集合，便于在合并前取末键。
  std::set<std::string> keys;
  bool more = false;
  int rval = 0;
  // 从标记之后最多读指定数量的键，并单独接收是否还有数据。
  op.omap_get_keys2(marker, max_items, &keys, &more, &rval);
  // 等待读操作完成后再检查映射查询的返回码。
  r = rgw_rados_operate(dpp, ref.ioctx, ref.obj.oid, std::move(op), nullptr, y);
  // 映射缺失直接成功，若输入输出共用非空标记，这里不会清除旧值。
  if (r == -ENOENT) {
    return 0;
  }
  // 其他对象级错误优先返回。
  if (r < 0) {
    return r;
  }
  // 对象读取成功仍需检查取键子操作的状态。
  if (rval < 0) {
    return rval;
  }

  // 仅在仍有后续且本页提供了可推进的末键时继续。
  if (more && !keys.empty()) {
    // 用本页最大键作下一页的排他起点。
    next_marker = *keys.rbegin();
  } else {
    // 末页或空页都清除续查标记。
    next_marker.clear();
  }
  // 合并本页并保留调用方此前收集的桶键，相同键只出现一次。
  bucket_keys.merge(std::move(keys));

  return 0;
}


// 将主题配置与元数据框架的版本、修改时间一起传递。
class MetadataObject : public RGWMetadataObject {
  // 持有主题副本，脱离读取时使用的临时缓存条目。
  rgw_pubsub_topic info;
public:
  // 基类接收版本和时间，派生类保存配置内容。
  MetadataObject(const rgw_pubsub_topic& info, const obj_version& v, real_time m)
    : RGWMetadataObject(v, m), info(info) {}

  // 按主题格式向元数据接口输出配置。
  void dump(Formatter *f) const override {
    info.dump(f);
  }

  // 提供配置引用供写入和持久队列初始化共用。
  rgw_pubsub_topic& get_topic_info() {
    return info;
  }
};

// 把主题主对象的枚举结果转换为带所属范围的元数据键。
class MetadataLister : public RGWMetadataLister {
 public:
  // 复用基类维护的池扫描状态。
  using RGWMetadataLister::RGWMetadataLister;

  // 将本页对象名去掉存储前缀后依次追加到键列表。
  virtual void filter_transform(std::vector<std::string>& oids,
                                std::list<std::string>& keys) {
    // remove the oid prefix from keys
    constexpr auto trim = [] (const std::string& oid) {
      // 保留租户或账户前缀，避免不同范围的同名主题混淆。
      return oid.substr(oid_prefix.size());
    };
    // 按原枚举顺序输出转换后的键。
    std::transform(oids.begin(), oids.end(),
                   std::back_inserter(keys),
                   trim);
  }
};

// 将元数据增删同步到本区主题对象，并维护持久投递所需的队列分片。
class MetadataHandler : public RGWMetadataHandler {
  // 负责主题系统对象的读写及枚举。
  RGWSI_SysObj& sysobj;
  // 可选的底层缓存服务，负责关联主题快照的失效。
  RGWSI_SysObj_Cache* cache_svc;
  // 记录主题元数据完成状态。
  RGWSI_MDLog& mdlog;
  // 访问账户列表、桶映射和通知队列所借用的连接。
  librados::Rados& rados;
  // 提供主题池和通知池等区域配置。
  const RGWZoneParams& zone;
  // 与存储驱动共享按主题键索引的解码缓存。
  RGWChainedCacheImpl<cache_entry>& cache;
 public:
  // 处理器借用服务与缓存，生命周期由外部服务管理。
  MetadataHandler(RGWSI_SysObj& sysobj, RGWSI_SysObj_Cache* cache_svc,
                  RGWSI_MDLog& mdlog, librados::Rados& rados,
                  const RGWZoneParams& zone,
                  RGWChainedCacheImpl<cache_entry>& cache)
    : sysobj(sysobj), cache_svc(cache_svc), mdlog(mdlog),
      rados(rados), zone(zone), cache(cache)
  {}

  // 元数据类型与完成日志中的主题分区一致。
  std::string get_type() final { return "topic";  }

  // 将传入的主题内容、版本和时间组装为待应用的元数据。
  RGWMetadataObject* get_meta_obj(JSONObj *jo,
                                  const obj_version& objv,
                                  const ceph::real_time& mtime) override
  {
    rgw_pubsub_topic info;

    try {
      // 通过主题自身的解析入口恢复投递配置。
      info.decode_json(jo);
    } catch (JSONDecoder:: err& e) {
      // 解码失败时不产生可供写入的对象。
      return nullptr;
    }

    // 将构造成功的快照交由元数据框架持有。
    return new MetadataObject(info, objv, mtime);
  }

  // 以元数据键查询主题，返回与内容一致的读版本和时间。
  int get(std::string& entry, RGWMetadataObject** obj,
          optional_yield y, const DoutPrefixProvider* dpp) override
  {
    cache_entry e;
    // 使用和通知读取相同的缓存路径，一次收集封装所需字段。
    int ret = read(dpp, y, sysobj, cache_svc, zone, entry,
                   e.info, cache, &e.mtime, &e.objv);
    // 主对象不可读时保留错误，不构造空配置。
    if (ret < 0) {
      return ret;
    }

    // 用读取时的版本和修改时间构造输出对象。
    *obj = new MetadataObject(e.info, e.objv.read_version, e.mtime);
    return 0;
  }

  // 在本区应用主题元数据，必要时补建持久推送队列。
  int put(std::string& entry, RGWMetadataObject* obj,
          RGWObjVersionTracker& objv_tracker,
          optional_yield y, const DoutPrefixProvider* dpp,
          RGWMDLogSyncType type, bool from_remote_zone) override
  {
    auto robj = static_cast<MetadataObject*>(obj);
    // 从输入快照取出配置，主题键由配置的所有者和名称决定。
    auto& info = robj->get_topic_info();
    // 沿用元数据携带的修改时间。
    auto mtime = robj->get_mtime();

    // 同步写允许覆盖本区已有主题。
    constexpr bool exclusive = false;
    // 先提交配置及完成日志，再处理本区队列。
    int r = write(dpp, y, sysobj, &mdlog, rados, zone,
                  info, objv_tracker, mtime, exclusive);
    // 写入路径返回错误时不再创建队列。
    if (r < 0) {
      return r;
    }
    // 推送端点、持久化标志和队列名三者齐全才需要建立队列。
    if (!info.dest.push_endpoint.empty() && info.dest.persistent &&
        !info.dest.persistent_queue.empty()) {
      librados::IoCtx ioctx;
      // 打开通知池并允许按需建池，队列与主题主对象分开存放。
      r = rgw_init_ioctx(dpp, &rados, zone.notif_pool, ioctx, true, false);
      // 此时配置已写入，打开通知池失败仍会使应用操作报错。
      if (r < 0) {
        ldpp_dout(dpp, 1) << "ERROR: failed to init ioctx for persistent topic "
            << info.dest.persistent_queue << " with: " << cpp_strerror(r) << dendl;
        return r;
      }
      // create all the queue shards, as CreateTopic does on the zone where
      // the topic was created
      // 按投递配置生成的分片名逐个建立本区队列。
      for (const auto& q : info.dest.get_shard_names()) {
        // 底层独占创建队列并登记新队列，已存在时直接视为成功。
        r = rgw::notify::add_persistent_topic(dpp, ioctx, q, y);
        // 任一分片报错就停止，之前建立的分片和主题配置不会回滚。
        if (r < 0) {
          ldpp_dout(dpp, 1) << "ERROR: failed to create queue shard " << q
              << " for persistent topic " << info.dest.persistent_queue
              << " with: " << cpp_strerror(r) << dendl;
          return r;
        }
      }
    }
    // 仅在无需队列或所需分片调用都成功后报告已应用。
    return STATUS_APPLIED;
  }

  // 删除前保留投递配置，便于主对象移除后清理本区队列。
  int remove(std::string& entry, RGWObjVersionTracker& objv_tracker,
             optional_yield y, const DoutPrefixProvider *dpp) override
  {
    std::string name;
    std::string tenant;
    // 拆出所属范围和主题名供删除接口重新定位。
    parse_topic_metadata_key(entry, tenant, name);

    rgw_pubsub_topic info;
    // 预读配置及其版本，后续按该版本删除并按原配置枚举队列。
    int r = read(dpp, y, sysobj, cache_svc, zone, entry,
                 info, cache, nullptr, &objv_tracker);
    // 读取失败时无法确定待清理的分片，直接返回。
    if (r < 0) {
      return r;
    }

    // 先删除主题及关联并记录完成，再进入队列清理。
    r = topic::remove(dpp, y, sysobj, &mdlog, rados, zone,
                      tenant, name, objv_tracker);
    // 包括完成日志错误在内的失败都会跳过后面的队列清理。
    if (r < 0) {
      return r;
    }

    // 主对象已删，使用先前保存的目标快照。
    const rgw_pubsub_dest& dest = info.dest;
    // 只清理具有推送端点和队列名的持久主题。
    if (!dest.push_endpoint.empty() && dest.persistent &&
        !dest.persistent_queue.empty()) {
      // delete all the persistent topic queue shards
      librados::IoCtx ioctx;
      // 用通知池上下文访问原队列分片。
      r = rgw_init_ioctx(dpp, &rados, zone.notif_pool, ioctx, true, false);
      // 打开通知池失败只告警，主题删除仍报告成功。
      if (r < 0) {
        ldpp_dout(dpp, 1) << "Failed to init ioctx to delete queue for "
                          << "persistent topic: " << name
                          << " with error: " << r << dendl;
        return 0; // not fatal
      }
      // 逐个尝试清理所有旧分片，单个失败不阻断后续分片。
      for (const auto& q : dest.get_shard_names()) {
        // 底层先移除队列对象，再从队列列表解除登记。
        r = rgw::notify::remove_persistent_topic(dpp, ioctx, q, y);
        // 忽略已不存在的情况，其他错误也只记录而不改变返回值。
        if (r < 0 && r != -ENOENT) {
          ldpp_dout(dpp, 1) << "Failed to delete queue shard " << q
                            << " for persistent topic: " << name
                            << " with error: " << r << dendl;
        } // not fatal
      }
    }
    return 0;
  }

  // 主题元数据不支持通用修改回调，调用方须走专用写入接口。
  int mutate(const std::string& entry, const ceph::real_time& mtime,
             RGWObjVersionTracker* objv_tracker, optional_yield y,
             const DoutPrefixProvider* dpp, RGWMDLogStatus op_type,
             std::function<int()> f) override
  {
    return -ENOTSUP; // unused
  }

  // 从指定游标建立只遍历主题主对象的枚举句柄。
  int list_keys_init(const DoutPrefixProvider* dpp,
                     const std::string& marker,
                     void** phandle) override
  {
    // 元数据键来自主题池，不扫描通知队列池。
    const auto& pool = zone.topics_pool;
    // 初始化期间以局部智能指针管理扫描器。
    auto lister = std::make_unique<MetadataLister>(sysobj.get_pool(pool));
    // 按主对象前缀过滤，排除同池的关联桶对象。
    int ret = lister->init(dpp, marker, oid_prefix);
    // 初始化失败时自动释放尚未交出的扫描器。
    if (ret < 0) {
      return ret;
    }
    // 成功后句柄转交调用方，最终由完成接口释放。
    *phandle = lister.release(); // release ownership
    return 0;
  }

  // 沿用句柄内的扫描位置取下一页并返回截断状态。
  int list_keys_next(const DoutPrefixProvider* dpp,
                     void* handle, int max,
                     std::list<std::string>& keys,
                     bool* truncated) override
  {
    auto lister = static_cast<RGWMetadataLister*>(handle);
    // 基类取页后调用主题专用的键转换逻辑。
    return lister->get_next(dpp, max, keys, truncated);
  }

  // 销毁枚举句柄，之后不能再用它取页或查询标记。
  void list_keys_complete(void *handle) override
  {
    delete static_cast<RGWMetadataLister*>(handle);
  }

  // 提取底层池扫描标记，供后续恢复元数据列举。
  std::string get_marker(void *handle) override
  {
    auto lister = static_cast<RGWMetadataLister*>(handle);
    return lister->get_marker();
  }
};


// 构造由服务注册表持有的主题元数据处理器。
auto create_metadata_handler(RGWSI_SysObj& sysobj,
                             RGWSI_SysObj_Cache* cache_svc,
                             RGWSI_MDLog& mdlog, librados::Rados& rados,
                             const RGWZoneParams& zone,
                             RGWChainedCacheImpl<cache_entry>& cache)
    -> std::unique_ptr<RGWMetadataHandler>
{
  return std::make_unique<MetadataHandler>(sysobj, cache_svc, mdlog,
                                           rados, zone, cache);
}

} // rgwrados::topic
