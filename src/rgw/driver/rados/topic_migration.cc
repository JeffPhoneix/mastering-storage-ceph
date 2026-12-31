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

#include "topic_migration.h"
#include "services/svc_zone.h"
#include "rgw_sal_rados.h"

namespace rgwrados::topic_migration {

namespace {

// 从旧通知对象名拆出租户、桶名和桶实例标记，供后续核对桶身份。
int deconstruct_topics_oid(const std::string& bucket_topics_oid, std::string& tenant, std::string& bucket_name,
                           std::string& marker, const DoutPrefixProvider* dpp) {
  // 用桶通知特有的中缀定位租户末端。
  auto pos = bucket_topics_oid.find(rgw::sal::pubsub_bucket_oid_infix);
  // 缺少中缀时不能把普通租户主题对象当作桶通知处理。
  if (pos == std::string::npos) {
    ldpp_dout(dpp, 1) << "ERROR: bucket_topics_oid:" << bucket_topics_oid << " doesn't contain " << rgw::sal::pubsub_bucket_oid_infix
                      << " after tenant name!" << dendl;
    return -EINVAL;
  }
  // 前缀已经由池扫描筛选，只需跳过固定长度。
  const size_t prefix_len = rgw::sal::pubsub_oid_prefix.size();
  // 取前缀和中缀之间的租户名，允许默认租户为空。
  tenant = bucket_topics_oid.substr(prefix_len, pos - prefix_len);

  // 中缀后的部分还包含桶实例标记。
  auto bucket_name_marker = bucket_topics_oid.substr(pos + rgw::sal::pubsub_bucket_oid_infix.size());
  // 首个斜杠分隔桶名与标记。
  pos = bucket_name_marker.find('/');
  // 缺少分隔符时无法确定通知属于哪个桶实例。
  if (pos == std::string::npos) {
    ldpp_dout(dpp, 1) << "ERROR: bucket_topics_oid:" << bucket_topics_oid << " doesn't contain / after bucket name!" << dendl;
    return -EINVAL;
  }
  // 桶名用于重新加载当前实例。
  bucket_name = bucket_name_marker.substr(0, pos);
  // 保留斜杠之后的完整标记，用来识别同名重建的桶。
  marker = bucket_name_marker.substr(pos + 1);

  return 0;
}

// migrate v1 notification metadata for a single bucket
// 将单个旧通知对象合并到对应桶实例的通知属性，再尝试清理源对象。
int migrate_notification(const DoutPrefixProvider* dpp, optional_yield y,
                         rgw::sal::RadosStore* driver, const rgw_raw_obj& obj)
{
  // parse bucket name and marker of out "pubsub.{tenant}.bucket.{name}/{marker}"
  // 借用集群连接，将迁移失败的对象信息写入集群告警。
  auto* rados = driver->getRados()->get_rados_handle();
  std::string tenant;
  std::string bucket_name;
  std::string marker;
  // 按旧对象命名规则还原查找桶和定位旧通知所需的字段。
  int r = deconstruct_topics_oid(obj.oid, tenant, bucket_name, marker, dpp);
  // 解析失败时保留原对象，无法安全选择目标桶。
  if (r < 0) {
    const std::string s = fmt::format("failed to read tenant, bucket name and marker from: {}. error: {}. {}",
        obj.to_str(), cpp_strerror(r), "expected format pubsub.{tenant}.bucket.{name}/{marker}!");
    ldpp_dout(dpp, 1) << "ERROR: " << s << dendl;
    rgw_clog_warn(rados, s);
    return r;
  }

  // migrate the notifications
  rgw_pubsub_bucket_topics v1_bucket_topics;
  // 先按租户和桶名构造描述，再补上旧对象携带的实例标记。
  rgw_bucket rgw_bucket_info(tenant, bucket_name);
  // 此标记用于拼出旧通知对象名，与池扫描游标无关。
  rgw_bucket_info.marker = marker;
  // 这个桶封装只用于访问旧通知对象，目标桶实例稍后重新加载。
  rgw::sal::RadosBucket rados_bucket(driver, rgw_bucket_info);
  // 旧通知版本与目标桶属性的版本分别跟踪。
  RGWObjVersionTracker bucket_topics_objv;
  // 读取一次旧通知集合，底层命中通知缓存时只复制内容而不填充读版本。
  r = rados_bucket.read_topics(v1_bucket_topics, &bucket_topics_objv, y, dpp);
  // 源对象已经消失时没有待搬迁内容。
  if (r == -ENOENT) {
    return 0; // ok, someone else already migrated
  }
  // 其他读取失败不能当作空集合，保留源对象并返回。
  if (r < 0) {
    const std::string s = fmt::format("failed to read v1 bucket notifications from: {}. error: {}", 
        obj.to_str(), cpp_strerror(r));
    ldpp_dout(dpp, 1) << "ERROR: " << s << dendl;
    rgw_clog_warn(rados, s);
    return r;
  }

  // 空集合无需加载当前桶或改写桶属性。
  if (v1_bucket_topics.topics.size() == 0) {
    ldpp_dout(dpp, 20) << "INFO: v1 notifications object is empty, nothing to migrate" << dendl;
    // delete v1 notification obj with Bucket::remove_topics()
    // 带上旧通知的版本跟踪器直接清理空对象。
    r = rados_bucket.remove_topics(&bucket_topics_objv, y, dpp);
    // 删除遇到版本冲突或对象已消失均按成功结束，不在此重读。
    if (r == -ECANCELED || r == -ENOENT) {
      ldpp_dout(dpp, 20) << "INFO: v1 notifications object: " << obj.to_str() << " already migrated" << dendl;
      return 0; // ok, someone else already migrated
    }
    // 其他清理错误返回给外层记录。
    if (r < 0) {
      const std::string s = fmt::format("failed to remove migrated v1 bucket notifications obj: {}. error: {}",
          obj.to_str(), cpp_strerror(-r));
      ldpp_dout(dpp, 1) << "ERROR: " << s << dendl;
      rgw_clog_warn(rados, s);
      return r;
    }
    return 0;
  }

  // in a for-loop that retries ECANCELED errors:
  // {
  // load the corresponding bucket by name
  // break if marker doesn't match loaded bucket's
  // merge with existing RGW_ATTR_BUCKET_NOTIFICATION topics (don't override existing v2)
  // write RGW_ATTR_BUCKET_NOTIFICATION xattr
  // }
  // 每轮重新加载目标桶以取得当前属性及其版本。
  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 先设为可重试状态，使第一次加载进入循环。
  r = -ECANCELED;
  // 最多尝试十五轮，只有写属性返回版本冲突才会进入下一轮。
  for (auto i = 0u; i < 15u && r == -ECANCELED; ++i) {
    // 按桶名加载当前实例，不能假定它仍是旧通知所属的桶。
    r = driver->load_bucket(dpp, rgw_bucket_info, &bucket, y);
    // 桶已删除时跳过写入，转到循环后的源对象清理。
    if (r == -ENOENT) {
      break; // bucket is deleted, we should delete the v1 notification
    }
    // 其他加载故障直接返回，避免丢弃尚未迁移的通知。
    if (r < 0) {
      const std::string s = fmt::format("failed to load the bucket from: {}. error: {}",
          obj.to_str(), cpp_strerror(r));
      ldpp_dout(dpp, 1) << "ERROR: " << s << dendl;
      rgw_clog_warn(rados, s);
      return r;
    }

    // 同名桶实例已更换时不把旧通知写给新桶，仍会清理旧对象。
    if (bucket->get_marker() != marker) {
      break;
    }

    // 取当前实例的完整属性集，只替换通知字段。
    rgw::sal::Attrs& attrs = bucket->get_attrs();

    // 每轮从空集合开始，按刚加载的属性恢复已有第二版通知。
    rgw_pubsub_bucket_topics v2_bucket_topics;
    // 属性存在时必须先解码，避免覆盖已由新接口写入的规则。
    if (const auto iter = attrs.find(RGW_ATTR_BUCKET_NOTIFICATION); iter != attrs.end()) {
      // bucket notification v2 already exists
      try {
        const auto& bl = iter->second;
        auto biter = bl.cbegin();
        // 从属性缓冲区恢复以通知键索引的规则表。
        v2_bucket_topics.decode(biter);
      // 格式损坏时无法安全合并，返回读错误并保留旧对象。
      } catch (buffer::error& err) {
        const std::string s = fmt::format("failed to decode v2 bucket notifications of bucket: {}. error: {}",
            bucket->get_name(), err.what());
        ldpp_dout(dpp, 1) << "ERROR: " << s << dendl;
        rgw_clog_warn(rados, s);
        return -EIO;
      }
    }
    // 合并前记录条数，用于判断是否插入了新键。
    const auto original_size = v2_bucket_topics.topics.size();
    // 同键保留第二版值，新键节点会移出旧表，写冲突重试时旧表不会自动还原。
    v2_bucket_topics.topics.merge(v1_bucket_topics.topics);
    // 条数未变就跳到源对象清理，重试时这也可能是上轮已移走待写节点所致。
    if (original_size == v2_bucket_topics.topics.size()) {
      // nothing changed after the merge
      break;
    }
    bufferlist bl;
    // 将合并后的整张规则表重新编码为一份属性值。
    v2_bucket_topics.encode(bl);
    // 替换内存中的通知属性，尚未提交到桶实例。
    attrs[RGW_ATTR_BUCKET_NOTIFICATION] = std::move(bl);

    // 使用本轮加载的桶实例版本写回属性，冲突时重新加载目标桶。
    r = bucket->merge_and_store_attrs(dpp, attrs, y);
    // 除版本冲突外的写失败立即返回，不执行源清理。
    if (r != -ECANCELED && r < 0) {
      const std::string s = fmt::format("failed writing migrated notifications to bucket: {}. error: {}", 
          bucket->get_name(), cpp_strerror(-r));
      ldpp_dout(dpp, 1) << "ERROR: " << s << dendl;
      rgw_clog_warn(rados, s);
      return r;
    }
  }
  // 最后一轮仍冲突时保留旧对象并返回，当前函数不再调度重试。
  if (r == -ECANCELED) {
    // we exhausted the 15 retries
    ldpp_dout(dpp, 5) << "WARNING: giving up on writing migrated notifications to bucket: " << bucket->get_name() <<
      ". will retry later" << dendl;
    return r;
  }

  // delete v1 notification obj with Bucket::remove_topics()
  // 属性写成、无需新增或旧桶已失效时，均尝试删除旧通知对象。
  r = rados_bucket.remove_topics(&bucket_topics_objv, y, dpp);
  // 清理时版本冲突与对象缺失都作为非致命结果，前者可能仍有源对象。
  if (r == -ECANCELED || r == -ENOENT) {
    ldpp_dout(dpp, 20) << "INFO: v1 notifications object: " << obj.to_str() << " already removed" << dendl;
    return 0; // ok, someone else already migrated
  }
  // 其他删除错误上报，但不会撤销已写入的桶属性。
  if (r < 0) {
    const std::string s = fmt::format("failed to remove migrated v1 bucket notifications obj: {}. error: {}",
        obj.to_str(), cpp_strerror(-r));
    ldpp_dout(dpp, 1) << "ERROR: " << s << dendl;
    rgw_clog_warn(rados, s);
    return r;
  }

  return 0;
}

// migrate topics for a given tenant
// 将租户级旧主题集合拆成独立的第二版主题对象。
int migrate_topics(const DoutPrefixProvider* dpp, optional_yield y,
                   rgw::sal::RadosStore* driver,
                   const rgw_raw_obj& topics_obj)
{
  // parse tenant name out of topics_obj "pubsub.{tenant}"
  // 取得当前驱动的集群连接，供迁移异常上报。
  auto* rados = driver->getRados()->get_rados_handle();
  std::string tenant;
  // 旧集合的对象名同时承担租户定位作用。
  const auto& topics_obj_oid = topics_obj.oid;
  // 上游已按固定前缀筛选，此处再确认名称中存在该前缀。
  if (auto pos = topics_obj_oid.find(rgw::sal::pubsub_oid_prefix); pos != std::string::npos) {
    // 去掉开头的固定前缀，余下部分作为租户读取旧集合。
    tenant = topics_obj_oid.substr(std::string(rgw::sal::pubsub_oid_prefix).size());
  } else {
    // 无法识别租户时不对任何主题作写入或删除。
    const std::string s = fmt::format("failed to read tenant from name from oid: {}. error: {}",
        topics_obj_oid, cpp_strerror(-EINVAL));
    ldpp_dout(dpp, 1) << "ERROR: " << s << dendl;
    rgw_clog_warn(rados, s);
    return -EINVAL;
  }

  // migrate the topics
  rgw_pubsub_topics topics;
  // 跟踪整份旧集合的版本，各新主题使用各自的版本。
  RGWObjVersionTracker topics_objv;
  // 通过存储驱动从日志池读取租户的旧主题及版本。
  int r = driver->read_topics(tenant, topics, &topics_objv, y, dpp);
  // 找不到旧集合时可结束这一租户的迁移。
  if (r == -ENOENT) {
    ldpp_dout(dpp, 20) << "INFO: v1 topics object: " << topics_obj.to_str() << " does not exists. already migrated" << dendl;
    return 0; // ok, someone else already migrated
  }
  // 读取或解码错误会阻止后续拆分和清理。
  if (r < 0) {
    const std::string s = fmt::format("failed to read v1 topics from: {}. error: {}",
        topics_obj.to_str(), cpp_strerror(-r));
    ldpp_dout(dpp, 1) << "ERROR: " << s << dendl;
    rgw_clog_warn(rados, s);
    return r;
  }

  // 独占创建确保重复迁移不会覆盖已经存在的第二版配置。
  constexpr bool exclusive = true; // don't overwrite any existing v2 metadata
  // 逐项拆分同一份租户快照，全部处理后才尝试删除源集合。
  for (const auto& [name, topic] : topics.topics) {
    // 主题名与目标中记录的原主题名不同，按自动生成的主题跳过。
    if (topic.name != topic.dest.arn_topic) {
      ldpp_dout(dpp, 20) << "INFO: auto-generated topic: " << topic.name << " will not be migrated" << dendl;
      continue;
    }
    // write the v2 topic
    RGWObjVersionTracker objv;
    // 为每个独立主题生成新的写版本，不沿用集合版本。
    objv.generate_new_write_ver(dpp->get_cct());
    // 通过存储驱动写入第二版主题对象，沿用普通主题写入的关联和日志逻辑。
    r = driver->write_topic_v2(topic, exclusive, objv, y, dpp);
    // 目标已存在时保留现值并继续，不比较新旧配置内容。
    if (r == -EEXIST) {
      ldpp_dout(dpp, 20) << "INFO: v1 topics object: " << topics_obj.to_str() << " already migrated. no need to write v2 object" << dendl;
      continue; // ok, someone else already migrated
    }
    // 其他失败保留旧集合和此前已写成的主题，后续再迁移可跳过已有项。
    if (r < 0) {
      const std::string s = fmt::format("v1 topic migration for: {}.  failed with: {}",
          topic.name, cpp_strerror(r));
      ldpp_dout(dpp, 1) << "ERROR: " << s << dendl;
      rgw_clog_warn(rados, s);
      return r;
    }
  }

  // remove the v1 topics metadata (this destroys the lock too)
  // 按读取时的集合版本请求删除，防止误删并发更新后的内容。
  r = driver->remove_topics(tenant, &topics_objv, y, dpp);
  // 版本变化或集合消失均不在此重试，版本变化并不证明旧集合已经删除。
  if (r == -ECANCELED || r == -ENOENT) {
    ldpp_dout(dpp, 20) << "INFO: v1 topics object: " << topics_obj.to_str() << " already migrated. no need to remove" << dendl;
    return 0; // ok, someone else already migrated
  }
  // 其他删除错误向外返回，已拆出的主题仍保留。
  if (r < 0) {
    const std::string s = fmt::format("failed to remove migrated v1 topics obj: {}. error: {} ",
        topics_obj.to_str(), cpp_strerror(r));
    ldpp_dout(dpp, 1) << "ERROR: " << s << dendl;
    rgw_clog_warn(rados, s);
    return r;
  }
  return r;
}

} // anonymous namespace

// 在启动协程中扫描旧对象，先逐桶迁移通知，再逐租户拆分主题。
int migrate(const DoutPrefixProvider* dpp,
            rgw::sal::RadosStore* driver,
            boost::asio::io_context& context,
            boost::asio::yield_context y)
{
  ldpp_dout(dpp, 1) << "starting v1 topic migration.." << dendl;

  // 借用驱动已有连接，协程通过传入的让出上下文等待迁移读写。
  librados::Rados* rados = driver->getRados()->get_rados_handle();
  // 旧主题和桶通知位于本区日志池，第二版主题另有存储池。
  const rgw_pool& pool = driver->svc()->zone->get_zone_params().log_pool;
  librados::IoCtx ioctx;
  // 打开现有日志池供枚举使用，此处不请求建池。
  int r = rgw_init_ioctx(dpp, rados, pool, ioctx);
  // 无法打开池时整个扫描都无法启动。
  if (r < 0) {
    ldpp_dout(dpp, 1) << "failed to initialize log pool for listing with: "
        << cpp_strerror(r) << dendl;
    return r;
  }

  // loop over all objects with oid prefix "pubsub."
  // 只接收带旧版发布订阅前缀的对象，过滤器保留完整对象名。
  auto filter = rgw::AccessListFilterPrefix(rgw::sal::pubsub_oid_prefix);
  // 每轮最多收集一百个匹配对象。
  constexpr uint32_t max = 100;
  // 空标记从池头开始，后续枚举要求可解析的对象游标。
  std::string marker;
  // 由底层迭代器是否到达池尾决定是否再取一页。
  bool truncated = false;

  // 当前页同时可能包含桶通知对象和租户主题集合。
  std::vector<std::string> oids;
  // 跨页保留租户对象名，等扫描阶段结束再处理。
  std::vector<std::string> topics_oid;
  // 先取第一页，后续仅在底层标记截断时继续。
  do {
    // 复用当前页容器，不清空待处理的租户集合。
    oids.clear();
    // 池枚举按引用更新游标，并另行返回本页匹配的对象名。
    r = rgw_list_pool(dpp, ioctx, max, filter, marker, &oids, &truncated);
    // 迭代起点已在池尾时结束扫描，仍处理先前收集的租户。
    if (r == -ENOENT) {
      r = 0;
      break;
    }
    // 其他枚举错误直接中止，已完成的桶迁移不会回滚。
    if (r < 0) {
      ldpp_dout(dpp, 1) << "failed to list v1 topic metadata with: "
          << cpp_strerror(r) << dendl;
      return r;
    }

    std::string msg;
    // 对每个匹配对象按旧命名规则区分桶和租户。
    for (const std::string& oid : oids) {
      // 包含桶中缀的对象优先走通知属性迁移。
      if (oid.find(rgw::sal::pubsub_bucket_oid_infix) != oid.npos) {
        // 用日志池和完整对象名保留源对象的位置。
        const auto obj = rgw_raw_obj{pool, oid};
        ldpp_dout(dpp, 4) << "migrating v1 bucket notifications " << oid << dendl;
        // 单桶失败只记录结果，不阻止继续扫描或随后迁移租户主题。
        r = migrate_notification(dpp, y, driver, obj);
        ldpp_dout(dpp, 4) << "migrating v1 bucket notifications " << oid << " completed with: "
                          << ((r == 0)? "successful": cpp_strerror(r)) << dendl;
      } else {
        // topics will be migrated after we complete migrating the notifications
        // 没有桶中缀的对象延后处理，先完成各页桶通知的迁移尝试。
        topics_oid.push_back(oid);
      }
    }
    // 非空页会用末条对象名替换枚举器写回的游标。
    if (!oids.empty()) {
      // 普通对象名与序列化游标格式不同，若还有下一页，解析标记可能失败。
      marker = oids.back(); // update marker for next listing
    }
  } while (truncated);


  // 按收集顺序处理租户，即使前面有桶通知迁移失败也会进入此阶段。
  for (const std::string& oid : topics_oid) {
    // 用原始对象名还原待拆分租户集合的位置。
    const auto obj = rgw_raw_obj{pool, oid};
    ldpp_dout(dpp, 4) << "migrating v1 topics " << oid << dendl;
    // 单租户失败只写日志并继续下一项，不汇总到最终状态。
    r = migrate_topics(dpp, y, driver, obj);
    ldpp_dout(dpp, 4) << "migrating v1 topics " << oid << " completed with: "
                      << ((r == 0) ? "successful" : cpp_strerror(r)) << dendl;
  }

  ldpp_dout(dpp, 1) << "finished v1 topic migration" << dendl;
  // 返回零表示扫描和遍历结束，不能据此断定旧对象已全部删除。
  return 0;
}

} // rgwrados::topic_migration
