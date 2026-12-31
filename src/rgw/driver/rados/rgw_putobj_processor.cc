// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "include/rados/librados.hpp"
#include "rgw_aio.h"
#include "rgw_putobj_processor.h"
#include "rgw_multi.h"
#include "rgw_compression.h"
#include "services/svc_sys_obj.h"
#include "services/svc_zone.h"
#include "rgw_sal_rados.h"

#include "cls/version/cls_version_client.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

namespace rgw::putobj {

/*
 * For the cloudtiered objects, update the object manifest with the
 * cloudtier config info read from the attrs.
 * Since these attrs are used internally for only replication, do not store them
 * in the head object.
 * 
 * Update versioned epoch incase the object is being restored.
 */
// 将复制或恢复携带的内部属性转入本次头写的清单和版本参数。
int read_cloudtier_info_from_attrs(rgw::sal::Attrs& attrs, RGWObjCategory& category,
                          std::optional<uint64_t>& olh_epoch, RGWObjManifest& manifest) {
  auto attr_iter = attrs.find(RGW_ATTR_CLOUD_TIER_TYPE);
  // 缺少分层类型时仍需独立检查恢复序号。
  if (attr_iter != attrs.end()) {
    auto i = attr_iter->second;
    string m = i.to_str();

    // 只有受支持的类型才改变索引分类并解析配置。
    if (RGWTierType::is_tier_type_supported(m)) {
      category = RGWObjCategory::CloudTiered;
      // 清单保留具体分层类型，供后续读取识别。
      manifest.set_tier_type(m);

      auto config_iter = attrs.find(RGW_ATTR_CLOUD_TIER_CONFIG);
      // 类型可单独出现，有配置才按二进制格式解码。
      if (config_iter != attrs.end()) {
        auto i = config_iter->second.cbegin();
        RGWObjTier tier_config;

        try {
          using ceph::decode;
          // 解码成功后才能将配置移入清单并移除临时属性。
          decode(tier_config, i);
          manifest.set_tier_config(tier_config);
          attrs.erase(config_iter);
        } catch (buffer::error& err) {
          // 配置损坏时中止头写，前面对分类的修改不会在这里撤销。
          return -EIO;
        }
      }
    }
    // 即使类型不受支持也移除类型属性，配置只在成功解析后移除。
    attrs.erase(attr_iter);
  }
  attr_iter = attrs.find(RGW_ATTR_RESTORE_VERSIONED_EPOCH);
  // 恢复携带的版本序号优先于调用方预填的值。
  if (attr_iter != attrs.end()) {
    try {
      using ceph::decode;
      uint64_t v_epoch = 0;
      decode(v_epoch, attr_iter->second);
      // 将序号交给后续逻辑头更新。
      olh_epoch = v_epoch;
      /*
       * Keep this attr only for Temp restored copies as its needed while
       * resetting head object post expiry.
       */
      auto r_iter = attrs.find(RGW_ATTR_RESTORE_TYPE);
      // 缺少恢复类型时保留原序号属性。
      if (r_iter != attrs.end()) {
        rgw::sal::RGWRestoreType restore_type;
        using ceph::decode;
        decode(restore_type, r_iter->second);
        // 临时恢复到期还要用该序号复原头，其他已知恢复方式可移除它。
        if (restore_type != rgw::sal::RGWRestoreType::Temporary) {
	        attrs.erase(attr_iter);
        }
      }
    } catch (buffer::error& err) {
      // 序号或恢复类型损坏都不能继续提交。
      return -EIO;
    }
  }
  return 0;
}

// 按处理后的字节流切出首块，输入逻辑偏移不参与下游寻址。
int HeadObjectProcessor::process(bufferlist&& data, uint64_t logical_offset)
{
  // 空缓冲是上游主动发出的结束信号。
  const bool flush = (data.length() == 0);

  // capture the first chunk for special handling
  // 首块容量为零也要在首次调用时选定后续处理器。
  if (data_offset < head_chunk_size || data_offset == 0) {
    // 流提前结束时直接交出不足一块的数据，空对象也走此处。
    if (flush) {
      // flush partial chunk
      return process_first_chunk(std::move(head_data), &processor);
    }

    // 只从本次输入取走补足首块所需的字节。
    auto remaining = head_chunk_size - data_offset;
    auto count = std::min<uint64_t>(data.length(), remaining);
    // 转移前缀后，原缓冲只剩要送入条带的部分。
    data.splice(0, count, &head_data);
    data_offset += count;

    // 刚好填满时立即处理，无须等待下次输入。
    if (data_offset == head_chunk_size) {
      // process the first complete chunk
      ceph_assert(head_data.length() == head_chunk_size);
      // 不同写入模式在此选择暂存首块或独占创建。
      int r = process_first_chunk(std::move(head_data), &processor);
      // 首块失败后下游可能尚未初始化，不能继续转发。
      if (r < 0) {
        return r;
      }
    }
    // 本次数据恰好耗尽不等于流结束，避免误刷下游。
    if (data.length() == 0) { // avoid flushing stripe processor
      return 0;
    }
  }
  // 走到这里的剩余数据必须已有接收者。
  ceph_assert(processor); // process_first_chunk() must initialize

  // send everything else through the processor
  // 先保存起点再累加实际长度，跨越首块时从首块末尾接写。
  auto write_offset = data_offset;
  data_offset += data.length();
  // 偏移已推进，下游报错时不能在同一处理器上重送这批数据。
  return processor->process(std::move(data), write_offset);
}


// 遍历整批完成结果，即使已有错误也要收齐成功对象以便回收。
static int process_completed(const AioResultList& completed, RawObjSet *written)
{
  std::optional<int> error;
  for (auto& r : completed) {
    // 完成链表析构会释放结果节点，清理集合按值保存成功对象的地址。
    if (r.result >= 0) {
      written->insert(r.obj);
    // 按结果链表顺序保留第一个负值。
    } else if (!error) { // record first error code
      error = r.result;
    }
  }
  // 空批次也返回零，写头前仍须排空在途的正文写。
  return error.value_or(0);
}

// 把网关已压缩的状态转成当前写操作的分配提示。
void RadosWriter::add_write_hint(librados::ObjectWriteOperation& op) {
  // 各条带沿用当前头的压缩标记，get_state 返回时已解锁，取值期间该状态须保持有效。
  const RGWObjStateManifest *sm = obj_ctx.get_state(head_obj);
  const bool compressed = sm->state.compressed;
  uint32_t alloc_hint_flags = 0;
  // 已压缩时提示底层数据难以再压缩。
  if (compressed) {
    alloc_hint_flags |= librados::ALLOC_HINT_FLAG_INCOMPRESSIBLE;
  }

  // 两个大小提示均留零，仅传递标志位。
  op.set_alloc_hint2(0, 0, alloc_hint_flags);
}

// 分段上传改用分段头识别压缩状态和析构清理目标。
void RadosWriter::set_head_obj(const rgw_obj& head)
{
  head_obj = head;
}

// 从清单给出的原始对象取得后续写所需的池上下文。
int RadosWriter::set_stripe_obj(const rgw_raw_obj& raw_obj)
{
  return rgw_get_rados_ref(dpp, store->get_rados_handle(), raw_obj,
			   &stripe_obj);
}

// 按条带内偏移构造写操作，并顺带收割已完成的异步请求。
int RadosWriter::process(bufferlist&& bl, uint64_t offset)
{
  bufferlist data = std::move(bl);
  // 用本批正文的字节数占用异步窗口。
  const uint64_t cost = data.length();
  // 空输入只负责结束上游缓冲，不创建空条带。
  if (cost == 0) { // no empty writes, use aio directly for creates
    return 0;
  }
  librados::ObjectWriteOperation op;
  // 在提交前把头对象的压缩提示附到本次写。
  add_write_hint(op);
  // 条带起点用整对象覆盖，清掉可能超出本次长度的旧内容。
  if (offset == 0) {
    op.write_full(data);
  } else {
    // 非零偏移只写指定范围，保留前面已经写入的块。
    op.write(offset, data);
  }
  constexpr uint64_t id = 0; // unused
  // 队列保存对象地址，异步操作另持池上下文，切换条带不会改动在途写的目标。
  // 单次写超过整个窗口时直接记入 -EDEADLK 完成项，否则可能等待早先的写释放额度。
  auto c = aio->get(stripe_obj.obj, Aio::librados_op(stripe_obj.ioctx,
						     std::move(op), y, &trace),
		    cost, id);
  // 本批可能只包含早先的完成项，当前写的错误可能到下一次提交或排空时才返回。
  return process_completed(c, &written);
}

// 在同一操作中独占创建并写首块，让调用方能据重名错误决定是否换名。
int RadosWriter::write_exclusive(const bufferlist& data)
{
  const uint64_t cost = data.length();

  librados::ObjectWriteOperation op;
  // 已存在时整组操作失败，避免覆盖另一个上传的首块。
  op.create(true); // exclusive create
  add_write_hint(op);
  // 即使首块为空也要执行创建以占用该对象名。
  op.write_full(data);

  constexpr uint64_t id = 0; // unused
  // 提交仍使用与后续正文相同的异步窗口。
  auto c = aio->get(stripe_obj.obj, Aio::librados_op(stripe_obj.ioctx,
						     std::move(op), y, &trace),
		    cost, id);
  // 返回前等待剩余结果，避免首块冲突尚未确定就继续写尾部。
  auto d = aio->drain();
  // 合并提交时取回和排空时取回的两批结果。
  c.splice(c.end(), d);
  return process_completed(c, &written);
}

// 将所有剩余成功写纳入清理集合，同时向完成阶段报告错误。
int RadosWriter::drain()
{
  return process_completed(aio->drain(), &written);
}

// 仅清理尚由本次写负责的对象，提交成功后集合通常已清空。
RadosWriter::~RadosWriter()
{
  // wait on any outstanding aio completions
  // 中途退出也要等在途写交回结果，析构只补记成功对象，不再向调用方传错。
  process_completed(aio->drain(), &written);

  bool need_to_remove_head = false;
  std::optional<rgw_raw_obj> raw_head;
  // 有逻辑头时先算出物理地址，才能从集合中识别它。
  if (!head_obj.empty()) {
    raw_head.emplace();
    store->obj_to_raw(bucket_info.placement_rule, head_obj, &*raw_head);
  }

  /**
   * We should delete the object in the "multipart" namespace to avoid race condition.
   * Such race condition is caused by the fact that the multipart object is the gatekeeper of a multipart
   * upload, when it is deleted, a second upload would start with the same suffix("2/"), therefore, objects
   * written by the second upload may be deleted by the first upload.
   * details is described on #11749
   *
   * The above comment still stands, but instead of searching for a specific object in the multipart
   * namespace, we just make sure that we remove the object that is marked as the head object after
   * we remove all the other raw objects. Note that we use different call to remove the head object,
   * as this one needs to go via the bucket index prepare/complete 2-phase commit scheme.
   */
  // 逐个清理成功写过的对象，头对象留到最后。
  for (const auto& obj : written) {
    // 保留独占创建的头，避免并发上传过早复用同名尾部。
    if (raw_head && obj == *raw_head) {
      ldpp_dout(dpp, 5) << "NOTE: we should not process the head object (" << obj << ") here" << dendl;
      need_to_remove_head = true;
      continue;
    }

    // 普通尾条带没有独立桶索引项，直接按物理地址删除。
    int r = store->delete_raw_obj(dpp, obj, y);
    // 已不存在视作清理完成，其他失败只记录并继续清理。
    if (r < 0 && r != -ENOENT) {
      ldpp_dout(dpp, 0) << "WARNING: failed to remove obj (" << obj << "), leaked" << dendl;
    }
  }

  // 仅在成功集合中实际见过头对象才允许删除它。
  if (need_to_remove_head) {
    std::string version_id;
    ldpp_dout(dpp, 5) << "NOTE: we are going to process the head obj (" << *raw_head << ")" << dendl;
    // 头对象需要经逻辑删除路径同步处理桶索引。
    int r = store->delete_obj(dpp, obj_ctx, bucket_info, head_obj, 0, y, 0);
    // 析构无法回传错误，头已消失以外的失败留日志追查。
    if (r < 0 && r != -ENOENT) {
      ldpp_dout(dpp, 0) << "WARNING: failed to remove obj (" << *raw_head << "), leaked" << dendl;
    }
  }
}


// advance to the next stripe
// 在条带边界同步推进清单、物理写入地址和分块上限。
int ManifestObjectProcessor::next(uint64_t offset, uint64_t *pstripe_size)
{
  // advance the manifest
  // 按整个数据流的字节偏移生成下一条带，失败时保留错误。
  int r = manifest_gen.create_next(offset);
  if (r < 0) {
    return r;
  }

  // 从更新后的清单解析实际目标池及对象名。
  rgw_raw_obj stripe_obj = manifest_gen.get_cur_obj(store);

  uint64_t chunk_size = 0;
  // 新条带可能换池，需要重新查询单次写入上限。
  r = store->get_max_chunk_size(stripe_obj.pool, &chunk_size, dpp);
  if (r < 0) {
    return r;
  }
  // 目标引用打开失败就停止，不能把新条带写到旧地址。
  r = writer.set_stripe_obj(stripe_obj);
  if (r < 0) {
    return r;
  }

  // 使用新池的块大小重建分块器，另向上游返回整条带容量。
  chunk = ChunkProcessor(&writer, chunk_size);
  *pstripe_size = manifest_gen.cur_stripe_max_size();
  return 0;
}



// 将首块留待头写，避免尾部尚未成功就替换原头内容。
int AtomicObjectProcessor::process_first_chunk(bufferlist&& data,
                                               DataProcessor **processor)
{
  first_chunk = std::move(data);
  // 后续字节由条带处理器按清单边界分发。
  *processor = &stripe;
  return 0;
}

// 根据放置策略确定头部内联量，并初始化实际写入布局。
int AtomicObjectProcessor::prepare(optional_yield y)
{
  uint64_t max_head_chunk_size;
  uint64_t head_max_size = 0;
  uint64_t chunk_size = 0;
  uint64_t alignment;
  rgw_pool head_pool;

  // 头对象按桶规则选池，无法定位时没有可提交的目标。
  if (!store->get_obj_data_pool(bucket_info.placement_rule, head_obj, &head_pool)) {
    return -EIO;
  }

  // 同时取得头池的单次写上限和对齐字节数。
  int r = store->get_max_chunk_size(head_pool, &max_head_chunk_size, dpp, &alignment);
  if (r < 0) {
    return r;
  }

  bool same_pool = true;
  // 规则不同仍可能落到同一池，需要比较解析后的池。
  if (bucket_info.placement_rule != tail_placement_rule) {
    rgw_pool tail_pool;
    // 尾部放置无法解析时不能生成可读回的清单。
    if (!store->get_obj_data_pool(tail_placement_rule, head_obj, &tail_pool)) {
      return -EIO;
    }

    // 跨池时正文全部走尾池，头只承载元数据。
    if (tail_pool != head_pool) {
      same_pool = false;

      // 单次正文写受尾池限制，此处不更新头池给出的对齐值。
      r = store->get_max_chunk_size(tail_pool, &chunk_size, dpp);
      if (r < 0) {
        return r;
      }

      head_max_size = 0;
    }
  }

  // 同池才根据区域放置配置决定是否允许内联。
  if (same_pool) {
    RGWZonePlacementInfo placement_info;
    // 未找到放置项或明确允许内联时，首块最多占一次头池写。
    if (!store->svc.zone->get_zone_params().get_placement(bucket_info.placement_rule.name, &placement_info) || placement_info.inline_data) {
      head_max_size = max_head_chunk_size;
    } else {
      // 显式关闭内联时从偏移零开始写尾条带。
      head_max_size = 0;
    }
    // 同池的分块上限独立于是否内联。
    chunk_size = max_head_chunk_size;
  }

  uint64_t stripe_size;
  const uint64_t default_stripe_size = store->ctx()->_conf->rgw_obj_stripe_size;

  // 用先前取得的对齐要求调整配置的条带字节数。
  store->get_max_aligned_size(default_stripe_size, alignment, &stripe_size);

  // 清单分别记录头容量和后续条带容量。
  manifest.set_trivial_rule(head_max_size, stripe_size);

  // 用桶规则和尾部规则初始化生成器，失败时不绑定写入器。
  r = manifest_gen.create_begin(store->ctx(), &manifest,
                                bucket_info.placement_rule,
                                &tail_placement_rule,
                                head_obj.bucket, head_obj);
  if (r < 0) {
    return r;
  }

  // 取生成器选出的起始物理对象。
  rgw_raw_obj stripe_obj = manifest_gen.get_cur_obj(store);

  // 解析首个写入目标失败就结束准备。
  r = writer.set_stripe_obj(stripe_obj);
  if (r < 0) {
    return r;
  }

  // 首块缓存上限与条带处理器的初始边界必须一致。
  set_head_chunk_size(head_max_size);
  // initialize the processors
  // 条带先切对象边界，分块器再限制单次写入字节数。
  chunk = ChunkProcessor(&writer, chunk_size);
  stripe = StripeProcessor(&chunk, this, head_max_size);
  return 0;
}

// 确认尾部写入结果后，将首块和完整清单交给头写及桶索引更新路径。
int AtomicObjectProcessor::complete(
				size_t accounted_size,
				const std::string& etag,
				ceph::real_time *mtime,
				ceph::real_time set_mtime,
				rgw::sal::Attrs& attrs,
				const std::optional<rgw::cksum::Cksum>& cksum,
				ceph::real_time delete_at,
				const char *if_match,
				const char *if_nomatch,
				const std::string *user_data,
				rgw_zone_set *zones_trace,
				bool *pcanceled, 
				const req_context& rctx,
				uint32_t flags)
{
  // 等待全部在途写，任何尾写错误都阻止新头引用这些条带。
  int r = writer.drain();
  if (r < 0) {
    return r;
  }
  // 清单按实际字节封口，计费长度仍由上层单独提供。
  const uint64_t actual_size = get_actual_size();
  // 最后一次推进确定对象末端，失败时不能提交清单。
  r = manifest_gen.create_next(actual_size);
  if (r < 0) {
    return r;
  }

  // 为头对象启用原子更新检查。
  obj_ctx.set_atomic(head_obj, true);

  // 将桶、请求状态和逻辑头绑定到同一次元数据写。
  RGWRados::Object op_target(store, bucket_info, obj_ctx, head_obj);

  /* some object types shouldn't be versioned, e.g., multipart parts */
  // 按桶当前版本策略设置目标，逻辑头序号另行传递。
  op_target.set_versioning_disabled(!bucket_info.versioning_enabled());

  RGWRados::Object::Write obj_op(&op_target);
  // 首块正文和描述尾部的清单一起交给头对象操作。
  obj_op.meta.data = &first_chunk;
  obj_op.meta.manifest = &manifest;
  // 用请求标签关联本次更新，条件头交给写路径检查。
  obj_op.meta.ptag = &unique_tag; /* use req_id as operation tag */
  obj_op.meta.if_match = if_match;
  obj_op.meta.if_nomatch = if_nomatch;
  // 分别传入修改时间输出位置和指定的写入时间。
  obj_op.meta.mtime = mtime;
  obj_op.meta.set_mtime = set_mtime;
  // 对象与桶可能分属不同所有者，需分别传给写路径。
  obj_op.meta.owner = owner;
  obj_op.meta.bucket_owner = bucket_info.owner;
  // 按创建或替换语义写头，并传递默认保留策略开关。
  obj_op.meta.flags = PUT_OBJ_CREATE;
  obj_op.meta.apply_default_retention = apply_default_retention;
  // 先采用请求的逻辑头序号，恢复属性可在下方覆盖它。
  obj_op.meta.olh_epoch = olh_epoch;
  // 传递到期时间、索引附加数据和跨区同步轨迹。
  obj_op.meta.delete_at = delete_at;
  obj_op.meta.user_data = user_data;
  obj_op.meta.zones_trace = zones_trace;
  // 原子写头时用同一写标签更新 RGW_ATTR_TAIL_TAG，标识这批新尾条带。
  obj_op.meta.modify_tail = true;

  // 在属性落到头对象前提取分层配置和恢复版本。
  r = read_cloudtier_info_from_attrs(attrs, obj_op.meta.category, obj_op.meta.olh_epoch, manifest);

  // 解码失败时仍保留析构清理责任。
  if (r < 0) { // incase of any errors while decoding tier_config/restore attrs
    return r;
  }

  // a copy, rewrite or restore of an appendable object writes an atomic
  // manifest, and an append can't extend that
  // 原子布局不能继续按段追加，去掉复制过来的追加标记。
  attrs.erase(RGW_ATTR_APPEND_PART_NUM);

  // 无匹配条件和标签保护时可先假定头不存在，若独占创建重名则复用索引操作再试一次。
  // 有索引的桶在写头成功后异步提交索引更新，无索引桶跳过准备和完成操作。
  // flags 只取日志开关，索引计费长度还可能按加密属性中的原始长度修正。
  r = obj_op.write_meta(actual_size, accounted_size, attrs, rctx,
                        writer.get_trace(), flags & rgw::sal::FLAG_LOG_OP);
  if (r < 0) {
    // write_meta 超时就保留尾条带，直接返回错误，不依赖取消标志判断头是否已引用它们。
    if (r == -ETIMEDOUT) {
      // The head object write may eventually succeed, clear the set of objects for deletion. if it
      // doesn't ever succeed, we'll orphan any tail objects as if we'd crashed before that write
      writer.clear_written();
    }
    return r;
  }
  // 竞争错误可能已转成零，此时若标记了取消，仍由析构回收本次尾条带。
  if (!obj_op.meta.canceled) {
    // on success, clear the set of objects for deletion
    writer.clear_written();
  }
  // 调用者提供输出地址时才单独回报取消状态。
  if (pcanceled) {
    *pcanceled = obj_op.meta.canceled;
  }
  return 0;
}


// 先独占写入分段头，重名时允许换一套物理对象名。
int MultipartObjectProcessor::process_first_chunk(bufferlist&& data,
                                                  DataProcessor **processor)
{
  // write the first chunk of the head object as part of an exclusive create,
  // then drain to wait for the result in case of EEXIST
  // 等待首块结果再允许该段的后续条带开始写入。
  int r = writer.write_exclusive(data);
  // 只有重名才换前缀，其他错误直接返回。
  if (r == -EEXIST) {
    // randomize the oid prefix and reprepare the head/manifest
    std::string oid_rand = gen_rand_alphanumeric(store->ctx(), 32);

    // 保留上传标识和最终对象名，仅改变本次分段的物理命名。
    mp.init(target_obj.key.name, upload_id, oid_rand);
    manifest.set_prefix(target_obj.key.name + "." + oid_rand);

    // 旧地址已失效，需要按新前缀重新绑定清单和写入器。
    r = prepare_head();
    if (r < 0) {
      return r;
    }
    // resubmit the write op on the new head object
    // 复用原首块重试一次，若仍冲突则交给上层处理。
    r = writer.write_exclusive(data);
  }
  if (r < 0) {
    return r;
  }
  // 首块已成功创建，剩余数据可以进入条带处理器。
  *processor = &stripe;
  return 0;
}

// 按当前前缀重建分段头及其条带布局。
int MultipartObjectProcessor::prepare_head()
{
  const uint64_t default_stripe_size = store->ctx()->_conf->rgw_obj_stripe_size;
  uint64_t chunk_size;
  uint64_t stripe_size;
  uint64_t alignment;

  // 分段数据受尾部放置规则对应池的块大小和对齐限制。
  int r = store->get_max_chunk_size(tail_placement_rule, target_obj, &chunk_size, dpp, &alignment);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: unexpected: get_max_chunk_size(): placement_rule=" << tail_placement_rule.to_str() << " obj=" << target_obj << " returned r=" << r << dendl;
    return r;
  }
  // 把配置的条带大小调整到该池要求的边界。
  store->get_max_aligned_size(default_stripe_size, alignment, &stripe_size);

  // 用段号区分同一上传中的不同分段。
  manifest.set_multipart_part_rule(stripe_size, part_num);

  // 从最终目标和当前前缀生成本段第一条带。
  r = manifest_gen.create_begin(store->ctx(), &manifest,
				bucket_info.placement_rule,
				&tail_placement_rule,
				target_obj.bucket, target_obj);
  if (r < 0) {
    return r;
  }

  // 把第一条带还原成逻辑分段头，用于后续属性和索引操作。
  rgw_raw_obj stripe_obj = manifest_gen.get_cur_obj(store);
  RGWSI_Tier_RADOS::raw_obj_to_obj(head_obj.bucket, stripe_obj, &head_obj);
  // 按最终对象名选择索引分片，避免随机前缀改变分片。
  head_obj.index_hash_source = target_obj.key.name;

  // point part uploads at the part head instead of the final multipart head
  // 同步更换析构清理时识别的头对象。
  writer.set_head_obj(head_obj);

  // 物理写仍指向清单选出的条带，打开失败时停止准备。
  r = writer.set_stripe_obj(stripe_obj);
  if (r < 0) {
    return r;
  }
  // 独占首写缓存的是首条带容量，后续块另受池上限约束。
  stripe_size = manifest_gen.cur_stripe_max_size();
  set_head_chunk_size(stripe_size);

  // 重新建立处理链，重试时也使用当前清单的边界。
  chunk = ChunkProcessor(&writer, chunk_size);
  stripe = StripeProcessor(&chunk, this, stripe_size);
  return 0;
}

// 首次用上传标识构造可预测前缀，冲突才改用随机值。
int MultipartObjectProcessor::prepare(optional_yield y)
{
  manifest.set_prefix(target_obj.key.name + "." + upload_id);

  // 统一进入首条带定位流程。
  return prepare_head();
}

// 将本段的属性写入分段头，再向上传元对象登记合并所需的信息。
int MultipartObjectProcessor::complete(
			       size_t accounted_size,
			       const std::string& etag,
			       ceph::real_time *mtime,
			       ceph::real_time set_mtime,
			       std::map<std::string, bufferlist>& attrs,
			       const std::optional<rgw::cksum::Cksum>& cksum,
			       ceph::real_time delete_at,
			       const char *if_match,
			       const char *if_nomatch,
			       const std::string *user_data,
			       rgw_zone_set *zones_trace,
			       bool *pcanceled, 
			       const req_context& rctx,
			       uint32_t flags)
{
  // 尾条带全部完成后才允许登记本段。
  int r = writer.drain();
  if (r < 0) {
    return r;
  }
  // 以本段实际长度结束清单，生成失败则不更新上传记录。
  const uint64_t actual_size = get_actual_size();
  r = manifest_gen.create_next(actual_size);
  if (r < 0) {
    return r;
  }

  // 这里写的是分段头，禁用独立版本并按尾部规则定位。
  RGWRados::Object op_target(store, bucket_info, obj_ctx, head_obj);
  op_target.set_versioning_disabled(true);
  op_target.set_meta_placement_rule(&tail_placement_rule);

  RGWRados::Object::Write obj_op(&op_target);
  // 分段修改时间和所有者随头属性提交。
  obj_op.meta.set_mtime = set_mtime;
  obj_op.meta.mtime = mtime;
  obj_op.meta.owner = owner;
  obj_op.meta.bucket_owner = bucket_info.owner;
  // 标为分段类别，区别于合并后的普通对象。
  obj_op.meta.category = RGWObjCategory::MultiPart;
  // 传递过期与同步信息，并标明尾部发生变更。
  obj_op.meta.delete_at = delete_at;
  obj_op.meta.zones_trace = zones_trace;
  obj_op.meta.modify_tail = true;
  // 在分段头写入阶段检查请求的匹配条件。
  obj_op.meta.if_match = if_match;
  obj_op.meta.if_nomatch = if_nomatch;

  // Move the transient GCM salt onto the part info and drop it from attrs (never on the head).
  std::string part_salt;
  // 临时盐值只进入分段记录，避免作为普通头属性写出。
  if (auto i = attrs.find(RGW_ATTR_CRYPT_PART_SALT); i != attrs.end()) {
    part_salt = i->second.to_str();
    attrs.erase(i);
  }

  // 分段头写失败时直接返回，即使超时也保留清理集合，此时尚未向上传元对象登记。
  r = obj_op.write_meta(actual_size, accounted_size, attrs, rctx,
                        writer.get_trace(), flags & rgw::sal::FLAG_LOG_OP);
  if (r < 0)
    return r;

  RGWUploadPartInfo info;
  string p = "part.";
  // 上传标识版本决定分段键是否按数值顺序排列。
  bool sorted_omap = is_v2_upload_id(upload_id);

  if (sorted_omap) {
    char buf[32];
    // 固定八位补零，使字典序与段号顺序一致。
    snprintf(buf, sizeof(buf), "%08d", part_num);
    p.append(buf);
  } else {
    // 旧上传沿用原始段号文本，保持键名兼容。
    p.append(part_num_str);
  }
  // 登记段号、标签和可选校验和，供合并时核对。
  info.num = part_num;
  info.etag = etag;
  info.cksum = cksum;
  // 分别记录实际字节和计费字节，登记时间取当前时刻。
  info.size = actual_size;
  info.accounted_size = accounted_size;
  info.modified = real_clock::now();
  // 保存实际清单及分段盐值，重命名后的物理位置以清单为准。
  info.manifest = manifest;
  info.crypt_salt = std::move(part_salt);

  bool compressed;
  // 从属性提取压缩布局，解析失败时不能登记不完整的分段。
  r = rgw_compression_info_from_attrset(attrs, compressed, info.cs_info);
  if (r < 0) {
    ldpp_dout(rctx.dpp, 1) << "cannot get compression info" << dendl;
    return r;
  }

  rgw_obj meta_obj;
  // 在分段命名空间定位整次上传共用的元对象。
  meta_obj.init_ns(bucket_info.bucket, mp.get_meta(), RGW_OBJ_NS_MULTIPART);
  // 将元对象路由到额外数据池。
  meta_obj.set_in_extra_data(true);

  rgw_raw_obj meta_raw_obj;
  // 按桶放置规则转换到物理地址。
  store->obj_to_raw(bucket_info.placement_rule, meta_obj, &meta_raw_obj); 

  rgw_rados_ref meta_obj_ref;
  // 打开元对象引用失败时保留本段的清理责任。
  r = store->get_raw_obj_ref(rctx.dpp, meta_raw_obj, &meta_obj_ref);
  if (r < 0) {
    ldpp_dout(rctx.dpp, -1) << "ERROR: failed to get obj ref of meta obj with ret=" << r << dendl;
    return r;
  }

  librados::ObjectWriteOperation op;
  // 与登记操作一同检查上传仍存在，防止并发中止后重新创建。
  op.assert_exists();
  // 将分段记录更新和版本递增放入同一元对象操作。
  cls_rgw_mp_upload_part_info_update(op, p, info);
  cls_version_inc(op);
  // 等待元对象操作结果，决定是否需要兼容旧集群。
  r = rgw_rados_operate(rctx.dpp, meta_obj_ref.ioctx, meta_obj_ref.obj.oid, std::move(op), rctx.y);
  ldpp_dout(rctx.dpp, 20) << "Update meta: " << meta_obj_ref.obj.oid << " part " << p << " prefix " << info.manifest.get_prefix() << " return " << r << dendl;

  // 仅在不支持新对象类方法时回退到直接更新键值。
  if (r == -EOPNOTSUPP) {
    // New CLS call to update part info is not yet supported. Fall back to the old handling.
    bufferlist bl;
    // 旧路径自行编码完整分段信息并绑定同一个键。
    encode(info, bl);

    map<string, bufferlist> m;
    m[p] = bl;

    // 重新构造操作，仍须检查存在性并递增版本。
    op = librados::ObjectWriteOperation{};
    op.assert_exists(); // detect races with abort
    op.omap_set(m);
    cls_version_inc(op);
    // 以兼容写的结果作为最终登记结果。
    r = rgw_rados_operate(rctx.dpp, meta_obj_ref.ioctx, meta_obj_ref.obj.oid, std::move(op), rctx.y);
  }

  if (r < 0) {
    // 登记超时后仍可能成功，不能删除记录可能引用的分段。
    if (r == -ETIMEDOUT) {
      // The meta_obj_ref write may eventually succeed, clear the set of objects for deletion. if it
      // doesn't ever succeed, we'll orphan any tail objects as if we'd crashed before that write
      writer.clear_written();
    }
    // 元对象消失按上传不存在报告，其他错误原样传回。
    return r == -ENOENT ? -ERR_NO_SUCH_UPLOAD : r;
  }

  // 登记成功且分段头写未取消，才放弃本地回收。
  if (!obj_op.meta.canceled) {
    // on success, clear the set of objects for deletion
    writer.clear_written();
  }
  // 可选输出反映分段头写的取消状态。
  if (pcanceled) {
    *pcanceled = obj_op.meta.canceled;
  }
  return 0;
}

// 追加段首写冲突直接失败，不为同一段另选前缀。
int AppendObjectProcessor::process_first_chunk(bufferlist &&data, rgw::sal::DataProcessor **processor)
{
  // 确认独占创建成功后才把后续数据交给条带处理器。
  int r = writer.write_exclusive(data);
  if (r < 0) {
    return r;
  }
  *processor = &stripe;
  return 0;
}

// 根据已有头状态验证追加位置，确定下一段的编号和物理布局。
int AppendObjectProcessor::prepare(optional_yield y)
{
  RGWObjState *astate = nullptr;
  constexpr bool follow_olh = true;
  // 跟随逻辑头读取当前对象及其清单，读取错误不能当成对象不存在。
  int r = store->get_obj_state(dpp, &obj_ctx, bucket_info, head_obj,
                               &astate, &cur_manifest, follow_olh, y);
  if (r < 0) {
    return r;
  }
  // 保存旧实际长度，同时向调用方提供旧计费长度。
  cur_size = astate->size;
  *cur_accounted_size = astate->accounted_size;
  // 不存在的对象只能从逻辑位置零开始创建。
  if (!astate->exists) {
    if (position != 0) {
      ldpp_dout(dpp, 5) << "ERROR: Append position should be zero" << dendl;
      return -ERR_POSITION_NOT_EQUAL_TO_LENGTH;
    } else {
      // 新对象从第一段开始，分配独立的随机前缀。
      cur_part_num = 1;
      //set the prefix
      char buf[33];
      gen_rand_alphanumeric(store->ctx(), buf, sizeof(buf) - 1);
      string oid_prefix = head_obj.key.name;
      oid_prefix.append(".");
      oid_prefix.append(buf);
      oid_prefix.append("_");
      // 将前缀写入清单，后续追加会沿用它。
      manifest.set_prefix(oid_prefix);
    }
  } else {
    // check whether the object appendable
    // 先查追加段号标记，缺失时拒绝追加普通对象。
    map<string, bufferlist>::iterator iter = astate->attrset.find(RGW_ATTR_APPEND_PART_NUM);
    if (iter == astate->attrset.end()) {
      ldpp_dout(dpp, 5) << "ERROR: The object is not appendable" << dendl;
      return -ERR_OBJECT_NOT_APPENDABLE;
    }
    // an appendable object's manifest starts at part 1. a copy made before
    // the atomic writer dropped the attr has an atomic manifest that starts
    // at part 0, and an append would remove its head data
    // 旧副本可能误带追加标记，缺清单、无规则或首段为零均不可追加。
    if (!cur_manifest || cur_manifest->get_rules().empty() ||
        cur_manifest->get_rules().begin()->second.start_part_num == 0) {
      ldpp_dout(dpp, 5) << "ERROR: The object has no append manifest" << dendl;
      return -ERR_OBJECT_NOT_APPENDABLE;
    }
    // 用户指定的位置要与旧计费长度相等，不能用压缩后的实际长度。
    if (position != *cur_accounted_size) {
      ldpp_dout(dpp, 5) << "ERROR: Append position should be equal to the obj size" << dendl;
      return -ERR_POSITION_NOT_EQUAL_TO_LENGTH;
    }
    try {
      using ceph::decode;
      // 解码上次已提交的段号，损坏时无法安全选择下一段。
      decode(cur_part_num, iter->second);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 5) << "ERROR: failed to decode part num" << dendl;
      return -EIO;
    }
    // 只有成功读出旧编号后才递增。
    cur_part_num++;
    //get the current obj etag
    iter = astate->attrset.find(RGW_ATTR_ETAG);
    // 有旧标签时取摘要部分，剥离引号和段数后缀。
    if (iter != astate->attrset.end()) {
      string s = rgw_string_unquote(iter->second.c_str());
      size_t pos = s.find("-");
      cur_etag = s.substr(0, pos);
    }

    iter = astate->attrset.find(RGW_ATTR_STORAGE_CLASS);
    // 新段沿用旧对象存储类别，缺少属性才回退到标准类别。
    if (iter != astate->attrset.end()) {
      tail_placement_rule.storage_class = iter->second.to_str();
    } else {
      tail_placement_rule.storage_class = RGW_STORAGE_CLASS_STANDARD;
    }
    // 复用原命名空间，同时保留合并后仍会引用的旧尾部。
    manifest.set_prefix(cur_manifest->get_prefix());
    keep_tail = true;
  }
  // 本次清单只描述新段，段号区分同前缀的历史数据。
  manifest.set_multipart_part_rule(store->ctx()->_conf->rgw_obj_stripe_size, cur_part_num);

  // 用选定的规则生成新段起始位置，失败时停止追加。
  r = manifest_gen.create_begin(store->ctx(), &manifest, bucket_info.placement_rule, &tail_placement_rule, head_obj.bucket, head_obj);
  if (r < 0) {
    return r;
  }
  // 解析实际条带后才能查询所在池的写限制。
  rgw_raw_obj stripe_obj = manifest_gen.get_cur_obj(store);

  uint64_t chunk_size = 0;
  // 读取单次写上限，失败时不能决定独占首写大小。
  r = store->get_max_chunk_size(stripe_obj.pool, &chunk_size, dpp);
  if (r < 0) {
    return r;
  }
  // 把新段首条带绑定到写入器，避免触碰旧段。
  r = writer.set_stripe_obj(std::move(stripe_obj));
  if (r < 0) {
    return r;
  }

  uint64_t stripe_size = manifest_gen.cur_stripe_max_size();

  // 首次独占写既不能跨条带，也不能超过池的单次写上限。
  uint64_t max_head_size = std::min(chunk_size, stripe_size);
  set_head_chunk_size(max_head_size);

  // initialize the processors
  // 后续数据分别按块上限和整条带边界切分。
  chunk = ChunkProcessor(&writer, chunk_size);
  stripe = StripeProcessor(&chunk, this, stripe_size);

  return 0;
}

// 追加完成时将新段并入头清单，按新旧总长度更新索引。
int AppendObjectProcessor::complete(
			    size_t accounted_size,
			    const string &etag, ceph::real_time *mtime,
			    ceph::real_time set_mtime, rgw::sal::Attrs& attrs,
			    const std::optional<rgw::cksum::Cksum>& cksum,
			    ceph::real_time delete_at, const char *if_match,
			    const char *if_nomatch,
			    const string *user_data, rgw_zone_set *zones_trace,
			    bool *pcanceled,
			    const req_context& rctx, uint32_t flags)
{
  // 先等新段全部写完，任一错误都会阻止合并。
  int r = writer.drain();
  if (r < 0)
    return r;
  // 新清单以本次实际字节数封口，不包含旧数据。
  const uint64_t actual_size = get_actual_size();
  r = manifest_gen.create_next(actual_size);
  if (r < 0) {
    return r;
  }
  // 在原逻辑头上启用原子更新检查。
  obj_ctx.set_atomic(head_obj, true);
  RGWRados::Object op_target(store, bucket_info, obj_ctx, head_obj);
  //For Append obj, disable versioning
  // 追加路径禁用目标版本控制。
  op_target.set_versioning_disabled(true);
  RGWRados::Object::Write obj_op(&op_target);
  // 存在旧清单时把新布局拼到末尾，首次创建直接使用新清单。
  if (cur_manifest) {
    cur_manifest->append(dpp, manifest, store->svc.zone->get_zonegroup(), store->svc.zone->get_zone_params());
    obj_op.meta.manifest = cur_manifest;
  } else {
    obj_op.meta.manifest = &manifest;
  }
  // 用请求标签标识本次头更新并传递修改时间。
  obj_op.meta.ptag = &unique_tag; /* use req_id as operation tag */
  obj_op.meta.mtime = mtime;
  obj_op.meta.set_mtime = set_mtime;
  // 将对象和桶的所有者分别交给创建路径。
  obj_op.meta.owner = owner;
  obj_op.meta.bucket_owner = bucket_info.owner;
  obj_op.meta.flags = PUT_OBJ_CREATE;
  // 保留调用方给出的到期、索引附加信息及跨区轨迹。
  obj_op.meta.delete_at = delete_at;
  obj_op.meta.user_data = user_data;
  obj_op.meta.zones_trace = zones_trace;
  // 新段改变尾部映射，旧段是否保留由准备阶段决定。
  obj_op.meta.modify_tail = true;
  obj_op.meta.keep_tail = keep_tail;
  // 标明对象仍可追加，并把写入条件传给头写。
  obj_op.meta.appendable = true;
  obj_op.meta.if_match = if_match;
  obj_op.meta.if_nomatch = if_nomatch;
  //Add the append part number
  bufferlist cur_part_num_bl;
  using ceph::encode;
  // 持久化本次段号，下一次追加将据此分配新编号。
  encode(cur_part_num, cur_part_num_bl);
  attrs[RGW_ATTR_APPEND_PART_NUM] = cur_part_num_bl;
  //calculate the etag
  // 有旧摘要时合成新标签，否则沿用传入属性。
  if (!cur_etag.empty()) {
    MD5 hash;
    // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
    hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
    char petag[CEPH_CRYPTO_MD5_DIGESTSIZE];
    char final_etag[CEPH_CRYPTO_MD5_DIGESTSIZE];
    // 按旧摘要、新段摘要的顺序输入二进制值，避免把十六进制文本参与计算。
    hex_to_buf(cur_etag.c_str(), petag, CEPH_CRYPTO_MD5_DIGESTSIZE);
    hash.Update((const unsigned char *)petag, sizeof(petag));
    hex_to_buf(etag.c_str(), petag, CEPH_CRYPTO_MD5_DIGESTSIZE);
    hash.Update((const unsigned char *)petag, sizeof(petag));
    hash.Final((unsigned char *)final_etag);

    bufferlist etag_bl;
    // 将合成摘要转回十六进制并附加当前段号与字符串终止符。
    append_bl(etag_bl, CEPH_CRYPTO_MD5_DIGESTSIZE * 2 + 16, [&](auto iter) {
      iter = buf_to_hex(final_etag, iter);
      iter = fmt::format_to(iter, "-{}", cur_part_num);
      *iter++ = '\0';
      return iter;
    });
    // 用合成标签替换单段标签。
    attrs[RGW_ATTR_ETAG] = std::move(etag_bl);
  }
  // 实际长度与计费长度各自累加，新头提交时使用两种总量。
  r = obj_op.write_meta(actual_size + cur_size,
			accounted_size + *cur_accounted_size,
			attrs, rctx, writer.get_trace(),
			flags & rgw::sal::FLAG_LOG_OP);
  if (r < 0) {
      // 超时后新头可能已经引用新段，解除清理责任并返回错误。
      if (r == -ETIMEDOUT) {
      // The head object write may eventually succeed, clear the set of objects for deletion. if it
      // doesn't ever succeed, we'll orphan any tail objects as if we'd crashed before that write
      writer.clear_written();
    }
    return r;
  }
  // 走到这里若写头被取消，析构仍会清理新段。
  if (!obj_op.meta.canceled) {
    // on success, clear the set of objects for deletion
    writer.clear_written();
  }
  // 可选输出回传取消状态，和返回码分开判断。
  if (pcanceled) {
    *pcanceled = obj_op.meta.canceled;
  }
  // 走到非负返回路径就累加调用方计费计数，包括取消标记为真的情况。
  *cur_accounted_size += accounted_size;

  return 0;
}

} // namespace rgw::putobj
