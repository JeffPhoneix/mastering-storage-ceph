// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

/* This module is intended as a temporary switcher between the "legacy" EC
 * implementation and the "optimized" version. Once we trust the optimized
 * version sufficiently, we can remove both that version and this switcher and
 * make the optimised ec backend interact directly with the optimized backend.
 */

#pragma once

#include "PGBackend.h"
#include "ECBackendL.h"
#include "ECBackend.h"

// 纠删码池由 PGBackend 工厂创建此入口，两个实现共用同一集合和编码插件。
class ECSwitch : public PGBackend
{
  friend class ECRecPred;
  friend class ECReadPred;

  // 池未开启编码优化时由旧版保存读写及恢复状态。
  ECLegacy::ECBackendL legacy;
  // 优化实现另接收共享的区间缓存淘汰队列。
  ECBackend optimized;
  // 保存当前在途操作所属的实现，池标志变化后要等区间清理才能切换。
  bool is_optimized_actual;

public:
  // 同时构造两个后端，后续切换无需重新创建 PGBackend。
  ECSwitch(
    PGBackend::Listener *pg,
    const coll_t &coll,
    ObjectStore::CollectionHandle &ch,
    ObjectStore *store,
    CephContext *cct,
    ceph::ErasureCodeInterfaceRef ec_impl,
    uint64_t stripe_width,
    ECExtentCache::LRU &lru) :
    PGBackend(cct, pg, store, coll, ch),
    legacy(pg, cct, ec_impl, stripe_width, this),
    optimized(pg, cct, ec_impl, stripe_width, this, lru),
    // 初始选择只取决于池的编码优化标志。
    is_optimized_actual(get_parent()->get_pool().allows_ecoptimizations()) {}

  // 正常收发前核对缓存选择与当前池配置一致。
  bool is_optimized() const
  {
    // FIXME: Once we trust this, we can remove this assert, as it adds
    //        function call overhead.
    ceph_assert(is_optimized_actual == get_parent()->get_pool().allows_ecoptimizations());
    return is_optimized_actual;
  }

  /* When switching, we coordinate such that all actions up to on change
   * use the old EC and after on change need the new.  There are a small
   * number of functions here where we need to tolerate the cache being
   * inaccurate. */
  // 区间交接期间沿用原选择，允许新映射中的池标志已经变化。
  bool is_optimized_unchecked() const
  {
    return is_optimized_actual;
  }

  // 可恢复性判断可跨越实现切换，每次调用再选择判定器。
  class ECRecPred : public IsPGRecoverablePredicate
  {
  public:
    // 对等检查可能早于区间清理，此时仍使用原实现判断现有分片能否重建。
    bool operator()(const std::set<pg_shard_t> &have) const override
    {
      if (switcher->is_optimized_unchecked()) {
        return (*optimized)(have);
      }
      return (*legacy)(have);
    }

    // 分别构造两套判定器，避免把初次选择固化到长期持有的谓词中。
    ECRecPred(const ECSwitch *s) :
      IsPGRecoverablePredicate(),
      switcher(s)
    {
      legacy = s->legacy.get_is_recoverable_predicate();
      optimized = s->optimized.get_is_recoverable_predicate();
    }

  private:
    // 借用所属切换器以获取生效中的选择。
    const ECSwitch *switcher;
    // 旧版通过插件判断能否解出全部编码位置。
    std::unique_ptr<ECLegacy::ECBackendL::ECRecPred> legacy;
    // 优化版保留自己的布局判定规则。
    std::unique_ptr<ECBackend::ECRecPred> optimized;
  };

  // 可读性额外依赖本地分片身份，单独保存两种判定器。
  class ECReadPred : public IsPGReadablePredicate
  {
  public:
    // 正常读必须在池标志和当前实现一致时判定。
    bool operator()(const std::set<pg_shard_t> &have) const override
    {
      if (switcher->is_optimized()) {
        return (*optimized)(have);
      }
      return (*legacy)(have);
    }

    // 将同一个本地位置交给两套实现，供其检查可读条件。
    ECReadPred(const ECSwitch *s) :
      IsPGReadablePredicate(),
      switcher(s)
    {
      legacy = s->legacy.get_is_readable_predicate(
        s->get_parent()->whoami_shard());
      optimized = s->optimized.get_is_readable_predicate(
        s->get_parent()->whoami_shard());
    }

  private:
    // 每次判读都回查所属后端的当前选择。
    const ECSwitch *switcher;
    // 旧版要求本地位置在可用集合中。
    std::unique_ptr<ECLegacy::ECBackendL::ECReadPred> legacy;
    // 优化版按自身分片布局判断可读性。
    std::unique_ptr<ECBackend::ECReadPred> optimized;
  };

  // 为本批恢复分配实现专用句柄，追加和执行须沿用同一实现。
  RecoveryHandle *open_recovery_op() override
  {
    if (is_optimized()) {
      return optimized.open_recovery_op();
    }
    return legacy.open_recovery_op();
  }

  // 交回句柄并按指定优先级启动批次，旧版在分发后释放句柄。
  void run_recovery_op(RecoveryHandle *h, int priority) override
  {
    if (is_optimized()) {
      return optimized.run_recovery_op(h, priority);
    }
    return legacy.run_recovery_op(h, priority);
  }

  // 将目标版本及可用的快照上下文加入当前恢复批次。
  int recover_object(const hobject_t &hoid, eversion_t v, ObjectContextRef head,
                     ObjectContextRef obc, RecoveryHandle *h) override
  {
    if (is_optimized()) {
      return optimized.recover_object(hoid, v, head, obc, h);
    }
    return legacy.recover_object(hoid, v, head, obc, h);
  }

  // PG 尚未激活时由当前实现决定能否提前消费该请求。
  bool can_handle_while_inactive(OpRequestRef op) override
  {
    if (is_optimized()) {
      return optimized.can_handle_while_inactive(op);
    }
    return legacy.can_handle_while_inactive(op);
  }

  // 先让持有在途状态的后端尝试识别消息。
  bool _handle_message(OpRequestRef op) override
  {
    bool r;
    if (is_optimized_unchecked()) {
      r = optimized._handle_message(op);
    }
    else {
      r = legacy._handle_message(op);
    }

    // 只有实际消费的消息才要求池配置已与处理方一致。
    if (r) {
      // Call to use the assert in here.
      is_optimized();
    }

    return r;
  }

  // 按持有读请求的实现剔除新映射中下线的来源。
  void check_recovery_sources(const OSDMapRef &osdmap) override
  {
    if (is_optimized_unchecked()) {
      return optimized.check_recovery_sources(osdmap);
    }
    return legacy.check_recovery_sources(osdmap);
  }

  // 先清理原实现，再允许新请求进入优化实现。
  void on_change() override
  {
    // 此时直接查新池标志可能漏清旧流水线的在途请求。
    if (is_optimized_unchecked()) {
      optimized.on_change();
    }
    else {
      legacy.on_change();
    }

    // 未开启优化的池可在此边界升级。
    if (!is_optimized_actual)
      is_optimized_actual = get_parent()->get_pool().allows_ecoptimizations();
    else
      // 已开启后不允许在这里退回旧版。
      ceph_assert(get_parent()->get_pool().allows_ecoptimizations());
  }

  // 清空当前持有的恢复记录，即使映射已经先行更新。
  void clear_recovery_state() override
  {
    if (is_optimized_unchecked()) {
      optimized.clear_recovery_state();
    }
    else {
      legacy.clear_recovery_state();
    }
  }

  // 按对象撤销原实现的恢复状态，迟到的回包仍可能到达。
  void cancel_recovery_op(const hobject_t &soid) override
  {
    if (is_optimized_unchecked()) {
      optimized.cancel_recovery_op(soid);
    }
    else {
      legacy.cancel_recovery_op(soid);
    }
  }

  // 向调用方交付随切换器动态选路的可恢复性谓词。
  IsPGRecoverablePredicate *get_is_recoverable_predicate() const override
  {
    return new ECRecPred(this);
  }

  // 构造带本地分片身份的可读性谓词。
  IsPGReadablePredicate *get_is_readable_predicate() const override
  {
    return new ECReadPred(this);
  }

  void dump_recovery_info(ceph::Formatter *f) const override
  {
    if (is_optimized()) {
      optimized.dump_recovery_info(f);
    }
    else {
      legacy.dump_recovery_info(f);
    }
  }

  // 将事务、日志和全体提交回调交给唯一选中的写流水线。
  void submit_transaction(const hobject_t &hoid,
                          const object_stat_sum_t &delta_stats,
                          const eversion_t &at_version,
                          PGTransactionUPtr &&t, const eversion_t &trim_to,
                          const eversion_t &pg_committed_to,
                          std::vector<pg_log_entry_t> &&log_entries,
                          std::optional<pg_hit_set_history_t> &hset_history,
                          Context *on_all_commit,
                          ceph_tid_t tid, osd_reqid_t reqid,
                          OpRequestRef op) override
  {
    if (is_optimized()) {
      // 优化版按实际派发的子写计数，队首写还要等缓存操作结束才能交付提交回调。
      optimized.submit_transaction(hoid, delta_stats,
                                   at_version, std::move(t), trim_to,
                                   pg_committed_to,
                                   std::move(log_entries), hset_history,
                                   on_all_commit, tid, reqid, op);
    }
    else {
      // 旧版按目标分别等待应用和提交确认，只收到日志和空事务的目标也计入等待。
      legacy.submit_transaction(hoid, delta_stats,
                                at_version, std::move(t), trim_to,
                                pg_committed_to,
                                std::move(log_entries), hset_history,
                                on_all_commit, tid, reqid, op);
    }
  }

  // 按当前实现的写入顺序执行回调，旧版可在尚未收齐提交确认时执行。
  void call_write_ordered(std::function<void()> &&cb) override
  {
    if (is_optimized()) {
      optimized.call_write_ordered(std::move(cb));
    }
    else {
      legacy.call_write_ordered(std::move(cb));
    }
  }

  // 单区间同步读需要优化实现和可挂起的协程上下文。
  int objects_read_sync(const hobject_t &hoid, uint64_t off, uint64_t len,
                        uint32_t op_flags, ceph::buffer::list *bl, uint64_t object_size,
                        std::optional<CoroHandles> coro) override
  {
    // Sync reads are only supported in FastEC, and from a coroutine
    // 任一条件缺失都向上层返回不支持。
    if (!is_optimized() || !coro.has_value()) {
      return -EOPNOTSUPP;
    }

    // 将逻辑字节范围包装成单项请求，结果直接写入调用者的缓冲区。
    ec_align_t align{off, len, op_flags};
    std::list<std::pair<ec_align_t, std::pair<bufferlist*, Context*>>> to_read;
    to_read.push_back({ align, { bl, nullptr } });
    return optimized.objects_read_sync(hoid, object_size, to_read, *coro);
  }

  // 本地读取仅开放给优化实现，旧版返回不支持。
  int objects_read_local(const hobject_t &hoid, uint64_t off, uint64_t len,
                      uint32_t op_flags, ceph::buffer::list *bl) override
  {
    if (is_optimized()) {
      return optimized.objects_read_local(hoid, off, len, op_flags, bl);
    }
    return -EOPNOTSUPP;
  }

  // 调用同步向量读前须确认已启用优化，旧版误入会中止。
  int objects_readv_sync(const hobject_t &hoid,
     std::map<uint64_t, uint64_t>& m,
     uint32_t op_flags,
     ceph::buffer::list *bl) override
  {
    if (is_optimized()) {
      return optimized.objects_readv_sync(hoid, m, op_flags, bl);
    }
    ceph_abort_msg("Sync reads legacy EC");
  }

  // 仅优化布局支持判断逻辑范围能否在本地直读。
  bool is_direct_read_local(uint64_t off, uint64_t len) override {
    if (is_optimized()) {
      return optimized.is_direct_read_local(off, len);
    }
    ceph_abort_msg("Direct reads legacy EC");
  }

  // 直读前将逻辑偏移和长度换算为目标分片的字节范围。
  std::pair<uint64_t, uint64_t> extent_to_shard_extent(
    uint64_t off, uint64_t len) override {
    if (is_optimized()) {
      return optimized.extent_to_shard_extent(off, len);
    }
    ceph_abort_msg("Extent conversion not supported in legacy EC");
  }

  // 异步读在两种实现中均可用，快速读标志只随请求传递。
  void objects_read_async(
    const hobject_t &hoid,
    uint64_t object_size,
    const std::list<std::pair<ec_align_t,
                              std::pair<ceph::buffer::list*, Context*>>> &
    to_read,
    Context *on_complete, bool fast_read = false) override
  {
    // 优化版取得对象大小和各区间的结果接收位置。
    if (is_optimized()) {
      optimized.objects_read_async(hoid, object_size, to_read, on_complete,
                                   fast_read);
    }
    // 旧版走异步重建，按原请求范围裁剪后逐项完成。
    else {
      legacy.objects_read_async(hoid, object_size, to_read, on_complete,
                                fast_read);
    }
  }

  // 由当前后端声明能否自动修复校验发现的不一致。
  bool auto_repair_supported() const override
  {
    if (is_optimized()) {
      return optimized.auto_repair_supported();
    }
    return legacy.auto_repair_supported();
  }

  // 计算分片落盘字节数时，优化实现还需识别旧格式对象。
  uint64_t be_get_ondisk_size(uint64_t logical_size,
                              shard_id_t shard_id,
                              bool object_is_legacy_ec) const final {
    if (is_optimized())
    {
      return optimized.be_get_ondisk_size(logical_size, shard_id, object_is_legacy_ec);
    }
    // 旧布局各分片等长，只需逻辑大小。
    return legacy.be_get_ondisk_size(logical_size);
  }

  // 深度校验沿当前布局解释本地分片并保留分步扫描进度。
  int be_deep_scrub(
      const Scrub::ScrubCounterSet &io_counters,
      const hobject_t &oid, ScrubMap &map, ScrubMapBuilder &pos,
      ScrubMap::object &o) override
  {
    if (is_optimized()) {
      return optimized.be_deep_scrub(io_counters, oid, map, pos, o);
    }
    return legacy.be_deep_scrub(io_counters, oid, map, pos, o);
  }

  // 查询每条带中的数据块数，换算逻辑大小时不计校验块。
  unsigned get_ec_data_chunk_count() const override
  {
    if (is_optimized()) {
      return optimized.get_ec_data_chunk_count();
    }
    return legacy.get_ec_data_chunk_count();
  }

  // 返回每条带在单个分片上占用的块字节数。
  int get_ec_stripe_chunk_size() const override
  {
    if (is_optimized()) {
      return optimized.get_ec_stripe_chunk_size();
    }
    return legacy.get_ec_stripe_chunk_size();
  }

  // 查询是否支持在编解码过程中处理校验和。
  bool get_ec_supports_crc_encode_decode() const override {
    if (is_optimized()) {
      return optimized.get_ec_supports_crc_encode_decode();
    }
    return legacy.get_ec_supports_crc_encode_decode();
  }

  // 此能力仅供优化接口使用，旧版返回假仍可走自身的恢复解码。
  bool ec_can_decode(const shard_id_set &available_shards) const override {
    if (is_optimized()) {
      return optimized.ec_can_decode(available_shards);
    }

    return false;
  }

  // 按当前服务集合生成分片数据，调用前必须确认支持优化接口。
  shard_id_map<bufferlist> ec_encode_acting_set(
      const bufferlist &in_bl) const override {
    if (is_optimized()) {
      return optimized.ec_encode_acting_set(in_bl);
    }

    ceph_abort_msg("This interface is not supported by legacy EC");
    return {0};
  }

  // 以给定块大小从服务集合的分片缓冲区解码，旧版不可调用。
  shard_id_map<bufferlist> ec_decode_acting_set(
      const shard_id_map<bufferlist> &shard_map,
      int chunk_size) const override {
    if (is_optimized()) {
      return optimized.ec_decode_acting_set(shard_map, chunk_size);
    }

    ceph_abort_msg("This interface is not supported by legacy EC");
    return {0};
  }

  // 返回优化版条带描述，旧版持有不同类型的布局信息。
  ECUtil::stripe_info_t ec_get_sinfo() const {
    if (is_optimized()) {
      return optimized.ec_get_sinfo();
    }

    ceph_abort_msg("This interface is not supported by legacy EC");
    return {0, 0, 0};
  }

  // 对外读取属性时先取原始值，再由当前实现剔除内部哈希键。
  int objects_get_attrs(
    const hobject_t &hoid,
    std::map<std::string, ceph::buffer::list, std::less<>> *out) override
  {
    // call from parents -- get raw attrs, without any filtering for hinfo
    int r = PGBackend::objects_get_attrs(hoid, out);
    // 存储读取失败时原样返回错误，避免过滤不完整的属性集。
    if (r < 0)
      return r;
    if (is_optimized()) {
      return optimized.objects_get_attrs(hoid, out);
    }
    return legacy.objects_get_attrs(hoid, out);
  }

  // 旧版校验和恢复需要原始哈希属性，直接调用基类绕开过滤。
  int objects_get_attrs_with_hinfo(
    const hobject_t &hoid,
    std::map<std::string, ceph::buffer::list, std::less<>> *out)
  {
    // call from parents -- get raw attrs, without any filtering for hinfo
    return PGBackend::objects_get_attrs(hoid, out);
  }

  // 换算分片大小时仅优化布局需要给出具体分片号。
  uint64_t
  object_size_to_shard_size(const uint64_t size, shard_id_t shard) const override
  {
    if (is_optimized()) {
      return optimized.object_size_to_shard_size(size, shard);
    }
    return legacy.object_size_to_shard_size(size);
    // All shards are the same size.
  }
  // 旧版没有优化布局中的非主分片标记，统一返回假。
  bool get_is_nonprimary_shard(shard_id_t shard) const final {
    if (is_optimized()) {
      return optimized.get_is_nonprimary_shard(shard);
    }
    return false;
  }
  // 上层按此结果决定是否要求旧版哈希元数据。
  bool get_is_hinfo_required() const final {
    return !is_optimized();
  }
  // 对外报告经池标志核验的生效实现。
  bool get_is_ec_optimized() const final {
    return is_optimized();
  }
  // 仅优化后端维护需要按条目移除的对象映射日志。
  bool remove_ec_omap_journal_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry) override {
    ceph_assert(is_optimized());
    return optimized.remove_ec_omap_journal_entry(hoid, entry);
  }

  // 从优化后端的对象映射日志查询代次和丢失标记，无记录时返回无代次及假值。
  std::pair<gen_t, bool> omap_get_generation(const hobject_t &hoid) override {
    ceph_assert(is_optimized());
    return optimized.omap_get_generation(hoid);
  }

  // 按版本裁剪优化后端记录的对象映射删除操作。
  void omap_trim_delete_from_journal(const hobject_t &hoid, const version_t version) override {
    ceph_assert(is_optimized());
    optimized.omap_trim_delete_from_journal(hoid, version);
  }

  // 旧版直接遍历存储，优化版还需合并日志中尚未反映到存储的更新。
  int omap_iterate (
    ObjectStore::CollectionHandle &c_, ///< [in] collection
    const ghobject_t &oid, ///< [in] object
    const ObjectStore::omap_iter_seek_t &start_from,
    ///^ [in] where the iterator should point to at the beginning
    const OmapIterFunction &f ///< [in] function to call for each key/value pair
  ) override {
    if (!is_optimized()) {
      return store->omap_iterate(c_, oid, start_from, f);
    }
    return optimized.omap_iterate(c_, oid, start_from, f, store);
  }

  // 按键取值时，优化版通过日志修正底层查询结果。
  int omap_get_values(
    ObjectStore::CollectionHandle &c_, ///< [in] collection
    const ghobject_t &oid, ///< [in] object
    const std::set<std::string> &keys, ///< [in] keys to get
    std::map<std::string, ceph::buffer::list> *out ///< [out] returned key/values
  ) override {
    if (!is_optimized()) {
      return store->omap_get_values(c_, oid, keys, out);
    }
    return optimized.omap_get_values(c_, oid, keys, out, store);
  }

  // 读取映射头时将允许返回输入输出错误的选择透传到底层。
  int omap_get_header(
    ObjectStore::CollectionHandle &c_, ///< [in] Collection containing oid
    const ghobject_t &oid, ///< [in] Object containing omap
    ceph::buffer::list *header, ///< [out] omap header
    bool allow_eio ///< [in] don't assert on eio
  ) override {
    if (!is_optimized()) {
      return store->omap_get_header(c_, oid, header, allow_eio);
    }
    return optimized.omap_get_header(c_, oid, header, allow_eio, store);
  }

  // 读取完整映射时由优化实现协调日志与存储中的键值。
  int omap_get(
    ObjectStore::CollectionHandle &c_, ///< [in] Collection containing oid
    const ghobject_t &oid, ///< [in] Object containing omap
    ceph::buffer::list *header, ///< [out] omap header
    std::map<std::string, ceph::buffer::list> *out /// < [out] Key to value map
  ) override {
    if (!is_optimized()) {
      return store->omap_get(c_, oid, header, out);
    }
    return optimized.omap_get(c_, oid, header, out, store);
  }

  // 检查键是否存在时也需按当前实现返回可见的键集合。
  int omap_check_keys(
    ObjectStore::CollectionHandle &c_, ///< [in] Collection containing oid
    const ghobject_t &oid, ///< [in] Object containing omap
    const std::set<std::string> &keys, ///< [in] Keys to check
    std::set<std::string> *out ///< [out] Subset of keys defined on oid
  ) override {
    if (!is_optimized()) {
      return store->omap_check_keys(c_, oid, keys, out);
    }
    return optimized.omap_check_keys(c_, oid, keys, out, store);
  }
};
