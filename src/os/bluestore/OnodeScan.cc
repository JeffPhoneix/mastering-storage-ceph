// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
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
#include "BlueStore.h"
#include "BlueStore_objects.h"
#include "BlueStore_inlines.h"
#include "common/pretty_binary.h"
#include "simple_bitmap.h"
#include "common/debug.h"
using namespace std;
using namespace bluestore;

#undef dout_prefix
#define dout_prefix *_dout << "bs.onode_scan "
#undef dout_context
#define dout_context cct
#define dout_subsys ceph_subsys_bluestore

// 用代号标记本轮见过的压缩 Blob，切换对象或分片时可复用整张表。
struct bool_vector_t {
  // 零留给尚未写入的槽位，不能作为有效代号。
  static constexpr uint8_t null_gen = 0;
  // 下标是解码后的编号，槽内只保存最近一次标记它的代号。
  std::vector<uint8_t> gen_markers;
  // 从一开始，避免新扩出的零值槽位被误判为命中。
  uint8_t current_gen = 1;
  // 仅在读到压缩 Blob 的定义时登记编号。
  void mark(uint32_t pos) {
    // 编号可能稀疏，首次越界时为后续编号多留约四分之一的空间。
    if (gen_markers.size() <= pos) {
      gen_markers.resize(pos * 5 / 4 + 1);
    }
    // 旧代号可直接覆盖，无需逐项撤销上一轮的标记。
    gen_markers[pos] = current_gen;
  }
  // 越界或代号过期都表示本轮未登记为压缩。
  bool check(uint32_t pos) {
    return pos < gen_markers.size() && gen_markers[pos] == current_gen;
  }
  // 递增代号让上轮标记一起失效。
  void reset() {
    current_gen++;
    // 八位代号回绕时必须清表，否则再次使用一会命中历史记录。
    if (current_gen == null_gen) {
      // visited all possible generation markers, we need to clear table
      memset(gen_markers.data(), null_gen, gen_markers.size());
      // 清空后跳过与空槽相同的零代号。
      current_gen++; // step out of invalid generation
    }
  }
};

// 解码时直接统计对象引用和设备占用，省去构建完整的内存 ExtentMap。
class Decoder_AllocationsAndStatFS : public ExtentMap::ExtentDecoder {
  // 借用所属存储实例取得解码上下文。
  BlueStore &store;
  // 每个工作线程独立累加计数和各池用量。
  read_alloc_stats_t &stats;
  // 各线程共享设备占用位图，重叠区间由原子置位去重。
  SimpleBitmap &sbmap;
  // 最小分配单元的以二为底的对数，用于字节和位号之间的换算。
  uint8_t min_alloc_size_order;
  // 单条逻辑映射的暂存区，下一次回调会覆盖它。
  Extent extent;
  // 当前主键对应的对象，用于识别后续分片的归属。
  ghobject_t oid;
  // 切换对象时绑定到线程内的逻辑池统计项。
  volatile_statfs *per_pool_statfs = nullptr;
  // 局部引用按分片内首次定义该 Blob 的映射序号查压缩标记。
  bool_vector_t is_local_blob_compressed;
  // 跨分片引用按对象内的 Blob 编号查压缩标记。
  bool_vector_t is_spanning_blob_compressed;
  // 只复用一个无集合归属的解码对象，后续引用依靠标记表。
  BlobRef blob = new Blob(nullptr);

  // 新定义走物理占用统计，单纯的编号引用不再走这里。
  void _consume_new_blob(bool spanning, uint64_t extent_no, uint64_t sbid, BlobRef b);

protected:
  // 按编码版本推进游标，返回值只供当前定义使用。
  BlobRef decode_create_blob(
  bptr_c_it_t& p, __u8 struct_v, uint64_t* sbid, bool include_ref_map, Collection* c) override;
  // 引用已有定义时按编号补记逻辑长度。
  void consume_blobid(Extent *, bool spanning, uint64_t blobid) override;
  // 局部定义随第一条引用一起出现，两种长度都要统计。
  void consume_blob(Extent *le, uint64_t extent_no, uint64_t sbid, BlobRef b) override;
  // 跨分片定义先于引用出现，此时还没有逻辑映射长度。
  void consume_spanning_blob(uint64_t sbid, BlobRef b) override;
  // 为解码器提供干净的暂存区，计数发生在单条解码完成前。
  Extent *get_next_extent() override {
    ++stats.extent_count;
    extent = Extent();
    return &extent;
  }
  // 回调已提取所需信息，无需把暂存地址插入映射树。
  void add_extent(Extent *) override {}

public:
  // 将线程私有统计与全局位图绑定到同一段键范围的解码器。
  Decoder_AllocationsAndStatFS(
    BlueStore &_store,
    read_alloc_stats_t &_stats,
    SimpleBitmap &_sbmap,
    uint8_t _min_alloc_size_order)
    : store(_store), stats(_stats), sbmap(_sbmap), min_alloc_size_order(_min_alloc_size_order) {}
  // 供扫描器核对分片键解析出的对象身份。
  const ghobject_t &get_oid() const { return oid; }
  // 主键切换时重置两类编号并选择记账的池。
  void reset(const ghobject_t _oid, volatile_statfs *_per_pool_statfs);
  // 分片切换只淘汰局部编号。
  void reset_new_shard();
};

// 复用 Blob 时立即消费本次解码结果，避免后一次解码覆盖仍需引用的属性。
BlueStore::BlobRef Decoder_AllocationsAndStatFS::decode_create_blob(
  bptr_c_it_t& p,
  __u8 struct_v,
  uint64_t* sbid,
  bool include_ref_map,
  Collection* c) {
  // reuse same blob all over
  // 跳过校验和数据的解码，仍按格式读共享编号及跨分片定义携带的引用表。
  blob->decode<false>(p, struct_v, sbid, include_ref_map, c);
  return blob;
}

// 按物理块首次置位的结果归集分配量，共享编号本身不参与去重。
void Decoder_AllocationsAndStatFS::_consume_new_blob(
  bool spanning,
  uint64_t extent_no,
  uint64_t sbid,
  BlobRef b)
{
  [[maybe_unused]] auto cct = store.cct;
  // 进入定义回调前必须已经从主键取得对象和池统计项。
  ceph_assert(per_pool_statfs);
  ceph_assert(oid != ghobject_t());

  auto &blob = b->get_blob();
  bool compressed = blob.is_compressed();
  // 两类编号可以取相同数值，必须分别登记。
  if(spanning) {
    dout(20) << __func__ << " spanning " << b->id << dendl;
    // 跨分片编号由对象头给出，负值不能用作表下标。
    ceph_assert(b->id >= 0);
    // 只为压缩定义写标记，后续分片仍可按该编号查询。
    if (compressed) {
      is_spanning_blob_compressed.mark(b->id);
    }
    // 每个跨分片定义计一次，与引用次数无关。
    ++stats.spanning_blob_count;
  } else {
    dout(20) << __func__ << " local " << extent_no << dendl;
    // 局部编号取首次携带定义的逻辑映射序号。
    if (compressed) {
      is_local_blob_compressed.mark(extent_no);
    }
  }

  // 累计本线程首次标出的最小分配单元数。
  uint64_t new_marked_allocations = 0;
  // 一个 Blob 可分散在多段设备空间，逐段排除无物理地址的空洞。
  for (auto &pe : blob.get_extents()) {
    if (pe.offset != bluestore_pextent_t::INVALID_OFFSET) {
      // 将字节范围换成位范围，原子置位只返回本次从零变一的位数。
      new_marked_allocations += sbmap.set_atomic(
        pe.offset >> min_alloc_size_order, pe.length >> min_alloc_size_order);
    }
  }
  // 还原为字节后计入池的物理用量，其他引用已标记的块不再累加。
  per_pool_statfs->allocated() += new_marked_allocations
                                  << min_alloc_size_order;
  // 压缩分配量沿用去重后的块数，载荷长度则按本次定义单独累计。
  if (compressed) {
    per_pool_statfs->compressed_allocated() +=
        new_marked_allocations << min_alloc_size_order;
    // 有效压缩数据的字节数不包含分配对齐产生的余量。
    per_pool_statfs->compressed() += blob.get_compressed_payload_length();
    ++stats.compressed_blob_count;
  }
}

// 编号引用复用已标记的物理空间，但每条逻辑映射仍有自己的长度。
void Decoder_AllocationsAndStatFS::consume_blobid(
  Extent* le, bool spanning, uint64_t blobid)
{
  [[maybe_unused]] auto cct = store.cct;
  dout(20) << __func__ << " " << spanning << " " << blobid << dendl;
  // 按引用的作用域选择标记表，不能从复用的 Blob 读取旧属性。
  auto& vec = spanning ? is_spanning_blob_compressed : is_local_blob_compressed;
  // 每次引用都给逻辑存储量增加本段的字节数。
  per_pool_statfs->stored() += le->length;
  // 命中压缩标记时，本段长度也属于压缩前的逻辑数据量。
  if (vec.check(blobid)) {
    per_pool_statfs->compressed_original() += le->length;
  }
}

// 首条局部映射同时提供 Blob 定义和本次引用的逻辑长度。
void Decoder_AllocationsAndStatFS::consume_blob(
  Extent* le, uint64_t extent_no, uint64_t sbid, BlobRef b)
{
  // 先登记局部编号并统计物理范围，供后续仅含编号的映射查询。
  _consume_new_blob(false, extent_no, sbid, b);
  per_pool_statfs->stored() += le->length;
  // 当前定义还在暂存对象中，可直接判断是否累计压缩前长度。
  if (b->get_blob().is_compressed()) {
    per_pool_statfs->compressed_original() += le->length;
  }
}

// 只登记对象头中的跨分片定义，逻辑用量留给各分片的编号引用。
void Decoder_AllocationsAndStatFS::consume_spanning_blob(
  uint64_t sbid, BlobRef b)
{
  // 跨分片分支使用 Blob 自带的编号，传入的局部序号零不参与索引。
  _consume_new_blob(true, 0/*doesn't matter*/, sbid, b);
}

// 新对象可以复用上个对象的所有编号，两个作用域都要换代。
void Decoder_AllocationsAndStatFS::reset(
  const ghobject_t _oid, volatile_statfs* _per_pool_statfs)
{
  // 先保存对象身份及其池统计地址，再接收对象头的定义回调。
  oid = _oid;
  per_pool_statfs = _per_pool_statfs;
  is_local_blob_compressed.reset();
  is_spanning_blob_compressed.reset();
}

// 每次 decode_some 都从序号零开始，跨分片定义则继续沿用。
void Decoder_AllocationsAndStatFS::reset_new_shard() {
  is_local_blob_compressed.reset();
}


// 按对象主键分派扫描范围，允许同一对象的尾部分片越过范围上界。
class BlueStore::OnodeScanMT {
  // 工作线程通过存储实例访问同一个键值库和恢复配置。
  BlueStore& store;
  // 位图由启动恢复流程持有，直到所有线程退出才读取空闲段。
  SimpleBitmap *sbmap;
  // 汇总目标由调度线程在回收各工作线程后更新。
  read_alloc_stats_t& stats;
  // 启动线程前一次性生成的左闭右开键范围。
  vector<KeyValueDB::keyrange_t> chunks;
  // 下一段尚未领取的范围下标。
  uint32_t chunk_pos = 0;
  // 已上报的键值对数，包含分片键。
  uint64_t total = 0;
  // 每跨过一百万条记录输出一次进度。
  uint64_t interval = 1'000'000;
  // 保护领段游标和累计进度，扫描数据库期间不持有此锁。
  ceph::mutex lock = ceph::make_mutex("BlueStore::OnodeScanMT::lock");
  // 合并各线程自上次上报以来的增量。
  void report_progress(uint32_t thread_no, uint64_t no_completed) {
    auto &cct = store.cct;
    // 在同一临界区判断是否跨过进度阈值并累加，避免并发上报丢数。
    std::lock_guard l(lock);
    if (total / interval != (total + no_completed) / interval) {
      dout(5) << __func__ << " processed objects count = "
        << (total + no_completed) / interval * interval << dendl;
    }
    total += no_completed;
  }

  // 复制下一段边界并推进游标，返回假表示没有剩余范围。
  bool ask_for_work(
    string& start_key,
    string& upper_bound_key) {
    // 取边界和推进下标必须互斥，否则两个线程可能重复统计同一对象。
    std::lock_guard l(lock);
    // 只在还有未领取的范围时写出两个边界。
    if (chunk_pos < chunks.size()) {
      start_key = chunks[chunk_pos].first_key;
      upper_bound_key = chunks[chunk_pos].upper_bound;
      // 释放锁前完成领取，实际扫描由调用者在锁外执行。
      chunk_pos++;
      return true;
    } else {
      return false;
    }
  }

  // 从范围内首个对象主键开始，读完最后一个归本段负责的对象。
  int scan_onodes_range(
    read_alloc_stats_t& stats,
    const string& start_key,
    const string& upper_bound_key)
  {
    auto& db = store.db;
    auto& cct = store.cct;
    // 每段单独创建对象前缀迭代器，全量遍历时请求不填充缓存。
    auto it = db->get_iterator(PREFIX_OBJ, KeyValueDB::ITERATOR_NOCACHE);
    // 无法创建迭代器时退出本段，工作线程未汇总这个错误码。
    if (!it) {
      derr << "failed getting onode's iterator" << dendl;
      return -ENOENT;
    }

    // 进度按走过的键计数，与成功解码的对象数分开。
    uint64_t kv_count = 0;
    uint64_t last_completed = 0;
    uint64_t count_interval = 100'000;
    // 当前范围独享编号表，统计则继续累加到同一线程的结果中。
    Decoder_AllocationsAndStatFS edecoder(store, stats, *sbmap,
                                          store.min_alloc_size_order);
    // Same gating as read_allocation_from_onodes: only read-only fsck may
    // tolerate an undecodable onode here.
    // 主记录完整解码后才能用它的上下文解释后续分片。
    bool current_onode_valid = false;
    // 仅在配置和只读检查策略都允许时容忍解码损坏。
    const bool tolerate = store._alloc_recovery_tolerates_corruption();
    // 定位到不小于起点的第一条键，切分点可能恰好落在对象内部。
    it->lower_bound(start_key);
    // skip to first key that is beginning of Onode
    // 开头的分片由持有其主键的前一段负责。
    while (it->valid() && is_extent_shard_key(it->key())) {
      it->next();
    }
    // iterate over all onodes in requested range
    // 每轮前进一条键，跳过坏记录时也会推进迭代器。
    for (; it->valid(); it->next(), kv_count++) {
      // 每十万条上报一次增量，减少多个线程争用进度锁的次数。
      if (kv_count && (kv_count % count_interval == 0)) {
        report_progress(0, kv_count - last_completed);
        last_completed = kv_count;
      }
      auto key = it->key();
      auto okey = key;
      dout(20) << __func__ << " decode onode " << pretty_binary_string(key) << dendl;
      ghobject_t oid;
      // 仅在主键处判断上界，避免把分片交给缺少对象头的下一个线程。
      if (!is_extent_shard_key(it->key())) {
        // 等于上界的主键已归下一段负责。
        if (it->key() >= upper_bound_key) {
          // Drag iteration after upper bound until new onode is found.
          break;
        }
        // 从主键提取对象身份，以便选择逻辑池和核对分片。
        int r = get_key_object(okey, &oid);
        // 此路径记录坏键后继续扫描，不向调度线程返回键解析错误。
        if (r != 0) {
          derr << __func__
               << " failed to decode onode key = " << pretty_binary_string(okey)
               << dendl;
          continue;
        }
        // 切换到本线程对应池的统计项，并淘汰前一对象的编号。
        edecoder.reset(oid,
                       &stats.actual_pool_vstatfs[oid.hobj.get_logical_pool()]);
        // 先撤销有效标记，防止主记录解码中断后仍接收它的分片。
        current_onode_valid = false;
        try {
          // 守卫在当前作用域按容错策略切换解码断言的异常行为。
          bluestore_decode::throwing_guard g(tolerate);
          Onode dummy_on(cct);
          // 按分段配置解码临时对象，先处理跨分片定义，无外部分片时再读内联映射。
          Onode::decode_raw(
            &dummy_on,
            it->value(),
            edecoder,
            store.segment_size != 0);
          // 完整返回后才允许后续分片引用该对象，并计入成功对象数。
          current_onode_valid = true;
          ++stats.onode_count;
        } catch (const ceph::buffer::error& e) {
          // 严格模式继续抛出异常，容错模式跳过本对象且不回滚已发生的回调。
          if (!tolerate) { throw; }
          // 跨线程累计跳过的主记录数，分片失败不计入此项。
          ++store.alloc_recovery_skipped_onodes;
          derr << __func__ << " skipping undecodable onode "
              << pretty_binary_string(key) << ": " << e.what() << dendl;
          continue;
        }
      } else {
        // 切换分片时保留从对象头读出的跨分片压缩标记。
        edecoder.reset_new_shard();
        uint32_t offset;
        // 拆出主键和分片偏移，确定归属只需要主键。
        int r = get_key_extent_shard(key, &okey, &offset);
        // 分片键格式异常时跳过此条，继续寻找下一条可解码记录。
        if (r != 0) {
          derr << __func__
              << " failed to decode extent shard key= " << pretty_binary_string(key) << dendl;
          continue;
        }
        // 从拆出的主键复原对象身份，不能只靠键排序推定归属。
        r = get_key_object(okey, &oid);
        // 无法识别所属对象时不把分片记入当前池。
        if (r != 0) {
          derr << __func__
              << " failed to decode onode key= "
              << pretty_binary_string(okey)
              << " from extent key= "
              << pretty_binary_string(key) << dendl;
          continue;
        }
        // 主记录缺失、解码失败或对象不匹配时都不能沿用当前编号表。
        if (!current_onode_valid || oid != edecoder.get_oid()) {
          derr << __func__ << " skipping extent shard "
              << pretty_binary_string(key)
              << " without a valid current onode" << dendl;
          continue;
        }
        try {
          // 分片解码单独限定异常策略，退出作用域后恢复原状态。
          bluestore_decode::throwing_guard g(tolerate);
          // 扫描不挂接集合，直接把分片值中的映射交给统计回调。
          edecoder.decode_some(it->value(), nullptr);
          // 分片整体通过解码检查才计入成功数。
          ++stats.shard_count;
        } catch (const ceph::buffer::error& e) {
          // 容错跳过单个坏分片时保留主记录，后续分片仍可尝试解码。
          if (!tolerate) { throw; }
          derr << __func__ << " skipping undecodable extent shard "
              << pretty_binary_string(key) << ": " << e.what() << dendl;
          continue;
        }
      }
    }
    // 补报不足一个上报周期的尾部记录。
    report_progress(0, kv_count - last_completed);
    return 0;
  }

  // 工作线程反复领取范围，跨范围保留自己的累计统计。
  void scanner_thread(
    uint32_t thread_no,
    read_alloc_stats_t& stats)
  {
    [[maybe_unused]] auto& cct = store.cct;
    string start_key;
    string upper_bound_key;
    // 先领段再扫描，较早完成的线程可继续领取余下范围。
    while(ask_for_work(start_key, upper_bound_key)) {
      dout(10) << "thread " << thread_no << " runs: " << pretty_binary_string(start_key)
        << "..." << pretty_binary_string(upper_bound_key) << dendl;
      // 此处忽略单段返回值，线程退出只表示领到的任务已执行完。
      scan_onodes_range(stats, start_key, upper_bound_key);
    }
  }

public:
  // 借用调用方的位图和汇总对象，生命周期覆盖所有工作线程。
  OnodeScanMT(BlueStore& store, SimpleBitmap *sbmap, read_alloc_stats_t& stats)
  : store(store), sbmap(sbmap), stats(stats) {}

  // 先切分键空间，再并发扫描，最后逐线程归并结果。
  int scan() {
    [[maybe_unused]] auto& cct = store.cct;
    // 为每个线程保留独立统计，避免逐个对象更新全局池表。
    std::vector<read_alloc_stats_t> thr_stats;
    std::vector<thread> thr;

    //bluestore_allocation_recovery_threads
    // 并行入口要求线程数为正，零由上层转入串行扫描。
    size_t num_threads = cct->_conf.get_val<uint64_t>("bluestore_allocation_recovery_threads");
    ceph_assert(num_threads > 0);
    std::vector<double> timers;
    // 请键值库按估算大小切分对象前缀，最小分段参数为五千万字节，容差为百分之五。
    store.db->util_divide_key_range(
      PREFIX_OBJ, "", string(100, '\377'), num_threads, 50'000'000, 0.05, chunks);
    for (size_t i = 0; i < chunks.size(); i++) {
      dout(10) << i << ": " << pretty_binary_string(chunks[i].first_key)
        << "..." << pretty_binary_string(chunks[i].upper_bound) << dendl;
    }

    // 空范围无需启动线程，非空时线程数也不超过实际段数。
    num_threads = std::min(num_threads, chunks.size());
    // 启动前固定容器大小，保证传给线程的统计引用不因扩容失效。
    thr_stats.resize(num_threads);
    thr.resize(num_threads);
    timers.resize(num_threads);
    // 每个线程只写自己的统计槽，设备位图由所有线程原子更新。
    for (size_t i = 0; i < num_threads; i++) {
      thr[i] = std::thread(
        &BlueStore::OnodeScanMT::scanner_thread, this, i, std::ref(thr_stats[i]));
    }
    // 逐个等待线程退出，再读取该线程的计数，其余线程仍可扫描。
    for (size_t i = 0; i < num_threads; i++) {
      thr[i].join();
      stats.onode_count += thr_stats[i].onode_count;
      stats.shard_count += thr_stats[i].shard_count;
      stats.shared_blob_count += thr_stats[i].shared_blob_count;
      stats.compressed_blob_count += thr_stats[i].compressed_blob_count;
      stats.spanning_blob_count += thr_stats[i].spanning_blob_count;
      stats.skipped_illegal_extent += thr_stats[i].skipped_illegal_extent;
      stats.extent_count += thr_stats[i].extent_count;
      stats.insert_count += thr_stats[i].insert_count;
      // 同一逻辑池可跨多个键范围，逐池相加才能得到完整用量。
      for (auto &k : thr_stats[i].actual_pool_vstatfs) {
        stats.actual_pool_vstatfs[k.first] += k.second;
      }
    }
    return 0;
  }
};

// 在调用线程内等待并行扫描结束，返回时工作线程已全部回收。
int BlueStore::read_allocation_from_onodes_mt(SimpleBitmap *sbmap, read_alloc_stats_t& stats)
{
  OnodeScanMT scaner(*this, sbmap, stats);
  // 扫描器没有向上汇总单段错误，返回零不能证明所有键均已解码。
  scaner.scan();
  return 0;
}

