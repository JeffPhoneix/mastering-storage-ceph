// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ECExtentCache.h"
#include "ECUtil.h"

#include <mutex>
#include <ranges>

using namespace std;
using namespace ECUtil;

// 按对象固定本次读写涉及的行，累积不能由已有计划满足的分片读。
void ECExtentCache::Object::request(OpRef &op) {
  /* Record that this object is invalidating cache, to avoid any further
   * read attempts (which will be discarded).
   */
  // 一旦排入失效操作，后续读需求留到清空旧数据后重算。
  if (op->invalidates_cache) {
    cache_invalidate_expected = true;
  }

  // 将各分片读写范围合并为需要固定的行窗口。
  extent_set eset = op->get_pin_eset(line_size);

  shard_extent_set_t obj_hole(pg.sinfo.get_k_plus_m());
  // 仅当预计大小进一步增长时才有新的扩展区域。
  if (op->projected_size > projected_size) {
    /* This write is growing the size of the object. This essentially counts
     * as a write (although the cache will not get populated). Future reads
     * to this area will be skipped, but this makes them essentially zero
     * reads. The op pins every line in the hole so that erase_line() cannot
     * discard it before this op completes.
     */
    shard_extent_set_t read_mask(pg.sinfo.get_k_plus_m());

    // 先按布局将新旧逻辑大小分别映射为含校验块的可读范围。
    pg.sinfo.ro_size_to_read_mask(op->projected_size, obj_hole);
    pg.sinfo.ro_size_to_read_mask(projected_size, read_mask);
    // 扣除旧范围得到新覆盖的分片位置，其中未写部分按零处理。
    obj_hole.subtract(read_mask);

    // 将扩展区投影到共享行偏移，避免固定期间丢失免读记录。
    extent_set hole_eset = obj_hole.get_extent_superset();
    // 跨行空洞的两端也必须固定整行。
    hole_eset.align(line_size);
    // 把空洞所需窗口并入普通读写窗口。
    eset.union_of(hole_eset);
  }

  // 逐个遍历已对齐的连续窗口。
  for (auto &&[start, len] : eset) {
    // 每个行首只需固定一次即可覆盖相同偏移的所有分片。
    for (uint64_t to_pin = start; to_pin < start + len; to_pin += line_size) {
      LineRef l;
      // 本对象首次使用该行时尝试从共享缓存取回旧数据。
      if (!lines.contains(to_pin)) {
        // 创建活跃行时同步接管可能存在的空闲数据。
        l = make_shared<Line>(*this, to_pin);
        // 只有实际缓存的字节可以抵扣本次后端读取。
        if (!l->cache->empty()) {
          // 将已有数据逐分片并入免读范围。
          l->cache->to_shard_extent_set(do_not_read);
        }
        // 对象只登记弱引用，最后一个操作释放时允许行析构。
        lines.emplace(to_pin, weak_ptr(l));
      } else {
        // 后续重叠操作复用仍被其他操作固定的行。
        l = lines.at(to_pin).lock();
      }
      // 操作持有强引用，直到父写释放缓存操作。
      op->lines.emplace_back(l);
    }
  }

  bool read_required = false;

  // If this op previously invalidate cache, the cache had better be empty.
  // 执行失效后重新规划的首个操作不得继承任何旧免读范围。
  if (op->did_invalidate_cache) {
    ceph_assert(do_not_read.empty());
  }

  /* Deal with reads if there are any.
   * If any cache invalidation ops have been added, there is no point adding any
   * reads as they are all going to be thrown away before any of the
   * post-invalidate ops are honoured.
   */
  // 有旧值需求且没有等待失效时才生成本轮读缺口。
  if (op->reads && !cache_invalidate_expected) {
    // 各分片独立扣除已有覆盖，相同偏移的不同分片不能互相替代。
    for (auto &&[shard, eset] : *(op->reads)) {
      extent_set request = eset;
      // 只从当前分片扣除此前已承诺供应的字节。
      if (do_not_read.contains(shard)) {
        request.subtract(do_not_read.at(shard));
      }

      // 仍有缺口才把本操作关联到下一批读取。
      if (!request.empty()) {
        // 同一分片的多个待发需求按并集合并。
        requesting[shard].union_of(request);
        read_required = true;
        // 每个有缺口的分片都可登记同一操作，完成时只置布尔标志。
        requesting_ops.emplace_back(op);
      }
    }
  }


  /* Calculate the range of the object which no longer need to be written. This
   * will include:
   *  - Any reads being issued by this IO.
   *  - Any writes being issued (these will be cached)
   *  - any unwritten regions in an append - these can assumed to be zero.
   */
  // 先计算本次旧值需求，再把新安排的读标为后继操作无需重复获取。
  if (read_required) {
    do_not_read.insert(requesting);
  }
  // 本次写可供应的范围从下一笔操作起生效。
  do_not_read.insert(op->writes);
  // 扩展后未实际写入的部分也不应回读旧内容。
  do_not_read.insert(obj_hole);

  // 后继操作以本次预计大小为扩展计算起点。
  projected_size = op->projected_size;

  // 有新缺口就尝试发送，受阻时保留合并结果。
  if (read_required) {
    send_reads();
  }
  else {
    // 无需单独发读也须在全组队列中等待前序操作。
    op->read_done = true;
  }
}

// 每个对象一次只向后端移交一个合并读批次。
void ECExtentCache::Object::send_reads() {
  // 在途读、尚未发布的失效写或无待发范围都会阻止发送。
  if (reading || invalidate_write_pending || requesting.empty())
    return; // Read busy

  // 冻结本批等待者，后续请求进入另一条列表。
  reading_ops.swap(requesting_ops);
  // 按已发布大小发起异步读，完成通知必须晚于本调用返回。
  pg.backend_read.backend_read(oid, requesting, current_size);
  // 已移交的范围清空后才用于累积下一批。
  requesting.clear();
  // 在后端调用返回后才标记在途，因此后端不能在调用内同步报告完成。
  reading = true;
}

// 将本批关联操作标为已读，并在外层推进队列前填入数据。
void ECExtentCache::Object::read_done(shard_extent_map_t const &buffers) {
  // 解除当前批次对下一次发送的限制。
  reading = false;
  // 一个操作即使按多个分片登记也只重复设置就绪标志。
  for (auto &&op : reading_ops) {
    op->read_done = true;
  }
  // 释放批次持有的引用，全组等待队列仍保留操作。
  reading_ops.clear();
  // 在任何就绪回调取值之前合入分片数据。
  insert(buffers);
}

// 用分片内偏移计算所在窗口的行首。
uint64_t ECExtentCache::Object::line_align(uint64_t x) const {
  return x - (x % line_size);
}

// 读回数据与新写结果共用按行切片的填充路径。
void ECExtentCache::Object::insert(shard_extent_map_t const &buffers) const {
  // 空更新不占用数据字节，也无需查找起止偏移。
  if (buffers.empty()) return;

  /* The following gets quite inefficient for writes which write to the start
   * and the end of a very large object, since we iterated over the middle.
   * This seems like a strange use case, so currently this is not being
   * optimised.
   */
  // 从最早涉及的行遍历至数据末端，中间可能存在整行空洞。
  for (uint64_t slice_start = line_align(buffers.get_start_offset());
       slice_start < buffers.get_end_offset();
       slice_start += line_size) {
    // 同时截取所有分片在此窗口内的部分。
    shard_extent_map_t slice = buffers.slice_map(slice_start, line_size);
    // 跳过空切片，稀疏范围的间隙不一定已有活跃行。
    if (!slice.empty()) {
      // 非空数据必须落在请求已固定的行内。
      LineRef l = lines.at(slice_start).lock();
      /* The line should have been created already! */
      // 合入新值时允许覆盖已有区间。
      l->cache->insert(slice);
      uint64_t old_size = l->size;
      // 重新计算实际数据量，覆盖相同字节不会重复记账。
      l->size = l->cache->size();
      ceph_assert(l->size >= old_size);
      // 只增加此前未缓存的净字节数。
      update_mempool(0, l->size - old_size);
    }
  }
}

// 写分派后发布新值与大小，必要时重启失效屏障后的读。
void ECExtentCache::Object::write_done(shard_extent_map_t const &buffers,
                                       uint64_t new_size,
                                       bool did_invalidate) {
  // 先合入实际写数据，让后续操作能读到新值。
  insert(buffers);
  // 即使没有数据更新也要反映截断等大小变化。
  current_size = new_size;
  // 仅完成本轮失效的写有权放行等待中的读。
  if (did_invalidate) {
    invalidate_write_pending = false;
    // 此时后端读使用刚发布的新大小。
    send_reads();
  }
}

// 操作结束时释放它固定的行，再检查对象是否仍需存在。
void ECExtentCache::Object::unpin(Op &op) const {
  // 最后一个强引用消失可同步触发行归还和弱索引删除。
  op.lines.clear();
  // 此调用可能从组内移除当前对象。
  delete_maybe();
}

// 在无操作也无行时结束本对象的活跃期。
void ECExtentCache::Object::delete_maybe() const {
  // 已准备但尚未固定任何行的操作也能阻止过早删除。
  if (lines.empty() && active_ios == 0) {
    pg.objects.erase(oid);
  }
}

// 核对待发送的任一分片范围都不再依赖将释放的行。
void check_seset_empty_for_range(shard_extent_set_t s, uint64_t off,
                                 uint64_t len) {
  // 遍历各分片独立检查该字节窗口。
  for (auto &[shard, eset] : s) {
    ceph_assert(!eset.intersects(off, len));
  }
}

// 活跃行消失时撤销该窗口对后继读取的影响。
void ECExtentCache::Object::erase_line(uint64_t offset) {
  // 待发读仍覆盖该行说明其持有关系过早结束。
  check_seset_empty_for_range(requesting, offset, line_size);
  // 清除所有分片的对应免读记录，下次固定时按实际数据重建。
  do_not_read.erase_stripe(offset, line_size);
  // 删除失效弱引用，后续请求可以重新从空闲缓存接管。
  lines.erase(offset);
}

// 等旧读结束后废弃对象数据，按原顺序重算所有未交付操作。
void ECExtentCache::Object::invalidate(const OpRef &invalidating_op) {
  // 遍历仍被操作强引用保护的活跃行，保留行本身供重放。
  for (auto &l : std::views::values(lines)) {
    auto line = l.lock();
    // 清除旧内容，避免截断或克隆后读到原值。
    line->cache->clear();
    // 只扣数据字节，活跃行条目仍存在。
    update_mempool(0, -line->size);
    line->size = 0;
  }

  // Remove all entries from the LRU
  // 同一对象未固定的旧行也不能在下次命中。
  pg.lru.remove_object(oid);

  // 必须先等旧读返回，防止迟到数据重新污染已清空的行。
  ceph_assert(!reading);
  // 之前累计的覆盖关系、待读范围和批次引用全部作废。
  do_not_read.clear();
  requesting.clear();
  requesting_ops.clear();
  reading_ops.clear();

  /* Replay from the size the invalidating op leaves. What it leaves (a clone,
   * or the zeros of a truncate or recreate) is only on disk once its write
   * has been issued, so the reads of the ops behind it wait for write_done().
   */
  // 从失效写计划留下的大小重新推算后续扩展。
  projected_size = invalidating_op->projected_size;

  // Invalidate cache has been honoured, so no need to repeat.
  // 消费本次失效标志，避免重新请求时再次触发同一轮清空。
  invalidating_op->invalidates_cache = false;
  // 保留解除读阻塞的责任，直到父写报告已分派。
  invalidating_op->did_invalidate_cache = true;

  // 重新允许生成读需求，重放时若遇到下一次失效会再次关闭。
  cache_invalidate_expected = false;

  /* We now need to replay all outstanding ops to regenerate the read. The
   * invalidating op is the first, and the only one whose reads are sent now.
   */
  // 从全组队首按原序遍历，首个操作就是触发失效的写。
  for (auto &op : pg.waiting_ops) {
    // 仅重算本对象，其他对象的读批次保持原状。
    if (op->object.oid == oid) {
      // 先前的就绪判断依赖旧缓存，必须撤销。
      op->read_done = false;
      // 先让失效操作本身有机会发读，再收集后续操作缺口。
      request(op);
      // 此后同对象读只合并不发送，直到失效写发布。
      invalidate_write_pending = true;
    }
  }
}

// 按全组队列顺序交付旧值，任何队首等待都会阻止越序。
void ECExtentCache::cache_maybe_ready() {
  // 每次回调后重新取队首，允许同步推进多个操作。
  while (!waiting_ops.empty()) {
    // 保留本地强引用，覆盖回调执行和队列摘除过程。
    OpRef op = waiting_ops.front();
    // 失效推迟到队首执行，避免破坏前序操作仍需使用的数据。
    if (op->invalidates_cache) {
      /* We must wait for any outstanding reads to complete. The cache replans
       * all reads as part of invalidate. If an in-flight read completes after
       * the invalidate, it will potentially corrupt it, leading to data
       * corruption at the host.
       */
      // 旧批次仍可能回填时先返回，等读完成重新驱动。
      if (op->object.reading) {
        return;
      }
      // 清空活跃和空闲数据，并重放本对象排队计划。
      op->object.invalidate(op);
      ceph_assert(!op->invalidates_cache);
    }
    /* If reads_done finds all reads complete it will call the completion
     * callback. Typically, this will cause the client to execute the
     * transaction and pop the front of waiting_ops.  So we abort if either
     * reads are not ready, or the client chooses not to complete the op
     */
    // 未就绪时保留队首，成功则已同步调用一次父写回调。
    if (!op->complete_if_reads_cached(op)) {
      return;
    }

    // 只有完成交付才移除等待引用，父写还可以继续持有操作。
    waiting_ops.pop_front();
  }
}

// 准备阶段只创建共享状态，允许父写先登记全部子操作。
ECExtentCache::OpRef ECExtentCache::prepare(GenContextURef<OpRef&> &&ctx,
                                            hobject_t const &oid,
                                            std::optional<shard_extent_set_t>
                                            const &to_read,
                                            shard_extent_set_t const &write,
                                            uint64_t orig_size,
                                            uint64_t projected_size,
                                            bool invalidates_cache) {

  // 同一对象的多个计划必须共用读批次和大小进度。
  auto object_iter = objects.find(oid);
  // 仅首次出现时按原始大小初始化，避免覆盖已有预计大小。
  if (object_iter == objects.end()) {
    auto p = objects.emplace(oid, Object(*this, oid, orig_size));
    object_iter = p.first;
  }
  // 操作接管就绪回调，保留本次写的预计大小和失效要求。
  OpRef op = std::make_shared<Op>(
    std::move(ctx), object_iter->second, to_read, write, projected_size,
    invalidates_cache);

  return op;
}

// 后端读返回时先交付可推进的操作，再尝试派发积累的下一批。
void ECExtentCache::read_done(hobject_t const &oid,
                              shard_extent_map_t const &update) {
  // 把本批数据放入对象的活跃行并标记对应操作已读。
  objects.at(oid).read_done(update);
  // 队首可能触发失效重放，因此不能提前发送旧的待读计划。
  cache_maybe_ready();
  // 重新查找对象，按回调后的阻塞状态决定能否继续读。
  objects.at(oid).send_reads();
}

// 将父写分派产生的分片更新交给对应缓存操作。
void ECExtentCache::write_done(OpRef const &op,
                               shard_extent_map_t const &update) {
  // 即使更新为空也由操作推进大小并通知顺序回调。
  op->write_done(std::move(update));
}

// 返回包含在途写影响的逻辑大小，供下一份写计划使用。
uint64_t ECExtentCache::get_projected_size(hobject_t const &oid) const {
  // 调用方须先确认对象仍登记在缓存中。
  return objects.at(oid).get_projected_size();
}

// 判断能否从活跃状态获取该对象的预计大小。
bool ECExtentCache::contains_object(hobject_t const &oid) const {
  return objects.contains(oid);
}

// 最后一个操作引用释放时同时结清对象与组的活跃计数。
ECExtentCache::Op::~Op() {
  // 先减少对象计数，使最后一行解除固定后可回收对象。
  ceph_assert(object.active_ios > 0);
  object.active_ios--;
  // 全组计数跟随操作生命周期，不能在就绪通知时提前扣减。
  ceph_assert(object.pg.active_ios > 0);
  object.pg.active_ios--;

  // 此步骤可能删除所属对象，之后不能再访问对象成员。
  object.unpin(*this);
}

/* ECExtent cache cleanup on occurs in two parts. The first performs cleanup
 * of the ops currently managed by the extent cache. At this point, however
 * the cache will be waiting for other parts of EC to clean up (for example
 * any outstanding reads). on_change2() executes once all of this cleanup has
 * occurred.
 */
// 区间切换第一阶段先解除缓存内部的等待和回调引用。
void ECExtentCache::on_change() {
  // 逐对象放弃已发与待发批次的操作引用和请求范围。
  for (auto &&o : std::views::values(objects)) {
    o.reading_ops.clear();
    // 一并解除尚未派发的下一批操作引用。
    o.requesting_ops.clear();
    o.requesting.clear();
  }
  // 全组队列仍持有未就绪操作，逐个解除其对父写的捕获。
  for (auto &&op : waiting_ops) {
    // 取消只销毁回调，不能在旧区间继续分派写。
    op->cancel();
  }
  // 队列清空后仍需外层释放父写持有的引用。
  waiting_ops.clear();
}

/* This must be run toward the end of EC on_change handling.  It asserts that
 * any object which is automatically self-destructs when idle has done so.
 * Additionally, it discards the entire LRU cache. This must be done after all
 * in-flight reads/writes have completed, or we risk attempting to insert data
 * into the cache after it has been cleared.
 *
 * Note that the LRU will end up being called multiple times. With some
 * additional code complexity this could be fixed for a small (probably
 * insignificant) performance improvement.
 */
// 第二阶段在外部操作释放后清空共享空闲行并验证已无活跃状态。
void ECExtentCache::on_change2() const {
  // 等最后一次解除固定完成，避免旧内容在清空之后又被归还。
  lru.discard();
  /* If this assert fires in a unit test, make sure that all ops have completed
   * and cleared any extent cache ops they contain */
  // 对象索引应已随操作析构自行清空。
  ceph_assert(objects.empty());
  ceph_assert(active_ios == 0);
  ceph_assert(idle());
}

// 批量登记依赖后再允许同步回调，父写必须已准备好全部计划。
void ECExtentCache::execute(list<OpRef> &op_list) {
  // 按给定顺序固定区间，后续计划可利用前面的免读记录。
  for (auto &op : op_list) {
    op->object.request(op);
  }
  // 将整批追加到全组队尾，保持跨对象的交付次序。
  waiting_ops.insert(waiting_ops.end(), op_list.begin(), op_list.end());
  // 缓存命中时可在本函数返回前触发父写分派。
  cache_maybe_ready();
}

// 以存活操作数判断空闲，空闲缓存仍可保留数据。
bool ECExtentCache::idle() const {
  return active_ios == 0;
}

// 持锁同步删除索引和链节点，区分彻底淘汰与转回活跃行。
list<ECExtentCache::LRU::Key>::iterator ECExtentCache::LRU::erase(
    const list<Key>::iterator &it,
    bool do_update_mempool) {
  // 在索引失效前取得该行实际占用的数据字节。
  uint64_t size_change = map.at(*it).second->size();
  // 只有彻底释放才同时扣掉内存池条目和数据。
  if (do_update_mempool) {
    update_mempool(-1, 0 - size_change);
  }
  // 两种移除方式都要从空闲容量中扣除该行。
  size -= size_change;
  // 键与链节点必须一一对应。
  size_t removed = map.erase(*it);
  ceph_assert(removed == 1);
  // 返回下一位置以供批量失效安全继续扫描。
  return lru.erase(it);
}

// 活跃行最后一次解除固定时将仍有内容的数据转入共享缓存。
void ECExtentCache::LRU::add(const Line &line) {
  // 空行无需占用淘汰链，只结清创建时的条目计数。
  if (line.size == 0) {
    update_mempool(-1, 0);
    return;
  }

  // 对象和行首共同决定空闲数据的复用位置。
  const Key k(line.offset, line.object.oid);

  // 先取得数据引用，行对象销毁后缓冲仍可保留。
  shared_ptr<shard_extent_map_t> cache = line.cache;

  // 持锁完成唯一性检查、链表插入和容量回收，避免并发取走半登记的行。
  std::lock_guard lock{mutex};
  ceph_assert(!map.contains(k));
  // 新归还的行放在最近使用端。
  auto i = lru.insert(lru.end(), k);
  auto j = make_pair(std::move(i), std::move(cache));
  // 键索引同时保存链位置和数据引用。
  map.insert(std::pair(std::move(k), std::move(j)));
  // 只增加空闲字节，活跃阶段已计入内存池。
  size += line.size; // This is already accounted for in mempool.
  // 仍持有同一把锁，在对外可见前把容量压回上限。
  free_maybe();
}

// 命中时把数据从共享空闲状态转回调用者的活跃行。
shared_ptr<shard_extent_map_t> ECExtentCache::LRU::find(
    const hobject_t &oid, uint64_t offset) {
  shared_ptr<shard_extent_map_t> cache = nullptr;
  // 查找和摘除必须原子完成，避免两个线程同时接管同一行。
  std::lock_guard lock{mutex};
  // 未命中则返回空引用，由调用方创建新行。
  if (auto found = map.find({offset, oid}); found != map.end()) {
    auto &&[lru_iter, c] = found->second;
    // 先保留数据再移除拥有它的索引项。
    cache = c;
    // 复制链迭代器，避免使用已删除索引项中的引用。
    auto it = lru_iter; // Intentional copy.
    // 数据仍由活跃行使用，保留内存池计数。
    erase(it, false);
  }
  return cache;
}

// 按对象标识清除共享缓存中散布在各处的旧行。
void ECExtentCache::LRU::remove_object(const hobject_t &oid) {
  // 持锁扫描整条链，防止并发提取或归还使迭代位置失效。
  std::lock_guard lock{mutex};
  // 同一对象的行不一定相邻，必须检查到链尾。
  for (auto it = lru.begin(); it != lru.end();) {
    // 仅淘汰指定对象，保留其他对象的相对顺序。
    if (it->oid == oid) {
      // 同步扣除内存并从删除位置的后继继续。
      it = erase(it, true);
    } else {
      ++it;
    }
  }
}

// 在归还路径已持锁的前提下按最久未用顺序收回超额数据。
void ECExtentCache::LRU::free_maybe() {
  // 允许恰好达到上限，单次归还可能需要淘汰多行。
  while (max_size < size) {
    // 从链首选出归还最早的空闲行。
    auto it = lru.begin();
    // 删除时同步扣减容量和内存池统计。
    erase(it, true);
  }
}

// 区间收尾时整体丢弃共享缓存中的空闲数据。
void ECExtentCache::LRU::discard() {
  // 在同一临界区内清空两个索引及容量，避免与查找和归还交错。
  std::lock_guard lock{mutex};
  lru.clear();
  // 按仍存的键数和字节数一次性扣减，重复清理空缓存没有增量。
  update_mempool(0 - map.size(), 0 - size);
  map.clear();
  size = 0;
}

// 取各分片读写位置的并集，求本操作必须固定的行范围。
const extent_set ECExtentCache::Op::get_pin_eset(uint64_t alignment) const {
  // 写入目标即便不读旧值也需要行来接纳新数据。
  extent_set eset = writes.get_extent_superset();
  // 有旧值需求时补上只读位置。
  if (reads) {
    reads->get_extent_superset(eset);
  }
  // 向外对齐覆盖首尾不完整的行。
  eset.align(alignment);

  return eset;
}

// 保存单个对象的计划与回调，从准备时起计入活跃操作。
ECExtentCache::Op::Op(GenContextURef<OpRef&> &&cache_ready_cb,
                      Object &object,
                      std::optional<shard_extent_set_t> const &to_read,
                      shard_extent_set_t const &write,
                      uint64_t projected_size,
                      bool invalidates_cache) :
  object(object),
  reads(to_read),
  writes(write),
  result(&object.pg.sinfo),
  invalidates_cache(invalidates_cache),
  projected_size(projected_size),
  cache_ready_cb(std::move(cache_ready_cb)) {
  // 对象计数阻止提前移除，组计数供流水线判断是否空闲。
  object.active_ios++;
  object.pg.active_ios++;
}

// 按请求与实际缓存内容的交集组装结果，空洞不在此处分配零缓冲。
shard_extent_map_t ECExtentCache::Object::get_cache(
    std::optional<shard_extent_set_t> const &set) const {
  // 没有旧值需求时仍返回关联当前布局的空映射。
  if (!set) {
    return shard_extent_map_t(&pg.sinfo);
  }

  // 结果按分片独立累计，容量覆盖数据与校验位置。
  shard_id_map<extent_map> res(pg.sinfo.get_k_plus_m());
  // 只访问计划指定的分片。
  for (auto &&[shard, eset] : *set) {
    // 每段请求都可能跨越多个固定窗口。
    for (auto [off, len] : eset) {
      // 从包含起点的行开始，逐行遍历到请求尾部。
      for (uint64_t slice_start = line_align(off);
           slice_start < off + len;
           slice_start += line_size) {
        // 将首尾窗口裁到请求半开区间内。
        uint64_t offset = max(slice_start, off);
        uint64_t length = min(slice_start + line_size, off + len) - offset;
        // This line must exist, as it was created when the op was created.
        // 操作持有相应强引用，读取时可从弱索引取回行。
        LineRef l = lines.at(slice_start).lock();
        // 同一行可能只缓存了其他分片，缺失位置保持稀疏。
        if (l->cache->contains_shard(shard)) {
          // 只截取本分片在当前窗口中的请求部分。
          extent_map m = l->cache->get_extent_map(shard).intersect(
            offset, length);
          // 空交集不生成结果条目。
          if (!m.empty()) {
            // 首次命中时移入映射，后续窗口追加到同一分片。
            if (!res.contains(shard)) res.emplace(shard, std::move(m));
            else res.at(shard).insert(m);
          }
        }
      }
    }
  }
  // 带上原布局交给父写，供后续编码使用。
  return shard_extent_map_t(&pg.sinfo, std::move(res));
}
