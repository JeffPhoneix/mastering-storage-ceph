// Copyright (c) 2018-Present Red Hat Inc.  All rights reserved.
//
// Copyright (c) 2011-2018, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 and Apache 2.0 License
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef __STDC_FORMAT_MACROS
#define __STDC_FORMAT_MACROS
#include "common/admin_socket.h"
#include "common/pretty_binary.h"
#include <fmt/format.h>
#endif

#include "BinnedLRUCache.h"

#include <stdio.h>
#include <stdlib.h>
#include <string>
#include "common/debug.h"
#include "common/perf_counters_collection.h"

#define dout_context cct
#define dout_subsys ceph_subsys_rocksdb
#undef dout_prefix
#define dout_prefix *_dout << "rocksdb: "

namespace rocksdb_cache {

// 从零个元素开始建表，首次扩容只分配初始桶数组。
BinnedLRUHandleTable::BinnedLRUHandleTable() : list_(nullptr), length_(0), elems_(0) {
  // 让后续查找始终有非零桶数可用于掩码计算。
  Resize();
}

// 销毁表时只扫描仍可按键找到的节点，脱表对象不在此遍历范围内。
BinnedLRUHandleTable::~BinnedLRUHandleTable() {
  // 遍历器已保存后继，因此回调可以直接销毁当前项。
  ApplyToAllCacheEntries([](BinnedLRUHandle* h) {
    // 仅剩缓存引用才可销毁，外部持有者应在分片析构前归还句柄。
    if (h->refs == 1) {
      h->Free();
    }
  });
  // 节点与桶数组分别分配，最后单独释放数组。
  delete[] list_;
}

// 查表不增持，分片需在锁内把命中转换为外部引用。
BinnedLRUHandle* BinnedLRUHandleTable::Lookup(const rocksdb::Slice& key, uint32_t hash) {
  // 目标槽的内容就是当前对象，链尾空槽对应未命中。
  return *FindPointer(key, hash);
}

// 统一通过指针槽完成同键覆盖和新键追加，将旧值交给分片收尾。
BinnedLRUHandle* BinnedLRUHandleTable::Insert(BinnedLRUHandle* h) {
  // 同时比对哈希和键，定位桶头或前驱节点中的链接。
  BinnedLRUHandle** ptr = FindPointer(h->key(), h->hash);
  // 先保留原映射，覆盖槽位后仍需撤销旧对象的缓存引用。
  BinnedLRUHandle* old = *ptr;
  // 覆盖时继承原后继以保留冲突链，追加时新节点成为链尾。
  h->next_hash = (old == nullptr ? nullptr : old->next_hash);
  // 从此槽位开始，后续查找只会看到新版本。
  *ptr = h;
  // 只有新增键才增加表中元素数，替换不会触发扩容。
  if (old == nullptr) {
    ++elems_;
    // 元素多于桶时平均链长超过一，重新分桶缩短查找路径。
    if (elems_ > length_) {
      // Since each cache entry is fairly large, we aim for a small
      // average linked list length (<= 1).
      Resize();
    }
  }
  // 返回空表示没有旧引用需要分片撤销。
  return old;
}

// 删除只改哈希链，引用与淘汰链仍由持锁的分片维护。
BinnedLRUHandle* BinnedLRUHandleTable::Remove(const rocksdb::Slice& key, uint32_t hash) {
  // 找到指向目标的槽位，桶头和链中节点使用同一摘除方式。
  BinnedLRUHandle** ptr = FindPointer(key, hash);
  BinnedLRUHandle* result = *ptr;
  // 空槽表示键不存在，不能递减元素数。
  if (result != nullptr) {
    // 让前驱直接指向后继，其他冲突键仍能查到。
    *ptr = result->next_hash;
    --elems_;
  }
  // 交回被摘下的节点，未命中则返回空指针。
  return result;
}

// 返回链接本身的地址，调用方可直接改写它而无需再找前驱。
BinnedLRUHandle** BinnedLRUHandleTable::FindPointer(const rocksdb::Slice& key, uint32_t hash) {
  // 桶数为二次幂，取哈希低位定位片内桶，与高位选片分开。
  BinnedLRUHandle** ptr = &list_[hash & (length_ - 1)];
  // 哈希不同就跳过，哈希相同仍须比较完整键以排除碰撞。
  while (*ptr != nullptr && ((*ptr)->hash != hash || key != (*ptr)->key())) {
    // 沿冲突链继续找，遇到首个匹配项或链尾空槽即停止。
    ptr = &(*ptr)->next_hash;
  }
  return ptr;
}

// 重新分配桶数组并迁移链接，外部持有的句柄地址保持不变。
void BinnedLRUHandleTable::Resize() {
  // 初始十六桶，后续按二次幂增长以便继续使用位掩码。
  uint32_t new_length = 16;
  // 选择至少为当前元素数一点五倍的桶数，为后续插入留出余量。
  while (new_length < elems_ * 1.5) {
    new_length *= 2;
  }
  // 先备好全空的新桶，迁移时可以直接在桶头插入。
  BinnedLRUHandle** new_list = new BinnedLRUHandle*[new_length];
  memset(new_list, 0, sizeof(new_list[0]) * new_length);
  uint32_t count = 0;
  // 每个旧桶都要走完，初次建表时旧桶数为零。
  for (uint32_t i = 0; i < length_; i++) {
    BinnedLRUHandle* h = list_[i];
    // 每轮迁移当前节点，直到该桶的原冲突链耗尽。
    while (h != nullptr) {
      // 重写哈希链接之前保存原后继，否则会沿新桶重复遍历。
      BinnedLRUHandle* next = h->next_hash;
      uint32_t hash = h->hash;
      // 使用更宽的新掩码，原先同桶的键可能分到不同桶。
      BinnedLRUHandle** ptr = &new_list[hash & (new_length - 1)];
      // 头插只改哈希链接，淘汰链和年龄计费保持原状。
      h->next_hash = *ptr;
      *ptr = h;
      // 从保存的旧后继继续，累计迁移数量供结束时核对。
      h = next;
      count++;
    }
  }
  // 核对所有在表项都已迁移，再释放旧桶数组。
  ceph_assert(elems_ == count);
  delete[] list_;
  // 更新桶数组和桶数，后续查找据此计算新掩码。
  list_ = new_list;
  length_ = new_length;
}

// 先建好年龄窗口和空淘汰链，再走与运行期相同的调容路径。
BinnedLRUCacheShard::BinnedLRUCacheShard(CephContext *c, size_t capacity, bool strict_capacity_limit,
                             double high_pri_pool_ratio)
    : cct(c),
      capacity_(0),
      high_pri_pool_usage_(0),
      strict_capacity_limit_(strict_capacity_limit),
      high_pri_pool_ratio_(high_pri_pool_ratio),
      high_pri_pool_capacity_(0),
      usage_(0),
      lru_usage_(0),
      age_bins(1) {
  // 环形缓冲区初始只有容量，先放入一个计数器供首次入链使用。
  shift_bins();
  // Make empty circular linked list
  // 哨兵双向自指表示无可淘汰项，两段链的边界也落在哨兵上。
  lru_.next = &lru_;
  lru_.prev = &lru_;
  lru_low_pri_ = &lru_;
  // 按传入的片内字节预算计算高优先级池上限。
  SetCapacity(capacity);
}

// 成员析构时由哈希表遍历并清理仍只受缓存持有的条目。
BinnedLRUCacheShard::~BinnedLRUCacheShard() {}

// 在片锁内撤销一份引用，返回真才表示没有任何持有者。
bool BinnedLRUCacheShard::Unref(BinnedLRUHandle* e) {
  // 禁止对已归零的对象再次减持。
  ceph_assert(e->refs > 0);
  e->refs--;
  return e->refs == 0;
}

// Call deleter and free

// 批量清空可淘汰项，未在链上的固定对象保留原有引用。
void BinnedLRUCacheShard::EraseUnRefEntries() {
  // 用单向链暂存待销毁项，避免持片锁调用对象删除函数。
  BinnedLRUHandle* deleted = nullptr;
  {
    // 摘链到撤销索引期间阻止并发查找重新固定同一对象。
    std::lock_guard<std::mutex> l(mutex_);
    // 每轮从最旧端摘一个，回到哨兵时两段链都已清空。
    while (lru_.next != &lru_) {
      BinnedLRUHandle* old = lru_.next;
      // 可淘汰项必须在表中，且只有缓存的一份引用。
      ceph_assert(old->InCache());
      ceph_assert(old->refs ==
             1);  // LRU list contains elements which may be evicted
      // 先冲减链上计费，再撤销按键查找入口。
      LRU_Remove(old);
      table_.Remove(old->key(), old->hash);
      // 标记脱表并放下唯一引用，随后才可从总占用扣除。
      old->SetInCache(false);
      Unref(old);
      usage_ -= old->charge;
      // 复用摘链后清空的后继指针，把节点压入待释放链。
      ceph_assert(!old->next);
      old->next = deleted;
      deleted = old;
    }
  }

  // 解锁后同步调用删除回调，返回前处理完整条链。
  FreeDeleted(deleted);
}

// 遍历范围取决于键是否在表，外部正在使用的在表项也会被访问。
void BinnedLRUCacheShard::ApplyToAllCacheEntries(
  const std::function<void(const rocksdb::Slice& key,
                           rocksdb::Cache::ObjectPtr value,
                           size_t charge,
                           const rocksdb::Cache::CacheItemHelper* helper)>& callback,
  bool thread_safe)
{
  // 要求线程安全时锁住整个遍历，否则由调用者排除并发改表。
  if (thread_safe) {
    mutex_.lock();
  }
  // 沿哈希桶遍历，避免只走淘汰链而漏掉固定项。
  table_.ApplyToAllCacheEntries(
    [callback](BinnedLRUHandle* h) {
      // 回调借用当前键和值，持锁遍历时不能重入本片或抛异常跳过解锁。
      callback(h->key(), h->value, h->charge, h->helper);
    });
  // 只释放本次遍历自行取得的片锁。
  if (thread_safe) {
    mutex_.unlock();
  }
}

void BinnedLRUCacheShard::TEST_GetLRUList(BinnedLRUHandle** lru, BinnedLRUHandle** lru_low_pri) {
  *lru = &lru_;
  *lru_low_pri = lru_low_pri_;
}

size_t BinnedLRUCacheShard::TEST_GetLRUSize() {
  BinnedLRUHandle* lru_handle = lru_.next;
  size_t lru_size = 0;
  while (lru_handle != &lru_) {
    lru_size++;
    lru_handle = lru_handle->next;
  }
  return lru_size;
}

// 在片锁内读取比例，避免与重新划分两池并发读写。
double BinnedLRUCacheShard::GetHighPriPoolRatio() const {
  std::lock_guard<std::mutex> l(mutex_);
  return high_pri_pool_ratio_;
}

// 读取当前高优先级段的计费量，与入链和降级互斥。
size_t BinnedLRUCacheShard::GetHighPriPoolUsage() const {
  std::lock_guard<std::mutex> l(mutex_);
  return high_pri_pool_usage_;
}

// 摘下已入链节点，只减少可淘汰字节，总占用由最终释放路径扣减。
void BinnedLRUCacheShard::LRU_Remove(BinnedLRUHandle* e) {
  // 两个邻居都必须存在，防止重复摘除已固定的对象。
  ceph_assert(e->next != nullptr);
  ceph_assert(e->prev != nullptr);
  // 若摘掉普通池最新项，边界退到前驱，普通池变空时退到哨兵。
  if (lru_low_pri_ == e) {
    lru_low_pri_ = e->prev;
  }
  // 双向跨过当前节点，保留两侧条目的淘汰次序。
  e->next->prev = e->prev;
  e->prev->next = e->next;
  // 清空链接作为脱链标志，之后才能重新入链或串入待释放链。
  e->prev = e->next = nullptr;
  // 不论来自哪一段，该项都不再计入可淘汰量。
  lru_usage_ -= e->charge;
  // 按实际所在池扣账，原先请求高优先级的项也可能已经降级。
  if (e->InHighPriPool()) {
    ceph_assert(high_pri_pool_usage_ >= e->charge);
    // 高优先级段单独计费，入链时没有增加普通年龄桶。
    high_pri_pool_usage_ -= e->charge;
  } else {
    // 普通项从原计数器扣除，即使该桶已轮出统计窗口也仍然有效。
    ceph_assert(*(e->age_bin) >= e->charge);
    *(e->age_bin) -= e->charge;
  }
}

// 仅剩缓存引用时按优先级重新入链，年龄从本次入链开始计算。
void BinnedLRUCacheShard::LRU_Insert(BinnedLRUHandle* e) {
  // 已经挂链的节点不能再次加入，否则会破坏双向链接。
  ceph_assert(e->next == nullptr);
  ceph_assert(e->prev == nullptr);
  // 保存当前最新桶，高优先级项也要为将来可能的降级保留它。
  e->age_bin = age_bins.front();

  // 只有启用专用池且插入时指定高优先级，才从整条链的最新端进入。
  if (high_pri_pool_ratio_ > 0 && e->IsHighPri()) {
    // Inset "e" to head of LRU list.
    // 插到哨兵之前，成为高优先级段中最新的节点。
    e->next = &lru_;
    e->prev = lru_.prev;
    e->prev->next = e;
    e->next->prev = e;
    // 标记实际所在池并计费，后续摘链据此选择扣账位置。
    e->SetInHighPriPool(true);
    high_pri_pool_usage_ += e->charge;
    // 新条目可能挤出多项，立即按字节上限调整边界。
    MaintainPoolSize();
  } else {
    // Insert "e" to the head of low-pri pool. Note that when
    // high_pri_pool_ratio is 0, head of low-pri pool is also head of LRU list.
    // 在两池交界处插入，普通项仍排在所有高优先级项之前。
    e->next = lru_low_pri_->next;
    e->prev = lru_low_pri_;
    e->prev->next = e;
    e->next->prev = e;
    // 清除旧的池归属并把普通池边界移到新节点。
    e->SetInHighPriPool(false);
    lru_low_pri_ = e;
    // 只有普通池条目立即计入当前年龄桶。
    *(e->age_bin) += e->charge;
  }
  // 两条路径都只增加一次可淘汰量，降级不改变该总量。
  lru_usage_ += e->charge;
}

// 按从新到旧的桶下标汇总半开区间内的普通池字节。
uint64_t BinnedLRUCacheShard::sum_bins(uint32_t start, uint32_t end) const {
  // 与轮转及摘链共用片锁，保持下标和计数对应同一窗口。
  std::lock_guard<std::mutex> l(mutex_);
  // 窗口尚未填满时只使用实际存在的桶数。
  auto size = age_bins.size();
  // 起点越过现有历史时没有可计入的字节。
  if (size < start) {
    return 0;
  }
  uint64_t bytes = 0;
  // 终点截到实际桶数，起点等于或超过终点时循环自然为空。
  end = (size < end) ? size : end;
  for (auto i = start; i < end; i++) {
    // 累加桶内字节，不需要扫描该年龄段对应的链表节点。
    bytes += *(age_bins[i]);
  }
  return bytes;
}

// 调整普通池边界即可降级，无需把节点从链上摘下重插。
void BinnedLRUCacheShard::MaintainPoolSize() {
  // 以字节而非条目数判定，单个大条目也可能使多项降级。
  while (high_pri_pool_usage_ > high_pri_pool_capacity_) {
    // Overflow last entry in high-pri pool to low-pri pool.
    // 普通池最新项的后继就是高优先级池最旧项。
    lru_low_pri_ = lru_low_pri_->next;
    // 尚有超额占用时必须能找到真实节点，不能越过哨兵。
    ceph_assert(lru_low_pri_ != &lru_);
    // 只改当前归属，保留再次入链时使用的原始优先级。
    lru_low_pri_->SetInHighPriPool(false);
    high_pri_pool_usage_ -= lru_low_pri_->charge;
    // 转入该项入链时保存的桶，不把降级当作一次新访问。
    *(lru_low_pri_->age_bin) += lru_low_pri_->charge;
  }
}

// 在片锁内按淘汰次序腾出新增计费量，空间仍不足时交由调用者判定。
void BinnedLRUCacheShard::EvictFromLRU(size_t charge,
                                 BinnedLRUHandle*& deleted) {

  // 总量能容纳新项或没有可淘汰项就停止，固定条目可能使预算仍不足。
  while (usage_ + charge > capacity_ && lru_.next != &lru_) {
    // 从普通池最旧端开始，普通池耗尽后才轮到高优先级段。
    BinnedLRUHandle* old = lru_.next;
    // 只有缓存独占的在表节点才能直接撤销最后一份引用。
    ceph_assert(old->InCache());
    ceph_assert(old->refs == 1);  // LRU list contains elements which may be evicted
    stats[l_elems]--;
    // 摘链冲减可淘汰量，再删除索引阻止后续命中。
    LRU_Remove(old);
    table_.Remove(old->key(), old->hash);
    // 清除缓存持有标志并减持，片内预算在锁内就可重新使用。
    old->SetInCache(false);
    Unref(old);
    usage_ -= old->charge;
    // 摘下的节点借用后继字段串到调用方的待释放链上。
    ceph_assert(!old->next);
    old->next = deleted;
    deleted = old;
  }
}

// 锁外逐个销毁已脱离索引和淘汰链的对象。
int BinnedLRUCacheShard::FreeDeleted(BinnedLRUHandle* deleted) {
  int del = 0;
  // 待释放链可能为空，此时无需执行任何回调。
  while (deleted) {
    auto* entry = deleted;
    // 先取出下一项，当前对象释放后不能再访问其链接。
    deleted = deleted->next;
    // 通过句柄释放值和键副本，计数只反映本批销毁的对象数。
    entry->Free();
    del++;
  }
  return del;
}

// 应用分片新预算，缩容时尽量回收未固定的对象。
void BinnedLRUCacheShard::SetCapacity(size_t capacity) {
  BinnedLRUHandle* deleted = nullptr;
  {
    // 容量变更与插入准入共用片锁，防止按旧限额继续淘汰。
    std::lock_guard<std::mutex> l(mutex_);
    capacity_ = capacity;
    // 按当前比例重算高优先级上限，此处没有单独执行降级。
    high_pri_pool_capacity_ = capacity_ * high_pri_pool_ratio_;
    // 新增字节为零，仅需为已有占用超过新预算的部分腾空间。
    EvictFromLRU(0, deleted);
  }
  // we free the entries here outside of mutex for
  // performance reasons
  // 退出片锁后释放淘汰项，上层逐片调容时仍可能持有全局配置锁。
  FreeDeleted(deleted);
}

ShardStats BinnedLRUCacheShard::GetStats() {
  std::lock_guard<std::mutex> l(mutex_);
  stats[l_capacity] = capacity_;
  stats[l_usage] = usage_;
  stats[l_pinned] = usage_ - lru_usage_;
  stats[l_misses] = stats[l_lookups] - stats[l_hits];
  return stats;
}

void BinnedLRUCacheShard::ClearStats() {
  std::lock_guard<std::mutex> l(mutex_);
  for (int i = l_inserts; i <= l_misses; i++) {
    stats[i] = 0;
  }
}

void BinnedLRUCacheShard::print_bins(std::stringstream& out) const
{
  for (const auto& i : age_bins) {
    out << *i << " ";
  }
  out << std::endl;
}

// 在片锁内切换准入规则，不主动追收已固定的超额字节。
void BinnedLRUCacheShard::SetStrictCapacityLimit(bool strict_capacity_limit) {
  std::lock_guard<std::mutex> l(mutex_);
  strict_capacity_limit_ = strict_capacity_limit;
}

// 在同一临界区完成查表和增持，避免刚找到的值被并发淘汰。
rocksdb::Cache::Handle* BinnedLRUCacheShard::Lookup(const rocksdb::Slice& key, uint32_t hash) {
  std::lock_guard<std::mutex> l(mutex_);
  stats[l_lookups]++;
  // 只查当前映射，独立句柄和已被替换的旧版本不会命中。
  BinnedLRUHandle* e = table_.Lookup(key, hash);
  // 未命中时直接返回空指针，不在本层发起读盘或填充。
  if (e != nullptr) {
    ceph_assert(e->InCache());
    // 只有首次外部引用需要摘链，已固定的条目不在淘汰链上。
    if (e->refs == 1) {
      LRU_Remove(e);
    }
    // 增加调用者持有的一份引用，命中不重复增加总占用。
    e->refs++;
    // 记录访问历史，归还后的入池位置仍由原优先级决定。
    e->SetHit();
    stats[l_hits]++;
  }
  return e;
}

// 已有有效句柄时直接增持，即使对象已经脱表也无需重新查键。
bool BinnedLRUCacheShard::Ref(rocksdb::Cache::Handle* h) {
  BinnedLRUHandle* handle = static_cast<BinnedLRUHandle*>(h);
  // 和归还共用片锁，避免计数变化与重新入链交错。
  std::lock_guard<std::mutex> l(mutex_);
  // 只有在表且仅剩缓存引用的对象才需要先撤出淘汰链。
  if (handle->InCache() && handle->refs == 1) {
    LRU_Remove(handle);
  }
  // 额外持有者也要独立归还一次，原有引用不变。
  handle->refs++;
  return true;
}

// 调整高优先级比例后立即检查现有链段是否超出新预算。
void BinnedLRUCacheShard::SetHighPriPoolRatio(double high_pri_pool_ratio) {
  // 在片锁内一起更新比例、字节上限和两池边界。
  std::lock_guard<std::mutex> l(mutex_);
  high_pri_pool_ratio_ = high_pri_pool_ratio;
  high_pri_pool_capacity_ = capacity_ * high_pri_pool_ratio_;
  // 只把超额项降级，放宽比例不会主动提升普通池的旧项。
  MaintainPoolSize();
}

// 归还外部引用，决定本次是否需销毁对象或让它重新参与淘汰。
bool BinnedLRUCacheShard::Release(rocksdb::Cache::Handle* handle, bool force_erase) {
  // 片内入口能忽略空句柄，上层按句柄路由时已先读取哈希。
  if (handle == nullptr) {
    return false;
  }
  BinnedLRUHandle* e = static_cast<BinnedLRUHandle*>(handle);
  bool last_reference = false;
  {
    // 与替换和按键删除互斥，以减持后的计数和在表标志共同判定去向。
    std::lock_guard<std::mutex> l(mutex_);
    // 先归还调用者这一份，只有无缓存引用的对象才可能立即归零。
    last_reference = Unref(e);
    // 已脱表的旧版本或独立句柄在最后一次归还时才销账。
    if (last_reference) {
      usage_ -= e->charge;
      stats[l_elems]--;
    }
    // 仍有其他外部引用时不动索引，也不会记住本次强制删除请求。
    if (e->refs == 1 && e->InCache()) {
      // The item is still in cache, and nobody else holds a reference to it
      // 仅剩缓存引用时，超额或显式要求移除都使该项跳过重新入链。
      if (usage_ > capacity_ || force_erase) {
        // the cache is full
        // The LRU list must be empty since the cache is full
        // 超额时先前已耗尽可淘汰项，单纯强制移除则不要求链为空。
        ceph_assert(!(usage_ > capacity_) || lru_.next == &lru_);
        // take this opportunity and remove the item
        // 删除当前映射，再撤销缓存持有的最后一份引用。
        table_.Remove(e->key(), e->hash);
        e->SetInCache(false);
        Unref(e);
        // 对象不再占用预算，标记由本次调用在锁外销毁。
        usage_ -= e->charge;
        last_reference = true;
        stats[l_elems]--;
      } else {
        // put the item on the list to be potentially freed
        // 仍可容纳时恢复可淘汰状态，并按当前周期重新记入相应池。
        LRU_Insert(e);
      }
    }
  }

  // free outside of mutex
  // 仅归零的路径执行删除回调，此时片锁已经释放。
  if (last_reference) {
    e->Free();
  }
  // 返回假也可能已成功归还，只是对象仍由其他引用持有。
  return last_reference;
}

// 插入分为锁前准备、锁内准入和锁外销毁，是否索取句柄决定超限时的归属。
rocksdb::Status BinnedLRUCacheShard::Insert(const rocksdb::Slice& key, uint32_t hash,
                             rocksdb::Cache::ObjectPtr value,
                             const rocksdb::Cache::CacheItemHelper* helper,
                             size_t charge,
                             rocksdb::Cache::Handle** handle, rocksdb::Cache::Priority priority) {
  // 先分配尚未发布的句柄，避免在片锁内准备键副本。
  auto e = new BinnedLRUHandle();
  rocksdb::Status s;
  // 收集为腾出空间、替换旧值或立即丢弃新值而需释放的节点。
  BinnedLRUHandle* deleted = nullptr;

  // 保存值及其删除接口，容量按传入字节数核算。
  e->value = value;
  e->helper = helper;
  e->charge = charge;
  // 原键切片可能只在本次调用期间有效，按长度单独分配副本。
  e->key_length = key.size();
  e->key_data = new char[e->key_length];
  // 清空状态位并保存路由哈希，后续归还无需重算。
  e->flags = 0;
  e->hash = hash;
  // 预留缓存的一份引用，要求输出句柄时再加一份调用方引用。
  e->refs = (handle == nullptr
                 ? 1
                 : 2);  // One from BinnedLRUCache, one for the returned handle
  // 新项尚未进入淘汰链，先准备在表标志与原始优先级。
  e->next = e->prev = nullptr;
  e->SetInCache(true);
  e->SetPriority(priority);
  // 复制完整二进制键，后续查表与删除均使用这份存储。
  std::copy_n(key.data(), e->key_length, e->key_data);

  {
    // 从淘汰到发布新映射一直持片锁，避免其他插入抢占刚腾出的预算。
    std::lock_guard<std::mutex> l(mutex_);
    stats[l_elems]++;
    stats[l_inserts]++;
    // Free the space following strict LRU policy until enough space
    // is freed or the lru list is empty
    // 在检查同键旧项之前就按全部新增量腾空间，失败也不会恢复已淘汰项。
    EvictFromLRU(charge, deleted);

    // 固定占用加新项仍然超限时，只有非严格且索取句柄才允许超额。
    if (usage_ - lru_usage_ + charge > capacity_ &&
        (strict_capacity_limit_ || handle == nullptr)) {
      // 不要求返回句柄时按立即淘汰处理，保留默认成功状态。
      if (handle == nullptr) {
        // Don't insert the entry but still return ok, as if the entry inserted
        // into cache and get evicted immediately.
        ceph_assert(!e->next);
        // 新项未入表也未增加总占用，随待释放链在锁外调用值的删除函数。
        e->next = deleted;
        deleted = e;
      } else {
        // 严格拒绝时只删除句柄本体，此处未释放单独分配的键数组，也未调用值删除函数。
        delete e;
        // 清空输出并报告空间不足，值仍由调用方负责。
        *handle = nullptr;
        s = rocksdb::Status::Incomplete("Insert failed due to LRU cache being full.");
      }
    } else {
      // insert into the cache
      // note that the cache might get larger than its capacity if not enough
      // space was freed
      // 发布新映射并取回可能尚存的旧项，先前淘汰也可能已移走旧项。
      BinnedLRUHandle* old = table_.Insert(e);
      // 新对象按完整字节计费，旧对象是否可销账取决于剩余引用。
      usage_ += e->charge;
      // 只有同键映射仍存在时才需要撤销旧版本的缓存引用。
      if (old != nullptr) {
        // 旧版本从此不能再按键命中，已有句柄仍可借用其值。
        old->SetInCache(false);
        // 减持归零说明旧项原本只由缓存持有，否则留到最后归还时销账。
        if (Unref(old)) {
          usage_ -= old->charge;
          // old is on LRU because it's in cache and its reference count
          // was just 1 (Unref returned 0)
          // 旧项原先可淘汰，必须同时撤销链上计费及其池内计费。
          LRU_Remove(old);
          ceph_assert(!old->next);
          // 把旧项并入本轮待释放链，避免锁内执行值删除函数。
          old->next = deleted;
          deleted = old;
        }
      }
      // 未要求输出时只有缓存引用，新项立即具备淘汰资格。
      if (handle == nullptr) {
        LRU_Insert(e);
      } else {
        // 返回预留的外部引用，归还前该项不进入淘汰链。
        *handle = e;
      }
      // 成功只说明本次插入已接纳，后续同键插入仍能替换映射。
      s = rocksdb::Status::OK();
    }
  }

  // we free the entries here outside of mutex for
  // performance reasons
  // 不论准入结果如何，先前摘下的节点都要在片锁外同步清理。
  FreeDeleted(deleted);

  return s;
}

// 新版独立句柄不进表也不上链，严格超限时可按参数零计费或释放键与句柄后返回空。
// 创建独立句柄也会先按需淘汰旧项，失败不会回滚淘汰或代调用者删除新值，成功则由最后一次归还销账。
#if CEPH_ROCKSDB_SINCE(8, 1)
rocksdb::Cache::Handle* BinnedLRUCacheShard::CreateStandalone(
    const rocksdb::Slice& key, uint32_t hash, rocksdb::Cache::ObjectPtr value,
    const rocksdb::Cache::CacheItemHelper* helper, size_t charge,
    bool allow_uncharged) {
  // Allocate up front, as Insert() does, so that a throwing allocation cannot
  // leave the accounting below committed with no handle to release it. Never
  // enters the hash table, so Lookup() cannot find it; the returned handle
  // holds the only reference and Release() frees it.
  auto e = new BinnedLRUHandle();
  e->value = value;
  e->helper = helper;
  e->charge = charge;
  e->key_length = key.size();
  e->key_data = new char[e->key_length];
  e->flags = 0;
  e->hash = hash;
  e->refs = 1;
  e->next = e->prev = nullptr;
  e->SetInCache(false);
  std::copy_n(key.data(), e->key_length, e->key_data);

  BinnedLRUHandle* deleted = nullptr;
  bool ok = true;
  {
    std::lock_guard l(mutex_);
    EvictFromLRU(charge, deleted);
    if (usage_ - lru_usage_ + charge > capacity_ && strict_capacity_limit_) {
      if (allow_uncharged) {
        e->charge = 0;  // hand one back anyway, with GetCharge() == 0
      } else {
        ok = false;
      }
    }
    if (ok) {
      usage_ += e->charge;
      // Release() drops l_elems for any last reference, so count it here too
      stats[l_elems]++;
      // set so age_bin is never null; the charge is not binned, as the entry
      // stays off the LRU list
      e->age_bin = age_bins.front();
    }
  }

  FreeDeleted(deleted);  // outside the mutex, as Insert() does
  if (!ok) {
    delete[] e->key_data;
    delete e;
    return nullptr;
  }
  return e;
}
#endif

// 撤销当前键的缓存引用，外部占用与键的可见性分别结束。
void BinnedLRUCacheShard::Erase(const rocksdb::Slice& key, uint32_t hash) {
  BinnedLRUHandle* e;
  bool last_reference = false;
  {
    // 在片锁内查找并摘除映射，防止同键插入在减持前改变对象归属。
    std::lock_guard<std::mutex> l(mutex_);
    stats[l_elems]--;
    // 以哈希表返回的节点为准，键不存在时没有引用或字节需要撤销。
    e = table_.Remove(key, hash);
    if (e != nullptr) {
      // 仅放下缓存的一份引用，已借出的句柄继续持有旧值。
      last_reference = Unref(e);
      // 仅在无人持有时从总占用扣除，否则由最后归还者扣除。
      if (last_reference) {
        usage_ -= e->charge;
      }
      // 本次归零的在表项原来位于淘汰链，需要一并摘除。
      if (last_reference && e->InCache()) {
        LRU_Remove(e);
      }
      // 即使仍有外部引用也标记脱表，避免归还时重新加入淘汰链。
      e->SetInCache(false);
    }
  }

  // mutex not held here
  // last_reference will only be true if e != nullptr
  // 未命中和仍有持有者都跳过销毁，只有归零项在锁外释放。
  if (last_reference) {
    e->Free();
  }
}

// 与插入和最终销账互斥，读取本片仍计费的总字节。
size_t BinnedLRUCacheShard::GetUsage() const {
  std::lock_guard<std::mutex> l(mutex_);
  return usage_;
}

// 同时采样总量和链上占用，避免跨两次状态变化计算差值。
size_t BinnedLRUCacheShard::GetPinnedUsage() const {
  std::lock_guard<std::mutex> l(mutex_);
  // 可淘汰项是全部计费对象的子集，扣除前先核对大小关系。
  ceph_assert(usage_ >= lru_usage_);
  // 差额还包括已脱表但外部未归还的旧版本。
  return usage_ - lru_usage_;
}

// 在片锁内推进年龄窗口，不移动淘汰链上的任何节点。
void BinnedLRUCacheShard::shift_bins() {
  std::lock_guard<std::mutex> l(mutex_);
  // 将零计数器放到最新端，窗口满时最旧桶只退出统计范围。
  age_bins.push_front(std::make_shared<uint64_t>(0));
}

// 读取窗口能容纳的桶数，刚扩容后可能尚未积累这么多周期。
uint32_t BinnedLRUCacheShard::get_bin_count() const {
  std::lock_guard<std::mutex> l(mutex_);
  return age_bins.capacity();
}

// 改变窗口容量时排除并发入链和轮转。
void BinnedLRUCacheShard::set_bin_count(uint32_t count) {
  std::lock_guard<std::mutex> l(mutex_);
  // 缩短窗口会丢弃较旧的槽位，设为零后不能再直接读取首桶。
  age_bins.set_capacity(count);
}

std::string BinnedLRUCacheShard::GetPrintableOptions() const {
  const int kBufferSize = 200;
  char buffer[kBufferSize];
  {
    std::lock_guard<std::mutex> l(mutex_);
    snprintf(buffer, kBufferSize, "    high_pri_pool_ratio: %.3lf\n",
             high_pri_pool_ratio_);
  }
  return std::string(buffer);
}

// 只借用有效句柄内的辅助接口，读取不依赖该键是否仍在表中。
const rocksdb::Cache::CacheItemHelper*
BinnedLRUCacheShard::GetCacheItemHelper(rocksdb::Cache::Handle* h) const
{
  auto* handle = static_cast<BinnedLRUHandle*>(h);
  return handle->helper;
}

#undef dout_context
#define dout_context cache.cct

class BinnedLRUCache::SocketHook : public AdminSocketHook {
  BinnedLRUCache& cache;

public:
  SocketHook( BinnedLRUCache& _cache)
  : cache(_cache)
  {
    AdminSocket *admin_socket = cache.cct->get_admin_socket();
    if (admin_socket) {
      int r = admin_socket->register_command(
        std::string("rocksdb show cache ") + cache.name + std::string(" name=shard_no,type=CephInt,req=false"),
        this, "show details of cache " + cache.name);
      if (r != 0) {
        dout(1) << __func__ << " cannot register SocketHook" << dendl;
        return;
      }
      r = admin_socket->register_command(
        std::string("rocksdb reset cache ") + cache.name,
        this, "clear stats of cache " + cache.name);
      ceph_assert(r == 0);
    }
  };
  ~SocketHook() {
    AdminSocket *admin_socket = cache.cct->get_admin_socket();
    if (admin_socket) {
      admin_socket->unregister_commands(this);
    }
  };
  int call(std::string_view command,
           const cmdmap_t& cmdmap,
           const bufferlist& inbl,
           Formatter *f,
           std::ostream& ss,
           bufferlist& out)
  {
    int r = 0;
    if (command == std::string("rocksdb show cache ") + cache.name) {
      int64_t shard_no;
      std::stringstream outstr;
      if (!ceph::common::cmd_getval(cmdmap, "shard_no", shard_no)) {
        outstr << fmt::format("{:>5}", "shard");
        for (int j = 0; j < stat_cnt; j++) {
          outstr << fmt::format("{:>10}", ShardStats::stat_name[j]);
        }
        outstr << std::endl;
        for (int i = 0; i < cache.num_shards_; i++) {
          outstr << fmt::format("{:>5}", i);
          ShardStats s = cache.shards_[i].GetStats();
          for (int j = 0; j < stat_cnt; j++) {
            outstr << fmt::format("{:>10}", s[j]);
          }
          outstr << std::endl;
        }
      } else {
        cache.printshard(shard_no, outstr);
      }
      out.append(outstr.str());
    } else if(command == std::string("rocksdb reset cache ") + cache.name) {
      for (int i = 0; i < cache.num_shards_; i++) {
        cache.shards_[i].ClearStats();
      }
    } else {
     ss << "Invalid command" << std::endl;
      r = -ENOSYS;
    }
    return r;
  };
};

#undef dout_context
#define dout_context cct

// 按基类选片规则建立固定大小的分片数组，所有片采用同一初始策略。
BinnedLRUCache::BinnedLRUCache(
  CephContext *c,
  const std::string& name,
  size_t capacity,
  int num_shard_bits,
  bool strict_capacity_limit,
  double high_pri_pool_ratio)
  : ShardedCache(capacity, num_shard_bits, strict_capacity_limit)
  , cct(c)
  , name(name)
{
  // 每一种哈希高位组合对应一片，零位也需要构造一片。
  num_shards_ = 1 << num_shard_bits;
  // TODO: Switch over to use mempool
  // 一次申请按缓存行对齐的原始存储，后面逐片原地构造。
  int rc = posix_memalign((void**) &shards_, 
                          CACHE_LINE_SIZE, 
                          sizeof(BinnedLRUCacheShard) * num_shards_);
  // 分配失败直接抛出异常，尚无已构造的分片需要析构。
  if (rc != 0) {
    throw std::bad_alloc();
  } 
  // 与运行期调容使用同一向上取整规则，避免截去余数字节。
  size_t per_shard = (capacity + (num_shards_ - 1)) / num_shards_;
  // 逐个初始化每片独立的索引、淘汰链和首个年龄桶。
  for (int i = 0; i < num_shards_; i++) {
    new (&shards_[i])
        BinnedLRUCacheShard(c, per_shard, strict_capacity_limit, high_pri_pool_ratio);
  }
  SetupPerfCounters();
  asok_hook = new SocketHook(*this);
}

void BinnedLRUCache::SetupPerfCounters()
{
  int l_first = 0;
  int l_last = l_first + 1 + stat_cnt;
  PerfCountersBuilder b(cct, std::string("rocksdb-cache-") + name, l_first, l_last);
  for (uint32_t j = l_capacity; j <= l_misses; j++) {
    b.add_u64(1 + j, ShardStats::stat_name[j], ShardStats::stat_descr[j],
      nullptr, PerfCountersBuilder::PRIO_USEFUL);
  }
  perfstats = b.create_perf_counters();
  cct->get_perfcounters_collection()->add(perfstats);
}

// 配对释放原地构造的数组，进入析构前应结束外部句柄的使用。
BinnedLRUCache::~BinnedLRUCache() {
  // 原始存储没有数组析构语义，需要逐片显式调用析构函数。
  for (int i = 0; i < num_shards_; i++) {
    shards_[i].~BinnedLRUCacheShard();
  }
  // 所有片内哈希表清理完毕后再释放对齐存储。
  aligned_free(shards_);
  cct->get_perfcounters_collection()->remove(perfstats);
  delete perfstats;
  perfstats = nullptr;
  delete asok_hook;
  asok_hook = nullptr;
}

// 路由方保证片号在数组范围内，这里直接返回对应分片接口。
CacheShard* BinnedLRUCache::GetShard(int shard) {
  return reinterpret_cast<CacheShard*>(&shards_[shard]);
}

// 常量查询复用同一数组，片内计数仍由各片的锁保护。
const CacheShard* BinnedLRUCache::GetShard(int shard) const {
  return reinterpret_cast<CacheShard*>(&shards_[shard]);
}

// 直接从持有的句柄取值，同键替换不会改变已有句柄看到的对象。
rocksdb::Cache::ObjectPtr BinnedLRUCache::Value(Handle* handle) {
  return static_cast<const BinnedLRUHandle*>(handle)->value;
}

// 读取实际入账字节，允许免计费的独立句柄返回零。
size_t BinnedLRUCache::GetCharge(Handle* handle) const {
  return static_cast<const BinnedLRUHandle*>(handle)->charge;
}

// 从句柄恢复分片路由所需的哈希，已脱表时同样有效。
uint32_t BinnedLRUCache::GetHash(Handle* handle) const {
  return static_cast<const BinnedLRUHandle*>(handle)->hash;
}

// 未定义地址消毒器宏时只清空数组指针，片数未清零，后续析构仍会按片数访问数组。
void BinnedLRUCache::DisownData() {
// Do not drop data if compile with ASAN to suppress leak warning.
#ifndef __SANITIZE_ADDRESS__
  shards_ = nullptr;
#endif  // !__SANITIZE_ADDRESS__
}

// 辅助接口在句柄创建时已保存，读取时无需走基类的分片查找。
const rocksdb::Cache::CacheItemHelper*
BinnedLRUCache::GetCacheItemHelper(Handle* handle) const
{
  return static_cast<const BinnedLRUHandle*>(handle)->helper;
}

// 新版单项遍历从传入句柄直接借用键、值和辅助接口，不查询当前映射或增加引用。
#if CEPH_ROCKSDB_SINCE(9, 7)
void BinnedLRUCache::ApplyToHandle(
    rocksdb::Cache* /*cache*/, Handle* handle,
    const std::function<void(const rocksdb::Slice& key,
                             rocksdb::Cache::ObjectPtr value, size_t charge,
                             const rocksdb::Cache::CacheItemHelper* helper)>&
        callback)
{
  // the handle need only be layout compatible, so "cache" is unused
  auto h = static_cast<BinnedLRUHandle*>(handle);
  callback(h->key(), h->value, h->charge, h->helper);
}
#endif

size_t BinnedLRUCache::TEST_GetLRUSize() {
  size_t lru_size_of_all_shards = 0;
  for (int i = 0; i < num_shards_; i++) {
    lru_size_of_all_shards += shards_[i].TEST_GetLRUSize();
  }
  return lru_size_of_all_shards;
}

// 统一下发高优先级比例，各片独立完成超额条目的降级。
void BinnedLRUCache::SetHighPriPoolRatio(double high_pri_pool_ratio) {
  for (int i = 0; i < num_shards_; i++) {
    // 逐片取得片锁，更新过程中各片可能暂时使用不同比例。
    shards_[i].SetHighPriPoolRatio(high_pri_pool_ratio);
  }
}

// 按各片配置一致的约定读取比例，无分片时保留零值。
double BinnedLRUCache::GetHighPriPoolRatio() const {
  double result = 0.0;
  if (num_shards_ > 0) {
    // 首片的比例代表配置值，无需按片内占用加权。
    result = shards_[0].GetHighPriPoolRatio();
  }
  return result;
}

// 汇总仍在高优先级链段内的字节，作为首级预算的需求依据。
size_t BinnedLRUCache::GetHighPriPoolUsage() const {
  // We will not lock the cache when getting the usage from shards.
  size_t usage = 0;
  for (int s = 0; s < num_shards_; s++) {
    // 每片独立采样，已固定和已经降级的高优先级项不计入此项。
    usage += shards_[s].GetHighPriPoolUsage();
  }
  return usage;
}

// PriCache

// 按管理器当前询问的等级估算需求，只报告本轮尚未分到的部分。
int64_t BinnedLRUCache::request_cache_bytes(PriorityCache::Priority pri, uint64_t total_cache) const
{
  // 同一等级可能经过多轮分配，先读取先前各轮已获字节。
  int64_t assigned = get_cache_bytes(pri);
  int64_t request = 0;

  // 首级、末级和中间等级分别使用专用池、余量和年龄区间。
  switch(pri) {
  // PRI0 is for rocksdb's high priority items (indexes/filters)
  case PriorityCache::Priority::PRI0:
    {
      // Because we want the high pri cache to grow independently of the low
      // pri cache, request a chunky allocation independent of the other
      // priorities.
      // 以高优先级池实际用量单独申请，分块函数会预留六十四 MiB 再向上对齐。
      request = PriorityCache::get_chunk(GetHighPriPoolUsage(), total_cache);
      break;
    }
  case PriorityCache::Priority::LAST:
    {
      // 末级先取窗口容量作为排他上界，实际有效范围由分片裁剪。
      auto max = get_bin_count();
      // 以全部计费量为起点，减去专用池和窗口内的普通池占用。
      request = GetUsage();
      request -= GetHighPriPoolUsage();
      // 余量可包含已轮出窗口的旧项以及没有挂链的固定项。
      request -= sum_bins(0, max);
      break;
    }
  default:
    {
      // 只有中间等级才按相邻两个累计上界计算区间。
      ceph_assert(pri > 0 && pri < PriorityCache::Priority::LAST);
      auto prev_pri = static_cast<PriorityCache::Priority>(pri - 1);
      // 首个中间等级的前一级是首级，其上界按零处理。
      uint64_t start = get_bins(prev_pri);
      uint64_t end = get_bins(pri);
      // 起点包含在内，终点留给下一级，逆序或相等的边界不会累加字节。
      request = sum_bins(start, end);
      break;
    }
  }
  // 扣除已经分到的预算，需求下降或跨片采样产生负差时不再追加。
  request = (request > assigned) ? request - assigned : 0;
  ldout(cct, 10) << __func__ << " Priority: " << static_cast<uint32_t>(pri)
                 << " Request: " << request << dendl;
  return request;
}

// 把管理器分配的各级字节提交为新总容量，再按首级份额调整专用池。
int64_t BinnedLRUCache::commit_cache_size(uint64_t total_bytes)
{
  size_t old_bytes = GetCapacity();
  // 汇总各级预算后统一预留余量并按总内存决定的粒度向上取整。
  int64_t new_bytes = PriorityCache::get_chunk(
      get_cache_bytes(), total_bytes);
  ldout(cct, 10) << __func__ << " old: " << old_bytes
                 << " new: " << new_bytes << dendl;
  // 先按新容量逐片调容，缩容可能立即淘汰未固定条目。
  SetCapacity((size_t) new_bytes);

  double ratio = 0;
  // 以包含预留量的提交容量作分母，零容量时维持零比例。
  if (new_bytes > 0) {
    int64_t pri0_bytes = get_cache_bytes(PriorityCache::Priority::PRI0);
    // 将首级获配字节折算为各片共用的高优先级比例。
    ratio = (double) pri0_bytes / new_bytes;
  }
  ldout(cct, 5) << __func__ << " High Pri Pool Ratio set to " << ratio << dendl;
  // 新比例基于刚提交的容量生效，各片按需把超额项降级。
  SetHighPriPoolRatio(ratio);

  // not related to cache size, but called periodically
  UpdatePerfCounters();
  // 返回已提交的目标字节，管理器据此区分实际分配与额外预留。
  return new_bytes;
}

void BinnedLRUCache::UpdatePerfCounters() {
  ShardStats stats;
  for (int i = 0; i < num_shards_; i++) {
    ShardStats s = shards_[i].GetStats();
    stats.add(s);
  }
  //set these
  for (int j = l_capacity ; j <= l_elems; j++) {
    perfstats->set(1 + j, stats[j]);
  }
  //increment these, so one can reset perf counters
  ShardStats tmp = stats;
  tmp.sub(prev_stats);
  for (int j = l_inserts; j <= l_misses; j++) {
    perfstats->inc(1 + j, tmp[j]);
  }
  prev_stats = stats;
}

void BinnedLRUCache::printshard(int shard_no, std::stringstream& out) {
  if (shard_no < num_shards_) {
    shards_[shard_no].print_bins(out);
  }
}

// 管理器触发窗口轮转时，依次为每片加入一个新周期。
void BinnedLRUCache::shift_bins() {
  for (int s = 0; s < num_shards_; s++) {
    // 各片单独加锁，跨片入链可能落在轮转边界的两侧。
    shards_[s].shift_bins();
  }
}

// 以相同的起止下标汇总各片普通池的年龄分布。
uint64_t BinnedLRUCache::sum_bins(uint32_t start, uint32_t end) const {
  uint64_t bytes = 0;
  for (int s = 0; s < num_shards_; s++) {
    // 每片只累加已有周期，窗口尚未填满的部分不贡献字节。
    bytes += shards_[s].sum_bins(start, end);
  }
  return bytes;
}

// 读取统一设置的窗口长度，尚无分片时返回零。
uint32_t BinnedLRUCache::get_bin_count() const {
  uint32_t result = 0;
  if (num_shards_ > 0) {
    // 取首片的缓冲区容量，无需累加各片桶数。
    result = shards_[0].get_bin_count();
  }
  return result;
}

// 把优先级边界中的最大值作为每片的历史窗口长度。
void BinnedLRUCache::set_bin_count(uint32_t count) {
  for (int s = 0; s < num_shards_; s++) {
    // 只调整窗口容量，新的计数器由后续轮转创建。
    shards_[s].set_bin_count(count);
  }
}

// 工厂先校验显式配置，再将自动分片设置解析为实际位数。
std::shared_ptr<rocksdb::Cache> NewBinnedLRUCache(
    CephContext *c,
    const std::string& name,
    size_t capacity,
    int num_shard_bits,
    bool strict_capacity_limit,
    double high_pri_pool_ratio) {
  // 二十位及以上对应至少百万片，直接返回空缓存。
  if (num_shard_bits >= 20) {
    return nullptr;  // the cache cannot be sharded into too many fine pieces
  }
  // 高优先级比例允许零和一，越界时由上层处理创建失败。
  if (high_pri_pool_ratio < 0.0 || high_pri_pool_ratio > 1.0) {
    // invalid high_pri_pool_ratio
    return nullptr;
  }
  // 任意负位数都表示自动选择，显式零位则保留单片。
  if (num_shard_bits < 0) {
    // 默认位数按总字节预算估算，最多六位。
    num_shard_bits = GetDefaultCacheShardBits(capacity);
  }
  // 返回共享缓存供块表选项持有，分配异常不会在此转换为空指针。
  return std::make_shared<BinnedLRUCache>(
      c, name, capacity, num_shard_bits, strict_capacity_limit, high_pri_pool_ratio);
}

}  // namespace rocksdb_cache
