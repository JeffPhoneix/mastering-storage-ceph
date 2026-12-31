// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/dout.h"
#include "common/debug.h"

#include "BlueStore.h"
#include "BlueStore_objects.h"
#include "BlueStore_components.h"
#include "BlueStore_inlines.h"
#include "Compression.h"
#include "bluestore_common.h"
#include "os/kv.h"
#include "common/pretty_binary.h"

#define dout_context cct
#define dout_subsys ceph_subsys_bluestore

using std::min;
using std::numeric_limits;
using std::less;
using std::list;
using std::map;
using std::max;
using std::ostream;
using std::set;
using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;

// 跨片编号沿用 Blob 字段的有符号类型，负数留作未分配标记。
using bid_t = decltype(bluestore::Blob::id);

// 从对象键解析出包含分片信息的对象标识。
template<typename S>
int get_key_object(const S& key, ghobject_t* oid);

// 构造查询主记录所需的二进制对象键。
template<typename S>
void get_object_key(CephContext* cct, const ghobject_t& oid, S* key);

// Extent

void bluestore::Extent::dump(Formatter* f) const
{
  f->dump_unsigned("logical_offset", logical_offset);
  f->dump_unsigned("length", length);
  f->dump_unsigned("blob_offset", blob_offset);
  f->dump_object("blob", *blob);
}

namespace bluestore {
ostream& operator<<(ostream& out, const bluestore::Extent& e)
{
  return out << std::hex << "0x" << e.logical_offset << "~" << e.length
	     << ": 0x" << e.blob_offset << "~" << e.length << std::dec
	     << " " << *e.blob;
}
}

// OnodeSpace

#undef dout_prefix
#define dout_prefix *_dout << "bluestore.OnodeSpace(" << this << " in " << cache << ") "

// 将刚装入的候选节点发布到集合的名字表，返回实际占用该名字的节点。
bluestore::OnodeRef bluestore::OnodeSpace::add_onode(const ghobject_t& oid,
  OnodeRef& o)
{
  // 同一分片锁覆盖插表与缓存登记，避免查找或淘汰看到半完成的状态。
  std::lock_guard l(cache->lock);
  // add entry or return existing one
  // 以对象名尝试插入，保留先到者的引用。
  auto p = onode_map.emplace(oid, o);
  // 并发读者在查库期间可能已经装入同名对象。
  if (!p.second) {
    ldout(cache->cct, 30) << __func__ << " " << oid << " " << o
      << " raced, returning existing " << p.first->second
      << dendl;
    // 返回表中已有实例，当前候选不重复登记到缓存。
    return p.first->second;
  }
  ldout(cache->cct, 20) << __func__ << " " << oid << " " << o << dendl;
  // 调用者和名字表都持有新节点，_add 只计数，解除固定时再按 exists 决定挂入 LRU 或摘表。
  cache->_add(o.get(), 1);
  // 新增条目后尝试回收分片中可淘汰的节点。
  cache->_trim_some();
  // 调用者与名字表分别持有新节点。
  return o;
}

// 缓存已处理摘链和计数后，在持有分片锁的路径中撤销名字引用。
void bluestore::OnodeSpace::_remove(const ghobject_t& oid)
{
  ldout(cache->cct, 20) << __func__ << " " << oid << " " << dendl;
  // 擦除表项会释放一份强引用，其他持有者仍能使用节点。
  onode_map.erase(oid);
}

// 只查询集合的内存索引，是否需要查库由 get_onode 判断。
bluestore::OnodeRef bluestore::OnodeSpace::lookup(const ghobject_t& oid)
{
  ldout(cache->cct, 30) << __func__ << dendl;
  OnodeRef o;

  {
    // 与清表、改名和淘汰互斥，在锁内完成查找和引用取得。
    std::lock_guard l(cache->lock);
    auto p = onode_map.find(oid);
    // 未命中时保留空引用，尚不能断定持久记录缺失。
    if (p == onode_map.end()) {
      ldout(cache->cct, 30) << __func__ << " " << oid << " miss" << dendl;
    }
    else {
      ldout(cache->cct, 30) << __func__ << " " << oid << " hit " << p->second
	<< " " << p->second->nref
	<< " " << p->second->cached
	<< dendl;
      // This will pin onode and implicitly touch the cache when Onode
      // eventually will become unpinned
      // 复制强引用使节点在解锁后仍存活，命中也可能是旧名占位。
      o = p->second;
    }
  }

  // 这里返回的是缓存引用，调用者仍须按操作要求判断逻辑存在性。
  return o;
}

// 撤销本集合的缓存登记，同时保留外部仍持有的节点。
void bluestore::OnodeSpace::clear()
{
  // 清理期间阻止同一分片上的查找和淘汰交错修改名字表。
  std::lock_guard l(cache->lock);
  ldout(cache->cct, 10) << __func__ << " " << onode_map.size() << dendl;
  // 表引用仍有效时逐个撤销缓存计数和可能存在的链表链接。
  for (auto& p : onode_map) {
    cache->_rm(p.second.get());
  }
  // 最后统一释放表引用，避免先销毁节点再访问其缓存链接。
  onode_map.clear();
}

// 检查集合当前还有没有缓存条目，逻辑不存在的占位也算在内。
bool bluestore::OnodeSpace::empty()
{
  // 与并发插入和摘除使用同一把分片锁。
  std::lock_guard l(cache->lock);
  return onode_map.empty();
}

// 上层已安排删除旧键并登记新节点，这里切换内存中的新旧名字。
void bluestore::OnodeSpace::rename(
  OnodeRef& oldo,
  const ghobject_t& old_oid,
  const ghobject_t& new_oid,
  const mempool::bluestore_cache_meta::string& new_okey)
{
  // 在一个临界区内替换两处索引和节点身份，查找者不会看到中间状态。
  std::lock_guard l(cache->lock);
  ldout(cache->cct, 30) << __func__ << " " << old_oid << " -> " << new_oid
    << dendl;
  // 同时定位源条目及可能残留的目标占位。
  auto po = onode_map.find(old_oid);
  auto pn = onode_map.find(new_oid);
  // 源和目标必须对应不同位置。
  ceph_assert(po != pn);

  // 源节点由调用者持有，必须仍能在旧名下找到。
  ceph_assert(po != onode_map.end());
  // _rename 已拒绝逻辑存在的目标，这里只清理已缓存的目标占位。
  if (pn != onode_map.end()) {
    ldout(cache->cct, 30) << __func__ << "  removing target " << pn->second
      << dendl;
    // 先撤销缓存登记，再放掉目标名字持有的引用。
    cache->_rm(pn->second.get());
    onode_map.erase(pn);
  }
  // 临时保活原节点，随后旧名槽位将改指新占位。
  OnodeRef o = po->second;

  // install a non-existent onode at old location
  // 沿用旧键构造不存在的占位，_rename 返回前会用 note_modified_object 将它留在事务中。
  oldo.reset(new Onode(o->c, old_oid, o->key));
  // 让旧名查询命中占位，防止旧键删除生效前从 KV 读回原对象。
  po->second = oldo;
  // 占位也纳入缓存计数，解除固定时可由缓存移除。
  cache->_add(oldo.get(), 1);
  // add at new position and fix oid, key.
  // This will pin 'o' and implicitly touch cache
  // when it will eventually become unpinned
  // 新名继续引用原实例，已有映射和写缓冲随实例保留。
  onode_map.insert(std::make_pair(new_oid, o));

  // 更新对象名和后续编码使用的主键，分片键也将据此派生。
  o->oid = new_oid;
  o->key = new_okey;
  // 新增旧名占位后检查分片是否需要回收。
  cache->_trim_some();
}

// 在缓存节点中寻找首个满足调用方条件的对象。
bool bluestore::OnodeSpace::map_any(std::function<bool(Onode*)> f)
{
  // 谓词执行期间持有分片锁，裸指针由表引用保活。
  std::lock_guard l(cache->lock);
  ldout(cache->cct, 20) << __func__ << dendl;
  // 遍历缓存条目，包括尚未提交修改的节点。
  for (auto& i : onode_map) {
    // 命中即可结束，例如集合回收只需知道是否仍有在途修改。
    if (f(i.second.get())) {
      return true;
    }
  }
  // 空表或全部不匹配时返回假。
  return false;
}

template <int LogLevelV = 30>
void bluestore::OnodeSpace::dump(CephContext* cct)
{
  for (auto& i : onode_map) {
    ldout(cct, LogLevelV) << i.first << " : " << i.second
      << " " << i.second->nref
      << " " << i.second->cached
      << dendl;
  }
}

// OldExtent
// 保存被覆盖的片段，并立即核算它在原 Blob 中放弃的引用。
bluestore::OldExtent* bluestore::OldExtent::create(bluestore::CollectionRef c,
  uint32_t lo,
  uint32_t o,
  uint32_t l,
  BlobRef& b)
{
  // 记录对象起点、Blob 内起点和本次移除的字节长度。
  OldExtent* oe = new OldExtent(lo, o, l, b);
  // 按 Blob 内坐标扣减，物理候选段留给后续共享引用核算。
  b->put_ref(c.get(), o, l, &(oe->r));
  // 扣减之后再判断是否为最后一段，便于只结算一次压缩载荷。
  oe->blob_empty = !b->is_referenced();
  return oe;
}

// Collection

#undef dout_prefix
#define dout_prefix *_dout << "bluestore(" << store->path << ").collection(" << cid << " " << this << ") "
#undef dout_context
#define dout_context store->cct

// 建立集合身份并分别关联数据缓存与元数据缓存。
bluestore::Collection::Collection(BlueStore* store_,
  OnodeCacheShard* oc, BlueStore::BufferCacheShard* bc, coll_t cid)
  : ObjectStore::CollectionImpl(store_->cct, cid),
  store(store_),
  // 数据缓冲和 Blob 计数归入传入的数据分片。
  cache(bc),
  exists(true),
  // 名字表由元数据分片的锁保护。
  onode_space(oc),
  // 未指定通知队列时由 BlueStore 的 finisher 接收回调。
  commit_queue(nullptr)
{
}

// 在排序队列锁内检查队尾并按需挂入回调，与 _txc_committed_kv 分发回调互斥。
bool bluestore::Collection::flush_commit(Context* c)
{
  // 返回假表示回调已挂到队尾事务，返回真时没有接管回调。
  return osr->flush_commit(c);
}

// 等到集合队尾已提交给 KV 或队列清空。
void bluestore::Collection::flush()
{
  // 每轮最多等一秒，超时继续复查队尾是否达到 KV_SUBMITTED，无需等到 KV_DONE。
  osr->flush();
}

// 删除集合时排除正在准备的最后一笔事务，避免等待自己。
void bluestore::Collection::flush_all_but_last()
{
  // 队列只剩当前事务或倒数第二笔已提交给 KV 即可继续。
  osr->flush_all_but_last();
}

// 解码 Blob 时按共享编号关联内存状态，引用表按需读取。
void bluestore::Collection::open_shared_blob(uint64_t sbid, BlobRef b)
{
  // 同一个 Blob 不应重复绑定共享句柄。
  ceph_assert(!b->get_shared_blob());
  const bluestore_blob_t& blob = b->get_blob();
  // 普通 Blob 没有共享编号，无需访问集合索引。
  if (!blob.is_shared()) {
    return;
  }

  // 在集合索引锁内查找并取得仍存活的实例引用。
  SharedBlobRef sb = shared_blob_set.lookup(sbid);
  // 命中时复用已有状态，避免为同一编号另建引用表。
  if (sb) {
    b->set_shared_blob(sb);
    ldout(store->cct, 10) << __func__ << " sbid 0x" << std::hex << sbid
      << std::dec << " had " << *b->get_shared_blob() << dendl;
  }
  else {
    // 未命中时先以编号构造未加载实例，由 Blob 持有强引用。
    b->set_shared_blob(new SharedBlob(sbid, this));
    // 向集合登记裸指针，供后续解码查找。
    shared_blob_set.add(this, b->get_shared_blob().get());
    ldout(store->cct, 10) << __func__ << " sbid 0x" << std::hex << sbid
      << std::dec << " opened " << *b->get_shared_blob()
      << dendl;
  }
}

// 在修改共享区间引用前从独立的 KV 记录恢复物理引用表。
void bluestore::Collection::load_shared_blob(SharedBlobRef sb)
{
  // 已加载的实例可能已有内存修改，不能再用旧值覆盖。
  if (!sb->is_loaded()) {

    bufferlist v;
    string key;
    // 切换联合体之前先取出原共享编号。
    auto sbid = sb->get_sbid();
    // 按共享编号构造独立于对象名的键。
    get_shared_blob_key(sbid, &key);
    // 在共享记录前缀下读取编码值。
    int r = store->get_kv()->get(PREFIX_SHARED_BLOB, key, &v);
    // 已声明共享却读不到记录时无法安全推断物理引用数。
    if (r < 0) {
      lderr(store->cct) << __func__ << " sbid 0x" << std::hex << sbid
	<< std::dec << " not found at key "
	<< pretty_binary_string(key) << dendl;
      // 读取失败直接终止，不能按空引用表继续回收。
      ceph_abort_msg("uh oh, missing shared_blob");
    }

    // 将联合体切到持久记录指针，并保留原编号。
    sb->loaded = true;
    sb->persistent = new bluestore_shared_blob_t(sbid);
    auto p = v.cbegin();
    // 从值起点恢复各磁盘区间的引用次数。
    decode(*(sb->persistent), p);
    ldout(store->cct, 10) << __func__ << " sbid 0x" << std::hex << sbid
      << std::dec << " loaded shared_blob " << *sb << dendl;
  }
}

// 首次共享时把源 Blob 已占用的物理区间登记为第一份引用。
void bluestore::Collection::make_blob_shared(uint64_t sbid, BlobRef b)
{
  ldout(store->cct, 10) << __func__ << " " << *b << dendl;

  // update blob
  bluestore_blob_t& blob = b->dirty_blob();
  // 后续编码须随布局写出共享编号。
  blob.set_flag(bluestore_blob_t::FLAG_SHARED);
  // drop any unused parts, unlikely we could use them in future
  // 转为共享后不再保留供原地利用的未用区域标志。
  blob.clear_flag(bluestore_blob_t::FLAG_HAS_UNUSED);
  // update shared blob
  // 由当前 Blob 持有新建的共享实例。
  b->set_shared_blob(new SharedBlob(sbid, this));
  // 这是新分配的编号，直接创建空引用表，无需读库。
  b->get_shared_blob()->loaded = true;
  b->get_shared_blob()->persistent = new bluestore_shared_blob_t(sbid);
  // 先登记到所属集合，便于按编号复用。
  shared_blob_set.add(this, b->get_shared_blob().get());
  // 遍历物理布局而非逻辑映射，避免同一物理段被重复登记。
  for (auto p : blob.get_extents()) {
    // 跳过只占逻辑位置的空洞。
    if (p.is_valid()) {
      // 以设备字节地址和物理长度登记源持有的引用。
      b->get_shared_blob()->get_ref(
	p.offset,
	p.length);
    }
  }
  ldout(store->cct, 20) << __func__ << " now " << *b << dendl;
}

// 上层核对剩余引用后撤销共享状态，交回待删键的原编号。
uint64_t bluestore::Collection::make_blob_unshared(SharedBlob* sb)
{
  ldout(store->cct, 10) << __func__ << " " << *sb << dendl;
  // 调用者须已加载并核实共享表。
  ceph_assert(sb->is_loaded());

  // 先保存编号，随后联合体会改回未加载状态。
  uint64_t sbid = sb->get_sbid();
  // 撤下索引，阻止后续按原编号找到此实例。
  shared_blob_set.remove(sb);
  // 废弃持久引用表并把未加载编号清零。
  sb->loaded = false;
  delete sb->persistent;
  sb->sbid_unloaded = 0;
  ldout(store->cct, 20) << __func__ << " now " << *sb << dendl;
  // 调用者据此在事务中删除共享键并更新相关 Blob 标志。
  return sbid;
}

// 先查询集合缓存，缺失时依操作语义读取主记录或创建占位。
BlueStore::OnodeRef bluestore::Collection::get_onode(
  const ghobject_t& oid,
  bool create,
  bool is_createop)
{
  // 允许创建时必须持集合写锁，纯查询也至少要持读锁。
  ceph_assert(create ? ceph_mutex_is_wlocked(lock) : ceph_mutex_is_locked(lock));

  spg_t pgid;
  // PG 集合按当前划分位数检查请求对象的哈希归属。
  if (cid.is_pg(&pgid)) {
    // 哈希不匹配表示路由前提失效，不能当成普通缺失。
    if (!oid.match(cnode.bits, pgid.ps())) {
      lderr(store->cct) << __func__ << " oid " << oid << " not part of "
	<< pgid << " bits " << cnode.bits << dendl;
      ceph_abort();
    }
  }

  // 名字表查询只在取得节点引用时占用缓存分片锁。
  OnodeRef o = onode_space.lookup(oid);
  // 命中后直接返回，包括事务为旧名保留的不存在节点。
  if (o) {
    store->logger->inc(l_bluestore_onode_hits);
    return o;
  }
  store->logger->inc(l_bluestore_onode_misses);
  auto start = mono_clock::now(); //miss
  BLUE_SCOPE(get_onode);
  string key;
  // 缓存未命中才构造 KV 主键，后续查库不持名字表锁。
  get_object_key(store->cct, oid, &key);

  ldout(store->cct, 20) << __func__ << " oid " << oid << " key "
    << pretty_binary_string(key) << dendl;

  bufferlist v;
  // 显式创建跳过读取时沿用缺失结果。
  int r = -ENOENT;
  Onode* on;
  // 缓存未命中时只有 OP_CREATE 跳过查库，OP_WRITE 即使允许创建也要先查旧值。
  if (!is_createop) {
    // 以显式字节长度传递二进制键，保留其中的零字节。
    r = store->get_kv()->get(PREFIX_OBJ, key.c_str(), key.size(), &v);
    ldout(store->cct, 20) << " r " << r << " v.len " << v.length() << dendl;
  }
  // 空值只接受缺失语义，其他读取错误不能伪装成新对象。
  if (v.length() == 0) {
    ceph_assert(r == -ENOENT);
    // 不允许创建时直接返回空引用，不向缓存插入占位。
    if (!create) {
      store->logger->tinc(l_bluestore_onode_miss_lat, mono_clock::now() - start);
      return OnodeRef();
    }
  }
  else {
    // 有编码内容时要求查库成功。
    ceph_assert(r >= 0);
  }

  // new object, load onode if available
  // 允许用空值构造占位，非空值按存储实例的分段格式解码。
  on = Onode::create_decode(this, oid, key, v, true, store->segment_size != 0);
  // 将解码交出的裸指针纳入强引用管理。
  o.reset(on);
  store->logger->tinc(l_bluestore_onode_miss_lat, mono_clock::now() - start);
  // 查库期间其他读者可能抢先入表，必须返回插入操作选出的实例。
  return onode_space.add_onode(oid, o);
}

// 在集合拆分或合并时按目标 PG 归属迁移缓存及其计数。
void bluestore::Collection::split_cache(
  Collection* dest)
{
  ldout(store->cct, 10) << __func__ << " to " << dest << dendl;

  // 分别取得两端的元数据分片，数据分片由集合直接持有。
  auto* ocache = get_onode_cache();
  auto* ocache_dest = dest->get_onode_cache();

  // lock cache shards
  // 联合锁定两端名字表和数据缓存，避免交叉迁移时按相反顺序等锁。
  std::lock(ocache->lock, ocache_dest->lock, cache->lock, dest->cache->lock);
  // 四个守卫接管已取得的锁，退出函数时统一释放。
  std::lock_guard l(ocache->lock, std::adopt_lock);
  std::lock_guard l2(ocache_dest->lock, std::adopt_lock);
  std::lock_guard l3(cache->lock, std::adopt_lock);
  std::lock_guard l4(dest->cache->lock, std::adopt_lock);

  // 以目标划分位数和 PG 种子判断每个对象的去向。
  int destbits = dest->cnode.bits;
  spg_t destpg;
  bool is_pg = dest->cid.is_pg(&destpg);
  // 迁移目标必须能解析为 PG。
  ceph_assert(is_pg);

  auto p = onode_space.onode_map.begin();
  // 留在原集合时手动前进，迁走时使用 erase 返回的下一项。
  while (p != onode_space.onode_map.end()) {
    OnodeRef o = p->second;
    // 不匹配目标前缀的节点仍由源集合管理。
    if (!p->second->oid.match(destbits, destpg.pgid.ps())) {
      // onode does not belong to this child
      ldout(store->cct, 20) << __func__ << " not moving " << o << " " << o->oid
	<< dendl;
      ++p;
    }
    else {
      ldout(store->cct, 20) << __func__ << " moving " << o << " " << o->oid
	<< dendl;

      // ensuring that nref is always >= 2 and hence onode is pinned
      // 跨越旧表摘除与新表插入的间隙保持固定，避免中途触发解除固定。
      OnodeRef o_pin = o;

      // 从源索引摘除并在目标名字表建立强引用。
      p = onode_space.onode_map.erase(p);
      dest->onode_space.onode_map[o->oid] = o;
      // 仅已登记的节点需要迁移固定项的缓存统计。
      if (o->cached) {
	get_onode_cache()->_move_pinned(dest->get_onode_cache(), o.get());
      }
      // 后续释放引用时须在目标集合查找缓存分片。
      o->c = dest;

      // move over shared blobs and buffers.  cover shared blobs from
      // both extent map and spanning blob map (the full extent map
      // may not be faulted in)

      // 每个 Blob 只迁一次计数，多个 Blob 还可能共用一个共享实例。
      auto rehome_blob = [&](Blob* b) {
	// 从源数据缓存扣减并向目标补记同一个 Blob。
	cache->rm_blob();
	dest->cache->add_blob();
	SharedBlob* sb = b->get_shared_blob().get();
	// 让此后析构从目标缓存归还计数。
	b->collection = dest;
	// 只有绑定了共享记录才要迁移共享索引。
	if (sb) {
	  // 其他 Blob 已搬过同一实例时不重复摘表。
	  if (sb->collection == dest) {
	    ldout(store->cct, 20) << __func__ << "  already moved " << *sb
	      << dendl;
	    return;
	  }
	  ldout(store->cct, 20) << __func__ << "  moving " << *b << dendl;
	  ldout(store->cct, 20) << __func__ << "  moving " << *sb << dendl;
	  // 先从源集合移除裸指针，再按原编号登记到目标。
	  shared_blob_set.remove(sb);
	  dest->shared_blob_set.add(dest, sb);
	  sb->collection = dest;
	}
	};

      // 清空驻留映射引用的临时编号，供本轮去重。
      for (auto& e : o->extent_map.extent_map) {
	e.blob->last_encoded_id = -1;
      }
      // 跨片表可能包含未加载分片的 Blob，也须先重置。
      for (auto& b : o->extent_map.spanning_blob_map) {
	b.second->last_encoded_id = -1;
      }

      // 逐个移动对象缓冲，保留原有数据和对象内偏移。
      for (auto& b : o->bc.buffer_map) {
	// 迁移要求写入中的缓冲已收尾。
	ceph_assert(!b.is_writing());
	ldout(store->cct, 1)
	  << __func__ << "   moving " << b << dendl;
	// 由目标缓存接管源分片中的缓冲登记。
	dest->cache->_move(cache, &b);
      }
      // 每条映射单独转移计数，同一 Blob 的多条映射只迁一次底层实例。
      for (auto& e : o->extent_map.extent_map) {
	cache->rm_extent();
	dest->cache->add_extent();
	Blob* tb = e.blob.get();
	// 负值表示本轮尚未迁移，完成后置零供后续引用跳过。
	if (tb->last_encoded_id == -1) {
	  rehome_blob(tb);
	  tb->last_encoded_id = 0;
	}
      }
      // 再检查跨片表，补迁未从驻留映射访问到的实例。
      for (auto& b : o->extent_map.spanning_blob_map) {
	Blob* tb = b.second.get();
	// 只处理仍保留初始标记的跨片 Blob。
	if (tb->last_encoded_id == -1) {
	  // Having blob in spanning but not mapped is an error.
	  // It will be dropped during encode_some(),
	  // but in the meantime we want cache to be consistent.
	  ldout(store->cct, 10) << __func__ << " spanning blob not in map " << *tb << dendl;
	  // 即使当前没有映射指向它，析构时也须在正确分片扣账。
	  rehome_blob(tb);
	  tb->last_encoded_id = 0;
	}
      }
    }
  }
  // The cache has now more elements.
  // Trimming right away will cause stalls.
  // It will get adjusted in MempoolThread
}

// Blob

namespace bluestore {
  ostream& operator<<(ostream& out, const bluestore::Blob& b)
  {
    out << "Blob(" << &b;
    if (b.is_spanning()) {
      out << " spanning " << b.id;
    }
    out << " " << b.get_blob() << " " << b.get_blob_use_tracker();
    if (b.shared_blob) {
      out << " " << *b.shared_blob;
    } else {
      out << " (shared_blob=NULL)";
    }
    out << ")";
    return out;
  }
}

#undef dout_prefix
#define dout_prefix *_dout << "bluestore.blob(" << this << ") "
#undef dout_context
#define dout_context collection->store->cct

// 从最终所属的数据缓存扣除本实例的计数。
bluestore::Blob::~Blob()
{
 again:
  auto coll_cache = get_cache();
  // 无集合关联的实例未计入缓存，可直接析构。
  if (coll_cache) {
    // 与 split_cache 迁移计数使用同一把数据分片锁。
    std::lock_guard l(coll_cache->lock);
    // 等锁期间若归属已变，离开守卫释放旧锁并重取当前分片。
    if (coll_cache != get_cache()) {
      goto again;
    }
    // 只有锁与当前归属一致时才扣账。
    coll_cache->rm_blob();
  }
}

void bluestore::Blob::dump(Formatter* f) const
{
  if (is_spanning()) {
    f->dump_unsigned("spanning_id ", id);
  }
  blob.dump(f);
  if (shared_blob) {
    f->dump_object("shared", *shared_blob);
  }
}

// 对 Blob 内的逻辑字节区间增加引用，首次使用时建立计数表。
void bluestore::Blob::get_ref(
  bluestore::Collection *coll,
  uint32_t offset,
  uint32_t length)
{
  // Caller has to initialize Blob's logical length prior to increment 
  // references.  Otherwise one is neither unable to determine required
  // amount of counters in case of per-au tracking nor obtain min_release_size
  // for single counter mode.
  // 布局长度必须先确定，否则无法选择释放粒度和计数容量。
  ceph_assert_decode(get_blob().get_logical_length() != 0);
  dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
           << std::dec << " " << *this << dendl;

  // 尚无跟踪状态时按完整逻辑长度初始化。
  if (used_in_blob.is_empty()) {
    // 压缩布局整块释放，普通布局兼顾最小分配单元和校验块。
    uint32_t min_release_size =
      get_blob().get_release_size(coll->store->get_min_alloc_size());
    uint64_t l = get_blob().get_logical_length();
    dout(20) << __func__ << " init 0x" << std::hex << l << ", "
             << min_release_size << std::dec << dendl;
    // 使用字节容量和释放粒度确定单计数或分单元计数。
    used_in_blob.init(l, min_release_size);
  }
  // 只增加实际映射的逻辑字节，不能把对齐填充计入。
  used_in_blob.get(
    offset,
    length);
}

// 扣除逻辑引用并用本次可释放的物理段覆盖输出向量。
bool bluestore::Blob::put_ref(
  bluestore::Collection *coll,
  uint32_t offset,
  uint32_t length,
  PExtentVector *r)
{
  PExtentVector logical;

  dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
           << std::dec << " " << *this << dendl;
  
  // 先收集使用量归零的逻辑单元，同时判断整个 Blob 是否已空。
  bool empty = used_in_blob.put(
    offset,
    length,
    &logical);
  // 即使没有可释放单元也要丢弃上次输出。
  r->clear();
  // nothing to release
  // 仍有引用且没有完整单元可回收时保持物理布局不变。
  if (!empty && logical.empty()) {
    return false;
  }

  bluestore_blob_t& b = dirty_blob();
  // 将释放范围转为物理段，整体为空时取出所有有效分配。
  return b.release_extents(empty, logical, r);
}

/// Signals that a range [offset~length] is no longer used.
/// Collects allocation units that became unused into *released_disk.
/// Returns:
///   disk space size to release
// 向调用者已有的释放列表追加区间，返回新增的物理字节数。
uint32_t bluestore::Blob::put_ref_accumulate(
  BlueStore::Collection* coll, //FIXME: redundant
  uint32_t offset,
  uint32_t length,
  PExtentVector* released_disk)
{
  // 零长度不能作为一次有效扣减。
  ceph_assert(length > 0);
  uint32_t res = 0;
  // 在 Blob 坐标中取得此次可移除的连续范围。
  auto [in_blob_offset, in_blob_length] = used_in_blob.put_simple(offset, length);
  // 没有完整释放单元时返回零，保留先前积累的结果。
  if (in_blob_length != 0) {
    bluestore_blob_t& b = dirty_blob();
    // 从物理布局摘除对应分配，共享时还需上层过滤。
    res = b.release_extents(in_blob_offset, in_blob_length, released_disk);
    return res;
  }
  return res;
}

// 判断写入能否利用现有空洞或扩展尾部，成功时可能缩短请求。
bool bluestore::Blob::can_reuse_blob(uint32_t min_alloc_size,
                		     uint32_t target_blob_size,
		                     uint32_t b_offset,
		                     uint32_t *length0) {
  // 分配粒度和目标容量均须为正字节数。
  ceph_assert(min_alloc_size);
  ceph_assert(target_blob_size);
  // 不可修改的布局不能接纳新分配。
  if (!get_blob().is_mutable()) {
    return false;
  }

  // 先用本地副本计算排他末端，拒绝时保留调用者长度。
  uint32_t length = *length0;
  uint32_t end = b_offset + length;

  // Currently for the sake of simplicity we omit blob reuse if data is
  // unaligned with csum chunk. Later we can perform padding if needed.
  // 有校验时首尾都要落在校验块边界，此路径不补齐。
  if (get_blob().has_csum() &&
     ((b_offset % get_blob().get_csum_chunk_size()) != 0 ||
      (end % get_blob().get_csum_chunk_size()) != 0)) {
    return false;
  }

  auto blen = get_blob().get_logical_length();
  uint32_t new_blen = blen;

  // make sure target_blob_size isn't less than current blob len
  // 目标尺寸只限制增长，不能压缩既有逻辑范围。
  target_blob_size = std::max(blen, target_blob_size);

  // 写入从原末端或更远开始时没有重叠区需核验。
  if (b_offset >= blen) {
    // new data totally stands out of the existing blob
    new_blen = end;
  } else {
    // new data overlaps with the existing blob
    // 写在内部时即使没到旧末端也保留原长度。
    new_blen = std::max(blen, end);

    uint32_t overlap = 0;
    // 跨过旧末端时只检查原有范围内的前半段。
    if (new_blen > blen) {
      overlap = blen - b_offset;
    } else {
      // 完全落在旧范围内时检查整笔请求。
      overlap = length;
    }

    // 重叠区任何一部分已有分配就拒绝复用。
    if (!get_blob().is_unallocated(b_offset, overlap)) {
      // abort if any piece of the overlap has already been allocated
      return false;
    }
  }

  // 只有逻辑容量需要增长时才做限长和尾部检查。
  if (new_blen > blen) {
    // 用有符号差值保留尚未达到上限的情况。
    int64_t overflow = int64_t(new_blen) - target_blob_size;
    // Unable to decrease the provided length to fit into max_blob_size
    // 裁掉超出部分后连一个字节也放不下时拒绝。
    if (overflow >= length) {
      return false;
    }

    // FIXME: in some cases we could reduce unused resolution
    // 保留未用区域标记的布局不在这里扩容。
    if (get_blob().has_unused()) {
      return false;
    }

    // 仅超限部分需要截去，同步缩短目标容量和可写长度。
    if (overflow > 0) {
      new_blen -= overflow;
      length -= overflow;
      // 调用者据此处理剩余未容纳的字节。
      *length0 = length;
    }

    // 裁剪后仍需扩容才改动布局。
    if (new_blen > blen) {
      ceph_assert(dirty_blob().is_mutable());
      // 先扩展逻辑尾部，再按释放粒度扩展使用量表。
      dirty_blob().add_tail(new_blen);
      used_in_blob.add_tail(new_blen,
                            get_blob().get_release_size(min_alloc_size));
    }
  }
  // 成功只表示可以复用，数据分配和写入由调用者继续。
  return true;
}

// 整体克隆共享布局，按克隆范围决定是否继承逻辑使用量。
void bluestore::Blob::dup(const Blob& from, bool copy_used_in_blob)
{
  // 先关联同一共享实例，再复制底层布局。
  set_shared_blob(from.shared_blob);
  blob.dup(from.blob);
  // 整个未压缩 Blob 被覆盖时可以沿用源计数。
  if (copy_used_in_blob) {
    used_in_blob = from.used_in_blob;
  } else {
    // 不复制计数的整块克隆要求压缩布局至多用一个计数单元。
    ceph_assert(from.blob.is_compressed());
    ceph_assert(from.used_in_blob.num_au <= 1);
    // 建立空计数，稍后按实际克隆的映射累计。
    used_in_blob.init(from.used_in_blob.au_size, from.used_in_blob.au_size);
  }
  // 每段有效物理分配都新增一份克隆引用。
  for (auto p : blob.get_extents()) {
    // 空洞没有设备地址可登记。
    if (p.is_valid()) {
      // 增加共享表中的物理引用，不复制设备数据。
      get_dirty_shared_blob()->get_ref(p.offset, p.length);
    }
  }
}

// copies part of a Blob
// it is used to create a consistent blob out of parts of other blobs
// 将未压缩来源的局部映射及校验项补入同一共享记录下的目标。
void bluestore::Blob::copy_from(
  const Blob& from, uint32_t min_release_size, uint32_t start, uint32_t len)
{
  dout(20) << __func__ << " to=" << *this << " from=" << from
	   << " [" << std::hex << start << "~" << len
	   << "] min_release=" << min_release_size << std::dec << dendl;

  auto& bto = blob;
  auto& bfrom = from.blob;
  // 按区间复制要求源可逐段解释，且没有未用区域标记。
  ceph_assert(!bfrom.is_compressed()); // not suitable for compressed (immutable) blobs
  ceph_assert(!bfrom.has_unused());
  // below to asserts are not required to make function work
  // they check if it is run in desired context
  // 两端必须关联同一个共享实例，才能直接引用源物理地址。
  ceph_assert(bfrom.is_shared());
  ceph_assert(shared_blob);
  ceph_assert(shared_blob == from.shared_blob);

  // split len to pre_len, main_len, post_len
  // 分别向下和向上对齐两端，区分边缘单元与中间完整单元。
  uint32_t start_aligned = p2align(start, min_release_size);
  uint32_t start_roundup = p2roundup(start, min_release_size);
  uint32_t end_aligned = p2align(start + len, min_release_size);
  uint32_t end_roundup = p2roundup(start + len, min_release_size);
  dout(25) << __func__ << " extent split:"
	   << std::hex << start_aligned << "~" << start_roundup << "~"
	   << end_aligned << "~" << end_roundup << std::dec << dendl;

  // 目标首次接收片段时先建立覆盖对齐末端的布局。
  if (bto.get_logical_length() == 0) {
    // this is initialization
    // 继承源布局参数，并为目标计数选择相同的释放粒度。
    bto.adjust_to(from.blob, end_roundup);
    ceph_assert(min_release_size == from.used_in_blob.au_size);
    // 使用对齐后的容量初始化逻辑使用量。
    used_in_blob.init(end_roundup, min_release_size);
  } else if (bto.get_logical_length() < end_roundup) {
    // 已有容量不足时只扩展尾部，保留先前复制的区间。
    ceph_assert(!bto.is_compressed());
    bto.add_tail(end_roundup);
    // 引用表也要覆盖新尾端。
    used_in_blob.add_tail(end_roundup, used_in_blob.au_size);
  }

  // 两端之间存在单元边界时分别传入前沿、中段和后沿长度。
  if (end_aligned >= start_roundup) {
    copy_extents(from, start_aligned,
		 start_roundup - start_aligned,/*pre_len*/
		 end_aligned - start_roundup,/*main_len*/
		 end_roundup - end_aligned/*post_len*/);
  } else {
    // it is uncommon case that <start, start + len) in single allocation unit
    // 首尾落在同一个单元内部，只复制一次该边缘单元。
    copy_extents(from, start_aligned,
		 start_roundup - start_aligned,/*pre_len*/
		 0 /*main_len*/, 0/*post_len*/);
  }
  // copy relevant csum items
  // 启用校验时只复制与请求字节相交的校验项。
  if (bto.has_csum()) {
    // 每项占用字节数和每个校验块覆盖的字节数分别计算。
    size_t csd_value_size = bto.get_csum_value_size();
    // 将首尾向外对齐后换算成左闭右开的校验项下标。
    size_t csd_item_start = p2align(start, uint32_t(1 << bto.csum_chunk_order)) >> bto.csum_chunk_order;
    size_t csd_item_end = p2roundup(start + len, uint32_t(1 << bto.csum_chunk_order)) >> bto.csum_chunk_order;
    // 源和目标缓冲都必须容纳最后一个涉及的校验值。
    ceph_assert(bto.  csum_data.length() >= csd_item_end * csd_value_size);
    ceph_assert(bfrom.csum_data.length() >= csd_item_end * csd_value_size);
    // 按项宽换算字节地址，保留目标其他区间已有的校验值。
    memcpy(bto.  csum_data.c_str() + csd_item_start * csd_value_size,
	   bfrom.csum_data.c_str() + csd_item_start * csd_value_size,
	   (csd_item_end - csd_item_start) * csd_value_size);
  }
  // 物理映射虽向外取整，逻辑使用量只增加原始请求长度。
  used_in_blob.get(start, len);
  dout(20) << __func__ << " result=" << *this << dendl;
}

// 把尚未复制的边缘单元并入中段，避免重复增加共享引用。
void bluestore::Blob::copy_extents(
  const Blob& from, uint32_t start,
  uint32_t pre_len, uint32_t main_len, uint32_t post_len)
{
  // There are 2 valid states:
  // 1) `to` is not defined on [pos~len] range
  //    (need to copy this region - return true)
  // 2) `from` and `to` are exact on [pos~len] range
  //    (no need to copy region - return false)
  // Otherwise just assert.
  // 检查边缘区间是否为空洞，已有映射必须与来源指向同一批字节。
  auto check_sane_need_copy = [&](
    const PExtentVector& from,
    const PExtentVector& to,
    uint32_t pos, uint32_t len) -> bool
  {
    uint32_t pto = pos;
    auto ito = to.begin();
    // 逐段扣减目标内偏移，定位包含起点的物理描述符。
    while (ito != to.end() && pto >= ito->length) {
      pto -= ito->length;
      ++ito;
    }
    // 目标尚未延伸到起点，需要补上该区间。
    if (ito == to.end()) return true; // case 1 - obviously empty
    // 起点为空洞时继续核验跨过的描述符也没有分配。
    if (!ito->is_valid()) {
      // now sanity check that all the rest is invalid too
      pto += len;
      // 每越过一段都扣除该段长度并检查其无效标记。
      while (ito != to.end() && pto >= ito->length) {
        ceph_assert(!ito->is_valid());
        pto -= ito->length;
        ++ito;
      }
      return true;
    }
    uint32_t pfrom = pos;
    auto ifrom = from.begin();
    // 目标已有分配时独立定位源中相同的逻辑位置。
    while (ifrom != from.end() && pfrom >= ifrom->length) {
      pfrom -= ifrom->length;
      ++ifrom;
    }
    // 源必须在该位置提供有效物理地址。
    ceph_assert(ifrom != from.end());
    ceph_assert(ifrom->is_valid());
    // here we require from and to be the same
    // 逐次比较双方当前物理地址，直到待核对长度耗尽。
    while (len > 0) {
      ceph_assert(ifrom->offset + pfrom == ito->offset + pto);
      // 每次只前进到请求末端或任一侧的段尾。
      uint32_t jump = std::min(len, ifrom->length - pfrom);
      jump = std::min(jump, ito->length - pto);
      pfrom += jump;
      // 源段用尽后从下一段首字节继续。
      if (pfrom == ifrom->length) {
        pfrom = 0;
        ++ifrom;
      }
      pto += jump;
      // 目标可能在不同位置分段，单独推进目标游标。
      if (pto == ito->length) {
        pto = 0;
        ++ito;
      }
      len -= jump;
    }
    // 物理地址完全一致时跳过复制。
    return false;
  };
  const PExtentVector& exfrom = from.blob.get_extents();
  PExtentVector& exto = blob.dirty_extents();
  dout(20) << __func__ << " 0x" << std::hex << start << " "
	   << pre_len << "/" << main_len << "/" << post_len << std::dec << dendl;

  // the extents that cover same area must be the same
  // 首单元可能已被前一次局部克隆带入。
  if (pre_len > 0) {
    // 缺失则扩大中段，已有则将起点移到该单元之后。
    if (check_sane_need_copy(exfrom, exto, start, pre_len)) {
      main_len += pre_len; // also copy pre_len
    } else {
      start += pre_len; // skip, already there
    }
  }
  // 尾单元按调整后的起点和中段长度定位。
  if (post_len > 0) {
    // 只把尚未复制的尾单元加入连续复制范围。
    if (check_sane_need_copy(exfrom, exto, start + main_len, post_len)) {
      main_len += post_len; // also copy post_len
    } else {
      // skip, already there
    }
  }
  // it is possible that here is nothing to copy
  // 两端均已存在且中间为空时无需修改引用。
  if (main_len > 0) {
    // 由空洞填充路径登记新增的物理引用。
    copy_extents_over_empty(from, start, main_len);
  }
}

// assumes that target (this->extents) has hole in relevant location
// 用源物理段填充目标空洞，保留范围外的逻辑位置。
void bluestore::Blob::copy_extents_over_empty(
  const Blob& from, uint32_t start, uint32_t len)
{
  dout(20) << __func__ << " to=" << *this << " from=" << from
	   << "[0x" << std::hex << start << "~" << len << std::dec << "]" << dendl;
  uint32_t padding;
  auto& exto = blob.dirty_extents();
  auto ito = exto.begin();
  PExtentVector::iterator prev = exto.end();
  uint32_t sto = start;

  // 尝试与前一段物理连续的映射合并，减少描述符数量。
  auto try_append = [&](PExtentVector::iterator& it, uint64_t disk_offset, uint32_t disk_len) {
    // 必须存在有效前段才有机会延长它。
    if (prev != exto.end()) {
      if (prev->is_valid()) {
	// 前段排他末端等于新设备地址时可以合并。
	if (prev->offset + prev->length == disk_offset) {
	  // 即使不增加描述符也要为新增字节登记共享引用。
	  get_dirty_shared_blob()->get_ref(disk_offset, disk_len);
	  prev->length += disk_len;
	  return;
	}
      }
    }
    // 不连续时在游标前插入新段，并用返回值更新可能失效的迭代器。
    it = exto.insert(it, bluestore_pextent_t(disk_offset, disk_len));
    prev = it;
    ++it;
    // 新插入的物理段登记一次共享引用。
    get_dirty_shared_blob()->get_ref(disk_offset, disk_len);
  };

  // 从目标起点逐段定位插入处，同时记住左邻。
  while (ito != exto.end() && sto >= ito->length) {
    sto -= ito->length;
    prev = ito;
    ++ito;
  }
  // 起点在现有布局之后时直接从末尾追加。
  if (ito == exto.end()) {
    // putting data after end, just expand / push back
    // 若中间还有间隔，先以无效地址补齐逻辑空洞。
    if (sto > 0) {
      exto.emplace_back(bluestore_pextent_t::INVALID_OFFSET, sto);
      // 追加可能使迭代器失效，重新取得尾位置并阻止跨洞合并。
      ito = exto.end();
      prev = ito;
    }
    padding = 0;
  } else {
    // 在已有范围内插入时，单个空洞必须能容纳整个请求。
    ceph_assert(!ito->is_valid()); // there can be no collision
    ceph_assert(ito->length >= sto + len); // for at least len, starting with remainder sto
    // 保存右侧剩余长度，再移去原空洞描述符。
    padding = ito->length - (sto + len); // add this much after copying
    ito = exto.erase(ito); // cut a hole
    // 左侧仍有空白时先恢复前缀空洞。
    if (sto > 0) {
      ito = exto.insert(ito, bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET, sto));
      prev = ito;
      ++ito;
    }
  }

  const auto& exfrom = from.blob.get_extents();
  auto itf = exfrom.begin();
  uint32_t sf = start;
  // 在源布局独立定位相同的 Blob 内字节偏移。
  while (itf != exfrom.end() && sf >= itf->length) {
    sf -= itf->length;
    ++itf;
  }

  uint32_t skip_on_first = sf;
  // 按源物理段边界分批填充，直到覆盖全部请求字节。
  while (itf != exfrom.end() && len > 0) {
    // 待复制区不能包含源空洞。
    ceph_assert(itf->is_valid());
    // 首段跳过前缀，尾段最多取剩余请求长度。
    uint32_t to_copy = std::min<uint32_t>(itf->length - skip_on_first, len);
    // 传入实际设备起点，由追加逻辑决定合并或插入。
    try_append(ito, itf->offset + skip_on_first, to_copy);
    len -= to_copy;
    // 后续源段均从首字节复制。
    skip_on_first = 0;
    ++itf;
  }
  // 源布局提前耗尽表示请求与映射不一致。
  ceph_assert(len == 0);

  // 恢复原空洞中未被覆盖的后缀，保持右邻位置不变。
  if (padding > 0) {
    exto.insert(ito, bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET, padding));
  }
  dout(20) << __func__ << " result=" << *this << dendl;
}

// Checks if two Blobs can be joined together.
// The important (unchecked) condition is that both Blobs belong to the same object.
// Verifies if 'other' Blob can be deleted but its content moved to 'this' Blob.
// Requirements:
// 1) checksums: same type and size
// 2) tracker: same au size
// 3) extents: must be disjointed
// 4) unused: ignored, will be cleared
//
// Returns:
// false - Blobs are incompatible
// true - Blobs can be merged
//
// Returned blob_width is a distance between 'other' Blob's blob_start() and last logical_offset
// that can refer to 'other' Blob extents. It is used to limit iteration on ExtentMap.
// 检查同对象同起点的两个布局能否互补，成功时回填来源宽度。
bool bluestore::Blob::can_merge_blob(const Blob* other, uint32_t& blob_width) const
{
  const Blob* x = other;
  const Blob* y = this;
  // checksums
  const bluestore_blob_t& xb = x->get_blob();
  const bluestore_blob_t& yb = y->get_blob();
  // 单个合并布局无法同时表达有校验和无校验两种状态。
  if (xb.has_csum() != yb.has_csum()) return false;
  // 启用校验时算法和分块大小都要一致。
  if (xb.has_csum()) {
    if (xb.csum_type != yb.csum_type) return false;
    if (xb.csum_chunk_order != yb.csum_chunk_order) return false;
  }
  // trackers
  const bluestore_blob_use_tracker_t& xtr = x->get_blob_use_tracker();
  const bluestore_blob_use_tracker_t& ytr = y->get_blob_use_tracker();
  // 按下标合并计数要求两侧释放单元等宽。
  if (xtr.au_size != ytr.au_size) return false;
  // unused
  // ignore unused, we will clear it up anyway
  // extents
  // the success is when there is no offset that is used by both blobs
  // 空洞不参与冲突比较，但其长度仍占据 Blob 内地址。
  auto skip_empty = [&](const PExtentVector& list, PExtentVector::const_iterator& it, uint32_t& pos) {
    // 越过连续空洞，保留下一有效段的逻辑起点。
    while (it != list.end() && !it->is_valid()) {
      pos += it->length;
      ++it;
    }
  };
  bool can_merge = true;
  const PExtentVector& xe = x->get_blob().get_extents();
  const PExtentVector& ye = y->get_blob().get_extents();
  PExtentVector::const_iterator xi = xe.begin();
  PExtentVector::const_iterator yi = ye.begin();
  uint32_t xp = 0;
  uint32_t yp = 0;

  // 两侧都从各自首个有效段开始比较。
  skip_empty(xe, xi, xp);
  skip_empty(ye, yi, yp);

  // 按 Blob 内位置同步扫描，任一侧耗尽后就不会再冲突。
  while (xi != xe.end() && yi != ye.end()) {
    // 来源在左时用来源段尾检测是否覆盖目标起点。
    if (xp <= yp) {
      // 端点相接允许合并，严格相交立即判为冲突。
      if (yp < xp + xi->length) {
	// collision
	can_merge = false;
	break;
      }
      // 来源较早且无冲突，只推进来源一侧。
      xp += xi->length;
      ++xi;
      skip_empty(xe, xi, xp);
    } else {
      // 目标在左时对称地检查来源是否落在目标段内。
      if (xp < yp + yi->length) {
	// collision
	can_merge = false;
	break;
      }
      // 保留尚未比较完的来源段，推进目标。
      yp += yi->length;
      ++yi;
      skip_empty(ye, yi, yp);
    }
  }
  // 仅成功时输出供重定向映射使用的扫描宽度。
  if (can_merge) {
    // scan remaining extents in x
    // 将来源剩余描述符含空洞的长度一并计入。
    while (xi != xe.end()) {
      xp += xi->length;
      ++xi;
    }
    blob_width = xp;
  }
  return can_merge;
}

// Merges 2 blobs together. Move extents, csum, tracker from src to dst.
// 合并已验证互补的布局，保留物理地址并迁入校验和引用计数。
uint32_t bluestore::Blob::merge_blob(Blob* blob_to_dissolve)
{
  Blob* dst = this;
  Blob* src = blob_to_dissolve;
  const bluestore_blob_t& src_blob = src->get_blob();
  bluestore_blob_t& dst_blob = dst->dirty_blob();
  dout(20) << __func__ << " to=" << *dst << " from" << *src << dendl;

  // drop unused, do not recalc it, unlikely those chunks could be used in future
  // 合并后无法沿用目标原有的未用区间标记。
  dst_blob.clear_flag(bluestore_blob_t::FLAG_HAS_UNUSED);
  // 目标较短时先使其布局和计数表覆盖完整来源。
  if (dst_blob.get_logical_length() < src_blob.get_logical_length()) {
    // expand to accomodate
    ceph_assert(!dst_blob.is_compressed());
    // 在目标尾部补空洞以容纳较远的来源映射。
    dst_blob.add_tail(src_blob.get_logical_length());
    // 按原粒度扩展计数，后续可按来源下标累加。
    used_in_blob.add_tail(src_blob.get_logical_length(), used_in_blob.au_size);
  }
  const PExtentVector& src_extents = src_blob.get_extents();
  const PExtentVector& dst_extents = dst_blob.get_extents();
  PExtentVector tmp_extents;
  // 临时向量承接合并结果，扫描时保留两边原有迭代器。
  tmp_extents.reserve(src_extents.size() + dst_extents.size());

  uint32_t csum_chunk_order = src_blob.csum_chunk_order;
  uint32_t csum_value_size = 0;
  const char* src_csum_ptr = nullptr;
  char* dst_csum_ptr = nullptr;
  // 有校验时先核对算法和块宽，再取得双方校验缓冲。
  if (src_blob.has_csum()) {
    ceph_assert(src_blob.csum_type == dst_blob.csum_type);
    ceph_assert(src_blob.csum_chunk_order == dst_blob.csum_chunk_order);
    // 记录每个校验值的字节数，供后续按项复制。
    csum_value_size = src_blob.get_csum_value_size();
    src_csum_ptr = src_blob.csum_data.c_str();
    dst_csum_ptr = dst_blob.csum_data.c_str();
  }
  const bluestore_blob_use_tracker_t& src_tracker = src->get_blob_use_tracker();
  bluestore_blob_use_tracker_t& dst_tracker = dst->dirty_blob_use_tracker();
  // 计数数组必须使用相同的释放粒度。
  ceph_assert(src_tracker.au_size == dst_tracker.au_size);
  uint32_t tracker_au_size = src_tracker.au_size;
  // 源计数只读，目标数组接收对应位置的增量。
  const uint32_t* src_tracker_aus = src_tracker.get_au_array();
  uint32_t* dst_tracker_aus = dst_tracker.dirty_au_array();

  // 将游标推进到有效段，耗尽的一侧以最大偏移参与后续比较。
  auto skip_empty = [&](const PExtentVector& list, PExtentVector::const_iterator& it, uint32_t& pos) {
    while (it != list.end()) {
      // 找到有效地址即可交回当前逻辑位置。
      if (it->is_valid()) {
	return;
      }
      // 跳过空洞时仍需累计其逻辑字节数。
      pos += it->length;
      ++it;
    }
    pos = std::numeric_limits<uint32_t>::max();
    return;
  };

  // 将连续来源范围的校验值和计数一次迁入目标。
  auto move_data = [&](uint32_t pos, uint32_t len) {
    // 只有启用校验时才按完整校验块复制。
    if (src_blob.has_csum()) {
      // copy csum
      // 起点和长度必须都是校验块大小的整数倍。
      ceph_assert((pos % (1 << csum_chunk_order)) == 0);
      ceph_assert((len % (1 << csum_chunk_order)) == 0);
      uint32_t start = p2align(pos, uint32_t(1 << csum_chunk_order));
      uint32_t end = p2roundup(pos + len, uint32_t(1 << csum_chunk_order));
      // 将字节边界换算为首项编号和项数。
      uint32_t item_no = start >> csum_chunk_order;
      uint32_t item_cnt = (end - start) >> csum_chunk_order;
      // 写入前检查目标校验缓冲的字节容量。
      ceph_assert(dst_blob.csum_data.length() >= (item_no + item_cnt) * csum_value_size);
      // 保持相同块序号，只替换来源所覆盖的校验项。
      memcpy(dst_csum_ptr + item_no * csum_value_size,
	     src_csum_ptr + item_no * csum_value_size,
	     item_cnt * csum_value_size);
    }
    // 计数使用释放单元下标，范围向两侧取整。
    uint32_t start = p2align(pos, tracker_au_size) / tracker_au_size;
    uint32_t end = p2roundup(pos + len, tracker_au_size) / tracker_au_size;
    // 对覆盖的每个单元累加逻辑引用字节。
    for (uint32_t i = start; i < end; i++) {
      ceph_assert(i < dst_tracker.get_num_au());
      // 保留目标已有的引用量。
      dst_tracker_aus[i] += src_tracker_aus[i];
    }
  };

  // Main loop creates new PExtentVector by merging src and dst PExtentVectors.
  // It will replace dst's PExtentVector.
  // When we process extent from dst, csum and tracer data is already in place.
  // When we process extent from src, we need to copy csum and tracer to dst.

  uint32_t src_pos = 0; //offset of next non-empty extent
  uint32_t dst_pos = 0;
  // pos 表示已构造的逻辑长度，另记尚未迁入计数的连续来源区间。
  uint32_t pos = 0; //already processed amount
  uint32_t move_pos = 0;
  uint32_t move_length = 0;
  auto src_it = src_extents.begin(); // iterator to next non-empty extent
  auto dst_it = dst_extents.begin();

  // 跳过两侧开头空洞，找出首先需要输出的位置。
  skip_empty(src_extents, src_it, src_pos);
  skip_empty(dst_extents, dst_it, dst_pos);
  // 任一侧仍有分配就继续，按逻辑顺序生成新布局。
  while (src_it != src_extents.end() || dst_it != dst_extents.end()) {
    // 来源下一段在当前位置之后，先结束上一串来源段。
    if (src_pos > pos) {
      // 有待迁移的校验和计数时在遇到间隔前统一结算。
      if (move_length > 0) {
        // pending copy src -> dst
        move_data(move_pos, move_length);
        move_length = 0;
      }
      // 两侧都没有分配时只补到最近的有效起点。
      if (dst_pos > pos) {
        // empty space
        uint32_t m = std::min(src_pos - pos, dst_pos - pos);
        // emit empty
        // 用无效地址表示共同空洞，保持后续下标对齐。
        tmp_extents.emplace_back(bluestore_pextent_t::INVALID_OFFSET, m);
        pos += m;
      } else {
        // copy from dst, src must not have conflicting extent
        // 目标段不得越过下一来源起点。
        ceph_assert(src_pos >= dst_pos + dst_it->length);
        // use extent from destination
        // 直接保留目标段，其校验和使用量已经在位。
        tmp_extents.push_back(*dst_it);
        dst_pos += dst_it->length;
        pos = dst_pos;
        ++dst_it;
        // 更新下一个可用的目标位置。
        skip_empty(dst_extents, dst_it, dst_pos);
      }
    } else {
      // copy from src, dst must not have conflicting extent
      // 来源段也不得占据目标已有的逻辑区间。
      ceph_assert(dst_pos >= src_pos + src_it->length);
      // use extent from source
      // 复制物理描述符，数据本身留在原设备地址。
      tmp_extents.push_back(*src_it);
      // more length to copy data
      // 连续来源范围只在首段记录起点。
      if (move_length == 0) {
        move_pos = src_pos;
      }
      // 延长待迁移范围，跨物理段统一计算覆盖的释放单元。
      move_length += src_it->length;
      src_pos += src_it->length;
      pos = src_pos;
      ++src_it;
      // 跳过来源空洞后再决定下一轮是否结算。
      skip_empty(src_extents, src_it, src_pos);
    }
  }
  // 若最后一段来自源，循环外仍须迁入其校验和计数。
  if (move_length > 0) {
    move_data(move_pos, move_length);
  }
  // 最后一段分配后还有逻辑容量时保留尾部空洞。
  if (pos < dst_blob.get_logical_length()) {
    // this is a candidate for improvement;
    // instead of artifically add extents, trim blob
    tmp_extents.emplace_back(bluestore_pextent_t::INVALID_OFFSET, dst_blob.get_logical_length() - pos);
  }
  // now apply freshly merged tmp_extents into dst blob
  // 用完整结果一次替换目标布局。
  dst_blob.dirty_extents().swap(tmp_extents);

  dout(20) << __func__ << " result=" << *dst << dendl;
  // 返回目标总跨度，便于调用者扩大标脏范围。
  return dst_blob.get_logical_length();
}

#undef dout_context
#define dout_context collection->store->cct

// 在同一 Blob 内偏移处分割使用量与物理布局。
void bluestore::Blob::split(bluestore::Collection *coll, uint32_t blob_offset, Blob *r)
{
  dout(10) << __func__ << " 0x" << std::hex << blob_offset << std::dec
	   << " start " << *this << dendl;
  // 调用者须提供右侧实例，布局和计数都必须可拆。
  ceph_assert(r);
  ceph_assert(blob.can_split());
  ceph_assert(used_in_blob.can_split());
  bluestore_blob_t &lb = dirty_blob();
  bluestore_blob_t &rb = r->dirty_blob();

  // 先把右侧释放单元的使用量转给新实例。
  used_in_blob.split(
    blob_offset,
    &(r->used_in_blob));

  // 按相同切点拆分底层布局，右侧偏移从零开始。
  lb.split(blob_offset, rb);

  // 新边界可能露出原本位于中间的空洞，两侧分别检查裁尾。
  maybe_prune_tail(); // we might get tail-to-prune after splitting
  r->maybe_prune_tail(); // likely redundant (as we tend to prune original blob beforehand)
                         // but let it be

  dout(10) << __func__ << " 0x" << std::hex << blob_offset << std::dec
	   << " finish " << *this << dendl;
  dout(10) << __func__ << " 0x" << std::hex << blob_offset << std::dec
	   << "    and " << *r << dendl;
}

// 收缩可裁剪的尾部，使计数容量与布局保持一致。
void bluestore::Blob::maybe_prune_tail() {
  // 由底层布局判定尾部是否允许移除。
  if (get_blob().can_prune_tail()) {
    // 先裁布局，再以裁剪后的磁盘容量缩减计数表。
    dirty_blob().prune_tail();
    used_in_blob.prune_tail(get_blob().get_ondisk_capacity());
    dout(20) << __func__ << " pruned tail, now " << get_blob() << dendl;
  }
}

// Onode
//
// Mapping blobs over Onode's logical offsets.
//
// Blob is always continous. Blobs may overlap.
// Non-mapped regions are "0" when read.
//                 1               2               3
// 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
// <blob.a.blob.a><blob.b.blo>        <blob.c.blob.c.blob.c.blob>
//       <blob.d.blob.d.b>                      <blob.e.blob.e>
// blob.a starts at 0x0 length 0xe
// blob.b starts at 0xf length 0xb
// blob.c starts at 0x23 length 0x1b
// blob.d starts at 0x06 length 0x12
// blob.e starts at 0x2d length 0xf
//
// Blobs can have non-encoded parts:
//                 1               2               3
// 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
// aaaaaa......aaabbbbb...bbbb        ccccccccccccccc..........cc
//       dddddd........ddd                      .....eeeeeeeeee
// "." - non-encoded parts of blob (holes)
//
// Mapping logical to blob:
// extent_map maps {Onode's logical offset, length}=>{Blob, in-blob offset}
// {0x0, 0x6}=>{blob.a, 0x0}
// {0x6, 0x6}=>{blob.d, 0x0}
// {0xc, 0x3}=>{blob.a, 0xc}
// {0xf, 0x5}=>{blob.b, 0x0}
// {0x14, 0x3}=>{blob.d, 0xe}
// {0x17, 0x4}=>{blob.b, 0x8}
// a hole here
// {0x23, 0xe}=>{blob.c, 0x0}
// and so on...
//
// Compressed blobs do not have non-encoded parts.
// Same example as above but all blobs are compressed:
//                 1               2               3
// 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
// aaaaaaAAAAAAaaabbbbbBBBbbbb        cccccccccccccccCCCCCCCCCCcc
//       ddddddDDDDDDDDddd                      EEEEEeeeeeeeeee
// A-E: parts of blobs that are never used.
// This can happen when a compressed blob is overwritten partially.
// The target ranges are no longer used, but are left there because they are necessary
// for successful decompression.
//
// In compressed blobs PExtentVector and csum refer to actually occupied disk space.
// Blob's logical length is larger then occupied disk space.
// Mapping from extent_map always uses offsets of decompressed data.

#undef dout_prefix
#define dout_prefix *_dout << "bluestore.onode(" << this << ")." << __func__ << " "

// 依据对象保存的布局标志选择 OMAP 的 KV 键空间。
const std::string& bluestore::Onode::calc_omap_prefix(uint8_t flags)
{
  // PG 元数据优先使用专属前缀。
  if (bluestore_onode_t::is_pgmeta_omap(flags)) {
    return PREFIX_PGMETA_OMAP;
  }
  // 按 PG 组织的用户数据使用独立前缀。
  if (bluestore_onode_t::is_perpg_omap(flags)) {
    return PREFIX_PERPG_OMAP;
  }
  // 只有分池标记时按池定位。
  if (bluestore_onode_t::is_perpool_omap(flags)) {
    return PREFIX_PERPOOL_OMAP;
  }
  // 没有上述布局标记时沿用旧的公共前缀。
  return PREFIX_OMAP;
}

// '-' < '.' < '~'
// 编码头记录键，使它按字节排序位于同对象用户键之前。
void bluestore::Onode::calc_omap_header(
  uint8_t flags,
  const Onode* o,
  std::string* out)
{
  // PG 元数据前缀内不附加池号和哈希字段。
  if (!bluestore_onode_t::is_pgmeta_omap(flags)) {
    // 分 PG 布局依次写入池号与位反转后的对象哈希。
    if (bluestore_onode_t::is_perpg_omap(flags)) {
      _key_encode_u64(o->c->pool(), out);
      _key_encode_u32(o->oid.hobj.get_bitwise_key_u32(), out);
    } else if (bluestore_onode_t::is_perpool_omap(flags)) {
      // 分池布局只额外写入池号。
      _key_encode_u64(o->c->pool(), out);
    }
  }
  // 所有布局均以内部对象编号和减号确定头记录。
  _key_encode_u64(o->onode.nid, out);
  out->push_back('-');
}

// 生成用户条目键，保留用户键的全部二进制字节。
void bluestore::Onode::calc_omap_key(uint8_t flags,
				    const Onode* o,
				    const std::string& key,
				    std::string* out)
{
  // PG 元数据省略分组字段，普通对象按布局追加。
  if (!bluestore_onode_t::is_pgmeta_omap(flags)) {
    // 分 PG 键用池号与反转哈希保持组内排序。
    if (bluestore_onode_t::is_perpg_omap(flags)) {
      _key_encode_u64(o->c->pool(), out);
      _key_encode_u32(o->oid.hobj.get_bitwise_key_u32(), out);
    } else if (bluestore_onode_t::is_perpool_omap(flags)) {
      // 分池键仅在对象编号前加入池号。
      _key_encode_u64(o->c->pool(), out);
    }
  }
  // 点号区分用户键与头记录，后面直接拼接用户内容。
  _key_encode_u64(o->onode.nid, out);
  out->push_back('.');
  out->append(key);
}

// 构造范围结束键，波浪号在同一编号下排在点号之后。
void bluestore::Onode::calc_omap_tail(
  uint8_t flags,
  const Onode* o,
  std::string* out)
{
  // 上界必须沿用头记录和用户条目的分组规则。
  if (!bluestore_onode_t::is_pgmeta_omap(flags)) {
    // 分 PG 上界带池号及反转哈希。
    if (bluestore_onode_t::is_perpg_omap(flags)) {
      _key_encode_u64(o->c->pool(), out);
      _key_encode_u32(o->oid.hobj.get_bitwise_key_u32(), out);
    } else if (bluestore_onode_t::is_perpool_omap(flags)) {
      // 分池上界只带池号。
      _key_encode_u64(o->c->pool(), out);
    }
  }
  // 编号后加排序更大的后缀即可包住所有用户键。
  _key_encode_u64(o->onode.nid, out);
  out->push_back('~');
}

// 将对象寿命与缓存固定状态同时计入新引用。
void bluestore::Onode::get()
{
  // 先取得存活引用，再增加用于判断是否可淘汰的计数。
  ++nref;
  ++pin_nref;
}
// 释放引用时先给缓存机会处理仅剩表引用的节点。
void bluestore::Onode::put()
{
  // 降至一份时仍可能有并发查找，须交给分片锁内复核。
  if (--pin_nref == 1) {
    // 缓存复查归属及固定数，存在的节点可回到队首，不存在的占位可摘表。
    c->get_onode_cache()->maybe_unpin(this);
  }
  // 待缓存操作结束后再扣生命周期引用，最后一份负责析构。
  if (--nref == 0) {
    BLUE_SCOPE(onode_put);
    delete this;
  }
}

// 按主记录的编码顺序恢复元数据、跨片表和可选内联映射。
void bluestore::Onode::decode_raw(
  Onode* on,
  const bufferlist& v,
  BlueStore::ExtentMap::ExtentDecoder& edecoder,
  bool use_onode_segmentation)
{
  // 只有非空持久记录走此路径，节点据此标为存在。
  on->exists = true;
  auto p = v.front().begin_deep();
  // 未启用分段时使用兼容的版本选项解码。
  on->onode.decode(p, use_onode_segmentation ? 0 : bluestore_onode_t::FLAG_DEBUG_FORCE_V2);

  // initialize extent_map
  // 先恢复跨片表，后续映射才能按编号解析引用。
  edecoder.decode_spanning_blobs(p, on->c);
  // 新节点尚未计入跨片统计，避免重复累加。
  ceph_assert(on->prev_spanning_cnt == 0);
  // 有所属集合才可更新存储实例统计。
  if (on->c) {
    on->prev_spanning_cnt = on->extent_map.spanning_blob_map.size();
    // 非空跨片表按本次装入的数量计账。
    if (on->prev_spanning_cnt != 0) {
      on->c->store->logger->inc(l_bluestore_spanning_blobs, on->prev_spanning_cnt);
    }
  }
  // 没有分片目录才从主记录继续读取内联映射。
  if (on->onode.extent_map_shards.empty()) {
    // 保留原始编码供未修改时复用。
    denc(on->extent_map.inline_bl, p);
    // 同时建立内存索引，供后续逻辑范围查找。
    edecoder.decode_some(on->extent_map.inline_bl, on->c);
  }
}

// 构造可交给集合缓存的节点，区分持久记录与允许缺失的创建路径。
bluestore::Onode* bluestore::Onode::create_decode(
  bluestore::CollectionRef c,
  const ghobject_t& oid,
  const string& key,
  const bufferlist& v,
  bool allow_empty,
  bool use_onode_segmentation)
{
  // 调用者未允许空值时必须提供已编码的主记录。
  ceph_assert(v.length() || allow_empty);
  // 解码期间用独占指针保活，异常退出会回收未交付的节点。
  auto on = std::unique_ptr<Onode>(
    new Onode(c.get(), oid, (const mempool::bluestore_cache_meta::string)(key)));

  // 非空主记录包含属性和跨片 Blob，独立映射分片留待按范围加载。
  if (v.length()) {
    // 让完整解码器把映射装入新节点自己的索引。
    BlueStore::ExtentMap::ExtentDecoderFull edecoder(on->extent_map);
    // 按存储实例选定的分段格式读取主记录。
    decode_raw(on.get(), v, edecoder, use_onode_segmentation);

    // 将属性值的内存用量归入元数据缓存。
    for (auto& i : on->onode.attrs) {
      i.second.reassign_to_mempool(mempool::mempool_bluestore_cache_meta);
    }

    // initialize extent_map
    // 内联映射已经解出，只需调整编码缓冲的内存归属。
    if (on->onode.extent_map_shards.empty()) {
      on->extent_map.inline_bl.reassign_to_mempool(
        mempool::mempool_bluestore_cache_onode);
    } else {
      // 外部分片初始均未加载且干净，访问相应范围时再读。
      on->extent_map.init_shards(false, false);
    }
  } else {
    // init segment_size
    // 新节点从当前配置读取分段字节数，零表示关闭。
    uint32_t segment_size = c->store->segment_size.load();
    // 仅已启用分段且池级压缩上限更大时扩大分段。
    if (segment_size != 0 &&
        c->comp_max_blob_size.has_value() &&
        segment_size < c->comp_max_blob_size.value()) {
      segment_size = c->comp_max_blob_size.value(); // compression larger than global segment_size, use it
    }
    // 在节点中保存本对象选定的大小，存在标记仍为假。
    on->onode.segment_size = segment_size;
  }
  // 构造完成后移交指针，由调用者建立强引用。
  return on.release();
}

// 直接查询 OMAP 前等本对象的修改提交给 KV，延迟数据写入仍可能在途。
void bluestore::Onode::flush()
{
  // 没有在途修改时无需获取条件变量锁。
  if (flushing_count.load()) {
    ldout(c->store->cct, 20) << __func__ << " cnt:" << flushing_count << dendl;
    // 先登记等待者，供 _txc_apply_kv 在最后一次扣减时判断是否通知。
    waiting_count++;
    // 用提交方通知时的同一把锁衔接计数复查和睡眠。
    std::unique_lock l(flush_lock);
    // 获取锁前计数可能已归零，唤醒也可能是虚假的。
    while (flushing_count.load()) {
      // 等待期间释放锁，返回时重新持锁并检查计数。
      flush_cond.wait(l);
    }
    // 确认计数归零后撤销等待登记，此时不要求提交回调已执行。
    waiting_count--;
  }
  ldout(c->store->cct, 20) << __func__ << " done" << dendl;
}

void bluestore::Onode::dump(Formatter* f) const
{
  onode.dump(f);
  extent_map.dump(f);
}

// 克隆 OMAP 时按目标身份重写等宽键头，保留原分隔符和后缀。
void bluestore::Onode::rewrite_omap_key(const string& old, string *out)
{
  // PG 元数据没有额外分组字段。
  if (!onode.is_pgmeta_omap()) {
    // 分 PG 目标用自身池号和反转哈希重新定位。
    if (onode.is_perpg_omap()) {
      _key_encode_u64(c->pool(), out);
      _key_encode_u32(oid.hobj.get_bitwise_key_u32(), out);
    } else if (onode.is_perpool_omap()) {
      // 分池目标只需替换池号。
      _key_encode_u64(c->pool(), out);
    }
  }
  // 将旧对象编号替换为目标内部编号。
  _key_encode_u64(onode.nid, out);
  // 以新键头长度跳过旧键头，要求两种布局头部等宽。
  out->append(old.c_str() + out->length(), old.size() - out->length());
}

// 按当前布局计算内部键中用户内容的首字节下标。
size_t bluestore::Onode::calc_userkey_offset_in_omap_key() const
{
  // 所有键都要跳过八字节编号和一个分隔字节。
  size_t pos = sizeof(uint64_t) + 1;
  // PG 元数据无需跳过额外字段。
  if (!onode.is_pgmeta_omap()) {
    // 分 PG 布局还占八字节池号和四字节哈希。
    if (onode.is_perpg_omap()) {
      pos += sizeof(uint64_t) + sizeof(uint32_t);
    } else if (onode.is_perpool_omap()) {
      // 分池布局仅增加八字节池号。
      pos += sizeof(uint64_t);
    }
  }
  return pos;
}

// 去掉内部排序字段，把剩余字节作为用户键返回。
void bluestore::Onode::decode_omap_key(const string& key, string *user_key)
{
  *user_key = key.substr(calc_userkey_offset_in_omap_key());
}

// _txc_finish 经 finish_writing 交回写入范围，延迟写要经过 DEFERRED_CLEANUP 才到这里。
void bluestore::Onode::finish_write(TransContext* txc, uint32_t offset, uint32_t length)
{
  // 每轮重新读取当前分片，允许等锁期间发生集合迁移。
  while (true) {
    BlueStore::BufferCacheShard *cache = c->cache;
    // 数据分片锁保护缓冲索引和缓冲状态切换。
    std::lock_guard l(cache->lock);
    // 若归属改变，本轮锁不能保护新分片中的缓冲。
    if (cache != c->cache) {
      ldout(cache->cct, 20) << __func__
	       << " raced with sb cache update, was " << cache
	       << ", now " << c->cache << ", retrying"
	       << dendl;
      // 退出本轮自动释放旧锁，再到新分片重试。
      continue;
    }
    ldout(c->store->cct, 10) << __func__ << " txc " << txc << std::hex
                             << " 0x" << offset << "~" << length << std::dec
                             << dendl;
    // 跳过已被后续事务覆盖的缓冲，本事务仍在写的缓冲按 NOCACHE 标志删除或转为干净状态。
    bc._finish_write(cache, txc, offset, length);
    // 已在正确分片完成缓存收尾，无需再次扫描。
    break;
  }
  ldout(c->store->cct, 10) << __func__ << " done " << txc << dendl;
}

// 按当前驻留映射模拟读取的物理区间，计算碎片分值。
int bluestore::Onode::get_fragmentation_score()
{
  FragMetric frag;

  // 同一压缩 Blob 可能由多段引用，记录已统计的实例。
  std::unordered_set<BlobRef> visited_compressed_blobs;

  // 按对象逻辑次序访问映射，以便识别物理位置跳变。
  for (const auto& e : extent_map.extent_map) {
    // 压缩数据需要按完整磁盘布局读取。
    if (e.blob->get_blob().is_compressed()) {
      // 仅首次遇到该压缩实例时展开所有物理段。
      if (visited_compressed_blobs.insert(e.blob).second) {
        e.blob->get_blob().map(
          0, e.blob->get_blob().get_ondisk_size(),
          [&](uint64_t offset, uint64_t length) {
            // 将每段设备地址与字节数交给碎片计量器。
            frag.note(offset, length);
            return 0;
          }
        );
      }
    } else {
      // 未压缩数据只展开本映射实际覆盖的 Blob 内区间。
      e.blob->get_blob().map(
        e.blob_offset,
        e.length,
        [&](uint64_t phys_offset, uint64_t len) {
          // 记录相应物理片段并返回零继续遍历。
          frag.note(phys_offset, len);
          return 0;
        }
      );
    }
  }
  // 交给集合的布局采样统计累计。
  return frag.frag_score;
}

// ExtentMap

#undef dout_prefix
#define dout_prefix *_dout << "bluestore.extentmap(" << this << ") "
#undef dout_context
#define dout_context onode->c->store->cct

// 绑定宿主对象并为可能内联的映射编码预留缓冲。
bluestore::ExtentMap::ExtentMap(Onode *o, size_t inline_shard_prealloc_size)
  : onode(o),
    inline_bl(inline_shard_prealloc_size) {
}

void bluestore::ExtentMap::dump(Formatter* f) const
{
  f->open_array_section("extents");

  for (auto& e : extent_map) {
      f->dump_object("extent", e);
  }
  f->close_section();
}

// 为弹性克隆收集按逻辑起点分组的共享 Blob 候选。
void bluestore::ExtentMap::scan_shared_blobs(
  uint64_t start, uint64_t length,
  std::multimap<uint64_t /*blob.logical_offset*/, Blob*>& candidates)
{
  bluestore::Collection* c = onode->c;
  uint64_t end = start + length;
  // last_encoded_id will be used to process each blob only once
  // so reset them first
  // 从覆盖源起点的映射或其右邻开始，两轮复用同一位置。
  auto ep_start = seek_lextent(start);
  // 第一轮清除上次编码或克隆留下的访问标记。
  for (auto ep = ep_start; ep != extent_map.end(); ++ep) {
    // ep->logical_offset and ep->blob_start() are different
    // ep->blob_start() allows us to include blobs that do have some empty space in the beginning
    // 以 Blob 起点判断停止位置，考虑映射前面可能有空洞。
    if (ep->blob_start() >= end) {
      break;
    }
    ep->blob->last_encoded_id = -1;
  }

  // reuse, extent_map could not change
  // 第二轮在相同扫描范围内按实例去重。
  for (auto ep = ep_start; ep != extent_map.end(); ++ep) {
    // 遇到起点已到排他末端的 Blob 就停止。
    if (ep->blob_start() >= end) {
      break;
    }
    // 只有首次访问的实例才需加载或登记。
    if (ep->blob->last_encoded_id == -1) {
      const bluestore_blob_t& blob = ep->blob->get_blob();
      // 已共享的 Blob 才能直接作为接收方。
      if (blob.is_shared()) {
        // excellent time to load the blob
        // 先装入物理引用表，后续合入新段时才能增加引用。
        c->load_shared_blob(ep->blob->get_shared_blob());
        // 压缩布局不能逐段接纳其他来源的物理分配。
        if (!blob.is_compressed()) {
          // Restrict elastic shared blobs to non-compressed blobs.
          // Fsck cannot handle case when one shared blob contains refs to
          // both shared and non-shared blobs.

	  // todo consider change to emplace_hint
	  // 按起点保留多个候选，稍后逐个检查布局兼容性。
	  candidates.emplace(ep->blob_start(), ep->blob.get());
	}
      }
      // mark as processed
      // 不符合条件的实例也标为已扫描。
      ep->blob->last_encoded_id = 0;
    }
  }
}

// 在同一起点的候选中选出第一个能接纳来源布局的共享 Blob。
bluestore::Blob* bluestore::ExtentMap::find_mergable_companion(
  Blob* blob_to_dissolve, uint32_t blob_start, uint32_t& blob_width,
  std::multimap<uint64_t /*blob_start*/, Blob*>& candidates)
{
  dout(30) << __func__ << std::hex << " blob_start=0x" << blob_start << std::dec << dendl;
  Blob* result = nullptr;
  // 遍历相同键的候选，键变化或到达表尾即结束。
  for (auto it = candidates.find(blob_start);
       it != candidates.end() && it->first == blob_start;
       ++it) {
    dout(30) << __func__ << " trying " << it->second << dendl;
    // 同时核对校验、释放粒度和区间冲突，成功才使用输出宽度。
    if (it->second->can_merge_blob(blob_to_dissolve, blob_width)) {
      dout(20) << __func__ << " merging " << blob_to_dissolve << " to " << it->second << dendl;
      result = it->second;
      break;
    }
  }
  // 无兼容目标时返回空，由调用者新建共享状态。
  return result;
}

// 重定向被合并 Blob 的映射，并折叠因此变得连续的邻段。
void bluestore::ExtentMap::reblob_extents(uint32_t blob_start, uint32_t blob_end,
					  BlobRef from_blob, BlobRef to_blob)
{
  // 来源若有跨片编号，先撤销旧编号以免编码继续引用它。
  if (from_blob->is_spanning()) {
    // Mark spanning blobs no longer spanning.
    // If needed will be re-spanned again in reshard().
    dout(20) << __func__ << " removing spanning blob" << dendl;
    // 移除跨片表引用后恢复局部标记。
    spanning_blob_map.erase(from_blob->id);
    from_blob->id = -1;
  }
  auto prev = extent_map.end();
  // 只扫描来源跨度附近的映射，删除节点后由 erase 接续。
  for (auto ep = seek_lextent(blob_start); ep != extent_map.end();) {
    Extent* e = &(*ep);
    // 起点严格超过给定位置才停止，边界处右邻仍能参与合并。
    if (e->logical_offset > blob_end) break;
    // 同范围可能交错其他 Blob，只替换实际指向来源的映射。
    if (e->blob == from_blob) {
      e->blob = to_blob;
    }
    // 有左邻才可尝试拼接。
    if (prev != extent_map.end()) {
      // 同一实例且对象坐标、Blob 内坐标均首尾相接才合并。
      if (prev->blob == e->blob &&
	  prev->blob_offset + prev->length == e->blob_offset &&
	  prev->logical_offset + prev->length == e->logical_offset) {
	// 左邻吸收本段长度，引用的总字节数保持不变。
	prev->length += e->length;
	// 摘链后显式销毁节点，保留返回的下一位置。
	ep = extent_map.erase(ep);
	// we have to manually delete Extent, otherwise memory leak
	delete e;
	// prev still the same
	// 继续用扩展后的左邻比较下一段。
	continue;
      }
    }
    // 未合并时让当前段成为下一轮的左邻。
    prev = ep;
    ++ep;
  }
}

// Convert blobs in selected range to shared blobs.
// 让克隆源区间具备共享引用表，并尽可能合并互补的布局。
void bluestore::ExtentMap::make_range_shared_maybe_merge(
  TransContext* txc, OnodeRef& onoderef, uint64_t srcoff, uint64_t length)
{
  // 修改和事务登记必须针对当前映射表的宿主。
  ceph_assert(onoderef == onode);
  uint64_t end = srcoff + length;
  // 用倒置边界表示尚未改动任何源映射。
  uint32_t dirty_range_begin = BlueStore::OBJECT_MAX_SIZE;
  uint32_t dirty_range_end = 0;
  bluestore::Collection* c = onode->c;
  BlueStore* store = c->store;
  // load entire object; in most cases we clone entire object anyway
  // 重定向可能影响克隆区间外的同一 Blob，先取齐全对象映射。
  fault_range(store->db, 0, BlueStore::OBJECT_MAX_SIZE);
  std::multimap<uint64_t /*blob_start*/, Blob*> candidates;
  // 收集已共享且可按段合并的候选。
  scan_shared_blobs(srcoff, length, candidates);

  // 从与克隆起点相交的首段开始，合并后可能需要重新定位。
  for (auto ep = seek_lextent(srcoff);
    ep != extent_map.end(); ) {
    auto& e = *ep;
    // 到达源区间排他末端后停止转换。
    if (e.logical_offset >= end) {
      break;
    }
    dout(25) << __func__ << " src " << e << " bc=" << onoderef->bc << dendl;
    const bluestore_blob_t &blob = e.blob->get_blob();
    // make sure it is shared
    // 只有尚未共享的布局需要转换或并入其他实例。
    if (!blob.is_shared()) {
      // 整个 Blob 的起点可能早于当前映射，标脏范围须向左扩展。
      dirty_range_begin = std::min<uint32_t>(dirty_range_begin, e.blob_start());
      // first try to find a shared blob nearby
      // that can accomodate extra extents
      uint32_t blob_width = 0; // to signal when extents end
      dout(20) << __func__ << std::hex << " e.blob_start=" << e.blob_start()
               << " e.logical_offset=" << e.logical_offset << std::dec << dendl;
      // 压缩布局直接走新建共享记录路径，其他布局尝试同起点合并。
      Blob *b = blob.is_compressed() ? nullptr :
        find_mergable_companion(e.blob.get(), e.blob_start(), blob_width, candidates);
      // 命中候选后沿用其已有共享编号。
      if (b) {
        dout(20) << __func__ << " merging to: " << *b << " bc=" << onode->bc << dendl;
        // 先合入物理布局、校验和逻辑使用量，得到合并后总跨度。
        uint32_t b_logical_length = b->merge_blob(e.blob.get());
        // 遍历来源原有物理段，为接收方的共享表补账。
        for (auto p : blob.get_extents()) {
          // 只给有效设备区间增加引用。
          if (p.is_valid()) {
            b->get_dirty_shared_blob()->get_ref(p.offset, p.length);
          }
        }
        // reblob extents might erase e
        // 按合并后的完整长度扩大源对象修改范围。
        dirty_range_end = std::max<uint32_t>(dirty_range_end, e.blob_start() + b_logical_length);
        // 保存本段末端，避免重定向删除当前节点后继续使用旧迭代器。
        uint32_t goto_logical_offset = e.logical_offset + e.length;
        // 将来源跨度内的旧引用改指合并目标。
        reblob_extents(e.blob_start(), e.blob_start() + blob_width,
		       e.blob, b);
        // 从保存的对象偏移重新定位，兼容相邻映射已经合并的情况。
        ep = seek_lextent(goto_logical_offset);
        dout(20) << __func__ << " merged: " << *b << dendl;
      } else {
        // no candidate, has to convert to shared
        // 无可用候选时分配新共享编号并登记原有物理引用。
        c->make_blob_shared(store->_assign_blobid(txc), e.blob);
        ceph_assert(e.logical_end() > 0);
        // 未发生重定向时按当前段末端更新范围并正常前进。
        dirty_range_end = std::max<uint32_t>(dirty_range_end, e.logical_end());
        ++ep;
      }
    } else {
      // 原本已共享时只需确保引用表可用。
      c->load_shared_blob(e.blob->get_shared_blob());
      ++ep;
    }
  }
  // 只有源布局实际发生变化时才登记源对象写回。
  if (dirty_range_begin < dirty_range_end) {
    // source onode got modified in the process
    // 标记受影响的编码失效。
    dirty_range(dirty_range_begin, dirty_range_end - dirty_range_begin);
    // 修改横跨分片时要求重新检查边界。
    maybe_reshard(dirty_range_begin, dirty_range_end);
    // 将源节点交给当前事务后续统一编码。
    txc->write_onode(onoderef);
  }
}

// 普通克隆为每个来源 Blob 建立一份目标布局，再按交集建立映射。
void bluestore::ExtentMap::dup(BlueStore* b, TransContext* txc,
  CollectionRef& c, OnodeRef& oldo, OnodeRef& newo, uint64_t& srcoff,
  uint64_t& length, uint64_t& dstoff) {
  //_dup_writing needs cache lock
  BlueStore::BufferCacheShard* bcs = c->cache;
  // 持有数据分片锁，防止复制写缓冲期间被事务收尾路径改动。
  bcs->lock.lock();
  // 锁等待期间集合可能换属，先释放过期分片再锁当前分片。
  while(bcs != c->cache) {
    // 释放旧锁后再读取当前分片，避免同时持有新旧两把锁。
    bcs->lock.unlock();
    bcs = c->cache;
    bcs->lock.lock();
  }

  // 用来源映射条数作为临时编号表容量上界。
  vector<BlobRef> id_to_blob(oldo->extent_map.extent_map.size());
  // 清除来源 Blob 的临时编号，避免跨轮误用目标实例。
  for (auto& e : oldo->extent_map.extent_map) {
    e.blob->last_encoded_id = -1;
  }

  int n = 0;
  uint64_t end = srcoff + length;
  uint32_t dirty_range_begin = 0;
  uint32_t dirty_range_end = 0;
  bool src_dirty = false;
  // 只遍历覆盖源区间的映射，空洞不生成目标节点。
  for (auto ep = oldo->extent_map.seek_lextent(srcoff);
    ep != oldo->extent_map.extent_map.end();
    ++ep) {
    auto& e = *ep;
    // 当前起点到达排他末端即完成扫描。
    if (e.logical_offset >= end) {
      break;
    }
    dout(20) << __func__ << "  src " << e << dendl;
    BlobRef cb;
    bool blob_duped = true;
    // 同一来源再次出现时复用目标，避免反复登记全部物理段。
    if (e.blob->last_encoded_id >= 0) {
      cb = id_to_blob[e.blob->last_encoded_id];
      // 本轮只增加映射，不再累计整块压缩载荷。
      blob_duped = false;
    } else {
      // dup the blob
      const bluestore_blob_t& blob = e.blob->get_blob();
      // make sure it is shared
      // 初次克隆普通 Blob 时必须先为源建立共享记录。
      if (!blob.is_shared()) {
        // 在本事务分配共享编号，先计入源持有的一份物理引用。
        c->make_blob_shared(b->_assign_blobid(txc), e.blob);
	// 第一次改动源布局时保存标脏起点。
	if (!src_dirty) {
          src_dirty = true;
          dirty_range_begin = e.logical_offset;
	}
        ceph_assert(e.logical_end() > 0);
        // -1 to exclude next potential shard
        // 记录该段最后一个字节位置，供循环后计算修改范围。
        dirty_range_end = e.logical_end() - 1;
      } else {
        // 已共享的来源要先恢复已有物理计数。
        c->load_shared_blob(e.blob->get_shared_blob());
      }
      // 为目标创建独立的 Blob 描述符。
      cb = c->new_blob();
      // 用本轮序号关联源实例与目标副本。
      e.blob->last_encoded_id = n;
      id_to_blob[n] = cb;
      // 复制布局和共享句柄，目标逻辑使用量随后逐段累加。
      e.blob->dup(*cb);

      // bump the extent refs on the copied blob's extents
      // 普通克隆按整个 Blob 枚举分配，即使只克隆其中一段。
      for (auto p : blob.get_extents()) {
        // 只为有效物理区间登记目标持有的引用。
        if (p.is_valid()) {
          e.blob->get_shared_blob()->get_ref(p.offset, p.length);
        }
      }
      // 将更新过的共享表纳入事务写回集合。
      txc->write_shared_blob(e.blob->get_shared_blob());
      dout(20) << __func__ << "    new " << *cb << dendl;
    }

    int skip_front, skip_back;
    // 首段早于源起点时裁去左侧多余字节。
    if (e.logical_offset < srcoff) {
      skip_front = srcoff - e.logical_offset;
    } else {
      skip_front = 0;
    }
    // 尾段越过请求末端时裁去右侧多余字节。
    if (e.logical_end() > end) {
      skip_back = e.logical_end() - end;
    } else {
      skip_back = 0;
    }

    // 对象位置按源目标起点差平移，Blob 内位置只加左侧裁剪量。
    Extent* ne = new Extent(e.logical_offset + skip_front + dstoff - srcoff,
      e.blob_offset + skip_front, e.length - skip_front - skip_back, cb);
    // 在目标索引插入交集映射。
    newo->extent_map.extent_map.insert(*ne);
    // 只给实际克隆到的逻辑字节增加使用量。
    ne->blob->get_ref(c.get(), ne->blob_offset, ne->length);
    // fixme: we may leave parts of new blob unreferenced that could
    // be freed (relative to the shared_blob).
    // 存储量按映射长度累加，不代表重新分配了等量磁盘空间。
    txc->statfs_delta.stored() += ne->length;
    // 压缩前字节数按段计入。
    if (e.blob->get_blob().is_compressed()) {
      txc->statfs_delta.compressed_original() += ne->length;
      // 每个新复制的 Blob 只累计一次压缩载荷。
      if (blob_duped) {
        txc->statfs_delta.compressed() +=
            cb->get_blob().get_compressed_payload_length();
      }
    }
    dout(20) << __func__ << "  dst " << *ne << dendl;
    // 序号按处理过的映射前进，复用副本时可能留下空槽。
    ++n;
  }
  // By default do not copy buffers to clones, and let them read data by
  // themselves. The exception are 'writing' buffers, which are not yet
  // stable on device.
  // 用传入的目标偏移和长度复制仍在写的缓冲，避免从设备读取尚未稳定的数据。
  oldo->bc._dup_writing(txc, newo->c, newo, dstoff, length);

  // 源有新共享标志时才需要重写受影响的源映射。
  if (src_dirty) {
    // 将记录的首尾位置差作为标脏长度传入。
    oldo->extent_map.dirty_range(dirty_range_begin,
      dirty_range_end - dirty_range_begin);
    // 登记源节点以保存新共享关系。
    txc->write_onode(oldo);
  }
  // 目标节点由事务保活，稍后统一编码最终状态。
  txc->write_onode(newo);

  // 克隆区间超出原大小时扩展目标，范围内的空洞也占逻辑长度。
  if (dstoff + length > newo->onode.size) {
    newo->onode.size = dstoff + length;
  }
  // 使目标区间旧编码失效。
  newo->extent_map.dirty_range(dstoff, length);
  //_dup_writing needs cache lock
  // 写缓冲复制和映射登记结束后放开数据分片锁。
  bcs->lock.unlock();
}

// 弹性共享克隆按压缩状态和覆盖范围选择整体或局部复制。
void bluestore::ExtentMap::dup_esb(BlueStore* b, TransContext* txc,
  CollectionRef& c, OnodeRef& oldo, OnodeRef& newo, uint64_t& srcoff,
  uint64_t& length, uint64_t& dstoff) {
  // 本表必须属于源对象，且源对象归属传入集合。
  ceph_assert(onode == oldo);
  ceph_assert(onode->c == c);
  BlueStore::BufferCacheShard* bcs = c->cache;
  // 在数据缓存锁内协调克隆与写缓冲收尾。
  bcs->lock.lock();
  // 等锁后重新确认归属，变化时放开旧分片再试。
  while(bcs != c->cache) {
    bcs->lock.unlock();
    bcs = c->cache;
    bcs->lock.lock();
  }

  dout(25) << __func__ << " start oldo=" << dendl;
  _dump_onode<25>(onode->c->store->cct, *oldo);
  dout(25) << __func__ << " start newo=" << dendl;
  _dump_onode<25>(onode->c->store->cct, *newo);

  // 先合并或转换源布局，源对象的标脏和事务登记也在此完成。
  make_range_shared_maybe_merge(txc, oldo, srcoff, length);
  // 合并可能改变映射条数，按更新后的索引分配副本表。
  vector<BlobRef> id_to_blob(extent_map.size());
  // 为本次克隆重新初始化每个来源的临时编号。
  for (auto& e : extent_map) {
    e.blob->last_encoded_id = -1;
  }

  int n = 0;
  uint64_t end = srcoff + length;
  uint32_t dirty_range_begin = 0;
  uint32_t dirty_range_end = 0;
  // 此局部标志后续没有置真，源改动由前面的共享转换路径登记。
  bool src_dirty = false;
  // 遍历与源区间相交的映射，按段裁剪到目标。
  for (auto ep = seek_lextent(srcoff); ep != extent_map.end(); ++ep) {
    auto& e = *ep;
    // 首字节到达区间末端即停止。
    if (e.logical_offset >= end) {
      break;
    }
    dout(20) << __func__ << "  src " << e << dendl;
    BlobRef cb;
    bool blob_duped = true;
    // 已建副本复用同一布局，后续只补本段所需信息。
    if (e.blob->last_encoded_id >= 0) {
      cb = id_to_blob[e.blob->last_encoded_id];
      blob_duped = false;
    } else {
      // dup the blob
      const bluestore_blob_t& blob = e.blob->get_blob();
      // 转换后必须已共享、引用表已加载且没有未用区间标记。
      ceph_assert(blob.is_shared());
      ceph_assert(e.blob->is_shared_loaded());
      ceph_assert(!blob.has_unused());
      // 新建目标实例并记录索引，供同源其他片段复用。
      cb = c->new_blob();
      e.blob->last_encoded_id = n;
      id_to_blob[n] = cb;
      // 当前 Blob 起点必须在克隆末端之前。
      ceph_assert(ep->blob_start() < end);
      // dup entire blob or dup parts only
      // 压缩数据必须保留完整物理布局，逻辑引用按实际交集重建。
      if (blob.is_compressed()) {
	// copy whole blob, but without used_in_blob
	// 传假只初始化空使用量，不继承源全部逻辑引用。
	cb->dup(*e.blob, false);
      } else if (e.blob_start() >= srcoff && e.blob_end() <= end) {
	// copy whole blob, including used_in_blob
	// 完整覆盖未压缩 Blob 时可连同使用量一起复制。
	cb->dup(*e.blob, true);
      } else {
	// we must copy source blob diligently region-by-region
	// initialize shared_blob
	// 局部覆盖先建立共享关联，物理段等裁剪后再补入。
	cb->dirty_blob().set_flag(bluestore_blob_t::FLAG_SHARED);
	// 使局部副本与来源共用同一物理引用表。
	cb->set_shared_blob(e.blob->get_shared_blob());
      }

      // 事务持有共享实例，后续局部复制的计数变化也会被编码。
      txc->write_shared_blob(e.blob->get_shared_blob());
      dout(20) << __func__ << "    new " << *cb << dendl;
    }

    int skip_front, skip_back;
    // 映射从请求左侧伸入时计算需跳过的前缀。
    if (e.logical_offset < srcoff) {
      skip_front = srcoff - e.logical_offset;
    } else {
      skip_front = 0;
    }
    // 映射跨过右界时仅保留请求内的部分。
    if (e.logical_end() > end) {
      skip_back = e.logical_end() - end;
    } else {
      skip_back = 0;
    }

    // 将裁剪后的对象起点平移到目标坐标，保留对应 Blob 内偏移。
    Extent* ne = new Extent(e.logical_offset + skip_front + dstoff - srcoff,
      e.blob_offset + skip_front, e.length - skip_front - skip_back, cb);
    // 把交集挂入目标对象的逻辑索引。
    newo->extent_map.extent_map.insert(*ne);
    // 压缩副本尚无使用量，须逐段增加实际引用。
    if (e.blob->get_blob().is_compressed()) {
      // blob itself was copied, but used_in_blob was not
      cb->get_ref(c.get(), e.blob_offset + skip_front, e.length - skip_front - skip_back);
    } else
      // 完整未压缩副本已继承计数，跳过重复登记。
      if (e.blob_start() >= srcoff && e.blob_end() <= end) {
      // blob already copied
    } else {
      // copy part
      // 局部副本按源布局确定最小可独立释放的字节单元。
      uint32_t min_release_size = e.blob->get_blob().get_release_size(c->store->min_alloc_size);
      // 补入必要的物理映射和校验，按交集增加逻辑计数。
      cb->copy_from(*e.blob, min_release_size,
		    e.blob_offset + skip_front, e.length - skip_front - skip_back);
    }

    // fixme: we may leave parts of new blob unreferenced that could
    // be freed (relative to the shared_blob).
    // 目标存储增量按裁剪后的映射字节累计。
    txc->statfs_delta.stored() += ne->length;
    // 压缩原始长度随每段交集增长。
    if (e.blob->get_blob().is_compressed()) {
      txc->statfs_delta.compressed_original() += ne->length;
      // 仅首次建立副本时增加压缩载荷，避免多段重复记账。
      if (blob_duped) {
        txc->statfs_delta.compressed() +=
          cb->get_blob().get_compressed_payload_length();
      }
    }
    dout(20) << __func__ << "  dst " << *ne << dendl;
    // 临时编号按映射遍历次序增长。
    ++n;
  }
  // By default do not copy buffers to clones, and let them read data by
  // themselves. The exception are 'writing' buffers, which are not yet
  // stable on device.
  // 在锁内复制仍处于写入状态的缓冲，干净数据可由目标自行读取。
  oldo->bc._dup_writing(txc, newo->c, newo, dstoff, length);

  // 本实现中 src_dirty 保持为假，源写回已在共享转换时决定。
  if (src_dirty) {
    dirty_range(dirty_range_begin, dirty_range_end - dirty_range_begin);
    txc->write_onode(oldo);
  }

  // 仅当目标克隆末端更远时扩大对象逻辑长度。
  if (dstoff + length > newo->onode.size) {
    newo->onode.size = dstoff + length;
  }
  // 标记目标编码失效，并对跨片修改登记重排请求。
  newo->extent_map.dirty_range(dstoff, length);
  newo->extent_map.maybe_reshard(dstoff, dstoff + length);
  // 把目标最终布局交给事务写回。
  txc->write_onode(newo);
  dout(25) << __func__ << " end oldo=" << dendl;
  _dump_onode<25>(onode->c->store->cct, *oldo);
  dout(25) << __func__ << " end newo=" << dendl;
  _dump_onode<25>(onode->c->store->cct, *newo);
  // 目标写缓冲和映射准备完毕后释放分片锁。
  bcs->lock.unlock();
}

// 先试编码检查边界与大小，布局确定后才向 KV 事务加入分片更新。
void bluestore::ExtentMap::update(KeyValueDB::Transaction t,
                                  bool just_after_reshard)
{
  auto cct = onode->c->store->cct; //used by dout
  bool do_check = onode->c->store->debug_extent_map_encode_check;
  dout(20) << __func__ << " " << onode->oid << (just_after_reshard ? " force" : "") << dendl;
  // 主记录没有分片目录时直接维护内联编码。
  if (onode->onode.extent_map_shards.empty()) {
    // 已缓存的非空编码可复用，失效后才重建。
    if (inline_bl.length() == 0) {
      unsigned n;
      // we need to encode inline_bl to measure encoded length
      // 以整个对象为范围计算真实编码字节数和映射条数。
      bool never_happen = encode_some(0, BlueStore::OBJECT_MAX_SIZE, inline_bl, &n,
        do_check, do_check && just_after_reshard);
      // 将生成的编码缓冲归入内联映射内存池。
      inline_bl.reassign_to_mempool(mempool::mempool_bluestore_inline_bl);
      // 全对象编码不应再发现越过当前范围的 Blob。
      ceph_assert(!never_happen);
      size_t len = inline_bl.length();
      dout(20) << __func__ << "  inline shard " << len << " bytes from " << n
	       << " extents" << dendl;
      // 首轮编码超出分片上限时请求拆分，重排后的最终轮不重复触发。
      if (!just_after_reshard && len > cct->_conf->bluestore_extent_map_shard_max_size) {
	// 首次分片必须覆盖整个对象，交由 _record_onode 调用重排。
	request_reshard(0, BlueStore::OBJECT_MAX_SIZE);
	return;
      }
    }
    // will persist in the onode key.
  } else {
    // pending shard update
    // 暂存单个脏片和试编码结果，避免未确定边界就写入事务。
    struct dirty_shard_t {
      // 关联原运行时分片，稍后回填大小和状态。
      Shard *shard;
      // 保存本片将写入的二进制值。
      bufferlist bl;
      // 先记录目标分片，编码在遍历时填充。
      dirty_shard_t(Shard *s) : shard(s) {}
    };
    vector<dirty_shard_t> encoded_shards;
    // allocate slots for all shards in a single call instead of
    // doing multiple allocations - one per each dirty shard
    // 按总片数一次预留容量，实际只追加脏片。
    encoded_shards.reserve(shards.size());

    auto shard = shards.begin();
    auto previous_shard = shard;
    // 按目录顺序扫描，同时保留左邻供合并决策使用。
    while (shard != shards.end()) {
      // 目录偏移必须单调，才能由下一起点推算本片长度。
      ceph_assert(shard->shard_info->offset >= previous_shard->shard_info->offset);
      auto next_shard = shard + 1;
      // 干净片不重编码，但仍可作为下一片的左邻。
      if (!shard->dirty) {
        previous_shard = shard;
        shard = next_shard;
        continue;
      }

      uint32_t endoff;
      // 尾片延伸到对象地址上界，其余片以右邻起点为排他末端。
      if (next_shard == shards.end()) {
        endoff = BlueStore::OBJECT_MAX_SIZE;
      } else {
        endoff = next_shard->shard_info->offset;
      }
      // 为当前片单独保存编码，待整轮检查通过后统一入事务。
      encoded_shards.emplace_back(dirty_shard_t(&(*shard)));
      bufferlist& bl = encoded_shards.back().bl;
      // 编码返回真表示当前边界不足，函数内已记录重排范围。
      if (encode_some(shard->shard_info->offset, endoff - shard->shard_info->offset,
          bl, &shard->extents, do_check, do_check && just_after_reshard)) {
        // 重排后的最终轮仍越界说明布局约束未满足，不能继续写回。
        if (just_after_reshard) {
          _dump_extent_map<-1>(cct, *this);
          derr << __func__ << "  encode_some needs reshard" << dendl;
          ceph_assert(!just_after_reshard);
        }
      }
      // 以编码后的字节数决定是否调整，不能按对象数据长度比较。
      size_t len = bl.length();

      dout(20) << __func__ << "  shard 0x" << std::hex
         << shard->shard_info->offset << std::dec << " is " << len
         << " bytes (was " << shard->shard_info->bytes << ") from "
         << shard->extents << " extents" << dendl;

      // 只有试编码阶段允许按大小提出新的重排要求。
      if (!just_after_reshard) {
        // 超限片单独加入待重排区间。
        if (len > cct->_conf->bluestore_extent_map_shard_max_size) {
          // we are big; reshard ourselves
          request_reshard(shard->shard_info->offset, endoff);
        }
        // avoid resharding the trailing shard, even if it is small
        // 过小的非尾片才尝试与相邻片一起重排。
        else if (next_shard != shards.end() &&
           len < g_conf()->bluestore_extent_map_shard_min_size) {
          ceph_assert(endoff != BlueStore::OBJECT_MAX_SIZE);
          // 首片没有左邻，向右多包含一个字节以覆盖下一片。
          if (shard == shards.begin()) {
            // we are the first shard, combine with next shard
            request_reshard(shard->shard_info->offset, endoff + 1);
          } else {
            // combine either with the previous shard or the next,
            // whichever is smaller
            // 中间片选择编码较小的邻居，相等时选左侧。
            if (previous_shard->shard_info->bytes > next_shard->shard_info->bytes) {
              request_reshard(shard->shard_info->offset, endoff + 1);
            } else {
              // 从左邻起点到本片末端一并重排。
              request_reshard(previous_shard->shard_info->offset, endoff);
            }
          }
        }
      }
      // 更新相邻关系，继续检查后面的脏片。
      previous_shard = shard;
      shard = next_shard;
    }
    // 任一片要求重排就放弃本轮暂存结果，保留脏状态待重新编码。
    if (needs_reshard()) {
      return;
    }

    // schedule DB update for dirty shards
    string key;
    // 边界稳定后逐片登记写入，未修改的键保持原值。
    for (auto& it : encoded_shards) {
      dout(20) << __func__ << "  encoding key for shard 0x" << std::hex
	       << it.shard->shard_info->offset << std::dec << dendl;
      // 清除待编码标记并回填目录字节数，此时事务尚未提交。
      it.shard->dirty = false;
      it.shard->shard_info->bytes = it.bl.length();
      // 以对象主键和本片起始字节派生独立分片键。
      generate_extent_shard_key_and_apply(
	onode->key,
	it.shard->shard_info->offset,
	&key,
        [&](const string& final_key) {
          // 只向调用者的 KV 批次加入设置操作。
          t->set(PREFIX_OBJ, final_key, it.bl);
        }
      );
    }
  }
}

// 在本对象的有符号编号空间内选择空闲的非负跨片编号。
bid_t bluestore::ExtentMap::allocate_spanning_blob_id()
{
  // 空表从零开始，跨片标志能区分零号与局部定义。
  if (spanning_blob_map.empty())
    return 0;
  // 优先取最高已用编号之后的值。
  bid_t bid = spanning_blob_map.rbegin()->first + 1;
  // bid is valid and available.
  // 仍在非负范围内时无需扫描空洞。
  if (bid >= 0)
    return bid;
  // Find next unused bid;
  // 顺序分配越界后从随机位置开始环形查找。
  bid = rand() % (numeric_limits<bid_t>::max() + 1);
  const auto begin_bid = bid;
  // 回到起点说明整个可用空间已经查完。
  do {
    // 首个未占用的编号即可返回。
    if (!spanning_blob_map.count(bid))
      return bid;
    else {
      bid++;
      // 进入负数保留区时从零继续。
      if (bid < 0) bid = 0;
    }
  // 再次回到起始编号时结束搜索，避免编号耗尽后无限循环。
  } while (bid != begin_bid);
  auto cct = onode->c->store->cct; // used by dout
  _dump_onode<0>(cct, *onode);
  // 编号耗尽直接终止，不能复用仍被分片引用的编号。
  ceph_abort_msg("no available blob id");
}

// 将重排请求扩到完整旧片，按预计编码大小规划新片及跨片扫描范围。
bluestore::ExtentMap::ReshardPlan
bluestore::ExtentMap::reshard_decision(uint32_t segment_size) {
  ReshardPlan plan;
  auto cct = onode->c->store->cct; // used by dout

  dout(10) << __func__ << " 0x[" << std::hex << needs_reshard_begin << ","
	   << needs_reshard_end << ") segment 0x" << segment_size << std::dec
	   << " of " << onode->onode.extent_map_shards.size()
	   << " shards on " << onode->oid << dendl;
  const int span_blob_log_level = 20;
  if (cct->_conf->subsys.should_gather<ceph_subsys_bluestore, span_blob_log_level>()) {
    for (auto& p : spanning_blob_map) {
      dout(span_blob_log_level) << __func__
                                << "   spanning blob "
                                << p.first << " " << *p.second
	                        << dendl;
    }
  }
  // determine shard index range
  unsigned shard_index_begin = 0, shard_index_end = 0;
  // 已有目录时先确定要替换的旧片下标区间。
  if (!shards.empty()) {
    // 逐片前进到最后一个起点不晚于请求左界的分片。
    while (shard_index_begin + 1 < shards.size() &&
	   shards[shard_index_begin + 1].shard_info->offset <= needs_reshard_begin) {
      ++shard_index_begin;
    }
    // 左界回退到该片起点，保留片内请求之前的映射。
    needs_reshard_begin = shards[shard_index_begin].shard_info->offset;
    // 从首个受影响分片向右寻找可保留的目录项。
    for (shard_index_end = shard_index_begin; shard_index_end < shards.size(); ++shard_index_end) {
      // 首个不早于请求末端的片起点成为新的排他边界。
      if (shards[shard_index_end].shard_info->offset >= needs_reshard_end) {
	needs_reshard_end = shards[shard_index_end].shard_info->offset;
	break;
      }
    }
    // 没有更右的目录项时覆盖到对象地址上界。
    if (shard_index_end == shards.size()) {
      needs_reshard_end = BlueStore::OBJECT_MAX_SIZE;
    }
    dout(20) << __func__ << "   shards [" << shard_index_begin << "," << shard_index_end << ")"
	     << " over 0x[" << std::hex << needs_reshard_begin << ","
	     << needs_reshard_end << ")" << std::dec << dendl;
  } else {
    // When sharding is not applied yet, it is an error to request reshard on range.
    // The problem is that reshard() function will not touch any extent outside the range.
    // Thus initial reshard() must encompass whole object.
    // 首次从内联转为分片必须覆盖全对象，不能遗落局部范围外的映射。
    needs_reshard_begin = 0;
    needs_reshard_end = BlueStore::OBJECT_MAX_SIZE;
  }

  uint64_t data_reshard_end = needs_reshard_end;
  // 重排延及对象上界时用最后一条驻留映射的 Blob 末端估算数据跨度。
  if (needs_reshard_end == BlueStore::OBJECT_MAX_SIZE && !extent_map.empty()) {
    data_reshard_end = extent_map.rbegin()->blob_end();
  }

  // we may need to fault in a larger interval later must have all
  // referring extents for spanning blobs loaded in order to have
  // accurate use_tracker values.
  // 独立记录引用扫描范围，后面可扩展到待替换旧片之外。
  uint32_t spanning_scan_begin = needs_reshard_begin;
  uint32_t spanning_scan_end = needs_reshard_end;

  // calculate average extent size
  unsigned bytes = 0;
  unsigned extents = 0;
  // 内联布局直接用缓存编码字节数和当前映射条数估算。
  if (onode->onode.extent_map_shards.empty()) {
    bytes = inline_bl.length();
    extents = extent_map.size();
  } else {
    // 分片布局只汇总计划替换区间的目录字节数和映射数。
    for (unsigned i = shard_index_begin; i < shard_index_end; ++i) {
      bytes += shards[i].shard_info->bytes;
      extents += shards[i].extents;
    }
  }
  // 目标大小是分片编码字节数，容差由目标乘配置比例得出。
  unsigned target = cct->_conf->bluestore_extent_map_shard_target_size;
  unsigned slop = target *
    cct->_conf->bluestore_extent_map_shard_target_size_slop;
  // 用至少一作除数，避免空映射导致除零。
  unsigned extent_avg = bytes / std::max(1u, extents);
  dout(20) << __func__ << "  extent_avg " << extent_avg << ", target " << target
	   << ", slop " << slop << dendl;

  // 分段模式跟踪下一个候选边界和单段预计编码大小。
  uint32_t next_boundary = segment_size;
  uint32_t encoded_segment_estimate = 0;
  // 分段大小为零时改按单条映射估算。
  if (segment_size != 0) {
    // 数据跨度非零时按比例估算一个逻辑分段所需的编码字节。
    if (data_reshard_end != needs_reshard_begin) {
      encoded_segment_estimate = bytes * segment_size / (data_reshard_end - needs_reshard_begin);
    } else {
      derr << __func__ << " 0 reshard-range doing 0x" << std::hex << needs_reshard_begin
        << "-0x" << needs_reshard_end << std::dec << " on"
        << pretty_binary_string(onode->oid.hobj.to_str()) << dendl;
      // 零跨度时以五百字节作为估值，避免除零。
      encoded_segment_estimate = 500; // just something, instead div0 ....
    }
  }

  // reshard
  // 按片累计预计字节，另记已见 Blob 的最远末端。
  unsigned estimate = 0;
  unsigned offset = needs_reshard_begin;
  vector<bluestore_onode_t::shard_info> new_shard_info;
  unsigned max_blob_end = 0;
  Extent dummy(needs_reshard_begin);
  // 从重排左界起按映射起点扫描，不处理左侧保留片。
  for (auto extent = extent_map.lower_bound(dummy);
       extent != extent_map.end();
       ++extent) {
    // 遇到右侧保留片的起点就结束规划。
    if (extent->logical_offset >= needs_reshard_end) {
      break;
    }
    dout(30) << " extent " << *extent << dendl;

    bool make_shard_here = false;
    // 启用分段时只在 Blob 起点已越过或到达候选边界时考虑切片。
    if (segment_size != 0) { //onode data has strict boundaries
      if (extent->blob_start() >= next_boundary) {
        // beginning of the extent is a place that might be a shard boundary
        // we want to decide whether to continue streaming to the current shard
        // or move to the next one
	// 估计再加入半段就达到目标时，在当前映射前切片。
	if (estimate + encoded_segment_estimate/2 >= target /*it is better to go undersize*/) {
	  make_shard_here = true;
	}
	// 按当前 Blob 末端向上对齐，更新下次检查的分段边界。
	next_boundary = p2roundup(extent->blob_end(), segment_size);
      }
    } else {
      // disfavor shard boundaries that span a blob
      // 普通模式下，前面 Blob 尚未结束或本段从 Blob 内部起步都会造成跨片。
      bool would_span = (extent->logical_offset < max_blob_end) || (extent->blob_offset != 0);
      // 当前片已有估值才考虑切分，可能跨 Blob 时额外容忍一段编码增量。
      if ((estimate > 0)
          && (estimate + extent_avg > target + (would_span ? slop : 0))) {
	make_shard_here = true;
      }
    }
    // 选中切点后生成新的目录项。
    if (make_shard_here) {
      // new shard
      // 第一次切分还须为切点左边的第一片补记起点。
      if (offset == needs_reshard_begin) {
	new_shard_info.emplace_back(bluestore_onode_t::shard_info());
	new_shard_info.back().offset = offset;
	dout(20) << __func__ << "  new shard 0x" << std::hex << offset
                 << std::dec << dendl;
      }
      // 新片从当前映射首字节开始。
      offset = extent->logical_offset;
      new_shard_info.emplace_back(bluestore_onode_t::shard_info());
      new_shard_info.back().offset = offset;
      dout(20) << __func__ << "  new shard 0x" << std::hex << offset
	       << std::dec << dendl;
      // 重置当前片估值，接下来把本条映射计入新片。
      estimate = 0;
    }
    // 每条映射按此前算出的平均编码长度计入。
    estimate += extent_avg;
    unsigned blob_start = extent->blob_start();
    // Blob 起点越过左界时扩大引用扫描范围。
    if (blob_start < spanning_scan_begin) {
      spanning_scan_begin = blob_start;
    }
    uint32_t blob_end = extent->blob_end();
    // 维护最远末端，用来判断后续切点是否会穿过已有 Blob。
    if (blob_end > max_blob_end) {
      max_blob_end = blob_end;
    }
    // 右侧越界也需补载相应引用。
    if (blob_end > spanning_scan_end) {
      spanning_scan_end = blob_end;
    }
  }
  // 局部重排即使无切点也须留一片衔接两侧，全对象重排则可退回内联。
  if (new_shard_info.empty() && (shard_index_begin > 0 ||
				 shard_index_end < shards.size())) {
    // we resharded a partial range; we must produce at least one output
    // shard
    new_shard_info.emplace_back(bluestore_onode_t::shard_info());
    new_shard_info.back().offset = needs_reshard_begin;
    dout(20) << __func__ << "  new shard 0x" << std::hex << needs_reshard_begin
	     << std::dec << " (singleton degenerate case)" << dendl;
  }

  auto& extent_map_shards = onode->onode.extent_map_shards;
  dout(20) << __func__ << "  new " << new_shard_info << dendl;
  dout(20) << __func__ << "  old " << extent_map_shards << dendl;

  // 交付旧片下标、扩展后的字节范围和新目录，暂不修改 KV 键。
  plan.shard_index_begin = shard_index_begin;
  plan.shard_index_end = shard_index_end;
  plan.spanning_scan_begin = spanning_scan_begin;
  plan.spanning_scan_end = spanning_scan_end;
  plan.new_shard_info = std::move(new_shard_info);
  return plan;
}


// 应用重排计划，更新目录与映射并在原事务中撤销过时的分片键。
void bluestore::ExtentMap::reshard_action(
  ReshardPlan& plan,
  KeyValueDB *db,
  KeyValueDB::Transaction t) {
  auto cct = onode->c->store->cct; // For configuration and logging

  // 保留旧片下标和独立的引用扫描边界，后续目录会被替换。
  std::vector<bluestore_onode_t::shard_info> new_shard_info = plan.new_shard_info;
  unsigned shard_index_begin = plan.shard_index_begin;
  unsigned shard_index_end = plan.shard_index_end;
  uint32_t spanning_scan_begin = plan.spanning_scan_begin;
  uint32_t spanning_scan_end = plan.spanning_scan_end;

  dout(20) << __func__ << " applying plan with shards [" << shard_index_begin << ","
           << shard_index_end << ")" << dendl;

  // Fault the range
  // 提供数据库时先按旧目录载入替换区间，避免改完边界再读旧键。
  if (db) {
    fault_range(db, needs_reshard_begin, (needs_reshard_end - needs_reshard_begin));
  }

  // Remove old shard keys
  string key;
  // 有事务时只删除被替换区间内的旧键，保留两侧分片。
  for (unsigned i = shard_index_begin; t && i < shard_index_end; ++i) {
    // 用旧目录偏移派生待删除键，必须早于目录变更。
    generate_extent_shard_key_and_apply(
      onode->key, shards[i].shard_info->offset, &key,
      [&](const string& final_key) {
	// 将删除登记到批次，后续新片可能复用同一键。
	t->rmkey(PREFIX_OBJ, final_key);
      }
      );
  }

  // Update extent_map_shards and shards
  auto& extent_map_shards = onode->onode.extent_map_shards;
  // 原先内联时没有旧分片状态需要保留。
  if (extent_map_shards.empty()) {
    // no old shards to keep
    // 直接接管新目录，现有映射都在内存且需要重新编码。
    extent_map_shards.swap(new_shard_info);
    // 新建的运行时分片同时置为已加载、待写回。
    init_shards(true, true);
  } else {
    // splice in new shards
    // 同步擦除持久目录与运行时数组中的旧区间。
    extent_map_shards.erase(extent_map_shards.begin() + shard_index_begin, extent_map_shards.begin() + shard_index_end);
    shards.erase(shards.begin() + shard_index_begin, shards.begin() + shard_index_end);
    // 在原起始下标插入新的持久目录项。
    extent_map_shards.insert(
      extent_map_shards.begin() + shard_index_begin,
      new_shard_info.begin(),
      new_shard_info.end());
    // 补入同样数量的运行时分片并重算替换后的结束下标。
    shards.insert(shards.begin() + shard_index_begin, new_shard_info.size(), Shard());
    shard_index_end = shard_index_begin + new_shard_info.size();

    // 两个数组必须始终能按下标一一对应。
    ceph_assert(extent_map_shards.size() == shards.size());

    // note that we need to update every shard_info of shards here,
    // as extent_map_shards might have been totally re-allocated above
    // 目录插入可能重分配，连保留片也须重新绑定元素地址。
    for (unsigned i = 0; i < shards.size(); i++) {
      shards[i].shard_info = &extent_map_shards[i];
    }

    // mark newly added shards as dirty
    // 只对新插入的片重设加载和修改状态。
    for (unsigned i = shard_index_begin; i < shard_index_end; ++i) {
      shards[i].loaded = true;
      // 新片没有可复用的旧编码，下一轮更新必须写出。
      shards[i].dirty = true;
    }
  }
  dout(20) << __func__ << "  fin " << extent_map_shards << dendl;
  // 布局已改变，不能复用之前的内联编码。
  inline_bl.clear();

  // 全部退回内联后，所有 Blob 都能从同一份映射恢复。
  if (extent_map_shards.empty()) {
    // no more shards; unspan all previously spanning blobs
    auto spanning_blob_it = spanning_blob_map.begin();
    // 逐个撤销跨片编号，擦除时使用返回的下一位置。
    while (spanning_blob_it != spanning_blob_map.end()) {
      spanning_blob_it->second->id = -1;
      dout(30) << __func__ << " un-spanning " << *spanning_blob_it->second << dendl;
      spanning_blob_it = spanning_blob_map.erase(spanning_blob_it);
    }
  } else {
    // identify new spanning blobs
    dout(20) << __func__ << " checking spanning blobs 0x[" << std::hex
	     << spanning_scan_begin << "," << spanning_scan_end << ")" << dendl;
    // 保留分片时还须检查超出替换范围的 Blob 引用。
    if (db) {
      // 左侧有延伸就补载左邻范围的映射。
      if (spanning_scan_begin < needs_reshard_begin) {
        fault_range(db, spanning_scan_begin,
		    needs_reshard_begin - spanning_scan_begin);
      }
      // 右侧有延伸则从重排末端继续补载。
      if (spanning_scan_end > needs_reshard_end) {
        fault_range(db, needs_reshard_end,
		       spanning_scan_end - needs_reshard_end);
      }
    }
    // 从新目录首个替换位置开始维护当前片的左右界。
    auto current_shard = extent_map_shards.begin() + shard_index_begin;
    auto end_shard = extent_map_shards.end();
    unsigned shard_start = current_shard->offset;
    unsigned shard_end;
    ++current_shard;
    // 没有下一片时排他末端取对象上界。
    if (current_shard == end_shard) {
      shard_end = BlueStore::OBJECT_MAX_SIZE;
    } else {
      shard_end = current_shard->offset;
    }

    bool was_too_many_blobs_check = false;
    auto too_many_blobs_threshold =
      g_conf()->bluestore_debug_too_many_blobs_threshold;
    auto& dumped_onodes = onode->c->onode_space.cache->dumped_onodes;
    decltype(onode->c->onode_space.cache->dumped_onodes)::value_type* oid_slot = nullptr;
    decltype(onode->c->onode_space.cache->dumped_onodes)::value_type* oldest_slot = nullptr;

    // 顺序检查起点落在重排区间内的每条映射。
    for (auto extent = extent_map.lower_bound(Extent(needs_reshard_begin)); extent != extent_map.end(); ++extent) {
      // 到达保留区间就停止修改映射。
      if (extent->logical_offset >= needs_reshard_end) {
	break;
      }
      dout(30) << __func__ << " extent " << *extent << dendl;
      // 遇到大空洞时可能需跳过多片，直到当前片覆盖映射起点。
      while (extent->logical_offset >= shard_end) {
	shard_start = shard_end;
	ceph_assert(current_shard != end_shard);
	++current_shard;
	// 推进到目录末尾后使用对象上界收住尾片。
	if (current_shard == end_shard) {
	  shard_end = BlueStore::OBJECT_MAX_SIZE;
	} else {
	  shard_end = current_shard->offset;
	}
	dout(30) << __func__ << "  shard 0x" << std::hex << shard_start
		 << " to 0x" << shard_end << std::dec << dendl;
      }

      // 按完整 Blob 判断越界，即使当前映射自身完全落在片内。
      if (extent->blob_escapes_range(shard_start, shard_end - shard_start)) {
	BlobRef b = extent->blob;
	uint32_t bstart = extent->blob_start();
	uint32_t bend = extent->blob_end();
	// 已有跨片编号的实例不重复分配。
	if (!b->is_spanning()) {
	  // We have two options: (1) split the blob into pieces at the
	  // shard boundaries (and adjust extents accordingly), or (2)
	  // mark it spanning.  We prefer to cut the blob if we can.  Note that
	  // we may have to split it multiple times--potentially at every
	  // shard boundary.
	  // 无法切分时改用主记录中的跨片表保存布局和引用计数。
	  auto _make_spanning = [&](BlobRef& b) {
	    // 为当前对象分配唯一非负编号。
	    auto bid = allocate_spanning_blob_id();
	    b->id = bid;
	    // 让跨片表持有实例，片内映射只需编码编号。
	    spanning_blob_map[b->id] = b;
	    dout(20) << __func__ << "    adding spanning " << *b << dendl;
	    if (!was_too_many_blobs_check &&
	      too_many_blobs_threshold &&
	      spanning_blob_map.size() >= size_t(too_many_blobs_threshold)) {

	      was_too_many_blobs_check = true;
	      for (size_t i = 0; i < dumped_onodes.size(); ++i) {
		if (dumped_onodes[i].first == onode->oid) {
		  oid_slot = &dumped_onodes[i];
		  break;
		}
		if (!oldest_slot || (oldest_slot &&
		  dumped_onodes[i].second < oldest_slot->second)) {
		  oldest_slot = &dumped_onodes[i];
		}
	      }
	    }
	  };
	  // 布局与使用量都可切分时优先消除跨片依赖。
	  if (b->can_split()) {
	    auto bstart1 = bstart;
	    // 逐个检查原 Blob 覆盖的新边界，右半可能还要再切。
	    for (const auto& sh : shards) {
	      // 只在当前剩余 Blob 内部的严格切点尝试分割。
	      if (bstart1 < sh.shard_info->offset &&
		  bend > sh.shard_info->offset) {
		// 以当前右半起点为基准换算 Blob 内偏移。
		uint32_t blob_offset = sh.shard_info->offset - bstart1;
		// 切点还须符合布局与引用计数各自的对齐要求。
		if (b->can_split_at(blob_offset)) {
		  dout(20) << __func__ << "    splitting blob, bstart 0x"
			   << std::hex << bstart1 << " blob_offset 0x"
			   << blob_offset << std::dec << " " << *b << dendl;
		  // 同步调整引用此 Blob 的映射，返回的新右半接续检查。
		  b = split_blob(b, blob_offset, sh.shard_info->offset);
                  // 右半没有物理数据时无需为它继续分片。
                  if (b->get_blob().get_ondisk_size() == 0) {
                    // The blob b is empty; there are no extents that can reference it.
                    // It will be deleted as soon as it gets out of scope.
                    break;
                  }
		  // switch b to the new right-hand side, in case it
		  // *also* has to get split.
		  // 下一次切点换算从刚生成的右半起算。
		  bstart1 = sh.shard_info->offset;
		  onode->c->store->logger->inc(l_bluestore_blob_split);
		} else {
		  // 当前边界不可切时给剩余实例登记跨片编号并停止拆分。
		  _make_spanning(b);
		  break;
		}
	      }
	    }
	  } else {
	    // 整体不支持切分时直接保留为跨片 Blob。
	    _make_spanning(b);
	  }
	} // if (!extent->blob->is_spanning())
	// Make sure extent with a spanning blob doesn't span over shard boundary
	// 底层 Blob 可跨片，但单条逻辑映射仍必须只归属一片。
	if (extent->blob->is_spanning()) {
	  BlobRef b = extent->blob;
	  uint32_t bstart = extent->blob_start();
	  // 逐个检查跨片 Blob 覆盖的分片起点。
	  for (const auto& sh : shards) {
	    // 将内部边界换算为原 Blob 中的字节偏移。
	    if (bstart < sh.shard_info->offset && bend > sh.shard_info->offset) {
	      uint32_t blob_offset = sh.shard_info->offset - bstart;
	      auto pos = sh.shard_info->offset;
	      // 只有切点严格位于当前映射内部才创建右段。
	      if (extent->logical_offset < pos && extent->logical_end() > pos) {
		// split extent
		size_t left = pos - extent->logical_offset;
		// 右段仍引用同一跨片实例，逻辑引用总量不变。
		Extent* ne = new Extent(pos, blob_offset, extent->length - left, b);
		// 先插入右段再缩短左段，外层遍历可继续检查新段。
		extent_map.insert(*ne);
		extent->length = left;
		dout(20) << __func__ << "  split " << *extent << dendl;
		dout(20) << __func__ << "     to " << *ne << dendl;
	      }
	    }
	  }
	}
      } else {
	// 原跨片实例现在完全落在一片内，可改为局部编码。
	if (extent->blob->is_spanning()) {
	  // 移除主记录中的编号引用，再标记为局部实例。
	  spanning_blob_map.erase(extent->blob->id);
	  extent->blob->id = -1;
	  dout(20) << __func__ << "    un-spanning " << *extent->blob << dendl;
	}
      }
    }
    bool do_dump = (!oid_slot && was_too_many_blobs_check) ||
      (oid_slot &&
	(mono_clock::now() - oid_slot->second >= make_timespan(5 * 60)));
    if (do_dump) {
      dout(0) << __func__
	      << " spanning blob count exceeds threshold, "
	      << spanning_blob_map.size() << " spanning blobs"
	      << dendl;
      _dump_onode<0>(cct, *onode);
      if (oid_slot) {
	oid_slot->second = mono_clock::now();
      } else {
	ceph_assert(oldest_slot);
	oldest_slot->first = onode->oid;
	oldest_slot->second = mono_clock::now();
      }
    }
  }

  // 目录与映射归属已调整完毕，清除重排请求供最终编码。
  clear_needs_reshard();
}

// 以同一请求依次完成边界规划和布局修改。
void bluestore::ExtentMap::reshard(
  KeyValueDB *db,
  KeyValueDB::Transaction t,
  uint32_t segment_size) {
  // 先计算新目录，避免边扫描旧目录边修改。
  auto plan = reshard_decision(segment_size);
  // 应用计划时才补读旧片并向事务登记旧键删除。
  reshard_action(plan, db, t);
}

// 对选定区间先核验可编码性并估算空间，再写出紧凑映射流。
bool bluestore::ExtentMap::encode_some(
  uint32_t offset,
  uint32_t length,
  bufferlist& bl,
  unsigned *pn,
  bool complain_extent_overlap,
  bool complain_shard_spanning)
{
  // 仅选取起点落在本片的映射，左邻由前片负责。
  Extent dummy(offset);
  auto start = extent_map.lower_bound(dummy);
  uint32_t end = offset + length;

  // 输出版本二，差异由 Blob 引用表编解码处理。
  __u8 struct_v = 2; // Version 2 differs from v1 in blob's ref_map
                     // serialization only. Hence there is no specific
                     // handling at ExtentMap level.

  unsigned n = 0;
  size_t bound = 0;
  uint32_t prev_offset_end = 0;
  // 第一轮统计映射条数和字节上界，遇到不能独立编码的布局提前退出。
  for (auto p = start;
       p != extent_map.end() && p->logical_offset < end;
       ++p, ++n) {
    ceph_assert(p->logical_offset >= offset);
    if (complain_extent_overlap) {
      if (p->logical_offset < prev_offset_end) {
        using P = bluestore::printer;
        dout(-1) << __func__ << " extents overlap: "
                 << std::hex << offset <<"~" << length
                 << " " << p->logical_offset <<"~" << p->length
                 << std::dec << std::endl
                 << onode->print(P::NICK + P::SDISK + P::SUSE + P::SBUF)
                 << dendl;
	ceph_abort_msg("extents overlaps");
      }
      prev_offset_end = p->logical_end();
    }
    // 清除片内临时编号，确保第二轮首次遇到时写出完整定义。
    p->blob->last_encoded_id = -1;
    // 局部 Blob 伸出本片时缺少跨片表示，必须先重排。
    if (!p->blob->is_spanning() && p->blob_escapes_range(offset, length)) {
      dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
	       << std::dec << " hit new spanning blob " << *p << dendl;
      // 按整个 Blob 的逻辑跨度登记请求，返回真让调用者放弃试编码。
      request_reshard(p->blob_start(), p->blob_end());
      return true;
    } else if (p->blob->is_spanning() && p->logical_end() > end) {
      dout(20) << __func__ << std::hex << offset << "~" << length
               << std::dec << " extent stands out " << *p << dendl;
      // 即使 Blob 已有跨片编号，单段映射越过片尾仍须按整个 Blob 范围重排。
      request_reshard(p->blob_start(), p->blob_end());
      return true;
    } else {
      // 为编号、间隔、长度和内部偏移预留变长整数上界。
      denc_varint(0, bound); // blobid
      denc_varint(0, bound); // logical_offset
      denc_varint(0, bound); // len
      denc_varint(0, bound); // blob_offset

      // 按包含局部布局的情况估算空间，不随片内条目保存使用量。
      p->blob->bound_encode(
        bound,
        struct_v,
        p->blob->get_sbid(),
        false);
    }
  }

  // 再计入版本和映射总数的头部开销。
  denc(struct_v, bound);
  denc_varint(0, bound); // number of extents

  {
    // 获取足够的连续写入空间，使解码端可用单缓冲读取。
    auto app = bl.get_contiguous_appender(bound);
    // 在所有条目前写版本与实际条数。
    denc(struct_v, app);
    denc_varint(n, app);
    // 调用者提供计数指针时回填本次编码的映射数。
    if (pn) {
      *pn = n;
    }

    // 第二轮从零开始计算序号、前一末端和前一长度。
    n = 0;
    uint64_t pos = 0;
    uint64_t prev_len = 0;
    // 按与第一轮相同的顺序输出各条映射。
    for (auto p = start;
	 p != extent_map.end() && p->logical_offset < end;
	 ++p, ++n) {
      unsigned blobid;
      if (complain_shard_spanning) {
        if (p->logical_end() > end) {
          using P = bluestore::printer;
          dout(-1) << __func__ << " extent spans shard after reshard " << ": " << std::endl
            << onode->print(P::NICK + P::SDISK + P::SUSE + P::SBUF) << dendl;
          ceph_abort();
        }
      }
      // 只有局部 Blob 首次出现时才在条目后附完整布局。
      bool include_blob = false;
      // 跨片条目用对象级编号并置专用标志，零号也能识别。
      if (p->blob->is_spanning()) {
	blobid = p->blob->id << BLOBID_SHIFT_BITS;
	blobid |= BLOBID_FLAG_SPANNING;
      } else if (p->blob->last_encoded_id < 0) {
	// 片内首次定义以零作线上的编号，保存序号加一供以后回指。
	p->blob->last_encoded_id = n + 1;  // so it is always non-zero
	include_blob = true;
	blobid = 0;  // the decoder will infer the id from n
      } else {
	// 后续引用只写首次定义的序号加一，低位留给标志。
	blobid = p->blob->last_encoded_id << BLOBID_SHIFT_BITS;
      }
      // 紧接前一段时可省掉零间隔。
      if (p->logical_offset == pos) {
	blobid |= BLOBID_FLAG_CONTIGUOUS;
      }
      // 从 Blob 首字节开始时省略内部偏移。
      if (p->blob_offset == 0) {
	blobid |= BLOBID_FLAG_ZEROOFFSET;
      }
      // 与上段等长时沿用长度，否则更新后续比较基准。
      if (p->length == prev_len) {
	blobid |= BLOBID_FLAG_SAMELENGTH;
      } else {
	prev_len = p->length;
      }
      // 先写含标志的编号，解码端据此知道后面有哪些字段。
      denc_varint(blobid, app);
      // 非连续时只写相对上段末端的间隔字节数。
      if ((blobid & BLOBID_FLAG_CONTIGUOUS) == 0) {
	denc_varint_lowz(p->logical_offset - pos, app);
      }
      // 非零内部偏移才占用额外编码。
      if ((blobid & BLOBID_FLAG_ZEROOFFSET) == 0) {
	denc_varint_lowz(p->blob_offset, app);
      }
      // 长度发生变化时写入新的字节数。
      if ((blobid & BLOBID_FLAG_SAMELENGTH) == 0) {
	denc_varint_lowz(p->length, app);
      }
      // 更新下一段计算间隔所需的基准。
      pos = p->logical_end();
      // 首次定义附带共享编号等布局信息，局部使用量由解码端重建。
      if (include_blob) {
	p->blob->encode(app, struct_v, p->blob->get_sbid(), false);
      }
    }
  }
  /*derr << __func__ << bl << dendl;
  derr << __func__ << ":";
  bl.hexdump(*_dout);
  *_dout << dendl;
  */
  // 返回假表示编码完成，无需因此区间重排。
  return false;
}

/////////////////// BlueStore::ExtentMap::DecoderExtent ///////////
// 按标志还原一条映射，并将 Blob 定义或编号交给具体解码器。
void bluestore::ExtentMap::ExtentDecoder::decode_extent(
  Extent* le,
  __u8 struct_v,
  bptr_c_it_t& p,
  bluestore::Collection* c)
{
  uint64_t blobid;
  // 先读取打包在一起的编号与低位标志。
  denc_varint(blobid, p);
  // 未声明连续时从上一末端加上编码的空洞长度。
  if ((blobid & BLOBID_FLAG_CONTIGUOUS) == 0) {
    uint64_t gap;
    denc_varint_lowz(gap, p);
    pos += gap;
  }
  // 此时游标就是本段对象内起点。
  le->logical_offset = pos;
  // 未省略内部偏移时读取其值，否则从 Blob 首字节开始。
  if ((blobid & BLOBID_FLAG_ZEROOFFSET) == 0) {
    denc_varint_lowz(le->blob_offset, p);
  } else {
    le->blob_offset = 0;
  }
  // 非等长条目更新累计状态，等长条目直接复用前值。
  if ((blobid & BLOBID_FLAG_SAMELENGTH) == 0) {
    denc_varint_lowz(prev_len, p);
  }
  le->length = prev_len;
  // 先判断跨片标志，避免把跨片零号误当成局部定义。
  if (blobid & BLOBID_FLAG_SPANNING) {
    // 去掉低位标志后直接使用对象级编号。
    consume_blobid(le, true, blobid >> BLOBID_SHIFT_BITS);
  } else {
    // 局部编号去除标志后才能判断是回指还是新定义。
    blobid >>= BLOBID_SHIFT_BITS;
    // 非零回指减一还原首次定义时的映射序号。
    if (blobid) {
      consume_blobid(le, false, blobid - 1);
    } else {
      // dummy onodes might not have collections, we need a check for it.
      uint64_t sbid = 0;
      // 零号表示紧随局部布局，使用量无需从流中读取。
      BlobRef b = decode_create_blob(p, struct_v, &sbid, false, c);
      // 以当前映射序号登记新定义，供后续回指。
      consume_blob(le, extent_pos, sbid, b);
    }
  }
  // 逻辑游标移至本段末端，序号按映射而非 Blob 递增。
  pos += prev_len;
  ++extent_pos;
}

// 解析一份内联或分片映射流，并交叉核对声明条数。
unsigned bluestore::ExtentMap::ExtentDecoder::decode_some(
  const bufferlist& bl, bluestore::Collection* c)
{
  __u8 struct_v;
  uint32_t num;

  // 解码迭代器从首缓冲读取，要求编码连续。
  ceph_assert(bl.get_num_buffers() <= 1);
  auto p = bl.front().begin_deep();
  denc(struct_v, p);
  // Version 2 differs from v1 in blob's ref_map
  // serialization only. Hence there is no specific
  // handling at ExtentMap level below.
  // 只接受能解释引用表格式的两个版本。
  ceph_assert_decode(struct_v == 1 || struct_v == 2);
  // 先读声明条数，最终与实际消耗的映射数比对。
  denc_varint(num, p);

  extent_pos = 0;
  // 按缓冲结束位置停止，逐条申请、解析并移交节点。
  while (!p.end()) {
    // 完整解码器在此取得待构造节点的临时所有权。
    Extent* le = get_next_extent();
    // 解析偏移与布局时若抛错，当前节点尚未移交。
    decode_extent(le, struct_v, p, c);
    // 只有完整解出的节点才插入目标索引。
    add_extent(le);
  }
  // 多余或缺少条目都会触发解码检查。
  ceph_assert_decode(extent_pos == num);
  return num;
}

// 先从主记录恢复独立于各片加载顺序的跨片表。
void bluestore::ExtentMap::ExtentDecoder::decode_spanning_blobs(
  bptr_c_it_t& p, bluestore::Collection* c)
{
  __u8 struct_v;
  denc(struct_v, p);
  // Version 2 differs from v1 in blob's ref_map
  // serialization only. Hence there is no specific
  // handling at ExtentMap level.
  // 版本决定随 Blob 保存的使用量应如何读取。
  ceph_assert_decode(struct_v == 1 || struct_v == 2);

  unsigned n;
  denc_varint(n, p);
  // 按声明数量读取编号与布局，后面还可能有内联映射。
  while (n--) {
    decltype(Blob::id) id;
    // 跨片编号直接保存在流中，无需减一。
    denc_varint(id, p);

    uint64_t sbid = 0;
    // 传真恢复使用量，因为单片映射不足以重建全部引用。
    BlobRef b = decode_create_blob(p, struct_v, &sbid, true, c);
    b->id = id;
    // 按恢复的编号登记，并关联可选共享状态。
    consume_spanning_blob(sbid, b);
  }
}

/////////////////// BlueStore::ExtentMap::DecoderExtentFull ///////////
// 构造保留校验数据的完整 Blob 实例。
bluestore::BlobRef bluestore::ExtentMap::ExtentDecoderFull::decode_create_blob(
  bptr_c_it_t& p,
  __u8 struct_v,
  uint64_t* sbid,
  bool include_ref_map,
  bluestore::Collection* c) {
  // 有集合时走缓存计数路径，无集合时仅分配独立实例。
  BlobRef b = c ? c->new_blob() : new Blob(nullptr);
  // 传递版本和是否含引用表的约定，共享编号经指针带回。
  b->decode<true>(p, struct_v, sbid, include_ref_map, c);
  return b;
}

// 将回指解析为已存在的 Blob，并按编号类型决定是否补记使用量。
void bluestore::ExtentMap::ExtentDecoderFull::consume_blobid(
  bluestore::Extent* le, bool spanning, uint64_t blobid) {
  ceph_assert(le);
  // 跨片实例已从主记录恢复计数，直接绑定即可。
  if (spanning) {
    le->assign_blob(extent_map.get_spanning_blob(blobid));
  } else {
    // 片内回指必须在已建立的序号表范围内。
    ceph_assert_decode(blobid < blobs.size());
    // 复用首次定义的实例并登记映射计数。
    le->assign_blob(blobs[blobid]);
    // we build ref_map dynamically for non-spanning blobs
    // 局部布局未持久化使用量，按当前段的 Blob 内坐标累加。
    le->blob->get_ref(
      extent_map.onode->c,
      le->blob_offset,
      le->length);
  }
}

// 登记首次解出的局部定义并建立第一段逻辑引用。
void bluestore::ExtentMap::ExtentDecoderFull::consume_blob(
  bluestore::Extent* le, uint64_t extent_no, uint64_t sbid, BlobRef b) {
  ceph_assert(le);
  // 序号按映射计数，扩表到当前下标以容纳中间的回指条目。
  blobs.resize(extent_no + 1);
  blobs[extent_no] = b;
  // 仅共享布局会按编号打开共享状态。
  extent_map.onode->c->open_shared_blob(sbid, b);
  // 绑定映射并将其计入缓存。
  le->assign_blob(b);
  // 将首次定义所在的这段字节计入 Blob 使用量。
  le->blob->get_ref(
    extent_map.onode->c,
    le->blob_offset,
    le->length);
}

// 保存跨片定义，使任一分片都能独立解析该编号。
void bluestore::ExtentMap::ExtentDecoderFull::consume_spanning_blob(
  uint64_t sbid, BlobRef b) {
  // 对象级表持有实例，即使相关分片尚未加载也可访问。
  extent_map.spanning_blob_map[b->id] = b;
  // 跨片和跨对象共享是独立属性，仍需按标志关联共享记录。
  extent_map.onode->c->open_shared_blob(sbid, b);
}

// 为当前解码步骤建立尚未入表的空节点。
bluestore::Extent* bluestore::ExtentMap::ExtentDecoderFull::get_next_extent()
{
  // 独占指针负责异常路径，交出的裸指针仅供填充。
  pending_extent = std::make_unique<Extent>();
  return pending_extent.get();
}

// 把成功解码的节点从临时所有者转入侵入式索引。
void bluestore::ExtentMap::ExtentDecoderFull::add_extent(bluestore::Extent* le)
{
  // 核对移交的是本轮申请的同一节点。
  ceph_assert(le == pending_extent.get());
  // 先完成插入，再放弃临时所有权。
  extent_map.extent_map.insert(*le);
  pending_extent.release();     // ownership now with the intrusive set
}

// 每次解一片都新建解码器，隔离局部编号与差分游标。
unsigned bluestore::ExtentMap::decode_some(bufferlist& bl)
{
  ExtentDecoderFull edecoder(*this);
  // 返回核对后的映射数，供运行时分片记录。
  unsigned n = edecoder.decode_some(bl, onode->c);
  return n;
}

// 为主记录中的跨片表累加最坏编码字节数。
void bluestore::ExtentMap::bound_encode_spanning_blobs(size_t& p)
{
  // Version 2 differs from v1 in blob's ref_map
  // serialization only. Hence there is no specific
  // handling at ExtentMap level.
  __u8 struct_v = 2;

  // 先计入版本和条数，再按每项编号的变长上界预留。
  denc(struct_v, p);
  denc_varint((uint32_t)0, p);
  size_t key_size = 0;
  denc_varint((uint32_t)0, key_size);
  // 编号开销随跨片实例数量增长。
  p += spanning_blob_map.size() * key_size;
  // 每个布局都需额外计入完整使用量表。
  for (const auto& i : spanning_blob_map) {
    i.second->bound_encode(p, struct_v, i.second->get_sbid(), true);
  }
}

// 按解码器预期的顺序输出主记录中的跨片定义。
void bluestore::ExtentMap::encode_spanning_blobs(
  bufferlist::contiguous_appender& p)
{
  // Version 2 differs from v1 in blob's ref_map
  // serialization only. Hence there is no specific
  // handling at ExtentMap level.
  __u8 struct_v = 2;

  // 写出版本和实际条数，空表也保留头部。
  denc(struct_v, p);
  denc_varint(spanning_blob_map.size(), p);
  // 按编号遍历，每个实例只写出一次。
  for (auto& i : spanning_blob_map) {
    denc_varint(i.second->id, p);
    // 传真将使用量与布局一起保存，避免依赖全部分片同时驻留。
    i.second->encode(p, struct_v, i.second->get_sbid(), true);
  }
}

// 将主记录中的分片目录映射为同序的运行时状态。
void bluestore::ExtentMap::init_shards(bool loaded, bool dirty)
{
  // 运行时数组与目录等长，便于按下标访问。
  shards.resize(onode->onode.extent_map_shards.size());
  unsigned i = 0;
  // 逐项借用目录地址，并沿用调用方指定的加载和修改状态。
  for (auto &s : onode->onode.extent_map_shards) {
    shards[i].shard_info = &s;
    // 从库恢复时两者为假，首次拆出新片时两者为真。
    shards[i].loaded = loaded;
    shards[i].dirty = dirty;
    ++i;
  }
}

// 加载请求涉及的分片，并返回整片覆盖的对象坐标范围。
std::pair<uint32_t, uint32_t> bluestore::ExtentMap::fault_range_ex(
  KeyValueDB *db,
  uint32_t offset,
  uint32_t length)
{
  dout(30) << __func__ << " 0x" << std::hex << offset << "~" << length
	   << std::dec << dendl;
  // 内联布局已完整驻留，返回整个对象地址空间。
  if (shards.size() == 0) {
    // no sharding yet; everyting is loaded
    return {0, BlueStore::OBJECT_MAX_SIZE};
  }
  // 定位首字节和截断后末端各自所在的分片。
  auto start = seek_shard(offset);
  auto last = seek_shard(range_end(offset, length));
  // 加载包含末端的片，即使请求恰好结束在片边界。
  maybe_load_shard(db, start, last);
  // 左界取首片起点，右界取末片之后的起点或对象上界。
  uint32_t left_bound = shards[start].shard_info->offset;
  uint32_t right_bound =  (size_t)last + 1 < shards.size() ?
                          shards[last + 1].shard_info->offset : BlueStore::OBJECT_MAX_SIZE;
  dout(20) << __func__ << " start=" << start << " last=" << last
    << " -> 0x" << std::hex << left_bound << "~" << right_bound
    << std::dec << dendl;
  // 返回的是两个边界位置，调用者可据此扩展扫描范围。
  return {left_bound, right_bound};
}

// 在读写映射前补齐指定范围内尚未解码的分片。
void bluestore::ExtentMap::fault_range(
  KeyValueDB *db,
  uint32_t offset,
  uint32_t length)
{
  dout(30) << __func__ << " 0x" << std::hex << offset << "~" << length
	   << std::dec << dendl;
  // 无独立分片时内联映射已随主记录加载。
  if (shards.size() == 0) {
    // no sharding yet; everyting is loaded
    return;
  }
  // 分别查找起点和末端，末端先按对象上界截断以防回绕。
  auto start = seek_shard(offset);
  auto last = seek_shard(range_end(offset, length));
  // 末端恰在片界时也加载右片，dirty_range 则按最后一个实际字节标脏。
  maybe_load_shard(db, start, last);
}

// 按目录顺序读取缺失的映射片，保留已驻留的内存修改。
void bluestore::ExtentMap::maybe_load_shard(
  KeyValueDB *db,
  int start,
  int last)
{
  // 两端必须为有序的非负分片下标。
  ceph_assert(last >= start);
  ceph_assert(start >= 0);

  string key;
  // 末片也需检查，处理完每片再推进下标。
  while (start <= last) {
    // 访问前确认当前下标仍在目录范围内。
    ceph_assert((size_t)start < shards.size());
    auto p = &shards[start];
    // 只有尚未加载的片才从数据库读取。
    if (!p->loaded) {
      auto shard_load_start = ceph::mono_clock::now();
      BLUE_SCOPE(maybe_load_shard);
      dout(30) << __func__ << " opening shard 0x" << std::hex
	       << p->shard_info->offset << std::dec << dendl;
      // 每次未命中使用新的值缓冲，键缓冲则可跨片复用。
      bufferlist v;
      // 用主键和片起点构造键，后续片可复用键缓冲并改写偏移。
      generate_extent_shard_key_and_apply(
	onode->key, p->shard_info->offset, &key,
        [&](const string& final_key) {
          // 按对象前缀读取本片的完整编码。
          int r = db->get(PREFIX_OBJ, final_key, &v);
          // 目录已声明该片，读取失败不能按稀疏空洞处理。
          if (r < 0) {
	    derr << __func__ << " missing shard 0x" << std::hex
		 << p->shard_info->offset << std::dec << " for " << onode->oid
		 << dendl;
	    // 读取错误触发断言，此处没有自动重试。
	    ceph_assert(r >= 0);
          }
        }
      );
      // 解码并保存映射条数，供后续规划分片大小。
      p->extents = decode_some(v);
      // 解码成功后才允许后续访问复用本片。
      p->loaded = true;
      uint32_t shard_end =
        (size_t)start + 1 < shards.size() ? (p + 1)->shard_info->offset : BlueStore::OBJECT_MAX_SIZE;
      dout(20) << __func__ << " open shard for range 0x"
               << std::hex << p->shard_info->offset << "~" << shard_end << std::dec
	       << " (" << v.length() << " bytes)" << dendl;
      // 新装入的片应未被修改，编码字节数必须与目录一致。
      ceph_assert(p->dirty == false);
      ceph_assert(v.length() == p->shard_info->bytes);

      onode->c->store->logger->tinc(l_bluestore_onode_shard_miss_lat,
                                     ceph::mono_clock::now() - shard_load_start);

      onode->c->store->logger->inc(l_bluestore_onode_shard_misses);
    } else {
      onode->c->store->logger->inc(l_bluestore_onode_shard_hits);
    }
    // 已驻留和刚装入的分片都只扫描一遍。
    ++start;
  }
}

// 使被修改范围的旧编码失效，留待事务记录节点时重建。
void bluestore::ExtentMap::dirty_range(
  uint32_t offset,
  uint32_t length)
{
  dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
	   << std::dec << dendl;
  // 内联布局只有一份编码，任一局部修改都会使它失效。
  if (shards.empty()) {
    dout(20) << __func__ << " mark inline shard dirty" << dendl;
    // 清空编码作为下一轮需要重新编码的信号。
    inline_bl.clear();
    return;
  }
  // 先定位首字节所在片。
  auto start = seek_shard(offset);
  // 零长度也按一个字节处理，确保起点所在片被标记。
  if (length == 0) {
    length = 1;
  }
  // 用最后一个实际字节确定末片，恰好贴边时不标脏右邻。
  auto last = seek_shard(offset + length - 1);
  // 起点找不到所属分片时不修改状态。
  if (start < 0)
    return;

  ceph_assert(last >= start);
  // 对含首尾的片区间逐片核实加载状态。
  while (start <= last) {
    ceph_assert((size_t)start < shards.size());
    auto p = &shards[start];
    // 未加载的片缺少原有映射，不能直接拿局部变化覆盖。
    if (!p->loaded) {
      derr << __func__ << "on write 0x" << std::hex << offset
	   << "~" << length << " shard 0x" << p->shard_info->offset
	   << std::dec << " is not loaded, can't mark dirty" << dendl;
      // 违反先加载再修改的前提时直接终止。
      ceph_abort_msg("can't mark unloaded shard dirty");
    }
    // 已经标脏的片无需再次设置。
    if (!p->dirty) {
      dout(20) << __func__ << " mark shard 0x" << std::hex
	       << p->shard_info->offset << std::dec << " dirty" << dendl;
      // 只登记待编码状态，实际写入批次由 update 完成。
      p->dirty = true;
    }
    ++start;
  }
}

bluestore::extent_map_t::iterator bluestore::ExtentMap::find(
  uint64_t offset)
{
  Extent dummy(offset);
  return extent_map.find(dummy);
}

// 找到覆盖目标字节的映射，若落在空洞则返回右邻或末尾。
bluestore::extent_map_t::iterator bluestore::ExtentMap::seek_lextent(
  uint64_t offset)
{
  Extent dummy(offset);
  // 先按起点查找不早于目标的第一段。
  auto fp = extent_map.lower_bound(dummy);
  // 若有左邻，它可能从更早位置延伸到目标字节。
  if (fp != extent_map.begin()) {
    --fp;
    // 左邻排他末端不超过目标时恢复原候选，贴边不算命中。
    if (fp->logical_end() <= offset) {
      ++fp;
    }
  }
  return fp;
}

// 在只读索引中查找覆盖目标的映射或其右邻。
bluestore::extent_map_t::const_iterator bluestore::ExtentMap::seek_lextent(
  uint64_t offset) const
{
  Extent dummy(offset);
  // 按起点取得右侧候选，末尾也可能有覆盖目标的前驱。
  auto fp = extent_map.lower_bound(dummy);
  // 只有存在前驱时才能回退检查。
  if (fp != extent_map.begin()) {
    --fp;
    // 前驱未覆盖目标就返回右侧候选。
    if (fp->logical_end() <= offset) {
      ++fp;
    }
  }
  return fp;
}

// Split extent at desired offset.
// Returns iterator to the right part.
// 将一条映射拆成共享同一 Blob 的左右两段，返回右段位置。
bluestore::extent_map_t::iterator bluestore::ExtentMap::split_at(
  bluestore::extent_map_t::iterator p, uint32_t offset)
{
  // 切点必须严格位于有效节点内部，避免产生零长度段。
  ceph_assert(p != extent_map.end());
  ceph_assert(p->logical_offset < offset);
  ceph_assert(offset < p->logical_end());
  // 在缩短原段前利用原末端构造右段，内部偏移同步前移。
  add(offset, p->blob_offset + (offset - p->logical_offset),
      p->logical_end() - offset, p->blob);
  // 原节点保留左侧长度，两段合计使用量不变。
  p->length = offset - p->logical_offset;
  // 新右段紧随原节点，前进一步即可定位。
  ++p;
  return p;
}

// If inside extent split it, and return right part.
// If not inside extent return extent on right.
// 必要时在对象偏移处切开映射，为整段删除准备起始位置。
bluestore::extent_map_t::iterator bluestore::ExtentMap::maybe_split_at(uint32_t offset)
{
  // 从覆盖切点的段或空洞右侧的段开始。
  auto p = seek_lextent(offset);
  // 右侧已无映射时直接返回末尾。
  if (p != extent_map.end()) {
    // 切点落在段内才需要创建新节点。
    if (p->logical_offset < offset && offset < p->logical_end()) {
      // need to split
      // 右段从切点对应的 Blob 内字节开始。
      add(offset, p->blob_offset + (offset - p->logical_offset),
          p->logical_end() - offset, p->blob);
      // 保留左段前缀，并将游标移到新右段。
      p->length = offset - p->logical_offset;
      ++p;
      // check that we moved to proper extent
      // 新右段起点必须与切点一致。
      ceph_assert(p->logical_offset == offset);
    } else {
      // the extent is either outside offset or exactly at
    }
  }
  // 已在边界或空洞中时原候选就是要返回的右邻。
  return p;
}

// If there exist extent at `offset` return it,
// otherwise return smallest that `offset < logical_offset`.
// 查找起点不小于目标的位置，不回退到覆盖目标的前驱。
bluestore::extent_map_t::iterator bluestore::ExtentMap::seek_nextent(
  uint64_t offset)
{
  Extent dummy(offset);
  // 只比较逻辑起点，结果可用于按边界继续遍历。
  auto p = extent_map.lower_bound(dummy);
  return p;
}

// 判断非空字节范围是否命中当前已加载的任一映射。
bool bluestore::ExtentMap::has_any_lextents(uint64_t offset, uint64_t length)
{
  // 从可能覆盖起点的段开始，避免遗漏左侧伸入的映射。
  auto fp = seek_lextent(offset);
  // 没有后继或首个候选已在排他末端之外时整个范围无映射。
  if (fp == extent_map.end() || fp->logical_offset >= offset + length) {
    return false;
  }
  return true;
}

// 合并同片内可拼接的逻辑映射，减少元数据节点数。
int bluestore::ExtentMap::compress_extent_map(
  uint64_t offset,
  uint64_t length)
{
  // 空索引没有可合并的邻段。
  if (extent_map.empty())
    return 0;
  int removed = 0;
  // 定位写入处并尽量多看一条左邻，便于合并写入边界。
  auto p = seek_lextent(offset);
  if (p != extent_map.begin()) {
    --p;  // start to the left of offset
  }
  // the caller should have just written to this region
  // 非空表回退后应至少有一条可检查的映射。
  ceph_assert(p != extent_map.end());

  // identify the *next* shard
  auto pshard = shards.begin();
  // 找到严格晚于当前映射起点的第一条分片边界。
  while (pshard != shards.end() &&
	 p->logical_offset >= pshard->shard_info->offset) {
    ++pshard;
  }
  uint64_t shard_end;
  // 没有右邻分片时以对象上界限制合并。
  if (pshard != shards.end()) {
    shard_end = pshard->shard_info->offset;
  } else {
    shard_end = BlueStore::OBJECT_MAX_SIZE;
  }

  auto n = p;
  // 每轮比较相邻节点，内层可让同一左段连续吸收多段。
  for (++n; n != extent_map.end(); p = n++) {
    // 恰从写入末端起步的右邻仍可能相接，严格超过才停止外层扫描。
    if (n->logical_offset > offset + length) {
      break;  // stop after end
    }
    // 同一 Blob 的两种坐标都连续且右段仍在本片内才可合并。
    while (n != extent_map.end() &&
	   p->logical_end() == n->logical_offset &&
	   p->blob == n->blob &&
	   p->blob_offset + p->length == n->blob_offset &&
	   n->logical_offset < shard_end) {
      dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
	       << " next shard 0x" << shard_end << std::dec
	       << " merging " << *p << " and " << *n << dendl;
      // 将右段字节并入左段，逻辑引用总量不变。
      p->length += n->length;
      // 先保存下一位置再销毁被吸收的节点。
      rm(n++);
      ++removed;
    }
    // 右侧耗尽后不能再解引用游标。
    if (n == extent_map.end()) {
      break;
    }
    // 跨过当前片尾后向右推进边界游标。
    if (n->logical_offset >= shard_end) {
      ceph_assert(pshard != shards.end());
      ++pshard;
      // 有下一边界就沿用，否则将末片延伸到对象上界。
      if (pshard != shards.end()) {
	shard_end = pshard->shard_info->offset;
      } else {
	shard_end = BlueStore::OBJECT_MAX_SIZE;
      }
    }
  }
  if (removed) {
    onode->c->store->logger->inc(l_bluestore_extent_compress, removed);
  }
  // 返回减少的映射条数，数据字节并未压缩。
  return removed;
}

// 移除对象区间内的映射，把扣减引用后的旧段交给写上下文。
void bluestore::ExtentMap::punch_hole(
  bluestore::CollectionRef &c,
  uint64_t offset,
  uint64_t length,
  old_extent_map_t *old_extents)
{
  // 首段可能从洞左侧开始，需按交集保留未覆盖部分。
  auto p = seek_lextent(offset);
  uint64_t end = offset + length;
  // 按起点向右扫描，每轮移除交集或保留边缘后结束。
  while (p != extent_map.end()) {
    // 当前起点到达洞尾时右边所有映射都不受影响。
    if (p->logical_offset >= end) {
      break;
    }
    // 从洞前开始的映射必须保留左侧前缀。
    if (p->logical_offset < offset) {
      // 同一段还延伸到洞后时只删除中间部分。
      if (p->logical_end() > end) {
	// split and deref middle
	uint64_t front = offset - p->logical_offset;
	// 按保留前缀换算 Blob 内起点，只扣洞内字节。
	bluestore::OldExtent* oe = bluestore::OldExtent::create(c, offset, p->blob_offset + front,
					  length, p->blob);
	// 保存旧片段和待核算物理段。
	old_extents->push_back(*oe);
	// 在洞尾重建右侧后缀，沿用原 Blob。
	add(end,
	    p->blob_offset + front + length,
	    p->length - front - length,
	    p->blob);
	// 左段缩至洞前，整个洞已覆盖完毕。
	p->length = front;
	break;
      } else {
	// deref tail
	// 仅切掉尾部时，查找结果必须确实与洞相交。
	ceph_assert(p->logical_end() > offset); // else seek_lextent bug
	uint64_t keep = offset - p->logical_offset;
	// 按原段长度减去保留长度计算要扣的尾部。
	bluestore::OldExtent* oe = bluestore::OldExtent::create(c, offset, p->blob_offset + keep,
					  p->length - keep, p->blob);
	// 将被截掉的旧尾部交给后续空间结算。
	old_extents->push_back(*oe);
	// 保留左侧前缀，下一段仍可能与洞相交。
	p->length = keep;
	++p;
	continue;
      }
    }
    // 起点和末端都在洞内时可以整段移除。
    if (p->logical_offset + p->length <= end) {
      // deref whole lextent
      // 保存完整旧映射并扣减其逻辑引用。
      bluestore::OldExtent* oe = bluestore::OldExtent::create(c, p->logical_offset, p->blob_offset,
				        p->length, p->blob);
      // 旧段列表接管记录，索引中的原节点可销毁。
      old_extents->push_back(*oe);
      // 先推进迭代器，避免访问已删除节点。
      rm(p++);
      continue;
    }
    // deref head
    // 最后一段伸出洞尾，只需保留右侧字节。
    uint64_t keep = p->logical_end() - end;
    BlobRef b = p->blob;
    // 从原 Blob 内起点扣除洞内的前缀长度。
    bluestore::OldExtent* oe = bluestore::OldExtent::create(c, p->logical_offset, p->blob_offset,
				      p->length - keep, b);
    // 将截下的前缀记入旧映射列表。
    old_extents->push_back(*oe);

    // 起点是索引键，在洞尾另建后缀节点再删除原节点。
    add(end, p->blob_offset + p->length - keep, keep, p->blob);
    // 后缀已经在洞外，无需继续扫描。
    rm(p);
    break;
  }
}

/// Empties range [offset~length] of object o that is in collection c.
/// Collects unused elements:
/// released - sequence of allocation units that are no longer used
/// pruned_blobs - set of blobs that are no longer used
/// shared_changed - set of shared blobs that are modified,
///                  including the case of shared blob being empty
/// statfs_delta - delta of stats
/// returns: iterator to ExtentMap following last element removed
// Writer 路径直接结算挖洞产生的逻辑、物理和共享引用变化。
bluestore::extent_map_t::iterator
bluestore::ExtentMap::punch_hole_2(
  Collection* c, //FIXME: redundant
  OnodeRef& o,	 //FIXME: redundant
  uint32_t offset,
  uint32_t length,
  PExtentVector& released,
  std::vector<BlobRef>& pruned_blobs,       //completely emptied out blobs
  std::set<SharedBlobRef>& shared_changed,  //shared blobs that have changed
  volatile_statfs& statfs_delta)
{
  uint32_t end = offset + length;
  // 先切开左边界，保留左侧前缀并从右半开始。
  auto p = maybe_split_at(offset);
  // 逐段处理起点在洞内的映射，空洞自然跳过。
  while (p != extent_map.end() && p->logical_offset < end) {
    // here split tail extent, if needed
    // 最后一段越过右界时先分离需要保留的后缀。
    if (end < p->logical_end()) {
      // 切分返回右段，退回一项才是本轮应移除的左段。
      p = split_at(p, end);
      --p;
    }
    // here always whole lextent to drop
    auto& bblob = p->blob->dirty_blob();
    uint32_t released_size = 0;
    // 非共享布局释放的物理段可直接并入候选列表。
    if (!bblob.is_shared()) {
      // 只记录本轮新增的物理字节数，供统计扣减。
      released_size =
	p->blob->put_ref_accumulate(c, p->blob_offset, p->length, &released);
    } else {
      // make sure shared blob is loaded
      // 共享布局须先取得所有持有者共用的物理引用表。
      c->load_shared_blob(p->blob->get_shared_blob());
      // more complicated shared blob release
      PExtentVector local_released;  //no longer used by local blob
      PExtentVector shared_released; //no longer used by shared blob too
      // 先求本地 Blob 不再需要的段，此时其他克隆仍可能在用。
      p->blob->put_ref_accumulate(c, p->blob_offset, p->length, &local_released);
      // filter local release disk regions
      // through SharedBlob's multi-ref ref_map disk regions
      // 可收集解除共享的提示，此路径本身不执行解除操作。
      bool unshare = false; //is there a chance that shared blob can be unshared?
      // TODO - make put_ref return released_size directly
      // 将每个本地候选按设备地址交给共享引用表再扣一次。
      for (const auto& de : local_released) {
	// 只有共享计数也归零的部分才进入最终释放列表。
	p->blob->get_shared_blob()->put_ref(de.offset, de.length, &shared_released, &unshare);
      }
      // 逐段累计实际可释放的物理字节，排除仍被共享的部分。
      for (const auto& de : shared_released) {
	released_size += de.length;
      }
      // 追加到调用者已有的释放列表，供 Writer 决定复用或归还。
      released.insert(released.end(), shared_released.begin(), shared_released.end());
      // 保存修改过的共享实例，即使引用表已空也需处理旧键。
      shared_changed.insert(p->blob->get_shared_blob());
    }
    // 分配量扣实际释放字节，存储量扣本次删除的逻辑字节。
    statfs_delta.allocated() -= released_size;
    statfs_delta.stored() -= p->length;
    // 压缩布局另行维护物理分配和解压后的逻辑大小。
    if (bblob.is_compressed()) {
      statfs_delta.compressed_allocated() -= released_size;
      statfs_delta.compressed_original() -= p->length;
      // 整个布局已无磁盘分配时才扣一次压缩载荷。
      if (!bblob.has_disk()) {
	statfs_delta.compressed() -= bblob.get_compressed_payload_length();
      }
    }
    // 当前 Blob 失去全部物理分配后从有效布局中退出。
    if (!bblob.has_disk()) {
      // 保留空实例引用供调用者后续处理。
      pruned_blobs.push_back(p->blob);
      // 跨片实例还需移除主记录中的表项并撤销编号。
      if (p->blob->is_spanning()) {
	spanning_blob_map.erase(p->blob->id);
	p->blob->id = -1;
      }
    }
    // 先保留节点地址，摘链取得后继后再显式销毁。
    Extent* e = &(*p);
    p = extent_map.erase(p);
    delete e;
  }
  // 返回洞右侧首段，供后续写入继续定位。
  return p;
}

// 安装新的对象映射，覆盖旧范围时保证复用的 Blob 不会短暂失去全部引用。
bluestore::Extent* bluestore::ExtentMap::set_lextent(
  bluestore::CollectionRef &c,
  uint64_t logical_offset,
  uint64_t blob_offset, uint64_t length, BlobRef b,
  bluestore::old_extent_map_t *old_extents)
{
  // We need to have completely initialized Blob to increment its ref counters.
  // 逻辑长度必须在首次建立使用计数之前确定。
  ceph_assert(b->get_blob().get_logical_length() != 0);

  // Do get_ref prior to punch_hole to prevent from putting reused blob into
  // old_extents list if we overwre the blob totally
  // This might happen during WAL overwrite.
  // 先增加新引用，即使完整覆盖同一 Blob 也不会在挖洞时误释放它。
  b->get_ref(onode->c, blob_offset, length);

  // 未提供旧段列表时跳过挖洞，调用者须已准备好可插入区间。
  if (old_extents) {
    // 移除原有交集并收集旧段，后续由写路径结算释放。
    punch_hole(c, logical_offset, length, old_extents);
  }

  // 用对象起点和 Blob 内起点建立等长映射。
  Extent *le = new Extent(logical_offset, blob_offset, length, b);
  // 插入后才能通过对象逻辑地址找到新布局。
  extent_map.insert(*le);
  // 新段跨片时登记重排范围，等待记录节点时统一调整。
  maybe_reshard(logical_offset, logical_offset + length);
  // 返回索引持有的节点，供写路径继续使用。
  return le;
}

// 拆分底层 Blob 并将右侧逻辑映射改用新实例及相对偏移。
bluestore::BlobRef bluestore::ExtentMap::split_blob(
  BlobRef lb,
  uint32_t blob_offset,
  uint32_t pos)
{
  // 在拆分改变原长度前，换算原 Blob 在对象中的排他末端。
  uint32_t end_pos = pos + lb->get_blob().get_logical_length() - blob_offset;
  dout(20) << __func__ << " 0x" << std::hex << pos << " end 0x" << end_pos
	   << " blob_offset 0x" << blob_offset << std::dec << " " << *lb
	   << dendl;
  // 为右侧创建归属同一集合的独立描述符。
  BlobRef rb = onode->c->new_blob();
  // 先按内部偏移拆分布局与使用量，再调整引用它们的映射。
  lb->split(onode->c, blob_offset, rb.get());

  // 从覆盖对象切点的映射开始，扫描到原 Blob 末端。
  for (auto ep = seek_lextent(pos);
       ep != extent_map.end() && ep->logical_offset < end_pos;
       ++ep) {
    // 跳过同一逻辑跨度内交错出现的其他 Blob。
    if (ep->blob != lb) {
      continue;
    }
    // 跨过切点的映射要保留左段并新建右段。
    if (ep->logical_offset < pos) {
      // split extent
      size_t left = pos - ep->logical_offset;
      // 切点正是新 Blob 起点，右段内部偏移为零。
      Extent *ne = new Extent(pos, 0, ep->length - left, rb);
      // 插入右段后缩短仍引用左侧 Blob 的原段。
      extent_map.insert(*ne);
      ep->length = left;
      dout(30) << __func__ << "  split " << *ep << dendl;
      dout(30) << __func__ << "     to " << *ne << dendl;
    } else {
      // switch blob
      // 完全位于右侧的映射，其内部起点不能早于切点。
      ceph_assert(ep->blob_offset >= blob_offset);

      // 改指新实例并扣除切点以前的字节，使对象位置保持不变。
      ep->blob = rb;
      ep->blob_offset -= blob_offset;
      dout(30) << __func__ << "  adjusted " << *ep << dendl;
    }
  }
  // 返回右半供重排路径检查它是否还跨越其他边界。
  return rb;
}

bluestore::ExtentMap::debug_au_vector_t
bluestore::ExtentMap::debug_list_disk_layout()
{
  bluestore::ExtentMap::debug_au_vector_t res;
  uint32_t l_pos = 0;
  for (auto ep = extent_map.begin(); ep != extent_map.end(); ++ep) {
    if (l_pos < ep->logical_offset) {
      // a hole in logical mapping, mark it
      res.emplace_back(-1ULL, ep->logical_offset - l_pos, 0, 0);
    }
    l_pos = ep->logical_offset + ep->length;
    const bluestore_blob_t& bblob = ep->blob->get_blob();
    uint32_t chunk_size = bblob.get_chunk_size(onode->c->store->block_size);
    uint32_t length_left = ep->length;

    bluestore_extent_ref_map_t* ref_map = nullptr;
    if (bblob.is_shared()) {
      ceph_assert(ep->blob->is_shared_loaded());
      bluestore_shared_blob_t* bsblob = ep->blob->get_shared_blob()->persistent;
      ref_map = &bsblob->ref_map;
    }

    unsigned csum_i = 0;
    size_t csum_cnt = 0;
    uint32_t length;
    if (bblob.has_csum()) {
      csum_cnt = bblob.get_csum_count();
      uint32_t csum_chunk_size = bblob.get_csum_chunk_size();
      uint64_t csum_offset_align = p2align(ep->blob_offset, csum_chunk_size);
      csum_i = csum_offset_align / csum_chunk_size;
      // size of first chunk
      length = p2align(ep->blob_offset + csum_chunk_size, csum_chunk_size) - ep->blob_offset;
      length = std::min<uint32_t>(length_left, length);
      if (csum_chunk_size < chunk_size) {
	chunk_size = csum_chunk_size;
      }
    } else {
      length = p2align(ep->blob_offset + chunk_size, chunk_size) - ep->blob_offset;
      length = std::min<uint32_t>(length_left, length);
    }

    uint32_t bo = ep->blob_offset;
    while (length_left > 0) {
      uint64_t csum_val = 0;
      if (bblob.has_csum()) {
	ceph_assert(csum_cnt > csum_i);
	csum_val = bblob.get_csum_item(csum_i);
	++csum_i;
      }
      //extract AU from extents
      uint64_t disk_extent_left; // length till the end of disk extent
      uint64_t disk_offset = bblob.calc_offset(bo, &disk_extent_left);
      bluestore_extent_ref_map_t::debug_len_cnt l_c = {0, std::numeric_limits<uint32_t>::max()};
      if (bblob.is_shared()) {
	l_c = ref_map->debug_peek(disk_offset);
	if (l_c.len < length) {
	  length = l_c.len;
	}
      }
      res.emplace_back(disk_offset, length, csum_val, l_c.cnt);
      bo += length;
      length_left -= length;
      length = chunk_size;
    };
  }
  return res;
}

namespace bluestore {
std::ostream& operator<<(std::ostream& out, const bluestore::ExtentMap::debug_au_vector_t& auv)
{
  out << "[";
  for (size_t i = 0; i < auv.size(); ++i) {
    if (i != 0) {
      out << " ";
    }
    out << "0x" << std::hex;
    if (auv[i].disk_offset != -1ULL) {
      out << auv[i].disk_offset << "~" << auv[i].disk_length
	  << "(" << std::dec << int32_t(auv[i].ref_cnts)
	  << "):" << std::hex << auv[i].chksum;
    } else {
      out << "~" << auv[i].disk_length << std::dec;
    }
  }
  out << "]" << std::dec;
  return out;
}
}

// SharedBlob

#undef dout_prefix
#define dout_prefix *_dout << "bluestore.sharedblob(" << this << ") "
#undef dout_context
#define dout_context collection->store->cct

void bluestore::SharedBlob::dump(Formatter* f) const
{
  f->dump_bool("loaded", loaded);
  if (loaded) {
    persistent->dump(f);
  } else {
    f->dump_unsigned("sbid_unloaded", sbid_unloaded);
  }
}

namespace bluestore {
ostream& operator<<(ostream& out, const bluestore::SharedBlob& sb)
{
  out << "SharedBlob(" << &sb;
  
  if (sb.loaded) {
    out << " loaded " << *sb.persistent;
  } else {
    out << " sbid 0x" << std::hex << sb.sbid_unloaded << std::dec;
  }
  return out << ")";
}
}

// 用已持久化的共享编号建立未加载实例。
bluestore::SharedBlob::SharedBlob(uint64_t i, bluestore::Collection *_coll)
  : collection(_coll), sbid_unloaded(i)
{
  // 编号零留给无共享记录的状态，不能用它查库。
  ceph_assert(sbid_unloaded > 0);
}

// 销毁时只释放联合体中实际存在的持久记录。
bluestore::SharedBlob::~SharedBlob()
{
  // 未加载时同一存储位置保存编号，不能按指针删除。
  if (loaded && persistent) {
    delete persistent; 
  }
}

// 最后一个持有者在删除实例前复核集合归属和索引中的引用状态。
void bluestore::SharedBlob::put()
{
  // 仍有内存引用时保留共享实例及其索引。
  if (--nref == 0) {
    dout(20) << __func__ << " " << this
	     << " removing self from set " << get_parent()
	     << dendl;
  again:
    // 临时持有当前集合，保证等待缓存锁期间集合仍然存在。
    auto coll_snap = collection;
    // 无集合就没有需要清理的共享索引。
    if (coll_snap) {
      // 先持数据分片锁阻止迁移，再由 remove 获取共享表锁。
      std::lock_guard l(coll_snap->cache->lock);
      // 如果等锁时已迁到其他集合，释放旧锁并重新抓取归属。
      if (coll_snap != collection) {
	// 离开当前作用域会释放旧集合的缓存锁，再按新归属重试。
	goto again;
      }
      // 在共享表锁内重新检查零引用，只摘除仍指向自己的表项。
      if (!coll_snap->shared_blob_set.remove(this, true)) {
	// race with lookup
	// 并发查找已经取得引用时放弃删除，交给后续最后一次释放。
	return;
      }
    }
    // 不再需要保留实例时才销毁其持久引用表。
    delete this;
  }
}

// 为一个新增共享持有者登记设备上的物理字节范围。
void bluestore::SharedBlob::get_ref(uint64_t offset, uint32_t length)
{
  // 调用者须已装入或创建持久引用表。
  ceph_assert(persistent);
  // 使用设备偏移而非对象逻辑偏移累计共享次数。
  persistent->ref_map.get(offset, length);
}

// 扣减指定设备区间的共享引用，并收集最后一份引用消失的部分。
void bluestore::SharedBlob::put_ref(uint64_t offset, uint32_t length,
				    PExtentVector *r,
				    bool *unshare)
{
  // 回收前必须已取得共享记录的持久状态。
  ceph_assert(persistent);
  // 将可回收的物理段交给调用者，不在这里直接归还分配器。
  persistent->ref_map.put(offset, length, r,
    // 仅在调用者需要且尚未得到肯定提示时继续检测能否解除共享。
    unshare && !*unshare ? unshare : nullptr);
}
