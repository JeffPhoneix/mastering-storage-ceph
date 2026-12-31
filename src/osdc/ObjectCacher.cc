// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <limits.h>

#include "msg/Messenger.h"
#include "ObjectCacher.h"
#include "WritebackHandler.h"
#include "common/errno.h"
#include "common/perf_counters.h"

#include "include/ceph_assert.h"

#include <unordered_map>

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#define MAX_FLUSH_UNDER_LOCK 20  ///< max bh's we start writeback on
#define BUFFER_MEMORY_WEIGHT CEPH_PAGE_SHIFT  // memory usage of BufferHead, count in (1<<n)
				 /// while holding the lock

using std::chrono::seconds;
using std::list;
using std::map;
using std::make_pair;
using std::pair;
using std::set;
using std::string;
using std::vector;

using ceph::bufferlist;

using namespace std::literals;

/*** ObjectCacher::BufferHead ***/


/*** ObjectCacher::Object ***/

#define dout_subsys ceph_subsys_objectcacher
#undef dout_prefix
#define dout_prefix *_dout << "objectcacher.object(" << oid << ") "



// 一次后端读保留原始范围，完成时再查找可能已被拆分的缓存块。
class ObjectCacher::C_ReadFinish : public Context {
  // 关闭缓存前须等所有此类回调结束。
  ObjectCacher *oc;
  // 池号选择对象索引的外层槽位。
  int64_t poolid;
  // 保留对象名和快照号，避免依赖旧对象指针。
  sobject_t oid;
  // 回填切片以原请求的对象内起点为基准。
  loff_t start;
  // 请求字节数决定短读补零的边界。
  uint64_t length;
  // 在对象的在途读链上登记本次请求。
  xlist<C_ReadFinish*>::item set_item;
  // 失效操作可在返回前撤销对不存在结果的信任。
  bool trust_enoent;
  // 只有仍属于此读序号的块才能接收数据。
  ceph_tid_t tid;
  // 跟踪上下文随回调存活到读结束。
  ZTracer::Trace trace;

public:
  // 后端先把结果写到回调自有的列表中。
  bufferlist bl;
  // 创建时复制定位信息，缓存对象可先于回调消失。
  C_ReadFinish(ObjectCacher *c, Object *ob, ceph_tid_t t, loff_t s,
	       uint64_t l, const ZTracer::Trace &trace) :
    oc(c), poolid(ob->oloc.pool), oid(ob->get_soid()), start(s), length(l),
    set_item(this), trust_enoent(true),
    tid(t), trace(trace) {
    // 让 clear_nonexistence 能找到已经发出的读。
    ob->reads.push_back(&set_item);
  }

  // CephFS 的完成任务经 Finisher 取得客户端锁后进入这里。
  void finish(int r) override {
    // 先按当前映射回填并唤醒读者，期间对象可能被释放。
    oc->bh_read_finish(poolid, oid, tid, start, length, bl, r, trust_enoent);
    trace.event("finish");

    // object destructor clears the list
    // 对象析构会清空读链，仅在节点仍挂接时自行摘除。
    if (set_item.is_on_list())
      set_item.remove_myself();
  }

  // 只改变本请求对 ENOENT 的解释，不取消底层读。
  void distrust_enoent() {
    trust_enoent = false;
  }
};

// 用一次唤醒重新检查整笔读，其他条带可能尚未就绪。
class ObjectCacher::C_RetryRead : public Context {
  // 重入原缓存以使用最新的区间映射。
  ObjectCacher *oc;
  // 跨重试沿用同一份读描述符。
  OSDRead *rd;
  // 原集合提供截断序号和缺失处理策略。
  ObjectSet *oset;
  // 保存最终调用者，重新排队时继续转交。
  Context *onfinish;
  // 让多次重查沿用同一条读跟踪记录。
  ZTracer::Trace trace;
  // 按值保存已有空洞，后续追加发生在副本中。
  std::vector<ObjHole> holes;
public:
  // 等待点只保存重查所需的请求信息，不持有块指针。
  C_RetryRead(ObjectCacher *_oc, OSDRead *r, ObjectSet *os, Context *c,
	      const ZTracer::Trace &trace,
              std::vector<ObjHole> h)
    : oc(_oc), rd(r), oset(os), onfinish(c), trace(trace), holes(h) {
  }
  // 收到负值时直接转报失败，例如等待写提交的读不会在提交失败后重查。
  void finish(int r) override {
    if (r >= 0) {
      // 内部重试要消费已记录的读错误，避免在同一请求内不断重发。
      r = oc->_readx(rd, oset, onfinish, false, &trace, &holes);
    }

    // 重查返回零时下一等待点已接手，complete 随后只销毁当前重试回调。
    if (r == 0) {
      // read is still in-progress
      return;
    }

    trace.event("finish");
    // 有最终接收者才交回字节数或负错误码。
    if (onfinish) {
      onfinish->complete(r);
    }
  }
};

// 按对象内字节位置切成两块，原指针继续代表左段。
ObjectCacher::BufferHead *ObjectCacher::Object::split(BufferHead *left,
						      loff_t off)
{
  // 在共享锁内同步迁移索引和等待者，防止完成回调看到半成品。
  ceph_assert(ceph_mutex_is_locked(oc->lock));
  ldout(oc->cct, 20) << "split " << *left << " at " << off << dendl;

  // split off right
  // 单独分配右块，左块的起点及映射键保持不变。
  ObjectCacher::BufferHead *right = new BufferHead(this);

  //inherit and if later access, this auto clean.
  // 两侧继承原访问给出的淘汰提示。
  right->set_dontneed(left->get_dontneed());
  right->set_nocache(left->get_nocache());

  // 两段仍可能由同一个旧请求完成，因此保留读写编号。
  right->last_write_tid = left->last_write_tid;
  right->last_read_tid = left->last_read_tid;
  // 右块尚未入表，直接复制状态并取得所需的在途引用。
  right->set_state(left->get_state());
  // 右段继承读错误、快照和日志号，后台判断脏龄用的 last_write 未随之复制。
  right->set_error(left->error);
  right->snapc = left->snapc;
  right->set_journal_tid(left->journal_tid);

  // 分界字节归右段，两段长度之和保持原值。
  loff_t newleftlen = off - left->start();
  right->set_start(off);
  right->set_length(left->length() - newleftlen);

  // shorten left
  // 先按整块扣账，再按缩短后的左段补回。
  oc->bh_stat_sub(left);
  left->set_length(newleftlen);
  oc->bh_stat_add(left);

  // add right
  // 右段通过正常入表流程补齐剩余字节及索引。
  oc->bh_add(this, right);

  // split buffers too
  bufferlist bl;
  // 先移走原列表，避免给左段赋值时丢失右段的来源。
  bl = std::move(left->bl);
  // 逻辑零块或尚未读入的块可能根本没有数据可切。
  if (bl.length()) {
    ceph_assert(bl.length() == (left->length() + right->length()));
    // 两个切片的偏移都相对于原列表起点。
    right->bl.substr_of(bl, left->length(), right->length());
    left->bl.substr_of(bl, 0, left->length());
  }

  // move read waiters
  // 按等待字节的位置划分回调，不能在两边各唤醒一次。
  if (!left->waitfor_read.empty()) {
    auto start_remove = left->waitfor_read.begin();
    // 跳过仍落在左段的等待点。
    while (start_remove != left->waitfor_read.end() &&
	   start_remove->first < right->start())
      ++start_remove;
    // 从分界处开始将每个偏移的整组回调转给右段。
    for (auto p = start_remove; p != left->waitfor_read.end(); ++p) {
      ldout(oc->cct, 20) << "split  moving waiters at byte " << p->first
			 << " to right bh" << dendl;
      right->waitfor_read[p->first].swap( p->second );
      ceph_assert(p->second.empty());
    }
    // 最后删除左表中已搬空的条目。
    left->waitfor_read.erase(start_remove, left->waitfor_read.end());
  }

  ldout(oc->cct, 20) << "split    left is " << *left << dendl;
  ldout(oc->cct, 20) << "split   right is " << *right << dendl;
  // 调用方可只覆盖或丢弃返回的右段。
  return right;
}


// 向左拼接两个区间并接管右块资源，返回后右指针失效。
void ObjectCacher::Object::merge_left(BufferHead *left, BufferHead *right)
{
  // 合并期间保持区间查找与回调遍历互斥。
  ceph_assert(ceph_mutex_is_locked(oc->lock));

  ldout(oc->cct, 10) << "merge_left " << *left << " + " << *right << dendl;
  // 左段未绑定日志时由它接管右段编号。
  if (left->get_journal_tid() == 0) {
    left->set_journal_tid(right->get_journal_tid());
  }
  // 右块摘除前必须解除日志关联。
  right->set_journal_tid(0);

  // 先移除右段，再按合并后的长度重算左段账目。
  oc->bh_remove(this, right);
  oc->bh_stat_sub(left);
  left->set_length(left->length() + right->length());
  oc->bh_stat_add(left);

  // data
  // 按对象字节顺序接到左段数据之后。
  left->bl.claim_append(right->bl);

  // version
  // note: this is sorta busted, but should only be used for dirty buffers
  // 保留较新的写编号和时间，避免按旧时间提前回写。
  left->last_write_tid =  std::max( left->last_write_tid, right->last_write_tid );
  left->last_write = std::max( left->last_write, right->last_write );

  // 仅两侧都允许降级时才保留相应淘汰提示。
  left->set_dontneed(right->get_dontneed() ? left->get_dontneed() : false);
  left->set_nocache(right->get_nocache() ? left->get_nocache() : false);

  // waiters
  // 等待键为对象绝对偏移，合并后无需平移。
  for (auto p = right->waitfor_read.begin();
       p != right->waitfor_read.end();
       ++p)
    left->waitfor_read[p->first].splice(left->waitfor_read[p->first].begin(),
					p->second );

  // hose right
  // 数据和回调均转交完毕才销毁右块。
  delete right;

  ldout(oc->cct, 10) << "merge_left result " << *left << dendl;
}

// 判断相邻块能否在后续读写和提交时作为一块处理。
bool ObjectCacher::Object::can_merge_bh(BufferHead *left, BufferHead *right)
{
  // 有间隙、状态不同或日志归属不同都不能直接合并。
  if (left->end() != right->start() ||
      left->get_state() != right->get_state() ||
      !left->can_merge_journal(right))
    return false;
  // 两笔在途写可能分别成功或失败，须保留各自的提交边界。
  if (left->is_tx() && left->last_write_tid != right->last_write_tid)
    return false;
  return true;
}

// 在当前块两侧各尝试一次合并，再检查数据碎片。
void ObjectCacher::Object::try_merge_bh(BufferHead *bh)
{
  ceph_assert(ceph_mutex_is_locked(oc->lock));
  ldout(oc->cct, 10) << "try_merge_bh " << *bh << dendl;

  // do not merge rx buffers; last_read_tid may not match
  // 在途读须保留原回填范围，不能和另一次读拼接。
  if (bh->is_rx())
    return;

  // to the left?
  // 从当前映射键定位邻居，调用方必须已将块入表。
  auto p = data.find(bh->start());
  ceph_assert(p->second == bh);
  // 存在前驱时先尝试向左合并。
  if (p != data.begin()) {
    --p;
    if (can_merge_bh(p->second, bh)) {
      // 合并会删除原块，后续检查必须改用幸存的前驱。
      merge_left(p->second, bh);
      bh = p->second;
    } else {
      // 未合并时把迭代器恢复到原块。
      ++p;
    }
  }
  // to the right?
  ceph_assert(p->second == bh);
  ++p;
  // 再用当前幸存块检查紧邻的右段。
  if (p != data.end() && can_merge_bh(bh, p->second))
    merge_left(bh, p->second);

  // 只对最后保留下来的列表评估重建成本。
  maybe_rebuild_buffer(bh);
}

// 只在多段列表浪费较多底层空间时重新打包。
void ObjectCacher::Object::maybe_rebuild_buffer(BufferHead *bh)
{
  auto& bl = bh->bl;
  // 单段列表跳过碎片检查。
  if (bl.get_num_buffers() <= 1)
    return;

  auto wasted = bl.get_wasted_space();
  // 浪费量须同时超过有效长度的一半和一个页大小才值得复制。
  if (wasted * 2 > bl.length() &&
      wasted > (1U << BUFFER_MEMORY_WEIGHT))
    bl.rebuild();
}

/*
 * count bytes we have cached in given range
 */
// 检查范围内是否处处有块映射，不检查块是否已可读。
bool ObjectCacher::Object::is_cached(loff_t cur, loff_t left) const
{
  ceph_assert(ceph_mutex_is_locked(oc->lock));
  // 起点可能位于一个更早开始的块中。
  auto p = data_lower_bound(cur);
  // 每轮消费当前块能连续覆盖的请求字节。
  while (left > 0) {
    // 区间表先耗尽说明尾部没有覆盖。
    if (p == data.end())
      return false;

    if (p->first <= cur) {
      // have part of it
      // 末块可能越过请求右界，只扣剩余字节。
      loff_t lenfromcur = std::min(p->second->end() - cur, left);
      cur += lenfromcur;
      left -= lenfromcur;
      ++p;
      continue;
    } else if (p->first > cur) {
      // gap
      // 下一块起点已越过游标，后面的块无法补上间隙。
      return false;
    } else
      ceph_abort();
  }

  return true;
}

/*
 * all cached data in this range[off, off+len]
 */
// 判断本次访问能否代表整个对象的缓存内容降级。
bool ObjectCacher::Object::include_all_cached_data(loff_t off, loff_t len)
{
  ceph_assert(ceph_mutex_is_locked(oc->lock));
  // 空表没有落在范围外的字节。
  if (data.empty())
      return true;
  auto first = data.begin();
  auto last = data.rbegin();
  // 区间有序且互不覆盖，只需核对首尾边界。
  if (first->second->start() >= off && last->second->end() <= (off + len))
    return true;
  else
    return false;
}

/*
 * map a range of bytes into buffer_heads.
 * - create missing buffer_heads as necessary.
 */
// 把一次对象读按可读性分类，并为所有空隙登记新块。
int ObjectCacher::Object::map_read(ObjectExtent &ex,
                                   map<loff_t, BufferHead*>& hits,
                                   map<loff_t, BufferHead*>& missing,
                                   map<loff_t, BufferHead*>& rx,
				   map<loff_t, BufferHead*>& errors)
{
  // 在锁内一次完成查找和占位，防止并发读重复建块。
  ceph_assert(ceph_mutex_is_locked(oc->lock));
  ldout(oc->cct, 10) << "map_read " << ex.oid << " "
                     << ex.offset << "~" << ex.length << dendl;

  // 游标使用对象坐标，剩余量按本次请求的字节数递减。
  loff_t cur = ex.offset;
  loff_t left = ex.length;

  // 先查可能跨过读起点的前驱块。
  auto p = data_lower_bound(ex.offset);
  // 每轮处理一个现有块或它之前的一段空隙。
  while (left > 0) {
    // at end?
    // 没有后继时剩余范围可用单个新块表示。
    if (p == data.end()) {
      // rest is a miss.
      BufferHead *n = new BufferHead(this);
      n->set_start(cur);
      n->set_length(left);
      // 先以缺失状态登记，再根据对象完整性决定是否补零。
      oc->bh_add(this, n);
      // 已知完整的对象没有其他未缓存数据，空隙直接可读。
      if (complete) {
        oc->mark_zero(n);
        hits[cur] = n;
        ldout(oc->cct, 20) << "map_read miss+complete+zero " << left << " left, " << *n << dendl;
      } else {
        // 其余缺口交给上层按读入预算发起请求。
        missing[cur] = n;
        ldout(oc->cct, 20) << "map_read miss " << left << " left, " << *n << dendl;
      }
      cur += left;
      ceph_assert(cur == (loff_t)ex.offset + (loff_t)ex.length);
      break;  // no more.
    }

    // 当前块可能从本次读取位置之前开始。
    if (p->first <= cur) {
      // have it (or part of it)
      BufferHead *e = p->second;

      // 脏块和在写块已有本地最新内容，和干净块一样可读。
      if (e->is_clean() ||
          e->is_dirty() ||
          e->is_tx() ||
          e->is_zero()) {
        hits[cur] = e;     // readable!
        ldout(oc->cct, 20) << "map_read hit " << *e << dendl;
      } else if (e->is_rx()) {
        // 在读块只需等待现有请求，无需重复下发。
        rx[cur] = e;       // missing, not readable.
        ldout(oc->cct, 20) << "map_read rx " << *e << dendl;
      } else if (e->is_error()) {
        // 错误块单列，由调用方决定重读还是返回失败。
        errors[cur] = e;
        ldout(oc->cct, 20) << "map_read error " << *e << dendl;
      } else {
        // 正常映射不应遇到上轮遗留的缺失占位。
        ceph_abort();
      }

      // 只消费与本次范围相交的部分，下一轮再检查后继。
      loff_t lenfromcur = std::min(e->end() - cur, left);
      cur += lenfromcur;
      left -= lenfromcur;
      ++p;
      continue;  // more?

    } else if (p->first > cur) {
      // gap.. miss
      // 中间缺口止于下一块起点或请求末尾，取较早者。
      loff_t next = p->first;
      BufferHead *n = new BufferHead(this);
      loff_t len = std::min(next - cur, left);
      n->set_start(cur);
      n->set_length(len);
      // 按缺口实际长度入表，不能覆盖后继。
      oc->bh_add(this,n);
      // 完整对象的内部空洞也可直接作为零块命中。
      if (complete) {
        oc->mark_zero(n);
        hits[cur] = n;
        ldout(oc->cct, 20) << "map_read gap+complete+zero " << *n << dendl;
      } else {
        // 无法推断内容时保留缺失分类。
        missing[cur] = n;
        ldout(oc->cct, 20) << "map_read gap " << *n << dendl;
      }
      // 只前移读游标，下一轮仍要处理同一后继。
      cur += std::min(left, n->length());
      left -= std::min(left, n->length());
      continue;    // more?
    } else {
      ceph_abort();
    }
  }
  return 0;
}

void ObjectCacher::Object::audit_buffers()
{
  loff_t offset = 0;
  for (auto it = data.begin(); it != data.end(); ++it) {
    if (it->first != it->second->start()) {
      lderr(oc->cct) << "AUDIT FAILURE: map position " << it->first
		     << " does not match bh start position: "
		     << *it->second << dendl;
      ceph_assert(it->first == it->second->start());
    }
    if (it->first < offset) {
      lderr(oc->cct) << "AUDIT FAILURE: " << it->first << " " << *it->second
		     << " overlaps with previous bh " << *((--it)->second)
		     << dendl;
      ceph_assert(it->first >= offset);
    }
    BufferHead *bh = it->second;
    for (auto w_it = bh->waitfor_read.begin();
	 w_it != bh->waitfor_read.end(); ++w_it) {
      if (w_it->first < bh->start() ||
	    w_it->first >= bh->start() + bh->length()) {
	lderr(oc->cct) << "AUDIT FAILURE: waiter at " << w_it->first
		       << " is not within bh " << *bh << dendl;
	ceph_assert(w_it->first >= bh->start());
	ceph_assert(w_it->first < bh->start() + bh->length());
      }
    }
    offset = it->first + it->second->length();
  }
}

/*
 * map a range of extents on an object's buffer cache.
 * - combine any bh's we're writing into one
 * - break up bufferheads that don't fall completely within the range
 * //no! - return a bh that includes the write.  may also include
 * other dirty data to left and/or right.
 */
// 将写入范围整理成一个可替换数据的块，保留两端未覆盖的部分。
ObjectCacher::BufferHead *ObjectCacher::Object::map_write(ObjectExtent &ex,
							  ceph_tid_t tid)
{
  // 持锁跨越拆分与拼接，防止回调在写数据装入前改变目标块。
  ceph_assert(ceph_mutex_is_locked(oc->lock));
  // 首段确定最终幸存块，后续区间向它合并。
  BufferHead *final = 0;

  ldout(oc->cct, 10) << "map_write oex " << ex.oid
      	       << " " << ex.offset << "~" << ex.length << dendl;

  loff_t cur = ex.offset;
  loff_t left = ex.length;

  // 从写起点或跨过起点的旧块开始定位。
  auto p = data_lower_bound(ex.offset);
  // 每轮把剩余写入的一段并入目标并推进对象游标。
  while (left > 0) {
    loff_t max = left;

    // at end ?
    // 无后继时，写入余量全部处在缓存空白中。
    if (p == data.end()) {
      // 尚无目标则新建，并登记本次日志事务。
      if (final == NULL) {
        final = new BufferHead(this);
        replace_journal_tid(final, tid);
        final->set_start( cur );
        final->set_length( max );
        // 边界填好后才可把新块加入对象表。
        oc->bh_add(this, final);
        ldout(oc->cct, 10) << "map_write adding trailing bh " << *final << dendl;
      } else {
        // 已有前缀时直接扩长，先移除旧长度的统计。
        oc->bh_stat_sub(final);
        final->set_length(final->length() + max);
        oc->bh_stat_add(final);
      }
      left -= max;
      cur += max;
      continue;
    }

    ldout(oc->cct, 10) << "cur is " << cur << ", p is " << *p->second << dendl;
    //oc->verify_stats();

    // 找到覆盖当前写位置的旧块。
    if (p->first <= cur) {
      BufferHead *bh = p->second;
      ldout(oc->cct, 10) << "map_write bh " << *bh << " intersected" << dendl;

      // 写起点落在旧块内部时，左侧原数据必须保留。
      if (p->first < cur) {
        ceph_assert(final == 0);
        // 写至旧块末尾或更远时只需切开起点。
        if (cur + max >= bh->end()) {
          // we want right bit (one splice)
          final = split(bh, cur);   // just split it, take right half.
          // 保留的前缀可能仍引用较大的底层缓冲区。
          maybe_rebuild_buffer(bh);
          // 仅对将被覆盖的右半段替换日志关联。
          replace_journal_tid(final, tid);
          ++p;
          ceph_assert(p->second == final);
        } else {
          // we want middle bit (two splices)
          // 写完全落在旧块中间，先分出前缀再切出后缀。
          final = split(bh, cur);
          maybe_rebuild_buffer(bh);
          ++p;
          ceph_assert(p->second == final);
          // 第二刀留下写入右界之外的原数据。
          auto right = split(final, cur+max);
          maybe_rebuild_buffer(right);
          // 两端仍归原事务，中间段转给新写。
          replace_journal_tid(final, tid);
        }
      } else {
        ceph_assert(p->first == cur);
        // 起点对齐且能覆盖整块时无需再切。
        if (bh->length() <= max) {
          // whole bufferhead, piece of cake.
        } else {
          // we want left bit (one splice)
          // 写在块内结束，保留右侧不参与改写的部分。
          auto right = split(bh, cur + max);        // just split
          maybe_rebuild_buffer(right);
        }
        // 已有目标时把两段统一转为待写状态再拼接。
        if (final) {
          oc->mark_dirty(bh);
          oc->mark_dirty(final);
          // 回退到幸存块，避免继续使用即将删除的迭代器。
          --p;  // move iterator back to final
          ceph_assert(p->second == final);
          // 在右段消失前通知其旧日志事务被覆盖。
          replace_journal_tid(bh, tid);
          // 合并后的数据稍后由 writex 整体装入。
          merge_left(final, bh);
        } else {
          // 首个对齐块直接作为最终目标。
          final = bh;
          replace_journal_tid(final, tid);
        }
      }

      // keep going.
      // 只扣本轮新覆盖的长度，不能重复计算已有前缀。
      loff_t lenfromcur = final->end() - cur;
      cur += lenfromcur;
      left -= lenfromcur;
      ++p;
      continue;
    } else {
      // gap!
      // 游标位于间隙中，最多扩展到下一块起点。
      loff_t next = p->first;
      loff_t glen = std::min(next - cur, max);
      ldout(oc->cct, 10) << "map_write gap " << cur << "~" << glen << dendl;
      if (final) {
        // 已有目标就把空隙计入其长度，后续再补数据。
        oc->bh_stat_sub(final);
        final->set_length(final->length() + glen);
        oc->bh_stat_add(final);
      } else {
        // 写从间隙开始时先建立前缀占位。
        final = new BufferHead(this);
	replace_journal_tid(final, tid);
        final->set_start( cur );
        final->set_length( glen );
        // 新块以当前游标为键加入索引。
        oc->bh_add(this, final);
      }

      // 保持后继迭代器不变，下一轮处理相邻旧块。
      cur += glen;
      left -= glen;
      continue;    // more?
    }
  }

  // set version
  // 非空写必须得到一个绑定本次日志编号的目标块。
  ceph_assert(final);
  ceph_assert(final->get_journal_tid() == tid);
  ldout(oc->cct, 10) << "map_write final is " << *final << dendl;

  return final;
}

// 将覆盖范围及新旧日志号一并交给后端处理。
void ObjectCacher::Object::replace_journal_tid(BufferHead *bh,
					       ceph_tid_t tid) {
  ceph_tid_t bh_tid = bh->get_journal_tid();

  // 除了解除关联的零值，日志号不应倒退。
  ceph_assert(tid == 0 || bh_tid <= tid);
  // 无旧日志或仍属同一事务时无需通知。
  if (bh_tid != 0 && bh_tid != tid) {
    // inform journal that it should not expect a writeback from this extent
    // 在改写编号前告知后端原事务失去的具体字节范围。
    oc->writeback_handler.overwrite_extent(get_oid(), bh->start(),
					   bh->length(), bh_tid, tid);
  }
  // 后续提交或再次覆盖都以新编号为准。
  bh->set_journal_tid(tid);
}

// 从末端向前移除截断点以后的缓存，不在此下发截断操作。
void ObjectCacher::Object::truncate(loff_t s)
{
  ceph_assert(ceph_mutex_is_locked(oc->lock));
  ldout(oc->cct, 10) << "truncate " << *this << " to " << s << dendl;

  std::list<Context*> waiting_for_read;
  // 每次重新取尾块，上一轮可能刚把它拆成两段。
  while (!data.empty()) {
    BufferHead *bh = data.rbegin()->second;
    // 最后一个块也未越界时，前面所有块都可保留。
    if (bh->end() <= s)
      break;

    // split bh at truncation point?
    // 只有尾部越界时先切开，下一轮删除右段。
    if (bh->start() < s) {
      split(bh, s);
      maybe_rebuild_buffer(bh);
      continue;
    }

    // remove bh entirely
    ceph_assert(bh->start() >= s);
    // 回收前集中取走各偏移等待者，等映射稳定后重查。
    for ([[maybe_unused]] auto& [off, ctxs] : bh->waitfor_read) {
      waiting_for_read.splice(waiting_for_read.end(), ctxs);
    }
    bh->waitfor_read.clear();
    // 通知旧日志事务此范围已被丢弃。
    replace_journal_tid(bh, 0);
    // 先从对象和全局索引摘除，再释放内存。
    oc->bh_remove(this, bh);
    delete bh;
  }
  if (!waiting_for_read.empty()) {
    ldout(oc->cct, 10) <<  "restarting reads post-truncate" << dendl;
  }
  // 以零唤醒重试，具体读取结果由新的映射决定。
  finish_contexts(oc->cct, waiting_for_read, 0);
}

// 按对象范围失效缓存，可为已经发出的写保留等待点。
void ObjectCacher::Object::discard(loff_t off, loff_t len,
                                   C_GatherBuilder* commit_gather)
{
  ceph_assert(ceph_mutex_is_locked(oc->lock));
  ldout(oc->cct, 10) << "discard " << *this << " " << off << "~" << len
		     << dendl;

  // 丢弃后不能再沿用对象不存在的结论。
  if (!exists) {
    ldout(oc->cct, 10) << " setting exists on " << *this << dendl;
    exists = true;
  }
  // 失效区间下次可能需要重新读取，不能按完整对象补零。
  if (complete) {
    ldout(oc->cct, 10) << " clearing complete on " << *this << dendl;
    complete = false;
  }

  std::list<Context*> waiting_for_read;
  // 从第一个可能重叠的块开始向右扫描。
  auto p = data_lower_bound(off);
  while (p != data.end()) {
    BufferHead *bh = p->second;
    // 起点等于失效右界的块不受影响。
    if (bh->start() >= off + len)
      break;

    // split bh at truncation point?
    // 切下并保留左侧，下一轮从分界处继续。
    if (bh->start() < off) {
      split(bh, off);
      maybe_rebuild_buffer(bh);
      ++p;
      continue;
    }

    ceph_assert(bh->start() >= off);
    // 跨越右界时分离出仍然有效的后缀。
    if (bh->end() > off + len) {
      auto right = split(bh, off + len);
      maybe_rebuild_buffer(right);
    }

    // 先保存后继位置，当前块可能被删除。
    ++p;
    ldout(oc->cct, 10) << "discard " << *this << " bh " << *bh << dendl;
    // 即使要等待在途写，缓存也不再关联旧日志。
    replace_journal_tid(bh, 0);

    // 需要等待时把子回调挂到原写编号，块本身仍可移除。
    if (bh->is_tx() && commit_gather != nullptr) {
      // wait for the writeback to commit
      waitfor_commit[bh->last_write_tid].emplace_back(commit_gather->new_sub());
    } else if (bh->is_rx()) {
      // cannot remove bh with in-flight read, but we can ensure the
      // read won't overwrite the discard
      // 在读块保留等待者，换读序号并改为零块以拒绝旧数据回填。
      bh->last_read_tid = ++oc->last_read_tid;
      bh->bl.clear();
      // 标记此次不要求保留该区间。
      bh->set_nocache(true);
      oc->mark_zero(bh);
      // we should mark all Rx bh to zero
      continue;
    } else {
      // 其他块的读者移至局部队列，避免释放时遗失。
      for ([[maybe_unused]] auto& [off, ctxs] : bh->waitfor_read) {
        waiting_for_read.splice(waiting_for_read.end(), ctxs);
      }
      bh->waitfor_read.clear();
    }

    // 删除已隔离的失效部分，保留范围外的两端。
    oc->bh_remove(this, bh);
    delete bh;
  }
  if (!waiting_for_read.empty()) {
    ldout(oc->cct, 10) <<  "restarting reads post-discard" << dendl;
  }
  // 区间表更新完毕后再允许等待者重新映射。
  finish_contexts(oc->cct, waiting_for_read, 0); /* restart reads */
}



/*** ObjectCacher ***/

#undef dout_prefix
#define dout_prefix *_dout << "objectcacher "


// 绑定上层共享锁和读写后端，后台回写线程由 start 另行启动。
ObjectCacher::ObjectCacher(CephContext *cct_, string name,
			   WritebackHandler& wb, ceph::mutex& l,
			   flush_set_callback_t flush_callback,
			   void *flush_callback_arg, uint64_t max_bytes,
			   uint64_t max_objects, uint64_t max_dirty,
			   uint64_t target_dirty, double max_dirty_age,
			   bool block_writes_upfront)
  : perfcounter(NULL),
    cct(cct_), writeback_handler(wb), name(name), lock(l),
    max_dirty(max_dirty), target_dirty(target_dirty),
    max_size(max_bytes), max_objects(max_objects),
    max_dirty_age(ceph::make_timespan(max_dirty_age)),
    cfg_block_writes_upfront(block_writes_upfront),
    trace_endpoint("ObjectCacher"),
    flush_set_callback(flush_callback),
    flush_set_callback_arg(flush_callback_arg),
    last_read_tid(0), flusher_stop(false), flusher_thread(this),finisher(cct),
    stat_clean(0), stat_zero(0), stat_dirty(0), stat_rx(0), stat_tx(0),
    stat_missing(0), stat_error(0), stat_dirty_waiting(0),
    stat_nr_dirty_waiters(0), reads_outstanding(0)
{
  perf_start();
  // 先启用可代替前台等待写预算的任务队列。
  finisher.start();
  // CephFS 启用分散写，即使只选中一块也走向量接口，librbd 沿用默认的单块写。
  scattered_write = writeback_handler.can_scattered_write();
}

// 析构时只收尾内部资源，调用方应已完成缓存清理。
ObjectCacher::~ObjectCacher()
{
  // 停止异步写等待任务的执行线程。
  finisher.stop();
  perf_stop();
  // we should be empty.
  // 逐池确认对象已关闭，并检查块队列和未完成写索引都已清空。
  for (auto i = objects.begin(); i != objects.end(); ++i)
    ceph_assert(i->empty());
  ceph_assert(bh_lru_rest.lru_get_size() == 0);
  ceph_assert(bh_lru_dirty.lru_get_size() == 0);
  ceph_assert(ob_lru.lru_get_size() == 0);
  ceph_assert(dirty_or_tx_bh.empty());
}

void ObjectCacher::perf_start()
{
  string n = "objectcacher-" + name;
  PerfCountersBuilder plb(cct, n, l_objectcacher_first, l_objectcacher_last);

  plb.add_u64_counter(l_objectcacher_cache_ops_hit,
		      "cache_ops_hit", "Hit operations");
  plb.add_u64_counter(l_objectcacher_cache_ops_miss,
		      "cache_ops_miss", "Miss operations");
  plb.add_u64_counter(l_objectcacher_cache_bytes_hit,
		      "cache_bytes_hit", "Hit data", NULL, 0, unit_t(UNIT_BYTES));
  plb.add_u64_counter(l_objectcacher_cache_bytes_miss,
		      "cache_bytes_miss", "Miss data", NULL, 0, unit_t(UNIT_BYTES));
  plb.add_u64_counter(l_objectcacher_data_read,
		      "data_read", "Read data");
  plb.add_u64_counter(l_objectcacher_data_written,
		      "data_written", "Data written to cache");
  plb.add_u64_counter(l_objectcacher_data_flushed,
		      "data_flushed", "Data flushed");
  plb.add_u64_counter(l_objectcacher_overwritten_in_flush,
		      "data_overwritten_while_flushing",
		      "Data overwritten while flushing");
  plb.add_u64_counter(l_objectcacher_write_ops_blocked, "write_ops_blocked",
		      "Write operations, delayed due to dirty limits");
  plb.add_u64_counter(l_objectcacher_write_bytes_blocked,
		      "write_bytes_blocked",
		      "Write data blocked on dirty limit", NULL, 0, unit_t(UNIT_BYTES));
  plb.add_time(l_objectcacher_write_time_blocked, "write_time_blocked",
	       "Time spent blocking a write due to dirty limits");

  perfcounter = plb.create_perf_counters();
  cct->get_perfcounters_collection()->add(perfcounter);
}

void ObjectCacher::perf_stop()
{
  ceph_assert(perfcounter);
  cct->get_perfcounters_collection()->remove(perfcounter);
  delete perfcounter;
}

/* private */
// 依池和对象版本查找缓存条目，复用时刷新本次截断信息。
ObjectCacher::Object *ObjectCacher::get_object(sobject_t oid,
					       uint64_t object_no,
					       ObjectSet *oset,
					       object_locator_t &l,
					       uint64_t truncate_size,
					       uint64_t truncate_seq)
{
  // XXX: Add handling of nspace in object_locator_t in cache
  // 查找、创建和入表共用一把锁，避免同一版本出现两个对象。
  ceph_assert(ceph_mutex_is_locked(lock));
  // have it?
  // 只有已分配的池槽位才能直接查表。
  if ((uint32_t)l.pool < objects.size()) {
    if (objects[l.pool].count(oid)) {
      Object *o = objects[l.pool][oid];
      // 同一对象可能经历新的文件截断，后续请求须带最新参数。
      o->object_no = object_no;
      o->truncate_size = truncate_size;
      o->truncate_seq = truncate_seq;
      return o;
    }
  } else {
    // 池号直接作为下标，需连同目标槽位一起分配。
    objects.resize(l.pool+1);
  }

  // create it.
  // 新对象在构造时加入所属集合。
  Object *o = new Object(this, oid, object_no, oset, l, truncate_size,
			 truncate_seq);
  // 同时登记版本索引和对象淘汰链。
  objects[l.pool][oid] = o;
  ob_lru.lru_insert_top(o);
  return o;
}

// 关闭没有区间和提交等待者的缓存对象。
void ObjectCacher::close_object(Object *ob)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 10) << "close_object " << *ob << dendl;
  // 活跃写引用也会阻止空对象被关闭。
  ceph_assert(ob->can_close());

  // ok!
  // 删除前解除淘汰链、池索引和集合三处引用。
  ob_lru.lru_remove(ob);
  objects[ob->oloc.pool].erase(ob->get_soid());
  ob->set_item.remove_myself();
  delete ob;
}

// 为单个缺失块下发读，并记录可以接受结果的读序号。
void ObjectCacher::bh_read(BufferHead *bh, int op_flags,
                           const ZTracer::Trace &parent_trace)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 7) << "bh_read on " << *bh << " outstanding reads "
		<< reads_outstanding << dendl;

  ZTracer::Trace trace;
  if (parent_trace.valid()) {
    trace.init("", &trace_endpoint, &parent_trace);
    trace.copy_name("bh_read " + bh->ob->get_oid().name);
    trace.event("start");
  }

  // 先固定在读块，后来的请求可直接等待它。
  mark_rx(bh);
  // 即使同一位置重新读取，也能区分两次回填。
  bh->last_read_tid = ++last_read_tid;

  // finisher
  // 回调保存原始边界，后续分裂不会改变后端返回的坐标。
  C_ReadFinish *onfinish = new C_ReadFinish(this, bh->ob, bh->last_read_tid,
					    bh->start(), bh->length(), trace);
  // go
  // CephFS 用零标志调用 read_trunc，librbd 则从 op_flags 拆出镜像读标志。
  // 后端把数据写入回调自有的 bl，回调完成前这块输出始终有效。
  writeback_handler.read(bh->ob->get_oid(), bh->ob->get_object_number(),
			 bh->ob->get_oloc(), bh->start(), bh->length(),
			 bh->ob->get_snap(), &onfinish->bl,
			 bh->ob->truncate_size, bh->ob->truncate_seq,
			 op_flags, trace, onfinish);

  // 共享锁阻止完成路径抢先扣账，计数持续到回调收尾。
  ++reads_outstanding;
}

// 在当前区间表中寻找原读仍负责的片段，再统一唤醒读者。
void ObjectCacher::bh_read_finish(int64_t poolid, sobject_t oid,
				  ceph_tid_t tid, loff_t start,
				  uint64_t length, bufferlist &bl, int r,
				  bool trust_enoent)
{
  // 与写覆盖、失效和重试共用锁，检查读序号后才能安装数据。
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 7) << "bh_read_finish "
		<< oid
		<< " tid " << tid
		<< " " << start << "~" << length
		<< " (bl is " << bl.length() << ")"
		<< " returned " << r
		<< " outstanding reads " << reads_outstanding
		<< dendl;

  // 成功短读在尾部补足逻辑长度，负错误交后续分支解释。
  if (r >= 0 && bl.length() < length) {
    ldout(cct, 7) << "bh_read_finish " << oid << " padding " << start << "~"
		  << length << " with " << length - bl.length() << " bytes of zeroes"
		  << dendl;
    bl.append_zero(length - bl.length());
  }

  // 先收集等待者，避免重入读操作时改变正在遍历的表。
  list<Context*> ls;
  int err = 0;

  // 对象可能已被关闭，此时只做请求级收尾。
  if (objects[poolid].count(oid) == 0) {
    ldout(cct, 7) << "bh_read_finish no object cache" << dendl;
  } else {
    Object *ob = objects[poolid][oid];

    // 先按对象处理 ENOENT，再逐块核对读序号，避免同一对象的后发读抢先返回缺失。
    if (r == -ENOENT && !ob->complete) {
      // wake up *all* rx waiters, or else we risk reordering
      // identical reads. e.g.
      //   read 1~1
      //   reply to unrelated 3~1 -> !exists
      //   read 1~1 -> immediate ENOENT
      //   reply to first 1~1 -> ooo ENOENT
      bool allzero = true;
      // 遍历整个对象，取走等待者并检查是否还含有本地数据。
      for (auto p = ob->data.begin(); p != ob->data.end(); ++p) {
	BufferHead *bh = p->second;
	for (auto p = bh->waitfor_read.begin();
	     p != bh->waitfor_read.end();
	     ++p)
	  // 将同一位置的等待者整组转出。
	  ls.splice(ls.end(), p->second);
	bh->waitfor_read.clear();
	// 只有零块与在读块可参与下面的整表清除。
	if (!bh->is_zero() && !bh->is_rx())
	  allzero = false;
      }

      // just pass through and retry all waiters if we don't trust
      // -ENOENT for this read
      // 已撤销信任的结果不能建立对象级缺失记录。
      if (trust_enoent) {
	ldout(cct, 7)
	  << "bh_read_finish ENOENT, marking complete and !exists on " << *ob
	  << dendl;
	// 完整且不存在表示其余空隙都可按零处理。
	ob->complete = true;
	ob->exists = false;

	/* If all the bhs are effectively zero, get rid of them.  All
	 * the waiters will be retried and get -ENOENT immediately, so
	 * it's safe to clean up the unneeded bh's now. Since we know
	 * it's safe to remove them now, do so, so they aren't hanging
	 *around waiting for more -ENOENTs from rados while the cache
	 * is being shut down.
	 *
	 * Only do this when all the bhs are rx or clean, to match the
	 * condition in _readx(). If there are any non-rx or non-clean
	 * bhs, _readx() will wait for the final result instead of
	 * returning -ENOENT immediately.
	 */
	// 全部为零或在读时已无其他缓存内容要保留。
	if (allzero) {
	  ldout(cct, 10)
	    << "bh_read_finish ENOENT and allzero, getting rid of "
	    << "bhs for " << *ob << dendl;
	  auto p = ob->data.begin();
	  // 等待者已经移出，可逐块移除并让其余后端读自行收尾。
	  while (p != ob->data.end()) {
	    BufferHead *bh = p->second;
	    // current iterator will be invalidated by bh_remove()
	    // 先推进迭代器再从映射中删除当前块。
	    ++p;
	    bh_remove(ob, bh);
	    delete bh;
	  }
	}
      }
    }

    // apply to bh's!
    // 以原读起点为游标，逐段重查拆分或覆盖后的区间。
    loff_t opos = start;
    while (true) {
      // 上一轮可能合并或删除了块，不能沿用原迭代器。
      auto p = ob->data_lower_bound(opos);
      // 后面再无映射时无需继续回填。
      if (p == ob->data.end())
	break;
      // 游标到达原请求右界即停止。
      if (opos >= start+(loff_t)length) {
	ldout(cct, 20) << "break due to opos " << opos << " >= start+length "
		       << start << "+" << length << "=" << start+(loff_t)length
		       << dendl;
	break;
      }

      BufferHead *bh = p->second;
      ldout(cct, 20) << "checking bh " << *bh << dendl;

      // finishers?
      // 先取走等待者，即使该块已被写覆盖也要给它们重查机会。
      for (auto it = bh->waitfor_read.begin();
	   it != bh->waitfor_read.end();
	   ++it)
	ls.splice(ls.end(), it->second);
      bh->waitfor_read.clear();

      // 跳过已被删除的空隙，下一轮重新核对请求右界。
      if (bh->start() > opos) {
	ldout(cct, 1) << "bh_read_finish skipping gap "
		      << opos << "~" << bh->start() - opos
		      << dendl;
	opos = bh->start();
	continue;
      }

      // 本地改写或失效已取代在读状态，不能覆盖现有内容。
      if (!bh->is_rx()) {
	ldout(cct, 10) << "bh_read_finish skipping non-rx " << *bh << dendl;
	opos = bh->end();
	continue;
      }

      // 同位置已发起更新的读时，旧响应无权写入。
      if (bh->last_read_tid != tid) {
	ldout(cct, 10) << "bh_read_finish bh->last_read_tid "
		       << bh->last_read_tid << " != tid " << tid
		       << ", skipping" << dendl;
	opos = bh->end();
	continue;
      }

      ceph_assert(opos >= bh->start());
      // 在读块只会拆分，匹配片段不能超出原始返回范围。
      ceph_assert(bh->start() == opos);   // we don't merge rx bh's... yet!
      ceph_assert(bh->length() <= start+(loff_t)length-opos);

      // 此处取的是回填前的错误，下面新收到的读错误由重试查表取得。
      if (bh->error < 0)
	err = bh->error;

      // 删除或合并可能使当前指针失效，先记住下一位置。
      opos = bh->end();

      // 对象缺失单独处理，不把它当作普通读错误缓存。
      if (r == -ENOENT) {
	// 只在可信时移除占位，不可信时保留在读块且此处不直接重发。
	if (trust_enoent) {
	  ldout(cct, 10) << "bh_read_finish removing " << *bh << dendl;
	  bh_remove(ob, bh);
	  delete bh;
	} else {
	  ldout(cct, 10) << "skipping unstrusted -ENOENT and will retry for "
			 << *bh << dendl;
	}
	continue;
      }

      // 普通失败保留负错误码，原请求重查时可以取回。
      if (r < 0) {
	bh->error = r;
	mark_error(bh);
      } else {
	// 按片段相对原始起点的偏移截取对应数据。
	bh->bl.substr_of(bl,
			 bh->start() - start,
			 bh->length());
	// 回填成功后解除在读固定并允许命中。
	mark_clean(bh);
      }

      ldout(cct, 10) << "bh_read_finish read " << *bh << dendl;

      // 状态稳定后再与兼容邻块合并。
      ob->try_merge_bh(bh);
    }
  }

  // called with lock held.
  ldout(cct, 20) << "finishing waiters " << ls << dendl;

  // 先唤醒依赖这些区间的请求，重查可能再发起读。
  finish_contexts(cct, ls, err);
  // 再让等待全局读预算的请求尝试下发。
  retry_waiting_reads();

  // 读者重试后才扣除本次在途计数，并唤醒停机等待者。
  --reads_outstanding;
  read_cond.notify_all();
}

// 在同一对象内向两侧挑选到龄脏块，范围之间允许有空隙。
void ObjectCacher::bh_write_adjacencies(BufferHead *bh, ceph::real_time cutoff,
					int64_t *max_amount, int *max_count)
{
  list<BufferHead*> blist;

  int count = 0;
  int64_t total_len = 0;
  // 以脏链选出的候选块为起点，改按对象内偏移查找。
  set<BufferHead*, BufferHead::ptr_lt>::iterator it = dirty_or_tx_bh.find(bh);
  ceph_assert(it != dirty_or_tx_bh.end());
  // 向高偏移扫描时包含候选块本身。
  for (set<BufferHead*, BufferHead::ptr_lt>::iterator p = it;
       p != dirty_or_tx_bh.end();
       ++p) {
    BufferHead *obh = *p;
    // 跨对象不能共用一次分散写。
    if (obh->ob != bh->ob)
      break;
    // 跳过已经下发的块和尚未到截止时间的块。
    if (obh->is_dirty() && obh->last_write <= cutoff) {
      blist.push_back(obh);
      ++count;
      total_len += obh->length();
      // 加入整块后才比较预算，实际数量可以超出目标。
      if ((max_count && count > *max_count) ||
	  (max_amount && total_len > *max_amount))
	break;
    }
  }

  // 从候选的前驱向低偏移补选，避免重复加入起点。
  while (it != dirty_or_tx_bh.begin()) {
    --it;
    BufferHead *obh = *it;
    // 遇到前一个对象就结束反向扫描。
    if (obh->ob != bh->ob)
      break;
    if (obh->is_dirty() && obh->last_write <= cutoff) {
      // 逆序查找时从头插入，保持写向量按偏移递增。
      blist.push_front(obh);
      ++count;
      total_len += obh->length();
      // 两个方向共用累计值，超出任一有效预算便停止本方向。
      if ((max_count && count > *max_count) ||
	  (max_amount && total_len > *max_amount))
	break;
    }
  }
  // 只扣减调用方提供的块数预算。
  if (max_count)
    *max_count -= count;
  // 字节预算按实际入选的完整区间扣减。
  if (max_amount)
    *max_amount -= total_len;

  // 选中的片段共享一个后端事务号。
  bh_write_scattered(blist);
}

// 写提交以原始范围重新查表，不依赖提交前的块指针。
class ObjectCacher::C_WriteCommit : public Context {
  // 通过原缓存完成记账并通知等待者。
  ObjectCacher *oc;
  // 以发起写时的池号查找对象。
  int64_t poolid;
  // 记录被写入的对象版本。
  sobject_t oid;
  // 每项为对象内起点与长度，提交时逐段核对。
  vector<pair<loff_t, uint64_t> > ranges;
  // 单块路径保留发起写时的跟踪信息。
  ZTracer::Trace trace;
public:
  // 后端返回后在共享锁内填入真实事务号。
  ceph_tid_t tid = 0;
  // 单块写也转换为范围列表，共用提交逻辑。
  C_WriteCommit(ObjectCacher *c, int64_t _poolid, sobject_t o, loff_t s,
		uint64_t l, const ZTracer::Trace &trace) :
    oc(c), poolid(_poolid), oid(o), trace(trace) {
      ranges.push_back(make_pair(s, l));
    }
  // 分散写直接接管已经收集好的范围列表。
  C_WriteCommit(ObjectCacher *c, int64_t _poolid, sobject_t o,
		vector<pair<loff_t, uint64_t> >& _ranges) :
    oc(c), poolid(_poolid), oid(o), tid(0) {
      ranges.swap(_ranges);
    }
  // 将整笔写的结果用于所有仍匹配的片段。
  void finish(int r) override {
    oc->bh_write_commit(poolid, oid, ranges, tid, r);
    trace.event("finish");
  }
};
// 将非空的同对象脏块列表打包为一次分散写。
void ObjectCacher::bh_write_scattered(list<BufferHead*>& blist)
{
  ceph_assert(ceph_mutex_is_locked(lock));

  Object *ob = blist.front()->ob;
  // 每笔写持有一次对象引用，即使所有块被丢弃也要等回调。
  ob->get();

  ceph::real_time last_write;
  SnapContext snapc;
  // 分开保存回调要用的范围和下发要用的数据。
  vector<pair<loff_t, uint64_t> > ranges;
  vector<pair<uint64_t, bufferlist> > io_vec;

  ranges.reserve(blist.size());
  io_vec.reserve(blist.size());

  uint64_t total_len = 0;
  // 逐块验证归属及实际长度，累加本批写入字节数。
  for (list<BufferHead*>::iterator p = blist.begin(); p != blist.end(); ++p) {
    BufferHead *bh = *p;
    ldout(cct, 7) << "bh_write_scattered " << *bh << dendl;
    ceph_assert(bh->ob == ob);
    ceph_assert(bh->bl.length() == bh->length());
    // 回调仅保留坐标，不必持有原缓存块。
    ranges.push_back(pair<loff_t, uint64_t>(bh->start(), bh->length()));

    int n = io_vec.size();
    io_vec.resize(n + 1);
    // 写向量为每段保留独立的起点和数据，间隙不补零。
    io_vec[n].first = bh->start();
    io_vec[n].second = bh->bl;

    total_len += bh->length();
    // 整批采用序号最大的快照上下文。
    if (bh->snapc.seq > snapc.seq)
      snapc = bh->snapc;
    // 取本批最新的写时间作为对象修改时间。
    if (bh->last_write > last_write)
      last_write = bh->last_write;
  }

  // 先把范围转交给回调，局部列表退出后仍可核对。
  C_WriteCommit *oncommit = new C_WriteCommit(this, ob->oloc.pool, ob->get_soid(), ranges);

  // CephFS 将向量中的多次写封装成一次 Objecter::mutate。
  ceph_tid_t tid = writeback_handler.write(ob->get_oid(), ob->get_oloc(),
					   io_vec, snapc, last_write,
					   ob->truncate_size, ob->truncate_seq,
					   oncommit);
  // 回调和对象等待队列都以同一返回编号为准。
  oncommit->tid = tid;
  ob->last_write_tid = tid;
  // 逐块标记同一事务并转入在写状态，尚不能视作干净。
  for (list<BufferHead*>::iterator p = blist.begin(); p != blist.end(); ++p) {
    BufferHead *bh = *p;
    bh->last_write_tid = tid;
    mark_tx(bh);
  }

  if (perfcounter)
    perfcounter->inc(l_objectcacher_data_flushed, total_len);
}

// 单独下发一块，提交回调负责释放对象引用。
void ObjectCacher::bh_write(BufferHead *bh, const ZTracer::Trace &parent_trace)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 7) << "bh_write " << *bh << dendl;

  // 防止写出期间区间被移除导致对象提前关闭。
  bh->ob->get();

  ZTracer::Trace trace;
  if (parent_trace.valid()) {
    trace.init("", &trace_endpoint, &parent_trace);
    trace.copy_name("bh_write " + bh->ob->get_oid().name);
    trace.event("start");
  }

  // finishers
  // 以提交时的对象坐标保留本次写的边界。
  C_WriteCommit *oncommit = new C_WriteCommit(this, bh->ob->oloc.pool,
					      bh->ob->get_soid(), bh->start(),
					      bh->length(), trace);
  // go
  // 单块后端逐笔接收日志号，librbd 按对象排队交还提交结果。
  ceph_tid_t tid = writeback_handler.write(bh->ob->get_oid(),
					   bh->ob->get_oloc(),
					   bh->start(), bh->length(),
					   bh->snapc, bh->bl, bh->last_write,
					   bh->ob->truncate_size,
					   bh->ob->truncate_seq,
					   bh->journal_tid, trace, oncommit);
  ldout(cct, 20) << " tid " << tid << " on " << bh->ob->get_oid() << dendl;

  // set bh last_write_tid
  // 锁内发布编号，分别供完成回调、对象刷新和块版本检查使用。
  oncommit->tid = tid;
  bh->ob->last_write_tid = tid;
  bh->last_write_tid = tid;

  if (perfcounter) {
    perfcounter->inc(l_objectcacher_data_flushed, bh->length());
  }

  // 下发只转入 TX，数据仍可供本地读命中。
  mark_tx(bh);
}

// 按原写事务更新仍匹配的块，并通知本次提交的等待者。
void ObjectCacher::bh_write_commit(int64_t poolid, sobject_t oid,
				   vector<pair<loff_t, uint64_t> >& ranges,
				   ceph_tid_t tid, int r)
{
  // 与新写和主动丢弃互斥，防止检查后把更新的数据误标干净。
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 7) << "bh_write_commit " << oid << " tid " << tid
		<< " ranges " << ranges << " returned " << r << dendl;

  // 索引已无该对象时不再更新缓存。
  if (objects[poolid].count(oid) == 0) {
    ldout(cct, 7) << "bh_write_commit no object cache" << dendl;
    return;
  }

  Object *ob = objects[poolid][oid];
  // 保存整组变更前的字节数，稍后判断是否刚好归零。
  int was_dirty_or_tx = ob->oset->dirty_or_tx;

  // 分散写的每个范围独立定位，不能连带更新中间的空隙。
  for (vector<pair<loff_t, uint64_t> >::iterator p = ranges.begin();
       p != ranges.end();
       ++p) {
    loff_t start = p->first;
    uint64_t length = p->second;
    // 此处先撤销对象不存在的结论，尚未判断提交是否成功。
    if (!ob->exists) {
      ldout(cct, 10) << "bh_write_commit marking exists on " << *ob << dendl;
      ob->exists = true;

      // 后端若可能写时复制，其他范围的内容也需重新确认。
      if (writeback_handler.may_copy_on_write(ob->get_oid(), start, length,
					      ob->get_snap())) {
	ldout(cct, 10) << "bh_write_commit may copy on write, clearing "
	  "complete on " << *ob << dendl;
	ob->complete = false;
      }
    }

    // 先收集成功块，扫描结束后再合并以免迭代器失效。
    vector<pair<loff_t, BufferHead*>> hit;
    // apply to bh's!
    // 从可能重叠的前驱开始检查当前仍在映射中的片段。
    for (map<loff_t, BufferHead*>::const_iterator p = ob->data_lower_bound(start);
	 p != ob->data.end();
	 ++p) {
      BufferHead *bh = p->second;

      // 起点到达提交右界即进入无关范围。
      if (bh->start() >= start+(loff_t)length)
	break;

      // make sure bh is tx
      // 已重新变脏或被替换的块不接受本次结果。
      if (!bh->is_tx()) {
	ldout(cct, 10) << "bh_write_commit skipping non-tx " << *bh << dendl;
	continue;
      }

      // make sure bh tid matches
      // 即便仍为 TX，也可能已经由更新的写接管。
      if (bh->last_write_tid != tid) {
	ceph_assert(bh->last_write_tid > tid);
	ldout(cct, 10) << "bh_write_commit newer tid on " << *bh << dendl;
	continue;
      }

      // we don't merge tx buffers. tx buffer should be within the range
      // 匹配同一编号的片段必须完整落在原范围内。
      ceph_assert(bh->start() >= start);
      ceph_assert(bh->end() <= start+(loff_t)length);

      // 成功才解除待提交状态并清除日志关联。
      if (r >= 0) {
	// ok!  mark bh clean and error-free
	mark_clean(bh);
	bh->set_journal_tid(0);
	// 不要求保留的数据在提交后降到普通链尾。
	if (bh->get_nocache())
	  bh_lru_rest.lru_bottouch(bh);
	// 保存起点以便后续确认块还在表中。
	hit.push_back(make_pair(bh->start(), bh));
	ldout(cct, 10) << "bh_write_commit clean " << *bh << dendl;
      } else {
	// 失败则重新排入脏链，保留数据供后续回写。
	mark_dirty(bh);
	ldout(cct, 10) << "bh_write_commit marking dirty again due to error "
		       << *bh << " r = " << r << " " << cpp_strerror(-r)
		       << dendl;
      }
    }

    // 相邻成功块可能在上一次合并时已经被吸收。
    for (auto& p : hit) {
      //p.second maybe merged and deleted in merge_left
      // 只有起点仍存在才可继续使用记录的指针。
      if (ob->data.count(p.first))
	ob->try_merge_bh(p.second);
    }
  }

  // update last_commit.
  // 同一对象的提交回调须按编号递增，失败也推进已处理位置。
  ceph_assert(ob->last_commit_tid < tid);
  ob->last_commit_tid = tid;

  // waiters?
  list<Context*> ls;
  // 只取出等候本编号的回调，其他事务各自完成。
  if (ob->waitfor_commit.count(tid)) {
    ls.splice(ls.begin(), ob->waitfor_commit[tid]);
    ob->waitfor_commit.erase(tid);
  }

  // is the entire object set now clean and fully committed?
  ObjectSet *oset = ob->oset;
  // 在通知可能释放上层资源的回调之前归还写引用。
  ob->put();

  // 集合计数从正数降到零时，Client 归还这组写共用的 FILE_CACHE 和 FILE_BUFFER 引用。
  if (flush_set_callback &&
      was_dirty_or_tx > 0 &&
      oset->dirty_or_tx == 0) {        // nothing dirty/tx
    flush_set_callback(flush_set_callback_arg, oset);
  }

  // 将真实提交结果传给本事务等待者，失败重排不延迟本次报错。
  if (!ls.empty())
    finish_contexts(cct, ls, r);
}

// 从脏链尾启动指定规模的写入，不等待后端确认。
void ObjectCacher::flush(ZTracer::Trace *trace, loff_t amount, int max_bhs)
{
  ceph_assert(trace != nullptr);
  ceph_assert(ceph_mutex_is_locked(lock));
  // 固定本轮截止时间，避免选中时间更晚的写。
  ceph::real_time cutoff = ceph::real_clock::now();

  ldout(cct, 10) << "flush " << amount
                 << " bytes, max bufferheads " << max_bhs << dendl;

  /*
   * NOTE: we aren't actually pulling things off the LRU here, just
   * looking at the tail item.  Then we call bh_write, which moves it
   * to the other LRU, so that we can call
   * lru_dirty.lru_get_next_expire() again.
   */
  int64_t left = amount;
  int left_bhs = max_bhs;
  // 双零表示不限量，否则任一目标仍有余量就继续。
  while ((amount == 0 && max_bhs == 0) || left > 0 || left_bhs > 0) {
    BufferHead *bh = static_cast<BufferHead*>(
      bh_lru_dirty.lru_get_next_expire());
    // 无可写块或尾块晚于截止时间时结束本轮。
    if (!bh) break;
    if (bh->last_write > cutoff) break;

    // 支持分散写时只传入启用的预算指针。
    if (scattered_write) {
      bh_write_adjacencies(bh, cutoff, amount > 0 ? &left : NULL,
                           max_bhs > 0 ? &left_bhs : NULL);
    } else {
      // 单块路径按整块扣减并通过状态切换移出脏链。
      left -= bh->length();
      left_bhs--;
      bh_write(bh, *trace);
    }
  }
}

// 分别控制干净数据占用、可淘汰块数和对象条目数。
void ObjectCacher::trim()
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 10) << "trim  start: bytes: max " << max_size << "  clean "
		 << get_stat_clean() << ", objects: max " << max_objects
		 << " current " << ob_lru.lru_get_size() << dendl;

  // 以一页折算一个块的开销，防止大量小块占满缓存。
  uint64_t max_clean_bh = max_size >> BUFFER_MEMORY_WEIGHT;
  // 排除固定的在途块，只统计普通链上可淘汰的项。
  uint64_t nr_clean_bh = bh_lru_rest.lru_get_size() - bh_lru_rest.lru_get_num_pinned();
  // 仅有干净字节时才进入此循环，任一预算超限都会触发。
  while (get_stat_clean() > 0 &&
	 ((uint64_t)get_stat_clean() > max_size ||
	  nr_clean_bh > max_clean_bh)) {
    // 每轮取出一个可淘汰块，没有候选就停止。
    BufferHead *bh = static_cast<BufferHead*>(bh_lru_rest.lru_expire());
    if (!bh)
      break;

    ldout(cct, 10) << "trim trimming " << *bh << dendl;
    // 只允许移除干净数据、零块或错误记录。
    ceph_assert(bh->is_clean() || bh->is_zero() || bh->is_error());

    Object *ob = bh->ob;
    // 同步移除对象内映射并扣减该状态字节数。
    bh_remove(ob, bh);
    delete bh;

    --nr_clean_bh;

    // 丢掉已知内容后，映射空隙不能再一概当作零。
    if (ob->complete) {
      ldout(cct, 10) << "trim clearing complete on " << *ob << dendl;
      ob->complete = false;
    }
  }

  // 对象数另行约束，有引用的对象无法直接淘汰。
  while (ob_lru.lru_get_size() > max_objects) {
    Object *ob = static_cast<Object*>(ob_lru.lru_expire());
    // 所有剩余对象均被固定时允许暂时超出目标。
    if (!ob)
      break;

    ldout(cct, 10) << "trim trimming " << *ob << dendl;
    // 关闭候选并从所属池及集合中移除。
    close_object(ob);
  }

  ldout(cct, 10) << "trim finish:  max " << max_size << "  clean "
		 << get_stat_clean() << ", objects: max " << max_objects
		 << " current " << ob_lru.lru_get_size() << dendl;
}



/* public */

// 检查指定快照下每段是否都有映射，不创建缺失对象。
bool ObjectCacher::is_cached(ObjectSet *oset, vector<ObjectExtent>& extents,
			     snapid_t snapid)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 任一条带未覆盖即可提前返回假。
  for (vector<ObjectExtent>::iterator ex_it = extents.begin();
       ex_it != extents.end();
       ++ex_it) {
    ldout(cct, 10) << "is_cached " << *ex_it << dendl;

    // get Object cache
    // 同名对象在其他快照上的缓存不能代替此次查询。
    sobject_t soid(ex_it->oid, snapid);
    Object *o = get_object_maybe(soid, ex_it->oloc);
    // 池或对象尚未缓存时直接失败。
    if (!o)
      return false;
    // 对象存在还需逐字节范围连续覆盖。
    if (!o->is_cached(ex_it->offset, ex_it->length))
      return false;
  }
  return true;
}


/*
 * returns # bytes read (if in cache).  onfinish is untouched (caller
 *           must delete it)
 * returns 0 if doing async read
 */
// 首次读取由此进入，非零返回时调用者仍负责完成上下文。
int ObjectCacher::readx(OSDRead *rd, ObjectSet *oset, Context *onfinish,
			ZTracer::Trace *parent_trace,
                        std::vector<ObjHole> *holes)
{
  ZTracer::Trace trace;
  if (parent_trace != nullptr) {
    trace.init("read", &trace_endpoint, parent_trace);
    trace.event("start");
  }

  int r;
  // 未要求返回空洞时提供局部列表供内部统一使用。
  if (holes == nullptr) {
      std::vector<ObjHole> holes2;
      // 首次调用允许对上次请求留下的错误块重新发读。
      r =_readx(rd, oset, onfinish, true, &trace, &holes2);
  } else {
      // 显式提供的列表接收本轮组装发现的零区间。
      r =_readx(rd, oset, onfinish, true, &trace, holes);
  }

  if (r < 0) {
    trace.event("finish");
  }
  return r;
}

// 持锁检查整笔读，缺数据时安排重试，全部就绪后按请求顺序组装。
int ObjectCacher::_readx(OSDRead *rd, ObjectSet *oset, Context *onfinish,
			 bool external_call, ZTracer::Trace *trace,
                         std::vector<ObjHole> *holes)
{
  ceph_assert(trace != nullptr);
  // 从查表到登记等待者始终持锁，避免完成事件先于挂接到达。
  ceph_assert(ceph_mutex_is_locked(lock));
  // 首次遇到缺块后保持未完成，避免为同一请求重复安排重试。
  bool success = true;
  int error = 0;
  uint64_t bytes_in_cache = 0;
  uint64_t bytes_not_in_cache = 0;
  uint64_t total_bytes_read = 0;
  // 以结果中的起始偏移排序，消除对象遍历顺序与文件顺序的差异。
  map<uint64_t, bufferlist> stripe_map;  // final buffer offset -> substring
  // 区分整块可放弃和仅本次访问不要求保留两种提示。
  bool dontneed = rd->fadvise_flags & LIBRADOS_OP_FLAG_FADVISE_DONTNEED;
  bool nocache = rd->fadvise_flags & LIBRADOS_OP_FLAG_FADVISE_NOCACHE;

  /*
   * WARNING: we can only meaningfully return ENOENT if the read request
   * passed in a single ObjectExtent.  Any caller who wants ENOENT instead of
   * zeroed buffers needs to feed single extents into readx().
   */
  // 只有单个对象范围才能把对象缺失作为整笔读的返回值。
  ceph_assert(!oset->return_enoent || rd->extents.size() == 1);

  // 即使前面出现缺块，也继续为其余对象安排读入。
  for (vector<ObjectExtent>::iterator ex_it = rd->extents.begin();
       ex_it != rd->extents.end();
       ++ex_it) {
    ldout(cct, 10) << "readx " << *ex_it << dendl;

    // 请求总量按条带长度累计，与实际涉及的整块大小分开。
    total_bytes_read += ex_it->length;

    // get Object cache
    // 用读快照选择版本，同时更新后端所需的截断边界。
    sobject_t soid(ex_it->oid, rd->snap);
    Object *o = get_object(soid, ex_it->objectno, oset, ex_it->oloc,
			   ex_it->truncate_size, oset->truncate_seq);
    // 仅首次访问提升对象热度，内部重查不重复提升。
    if (external_call)
      touch_ob(o);

    // does not exist and no hits?
    // 显式要求返回缺失错误时才进入这条单范围路径。
    if (oset->return_enoent && !o->exists) {
      ldout(cct, 10) << "readx  object !exists, 1 extent..." << dendl;

      // should we worry about COW underneath us?
      // 可能写时复制的后端要先等本地写确定对象内容，CephFS 后端返回假。
      if (writeback_handler.may_copy_on_write(soid.oid, ex_it->offset,
					      ex_it->length, soid.snap)) {
	ldout(cct, 20) << "readx  may copy on write" << dendl;
	bool wait = false;
	list<BufferHead*> blist;
	// 检查整个对象，因为范围外的写也可能使对象出现。
	for (map<loff_t, BufferHead*>::iterator bh_it = o->data.begin();
	     bh_it != o->data.end();
	     ++bh_it) {
	  BufferHead *bh = bh_it->second;
	  // 在写块只需等待，脏块还需主动发出。
	  if (bh->is_dirty() || bh->is_tx()) {
	    ldout(cct, 10) << "readx  flushing " << *bh << dendl;
	    wait = true;
	    if (bh->is_dirty()) {
	      // 可批写时收集脏块，否则立即逐块下发。
	      if (scattered_write)
		blist.push_back(bh);
	      else
		bh_write(bh, *trace);
	    }
	  }
	}
	// 扫描后一次发出同一对象积累的写。
	if (scattered_write && !blist.empty())
	  bh_write_scattered(blist);
	// 有未完成写时不能直接沿用旧的缺失结论。
	if (wait) {
	  ldout(cct, 10) << "readx  waiting on tid " << o->last_write_tid
			 << " on " << *o << dendl;
	  // 将整笔读交给最新写事务，提交成功后再判断是否存在。
	  o->waitfor_commit[o->last_write_tid].push_back(
	    new C_RetryRead(this,rd, oset, onfinish, *trace, *holes));
	  // FIXME: perfcounter!
	  return 0;
	}
      }

      // can we return ENOENT?
      // 没有必要等待写时，再确认本地是否只有零块和在读块。
      bool allzero = true;
      for (map<loff_t, BufferHead*>::iterator bh_it = o->data.begin();
	   bh_it != o->data.end();
	   ++bh_it) {
	ldout(cct, 20) << "readx  ob has bh " << *bh_it->second << dendl;
	// 发现其他状态就不能直接用 ENOENT 代替映射结果。
	if (!bh_it->second->is_zero() && !bh_it->second->is_rx()) {
	  allzero = false;
	  break;
	}
      }
      // 空对象也满足此条件，直接结束请求并交回错误。
      if (allzero) {
	ldout(cct, 10) << "readx  ob has all zero|rx, returning ENOENT"
		       << dendl;
	delete rd;
	// 本次访问允许放弃对象时降低其保留优先级。
	if (dontneed)
	  bottouch_ob(o);
	return -ENOENT;
      }
    }

    // map extent into bufferheads
    // 每个对象范围独立划分，表键为实际读取位置。
    map<loff_t, BufferHead*> hits, missing, rx, errors;
    o->map_read(*ex_it, hits, missing, rx, errors);
    // 外部新请求把既有错误重新当作缺块，允许后端恢复。
    if (external_call) {
      // retry reading error buffers
      missing.insert(errors.begin(), errors.end());
    } else {
      // some reads had errors, fail later so completions
      // are cleaned up properly
      // TODO: make read path not call _readx for every completion
      // 内部重查把错误纳入本轮结果，防止原请求无限重读。
      hits.insert(errors.begin(), errors.end());
    }

    // 只要有缺失或在读片段，本范围就还不能组装。
    if (!missing.empty() || !rx.empty()) {
      // read missing
      // 记录可挂接整笔重试的最后一个新读，避免每块都回调。
      map<loff_t, BufferHead*>::iterator last = missing.end();
      // 按对象偏移依次尝试为缺失块分配读入预算。
      for (map<loff_t, BufferHead*>::iterator bh_it = missing.begin();
	   bh_it != missing.end();
	   ++bh_it) {
	// 在读预算按整个块计，即使请求只覆盖其中一部分。
	uint64_t rx_bytes = static_cast<uint64_t>(
	  stat_rx + bh_it->second->length());
	bytes_not_in_cache += bh_it->second->length();
	// 已有排队者时不能插队，队列为空且 RX 字节为零时允许首块超出预算。
	if (!waitfor_read.empty() || (stat_rx > 0 && rx_bytes > max_size)) {
	  // cache is full with concurrent reads -- wait for rx's to complete
	  // to constrain memory growth (especially during copy-ups)
	  // 只有尚未安排等待点的请求才进入全局队列。
	  if (success) {
	    ldout(cct, 10) << "readx missed, waiting on cache to complete "
			   << waitfor_read.size() << " blocked reads, "
			   << (std::max(rx_bytes, max_size) - max_size)
			   << " read bytes" << dendl;
	    // 保存整笔请求，释放预算后从头重新映射。
	    waitfor_read.push_back(new C_RetryRead(this, rd, oset, onfinish,
						   *trace, *holes));
	  }

	  // 没有真正发读的占位必须移除，避免后续读把它当成在途块。
	  bh_remove(o, bh_it->second);
	  delete bh_it->second;
	} else {
	  // 记住本次保留偏好，再把缺块交给后端。
	  bh_it->second->set_nocache(nocache);
	  bh_read(bh_it->second, rd->fadvise_flags, *trace);
	  // 首次选中等待点后可在本组内把它移至更晚发出的读。
	  if ((success && onfinish) || last != missing.end())
	    last = bh_it;
	}
	// 后续范围仍会预取，但不再单独接管本请求。
	success = false;
      }

      //add wait in last bh avoid wakeup early. Because read is order
      // 在选中块的实际访问位置挂一次重试，分裂后仍能正确迁移。
      if (last != missing.end()) {
	ldout(cct, 10) << "readx missed, waiting on " << *last->second
	  << " off " << last->first << dendl;
	last->second->waitfor_read[last->first].push_back(
	  new C_RetryRead(this, rd, oset, onfinish, *trace, *holes) );

      }

      // bump rx
      // 已在读取的区间沿用现有请求。
      for (map<loff_t, BufferHead*>::iterator bh_it = rx.begin();
	   bh_it != rx.end();
	   ++bh_it) {
	// 提升在读块热度，减少回填后立即被淘汰的机会。
	touch_bh(bh_it->second); // bump in lru, so we don't lose it.
	// 尚无其他等待点且需要回调时才借用这个在途读。
	if (success && onfinish) {
	  ldout(cct, 10) << "readx missed, waiting on " << *bh_it->second
			 << " off " << bh_it->first << dendl;
	  bh_it->second->waitfor_read[bh_it->first].push_back(
	    new C_RetryRead(this, rd, oset, onfinish, *trace, *holes) );
	}
	bytes_not_in_cache += bh_it->second->length();
	success = false;
      }

      // 本轮无法返回数据，也要保留已命中的片段供重试。
      for (map<loff_t, BufferHead*>::iterator bh_it = hits.begin();
	   bh_it != hits.end();  ++bh_it)
	//bump in lru, so we don't lose it when later read
	touch_bh(bh_it->second);

    } else {
      // 当前范围没有任何未决读，接下来检查错误并整理数据。
      ceph_assert(!hits.empty());

      // make a plain list
      // 逐块处理本轮可用的结果及淘汰提示。
      for (map<loff_t, BufferHead*>::iterator bh_it = hits.begin();
	   bh_it != hits.end();
	   ++bh_it) {
	BufferHead *bh = bh_it->second;
	ldout(cct, 10) << "readx hit bh " << *bh << dendl;
	// 取回内部重试遇到的读错误，阻止输出部分成功的数据。
	if (bh->is_error() && bh->error)
	  error = bh->error;
	bytes_in_cache += bh->length();

	// 新读入且不要求缓存的干净块优先淘汰。
	if (bh->get_nocache() && bh->is_clean())
	  bh_lru_rest.lru_bottouch(bh);
	else
	  // 正常复用会提升块和对象并清除旧提示。
	  touch_bh(bh);
	//must be after touch_bh because touch_bh set dontneed false
	// 仅在访问覆盖整块时采纳放弃提示，避免影响范围外的数据。
	if (dontneed &&
	    ((loff_t)ex_it->offset <= bh->start() &&
	     (bh->end() <=(loff_t)(ex_it->offset + ex_it->length)))) {
	  bh->set_dontneed(true); //if dirty
	  // 干净块立即降级，脏块保留提示供离开脏链时使用。
	  if (bh->is_clean())
	    bh_lru_rest.lru_bottouch(bh);
	}
      }

      // 尚无错误才将对象连续数据拆回结果片段。
      if (!error) {
	// create reverse map of buffer offset -> object for the
	// eventual result.  this is over a single ObjectExtent, so we
	// know that
	//  - the bh's are contiguous
	//  - the buffer frags need not be (and almost certainly aren't)
	// 对象游标从条带起点开始，可能落在首块中间。
	loff_t opos = ex_it->offset;
	map<loff_t, BufferHead*>::iterator bh_it = hits.begin();
	ceph_assert(bh_it->second->start() <= opos);
	// 块内偏移和目标片段内偏移分别推进。
	uint64_t bhoff = opos - bh_it->second->start();
	vector<pair<uint64_t,uint64_t> >::iterator f_it
	  = ex_it->buffer_extents.begin();
	uint64_t foff = 0;
	// 每轮只截取当前缓存块与当前目标片段都容得下的字节。
	while (1) {
	  BufferHead *bh = bh_it->second;
	  ceph_assert(opos == (loff_t)(bh->start() + bhoff));

	  // 先碰到哪一侧的边界就先切换哪一侧。
	  uint64_t len = std::min(f_it->second - foff, bh->length() - bhoff);
	  ldout(cct, 10) << "readx rmap opos " << opos << ": " << *bh << " +"
			 << bhoff << " frag " << f_it->first << "~"
			 << f_it->second << " +" << foff << "~" << len
			 << dendl;

	  bufferlist bit;
	  // put substr here first, since substr_of clobbers, and we
	  // may get multiple bh's at this stripe_map position
	  // 逻辑零块直接补零，无需访问空的数据列表。
	  if (bh->is_zero()) {
	    stripe_map[f_it->first].append_zero(len);
            // 空洞记录用对象游标，区别于结果中的片段键。
            if (holes) {
              holes->push_back(std::make_pair(opos, len));
            }
	  } else {
	    // 从当前块截出本轮数据并追加到对应的结果片段。
	    bit.substr_of(bh->bl,
		opos - bh->start(),
		len);
	    stripe_map[f_it->first].claim_append(bit);
	  }

	  // 三个游标同步推进，分别跟踪对象、缓存块和结果片段。
	  opos += len;
	  bhoff += len;
	  foff += len;
	  // 跨块时清零块内偏移，未填满的目标片段继续使用。
	  if (opos == bh->end()) {
	    ++bh_it;
	    bhoff = 0;
	  }
	  // 填满片段后切到下一目标位置，它在文件中可能并不相邻。
	  if (foff == f_it->second) {
	    ++f_it;
	    foff = 0;
	  }
	  // 任一侧耗尽都结束本轮，随后检查请求是否恰好填完。
	  if (bh_it == hits.end()) break;
	  if (f_it == ex_it->buffer_extents.end())
	    break;
	}
	// 所有目标片段都应已填满且对象游标恰到请求末尾。
	ceph_assert(f_it == ex_it->buffer_extents.end());
	ceph_assert(opos == (loff_t)ex_it->offset + (loff_t)ex_it->length);
      }

      // 只有范围包含对象全部缓存内容才降低整个对象的优先级。
      if (dontneed && o->include_all_cached_data(ex_it->offset, ex_it->length))
	  bottouch_ob(o);
    }
  }

  // 任一范围未完成时都不发布当前局部拼装结果。
  if (!success) {
    if (perfcounter && external_call) {
      perfcounter->inc(l_objectcacher_data_read, total_bytes_read);
      perfcounter->inc(l_objectcacher_cache_bytes_miss, bytes_not_in_cache);
      perfcounter->inc(l_objectcacher_cache_ops_miss);
    }
    // 需要通知时由此前安排的重试继续持有读描述符。
    if (onfinish) {
      ldout(cct, 20) << "readx defer " << rd << dendl;
    } else {
      ldout(cct, 20) << "readx drop " << rd << " (no complete, but no waiter)"
		     << dendl;
      // 无完成接收者的路径在这里释放本轮请求描述。
      delete rd;
    }
    // 返回零表示此次尚未交付字节，调用方不能当作文件结束。
    return 0;  // wait!
  }
  if (perfcounter && external_call) {
    perfcounter->inc(l_objectcacher_data_read, total_bytes_read);
    perfcounter->inc(l_objectcacher_cache_bytes_hit, bytes_in_cache);
    perfcounter->inc(l_objectcacher_cache_ops_hit);
  }

  // no misses... success!  do the read.
  ldout(cct, 10) << "readx has all buffers" << dendl;

  // ok, assemble into result buffer.
  uint64_t pos = 0;
  // 调用者提供输出且整笔成功时才覆盖原列表。
  if (rd->bl && !error) {
    rd->bl->clear();
    // 按目标偏移从小到大拼回文件顺序。
    for (map<uint64_t,bufferlist>::iterator i = stripe_map.begin();
	 i != stripe_map.end();
	 ++i) {
      // 下一片段必须恰接已生成的字节，不能有缺口或重叠。
      ceph_assert(pos == i->first);
      ldout(cct, 10) << "readx  adding buffer len " << i->second.length()
		     << " at " << pos << dendl;
      pos += i->second.length();
      // 转交片段内容后核实累计输出长度。
      rd->bl->claim_append(i->second);
      ceph_assert(rd->bl->length() == pos);
    }
    ldout(cct, 10) << "readx  result is " << rd->bl->length() << dendl;
  } else if (!error) {
    ldout(cct, 10) << "readx  no bufferlist ptr (readahead?), done." << dendl;
    // 没有输出列表时用最后一段的右界计算总长度。
    map<uint64_t,bufferlist>::reverse_iterator i = stripe_map.rbegin();
    pos = i->first + i->second.length();
  }

  // done with read.
  // 出错时负错误码优先于已组装的长度。
  int ret = error ? error : pos;
  ldout(cct, 20) << "readx done " << rd << " " << ret << dendl;
  // 接口以有符号整数返回字节数，调用方须限制请求大小。
  ceph_assert(pos <= (uint64_t) INT_MAX);

  // 最终结果已脱离请求描述符，释放后再按容量回收缓存。
  delete rd;

  trim();

  return ret;
}

// 读回调释放预算后按原队列顺序重新尝试。
void ObjectCacher::retry_waiting_reads()
{
  list<Context *> ls;
  // 先移出旧队列，重试中的新阻塞会重新填入成员队列。
  ls.swap(waitfor_read);

  // 一旦有请求再次排队就停止，避免后面的读绕过它。
  while (!ls.empty() && waitfor_read.empty()) {
    Context *ctx = ls.front();
    ls.pop_front();
    // 零值让重试上下文重新执行映射。
    ctx->complete(0);
  }
  // 未尝试的请求接到重新阻塞者之后。
  waitfor_read.splice(waitfor_read.end(), ls);
}

// 将输入条带写入本地块，再按本次写策略决定何时通知调用者。
int ObjectCacher::writex(OSDWrite *wr, ObjectSet *oset, Context *onfreespace,
			 ZTracer::Trace *parent_trace,
			 bool block_writes_upfront)
{
  // 共享锁覆盖数据替换和等待者转移，限流时才可能暂时释放。
  ceph_assert(ceph_mutex_is_locked(lock));
  // 同一笔请求的各段采用同一写入时间供后台判断年龄。
  ceph::real_time now = ceph::real_clock::now();
  uint64_t bytes_written = 0;
  uint64_t bytes_written_in_flush = 0;
  bool dontneed = wr->fadvise_flags & LIBRADOS_OP_FLAG_FADVISE_DONTNEED;
  bool nocache = wr->fadvise_flags & LIBRADOS_OP_FLAG_FADVISE_NOCACHE;

  ZTracer::Trace trace;
  if (parent_trace != nullptr) {
    trace.init("write", &trace_endpoint, parent_trace);
    trace.event("start");
  }

  // 暂存被新写覆盖的读等待者，待数据就绪后统一重查。
  list<Context*> wait_for_reads;
  // 按对象范围聚合输入，同一对象可对应多个输入片段。
  for (vector<ObjectExtent>::iterator ex_it = wr->extents.begin();
       ex_it != wr->extents.end();
       ++ex_it) {
    // get object cache
    // 只修改当前版本，快照上下文另存到脏块上。
    sobject_t soid(ex_it->oid, CEPH_NOSNAP);
    Object *o = get_object(soid, ex_it->objectno, oset, ex_it->oloc,
			   ex_it->truncate_size, oset->truncate_seq);

    // map it all into a single bufferhead.
    // 先按写入边界隔离目标，防止替换范围外的数据。
    BufferHead *bh = o->map_write(*ex_it, wr->journal_tid);
    // 只认映射后仍为 MISSING 的目标，空隙与旧块拼接时可能已转为 DIRTY。
    bool missing = bh->is_missing();
    // 回写时需要本次写所见的快照上下文。
    bh->snapc = wr->snapc;

    // readers that need to be woken up due to an overwrite
    // 旧读已不能提供最新内容，把等待者交给写路径唤醒。
    for (auto& [_, wait_for_read] : bh->waitfor_read) {
      wait_for_reads.splice(wait_for_reads.end(), wait_for_read);
    }
    bh->waitfor_read.clear();

    bytes_written += ex_it->length;
    // 单独累计映射后仍处在写出状态的覆盖量。
    if (bh->is_tx()) {
      bytes_written_in_flush += ex_it->length;
    }

    // adjust buffer pointers (ie "copy" data into my cache)
    // this is over a single ObjectExtent, so we know that
    //  - there is one contiguous bh
    //  - the buffer frags need not be (and almost certainly aren't)
    // note: i assume striping is monotonic... no jumps backwards, ever!
    // 对象游标连续递增，输入位置则由各条带片段给出。
    loff_t opos = ex_it->offset;
    // 依次取出分布在调用方缓冲区各处的片段。
    for (vector<pair<uint64_t, uint64_t> >::iterator f_it
	   = ex_it->buffer_extents.begin();
	 f_it != ex_it->buffer_extents.end();
	 ++f_it) {
      ldout(cct, 10) << "writex writing " << f_it->first << "~"
		     << f_it->second << " into " << *bh << " at " << opos
		     << dendl;
      // 每段必须放得进整理好的目标块剩余空间。
      uint64_t bhoff = opos - bh->start();
      ceph_assert(f_it->second <= bh->length() - bhoff);

      // get the frag we're mapping in
      bufferlist frag;
      // 按输入偏移切出片段，不能拿对象偏移直接索引文件数据。
      frag.substr_of(wr->bl, f_it->first, f_it->second);

      // keep anything left of bhoff
      // 首段替换旧列表，后续条带按对象顺序追加。
      if (!bhoff)
        bh->bl.swap(frag);
      else
        bh->bl.claim_append(frag);

      opos += f_it->second;
    }

    // ok, now bh is dirty.
    // 内容就绪后转脏，即便旧写随后成功也不能清除此更新。
    mark_dirty(bh);
    // 整块可放弃的提示优先于本次访问不缓存。
    if (dontneed)
      bh->set_dontneed(true);
    // 只给新建缺块设置本次不保留提示。
    else if (nocache && missing)
      bh->set_nocache(true);
    else
      // 普通写提升缓存优先级并撤销旧提示。
      touch_bh(bh);

    // 更新年龄后再尝试合并，合并可能销毁原指针。
    bh->last_write = now;

    o->try_merge_bh(bh);
  }

  if (perfcounter) {
    perfcounter->inc(l_objectcacher_data_written, bytes_written);
    if (bytes_written_in_flush) {
      perfcounter->inc(l_objectcacher_overwritten_in_flush,
		       bytes_written_in_flush);
    }
  }

  // 数据此时已在缓存中，等待的是写预算或指定范围的提交。
  int r = _wait_for_write(wr, bytes_written, oset, &trace, onfreespace,
                          block_writes_upfront);
  // 异步等待所需信息已经移交，无需继续保留原写描述符。
  delete wr;

  // 前台等待可能暂时释放共享锁，唤醒读者后须按当前映射重查。
  finish_contexts(cct, wait_for_reads, 0);

  //verify_stats();
  // 最后回收超出预算且允许淘汰的条目。
  trim();
  return r;
}

// 让 Finisher 承担限流等待，发起线程可在通知之前返回。
class ObjectCacher::C_WaitForWrite : public Context {
public:
  // 只保存等待所需的长度、跟踪信息和完成接收者。
  C_WaitForWrite(ObjectCacher *oc, uint64_t len,
                 const ZTracer::Trace &trace, Context *onfinish) :
    m_oc(oc), m_len(len), m_trace(trace), m_onfinish(onfinish) {}
  // 在后台取得共享锁后重新检查当前压力。
  void finish(int r) override;
private:
  // 使用原缓存的统计和条件变量。
  ObjectCacher *m_oc;
  // 记录本笔请求阻塞时应计入的字节数。
  uint64_t m_len;
  // 按值保存跟踪信息以跨越发起函数返回。
  ZTracer::Trace m_trace;
  // 预算允许后由后台完成该回调。
  Context *m_onfinish;
};

// 等候写预算后交回任务结果，未等待特定事务提交。
void ObjectCacher::C_WaitForWrite::finish(int r)
{
  // 与回写完成路径在同一把锁下检查压力。
  std::lock_guard l(m_oc->lock);
  // 等待期间会暂时放锁，返回时重新持锁。
  m_oc->_maybe_wait_for_writeback(m_len, &m_trace);
  // 把队列任务的结果交给调用者。
  m_onfinish->complete(r);
}

// 同时限制未完成写的字节数和块数，避免大量小写耗尽元数据空间。
void ObjectCacher::_maybe_wait_for_writeback(uint64_t len,
					     ZTracer::Trace *trace)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ceph::mono_time start = ceph::mono_clock::now();
  int blocked = 0;
  // wait for writeback?
  //  - wait for dirty and tx bytes (relative to the max_dirty threshold)
  //  - do not wait for bytes other waiters are waiting on.  this means that
  //    threads do not wait for each other.  this effectively allows the cache
  //    size to balloon proportional to the data that is in flight.

  // 按一页折算一个块的预算。
  uint64_t max_dirty_bh = max_dirty >> BUFFER_MEMORY_WEIGHT;
  // 已在等待的请求会放宽相应阈值，任一维度达到上限都需再等。
  while (get_stat_dirty() + get_stat_tx() > 0 &&
	 (((uint64_t)(get_stat_dirty() + get_stat_tx()) >=
	  max_dirty + get_stat_dirty_waiting()) ||
	 (dirty_or_tx_bh.size() >=
	  max_dirty_bh + get_stat_nr_dirty_waiters()))) {

    if (blocked == 0) {
      trace->event("start wait for writeback");
    }
    ldout(cct, 10) << __func__ << " waiting for dirty|tx "
		   << (get_stat_dirty() + get_stat_tx()) << " >= max "
		   << max_dirty << " + dirty_waiting "
		   << get_stat_dirty_waiting() << dendl;
    // 先通知后台下发脏块，再登记本次等待量。
    flusher_cond.notify_all();
    stat_dirty_waiting += len;
    ++stat_nr_dirty_waiters;
    // 接管调用者已持有的锁，等待期间释放它供提交回调更新统计。
    std::unique_lock l{lock, std::adopt_lock};
    stat_cond.wait(l);
    // 取回锁后解除局部锁对象的管理，保持外层持锁约定。
    l.release();
    // 扣除自己的等待量后重新判断，唤醒不代表已有足够空间。
    stat_dirty_waiting -= len;
    --stat_nr_dirty_waiters;
    ++blocked;
    ldout(cct, 10) << __func__ << " woke up" << dendl;
  }
  if (blocked > 0) {
    trace->event("finish wait for writeback");
  }
  if (blocked && perfcounter) {
    perfcounter->inc(l_objectcacher_write_ops_blocked);
    perfcounter->inc(l_objectcacher_write_bytes_blocked, len);
    ceph::timespan blocked = ceph::mono_clock::now() - start;
    perfcounter->tinc(l_objectcacher_write_time_blocked, blocked);
  }
}

// blocking wait for write.
// 区分普通缓冲写与强制刷新，并选择前台等待或回调通知。
int ObjectCacher::_wait_for_write(OSDWrite *wr, uint64_t len, ObjectSet *oset,
				  ZTracer::Trace *trace, Context *onfreespace,
                                  bool block_writes_upfront)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ceph_assert(trace != nullptr);
  int ret = 0;

  // 允许积累脏数据且未要求 FUA 时只需通过限流。
  if (max_dirty > 0 && !(wr->fadvise_flags & LIBRADOS_OP_FLAG_FADVISE_FUA)) {
    // 前台等待模式可能在当前调用中阻塞。
    if (block_writes_upfront) {
      _maybe_wait_for_writeback(len, trace);
      // 有接收者时立即报告预算已满足，此时写仍可能为脏。
      if (onfreespace)
	onfreespace->complete(0);
    } else {
      // 异步等待必须有回调，实际限流移至 Finisher。
      ceph_assert(onfreespace);
      finisher.queue(new C_WaitForWrite(this, len, *trace, onfreespace));
    }
  } else {
    // write-thru!  flush what we just wrote.
    // 禁用脏缓存或指定 FUA 时必须启动本次范围的刷新。
    ceph::condition_variable cond;
    bool done = false;
    // 同步方式用局部条件接收提交结果，异步方式直接转交调用者回调。
    Context *fin = block_writes_upfront ?
      new C_Cond(cond, &done, &ret) : onfreespace;
    ceph_assert(fin);
    // 按写入范围选块，跨越边界的脏块也会整块下发。
    bool flushed = flush_set(oset, wr->extents, trace, fin);
    // 自标脏以来未放锁，此时必有需要等待的写。
    ceph_assert(!flushed);   // we just dirtied it, and didn't drop our lock!
    ldout(cct, 10) << "wait_for_write waiting on write-thru of " << len
		   << " bytes" << dendl;
    // 同步路径必须等到局部结果已写入才能离开栈帧。
    if (block_writes_upfront) {
      std::unique_lock l{lock, std::adopt_lock};
      // 等待时让提交路径取得共享锁，醒来以完成标志排除虚假唤醒。
      cond.wait(l, [&done] { return done; });
      l.release();
      ldout(cct, 10) << "wait_for_write woke up, ret " << ret << dendl;
      // 同步调用的回调和返回值使用同一个提交结果。
      if (onfreespace)
	onfreespace->complete(ret);
    }
  }

  // start writeback anyway?
  // 超过后台目标就主动唤醒回写线程，无需等到下次定时检查。
  if (get_stat_dirty() > 0 && (uint64_t) get_stat_dirty() > target_dirty) {
    ldout(cct, 10) << "wait_for_write " << get_stat_dirty() << " > target "
		   << target_dirty << ", nudging flusher" << dendl;
    flusher_cond.notify_all();
  }
  return ret;
}

// 后台按写压力或年龄发起回写，退出前排空后端读。
void ObjectCacher::flusher_entry()
{
  ldout(cct, 10) << "flusher start" << dendl;
  // 启动时把目标字节数折算为块数阈值。
  int target_dirty_bh = target_dirty >> BUFFER_MEMORY_WEIGHT;
  // 与前台映射和回调共用锁，等待时允许它们推进。
  std::unique_lock l{lock};
  // 每轮重新检查停止标志及当前缓存压力。
  while (!flusher_stop) {
    loff_t all = get_stat_tx() + get_stat_rx() + get_stat_clean() +
      get_stat_dirty();
    ldout(cct, 11) << "flusher "
		   << all << " / " << max_size << ":  "
		   << get_stat_tx() << " tx, "
		   << get_stat_rx() << " rx, "
		   << get_stat_clean() << " clean, "
		   << get_stat_dirty() << " dirty ("
		   << target_dirty << " target, "
		   << max_dirty << " max)"
		   << dendl;

    ZTracer::Trace trace;
    if (cct->_conf->osdc_blkin_trace_all) {
      trace.init("flusher", &trace_endpoint);
      trace.event("start");
    }

    // 字节压力计入待发脏数据和等待写量，不重复计入已发出的 TX。
    loff_t actual = get_stat_dirty() + get_stat_dirty_waiting();
    // 块数压力则包含 TX 和正在等待的写者。
    int actual_bhs = dirty_or_tx_bh.size() + get_stat_nr_dirty_waiters();
    // 优先按超出目标的字节数启动回写。
    if (actual > 0 && (uint64_t) actual > target_dirty) {
      // flush some dirty pages
      ldout(cct, 10) << "flusher " << get_stat_dirty() << " dirty + "
		     << get_stat_dirty_waiting() << " dirty_waiting > target "
		     << target_dirty << ", flushing some dirty bhs" << dendl;
      flush(&trace, actual - target_dirty);
    } else if (actual_bhs > target_dirty_bh) {
      ldout(cct, 10) << "flusher " << dirty_or_tx_bh.size() << " dirty/tx bh + "
                     << get_stat_nr_dirty_waiters() << " dirty_waiters > "
                     << "target dirty bh " << target_dirty_bh
                     << ", flushing some dirty bhs" << dendl;
      // 字节达标但小块过多时改按超出的块数回写。
      flush(&trace, 0, actual_bhs - target_dirty_bh);
    } else {
      // check tail of lru for old dirty items
      // 两项均未超标时只写出达到最大脏龄的候选。
      ceph::real_time cutoff = ceph::real_clock::now();
      cutoff -= max_dirty_age;
      BufferHead *bh = 0;
      // 设置本轮持锁选块预算，避免持续占用客户端锁。
      int max = MAX_FLUSH_UNDER_LOCK;
      // 从脏链尾检查，遇到未到龄块、空链或预算耗尽即停止。
      while ((bh = static_cast<BufferHead*>(bh_lru_dirty.
					    lru_get_next_expire())) != 0 &&
	     bh->last_write <= cutoff &&
	     max > 0) {
	ldout(cct, 10) << "flusher flushing aged dirty bh " << *bh << dendl;
	// 分散写还可选中同一对象内其他到龄块。
	if (scattered_write) {
	  bh_write_adjacencies(bh, cutoff, NULL, &max);
        } else {
	  // 单块写每下发一次消耗一个名额。
	  bh_write(bh, trace);
	  --max;
	}
      }
      // 预算恰好归零时主动让锁，再从循环头重新检查。
      if (!max) {
	// back off the lock to avoid starving other threads
        trace.event("backoff");
	l.unlock();
	l.lock();
	continue;
      }
    }

    trace.event("finish");
    // 停止请求已到达就不再进入定时休眠。
    if (flusher_stop)
      break;

    // 最多等待一秒，写压力通知也能提前唤醒。
    flusher_cond.wait_for(l, 1s);
  }

  /* Wait for reads to finish. This is only possible if handling
   * -ENOENT made some read completions finish before their rados read
   * came back. If we don't wait for them, and destroy the cache, when
   * the rados reads do come back their callback will try to access the
   * no-longer-valid ObjectCacher.
   */
  // 缺失结果可能提前结束上层读，仍要等真正的后端回调全部返回。
  read_cond.wait(l, [this] {
    // 计数未归零时继续放锁等待，防止回调访问已析构的缓存。
    if (reads_outstanding > 0) {
      ldout(cct, 10) << "Waiting for all reads to complete. Number left: "
		     << reads_outstanding << dendl;
      return false;
    } else {
      return true;
    }
  });
  ldout(cct, 10) << "flusher finish" << dendl;
}


// -------------------------------------------------

// 判断集合中是否还存在任何缓存区间。
bool ObjectCacher::set_is_empty(ObjectSet *oset)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 没有对象时自然没有缓存块。
  if (oset->objects.empty())
    return true;

  // 有对象条目也可能全为空，遇到首个非空区间表才判否。
  for (xlist<Object*>::iterator p = oset->objects.begin(); !p.end(); ++p)
    if (!(*p)->is_empty())
      return false;

  return true;
}

// 查找任一不属于脏或在写状态的缓存块。
bool ObjectCacher::set_is_cached(ObjectSet *oset)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 空集合没有可匹配的条目。
  if (oset->objects.empty())
    return false;

  // 逐对象检查区间表，不能仅依据对象数判断。
  for (xlist<Object*>::iterator p = oset->objects.begin();
       !p.end(); ++p) {
    Object *ob = *p;
    // 每个对象只需找到一个符合条件的块。
    for (map<loff_t,BufferHead*>::iterator q = ob->data.begin();
	 q != ob->data.end();
	 ++q) {
      BufferHead *bh = q->second;
      // 在读和错误块也满足此条件，不能据此推断数据可立即读出。
      if (!bh->is_dirty() && !bh->is_tx())
	return true;
    }
  }

  return false;
}

// 查询是否还存在尚未发出或正在提交的写。
bool ObjectCacher::set_is_dirty_or_committing(ObjectSet *oset)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 没有对象时无需再查写状态。
  if (oset->objects.empty())
    return false;

  // 遍历本集合所有对象，找到未完成写即可提前结束。
  for (xlist<Object*>::iterator i = oset->objects.begin();
       !i.end(); ++i) {
    Object *ob = *i;

    // 逐块检查使未下发和在途两种状态都纳入判断。
    for (map<loff_t,BufferHead*>::iterator p = ob->data.begin();
	 p != ob->data.end();
	 ++p) {
      BufferHead *bh = p->second;
      // 任一状态都表示不能把集合视为干净。
      if (bh->is_dirty() || bh->is_tx())
	return true;
    }
  }

  return false;
}


// purge.  non-blocking.  violently removes dirty buffers from cache.
// 强制清除一个对象的全部缓存区间。
void ObjectCacher::purge(Object *ob)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 10) << "purge " << *ob << dendl;

  // 从零截掉缓存并唤醒受影响的读者，不在这里写回数据。
  ob->truncate(0);
}


// flush.  non-blocking.  no callback.
// true if clean, already flushed.
// false if we wrote something.
// be sloppy about the ranges and flush any buffer it touches
// 扫描对象范围并发出脏块，返回值表示原先是否无需等待。
bool ObjectCacher::flush(Object *ob, loff_t offset, loff_t length,
                         ZTracer::Trace *trace)
{
  ceph_assert(trace != nullptr);
  ceph_assert(ceph_mutex_is_locked(lock));
  list<BufferHead*> blist;
  bool clean = true;
  ldout(cct, 10) << "flush " << *ob << " " << offset << "~" << length << dendl;
  // 起点落在块中间时连同该块一起处理，不拆分刷新。
  for (map<loff_t,BufferHead*>::const_iterator p = ob->data_lower_bound(offset);
       p != ob->data.end();
       ++p) {
    BufferHead *bh = p->second;
    ldout(cct, 20) << "flush  " << *bh << dendl;
    // 长度零不设上界，非零时起点恰等于右界的块仍会被检查。
    if (length && bh->start() > offset+length) {
      break;
    }
    // 已发出的写不重复提交，但仍使本次刷新需要等待。
    if (bh->is_tx()) {
      clean = false;
      continue;
    }
    // 其余非脏块没有写入工作。
    if (!bh->is_dirty()) {
      continue;
    }

    // 支持分散写时先收集同一对象的所有目标块。
    if (scattered_write)
      blist.push_back(bh);
    else
      // 单块后端在遍历时直接发出。
      bh_write(bh, *trace);
    clean = false;
  }
  // 仅在实际收集到脏块时才创建批量事务。
  if (scattered_write && !blist.empty())
    bh_write_scattered(blist);

  return clean;
}

// 在所有等待点登记后决定同步完成还是交给聚合回调。
bool ObjectCacher::_flush_set_finish(C_GatherBuilder *gather,
				     Context *onfinish)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 聚合器等所有子回调结束后报告首个负值，全部成功才报告零。
  if (gather->has_subs()) {
    gather->set_finisher(onfinish);
    // 所有子任务已建立，此时才允许汇合完成。
    gather->activate();
    return false;
  }

  ldout(cct, 10) << "flush_set has no dirty|tx bhs" << dendl;
  // 没有等待点也会当场调用完成回调。
  onfinish->complete(0);
  return true;
}

// flush.  non-blocking, takes callback.
// returns true if already flushed
// 以集合为边界扫描未完成写，每个涉及的对象只登记一次等待。
bool ObjectCacher::flush_set(ObjectSet *oset, Context *onfinish)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 即使集合为空也需要有效的完成接收者。
  ceph_assert(onfinish != NULL);
  // 空集合直接同步通知成功。
  if (oset->objects.empty()) {
    ldout(cct, 10) << "flush_set on " << oset << " dne" << dendl;
    onfinish->complete(0);
    return true;
  }

  ldout(cct, 10) << "flush_set " << oset << dendl;

  // we'll need to wait for all objects to flush!
  C_GatherBuilder gather(cct);
  // 同一对象的多个脏块或在写块共用一个等待目标。
  set<Object*> waitfor_commit;

  list<BufferHead*> blist;
  Object *last_ob = NULL;
  set<BufferHead*, BufferHead::ptr_lt>::const_iterator it, p, q;

  // Buffer heads in dirty_or_tx_bh are sorted in ObjectSet/Object/offset
  // order. But items in oset->objects are not sorted. So the iterator can
  // point to any buffer head in the ObjectSet
  // 用集合的首个对象构造查找键，它未必排在该集合最前。
  BufferHead key(*oset->objects.begin());
  // 从有序写集合定位分界点，再向两侧查齐同组块。
  it = dirty_or_tx_bh.lower_bound(&key);
  p = q = it;

  bool backwards = true;
  // 仅当分界点之前还有元素时才需要反向遍历。
  if (it != dirty_or_tx_bh.begin())
    --it;
  else
    backwards = false;

  // 正向从分界点开始，先保存后继再处理当前块。
  for (; p != dirty_or_tx_bh.end(); p = q) {
    ++q;
    BufferHead *bh = *p;
    // 排序先按集合分组，越界后不会再次遇到目标集合。
    if (bh->ob->oset != oset)
      break;
    // 在写块虽不重发，也要登记其对象以等待提交。
    waitfor_commit.insert(bh->ob);
    // 只有尚未下发的块才进入写批次。
    if (bh->is_dirty()) {
      if (scattered_write) {
	// 对象切换意味着上一批不能继续追加。
	if (last_ob != bh->ob) {
	  if (!blist.empty()) {
	    // 发出上一对象的批次后复用空列表。
	    bh_write_scattered(blist);
	    blist.clear();
	  }
	  last_ob = bh->ob;
	}
	// 正向扫描从尾部追加以保持偏移递增。
	blist.push_back(bh);
      } else {
	// 不支持批写时逐块下发，仍按对象汇合。
	bh_write(bh, {});
      }
    }
  }

  // 再补查分界点之前属于同一集合的块。
  if (backwards) {
    for(p = q = it; true; p = q) {
      // 提前记住前驱，抵达首元素时仍要处理本轮。
      if (q != dirty_or_tx_bh.begin())
	--q;
      else
	backwards = false;
      BufferHead *bh = *p;
      // 遇到另一个集合就已查完低地址一侧。
      if (bh->ob->oset != oset)
	break;
      // 两个方向命中的对象在同一等待集合中去重。
      waitfor_commit.insert(bh->ob);
      // 反向遇到 TX 同样只等待而不重发。
      if (bh->is_dirty()) {
	if (scattered_write) {
	  // 跨对象先发出上一个对象累积的离散区间。
	  if (last_ob != bh->ob) {
	    if (!blist.empty()) {
	      bh_write_scattered(blist);
	      blist.clear();
	    }
	    last_ob = bh->ob;
	  }
	  // 逆序遍历从头部插入，使批内仍按偏移递增。
	  blist.push_front(bh);
	} else {
	  // 单段写直接取得各自的提交编号。
	  bh_write(bh, {});
	}
      }
      // 首元素已处理，不能再向前移动。
      if (!backwards)
	break;
    }
  }

  // 扫描结束后补发最后一个对象尚未送出的批次。
  if (scattered_write && !blist.empty())
    bh_write_scattered(blist);

  // 所有写都已取得编号，再为每个对象选定等待目标。
  for (set<Object*>::iterator i = waitfor_commit.begin();
       i != waitfor_commit.end(); ++i) {
    Object *ob = *i;

    // we'll need to gather...
    ldout(cct, 10) << "flush_set " << oset << " will wait for ack tid "
		   << ob->last_write_tid << " on " << *ob << dendl;
    // 同对象按序回调，等最新编号可等到先前回调结束，但不会汇总先前编号的错误。
    ob->waitfor_commit[ob->last_write_tid].push_back(gather.new_sub());
  }

  // 统一处理无等待项的同步完成和多对象异步完成。
  return _flush_set_finish(&gather, onfinish);
}

// flush.  non-blocking, takes callback.
// returns true if already flushed
// 按调用方给出的对象区间刷新当前版本。
bool ObjectCacher::flush_set(ObjectSet *oset, vector<ObjectExtent>& exv,
			     ZTracer::Trace *trace, Context *onfinish)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ceph_assert(trace != nullptr);
  ceph_assert(onfinish != NULL);
  // 无对象时无需访问池索引，立即完成回调。
  if (oset->objects.empty()) {
    ldout(cct, 10) << "flush_set on " << oset << " dne" << dendl;
    onfinish->complete(0);
    return true;
  }

  ldout(cct, 10) << "flush_set " << oset << " on " << exv.size()
		 << " ObjectExtents" << dendl;

  // we'll need to wait for all objects to flush!
  C_GatherBuilder gather(cct);

  // 每段单独查找和刷新，即使多段落在同一对象上。
  for (vector<ObjectExtent>::iterator p = exv.begin();
       p != exv.end();
       ++p) {
    ObjectExtent &ex = *p;
    // 快照版本不会成为文件写回目标。
    sobject_t soid(ex.oid, CEPH_NOSNAP);
    // 只刷新已有对象，缺失时不为刷新创建条目。
    if (objects[oset->poolid].count(soid) == 0)
      continue;
    Object *ob = objects[oset->poolid][soid];

    ldout(cct, 20) << "flush_set " << oset << " ex " << ex << " ob " << soid
		   << " " << ob << dendl;

    // 发现旧的 TX 或新发出了写才需要等待。
    if (!flush(ob, ex.offset, ex.length, trace)) {
      // we'll need to gather...
      ldout(cct, 10) << "flush_set " << oset << " will wait for ack tid "
		     << ob->last_write_tid << " on " << *ob << dendl;
      // 等对象最新编号，即使本段只碰到较早的 TX，也可能等到范围外的写。
      ob->waitfor_commit[ob->last_write_tid].push_back(gather.new_sub());
    }
  }

  // 所有范围都检查完后再决定是否能立即返回成功。
  return _flush_set_finish(&gather, onfinish);
}

// flush all dirty data.  non-blocking, takes callback.
// returns true if already flushed
// 跨池扫描整个未完成写集合并汇总对象提交。
bool ObjectCacher::flush_all(Context *onfinish)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 即使没有脏块也会使用这个回调。
  ceph_assert(onfinish != NULL);

  ldout(cct, 10) << "flush_all " << dendl;

  // we'll need to wait for all objects to flush!
  C_GatherBuilder gather(cct);
  set<Object*> waitfor_commit;

  list<BufferHead*> blist;
  Object *last_ob = NULL;
  set<BufferHead*, BufferHead::ptr_lt>::iterator next, it;
  next = it = dirty_or_tx_bh.begin();
  // 依对象顺序扫描，预存后继以便切换当前块状态。
  while (it != dirty_or_tx_bh.end()) {
    ++next;
    BufferHead *bh = *it;
    // 所有在写块和待写块都要纳入对象等待集合。
    waitfor_commit.insert(bh->ob);

    // 只给待写块分配新事务。
    if (bh->is_dirty()) {
      if (scattered_write) {
	// 分散写不能跨对象，换对象时先提交上一批。
	if (last_ob != bh->ob) {
	  if (!blist.empty()) {
	    bh_write_scattered(blist);
	    // 旧批次已由回调保存范围，可以清空候选列表。
	    blist.clear();
	  }
	  last_ob = bh->ob;
	}
	// 同对象的各段按扫描顺序追加。
	blist.push_back(bh);
      } else {
	// 单段后端每块单独下发。
	bh_write(bh, {});
      }
    }

    it = next;
  }

  // 循环结束时最后一批没有下一对象触发提交，须在这里补发。
  if (scattered_write && !blist.empty())
    bh_write_scattered(blist);

  // 按已去重的对象逐一登记完成点。
  for (set<Object*>::iterator i = waitfor_commit.begin();
       i != waitfor_commit.end();
       ++i) {
    Object *ob = *i;

    // we'll need to gather...
    ldout(cct, 10) << "flush_all will wait for ack tid "
		   << ob->last_write_tid << " on " << *ob << dendl;
    // 同一对象只等最后一个事务的回调结果。
    ob->waitfor_commit[ob->last_write_tid].push_back(gather.new_sub());
  }

  // 汇合跨对象等待，空集合则直接完成。
  return _flush_set_finish(&gather, onfinish);
}

// 强制丢弃整组缓存，即使尚有脏数据也不会先刷新。
void ObjectCacher::purge_set(ObjectSet *oset)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 没有对象时无需清理或通知。
  if (oset->objects.empty()) {
    ldout(cct, 10) << "purge_set on " << oset << " dne" << dendl;
    return;
  }

  ldout(cct, 10) << "purge_set " << oset << dendl;
  // 保留清理前是否有未完成写，避免重复释放上层引用。
  const bool were_dirty = oset->dirty_or_tx > 0;

  // 对每个对象截去所有缓存区间，保留对象条目。
  for (xlist<Object*>::iterator i = oset->objects.begin();
       !i.end(); ++i) {
    Object *ob = *i;
	purge(ob);
  }

  // Although we have purged rather than flushed, caller should still
  // drop any resources associate with dirty data.
  // 在写块也已从缓存记账中移除，后端回调仍可能稍后到达。
  ceph_assert(oset->dirty_or_tx == 0);
  // 原先有脏数据才通知集合清空，这不代表写入成功。
  if (flush_set_callback && were_dirty) {
    flush_set_callback(flush_set_callback_arg, oset);
  }
}


// 仅释放允许丢弃的块，返回未释放区间的总字节数。
loff_t ObjectCacher::release(Object *ob)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  list<BufferHead*> clean;
  loff_t o_unclean = 0;

  // 先分类再删除，避免修改正在遍历的区间表。
  for (map<loff_t,BufferHead*>::iterator p = ob->data.begin();
       p != ob->data.end();
       ++p) {
    BufferHead *bh = p->second;
    // 干净数据、零块和错误记录都可重新获取。
    if (bh->is_clean() || bh->is_zero() || bh->is_error())
      clean.push_back(bh);
    else
      // 包括在读块在内的其他状态均计入保留量。
      o_unclean += bh->length();
  }

  // 逐块解除映射和记账，再释放块内存。
  for (list<BufferHead*>::iterator p = clean.begin();
       p != clean.end();
       ++p) {
    bh_remove(ob, *p);
    delete *p;
  }

  // 当区间表已空且没有固定引用时连对象也一起关闭。
  if (ob->can_close()) {
    ldout(cct, 10) << "release trimming " << *ob << dendl;
    close_object(ob);
    ceph_assert(o_unclean == 0);
    return 0;
  }

  // 保留下来的对象不能再依赖释放前的完整性判断。
  if (ob->complete) {
    ldout(cct, 10) << "release clearing complete on " << *ob << dendl;
    ob->complete = false;
  }
  // 同时撤销不存在记录，让下次访问重新验证。
  if (!ob->exists) {
    ldout(cct, 10) << "release setting exists on " << *ob << dendl;
    ob->exists = true;
  }

  return o_unclean;
}

// 尝试释放一个集合的可回收内容并汇总未释放量。
loff_t ObjectCacher::release_set(ObjectSet *oset)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // return # bytes not clean (and thus not released).
  loff_t unclean = 0;

  // 空集合没有残留字节。
  if (oset->objects.empty()) {
    ldout(cct, 10) << "release_set on " << oset << " dne" << dendl;
    return 0;
  }

  ldout(cct, 10) << "release_set " << oset << dendl;

  xlist<Object*>::iterator q;
  // 逐对象释放，当前节点可能随空对象关闭而消失。
  for (xlist<Object*>::iterator p = oset->objects.begin();
       !p.end(); ) {
    // 在调用 release 前记下下一集合节点。
    q = p;
    ++q;
    Object *ob = *p;

    // 累加保留字节，返回零无需推断所有对象条目都已销毁。
    loff_t o_unclean = release(ob);
    unclean += o_unclean;

    if (o_unclean)
      ldout(cct, 10) << "release_set " << oset << " " << *ob
		     << " has " << o_unclean << " bytes left"
		     << dendl;
    p = q;
  }

  if (unclean) {
    ldout(cct, 10) << "release_set " << oset
		   << ", " << unclean << " bytes left" << dendl;
  }

  return unclean;
}


// 跨所有池执行同样的选择性释放。
uint64_t ObjectCacher::release_all()
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 10) << "release_all" << dendl;
  uint64_t unclean = 0;

  auto i = objects.begin();
  // 按池遍历各自的对象版本索引。
  while (i != objects.end()) {
    auto p = i->begin();
    // 先取后继以允许 release 删除当前哈希表项。
    while (p != i->end()) {
      auto n = p;
      ++n;

      Object *ob = p->second;

      // 只累计未能释放的字节，继续处理其余对象。
      loff_t o_unclean = release(ob);
      unclean += o_unclean;

      if (o_unclean)
	ldout(cct, 10) << "release_all " << *ob
		       << " has " << o_unclean << " bytes left"
		       << dendl;
    p = n;
    }
    ++i;
  }

  if (unclean) {
    ldout(cct, 10) << "release_all unclean " << unclean << " bytes left"
		   << dendl;
  }

  return unclean;
}

// 撤销集合中缓存的缺失结论，同时标记已发出的读。
void ObjectCacher::clear_nonexistence(ObjectSet *oset)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 10) << "clear_nonexistence() " << oset << dendl;

  // 在同一把锁内遍历，避免新读插入到本轮失效过程。
  for (xlist<Object*>::iterator p = oset->objects.begin();
       !p.end(); ++p) {
    Object *ob = *p;
    // 曾判定不存在的对象恢复为待确认状态。
    if (!ob->exists) {
      ldout(cct, 10) << " setting exists and complete on " << *ob << dendl;
      ob->exists = true;
      ob->complete = false;
    }
    // 即便尚未缓存缺失结果，也要检查每个在途回调。
    for (xlist<C_ReadFinish*>::iterator q = ob->reads.begin();
	 !q.end(); ++q) {
      C_ReadFinish *comp = *q;
      // 只撤销这些旧请求的信任，之后创建的请求仍可接受缺失结果。
      comp->distrust_enoent();
    }
  }
}

/**
 * discard object extents from an ObjectSet by removing the objects in
 * exls from the in-memory oset.
 */
// 立即丢弃范围并检查集合是否因此变干净。
void ObjectCacher::discard_set(ObjectSet *oset, const vector<ObjectExtent>& exls)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 删除前记录是否有需要上层归还的写引用。
  bool was_dirty = oset->dirty_or_tx > 0;

  // 不传聚合器，因此不等已经发出的写。
  _discard(oset, exls, nullptr);
  // 仅处理集合状态变化，没有单独的调用方通知。
  _discard_finish(oset, was_dirty, nullptr);
}

/**
 * discard object extents from an ObjectSet by removing the objects in
 * exls from the in-memory oset. If the bh is in TX state, the discard
 * will wait for the write to commit prior to invoking on_finish.
 */
// 丢弃映射时收集涉及的在写事务，等它们返回后再通知。
void ObjectCacher::discard_writeback(ObjectSet *oset,
                                     const vector<ObjectExtent>& exls,
                                     Context* on_finish)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 在区间删除改变计数前保存集合原状态。
  bool was_dirty = oset->dirty_or_tx > 0;

  C_GatherBuilder gather(cct);
  // 每个被丢弃的 TX 片段可向聚合器登记一个等待点。
  _discard(oset, exls, &gather);

  // 找到在写区间时把收尾推迟到所有等待点都完成。
  if (gather.has_subs()) {
    // 记录本次丢弃是否使计数归零，避免后来的写改变这次判断。
    bool flushed = was_dirty && oset->dirty_or_tx == 0;
    gather.set_finisher(new LambdaContext(
      // 此处忽略聚合结果，只等待旧写结束。
      [this, oset, flushed, on_finish](int) {
	ceph_assert(ceph_mutex_is_locked(lock));
	// 在共享锁下按丢弃当时的状态通知上层释放引用。
	if (flushed && flush_set_callback)
	  flush_set_callback(flush_set_callback_arg, oset);
	// 调用方若提供回调，收到的是丢弃完成的零值。
	if (on_finish)
	  on_finish->complete(0);
      }));
    // 激活后由聚合回调接管，不能再走同步收尾。
    gather.activate();
    return;
  }

  // 未碰到在途写时立即检查并通知。
  _discard_finish(oset, was_dirty, on_finish);
}

// 将失效范围分派给集合内已缓存的当前对象。
void ObjectCacher::_discard(ObjectSet *oset, const vector<ObjectExtent>& exls,
                            C_GatherBuilder* gather)
{
  // 空集合无需访问池索引。
  if (oset->objects.empty()) {
    ldout(cct, 10) << __func__ << " on " << oset << " dne" << dendl;
    return;
  }

  ldout(cct, 10) << __func__ << " " << oset << dendl;

  // 按传入对象区间逐个失效，保留范围外的数据。
  for (auto& ex : exls) {
    ldout(cct, 10) << __func__ << " " << oset << " ex " << ex << dendl;
    // 只丢弃当前版本，其他快照仍保留。
    sobject_t soid(ex.oid, CEPH_NOSNAP);
    // 无缓存条目时跳过，避免仅为丢弃创建对象。
    if (objects[oset->poolid].count(soid) == 0)
      continue;
    Object *ob = objects[oset->poolid][soid];

    // 把可选聚合器传给对象以决定是否等待旧写。
    ob->discard(ex.offset, ex.length, gather);
  }
}

// 完成无需等候在途事务的丢弃。
void ObjectCacher::_discard_finish(ObjectSet *oset, bool was_dirty,
                                   Context* on_finish)
{
  ceph_assert(ceph_mutex_is_locked(lock));

  // did we truncate off dirty data?
  // 仅本次操作使整组未完成字节归零时才回调。
  if (flush_set_callback && was_dirty && oset->dirty_or_tx == 0) {
    flush_set_callback(flush_set_callback_arg, oset);
  }

  // notify that in-flight writeback has completed
  // 集合通知之后再向可选的请求回调报告完成。
  if (on_finish != nullptr) {
    on_finish->complete(0);
  }
}

void ObjectCacher::verify_stats() const
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 10) << "verify_stats" << dendl;

  loff_t clean = 0, zero = 0, dirty = 0, rx = 0, tx = 0, missing = 0,
    error = 0;
  for (auto i = objects.cbegin(); i != objects.cend(); ++i) {
    for (auto p = i->cbegin(); p != i->cend(); ++p) {
      Object *ob = p->second;
      for (map<loff_t, BufferHead*>::const_iterator q = ob->data.begin();
	   q != ob->data.end();
	  ++q) {
	BufferHead *bh = q->second;
	switch (bh->get_state()) {
	case BufferHead::STATE_MISSING:
	  missing += bh->length();
	  break;
	case BufferHead::STATE_CLEAN:
	  clean += bh->length();
	  break;
	case BufferHead::STATE_ZERO:
	  zero += bh->length();
	  break;
	case BufferHead::STATE_DIRTY:
	  dirty += bh->length();
	  break;
	case BufferHead::STATE_TX:
	  tx += bh->length();
	  break;
	case BufferHead::STATE_RX:
	  rx += bh->length();
	  break;
	case BufferHead::STATE_ERROR:
	  error += bh->length();
	  break;
	default:
	  ceph_abort();
	}
      }
    }
  }

  ldout(cct, 10) << " clean " << clean << " rx " << rx << " tx " << tx
		 << " dirty " << dirty << " missing " << missing
		 << " error " << error << dendl;
  ceph_assert(clean == stat_clean);
  ceph_assert(rx == stat_rx);
  ceph_assert(tx == stat_tx);
  ceph_assert(dirty == stat_dirty);
  ceph_assert(missing == stat_missing);
  ceph_assert(zero == stat_zero);
  ceph_assert(error == stat_error);
}

// 按块的当前状态和逻辑长度入账，调用时须持有共享锁。
void ObjectCacher::bh_stat_add(BufferHead *bh)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 各状态互斥，零块和缺失块也按覆盖长度计数。
  switch (bh->get_state()) {
  case BufferHead::STATE_MISSING:
    stat_missing += bh->length();
    break;
  case BufferHead::STATE_CLEAN:
    stat_clean += bh->length();
    break;
  case BufferHead::STATE_ZERO:
    stat_zero += bh->length();
    break;
  case BufferHead::STATE_DIRTY:
    // 脏字节同时计入全局、对象和所属集合。
    stat_dirty += bh->length();
    bh->ob->dirty_or_tx += bh->length();
    bh->ob->oset->dirty_or_tx += bh->length();
    break;
  case BufferHead::STATE_TX:
    // 已发写单列为 TX，但仍占用对象和集合的未完成额度。
    stat_tx += bh->length();
    bh->ob->dirty_or_tx += bh->length();
    bh->ob->oset->dirty_or_tx += bh->length();
    break;
  case BufferHead::STATE_RX:
    // 在读量决定后续缺块能否立即下发。
    stat_rx += bh->length();
    break;
  case BufferHead::STATE_ERROR:
    stat_error += bh->length();
    break;
  default:
    ceph_abort_msg("bh_stat_add: invalid bufferhead state");
  }
  // 状态切换在新账建立后唤醒等待写者重新检查预算。
  if (get_stat_dirty_waiting() > 0)
    stat_cond.notify_all();
}

// 依据旧状态和原长度扣账，必须早于修改状态或边界。
void ObjectCacher::bh_stat_sub(BufferHead *bh)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 每个分支与入账路径对应，保证拆分合并不重复统计。
  switch (bh->get_state()) {
  case BufferHead::STATE_MISSING:
    stat_missing -= bh->length();
    break;
  case BufferHead::STATE_CLEAN:
    stat_clean -= bh->length();
    break;
  case BufferHead::STATE_ZERO:
    stat_zero -= bh->length();
    break;
  case BufferHead::STATE_DIRTY:
    // 移除待写字节时同步减少对象和集合计数。
    stat_dirty -= bh->length();
    bh->ob->dirty_or_tx -= bh->length();
    bh->ob->oset->dirty_or_tx -= bh->length();
    break;
  case BufferHead::STATE_TX:
    // 离开在写状态也须扣掉两级未完成字节。
    stat_tx -= bh->length();
    bh->ob->dirty_or_tx -= bh->length();
    bh->ob->oset->dirty_or_tx -= bh->length();
    break;
  case BufferHead::STATE_RX:
    // 读入结束或占位被移除时归还相应读预算。
    stat_rx -= bh->length();
    break;
  case BufferHead::STATE_ERROR:
    stat_error -= bh->length();
    break;
  default:
    ceph_abort_msg("bh_stat_sub: invalid bufferhead state");
  }
}

// 在同一临界区维护块状态、淘汰链、未完成写索引和字节统计。
void ObjectCacher::bh_set_state(BufferHead *bh, int s)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  int state = bh->get_state();
  // move between lru lists?
  // 只有新进入 DIRTY 的块才迁到专用脏链。
  if (s == BufferHead::STATE_DIRTY && state != BufferHead::STATE_DIRTY) {
    bh_lru_rest.lru_remove(bh);
    bh_lru_dirty.lru_insert_top(bh);
  } else if (s != BufferHead::STATE_DIRTY &&state == BufferHead::STATE_DIRTY) {
    // 离开 DIRTY 即进入普通链，包括仍被固定的 TX。
    bh_lru_dirty.lru_remove(bh);
    // 整块允许放弃时插入低优先级端，否则保留在前端。
    if (bh->get_dontneed())
      bh_lru_rest.lru_insert_bot(bh);
    else
      bh_lru_rest.lru_insert_top(bh);
  }

  // 首次进入待写或在写状态时才加入有序集合。
  if ((s == BufferHead::STATE_TX ||
       s == BufferHead::STATE_DIRTY) &&
      state != BufferHead::STATE_TX &&
      state != BufferHead::STATE_DIRTY) {
    dirty_or_tx_bh.insert(bh);
  } else if ((state == BufferHead::STATE_TX ||
	      state == BufferHead::STATE_DIRTY) &&
	     s != BufferHead::STATE_TX &&
	     s != BufferHead::STATE_DIRTY) {
    // DIRTY 与 TX 互转不改集合成员，离开两者才删除。
    dirty_or_tx_bh.erase(bh);
  }

  // 旧错误随错误态退出而失效，不能传给下一次读。
  if (s != BufferHead::STATE_ERROR &&
      state == BufferHead::STATE_ERROR) {
    bh->error = 0;
  }

  // set state
  // 先按旧状态扣账，再切换在途引用并按新状态加账。
  bh_stat_sub(bh);
  bh->set_state(s);
  bh_stat_add(bh);
}

// 新块加入对象映射时同时建立淘汰和回写索引。
void ObjectCacher::bh_add(Object *ob, BufferHead *bh)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 30) << "bh_add " << *ob << " " << *bh << dendl;
  // 对象从空表变成非空时会取得一份固定引用。
  ob->add_bh(bh);
  // 新脏块既参与后台选取，也参与按集合刷新。
  if (bh->is_dirty()) {
    bh_lru_dirty.lru_insert_top(bh);
    dirty_or_tx_bh.insert(bh);
  } else {
    // 普通链按继承的放弃提示决定插入端。
    if (bh->get_dontneed())
      bh_lru_rest.lru_insert_bot(bh);
    else
      bh_lru_rest.lru_insert_top(bh);
  }

  // 分裂得到的 TX 块虽在普通链，仍须能被刷新找到。
  if (bh->is_tx()) {
    dirty_or_tx_bh.insert(bh);
  }
  // 所有索引就绪后再按片段长度增加相应统计。
  bh_stat_add(bh);
}

// 从缓存索引解除一个块，调用者仍负责释放块本身。
void ObjectCacher::bh_remove(Object *ob, BufferHead *bh)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // 摘除前必须已经转移日志归属或通知后端覆盖。
  ceph_assert(bh->get_journal_tid() == 0);
  ldout(cct, 30) << "bh_remove " << *ob << " " << *bh << dendl;
  // 从对象区间表删除，最后一块会归还对象引用。
  ob->remove_bh(bh);
  // 脏块同时退出待写链和未完成写集合。
  if (bh->is_dirty()) {
    bh_lru_dirty.lru_remove(bh);
    dirty_or_tx_bh.erase(bh);
  } else {
    // 其余状态都从普通链摘除。
    bh_lru_rest.lru_remove(bh);
  }

  // 在写块还须从按对象排列的写集合中移除。
  if (bh->is_tx()) {
    dirty_or_tx_bh.erase(bh);
  }
  // 按删除前的状态归还字节预算。
  bh_stat_sub(bh);
  // 删除没有后续入账步骤，因此在此直接通知阻塞写者。
  if (get_stat_dirty_waiting() > 0)
    stat_cond.notify_all();
}

