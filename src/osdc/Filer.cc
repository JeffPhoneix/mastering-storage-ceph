// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "Filer.h"
#include "Objecter.h"
#include "Striper.h"

#include <algorithm>
#include "osd/OSDMap.h"
#include "Striper.h"

#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDMap.h"

#include "msg/Messenger.h"

#include "include/Context.h"

#include "common/Finisher.h"
#include "common/config.h"

#define dout_subsys ceph_subsys_filer
#undef dout_prefix
#define dout_prefix *_dout << objecter->messenger->get_myname() << ".filer "

using std::hex;
using std::dec;
using std::vector;

// 沿用 Objecter 的配置，完成队列由构造方提供。
Filer::Filer(Objecter *o, Finisher *f) : cct(o->cct), objecter(o), finisher(f) {}

// 直接查询对象层活动状态，Filer 没有单独的缓存计数。
bool Filer::is_active() {
  return objecter->is_active(); // || (oc && oc->is_active());
}

// 日志读取等无需截断序号的请求从这里进入。
void Filer::read(inodeno_t ino,
		 const file_layout_t *layout,
		 snapid_t snap,
		 uint64_t offset,
		 uint64_t len,
		 ceph::buffer::list *bl,   // ptr to data
		 int flags,
		 Context *onfinish,
		 int op_flags) {
  // 当前版本用非零的 CEPH_NOSNAP 表示，零不是有效读视图。
  ceph_assert(snap);  // (until there is a non-NOSNAP write)
  std::vector<ObjectExtent> extents;
  // 将文件字节范围按对象归并，记录每段对应的缓冲区位置。
  Striper::file_to_extents(cct, ino, layout, offset, len, 0, extents);
  // 交由对象层按快照读取并重组，分别传递请求标志与操作标志。
  objecter->sg_read(extents, snap, bl, flags, onfinish, op_flags);
}

// Client 的同步读在此带入 inode 上记录的截断信息。
void Filer::read_trunc(inodeno_t ino,
		       const file_layout_t *layout,
		       snapid_t snap,
		       uint64_t offset,
		       uint64_t len,
		       ceph::buffer::list *bl, // ptr to data
		       int flags,
		       uint64_t truncate_size,
		       __u32 truncate_seq,
		       Context *onfinish,
		       int op_flags) {
  // 快照读和当前版本读都必须明确指定视图。
  ceph_assert(snap);  // (until there is a non-NOSNAP write)
  std::vector<ObjectExtent> extents;
  // 将文件截断点折算到各对象，不能直接拿文件偏移裁剪对象。
  Striper::file_to_extents(cct, ino, layout, offset, len, truncate_size,
			   extents);
  // 单段直接转交回调，多段由 C_SGRead 汇合并按组装后的长度完成。
  objecter->sg_read_trunc(extents, snap, bl, flags,
			  truncate_size, truncate_seq, onfinish, op_flags);
}

// 把不带截断序号的文件写映射成一个或多个对象写。
void Filer::write(inodeno_t ino,
		  const file_layout_t *layout,
		  const SnapContext& snapc,
		  uint64_t offset,
		  uint64_t len,
		  ceph::buffer::list& bl,
		  ceph::real_time mtime,
		  int flags,
		  Context *oncommit,
		  int op_flags) {
  std::vector<ObjectExtent> extents;
  // 映射时传零，各对象的缓冲区片段仍保留输入位置。
  Striper::file_to_extents(cct, ino, layout, offset, len, 0, extents);
  // Objecter 依照片段取数，各对象共享写快照上下文和修改时间。
  objecter->sg_write(extents, snapc, bl, mtime, flags, oncommit, op_flags);
}

// 非缓冲写从此处提交，Client 通过 iofinish 获知完成。
void Filer::write_trunc(inodeno_t ino,
			const file_layout_t *layout,
			const SnapContext& snapc,
			uint64_t offset,
			uint64_t len,
			ceph::buffer::list& bl,
			ceph::real_time mtime,
			int flags,
			uint64_t truncate_size,
			__u32 truncate_seq,
			Context *oncommit,
			int op_flags) {
  std::vector<ObjectExtent> extents;
  // 同一文件截断位置在不同对象中可能对应零、部分长度或整个对象。
  Striper::file_to_extents(cct, ino, layout, offset, len, truncate_size,
			   extents);
  // 对象写使用各段的局部截断点和共同序号，多段提交由下层汇合。
  objecter->sg_write_trunc(extents, snapc, bl, mtime, flags,
			   truncate_size, truncate_seq, oncommit, op_flags);
}

// 把清零范围分成可整对象删除和必须保留对象的部分。
void Filer::zero(inodeno_t ino,
		 const file_layout_t *layout,
		 const SnapContext& snapc,
		 uint64_t offset,
		 uint64_t len,
		 ceph::real_time mtime,
		 int flags,
		 bool keep_first,
		 Context *oncommit) {
  std::vector<ObjectExtent> extents;
  // 先合并同一对象上的条带，才能判断是否完整覆盖。
  Striper::file_to_extents(cct, ino, layout, offset, len, 0, extents);
  // 单对象直接使用上层回调，省去汇合步骤。
  if (extents.size() == 1) {
    // 只有从头覆盖整个对象且无需保护零号对象时才允许删除。
    if (extents[0].offset == 0 && extents[0].length == layout->object_size
	&& (!keep_first || extents[0].objectno != 0))
      // 删除后该对象对应的文件范围成为空洞。
      objecter->remove(extents[0].oid, extents[0].oloc,
		       snapc, mtime, flags, oncommit);
    else
      // 部分覆盖或需保留零号对象时只修改指定字节。
      objecter->zero(extents[0].oid, extents[0].oloc, extents[0].offset,
		     extents[0].length, snapc, mtime, flags, oncommit);
  } else {
    // 多对象共享一个完成点，仅在上层要求通知时创建子回调。
    C_GatherBuilder gcom(cct, oncommit);
    // 每段独立判断覆盖程度，同一批可以同时有删除和清零。
    for (auto p = extents.begin(); p != extents.end(); ++p) {
      // 保留选项按文件对象编号判断，与本批遍历顺序无关。
      if (p->offset == 0 && p->length == layout->object_size &&
	  (!keep_first || p->objectno != 0))
	// 完整覆盖的普通对象直接提交删除。
	objecter->remove(p->oid, p->oloc,
			 snapc, mtime, flags,
			 oncommit ? gcom.new_sub():0);
      else
	// 其余对象只清零段内数据，保留范围外字节。
	objecter->zero(p->oid, p->oloc, p->offset, p->length,
		       snapc, mtime, flags,
		       oncommit ? gcom.new_sub():0);
    }
    // 全部子回调登记后才允许汇合完成，兼容提前返回的应答。
    gcom.activate();
  }
}

// 每个对象的 stat 将结果写入独立回调，再汇入共享探测状态。
class Filer::C_Probe : public Context {
public:
  // 借用发起方以继续下一轮探测。
  Filer *filer;
  // 同一窗口的所有回调共享此指针。
  Probe *probe;
  // 用对象名匹配返回值，避免依赖完成次序。
  object_t oid;
  // 接收对象字节数，缺失时保持零。
  uint64_t size;
  // 接收该对象的修改时间。
  ceph::real_time mtime;
  // 保留对象身份并为缺失对象预置空长度。
  C_Probe(Filer *f, Probe *p, object_t o) : filer(f), probe(p), oid(o),
					    size(0) {}
  // 将单个对象的状态转换成一次探测进度更新。
  void finish(int r) override {
    // 文件可以有空洞，查无对象按零长度参与判断。
    if (r == -ENOENT) {
      r = 0;
      ceph_assert(size == 0);
    }

    bool probe_complete;
    {
      // 错误记录和移除待回对象必须在同一临界区完成。
      Probe::unique_lock pl(probe->lock);
      // 保留最近一次非零错误，后续成功不会清除它。
      if (r != 0) {
	probe->err = r;
      }

      // 即使出错也要收齐本轮回调，才能安全释放共享状态。
      probe_complete = filer->_probed(probe, oid, size, mtime, pl);
      // 等待、续发和终止三条路径都应已释放探测锁。
      ceph_assert(!pl.owns_lock());
    }
    // 只有判定本次探测结束的回调可以通知并回收。
    if (probe_complete) {
      // 锁外通知调用者，出错时不能依赖大小或时间输出。
      probe->onfinish->complete(probe->err);
      // 所有 stat 都已返回，此后无人再使用该状态。
      delete probe;
    }
  }
};

// 为实时时钟输出建立独立的异步探测状态。
int Filer::probe(inodeno_t ino,
		 const file_layout_t *layout,
		 snapid_t snapid,
		 uint64_t start_from,
		 uint64_t *end, // LB, when !fwd
		 ceph::real_time *pmtime,
		 bool fwd,
		 int flags,
		 Context *onfinish)
{
  ldout(cct, 10) << "probe " << (fwd ? "fwd ":"bwd ")
	   << hex << ino << dec
	   << " starting from " << start_from
	   << dendl;

  // 要求有效快照号或当前版本标记。
  ceph_assert(snapid);  // (until there is a non-NOSNAP write)

  // 复制布局并保存输出地址，调用者需保持输出有效。
  Probe *probe = new Probe(ino, *layout, snapid, start_from, end, pmtime,
			   flags, fwd, onfinish);

  // 统一计算首轮区间并移交给对象回调。
  return probe_impl(probe, layout, start_from, end);
}

// 旧时间接口复用同一套探测流程。
int Filer::probe(inodeno_t ino,
		 const file_layout_t *layout,
		 snapid_t snapid,
		 uint64_t start_from,
		 uint64_t *end, // LB, when !fwd
		 utime_t *pmtime,
		 bool fwd,
		 int flags,
		 Context *onfinish)
{
  ldout(cct, 10) << "probe " << (fwd ? "fwd ":"bwd ")
	   << hex << ino << dec
	   << " starting from " << start_from
	   << dendl;

  // 时间类型不改变对快照视图的要求。
  ceph_assert(snapid);  // (until there is a non-NOSNAP write)

  // 绑定旧时间输出，汇合时再转换时间精度。
  Probe *probe = new Probe(ino, *layout, snapid, start_from, end, pmtime,
			   flags, fwd, onfinish);
  // 首轮启动结果与最终探测结果分别返回。
  return probe_impl(probe, layout, start_from, end);
}

// 按对象组周期确定首次查询的文件字节区间。
int Filer::probe_impl(Probe* probe, const file_layout_t *layout,
		      uint64_t start_from, uint64_t *end) // LB, when !fwd
{
  // period (bytes before we jump unto a new set of object(s))
  // 一个周期覆盖同组各对象容纳的全部文件字节。
  uint64_t period = layout->get_period();

  // start with 1+ periods.
  // 对齐起点默认探测一个周期。
  probe->probing_len = period;
  // 日志正向查尾从已知位置向后读。
  if (probe->fwd) {
    // 起点未对齐时先覆盖本周期剩余部分，再覆盖一个完整周期。
    if (start_from % period)
      probe->probing_len += period - (start_from % period);
  } else {
    // 逆向起点必须高于传入下界，这里只校验初值。
    ceph_assert(start_from > *end);
    // 未对齐时首轮仅取当前周期起点到给定位置的部分。
    if (start_from % period)
      probe->probing_len -= period - (start_from % period);
    // 将逆向的右端位置换成映射所需的左端位置。
    probe->probing_off -= probe->probing_len;
  }

  // 统一按持锁约定进入首轮和后续轮次。
  Probe::unique_lock pl(probe->lock);
  // 登记待回对象后由内部解锁并发出 stat。
  _probe(probe, pl);
  ceph_assert(!pl.owns_lock());

  // 返回零表示启动完成，结果稍后通过 onfinish 交付。
  return 0;
}



/**
 * probe->lock must be initially locked, this function will release it
 */
// 在允许任何回调推进窗口之前，先登记完整的一轮查询。
void Filer::_probe(Probe *probe, Probe::unique_lock& pl)
{
  // 必须持有当前探测自己的锁才能替换窗口。
  ceph_assert(pl.owns_lock() && pl.mutex() == &probe->lock);

  ldout(cct, 10) << "_probe " << hex << probe->ino << dec
		 << " " << probe->probing_off << "~" << probe->probing_len
		 << dendl;

  // map range onto objects
  // 清除上一轮对象结果，保留跨轮的最大时间和已找到的大小。
  probe->known_size.clear();
  probe->probing.clear();
  // 展开窗口并保存缓冲区映射，稍后用它反推文件尾。
  Striper::file_to_extents(cct, probe->ino, &probe->layout, probe->probing_off,
			   probe->probing_len, 0, probe->probing);

  // 单独保存发出请求所需的段，解锁后不再遍历共享向量。
  std::vector<ObjectExtent> stat_extents;
  // 每个对象只登记一次，防止先回来的结果提前触发下一轮。
  for (auto p = probe->probing.begin(); p != probe->probing.end(); ++p) {
    ldout(cct, 10) << "_probe  probing " << p->oid << dendl;
    // 用集合记录尚未返回的对象名。
    probe->ops.insert(p->oid);
    // 复制对象定位信息供锁外提交。
    stat_extents.push_back(*p);
  }

  // 放锁后才进入 Objecter，使应答能够重新取得探测锁。
  pl.unlock();
  // 为本轮每个对象查询同一快照的大小和时间。
  for (std::vector<ObjectExtent>::iterator i = stat_extents.begin();
       i != stat_extents.end(); ++i) {
    // 为 stat 输出分配跨异步边界有效的存储。
    C_Probe *c = new C_Probe(this, probe, i->oid);
    // 请求按读写顺序执行，并将应答转到 Finisher 上汇合。
    objecter->stat(i->oid, i->oloc, probe->snapid, &c->size, &c->mtime,
		   probe->flags | CEPH_OSD_FLAG_RWORDERED,
		   new C_OnFinisher(c, finisher));
  }
}

/**
 * probe->lock must be initially held, and will be released by this function.
 *
 * @return true if probe is complete and Probe object may be freed.
 */
// 最后一个对象返回后才按布局顺序查尾，返回真表示不再续发。
bool Filer::_probed(Probe *probe, const object_t& oid, uint64_t size,
		    ceph::real_time mtime, Probe::unique_lock& pl)
{
  // 持锁方独占本轮结果和窗口推进权。
  ceph_assert(pl.owns_lock() && pl.mutex() == &probe->lock);

  ldout(cct, 10) << "_probed " << probe->ino << " object " << oid
	   << " has size " << size << " mtime " << mtime << dendl;

  // 对象长度仅对本轮有效，时间最大值则跨轮累积。
  probe->known_size[oid] = size;
  // 较早的时间不能覆盖已见到的较新修改。
  if (mtime > probe->max_mtime)
    probe->max_mtime = mtime;

  // 每次应答都必须对应一个尚未消费的对象。
  ceph_assert(probe->ops.count(oid));
  // 在判断是否收齐之前注销当前对象。
  probe->ops.erase(oid);

  // 仍有查询在途时交还锁，其他回调负责继续。
  if (!probe->ops.empty()) {
    pl.unlock();
    return false;  // waiting for more!
  }

  // 本轮错误优先于大小判断，避免把失败当作文件尾。
  if (probe->err) { // we hit an error, propagate back up
    pl.unlock();
    return true;
  }

  // analyze!
  uint64_t end = 0;

  // 逆向先检查高编号对象，正向沿用映射次序。
  if (!probe->fwd) {
    std::reverse(probe->probing.begin(), probe->probing.end());
  }

  // 按方向跳过不提供边界的对象，停在首个候选处。
  for (auto p = probe->probing.begin(); p != probe->probing.end(); ++p) {
    // 预期长度是对象内区间右端，包含窗口之前的对象前缀。
    uint64_t shouldbe = p->length + p->offset;
    ldout(cct, 10) << "_probed  " << probe->ino << " object " << hex
		   << p->oid << dec << " should be " << shouldbe
		   << ", actual is " << probe->known_size[p->oid]
		   << dendl;

    // 已经找到大小时仅利用本轮汇总的修改时间。
    if (!probe->found_size) {
      // 查尾假定实际对象没有超出本次映射的右端。
      ceph_assert(probe->known_size[p->oid] <= shouldbe);

      // 正向跳过已填满的段，逆向仅在尚未到文件起点时跳过空对象。
      if ((probe->fwd && probe->known_size[p->oid] == shouldbe) ||
	  (!probe->fwd && probe->known_size[p->oid] == 0 &&
	   probe->probing_off > 0))
	continue;  // keep going

      // aha, we found the end!
      // calc offset into buffer_extent to get distance from probe->from.
      // 扣去对象内前缀，得到需在本次缓冲区片段中定位的字节数。
      uint64_t oleft = probe->known_size[p->oid] - p->offset;
      // 同一对象可对应多个不连续的文件片段，逐段消耗剩余长度。
      for (auto i = p->buffer_extents.begin();
	   i != p->buffer_extents.end();
	   ++i) {
	// 恰好落在片段右端也归当前片段，避免跨过中间其他对象的数据。
	if (oleft <= (uint64_t)i->second) {
	  // 窗口起点加片段相对偏移和段内余量，恢复绝对文件位置。
	  end = probe->probing_off + i->first + oleft;
	  ldout(cct, 10) << "_probed  end is in buffer_extent " << i->first
			 << "~" << i->second << " off " << oleft
			 << ", from was " << probe->probing_off << ", end is "
			 << end << dendl;

	  // 标记已定位，后续窗口不再重新寻找大小。
	  probe->found_size = true;
	  ldout(cct, 10) << "_probed found size at " << end << dendl;
	  // 先写回文件尾，调用者仍需等最终通知。
	  *probe->psize = end;

	  // 无需修改时间时立即退出片段遍历。
	  if (!probe->pmtime &&
	      !probe->pumtime)  // stop if we don't need mtime too
	    break;
	}
	// 从余量中扣除本片段长度，继续检查下一片段。
	oleft -= i->second;
      }
    }
    // 已检查候选对象，本轮不再改选其他对象。
    break;
  }

  // 未找到大小就续探，要求时间且窗口起点非零时也会续探。
  if (!probe->found_size || (probe->probing_off && (probe->pmtime ||
						    probe->pumtime))) {
    // keep probing!
    ldout(cct, 10) << "_probed probing further" << dendl;

    // 首轮之后每次移动一个完整对象组。
    uint64_t period = probe->layout.get_period();
    // 正向从上一窗口的右端接着查。
    if (probe->fwd) {
      probe->probing_off += probe->probing_len;
      // 首轮补齐后下一起点应落在周期边界。
      ceph_assert(probe->probing_off % period == 0);
      probe->probing_len = period;
    } else {
      // previous period.
      // 逆向窗口左端应已对齐，可向前退一个周期。
      ceph_assert(probe->probing_off % period == 0);
      probe->probing_len = period;
      probe->probing_off -= period;
    }
    // 沿用当前锁登记新窗口，下一轮回调接管结束责任。
    _probe(probe, pl);
    ceph_assert(!pl.owns_lock());
    return false;
  // 实时时钟接口直接接收累计最大值。
  } else if (probe->pmtime) {
    ldout(cct, 10) << "_probed found mtime " << probe->max_mtime << dendl;
    *probe->pmtime = probe->max_mtime;
  // 旧接口只在探测结束时转换一次时间。
  } else if (probe->pumtime) {
    ldout(cct, 10) << "_probed found mtime " << probe->max_mtime << dendl;
    *probe->pumtime = ceph::real_clock::to_ceph_timespec(probe->max_mtime);
  }
  // done!
  // 先释放锁，再允许外层回调通知并销毁锁所在的状态。
  pl.unlock();
  return true;
}


// -----------------------

// 多对象删除共享一个待发区间和一组在途计数。
struct PurgeRange {
  // 每批领取对象和每次完成记账共用这把锁，避免重复领取。
  std::mutex lock;
  // 固定作用域的删除状态锁类型。
  typedef std::lock_guard<std::mutex> lock_guard;
  // 允许发出删除前主动释放状态锁。
  typedef std::unique_lock<std::mutex> unique_lock;
  // 与递增对象号一起确定待删对象名。
  inodeno_t ino;
  // 保存池和命名空间等定位信息。
  file_layout_t layout;
  // 各批删除沿用发起时的快照上下文。
  SnapContext snapc;
  // 下一个对象号与剩余对象数，单位均为对象。
  uint64_t first, num;
  // 所有删除共用调用方指定的修改时间。
  ceph::real_time mtime;
  // 各对象删除的请求标志。
  int flags;
  // 待发和在途都清零后通知一次。
  Context *oncommit;
  // 包含锁内已领取但尚未实际发出的对象。
  int uncommitted;
  // 保留最近一次非缺失错误，初始为成功。
  int err = 0;
  // 复制异步批次所需参数，尚未领取任何对象。
  PurgeRange(inodeno_t i, const file_layout_t& l, const SnapContext& sc,
	     uint64_t fo, uint64_t no, ceph::real_time t, int fl,
	     Context *fin)
    : ino(i), layout(l), snapc(sc), first(fo), num(no), mtime(t), flags(fl),
      oncommit(fin), uncommitted(0) {}
};

// 按对象编号连续删除，单对象无需维护批次。
int Filer::purge_range(inodeno_t ino,
		       const file_layout_t *layout,
		       const SnapContext& snapc,
		       uint64_t first_obj, uint64_t num_obj,
		       ceph::real_time mtime,
		       int flags,
		       Context *oncommit)
{
  // 空范围不符合此接口的调用约定。
  ceph_assert(num_obj > 0);

  // single object?  easy!
  // 单对象直接转交结果，不经过批量路径的缺失错误过滤。
  if (num_obj == 1) {
    // 从文件编号和起始对象号构造唯一对象名。
    object_t oid = file_object_t(ino, first_obj);
    // 使用布局指定的池和命名空间。
    object_locator_t oloc = OSDMap::file_to_object_locator(*layout);
    ldout(cct, 10) << "purge_range removing " << oid << dendl;
    // 直接把提交回调交给 Objecter。
    objecter->remove(oid, oloc, snapc, mtime, flags, oncommit);
    return 0;
  }

  // 多对象在堆上保留跨批次游标。
  PurgeRange *pr = new PurgeRange(ino, *layout, snapc, first_obj,
				  num_obj, mtime, flags, oncommit);

  // 首次没有完成项或错误，按可用名额发出首批。
  _do_purge_range(pr, 0, 0);
  return 0;
}

// 每次删除完成都通过同一个入口归还名额并尝试补发。
struct C_PurgeRange : public Context {
  // 发起实例负责调度后续批次。
  Filer *filer;
  // 指向所有删除子请求共享的区间状态。
  PurgeRange *pr;
  // 回调只借用状态，最后一次推进负责释放。
  C_PurgeRange(Filer *f, PurgeRange *p) : filer(f), pr(p) {}
  // 将本次错误和一个完成名额一起交回。
  void finish(int r) override {
    // 单个错误不阻止继续删除后面的对象。
    filer->_do_purge_range(pr, 1, r);
  }
};

// 在锁内领取一批对象，锁外发出请求。
void Filer::_do_purge_range(PurgeRange *pr, int fin, int err)
{
  // 防止多个回调同时推进起始编号或重复结束批次。
  PurgeRange::unique_lock prl(pr->lock);
  // 多对象删除允许目标已不存在，其他错误以后到者为准。
  if (err && err != -ENOENT)
    pr->err = err;
  // 先注销本次完成项，再计算可补发的数量。
  pr->uncommitted -= fin;
  ldout(cct, 10) << "_do_purge_range " << pr->ino << " objects " << pr->first
		 << "~" << pr->num << " uncommitted " << pr->uncommitted
		 << dendl;

  // 所有对象都已领取且没有未完成项时才能结束。
  if (pr->num == 0 && pr->uncommitted == 0) {
    // 此处仍持有区间锁，向上层交付累计结果。
    pr->oncommit->complete(pr->err);
    // 销毁包含互斥量的状态前先解锁。
    prl.unlock();
    delete pr;
    return;
  }

  // 用局部列表把锁内领取和锁外提交分开。
  std::vector<object_t> remove_oids;

  // 配置上限减去已占用名额决定本次可领取数。
  int max = cct->_conf->filer_max_purge_ops - pr->uncommitted;
  // 待删范围或可用名额任一耗尽就停止领取。
  while (pr->num > 0 && max > 0) {
    // 保存当前编号对应的对象名。
    remove_oids.push_back(file_object_t(pr->ino, pr->first));
    // 提交前先占用名额，其他回调不会提前释放状态。
    pr->uncommitted++;
    // 游标和剩余数量同时推进一个对象。
    pr->first++;
    pr->num--;
    // 本轮可用额度随领取递减。
    max--;
  }
  // 锁外进入对象层，允许其他已发请求先完成。
  prl.unlock();

  // Issue objecter ops outside pr->lock to avoid lock dependency loop
  // 只提交本次独占领取的对象。
  for (const auto& oid : remove_oids) {
    // 按保存的布局为每次删除生成定位信息。
    object_locator_t oloc = OSDMap::file_to_object_locator(pr->layout);
    // 每个应答经 Finisher 回到批量推进函数。
    objecter->remove(oid, oloc, pr->snapc, pr->mtime, pr->flags,
		     new C_OnFinisher(new C_PurgeRange(this, pr), finisher));
  }
}

// -----------------------
// 多对象裁剪从文件范围尾部逐批向截断点推进。
struct TruncRange {
  // 保护未分配的字节区间与已分配的对象数。
  std::mutex lock;
  // 固定作用域的裁剪状态锁类型。
  typedef std::lock_guard<std::mutex> lock_guard;
  // 支持在提交对象修改前解锁。
  typedef std::unique_lock<std::mutex> unique_lock;
  // 每批映射都使用原文件编号。
  inodeno_t ino;
  // 保存周期大小和条带分布，供后续批次重新映射。
  file_layout_t layout;
  // 每个裁剪请求共享相同的写快照上下文。
  SnapContext snapc;
  // 各对象修改采用同一时间。
  ceph::real_time mtime;
  // 原样传给对象修改的请求标志。
  int flags;
  // 全部子回调返回后接收批量完成通知。
  Context *oncommit;
  // 已分配但尚未回调的对象段数。
  int uncommitted;
  // 文件截断点的字节偏移，推进时保持不变。
  uint64_t offset;
  // 从固定起点算起尚未分配的字节数。
  uint64_t length;
  // 不同批次仍属于同一轮文件截断。
  uint32_t truncate_seq;
  // 初始化待裁剪范围，首批发出前在途数为零。
  TruncRange(inodeno_t i, const file_layout_t& l, const SnapContext& sc,
	     ceph::real_time t, int fl, Context *fin,
	     uint64_t off, uint64_t len, uint32_t ts)
    : ino(i), layout(l), snapc(sc), mtime(t), flags(fl), oncommit(fin),
      uncommitted(0), offset(off), length(len), truncate_seq(ts) {}
};

// 按布局把文件截断点转换成各对象的 TRIMTRUNC 参数。
void Filer::truncate(inodeno_t ino,
		     const file_layout_t *layout,
		     const SnapContext& snapc,
		     uint64_t offset,
		     uint64_t len,
		     __u32 truncate_seq,
		     ceph::real_time mtime,
		     int flags,
		     Context *oncommit)
{
  // 以整个对象组为分批边界。
  uint64_t period = layout->get_period();
  // 计入起点在周期中的前缀，按从该周期开头到范围末尾估算对象数。
  uint64_t num_objs = Striper::get_num_objects(*layout, len + (offset % period));
  // 估算仅一个对象时直接转交原始回调。
  if (num_objs == 1) {
    vector<ObjectExtent> extents;
    // 从真实文件偏移映射出对象内截断点。
    Striper::file_to_extents(cct, ino, layout, offset, len, 0, extents);
    osdc_opvec ops(1);
    // 使用带截断序号的裁剪操作。
    ops[0].op.op = CEPH_OSD_OP_TRIMTRUNC;
    // 以序号关联同一次文件截断。
    ops[0].op.extent.truncate_seq = truncate_seq;
    // 保留该对象中位于起始偏移之前的字节。
    ops[0].op.extent.truncate_size = extents[0].offset;
    // 单对象的修改结果直接传给上层。
    objecter->_modify(extents[0].oid, extents[0].oloc, ops, mtime, snapc,
		      flags, oncommit);
    return;
  }

  // 多对象非空范围向上补齐到周期末尾，便于从尾部整组领取。
  if (len > 0 && (offset + len) % period)
    len += period - ((offset + len) % period);

  // 保存固定起点和补齐后的剩余字节数。
  TruncRange *tr = new TruncRange(ino, *layout, snapc, mtime, flags, oncommit,
				  offset, len, truncate_seq);
  // 首次推进没有完成项可扣减。
  _do_truncate_range(tr, 0);
}

// 每个裁剪应答只负责归还一个在途名额。
struct C_TruncRange : public Context {
  // 借用原实例继续发出剩余裁剪。
  Filer *filer;
  // 各对象共享同一个裁剪游标。
  TruncRange *tr;
  // 回调本身不拥有批次状态。
  C_TruncRange(Filer *f, TruncRange *t) : filer(f), tr(t) {}
  // 此路径忽略子请求返回码，只统计完成次数。
  void finish(int r) override {
    // 无论成功失败都允许下一批继续。
    filer->_do_truncate_range(tr, 1);
  }
};

// 回收完成名额并从未分配区间尾部领取下一批。
void Filer::_do_truncate_range(TruncRange *tr, int fin)
{
  // 领取范围与检查最后完成者必须互斥。
  TruncRange::unique_lock trl(tr->lock);
  // 首次扣零，之后每次回调扣一个对象段。
  tr->uncommitted -= fin;
  ldout(cct, 10) << "_do_truncate_range " << tr->ino << " objects " << tr->offset
		 << "~" << tr->length << " uncommitted " << tr->uncommitted
		 << dendl;

  // 尚未分配的字节和在途对象都耗尽才可销毁状态。
  if (tr->length == 0 && tr->uncommitted == 0) {
    // 多对象路径固定报告零，不能据此判断每个裁剪都成功。
    tr->oncommit->complete(0);
    // 释放状态前先解除对其内嵌锁的持有。
    trl.unlock();
    delete tr;
    return;
  }

  vector<ObjectExtent> extents;

  // 用配置值和在途对象数之差估算本轮可取的周期数。
  int max = cct->_conf->filer_max_truncate_ops - tr->uncommitted;
  // 尚有剩余字节且有额度才展开新的一批对象。
  if (max > 0 && tr->length > 0) {
    // 每个周期可覆盖多个对象，因此额度并非严格的对象数上限。
    uint64_t len = tr->layout.get_period() * max;
    // 最后一批不能越过固定的文件截断点。
    if (len > tr->length)
      len = tr->length;

    // 从剩余区间右端倒推批次起点。
    uint64_t offset = tr->offset + tr->length - len;
    // 将本批文件字节映射成对象内区间。
    Striper::file_to_extents(cct, tr->ino, &tr->layout, offset, len, 0, extents);
    // 按实际对象段数记账，避免其他回调过早结束。
    tr->uncommitted += extents.size();
    // 缩短未分配区间，下一批从更低的文件位置领取。
    tr->length -= len;
  }

  // 先放锁再提交，局部向量已独占本批区间。
  trl.unlock();

  // Issue objecter ops outside tr->lock to avoid lock dependency loop
  // 对每个对象单独构造一条裁剪操作。
  for (const auto& p : extents) {
    osdc_opvec ops(1);
    // 通过 TRIMTRUNC 传递本次截断信息。
    ops[0].op.op = CEPH_OSD_OP_TRIMTRUNC;
    // 将对象内段起点作为本轮截断的目标边界。
    ops[0].op.extent.truncate_size = p.offset;
    // 全部批次复用同一截断序号。
    ops[0].op.extent.truncate_seq = tr->truncate_seq;
    // 将修改结果转至 Finisher，由回调推进后续批次。
    objecter->_modify(p.oid, p.oloc, ops, tr->mtime, tr->snapc, tr->flags,
		      new C_OnFinisher(new C_TruncRange(this, tr), finisher));
  }
}
