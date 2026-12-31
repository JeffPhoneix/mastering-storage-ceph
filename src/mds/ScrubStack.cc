// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "ScrubStack.h"
#include "CDir.h"
#include "RetryMessage.h"
#include "SnapRealm.h"
#include "common/debug.h"
#include "common/JSONFormatter.h"
#include "mds/MDLog.h"
#include "mds/MDSRank.h"
#include "mds/MDCache.h"
#include "mds/MDSContinuation.h"
#include "mds/SnapRealm.h"
#include "messages/MMDSScrub.h"
#include "messages/MMDSScrubStats.h"
#include "osdc/Objecter.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix _prefix(_dout, mdcache->mds)

using namespace std;

static std::ostream& _prefix(std::ostream *_dout, MDSRank *mds) {
  return *_dout << "mds." << mds->get_nodeid() << ".scrubstack ";
}

std::ostream &operator<<(std::ostream &os, const ScrubStack::State &state) {
  switch(state) {
  case ScrubStack::STATE_RUNNING:
    os << "RUNNING";
    break;
  case ScrubStack::STATE_IDLE:
    os << "IDLE";
    break;
  case ScrubStack::STATE_PAUSING:
    os << "PAUSING";
    break;
  case ScrubStack::STATE_PAUSED:
    os << "PAUSED";
    break;
  default:
    ceph_abort();
  }

  return os;
}

// 对象不再需要队列调度时，成对撤销首次入队的引用和计数。
void ScrubStack::dequeue(MDSCacheObject *obj)
{
  dout(20) << "dequeue " << *obj << " from ScrubStack" << dendl;
  // 重复出队会多释放一次引用，先确认挂钩仍在链上。
  ceph_assert(obj->item_scrub.is_on_list());
  // 归还队列持有的缓存引用，权威固定由各自的处理路径释放。
  obj->put(MDSCacheObject::PIN_SCRUBQUEUE);
  // 从当前链表摘除后才扣减两条链共享的总数。
  obj->item_scrub.remove_myself();
  stack_size--;
}

// 为已有标签初始化一个对象，并按调用方要求决定调度顺序。
int ScrubStack::_enqueue(MDSCacheObject *obj, ScrubHeaderRef& header, bool top)
{
  // 调用者须持有本 rank 主锁，使忙状态检查、设置待办和挂链相对其他回调不可分割。
  ceph_assert(ceph_mutex_is_locked_by_me(mdcache->mds->mds_lock));
  // inode 与目录分片的固定方式不同，先按动态类型分流。
  if (CInode *in = dynamic_cast<CInode*>(obj)) {
    // 磁盘校验或内联数据迁出任一尚未结束，都不能覆盖原任务头。
    if (in->scrub_is_in_progress()) {
      dout(10) << __func__ << " with {" << *in << "}" << ", already in scrubbing" << dendl;
      return -EBUSY;
    }
    // 孤儿清除已经接管此 inode，按成功跳过且不增加待办。
    if(in->state_test(CInode::STATE_PURGING)) {
      dout(10) << *obj << " is purging, skip pushing into scrub stack" << dendl;
      // treating this as success since purge will make sure this inode goes away
      return 0;
    }

    dout(10) << __func__ << " with {" << *in << "}" << ", top=" << top << dendl;
    // 保存共享头、清空已排分片并为该 inode 增加一份待办。
    in->scrub_initialize(header);
    // 预置第二个完成标志，防止任一分支先结束就结算整个 inode。
    in->uninline_initialize();
  } else if (CDir *dir = dynamic_cast<CDir*>(obj)) {
    // 同一分片不能同时绑定两次检查。
    if (dir->scrub_is_in_progress()) {
      dout(10) << __func__ << " with {" << *dir << "}" << ", already in scrubbing" << dendl;
      return -EBUSY;
    }
    // 以所属目录 inode 的清除标志判断分片是否也应跳过。
    if(dir->get_inode()->state_test(CInode::STATE_PURGING)) {
      dout(10) << *obj << " is purging, skip pushing into scrub stack" << dendl;
      // treating this as success since purge will make sure this dir inode goes away
      return 0;
    }

    dout(10) << __func__ << " with {" << *dir << "}" << ", top=" << top << dendl;
    // The edge directory must be in memory
    // 固定分片权威，跨越后续取回目录内容的等待，完成或中止时解除。
    dir->auth_pin(this);
    // 分片独立占用一份标签待办，即使所属目录已经入队。
    dir->scrub_initialize(header);
  } else {
    // 目录项只在分片遍历时访问，不能直接作为调度对象。
    ceph_assert(0 == "queue dentry to scrub stack");
  }

  dout(20) << "enqueue " << *obj << " to " << (top ? "top" : "bottom") << " of ScrubStack" << dendl;
  // 两条链共用一个挂钩，只有首次挂链才增加引用和总数。
  if (!obj->item_scrub.is_on_list()) {
    // 将对象保留在缓存中，直到出队或被清除路径摘走。
    obj->get(MDSCacheObject::PIN_SCRUBQUEUE);
    stack_size++;
  }
  // 优先项插到队首，普通递归子项追加到队尾。
  if (top)
    scrub_stack.push_front(&obj->item_scrub);
  else
    scrub_stack.push_back(&obj->item_scrub);
  return 0;
}

// 遍历本地保存的各 rank 统计，只删除计数记录，不取消正在执行的任务。
void ScrubStack::purge_scrub_counters(std::string_view tag)
{
  for (auto& stat : mds_scrub_stats) {
    // 保留字 all 直接清空当前槽位中的全部标签。
    if (tag == "all") {
      stat.counters.clear();
    } else {
      // 单标签清理只查找已有记录，未命中时不创建空项。
      auto it = stat.counters.find(std::string(tag));
      if (it != stat.counters.end()) {
	// 删除当前 rank 的快照后继续检查其他 rank。
	stat.counters.erase(it);
      }
    }
  }
}

// called from tick
// 按记录的开始时间淘汰统计，即使同名任务仍在运行也不检查任务表。
void ScrubStack::purge_old_scrub_counters()
{
  // "mds_scrub_stats_review_period" must be in number of days
  // 将配置天数换为秒再构造时长，零天使非负年龄的记录立即符合条件。
  auto review_period = ceph::make_timespan(_mds_scrub_stats_review_period * 24 * 60 * 60);
  // 整轮使用同一个实时时钟采样，避免不同槽位使用不同截止点。
  auto now = coarse_real_clock::now();

  dout(20) << __func__ << " review_period:" << review_period << dendl;

  // 每个 rank 各自保留一份按标签索引的计数。
  for (mds_rank_t rank = 0; rank < (mds_rank_t)mds_scrub_stats.size(); rank++) {
    auto& counters = mds_scrub_stats[rank].counters;
    // 逐条比较年龄，删除当前记录不能破坏下一轮迭代位置。
    for (auto it = counters.begin(); it != counters.end(); ) {
      auto curr = it;
      auto c = (*it).second;
      // 从开始时刻计算年龄，统计被更新时不会自动续期。
      auto elapsed = now - c.start_time;
      dout(20) << __func__
	       << " rank(" << rank << ") :"
               << " elapsed:" << elapsed
	       << dendl;
      // 先推进迭代器，再按保存的位置删除到期记录。
      ++it;
      // 恰好达到保留期也要删除。
      if (elapsed >= review_period) {
	counters.erase(curr);
      }
    }
  }
}

// 为已有的各 rank 槽位建立同一起点的空统计。
void ScrubStack::init_scrub_counters(std::string_view path, std::string_view tag)
{
  // 复制原始路径并统一采样开始时间，未显式列出的跳过次数取默认零值。
  scrub_counters_t sc{coarse_real_clock::now(), std::string(path), 0, 0, 0};
  // 只遍历已分配的槽位，后续扩容的槽位不在本次初始化范围内。
  for (auto& stat : mds_scrub_stats) {
    // 同名历史计数会被这一轮的新记录覆盖。
    stat.counters[std::string(tag)] = sc;
  }
}

// 接收已解析路径的根 inode，登记任务后尝试立即派发。
int ScrubStack::enqueue(CInode *in, ScrubHeaderRef& header, bool top)
{
  // abort in progress
  // 清栈尚未结束时让调用方稍后重试，避免新任务被一起清除。
  if (clear_stack)
    return -EAGAIN;

  // 固定原始请求起点，额外扫描私有目录也不替换它。
  header->set_origin(in->ino());
  // 以标签独占本地任务表项，防止两个根任务共享同一统计身份。
  auto ret = scrubbing_map.emplace(header->get_tag(), header);
  // 插入失败保留既有任务头，以标签冲突区别于对象忙。
  if (!ret.second) {
    dout(10) << __func__ << " with {" << *in << "}"
	     << ", conflicting tag " << header->get_tag() << dendl;
    return -EEXIST;
  }
  // 根路径附带私有目录选项时，两个入口共用同一标签。
  if (header->get_scrub_mdsdir()) {
    filepath fp;
    mds_rank_t rank;
    rank = mdcache->mds->get_nodeid();
    // 仅对有效 rank 编号构造对应的保留 inode 号。
    if(rank >= 0 && rank < MAX_MDS) {
      fp.set_path("", MDS_INO_MDSDIR(rank));
    }
    // 先把私有目录放到队首，失败时直接返回，已登记的标签在此处不会撤销。
    int r = _enqueue(mdcache->get_inode(fp.get_ino()), header, true);
    if (r < 0) {
      return r;
    }
    //to make sure mdsdir is always on the top
    // 强制原目标排到队尾以保持私有目录优先。
    top = false;
  }

  std::string path;
  // 用原目标的缓存路径初始化统计，供任务结束后继续查询。
  in->make_path_string(path);
  init_scrub_counters(path, header->get_tag());
  // 根对象按最终优先级入队，提交失败时这里没有回滚先前的登记。
  int r = _enqueue(in, header, top);
  if (r < 0)
    return r;

  clog_scrub_summary(in);

  // 调度可因暂停或并发上限而不派发，返回零只确认提交阶段。
  kick_off_scrubs();
  return 0;
}

// 等待异步条件期间保留队列引用和总数，避免调度器反复选中同一对象。
void ScrubStack::add_to_waiting(MDSCacheObject *obj)
{
  // 每个等待对象占用一个并发名额，多路应答也只按对象计一次。
  scrubs_in_progress++;
  // 将唯一的队列挂钩从就绪链移到等待链。
  obj->item_scrub.remove_myself();
  scrub_waiting.push_back(&obj->item_scrub);
}

// 等待结束先归还名额，再决定是否需要重排对象。
void ScrubStack::remove_from_waiting(MDSCacheObject *obj, bool kick)
{
  scrubs_in_progress--;
  // 其他清理路径可能已摘链，不能把已移除的对象重新加入。
  if (obj->item_scrub.is_on_list()) {
    obj->item_scrub.remove_myself();
    // 从队首重试以重新判断当前权威和缓存状态。
    scrub_stack.push_front(&obj->item_scrub);
    // 批量恢复或即将出队时由调用方统一重启调度。
    if (kick)
      kick_off_scrubs();
  }
}

// 将一次异步等待与原队列对象配对，唤醒后重新检查条件。
class C_RetryScrub : public MDSInternalContext {
public:
  // 构造回调时即转入等待，避免注册等待后仍被当作就绪对象。
  C_RetryScrub(ScrubStack *s, MDSCacheObject *o) :
    MDSInternalContext(s->mdcache->mds), stack(s), obj(o) {
    stack->add_to_waiting(obj);
  }
  // 不用回调返回码判定检查结果，重入调度后按对象现状重新判断。
  void finish(int r) override {
    stack->remove_from_waiting(obj);
  }
private:
  // 借用发起等待的调度器以归还在途名额。
  ScrubStack *stack;
  // 保存原对象地址，等待期间沿用其队列引用。
  MDSCacheObject *obj;
};

// 在并发预算内派发就绪项，控制请求优先于新工作。
void ScrubStack::kick_off_scrubs()
{
  // 队列移动、计数变化和控制状态切换都在 MDS 主锁范围内进行。
  ceph_assert(ceph_mutex_is_locked(mdcache->mds->mds_lock));
  dout(20) << __func__ << ": state=" << state << dendl;

  // 中止与暂停均停止派发，已有回调仍可进入此处推进收尾。
  if (clear_stack || state == STATE_PAUSING || state == STATE_PAUSED) {
    // 等待对象和校验回调都已交还名额后才完成控制请求。
    if (scrubs_in_progress == 0) {
      dout(10) << __func__ << ": in progress scrub operations finished, "
               << stack_size << " in the stack" << dendl;

      State final_state = state;
      // 中止需要丢弃未派发的对象，单纯暂停则保留它们。
      if (clear_stack) {
        abort_pending_scrubs();
        final_state = STATE_IDLE;
      }
      // 两个条件独立，暂停途中又中止时清栈后仍进入暂停态。
      if (state == STATE_PAUSING) {
        final_state = STATE_PAUSED;
      }

      // 先公布最终状态，再通知等待控制结果的本地调用者。
      set_state(final_state);
      complete_control_contexts(0);
    }

    // 仍有在途工作时也直接返回，等待下一次回调驱动。
    return;
  }

  dout(20) << __func__ << " entering with " << scrubs_in_progress << " in "
              "progress and " << stack_size << " in the stack" << dendl;
  // 从队首开始，派生新工作时可重置遍历位置。
  elist<MDSCacheObject*>::iterator it = scrub_stack.begin();
  // 每轮重读在途数，等待和校验都会消耗可派发的名额。
  while (g_conf()->mds_max_scrub_ops_in_progress > scrubs_in_progress) {
    // 已看完当前就绪链时不再空转。
    if (it.end()) {
      // 还有异步工作就保留运行态，最后一个回调再决定是否空闲。
      if (scrubs_in_progress == 0) {
        set_state(STATE_IDLE);
      }

      return;
    }

    // 只有空闲和运行态能越过控制分支开始派发。
    assert(state == STATE_RUNNING || state == STATE_IDLE);
    set_state(STATE_RUNNING);

    if (CInode *in = dynamic_cast<CInode*>(*it)) {
      dout(20) << __func__ << " examining " << *in << dendl;
      // 先保存下一位置，当前 inode 随后可能移入等待链或出队。
      ++it;

      // 未获本地处理资格时，等待或转发已由检查函数安排。
      if (!validate_inode_auth(in))
	continue;

      // 非目录无需再枚举分片，出队后由两条异步路径分别收尾。
      if (!in->is_dir()) {
	// it's a regular file, symlink, or hard link
	dequeue(in); // we only touch it this once, so remove from stack

	// 先提交迁出请求，空回调不承担 inode 待办的结算。
	uninline_data(in, new C_MDSInternalNoop);
	// 无需等迁出应答即可启动磁盘校验。
	scrub_file_inode(in);
      } else {
	bool added_children = false;
	bool done = false; // it's done, so pop it off the stack
	// 目录可能同时派生分片并启动自身校验，两个结果独立处理。
	scrub_dir_inode(in, &added_children, &done);
	// 已启动最终校验即可出队，不代表校验回调已完成。
	if (done) {
	  dout(20) << __func__ << " dir inode, done" << dendl;
	  dequeue(in);
	  // 目录没有文件内联数据请求，在这里关闭预置的迁出标志。
	  in->uninline_finished();
	}
	// 分片插在原迭代器之前，必须回到队首才能及时处理。
	if (added_children) {
	  // dirfrags were queued at top of stack
	  it = scrub_stack.begin();
	}
      }
    } else if (CDir *dir = dynamic_cast<CDir*>(*it)) {
      // 分片取回内容时也可能摘离就绪链，先推进迭代器。
      ++it;
      bool added_children = false;
      bool done = false; // it's done, so pop it off the stack
      // 检查分片并接收是否派生子项、是否可出队两个结果。
      scrub_dirfrag(dir, &added_children, &done);
      // 未取回完整目录时保留队列引用，等回调重排。
      if (done) {
        dout(20) << __func__ << " dirfrag, done" << dendl;
        dequeue(dir);
      }
      // 发现子项后重新从就绪链首扫描。
      if (added_children) {
        it = scrub_stack.begin();
      }
    } else {
      // 非 inode、非分片的对象违反入队约定。
      ceph_assert(0 == "dentry in scrub stack");
    }
  }
}

// 每次重试都重新判断权威，迁移期间不能沿用上次选定的处理方。
bool ScrubStack::validate_inode_auth(CInode *in)
{
  // 本地权威还需通过冻结检查，这里只判断能否固定。
  if (in->is_auth()) {
    // 冻结中或已冻结时等解冻，唤醒时权威可能已经转移。
    if (!in->can_auth_pin()) {
      dout(10) << __func__ << " can't auth pin" << dendl;
      in->add_waiter(CInode::WAIT_UNFREEZE, new C_RetryScrub(this, in));
      return false;
    }
    // 允许调用方继续走本地检查路径。
    return true;
  } else {
    MDSRank *mds = mdcache->mds;
    // 权威未唯一确定时等迁移结果，不能任选一端收取请求。
    if (in->is_ambiguous_auth()) {
      dout(10) << __func__ << " ambiguous auth" << dendl;
      in->add_waiter(MDSCacheObject::WAIT_SINGLEAUTH, new C_RetryScrub(this, in));
    // 即使权威唯一，集群降级时也要等恢复后再决定转发目标。
    } else if (mds->is_cluster_degraded()) {
      dout(20) << __func__ << " cluster degraded" << dendl;
      mds->wait_for_cluster_recovered(new C_RetryScrub(this, in));
    } else {
      // 从原对象取出共享头，确保接手方沿用相同选项。
      ScrubHeaderRef header = in->get_scrub_header();
      ceph_assert(header);

      // 每个 inode 建立一个待应答项，禁止覆盖尚未完成的移交。
      auto ret = remote_scrubs.emplace(std::piecewise_construct,
				       std::forward_as_tuple(in),
				       std::forward_as_tuple());
      ceph_assert(ret.second); // FIXME: parallel scrubs?
      auto &scrub_r = ret.first->second;
      // 保存标签供迟到应答匹配。
      scrub_r.tag = header->get_tag();

      // 此时已有唯一权威，取其 rank 作为接收方。
      mds_rank_t auth = in->authority().first;
      dout(10) << __func__ << " forward to mds." << auth << dendl;
      // 连同已排分片集合一起移交，接手方据此避免重复遍历。
      auto r = make_message<MMDSScrub>(MMDSScrub::OP_QUEUEINO, in->ino(),
				       std::move(in->scrub_queued_frags()),
				       header->get_tag(), header->get_origin(),
				       header->is_internal_tag(), header->get_force(),
				       header->get_recursive(), header->get_repair());
      // 消息发出后本地仍保留 inode，直到接收应答或处理故障。
      mdcache->mds->send_message_mds(r, auth);

      // 整个 inode 只等待一个权威 rank 的应答。
      scrub_r.gather_set.insert(auth);
      // wait for ACK
      // 暂停此 inode 的本地派发，并占用一个等待名额。
      add_to_waiting(in);
    }
    // 所有非本地路径均要求调用者跳过本轮检查。
    return false;
  }
}

// 在目录 inode 权威端按当前分片树拆分本地工作和远端请求。
void ScrubStack::scrub_dir_inode(CInode *in, bool *added_children, bool *done)
{
  dout(10) << __func__ << " " << *in << dendl;
  // 调用者已检查 inode 权威，各分片的权威仍需分别判断。
  ceph_assert(in->is_auth());
  MDSRank *mds = mdcache->mds;

  // 本地分片和远端消息都继承同一任务的起点与检查选项。
  ScrubHeaderRef header = in->get_scrub_header();
  ceph_assert(header);

  // 本轮遇到的多项前置等待合并为一次目录重试。
  MDSGatherBuilder gather(g_ceph_context);

  // 已排范围保存在 inode 上，跨重试保留。
  auto &queued = in->scrub_queued_frags();
  // 远端候选只在本轮有效，按权威 rank 合并发送。
  std::map<mds_rank_t, fragset_t> scrub_remote;

  frag_vec_t frags;
  // 每轮重新取叶分片，以适应等待期间发生的分裂和合并。
  in->dirfragtree.get_leaves(frags);
  dout(20) << __func__ << " recursive mode, frags " << frags << dendl;
  for (auto &fg : frags) {
    // 先前已覆盖的范围无需再次派发。
    if (queued.contains(fg))
      continue;
    // 获取或打开该叶分片，随后按损坏记录和权威状态分类。
    CDir *dir = in->get_or_open_dirfrag(mdcache, fg);
    // 已知损坏的分片可能缺失对象或目录元数据，本轮跳过。
    if (mds->damage_table.is_dirfrag_damaged(dir)) {
      /* N.B.: we are cowardly (and ironically) not looking at dirfrags we've
       * noted as damaged already. The state of the dirfrag will be missing an
       * omap (or object) or the fnode is corrupt. Neither situation the MDS
       * presently knows how to recover from. So skip it for now.
       */
      dout(5) << __func__ << ": not scrubbing damaged dirfrag: " << *dir << dendl;
      continue;
    // 目录 inode 属于本地并不意味着每个分片都归本地。
    } else if (!dir->is_auth()) {
      // 分片权威仍有歧义时加入等待集合，待权威唯一后重算。
      if (dir->is_ambiguous_auth()) {
	dout(20) << __func__ << " ambiguous auth " << *dir  << dendl;
	dir->add_waiter(MDSCacheObject::WAIT_SINGLEAUTH, gather.new_sub());
      // 集群降级时推迟向其他 rank 派发。
      } else if (mds->is_cluster_degraded()) {
	dout(20) << __func__ << " cluster degraded" << dendl;
	mds->wait_for_cluster_recovered(gather.new_sub());
      } else {
	// 将当前分片归入其唯一权威的待发集合。
	mds_rank_t auth = dir->authority().first;
	scrub_remote[auth].insert_raw(fg);
      }
    // 本地分片还不能固定时，须等解冻再入队。
    } else if (!dir->can_auth_pin()) {
      dout(20) << __func__ << " freezing/frozen " << *dir  << dendl;
      dir->add_waiter(CDir::WAIT_UNFREEZE, gather.new_sub());
    // 版本为零的分片尚无可用版本信息，先发起取回请求。
    } else if (dir->get_version() == 0) {
      dout(20) << __func__ << " barebones " << *dir  << dendl;
      dir->fetch_keys({}, gather.new_sub());
    } else {
      // 尝试优先排入本地分片，下面的范围登记没有检查返回码。
      _enqueue(dir, header, true);
      // 记录已尝试派发的范围，随后让调度器重看队首。
      queued.insert_raw(dir->get_frag());
      *added_children = true;
    }
  }

  // 合并可折叠的相邻范围，便于后续按覆盖关系跳过。
  queued.simplify();

  // 仍有前置条件未满足时暂不发送本轮远端候选。
  if (gather.has_subs()) {
    // 只把目录 inode 转入等待一次，所有子等待结束后统一唤醒。
    gather.set_finisher(new C_RetryScrub(this, in));
    // 安装完成回调后再激活汇合，下一轮重新收集远端分片。
    gather.activate();
    return;
  }

  // 无前置等待时才为本批远端分片建立应答记录。
  if (!scrub_remote.empty()) {
    auto ret = remote_scrubs.emplace(std::piecewise_construct,
				     std::forward_as_tuple(in),
				     std::forward_as_tuple());
    // 同一目录不得同时有两批未收齐的转发。
    ceph_assert(ret.second); // FIXME: parallel scrubs?
    auto &scrub_r = ret.first->second;
    // 应答必须携带这次派发的标签。
    scrub_r.tag = header->get_tag();

    // 同一权威的多个分片合用一条消息和一个应答名额。
    for (auto& p : scrub_remote) {
      dout(20) << __func__ << " forward " << p.second  << " to mds." << p.first << dendl;
      // 发送分片范围与原始检查参数，由接收方对照其当前分片树。
      auto r = make_message<MMDSScrub>(MMDSScrub::OP_QUEUEDIR, in->ino(),
				       std::move(p.second), header->get_tag(),
				       header->get_origin(), header->is_internal_tag(),
				       header->get_force(), header->get_recursive(),
				       header->get_repair());
      // 发给分组对应的权威，并记下仍需等待的来源。
      mds->send_message_mds(r, p.first);
      scrub_r.gather_set.insert(p.first);
    }
    // wait for ACKs
    // 无论发给多少个 rank，目录本身只转入等待一次。
    add_to_waiting(in);
    return;
  }

  // 已无待发送范围即可启动目录自身校验，不等待全部子项校验结束。
  scrub_dir_inode_final(in);

  // 通知调度器可以移除目录 inode 的队列项。
  *done = true;
  dout(10) << __func__ << " done" << dendl;
}

// 校验上下文同时保存异步输出缓冲区和归还并发名额所需的信息。
class C_InodeValidated : public MDSInternalContext
{
public:
  // 回调借原调度器登记损坏并启动下一批工作。
  ScrubStack *stack;
  // 校验过程分项填充此结构，直到完成回调消费结果。
  CInode::validated_data result;
  // 指向正在校验的 inode，校验流程在回调后解除权威固定。
  CInode *target;

  // 在提交校验之前占用名额，使回调即使很快返回也有对应记账。
  C_InodeValidated(MDSRank *mds, ScrubStack *stack_, CInode *target_)
    : MDSInternalContext(mds), stack(stack_), target(target_)
  {
    stack->scrubs_in_progress++;
  }
  // 先完成结果处理，再归还名额并让暂停或下一批任务继续。
  void finish(int r) override {
    // 将分项结果和原始返回码一并交给调度器。
    stack->_validate_inode_done(target, r, result);
    // 归还的是校验名额，迁出请求可能仍持有标签待办。
    stack->scrubs_in_progress--;
    // 重新检查控制状态和剩余并发预算。
    stack->kick_off_scrubs();
  }
};

// 将目录 inode 最终检查交给异步磁盘校验流程。
void ScrubStack::scrub_dir_inode_final(CInode *in)
{
  dout(20) << __func__ << " " << *in << dendl;

  // 用同一个上下文承载结果存储和最终通知。
  C_InodeValidated *fin = new C_InodeValidated(mdcache->mds, this, in);
  // 此处只启动校验，实际完成由 C_InodeValidated 接收。
  in->validate_disk_state(&fin->result, fin);
  return;
}

// 远程目录项只尝试解析链接，不沿它重复排入目标 inode。
void ScrubStack::identify_remote_link_damage(CDentry *dn) {

  // 从链接中取得目标 inode 号，先查本地缓存。
  CDentry::linkage_t *dnl = dn->get_linkage();
  CInode *remote_inode = mdcache->get_inode(dnl->get_remote_ino());
  // 仅在缓存没有目标时才需要额外打开操作。
  if (!remote_inode) {
    // 已知目标受损则避免再次尝试解析。
    if (mdcache->mds->damage_table.is_remote_damaged(dnl->get_remote_ino())) {
      dout(4) << "scrub: remote dentry points to damaged ino " << *dn << dendl;
      return;
    }
    // 将打开工作交给缓存层，当前分片不等待该操作的结果。
    // 按投影链接打开，失败回调仅在链接仍指向原目标时登记损坏。
    mdcache->open_remote_dentry(dn, true, new C_MDSInternalNoop());
  }
}

// 在已固定权威的分片上检查目录项和本地统计。
void ScrubStack::scrub_dirfrag(CDir *dir, bool *added_children, bool *done)
{
  ceph_assert(dir != NULL);

  dout(10) << __func__ << " " << *dir << dendl;

  // 分片内容不全时不能据此核对统计或枚举所有子项。
  if (!dir->is_complete()) {
    // 沿用入队时的权威固定，取回完成后从队首重试。
    dir->fetch(new C_RetryScrub(this, dir), true); // already auth pinned
    dout(10) << __func__ << " incomplete, fetching" << dendl;
    return;
  }

  // 由分片关联的头决定递归、强制和修复选项。
  ScrubHeaderRef header = dir->get_scrub_header();
  // 增量筛选以本分片上次递归检查版本为界。
  version_t last_scrub = dir->scrub_info()->last_recursive.version;
  // 非递归检查跳过目录项循环，仍会检查分片自身统计。
  if (header->get_recursive()) {
    // 以全局快照域最新序号加一作为目录项起始序号的允许上界。
    auto next_seq = mdcache->get_global_snaprealm()->get_newest_seq()+1;
    // 同时遍历历史版本和当前目录项，先检查区间再筛选递归目标。
    for (auto it = dir->begin(); it != dir->end(); /* nop */) {
      auto [dnk, dn] = *it;
      // 提前保存下一位置，避免后续处理当前目录项时丢失遍历位置。
      ++it; /* trim (in the future) may remove dentry */

      // 对非投影目录项检查起点越界或区间倒置，发现损坏仍继续遍历。
      if (dn->scrub(next_seq)) {
        clog->warn() << "Scrub error on dentry " << *dn
                     << " see " << g_conf()->name
                     << " log and `damage ls` output for details";
      }

      // 历史快照目录项到此为止，只有当前版本能派生后续检查。
      if (dnk.snapid != CEPH_NOSNAP) {
	continue;
      }

      // 使用当前链接区分主链接与远程链接。
      CDentry::linkage_t *dnl = dn->get_linkage();
      // 版本未前进、远端类型不是目录且未强制时才跳过该项。
      if (dn->get_version() <= last_scrub &&
	  dnl->get_remote_d_type() != DT_DIR &&
	  !header->get_force()) {
	dout(15) << __func__ << " skip dentry " << dnk
		 << ", no change since last scrub" << dendl;
	continue;
      }
      // 主链接可直接取得 inode，递归任务追加到队尾。
      if (dnl->is_primary()) {
	_enqueue(dnl->get_inode(), header, false);
        // 此标志反映尝试派生子项，调用处未根据入队返回码调整。
        *added_children = true;
      // 远程链接只探查目标是否损坏。
      } else if (dnl->is_remote()) {
        identify_remote_link_damage(dn);
      }
    }
  }

  // 即使不递归也核对分片统计，允许修复时底层可另行发起修复请求。
  if (!dir->scrub_local()) {
    std::string path;
    dir->get_inode()->make_path_string(path, true);
    clog->warn() << "Scrub error on dir " << dir->ino()
                 << " (" << path << ") see " << g_conf()->name
                 << " log and `damage ls` output for details";
  }

  // 枚举结束后再让缓存层评估是否调整分片。
  mdcache->maybe_fragment(dir);
  // 更新本地检查版本，递归模式还更新递归版本并结算分片待办。
  dir->scrub_finished();
  // 配对释放入队时的权威固定，随后由调度器归还队列引用。
  dir->auth_unpin(this);

  // 通知外层不再需要保留此分片的队列项。
  *done = true;
  dout(10) << __func__ << " done" << dendl;
}

// 非目录 inode 已由调度器摘链，校验完成通过独立上下文通知。
void ScrubStack::scrub_file_inode(CInode *in)
{
  // 为磁盘校验单独占用调度名额并准备分项结果。
  C_InodeValidated *fin = new C_InodeValidated(mdcache->mds, this, in);
  // At this stage the DN is already past scrub_initialize, so
  // it's in the cache, it has PIN_SCRUBQUEUE and it is authpinned
  // 校验流程另行固定权威，不能依赖已由 dequeue 释放的队列引用。
  in->validate_disk_state(&fin->result, fin);
}

// 以分项检查及修复标志决定损坏登记，单独的返回码不决定登记类型。
void ScrubStack::_validate_inode_done(CInode *in, int r,
				      const CInode::validated_data &result)
{
  LogChannelRef clog = mdcache->mds->clog;
  const ScrubHeaderRefConst header = in->scrub_info()->header;

  std::string path;
  // 仅在总体校验未通过时构造损坏路径。
  if (!result.passed_validation) {
    // Build path string for use in messages
    in->make_path_string(path, true);
  }

  // 已检查且未修复的回溯错误优先登记为远程链接损坏。
  if (result.backtrace.checked && !result.backtrace.passed &&
      !result.backtrace.repaired)
  {
    // Record backtrace fails as remote linkage damage, as
    // we may not be able to resolve hard links to this inode
    // 按 inode 号记录，后续探查远程链接时可跳过该目标。
    mdcache->mds->damage_table.notify_remote_damaged(in->ino(), path);
  // 只有未走回溯损坏分支时才检查 inode 结构是否仍有损坏。
  } else if (result.inode.checked && !result.inode.passed &&
             !result.inode.repaired) {
    // Record damaged inode structures as damaged dentries as
    // that is where they are stored
    // inode 结构存放于父目录项，取投影父项定位它。
    auto parent = in->get_projected_parent_dn();
    // 无父目录项时不能按目录项坐标登记。
    if (parent) {
      auto dir = parent->get_dir();
      // 用目录号、分片、快照区间末端和名称共同标识损坏项。
      mdcache->mds->damage_table.notify_dentry(
          dir->inode->ino(), dir->frag, parent->last, parent->get_name(), path);
    }
  }

  // Inform the cluster log if we found an error
  if (!result.passed_validation) {
    if (result.all_damage_repaired()) {
      clog->info() << "Scrub repaired inode " << in->ino()
                   << " (" << path << ")";
    } else {
      clog->warn() << "Scrub error on inode " << in->ino()
                   << " (" << path << ") see " << g_conf()->name
                   << " log and `damage ls` output for details";
    }

    // Put the verbose JSON output into the MDS log for later inspection
    JSONFormatter f;
    result.dump(&f);
    CachedStackStringStream css;
    f.flush(*css);
    derr << __func__ << " scrub error on inode " << *in << ": " << css->strv()
         << dendl;
  } else {
    dout(10) << __func__ << " scrub passed on inode " << *in << dendl;
  }

  // 无论是否发现损坏都关闭校验分支，迁出仍在进行时暂不扣减标签待办。
  in->scrub_finished();
}

// 批量通知等待本地控制操作的调用者，恢复时也可在这里取消暂停。
void ScrubStack::complete_control_contexts(int r) {
  // 与追加回调及切换状态共用主锁，避免并发改动待通知列表。
  ceph_assert(ceph_mutex_is_locked_by_me(mdcache->mds->mds_lock));

  // 同一批等待者收到相同结果，完成后不再保留其指针。
  for (auto &ctx : control_ctxs) {
    ctx->complete(r);
  }
  // 回调已经完成，后续控制请求从空列表开始。
  control_ctxs.clear();
}

// 统一发布本地调度状态的变化。
void ScrubStack::set_state(State next_state) {
    // 重复进入同一状态时不再触发摘要更新。
    if (state != next_state) {
      dout(20) << __func__ << ", from state=" << state << ", to state="
               << next_state << dendl;
      // 先写入新状态，确保随后生成的摘要反映本次切换。
      state = next_state;
      clog_scrub_summary();
    }
}

// 判断控制操作是否需要等后续调度回调才能完成。
bool ScrubStack::scrub_in_transition_state() {
  // 在主锁内读取状态，调用方据此决定立即完成还是挂起回调。
  ceph_assert(ceph_mutex_is_locked_by_me(mdcache->mds->mds_lock));
  dout(20) << __func__ << ": state=" << state << dendl;

  // STATE_RUNNING is considered as a transition state so as to
  // "delay" the scrub control operation.
  // 运行和正在暂停都按过渡期处理，不在此处直接检查在途数。
  if (state == STATE_RUNNING || state == STATE_PAUSING) {
    return true;
  }

  // 空闲或已暂停时可直接处理控制操作。
  return false;
}

std::string_view ScrubStack::scrub_summary() {
  ceph_assert(ceph_mutex_is_locked_by_me(mdcache->mds->mds_lock));

  bool have_more = false;
  CachedStackStringStream cs;

  if (state == STATE_IDLE) {
    if (scrubbing_map.empty())
      return "idle";
    *cs << "idle+waiting";
  }

  if (state == STATE_RUNNING) {
    if (clear_stack) {
      *cs << "aborting";
    } else {
      *cs << "active";
    }
  } else {
    if (state == STATE_PAUSING) {
      have_more = true;
      *cs << "pausing";
    } else if (state == STATE_PAUSED) {
      have_more = true;
      *cs << "paused";
    }

    if (clear_stack) {
      if (have_more) {
        *cs << "+";
      }
      *cs << "aborting";
    }
  }

  if (!scrubbing_map.empty()) {
    *cs << " paths [";
    bool first = true;
    for (auto &p : scrubbing_map) {
      if (!first)
	*cs << ",";
      auto& header = p.second;
      if (CInode *in = mdcache->get_inode(header->get_origin()))
	*cs << scrub_inode_path(in);
      else
	*cs << "#" << header->get_origin();
      first = false;
    }
    *cs << "]";
  }

  return cs->strv();
}

void ScrubStack::scrub_status(Formatter *f) {
  ceph_assert(ceph_mutex_is_locked_by_me(mdcache->mds->mds_lock));

  f->open_object_section("result");

  CachedStackStringStream css;
  bool have_more = false;

  if (state == STATE_IDLE) {
    if (scrubbing_map.empty())
      *css << "no active scrubs running";
    else
      *css << state << " (waiting for more scrubs)";
  } else if (state == STATE_RUNNING) {
    if (clear_stack) {
      *css << "ABORTING";
    } else {
      *css << "scrub active";
    }
    *css << " (" << stack_size << " inodes in the stack)";
  } else {
    if (state == STATE_PAUSING || state == STATE_PAUSED) {
      have_more = true;
      *css << state;
    }
    if (clear_stack) {
      if (have_more) {
        *css << "+";
      }
      *css << "ABORTING";
    }

    *css << " (" << stack_size << " inodes in the stack)";
  }
  f->dump_string("status", css->strv());

  f->open_object_section("scrubs");

  for (auto& p : scrubbing_map) {
    have_more = false;
    auto& header = p.second;

    std::string tag(header->get_tag());
    f->open_object_section(tag.c_str()); // scrub id

    if (CInode *in = mdcache->get_inode(header->get_origin()))
      f->dump_string("path", scrub_inode_path(in));
    else
      f->dump_stream("path") << "#" << header->get_origin();

    f->dump_string("tag", header->get_tag());

    CachedStackStringStream optcss;
    if (header->get_recursive()) {
      *optcss << "recursive";
      have_more = true;
    }
    if (header->get_repair()) {
      if (have_more) {
        *optcss << ",";
      }
      *optcss << "repair";
      have_more = true;
    }
    if (header->get_force()) {
      if (have_more) {
        *optcss << ",";
      }
      *optcss << "force";
    }
    if (header->get_scrub_mdsdir()) {
      if (have_more) {
        *optcss << ",";
      }
      *optcss << "scrub_mdsdir";
    }

    f->dump_string("options", optcss->strv());
    f->close_section(); // scrub id
  }
  f->close_section(); // scrubs

  if (mds_scrub_stats.size()) {
    f->open_object_section("scrub_stats");
    for (auto& [tag, ctrs] : mds_scrub_stats[0].counters) {
      uint64_t started = 0;
      uint64_t passed = 0;
      uint64_t failed = 0;
      uint64_t skipped = 0;
      for (auto& stats : mds_scrub_stats) {
	if (auto it = stats.counters.find(tag); it != stats.counters.end()) {
	  auto& [t, c] = *it;
	  started += c.uninline_started;
	  passed += c.uninline_passed;
	  failed += c.uninline_failed;
	  skipped += c.uninline_skipped;
	}
      }
      f->open_object_section(tag);
      {
	f->dump_stream("start_time") << ctrs.start_time;
	std::string path = ctrs.origin_path;
	if (path == "") {
	  path = "/";
	} else if (path.starts_with("~mds")) {
	  path = "~mdsdir";
	}
	f->dump_string("path", path);
	f->dump_int("uninline_started", started);
	f->dump_int("uninline_passed", passed);
	f->dump_int("uninline_failed", failed);
	f->dump_int("uninline_skipped", skipped);
      }
      f->close_section(); // tag
    }
    f->close_section(); // scrub_stats
  }

  f->close_section(); // result
}

// 中止阶段撤销尚在队列里的对象状态，并清除远端等待记录。
void ScrubStack::abort_pending_scrubs() {
  // 持有主锁统一修改链表与应答表，避免应答处理同时重排对象。
  ceph_assert(ceph_mutex_is_locked_by_me(mdcache->mds->mds_lock));
  // 仅允许已请求清栈的路径执行批量撤销。
  ceph_assert(clear_stack);

  // 按对象类型对消初始化时登记的待办。
  auto abort_one = [this](MDSCacheObject *obj) {
    if (CInode *in = dynamic_cast<CInode*>(obj))  {
      // 同时关闭校验和迁出标志，不更新成功检查版本。
      in->scrub_aborted();
    } else if (CDir *dir = dynamic_cast<CDir*>(obj)) {
      // 放弃分片的检查状态及待办，不沿正常完成路径更新版本。
      dir->scrub_aborted();
      // 归还分片入队时单独取得的权威固定。
      dir->auth_unpin(this);
    } else {
      // 意外的对象类型没有对应撤销流程，直接终止。
      ceph_abort(0 == "dentry in scrub stack");
    }
  };
  // 先撤销尚未派发的对象，再处理仍在等待链上的对象。
  for (auto it = scrub_stack.begin(); !it.end(); ++it)
    abort_one(*it);
  // 等待项和就绪项共用挂钩，分别遍历两条链。
  for (auto it = scrub_waiting.begin(); !it.end(); ++it)
    abort_one(*it);

  // 批量清空链表和总数，此处未逐项调用 dequeue 归还队列引用。
  stack_size = 0;
  scrub_stack.clear();
  scrub_waiting.clear();

  // 已清除挂钩，注销远端等待时只归还名额且不触发调度。
  for (auto& p : remote_scrubs)
    remove_from_waiting(p.first, false);
  // 废弃原应答集合，后到的消息不能再匹配这些记录。
  remote_scrubs.clear();

  // 清栈结束后重新允许根任务入队。
  clear_stack = false;
}

// 协调者向当前在线的其他 rank 广播同一控制操作。
void ScrubStack::send_state_message(int op) {
  MDSRank *mds = mdcache->mds;
  set<mds_rank_t> up_mds;
  // 从当前 MDSMap 获取目标集合，避免向已离线的 rank 发送。
  mds->get_mds_map()->get_up_mds_set(up_mds);
  for (auto& r : up_mds) {
    // 零号 rank 直接执行本地控制逻辑，无需向自己发消息。
    if (r == 0)
      continue;
    // 每个接收方各用一条消息，此处不建立逐个应答的等待集合。
    auto m = make_message<MMDSScrub>(op);
    mds->send_message_mds(m, r);
  }
}

// 请求中止本地检查，协调者还要通过后续轮询确认同伴状态。
void ScrubStack::scrub_abort(Context *on_finish) {
  // 在主锁下记录中止轮次并封住新任务入口。
  ceph_assert(ceph_mutex_is_locked_by_me(mdcache->mds->mds_lock));

  dout(10) << __func__ << ": aborting with " << scrubs_in_progress
           << " scrubs in progress and " << stack_size << " in the"
           << " stack" << dendl;

  // 只有零号 rank 发起广播，同伴收到命令后只执行本地部分。
  if (mdcache->mds->get_nodeid() == 0) {
    // 标记中止边界，不能用这轮及更早的报告判定中止已结束。
    scrub_epoch_last_abort = scrub_epoch;
    // 即使任务表为空也继续轮询同伴。
    scrub_any_peer_aborting = true;
    // 通知其他 rank 停止派发并清除剩余任务。
    send_state_message(MMDSScrub::OP_ABORT);
  }

  // 先设置清栈标志，后续调度即使被回调唤醒也不会再派发。
  clear_stack = true;
  // 过渡期由调度器等在途计数归零后统一清理。
  if (scrub_in_transition_state()) {
    // 远端控制消息没有本地调用者，只有非空回调需要暂存。
    if (on_finish)
      control_ctxs.push_back(on_finish);
    return;
  }

  // 空闲或已暂停时直接撤销剩余队列。
  abort_pending_scrubs();
  // 已暂停的调度器在清空后仍保留暂停语义。
  if (state != STATE_PAUSED)
    set_state(STATE_IDLE);

  // 立即路径只确认本地清理，不等待同伴下一轮统计。
  if (on_finish)
    on_finish->complete(0);
}

// 暂停保留队列内容，推迟到本地在途工作结束再通知。
void ScrubStack::scrub_pause(Context *on_finish) {
  // 用主锁串行化暂停判断与校验回调对在途状态的更新。
  ceph_assert(ceph_mutex_is_locked_by_me(mdcache->mds->mds_lock));

  dout(10) << __func__ << ": pausing with " << scrubs_in_progress
           << " scrubs in progress and " << stack_size << " in the"
           << " stack" << dendl;

  // 协调者先向同伴广播，再检查本地是否允许暂停。
  if (mdcache->mds->get_nodeid() == 0)
    send_state_message(MMDSScrub::OP_PAUSE);

  // abort is in progress
  // 清栈优先，拒绝在中止期间追加暂停请求。
  if (clear_stack) {
    // 有本地等待者时立即返回参数错误，不把它放入控制列表。
    if (on_finish)
      on_finish->complete(-EINVAL);
    return;
  }

  // 此布尔值为真表示需要延后完成。
  bool done = scrub_in_transition_state();
  if (done) {
    // 切至暂停过渡态，使后续调度只检查在途工作是否结束。
    set_state(STATE_PAUSING);
    // 暂存调用者，等待最后一个回调或恢复命令给出结果。
    if (on_finish)
      control_ctxs.push_back(on_finish);
    return;
  }

  // 空闲或已经暂停时直接确认暂停，不清理队列。
  set_state(STATE_PAUSED);
  // 只有带本地回调的请求需要显式通知。
  if (on_finish)
    on_finish->complete(0);
}

// 恢复时区分撤销未完成的暂停和重新启动已暂停的队列。
bool ScrubStack::scrub_resume() {
  // 持主锁检查清栈标志，避免恢复与中止同时修改派发状态。
  ceph_assert(ceph_mutex_is_locked_by_me(mdcache->mds->mds_lock));
  dout(20) << __func__ << ": state=" << state << dendl;

  // 零号 rank 在处理自身状态前先通知同伴恢复。
  if (mdcache->mds->get_nodeid() == 0)
    send_state_message(MMDSScrub::OP_RESUME);

  int r = 0;

  // 清栈期间拒绝恢复，保持原调度状态。
  if (clear_stack) {
    r = -EINVAL;
  // 暂停尚未完成时回到运行态，已有在途回调仍会驱动调度。
  } else if (state == STATE_PAUSING) {
    set_state(STATE_RUNNING);
    // 以取消结果结束等待中的暂停请求。
    complete_control_contexts(-ECANCELED);
  // 已完全暂停时不能依赖在途回调，需要主动重启调度。
  } else if (state == STATE_PAUSED) {
    set_state(STATE_RUNNING);
    // 按当前并发预算继续处理保留的队列。
    kick_off_scrubs();
  }

  // 返回类型为 bool，调用方实际收到零或一，无法取得原始负错误码。
  return r;
}

// send current scrub summary to cluster log
void ScrubStack::clog_scrub_summary(CInode *in) {
  if (in) {
    std::string what;
    if (clear_stack) {
      what = "aborted";
    } else if (in->scrub_is_in_progress()) {
      what = "queued";
    } else {
      what = "completed";
    }
    clog->info() << "scrub " << what << " for path: " << scrub_inode_path(in);
  }

  clog->info() << "scrub summary: " << scrub_summary();
}

// 将对象移交和统计轮询分交给各自的协议处理函数。
void ScrubStack::dispatch(const cref_t<Message> &m)
{
  switch (m->get_type()) {
  // 检查消息同时承载工作请求、应答和控制命令。
  case MSG_MDS_SCRUB:
    handle_scrub(ref_cast<MMDSScrub>(m));
    break;

  // 统计消息由发送方身份决定是轮询还是应答。
  case MSG_MDS_SCRUB_STATS:
    handle_scrub_stats(ref_cast<MMDSScrubStats>(m));
    break;

  // 此入口只接受上述两种消息，其他类型视为分派错误。
  default:
    derr << " scrub stack unknown message " << m->get_type() << dendl_impl;
    ceph_abort_msg("scrub stack unknown message");
  }
}

// 孤儿清除路径在标记清除状态前尝试移除 inode 的队列项。
bool ScrubStack::remove_inode_if_stacked(CInode *in) {
  MDSCacheObject *obj = dynamic_cast<MDSCacheObject*>(in);
  // 共用挂钩可识别就绪或等待链上的对象。
  if(obj->item_scrub.is_on_list()) {
    dout(20) << "removing inode " << *in << " from scrub_stack" << dendl;
    // 仅释放队列引用、摘链并减少总数，此处没有结算任务头待办。
    obj->put(MDSCacheObject::PIN_SCRUBQUEUE);
    obj->item_scrub.remove_myself();
    stack_size--;
    // 返回真表示确实摘除了队列项。
    return true;
  }
  // 未挂链时不改计数，已派发的校验也不会在这里被取消。
  return false;
}

// 按操作码处理分片或整个 inode 的移交，并接收协调者的控制命令。
void ScrubStack::handle_scrub(const cref_t<MMDSScrub> &m)
{

  // 发送方 rank 既是回复目标，也是应答去重的依据。
  mds_rank_t from = mds_rank_t(m->get_source().num());
  dout(10) << __func__ << " " << *m << " from mds." << from << dendl;

  switch (m->get_op()) {
  // 目录权威发来范围，由本地对照当前叶分片决定能承接哪些工作。
  case MMDSScrub::OP_QUEUEDIR:
    {
      // 接收端要求目录 inode 已在缓存中，此处没有缺失时重新查找的分支。
      CInode *diri = mdcache->get_inode(m->get_ino());
      ceph_assert(diri);

      // 暂存本轮可处理的分片，完成冻结检查前不逐个入队。
      std::vector<CDir*> dfs;
      // 一条应答只携带一个脏标志，表示候选中至少有一个脏分片。
      bool has_dirty_dirfrag = false;
      // 多个冻结分片共用一个重放原消息的完成点。
      MDSGatherBuilder gather(g_ceph_context);
      frag_vec_t frags;
      // 发送后分片树可能改变，按接收时的叶子展开请求范围。
      diri->dirfragtree.get_leaves(frags);
      // 逐个处理发送方合并过的分片范围。
      for (const auto& fg : m->get_frags()) {
	// 针对每个请求范围扫描当前所有叶子。
	for (auto f : frags) {
	  // 当前叶子未被该范围完整覆盖时跳过。
	  if (!fg.contains(f)) {
	    dout(20) << __func__ << " skipping " << f << dendl;
	    continue;
	  }
	  // 尝试取得当前分片，无法打开时不把它列入应答。
	  CDir *dir = diri->get_or_open_dirfrag(mdcache, f);
	  if (!dir) {
	    dout(10) << __func__ << " no frag " << f << dendl;
	    continue;
	  }
	  // 权威已转移的分片留给发送方再次核对。
	  if (!dir->is_auth()) {
	    dout(10) << __func__ << " not auth " << *dir << dendl;
	    continue;
	  }
	  // 暂时无法固定权威时等待解冻，随后整条消息重新判断。
	  if (!dir->can_auth_pin()) {
	    dout(10) << __func__ << " can't auth pin " << *dir <<  dendl;
	    dir->add_waiter(CDir::WAIT_UNFREEZE, gather.new_sub());
	    continue;
	  }
          // 记录分片存在未持久化的修改，供目录统计校验参考。
          if (dir->is_dirty()) {
            dout(10) << __func__ << " found dirty remote dirfrag " << *dir <<  dendl;
            has_dirty_dirfrag = true;
	  }
	  // 收集通过权威和冻结检查的本地分片。
	  dfs.push_back(dir);
	}
      }

      // 只要有一个解冻等待，就推迟整批入队和回复。
      if (gather.has_subs()) {
	// 保留原消息而非当前分片指针，重放时重新读取分片树。
	gather.set_finisher(new C_MDS_RetryMessage(mdcache->mds, m));
	// 等全部子等待完成后再交回消息分派路径。
	gather.activate();
	return;
      }

      // 初始应答范围为空，未接管任何分片时也要回信。
      fragset_t queued;
      // 有候选分片时才需要本地任务头。
      if (!dfs.empty()) {
	ScrubHeaderRef header;
	// 已有同标签工作时共享其待办和迁出统计。
	if (auto it = scrubbing_map.find(m->get_tag()); it != scrubbing_map.end()) {
	  header = it->second;
	} else {
	  // 首次接收此标签时用消息选项创建本 rank 的任务头。
	  header = std::make_shared<ScrubHeader>(m->get_tag(), m->is_internal_tag(),
						 m->is_force(), m->is_recursive(),
						 m->is_repair());
	  // 保留原始扫描起点，不把此次转发的目录当作根。
	  header->set_origin(m->get_origin());
	  // 加入本地任务表，使后续轮询能够发现这批工作。
	  scrubbing_map.emplace(header->get_tag(), header);
	}

	// 将通过筛选的分片逐个列入应答范围并优先排队。
	for (auto dir : dfs) {
	  // 先记范围再尝试入队，未按返回值剔除忙或正在清除的分片。
	  queued.insert_raw(dir->get_frag());
	  _enqueue(dir, header, true);
	}
	// 压缩应答范围后尝试调度，不等分片检查全部完成。
	queued.simplify();
	kick_off_scrubs();
      }

      // 回传本轮列出的范围和脏标志，省略请求侧的检查选项。
      auto r = make_message<MMDSScrub>(MMDSScrub::OP_QUEUEDIR_ACK, m->get_ino(),
				       std::move(queued), m->get_tag(),
				       inodeno_t(), false, false, false, false, has_dirty_dirfrag);
      // 向原发送方回复，空范围同样能解除对本 rank 的等待。
      mdcache->mds->send_message_mds(r, from);
    }
    break;
  // 分片应答只补充已排范围，目录 inode 仍由发送端继续处理。
  case MMDSScrub::OP_QUEUEDIR_ACK:
    {
      // 按目录号定位本地等待对象，代码要求它仍在缓存中。
      CInode *diri = mdcache->get_inode(m->get_ino());
      ceph_assert(diri);
      // 先匹配等待记录和标签，避免迟到应答串入其他任务。
      auto it = remote_scrubs.find(diri);
      if (it != remote_scrubs.end() &&
	  m->get_tag() == it->second.tag) {
	// 只有首次移除预期来源成功时才合并其应答。
	if (it->second.gather_set.erase(from)) {
	  // 将本次返回的范围并入跨重试保留的分片集合。
	  auto &queued = diri->scrub_queued_frags();
	  // 只合并对端实际回报的范围，未覆盖部分下次仍可重新派发。
	  for (auto &fg : m->get_frags())
	    queued.insert_raw(fg);
	  // 合并后压缩范围，便于按新的叶分片判断覆盖关系。
	  queued.simplify();

	  // 最后一个预期来源答复后才解除整个目录的等待。
	  if (it->second.gather_set.empty()) {
	    // 先移除旧批次，防止重入调度时与下一批转发冲突。
	    remote_scrubs.erase(it);

	    const auto& header = diri->get_scrub_header();
	    // 以收齐应答时的统计轮次保护刚转发的标签。
	    header->set_epoch_last_forwarded(scrub_epoch);
	    // 此处只读取最后一条应答的脏标志，之前的应答没有在这里累积。
	    if (m->is_remote_dirfrag_dirty())
	      // 目录统计不一致时，校验流程可据此暂按通过处理。
	      diri->mark_dirty_remote_dirfrag_scrubbed();
	    // 将目录放回队首，重新检查权威和尚未覆盖的分片。
	    remove_from_waiting(diri);
	  }
	}
      }
    }
    break;
  // 整个 inode 的接收方同时接手发送方已记录的分片进度。
  case MMDSScrub::OP_QUEUEINO:
    {
      // 通过消息中的 inode 号取得本地缓存对象，缺失会触发断言。
      CInode *in = mdcache->get_inode(m->get_ino());
      ceph_assert(in);

      ScrubHeaderRef header;
      // 同一标签的不同移交共用本地任务头。
      if (auto it = scrubbing_map.find(m->get_tag()); it != scrubbing_map.end()) {
	header = it->second;
      } else {
	// 未见该标签时按原始选项建头，不重新生成标签。
	header = std::make_shared<ScrubHeader>(m->get_tag(), m->is_internal_tag(),
					       m->is_force(), m->is_recursive(),
					       m->is_repair());
	// 复制最初的扫描根并登记到本地任务表。
	header->set_origin(m->get_origin());
	scrubbing_map.emplace(header->get_tag(), header);
      }

      // 先尝试初始化 inode，随后恢复分片范围，避免初始化清空已有进度。
      _enqueue(in, header, true);
      // 此处无条件覆盖分片集合，未根据入队返回值分支。
      in->scrub_queued_frags() = m->get_frags();
      // 尝试本地派发，可能因权威再次变化而继续转发。
      kick_off_scrubs();

      fragset_t queued;
      // 整 inode 应答只用编号和标签关联等待记录，不返回校验结果。
      auto r = make_message<MMDSScrub>(MMDSScrub::OP_QUEUEINO_ACK, m->get_ino(),
				       std::move(queued), m->get_tag());
      // 发送方收到此应答即可结束自己的对象待办。
      mdcache->mds->send_message_mds(r, from);
    }
    break;
  // 处理整 inode 移交应答，本地不再继续遍历该对象。
  case MMDSScrub::OP_QUEUEINO_ACK:
    {
      CInode *in = mdcache->get_inode(m->get_ino());
      ceph_assert(in);
      // 以缓存对象定位待应答项。
      auto it = remote_scrubs.find(in);
      // 标签和来源必须同时匹配，已消费的来源无法重复结算。
      if (it != remote_scrubs.end() &&
	  m->get_tag() == it->second.tag &&
	  it->second.gather_set.erase(from)) {
	// 整 inode 只发给一个权威，消费该来源后集合必须为空。
	ceph_assert(it->second.gather_set.empty());
	remote_scrubs.erase(it);

	// 先退还等待名额但禁止立即派发，避免刚移交的对象再次被选中。
	remove_from_waiting(in, false);
	// 从就绪链彻底摘除并释放队列引用。
	dequeue(in);

	const auto& header = in->get_scrub_header();
	// 在关闭本地待办前标记移交轮次，避免统计过早宣告结束。
	header->set_epoch_last_forwarded(scrub_epoch);
	// 本地不再执行校验或迁出，依次关闭两个标志后只结算一份待办。
	in->scrub_finished();
	in->uninline_finished();

	// 对象和远端记录均已收尾，现在可调度其他工作。
	kick_off_scrubs();
      }
    }
    break;
  // 来自同伴的中止请求不带本地命令完成回调。
  case MMDSScrub::OP_ABORT:
    scrub_abort(nullptr);
    break;
  // 暂停复用本地状态机，已有在途工作仍需自行完成。
  case MMDSScrub::OP_PAUSE:
    scrub_pause(nullptr);
    break;
  // 恢复由本地状态决定取消暂停还是重启队列。
  case MMDSScrub::OP_RESUME:
    scrub_resume();
    break;
  // 未知操作无法确定应答语义，作为协议错误终止。
  default:
    derr << " scrub stack unknown scrub operation " << m->get_op() << dendl_impl;
    ceph_abort_msg("scrub stack unknown scrub operation");
  }
}

// 统计协议由零号 rank 发起轮询，其他 rank 回报活跃标签和已结束任务的明细。
void ScrubStack::handle_scrub_stats(const cref_t<MMDSScrubStats> &m)
{
  // 通过来源 rank 区分轮询和应答，并确定统计槽位。
  mds_rank_t from = mds_rank_t(m->get_source().num());
  dout(7) << __func__ << " " << *m << " from mds." << from << dendl;

  // 收到协调者的消息时，先按上一轮边界判断本地活跃情况。
  if (from == 0) {
    // 本地轮次与收到的轮次不连续时，先校准到对方的前一轮。
    if (scrub_epoch != m->get_epoch() - 1) {
      scrub_epoch = m->get_epoch() - 1;
      // 扫描所有本地任务头，只调整曾经记录过转发的标签。
      for (auto& p : scrubbing_map) {
	if (p.second->get_epoch_last_forwarded())
	  // 将旧转发保守地算到刚过去的轮次，避免失步后过早清除任务。
	  p.second->set_epoch_last_forwarded(scrub_epoch);
      }
    }
    // 分别汇总是否需要更新摘要和裁剪本地日志。
    bool any_finished = false;
    bool any_repaired = false;
    // 活跃标签单独上报，失败明细与计数只在移除任务头时打包。
    std::set<std::string> scrubbing_tags;
    std::unordered_map<std::string, std::unordered_map<int, std::vector<_inodeno_t>>> uninline_failed_meta_info;
    std::unordered_map<_inodeno_t, std::string> paths;
    std::unordered_map<std::string, std::vector<uint64_t>> counters;

    // 逐个检查本地标签，删除当前头时同步推进迭代器。
    for (auto it = scrubbing_map.begin(); it != scrubbing_map.end(); ) {
      auto& header = it->second;
      // 还有本地待办或刚完成移交时，即使对方未列出标签也继续报告活跃。
      if (header->get_num_pending() ||
	  header->get_epoch_last_forwarded() >= scrub_epoch) {
	scrubbing_tags.insert(it->first);
	++it;
      // 只有协调者明确更新活跃集合且不再包含此标签时才能移除。
      } else if (m->is_finished(it->first)) {
	any_finished = true;
	// 汇总本批结束的任务是否有过修复，稍后只请求一次日志裁剪。
	if (header->get_repaired())
	  any_repaired = true;
	// 将该标签按错误码分组的失败明细复制到应答中。
	auto& ufi = header->get_uninline_failed_info();
	uninline_failed_meta_info[it->first] = ufi;
	// 清空已交出的明细，再按 inode 号移交路径节点。
	ufi.clear();
	paths.merge(header->get_paths());
	// 同键冲突会让节点留在原表，此处要求路径全部移出。
	ceph_assert(header->get_paths().size() == 0);
	// 按消息约定排列开始、成功、失败、跳过四个累计次数。
	std::vector<uint64_t> c{header->get_uninline_started(),
				header->get_uninline_passed(),
				header->get_uninline_failed(),
				header->get_uninline_skipped()
	};
	// 计数以原标签为键，供协调者写入当前来源的槽位。
	counters[header->get_tag()] = c;
	// 数据已装入本轮应答，移除本地标签并继续遍历。
	scrubbing_map.erase(it++);
      } else {
	// 没有全局完成依据时保留任务头，等待下一轮通知。
	++it;
      }
    }

    // 完成本地判断后切换至收到的新轮次。
    scrub_epoch = m->get_epoch();

    // 应答同时携带活跃集合、已结束任务的结果和本地清栈标志。
    auto ack = make_message<MMDSScrubStats>(scrub_epoch,
					    std::move(scrubbing_tags),
					    std::move(uninline_failed_meta_info),
					    std::move(paths),
					    std::move(counters),
					    clear_stack);
    // 将本轮结果送回零号 rank，发送后不等待二次确认。
    mdcache->mds->send_message_mds(ack, 0);

    // 只有移除过任务头才刷新完成摘要。
    if (any_finished)
      clog_scrub_summary();
    // 本批有修复才请求裁剪本 rank 的元数据日志。
    if (any_repaired)
      mdcache->mds->mdlog->trim_all();
  } else {
    // 协调者仅接纳当前轮次且来源下标有效的报告。
    if (scrub_epoch == m->get_epoch() &&
	(size_t)from < mds_scrub_stats.size()) {
      // 按来源覆盖最近一次确认、活跃集合和清栈状态。
      auto& stat = mds_scrub_stats[from];
      stat.epoch_acked = m->get_epoch();
      stat.scrubbing_tags = m->get_scrubbing_tags();
      stat.aborting = m->is_aborting();
      // 已结束任务的失败明细按标签留存，不因收到其他标签而清空。
      for (auto& [scrub_tag, errno_map] : m->get_uninline_failed_meta_info()) {
	stat.uninline_failed_meta_info[scrub_tag] = errno_map;
      }
      // 补入失败路径，已有同一 inode 键时保留原记录。
      stat.paths.insert(m->get_paths().begin(), m->get_paths().end());;
      // 按发送顺序解读四项累计值，覆盖快照可避免重复报告被累加。
      for (auto& [tag, v] : m->get_counters()) {
	stat.counters[tag].uninline_started = v[0];
	stat.counters[tag].uninline_passed = v[1];
	stat.counters[tag].uninline_failed = v[2];
	stat.counters[tag].uninline_skipped = v[3];
      }
    }
  }
}

// 将各 rank 已收集的迁出失败登记到协调者的损坏表。
void ScrubStack::move_uninline_failures_to_damage_table()
{
  auto mds = mdcache->mds;

  // 逐个来源槽位处理，保留执行迁出操作的 rank 编号。
  for (mds_rank_t rank = 0; rank < (mds_rank_t)mds_scrub_stats.size(); rank++) {
    auto& ufmi = mds_scrub_stats[rank].uninline_failed_meta_info;
    auto& paths = mds_scrub_stats[rank].paths;

    // 先按检查标签区分不同轮任务。
    for (const auto& [scrub_tag, errno_ino_vec_map] : ufmi) {
      // 再按对象修改返回码展开同类失败。
      for (const auto& [errno_, ino_vec] : errno_ino_vec_map) {
	// 每个失败 inode 都要附上来源、标签和当时的路径。
	for (auto ino : ino_vec) {
	  // 路径缺失时下标访问生成空字符串，仍向损坏表报告。
	  mds->damage_table.notify_uninline_failed(ino, rank, errno_, scrub_tag, paths[ino]);
	}
      }
    }
    // 清除已消费的失败明细与路径，历史计数按独立期限保留。
    ufmi.clear();
    paths.clear();
    // do not clear the counters map; we'll clear them later:
    // - on user request or
    // - after a grace period
  }
}

// 零号 rank 在周期回调中判断全局完成条件并启动下一轮统计。
void ScrubStack::advance_scrub_status()
{
  // 无本地标签且无需核实同伴中止状态时停止轮询。
  if (!scrub_any_peer_aborting && scrubbing_map.empty())
    return;

  MDSRank *mds = mdcache->mds;

  set<mds_rank_t> up_mds;
  // 按本轮在线集合确定广播目标和统计表所需的最大下标。
  mds->get_mds_map()->get_up_mds_set(up_mds);
  // 协调者自身在线，因此这里预期集合非空。
  auto up_max = *up_mds.rbegin();

  // 默认只轮询，收集到可靠的全局视图后才允许发布活跃集合。
  bool update_scrubbing = false;
  std::set<std::string> scrubbing_tags;

  // 只有零号 rank 在线时可直接使用本地进度判断完成。
  if (up_max == 0) {
    update_scrubbing = true;
    scrub_any_peer_aborting = false;
  // 旧统计表足以容纳当前最大 rank 时才检查上轮确认情况。
  } else if (mds_scrub_stats.size() > (size_t)(up_max)) {
    bool any_aborting = false;
    bool fully_acked = true;
    // 这里遍历现有全部槽位，并未按当前在线集合逐项过滤。
    for (const auto& stat : mds_scrub_stats) {
      // 仍在清栈或确认轮次未越过中止边界，都不能排除中止尚未结束。
      if (stat.aborting || stat.epoch_acked <= scrub_epoch_last_abort)
	any_aborting = true;
      // 缺少本轮确认时整轮不完整，旧标签集合也不参与合并。
      if (stat.epoch_acked != scrub_epoch) {
	fully_acked = false;
	continue;
      }
      // 同一标签只要有一个来源报告活跃就应继续保留。
      scrubbing_tags.insert(stat.scrubbing_tags.begin(),
			    stat.scrubbing_tags.end());
    }
    // 所有槽位都越过中止边界且不再清栈后，解除额外轮询要求。
    if (!any_aborting)
      scrub_any_peer_aborting = false;
    // 只有整轮收齐才能记作判断连续性的基准。
    if (fully_acked) {
      // handle_scrub_stats() reports scrub is still in-progress if it has
      // forwarded any object to other mds since previous epoch. Let's assume,
      // at time 'A', we got scrub stats from all mds for previous epoch. If
      // a scrub is not reported by any mds, we know there is no forward of
      // the scrub since time 'A'. So we can consider the scrub is finished.
      // 连续两轮收齐才允许依据活跃集合判定结束，覆盖跨轮移交窗口。
      if (scrub_epoch_fully_acked + 1 == scrub_epoch)
	update_scrubbing = true;
      // 即使前一轮有缺口，也把本轮记为下一次比较的起点。
      scrub_epoch_fully_acked = scrub_epoch;
    }
  }

  // 用最大 rank 加一调整槽位数，让 rank 编号可以直接作下标。
  if (mds_scrub_stats.size() != (size_t)up_max + 1)
    mds_scrub_stats.resize((size_t)up_max + 1);
  // 协调者不向自己发消息，预先登记下一轮的本地确认。
  mds_scrub_stats.at(0).epoch_acked = scrub_epoch + 1;

  bool any_finished = false;
  bool any_repaired = false;

  // 将本地任务头与同伴上报的集合逐一比对。
  for (auto it = scrubbing_map.begin(); it != scrubbing_map.end(); ) {
    auto& header = it->second;
    // 本地尚有待办或本轮发生过移交时不能释放标签。
    if (header->get_num_pending() ||
	header->get_epoch_last_forwarded() >= scrub_epoch) {
      // 需要向同伴发布集合时补入本地仍活跃的标签。
      if (update_scrubbing && up_max != 0)
	scrubbing_tags.insert(it->first);
      ++it;
    // 本地已无待办和近期移交，且可靠的全局集合中也没有此标签才结束。
    } else if (update_scrubbing && !scrubbing_tags.count(it->first)) {
      // no longer being scrubbed globally
      any_finished = true;
      // 只要一个结束的本地任务报告修复，本轮就需请求日志裁剪。
      if (header->get_repaired())
	any_repaired = true;
      // 将协调者自身的失败明细放入零号槽位。
      auto& ufmi = mds_scrub_stats[0].uninline_failed_meta_info;
      ufmi[it->first] = header->get_uninline_failed_info();
      // 移入本地失败路径，随后处理所有槽位已收到的明细。
      mds_scrub_stats[0].paths.merge(header->get_paths());
      // 此次只消费当前已收集的报告，后到的同伴明细由应答处理另行保存。
      move_uninline_failures_to_damage_table();

      // 把本地累计值复制到独立计数表，任务头移除后仍能查询。
      auto& c = mds_scrub_stats[0].counters;
      // 若记录此前已过期，此次下标访问会按默认值重新创建。
      auto& sc = c[header->get_tag()];
      sc.uninline_started = header->get_uninline_started();
      sc.uninline_passed = header->get_uninline_passed();
      sc.uninline_failed = header->get_uninline_failed();
      sc.uninline_skipped = header->get_uninline_skipped();

      // 移除已完成标签并保留下一条记录的迭代位置。
      scrubbing_map.erase(it++);
    } else {
      // 缺少可靠确认或同伴仍在工作时保留本地头。
      ++it;
    }
  }

  // 先推进轮次，使随后收到的应答可按新轮次过滤。
  ++scrub_epoch;
  // 逐个向本轮在线的非零 rank 发送统计请求。
  for (auto& r : up_mds) {
    // 本地确认已写入零号槽位，无需回发消息。
    if (r == 0)
      continue;
    // 带集合的消息允许同伴判断完成，只带轮次的消息仅要求上报。
    auto m = update_scrubbing ?
	make_message<MMDSScrubStats>(scrub_epoch, scrubbing_tags) :
	make_message<MMDSScrubStats>(scrub_epoch);
    // 等待后续消息分派写回各自槽位，本次周期回调不阻塞。
    mds->send_message_mds(m, r);
  }

  // 批量移除标签后统一发布一次摘要。
  if (any_finished)
    clog_scrub_summary();
  // 仅对本地已修复的结束任务请求日志裁剪。
  if (any_repaired)
    mdcache->mds->mdlog->trim_all();
}

// MDSRank 通知故障时，按失效方在协议中的职责决定中止或重试。
void ScrubStack::handle_mds_failure(mds_rank_t mds)
{
  // 零号协调者丢失后无法继续原统计轮次，转入本地中止流程。
  if (mds == 0) {
    scrub_abort(nullptr);
    return;
  }

  // 延后到遍历结束再调度，避免重入时改动正在扫描的远端表。
  bool kick = false;
  // 每个等待中的 inode 都可能向失效 rank 派过工作。
  for (auto it = remote_scrubs.begin(); it != remote_scrubs.end(); ) {
    // 仅当失效方确实欠应答且移除后已无其他来源时才唤醒。
    if (it->second.gather_set.erase(mds) &&
	it->second.gather_set.empty()) {
      CInode *in = it->first;
      // 先撤销旧批次，故障不会被当作成功应答写入已排范围。
      remote_scrubs.erase(it++);
      // 归还等待名额并回到就绪链，稍后按最新权威重新判断。
      remove_from_waiting(in, false);
      kick = true;
    } else {
      // 其他来源尚未答复或本就没有等待该 rank 时继续保留记录。
      ++it;
    }
  }
  // 只在解除过等待后统一重启调度。
  if (kick)
    kick_off_scrubs();
}

// 发起独立的内部请求，将文件内联数据迁出交给 MDCache。
void ScrubStack::uninline_data(CInode *in, Context *fin)
{
  dout(10) << "(uninline_data) starting data uninlining for " << *in << dendl;

  // 内部操作码决定后续由 uninline_data_work 获取锁并检查当前数据。
  MDRequestRef mdr = in->mdcache->request_start_internal(CEPH_MDS_OP_UNINLINE_DATA);
  // 以 inode 号标识目标，无需根据原始根路径重新定位文件。
  mdr->set_filepath(filepath(in->ino()));
  // 只处理当前版本，底层对象写入另从快照域取得快照上下文。
  mdr->snapid = CEPH_NOSNAP;
  // 禁止提前答复，让内部请求沿实际完成路径收尾。
  mdr->no_early_reply = true;
  // 由内部请求持有完成回调，调用者此处传入空操作上下文。
  mdr->internal_op_finish = fin;
  // 缓存层和异步写入回调都从第一个 inode 槽位取回目标。
  mdr->in[0] = in;

  // 等锁和异步写入期间固定权威，无内联数据、写失败和日志提交路径均会解除固定。
  in->auth_pin(this);
  // 交给缓存层分派，调用者可继续启动独立的磁盘校验。
  in->mdcache->dispatch_request(mdr);
}

// 动态更新历史计数的保留期限，实际淘汰留到周期回调。
void ScrubStack::handle_conf_change(const std::set<std::string>& changed)
{
  // 仅在保留期键发生变化时重读配置，缓存值保持天数单位。
  if (changed.count("mds_scrub_stats_review_period")) {
    _mds_scrub_stats_review_period = g_conf().get_val<uint64_t>("mds_scrub_stats_review_period");
  }
}
