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

#ifndef SCRUBSTACK_H_
#define SCRUBSTACK_H_

#include "CInode.h"
#include "MDSCacheObject.h"
#include "ScrubHeader.h"

#include "common/LogClient.h"
#include "common/ceph_time.h"
#include "include/elist.h"
#include "include/cephfs/types.h" // for mds_rank_t

class MDCache;
class MMDSScrub;
class MMDSScrubStats;
class Finisher;
class CDir;
class CDentry;

// 每个 MDS rank 用一个调度器管理本地检查，零号 rank 另负责汇总全局进度。
class ScrubStack {
public:
  // 借用所属 rank 的组件，两条侵入式链表共用对象上的同一个挂钩。
  ScrubStack(MDCache *mdc, LogChannelRef &clog, Finisher *finisher_) :
    mdcache(mdc),
    clog(clog),
    finisher(finisher_),
    scrub_stack(member_offset(MDSCacheObject, item_scrub)),
    scrub_waiting(member_offset(MDSCacheObject, item_scrub)) {
      // 配置按天指定统计保留期，后续由配置变更回调刷新。
      _mds_scrub_stats_review_period = g_conf().get_val<uint64_t>("mds_scrub_stats_review_period");
    }
  // 析构前调用方应已排空就绪队列并等到在途计数归零。
  ~ScrubStack() {
    ceph_assert(scrub_stack.empty());
    ceph_assert(!scrubs_in_progress);
  }
  /**
   * Put the inode at either the top or bottom of the stack, with the
   * given scrub params, and kick off more scrubbing.
   * @param in The inode to scrub
   * @param header The ScrubHeader propagated from wherever this scrub
   */
  // 登记新的根任务，top 为真时优先入队，返回值只反映提交阶段。
  int enqueue(CInode *in, ScrubHeaderRef& header, bool top);
  /**
   * Abort an ongoing scrub operation. The abort operation could be
   * delayed if there are in-progress scrub operations on going. The
   * caller should provide a context which is completed after all
   * in-progress scrub operations are completed and pending inodes
   * are removed from the scrub stack (with the context callbacks for
   * inodes completed with -ECANCELED).
   * @param on_finish Context callback to invoke after abort
   */
  // 停止派发并清除剩余对象，可选回调只等待本地中止流程。
  void scrub_abort(Context *on_finish);

  /**
   * Pause scrub operations. Similar to abort, pause is delayed if
   * there are in-progress scrub operations on going. The caller
   * should provide a context which is completed after all in-progress
   * scrub operations are completed. Subsequent scrub operations are
   * queued until scrub is resumed.
   * @param on_finish Context callback to invoke after pause
   */
  // 保留队列并等待本地在途计数归零，恢复操作可取消尚未完成的暂停。
  void scrub_pause(Context *on_finish);

  /**
   * Resume a paused scrub. Unlike abort or pause, this is instantaneous.
   * Pending pause operations are cancelled (context callbacks are
   * invoked with -ECANCELED).
   * @returns 0 (success) if resumed, -EINVAL if an abort is in-progress.
   */
  // 实际签名会把成功的零转成假，把中止期间的负错误码转成真。
  bool scrub_resume();

  /**
   * Get the current scrub status as human readable string. Some basic
   * information is returned such as number of inodes pending abort/pause.
   */
  void scrub_status(Formatter *f);

  /**
   * Get a high level scrub status summary such as current scrub state
   * and scrub paths.
   */
  std::string_view scrub_summary();

  // 仍有标签等待全局确认时摘要含有额外内容，不算完全空闲。
  static bool is_idle(std::string_view state_str) {
    return state_str == "idle";
  }

  // 只查询就绪链表，所有对象都在等待时也会返回假。
  bool is_scrubbing() const { return !scrub_stack.empty(); }

  // 零号 rank 定期汇总统计轮次并向同伴发布活跃标签。
  void advance_scrub_status();

  // 协调者失效时中止，同伴失效时解除对该 rank 的应答等待。
  void handle_mds_failure(mds_rank_t mds);

  // 接收 MDSRank 分派的检查操作和统计消息。
  void dispatch(const cref_t<Message> &m);

  // 孤儿 inode 排入清除流程前摘链，返回是否确实移除了队列项。
  bool remove_inode_if_stacked(CInode *in);

  // 将当前各 rank 积存的迁出失败按来源写入损坏表。
  void move_uninline_failures_to_damage_table();

  // 为已有 rank 槽位重置该标签的起点、开始时间和计数。
  void init_scrub_counters(std::string_view path, std::string_view tag);
  // 按标签清理历史计数，保留字 all 作用于全部标签。
  void purge_scrub_counters(std::string_view tag);
  // 零号 rank 在周期回调中按开始时间淘汰旧记录。
  void purge_old_scrub_counters(); // on tick
  // 只在保留期配置变化时刷新缓存天数。
  void handle_conf_change(const std::set<std::string>& changed);


  // 借所属缓存查询 inode、发起内部请求并访问 MDS 主锁。
  MDCache *mdcache;

protected:

  // reference to global cluster log client
  // 引用所属 rank 的集群日志通道，记录检查结果。
  LogChannelRef &clog;

  /// A finisher needed so that we don't re-enter kick_off_scrubs
  // 保存构造方传入的完成队列，本文件的校验回调直接重启调度。
  Finisher *finisher;

  /// The stack of inodes we want to scrub
  // 可立即尝试的 inode 和目录分片，优先从链首取。
  elist<MDSCacheObject*> scrub_stack;
  // 等待解冻、取回数据或远端应答的对象仍持有队列引用。
  elist<MDSCacheObject*> scrub_waiting;
  /// current number of dentries we're actually scrubbing
  // 等待项和在途校验共用的调度计数，不单独计入内联数据请求。
  int scrubs_in_progress = 0;
  // 两条链表合计的对象数，链间移动不改变总数。
  int stack_size = 0;

  // 每个等待远端响应的 inode 只允许存在一组应答记录。
  struct scrub_remote_t {
    // 用任务标签过滤同一 inode 上其他任务的迟到应答。
    std::string tag;
    // 尚欠应答的 rank 集合，移除最后一个成员后才能解除等待。
    std::set<mds_rank_t> gather_set;
  };
  // 以本地 inode 指针关联整 inode 转发或多分片转发。
  std::map<CInode*, scrub_remote_t> remote_scrubs;

  // 检查统计协议自己的轮次，与文件系统快照序号无关。
  unsigned scrub_epoch = 2;
  // 最近一次所有统计槽位都已确认的轮次，用于判断是否连续。
  unsigned scrub_epoch_fully_acked = 0;
  // 中止时记录的轮次，旧应答不能证明同伴已结束中止。
  unsigned scrub_epoch_last_abort = 2;
  // check if any mds is aborting scrub after mds.0 starts
  // 启动时先向同伴核实中止状态，即使本地没有标签也推进统计。
  bool scrub_any_peer_aborting = true;

  // 保存一个 rank 对一个标签的统计，任务头移除后仍可保留。
  struct scrub_counters_t {
    // 默认取创建记录时的粗粒度实时时钟，过期判断以此为起点。
    ceph::coarse_real_clock::time_point start_time = coarse_real_clock::now();
    // 入口初始化时复制的请求路径，不随目录改名更新。
    std::string origin_path;
    // 实际发起的内联数据迁出次数。
    uint64_t uninline_started = 0;
    // 日志提交已确认的迁出次数。
    uint64_t uninline_passed = 0;
    // 对象修改返回错误的次数。
    uint64_t uninline_failed = 0;
    // 按私有目录规则跳过的次数。
    uint64_t uninline_skipped = 0;
  };
  // 协调者按来源 rank 保存最近报告及等待转入损坏表的明细。
  struct scrub_stat_t {
    // 最近接纳的应答轮次，零表示尚未收到。
    unsigned epoch_acked = 0;
    // 该轮仍有待办或近期转发的标签集合。
    std::set<std::string> scrubbing_tags;
    // 报告方采样时是否仍要求清栈。
    bool aborting = false;
    // 先按任务标签再按错误码查找失败的 inode 序列。
    std::unordered_map<std::string, std::unordered_map<int, std::vector<_inodeno_t>>> uninline_failed_meta_info;
    // 在来源 rank 内按 inode 号补回失败时的路径。
    std::unordered_map<_inodeno_t, std::string> paths;
    // 各标签的统计快照，独立于失败明细保留。
    std::unordered_map<std::string, scrub_counters_t> counters; // map(scrub_tag -> counters)
  };
  // 下标直接使用 rank 编号，槽位零存放协调者本地数据。
  std::vector<scrub_stat_t> mds_scrub_stats;

  // 本地标签到共享头的映射，队列排空后仍可能等待全局确认。
  std::map<std::string, ScrubHeaderRef> scrubbing_map;

  // 允许等待回调移动队列项并重新驱动调度。
  friend class C_RetryScrub;
private:
  // scrub abort is _not_ a state, rather it's an operation that's
  // performed after in-progress scrubs are finished.
  // 状态描述本地派发阶段，清栈请求可与暂停阶段同时存在。
  enum State {
    // 正在派发或等待已发出的工作回调。
    STATE_RUNNING = 0,
    // 调度器空闲时仍可能保留待确认标签。
    STATE_IDLE,
    // 已禁止新派发，等待在途工作归零。
    STATE_PAUSING,
    // 保留剩余工作，直到恢复或清栈。
    STATE_PAUSED,
  };
  friend std::ostream &operator<<(std::ostream &os, const State &state);

  // 校验回调需要结算在途计数并调用私有调度入口。
  friend class C_InodeValidated;
  // 对象写入回调对应内联数据迁出的第一阶段。
  friend class C_IO_DataUninlined;
  // 日志提交回调对应内联数据迁出的第二阶段。
  friend class C_MDC_DataUninlinedSubmitted;
  // 缓存层负责发起根请求并执行内部迁出操作。
  friend class MDCache;

  // 对已有任务追加 inode 或分片，正在清除的对象可返回零而不入队。
  int _enqueue(MDSCacheObject *obj, ScrubHeaderRef& header, bool top);
  /**
   * Remove the inode/dirfrag from the stack.
   */
  // 最终摘链并归还队列引用，等待与就绪之间移动不调用此接口。
  inline void dequeue(MDSCacheObject *obj);

  /**
   * Kick off as many scrubs as are appropriate, based on the current
   * state of the stack.
   */
  // 在主锁下按并发上限派发，暂停和中止也在这里等候收尾。
  void kick_off_scrubs();

  /**
   * Move the inode/dirfrag that can't be scrubbed immediately
   * from scrub queue to waiting list.
   */
  // 将对象转入等待链并占用一个在途名额。
  void add_to_waiting(MDSCacheObject *obj);
  /**
   * Move the inode/dirfrag back to scrub queue.
   */
  // 归还等待名额，kick 为假时由调用方完成后续记账再调度。
  void remove_from_waiting(MDSCacheObject *obj, bool kick=true);
  /**
   * Validate authority of the inode. If current mds is not auth of the inode,
   * forword scrub to auth mds.
   */
  // 只有本地权威且可固定时返回真，其他情况安排重试或转发。
  bool validate_inode_auth(CInode *in);

  /**
   * Scrub a file inode.
   * @param in The inode to scrub
   */
  // 提交非目录 inode 的磁盘校验，结果由独立回调接收。
  void scrub_file_inode(CInode *in);

  /**
   * Scrub a file inode.
   * @param dn The remote dentry to identify
   */
  // 缓存未命中且没有已知损坏时尝试打开远程链接。
  void identify_remote_link_damage(CDentry *dn);

  /**
   * Callback from completion of CInode::validate_disk_state
   * @param in The inode we were validating
   * @param r The return status from validate_disk_state
   * @param result Populated results from validate_disk_state
   */
  // 按分项校验结果登记未修复的损坏并结束 inode 校验分支。
  void _validate_inode_done(CInode *in, int r,
			    const CInode::validated_data &result);

  /**
   * Scrub a directory inode. It queues child dirfrags, then does
   * final scrub of the inode.
   *
   * @param in The directory indoe to scrub
   * @param added_children set to true if we pushed some of our children
   * @param done set to true if we started to do final scrub
   */
  // 通过两个输出标志分别提示重扫队首和移除目录 inode。
  void scrub_dir_inode(CInode *in, bool *added_children, bool *done);
  /**
   * Scrub a dirfrag. It queues child dentries, then does final
   * scrub of the dirfrag.
   *
   * @param dir The dirfrag to scrub (must be auth)
   * @param added_children set to true if we pushed some of our children
   * @param done set to true if we started to do final scrub
   */
  // 目录内容不全时保留分片等待取回，完成本地检查后才置 done。
  void scrub_dirfrag(CDir *dir, bool *added_children, bool *done);
  /**
   * Scrub a directory-representing dentry.
   *
   * @param in The directory inode we're doing final scrub on.
   */
  // 分片派发条件满足后启动目录 inode 校验，无需等子树全部完成。
  void scrub_dir_inode_final(CInode *in);
  /**
   * Set scrub state
   * @param next_state State to move the scrub to.
   */
  // 仅在状态实际改变时发布新的检查摘要。
  void set_state(State next_state);

  /**
   * Is scrub in one of transition states (running, pausing)
   */
  // 运行和暂停过渡期都需延后完成控制请求。
  bool scrub_in_transition_state();

  /**
   * complete queued up contexts
   * @param r return value to complete contexts.
   */
  // 以同一结果完成本地积压的控制回调并清空列表。
  void complete_control_contexts(int r);

  /**
   * ask peer mds (rank > 0) to abort/pause/resume scrubs
   */
  // 零号 rank 向当前在线的非零 rank 广播控制操作。
  void send_state_message(int op);

  /**
   * Abort pending scrubs for inodes waiting in the inode stack.
   * Completion context is complete with -ECANCELED.
   */
  // 清除两条链上的待办，调用前必须已设置清栈标志。
  void abort_pending_scrubs();

  /**
   * Return path for a given inode.
   * @param in inode to make path entry.
   */
  // 从缓存构造路径，根目录的空路径统一返回斜杠。
  std::string scrub_inode_path(CInode *in) {
    std::string path;
    in->make_path_string(path, true);
    return (path.empty() ? "/" : path.c_str());
  }

  /**
   * Send scrub information (queued/finished scrub path and summary)
   * to cluster log.
   * @param in inode for which scrub has been queued or finished.
   */
  void clog_scrub_summary(CInode *in=nullptr);

  // 处理跨 rank 的对象移交、应答和控制命令。
  void handle_scrub(const cref_t<MMDSScrub> &m);
  // 按发送方区分协调者的轮询与同伴的统计应答。
  void handle_scrub_stats(const cref_t<MMDSScrubStats> &m);
  // 将当前版本的内联数据迁出请求交给缓存层，fin 随内部请求完成。
  void uninline_data(CInode *in, Context *fin);

  // 初始无工作，首次派发时切到运行态。
  State state = STATE_IDLE;
  // 为真时拒绝新的根任务并等待中止清理。
  bool clear_stack = false;

  // list of pending context completions for asynchronous scrub
  // control operations.
  // 暂存本地暂停或中止调用者提供的非空回调。
  std::vector<Context *> control_ctxs;

  // 保留期单位为天，构造时用配置覆盖初值。
  uint64_t _mds_scrub_stats_review_period = 1; // 1 day
};

#endif /* SCRUBSTACK_H_ */
