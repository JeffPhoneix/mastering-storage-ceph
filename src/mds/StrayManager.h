// vim: ts=8 sw=2 sts=2 expandtab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef STRAY_MANAGER_H
#define STRAY_MANAGER_H

#include "include/common_fwd.h"
#include "include/elist.h"
#include "MDSMetaRequest.h"
#include "CDentry.h"

#include <boost/intrusive_ptr.hpp>

#include <map>
#include <set>
#include <string>
#include <vector>

class Context;
class MDSRank;
class CInode;
class PurgeQueue;

struct MutationImpl;
typedef boost::intrusive_ptr<MutationImpl> MutationRef;

// 管理移入 stray 目录的主链接，按剩余硬链接和快照决定迁回、截断或删除。
class StrayManager
{
  // My public interface is for consumption by MDCache
public:
  // 内部重命名请求通过自身生命周期固定源目录项并阻止重复迁移。
  struct StrayEvalRequest : public MDSMetaRequest {
    // 指向请求尚在使用的源 stray，回包或撤销前保持引用。
    CDentry *dentry;
  public:
    // 保存请求操作、事务号和目标 rank，并把事务号公布到源目录项。
    explicit StrayEvalRequest(int o, ceph_tid_t t, CDentry *d, mds_rank_t to) :
      MDSMetaRequest(o, t, to), dentry(d) {
      // 请求在内部表中存活期间，清理评估会看到这份额外引用。
      dentry->get(CDentry::PIN_PURGING);
      // 迁移和重新接回共用一个在途标识。
      dentry->reintegration_reqid = t;
    }
    // 内部请求表删除此请求时恢复目录项的可评估状态。
    ~StrayEvalRequest() {
      // 先清除事务号再放引用，避免释放引用触发重评时仍误判为在途。
      dentry->reintegration_reqid = 0;
      dentry->put(CDentry::PIN_PURGING);
    }
  };

  // 借用本地 rank 和其独立的持久清理队列。
  explicit StrayManager(MDSRank *mds, PurgeQueue &purge_queue_);
  // 由 MDCache 安装管理 stray 计数所需的统计对象。
  void set_logger(PerfCounters *l) {logger = l;}
  // 初始数量就绪后启用评估，并唤醒积压的对象清理任务。
  void activate();

  // 同一目录项递归进入时返回假，调用方还需区分评估结果和异步完成。
  bool eval_stray(CDentry *dn);

  /**
   * Drop the reintegration and migration requests sent to an mds that
   * failed or stopped. It will never reply to them.
   */
  // 撤销发给失效 rank 的内部重命名等待，释放请求占用的引用。
  void drop_requests_to(mds_rank_t who);

  /**
   * Journal the removal of the purged strays queued so far, without
   * waiting for the batching delay.  Returns true if none were queued and
   * no stray is on its way to the PurgeQueue either, i.e. no stray removal
   * is left to submit to the journal.
   */
  // 停机封闭 MDLog 前提交积压批次，返回值反映调用前是否还有待提交工作。
  bool flush_purged_strays();

  // 仅启动前按扫描结果设置本 rank 的初始存量。
  void set_num_strays(uint64_t num);
  // 返回本 rank 的 stray 数，包含未驻留缓存的目录项。
  uint64_t get_num_strays() const { return num_strays; }

  /**
   * Queue dentry for later evaluation. (evaluate it while not in the
   * middle of another metadata operation)
   */
  // 将评估推迟到当前元数据操作之外，同一节点只排一次。
  void queue_delayed(CDentry *dn);

  /**
   * Eval strays in the delayed_eval_stray list
   */
  // 逐个取出延迟项，重新检查投影链接再决定是否评估。
  void advance_delayed();

  /**
   * Remote dentry potentially points to a stray. When it is touched,
   * call in here to evaluate it for migration (move a stray residing
   * on another MDS to this MDS) or reintegration (move a stray dentry's
   * inode into a non-stray hardlink dentry and clean up the stray).
   *
   * @param stray_dn a stray dentry whose inode has been referenced
   *                 by a remote dentry
   * @param remote_dn (optional) which remote dentry was touched
   *                  in an operation that led us here: this is used
   *                  as a hint for which remote to reintegrate into
   *                  if there are multiple remotes.
   */
  // 从现行远端链接反查主链接，仅主链接位于 stray 目录时才尝试迁回。
  void eval_remote(CDentry *remote_dn);

  /**
   * Given a dentry within one of my stray directories,
   * send it off to a stray directory in another MDS.
   *
   * This is for use:
   *  * Case A: when shutting down a rank, we migrate strays
   *    away from ourselves rather than waiting for purge
   *  * Case B: when a client request has a trace that refers to
   *    a stray inode on another MDS, we migrate that inode from
   *    there to here, in order that we can later re-integrate it
   *    here.
   *
   * In case B, the receiver should be calling into eval_stray
   * on completion of mv (i.e. inode put), resulting in a subsequent
   * reintegration.
   */
  // 通过内部重命名把主链接移到目标 rank 的对应 stray 目录。
  void migrate_stray(CDentry *dn, mds_rank_t dest);

  /**
   * Update stats to reflect a newly created stray dentry. Needed
   * because stats on strays live here, but creation happens
   * in Server or MDCache. For our purposes "creation" includes
   * loading a stray from a dirfrag and migrating a stray from
   * another MDS, in addition to creations per-se.
   */
  // 新建、载入或迁入时增加本地存量。
  void notify_stray_created();

  /**
   * Update stats to reflect a removed stray dentry. Needed because
   * stats on strays live here, but removal happens in Server or
   * MDCache. Also includes migration (rename) of strays from
   * this MDS to another MDS.
   */
  // 删除或迁出时减少本地存量。
  void notify_stray_removed();

protected:
  friend class StrayManagerIOContext;
  friend class StrayManagerLogContext;
  friend class StrayManagerContext;

  friend class C_StraysFetched;
  friend class C_RetryEnqueue;
  friend class C_PurgeStraysLogged;
  friend class C_TruncateStrayLogged;
  friend class C_IO_PurgeStrayPurged;

  // 快照仍需旧版本时，只向清理队列提交当前文件头的截断任务。
  void truncate(CDentry *dn);

  /**
   * Purge a dentry from a stray directory. This function
   * is called once eval_stray is satisfied and StrayManager
   * throttling is also satisfied. There is no going back
   * at this stage!
   */
  // 复制文件或目录清理参数并等待任务安全写入队列。
  void purge(CDentry *dn);

  /**
   * Completion handler for a Filer::purge on a stray inode.
   */
  // 由队列日志的刷写回调进入，真值表示保留 inode 并记录截断。
  void _purge_stray_purged(CDentry *dn, bool only_head);

  // A purged stray whose removal is being journaled.
  // 批量删除时保存从投影到 MDLog 回调之间仍需使用的对象和版本。
  struct PurgedStray {
    // 目录项由清理引用固定，回调时要解除实际链接。
    CDentry *dn;
    // 压入空链接后仍靠此指针定位原 inode。
    CInode *in;
    // 各目录项单独预留的脏版本，回调时配合日志段使用。
    version_t pdv;
  };
  /**
   * Journal the removal of the purged strays queued for each stray
   * dirfrag, one event per dirfrag.
   */
  // 取走当前全部批次，每个分片分别提交更新。
  void _journal_purged_strays();
  // 同一分片的多次移除共用一次目录统计投影和一个日志事件。
  void _journal_purged_strays(CDir *dir, const std::vector<CDentry*>& dns);
  // 日志安全回调按批次应用变更，逐个释放目录项和分片引用。
  void _purge_strays_logged(CDir *dir, std::vector<PurgedStray>& strays,
			    MutationRef& mut);

  /**
   * Callback: we have logged the update to an inode's metadata
   * reflecting it's newly-zeroed length.
   */
  // 截断更新写入 MDLog 后应用零长度投影并重新检查快照约束。
  void _truncate_stray_logged(CDentry *dn, MutationRef &mut);
  /**
   * Call this on a dentry that has been identified as
   * eligible for purging. It will be passed on to PurgeQueue.
   */
  // 只在首次决定清理时设置状态、固定目录项和增加入队计数。
  void enqueue(CDentry *dn, bool trunc);
  /**
   * Final part of enqueue() which we may have to retry
   * after opening snap parents.
   */
  // 可在解冻后重复进入，取得分片授权引用后才发出任务。
  void _enqueue(CDentry *dn, bool trunc);

  /**
   * When hard links exist to an inode whose primary dentry
   * is unlinked, the inode gets a stray primary dentry.
   *
   * We may later "reintegrate" the inode into a remaining
   * non-stray dentry (one of what was previously a remote
   * dentry) by issuing a rename from the stray to the other
   * dentry.
   */
  // 以剩余硬链接为目标发出内部重命名，恢复正常主链接。
  void reintegrate_stray(CDentry *dn, CDentry *rlink);

  /**
   * Evaluate a stray dentry for purging or reintegration.
   *
   * purging: If the inode has no linkage, and no more references, then
   *          we may decide to purge it.
   *
   * reintegration: If the inode still has linkage, then it means someone else
   *                (a hard link) is still referring to it, and we should
   *                think about reintegrating that inode into the remote dentry.
   *
   * @returns true if the dentry will be purged (caller should never
   *          take more refs after this happens), else false.
   */
  // 检查权威性、快照和引用，返回真时也可能因头已为空而无需发出任务。
  bool _eval_stray(CDentry *dn);

  // 可传入候选远端链接，空指针表示从缓存的远端父项中选择。
  void _eval_stray_remote(CDentry *stray_dn, CDentry *remote_dn);

  // Has passed through eval_stray and still has refs
  // 通过目录项的内嵌节点记录尚未执行的延迟评估。
  elist<CDentry*> delayed_eval_stray;

  // strays that have been trimmed from cache
  // 为已从缓存裁掉的 stray 名称保留集合，本实现未用它驱动调度。
  std::set<std::string> trimmed_strays;

  // Global references for doing I/O
  // 提供主锁、元数据日志、定时器和内部请求表。
  MDSRank *mds;
  // 由缓存管理生命周期，记录存量和各阶段变化。
  PerfCounters *logger = nullptr;

  // 激活前跳过评估，防止初始扫描期间过早提交清理。
  bool started = false;

  // Stray dentries for this rank (including those not in cache)
  // 本 rank 负责的 stray 总数，与清理队列长度无直接对应关系。
  uint64_t num_strays = 0;

  // Stray dentries
  // 延迟链中的目录项数，停机前也要检查这部分工作。
  uint64_t num_strays_delayed = 0;
  /**
   * Entries that have entered enqueue() but not been persistently
   * recorded by PurgeQueue yet
   */
  // 从首次入队到日志安全通知的任务数，包含等待分片解冻的条目。
  uint64_t num_strays_enqueuing = 0;

  /**
   * Purged strays whose removal is yet to be journaled, per stray dirfrag.
   * Each purge used to journal its own event; collecting them for a moment
   * lets one event remove many.  The dentries stay pinned for purging and
   * their dirfrags auth pinned until the event is logged.
   */
  // 按父分片暂存已获队列确认但尚未提交元数据移除事件的目录项。
  std::map<CDir*, std::vector<CDentry*>> purged_strays;
  // 全部分片共用一个短延迟定时器，停机可主动取消。
  Context *purged_strays_timer = nullptr;

  // 任务交给独立日志持久化，管理器只等待入队结果。
  PurgeQueue &purge_queue;
};
#endif  // STRAY_MANAGER_H
