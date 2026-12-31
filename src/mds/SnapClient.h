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

#ifndef CEPH_SNAPCLIENT_H
#define CEPH_SNAPCLIENT_H

#include <map>
#include <set>
#include <string_view>
#include <vector>

#include "MDSTableClient.h"
#include "mds_table_types.h" // for TABLE_SNAP
#include "snap.h"

class MDSContext;
class MDSRank;
class LogSegment;

// 每个 MDS 实例用本地快照表副本衔接表事务与快照域通知。
class SnapClient : public MDSTableClient {
public:
  // 绑定快照表编号，沿用表客户端的请求编号和日志恢复机制。
  explicit SnapClient(MDSRank *m) :
    MDSTableClient(m, TABLE_SNAP) {}

  // 表服务重新就绪时合并补发未满足的查询。
  void resend_queries() override;
  // 接收查询结果，按版本和事务分别检查等待条件。
  void handle_query_result(const cref_t<MMDSTableRequest> &m) override;
  // 安装准备阶段的表副本后再向表服务确认。
  void handle_notify_prep(const cref_t<MMDSTableRequest> &m) override;
  // 请求方提交、日志重放和其他节点的快照更新都从这里登记事务。
  void notify_commit(version_t tid) override;

  // 同意准备后由基类回填表事务号和含新快照号的应答，再执行回调。
  void prepare_create(inodeno_t dirino, std::string_view name, utime_t stamp,
		      version_t *pstid, bufferlist *pbl, MDSContext *onfinish);

  // 仅传节点号的创建请求取回当前序号，不分配命名快照。
  void prepare_create_realm(inodeno_t ino, version_t *pstid, bufferlist *pbl, MDSContext *onfinish);

  // 应答中的删除序号供目录更新快照域，区别于被删快照号。
  void prepare_destroy(inodeno_t ino, snapid_t snapid, version_t *pstid, bufferlist *pbl, MDSContext *onfinish);

  // 更新沿用原快照号，调用者只接收表事务号。
  void prepare_update(inodeno_t ino, snapid_t snapid, std::string_view name, utime_t stamp,
		      version_t *pstid, MDSContext *onfinish);

  // 返回本地已安装的表版本，零表示尚无表副本。
  version_t get_cached_version() const { return cached_version; }
  // 可选回调等待本地同步并达到指定表版本。
  void refresh(version_t want, MDSContext *onfinish);

  // 发起新一轮同步，旧查询不能代替本轮应答。
  void sync(MDSContext *onfinish);

  // 仅表示查询已追上同步请求，仍可有未决事务。
  bool is_synced() const { return synced; }
  // 将回调挂到已启动的同步上，本方法不发送查询。
  void wait_for_sync(MDSContext *c) {
    // 同步已完成时调用方应直接继续。
    ceph_assert(!synced);
    // 空缓存至少等到版本一，已有缓存也须通过同步检查。
    waiting_for_version[std::max<version_t>(cached_version, 1)].push_back(c);
  }

  // 返回本地已知的最大创建序号，删除不会使其回退。
  snapid_t get_last_created() const { return cached_last_created; }
  // 返回删除操作分配的新序号。
  snapid_t get_last_destroyed() const { return cached_last_destroyed; }
  // 两类序号的最大值不能证明较小序号的通知都已到达。
  snapid_t get_last_seq() const { return std::max(cached_last_destroyed, cached_last_created); }

  /*
   * Snap creates/destroys are prepared on every rank (notify_prep) before
   * the snapserver agrees, but a rank other than the requester only learns
   * of the commit from MMDSSnapUpdate. Clients are notified of the new seq
   * at the same time, so they can be ahead of this rank for a while.
   *
   * Return the tid of the snap create or destroy with the smallest seq in
   * [@first, @last] that is not committed on this rank yet (prepared, or
   * committed by the snapserver without this rank having been notified),
   * or 0 if there is none.
   */
  // 在闭区间中找序号最小的未决创建或删除，返回其表事务号。
  version_t get_pending_tid(snapid_t first, snapid_t last = CEPH_NOSNAP) const;
  /*
   * complete @c once this rank is notified that @tid committed, or once
   * @tid turns out to be rolled back
   */
  // 同一事务的回调在通知到达或刷新发现回滚后排入 MDS 队列。
  void wait_for_commit(version_t tid, MDSContext *c);

  // 向结果加入表内快照，并应用本地已获提交通知的增删。
  void get_snaps(std::set<snapid_t>& snaps) const;
  // 仅保留输入集合中按本地表视图仍存在的快照。
  std::set<snapid_t> filter(const std::set<snapid_t>& snaps) const;
  // 找不到时返回空指针，命中时借用缓存记录。
  const SnapInfo* get_snap_info(snapid_t snapid) const;
  // 批量追加借用指针，保留输出表中已有的同名键。
  void get_snap_infos(std::map<snapid_t, const SnapInfo*>& infomap, const std::set<snapid_t>& snaps) const;

  int dump_cache(Formatter *f) const;

private:
  // 表版本用于查询比对，与快照序号分开推进。
  version_t cached_version = 0;
  // 分别记录创建和删除已知上界，允许跨节点乱序提交。
  snapid_t cached_last_created = 0, cached_last_destroyed = 0;
  // 按快照号保存最近全量表中的已提交记录。
  std::map<snapid_t, SnapInfo> cached_snaps;
  // 表事务号映射到准备中的创建或更新记录。
  std::map<version_t, SnapInfo> cached_pending_update;
  // 值依次为被删快照号和本次删除分配的序号。
  std::map<version_t, std::pair<snapid_t,snapid_t> > cached_pending_destroy;

  // 本地已收到提交信号但表副本尚可能停在准备阶段的事务。
  std::set<version_t> committing_tids;
  /*
   * creates/destroys (tid -> seq) that a refresh showed committed by the
   * snapserver before notify_commit() was called for them on this rank,
   * i.e. before this rank handled the MMDSSnapUpdate for them.
   */
  // 表已体现结果但本地仍缺域更新通知，按事务号保留操作序号。
  std::map<version_t, snapid_t> unnotified_commits;

  // 按最低目标版本排序，一次应答可满足多组回调。
  std::map<version_t, std::vector<MDSContext*> > waiting_for_version;
  // 按事务号聚合同一提交条件下的重试回调。
  std::map<version_t, std::vector<MDSContext*> > waiting_for_commit;

  // 判断本节点是否还需等该事务的结果。
  bool is_pending(version_t tid) const;
  // 移出已解除等待的事务，再统一移交回调。
  void kick_commit_waiters();

  // 在全量刷新覆盖旧表前保留判断提交结果所需的字段。
  struct prepared_op_t {
    // 用表事务号跟踪准备项是否消失。
    version_t tid;
    // 用目标快照号查新表中的存在性。
    snapid_t snapid;  // snap created or destroyed
    // 删除时另分配序号，创建时与快照号相同。
    snapid_t seq;
    // 删除成功与创建成功对存在性的要求相反。
    bool destroy;
  };
  // 只提取尚缺本地通知的创建和删除。
  std::vector<prepared_op_t> get_prepared_ops() const;
  // 按新表中的结果保留仍需等通知的事务。
  void note_unnotified_commits(const std::vector<prepared_op_t>& ops);

  // 本轮同步接受的最小查询请求号，零为初始值。
  uint64_t sync_reqid = 0;
  // 准备广播可以更新缓存，但不能单独完成同步。
  bool synced = false;
};
#endif
