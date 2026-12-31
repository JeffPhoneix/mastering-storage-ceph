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

#ifndef CEPH_MDS_LOCKER_H
#define CEPH_MDS_LOCKER_H

#include <map>
#include <memory>
#include <set>
#include <string_view>
#include <vector>

#include "common/ref.h"
#include "include/mempool.h"
#include "include/types.h"

#include "mdstypes.h" // for xattr_map
#include "Mutation.h"
#include "SimpleLock.h"

struct LeaseStat;
struct SnapRealm;

class CInode;
class MClientCaps;
class MClientCapRelease;
class MClientLease;
class MClientReply;
class MInodeFileCaps;
class MDCache;
class MLock;
class MDSContext;
class MDSRank;
class Session;
class CDentry;
class Capability;
class SimpleLock;
class ScatterLock;
class LocalLockC;

template<template<typename> class Allocator> struct inode_t;
// 使用元数据缓存内存池分配的 inode，用于能力回写投影。
using mempool_inode = inode_t<mempool::mds_co::pool_allocator>;
// 只读共享指针保留计算布局时使用的 inode 版本。
using inode_const_ptr = std::shared_ptr<const mempool_inode>;
// 扩展属性按名称组织，供校验和替换投影时使用。
using mempool_xattr_map = xattr_map<mempool::mds_co::pool_allocator>; // FIXME bufferptr not in mempool

// 协调一个 MDS 上的元数据锁、跨节点确认、客户端能力和目录项租约。
class Locker {
public:
  // 借用所属 rank 和元数据缓存，后续消息及回调都回到这两个对象。
  Locker(MDSRank *m, MDCache *c);
  // 销毁调度器时不负责销毁外部服务。
  ~Locker();

  // 按对象描述定位缓存锁，目标已经淘汰时可返回空指针。
  SimpleLock *get_lock(int lock_type, const MDSCacheObjectInfo &info);
  
  // 接收锁与能力协议消息，客户端文件操作由请求路径直接调用取锁接口。
  void dispatch(const cref_t<Message> &m);
  // 根据锁类型将节点间动作交给简单锁或分散锁协议。
  void handle_lock(const cref_t<MLock> &m);

  // 周期推进分片回写和等待过久的快照回写。
  void tick();

  // 有等待者被权威端在途持锁变更阻塞时催刷，返回是否已发起刷新。
  bool nudge_log(SimpleLock *lock);

  // 原地补齐并合并锁集合，返回假时停止本轮，本地非阻塞固定失败会置 aborted 而不排队。
  bool acquire_locks(const MDRequestRef& mdr,
		     MutationImpl::LockOpVec& lov,
		     CInode *auth_pin_freeze=NULL,
		     bool auth_pin_nonblocking=false,
                     bool skip_quiesce=false);

  // 沿第 n 条路径取得祖先快照读锁，仅第零条路径可同时查找布局。
  bool try_rdlock_snap_layout(CInode *in, const MDRequestRef& mdr,
			      int n=0, bool want_layout=false);

  // 将跨节点固定造成的等待计入分片冻结或子树导出。
  void notify_freeze_waiter(MDSCacheObject *o);
  // 取消尚未取得的锁，把待重新授权的 inode 并入调用者集合。
  void cancel_locking(MutationImpl *mut, std::set<CInode*> *pneed_issue);
  // 完整退锁并归还锁缓存，未传集合时自行完成能力发放。
  void drop_locks(MutationImpl *mut, std::set<CInode*> *pneed_issue=0);
  // 标记独占操作已完成，可保留目录项及其版本锁原状态。
  void set_xlocks_done(MutationImpl *mut, bool skip_dentry=false);
  // 保留读锁与缓存引用，结束其余持锁模式。
  void drop_non_rdlocks(MutationImpl *mut, std::set<CInode*> *pneed_issue=0);
  // 早回复并提交日志后仅释放快照和策略以外的读锁，按需催刷日志。
  void handle_locks_for_early_reply(MutationImpl *mut);
  // 从变更持锁表中释放匹配的单把锁。
  void drop_lock(MutationImpl* mut, SimpleLock* what);
  // 分片解冻时暂留分片树锁，先释放其他写引用。
  void drop_locks_for_fragment_unfreeze(MutationImpl *mut);

  // 结束远端参与并剥离本地记录中的远端持锁部分。
  void request_drop_remote_locks(const MDRequestRef& mdr);
  // 正常应答前结束远端参与并释放本地非读锁，以便发放租约。
  void request_drop_non_rdlocks(const MDRequestRef& r);
  // 请求清理时先通知参与方，再完整释放本端锁。
  void request_drop_locks(const MDRequestRef& r);

  // 操作码到能力位的映射在创建缓存时实际由 MDLockCache 提供。
  int get_cap_bit_for_lock_cache(int op);
  // 前置条件齐备才转移可复用锁，布局指针为空时不保存布局。
  void create_lock_cache(const MDRequestRef& mdr, CInode *diri, file_layout_t *dir_layout=nullptr);
  // 按目录、客户端和操作码借用缓存，重复附着不会多取引用。
  bool find_and_attach_lock_cache(const MDRequestRef& mdr, CInode *diri);
  // 冻结分片前使依赖其权威固定的缓存失效。
  void invalidate_lock_caches(CDir *dir);
  // 锁状态切换受阻时发起关联缓存失效，撤权在途时仍可能附着。
  void invalidate_lock_caches(SimpleLock *lock);
  // 启动单份缓存失效，已发出的目录权限可能需要等待客户端归还。
  void invalidate_lock_cache(MDLockCache *lock_cache);
  // 根据实际仍持有的权限检查该客户端的操作缓存。
  void eval_lock_caches(Capability *cap);
  // 最后一个引用归还后排队退锁并销毁，不能立即复用对象。
  void put_lock_cache(MDLockCache* lock_cache);

  // 检查过渡条件，首次可发起撤权，调用者可收集待授权标记和等待回调。
  void eval_gather(SimpleLock *lock, bool first=false, bool *need_issue=0, std::vector<MDSContext*> *pfinishers=0);
  // 为稳定锁选择对应类型的评估策略。
  void eval(SimpleLock *lock, bool *need_issue);
  // 过渡锁继续收敛，只有权威端主动选择下一稳定态。
  void eval_any(SimpleLock *lock, bool *need_issue, std::vector<MDSContext*> *pfinishers=0, bool first=false) {
    // 副本也要参与过渡确认，不能在检查稳定性前排除。
    if (!lock->is_stable())
      eval_gather(lock, first, need_issue, pfinishers);
    else if (lock->get_parent()->is_auth())
      eval(lock, need_issue);
  }

  // 一起推进文件、递归统计和分片树的过渡状态。
  void eval_scatter_gathers(CInode *in);

  // 能力交回后检查四类关联锁，可向外层汇总授权需求。
  void eval_cap_gather(CInode *in, std::set<CInode*> *issue_set=0);

  // 掩码选择锁类型，导入能力可强制重评，返回是否需要发放。
  bool eval(CInode *in, int mask, bool caps_imported=false);
  // 归属未定或权威对象冻结时保存对象与掩码延后处理。
  void try_eval(MDSCacheObject *p, int mask);
  // 单锁评估优先响应副本积压的分散或集中请求。
  void try_eval(SimpleLock *lock, bool *pneed_issue);

  // 推动锁进入可读状态，真值表示可立即再检查。
  bool _rdlock_kick(SimpleLock *lock, bool as_anon);
  // 探测并尝试推动读权，不增加读引用。
  bool rdlock_try(SimpleLock *lock, client_t client);
  // 成功时记录读锁，失败时由等待路径重试，快照强制按匿名身份读取。
  bool rdlock_start(SimpleLock *lock, const MDRequestRef& mut, bool as_anon=false);
  // 释放读引用，最后一个读者退出后检查是否能继续转换。
  void rdlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut, bool *pneed_issue);
  // 请求版失败会退锁、解除本地固定并登记重试。
  bool rdlock_try_set(MutationImpl::LockOpVec& lov, const MDRequestRef& mdr);
  // 变更版失败直接返回，先前取得的读引用仍由调用方清理。
  bool rdlock_try_set(MutationImpl::LockOpVec& lov, MutationRef& mut);

  // 为已决定的日志变更保留写引用，本地锁仍要求可写。
  void wrlock_force(SimpleLock *lock, MutationRef& mut);
  // 只尝试立即取得写权，默认采用变更所属客户端。
  bool wrlock_try(SimpleLock *lock, const MutationRef& mut, client_t client=-1);
  // 按操作的状态固定要求选择身份，必要时请求分散写并等待。
  bool wrlock_start(const MutationImpl::LockOp &op, const MDRequestRef& mut);
  // 释放本地写引用，组合锁中远端写权单独归还。
  void wrlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut, bool *pneed_issue);

  // 发起指定 rank 的写锁申请，等待对端应答确认持有。
  void remote_wrlock_start(SimpleLock *lock, mds_rank_t target, const MDRequestRef& mut);
  // 归还远端写权而保留可能并存的本地写权。
  void remote_wrlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut);

  // 为请求竞争本地或远端独占权，返回真才可继续。
  bool xlock_start(SimpleLock *lock, const MDRequestRef& mut);
  // 独占结束后尝试保留唯一客户端，负编号表示未指定原持有者。
  void _finish_xlock(SimpleLock *lock, client_t xlocker, bool *pneed_issue);
  // 释放独占记录，按归属通知对端或推进本地收敛。
  void xlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut, bool *pneed_issue);

  // 迁移时移除原端独占记录并解除过渡固定。
  void xlock_export(const MutationImpl::lock_iterator& it, MutationImpl *mut);
  // 导入端接手独占过渡所需的权威固定。
  void xlock_import(SimpleLock *lock);

  // 此旧接口的实现位于停用代码中，当前单锁评估使用 try_eval。
  void try_simple_eval(SimpleLock *lock);
  // 简单锁读尝试的声明，当前请求路径使用通用读锁接口。
  bool simple_rdlock_try(SimpleLock *lock, MDSContext *con);

  // 发起同步转换，返回假表示仍需等待收敛或回写。
  bool simple_sync(SimpleLock *lock, bool *need_issue=0);

   // scatter
  // 子树权威变化后可重新决定分片统计是否分散更新。
  void scatter_eval(ScatterLock *lock, bool *need_issue);        // public for MDCache::adjust_subtree_auth()

  // 按更新时间催促脏锁，每轮检查的项数不超过初始队列长度。
  void scatter_tick();
  // 推动统计合并，按阻塞原因排队重查，权威端只读且锁稳定时不登记回调。
  void scatter_nudge(ScatterLock *lock, MDSContext *c, bool forcelockchange=false);

  // 标脏并首次入队计时，重复更新保留原时间。
  void mark_updated_scatterlock(ScatterLock *lock);

  // 权威端处理副本读请求，必要时保留消息等稳定。
  void handle_reqrdlock(SimpleLock *lock, const cref_t<MLock> &m);

  // caps

  // when to defer processing client cap release or writeback due to being
  // frozen.  the condition must be consistent across handle_client_caps and
  // process_request_cap_release to preserve ordering.
  // 请求附带归还与单独能力消息必须共用此冻结判定。
  bool should_defer_client_cap_frozen(CInode *in);

  // hold back a cap flush/flushsnap that follows a snap this rank has
  // prepared but not yet committed (see handle_client_caps).
  // 需要等待本地快照提交时持有消息并返回真。
  bool should_defer_client_caps_for_snap(const cref_t<MClientCaps> &m);
  // 按到达次序重新投递同一 inode 的等待消息。
  void retry_client_caps_for_snap(inodeno_t ino);

  // 处理请求附带的能力归还，可选名称用于先归还目录项租约。
  void process_request_cap_release(const MDRequestRef& mdr, client_t client, const ceph_mds_request_release& r,
				   std::string_view dname);

  // 请求清理时重新检查曾暂缓发放的能力。
  void kick_cap_releases(const MDRequestRef& mdr);
  // 只有客户端能力的最新序号仍与记录相同才补发。
  void kick_issue_caps(CInode *in, client_t client, ceph_seq_t seq);

  // 移除能力和缓存关联，强制清理时遗留写范围需要恢复。
  void remove_client_cap(CInode *in, Capability *cap, bool kill=false);

  // 返回超过指定秒数仍未完成撤权的客户端集合。
  std::set<client_t> get_late_revoking_clients(double timeout);

  // 推动当前版本同步，催促历史版本完成回写。
  void snapflush_nudge(CInode *in);
  // 将历史 inode 加入待催促队列，记录首次等待时间。
  void mark_need_snapflush_inode(CInode *in);
  // 查询指定客户端是否仍有在途撤权。
  bool is_revoking_any_caps_from(client_t client);

  // local
  // 已知本地可写时直接为变更取得写引用。
  void local_wrlock_grab(LocalLockC *lock, MutationRef& mut);

  // file
  // 综合客户端读写需求和目录分片归属决定文件锁状态。
  void file_eval(ScatterLock *lock, bool *need_issue);
  // 从预扫描态启动恢复，冲突权限交还前推迟扫描。
  void file_recover(ScatterLock *lock);

  // 文件锁更新标记的旧声明，当前分散更新由统一队列跟踪。
  void mark_updated_Filelock(ScatterLock *lock);

  // -- file i/o --
  // 读取现有文件数据版本，调用本身不推进版本。
  version_t issue_file_data_version(CInode *in);
  // 按打开模式建立或复用能力，关闭的会话可能返回空指针。
  Capability* issue_new_caps(CInode *in, int mode, const MDRequestRef& mdr, SnapRealm *conrealm);
  // 在同一 inode 的一次评估内按隔离资格和持有者身份复用权限上限。
  struct AllowedCapsCache {
    // 下标零表示无隔离访问权，一表示有，负一表示尚未计算。
    int all_allowed[2] = {-1, -1};
    // 唯一客户端可用掩码，零也是有效计算结果。
    int loner_allowed[2] = {-1, -1};
    // 独占者上限还需与该客户端实际独占的锁掩码相交。
    int xlocker_allowed[2] = {-1, -1};
  };
  // 结合会话访问资格、锁状态和协议特性限制授权范围。
  int get_allowed_caps(bool has_qtine_auth_caps, CInode *in, Capability *cap,
                       AllowedCapsCache& cache);
  // 可指定起始能力，返回进入授权更新分支的次数。
  int issue_caps(CInode *in, Capability *only_cap=0);
  // 对去重后的 inode 集合逐个发放能力。
  void issue_caps_set(std::set<CInode*>& inset);
  // 广播截断信息，权威文件随后复查写入范围。
  void issue_truncate(CInode *in);
  // 回收单个失效能力，遇到在撤写权时转入驱逐。
  void revoke_stale_cap(CInode *in, client_t client);
  // 推进会话代次，若仍有写权正在撤回则返回假。
  bool revoke_stale_caps(Session *session);
  // 恢复会话授权，导出中的能力推迟到迁移后评估。
  void resume_stale_caps(Session *session);
  // 从对应目录项移除失效会话持有的租约。
  void remove_stale_leases(Session *session);

  // 副本在汇总需求变化时报告给当前权威端。
  void request_inode_file_caps(CInode *in);

  // 只比较现有范围和写者集合，真值表示投影需要调整。
  bool check_client_ranges(CInode *in, uint64_t size);
  // 修改投影中的字节范围，可另行报告新增或扩大。
  bool calc_new_client_ranges(CInode *in, uint64_t size,
			      bool *max_increased=nullptr);
  // 仅权威文件可提交范围更新，零长度表示不更新大小，返回假也可能已排队。
  bool check_inode_max_size(CInode *in, bool force_wrlock=false,
                            uint64_t newmax=0, uint64_t newsize=0,
			    utime_t mtime=utime_t());
  // 从指定能力开始检查写入上限通知，省略时遍历全部客户端，受抑制的项直接跳过。
  void share_inode_max_size(CInode *in, Capability *only_cap=0);

  // -- client leases --
  // 处理客户端续期、主动释放和撤销确认。
  void handle_client_lease(const cref_t<MClientLease> &m);

  // 单个目录项自行检查父目录资格，结果编码进应答缓冲区。
  void issue_client_lease(CDentry *dn, CInode *in, const MDRequestRef &mdr, utime_t now, bufferlist &bl);
  // 目录级资格可以在遍历目录时复用，目录项锁仍需单独检查。
  /// whether the directory lets mdr's client hold dentry leases in it at all
  bool can_lease_dentries_in(CInode *diri, const MDRequestRef &mdr);
  // 使用预先计算的目录资格，目标 inode 为空可表示负目录项。
  /// issue_client_lease() for a caller that has asked can_lease_dentries_in()
  /// once for all the dentries of a directory
  void issue_client_lease(CDentry *dn, CInode *in, const MDRequestRef &mdr, utime_t now,
			  bufferlist &bl, bool dir_leasable);
  // 逐客户端发送带当前序号的撤销请求，等待实际归还。
  void revoke_client_leases(SimpleLock *lock);
  // 按协商的应答格式决定是否附带备用名称。
  void encode_lease(bufferlist& bl, const session_info_t& info, const LeaseStat& ls);

protected:
  // 广播无载荷动作，降级时跳过未到重加入阶段的副本。
  void send_lock_message(SimpleLock *lock, int msg);
  // 随动作下发编码后的锁保护数据。
  void send_lock_message(SimpleLock *lock, int msg, const bufferlist &data);

  // -- locks --
  // 统一释放本地引用并按远端分组通知，布尔值控制是否同时退读锁。
  void _drop_locks(MutationImpl *mut, std::set<CInode*> *pneed_issue, bool drop_rdlocks);

  // 在同步和客户端独占之间选择简单锁稳定状态。
  void simple_eval(SimpleLock *lock, bool *need_issue);
  // 处理简单锁指令以及副本锁定确认。
  void handle_simple_lock(SimpleLock *lock, const cref_t<MLock> &m);

  // 把写入集中到权威端，可能需要等待租约和副本。
  void simple_lock(SimpleLock *lock, bool *need_issue=0);
  // 将简单锁转为唯一客户端独占状态。
  void simple_excl(SimpleLock *lock, bool *need_issue=0);
  // 为某笔请求预留独占权，仍需由申请者登记持有。
  void simple_xlock(SimpleLock *lock);

  // 分散消息的独立接口声明，当前分派实际共用文件锁处理入口。
  void handle_scatter_lock(ScatterLock *lock, const cref_t<MLock> &m);
  // 分散转换快速路径的声明，本文件实现的直接转换在 scatter_mix。
  bool scatter_scatter_fastpath(ScatterLock *lock);
  // 分散写接口声明，实际混合态转换由 scatter_mix 驱动。
  void scatter_scatter(ScatterLock *lock, bool nowait=false);
  // 临时同步尚未实现，调用会触发终止。
  void scatter_tempsync(ScatterLock *lock, bool *need_issue=0);

  // 合并分片差量后提交日志，写引用由回调释放。
  void scatter_writebehind(ScatterLock *lock);

  // 回写完成后应用变更并按状态通知副本。
  void scatter_writebehind_finish(ScatterLock *lock, MutationRef& mut);

  // 检查缺失权限是否受持锁变更阻塞，可放宽到稳定态占用。
  bool _need_flush_mdlog(CInode *in, int wanted_caps, bool lock_state_any=false);
  // 发放序号不匹配时只接受新增需求。
  void adjust_cap_wanted(Capability *cap, int wanted, int issue_seq);
  // 分流客户端能力更新、普通回写和快照回写。
  void handle_client_caps(const cref_t<MClientCaps> &m);
  // 按脏位和协商特性合并字段，零脏位允许空消息。
  void _update_cap_fields(CInode *in, int dirty, const cref_t<MClientCaps> &m, mempool_inode *pi);
  // 更新指定快照覆盖的版本，快照号为 CEPH_NOSNAP 时直接发送已有确认。
  void _do_snap_update(CInode *in, snapid_t snap, int dirty, snapid_t follows, client_t client, const cref_t<MClientCaps> &m, const ref_t<MClientCaps> &ack);
  // 补齐严格早于上界的空回写，默认覆盖所有待处理快照。
  void _do_null_snapflush(CInode *head_in, client_t client, snapid_t last=CEPH_NOSNAP);
  // 提交脏字段或范围变更，返回真时由日志完成路径接手确认。
  bool _do_cap_update(CInode *in, Capability *cap, int dirty, snapid_t follows, const cref_t<MClientCaps> &m,
		      const ref_t<MClientCaps> &ack, bool *need_flush=NULL);
  // 接收批量释放，逐项核验能力实例和代次。
  void handle_client_cap_release(const cref_t<MClientCapRelease> &m);
  // 解冻重试沿用原始编号与序号，防止释放较新的能力。
  void _do_cap_release(client_t client, inodeno_t ino, uint64_t cap_id, ceph_seq_t mseq, ceph_seq_t seq);
  // 按等待时间推动快照回写，避免长期阻塞冻结。
  void caps_tick();

  // 本地写权不可用时登记请求重试。
  bool local_wrlock_start(LocalLockC *lock, const MDRequestRef& mut);
  // 最后一个本地写者退出时唤醒独占等待者。
  void local_wrlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut);
  // 先使缓存失效，再尝试绑定本地独占者。
  bool local_xlock_start(LocalLockC *lock, const MDRequestRef& mut);
  // 独占解除后先唤醒请求，静默锁还要恢复能力评估。
  void local_xlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut);

  // 文件、分片树和递归统计共用的节点间状态机入口。
  void handle_file_lock(ScatterLock *lock, const cref_t<MLock> &m);
  // 启动混合态，必要时先收集同步副本的确认。
  void scatter_mix(ScatterLock *lock, bool *need_issue=0);
  // 排空冲突权限与引用后让唯一客户端独占文件锁。
  void file_excl(ScatterLock *lock, bool *need_issue=0);
  // 为独占文件提供受限同步读，要求没有远端能力需求。
  void file_xsyn(SimpleLock *lock, bool *need_issue=0);

  // 权威端按来源 rank 更新副本需求并重评相关锁。
  void handle_inode_file_caps(const cref_t<MInodeFileCaps> &m);

  // 日志完成后应用投影、确认回写、释放引用并按标志补发权限。
  void file_update_finish(CInode *in, MutationRef& mut, unsigned flags,
			  client_t client, const ref_t<MClientCaps> &ack);

  // 目标和确认都存在时附上子卷编号。
  void maybe_set_subvolume_id(const CInode* head_in, ref_t<MClientCaps>& ack);
  // 按首次入队时间跟踪需要合并回 inode 的分散更新。
  xlist<ScatterLock*> updated_scatterlocks;

  // Maintain a global list to quickly find if any caps are late revoking
  // 全局撤权链的队首用于快速判断是否已有超时。
  elist<Capability*> revoking_caps;
  // Maintain a per-client list to find clients responsible for late ones quickly
  // 按客户端编号组织同一批撤权记录，支持逐客户端检查。
  std::map<client_t, elist<Capability*> > revoking_caps_by_client;

  // 历史版本等待回写的队列，节点嵌在 inode 内。
  elist<CInode*> need_snapflush_inodes;

private:
  friend class C_MDL_CheckMaxSize;
  friend class C_MDL_RequestInodeFileCaps;
  friend class C_Locker_FileUpdate_finish;
  friend class C_Locker_RetryCapRelease;
  friend class C_Locker_Eval;
  friend class C_Locker_ScatterWB;
  friend class LockerContext;
  friend class LockerLogContext;

  // 静默冲突时释放祖先锁及本地固定，让快照操作可以前进。
  void handle_quiesce_failure(const MDRequestRef& mdr, std::string_view& marker);

  // 以字节计算增长上限，按对象数限制增量后再对齐布局。
  uint64_t calc_new_max_size(const inode_const_ptr& pi, uint64_t size);
  // 求键和值的总字节数，不含编码开销。
  __u32 get_xattr_total_length(mempool_xattr_map &xattr);
  // 解码到临时映射，超限时保留原内容并推进版本。
  void decode_new_xattrs(mempool_inode *inode,
			 mempool_xattr_map *px,
			 const cref_t<MClientCaps> &m);

  // 所属 rank 提供消息、日志和等待队列，生命期由外部管理。
  MDSRank *mds;
  // 借用元数据缓存定位对象、安排恢复并提交父链变化。
  MDCache *mdcache;
  // 单独的文件锁链表在本实现中没有入队路径。
  xlist<ScatterLock*> updated_filelocks;

  // cap messages held back by should_defer_client_caps_for_snap(), in
  // arrival order
  // 按 inode 号保留原消息引用，同一编号的向量维持到达顺序。
  std::map<inodeno_t, std::vector<cref_t<MClientCaps>>> caps_waiting_for_snap;
};
#endif
