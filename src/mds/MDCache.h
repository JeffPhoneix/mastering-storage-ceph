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
#ifndef CEPH_MDCACHE_H
#define CEPH_MDCACHE_H

#include <atomic>
#include <chrono>
#include <string_view>
#include <thread>
#include <unordered_map>

#include "common/DecayCounter.h"
#include "common/MemoryModel.h"
#include "common/admin_finisher.h"
#include "include/common_fwd.h"
#include "include/types.h"
#include "common/filepath.h"
#include "include/elist.h"
#include "include/rados/rados_types.hpp"

#include "osdc/Filer.h"
#include "CInode.h"
#include "CDentry.h"
#include "CDir.h"
#include "include/Context.h"
#include "RecoveryQueue.h"
#include "StrayManager.h"
#include "OpenFileTable.h"
#include "MDSContext.h"
#include "LogSegmentRef.h"

#include <boost/intrusive_ptr.hpp>

class EMetaBlob;
class MCacheExpire;
class MClientRequest;
class MClientSnap;
class MDentryLink;
class MDentryUnlink;
class MDirUpdate;
class MDiscover;
class MDiscoverReply;
class MDSMap;
class MDSRank;
class MMDSCacheRejoin;
class MMDSFindIno;
class MMDSFindInoReply;
class MMDSFragmentNotify;
class MMDSFragmentNotifyAck;
class MMDSOpenIno;
class MMDSOpenInoReply;
class MMDSResolve;
class MMDSResolveAck;
class MMDSSnapUpdate;
class Session;
class Migrator;

class Session;
class QuarantineTracker;

class ESubtreeMap;

struct MutationImpl;
struct MDRequestImpl;
// 变更可跨日志回调存活，侵入式引用让各阶段共享同一份投影和锁状态。
typedef boost::intrusive_ptr<MutationImpl> MutationRef;
// 请求在活动表和重试回调之间共享，移出表后仍可能有回调持有它。
typedef boost::intrusive_ptr<MDRequestImpl> MDRequestRef;

enum {
  l_mdc_first = 3000,

  // dir updates for replication
  l_mdc_dir_update,
  l_mdc_dir_update_receipt,
  l_mdc_dir_try_discover,
  l_mdc_dir_send_discover,
  l_mdc_dir_handle_discover,

  // How many inodes currently in stray dentries
  l_mdc_num_strays,
  // How many stray dentries are currently delayed for purge due to refs
  l_mdc_num_strays_delayed,
  // How many stray dentries are currently being enqueued for purge
  l_mdc_num_strays_enqueuing,

  // How many dentries have ever been added to stray dir
  l_mdc_strays_created,
  // How many dentries have been passed on to PurgeQueue
  l_mdc_strays_enqueued,
  // How many strays have been reintegrated?
  l_mdc_strays_reintegrated,
  // How many strays have been migrated?
  l_mdc_strays_migrated,

  // How many inode sizes currently being recovered
  l_mdc_num_recovering_processing,
  // How many inodes currently waiting to have size recovered
  l_mdc_num_recovering_enqueued,
  // How many inodes waiting with elevated priority for recovery
  l_mdc_num_recovering_prioritized,
  // How many inodes ever started size recovery
  l_mdc_recovery_started,
  // How many inodes ever completed size recovery
  l_mdc_recovery_completed,

  l_mdss_ireq_quiesce_path,
  l_mdss_ireq_quiesce_inode,
  l_mdss_ireq_enqueue_scrub,
  l_mdss_ireq_exportdir,
  l_mdss_ireq_flush,
  l_mdss_ireq_fragmentdir,
  l_mdss_ireq_fragstats,
  l_mdss_ireq_inodestats,

  l_mdc_uninline_started,
  l_mdc_uninline_succeeded,
  l_mdc_uninline_write_failed,

  l_mdc_cache_trim_throttle,

  l_mdc_last,
};

// flags for path_traverse();
// 允许向权威端发现缺失路径，即使未显式设置，反复转发超过当前深度也可能改走发现。
static const int MDS_TRAVERSE_DISCOVER		= (1 << 0);
// 调用方已保护路径，遍历时可跳过通常的目录项可读性等待。
static const int MDS_TRAVERSE_PATH_LOCKED	= (1 << 1);
// 需要末级目录项时，当前版本中确认缺失的名字也可用空链接返回。
static const int MDS_TRAVERSE_WANT_DENTRY	= (1 << 2);
// 要求目标在本地权威范围内，归属不明时等待，归属在外时可转发。
static const int MDS_TRAVERSE_WANT_AUTH		= (1 << 3);
// 保护第一条路径的快照视图，成功后记录该组锁已取得。
static const int MDS_TRAVERSE_RDLOCK_SNAP	= (1 << 4);
// 双路径操作单独跟踪第二组快照锁，避免误用第一条路径的完成标志。
static const int MDS_TRAVERSE_RDLOCK_SNAP2	= (1 << 5);
// 随快照锁查找可继承的目录布局，供新对象选用。
static const int MDS_TRAVERSE_WANT_DIRLAYOUT	= (1 << 6);
// 遍历时逐级向 Locker 申请路径锁，遇到冲突交给请求重试。
static const int MDS_TRAVERSE_RDLOCK_PATH	= (1 << 7);
// 遍历取锁时，末项为空或只要求目录项才申请独占锁，已有目标且要取 inode 时走读锁。
static const int MDS_TRAVERSE_XLOCK_DENTRY	= (1 << 8);
// 末项独占分支需要新取父目录写锁时，同时读锁权限信息，防止权限属性并发改变。
static const int MDS_TRAVERSE_RDLOCK_AUTHLOCK	= (1 << 9);
// 先尝试挂接起点的锁缓存，后续可复用其中已持有的锁。
static const int MDS_TRAVERSE_CHECK_LOCKCACHE	= (1 << 10);
// 即使也要求目录项，仍需检查已有目标 inode 及其权威归属。
static const int MDS_TRAVERSE_WANT_INODE	= (1 << 11);
// 导入途中若需越过已静默的目录去发现路径，返回可重试错误。
static const int MDS_TRAVERSE_IMPORT            = (1 << 12);


// flags for predirty_journal_parents()
// 主链接承担递归用量，其他硬链接不能重复累计同一份数据。
static const int PREDIRTY_PRIMARY = 1; // primary dn, adjust nested accounting
// 名字增删还会改变直接父目录的时间和目录项统计。
static const int PREDIRTY_DIR = 2;     // update parent dir mtime/size
// 限制本次投影只到父级，使回滚无需撤销更高祖先的改动。
static const int PREDIRTY_SHALLOW = 4; // only go to immediate parent (for easier rollback)

using namespace std::literals::chrono_literals;

// 每个 MDS 秩维护本地命名空间及副本，协调路径查找、请求生存期和跨秩恢复。
class MDCache {
 public:
  // 按发送秩归并缓存过期消息，迁移结束后可逐源处理或丢弃。
  typedef std::map<mds_rank_t, ref_t<MCacheExpire>> expiremap;

  // 用单调粗粒度时钟衡量等待时长，避免墙钟校时影响超时判断。
  using clock = ceph::coarse_mono_clock;
  // 保存同一时钟域内可直接比较的时间点。
  using time = ceph::coarse_mono_time;

  // -- discover --
  // 一次发现请求保留可重发的参数，等待者另挂在起点或缺失名字上。
  struct discover_info_t {
    // 先建立空记录，创建方再按发现对象补齐参数。
    discover_info_t() {}
    // 在途记录销毁时归还它持有的起点引用。
    ~discover_info_t() {
      // 发现基础 inode 时本地还没有起点，无引用可释放。
      if (basei)
	// 配对撤销发现专用引用，其他持有者仍可保留该对象。
	basei->put(MDSCacheObject::PIN_DISCOVERBASE);
    }
    // 已有起点时在发送前固定它，避免等待远端期间被缓存回收。
    void pin_base(CInode *b) {
      // 记录实际持有的对象，回收时无需再按编号查找。
      basei = b;
      // 给本次发现单独记一次引用，不能用路径锁代替。
      basei->get(MDSCacheObject::PIN_DISCOVERBASE);
    }

    // 发送和重发沿用此事务号，回复据此匹配在途记录。
    ceph_tid_t tid = 0;
    // 指定接收发现消息的秩，故障恢复时只重发发往该秩的请求。
    mds_rank_t mds = -1;
    // 标识远端解析路径的起始 inode，也可直接指定待发现的基础 inode。
    inodeno_t ino;
    // 从首个名字选择起始分片，对端分片变化后可能需要重新定位。
    frag_t frag;
    // 默认查当前版本，快照路径则携带对应的可见性边界。
    snapid_t snap = CEPH_NOSNAP;
    // 保存相对起点尚未解析的后缀，单查分片时无需名字。
    filepath want_path;
    // 仅在本地已有基础对象并取得引用后才非空。
    CInode *basei = nullptr;
    // 从 inode 出发需连同起始目录分片一起返回，从已有分片出发则省略。
    bool want_base_dir = false;
    // 把调用方已锁路径的条件传给对端，以便解析受锁保护的末项。
    bool path_locked = false;
  };

  // [reconnect/rejoin caps]
  // 客户端重连先登记能力状态，待快照域祖先打开后再补齐刷新义务。
  struct reconnected_cap_info_t {
    // 从未报告快照或脏能力的状态开始汇总。
    reconnected_cap_info_t() {}
    // 保存客户端上次所见快照域的根编号，用于发现域归属改变。
    inodeno_t realm_ino = 0;
    // 记录客户端已跟随的快照序号，落后于当前版本时检查欠缺的刷新。
    snapid_t snap_follows = 0;
    // 按位保留尚有脏数据或元数据的能力种类，恢复锁状态时使用。
    int dirty_caps = 0;
    // 标出仍需处理快照刷新的重连记录，供延迟打开快照域后复查。
    bool snapflush = 0;
  };

  // -- find_ino_peer --
  // 按 inode 号向其他秩询问路径，收到路径后还要在本地重新遍历。
  struct find_ino_peer_info_t {
    // 初始没有在等的对端，也没有排除过任何候选秩。
    find_ino_peer_info_t() {}
    // 每次收到回复先按此号复查本地缓存，其他请求可能已补齐对象。
    inodeno_t ino;
    // 同一次逐秩查询共用事务号，完成后迟到的回复找不到记录。
    ceph_tid_t tid = 0;
    // 本地找到对象后排队唤醒，所有候选均查无结果时以过期错误完成。
    MDSContext *fin = nullptr;
    // 决定遍历对端提示的路径时能否沿用已有锁保护。
    bool path_locked = false;
    // 优先尝试提示秩，取出后清空以免反复询问同一目标。
    mds_rank_t hint = MDS_RANK_NONE;
    // 记录当前等待哪一秩的回复，故障时可针对该轮重新选点。
    mds_rank_t checking = MDS_RANK_NONE;
    // 记录已回复的秩，提示路径未能定位目标时可清空后重查。
    std::set<mds_rank_t> checked;
  };

  // 恢复回调需要更新打开 inode 和重建会话的内部进度。
  friend class C_MDC_RejoinOpenInoFinish;
  friend class C_MDC_RejoinSessionsOpened;

  // 锁管理、迁移和负载均衡直接协作维护缓存对象及子树状态。
  friend class Locker;
  friend class Migrator;
  friend class MDBalancer;

  // StrayManager needs to be able to remove_inode() from us
  // when it is done purging
  // 清理器完成删除后可从缓存索引移除对应 inode。
  friend class StrayManager;

  // 绑定所属秩和外部清除队列，并启动周期性缓存维护线程。
  explicit MDCache(MDSRank *m, PurgeQueue &purge_queue_);
  // 销毁时等待维护线程退出，调用方需先安排停止维护。
  ~MDCache();

  // 重放时记下已被占用的编号，供后续分配核对。
  void insert_taken_inos(inodeno_t ino) {
    // 同一编号多次出现仍只占一项，分配时只需避让一次。
    replay_taken_inos.insert(ino);
  }
  // 已完成对账的编号无需继续留在重放集合。
  void clear_taken_inos(inodeno_t ino) {
    replay_taken_inos.erase(ino);
  }
  // 一次删除同时返回是否命中，避免同一占用记录被消费两次。
  bool test_and_clear_taken_inos(inodeno_t ino) {
    return replay_taken_inos.erase(ino) != 0;
  }
  // 集合为空表示没有剩余的重放占号记录。
  bool is_taken_inos_empty(void) {
    return replay_taken_inos.empty();
  }

  // 返回配置的缓存字节上限，尚未扣除预留空间。
  uint64_t cache_limit_memory(void) {
    return cache_memory_limit;
  }
  // 以扣除预留量后的目标为分母计算超额比例。
  double cache_toofull_ratio(void) const {
    // 这部分字节可用于常驻缓存，剩余容量留给临时增长。
    double memory_reserve = cache_memory_limit*(1.0-cache_reservation);
    // 未到目标时压力为零，超出时只计超过目标的部分。
    return fmax(0.0, (cache_size()-memory_reserve)/memory_reserve);
  }
  // 刚好达到目标仍不算超额。
  bool cache_toofull(void) const {
    return cache_toofull_ratio() > 0.0;
  }
  // 以缓存对象内存池实际分配的字节数估算占用。
  uint64_t cache_size(void) const {
    return mempool::get_pool(mempool::mds_co::id).allocated_bytes();
  }
  // 健康告警比较配置上限的倍数，与开始回收的水位分开。
  bool cache_overfull(void) const {
    return cache_size() > cache_memory_limit*cache_health_threshold;
  }
  /* Would nr_dentries more entries still fit below the size that trimming
   * keeps the cache at?  An entry is assumed to take what an entry in
   * cache takes now on average.  With fewer entries in cache than that,
   * the average says little; the cache is then taken to have room as
   * long as it is less than half full.  A cache that has lately trimmed
   * as many entries as that has no room either: it makes room only by
   * dropping entries again. */
  // 估算再接纳一批目录项会不会立刻引发回收。
  bool cache_has_room_for(uint64_t nr_dentries) const {
    // 先从字节预算扣除预留比例，再与当前内存池占用比较。
    double memory_reserve = cache_memory_limit*(1.0-cache_reservation);
    // 用内存池的字节数同时判断当前水位和估算每项开销。
    uint64_t used = cache_size();
    // 已超过回收目标时直接拒绝新增批次。
    if (used > memory_reserve)
      return false;
    // 近期淘汰量已达到本批规模时，避免刚装入就挤掉同量条目。
    if (trim_counter.get() >= nr_dentries)
      return false;
    // 普通和低优先级队列都占用缓存，估算时合并计数。
    uint64_t nr_cached = lru.lru_get_size() + bottom_lru.lru_get_size();
    // 样本比待装批次还小时，保守要求至少空出一半目标容量。
    if (nr_cached < nr_dentries)
      return used <= memory_reserve / 2;
    // 按整数平均字节数外推新增开销，恰好达到目标仍可容纳。
    return used + nr_dentries * (used / nr_cached) <= memory_reserve;
  }

  // 轮换接收无主链接的目录，并跟踪尚未结束的分片操作。
  void advance_stray();

  // 返回临时分布策略所需的目录分片位数。
  unsigned get_ephemeral_dist_frag_bits() const {
    return export_ephemeral_dist_frag_bits;
  }
  // 判断是否启用按分片分布的临时导出策略。
  bool get_export_ephemeral_distributed_config(void) const {
    return export_ephemeral_distributed_config;
  }

  // 判断是否允许随机选择临时导出目标。
  bool get_export_ephemeral_random_config(void) const {
    return export_ephemeral_random_config;
  }

  // 查询是否启用符号链接目标的恢复支持。
  bool get_symlink_recovery(void) const {
    return symlink_recovery;
  }

  // 判断保留历史版本前是否优先采用全局快照域的最新序号。
  bool get_use_global_snaprealm_seq(void) const {
    return use_global_snaprealm_seq;
  }

  // 查询均衡器是否执行目录导出固定策略。
  bool get_bal_export_pin(void) const {
    return bal_export_pin;
  }

  /**
   * Call this when you know that a CDentry is ready to be passed
   * on to StrayManager (i.e. this is a stray you've just created)
   */
  // 新建的孤儿目录项就绪后交给清理器判定去向。
  void notify_stray(CDentry *dn) {
    // 只有父目录属于内部孤儿目录时才适用这条清理路径。
    ceph_assert(dn->get_dir()->get_inode()->is_stray());
    // 已进入清除流程的目录项不能再次入队。
    if (dn->state_test(CDentry::STATE_PURGING))
      return;

    // 重新检查链接和引用条件，本次通知并不意味着立刻删除。
    stray_manager.eval_stray(dn);
  }

  // 按 inode 号及可选分片选择临时导出目标，最大秩数为零时返回无目标。
  mds_rank_t hash_into_rank_bucket(inodeno_t ino, frag_t fg=0);

  // 重连结束且可写时复查零链接的非基础对象，可选择延迟评估。
  void maybe_eval_stray(CInode *in, bool delay=false);
  // 只尝试清理本地权威且未冻结的孤儿目录分片中的目录项。
  void clear_dirty_bits_for_stray(CInode* diri);

  // 请求分派据此判断能否继续修改元数据。
  bool is_readonly() { return readonly; }
  // 将本秩切入只读状态，阻止后续普通写请求。
  void force_readonly();

  // 按目录分片当前状态评估是否需要调整分片。
  void maybe_fragment(CDir* dir);

  // 从文件系统映射选取普通文件默认布局。
  static file_layout_t gen_default_file_layout(const MDSMap &mdsmap);
  // 为元数据日志选择独立的默认存储布局。
  static file_layout_t gen_default_log_layout(const MDSMap &mdsmap);

  void register_perfcounters();

  // 发放或续租时按时长选池，更新租约队列位置和绝对到期时刻。
  void touch_client_lease(ClientLease *r, int pool, utime_t ttl) {
    // 把租约节点移至指定池尾部，便于从队首检查过期项。
    client_leases[pool].push_back(&r->item_lease);
    // 保存传入的绝对到期时刻，后续无需再加租期。
    r->ttl = ttl;
  }

  // 孤儿目录项移除后同步清理器的存量。
  void notify_stray_removed()
  {
    // 这里只扣减现存数量，实际清除由独立流程完成。
    stray_manager.notify_stray_removed();
  }

  // 新增孤儿目录项时通知清理器计入存量。
  void notify_stray_created()
  {
    // 新增时同时增加现存量和累计创建量。
    stray_manager.notify_stray_created();
  }

  // 从远程硬链接检查能否把孤儿主链接重新接回命名空间。
  void eval_remote(CDentry *dn)
  {
    // 管理器只对已关联目标的当前版本远程链接继续检查其投影主链接。
    stray_manager.eval_remote(dn);
  }

  // 对端失效后清除面向它的孤儿处理请求。
  void drop_stray_requests_to(mds_rank_t who)
  {
    // 释放等待失效秩回复的目录项，退出期间也归还相应的迁移额度。
    stray_manager.drop_requests_to(who);
  }

  // 用在途记录构造消息，重发时保留原事务号。
  void _send_discover(discover_info_t& dis);
  // 先在本地登记发现事务，再由调用方填入路径并发送。
  discover_info_t& _create_discover(mds_rank_t mds) {
    // 递增本地序号，使并发发现可以独立匹配回复。
    ceph_tid_t t = ++discover_last_tid;
    // 直接在表中构造记录，避免复制持有起点引用的状态。
    discover_info_t& d = discovers[t];
    // 消息携带的事务号必须与索引键一致。
    d.tid = t;
    // 保存目标秩供发送和故障重发筛选。
    d.mds = mds;
    // 返回表内引用，调用方继续填充本次发现的专有字段。
    return d;
  }

  // 同一来源和基础编号的查找共享一次发送，完成时一起唤醒。
  void discover_base_ino(inodeno_t want_ino, MDSContext *onfinish, mds_rank_t from=MDS_RANK_NONE);
  // 按近似分片向指定秩或起点权威秩发现，等待者挂在 inode 上。
  void discover_dir_frag(CInode *base, frag_t approx_fg, MDSContext *onfinish,
			 mds_rank_t from=MDS_RANK_NONE);
  // 从 inode 按首个名字定位分片，权威有歧义时先等归属确定。
  void discover_path(CInode *base, snapid_t snap, filepath want_path, MDSContext *onfinish,
		     bool path_locked=false, mds_rank_t from=MDS_RANK_NONE);
  // 已有起始分片时按首个名字和快照挂等待者，无需再取起始分片。
  void discover_path(CDir *base, snapid_t snap, filepath want_path, MDSContext *onfinish,
		     bool path_locked=false);
  // 对指定秩重发尚留在发现表中的事务。
  void kick_discovers(mds_rank_t who);  // after a failure.

  // adjust subtree auth specification
  //  dir->dir_auth
  //  imports/exports/nested_exports
  //  join/split subtrees as appropriate
  // 只要还有已登记的子树根，缓存就仍维护着权威边界。
  bool is_subtrees() { return !subtrees.empty(); }
  template<typename T>
  // 将根追加到调用方容器，保留其中已有内容。
  void get_subtrees(T& c) {
    // 仅对支持这里所需类型的向量提前分配空间。
    if constexpr (std::is_same_v<T, std::vector<CDir*>>)
      c.reserve(c.size() + subtrees.size());
    // 每个键代表一棵子树，值中的下一级边界不在此处重复展开。
    for (const auto& p : subtrees) {
      c.push_back(p.first);
    }
  }
  // 修改根的权威组合并重新划分嵌套边界，可选择是否同步调整热度。
  void adjust_subtree_auth(CDir *root, mds_authority_t auth, bool adjust_pop=true);
  // 将主秩和可选的第二秩封装为统一的权威描述。
  void adjust_subtree_auth(CDir *root, mds_rank_t a, mds_rank_t b=CDIR_AUTH_UNKNOWN) {
    // 复用完整的边界调整流程，默认同步修正子树热度。
    adjust_subtree_auth(root, mds_authority_t(a,b));
  }
  // 以已打开的下级目录分片限定本次权威调整范围。
  void adjust_bounded_subtree_auth(CDir *dir, const std::set<CDir*>& bounds, mds_authority_t auth);
  // 单一权威时把第二秩明确设为未知。
  void adjust_bounded_subtree_auth(CDir *dir, const std::set<CDir*>& bounds, mds_rank_t a) {
    // 保留给定的下级边界，避免把权威变更扩展到嵌套子树。
    adjust_bounded_subtree_auth(dir, bounds, mds_authority_t(a, CDIR_AUTH_UNKNOWN));
  }
  // 按传入分片编号对齐本地边界后再调整权威。
  void adjust_bounded_subtree_auth(CDir *dir, const std::vector<dirfrag_t>& bounds, const mds_authority_t &auth);
  // 仅指定一个秩时按无第二权威的边界方案处理。
  void adjust_bounded_subtree_auth(CDir *dir, const std::vector<dirfrag_t>& bounds, mds_rank_t a) {
    // 交由编号版本先对齐本地分片范围，再应用单秩归属。
    adjust_bounded_subtree_auth(dir, bounds, mds_authority_t(a, CDIR_AUTH_UNKNOWN));
  }
  // 按目录合并范围后收集范围内已经打开的叶子分片，缺失的目录直接跳过。
  void map_dirfrag_set(const std::list<dirfrag_t>& dfs, std::set<CDir*>& result);
  // 尝试消除可合并的权威边界并复查受影响的锁。
  void try_subtree_merge(CDir *root);
  // 在指定根尝试合并，把需重新评估的 inode 汇集给调用方。
  void try_subtree_merge_at(CDir *root, std::set<CInode*> *to_eval, bool adjust_pop=true);
  // 由 Locker 重新评估权威根的文件锁和递归统计锁。
  void eval_subtree_root(CInode *diri);
  // 沿当前父链向上寻找所属子树根。
  CDir *get_subtree_root(CDir *dir);
  // 沿投影父链查找，计入尚未应用的重命名。
  CDir *get_projected_subtree_root(CDir *dir);
  // 叶子指没有下一级子树边界，目录内仍可能有文件。
  bool is_leaf_subtree(CDir *dir) {
    // 先确认是登记过的根，避免下标访问凭空创建记录。
    ceph_assert(subtrees.count(dir));
    // 边界集合为空才是子树层次中的叶子。
    return subtrees[dir].empty();
  }
  // 移除根的子树记录并解除相应的缓存固定。
  void remove_subtree(CDir *dir);
  // 直接检查是否以根身份登记，普通后代不会命中。
  bool is_subtree(CDir *root) {
    return subtrees.count(root);
  }
  // 取出该根当前登记的直接下级边界。
  void get_subtree_bounds(CDir *root, std::set<CDir*>& bounds);
  // 推算若在此处划出新根会包含哪些下级边界。
  void get_wouldbe_subtree_bounds(CDir *root, std::set<CDir*>& bounds);
  // 以本地目录对象集合核对缓存中的边界。
  void verify_subtree_bounds(CDir *root, const std::set<CDir*>& bounds);
  // 以分片编号列表核对边界，可用于检查外部描述。
  void verify_subtree_bounds(CDir *root, const std::list<dirfrag_t>& bounds);

  // 先登记旧父和新父，供提交前查询投影拓扑。
  void project_subtree_rename(CInode *diri, CDir *olddir, CDir *newdir);
  // 应用重命名后按实际父链重整边界，按需消费最早的投影记录。
  void adjust_subtree_after_rename(CInode *diri, CDir *olddir, bool pop);

  // 收集本秩持有权威标志的根，允许归属仍在过渡中。
  auto get_auth_subtrees() {
    std::vector<CDir*> c;
    // 遍历根索引，每棵子树只检查一次。
    for (auto& p : subtrees) {
      auto& root = p.first;
      // 此处仅检查本地权威标志，未排除双权威。
      if (root->is_auth()) {
        c.push_back(root);
      }
    }
    return c;
  }

  // 收集已明确归本秩的根供需要稳定归属的操作使用。
  auto get_fullauth_subtrees() {
    std::vector<CDir*> c;
    // 逐根检查权威状态，无需展开各根下的目录项。
    for (auto& p : subtrees) {
      auto& root = p.first;
      // 同时满足本地权威且归属无歧义才纳入结果。
      if (root->is_full_dir_auth()) {
        c.push_back(root);
      }
    }
    return c;
  }
  // 只需要数量时直接累加，省去构造根列表。
  auto num_subtrees_fullauth() const {
    std::size_t n = 0;
    // 按子树根计数，与目录包含多少分片或文件无关。
    for (auto& p : subtrees) {
      auto& root = p.first;
      // 迁移期间权威有歧义的根暂不计入。
      if (root->is_full_dir_auth()) {
        ++n;
      }
    }
    return n;
  }

  // 统计已确定属于其他秩的子树。
  auto num_subtrees_fullnonauth() const {
    std::size_t n = 0;
    // 在同一根索引上逐项判断远端归属。
    for (auto& p : subtrees) {
      auto& root = p.first;
      // 同时排除本地权威和归属未定的根。
      if (root->is_full_dir_nonauth()) {
        ++n;
      }
    }
    return n;
  }

  // 总数包含歧义根，可能大于两类确定归属的计数之和。
  auto num_subtrees() const {
    return subtrees.size();
  }

  // 只统计客户端编号且本地未充当协作方的活动请求。
  int get_num_client_requests();

  // 按请求号去重，撞上协作请求时挂起消息等其结束，重复请求返回空引用。
  MDRequestRef request_start(const cref_t<MClientRequest>& req);
  // 为对端发来的指定尝试建立协作请求，要求该编号尚未登记。
  MDRequestRef request_start_peer(metareqid_t rid, __u32 attempt, const cref_t<Message> &m);
  // 本秩生成事务号并登记内部操作，后续复用统一的请求清理流程。
  MDRequestRef request_start_internal(int op);
  // 检查活动表中是否仍有该编号，供可能迟到的操作先行判断。
  bool have_request(metareqid_t rid) {
    return active_requests.count(rid);
  }
  // 调用方须保证请求仍在表中，未命中会触发断言。
  MDRequestRef request_get(metareqid_t rid);
  // 存在协作提交回调时先交给它提交或回滚，回调须再次进入完成流程。
  void request_finish(const MDRequestRef& mdr);
  // 转发后清理本地请求，无法转发的内部操作以跨设备错误完成。
  void request_forward(const MDRequestRef& mdr, mds_rank_t mds, int port=0);
  // 重试回调按请求来源重新分派，清理时已标记失效的请求不会再次执行。
  void dispatch_request(const MDRequestRef& mdr);
  // 先标记失效，再释放锁和固定引用、推进能力释放并从会话及活动表摘除。
  void request_cleanup(const MDRequestRef& r);
  
  // 会话关闭时终止请求，仍有对端协作的操作可能先脱离会话再收尾。
  void request_kill(const MDRequestRef& r);  // called when session closes

  // journal/snap helpers
  // 在同号历史版本中选末端严格晚于跟随位置的首项，没有则沿用当前版本。
  CInode *pick_inode_snap(CInode *in, snapid_t follows);
  // 在指定末快照处分离历史版本，使当前版本可继续修改。
  CInode *cow_inode(CInode *in, snapid_t last);
  // 修改链接前把受快照保护的旧目录项及必要的旧 inode 记入日志载荷。
  void journal_cow_dentry(MutationImpl *mut, EMetaBlob *metablob, CDentry *dn,
                          snapid_t follows=CEPH_NOSNAP,
			  CInode **pcow_inode=0, CDentry::linkage_t *dnl=0);
  // 记录脏 inode 的投影版本，并处理快照要求保留的旧状态。
  void journal_dirty_inode(MutationImpl *mut, EMetaBlob *metablob, CInode *in, snapid_t follows=CEPH_NOSNAP);

  // 将子 inode 的递归统计按快照区间投影到父分片，区分链接增删。
  void project_rstat_inode_to_frag(const MutationRef& mut,
				   CInode *cur, CDir *parent, snapid_t first,
				   int linkunlink, SnapRealm *prealm);
  // 对单段历史统计调整父分片，并按需更新已计入的基线。
  void _project_rstat_inode_to_frag(const CInode::mempool_inode* inode, snapid_t ofirst, snapid_t last,
				    CDir *parent, int linkunlink, bool update_inode);
  // 将分片当前统计与已计入值的差额向目录 inode 汇总。
  void project_rstat_frag_to_inode(const nest_info_t& rstat, const nest_info_t& accounted_rstat,
				   snapid_t ofirst, snapid_t last, CInode *pin, bool cow_head);
  // 向有关客户端广播配额状态，可排除指定客户端并标明配额本身发生变化。
  void broadcast_quota_to_client(CInode *in, client_t exclude_ct = -1, bool quota_change = false);
  // 在日志提交前逐级投影父目录统计，标志决定是否更新直接父级及继续向上。
  void predirty_journal_parents(MutationRef mut, EMetaBlob *blob,
				CInode *in, CDir *parent,
				int flags, int linkunlink=0,
				snapid_t follows=CEPH_NOSNAP);

  // peers
  // 主协调方登记跨秩更新，分别等待本地日志安全和对端提交确认。
  void add_uncommitted_leader(metareqid_t reqid, LogSegmentRef const& ls, std::set<mds_rank_t> &peers, bool safe=false) {
    // 保存更新所属日志段，最终提交记录写好后才能解除该段的依赖。
    uncommitted_leaders[reqid].ls = ls;
    // 复制尚欠确认的协作秩集合，收到确认后逐个移除。
    uncommitted_leaders[reqid].peers = peers;
    // 仅反映本地更新是否已安全写入，不能据此断定各方提交完毕。
    uncommitted_leaders[reqid].safe = safe;
  }
  // 把依赖该事务结束的回调挂到主协调记录上。
  void wait_for_uncommitted_leader(metareqid_t reqid, MDSContext *c) {
    // 回调等待最终提交日志完成，仅收到最后一个对端确认还不能唤醒。
    uncommitted_leaders[reqid].waiters.push_back(c);
  }
  // 判断指定来源是否仍欠这笔请求一次提交确认。
  bool have_uncommitted_leader(metareqid_t reqid, mds_rank_t from) {
    auto p = uncommitted_leaders.find(reqid);
    // 同时命中请求和来源才接受，重复确认不能再次扣减。
    return p != uncommitted_leaders.end() && p->second.peers.count(from) > 0;
  }
  // 标记最终提交正在写入，并提交完成记录。
  void log_leader_commit(metareqid_t reqid);
  // 本地更新安全后解除相应的恢复等待，必要时继续交换归属信息。
  void logged_leader_update(metareqid_t reqid);
  // 最终提交写入后解除日志段依赖，排队唤醒等待者并删掉记录。
  void _logged_leader_commit(metareqid_t reqid);
  // 移除确认者，非恢复期间最后一方确认才触发最终提交日志。
  void committed_leader_peer(metareqid_t r, mds_rank_t from);
  // 恢复时为已无待确认方且尚未开始提交的事务补记完成。
  void finish_committed_leaders();

  // 协作方保存主秩、日志段和可选的重放更新，以便决定提交或撤销。
  void add_uncommitted_peer(metareqid_t reqid, LogSegmentRef const& , mds_rank_t, MDPeerUpdate *su=nullptr);
  // 只向已登记的协作事务追加等待者，缺失时不会隐式创建。
  void wait_for_uncommitted_peer(metareqid_t reqid, MDSContext *c) {
    // 结束协作更新时统一将等待者交给秩的回调队列。
    uncommitted_peers.at(reqid).waiters.push_back(c);
  }
  // 唤醒等待者并释放旧目录等回滚依赖，默认要求记录存在。
  void finish_uncommitted_peer(metareqid_t reqid, bool assert_exist=true);
  // 请求号与主秩都匹配才返回更新对象，未保留更新时也可为空。
  MDPeerUpdate* get_uncommitted_peer(metareqid_t reqid, mds_rank_t leader);
  // 协作方提交日志写好后才向主秩发送已提交消息。
  void _logged_peer_commit(mds_rank_t from, metareqid_t reqid);

  // 建立本轮需参与故障恢复的秩集合。
  void set_recovery_set(std::set<mds_rank_t>& s);
  // 对端失效后重新检查依赖它的迁移、请求和恢复进度。
  void handle_mds_failure(mds_rank_t who);
  // 对端恢复可用时重新推动等它回复的缓存操作。
  void handle_mds_recovery(mds_rank_t who);

  // 根据子树边界重算对象权威标志，重放阶段单独处理。
  void recalc_auth_bits(bool replay);
  // 递归移除不再保留的 inode 及其下属缓存对象。
  void remove_inode_recursive(CInode *in);

  // 以主秩和请求号共同判断协作更新的结果是否仍未确定。
  bool is_ambiguous_peer_update(metareqid_t reqid, mds_rank_t leader) {
    auto p = ambiguous_peer_updates.find(leader);
    // 主秩没有待决集合时短路，查询不会创建空集合。
    return p != ambiguous_peer_updates.end() && p->second.count(reqid);
  }
  // 按主秩归集待裁决的请求，同一编号只登记一次。
  void add_ambiguous_peer_update(metareqid_t reqid, mds_rank_t leader) {
    ambiguous_peer_updates[leader].insert(reqid);
  }
  // 已知结果后从对应主秩的待决集合移除请求。
  void remove_ambiguous_peer_update(metareqid_t reqid, mds_rank_t leader) {
    // 调用者须已登记该主秩，后续直接访问它的请求集合。
    auto p = ambiguous_peer_updates.find(leader);
    auto q = p->second.find(reqid);
    // 缺少该请求意味着登记与撤销不配对。
    ceph_assert(q != p->second.end());
    p->second.erase(q);
    // 最后一笔裁决完毕就移除主秩入口，避免留下空的恢复依赖。
    if (p->second.empty())
      ambiguous_peer_updates.erase(p);
  }

  // 按请求号记录回滚所属主秩，归属协商还需等撤销完成。
  void add_rollback(metareqid_t reqid, mds_rank_t leader) {
    // 记住回滚对应的主秩，撤销未完成时不能提前对外声明子树。
    resolve_need_rollback[reqid] = leader;
  }
  // 撤销完成后解除等待并复查恢复阶段能否继续。
  void finish_rollback(metareqid_t reqid, const MDRequestRef& mdr);

  // ambiguous imports
  // 保存只有导入开始记录的根和下级边界，留待各秩协商。
  void add_ambiguous_import(dirfrag_t base, const std::vector<dirfrag_t>& bounds);
  // 将已打开的目录边界转换为可在恢复时比对的分片标识。
  void add_ambiguous_import(CDir *base, const std::set<CDir*>& bounds);
  // 检查本地是否仍需裁决这棵导入子树。
  bool have_ambiguous_import(dirfrag_t base) {
    return my_ambiguous_imports.count(base);
  }
  // 将待决导入的边界复制给调用者，后续撤销记录不影响副本。
  void get_ambiguous_import_bounds(dirfrag_t base, std::vector<dirfrag_t>& bounds) {
    // 先验证根存在，避免把未知导入误认为没有下级边界。
    ceph_assert(my_ambiguous_imports.count(base));
    bounds = my_ambiguous_imports[base];
  }
  // 撤销未获确认的导入并清理相应的待决状态。
  void cancel_ambiguous_import(CDir *);
  // 确认由本地接管待决导入所覆盖的范围。
  void finish_ambiguous_import(dirfrag_t dirino);
  // 开始交换故障前的事务与子树归属，保留阶段完成回调。
  void resolve_start(MDSContext *resolve_done_);
  // 组织发给恢复参与方的裁决信息。
  void send_resolves();
  // 前置依赖解除时只重试曾经推迟的子树通告。
  void maybe_send_pending_resolves() {
    // 没有未发通告时避免再次启动发送。
    if (resolves_pending)
      // 发送入口会复查子树迁移是否结束，仍有导入或导出时继续推迟。
      send_subtree_resolves();
  }
  
  // 在日志用的边界图上把一个下级边界从旧父移到新父。
  void _move_subtree_map_bound(dirfrag_t df, dirfrag_t oldparent, dirfrag_t newparent,
			       std::map<dirfrag_t,std::vector<dirfrag_t> >& subtrees);
  // 生成包含投影变动的子树映射日志事件，供重放还原边界。
  ESubtreeMap *create_subtree_map();

  // 同一路径的递归静默请求共享进度和失败记录，根请求据此决定结果。
  class QuiesceStatistics {
public:
    // 为新派生的 inode 操作计数，后续可能在取锁前失去对象。
    void inc_inodes() {
      inodes++;
    }
    // 单独记录已完成静默的对象，区别于刚发起的操作。
    void inc_inodes_quiesced() {
      inodes_quiesced++;
    }
    // 返回递增后的遍历次数，调用方按固定间隔重置心跳。
    uint64_t inc_heartbeat_count() {
      return ++heartbeat_count;
    }
    // 对设置了阻止静默标志的 inode 单独计数。
    void inc_inodes_blocked() {
      inodes_blocked++;
    }
    // 记录取锁前已被缓存淘汰、此次无需继续的对象。
    void inc_inodes_dropped() {
      inodes_dropped++;
    }
    // 读取已发起的 inode 操作总量。
    uint64_t get_inodes() const {
      return inodes;
    }
    // 读取已达到静默条件的数量。
    uint64_t get_inodes_quiesced() const {
      return inodes_quiesced;
    }
    // 读取因策略阻挡而跳过的数量。
    uint64_t get_inodes_blocked() const {
      return inodes_blocked;
    }
    // 保留失败请求的引用和返回码，供路径操作汇总错误。
    void add_failed(const MDRequestRef& mdr, int rc) {
      failed[mdr] = rc;
    }
    // 查询单个子请求是否已记录失败。
    int get_failed(const MDRequestRef& mdr) const {
      auto it = failed.find(mdr);
      // 未记录返回零，不能据此判断尚在执行的请求已经结束。
      return it == failed.end() ? 0 : it->second;
    }
    // 根请求遍历整张失败表以决定是否提前返回错误。
    const auto& get_failed() const {
      return failed;
    }
    void dump(Formatter* f) const {
      f->dump_unsigned("inodes", inodes);
      f->dump_unsigned("inodes_quiesced", inodes_quiesced);
      f->dump_unsigned("inodes_blocked", inodes_blocked);
      f->dump_unsigned("inodes_dropped", inodes_dropped);
      f->open_array_section("failed");
      for (auto& [mdr, rc] : failed) {
        f->open_object_section("failure");
        f->dump_object("request", *mdr);
        f->dump_int("result", rc);
        f->close_section();
      }
      f->close_section();
    }
private:
    // 跨子请求累加工作量，用于长遍历期间安排心跳。
    uint64_t heartbeat_count = 0;
    // 累计本轮纳入处理的 inode 操作数。
    uint64_t inodes = 0;
    // 记录完成静默的次数，独立于失败和跳过计数。
    uint64_t inodes_quiesced = 0;
    // 被明确禁止静默的对象在释放锁后计入此项。
    uint64_t inodes_blocked = 0;
    // 已从缓存消失的对象可在重新出现后再次尝试。
    uint64_t inodes_dropped = 0;
    // 以请求引用为键保留各自错误，直至共享统计对象释放。
    std::map<MDRequestRef, int> failed;
  };
  // 路径静默的完成上下文连接递归请求、隔离清理和外层通知。
  class C_MDS_QuiescePath : public MDSInternalContext {
  public:
    // 将回调绑定到缓存所属秩，外层完成通知可以省略。
    C_MDS_QuiescePath(MDCache *c, Context* _finisher=nullptr) :
      MDSInternalContext(c->mds), cache(c), finisher(_finisher) {}
    // 若上下文先被销毁，仍要给尚未通知的调用者一个终态。
    ~C_MDS_QuiescePath() {
      // 正常完成已清空指针时跳过取消通知。
      if (finisher) {
        // 用取消错误结束仍悬挂的外层操作。
        finisher->complete(-ECANCELED);
        // 消费后清空指针，标明通知责任已履行。
        finisher = nullptr;
      }
    }
    // 保留路径请求引用，让隔离清理可以在回调阶段找到原操作。
    void set_req(const MDRequestRef& _mdr) {
      mdr = _mdr;
    }
    // 将静默结果交给外层，隔离操作还需安排后续清理。
    void finish(int r) override {
      // 只有隔离路径且缓存与请求均可用时才安排清理。
      if (quarantine && cache && mdr) {
        // 先调度清理，外层回调收到结果时清理可能仍未完成。
        cache->schedule_quarantine_cleanup(mdr);
      }
      // 未提供外层通知时到此即可结束。
      if (finisher) {
        // 透传原结果，保留静默失败的具体错误码。
        finisher->complete(r);
        // 清空已完成回调，防止析构时再次发送取消。
        finisher = nullptr;
      }
    }
    // 递归派生的操作共享这份统计，直至最后一个持有者释放。
    std::shared_ptr<QuiesceStatistics> qs = std::make_shared<QuiesceStatistics>();
    // 通过所属缓存调度隔离清理。
    MDCache *cache;
    // 持有路径级请求，供完成后终止其下挂的子请求。
    MDRequestRef mdr;
    // 非空表示仍欠外层一次完成或取消通知。
    Context* finisher = nullptr;
    // 标明此次静默是否服务于隔离策略变更。
    bool quarantine = false;
    // 区分添加与解除隔离，决定子操作如何收回能力。
    unsigned qtine_op = 0;
    // 保存本次隔离的根编号，递归时与当前子项编号区分。
    inodeno_t qtine_root_ino;
  };
  // 发起路径静默并返回仍可跟踪的内部请求，启动延迟按毫秒计。
  MDRequestRef quiesce_path(filepath p, C_MDS_QuiescePath* c, Formatter *f = nullptr, std::chrono::milliseconds delay = 0ms);
  // 从静默锁的独占持有者取回对应的内部请求。
  MDRequestRef get_quiesce_inode_op(CInode* in) {
    // 仅在 inode 已静默时才要求锁上存在持有者。
    if (in->is_quiesced()) {
      // 读取已有持锁变更，无需再次申请独占锁。
      auto mut = in->quiescelock.get_xlock_by();
      // 静默标志与独占持有者必须一致。
      ceph_assert(mut); /* that would be weird */
      // 检查持有者是否确为请求对象，普通变更也使用同一基类。
      auto* mdr = dynamic_cast<MDRequestImpl*>(mut.get());
      ceph_assert(mdr); /* also would be weird */
      // 进一步限定为单个 inode 的静默请求，防止误关联路径操作。
      ceph_assert(mdr->internal_op == CEPH_MDS_OP_QUIESCE_INODE);
      // 在局部变更引用释放前取得请求自身的引用。
      return MDRequestRef(mdr);
    } else {
      // 未静默时返回空引用，调用者可据此决定是否派生新操作。
      return MDRequestRef();
    }
  }
  // 在已静默的父目录下为新出现的子项补建静默操作。
  void add_quiesce(CInode* parent, CInode* in);

  struct LockPathConfig {
    using Lifetime = std::chrono::milliseconds;
    filepath fpath;
    std::vector<std::string> locks;
    std::optional<Lifetime> lifetime;
    bool ap_dont_block = false;
    bool ap_freeze = false;
  };

  /**
   * Helper wrapper, provides both context object with finish function
   * and placeholder for formatter. Better alternative to passing formatter as another argument
   * to the MDSCache function
   */
  class C_MDS_DumpStrayDirCtx : public MDSInternalContext {
  public:
    void finish(int r) override {
      ceph_assert(on_finish);
      bufferlist bl;
      on_finish(r, "", bl);
    }

    Formatter* get_formatter() const {
      ceph_assert(dump_formatter);
      return dump_formatter;
    }

    void begin_dump() {
      if(!started) {
        started = true;
        get_formatter()->open_array_section("strays");
      }
    }

    void end_dump() {
      if(started) {
        get_formatter()->close_section();
      }
    }

    C_MDS_DumpStrayDirCtx(MDCache *c, Formatter* f, asok_finisher ext_on_finish) : 
      MDSInternalContext(c->mds),
      cache(c),
      dump_formatter(f),
      on_finish(ext_on_finish) {
    }

  private:
    MDCache *cache;
    Formatter* dump_formatter;
    asok_finisher on_finish;
    bool started = false;
  };

  MDRequestRef lock_path(LockPathConfig config, std::function<void(MDRequestRef const& mdr)> on_locked = {});

  // 重查日志段中的打开文件链表，移除无需继续保留的记录。
  void clean_open_file_lists();
  void dump_openfiles(Formatter *f);
  bool dump_inode(Formatter *f, uint64_t number);
  void dump_dir(Formatter *f, CDir *dir, bool dentry_dump=false);

  // 启动缓存重连，保存本阶段最终完成通知。
  void rejoin_start(MDSContext *rejoin_done_);
  // 收齐重连信息后推进缺失对象读取、能力恢复和确认。
  void rejoin_gather_finish();
  // 按本秩恢复角色向其他秩发送缓存重连信息。
  void rejoin_send_rejoins();
  // 延迟条件消失时尝试补发重连消息。
  void rejoin_send_rejoins_if_pending() {
    // 只有上次发送被推迟时才再次进入发送流程。
    if (rejoins_pending)
      // 重新检查恢复参与方和已发送集合，避免向同一秩重复通告。
      rejoin_send_rejoins();
  }
  // 按 inode 汇集需送往其他秩的客户端能力重连信息。
  void rejoin_export_caps(inodeno_t ino, client_t client, const cap_reconnect_t& icr,
			  int target=-1, bool drop_path=false) {
    // 同一 inode 的各客户端记录共享一个导出目标。
    auto& ex = cap_exports[ino];
    // 更新目标秩，负值可用于尚未指定目标的记录。
    ex.first = target;
    // 在表中保存副本，后面对路径的裁剪不修改输入。
    auto &_icr = ex.second[client] = icr;
    // 仅在调用者指定时丢弃路径提示，其他重连字段仍保留。
    if (drop_path)
      _icr.path.clear();
  }
  // 暂存要在本地恢复的能力，并区分同一客户端的不同来源。
  void rejoin_recovered_caps(inodeno_t ino, client_t client, const cap_reconnect_t& icr, 
			     mds_rank_t frommds=MDS_RANK_NONE, bool drop_path=false) {
    // 以编号、客户端和来源秩三级索引，保留多方重连信息。
    auto &_icr = cap_imports[ino][client][frommds] = icr;
    // 不再需要路径定位时只清空表内副本的路径。
    if (drop_path)
      _icr.path.clear();
  }
  // 登记恢复会话所需的客户端实例，重复键保留原记录。
  void rejoin_recovered_client(client_t client, const entity_inst_t& inst) {
    rejoin_client_map.emplace(client, inst);
  }
  // 有待导入记录只表示还需重连，不能证明 inode 已打开。
  bool rejoin_has_cap_reconnect(inodeno_t ino) const {
    return cap_imports.count(ino);
  }
  // 标记将由请求重放分配的编号，避免重连期间提前打开。
  void add_replay_ino_alloc(inodeno_t ino) {
    cap_imports_missing.insert(ino); // avoid opening ino during cache rejoin
  }
  // 重放路径按 inode 号挂起等待能力恢复的回调。
  void wait_replay_cap_reconnect(inodeno_t ino, MDSContext *c) {
    cap_reconnect_waiters[ino].push_back(c);
  }

  // 从客户端重连报告提取后续快照核对所需的状态。
  void add_reconnected_cap(client_t client, inodeno_t ino, const cap_reconnect_t& icr) {
    // 同一 inode 上不同客户端可能跟随不同的快照进度。
    reconnected_cap_info_t &info = reconnected_caps[ino][client];
    // 保存客户端报告的域根，随后与服务端当前域比较。
    info.realm_ino = inodeno_t(icr.capinfo.snaprealm);
    // 记录已跟随的快照位置，用于重建待刷新区间。
    info.snap_follows = icr.snap_follows;
  }
  // 合并多次恢复报告，保留此前已看到的脏位和快照刷新要求。
  void set_reconnected_dirty_caps(client_t client, inodeno_t ino, int dirty, bool snapflush) {
    // 更新已有重连记录时保留客户端之前报告的快照域和跟随位置。
    reconnected_cap_info_t &info = reconnected_caps[ino][client];
    // 按位累加，后一次报告不能抹去前一次的脏能力。
    info.dirty_caps |= dirty;
    // 只有肯定需要刷新才置位，传入假值不会取消旧要求。
    if (snapflush)
      info.snapflush = snapflush;
  }
  // 按域根和客户端保存已知域序号，重连时据此补发更新。
  void add_reconnected_snaprealm(client_t client, inodeno_t ino, snapid_t seq) {
    reconnected_snaprealms[ino][client] = seq;
  }

  // 打开失败时记入缺失集合，成功返回的权威秩决定本地保留或转出。
  void rejoin_open_ino_finish(inodeno_t ino, int ret);
  // 预取结束后核对导入表，远端权威的记录改交相应秩。
  void rejoin_prefetch_ino_finish(inodeno_t ino, int ret);
  // 会话打开完成后接收会话及其序列信息，继续恢复能力。
  void rejoin_open_sessions_finish(std::map<client_t,std::pair<Session*,uint64_t> >& session_map);
  // 尚需等待预取、打开 inode 或会话时返回真，调用方应暂停推进。
  bool process_imported_caps();
  // 根据重连报告选择锁状态并恢复客户端能力，避免与未刷新的写入冲突。
  void choose_lock_states_and_reconnect_caps();
  // 按客户端汇集快照域拆分消息，指明需转入新域的 inode。
  void prepare_realm_split(SnapRealm *realm, client_t client, inodeno_t ino,
			   std::map<client_t,ref_t<MClientSnap>>& splits);
  // 将子域并回父域的变化编入相关客户端的快照通知。
  void prepare_realm_merge(SnapRealm *realm, SnapRealm *parent_realm, std::map<client_t,ref_t<MClientSnap>>& splits);
  // 发送按客户端归并后的快照域消息。
  void send_snaps(std::map<client_t,ref_t<MClientSnap>>& splits);
  // 在本地权威 inode 上恢复指定来源的客户端能力。
  Capability* rejoin_import_cap(CInode *in, client_t client, const cap_reconnect_t& icr, mds_rank_t frommds);
  // 对比客户端域序号与当前进度，准备缺失的快照更新。
  void finish_snaprealm_reconnect(client_t client, SnapRealm *realm, snapid_t seq,
				  std::map<client_t,ref_t<MClientSnap>>& updates);
  // inode 重新出现时消费暂存的重连记录，返回当前会话对应的能力或空指针。
  Capability* try_reconnect_cap(CInode *in, Session *session);
  // 剩余能力无法重连时通知在线客户端原能力已失效，唤醒等待者后清空记录。
  void export_remaining_imported_caps();

  // 向客户端通知能力接管，携带对端原能力编号和序列供其衔接。
  void do_cap_import(Session *session, CInode *in, Capability *cap,
		     uint64_t p_cap_id, ceph_seq_t p_seq, ceph_seq_t p_mseq,
		     int peer, int p_flags);
  // 重连收尾时断言没有遗留的延迟导入记录，此处不会逐项发送能力。
  void do_delayed_cap_imports();
  // 按客户端跟随位置重建历史快照仍需刷新的区间。
  void rebuild_need_snapflush(CInode *head_in, SnapRealm *realm, client_t client,
			      snapid_t snap_follows);
  // 打开重连涉及的快照域祖先，补齐后才能正确解释快照上下文。
  void open_snaprealms();

  // 有未定义对象需要异步读取时返回真，汇合回调再推进重连。
  bool open_undef_inodes_dirfrags();
  // inode 内容补齐后撤销占位记录，并核对目录分片树是否改变。
  void opened_undef_inode(CInode *in);
  // 已取得真实分片内容，后续重连无需再为它发起读取。
  void opened_undef_dirfrag(CDir *dir) {
    rejoin_undef_dirfrags.erase(dir);
  }

  // 恢复后按当前锁状态重新评估并发放客户端能力。
  void reissue_all_caps();

  // 分别推进只需复查写入上限和必须恢复文件大小的两组对象。
  void start_files_to_recover();
  // 驱动恢复队列按可用并发额度开始工作。
  void do_file_recover();
  // 将待恢复文件送入队列，必要时先保留快照版本。
  void queue_file_recover(CInode *in);
  // 写时复制日志完成后应用投影、释放变更持锁并清理引用。
  void _queued_file_recover_cow(CInode *in, MutationRef& mut);

  // 根据变化的配置项和当前秩映射更新缓存运行参数。
  void handle_conf_change(const std::set<std::string>& changed, const MDSMap& mds_map);
  
  // debug
  void log_stat();

  // root inode
  // 返回已缓存的文件系统根，初始化完成前可能为空。
  CInode *get_root() { return root; }
  // 返回本秩内部目录的 inode，与文件系统根分开维护。
  CInode *get_myin() { return myin; }

  // 只返回普通队列的目录项数，内存字节数应查内存池。
  size_t get_cache_size() { return lru.lru_get_size(); }

  // trimming
  // 按压力或指定数量尝试回收，返回是否受限及本轮回收计数。
  std::pair<bool, uint64_t> trim(uint64_t count=0);

  // 递归回收非权威缓存，返回真表示该目录仍须保留。
  bool trim_non_auth_subtree(CDir *directory);
  // 备用秩淘汰重放日志段时解除该段的脏对象和链表依赖。
  void standby_trim_segment(LogSegmentRef const& ls);
  // 复查空的非权威边界，依赖解除后才可进一步回收。
  void try_trim_non_auth_subtree(CDir *dir);
  // 先排除两类恢复时仍需使用的目录分片。
  bool can_trim_non_auth_dirfrag(CDir *dir) {
    // 待决导入可能还要接管该分片，必须保留其边界。
    return my_ambiguous_imports.count((dir)->dirfrag()) == 0 &&
	   // 未完成的协作重命名可能回滚到旧目录，其分片也不能丢弃。
	   uncommitted_peer_rename_olddir.count(dir->inode) == 0;
  }

  /**
   * For all unreferenced inodes, dirs, dentries below an inode, compose
   * expiry messages.  This is used when giving up all replicas of entities
   * for an MDS peer in the 'stopping' state, such that the peer can
   * empty its cache and finish shutting down.
   *
   * We have to make sure we're only expiring un-referenced items to
   * avoid interfering with ongoing stray-movement (we can't distinguish
   * between the "moving my strays" and "waiting for my cache to empty"
   * phases within 'stopping')
   *
   * @return false if we completed cleanly, true if caller should stop
   *         expiring because we hit something with refs.
   */
  // 为无引用的后代收集副本过期通知，遇到引用返回真要求停止。
  bool expire_recursive(CInode *in, expiremap& expiremap);

  // 按到期时刻撤销已失效的客户端租约。
  void trim_client_leases();
  void check_memory_usage();

  void shutdown_start();
  void shutdown_check();
  // 分轮推进退出，仍有导出、日志或缓存依赖时留到下一轮。
  bool shutdown_pass();
  // 在维护互斥锁下设置停止标志并唤醒后台线程，返回真不保证缓存为空。
  bool shutdown();                    // clear cache (ie at shutodwn)
  // 非零秩分批把孤儿对象交给零号秩，达到在途限制时暂停。
  bool shutdown_export_strays();
  // 单个导出结束后尝试腾出额度继续扫描。
  void shutdown_export_stray_finish(inodeno_t ino) {
    // 仅当编号确实还在集合中才推进，重复完成通知不触发新一轮。
    if (shutdown_exporting_strays.erase(ino))
      // 利用释放出的额度补发后续导出。
      shutdown_export_strays();
  }

  // inode_map
  // 根据版本选择索引，精确检查缓存中是否存在该键。
  bool have_inode(vinodeno_t vino) {
    // 当前版本只按 inode 号索引，无需构造历史区间。
    if (vino.snapid == CEPH_NOSNAP)
      return inode_map.count(vino.ino) ? true : false;
    else
      // 历史版本要求完整键命中，不会搜索覆盖该快照的其他键。
      return snap_inode_map.count(vino) ? true : false;
  }
  // 省略快照号时按当前版本检查。
  bool have_inode(inodeno_t ino, snapid_t snap=CEPH_NOSNAP) {
    return have_inode(vinodeno_t(ino, snap));
  }
  // 返回精确匹配的缓存对象，不启动读取或额外固定对象。
  CInode* get_inode(vinodeno_t vino) {
    // 当前版本与历史版本分表保存，同一编号可在两表同时存在。
    if (vino.snapid == CEPH_NOSNAP) {
      auto p = inode_map.find(vino.ino);
      // 仅在当前版本表命中时返回该对象。
      if (p != inode_map.end())
	return p->second;
    } else {
      // 用编号和历史版本末端组成的键查找。
      auto p = snap_inode_map.find(vino);
      // 精确查询未命中时不回退到当前版本。
      if (p != snap_inode_map.end())
	return p->second;
    }
    // 空指针只表示缓存未命中，不能据此回复文件不存在。
    return NULL;
  }
  // 将分开的编号和快照号组合后复用精确查找。
  CInode* get_inode(inodeno_t ino, snapid_t s=CEPH_NOSNAP) {
    return get_inode(vinodeno_t(ino, s));
  }
  // 查找可见区间覆盖指定快照的历史 inode。
  CInode* lookup_snap_inode(vinodeno_t vino) {
    // 先取区间末端不早于目标快照的首个候选键。
    auto p = snap_inode_map.lower_bound(vino);
    // 还须同一编号且区间起点不晚于目标，防止越到下一对象或落入空档。
    if (p != snap_inode_map.end() &&
	p->second->ino() == vino.ino && p->second->first <= vino.snapid)
      return p->second;
    // 没有覆盖区间时返回空，不把邻近版本当成命中。
    return NULL;
  }

  // 按明确的目录编号和分片标识查本地缓存。
  CDir* get_dirfrag(dirfrag_t df) {
    // 分片挂在目录当前版本上，先定位其 inode。
    CInode *in = get_inode(df.ino);
    // 目录本身未缓存时无需继续找分片。
    if (!in)
      return NULL;
    // 只取已打开的目标分片，缺失时仍可返回空。
    return in->get_dirfrag(df.frag);
  }
  // 调用方只知道名字时，按当前分片树选择所在分片。
  CDir* get_dirfrag(inodeno_t ino, std::string_view dn) {
    CInode *in = get_inode(ino);
    // 没有目录 inode 就无法确定该名字的分片归属。
    if (!in)
      return NULL;
    // 依目录的散列和分片树映射名字，不能固定取零号分片。
    frag_t fg = in->pick_dirfrag(dn);
    // 返回映射到的缓存分片，未打开时不触发发现。
    return in->get_dirfrag(fg);
  }
  // 需要特定分片形状时先尝试调整目录分片树。
  CDir* get_force_dirfrag(dirfrag_t df, bool replay) {
    CInode *diri = get_inode(df.ino);
    // 缺少目录对象时无法强制划分，直接报告未命中。
    if (!diri)
      return NULL;
    // 传递重放标志，让分片调整遵循相应的恢复语义。
    CDir *dir = force_dir_fragment(diri, df.frag, replay);
    // 调整未直接返回对象时再按原分片号查一次缓存。
    if (!dir)
      dir = diri->get_dirfrag(df.frag);
    return dir;
  }

  // 按消息中的对象描述定位 inode、目录分片或目录项。
  MDSCacheObject *get_object(const MDSCacheObjectInfo &info);

  // 根据版本将 inode 登记到相应缓存索引。
  void add_inode(CInode *in);

  // 撤销缓存索引及关联状态，调用方须先处理仍在使用的引用。
  void remove_inode(CInode *in);

  // 访问目录项时按原队列和权威状态调整淘汰顺序。
  void touch_dentry(CDentry *dn) {
    // 已列为优先回收的对象不会因一次访问回到普通队列。
    if (dn->state_test(CDentry::STATE_BOTTOMLRU)) {
      // 仅在优先回收队列内调整位置。
      bottom_lru.lru_midtouch(dn);
    } else {
      // 普通队列中优先保留本地权威项。
      if (dn->is_auth())
	lru.lru_touch(dn);
      else
	// 非权威副本只提升到中间位置，避免占满热端。
	lru.lru_midtouch(dn);
    }
  }
  // 将普通目录项移向淘汰端，供后续回收优先选择。
  void touch_dentry_bottom(CDentry *dn) {
    // 已经处在独立的优先回收队列时无需再移动。
    if (dn->state_test(CDentry::STATE_BOTTOMLRU))
      return;
    // 此处调整普通队列内的位置，不改变所属队列。
    lru.lru_bottouch(dn);
  }

  // truncate
  // 将截断登记到日志段并固定 inode，仍有缓冲写和快照刷新时先协调能力。
  void truncate_inode(CInode *in, LogSegmentRef const& ls);
  // 根据快照上下文下发截断，若携带加密尾块数据则先回写该块。
  void _truncate_inode(CInode *in, LogSegmentRef const& ls);
  // 数据操作返回后投影剩余截断次数并提交完成日志，此时仍保留固定引用。
  void truncate_inode_finish(CInode *in, LogSegmentRef const& ls);
  // 尾块写回后把块长按字节计入截断覆盖范围，再异步截断。
  void truncate_inode_write_finish(CInode *in, LogSegmentRef const& ls,
                                   uint32_t block_size);
  // 完成日志回调应用投影、释放锁和两类固定引用，再唤醒等待截断的请求。
  void truncate_inode_logged(CInode *in, MutationRef& mut);

  // 重放遇到未配对的截断开始记录时保留 inode 和所属日志段。
  void add_recovered_truncate(CInode *in, LogSegmentRef const& ls);
  // 重放遇到对应完成记录时撤销待恢复登记。
  void remove_recovered_truncate(CInode *in, LogSegmentRef const& ls);
  // 恢复阶段重新启动日志中尚未完成的截断。
  void start_recovered_truncates();

  // purge unsafe inodes
  // 逐日志段查找尚待清理的不安全编号区间。
  void start_purge_inodes();
  // 汇合各编号首对象的清除回调后投影编号释放并写入清除日志。
  void purge_inodes(const interval_set<inodeno_t>& i, LogSegmentRef const& ls);

  // 接口以目录分片为起点查询其权威容器。
  CDir *get_auth_container(CDir *in);
  // 接口按目录分片查询对应的导出容器。
  CDir *get_export_container(CDir *dir);
  // 通过输出集合接收目录下嵌套的导出边界。
  void find_nested_exports(CDir *dir, std::set<CDir*>& s);
  // 额外指定导入根，限定嵌套导出的查找范围。
  void find_nested_exports_under(CDir *import, CDir *dir, std::set<CDir*>& s);

  // 按当前文件系统映射初始化普通文件与日志的默认布局。
  void init_layouts();
  // 初始化指定编号和模式的系统 inode，此时还没有父目录项。
  void create_unlinked_system_inode(CInode *in, inodeno_t ino,
                                    int mode) const;
  // 为系统对象创建并登记缓存 inode，后续可再读取持久内容。
  CInode *create_system_inode(inodeno_t ino, int mode);
  // 以保留编号和目录属性建立文件系统根。
  CInode *create_root_inode();

  // 首次建库时创建根层次，将异步持久化任务挂到汇合回调。
  void create_empty_hierarchy(MDSGather *gather);
  // 为本秩建立内部目录和孤儿目录，汇合各对象的创建结果。
  void create_mydir_hierarchy(MDSGather *gather);

  // 查询启动所需的目录层次是否已就绪。
  bool is_open() { return open; }
  // 尚未打开时登记回调，由启动路径完成后统一唤醒。
  void wait_for_open(MDSContext *c) {
    // 回调由内部目录填充结束并设置就绪标志后排队，调用方应先检查是否已打开。
    waiting_for_open.push_back(c);
  }

  // 按根的权威归属读取或发现根 inode，结果交给调用方。
  void open_root_inode(MDSContext *c);
  // 逐步打开根分片和本秩内部目录，缺失的步骤完成后重新进入。
  void open_root();
  // 先为本秩内部目录建占位对象，再异步读取实际属性。
  void open_mydir_inode(MDSContext *c);
  // 内部目录 inode 读取失败直接传错，成功才设置分片权威并继续读取。
  void open_mydir_frag(MDSContext *c);
  // 检查本秩内部目录，按需补建缺失的系统条目。
  void populate_mydir();

  // 建立系统文件的投影链接并提交日志，完成通知留给日志回调。
  void _create_system_file(CDir *dir, std::string_view name, CInode *in, MDSContext *fin);
  // 日志完成后落实链接和脏版本，应用变更并释放锁后通知调用者。
  void _create_system_file_finish(MutationRef& mut, CDentry *dn,
                                  version_t dpv, MDSContext *fin);

  // 从内部目录编号提取所属秩，向它发现基础 inode。
  void open_foreign_mdsdir(inodeno_t ino, MDSContext *c);
  // 用待安置对象生成的名字在当前孤儿目录中选择分片。
  CDir *get_stray_dir(CInode *in);

  // 可选输出分别记录目录项轨迹、遍历到的 inode 和所在分片，等待或出错时不能把中间结果当作目标。
  /**
   * Find the given dentry (and whether it exists or not), its ancestors,
   * and get them all into memory and usable on this MDS. This function
   * makes a best-effort attempt to load everything; if it needs to
   * go away and do something then it will put the request on a waitlist.
   * It prefers the mdr, then the req, then the fin. (At least one of these
   * must be non-null.)
   *
   * At least one of the params mdr, req, and fin must be non-null.
   *
   * @param mdr The MDRequest associated with the path. Can be null.
   * @param cf A MDSContextFactory for waiter building.
   * @param path The path to traverse to.
   *
   * @param flags Specifies different lookup behaviors.
   * By default, path_traverse() forwards the request to the auth MDS if that
   * is appropriate (ie, if it doesn't know the contents of a directory).
   * MDS_TRAVERSE_DISCOVER: Instead of forwarding request, path_traverse()
   * attempts to look up the path from a different MDS (and bring them into
   * its cache as replicas).
   * MDS_TRAVERSE_PATH_LOCKED: path_traverse() will procceed when xlocked
   * dentry is encountered.
   * MDS_TRAVERSE_WANT_DENTRY: Caller wants tail dentry. Add a null dentry if
   * tail dentry does not exist. return 0 even tail dentry is null.
   * MDS_TRAVERSE_WANT_INODE: Caller only wants target inode if it exists, or
   * wants tail dentry if target inode does not exist and MDS_TRAVERSE_WANT_DENTRY
   * is also set.
   * MDS_TRAVERSE_WANT_AUTH: Always forward request to auth MDS of target inode
   * or auth MDS of tail dentry (MDS_TRAVERSE_WANT_DENTRY is set).
   * MDS_TRAVERSE_XLOCK_DENTRY: Caller wants to xlock tail dentry if MDS_TRAVERSE_WANT_INODE
   * is not set or (MDS_TRAVERSE_WANT_INODE is set but target inode does not exist)
   *
   * @param pdnvec Data return parameter -- on success, contains a
   * vector of dentries. On failure, is either empty or contains the
   * full trace of traversable dentries.
   * @param pin Data return parameter -- if successful, points to the inode
   * associated with filepath. If unsuccessful, is null.
   *
   * @returns 0 on success, 1 on "not done yet", 2 on "forwarding", -errno otherwise.
   * If it returns 1, the requester associated with this call has been placed
   * on the appropriate waitlist, and it should unwind itself and back out.
   * If it returns 2 the request has been forwarded, and again the requester
   * should unwind itself and back out.
   */
  // 逐级解析目录项并取锁，零表示成功，一等待重试，二表示已转发，负值由调用方判错。
  int path_traverse(const MDRequestRef& mdr, MDSContextFactory& cf,
		    const filepath& path, int flags,
		    std::vector<CDentry*> *pdnvec, CInode **pin=nullptr, CDir **pdir = nullptr);

  // 归属有歧义时挂起，明确属于外秩时转发，只有本地权威才返回零。
  int maybe_request_forward_to_auth(const MDRequestRef& mdr, MDSContextFactory& cf,
				    MDSCacheObject *p);

  // 只沿当前缓存链接遍历，缺少任一分片、名字或目标时返回空。
  CInode *cache_traverse(const filepath& path);

  // 向权威端发现近似分片，完成后由调用者复查当前分片树。
  void open_remote_dirfrag(CInode *diri, frag_t fg, MDSContext *fin);
  // 按需选投影链接，远程目标未缓存时安排打开和请求重试并返回空。
  CInode *get_dentry_inode(CDentry *dn, const MDRequestRef& mdr, bool projected=false);

  // 此声明约定用编号到路径的映射描述目标，另以集合承接缺失编号。
  bool parallel_fetch(std::map<inodeno_t,filepath>& pathmap, std::set<inodeno_t>& missing);
  // 此声明为单路径遍历提供共享的待读分片集合和汇合器。
  bool parallel_fetch_traverse_dir(inodeno_t ino, filepath& path, 
				   std::set<CDir*>& fetch_queue, std::set<inodeno_t>& missing,
				   C_GatherBuilder &gather_bld);

  // 按链接种类选择回溯池，固定目录项直到远程 inode 打开回调返回。
  void open_remote_dentry(CDentry *dn, bool projected, MDSContext *fin,
			  bool want_xlocked=false);
  // 失败时复查投影链接，仍指向原编号才标坏并报告损伤，已改变则允许重试。
  void _open_remote_dentry_finish(CDentry *dn, inodeno_t ino, MDSContext *fin,
				  bool want_xlocked, int r);

  // 从 inode 沿父链回溯到基础对象，按路径顺序构造目录项轨迹。
  void make_trace(std::vector<CDentry*>& trace, CInode *in);

  // 同号打开共享查找，祖先提示可被移走，完成值为非负权威秩或负错误码。
  void open_ino(inodeno_t ino, int64_t pool, MDSContext *fin,
		bool want_replica=true, bool want_xlocked=false,
		std::vector<inode_backpointer_t> *ancestors_hint=nullptr,
		mds_rank_t auth_hint=MDS_RANK_NONE);
  // 开启批量模式，把按名字读取的请求暂存在各分片下。
  void open_ino_batch_start();
  // 各分片合并读取所需键，回调把对应等待者排到队首重试。
  void open_ino_batch_submit();
  // 对端状态变化后重选查询对象，避免打开流程停在失效秩上。
  void kick_open_ino_peers(mds_rank_t who);

  // 起点过期时逐秩查路径，查尽仍过期时 Server 可再按号打开，正在清除的对象除外。
  void find_ino_peers(inodeno_t ino, MDSContext *c,
		      mds_rank_t hint=MDS_RANK_NONE, bool path_locked=false);
  // 优先使用提示秩，再选未查过的可用秩，候选尚未恢复时保留等待。
  void _do_find_ino_peer(find_ino_peer_info_t& fip);
  // 若本地持有目标就返回路径，权威对象尚未挂接时推动日志刷新。
  void handle_find_ino(const cref_t<MMDSFindIno> &m);
  // 先复查本地是否已命中，再按返回路径发现，异步等待时保留原查询。
  void handle_find_ino_reply(const cref_t<MMDSFindInoReply> &m);
  // 清除失效的当前查询目标，重新推动待查记录。
  void kick_find_ino_peers(mds_rank_t who);

  // 返回缓存共享的全局快照域。
  SnapRealm *get_global_snaprealm() const { return global_snaprealm; }
  // 建立全局快照域，供没有局部边界的快照上下文使用。
  void create_global_snaprealm();
  // 使受影响域的缓存失效并更新状态，可选择是否通知客户端。
  void do_realm_invalidate_and_update_notify(CInode *in, int snapop, bool notify_clients=true);
  // 将快照操作及其事务版本传播给相关秩。
  void send_snap_update(CInode *in, version_t stid, int snap_op);
  // 收到远端快照变动后更新本地快照域视图。
  void handle_snap_update(const cref_t<MMDSSnapUpdate> &m);
  // 把全局域的快照变化通知受影响的客户端。
  void notify_global_snaprealm_update(int snap_op);

  // -- stray --
  // 从指定池异步读取对象的父链属性，结果写入调用方保留的缓冲区。
  void fetch_backtrace(inodeno_t ino, int64_t pool, bufferlist& bl, Context *fin);
  // 从孤儿管理器读取当前存量，区别于累计清除次数。
  uint64_t get_num_strays() const { return stray_manager.get_num_strays(); }

  // == messages ==
  // 按消息类型分派缓存发现、副本变更及恢复协议。
  void dispatch(const cref_t<Message> &m);

  // 为目标秩登记目录分片副本，并编码其副本状态。
  void encode_replica_dir(CDir *dir, mds_rank_t to, bufferlist& bl);
  // 按目标秩编码名字及目录项副本的版本信息。
  void encode_replica_dentry(CDentry *dn, mds_rank_t to, bufferlist& bl);
  // 按接收方支持的特性编码 inode 副本，保持双方格式兼容。
  void encode_replica_inode(CInode *in, mds_rank_t to, bufferlist& bl,
		       uint64_t features);
  
  // 在已知目录 inode 下恢复分片副本，收集可唤醒的分片等待者。
  void decode_replica_dir(CDir *&dir, bufferlist::const_iterator& p, CInode *diri, mds_rank_t from, std::vector<MDSContext*>& finished);
  // 在所属分片下恢复目录项并提取等待该名字的回调。
  void decode_replica_dentry(CDentry *&dn, bufferlist::const_iterator& p, CDir *dir, std::vector<MDSContext*>& finished);
  // 恢复 inode 副本及其链接，把就绪回调交给外层统一调度。
  void decode_replica_inode(CInode *&in, bufferlist::const_iterator& p, CDentry *dn, std::vector<MDSContext*>& finished);

  // 为接收秩打包孤儿链接及定位该链接所需的副本信息。
  void encode_replica_stray(CDentry *straydn, mds_rank_t who, bufferlist& bl);
  // 从来源秩的消息还原孤儿目录项和目标 inode。
  void decode_replica_stray(CDentry *&straydn, CInode **in, const bufferlist &bl, mds_rank_t from);

  // -- namespace --
  // 编码远程硬链接的目标编号和类型，无需复制整份 inode。
  void encode_remote_dentry_link(CDentry::linkage_t *dnl, bufferlist& bl);
  // 在指定目录项上恢复远程链接，目标已缓存时可直接关联。
  void decode_remote_dentry_link(CDir *dir, CDentry *dn, bufferlist::const_iterator& p);
  // 将新链接传播给持有该目录项副本的秩。
  void send_dentry_link(CDentry *dn, const MDRequestRef& mdr);
  // 撤销旧链接时可一并传送新的孤儿位置，供副本更新主链接。
  void send_dentry_unlink(CDentry *dn, CDentry *straydn, const MDRequestRef& mdr);

  // 给已有的分片事务追加完成回调，按基准分片而非新分片查找。
  void wait_for_uncommitted_fragment(dirfrag_t dirfrag, MDSContext *c) {
    // 提交后若仍需清除旧对象，等待者要留到最终结束记录解除依赖。
    uncommitted_fragments.at(dirfrag).waiters.push_back(c);
  }
  // 仍有未清理记录时返回真，其中可能包括已提交但旧对象未删的事务。
  bool is_any_uncommitted_fragment() const {
    return !uncommitted_fragments.empty();
  }
  // 为当前每笔未完成分片登记子回调，全部结束后统一通知。
  void wait_for_uncommitted_fragments(MDSContext* finisher);
  // 重放后按提交状态决定恢复旧布局还是继续清除旧分片。
  void rollback_uncommitted_fragments();

  // 以增加的散列位数指定拆分幅度，操作通过内部请求推进。
  void split_dir(CDir *dir, int byn);
  // 将指定分片范围下的叶子合并到目标分片。
  void merge_dir(CInode *diri, frag_t fg);

  // 检查冻结期间权威固定计数是否长期无进展并存在阻塞风险。
  void find_stale_fragment_freeze();
  // 在覆盖该分片的操作上累计远程权威固定等待者。
  void fragment_freeze_inc_num_waiters(CDir *dir);
  // 查询包含此分片的操作是否已完成全部源目录冻结。
  bool fragment_are_all_frozen(CDir *dir);
  // 按在途操作记录计数，一次合并可涉及多个源分片。
  int get_num_fragmenting_dirs() { return fragments.size(); }

  // -- updates --
  //int send_inode_updates(CInode *in);
  //void handle_inode_update(MInodeUpdate *m);

  // 默认通知已有副本，广播模式改选尚无副本的活跃秩并跳过自己。
  int send_dir_updates(CDir *in, bool bcast=false);
  // 应用目录复制策略，必要时按消息中的路径补找目录。
  void handle_dir_update(const cref_t<MDirUpdate> &m);

  // -- cache expiration --
  // 根据副本序号核销过期对象，迁移中无法裁决的通知暂存。
  void handle_cache_expire(const cref_t<MCacheExpire> &m);
  // 本地仍负责该范围时重新处理迁移期间积压的过期通知。
  void process_delayed_expire(CDir *dir);
  // 已无需本地处理时丢弃该子树暂存的通知。
  void discard_delayed_expire(CDir *dir);

  // -- mdsmap --
  // 根据秩数重算临时分片位数，将目标范围已有效的延迟导出重新排队。
  void handle_mdsmap(const MDSMap &mdsmap, const MDSMap &oldmap);

  int dump_cache() { return dump_cache({}, nullptr, 0); }
  int dump_cache(std::string_view filename, double timeout);
  int dump_cache(Formatter *f, double timeout);
  void dump_tree(CInode *in, const int cur_depth, const int max_depth, Formatter *f);

  void cache_status(Formatter *f);
  void stray_status(C_MDS_DumpStrayDirCtx *ctx);

  void dump_resolve_status(Formatter *f) const;
  void dump_rejoin_status(Formatter *f) const;

  // == crap fns ==
  void show_cache();
  void show_subtrees(int dbl=10, bool force_print=false);

  CInode *hack_pick_random_inode() {
    ceph_assert(!inode_map.empty());
    int n = rand() % inode_map.size();
    auto p = inode_map.begin();
    while (n--) ++p;
    return p->second;
  }

  // 只读时直接返回只读错误，否则从指定路径定位权威 inode 并异步刷写。
  void flush_dentry(std::string_view path, Context *fin);
  /**
   * Create and start an OP_ENQUEUE_SCRUB
   */
  // 将路径检查作为内部请求排队，入队结束不表示递归检查完成。
  void enqueue_scrub(std::string_view path, std::string_view tag,
                     bool force, bool recursive, bool repair,
                     bool scrub_mdsdir, Formatter *f, Context *fin);
  // 针对目录 inode 发起统计修复，后续由内部请求协调锁。
  void repair_inode_stats(CInode *diri);
  // 为单个目录分片发起统计修复。
  void repair_dirfrag_stats(CDir *dir);
  // 读取目录各分片统计前取得所需读锁，就绪后回调调用方。
  void rdlock_dirfrags_stats(CInode *diri, MDSInternalContext *fin);

  // 通过内部请求把内联数据移至文件对象，协调对象写入与元数据更新。
  void uninline_data_work(MDRequestRef mdr);

  // 在权威端核对隔离目标与现有策略，登记进行中的操作。
  void quarantine_dir_auth(const MDRequestRef& mdr);
  // 登记根对象和后续子树遍历的工作量后封闭计数，跟踪器继续等待完成。
  void quarantine_work(const MDRequestRef& mdr);
  // 为单个 inode 协调能力回收，根对象还需记录隔离策略变更。
  void quarantine_inode(MDRequestRef const& mdr);
  // 将根操作交给完成队列，重新取得秩锁后才分派内部请求。
  void start_quarantine_inode_work(CInode *qtine_root_in, unsigned qtine_op, QtineMgrRef qtine_mgr);
  // 跳过根下的特殊元数据项，跟踪器可用且已安排异步工作时返回真。
  bool start_revoke_caps_for_inode(CInode *in, inodeno_t qtine_root_ino, unsigned qtine_op);
  // 静默回调结束后安排清理，解除递归请求持有的资源。
  void schedule_quarantine_cleanup(const MDRequestRef& mdr);
  // 仅清除与当前操作匹配的进行中标志，并唤醒等待隔离结束的请求。
  void abort_quarantine_op(inodeno_t qtine_root_ino, unsigned qtine_op);
  // 从根启动遍历以收回受策略影响的能力，可指定最终通知。
  void start_quarantine_cap_revocation(CInode *root, unsigned qtine_op,
                                       Context *on_finish = nullptr);
  // 比较策略前后状态，按添加或解除隔离选择能力处理方向。
  void handle_quarantine_policy_update(CInode *root, bool was_quarantined,
                                       bool is_quarantined);

  // my leader
  // 所属秩提供请求分派、锁管理、日志和消息发送入口。
  MDSRank *mds;

  // -- my cache --
  // 普通目录项按访问热度排队，回收时从冷端选择候选。
  LRU lru;   // dentry lru for expiring items from cache
  // 优先清理的目录项单独排队，避免被普通访问重新提升到热端。
  LRU bottom_lru; // dentries that should be trimmed ASAP

  // 目录和 inode 的热度计数共用这套半衰期参数。
  DecayRate decayrate;

  int num_shadow_inodes = 0;

  // 按持有客户端能力的 inode 计数，同一对象有多个客户端仍只计一次。
  int num_inodes_with_caps = 0;

  // 限制目录分片单批提交的写入字节数，供拆分大批更新使用。
  unsigned max_dir_commit_size;

  // 普通文件的默认条带和池配置，也用于未指定池的回溯查找。
  file_layout_t default_file_layout;
  // 单独保存元数据日志的对象布局。
  file_layout_t default_log_layout;

  // -- client leases --
  // 租约时长和到期队列使用相同的三个池下标。
  static constexpr std::size_t client_lease_pools = 3;
  // 各池时长以秒计，Locker 发给客户端时转换为毫秒。
  std::array<float, client_lease_pools> client_lease_durations{5.0, 30.0, 300.0};

  // -- client caps --
  // 分配能力编号的高水位，客户端重连报告可将它向上推进。
  uint64_t last_cap_id = 0;

  // 统计正在进行的后台目录分片读取，完成后归还并发额度。
  uint64_t num_backend_fetching = 0;  // count of in-flight background dirfrag fetches

  // 事务号映射到重发参数，删除记录时一并解除起点固定。
  std::map<ceph_tid_t, discover_info_t> discovers;
  // 新发现递增此序号，重发复用表中的旧号。
  ceph_tid_t discover_last_tid = 0;

  // waiters
  // 基础 inode 尚不存在，按来源秩和编号集中保存等待回调。
  std::map<int, std::map<inodeno_t, std::vector<MDSContext*> > > waiting_for_base_ino;

  // 按 inode 和客户端汇总快照进度及脏能力，用于重建刷新责任。
  std::map<inodeno_t,std::map<client_t, reconnected_cap_info_t> > reconnected_caps;   // inode -> client -> snap_follows,realmino
  // 按快照域根和客户端保存重连时报告的域序号。
  std::map<inodeno_t,std::map<client_t, snapid_t> > reconnected_snaprealms;  // realmino -> client -> realmseq

  //  realm inodes
  // 记录仍需打开快照祖先的域根，延后完成快照重连。
  std::set<CInode*> rejoin_pending_snaprealms;
  // cap imports.  delayed snap parent opens.
  // 按客户端预留推迟导入的 inode 集合，当前重连收尾要求它为空。
  std::map<client_t,std::set<CInode*> > delayed_imported_caps;

  // subsystems
  // 缓存拥有迁移器，由它推进子树导入和导出。
  std::unique_ptr<Migrator> migrator;

  // 预留日志停止追加的状态位，不能据此判断退出流程已完成。
  bool did_shutdown_log_cap = false;

  // 按事务号跟踪逐秩询问路径的进度和最终回调。
  std::map<ceph_tid_t, find_ino_peer_info_t> find_ino_peer;
  // 路径询问独立分配序号，与发现协议的序号分开。
  ceph_tid_t find_ino_peer_last_tid = 0;

  // delayed cache expire
  // 先按迁移子树根再按来源秩保留延迟的过期通知。
  std::map<CDir*, expiremap> delayed_expire; // subtree root -> expire msg

  /* Because exports may fail, this set lets us keep track of inodes that need exporting. */
  // 仍需执行导出固定策略的 inode 留在集合中，以便失败后再试。
  std::set<CInode *> export_pin_queue;
  // 目标秩超出当前范围时暂存，映射变化后重新判断。
  std::set<CInode *> export_pin_delayed_queue;
  // 保存临时固定的对象，秩数改变时需要重新计算目标。
  std::set<CInode *> export_ephemeral_pins;

  // 维护打开文件的持久索引，重连时可预取对应 inode。
  OpenFileTable open_file_table;

  // 限制随机临时固定目录时允许的最大概率。
  double export_ephemeral_random_max = 0.0;

  // 每个异步对象快照查询独占一个结果槽，汇合后按对象换算文件区间。
  struct SnapSetContext { /* not to be confused with SnapContext */
    // 同时承接列举快照的结果码和底层读取失败。
    int r;
    // 文件内对象序号，用于将对象偏移换算成文件偏移。
    uint64_t objectid;
    // 保存该对象的克隆列表和快照序列，供比较两个版本。
    librados::snap_set_t snaps;
  };

  // 固定比较所需的 inode 版本和布局视图，跨异步读取使用。
  struct FileBlockDiffSnapshot;

  // 先解析两端快照视图，版本相同可直接完成，视图过期时可返回过期错误。
  void file_blockdiff(CInode *in1, snapid_t snapid1,
                      CInode *in2, snapid_t snapid2,
                      BlockDiff *block_diff, uint64_t max_objects,
                      MDSContext *ctx);
  // 从扫描游标分批比较对象，布局不同则把目标文件全段视为变化。
  void file_blockdiff(const FileBlockDiffSnapshot *in1,
                      const FileBlockDiffSnapshot *in2,
                      BlockDiff *block_diff, uint64_t max_objects,
                      MDSContext *ctx);
  // 汇总克隆重叠信息并更新差异区间，遇到非对象缺失的读取错误停止。
  void aggregate_snap_sets(const std::vector<std::unique_ptr<SnapSetContext>> &snap_set_ctx,
                           const FileBlockDiffSnapshot *in1,
                           const FileBlockDiffSnapshot *in2,
                           BlockDiff *block_diff, Context *on_finish);

 protected:
  // track leader requests whose peers haven't acknowledged commit
  // 主协调记录同时跟踪本地更新、远端确认和最终提交日志。
  struct uleader {
    // 创建时提交和恢复标志均未置位，由登记路径补齐日志段。
    uleader() {}
    // 尚未确认提交的秩，集合清空后还要检查恢复状态。
    std::set<mds_rank_t> peers;
    // 持有原始更新所属段，最终提交完成后解除段内登记。
    LogSegmentRef ls = nullptr;
    // 最终提交日志写好后排队唤醒这些依赖者。
    std::vector<MDSContext*> waiters;
    // 仅标明原始更新已安全写入本地日志。
    bool safe = false;
    // 标明最终提交日志已经发起，恢复扫描不能重复提交。
    bool committing = false;
    // 恢复期间即使收齐确认也先等待统一裁决。
    bool recovering = false;
  };

  // 协作方保存可用于提交或撤销的更新及其日志依赖。
  struct upeer {
    // 空记录尚未关联主秩，登记时必须填入。
    upeer() {}
    // 只有对应主秩才能匹配这笔待决更新。
    mds_rank_t leader;
    // 协作更新结束前保留其所在日志段。
    LogSegmentRef ls = nullptr;
    // 重放时可携带旧目录和解除链接对象等恢复资料，正常路径允许为空。
    MDPeerUpdate *su = nullptr;
    // 提交或撤销解除依赖时统一唤醒。
    std::vector<MDSContext*> waiters;
  };

  // 合并同号打开请求，保存询问对端、读取回溯和沿祖先发现的进度。
  struct open_ino_info_t {
    // 默认允许查对端和读取回溯，已有提示时由发起方调整。
    open_ino_info_t() {}
    // 从直接父级向上排列目录编号和名字，可由调用方或回溯属性提供。
    std::vector<inode_backpointer_t> ancestors;
    // 记录本轮已查的秩，切换查找依据时可以清空重试。
    std::set<mds_rank_t> checked;
    // 表示当前等待的秩，本秩也用于标记正在本地读取或打开父级。
    mds_rank_t checking = MDS_RANK_NONE;
    // 提示可能的权威秩，优先于无方向的逐秩查询。
    mds_rank_t auth_hint = MDS_RANK_NONE;
    // 标明下一轮是否还需要尝试向对端查询。
    bool check_peers = true;
    // 控制是否仍可从对象池读取父链，已有祖先提示时先跳过。
    bool fetch_backtrace = true;
    // 允许沿祖先线索主动发现非本地目录及其名字。
    bool discover = false;
    // 合并请求中只要有一方需要副本，就不能只返回权威位置。
    bool want_replica = false;
    // 发现直接父级下的末项时考虑调用方已持有的独占锁。
    bool want_xlocked = false;
    // 发给对端的打开事务号，由首次创建该记录时分配。
    version_t tid = 0;
    // 保存读取回溯的池编号，未指定时由入口选择默认文件池。
    int64_t pool = -1;
    // 保留较具体的失败原因，避免最终只报告路径缺失。
    int last_err = 0;
    // 所有合并查找的回调共享终态，完成前先从记录移出。
    std::vector<MDSContext*> waiters;
  };

  // 为新建的按号打开操作分配独立序号。
  ceph_tid_t open_ino_last_tid = 0;
  // 每个目标编号仅保留一份查找状态，重入者追加等待者。
  std::map<inodeno_t,open_ino_info_t> opening_inodes;

  // 置位期间先收集目录键，由批次提交统一发起读取。
  bool open_ino_batch = false;
  // 按分片并列收集名字和等待回调，读取返回后将回调放到队首。
  std::map<CDir*, std::pair<std::vector<std::string>, std::vector<MDSContext*>> > open_ino_batched_fetch;

  // 目录读取和父级打开回调可重新进入尚未完成的按号查找。
  friend struct C_MDC_OpenInoTraverseDir;
  friend struct C_MDC_OpenInoParentOpened;
  // 孤儿扫描在解冻或读取后从保存的分片继续。
  friend struct C_MDC_RetryScanStray;

  // 对象读取回调把回溯内容和错误交回缓存。
  friend class C_IO_MDC_OpenInoBacktraceFetched;
  friend class C_MDC_Join;
  // 内部请求的日志回调先应用投影，再由 Server 传递操作结果。
  friend class C_MDC_RespondInternalRequest;

  // 重放协作更新和最终提交事件时需要修复缓存的待决事务表。
  friend class EPeerUpdate;
  friend class ECommitted;

  // 仅置本地只读标志，完整的只读切换由外层入口协调。
  void set_readonly() { readonly = true; }

  // 接收其他秩的待决事务或子树声明，前置裁决未结束时可暂存消息。
  void handle_resolve(const cref_t<MMDSResolve> &m);
  // 只处理仍在等待且处于恢复阶段的来源，按回复提交或撤销协作更新。
  void handle_resolve_ack(const cref_t<MMDSResolveAck> &m);
  // 前置依赖解除后重新处理暂存的归属协商消息。
  void process_delayed_resolve();
  // 对端再次故障时丢弃它上一轮的声明，等待新一轮协商。
  void discard_delayed_resolve(mds_rank_t who);
  // 收齐声明后裁决本地导入并补记提交，恢复秩还要清理断链对象和重算权威。
  void maybe_resolve_finish();
  // 结合各秩已经声明的归属，决定本地未完成导入应保留还是取消。
  void disambiguate_my_imports();
  // 对照其他秩报告的待决导入，补齐尚未确定的子树归属。
  void disambiguate_other_imports();
  // 清理失去父链接的非基础 inode，基础对象本就可能没有父项。
  void trim_unlinked_inodes();

  // 先向各主秩询问未决协作更新的提交结果。
  void send_peer_resolves();
  // 等协作依赖允许后通告子树边界、待决导入和快照事务信息。
  void send_subtree_resolves();
  // 协作确认与回滚都结束后才检查能否通告子树并处理推迟的消息。
  void maybe_finish_peer_resolve();

  // 逐层收集副本关系，恢复秩与存活秩填入的状态详略不同。
  void rejoin_walk(CDir *dir, const ref_t<MMDSCacheRejoin> &rejoin,
                   uint64_t& count);
  // 按重连消息类型分派弱声明、强声明和确认。
  void handle_cache_rejoin(const cref_t<MMDSCacheRejoin> &m);
  // 存活秩核对恢复方仍持有的副本，对已应用的声明防止重复处理。
  void handle_cache_rejoin_weak(const cref_t<MMDSCacheRejoin> &m);
  // 按编号和版本末端创建待补全的 inode，占位状态仍需读取真实属性。
  CInode* rejoin_invent_inode(inodeno_t ino, snapid_t last);
  // 为强声明中缺失的分片建立占位对象，必要时先补目录 inode。
  CDir* rejoin_invent_dirfrag(dirfrag_t df);
  // 恢复秩依据存活方的强声明重建对象关系、锁和在途请求依赖。
  void handle_cache_rejoin_strong(const cref_t<MMDSCacheRejoin> &m);
  // 在秩锁保护下清除对端不再持有的副本，并收集需重新评估的锁。
  void rejoin_scour_survivor_replicas(mds_rank_t from, const cref_t<MMDSCacheRejoin> &ack,
				      std::set<vinodeno_t>& acked_inodes,
				      std::set<SimpleLock *>& gather_locks);
  // 按确认内容更新副本和锁状态，推迟唤醒依赖尚未恢复的锁的请求。
  void handle_cache_rejoin_ack(const cref_t<MMDSCacheRejoin> &m);
  // 补齐断链对象所需的祖先副本，再逐秩返回权威状态和能力接管信息。
  void rejoin_send_acks();
  // 发完确认后移除本秩等待标记，全部确认到齐才继续打开快照域。
  void rejoin_send_acks_and_finish();
  // 清除仍未补全的占位 inode，连同其副本和分片关系一起撤销。
  void rejoin_trim_undef_inodes();
  // 归属协商结束时通过统一的待发送检查继续重连。
  void maybe_send_pending_rejoins() {
    // 沿用重连发送的待办标志，未推迟过发送时不产生新消息。
    rejoin_send_rejoins_if_pending();
  }

  // inode 的访问热度通过其父目录项在淘汰队列中的位置体现。
  void touch_inode(CInode *in) {
    // 已有父链接才更新热度，基础对象不依赖父目录项。
    if (in->get_parent_dn())
      // 使用投影父项，重命名尚未落实时也跟随新的链接位置。
      touch_dentry(in->get_projected_parent_dn());
  }

  // 移除某秩的 inode 副本并收集可能因少了一个确认者而结束等待的锁。
  void inode_remove_replica(CInode *in, mds_rank_t rep, bool rejoin,
			    std::set<SimpleLock *>& gather_locks);
  // 撤销目录项副本，相关锁随其他受影响的锁一起重新评估。
  void dentry_remove_replica(CDentry *dn, mds_rank_t rep, std::set<SimpleLock *>& gather_locks);

  // 接口以源、目标目录项表示文件改名的两个位置。
  void rename_file(CDentry *srcdn, CDentry *destdn);

  // 回溯损坏返回输入输出错误，池已变更则改查新池，空父链按过期处理。
  void _open_ino_backtrace_fetched(inodeno_t ino, bufferlist& bl, int err);
  // 父级打开后先复查目标，父级在外秩时把返回的秩作为下一次查找提示。
  void _open_ino_parent_opened(inodeno_t ino, int ret);
  // 目录读取返回后重查本地缓存，仍缺失才继续沿祖先线索定位。
  void _open_ino_traverse_dir(inodeno_t ino, open_ino_info_t& info, int err);
  // 按名字补读目录内容，批量模式先保存名字与对应的遍历回调。
  void _open_ino_fetch_dir(inodeno_t ino, const cref_t<MMDSOpenIno> &m, bool parent,
			   CDir *dir, std::string_view dname);
  // 从直接父级向上找可用祖先，需要解冻、读取或发现时返回一。
  int open_ino_traverse_dir(inodeno_t ino, const cref_t<MMDSOpenIno> &m,
			    const std::vector<inode_backpointer_t>& ancestors,
			    bool discover, bool want_xlocked, mds_rank_t *hint);
  // 先移走等待者并删除在途记录，再以权威秩或负错误码完成所有回调。
  void open_ino_finish(inodeno_t ino, open_ino_info_t& info, int err);
  // 在询问对端、读回溯和递归打开父级之间切换，记录更具体的失败原因。
  void do_open_ino(inodeno_t ino, open_ino_info_t& info, int err);
  // 按恢复阶段筛选可查询的秩，优先采用已有的权威提示。
  void do_open_ino_peer(inodeno_t ino, open_ino_info_t& info);
  // 回复按号打开请求，按本地所知返回父链、权威提示或错误。
  void handle_open_ino(const cref_t<MMDSOpenIno> &m, int err=0);
  // 仅接受正在等待的来源，若只需定位则可直接以提供父链的秩完成。
  void handle_open_ino_reply(const cref_t<MMDSOpenInoReply> &m);

  // 逐分片扫描孤儿目录，遇到冻结或缓存不完整时保存位置等待重试。
  int scan_stray_dir(dirfrag_t next=dirfrag_t(), C_MDS_DumpStrayDirCtx *ctx = nullptr);
  // -- replicas --
  // 在被查询秩沿给定起点解析可提供的路径，构造副本轨迹或错误提示。
  void handle_discover(const cref_t<MDiscover> &dis);
  // 事务号未命中仍可解码轨迹，缺失错误直接完成，普通就绪者排队重试。
  void handle_discover_reply(const cref_t<MDiscoverReply> &m);
  // 根据权威端的链接通知更新本地目录项副本，区分主链接和远程链接。
  void handle_dentry_link(const cref_t<MDentryLink> &m);
  // 若消息带有新孤儿位置先解码，再解除旧链接并更新副本的父链。
  void handle_dentry_unlink(const cref_t<MDentryUnlink> &m);

  int dump_cache(std::string_view fn, Formatter *f, double timeout);

  // 先读锁路径并固定本地权威目标，异步刷写回调接手内部请求。
  void flush_dentry_work(const MDRequestRef& mdr);
  /**
   * Resolve path to a dentry and pass it onto the ScrubStack.
   *
   * TODO: return enough information to the original mdr formatter
   * and completion that they can subsequeuntly check the progress of
   * this scrub (we won't block them on a whole scrub as it can take a very
   * long time)
   */
  // 解析目标后移交检查队列，本请求只负责启动检查。
  void enqueue_scrub_work(const MDRequestRef& mdr);
  // 先写锁并标记统计需要汇总，再换读锁核对分片总和。
  void repair_inode_stats_work(const MDRequestRef& mdr);
  // 补全分片后按当前目录项重算统计，存在差异才投影并记日志。
  void repair_dirfrag_stats_work(const MDRequestRef& mdr);
  // 确认仍是权威目录后同时读锁分片树、递归统计及文件统计。
  void rdlock_dirfrags_stats_work(const MDRequestRef& mdr);

  // 当前版本以 inode 号唯一定位，路径起点通常从这里查找。
  std::unordered_map<inodeno_t, CInode*> inode_map;  // map of head inodes by ino
  // 历史版本按编号和区间末端排序，支持按快照查找覆盖区间。
  std::map<vinodeno_t, CInode*> snap_inode_map;  // map of snap inodes by ino
  // 文件系统根随启动打开，关闭阶段可从缓存移除。
  CInode *root = nullptr; // root inode
  // 本秩内部目录是查找各孤儿目录的入口。
  CInode *myin = nullptr; // .ceph/mds%d dir

  // 写请求分派前读取此标志，强制只读后拒绝普通元数据修改。
  bool readonly = false;

  // 指向当前接收新孤儿链接的目录槽位。
  int stray_index = 0;
  // 跟踪正在调整分片的孤儿目录，负一表示暂未跟踪任何槽位。
  int stray_fragmenting_index = -1;

  // 基础对象可独立存在，清理无父链接对象时须保留它们。
  std::set<CInode*> base_inodes;

  std::unique_ptr<PerfCounters> logger;

  // 按文件布局把截断、尾块回写和区间清除转换为对象操作。
  Filer filer;
  // 每个时长池维护独立的到期队列，租约续期时移动自身链表节点。
  std::array<xlist<ClientLease*>, client_lease_pools> client_leases{};

  /* subtree keys and each tree's non-recursive nested subtrees (the "bounds") */
  // 键为子树根，值只列直接嵌套的下级根，不展开更深层边界。
  std::map<CDir*,std::set<CDir*> > subtrees;
  // 同一目录的多次投影改名按顺序保存旧父和新父，应用时从队首核销。
  std::map<CInode*,std::list<std::pair<CDir*,CDir*> > > projected_subtree_renames;  // renamed ino -> target dir

  // -- requests --
  // 按请求号持有活动请求，兼用于去重、协作查找和异步清理前复查。
  std::unordered_map<metareqid_t, MDRequestRef> active_requests;

  // -- recovery --
  // 本轮需交换恢复信息的秩，派生出不同阶段各自的等待集合。
  std::set<mds_rank_t> recovery_set;

  // [resolve]
  // from EImportStart w/o EImportFinish during journal replay
  // 本地只有导入开始记录时按根保留边界，等待确认最终归属。
  std::map<dirfrag_t, std::vector<dirfrag_t> > my_ambiguous_imports;
  // from MMDSResolves
  // 按报告秩保存对方的待决导入，避免把不同来源的声明混在一起。
  std::map<mds_rank_t, std::map<dirfrag_t, std::vector<dirfrag_t> > > other_ambiguous_imports;

  // 统计还依赖旧父目录的协作改名数，最后一笔结束前不得回收。
  std::map<CInode*, int> uncommitted_peer_rename_olddir;  // peer: preserve the non-auth dir until seeing commit.
  // 统计仍可能撤销解除链接的协作更新，归零时再检查是否已有新父项。
  std::map<CInode*, int> uncommitted_peer_unlink;  // peer: preserve the unlinked inode until seeing commit.

  // 本地作为主协调方时跟踪对端确认和最终日志状态。
  std::map<metareqid_t, uleader> uncommitted_leaders;         // leader: req -> peer set
  // 本地作为协作方时保留等待主秩裁决的更新及回滚资料。
  std::map<metareqid_t, upeer> uncommitted_peers;  // peer: preserve the peer req until seeing commit.

  // 等待本地更新日志安全的主请求，最后一笔完成可继续归属协商。
  std::set<metareqid_t> pending_leaders;
  // 按主秩记录无法在本地判定提交结果的协作请求号。
  std::map<int, std::set<metareqid_t> > ambiguous_peer_updates;

  // 标记子树声明曾因前置条件不足而延后。
  bool resolves_pending = false;
  // 尚未收到归属声明的秩，集合清空才可进行最终裁决。
  std::set<mds_rank_t> resolve_gather;	// nodes i need resolves from
  // 等待协作裁决回复的秩，与等待子树声明的集合分开维护。
  std::set<mds_rank_t> resolve_ack_gather;	// nodes i need a resolve_ack from
  // 保存快照表客户端已记入日志的事务号，供恢复时协调表提交。
  std::set<version_t> resolve_snapclient_commits;
  // 回滚写日志期间保留请求号到主秩的映射，阻止过早进入子树协商。
  std::map<metareqid_t, mds_rank_t> resolve_need_rollback;  // rollbacks i'm writing to the journal
  // 按发送秩保留暂不能应用的消息，对端再失效时丢弃旧消息。
  std::map<mds_rank_t, cref_t<MMDSResolve>> delayed_resolve;

  // [rejoin]
  // 记录本轮重连消息是否仍需在依赖解除后补发。
  bool rejoins_pending = false;
  // 除等待其他秩外，还可用本秩标记阻止能力对象打开前推进重连。
  std::set<mds_rank_t> rejoin_gather;      // nodes from whom i need a rejoin
  // 存活方记录已经应用过弱声明的来源，对端再次失效时撤销标记。
  std::set<mds_rank_t> rejoin_weak_applied; // survivor: OP_WEAK already applied
  // 已送出重连消息的目标，避免重复分派同一轮声明。
  std::set<mds_rank_t> rejoin_sent;        // nodes i sent a rejoin to
  // 单独跟踪已发确认的秩，故障后允许重新确认。
  std::set<mds_rank_t> rejoin_ack_sent;    // nodes i sent a rejoin to
  // 等待对方确认及本地确认阶段结束，清空后才能推进快照域恢复。
  std::set<mds_rank_t> rejoin_ack_gather;  // nodes from whom i need a rejoin ack
  Context *rejoin_ack_delay_event = nullptr;  // pending mds_debug_rejoin_ack_delay timer
  // 按来源秩、inode 和客户端保存导入结果，回填对应秩的确认。
  std::map<mds_rank_t,std::map<inodeno_t,std::map<client_t,Capability::Import> > > rejoin_imported_caps;
  // 按 inode 保留协作操作转出的能力，记录来源秩和各客户端的导出状态。
  std::map<inodeno_t,std::pair<mds_rank_t,std::map<client_t,Capability::Export> > > rejoin_peer_exports;

  // 保存待强制打开会话的客户端实例信息。
  std::map<client_t,entity_inst_t> rejoin_client_map;
  // 与实例表按客户端关联，重开会话时合并对应的客户端元数据。
  std::map<client_t,client_metadata_t> rejoin_client_metadata_map;
  // 保存会话及打开时的状态序号，零表示未新切入打开中状态。
  std::map<client_t,std::pair<Session*,uint64_t> > rejoin_session_map;

  // 同一 inode 共用目标秩，各客户端保留独立的能力重连报告。
  std::map<inodeno_t,std::pair<mds_rank_t,std::map<client_t,cap_reconnect_t> > > cap_exports; // ino -> target, client -> capex

  // 按对象、客户端和来源秩区分待导入能力，无来源秩可表示客户端直接重连。
  std::map<inodeno_t,std::map<client_t,std::map<mds_rank_t,cap_reconnect_t> > > cap_imports;  // ino -> client -> frommds -> capex
  // 记录打开失败或将由重放分配的编号，避免在同轮反复尝试。
  std::set<inodeno_t> cap_imports_missing;
  // 在重放恢复指定对象的能力前保存依赖它的请求回调。
  std::map<inodeno_t, std::vector<MDSContext*> > cap_reconnect_waiters;
  // 计数尚未返回的按号打开操作，归零后才能继续能力处理。
  int cap_imports_num_opening = 0;

  // 已由对端声明但尚待补全内容的 inode 占位对象。
  std::set<CInode*> rejoin_undef_inodes;
  // 汇集重连中分散锁状态可能变化的对象，生成确认时重新编码。
  std::set<CInode*> rejoin_potential_updated_scatterlocks;
  // 尚未取得实际内容的分片，读取完成后逐个移除。
  std::set<CDir*>   rejoin_undef_dirfrags;
  // 按对端收集需补建祖先副本关系的失去原链接的对象。
  std::map<mds_rank_t, std::set<CInode*> > rejoin_unlinked_inodes;

  // 分开保存需要恢复文件大小和只需复查写入上限的对象。
  std::vector<CInode*> rejoin_recover_q, rejoin_check_q;
  // 重连解码后暂缓评估的锁，等相关副本状态齐备再推进。
  std::list<SimpleLock*> rejoin_eval_locks;
  // 锁恢复过程中收集的等待者，避免在解码尚未结束时重入请求。
  std::vector<MDSContext*> rejoin_waiters;

  // 独占重连完成回调，存在期间普通后台回收须等待。
  std::unique_ptr<MDSContext> rejoin_done;
  // 本秩处于归属协商恢复时持有的最终通知，完成时移交回调所有权。
  std::unique_ptr<MDSContext> resolve_done;

  // 管理失去原主链接的对象，决定清除、迁移或重新接回。
  StrayManager stray_manager;

 private:
  enum dirfrag_killpoint : std::int8_t {
    FRAGMENT_FREEZE = 1,
    FRAGMENT_HANDLE_NOTIFY,
    FRAGMENT_HANDLE_NOTIFY_POSTACK,
    FRAGMENT_STORED_POST_NOTIFY,
    FRAGMENT_STORED_POST_JOURNAL,
    FRAGMENT_HANDLE_NOTIFY_ACK,
    FRAGMENT_MAYBE_FINISH,
    FRAGMENT_LOGGED,
    FRAGMENT_COMMITTED,
    FRAGMENT_OLD_PURGED,
  };

  // 保存重放发现已占用的编号，分配时命中即消费并避开冲突。
  std::set<inodeno_t> replay_taken_inos; // the inos have been taken when replaying

  // -- fragmenting --
  // 日志段保留的分片恢复资料，生命周期可长于发起拆分或合并的请求。
  struct ufragment {
    // 初始尚未提交，由准备记录填入旧布局和日志段。
    ufragment() {}
    // 正数表示拆分增加的位数，负数表示合并减少的位数。
    int bits = 0;
    // 已确定保留布局后转入旧对象清理，恢复时不再反向调整布局。
    bool committed = false;
    // 提供准备记录所在段，完成时从该段撤销未完成标记。
    LogSegmentRef ls = nullptr;
    // 等待旧分片清理或回滚结束的回调，解除日志依赖时一并唤醒。
    std::vector<MDSContext*> waiters;
    // 保存要恢复或清除的分片标识，旧格式记录可能不含此列表。
    frag_vec_t old_frags;
    // 按旧分片顺序编码恢复数据，撤销时用它还原分片元数据。
    bufferlist rollback;
  };

  // 描述一次在线分片调整，从源目录冻结一直保留到旧对象清除和通知确认。
  struct fragment_info_t {
    // 先建立空进度记录，发起拆分或合并时再设置方向和请求。
    fragment_info_t() {}
    // 结果分片已生成才返回真，准备冻结期间记录虽存在仍可返回假。
    bool is_fragmenting() { return !resultfrags.empty(); }
    // 用内部请求号匹配分片通知确认，未绑定请求时返回零。
    uint64_t get_tid() { return mdr ? mdr->reqid.tid : 0; }
    // 发起时写入带符号的位数变化，通知副本时沿用相同方向。
    int bits;
    // 需共同完成冻结的源分片，合并操作可能有多个来源。
    std::vector<CDir*> dirs;
    // 调整后生成的新分片，需持久化并在收尾时解除权威固定。
    std::vector<CDir*> resultfrags;
    // 内部请求持有变更和锁，回调按请求身份排除过时操作。
    MDRequestRef mdr;
    // 只登记要求显式确认的副本秩，收到确认或对端失效时移除。
    std::set<mds_rank_t> notify_ack_waiting;
    // 旧对象已清理后置位，若确认未齐则暂时保留在线记录。
    bool finishing = false;

    // for deadlock detection
    // 标出全部源分片冻结成功，静默路径不能再按冻结中操作取消。
    bool all_frozen = false;
    // 最近一次观察到权威固定总数改变的时刻，用于判断冻结停滞。
    utime_t last_cum_auth_pins_change;
    // 保存上次采样的固定总数，发生变化就重置停滞计时。
    int last_cum_auth_pins = 0;
    // 远程权威固定等待者的出现是冻结停滞时考虑取消的条件之一。
    int num_remote_waiters = 0;	// number of remote authpin waiters
  };

  enum KILL_SHUTDOWN_AT {
    SHUTDOWN_NULL,
    SHUTDOWN_START,
    SHUTDOWN_POSTTRIM,
    SHUTDOWN_POSTONEEXPORT,
    SHUTDOWN_POSTALLEXPORTS,
    SHUTDOWN_SESSIONTERMINATE,
    SHUTDOWN_SUBTREEMAP,
    SHUTDOWN_TRIMALL,
    SHUTDOWN_STRAYPUT,
    SHUTDOWN_LOGCAP,
    SHUTDOWN_EMPTYSUBTREES,
    SHUTDOWN_MYINREMOVAL,
    SHUTDOWN_GLOBALSNAPREALMREMOVAL,
    SHUTDOWN_UNUSED
  };

  // 收尾可删除当前分片记录，返回迭代器供外层继续遍历。
  typedef std::map<dirfrag_t,fragment_info_t>::iterator fragment_info_iterator;

  // 分片日志重放需要恢复未完成记录和回滚数据。
  friend class EFragment;
  // 冻结与标记回调接续同一内部请求，异步返回时复核操作身份。
  friend class C_MDC_FragmentFrozen;
  friend class C_MDC_FragmentMarking;
  // 准备日志、分片存储和提交日志各有独立的完成回调。
  friend class C_MDC_FragmentPrep;
  friend class C_MDC_FragmentStore;
  friend class C_MDC_FragmentCommit;
  // 回滚和旧对象删除回调负责解除遗留分片事务的依赖。
  friend class C_MDC_FragmentRollback;
  friend class C_IO_MDC_FragmentPurgeOld;
  // 数据写入和元数据提交回调共同完成内联数据迁出。
  friend class C_IO_DataUninlined;
  friend class C_MDC_DataUninlinedSubmitted;

  // -- subtrees --
  static const unsigned int SUBTREES_COUNT_THRESHOLD = 5;
  static const unsigned int SUBTREES_DEPTH_THRESHOLD = 5;

  // 取当前轮换槽位的孤儿目录，具体分片还需按名字选择。
  CInode *get_stray() {
    return strays[stray_index];
  }

  // 恢复时按已授权写入范围和文件大小筛选需要核实的对象。
  void identify_files_to_recover();

  // 优先清理低优先级队列，再按压力和目标数回收普通项，返回限流状态及数量。
  std::pair<bool, uint64_t> trim_lru(uint64_t count, expiremap& expiremap);
  // 返回真表示未能移除目录项，例如锁暂不可读或孤儿已进入清除。
  bool trim_dentry(CDentry *dn, expiremap& expiremap);
  // 回收目录分片时维护子树边界，并为非权威副本收集过期通知。
  void trim_dirfrag(CDir *dir, CDir *con, expiremap& expiremap);
  // 目录树锁不可读或孤儿仍被引用时保留 inode 并返回真。
  bool trim_inode(CDentry *dn, CInode *in, CDir *con, expiremap&);
  // 将本轮归集的副本过期通知按目标秩发送。
  void send_expire_messages(expiremap& expiremap);
  // 回收无需保留的非权威缓存，保留后续恢复依赖的边界。
  void trim_non_auth();      // trim out trimmable non-auth items

  // 从基准分片和位数变化推导来源，收集结果分片及待唤醒回调。
  void adjust_dir_fragments(CInode *diri, frag_t basefrag, int bits,
			    std::vector<CDir*>* frags, std::vector<MDSContext*>& waiters, bool replay);
  // 来源已知时直接在这批分片上调整布局，重放标志区分恢复操作。
  void adjust_dir_fragments(CInode *diri,
			    const std::vector<CDir*>& srcfrags,
			    frag_t basefrag, int bits,
			    std::vector<CDir*>* resultfrags,
			    std::vector<MDSContext*>& waiters,
			    bool replay);
  // 从已打开的祖先拆分或合并下级分片以得到指定范围，缺少来源时可能返回空。
  CDir *force_dir_fragment(CInode *diri, frag_t fg, bool replay=true);
  // 将边界按目录归组，只在本地叶子跨越目标边界时强制拆分。
  void get_force_dirfrag_bound_set(const std::vector<dirfrag_t>& dfs, std::set<CDir*>& bounds);

  // 只读、集群降级、目录静默或源分片不可安全冻结时拒绝调整。
  bool can_fragment(CInode *diri, const std::vector<CDir*>& dirs);
  // 先固定各源分片并启动冻结，防止准备期间失去权威保护。
  void fragment_freeze_dirs(const std::vector<CDir*>& dirs);
  // 补读不完整分片并等新分片创建结束，条件就绪后标记目录项。
  void fragment_mark_and_complete(const MDRequestRef& mdr);
  // 冻结失败或请求已被替换时只收尾原请求，成功才进入取锁阶段。
  void fragment_frozen(const MDRequestRef& mdr, int r);
  // 取消调整时撤销目录项标记、释放固定并解冻源目录。
  void fragment_unmark_unfreeze_dirs(const std::vector<CDir*>& dirs);
  // 释放分片请求持有的锁并结束请求，在线记录可能仍待旧对象清除。
  void fragment_drop_locks(fragment_info_t &info);
  // 调用方收齐所需确认后还要检查清理进度，就绪才解除新分片固定并删记录。
  fragment_info_iterator fragment_maybe_finish(const fragment_info_iterator it);
  // 写锁分片树并协调两类统计锁，避免冻结后再阻塞于静默请求。
  void dispatch_fragment_dir(const MDRequestRef& mdr, bool abort_if_freezing=false);
  // 准备日志完成后应用投影并固定新分片，汇合各分片的存储回调。
  void _fragment_logged(const MDRequestRef& mdr);
  // 新布局存储完成后通知副本、提交日志并解冻，仍欠确认时只释放部分锁。
  void _fragment_stored(const MDRequestRef& mdr);
  // 提交记录安全后清除旧分片对象，恢复重入时可以没有原始请求。
  void _fragment_committed(dirfrag_t f, const MDRequestRef& mdr);
  // 旧对象清除后提交结束记录并解除日志段依赖，仍欠副本确认时延后删在线记录。
  void _fragment_old_purged(dirfrag_t f, int bits, const MDRequestRef& mdr);

  // 副本按通知调整本地分片布局，需要确认时回传原事务号。
  void handle_fragment_notify(const cref_t<MMDSFragmentNotify> &m);
  // 校验基准分片及请求号后移除确认者，最后一个确认推动释放余锁和收尾。
  void handle_fragment_notify_ack(const cref_t<MMDSFragmentNotifyAck> &m);

  // 准备阶段登记旧布局、位数变化及可选的回滚载荷。
  void add_uncommitted_fragment(dirfrag_t basedirfrag, int bits, const frag_vec_t& old_frag,
				LogSegmentRef const& ls, bufferlist *rollback=NULL);
  // 若仍有旧对象待删只标记提交，最终结束时才解除段依赖并唤醒等待者。
  void finish_uncommitted_fragment(dirfrag_t basedirfrag, int op);
  // 回滚后改为清除被撤销的布局，移入待清除的分片列表。
  void rollback_uncommitted_fragment(dirfrag_t basedirfrag, frag_vec_t&& old_frags);

  // 异步复查同一分片请求是否还活着，尚未全部冻结时才为静默让路。
  void quiesce_overdrive_fragmenting_async(CDir* dir);
  // 解析静默路径并派生根 inode 操作，重入时检查各子操作失败结果。
  void dispatch_quiesce_path(const MDRequestRef& mdr);
  // 逐对象协调能力和静默锁，超出速率阈值时通过定时器重试。
  void dispatch_quiesce_inode(const MDRequestRef& mdr);

  void dispatch_lock_path(const MDRequestRef& mdr);

  // 维护线程定期在秩锁下处理租约、回收及客户端状态召回，释放空闲堆内存时不持秩锁。
  void upkeep_main(void);

  // 常规回收要求缓存已经打开且没有未结束的重连，备用重放另有入口。
  bool is_ready_to_trim_cache(void);

  // 缓存内存预算以字节计，回收目标还需扣除预留部分。
  uint64_t cache_memory_limit;
  // 对上限预留的比例，目标水位使用一减去此值。
  double cache_reservation;
  // 健康告警使用的上限倍数，与回收目标的预留比例独立。
  double cache_health_threshold;
  // 本秩内部孤儿目录按槽位保存，初始化前各指针为空。
  std::array<CInode *, NUM_STRAY> strays{}; // my stray dir

  // 控制是否采用临时分布式目录固定策略。
  bool export_ephemeral_distributed_config;
  // 控制是否允许随机临时固定目录。
  bool export_ephemeral_random_config;
  // 按最大秩数和分布系数计算分片位数，单秩时置零。
  unsigned export_ephemeral_dist_frag_bits;
  // 控制负载均衡器是否执行导出固定策略。
  bool bal_export_pin;

  // Stores the symlink target on the file object's head
  // 启用时在文件头对象保留符号链接目标，供恢复使用。
  bool symlink_recovery;
  enum dirfrag_killpoint kill_dirfrag_at;

  // File size recovery
  // 按优先级和并发额度推进文件大小恢复。
  RecoveryQueue recovery_queue;

  // shutdown
  // 按编号跟踪退出时仍在导出的孤儿对象，同时用于限制在途量。
  std::set<inodeno_t> shutdown_exporting_strays;
  // 保存下次扫描的分片和名字，分批导出时从游标继续。
  std::pair<dirfrag_t, std::string> shutdown_export_next;

  // 启动目录补齐后置位 open 并唤醒等待者，判断就绪使用后一个字段。
  bool opening_root = false, open = false;
  // 启动目录补齐后由缓存统一排队唤醒的回调。
  std::vector<MDSContext*> waiting_for_open;

  // -- snaprealms --
  // 共享的全局快照域指针，创建前尚不可用。
  SnapRealm *global_snaprealm = nullptr;
  // 置位时写时复制采用全局序号，关闭后仍需按子卷归属和域内快照判断。
  bool use_global_snaprealm_seq = true;

  // 按基准分片保存日志恢复资料，已提交但未清除旧对象的记录仍可存在。
  std::map<dirfrag_t, ufragment> uncommitted_fragments;

  // 按基准分片索引在线请求，供冻结回调和副本确认复查身份。
  std::map<dirfrag_t,fragment_info_t> fragments;

  // 以衰减计数跟踪近期淘汰量，供回收限流和新增容量估算共用。
  DecayCounter trim_counter;

  // 执行周期性缓存维护的线程，退出前需先收到停止通知。
  std::thread upkeeper;
  // 同时需要两把锁时先取秩锁再取维护锁，后台线程等待秩锁前先放开维护锁。
  ceph::mutex upkeep_mutex = ceph::make_mutex("MDCache::upkeep_mutex");
  // 按距下次任务的较短间隔睡眠，关闭时主动通知以缩短退出等待。
  ceph::condition_variable upkeep_cvar;
  // 记录上轮缓存维护的单调时刻，用来计算下一轮回收间隔。
  time upkeep_last_trim = clock::zero();
  // 空闲堆内存释放单独计时，不随目录项回收进度重置。
  time upkeep_last_release = clock::zero();
  // 停止标志在换锁后再次检查，避免等待秩锁期间已关闭仍进入维护。
  std::atomic<bool> upkeep_trim_shutdown{false};
  std::optional<MemoryModel> upkeep_memory_stats;
  MemoryModel::mem_snap_t upkeep_mem_baseline;

  uint64_t kill_shutdown_at = 0;

  // 对静默操作按时间衰减计数，限制短时间内发起的取锁工作量。
  DecayCounter quiesce_counter;
  // 当前计数严格大于该阈值时延迟本次静默尝试。
  uint64_t quiesce_threshold;
  // 超额后定时重试的等待时长，单位为毫秒。
  std::chrono::milliseconds quiesce_sleep;

};

/**
 * Only for contexts called back from an I/O completion
 *
 * Note: duplication of members wrt MDCacheContext, because
 * it'ls the lesser of two evils compared with introducing
 * yet another piece of (multiple) inheritance.
 */
// 供外部输入输出完成路径使用，基类先取得所属秩的锁再进入缓存回调。
class MDCacheIOContext : public MDSIOContextBase {
protected:
  // 保存所属缓存的非拥有指针，回调期间缓存必须仍然有效。
  MDCache *mdcache;
  // 让完成入口定位保护本次缓存操作的秩锁。
  MDSRank *get_mds() override
  {
    // 必须先绑定缓存才能从异步完成路径返回所属秩。
    ceph_assert(mdcache != NULL);
    // 使用该缓存实际所属的秩，随后由基类处理停止和错误状态。
    return mdcache->mds;
  }
public:
  // 将是否跟踪回调交给基类，默认开启，同时记录回调所属缓存。
  explicit MDCacheIOContext(MDCache *mdc_, bool track=true) :
    MDSIOContextBase(track), mdcache(mdc_) {}
};

#endif
