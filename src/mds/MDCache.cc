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

#include "MDCache.h"
#include "Mutation.h"
#include "RetryMessage.h"
#include "RetryRequest.h"

#include <errno.h>

#include <deque>
#include <ostream>
#include <string>
#include <string_view>
#include <map>
#include <memory>
#include <optional>
#include <queue>

#include "MDSRank.h"
#include "Server.h"
#include "cephfs_features.h" // for CEPHFS_FEATURE_QUARANTINE
#include "Locker.h"
#include "MDLog.h"
#include "MDBalancer.h"
#include "Migrator.h"
#include "ScrubStack.h"
#include "BatchOp.h"

#include "SnapClient.h"
#include "SnapRealm.h"

#include "MDSMap.h"

#include "CInode.h"
#include "CDir.h"

#include "Mutation.h"

#include "QuarantineManager.h"

#include "include/ceph_fs.h"
#include "common/filepath.h"
#include "include/util.h"

#include "messages/MCacheExpire.h"
#include "messages/MClientCaps.h"
#include "messages/MClientQuota.h"
#include "messages/MClientReply.h"
#include "messages/MClientRequest.h"
#include "messages/MClientSnap.h"
#include "messages/MDentryLink.h"
#include "messages/MDentryUnlink.h"
#include "messages/MDirUpdate.h"
#include "messages/MDiscover.h"
#include "messages/MDiscoverReply.h"
#include "messages/MGatherCaps.h"
#include "messages/MQuarantineDisable.h"
#include "messages/MMDSCacheRejoin.h"
#include "messages/MMDSFindIno.h"
#include "messages/MMDSFindInoReply.h"
#include "messages/MMDSFragmentNotify.h"
#include "messages/MMDSFragmentNotifyAck.h"
#include "messages/MMDSOpenIno.h"
#include "messages/MMDSOpenInoReply.h"
#include "messages/MMDSPeerRequest.h"
#include "messages/MMDSResolve.h"
#include "messages/MMDSResolveAck.h"
#include "messages/MMDSSnapUpdate.h"

#include "msg/Message.h"
#include "msg/Messenger.h"

#include "common/debug.h"
#include "common/errno.h"
#include "common/likely.h"
#include "common/perf_counters.h"
#include "common/safe_io.h"

#include "osdc/Journaler.h"
#include "osdc/Filer.h"
#include "osdc/Objecter.h"
#include "osdc/Striper.h"

#include "events/EMetaBlob.h"
#include "events/ESubtreeMap.h"
#include "events/ELid.h"
#include "events/EUpdate.h"
#include "events/EPeerUpdate.h"
#include "events/EImportFinish.h"
#include "events/EFragment.h"
#include "events/ECommitted.h"
#include "events/EPurged.h"
#include "events/ESessions.h"

#include "InoTable.h"
#include "fscrypt.h"

#include "common/Timer.h"

#include "perfglue/heap_profiler.h"


#include "common/config.h"
#include "include/ceph_assert.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix _prefix(_dout, mds)

using namespace std;

static ostream& _prefix(std::ostream *_dout, MDSRank *mds) {
  return *_dout << "mds." << mds->get_nodeid() << ".cache ";
}

set<int> SimpleLock::empty_gather_set;



/**
 * All non-I/O contexts that require a reference
 * to an MDCache instance descend from this.
 */
// 普通缓存回调借缓存定位 rank，调用 complete 时当前线程须已持有该 rank 的 mds_lock。
class MDCacheContext : public virtual MDSContext {
protected:
  // 派生回调借用缓存，生命周期由所属 rank 维持。
  MDCache *mdcache;
  // 回调框架取 rank 前要求缓存已绑定。
  MDSRank *get_mds() override
  {
    ceph_assert(mdcache != NULL);
    return mdcache->mds;
  }
public:
  // 派生回调构造时绑定发起操作的缓存实例。
  explicit MDCacheContext(MDCache *mdc_) : mdcache(mdc_) {}
};

// 日志回调从外部 I/O 路径进入 complete 时由基类取得 mds_lock，再执行派生类的 finish。
class MDCacheLogContext : public virtual MDSLogContextBase {
protected:
  // 保留提交方指针，供派生类在日志完成后应用投影。
  MDCache *mdcache;
  // 从缓存取回此次日志操作所属的 rank。
  MDSRank *get_mds() override
  {
    ceph_assert(mdcache != NULL);
    return mdcache->mds;
  }
public:
  // 这里只借用缓存，跨日志等待所需的请求或变更引用由派生回调另行保存。
  explicit MDCacheLogContext(MDCache *mdc_) : mdcache(mdc_) {}
};

struct LockPathState {
  const MDCache::LockPathConfig config;
  CInode* in = nullptr;
};

// 递归静默目录时，子请求共享根请求的进度和隔离参数。
struct QuiesceInodeState {
  // 保持根请求存活，供子请求登记和查重。
  MDRequestRef qrmdr;
  // 各级请求向同一份统计汇报进度。
  std::shared_ptr<MDCache::QuiesceStatistics> qs;
  // 普通静默按此毫秒数延后分派子请求，隔离遍历直接分派子项。
  std::chrono::milliseconds delay = 0ms;
  // 记录是否允许把静默范围分给多个权威端。
  bool splitauth = false;
  // 隔离遍历重估能力并通知客户端，跳过普通静默的限速和取锁步骤。
  bool quarantine = false;
  // 区分设置隔离和解除隔离等操作。
  unsigned qtine_op = 0;
  // 递归进入子目录后仍需辨认隔离起点。
  inodeno_t qtine_root_ino;
};
// 共享状态跨多个子请求保存，最后一个持有者退出后释放。
using QuiesceInodeStateRef = std::shared_ptr<QuiesceInodeState>;

// 按 rank 初始化缓存依赖，最后才启动会访问这些成员的维护线程。
MDCache::MDCache(MDSRank *m, PurgeQueue &purge_queue_) :
  mds(m),
  // 打开文件表跟随本 rank 的恢复进度。
  open_file_table(m),
  // 文件对象操作通过 Objecter 发出，完成工作交给 Finisher。
  filer(m->objecter, m->finisher),
  // 待清理目录项由管理器跟踪，实际清除工作交给传入的队列。
  stray_manager(m, purge_queue_),
  // 文件大小恢复按本 rank 的队列推进，与暂存对象清除分开。
  recovery_queue(m),
  // 淘汰和静默分别累计近期工作量，互不占用对方额度。
  trim_counter(g_conf().get_val<double>("mds_cache_trim_decay_rate")),
  quiesce_counter(g_conf().get_val<double>("mds_cache_quiesce_decay_rate")),
  // 阈值限制近期静默工作量，超过后按配置的毫秒数重新调度。
  quiesce_threshold(g_conf().get_val<Option::size_t>("mds_cache_quiesce_threshold")),
  quiesce_sleep(g_conf().get_val<std::chrono::milliseconds>("mds_cache_quiesce_sleep"))
{
  // 迁移器同时需要访问当前 rank 和它所管理的目录缓存。
  migrator.reset(new Migrator(mds, this));

  // 将 MiB 换成字节，未指定目录提交上限时留出一成写入余量。
  max_dir_commit_size = g_conf()->mds_dir_max_commit_size ?
                        (g_conf()->mds_dir_max_commit_size << 20) :
                        (0.9 *(g_conf()->osd_max_write_size << 20));

  // 内存上限以字节计，预留比例决定何时提前开始回收。
  cache_memory_limit = g_conf().get_val<Option::size_t>("mds_cache_memory_limit");
  cache_reservation = g_conf().get_val<double>("mds_cache_reservation");
  cache_health_threshold = g_conf().get_val<double>("mds_health_cache_threshold");

  // 分布式和随机临时固定分别开关，随机模式还受概率上限约束。
  export_ephemeral_distributed_config =  g_conf().get_val<bool>("mds_export_ephemeral_distributed");
  export_ephemeral_random_config =  g_conf().get_val<bool>("mds_export_ephemeral_random");
  export_ephemeral_random_max = g_conf().get_val<double>("mds_export_ephemeral_random_max");
  bal_export_pin = g_conf().get_val<bool>("mds_bal_export_pin");

  symlink_recovery = g_conf().get_val<bool>("mds_symlink_recovery");
  kill_dirfrag_at = static_cast<enum dirfrag_killpoint>(g_conf().get_val<int64_t>("mds_kill_dirfrag_at"));

  kill_shutdown_at = g_conf().get_val<uint64_t>("mds_kill_shutdown_at");
  use_global_snaprealm_seq = g_conf().get_val<bool>("mds_use_global_snaprealm_seq_for_subvol");

  // 主队列按配置划分冷热区，底部队列单独设置分界。
  lru.lru_set_midpoint(g_conf().get_val<double>("mds_cache_mid"));

  bottom_lru.lru_set_midpoint(0);

  decayrate.set_halflife(g_conf()->mds_decay_halflife);

  // 线程入口可能立即读取配置，因此放在成员初始化之后启动。
  upkeeper = std::thread(&MDCache::upkeep_main, this);
}

// 等待维护线程退出后成员才能随缓存析构。
MDCache::~MDCache() 
{
  if (logger) {
    g_ceph_context->get_perfcounters_collection()->remove(logger.get());
  }
  // 退出信号由关闭流程发送，析构这里只等待仍可汇合的线程。
  if (upkeeper.joinable())
    upkeeper.join();
}

// 仅刷新发生变化的配置，避免无关更新重置衰减计数。
void MDCache::handle_conf_change(const std::set<std::string>& changed, const MDSMap& mdsmap)
{
  dout(20) << "config changes: " << changed << dendl;
  if (changed.count("mds_cache_memory_limit"))
    cache_memory_limit = g_conf().get_val<Option::size_t>("mds_cache_memory_limit");
  if (changed.count("mds_cache_reservation"))
    cache_reservation = g_conf().get_val<double>("mds_cache_reservation");

  bool ephemeral_pin_config_changed = false;
  if (changed.count("mds_export_ephemeral_distributed")) {
    export_ephemeral_distributed_config = g_conf().get_val<bool>("mds_export_ephemeral_distributed");
    dout(10) << "Migrating any ephemeral distributed pinned inodes" << dendl;
    /* copy to vector to avoid removals during iteration */
    ephemeral_pin_config_changed = true;
  }
  if (changed.count("mds_export_ephemeral_random")) {
    export_ephemeral_random_config = g_conf().get_val<bool>("mds_export_ephemeral_random");
    dout(10) << "Migrating any ephemeral random pinned inodes" << dendl;
    /* copy to vector to avoid removals during iteration */
    ephemeral_pin_config_changed = true;
  }
  // 两种临时固定策略共用一次重新评估，避免同批配置变更重复遍历。
  if (ephemeral_pin_config_changed) {
    std::vector<CInode*> migrate;
    // 重新评估可能删掉原集合中的元素，先固定本轮遍历范围。
    migrate.assign(export_ephemeral_pins.begin(), export_ephemeral_pins.end());
    for (auto& in : migrate) {
      in->maybe_export_pin(true);
    }
  }
  if (changed.count("mds_export_ephemeral_random_max")) {
    export_ephemeral_random_max = g_conf().get_val<double>("mds_export_ephemeral_random_max");
  }
  if (changed.count("mds_bal_export_pin")) {
    bal_export_pin = g_conf().get_val<bool>("mds_bal_export_pin");
  }

  if (changed.count("mds_kill_dirfrag_at")) {
    kill_dirfrag_at = static_cast<enum dirfrag_killpoint>(g_conf().get_val<int64_t>("mds_kill_dirfrag_at"));
  }

  if (changed.count("mds_health_cache_threshold"))
    cache_health_threshold = g_conf().get_val<double>("mds_health_cache_threshold");
  if (changed.count("mds_cache_mid"))
    lru.lru_set_midpoint(g_conf().get_val<double>("mds_cache_mid"));
  // 衰减参数变化时重新构造计数器，旧的近期负载不会沿用。
  if (changed.count("mds_cache_quiesce_decay_rate")) {
    quiesce_counter = DecayCounter(g_conf().get_val<double>("mds_cache_quiesce_decay_rate"));
  }
  if (changed.count("mds_cache_quiesce_threshold")) {
    quiesce_threshold = g_conf().get_val<Option::size_t>("mds_cache_quiesce_threshold");
  }
  if (changed.count("mds_cache_quiesce_sleep")) {
    quiesce_sleep = g_conf().get_val<std::chrono::milliseconds>("mds_cache_quiesce_sleep");
  }
  // 淘汰限速单独重建计数，不改变静默额度。
  if (changed.count("mds_cache_trim_decay_rate")) {
    trim_counter = DecayCounter(g_conf().get_val<double>("mds_cache_trim_decay_rate"));
  }
  if (changed.count("mds_symlink_recovery")) {
    symlink_recovery = g_conf().get_val<bool>("mds_symlink_recovery");
    dout(10) << "Storing symlink targets on file object's head " << symlink_recovery << dendl;
  }
  if (changed.count("mds_kill_shutdown_at")) {
    kill_shutdown_at = g_conf().get_val<uint64_t>("mds_kill_shutdown_at");
  }
  if (changed.count("mds_use_global_snaprealm_seq_for_subvol")) {
    use_global_snaprealm_seq = g_conf().get_val<bool>("mds_use_global_snaprealm_seq_for_subvol");
    dout(20) << __func__ << " mds_use_global_snaprealm_seq_for_subvol now " << use_global_snaprealm_seq << dendl;
  }
  if (changed.count("mds_defer_rejoin_send_for_testing") &&
      !g_conf().get_val<bool>("mds_defer_rejoin_send_for_testing") &&
      mds->is_rejoin()) {
    dout(1) << "mds_defer_rejoin_send_for_testing cleared, retrying rejoins" << dendl;
    maybe_send_pending_rejoins();
  }

  // 将同一批配置和集群视图传给迁移与均衡模块。
  migrator->handle_conf_change(changed, mdsmap);
  mds->balancer->handle_conf_change(changed, mdsmap);
}

void MDCache::log_stat()
{
  mds->logger->set(l_mds_inodes, lru.lru_get_size());
  mds->logger->set(l_mds_inodes_pinned, lru.lru_get_num_pinned());
  mds->logger->set(l_mds_inodes_top, lru.lru_get_top());
  mds->logger->set(l_mds_inodes_bottom, lru.lru_get_bot());
  mds->logger->set(l_mds_inodes_pin_tail, lru.lru_get_pintail());
  mds->logger->set(l_mds_inodes_with_caps, num_inodes_with_caps);
  mds->logger->set(l_mds_caps, Capability::count());
  if (root) {
    mds->logger->set(l_mds_root_rfiles, root->get_inode()->rstat.rfiles);
    mds->logger->set(l_mds_root_rbytes, root->get_inode()->rstat.rbytes);
    mds->logger->set(l_mds_root_rsnaps, root->get_inode()->rstat.rsnaps);
  }
}


//

// 在维护线程检查退出条件的互斥量下置位并唤醒它。
bool MDCache::shutdown()
{
  {
    // 与维护线程在同一互斥量下发布退出状态，避免遗漏等待前的通知。
    std::scoped_lock lock(upkeep_mutex);
    upkeep_trim_shutdown = true;
    upkeep_cvar.notify_one();
  }
  if (lru.lru_get_size() > 0) {
    dout(7) << "WARNING: mdcache shutdown with non-empty cache" << dendl;
    //show_cache();
    show_subtrees();
    //dump();
  }
  return true;
}


// ====================================================================
// some inode functions

// 注册 inode 时将当前版本与可共存的历史版本分开索引。
void MDCache::add_inode(CInode *in)
{
  // add to inode map
  // 当前版本每个 inode 号只能有一个缓存对象。
  if (in->last == CEPH_NOSNAP) {
    auto &p = inode_map[in->ino()];
    ceph_assert(!p); // should be no dup inos!
    p = in;
  } else {
    // 历史对象用包含快照号的复合键区分。
    auto &p = snap_inode_map[in->vino()];
    ceph_assert(!p); // should be no dup inos!
    p = in;
  }

  // 系统保留号还要维护根、私有目录和本 rank 的回收目录入口。
  if (in->ino() < MDS_INO_SYSTEM_BASE) {
    if (in->ino() == CEPH_INO_ROOT)
      root = in;
    else if (in->ino() == MDS_INO_MDSDIR(mds->get_nodeid()))
      myin = in;
    else if (in->is_stray()) {
      // 其他 rank 的暂存目录可以有本地副本，但不能占用本地轮换槽位。
      if (MDS_INO_STRAY_OWNER(in->ino()) == mds->get_nodeid()) {
	strays[MDS_INO_STRAY_INDEX(in->ino())] = in;
      }
    }
    if (in->is_base())
      base_inodes.insert(in);
  }
}

// 释放 inode 前解除目录链接、脏状态和所有旁路索引。
void MDCache::remove_inode(CInode *o) 
{ 
  dout(14) << "remove_inode " << *o << dendl;

  if (o->get_parent_dn()) {
    // FIXME: multiple parents?
    CDentry *dn = o->get_parent_dn();
    // 只能从干净目录项拆下 inode，目录项本身仍可留在目录中。
    ceph_assert(!dn->is_dirty());
    dn->dir->unlink_inode(dn);   // leave dentry ... FIXME?
  }

  // 销毁前分别摘除对象内容和反向路径的脏记录。
  if (o->is_dirty())
    o->mark_clean();
  if (o->is_dirty_parent())
    o->clear_dirty_parent();

  // 清掉分散统计和客户端写入跟踪，避免后续扫描命中已释放对象。
  o->clear_scatter_dirty();

  o->clear_clientwriteable();

  // 从日志段的打开文件链表脱离，防止后续扫描解引用旧地址。
  o->item_open_file.remove_myself();

  // 排队中和延后处理的导出固定策略各有独立集合。
  if (o->state_test(CInode::STATE_QUEUEDEXPORTPIN))
    export_pin_queue.erase(o);

  if (o->state_test(CInode::STATE_DELAYEDEXPORTPIN))
    export_pin_delayed_queue.erase(o);

  o->clear_ephemeral_pin(true, true);

  // remove from inode map
  // 删除时按登记时相同的版本规则选择索引。
  if (o->last == CEPH_NOSNAP) {
    inode_map.erase(o->ino());
  } else {
    // 历史版本还可能挂在能力和待刷回链表上。
    o->item_caps.remove_myself();
    o->item_to_flush.remove_myself();
    snap_inode_map.erase(o->vino());
  }

  clear_taken_inos(o->ino());

  if (o->ino() < MDS_INO_SYSTEM_BASE) {
    if (o == root) root = 0;
    if (o == myin) myin = 0;
    if (o->is_stray()) {
      if (MDS_INO_STRAY_OWNER(o->ino()) == mds->get_nodeid()) {
	strays[MDS_INO_STRAY_INDEX(o->ino())] = 0;
      }
    }
    // 基础对象还在独立集合中参与停机清理，需要同步移除。
    if (o->is_base())
      base_inodes.erase(o);
  }

  // delete it
  // 任一引用仍存在都说明还有使用者，不能继续销毁。
  ceph_assert(o->get_num_ref() == 0);
  delete o; 
}

// 普通文件默认把数据对象放到映射中的首个数据池。
file_layout_t MDCache::gen_default_file_layout(const MDSMap &mdsmap)
{
  file_layout_t result = file_layout_t::get_default();
  result.pool_id = mdsmap.get_first_data_pool();
  return result;
}

// 日志位于元数据池，显式段大小同时决定对象和条带单元大小。
file_layout_t MDCache::gen_default_log_layout(const MDSMap &mdsmap)
{
  file_layout_t result = file_layout_t::get_default();
  result.pool_id = mdsmap.get_metadata_pool();
  // 非正的日志段配置沿用默认布局中的对象和条带大小。
  if (g_conf()->mds_log_segment_size > 0) {
    result.object_size = g_conf()->mds_log_segment_size;
    result.stripe_unit = g_conf()->mds_log_segment_size;
  }
  return result;
}

// 在同一份集群映射下生成文件和日志布局。
void MDCache::init_layouts()
{
  default_file_layout = gen_default_file_layout(*(mds->mdsmap));
  default_log_layout = gen_default_log_layout(*(mds->mdsmap));
}

// 填充尚未挂入目录树的系统 inode，缓存登记由调用者负责。
void MDCache::create_unlinked_system_inode(CInode *in, inodeno_t ino, int mode) const
{
  auto _inode = in->_get_inode();
  _inode->ino = ino;
  // 系统对象和扩展属性从首个有效版本开始，零仍可表示未加载。
  _inode->version = 1;
  _inode->xattr_version = 1;
  _inode->mode = 0500 | mode;
  _inode->size = 0;
  _inode->ctime = _inode->mtime = _inode->btime = ceph_clock_now();
  _inode->nlink = 1;
  // 无符号全一值表示目前没有指定截断目标。
  _inode->truncate_size = -1ull;
  _inode->change_attr = 0;
  _inode->export_pin = MDS_RANK_NONE;

  // FIPS zeroization audit 20191117: this memset is not security related.
  memset(&_inode->dir_layout, 0, sizeof(_inode->dir_layout));
  // 目录递归计数包含自身，普通文件则继承默认数据布局。
  if (_inode->is_dir()) {
    _inode->dir_layout.dl_dir_hash = g_conf()->mds_default_dir_hash;
    _inode->rstat.rsubdirs = 1; /* itself */
    _inode->rstat.rctime = in->get_inode()->ctime;
  } else {
    _inode->layout = default_file_layout;
    ++_inode->rstat.rfiles;
  }
  // 以初值作为已上报基准，后续只向父级传播差量。
  _inode->accounted_rstat = _inode->rstat;

  // 基础 inode 不靠父目录继承权威端和快照域。
  if (in->is_base()) {
    // 根直接归创建端，私有目录的权威编号从系统保留号反推。
    if (in->is_root())
      in->inode_auth = mds_authority_t(mds->get_nodeid(), CDIR_AUTH_UNKNOWN);
    else
      in->inode_auth = mds_authority_t(mds_rank_t(in->ino() - MDS_INO_MDSDIR_OFFSET), CDIR_AUTH_UNKNOWN);
    // 基础对象自行建立无父快照域，初始序号从一开始。
    in->open_snaprealm();  // empty snaprealm
    ceph_assert(!in->snaprealm->parent); // created its own
    in->snaprealm->srnode.seq = 1;
  }
}

// 初始化完成后才把系统对象发布到各缓存索引。
CInode *MDCache::create_system_inode(inodeno_t ino, int mode)
{
  dout(0) << "creating system inode with ino:" << ino << dendl;
  CInode *in = new CInode(this);
  create_unlinked_system_inode(in, ino, mode);
  add_inode(in);
  return in;
}

// 根目录额外采用配置的所有者和可继承的数据池布局。
CInode *MDCache::create_root_inode()
{
  CInode *in = create_system_inode(CEPH_INO_ROOT, S_IFDIR|0755);
  auto _inode = in->_get_inode();
  _inode->uid = g_conf()->mds_root_ino_uid;
  _inode->gid = g_conf()->mds_root_ino_gid;
  _inode->layout = default_file_layout;
  _inode->layout.pool_id = mds->mdsmap->get_first_data_pool();
  return in;
}

// 创建空文件系统时把根分片、根 inode 和反向路径分别纳入完成屏障。
void MDCache::create_empty_hierarchy(MDSGather *gather)
{
  // create root dir
  CInode *root = create_root_inode();

  // force empty root dir
  CDir *rootdir = root->get_or_open_dirfrag(this, frag_t());
  // 根分片没有上级可继承，需显式建立本地权威边界。
  adjust_subtree_auth(rootdir, mds->get_nodeid());   
  rootdir->dir_rep = CDir::REP_ALL;   //NONE;

  ceph_assert(rootdir->get_fnode()->accounted_fragstat == rootdir->get_fnode()->fragstat);
  ceph_assert(rootdir->get_fnode()->fragstat == root->get_inode()->dirstat);
  ceph_assert(rootdir->get_fnode()->accounted_rstat == rootdir->get_fnode()->rstat);
  /* Do no update rootdir rstat information of the fragment, rstat upkeep magic
   * assume version 0 is stale/invalid.
   */

  // 新建空目录已知没有遗漏项，可以直接标完整并分配提交版本。
  rootdir->mark_complete();
  rootdir->_get_fnode()->version = rootdir->pre_dirty();
  rootdir->mark_dirty(mds->mdlog->get_current_segment());
  // 为目录内容单独申请子回调，根 inode 写入完成不能替代它。
  rootdir->commit(0, gather->new_sub());

  root->store(gather->new_sub());
  // 新根的反向路径也要纳入本次创建的完成条件。
  root->mark_dirty_parent(mds->mdlog->get_current_segment(), true);
  root->store_backtrace(gather->new_sub());
}

// 为本 rank 创建私有目录以及各个暂存失去原名的 inode 的目录。
void MDCache::create_mydir_hierarchy(MDSGather *gather)
{
  // create mds dir
  CInode *my = create_system_inode(MDS_INO_MDSDIR(mds->get_nodeid()), S_IFDIR);

  CDir *mydir = my->get_or_open_dirfrag(this, frag_t());
  auto mydir_fnode = mydir->_get_fnode();

  adjust_subtree_auth(mydir, mds->get_nodeid());   

  auto&& ls = mds->mdlog->get_current_segment();

  // stray dir
  // 按固定槽位创建各自独立的回收目录，后续可轮换使用。
  for (int i = 0; i < NUM_STRAY; ++i) {
    CInode *stray = create_system_inode(MDS_INO_STRAY(mds->get_nodeid(), i), S_IFDIR);
    CDir *straydir = stray->get_or_open_dirfrag(this, frag_t());
    CachedStackStringStream css;
    *css << "stray" << i;
    // 先建立主链接，再把子目录统计计入私有目录分片。
    CDentry *sdn = mydir->add_primary_dentry(css->str(), stray, "");
    sdn->_mark_dirty(mds->mdlog->get_current_segment());

    stray->_get_inode()->dirstat = straydir->get_fnode()->fragstat;

    mydir_fnode->rstat.add(stray->get_inode()->rstat);
    mydir_fnode->fragstat.nsubdirs++;
    // save them
    straydir->mark_complete();
    straydir->_get_fnode()->version = straydir->pre_dirty();
    straydir->mark_dirty(ls);
    // 分片内容和指向私有目录的反向路径各自等待写入完成。
    straydir->commit(0, gather->new_sub());
    stray->mark_dirty_parent(ls, true);
    stray->store_backtrace(gather->new_sub());
  }

  // 新层次没有尚待上推的统计差量，当前值同时作为入账值。
  mydir_fnode->accounted_fragstat = mydir->get_fnode()->fragstat;
  mydir_fnode->accounted_rstat = mydir->get_fnode()->rstat;

  auto inode = myin->_get_inode();
  inode->dirstat = mydir->get_fnode()->fragstat;
  inode->rstat = mydir->get_fnode()->rstat;
  // 分片只统计目录之下的内容，汇总到 inode 时还要加上目录自身。
  ++inode->rstat.rsubdirs;
  inode->accounted_rstat = inode->rstat;

  mydir->mark_complete();
  mydir_fnode->version = mydir->pre_dirty();
  mydir->mark_dirty(ls);
  mydir->commit(0, gather->new_sub());

  myin->store(gather->new_sub());
}

// 系统文件的日志回调保留应用变更和通知调用方所需的状态。
struct C_MDC_CreateSystemFile : public MDCacheLogContext {
  // 保持父目录投影及其写锁直到回调执行。
  MutationRef mut;
  // 通过预留的目录项找到新链接的 inode。
  CDentry *dn;
  // 记录为目录项预分配的脏版本。
  version_t dpv;
  // 在应用投影和清锁之后通知上层继续。
  MDSContext *fin;
  C_MDC_CreateSystemFile(MDCache *c, MutationRef& mu, CDentry *d, version_t v, MDSContext *f) :
    MDCacheLogContext(c), mut(mu), dn(d), dpv(v), fin(f) {}
  // 日志框架调用完成方法后，仍需由缓存落实目录项和父目录变更。
  void finish(int r) override {
    mdcache->_create_system_file_finish(mut, dn, dpv, fin);
  }
};

// 先投影新链接并写入日志，完成回调再让链接生效。
void MDCache::_create_system_file(CDir *dir, std::string_view name, CInode *in, MDSContext *fin)
{
  dout(10) << "_create_system_file " << name << " in " << *dir << dendl;
  // 先占住名称，避免把尚未提交的链接当作当前值。
  CDentry *dn = dir->add_null_dentry(name);

  dn->push_projected_linkage(in);
  version_t dpv = dn->pre_dirty();
  
  CDir *mdir = 0;
  auto inode = in->_get_inode();
  if (in->is_dir()) {
    inode->rstat.rsubdirs = 1;

    // 新建目录的根分片从已知为空的完整状态开始。
    mdir = in->get_or_open_dirfrag(this, frag_t());
    mdir->mark_complete();
    mdir->_get_fnode()->version = mdir->pre_dirty();
  } else {
    inode->rstat.rfiles = 1;
  }

  inode->version = dn->pre_dirty();
  
  SnapRealm *realm = dir->get_inode()->find_snaprealm();
  // 新链接从已有快照之后开始可见。
  dn->first = in->first = realm->get_newest_seq() + 1;

  MutationRef mut(new MutationImpl());

  // force some locks.  hacky.
  // 父目录的直接统计与递归统计分别由文件锁和嵌套统计锁覆盖。
  mds->locker->wrlock_force(&dir->inode->filelock, mut);
  mds->locker->wrlock_force(&dir->inode->nestlock, mut);

  // 把锁覆盖的变更归入当前日志段，完成时沿用同一段标脏。
  mut->ls = mds->mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mds->mdlog, "create system file");

  // 普通系统对象随主目录项记录，私有基础目录另记根对象和远程链接。
  if (!in->is_mdsdir()) {
    predirty_journal_parents(mut, &le->metablob, in, dir, PREDIRTY_PRIMARY|PREDIRTY_DIR, 1);
    le->metablob.add_primary_dentry(dn, in, true);
  } else {
    predirty_journal_parents(mut, &le->metablob, in, dir, PREDIRTY_DIR, 1);
    // 私有基础对象独立记账，名称以远程链接形式进入父目录记录。
    journal_dirty_inode(mut.get(), &le->metablob, in);
    dn->push_projected_linkage(in->ino(), in->d_type());
    le->metablob.add_remote_dentry(dn, true, in->ino(), in->d_type());
    le->metablob.add_root(true, in);
  }
  if (mdir)
    le->metablob.add_new_dir(mdir); // dirty AND complete AND new

  // 将变更和完成通知一起交给日志，主动刷新以推动启动流程。
  mds->mdlog->submit_entry(le, new C_MDC_CreateSystemFile(this, mut, dn, dpv, fin));
  mds->mdlog->flush();
}

// 日志完成后依次落实链接、登记脏对象、应用父级变更并交还锁。
void MDCache::_create_system_file_finish(MutationRef& mut, CDentry *dn, version_t dpv, MDSContext *fin)
{
  dout(10) << "_create_system_file_finish " << *dn << dendl;
  
  // 先弹出本次链接投影，才能通过当前链接取得新对象。
  dn->pop_projected_linkage();
  dn->mark_dirty(dpv, mut->ls);

  CInode *in = dn->get_linkage()->get_inode();
  in->mark_dirty(mut->ls);

  if (in->is_dir()) {
    CDir *dir = in->get_dirfrag(frag_t());
    ceph_assert(dir);
    dir->mark_dirty(mut->ls);
    // 新目录分片还需登记为新建对象，供日志段后续提交。
    dir->mark_new(mut->ls);
  }

  // 应用父级投影后再交还写锁，避免下一修改者读到旧统计。
  mut->apply();
  mds->locker->drop_locks(mut.get());
  mut->cleanup();

  // 此时重入打开流程才能看到已应用的目录项。
  fin->complete(0);

  //if (dir && MDS_INO_IS_MDSDIR(in->ino()))
  //migrator->export_dir(dir, (int)in->ino() - MDS_INO_MDSDIR_OFFSET);
}



// 打开系统层次的任一异步步骤完成后，从根重新检查尚缺的部分。
struct C_MDS_RetryOpenRoot : public MDSInternalContext {
  // 打开流程以缓存中的根和私有目录指针记录进度，回调只需保留缓存入口。
  MDCache *cache;
  explicit C_MDS_RetryOpenRoot(MDCache *c) : MDSInternalContext(c->mds), cache(c) {}
  void finish(int r) override {
    if (r < 0) {
      // If we can't open root, something disastrous has happened: mark
      // this rank damaged for operator intervention.  Note that
      // it is not okay to call suicide() here because we are in
      // a Finisher callback.
      // 必需的系统对象读取失败时将本 rank 标为损坏。
      cache->mds->damaged();
      ceph_abort();  // damaged should never return
    } else {
      cache->open_root();
    }
  }
};

// 根权威端读取持久化 inode，其他 rank 向根权威端发现副本。
void MDCache::open_root_inode(MDSContext *c)
{
  if (mds->get_nodeid() == mds->mdsmap->get_root()) {
    CInode *in;
    in = create_system_inode(CEPH_INO_ROOT, S_IFDIR|0755);  // initially inaccurate!
    if (mds->is_starting()) {
      // 启动阶段顺序读取根属性和分片，避免尚未取得属性就初始化分片。
      in->fetch(
          new MDSInternalContextWrapper(mds,
            new LambdaContext([this, c](int r) {
              // 先传递 inode 读取错误，避免给占位对象建立分片。
              if (r < 0) {
                c->complete(r);
                return;
              }
              CDir *rootdir = root->get_or_open_dirfrag(this, frag_t());
              ceph_assert(rootdir);
              adjust_subtree_auth(rootdir, mds->get_nodeid());
              rootdir->fetch(c);
            })
          )
        );
    } else {
      in->fetch(c);
    }
  } else {
    // 其他 rank 从映射指定的根权威端获得基础对象。
    discover_base_ino(CEPH_INO_ROOT, c, mds->mdsmap->get_root());
  }
}

// 用本 rank 的保留编号建立占位对象后读取真实属性。
void MDCache::open_mydir_inode(MDSContext *c)
{
  CInode *in = create_system_inode(MDS_INO_MDSDIR(mds->get_nodeid()), S_IFDIR|0755);  // initially inaccurate!
  in->fetch(c);
}

// 私有目录 inode 就绪后才能确定分片权威并读取目录内容。
void MDCache::open_mydir_frag(MDSContext *c)
{
  open_mydir_inode(
      new MDSInternalContextWrapper(mds,
	new LambdaContext([this, c](int r) {
	    if (r < 0) {
	      c->complete(r);
	      return;
	    }
	    CDir *mydir = myin->get_or_open_dirfrag(this, frag_t());
	    ceph_assert(mydir);
	    adjust_subtree_auth(mydir, mds->get_nodeid());
	    mydir->fetch(c);
	  })
	)
      );
}

// 每次只发起当前缺少的步骤，回调重入时重新检查缓存。
void MDCache::open_root()
{
  dout(10) << "open_root" << dendl;

  if (!root) {
    open_root_inode(new C_MDS_RetryOpenRoot(this));
    return;
  }
  if (mds->get_nodeid() == mds->mdsmap->get_root()) {
    ceph_assert(root->is_auth());  
    CDir *rootdir = root->get_or_open_dirfrag(this, frag_t());
    ceph_assert(rootdir);
    if (!rootdir->is_subtree_root())
      adjust_subtree_auth(rootdir, mds->get_nodeid());   
    // 本地权威分片必须完整，远端分片只需取得副本。
    if (!rootdir->is_complete()) {
      rootdir->fetch(new C_MDS_RetryOpenRoot(this));
      return;
    }
  } else {
    ceph_assert(!root->is_auth());
    CDir *rootdir = root->get_dirfrag(frag_t());
    if (!rootdir) {
      open_remote_dirfrag(root, frag_t(), new C_MDS_RetryOpenRoot(this));
      return;
    }    
  }

  // 根分片准备完毕后再检查本 rank 的私有目录。
  if (!myin) {
    CInode *in = create_system_inode(MDS_INO_MDSDIR(mds->get_nodeid()), S_IFDIR|0755);  // initially inaccurate!
    in->fetch(new C_MDS_RetryOpenRoot(this));
    return;
  }
  CDir *mydir = myin->get_or_open_dirfrag(this, frag_t());
  ceph_assert(mydir);
  adjust_subtree_auth(mydir, mds->get_nodeid());

  populate_mydir();
}

// 轮换暂存目录时避开正在分裂、合并或仍在排队的目录。
void MDCache::advance_stray() {
  // check whether the directory has been fragmented
  if (stray_fragmenting_index >= 0) {
    auto&& dfs = strays[stray_fragmenting_index]->get_dirfrags();
    bool any_fragmenting = false;
    for (const auto& dir : dfs) {
      // 既要检查已经置位的分片操作，也要检查均衡器中尚未执行的任务。
      if (dir->state_test(CDir::STATE_FRAGMENTING) ||
	  mds->balancer->is_fragment_pending(dir->dirfrag())) {
	any_fragmenting = true;
	break;
      }
    }
    if (!any_fragmenting)
      stray_fragmenting_index = -1;
  }

  for (int i = 1; i < NUM_STRAY; i++){
    stray_index = (stray_index + i) % NUM_STRAY;
    if (stray_index != stray_fragmenting_index)
      break;
  }

  // 缓存开放后才为后续轮换预先安排另一个目录的分片调整。
  if (stray_fragmenting_index == -1 && is_open()) {
    // Fragment later stray dir in advance. We don't choose past
    // stray dir because in-flight requests may still use it.
    stray_fragmenting_index = (stray_index + 3) % NUM_STRAY;
    auto&& dfs = strays[stray_fragmenting_index]->get_dirfrags();
    bool any_fragmenting = false;
    for (const auto& dir : dfs) {
      // 分裂优先于合并，本轮只为该分片提交一种调整。
      if (dir->should_split()) {
	mds->balancer->queue_split(dir, true);
	any_fragmenting = true;
      } else if (dir->should_merge()) {
	mds->balancer->queue_merge(dir);
	any_fragmenting = true;
      }
    }
    if (!any_fragmenting)
      stray_fragmenting_index = -1;
  }

  dout(10) << "advance_stray to index " << stray_index
	   << " fragmenting index " << stray_fragmenting_index << dendl;
}

// 补齐私有目录及各暂存分片后，才放行等待缓存开放的请求。
void MDCache::populate_mydir()
{
  ceph_assert(myin);
  CDir *mydir = myin->get_or_open_dirfrag(this, frag_t());
  ceph_assert(mydir);

  dout(10) << "populate_mydir " << *mydir << dendl;

  // 完整读取私有目录后才能判断哪些系统名称确实需要补建。
  if (!mydir->is_complete()) {
    mydir->fetch(new C_MDS_RetryOpenRoot(this));
    return;
  }

  // 版本仍为零且读取失败时重新建立可提交的私有目录分片。
  if (mydir->get_version() == 0 && mydir->state_test(CDir::STATE_BADFRAG)) {
    // A missing dirfrag, we will recreate it.  Before that, we must dirty
    // it before dirtying any of the strays we create within it.
    mds->clog->warn() << "fragment " << mydir->dirfrag() << " was unreadable, "
      "recreating it now";
    auto&& ls = mds->mdlog->get_current_segment();
    mydir->state_clear(CDir::STATE_BADFRAG);
    mydir->mark_complete();
    mydir->_get_fnode()->version = mydir->pre_dirty();
    mydir->mark_dirty(ls);
  }

  // open or create stray
  uint64_t num_strays = 0;
  for (int i = 0; i < NUM_STRAY; ++i) {
    CachedStackStringStream css;
    *css << "stray" << i;
    CDentry *straydn = mydir->lookup(css->str());

    // allow for older fs's with stray instead of stray0
    // 兼容旧布局中首个暂存目录不带编号的名称。
    if (straydn == NULL && i == 0)
      straydn = mydir->lookup("stray");

    if (!straydn || !straydn->get_linkage()->get_inode()) {
      // 一次补建一个缺失目录，等日志回调重入再继续扫描。
      _create_system_file(mydir, css->strv(), create_system_inode(MDS_INO_STRAY(mds->get_nodeid(), i), S_IFDIR),
			  new C_MDS_RetryOpenRoot(this));
      return;
    }
    ceph_assert(straydn);
    ceph_assert(strays[i]);
    // we make multiple passes through this method; make sure we only pin each stray once.
    // 重入时避免重复固定 inode 和它的目录分片。
    if (!strays[i]->state_test(CInode::STATE_STRAYPINNED)) {
      strays[i]->get(CInode::PIN_STRAY);
      strays[i]->state_set(CInode::STATE_STRAYPINNED);
      strays[i]->get_stickydirs();
    }
    dout(20) << " stray num " << i << " is " << *strays[i] << dendl;

    // open all frags
    frag_vec_t leaves;
    // 分裂后的暂存目录可能有多个叶子，逐片读取已存储的条目数。
    strays[i]->dirfragtree.get_leaves(leaves);
    for (const auto& leaf : leaves) {
      CDir *dir = strays[i]->get_dirfrag(leaf);
      if (!dir) {
	dir = strays[i]->get_or_open_dirfrag(this, leaf);
      }

      // DamageTable applies special handling to strays: it will
      // have damaged() us out if one is damaged.
      ceph_assert(!dir->state_test(CDir::STATE_BADFRAG));

      if (dir->get_version() == 0) {
        // 只需读出分片头来统计规模，后续扫描再处理具体目录项。
        dir->fetch_keys({}, new C_MDS_RetryOpenRoot(this));
        return;
      }

      if (dir->get_frag_size() > 0)
	num_strays += dir->get_frag_size();
    }
  }

  // okay!
  dout(10) << "populate_mydir done" << dendl;
  ceph_assert(!open);    
  // 发布开放状态后排队唤醒等待者，并用累计数量启动清理。
  open = true;
  mds->queue_waiters(waiting_for_open);

  stray_manager.set_num_strays(num_strays);
  stray_manager.activate();

  scan_stray_dir();
}

// 从保留编号取出所属 rank，向它请求私有目录副本。
void MDCache::open_foreign_mdsdir(inodeno_t ino, MDSContext *fin)
{
  discover_base_ino(ino, fin, mds_rank_t(ino & (MAX_MDS-1)));
}

// 按待暂存 inode 的目标名称选分片，避免分裂后仍使用根分片。
CDir *MDCache::get_stray_dir(CInode *in)
{
  string straydname;
  in->name_stray_dentry(straydname);

  CInode *strayi = get_stray();
  ceph_assert(strayi);
  frag_t fg = strayi->pick_dirfrag(straydname);
  CDir *straydir = strayi->get_dirfrag(fg);
  ceph_assert(straydir);
  return straydir;
}

// 对象描述先按 inode 号寻址，否则用分片及可选名称区分目录和目录项。
MDSCacheObject *MDCache::get_object(const MDSCacheObjectInfo &info)
{
  // inode?
  if (info.ino) 
    return get_inode(info.ino, info.snapid);

  // dir or dentry.
  CDir *dir = get_dirfrag(info.dirfrag);
  if (!dir) return 0;
    
  if (info.dname.length()) 
    return dir->lookup(info.dname, info.snapid);
  else
    return dir;
}


// ====================================================================
// consistent hash ring

/*
 * hashing implementation based on Lamping and Veach's Jump Consistent Hash: https://arxiv.org/pdf/1406.2294.pdf
*/
// 将 inode 和可选分片映射到配置的 rank 范围。
mds_rank_t MDCache::hash_into_rank_bucket(inodeno_t ino, frag_t fg)
{
  const mds_rank_t max_mds = mds->mdsmap->get_max_mds();
  // 没有可用桶时返回无目标哨兵。
  if (max_mds == 0)
    return MDS_RANK_NONE;
  // 先散列 inode，非根分片再混入分片值以分散同一目录的负载。
  uint64_t hash = rjhash64(ino);
  if (fg)
    hash = rjhash64(hash + rjhash64(fg.value()));

  int64_t b = -1, j = 0;
  // 每轮跳到下一个候选桶，越界前的最后一个桶就是目标。
  while (j < max_mds) {
    b = j;
    hash = hash*2862933555777941757ULL + 1;
    j = (b + 1) * (double(1LL << 31) / double((hash >> 33) + 1));
  }
  // verify bounds before returning
  auto result = mds_rank_t(b);
  ceph_assert(result >= 0 && result < max_mds);
  return result;
}


// ====================================================================
// subtree management

/*
 * adjust the dir_auth of a subtree.
 * merge with parent and/or child subtrees, if is it appropriate.
 * merge can ONLY happen if both parent and child have unambiguous auth.
 */
// 更改权威归属时同步维护子树根的固定引用和直属边界集合。
void MDCache::adjust_subtree_auth(CDir *dir, mds_authority_t auth, bool adjust_pop)
{
  dout(7) << "adjust_subtree_auth " << dir->get_dir_auth() << " -> " << auth
	  << " on " << *dir << dendl;

  show_subtrees();

  CDir *root;
  // 基础目录没有上级子树，首次登记时自行成为根。
  if (dir->inode->is_base()) {
    root = dir;  // bootstrap hack.
    if (subtrees.count(root) == 0) {
      subtrees[root];
      root->get(CDir::PIN_SUBTREE);
    }
  } else {
    root = get_subtree_root(dir);  // subtree root
  }
  ceph_assert(root);
  ceph_assert(subtrees.count(root));
  dout(7) << " current root is " << *root << dendl;

  // 已经是子树根时仅需更新显式归属，无需再增加固定引用。
  if (root == dir) {
    // i am already a subtree.
    dir->set_dir_auth(auth);
  } else {
    // i am a new subtree.
    dout(10) << "  new subtree at " << *dir << dendl;
    ceph_assert(subtrees.count(dir) == 0);
    subtrees[dir];      // create empty subtree bounds list for me.
    // 独立边界由子树表固定，防止普通缓存淘汰破坏归属关系。
    dir->get(CDir::PIN_SUBTREE);

    // set dir_auth
    dir->set_dir_auth(auth);
    
    // move items nested beneath me, under me.
    auto p = subtrees[root].begin();
    while (p != subtrees[root].end()) {
      // 新根以下原先直属旧根的边界要改挂到新根。
      if (get_subtree_root((*p)->get_parent_dir()) == dir) {
	// move under me
	dout(10) << "  claiming child bound " << **p << dendl;
	subtrees[dir].insert(*p); 
	p = subtrees[root].erase(p);
      } else
	++p;
    }
    
    // i am a bound of the parent subtree.
    // 原根现在只把新根视作直属下界，移走的更深边界由新根管理。
    subtrees[root].insert(dir); 

    // i am now the subtree root.
    root = dir;

    // adjust recursive pop counters
    // 独立为本地权威子树后，从原祖先链扣除已单独统计的热度。
    if (adjust_pop && dir->is_auth()) {
      CDir *p = dir->get_parent_dir();
      while (p) {
	p->pop_auth_subtree.sub(dir->pop_auth_subtree);
	if (p->is_subtree_root()) break;
	p = p->inode->get_parent_dir();
      }
    }
  }

  show_subtrees();
}


// 先尝试合并本根，再检查原有下界是否也能并入父树。
void MDCache::try_subtree_merge(CDir *dir)
{
  dout(7) << "try_subtree_merge " << *dir << dendl;
  // record my old bounds
  // 合并会改写边界表，保留操作前的下界供第二轮遍历。
  auto oldbounds = subtrees.at(dir);

  set<CInode*> to_eval;
  // try merge at my root
  try_subtree_merge_at(dir, &to_eval);

  // try merge at my old bounds
  for (auto bound : oldbounds)
    try_subtree_merge_at(bound, &to_eval);

  // 重放和恢复裁决期间暂不依据中间边界触发锁状态转换。
  if (!(mds->is_any_replay() || mds->is_resolve())) {
    for(auto in : to_eval)
      eval_subtree_root(in);
  }
}

// 仅在上级权威一致且没有独立边界约束时撤销子树根。
void MDCache::try_subtree_merge_at(CDir *dir, set<CInode*> *to_eval, bool adjust_pop)
{
  dout(10) << "try_subtree_merge_at " << *dir << dendl;

  // 双重权威、导出边界和辅助子树仍需保留独立身份。
  if (dir->dir_auth.second != CDIR_AUTH_UNKNOWN ||
      dir->state_test(CDir::STATE_EXPORTBOUND) ||
      dir->state_test(CDir::STATE_AUXSUBTREE))
    return;

  auto it = subtrees.find(dir);
  ceph_assert(it != subtrees.end());

  // merge with parent?
  CDir *parent = dir;  
  if (!dir->inode->is_base())
    parent = get_subtree_root(dir->get_parent_dir());
  
  if (parent != dir &&				// we have a parent,
      parent->dir_auth == dir->dir_auth) {	// auth matches,
    // merge with parent.
    dout(10) << "  subtree merge at " << *dir << dendl;
    // 恢复继承权威，同时将全部下界交还父树。
    dir->set_dir_auth(CDIR_AUTH_DEFAULT);
    
    // move our bounds under the parent
    subtrees[parent].insert(it->second.begin(), it->second.end());
    
    // we are no longer a subtree or bound
    // 下界已经转交父树，可以解除旧根固定并清除两侧索引。
    dir->put(CDir::PIN_SUBTREE);
    subtrees.erase(it);
    subtrees[parent].erase(dir);

    // adjust popularity?
    // 热度重新沿父链累计到最近的子树根为止。
    if (adjust_pop && dir->is_auth()) {
      CDir *cur = dir;
      CDir *p = dir->get_parent_dir();
      while (p) {
	p->pop_auth_subtree.add(dir->pop_auth_subtree);
	p->pop_lru_subdirs.push_front(&cur->get_inode()->item_pop_lru);
	if (p->is_subtree_root()) break;
	cur = p;
	p = p->inode->get_parent_dir();
      }
    }

    if (to_eval && dir->get_inode()->is_auth())
      to_eval->insert(dir->get_inode());

    show_subtrees(15);
  }
}

// 边界消失后由锁管理器重估文件和递归统计锁。
void MDCache::eval_subtree_root(CInode *diri)
{
  // evaluate subtree inode filelock?
  //  (we should scatter the filelock on subtree bounds)
  ceph_assert(diri->is_auth());
  mds->locker->try_eval(diri, CEPH_LOCK_IFILE | CEPH_LOCK_INEST);
}


// 按指定下界重划权威范围，范围之外继续沿用原归属。
void MDCache::adjust_bounded_subtree_auth(CDir *dir, const set<CDir*>& bounds, mds_authority_t auth)
{
  dout(7) << "adjust_bounded_subtree_auth " << dir->get_dir_auth() << " -> " << auth
	  << " on " << *dir
	  << " bounds " << bounds
	  << dendl;

  show_subtrees();

  CDir *root;
  if (dir->ino() == CEPH_INO_ROOT) {
    root = dir;  // bootstrap hack.
    if (subtrees.count(root) == 0) {
      subtrees[root];
      root->get(CDir::PIN_SUBTREE);
    }
  } else {
    root = get_subtree_root(dir);  // subtree root
  }
  ceph_assert(root);
  ceph_assert(subtrees.count(root));
  dout(7) << " current root is " << *root << dendl;

  // 改写根之前保存旧权威，供新切出的下界使用。
  mds_authority_t oldauth = dir->authority();

  if (root == dir) {
    // i am already a subtree.
    dir->set_dir_auth(auth);
  } else {
    // i am a new subtree.
    dout(10) << "  new subtree at " << *dir << dendl;
    ceph_assert(subtrees.count(dir) == 0);
    subtrees[dir];      // create empty subtree bounds list for me.
    dir->get(CDir::PIN_SUBTREE);
    
    // set dir_auth
    dir->set_dir_auth(auth);
    
    // move items nested beneath me, under me.
    auto p = subtrees[root].begin();
    while (p != subtrees[root].end()) {
      if (get_subtree_root((*p)->get_parent_dir()) == dir) {
	// move under me
	dout(10) << "  claiming child bound " << **p << dendl;
	subtrees[dir].insert(*p); 
	p = subtrees[root].erase(p);
      } else
	++p;
    }
    
    // i am a bound of the parent subtree.
    subtrees[root].insert(dir); 

    // i am now the subtree root.
    root = dir;
  }

  set<CInode*> to_eval;

  // verify/adjust bounds.
  // - these may be new, or
  // - beneath existing ambiguous bounds (which will be collapsed),
  // - but NOT beneath unambiguous bounds.
  for (const auto& bound : bounds) {
    // new bound?
    if (subtrees[dir].count(bound) == 0) {
      if (get_subtree_root(bound) == dir) {
	dout(10) << "  new bound " << *bound << ", adjusting auth back to old " << oldauth << dendl;
	// 本来与新根同属一树的目标下界需重新声明旧权威。
	adjust_subtree_auth(bound, oldauth);       // otherwise, adjust at bound.
      }
      else {
	dout(10) << "  want bound " << *bound << dendl;
	CDir *t = get_subtree_root(bound->get_parent_dir());
	if (subtrees[t].count(bound) == 0) {
	  ceph_assert(t != dir);
	  dout(10) << "  new bound " << *bound << dendl;
	  adjust_subtree_auth(bound, t->authority());
	}
	// make sure it's nested beneath ambiguous subtree(s)
	// 从上往下吸收中间子树，直到目标下界直接挂在新根下。
	while (1) {
	  while (subtrees[dir].count(t) == 0)
	    t = get_subtree_root(t->get_parent_dir());
	  dout(10) << "  swallowing intervening subtree at " << *t << dendl;
	  adjust_subtree_auth(t, auth);
	  try_subtree_merge_at(t, &to_eval);
	  t = get_subtree_root(bound->get_parent_dir());
	  if (t == dir) break;
	}
      }
    }
    else {
      dout(10) << "  already have bound " << *bound << dendl;
    }
  }
  // merge stray bounds?
  while (!subtrees[dir].empty()) {
    // 每轮合并可能暴露更深的下界，因此遍历副本并检查是否还有进展。
    const auto copy = subtrees[dir];
    for (auto p = copy.begin(); p != copy.end(); ++p) {
      if (bounds.count(*p) == 0) {
	CDir *stray = *p;
	dout(10) << "  swallowing extra subtree at " << *stray << dendl;
	adjust_subtree_auth(stray, auth);
	try_subtree_merge_at(stray, &to_eval);
      }
    }
    // swallowing subtree may add new subtree bounds
    // 若本轮没有边界可以合并就停止，避免在不可合并的下界上空转。
    if (copy == subtrees[dir])
      break;
  }

  // bound should now match.
  verify_subtree_bounds(dir, bounds);

  show_subtrees();

  if (!(mds->is_any_replay() || mds->is_resolve())) {
    for(auto in : to_eval)
      eval_subtree_root(in);
  }
}


/*
 * return a set of CDir*'s that correspond to the given bound set.  Only adjust
 * fragmentation as necessary to get an equivalent bounding set.  That is, only
 * split if one of our frags spans the provided bounding set.  Never merge.
 */
// 将传入的分片范围转换为本地可表示的子树下界。
void MDCache::get_force_dirfrag_bound_set(const vector<dirfrag_t>& dfs, set<CDir*>& bounds)
{
  dout(10) << "get_force_dirfrag_bound_set " << dfs << dendl;

  // sort by ino
  map<inodeno_t, fragset_t> byino;
  for (auto& frag : dfs) {
    byino[frag.ino].insert_raw(frag.frag);
  }
  dout(10) << " by ino: " << byino << dendl;

  for (auto p = byino.begin(); p != byino.end(); ++p) {
    // 同一 inode 的相邻范围先简化，避免按重复片段多次切分。
    p->second.simplify();
    CInode *diri = get_inode(p->first);
    if (!diri)
      continue;
    dout(10) << " checking fragset " << p->second.get() << " on " << *diri << dendl;

    // 临时分片树描述目标切分，便于识别本地粗分片中应留在边界外的部分。
    fragtree_t tmpdft;
    for (auto q = p->second.begin(); q != p->second.end(); ++q)
      tmpdft.force_to_leaf(g_ceph_context, *q);

    for (const auto& fg : p->second) {
      frag_vec_t leaves;
      diri->dirfragtree.get_leaves_under(fg, leaves);
      if (leaves.empty()) {
	frag_t approx_fg = diri->dirfragtree[fg.value()];
        frag_vec_t approx_leaves;
	tmpdft.get_leaves_under(approx_fg, approx_leaves);
	for (const auto& leaf : approx_leaves) {
	  if (p->second.get().count(leaf) == 0) {
	    // not bound, so the resolve message is from auth MDS of the dirfrag
	    force_dir_fragment(diri, leaf);
	  }
	}
      }

      auto&& [complete, sibs] = diri->get_dirfrags_under(fg);
      for (const auto& sib : sibs)
	bounds.insert(sib);
    }
  }
}

// 先对齐分片粒度，再按实际目录对象调整权威。
void MDCache::adjust_bounded_subtree_auth(CDir *dir, const vector<dirfrag_t>& bound_dfs, const mds_authority_t &auth)
{
  dout(7) << "adjust_bounded_subtree_auth " << dir->get_dir_auth() << " -> " << auth
	  << " on " << *dir << " bound_dfs " << bound_dfs << dendl;

  set<CDir*> bounds;
  get_force_dirfrag_bound_set(bound_dfs, bounds);
  adjust_bounded_subtree_auth(dir, bounds, auth);
}

// 按 inode 合并范围，只收集本地已有的叶分片。
void MDCache::map_dirfrag_set(const list<dirfrag_t>& dfs, set<CDir*>& result)
{
  dout(10) << "map_dirfrag_set " << dfs << dendl;

  // group by inode
  map<inodeno_t, fragset_t> ino_fragset;
  for (const auto &df : dfs) {
    ino_fragset[df.ino].insert_raw(df.frag);
  }
  // get frags
  for (auto p = ino_fragset.begin();
       p != ino_fragset.end();
       ++p) {
    p->second.simplify();
    CInode *in = get_inode(p->first);
    if (!in)
      continue;

    frag_vec_t fgs;
    for (const auto& fg : p->second) {
      in->dirfragtree.get_leaves_under(fg, fgs);
    }

    dout(15) << "map_dirfrag_set " << p->second << " -> " << fgs
	     << " on " << *in << dendl;

    for (const auto& fg : fgs) {
      CDir *dir = in->get_dirfrag(fg);
      if (dir)
	result.insert(dir);
    }
  }
}



// 沿当前主链接寻找最近的显式权威边界。
CDir *MDCache::get_subtree_root(CDir *dir)
{
  // find the underlying dir that delegates (or is about to delegate) auth
  while (true) {
    if (dir->is_subtree_root()) 
      return dir;
    dir = dir->get_inode()->get_parent_dir();
    if (!dir) 
      return 0;             // none
  }
}

// 沿投影父链查找，能看到尚未应用的重命名目标。
CDir *MDCache::get_projected_subtree_root(CDir *dir)
{
  // find the underlying dir that delegates (or is about to delegate) auth
  while (true) {
    if (dir->is_subtree_root()) 
      return dir;
    dir = dir->get_inode()->get_projected_parent_dir();
    if (!dir) 
      return 0;             // none
  }
}

// 删除根记录时同步撤销固定引用和父树中的下界记录。
void MDCache::remove_subtree(CDir *dir)
{
  dout(10) << "remove_subtree " << *dir << dendl;
  auto it = subtrees.find(dir);
  ceph_assert(it != subtrees.end());
  subtrees.erase(it);
  dir->put(CDir::PIN_SUBTREE);
  // 只有存在父目录的根才在上级边界表中占有位置。
  if (dir->get_parent_dir()) {
    CDir *p = get_subtree_root(dir->get_parent_dir());
    auto it = subtrees.find(p);
    ceph_assert(it != subtrees.end());
    auto count = it->second.erase(dir);
    ceph_assert(count == 1);
  }
}

// 复制直属边界，调用者可在后续调整子树时继续使用。
void MDCache::get_subtree_bounds(CDir *dir, set<CDir*>& bounds)
{
  ceph_assert(subtrees.count(dir));
  bounds = subtrees[dir];
}

// 模拟切出新根，筛出父链经过该目录的现有下界。
void MDCache::get_wouldbe_subtree_bounds(CDir *dir, set<CDir*>& bounds)
{
  if (subtrees.count(dir)) {
    // just copy them, dir is a subtree.
    get_subtree_bounds(dir, bounds);
  } else {
    // find them
    CDir *root = get_subtree_root(dir);
    for (auto p = subtrees[root].begin();
	 p != subtrees[root].end();
	 ++p) {
      CDir *t = *p;
      while (t != root) {
	t = t->get_parent_dir();
	ceph_assert(t);
	if (t == dir) {
	  bounds.insert(*p);
	  continue;
	}
      }
    }
  }
}

// 对已解析的目录对象要求实际边界集合完全吻合。
void MDCache::verify_subtree_bounds(CDir *dir, const set<CDir*>& bounds)
{
  // for debugging only.
  ceph_assert(subtrees.count(dir));
  if (bounds != subtrees[dir]) {
    dout(0) << "verify_subtree_bounds failed" << dendl;
    set<CDir*> b = bounds;
    for (auto &cd : subtrees[dir]) {
      if (bounds.count(cd)) {
	b.erase(cd);
	continue;
      }
      dout(0) << "  missing bound " << *cd << dendl;
    }
    for (const auto &cd : b)
      dout(0) << "    extra bound " << *cd << dendl;
  }
  ceph_assert(bounds == subtrees[dir]);
}

// 按分片编号核对时只检查能在本地解析的下界。
void MDCache::verify_subtree_bounds(CDir *dir, const list<dirfrag_t>& bounds)
{
  // for debugging only.
  ceph_assert(subtrees.count(dir));

  // make sure that any bounds i do have are properly noted as such.
  int failed = 0;
  for (const auto &fg : bounds) {
    CDir *bd = get_dirfrag(fg);
    if (!bd) continue;
    if (subtrees[dir].count(bd) == 0) {
      dout(0) << "verify_subtree_bounds failed: extra bound " << *bd << dendl;
      failed++;
    }
  }
  ceph_assert(failed == 0);
}

// 按投影顺序保存旧、新父目录，允许同一目录连续改名。
void MDCache::project_subtree_rename(CInode *diri, CDir *olddir, CDir *newdir)
{
  dout(10) << "project_subtree_rename " << *diri << " from " << *olddir
	   << " to " << *newdir << dendl;
  projected_subtree_renames[diri].push_back(pair<CDir*,CDir*>(olddir, newdir));
}

// 主链接改变后，按新父链修正冻结范围、子树边界和访问热度。
void MDCache::adjust_subtree_after_rename(CInode *diri, CDir *olddir, bool pop)
{
  dout(10) << "adjust_subtree_after_rename " << *diri << " from " << *olddir << dendl;

  CDir *newdir = diri->get_parent_dir();

  // 正常应用时只消费队首对应的那一次重命名。
  if (pop) {
    auto p = projected_subtree_renames.find(diri);
    ceph_assert(p != projected_subtree_renames.end());
    ceph_assert(!p->second.empty());
    ceph_assert(p->second.front().first == olddir);
    ceph_assert(p->second.front().second == newdir);
    // 队首旧父和新父均与当前变更吻合后才能出队。
    p->second.pop_front();
    if (p->second.empty())
      projected_subtree_renames.erase(p);
  }

  // adjust total auth pin of freezing subtree
  if (olddir != newdir) {
    auto&& dfls = diri->get_nested_dirfrags();
    for (const auto& dir : dfls)
      // 目录跨父移动时修正嵌套分片对应的冻结计数。
      olddir->adjust_freeze_after_rename(dir);
  }

  // adjust subtree
  // N.B. make sure subtree dirfrags are at the front of the list
  auto dfls = diri->get_subtree_dirfrags();
  diri->get_nested_dirfrags(dfls);
  for (const auto& dir : dfls) {
    dout(10) << "dirfrag " << *dir << dendl;
    CDir *oldparent = get_subtree_root(olddir);
    dout(10) << " old parent " << *oldparent << dendl;
    CDir *newparent = get_subtree_root(newdir);
    dout(10) << " new parent " << *newparent << dendl;

    auto& oldbounds = subtrees[oldparent];
    auto& newbounds = subtrees[newparent];

    if (olddir != newdir)
      mds->balancer->adjust_pop_for_rename(olddir, dir, false);

    if (oldparent == newparent) {
      dout(10) << "parent unchanged for " << *dir << " at " << *oldparent << dendl;
    } else if (dir->is_subtree_root()) {
      // children are fine.  change parent.
      dout(10) << "moving " << *dir << " from " << *oldparent << " to " << *newparent << dendl;
      {
        // 移动独立子树只需更换上级边界，再判断能否合并。
        auto n = oldbounds.erase(dir);
        ceph_assert(n == 1);
      }
      newbounds.insert(dir);
      // caller is responsible for 'eval diri'
      try_subtree_merge_at(dir, NULL, false);
    } else {
      // mid-subtree.

      // see if any old bounds move to the new parent.
      std::vector<CDir*> tomove;
      // 普通分片移动时，按新的祖先关系找出随之迁移的下界。
      for (const auto& bound : oldbounds) {
	CDir *broot = get_subtree_root(bound->get_parent_dir());
	if (broot != oldparent) {
	  ceph_assert(broot == newparent);
	  tomove.push_back(bound);
	}
      }
      for (const auto& bound : tomove) {
	dout(10) << "moving bound " << *bound << " from " << *oldparent << " to " << *newparent << dendl;
	oldbounds.erase(bound);
	newbounds.insert(bound);
      }	   

      // did auth change?
      // 跨权威移动需显式保留原归属，避免直接继承目的端。
      if (oldparent->authority() != newparent->authority()) {
	adjust_subtree_auth(dir, oldparent->authority(), false);
	// caller is responsible for 'eval diri'
	try_subtree_merge_at(dir, NULL, false);
      }
    }

    if (olddir != newdir)
      mds->balancer->adjust_pop_for_rename(newdir, dir, true);
  }

  show_subtrees();
}

// ===================================
// journal and snap/cow helpers


/*
 * find first inode in cache that follows given snapid.  otherwise, return current.
 */
// 找到结束快照严格晚于 follows 的首个同号历史版本，找不到就沿用当前版本。
CInode *MDCache::pick_inode_snap(CInode *in, snapid_t follows)
{
  dout(10) << "pick_inode_snap follows " << follows << " on " << *in << dendl;
  ceph_assert(in->last == CEPH_NOSNAP);

  auto p = snap_inode_map.upper_bound(vinodeno_t(in->ino(), follows));
  if (p != snap_inode_map.end() && p->second->ino() == in->ino()) {
    dout(10) << "pick_inode_snap found " << *p->second << dendl;
    in = p->second;
  }

  return in;
}


/*
 * note: i'm currently cheating wrt dirty and inode.version on cow
 * items.  instead of doing a full dir predirty, i just take the
 * original item's version, and set the dirty flag (via
 * mutation::add_cow_{inode,dentry}() and mutation::apply().  that
 * means a special case in the dir commit clean sweep assertions.
 * bah.
 */
// 拆出以 last 为右端点的旧 inode，并重新分配尚欠的快照刷回。
CInode *MDCache::cow_inode(CInode *in, snapid_t last)
{
  ceph_assert(last >= in->first);

  CInode *oldin = new CInode(this, true, in->first, last);
  // 使用变更前的投影复制属性，防止新修改泄漏到历史快照。
  auto _inode = CInode::allocate_inode(*in->get_previous_projected_inode());
  // 裁去旧版本结束点之后的客户端写入范围。
  _inode->trim_client_ranges(last);
  oldin->reset_inode(std::move(_inode));
  auto _xattrs = in->get_previous_projected_xattrs();
  oldin->reset_xattrs(std::move(_xattrs));

  oldin->symlink = in->symlink;

  if (in->first < in->oldest_snap)
    in->oldest_snap = in->first;

  // 当前版本从下一快照号开始，与刚切出的闭区间不重叠。
  in->first = last+1;

  dout(10) << "cow_inode " << *in << " to " << *oldin << dendl;
  add_inode(oldin);

  // 再次切分历史版本时，刷回责任仍从当前 inode 的记录中追踪。
  if (in->last != CEPH_NOSNAP) {
    CInode *head_in = get_inode(in->ino());
    ceph_assert(head_in);
    auto ret = head_in->split_need_snapflush(oldin, in);
    if (ret.first) {
      oldin->client_snap_caps = in->client_snap_caps;
      if (!oldin->client_snap_caps.empty()) {
	for (int i = 0; i < num_cinode_locks; i++) {
	  SimpleLock *lock = oldin->get_lock(cinode_lock_info[i].lock);
	  ceph_assert(lock);
	  if (lock->get_state() != LOCK_SNAP_SYNC) {
	    ceph_assert(lock->is_stable());
	    lock->set_state(LOCK_SNAP_SYNC);  // gathering
	    // 固定权威端并持写锁，直到对应客户端的快照数据收齐。
	    oldin->auth_pin(lock);
	  }
	  lock->get_wrlock(true);
	}
      }
    }
    // 原历史对象不再承担刷回时，清空待刷客户端并退出相应链表。
    if (!ret.second) {
      auto client_snap_caps = std::move(in->client_snap_caps);
      in->client_snap_caps.clear();
      in->item_open_file.remove_myself();
      in->item_caps.remove_myself();

      if (!client_snap_caps.empty()) {
	MDSContext::vec finished;
	for (int i = 0; i < num_cinode_locks; i++) {
	  SimpleLock *lock = in->get_lock(cinode_lock_info[i].lock);
	  ceph_assert(lock);
	  ceph_assert(lock->get_state() == LOCK_SNAP_SYNC); // gathering
	  lock->put_wrlock();
	  // 最后一份写锁释放后才能解除收集状态并唤醒等待者。
	  if (!lock->get_num_wrlocks()) {
	    lock->set_state(LOCK_SYNC);
	    lock->take_waiting(SimpleLock::WAIT_STABLE|SimpleLock::WAIT_RD, finished);
	    in->auth_unpin(lock);
	  }
	}
	mds->queue_waiters(finished);
      }
    }
    return oldin;
  }

  if (!in->client_caps.empty()) {
    const set<snapid_t>& snaps = in->find_snaprealm()->get_snaps();
    // clone caps?
    for (auto &p : in->client_caps) {
      client_t client = p.first;
      Capability *cap = &p.second;
      // 已要求刷回的客户端即使当前写能力已收回，也可能欠旧数据。
      int issued = cap->need_snapflush() ? CEPH_CAP_ANY_WR : cap->issued();
      if ((issued & CEPH_CAP_ANY_WR) &&
	  cap->client_follows < last) {
	dout(10) << " client." << client << " cap " << ccap_string(issued) << dendl;
	// 将客户端记到历史版本，并推进其已登记的快照上界。
	oldin->client_snap_caps.insert(client);
	cap->client_follows = last;

	// we need snapflushes for any intervening snaps
	dout(10) << "  snaps " << snaps << dendl;
	// 为切出区间内实际存在的每个快照分别登记该客户端。
	for (auto q = snaps.lower_bound(oldin->first);
	     q != snaps.end() && *q <= last;
	     ++q) {
	  in->add_need_snapflush(oldin, *q, client);
	}
      } else {
	dout(10) << " ignoring client." << client << " cap follows " << cap->client_follows << dendl;
      }
    }

    if (!oldin->client_snap_caps.empty()) {
      for (int i = 0; i < num_cinode_locks; i++) {
	SimpleLock *lock = oldin->get_lock(cinode_lock_info[i].lock);
	ceph_assert(lock);
	if (lock->get_state() != LOCK_SNAP_SYNC) {
	  ceph_assert(lock->is_stable());
	  lock->set_state(LOCK_SNAP_SYNC);  // gathering
	  // 每把首次进入快照收集状态的锁独立固定权威端。
	  oldin->auth_pin(lock);
	}
	lock->get_wrlock(true);
      }
    }
  }
  return oldin;
}

// 在变更目录项前保留仍被快照引用的链接和 inode 版本。
void MDCache::journal_cow_dentry(MutationImpl *mut, EMetaBlob *metablob,
                                 CDentry *dn, snapid_t follows,
				 CInode **pcow_inode, CDentry::linkage_t *dnl)
{
  if (!dn) {
    dout(10) << "journal_cow_dentry got null CDentry, returning" << dendl;
    return;
  }
  dout(10) << "journal_cow_dentry follows " << follows << " on " << *dn << dendl;
  ceph_assert(dn->is_auth());

  // nothing to cow on a null dentry, fix caller
  // 未显式给出链接时从目录项取得本轮需要保存的状态。
  if (!dnl)
    dnl = dn->get_projected_linkage();
  ceph_assert(!dnl->is_null());

  CInode *in = dnl->is_primary() ? dnl->get_inode() : NULL;
  bool cow_head = false;
  if (in && in->state_test(CInode::STATE_AMBIGUOUSAUTH)) {
    ceph_assert(in->is_frozen_inode());
    cow_head = true;
  }
  if (in && (in->is_multiversion() || cow_head)) {
    // multiversion inode.
    SnapRealm *realm = NULL;

    // 投影父项已经改变时，旧名称按原目录的快照边界截断。
    if (in->get_projected_parent_dn() != dn) {
      ceph_assert(follows == CEPH_NOSNAP);
      realm = dn->dir->inode->find_snaprealm();
      snapid_t dir_follows = get_global_snaprealm()->get_newest_seq();
      ceph_assert(dir_follows >= realm->get_newest_seq());

      if (dir_follows+1 > dn->first) {
	snapid_t oldfirst = dn->first;
	dn->first = dir_follows+1;
	// 只有原名称的有效期内确实存在快照才为它单独留档。
	if (realm->has_snaps_in_range(oldfirst, dir_follows)) {
	  CDir *dir = dn->dir;
	  CDentry *olddn = dir->add_remote_dentry(dn->get_name(), in->ino(), in->d_type(), dn->alternate_name, oldfirst, dir_follows);
	  dout(10) << " olddn " << *olddn << dendl;
	  ceph_assert(dir->is_projected());
	  olddn->set_projected_version(dir->get_projected_version());
	  metablob->add_remote_dentry(olddn, true);
	  mut->add_cow_dentry(olddn);
	  // FIXME: adjust link count here?  hmm.

	  if (dir_follows+1 > in->first)
	    in->cow_old_inode(dir_follows, cow_head);
	}
      }

      follows = dir_follows;
      if (in->snaprealm) {
	realm = in->snaprealm;
	ceph_assert(follows >= realm->get_newest_seq());
      }
    } else {
      realm = in->find_snaprealm();
      if (follows == CEPH_NOSNAP) {
	follows = get_global_snaprealm()->get_newest_seq();
	ceph_assert(follows >= realm->get_newest_seq());
      }
    }

    // already cloned?
    // 若本版本起点晚于分界，就没有需要切出的历史区间。
    if (follows < in->first) {
      dout(10) << "journal_cow_dentry follows " << follows << " < first on " << *in << dendl;
      return;
    }

    // 无快照引用的区间只推进有效起点，避免保留无用旧属性。
    if (!realm->has_snaps_in_range(in->first, follows)) {
      dout(10) << "journal_cow_dentry no snapshot follows " << follows << " on " << *in << dendl;
      in->first = follows + 1;
      return;
    }

    in->cow_old_inode(follows, cow_head);

  } else {
    SnapRealm *realm = dn->dir->inode->find_snaprealm();
    if (follows == CEPH_NOSNAP) {
      follows = get_global_snaprealm()->get_newest_seq();
      ceph_assert(follows >= realm->get_newest_seq());
    }

    // already cloned?
    if (follows < dn->first) {
      dout(10) << "journal_cow_dentry follows " << follows << " < first on " << *dn << dendl;
      return;
    }

    // update dn.first before adding old dentry to cdir's map
    snapid_t oldfirst = dn->first;
    dn->first = follows+1;

    // 区间中没有快照时只需推进起点，无须创建历史目录项。
    if (!realm->has_snaps_in_range(oldfirst, follows)) {
      dout(10) << "journal_cow_dentry no snapshot follows " << follows << " on " << *dn << dendl;
      if (in)
	in->first = follows+1;
      return;
    }
    
    dout(10) << "    dn " << *dn << dendl;
    CDir *dir = dn->get_dir();
    ceph_assert(dir->is_projected());

    if (in) {
      CInode *oldin = cow_inode(in, follows);
      // 主链接切分要求目标已有投影，以便复制变更前的 inode。
      ceph_assert(in->is_projected());
      mut->add_cow_inode(oldin);
      if (pcow_inode)
	*pcow_inode = oldin;
      CDentry *olddn = dir->add_primary_dentry(dn->get_name(), oldin, dn->alternate_name, oldfirst, follows);
      dout(10) << " olddn " << *olddn << dendl;
      bool need_snapflush = !oldin->client_snap_caps.empty();
      if (need_snapflush) {
	mut->ls->open_files.push_back(&oldin->item_open_file);
	// 让锁管理器继续跟踪仍依赖客户端刷回的旧版本。
	mds->locker->mark_need_snapflush_inode(oldin);
      }
      olddn->set_projected_version(dir->get_projected_version());
      metablob->add_primary_dentry(olddn, 0, true, false, false, need_snapflush);
      mut->add_cow_dentry(olddn);
    } else {
      // 远程链接只保存目标编号和类型，不在此复制目标内容。
      ceph_assert(dnl->is_remote());
      CDentry *olddn = dir->add_remote_dentry(dn->get_name(), dnl->get_remote_ino(), dnl->get_remote_d_type(), dn->alternate_name, oldfirst, follows);
      dout(10) << " olddn " << *olddn << dendl;

      olddn->set_projected_version(dir->get_projected_version());
      metablob->add_remote_dentry(olddn, true);
      mut->add_cow_dentry(olddn);
    }
  }
}

// 基础对象单独记根记录，其余对象通过投影父项写入日志。
void MDCache::journal_dirty_inode(MutationImpl *mut, EMetaBlob *metablob, CInode *in, snapid_t follows)
{
  if (in->is_base()) {
    metablob->add_root(true, in);
  } else {
    // 修改历史对象时默认以其起点之前的快照作为分界。
    if (follows == CEPH_NOSNAP && in->last != CEPH_NOSNAP)
      follows = in->first - 1;
    CDentry *dn = in->get_projected_parent_dn();
    if (!dn->get_projected_linkage()->is_null())  // no need to cow a null dentry
      journal_cow_dentry(mut, metablob, dn, follows);
    // 反向路径改变时，日志还需携带后续更新父信息所需的标记。
    if (in->get_projected_inode()->is_backtrace_updated()) {
      // 对照上一投影的池号，区分普通反向路径更新与跨池变化。
      bool dirty_pool = in->get_projected_inode()->layout.pool_id !=
			in->get_previous_projected_inode()->layout.pool_id;
      metablob->add_primary_dentry(dn, in, true, true, dirty_pool);
    } else {
      metablob->add_primary_dentry(dn, in, true);
    }
  }
}



// nested ---------------------------------------------------------------

// 将子对象统计按父目录仍保留的快照区间投影到分片。
void MDCache::project_rstat_inode_to_frag(const MutationRef& mut,
					  CInode *cur, CDir *parent, snapid_t first,
					  int linkunlink, SnapRealm *prealm)
{
  CDentry *parentdn = cur->get_projected_parent_dn();

  if (cur->first > first)
    first = cur->first;

  dout(10) << "projected_rstat_inode_to_frag first " << first << " linkunlink " << linkunlink
	   << " " << *cur << dendl;
  dout(20) << "    frag head is [" << parent->first << ",head] " << dendl;
  dout(20) << " inode update is [" << first << "," << cur->last << "]" << dendl;

  /*
   * FIXME.  this incompletely propagates rstats to _old_ parents
   * (i.e. shortly after a directory rename).  but we need full
   * blown hard link backpointers to make this work properly...
   */
  snapid_t floor = parentdn->first;
  dout(20) << " floor of " << floor << " from parent dn " << *parentdn << dendl;

  if (!prealm)
      prealm = parent->inode->find_snaprealm();
  const set<snapid_t> snaps = prealm->get_snaps();

  if (cur->last != CEPH_NOSNAP) {
    ceph_assert(cur->dirty_old_rstats.empty());
    auto q = snaps.lower_bound(std::max(first, floor));
    // 旧版本的有效区间不含存续快照时不再传播。
    if (q == snaps.end() || *q > cur->last)
      return;
  }

  if (cur->last >= floor) {
    bool update = true;
    // 双重权威期间这里只允许从冻结对象扣除旧链接的贡献。
    if (cur->state_test(CInode::STATE_AMBIGUOUSAUTH) && cur->is_auth()) {
      // rename src inode is not projected in the peer rename prep case. so we should
      // avoid updateing the inode.
      ceph_assert(linkunlink < 0);
      ceph_assert(cur->is_frozen_inode());
      update = false;
    }
    // hacky
    const CInode::mempool_inode *pi;
    if (update && mut->is_projected(cur)) {
      pi = cur->_get_projected_inode();
    } else {
      pi = cur->get_projected_inode().get();
      if (update) {
	// new inode
	ceph_assert(pi->rstat == pi->accounted_rstat);
	update = false;
      }
    }
    _project_rstat_inode_to_frag(pi, std::max(first, floor), cur->last, parent,
				 linkunlink, update);
  }

  if (g_conf()->mds_snap_rstat) {
    // 逐段补算历史差量，避免用当前值覆盖全部快照。
    for (const auto &p : cur->dirty_old_rstats) {
      const auto &old = cur->get_old_inodes()->at(p);
      snapid_t ofirst = std::max(old.first, floor);
      auto it = snaps.lower_bound(ofirst);
      if (it == snaps.end() || *it > p)
	continue;
      if (p >= floor)
	_project_rstat_inode_to_frag(&old.inode, ofirst, p, parent, 0, false);
    }
  }
  cur->dirty_old_rstats.clear();
}


// 将一次递归统计变化拆到与它相交的父分片版本中。
void MDCache::_project_rstat_inode_to_frag(const CInode::mempool_inode* inode, snapid_t ofirst, snapid_t last,
					  CDir *parent, int linkunlink, bool update_inode)
{
  dout(10) << "_project_rstat_inode_to_frag [" << ofirst << "," << last << "]" << dendl;
  dout(20) << "  inode           rstat " << inode->rstat << dendl;
  dout(20) << "  inode accounted_rstat " << inode->accounted_rstat << dendl;
  nest_info_t delta;
  // 普通更新只传差值，删除扣已入账量，新增计入当前全量。
  if (linkunlink == 0) {
    delta.add(inode->rstat);
    delta.sub(inode->accounted_rstat);
  } else if (linkunlink < 0) {
    delta.sub(inode->accounted_rstat);
  } else {
    delta.add(inode->rstat);
  }
  dout(20) << "                  delta " << delta << dendl;


  while (last >= ofirst) {
    /*
     * pick fnode version to update.  at each iteration, we want to
     * pick a segment ending in 'last' to update.  split as necessary
     * to make that work.  then, adjust first up so that we only
     * update one segment at a time.  then loop to cover the whole
     * [ofirst,last] interval.
     */    
    nest_info_t *prstat;
    snapid_t first;
    auto pf = parent->_get_projected_fnode();
    // 当前区间和历史区间分别维护，避免历史差量直接改写最新值。
    if (last == CEPH_NOSNAP) {
      if (g_conf()->mds_snap_rstat)
	first = std::max(ofirst, parent->first);
      else
	first = parent->first;
      prstat = &pf->rstat;
      dout(20) << " projecting to head [" << first << "," << last << "] " << *prstat << dendl;

      // 只影响当前版本后半段时，先保留前半段原有统计。
      if (first > parent->first &&
	  !(pf->rstat == pf->accounted_rstat)) {
	dout(10) << "  target snapped and not fully accounted, cow to dirty_old_rstat ["
		 << parent->first << "," << (first-1) << "] "
		 << " " << *prstat << "/" << pf->accounted_rstat
		 << dendl;
	parent->dirty_old_rstat[first-1].first = parent->first;
	parent->dirty_old_rstat[first-1].rstat = pf->rstat;
	parent->dirty_old_rstat[first-1].accounted_rstat = pf->accounted_rstat;
      }
      parent->first = first;
    } else if (!g_conf()->mds_snap_rstat) {
      // drop snapshots' rstats
      break;
    } else if (last >= parent->first) {
      first = parent->first;
      parent->dirty_old_rstat[last].first = first;
      parent->dirty_old_rstat[last].rstat = pf->rstat;
      parent->dirty_old_rstat[last].accounted_rstat = pf->accounted_rstat;
      prstat = &parent->dirty_old_rstat[last].rstat;
      dout(10) << " projecting to newly split dirty_old_fnode [" << first << "," << last << "] "
	       << " " << *prstat << "/" << pf->accounted_rstat << dendl;
    } else {
      // be careful, dirty_old_rstat is a _sparse_ map.
      // sorry, this is ugly.
      first = ofirst;

      // find any intersection with last
      auto it = parent->dirty_old_rstat.lower_bound(last);
      if (it == parent->dirty_old_rstat.end()) {
	dout(20) << "  no dirty_old_rstat with last >= last " << last << dendl;
	if (!parent->dirty_old_rstat.empty() && parent->dirty_old_rstat.rbegin()->first >= first) {
	  dout(20) << "  last dirty_old_rstat ends at " << parent->dirty_old_rstat.rbegin()->first << dendl;
	  first = parent->dirty_old_rstat.rbegin()->first+1;
	}
      } else {
	// *it last is >= last
	// 历史区间可能仅部分重叠，先切出交集再修改。
	if (it->second.first <= last) {
	  // *it intersects [first,last]
	  if (it->second.first < first) {
	    dout(10) << " splitting off left bit [" << it->second.first << "," << first-1 << "]" << dendl;
	    parent->dirty_old_rstat[first-1] = it->second;
	    it->second.first = first;
	  }
	  if (it->second.first > first)
	    first = it->second.first;
	  if (last < it->first) {
	    dout(10) << " splitting off right bit [" << last+1 << "," << it->first << "]" << dendl;
	    parent->dirty_old_rstat[last] = it->second;
	    it->second.first = last+1;
	  }
	} else {
	  // *it is to the _right_ of [first,last]
	  it = parent->dirty_old_rstat.lower_bound(first);
	  // new *it last is >= first
	  if (it->second.first <= last &&  // new *it isn't also to the right, and
	      it->first >= first) {        // it intersects our first bit,
	    dout(10) << " staying to the right of [" << it->second.first << "," << it->first << "]..." << dendl;
	    first = it->first+1;
	  }
	  dout(10) << " projecting to new dirty_old_rstat [" << first << "," << last << "]" << dendl;
	}
      }
      dout(20) << " projecting to dirty_old_rstat [" << first << "," << last << "]" << dendl;
      parent->dirty_old_rstat[last].first = first;
      prstat = &parent->dirty_old_rstat[last].rstat;
    }
    
    // apply
    dout(20) << "  project to [" << first << "," << last << "] " << *prstat << dendl;
    ceph_assert(last >= first);
    prstat->add(delta);
    dout(20) << "      result [" << first << "," << last << "] " << *prstat << " " << *parent << dendl;

    last = first-1;
  }

  // 只有调用方允许推进基准时才把此次贡献记为已上报。
  if (update_inode) {
    auto _inode = const_cast<CInode::mempool_inode*>(inode);
    _inode->accounted_rstat = _inode->rstat;
  }
}

// 将分片尚未计入的递归统计按快照区间合并到目录 inode。
void MDCache::project_rstat_frag_to_inode(const nest_info_t& rstat,
					  const nest_info_t& accounted_rstat,
					  snapid_t ofirst, snapid_t last, 
					  CInode *pin, bool cow_head)
{
  dout(10) << "project_rstat_frag_to_inode [" << ofirst << "," << last << "]" << dendl;
  dout(20) << "  frag           rstat " << rstat << dendl;
  dout(20) << "  frag accounted_rstat " << accounted_rstat << dendl;
  nest_info_t delta = rstat;
  delta.sub(accounted_rstat);
  dout(20) << "                 delta " << delta << dendl;

  CInode::old_inode_map_ptr _old_inodes;
  while (last >= ofirst) {
    CInode::mempool_inode *pi;
    snapid_t first;
    if (last == pin->last) {
      pi = pin->_get_projected_inode();
      first = std::max(ofirst, pin->first);
      if (first > pin->first) {
	auto& old = pin->cow_old_inode(first-1, cow_head);
	dout(20) << "   cloned old_inode rstat is " << old.inode.rstat << dendl;
      }
    } else {
      // 首次触及历史区间时才准备可修改的旧版本集合。
      if (!_old_inodes) {
	_old_inodes = CInode::allocate_old_inode_map();
	if (pin->is_any_old_inodes())
	  *_old_inodes = *pin->get_old_inodes();
      }
      if (last >= pin->first) {
	first = pin->first;
	pin->cow_old_inode(last, cow_head);
      } else {
	// our life is easier here because old_inodes is not sparse
	// (although it may not begin at snapid 1)
	auto it = _old_inodes->lower_bound(last);
	if (it == _old_inodes->end()) {
	  dout(10) << " no old_inode <= " << last << ", done." << dendl;
	  break;
	}
	first = it->second.first;
	// 跳过没有对应 inode 版本的区间，继续向更早的快照查找。
	if (first > last) {
	  dout(10) << " oldest old_inode is [" << first << "," << it->first << "], done." << dendl;
	  //assert(p == pin->old_inodes.begin());
	  break;
	}
	if (it->first > last) {
	  dout(10) << " splitting right old_inode [" << first << "," << it->first << "] to ["
		   << (last+1) << "," << it->first << "]" << dendl;
	  (*_old_inodes)[last] = it->second;
	  it->second.first = last+1;
	  pin->dirty_old_rstats.insert(it->first);
	}
      }
      if (first < ofirst) {
	dout(10) << " splitting left old_inode [" << first << "," << last << "] to ["
		 << first << "," << ofirst-1 << "]" << dendl;
	(*_old_inodes)[ofirst-1] = (*_old_inodes)[last];
	pin->dirty_old_rstats.insert(ofirst-1);
	(*_old_inodes)[last].first = first = ofirst;
      }
      pi = &(*_old_inodes)[last].inode;
      // 将修改过的历史版本登记为待上推，下一层才能继续传播。
      pin->dirty_old_rstats.insert(last);
    }
    dout(20) << " projecting to [" << first << "," << last << "] " << pi->rstat << dendl;
    pi->rstat.add(delta);
    dout(20) << "        result [" << first << "," << last << "] " << pi->rstat << dendl;

    // 从刚处理区间的前一号继续，避免边界重复累计。
    last = first-1;
  }
  if (_old_inodes)
    pin->reset_old_inodes(std::move(_old_inodes));
}

// 按客户端上次收到的用量和距配额上限的余量决定是否通知。
void MDCache::broadcast_quota_to_client(CInode *in, client_t exclude_ct, bool quota_change)
{
  if (!(mds->is_active() || mds->is_stopping()))
    return;

  // 只有未冻结的权威对象能在此发布配额。
  if (!in->is_auth() || in->is_frozen())
    return;

  const auto& pi = in->get_projected_inode();
  inodeno_t subvolume_id = in->get_subvolume_id();
  dout(10) << __func__ << " ino " << in->ino()
           << " subvol " << subvolume_id
           << " quota_enabled=" << pi->quota.is_enabled()
           << " quota_change=" << quota_change
           << " max_bytes=" << pi->quota.max_bytes
           << " rbytes=" << pi->rstat.rbytes
           << dendl;

  // Update subvolume quota cache in MetricsHandler.
  // Update when quota is enabled OR when there's a quota change (e.g., removing quota).
  // This ensures cache is updated to 0 when quota is set to unlimited.
  // Pass both quota and current used_bytes from this inode.
  if (subvolume_id != inodeno_t{0} && (pi->quota.is_enabled() || quota_change)) {
    // force_zero=true when quota was removed (quota_change but not enabled)
    bool force_zero = quota_change && !pi->quota.is_enabled();
    uint64_t used_bytes = pi->rstat.rbytes > 0 ? static_cast<uint64_t>(pi->rstat.rbytes) : 0;
    mds->metrics_handler.maybe_update_subvolume_quota(
      subvolume_id,
      pi->quota.max_bytes > 0 ? static_cast<uint64_t>(pi->quota.max_bytes) : 0,
      used_bytes,
      force_zero);
  }

  if (!pi->quota.is_enabled() && !quota_change)
    return;

  // create snaprealm for quota inode (quota was set before mimic)
  // 为旧格式中缺少快照域的配额目录补建通知所需的域。
  if (!in->get_projected_srnode())
    mds->server->create_quota_realm(in);

  for (auto &p : in->client_caps) {
    Capability *cap = &p.second;
    // 不接收配额更新的客户端无需参加阈值判断。
    if (cap->is_noquota())
      continue;

    // 指定客户端以外的接收者直接更新，该客户端仍要经过用量判断。
    if (exclude_ct >= 0 && exclude_ct != p.first)
      goto update;

    // 客户端已知的字节数和条目总量都没变化时省去通知。
    if (cap->last_rbytes == pi->rstat.rbytes &&
        cap->last_rsize == pi->rstat.rsize())
      continue;

    if (pi->quota.max_files > 0) {
      if (pi->rstat.rsize() >= pi->quota.max_files)
        goto update;

      // 条目变化超过上次距限额差值的十六分之一时提前同步。
      if ((abs(cap->last_rsize - pi->quota.max_files) >> 4) <
          abs(cap->last_rsize - pi->rstat.rsize()))
        goto update;
    }

    if (pi->quota.max_bytes > 0) {
      // 用量超过字节限额的八分之七时加快通知。
      if (pi->rstat.rbytes > pi->quota.max_bytes - (pi->quota.max_bytes >> 3))
        goto update;

      if ((abs(cap->last_rbytes - pi->quota.max_bytes) >> 4) <
          abs(cap->last_rbytes - pi->rstat.rbytes))
        goto update;
    }

    continue;

update:
    cap->last_rsize = pi->rstat.rsize();
    cap->last_rbytes = pi->rstat.rbytes;

    auto msg = make_message<MClientQuota>();
    msg->ino = in->ino();
    msg->rstat = pi->rstat;
    msg->quota = pi->quota;
    mds->send_message_client_counted(msg, cap->get_session());
  }
  // 同时通知持有该 inode 副本的其他 rank。
  for (const auto &it : in->get_replicas()) {
    auto msg = make_message<MGatherCaps>();
    msg->ino = in->ino();
    mds->send_message_mds(msg, it.first);
  }
}

/*
 * NOTE: we _have_ to delay the scatter if we are called during a
 * rejoin, because we can't twiddle locks between when the
 * rejoin_(weak|strong) is received and when we send the rejoin_ack.
 * normally, this isn't a problem: a recover mds doesn't twiddle locks
 * (no requests), and a survivor acks immediately.  _except_ that
 * during rejoin_(weak|strong) processing, we may complete a lock
 * gather, and do a scatter_writebehind.. and we _can't_ twiddle the
 * scatterlock state in that case or the lock states will get out of
 * sync between the auth and replica.
 *
 * the simple solution is to never do the scatter here.  instead, put
 * the scatterlock on a list if it isn't already wrlockable.  this is
 * probably the best plan anyway, since we avoid too many
 * scatters/locks under normal usage.
 */
/*
 * some notes on dirlock/nestlock scatterlock semantics:
 *
 * the fragstat (dirlock) will never be updated without
 * dirlock+nestlock wrlock held by the caller.
 *
 * the rstat (nestlock) _may_ get updated without a wrlock when nested
 * data is pushed up the tree.  this could be changed with some
 * restructuring here, but in its current form we ensure that the
 * fragstat+rstat _always_ reflect an accurrate summation over the dir
 * frag, which is nice.  and, we only need to track frags that need to
 * be nudged (and not inodes with pending rstat changes that need to
 * be pushed into the frag).  a consequence of this is that the
 * accounted_rstat on scatterlock sync may not match our current
 * rstat.  this is normal and expected.
 */
// 从被修改对象沿主链接向上投影统计，并把可同步更新的祖先纳入同一日志。
void MDCache::predirty_journal_parents(MutationRef mut, EMetaBlob *blob,
				       CInode *in, CDir *parent,
				       int flags, int linkunlink,
				       snapid_t cfollows)
{
  bool primary_dn = flags & PREDIRTY_PRIMARY;
  bool do_parent_mtime = flags & PREDIRTY_DIR;
  bool shallow = flags & PREDIRTY_SHALLOW;

  // make sure stamp is set
  // 同一变更向多层传播时共用初次确定的服务端时间。
  if (mut->get_mds_stamp() == utime_t())
    mut->set_mds_stamp(ceph_clock_now());

  // 基础对象没有需要沿主链接更新的上级目录。
  if (in->is_base())
    return;

  dout(10) << "predirty_journal_parents"
	   << (do_parent_mtime ? " do_parent_mtime":"")
	   << " linkunlink=" <<  linkunlink
	   << (primary_dn ? " primary_dn":" remote_dn")
	   << (shallow ? " SHALLOW":"")
	   << " follows " << cfollows
	   << " " << *in << dendl;

  if (!parent) {
    ceph_assert(primary_dn);
    parent = in->get_projected_parent_dn()->get_dir();
  }

  // 没有统计或链接变更时只补足重放所需的目录上下文。
  if (flags == 0 && linkunlink == 0) {
    dout(10) << " no flags/linkunlink, just adding dir context to blob(s)" << dendl;
    blob->add_dir_context(parent);
    return;
  }

  // build list of inodes to wrlock, dirty, and update
  list<CInode*> lsi;
  CInode *cur = in;
  CDentry *parentdn = NULL;
  bool first = true;
  while (parent) {
    //assert(cur->is_auth() || !primary_dn);  // this breaks the rename auth twiddle hack
    ceph_assert(parent->is_auth());
    
    // opportunistically adjust parent dirfrag
    CInode *pin = parent->get_inode();

    // inode -> dirfrag
    // 固定正在修改的权威分片，避免变更尚未应用就迁出。
    mut->auth_pin(parent);

    auto pf = parent->project_fnode(mut);
    pf->version = parent->pre_dirty();

    if (do_parent_mtime || linkunlink) {
      // 目录时间或链接计数变化同时涉及直接统计和递归统计。
      ceph_assert(mut->is_wrlocked(&pin->filelock));
      ceph_assert(mut->is_wrlocked(&pin->nestlock));
      ceph_assert(cfollows == CEPH_NOSNAP);
      
      // update stale fragstat/rstat?
      parent->resync_accounted_fragstat();
      parent->resync_accounted_rstat();

      if (do_parent_mtime) {
	pf->fragstat.mtime = mut->get_op_stamp();
	pf->fragstat.change_attr++;
	dout(10) << "predirty_journal_parents bumping fragstat change_attr to " << pf->fragstat.change_attr << " on " << parent << dendl;
	if (pf->fragstat.mtime > pf->rstat.rctime) {
	  dout(10) << "predirty_journal_parents updating mtime on " << *parent << dendl;
	  pf->rstat.rctime = pf->fragstat.mtime;
	} else {
	  dout(10) << "predirty_journal_parents updating mtime UNDERWATER on " << *parent << dendl;
	}
      }
      if (linkunlink) {
	dout(10) << "predirty_journal_parents updating size on " << *parent << dendl;
	// 直接子目录与文件分开计数，链接操作的符号决定增加或扣除。
	if (in->is_dir()) {
	  pf->fragstat.nsubdirs += linkunlink;
	  //pf->rstat.rsubdirs += linkunlink;
	} else {
 	  pf->fragstat.nfiles += linkunlink;
 	  //pf->rstat.rfiles += linkunlink;
	}
      }
    }

    // rstat
    if (!primary_dn) {
      // don't update parent this pass
    // 不能立即取得嵌套和版本写锁时，保留脏差量供以后汇总。
    } else if (!linkunlink && !(pin->nestlock.can_wrlock(-1) &&
				pin->versionlock.can_wrlock())) {
      dout(20) << " unwritable parent nestlock " << pin->nestlock
	<< ", marking dirty rstat on " << *cur << dendl;
      cur->mark_dirty_rstat();
    } else {
      // if we don't hold a wrlock reference on this nestlock, take one,
      // because we are about to write into the dirfrag fnode and that needs
      // to commit before the lock can cycle.
      if (linkunlink) {
	ceph_assert(pin->nestlock.get_num_wrlocks() || mut->is_peer());
      }

      // 即使其他路径已有写锁，也要让本次变更持锁到分片投影可提交。
      if (!mut->is_wrlocked(&pin->nestlock)) {
	dout(10) << " taking wrlock on " << pin->nestlock << " on " << *pin << dendl;
	mds->locker->wrlock_force(&pin->nestlock, mut);
      }

      // now we can project the inode rstat diff the dirfrag
      SnapRealm *prealm = pin->find_snaprealm();

      snapid_t follows = cfollows;
      if (follows == CEPH_NOSNAP)
	follows = prealm->get_newest_seq();

      snapid_t first = follows+1;

      // first, if the frag is stale, bring it back in sync.
      // 先校准上次入账基准，避免把过期分片的差异再次上推。
      parent->resync_accounted_rstat();

      // now push inode rstats into frag
      // 先计入分片，再判断本轮能否继续向父 inode 传播。
      project_rstat_inode_to_frag(mut, cur, parent, first, linkunlink, prealm);
      cur->clear_dirty_rstat();
    }

    bool stop = false;
    // 到达非本地权威或无法固定的祖先时停止同步上推。
    if (!pin->is_auth() || (!mut->is_auth_pinned(pin) && !pin->can_auth_pin())) {
      dout(10) << "predirty_journal_parents !auth or ambig or can't authpin on " << *pin << dendl;
      stop = true;
    }

    // delay propagating until later?
    // 越过首层后可按最小传播间隔合并频繁更新。
    if (!stop && !first &&
	g_conf()->mds_dirstat_min_interval > 0) {
      double since_last_prop = mut->get_mds_stamp() - pin->last_dirstat_prop;
      if (since_last_prop < g_conf()->mds_dirstat_min_interval) {
	dout(10) << "predirty_journal_parents last prop " << since_last_prop
		 << " < " << g_conf()->mds_dirstat_min_interval
		 << ", stopping" << dendl;
	stop = true;
      } else {
	dout(10) << "predirty_journal_parents last prop " << since_last_prop << " ago, continuing" << dendl;
      }
    }

    // can cast only because i'm passing nowait=true in the sole user
    // 先检查版本锁可用性，再尝试嵌套锁，避免持有一把锁阻塞等待另一把。
    if (!stop &&
	!mut->is_wrlocked(&pin->nestlock) &&
	(!pin->versionlock.can_wrlock() ||                   // make sure we can take versionlock, too
	 !mds->locker->wrlock_try(&pin->nestlock, mut)
	 )) {  // ** do not initiate.. see above comment **
      dout(10) << "predirty_journal_parents can't wrlock one of " << pin->versionlock << " or " << pin->nestlock
	       << " on " << *pin << dendl;
      stop = true;
    }
    if (stop) {
      dout(10) << "predirty_journal_parents stop.  marking nestlock on " << *pin << dendl;
      // 在停止点登记分散锁更新，让后续汇总能够找到剩余工作。
      mds->locker->mark_updated_scatterlock(&pin->nestlock);
      mut->ls->dirty_dirfrag_nest.push_back(&pin->item_dirty_dirfrag_nest);
      mut->add_updated_lock(&pin->nestlock);
      // 时间或链接数变化还要求文件锁记录直接统计的脏状态。
      if (do_parent_mtime || linkunlink) {
	mds->locker->mark_updated_scatterlock(&pin->filelock);
	mut->ls->dirty_dirfrag_dir.push_back(&pin->item_dirty_dirfrag_dir);
	mut->add_updated_lock(&pin->filelock);
      }
      break;
    }
    // 继续传播前用本地版本写锁保护父 inode 的投影版本。
    if (!mut->is_wrlocked(&pin->versionlock))
      mds->locker->local_wrlock_grab(&pin->versionlock, mut);

    ceph_assert(mut->is_wrlocked(&pin->nestlock) || mut->is_peer());
    
    pin->last_dirstat_prop = mut->get_mds_stamp();

    // dirfrag -> diri
    // 向父 inode 写入投影前固定其权威，防止变更过程中迁出。
    mut->auth_pin(pin);
    lsi.push_front(pin);

    pin->pre_cow_old_inode();  // avoid cow mayhem!

    auto pi = pin->project_inode(mut);
    pi.inode->version = pin->pre_dirty();

    // dirstat
    if (do_parent_mtime || linkunlink) {
      dout(20) << "predirty_journal_parents add_delta " << pf->fragstat << dendl;
      dout(20) << "predirty_journal_parents         - " << pf->accounted_fragstat << dendl;
      bool touched_mtime = false, touched_chattr = false;
      pi.inode->dirstat.add_delta(pf->fragstat, pf->accounted_fragstat, &touched_mtime, &touched_chattr);
      pf->accounted_fragstat = pf->fragstat;
      if (touched_mtime)
	pi.inode->mtime = pi.inode->ctime = pi.inode->dirstat.mtime;
      if (touched_chattr)
	pi.inode->change_attr++;
      dout(20) << "predirty_journal_parents     gives " << pi.inode->dirstat << " on " << *pin << dendl;

      if (parent->get_frag() == frag_t()) { // i.e., we are the only frag
	if (pi.inode->dirstat.size() < 0)
	  ceph_assert(!"negative dirstat size" == g_conf()->mds_verify_scatter);
	if (pi.inode->dirstat.size() != pf->fragstat.size()) {
	  mds->clog->error() << "unmatched fragstat size on single dirfrag "
	     << parent->dirfrag() << ", inode has " << pi.inode->dirstat
	     << ", dirfrag has " << pf->fragstat;
	  
	  // trust the dirfrag for now
	  pi.inode->dirstat = pf->fragstat;

	  ceph_assert(!"unmatched fragstat size" == g_conf()->mds_verify_scatter);
	}
      }
    }

    // rstat
    dout(10) << "predirty_journal_parents frag->inode on " << *parent << dendl;

    // first, if the frag is stale, bring it back in sync.
    parent->resync_accounted_rstat();

    if (g_conf()->mds_snap_rstat) {
      // 先按各自区间汇入旧快照差量，再更新当前版本。
      for (auto &p : parent->dirty_old_rstat) {
	project_rstat_frag_to_inode(p.second.rstat, p.second.accounted_rstat, p.second.first,
				    p.first, pin, true);
      }
    }
    parent->dirty_old_rstat.clear();
    project_rstat_frag_to_inode(pf->rstat, pf->accounted_rstat, parent->first, CEPH_NOSNAP, pin, true);//false);

    pf->accounted_rstat = pf->rstat;

    if (parent->get_frag() == frag_t()) { // i.e., we are the only frag
      if (pi.inode->rstat.rbytes != pf->rstat.rbytes) {
	mds->clog->error() << "unmatched rstat rbytes on single dirfrag "
	  << parent->dirfrag() << ", inode has " << pi.inode->rstat
	  << ", dirfrag has " << pf->rstat;

	// trust the dirfrag for now
	pi.inode->rstat = pf->rstat;

	ceph_assert(!"unmatched rstat rbytes" == g_conf()->mds_verify_scatter);
      }
    }

    parent->check_rstats();
    // 以刚更新的投影用量判断是否需要通知配额客户端。
    broadcast_quota_to_client(pin);
    // 到达基础对象即停止，不能继续解引用不存在的父目录项。
    if (pin->is_base())
      break;
    // next parent!
    cur = pin;
    parentdn = pin->get_projected_parent_dn();
    ceph_assert(parentdn);
    parent = parentdn->get_dir();
    linkunlink = 0;
    do_parent_mtime = false;
    primary_dn = true;
    first = false;
  }

  // now, stick it in the blob
  ceph_assert(parent);
  ceph_assert(parent->is_auth());
  blob->add_dir_context(parent);
  blob->add_dir(parent, true);
  // 把沿途已投影的 inode 逐一写入此次变更记录。
  for (const auto& in : lsi) {
    journal_dirty_inode(mut.get(), blob, in);
  }
 
}





// ===================================
// peer requests


/*
 * some handlers for leader requests with peers.  we need to make
 * sure leader journal commits before we forget we leadered them and
 * remove them from the uncommitted_leaders map (used during recovery
 * to commit|abort peers).
 */
// 日志完成时用请求号找回协调端的等待队列。
struct C_MDC_CommittedLeader : public MDCacheLogContext {
  // 跨日志等待保留请求号，避免持有可能受恢复流程影响的表迭代器。
  metareqid_t reqid;
  C_MDC_CommittedLeader(MDCache *s, metareqid_t r) : MDCacheLogContext(s), reqid(r) {}
  void finish(int r) override {
    mdcache->_logged_leader_commit(reqid);
  }
};

// 协调端不再等待任何参与者时追加最终提交标记，恢复结束时也可补记。
void MDCache::log_leader_commit(metareqid_t reqid)
{
  dout(10) << "log_leader_commit " << reqid << dendl;
  // 提交前先登记在途状态，恢复扫描可据此跳过已经启动的提交。
  uncommitted_leaders[reqid].committing = true;
  mds->mdlog->submit_entry(new ECommitted(reqid), new C_MDC_CommittedLeader(this, reqid));
}

// 提交标记写入完成后才唤醒等待者并删除未决记录。
void MDCache::_logged_leader_commit(metareqid_t reqid)
{
  dout(10) << "_logged_leader_commit " << reqid << dendl;
  ceph_assert(uncommitted_leaders.count(reqid));
  // 原日志段无需再等待该请求，随后才唤醒挂在请求上的等待者。
  uncommitted_leaders[reqid].ls->uncommitted_leaders.erase(reqid);
  mds->queue_waiters(uncommitted_leaders[reqid].waiters);
  uncommitted_leaders.erase(reqid);
}

// while active...

// 每个参与者只消去自己的等待项，恢复中的请求留给恢复流程裁决。
void MDCache::committed_leader_peer(metareqid_t r, mds_rank_t from)
{
  dout(10) << "committed_leader_peer mds." << from << " on " << r << dendl;
  ceph_assert(uncommitted_leaders.count(r));
  uncommitted_leaders[r].peers.erase(from);
  if (!uncommitted_leaders[r].recovering && uncommitted_leaders[r].peers.empty())
    log_leader_commit(r);
}

// 协调端更新安全后，重新处理先前无法判断提交结果的恢复消息。
void MDCache::logged_leader_update(metareqid_t reqid)
{
  dout(10) << "logged_leader_update " << reqid << dendl;
  ceph_assert(uncommitted_leaders.count(reqid));
  // 此处只表示协调端更新已经安全，参与端确认仍可能尚未收齐。
  uncommitted_leaders[reqid].safe = true;
  auto p = pending_leaders.find(reqid);
  if (p != pending_leaders.end()) {
    pending_leaders.erase(p);
    if (pending_leaders.empty())
      process_delayed_resolve();
  }
}

/*
 * Leader may crash after receiving all peers' commit acks, but before journalling
 * the final commit. Peers may crash after journalling the peer commit, but before
 * sending commit ack to the leader. Commit leaders with no uncommitted peer when
 * resolve finishes.
 */
// 恢复收尾只为尚未开始提交且无需再等参与者的请求补记提交。
void MDCache::finish_committed_leaders()
{
  for (auto p = uncommitted_leaders.begin();
       p != uncommitted_leaders.end();
       ++p) {
    p->second.recovering = false;
    if (!p->second.committing && p->second.peers.empty()) {
      dout(10) << "finish_committed_leaders " << p->first << dendl;
      log_leader_commit(p->first);
    }
  }
}

/*
 * at end of resolve... we must journal a commit|abort for all peer
 * updates, before moving on.
 * 
 * this is so that the leader can safely journal ECommitted on ops it
 * leaders when it reaches up:active (all other recovering nodes must
 * complete resolve before that happens).
 */
// 参与端保留协调者和请求号，以便日志完成后定向确认。
struct C_MDC_PeerCommit : public MDCacheLogContext {
  // 用原消息来源选择提交回执的目的 rank。
  mds_rank_t from;
  // 回执携带原请求号，协调端据此从未决集合扣除本端。
  metareqid_t reqid;
  C_MDC_PeerCommit(MDCache *c, int f, metareqid_t r) : MDCacheLogContext(c), from(f), reqid(r) {}
  void finish(int r) override {
    mdcache->_logged_peer_commit(from, reqid);
  }
};

// 将参与端提交完成消息发回原协调者。
void MDCache::_logged_peer_commit(mds_rank_t from, metareqid_t reqid)
{
  dout(10) << "_logged_peer_commit from mds." << from << " " << reqid << dendl;
  
  // send a message
  auto req = make_message<MMDSPeerRequest>(reqid, 0, MMDSPeerRequest::OP_COMMITTED);
  mds->send_message_mds(req, from);
}






// ====================================================================
// import map, recovery

// 在日志用的子树映射中移动下界，仅修改映射中存在的两端。
void MDCache::_move_subtree_map_bound(dirfrag_t df, dirfrag_t oldparent, dirfrag_t newparent,
				      map<dirfrag_t,vector<dirfrag_t> >& subtrees)
{
  if (subtrees.count(oldparent)) {
      auto& v = subtrees[oldparent];
      dout(10) << " removing " << df << " from " << oldparent << " bounds " << v << dendl;
      for (auto it = v.begin(); it != v.end(); ++it)
	if (*it == df) {
	  v.erase(it);
	  break;
	}
    }
  if (subtrees.count(newparent)) {
    auto& v = subtrees[newparent];
    dout(10) << " adding " << df << " to " << newparent << " bounds " << v << dendl;
    v.push_back(df);
  }
}

// 为日志重放构造本 rank 的子树边界及尚未裁决的导入记录。
ESubtreeMap *MDCache::create_subtree_map() 
{
  dout(10) << "create_subtree_map " << num_subtrees() << " subtrees, " 
	   << num_subtrees_fullauth() << " fullauth"
	   << dendl;

  show_subtrees();

  ESubtreeMap *le = new ESubtreeMap();
  
  map<dirfrag_t, CDir*> dirs_to_add;

  if (myin) {
    CDir* mydir = myin->get_dirfrag(frag_t());
    dirs_to_add[mydir->dirfrag()] = mydir;
  }

  // include all auth subtrees, and their bounds.
  // and a spanning tree to tie it to the root.
  for (auto& [dir, bounds] : subtrees) {
    // journal subtree as "ours" if we are
    //   me, -2
    //   me, me
    //   me, !me (may be importing and ambiguous!)

    // so not
    //   !me, *
    if (dir->get_dir_auth().first != mds->get_nodeid())
      continue;

    if (migrator->is_ambiguous_import(dir->dirfrag()) ||
	my_ambiguous_imports.count(dir->dirfrag())) {
      dout(15) << " ambig subtree " << *dir << dendl;
      le->ambiguous_subtrees.insert(dir->dirfrag());
    } else {
      dout(15) << " auth subtree " << *dir << dendl;
    }

    dirs_to_add[dir->dirfrag()] = dir;
    le->subtrees[dir->dirfrag()].clear();

    // bounds
    size_t nbounds = bounds.size();
    if (nbounds > 3) {
      dout(15) << "  subtree has " << nbounds << " bounds" << dendl;
    }
    for (auto& bound : bounds) {
      if (nbounds <= 3) {
        dout(15) << "  subtree bound " << *bound << dendl;
      }
      dirs_to_add[bound->dirfrag()] = bound;
      le->subtrees[dir->dirfrag()].push_back(bound->dirfrag());
    }
  }

  // apply projected renames
  // 按已投影的改名顺序修正映射，使它对应日志中的目录结构。
  for (const auto& [diri, renames] : projected_subtree_renames) {
    for (const auto& [olddir, newdir] : renames) {
      dout(15) << " adjusting for projected rename of " << *diri << " to " << *newdir << dendl;

      auto&& dfls = diri->get_dirfrags();
      for (const auto& dir : dfls) {
	dout(15) << "dirfrag " << dir->dirfrag() << " " << *dir << dendl;
	CDir *oldparent = get_projected_subtree_root(olddir);
	dout(15) << " old parent " << oldparent->dirfrag() << " " << *oldparent << dendl;
	CDir *newparent = get_projected_subtree_root(newdir);
	dout(15) << " new parent " << newparent->dirfrag() << " " << *newparent << dendl;

	if (oldparent == newparent) {
	  dout(15) << "parent unchanged for " << dir->dirfrag() << " at "
		   << oldparent->dirfrag() << dendl;
	  continue;
	}

	if (dir->is_subtree_root()) {
	  if (le->subtrees.count(newparent->dirfrag()) &&
	      oldparent->get_dir_auth() != newparent->get_dir_auth())
	    dirs_to_add[dir->dirfrag()] = dir;
	  // children are fine.  change parent.
	  _move_subtree_map_bound(dir->dirfrag(), oldparent->dirfrag(), newparent->dirfrag(),
				  le->subtrees);
	} else {
	  // mid-subtree.

	  if (oldparent->get_dir_auth() != newparent->get_dir_auth()) {
	    dout(10) << " creating subtree for " << dir->dirfrag() << dendl;
	    // if oldparent is auth, subtree is mine; include it.
	    if (le->subtrees.count(oldparent->dirfrag())) {
	      dirs_to_add[dir->dirfrag()] = dir;
	      le->subtrees[dir->dirfrag()].clear();
	    }
	    // if newparent is auth, subtree is a new bound
	    if (le->subtrees.count(newparent->dirfrag())) {
	      dirs_to_add[dir->dirfrag()] = dir;
	      le->subtrees[newparent->dirfrag()].push_back(dir->dirfrag());  // newparent is auth; new bound
	    }
	    newparent = dir;
	  }
	  
	  // see if any old bounds move to the new parent.
	  for (auto& bound : subtrees.at(oldparent)) {
	    if (dir->contains(bound->get_parent_dir()))
	      _move_subtree_map_bound(bound->dirfrag(), oldparent->dirfrag(), newparent->dirfrag(),
				      le->subtrees);
	  }
	}
      }
    }
  }

  // simplify the journaled map.  our in memory map may have more
  // subtrees than needed due to migrations that are just getting
  // started or just completing.  but on replay, the "live" map will
  // be simple and we can do a straight comparison.
  for (auto& [frag, bfrags] : le->subtrees) {
    // 归属尚不明确的子树不能当作普通本地边界合并。
    if (le->ambiguous_subtrees.count(frag))
      continue;
    unsigned i = 0;
    while (i < bfrags.size()) {
      dirfrag_t b = bfrags[i];
      if (le->subtrees.count(b) &&
	  le->ambiguous_subtrees.count(b) == 0) {
	auto& bb = le->subtrees.at(b);
	dout(10) << "simplify: " << frag << " swallowing " << b << " with bounds " << bb << dendl;
	for (auto& r : bb) {
	  bfrags.push_back(r);
        }
	dirs_to_add.erase(b);
	le->subtrees.erase(b);
	bfrags.erase(bfrags.begin() + i);
      } else {
	++i;
      }
    }
  }

  for (auto &p : dirs_to_add) {
    CDir *dir = p.second;
    le->metablob.add_dir_context(dir, EMetaBlob::TO_ROOT);
    le->metablob.add_dir(dir, false);
  }

  dout(15) << " subtrees " << le->subtrees << dendl;
  dout(15) << " ambiguous_subtrees " << le->ambiguous_subtrees << dendl;

  //le->metablob.print(cout);
  le->expire_pos = mds->mdlog->journaler->get_expire_pos();
  return le;
}

void MDCache::dump_resolve_status(Formatter *f) const
{
  f->open_object_section("resolve_status");
  f->dump_stream("resolve_gather") << resolve_gather;
  f->dump_stream("resolve_ack_gather") << resolve_ack_gather;
  f->close_section();
}

// 登记恢复完成通知，并清除非根权威端对根分片的旧归属判断。
void MDCache::resolve_start(MDSContext *resolve_done_)
{
  dout(10) << "resolve_start" << dendl;
  ceph_assert(!resolve_done);
  resolve_done.reset(resolve_done_);

  if (mds->mdsmap->get_root() != mds->get_nodeid()) {
    // if we don't have the root dir, adjust it to UNKNOWN.  during
    // resolve we want mds0 to explicit claim the portion of it that
    // it owns, so that anything beyond its bounds get left as
    // unknown.
    CDir *rootdir = root->get_dirfrag(frag_t());
    if (rootdir)
      adjust_subtree_auth(rootdir, CDIR_AUTH_UNKNOWN);
  }
  resolve_gather = recovery_set;

  resolve_snapclient_commits = mds->snapclient->get_journaled_tids();
}

// 先解决跨 rank 请求，再交换依赖这些请求结果的子树归属。
void MDCache::send_resolves()
{
  send_peer_resolves();

  if (!resolve_done) {
    // I'm survivor: refresh snap cache
    mds->snapclient->sync(
	new MDSInternalContextWrapper(mds,
	  new LambdaContext([this](int r) {
	    maybe_finish_peer_resolve();
	    })
	  )
	);
    dout(10) << "send_resolves waiting for snapclient cache to sync" << dendl;
    return;
  }
  if (!resolve_ack_gather.empty()) {
    dout(10) << "send_resolves still waiting for resolve ack from ("
	     << resolve_ack_gather << ")" << dendl;
    return;
  }
  // 即使确认收齐，只要回滚尚未完成就不能发布边界。
  if (!resolve_need_rollback.empty()) {
    dout(10) << "send_resolves still waiting for rollback to commit on ("
	     << resolve_need_rollback << ")" << dendl;
    return;
  }

  send_subtree_resolves();
}

// 恢复端从重放记录收集未决请求，存活端从活动请求中筛选。
void MDCache::send_peer_resolves()
{
  dout(10) << "send_peer_resolves" << dendl;

  map<mds_rank_t, ref_t<MMDSResolve>> resolves;

  if (mds->is_resolve()) {
    for (auto p = uncommitted_peers.begin();
	 p != uncommitted_peers.end();
	 ++p) {
      mds_rank_t leader = p->second.leader;
      auto &m = resolves[leader];
      if (!m) m = make_message<MMDSResolve>();
      m->add_peer_request(p->first, false);
    }
  } else {
    set<mds_rank_t> resolve_set;
    mds->mdsmap->get_mds_set(resolve_set, MDSMap::STATE_RESOLVE);
    for (auto p = active_requests.begin();
	 p != active_requests.end();
	 ++p) {
      MDRequestRef& mdr = p->second;
      if (!mdr->is_peer())
	continue;
      if (!mdr->peer_did_prepare() && !mdr->committing) {
	continue;
      }
      mds_rank_t leader = mdr->peer_to_mds;
      if (resolve_set.count(leader) || is_ambiguous_peer_update(p->first, leader)) {
	dout(10) << " including uncommitted " << *mdr << dendl;
	if (!resolves.count(leader))
	  resolves[leader] = make_message<MMDSResolve>();
	// 对需要交接 inode 的未决操作附带能力信息，供协调者恢复。
	if (!mdr->committing &&
	    mdr->has_more() && mdr->more()->is_inode_exporter) {
	  // re-send cap exports
	  CInode *in = mdr->more()->rename_inode;
	  map<client_t, Capability::Export> cap_map;
	  in->export_client_caps(cap_map);
	  bufferlist bl;
          MMDSResolve::peer_inode_cap inode_caps(in->ino(), cap_map);
          encode(inode_caps, bl);
	  resolves[leader]->add_peer_request(p->first, bl);
	} else {
	  resolves[leader]->add_peer_request(p->first, mdr->committing);
	}
      }
    }
  }

  for (auto &p : resolves) {
    dout(10) << "sending peer resolve to mds." << p.first << dendl;
    mds->send_message_mds(p.second, p.first);
    resolve_ack_gather.insert(p.first);
  }
}

// 向本轮恢复涉及的其他 rank 发送权威声明和有歧义的导入范围。
void MDCache::send_subtree_resolves()
{
  dout(10) << "send_subtree_resolves" << dendl;

  // 迁移仍在改变边界时推迟发送。
  if (migrator->is_exporting() || migrator->is_importing()) {
    dout(7) << "send_subtree_resolves waiting, imports/exports still in progress" << dendl;
    migrator->show_importing();
    migrator->show_exporting();
    resolves_pending = true;
    return;  // not now
  }

  map<mds_rank_t, ref_t<MMDSResolve>> resolves;
  for (auto p = recovery_set.begin();
       p != recovery_set.end();
       ++p) {
    if (*p == mds->get_nodeid())
      continue;
    if (mds->is_resolve() || mds->mdsmap->is_resolve(*p))
      resolves[*p] = make_message<MMDSResolve>();
  }

  map<dirfrag_t, vector<dirfrag_t> > my_subtrees;
  map<dirfrag_t, vector<dirfrag_t> > my_ambig_imports;

  // known
  for (auto p = subtrees.begin();
       p != subtrees.end();
       ++p) {
    CDir *dir = p->first;

    // only our subtrees
    if (dir->authority().first != mds->get_nodeid()) 
      continue;

    if (mds->is_resolve() && my_ambiguous_imports.count(dir->dirfrag()))
      continue;  // we'll add it below
    
    if (migrator->is_ambiguous_import(dir->dirfrag())) {
      // ambiguous (mid-import)
      set<CDir*> bounds;
      get_subtree_bounds(dir, bounds);
      vector<dirfrag_t> dfls;
      for (auto q = bounds.begin(); q != bounds.end(); ++q)
	dfls.push_back((*q)->dirfrag());

      my_ambig_imports[dir->dirfrag()] = dfls;
      dout(10) << " ambig " << dir->dirfrag() << " " << dfls << dendl;
    } else {
      // not ambiguous.
      for (auto &q : resolves) {
	resolves[q.first]->add_subtree(dir->dirfrag());
      }
      // bounds too
      vector<dirfrag_t> dfls;
      for (auto q = subtrees[dir].begin();
	   q != subtrees[dir].end();
	   ++q) {
	CDir *bound = *q;
	dfls.push_back(bound->dirfrag());
      }

      my_subtrees[dir->dirfrag()] = dfls;
      dout(10) << " claim " << dir->dirfrag() << " " << dfls << dendl;
    }
  }

  // ambiguous
  for (auto p = my_ambiguous_imports.begin();
       p != my_ambiguous_imports.end();
       ++p) {
    my_ambig_imports[p->first] = p->second;
    dout(10) << " ambig " << p->first << " " << p->second << dendl;
  }

  // simplify the claimed subtree.
  // 将相邻的已知本地子树折叠，减少需要传输的中间边界。
  for (auto p = my_subtrees.begin(); p != my_subtrees.end(); ++p) {
    unsigned i = 0;
    while (i < p->second.size()) {
      dirfrag_t b = p->second[i];
      if (my_subtrees.count(b)) {
	auto& bb = my_subtrees[b];
	dout(10) << " simplify: " << p->first << " swallowing " << b << " with bounds " << bb << dendl;
	for (auto r = bb.begin(); r != bb.end(); ++r)
	  p->second.push_back(*r);
	my_subtrees.erase(b);
	p->second.erase(p->second.begin() + i);
      } else {
	++i;
      }
    }
  }

  // send
  for (auto &p : resolves) {
    const ref_t<MMDSResolve> &m = p.second;
    if (mds->is_resolve()) {
      m->add_table_commits(TABLE_SNAP, resolve_snapclient_commits);
    } else {
      m->add_table_commits(TABLE_SNAP, mds->snapclient->get_journaled_tids());
    }
    m->subtrees = my_subtrees;
    m->ambiguous_imports = my_ambig_imports;
    dout(10) << "sending subtee resolve to mds." << p.first << dendl;
    mds->send_message_mds(m, p.first);
  }
  resolves_pending = false;
}

// 确认和回滚两个集合都清空后才重新检查延迟的恢复工作。
void MDCache::maybe_finish_peer_resolve() {
  if (resolve_ack_gather.empty() && resolve_need_rollback.empty()) {
    // snap cache get synced or I'm in resolve state
    if (mds->snapclient->is_synced() || resolve_done)
      send_subtree_resolves();
    process_delayed_resolve();
  }
}

// 对端失效时重置恢复握手，并按请求已推进的阶段决定保留或结束。
void MDCache::handle_mds_failure(mds_rank_t who)
{
  dout(7) << "handle_mds_failure mds." << who << dendl;
  
  dout(1) << "handle_mds_failure mds." << who << " : recovery peers are " << recovery_set << dendl;

  resolve_gather.insert(who);
  // 故障前暂存的归属声明不能继续代表新实例。
  discard_delayed_resolve(who);
  ambiguous_peer_updates.erase(who);

  // 旧实例发送和确认过的重连消息不能替代新实例的握手。
  rejoin_gather.insert(who);
  rejoin_weak_applied.erase(who);
  rejoin_sent.erase(who);        // i need to send another
  rejoin_ack_sent.erase(who);    // i need to send another
  rejoin_ack_gather.erase(who);  // i'll need/get another.

  dout(10) << " resolve_gather " << resolve_gather << dendl;
  dout(10) << " resolve_ack_gather " << resolve_ack_gather << dendl;
  dout(10) << " rejoin_sent " << rejoin_sent << dendl;
  dout(10) << " rejoin_gather " << rejoin_gather << dendl;
  dout(10) << " rejoin_weak_applied " << rejoin_weak_applied << dendl;
  dout(10) << " rejoin_ack_gather " << rejoin_ack_gather << dendl;

 
  // tell the migrator too.
  // 交给迁移器处理与故障端有关的导入导出状态。
  migrator->handle_mds_failure_or_stop(who);

  // tell the balancer too.
  mds->balancer->handle_mds_failure(who);

  // clean up any requests peer to/from this node
  list<MDRequestRef> finish;
  for (auto p = active_requests.begin();
       p != active_requests.end();
       ++p) {
    MDRequestRef& mdr = p->second;
    // peer to the failed node?
    if (mdr->peer_to_mds == who) {
      // 已准备的参与者必须保留裁决依据，不能按普通中断直接丢弃。
      if (mdr->peer_did_prepare()) {
	dout(10) << " peer request " << *mdr << " uncommitted, will resolve shortly" << dendl;
	if (is_ambiguous_peer_update(p->first, mdr->peer_to_mds))
	  remove_ambiguous_peer_update(p->first, mdr->peer_to_mds);

	if (!mdr->more()->waiting_on_peer.empty()) {
	  ceph_assert(mdr->more()->srcdn_auth_mds == mds->get_nodeid());
	  // will rollback, no need to wait
	  mdr->reset_peer_request();
	  mdr->more()->waiting_on_peer.clear();
	}
      // 未准备且未提交的请求可结束，仍在执行或回滚时先标记中止。
      } else if (!mdr->committing) {
	dout(10) << " peer request " << *mdr << " has no prepare, finishing up" << dendl;
	if (mdr->peer_request || mdr->peer_rolling_back())
	  mdr->aborted = true;
	else
	  finish.push_back(mdr);
      }
    }

    if (mdr->is_peer() && mdr->peer_did_prepare()) {
      if (mdr->more()->waiting_on_peer.count(who)) {
	ceph_assert(mdr->more()->srcdn_auth_mds == mds->get_nodeid());
	dout(10) << " peer request " << *mdr << " no longer need rename notity ack from mds."
		 << who << dendl;
	mdr->more()->waiting_on_peer.erase(who);
	// 最后一个等待对象消失时排队重试，避免遍历请求表时重入。
	if (mdr->more()->waiting_on_peer.empty() && mdr->peer_request)
	  mds->queue_waiter(new C_MDS_RetryRequest(this, mdr));
      }

      if (mdr->more()->srcdn_auth_mds == who &&
	  mds->mdsmap->is_clientreplay_or_active_or_stopping(mdr->peer_to_mds)) {
	// rename srcdn's auth mds failed, resolve even I'm a survivor.
	dout(10) << " peer request " << *mdr << " uncommitted, will resolve shortly" << dendl;
	add_ambiguous_peer_update(p->first, mdr->peer_to_mds);
      }
    } else if (mdr->peer_request) {
      const cref_t<MMDSPeerRequest> &peer_req = mdr->peer_request;
      // FIXME: Peer rename request can arrive after we notice mds failure.
      // 	This can cause mds to crash (does not affect integrity of FS).
      if (peer_req->get_op() == MMDSPeerRequest::OP_RENAMEPREP &&
	  peer_req->srcdn_auth == who)
	peer_req->mark_interrupted();
    }
    
    // failed node is peer?
    if (mdr->is_leader() && !mdr->committing) {
      if (mdr->more()->srcdn_auth_mds == who) {
	dout(10) << " leader request " << *mdr << " waiting for rename srcdn's auth mds."
		 << who << " to recover" << dendl;
	ceph_assert(mdr->more()->witnessed.count(who) == 0);
	if (mdr->more()->is_ambiguous_auth)
	  mdr->clear_ambiguous_auth();
	// rename srcdn's auth mds failed, all witnesses will rollback
	mdr->more()->witnessed.clear();
	pending_leaders.erase(p->first);
      }

      if (mdr->more()->witnessed.count(who)) {
	mds_rank_t srcdn_auth = mdr->more()->srcdn_auth_mds;
	if (srcdn_auth >= 0 && mdr->more()->waiting_on_peer.count(srcdn_auth)) {
	  dout(10) << " leader request " << *mdr << " waiting for rename srcdn's auth mds."
		   << mdr->more()->srcdn_auth_mds << " to reply" << dendl;
	  // waiting for the peer (rename srcdn's auth mds), delay sending resolve ack
	  // until either the request is committing or the peer also fails.
	  ceph_assert(mdr->more()->waiting_on_peer.size() == 1);
	  pending_leaders.insert(p->first);
	} else {
	  dout(10) << " leader request " << *mdr << " no longer witnessed by peer mds."
		   << who << " to recover" << dendl;
	  if (srcdn_auth >= 0)
	    ceph_assert(mdr->more()->witnessed.count(srcdn_auth) == 0);

	  // discard this peer's prepare (if any)
	  mdr->more()->witnessed.erase(who);
	}
      }
      
      if (mdr->more()->waiting_on_peer.count(who)) {
	dout(10) << " leader request " << *mdr << " waiting for peer mds." << who
		 << " to recover" << dendl;
	// retry request when peer recovers
	mdr->more()->waiting_on_peer.erase(who);
	if (mdr->more()->waiting_on_peer.empty())
	  mds->wait_for_active_peer(who, new C_MDS_RetryRequest(this, mdr));
      }

      // 终止指向故障端的取锁过程，以便后续重新选择目标。
      if (mdr->locking && mdr->locking_target_mds == who)
	mdr->finish_locking(mdr->locking);
    }
  }

  for (auto p = uncommitted_leaders.begin();
       p != uncommitted_leaders.end();
       ++p) {
    // The failed MDS may have already committed the peer update
    // 仍欠该端确认的协调操作需等恢复流程重新裁定。
    if (p->second.peers.count(who)) {
      p->second.recovering = true;
      p->second.peers.erase(who);
    }
  }

  // 扫描结束后再结束请求，因为清理会修改活动请求表。
  while (!finish.empty()) {
    dout(10) << "cleaning up peer request " << *finish.front() << dendl;
    request_finish(finish.front());
    finish.pop_front();
  }

  // 唤醒两类按编号查找的流程，避免一直等待失效端。
  kick_find_ino_peers(who);
  kick_open_ino_peers(who);

  for (auto p = fragments.begin();
       p != fragments.end(); ) {
    dirfrag_t df = p->first;
    fragment_info_t& info = p->second;

    if (info.is_fragmenting()) {
      // 若故障端是最后一个待确认者，分片操作可释放相应锁。
      if (info.notify_ack_waiting.erase(who) &&
	  info.notify_ack_waiting.empty()) {
	fragment_drop_locks(info);
	p = fragment_maybe_finish(p);
      } else {
	++p;
      }
      continue;
    }

    dout(10) << "cancelling fragment " << df << " bit " << info.bits << dendl;
    std::vector<CDir*> dirs;
    info.dirs.swap(dirs);
    p = fragments.erase(p);
    fragment_unmark_unfreeze_dirs(dirs);
  }

  // MDCache::shutdown_export_strays() always exports strays to mds.0
  if (who == mds_rank_t(0))
    shutdown_exporting_strays.clear();

  show_subtrees();  
}

/*
 * handle_mds_recovery - called on another node's transition 
 * from resolve -> active.
 */
// 对端恢复后收集其权威范围内的等待者，并重启依赖该端的查找。
void MDCache::handle_mds_recovery(mds_rank_t who)
{
  dout(7) << "handle_mds_recovery mds." << who << dendl;

  // exclude all discover waiters. kick_discovers() will do the job
  static const uint64_t i_mask = CInode::WAIT_ANY_MASK & ~CInode::WAIT_DIR;
  static const uint64_t d_mask = CDir::WAIT_ANY_MASK & ~CDir::WAIT_DENTRY;

  MDSContext::vec waiters;

  // wake up any waiters in their subtrees
  // this walks every replica of the recovered rank's subtrees under mds_lock
  uint64_t count = 0;
  for (auto p = subtrees.begin();
       p != subtrees.end();
       ++p) {
    CDir *dir = p->first;

    if (dir->authority().first != who ||
	dir->authority().second == mds->get_nodeid())
      continue;
    ceph_assert(!dir->is_auth());
   
    // wake any waiters
    std::queue<CDir*> q;
    q.push(dir);

    while (!q.empty()) {
      CDir *d = q.front();
      q.pop();

      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();

      d->take_waiting(d_mask, waiters);

      // inode waiters too
      for (auto &p : d->items) {
	if (!(++count % mds->heartbeat_reset_grace()))
	  mds->heartbeat_reset();

	CDentry *dn = p.second;
	CDentry::linkage_t *dnl = dn->get_linkage();
	if (dnl->is_primary()) {
	  dnl->get_inode()->take_waiting(i_mask, waiters);
	  
	  // recurse?
	  auto&& ls = dnl->get_inode()->get_dirfrags();
	  for (const auto& subdir : ls) {
	    // 遇到另一子树根就停止下探，其权威归属要独立判断。
	    if (!subdir->is_subtree_root())
	      q.push(subdir);
	  }
	}
      }
    }
  }

  kick_open_ino_peers(who);
  kick_find_ino_peers(who);

  // queue them up.
  mds->queue_waiters(waiters);
}

// 保存本轮恢复成员快照，供后续交换归属信息使用。
void MDCache::set_recovery_set(set<mds_rank_t>& s) 
{
  dout(7) << "set_recovery_set " << s << dendl;
  recovery_set = s;
}


/*
 * during resolve state, we share resolves to determine who
 * is authoritative for which trees.  we expect to get an resolve
 * from _everyone_ in the recovery_set (the mds cluster at the time of
 * the first failure).
 *
 * This functions puts the passed message before returning
 */
// 区分参与者提交查询与子树声明，前者的裁决可能改变后者。
void MDCache::handle_resolve(const cref_t<MMDSResolve> &m)
{
  dout(7) << "handle_resolve from " << m->get_source() << dendl;
  mds_rank_t from = mds_rank_t(m->get_source().num());

  if (mds->get_state() < MDSMap::STATE_RESOLVE) {
    if (mds->get_want_state() == CEPH_MDS_STATE_RESOLVE) {
      mds->wait_for_resolve(new C_MDS_RetryMessage(mds, m));
      return;
    }
    // wait until we reach the resolve stage!
    return;
  }

  discard_delayed_resolve(from);

  // ambiguous peer requests?
  if (!m->peer_requests.empty()) {
    if (mds->is_clientreplay() || mds->is_active() || mds->is_stopping()) {
      for (auto p = m->peer_requests.begin(); p != m->peer_requests.end(); ++p) {
	// 协调端更新尚未安全时延迟答复，避免过早要求参与端提交。
	if (uncommitted_leaders.count(p->first) && !uncommitted_leaders[p->first].safe) {
	  ceph_assert(!p->second.committing);
	  pending_leaders.insert(p->first);
	}
      }

      if (!pending_leaders.empty()) {
	dout(10) << " still have pending updates, delay processing peer resolve" << dendl;
	delayed_resolve[from] = m;
	return;
      }
    }

    auto ack = make_message<MMDSResolveAck>();
    for (const auto &p : m->peer_requests) {
      // 用未决协调记录判断请求能否提交，并按需接收迁入能力。
      if (uncommitted_leaders.count(p.first)) {  //mds->sessionmap.have_completed_request(p.first)) {
	// COMMIT
	if (p.second.committing) {
	  // already committing, waiting for the OP_COMMITTED peer reply
	  dout(10) << " already committing peer request " << p << " noop "<< dendl;
	} else {
	  dout(10) << " ambiguous peer request " << p << " will COMMIT" << dendl;
	  ack->add_commit(p.first);
	}
	uncommitted_leaders[p.first].peers.insert(from);   // wait for peer OP_COMMITTED before we log ECommitted

	if (p.second.inode_caps.length() > 0) {
	  // peer wants to export caps (rename)
	  ceph_assert(mds->is_resolve());
          MMDSResolve::peer_inode_cap inode_caps;
	  auto q = p.second.inode_caps.cbegin();
          decode(inode_caps, q);
	  inodeno_t ino = inode_caps.ino;
	  map<client_t,Capability::Export> cap_exports = inode_caps.cap_exports;
	  ceph_assert(get_inode(ino));

	  for (auto q = cap_exports.begin();
	      q != cap_exports.end();
	      ++q) {
	    Capability::Import& im = rejoin_imported_caps[from][ino][q->first];
	    im.cap_id = ++last_cap_id; // assign a new cap ID
	    im.issue_seq = 1;
	    im.mseq = q->second.mseq;

	    Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(q->first.v));
	    if (session)
	      rejoin_client_map.emplace(q->first, session->info.inst);
	  }

	  // will process these caps in rejoin stage
	  rejoin_peer_exports[ino].first = from;
	  rejoin_peer_exports[ino].second.swap(cap_exports);

	  // send information of imported caps back to peer
	  encode(rejoin_imported_caps[from][ino], ack->commit[p.first]);
	}
      } else {
	// ABORT
	dout(10) << " ambiguous peer request " << p << " will ABORT" << dendl;
	ceph_assert(!p.second.committing);
	ack->add_abort(p.first);
      }
    }
    mds->send_message(ack, m->get_connection());
    return;
  }

  // 本端还有裁决或回滚未完成时暂存子树声明。
  if (!resolve_ack_gather.empty() || !resolve_need_rollback.empty()) {
    dout(10) << "delay processing subtree resolve" << dendl;
    delayed_resolve[from] = m;
    return;
  }

  bool survivor = false;
  // am i a surviving ambiguous importer?
  if (mds->is_clientreplay() || mds->is_active() || mds->is_stopping()) {
    survivor = true;
    // check for any import success/failure (from this node)
    auto p = my_ambiguous_imports.begin();
    while (p != my_ambiguous_imports.end()) {
      CDir *dir = get_dirfrag(p->first);
      ceph_assert(dir);
      dout(10) << "checking ambiguous import " << *dir << dendl;
      if (migrator->is_importing(dir->dirfrag()) &&
	  migrator->get_import_peer(dir->dirfrag()) == from) {
	ceph_assert(migrator->get_import_state(dir->dirfrag()) == Migrator::IMPORT_ACKING);
	
	// check if sender claims the subtree
	bool claimed_by_sender = false;
	for (const auto &q : m->subtrees) {
	  // an ambiguous import won't race with a refragmentation; it's appropriate to force here.
	  CDir *base = get_force_dirfrag(q.first, false);
	  if (!base || !base->contains(dir)) 
	    continue;  // base not dir or an ancestor of dir, clearly doesn't claim dir.

	  bool inside = true;
	  set<CDir*> bounds;
	  get_force_dirfrag_bound_set(q.second, bounds);
	  for (auto p = bounds.begin(); p != bounds.end(); ++p) {
	    CDir *bound = *p;
	    if (bound->contains(dir)) {
	      inside = false;  // nope, bound is dir or parent of dir, not inside.
	      break;
	    }
	  }
	  if (inside)
	    claimed_by_sender = true;
	}

	p = my_ambiguous_imports.erase(p);  // no longer ambiguous.
	// 对端仍声称拥有导入区域时，本端不能同时完成该导入。
	if (claimed_by_sender) {
	  dout(7) << "ambiguous import failed on " << *dir << dendl;
	  migrator->import_reverse(dir);
	} else {
	  dout(7) << "ambiguous import succeeded on " << *dir << dendl;
	  migrator->import_finish(dir, true);
	}
      } else
	++p;
    }
  }    

  // update my dir_auth values
  //   need to do this on recoverying nodes _and_ bystanders (to resolve ambiguous
  //   migrations between other nodes)
  for (const auto& p : m->subtrees) {
    dout(10) << "peer claims " << p.first << " bounds " << p.second << dendl;
    CDir *dir = get_force_dirfrag(p.first, !survivor);
    if (!dir)
      continue;
    // 仅接管对方声明的有界范围，再合并相邻的同权威子树。
    adjust_bounded_subtree_auth(dir, p.second, from);
    try_subtree_merge(dir);
  }

  show_subtrees();

  // note ambiguous imports too
  for (const auto& p : m->ambiguous_imports) {
    dout(10) << "noting ambiguous import on " << p.first << " bounds " << p.second << dendl;
    other_ambiguous_imports[from][p.first] = p.second;
  }

  // learn other mds' pendina snaptable commits. later when resolve finishes, we will reload
  // snaptable cache from snapserver. By this way, snaptable cache get synced among all mds
  for (const auto& p : m->table_clients) {
    dout(10) << " noting " << get_mdstable_name(p.type)
	     << " pending_commits " << p.pending_commits << dendl;
    MDSTableClient *client = mds->get_table_client(p.type);
    for (const auto& q : p.pending_commits)
      client->notify_commit(q);
  }
  
  // did i get them all?
  resolve_gather.erase(from);
  
  maybe_resolve_finish();
}

// 先移出本轮消息，重入时仍不能处理的消息可以再次排队。
void MDCache::process_delayed_resolve()
{
  dout(10) << "process_delayed_resolve" << dendl;
  map<mds_rank_t, cref_t<MMDSResolve>> tmp;
  tmp.swap(delayed_resolve);
  // 再次走完整接收逻辑，允许新出现的依赖把消息重新推迟。
  for (auto &p : tmp) {
    handle_resolve(p.second);
  }
}

// 删除指定发送者失效或已被取代的声明。
void MDCache::discard_delayed_resolve(mds_rank_t who)
{
  delayed_resolve.erase(who);
}

// 等所有成员声明到齐，再消除导入歧义并重算权威标记。
void MDCache::maybe_resolve_finish()
{
  ceph_assert(resolve_ack_gather.empty());
  ceph_assert(resolve_need_rollback.empty());

  if (!resolve_gather.empty()) {
    dout(10) << "maybe_resolve_finish still waiting for resolves ("
	     << resolve_gather << ")" << dendl;
    return;
  }

  dout(10) << "maybe_resolve_finish got all resolves+resolve_acks, done." << dendl;
  disambiguate_my_imports();
  finish_committed_leaders();

  if (resolve_done) {
    ceph_assert(mds->is_resolve());
    // 先删除已失去父链接的残留对象，再沿最终目录树重建归属。
    trim_unlinked_inodes();
    recalc_auth_bits(false);
    // 交出唯一完成回调，恢复状态机可以进入下一阶段。
    resolve_done.release()->complete(0);
  } else {
    // I am survivor.
    maybe_send_pending_rejoins();
  }
}

// 按协调者回执分别推进提交和撤销，回滚日志可能延后整个阶段。
void MDCache::handle_resolve_ack(const cref_t<MMDSResolveAck> &ack)
{
  dout(10) << "handle_resolve_ack " << *ack << " from " << ack->get_source() << dendl;
  mds_rank_t from = mds_rank_t(ack->get_source().num());

  // 已经处理或发送端尚未进入裁决阶段的确认不再采纳。
  if (!resolve_ack_gather.count(from) ||
      mds->mdsmap->get_state(from) < MDSMap::STATE_RESOLVE) {
    return;
  }

  if (ambiguous_peer_updates.count(from)) {
    ceph_assert(mds->mdsmap->is_clientreplay_or_active_or_stopping(from));
    ceph_assert(mds->is_clientreplay() || mds->is_active() || mds->is_stopping());
  }

  for (const auto &p : ack->commit) {
    dout(10) << " commit on peer " << p.first << dendl;
    
    if (ambiguous_peer_updates.count(from)) {
      remove_ambiguous_peer_update(p.first, from);
      continue;
    }

    if (mds->is_resolve()) {
      // replay
      MDPeerUpdate *su = get_uncommitted_peer(p.first, from);
      ceph_assert(su);

      // log commit
      // 重放恢复时补写参与端提交日志，完成后再通知协调端。
      mds->mdlog->submit_entry(new EPeerUpdate(mds->mdlog, "unknown", p.first, from,
						      EPeerUpdate::OP_COMMIT, su->origop),
				     new C_MDC_PeerCommit(this, from, p.first));
      mds->mdlog->flush();

      // 本地未决记录此时即可撤销，发回 OP_COMMITTED 仍由上面的日志回调负责。
      finish_uncommitted_peer(p.first);
    } else {
      MDRequestRef mdr = request_get(p.first);
      // information about leader imported caps
      if (p.second.length() > 0)
	mdr->more()->inode_import.share(p.second);

      ceph_assert(mdr->peer_request == 0);  // shouldn't be doing anything!
      request_finish(mdr);
    }
  }

  for (const auto &metareq : ack->abort) {
    dout(10) << " abort on peer " << metareq << dendl;

    if (mds->is_resolve()) {
      MDPeerUpdate *su = get_uncommitted_peer(metareq, from);
      ceph_assert(su);

      // perform rollback (and journal a rollback entry)
      // note: this will hold up the resolve a bit, until the rollback entries journal.
      MDRequestRef null_ref;
      // 依据原操作解释回滚数据，分别恢复链接、改名或删除目录前的状态。
      switch (su->origop) {
      case EPeerUpdate::LINK:
	mds->server->do_link_rollback(su->rollback, from, null_ref);
	break;
      case EPeerUpdate::RENAME:
	mds->server->do_rename_rollback(su->rollback, from, null_ref);
	break;
      case EPeerUpdate::RMDIR:
	mds->server->do_rmdir_rollback(su->rollback, from, null_ref);
	break;
      default:
	ceph_abort();
      }
    } else {
      MDRequestRef mdr = request_get(metareq);
      mdr->aborted = true;
      if (mdr->peer_request) {
	// 准备记录仍可能正在写日志，先保留待回滚条件。
	if (mdr->peer_did_prepare()) // journaling peer prepare ?
	  add_rollback(metareq, from);
      } else {
	request_finish(mdr);
      }
    }
  }

  if (!ambiguous_peer_updates.count(from)) {
    resolve_ack_gather.erase(from);
    maybe_finish_peer_resolve();
  }
}

// 按请求号保存参与端未决状态，并跟踪回滚仍需的旧目录和脱链对象。
void MDCache::add_uncommitted_peer(metareqid_t reqid, LogSegmentRef const& ls, mds_rank_t leader, MDPeerUpdate *su)
{
  auto const &ret = uncommitted_peers.emplace(std::piecewise_construct,
                                               std::forward_as_tuple(reqid),
                                               std::forward_as_tuple());
  ceph_assert(ret.second);
  ls->uncommitted_peers.insert(reqid);
  upeer &u = ret.first->second;
  u.leader = leader;
  u.ls = ls;
  u.su = su;
  if (su == nullptr) {
    return;
  }
  for(auto p = su->olddirs.begin(); p != su->olddirs.end(); ++p)
    uncommitted_peer_rename_olddir[*p]++;
  for(auto p = su->unlinked.begin(); p != su->unlinked.end(); ++p)
    uncommitted_peer_unlink[*p]++;
}

// 撤销未决记录，最后一个使用者退出时才能回收保留的对象。
void MDCache::finish_uncommitted_peer(metareqid_t reqid, bool assert_exist)
{
  auto it = uncommitted_peers.find(reqid);
  if (it == uncommitted_peers.end()) {
    ceph_assert(!assert_exist);
    return;
  }
  upeer &u = it->second;
  MDPeerUpdate* su = u.su;

  if (!u.waiters.empty()) {
    mds->queue_waiters(u.waiters);
  }
  u.ls->uncommitted_peers.erase(reqid);
  uncommitted_peers.erase(it);

  if (su == nullptr) {
    return;
  }
  // discard the non-auth subtree we renamed out of
  for(auto p = su->olddirs.begin(); p != su->olddirs.end(); ++p) {
    CInode *diri = *p;
    auto it = uncommitted_peer_rename_olddir.find(diri);
    ceph_assert(it != uncommitted_peer_rename_olddir.end());
    it->second--;
    // 同一旧目录可能被多次改名引用，计数清零才检查子树回收。
    if (it->second == 0) {
      uncommitted_peer_rename_olddir.erase(it);
      auto&& ls = diri->get_dirfrags();
      for (const auto& dir : ls) {
	CDir *root = get_subtree_root(dir);
	if (root->get_dir_auth() == CDIR_AUTH_UNDEF) {
	  try_trim_non_auth_subtree(root);
	  if (dir != root)
	    break;
	}
      }
    } else
      ceph_assert(it->second > 0);
  }
  // removed the inodes that were unlinked by peer update
  for(auto p = su->unlinked.begin(); p != su->unlinked.end(); ++p) {
    CInode *in = *p;
    auto it = uncommitted_peer_unlink.find(in);
    ceph_assert(it != uncommitted_peer_unlink.end());
    it->second--;
    if (it->second == 0) {
      uncommitted_peer_unlink.erase(it);
      // 已重新挂接的 inode 不再作为脱链残留处理。
      if (!in->get_projected_parent_dn())
	mds->mdcache->remove_inode_recursive(in);
    } else
      ceph_assert(it->second > 0);
  }
  delete su;
}

// 请求号与协调端都匹配时才返回对应的参与端更新。
MDPeerUpdate* MDCache::get_uncommitted_peer(metareqid_t reqid, mds_rank_t leader)
{

  MDPeerUpdate* su = nullptr;
  auto it = uncommitted_peers.find(reqid);
  if (it != uncommitted_peers.end() &&
      it->second.leader == leader) {
    su = it->second.su;
  }
  return su;
}

// 回滚完成后移出等待集合，并重新检查能否发送子树声明。
void MDCache::finish_rollback(metareqid_t reqid, const MDRequestRef& mdr) {
  auto p = resolve_need_rollback.find(reqid);
  ceph_assert(p != resolve_need_rollback.end());
  // 重放恢复时可能没有活请求，只能按请求号释放未决记录。
  if (mds->is_resolve()) {
    finish_uncommitted_peer(reqid, false);
  } else if (mdr) {
    finish_uncommitted_peer(mdr->reqid, mdr->more()->peer_update_journaled);
  }
  resolve_need_rollback.erase(p);
  maybe_finish_peer_resolve();
}

// 用其他 rank 的导入记录补齐尚未确定的权威范围。
void MDCache::disambiguate_other_imports()
{
  dout(10) << "disambiguate_other_imports" << dendl;

  bool recovering = !(mds->is_clientreplay() || mds->is_active() || mds->is_stopping());
  // other nodes' ambiguous imports
  for (auto p = other_ambiguous_imports.begin();
       p != other_ambiguous_imports.end();
       ++p) {
    mds_rank_t who = p->first;
    dout(10) << "ambiguous imports for mds." << who << dendl;

    for (auto q = p->second.begin();
	 q != p->second.end();
	 ++q) {
      dout(10) << " ambiguous import " << q->first << " bounds " << q->second << dendl;
      // an ambiguous import will not race with a refragmentation; it's appropriate to force here.
      CDir *dir = get_force_dirfrag(q->first, recovering);
      if (!dir) continue;

      if (dir->is_ambiguous_auth() ||	// works for me_ambig or if i am a surviving bystander
	  dir->authority() == CDIR_AUTH_UNDEF) { // resolving
	dout(10) << "  mds." << who << " did import " << *dir << dendl;
	adjust_bounded_subtree_auth(dir, q->second, who);
	try_subtree_merge(dir);
      } else {
	dout(10) << "  mds." << who << " did not import " << *dir << dendl;
      }
    }
  }
  other_ambiguous_imports.clear();
}

// 结合其他成员的声明，逐一为本地未决导入记录成功或取消。
void MDCache::disambiguate_my_imports()
{
  dout(10) << "disambiguate_my_imports" << dendl;

  if (!mds->is_resolve()) {
    ceph_assert(my_ambiguous_imports.empty());
    return;
  }

  disambiguate_other_imports();

  // my ambiguous imports
  mds_authority_t me_ambig(mds->get_nodeid(), mds->get_nodeid());
  while (!my_ambiguous_imports.empty()) {
    auto q = my_ambiguous_imports.begin();

    CDir *dir = get_dirfrag(q->first);
    ceph_assert(dir);
    
    // 权威已被其他声明确定时撤销本地导入并尝试清理副本。
    if (dir->authority() != me_ambig) {
      dout(10) << "ambiguous import auth known, must not be me " << *dir << dendl;
      cancel_ambiguous_import(dir);

      mds->mdlog->submit_entry(new EImportFinish(dir, false));

      // subtree may have been swallowed by another node claiming dir
      // as their own.
      CDir *root = get_subtree_root(dir);
      if (root != dir)
	dout(10) << "  subtree root is " << *root << dendl;
      ceph_assert(root->dir_auth.first != mds->get_nodeid());  // no us!
      try_trim_non_auth_subtree(root);
    } else {
      dout(10) << "ambiguous import auth unclaimed, must be me " << *dir << dendl;
      finish_ambiguous_import(q->first);
      mds->mdlog->submit_entry(new EImportFinish(dir, true));
    }
  }
  ceph_assert(my_ambiguous_imports.empty());
  mds->mdlog->flush();

  // verify all my subtrees are unambiguous!
  for (auto p = subtrees.begin();
       p != subtrees.end();
       ++p) {
    CDir *dir = p->first;
    if (dir->is_ambiguous_dir_auth()) {
      dout(0) << "disambiguate_imports uh oh, dir_auth is still ambiguous for " << *dir << dendl;
    }
    ceph_assert(!dir->is_ambiguous_dir_auth());
  }

  show_subtrees();
}


// 按导入根保存编号形式的下界，供恢复阶段重建范围。
void MDCache::add_ambiguous_import(dirfrag_t base, const vector<dirfrag_t>& bounds) 
{
  ceph_assert(my_ambiguous_imports.count(base) == 0);
  my_ambiguous_imports[base] = bounds;
}


// 将当前目录指针转换成可跨恢复阶段保存的分片编号。
void MDCache::add_ambiguous_import(CDir *base, const set<CDir*>& bounds)
{
  // make a list
  vector<dirfrag_t> binos;
  for (auto p = bounds.begin();
       p != bounds.end();
       ++p) 
    binos.push_back((*p)->dirfrag());
  
  // note: this can get called twice if the exporter fails during recovery
  if (my_ambiguous_imports.count(base->dirfrag()))
    my_ambiguous_imports.erase(base->dirfrag());

  add_ambiguous_import(base->dirfrag(), binos);
}

// 移除被否决的导入声明，避免后续再次认领。
void MDCache::cancel_ambiguous_import(CDir *dir)
{
  dirfrag_t df = dir->dirfrag();
  ceph_assert(my_ambiguous_imports.count(df));
  dout(10) << "cancel_ambiguous_import " << df
	   << " bounds " << my_ambiguous_imports[df]
	   << " " << *dir
	   << dendl;
  my_ambiguous_imports.erase(df);
}

// 用保存的下界把导入区域划给本 rank，再尝试消除冗余边界。
void MDCache::finish_ambiguous_import(dirfrag_t df)
{
  ceph_assert(my_ambiguous_imports.count(df));
  vector<dirfrag_t> bounds;
  bounds.swap(my_ambiguous_imports[df]);
  my_ambiguous_imports.erase(df);
  
  dout(10) << "finish_ambiguous_import " << df
	   << " bounds " << bounds
	   << dendl;
  CDir *dir = get_dirfrag(df);
  ceph_assert(dir);
  
  // adjust dir_auth, import maps
  adjust_bounded_subtree_auth(dir, bounds, mds->get_nodeid());
  try_subtree_merge(dir);
}

// 只沿主链接递归销毁子对象，远程链接不拥有目标 inode。
void MDCache::remove_inode_recursive(CInode *in)
{
  dout(10) << "remove_inode_recursive " << *in << dendl;
  auto&& ls = in->get_dirfrags();
  for (const auto& subdir : ls) {
    dout(10) << " removing dirfrag " << *subdir << dendl;
    auto it = subdir->items.begin();
    while (it != subdir->items.end()) {
      CDentry *dn = it->second;
      ++it;
      CDentry::linkage_t *dnl = dn->get_linkage();
      if (dnl->is_primary()) {
	CInode *tin = dnl->get_inode();
	subdir->unlink_inode(dn, false);
	remove_inode_recursive(tin);
      }
      subdir->remove_dentry(dn);
    }
    
    if (subdir->is_subtree_root()) 
      remove_subtree(subdir);
    in->close_dirfrag(subdir->dirfrag().frag);
  }
  remove_inode(in);
}

// 尝试逐层淘汰副本，返回真表示遇到不能继续的边界或引用。
bool MDCache::expire_recursive(CInode *in, expiremap &expiremap)
{
  ceph_assert(!in->is_auth());

  dout(10) << __func__ << ":" << *in << dendl;

  // Recurse into any dirfrags beneath this inode
  auto&& ls = in->get_dirfrags();
  for (const auto& subdir : ls) {
    if (!in->is_mdsdir() && subdir->is_subtree_root()) {
      dout(10) << __func__ << ": stray still has subtree " << *in << dendl;
      return true;
    }

    for (auto it = subdir->items.begin(); it != subdir->items.end();) {
      CDentry *dn = it->second;
      it++;
      CDentry::linkage_t *dnl = dn->get_linkage();
      if (dnl->is_primary()) {
	CInode *tin = dnl->get_inode();

        /* Remote strays with linkage (i.e. hardlinks) should not be
         * expired, because they may be the target of
         * a rename() as the owning MDS shuts down */
        // 仍有链接的普通对象可能属于其他路径，不能随暂存树一起清除。
        if (!tin->is_stray() && tin->get_inode()->nlink) {
          dout(10) << __func__ << ": stray still has linkage " << *tin << dendl;
          return true;
        }

	const bool abort = expire_recursive(tin, expiremap);
        if (abort) {
          return true;
        }
      }
      if (dn->lru_is_expireable()) {
        trim_dentry(dn, expiremap);
      } else {
        dout(10) << __func__ << ": stray dn is not expireable " << *dn << dendl;
        return true;
      }
    }
  }

  return false;
}

// 先收集失去父项的非基础对象，再递归删除以免破坏索引迭代。
void MDCache::trim_unlinked_inodes()
{
  dout(7) << "trim_unlinked_inodes" << dendl;
  int count = 0;
  vector<CInode*> q;
  for (auto &p : inode_map) {
    CInode *in = p.second;
    if (in->get_parent_dn() == NULL && !in->is_base()) {
      dout(7) << " will trim from " << *in << dendl;
      q.push_back(in);
    }

    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }
  for (auto& in : q) {
    remove_inode_recursive(in);

    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }
}

/** recalc_auth_bits()
 * once subtree auth is disambiguated, we need to adjust all the 
 * auth and dirty bits in our cache before moving on.
 */
// 根据最终子树归属逐层重建分片、目录项和主链接目标的权威位。
void MDCache::recalc_auth_bits(bool replay)
{
  dout(7) << "recalc_auth_bits " << (replay ? "(replay)" : "") <<  dendl;

  if (root) {
    root->inode_auth.first = mds->mdsmap->get_root();
    bool auth = mds->get_nodeid() == root->inode_auth.first;
    if (auth) {
      root->state_set(CInode::STATE_AUTH);
    } else {
      root->state_clear(CInode::STATE_AUTH);
      if (!replay)
	root->state_set(CInode::STATE_REJOINING);
    }
  }

  set<CInode*> subtree_inodes;
  for (auto p = subtrees.begin();
       p != subtrees.end();
       ++p) {
    if (p->first->dir_auth.first == mds->get_nodeid())
      subtree_inodes.insert(p->first->inode);
  }

  // this walks the entire cache under mds_lock
  uint64_t count = 0;

  for (auto p = subtrees.begin();
       p != subtrees.end();
       ++p) {
    if (p->first->inode->is_mdsdir()) {
      CInode *in = p->first->inode;
      bool auth = in->ino() == MDS_INO_MDSDIR(mds->get_nodeid());
      if (auth) {
	in->state_set(CInode::STATE_AUTH);
      } else {
	in->state_clear(CInode::STATE_AUTH);
	if (!replay)
	  in->state_set(CInode::STATE_REJOINING);
      }
    }

    std::queue<CDir*> dfq;  // dirfrag queue
    dfq.push(p->first);

    bool auth = p->first->authority().first == mds->get_nodeid();
    dout(10) << " subtree auth=" << auth << " for " << *p->first << dendl;

    while (!dfq.empty()) {
      CDir *dir = dfq.front();
      dfq.pop();

      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();

      // dir
      if (auth) {
	dir->state_set(CDir::STATE_AUTH);
      } else {
	dir->state_clear(CDir::STATE_AUTH);
	// 非重放阶段才清理降为副本后不应继续承担的脏状态。
	if (!replay) {
	  // close empty non-auth dirfrag
	  if (!dir->is_subtree_root() && dir->get_num_any() == 0) {
	    dir->inode->close_dirfrag(dir->get_frag());
	    continue;
	  }
	  dir->state_set(CDir::STATE_REJOINING);
	  dir->state_clear(CDir::STATE_COMPLETE);
	  if (dir->is_dirty())
	    dir->mark_clean();
	}
      }

      // dentries in this dir
      for (auto &p : dir->items) {
	if (!(++count % mds->heartbeat_reset_grace()))
	  mds->heartbeat_reset();

	// dn
	CDentry *dn = p.second;
	CDentry::linkage_t *dnl = dn->get_linkage();
	if (auth) {
	  dn->mark_auth();
	} else {
	  dn->clear_auth();
	  if (!replay) {
	    dn->state_set(CDentry::STATE_REJOINING);
	    if (dn->is_dirty())
	      dn->mark_clean();
	  }
	}

	// 只有主链接目标继承所在分片的权威判断。
	if (dnl->is_primary()) {
	  // inode
	  CInode *in = dnl->get_inode();
	  if (auth) {
	    in->state_set(CInode::STATE_AUTH);
	  } else {
	    in->state_clear(CInode::STATE_AUTH);
	    if (!replay) {
	      in->state_set(CInode::STATE_REJOINING);
	      if (in->is_dirty())
		in->mark_clean();
	      if (in->is_dirty_parent())
		in->clear_dirty_parent();
	      // avoid touching scatterlocks for our subtree roots!
	      if (subtree_inodes.count(in) == 0)
		in->clear_scatter_dirty();
	    }
	  }
	  // recurse?
	  if (in->is_dir()) {
	    auto&& dfv = in->get_nested_dirfrags();
            for (const auto& dir : dfv) {
              dfq.push(dir);
            }
          }
	}
      }
    }
  }
  
  show_subtrees();
  show_cache();
}



// ===========================================================================
// REJOIN

/*
 * notes on scatterlock recovery:
 *
 * - recovering inode replica sends scatterlock data for any subtree
 *   roots (the only ones that are possibly dirty).
 *
 * - surviving auth incorporates any provided scatterlock data.  any
 *   pending gathers are then finished, as with the other lock types.
 *
 * that takes care of surviving auth + (recovering replica)*.
 *
 * - surviving replica sends strong_inode, which includes current
 *   scatterlock state, AND any dirty scatterlock data.  this
 *   provides the recovering auth with everything it might need.
 * 
 * - recovering auth must pick initial scatterlock state based on
 *   (weak|strong) rejoins.
 *   - always assimilate scatterlock data (it can't hurt)
 *   - any surviving replica in SCATTER state -> SCATTER.  otherwise, SYNC.
 *   - include base inode in ack for all inodes that saw scatterlock content
 *
 * also, for scatter gather,
 *
 * - auth increments {frag,r}stat.version on completion of any gather.
 *
 * - auth incorporates changes in a gather _only_ if the version
 *   matches.
 *
 * - replica discards changes any time the scatterlock syncs, and
 *   after recovery.
 */

void MDCache::dump_rejoin_status(Formatter *f) const
{
  f->open_object_section("rejoin_status");
  f->dump_stream("rejoin_gather") << rejoin_gather;
  f->dump_stream("rejoin_weak_applied") << rejoin_weak_applied;
  f->dump_stream("rejoin_ack_gather") << rejoin_ack_gather;
  f->dump_unsigned("num_opening_inodes", cap_imports_num_opening);
  f->close_section();
}

// 将本端也放入重连等待集合，用它表示能力涉及的 inode 尚未打开完毕。
void MDCache::rejoin_start(MDSContext *rejoin_done_)
{
  dout(10) << "rejoin_start" << dendl;
  ceph_assert(!rejoin_done);
  rejoin_done.reset(rejoin_done_);

  rejoin_gather = recovery_set;
  // need finish opening cap inodes before sending cache rejoins
  rejoin_gather.insert(mds->get_nodeid());
  process_imported_caps();
}

/*
 * rejoin phase!
 *
 * this initiates rejoin.  it should be called before we get any
 * rejoin or rejoin_ack messages (or else mdsmap distribution is broken).
 *
 * we start out by sending rejoins to everyone in the recovery set.
 *
 * if we are rejoin, send OP_WEAK for all regions in our cache, but only
 * to peers that have already reached rejoin (or later). peers still below
 * rejoin (failed, replay, resolve, or reconnect) are skipped and retried
 * from handle_mds_map once they catch up.
 * if we are active|stopping, send only to nodes that are rejoining.
 */
// 按本端是否正在恢复，分别发送弱声明或带锁状态的强声明。
void MDCache::rejoin_send_rejoins()
{
  dout(10) << "rejoin_send_rejoins with recovery_set " << recovery_set << dendl;

  // Hold every rejoin send, including a survivor's OP_STRONG, so a test can
  // fail a peer and release the send while that peer is still below rejoin.
  if (unlikely(g_conf().get_val<bool>("mds_defer_rejoin_send_for_testing"))) {
    dout(1) << "rejoin_send_rejoins deferred by mds_defer_rejoin_send_for_testing" << dendl;
    rejoins_pending = true;
    return;
  }

  // 本地能力归属未查清时，尚不能确定应向谁导出能力。
  if (rejoin_gather.count(mds->get_nodeid())) {
    dout(7) << "rejoin_send_rejoins still processing imported caps, delaying" << dendl;
    rejoins_pending = true;
    return;
  }
  // 子树权威尚未裁定时推迟交换副本清单。
  if (!resolve_gather.empty()) {
    dout(7) << "rejoin_send_rejoins still waiting for resolves ("
	    << resolve_gather << ")" << dendl;
    rejoins_pending = true;
    return;
  }

  ceph_assert(!migrator->is_importing());
  ceph_assert(!migrator->is_exporting());

  if (!mds->is_rejoin()) {
    // Survivor: expect OP_WEAK from peers that are currently rejoining.
    // Fresh ranks that skipped handle_mds_failure() otherwise crash on
    // rejoin_gather.count(from) when the first OP_WEAK arrives.
    for (const auto& rank : recovery_set) {
      if (rank == mds->get_nodeid() || rejoin_weak_applied.count(rank))
	continue;
      if (mds->mdsmap->is_rejoin(rank))
	rejoin_gather.insert(rank);
    }
    disambiguate_other_imports();
  }

  map<mds_rank_t, ref_t<MMDSCacheRejoin>> rejoins;
  bool delayed = false;

  // if i am rejoining, send a rejoin to everyone already in rejoin or later.
  // otherwise, just send to others who are rejoining.
  for (const auto& rank : recovery_set) {
    if (rank == mds->get_nodeid())  continue;  // nothing to myself!
    if (rejoin_sent.count(rank)) continue;     // already sent a rejoin to this node!
    if (mds->is_rejoin()) {
      auto st = mds->mdsmap->get_state(rank);
      // 对端尚未进入重连阶段，保留待发标记供映射更新时补发。
      if (st < MDSMap::STATE_REJOIN) {
	// Still owed an OP_WEAK: failed (STATE_NULL), replay, resolve,
	// or reconnect. rejoins_pending retries this from handle_mds_map
	// once the peer reaches rejoin.
	dout(7) << "rejoin_send_rejoins peer mds." << rank
		<< " not yet rejoin (state "
		<< ceph_mds_state_name(st) << "), delaying OP_WEAK" << dendl;
	delayed = true;
	continue;
      }
      rejoins[rank] = make_message<MMDSCacheRejoin>(MMDSCacheRejoin::OP_WEAK);
    } else if (mds->mdsmap->is_rejoin(rank))
      rejoins[rank] = make_message<MMDSCacheRejoin>(MMDSCacheRejoin::OP_STRONG);
  }

  // 恢复端按目标 rank 汇集导出的能力及关联会话。
  if (mds->is_rejoin()) {
    map<client_t, pair<Session*, set<mds_rank_t> > > client_exports;
    for (auto& p : cap_exports) {
      mds_rank_t target = p.second.first;
      if (rejoins.count(target) == 0)
	continue;
      for (auto q = p.second.second.begin(); q != p.second.second.end(); ) {
	Session *session = nullptr;
	auto it = client_exports.find(q->first);
	if (it != client_exports.end()) {
	  session = it->second.first;
	  if (session)
	    it->second.second.insert(target);
	} else {
	  session = mds->sessionmap.get_session(entity_name_t::CLIENT(q->first.v));
	  auto& r = client_exports[q->first];
	  r.first = session;
	  if (session)
	    r.second.insert(target);
	}
	if (session) {
	  ++q;
	} else {
	  // remove reconnect with no session
	  q = p.second.second.erase(q);
	}
      }
      rejoins[target]->cap_exports[p.first] = p.second.second;
    }
    for (auto& p : client_exports) {
      Session *session = p.second.first;
      for (auto& q : p.second.second) {
	auto rejoin =  rejoins[q];
	rejoin->client_map[p.first] = session->info.inst;
	rejoin->client_metadata_map[p.first] = session->info.client_metadata;
      }
    }
  }
  
  
  // check all subtrees
  // this walks every replica of the rejoining ranks' subtrees under mds_lock
  uint64_t count = 0;
  for (auto p = subtrees.begin();
       p != subtrees.end();
       ++p) {
    CDir *dir = p->first;
    ceph_assert(dir->is_subtree_root());
    if (dir->is_ambiguous_dir_auth()) {
      // exporter is recovering, importer is survivor.
      if (!rejoins.count(dir->authority().first)) {
	if (!rejoin_sent.count(dir->authority().first)) {
	  dout(7) << "rejoin_send_rejoins delaying ambiguous subtree " << *dir
		  << " until exporter mds." << dir->authority().first
		  << " is sent a rejoin" << dendl;
	  delayed = true;
	}
	continue;
      }
      ceph_assert(!rejoins.count(dir->authority().second));
      continue;
    }

    // my subtree?
    if (dir->is_auth())
      continue;  // skip my own regions!

    mds_rank_t auth = dir->get_dir_auth().first;
    ceph_assert(auth >= 0);
    if (rejoins.count(auth) == 0)
      continue;   // don't care about this node's subtrees

    // 沿非本地权威的子树收集要向其权威端声明的副本。
    rejoin_walk(dir, rejoins[auth], count);
  }
  
  // rejoin root inodes, too
  for (auto &p : rejoins) {
    if (mds->is_rejoin()) {
      // weak
      if (p.first == 0 && root) {
	p.second->add_weak_inode(root->vino());
	if (root->is_dirty_scattered()) {
	  dout(10) << " sending scatterlock state on root " << *root << dendl;
	  p.second->add_scatterlock_state(root);
	}
      }
      if (CInode *in = get_inode(MDS_INO_MDSDIR(p.first))) { 
	if (in)
	  p.second->add_weak_inode(in->vino());
      }
    } else {
      // strong
      if (p.first == 0 && root) {
	p.second->add_strong_inode(root->vino(),
				    root->get_replica_nonce(),
				    root->get_caps_wanted(),
				    root->filelock.get_state(),
				    root->nestlock.get_state(),
				    root->dirfragtreelock.get_state());
	root->state_set(CInode::STATE_REJOINING);
	if (root->is_dirty_scattered()) {
	  dout(10) << " sending scatterlock state on root " << *root << dendl;
	  p.second->add_scatterlock_state(root);
	}
      }

      if (CInode *in = get_inode(MDS_INO_MDSDIR(p.first))) {
	p.second->add_strong_inode(in->vino(),
				    in->get_replica_nonce(),
				    in->get_caps_wanted(),
				    in->filelock.get_state(),
				    in->nestlock.get_state(),
				    in->dirfragtreelock.get_state());
	in->state_set(CInode::STATE_REJOINING);
      }
    }
  }  

  // 存活端还要报告活动请求持有的远端权威固定和锁。
  if (!mds->is_rejoin()) {
    // i am survivor.  send strong rejoin.
    // note request remote_auth_pins, xlocks
    for (auto p = active_requests.begin();
	 p != active_requests.end();
	 ++p) {
      MDRequestRef& mdr = p->second;
      if (mdr->is_peer())
	continue;
      // auth pins
      for (const auto& q : mdr->object_states) {
	if (q.second.remote_auth_pinned == MDS_RANK_NONE)
	  continue;
	if (!q.first->is_auth()) {
	  mds_rank_t target = q.second.remote_auth_pinned;
	  ceph_assert(target == q.first->authority().first);
	  if (rejoins.count(target) == 0) continue;
	  const auto& rejoin = rejoins[target];
	  
	  dout(15) << " " << *mdr << " authpin on " << *q.first << dendl;
	  MDSCacheObjectInfo i;
	  q.first->set_object_info(i);
	  if (i.ino)
	    rejoin->add_inode_authpin(vinodeno_t(i.ino, i.snapid), mdr->reqid, mdr->attempt);
	  else
	    rejoin->add_dentry_authpin(i.dirfrag, i.dname, i.snapid, mdr->reqid, mdr->attempt);

	  if (mdr->has_more() && mdr->more()->is_remote_frozen_authpin &&
	      mdr->more()->rename_inode == q.first)
	    rejoin->add_inode_frozen_authpin(vinodeno_t(i.ino, i.snapid),
					     mdr->reqid, mdr->attempt);
	}
      }
      // xlocks
      for (const auto& q : mdr->locks) {
	auto lock = q.lock;
	auto obj = lock->get_parent();
	// 仅需在对端重建远程独占锁，本地锁无需传输。
	if (q.is_xlock() && !obj->is_auth() && !lock->is_locallock()) {
	  mds_rank_t who = obj->authority().first;
	  if (rejoins.count(who) == 0) continue;
	  const auto& rejoin = rejoins[who];
	  
	  dout(15) << " " << *mdr << " xlock on " << *lock << " " << *obj << dendl;
	  MDSCacheObjectInfo i;
	  obj->set_object_info(i);
	  if (i.ino)
	    rejoin->add_inode_xlock(vinodeno_t(i.ino, i.snapid), lock->get_type(),
				    mdr->reqid, mdr->attempt);
	  else
	    rejoin->add_dentry_xlock(i.dirfrag, i.dname, i.snapid,
				     mdr->reqid, mdr->attempt);
	} else if (q.is_remote_wrlock()) {
	  mds_rank_t who = q.wrlock_target;
	  if (rejoins.count(who) == 0) continue;
	  const auto& rejoin = rejoins[who];

	  dout(15) << " " << *mdr << " wrlock on " << *lock << " " << *obj << dendl;
	  MDSCacheObjectInfo i;
	  obj->set_object_info(i);
	  ceph_assert(i.ino);
	  rejoin->add_inode_wrlock(vinodeno_t(i.ino, i.snapid), lock->get_type(),
				   mdr->reqid, mdr->attempt);
	}
      }
    }
  }

  // send the messages
  for (auto &p : rejoins) {
    // 发送前确认该端尚未进入已发和待确认集合，避免重复握手。
    ceph_assert(rejoin_sent.count(p.first) == 0);
    ceph_assert(rejoin_ack_gather.count(p.first) == 0);
    rejoin_sent.insert(p.first);
    rejoin_ack_gather.insert(p.first);
    // 发出声明后仍须等待对应端返回确认。
    mds->send_message_mds(p.second, p.first);
  }
  rejoin_ack_gather.insert(mds->get_nodeid());   // we need to complete rejoin_gather_finish, too
  rejoins_pending = delayed;

  // nothing?
  if (mds->is_rejoin() && rejoin_gather.empty()) {
    dout(10) << "nothing to rejoin" << dendl;
    rejoin_gather_finish();
  }
}


/** 
 * rejoin_walk - build rejoin declarations for a subtree
 * 
 * @param dir subtree root
 * @param rejoin rejoin message
 *
 * from a rejoining node:
 *  weak dirfrag
 *  weak dentries (w/ connectivity)
 *
 * from a surviving node:
 *  strong dirfrag
 *  strong dentries (no connectivity!)
 *  strong inodes
 */
// 遍历分片中的主链接，按重连角色编码目录骨架或详细副本状态。
void MDCache::rejoin_walk(CDir *dir, const ref_t<MMDSCacheRejoin> &rejoin,
                          uint64_t& count)
{
  dout(10) << "rejoin_walk " << *dir << dendl;

  std::vector<CDir*> nested;  // finish this dir, then do nested items
  
  if (mds->is_rejoin()) {
    // WEAK
    // 弱声明只重建当前目录骨架，不在这里发送普通文件或历史链接。
    rejoin->add_weak_dirfrag(dir->dirfrag());
    for (auto &p : dir->items) {
      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();

      CDentry *dn = p.second;
      ceph_assert(dn->last == CEPH_NOSNAP);
      CDentry::linkage_t *dnl = dn->get_linkage();
      dout(15) << " add_weak_primary_dentry " << *dn << dendl;
      ceph_assert(dnl->is_primary());
      CInode *in = dnl->get_inode();
      ceph_assert(dnl->get_inode()->is_dir());
      rejoin->add_weak_primary_dentry(dir->ino(), dn->get_name(), dn->first, dn->last, in->ino());
      {
        auto&& dirs = in->get_nested_dirfrags();
        nested.insert(std::end(nested), std::begin(dirs), std::end(dirs));
      }
      // 目录骨架之外还要传回未汇总的分散锁状态。
      if (in->is_dirty_scattered()) {
	dout(10) << " sending scatterlock state on " << *in << dendl;
	rejoin->add_scatterlock_state(in);
      }
    }
  } else {
    // STRONG
    dout(15) << " add_strong_dirfrag " << *dir << dendl;
    // 强声明附带当前副本代次，权威端据此核对后续过期消息。
    rejoin->add_strong_dirfrag(dir->dirfrag(), dir->get_replica_nonce(), dir->get_dir_rep());
    dir->state_set(CDir::STATE_REJOINING);

    for (auto it = dir->items.begin(); it != dir->items.end(); ) {
      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();

      CDentry *dn = it->second;
      ++it;
      dn->state_set(CDentry::STATE_REJOINING);
      CDentry::linkage_t *dnl = dn->get_linkage();
      CInode *in = dnl->is_primary() ? dnl->get_inode() : NULL;

      // trim snap dentries. because they may have been pruned by
      // their auth mds (snap deleted)
      // 历史目录项需先检查远程父链接和可淘汰性。
      if (dn->last != CEPH_NOSNAP) {
	if (in && !in->remote_parents.empty()) {
	  // unlink any stale remote snap dentry.
	  for (auto it2 = in->remote_parents.begin(); it2 != in->remote_parents.end(); ) {
	    CDentry *remote_dn = *it2;
	    ++it2;
	    ceph_assert(remote_dn->last != CEPH_NOSNAP);
	    remote_dn->unlink_remote(remote_dn->get_linkage());
	  }
	}
	if (dn->lru_is_expireable()) {
	  if (!dnl->is_null())
	    dir->unlink_inode(dn, false);
	  if (in)
	    remove_inode(in);
	  dir->remove_dentry(dn);
	  continue;
	} else {
	  // Inventing null/remote dentry shouldn't cause problem
	  ceph_assert(!dnl->is_primary());
	}
      }

      dout(15) << " add_strong_dentry " << *dn << dendl;
      rejoin->add_strong_dentry(dir->dirfrag(), dn->get_name(), dn->get_alternate_name(),
                                dn->first, dn->last,
				dnl->is_primary() ? dnl->get_inode()->ino():inodeno_t(0),
				dnl->is_remote() ? dnl->get_remote_ino():inodeno_t(0),
				dnl->is_remote() ? dnl->get_remote_d_type():0, 
				dn->get_replica_nonce(),
				dn->lock.get_state());
      dn->state_set(CDentry::STATE_REJOINING);
      if (dnl->is_primary()) {
	CInode *in = dnl->get_inode();
	dout(15) << " add_strong_inode " << *in << dendl;
	rejoin->add_strong_inode(in->vino(),
				 in->get_replica_nonce(),
				 in->get_caps_wanted(),
				 in->filelock.get_state(),
				 in->nestlock.get_state(),
				 in->dirfragtreelock.get_state());
	in->state_set(CInode::STATE_REJOINING);
        {
          auto&& dirs = in->get_nested_dirfrags();
          nested.insert(std::end(nested), std::begin(dirs), std::end(dirs));
        }
	if (in->is_dirty_scattered()) {
	  dout(10) << " sending scatterlock state on " << *in << dendl;
	  rejoin->add_scatterlock_state(in);
	}
      }
    }
  }

  // recurse into nested dirs
  for (const auto& dir : nested) {
    rejoin_walk(dir, rejoin, count);
  }
}


/*
 * i got a rejoin.
 *  - reply with the lockstate
 *
 * if i am active|stopping, 
 *  - remove source from replica list for everything not referenced here.
 */
// 按消息操作码区分恢复端声明、存活端声明和权威端确认。
void MDCache::handle_cache_rejoin(const cref_t<MMDSCacheRejoin> &m)
{
  dout(7) << "handle_cache_rejoin " << *m << " from " << m->get_source() 
	  << " (" << m->get_payload().length() << " bytes)"
	  << dendl;

  switch (m->op) {
  case MMDSCacheRejoin::OP_WEAK:
    handle_cache_rejoin_weak(m);
    break;
  case MMDSCacheRejoin::OP_STRONG:
    handle_cache_rejoin_strong(m);
    break;
  case MMDSCacheRejoin::OP_ACK:
    handle_cache_rejoin_ack(m);
    break;

  default: 
    ceph_abort();
  }
}


/*
 * handle_cache_rejoin_weak
 *
 * the sender 
 *  - is recovering from their journal.
 *  - may have incorrect (out of date) inode contents
 *  - will include weak dirfrag if sender is dirfrag auth and parent inode auth is recipient
 *
 * if the sender didn't trim_non_auth(), they
 *  - may have incorrect (out of date) dentry/inode linkage
 *  - may have deleted/purged inodes
 * and i may have to go to disk to get accurate inode contents.  yuck.
 */
// 接收恢复端仍保留的副本信息，重建本地记录并清除失效副本。
void MDCache::handle_cache_rejoin_weak(const cref_t<MMDSCacheRejoin> &weak)
{
  mds_rank_t from = mds_rank_t(weak->get_source().num());

  if (!rejoin_gather.count(from)) {
    // Already applied. A second OP_WEAK while the sender is still in
    // replay..rejoin must not import caps or bump replica nonces again.
    // handle_mds_failure() clears this bit and re-arms rejoin_gather.
    // 已应用的弱声明不能重复计入本轮重连。
    if (rejoin_weak_applied.count(from)) {
      dout(7) << "handle_cache_rejoin_weak ignoring already-applied OP_WEAK from mds."
	      << from << dendl;
      return;
    }
    auto st = mds->mdsmap->get_state(from);
    // OP_WEAK is sent by a recovering peer. A newly active survivor may
    // not have that peer in rejoin_gather yet; add and continue.
    if (st >= MDSMap::STATE_REPLAY && st <= MDSMap::STATE_REJOIN) {
      dout(7) << "handle_cache_rejoin_weak from mds." << from
	      << " not in rejoin_gather " << rejoin_gather
	      << ", adding" << dendl;
      rejoin_gather.insert(from);
      recovery_set.insert(from);
    } else {
      // The sender will not retry (rejoin_sent). The local map may still
      // show an earlier state; apply the message once it catches up.
      dout(7) << "handle_cache_rejoin_weak deferring from mds." << from
	      << " (not in rejoin_gather " << rejoin_gather
	      << ", state " << ceph_mds_state_name(st) << ")" << dendl;
      mds->wait_for_mdsmap(mds->mdsmap->get_epoch() + 1,
			   new C_MDS_RetryMessage(mds, weak));
      return;
    }
  }

  // possible response(s)
  ref_t<MMDSCacheRejoin> ack;      // if survivor
  set<vinodeno_t> acked_inodes;  // if survivor
  set<SimpleLock *> gather_locks;  // if survivor
  bool survivor = false;  // am i a survivor?

  // 已能服务客户端的存活端可以就地接收能力并构造回执。
  if (mds->is_clientreplay() || mds->is_active() || mds->is_stopping()) {
    survivor = true;
    dout(10) << "i am a surivivor, and will ack immediately" << dendl;
    ack = make_message<MMDSCacheRejoin>(MMDSCacheRejoin::OP_ACK);

    map<inodeno_t,map<client_t,Capability::Import> > imported_caps;

    // check cap exports
    for (auto p = weak->cap_exports.begin(); p != weak->cap_exports.end(); ++p) {
      CInode *in = get_inode(p->first);
      ceph_assert(!in || in->is_auth());
      for (auto q = p->second.begin(); q != p->second.end(); ++q) {
	dout(10) << " claiming cap import " << p->first << " client." << q->first << " on " << *in << dendl;
	Capability *cap = rejoin_import_cap(in, q->first, q->second, from);
	Capability::Import& im = imported_caps[p->first][q->first];
	if (cap) {
	  im.cap_id = cap->get_cap_id();
	  im.issue_seq = cap->get_last_seq();
	  im.mseq = cap->get_mseq();
	} else {
	  // all are zero
	}
      }
      mds->locker->eval(in, CEPH_CAP_LOCKS, true);
    }

    encode(imported_caps, ack->imported_caps);
  } else if (!mds->is_rejoin()) {
    // A delayed OP_WEAK can arrive while we are still in resolve/reconnect.
    // Defer until rejoin_start() rather than asserting.
    dout(7) << "handle_cache_rejoin_weak from mds." << from
	    << " while in " << ceph_mds_state_name(mds->get_state())
	    << ", waiting for rejoin" << dendl;
    mds->wait_for_rejoin(new C_MDS_RetryMessage(mds, weak));
    return;
  } else {
    // we may have already received a strong rejoin from the sender.
    rejoin_scour_survivor_replicas(from, NULL, acked_inodes, gather_locks);
    ceph_assert(gather_locks.empty());

    // check cap exports.
    rejoin_client_map.insert(weak->client_map.begin(), weak->client_map.end());
    rejoin_client_metadata_map.insert(weak->client_metadata_map.begin(),
				      weak->client_metadata_map.end());

    for (auto p = weak->cap_exports.begin(); p != weak->cap_exports.end(); ++p) {
      CInode *in = get_inode(p->first);
      ceph_assert(!in || in->is_auth());
      // note
      for (auto q = p->second.begin(); q != p->second.end(); ++q) {
	dout(10) << " claiming cap import " << p->first << " client." << q->first << dendl;
	cap_imports[p->first][q->first][from] = q->second;
      }
    }
  }

  // assimilate any potentially dirty scatterlock state
  for (const auto &p : weak->inode_scatterlocks) {
    CInode *in = get_inode(p.first);
    ceph_assert(in);
    in->decode_lock_state(CEPH_LOCK_IFILE, p.second.file);
    in->decode_lock_state(CEPH_LOCK_INEST, p.second.nest);
    in->decode_lock_state(CEPH_LOCK_IDFT, p.second.dft);
    if (!survivor)
      rejoin_potential_updated_scatterlocks.insert(in);
  }

  // recovering peer may send incorrect dirfrags here.  we need to
  // infer which dirfrag they meant.  the ack will include a
  // strong_dirfrag that will set them straight on the fragmentation.
  
  // walk weak map
  set<CDir*> dirs_to_share;
  for (const auto &p : weak->weak_dirfrags) {
    CInode *diri = get_inode(p.ino);
    if (!diri)
      dout(0) << " missing dir ino " << p.ino << dendl;
    ceph_assert(diri);

    frag_vec_t leaves;
    // 对方记录的分片若已拆分，改用本地分片树定位对应范围。
    if (diri->dirfragtree.is_leaf(p.frag)) {
      leaves.push_back(p.frag);
    } else {
      diri->dirfragtree.get_leaves_under(p.frag, leaves);
      if (leaves.empty())
	leaves.push_back(diri->dirfragtree[p.frag.value()]);
    }
    for (const auto& leaf : leaves) {
      CDir *dir = diri->get_dirfrag(leaf);
      if (!dir) {
	dout(0) << " missing dir for " << p.frag << " (which maps to " << leaf << ") on " << *diri << dendl;
	continue;
      }
      ceph_assert(dir);
      if (dirs_to_share.count(dir)) {
	dout(10) << " already have " << p.frag << " -> " << leaf << " " << *dir << dendl;
      } else {
	dirs_to_share.insert(dir);
	unsigned nonce = dir->add_replica(from);
	dout(10) << " have " << p.frag << " -> " << leaf << " " << *dir << dendl;
	if (ack) {
	  ack->add_strong_dirfrag(dir->dirfrag(), nonce, dir->dir_rep);
	  ack->add_dirfrag_base(dir);
	}
      }
    }
  }

  for (const auto &p : weak->weak) {
    CInode *diri = get_inode(p.first);
    if (!diri)
      dout(0) << " missing dir ino " << p.first << dendl;
    ceph_assert(diri);

    // weak dentries
    CDir *dir = 0;
    for (const auto &q : p.second) {
      // locate proper dirfrag.
      //  optimize for common case (one dirfrag) to avoid dirs_to_share set check
      frag_t fg = diri->pick_dirfrag(q.first.name);
      if (!dir || dir->get_frag() != fg) {
	dir = diri->get_dirfrag(fg);
	if (!dir)
	  dout(0) << " missing dir frag " << fg << " on " << *diri << dendl;
	ceph_assert(dir);
	ceph_assert(dirs_to_share.count(dir));
      }

      // and dentry
      CDentry *dn = dir->lookup(q.first.name, q.first.snapid);
      ceph_assert(dn);
      CDentry::linkage_t *dnl = dn->get_linkage();
      ceph_assert(dnl->is_primary());
      
      // 先移除旧实例的目录项副本，再为此次重连登记新副本。
      if (survivor && dn->is_replica(from)) 
	dentry_remove_replica(dn, from, gather_locks);
      unsigned dnonce = dn->add_replica(from);
      dout(10) << " have " << *dn << dendl;
      if (ack) 
	ack->add_strong_dentry(dir->dirfrag(), dn->get_name(), dn->get_alternate_name(),
                               dn->first, dn->last,
			       dnl->get_inode()->ino(), inodeno_t(0), 0, 
			       dnonce, dn->lock.get_replica_state());

      // inode
      CInode *in = dnl->get_inode();
      ceph_assert(in);

      if (survivor && in->is_replica(from)) 
	inode_remove_replica(in, from, true, gather_locks);
      unsigned inonce = in->add_replica(from);
      dout(10) << " have " << *in << dendl;

      // scatter the dirlock, just in case?
      if (!survivor && in->is_dir() && in->has_subtree_root_dirfrag())
	in->filelock.set_state(LOCK_MIX);

      if (ack) {
	acked_inodes.insert(in->vino());
	ack->add_inode_base(in, mds->mdsmap->get_up_features());
	bufferlist bl;
	in->_encode_locks_state_for_rejoin(bl, from);
	ack->add_inode_locks(in, inonce, bl);
      }
    }
  }
  
  // weak base inodes?  (root, stray, etc.)
  for (auto p = weak->weak_inodes.begin();
       p != weak->weak_inodes.end();
       ++p) {
    CInode *in = get_inode(*p);
    ceph_assert(in);   // hmm fixme wrt stray?
    if (survivor && in->is_replica(from)) 
      inode_remove_replica(in, from, true, gather_locks);
    unsigned inonce = in->add_replica(from);
    dout(10) << " have base " << *in << dendl;
    
    if (ack) {
      acked_inodes.insert(in->vino());
      ack->add_inode_base(in, mds->mdsmap->get_up_features());
      bufferlist bl;
      in->_encode_locks_state_for_rejoin(bl, from);
      ack->add_inode_locks(in, inonce, bl);
    }
  }

  ceph_assert(rejoin_gather.count(from));
  rejoin_gather.erase(from);
  if (survivor) {
    rejoin_weak_applied.insert(from);
    // survivor.  do everything now.
    for (const auto &p : weak->inode_scatterlocks) {
      CInode *in = get_inode(p.first);
      ceph_assert(in);
      dout(10) << " including base inode (due to potential scatterlock update) " << *in << dendl;
      acked_inodes.insert(in->vino());
      ack->add_inode_base(in, mds->mdsmap->get_up_features());
    }

    // 回执列出仍然有效的对象，未被重新声明的旧副本应当清除。
    rejoin_scour_survivor_replicas(from, ack, acked_inodes, gather_locks);
    mds->send_message(ack, weak->get_connection());

    for (auto p = gather_locks.begin(); p != gather_locks.end(); ++p) {
      // 副本减少可能满足锁的收集条件，统一复查尚未稳定的锁。
      if (!(*p)->is_stable())
	mds->locker->eval_gather(*p);
    }
  } else {
    // done?
    if (rejoin_gather.empty() && rejoin_ack_gather.count(mds->get_nodeid())) {
      rejoin_gather_finish();
    } else {
      dout(7) << "still need rejoin from (" << rejoin_gather << ")" << dendl;
    }
  }
}

/*
 * rejoin_scour_survivor_replica - remove source from replica list on unmentioned objects
 *
 * all validated replicas are acked with a strong nonce, etc.  if that isn't in the
 * ack, the replica dne, and we can remove it from our replica maps.
 */
// 从当前和历史 inode 索引中剔除对端不再持有的副本。
void MDCache::rejoin_scour_survivor_replicas(mds_rank_t from, const cref_t<MMDSCacheRejoin> &ack,
					     set<vinodeno_t>& acked_inodes,
					     set<SimpleLock *>& gather_locks)
{
  dout(10) << "rejoin_scour_survivor_replicas from mds." << from << dendl;

  // this walks the entire cache under mds_lock
  uint64_t count = 0;

  auto scour_func = [this, from, ack, &acked_inodes, &gather_locks, &count] (CInode *in) {
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();

    // inode?
    if (in->is_auth() &&
	in->is_replica(from) &&
	(ack == NULL || acked_inodes.count(in->vino()) == 0)) {
      inode_remove_replica(in, from, false, gather_locks);
      dout(10) << " rem " << *in << dendl;
    }

    if (!in->is_dir())
      return;
    
    const auto&& dfs = in->get_dirfrags();
    for (const auto& dir : dfs) {
      if (!dir->is_auth())
	continue;
      
      if (dir->is_replica(from) &&
	  (ack == NULL || ack->strong_dirfrags.count(dir->dirfrag()) == 0)) {
	dir->remove_replica(from);
	dout(10) << " rem " << *dir << dendl;
      } 
      
      // dentries
      for (auto &p : dir->items) {
	if (!(++count % mds->heartbeat_reset_grace()))
	  mds->heartbeat_reset();

	CDentry *dn = p.second;
	
	if (dn->is_replica(from)) {
          if (ack) {
            const auto it = ack->strong_dentries.find(dir->dirfrag());
            // 已纳入确认的同名同快照目录项仍需保留。
            if (it != ack->strong_dentries.end() && it->second.count(string_snap_t(dn->get_name(), dn->last)) > 0) {
              continue;
            }
          }
	  dentry_remove_replica(dn, from, gather_locks);
	  dout(10) << " rem " << *dn << dendl;
	}
      }
    }
  };

  for (auto &p : inode_map)
    scour_func(p.second);
  for (auto &p : snap_inode_map)
    scour_func(p.second);
}


// 为强声明引用但本地尚无内容的 inode 建立待补读占位对象。
CInode *MDCache::rejoin_invent_inode(inodeno_t ino, snapid_t last)
{
  CInode *in = new CInode(this, true, 2, last);
  in->_get_inode()->ino = ino;
  in->state_set(CInode::STATE_REJOINUNDEF);
  add_inode(in);
  rejoin_undef_inodes.insert(in);
  dout(10) << " invented " << *in << dendl;
  return in;
}

// 在缺失的目录层次中补出分片，等待真实目录信息到达。
CDir *MDCache::rejoin_invent_dirfrag(dirfrag_t df)
{
  CInode *in = get_inode(df.ino);
  if (!in)
    in = rejoin_invent_inode(df.ino, CEPH_NOSNAP);
  if (!in->is_dir()) {
    ceph_assert(in->state_test(CInode::STATE_REJOINUNDEF));
    in->_get_inode()->mode = S_IFDIR;
    in->_get_inode()->dir_layout.dl_dir_hash = g_conf()->mds_default_dir_hash;
  }
  CDir *dir = in->get_or_open_dirfrag(this, df.frag);
  dir->state_set(CDir::STATE_REJOINUNDEF);
  rejoin_undef_dirfrags.insert(dir);
  dout(10) << " invented " << *dir << dendl;
  return dir;
}

// 利用存活端的强声明恢复副本、远程固定和未结束请求的锁。
void MDCache::handle_cache_rejoin_strong(const cref_t<MMDSCacheRejoin> &strong)
{
  mds_rank_t from = mds_rank_t(strong->get_source().num());

  // only a recovering node will get a strong rejoin.
  if (!mds->is_rejoin()) {
    if (mds->get_want_state() == MDSMap::STATE_REJOIN) {
      mds->wait_for_rejoin(new C_MDS_RetryMessage(mds, strong));
      return;
    }
    ceph_abort_msg("got unexpected rejoin message during recovery");
  }

  if (!rejoin_gather.count(from)) {
    // A survivor that appeared after rejoin_start() (e.g. max_mds scale-up)
    // was never inserted into rejoin_gather. OP_STRONG is sent only by a
    // clientreplay, active, or stopping rank.
    // 新增存活端可能不在最初集合中，确认其状态后补入本轮恢复。
    if (mds->mdsmap->is_clientreplay_or_active_or_stopping(from)) {
      dout(7) << "handle_cache_rejoin_strong from mds." << from
	      << " not in rejoin_gather " << rejoin_gather
	      << ", adding" << dendl;
      rejoin_gather.insert(from);
      recovery_set.insert(from);
    } else {
      // The sender will not retry (rejoin_sent). The local map may still
      // show an earlier state; apply the message once it catches up.
      dout(7) << "handle_cache_rejoin_strong deferring from mds." << from
	      << " (not in rejoin_gather " << rejoin_gather
	      << ", state " << ceph_mds_state_name(mds->mdsmap->get_state(from))
	      << ")" << dendl;
      mds->wait_for_mdsmap(mds->mdsmap->get_epoch() + 1,
			   new C_MDS_RetryMessage(mds, strong));
      return;
    }
  }

  // assimilate any potentially dirty scatterlock state
  for (const auto &p : strong->inode_scatterlocks) {
    CInode *in = get_inode(p.first);
    ceph_assert(in);
    in->decode_lock_state(CEPH_LOCK_IFILE, p.second.file);
    in->decode_lock_state(CEPH_LOCK_INEST, p.second.nest);
    in->decode_lock_state(CEPH_LOCK_IDFT, p.second.dft);
    rejoin_potential_updated_scatterlocks.insert(in);
  }

  rejoin_unlinked_inodes[from].clear();

  // surviving peer may send incorrect dirfrag here (maybe they didn't
  // get the fragment notify, or maybe we rolled back?).  we need to
  // infer the right frag and get them with the program.  somehow.
  // we don't normally send ACK.. so we'll need to bundle this with
  // MISSING or something.

  // strong dirfrags/dentries.
  //  also process auth_pins, xlocks.
  // the sender's rejoin_walk() can make this message large
  uint64_t count = 0;
  for (const auto &p : strong->strong_dirfrags) {
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();

    auto& dirfrag = p.first;
    CInode *diri = get_inode(dirfrag.ino);
    if (!diri)
      diri = rejoin_invent_inode(dirfrag.ino, CEPH_NOSNAP);
    CDir *dir = diri->get_dirfrag(dirfrag.frag);
    bool refragged = false;
    if (dir) {
      dout(10) << " have " << *dir << dendl;
    } else {
      if (diri->state_test(CInode::STATE_REJOINUNDEF))
	dir = rejoin_invent_dirfrag(dirfrag_t(diri->ino(), frag_t()));
      else if (diri->dirfragtree.is_leaf(dirfrag.frag))
	dir = rejoin_invent_dirfrag(dirfrag);
    }
    if (dir) {
      dir->add_replica(from, p.second.nonce);
      dir->dir_rep = p.second.dir_rep;
    } else {
      dout(10) << " frag " << dirfrag << " doesn't match dirfragtree " << *diri << dendl;
      frag_vec_t leaves;
      diri->dirfragtree.get_leaves_under(dirfrag.frag, leaves);
      if (leaves.empty())
	leaves.push_back(diri->dirfragtree[dirfrag.frag.value()]);
      dout(10) << " maps to frag(s) " << leaves << dendl;
      for (const auto& leaf : leaves) {
	CDir *dir = diri->get_dirfrag(leaf);
	if (!dir)
	  dir = rejoin_invent_dirfrag(dirfrag_t(diri->ino(), leaf));
	else
	  dout(10) << " have(approx) " << *dir << dendl;
	dir->add_replica(from, p.second.nonce);
	dir->dir_rep = p.second.dir_rep;
      }
      refragged = true;
    }
    
    const auto it = strong->strong_dentries.find(dirfrag);
    if (it != strong->strong_dentries.end()) {
      const auto& dmap = it->second;
      for (const auto &q : dmap) {
        if (!(++count % mds->heartbeat_reset_grace()))
          mds->heartbeat_reset();

        const string_snap_t& ss = q.first;
        const MMDSCacheRejoin::dn_strong& d = q.second;
        CDentry *dn;
        if (!refragged)
	  dn = dir->lookup(ss.name, ss.snapid);
        else {
	  frag_t fg = diri->pick_dirfrag(ss.name);
	  dir = diri->get_dirfrag(fg);
	  ceph_assert(dir);
	  dn = dir->lookup(ss.name, ss.snapid);
        }
        // 按远程、空或主链接重建目录项，主链接目标可能仍需补读。
        if (!dn) {
	  if (d.is_remote()) {
	    dn = dir->add_remote_dentry(ss.name, d.remote_ino, d.remote_d_type, mempool::mds_co::string(d.alternate_name), d.first, ss.snapid);
	  } else if (d.is_null()) {
	    dn = dir->add_null_dentry(ss.name, d.first, ss.snapid);
	  } else {
	    CInode *in = get_inode(d.ino, ss.snapid);
	    if (!in) in = rejoin_invent_inode(d.ino, ss.snapid);
	    dn = dir->add_primary_dentry(ss.name, in, mempool::mds_co::string(d.alternate_name), d.first, ss.snapid);
	  }
	  dout(10) << " invented " << *dn << dendl;
        }
        CDentry::linkage_t *dnl = dn->get_linkage();

        // dn auth_pin?
        const auto pinned_it = strong->authpinned_dentries.find(dirfrag);
        if (pinned_it != strong->authpinned_dentries.end()) {
          const auto peer_reqid_it = pinned_it->second.find(ss);
          if (peer_reqid_it != pinned_it->second.end()) {
            for (const auto &r : peer_reqid_it->second) {
	      dout(10) << " dn authpin by " << r << " on " << *dn << dendl;

	      // get/create peer mdrequest
	      MDRequestRef mdr;
	      // 一个请求可能固定多个对象，按请求号复用参与端请求。
	      if (have_request(r.reqid))
	        mdr = request_get(r.reqid);
	      else
	        mdr = request_start_peer(r.reqid, r.attempt, strong);
	      mdr->auth_pin(dn);
            }
          }
	}

        // dn xlock?
        const auto xlocked_it = strong->xlocked_dentries.find(dirfrag);
        if (xlocked_it != strong->xlocked_dentries.end()) {
          const auto ss_req_it = xlocked_it->second.find(ss);
          if (ss_req_it != xlocked_it->second.end()) {
	    const MMDSCacheRejoin::peer_reqid& r = ss_req_it->second;
	    dout(10) << " dn xlock by " << r << " on " << *dn << dendl;
	    MDRequestRef mdr = request_get(r.reqid);  // should have this from auth_pin above.
	    // 先确认请求已固定目录项，再恢复本地版本锁和名称独占锁。
	    ceph_assert(mdr->is_auth_pinned(dn));
	    if (!mdr->is_xlocked(&dn->versionlock)) {
	      ceph_assert(dn->versionlock.can_xlock_local());
	      dn->versionlock.get_xlock(mdr, mdr->get_client());
	      mdr->emplace_lock(&dn->versionlock, MutationImpl::LockOp::XLOCK);
	    }
	    // 稳定锁首次转入独占状态时由锁本身另外持有权威固定。
	    if (dn->lock.is_stable())
	      dn->auth_pin(&dn->lock);
	    dn->lock.set_state(LOCK_XLOCK);
	    dn->lock.get_xlock(mdr, mdr->get_client());
	    mdr->emplace_lock(&dn->lock, MutationImpl::LockOp::XLOCK);
          }
        }

        dn->add_replica(from, d.nonce);
        dout(10) << " have " << *dn << dendl;

        if (dnl->is_primary()) {
	  if (d.is_primary()) {
	    if (vinodeno_t(d.ino, ss.snapid) != dnl->get_inode()->vino()) {
	      // the survivor missed MDentryUnlink+MDentryLink messages ?
	      ceph_assert(strong->strong_inodes.count(dnl->get_inode()->vino()) == 0);
	      CInode *in = get_inode(d.ino, ss.snapid);
	      ceph_assert(in);
	      ceph_assert(in->get_parent_dn());
	      rejoin_unlinked_inodes[from].insert(in);
	      dout(7) << " sender has primary dentry but wrong inode" << dendl;
	    }
	  } else {
	    // the survivor missed MDentryLink message ?
	    ceph_assert(strong->strong_inodes.count(dnl->get_inode()->vino()) == 0);
	    dout(7) << " sender doesn't have primay dentry" << dendl;
	  }
        } else {
	  if (d.is_primary()) {
	    // the survivor missed MDentryUnlink message ?
	    CInode *in = get_inode(d.ino, ss.snapid);
	    ceph_assert(in);
	    ceph_assert(in->get_parent_dn());
	    rejoin_unlinked_inodes[from].insert(in);
	    dout(7) << " sender has primary dentry but we don't" << dendl;
	  }
        }
      }
    }
  }

  for (const auto &p : strong->strong_inodes) {
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();

    CInode *in = get_inode(p.first);
    ceph_assert(in);
    in->add_replica(from, p.second.nonce);
    dout(10) << " have " << *in << dendl;

    const MMDSCacheRejoin::inode_strong& is = p.second;

    // caps_wanted
    if (is.caps_wanted) {
      in->set_mds_caps_wanted(from, is.caps_wanted);
      dout(15) << " inode caps_wanted " << ccap_string(is.caps_wanted)
	       << " on " << *in << dendl;
    }

    // scatterlocks?
    //  infer state from replica state:
    //   * go to MIX if they might have wrlocks
    //   * go to LOCK if they are LOCK (just bc identify_files_to_recover might start twiddling filelock)
    in->filelock.infer_state_from_strong_rejoin(is.filelock, !in->is_dir());  // maybe also go to LOCK
    in->nestlock.infer_state_from_strong_rejoin(is.nestlock, false);
    in->dirfragtreelock.infer_state_from_strong_rejoin(is.dftlock, false);

    // auth pin?
    const auto authpinned_inodes_it = strong->authpinned_inodes.find(in->vino());
    if (authpinned_inodes_it != strong->authpinned_inodes.end()) {
      for (const auto& r : authpinned_inodes_it->second) {
	dout(10) << " inode authpin by " << r << " on " << *in << dendl;

	// get/create peer mdrequest
	MDRequestRef mdr;
	if (have_request(r.reqid))
	  mdr = request_get(r.reqid);
	else
	  mdr = request_start_peer(r.reqid, r.attempt, strong);
	// 冻结式固定要求没有其他权威固定，不能按普通固定重复叠加。
	if (strong->frozen_authpin_inodes.count(in->vino())) {
	  ceph_assert(!in->get_num_auth_pins());
	  mdr->freeze_auth_pin(in);
	} else {
	  ceph_assert(!in->is_frozen_auth_pin());
	}
	mdr->auth_pin(in);
      }
    }
    // xlock(s)?
    const auto xlocked_inodes_it = strong->xlocked_inodes.find(in->vino());
    if (xlocked_inodes_it != strong->xlocked_inodes.end()) {
      for (const auto &q : xlocked_inodes_it->second) {
	SimpleLock *lock = in->get_lock(q.first);
	dout(10) << " inode xlock by " << q.second << " on " << *lock << " on " << *in << dendl;
	MDRequestRef mdr = request_get(q.second.reqid);  // should have this from auth_pin above.
	// 重建 inode 独占锁时也要恢复与之配套的版本锁。
	ceph_assert(mdr->is_auth_pinned(in));
	if (!mdr->is_xlocked(&in->versionlock)) {
	  ceph_assert(in->versionlock.can_xlock_local());
	  in->versionlock.get_xlock(mdr, mdr->get_client());
	  mdr->emplace_lock(&in->versionlock, MutationImpl::LockOp::XLOCK);
	}
	if (lock->is_stable())
	  in->auth_pin(lock);
	lock->set_state(LOCK_XLOCK);
	if (lock == &in->filelock)
	  in->loner_cap = -1;
	lock->get_xlock(mdr, mdr->get_client());
	mdr->emplace_lock(lock, MutationImpl::LockOp::XLOCK);
      }
    }
  }
  // wrlock(s)?
  for (const auto &p : strong->wrlocked_inodes) {
    CInode *in = get_inode(p.first);
    for (const auto &q : p.second) {
      SimpleLock *lock = in->get_lock(q.first);
      for (const auto &r : q.second) {
	dout(10) << " inode wrlock by " << r << " on " << *lock << " on " << *in << dendl;
	MDRequestRef mdr = request_get(r.reqid);  // should have this from auth_pin above.
	if (in->is_auth())
	  ceph_assert(mdr->is_auth_pinned(in));
	lock->set_state(LOCK_MIX);
	if (lock == &in->filelock)
	  in->loner_cap = -1;
	lock->get_wrlock(true);
	mdr->emplace_lock(lock, MutationImpl::LockOp::WRLOCK);
      }
    }
  }

  // done?
  ceph_assert(rejoin_gather.count(from));
  rejoin_gather.erase(from);
  if (rejoin_gather.empty() && rejoin_ack_gather.count(mds->get_nodeid())) {
    rejoin_gather_finish();
  } else {
    dout(7) << "still need rejoin from (" << rejoin_gather << ")" << dendl;
  }
}

// 以权威端回执校正本地分片、链接、锁状态和能力交接结果。
void MDCache::handle_cache_rejoin_ack(const cref_t<MMDSCacheRejoin> &ack)
{
  dout(7) << "handle_cache_rejoin_ack from " << ack->get_source() << dendl;
  mds_rank_t from = mds_rank_t(ack->get_source().num());

  ceph_assert(mds->get_state() >= MDSMap::STATE_REJOIN);
  bool survivor = !mds->is_rejoin();

  // for sending cache expire message
  set<CInode*> isolated_inodes;
  set<CInode*> refragged_inodes;
  list<pair<CInode*,int> > updated_realms;

  // dirs
  // the sender's rejoin_send_acks() can make this message large
  uint64_t count = 0;
  for (const auto &p : ack->strong_dirfrags) {
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();

    // we may have had incorrect dir fragmentation; refragment based
    // on what they auth tells us.
    CDir *dir = get_dirfrag(p.first);
    if (!dir) {
      dir = get_force_dirfrag(p.first, false);
      if (dir)
	refragged_inodes.insert(dir->get_inode());
    }
    if (!dir) {
      CInode *diri = get_inode(p.first.ino);
      if (!diri) {
	// barebones inode; the full inode loop below will clean up.
	diri = new CInode(this, false);
	auto _inode = diri->_get_inode();
	_inode->ino = p.first.ino;
	_inode->mode = S_IFDIR;
	_inode->dir_layout.dl_dir_hash = g_conf()->mds_default_dir_hash;

	add_inode(diri);
	if (MDS_INO_MDSDIR(from) == p.first.ino) {
	  diri->inode_auth = mds_authority_t(from, CDIR_AUTH_UNKNOWN);
	  dout(10) << " add inode " << *diri << dendl;
	} else {
	  diri->inode_auth = CDIR_AUTH_DEFAULT;
	  isolated_inodes.insert(diri);
	  dout(10) << " unconnected dirfrag " << p.first << dendl;
	}
      }
      // barebones dirfrag; the full dirfrag loop below will clean up.
      dir = diri->add_dirfrag(new CDir(diri, p.first.frag, this, false));
      if (MDS_INO_MDSDIR(from) == p.first.ino ||
	  (dir->authority() != CDIR_AUTH_UNDEF &&
	   dir->authority().first != from))
	adjust_subtree_auth(dir, from);
      dout(10) << " add dirfrag " << *dir << dendl;
    }

    dir->set_replica_nonce(p.second.nonce);
    dir->state_clear(CDir::STATE_REJOINING);
    dout(10) << " got " << *dir << dendl;

    // dentries
    auto it = ack->strong_dentries.find(p.first);
    if (it != ack->strong_dentries.end()) {
      for (const auto &q : it->second) {
        if (!(++count % mds->heartbeat_reset_grace()))
          mds->heartbeat_reset();

        CDentry *dn = dir->lookup(q.first.name, q.first.snapid);
        if(!dn)
	  dn = dir->add_null_dentry(q.first.name, q.second.first, q.first.snapid);

        CDentry::linkage_t *dnl = dn->get_linkage();

        ceph_assert(dn->last == q.first.snapid);
        // 同一结束快照对应的起点也可能已被权威端调整。
        if (dn->first != q.second.first) {
	  dout(10) << " adjust dn.first " << dn->first << " -> " << q.second.first << " on " << *dn << dendl;
	  dn->first = q.second.first;
        }

        // may have bad linkage if we missed dentry link/unlink messages
        if (dnl->is_primary()) {
	  CInode *in = dnl->get_inode();
	  // 链接类型或目标版本不符时先断开旧关联，随后按回执重建。
	  if (!q.second.is_primary() ||
	      vinodeno_t(q.second.ino, q.first.snapid) != in->vino()) {
	    dout(10) << " had bad linkage for " << *dn << ", unlinking " << *in << dendl;
	    dir->unlink_inode(dn);
	  }
        } else if (dnl->is_remote()) {
	  if (!q.second.is_remote() ||
	      q.second.remote_ino != dnl->get_remote_ino() ||
	      q.second.remote_d_type != dnl->get_remote_d_type()) {
	    dout(10) << " had bad linkage for " << *dn <<  dendl;
	    dir->unlink_inode(dn);
	  }
        } else {
	  if (!q.second.is_null())
	    dout(10) << " had bad linkage for " << *dn <<  dendl;
        }

	// hmm, did we have the proper linkage here?
	if (dnl->is_null() && !q.second.is_null()) {
	  if (q.second.is_remote()) {
	    dn->dir->link_remote_inode(dn, q.second.remote_ino, q.second.remote_d_type);
	  } else {
	    CInode *in = get_inode(q.second.ino, q.first.snapid);
	    if (!in) {
	      // barebones inode; assume it's dir, the full inode loop below will clean up.
	      in = new CInode(this, false, q.second.first, q.first.snapid);
	      auto _inode = in->_get_inode();
	      _inode->ino = q.second.ino;
	      _inode->mode = S_IFDIR;
	      _inode->dir_layout.dl_dir_hash = g_conf()->mds_default_dir_hash;
	      add_inode(in);
	      dout(10) << " add inode " << *in << dendl;
	    } else if (in->get_parent_dn()) {
	      dout(10) << " had bad linkage for " << *(in->get_parent_dn())
		       << ", unlinking " << *in << dendl;
	      in->get_parent_dir()->unlink_inode(in->get_parent_dn());
	    }
	    dn->dir->link_primary_inode(dn, in);
	    isolated_inodes.erase(in);
	  }
	}

        dn->set_replica_nonce(q.second.nonce);
        dn->lock.set_state_rejoin(q.second.lock, rejoin_waiters, survivor);
        dn->state_clear(CDentry::STATE_REJOINING);
        dout(10) << " got " << *dn << dendl;
      }
    }
  }

  for (const auto& in : refragged_inodes) {
    auto&& ls = in->get_nested_dirfrags();
    for (const auto& dir : ls) {
      // 分片调整后只清除未被确认且不属于本地权威的空分片。
      if (dir->is_auth() || ack->strong_dirfrags.count(dir->dirfrag()))
	continue;
      ceph_assert(dir->get_num_any() == 0);
      in->close_dirfrag(dir->get_frag());
    }
  }

  // full dirfrags
  for (const auto &p : ack->dirfrag_bases) {
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();

    CDir *dir = get_dirfrag(p.first);
    ceph_assert(dir);
    auto q = p.second.cbegin();
    dir->_decode_base(q);
    dout(10) << " got dir replica " << *dir << dendl;
  }

  // full inodes
  auto p = ack->inode_base.cbegin();
  while (!p.end()) {
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();

    inodeno_t ino;
    snapid_t last;
    bufferlist basebl;
    decode(ino, p);
    decode(last, p);
    decode(basebl, p);
    CInode *in = get_inode(ino, last);
    ceph_assert(in);
    auto q = basebl.cbegin();
    snapid_t sseq = 0;
    if (in->snaprealm)
      sseq = in->snaprealm->srnode.seq;
    in->_decode_base(q);
    // 快照域序号改变时保留通知依据，等对象更新完再处理。
    if (in->snaprealm && in->snaprealm->srnode.seq != sseq) {
      int snap_op = sseq > 0 ? CEPH_SNAP_OP_UPDATE : CEPH_SNAP_OP_SPLIT;
      updated_realms.push_back(pair<CInode*,int>(in, snap_op));
    }
    dout(10) << " got inode base " << *in << dendl;
  }

  // inodes
  p = ack->inode_locks.cbegin();
  //dout(10) << "inode_locks len " << ack->inode_locks.length() << " is " << ack->inode_locks << dendl;
  while (!p.end()) {
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();

    inodeno_t ino;
    snapid_t last;
    __u32 nonce;
    bufferlist lockbl;
    decode(ino, p);
    decode(last, p);
    decode(nonce, p);
    decode(lockbl, p);
    
    CInode *in = get_inode(ino, last);
    ceph_assert(in);
    in->set_replica_nonce(nonce);
    auto q = lockbl.cbegin();
    in->_decode_locks_rejoin(q, rejoin_waiters, rejoin_eval_locks, survivor);
    in->state_clear(CInode::STATE_REJOINING);
    dout(10) << " got inode locks " << *in << dendl;
  }

  // FIXME: This can happen if entire subtree, together with the inode subtree root
  // belongs to, were trimmed between sending cache rejoin and receiving rejoin ack.
  ceph_assert(isolated_inodes.empty());

  map<inodeno_t,map<client_t,Capability::Import> > peer_imported;
  auto bp = ack->imported_caps.cbegin();
  decode(peer_imported, bp);

  for (auto p = peer_imported.begin();
       p != peer_imported.end();
       ++p) {
    auto& ex = cap_exports.at(p->first);
    ceph_assert(ex.first == from);
    for (auto q = p->second.begin();
	 q != p->second.end();
	 ++q) {
      auto r = ex.second.find(q->first);
      ceph_assert(r != ex.second.end());

      dout(10) << " exporting caps for client." << q->first << " ino " << p->first << dendl;
      Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(q->first.v));
      // 会话已经消失时无法再向该客户端交接能力。
      if (!session) {
	dout(10) << " no session for client." << p->first << dendl;
	ex.second.erase(r);
	continue;
      }

      // mark client caps stale.
      auto m = make_message<MClientCaps>(CEPH_CAP_OP_EXPORT, p->first, 0,
				       r->second.capinfo.cap_id, 0,
                                       mds->get_osd_epoch_barrier());
      m->set_cap_peer(q->second.cap_id, q->second.issue_seq, q->second.mseq,
		      (q->second.cap_id > 0 ? from : -1), 0);
      mds->send_message_client_counted(m, session);

      ex.second.erase(r);
    }
    ceph_assert(ex.second.empty());
  }

  for (auto p : updated_realms) {
    CInode *in = p.first;
    bool notify_clients;
    if (mds->is_rejoin()) {
      if (!rejoin_pending_snaprealms.count(in)) {
	in->get(CInode::PIN_OPENINGSNAPPARENTS);
	rejoin_pending_snaprealms.insert(in);
      }
      notify_clients = false;
    } else {
      // notify clients if I'm survivor
      notify_clients = true;
    }
    do_realm_invalidate_and_update_notify(in, p.second, notify_clients);
  }

  // done?
  ceph_assert(rejoin_ack_gather.count(from));
  rejoin_ack_gather.erase(from);
  if (!survivor) {
    if (rejoin_gather.empty()) {
      // eval unstable scatter locks after all wrlocks are rejoined.
      // 汇齐声明后才复查待评估锁，避免遗漏其他端仍持有的锁引用。
      while (!rejoin_eval_locks.empty()) {
	SimpleLock *lock = rejoin_eval_locks.front();
	rejoin_eval_locks.pop_front();
	if (!lock->is_stable())
	  mds->locker->eval_gather(lock);
      }
    }

    // 声明和确认都收齐后才可用完整的 inode 信息恢复快照域。
    if (rejoin_gather.empty() &&     // make sure we've gotten our FULL inodes, too.
	rejoin_ack_gather.empty()) {
      // finally, kickstart past snap parent opens
      open_snaprealms();
    } else {
      dout(7) << "still need rejoin from (" << rejoin_gather << ")"
	      << ", rejoin_ack from (" << rejoin_ack_gather << ")" << dendl;
    }
  } else {
    // survivor.
    mds->queue_waiters(rejoin_waiters);
  }
}

/**
 * rejoin_trim_undef_inodes() -- remove REJOINUNDEF flagged inodes
 *
 * FIXME: wait, can this actually happen?  a survivor should generate cache trim
 * messages that clean these guys up...
 */
// 清除重连结束时仍无法还原真实内容的占位对象。
void MDCache::rejoin_trim_undef_inodes()
{
  dout(10) << "rejoin_trim_undef_inodes" << dendl;

  while (!rejoin_undef_inodes.empty()) {
    auto p = rejoin_undef_inodes.begin();
    CInode *in = *p;
    rejoin_undef_inodes.erase(p);

    in->clear_replica_map();
    
    // close out dirfrags
    if (in->is_dir()) {
      const auto&& dfls = in->get_dirfrags();
      for (const auto& dir : dfls) {
	dir->clear_replica_map();

	for (auto &p : dir->items) {
	  CDentry *dn = p.second;
	  dn->clear_replica_map();

	  dout(10) << " trimming " << *dn << dendl;
	  dir->remove_dentry(dn);
	}

	dout(10) << " trimming " << *dir << dendl;
	in->close_dirfrag(dir->dirfrag().frag);
      }
    }
    
    CDentry *dn = in->get_parent_dn();
    if (dn) {
      dn->clear_replica_map();
      dout(10) << " trimming " << *dn << dendl;
      dn->dir->remove_dentry(dn);
    } else {
      dout(10) << " trimming " << *in << dendl;
      remove_inode(in);
    }
  }

  ceph_assert(rejoin_undef_inodes.empty());
}

// 收齐声明后分阶段补读对象、接回能力，再选择锁状态和待恢复文件。
void MDCache::rejoin_gather_finish() 
{
  dout(10) << "rejoin_gather_finish" << dendl;
  ceph_assert(mds->is_rejoin());
  ceph_assert(rejoin_ack_gather.count(mds->get_nodeid()));

  // mds_debug_rejoin_ack_delay already deferred our acks; the queued
  // event sends them.
  if (rejoin_ack_delay_event) {
    dout(10) << " rejoin acks already deferred" << dendl;
    return;
  }

  // 补读尚未完成时交给汇聚回调重入，暂不发送确认。
  if (open_undef_inodes_dirfrags())
    return;

  if (process_imported_caps())
    return;

  choose_lock_states_and_reconnect_caps();

  identify_files_to_recover();

  // Test-only hook (tracker 80407): defer sending our rejoin acks so a
  // surviving peer has time to trim and send a cache expire while we are
  // still processing expires.  We keep dispatching messages during the
  // wait, so the race window is widened, not merely slept through.
  auto ack_delay = g_conf().get_val<double>("mds_debug_rejoin_ack_delay");
  if (ack_delay > 0) {
    dout(1) << "rejoin_gather_finish: deferring rejoin_send_acks by "
	    << ack_delay << "s (mds_debug_rejoin_ack_delay)" << dendl;
    rejoin_ack_delay_event = mds->timer.add_event_after(ack_delay,
      new LambdaContext([this](int) {
        rejoin_ack_delay_event = nullptr;
        rejoin_send_acks_and_finish();
      }));
    return;
  }

  rejoin_send_acks_and_finish();
}

// 发送本端确认后解除本地等待项，远端确认到齐才继续。
void MDCache::rejoin_send_acks_and_finish()
{
  rejoin_send_acks();

  // signal completion of fetches, rejoin_gather_finish, etc.
  rejoin_ack_gather.erase(mds->get_nodeid());

  // did we already get our acks too?
  if (rejoin_ack_gather.empty()) {
    // finally, open snaprealms
    open_snaprealms();
  }
}

// 记录正在按编号查找的 inode，供回调定位对应能力。
class C_MDC_RejoinOpenInoFinish: public MDCacheContext {
  // 多个查找并行返回，依据原编号定位该项的导入集合。
  inodeno_t ino;
public:
  C_MDC_RejoinOpenInoFinish(MDCache *c, inodeno_t i) : MDCacheContext(c), ino(i) {}
  void finish(int r) override {
    mdcache->rejoin_open_ino_finish(ino, r);
  }
};

// 打开结果为负表示失败，非负值给出应接收能力的权威 rank。
void MDCache::rejoin_open_ino_finish(inodeno_t ino, int ret)
{
  dout(10) << "open_caps_inode_finish ino " << ino << " ret " << ret << dendl;

  if (ret < 0) {
    // 将失败编号留在缺失集合中，后续扫描不会立即重启相同查找。
    cap_imports_missing.insert(ino);
  } else if (ret == mds->get_nodeid()) {
    ceph_assert(get_inode(ino));
  } else {
    auto p = cap_imports.find(ino);
    ceph_assert(p != cap_imports.end());
    for (auto q = p->second.begin(); q != p->second.end(); ++q) {
      ceph_assert(q->second.count(MDS_RANK_NONE));
      ceph_assert(q->second.size() == 1);
      // 目标实际属于其他端时，把该客户端的重连信息改列为待导出。
      rejoin_export_caps(p->first, q->first, q->second[MDS_RANK_NONE], ret);
    }
    cap_imports.erase(p);
  }

  ceph_assert(cap_imports_num_opening > 0);
  cap_imports_num_opening--;

  // 在途数归零后，按本端尚在收集声明还是等待确认，分别续做能力导入或重连收尾。
  if (cap_imports_num_opening == 0) {
    if (rejoin_gather.empty() && rejoin_ack_gather.count(mds->get_nodeid()))
      rejoin_gather_finish();
    else if (rejoin_gather.count(mds->get_nodeid()))
      process_imported_caps();
  }
}

// 会话日志成功后才能将新会话用于能力重连。
class C_MDC_RejoinSessionsOpened : public MDCacheLogContext {
public:
  // 日志期间保留每个客户端对应的会话和强制打开时的状态值。
  map<client_t,pair<Session*,uint64_t> > session_map;
  C_MDC_RejoinSessionsOpened(MDCache *c) : MDCacheLogContext(c) {}
  void finish(int r) override {
    ceph_assert(r == 0);
    mdcache->rejoin_open_sessions_finish(session_map);
  }
};

// 完成会话恢复后重新检查声明是否已全部收齐。
void MDCache::rejoin_open_sessions_finish(map<client_t,pair<Session*,uint64_t> >& session_map)
{
  dout(10) << "rejoin_open_sessions_finish" << dendl;
  // 先让服务端完成会话打开，再发布供能力导入使用的会话表。
  mds->server->finish_force_open_sessions(session_map);
  rejoin_session_map.swap(session_map);
  if (rejoin_gather.empty() && rejoin_ack_gather.count(mds->get_nodeid()))
    rejoin_gather_finish();
}

// 预取若发现对象属于别的 rank，将待接能力转入导出集合。
void MDCache::rejoin_prefetch_ino_finish(inodeno_t ino, int ret)
{
  auto p = cap_imports.find(ino);
  if (p != cap_imports.end()) {
    dout(10) << __func__ << " ino " << ino << " ret " << ret << dendl;
    if (ret < 0) {
      cap_imports_missing.insert(ino);
    } else if (ret != mds->get_nodeid()) {
      for (auto q = p->second.begin(); q != p->second.end(); ++q) {
	ceph_assert(q->second.count(MDS_RANK_NONE));
	ceph_assert(q->second.size() == 1);
	rejoin_export_caps(p->first, q->first, q->second[MDS_RANK_NONE], ret);
      }
      cap_imports.erase(p);
    }
  }
}

// 先确定每个目标的权威端，再用已恢复的会话重连客户端能力。
bool MDCache::process_imported_caps()
{
  dout(10) << "process_imported_caps" << dendl;

  if (!open_file_table.is_prefetched() &&
      open_file_table.prefetch_inodes()) {
    open_file_table.wait_for_prefetch(
	new MDSInternalContextWrapper(mds,
	  new LambdaContext([this](int r) {
	    ceph_assert(rejoin_gather.count(mds->get_nodeid()));
	    process_imported_caps();
	    })
	  )
	);
    return true;
  }

  // 合并同一批 inode 查找产生的分片读取。
  open_ino_batch_start();

  for (auto& p : cap_imports) {
    CInode *in = get_inode(p.first);
    if (in) {
      ceph_assert(in->is_auth());
      cap_imports_missing.erase(p.first);
      continue;
    }
    // 跳过已经确认无法打开的对象，避免重入后无限重复查找。
    if (cap_imports_missing.count(p.first) > 0)
      continue;

    uint64_t parent_ino = 0;
    std::string_view d_name;
    for (auto& q : p.second) {
      for (auto& r : q.second) {
	auto &icr = r.second;
	if (icr.capinfo.pathbase &&
	    icr.path.length() > 0 &&
	    icr.path.find('/') == string::npos) {
	  parent_ino = icr.capinfo.pathbase;
	  d_name = icr.path;
	  break;
	}
      }
      if (parent_ino)
	break;
    }

    dout(10) << "  opening missing ino " << p.first << dendl;
    cap_imports_num_opening++;
    auto fin = new C_MDC_RejoinOpenInoFinish(this, p.first);
    if (parent_ino) {
      vector<inode_backpointer_t> ancestors;
      ancestors.push_back(inode_backpointer_t(parent_ino, string{d_name}, 0));
      open_ino(p.first, (int64_t)-1, fin, false, false, &ancestors);
    } else {
      open_ino(p.first, (int64_t)-1, fin, false);
    }
    if (!(cap_imports_num_opening % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }

  open_ino_batch_submit();

  // 仍有查找在途时保留导入状态，由最后一个完成回调继续。
  if (cap_imports_num_opening > 0)
    return true;

  // called by rejoin_gather_finish() ?
  if (rejoin_gather.count(mds->get_nodeid()) == 0) {
    if (!rejoin_client_map.empty() &&
	rejoin_session_map.empty()) {
      C_MDC_RejoinSessionsOpened *finish = new C_MDC_RejoinSessionsOpened(this);
      version_t pv = mds->server->prepare_force_open_sessions(rejoin_client_map,
							      rejoin_client_metadata_map,
							      finish->session_map);
      ESessions *le = new ESessions(pv, std::move(rejoin_client_map),
				    std::move(rejoin_client_metadata_map));
      // 把恢复出的会话写入日志，完成前暂停能力交接。
      mds->mdlog->submit_entry(le, finish);
      mds->mdlog->flush();
      rejoin_client_map.clear();
      rejoin_client_metadata_map.clear();
      return true;
    }

    // process caps that were exported by peer rename
    for (auto p = rejoin_peer_exports.begin();
	 p != rejoin_peer_exports.end();
	 ++p) {
      CInode *in = get_inode(p->first);
      ceph_assert(in);
      for (auto q = p->second.second.begin();
	   q != p->second.second.end();
	   ++q) {
	auto r = rejoin_session_map.find(q->first);
	if (r == rejoin_session_map.end())
	  continue;

	Session *session = r->second.first;
	Capability *cap = in->get_client_cap(q->first);
	if (!cap) {
	  cap = in->add_client_cap(q->first, session);
	  // add empty item to reconnected_caps
	  (void)reconnected_caps[p->first][q->first];
	}
	cap->merge(q->second, true);

	Capability::Import& im = rejoin_imported_caps[p->second.first][p->first][q->first];
	ceph_assert(cap->get_last_seq() == im.issue_seq);
	ceph_assert(cap->get_mseq() == im.mseq);
	cap->set_cap_id(im.cap_id);
	// send cap import because we assigned a new cap ID
	do_cap_import(session, in, cap, q->second.cap_id, q->second.seq, q->second.mseq - 1,
		      p->second.first, CEPH_CAP_FLAG_AUTH);
      }
    }
    rejoin_peer_exports.clear();
    rejoin_imported_caps.clear();

    // process cap imports
    //  ino -> client -> frommds -> capex
    for (auto p = cap_imports.begin(); p != cap_imports.end(); ) {
      CInode *in = get_inode(p->first);
      if (!in) {
	dout(10) << " still missing ino " << p->first
	         << ", will try again after replayed client requests" << dendl;
	++p;
	continue;
      }
      ceph_assert(in->is_auth());
      for (auto q = p->second.begin(); q != p->second.end(); ++q) {
	Session *session;
	{
	  auto r = rejoin_session_map.find(q->first);
	  session = (r != rejoin_session_map.end() ? r->second.first : nullptr);
	}

	for (auto r = q->second.begin(); r != q->second.end(); ++r) {
	  if (!session) {
	    if (r->first >= 0)
	      (void)rejoin_imported_caps[r->first][p->first][q->first]; // all are zero
	    continue;
	  }

	  Capability *cap = in->reconnect_cap(q->first, r->second, session);
	  add_reconnected_cap(q->first, in->ino(), r->second);
	  if (r->first >= 0) {
	    // 仅新接回的能力需要推进迁移序号，避免重复迁移。
	    if (cap->get_last_seq() == 0) // don't increase mseq if cap already exists
	      cap->inc_mseq();
	    do_cap_import(session, in, cap, r->second.capinfo.cap_id, 0, 0, r->first, 0);

	    Capability::Import& im = rejoin_imported_caps[r->first][p->first][q->first];
	    im.cap_id = cap->get_cap_id();
	    im.issue_seq = cap->get_last_seq();
	    im.mseq = cap->get_mseq();
	  }
	}
      }
      p = cap_imports.erase(p);  // remove and move on
    }
  } else {
    // 清除多余副本后才能解除本地准备阶段的等待项。
    trim_non_auth();

    ceph_assert(rejoin_gather.count(mds->get_nodeid()));
    rejoin_gather.erase(mds->get_nodeid());
    ceph_assert(!rejoin_ack_gather.count(mds->get_nodeid()));
    maybe_send_pending_rejoins();
  }
  return false;
}

// 按客户端已跟随的快照进度重建对历史版本的刷回要求。
void MDCache::rebuild_need_snapflush(CInode *head_in, SnapRealm *realm,
				     client_t client, snapid_t snap_follows)
{
  dout(10) << "rebuild_need_snapflush " << snap_follows << " on " << *head_in << dendl;

  if (!realm->has_snaps_in_range(snap_follows + 1, head_in->first - 1))
    return;

  const set<snapid_t>& snaps = realm->get_snaps();
  snapid_t follows = snap_follows;

  while (true) {
    CInode *in = pick_inode_snap(head_in, follows);
    if (in == head_in)
      break;

    bool need_snapflush = false;
    // 只登记客户端进度之后且落在这个旧版本有效区间内的快照。
    for (auto p = snaps.lower_bound(std::max<snapid_t>(in->first, (follows + 1)));
	 p != snaps.end() && *p <= in->last;
	 ++p) {
      head_in->add_need_snapflush(in, *p, client);
      need_snapflush = true;
    }
    follows = in->last;
    if (!need_snapflush)
      continue;

    dout(10) << " need snapflush from client." << client << " on " << *in << dendl;

    // 首位欠刷回的客户端需要让历史对象的锁进入快照收集状态。
    if (in->client_snap_caps.empty()) {
      for (int i = 0; i < num_cinode_locks; i++) {
	int lockid = cinode_lock_info[i].lock;
	SimpleLock *lock = in->get_lock(lockid);
	ceph_assert(lock);
	// 用权威固定保护快照收集阶段，写锁引用阻止提前回到稳定读状态。
	in->auth_pin(lock);
	lock->set_state(LOCK_SNAP_SYNC);
	lock->get_wrlock(true);
      }
    }
    in->client_snap_caps.insert(client);
    mds->locker->mark_need_snapflush_inode(in);
  }
}

/*
 * choose lock states based on reconnected caps
 */
// 结合重连时报告的脏能力选择锁状态，并登记待恢复的快照域。
void MDCache::choose_lock_states_and_reconnect_caps()
{
  dout(10) << "choose_lock_states_and_reconnect_caps" << dendl;

  int count = 0;
  for (auto p : inode_map) {
    CInode *in = p.second;
    if (in->last != CEPH_NOSNAP)
      continue;
 
    if (in->is_auth() && !in->is_base() && in->get_inode()->is_dirty_rstat())
      in->mark_dirty_rstat();

    int dirty_caps = 0;
    auto q = reconnected_caps.find(in->ino());
    if (q != reconnected_caps.end()) {
      for (const auto &it : q->second)
	dirty_caps |= it.second.dirty_caps;
    }
    in->choose_lock_states(dirty_caps);
    dout(15) << " chose lock states on " << *in << dendl;

    if (in->snaprealm && !rejoin_pending_snaprealms.count(in)) {
      in->get(CInode::PIN_OPENINGSNAPPARENTS);
      rejoin_pending_snaprealms.insert(in);
    }

    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }
}

// 按客户端合并快照域拆分消息，让同一域的变更一起送达。
void MDCache::prepare_realm_split(SnapRealm *realm, client_t client, inodeno_t ino,
				  map<client_t,ref_t<MClientSnap>>& splits)
{
  ref_t<MClientSnap> snap;
  auto it = splits.find(client);
  if (it != splits.end()) {
    snap = it->second;
    snap->head.op = CEPH_SNAP_OP_SPLIT;
  } else {
    snap = make_message<MClientSnap>(CEPH_SNAP_OP_SPLIT);
    splits.emplace(std::piecewise_construct, std::forward_as_tuple(client), std::forward_as_tuple(snap));
    snap->head.split = realm->inode->ino();
    snap->bl = mds->server->get_snap_trace(client, realm);

    for (const auto& child : realm->open_children)
      snap->split_realms.push_back(child->inode->ino());
  }
  snap->split_inos.push_back(ino);	
}

// 将并回父域的对象按客户端归入快照域合并通知。
void MDCache::prepare_realm_merge(SnapRealm *realm, SnapRealm *parent_realm,
				  map<client_t,ref_t<MClientSnap>>& splits)
{
  ceph_assert(parent_realm);

  vector<inodeno_t> split_inos;
  vector<inodeno_t> split_realms;

  for (auto p = realm->inodes_with_caps.begin(); !p.end(); ++p)
    split_inos.push_back((*p)->ino());
  for (auto p = realm->open_children.begin();
       p != realm->open_children.end();
       ++p)
    split_realms.push_back((*p)->inode->ino());

  for (const auto& p : realm->client_caps) {
    ceph_assert(!p.second.empty());
    auto em = splits.emplace(std::piecewise_construct, std::forward_as_tuple(p.first), std::forward_as_tuple());
    if (em.second) {
      auto update = make_message<MClientSnap>(CEPH_SNAP_OP_SPLIT);
      update->head.split = parent_realm->inode->ino();
      update->split_inos = split_inos;
      update->split_realms = split_realms;
      update->bl = mds->server->get_snap_trace(p.first, parent_realm);
      em.first->second = std::move(update);
    }
  }
}

// 只向仍有会话的客户端发送已汇集的快照变化。
void MDCache::send_snaps(map<client_t,ref_t<MClientSnap>>& splits)
{
  dout(10) << "send_snaps" << dendl;
  
  for (auto &p : splits) {
    Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(p.first.v));
    if (session) {
      dout(10) << " client." << p.first
	       << " split " << p.second->head.split
	       << " inos " << p.second->split_inos
	       << dendl;
      mds->send_message_client_counted(p.second, session);
    } else {
      dout(10) << " no session for client." << p.first << dendl;
    }
  }
  splits.clear();
}


/*
 * remove any items from logsegment open_file lists that don't have
 * any caps
 */
// 清理日志段的打开文件链表，尚欠客户端刷回的历史版本仍需保留。
void MDCache::clean_open_file_lists()
{
  dout(10) << "clean_open_file_lists" << dendl;
  
  for (auto p = mds->mdlog->segments.begin();
       p != mds->mdlog->segments.end();
       ++p) {
    auto&& ls = p->second;

    auto q = ls->open_files.begin(member_offset(CInode, item_open_file));
    while (!q.end()) {
      CInode *in = *q;
      ++q;
      if (in->last == CEPH_NOSNAP) {
	dout(10) << " unlisting unwanted/capless inode " << *in << dendl;
	in->item_open_file.remove_myself();
      } else {
	if (in->client_snap_caps.empty()) {
	  dout(10) << " unlisting flushed snap inode " << *in << dendl;
	  in->item_open_file.remove_myself();
	}
      }
    }
  }
}

void MDCache::dump_openfiles(Formatter *f)
{
  f->open_array_section("openfiles");
  for (auto p = mds->mdlog->segments.begin();
       p != mds->mdlog->segments.end();
       ++p) {
    auto&& ls = p->second;
    
    auto q = ls->open_files.begin(member_offset(CInode, item_open_file));
    while (!q.end()) {
      CInode *in = *q;
      ++q;
      if ((in->last == CEPH_NOSNAP && !in->is_any_caps_wanted())
          || (in->last != CEPH_NOSNAP && in->client_snap_caps.empty())) 
        continue;
      f->open_object_section("file");
      in->dump(f, CInode::DUMP_PATH | CInode::DUMP_INODE_STORE_BASE | CInode::DUMP_CAPS);
      f->close_section();
    }
  }
  f->close_section();
}

// 以现有会话重接能力，来自其他 rank 时还需通知客户端迁移。
Capability* MDCache::rejoin_import_cap(CInode *in, client_t client, const cap_reconnect_t& icr, mds_rank_t frommds)
{
  dout(10) << "rejoin_import_cap for client." << client << " from mds." << frommds
	   << " on " << *in << dendl;
  Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(client.v));
  if (!session) {
    dout(10) << " no session for client." << client << dendl;
    return NULL;
  }

  Capability *cap = in->reconnect_cap(client, icr, session);

  if (frommds >= 0) {
    if (cap->get_last_seq() == 0) // don't increase mseq if cap already exists
      cap->inc_mseq();
    do_cap_import(session, in, cap, icr.capinfo.cap_id, 0, 0, frommds, 0);
  }

  return cap;
}

// 对仍未接回的能力通知客户端失效，并放行等待重连的请求。
void MDCache::export_remaining_imported_caps()
{
  dout(10) << "export_remaining_imported_caps" << dendl;

  CachedStackStringStream css;

  int count = 0;
  for (auto p = cap_imports.begin(); p != cap_imports.end(); ++p) {
    *css << " ino " << p->first << "\n";
    for (auto q = p->second.begin(); q != p->second.end(); ++q) {
      Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(q->first.v));
      if (session) {
	// mark client caps stale.
	auto stale = make_message<MClientCaps>(CEPH_CAP_OP_EXPORT, p->first,
					       0, 0, 0,
					       mds->get_osd_epoch_barrier());
	stale->set_cap_peer(0, 0, 0, -1, 0);
	mds->send_message_client_counted(stale, q->first);
      }
    }

    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }

  for (auto p = cap_reconnect_waiters.begin();
       p != cap_reconnect_waiters.end();
       ++p)
    mds->queue_waiters(p->second);

  cap_imports.clear();
  cap_reconnect_waiters.clear();

  if (css->strv().length()) {
    mds->clog->warn() << "failed to reconnect caps for missing inodes:"
                      << css->strv();
  }
}

// 对已找到的 inode 尝试接回各客户端能力，单独记录发起者的结果。
Capability* MDCache::try_reconnect_cap(CInode *in, Session *session)
{
  client_t caller = session->info.get_client();
  auto it = cap_imports.find(in->ino());
  if (it == cap_imports.end())
    return nullptr;

  // 先移出整组导入记录，防止重入再次附加同一份客户端状态。
  auto clients = std::move(it->second);
  cap_imports.erase(it);
  cap_imports_missing.erase(in->ino());

  Capability *ret = nullptr;
  bool imported = false;
  for (auto& client_entry : clients) {
    client_t client = client_entry.first;
    // The caller's session may already be closed and gone from the
    // sessionmap (mds_replay_unsafe_with_closed_session). Keep that
    // pointer so the cap is dropped instead of attached.
    Session *s = (client == caller) ? session :
      mds->sessionmap.get_session(entity_name_t::CLIENT(client.v));
    // 客户端会话缺失或已关闭时不能直接恢复其写入权限。
    if (!s || s->is_closed()) {
      dout(10) << "try_reconnect_cap client." << client
	       << (!s ? " session missing" : " session closed")
	       << ", dropping reconnected cap on " << *in << dendl;
      if (s && s->is_closed())
	mds->logger->inc(l_mds_closed_session_caps_skipped);
      continue;
    }
    for (auto& from_entry : client_entry.second) {
      mds_rank_t frommds = from_entry.first;
      const cap_reconnect_t& icr = from_entry.second;
      Capability *cap = in->reconnect_cap(client, icr, s);
      dout(10) << "try_reconnect_cap client." << client
	       << " from mds." << frommds
	       << " reconnect wanted " << ccap_string(icr.capinfo.wanted)
	       << " issue " << ccap_string(icr.capinfo.issued)
	       << " on " << *in << dendl;
      // Client reconnect stores locks under MDS_RANK_NONE. A peer export
      // can carry the same flockbl, and held_locks is a multimap.
      // 文件锁只从客户端直接重连记录恢复，避免重复插入对端转交的同一份锁。
      if (frommds == MDS_RANK_NONE)
	mds->server->recover_filelocks(in, icr.flockbl, client.v);
      if (frommds >= 0) {
	if (cap->get_last_seq() == 0) // don't increase mseq if cap already exists
	  cap->inc_mseq();
	do_cap_import(s, in, cap, icr.capinfo.cap_id, 0, 0, frommds, 0);
      }
      imported = true;
      // 同一 inode 可接回多个客户端的能力，只向发起者返回自己的那一份。
      if (client == caller)
	ret = cap;

      // 客户端进度落后于当前版本起点时补建中间快照的刷回记录。
      if (icr.snap_follows > 0 && icr.snap_follows < in->first - 1) {
	if (SnapRealm *realm = in->find_snaprealm())
	  rebuild_need_snapflush(in, realm, client, icr.snap_follows);
      }
    }
  }

  if (imported) {
    // 有副本时让锁管理器协调状态，无副本时可直接依据脏能力选择。
    if (in->is_replicated()) {
      mds->locker->try_eval(in, CEPH_CAP_LOCKS);
    } else {
      int dirty_caps = 0;
      auto p = reconnected_caps.find(in->ino());
      if (p != reconnected_caps.end()) {
	for (auto& q : p->second)
	  dirty_caps |= q.second.dirty_caps;
      }
      in->choose_lock_states(dirty_caps);
      dout(15) << " chose lock states on " << *in << dendl;
    }
  }

  auto w = cap_reconnect_waiters.find(in->ino());
  if (w != cap_reconnect_waiters.end()) {
    // 按 inode 唤醒等待者并移除队列，避免重复通知。
    mds->queue_waiters(w->second);
    cap_reconnect_waiters.erase(w);
  }
  return ret;
}



// -------
// cap imports and delayed snap parent opens

// 用新能力序号和原持有端信息构造给客户端的导入通知。
void MDCache::do_cap_import(Session *session, CInode *in, Capability *cap,
			    uint64_t p_cap_id, ceph_seq_t p_seq, ceph_seq_t p_mseq,
			    int peer, int p_flags)
{
  SnapRealm *realm = in->find_snaprealm();
  dout(10) << "do_cap_import " << session->info.inst.name << " mseq " << cap->get_mseq() << " on " << *in << dendl;
  if (cap->get_last_seq() == 0) // reconnected cap
    cap->inc_last_seq();
  cap->set_last_issue();
  cap->set_last_issue_stamp(ceph_clock_now());
  cap->clear_new();
  auto reap = make_message<MClientCaps>(CEPH_CAP_OP_IMPORT,
					in->ino(), realm->inode->ino(), cap->get_cap_id(),
					cap->get_last_seq(), cap->pending(), cap->wanted(),
					0, cap->get_mseq(), cap->get_last_issue(), mds->get_osd_epoch_barrier());
  in->encode_cap_message(reap, cap);
  reap->snapbl = mds->server->get_snap_trace(session, realm);
  reap->set_cap_peer(p_cap_id, p_seq, p_mseq, peer, p_flags);
  mds->send_message_client_counted(reap, session);
}

// 此处只验证不存在延迟导入项，不会主动消费队列。
void MDCache::do_delayed_cap_imports()
{
  dout(10) << "do_delayed_cap_imports" << dendl;

  ceph_assert(delayed_imported_caps.empty());
}

// 恢复快照域时同步客户端视图，并补齐重连遗漏的历史刷回。
void MDCache::open_snaprealms()
{
  dout(10) << "open_snaprealms" << dendl;

  auto it = rejoin_pending_snaprealms.begin();
  while (it != rejoin_pending_snaprealms.end()) {
    CInode *in = *it;
    SnapRealm *realm = in->snaprealm;
    ceph_assert(realm);

    map<client_t,ref_t<MClientSnap>> splits;
    // finish off client snaprealm reconnects?
    auto q = reconnected_snaprealms.find(in->ino());
    if (q != reconnected_snaprealms.end()) {
      for (const auto& r : q->second)
	finish_snaprealm_reconnect(r.first, realm, r.second, splits);
      reconnected_snaprealms.erase(q);
    }

    for (auto p = realm->inodes_with_caps.begin(); !p.end(); ++p) {
      CInode *child = *p;
      auto q = reconnected_caps.find(child->ino());
      ceph_assert(q != reconnected_caps.end());
      for (auto r = q->second.begin(); r != q->second.end(); ++r) {
	Capability *cap = child->get_client_cap(r->first);
	if (!cap)
	  continue;
	if (r->second.snap_follows > 0) {
	  if (r->second.snap_follows < child->first - 1) {
	    rebuild_need_snapflush(child, realm, r->first, r->second.snap_follows);
	  } else if (r->second.snapflush) {
	    // When processing a cap flush message that is re-sent, it's possble
	    // that the sender has already released all WR caps. So we should
	    // force MDCache::cow_inode() to setup CInode::client_need_snapflush.
	    cap->mark_needsnapflush();
	  }
	}
	// make sure client's cap is in the correct snaprealm.
	// 客户端记录的所属域过期时，将对象加入拆分通知。
	if (r->second.realm_ino != in->ino()) {
	  prepare_realm_split(realm, r->first, child->ino(), splits);
	}
      }
    }

    it = rejoin_pending_snaprealms.erase(it);
    in->put(CInode::PIN_OPENINGSNAPPARENTS);

    send_snaps(splits);
  }

  notify_global_snaprealm_update(CEPH_SNAP_OP_UPDATE);

  if (!reconnected_snaprealms.empty()) {
    dout(5) << "open_snaprealms has unconnected snaprealm:" << dendl;
    for (auto& p : reconnected_snaprealms) {
      CachedStackStringStream css;
      *css << " " << p.first << " {";
      bool first = true;
      for (auto& q : p.second) {
        if (!first)
          *css << ", ";
        *css << "client." << q.first << "/" << q.second;
      }
      *css << "}";
      dout(5) << css->strv() << dendl;
    }
  }
  ceph_assert(rejoin_waiters.empty());
  ceph_assert(rejoin_pending_snaprealms.empty());
  dout(10) << "open_snaprealms - all open" << dendl;
  do_delayed_cap_imports();

  ceph_assert(rejoin_done);
  // 快照域与延迟能力检查结束后交还本次重连完成通知。
  rejoin_done.release()->complete(0);
  reconnected_caps.clear();
}

// 按父分片聚合未定义对象的读取，区分整片预取和指定名称读取。
bool MDCache::open_undef_inodes_dirfrags()
{
  dout(10) << "open_undef_inodes_dirfrags "
	   << rejoin_undef_inodes.size() << " inodes "
	   << rejoin_undef_dirfrags.size() << " dirfrags" << dendl;

  // dirfrag -> (fetch_complete, keys_to_fetch)
  map<CDir*, pair<bool, std::vector<dentry_key_t> > > fetch_queue;
  int count = 0;
  for (auto& dir : rejoin_undef_dirfrags) {
    ceph_assert(dir->get_version() == 0);
    fetch_queue.emplace(std::piecewise_construct, std::make_tuple(dir), std::make_tuple());
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }

  if (g_conf().get_val<bool>("mds_dir_prefetch")) {
    for (auto& in : rejoin_undef_inodes) {
      ceph_assert(!in->is_base());
      ceph_assert(in->get_parent_dir());
      fetch_queue.emplace(std::piecewise_construct, std::make_tuple(in->get_parent_dir()), std::make_tuple());
      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();
    }
  } else {
    for (auto& in : rejoin_undef_inodes) {
      assert(!in->is_base());
      CDentry *dn = in->get_parent_dn();
      auto& p = fetch_queue[dn->get_dir()];

      // 历史版本无法仅凭当前名称补齐，需扩大读取范围。
      if (dn->last != CEPH_NOSNAP) {
        p.first = true;
        p.second.clear();
      } else if (!p.first) {
        p.second.push_back(dn->key());
      }
      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();
    }
  }

  if (fetch_queue.empty())
    return false;

  MDSGatherBuilder gather(g_ceph_context,
      new MDSInternalContextWrapper(mds,
	new LambdaContext([this](int r) {
	    if (rejoin_gather.empty() && rejoin_ack_gather.count(mds->get_nodeid()))
	      rejoin_gather_finish();
	  })
	)
      );

  for (auto& p : fetch_queue) {
    CDir *dir = p.first;
    CInode *diri = dir->get_inode();
    // 父目录自身尚未定义时先等上层读取完成。
    if (diri->state_test(CInode::STATE_REJOINUNDEF))
      continue;
    if (dir->state_test(CDir::STATE_REJOINUNDEF))
      ceph_assert(diri->dirfragtree.is_leaf(dir->get_frag()));
    if (p.second.first || p.second.second.empty()) {
      dir->fetch(gather.new_sub());
    } else {
      dir->fetch_keys(p.second.second, gather.new_sub());
    }
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }
  ceph_assert(gather.has_subs());
  gather.activate();
  return true;
}

// 读回真实目录后按实际分片树调整重连时建立的占位分片。
void MDCache::opened_undef_inode(CInode *in) {
  dout(10) << "opened_undef_inode " << *in << dendl;
  rejoin_undef_inodes.erase(in);
  if (in->is_dir()) {
    // FIXME: re-hash dentries if necessary
    ceph_assert(in->get_inode()->dir_layout.dl_dir_hash == g_conf()->mds_default_dir_hash);
    if (in->get_num_dirfrags() && !in->dirfragtree.is_leaf(frag_t())) {
      CDir *dir = in->get_dirfrag(frag_t());
      ceph_assert(dir);
      rejoin_undef_dirfrags.erase(dir);
      in->force_dirfrags();
      auto&& ls = in->get_dirfrags();
      for (const auto& dir : ls) {
	rejoin_undef_dirfrags.insert(dir);
      }
    }
  }
}

// 客户端快照序号落后时准备同步较新的域信息。
void MDCache::finish_snaprealm_reconnect(client_t client, SnapRealm *realm, snapid_t seq,
					 map<client_t,ref_t<MClientSnap>>& updates)
{
  if (seq < realm->get_newest_seq()) {
    dout(10) << "finish_snaprealm_reconnect client." << client << " has old seq " << seq << " < " 
	     << realm->get_newest_seq() << " on " << *realm << dendl;
    auto snap = make_message<MClientSnap>(CEPH_SNAP_OP_UPDATE);
    snap->bl = mds->server->get_snap_trace(client, realm);
    updates.emplace(std::piecewise_construct, std::forward_as_tuple(client), std::forward_as_tuple(snap));
  } else {
    dout(10) << "finish_snaprealm_reconnect client." << client << " up to date"
	     << " on " << *realm << dendl;
  }
}



// 按各副本持有者组织权威端确认，补齐路径、对象和锁信息。
void MDCache::rejoin_send_acks()
{
  dout(7) << "rejoin_send_acks" << dendl;

  // replicate stray
  for (auto p = rejoin_unlinked_inodes.begin();
       p != rejoin_unlinked_inodes.end();
       ++p) {
    for (auto q = p->second.begin();
	 q != p->second.end();
	 ++q) {
      CInode *in = *q;
      dout(7) << " unlinked inode " << *in << dendl;
      // inode expired
      if (!in->is_replica(p->first))
	continue;
      // 沿父链补齐缺失的副本关系，遇到已知路径即可停止。
      while (1) {
	CDentry *dn = in->get_parent_dn();
	if (dn->is_replica(p->first))
	  break;
	dn->add_replica(p->first);
	CDir *dir = dn->get_dir();
	if (dir->is_replica(p->first))
	  break;
	dir->add_replica(p->first);
	in = dir->get_inode();
	if (in->is_replica(p->first))
	  break;
	in->add_replica(p->first);
	if (in->is_base())
	  break;
      }
    }
  }
  rejoin_unlinked_inodes.clear();
  
  // send acks to everyone in the recovery set
  map<mds_rank_t,ref_t<MMDSCacheRejoin>> acks;
  for (auto p = recovery_set.begin();
       p != recovery_set.end();
       ++p) {
    if (rejoin_ack_sent.count(*p))
      continue;
    acks[*p] = make_message<MMDSCacheRejoin>(MMDSCacheRejoin::OP_ACK);
  }

  rejoin_ack_sent = recovery_set;
  
  // walk subtrees
  // this walks every auth item in the cache under mds_lock
  uint64_t count = 0;
  for (auto p = subtrees.begin(); 
       p != subtrees.end();
       ++p) {
    CDir *dir = p->first;
    if (!dir->is_auth())
      continue;
    dout(10) << "subtree " << *dir << dendl;
    
    // auth items in this subtree
    std::queue<CDir*> dq;
    dq.push(dir);

    while (!dq.empty()) {
      CDir *dir = dq.front();
      dq.pop();
      
      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();

      // dir
      //
      // A peer cannot hold a replica of a dirfrag without also holding a
      // replica of the dirfrag's inode: the inode is what anchors the
      // dirfrag in the peer's cache.  During rejoin we can transiently
      // record a replica that violates this.  When we invent an undef
      // dirfrag for a peer's strong rejoin and then learn the real
      // fragtree, CDir::split() copies the invented dirfrag's replica map
      // onto every leaf; if that peer then expires the inode (and only some
      // of the leaves) before we send our ack, we drop it from the inode's
      // replica map but keep it on the leaves it never actually had.
      // Acking such a leaf makes the peer build an unconnected dirfrag that
      // no inode in the ack can reconnect, tripping the isolated_inodes
      // assert in handle_cache_rejoin_ack().  Drop those stale replicas
      // instead of acking them.  We only do this for inodes we are
      // authoritative for (so our replica map is the source of truth) and
      // not for base inodes, whose replicas are tracked separately.
      //
      // Subtree roots are excluded.  Within one subtree's walk, the parent
      // dir's dentries (and the "peer missed MDentryLink" fix-up below that
      // can add the inode replica) are always processed before the child
      // dirfrags, so the inode's replica map is final by the time we get
      // here.  A subtree root whose inode is auth here but lives in another
      // of our subtrees may be visited before that fix-up runs, so the check
      // could drop a legitimate replica.  Subtree roots are known after
      // replay from ESubtreeMap and are never invented and split, so the
      // stale-replica case cannot arise for them.
      {
	CInode *diri = dir->get_inode();
	std::vector<mds_rank_t> stale_replicas;
	for (auto &r : dir->get_replicas()) {
	  auto it = acks.find(r.first);
	  if (it == acks.end())
	    continue;
	  // 普通权威目录若缺少对端的 inode 副本记录，则剔除无法挂接的分片副本。
	  if (!dir->is_subtree_root() && diri->is_auth() && !diri->is_base() &&
	      !diri->is_replica(r.first)) {
	    stale_replicas.push_back(r.first);
	    continue;
	  }
	  it->second->add_strong_dirfrag(dir->dirfrag(), ++r.second, dir->dir_rep);
	  it->second->add_dirfrag_base(dir);
	}
	for (const auto& r : stale_replicas) {
	  dout(10) << " not acking " << *dir << " to mds." << r
		   << ", its inode is not replicated there; dropping stale replica"
		   << dendl;
	  dir->remove_replica(r);
	}
      }

      for (auto &p : dir->items) {
	if (!(++count % mds->heartbeat_reset_grace()))
	  mds->heartbeat_reset();

	CDentry *dn = p.second;
	CDentry::linkage_t *dnl = dn->get_linkage();

	// inode
	CInode *in = NULL;
	if (dnl->is_primary())
	  in = dnl->get_inode();

	// dentry
	for (auto &r : dn->get_replicas()) {
	  auto it = acks.find(r.first);
	  // 为每个持有目录项的对端查找本轮回执，未参与本轮的端不发送。
	  if (it == acks.end())
	    continue;
	  it->second->add_strong_dentry(dir->dirfrag(), dn->get_name(), dn->get_alternate_name(),
                                           dn->first, dn->last,
					   dnl->is_primary() ? dnl->get_inode()->ino():inodeno_t(0),
					   dnl->is_remote() ? dnl->get_remote_ino():inodeno_t(0),
					   dnl->is_remote() ? dnl->get_remote_d_type():0,
					   ++r.second,
					   dn->lock.get_replica_state());
	  // peer missed MDentrylink message ?
	  // 目录项副本和目标 inode 副本分别登记，不能假定两者持有者相同。
	  if (in && !in->is_replica(r.first))
	    in->add_replica(r.first);
	}
	
	if (!in)
	  continue;

	for (auto &r : in->get_replicas()) {
	  auto it = acks.find(r.first);
	  if (it == acks.end())
	    continue;
	  it->second->add_inode_base(in, mds->mdsmap->get_up_features());
	  bufferlist bl;
	  in->_encode_locks_state_for_rejoin(bl, r.first);
	  it->second->add_inode_locks(in, ++r.second, bl);
	}
	
	// subdirs in this subtree?
	{
          auto&& dirs = in->get_nested_dirfrags();
          for (const auto& dir : dirs) {
            dq.push(dir);
          }
        }
      }
    }
  }

  // base inodes too
  if (root && root->is_auth()) 
    for (auto &r : root->get_replicas()) {
      auto it = acks.find(r.first);
      if (it == acks.end())
	continue;
      it->second->add_inode_base(root, mds->mdsmap->get_up_features());
      bufferlist bl;
      root->_encode_locks_state_for_rejoin(bl, r.first);
      it->second->add_inode_locks(root, ++r.second, bl);
    }
  if (myin)
    for (auto &r : myin->get_replicas()) {
      auto it = acks.find(r.first);
      if (it == acks.end())
	continue;
      it->second->add_inode_base(myin, mds->mdsmap->get_up_features());
      bufferlist bl;
      myin->_encode_locks_state_for_rejoin(bl, r.first);
      it->second->add_inode_locks(myin, ++r.second, bl);
    }

  // include inode base for any inodes whose scatterlocks may have updated
  for (auto p = rejoin_potential_updated_scatterlocks.begin();
       p != rejoin_potential_updated_scatterlocks.end();
       ++p) {
    CInode *in = *p;
    for (const auto &r : in->get_replicas()) {
      auto it = acks.find(r.first);
      if (it == acks.end())
	continue;
      it->second->add_inode_base(in, mds->mdsmap->get_up_features());
    }
  }

  // send acks
  for (auto p = acks.begin(); p != acks.end(); ++p) {
    encode(rejoin_imported_caps[p->first], p->second->imported_caps);
    mds->send_message_mds(p->second, p->first);
  }

  rejoin_imported_caps.clear();
}

// 等待解冻期间额外持有 inode 引用，重新评估能力后释放。
class C_MDC_ReIssueCaps : public MDCacheContext {
  // 指针等待引用让冻结期间的回调目标保持有效。
  CInode *in;
public:
  C_MDC_ReIssueCaps(MDCache *mdc, CInode *i) :
    MDCacheContext(mdc), in(i)
  {
    in->get(CInode::PIN_PTRWAITER);
  }
  void finish(int r) override {
    // 锁评估未代为更新能力时补发，再交还等待期间的引用。
    if (!mdcache->mds->locker->eval(in, CEPH_CAP_LOCKS))
      mdcache->mds->locker->issue_caps(in);
    in->put(CInode::PIN_PTRWAITER);
  }
};

// 仅为当前版本上仍有能力的对象重新评估授权。
void MDCache::reissue_all_caps()
{
  dout(10) << "reissue_all_caps" << dendl;

  int count = 0;
  for (auto &p : inode_map) {
    int n = 1;
    CInode *in = p.second;
    if (in->is_head() && in->is_any_caps()) {
      // called by MDSRank::active_start(). There shouldn't be any frozen subtree.
      // 冻结对象交给解冻回调，避免在权威迁移期间直接发放能力。
      if (in->is_frozen_inode()) {
	in->add_waiter(CInode::WAIT_UNFREEZE, new C_MDC_ReIssueCaps(this, in));
	continue;
      }
      if (!mds->locker->eval(in, CEPH_CAP_LOCKS))
	n += mds->locker->issue_caps(in);
    }

    if ((count % mds->heartbeat_reset_grace()) + n >= mds->heartbeat_reset_grace())
      mds->heartbeat_reset();
    count += n;
  }
}


// ===============================================================================

struct C_MDC_QueuedCow : public MDCacheContext {
  CInode *in;
  MutationRef mut;
  C_MDC_QueuedCow(MDCache *mdc, CInode *i, MutationRef& m) :
    MDCacheContext(mdc), in(i), mut(m) {}
  void finish(int r) override {
    mdcache->_queued_file_recover_cow(in, mut);
  }
};


// 将本地权威文件直接排入恢复队列，此处不按快照拆分。
void MDCache::queue_file_recover(CInode *in)
{
  dout(10) << "queue_file_recover " << *in << dendl;
  ceph_assert(in->is_auth());

  // cow?
  /*
  SnapRealm *realm = in->find_snaprealm();
  set<snapid_t> s = realm->get_snaps();
  while (!s.empty() && *s.begin() < in->first)
    s.erase(s.begin());
  while (!s.empty() && *s.rbegin() > in->last)
    s.erase(*s.rbegin());
  dout(10) << " snaps in [" << in->first << "," << in->last << "] are " << s << dendl;
  if (s.size() > 1) {
    auto pi = in->project_inode(mut);
    pi.inode.version = in->pre_dirty();

    auto mut(std::make_shared<MutationImpl>());
    mut->ls = mds->mdlog->get_current_segment();
    EUpdate *le = new EUpdate(mds->mdlog, "queue_file_recover cow");
    predirty_journal_parents(mut, &le->metablob, in, 0, PREDIRTY_PRIMARY);

    s.erase(*s.begin());
    while (!s.empty()) {
      snapid_t snapid = *s.begin();
      CInode *cow_inode = 0;
      journal_cow_inode(mut, &le->metablob, in, snapid-1, &cow_inode);
      ceph_assert(cow_inode);
      recovery_queue.enqueue(cow_inode);
      s.erase(*s.begin());
    }
    
    in->parent->first = in->first;
    le->metablob.add_primary_dentry(in->parent, in, true);
    mds->mdlog->submit_entry(le, new C_MDC_QueuedCow(this, in, mut));
    mds->mdlog->flush();
  }
  */

  recovery_queue.enqueue(in);
}

// 若调用该收尾函数，则先应用投影再释放变更持有的锁。
void MDCache::_queued_file_recover_cow(CInode *in, MutationRef& mut)
{
  mut->apply();
  mds->locker->drop_locks(mut.get());
  mut->cleanup();
}


/*
 * called after recovery to recover file sizes for previously opened (for write)
 * files.  that is, those where max_size > size.
 */
// 检查当前权威文件的客户端写入范围是否仍有对应能力。
void MDCache::identify_files_to_recover()
{
  dout(10) << "identify_files_to_recover" << dendl;
  int count = 0;

  // Clear the recover and check queues in case the monitor sends rejoin mdsmap twice.
  rejoin_recover_q.clear();
  rejoin_check_q.clear();

  for (auto &p : inode_map) {
    CInode *in = p.second;
    if (!in->is_auth())
      continue;

    if (in->last != CEPH_NOSNAP)
      continue;

    // Only normal files need file size recovery
    if (!in->is_file()) {
      continue;
    }
    
    bool recover = false;
    const auto& client_ranges = in->get_projected_inode()->client_ranges;
    if (!client_ranges.empty()) {
      in->mark_clientwriteable();
      for (auto& p : client_ranges) {
	Capability *cap = in->get_client_cap(p.first);
	// 保留写范围却找不到客户端能力时，需要重新探查文件状态。
	if (cap) {
	  cap->mark_clientwriteable();
	} else {
	  dout(10) << " client." << p.first << " has range " << p.second << " but no cap on " << *in << dendl;
	  recover = true;
	  break;
	}
      }
    }

    if (recover) {
      if (in->filelock.is_stable()) {
	in->auth_pin(&in->filelock);
      } else {
	ceph_assert(in->filelock.get_state() == LOCK_XLOCKSNAP);
      }
      // 标记为待扫描，让后续锁评估识别正在恢复的文件。
      in->filelock.set_state(LOCK_PRE_SCAN);
      rejoin_recover_q.push_back(in);
    } else {
      rejoin_check_q.push_back(in);
    }

    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }
}

// 仅允许从实际子卷根发起隔离能力撤销，参数无效时直接回调报错。
void MDCache::start_quarantine_cap_revocation(CInode *root, unsigned qtine_op,
					      Context *on_finish)
{
  if (!root) {
    if (on_finish) {
      on_finish->complete(-EINVAL);
    }
    return;
  }

  if (!root->snaprealm ||
      root->snaprealm->get_subvolume_ino() != root->ino()) {
    if (on_finish) {
      on_finish->complete(-EINVAL);
    }
    return;
  }

  dout(10) << __func__ << " " << *root << " op " << qtine_op << dendl;

  auto qc = new C_MDS_QuiescePath(this, on_finish);
  qc->quarantine = true;
  qc->qtine_op = qtine_op;
  qc->qtine_root_ino = root->ino();
  // 将隔离操作交给路径静默流程，沿目录层次逐个处理。
  quiesce_path(filepath(root->ino()), qc);
}

// 比较策略变更前后的隔离状态，状态没变就不重复触发。
void MDCache::handle_quarantine_policy_update(CInode *root,
					      bool was_quarantined,
					      bool is_quarantined)
{
  if (!root || was_quarantined == is_quarantined) {
    return;
  }

  dout(10) << __func__ << " " << *root
	   << " quarantine " << was_quarantined
	   << " -> " << is_quarantined << dendl;

  unsigned qtine_op = is_quarantined ? QUARANTINE_ADD : QUARANTINE_DEL;
  start_quarantine_cap_revocation(root, qtine_op);
}

// 分别推进需要扫描的文件和仅需重新检查锁的文件。
void MDCache::start_files_to_recover()
{
  int count = 0;
  for (CInode *in : rejoin_check_q) {
    if (in->filelock.get_state() == LOCK_XLOCKSNAP)
      mds->locker->issue_caps(in);
    mds->locker->check_inode_max_size(in);
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }
  rejoin_check_q.clear();
  for (CInode *in : rejoin_recover_q) {
    mds->locker->file_recover(&in->filelock);
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }
  if (!rejoin_recover_q.empty()) {
    rejoin_recover_q.clear();
    do_file_recover();
  }
}

// 驱动已经排队的文件恢复工作。
void MDCache::do_file_recover()
{
  recovery_queue.advance();
}

// ===============================================================================


// ----------------------------
// truncate

// 快照同步结束后携带原始日志段继续截断。
class C_MDC_RetryTruncate : public MDCacheContext {
  // 截断固定保护正在等待快照同步的目标。
  CInode *in;
  // 保留最初登记截断的段，后续完成事件需要它的序号。
  LogSegmentRef ls;
public:
  C_MDC_RetryTruncate(MDCache *c, CInode *i, LogSegmentRef const& l) :
    MDCacheContext(c), in(i), ls(l) {}
  void finish(int r) override {
    // 从实际对象操作继续，避免再次登记截断引用。
    mdcache->_truncate_inode(in, ls);
  }
};

// 发起截断时同时记录日志段依赖、对象引用和权威固定。
void MDCache::truncate_inode(CInode *in, LogSegmentRef const& ls)
{
  const auto& pi = in->get_projected_inode();
  dout(10) << "truncate_inode "
	   << pi->truncate_from << " -> " << pi->truncate_size
	   << " on " << *in
	   << dendl;

  // 缩小文件的请求可先应答，后续对象操作靠原日志段、截断引用和权威固定独立收尾。
  ls->truncating_inodes.insert(in);
  in->get(CInode::PIN_TRUNCATING);
  in->auth_pin(this);

  // 仍欠快照刷回且客户端持有缓冲能力时，先通过文件独占锁同步快照。
  if (!in->client_need_snapflush.empty() &&
      (in->get_caps_issued() & CEPH_CAP_FILE_BUFFER)) {
    ceph_assert(in->filelock.is_xlocked());
    in->filelock.set_xlock_snap_sync(new C_MDC_RetryTruncate(this, in, ls));
    // 重新发放能力以推动客户端交回缓冲写权限，回调再进入实际截断。
    mds->locker->issue_caps(in);
    return;
  }

  _truncate_inode(in, ls);
}

// 加密末块写回后保留块大小，用于计算随后截断的覆盖范围。
struct C_IO_MDC_TruncateWriteFinish : public MDCacheIOContext {
  // 末块写回期间由 PIN_TRUNCATING 保证此指针有效。
  CInode *in;
  // 即使日志已经切段，收尾仍须匹配原段中的截断。
  LogSegmentRef ls;
  // 加密块长度按字节传递给下一步范围计算。
  uint32_t block_size;
  C_IO_MDC_TruncateWriteFinish(MDCache *c, CInode *i, LogSegmentRef const& l, uint32_t bs) :
    MDCacheIOContext(c), in(i), ls(l), block_size(bs) {
  }
  void finish(int r) override {
    // 末块已不存在时也继续尝试截断，其他错误不能在此当作成功。
    ceph_assert(r == 0 || r == -ENOENT);
    mdcache->truncate_inode_write_finish(in, ls, block_size);
  }
  void print(ostream& out) const override {
    out << "file_truncate_write(" << in->ino() << ")";
  }
};

// 对象截断回调接受目标已不存在的情况，随后仍需完成元数据记账。
struct C_IO_MDC_TruncateFinish : public MDCacheIOContext {
  // 目标在截断日志完成前由截断引用保护。
  CInode *in;
  // 通过该段找到需要移除的截断记录。
  LogSegmentRef ls;
  C_IO_MDC_TruncateFinish(MDCache *c, CInode *i, LogSegmentRef const& l) :
    MDCacheIOContext(c), in(i), ls(l) {
  }
  void finish(int r) override {
    ceph_assert(r == 0 || r == -ENOENT);
    mdcache->truncate_inode_finish(in, ls);
  }
  void print(ostream& out) const override {
    out << "file_truncate(" << in->ino() << ")";
  }
};

// 按文件布局和快照上下文截断对象，加密末块有数据时先写回。
void MDCache::_truncate_inode(CInode *in, LogSegmentRef const& ls)
{
  const auto& pi = in->get_inode();
  dout(10) << "_truncate_inode "
           << pi->truncate_from << " -> " << pi->truncate_size
           << " fscrypt last block length is " << pi->fscrypt_last_block.size()
           << " on " << *in << dendl;

  ceph_assert(pi->is_truncating());
  ceph_assert(pi->truncate_size < (1ULL << 63));
  ceph_assert(pi->truncate_from < (1ULL << 63));
  ceph_assert(pi->truncate_size < pi->truncate_from ||
              (pi->truncate_size == pi->truncate_from &&
	       pi->fscrypt_last_block.size()));


  SnapRealm *realm = in->find_snaprealm();
  SnapContext nullsnap;
  const SnapContext *snapc;
  if (realm) {
    dout(10) << " realm " << *realm << dendl;
    snapc = &realm->get_snap_context();
  } else {
    dout(10) << " NO realm, using null context" << dendl;
    snapc = &nullsnap;
    ceph_assert(in->last == CEPH_NOSNAP);
  }
  dout(10) << "_truncate_inode  snapc " << snapc << " on " << *in
           << " fscrypt_last_block length is " << pi->fscrypt_last_block.size()
           << dendl;
  auto layout = pi->layout;
  struct ceph_fscrypt_last_block_header header;
  memset(&header, 0, sizeof(header));
  bufferlist data;
  if (pi->fscrypt_last_block.size()) {
    auto _bl = bufferlist();
    _bl.append(pi->fscrypt_last_block);
    auto blp = _bl.cbegin();
    DECODE_START(1, blp);
    decode(header.change_attr, blp);
    decode(header.file_offset, blp);
    decode(header.block_size, blp);

    /*
     * The block_size will be in unit of KB, so if the last block is not
     * located in a file hole, the struct_len should be larger than the
     * header.block_size.
     */
    // 只有编码中包含实际块数据时才复制，空洞走直接截断路径。
    if (struct_len > header.block_size) {
      blp.copy(header.block_size, data);
    }
    DECODE_FINISH(blp);
  }

  if (data.length()) {
    dout(10) << "_truncate_inode write on inode " << *in << " change_attr: "
             << header.change_attr << " offset: " << header.file_offset << " blen: "
	     << header.block_size << dendl;
    // 按头部记录的字节偏移写回完整块，完成前不能截掉尾部。
    filer.write(in->ino(), &layout, *snapc, header.file_offset, header.block_size,
                data, ceph::real_clock::zero(), 0,
                new C_OnFinisher(new C_IO_MDC_TruncateWriteFinish(this, in, ls,
                                                                  header.block_size),
                                 mds->finisher));
  } else { // located in file hole.
    uint64_t length = pi->truncate_from - pi->truncate_size;

    /*
     * When the fscrypt is enabled the truncate_from and truncate_size
     * possibly equal and both are aligned up to header.block_size. In
     * this case we will always request a larger length to make sure the
     * OSD won't miss truncating the last object.
     */
    if (pi->fscrypt_last_block.size()) {
      dout(10) << "_truncate_inode truncate on inode " << *in << " hits a hole!" << dendl;
      // 对齐可能使新旧大小相等，额外覆盖一块以触及最后一个对象。
      length += header.block_size;
    }
    ceph_assert(length);

    dout(10) << "_truncate_inode truncate on inode " << *in << dendl;
    // 把截断序号交给对象层，完成回调经 Finisher 返回元数据流程。
    filer.truncate(in->ino(), &layout, *snapc, pi->truncate_size, length,
                   pi->truncate_seq, ceph::real_clock::zero(), 0,
                   new C_OnFinisher(new C_IO_MDC_TruncateFinish(this, in, ls),
                                    mds->finisher));
  }

}

// 保存本次投影直到截断完成记录写入日志。
struct C_MDC_TruncateLogged : public MDCacheLogContext {
  // 完成时从此对象取走等待截断结束的请求。
  CInode *in;
  // 保存尚未应用的截断计数和版本投影。
  MutationRef mut;
  C_MDC_TruncateLogged(MDCache *m, CInode *i, MutationRef& mu) :
    MDCacheLogContext(m), in(i), mut(mu) {}
  void finish(int r) override {
    mdcache->truncate_inode_logged(in, mut);
  }
};

// 加密尾块写完后按当前布局截断，长度包含额外一块。
void MDCache::truncate_inode_write_finish(CInode *in, LogSegmentRef const& ls,
                                          uint32_t block_size)
{
  const auto& pi = in->get_inode();
  dout(10) << "_truncate_inode_write "
	   << pi->truncate_from << " -> " << pi->truncate_size
	   << " on " << *in << dendl;

  ceph_assert(pi->is_truncating());
  ceph_assert(pi->truncate_size < (1ULL << 63));
  ceph_assert(pi->truncate_from < (1ULL << 63));
  ceph_assert(pi->truncate_size < pi->truncate_from ||
              (pi->truncate_size == pi->truncate_from &&
	       pi->fscrypt_last_block.size()));


  SnapRealm *realm = in->find_snaprealm();
  SnapContext nullsnap;
  const SnapContext *snapc;
  if (realm) {
    dout(10) << " realm " << *realm << dendl;
    snapc = &realm->get_snap_context();
  } else {
    dout(10) << " NO realm, using null context" << dendl;
    snapc = &nullsnap;
    ceph_assert(in->last == CEPH_NOSNAP);
  }
  dout(10) << "_truncate_inode_write  snapc " << snapc << " on " << *in
           << " fscrypt_last_block length is " << pi->fscrypt_last_block.size()
           << dendl;
  auto layout = pi->layout;
  /*
   * When the fscrypt is enabled the truncate_from and truncate_size
   * possibly equal and both are aligned up to header.block_size. In
   * this case we will always request a larger length to make sure the
   * OSD won't miss truncating the last object.
   */
  uint64_t length = pi->truncate_from - pi->truncate_size + block_size;
  filer.truncate(in->ino(), &layout, *snapc, pi->truncate_size, length,
                 pi->truncate_seq, ceph::real_clock::zero(), 0,
                 new C_OnFinisher(new C_IO_MDC_TruncateFinish(this, in, ls),
                                  mds->finisher));
}

// 对象操作完成后清理原日志段依赖，并投影截断完成状态。
void MDCache::truncate_inode_finish(CInode *in, LogSegmentRef const& ls)
{
  dout(10) << "truncate_inode_finish " << *in << dendl;
  
  auto p = ls->truncating_inodes.find(in);
  ceph_assert(p != ls->truncating_inodes.end());
  ls->truncating_inodes.erase(p);

  MutationRef mut(new MutationImpl());
  mut->ls = mds->mdlog->get_current_segment();

  // update
  auto pi = in->project_inode(mut);
  pi.inode->version = in->pre_dirty();
  pi.inode->truncate_from = 0;
  // 只减去本次完成的截断，不能假定没有其他待处理截断。
  pi.inode->truncate_pending--;
  pi.inode->fscrypt_last_block.clear();

  EUpdate *le = new EUpdate(mds->mdlog, "truncate finish");

  predirty_journal_parents(mut, &le->metablob, in, 0, PREDIRTY_PRIMARY);
  journal_dirty_inode(mut.get(), &le->metablob, in);
  // 在新记录中引用发起截断的段号，供重放抵消对应的开始记录。
  le->metablob.add_truncate_finish(in->ino(), ls->seq);
  mds->mdlog->submit_entry(le, new C_MDC_TruncateLogged(this, in, mut));

  // flush immediately if there are readers/writers waiting
  // 已有等待者或读写能力需求时主动刷日志，缩短阻塞时间。
  if (in->is_waiter_for(CInode::WAIT_TRUNC) ||
      (in->get_caps_wanted() & (CEPH_CAP_FILE_RD|CEPH_CAP_FILE_WR)))
    mds->mdlog->flush();
}

// 完成日志回调应用投影并解除固定，随后唤醒截断等待者。
void MDCache::truncate_inode_logged(CInode *in, MutationRef& mut)
{
  dout(10) << "truncate_inode_logged " << *in << dendl;
  // 先应用元数据变更，再放开保护父目录统计的锁。
  mut->apply();
  mds->locker->drop_locks(mut.get());
  mut->cleanup();

  // 普通引用和权威固定分别解除，前者防淘汰，后者限制迁移。
  in->put(CInode::PIN_TRUNCATING);
  in->auth_unpin(this);

  MDSContext::vec waiters;
  // 从对象取走本批截断等待者，排队后由各请求重新检查状态。
  in->take_waiting(CInode::WAIT_TRUNC, waiters);
  mds->queue_waiters(waiters);
}


// 从重放记录恢复尚未匹配完成事件的截断。
void MDCache::add_recovered_truncate(CInode *in, LogSegmentRef const& ls)
{
  dout(20) << "add_recovered_truncate " << *in << " in log segment "
	   << ls->seq << "/" << ls->offset << dendl;
  ls->truncating_inodes.insert(in);
  in->get(CInode::PIN_TRUNCATING);
}

// 重放遇到对应完成事件时从原段撤销待恢复记录。
void MDCache::remove_recovered_truncate(CInode *in, LogSegmentRef const& ls)
{
  dout(20) << "remove_recovered_truncate " << *in << " in log segment "
	   << ls->seq << "/" << ls->offset << dendl;
  // if we have the logseg the truncate started in, it must be in our list.
  auto p = ls->truncating_inodes.find(in);
  ceph_assert(p != ls->truncating_inodes.end());
  ls->truncating_inodes.erase(p);
  in->put(CInode::PIN_TRUNCATING);
}

// 重新发起只有开始记录的截断，并重建快照同步所需的锁状态。
void MDCache::start_recovered_truncates()
{
  dout(10) << "start_recovered_truncates" << dendl;
  for (auto p = mds->mdlog->segments.begin();
       p != mds->mdlog->segments.end();
       ++p) {
    auto&& ls = p->second;
    for (auto q = ls->truncating_inodes.begin();
	 q != ls->truncating_inodes.end();
	 ++q) {
      CInode *in = *q;
      in->auth_pin(this);

      if (!in->client_need_snapflush.empty() &&
	  (in->get_caps_issued() & CEPH_CAP_FILE_BUFFER)) {
	ceph_assert(in->filelock.is_stable());
	in->filelock.set_state(LOCK_XLOCKDONE);
	// 恢复时没有原始请求替文件锁固定权威，需在此补上。
	in->auth_pin(&in->filelock);
	in->filelock.set_xlock_snap_sync(new C_MDC_RetryTruncate(this, in, ls));
	// start_files_to_recover will revoke caps
	continue;
      }
      _truncate_inode(in, ls);
    }
  }
}


// 清除记录安全后才落实编号释放并核对编号表版本。
class C_MDS_purge_completed_finish : public MDCacheLogContext {
  // 复制已清除的编号区间，使日志提交期间仍可准确归还编号。
  interval_set<inodeno_t> inos;
  // 原段在对应清除范围完成前仍有待办记录。
  LogSegmentRef ls; 
  // 非零版本用于核对编号表实际应用顺序。
  version_t inotablev;
public:
  C_MDS_purge_completed_finish(MDCache *m, const interval_set<inodeno_t>& _inos,
			       LogSegmentRef const& _ls, version_t iv)
    : MDCacheLogContext(m), inos(_inos), ls(_ls), inotablev(iv) {}
  void finish(int r) override {
    ceph_assert(r == 0);
    if (inotablev) {
      get_mds()->inotable->apply_release_ids(inos);
      ceph_assert(get_mds()->inotable->get_version() == inotablev);
    }
    // 编号表更新完成后才通知原段解除这批清除依赖。
    ls->purge_inodes_finish(inos);
  }
};

// 逐段重启日志中尚未完成的 inode 清除任务。
void MDCache::start_purge_inodes(){
  dout(10) << "start_purge_inodes" << dendl;
  for (auto& p : mds->mdlog->segments){
    auto&& ls = p.second;
    if (ls->purging_inodes.size()){
      purge_inodes(ls->purging_inodes, ls);
    }
  }
}

// 批量清除编号对应的首个对象，全部返回后才记录编号释放。
void MDCache::purge_inodes(const interval_set<inodeno_t>& inos, LogSegmentRef const& ls)
{
  dout(10) << __func__ << " purging inos " << inos << " logseg " << ls->seq << dendl;
  // FIXME: handle non-default data pool and namespace

  auto cb = new LambdaContext([this, inos, ls](int r){
      // 汇聚结果只接受成功或对象已不存在，其他错误会触发断言。
      ceph_assert(r == 0 || r == -2);
      // 先投影编号表版本，将该版本与原日志段一起写入清除事件。
      mds->inotable->project_release_ids(inos);
      version_t piv = mds->inotable->get_projected_version();
      ceph_assert(piv != 0);
      mds->mdlog->submit_entry(new EPurged(inos, ls->seq, piv),
				     new C_MDS_purge_completed_finish(this, inos, ls, piv));
      mds->mdlog->flush();
    });
  
  C_GatherBuilder gather(g_ceph_context,
			  new C_OnFinisher(new MDSIOContextWrapper(mds, cb), mds->finisher));
  SnapContext nullsnapc;
  for (const auto& [start, len] : inos) {
    for (auto i = start; i < start + len ; i += 1) {
      // 每个编号只清除默认布局的第零个对象，此路径未处理自定义数据池和命名空间。
      filer.purge_range(i, &default_file_layout, nullsnapc, 0, 1,
			ceph::real_clock::now(), 0, gather.new_sub());
    }
  }
  gather.activate();
}

// ================================================================================
// cache trimming

// 先尝试底部队列，再按内存压力或指定数量淘汰主队列中的目录项。
std::pair<bool, uint64_t> MDCache::trim_lru(uint64_t count, expiremap& expiremap)
{
  bool is_standby_replay = mds->is_standby_replay();
  std::vector<CDentry *> unexpirables;
  uint64_t trimmed = 0;

  auto trim_threshold = g_conf().get_val<Option::size_t>("mds_cache_trim_threshold");

  dout(7) << "trim_lru trimming " << count
          << " items from LRU"
          << " size=" << lru.lru_get_size()
          << " mid=" << lru.lru_get_top()
          << " pintail=" << lru.lru_get_pintail()
          << " pinned=" << lru.lru_get_num_pinned()
          << dendl;

  dout(20) << "bottom_lru: " << bottom_lru.lru_get_size() << " items"
              ", " << bottom_lru.lru_get_top() << " top"
              ", " << bottom_lru.lru_get_bot() << " bot"
              ", " << bottom_lru.lru_get_pintail() << " pintail"
              ", " << bottom_lru.lru_get_num_pinned() << " pinned"
              << dendl;

  const uint64_t trim_counter_start = trim_counter.get();
  bool throttled = false;
  while (1) {
    // 用进入本轮前的衰减计数加本轮成功数判断是否限速。
    throttled |= trim_counter_start+trimmed >= trim_threshold;
    if (throttled) {
      logger->inc(l_mdc_cache_trim_throttle);
      break;
    }
    CDentry *dn = static_cast<CDentry*>(bottom_lru.lru_expire());
    if (!dn)
      break;
    // 返回真代表暂不可淘汰，暂存到本轮结束再放回，避免反复选中。
    if (trim_dentry(dn, expiremap)) {
      unexpirables.push_back(dn);
    } else {
      trimmed++;
    }
  }

  for (auto &dn : unexpirables) {
    bottom_lru.lru_insert_mid(dn);
  }
  unexpirables.clear();

  dout(20) << "lru: " << lru.lru_get_size() << " items"
              ", " << lru.lru_get_top() << " top"
              ", " << lru.lru_get_bot() << " bot"
              ", " << lru.lru_get_pintail() << " pintail"
              ", " << lru.lru_get_num_pinned() << " pinned"
              << dendl;

  // trim dentries from the LRU until count is reached
  while (!throttled && (cache_toofull() || count > 0)) {
    throttled |= trim_counter_start+trimmed >= trim_threshold;
    if (throttled) {
      logger->inc(l_mdc_cache_trim_throttle);
      break;
    }
    CDentry *dn = static_cast<CDentry*>(lru.lru_expire());
    if (!dn) {
      break;
    }
    // 热备重放仍需打开文件链表上的对象，暂时保留这些目录项。
    if ((is_standby_replay && dn->get_linkage()->inode &&
        dn->get_linkage()->inode->item_open_file.is_on_list())) {
      dout(20) << "unexpirable: " << *dn << dendl;
      unexpirables.push_back(dn);
    } else if (trim_dentry(dn, expiremap)) {
      unexpirables.push_back(dn);
    } else {
      trimmed++;
      if (count > 0) count--;
    }
  }
  // 只对成功移除的对象计费，返回值另行报告是否触发限速。
  trim_counter.hit(trimmed);

  for (auto &dn : unexpirables) {
    lru.lru_insert_mid(dn);
  }
  unexpirables.clear();

  dout(7) << "trim_lru trimmed " << trimmed << " items" << dendl;
  return std::pair<bool, uint64_t>(throttled, trimmed);
}

/*
 * note: only called while MDS is active or stopping... NOT during recovery.
 * however, we may expire a replica whose authority is recovering.
 *
 * @param count is number of dentries to try to expire
 */
// 淘汰目录项后再检查空子树和基础目录，最后合并发送副本过期消息。
std::pair<bool, uint64_t> MDCache::trim(uint64_t count)
{
  uint64_t used = cache_size();
  uint64_t limit = cache_memory_limit;
  expiremap expiremap;

  dout(5) << "trim bytes_used=" << bytes2str(used)
          << " limit=" << bytes2str(limit)
          << " reservation=" << cache_reservation
          << "% count=" << count << dendl;

  // process delayed eval_stray()
  stray_manager.advance_delayed();

  auto result = trim_lru(count, expiremap);
  auto& trimmed = result.second;

  // trim non-auth, non-bound subtrees
  for (auto p = subtrees.begin(); p != subtrees.end();) {
    CDir *dir = p->first;
    ++p;
    CInode *diri = dir->get_inode();
    if (dir->is_auth()) {
      if (diri->is_auth() && !diri->is_base()) {
        /* this situation should correspond to an export pin */
        if (dir->get_num_head_items() == 0 && dir->get_num_ref() == 1) {
          /* pinned empty subtree, try to drop */
          if (dir->state_test(CDir::STATE_AUXSUBTREE)) {
            dout(20) << "trimming empty pinned subtree " << *dir << dendl;
            dir->state_clear(CDir::STATE_AUXSUBTREE);
            remove_subtree(dir);
            diri->close_dirfrag(dir->dirfrag().frag);
          }
        }
      } else if (!diri->is_auth() && !diri->is_base() && dir->get_num_head_items() == 0) {
        if (dir->state_test(CDir::STATE_EXPORTING) ||
           !(mds->is_active() || mds->is_stopping()) ||
           dir->is_freezing() || dir->is_frozen())
          continue;

        migrator->export_empty_import(dir);
        ++trimmed;
      }
    } else if (!diri->is_auth() && dir->get_num_ref() <= 1) {
      // only subtree pin
      if (diri->get_num_ref() > diri->get_num_subtree_roots()) {
        continue;
      }

      // don't trim subtree root if its auth MDS is recovering.
      // This simplify the cache rejoin code.
      // 对端重连确认尚未收到时保留子树根，供回执定位。
      if (dir->is_subtree_root() && rejoin_ack_gather.count(dir->get_dir_auth().first))
        continue;
      trim_dirfrag(dir, 0, expiremap);
      ++trimmed;
    }
  }

  // trim root?
  // 停止服务时尝试释放通常常驻的根目录及其分片。
  if (mds->is_stopping() && root) {
    auto&& ls = root->get_dirfrags();
    for (const auto& dir : ls) {
      if (dir->get_num_ref() == 1) { // subtree pin
	trim_dirfrag(dir, 0, expiremap);
        ++trimmed;
      }
    }
    if (root->get_num_ref() == 0) {
      trim_inode(0, root, 0, expiremap);
      ++trimmed;
    }
  }

  std::set<mds_rank_t> stopping;
  mds->mdsmap->get_mds_set(stopping, MDSMap::STATE_STOPPING);
  stopping.erase(mds->get_nodeid());
  for (auto rank : stopping) {
    CInode* mdsdir_in = get_inode(MDS_INO_MDSDIR(rank));
    if (!mdsdir_in)
      continue;

    auto em = expiremap.emplace(std::piecewise_construct, std::forward_as_tuple(rank), std::forward_as_tuple());
    if (em.second) {
      em.first->second = make_message<MCacheExpire>(mds->get_nodeid());
    }

    dout(20) << __func__ << ": try expiring " << *mdsdir_in << " for stopping mds." << mds->get_nodeid() <<  dendl;

    const bool aborted = expire_recursive(mdsdir_in, expiremap);
    if (!aborted) {
      dout(20) << __func__ << ": successfully expired mdsdir" << dendl;
      auto&& ls = mdsdir_in->get_dirfrags();
      for (auto dir : ls) {
	if (dir->get_num_ref() == 1) {  // subtree pin
	  trim_dirfrag(dir, dir, expiremap);
          ++trimmed;
        }
      }
      if (mdsdir_in->get_num_ref() == 0) {
	trim_inode(NULL, mdsdir_in, NULL, expiremap);
        ++trimmed;
      }
    } else {
      dout(20) << __func__ << ": some unexpirable contents in mdsdir" << dendl;
    }
  }

  // Other rank's base inodes (when I'm stopping)
  if (mds->is_stopping()) {
    for (auto p = base_inodes.begin();
         p != base_inodes.end();) {
      CInode *base_in = *p;
      ++p;
      if (MDS_INO_IS_MDSDIR(base_in->ino()) &&
	  MDS_INO_MDSDIR_OWNER(base_in->ino()) != mds->get_nodeid()) {
        dout(20) << __func__ << ": maybe trimming base: " << *base_in << dendl;
        // 基础目录没有父项驱动淘汰，停止阶段要单独检查剩余引用。
        if (base_in->get_num_ref() == 0) {
          trim_inode(NULL, base_in, NULL, expiremap);
          ++trimmed;
        }
      }
    }
  }

  // send any expire messages
  send_expire_messages(expiremap);

  return result;
}

// 按权威端发送本轮积累的过期通知，降级时检查对端恢复进度。
void MDCache::send_expire_messages(expiremap& expiremap)
{
  // send expires
  for (const auto &p : expiremap) {
    if (mds->is_cluster_degraded() &&
	(mds->mdsmap->get_state(p.first) < MDSMap::STATE_REJOIN ||
	 (mds->mdsmap->get_state(p.first) == MDSMap::STATE_REJOIN &&
	  rejoin_sent.count(p.first) == 0))) {
      continue;
    }
    dout(7) << "sending cache_expire to " << p.first << dendl;
    mds->send_message_mds(p.second, p.first);
  }
  expiremap.clear();
}


// 尝试移除单个目录项，返回真要求调用者保留该项并稍后重试。
bool MDCache::trim_dentry(CDentry *dn, expiremap& expiremap)
{
  dout(12) << "trim_dentry " << *dn << dendl;
  
  CDentry::linkage_t *dnl = dn->get_linkage();

  CDir *dir = dn->get_dir();
  ceph_assert(dir);
  
  CDir *con = get_subtree_root(dir);
  if (con)
    dout(12) << " in container " << *con << dendl;
  else {
    dout(12) << " no container; under a not-yet-linked dir" << dendl;
    ceph_assert(dn->is_auth());
  }

  // If replica dentry is not readable, it's likely we will receive
  // MDentryLink/MDentryUnlink message soon (It's possible we first
  // receive a MDentryUnlink message, then MDentryLink message)
  // MDentryLink message only replicates an inode, so we should
  // avoid trimming the inode's parent dentry. This is because that
  // unconnected replicas are problematic for subtree migration.
  // 普通副本名称锁不可读时不能丢弃链接，暂存目录有单独例外。
  if (!dn->is_auth() && !dn->lock.can_read(-1) &&
      !dn->get_dir()->get_inode()->is_stray())
    return true;

  // adjust the dir state
  // NOTE: we can safely remove a clean, null dentry without effecting
  //       directory completeness.
  // (check this _before_ we unlink the inode, below!)
  bool clear_complete = false;
  // 在断链前判断是否失去完整性，干净的空项没有对应持久化名称。
  if (dn->is_auth() && !(dnl->is_null() && dn->is_clean()))
    clear_complete = true;

  // unlink the dentry
  if (dnl->is_remote()) {
    // just unlink.
    dir->unlink_inode(dn, false);
  } else if (dnl->is_primary()) {
    // expire the inode, too.
    CInode *in = dnl->get_inode();
    ceph_assert(in);
    // 主链接目标若还不能释放，目录项也必须保留。
    if (trim_inode(dn, in, con, expiremap))
      return true; // purging stray instead of trimming
  } else {
    ceph_assert(dnl->is_null());
  }

  // 副本退出时向有效权威端报告原副本编号，跳过自身和重复目标。
  if (!dn->is_auth()) {
    // notify dentry authority.
    mds_authority_t auth = dn->authority();
    
    for (int p=0; p<2; p++) {
      mds_rank_t a = auth.first;
      if (p) a = auth.second;
      if (a < 0 || (p == 1 && auth.second == auth.first)) break;
      if (mds->get_nodeid() == auth.second &&
	  con->is_importing()) break;                // don't send any expire while importing.
      if (a == mds->get_nodeid()) continue;          // on export, ignore myself.
      
      dout(12) << "  sending expire to mds." << a << " on " << *dn << dendl;
      ceph_assert(a != mds->get_nodeid());
      auto em = expiremap.emplace(std::piecewise_construct, std::forward_as_tuple(a), std::forward_as_tuple());
      if (em.second)
	em.first->second = make_message<MCacheExpire>(mds->get_nodeid());
      em.first->second->add_dentry(con->dirfrag(), dir->dirfrag(), dn->get_name(), dn->last, dn->get_replica_nonce());
    }
  }

  if (clear_complete) {
    // 当前名称加入布隆过滤器，后续未命中缓存时仍可能需要查盘。
    if (dn->last == CEPH_NOSNAP)
      dir->add_to_bloom(dn);
    dir->state_clear(CDir::STATE_COMPLETE);
  }

  // remove dentry
  dir->remove_dentry(dn);
  
  if (mds->logger) mds->logger->inc(l_mds_inodes_expired);
  return false;
}


// 关闭分片前先移除子树固定，并为非权威副本登记过期通知。
void MDCache::trim_dirfrag(CDir *dir, CDir *con, expiremap& expiremap)
{
  dout(15) << "trim_dirfrag " << *dir << dendl;

  if (dir->is_subtree_root()) {
    ceph_assert(!dir->is_auth() ||
	   (!dir->is_replicated() && dir->inode->is_base()));
    remove_subtree(dir);	// remove from subtree map
  }
  ceph_assert(dir->get_num_ref() == 0);

  CInode *in = dir->get_inode();

  if (!dir->is_auth()) {
    mds_authority_t auth = dir->authority();
    
    // was this an auth delegation?  (if so, slightly modified container)
    dirfrag_t condf;
    if (dir->is_subtree_root()) {
      dout(12) << " subtree root, container is " << *dir << dendl;
      con = dir;
      condf = dir->dirfrag();
    } else {
      condf = con->dirfrag();
    }
      
    for (int p=0; p<2; p++) {
      mds_rank_t a = auth.first;
      if (p) a = auth.second;
      if (a < 0 || (p == 1 && auth.second == auth.first)) break;
      if (mds->get_nodeid() == auth.second &&
	  con->is_importing()) break;                // don't send any expire while importing.
      if (a == mds->get_nodeid()) continue;          // on export, ignore myself.

      dout(12) << "  sending expire to mds." << a << " on   " << *dir << dendl;
      ceph_assert(a != mds->get_nodeid());
      auto em = expiremap.emplace(std::piecewise_construct, std::forward_as_tuple(a), std::forward_as_tuple());
      if (em.second)
	em.first->second = make_message<MCacheExpire>(mds->get_nodeid()); /* new */
      em.first->second->add_dir(condf, dir->dirfrag(), dir->replica_nonce);
    }
  }
  
  in->close_dirfrag(dir->dirfrag().frag);
}

/**
 * Try trimming an inode from the cache
 *
 * @return true if the inode is still in cache, else false if it was trimmed
 */
// 释放无引用 inode 前检查分片树和暂存清理是否仍需要它。
bool MDCache::trim_inode(CDentry *dn, CInode *in, CDir *con, expiremap& expiremap)
{
  dout(15) << "trim_inode " << *in << dendl;
  ceph_assert(in->get_num_ref() == 0);

  if (in->is_dir()) {
    // If replica inode's dirfragtreelock is not readable, it's likely
    // some dirfrags of the inode are being fragmented and we will receive
    // MMDSFragmentNotify soon. MMDSFragmentNotify only replicates the new
    // dirfrags, so we should avoid trimming these dirfrags' parent inode.
    // This is because that unconnected replicas are problematic for
    // subtree migration.
    //
    // 副本分片树无法取得读锁时停止淘汰，避免按变动中的分片结构拆除。
    if (!in->is_auth() && !mds->locker->rdlock_try(&in->dirfragtreelock, -1)) {
      return true;
    }

    // DIR
    auto&& dfls = in->get_dirfrags();
    for (const auto& dir : dfls) {
      ceph_assert(!dir->is_subtree_root());
      trim_dirfrag(dir, con ? con:dir, expiremap);  // if no container (e.g. root dirfrag), use *p
    }
  }
  
  // INODE
  if (in->is_auth()) {
    // eval stray after closing dirfrags
    if (dn && !dn->state_test(CDentry::STATE_PURGING)) {
      // 评估暂存对象可能启动清除或新增引用，随后必须重新判断。
      maybe_eval_stray(in);
      if (dn->state_test(CDentry::STATE_PURGING) || dn->get_num_ref() > 0)
	return true;
    }
  } else {
    mds_authority_t auth = in->authority();
    
    dirfrag_t df;
    if (con)
      df = con->dirfrag();
    else
      df = dirfrag_t(0,frag_t());   // must be a root or stray inode.

    for (int p=0; p<2; p++) {
      mds_rank_t a = auth.first;
      if (p) a = auth.second;
      if (a < 0 || (p == 1 && auth.second == auth.first)) break;
      if (con && mds->get_nodeid() == auth.second &&
	  con->is_importing()) break;                // don't send any expire while importing.
      if (a == mds->get_nodeid()) continue;          // on export, ignore myself.

      dout(12) << "  sending expire to mds." << a << " on " << *in << dendl;
      ceph_assert(a != mds->get_nodeid());
      auto em = expiremap.emplace(std::piecewise_construct, std::forward_as_tuple(a), std::forward_as_tuple());
      if (em.second)
	em.first->second = make_message<MCacheExpire>(mds->get_nodeid()); /* new */
      em.first->second->add_inode(df, in->vino(), in->get_replica_nonce());
    }
  }

  /*
  if (in->is_auth()) {
    if (in->hack_accessed)
      mds->logger->inc("outt");
    else {
      mds->logger->inc("outut");
      mds->logger->fset("oututl", ceph_clock_now() - in->hack_load_stamp);
    }
  }
  */
    
  // unlink
  if (dn)
    dn->get_dir()->unlink_inode(dn, false);
  remove_inode(in);
  return false;
}


/**
 * trim_non_auth - remove any non-auth items from our cache
 *
 * this reduces the amount of non-auth metadata in our cache, reducing the 
 * load incurred by the rejoin phase.
 *
 * the only non-auth items that remain are those that are needed to 
 * attach our own subtrees to the root.  
 *
 * when we are done, all dentries will be in the top bit of the lru.
 *
 * why we have to do this:
 *  we may not have accurate linkage for non-auth items.  which means we will 
 *  know which subtree it falls into, and can not be sure to declare it to the
 *  correct authority.  
 */
// 恢复期间优先清除非权威缓存，暂时取出的权威项要重新入队。
void MDCache::trim_non_auth()
{
  dout(7) << "trim_non_auth" << dendl;
  
  // temporarily pin all subtree roots
  for (auto p = subtrees.begin();
       p != subtrees.end();
       ++p) 
    p->first->get(CDir::PIN_SUBTREETEMP);

  list<CDentry*> auth_list;
  
  // trim non-auth items from the lru
  for (;;) {
    CDentry *dn = NULL;
    if (bottom_lru.lru_get_size() > 0)
      dn = static_cast<CDentry*>(bottom_lru.lru_expire());
    if (!dn && lru.lru_get_size() > 0)
      dn = static_cast<CDentry*>(lru.lru_expire());
    if (!dn)
	break;

    CDentry::linkage_t *dnl = dn->get_linkage();

    if (dn->is_auth()) {
      // add back into lru (at the top)
      auth_list.push_back(dn);

      // 本地权威目录项也可能缓存远程目标，此时只断开副本关联。
      if (dnl->is_remote() && dnl->get_inode() && !dnl->get_inode()->is_auth())
	dn->unlink_remote(dnl);
    } else {
      // non-auth.  expire.
      CDir *dir = dn->get_dir();
      ceph_assert(dir);

      // unlink the dentry
      dout(10) << " removing " << *dn << dendl;
      if (dnl->is_remote()) {
	dir->unlink_inode(dn, false);
      } 
      else if (dnl->is_primary()) {
	CInode *in = dnl->get_inode();
	dout(10) << " removing " << *in << dendl;
	auto&& ls = in->get_dirfrags();
	for (const auto& subdir : ls) {
	  ceph_assert(!subdir->is_subtree_root());
	  in->close_dirfrag(subdir->dirfrag().frag);
	}
	dir->unlink_inode(dn, false);
	remove_inode(in);
      } 
      else {
	ceph_assert(dnl->is_null());
      }

      ceph_assert(!dir->has_bloom());
      dir->remove_dentry(dn);
      // adjust the dir state
      dir->state_clear(CDir::STATE_COMPLETE);  // dir incomplete!
      // close empty non-auth dirfrag
      if (!dir->is_subtree_root() && dir->get_num_any() == 0)
	dir->inode->close_dirfrag(dir->get_frag());
    }
  }

  for (const auto& dn : auth_list) {
      if (dn->state_test(CDentry::STATE_BOTTOMLRU))
	bottom_lru.lru_insert_mid(dn);
      else
	lru.lru_insert_top(dn);
  }

  // move everything in the pintail to the top bit of the lru.
  lru.lru_touch_entire_pintail();

  // unpin all subtrees
  for (auto p = subtrees.begin();
       p != subtrees.end();
       ++p) 
    p->first->put(CDir::PIN_SUBTREETEMP);

  if (lru.lru_get_size() == 0 &&
      bottom_lru.lru_get_size() == 0) {
    // root, stray, etc.?
    auto p = inode_map.begin();
    while (p != inode_map.end()) {
      CInode *in = p->second;
      ++p;
      if (!in->is_auth()) {
	auto&& ls = in->get_dirfrags();
	for (const auto& dir : ls) {
	  dout(10) << " removing " << *dir << dendl;
	  ceph_assert(dir->get_num_ref() == 1);  // SUBTREE
	  remove_subtree(dir);
	  in->close_dirfrag(dir->dirfrag().frag);
	}
	dout(10) << " removing " << *in << dendl;
	ceph_assert(!in->get_parent_dn());
	ceph_assert(in->get_num_ref() == 0);
	remove_inode(in);
      }
    }
  }

  show_subtrees();
}

/**
 * Recursively trim the subtree rooted at directory to remove all
 * CInodes/CDentrys/CDirs that aren't links to remote MDSes, or ancestors
 * of those links. This is used to clear invalid data out of the cache.
 * Note that it doesn't clear the passed-in directory, since that's not
 * always safe.
 */
// 递归裁剪非权威分片，同时保留通往独立子树或回滚所需对象的路径。
bool MDCache::trim_non_auth_subtree(CDir *dir)
{
  dout(10) << "trim_non_auth_subtree(" << dir << ") " << *dir << dendl;

  bool keep_dir = !can_trim_non_auth_dirfrag(dir);

  auto j = dir->begin();
  auto i = j;
  while (j != dir->end()) {
    i = j++;
    CDentry *dn = i->second;
    dout(10) << "trim_non_auth_subtree(" << dir << ") Checking dentry " << dn << dendl;
    CDentry::linkage_t *dnl = dn->get_linkage();
    if (dnl->is_primary()) { // check for subdirectories, etc
      CInode *in = dnl->get_inode();
      bool keep_inode = false;
      if (in->is_dir()) {
        auto&& subdirs = in->get_dirfrags();
        for (const auto& subdir : subdirs) {
          if (subdir->is_subtree_root()) {
            keep_inode = true;
            dout(10) << "trim_non_auth_subtree(" << dir << ") keeping " << *subdir << dendl;
          } else {
            if (trim_non_auth_subtree(subdir))
              keep_inode = true;
            else {
              in->close_dirfrag(subdir->get_frag());
              dir->state_clear(CDir::STATE_COMPLETE);  // now incomplete!
            }
          }
        }

      }
      if (!keep_inode) { // remove it!
        dout(20) << "trim_non_auth_subtree(" << dir << ") removing inode " << in << " with dentry" << dn << dendl;
        dir->unlink_inode(dn, false);
        remove_inode(in);
	ceph_assert(!dir->has_bloom());
        dir->remove_dentry(dn);
      } else {
        dout(20) << "trim_non_auth_subtree(" << dir << ") keeping inode " << in << " with dentry " << dn <<dendl;
	dn->clear_auth();
	in->state_clear(CInode::STATE_AUTH);
      }
    // 回滚仍可能按原名称查找空目录项，不能一并删除。
    } else if (keep_dir && dnl->is_null()) { // keep null dentry for peer rollback
      dout(20) << "trim_non_auth_subtree(" << dir << ") keeping dentry " << dn <<dendl;
    } else { // just remove it
      dout(20) << "trim_non_auth_subtree(" << dir << ") removing dentry " << dn << dendl;
      if (dnl->is_remote())
        dir->unlink_inode(dn, false);
      dir->remove_dentry(dn);
    }
  }
  dir->state_clear(CDir::STATE_AUTH);
  /**
   * We've now checked all our children and deleted those that need it.
   * Now return to caller, and tell them if *we're* a keeper.
   */
  return keep_dir || dir->get_num_any();
}

/*
 * during replay, when we determine a subtree is no longer ours, we
 * try to trim it from our cache.  because subtrees must be connected
 * to the root, the fact that we can trim this tree may mean that our
 * children or parents can also be trimmed.
 */
// 先清理可移除的下界，再沿父链收缩失去依赖的非权威子树。
void MDCache::try_trim_non_auth_subtree(CDir *dir)
{
  dout(10) << "try_trim_nonauth_subtree " << *dir << dendl;

  // can we now trim child subtrees?
  set<CDir*> bounds;
  get_subtree_bounds(dir, bounds);
  for (auto p = bounds.begin(); p != bounds.end(); ++p) {
    CDir *bd = *p;
    if (bd->get_dir_auth().first != mds->get_nodeid() &&  // we are not auth
	bd->get_num_any() == 0 && // and empty
	can_trim_non_auth_dirfrag(bd)) {
      CInode *bi = bd->get_inode();
      dout(10) << " closing empty non-auth child subtree " << *bd << dendl;
      remove_subtree(bd);
      bd->mark_clean();
      bi->close_dirfrag(bd->get_frag());
    }
  }

  if (trim_non_auth_subtree(dir)) {
    // keep
    try_subtree_merge(dir);
  } else {
    // can we trim this subtree (and possibly our ancestors) too?
    while (true) {
      CInode *diri = dir->get_inode();
      if (diri->is_base()) {
	if (!diri->is_root() && diri->authority().first != mds->get_nodeid()) {
	  dout(10) << " closing empty non-auth subtree " << *dir << dendl;
	  remove_subtree(dir);
	  dir->mark_clean();
	  diri->close_dirfrag(dir->get_frag());

	  dout(10) << " removing " << *diri << dendl;
	  ceph_assert(!diri->get_parent_dn());
	  ceph_assert(diri->get_num_ref() == 0);
	  remove_inode(diri);
	}
	break;
      }

      CDir *psub = get_subtree_root(diri->get_parent_dir());
      dout(10) << " parent subtree is " << *psub << dendl;
      // 上级已是本地权威范围时停止向上回收。
      if (psub->get_dir_auth().first == mds->get_nodeid())
	break;  // we are auth, keep.

      dout(10) << " closing empty non-auth subtree " << *dir << dendl;
      remove_subtree(dir);
      dir->mark_clean();
      diri->close_dirfrag(dir->get_frag());

      dout(10) << " parent subtree also non-auth: " << *psub << dendl;
      if (trim_non_auth_subtree(psub))
	break;
      dir = psub;
    }
  }

  show_subtrees();
}

// 热备淘汰日志段时解除重放产生的各类脏引用和截断跟踪。
void MDCache::standby_trim_segment(LogSegmentRef const& ls)
{
  ls->new_dirfrags.clear_list();
  ls->open_files.clear_list();

  while (!ls->dirty_dirfrags.empty()) {
    CDir *dir = ls->dirty_dirfrags.front();
    dir->mark_clean();
  }
  while (!ls->dirty_inodes.empty()) {
    CInode *in = ls->dirty_inodes.front();
    in->mark_clean();
  }
  while (!ls->dirty_dentries.empty()) {
    CDentry *dn = ls->dirty_dentries.front();
    dn->mark_clean();
  }
  while (!ls->dirty_parent_inodes.empty()) {
    CInode *in = ls->dirty_parent_inodes.front();
    in->clear_dirty_parent();
  }
  while (!ls->dirty_dirfrag_dir.empty()) {
    CInode *in = ls->dirty_dirfrag_dir.front();
    in->filelock.remove_dirty();
  }
  while (!ls->dirty_dirfrag_nest.empty()) {
    CInode *in = ls->dirty_dirfrag_nest.front();
    in->nestlock.remove_dirty();
  }
  while (!ls->dirty_dirfrag_dirfragtree.empty()) {
    CInode *in = ls->dirty_dirfrag_dirfragtree.front();
    in->dirfragtreelock.remove_dirty();
  }
  while (!ls->truncating_inodes.empty()) {
    auto it = ls->truncating_inodes.begin();
    CInode *in = *it;
    ls->truncating_inodes.erase(it);
    in->put(CInode::PIN_TRUNCATING);
  }
}

// 按容器和副本代次处理过期通知，避免旧消息误删新副本。
void MDCache::handle_cache_expire(const cref_t<MCacheExpire> &m)
{
  mds_rank_t from = mds_rank_t(m->get_from());
  
  dout(7) << "cache_expire from mds." << from << dendl;

  if (mds->get_state() < MDSMap::STATE_REJOIN) {
    return;
  }

  set<SimpleLock *> gather_locks;
  // loop over realms
  for (const auto &p : m->realms) {
    // check container?
    if (p.first.ino > 0) {
      CInode *expired_inode = get_inode(p.first.ino);
      ceph_assert(expired_inode);  // we had better have this.
      CDir *parent_dir = expired_inode->get_approx_dirfrag(p.first.frag);
      ceph_assert(parent_dir);

      int export_state = -1;
      if (parent_dir->is_auth() && parent_dir->is_exporting()) {
	export_state = migrator->get_export_state(parent_dir);
	ceph_assert(export_state >= 0);
      }

      // 迁移期间归属不适合立即处理时按子树暂存消息。
      if (!parent_dir->is_auth() ||
	  (export_state != -1 &&
	   ((export_state == Migrator::EXPORT_WARNING &&
	     migrator->export_has_warned(parent_dir,from)) ||
	    export_state == Migrator::EXPORT_EXPORTING ||
	    export_state == Migrator::EXPORT_LOGGINGFINISH ||
	    (export_state == Migrator::EXPORT_NOTIFYING &&
	     !migrator->export_has_notified(parent_dir,from))))) {

	// not auth.
	dout(7) << "delaying nonauth|warned expires for " << *parent_dir << dendl;
	ceph_assert(parent_dir->is_frozen_tree_root());
	
	// make a message container

        auto em = delayed_expire[parent_dir].emplace(std::piecewise_construct, std::forward_as_tuple(from), std::forward_as_tuple());
        if (em.second)
	  em.first->second = make_message<MCacheExpire>(from); /* new */

	// merge these expires into it
	em.first->second->add_realm(p.first, p.second);
	continue;
      }
      ceph_assert(export_state <= Migrator::EXPORT_PREPPING ||
             (export_state == Migrator::EXPORT_WARNING &&
              !migrator->export_has_warned(parent_dir, from)));

      dout(7) << "expires for " << *parent_dir << dendl;
    } else {
      dout(7) << "containerless expires (root, stray inodes)" << dendl;
    }

    // INODES
    for (const auto &q : p.second.inodes) {
      CInode *in = get_inode(q.first);
      unsigned nonce = q.second;
      
      if (!in) {
	dout(0) << " inode expire on " << q.first << " from " << from 
		<< ", don't have it" << dendl;
	ceph_assert(in);
      }        
      ceph_assert(in->is_auth());
      dout(20) << __func__ << ": expiring inode " << *in << dendl;
      
      // check nonce
      // 仅当前代次匹配时才删除发送端的 inode 副本记录。
      if (nonce == in->get_replica_nonce(from)) {
	// remove from our cached_by
	dout(7) << " inode expire on " << *in << " from mds." << from 
		<< " cached_by was " << in->get_replicas() << dendl;
	inode_remove_replica(in, from, false, gather_locks);
      } 
      else {
	// this is an old nonce, ignore expire.
	dout(7) << " inode expire on " << *in << " from mds." << from
		<< " with old nonce " << nonce
		<< " (current " << in->get_replica_nonce(from) << "), dropping" 
		<< dendl;
      }
    }
    
    // DIRS
    for (const auto &q : p.second.dirs) {
      CDir *dir = get_dirfrag(q.first);
      unsigned nonce = q.second;
      
      if (!dir) {
	CInode *diri = get_inode(q.first.ino);
	if (diri) {
	  // 本端尚未发出重连确认且对端已无目录 inode 副本时，逐片撤销该端残留的副本登记。
	  if (mds->is_rejoin() &&
	      rejoin_ack_gather.count(mds->get_nodeid()) && // haven't sent rejoin ack yet
	      !diri->is_replica(from)) {
	    auto&& ls = diri->get_nested_dirfrags();
	    dout(7) << " dir expire on dirfrag " << q.first << " from mds." << from
		    << " while rejoining, inode isn't replicated" << dendl;
	    for (const auto& d : ls) {
	      dir = d;
	      if (dir->is_replica(from)) {
		dout(7) << " dir expire on " << *dir << " from mds." << from << dendl;
		dir->remove_replica(from);
	      }
	    }
	    continue;
	  }
	  CDir *other = diri->get_approx_dirfrag(q.first.frag);
	  if (other) {
	    dout(7) << " dir expire on dirfrag " << q.first << " from mds." << from
		    << " have " << *other << ", mismatched frags, dropping" << dendl;
	    continue;
	  }
	}
	dout(0) << " dir expire on " << q.first << " from " << from
		<< ", don't have it" << dendl;
	ceph_assert(dir);
      }
      dout(20) << __func__ << ": expiring dirfrag " << *dir << dendl;

      ceph_assert(dir->is_auth());

      // check nonce
      if (nonce == dir->get_replica_nonce(from)) {
	// remove from our cached_by
	dout(7) << " dir expire on " << *dir << " from mds." << from
		<< " replicas was " << dir->get_replicas() << dendl;
	dir->remove_replica(from);
      } 
      else {
	// this is an old nonce, ignore expire.
	dout(7) << " dir expire on " << *dir << " from mds." << from 
		<< " with old nonce " << nonce << " (current " << dir->get_replica_nonce(from)
		<< "), dropping" << dendl;
      }
    }
    
    // DENTRIES
    for (const auto &pd : p.second.dentries) {
      dout(10) << " dn expires in dir " << pd.first << dendl;
      CInode *diri = get_inode(pd.first.ino);
      ceph_assert(diri);
      CDir *dir = diri->get_dirfrag(pd.first.frag);
      
      // 目录已重新分片时按名称重新定位所属叶分片。
      if (!dir) {
	dout(0) << " dn expires on " << pd.first << " from " << from
		<< ", must have refragmented" << dendl;
      } else {
	ceph_assert(dir->is_auth());
      }
      
      for (const auto &p : pd.second) {
	unsigned nonce = p.second;
	CDentry *dn;
	
	if (dir) {
	  dn = dir->lookup(p.first.first, p.first.second);
	} else {
	  // which dirfrag for this dentry?
	  CDir *dir = diri->get_dirfrag(diri->pick_dirfrag(p.first.first));
	  ceph_assert(dir); 
	  ceph_assert(dir->is_auth());
	  dn = dir->lookup(p.first.first, p.first.second);
	}

	if (!dn) { 
	  if (dir)
	    dout(0) << "  missing dentry for " << p.first.first << " snap " << p.first.second << " in " << *dir << dendl;
	  else
	    dout(0) << "  missing dentry for " << p.first.first << " snap " << p.first.second << dendl;
	}
	ceph_assert(dn);
	
	// 目录项也独立核对副本代次，不能沿用分片的判断。
	if (nonce == dn->get_replica_nonce(from)) {
	  dout(7) << "  dentry_expire on " << *dn << " from mds." << from << dendl;
	  dentry_remove_replica(dn, from, gather_locks);
	} 
	else {
	  dout(7) << "  dentry_expire on " << *dn << " from mds." << from
		  << " with old nonce " << nonce << " (current " << dn->get_replica_nonce(from)
		  << "), dropping" << dendl;
	}
      }
    }
  }

  for (auto p = gather_locks.begin(); p != gather_locks.end(); ++p) {
    // 集中复查因副本减少而可能结束收集的锁。
    if (!(*p)->is_stable())
      mds->locker->eval_gather(*p);
  }
}

// 子树归属稳定后按发送者重新处理延迟的过期消息。
void MDCache::process_delayed_expire(CDir *dir)
{
  dout(7) << "process_delayed_expire on " << *dir << dendl;
  for (const auto &p : delayed_expire[dir]) {
    handle_cache_expire(p.second);
  }
  delayed_expire.erase(dir);  
}

// 放弃无需再由本端处理的子树过期记录。
void MDCache::discard_delayed_expire(CDir *dir)
{
  dout(7) << "discard_delayed_expire on " << *dir << dendl;
  delayed_expire.erase(dir);  
}

// 撤销 inode 副本并收集因等待者减少而需要重估的锁。
void MDCache::inode_remove_replica(CInode *in, mds_rank_t from, bool rejoin,
				   set<SimpleLock *>& gather_locks)
{
  // 先从对象副本表中移除该端，再清理每把锁的等待关系。
  in->remove_replica(from);
  // 该 rank 已经不持有副本，也不应再参与能力需求计算。
  in->set_mds_caps_wanted(from, 0);
  
  // note: this code calls _eval more often than it needs to!
  // fix lock
  if (in->authlock.remove_replica(from)) gather_locks.insert(&in->authlock);
  if (in->linklock.remove_replica(from)) gather_locks.insert(&in->linklock);
  if (in->snaplock.remove_replica(from)) gather_locks.insert(&in->snaplock);
  if (in->xattrlock.remove_replica(from)) gather_locks.insert(&in->xattrlock);
  if (in->flocklock.remove_replica(from)) gather_locks.insert(&in->flocklock);
  if (in->policylock.remove_replica(from)) gather_locks.insert(&in->policylock);

  // If 'rejoin' is true and the scatter lock is in LOCK_MIX_* state.
  // Don't remove the recovering mds from lock's gathering list because
  // it may hold rejoined wrlocks.
  // 重连时对端可能仍持有恢复出的写锁，处于 LOCK_MIX_* 的分散锁要保留对它的等待。
  if (in->dirfragtreelock.remove_replica(from, rejoin)) gather_locks.insert(&in->dirfragtreelock);
  if (in->filelock.remove_replica(from, rejoin)) gather_locks.insert(&in->filelock);
  if (in->nestlock.remove_replica(from, rejoin)) gather_locks.insert(&in->nestlock);
}

// 撤销名称副本后检查名称锁收集和主目标的暂存清理条件。
void MDCache::dentry_remove_replica(CDentry *dn, mds_rank_t from, set<SimpleLock *>& gather_locks)
{
  dn->remove_replica(from);

  // fix lock
  if (dn->lock.remove_replica(from))
    gather_locks.insert(&dn->lock);

  // Replicated strays might now be elegible for purge
  CDentry::linkage_t *dnl = dn->get_projected_linkage();
  if (dnl->is_primary()) {
    maybe_eval_stray(dnl->get_inode());
  }
}

// 每组租约按到期顺序从队首清理，首个未到期项即可终止本组扫描。
void MDCache::trim_client_leases()
{
  utime_t now = ceph_clock_now();
  
  dout(10) << "trim_client_leases" << dendl;

  std::size_t pool = 0;
  for (const auto& list : client_leases) {
    pool += 1;
    if (list.empty())
      continue;

    auto before = list.size();
    while (!list.empty()) {
      ClientLease *r = list.front();
      if (r->ttl > now) break;
      CDentry *dn = static_cast<CDentry*>(r->parent);
      dout(10) << " expiring client." << r->get_client() << " lease of " << *dn << dendl;
      // 通过目录项和锁管理器撤销租约，使等待租约退出的锁得以推进。
      dn->remove_client_lease(r, mds->locker);
    }
    auto after = list.size();
    dout(10) << "trim_client_leases pool " << pool << " trimmed "
	     << (before-after) << " leases, " << after << " left" << dendl;
  }
}

void MDCache::check_memory_usage()
{
  MemoryModel::mem_snap_t memory_snap;

  if (upkeep_memory_stats) {
    auto maybe_memory_snap = upkeep_memory_stats->full_sample();
    if (maybe_memory_snap) {
      memory_snap = *maybe_memory_snap;
    }
  }
  // else - no access to memory stats. The problem was already reported at thread's init.

  // check client caps
  ceph_assert(CInode::count() == inode_map.size() + snap_inode_map.size() + num_shadow_inodes);
  double caps_per_inode = 0.0;
  if (CInode::count())
    caps_per_inode = (double)Capability::count() / (double)CInode::count();

  dout(2) << "Memory usage: "
	   << " total " << memory_snap.get_total()
	   << ", rss " << memory_snap.get_rss()
	   << ", heap " << memory_snap.get_heap()
	   << ", baseline " << upkeep_mem_baseline.get_heap()
	   << ", " << num_inodes_with_caps << " / " << CInode::count() << " inodes have caps"
	   << ", " << Capability::count() << " caps, " << caps_per_inode << " caps per inode"
	   << dendl;

  mds->update_mlogger();
  mds->mlogger->set(l_mdm_rss, memory_snap.get_rss());
  mds->mlogger->set(l_mdm_heap, memory_snap.get_heap());
}



// =========================================================================================
// shutdown

class C_MDC_ShutdownCheck : public MDCacheContext {
public:
  explicit C_MDC_ShutdownCheck(MDCache *m) : MDCacheContext(m) {}
  void finish(int) override {
    mdcache->shutdown_check();
  }
};

void MDCache::shutdown_check()
{
  dout(0) << "shutdown_check at " << ceph_clock_now() << dendl;

  // cache
  char old_val[32] = { 0 };
  char *o = old_val;
  g_conf().get_val("debug_mds", &o, sizeof(old_val));
  g_conf().set_val("debug_mds", "10");
  g_conf().apply_changes(nullptr);
  show_cache();
  g_conf().set_val("debug_mds", old_val);
  g_conf().apply_changes(nullptr);
  mds->timer.add_event_after(g_conf()->mds_shutdown_check, new C_MDC_ShutdownCheck(this));

  // this
  dout(0) << "lru size now " << lru.lru_get_size() << "/" << bottom_lru.lru_get_size() << dendl;
  dout(0) << "log len " << mds->mdlog->get_num_events() << dendl;


  if (mds->objecter->is_active()) {
    dout(0) << "objecter still active" << dendl;
    mds->objecter->dump_active();
  }
}


void MDCache::shutdown_start()
{
  dout(5) << "shutdown_start" << dendl;

  if (g_conf()->mds_shutdown_check)
    mds->timer.add_event_after(g_conf()->mds_shutdown_check, new C_MDC_ShutdownCheck(this));

  //  g_conf()->debug_mds = 10;
}



// 分轮推进退出流程，返回假表示还有异步工作或引用尚未排空。
bool MDCache::shutdown_pass()
{
  dout(5) << "shutdown_pass" << dendl;
  ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_START);

  if (mds->is_stopped()) {
    dout(5) << " already shut down" << dendl;
    show_cache();
    show_subtrees();
    return true;
  }

  // empty stray dir
  // 先安排暂存项迁出，再尽可能收缩两个缓存队列。
  bool strays_all_exported = shutdown_export_strays();

  // trim cache
  trim(UINT64_MAX);
  dout(5) << "lru size now " << lru.lru_get_size() << "/" << bottom_lru.lru_get_size() << dendl;
  ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_POSTTRIM);

  // Export all subtrees to another active (usually rank 0) if not rank 0
  int num_auth_subtree = 0;
  if (!subtrees.empty() && mds->get_nodeid() != 0) {
    dout(5) << "looking for subtrees to export" << dendl;
    std::vector<CDir*> ls;
    for (auto& [dir, bounds] : subtrees) {
      dout(10) << "  examining " << *dir << " bounds " << bounds << dendl;
      if (dir->get_inode()->is_mdsdir() || !dir->is_auth())
	continue;
      num_auth_subtree++;
      if (dir->is_frozen() ||
          dir->is_freezing() ||
          dir->is_ambiguous_dir_auth() ||
          dir->state_test(CDir::STATE_EXPORTING) ||
          (mds->mdsmap->get_max_mds() > 0 &&
           dir->get_inode()->is_ephemerally_pinned())) {
        continue;
      }
      ls.push_back(dir);
    }

    migrator->clear_export_queue();
    // stopping mds does not call MDBalancer::tick()
    mds->balancer->handle_export_pins();
    for (const auto& dir : ls) {
      mds_rank_t dest = dir->get_inode()->authority().first;
      // 原目标已不活跃时改交零号 rank，避免停机卡在不可用的接收端。
      if (dest > 0 && !mds->mdsmap->is_active(dest))
	dest = 0;
      dout(5) << "sending " << *dir << " back to mds." << dest << dendl;
      migrator->export_dir_nicely(dir, dest);
      ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_POSTONEEXPORT);
    }
  }

  ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_POSTALLEXPORTS);

  if (!strays_all_exported) {
    dout(5) << "waiting for strays to migrate" << dendl;
    return false;
  }

  if (num_auth_subtree > 0) {
    ceph_assert(mds->get_nodeid() > 0);
    dout(5) << "still have " << num_auth_subtree << " auth subtrees" << dendl;
    show_subtrees();
    return false;
  }

  // close out any sessions (and open files!) before we try to trim the log, etc.
  // 尚有会话时只发起一次终止流程，等后续轮次确认关闭。
  if (mds->sessionmap.have_unclosed_sessions()) {
    if (!mds->server->terminating_sessions)
      mds->server->terminate_sessions();
    return false;
  }
  ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_SESSIONTERMINATE);

  // Fully trim the log so that all objects in cache are clean and may be
  // trimmed by a future MDCache::trim. Note that MDSRank::tick does not
  // trim the log such that the cache eventually becomes clean.
  if (mds->mdlog->get_num_segments() > 0 && !mds->mdlog->is_capped()) {
    auto ls = mds->mdlog->get_current_segment();
    // 当前段还有实际事件或脏分片时，另写子树映射以便淘汰旧段。
    if (ls->num_events > 1 || !ls->dirty_dirfrags.empty()) {
      // Current segment contains events other than subtreemap or
      // there are dirty dirfrags (see CDir::log_mark_dirty())
      auto sle = create_subtree_map();
      mds->mdlog->submit_entry(sle);
      mds->mdlog->flush();
      ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_SUBTREEMAP);
    }
  }
  mds->mdlog->trim_all();
  if (mds->mdlog->get_num_segments() > 1) {
    dout(5) << "still >1 segments, waiting for log to trim" << dendl;
    return false;
  }
  ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_TRIMALL);

  // drop our reference to our stray dir inode
  for (int i = 0; i < NUM_STRAY; ++i) {
    if (strays[i] &&
	strays[i]->state_test(CInode::STATE_STRAYPINNED)) {
      strays[i]->state_clear(CInode::STATE_STRAYPINNED);
      strays[i]->put(CInode::PIN_STRAY);
      strays[i]->put_stickydirs();
    }
  }
  ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_STRAYPUT);

  CDir *mydir = myin ? myin->get_dirfrag(frag_t()) : NULL;
  if (mydir && !mydir->is_subtree_root())
    mydir = NULL;

  // subtrees map not empty yet?
  if (subtrees.size() > (mydir ? 1 : 0)) {
    dout(5) << "still have " << num_subtrees() << " subtrees" << dendl;
    show_subtrees();
    migrator->show_importing();
    migrator->show_exporting();
    if (!migrator->is_importing() && !migrator->is_exporting())
      show_cache();
    return false;
  }
  ceph_assert(!migrator->is_exporting());
  ceph_assert(!migrator->is_importing());

  // replicas may dirty scatter locks
  // 私有目录仍被其他 rank 复制时不能销毁其权威对象。
  if (myin && myin->is_replicated()) {
    dout(5) << "still have replicated objects" << dendl;
    return false;
  }

  if ((myin && myin->get_num_auth_pins()) ||
      (mydir && (mydir->get_auth_pins() || mydir->get_dir_auth_pins()))) {
    dout(5) << "still have auth pinned objects" << dendl;
    return false;
  }

  // (only do this once!)
  if (!mds->mdlog->is_capped()) {
    // Every stray removal must reach the journal before the cap: a purge
    // that completes after it could not journal its removal.
    // 已清除的暂存项仍需写出记录，完成前不能封住日志。
    if (!stray_manager.flush_purged_strays()) {
      dout(5) << "still have strays to journal" << dendl;
      return false;
    }
    dout(5) << "capping the mdlog" << dendl;
    mds->mdlog->submit_entry(new ELid());
    mds->mdlog->flush();
    mds->mdlog->cap();
    ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_LOGCAP);
    return false;
  }

  // filer active?
  // 尚有对象请求时延后最后的缓存拆除。
  if (mds->objecter->is_active()) {
    dout(5) << "objecter still active" << dendl;
    mds->objecter->dump_active();
    return false;
  }

  // trim what we can from the cache
  if (lru.lru_get_size() > 0 || bottom_lru.lru_get_size() > 0) {
    dout(5) << "there's still stuff in the cache: " << lru.lru_get_size() << "/" << bottom_lru.lru_get_size()  << dendl;
    show_cache();
    //dump();
    return false;
  }

  // make mydir subtree go away
  if (mydir) {
    // 除子树固定之外还有引用时，等待使用者退出。
    if (mydir->get_num_ref() > 1) { // subtree pin
      dout(5) << "there's still reference to mydir " << *mydir << dendl;
      show_cache();
      return false;
    }

    remove_subtree(mydir);
    myin->close_dirfrag(mydir->get_frag());
  }
  ceph_assert(subtrees.empty());
  ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_EMPTYSUBTREES);

  if (myin) {
    remove_inode(myin);
    ceph_assert(!myin);
  }
  ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_MYINREMOVAL);

  if (global_snaprealm) {
    remove_inode(global_snaprealm->inode);
    global_snaprealm = nullptr;
  }
  ceph_assert(kill_shutdown_at != KILL_SHUTDOWN_AT::SHUTDOWN_GLOBALSNAPREALMREMOVAL);
  
  // done!
  dout(5) << "shutdown done." << dendl;
  return true;
}

// 非零号 rank 分批迁出暂存项，跨轮保存分片和名称游标。
bool MDCache::shutdown_export_strays()
{
  static const unsigned MAX_EXPORTING = 100;

  if (mds->get_nodeid() == 0)
    return true;

  // 在途量仍达到上限的三分之二时先等现有任务完成。
  if (shutdown_exporting_strays.size() * 3 >= MAX_EXPORTING * 2)
    return false;

  dout(10) << "shutdown_export_strays " << shutdown_export_next.first
	   << " '" << shutdown_export_next.second << "'" << dendl;

  bool mds0_active = mds->mdsmap->is_active(mds_rank_t(0));
  bool all_exported = false;

again:
  auto next = shutdown_export_next;

  for (int i = 0; i < NUM_STRAY; ++i) {
    CInode *strayi = strays[i];
    if (!strayi ||
	!strayi->state_test(CInode::STATE_STRAYPINNED))
      continue;
    if (strayi->ino() < next.first.ino)
      continue;

    deque<CDir*> dfls;
    strayi->get_dirfrags(dfls);

    while (!dfls.empty()) {
      CDir *dir = dfls.front();
      dfls.pop_front();

      if (dir->dirfrag() < next.first)
	continue;
      if (next.first < dir->dirfrag()) {
	next.first = dir->dirfrag();
	next.second.clear();
      }

      // 分片未读全时不能据此判空，先补读再继续。
      if (!dir->is_complete()) {
	MDSContext *fin = nullptr;
	if (shutdown_exporting_strays.empty()) {
	  fin = new MDSInternalContextWrapper(mds,
		  new LambdaContext([this](int r) {
		    shutdown_export_strays();
		  })
		);
	}
	dir->fetch(fin);
	goto done;
      }

      CDir::dentry_key_map::iterator it;
      if (next.second.empty()) {
	it = dir->begin();
      } else {
	auto hash = ceph_frag_value(strayi->hash_dentry_name(next.second));
	it = dir->lower_bound(dentry_key_t(0, next.second, hash));
      }

      for (; it != dir->end(); ++it) {
	CDentry *dn = it->second;
	CDentry::linkage_t *dnl = dn->get_projected_linkage();
	if (dnl->is_null())
	  continue;

	if (!mds0_active && !dn->state_test(CDentry::STATE_PURGING)) {
	  next.second = it->first.name;
	  goto done;
	}

	auto ret = shutdown_exporting_strays.insert(dnl->get_inode()->ino());
	if (!ret.second) {
	  dout(10) << "already exporting/purging " << *dn << dendl;
	  continue;
	}

	// Don't try to migrate anything that is actually
	// being purged right now
	if (!dn->state_test(CDentry::STATE_PURGING))
	  stray_manager.migrate_stray(dn, mds_rank_t(0));  // send to root!

	// 达到并发上限时保存下一个待查位置。
	if (shutdown_exporting_strays.size() >= MAX_EXPORTING) {
	  ++it;
	  if (it != dir->end()) {
	    next.second = it->first.name;
	  } else {
	    if (dfls.empty())
	      next.first.ino.val++;
	    else
	      next.first = dfls.front()->dirfrag();
	    next.second.clear();
	  }
	  goto done;
	}
      }
    }
  }

  if (shutdown_exporting_strays.empty()) {
    dirfrag_t first_df(MDS_INO_STRAY(mds->get_nodeid(), 0), 0);
    // 从中间恢复的扫描结束后再从头复查，避免遗漏更早位置的新增项。
    if (first_df < shutdown_export_next.first ||
	!shutdown_export_next.second.empty()) {
      shutdown_export_next.first = first_df;
      shutdown_export_next.second.clear();
      goto again;
    }
    all_exported = true;
  }

done:
  shutdown_export_next = next;
  return all_exported;
}

// ========= messaging ==============

// 将缓存协议消息分派给恢复、发现、过期或分片等各自的状态处理函数。
void MDCache::dispatch(const cref_t<Message> &m)
{
  switch (m->get_type()) {

    // RESOLVE
  case MSG_MDS_RESOLVE:
    handle_resolve(ref_cast<MMDSResolve>(m));
    break;
  case MSG_MDS_RESOLVEACK:
    handle_resolve_ack(ref_cast<MMDSResolveAck>(m));
    break;

    // REJOIN
  case MSG_MDS_CACHEREJOIN:
    handle_cache_rejoin(ref_cast<MMDSCacheRejoin>(m));
    break;

  case MSG_MDS_DISCOVER:
    handle_discover(ref_cast<MDiscover>(m));
    break;
  case MSG_MDS_DISCOVERREPLY:
    handle_discover_reply(ref_cast<MDiscoverReply>(m));
    break;

  case MSG_MDS_DIRUPDATE:
    handle_dir_update(ref_cast<MDirUpdate>(m));
    break;

  case MSG_MDS_CACHEEXPIRE:
    handle_cache_expire(ref_cast<MCacheExpire>(m));
    break;

  case MSG_MDS_DENTRYLINK:
    handle_dentry_link(ref_cast<MDentryLink>(m));
    break;
  case MSG_MDS_DENTRYUNLINK:
    handle_dentry_unlink(ref_cast<MDentryUnlink>(m));
    break;

  case MSG_MDS_FRAGMENTNOTIFY:
    handle_fragment_notify(ref_cast<MMDSFragmentNotify>(m));
    break;
  case MSG_MDS_FRAGMENTNOTIFYACK:
    handle_fragment_notify_ack(ref_cast<MMDSFragmentNotifyAck>(m));
    break;

  case MSG_MDS_FINDINO:
    handle_find_ino(ref_cast<MMDSFindIno>(m));
    break;
  case MSG_MDS_FINDINOREPLY:
    handle_find_ino_reply(ref_cast<MMDSFindInoReply>(m));
    break;

  case MSG_MDS_OPENINO:
    handle_open_ino(ref_cast<MMDSOpenIno>(m));
    break;
  case MSG_MDS_OPENINOREPLY:
    handle_open_ino_reply(ref_cast<MMDSOpenInoReply>(m));
    break;

  case MSG_MDS_SNAPUPDATE:
    handle_snap_update(ref_cast<MMDSSnapUpdate>(m));
    break;

  default:
    derr << "cache unknown message " << m->get_type() << dendl;
    ceph_abort_msg("cache unknown message");
  }
}

/**
 * In 246f647566095c173e5e0e54661696cea230f96e, an updated rule for locking order
 * was established (differing from past strategies):
 *
 *  [The helper function is for requests that operate on two paths. It
 *  ensures that the two paths get locks in proper order.] The rule is:
 *
 *   1. Lock directory inodes or dentries according to which trees they
 *      are under. Lock objects under fs root before objects under mdsdir.
 *   2. Lock directory inodes or dentries according to their depth, in
 *      ascending order.
 *   3. Lock directory inodes or dentries according to inode numbers or
 *      dentries' parent inode numbers, in ascending order.
 *   4. Lock dentries in the same directory in order of their keys.
 *   5. Lock non-directory inodes according to inode numbers, in ascending
 *      order.
 */

// 逐段解析路径，零表示满足所需目标，一表示等待，二表示已经走转发分支，负值交给调用者处理。
int MDCache::path_traverse(const MDRequestRef& mdr, MDSContextFactory& cf,
                           const filepath& path, int flags,
                           vector<CDentry*> *pdnvec, CInode **pin, CDir **pdir)
{
  // 发现模式把缺失路径取回本地，普通请求则可交给权威端。
  bool discover = (flags & MDS_TRAVERSE_DISCOVER);
  bool forward = !discover;
  // 区分调用方已锁定路径与本轮需要逐段取得读锁两种条件。
  bool path_locked = (flags & MDS_TRAVERSE_PATH_LOCKED);
  // WANT_DENTRY 允许返回空的末项，即使同时指定 WANT_INODE 也由上层判断能否创建。
  bool want_dentry = (flags & MDS_TRAVERSE_WANT_DENTRY);
  bool want_inode = (flags & MDS_TRAVERSE_WANT_INODE);
  bool want_auth = (flags & MDS_TRAVERSE_WANT_AUTH);
  // 双路径操作分别记录两条路径的快照锁进度。
  bool rdlock_snap = (flags & (MDS_TRAVERSE_RDLOCK_SNAP | MDS_TRAVERSE_RDLOCK_SNAP2));
  bool rdlock_path = (flags & MDS_TRAVERSE_RDLOCK_PATH);
  bool xlock_dentry = (flags & MDS_TRAVERSE_XLOCK_DENTRY);
  bool rdlock_authlock = (flags & MDS_TRAVERSE_RDLOCK_AUTHLOCK);
  bool forimport = (flags & MDS_TRAVERSE_IMPORT);

  // 转发要移交原请求，没有请求上下文时只能采用发现模式。
  if (forward)
    ceph_assert(mdr);  // forward requires a request

  // 每次重入从当前视图开始，遇到快照目录再切换快照号。
  snapid_t snapid = CEPH_NOSNAP;
  if (mdr)
    mdr->snapid = snapid;

  client_t client = mdr ? mdr->get_client() : -1;

  if (mds->logger) mds->logger->inc(l_mds_traverse);

  dout(7) << "traverse: opening base ino " << path.get_ino() << " snap " << snapid
          << " path depth " << path.depth() << dendl;
  // 路径携带起始 inode 号，不能一律从文件系统根开始。
  CInode *cur = get_inode(path.get_ino());
  if (!cur) {
    if (MDS_INO_IS_MDSDIR(path.get_ino())) {
      // 外部私有目录有确定的所属端，发现基础对象后重试原路径。
      open_foreign_mdsdir(path.get_ino(), cf.build());
      return 1;
    }
    if (MDS_INO_IS_STRAY(path.get_ino())) {
      mds_rank_t rank = MDS_INO_STRAY_OWNER(path.get_ino());
      unsigned idx = MDS_INO_STRAY_INDEX(path.get_ino());
      // 暂存目录用本地同序号名称和远端私有目录号重建发现路径。
      filepath path(strays[idx]->get_parent_dn()->get_name(),
		    MDS_INO_MDSDIR(rank));
      MDRequestRef null_ref;
      return path_traverse(null_ref, cf, path, MDS_TRAVERSE_DISCOVER, nullptr);
    }
    // 普通起点缺失时报告陈旧引用，调用方可按编号向其他 rank 查找。
    return -ESTALE;
  }
  // 正在清除的起点即使仍在索引中也不能继续使用。
  if (cur->state_test(CInode::STATE_PURGING))
    return -ESTALE;

  // 允许复用锁时先由锁管理器匹配起点对应的缓存。
  if (flags & MDS_TRAVERSE_CHECK_LOCKCACHE)
    mds->locker->find_and_attach_lock_cache(mdr, cur);

  if (mdr && mdr->lock_cache) {
    // 已有锁缓存时直接取其保护下的布局。
    if (flags & MDS_TRAVERSE_WANT_DIRLAYOUT)
      mdr->dir_layout = mdr->lock_cache->get_dir_layout();
  } else if (rdlock_snap) {
    int n = (flags & MDS_TRAVERSE_RDLOCK_SNAP2) ? 1 : 0;
    // 只为本条路径尚未完成的快照锁阶段发起取锁。
    if ((n == 0 && !(mdr->locking_state & MutationImpl::SNAP_LOCKED)) ||
	(n == 1 && !(mdr->locking_state & MutationImpl::SNAP2_LOCKED))) {
      bool want_layout = (flags & MDS_TRAVERSE_WANT_DIRLAYOUT);
      // 快照和布局读锁未齐时暂停，不能使用可能变化的继承布局。
      if (!mds->locker->try_rdlock_snap_layout(cur, mdr, n, want_layout))
	return 1;
    }
  }

  // start trace
  // 清掉上一次尝试留下的路径结果，避免重试时拼接两次遍历。
  if (pdnvec)
    pdnvec->clear();
  if (pin)
    *pin = cur;
  if (pdir)
    *pdir = nullptr;

  CInode *target_inode = nullptr;
  MutationImpl::LockOpVec lov;
  int r;

  // 只有成功消费分量才推进深度，缺页或锁冲突均由回调重新进入。
  for (unsigned depth = 0; depth < path.depth(); ) {
    dout(12) << "traverse: path seg depth " << depth << " '" << path[depth]
	     << "' snapid " << snapid << dendl;
    
    // 尚有分量却遇到非目录时，失败原因是中间对象类型不符。
    if (!cur->is_dir()) {
      dout(7) << "traverse: " << *cur << " not a dir " << dendl;
      return -ENOTDIR;
    }

    // walk into snapdir?
    // 空分量表示进入快照目录，仅允许出现在有请求上下文的路径开头。
    if (path[depth].length() == 0) {
      dout(10) << "traverse: snapdir" << dendl;
      if (!mdr || depth > 0) // snapdir must be the first component
	return -EINVAL;
      snapid = CEPH_SNAPDIR;
      mdr->snapid = snapid;
      depth++;
      continue;
    }
    // walk thru snapdir?
    if (snapid == CEPH_SNAPDIR) {
      if (!mdr)
	return -EINVAL;
      SnapRealm *realm = cur->find_snaprealm();
      // 在当前目录所属快照域内把快照名转换成后续查找使用的编号。
      snapid = realm->resolve_snapname(path[depth], cur->ino());
      dout(10) << "traverse: snap " << path[depth] << " -> " << snapid << dendl;
      if (!snapid) {
	// 快照名无效时清空路径，避免调用方把上一个目录项当成缺失末项。
	if (pdnvec)
	  pdnvec->clear();   // do not confuse likes of rdlock_path_pin_ref();
	return -ENOENT;
      }
      if (depth == path.depth() - 1)
	target_inode = cur;
      mdr->snapid = snapid;
      depth++;
      continue;
    }

    // open dir
    // 每层按当前名称重新选叶分片，不能沿用上次等待前的切分结果。
    frag_t fg = cur->pick_dirfrag(path[depth]);
    CDir *curdir = cur->get_dirfrag(fg);
    if (pdir) {
      *pdir = curdir;
    }
    if (!curdir) {
      if (cur->is_auth()) {
        // parent dir frozen_dir?
        // 冻结期间不在本地新开分片，挂到解冻等待队列后交回控制权。
        if (cur->is_frozen()) {
          dout(7) << "traverse: " << *cur << " is frozen, waiting" << dendl;
          cur->add_waiter(CDir::WAIT_UNFREEZE, cf.build());
          return 1;
        }
        curdir = cur->get_or_open_dirfrag(this, fg);
      } else {
        // discover?
        // 导入不能穿过已静默的目录，让迁移方稍后重新尝试。
        if (forimport && cur->is_quiesced()) {
          /* block discover for import */
          dout(5) << __func__ << ": blocking discover due to quiesced parent: " << *cur << dendl;
          return -EAGAIN;
        } else {
	  dout(10) << "traverse: need dirfrag " << fg << ", doing discover from " << *cur << dendl;
	  // 本地没有分片且不掌握权威时向远端请求尚未解析的路径后缀。
	  discover_path(cur, snapid, path.postfixpath(depth), cf.build(),
		        path_locked);
	  if (mds->logger) mds->logger->inc(l_mds_traverse_discover);
          return 1;
        }
      }
    }
    ceph_assert(curdir);

    // 已知分片损坏要返回输入输出错误，不能把损坏视作名称不存在。
    if (mds->damage_table.is_dirfrag_damaged(curdir)) {
      dout(4) << "traverse: stopped lookup at dirfrag "
              << *curdir << "/" << path[depth] << " snap=" << snapid << dendl;
      return -EIO;
    }

    if (pdir) {
      *pdir = curdir;
    }

#ifdef MDS_VERIFY_FRAGSTAT
    if (curdir->is_complete())
      curdir->verify_fragstat();
#endif

    // frozen?
    /*
    if (curdir->is_frozen()) {
    // doh!
      // FIXME: traverse is allowed?
      dout(7) << "traverse: " << *curdir << " is frozen, waiting" << dendl;
      curdir->add_waiter(CDir::WAIT_UNFREEZE, _get_waiter(mdr, req, fin));
      if (onfinish) delete onfinish;
      return 1;
    }
    */

    // Defer the auth check until the target inode is determined not to exist
    // if want_inode is true.
    // 只需末项名称的操作由父分片权威端处理，目标 inode 可能属于其他端。
    if (want_auth && want_dentry && !want_inode && depth == path.depth() - 1 &&
        (r = maybe_request_forward_to_auth(mdr, cf, curdir)) != 0)
      return r;

    // Before doing dirfrag->dn lookup, compare with DamageTable's
    // record of which dentries were unreadable
    // 在使用缓存链接前检查该名称和快照组合是否已登记损坏。
    if (mds->damage_table.is_dentry_damaged(curdir, path[depth], snapid)) {
      dout(4) << "traverse: stopped lookup at damaged dentry "
              << *curdir << "/" << path[depth] << " snap=" << snapid << dendl;
      return -EIO;
    }

    // dentry
    // 按名称和当前快照共同定位目录项。
    CDentry *dn = curdir->lookup(path[depth], snapid);
    if (dn) {
      // 已进入清除阶段的目录项不再向路径调用方暴露。
      if (dn->state_test(CDentry::STATE_PURGING))
	return -ENOENT;

      // 使用投影链接判断本次操作应锁定的名称及目标。
      CDentry::linkage_t *dnl = dn->get_projected_linkage();
      // If an auth check was deferred before and the target inode is found
      // not to exist now, do the auth check here if necessary.
      // 末项为空时没有目标 inode 可供路由，改按目录项判断权威。
      if (want_auth && want_dentry && want_inode && depth == path.depth() - 1 &&
	  dnl->is_null() && (r = maybe_request_forward_to_auth(mdr, cf, dn)) != 0)
	return r;

      if (rdlock_path) {
	// 每个分量重新构造取锁集合，请求已持有的锁由锁管理器跟踪。
	lov.clear();
	// do not xlock the tail dentry if target inode exists and caller wants it
	// 仅在末项为空或调用方只操作名称时进入末项独占分支。
	if (xlock_dentry && (dnl->is_null() || !want_inode) &&
	    depth == path.depth() - 1) {
	  ceph_assert(dn->is_auth());
	  // 首层已复用锁缓存时无需重复申请父目录的统计写锁。
	  if (depth > 0 || !mdr->lock_cache) {
	    // 名称增删会改变直接计数和递归统计，需要同时覆盖两类父目录状态。
	    lov.add_wrlock(&cur->filelock);
	    lov.add_wrlock(&cur->nestlock);
	    // 要求校验父目录权限时还要稳定其所有权和模式信息。
	    if (rdlock_authlock)
	      lov.add_rdlock(&cur->authlock);
	  }
	  // 用名称独占锁阻止其他请求同时占用该槽位。
	  lov.add_xlock(&dn->lock);
	} else {
	  // force client to flush async dir operation if necessary
	  // 父文件锁处于缓存状态且本请求未复用对应写锁时，将其纳入取锁集合。
	  if (cur->filelock.is_cached() &&
	      !(mdr->lock_cache &&
		static_cast<const MutationImpl*>(mdr->lock_cache)->is_wrlocked(&cur->filelock))) {
	    lov.add_wrlock(&cur->filelock);
	  }
	  // 普通遍历用目录项读锁稳定向下一层的链接。
	  lov.add_rdlock(&dn->lock);
	}
	// 锁集合尚未取得时立即暂停，不能把此项加入已验证的路径。
	if (!mds->locker->acquire_locks(mdr, lov)) {
	  return 1;
	}
      // 不主动取路径锁时仍需确认可读，调用方已锁路径或自己持有独占锁时例外。
      } else if (!path_locked &&
		 !dn->lock.can_read(client) &&
		 !(dn->lock.is_xlocked() && dn->lock.is_xlocked_by(mdr))) {
	dout(10) << "traverse: non-readable dentry at " << *dn << dendl;
	// 把重试交给名称锁的可读事件，避免在当前调用中循环检查。
	dn->lock.add_waiter(SimpleLock::WAIT_RD, cf.build());
	if (mds->logger)
	  mds->logger->inc(l_mds_traverse_lock);
	// 本地权威锁仍在过渡且被占用时主动刷日志，推动持锁操作完成。
	if (dn->is_auth() && dn->lock.is_unstable_and_locked())
	  mds->mdlog->flush();
	return 1;
      }

      // 先记录经过的目录项，使末项不存在时也能向上层提供名称信息。
      if (pdnvec)
	pdnvec->push_back(dn);

      // can we conclude ENOENT?
      // 空链接只有位于末尾且调用方接受目录项时才能作为成功结果。
      if (dnl->is_null()) {
	dout(10) << "traverse: null+readable dentry at " << *dn << dendl;
	if (depth == path.depth() - 1) {
	  if (want_dentry)
	    break;
	} else {
	  // 中间分量缺失会使剩余路径无效，清空轨迹以免回复错误的末项。
	  if (pdnvec)
	    pdnvec->clear();   // do not confuse likes of rdlock_path_pin_ref();
	}
	return -ENOENT;
      }

      // do we have the inode?
      CInode *in = dnl->get_inode();
      if (!in) {
        ceph_assert(dnl->is_remote());
        // do we have it?
        // 远程链接可只含编号，先尝试复用本地已打开的目标。
        in = get_inode(dnl->get_remote_ino());
        if (in) {
	  dout(7) << "linking in remote in " << *in << dendl;
	  dn->link_remote(dnl, in);
	} else {
          dout(7) << "remote link to " << dnl->get_remote_ino() << ", which we don't have" << dendl;
	  ceph_assert(mdr);  // we shouldn't hit non-primary dentries doing a non-mdr traversal!
          // 已知远程目标损坏时直接失败，避免再次启动反向查找。
          if (mds->damage_table.is_remote_damaged(dnl->get_remote_ino())) {
            dout(4) << "traverse: remote dentry points to damaged ino "
                    << *dn << dendl;
            return -EIO;
          }
          // 异步打开远端目标，仅把已锁路径的末项作为允许独占的目标。
          open_remote_dentry(dn, true, cf.build(),
			     (path_locked && depth == path.depth() - 1));
	  if (mds->logger) mds->logger->inc(l_mds_traverse_remote_ino);
          return 1;
        }
      }

      cur = in;

      // 继续深入前稳定子对象快照视图，只取末项名称时无需锁定其目标。
      if (rdlock_snap && !(want_dentry && !want_inode && depth == path.depth() - 1)) {
	lov.clear();
	lov.add_rdlock(&cur->snaplock);
	if (!mds->locker->acquire_locks(mdr, lov)) {
	  dout(10) << "traverse: failed to rdlock " << cur->snaplock << " " << *cur << dendl;
	  return 1;
	}
      }

      if (depth == path.depth() - 1)
	target_inode = cur;

      // add to trace, continue.
      // 访问成功后更新缓存热度并推进调用方所见的当前对象。
      touch_inode(cur);
      if (pin)
	*pin = cur;
      depth++;
      continue;
    }

    ceph_assert(!dn);

    // MISS.  dentry doesn't exist.
    dout(12) << "traverse: miss on dentry " << path[depth] << " in " << *curdir << dendl;

    // 只有权威分片能凭本地完整性或过滤器断定名称不存在。
    if (curdir->is_auth()) {
      // dentry is mine.
      // 完整目录可直接判缺，布隆过滤器的否定结果只用于当前版本。
      if (curdir->is_complete() ||
	  (snapid == CEPH_NOSNAP &&
	   curdir->has_bloom() &&
	   !curdir->is_in_bloom(path[depth]))) {
        // file not found
	if (pdnvec) {
	  // instantiate a null dn?
	  // 中途缺名或历史快照缺名时都不创建当前版本的空目录项。
	  if (depth < path.depth() - 1) {
	    dout(20) << " didn't traverse full path; not returning pdnvec" << dendl;
	  } else if (snapid < CEPH_MAXSNAP) {
	    dout(20) << " not adding null for snapid " << snapid << dendl;
	  } else if (curdir->is_frozen()) {
	    dout(7) << "traverse: " << *curdir << " is frozen, waiting" << dendl;
	    // 分片冻结期间不能插入空项，等待解冻后重新查名。
	    curdir->add_waiter(CDir::WAIT_UNFREEZE, cf.build());
	    return 1;
	  } else {
	    // create a null dentry
	    // 为末项建立可锁定的负目录项，此时仍没有实际文件。
	    dn = curdir->add_null_dentry(path[depth]);
	    dout(20) << " added null " << *dn << dendl;

	    if (rdlock_path) {
	      lov.clear();
	      // 创建类请求需锁住新槽位及父目录统计，避免两个创建者同时成功。
	      if (xlock_dentry) {
		if (depth > 0 || !mdr->lock_cache) {
		  lov.add_wrlock(&cur->filelock);
		  lov.add_wrlock(&cur->nestlock);
		  if (rdlock_authlock)
		    lov.add_rdlock(&cur->authlock);
		}
		lov.add_xlock(&dn->lock);
	      } else {
		// force client to flush async dir operation if necessary
		if (cur->filelock.is_cached() &&
		    !(mdr->lock_cache &&
		      static_cast<const MutationImpl*>(mdr->lock_cache)->is_wrlocked(&cur->filelock))) {
		  lov.add_wrlock(&cur->filelock);
		}
		// 普通查询只需稳定负查找结果，供上层构造缺失应答。
		lov.add_rdlock(&dn->lock);
	      }
	      // 新建空项也要等锁集合就绪后才能返回给调用者。
	      if (!mds->locker->acquire_locks(mdr, lov)) {
		return 1;
	      }
	    }
	  }
	  if (dn) {
	    pdnvec->push_back(dn);
	    // 请求目录项时把空槽交给上层检查，否则保留末项轨迹并返回 ENOENT。
	    if (want_dentry)
	      break;
	  } else {
	    pdnvec->clear();   // do not confuse likes of rdlock_path_pin_ref();
	  }
	}
        return -ENOENT;
      } else {

        // Check DamageTable for missing fragments before trying to fetch
        // this
        if (mds->damage_table.is_dirfrag_damaged(curdir)) {
          dout(4) << "traverse: damaged dirfrag " << *curdir
                  << ", blocking fetch" << dendl;
          return -EIO;
        }

	// directory isn't complete; reload
        dout(7) << "traverse: incomplete dir contents for " << *cur << ", fetching" << dendl;
        touch_inode(cur);
        // 分片不完整且无法排除该名称时按名称和快照补读，回调再验证路径。
        curdir->fetch(path[depth], snapid, cf.build());
	if (mds->logger) mds->logger->inc(l_mds_traverse_dir_fetch);
        return 1;
      }
    } else {
      // dirfrag/dentry is not mine.

      // 转发次数已经超过当前深度时改走本地发现，避免请求在多个端之间往返。
      if (forward &&
	  mdr && mdr->client_request &&
	  (int)depth < mdr->client_request->get_num_fwd()){
	dout(7) << "traverse: snap " << snapid << " and depth " << depth
		<< " < fwd " << mdr->client_request->get_num_fwd()
		<< ", discovering instead of forwarding" << dendl;
	discover = true;
      }

      if (discover) {
        // 即使因反复转发切换到发现模式，也不能为导入穿过静默范围。
        if (forimport && cur->is_quiesced()) {
          /* block discover for import */
          dout(5) << __func__ << ": blocking discover due to quiesced parent: " << *cur << dendl;
          return -EAGAIN;
        } else {
	  dout(7) << "traverse: discover from " << path[depth] << " from " << *curdir << dendl;
	  // 从已知分片开始向权威端发现剩余路径，原调用暂停。
	  discover_path(curdir, snapid, path.postfixpath(depth), cf.build(),
		        path_locked);
	  if (mds->logger) mds->logger->inc(l_mds_traverse_discover);
          return 1;
        }
      }
      if (forward) {
        // forward
        dout(7) << "traverse: not auth for " << path << " in " << *curdir << dendl;

	// 转发前再次确认归属，双重权威期间只登记等待。
	r = maybe_request_forward_to_auth(mdr, cf, curdir);
	ceph_assert(r != 0);

	if (r == 2 && mds->logger)
	  mds->logger->inc(l_mds_traverse_forward);

	return r;
      }
    }

    ceph_abort();  // i shouldn't get here
  }

  // 零分量路径只能返回起始 inode，没有可供操作的末项名称。
  if (path.depth() == 0) {
    dout(7) << "no tail dentry, base " << *cur << dendl;
    if (want_dentry && !want_inode) {
      return -ENOENT;
    }
    target_inode = cur;
  }

  if (target_inode) {
    dout(7) << "found target " << *target_inode << dendl;
    // 对需要目标权威的请求，最后按实际 inode 再判断一次归属。
    if (want_auth && !(want_dentry && !want_inode) &&
	(r = maybe_request_forward_to_auth(mdr, cf, target_inode)) != 0)
      return r;
  }

  // success.
  if (mds->logger) mds->logger->inc(l_mds_traverse_hit);
  dout(10) << "path_traverse finish on snapid " << snapid << dendl;
  if (mdr)
    ceph_assert(mdr->snapid == snapid);

  // 完整遍历成功后才标记相应路径的快照锁和路径锁进度。
  if (flags & MDS_TRAVERSE_RDLOCK_SNAP)
    mdr->locking_state |= MutationImpl::SNAP_LOCKED;
  else if (flags & MDS_TRAVERSE_RDLOCK_SNAP2)
    mdr->locking_state |= MutationImpl::SNAP2_LOCKED;

  if (rdlock_path)
    mdr->locking_state |= MutationImpl::PATH_LOCKED;

  return 0;
}

// 将归属判断分成等待唯一权威、移交请求和继续本地处理三种结果。
int MDCache::maybe_request_forward_to_auth(const MDRequestRef& mdr, MDSContextFactory& cf,
					   MDSCacheObject *p)
{
  if (p->is_ambiguous_auth()) {
    dout(7) << "waiting for single auth on " << *p << dendl;
    // 迁移窗口中两个权威候选尚未收敛，不能随意选一个转发。
    p->add_waiter(CInode::WAIT_SINGLEAUTH, cf.build());
    return 1;
  }
  if (!p->is_auth()) {
    dout(7) << "fw to auth for " << *p << dendl;
    // 转发分支负责清理本地请求，调用方收到二后应立即退出。
    request_forward(mdr, p->authority().first);
    return 2;
  }
  return 0;
}

// 只沿本地现有链接同步查找，返回空不能证明后端不存在该路径。
CInode *MDCache::cache_traverse(const filepath& fp)
{
  dout(10) << "cache_traverse " << fp << dendl;

  CInode *in;
  unsigned depth = 0;
  char mdsdir_name[16];
  sprintf(mdsdir_name, "~mds%d", mds->get_nodeid());

  if (fp.get_ino()) {
    in = get_inode(fp.get_ino());
  // 无显式起点时识别本 rank 私有目录别名，否则从根开始。
  } else if (fp.depth() > 0 && (fp[0] == "~mdsdir" || fp[0] == mdsdir_name)) {
    in = myin;
    depth = 1;
  } else {
    in = root;
  }
  if (!in)
    return NULL;

  for (; depth < fp.depth(); depth++) {
    std::string_view dname = fp[depth];
    frag_t fg = in->pick_dirfrag(dname);
    dout(20) << " " << depth << " " << dname << " frag " << fg << " from " << *in << dendl;
    CDir *curdir = in->get_dirfrag(fg);
    if (!curdir)
      return NULL;
    CDentry *dn = curdir->lookup(dname, CEPH_NOSNAP);
    if (!dn)
      return NULL;
    in = dn->get_linkage()->get_inode();
    if (!in)
      return NULL;
  }
  dout(10) << " got " << *in << dendl;
  return in;
}


/**
 * open_remote_dir -- open up a remote dirfrag
 *
 * @param diri base inode
 * @param approxfg approximate fragment.
 * @param fin completion callback
 */
// 缺失的非权威目录分片需通过发现协议打开，完成结果交给调用者。
void MDCache::open_remote_dirfrag(CInode *diri, frag_t approxfg, MDSContext *fin) 
{
  dout(10) << "open_remote_dir on " << *diri << dendl;
  ceph_assert(diri->is_dir());
  ceph_assert(!diri->is_auth());
  ceph_assert(diri->get_dirfrag(approxfg) == 0);

  discover_dir_frag(diri, approxfg, fin);
}


/** 
 * get_dentry_inode - get or open inode
 *
 * @param dn the dentry
 * @param mdr current request
 *
 * will return inode for primary, or link up/open up remote link's inode as necessary.
 * If it's not available right now, puts mdr on wait list and returns null.
 */
// 按调用方选择的链接视图解析目标，远程目标未缓存时安排请求重试。
CInode *MDCache::get_dentry_inode(CDentry *dn, const MDRequestRef& mdr, bool projected)
{
  CDentry::linkage_t *dnl;
  if (projected)
    dnl = dn->get_projected_linkage();
  else
    dnl = dn->get_linkage();

  ceph_assert(!dnl->is_null());
  
  // 主链接已经持有目标，远程链接则需按编号查找并补接指针。
  if (dnl->is_primary())
    return dnl->inode;

  ceph_assert(dnl->is_remote());
  CInode *in = get_inode(dnl->get_remote_ino());
  if (in) {
    dout(7) << "get_dentry_inode linking in remote in " << *in << dendl;
    dn->link_remote(dnl, in);
    return in;
  } else {
    dout(10) << "get_dentry_inode on remote dn, opening inode for " << *dn << dendl;
    // 返回空表示等待远程结果，调用方不能立即将其解释为文件缺失。
    open_remote_dentry(dn, projected, new C_MDS_RetryRequest(this, mdr));
    return 0;
  }
}

// 远程查找跨越异步等待，固定目录项并保留发起时的目标编号。
struct C_MDC_OpenRemoteDentry : public MDCacheContext {
  // 等待期间通过指针引用阻止目录项被淘汰。
  CDentry *dn;
  // 完成时用旧编号检查名称是否已被改指。
  inodeno_t ino;
  // 将检查后的结果转交原路径等待者。
  MDSContext *onfinish;
  // 保留发起时对独占末项的访问要求。
  bool want_xlocked;
  C_MDC_OpenRemoteDentry(MDCache *m, CDentry *d, inodeno_t i, MDSContext *f, bool wx) :
    MDCacheContext(m), dn(d), ino(i), onfinish(f), want_xlocked(wx) {
    dn->get(MDSCacheObject::PIN_PTRWAITER);
  }
  void finish(int r) override {
    mdcache->_open_remote_dentry_finish(dn, ino, onfinish, want_xlocked, r);
    // 完成处理可能再次访问目录项，必须在其返回后释放引用。
    dn->put(MDSCacheObject::PIN_PTRWAITER);
  }
};

// 由链接中的目标类型选择反向路径查找池，并要求取得本地副本。
void MDCache::open_remote_dentry(CDentry *dn, bool projected, MDSContext *fin, bool want_xlocked)
{
  dout(10) << "open_remote_dentry " << *dn << dendl;
  CDentry::linkage_t *dnl = projected ? dn->get_projected_linkage() : dn->get_linkage();
  inodeno_t ino = dnl->get_remote_ino();
  // 目录从元数据池查起，其余类型用负值让打开流程选择默认池。
  int64_t pool = dnl->get_remote_d_type() == DT_DIR ? mds->get_metadata_pool() : -1;
  open_ino(ino, pool,
      new C_MDC_OpenRemoteDentry(this, dn, ino, fin, want_xlocked), true, want_xlocked); // backtrace
}

// 失败时重新核对投影链接，防止旧查找结果污染新目标。
void MDCache::_open_remote_dentry_finish(CDentry *dn, inodeno_t ino, MDSContext *fin,
					 bool want_xlocked, int r)
{
  if (r < 0) {
    CDentry::linkage_t *dnl = dn->get_projected_linkage();
    // 仅同一远程编号仍挂在这个名称下时才登记损坏。
    if (dnl->is_remote() && dnl->get_remote_ino() == ino) {
      dout(0) << "open_remote_dentry_finish bad remote dentry " << *dn << dendl;
      dn->state_set(CDentry::STATE_BADREMOTEINO);

      std::string path;
      CDir *dir = dn->get_dir();
      if (dir) {
	dir->get_inode()->make_path_string(path);
	path += "/";
        path += dn->get_name();
      }

      bool fatal = mds->damage_table.notify_remote_damaged(ino, path);
      if (fatal) {
	mds->damaged();
	ceph_abort();  // unreachable, damaged() respawns us
      }
    } else {
      // 原链接已改变时撤销旧错误，让等待者按新链接重试。
      r = 0;
    }
  }
  // 打开流程返回的非负权威编号在此统一转换为成功状态。
  fin->complete(r < 0 ? r : 0);
}


// 沿主父链递归到基础对象，再按从根到目标的顺序追加目录项。
void MDCache::make_trace(vector<CDentry*>& trace, CInode *in)
{
  // empty trace if we're a base inode
  if (in->is_base())
    return;

  CInode *parent = in->get_parent_inode();
  ceph_assert(parent);
  make_trace(trace, parent);

  CDentry *dn = in->get_parent_dn();
  dout(15) << "make_trace adding " << *dn << dendl;
  trace.push_back(dn);
}


// -------------------------------------------------------------------------------
// Open inode by inode number

// 反向路径读取回调同时持有结果缓冲和用于找回在途状态的编号。
class C_IO_MDC_OpenInoBacktraceFetched : public MDCacheIOContext {
  // 以原查找编号定位共享的打开状态，不能依赖读取期间的缓存指针。
  inodeno_t ino;
  public:
  // 读取结果随回调保存，直到完成方法把缓冲交给解码流程。
  bufferlist bl;
  C_IO_MDC_OpenInoBacktraceFetched(MDCache *c, inodeno_t i) :
    MDCacheIOContext(c), ino(i) {}
  void finish(int r) override {
    mdcache->_open_ino_backtrace_fetched(ino, bl, r);
  }
  void print(ostream& out) const override {
    out << "openino_backtrace_fetch" << ino << ")";
  }
};

// 目录补读完成后按来源继续本地打开或重新处理对端查询。
struct C_MDC_OpenInoTraverseDir : public MDCacheContext {
  // 记录最终要找的对象，即使当前补读的是更高层目录。
  inodeno_t ino;
  // 非空时保留对端查询消息，读取后沿原连接回复。
  cref_t<MMDSOpenIno> msg;
  // 标识补读位置是否为目标的直接父目录，决定错误能否原样传递。
  bool parent;
  public:
  C_MDC_OpenInoTraverseDir(MDCache *c, inodeno_t i, const cref_t<MMDSOpenIno> &m,  bool p) :
    MDCacheContext(c), ino(i), msg(m), parent(p) {}
  void finish(int r) override {
    // 较远祖先出错不等于直接父目录查找失败，转换为可重试结果。
    if (r < 0 && !parent)
      r = -EAGAIN;
    // 对端查询没有本地打开记录，须回到消息处理入口。
    if (msg) {
      mdcache->handle_open_ino(msg, r);
      return;
    }
    auto& info = mdcache->opening_inodes.at(ino);
    mdcache->_open_ino_traverse_dir(ino, info, r);
  }
};

// 父目录打开后用子对象编号找回最初的查找任务。
struct C_MDC_OpenInoParentOpened : public MDCacheContext {
  // 保存被父目录查找阻塞的子对象编号。
  inodeno_t ino;
  public:
  C_MDC_OpenInoParentOpened(MDCache *c, inodeno_t i) : MDCacheContext(c), ino(i) {}
  void finish(int r) override {
    mdcache->_open_ino_parent_opened(ino, r);
  }
};

// 解码持久化反向路径，必要时换池重读，再从已知祖先寻找目标。
void MDCache::_open_ino_backtrace_fetched(inodeno_t ino, bufferlist& bl, int err)
{
  dout(10) << "_open_ino_backtrace_fetched ino " << ino << " errno " << err << dendl;

  open_ino_info_t& info = opening_inodes.at(ino);

  CInode *in = get_inode(ino);
  // 等待读取期间其他路径可能已打开目标，优先使用现有缓存。
  if (in) {
    dout(10) << " found cached " << *in << dendl;
    open_ino_finish(ino, info, in->authority().first);
    return;
  }

  inode_backtrace_t backtrace;
  if (err == 0) {
    try {
      decode(backtrace, bl);
    // 编码损坏时以输入输出错误结束所有合并的等待请求。
    } catch (const buffer::error &decode_exc) {
      derr << "corrupt backtrace on ino x0" << ino
           << ": " << decode_exc.what() << dendl;
      open_ino_finish(ino, info, -EIO);
      return;
    }
    // 反向路径指向另一有效池时跟随该位置重新读取。
    if (backtrace.pool != info.pool && backtrace.pool != -1) {
      dout(10) << " old object in pool " << info.pool
	       << ", retrying pool " << backtrace.pool << dendl;
      info.pool = backtrace.pool;
      C_IO_MDC_OpenInoBacktraceFetched *fin =
	new C_IO_MDC_OpenInoBacktraceFetched(this, ino);
      fetch_backtrace(ino, info.pool, fin->bl,
		      new C_OnFinisher(fin, mds->finisher));
      return;
    }
  // 仅在对象不存在时回退到元数据池，其他读取错误不触发换池。
  } else if (err == -ENOENT) {
    int64_t meta_pool = mds->get_metadata_pool();
    if (info.pool != meta_pool) {
      dout(10) << " no object in pool " << info.pool
	       << ", retrying pool " << meta_pool << dendl;
      info.pool = meta_pool;
      C_IO_MDC_OpenInoBacktraceFetched *fin =
	new C_IO_MDC_OpenInoBacktraceFetched(this, ino);
      fetch_backtrace(ino, info.pool, fin->bl,
		      new C_OnFinisher(fin, mds->finisher));
      return;
    }
    // 元数据池也没有对象时按空祖先链处理，若无先前错误，最终返回 ESTALE。
    err = 0; // backtrace.ancestors.empty() is checked below
  }

  if (err == 0) {
    // 缺少祖先无法从路径定位，重复读到相同直接父项也无法取得进展。
    if (backtrace.ancestors.empty()) {
      dout(10) << " got empty backtrace " << dendl;
      err = -ESTALE;
    } else if (!info.ancestors.empty()) {
      if (info.ancestors[0] == backtrace.ancestors[0]) {
	dout(10) << " got same parents " << info.ancestors[0] << " 2 times" << dendl;
	err = -EINVAL;
      } else {
	info.last_err = 0;
      }
    }
  }
  if (err) {
    dout(0) << " failed to open ino " << ino << " err " << err << "/" << info.last_err << dendl;
    // 已记录更具体的失败原因时优先交给等待者。
    if (info.last_err)
      err = info.last_err;
    open_ino_finish(ino, info, err);
    return;
  }

  dout(10) << " got backtrace " << backtrace << dendl;
  // 校验通过才替换原祖先链，随后尝试从缓存中的已有目录下探。
  info.ancestors = backtrace.ancestors;

  _open_ino_traverse_dir(ino, info, 0);
}

// 根据父目录打开结果决定本地继续下探还是重新询问提示的权威端。
void MDCache::_open_ino_parent_opened(inodeno_t ino, int ret)
{
  dout(10) << "_open_ino_parent_opened ino " << ino << " ret " << ret << dendl;

  open_ino_info_t& info = opening_inodes.at(ino);

  CInode *in = get_inode(ino);
  if (in) {
    dout(10) << " found cached " << *in << dendl;
    open_ino_finish(ino, info, in->authority().first);
    return;
  }

  if (ret == mds->get_nodeid()) {
    _open_ino_traverse_dir(ino, info, 0);
  } else {
    if (ret >= 0) {
      mds_rank_t checked_rank = mds_rank_t(ret);
      info.check_peers = true;
      info.auth_hint = checked_rank;
      // 重新允许查询刚确定的权威端，先前的否定结果可能已经过时。
      info.checked.erase(checked_rank);
    }
    do_open_ino(ino, info, ret);
  }
}

// 从等待点恢复时先检查目标是否已出现，再决定是否继续路径遍历。
void MDCache::_open_ino_traverse_dir(inodeno_t ino, open_ino_info_t& info, int ret)
{
  dout(10) << __func__ << ": ino " << ino << " ret " << ret << dendl;

  CInode *in = get_inode(ino);
  if (in) {
    dout(10) << " found cached " << *in << dendl;
    open_ino_finish(ino, info, in->authority().first);
    return;
  }

  if (ret) {
    do_open_ino(ino, info, ret);
    return;
  }

  mds_rank_t hint = info.auth_hint;
  ret = open_ino_traverse_dir(ino, NULL, info.ancestors,
			      info.discover, info.want_xlocked, &hint);
  // 正值表示下一次继续执行已由异步回调接管。
  if (ret > 0)
    return;
  if (hint != mds->get_nodeid())
    info.auth_hint = hint;
  do_open_ino(ino, info, ret);
}

// 将目录读取与对应重试绑定，批量模式下按分片收集非空名称。
void MDCache::_open_ino_fetch_dir(inodeno_t ino, const cref_t<MMDSOpenIno> &m, bool parent,
				  CDir *dir, std::string_view dname)
{
  if (dir->state_test(CDir::STATE_REJOINUNDEF))
    ceph_assert(dir->get_inode()->dirfragtree.is_leaf(dir->get_frag()));

  auto fin = new C_MDC_OpenInoTraverseDir(this, ino, m, parent);
  if (open_ino_batch && !dname.empty()) {
    auto& p = open_ino_batched_fetch[dir];
    p.first.emplace_back(dname);
    // 名称和完成回调按分片一起积累，提交后仍要恢复每个独立查找。
    p.second.emplace_back(fin);
    return;
  }

  dir->fetch(dname, CEPH_NOSNAP, fin);
  if (mds->logger)
    mds->logger->inc(l_mds_openino_dir_fetch);
}

// 从直接父项向上寻找可用祖先，尽量只补读缺失的一级。
int MDCache::open_ino_traverse_dir(inodeno_t ino, const cref_t<MMDSOpenIno> &m,
				   const vector<inode_backpointer_t>& ancestors,
				   bool discover, bool want_xlocked, mds_rank_t *hint)
{
  dout(10) << "open_ino_traverse_dir ino " << ino << " " << ancestors << dendl;
  int err = 0;
  for (unsigned i = 0; i < ancestors.size(); i++) {
    const auto& ancestor = ancestors.at(i);
    CInode *diri = get_inode(ancestor.dirino);

    if (!diri) {
      if (discover && MDS_INO_IS_MDSDIR(ancestor.dirino)) {
	open_foreign_mdsdir(ancestor.dirino, new C_MDC_OpenInoTraverseDir(this, ino, m, i == 0));
	return 1;
      }
      continue;
    }

    // 遇到未定义占位目录时先向上找到可以发起真实读取的分片。
    if (diri->state_test(CInode::STATE_REJOINUNDEF)) {
      CDentry *dn = diri->get_parent_dn();
      CDir *dir = dn->get_dir();
      while (dir->state_test(CDir::STATE_REJOINUNDEF) &&
	     dir->get_inode()->state_test(CInode::STATE_REJOINUNDEF)) {
	dn = dir->get_inode()->get_parent_dn();
	dir = dn->get_dir();
      }
      _open_ino_fetch_dir(ino, m, i == 0, dir, dn->name);
      return 1;
    }

    if (!diri->is_dir()) {
      dout(10) << " " << *diri << " is not dir" << dendl;
      if (i == 0)
	err = -ENOTDIR;
      break;
    }

    const string& name = ancestor.dname;
    frag_t fg = diri->pick_dirfrag(name);
    CDir *dir = diri->get_dirfrag(fg);
    if (!dir) {
      if (diri->is_auth()) {
	// 冻结期间延后创建权威分片，解冻后重新计算路径。
	if (diri->is_frozen()) {
	  dout(10) << " " << *diri << " is frozen, waiting " << dendl;
	  diri->add_waiter(CDir::WAIT_UNFREEZE, new C_MDC_OpenInoTraverseDir(this, ino, m, i == 0));
	  return 1;
	}
	dir = diri->get_or_open_dirfrag(this, fg);
      } else if (discover) {
	open_remote_dirfrag(diri, fg, new C_MDC_OpenInoTraverseDir(this, ino, m, i == 0));
	return 1;
      }
    }
    if (dir) {
      inodeno_t next_ino = i > 0 ? ancestors.at(i-1).dirino : ino;
      CDentry *dn = dir->lookup(name);
      CDentry::linkage_t *dnl = dn ? dn->get_linkage() : NULL;
      if (dir->is_auth()) {
	if (dnl && dnl->is_primary() &&
	    dnl->get_inode()->state_test(CInode::STATE_REJOINUNDEF)) {
	  dout(10) << " fetching undef " << *dnl->get_inode() << dendl;
	  _open_ino_fetch_dir(ino, m, i == 0, dir, name);
	  return 1;
	}

	// 不完整且过滤器不能排除目标时仍需读取持久化目录项。
	if (!dnl && !dir->is_complete() &&
	    (!dir->has_bloom() || dir->is_in_bloom(name))) {
	  dout(10) << " fetching incomplete " << *dir << dendl;
	  _open_ino_fetch_dir(ino, m, i == 0, dir, name);
	  return 1;
	}

	dout(10) << " no ino " << next_ino << " in " << *dir << dendl;
	if (i == 0)
	  err = -ENOENT;
      } else if (discover) {
	if (!dnl) {
	  filepath path(name, 0);
	  discover_path(dir, CEPH_NOSNAP, path, new C_MDC_OpenInoTraverseDir(this, ino, m, i == 0),
			(i == 0 && want_xlocked));
	  return 1;
	}
	// 空链接受写操作保护时先等锁可读，不能据此确认缺失。
	if (dnl->is_null() && !dn->lock.can_read(-1)) {
	  dout(10) << " null " << *dn << " is not readable, waiting" << dendl;
	  dn->lock.add_waiter(SimpleLock::WAIT_RD, new C_MDC_OpenInoTraverseDir(this, ino, m, i == 0));
	  return 1;
	}
	dout(10) << " no ino " << next_ino << " in " << *dir << dendl;
	if (i == 0)
	  err = -ENOENT;
      }
    }
    // 只有直接父分片的权威端才作为目标位置提示。
    if (hint && i == 0)
      *hint = dir ? dir->authority().first : diri->authority().first;
    break;
  }
  return err;
}

// 先摘走全部等待者并删除在途项，回调重入时才能发起同号新查找。
void MDCache::open_ino_finish(inodeno_t ino, open_ino_info_t& info, int ret)
{
  dout(10) << "open_ino_finish ino " << ino << " ret " << ret << dendl;

  MDSContext::vec waiters;
  waiters.swap(info.waiters);
  // 回调可能同步修改打开表，删除后不再使用原记录引用。
  opening_inodes.erase(ino);
  finish_contexts(g_ceph_context, waiters, ret);
}

// 在询问其他端、读取反向路径和递归打开父目录之间推进查找。
void MDCache::do_open_ino(inodeno_t ino, open_ino_info_t& info, int err)
{
  // 除 EAGAIN 外的负值重启对端查询和反向路径读取，EAGAIN 沿现有阶段继续。
  if (err < 0 && err != -EAGAIN) {
    info.checked.clear();
    info.checking = MDS_RANK_NONE;
    info.check_peers = true;
    info.fetch_backtrace = true;
    if (info.discover) {
      info.discover = false;
      info.ancestors.clear();
    }
    // 保留比路径不存在或中间项非目录更具体的错误。
    if (err != -ENOENT && err != -ENOTDIR)
      info.last_err = err;
  }

  if (info.check_peers || info.discover) {
    if (info.discover) {
      // got backtrace from peer, but failed to find inode. re-check peers
      info.discover = false;
      info.ancestors.clear();
      info.checked.clear();
    }
    info.check_peers = false;
    info.checking = MDS_RANK_NONE;
    do_open_ino_peer(ino, info);
  } else if (info.fetch_backtrace) {
    info.check_peers = true;
    info.fetch_backtrace = false;
    // 用本端编号标识正在本地读取，避免同时启动另一轮对端查询。
    info.checking = mds->get_nodeid();
    info.checked.clear();
    C_IO_MDC_OpenInoBacktraceFetched *fin =
      new C_IO_MDC_OpenInoBacktraceFetched(this, ino);
    fetch_backtrace(ino, info.pool, fin->bl,
		    new C_OnFinisher(fin, mds->finisher));
  } else {
    ceph_assert(!info.ancestors.empty());
    info.checking = mds->get_nodeid();
    // 反向路径已知但缺少父目录时递归打开直接父对象。
    open_ino(info.ancestors[0].dirino, mds->get_metadata_pool(),
	     new C_MDC_OpenInoParentOpened(this, ino), info.want_replica);
  }
}

// 有指向其他 rank 的权威提示时只尝试该端，没有这类提示才轮询未查过的成员。
void MDCache::do_open_ino_peer(inodeno_t ino, open_ino_info_t& info)
{
  set<mds_rank_t> all, active;
  mds->mdsmap->get_mds_set(all);
  // 重连中的本端允许询问同处重连阶段的成员，平时要求至少进入客户端重放。
  if (mds->get_state() == MDSMap::STATE_REJOIN)
    mds->mdsmap->get_mds_set_lower_bound(active, MDSMap::STATE_REJOIN);
  else
    mds->mdsmap->get_mds_set_lower_bound(active, MDSMap::STATE_CLIENTREPLAY);

  dout(10) << "do_open_ino_peer " << ino << " active " << active
	   << " all " << all << " checked " << info.checked << dendl;

  mds_rank_t whoami = mds->get_nodeid();
  mds_rank_t peer = MDS_RANK_NONE;
  if (info.auth_hint >= 0 && info.auth_hint != whoami) {
    // 提示端尚未就绪时保留提示，等成员状态变化后由 kick_open_ino_peers 再选。
    if (active.count(info.auth_hint)) {
      peer = info.auth_hint;
      info.auth_hint = MDS_RANK_NONE;
    }
  } else {
    for (auto p = active.begin(); p != active.end(); ++p)
      if (*p != whoami && info.checked.count(*p) == 0) {
	peer = *p;
	break;
      }
  }
  if (peer < 0) {
    all.erase(whoami);
    // 仍有尚未就绪的成员时保留任务，全部查完才能转入下一种查找方式。
    if (all != info.checked) {
      dout(10) << " waiting for more peers to be active" << dendl;
    } else {
      dout(10) << " all MDS peers have been checked " << dendl;
      do_open_ino(ino, info, 0);
    }
  } else {
    // 同一打开任务一次只记录一个正等待答复的对端。
    info.checking = peer;
    vector<inode_backpointer_t> *pa = NULL;
    // got backtrace from peer or backtrace just fetched
    if (info.discover || !info.fetch_backtrace)
      pa = &info.ancestors;
    mds->send_message_mds(make_message<MMDSOpenIno>(info.tid, ino, pa), peer);
    if (mds->logger)
      mds->logger->inc(l_mds_openino_peer_discover);
  }
}

// 权威端返回主父链，副本端返回权威提示，未命中则尝试所附祖先。
void MDCache::handle_open_ino(const cref_t<MMDSOpenIno> &m, int err)
{
  if (mds->get_state() < MDSMap::STATE_REJOIN &&
      mds->get_want_state() != CEPH_MDS_STATE_REJOIN) {
    return;
  }

  dout(10) << "handle_open_ino " << *m << " err " << err << dendl;

  auto from = mds_rank_t(m->get_source().num());
  inodeno_t ino = m->ino;
  ref_t<MMDSOpenInoReply> reply;
  CInode *in = get_inode(ino);
  if (in) {
    dout(10) << " have " << *in << dendl;
    reply = make_message<MMDSOpenInoReply>(m->get_tid(), ino, mds_rank_t(0));
    if (in->is_auth()) {
      touch_inode(in);
      while (1) {
	CDentry *pdn = in->get_parent_dn();
	if (!pdn)
	  break;
	CInode *diri = pdn->get_dir()->get_inode();
	// 从直接父目录开始记录编号、名称和子对象版本，逐层向上补齐。
	reply->ancestors.push_back(inode_backpointer_t(diri->ino(), pdn->get_name(),
						       in->get_version()));
	in = diri;
      }
    } else {
      reply->hint = in->authority().first;
    }
  } else if (err < 0) {
    reply = make_message<MMDSOpenInoReply>(m->get_tid(), ino, MDS_RANK_NONE, err);
  } else {
    mds_rank_t hint = MDS_RANK_NONE;
    int ret = open_ino_traverse_dir(ino, m, m->ancestors, false, false, &hint);
    // 补读已接管查询时暂不发送答复。
    if (ret > 0)
      return;
    reply = make_message<MMDSOpenInoReply>(m->get_tid(), ino, hint, ret);
  }
  mds->send_message_mds(reply, from);
}

// 仅处理当前正在等待的发送者对该 inode 的答复。
void MDCache::handle_open_ino_reply(const cref_t<MMDSOpenInoReply> &m)
{
  dout(10) << "handle_open_ino_reply " << *m << dendl;

  inodeno_t ino = m->ino;
  mds_rank_t from = mds_rank_t(m->get_source().num());
  auto it = opening_inodes.find(ino);
  if (it != opening_inodes.end() && it->second.checking == from) {
    open_ino_info_t& info = it->second;
    info.checking = MDS_RANK_NONE;
    // 将此次答复计入已查集合，避免普通轮询立即重复询问同一端。
    info.checked.insert(from);

    CInode *in = get_inode(ino);
    if (in) {
      dout(10) << " found cached " << *in << dendl;
      open_ino_finish(ino, info, in->authority().first);
    } else if (!m->ancestors.empty()) {
      dout(10) << " found ino " << ino << " on mds." << from << dendl;
      // 只查询归属时可直接返回发送端，要求副本时还要发现整条路径。
      if (!info.want_replica) {
	open_ino_finish(ino, info, from);
	return;
      }

      info.ancestors = m->ancestors;
      info.auth_hint = from;
      info.checking = mds->get_nodeid();
      info.discover = true;
      _open_ino_traverse_dir(ino, info, 0);
    } else if (m->error) {
      dout(10) << " error " << m->error << " from mds." << from << dendl;
      do_open_ino(ino, info, m->error);
    } else {
      if (m->hint >= 0 && m->hint != mds->get_nodeid()) {
	info.auth_hint = m->hint;
	// 新提示可以使先前查过的端重新成为候选。
	info.checked.erase(m->hint);
      }
      do_open_ino_peer(ino, info);
    }
  }
}

// 对端状态变化时重启等它答复或尚无可用目标的任务。
void MDCache::kick_open_ino_peers(mds_rank_t who)
{
  dout(10) << "kick_open_ino_peers mds." << who << dendl;

  for (auto p = opening_inodes.begin();
       p != opening_inodes.end();
       ++p) {
    open_ino_info_t& info = p->second;
    if (info.checking == who) {
      dout(10) << "  kicking ino " << p->first << " who was checking mds." << who << dendl;
      info.checking = MDS_RANK_NONE;
      do_open_ino_peer(p->first, info);
    } else if (info.checking == MDS_RANK_NONE) {
      dout(10) << "  kicking ino " << p->first << " who was waiting" << dendl;
      do_open_ino_peer(p->first, info);
    }
  }
}

// 开启按分片聚合名称读取的阶段。
void MDCache::open_ino_batch_start()
{
  dout(10) << __func__ << dendl;
  open_ino_batch = true;
}

// 停止收集后逐片提交键集合，读取完成再将该片等待者放回队首。
void MDCache::open_ino_batch_submit()
{
  dout(10) << __func__ << dendl;
  open_ino_batch = false;

  for (auto& [dir, p] : open_ino_batched_fetch) {
    CInode *in = dir->inode;
    std::vector<dentry_key_t> keys;
    for (auto& dname : p.first)
      // 查询键同时包含当前版本标识、原名称和目录使用的名称哈希。
      keys.emplace_back(CEPH_NOSNAP, dname, in->hash_dentry_name(dname));
    dir->fetch_keys(keys,
	  new MDSInternalContextWrapper(mds,
	    new LambdaContext([this, waiters = std::move(p.second)](int r) mutable {
	      mds->queue_waiters_front(waiters);
	    })
	  )
	);
    if (mds->logger)
      mds->logger->inc(l_mds_openino_dir_fetch);
  }
  open_ino_batched_fetch.clear();
}

// 相同 inode 的并发打开共享一次定位过程，所有调用者分别登记完成通知。
void MDCache::open_ino(inodeno_t ino, int64_t pool, MDSContext* fin,
		       bool want_replica, bool want_xlocked,
		       vector<inode_backpointer_t> *ancestors_hint,
		       mds_rank_t auth_hint)
{
  dout(10) << "open_ino " << ino << " pool " << pool << " want_replica "
	   << want_replica << dendl;

  auto it = opening_inodes.find(ino);
  if (it != opening_inodes.end()) {
    open_ino_info_t& info = it->second;
    // 后加入者可将仅查权威升级为必须取得副本。
    if (want_replica) {
      info.want_replica = true;
      if (want_xlocked && !info.want_xlocked) {
	if (!info.ancestors.empty()) {
	  CInode *diri = get_inode(info.ancestors[0].dirino);
	  if (diri) {
	    frag_t fg = diri->pick_dirfrag(info.ancestors[0].dname);
	    CDir *dir = diri->get_dirfrag(fg);
	    if (dir && !dir->is_auth()) {
	      filepath path(info.ancestors[0].dname, 0);
	      // 新增独占末项要求时，对已知远端分片补发允许独占的发现请求。
	      discover_path(dir, CEPH_NOSNAP, path, NULL, true);
	    }
	  }
	}
	info.want_xlocked = true;
      }
    }
    // 后加入的等待者不再单独启动新一轮对端请求。
    info.waiters.push_back(fin);
  } else {
    open_ino_info_t& info = opening_inodes[ino];
    info.want_replica = want_replica;
    info.want_xlocked = want_xlocked;
    info.tid = ++open_ino_last_tid;
    // 负池号表示从默认文件数据池开始读取反向路径。
    info.pool = pool >= 0 ? pool : default_file_layout.pool_id;
    info.waiters.push_back(fin);
    if (auth_hint != MDS_RANK_NONE)
      info.auth_hint = auth_hint;
    // 调用方已给出祖先时先消费提示，省去首次反向路径读取。
    if (ancestors_hint) {
      info.ancestors = std::move(*ancestors_hint);
      info.fetch_backtrace = false;
      info.checking = mds->get_nodeid();
      _open_ino_traverse_dir(ino, info, 0);
    } else {
      do_open_ino(ino, info, 0);
    }
  }
}

/* ---------------------------- */

/*
 * search for a given inode on MDS peers.  optionally start with the given node.


 TODO 
  - recover from mds node failure, recovery
  - traverse path

 */
// 起点陈旧时按事务号登记跨 rank 查找，正在清除的目标直接报陈旧。
void MDCache::find_ino_peers(inodeno_t ino, MDSContext *c,
			     mds_rank_t hint, bool path_locked)
{
  dout(5) << "find_ino_peers " << ino << " hint " << hint << dendl;
  CInode *in = get_inode(ino);
  // 清除中的对象不能借助其他 rank 的旧副本恢复到当前路径。
  if (in && in->state_test(CInode::STATE_PURGING)) {
    c->complete(-ESTALE);
    return;
  }
  ceph_assert(!in);
  
  ceph_tid_t tid = ++find_ino_peer_last_tid;
  find_ino_peer_info_t& fip = find_ino_peer[tid];
  fip.ino = ino;
  fip.tid = tid;
  fip.fin = c;
  fip.path_locked = path_locked;
  fip.hint = hint;
  _do_find_ino_peer(fip);
}

// 逐个询问候选端，尚有成员未就绪时保留等待状态。
void MDCache::_do_find_ino_peer(find_ino_peer_info_t& fip)
{
  set<mds_rank_t> all, active;
  mds->mdsmap->get_mds_set(all);
  mds->mdsmap->get_mds_set_lower_bound(active, MDSMap::STATE_CLIENTREPLAY);

  dout(10) << "_do_find_ino_peer " << fip.tid << " " << fip.ino
	   << " active " << active << " all " << all
	   << " checked " << fip.checked
	   << dendl;
    
  mds_rank_t m = MDS_RANK_NONE;
  if (fip.hint >= 0) {
    m = fip.hint;
    fip.hint = MDS_RANK_NONE;
  } else {
    for (auto p = active.begin(); p != active.end(); ++p)
      if (*p != mds->get_nodeid() &&
	  fip.checked.count(*p) == 0) {
	m = *p;
	break;
      }
  }
  if (m == MDS_RANK_NONE) {
    all.erase(mds->get_nodeid());
    if (all != fip.checked) {
      dout(10) << "_do_find_ino_peer waiting for more peers to be active" << dendl;
    } else {
      dout(10) << "_do_find_ino_peer failed on " << fip.ino << dendl;
      // ESTALE 只结束本轮对端查找，Server 仍可对未在清除的目标调用 open_ino。
      fip.fin->complete(-ESTALE);
      find_ino_peer.erase(fip.tid);
    }
  } else {
    fip.checking = m;
    mds->send_message_mds(make_message<MMDSFindIno>(fip.tid, fip.ino), m);
  }
}

// 根据本地缓存构造可供请求端发现目标的路径。
void MDCache::handle_find_ino(const cref_t<MMDSFindIno> &m)
{
  if (mds->get_state() < MDSMap::STATE_REJOIN) {
    return;
  }

  dout(10) << "handle_find_ino " << *m << dendl;
  auto r = make_message<MMDSFindInoReply>(m->tid);
  CInode *in = get_inode(m->ino);
  if (in) {
    in->make_path(r->path);
    dout(10) << " have " << r->path << " " << *in << dendl;

    /*
     * If the the CInode was just created by using openc in current
     * auth MDS, but the client just sends a getattr request to another
     * replica MDS. Then here it will make a path of '#INODE-NUMBER'
     * only because the CInode hasn't been linked yet, and the replica
     * MDS will keep retrying until the auth MDS flushes the mdlog and
     * the C_MDS_openc_finish and link_primary_inode are called at most
     * 5 seconds later.
     */
    // 新建对象可能还在等日志回调建立主链接，主动刷新以缩短对端反复查找的时间。
    if (!in->get_parent_dn() && in->is_auth()) {
      mds->mdlog->flush();
    }
  }
  mds->send_message_mds(r, mds_rank_t(m->get_source().num()));
}


// 用事务号找回查找进度，收到路径后先将其发现到本地。
void MDCache::handle_find_ino_reply(const cref_t<MMDSFindInoReply> &m)
{
  auto p = find_ino_peer.find(m->tid);
  if (p != find_ino_peer.end()) {
    dout(10) << "handle_find_ino_reply " << *m << dendl;
    find_ino_peer_info_t& fip = p->second;

    // success?
    // 重试前检查目标是否已经进入缓存，命中就唤醒原等待者。
    if (get_inode(fip.ino)) {
      dout(10) << "handle_find_ino_reply successfully found " << fip.ino << dendl;
      mds->queue_waiter(fip.fin);
      find_ino_peer.erase(p);
      return;
    }

    mds_rank_t from = mds_rank_t(m->get_source().num());
    if (fip.checking == from)
      fip.checking = MDS_RANK_NONE;
    fip.checked.insert(from);

    if (!m->path.empty()) {
      // we got a path!
      vector<CDentry*> trace;
      CF_MDS_RetryMessageFactory cf(mds, m);
      MDRequestRef null_ref;
      // 此处使用发现模式取回副本，没有可供转发的客户端请求。
      int flags = MDS_TRAVERSE_DISCOVER;
      if (fip.path_locked)
	flags |= MDS_TRAVERSE_PATH_LOCKED;
      // 使用消息重试工厂，异步补齐路径后重新处理这份答复。
      int r = path_traverse(null_ref, cf, m->path, flags, &trace);
      if (r > 0)
	return; 
      dout(0) << "handle_find_ino_reply failed with " << r << " on " << m->path 
	      << ", retrying" << dendl;
      // 路径遍历未挂起时重新询问，只有入口处按原 inode 号命中缓存才算找到目标。
      fip.checked.clear();
      _do_find_ino_peer(fip);
    } else {
      // nope, continue.
      _do_find_ino_peer(fip);
    }      
  } else {
    dout(10) << "handle_find_ino_reply tid " << m->tid << " dne" << dendl;
  }  
}

// 成员状态改变时重新选择查找对象，避免一直等待旧实例。
void MDCache::kick_find_ino_peers(mds_rank_t who)
{
  // find_ino_peers requests we should move on from
  for (auto p = find_ino_peer.begin();
       p != find_ino_peer.end();
       ++p) {
    find_ino_peer_info_t& fip = p->second;
    if (fip.checking == who) {
      dout(10) << "kicking find_ino_peer " << fip.tid << " who was checking mds." << who << dendl;
      fip.checking = MDS_RANK_NONE;
      _do_find_ino_peer(fip);
    } else if (fip.checking == MDS_RANK_NONE) {
      dout(10) << "kicking find_ino_peer " << fip.tid << " who was waiting" << dendl;
      _do_find_ino_peer(fip);
    }
  }
}

/* ---------------------------- */

int MDCache::get_num_client_requests()
{
  int count = 0;
  for (auto p = active_requests.begin();
      p != active_requests.end();
      ++p) {
    MDRequestRef& mdr = p->second;
    if (mdr->reqid.name.is_client() && !mdr->is_peer())
      count++;
  }
  return count;
}

// 以客户端请求号去重，只有首次登记的请求才交给服务端分派。
MDRequestRef MDCache::request_start(const cref_t<MClientRequest>& req)
{
  // did we win a forward race against a peer?
  if (active_requests.count(req->get_reqid())) {
    MDRequestRef& mdr = active_requests[req->get_reqid()];
    ceph_assert(mdr);
    // 同号参与端操作尚未退出时，保存原消息等它结束后重新接收。
    if (mdr->is_peer()) {
      dout(10) << "request_start already had " << *mdr << ", waiting for finish" << dendl;
      mdr->more()->waiting_for_finish.push_back(new C_MDS_RetryMessage(mds, req));
    } else {
      dout(10) << "request_start already processing " << *mdr << ", dropping new msg" << dendl;
    }
    // 两种冲突都不分派新请求，只有与参与端冲突时才保留这条消息。
    return MDRequestRef();
  }

  // register new client request
  MDRequestImpl::Params params;
  params.reqid = req->get_reqid();
  // 转发次数作为本次尝试编号，原消息时间戳随请求保留。
  params.attempt = req->get_num_fwd();
  params.client_req = req;
  params.initiated = req->get_recv_stamp();
  params.throttled = req->get_throttle_stamp();
  params.all_read = req->get_recv_complete_stamp();
  params.dispatched = req->get_dispatch_stamp();

  MDRequestRef mdr =
      mds->op_tracker.create_request<MDRequestImpl,MDRequestImpl::Params*>(&params);
  // 先进入活动表，异步重试和对端消息才能按同一编号找到它。
  active_requests[params.reqid] = mdr;
  mdr->set_op_stamp(req->get_stamp());
  dout(7) << "request_start " << *mdr << dendl;
  return mdr;
}

// 为远端协调者创建本地参与请求，沿用它给出的请求号和尝试编号。
MDRequestRef MDCache::request_start_peer(metareqid_t ri, __u32 attempt, const cref_t<Message> &m)
{
  int by = m->get_source().num();
  MDRequestImpl::Params params;
  params.reqid = ri;
  params.attempt = attempt;
  params.triggering_peer_req = m;
  params.peer_to = by;
  params.initiated = m->get_recv_stamp();
  params.throttled = m->get_throttle_stamp();
  params.all_read = m->get_recv_complete_stamp();
  params.dispatched = m->get_dispatch_stamp();
  MDRequestRef mdr =
      mds->op_tracker.create_request<MDRequestImpl,MDRequestImpl::Params*>(&params);
  ceph_assert(active_requests.count(mdr->reqid) == 0);
  active_requests[mdr->reqid] = mdr;
  dout(7) << "request_start_peer " << *mdr << " by mds." << by << dendl;
  return mdr;
}

// 内部操作使用本 rank 身份和本地事务号，共用活动请求表。
MDRequestRef MDCache::request_start_internal(int op)
{
  utime_t now = ceph_clock_now();
  MDRequestImpl::Params params;
  params.reqid.name = entity_name_t::MDS(mds->get_nodeid());
  params.reqid.tid = mds->issue_tid();
  params.initiated = now;
  params.throttled = now;
  params.all_read = now;
  params.dispatched = now;
  params.internal_op = op;

  // 静默、路径锁和隔离请求可持续持有状态，按持续操作登记。
  switch (op) {
    case CEPH_MDS_OP_QUIESCE_PATH:
    case CEPH_MDS_OP_QUIESCE_INODE:
    case CEPH_MDS_OP_LOCK_PATH:
    case CEPH_MDS_OP_QUARANTINEDIR_AUTH:
    case CEPH_MDS_OP_QUARANTINE_INODE:
    case CEPH_MDS_OP_QUARANTINEDIR_WORK:
      params.continuous = true;
      break;
    default:
      params.continuous = false;
      break;
  }

  MDRequestRef mdr = mds->op_tracker.create_request<MDRequestImpl,MDRequestImpl::Params*>(&params);

  if (active_requests.count(mdr->reqid)) {
    auto& _mdr = active_requests[mdr->reqid];
    dout(0) << __func__ << " existing " << *_mdr << " op " << _mdr->internal_op << dendl;
    dout(0) << __func__ << " new " << *mdr << " op " << op << dendl;
    ceph_abort();
  }
  active_requests[mdr->reqid] = mdr;
  dout(7) << __func__ << " " << *mdr << " op " << op << dendl;
  return mdr;
}

// 调用者必须确认请求仍在活动表中，缺失时不能隐式新建。
MDRequestRef MDCache::request_get(metareqid_t rid)
{
  auto p = active_requests.find(rid);
  ceph_assert(p != active_requests.end());
  dout(7) << "request_get " << rid << " " << *p->second << dendl;
  return p->second;
}

// 参与端尚有提交回调时先移交裁决，后续重入才真正清理请求。
void MDCache::request_finish(const MDRequestRef& mdr)
{
  dout(7) << "request_finish " << *mdr << dendl;
  mdr->mark_event("finishing request");

  // peer finisher?
  if (mdr->has_more() && mdr->more()->peer_commit) {
    Context *fin = mdr->more()->peer_commit;
    // 调用前清空回调槽，防止同步重入重复提交或回滚。
    mdr->more()->peer_commit = 0;
    int ret;
    // 已中止的参与操作走回滚，正常操作标为正在提交。
    if (mdr->aborted) {
      mdr->aborted = false;
      ret = -1;
      mdr->more()->peer_rolling_back = true;
    } else {
      ret = 0;
      mdr->committing = true;
    }
    // 回调负责再次进入结束流程，本层必须保留锁和请求状态。
    fin->complete(ret);   // this must re-call request_finish.
    return; 
  }

  switch(mdr->internal_op) {
    case CEPH_MDS_OP_QUIESCE_PATH:
      logger->inc(l_mdss_ireq_quiesce_path);
      break;
    case CEPH_MDS_OP_QUIESCE_INODE:
      logger->inc(l_mdss_ireq_quiesce_inode);
      break;
    case CEPH_MDS_OP_FRAGMENTDIR:
      logger->inc(l_mdss_ireq_fragmentdir);
      break;
    case CEPH_MDS_OP_EXPORTDIR:
      logger->inc(l_mdss_ireq_exportdir);
      break;
    case CEPH_MDS_OP_ENQUEUE_SCRUB:
      logger->inc(l_mdss_ireq_enqueue_scrub);
      break;
    case CEPH_MDS_OP_FLUSH:
      logger->inc(l_mdss_ireq_flush);
      break;
    case CEPH_MDS_OP_REPAIR_FRAGSTATS:
      logger->inc(l_mdss_ireq_fragstats);
      break;
    case CEPH_MDS_OP_REPAIR_INODESTATS:
      logger->inc(l_mdss_ireq_inodestats);
      break;
  }

  // 没有待裁决的参与操作后才统一撤销请求资源。
  request_cleanup(mdr);
}


// 依来源选择客户端转交、内部跨设备错误或对端重试通知。
void MDCache::request_forward(const MDRequestRef& mdr, mds_rank_t who, int port)
{
  CachedStackStringStream css;
  *css << "forwarding request to mds." << who;
  mdr->mark_event(css->strv());
  if (mdr->client_request && mdr->client_request->get_source().is_client()) {
    dout(7) << "request_forward " << *mdr << " to mds." << who << " req "
            << *mdr->client_request << dendl;
    // 批首代表整批请求，需移交批操作以免其他成员失去应答。
    if (mdr->is_batch_head()) {
      mdr->release_batch_op()->forward(who);
    } else {
      mds->forward_message_mds(mdr, who);
    }
    if (mds->logger) mds->logger->inc(l_mds_forward);
  } else if (mdr->internal_op >= 0) {
    dout(10) << "request_forward on internal op; cancelling" << dendl;
    // 内部操作没有可转发的客户端消息，用跨权威错误完成。
    mdr->internal_op_finish->complete(-EXDEV);
  } else {
    dout(7) << "request_forward drop " << *mdr << " req " << *mdr->client_request
            << " was from mds" << dendl;
    // the requesting mds holds the stray dentry until it gets a reply,
    // see Server::handle_client_reply()
    // 对端改名仍持有暂存目录项，必须显式回送重试结果使其能够释放。
    if (mdr->client_request->get_op() == CEPH_MDS_OP_RENAME) {
      auto reply = ceph::make_message<MClientReply>(*mdr->client_request, -EAGAIN);
      mds->send_message(reply, mdr->client_request->get_connection());
    }
  }
  // 各分支完成移交后都撤销本地活动记录，无需再走普通成功应答。
  request_cleanup(mdr);
}


// 重试沿用原请求对象，按客户端、参与端或内部操作重新分派。
void MDCache::dispatch_request(const MDRequestRef& mdr)
{
  if (!mdr) {
    dout(0) << __func__ << ": received a null request!"  << dendl;
    return;
  }
  // 等待事件可能晚于清理到达，已结束的请求不能再次执行业务。
  if (mdr->dead) {
    dout(20) << __func__ << ": dead " << *mdr << dendl;
    return;
  }
  if (mdr->client_request) {
    // 重新进入服务端操作分派，由具体操作复查路径和锁。
    mds->server->dispatch_client_request(mdr);
  } else if (mdr->peer_request) {
    mds->server->dispatch_peer_request(mdr);
  } else {
    // 内部请求若在等待期间被中止，改走取消流程。
    if (mdr->aborted) {
      mdr->aborted = false;
      request_kill(mdr);
      return;
    }
    switch (mdr->internal_op) {
    case CEPH_MDS_OP_QUIESCE_PATH:
      dispatch_quiesce_path(mdr);
      break;
    case CEPH_MDS_OP_QUIESCE_INODE:
      dispatch_quiesce_inode(mdr);
      break;
    case CEPH_MDS_OP_LOCK_PATH:
      dispatch_lock_path(mdr);
      break;
    case CEPH_MDS_OP_FRAGMENTDIR:
      // 分片请求从取锁和核对冻结状态的阶段继续。
      dispatch_fragment_dir(mdr);
      break;
    case CEPH_MDS_OP_EXPORTDIR:
      // 子树导出由迁移器继续协调，缓存只负责分派。
      migrator->dispatch_export_dir(mdr, 0);
      break;
    case CEPH_MDS_OP_ENQUEUE_SCRUB:
      enqueue_scrub_work(mdr);
      break;
    case CEPH_MDS_OP_FLUSH:
      flush_dentry_work(mdr);
      break;
    case CEPH_MDS_OP_REPAIR_FRAGSTATS:
      repair_dirfrag_stats_work(mdr);
      break;
    case CEPH_MDS_OP_REPAIR_INODESTATS:
      repair_inode_stats_work(mdr);
      break;
    case CEPH_MDS_OP_RDLOCK_FRAGSSTATS:
      rdlock_dirfrags_stats_work(mdr);
      break;
    case CEPH_MDS_OP_UNINLINE_DATA:
      uninline_data_work(mdr);
      break;
    case CEPH_MDS_OP_QUARANTINEDIR_AUTH:
      quarantine_dir_auth(mdr);
      break;
    case CEPH_MDS_OP_QUARANTINE_INODE:
      quarantine_inode(mdr);
      break;
    case CEPH_MDS_OP_QUARANTINEDIR_WORK:
      quarantine_work(mdr);
      break;
    default:
      ceph_abort();
    }
  }
}

// 先封住重入，再撤销派生请求、锁、引用和各类索引。
void MDCache::request_cleanup(const MDRequestRef& mdr)
{
  dout(15) << "request_cleanup " << *mdr << dendl;

  // 先标记失效，使清锁过程中唤起的迟到回调无法重新执行本请求。
  mdr->dead = true;

  // 批首被取消时为其余成员选出新执行者，避免整批无人应答。
  if (mdr->killed && mdr->client_request && mdr->is_batch_head()) {
    dout(10) << "request " << *mdr << " was killed and dead" << dendl;
    //if the mdr is a "batch_op" and it has followers, pick a follower as
    //the new "head of the batch ops" and go on processing the new one.
    int mask = mdr->client_request->head.args.getattr.mask;
    auto it = mdr->batch_op_map->find(mask);
    ceph_assert(it != mdr->batch_op_map->end());
    auto new_batch_head = it->second->find_new_head();
    // 若批内没有其他活请求，直接删除该属性掩码对应的批次。
    if (!new_batch_head) {
      mdr->batch_op_map->erase(it);
    } else {
      // 新批首排队重试，避免在旧批首清理过程中嵌套执行。
      mds->queue_waiter(new C_MDS_RetryRequest(this, new_batch_head));
    }
    /* this request is dead and owns no entry in that map anymore */
    mdr->batch_op_map = nullptr;
  }

  if (mdr->has_more()) {
    if (mdr->more()->is_ambiguous_auth)
      // 清理时解除请求造成的归属歧义，允许等待唯一权威的操作继续。
      mdr->clear_ambiguous_auth();
    // 此处也唤醒因同号参与端请求占位而推迟的原始消息。
    if (!mdr->more()->waiting_for_finish.empty())
      mds->queue_waiters(mdr->more()->waiting_for_finish);
    uint64_t count = 0;
    // 按根请求登记的子请求号逐个终止仍存活的静默操作。
    for (auto& [in, reqid] : mdr->more()->quiesce_ops) {
      if (auto it = active_requests.find(reqid); it != active_requests.end()) {
        auto qimdr = it->second;
        dout(20) << "killing quiesce op " << *qimdr << dendl;
        request_kill(qimdr);
        if (!(++count % mds->heartbeat_reset_grace())) {
          mds->heartbeat_reset();
        }
      }
    }
  }

  // 私有状态按实际内部操作类型释放，避免把共享引用包装当作普通对象。
  switch(mdr->internal_op) {
    case CEPH_MDS_OP_QUIESCE_INODE: {
      auto* qisp = static_cast<QuiesceInodeStateRef*>(mdr->internal_op_private);
      delete qisp;
      mdr->internal_op_private = nullptr;
      break;
    }
    case CEPH_MDS_OP_LOCK_PATH: {
      auto* lpp = static_cast<LockPathState*>(mdr->internal_op_private);
      delete lpp;
      mdr->internal_op_private = nullptr;
      break;
    }
    case CEPH_MDS_OP_QUARANTINEDIR_WORK:
      break;
    default:
      break;
  }

  // Locker 先通知远端结束再放本地锁，反序可能漏发 OP_FINISH，留下远端权威固定。
  mds->locker->request_drop_locks(mdr);

  // drop (local) auth pins
  mdr->drop_local_auth_pins();

  // drop stickydirs
  // 解除请求对目录分片的常驻要求。
  mdr->put_stickydirs();

  // 按释放时的序号重新评估能力，序号已变则跳过，inode 冻结则等解冻再试。
  mds->locker->kick_cap_releases(mdr);

  // drop cache pins
  // 撤销本请求持有的缓存引用，其他持有者仍可阻止淘汰。
  mdr->drop_pins();

  // remove from session
  // 会话链表和按请求号建立的活动表都要移除该请求。
  mdr->item_session_request.remove_myself();

  // remove from map
  // 从活动表删除后，同号重发才能重新登记。
  active_requests.erase(mdr->reqid);

  // queue next replay op?
  // journal_and_reply 可能在等日志时已排入下一笔重放，这里只补排尚未推进的请求。
  if (mdr->is_queued_for_replay() && !mdr->get_queued_next_replay_op()) {
    mdr->set_queued_next_replay_op();
    mds->queue_one_replay();
  }

  if (mds->logger)
    log_stat();

  mdr->mark_event("cleaned up request");
}

// 取消请求前区分重复取消、在途参与操作和已经开始的提交。
void MDCache::request_kill(const MDRequestRef& mdr)
{
  // 已经取消或完成时不再调用完成通知，避免重复释放。
  if (mdr->killed || mdr->dead) {
    /* ignore duplicate kills */
    return;
  }

  // TODO: maybe other internal requests don't care
  bool ignore_peer_requests = false
    || mdr->internal_op == CEPH_MDS_OP_LOCK_PATH
    ;

  // rollback peer requests is tricky. just let the request proceed.
  // 除路径锁特例外，已有见证或仍在等对端的操作不能立即销毁。
  if (!ignore_peer_requests && mdr->has_more() &&
      (!mdr->more()->witnessed.empty() || !mdr->more()->waiting_on_peer.empty())) {
    // 取锁未完时仅标记中止，已进入参与准备的操作则继续原流程。
    if (!(mdr->locking_state & MutationImpl::ALL_LOCKED)) {
      ceph_assert(mdr->more()->witnessed.empty());
      mdr->aborted = true;
      dout(10) << "request_kill " << *mdr << " -- waiting for peer reply, delaying" << dendl;
    } else {
      dout(10) << "request_kill " << *mdr << " -- already started peer prep, no-op" << dendl;
    }

    ceph_assert(mdr->used_prealloc_ino == 0);
    ceph_assert(mdr->prealloc_inos.empty());

    // 先脱离会话以允许会话关闭，保留请求等待对端收尾。
    mdr->session = NULL;
    mdr->item_session_request.remove_myself();
    return;
  }

  /* quiesce ops are all completed via request_kill */
  switch(mdr->internal_op) {
    case CEPH_MDS_OP_QUIESCE_PATH:
      logger->inc(l_mdss_ireq_quiesce_path);
      break;
    case CEPH_MDS_OP_QUIESCE_INODE:
      logger->inc(l_mdss_ireq_quiesce_inode);
      break;
    default:
      break;
  }

  mdr->killed = true;
  mdr->mark_event("killing request");

  // 提交已在途时只脱离会话链表，由原提交回调完成清理。
  if (mdr->committing) {
    dout(10) << "request_kill " << *mdr << " -- already committing, remove it from sesssion requests" << dendl;
    mdr->item_session_request.remove_myself();
  } else {
    dout(10) << "request_kill " << *mdr << dendl;
    if (mdr->internal_op_finish) {
      // 尚未提交的内部操作以取消错误通知等待者，再清理请求。
      mdr->internal_op_finish->complete(-ECANCELED);
      mdr->internal_op_finish = nullptr;
    }
    request_cleanup(mdr);
  }
}

// -------------------------------------------------------------------------------
// SNAPREALMS

// 创建独立的全局快照域对象并按系统保留号登记。
void MDCache::create_global_snaprealm()
{
  CInode *in = new CInode(this); // dummy inode
  create_unlinked_system_inode(in, CEPH_INO_GLOBAL_SNAPREALM, S_IFDIR|0755);
  add_inode(in);
  global_snaprealm = in->snaprealm;
}

// 沿已打开的子域使缓存失效，按客户端合并需要发送的视图更新。
void MDCache::do_realm_invalidate_and_update_notify(CInode *in, int snapop, bool notify_clients)
{
  dout(10) << "do_realm_invalidate_and_update_notify " << *in->snaprealm << " " << *in << dendl;

  vector<inodeno_t> split_inos;
  vector<inodeno_t> split_realms;

  if (notify_clients) {
    // 域拆分时先收集受影响的有能力对象和已打开的子域。
    if (snapop == CEPH_SNAP_OP_SPLIT) {
      // notify clients of update|split
      for (auto p = in->snaprealm->inodes_with_caps.begin(); !p.end(); ++p)
	split_inos.push_back((*p)->ino());

      for (auto& r : in->snaprealm->open_children)
	split_realms.push_back(r->inode->ino());
    }
  }

  map<client_t, ref_t<MClientSnap>> updates;
  list<SnapRealm*> q;
  q.push_back(in->snaprealm);
  while (!q.empty()) {
    SnapRealm *realm = q.front();
    q.pop_front();

    dout(10) << " realm " << *realm << " on " << *realm->inode << dendl;
    realm->invalidate_cached_snaps();

    // 恢复期间可只刷新本地视图，等客户端具备接收条件后再通知。
    if (notify_clients) {
      for (const auto& p : realm->client_caps) {
        const auto& client = p.first;
        const auto& caps = p.second;
	ceph_assert(!caps.empty());

        auto em = updates.emplace(std::piecewise_construct, std::forward_as_tuple(client), std::forward_as_tuple());
        if (em.second) {
          auto update = make_message<MClientSnap>(CEPH_SNAP_OP_SPLIT);
	  update->head.split = in->ino();
	  update->split_inos = split_inos;
	  update->split_realms = split_realms;
	  update->bl = mds->server->get_snap_trace(em.first->first, in->snaprealm);
	  em.first->second = std::move(update);
	}
      }
    }

    // notify for active children, too.
    dout(10) << " " << realm << " open_children are " << realm->open_children << dendl;
    for (auto& r : realm->open_children)
      q.push_back(r);
  }

  if (notify_clients)
    send_snaps(updates);
}

// 由权威端把快照域变化发送给相关 rank。
void MDCache::send_snap_update(CInode *in, version_t stid, int snap_op)
{
  dout(10) << __func__ << " " << *in << " stid " << stid << dendl;
  ceph_assert(in->is_auth());

  set<mds_rank_t> mds_set;
  // 带事务号的变化涉及全局视图，否则只需通知该对象的副本持有者。
  if (stid > 0) {
    mds->mdsmap->get_mds_set_lower_bound(mds_set, MDSMap::STATE_RESOLVE);
    mds_set.erase(mds->get_nodeid());
  } else {
    in->list_replicas(mds_set);
  }

  if (!mds_set.empty()) {
    bufferlist snap_blob;
    // 快照内容只编码一次，随后复用于所有接收端。
    in->encode_snap(snap_blob);

    for (auto p : mds_set) {
      auto m = make_message<MMDSSnapUpdate>(in->ino(), stid, snap_op);
      m->snap_blob = snap_blob;
      mds->send_message_mds(m, p);
    }
  }

  if (stid > 0)
    notify_global_snaprealm_update(snap_op);
}

// 接收远端快照域更新时按恢复阶段区分立即通知和延后同步。
void MDCache::handle_snap_update(const cref_t<MMDSSnapUpdate> &m)
{
  mds_rank_t from = mds_rank_t(m->get_source().num());
  dout(10) << __func__ << " " << *m << " from mds." << from << dendl;

  if (mds->get_state() < MDSMap::STATE_RESOLVE &&
      mds->get_want_state() != CEPH_MDS_STATE_RESOLVE) {
    return;
  }

  // null rejoin_done means open_snaprealms() has already been called
  bool notify_clients = mds->get_state() > MDSMap::STATE_REJOIN ||
			(mds->is_rejoin() && !rejoin_done);

  if (m->get_tid() > 0) {
    mds->snapclient->notify_commit(m->get_tid());
    if (notify_clients)
      notify_global_snaprealm_update(m->get_snap_op());
  }

  CInode *in = get_inode(m->get_ino());
  if (in) {
    ceph_assert(!in->is_auth());
    if (mds->get_state() > MDSMap::STATE_REJOIN ||
	(mds->is_rejoin() && !in->is_rejoining())) {
      auto p = m->snap_blob.cbegin();
      in->decode_snap(p);

      // 暂时不能通知客户端时将该域保留给重连收尾阶段。
      if (!notify_clients) {
	if (!rejoin_pending_snaprealms.count(in)) {
	  in->get(CInode::PIN_OPENINGSNAPPARENTS);
	  rejoin_pending_snaprealms.insert(in);
	}
      }
      do_realm_invalidate_and_update_notify(in, m->get_snap_op(), notify_clients);
    }
  }
}

// 全局通知只保留销毁操作的特殊语义，其余统一要求刷新。
void MDCache::notify_global_snaprealm_update(int snap_op)
{
  if (snap_op != CEPH_SNAP_OP_DESTROY)
    snap_op = CEPH_SNAP_OP_UPDATE;
  set<Session*> sessions;
  mds->sessionmap.get_client_session_set(sessions);
  for (auto &session : sessions) {
    // 仅向打开或暂时失活的会话发送对应的快照轨迹。
    if (!session->is_open() && !session->is_stale())
      continue;
    auto update = make_message<MClientSnap>(snap_op);
    update->head.split = global_snaprealm->inode->ino();
    update->bl = mds->server->get_snap_trace(session, global_snaprealm);
    mds->send_message_client_counted(update, session);
  }
}

// -------------------------------------------------------------------------------
// STRAYS

// 保存扫描中断的分片位置，待读取或解冻结束后继续。
struct C_MDC_RetryScanStray : public MDCacheContext {
  C_MDC_RetryScanStray(MDCache *c,  dirfrag_t n, MDCache::C_MDS_DumpStrayDirCtx *ctx) :
    MDCacheContext(c),
    next(n),
    cmd_ctx(ctx) {
  }

  void finish(int r) override {
    mdcache->scan_stray_dir(next, cmd_ctx);
  }

  // 保存下一次要检查的目录编号与分片，重入时按新分片树校正。
  dirfrag_t next;
  MDCache::C_MDS_DumpStrayDirCtx *cmd_ctx;
};

/*
 * If the cmd_ctx is not nullptr, the caller is asok command handler,
 * which will block until the on_finish will be called.
 * The cmd_ctx holds the formatter to dump stray dir content while scanning.
 * The function can return EAGAIN, to make possible waiting semantics clear.
*/
// 逐个扫描本地暂存目录的叶分片，缺少内容时异步补齐。
int MDCache::scan_stray_dir(dirfrag_t next, C_MDS_DumpStrayDirCtx *cmd_ctx)
{
  dout(10) << "scan_stray_dir " << next << dendl;

  // 暂停期间暂存目录可能重新切分，先把旧游标映射到当前叶子。
  if (next.ino)
    next.frag = strays[MDS_INO_STRAY_INDEX(next.ino)]->dirfragtree[next.frag.value()];

  for (int i = 0; i < NUM_STRAY; ++i) {
    if (strays[i]->ino() < next.ino)
      continue;

    std::vector<CDir*> ls;
    strays[i]->get_dirfrags(ls);

    for (const auto& dir : ls) {
      if (dir->get_frag() < next.frag) {
        continue;
      }

      // 无法固定权威时不能稳定遍历，保留当前位置等待重试。
      if (!dir->can_auth_pin()) {
        dir->add_waiter(CDir::WAIT_UNFREEZE, new C_MDC_RetryScanStray(this, dir->dirfrag(), cmd_ctx));
        return 0;
      }

      if (!dir->is_complete()) {
        dout(20) << __func__ << ": fetching: " << *dir << dendl;
        dir->fetch(new C_MDC_RetryScanStray(this, dir->dirfrag(), cmd_ctx));
        return 0;
      }

      dout(20) << __func__ << "dir=" << *dir << " is complete" << dendl;

      for (auto &p : dir->items) {
        CDentry *dn = p.second;
        dn->state_set(CDentry::STATE_STRAY);
        CDentry::linkage_t *dnl = dn->get_projected_linkage();
        if (dnl->is_primary()) {
          CInode *in = dnl->get_inode();
          // only if we came from asok cmd handler
          if (cmd_ctx) {
            cmd_ctx->begin_dump();
            cmd_ctx->get_formatter()->open_object_section("stray_inode");
            cmd_ctx->get_formatter()->dump_int("ino: ", in->ino());
            cmd_ctx->get_formatter()->dump_string("stray_prior_path: ",
                                                  in->get_inode()->stray_prior_path);
            in->dump(cmd_ctx->get_formatter(), CInode::DUMP_CAPS);
            cmd_ctx->get_formatter()->close_section();
          }
          if (in->get_inode()->nlink == 0) {
            in->state_set(CInode::STATE_ORPHAN);
          }
          // no need to evaluate stray when dumping the dir content
          // 仅后台扫描推进暂存项清理。
          if (!cmd_ctx) {
            maybe_eval_stray(in);
          }
        }
      }
    }
    next.frag = frag_t();
  }
  // only if we came from asok cmd handler
  if (cmd_ctx) {
    cmd_ctx->end_dump();
    cmd_ctx->complete(0);
    dout(20) << __func__ << ": done" << dendl;
  }
  return 0;
}

// 从指定池的零号对象读取当前版本的父路径扩展属性。
void MDCache::fetch_backtrace(inodeno_t ino, int64_t pool, bufferlist& bl, Context *fin)
{
  object_t oid = CInode::get_object_name(ino, frag_t(), "");
  mds->objecter->getxattr(oid, object_locator_t(pool), "parent", CEPH_NOSNAP, &bl, 0, fin);
  if (mds->logger)
    mds->logger->inc(l_mds_openino_backtrace_fetch);
}

void MDCache::stray_status(C_MDS_DumpStrayDirCtx *ctx)
{
  dout(20) << __func__ << dendl;
  scan_stray_dir(dirfrag_t(), ctx);
}

// ========================================================================================
// DISCOVER
/*

  - for all discovers (except base_inos, e.g. root, stray), waiters are attached
  to the parent metadata object in the cache (pinning it).

  - all discovers are tracked by tid, so that we can ignore potentially dup replies.

*/

// 将在途发现记录编码为请求，重发时沿用原事务标识。
void MDCache::_send_discover(discover_info_t& d)
{
  auto dis = make_message<MDiscover>(d.ino, d.frag, d.snap, d.want_path,
				     d.want_base_dir, d.path_locked);
  logger->inc(l_mdc_dir_send_discover);
  dis->set_tid(d.tid);
  mds->send_message_mds(dis, d.mds);
}

// 同一来源和基础编号共享一次发现，后续调用只追加等待者。
void MDCache::discover_base_ino(inodeno_t want_ino,
				MDSContext *onfinish,
				mds_rank_t from) 
{
  dout(7) << "discover_base_ino " << want_ino << " from mds." << from << dendl;
  if (waiting_for_base_ino[from].count(want_ino) == 0) {
    discover_info_t& d = _create_discover(from);
    d.ino = want_ino;
    _send_discover(d);
  }
  // 基础对象还没进入缓存，等待队列只能挂在来源与编号的组合键下。
  waiting_for_base_ino[from][want_ino].push_back(onfinish);
}


// 以近似分片号登记等待，最终切分结果以权威端答复为准。
void MDCache::discover_dir_frag(CInode *base,
				frag_t approx_fg,
				MDSContext *onfinish,
				mds_rank_t from)
{
  if (from < 0)
    from = base->authority().first;

  dirfrag_t df(base->ino(), approx_fg);
  dout(7) << "discover_dir_frag " << df
	  << " from mds." << from << dendl;

  // 已有等待者时通常合并请求，无新回调的显式重发仍要发包。
  if (!base->is_waiting_for_dir(approx_fg) || !onfinish) {
    discover_info_t& d = _create_discover(from);
    // 固定起始 inode，避免答复到达前失去挂接分片的位置。
    d.pin_base(base);
    d.ino = base->ino();
    d.frag = approx_fg;
    d.want_base_dir = true;
    _send_discover(d);
  }

  if (onfinish) 
    base->add_dir_waiter(approx_fg, onfinish);
}

// 权威收敛后从原 inode 和路径后缀重新发起发现。
struct C_MDC_RetryDiscoverPath : public MDCacheContext {
  // 尚无分片时需要从原目录重新选择首个名称的叶子。
  CInode *base;
  // 延续初次查找的快照视图。
  snapid_t snapid;
  // 按值保存未解析后缀，避免异步等待期间路径失效。
  filepath path;
  // 保留调用方指定的发现目标，供权威收敛后重试。
  mds_rank_t from;
  C_MDC_RetryDiscoverPath(MDCache *c, CInode *b, snapid_t s, filepath &p, mds_rank_t f) :
    MDCacheContext(c), base(b), snapid(s), path(p), from(f)  {}
  void finish(int r) override {
    mdcache->discover_path(base, snapid, path, 0, from);
  }
};

// 从目录 inode 发现路径时还需要对端返回起始分片。
void MDCache::discover_path(CInode *base,
			    snapid_t snap,
			    filepath want_path,
			    MDSContext *onfinish,
			    bool path_locked,
			    mds_rank_t from)
{
  if (from < 0)
    from = base->authority().first;

  dout(7) << "discover_path " << base->ino() << " " << want_path << " snap " << snap << " from mds." << from
	  << (path_locked ? " path_locked":"")
	  << dendl;

  // 归属有歧义时等待唯一权威，没有外层回调则自行构造重发回调。
  if (base->is_ambiguous_auth()) {
    dout(10) << " waiting for single auth on " << *base << dendl;
    if (!onfinish)
      onfinish = new C_MDC_RetryDiscoverPath(this, base, snap, want_path, from);
    base->add_waiter(CInode::WAIT_SINGLEAUTH, onfinish);
    return;
  // 归属已经转回本地时唤醒原目录等待者，避免向自己请求副本。
  } else if (from == mds->get_nodeid()) {
    MDSContext::vec finished;
    base->take_waiting(CInode::WAIT_DIR, finished);
    mds->queue_waiters(finished);
    return;
  }

  frag_t fg = base->pick_dirfrag(want_path[0]);
  // 已锁定的单分量路径有特殊访问条件，不能总与普通发现合并。
  if ((path_locked && want_path.depth() == 1) ||
      !base->is_waiting_for_dir(fg) || !onfinish) {
    discover_info_t& d = _create_discover(from);
    d.ino = base->ino();
    d.pin_base(base);
    d.frag = fg;
    d.snap = snap;
    d.want_path = want_path;
    d.want_base_dir = true;
    d.path_locked = path_locked;
    _send_discover(d);
  }

  // register + wait
  if (onfinish)
    base->add_dir_waiter(fg, onfinish);
}

// 以已有分片为起点重试，保留快照与相对路径。
struct C_MDC_RetryDiscoverPath2 : public MDCacheContext {
  // 已知起始分片时可直接恢复名称级等待。
  CDir *base;
  // 用原快照号区分同名的不同历史链接。
  snapid_t snapid;
  // 保存相对于该分片的后缀，重试时无需重新遍历父路径。
  filepath path;
  C_MDC_RetryDiscoverPath2(MDCache *c, CDir *b, snapid_t s, filepath &p) :
    MDCacheContext(c), base(b), snapid(s), path(p) {}
  void finish(int r) override {
    mdcache->discover_path(base, snapid, path, 0);
  }
};

// 已有起始分片时按首个名称和快照登记等待。
void MDCache::discover_path(CDir *base,
			    snapid_t snap,
			    filepath want_path,
			    MDSContext *onfinish,
			    bool path_locked)
{
  mds_rank_t from = base->authority().first;

  dout(7) << "discover_path " << base->dirfrag() << " " << want_path << " snap " << snap << " from mds." << from
	  << (path_locked ? " path_locked":"")
	  << dendl;

  // 迁移中的分片要等权威唯一后再决定发现目标。
  if (base->is_ambiguous_auth()) {
    dout(7) << " waiting for single auth on " << *base << dendl;
    if (!onfinish)
      onfinish = new C_MDC_RetryDiscoverPath2(this, base, snap, want_path);
    base->add_waiter(CDir::WAIT_SINGLEAUTH, onfinish);
    return;
  } else if (from == mds->get_nodeid()) {
    // This rank imported the dirfrag while the discover waited for a single
    // auth. There is nothing to discover. Whoever waits for the dentry looks
    // at the dirfrag again.
    MDSContext::vec finished;
    base->take_dentry_waiting(want_path[0], snap, snap, finished);
    if (onfinish) {
      finished.push_back(onfinish);
    }
    mds->queue_waiters(finished);
    return;
  }

  // 对独占末项补发请求，普通查找则可复用同名等待队列。
  if ((path_locked && want_path.depth() == 1) ||
      !base->is_waiting_for_dentry(want_path[0], snap) || !onfinish) {
    discover_info_t& d = _create_discover(from);
    d.ino = base->ino();
    d.pin_base(base->inode);
    d.frag = base->get_frag();
    d.snap = snap;
    d.want_path = want_path;
    d.want_base_dir = false;
    d.path_locked = path_locked;
    _send_discover(d);
  }

  // register + wait
  if (onfinish)
    base->add_dentry_waiter(want_path[0], snap, onfinish);
}

// 只重发原来发往指定 rank 的在途发现。
void MDCache::kick_discovers(mds_rank_t who)
{
  for (auto p = discovers.begin();
       p != discovers.end();
       ++p) {
    if (p->second.mds != who)
      continue;
    _send_discover(p->second);
  }
}


// 按请求端已知的起点逐层编码副本，遇到阻塞可先返回已构造的前缀。
void MDCache::handle_discover(const cref_t<MDiscover> &dis) 
{
  mds_rank_t whoami = mds->get_nodeid();
  mds_rank_t from = mds_rank_t(dis->get_source().num());

  ceph_assert(from != whoami);

  // 恢复期间要等双方具备交换副本的条件。
  if (mds->get_state() <= MDSMap::STATE_REJOIN) {
    if (mds->get_state() < MDSMap::STATE_REJOIN &&
	mds->get_want_state() < CEPH_MDS_STATE_REJOIN) {
      return;
    }

    // proceed if requester is in the REJOIN stage, the request is from parallel_fetch().
    // delay processing request from survivor because we may not yet choose lock states.
    if (!mds->mdsmap->is_rejoin(from)) {
      dout(0) << "discover_reply not yet active(|still rejoining), delaying" << dendl;
      mds->wait_for_replay(new C_MDS_RetryMessage(mds, dis));
      return;
    }
  }


  CInode *cur = 0;
  auto reply = ceph::make_message<MDiscoverReply>(*dis);

  snapid_t snapid = dis->get_snapid();

  logger->inc(l_mdc_dir_handle_discover);

  // get started.
  if (MDS_INO_IS_BASE(dis->get_base_ino()) &&
      !dis->wants_base_dir() && dis->get_want().depth() == 0) {
    // wants root
    dout(7) << "handle_discover from mds." << from
	    << " wants base + " << dis->get_want().get_path()
	    << " snap " << snapid
	    << dendl;

    cur = get_inode(dis->get_base_ino());
    ceph_assert(cur);

    // add root
    reply->starts_with = MDiscoverReply::INODE;
    // 基础 inode 没有父目录项，需要单独作为轨迹起点发送。
    encode_replica_inode(cur, from, reply->trace, mds->mdsmap->get_up_features());
    dout(10) << "added base " << *cur << dendl;
  }
  else {
    // there's a base inode
    cur = get_inode(dis->get_base_ino(), snapid);
    // 快照版本未命中时检查当前对象能否提供多版本视图。
    if (!cur && snapid != CEPH_NOSNAP) {
      cur = get_inode(dis->get_base_ino());
      if (cur && !cur->is_multiversion())
	cur = NULL;  // nope!
    }
    
    if (!cur) {
      dout(7) << "handle_discover mds." << from 
	      << " don't have base ino " << dis->get_base_ino() << "." << snapid
	      << dendl;
      if (!dis->wants_base_dir() && dis->get_want().depth() > 0)
	reply->set_error_dentry(dis->get_dentry(0));
      reply->set_flag_error_dir();
    } else if (dis->wants_base_dir()) {
      dout(7) << "handle_discover mds." << from 
	      << " wants basedir+" << dis->get_want().get_path() 
	      << " has " << *cur 
	      << dendl;
    } else {
      dout(7) << "handle_discover mds." << from 
	      << " wants " << dis->get_want().get_path()
	      << " has " << *cur
	      << dendl;
    }
  }

  ceph_assert(reply);
  
  // add content
  // do some fidgeting to include a dir if they asked for the base dir, or just root.
  for (unsigned i = 0; 
       cur && (i < dis->get_want().depth() || dis->get_want().depth() == 0); 
       i++) {

    // -- figure out the dir

    // is *cur even a dir at all?
    if (!cur->is_dir()) {
      dout(7) << *cur << " not a dir" << dendl;
      reply->set_flag_error_dir();
      break;
    }

    // pick frag
    frag_t fg;
    if (dis->get_want().depth()) {
      // dentry specifies
      fg = cur->pick_dirfrag(dis->get_dentry(i));
    } else {
      // requester explicity specified the frag
      ceph_assert(dis->wants_base_dir() || MDS_INO_IS_BASE(dis->get_base_ino()));
      fg = dis->get_base_dir_frag();
      // 请求中的近似分片已非叶子时，按当前分片树重新定位。
      if (!cur->dirfragtree.is_leaf(fg))
	fg = cur->dirfragtree[fg.value()];
    }
    CDir *curdir = cur->get_dirfrag(fg);

    if ((!curdir && !cur->is_auth()) ||
	(curdir && !curdir->is_auth())) {

	/* before:
	 * ONLY set flag if empty!!
	 * otherwise requester will wake up waiter(s) _and_ continue with discover,
	 * resulting in duplicate discovers in flight,
	 * which can wreak havoc when discovering rename srcdn (which may move)
	 */

      // 没有可返回前缀时才需为请求方指出新的权威方向。
      if (reply->is_empty()) {
	// only hint if empty.
	//  someday this could be better, but right now the waiter logic isn't smart enough.
	
	// hint
	if (curdir) {
	  dout(7) << " not dirfrag auth, setting dir_auth_hint for " << *curdir << dendl;
	  reply->set_dir_auth_hint(curdir->authority().first);
	} else {
	  dout(7) << " dirfrag not open, not inode auth, setting dir_auth_hint for " 
		  << *cur << dendl;
	  reply->set_dir_auth_hint(cur->authority().first);
	}
	
	// note error dentry, if any
	//  NOTE: important, as it allows requester to issue an equivalent discover
	//        to whomever we hint at.
	// 在提示中附上受阻的名称，便于接收方从该分量向新权威继续查询。
	if (dis->get_want().depth() > i)
	  reply->set_error_dentry(dis->get_dentry(i));
      }

      break;
    }

    if (!curdir) { // open dir?
      if (cur->is_frozen()) {
	// 已有可用前缀就先结束本轮编码，否则等解冻后重试原消息。
	if (!reply->is_empty()) {
	  dout(7) << *cur << " is frozen, non-empty reply, stopping" << dendl;
	  break;
	}
	dout(7) << *cur << " is frozen, empty reply, waiting" << dendl;
	cur->add_waiter(CInode::WAIT_UNFREEZE, new C_MDS_RetryMessage(mds, dis));
	return;
      }
      curdir = cur->get_or_open_dirfrag(this, fg);
    } else if (curdir->is_frozen_tree() ||
	       (curdir->is_frozen_dir() && fragment_are_all_frozen(curdir))) {
      if (!reply->is_empty()) {
	dout(7) << *curdir << " is frozen, non-empty reply, stopping" << dendl;
	break;
      }
      if (dis->wants_base_dir() && dis->get_base_dir_frag() != curdir->get_frag()) {
	dout(7) << *curdir << " is frozen, dirfrag mismatch, stopping" << dendl;
	reply->set_flag_error_dir();
	break;
      }
      dout(7) << *curdir << " is frozen, empty reply, waiting" << dendl;
      curdir->add_waiter(CDir::WAIT_UNFREEZE, new C_MDS_RetryMessage(mds, dis));
      return;
    }
    
    // add dir
    if (curdir->get_version() == 0) {
      // fetch newly opened dir
    } else if (reply->is_empty() && !dis->wants_base_dir()) {
      dout(7) << "handle_discover not adding unwanted base dir " << *curdir << dendl;
      // make sure the base frag is correct, though, in there was a refragment since the
      // original request was sent.
      reply->set_base_dir_frag(curdir->get_frag());
    } else {
      ceph_assert(!curdir->is_ambiguous_auth()); // would be frozen.
      if (!reply->trace.length())
	reply->starts_with = MDiscoverReply::DIR;
      // 先发送分片副本，接收端才能在其下挂接后续目录项。
      encode_replica_dir(curdir, from, reply->trace);
      dout(7) << "handle_discover added dir " << *curdir << dendl;
    }

    // lookup
    CDentry *dn = 0;
    std::string_view dname;
    if (dis->get_want().depth() > 0)
      dname = dis->get_dentry(i);
    if (curdir->get_version() == 0) {
      // fetch newly opened dir
      ceph_assert(!curdir->has_bloom());
    } else if (dname.size() > 0) {
      // lookup dentry
      dn = curdir->lookup(dname, snapid);
    } else 
      break; // done!
          
    // incomplete dir?
    if (!dn) {
      // 只有尚不能确认名称缺失时才补读目录。
      if (!curdir->is_complete() &&
	  !(dname.size() > 0 &&
	    snapid == CEPH_NOSNAP &&
	    curdir->has_bloom() &&
	    !curdir->is_in_bloom(dname))) {
	// readdir
	dout(7) << "incomplete dir contents for " << *curdir << ", fetching" << dendl;
	if (reply->is_empty()) {
	  // fetch and wait
	  // 没有可回复的内容时让读取完成回调重放本条发现消息。
	  curdir->fetch(dname, snapid, new C_MDS_RetryMessage(mds, dis),
			dis->wants_base_dir() && curdir->get_version() == 0);
	  return;
	} else {
	  // initiate fetch, but send what we have so far
	  // 已积累前缀时只预取缺项，后续由请求端继续发现。
	  curdir->fetch(dname, snapid, nullptr);
	  break;
	}
      }

      if (snapid != CEPH_NOSNAP && !reply->is_empty()) {
	dout(7) << "dentry " << dis->get_dentry(i) << " snap " << snapid
		<< " dne, non-empty reply, stopping" << dendl;
	break;
      }

      // send null dentry
      dout(7) << "dentry " << dis->get_dentry(i) << " dne, returning null in "
	      << *curdir << dendl;
      if (snapid == CEPH_NOSNAP)
	dn = curdir->add_null_dentry(dis->get_dentry(i));
      else
	dn = curdir->add_null_dentry(dis->get_dentry(i), snapid, snapid);
    }
    ceph_assert(dn);

    // don't add replica to purging dentry/inode
    if (dn->state_test(CDentry::STATE_PURGING)) {
      if (reply->is_empty())
	reply->set_flag_error_dn(dis->get_dentry(i));
      break;
    }

    CDentry::linkage_t *dnl = dn->get_linkage();

    // xlocked dentry?
    //  ...allow discovery of an xlocked dentry _only_ if explicitly requested
    //     (path_locked), and only before the xlocker projects a new linkage.
    //     The xlocker's witnesses all traverse before it projects. A replica
    //     added after that gets the old linkage without being a witness, so
    //     it is never corrected: rename sends it MDentryLink expecting a null
    //     dentry, and a renamed-away srcdn is never unlinked on it.
    if (dn->lock.is_xlocked()) {
      // 对端已锁定路径且本地没有投影变化时才允许越过此独占锁。
      if (dis->is_path_locked() && !dn->is_projected()) {
	dout(7) << "handle_discover allowing discovery of xlocked " << *dn << dendl;
      } else if (reply->is_empty()) {
	dout(7) << "handle_discover blocking on xlocked " << *dn << dendl;
	dn->lock.add_waiter(SimpleLock::WAIT_RD, new C_MDS_RetryMessage(mds, dis));
	// an early-replied xlocker defers its journal flush; don't make the
	// discover (and any peer request behind it) wait for the next tick.
	mds->locker->nudge_log(&dn->lock);
	return;
      } else {
	dout(7) << "handle_discover non-empty reply, xlocked tail " << *dn << dendl;
	break;
      }
    }

    // frozen inode?
    bool tailitem = (dis->get_want().depth() == 0) || (i == dis->get_want().depth() - 1);
    if (dnl->is_primary() && dnl->get_inode()->is_frozen_inode()) {
      // 已锁末项有冻结例外，普通路径仍需等待或先返回前缀。
      if (tailitem && dis->is_path_locked()) {
	dout(7) << "handle_discover allowing discovery of frozen tail " << *dnl->get_inode() << dendl;
      } else if (reply->is_empty()) {
	dout(7) << *dnl->get_inode() << " is frozen, empty reply, waiting" << dendl;
	dnl->get_inode()->add_waiter(CDir::WAIT_UNFREEZE, new C_MDS_RetryMessage(mds, dis));
	return;
      } else {
	dout(7) << *dnl->get_inode() << " is frozen, non-empty reply, stopping" << dendl;
	break;
      }
    }

    // add dentry
    if (!reply->trace.length())
      reply->starts_with = MDiscoverReply::DENTRY;
    encode_replica_dentry(dn, from, reply->trace);
    dout(7) << "handle_discover added dentry " << *dn << dendl;
    
    // 空链接或远程链接都不能作为本地权威主链继续下探。
    if (!dnl->is_primary()) break;  // stop on null or remote link.
    
    // add inode
    CInode *next = dnl->get_inode();
    ceph_assert(next->is_auth());
    
    encode_replica_inode(next, from, reply->trace, mds->mdsmap->get_up_features());
    dout(7) << "handle_discover added inode " << *next << dendl;
    
    // descend, keep going.
    cur = next;
    continue;
  }

  // how did we do?
  ceph_assert(!reply->is_empty());
  dout(7) << "handle_discover sending result back to asker mds." << from << dendl;
  mds->send_message(reply, dis->get_connection());
}

// 解析返回的路径前缀，把可继续的等待者与确定缺失的等待者分开。
void MDCache::handle_discover_reply(const cref_t<MDiscoverReply> &m)
{
  /*
  if (mds->get_state() < MDSMap::STATE_ACTIVE) {
    dout(0) << "discover_reply NOT ACTIVE YET" << dendl;
    return;
  }
  */
  dout(7) << "discover_reply " << *m << dendl;
  if (m->is_flag_error_dir()) 
    dout(7) << " flag error, dir" << dendl;
  if (m->is_flag_error_dn()) 
    dout(7) << " flag error, dentry = " << m->get_error_dentry() << dendl;

  MDSContext::vec finished, error;
  mds_rank_t from = mds_rank_t(m->get_source().num());

  // starting point
  CInode *cur = get_inode(m->get_base_ino());
  auto p = m->trace.cbegin();

  int next = m->starts_with;

  // decrement discover counters
  // 有事务号时撤销对应在途记录，释放发现期间的起点引用。
  if (m->get_tid()) {
    auto p = discovers.find(m->get_tid());
    if (p != discovers.end()) {
      dout(10) << " found tid " << m->get_tid() << dendl;
      discovers.erase(p);
    } else {
      dout(10) << " tid " << m->get_tid() << " not found, must be dup reply" << dendl;
    }
  }

  // discover may start with an inode
  if (!p.end() && next == MDiscoverReply::INODE) {
    decode_replica_inode(cur, p, NULL, finished);
    dout(7) << "discover_reply got base inode " << *cur << dendl;
    ceph_assert(cur->is_base());
    
    next = MDiscoverReply::DIR;
    
    // take waiters?
    if (cur->is_base() &&
	waiting_for_base_ino[from].count(cur->ino())) {
      finished.swap(waiting_for_base_ino[from][cur->ino()]);
      waiting_for_base_ino[from].erase(cur->ino());
    }
  }
  ceph_assert(cur);
  
  // loop over discover results.
  // indexes follow each ([[dir] dentry] inode) 
  // can start, end with any type.
  while (!p.end()) {
    // dir
    frag_t fg;
    CDir *curdir = nullptr;
    if (next == MDiscoverReply::DIR) {
      decode_replica_dir(curdir, p, cur, mds_rank_t(m->get_source().num()), finished);
      // 实际分片与请求粒度不同还要唤醒原近似分片上的等待者。
      if (cur->ino() == m->get_base_ino() && curdir->get_frag() != m->get_base_dir_frag()) {
	ceph_assert(m->get_wanted_base_dir());
	cur->take_dir_waiting(m->get_base_dir_frag(), finished);
      }
    } else {
      // note: this can only happen our first way around this loop.
      if (p.end() && m->is_flag_error_dn()) {
	fg = cur->pick_dirfrag(m->get_error_dentry());
	curdir = cur->get_dirfrag(fg);
      } else
	curdir = cur->get_dirfrag(m->get_base_dir_frag());
    }

    if (p.end())
      break;
    
    // dentry
    CDentry *dn = nullptr;
    // 每次先恢复名称，再按剩余轨迹决定是否还附有主目标。
    decode_replica_dentry(dn, p, curdir, finished);
    
    if (p.end())
      break;

    // inode
    decode_replica_inode(cur, p, dn, finished);

    next = MDiscoverReply::DIR;
  }

  // dir error?
  // or dir_auth hint?
  if (m->is_flag_error_dir() && !cur->is_dir()) {
    // not a dir.
    cur->take_waiting(CInode::WAIT_DIR, error);
  } else if (m->is_flag_error_dir() || m->get_dir_auth_hint() != CDIR_AUTH_UNKNOWN) {
    mds_rank_t who = m->get_dir_auth_hint();
    // 忽略指向自身的远端提示，重新按当前归属决定下一跳。
    if (who == mds->get_nodeid()) who = -1;
    if (who >= 0)
      dout(7) << " dir_auth_hint is " << m->get_dir_auth_hint() << dendl;


    if (m->get_wanted_base_dir()) {
      frag_t fg = m->get_base_dir_frag();
      CDir *dir = cur->get_dirfrag(fg);

      if (cur->is_waiting_for_dir(fg)) {
	if (cur->is_auth())
	  cur->take_waiting(CInode::WAIT_DIR, finished);
	else if (dir || !cur->dirfragtree.is_leaf(fg))
	  cur->take_dir_waiting(fg, finished);
	else
	  discover_dir_frag(cur, fg, 0, who);
      } else
	dout(7) << " doing nothing, nobody is waiting for dir" << dendl;
    }

    // try again?
    if (m->get_error_dentry().length()) {
      frag_t fg = cur->pick_dirfrag(m->get_error_dentry());
      CDir *dir = cur->get_dirfrag(fg);
      // wanted a dentry
      // 只为仍有等待者的名称继续发现，已在本地出现时直接唤醒。
      if (dir && dir->is_waiting_for_dentry(m->get_error_dentry(), m->get_wanted_snapid())) {
	if (dir->is_auth() || dir->lookup(m->get_error_dentry())) {
	  dir->take_dentry_waiting(m->get_error_dentry(), m->get_wanted_snapid(),
				   m->get_wanted_snapid(), finished);
	} else {
	  filepath relpath(m->get_error_dentry(), 0);
	  discover_path(dir, m->get_wanted_snapid(), relpath, 0, m->is_path_locked());
	}
      } else
	dout(7) << " doing nothing, have dir but nobody is waiting on dentry "
		<< m->get_error_dentry() << dendl;
    }
  } else if (m->is_flag_error_dn()) {
    frag_t fg = cur->pick_dirfrag(m->get_error_dentry());
    CDir *dir = cur->get_dirfrag(fg);
    if (dir && !dir->is_auth()) {
      dir->take_dentry_waiting(m->get_error_dentry(), m->get_wanted_snapid(),
			       m->get_wanted_snapid(), error);
    }
  }

  // waiters
  // 错误队列同步收到 ENOENT，已取得副本的等待者另行排队，尚在重新发现的仍挂在原对象上。
  finish_contexts(g_ceph_context, error, -ENOENT);  // finish errors directly
  mds->queue_waiters(finished);
}



// ----------------------------
// REPLICAS


// 登记目标端分片副本，把新代次随分片基础状态一起编码。
void MDCache::encode_replica_dir(CDir *dir, mds_rank_t to, bufferlist& bl)
{
  ENCODE_START(1, 1, bl);
  dirfrag_t df = dir->dirfrag();
  encode(df, bl);
  // 每次登记都把副本代次交给接收方，之后过期通知必须带回相同代次。
  __u32 nonce = dir->add_replica(to);
  encode(nonce, bl);
  dir->_encode_base(bl);
  ENCODE_FINISH(bl);
}

// 名称副本携带快照区间、远程目标及副本可用的锁状态。
void MDCache::encode_replica_dentry(CDentry *dn, mds_rank_t to, bufferlist& bl)
{
  ENCODE_START(2, 1, bl);
  encode(dn->get_name(), bl);
  encode(dn->last, bl);

  __u32 nonce = dn->add_replica(to);
  encode(nonce, bl);
  encode(dn->first, bl);
  encode(dn->linkage.remote_ino, bl);
  encode(dn->linkage.remote_d_type, bl);
  // 目录项副本还需要锁状态，才能判断后续路径能否直接读取。
  dn->lock.encode_state_for_replica(bl);
  // 活跃前生成的目录项还需接收端执行恢复处理。
  bool need_recover = mds->get_state() < MDSMap::STATE_ACTIVE;
  encode(need_recover, bl);
  encode(dn->alternate_name, bl);
  ENCODE_FINISH(bl);
}

// 只有权威端可签发 inode 副本，基础数据按接收特性编码。
void MDCache::encode_replica_inode(CInode *in, mds_rank_t to, bufferlist& bl,
			      uint64_t features)
{
  ceph_assert(in->is_auth());

  ENCODE_START(2, 1, bl);
  encode(in->ino(), bl);  // bleh, minor assymetry here
  encode(in->last, bl);

  __u32 nonce = in->add_replica(to);
  encode(nonce, bl);

  in->_encode_base(bl, features);
  // 依据权威端恢复阶段编码锁状态，供副本决定如何重建。
  in->_encode_locks_state_for_replica(bl, mds->get_state() < MDSMap::STATE_ACTIVE);

  __u32 state = in->state;
  encode(state, bl);

  ENCODE_FINISH(bl);
}

// 依据真实分片号更新已有副本或扩展本地分片树。
void MDCache::decode_replica_dir(CDir *&dir, bufferlist::const_iterator& p, CInode *diri, mds_rank_t from,
			       MDSContext::vec& finished)
{
  DECODE_START(1, p);
  dirfrag_t df;
  decode(df, p);

  ceph_assert(diri->ino() == df.ino);

  // add it (_replica_)
  dir = diri->get_dirfrag(df.frag);

  if (dir) {
    // had replica. update w/ new nonce.
    __u32 nonce;
    decode(nonce, p);
    dir->set_replica_nonce(nonce);
    dir->_decode_base(p);
    dout(7) << __func__ << " had " << *dir << " nonce " << dir->replica_nonce << dendl;
  } else {
    // force frag to leaf in the diri tree
    if (!diri->dirfragtree.is_leaf(df.frag)) {
      dout(7) << __func__ << " forcing frag " << df.frag << " to leaf in the fragtree "
	      << diri->dirfragtree << dendl;
      diri->dirfragtree.force_to_leaf(g_ceph_context, df.frag);
    }
    // add replica.
    dir = diri->add_dirfrag( new CDir(diri, df.frag, this, false) );
    __u32 nonce;
    decode(nonce, p);
    dir->set_replica_nonce(nonce);
    dir->_decode_base(p);
    // is this a dir_auth delegation boundary?
    // 分片来自不同权威范围时单独建立子树归属。
    if (from != diri->authority().first ||
	diri->is_ambiguous_auth() ||
	diri->is_base())
      adjust_subtree_auth(dir, from);
    
    dout(7) << __func__ << " added " << *dir << " nonce " << dir->replica_nonce << dendl;
    // get waiters
    diri->take_dir_waiting(df.frag, finished);
  }
  DECODE_FINISH(p);
}

// 按名称和结束快照识别副本，区分初次建立链接与刷新版本。
void MDCache::decode_replica_dentry(CDentry *&dn, bufferlist::const_iterator& p, CDir *dir, MDSContext::vec& finished)
{
  DECODE_START(3, p);
  string name;
  snapid_t last;
  decode(name, p);
  decode(last, p);

  dn = dir->lookup(name, last);
  
  // have it?
  bool is_new = false;
  if (dn) {
    is_new = false;
    dout(7) << __func__ << " had " << *dn << dendl;
  } else {
    is_new = true;
    dn = dir->add_null_dentry(name, 1 /* this will get updated below */, last);
    dout(7) << __func__ << " added " << *dn << dendl;
  }
  
  __u32 nonce;
  decode(nonce, p);
  dn->set_replica_nonce(nonce); 
  decode(dn->first, p);

  inodeno_t rino;
  unsigned char rdtype;
  decode(rino, p);
  decode(rdtype, p);
  dn->lock.decode_state(p, is_new);

  bool need_recover;
  decode(need_recover, p);

  mempool::mds_co::string alternate_name;
  // 旧版编码没有备用名称字段，必须按结构版本决定是否读取。
  if (struct_v >= 2) {
    decode(alternate_name, p);
  }

  if (is_new) {
    dn->set_alternate_name(std::move(alternate_name));
    if (rino)
      dir->link_remote_inode(dn, rino, rdtype);
    if (need_recover)
      dn->lock.mark_need_recover();
  } else {
    ceph_assert(dn->alternate_name == alternate_name);
  }

  dir->take_dentry_waiting(name, dn->first, dn->last, finished);
  DECODE_FINISH(p);
}

// 将副本内容填入对应版本的 inode，并在提供目录项时恢复主链接。
void MDCache::decode_replica_inode(CInode *&in, bufferlist::const_iterator& p, CDentry *dn, MDSContext::vec& finished)
{
  DECODE_START(2, p);
  inodeno_t ino;
  snapid_t last;
  __u32 nonce;
  decode(ino, p);
  decode(last, p);
  decode(nonce, p);
  in = get_inode(ino, last);
  if (!in) {
    in = new CInode(this, false, 2, last);
    in->set_replica_nonce(nonce);
    in->_decode_base(p);
    in->_decode_locks_state_for_replica(p, true);
    add_inode(in);
    if (in->ino() == CEPH_INO_ROOT)
      in->inode_auth.first = 0;
    else if (in->is_mdsdir())
      in->inode_auth.first = in->ino() - MDS_INO_MDSDIR_OFFSET;
    dout(10) << __func__ << " added " << *in << dendl;
    if (dn) {
      ceph_assert(dn->get_linkage()->is_null());
      dn->dir->link_primary_inode(dn, in);
    }
  } else {
    in->set_replica_nonce(nonce);
    in->_decode_base(p);
    in->_decode_locks_state_for_replica(p, false);
    dout(10) << __func__ << " had " << *in << dendl;
  }

  if (dn) {
    if (!dn->get_linkage()->is_primary() || dn->get_linkage()->get_inode() != in)
      dout(10) << __func__ << " different linkage in dentry " << *dn << dendl;
  }

  if (struct_v >= 2) {
    __u32 s;
    decode(s, p);
    s &= CInode::MASK_STATE_REPLICATED;
    // 随副本恢复随机临时固定策略，避免本地迁移判断丢失依据。
    if (s & CInode::STATE_RANDEPHEMERALPIN) {
      dout(10) << "replica inode is random ephemeral pinned" << dendl;
      in->set_ephemeral_pin(false, true);
    }
  }

  DECODE_FINISH(p); 
}

 
// 从私有目录开始顺序编码暂存路径，让对端能重建完整父链。
void MDCache::encode_replica_stray(CDentry *straydn, mds_rank_t who, bufferlist& bl)
{
  ceph_assert(straydn->get_num_auth_pins());
  ENCODE_START(2, 1, bl);
  uint64_t features = mds->mdsmap->get_up_features();
  encode_replica_inode(get_myin(), who, bl, features);
  encode_replica_dir(straydn->get_dir()->inode->get_parent_dn()->get_dir(), who, bl);
  encode_replica_dentry(straydn->get_dir()->inode->get_parent_dn(), who, bl);
  encode_replica_inode(straydn->get_dir()->inode, who, bl, features);
  encode_replica_dir(straydn->get_dir(), who, bl);
  encode_replica_dentry(straydn, who, bl);
  // 投影链接已经指向目标时才附加末端 inode。
  if (!straydn->get_projected_linkage()->is_null()) {
    encode_replica_inode(straydn->get_projected_linkage()->get_inode(), who, bl, features);
  }
  ENCODE_FINISH(bl);
}
   
// 按发送顺序逐层还原暂存路径，全部挂接后再唤醒路径等待者。
void MDCache::decode_replica_stray(CDentry *&straydn, CInode **in, const bufferlist &bl, mds_rank_t from)
{
  MDSContext::vec finished;
  auto p = bl.cbegin();

  DECODE_START(2, p);
  CInode *mdsin = nullptr;
  decode_replica_inode(mdsin, p, NULL, finished);
  CDir *mdsdir = nullptr;
  decode_replica_dir(mdsdir, p, mdsin, from, finished);
  CDentry *straydirdn = nullptr; 
  decode_replica_dentry(straydirdn, p, mdsdir, finished);
  CInode *strayin = nullptr;
  decode_replica_inode(strayin, p, straydirdn, finished);
  CDir *straydir = nullptr;
  decode_replica_dir(straydir, p, strayin, from, finished);

  decode_replica_dentry(straydn, p, straydir, finished);
  if (struct_v >= 2 && in) {
    decode_replica_inode(*in, p, straydn, finished);
  }
  // 暂存对象的各级链接都已处理后再统一调度等待者。
  if (!finished.empty())
    mds->queue_waiters(finished);
  DECODE_FINISH(p);
}


// 根据广播范围或现有副本集合选择目录复制策略的接收者。
int MDCache::send_dir_updates(CDir *dir, bool bcast)
{
  // this is an FYI, re: replication

  set<mds_rank_t> who;
  if (bcast) {
    set<mds_rank_t> mds_set;
    mds->get_mds_map()->get_active_mds_set(mds_set);

    set<mds_rank_t> replica_set;
    for (const auto &p : dir->get_replicas()) {
      replica_set.insert(p.first);
    }

    std::set_difference(mds_set.begin(), mds_set.end(),
                        replica_set.begin(), replica_set.end(),
                        std::inserter(who, who.end()));
  } else {
    for (const auto &p : dir->get_replicas()) {
      who.insert(p.first);
    }
  }
  
  dout(7) << "sending dir_update on " << *dir << " bcast " << bcast << " to " << who << dendl;

  filepath path;
  dir->inode->make_path(path);

  std::set<int32_t> dir_rep_set;
  for (const auto &r : dir->dir_rep_by) {
    dir_rep_set.insert(r);
  }

  mds_rank_t whoami = mds->get_nodeid();
  for (auto it = who.begin();
       it != who.end();
       ++it) {
    if (*it == whoami) continue;
    //if (*it == except) continue;
    dout(7) << "sending dir_update on " << *dir << " to " << *it << dendl;

    logger->inc(l_mdc_dir_update);
    mds->send_message_mds(make_message<MDirUpdate>(mds->get_nodeid(), dir->dirfrag(), dir->dir_rep, dir_rep_set, path, bcast), *it);
  }

  return 0;
}

// 找不到目标分片时按消息要求尝试发现，避免反复触发同一次发现。
void MDCache::handle_dir_update(const cref_t<MDirUpdate> &m)
{
  dirfrag_t df = m->get_dirfrag();
  CDir *dir = get_dirfrag(df);
  logger->inc(l_mdc_dir_update_receipt);
  if (!dir) {
    dout(5) << "dir_update on " << df << ", don't have it" << dendl;

    // discover it?
    if (m->should_discover()) {
      // only try once! 
      // this is key to avoid a fragtree update race, among other things.
      m->inc_tried_discover();
      vector<CDentry*> trace;
      CInode *in;
      filepath path = m->get_path();
      dout(5) << "trying discover on dir_update for " << path << dendl;
      logger->inc(l_mdc_dir_try_discover);
      CF_MDS_RetryMessageFactory cf(mds, m);
      MDRequestRef null_ref;
      int r = path_traverse(null_ref, cf, path, MDS_TRAVERSE_DISCOVER, &trace, &in);
      if (r > 0)
        return;
      if (r == 0 &&
	  in->ino() == df.ino &&
	  in->get_approx_dirfrag(df.frag) == NULL) {
	// 路径已取得而叶分片缺失时单独打开分片，再重放更新消息。
	open_remote_dirfrag(in, df.frag, new C_MDS_RetryMessage(mds, m));
	return;
      }
    }

    return;
  }

  if (!m->has_tried_discover()) {
    // Update if it already exists. Othwerwise it got updated by discover reply.
    dout(5) << "dir_update on " << *dir << dendl;
    dir->dir_rep = m->get_dir_rep();
    dir->dir_rep_by.clear();
    for (const auto &e : m->get_dir_rep_by()) {
      dir->dir_rep_by.insert(e);
    }
  }
}





// LINK

// 远程名称只需传输目标编号和目录项类型。
void MDCache::encode_remote_dentry_link(CDentry::linkage_t *dnl, bufferlist& bl)
{
  ENCODE_START(1, 1, bl);
  inodeno_t ino = dnl->get_remote_ino();
  encode(ino, bl);
  __u8 d_type = dnl->get_remote_d_type();
  encode(d_type, bl);
  ENCODE_FINISH(bl);
}

// 解出远程目标标识后把空槽位转换为远程链接。
void MDCache::decode_remote_dentry_link(CDir *dir, CDentry *dn, bufferlist::const_iterator& p)
{
  DECODE_START(2, p);
  inodeno_t ino;
  __u8 d_type;
  decode(ino, p);
  decode(d_type, p);
  dout(10) << __func__ << "  remote " << ino << " " << d_type << dendl;
  dir->link_remote_inode(dn, ino, d_type);
  DECODE_FINISH(p);
}

// 向未参与见证的副本发送新链接，按主链接或远程链接选择负载。
void MDCache::send_dentry_link(CDentry *dn, const MDRequestRef& mdr)
{
  dout(7) << __func__ << " " << *dn << dendl;

  CDir *subtree = get_subtree_root(dn->get_dir());
  for (const auto &p : dn->get_replicas()) {
    // don't tell (rename) witnesses; they already know
    // 见证端已经参与此次变更，无需再应用一次普通链接通知。
    if (mdr.get() && mdr->more()->witnessed.count(p.first)) {
      dout(20) << __func__ << " witnesses already know, skip notifying replica for the dentry " << *dn << dendl;
      continue;
    }
    if (mds->mdsmap->get_state(p.first) < MDSMap::STATE_REJOIN ||
	(mds->mdsmap->get_state(p.first) == MDSMap::STATE_REJOIN &&
	 rejoin_gather.count(p.first))) {
      dout(20) << __func__ << " mds is not ready, skip notifying replica for the dentry " << *dn << dendl;
      continue;
    }
    CDentry::linkage_t *dnl = dn->get_linkage();
    auto m = make_message<MDentryLink>(subtree->dirfrag(), dn->get_dir()->dirfrag(), dn->get_name(), dnl->is_primary());
    if (dnl->is_primary()) {
      dout(10) << __func__ << "  primary " << *dnl->get_inode() << dendl;
      encode_replica_inode(dnl->get_inode(), p.first, m->bl,
		      mds->mdsmap->get_up_features());
    } else if (dnl->is_remote()) {
      encode_remote_dentry_link(dnl, m->bl);
    } else
      ceph_abort();   // aie, bad caller!
    mds->send_message_mds(m, p.first);
  }
}

// 仅在仍保有对应空目录项副本时应用链接通知。
void MDCache::handle_dentry_link(const cref_t<MDentryLink> &m)
{
  CDentry *dn = NULL;
  CDir *dir = get_dirfrag(m->get_dirfrag());
  if (!dir) {
    dout(7) << __func__ << " don't have dirfrag " << m->get_dirfrag() << dendl;
  } else {
    dn = dir->lookup(m->get_dn());
    if (!dn) {
      dout(7) << __func__ << " don't have dentry " << *dir << " dn " << m->get_dn() << dendl;
    } else {
      dout(7) << __func__ << " on " << *dn << dendl;
      CDentry::linkage_t *dnl = dn->get_linkage();

      ceph_assert(!dn->is_auth());
      ceph_assert(dnl->is_null());
    }
  }

  auto p = m->bl.cbegin();
  MDSContext::vec finished;
  if (dn) {
    // 主链接随消息还原 inode，远程链接仅恢复目标描述。
    if (m->get_is_primary()) {
      // primary link.
      CInode *in = nullptr;
      decode_replica_inode(in, p, dn, finished);
    } else {
      // remote link, easy enough.
      decode_remote_dentry_link(dir, dn, p);
    }
  } else {
    ceph_abort();
  }

  if (!finished.empty())
    mds->queue_waiters(finished);

  return;
}


// UNLINK

// 向需要更新的副本发送断链消息，必要时附上暂存位置。
void MDCache::send_dentry_unlink(CDentry *dn, CDentry *straydn, const MDRequestRef& mdr)
{
  dout(10) << __func__ << " " << *dn << dendl;
  // share unlink news with replicas
  set<mds_rank_t> replicas;
  dn->list_replicas(replicas);
  bufferlist snapbl;
  if (straydn) {
    straydn->list_replicas(replicas);
    CInode *strayin = straydn->get_linkage()->get_inode();
    strayin->encode_snap_blob(snapbl);
  }
  for (auto it = replicas.begin();
       it != replicas.end();
       ++it) {
    // don't tell (rmdir) witnesses; they already know
    if (mdr.get() && mdr->more()->witnessed.count(*it)) {
      dout(20) << __func__ << " witnesses already know, skip notifying replica for the dentry " << *dn << dendl;
      continue;
    }

    if (mds->mdsmap->get_state(*it) < MDSMap::STATE_REJOIN ||
	(mds->mdsmap->get_state(*it) == MDSMap::STATE_REJOIN &&
	 rejoin_gather.count(*it))) {
      dout(20) << __func__ << " mds is not ready, skip notifying replica for the dentry " << *dn << dendl;
      continue;
    }

    auto unlink = make_message<MDentryUnlink>(dn->get_dir()->dirfrag(), dn->get_name());
    if (straydn) {
      encode_replica_stray(straydn, *it, unlink->straybl);
      unlink->snapbl = snapbl;
    }
    mds->send_message_mds(unlink, *it);
  }
}

// 接收断链时先还原随消息提供的暂存路径，再检查旧名称是否仍在。
void MDCache::handle_dentry_unlink(const cref_t<MDentryUnlink> &m)
{
  // straydn
  CDentry *straydn = nullptr;
  CInode *strayin = nullptr;
  if (m->straybl.length())
    decode_replica_stray(straydn, &strayin, m->straybl, mds_rank_t(m->get_source().num()));

  CDir *dir = get_dirfrag(m->get_dirfrag());
  if (!dir) {
    dout(7) << __func__ << " don't have dirfrag " << m->get_dirfrag() << dendl;
  } else {
    CDentry *dn = dir->lookup(m->get_dn());
    if (!dn) {
      dout(7) << __func__ << " don't have dentry " << *dir << " dn " << m->get_dn() << dendl;
    } else {
      dout(7) << __func__ << " on " << *dn << dendl;
      CDentry::linkage_t *dnl = dn->get_linkage();

      // open inode?
      if (dnl->is_primary()) {
	CInode *in = dnl->get_inode();
	dn->dir->unlink_inode(dn);
	// 原主链接目标需要转挂到暂存目录，保留对象身份。
	ceph_assert(straydn);
	straydn->dir->link_primary_inode(straydn, in);

	// in->first is lazily updated on replica; drag it forward so
	// that we always keep it in sync with the dnq
	ceph_assert(straydn->first >= in->first);
	in->first = straydn->first;

	// update subtree map?
	if (in->is_dir()) 
	  // 目录改挂后按新父链重算子树边界，此处没有本地改名投影需要出队。
	  adjust_subtree_after_rename(in, dir, false);

	if (m->snapbl.length()) {
	  bool hadrealm = (in->snaprealm ? true : false);
	  in->decode_snap_blob(m->snapbl);
	  ceph_assert(in->snaprealm);
	  if (!hadrealm)
	    do_realm_invalidate_and_update_notify(in, CEPH_SNAP_OP_SPLIT, false);
	}

	// send caps to auth (if we're not already)
	if (in->is_any_caps() &&
	    !in->state_test(CInode::STATE_EXPORTINGCAPS))
	  migrator->export_caps(in);
	
	straydn = NULL;
      } else {
	ceph_assert(!straydn);
	ceph_assert(dnl->is_remote());
	dn->dir->unlink_inode(dn);
      }
      ceph_assert(dnl->is_null());
    }
  }

  // race with trim_dentry()
  // 旧名称已经淘汰时清掉无用的暂存空项，并通知对应权威端。
  if (straydn) {
    ceph_assert(straydn->get_num_ref() == 0);
    ceph_assert(straydn->get_linkage()->is_null());
    expiremap ex;
    trim_dentry(straydn, ex);
    send_expire_messages(ex);
  }
}






// ===================================================================



// ===================================================================
// FRAGMENT


/** 
 * adjust_dir_fragments -- adjust fragmentation for a directory
 *
 * @param diri directory inode
 * @param basefrag base fragment
 * @param bits bit adjustment.  positive for split, negative for merge.
 */
// 收集指定范围下的当前分片后，统一执行分裂或合并。
void MDCache::adjust_dir_fragments(CInode *diri, frag_t basefrag, int bits,
				   std::vector<CDir*>* resultfrags,
				   MDSContext::vec& waiters,
				   bool replay)
{
  dout(10) << "adjust_dir_fragments " << basefrag << " " << bits 
	   << " on " << *diri << dendl;

  auto&& p = diri->get_dirfrags_under(basefrag);

  adjust_dir_fragments(diri, p.second, basefrag, bits, resultfrags, waiters, replay);
}

// 强制建立指定粒度的分片，必要时先分裂祖先或合并现有子片。
CDir *MDCache::force_dir_fragment(CInode *diri, frag_t fg, bool replay)
{
  CDir *dir = diri->get_dirfrag(fg);
  if (dir)
    return dir;

  dout(10) << "force_dir_fragment " << fg << " on " << *diri << dendl;

  std::vector<CDir*> src, result;
  MDSContext::vec waiters;

  // split a parent?
  frag_t parent = diri->dirfragtree.get_branch_or_leaf(fg);
  while (1) {
    CDir *pdir = diri->get_dirfrag(parent);
    // 从已打开的上层分片切出目标，随后重新检查目标是否出现。
    if (pdir) {
      int split = fg.bits() - parent.bits();
      dout(10) << " splitting parent by " << split << " " << *pdir << dendl;
      src.push_back(pdir);
      adjust_dir_fragments(diri, src, parent, split, &result, waiters, replay);
      dir = diri->get_dirfrag(fg);
      if (dir) {
	dout(10) << "force_dir_fragment result " << *dir << dendl;
	break;
      }
    }
    if (parent == frag_t())
      break;
    frag_t last = parent;
    parent = parent.parent();
    dout(10) << " " << last << " parent is " << parent << dendl;
  }

  if (!dir) {
    // hoover up things under fg?
    {
      auto&& p = diri->get_dirfrags_under(fg);
      src.insert(std::end(src), std::cbegin(p.second), std::cend(p.second));
    }
    if (src.empty()) {
      dout(10) << "force_dir_fragment no frags under " << fg << dendl;
    } else {
      dout(10) << " will combine frags under " << fg << ": " << src << dendl;
      adjust_dir_fragments(diri, src, fg, 0, &result, waiters, replay);
      dir = result.front();
      dout(10) << "force_dir_fragment result " << *dir << dendl;
    }
  }
  // 重放阶段不在这里唤醒普通访问请求。
  if (!replay)
    mds->queue_waiters(waiters);
  return dir;
}

// 同步修改分片树、目录项归属和子树边界表。
void MDCache::adjust_dir_fragments(CInode *diri,
				   const std::vector<CDir*>& srcfrags,
				   frag_t basefrag, int bits,
				   std::vector<CDir*>* resultfrags,
				   MDSContext::vec& waiters,
				   bool replay)
{
  dout(10) << "adjust_dir_fragments " << basefrag << " bits " << bits
	   << " srcfrags " << srcfrags
	   << " on " << *diri << dendl;

  // adjust fragtree
  // yuck.  we may have discovered the inode while it was being fragmented.
  if (!diri->dirfragtree.is_leaf(basefrag))
    diri->dirfragtree.force_to_leaf(g_ceph_context, basefrag);

  if (bits > 0)
    diri->dirfragtree.split(basefrag, bits);
  dout(10) << " new fragtree is " << diri->dirfragtree << dendl;

  // 即使没有打开的源分片，也可能已经完成分片树本身的调整。
  if (srcfrags.empty())
    return;

  // split
  CDir *parent_dir = diri->get_parent_dir();
  CDir *parent_subtree = 0;
  if (parent_dir)
    parent_subtree = get_subtree_root(parent_dir);

  ceph_assert(srcfrags.size() >= 1);
  if (bits > 0) {
    // SPLIT
    // 分裂只有一个源分片，所有新叶都从它继承目录内容。
    ceph_assert(srcfrags.size() == 1);
    CDir *dir = srcfrags.front();

    dir->split(bits, resultfrags, waiters, replay);

    // did i change the subtree map?
    // 独立子树分裂时，下界也必须按新的父分片重新分配。
    if (dir->is_subtree_root()) {
      // new frags are now separate subtrees
      for (const auto& dir : *resultfrags) {
	subtrees[dir].clear();   // new frag is now its own subtree
      }
      
      // was i a bound?
      if (parent_subtree) {
	ceph_assert(subtrees[parent_subtree].count(dir));
	subtrees[parent_subtree].erase(dir);
	for (const auto& dir : *resultfrags) {
	  ceph_assert(dir->is_subtree_root());
	  subtrees[parent_subtree].insert(dir);
	}
      }
      
      // adjust my bounds.
      set<CDir*> bounds;
      bounds.swap(subtrees[dir]);
      subtrees.erase(dir);
      for (auto p = bounds.begin();
	   p != bounds.end();
	   ++p) {
	CDir *frag = get_subtree_root((*p)->get_parent_dir());
	subtrees[frag].insert(*p);
      }

      show_subtrees(10);
    }
    
    diri->close_dirfrag(dir->get_frag());
    
  } else {
    // MERGE

    // are my constituent bits subtrees?  if so, i will be too.
    // (it's all or none, actually.)
    bool any_subtree = false, any_non_subtree = false;
    for (const auto& dir : srcfrags) {
      if (dir->is_subtree_root())
	any_subtree = true;
      else
	any_non_subtree = true;
    }
    // 合并前各源分片必须具有一致的子树根身份。
    ceph_assert(!any_subtree || !any_non_subtree);

    set<CDir*> new_bounds;
    if (any_subtree)  {
      for (const auto& dir : srcfrags) {
	// this simplifies the code that find subtrees underneath the dirfrag
	if (!dir->is_subtree_root()) {
	  dir->state_set(CDir::STATE_AUXSUBTREE);
	  adjust_subtree_auth(dir, mds->get_nodeid());
	}
      }

      for (const auto& dir : srcfrags) {
	ceph_assert(dir->is_subtree_root());
	dout(10) << " taking srcfrag subtree bounds from " << *dir << dendl;
	auto q = subtrees.find(dir);
	auto r = q->second.begin();
	while (r != subtrees[dir].end()) {
	  new_bounds.insert(*r);
	  r = subtrees[dir].erase(r);
	}
	subtrees.erase(q);

	// remove myself as my parent's bound
	if (parent_subtree)
	  subtrees[parent_subtree].erase(dir);
      }
    }
    
    // merge
    CDir *f = new CDir(diri, basefrag, this, srcfrags.front()->is_auth());
    f->merge(srcfrags, waiters, replay);

    // 合并后用新根替换父树中的多个旧边界。
    if (any_subtree) {
      ceph_assert(f->is_subtree_root());
      subtrees[f].swap(new_bounds);
      if (parent_subtree)
	subtrees[parent_subtree].insert(f);
      
      show_subtrees(10);
    }

    resultfrags->push_back(f);
  }
}


// 全部分片冻结完成后将结果交回原内部请求。
class C_MDC_FragmentFrozen : public MDSInternalContext {
  // 冻结完成后通过原缓存核对当前分片操作。
  MDCache *mdcache;
  // 保留请求身份，防止迟到的冻结结果推进另一轮分片。
  MDRequestRef mdr;
public:
  C_MDC_FragmentFrozen(MDCache *m, const MDRequestRef& r) :
    MDSInternalContext(m->mds), mdcache(m), mdr(r) {}
  void finish(int r) override {
    mdcache->fragment_frozen(mdr, r);
  }
};

// 分片变更要求集群可写且归属稳定，所有源分片都必须允许调整。
bool MDCache::can_fragment(CInode *diri, const std::vector<CDir*>& dirs)
{
  if (is_readonly()) {
    dout(7) << "can_fragment: read-only FS, no fragmenting for now" << dendl;
    return false;
  }
  if (mds->is_cluster_degraded()) {
    dout(7) << "can_fragment: cluster degraded, no fragmenting for now" << dendl;
    return false;
  }
  // 暂存目录下的待清对象不再安排分裂或合并。
  if (diri->get_parent_dir() &&
      diri->get_parent_dir()->get_inode()->is_stray()) {
    dout(7) << "can_fragment: i won't merge|split anything in stray" << dendl;
    return false;
  }
  // 私有元数据目录和内部保留目录维持既定布局。
  if (diri->is_mdsdir() || diri->ino() == CEPH_INO_CEPH) {
    dout(7) << "can_fragment: i won't fragment mdsdir or .ceph" << dendl;
    return false;
  }
  // 静默目录不能在递归操作期间改变分片结构。
  if (diri->is_quiesced()) {
    dout(7) << "can_fragment: directory inode is quiesced" << dendl;
    return false;
  }
  if (diri->ino() == CEPH_INO_ROOT) {
    dout(7) << "can_fragment: i won't fragment root direcory" << dendl;
    return false;
  }

  for (const auto& dir : dirs) {
    // 逐片排除正在校验、已参与切分、非权威、损坏或冻结的源。
    if (dir->scrub_is_in_progress()) {
      dout(7) << "can_fragment: scrub in progress " << *dir << dendl;
      return false;
    }

    if (dir->state_test(CDir::STATE_FRAGMENTING)) {
      dout(7) << "can_fragment: already fragmenting " << *dir << dendl;
      return false;
    }
    if (!dir->is_auth()) {
      dout(7) << "can_fragment: not auth on " << *dir << dendl;
      return false;
    }
    if (dir->is_bad()) {
      dout(7) << "can_fragment: bad dirfrag " << *dir << dendl;
      return false;
    }
    if (dir->is_frozen() ||
	dir->is_freezing()) {
      dout(7) << "can_fragment: can't merge, freezing|frozen.  wait for other exports to finish first." << dendl;
      return false;
    }
  }

  return true;
}

// 为单个叶分片登记分裂请求，先冻结再准备目录项。
void MDCache::split_dir(CDir *dir, int bits)
{
  dout(7) << __func__ << " " << *dir << " bits " << bits << dendl;
  ceph_assert(dir->is_auth());
  CInode *diri = dir->inode;

  std::vector<CDir*> dirs;
  dirs.push_back(dir);

  if (!can_fragment(diri, dirs)) {
    dout(7) << __func__ << " cannot fragment right now, dropping" << dendl;
    return;
  }

  // 分片前缀总位数不能超过二十四位。
  if (dir->frag.bits() + bits > 24) {
    dout(7) << __func__ << " frag bits > 24, dropping" << dendl;
    return;
  }

  MDRequestRef mdr = request_start_internal(CEPH_MDS_OP_FRAGMENTDIR);
  mdr->more()->fragment_base = dir->dirfrag();

  ceph_assert(fragments.count(dir->dirfrag()) == 0);
  fragment_info_t& info = fragments[dir->dirfrag()];
  info.mdr = mdr;
  info.dirs.push_back(dir);
  info.bits = bits;
  info.last_cum_auth_pins_change = ceph_clock_now();

  fragment_freeze_dirs(dirs);
  // initial mark+complete pass
  fragment_mark_and_complete(mdr);
}

// 合并要求整个目标范围的叶分片均已取得，且目标本身尚非叶子。
void MDCache::merge_dir(CInode *diri, frag_t frag)
{
  dout(7) << "merge_dir to " << frag << " on " << *diri << dendl;

  auto&& [all, dirs] = diri->get_dirfrags_under(frag);
  if (!all) {
    dout(7) << "don't have all frags under " << frag << " for " << *diri << dendl;
    return;
  }

  if (diri->dirfragtree.is_leaf(frag)) {
    dout(10) << " " << frag << " already a leaf for " << *diri << dendl;
    return;
  }

  if (!can_fragment(diri, dirs))
    return;

  CDir *first = dirs.front();
  int bits = first->get_frag().bits() - frag.bits();
  dout(10) << " we are merging by " << bits << " bits" << dendl;

  dirfrag_t basedirfrag(diri->ino(), frag);
  MDRequestRef mdr = request_start_internal(CEPH_MDS_OP_FRAGMENTDIR);
  mdr->more()->fragment_base = basedirfrag;

  ceph_assert(fragments.count(basedirfrag) == 0);
  fragment_info_t& info = fragments[basedirfrag];
  info.mdr = mdr;
  info.dirs = dirs;
  info.bits = -bits;
  info.last_cum_auth_pins_change = ceph_clock_now();

  fragment_freeze_dirs(dirs);
  // initial mark+complete pass
  fragment_mark_and_complete(mdr);
}

// 启动目录冻结，先额外固定权威，等目录项全部标记后再放行冻结。
void MDCache::fragment_freeze_dirs(const std::vector<CDir*>& dirs)
{
  ceph_assert(kill_dirfrag_at != dirfrag_killpoint::FRAGMENT_FREEZE);
  bool any_subtree = false, any_non_subtree = false;
  for (const auto& dir : dirs) {
    dir->auth_pin(dir);  // until we mark and complete them
    dir->state_set(CDir::STATE_FRAGMENTING);
    dir->freeze_dir();
    ceph_assert(dir->is_freezing_dir());

    if (dir->is_subtree_root())
      any_subtree = true;
    else
      any_non_subtree = true;
  }

  // 混合普通分片和辅助子树时先把边界身份统一，便于同批合并。
  if (any_subtree && any_non_subtree) {
    // either all dirfrags are subtree roots or all are not.
    for (const auto& dir : dirs) {
      if (dir->is_subtree_root()) {
	ceph_assert(dir->state_test(CDir::STATE_AUXSUBTREE));
      } else {
	dir->state_set(CDir::STATE_AUXSUBTREE);
	adjust_subtree_auth(dir, mds->get_nodeid());
      }
    }
  }
}

// 读取或创建完成后重新检查整批分片的准备状态。
class C_MDC_FragmentMarking : public MDCacheContext {
  // 持有原请求直到整批分片的读取或创建等待结束。
  MDRequestRef mdr;
public:
  C_MDC_FragmentMarking(MDCache *m, const MDRequestRef& r) : MDCacheContext(m), mdr(r) {}
  void finish(int r) override {
    mdcache->fragment_mark_and_complete(mdr);
  }
};

// 等源目录内容齐全后固定各目录项，再等待所有源分片冻结。
void MDCache::fragment_mark_and_complete(const MDRequestRef& mdr)
{
  dirfrag_t basedirfrag = mdr->more()->fragment_base;
  auto it = fragments.find(basedirfrag);
  // 迟到回调必须匹配原请求，不能推进同一位置后来发起的切分。
  if (it == fragments.end() || it->second.mdr != mdr) {
    dout(7) << "fragment_mark_and_complete " << basedirfrag << " must have aborted" << dendl;
    request_finish(mdr);
    return;
  }

  fragment_info_t& info = it->second;
  CInode *diri = info.dirs.front()->get_inode();
  dout(10) << "fragment_mark_and_complete " << info.dirs << " on " << *diri << dendl;

  MDSGatherBuilder gather(g_ceph_context);
  
  for (const auto& dir : info.dirs) {
    bool ready = true;
    if (!dir->is_complete()) {
      dout(15) << " fetching incomplete " << *dir << dendl;
      // 此时本请求已持有冻结前的固定，补读不能再等待普通固定条件。
      dir->fetch(gather.new_sub(), true);  // ignore authpinnability
      ready = false;
    } else if (dir->get_frag() == frag_t()) {
      // The COMPLETE flag gets lost if we fragment a new dirfrag, then rollback
      // the operation. To avoid CDir::fetch() complaining about missing object,
      // we commit new dirfrag first.
      // 新分片正在创建或尚未提交时先等待其原始存储状态稳定。
      if (dir->state_test(CDir::STATE_CREATING)) {
	dout(15) << " waiting until new dir gets journaled " << *dir << dendl;
	dir->add_waiter(CDir::WAIT_CREATED, gather.new_sub());
	ready = false;
      } else if (dir->is_new()) {
	dout(15) << " committing new " << *dir << dendl;
	ceph_assert(dir->is_dirty());
	dir->commit(0, gather.new_sub(), true);
	ready = false;
      }
    }
    if (!ready)
      continue;

    // 重入时只为尚未标记的分片增加目录项引用。
    if (!dir->state_test(CDir::STATE_DNPINNEDFRAG)) {
      dout(15) << " marking " << *dir << dendl;
      for (auto &p : dir->items) {
	CDentry *dn = p.second;
	dn->get(CDentry::PIN_FRAGMENTING);
	ceph_assert(!dn->state_test(CDentry::STATE_FRAGMENTING));
	dn->state_set(CDentry::STATE_FRAGMENTING);
      }
      dir->state_set(CDir::STATE_DNPINNEDFRAG);
      // 目录项固定接管保护后解除临时权威固定，让冻结得以完成。
      dir->auth_unpin(dir);
    } else {
      dout(15) << " already marked " << *dir << dendl;
    }
  }
  if (gather.has_subs()) {
    gather.set_finisher(new C_MDC_FragmentMarking(this, mdr));
    gather.activate();
    return;
  }

  for (const auto& dir : info.dirs) {
    // 只对仍在冻结的分片登记等待，最后一片完成才继续。
    if (!dir->is_frozen_dir()) {
      ceph_assert(dir->is_freezing_dir());
      dir->add_waiter(CDir::WAIT_FROZEN, gather.new_sub());
    }
  }
  if (gather.has_subs()) {
    gather.set_finisher(new C_MDC_FragmentFrozen(this, mdr));
    gather.activate();
    // flush log so that request auth_pins are retired
    mds->mdlog->flush();
    return;
  }

  fragment_frozen(mdr, 0);
}

// 取消时根据是否已固定目录项，分别归还目录项引用或初始权威固定。
void MDCache::fragment_unmark_unfreeze_dirs(const std::vector<CDir*>& dirs)
{
  dout(10) << "fragment_unmark_unfreeze_dirs " << dirs << dendl;
  for (const auto& dir : dirs) {
    dout(10) << " frag " << *dir << dendl;

    ceph_assert(dir->state_test(CDir::STATE_FRAGMENTING));
    dir->state_clear(CDir::STATE_FRAGMENTING);

    if (dir->state_test(CDir::STATE_DNPINNEDFRAG)) {
      dir->state_clear(CDir::STATE_DNPINNEDFRAG);

      for (auto &p : dir->items) {
	CDentry *dn = p.second;
	ceph_assert(dn->state_test(CDentry::STATE_FRAGMENTING));
	dn->state_clear(CDentry::STATE_FRAGMENTING);
	dn->put(CDentry::PIN_FRAGMENTING);
      }
    } else {
      dir->auth_unpin(dir);
    }

    dir->unfreeze_dir();
  }
}

// 通过包含当前叶子的基分片找到整批操作的冻结进度。
bool MDCache::fragment_are_all_frozen(CDir *dir)
{
  ceph_assert(dir->is_frozen_dir());
  for (auto p = fragments.lower_bound(dirfrag_t(dir->ino(), 0));
       p != fragments.end() && p->first.ino == dir->ino();
       ++p) {
    if (p->first.frag.contains(dir->get_frag()))
      return p->second.all_frozen;
  }
  ceph_abort();
  return false;
}

// 将远端等待计入所属分片操作，用于判断冻结是否可能相互阻塞。
void MDCache::fragment_freeze_inc_num_waiters(CDir *dir)
{
  for (auto p = fragments.lower_bound(dirfrag_t(dir->ino(), 0));
       p != fragments.end() && p->first.ino == dir->ino();
       ++p) {
    if (p->first.frag.contains(dir->get_frag())) {
      p->second.num_remote_waiters++;
      return;
    }
  }
  ceph_abort();
}

// 观察累计权威固定数是否长期不变，筛出需要打断的冻结操作。
void MDCache::find_stale_fragment_freeze()
{
  dout(10) << "find_stale_fragment_freeze" << dendl;
  // see comment in Migrator::find_stale_export_freeze()
  utime_t now = ceph_clock_now();
  utime_t cutoff = now;
  cutoff -= g_conf()->mds_freeze_tree_timeout;

  for (auto p = fragments.begin();
       p != fragments.end(); ) {
    dirfrag_t df = p->first;
    fragment_info_t& info = p->second;
    ++p;
    if (info.all_frozen)
      continue;
    CDir *dir;
    int total_auth_pins = 0;
    for (const auto& d : info.dirs) {
      dir = d;
      if (!dir->state_test(CDir::STATE_DNPINNEDFRAG)) {
	total_auth_pins = -1;
	break;
      }
      if (dir->is_frozen_dir())
	continue;
      total_auth_pins += dir->get_auth_pins() + dir->get_dir_auth_pins();
    }
    if (total_auth_pins < 0)
      continue;
    // 只要固定数发生变化就重新计算停滞时间。
    if (info.last_cum_auth_pins != total_auth_pins) {
      info.last_cum_auth_pins = total_auth_pins;
      info.last_cum_auth_pins_change = now;
      continue;
    }
    if (info.last_cum_auth_pins_change >= cutoff)
      continue;
    dir = info.dirs.front();
    // 达到时间门槛后还需检查远端等待或上层冻结依赖。
    if (info.num_remote_waiters > 0 ||
	(!dir->inode->is_root() && dir->get_parent_dir()->is_freezing())) {
      dout(10) << " cancel fragmenting " << df << " bit " << info.bits << dendl;
      std::vector<CDir*> dirs;
      info.dirs.swap(dirs);
      fragments.erase(df);
      fragment_unmark_unfreeze_dirs(dirs);
    }
  }
}

// 准备日志完成后转入新分片存储阶段。
class C_MDC_FragmentPrep : public MDCacheLogContext {
  // 通过请求中的基分片定位准备阶段生成的结果分片。
  MDRequestRef mdr;
public:
  C_MDC_FragmentPrep(MDCache *m, const MDRequestRef& r) : MDCacheLogContext(m),  mdr(r) {}
  void finish(int r) override {
    mdcache->_fragment_logged(mdr);
  }
};

// 汇聚所有结果分片的存储完成通知，再通知副本。
class C_MDC_FragmentStore : public MDCacheContext {
  // 保留分片请求，以便最后一次存储完成后继续通知副本。
  MDRequestRef mdr;
public:
  C_MDC_FragmentStore(MDCache *m, const MDRequestRef& r) : MDCacheContext(m), mdr(r) {}
  void finish(int r) override {
    mdcache->_fragment_stored(mdr);
  }
};

// 提交日志完成后按基分片找到应清除的旧对象。
class C_MDC_FragmentCommit : public MDCacheLogContext {
  // 提交完成时按原基分片查找尚未清理的旧对象。
  dirfrag_t basedirfrag;
  // 持有请求引用，使异步提交完成时仍能记录操作进度。
  MDRequestRef mdr;
public:
  C_MDC_FragmentCommit(MDCache *m, dirfrag_t df, const MDRequestRef& r) :
    MDCacheLogContext(m), basedirfrag(df), mdr(r) {}
  void finish(int r) override {
    mdcache->_fragment_committed(basedirfrag, mdr);
  }
};

// 旧对象已经不存在也视为清除完成，继续结束分片事务。
class C_IO_MDC_FragmentPurgeOld : public MDCacheIOContext {
  // 清除结束事件以调整前的基分片标识本次变更。
  dirfrag_t basedirfrag;
  // 保存前缀位数的变化方向，用于区分分裂与合并。
  int bits;
  // 重放补做清理时可以没有原始请求。
  MDRequestRef mdr;
public:
  C_IO_MDC_FragmentPurgeOld(MDCache *m, dirfrag_t f, int b,
			    const MDRequestRef& r) :
    MDCacheIOContext(m), basedirfrag(f), bits(b), mdr(r) {}
  void finish(int r) override {
    ceph_assert(r == 0 || r == -ENOENT);
    mdcache->_fragment_old_purged(basedirfrag, bits, mdr);
  }
  void print(ostream& out) const override {
    out << "fragment_purge_old(" << basedirfrag << ")";
  }
};

// 冻结回调先排除失败或过期请求，成功才进入分片取锁。
void MDCache::fragment_frozen(const MDRequestRef& mdr, int r)
{
  dirfrag_t basedirfrag = mdr->more()->fragment_base;
  auto it = fragments.find(basedirfrag);
  if (it == fragments.end() || it->second.mdr != mdr || r < 0) {
    dout(7) << "fragment_frozen " << basedirfrag << " must have aborted; rc=" << r << dendl;
    request_finish(mdr);
    return;
  }

  ceph_assert(r == 0);
  fragment_info_t& info = it->second;
  dout(10) << "fragment_frozen " << basedirfrag.frag << " by " << info.bits
	   << " on " << info.dirs.front()->get_inode() << dendl;

  info.all_frozen = true;
  dispatch_fragment_dir(mdr);
}

// 在分片已冻结的前提下取得目录分片树写锁并准备可恢复的变更。
void MDCache::dispatch_fragment_dir(const MDRequestRef& mdr, bool abort_if_freezing)
{
  dirfrag_t basedirfrag = mdr->more()->fragment_base;
  auto it = fragments.find(basedirfrag);
  if (it == fragments.end() || it->second.mdr != mdr) {
    dout(7) << __func__ << ": " << basedirfrag << " must have aborted" << dendl;
    request_finish(mdr);
    return;
  }

  fragment_info_t& info = it->second;
  CInode *diri = info.dirs.front()->get_inode();

  dout(10) << __func__ << ": " << basedirfrag << " all_frozen=" << info.all_frozen << " bits: " << info.bits
           << " on " << *diri << dendl;

  // 远端取锁失败时不能继续改树，转入统一中止路径。
  if (mdr->more()->peer_error)
    mdr->aborted = true;

  if (abort_if_freezing) {
    // 只打断尚未完成的冻结，全部冻结后不能再按准备阶段撤销。
    if (info.all_frozen) {
      dout(20) << __func__ << ": abort_if_freezing: too late, won't abort" << dendl;
      return;
    }
    dout(20) << __func__ << ": abort_if_freezing: will abort" << dendl;
    mdr->aborted = true;
  }

  if (!(mdr->locking_state & MutationImpl::ALL_LOCKED)) {
    /* We cannot afford blocking for quiesce with fragments frozen.
     * Otherwise, this can create deadlock where some quiesce_inode requests
     * (on inodes in the dirfrag) are blocked on a frozen cdir and the
     * fragment_dir request is blocked on the queiscelock for the directory
     * inode's quiescelock.
     */
    // 静默操作也可能等待这些冻结分片，此处中止以打破相互等待。
    if (diri->will_block_for_quiesce(mdr)) {
      dout(10) << __func__ << ": aborting to avoid a deadlock with quiesce" << dendl;
      mdr->aborted = true;
    }

    if (!mdr->aborted) {
      MutationImpl::LockOpVec lov;
      // 分片树写锁保护切分结构，同时阻止文件和递归统计锁并发汇总。
      lov.add_wrlock(&diri->dirfragtreelock);
      // prevent a racing gather on any other scatterlocks too
      lov.lock_scatter_gather(&diri->nestlock);
      lov.lock_scatter_gather(&diri->filelock);
      if (mds->locker->acquire_locks(mdr, lov, NULL, true)) {
        mdr->locking_state |= MutationImpl::ALL_LOCKED;
      } else {
        // 尚未获锁但未中止时等待重试，保留本轮分片状态。
        if (!mdr->aborted) {
	  return;
        }
      }
    }
  }

  if (mdr->aborted) {
    dout(10) << __func__ << " aborted fragmenting of "
             << *diri << ", requeuing dir "
	     << info.dirs.front()->dirfrag() << dendl;
    // 中止时按原方向重新排队，解除冻结并移除旧的请求记录。
    if (info.bits > 0)
      mds->balancer->queue_split(info.dirs.front(), false);
    else
      mds->balancer->queue_merge(info.dirs.front());
    fragment_unmark_unfreeze_dirs(info.dirs);
    fragments.erase(it);
    request_finish(mdr);
    return;
  }

  mdr->ls = mds->mdlog->get_current_segment();
  EFragment *le = new EFragment(mds->mdlog, EFragment::OP_PREPARE, basedirfrag, info.bits);

  for (const auto& dir : info.dirs) {
    dirfrag_rollback rollback;
    rollback.fnode = dir->fnode;
    le->add_orig_frag(dir->get_frag(), &rollback);
  }

  // refragment
  MDSContext::vec waiters;
  // 在内存中生成结果分片，把原分片上的等待者移交给新布局。
  adjust_dir_fragments(diri, info.dirs, basedirfrag.frag, info.bits,
		       &info.resultfrags, waiters, false);
  if (g_conf()->mds_debug_frag)
    diri->verify_dirfrags();
  mds->queue_waiters(waiters);

  for (const auto& fg : le->orig_frags)
    ceph_assert(!diri->dirfragtree.is_leaf(fg));

  le->metablob.add_dir_context(info.resultfrags.front());
  for (const auto& dir : info.resultfrags) {
    if (diri->is_auth()) {
      le->metablob.add_fragmented_dir(dir, false, false);
    } else {
      dir->state_set(CDir::STATE_DIRTYDFT);
      le->metablob.add_fragmented_dir(dir, false, true);
    }
  }

  // dft lock
  if (diri->is_auth()) {
    // journal dirfragtree
    auto pi = diri->project_inode(mdr);
    pi.inode->version = diri->pre_dirty();
    predirty_journal_parents(mdr, &le->metablob, diri, 0, PREDIRTY_PRIMARY);
    journal_dirty_inode(mdr.get(), &le->metablob, diri);
  } else {
    mds->locker->mark_updated_scatterlock(&diri->dirfragtreelock);
    mdr->ls->dirty_dirfrag_dirfragtree.push_back(&diri->item_dirty_dirfrag_dirfragtree);
    mdr->add_updated_lock(&diri->dirfragtreelock);
  }

  /*
  // filelock
  mds->locker->mark_updated_scatterlock(&diri->filelock);
  mut->ls->dirty_dirfrag_dir.push_back(&diri->item_dirty_dirfrag_dir);
  mut->add_updated_lock(&diri->filelock);

  // dirlock
  mds->locker->mark_updated_scatterlock(&diri->nestlock);
  mut->ls->dirty_dirfrag_nest.push_back(&diri->item_dirty_dirfrag_nest);
  mut->add_updated_lock(&diri->nestlock);
  */

  // 在提交准备日志前登记旧分片集合，供重放判断回滚与清除范围。
  add_uncommitted_fragment(basedirfrag, info.bits, le->orig_frags, mdr->ls);
  mds->server->submit_mdlog_entry(le, new C_MDC_FragmentPrep(this, mdr),
                                  mdr, __func__);
  mds->mdlog->flush();
}

// 准备日志生效后应用投影，并等待每个结果分片写入完成。
void MDCache::_fragment_logged(const MDRequestRef& mdr)
{
  dirfrag_t basedirfrag = mdr->more()->fragment_base;
  auto& info = fragments.at(basedirfrag);
  CInode *diri = info.resultfrags.front()->get_inode();

  dout(10) << "fragment_logged " << basedirfrag << " bits " << info.bits
	   << " on " << *diri << dendl;
  ceph_assert(kill_dirfrag_at != dirfrag_killpoint::FRAGMENT_LOGGED);

  mdr->mark_event("prepare logged");

  mdr->apply();  // mark scatterlock

  // store resulting frags
  MDSGatherBuilder gather(g_ceph_context, new C_MDC_FragmentStore(this, mdr));

  for (const auto& dir : info.resultfrags) {
    dout(10) << " storing result frag " << *dir << dendl;

    dir->mark_dirty(mdr->ls);
    dir->mark_new(mdr->ls);

    // freeze and store them too
    // 结果分片另持权威固定，解冻后仍需保留到最终清理。
    dir->auth_pin(this);
    dir->state_set(CDir::STATE_FRAGMENTING);
    dir->commit(0, gather.new_sub(), true);  // ignore authpinnability
  }

  gather.activate();
}

// 新分片已存储后通知副本并写提交记录，副本确认与旧对象清除分别推进。
void MDCache::_fragment_stored(const MDRequestRef& mdr)
{
  dirfrag_t basedirfrag = mdr->more()->fragment_base;
  fragment_info_t &info = fragments.at(basedirfrag);
  CDir *first = info.resultfrags.front();
  CInode *diri = first->get_inode();

  dout(10) << "fragment_stored " << basedirfrag << " bits " << info.bits
	   << " on " << *diri << dendl;
  mdr->mark_event("new frags stored");

  // tell peers
  mds_rank_t diri_auth = (first->is_subtree_root() && !diri->is_auth()) ?
			  diri->authority().first : CDIR_AUTH_UNKNOWN;
  dout(20) << " first dirfrag " << *first << " diri_auth=" << diri_auth << dendl;
  for (const auto &p : first->get_replicas()) {
    if (mds->mdsmap->get_state(p.first) < MDSMap::STATE_REJOIN ||
	(mds->mdsmap->get_state(p.first) == MDSMap::STATE_REJOIN &&
	 rejoin_gather.count(p.first)))
      continue;

    auto notify = make_message<MMDSFragmentNotify>(basedirfrag, info.bits, mdr->reqid.tid);
    if (diri_auth != CDIR_AUTH_UNKNOWN && // subtree root
	diri_auth != p.first) { // not auth mds of diri
      /*
       * In the nornal case, mds does not trim dir inode whose child dirfrags
       * are likely being fragmented (see trim_inode()). But when fragmenting
       * subtree roots, following race can happen:
       *
       * - mds.a (auth mds of dirfrag) sends fragment_notify message to
       *   mds.c and drops wrlock on dirfragtreelock.
       * - mds.b (auth mds of dir inode) changes dirfragtreelock state to
       *   SYNC and send lock message mds.c
       * - mds.c receives the lock message and changes dirfragtreelock state
       *   to SYNC
       * - mds.c trim dirfrag and dir inode from its cache
       * - mds.c receives the fragment_notify message
       *
       * So we need to ensure replicas have received the notify, then unlock
       * the dirfragtreelock.
       */
      dout(20) << " ack wanted" << dendl;
      // 分片和目录 inode 权威分离时，第三方副本须先确认布局才能放开树锁。
      notify->mark_ack_wanted();
      info.notify_ack_waiting.insert(p.first);
    }

    // freshly replicate new dirs to peers
    for (const auto& dir : info.resultfrags) {
      encode_replica_dir(dir, p.first, notify->basebl);
    }

    mds->send_message_mds(notify, p.first);
    ceph_assert(kill_dirfrag_at != dirfrag_killpoint::FRAGMENT_STORED_POST_NOTIFY);
  }

  // journal commit
  EFragment *le = new EFragment(mds->mdlog, EFragment::OP_COMMIT, basedirfrag, info.bits);
  mds->mdlog->submit_entry(le, new C_MDC_FragmentCommit(this, basedirfrag, mdr));


  // unfreeze resulting frags
  // 提交记录已送入日志即可解除目录项固定和冻结，权威固定仍保留。
  for (const auto& dir : info.resultfrags) {
    dout(10) << " result frag " << *dir << dendl;

    for (auto &p : dir->items) {
      CDentry *dn = p.second;
      ceph_assert(dn->state_test(CDentry::STATE_FRAGMENTING));
      dn->state_clear(CDentry::STATE_FRAGMENTING);
      dn->put(CDentry::PIN_FRAGMENTING);
    }

    // unfreeze
    dir->unfreeze_dir();
  }

  ceph_assert(kill_dirfrag_at != dirfrag_killpoint::FRAGMENT_STORED_POST_JOURNAL);

  // 没有需等待的副本确认时即可结束持锁请求。
  if (info.notify_ack_waiting.empty()) {
    fragment_drop_locks(info);
  } else {
    // 先释放其他写锁，保留分片树锁，防止副本在收到布局通知前淘汰目录。
    mds->locker->drop_locks_for_fragment_unfreeze(mdr.get());
  }
}

// 提交记录完成后清除已不属于新布局的旧分片对象。
void MDCache::_fragment_committed(dirfrag_t basedirfrag, const MDRequestRef& mdr)
{
  dout(10) << "fragment_committed " << basedirfrag << dendl;
  ceph_assert(kill_dirfrag_at != dirfrag_killpoint::FRAGMENT_COMMITTED);

  if (mdr)
    mdr->mark_event("commit logged");

  ufragment &uf = uncommitted_fragments.at(basedirfrag);

  // remove old frags
  C_GatherBuilder gather(
    g_ceph_context,
    new C_OnFinisher(
      new C_IO_MDC_FragmentPurgeOld(this, basedirfrag, uf.bits, mdr),
      mds->finisher));

  SnapContext nullsnapc;
  object_locator_t oloc(mds->get_metadata_pool());
  for (const auto& fg : uf.old_frags) {
    object_t oid = CInode::get_object_name(basedirfrag.ino, fg, "");
    ObjectOperation op;
    // 零号分片还承载反向路径，只清空数据和键值表，保留对象属性。
    if (fg == frag_t()) {
      // backtrace object
      dout(10) << " truncate orphan dirfrag " << oid << dendl;
      op.truncate(0);
      op.omap_clear();
    } else {
      dout(10) << " removing orphan dirfrag " << oid << dendl;
      op.remove();
    }
    mds->objecter->mutate(oid, oloc, op, nullsnapc,
			  ceph::real_clock::now(),
			  0, gather.new_sub());
  }

  ceph_assert(gather.has_subs());
  gather.activate();
}

// 旧对象清理完毕后追加结束事件，并与副本确认进度会合。
void MDCache::_fragment_old_purged(dirfrag_t basedirfrag, int bits, const MDRequestRef& mdr)
{
  dout(10) << "fragment_old_purged " << basedirfrag << dendl;
  ceph_assert(kill_dirfrag_at != dirfrag_killpoint::FRAGMENT_OLD_PURGED);

  if (mdr)
    mdr->mark_event("old frags purged");

  EFragment *le = new EFragment(mds->mdlog, EFragment::OP_FINISH, basedirfrag, bits);
  mds->mdlog->submit_entry(le);

  // 结束事件入队后即撤销原日志段的未决记录，这里没有等待该事件写入完成。
  finish_uncommitted_fragment(basedirfrag, EFragment::OP_FINISH);

  if (mds->logger) {
    if (bits > 0) {
      mds->logger->inc(l_mds_dir_split);
    } else {
      mds->logger->inc(l_mds_dir_merge);
    }
  }

  if (mdr) {
    auto it = fragments.find(basedirfrag);
    ceph_assert(it != fragments.end());
    it->second.finishing = true;
    // 若仍欠确认，等最后一个副本回执或故障处理清空等待集合后再解除权威固定。
    if (it->second.notify_ack_waiting.empty())
      fragment_maybe_finish(it);
    else
      mdr->mark_event("wating for notify acks");
  }
}

// 释放分片变更持有的锁并结束请求，分片状态表可能仍需保留。
void MDCache::fragment_drop_locks(fragment_info_t& info)
{
  mds->locker->drop_locks(info.mdr.get());
  request_finish(info.mdr);
  //info.mdr.reset();
}

// 旧对象清理已到收尾阶段才解除结果分片固定并删除操作记录。
MDCache::fragment_info_iterator MDCache::fragment_maybe_finish(const fragment_info_iterator it)
{
  ceph_assert(kill_dirfrag_at != dirfrag_killpoint::FRAGMENT_MAYBE_FINISH);

  // 副本确认可能先于旧对象清理到齐，此时只结束持锁请求，清理回调还要使用分片记录。
  if (!it->second.finishing)
    return it;

  // unmark & auth_unpin
  for (const auto &dir : it->second.resultfrags) {
    dir->state_clear(CDir::STATE_FRAGMENTING);
    dir->auth_unpin(this);

    // In case the resulting fragments are beyond the split size,
    // we might need to split them again right away (they could
    // have been taking inserts between unfreezing and getting
    // here)
    // 解冻后可能又有插入，按最新规模重新评估分裂需求。
    mds->balancer->maybe_fragment(dir, false);
  }

  return fragments.erase(it);
}


// 校验确认对应的操作，最后一个待确认端负责释放锁并尝试收尾。
void MDCache::handle_fragment_notify_ack(const cref_t<MMDSFragmentNotifyAck> &ack)
{
  dout(10) << "handle_fragment_notify_ack " << *ack << " from " << ack->get_source() << dendl;
  ceph_assert(kill_dirfrag_at != dirfrag_killpoint::FRAGMENT_HANDLE_NOTIFY_ACK);
  mds_rank_t from = mds_rank_t(ack->get_source().num());

  if (mds->get_state() < MDSMap::STATE_ACTIVE) {
    return;
  }

  auto it = fragments.find(ack->get_base_dirfrag());
  if (it == fragments.end() ||
      it->second.get_tid() != ack->get_tid()) {
    dout(10) << "handle_fragment_notify_ack obsolete message, dropping" << dendl;
    return;
  }

  if (it->second.notify_ack_waiting.erase(from) &&
      it->second.notify_ack_waiting.empty()) {
    fragment_drop_locks(it->second);
    fragment_maybe_finish(it);
  }
}

// 副本按通知更新分片树并导入分片状态，发送方要求时再回确认。
void MDCache::handle_fragment_notify(const cref_t<MMDSFragmentNotify> &notify)
{
  dout(10) << "handle_fragment_notify " << *notify << " from " << notify->get_source() << dendl;
  ceph_assert(kill_dirfrag_at != dirfrag_killpoint::FRAGMENT_HANDLE_NOTIFY);
  mds_rank_t from = mds_rank_t(notify->get_source().num());

  if (mds->get_state() < MDSMap::STATE_REJOIN) {
    return;
  }

  CInode *diri = get_inode(notify->get_ino());
  if (diri) {
    frag_t base = notify->get_basefrag();
    int bits = notify->get_bits();

/*
    if ((bits < 0 && diri->dirfragtree.is_leaf(base)) ||
	(bits > 0 && !diri->dirfragtree.is_leaf(base))) {
      dout(10) << " dft " << diri->dirfragtree << " state doesn't match " << base << " by " << bits
	       << ", must have found out during resolve/rejoin?  ignoring. " << *diri << dendl;
      return;
    }
*/

    // refragment
    MDSContext::vec waiters;
    std::vector<CDir*> resultfrags;
    adjust_dir_fragments(diri, base, bits, &resultfrags, waiters, false);
    if (g_conf()->mds_debug_frag)
      diri->verify_dirfrags();
    
    for (const auto& dir : resultfrags) {
      diri->take_dir_waiting(dir->get_frag(), waiters);
    }

    // add new replica dirs values
    auto p = notify->basebl.cbegin();
    while (!p.end()) {
      CDir *tmp_dir = nullptr;
      decode_replica_dir(tmp_dir, p, diri, from, waiters);
    }

    mds->queue_waiters(waiters);
  } else {
    ceph_abort();
  }

  if (notify->is_ack_wanted()) {
    auto ack = make_message<MMDSFragmentNotifyAck>(notify->get_base_dirfrag(),
					     notify->get_bits(), notify->get_tid());
    mds->send_message_mds(ack, from);
    ceph_assert(kill_dirfrag_at != dirfrag_killpoint::FRAGMENT_HANDLE_NOTIFY_POSTACK);
  }
}

// 以基分片为键把未完成切分关联到原日志段和回滚信息。
void MDCache::add_uncommitted_fragment(dirfrag_t basedirfrag, int bits, const frag_vec_t& old_frags,
				       LogSegmentRef const& ls, bufferlist *rollback)
{
  dout(10) << "add_uncommitted_fragment: base dirfrag " << basedirfrag << " bits " << bits << dendl;
  ceph_assert(!uncommitted_fragments.count(basedirfrag));
  ufragment& uf = uncommitted_fragments[basedirfrag];
  uf.old_frags = old_frags;
  uf.bits = bits;
  uf.ls = ls;
  ls->uncommitted_fragments.insert(basedirfrag);
  if (rollback)
    uf.rollback.swap(*rollback);
}

// 已提交但仍有旧对象时保留记录，收到结束事件才放行日志段等待者。
void MDCache::finish_uncommitted_fragment(dirfrag_t basedirfrag, int op)
{
  dout(10) << "finish_uncommitted_fragments: base dirfrag " << basedirfrag
	   << " op " << EFragment::op_name(op) << dendl;
  auto it = uncommitted_fragments.find(basedirfrag);
  if (it != uncommitted_fragments.end()) {
    ufragment& uf = it->second;
    if (op != EFragment::OP_FINISH && !uf.old_frags.empty()) {
      uf.committed = true;
    } else {
      uf.ls->uncommitted_fragments.erase(basedirfrag);
      mds->queue_waiters(uf.waiters);
      uncommitted_fragments.erase(it);
    }
  }
}

// 回滚后若还有待清对象就替换清单，否则解除原日志段的等待。
void MDCache::rollback_uncommitted_fragment(dirfrag_t basedirfrag, frag_vec_t&& old_frags)
{
  dout(10) << "rollback_uncommitted_fragment: base dirfrag " << basedirfrag
           << " old_frags (" << old_frags << ")" << dendl;
  auto it = uncommitted_fragments.find(basedirfrag);
  if (it != uncommitted_fragments.end()) {
    ufragment& uf = it->second;
    if (!uf.old_frags.empty()) {
      uf.old_frags = std::move(old_frags);
      uf.committed = true;
    } else {
      uf.ls->uncommitted_fragments.erase(basedirfrag);
      // wake anyone waiting on this fragment (e.g. a log segment expiry
      // gather), same as finish_uncommitted_fragment() does - dropping
      // the waiters would wedge the expiry of uf.ls forever
      // 必须先唤醒依赖此项的日志淘汰任务，再删除其等待队列。
      mds->queue_waiters(uf.waiters);
      uncommitted_fragments.erase(it);
    }
  }
}

// 为每个未完成的分片操作挂一个子回调，全部结束后通知调用者。
void MDCache::wait_for_uncommitted_fragments(MDSContext* finisher)
{
  MDSGatherBuilder gather(g_ceph_context, finisher);
  for (auto& p : uncommitted_fragments) {
    p.second.waiters.push_back(gather.new_sub());
  }
  gather.activate();
}

// 回滚记录完成后应用恢复出的元数据变更。
struct C_MDC_FragmentRollback : public MDCacheLogContext {
  // 跨日志提交保留回滚形成的投影和锁。
  MutationRef mut;
  C_MDC_FragmentRollback(MDCache *c, MutationRef& m) :
    MDCacheLogContext(c), mut(m) {}
  void finish(int r) override {
    mut->apply();
    get_mds()->locker->drop_locks(mut.get());
    mut->cleanup();
  }
};

// 重放后按提交状态选择继续清除旧对象或恢复原分片布局。
void MDCache::rollback_uncommitted_fragments()
{
  dout(10) << "rollback_uncommitted_fragments: " << uncommitted_fragments.size() << " pending" << dendl;
  for (auto p = uncommitted_fragments.begin();
       p != uncommitted_fragments.end();
       ++p) {
    ufragment &uf = p->second;
    CInode *diri = get_inode(p->first.ino);
    ceph_assert(diri);

    // 已经提交的操作只补做清理，不再反向切分。
    if (uf.committed) {
      _fragment_committed(p->first, MDRequestRef());
      continue;
    }

    dout(10) << " rolling back " << p->first << " refragment by " << uf.bits << " bits" << dendl;

    MutationRef mut(new MutationImpl());
    mut->ls = mds->mdlog->get_current_segment();
    EFragment *le = new EFragment(mds->mdlog, EFragment::OP_ROLLBACK, p->first, uf.bits);
    bool diri_auth = (diri->authority() != CDIR_AUTH_UNDEF);

    frag_vec_t old_frags;
    diri->dirfragtree.get_leaves_under(p->first.frag, old_frags);

    std::vector<CDir*> resultfrags;
    if (uf.old_frags.empty()) {
      // created by old format EFragment
      MDSContext::vec waiters;
      // 缺少旧分片列表时按相反方向调整分片树以还原布局。
      adjust_dir_fragments(diri, p->first.frag, -uf.bits, &resultfrags, waiters, true);
    } else {
      auto bp = uf.rollback.cbegin();
      // 逐个恢复准备记录保存的旧叶子，按相同顺序解码原始分片头。
      for (const auto& fg : uf.old_frags) {
	CDir *dir = force_dir_fragment(diri, fg);
	resultfrags.push_back(dir);

	dirfrag_rollback rollback;
	decode(rollback, bp);

	dir->fnode = rollback.fnode;

	dir->mark_dirty(mut->ls);

	if (!(dir->get_fnode()->rstat == dir->get_fnode()->accounted_rstat)) {
	  dout(10) << "    dirty nestinfo on " << *dir << dendl;
	  mds->locker->mark_updated_scatterlock(&diri->nestlock);
	  mut->ls->dirty_dirfrag_nest.push_back(&diri->item_dirty_dirfrag_nest);
	  mut->add_updated_lock(&diri->nestlock);
	}
	if (!(dir->get_fnode()->fragstat == dir->get_fnode()->accounted_fragstat)) {
	  dout(10) << "    dirty fragstat on " << *dir << dendl;
	  mds->locker->mark_updated_scatterlock(&diri->filelock);
	  mut->ls->dirty_dirfrag_dir.push_back(&diri->item_dirty_dirfrag_dir);
	  mut->add_updated_lock(&diri->filelock);
	}

	le->add_orig_frag(dir->get_frag());
	le->metablob.add_dir_context(dir);
	if (diri_auth) {
	  le->metablob.add_fragmented_dir(dir, true, false);
	} else {
	  dout(10) << "    dirty dirfragtree on " << *dir << dendl;
	  dir->state_set(CDir::STATE_DIRTYDFT);
	  le->metablob.add_fragmented_dir(dir, true, true);
	}
      }
    }

    if (diri_auth) {
      auto pi = diri->project_inode(mut);
      pi.inode->version = diri->pre_dirty();
      predirty_journal_parents(mut, &le->metablob, diri, 0, PREDIRTY_PRIMARY);
      le->metablob.add_primary_dentry(diri->get_projected_parent_dn(), diri, true);
    } else {
      mds->locker->mark_updated_scatterlock(&diri->dirfragtreelock);
      mut->ls->dirty_dirfrag_dirfragtree.push_back(&diri->item_dirty_dirfrag_dirfragtree);
      mut->add_updated_lock(&diri->dirfragtreelock);
    }

    if (g_conf()->mds_debug_frag)
      diri->verify_dirfrags();

    for (const auto& leaf : old_frags) {
      ceph_assert(!diri->dirfragtree.is_leaf(leaf));
    }

    // 将回滚后的状态记入日志，完成回调负责应用投影。
    mds->mdlog->submit_entry(le, new C_MDC_FragmentRollback(this, mut));

    uf.old_frags.swap(old_frags);
    _fragment_committed(p->first, MDRequestRef());
  }
}

// 先切换本地只读状态，再通知客户端并重新评估写能力。
void MDCache::force_readonly()
{
  if (is_readonly())
    return;

  dout(1) << "force file system read-only" << dendl;
  mds->clog->warn() << "force file system read-only";

  set_readonly();

  mds->server->force_clients_readonly();

  // revoke write caps
  int count = 0;
  for (auto &p : inode_map) {
    CInode *in = p.second;
    // 对当前版本逐个触发能力锁评估，推动已发出的写权限收回。
    if (in->is_head())
      mds->locker->eval(in, CEPH_CAP_LOCKS);
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }

  mds->mdlog->flush();
}

// 将分片尺寸判断和后续排队交给均衡器。
void MDCache::maybe_fragment(CDir *dir) {
  mds->balancer->maybe_fragment(dir, false);
}

// ==============================================================
// debug crap

void MDCache::show_subtrees(int dbl, bool force_print)
{
  if (g_conf()->mds_thrash_exports)
    dbl += 15;

  //dout(10) << "show_subtrees" << dendl;

  if (!g_conf()->subsys.should_gather(ceph_subsys_mds, dbl))
    return;  // i won't print anything.

  if (subtrees.empty()) {
    dout(ceph::dout::need_dynamic(dbl)) << "show_subtrees - no subtrees"
					<< dendl;
    return;
  }

  if (!force_print && subtrees.size() > SUBTREES_COUNT_THRESHOLD &&
      !g_conf()->subsys.should_gather<ceph_subsys_mds, 25>()) {
    dout(ceph::dout::need_dynamic(dbl)) << "number of subtrees = " << subtrees.size() << "; not "
		"printing subtrees" << dendl;
    return;
  }

  // root frags
  std::vector<CDir*> basefrags;
  for (auto p = base_inodes.begin();
       p != base_inodes.end();
       ++p) 
    (*p)->get_dirfrags(basefrags);
  //dout(15) << "show_subtrees, base dirfrags " << basefrags << dendl;
  dout(15) << "show_subtrees" << dendl;

  // queue stuff
  list<pair<CDir*,int> > q;
  string indent;
  set<CDir*> seen;

  // calc max depth
  for (const auto& dir : basefrags) {
    q.emplace_back(dir, 0);
  }

  set<CDir*> subtrees_seen;

  unsigned int depth = 0;
  while (!q.empty()) {
    CDir *dir = q.front().first;
    unsigned int d = q.front().second;
    q.pop_front();

    if (subtrees.count(dir) == 0) continue;

    subtrees_seen.insert(dir);

    if (d > depth) depth = d;

    // sanity check
    //dout(25) << "saw depth " << d << " " << *dir << dendl;
    if (seen.count(dir)) dout(0) << "aah, already seen " << *dir << dendl;
    ceph_assert(seen.count(dir) == 0);
    seen.insert(dir);

    // nested items?
    for (auto p = subtrees[dir].begin();
	 p != subtrees[dir].end();
	 ++p) {
      //dout(25) << " saw sub " << **p << dendl;
      q.push_front(pair<CDir*,int>(*p, d+1));
    }
  }

  if (!force_print && depth > SUBTREES_DEPTH_THRESHOLD &&
      !g_conf()->subsys.should_gather<ceph_subsys_mds, 25>()) {
    dout(ceph::dout::need_dynamic(dbl)) << "max depth among subtrees = " << depth << "; not printing "
		"subtrees" << dendl;
    return;
  }

  // print tree
  for (const auto& dir : basefrags) {
    q.emplace_back(dir, 0);
  }

  while (!q.empty()) {
    CDir *dir = q.front().first;
    int d = q.front().second;
    q.pop_front();

    if (subtrees.count(dir) == 0) continue;

    // adjust indenter
    while ((unsigned)d < indent.size()) 
      indent.resize(d);
    
    // pad
    string pad = "______________________________________";
    pad.resize(depth*2+1-indent.size());
    if (!subtrees[dir].empty()) 
      pad[0] = '.'; // parent


    string auth;
    if (dir->is_auth())
      auth = "auth ";
    else
      auth = " rep ";

    char s[10];
    if (dir->get_dir_auth().second == CDIR_AUTH_UNKNOWN)
      snprintf(s, sizeof(s), "%2d   ", int(dir->get_dir_auth().first));
    else
      snprintf(s, sizeof(s), "%2d,%2d", int(dir->get_dir_auth().first), int(dir->get_dir_auth().second));
    
    // print
    dout(ceph::dout::need_dynamic(dbl)) << indent << "|_" << pad << s
					<< " " << auth << *dir << dendl;

    if (dir->ino() == CEPH_INO_ROOT)
      ceph_assert(dir->inode == root);
    if (dir->ino() == MDS_INO_MDSDIR(mds->get_nodeid()))
      ceph_assert(dir->inode == myin);
    if (dir->inode->is_stray() && (MDS_INO_STRAY_OWNER(dir->ino()) == mds->get_nodeid()))
      ceph_assert(strays[MDS_INO_STRAY_INDEX(dir->ino())] == dir->inode);

    // nested items?
    if (!subtrees[dir].empty()) {
      // more at my level?
      if (!q.empty() && q.front().second == d)
	indent += "| ";
      else
	indent += "  ";

      for (auto p = subtrees[dir].begin();
	   p != subtrees[dir].end();
	   ++p) 
	q.push_front(pair<CDir*,int>(*p, d+2));
    }
  }

  // verify there isn't stray crap in subtree map
  int lost = 0;
  for (auto p = subtrees.begin();
       p != subtrees.end();
       ++p) {
    if (subtrees_seen.count(p->first)) continue;
    dout(10) << "*** stray/lost entry in subtree map: " << *p->first << dendl;
    lost++;
  }
  ceph_assert(lost == 0);
}

void MDCache::show_cache()
{
  if (!g_conf()->subsys.should_gather<ceph_subsys_mds, 7>())
    return;
  dout(7) << "show_cache" << dendl;

  auto show_func = [this](CInode *in) {
    // unlinked?
    if (!in->parent)
      dout(7) << " unlinked " << *in << dendl;

    // dirfrags?
    auto&& dfs = in->get_dirfrags();
    for (const auto& dir : dfs) {
      dout(7) << "  dirfrag " << *dir << dendl;

      for (auto &p : dir->items) {
	CDentry *dn = p.second;
	dout(7) << "   dentry " << *dn << dendl;
	CDentry::linkage_t *dnl = dn->get_linkage();
	if (dnl->is_primary() && dnl->get_inode()) 
	  dout(7) << "    inode " << *dnl->get_inode() << dendl;
      }
    }
  };

  for (auto &p : inode_map)
    show_func(p.second);
  for (auto &p : snap_inode_map)
    show_func(p.second);
}

void MDCache::cache_status(Formatter *f)
{
  f->open_object_section("cache");

  f->open_object_section("pool");
  mempool::get_pool(mempool::mds_co::id).dump(f);
  f->close_section();

  f->close_section();
}

void MDCache::dump_tree(CInode *in, const int cur_depth, const int max_depth, Formatter *f) 
{
  ceph_assert(in);
  if ((max_depth >= 0) && (cur_depth > max_depth)) {
    return;
  }
  auto&& ls = in->get_dirfrags();
  for (const auto &subdir : ls) {
    for (const auto &p : subdir->items) {
      CDentry *dn = p.second;
      CInode *in = dn->get_linkage()->get_inode();
      if (in) {
        dump_tree(in, cur_depth + 1, max_depth, f);
      }
    }
  }
  f->open_object_section("inode");
  in->dump(f, CInode::DUMP_DEFAULT | CInode::DUMP_DIRFRAGS);
  f->close_section();
}

int MDCache::dump_cache(std::string_view file_name, double timeout)
{
  return dump_cache(file_name, NULL, timeout);
}

int MDCache::dump_cache(Formatter *f, double timeout)
{
  return dump_cache(std::string_view(""), f, timeout);
}

/**
 * Dump the metadata cache, either to a Formatter, if
 * provided, else to a plain text file.
 */
int MDCache::dump_cache(std::string_view fn, Formatter *f, double timeout)
{
  int r = 0;

  // dumping large caches may cause mds to hang or worse get killed.
  // so, disallow the dump if the cache size exceeds the configured
  // threshold, which is 1G for formatter and unlimited for file (note
  // that this can be jacked up by the admin... and is nothing but foot
  // shooting, but the option itself is for devs and hence dangerous to
  // tune). TODO: remove this when fixed.
  uint64_t threshold = f ?
    g_conf().get_val<Option::size_t>("mds_dump_cache_threshold_formatter") :
    g_conf().get_val<Option::size_t>("mds_dump_cache_threshold_file");

  if (threshold && cache_size() > threshold) {
    if (f) {
      CachedStackStringStream css;
      *css << "cache usage exceeds dump threshold";
      f->open_object_section("result");
      f->dump_string("error", css->strv());
      f->close_section();
    } else {
      derr << "cache usage exceeds dump threshold" << dendl;
      r = -EINVAL;
    }
    return r;
  }

  r = 0;
  int fd = -1;

  if (f) {
    f->open_array_section("inodes");
  } else {
    char path[PATH_MAX] = "";
    if (fn.length()) {
      auto [out, size] = fmt::format_to_n(path, sizeof(path) - 1, "{}", fn);
      *out = '\0';
    } else {
      auto [out, size] = fmt::format_to_n(
          path, sizeof(path) - 1, "cachedump.{}.mds{}",
          (int)mds->mdsmap->get_epoch(), int(mds->get_nodeid()));
      *out = '\0';
    }

    dout(1) << "dump_cache to " << path << dendl;

    fd = ::open(path, O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC, 0600);
    if (fd < 0) {
      derr << "failed to open " << path << ": " << cpp_strerror(errno) << dendl;
      return errno;
    }
  }

  auto dump_func = [fd, f](CInode *in) {
    int r;
    if (f) {
      f->open_object_section("inode");
      in->dump(f, CInode::DUMP_DEFAULT | CInode::DUMP_DIRFRAGS);
      f->close_section();
      return 1;
    } 
    CachedStackStringStream css;
    *css << *in << std::endl;
    auto sv = css->strv();
    r = safe_write(fd, sv.data(), sv.size());
    if (r < 0)
      return r;
    auto&& dfs = in->get_dirfrags();
    for (auto &dir : dfs) {
      CachedStackStringStream css2;
      *css2 << " " << *dir << std::endl;
      auto sv = css2->strv();
      r = safe_write(fd, sv.data(), sv.size());
      if (r < 0)
        return r;
      for (auto &p : dir->items) {
	CDentry *dn = p.second;
        CachedStackStringStream css3;
        *css3 << "  " << *dn << std::endl;
        auto sv = css3->strv();
        r = safe_write(fd, sv.data(), sv.size());
        if (r < 0)
          return r;
      }
      dir->check_rstats();
    }
    return 1;
  };

  auto start = mono_clock::now();
  int64_t count = 0;
  for (auto &p : inode_map) {
    r = dump_func(p.second);
    if (r < 0)
      goto out;
    if (!(++count % 1000) &&
	timeout > 0 &&
	std::chrono::duration<double>(mono_clock::now() - start).count() > timeout) {
      r = -ETIMEDOUT;
      goto out;
    }
  }
  for (auto &p : snap_inode_map) {
    r = dump_func(p.second);
    if (r < 0)
      goto out;
    if (!(++count % 1000) &&
		timeout > 0 &&
	std::chrono::duration<double>(mono_clock::now() - start).count() > timeout) {
      r = -ETIMEDOUT;
      goto out;
    }

  }
  r = 0;

 out:
  if (f) {
    if (r == -ETIMEDOUT)
    {
      f->close_section();
      f->open_object_section("result");
      f->dump_string("error", "the operation timeout");
    }
    f->close_section();  // inodes
  } else {
    if (r == -ETIMEDOUT)
    {
      CachedStackStringStream css;
      *css << "error : the operation timeout" << std::endl;
      auto sv = css->strv();
      r = safe_write(fd, sv.data(), sv.size());
    }
    ::close(fd);
  }
  return r;
}

// 等待完成只触发重新分派，回调参数不会直接成为客户端应答。
void C_MDS_RetryRequest::finish(int r)
{
  // 重试次数随原请求累计，随后由分派入口过滤已失效请求。
  mdr->retry++;
  if (mdr) {
    cache->dispatch_request(mdr);
  }
}

// 按调用点约定构造重试，只有要求放锁的工厂才主动撤销现有锁与权威固定。
MDSContext *CF_MDS_RetryRequestFactory::build()
{
  if (drop_locks) {
    // 在挂起前释放本次已取得的锁，避免阻塞使等待条件成立的其他操作。
    mdcache->mds->locker->drop_locks(mdr.get(), nullptr);
    mdr->drop_local_auth_pins();
  }
  // 回调保留原请求引用，唤醒后沿同一请求号重新检查状态。
  return new C_MDS_RetryRequest(mdcache, mdr);
}

class C_MDS_EnqueueScrub : public Context
{
  std::string tag;
  Formatter *formatter;
  Context *on_finish;
public:
  ScrubHeaderRef header;
  C_MDS_EnqueueScrub(std::string_view tag, Formatter *f, Context *fin) :
    tag(tag), formatter(f), on_finish(fin), header(nullptr) {}

  void finish(int r) override {
    formatter->open_object_section("results");
    formatter->dump_int("return_code", r);
    if (r == 0) {
      formatter->dump_string("scrub_tag", tag);
      formatter->dump_string("mode", "asynchronous");
    }
    formatter->close_section();

    r = 0;
    if (on_finish)
      on_finish->complete(r);
  }
};

void MDCache::enqueue_scrub(
    std::string_view path,
    std::string_view tag,
    bool force, bool recursive, bool repair,
    bool scrub_mdsdir, Formatter *f, Context *fin)
{
  dout(10) << __func__ << " " << path << dendl;

  filepath fp;
  if (path.compare(0, 4, "~mds") == 0) {
    mds_rank_t rank;
    if (path == "~mdsdir") {
      rank = mds->get_nodeid();
    } else {
      std::string err;
      rank = strict_strtoll(path.substr(4), 10, &err);
      if (!err.empty())
	rank = MDS_RANK_NONE;
    }
    if (rank >= 0 && rank < MAX_MDS)
      fp.set_path("", MDS_INO_MDSDIR(rank));
  }
  if (fp.get_ino() == inodeno_t(0))
    fp.set_path(path);

  MDRequestRef mdr = request_start_internal(CEPH_MDS_OP_ENQUEUE_SCRUB);
  mdr->set_filepath(fp);

  bool is_internal = false;
  std::string tag_str(tag);
  if (tag_str.empty()) {
    uuid_d uuid_gen;
    uuid_gen.generate_random();
    tag_str = uuid_gen.to_string();
    is_internal = true;
  }

  C_MDS_EnqueueScrub *cs = new C_MDS_EnqueueScrub(tag_str, f, fin);
  cs->header = std::make_shared<ScrubHeader>(tag_str, is_internal, force,
                                             recursive, repair, scrub_mdsdir);

  mdr->internal_op_finish = cs;
  enqueue_scrub_work(mdr);
}

void MDCache::enqueue_scrub_work(const MDRequestRef& mdr)
{
  CInode *in;
  CF_MDS_RetryRequestFactory cf(this, mdr, true);
  int r = path_traverse(mdr, cf, mdr->get_filepath(),
			MDS_TRAVERSE_DISCOVER | MDS_TRAVERSE_RDLOCK_PATH,
			nullptr, &in);
  if (r > 0)
    return;
  if (r < 0) {
    mds->server->respond_to_request(mdr, r);
    return;
  }

  // Cannot scrub same dentry twice at same time
  if (in->scrub_is_in_progress()) {
    mds->server->respond_to_request(mdr, -EBUSY);
    return;
  } else {
    in->scrub_info();
  }

  C_MDS_EnqueueScrub *cs = static_cast<C_MDS_EnqueueScrub*>(mdr->internal_op_finish);
  ScrubHeaderRef& header = cs->header;

  r = mds->scrubstack->enqueue(in, header, !header->get_recursive());

  mds->server->respond_to_request(mdr, r);
}

// 数据迁出记录写入日志后应用 inode 投影，解除权威固定并结束内部请求。
class C_MDC_DataUninlinedSubmitted : public MDCacheLogContext {
  // 日志等待期间保留原变更，完成后由请求应用投影。
  MDRequestRef mdr;

  public:
  C_MDC_DataUninlinedSubmitted(MDRequestRef r, MDSRank *mds) :
    MDCacheLogContext(mds->mdcache), mdr(r) {}

  void finish(int r) {
    auto mds = get_mds(); // to keep dout happy
    auto in = mdr->in[0];

    ceph_assert(in != nullptr);

    dout(20) << "(uninline_data) log submission "
	     << (r ? "failed" : "succeeded")
	     << "; r=" << r
	     << " (" << cpp_strerror(r) << ") for " << *in << dendl;

    // journaling must not fail
    ceph_assert(r == 0);

    in->mdcache->logger->inc(l_mdc_uninline_succeeded);
    auto h = in->get_scrub_header();
    h->record_uninline_passed();
    in->uninline_finished();
    mdr->apply();
    in->auth_unpin(this); // for uninline data
    mds->server->respond_to_request(mdr, r);
  }
};

// 对象写入回调决定保留内联副本还是进入清除内联元数据的日志阶段。
struct C_IO_DataUninlined : public MDSIOContext {
  // 对象写入结束时仍需原请求中的目标和已取得的独占锁。
  MDRequestRef mdr;

  public:
  C_IO_DataUninlined(MDRequestRef r, MDSRank *mds) : MDSIOContext(mds), mdr(r) {}

  virtual void print(std::ostream& os) const {
    os << "data uninlined";
  }

  void finish(int r) override {
    auto mds = get_mds(); // to keep dout/derr happy
    auto in = mdr->in[0];

    ceph_assert(in != nullptr);

    // return faster if operation has failed (non-zero) status
    // 对象变更失败时保留原内联数据，记录错误并归还权威固定。
    if (r) {
      derr << "(uninline_data) mutation failed: r=" << r
	   << " (" << cpp_strerror(r) << ") for " << *in << dendl;
      in->mdcache->logger->inc(l_mdc_uninline_write_failed);
      ceph_assert(in->get_scrub_header());
      auto h = in->get_scrub_header();
      h->record_uninline_failed();
      std::string path;
      in->make_path_string(path);
      h->record_uninline_status(in->ino(), r, path);
      in->uninline_finished();
      in->auth_unpin(this); // for uninline data
      mds->server->respond_to_request(mdr, r);
      return;
    }

    dout(20) << "(uninline_data) mutation succeeded for " << *in << dendl;

    // journal the inode changes
    MDLog *mdlog = mds->mdlog;

    dout(20) << "(uninline_data) writing to journal for " << *in << dendl;

    EUpdate *le = new EUpdate(mdlog, "uninline");
    mdr->ls = mdlog->get_current_segment();

    // 只有对象写入成功后才投影清空内联内容及其版本。
    auto pi = in->project_inode(mdr);
    pi.inode->version = in->pre_dirty();
    pi.inode->inline_data.free_data();
    pi.inode->inline_data.version = CEPH_INLINE_NONE;
    pi.inode->ctime = mdr->get_op_stamp();
    if (mdr->get_op_stamp() > pi.inode->rstat.rctime) {
      pi.inode->rstat.rctime = mdr->get_op_stamp();
    }
    pi.inode->change_attr++;

    // 将父目录统计和 inode 变化归入同一日志更新。
    in->mdcache->predirty_journal_parents(mdr, &le->metablob, in, nullptr,
					  PREDIRTY_PRIMARY);
    in->mdcache->journal_dirty_inode(mdr.get(), &le->metablob, in);

    // 标记提交在途，避免请求取消路径提前清理投影。
    mdr->committing = true;

    string event_str("submit entry: ");
    event_str += __func__;
    mdr->mark_event(event_str);

    auto fin = new C_MDC_DataUninlinedSubmitted(mdr, mds);
    mdlog->submit_entry(le, fin);
  }
};

// 把内联内容移到文件首个数据对象，再由日志回调收尾。
void MDCache::uninline_data_work(MDRequestRef mdr)
{
  CInode *in = mdr->in[0];

  ceph_assert(in != nullptr);

  MutationImpl::LockOpVec lov;
  // 独占属性、文件和版本锁，防止迁出期间内容或版本被另一写入改变。
  lov.add_xlock(&in->authlock);
  lov.add_xlock(&in->filelock);
  lov.add_xlock(&in->versionlock);

  if (!mds->locker->acquire_locks(mdr, lov)) {
    dout(20) << "(uninline_data) acquire_locks failed; will retry later for " << *in << dendl;
    return; // lock not available immediately
  }

  // 等锁时其他操作可能已经迁出数据，此时直接完成并释放固定。
  if (!in->has_inline_data()) {
    dout(20) << "(uninline_data) inode doesn't have inline data anymore " << *in << dendl;
    in->uninline_finished();
    in->auth_unpin(this); // for uninline_data
    mds->server->respond_to_request(mdr, 0);
    return;
  }
  if (MDS_INO_IS_MDSDIR(in->get_scrub_header()->get_origin())) {
    in->get_scrub_header()->record_uninline_skipped();
    mds->server->respond_to_request(mdr, 0);
    return;
  }

  logger->inc(l_mdc_uninline_started);
  auto h = in->get_scrub_header();
  h->record_uninline_started();
  in->uninline_initialize();

  auto ino = [&]() { return in->ino(); };
  auto pi = in->get_projected_inode();
  auto objecter = mds->objecter;

  dout(20) << "(uninline_data) testing inline_data.version for " << *in << dendl;
  ceph_assert(objecter);
  ceph_assert(pi->inline_data.version != CEPH_INLINE_NONE);

  object_t oid = InodeStoreBase::get_object_name(ino(), frag_t(), "");
  SnapContext snapc;
  SnapRealm *snaprealm = in->find_snaprealm();
  auto& snapc_ref = (snaprealm ? snaprealm->get_snap_context() : snapc);

  ObjectOperation create_ops;
  // 非独占创建允许目标对象已经存在，实际写入还要比较版本。
  create_ops.create(false);

  dout(20) << "(uninline_data) dispatching objecter to create \""
	   << mdr->get_filepath() << "\" for " << *in << dendl;

  objecter->mutate(oid,
		   OSDMap::file_to_object_locator(pi->layout),
		   create_ops,
		   snapc_ref,
		   ceph::real_clock::now(),
		   0,
		   nullptr);

  bufferlist inline_version_bl;

  in->encode(inline_version_bl, pi->inline_data.version);

  ObjectOperation uninline_ops;
  // 将版本条件与数据写入放在同一对象操作中，避免旧内容覆盖更新结果。
  uninline_ops.cmpxattr("inline_version",
			CEPH_OSD_CMPXATTR_OP_GT,
			CEPH_OSD_CMPXATTR_MODE_U64,
			inline_version_bl);

  if (pi->inline_data.length() > 0) {
    dout(10) << "(uninline_data) moving inline data for \"" << mdr->get_filepath() << "\" to file for " << *in << dendl;
    bufferlist inline_data;
    pi->inline_data.get_data(inline_data);
    // 从字节零写入内联数据，并沿用当前截断大小和序号。
    uninline_ops.write(0, inline_data, pi->truncate_size, pi->truncate_seq);
  }
  uninline_ops.setxattr("inline_version", std::to_string(CEPH_INLINE_NONE));

  // 实际写入结果由回调接收，此处还不能清除 inode 内联副本。
  objecter->mutate(oid,
		   OSDMap::file_to_object_locator(pi->layout),
		   uninline_ops,
		   snapc_ref,
		   ceph::real_clock::now(),
		   0,
		   new C_IO_DataUninlined(mdr, mds));
}

// 修复日志完成后先应用统计投影，再将日志结果交回内部请求。
struct C_MDC_RespondInternalRequest : public MDCacheLogContext {
  MDRequestRef mdr;
  C_MDC_RespondInternalRequest(MDCache *c, const MDRequestRef& m) :
    MDCacheLogContext(c), mdr(m) {}
  void finish(int r) override {
    mdr->apply();
    get_mds()->server->respond_to_request(mdr, r);
  }
};

struct C_MDC_ScrubRepaired : public MDCacheContext {
  ScrubHeaderRef header;
public:
  C_MDC_ScrubRepaired(MDCache *m, const ScrubHeaderRef& h)
    : MDCacheContext(m), header(h) {
    header->inc_num_pending();
  }
  void finish(int r) override {
    header->dec_num_pending();
  }
};

// 固定待修复的目录分片，避免重试期间被缓存回收。
void MDCache::repair_dirfrag_stats(CDir *dir)
{
  MDRequestRef mdr = request_start_internal(CEPH_MDS_OP_REPAIR_FRAGSTATS);
  mdr->pin(dir);
  mdr->internal_op_private = dir;
  if (dir->scrub_is_in_progress())
    mdr->internal_op_finish = new C_MDC_ScrubRepaired(this, dir->get_scrub_header());
  else
    mdr->internal_op_finish = new C_MDSInternalNoop;
  repair_dirfrag_stats_work(mdr);
}

// 从完整分片的当前链接重新计算直接计数与递归统计。
void MDCache::repair_dirfrag_stats_work(const MDRequestRef& mdr)
{
  CDir *dir = static_cast<CDir*>(mdr->internal_op_private);
  dout(10) << __func__ << " " << *dir << dendl;

  // 等待期间权威已经迁走时报告陈旧引用，不能在副本上执行修复。
  if (!dir->is_auth()) {
    mds->server->respond_to_request(mdr, -ESTALE);
    return;
  }

  // 暂时不能固定权威时先挂解冻等待，再释放本请求持有的锁和本地固定。
  if (!mdr->is_auth_pinned(dir) && !dir->can_auth_pin()) {
    dir->add_waiter(CDir::WAIT_UNFREEZE, new C_MDS_RetryRequest(this, mdr));

    mds->locker->drop_locks(mdr.get());
    mdr->drop_local_auth_pins();
    // 仍有远端固定时通知锁管理器当前请求受冻结阻塞。
    if (mdr->is_any_remote_auth_pin())
      mds->locker->notify_freeze_waiter(dir);
    return;
  }

  mdr->auth_pin(dir);

  MutationImpl::LockOpVec lov;
  CInode *diri = dir->inode;
  // 读锁稳定分片结构，两个写锁分别保护递归统计和直接计数。
  lov.add_rdlock(&diri->dirfragtreelock);
  lov.add_wrlock(&diri->nestlock);
  lov.add_wrlock(&diri->filelock);
  if (!mds->locker->acquire_locks(mdr, lov))
    return;

  // 必须补齐整个分片才能按目录项重算总量。
  if (!dir->is_complete()) {
    dir->fetch(new C_MDS_RetryRequest(this, mdr));
    return;
  }

  frag_info_t frag_info;
  nest_info_t nest_info;
  for (auto it = dir->begin(); it != dir->end(); ++it) {
    CDentry *dn = it->second;
    // 同名历史版本不参与当前目录计数。
    if (dn->last != CEPH_NOSNAP)
      continue;
    CDentry::linkage_t *dnl = dn->get_projected_linkage();
    if (dnl->is_primary()) {
      CInode *in = dnl->get_inode();
      // 主链接贡献已入账的递归统计，远程链接只增加本片文件数。
      nest_info.add(in->get_projected_inode()->accounted_rstat);
      if (in->is_dir())
	frag_info.nsubdirs++;
      else
	frag_info.nfiles++;
    } else if (dnl->is_remote())
      frag_info.nfiles++;
  }

  auto pf = dir->get_projected_fnode();
  bool good_fragstat = frag_info.same_sums(pf->fragstat);
  bool good_rstat = nest_info.same_sums(pf->rstat);
  // 两类合计都相符时无需投影或写日志。
  if (good_fragstat && good_rstat) {
    dout(10) << __func__ << " no corruption found" << dendl;
    mds->server->respond_to_request(mdr, 0);
    return;
  }

  auto _pf = dir->project_fnode(mdr);
  _pf->version = dir->pre_dirty();
  pf = _pf;

  mdr->ls = mds->mdlog->get_current_segment();
  EUpdate *le = new EUpdate(mds->mdlog, "repair_dirfrag");

  // 修复条目计数时保留较新的修改时间和变更属性。
  if (!good_fragstat) {
    if (pf->fragstat.mtime > frag_info.mtime)
      frag_info.mtime = pf->fragstat.mtime;
    if (pf->fragstat.change_attr > frag_info.change_attr)
      frag_info.change_attr = pf->fragstat.change_attr;
    _pf->fragstat = frag_info;
    // 将直接统计变化交给文件锁汇总，并挂入本日志段的脏目录队列。
    mds->locker->mark_updated_scatterlock(&diri->filelock);
    mdr->ls->dirty_dirfrag_dir.push_back(&diri->item_dirty_dirfrag_dir);
    mdr->add_updated_lock(&diri->filelock);
  }

  if (!good_rstat) {
    // 递归修改时间不能因重算计数而倒退。
    if (pf->rstat.rctime > nest_info.rctime)
      nest_info.rctime = pf->rstat.rctime;
    _pf->rstat = nest_info;
    // 嵌套锁单独追踪递归统计差量，避免遗漏向上级的传播。
    mds->locker->mark_updated_scatterlock(&diri->nestlock);
    mdr->ls->dirty_dirfrag_nest.push_back(&diri->item_dirty_dirfrag_nest);
    mdr->add_updated_lock(&diri->nestlock);
  }

  le->metablob.add_dir_context(dir);
  le->metablob.add_dir(dir, true);

  // 日志回调负责应用修复结果，提交后暂不结束内部请求。
  mds->mdlog->submit_entry(le, new C_MDC_RespondInternalRequest(this, mdr));
}

// 为目录 inode 统计修复单独登记请求并延续权威固定。
void MDCache::repair_inode_stats(CInode *diri)
{
  MDRequestRef mdr = request_start_internal(CEPH_MDS_OP_REPAIR_INODESTATS);
  mdr->auth_pin(diri); // already auth pinned by CInode::validate_disk_state()
  mdr->internal_op_private = diri;
  if (diri->scrub_is_in_progress())
    mdr->internal_op_finish = new C_MDC_ScrubRepaired(this, diri->get_scrub_header());
  else
    mdr->internal_op_finish = new C_MDSInternalNoop;
  repair_inode_stats_work(mdr);
}

// 通过分散锁重新汇集各分片统计，再用已入账值复核目录总量。
void MDCache::repair_inode_stats_work(const MDRequestRef& mdr)
{
  CInode *diri = static_cast<CInode*>(mdr->internal_op_private);
  dout(10) << __func__ << " " << *diri << dendl;

  if (!diri->is_auth()) {
    mds->server->respond_to_request(mdr, -ESTALE);
    return;
  }
  if (!diri->is_dir()) {
    mds->server->respond_to_request(mdr, -ENOTDIR);
    return;
  }

  MutationImpl::LockOpVec lov;

  // 已经登记日志段说明标脏阶段完成，重入只需继续取得读锁。
  if (mdr->ls) // already marked filelock/nestlock dirty ?
    goto do_rdlocks;

  // 先稳定叶子集合，再用写锁标记两类统计需要汇总。
  lov.add_rdlock(&diri->dirfragtreelock);
  lov.add_wrlock(&diri->nestlock);
  lov.add_wrlock(&diri->filelock);
  if (!mds->locker->acquire_locks(mdr, lov))
    return;

  // Fetch all dirfrags and mark filelock/nestlock dirty. This will tirgger
  // the scatter-gather process, which will fix any fragstat/rstat errors.
  {
    frag_vec_t leaves;
    diri->dirfragtree.get_leaves(leaves);
    for (const auto& leaf : leaves) {
      CDir *dir = diri->get_dirfrag(leaf);
      if (!dir) {
        ceph_assert(mdr->is_auth_pinned(diri));
        dir = diri->get_or_open_dirfrag(this, leaf);
      }
      // 已知损坏的分片不能参与修复计算，向上层返回输入输出错误。
      if (mds->damage_table.is_dirfrag_damaged(dir)) {
        mds->server->respond_to_request(mdr, -EIO);
        return;
      }
      if (dir->get_version() == 0) {
        ceph_assert(dir->is_auth());
        // 只读取分片头即可取得统计和版本，完成后再检查其余叶子。
        dir->fetch_keys({}, new C_MDS_RetryRequest(this, mdr));
        return;
      }
    }
  }

  // 标记修复阶段，并把两个待汇总的锁分别关联到当前日志段。
  diri->state_set(CInode::STATE_REPAIRSTATS);
  mdr->ls = mds->mdlog->get_current_segment();
  mds->locker->mark_updated_scatterlock(&diri->filelock);
  mdr->ls->dirty_dirfrag_dir.push_back(&diri->item_dirty_dirfrag_dir);
  mds->locker->mark_updated_scatterlock(&diri->nestlock);
  mdr->ls->dirty_dirfrag_nest.push_back(&diri->item_dirty_dirfrag_nest);

  // 释放先前写锁，后续读锁请求才能推动分散统计重新收集。
  mds->locker->drop_locks(mdr.get());

do_rdlocks:
  // force the scatter-gather process
  lov.clear();
  lov.add_rdlock(&diri->dirfragtreelock);
  lov.add_rdlock(&diri->nestlock);
  lov.add_rdlock(&diri->filelock);
  if (!mds->locker->acquire_locks(mdr, lov))
    return;

  // 读锁集合已齐，以下按同一分片树检查汇总结果。
  diri->state_clear(CInode::STATE_REPAIRSTATS);

  frag_info_t dir_info;
  nest_info_t nest_info;
  // 子目录总量包含目录自身，快照数还需考虑本目录快照域。
  nest_info.rsubdirs = 1; // it gets one to account for self
  if (const sr_t *srnode = diri->get_projected_srnode(); srnode)
    nest_info.rsnaps = srnode->snaps.size();

  {
    frag_vec_t leaves;
    diri->dirfragtree.get_leaves(leaves);
    for (const auto& leaf : leaves) {
      CDir *dir = diri->get_dirfrag(leaf);
      ceph_assert(dir);
      ceph_assert(dir->get_version() > 0);
      // 使用各分片已入账值核对 inode，避免把未上报差量算作已汇总数据。
      dir_info.add(dir->get_fnode()->accounted_fragstat);
      nest_info.add(dir->get_fnode()->accounted_rstat);
    }
  }

  if (!dir_info.same_sums(diri->get_inode()->dirstat) ||
      !nest_info.same_sums(diri->get_inode()->rstat)) {
    dout(10) << __func__ << " failed to fix fragstat/rstat on "
	     << *diri << dendl;
  }

  // 复核仍有差异时这里只记录情况，内部请求仍以零完成。
  mds->server->respond_to_request(mdr, 0);
}

void MDCache::rdlock_dirfrags_stats(CInode *diri, MDSInternalContext* fin)
{
  MDRequestRef mdr = request_start_internal(CEPH_MDS_OP_RDLOCK_FRAGSSTATS);
  mdr->auth_pin(diri); // already auth pinned by CInode::validate_disk_state()
  mdr->internal_op_private = diri;
  mdr->internal_op_finish = fin;
  return rdlock_dirfrags_stats_work(mdr);
}

void MDCache::rdlock_dirfrags_stats_work(const MDRequestRef& mdr)
{
  CInode *diri = static_cast<CInode*>(mdr->internal_op_private);
  dout(10) << __func__ << " " << *diri << dendl;
  if (!diri->is_auth()) {
    mds->server->respond_to_request(mdr, -ESTALE);
    return;
  }
  if (!diri->is_dir()) {
    mds->server->respond_to_request(mdr, -ENOTDIR);
    return;
  }

  MutationImpl::LockOpVec lov;
  lov.add_rdlock(&diri->dirfragtreelock);
  lov.add_rdlock(&diri->nestlock);
  lov.add_rdlock(&diri->filelock);
  if (!mds->locker->acquire_locks(mdr, lov))
    return;
  dout(10) << __func__ << " start dirfrags : " << *diri << dendl;

  mds->server->respond_to_request(mdr, 0);
  return;
}

void MDCache::flush_dentry(std::string_view path, Context *fin)
{
  if (is_readonly()) {
    dout(10) << __func__ << ": read-only FS" << dendl;
    fin->complete(-EROFS);
    return;
  }
  dout(10) << "flush_dentry " << path << dendl;
  MDRequestRef mdr = request_start_internal(CEPH_MDS_OP_FLUSH);
  filepath fp(path);
  mdr->set_filepath(fp);
  mdr->internal_op_finish = fin;
  flush_dentry_work(mdr);
}

class C_FinishIOMDR : public MDSContext {
protected:
  MDSRank *mds;
  MDRequestRef mdr;
  MDSRank *get_mds() override { return mds; }
public:
  C_FinishIOMDR(MDSRank *mds_, const MDRequestRef& mdr_) : mds(mds_), mdr(mdr_) {}
  void finish(int r) override { mds->server->respond_to_request(mdr, r); }
};

void MDCache::flush_dentry_work(const MDRequestRef& mdr)
{
  MutationImpl::LockOpVec lov;
  CInode *in = mds->server->rdlock_path_pin_ref(mdr, true);
  if (!in)
    return;

  ceph_assert(in->is_auth());
  in->flush(new C_FinishIOMDR(mds, mdr));
}


/**
 * Initialize performance counters with global perfcounter
 * collection.
 */
void MDCache::register_perfcounters()
{
    PerfCountersBuilder pcb(g_ceph_context, "mds_cache", l_mdc_first, l_mdc_last);

    pcb.add_u64_counter(l_mdc_dir_update, "dir_update",
                        "Directory replication directives");
    pcb.add_u64_counter(l_mdc_dir_update_receipt, "dir_update_receipt",
                        "Directory replication directives received");
    pcb.add_u64_counter(l_mdc_dir_try_discover, "dir_try_discover",
                        "Directory replication attempt to discover");
    pcb.add_u64_counter(l_mdc_dir_send_discover, "dir_send_discover",
                        "Directory replication discovery message sent");
    pcb.add_u64_counter(l_mdc_dir_handle_discover, "dir_handle_discover",
                        "Directory replication discovery message handled");

    // Stray/purge statistics
    pcb.add_u64(l_mdc_num_strays, "num_strays", "Stray dentries", "stry",
                PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64(l_mdc_num_recovering_enqueued,
                "num_recovering_enqueued", "Files waiting for recovery", "recy",
                PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64_counter(l_mdc_recovery_completed,
                        "recovery_completed", "File recoveries completed", "recd",
                        PerfCountersBuilder::PRIO_INTERESTING);

    // useful recovery queue statistics
    pcb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64(l_mdc_num_recovering_processing, "num_recovering_processing",
                "Files currently being recovered");
    pcb.add_u64(l_mdc_num_recovering_prioritized, "num_recovering_prioritized",
                "Files waiting for recovery with elevated priority");
    pcb.add_u64_counter(l_mdc_recovery_started, "recovery_started",
                        "File recoveries started");

    // along with other stray dentries stats
    pcb.add_u64(l_mdc_num_strays_delayed, "num_strays_delayed",
                "Stray dentries delayed");
    pcb.add_u64(l_mdc_num_strays_enqueuing, "num_strays_enqueuing",
                "Stray dentries enqueuing for purge");
    pcb.add_u64_counter(l_mdc_strays_created, "strays_created",
                        "Stray dentries created");
    pcb.add_u64_counter(l_mdc_strays_enqueued, "strays_enqueued",
                        "Stray dentries enqueued for purge");
    pcb.add_u64_counter(l_mdc_strays_reintegrated, "strays_reintegrated",
                        "Stray dentries reintegrated");
    pcb.add_u64_counter(l_mdc_strays_migrated, "strays_migrated",
                        "Stray dentries migrated");

    // low prio internal request stats
    pcb.add_u64_counter(l_mdss_ireq_quiesce_path, "ireq_quiesce_path",
                        "Internal Request type quiesce subvolume");
    pcb.add_u64_counter(l_mdss_ireq_quiesce_inode, "ireq_quiesce_inode",
                        "Internal Request type quiesce subvolume inode");
    pcb.add_u64_counter(l_mdss_ireq_enqueue_scrub, "ireq_enqueue_scrub",
                        "Internal Request type enqueue scrub");
    pcb.add_u64_counter(l_mdss_ireq_exportdir, "ireq_exportdir",
                        "Internal Request type export dir");
    pcb.add_u64_counter(l_mdss_ireq_flush, "ireq_flush",
                        "Internal Request type flush");
    pcb.add_u64_counter(l_mdss_ireq_fragmentdir, "ireq_fragmentdir",
                        "Internal Request type fragmentdir");
    pcb.add_u64_counter(l_mdss_ireq_fragstats, "ireq_fragstats",
                        "Internal Request type frag stats");
    pcb.add_u64_counter(l_mdss_ireq_inodestats, "ireq_inodestats",
                        "Internal Request type inode stats");

    // uninline op stats
    pcb.add_u64_counter(l_mdc_uninline_started, "uninline_started",
                        "Internal Counter type uninline started");
    pcb.add_u64_counter(l_mdc_uninline_succeeded, "uninline_succeeded",
                        "Internal Counter type uninline succeeded");
    pcb.add_u64_counter(l_mdc_uninline_write_failed, "uninline_write_failed",
                        "Internal Counter type uninline write failed");

    pcb.add_u64_counter(l_mdc_cache_trim_throttle, "cache_trim_throttle",
                        "Cache trim throttle counter", "ctt",
                        PerfCountersBuilder::PRIO_INTERESTING);

    logger.reset(pcb.create_perf_counters());
    g_ceph_context->get_perfcounters_collection()->add(logger.get());
    recovery_queue.set_logger(logger.get());
    stray_manager.set_logger(logger.get());
}

/**
 * Call this when putting references to an inode/dentry or
 * when attempting to trim it.
 *
 * If this inode is no longer linked by anyone, and this MDS
 * rank holds the primary dentry, and that dentry is in a stray
 * directory, then give up the dentry to the StrayManager, never
 * to be seen again by MDCache.
 *
 * @param delay if true, then purgeable inodes are stashed til
 *              the next trim(), rather than being purged right
 *              away.
 */
// 只评估无链接、非基础且允许写入的对象，恢复早期暂不推进清理。
void MDCache::maybe_eval_stray(CInode *in, bool delay) {
  if (in->get_inode()->nlink > 0 || in->is_base() || is_readonly() ||
      mds->get_state() <= MDSMap::STATE_REJOIN)
    return;

  CDentry *dn = in->get_projected_parent_dn();

  // 已进入清除流程的目录项不能重复入队。
  if (dn->state_test(CDentry::STATE_PURGING)) {
    /* We have already entered the purging process, no need
     * to re-evaluate me ! */
    return;
  }

  // 按投影父目录确认仍在暂存区，调用方可要求延迟评估。
  if (dn->get_dir()->get_inode()->is_stray()) {
    if (delay)
      stray_manager.queue_delayed(dn);
    else
      stray_manager.eval_stray(dn);
  }
}

// 暂存目录只在本地权威且未冻结时尝试移除分片中的目录项。
void MDCache::clear_dirty_bits_for_stray(CInode* diri) {
  dout(10) << __func__ << " " << *diri << dendl;
  ceph_assert(diri->get_projected_parent_dir()->inode->is_stray());
  auto&& ls = diri->get_dirfrags();
  for (auto &p : ls) {
    if (p->is_auth() && !(p->is_frozen() || p->is_freezing()))
      p->try_remove_dentries_for_stray();
  }
  // 仍有快照域时保留历史统计所需的脏状态。
  if (!diri->snaprealm) {
    if (diri->is_auth())
      diri->clear_dirty_rstat();
    diri->clear_scatter_dirty();
  }
}

// 异步打断会阻塞静默的分片准备，避免在遍历目录过程中直接改变分片表。
void MDCache::quiesce_overdrive_fragmenting_async(CDir* dir) {
  if (!dir || !dir->state_test(CDir::STATE_FRAGMENTING)) {
    return;
  }
  dout(20) << __func__ << ": will check fragmenting dir " << *dir << dendl;

  auto diri = dir->get_inode();
  auto mydf = dir->dirfrag();
  for (auto it = fragments.lower_bound({diri->ino(), {}});
      it != fragments.end() && it->first.ino == diri->ino();
      ++it) {
    if (it->first.frag.contains(mydf.frag)) {
      dout(20) << __func__ << ": dirfrag " << it->first << " contains my dirfrag " << mydf << dendl;
      auto const& mdr = it->second.mdr;

      dout(10) << __func__ << ": will schedule an async abort_if_freezing for mdr " << *mdr << dendl;
      mds->queue_waiter(new MDSInternalContextWrapper(mds, new LambdaContext([this, basefrag=it->first, mdr](){
        // 排队期间分片请求可能已经结束，先确认请求仍存活。
        if (!mdr->is_live()) {
          dout(20) << "quiesce_overdrive_fragmenting_async: bailing out, mdr " << *mdr << "is dead: " << mdr->dead << "; killed: " << mdr->killed << dendl;
          return;
        }
        // 同一基分片可能已开始下一次调整，必须同时匹配原请求。
        if (auto it = fragments.find(basefrag); it != fragments.end() && it->second.mdr == mdr) {
          if (it->second.all_frozen) {
            dout(20) << "quiesce_overdrive_fragmenting_async: too late, won't abort mdr " << *mdr << dendl;
          } else {
            dout(20) << "quiesce_overdrive_fragmenting_async: will abort mdr " << *mdr << dendl;
            // 尚未全部冻结时借用分片中止路径解除冻结并重新排队。
            mdr->aborted = true;
            dispatch_fragment_dir(mdr);
          }
        }
      })));

      // there can't be (shouldn't be) more than one containing fragment
      break;
    }
  }
}

// 按 inode 递归静默，子请求完成通知和解除静默是两个独立时点。
void MDCache::dispatch_quiesce_inode(const MDRequestRef& mdr)
{
  // 完成通知已经交出时忽略重复调度。
  if (mdr->internal_op_finish == nullptr) {
    dout(20) << __func__ << " " << *mdr << " already finished quiesce" << dendl;
    return;
  }

  auto& qis = *static_cast<QuiesceInodeStateRef*>(mdr->internal_op_private);
  auto& qrmdr = qis->qrmdr;
  auto& qops = qrmdr->more()->quiesce_ops;
  auto& qs = *qis->qs;
  auto& delay = qis->delay;
  auto& splitauth = qis->splitauth;

  auto ino = mdr->get_filepath().get_ino();
  CInode *in = get_inode(ino);
  // 在取得锁和固定之前对象可能已被淘汰，撤销去重记录以允许以后重新加入。
  if (in == nullptr) {
    dout(20) << " failed to lookup " << ino << dendl;
    /* It has been trimmed from cache before we could acquire locks/pins, complete quietly. */
    qops.erase(ino); // allow a future try if it comes back into cache
    qs.inc_inodes_dropped();
    mds->server->respond_to_request(mdr, 0);
    return;
  }

  // 隔离操作沿用递归调度框架，单独执行能力重估和客户端通知。
  if (qis->quarantine) {
    // Quarantine mode: reuse the quiesce subtree walk pattern but use
    // eval/issue_caps for cap revocation based on the quarantine cap mask,
    // revoking all caps except PIN.
    dout(20) << __func__ << " " << *mdr << " quarantine cap revocation for " << *in << dendl;

    auto *parent_dn = in->get_projected_parent_dn();
    // 只豁免隔离根直属的特殊元数据名称，不能仅凭同名判断。
    bool is_meta = parent_dn && parent_dn->get_name() == ".meta" &&
                   parent_dn->get_dir()->get_inode()->ino() == qis->qtine_root_ino;

    if (!is_meta && in->is_any_caps()) {
      // 若锁评估没有代为发放能力，则显式更新客户端能力。
      if (!mds->locker->eval(in, CEPH_CAP_LOCKS)) {
        mds->locker->issue_caps(in);
      }
      if (qis->qtine_op == QUARANTINE_DEL) {
        for (auto& [client, cap] : in->get_client_caps()) {
          // clients without quarantine support do not know the message; they
          // get their caps back via issue_caps() above.
          // 解除隔离通知只发送给声明支持此特性的会话。
          if (!cap.get_session()->info.has_feature(CEPHFS_FEATURE_QUARANTINE)) {
            continue;
          }
          dout(20) << __func__ << " sending MQuarantineDisable for inode "
                   << in->ino() << " to client " << client << dendl;
          auto msg = make_message<MQuarantineDisable>();
          msg->ino = in->ino();
          mds->send_message_client_counted(msg, cap.get_session());
        }
      }
    }

    // 解除隔离时放行先前挂在该 inode 上的等待者。
    if (qis->qtine_op == QUARANTINE_DEL) {
      in->finish_waiting(CInode::WAIT_QUARANTINE);
    }

    if (in->is_dir()) {
      MDSGatherBuilder gather(g_ceph_context, new C_MDS_RetryRequest(this, mdr));
      std::vector<MDRequestRef> todispatch;
      for (auto& dir : in->get_dirfrags()) {
        // 隔离遍历仅从本地权威分片派生子请求。
        if (!dir->is_auth()) {
          continue;
        }
        for (auto& [dnk, dn] : *dir) {
          auto* cin = dn->get_projected_inode();
          // 空项和历史版本无需参与当前能力撤销。
          if (!cin || !cin->is_head()) {
            continue;
          }
          if (qops.count(cin->ino())) {
            continue;
          }
          dout(10) << __func__ << ": scheduling quarantine cap revocation for " << *cin << dendl;

          MDRequestRef qimdr = request_start_internal(CEPH_MDS_OP_QUIESCE_INODE);
          qimdr->set_filepath(filepath(cin->ino()));
          qimdr->internal_op_finish = gather.new_sub();
          qimdr->internal_op_private = new QuiesceInodeStateRef(qis);
          // 先加入全树共享的去重表，再分派子请求以避免重复进入。
          qops[cin->ino()] = qimdr->reqid;
          qs.inc_inodes();
          todispatch.push_back(qimdr);
        }
      }
      for (auto& qimdr : todispatch) {
        dispatch_request(qimdr);
        if (!(qs.inc_heartbeat_count() % mds->heartbeat_reset_grace())) {
          mds->heartbeat_reset();
        }
      }
      // 等已登记的子任务全部完成后重新分派父任务。
      if (gather.has_subs()) {
        mdr->mark_event("quarantine cap revocation children");
        dout(20) << __func__ << ": waiting for quarantine sub-ops to gather" << dendl;
        gather.activate();
        return;
      }
    }

    qs.inc_inodes_quiesced();
    auto* c = mdr->internal_op_finish;
    // 先清除完成指针再通知上级，避免同步取消再次调用同一回调。
    mdr->internal_op_finish = nullptr;
    mdr->result = 0;
    c->complete(0);
    return;
  }

  dout(20) << __func__ << " " << *mdr << " quiescing " << *in << dendl;

  // 近期静默工作量超过阈值时按配置的毫秒间隔延后重试。
  if (quiesce_counter.get() > quiesce_threshold) {
    dout(20) << __func__
             << " quiesce counter " << quiesce_counter
             << " threshold (" << quiesce_threshold
             << ") reached: scheduling retry" << dendl;
    mds->timer.add_event_after(quiesce_sleep, new C_MDS_RetryRequest(this, mdr));
    return;
  }
  quiesce_counter.hit();

  /* Acquire cap-related locks. This pushes the lock state in the right
   * direction.
   *
   * The quiescelock, once held exclusively, prevents future operations from
   * acquiring the cap-related locks. It also prevents issuance of caps to
   * clients.
   *
   * Because we're dropping the cap-related locks, other MDS can still complete
   * operations requiring those locks or issue caps. This protocol necessarily
   * requires that all ranks cooperatively quiesce the same tree. This is
   * effected through the QuiesceDB.
   *
   * The xlock on the quiescelock is important to prevent future requests from
   * blocking on other inode locks while holding path traversal locks.  See dev
   * doc doc/dev/mds_internals/quiesce.rst for more details.
   */

  ceph_assert(in->is_auth() || splitauth);

  // 重入自己的静默操作可以继续，遇到别的持有者则报告操作进行中。
  if (in->is_quiesced()) {
    auto qimdr = get_quiesce_inode_op(in);
    if (qimdr != mdr) {
      dout(5) << __func__ << ": already quiesced by " << *qimdr << dendl;
      qs.add_failed(mdr, -EINPROGRESS);
      mds->server->respond_to_request(mdr, -EINPROGRESS);
      return;
    }
  }

  if (!(mdr->locking_state & MutationImpl::ALL_LOCKED)) {
    MutationImpl::LockOpVec lov;

    // 独占静默锁阻止冲突操作，策略读锁稳定随后读取的静默阻断标记。
    lov.add_xlock(&in->quiescelock); /* !! */
    lov.add_rdlock(&in->policylock); /* for F_QUIESCE_BLOCK test */

    if (in->is_auth()) {
      if (splitauth) {
        // xlock the file to let the Fb clients stay with buffered writes.
        // While this will unnecesarily revoke rd caps, it's not as
        // big of an overhead compared to having the Fb clients flush
        // their buffers, which evidently can lead to the quiesce timeout
        // We'll drop the lock after all clients conform to this request
        // so the file will be still readable during the quiesce after
        // the interested clients receive their Fr back
        //
        // NB: this will also wrlock the versionlock
        // 分权模式短暂独占文件锁，允许已有缓冲写客户端避免立即刷空缓冲。
        lov.add_xlock(&in->filelock);
      } else {
        // if splitauth == false then we won't drop the lock after acquisition (see below)
        // we can't afford keeping it as xlock for a long time, so we'll have to deal
        // with the potential quiesce timeout on high-load systems.
        // The reason we're OK with this is that splitauth is enabled by default,
        // and really should not be ever disabled outside of the test setups
        // TODO: consider removing the `splitauth` config option completely.
        // 非分权模式要长期保留文件锁，改用读锁避免长期独占。
        lov.add_rdlock(&in->filelock);
      }
      // The rest of caps-related locks - rdlock to revoke write caps
      // 同时取得属性、链接和扩展属性读锁，推动对应写能力收回。
      lov.add_rdlock(&in->authlock);
      lov.add_rdlock(&in->linklock);
      lov.add_rdlock(&in->xattrlock);
    } else {
      // replica will follow suite and move to LOCK_LOCK state
      // as a result of the auth taking the above locks.
    }

    // 锁集合尚未满足时停在此处，不能提前递归访问子目录。
    if (!mds->locker->acquire_locks(mdr, lov, nullptr, false, true)) {
      return;
    }
    mdr->locking_state |= MutationImpl::ALL_LOCKED;

    // 策略阻止深入时释放锁但保留权威固定，并向上层报告此分支已处理。
    if (in->get_projected_inode()->get_quiesce_block()) {
      dout(10) << __func__ << " quiesce is blocked for this inode; dropping locks!" << dendl;
      mdr->mark_event("quiesce blocked");
      mds->locker->drop_locks(mdr.get());
      /* keep authpins! */
      qs.inc_inodes_blocked();
      auto* c = mdr->internal_op_finish;
      mdr->internal_op_finish = nullptr; // prevent ::request_kill recursion
      c->complete(0);
      return;
    }

    // 分权模式取得静默锁后，可归还用于约束能力的临时锁。
    if (in->is_auth() && splitauth) {
      /* Once we have the queiscelock, we no longer need these locks.  However,
       * if splitauth==false, the replicas do not try quiescing so we must keep
       * them locked.
       */
      mds->locker->drop_lock(mdr.get(), &in->authlock);
      mds->locker->drop_lock(mdr.get(), &in->filelock);
      // versionlock will be taken automatically for the file xlock.
      // We don't really need it, but it doesn't make sense to
      // change the Locker logic just for this flow
      // 文件独占锁附带取得的版本锁也要一并归还。
      mds->locker->drop_lock(mdr.get(), &in->versionlock);
      mds->locker->drop_lock(mdr.get(), &in->linklock);
      mds->locker->drop_lock(mdr.get(), &in->xattrlock);
    }

    // The quiescelock doesn't attempt to take remote authpins,
    // but one could have been acquired when rdlock-ing the policylock.
    // We are calling drop_remote_locks here to get rid of any remote
    // authpins. That's the only side effect of this call, since we
    // aren't really holding any remote locks (x/wr)
    // See https://tracker.ceph.com/issues/66152 for more info.
    // 策略读锁可能间接取得远端权威固定，静默期间不再需要继续占用。
    mds->locker->request_drop_remote_locks(mdr);
  }

  if (in->is_dir()) {
    for (auto& dir : in->get_dirfrags()) {
      // 未开启分权时遇到非本地权威分片，无法独自完成整个目录的静默。
      if (!dir->is_auth() && !splitauth) {
        dout(5) << "auth is split and splitauth is false: " << *dir << dendl;
        qs.add_failed(mdr, -EPERM);
        mds->server->respond_to_request(mdr, -EPERM);
        return;
      }
    }
    MDSGatherBuilder gather(g_ceph_context, new C_MDS_RetryRequest(this, mdr));
    std::vector<MDRequestRef> todispatch;
    for (auto& dir : in->get_dirfrags()) {
      dout(25) << " iterating " << *dir << dendl;
      // we could be woken up by a finished fragmenting that's now cleaning up
      // and completing the waiter list, so we should attempt the abort asynchronosuly
      // 先推动阻塞静默的分片和迁出操作退出，再遍历投影子项。
      quiesce_overdrive_fragmenting_async(dir);
      migrator->quiesce_overdrive_export(dir);
      for (auto& [dnk, dn] : *dir) {
        dout(25) << " evaluating (" << dnk << ", " << *dn << ")" << dendl;
        auto* in = dn->get_projected_inode();
        if (!in) {
          dout(25) << " skipping dentry: " << *dn << dendl;
          continue;
        } else if (!in->is_head()) {
          dout(25) << " skipping non-head inode: " << *in << dendl;
          continue;
        // 同一 inode 可由多个名称到达，共享表确保每个对象只启动一次。
        } else if (auto it = qops.find(in->ino()); it != qops.end()) {
          dout(25) << " existing quiesce metareqid: "  << it->second << dendl;
          continue;
        }
        dout(10) << __func__ << ": scheduling op to quiesce " << *in << dendl;

        MDRequestRef qimdr = request_start_internal(CEPH_MDS_OP_QUIESCE_INODE);
        qimdr->set_filepath(filepath(in->ino()));
        // 子请求持有汇聚回调及共享状态，完成后父请求重新检查目录。
        qimdr->internal_op_finish = gather.new_sub();
        qimdr->internal_op_private = new QuiesceInodeStateRef(qis);
        qops[in->ino()] = qimdr->reqid;
        qs.inc_inodes();
        // 延迟按毫秒配置，零延迟的子任务先收集到遍历结束再启动。
        if (delay > 0ms) {
          mds->timer.add_event_after(delay, new LambdaContext([cache=this,qimdr](int r) {
            cache->dispatch_request(qimdr);
          }));
        } else {
          todispatch.push_back(qimdr);
        }
      }
    }
    for (auto& qimdr : todispatch) {
      dispatch_request(qimdr);
      if (!(qs.inc_heartbeat_count() % mds->heartbeat_reset_grace())) {
        mds->heartbeat_reset();
      }
    }
    // 本轮新增了子任务时暂停父请求，等待最后一个子任务唤醒。
    if (gather.has_subs()) {
      mdr->mark_event("quiescing children");
      dout(20) << __func__ << ": waiting for sub-ops to gather" << dendl;
      gather.activate();
      return;
    }
  }

  if (in->is_auth()) {
    dout(10) << __func__ << " " << *mdr << " quiesce complete of " << *in << dendl;
    mdr->mark_event("quiesce complete");
  } else {
    dout(10) << __func__ << " " << *mdr << " non-auth quiesce complete of " << *in << dendl;
    mdr->mark_event("quiesce complete for non-auth inode");
  }

  qs.inc_inodes_quiesced();
  auto* c = mdr->internal_op_finish;
  // 仅交出完成通知，保留活动请求和锁直到根请求被终止。
  mdr->internal_op_finish = nullptr; // prevent ::request_kill recursion
  mdr->result = 0;
  c->complete(0);

  /* do not respond/complete so locks are not lost, parent request will complete */
}

// 对已静默目录后来出现的当前版本子对象补发静默请求。
void MDCache::add_quiesce(CInode* parent, CInode* in)
{
  ceph_assert(parent->is_quiesced());
  auto mdr = get_quiesce_inode_op(parent);

  auto& qis = *static_cast<QuiesceInodeStateRef*>(mdr->internal_op_private);
  auto& qrmdr = qis->qrmdr;
  auto& qs = *qis->qs;
  auto& qops = qrmdr->more()->quiesce_ops;

  if (!in->is_head()) {
    dout(25) << " skipping non-head inode: " << *in << dendl;
    return;
  } else if (auto it = qops.find(in->ino()); it != qops.end()) {
    dout(25) << __func__ << ": existing quiesce metareqid: "  << it->second << dendl;
    return;
  }
  dout(10) << __func__ << ": scheduling op to quiesce " << *in << dendl;

  MDRequestRef qimdr = request_start_internal(CEPH_MDS_OP_QUIESCE_INODE);
  qimdr->set_filepath(filepath(in->ino()));
  // 新增对象不再加入原先的完成屏障，但仍受根请求统一清理。
  qimdr->internal_op_finish = new LambdaContext([](int r) {});
  qimdr->internal_op_private = new QuiesceInodeStateRef(qis);
  qops[in->ino()] = qimdr->reqid;
  qs.inc_inodes();
  dispatch_request(qimdr);
  if (!(qs.inc_heartbeat_count() % mds->heartbeat_reset_grace())) {
    mds->heartbeat_reset();
  }
}

// 解析静默根路径并汇总递归结果，成功后由调用方决定何时解除。
void MDCache::dispatch_quiesce_path(const MDRequestRef& mdr)
{
  // 本 rank 尚未活跃时以可重试错误结束此次内部请求。
  if (!mds->is_active()) {
    dout(20) << __func__ << " is not active!" << dendl;
    mds->server->respond_to_request(mdr, -EAGAIN);
    return;
  }

  ceph_assert(mdr->internal_op_finish);

  dout(5) << __func__ << ": dispatching " << *mdr << dendl;

  C_MDS_QuiescePath* qfinisher = static_cast<C_MDS_QuiescePath*>(mdr->internal_op_finish);
  ceph_assert(qfinisher->mdr == mdr);
  auto& qs = *qfinisher->qs;
  auto delay = g_conf().get_val<std::chrono::milliseconds>("mds_cache_quiesce_delay");
  auto splitauth = g_conf().get_val<bool>("mds_cache_quiesce_splitauth");

  QuiesceInodeStateRef qis = std::make_shared<QuiesceInodeState>();
  *qis = {mdr, qfinisher->qs, delay, splitauth,
          qfinisher->quarantine, qfinisher->qtine_op, qfinisher->qtine_root_ino};

  CInode* rooti = nullptr;
  // 路径等待时允许释放已有锁，并通过发现把所需对象取回本地。
  CF_MDS_RetryRequestFactory cf(this, mdr, true);
  static const int ptflags = 0
    | MDS_TRAVERSE_DISCOVER
    | MDS_TRAVERSE_RDLOCK_PATH
    | MDS_TRAVERSE_WANT_INODE
    ;

  CDir* curdir = nullptr;
  int r = path_traverse(mdr, cf, mdr->get_filepath(), ptflags, nullptr, &rooti, &curdir);
  // 遍历被挂起时检查当前分片是否正与静默相互阻塞。
  if (r > 0) {
    // since we may be on the unfreeze waiter list,
    // we should abort fragmenting asynchronously
    quiesce_overdrive_fragmenting_async(curdir);
    return;
  } else if (r < 0) {
    mds->server->respond_to_request(mdr, r);
    return;
  }

  auto rootino = rooti->ino();

  {
    int myrc = 0;
    // 重试回调不传递子请求错误，遍历共享失败记录后用最后读到的错误应答。
    for (auto& [qimdr, rc] : qs.get_failed()) {
      dout(5) << __func__ << ": op " << *qimdr << " failed with " << rc << "!" << dendl;
      myrc = rc;
    }
    if (myrc) {
      mds->server->respond_to_request(mdr, myrc);
      return;
    }
  }

  // 不分权的普通静默在非本地权威根上无需启动递归，隔离操作例外。
  if (!rooti->is_auth() && !splitauth && !qfinisher->quarantine) {
    dout(5) << __func__ << ": skipping recursive quiesce of path for non-auth inode" << dendl;
    mdr->mark_event("quiesce complete for non-auth tree");
  } else if (auto& qops = mdr->more()->quiesce_ops; qops.count(rootino) == 0) {
    mdr->mark_event("quiescing root");
    MDRequestRef qimdr = request_start_internal(CEPH_MDS_OP_QUIESCE_INODE);
    qimdr->set_filepath(filepath(rootino));
    // 根 inode 子请求完成后重新进入路径请求汇总结果。
    qimdr->internal_op_finish = new C_MDS_RetryRequest(this, mdr);
    qimdr->internal_op_private = new QuiesceInodeStateRef(qis);
    qops[rootino] = qimdr->reqid;
    qs.inc_inodes();
    if (delay > 0ms) {
      mds->timer.add_event_after(delay, new LambdaContext([cache=this,qimdr](int r) {
        cache->dispatch_request(qimdr);
      }));
    } else {
      dispatch_request(qimdr);
    }
    return;
  } else {
    dout(5) << __func__ << ": fully quiesced "  << *rooti << dendl;
    mdr->mark_event("quiesce complete");
  }

  mdr->result = 0;
  if (qfinisher) {
    // 先摘下完成回调，调用方在回调内终止请求也不会重复通知。
    mdr->internal_op_finish = nullptr; // prevent ::request_kill recursion
    qfinisher->complete(0);
  }

  /* caller kills this op */
}

// 登记长期路径请求并返回控制引用，可按毫秒延后第一次分派。
MDRequestRef MDCache::quiesce_path(filepath p, C_MDS_QuiescePath* c, Formatter *f, std::chrono::milliseconds delay) {
  MDRequestRef mdr = request_start_internal(CEPH_MDS_OP_QUIESCE_PATH);
  mdr->set_filepath(p);
  mdr->internal_op_finish = c;
  c->mdr = mdr;

  if (delay > 0ms) {
    mds->timer.add_event_after(delay, new LambdaContext([cache=this,mdr=mdr](int r) {
      cache->dispatch_request(mdr);
    }));
  } else {
    dispatch_request(mdr);
  }

  return mdr;
}

void MDCache::dispatch_lock_path(const MDRequestRef& mdr)
{
  CF_MDS_RetryRequestFactory cf(this, mdr, true);
  auto& lps = *static_cast<LockPathState*>(mdr->internal_op_private);
  CInode* in = lps.in;

  if (!in) {
    static const int ptflags = 0
      | MDS_TRAVERSE_DISCOVER
      | MDS_TRAVERSE_RDLOCK_PATH
      | MDS_TRAVERSE_WANT_INODE
      ;
    
    // TODO: honor `lps.dont_block` in the path traverse?
    int r = path_traverse(mdr, cf, mdr->get_filepath(), ptflags, nullptr, &in);
    if (r > 0)
      return;
    if (r < 0) {
      mds->server->respond_to_request(mdr, r);
      return;
    }
    lps.in = in;
  }

  // since we have our inode, let's drop all locks from the traversal,
  // because ideally, we only want to hold the locks from the command
  mds->locker->drop_locks(mdr.get());

  mdr->mark_event("acquired target inode");

  MutationImpl::LockOpVec lov;
  for (const auto &lock : lps.config.locks) {
    auto colonps = lock.find(':');
    if (colonps == std::string::npos) {
      mds->server->respond_to_request(mdr, -EINVAL);
      return;
    }
    auto lock_type = lock.substr(0, colonps);
    auto lock_kind = lock.substr(colonps+1, lock.size());
    dout(20) << "lock: " << lock_type << " " << lock_kind << dendl;

    SimpleLock* l;
    if (lock_type == "quiesce") {
      l = &in->quiescelock;
    } else if (lock_type == "snap") {
      l = &in->snaplock;
    } else if (lock_type == "policy") {
      l = &in->policylock;
    } else if (lock_type == "file") {
      l = &in->filelock;
    } else if (lock_type == "nest") {
      l = &in->nestlock;
    } else if (lock_type == "dft") {
      l = &in->dirfragtreelock;
    } else if (lock_type == "auth") {
      l = &in->authlock;
    } else if (lock_type == "link") {
      l = &in->linklock;
    } else if (lock_type == "xattr") {
      l = &in->xattrlock;
    } else if (lock_type == "flock") {
      l = &in->flocklock;
    } else {
      mds->server->respond_to_request(mdr, -EINVAL);
      return;
    }

    if (lock_kind.size() != 1) {
      mds->server->respond_to_request(mdr, -EINVAL);
      return;
    }

    switch (lock_kind[0]) {
      case 'r':
        lov.add_rdlock(l);
        break;
      case 'w':
        lov.add_wrlock(l);
        break;
      case 'x':
        lov.add_xlock(l);
        break;
      default:
        mds->server->respond_to_request(mdr, -EINVAL);
        return;
    }
  }

  if (!mds->locker->acquire_locks(mdr, lov, lps.config.ap_freeze ? in : nullptr, lps.config.ap_dont_block, true)) {
    if (lps.config.ap_dont_block && mdr->aborted) {
      mds->server->respond_to_request(mdr, -EAGAIN);
    }
    return;
  }

  if (!lps.config.ap_freeze) {
    // go stealth
    mdr->drop_local_auth_pins();
  }

  mdr->mark_event("object locked");
  mdr->result = 0;
  if (auto c = mdr->internal_op_finish) {
    mdr->internal_op_finish = nullptr;
    c->complete(0);
  }
  /* deliberately leak until killed */
}

MDRequestRef MDCache::lock_path(LockPathConfig config, std::function<void(MDRequestRef const& mdr)> on_locked)
{
  MDRequestRef mdr = request_start_internal(CEPH_MDS_OP_LOCK_PATH);
  mdr->set_filepath(config.fpath);
  if (on_locked) {
    mdr->internal_op_finish = new LambdaContext([mdr, cb = std::move(on_locked)](int rc) {
      cb(mdr);
    });
  }
  auto config_lifetime = config.lifetime;
  mdr->internal_op_private = new LockPathState{std::move(config)};
  // config was just moved so is in an undefined state
  if (config_lifetime) {
    mds->timer.add_event_after(*config_lifetime, new LambdaContext([this, mdr]() {
      if (!mdr->result && !mdr->aborted && !mdr->killed && !mdr->dead) {
        mdr->result = -ECANCELED;
        request_kill(mdr);
      }
    }));
  }
  dispatch_request(mdr);
  return mdr;
}

bool MDCache::dump_inode(Formatter *f, uint64_t number) {
  CInode *in = get_inode(number);
  if (!in) {
    return false;
  }
  f->open_object_section("inode");
  in->dump(f, CInode::DUMP_DEFAULT | CInode::DUMP_PATH);
  f->close_section();
  return true;
}

void MDCache::dump_dir(Formatter *f, CDir *dir, bool dentry_dump) {
  f->open_object_section("dir");
  dir->dump(f, dentry_dump ? CDir::DUMP_ALL : CDir::DUMP_DEFAULT);
  f->close_section();
}

// 按新成员规模重算临时分布策略，并重新检查曾因目标越界而推迟的导出。
void MDCache::handle_mdsmap(const MDSMap &mdsmap, const MDSMap &oldmap) {
  const mds_rank_t max_mds = mdsmap.get_max_mds();

  // update the ephemeral distributed pin split floor before (re)queueing any
  // export pins below, since queue_export_pin() consults it to decide whether
  // a directory needs to be split further
  // 只有一个 rank 时无需通过分片分散目标。
  if (max_mds <= 1) {
    export_ephemeral_dist_frag_bits = 0;
  } else {
    double want = g_conf().get_val<double>("mds_export_ephemeral_distributed_factor");
    want *= max_mds;
    unsigned n = 0;
    // 选择能覆盖目标桶数的最小前缀位数。
    while ((1U << n) < (unsigned)want)
      ++n;
    export_ephemeral_dist_frag_bits = n;
  }

  // process export_pin_delayed_queue whenever a new MDSMap received
  auto &q = export_pin_delayed_queue;
  for (auto it = q.begin(); it != q.end(); ) {
    auto *in = *it;
    mds_rank_t export_pin = in->get_export_pin(false);
    dout(10) << " delayed export_pin=" << export_pin << " on " << *in 
             << " max_mds=" << max_mds << dendl;
    // 目标编号仍超出新范围的对象继续留在延迟队列。
    if (export_pin >= mdsmap.get_max_mds()) {
      it++;
      continue;
    }

    in->state_clear(CInode::STATE_DELAYEDEXPORTPIN);
    // 先移出延迟集合再重新排队，避免同一对象同时出现在两处。
    it = q.erase(it);
    in->queue_export_pin(export_pin);
  }

  // 成员数变化可能改变哈希归属，复制集合后逐一重估临时策略。
  if (mdsmap.get_max_mds() != oldmap.get_max_mds()) {
    dout(10) << "Checking ephemerally pinned directories for redistribute due to max_mds change." << dendl;
    /* copy to vector to avoid removals during iteration */
    std::vector<CInode*> migrate;
    migrate.assign(export_ephemeral_pins.begin(), export_ephemeral_pins.end());
    for (auto& in : migrate) {
      in->maybe_export_pin();
    }
  }
}

// 普通淘汰要求缓存已经开放且没有尚待完成的重连。
bool MDCache::is_ready_to_trim_cache(void)
{
  // null rejoin_done means rejoin has finished and all the rejoin acks
  // have been well received.
  return is_open() && !rejoin_done;
}

// 独立维护线程按各自间隔执行缓存收缩和堆内存归还。
void MDCache::upkeep_main(void)
{
  ceph_pthread_setname("mds-cache-trim");
  // 维护互斥量保护条件等待和退出协调，访问元数据还需取得 rank 主锁。
  std::unique_lock lock(upkeep_mutex);

  // create a "memory model" for the upkeep thread. The object maintains
  // the relevant '/proc' files open. We only check for a failure to open
  // the files once, and then we'll just keep the object around.
  upkeep_memory_stats = MemoryModel{};

  // get initial sample upon thread creation
  {
    auto maybe_base = upkeep_memory_stats->full_sample();
    if (!maybe_base) {
      dout(1) << fmt::format(
		     "{}: Failed to get initial memory sample ({}). No more "
		     "sampling will be attempted",
		     __func__, maybe_base.error())
	      << dendl;
      upkeep_memory_stats = std::nullopt;
    } else {
      upkeep_mem_baseline = *maybe_base;
    }
  }

  while (!upkeep_trim_shutdown.load()) {
    auto now = clock::now();
    auto since = now-upkeep_last_trim;
    // 配置以秒给出，经过间隔的九成就允许执行本轮维护。
    auto trim_interval = clock::duration(g_conf().get_val<std::chrono::seconds>("mds_cache_trim_interval"));
    if (since >= trim_interval*.90) {
      // 先放维护互斥量再取主锁，随后按主锁在前的顺序重新持有两把锁。
      lock.unlock(); /* mds_lock -> upkeep_mutex */
      std::scoped_lock mds_lock(mds->mds_lock);
      lock.lock();
      // 换锁窗口内可能已收到退出通知，不能直接开始访问缓存。
      if (upkeep_trim_shutdown.load())
        return;
      {
        MDSPhaseTracker::Timer phase_timer(&mds->phase_tracker, l_mdsp_cache_memory);
        check_memory_usage();
      }
      if (mds->is_cache_trimmable()) {
        dout(20) << "upkeep thread trimming cache; last trim " << since << " ago" << dendl;
        bool active_with_clients = mds->is_active() || mds->is_clientreplay() || mds->is_stopping();
        // 只有可能持有客户端状态的阶段才清理到期租约。
        if (active_with_clients) {
          MDSPhaseTracker::Timer phase_timer(&mds->phase_tracker, l_mdsp_client_leases);
          trim_client_leases();
        }
        // 热备重放可以独立进入淘汰流程，不依赖普通缓存开放条件。
        if (is_ready_to_trim_cache() || mds->is_standby_replay()) {
          MDSPhaseTracker::Timer phase_timer(&mds->phase_tracker, l_mdsp_cache_trim);
          trim();
        }
        if (active_with_clients) {
          MDSPhaseTracker::Timer phase_timer(&mds->phase_tracker, l_mdsp_client_recall);
          // 平时检查持有上限和活跃性，缓存过满时追加收回客户端状态的要求。
          auto recall_flags = Server::RecallFlags::ENFORCE_MAX|Server::RecallFlags::ENFORCE_LIVENESS;
          if (cache_toofull()) {
            recall_flags = recall_flags|Server::RecallFlags::TRIM;
          }
          mds->server->recall_client_state(nullptr, recall_flags);
        }
        upkeep_last_trim = now = clock::now();
      } else {
        dout(10) << "cache not ready for trimming" << dendl;
      }
    } else {
      trim_interval -= since;
    }
    since = now-upkeep_last_release;
    auto release_interval = clock::duration(g_conf().get_val<std::chrono::seconds>("mds_cache_release_free_interval"));
    // 堆内存归还有独立周期，在主锁作用域外执行。
    if (since >= release_interval*.90) {
      /* XXX not necessary once MDCache uses PriorityCache */
      dout(10) << "releasing free memory" << dendl;
      /* NB: unlike the phases above this one runs without mds_lock, so it is
       * excluded from the lock utilization but still worth accounting for --
       * a slow tcmalloc release stalls all cache trimming behind it. */
      {
        MDSPhaseTracker::Timer phase_timer(&mds->phase_tracker, l_mdsp_heap_release);
        ceph_heap_release_free_memory();
      }
      upkeep_last_release = clock::now();
    } else {
      release_interval -= since;
    }
    // 选择两个周期中更早的到期点，条件变量也允许退出通知提前唤醒。
    auto interval = std::min(release_interval, trim_interval);
    dout(20) << "upkeep thread waiting interval " << interval << dendl;
    upkeep_cvar.wait_for(lock, interval);
  }
}

// Own the metadata used by blockdiff so that asynchronous object scans do not
// depend on the lifetime or subsequent changes of a cached CInode.
// 复制块差异查询所需的 inode 视图，使异步读取不依赖原投影的生命周期。
struct MDCache::FileBlockDiffSnapshot {
  // 用编号和闭区间共同判断两次选择是否落在同一个 inode 版本。
  struct VersionKey {
    // 区分不同文件，即使它们的快照区间相同。
    inodeno_t ino;
    // 此版本覆盖的最早快照号。
    snapid_t first;
    // 此版本覆盖的最后快照号，当前版本使用无快照哨兵。
    snapid_t last;

    // 三个键字段均一致时才允许跳过对象比较。
    bool operator==(const VersionKey& other) const {
      return ino == other.ino && first == other.first && last == other.last;
    }
  } version;
  // 实际查询的快照编号，用于定位对象克隆。
  snapid_t snapid;
  // 保存所选版本的文件大小和布局等元数据。
  CInode::mempool_inode inode;

  // 文件对象寻址使用版本键中保存的 inode 编号。
  inodeno_t ino() const { return version.ino; }
  // 返回视图内部的只读副本，使用期受该视图生命周期限制。
  const CInode::mempool_inode* get_inode() const { return &inode; }
};

// 仅从权威 inode 选择包含指定快照的版本并复制其内容。
static std::optional<MDCache::FileBlockDiffSnapshot>
inode_snapshot_view(CInode *in, snapid_t snapid)
{
  // The projection and old_inodes are only valid on the auth MDS.
  if (!in->is_auth()) {
    return std::nullopt;
  }

  // 给定对象自身覆盖目标快照时直接取投影视图。
  if (in->first <= snapid && snapid <= in->last) {
    // A FLUSHSNAP stays in the projection until its journal entry commits.
    return MDCache::FileBlockDiffSnapshot{
      {in->ino(), in->first, in->last}, snapid, *in->get_projected_inode()};
  }

  // Multiversion hardlinks keep historical metadata in the head inode.
  // 只有当前对象可以继续查找它保存的历史版本表。
  if (!in->is_head()) {
    return std::nullopt;
  }

  snapid_t old_last = in->pick_old_inode(snapid);
  if (!old_last) {
    return std::nullopt;
  }

  const auto& old_inodes = in->get_old_inodes();
  if (!old_inodes) {
    return std::nullopt;
  }
  auto it = old_inodes->find(old_last);
  if (it == old_inodes->end()) {
    return std::nullopt;
  }

  return MDCache::FileBlockDiffSnapshot{
    {in->ino(), it->second.first, it->first}, snapid, it->second.inode};
}

// 汇聚各数据对象的快照查询，最后一次性计算文件范围差异。
struct C_ListSnapsAggregator : public MDSIOContext {
  C_ListSnapsAggregator(MDSRank *mds,
                        const MDCache::FileBlockDiffSnapshot *in1,
                        const MDCache::FileBlockDiffSnapshot *in2,
                        BlockDiff *block_diff, Context *on_finish)
    : MDSIOContext(mds),
      in1(*in1),
      in2(*in2),
      block_diff(block_diff),
      on_finish(on_finish) {
  }

  void finish(int r) override {
    // 聚合时逐项检查返回码，以区分对象不存在和真正的读取错误。
    mds->mdcache->aggregate_snap_sets(snap_set_context, &in1, &in2,
                                      block_diff, on_finish);
  }

  virtual void print(std::ostream& os) const {
    os << "listsnaps";
  }

  // 将单个对象的结果所有权移入汇聚器，保证异步写回地址仍有效。
  void add_snap_set_context(std::unique_ptr<MDCache::SnapSetContext> ssc) {
    snap_set_context.push_back(std::move(ssc));
  }

  // 固定较早快照的文件视图。
  const MDCache::FileBlockDiffSnapshot in1;
  // 固定较晚快照的文件视图，最终结果受其文件长度约束。
  const MDCache::FileBlockDiffSnapshot in2;
  // 调用者提供的扫描进度和差异区间输出。
  BlockDiff *block_diff;
  // 全批聚合结束时通知原始调用者。
  Context *on_finish;
  // 每个查询各自保存对象序号、返回码和克隆列表。
  std::vector<std::unique_ptr<MDCache::SnapSetContext>> snap_set_context;
};

// 比较两个有序快照，先判断能否直接由元数据确定差异。
void MDCache::file_blockdiff(CInode *in1, snapid_t snapid1,
                            CInode *in2, snapid_t snapid2,
                            BlockDiff *block_diff, uint64_t max_objects,
                            MDSContext *ctx) {
  ceph_assert(snapid1 <= snapid2);

  auto view2 = inode_snapshot_view(in2, snapid2);
  // 新视图可用而旧 inode 归其他 rank 管理时，保守报告新文件全长。
  if (view2 && !in1->is_auth()) {
    // in1 is authoritative on another rank. The request is not forwarded
    // there because in2 decides where it runs, so report the whole file as
    // changed.
    dout(10) << __func__ << ": inode1 is not auth, reporting whole file:"
             << " snapid1=" << snapid1 << " inode1=" << *in1
             << " snapid2=" << snapid2 << " inode2=" << *in2 << dendl;
    block_diff->blocks.union_insert(0, view2->get_inode()->size);
    ctx->complete(0);
    return;
  }

  auto view1 = inode_snapshot_view(in1, snapid1);
  // 无法选择必要的版本时以陈旧引用结束，不能报告无变化。
  if (!view1 || !view2) {
    dout(1) << __func__ << ": failed to select inode versions: snapid1="
            << snapid1 << " inode1=" << *in1 << " snapid2=" << snapid2
            << " inode2=" << *in2 << dendl;
    ctx->complete(-ESTALE);
    return;
  }

  dout(20) << __func__ << ": snapid1=" << snapid1 << " version1=["
           << view1->version.first << "," << view1->version.last
           << "] snapid2=" << snapid2 << " version2=["
           << view2->version.first << "," << view2->version.last << "]"
           << dendl;

  // 快照号不同也可能共享同一版本，此时无需查询数据对象。
  if (view1->version == view2->version) {
    dout(20) << __func__ << ": snaps have same inode version" << dendl;
    ctx->complete(0);
    return;
  }

  file_blockdiff(&*view1, &*view2, block_diff, max_objects, ctx);
}

// 按两份固定视图的共同对象范围分批读取快照集合。
void MDCache::file_blockdiff(const FileBlockDiffSnapshot *in1,
                            const FileBlockDiffSnapshot *in2,
                            BlockDiff *block_diff, uint64_t max_objects,
                            MDSContext *ctx) {
  ceph_assert(in1->snapid <= in2->snapid);

  // I think this is not required since the MDS disallows setting
  // layout when truncate_seq > 1.
  // 布局不同使对象编号无法直接对应，退回到新文件全范围。
  if (in1->get_inode()->layout != in2->get_inode()->layout) {
    dout(20) << __func__ << ": snaps have different layout: " << in1->get_inode()->layout
	     << " vs " << in2->get_inode()->layout << dendl;
    block_diff->blocks.union_insert(0, in2->get_inode()->size);
    ctx->complete(0);
    return;
  }

  // 扫描游标以对象为单位，输出范围则按文件字节偏移记录。
  uint64_t scan_idx = block_diff->scan_idx;
  uint64_t num_objects1 = Striper::get_num_objects(in1->get_inode()->layout,
						   in1->get_inode()->size);
  uint64_t num_objects2 = Striper::get_num_objects(in2->get_inode()->layout,
						   in2->get_inode()->size);
  uint64_t num_objects_pending1 = num_objects1 - scan_idx;
  uint64_t num_objects_pending2 = num_objects2 - scan_idx;

  // 本批同时受两端剩余对象数、配置并发上限和调用方额度约束。
  uint64_t scans = std::min(
    std::min(num_objects_pending1, num_objects_pending2),
    std::min((uint64_t)(g_conf().get_val<uint64_t>("mds_file_blockdiff_max_concurrent_object_scans")),
	     max_objects));

  dout(20) << __func__ << ": scanning " << scans << " objects" << dendl;
  if (scans == 0) {
    // we ran out of objects to scan - figure which ones
    if (num_objects_pending1 == 0 && num_objects_pending2 == 0) {
      // easy - both snaps have same number of objects
      dout(20) << __func__ << ": equal extent" << dendl;
      ctx->complete(0);
    } else {
      // 旧文件对象先耗尽时，从新文件对应对象的起始偏移补入剩余范围。
      if (num_objects_pending1 == 0) {
	// first snapshot has lesser number of objects - return
	// an extent covering EOF.
	dout(20) << __func__ << ": EOF extent" << dendl;
	uint64_t offset = Striper::get_file_offset(g_ceph_context, &(in2->get_inode()->layout),
						   scan_idx, 0);
	block_diff->blocks.union_insert(offset, in2->get_inode()->size - offset);
	ctx->complete(0);
      } else {
	// num_objects_pending2 == 0
	dout(20) << __func__ << ": truncated extent" << dendl;
	ctx->complete(0);
      }
    }

    return;
  }

  // 汇聚器复制两端视图，发起函数返回后仍能访问所选版本。
  C_ListSnapsAggregator *on_finish = new C_ListSnapsAggregator(mds, in1, in2, block_diff, ctx);
  // Defer the MDSIOContext finisher to mds->finisher so gather activate() does
  // not call MDSIOContext::complete() inline while mds_lock is held.
  // See https://tracker.ceph.com/issues/75676
  C_GatherBuilder gather_ctx(g_ceph_context,
			     new C_OnFinisher(on_finish, mds->finisher));

  while (scans > 0) {
    ObjectOperation op;
    std::unique_ptr<SnapSetContext> ssc(new SnapSetContext());
    // 每个对象独立接收快照集合和子操作返回码。
    op.list_snaps(&ssc->snaps, &ssc->r);
    ssc->objectid = scan_idx;

    auto *ssc_ptr = ssc.get();
    auto *sub = gather_ctx.new_sub();

    mds->objecter->read(
        file_object_t(in1->ino(), scan_idx),
        OSDMap::file_to_object_locator(in2->get_inode()->layout),
        op, LIBRADOS_SNAP_DIR, NULL, 0,
        new LambdaContext([ssc_ptr, sub](int r) {
          // LIST_SNAPS on an absent object can fail the request with -ENOENT
          // while its empty per-op payload leaves the decoder reporting -EIO.
          // Preserve the request-level error when the request itself failed.
          // 外层读取失败时以该错误覆盖单项结果，供汇聚阶段判断。
          if (r < 0) {
            ssc_ptr->r = r;
          }
          sub->complete(r);
        }));
    on_finish->add_snap_set_context(std::move(ssc));
    ++scan_idx;
    --scans;
  }

  // 所有子请求登记完成后才允许触发汇聚回调。
  gather_ctx.activate();
}

// 按对象克隆之间的重叠范围推算变化，再裁剪到新文件末尾。
void MDCache::aggregate_snap_sets(const std::vector<std::unique_ptr<SnapSetContext>> &snap_set_ctx,
                                  const FileBlockDiffSnapshot *in1,
                                  const FileBlockDiffSnapshot *in2,
                                  BlockDiff *block_diff, Context *on_finish) {
  dout(20) << __func__ << dendl;

  // always signal to the client to request again since request
  // completion is signalled in file_blockdiff().
  int r = 1;
  snapid_t snapid1 = in1->snapid;
  snapid_t snapid2 = in2->snapid;
  uint64_t scans = snap_set_ctx.size();

  interval_set<uint64_t> extents;
  for (auto &snap_set : snap_set_ctx) {
    dout(20) << __func__ << ": objectid=" << snap_set->objectid << ", r=" << snap_set->r
	     << dendl;
    // 对象不存在可跳过，其他读取错误终止本批且不推进游标。
    if (snap_set->r != 0 && snap_set->r != -ENOENT) {
      derr << ": failed to get snap set for objectid=" << snap_set->objectid
	   << ", r=" << snap_set->r << dendl;
      r = snap_set->r;
      break;
    }

    if (snap_set->r == 0) {
      auto &clones = snap_set->snaps.clones;
      if (clones.empty()) {
        dout(10) << __func__ << ": no clones for objectid=" << snap_set->objectid << dendl;
        continue;
      }

      // Select the version for @snapid using the OSD's object lookup rules.
      // snapset.seq is the latest SnapContext sequence processed by the object.
      // Use head when @snapid > snapset.seq; otherwise use the first historical
      // clone with cloneid >= @snapid and require @snapid in its snaps vector.
      // A clone's snaps vector lists the snapshot IDs covered by that version.
      // Return clones.end() when no version exists, including an absent head.
      // This does not apply read-time truncate_seq/truncate_size trimming.
      // Use the requested snapids: in->last can be a global COW boundary,
      // including another realm's snapshot or a snapshot-removal sequence.
      // 将当前对象与历史克隆分开，避免把当前版本当成普通快照编号。
      auto head = clones.back().cloneid == CEPH_NOSNAP ? std::prev(clones.end()) : clones.end();
      auto find_clone = [&](snapid_t snapid) {
        // 查询点晚于对象快照序号时选择当前版本，它也可能不存在。
        if (snapid > snap_set->snaps.seq) {
          return head;
        }
        auto it = std::find_if(clones.begin(), head,
                               [snapid](const librados::clone_info_t &clone) {
                                 return clone.cloneid >= snapid;
                               });
        // 克隆编号只给出候选位置，还需核实成员列表确实包含该快照。
        if (it == head ||
            std::find(it->snaps.begin(), it->snaps.end(), snapid) == it->snaps.end()) {
          return clones.end();
        }
        return it;
      };

      auto it1 = find_clone(snapid1);
      auto it2 = find_clone(snapid2);

      uint64_t offset = Striper::get_file_offset(g_ceph_context, &(in2->get_inode()->layout),
                                                 snap_set->objectid, 0);

      // 两个查询点落在相同克隆或同时缺失时没有对象差异。
      if (it1 == it2) {
        dout(10) << __func__ << ": objectid=" << snap_set->objectid
                 << (it1 == clones.end() ? " exists in neither snap" : " is the same version in both snaps")
                 << " (seq=" << snap_set->snaps.seq << ")" << dendl;
        continue;
      }

      // If the object exists in only one snapshot, report that version's full
      // data extent. CephFS reads a removed object as a hole in the newer
      // snapshot.
      // 仅一侧存在时先把存在侧的对象长度纳入差异集合。
      if (it1 == clones.end() || it2 == clones.end()) {
        bool created = it1 == clones.end();
        auto sz = created ? it2->size : it1->size;
        dout(10) << __func__ << ": objectid=" << snap_set->objectid << " exists only in snap "
                 << (created ? snapid2 : snapid1) << " (seq=" << snap_set->snaps.seq << "): ["
                 << offset << "~" << sz << "]" << dendl;
        extents.union_insert(offset, sz);
        dout(20) << __func__ << ": (modified) extents=" << extents << dendl;
        continue;
      }

      ceph_assert(snapid1 < snapid2);
      ceph_assert(it1 < it2);
      interval_set<uint64_t> extent;

      // 跨越多个克隆时逐对比较相邻版本，累积每一步的变更范围。
      for (auto hops = std::distance(it1, it2); hops > 0; --hops) {
	dout(20) << __func__ << ": [cloneid: " << it1->cloneid << " snaps: " << it1->snaps
		 << " overlap: " << it1->overlap << "]" << dendl;
	auto next_it = it1 + 1;
	dout(20) << __func__ << ": [next cloneid: " << next_it->cloneid << " snaps: " << next_it->snaps
		 << " overlap: " << next_it->overlap << "]" << dendl;
	if (it1->size == 0 && next_it->size == 0) {
	  // truncating an already empty object under a newer snap context
	  // still clones it. the object is empty on both sides of this clone,
	  // so there is no extent to report.
	  dout(10) << __func__ << ": empty on both sides, nothing changed" << dendl;
	  ++it1;
	  continue;
	}

	// Include the discarded tail (or full object when next_it->size == 0):
	// sparse regrowth can restore the file size without extending the
	// newer object clone.
	// TODO: report holes in BlockDiff structure so callers can optimize
	// and punch holes rather than writing zeros.
	// 以相邻两版较大长度覆盖增长和缩短，再扣除共享字节。
	auto sz = std::max(it1->size, next_it->size);

	extent.clear();
	extent.union_insert(offset, sz);
	for (auto &overlap_region : it1->overlap) {
	  // 把对象内偏移换成文件偏移后才能从文件区间中删除。
	  uint64_t overlap_offset = Striper::get_file_offset(g_ceph_context, &(in2->get_inode()->layout),
							     snap_set->objectid, overlap_region.first);
	  extent.erase(overlap_offset, overlap_region.second);
	}

	dout(20) << __func__ << ": (non overlapping) extent=" << extent << dendl;
	extents.union_of(extent);
	dout(20) << __func__ << ": (modified) extents=" << extents << dendl;
	++it1;
      }
    }
  }

  // 本批成功时 rval 保留 1 表示可续扫，回调收到 0，失败时两处都返回原错误。
  block_diff->rval = r;
  if (r >= 0) {
    r = 0;
    block_diff->scan_idx += scans;
    // A discarded object tail can extend past the newer snapshot's EOF.
    // Nothing there is readable; the caller truncates to that size.
    // 新文件末尾以外的删除范围不作为需要读取的新数据返回。
    if (uint64_t size = in2->get_inode()->size; size > 0) {
      interval_set<uint64_t> in_eof;
      in_eof.insert(0, size);
      extents.intersection_of(in_eof);
    } else {
      extents.clear();
    }
    block_diff->blocks = extents;
  }
  on_finish->complete(r);
}

// 根对象更新排队后即可启动子树能力遍历，两项工作由隔离管理器分别计数。
class C_MDC_quarantine_inode : public MDCacheContext {
  // 保留触发此轮隔离工作的内部请求。
  MDRequestRef mdr;
  // 在请求清理与后续异步遍历之间保持同一工作计数。
  QtineMgrRef qtine_mgr;
  // 用根编号重新查缓存，避免依赖排队之前取得的指针。
  inodeno_t qtine_root_ino;
  // 将设置或解除隔离的方向带入能力处理阶段。
  unsigned qtine_op;

  public:
  C_MDC_quarantine_inode(MDCache *mdc, const MDRequestRef& mdr,
                               QtineMgrRef qtine_mgr, inodeno_t ino, unsigned op) :
    MDCacheContext(mdc),
    mdr(mdr),
    qtine_mgr(qtine_mgr),
    qtine_root_ino(ino),
    qtine_op(op) { }

  void finish(int r) {
    auto mds = get_mds();
    auto *root = mdcache->get_inode(qtine_root_ino);

    if (!root) {
      dout(5) << __func__ << " root inode " << qtine_root_ino
              << " evicted from cache during quarantine operation" << dendl;
    }

    if (!r) {
      dout(20) << __func__ << " quarantine has passed for inode " << qtine_root_ino << dendl;
      // 只有根仍在缓存中时才启动递归撤销。
      if (root) {
        auto qmgr = qtine_mgr;
        // 遍历回调持有独立引用，无论返回码为何都只结清预留工作项并归还引用。
        qtine_mgr->get();
        mdcache->start_quarantine_cap_revocation(
            root, qtine_op,
            new LambdaContext([qmgr](int) {
              qmgr->work_done();
              qmgr->put();
            }));
      }
    } else {
      dout(20) << __func__ << " quarantine has failed for inode " << qtine_root_ino <<  ": " << cpp_strerror(r) << dendl;
      // 启动阶段失败时直接向隔离管理器报告原错误。
      qtine_mgr->complete(r);
    }
    // Don't clear being_quarantined here — the journal callback
    // (C_MDS_quarantine_inode_update_finish) clears it after the
    // metadata is persisted.
    dout(20) << __PRETTY_FUNCTION__ << " PUT" << dendl;
    // 此处只归还本阶段引用，隔离中的标记由元数据日志回调清除。
    qtine_mgr->put();
  }
};

// 将清理移交完成线程，重新取得主锁后检查请求是否仍在活动表中。
void MDCache::schedule_quarantine_cleanup(const MDRequestRef& mdr)
{
  mds->finisher->queue(new LambdaContext([this, mdr](int) {
    std::lock_guard l(mds->mds_lock);
    if (have_request(mdr->reqid)) {
      request_kill(mdr);
    }
  }));
}

/*
 * Undo the in-memory effects of a failed quarantine operation: clear the
 * in-progress state of the subvolume root (unless journaling the op already
 * cleared it) and wake up requests parked on it (see
 * Server::check_quarantine_block()), so that they re-evaluate against the
 * persisted quarantine state instead of waiting for a disable.
 */
// 在主锁下尝试撤销进行中的标记，根仍存在时无论方向是否匹配都会唤醒等待者。
void MDCache::abort_quarantine_op(inodeno_t qtine_root_ino, unsigned qtine_op)
{
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  CInode *in = get_inode(qtine_root_ino);
  if (!in) {
    return;
  }
  dout(10) << __func__ << " op " << qtine_op << " on " << *in << dendl;
  // 比较操作方向，避免旧的中止通知清掉后来相反方向的操作。
  if (in->quarantine_op == qtine_op) {
    in->clear_being_quarantined();
  }
  in->finish_waiting(CInode::WAIT_QUARANTINE);
}

// 建立禁止提前应答的内部工作请求，持有管理器引用直到回调结束。
void MDCache::start_quarantine_inode_work(CInode *qtine_root_in, unsigned qtine_op, QtineMgrRef qtine_mgr)
{
  MDRequestRef mdr = request_start_internal(CEPH_MDS_OP_QUARANTINEDIR_WORK);
  mdr->internal_op_finish = new C_MDC_quarantine_inode(this, mdr, qtine_mgr, qtine_root_in->ino(), qtine_op);
  mdr->no_early_reply = true;
  mdr->qtine_op = qtine_op;
  mdr->qtine_root_ino = qtine_root_in->ino();
  dout(20) << __PRETTY_FUNCTION__ << " GET" << dendl;
  qtine_mgr->get();
  mds->finisher->queue(new LambdaContext([this, mdr=mdr](int r) {
    // 完成线程切回元数据处理前必须重新取得 rank 主锁。
    std::lock_guard lck(mds->mds_lock);
    dispatch_request(mdr);
  }));
}

// 为根对象和子树遍历登记工作量，登记结束后封闭本轮计数。
void MDCache::quarantine_work(const MDRequestRef& mdr)
{
  dout(20) << __func__ << dendl;

  auto qtine_mgr = mds->get_quarantine_mgr(mdr->qtine_root_ino);
  if (!qtine_mgr) {
    dout(10) << __func__ << " missing tracker for " << mdr->qtine_root_ino << dendl;
    mds->server->respond_to_request(mdr, -ENOENT);
    return;
  }

  CInode *qtine_root_in = get_inode(mdr->qtine_root_ino);
  // 根在排队期间消失时同时结束管理器和内部请求。
  if (!qtine_root_in) {
    dout(10) << __func__ << " missing root inode " << mdr->qtine_root_ino << dendl;
    qtine_mgr->complete(-ENOENT);
    mds->server->respond_to_request(mdr, -ENOENT);
    return;
  }

  start_revoke_caps_for_inode(qtine_root_in, mdr->qtine_root_ino, mdr->qtine_op);

  // Add work item for the quiesce_path-based cap revocation that will be
  // triggered in C_MDC_quarantine_inode::finish(). This ensures the
  // quarantine tracker waits for both the root inode journal AND the
  // subtree cap revocation walk to complete.
  // 在完成当前请求前先为回调将启动的子树遍历预留工作项。
  qtine_mgr->add_work();

  qtine_mgr->seal();
  // 此次成功只表示工作已安排，后续完成由管理器汇聚。
  mds->server->respond_to_request(mdr, 0);
}

// 在根的权威端验证子卷身份，并串行化同一子卷的隔离操作。
void MDCache::quarantine_dir_auth(const MDRequestRef& mdr)
{
  dout(20) << __func__ << dendl;
  ceph_assert(mdr->qtine_op == QUARANTINE_ADD ||
              mdr->qtine_op == QUARANTINE_DEL);

  // 通过服务端路径读锁流程定位并固定目标，要求本端持有权威。
  CInode *in = mds->server->rdlock_path_pin_ref(mdr,  mdr->get_filepath(), true, false);

  if (!in) {
    // rdlock_path_pin_ref returns null when:
    // 1. Path traversal is in progress (discover, lock wait, freeze) —
    //    the request is queued for retry, do nothing.
    // 2. Path not found or error — rdlock_path_pin_ref already called
    //    respond_to_request(), which completes internal_op_finish and
    //    notifies the quarantine tracker.
    // 3. Inode frozen/freezing — waiter queued, request will retry.
    // In all cases, we must not touch qtine_mgr or respond again.
    return;
  }

  // rdlock_path_pin_ref was called with want_auth=true, so the returned
  // inode is guaranteed to be authoritative on this rank.
  ceph_assert(in->is_auth());

  mdr->qtine_root_ino = in->ino();

  auto realm = in->find_snaprealm();
  if (!realm) {
    dout(20) << __func__ << " no snaprealm found" << dendl;
    mdr->qtine_mgr->complete(-EINVAL);
    mdr->qtine_mgr = nullptr;
    mds->server->respond_to_request(mdr, -EINVAL);
    return;
  }
  inodeno_t subvol_ino = realm->get_subvolume_ino();
  // 路径位于子卷内仍不够，目标必须是快照域记录的子卷根。
  if (!subvol_ino || subvol_ino != in->ino()) {
    // the current inode is not a snaprealm, so we bail out
    dout(20) << __func__ << " inode:" << in->ino() << " is not a subvol:" << subvol_ino << "; giving up" << dendl;
    mdr->qtine_mgr->complete(-EINVAL);
    mdr->qtine_mgr = nullptr;
    mds->server->respond_to_request(mdr, -EINVAL);
    return;
  }

  // Only report "already enabled/disabled" if no quarantine operation is in progress.
  // If an operation is in progress (quarantine_op != QUARANTINE_NONE), skip this check
  // and let the register_quarantine_mgr check below return EBUSY.
  // 没有在途操作且策略已经符合请求时可幂等返回。
  if (in->quarantine_op == QUARANTINE_NONE &&
      ((mdr->qtine_op == QUARANTINE_ADD && in->has_quarantined()) ||
       (mdr->qtine_op == QUARANTINE_DEL && !in->has_quarantined()))) {
    dout(20) << __func__
             << " quarantine on inode:" << in->ino() << std::dec
             << " is already "
             << (mdr->qtine_op == QUARANTINE_ADD ? "enabled" : "disabled")
             << dendl;
    mdr->qtine_mgr->complete(0);
    mdr->qtine_mgr = nullptr;
    mds->server->respond_to_request(mdr, 0);
    return;
  }

  dout(20) << __func__ << " registering qtine_mgr with mds" << dendl;
  // 同一根已登记管理器时报告忙，避免两次操作并发改写策略。
  if (!mds->register_quarantine_mgr(in->ino(), mdr->qtine_mgr)) {
    mdr->qtine_mgr->complete(-EBUSY);
    mdr->qtine_mgr = nullptr;
    mds->server->respond_to_request(mdr, -EBUSY);
    return;
  }
  // Store inode in tracker for deferred unregistration in callback
  mdr->qtine_mgr->set_qtine_ino(in->ino());
  mdr->qtine_mgr = nullptr;
  auto qtine_mgr = mds->get_quarantine_mgr(in->ino());

  // this flag helps revoke caps until the actual quarantine flag in the 
  // optmetadata is set/cleared
  // 先发布进行中标记再释放路径锁，随后移交异步工作。
  in->set_being_quarantined(mdr->qtine_op);

  mds->locker->drop_locks(mdr.get());
  start_quarantine_inode_work(in, mdr->qtine_op, qtine_mgr);

  // respond_to_request cleans up this MDRequest and calls
  // internal_op_finish->complete(0). Since r=0, the lambda in
  // command_quarantine_dir does nothing (it only acts on r<0).
  // The actual asok/CLI response is deferred until the quarantine
  // tracker callback fires after all cap revocations complete
  // (seal + all work_done), so the caller waits for full completion.
  mds->server->respond_to_request(mdr, 0);
}

// 逐 inode 收回冲突能力，只有根对象需要持久化隔离策略。
void MDCache::quarantine_inode(MDRequestRef const& mdr)
{
  auto qtine_mgr = mdr->qtine_mgr ? mdr->qtine_mgr : mds->get_quarantine_mgr(mdr->qtine_root_ino);
  if (!qtine_mgr) {
    mds->server->respond_to_request(mdr, -ENOENT);
    return;
  }

  CInode *in = get_inode(mdr->get_filepath().get_ino());
  if (!in) {
    dout(20) << __func__ << " no such inode " << mdr->get_filepath().get_ino() << dendl;
    qtine_mgr->complete(-ENOENT);
    dout(20) << __PRETTY_FUNCTION__ << " PUT 2" << dendl;
    qtine_mgr->put();
    // Unregistration handled by callback
    mds->server->respond_to_request(mdr, -ENOENT);
    return;
  }

  // 解除隔离时子对象仍继承隔离状态就延迟二百毫秒重试。
  if (in->ino() != mdr->qtine_root_ino &&
      mdr->qtine_op == QUARANTINE_DEL &&
      in->is_under_quarantine()) {
    mds->timer.add_event_after(0.2, new C_MDS_RetryRequest(this, mdr));
    return;
  }

  mdr->pin(in);

  // On the auth MDS, acquire all necessary locks for journaling the mutation.
  // Replica MDS ranks learn the quarantine state through policylock replication
  // and start a quiesce-path cap revocation walk in
  // CInode::decode_lock_ipolicy().
  if (in->is_auth()) {
    MutationImpl::LockOpVec lov;
    // 权威端独占属性、链接、扩展属性和文件锁，推动冲突能力退出。
    lov.add_xlock(&in->authlock);
    lov.add_xlock(&in->linklock);
    lov.add_xlock(&in->xattrlock);
    lov.add_xlock(&in->filelock);
    // 子卷根还需稳定快照域和策略，避免与策略修改交错。
    if (in->snaprealm && in->snaprealm->get_subvolume_ino() == in->ino()) {
      lov.add_xlock(&in->snaplock);
      lov.add_xlock(&in->policylock);
    }

    dout(20) << __func__ << " acquiring locks for inode " << *in << dendl;
    if (!mds->locker->acquire_locks(mdr, lov, nullptr, false, true)) {
      return;
    }
    dout(20) << __func__ << " locks acquired for inode " << *in << dendl;
  }
  if (in->ino() == mdr->qtine_root_ino) {
    // 只在投影中增删隔离元数据，当前版本等待日志流程应用。
    auto pi = in->project_inode(mdr);
    auto *pip = pi.inode.get();

    if (mdr->qtine_op == QUARANTINE_ADD) {
      auto& qmd = pip->set_quarantine();
      qmd.enabled = true;
      qmd.set_timestamp(ceph_clock_now());
    } else if (mdr->qtine_op == QUARANTINE_DEL) {
      pip->del_quarantine();
    } else {
      ceph_assert(nullptr); // qtine_op is corrupt ?
    }

    if (in->is_auth()) {
      // 递增变更属性并推进时间和版本，递归时间不能倒退。
      pip->change_attr++;
      pip->ctime = ceph_clock_now();
      if (pip->ctime > pip->rstat.rctime)
        pip->rstat.rctime = pip->ctime;
      pip->version = in->pre_dirty();

      // C_MDS_inode_update_finish invokes a server->respond_to_request()
      // hence avoiding it here
      // 根对象由服务端写日志并接管完成通知，此处不能提前归还工作项。
      mds->server->journal_quarantine_inode(mdr, in, mdr->qtine_op, qtine_mgr);

      // qtine_mgr unref'ed in C_MDS_quarantine_inode_update_finish::finish()
      // respond_to_request called in journal callback, so return early
      return;
    }
  } else {
    // 非根对象无需写入根策略，直接结清本项工作和管理器引用。
    qtine_mgr->work_done();
    dout(20) << __PRETTY_FUNCTION__ << " PUT 4" << dendl;
    qtine_mgr->put();
  }
  dout(20) << __func__ << " finished quarantine for inode " << *in << dendl;
  mdr->unpin(in);
  mds->server->respond_to_request(mdr, 0);
}

// 为单个对象排队撤销能力，返回真表示已经安排异步分派。
bool MDCache::start_revoke_caps_for_inode(CInode *in, inodeno_t qtine_root_ino, unsigned qtine_op)
{
  // Skip the .meta file directly under the subvolume root — it stores
  // subvolume metadata managed by the mgr volumes module and should not
  // have its caps revoked. Only match .meta whose parent is the subvolume
  // root itself, not arbitrary files named .meta deeper in the tree.
  auto *parent_dn = in->get_projected_parent_dn();
  // 根直属的特殊元数据目录项不参加此轮撤销。
  if (parent_dn && parent_dn->get_name() == ".meta" &&
      parent_dn->get_dir()->get_inode()->ino() == qtine_root_ino) {
    return false;
  }

  MDRequestRef mdr = request_start_internal(CEPH_MDS_OP_QUARANTINE_INODE);
  mdr->set_filepath(filepath(in->ino()));
  mdr->internal_op_finish = new LambdaContext([this, in, qtine_op](int r) {
    if (qtine_op == QUARANTINE_DEL) {
      for (auto& [client, cap] : in->get_client_caps()) {
        // only quarantine-aware clients know the message
        // 只给支持隔离协议的会话发送解除通知。
        if (!cap.get_session()->info.has_feature(CEPHFS_FEATURE_QUARANTINE)) {
          continue;
        }
        dout(20) << __func__ << " sending MQuarantineDisable for inode " << in->ino() << " to client " << client << dendl;
        auto msg = make_message<MQuarantineDisable>();
        msg->ino = in->ino();
        mds->send_message_client_counted(msg, cap.get_session());
      }
    }
  });
  mdr->qtine_op = qtine_op;
  mdr->qtine_root_ino = qtine_root_ino;
  mdr->no_early_reply = true;
  dout(20) << __func__ << " queuing quarantine request for inode " << *in << dendl;
  auto qtine_mgr = mds->get_quarantine_mgr(mdr->qtine_root_ino);
  if (!qtine_mgr) {
    dout(10) << __func__ << " no tracker for inode " << qtine_root_ino << dendl;
    return false;
  }
  mdr->qtine_mgr = qtine_mgr;
  dout(20) << __PRETTY_FUNCTION__ << " GET" << dendl;
  // 在异步分派前先取得管理器引用并登记工作，防止过早完成。
  qtine_mgr->get();
  qtine_mgr->add_work();
  mds->finisher->queue(new LambdaContext([cache=this, mds=mds, mdr=mdr](int r) {
        // 完成线程取得主锁后才能访问活动请求和目录缓存。
        std::lock_guard lck(mds->mds_lock);
        dout(20) << __func__ << " started quarantine for inode " << mdr->get_filepath().get_ino() << dendl;
        cache->dispatch_request(mdr);
        }), 0);
  return true;
}
