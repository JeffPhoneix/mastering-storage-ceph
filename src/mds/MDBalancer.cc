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

#include "MDBalancer.h"
#include "RetryMessage.h"

#include "include/compat.h"
#include "mdstypes.h"

#include "osdc/Objecter.h"
#include "MDSRank.h"
#include "MDSMap.h"
#include "CInode.h"
#include "CDir.h"
#include "MDCache.h"
#include "Migrator.h"
#include "Mantle.h"
#include "mdstypes.h" // for dirfrag_t, mds_load_t

#include "include/Context.h"
#include "msg/Messenger.h"
#include "messages/MHeartbeat.h"

#include <vector>
#include <map>

#include <boost/tokenizer.hpp>

using namespace std;

#include "common/Cond.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/strtol.h" // for ceph::parse()
#include "include/util.h"

/* Note, by default debug_mds_balancer is 1/5. For debug messages 1<lvl<=5,
 * should_gather (below) will be true; so, debug_mds will be ignored even if
 * set to 20/20. For this reason, some messages may not appear in the log.
 * Increase both debug levels to get expected output!
 */
#define dout_context g_ceph_context
#undef dout_prefix
#define dout_prefix *_dout << "mds." << mds->get_nodeid() << ".bal " << __func__ << " "
#undef dout
#define dout(lvl) \
  do {\
    auto subsys = ceph_subsys_mds;\
    if ((dout_context)->_conf->subsys.should_gather(ceph_subsys_mds_balancer, lvl)) {\
      subsys = ceph_subsys_mds_balancer;\
    }\
    dout_impl(dout_context, ceph::dout::need_dynamic(subsys), lvl) dout_prefix
#undef dendl
#define dendl dendl_impl; } while (0)


#define MIN_LOAD    50   //  ??
#define MIN_REEXPORT 5  // will automatically reexport
#define MIN_OFFLOAD 10   // point at which i stop trying, close enough


// 接收 MDSRank 转交的同级节点消息，返回值只表示分发路径已走完。
int MDBalancer::proc_message(const cref_t<Message> &m)
{
  switch (m->get_type()) {

  // 已按消息类型确认载荷，保留引用供缓存未打开时重新分发。
  case MSG_MDS_HEARTBEAT:
    handle_heartbeat(ref_cast<MHeartbeat>(m));
    break;

  // 其他类型违反分发约定，直接终止进程。
  default:
    derr << " balancer unknown message " << m->get_type() << dendl_impl;
    ceph_abort_msg("balancer unknown message");
  }

  return 0;
}

// 借用本机服务对象，首次访问目录前先装入均衡参数。
MDBalancer::MDBalancer(MDSRank *m, Messenger *msgr, MonClient *monc) :
    mds(m), messenger(msgr), mon_client(monc)
{
  // 放置策略和自动分片分别受控，关闭其中之一不会改写另一个开关。
  bal_export_pin = g_conf().get_val<bool>("mds_bal_export_pin");
  bal_fragment_dirs = g_conf().get_val<bool>("mds_bal_fragment_dirs");
  // 快速拆分按大小倍数判定，普通调整按秒延迟。
  bal_fragment_fast_factor = g_conf().get_val<double>("mds_bal_fragment_fast_factor");
  bal_fragment_interval = g_conf().get_val<int64_t>("mds_bal_fragment_interval");
  // 心跳间隔和运行时长门槛共同决定零号何时发起均衡。
  bal_interval = g_conf().get_val<int64_t>("mds_bal_interval");
  bal_max_until = g_conf().get_val<int64_t>("mds_bal_max_until");
  // 合并按条目数判断，跨节点负载则按所选模式换算。
  bal_merge_size = g_conf().get_val<int64_t>("mds_bal_merge_size");
  bal_mode = g_conf().get_val<int64_t>("mds_bal_mode");
  // 目录复制使用读热度和独立的采样窗口。
  bal_replicate_threshold = g_conf().get_val<double>("mds_bal_replicate_threshold");
  bal_sample_interval = g_conf().get_val<double>("mds_bal_sample_interval");
  // 拆分既可由读写热度触发，也可由目录大小触发，位数决定拆分粒度。
  bal_split_rd = g_conf().get_val<double>("mds_bal_split_rd");
  bal_split_bits = g_conf().get_val<int64_t>("mds_bal_split_bits");
  bal_split_size = g_conf().get_val<int64_t>("mds_bal_split_size");
  bal_split_wr = g_conf().get_val<double>("mds_bal_split_wr");
  // 撤销复制使用单独的低热度门槛。
  bal_unreplicate_threshold = g_conf().get_val<double>("mds_bal_unreplicate_threshold");
  // 从配置初始化发起次数，后续由周期路径消耗。
  num_bal_times = g_conf().get_val<int64_t>("mds_bal_max");
}

// 默认析构只释放自有成员，不接管构造时借用的组件。
MDBalancer::~MDBalancer() noexcept = default;

// MDCache 转交一次变更涉及的全部键，各项独立刷新，此处不从映射取值。
void MDBalancer::handle_conf_change(const std::set<std::string>& changed, const MDSMap& mds_map)
{
  // 下次检查目录策略时使用新的固定放置开关。
  if (changed.count("mds_bal_export_pin"))
    bal_export_pin = g_conf().get_val<bool>("mds_bal_export_pin");
  // 自动分片开关影响新决策，此处不撤销已登记的回调。
  if (changed.count("mds_bal_fragment_dirs"))
    bal_fragment_dirs = g_conf().get_val<bool>("mds_bal_fragment_dirs");
  // 更新 CDir 判断是否加速已有拆分的倍数。
  if (changed.count("mds_bal_fragment_fast_factor"))
    bal_fragment_fast_factor = g_conf().get_val<double>("mds_bal_fragment_fast_factor");
  // 新延迟只用于之后安排的定时器。
  if (changed.count("mds_bal_fragment_interval"))
    bal_fragment_interval = g_conf().get_val<int64_t>("mds_bal_fragment_interval");
  // 心跳间隔同时决定读取策略对象时的等待上限。
  if (changed.count("mds_bal_interval"))
    bal_interval = g_conf().get_val<int64_t>("mds_bal_interval");
  // 调整次数耗尽后按运行时长再次触发的条件。
  if (changed.count("mds_bal_max_until"))
    bal_max_until = g_conf().get_val<int64_t>("mds_bal_max_until");
  // 合并回调复核兄弟分片时也会读取新阈值。
  if (changed.count("mds_bal_merge_size"))
    bal_merge_size = g_conf().get_val<int64_t>("mds_bal_merge_size");
  // 下次评估节点负载时改用新的指标组合。
  if (changed.count("mds_bal_mode"))
    bal_mode = g_conf().get_val<int64_t>("mds_bal_mode");
  // 提高此值需要更高读热度才启用复制。
  if (changed.count("mds_bal_replicate_threshold"))
    bal_replicate_threshold = g_conf().get_val<double>("mds_bal_replicate_threshold");
  // 在下次周期检查时用新间隔决定是否推进采样窗口。
  if (changed.count("mds_bal_sample_interval"))
    bal_sample_interval = g_conf().get_val<double>("mds_bal_sample_interval");
  // 读热度只与 inode 读操作比较。
  if (changed.count("mds_bal_split_rd"))
    bal_split_rd = g_conf().get_val<double>("mds_bal_split_rd");
  // 拆分回调执行时才取位数，等待中的分片也会看到变更。
  if (changed.count("mds_bal_split_bits"))
    bal_split_bits = g_conf().get_val<int64_t>("mds_bal_split_bits");
  // 普通和快速拆分共用此大小基准。
  if (changed.count("mds_bal_split_size"))
    bal_split_size = g_conf().get_val<int64_t>("mds_bal_split_size");
  // 写热度独立于读热度判断。
  if (changed.count("mds_bal_split_wr"))
    bal_split_wr = g_conf().get_val<double>("mds_bal_split_wr");
  // 已复制目录在之后的读采样中检查撤销门槛。
  if (changed.count("mds_bal_unreplicate_threshold"))
    bal_unreplicate_threshold = g_conf().get_val<double>("mds_bal_unreplicate_threshold");
  // 重新装入次数会覆盖已消耗后的余额。
  if (changed.count("mds_bal_max"))
    num_bal_times = g_conf().get_val<int64_t>("mds_bal_max");
}

// 内置策略按本机参与的掩码并集筛选候选节点。
bool MDBalancer::test_rank_mask(mds_rank_t rank)
{
  return bal_rank_mask_bitset.test(rank);
}

// 逐棵纠正放置越界的权威子树，无需等待负载交换完成。
void MDBalancer::handle_rank_mask(void)
{
  dout(20) << " start " << dendl;
  // 先让当前映射刷新掩码统计，再取本机编号和配置的编号上界。
  mds->mdsmap->update_num_mdss_in_rank_mask_bitset();
  const mds_rank_t whoami = mds->get_nodeid();
  const mds_rank_t max_mds = mds->mdsmap->get_max_mds();
  // 从缓存取得本机负责的子树根，逐树查找适用策略。
  std::vector<CDir*> authsubs = mds->mdcache->get_auth_subtrees();
  for (auto &cd : authsubs) {
    // 系统目录和文件系统根不由这条纠偏路径迁移。
    if (cd->inode->is_system() || cd->inode->is_root()) {
      continue;
    }

    max_mds_bitset_t rank_mask_bitset;
    // 解析时同时检查固定放置策略，失败就不能使用输出位图。
    int r = get_rank_mask_bitset(cd, rank_mask_bitset);
    if (r != 0) {
      // placed by an export pin, or no usable mask
      continue;
    }

    dout(7) << "rank_mask_bitset " << bitmask_to_str(rank_mask_bitset) << " " << cd->get_path() << dendl;
    // 本机只要属于允许集合就无需强制迁走。
    if (rank_mask_bitset.test(whoami)) {
      continue;
    }

    // not allowed here: send it to the lowest rank of its mask
    mds_rank_t target = MDS_RANK_NONE;
    // 从低编号开始找，既不能超出配置范围，也不能越过位图容量。
    for (mds_rank_t mds_rank = 0; mds_rank < max_mds && mds_rank < MAX_MDS; mds_rank++) {
      if (rank_mask_bitset.test(mds_rank)) {
        target = mds_rank;
        break;
      }
    }
    // 掩码可能只包含尚未配置的编号，找不到目标就保留原位。
    if (target == MDS_RANK_NONE) {
      continue;
    }

    /* Only export a directory if it's non-empty. An empty directory will
     * be sent back by the importer.
     */
    // 这里只数当前目录项，仅保留快照目录项的分片也会跳过。
    if (cd->get_num_head_items() == 0) {
      continue;
    }

    dout(7) << "try to export nicely " << cd->get_path() << " to " << target << " mask " << bitmask_to_str(rank_mask_bitset) << dendl;
    // 先排队再按在途容量尝试导出，目标活跃性、静默和隔离由 Migrator 复核。
    mds->mdcache->migrator->export_dir_nicely(cd, target);
  }
}

// 先落实队列内目录自身的策略，再按继承关系复查现有权威子树。
void MDBalancer::handle_export_pins(void)
{
  // 最大 rank 数决定固定目标现在能否使用。
  const mds_rank_t max_mds = mds->mdsmap->get_max_mds();
  auto mdcache = mds->mdcache;

  // 直接操作缓存持有的队列，让未完成的目录留待后续检查。
  auto &q = mdcache->export_pin_queue;
  auto it = q.begin();
  dout(20) << "export_pin_queue size=" << q.size() << dendl;
  while (it != q.end()) {
    // 预先移到下一项，当前元素可能被删除或转入延迟队列。
    auto cur = it++;
    CInode *in = *cur;
    ceph_assert(in->is_dir());

    // 先禁用继承，只看该目录自己是否需要独立的子树边界。
    mds_rank_t export_pin = in->get_export_pin(false);
    // 本层没有固定目标时，用特殊值标识需要单独应用掩码的目录。
    if (export_pin == MDS_RANK_NONE && in->has_bal_rank_mask()) {
      export_pin = MDS_RANK_MASK;
    }
    // 同步 inode 上的临时放置标记，清除不再适用的策略。
    in->check_pin_policy(export_pin);

    // 固定编号超出当前范围时暂停处理，不能把它当成临时策略重新哈希。
    if (export_pin >= max_mds) {
      dout(20) << " delay export_pin=" << export_pin << " on " << *in << dendl;
      // 先撤销普通队列标记并摘除当前元素。
      in->state_clear(CInode::STATE_QUEUEDEXPORTPIN);
      q.erase(cur);

      // 用延迟标记和对应队列保留超出范围的请求。
      in->state_set(CInode::STATE_DELAYEDEXPORTPIN);
      mdcache->export_pin_delayed_queue.insert(in);
      continue;
    }

    // 默认允许不拆分，也不指定远端目标。
    unsigned min_frag_bits = 0;
    mds_rank_t target = MDS_RANK_NONE;
    // 非负编号直接指定目的地，各分片共用。
    if (export_pin >= 0)
      target = export_pin;
    // 随机临时放置按 inode 编号映射，同一目录的分片共用结果。
    else if (export_pin == MDS_RANK_EPHEMERAL_RAND)
      target = mdcache->hash_into_rank_bucket(in->ino());
    // 分布式放置先确定最低分片深度，再为每个分片选节点。
    else if (export_pin == MDS_RANK_EPHEMERAL_DIST)
      min_frag_bits = mdcache->get_ephemeral_dist_frag_bits();
    // 掩码只要求建立边界，具体越界检查留给 handle_rank_mask。
    else if (export_pin == MDS_RANK_MASK)
      target = MDS_RANK_MASK;

    dout(20) << " executing export_pin=" << export_pin << " on " << *in << " target " << target << dendl;

    // 只要任一权威分片仍需处理，就要保留整个 inode 的队列项。
    bool remove = true;
    for (auto&& dir : in->get_dirfrags()) {
      // 副本无权改变分片边界或发起迁出。
      if (!dir->is_auth())
	continue;

      // 分布式临时策略要求先满足最小深度，才能按分片分散。
      if (export_pin == MDS_RANK_EPHEMERAL_DIST) {
	if (dir->get_frag().bits() < min_frag_bits) {
	  // 创建或冻结过程中不启动拆分，状态允许时安排快速回调。
	  if (!dir->state_test(CDir::STATE_CREATING) &&
	      !dir->is_frozen() && !dir->is_freezing()) {
	    queue_split(dir, true);
	  }
	  // 即使已排队也要等拆分生效后才能确定目标。
	  remove = false;
	  continue;
	}
	// 将分片前缀也纳入哈希，让同一目录的不同分片可以分居多处。
	target = mdcache->hash_into_rank_bucket(in->ino(), dir->get_frag());
      }

      // 撤销放置要求时只清理由策略保留的辅助边界。
      if (target == MDS_RANK_NONE) {
	if (dir->state_test(CDir::STATE_AUXSUBTREE)) {
	  // 冻结期间保留边界和队列项，等状态稳定后再合并。
	  if (dir->is_frozen() || dir->is_freezing()) {
	    // try again later
	    remove = false;
	    continue;
	  }
	  dout(10) << " clear auxsubtree on " << *dir << dendl;
	  // 先去掉阻止合并的标记，再由缓存判断能否与父子树合并。
	  dir->state_clear(CDir::STATE_AUXSUBTREE);
	  mds->mdcache->try_subtree_merge(dir);
	}
      // 本机固定和掩码放置都需要保留独立的权威边界。
      } else if (target == mds->get_nodeid() || target == MDS_RANK_MASK) {
        // 已有辅助标记必须对应真正的子树根。
        if (dir->state_test(CDir::STATE_AUXSUBTREE)) {
          ceph_assert(dir->is_subtree_root());
        // 新建或冻结中的分片推迟调整，避免在状态转换中重划边界。
        } else if (dir->state_test(CDir::STATE_CREATING) ||
	           dir->is_frozen() || dir->is_freezing()) {
	  // try again later
	  remove = false;
	  continue;
	// 普通分片先标为辅助子树，再以本机为权威建立边界。
	} else if (!dir->is_subtree_root()) {
	  dir->state_set(CDir::STATE_AUXSUBTREE);
	  mds->mdcache->adjust_subtree_auth(dir, mds->get_nodeid());
	  dout(10) << " create aux subtree on " << *dir << dendl;
	} else {
	  dout(10) << " set auxsubtree bit on " << *dir << dendl;
	  // 已经是子树根时只需补上保留标记。
	  dir->state_set(CDir::STATE_AUXSUBTREE);
	}
      } else {
        /* Only export a directory if it's non-empty. An empty directory will
         * be sent back by the importer.
         */
        // 这轮只对有当前目录项的分片直接发起远端迁移。
        if (dir->get_num_head_items() > 0) {
	  mds->mdcache->migrator->export_dir(dir, target);
        }
	// 无论为空还是刚发起导出，都保留队列项以便重新检查权威归属。
	remove = false;
      }
    }

    // 所有本地分片都处理完后，同步清除排队标记和队列记录。
    if (remove) {
      in->state_clear(CInode::STATE_QUEUEDEXPORTPIN);
      q.erase(cur);
    }
  }

  // 边界调整后重新取得权威子树，覆盖未直接排队的继承者。
  std::vector<CDir*> authsubs = mdcache->get_auth_subtrees();
  bool print_auth_subtrees = true;

  if (authsubs.size() > AUTH_TREES_THRESHOLD &&
      !g_conf()->subsys.should_gather<ceph_subsys_mds, 25>()) {
    dout(15) << "number of auth trees = " << authsubs.size() << "; not "
		"printing auth trees" << dendl;
    print_auth_subtrees = false;
  }

  // 这次允许向祖先查找策略，较近的掩码可截断更上层的固定要求。
  for (auto &cd : authsubs) {
    mds_rank_t export_pin = cd->inode->get_export_pin();
    // 按有效策略校正临时标记，必要时会重新排队。
    cd->inode->check_pin_policy(export_pin);

    // 分布式策略按分片计算，随机策略只按 inode 计算。
    if (export_pin == MDS_RANK_EPHEMERAL_DIST) {
      export_pin = mdcache->hash_into_rank_bucket(cd->ino(), cd->get_frag());
    } else if (export_pin == MDS_RANK_EPHEMERAL_RAND) {
      export_pin = mdcache->hash_into_rank_bucket(cd->ino());
    }

    if (print_auth_subtrees)
      dout(25) << "auth tree " << *cd << " export_pin=" << export_pin << dendl;

    // 只有明确指向范围内其他节点时才直接尝试导出，这一遍没有非空门槛。
    if (export_pin >= 0 && export_pin != mds->get_nodeid() &&
	export_pin < mds->mdsmap->get_max_mds()) {
      mdcache->migrator->export_dir(cd, export_pin);
    }
  }
}

// 活跃 rank 定期执行放置检查和采样，只有零号负责发起新的均衡轮次。
void MDBalancer::tick()
{
  // 映射中的自动均衡开关只参与后面的发起条件。
  bool balance_automate = mds->mdsmap->allows_balance_automate();
  time now = clock::now();

  // 先建立或撤销固定边界，再对调整后的权威子树检查掩码。
  if (bal_export_pin) {
    handle_export_pins();
    handle_rank_mask();
  }

  // sample?
  // 超过采样间隔才推进时间戳，实际复制判断留给各目录的读访问。
  if (chrono::duration<double>(now-last_sample).count() >
    bal_sample_interval) {
    dout(15) << "tick last_sample now " << now << dendl;
    last_sample = now;
  }

  // We can use duration_cast below, although the result is an int,
  // because the values from g_conf are also integers.
  // balance?
  // 还需间隔为正且已到期，次数为零时可由超过非负运行秒数门槛重新触发。
  if (balance_automate
      && mds->get_nodeid() == 0
      && mds->is_active()
      && bal_interval > 0
      && chrono::duration_cast<chrono::seconds>(now - last_heartbeat).count() >= bal_interval
      && (num_bal_times || (bal_max_until >= 0 && mds->get_uptime().count() > bal_max_until))) {
    // 在检查降级和缓存状态前就记录尝试时间，因此推迟发送也会消耗次数。
    last_heartbeat = now;
    send_heartbeat();
    // 计数从零减成负数后仍能通过下一次的非零判断。
    num_bal_times--;
  }

  mds->mdcache->show_subtrees(10, true);
}




// 缓存尚未打开时用内部上下文保留一次发送意图。
class C_Bal_SendHeartbeat : public MDSInternalContext {
public:
  // 只保存所属 rank，恢复时再取最新负载和轮次。
  explicit C_Bal_SendHeartbeat(MDSRank *mds_) : MDSInternalContext(mds_) { }
  // 缓存通知后重新走发送入口，再检查集群是否降级。
  void finish(int f) override {
    mds->balancer->send_heartbeat();
  }
};


// 以配置选定的统一口径把多维指标换成节点间可比较的分值。
double mds_load_t::mds_load(int64_t bal_mode) const
{
  switch(bal_mode) {
  // 综合模式混合权威与全部元数据热度，再加请求速率和十倍队列长度。
  case 0:
    return
      .8 * auth.meta_load() +
      .2 * all.meta_load() +
      req_rate +
      10.0 * queue_len;

  // 模式一只看请求速率与积压，忽略目录热度。
  case 1:
    return req_rate + 10.0*queue_len;

  // 模式二只取进程每秒消耗的 CPU 滴答数。
  case 2:
    return cpu_load_avg;

  }
  // 未知模式没有默认换算规则，直接终止。
  ceph_abort();
  return 0;
}

// 将当前目录热度、瞬时队列长度和累计计数器的区间变化组成心跳样本。
mds_load_t MDBalancer::get_load()
{
  auto now = clock::now();

  // 汇总时使用零衰减率，避免对各分片已有的热度再做一次时间衰减。
  mds_load_t load{DecayRate()}; /* zero DecayRate! */

  // 没有缓存根时跳过目录汇总，仍可采集进程和消息指标。
  if (mds->mdcache->get_root()) {
    auto&& ls = mds->mdcache->get_root()->get_dirfrags();
    // 根目录也可能有多个分片，分别累计权威范围和全部访问。
    for (auto &d : ls) {
      load.auth.add(d->pop_auth_subtree_nested);
      load.all.add(d->pop_nested);
    }
  } else {
    dout(20) << "no root, no load" << dendl;
  }

  // 读取同一采样点的请求、路径遍历和命中总数，后面只比较增量。
  uint64_t num_requests = mds->get_num_requests();
  uint64_t num_traverse = mds->logger->get(l_mds_traverse);
  uint64_t num_traverse_hit = mds->logger->get(l_mds_traverse_hit);

  // 读取进程 CPU 计数失败时保留初值一，仍继续处理其他指标。
  uint64_t cpu_time = 1;
  {
    uint64_t ticks = 0;
    std::string err;
    // 这里取进程累计滴答数，稍后除以经过的秒数。
    if (ceph::read_process_cpu_ticks(&ticks, &err)) {
      cpu_time = ticks;
    } else {
      derr << err << dendl_impl;
    }
  }

  // 分发队列取当前长度，无需与前一轮做差。
  load.queue_len = messenger->get_dispatch_queue_len();

  bool update_last = true;
  // 首次采样或时钟未前进时跳过速率计算，保留更新基线的默认选择。
  if (last_get_load != clock::zero() &&
      now > last_get_load) {
    double el = std::chrono::duration<double>(now-last_get_load).count();
    // 至少积累一秒才用差值重新估算各速率。
    if (el >= 1.0) {
      // 只在计数递增时相减，避免无符号计数回退造成虚高。
      if (num_requests > last_num_requests)
	load.req_rate = (num_requests - last_num_requests) / el;
      // CPU 指标以滴答每秒计，这里没有换成利用率百分比。
      if (cpu_time > last_cpu_time)
	load.cpu_load_avg = (cpu_time - last_cpu_time) / el;
      // 遍历数和命中数都增加时才计算比值，分母取本区间遍历次数。
      if (num_traverse > last_num_traverse && num_traverse_hit > last_num_traverse_hit)
        load.cache_hit_rate = (double)(num_traverse_hit - last_num_traverse_hit) / (num_traverse - last_num_traverse);
    } else {
      // 时间过短则尝试沿用本机样本，刚清空负载表时可能找不到。
      auto p = mds_load.find(mds->get_nodeid());
      if (p != mds_load.end()) {
	load.req_rate = p->second.req_rate;
	load.cpu_load_avg = p->second.cpu_load_avg;
	load.cache_hit_rate = p->second.cache_hit_rate;
      }
      // 计数均未回退就继续积累原窗口，否则用当前值重建基线。
      if (num_requests >= last_num_requests && cpu_time >= last_cpu_time &&
          num_traverse >= last_num_traverse && num_traverse_hit >= last_num_traverse_hit)
	update_last = false;
    }
  }

  // 时间和四个计数一起推进，保持下次计算的区间一致。
  if (update_last) {
    last_num_requests = num_requests;
    last_cpu_time = cpu_time;
    last_get_load = now;
    last_num_traverse = num_traverse;
    last_num_traverse_hit = num_traverse_hit;
  }

  dout(15) << load << dendl;
  return load;
}

/*
 * Read synchronously from RADOS using a timeout. We cannot do daemon-local
 * fallbacks (i.e. kick off async read when we are processing the map and
 * check status when we get here) with the way the mds is structured.
 */
// 将元数据池中的策略对象读到本机，调用线程限时等待异步读通知。
int MDBalancer::localize_balancer()
{
  /* reset everything */
  // 完成回调会写入完成标记和结果码，本函数随后只检查结果码和等待状态。
  bool ack = false;
  int r = 0;
  bufferlist lua_src;
  // 这把局部锁供等待方与 C_SafeCond 交接结果，作用域限于这次读取。
  ceph::mutex lock = ceph::make_mutex("lock");
  ceph::condition_variable cond;

  /* we assume that balancer is in the metadata pool */
  // 映射给出对象名，目标池取当前文件系统的元数据池。
  object_t oid = object_t(mds->mdsmap->get_balancer());
  object_locator_t oloc(mds->get_metadata_pool());
  // 从头读取对象当前版本，回调持有栈上同步对象和结果变量的引用。
  ceph_tid_t tid = mds->objecter->read(oid, oloc, 0, 0, CEPH_NOSNAP, &lua_src, 0,
                                       new C_SafeCond(lock, cond, &ack, &r));
  dout(15) << "launched non-blocking read tid=" << tid
           << " oid=" << oid << " oloc=" << oloc << dendl;

  /* timeout: if we waste half our time waiting for RADOS, then abort! */
  // 等待上限按整秒取心跳间隔的一半，奇数向下取整。
  std::cv_status ret_t = [&] {
    // 等待时释放局部锁让回调写入并通知，返回时重新持锁，退出闭包即解锁。
    std::unique_lock locker{lock};
    // 单次等待没有用 ack 作谓词，唤醒状态本身无法证明读取已完成。
    return cond.wait_for(locker, std::chrono::seconds(bal_interval / 2));
  }();
  /* success: store the balancer in memory and set the version. */
  // 非零结果直接向上传递，不用本次缓冲区替换策略。
  if (!r) {
    // 结果仍为零且等待超时时按操作编号请求取消，向均衡路径报告超时。
    if (ret_t == std::cv_status::timeout) {
      mds->objecter->op_cancel(tid, -ECANCELED);
      return -ETIMEDOUT;
    }
    // 先保存源码再记录对象名，后续以名称判断是否需要重读。
    bal_code.assign(lua_src.to_str());
    bal_version.assign(oid.name);
    dout(10) "bal_code=" << bal_code << dendl;
  }
  return r;
}

// 发起或响应负载交换，将本机样本和导入来源发给其他在线节点。
void MDBalancer::send_heartbeat()
{
  // 集群降级时直接放弃这次发送，不注册重试。
  if (mds->is_cluster_degraded()) {
    dout(10) << "degraded" << dendl;
    return;
  }

  // 缓存未就绪则等打开后重入，避免在缺少目录视图时开始新轮次。
  if (!mds->mdcache->is_open()) {
    dout(10) << "not open" << dendl;
    mds->mdcache->wait_for_open(new C_Bal_SendHeartbeat(mds));
    return;
  }

  // 只有零号在发送时递增轮次并清空上轮样本，其余节点在接收时对齐。
  if (mds->get_nodeid() == 0) {
    beat_epoch++;
    mds_load.clear();
  }

  // my load
  // 在广播前取一次本机负载，所有接收方共用同一份采样。
  mds_load_t load = get_load();
  mds->logger->set(l_mds_load_cent, 100 * load.mds_load(bal_mode));
  mds->logger->set(l_mds_dispatch_queue_len, load.queue_len);

  // 本机不向自己发消息，先把自己的样本纳入收齐判断。
  auto em = mds_load.emplace(std::piecewise_construct, std::forward_as_tuple(mds->get_nodeid()), std::forward_as_tuple(load));
  // 已有本机记录时用最新采样替换，不能重复计数。
  if (!em.second) {
    em.first->second = load;
  }

  // import_map -- how much do i import from whom
  map<mds_rank_t, float> import_map;
  // 按子树根 inode 的权威方归集热度，用于优先把负载送回来源。
  for (auto& im : mds->mdcache->get_auth_subtrees()) {
    mds_rank_t from = im->inode->authority().first;
    // 本机持有 inode 权威的子树和 stray 目录不计入外来负载。
    if (from == mds->get_nodeid()) continue;
    if (im->get_inode()->is_stray()) continue;
    // 只累计这棵权威子树内的负载，独立嵌套子树另行统计。
    import_map[from] += im->pop_auth_subtree.meta_load();
  }
  // 本机也要用来源表做匹配，故先在本地保留一份。
  mds_import_map[ mds->get_nodeid() ] = import_map;


  dout(3) << " epoch " << beat_epoch << " load " << load << dendl;
  for (const auto& [rank, load] : import_map) {
    dout(5) << "  import_map from " << rank << " -> " << load << dendl;
  }


  set<mds_rank_t> up;
  // 广播范围取在线集合，允许迁往哪些节点要到选树时再判断。
  mds->get_mds_map()->get_up_mds_set(up);
  for (const auto& r : up) {
    // 自身样本已经入表，跳过本机。
    if (r == mds->get_nodeid())
      continue;
    // 为每个接收方封装相同轮次、负载和按来源汇总的导入量。
    auto hb = make_message<MHeartbeat>(load, beat_epoch);
    hb->get_import_map() = import_map;
    // 交给 rank 发送，不在这里等待对端完成均衡。
    mds->send_message_mds(hb, r);
  }
}

// 将客户端的目录掩码列表解析为位图，全部校验通过后才写回。
int MDBalancer::rank_mask_list_str_to_bitset(CInode *cur, std::string& rank_mask_list_str, max_mds_bitset_t& rank_mask_bitset, std::ostream& ss)
{
  typedef boost::tokenizer<boost::char_separator<char>> tokenizer;
  // keep empty tokens so that "1,,2" and a trailing ',' are rejected
  // 保留空字段，让连续逗号或尾随逗号进入错误分支。
  boost::char_separator<char> sep{",", "", boost::keep_empty_tokens};
  tokenizer tokens{rank_mask_list_str, sep};
  max_mds_bitset_t temp_mask_bitset;

  // 逐项解析编号，重复编号只会设置同一位。
  for (const auto &token : tokens) {
    // The value comes from a client. ceph::parse() does not throw and
    // fails on an empty token, whitespace, a base prefix, trailing
    // characters and on a number that does not fit.
    auto rank = ceph::parse<mds_rank_t>(token);
    // 限制的是位图可表示范围，允许预先写入超出当前集群规模的编号。
    if (!rank || *rank < 0 || *rank >= MAX_MDS) {
      ss << "bad vxattr value, unable to parse string";
      return -EINVAL;
    }
    temp_mask_bitset.set(*rank);
  }

  // 空集合没有可用目标，向调用方返回参数错误和原因。
  if (temp_mask_bitset.none()) {
    ss << "at least one rank must be set";
    return -EINVAL;
  }

  // 根目录必须允许零号，子目录可以使用不含零号的集合。
  if (cur->is_root() && !temp_mask_bitset.test(0)) {
    ss << "bad vxattr value, rank0 must be set for root dir";
    return -EINVAL;
  }

  // 用临时结果整体覆盖输出，前面任一失败都不会留下部分位图。
  rank_mask_bitset = temp_mask_bitset;
  return 0;
}

/*
 * The ranks the subtree at dir may be balanced to. Fails if the subtree is
 * placed by an export pin instead (its own, or one inherited with no
 * ceph.dir.bal.mask in between), or if no usable mask applies.
 */
// 按目录的有效放置策略解析掩码，区分固定放置与无效配置。
int MDBalancer::get_rank_mask_bitset(CDir *dir, max_mds_bitset_t& rank_mask_bitset)
{
  CInode *diri = dir->get_inode();
  // 已有生效的固定策略时退出，调用者应跳过按掩码分配。
  if (diri->get_export_pin() != MDS_RANK_NONE) {
    return -ENOENT;
  }

  // 找到提供策略的 inode，再读取它的目录扩展属性。
  CInode *in = diri->get_rank_mask_inode();
  std::string bal_rank_mask = in->get_bal_rank_mask_from_xattrs();
  int r;

  // 仅在追溯到根且根没有显式值时才借用文件系统级掩码。
  if (in->is_root() && bal_rank_mask.size() == 0) {
    rank_mask_bitset = mds->mdsmap->get_bal_rank_mask_bitset();
    dout(10) << " bal_rank_mask is obtained from mdsmap " << mds->mdsmap->get_num_mdss_in_rank_mask_bitset() << 
      " " <<
      mds->mdsmap->get_bal_rank_mask() << dendl;
    // 映射返回空位图时没有合法目的地。
    if (rank_mask_bitset.count() == 0) {
      dout(10) << "at least one rank must be set" << dendl;
      r = -EINVAL;
    } else {
      r = 0;
    }
  } else {
    dout(7) << dir->get_path() << " " << bal_rank_mask << dendl;
    CachedStackStringStream css;
    // 显式掩码与客户端设置时共用校验逻辑，根目录约束按策略所属 inode 判断。
    r = rank_mask_list_str_to_bitset(in, bal_rank_mask, rank_mask_bitset, *css);
    dout(10) << css->str() << dendl;
  }
  return r;
}

std::string MDBalancer::bitmask_to_str(max_mds_bitset_t& bitmask)
{
    std::string mask_str = bitmask.to_string();
    std::reverse(mask_str.begin(), mask_str.end());
    mask_str.resize(mds->mdsmap->get_max_mds());
    std::reverse(mask_str.begin(), mask_str.end());
    return mask_str;
}

// 从心跳更新本地负载视图，再决定本机能否运行本轮策略。
void MDBalancer::handle_heartbeat(const cref_t<MHeartbeat> &m)
{
  // 以消息来源作为样本键，轮次由心跳载荷单独给出。
  mds_rank_t who = mds_rank_t(m->get_source().num());
  dout(25) << "=== got heartbeat " << m->get_beat() << " from " << m->get_source().num() << " " << m->get_load() << dendl;

  // 非活跃节点不参与本轮收集。
  if (!mds->is_active())
    return;

  // 缓存未打开时保留原消息，打开后重新分发并复查节点状态。
  if (!mds->mdcache->is_open()) {
    dout(10) << "opening root on handle_heartbeat" << dendl;
    mds->mdcache->wait_for_open(new C_MDS_RetryMessage(mds, m));
    return;
  }

  // 降级期间丢弃心跳，避免依据不完整的参与者视图迁出。
  if (mds->is_cluster_degraded()) {
    dout(10) << " degraded, ignoring" << dendl;
    return;
  }

  // 非零号可能先收到同伴的新轮次，先切换轮次以便保留这份早到的样本。
  if (mds->get_nodeid() != 0 && m->get_beat() > beat_epoch) {
    dout(10) << "receive next epoch " << m->get_beat() << " from mds." << who << " before mds0" << dendl;

    beat_epoch = m->get_beat();
    // clear the mds load info whose epoch is less than beat_epoch 
    // 清空旧样本后重新计数，来源表随各节点新心跳逐项覆盖。
    mds_load.clear();
  }

  // 零号心跳触发本机广播，即使同伴已提前带来相同轮次。
  if (who == 0) {
    dout(20) << " from mds0, new epoch " << m->get_beat() << dendl;
    // 只在轮次不同才清表，避免抹去已经收到的同轮数据。
    if (beat_epoch != m->get_beat()) {
      beat_epoch = m->get_beat();
      mds_load.clear();
    }

    // 先把本机样本放入收集表并广播，再登记零号的样本。
    send_heartbeat();

    mds->mdcache->show_subtrees();
  // 只有本机为零号时，才在此拒绝其他节点轮次不符的心跳。
  } else if (mds->get_nodeid() == 0) {
    if (beat_epoch != m->get_beat()) {
      dout(10) << " old heartbeat epoch, ignoring" << dendl;
      return;
    }
  }

  // Keep the load of every rank, in my mask or not: prep_rebalance() and
  // mantle_prep_rebalance() index mds_load by rank once it is complete.
  {
    // 收集表保留掩码外节点，以便策略能按连续编号读取全体指标。
    auto em = mds_load.emplace(std::piecewise_construct, std::forward_as_tuple(who), std::forward_as_tuple(m->get_load()));
    // 同一来源再次到达只覆盖样本，表大小保持不变。
    if (!em.second) {
      em.first->second = m->get_load();
    }
  }
  // 来源分布也以该发送方这次报告为准。
  mds_import_map[who] = m->get_import_map();

  // 根据当前映射刷新默认掩码，再叠加本机各棵子树的有效范围。
  mds->mdsmap->update_num_mdss_in_rank_mask_bitset();

  max_mds_bitset_t my_bal_rank_mask_bitset;
  std::vector<CDir*> authsubs = mds->mdcache->get_auth_subtrees();
  int overlap_count = 0;
  // 逐棵判断本机是否属于该子树允许的均衡集合。
  for (auto &cd : authsubs) {
    max_mds_bitset_t temp_bitset;
    int r = get_rank_mask_bitset(cd, temp_bitset);
    // 固定放置或没有可用掩码的子树不参与并集。
    if (r != 0)
      continue;

    dout(10) << " authsubtree bitset mask "<< bitmask_to_str(temp_bitset) << " bit count " << temp_bitset.count() << " auth " << cd->authority().first << " " << cd->get_path() << dendl;

    // 只有允许本机的子树才能为本轮提供候选目标。
    if (temp_bitset.test(mds->get_nodeid())) {
      // 并集用于计算整体负载，不能据此把任意一棵子树送往任意候选。
      my_bal_rank_mask_bitset |= temp_bitset;
      overlap_count++;
      if (overlap_count > 1)
        dout(10) << " rank_mask overlap subdir " << *cd << dendl;
    }
  }

  if (overlap_count > 1) {
    dout(10) << " bal_rank_mask of multiple subdirectories overlap with the value: " << overlap_count << dendl;
  }

  // 以本次遍历结果替换旧并集，已失去的权威子树不再贡献目标。
  bal_rank_mask_bitset = my_bal_rank_mask_bitset;

  // 没有可参与的集合时，即使收齐负载也不启动策略。
  if (bal_rank_mask_bitset.any())
  {
    // 收齐条件取集群成员数，包含不在本机掩码内的节点。
    unsigned cluster_size = mds->get_mds_map()->get_num_in_mds();
    // 按不同来源的数量触发计算，此处没有额外的每轮执行一次标记。
    if (mds_load.size() == cluster_size) {
      // let's go!
      //export_empties();  // no!

      /* avoid spamming ceph -w if user does not turn mantle on */
      // 指定策略对象才调用 Mantle，否则直接使用内置算法。
      if (mds->mdsmap->get_balancer() != "") {
        int r = mantle_prep_rebalance();
        // 脚本路径成功就结束本次分发，失败才继续尝试内置匹配。
        if (!r) return;
	mds->clog->warn() << "using old balancer; mantle failed for "
                          << "balancer=" << mds->mdsmap->get_balancer()
                          << " : " << cpp_strerror(r);
      }
      // 内置算法用触发本次计算的心跳编号选择匹配顺序。
      prep_rebalance(m->get_beat());
    }
  } else {
    dout(10) << "Nothing to do because rank mask bitset is cleared "<< bitmask_to_str(bal_rank_mask_bitset) << dendl;
  }
}

// 从一对节点的剩余供需中划出一笔额度，同时更新全局分配和本机计划。
double MDBalancer::try_match(balance_state_t& state, mds_rank_t ex, double& maxex,
                             mds_rank_t im, double& maxim)
{
  // 任一侧没有余额都不能分配，账本保持不变。
  if (maxex <= 0 || maxim <= 0) return 0.0;

  // 取较小值以免超过发送方超载量或接收方缺口。
  double howmuch = std::min(maxex, maxim);

  dout(5) << "   - mds." << ex << " exports " << howmuch << " to mds." << im << dendl;

  // 只为本机负责执行的迁出累加目的地额度。
  if (ex == mds->get_nodeid())
    state.targets[im] += howmuch;

  // 其他节点的配对也要记账，下一次计算余量时才不会重复分配。
  state.exported[ex] += howmuch;
  state.imported[im] += howmuch;

  // 同步扣减调用方循环正在使用的两个余额。
  maxex -= howmuch;
  maxim -= howmuch;

  return howmuch;
}

// 按分片编号登记拆分，允许紧急回调抢在普通定时器之前处理。
void MDBalancer::queue_split(const CDir *dir, bool fast)
{
  constexpr const auto &_func_ = __func__;
  dout(10) << _func_ << " enqueuing " << *dir
                       << " (fast=" << fast << ")" << dendl;

  // 等待期间目录可能被逐出或迁走，回调只捕获可重新查找的标识。
  const dirfrag_t df = dir->dirfrag();

  auto callback = [this, df](int r) {
    // 定时器与内部等待队列在 MDS 锁下串行处理，只有删到待办标记的回调继续。
    if (split_pending.erase(df) == 0) {
      // Someone beat me to it.  This can happen in the fast splitting
      // path, because we spawn two contexts, one with mds->timer and
      // one with mds->queue_waiter.  The loser can safely just drop
      // out.
      return;
    }

    // 已经进入停止阶段就丢弃本次请求，标记已清除。
    if (mds->is_stopping()) {
      // not a good time. This could have been (!mds->is_active())
      // or at least (mds->is_stopping() || mds->is_stopped()), but
      // is_stopped() is never true because an MDS respawns as soon as it's removed from the map;
      // the narrow is_stopping check is to avoid potential regressions
      // due to unknown coupling with other parts of the MDS (especially multiple ranks).
      dout(5) << "ignoring the " << _func_ << " callback because the MDS state is '" << ceph_mds_state_name(mds->get_state()) << "'" << dendl;
      return;
    }

    auto mdcache = mds->mdcache;

    // 用当前缓存重查分片，原对象消失时无需重建目录。
    CDir *dir = mdcache->get_dirfrag(df);
    if (!dir) {
      dout(10) << "drop split on " << df << " because not in cache" << dendl;
      return;
    }
    // 等待期间可能已迁出，副本不能启动拆分。
    if (!dir->is_auth()) {
      dout(10) << "drop split on " << df << " because non-auth" << dendl;
      return;
    }

    // Pass on to MDCache: note that the split might still not
    // happen if the checks in MDCache::can_fragment fail.
    dout(10) << _func_ << " splitting " << *dir << dendl;
    // 回调执行时再读取配置，位数表示在现有前缀上增加的长度。
    int bits = bal_split_bits;
    // 分布式临时放置还要求拆分后达到最小前缀深度。
    if (dir->inode->is_ephemeral_dist()) {
      unsigned min_frag_bits = mdcache->get_ephemeral_dist_frag_bits();
      // 默认增量不足时一次补齐差额。
      if (df.frag.bits() + bits < min_frag_bits)
	bits = min_frag_bits - df.frag.bits();
    }
    // 缓存还会检查分片条件和总位数上限，通过后才创建内部请求并冻结。
    mdcache->split_dir(dir, bits);
  };

  // 先登记再调度，普通路径据插入结果避免重复定时。
  auto ret = split_pending.insert(df);
  bool is_new = ret.second;

  // 快速路径即使已有定时器也排入内部等待队列，缩短超大目录的等待时间。
  if (fast) {
    // Do the split ASAP: enqueue it in the MDSRank waiters which are
    // run at the end of dispatching the current request
    mds->queue_waiter(new MDSInternalContextWrapper(mds, 
          new LambdaContext(std::move(callback))));
  // 普通路径只在首次登记时延迟执行，给突发访问留出处理时间。
  } else if (is_new) {
    // Set a timer to really do the split: we don't do it immediately
    // so that bursts of ops on a directory have a chance to go through
    // before we freeze it.
    mds->timer.add_event_after(bal_fragment_interval,
                               new LambdaContext(std::move(callback)));
  }
}

// 延迟检查同一目录的相邻分片，选取当前可合并到的最浅前缀。
void MDBalancer::queue_merge(CDir *dir)
{
  // 回调按编号重查缓存，不延长目录对象的生命周期。
  const auto frag = dir->dirfrag();
  constexpr const auto &_func_ = __func__;
  auto callback = [this, frag](int r) {
    // 根前缀没有可合并的上一级，调用者必须传入已拆分的片段。
    ceph_assert(frag.frag != frag_t());

    // frag must be in this set because only one context is in flight
    // for a given frag at a time (because merge_pending is checked before
    // starting one), and this context is the only one that erases it.
    // 先释放待办标记，即使后续检查失败也允许以后重新安排。
    merge_pending.erase(frag);

    // 停止阶段不再发起新的分片变更。
    if (mds->is_stopping()) {
      // not a good time. This could have been (!mds->is_active())
      // or at least (mds->is_stopping() || mds->is_stopped()), but
      // is_stopped() is never true because an MDS respawns as soon as it's removed from the map;
      // the narrow is_stopping check is to avoid potential regressions
      // due to unknown coupling with other parts of the MDS (especially multiple ranks).
      dout(5) << "ignoring the " << _func_ << " callback because the MDS state is '" << ceph_mds_state_name(mds->get_state()) << "'" << dendl;
      return;
    }

    auto mdcache = mds->mdcache;
    // 原分片已不在缓存时放弃，不能沿用排队时的指针。
    CDir *dir = mdcache->get_dirfrag(frag);
    if (!dir) {
      dout(10) << "drop merge on " << frag << " because not in cache" << dendl;
      return;
    }
    ceph_assert(dir->dirfrag() == frag);

    // 失去权威后由新的负责节点决定是否合并。
    if(!dir->is_auth()) {
      dout(10) << "drop merge on " << *dir << " because lost auth" << dendl;
      return;
    }

    dout(10) << "merging " << *dir << dendl;

    CInode *diri = dir->get_inode();

    // 普通目录可以合回根，分布式临时放置要保留最低分片深度。
    unsigned min_frag_bits = 0;
    if (diri->is_ephemeral_dist())
      min_frag_bits = mdcache->get_ephemeral_dist_frag_bits();

    frag_t fg = dir->get_frag();
    // 每轮试探上一级，失败时保留此前已经验证的合并范围。
    while (fg.bits() > min_frag_bits) {
      frag_t sibfg = fg.get_sibling();
      // 兄弟前缀可能继续分裂，必须取齐它覆盖的所有叶分片。
      auto&& [complete, sibs] = diri->get_dirfrags_under(sibfg);
      // 缓存不完整时不能仅凭已见分片推断整组可合并。
      if (!complete) {
        dout(10) << "  not all sibs under " << sibfg << " in cache (have " << sibs << ")" << dendl;
        break;
      }
      bool all = true;
      // 对每个兄弟叶片复查本地权威和大小，合并大小也计入快照条目。
      for (auto& sib : sibs) {
	auto is_auth = sib->is_auth();
	auto should_merge = sib->should_merge();

	dout(20) << ": sib=" << *sib << ", is_auth=" << is_auth << ", should_merge="
		 << should_merge << dendl;
        // 任一叶片不满足条件就放弃向这一层扩展。
        if (!is_auth || !should_merge) {
          all = false;
          break;
        }
      }
      // 终止外层试探，仍可使用先前通过检查的较小范围。
      if (!all) {
        dout(10) << "  not all sibs under " << sibfg << " " << sibs << " should_merge" << dendl;
        break;
      }
      dout(10) << "  all sibs under " << sibfg << " " << sibs << " should merge" << dendl;
      // 整组通过后把父前缀作为下一次试探的起点。
      fg = fg.parent();
    }

    // 至少上移一级才交给 MDCache，它还会复核完整性和分片条件。
    if (fg != dir->get_frag())
      mdcache->merge_dir(diri, fg);
  };

  // 同一分片只挂一个合并定时器，重复请求沿用原等待时间。
  if (merge_pending.count(frag) == 0) {
    dout(20) << " enqueued dir " << *dir << dendl;
    // 先记下待办，再将回调交给使用 MDS 锁的定时器。
    merge_pending.insert(frag);
    mds->timer.add_event_after(bal_fragment_interval,
        new LambdaContext(std::move(callback)));
  } else {
    dout(20) << " dir already in queue " << *dir << dendl;
  }
}

// 两类标记任一存在就表示仍有调度意图，回调开始后标记即被消费。
bool MDBalancer::is_fragment_pending(dirfrag_t df) {
  return split_pending.count(df) || merge_pending.count(df);
}

// 内置策略把节点间的负载差换算成子树热度，再为持续过载的发送方配对。
void MDBalancer::prep_rebalance(int beat)
{
  // 本轮重新分配供需，上一轮匹配余额不沿用。
  balance_state_t state;

  if (g_conf()->mds_thrash_exports) {
    //we're going to randomly export to all the mds in the cluster
    set<mds_rank_t> up_mds;
    mds->get_mds_map()->get_up_mds_set(up_mds);
    for (const auto &rank : up_mds) {
      state.targets[rank] = 0.0;
    }
  } else {
    // 按成员数遍历心跳，单独保存本机编号用于换算与筛选。
    int cluster_size = mds->get_mds_map()->get_num_in_mds();
    mds_rank_t whoami = mds->get_nodeid();
    // 递归寻找目录时从此刻计算总耗时，包含匹配阶段。
    rebalance_time = clock::now();

    dout(7) << "cluster loads are" << dendl;

    // 清掉 Migrator 尚未启动的队列并推进队列代次，已开始的迁移另有状态。
    mds->mdcache->migrator->clear_export_queue();

    // rescale!  turn my mds_load back into meta_load units
    // 缺少可用的本机换算样本时保持原尺度。
    double load_fac = 1.0;
    map<mds_rank_t, mds_load_t>::iterator m = mds_load.find(whoami);
    // 只有本机综合分值为正时才能作分母。
    if ((m != mds_load.end()) && (m->second.mds_load(bal_mode) > 0)) {
      double metald = m->second.auth.meta_load();
      double mdsld = m->second.mds_load(bal_mode);
      // 用本机权威热度与节点分值的比值统一换算所有参与方。
      load_fac = metald / mdsld;
      dout(7) << " load_fac is " << load_fac
	      << " <- " << m->second.auth << " " << metald
	      << " / " << mdsld
	      << dendl;
    }

    // 丢弃上一轮折算值，防止旧掩码中的节点继续参与。
    mds_meta_load.clear();

    double total_load = 0.0;
    // 按负载排序并保留同分节点，后面可从两端选择配对顺序。
    multimap<double,mds_rank_t> load_map;
    // 逐个读取已收齐的成员样本，跳过本机掩码并集之外的编号。
    for (mds_rank_t i=mds_rank_t(0); i < mds_rank_t(cluster_size); i++) {
      if (test_rank_mask(i) == false) {
        continue;
      }
      mds_load_t& load = mds_load.at(i);

      // 同一换算系数让各节点的超额和缺口能直接与目录热度比较。
      double l = load.mds_load(bal_mode) * load_fac;
      mds_meta_load[i] = l;

      if (whoami == 0)
	dout(7) << "  mds." << i
		<< " " << load
		<< " = " << load.mds_load(bal_mode)
		<< " ~ " << l << dendl;

      // 记下本机负载，同时累加用于求均值的参与者负载。
      if (whoami == i) my_load = l;
      total_load += l;

      load_map.insert(pair<double,mds_rank_t>( l, i ));
    }

    // 掩码若只指向集群外的编号就没有分母，直接结束。
    if (load_map.empty()) {
      dout(7) << "no rank of my mask is in the cluster, doing nothing." << dendl;
      return;
    }

    // target load: only the ranks of my mask that are in the cluster
    // count, a mask may name ranks beyond it
    // 分母取实际入选的节点数，预留编号不摊薄均值。
    target_load = total_load / (double)load_map.size();
    dout(7) << "my load " << my_load
	    << "   target " << target_load
	    << "   total " << total_load
	    << dendl;

    // under or over?
    // 在均值上加入相对容差，避免轻微偏高就启动迁移。
    auto bal_min_rebalance = g_conf().get_val<double>("mds_bal_min_rebalance");
    // 逐个刷新本轮仍低于过载门槛的节点，其他节点保留历史轮次。
    for (const auto& [load, rank] : load_map) {
      if (test_rank_mask(rank) && load < target_load * (1.0 + bal_min_rebalance)) {
	dout(7) << " mds." << rank << " is underloaded or barely overloaded." << dendl;
	mds_last_epoch_under_map[rank] = beat_epoch;
      }
    }

    // 首次查询缺失的记录会得到零，表示没有已知的低负载轮次。
    int last_epoch_under = mds_last_epoch_under_map[whoami];
    // 本轮刚刷新过记录，说明本机还未达到迁出门槛。
    if (last_epoch_under == beat_epoch) {
      dout(7) << "  i am underloaded or barely overloaded, doing nothing." << dendl;
      return;
    }
    auto overload_epochs = g_conf().get_val<int64_t>("mds_bal_overload_epochs");
    // am i over long enough?
    // 仅有非零历史时才检查持续轮数，缺少历史不会强制等待完整窗口。
    if (last_epoch_under && beat_epoch - last_epoch_under < overload_epochs) {
      dout(7) << "  i am overloaded, but only for " << (beat_epoch - last_epoch_under) << " epochs" << dendl;
      return;
    }

    dout(7) << "  i am sufficiently overloaded" << dendl;


    // first separate exporters and importers
    // 两组都按负载升序保存，接收方越靠前可容纳的负载越多。
    multimap<double,mds_rank_t> importers;
    multimap<double,mds_rank_t> exporters;
    set<mds_rank_t>             importer_set;
    set<mds_rank_t>             exporter_set;

    // 再次遍历参与者，用均值划分供需，用历史限制谁能迁出。
    for (multimap<double,mds_rank_t>::iterator it = load_map.begin();
	 it != load_map.end();
	 ++it) {
      // 严格低于均值才有可接收的缺口。
      if (it->first < target_load) {
	dout(15) << "   mds." << it->second << " is importer" << dendl;
	importers.insert(pair<double,mds_rank_t>(it->first,it->second));
	importer_set.insert(it->second);
      } else {
	// 达到均值仍需排除最近才越过门槛的节点。
	int mds_last_epoch_under = mds_last_epoch_under_map[it->second];
	if (!(mds_last_epoch_under && beat_epoch - mds_last_epoch_under < overload_epochs)) {
	  dout(15) << "   mds." << it->second << " is exporter" << dendl;
	  exporters.insert(pair<double,mds_rank_t>(it->first,it->second));
	  exporter_set.insert(it->second);
	}
      }
    }


    // determine load transfer mapping

    if (true) {
      // analyze import_map; do any matches i can

      dout(15) << "  matching exporters to import sources" << dendl;

      // big -> small exporters
      // 优先处理最重的发送方，先尝试把负载移回其导入来源。
      for (multimap<double,mds_rank_t>::reverse_iterator ex = exporters.rbegin();
	   ex != exporters.rend();
	   ++ex) {
	double ex_target_load = test_rank_mask(ex->second) ? target_load : 0.0;
	// 扣除已分配量后只处理超过浮点容差的余额。
	double maxex = get_maxex(state, ex->second, ex_target_load);
	if (maxex <= .001) continue;

	// check importers. for now, just in arbitrary order (no intelligent matching).
	// 来源表只提供优先顺序，单次配对量不受历史导入量限制。
	for (map<mds_rank_t, float>::iterator im = mds_import_map[ex->second].begin();
	     im != mds_import_map[ex->second].end();
	     ++im) {
          // 导入来源也必须属于本机参与的掩码集合。
          if (!test_rank_mask(im->first)) {
            continue;
          }
	  // 按来源当前负载与已接收计划计算缺口，已满就尝试下一个来源。
	  double maxim = get_maxim(state, im->first, target_load);
	  if (maxim <= .001) continue;
	  // 记入双方账本，发送方余额耗尽后停止扫描其余来源。
	  try_match(state, ex->second, maxex, im->first, maxim);
	  if (maxex <= .001) break;
	}
      }
    }

    // old way
    // 奇数轮从最重的发送方与最轻的接收方开始补配。
    if (beat % 2 == 1) {
      dout(15) << "  matching big exporters to big importers" << dendl;
      // big exporters to big importers
      multimap<double,mds_rank_t>::reverse_iterator ex = exporters.rbegin();
      multimap<double,mds_rank_t>::iterator im = importers.begin();
      // 两端都还有候选时，重新扣除来源优先阶段已分配的量。
      while (ex != exporters.rend() &&
	     im != importers.end()) {
	double ex_target_load = test_rank_mask(ex->second) ? target_load : 0.0;
	double maxex = get_maxex(state, ex->second, ex_target_load);
	double maxim = get_maxim(state, im->second, target_load);
	// 配对前任一余量过小会结束整个循环，不会自动跳到下一个节点。
	if (maxex < .001 || maxim < .001) break;
	// 分配后只推进已耗尽的一侧，另一侧仍可参与下一对。
	try_match(state, ex->second, maxex, im->second, maxim);
	if (maxex <= .001) ++ex;
	if (maxim <= .001) ++im;
      }
    } else { // new way
      dout(15) << "  matching small exporters to big importers" << dendl;
      // small exporters to big importers
      // 偶数轮改从负载最小的发送方开始，接收方仍从缺口最大者开始。
      multimap<double,mds_rank_t>::iterator ex = exporters.begin();
      multimap<double,mds_rank_t>::iterator im = importers.begin();
      // 每次按累计账本重算这对节点的实际余额。
      while (ex != exporters.end() &&
	     im != importers.end()) {
	double ex_target_load = test_rank_mask(ex->second) ? target_load : 0.0;
	double maxex = get_maxex(state, ex->second, ex_target_load);
	double maxim = get_maxim(state, im->second, target_load);
	// 与奇数轮一样，配对前余额不足时直接结束补配。
	if (maxex < .001 || maxim < .001) break;
	// 共同扣减额度，双方同时耗尽时两个迭代器都前进。
	try_match(state, ex->second, maxex, im->second, maxim);
	if (maxex <= .001) ++ex;
	if (maxim <= .001) ++im;
      }
    }
  }
  // 只把本机的迁出计划转换成具体候选目录。
  try_rebalance(state);
}

// 按映射选择脚本版本，以全体心跳为输入生成本机的迁出目标。
int MDBalancer::mantle_prep_rebalance()
{
  balance_state_t state;

  /* refresh balancer if it has changed */
  // 比较的是对象名，同名覆盖不会在这里触发重读。
  if (bal_version != mds->mdsmap->get_balancer()) {
    // 先让旧版本失效，读取失败后下一次仍会尝试加载。
    bal_version.assign("");
    int r = localize_balancer();
    // 读取失败直接交回心跳处理方，不执行旧源码。
    if (r) return r;

    /* only spam the cluster log from 1 mds on version changes */
    if (mds->get_nodeid() == 0)
      mds->clog->info() << "mantle balancer version changed: " << bal_version;
  }

  /* prepare for balancing */
  // 脚本使用完整成员视图，选树时才应用各目录的目标限制。
  int cluster_size = mds->get_mds_map()->get_num_in_mds();
  // 从准备指标开始计入递归搜索预算，前面的对象读取不在其中。
  rebalance_time = clock::now();
  // 淘汰尚未启动的旧导出计划，避免新策略与旧队列同时选树。
  mds->mdcache->migrator->clear_export_queue();

  /* fill in the metrics for each mds by grabbing load struct */
  vector < map<string, double> > metrics (cluster_size);
  // 按 rank 编号填入连续槽位，Lua 侧也用零作为首个键。
  for (mds_rank_t i=mds_rank_t(0); i < mds_rank_t(cluster_size); i++) {
    mds_load_t& load = mds_load.at(i);

    // 暴露两种热度、请求速率、队列长度和 CPU 速率，不传缓存命中率。
    metrics[i] = {{"auth.meta_load", load.auth.meta_load()},
                  {"all.meta_load", load.all.meta_load()},
                  {"req_rate", load.req_rate},
                  {"queue_len", load.queue_len},
                  {"cpu_load_avg", load.cpu_load_avg}};
  }

  /* execute the balancer */
  // 每轮新建解释器，只复用已缓存的源码。
  Mantle mantle;
  // 脚本写入本轮局部目标表，失败返回后部分结果随局部状态销毁。
  int ret = mantle.balance(bal_code, mds->get_nodeid(), metrics, state.targets);
  dout(7) << " mantle decided that new targets=" << state.targets << dendl;

  /* mantle doesn't know about cluster size, so check target len here */
  // 先检查不同目标的数量，数量相同并不能证明键恰好覆盖全部成员。
  if ((int) state.targets.size() != cluster_size)
    return -EINVAL;
  // 即使条目数相符也要拒绝执行或解析失败的结果。
  else if (ret)
    return ret;

  // 沿用公共选树流程，返回零仅表示策略路径完成。
  try_rebalance(state);
  return 0;
}

// 按来源、整树热度和子目录三轮选择迁出对象，由 Migrator 控制实际启动。
void MDBalancer::try_rebalance(balance_state_t& state)
{
  if (g_conf()->mds_thrash_exports) {
    dout(5) << "mds_thrash is on; not performing standard rebalance operation!"
	    << dendl;
    return;
  }

  // make a sorted list of my imports
  // 同一批子树分别按热度和来源建索引，便于先归还再跨来源调配。
  multimap<double, CDir*> import_pop_map;
  multimap<mds_rank_t, pair<CDir*, double> > import_from_map;
  // the ranks each subtree below may be sent to
  // 保留每棵候选树自己的掩码，避免用并集放宽单棵树的迁出范围。
  std::map<CDir*, max_mds_bitset_t> subtree_masks;
  auto may_export_to = [&subtree_masks](CDir *dir, mds_rank_t target) {
    // 查到该树且编号在位图范围内，才可测试对应目标位。
    auto it = subtree_masks.find(dir);
    return it != subtree_masks.end() &&
	   target >= 0 && target < MAX_MDS &&
	   it->second.test(target);
  };

  // 只考虑完整权威子树，排除正在交接权威的候选。
  for (auto& dir : mds->mdcache->get_fullauth_subtrees()) {
    CInode *diri = dir->get_inode();
    // MDS 私有目录不参与负载迁出。
    if (diri->is_mdsdir())
      continue;
    // 目录自身有固定策略时交给专门的放置路径。
    if (diri->get_export_pin(false) != MDS_RANK_NONE)
      continue;
    // 冻结中的目录可能已在迁移，不能再按本轮负载挑选。
    if (dir->is_freezing() || dir->is_frozen())
      continue;  // export pbly already in progress

    max_mds_bitset_t rank_mask_bitset;
    // 复查继承策略和掩码，解析失败的目录不入候选表。
    int r = get_rank_mask_bitset(dir, rank_mask_bitset);
    if (r != 0) {
      continue;
    }

    // 本机已越界时留给周期纠偏，避免与正常均衡同时安排。
    if (!rank_mask_bitset.test(mds->get_nodeid())) {
      // handle_rank_mask() moves it
      continue;
    }
    // 后续三轮选树都沿用当前子树验证过的目的地集合。
    subtree_masks[dir] = rank_mask_bitset;

    // 以 inode 权威方为来源，只用当前权威边界内的热度估算迁出量。
    mds_rank_t from = diri->authority().first;
    double pop = dir->pop_auth_subtree.meta_load();
    const auto bal_idle_threshold = g_conf().get_val<double>("mds_bal_idle_threshold");
    // 启用空闲阈值后，非根的低热度外来子树可优先退还给掩码允许的来源。
    if (bal_idle_threshold > 0 &&
	pop < bal_idle_threshold &&
	diri != mds->mdcache->get_root() &&
	from != mds->get_nodeid() &&
	may_export_to(dir, from)) {
      dout(5) << " exporting idle (" << pop << ") import " << *dir
	      << " back to mds." << from << dendl;
      // 归还请求交给迁移队列后跳过建表，不再用它填充其他目标。
      mds->mdcache->migrator->export_dir_nicely(dir, from);
      continue;
    }

    dout(15) << "  map: i imported " << *dir << " from " << from << dendl;
    // 两个索引指向同一目录，优先归还时必须在两边同时移除。
    import_pop_map.insert(make_pair(pop, dir));
    import_from_map.insert(make_pair(from, make_pair(dir, pop)));
  }

  // do my exports!
  // 按目的地累计已选热度，只有通过第一轮门槛的目标才会创建记录。
  map<mds_rank_t, double> export_pop_map;

  // 第一轮优先把整棵子树归还给该目标，减少跨来源调配。
  for (auto &it : state.targets) {
    mds_rank_t target = it.first;
    double amount = it.second;

    // 计划量不足十个负载单位时不为这个目标寻找目录。
    if (amount < MIN_OFFLOAD) {
      continue;
    }
    // 再按目标数和成员变量 target_load 过滤小额计划，脚本路径也沿用此值。
    if (amount * 10 * state.targets.size() < target_load) {
      continue;
    }

    dout(5) << "want to send " << amount << " to mds." << target
      //<< " .. " << (*it).second << " * " << load_fac
	    << " -> " << amount
	    << dendl;//" .. fudge is " << fudge << dendl;

    // 首次访问会为通过筛选的目标建立零余额，供后两轮接续。
    double& have = export_pop_map[target];

    mds->mdcache->show_subtrees();

    // search imports from target
    // 仅扫描以该目标为 inode 权威方的导入子树。
    if (import_from_map.count(target)) {
      dout(7) << " aha, looking through imports from target mds." << target << dendl;
      for (auto p = import_from_map.equal_range(target);
	   p.first != p.second; ) {
	CDir *dir = p.first->second.first;
	double pop = p.first->second.second;
	dout(7) << "considering " << *dir << " from " << (*p.first).first << dendl;
	// 先保存可删除的位置并推进迭代器，避免删除后失去后继。
	auto plast = p.first++;

	// 基础目录不能整棵归还，仍可能从中选择下级目录。
	if (dir->inode->is_base())
	  continue;
	// 即使来源相符也要复核当前子树是否允许迁回。
	if (!may_export_to(dir, target)) {
	  continue;
	}
	ceph_assert(dir->inode->authority().first == target);  // cuz that's how i put it in the map, dummy

	// 整树热度不超过剩余计划量时才接受，过大的留给后续选择。
	if (pop <= amount-have) {
	  dout(7) << "reexporting " << *dir << " pop " << pop
		  << " back to mds." << target << dendl;
	  // 排队后按估计热度记账，未等待对端确认。
	  mds->mdcache->migrator->export_dir_nicely(dir, target);
	  have += pop;
	  // 先从来源索引摘除，再到同热度区间按目录身份精确删除。
	  import_from_map.erase(plast);
	  for (auto q = import_pop_map.equal_range(pop);
	       q.first != q.second; ) {
	    // 多棵树可能同分，只移除已经选中的那一棵。
	    if (q.first->second == dir) {
	      import_pop_map.erase(q.first);
	      break;
	    }
	    q.first++;
	  }
	} else {
	  dout(7) << "can't reexport " << *dir << ", too big " << pop << dendl;
	}
	// 剩余额度过小时停止继续扫描这个来源。
	if (amount-have < MIN_OFFLOAD)
	  break;
      }
    }
  }

  // any other imports
  // 第二轮允许从其他来源挑整树，沿用第一轮累计的负载。
  for (auto &it : state.targets) {
    mds_rank_t target = it.first;
    double amount = it.second;

    // 没有记录说明目标未通过初筛，不能在补选时重新加入。
    if (!export_pop_map.count(target))
      continue;
    double& have = export_pop_map[target];
    // 已经接近目标就保留剩余候选给其他节点。
    if (amount-have < MIN_OFFLOAD)
      continue;

    // 按热度从低到高遍历尚未归还的整树。
    for (auto p = import_pop_map.begin();
	 p != import_pop_map.end(); ) {
      CDir *dir = p->second;
      // 基础目录或掩码不允许的目标必须跳过，保留给后续扫描。
      if (dir->inode->is_base() || !may_export_to(dir, target)) {
	++p;
	continue;
      }

      double pop = p->first;
      // 跨来源迁移还要求整树热度严格超过五个负载单位，避免搬运过小的子树。
      if (pop <= amount-have && pop > MIN_REEXPORT) {
	dout(5) << "reexporting " << *dir << " pop " << pop
		<< " to mds." << target << dendl;
	// 先累计计划量再交给迁移器，从候选表摘除以免重复选取。
	have += pop;
	mds->mdcache->migrator->export_dir_nicely(dir, target);
	import_pop_map.erase(p++);
      } else {
	++p;
      }
      // 每选一棵就检查缺口，低于最小卸载量即可结束这一目标。
      if (amount-have < MIN_OFFLOAD)
	break;
    }
  }

  // 第三轮的所有目的地共享已选分片集合，防止重复选中同一分片。
  set<CDir*> already_exporting;

  // 仍有明显缺口时，改从剩余大树内部寻找合适的子目录。
  for (auto &it : state.targets) {
    mds_rank_t target = it.first;
    double amount = it.second;

    // 只给通过首轮筛选且尚有足够余额的目标递归选树。
    if (!export_pop_map.count(target))
      continue;
    double& have = export_pop_map[target];
    if (amount-have < MIN_OFFLOAD)
      continue;

    // okay, search for fragments of my workload
    // 先收集本目标的候选，搜索完再逐个发起迁移。
    std::vector<CDir*> exports;

    // 从最热的剩余子树开始，优先在负载集中的区域搜索。
    for (auto p = import_pop_map.rbegin();
	 p != import_pop_map.rend();
	 ++p) {
      CDir *dir = p->second;
      // 起始子树必须允许迁往该目标，递归过程中还会避开独立掩码。
      if (!may_export_to(dir, target)) {
	continue;
      }
      // 引用传入累计量，前两轮选中的负载也占用本轮预算。
      find_exports(dir, amount, &exports, have, already_exporting);
      // 缺口已小时无需继续扫描下一棵树。
      if (amount-have < MIN_OFFLOAD)
	break;
    }
    //fudge = amount - have;

    // 当前目标的搜索结束后才向迁移队列提交已选分片。
    for (const auto& dir : exports) {
      dout(5) << "   - exporting " << dir->pop_auth_subtree
	      << " " << dir->pop_auth_subtree.meta_load()
	      << " to mds." << target << " " << *dir << dendl;
      // 队列按容量推进，实际导出仍可能因权威或状态变化被拒绝。
      mds->mdcache->migrator->export_dir_nicely(dir, target);
    }
  }

  dout(7) << "done" << dendl;
  mds->mdcache->show_subtrees();
}

// 在同一权威域内递归寻找与剩余额度接近的子目录分片。
void MDBalancer::find_exports(CDir *dir,
                              double amount,
                              std::vector<CDir*>* exports,
                              double& have,
                              set<CDir*>& already_exporting)
{
  auto now = clock::now();
  // 所有递归层和所有目的地都从本轮准备时间计算耗时。
  auto duration = std::chrono::duration<double>(now-rebalance_time).count();
  // 每次进入搜索时检查是否已超过一百毫秒。
  if (duration > 0.1) {
    derr << " balancer runs too long"  << dendl_impl;
    // 将累计值置为目标量以终止补选，已选列表不变，不能据此认定已迁足。
    have = amount;
    return;
  }

  // 调用者必须从本机权威目录开始搜索。
  ceph_assert(dir->is_auth());

  // 先从原目标中扣掉此前各轮和其他递归分支已经选出的负载。
  double need = amount - have;
  const auto bal_min_start = g_conf().get_val<double>("mds_bal_min_start");
  // 缺口占原计划的比例过低时，不再为少量收益深入目录树。
  if (need < amount * bal_min_start)
    return;   // good enough!

  // 以本层剩余量为基准，计算可直接接受的上下界以及两档小块阈值。
  double needmax = need * g_conf().get_val<double>("mds_bal_need_max");
  double needmin = need * g_conf().get_val<double>("mds_bal_need_min");
  double midchunk = need * g_conf().get_val<double>("mds_bal_midchunk");
  double minchunk = need * g_conf().get_val<double>("mds_bal_minchunk");

  // 超大分片按是否复制分组，小分片按热度排序。
  std::vector<CDir*> bigger_rep, bigger_unrep;
  multimap<double, CDir*> smaller;

  double dir_pop = dir->pop_auth_subtree.meta_load();
  dout(7) << "in " << dir_pop << " " << *dir << " need " << need << " (" << needmin << " - " << needmax << ")" << dendl;

  double subdir_sum = 0;
  // 沿父目录维护的近期访问链检查子目录，冷目录可在遍历中摘除。
  for (elist<CInode*>::iterator it = dir->pop_lru_subdirs.begin_use_current();
       !it.end(); ) {
    CInode *in = *it;
    // 当前项可能离开链表，先让迭代器指向后继。
    ++it;

    // 链上成员应是当前分片的直接子目录，不能跨父目录沿用。
    ceph_assert(in->is_dir());
    ceph_assert(in->get_parent_dir() == dir);

    // 自带掩码的子目录即使尚未独立成树，也不能借用父树的目标范围。
    if (in->has_bal_rank_mask()) {
      // It has a ceph.dir.bal.mask of its own and becomes its own subtree
      // (see handle_export_pins()). Do not hand it out under the mask of
      // the subtree it is still part of.
      continue;
    }

    // 只取未成为独立子树根的分片，避免跨越权威边界。
    auto&& dfls = in->get_nested_dirfrags();

    size_t num_idle_frags = 0;
    // 同一子目录的不同分片分别评估，统计其中低于最小热度的数量。
    for (const auto& subdir : dfls) {
      // 跳过这轮已经分给某个目标的分片。
      if (already_exporting.count(subdir))
	continue;

      // we know all ancestor dirfrags up to subtree root are not freezing or frozen.
      // It's more efficient to use CDir::is_{freezing,frozen}_tree_root()
      // 祖先路径已经检查过，只需排除本片或以它为根的冻结操作。
      if (subdir->is_frozen_dir() || subdir->is_frozen_tree_root() ||
	  subdir->is_freezing_dir() || subdir->is_freezing_tree_root())
	continue;  // can't export this right now!

      // how popular?
      // 用分片自身权威域内的元数据热度估算整片迁出的收益。
      double pop = subdir->pop_auth_subtree.meta_load();
      subdir_sum += pop;
      dout(15) << "   subdir pop " << pop << " " << *subdir << dendl;

      // 低于最小块阈值只计为空闲，不加入本层候选。
      if (pop < minchunk) {
	num_idle_frags++;
	continue;
      }

      // lucky find?
      // 落在开区间内的单片可直接满足本层需求，立即选中并返回。
      if (pop > needmin && pop < needmax) {
	exports->push_back(subdir);
	// 同步更新跨目标去重集合与当前目标累计量。
	already_exporting.insert(subdir);
	have += pop;
	return;
      }

      // 超过缺口的分片不能直接取用，按复制状态留待向下搜索。
      if (pop > need) {
	if (subdir->is_rep())
	  bigger_rep.push_back(subdir);
	else
	  bigger_unrep.push_back(subdir);
      } else
	// 其余候选按热度保存，稍后从大到小组合。
	smaller.insert(pair<double,CDir*>(pop, subdir));
    }
    // 全部嵌套分片都被计为空闲时移出近期访问链，后续命中可重新加入。
    if (dfls.size() == num_idle_frags)
      in->item_pop_lru.remove_myself();
  }
  dout(15) << "   sum " << subdir_sum << " / " << dir_pop << dendl;

  // grab some sufficiently big small items
  multimap<double,CDir*>::reverse_iterator it;
  // 先从不超过缺口的候选中取较大者，保留迭代位置供后续补选。
  for (it = smaller.rbegin();
       it != smaller.rend();
       ++it) {

    // 余下候选都小于中间阈值，先尝试深入未复制目录。
    if ((*it).first < midchunk)
      break;  // try later

    dout(7) << "   taking smaller " << *(*it).second << dendl;

    // 选入结果时一并标记该分片并累计热度。
    exports->push_back((*it).second);
    already_exporting.insert((*it).second);
    have += (*it).first;
    // 比较的是跨层累计量与本层缺口推导的下限，严格超过才提前返回。
    if (have > needmin)
      return;
  }

  // apprently not enough; drill deeper into the hierarchy (if non-replicated)
  // 先在过大的未复制目录中找更小的可迁移单位。
  for (const auto& dir : bigger_unrep) {
    dout(15) << "   descending into " << *dir << dendl;
    // 递归仍传原目标量，由下一层结合共享累计量重算缺口。
    find_exports(dir, amount, exports, have, already_exporting);
    // 子层返回后重新检查本层下限，足够就不再搜索兄弟目录。
    if (have > needmin)
      return;
  }

  // ok fine, use smaller bits
  // 从上次中断的位置继续，利用不足中间阈值的小片补足计划。
  for (;
       it != smaller.rend();
       ++it) {
    dout(7) << "   taking (much) smaller " << it->first << " " << *(*it).second << dendl;

    // 小片同样登记到共享集合，避免被下一目标再次挑中。
    exports->push_back((*it).second);
    already_exporting.insert((*it).second);
    have += (*it).first;
    // 每次加入后按本层下限判断是否停止。
    if (have > needmin)
      return;
  }

  // ok fine, drill into replicated dirs
  // 前面仍不足时才深入已复制的大目录。
  for (const auto& dir : bigger_rep) {
    dout(7) << "   descending into replicated " << *dir << dendl;
    // 继续复用同一结果表和余额，达到本层下限后结束搜索。
    find_exports(dir, amount, exports, have, already_exporting);
    if (have > needmin)
      return;
  }
}

// 记录一次 inode 访问，并把同类热度传给容纳其父目录项的分片。
void MDBalancer::hit_inode(CInode *in, int type)
{
  // hit inode
  // 按操作类型命中独立计数器，读写热度不会在这里混合。
  in->pop.get(type).hit();

  // 根或尚未链接的 inode 没有父目录项，只保留自身计数。
  if (in->get_parent_dn())
    hit_dir(in->get_parent_dn()->get_dir(), type);
}

// 根据当前权威、目录类型、大小和热度决定是否安排分片调整。
void MDBalancer::maybe_fragment(CDir *dir, bool hot)
{
  // split/merge
  // 自动分片要求开关开启且延迟为正，副本、基础目录和 stray 目录不参与。
  if (bal_fragment_dirs && bal_fragment_interval > 0 &&
      dir->is_auth() &&
      !dir->inode->is_base() &&  // not root/mdsdir (for now at least)
      !dir->inode->is_stray()) { // not straydir

    // split
    // 普通大小判断计入快照条目，读写过热也能独立触发拆分。
    if (dir->should_split() || hot) {
      // 首次命中只安排延迟拆分，给突发请求留出处理窗口。
      if (split_pending.count(dir->dirfrag()) == 0) {
        queue_split(dir, false);
      } else {
        // 已在等待时才检查快速大小阈值，超限可追加优先回调。
        if (dir->should_split_fast()) {
          queue_split(dir, true);
        } else {
          dout(10) << ": fragment already enqueued to split: "
                   << *dir << dendl;
        }
      }
    }

    // merge?
    // 合并独立判断，要求分片足够小且没有同编号的合并回调。
    if (dir->should_merge() && merge_pending.count(dir->dirfrag()) == 0) {
      queue_merge(dir);
    }
  }
}

// 将一次加权访问分别用于分片决策、读复制和祖先热度统计。
void MDBalancer::hit_dir(CDir *dir, int type, double amount)
{
  // 跳过用于暂存已脱链对象的目录，避免其访问参与正常均衡。
  if (dir->inode->is_stray())
    return;
  // hit me
  // 记录本片直接热度，目录枚举可按本次返回的文件数加权。
  double v = dir->pop_me.get(type).hit(amount);

  // 只有 inode 读写使用对应的热度拆分阈值，枚举仍可触发大小检查。
  const bool hot = (v > bal_split_rd && type == META_POP_IRD) ||
                   (v > bal_split_wr && type == META_POP_IWR);

  dout(20) << type << " pop is " << v << ", frag " << dir->get_frag()
           << " size " << dir->get_frag_size() << " " << dir->pop_me << dendl;

  // 在调整复制策略之前，先用本次命中后的热度判断是否排队。
  maybe_fragment(dir, hot);

  // replicate?
  // inode 读取和目录枚举都可触发复制评估，写操作只参与负载统计。
  const bool readop = (type == META_POP_IRD || type == META_POP_READDIR);
  double rd_adj = 0.0;
  // 一个分片在每个采样窗口内只用第一次读访问评估复制策略。
  if (readop && dir->last_popularity_sample < last_sample) {
    // 将同类权威子树热度与十倍直接热度相加，突出当前分片的读压力。
    double dir_pop = dir->pop_auth_subtree.get(type).get();    // hmm??
    dir_pop += v * 10;
    // 先消耗本窗口的采样机会，即使后续权威检查失败也不重复评估。
    dir->last_popularity_sample = last_sample;

    dout(20) << type << " pop " << dir_pop << " spread in " << *dir << dendl;
    // 启用和撤销都要求权威明确且通过 can_rep，已有副本覆盖全部其他活跃节点时会跳过。
    if (dir->is_auth() && !dir->is_ambiguous_auth() && dir->can_rep()) {
      // 达到高阈值时，按读请求将由各成员分担来估计本机热度变化。
      if (dir_pop >= bal_replicate_threshold) {
	// replicate
	double rdp = dir->pop_me.get(META_POP_IRD).get();
	// 取均摊后与当前读热度的差，再减半以缓和估计变化。
	rd_adj = rdp / mds->get_mds_map()->get_num_in_mds() - rdp;
	rd_adj /= 2.0;  // temper somewhat

	dout(5) << "replicating dir " << *dir << " pop " << dir_pop << " .. rdp " << rdp << " adj " << rd_adj << dendl;

	// 先设置全量复制策略，再向尚无副本的其他活跃节点发送目录更新。
	dir->dir_rep = CDir::REP_ALL;
	mds->mdcache->send_dir_updates(dir, true);

	// fixme this should adjust the whole pop hierarchy
	// 先校正直接读计数和本片权威计数，后面的祖先循环也从本片开始。
	dir->pop_me.get(META_POP_IRD).adjust(rd_adj);
	dir->pop_auth_subtree.get(META_POP_IRD).adjust(rd_adj);
      }

      // 根目录不走撤销路径，其他已复制目录低于低阈值才撤销。
      if (dir->ino() != 1 &&
	  dir->is_rep() &&
	  dir_pop < bal_unreplicate_threshold) {
	// unreplicate
	dout(5) << "unreplicating dir " << *dir << " pop " << dir_pop << dendl;

	// 取消复制策略后按默认范围通知现有副本持有者。
	dir->dir_rep = CDir::REP_NONE;
	mds->mdcache->send_dir_updates(dir);
      }
    }
  }

  // adjust ancestors
  // 起始分片是否权威决定两类权威统计的初值，之后只有当前域统计会中途停止。
  bool hit_subtree = dir->is_auth();         // current auth subtree (if any)
  bool hit_subtree_nested = dir->is_auth();  // all nested auth subtrees

  // 从本片逐级上行，每一级都累计包含嵌套子树的总热度。
  while (true) {
    CDir *pdir = dir->inode->get_parent_dir();
    dir->pop_nested.get(type).hit(amount);
    // 复制带来的估算变化始终记在 inode 读计数上。
    if (rd_adj != 0.0)
      dir->pop_nested.get(META_POP_IRD).adjust(rd_adj);

    // 当前权威域的计数只传播到第一个子树根，包含根本身。
    if (hit_subtree) {
      dir->pop_auth_subtree.get(type).hit(amount);

      // 有复制修正时在域内逐级应用，起始片的这个计数此前也已调整。
      if (rd_adj != 0.0)
	dir->pop_auth_subtree.get(META_POP_IRD).adjust(rd_adj);

      // 到边界后停止向更高层计入当前域的负载。
      if (dir->is_subtree_root())
	hit_subtree = false;                // end of auth domain, stop hitting auth counters.
      // 域内的子目录移到父目录热度链首，供递归选树时优先访问。
      else if (pdir)
	pdir->pop_lru_subdirs.push_front(&dir->get_inode()->item_pop_lru);
    }

    // 起点为权威时，嵌套权威热度跨越子树边界一直累计到顶层。
    if (hit_subtree_nested) {
      dir->pop_auth_subtree_nested.get(type).hit(amount);
      if (rd_adj != 0.0)
	dir->pop_auth_subtree_nested.get(META_POP_IRD).adjust(rd_adj);
    }
    // 没有父目录即结束，根分片的累计值随后由心跳采样读取。
    if (!pdir) break;
    dir = pdir;
  }
}


/*
 * subtract off an exported chunk.
 *  this excludes *dir itself (encode_export_dir should have take care of that)
 *  we _just_ do the parents' nested counters.
 *
 * NOTE: call me _after_ forcing *dir into a subtree root,
 *       but _before_ doing the encode_export_dirs.
 */
// 迁移器已建立临时权威边界，在编码目录前从旧路径扣除迁出热度。
void MDBalancer::subtract_export(CDir *dir)
{
  // 取本次权威域的负载，不把边界外独立子树的热度一起带走。
  dirfrag_load_vec_t subload = dir->pop_auth_subtree;

  while (true) {
    // 从父分片开始，保留导出根自身的计数供后续编码。
    dir = dir->inode->get_parent_dir();
    if (!dir) break;

    // 每层同时扣减全部嵌套负载和权威嵌套负载。
    dir->pop_nested.sub(subload);
    dir->pop_auth_subtree_nested.sub(subload);
  }
}


// 导入端验证边界后、提交导入开始日志前，将收到的热度计入本机祖先。
void MDBalancer::add_import(CDir *dir)
{
  // 导入根已有解码得到的权威热度，只向上补记这份值。
  dirfrag_load_vec_t subload = dir->pop_auth_subtree;

  while (true) {
    // 先移动到父分片，避免导入根重复计入自身。
    dir = dir->inode->get_parent_dir();
    if (!dir) break;

    // 两类嵌套统计都要恢复，供根分片下一次汇总。
    dir->pop_nested.add(subload);
    dir->pop_auth_subtree_nested.add(subload);
  }
}

// 重命名改变父路径时，分别从旧路径移除热度并向新路径补入。
void MDBalancer::adjust_pop_for_rename(CDir *pdir, CDir *dir, bool inc)
{
  // 起点有本机权威时才移动权威嵌套统计。
  bool adjust_subtree_nest = dir->is_auth();
  // 独立子树根不把自身热度并入父目录所属的权威域。
  bool adjust_subtree = adjust_subtree_nest && !dir->is_subtree_root();
  CDir *cur = dir;
  // 从调用者给定的父目录开始，旧路径和新路径可以分别遍历。
  while (true) {
    // 新路径增加整个移动分片的嵌套负载。
    if (inc) {
      pdir->pop_nested.add(dir->pop_nested);
      // 在同一权威域内还要补入域内热度并重建父子热度链关系。
      if (adjust_subtree) {
	pdir->pop_auth_subtree.add(dir->pop_auth_subtree);
	pdir->pop_lru_subdirs.push_front(&cur->get_inode()->item_pop_lru);
      }

      // 嵌套权威热度跨越边界继续累加。
      if (adjust_subtree_nest)
	pdir->pop_auth_subtree_nested.add(dir->pop_auth_subtree_nested);
    } else {
      // 旧路径按相同范围扣除，避免根汇总同时计入新旧两条路径。
      pdir->pop_nested.sub(dir->pop_nested);
      // 只在到达旧权威域的边界之前扣除域内热度。
      if (adjust_subtree)
	pdir->pop_auth_subtree.sub(dir->pop_auth_subtree);

      // 若移动的是本机权威分片，还要扣除旧路径的嵌套权威统计。
      if (adjust_subtree_nest)
	pdir->pop_auth_subtree_nested.sub(dir->pop_auth_subtree_nested);
    }

    // 本层子树根已调整完，再往上只移动嵌套统计。
    if (pdir->is_subtree_root())
      adjust_subtree = false;
    // 保存当前层作为下一层的直接子目录，直到没有父分片。
    cur = pdir;
    pdir = pdir->inode->get_parent_dir();
    if (!pdir) break;
  }
}

// 缓存通知节点失效时，仅重置与心跳发起方相关的过载历史。
void MDBalancer::handle_mds_failure(mds_rank_t who)
{
  // 零号接替者的轮次可能重新起算，旧轮次不能再用来估算连续过载时间。
  if (0 == who) {
    mds_last_epoch_under_map.clear();
  }
}

int MDBalancer::dump_loads(Formatter *f, int64_t depth) const
{
  std::deque<pair<CDir*, int>> dfs;
  std::deque<CDir*> dfs_root;
  if (mds->mdcache->get_root()) {
    mds->mdcache->get_root()->get_dirfrags(dfs_root);
    while (!dfs_root.empty()) {
        CDir *dir = dfs_root.front();
        dfs_root.pop_front();
        dfs.push_back(make_pair(dir, 0));
    }
  } else {
    dout(10) << "no root" << dendl;
  }

  f->open_object_section("loads");

  f->open_array_section("dirfrags");
  while (!dfs.empty()) {
    auto [dir, cur_depth] = dfs.front();
    dfs.pop_front();

    f->open_object_section("dir");
    dir->dump_load(f);
    f->close_section();

    //limit output dirfrags depth
    if (depth >= 0 && (cur_depth + 1) > depth) {
        continue;
    }

    for (auto it = dir->begin(); it != dir->end(); ++it) {
      CInode *in = it->second->get_linkage()->get_inode();
      if (!in || !in->is_dir())
	continue;

      auto&& ls = in->get_dirfrags();
      for (const auto& subdir : ls) {

	if (subdir->pop_nested.meta_load() < .001)
	  continue;
	dfs.push_back(make_pair(subdir, cur_depth+1));
      }
    }
  }
  f->close_section();  // dirfrags array

  f->open_object_section("mds_load");
  {

    auto dump_mds_load = [f](const mds_load_t& load, int64_t bal_mode) {
      f->dump_float("request_rate", load.req_rate);
      f->dump_float("cache_hit_rate", load.cache_hit_rate);
      f->dump_float("queue_length", load.queue_len);
      f->dump_float("cpu_load", load.cpu_load_avg);
      f->dump_float("mds_load", load.mds_load(bal_mode));

      f->open_object_section("auth_dirfrags");
      load.auth.dump(f);
      f->close_section();
      f->open_object_section("all_dirfrags");
      load.all.dump(f);
      f->close_section();
    };

    for (const auto& [rank, load] : mds_load) {
      CachedStackStringStream css;
      *css << "mds." << rank;
      f->open_object_section(css->strv());
      dump_mds_load(load, bal_mode);
      f->close_section();
    }
  }
  f->close_section(); // mds_load

  f->open_object_section("mds_meta_load");
  for (auto& [rank, mload] : mds_meta_load) {
    CachedStackStringStream css;
    *css << "mds." << rank;
    f->dump_float(css->strv(), mload);
  }
  f->close_section(); // mds_meta_load

  f->open_object_section("mds_import_map");
  for (auto& [rank, imports] : mds_import_map) {
    {
      CachedStackStringStream css;
      *css << "mds." << rank;
      f->open_array_section(css->strv());
    }
    for (auto& [rank_from, mload] : imports) {
      f->open_object_section("from");
      CachedStackStringStream css;
      *css << "mds." << rank_from;
      f->dump_float(css->strv(), mload);
      f->close_section();
    }
    f->close_section(); // mds.? array
  }
  f->close_section(); // mds_import_map

  f->close_section(); // loads
  return 0;
}
