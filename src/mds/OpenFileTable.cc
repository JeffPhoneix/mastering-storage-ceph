// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "OpenFileTable.h"
#include "acconfig.h"
#include "mds/Anchor.h"
#include "mds/CInode.h"
#include "mds/CDir.h"
#include "mds/inode_backtrace.h" // for inode_backpointer_t
#include "mds/MDSContext.h" // for MDSIOContextBase
#include "mds/MDSRank.h"
#include "mds/MDCache.h"
#include "osdc/Objecter.h"

#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"

enum {
  l_oft_first = 1000000,
  l_oft_omap_total_objs,
  l_oft_omap_total_kv_pairs,
  l_oft_omap_total_updates,
  l_oft_omap_total_removes,
  l_oft_last
};

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix _prefix(_dout, mds)

using namespace std;

static std::ostream& _prefix(std::ostream *_dout, MDSRank *mds) {
  return *_dout << "mds." << mds->get_nodeid() << ".openfiles ";
}

OpenFileTable::OpenFileTable(MDSRank *m) : mds(m) {
  PerfCountersBuilder b(mds->cct, "oft", l_oft_first, l_oft_last);

  b.add_u64(l_oft_omap_total_objs, "omap_total_objs");
  b.add_u64(l_oft_omap_total_kv_pairs, "omap_total_kv_pairs");
  b.add_u64(l_oft_omap_total_updates, "omap_total_updates");
  b.add_u64(l_oft_omap_total_removes, "omap_total_removes");
  logger.reset(b.create_perf_counters());
  mds->cct->get_perfcounters_collection()->add(logger.get());
  logger->set(l_oft_omap_total_objs, 0);
  logger->set(l_oft_omap_total_kv_pairs, 0);
  logger->set(l_oft_omap_total_updates, 0);
  logger->set(l_oft_omap_total_removes, 0);
}

OpenFileTable::~OpenFileTable() {
  if (logger) {
    mds->cct->get_perfcounters_collection()->remove(logger.get());
  }
}

// 为目标和缺失的祖先建立锚点，遇到已有祖先只增加一次引用。
void OpenFileTable::get_ref(CInode *in, frag_t fg)
{
  // 每轮处理一个 inode，沿主目录项上溯到无父节点或共享路径。
  do {
    auto p = anchor_map.find(in->ino());
    // 非目录不会作为祖先或分片容器，调用方应把跟踪需求合并成一次登记。
    if (!in->is_dir()) {
      ceph_assert(fg == -1U);
      ceph_assert(p == anchor_map.end());
    }

    // 找到现存目录时，它向上层持有的路径引用已经足够。
    if (p != anchor_map.end()) {
      // 核对缓存标记与表中正引用一致，再增加当前来源。
      ceph_assert(in->state_test(CInode::STATE_TRACKEDBYOFT));
      ceph_assert(p->second.nref > 0);
      p->second.nref++;

      // 只有显式登记目录分片时才改变持久化的分片集合。
      if (fg != -1U) {
	auto ret = p->second.frags.insert(fg);
	// 同一分片不能重复加入，标脏时保留可能已有的新增标记。
	ceph_assert(ret.second);
	dirty_items.emplace(in->ino(), (int)DIRTY_UNDEF);
      }
      // 共享目录仍只向其父节点贡献一个引用。
      break;
    }

    // 读取主链接，无父目录时用零号和空名表示路径终点。
    CDentry *dn = in->get_parent_dn();
    CInode *pin = dn ? dn->get_dir()->get_inode() : nullptr;

    // 以当前 inode 为键保存父号、名称和类型，初始引用来自本次登记。
    auto ret = anchor_map.emplace(std::piecewise_construct, std::forward_as_tuple(in->ino()),
				  std::forward_as_tuple(in->ino(), (pin ? pin->ino() : inodeno_t(0)),
				  (dn ? dn->get_name() : string()), in->d_type(), 1));
    ceph_assert(ret.second == true);
    // 同步缓存标记，后续主链接变化据此通知本表。
    in->state_set(CInode::STATE_TRACKEDBYOFT);

    // 首轮若来自目录分片，还须保存具体分片号。
    if (fg != -1U)
      ret.first->second.frags.insert(fg);

    // 尝试登记新增，若已有脏记录则可能是同一轮中先删后加。
    auto ret1 = dirty_items.emplace(in->ino(), (int)DIRTY_NEW);
    if (!ret1.second) {
      // 复用待删除的旧对象位置，让提交把这次变化作为更新。
      int omap_idx = ret1.first->second;
      ceph_assert(omap_idx >= 0);
      ret.first->second.omap_idx = omap_idx;
    }

    // 新锚点须持有父目录引用，原分片号不能带到上层。
    in = pin;
    fg = -1U;
  } while (in);
}

// 撤销一个跟踪来源，仅在锚点消失时继续释放父路径。
void OpenFileTable::put_ref(CInode *in, frag_t fg)
{
  // 每轮核对缓存跟踪标记、锚点存在性和引用余额。
  do {
    ceph_assert(in->state_test(CInode::STATE_TRACKEDBYOFT));
    auto p = anchor_map.find(in->ino());
    ceph_assert(p != anchor_map.end());
    ceph_assert(p->second.nref > 0);

    // 文件只有自身这一份引用，不能按目录分片释放。
    if (!in->is_dir()) {
      ceph_assert(fg == -1U);
      ceph_assert(p->second.nref == 1);
    }

    // 仍有其他来源依赖当前目录，保留锚点和它的祖先链。
    if (p->second.nref > 1) {
      p->second.nref--;
      // 若撤销的是分片，删除已登记的分片并标记内容变化。
      if (fg != -1U) {
	auto ret = p->second.frags.erase(fg);
	ceph_assert(ret);
	dirty_items.emplace(in->ino(), (int)DIRTY_UNDEF);
      }
      // 共享路径的父级引用不变，到这里停止回收。
      break;
    }

    // 最后一个引用消失前取得父节点，删除后仍要沿它向上释放。
    CDentry *dn = in->get_parent_dn();
    CInode *pin = dn ? dn->get_dir()->get_inode() : nullptr;
    // 有主链接时，父号和名称都必须与锚点一致。
    if (dn) {
      ceph_assert(p->second.dirino == pin->ino());
      ceph_assert(p->second.d_name == dn->get_name());
    } else {
      // 无主链接的锚点不能残留旧路径。
      ceph_assert(p->second.dirino == inodeno_t(0));
      ceph_assert(p->second.d_name == "");
    }

    // 最后一个来源若是分片，集合中应只剩本次撤销的分片。
    if (fg != -1U) {
      ceph_assert(p->second.frags.size() == 1);
      ceph_assert(*p->second.frags.begin() == fg);
    }

    // 先保留磁盘位置，再撤销活跃锚点和缓存上的跟踪标记。
    int omap_idx = p->second.omap_idx;
    anchor_map.erase(p);
    in->state_clear(CInode::STATE_TRACKEDBYOFT);

    // 以原对象下标登记待删键，已有脏记录时合并本轮变更。
    auto ret = dirty_items.emplace(in->ino(), omap_idx);
    if (!ret.second) {
      // 尚未提交的新建与删除互相抵消，磁盘上没有对应的新键要删。
      if (ret.first->second == DIRTY_NEW) {
	ceph_assert(omap_idx < 0);
	dirty_items.erase(ret.first);
      } else {
	// 已有位置的更新改为删除，锚点移除后仍能找到目标对象。
	ceph_assert(omap_idx >= 0);
	ret.first->second = omap_idx;
      }
    }

    // 释放刚删除的锚点持有的父引用，不再携带子目录分片。
    in = pin;
    fg = -1U;
  } while (in);
}

// 文件首次需要跟踪能力或客户端写权限时登记一次。
void OpenFileTable::add_inode(CInode *in)
{
  dout(10) << __func__ << " " << *in << dendl;
  // 默认值表示没有指定分片，只跟踪 inode 及其路径。
  get_ref(in);
}

// 最后一项文件跟踪需求消失后撤销对应引用。
void OpenFileTable::remove_inode(CInode *in)
{
  dout(10) << __func__ << " " << *in << dendl;
  // 由引用计数决定哪些共享祖先仍需保留。
  put_ref(in);
}

// 分片内首次出现带能力的 inode 时登记其所在目录。
void OpenFileTable::add_dirfrag(CDir *dir)
{
  dout(10) << __func__ << " " << *dir << dendl;
  // 分片标记避免同一个分片重复贡献目录引用。
  ceph_assert(!dir->state_test(CDir::STATE_TRACKEDBYOFT));
  dir->state_set(CDir::STATE_TRACKEDBYOFT);
  // 同时记录所属目录和具体分片，以便恢复时定位。
  get_ref(dir->get_inode(), dir->get_frag());
}

// 分片内最后一个带能力的 inode 离开时撤销登记。
void OpenFileTable::remove_dirfrag(CDir *dir)
{
  dout(10) << __func__ << " " << *dir << dendl;
  // 先核实并清除分片自身的标记，目录可能仍由其他分片引用。
  ceph_assert(dir->state_test(CDir::STATE_TRACKEDBYOFT));
  dir->state_clear(CDir::STATE_TRACKEDBYOFT);
  // 用登记时相同的目录和分片号配对释放。
  put_ref(dir->get_inode(), dir->get_frag());
}

// 已跟踪的 inode 建立主链接后，把锚点接到新父路径。
void OpenFileTable::notify_link(CInode *in)
{
  dout(10) << __func__ << " " << *in << dendl;
  // 只接受已有引用且旧链接已经清空的锚点。
  auto p = anchor_map.find(in->ino());
  ceph_assert(p != anchor_map.end());
  ceph_assert(p->second.nref > 0);
  ceph_assert(p->second.dirino == inodeno_t(0));
  ceph_assert(p->second.d_name == "");

  // 此时新目录项必须已经挂到 inode 上。
  CDentry *dn = in->get_parent_dn();
  CInode *pin = dn->get_dir()->get_inode();

  // 保存新的父号和名字，标脏时不覆盖更早的新增记录。
  p->second.dirino = pin->ino();
  p->second.d_name = dn->get_name();
  dirty_items.emplace(in->ino(), (int)DIRTY_UNDEF);

  // 连接新路径时为父目录补上一份来自子锚点的引用。
  get_ref(pin);
}

// 在旧主目录项仍可访问时断开锚点与父路径的关系。
void OpenFileTable::notify_unlink(CInode *in)
{
  dout(10) << __func__ << " " << *in << dendl;
  // 解除链接不会直接取消 inode 本身的跟踪需求。
  auto p = anchor_map.find(in->ino());
  ceph_assert(p != anchor_map.end());
  ceph_assert(p->second.nref > 0);

  // 用旧目录项验证待释放路径，避免扣错父目录引用。
  CDentry *dn = in->get_parent_dn();
  CInode *pin = dn->get_dir()->get_inode();
  ceph_assert(p->second.dirino == pin->ino());
  ceph_assert(p->second.d_name == dn->get_name());

  // 清空两项链接信息，后续重新链接可以复用同一锚点。
  p->second.dirino = inodeno_t(0);
  p->second.d_name = "";
  dirty_items.emplace(in->ino(), (int)DIRTY_UNDEF);

  // 只释放旧路径贡献的引用，共用祖先由计数保留。
  put_ref(pin);
}

// 将对象下标编码为十六进制后缀，使不同 rank 的打开文件表彼此独立。
object_t OpenFileTable::get_object_name(unsigned idx) const
{
  char s[30];
  snprintf(s, sizeof(s), "mds%d_openfiles.%x", int(mds->get_nodeid()), idx);
  return object_t(s);
}

// 放弃不完整的对象布局和读回结果，活跃锚点及其脏记录仍保留。
void OpenFileTable::_reset_states() {
  // 重置对象数量和逐对象统计，下次提交重新建立布局。
  omap_num_objs = 0;
  omap_num_items.resize(0);
  // 清除恢复阶段和读回的临时键、锚点，避免使用部分结果。
  journal_state = JOURNAL_NONE;
  loaded_journals.clear();
  loaded_anchor_map.clear();
}

// 为恢复端写入可识别的表头和本轮变更所处的阶段。
void OpenFileTable::_encode_header(bufferlist &bl, int j_state)
{
  // 格式标识用于区分有效表头和损坏内容。
  std::string_view magic = CEPH_FS_ONDISK_MAGIC;
  encode(magic, bl);
  ENCODE_START(1, 1, bl);
  // 表版本用于匹配日志，数量决定读取范围，阶段按一个字节保存。
  encode(omap_version, bl);
  encode(omap_num_objs, bl);
  encode((__u8)j_state, bl);
  ENCODE_FINISH(bl);
}

// 汇合正式写入后回到所属 MDS，在锁内更新提交进度。
class C_IO_OFT_Save : public MDSIOContextBase {
protected:
  // 借用提交中的表，直到整批操作完成。
  OpenFileTable *oft;
  // 固定本次覆盖的日志段序号。
  uint64_t log_seq;
  // 可选的发起方通知，与按序号排队的等待者分开。
  MDSContext *fin;
  // 基类据此获取 mds_lock，与请求新增脏项的路径串行。
  MDSRank *get_mds() override { return oft->mds; }
public:
  // 保存原始提交参数，单步写与分阶段写共用此回调。
  C_IO_OFT_Save(OpenFileTable *t, uint64_t s, MDSContext *c) :
    oft(t), log_seq(s), fin(c) {}
  // 将聚合结果传给最终提交入口。
  void finish(int r) {
    oft->_commit_finish(r, log_seq, fin);
  }
  void print(ostream& out) const override {
    out << "openfiles_save";
  }
};

// 正式对象操作全部返回后，按本轮覆盖范围解除日志段等待。
void OpenFileTable::_commit_finish(int r, uint64_t log_seq, MDSContext *fin)
{
  dout(10) << __func__ << " log_seq " << log_seq << " committed_log_seq " << committed_log_seq
           << " committing_log_seq " << committing_log_seq << dendl;
  // 写失败交由 rank 处理，不推进段序号或发出成功通知。
  if (r < 0) {
    mds->handle_write_error(r);
    return;
  }

  // 只允许当前唯一在途的批次完成，已确认的进度不能倒退。
  ceph_assert(log_seq == committing_log_seq);
  ceph_assert(log_seq >= committed_log_seq);
  // 先发布写回进度并释放提交名额，再调用可能重新检查表的等待者。
  committed_log_seq = log_seq;
  num_pending_commit--;

  {
    // 上界指向首个更大的目标，因此等于本次序号的等待者也会收到通知。
    auto last = waiting_for_commit.upper_bound(log_seq);
    // 逐组完成已覆盖的段等待，保留更晚的序号。
    for (auto it = waiting_for_commit.begin(); it != last; it++) {
      finish_contexts(g_ceph_context, it->second);
    }
    // 清除已通知的范围，下一次提交不会重复完成它们。
    waiting_for_commit.erase(waiting_for_commit.begin(), last);
  }

  // 按段等待的回调处理完后，再通知本次提交的发起方。
  if (fin)
    fin->complete(r);
}

// 临时日志写入期间由回调持有尚未发送的正式操作。
class C_IO_OFT_Journal : public MDSIOContextBase {
protected:
  // 借用原表，日志写完后仍需通过它提交第二阶段。
  OpenFileTable *oft;
  // 两阶段共用同一目标段序号。
  uint64_t log_seq;
  // 最终通知要转交给正式写回调。
  MDSContext *fin;
  // 按对象下标保存有序操作序列，避免局部变量离开作用域后丢失。
  std::map<unsigned, std::vector<ObjectOperation> > ops_map;
  // 由基类取得所属 rank 的锁再进入第二阶段。
  MDSRank *get_mds() override { return oft->mds; }
public:
  // 绑定本轮提交参数并接管调用方生成的操作。
  C_IO_OFT_Journal(OpenFileTable *t, uint64_t s, MDSContext *c,
		   std::map<unsigned, std::vector<ObjectOperation> >& ops) :
    oft(t), log_seq(s), fin(c) {
    // 交换容器后原提交栈不再持有待发操作。
    ops_map.swap(ops);
  }
  // 第一阶段汇总结果决定能否下发正式更新。
  void finish(int r) {
    oft->_journal_finish(r, log_seq, fin, ops_map);
  }
  void print(ostream& out) const override {
    out << "openfiles_journal";
  }
};

// 只有本轮临时日志全部写成功才提交正式键及其清理操作。
void OpenFileTable::_journal_finish(int r, uint64_t log_seq, MDSContext *c,
				    std::map<unsigned, std::vector<ObjectOperation> >& ops_map)
{
  dout(10) << __func__ << " log_seq " << log_seq << dendl;
  // 任一临时写失败都不能进入正式更新阶段，交由 MDS 处理。
  if (r < 0) {
    mds->handle_write_error(r);
    return;
  }

  // 重新汇总第二阶段，最终经 Finisher 在 MDS 锁内完成提交。
  C_GatherBuilder gather(g_ceph_context,
			 new C_OnFinisher(new C_IO_OFT_Save(this, log_seq, c),
			 mds->finisher));
  SnapContext snapc;
  // 正式键与临时键位于同一元数据池对象。
  object_locator_t oloc(mds->get_metadata_pool());
  // 对每个对象按构造顺序发送分批操作。
  for (auto& [idx, vops] : ops_map) {
    object_t oid = get_object_name(idx);
    for (auto& op : vops) {
      // 每个请求占一个子回调，最后一个返回后才能确认段进度。
      mds->objecter->mutate(oid, oloc, op, snapc, ceph::real_clock::now(),
			    0, gather.new_sub());
    }
  }
  // 所有子操作都已登记，现在允许聚合回调执行。
  gather.activate();

  // 清除的是内存中的阶段标记，正式写回仍由在途计数跟踪。
  journal_state = JOURNAL_NONE;
  return;
}

// 把活跃锚点与上次保存状态的差异按对象打包，必要时先写表内日志。
void OpenFileTable::commit(MDSContext *c, uint64_t log_seq, int op_prio)
{
  dout(10) << __func__ << " log_seq " << log_seq << " committing_log_seq:"
          << committing_log_seq << dendl;

  // 禁止两轮提交交叠，否则上一轮的日志键可能被复用。
  ceph_assert(num_pending_commit == 0);
  num_pending_commit++;
  // 目标段序号允许相等，同一段内仍可能有新的脏项。
  ceph_assert(log_seq >= committing_log_seq);
  committing_log_seq = log_seq;

  // 每次提交都取得独立表版本，即使目标段序号未变。
  omap_version++;

  // 首批发出的对象操作共用此汇总器，稍后按写入路径设置回调。
  C_GatherBuilder gather(g_ceph_context);

  SnapContext snapc;
  object_locator_t oloc(mds->get_metadata_pool());

  // 沿用目录提交的字节阈值，按加入下一项前的累计量决定拆批。
  const unsigned max_write_size = mds->mdcache->max_dir_commit_size;

  // 为每个对象分开累计当前批次和已写入临时日志的变更。
  struct omap_update_ctl {
    // 当前批次估算的编码字节数，拆批后从零重新累计。
    unsigned write_size = 0;
    // 当前对象下一条临时键的序号，也记录已生成的日志条数。
    unsigned journal_idx = 0;
    // 新启用的对象在首次写入前需要清掉可能残留的旧键。
    bool clear = false;
    // 更新按键保存编码后的锚点，第二份容器供正式写入重新分批。
    std::map<string, bufferlist> to_update, journaled_update;
    // 删除只保存键名，同样保留已记日志的集合。
    std::set<string> to_remove, journaled_remove;
  };
  // 下标与对象编号一致，扩容时同步增加控制记录。
  std::vector<omap_update_ctl> omap_updates(omap_num_objs);

  using ceph::encode;
  // 将一个对象的当前批次封装成可恢复的临时键并立即异步发送。
  auto journal_func = [&](unsigned idx) {
    auto& ctl = omap_updates.at(idx);

    ObjectOperation op;
    // 临时写继承调用方给出的对象操作优先级。
    op.priority = op_prio;

    // 重用对象下标时只清理一次，不能误删前面批次已写的临时键。
    if (ctl.clear) {
      ctl.clear = false;
      op.omap_clear();
      // 仅清空子操作允许失败，后续写头和写键仍需执行。
      op.set_last_op_flags(CEPH_OSD_OP_FLAG_FAILOK);
    }

    // 每个对象的第一条临时键同时标记日志开始。
    if (ctl.journal_idx == 0) {
      // 首个对象切换全表阶段，后续对象必须仍处于同一阶段。
      if (journal_state == JOURNAL_NONE)
	journal_state = JOURNAL_START;
      else
	ceph_assert(journal_state == JOURNAL_START);

      bufferlist header;
      // 把当前版本和布局随开始标记一起写进对象头。
      _encode_header(header, journal_state);
      op.omap_set_header(header);
    }

    bufferlist bl;
    // 每条日志自带表版本，恢复时可跳过其他批次遗留的键。
    encode(omap_version, bl);
    // 保存更新值和删除键，正式操作中断时可据此重做。
    encode(ctl.to_update, bl);
    encode(ctl.to_remove, bl);

    char key[32];
    // 对象内按十六进制序号命名临时键，与普通 inode 键区分。
    snprintf(key, sizeof(key), "_journal.%x", ctl.journal_idx++);
    std::map<string, bufferlist> tmp_map;
    // 转移编码缓冲区，将整批变更作为一个 OMAP 值写入。
    tmp_map[key].swap(bl);
    op.omap_set(tmp_map);

    // 根据对象下标定位目标，并让汇总器等待这次临时写入。
    object_t oid = get_object_name(idx);
    // 发出请求后还需把这批更新和删除并入正式写入所用的集合。
    mds->objecter->mutate(oid, oloc, op, snapc, ceph::real_clock::now(), 0,
			  gather.new_sub());

#ifdef HAVE_STDLIB_MAP_SPLICING
    ctl.journaled_update.merge(ctl.to_update);
    ctl.journaled_remove.merge(ctl.to_remove);
#else
    ctl.journaled_update.insert(make_move_iterator(begin(ctl.to_update)),
				make_move_iterator(end(ctl.to_update)));
    ctl.journaled_remove.insert(make_move_iterator(begin(ctl.to_remove)),
				make_move_iterator(end(ctl.to_remove)));
#endif
    // 两种容器合并实现都已保留本批内容，现在清空暂存区。
    ctl.to_update.clear();
    ctl.to_remove.clear();
  };

  // 正式操作先按对象排序保存，选定提交路径后再发送。
  std::map<unsigned, std::vector<ObjectOperation> > ops_map;

  // 为指定对象追加一笔正式操作，只有指定批次同时改头。
  auto create_op_func = [&](unsigned idx, bool update_header) {
    auto& ctl = omap_updates.at(idx);

    // 同一对象可以拆成多笔操作，依次追加以保留头和清理的顺序。
    auto& op_vec = ops_map[idx];
    op_vec.resize(op_vec.size() + 1);
    ObjectOperation& op = op_vec.back();
    // 正式写与临时写采用相同的请求优先级。
    op.priority = op_prio;

    // 尚未经过临时写的新对象在此清空一次，允许清空子操作失败。
    if (ctl.clear) {
      ctl.clear = false;
      op.omap_clear();
      op.set_last_op_flags(CEPH_OSD_OP_FLAG_FAILOK);
    }

    // 首批或仅改布局时把选定的阶段和对象数写入头。
    if (update_header) {
      bufferlist header;
      _encode_header(header, journal_state);
      op.omap_set_header(header);
    }

    // 有新增或变更时把当前批次交给操作，随后复用容器。
    if (!ctl.to_update.empty()) {
      op.omap_set(ctl.to_update);
      ctl.to_update.clear();
    }
    // 删除集合可能同时包含过期锚点和临时日志键。
    if (!ctl.to_remove.empty()) {
      op.omap_rm_keys(ctl.to_remove);
      ctl.to_remove.clear();
    }
  };

  // 无需等待临时日志时直接发送正式操作。
  auto submit_ops_func = [&]() {
    // 将当前汇总器接到最终回调，成功后即可推进日志段进度。
    gather.set_finisher(new C_OnFinisher(new C_IO_OFT_Save(this, log_seq, c),
					 mds->finisher));
    // 每个对象的所有批次都必须纳入同一次完成判断。
    for (auto& [idx, vops] : ops_map) {
      object_t oid = get_object_name(idx);
      for (auto& op : vops) {
	// 把每笔变更交给 Objecter，并为它登记独立的完成通知。
	mds->objecter->mutate(oid, oloc, op, snapc, ceph::real_clock::now(),
			      0, gather.new_sub());
      }
    }
    // 在所有请求加入后激活，防止部分完成就提前通知。
    gather.activate();
  };

  // 仍有读回锚点时，本轮还要核对旧表并删除不再活跃的键。
  bool first_commit = !loaded_anchor_map.empty();

  // 从最早可能有空位的对象开始寻找新键的位置。
  unsigned first_free_idx = 0;
  // 保留调整前的对象数，用来判断是否须更新零号对象头。
  unsigned old_num_objs = omap_num_objs;
  // 空表也要建立零号对象，作为以后加载时的入口。
  if (omap_num_objs == 0) {
    omap_num_objs = 1;
    // 同步初始化计数和批次控制，首次使用前清除旧内容。
    omap_num_items.resize(omap_num_objs);
    omap_updates.resize(omap_num_objs);
    omap_updates.back().clear = true;
  }

  // 每个脏号码只按最终活跃状态生成一次更新或删除。
  for (auto& [ino, state] : dirty_items) {
    auto p = anchor_map.find(ino);

    // 恢复后先与同号旧锚点比对，避免重复计数和无效写入。
    if (first_commit) {
      auto q = loaded_anchor_map.find(ino);
      // 匹配到旧记录时应有对应的活跃锚点。
      if (q != loaded_anchor_map.end()) {
	ceph_assert(p != anchor_map.end());
	// 复用旧对象下标，比较的是链接、类型、号码和分片信息。
	p->second.omap_idx = q->second.omap_idx;
	bool same = (p->second == q->second);
	// 从旧表摘除已匹配项，余下的才是待清理记录。
	loaded_anchor_map.erase(q);
	// 内容相同无需重写，原对象的键数也保持不变。
	if (same)
	  continue;
      }
    }

    char key[32];
    // 普通键采用不带前缀的十六进制 inode 号，长度用于估算请求大小。
    int len = snprintf(key, sizeof(key), "%llx", (unsigned long long)ino.val);

    int omap_idx;
    // 活跃锚点按其位置更新，已消失的锚点按脏记录定位删除。
    if (p != anchor_map.end()) {
      omap_idx = p->second.omap_idx;
      // 只有尚无对象位置的新增项需要寻找空位。
      if (omap_idx < 0) {
	ceph_assert(state == DIRTY_NEW);
	// find omap object to store the key
	// 从搜索起点逐个检查键数，取第一个未满对象。
	for (unsigned i = first_free_idx; i < omap_num_objs; i++) {
	  if (omap_num_items[i] < MAX_ITEMS_PER_OBJ) {
	    omap_idx = i;
	    break;
	  }
	}
	// 所有候选对象都满了才扩展布局。
	if (omap_idx < 0) {
	  ++omap_num_objs;
	  // 扩容不能超过表的硬上限，计数和批次数组必须一同扩展。
	  ceph_assert(omap_num_objs <= MAX_OBJECTS);
	  omap_num_items.resize(omap_num_objs);
	  omap_updates.resize(omap_num_objs);
	  // 新下标可能对应先前缩表遗留的对象，首次写前须清空。
	  omap_updates.back().clear = true;
	  omap_idx = omap_num_objs - 1;
	}
	// 下一个新增项可继续从该对象找空位。
	first_free_idx = omap_idx;

	// 记住位置供后续修改和删除使用，只有新分配才增加键数。
	p->second.omap_idx = omap_idx;
	++omap_num_items[omap_idx];
      }
    } else {
      // 锚点已移除时，脏记录中的非负数就是原对象下标。
      omap_idx = state;
      unsigned& count = omap_num_items.at(omap_idx);
      // 在布局计算中先扣除待删键，不能从空对象继续扣减。
      ceph_assert(count > 0);
      --count;
      // 较早对象重新出现空位时回退搜索起点。
      if ((unsigned)omap_idx < first_free_idx && count < MAX_ITEMS_PER_OBJ)
	first_free_idx = omap_idx;
    }
    auto& ctl = omap_updates.at(omap_idx);
    // 加入当前键前若上批已达阈值，先送出上批临时日志。
    if (ctl.write_size >= max_write_size) {
      journal_func(omap_idx);
      // 新批次重新累计字节数。
      ctl.write_size = 0;
    }
    // 活跃项编码完整锚点，已删除项只发送键名。
    if (p != anchor_map.end()) {
      bufferlist bl;
      encode(p->second, bl);
      // 旧版在锚点后另存分片集合，这里写空集合占位以兼容读取。
      encode((__u32)0, bl); // frags set was encoded here

      // 估算键和值及两个长度字段的大小，再转移编码结果。
      ctl.write_size += bl.length() + len + 2 * sizeof(__u32);
      ctl.to_update[key].swap(bl);
    } else {
      // 删除只计键和一个长度字段，无需生成值。
      ctl.write_size += len + sizeof(__u32);
      ctl.to_remove.emplace(key);
    }
  }

  // 本轮变更已交给批次容器，后续到来的修改另记为脏。
  dirty_items.clear();

  // 首次比对后没有被活跃锚点认领的旧记录都要删除。
  if (first_commit) {
    // 逐个按原对象定位旧键，不能只丢弃内存里的恢复信息。
    for (auto& [ino, anchor] : loaded_anchor_map) {
      char key[32];
      int len = snprintf(key, sizeof(key), "%llx", (unsigned long long)ino.val);

      // 从原对象扣除该键，后面据此判定尾部对象是否已空。
      int omap_idx = anchor.omap_idx;
      unsigned& count = omap_num_items.at(omap_idx);
      ceph_assert(count > 0);
      --count;

      auto& ctl = omap_updates.at(omap_idx);
      // 同样按字节阈值拆分删除批次，超限的上一批先记日志。
      if (ctl.write_size >= max_write_size) {
        journal_func(omap_idx);
        ctl.write_size = 0;
      }
      // 累加当前删除键的编码开销并暂存键名。
      ctl.write_size += len + sizeof(__u32);
      ctl.to_remove.emplace(key);
    }
    // 对照已经完成，后续提交只需处理在线脏项。
    loaded_anchor_map.clear();
  }

  size_t total_items = 0;
  {
    // 至少保留零号对象，最后一个非空对象决定有效范围。
    unsigned used_objs = 1;
    std::vector<unsigned> objs_to_write;
    bool journaled = false;
    // 汇总各对象的键数，同时区分已拆批和仍可单次写出的对象。
    for (unsigned i = 0; i < omap_num_objs; i++) {
      total_items += omap_num_items[i];
      // 任何对象发过临时键，整轮就必须等待日志阶段结束。
      if (omap_updates[i].journal_idx)
	journaled = true;
      // 未拆批且有待写内容的对象才计入直接写候选。
      else if (omap_updates[i].write_size)
	objs_to_write.push_back(i);

      // 只收缩末尾的空对象，不能改变中间锚点保存的下标。
      if (omap_num_items[i] > 0)
	used_objs = i + 1;
    }
    // 逐对象计数之和必须等于当前跟踪的不同 inode 数。
    ceph_assert(total_items == anchor_map.size());
    // adjust omap object count
    // 缩短有效布局，但保留本轮控制记录以清理旧尾部的键。
    if (used_objs < omap_num_objs) {
      omap_num_objs = used_objs;
      omap_num_items.resize(omap_num_objs);
    }
    // skip journal if only one osd request is required and object count
    // does not change.
    // 未拆批、布局不变且至多写一个对象时，单笔操作可同时改头和键。
    if (!journaled && old_num_objs == omap_num_objs &&
	objs_to_write.size() <= 1) {
      // 快速路径不应已有在途的临时日志写入。
      ceph_assert(journal_state == JOURNAL_NONE);
      ceph_assert(!gather.has_subs());

      // 没有脏键也在零号对象写头，使本轮仍有完成通知。
      unsigned omap_idx = objs_to_write.empty() ? 0 : objs_to_write.front();
      // 将头与本批变更合并成一次操作，发出后无需进入两阶段路径。
      create_op_func(omap_idx, true);
      submit_ops_func();
      return;
    }
  }

  // 遍历原批次范围，把每个对象尚未记日志的尾批一起送出。
  for (unsigned omap_idx = 0; omap_idx < omap_updates.size(); omap_idx++) {
    auto& ctl = omap_updates[omap_idx];
    // 空批次无需生成临时键。
    if (ctl.write_size > 0) {
      journal_func(omap_idx);
      ctl.write_size = 0;
    }
  }

  // 若已开始记录日志，为随后构造的正式操作选用完成标记。
  if (journal_state == JOURNAL_START) {
    ceph_assert(gather.has_subs());
    // 此时只准备第二阶段的头，尚未收到全部临时写回调。
    journal_state = JOURNAL_FINISH;
  } else {
    // only object count changes
    // 只有布局变化时可能没有临时键，也就没有第一阶段等待。
    ceph_assert(journal_state == JOURNAL_NONE);
    ceph_assert(!gather.has_subs());
  }

  uint64_t total_updates = 0;
  uint64_t total_removes = 0;

  // 逐对象把日志中的变更重新打包成正式键操作。
  for (unsigned omap_idx = 0; omap_idx < omap_updates.size(); omap_idx++) {
    auto& ctl = omap_updates[omap_idx];
    // 进入此轮时当前批次应已清空，尚无日志的对象也不能有待重做内容。
    ceph_assert(ctl.to_update.empty() && ctl.to_remove.empty());
    if (ctl.journal_idx == 0)
      ceph_assert(ctl.journaled_update.empty() && ctl.journaled_remove.empty());

    // 每个对象只在第一笔正式操作中更新头。
    bool first = true;
    // 先按键遍历所有已记日志的更新。
    for (auto& it : ctl.journaled_update) {
      // 达到阈值时封装前一批，之后的批次不再重复改头。
      if (ctl.write_size >= max_write_size) {
        create_op_func(omap_idx, first);
        ctl.write_size = 0;
        first = false;
      }
      // 按键值长度及两个长度字段估算字节数，复用已编码的值。
      ctl.write_size += it.first.length() + it.second.length() + 2 * sizeof(__u32);
      ctl.to_update[it.first].swap(it.second);
      total_updates++;
    }

    // 删除键可接在最后一批更新之后，继续共用字节预算。
    for (auto& key : ctl.journaled_remove) {
      // 混合批次达到阈值时同样封装并重新计数。
      if (ctl.write_size >= max_write_size) {
        create_op_func(omap_idx, first);
        ctl.write_size = 0;
        first = false;
      }

      // 删除只有键名及其长度字段。
      ctl.write_size += key.length() + sizeof(__u32);
      ctl.to_remove.emplace(key);
      total_removes++;
    }

    // 把该对象本轮的所有临时键加入最后一笔删除，前面的批次仍可重做。
    for (unsigned i = 0; i < ctl.journal_idx; ++i) {
      char key[32];
      snprintf(key, sizeof(key), "_journal.%x", i);
      ctl.to_remove.emplace(key);
    }

    // update first object's omap header if object count changes
    // 新对象、写过日志的对象以及布局改变时的零号对象都要生成收尾操作。
    if (ctl.clear ||
	ctl.journal_idx > 0 ||
	(omap_idx == 0 && old_num_objs != omap_num_objs))
      create_op_func(omap_idx, first);
  }

  // 至少应有一笔正式操作负责更新键或对象头。
  ceph_assert(!ops_map.empty());
  // 有临时日志时把正式操作移交第一阶段回调，不能在这里直接发出。
  if (journal_state == JOURNAL_FINISH) {
    gather.set_finisher(new C_OnFinisher(new C_IO_OFT_Journal(this, log_seq, c, ops_map),
					 mds->finisher));
    // 激活后由最后一个临时写的完成结果驱动第二阶段。
    gather.activate();
  } else {
    // 没有临时写时直接提交已经构造好的操作。
    submit_ops_func();
  }
  logger->set(l_oft_omap_total_objs, omap_num_objs);
  logger->set(l_oft_omap_total_kv_pairs, total_items);
  logger->inc(l_oft_omap_total_updates, total_updates);
  logger->inc(l_oft_omap_total_removes, total_removes);
}

// 用一个回调保存单页读取的输出缓冲区和继续读取所需的位置。
class C_IO_OFT_Load : public MDSIOContextBase {
protected:
  // 借用正在加载的表。
  OpenFileTable *oft;
  // 基类通过所属 rank 在锁内处理读结果。
  MDSRank *get_mds() override { return oft->mds; }

public:
  // 对象头子操作的返回值，仅首页请求读取头。
  int header_r = 0;  //< Return value from OMAP header read
  // 键值子操作的返回值，另有整笔操作的完成码。
  int values_r = 0;  //< Return value from OMAP value read
  // 保存当前对象的原始表头。
  bufferlist header_bl;
  // 按键排序的本页结果，末键可作为续读起点。
  std::map<std::string, bufferlist> values;
  // 当前对象在表中的零基下标。
  unsigned index;
  // 为真表示该对象的第一页，需解析对象头。
  bool first;
  // 由对象读操作回填，表示同一对象是否还有下一页。
  bool more = false;

  // 绑定发起读取时的对象下标和首页标志。
  C_IO_OFT_Load(OpenFileTable *t, unsigned i, bool f) :
    oft(t), index(i), first(f) {}
  // 将整笔结果和各子操作输出一起传回表中解析。
  void finish(int r) override {
    oft->_load_finish(r, header_r, values_r, index, first, more, header_bl, values);
  }
  void print(ostream& out) const override {
    out << "openfiles_load";
  }
};

// 收齐表内日志的重做和清理结果后再结束加载。
class C_IO_OFT_Recover : public MDSIOContextBase {
protected:
  // 恢复写入期间保留原表的访问入口。
  OpenFileTable *oft;
  // 通过所属 rank 串行化恢复完成与上层预取。
  MDSRank *get_mds() override { return oft->mds; }
public:
  // 绑定等待恢复结束的表实例。
  C_IO_OFT_Recover(OpenFileTable *t) : oft(t) {}
  // 将整轮恢复写的结果交给统一收尾入口。
  void finish(int r) override {
    oft->_recover_finish(r);
  }
  void print(ostream& out) const override {
    out << "openfiles_recover";
  }
};

// 结束异步恢复，唤醒等待读表的预取流程。
void OpenFileTable::_recover_finish(int r)
{
  // 任一恢复写失败都弃用本轮读回的锚点和布局。
  if (r < 0) {
    derr << __func__ << " got " << cpp_strerror(r) << dendl;
    _reset_states();
  } else {
    dout(10) << __func__ << ": load complete" << dendl;
  }

  // 清除内存日志状态，先发布完成标记再执行等待者。
  journal_state = JOURNAL_NONE;
  load_done = true;
  // 即使恢复失败也按加载结束通知，等待者可能看到空表。
  finish_contexts(g_ceph_context, waiting_for_load);
  waiting_for_load.clear();
}

// 异步读取一个对象的一页键值，仅在首页附带表头。
void OpenFileTable::_read_omap_values(const std::string& key, unsigned idx,
                                      bool first)
{
    // 根据对象下标选取当前 rank 的表对象。
    object_t oid = get_object_name(idx);
    dout(10) << __func__ << ": load from '" << oid << ":" << key << "'" << dendl;
    object_locator_t oloc(mds->get_metadata_pool());
    // 用跨越本次异步读取的回调保存所有输出。
    C_IO_OFT_Load *c = new C_IO_OFT_Load(this, idx, first);
    ObjectOperation op;
    // 续页沿用已解析的对象头，避免重复合并版本。
    if (first)
      op.omap_get_header(&c->header_bl, &c->header_r);
    // 从给定键之后读取所有前缀，是否还有下一页由返回标记决定。
    op.omap_get_vals(key, "", uint64_t(-1),
		     &c->values, &c->more, &c->values_r);
    // 请求对象当前内容，完成后由 Finisher 转交持锁回调。
    mds->objecter->read(oid, oloc, op, CEPH_NOSNAP, nullptr, 0,
			new C_OnFinisher(c, mds->finisher));
}

// 解析对象头与当前页，在最后一页决定重做日志还是直接结束加载。
void OpenFileTable::_load_finish(int op_r, int header_r, int values_r,
				 unsigned idx, bool first, bool more,
				 bufferlist &header_bl,
				 std::map<std::string, bufferlist> &values)
{
  using ceph::decode;
  // 默认按格式错误收尾，只有完整解析后才改为成功。
  int err = -EINVAL;

  // 普通键和日志中的更新都通过同一入口恢复锚点并维护对象计数。
  auto decode_func = [this](unsigned idx, inodeno_t ino, bufferlist &bl) {
    // Hardening: the table never shrinks while loading (see the object
    // count handling below), so only objects within it are read or have
    // their journals replayed and this should not trigger. Treat it as
    // corruption rather than indexing past the end of omap_num_items.
    // 下标超出已知布局时抛出格式错误，避免越界修改计数。
    if (idx >= omap_num_items.size()) {
      CachedStackStringStream css;
      *css << "anchor in object " << idx << " beyond object count "
	   << omap_num_items.size();
      throw buffer::malformed_input(css->str());
    }

    auto p = bl.cbegin();

    // 先记住插入前的大小，同号重做可能只覆盖已有记录。
    size_t count = loaded_anchor_map.size();
    auto it = loaded_anchor_map.emplace_hint(loaded_anchor_map.end(),
					    std::piecewise_construct,
					    std::make_tuple(ino),
					    std::make_tuple());
    // 将值解码到对应号码的恢复锚点，保留当前表的独立在线视图。
    RecoveredAnchor& anchor = it->second;
    decode(anchor, p);
    frag_vec_t frags; // unused
    // 消费旧格式遗留的分片字段，实际分片取自锚点本身。
    decode(frags, p);
    // 键名和内容必须指向同一 inode，位置取自当前对象。
    ceph_assert(ino == anchor.ino);
    anchor.omap_idx = idx;
    // 权威 rank 需在预取目录时重新确定。
    anchor.auth = MDS_RANK_NONE;


    // 只有首次出现的号码才增加对象键数，重做覆盖不重复计数。
    if (loaded_anchor_map.size() > count)
      ++omap_num_items[idx];
  };

  // 此处按整笔读操作的返回码分支，未分别判断两个子操作返回码。
  if (op_r < 0) {
    derr << __func__ << " got " << cpp_strerror(op_r) << dendl;
    // 保留实际读错误并走公共收尾，放弃此前页的部分结果。
    err = op_r;
    goto out;
  }

  try {
    // 每个对象只在首页参与版本、阶段和范围的合并。
    if (first) {
      auto p = header_bl.cbegin();

      string magic;
      version_t version;
      unsigned num_objs;
      __u8 jstate;

      // 旧头恰好占十三字节，依次是版本、数量和阶段。
      if (header_bl.length() == 13) {
	// obsolete format.
	decode(version, p);
	decode(num_objs, p);
	decode(jstate, p);
      } else {
	// 新头先校验文件系统格式标识，再按带版本的结构解析。
	decode(magic, p);
	if (magic != CEPH_FS_ONDISK_MAGIC) {
	  CachedStackStringStream css;
	  *css << "invalid magic '" << magic << "'";
	  // 标识不匹配时停止使用本轮读回内容。
	  throw buffer::malformed_input(css->str());
	}

	DECODE_START(1, p);
	decode(version, p);
	decode(num_objs, p);
	decode(jstate, p);
	DECODE_FINISH(p);
      }

      // 对象数量须在硬上限内，防止按损坏的头扩展数组。
      if (num_objs > MAX_OBJECTS) {
	  CachedStackStringStream css;
	  *css << "invalid object count '" << num_objs << "'";
	  throw buffer::malformed_input(css->str());
      }
      // 超出已知阶段的值无法判断是否应重做。
      if (jstate > JOURNAL_FINISH) {
	  CachedStackStringStream css;
	  *css << "invalid journal state '" << jstate << "'";
	  throw buffer::malformed_input(css->str());
      }

      // 更高表版本取代旧阶段，即使新一轮尚处于开始阶段。
      if (version > omap_version) {
	omap_version = version;
	journal_state = jstate;
      } else if (version == omap_version) {
	// 同一版本取进度更靠后的标记，一个完成头即可表明已开始正式写。
	if (jstate > journal_state)
	  journal_state = jstate;
      }

      // Object headers are not updated atomically. A commit that changes
      // the object count journals the new count into the headers of the
      // objects it writes before rewriting the first object's header, so
      // an interrupted commit can leave a newer header claiming fewer
      // objects than the ones still holding anchors (possibly including
      // the object being loaded). Never shrink the table while loading:
      // read every object that any header claims. The next commit trims
      // trailing objects that turn out to be empty.
      // 读取范围独立取所有已见头中的最大对象数，不能因新头缩表而漏读。
      if (num_objs > omap_num_objs) {
	omap_num_objs = num_objs;
	omap_num_items.resize(omap_num_objs);
      }
    }

    // 区分临时日志键和普通锚点键，只有后者立即进入恢复表。
    for (auto& it : values) {
      if (it.first.compare(0, 9, "_journal.") == 0) {
	// 按来源对象保留临时键，以便后续写回并清理原位置。
	if (idx >= loaded_journals.size())
	  loaded_journals.resize(idx + 1);

	// 按读到此键时已知的阶段决定是否保留载荷。
	if (journal_state == JOURNAL_FINISH) {
	  loaded_journals[idx][it.first].swap(it.second);
	} else { // incomplete journal
	  // 此处只创建空值占位以便清键，后续发现完成头也不会补读载荷。
	  loaded_journals[idx][it.first].length();
	}
	// 临时键不能当作十六进制 inode 号解析。
	continue;
      }

      inodeno_t ino;
      // 按写入时的十六进制键名还原号码，再解码锚点。
      sscanf(it.first.c_str(), "%llx", (unsigned long long*)&ino.val);
      decode_func(idx, ino, it.second);
    }
  } catch (buffer::error &e) {
    // 表头或普通值损坏时沿用默认错误，跳到统一清理路径。
    derr << __func__ << ": corrupted header/values: " << e.what() << dendl;
    goto out;
  }

  // 当前对象还有下一页或布局内仍有对象时，推迟恢复判断。
  if (more || idx + 1 < omap_num_objs) {
    // Issue another read if we're not at the end of the omap
    std::string last_key;
    // 同一对象从本页末键之后继续，要求有更多数据时本页非空。
    if (more)
      last_key = values.rbegin()->first;
    else
      // 换对象则从空键开始，并重新请求对象头。
      idx++;

    // 将后续处理交给下一页回调，本次不能提前通知加载完成。
    _read_omap_values(last_key, idx, !more);
    return;
  }

  // replay journal
  // 所有对象读完后，只要发现过临时键就要安排清理。
  if (loaded_journals.size() > 0) {
    dout(10) << __func__ << ": recover journal" << dendl;

    // 汇总各对象的重做和清理请求，完成通知经 Finisher 回到表。
    C_GatherBuilder gather(g_ceph_context,
			   new C_OnFinisher(new C_IO_OFT_Recover(this),
					    mds->finisher));
    object_locator_t oloc(mds->get_metadata_pool());
    SnapContext snapc;

    // 按对象下标逐组恢复，日志键必须在原对象上删除。
    for (unsigned omap_idx = 0; omap_idx < loaded_journals.size(); omap_idx++) {
      auto& loaded_journal = loaded_journals[omap_idx];

      std::vector<ObjectOperation> op_vec;
      try {
	// 逐条核对临时日志的阶段和版本，再生成正式变更。
	for (auto& it : loaded_journal) {
	  // 未见完成标记时不应用任何临时变更，稍后仍会清键。
	  if (journal_state != JOURNAL_FINISH)
	    continue;
	  auto p = it.second.cbegin();
	  version_t version;
	  std::map<string, bufferlist> to_update;
	  std::set<string> to_remove;
	  // 先从载荷取版本，空占位在这里解码会进入格式错误分支。
	  decode(version, p);
	  // 旧批次日志只清理，不能覆盖当前版本。
	  if (version != omap_version)
	    continue;
	  // 解出更新与删除后释放该条日志的原始载荷。
	  decode(to_update, p);
	  decode(to_remove, p);
	  it.second.clear();

	  // 先在内存恢复表中应用更新，复用普通键的计数规则。
	  for (auto& q : to_update) {
	    inodeno_t ino;
	    sscanf(q.first.c_str(), "%llx", (unsigned long long*)&ino.val);
	    decode_func(omap_idx, ino, q.second);
	  }
	  // 逐个解析待删除的 inode 键，恢复后的内存表要与正式操作一致。
	  for (auto& q : to_remove) {
	    inodeno_t ino;
	    sscanf(q.c_str(), "%llx",(unsigned long long*)&ino.val);
	    ceph_assert(ino.val > 0);
	    // 键可能已被先前写入删除，只有确实移除时才扣减计数。
	    if (loaded_anchor_map.erase(ino)) {
	      unsigned& count = omap_num_items[omap_idx];
	      ceph_assert(count > 0);
	      --count;
	    }
	  }

	  // 每条匹配的日志对应一笔高优先级重做请求。
	  op_vec.resize(op_vec.size() + 1);
	  ObjectOperation& op = op_vec.back();
	  op.priority = CEPH_MSG_PRIO_HIGH;
	  // 只向操作添加非空的更新和删除集合。
	  if (!to_update.empty())
	    op.omap_set(to_update);
	  if (!to_remove.empty())
	    op.omap_rm_keys(to_remove);
	}
      } catch (buffer::error &e) {
	// 日志损坏时放弃恢复结果，此前对象已发出的请求不会在此撤回。
	derr << __func__ << ": corrupted journal: " << e.what() << dendl;
	goto out;
      }

      // 在同一对象的重做请求之后追加改头和清键操作。
      op_vec.resize(op_vec.size() + 1);
      ObjectOperation& op = op_vec.back();
      {
	bufferlist header;
	// 已进入正式阶段则保留完成标记，否则写回无日志状态。
	if (journal_state == JOURNAL_FINISH)
	  _encode_header(header, JOURNAL_FINISH);
	else
	  _encode_header(header, JOURNAL_NONE);
	op.omap_set_header(header);
      }
      {
	// remove journal
	std::set<string> to_remove;
	// 所有已读临时键都要删除，包括跳过的旧版本和未完成批次。
	for (auto &it : loaded_journal)
	  to_remove.emplace(it.first);
	op.omap_rm_keys(to_remove);
      }
      // 操作已保存待删键名，可以释放本对象的日志缓存。
      loaded_journal.clear();

      // 按构造顺序向原对象提交重做及收尾操作。
      object_t oid = get_object_name(omap_idx);
      for (auto& op : op_vec) {
	// 每笔请求都计入恢复汇总，加载等待者暂不放行。
	mds->objecter->mutate(oid, oloc, op, snapc, ceph::real_clock::now(),
			      0, gather.new_sub());
      }
    }
    // 等异步恢复回调统一结束加载，不再走下方直接完成路径。
    gather.activate();
    return;
  }

  // 没有临时键时无需恢复写，清除内存阶段并标记读取成功。
  journal_state = JOURNAL_NONE;
  err = 0;
  dout(10) << __func__ << ": load complete" << dendl;
out:

  // 读取或解码失败时丢弃已读的部分布局和锚点。
  if (err < 0)
    _reset_states();

  // 完成标记表示加载已结束，错误也会唤醒等待者并让其看到空表。
  load_done = true;
  finish_contexts(g_ceph_context, waiting_for_load);
  waiting_for_load.clear();
}

// 从零号对象启动加载，可由预取流程稍后追加等待者。
void OpenFileTable::load(MDSContext *onload)
{
  dout(10) << __func__ << dendl;
  // 已完成加载的表不能再次从这里启动。
  ceph_assert(!load_done);
  // 启动时允许不带通知，若提供则与后续等待者一起完成。
  if (onload)
    waiting_for_load.push_back(onload);

  // 首次从空键起读，并取头来确定后续对象范围。
  _read_omap_values("", 0, true);
}

// 沿恢复锚点向上组装反向路径，给缓存定位 inode 提供线索。
void OpenFileTable::_get_ancestors(const Anchor& parent,
				   vector<inode_backpointer_t>& ancestors,
				   mds_rank_t& auth_hint)
{
  // 先取目标锚点记录的直接父号和目标在父目录中的名字。
  inodeno_t dirino = parent.dirino;
  std::string_view d_name = parent.d_name;

  bool first = true;
  // 丢弃上次路径，从最近一层开始逐级追加。
  ancestors.clear();
  while (true) {
    // 锚点没有提供目录项版本，反向指针中的版本填零。
    ancestors.push_back(inode_backpointer_t(dirino, string{d_name}, 0));

    auto p = loaded_anchor_map.find(dirino);
    // 找不到更上层的锚点时保留已有路径，交给缓存继续定位。
    if (p == loaded_anchor_map.end())
      break;

    // 只取直接父目录的权威提示，更远祖先可能属于别的 rank。
    if (first)
      auth_hint = p->second.auth;

    // 用当前父锚点中的主链接继续上溯，父号为零表示到顶。
    dirino = p->second.dirino;
    d_name = p->second.d_name;
    if (dirino == inodeno_t(0))
      break;

    first = false;
  }
}

// 为每次异步定位保存号码，以便把结果交还相应锚点。
class C_OFT_OpenInoFinish: public MDSContext {
  // 借用正在执行预取的表。
  OpenFileTable *oft;
  // 回调只返回权威位置或错误，号码需在发起时保存。
  inodeno_t ino;
  // 由所属 rank 校验内部回调所需的 MDS 锁。
  MDSRank *get_mds() override { return oft->mds; }
public:
  // 将这次打开请求与恢复锚点关联。
  C_OFT_OpenInoFinish(OpenFileTable *t, inodeno_t i) : oft(t), ino(i) {}
  // 交回定位结果并归还一个在途名额。
  void finish(int r) override {
    oft->_open_ino_finish(ino, r);
  }
};

// 收集单个定位结果，最后一个完成者负责启动下一阶段或通知上层。
void OpenFileTable::_open_ino_finish(inodeno_t ino, int r)
{
  // 目录定位成功时记录权威 rank，零号是批次占位而非真实目录。
  if (prefetch_state == DIR_INODES && r >= 0 && ino != inodeno_t(0)) {
    auto p = loaded_anchor_map.find(ino);
    ceph_assert(p != loaded_anchor_map.end());
    // 子项随后可以从直接父锚点取得该提示。
    p->second.auth = mds_rank_t(r);
  }

  // 非本地结果交给重新加入流程，失败可标记缺失，远端可转交能力。
  if (r != mds->get_nodeid())
    mds->mdcache->rejoin_prefetch_ino_finish(ino, r);

  // 每个请求和发起循环的占位都各自归还一次。
  num_opening_inodes--;
  // 只有全部归还后才能切换阶段，避免下一轮复用仍在变化的计数。
  if (num_opening_inodes == 0) {
    if (prefetch_state == DIR_INODES)  {
      // 目录就绪后按配置选择是否先补读目录分片。
      if (g_conf().get_val<bool>("mds_oft_prefetch_dirfrags")) {
	prefetch_state = DIRFRAGS;
	_prefetch_dirfrags();
      } else {
	// 跳过分片预取时直接定位文件。
	prefetch_state = FILE_INODES;
	_prefetch_inodes();
      }
    } else if (prefetch_state == FILE_INODES) {
      // 文件阶段结束后不再需要按销毁记录过滤旧锚点。
      prefetch_state = DONE;
      // 同时释放按段记录和用于快速查询的合并集合。
      logseg_destroyed_inos.clear();
      destroyed_inos_set.clear();
      // 先置完成状态再唤醒等待者，重新检查时可继续导入能力。
      finish_contexts(g_ceph_context, waiting_for_prefetch);
      waiting_for_prefetch.clear();
    } else {
      // 分片阶段使用独立汇总器，不应由 inode 计数归零触发。
      ceph_abort();
    }
  }
}

// 根据恢复的分片提示选择本地需要补全的目录内容。
void OpenFileTable::_prefetch_dirfrags()
{
  dout(10) << __func__ << dendl;
  // 此时目录 inode 的定位批次必须已经结束。
  ceph_assert(prefetch_state == DIRFRAGS);

  MDCache *mdcache = mds->mdcache;
  std::vector<CDir*> fetch_queue;

  // 逐个检查恢复锚点，仅带有分片记录的条目需要查缓存。
  for (auto& [ino, anchor] : loaded_anchor_map) {
    if (anchor.frags.empty())
      continue;
    CInode *diri = mdcache->get_inode(ino);
    // 本地没有目录 inode 时无法使用其分片树。
    if (!diri)
      continue;

    // 当前缓存类型不是目录时忽略旧分片线索。
    if (!diri->is_dir()) {
      dout(10) << " " << *diri << " is not dir" << dendl;
      continue;
    }

    // 重新加入期间尚未确定内容的目录不能用于展开分片。
    if (diri->state_test(CInode::STATE_REJOINUNDEF))
      continue;

    // 尝试按旧分片号直接定位，缺失时再按当前树展开。
    for (auto& fg: anchor.frags) {
      CDir *dir = diri->get_dirfrag(fg);
      if (dir) {
	// 只补读本地权威且内容不完整的分片。
	if (dir->is_auth() && !dir->is_complete())
	  fetch_queue.push_back(dir);
      } else {
	frag_vec_t leaves;
	// 分片布局可能已经改变，逐个检查旧范围下的现有叶子。
	diri->dirfragtree.get_leaves_under(fg, leaves);
	for (auto& leaf : leaves) {
	  // 本地负责目录时可以打开缺失的叶子，其他情况仅查缓存。
	  if (diri->is_auth()) {
	    dir = diri->get_or_open_dirfrag(mdcache, leaf);
	  } else {
	    dir = diri->get_dirfrag(leaf);
	  }
	  // 展开后的叶子仍需独立核实权威归属和完整性。
	  if (dir && dir->is_auth() && !dir->is_complete())
	    fetch_queue.push_back(dir);
	}
      }
    }
  }

  // 先收集分片再批量发起读取，汇总器跟踪全部完成通知。
  MDSGatherBuilder gather(g_ceph_context);
  int num_opening_dirfrags = 0;
  for (const auto& dir : fetch_queue) {
    // 尚未确定的分片必须仍是当前树的叶子。
    if (dir->state_test(CDir::STATE_REJOINUNDEF))
      ceph_assert(dir->get_inode()->dirfragtree.is_leaf(dir->get_frag()));
    // 每个分片读取占一个子回调，全部结束后再开始文件阶段。
    dir->fetch(gather.new_sub());

    // 大批量发起读取时按指定次数刷新心跳。
    if (!(++num_opening_dirfrags % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }

  // 分片读取结束即进入文件阶段，这里不按汇总返回码中止预取。
  auto finish_func = [this](int r) {
    prefetch_state = FILE_INODES;
    _prefetch_inodes();
  };
  // 有读取请求时由最后一个子回调触发阶段切换。
  if (gather.has_subs()) {
    // 使用内部回调包装，让后续预取沿 MDS 上下文继续。
    gather.set_finisher(
	new MDSInternalContextWrapper(mds,
	  new LambdaContext(std::move(finish_func))));
    gather.activate();
  } else {
    // 空队列没有异步完成者，直接进入文件阶段。
    finish_func(0);
  }
}

// 批量定位本阶段尚未缓存且没有在重放中销毁的 inode。
void OpenFileTable::_prefetch_inodes()
{
  dout(10) << __func__ << " state " << prefetch_state << dendl;
  // 上批必须已经收齐，先占一个名额防止同步完成打断遍历。
  ceph_assert(!num_opening_inodes);
  num_opening_inodes = 1;

  int64_t pool;
  // 目录从元数据池定位，文件以首个数据池为查找起点。
  if (prefetch_state == DIR_INODES)
    pool = mds->get_metadata_pool();
  else if (prefetch_state == FILE_INODES)
    pool = mds->mdsmap->get_first_data_pool();
  else
    // 其他阶段不能复用这条 inode 打开路径。
    ceph_abort();

  MDCache *mdcache = mds->mdcache;

  // 按需合并仍保留的各段销毁记录，两轮预取共用过滤结果。
  if (destroyed_inos_set.empty()) {
    for (auto& it : logseg_destroyed_inos)
      destroyed_inos_set.insert(it.second.begin(), it.second.end());
  }

  // 让缓存先收集本轮打开请求，再集中提交。
  mdcache->open_ino_batch_start();

  // 按锚点逐一筛选，旧表中已被后续日志销毁的号码不得重新打开。
  for (auto& [ino, anchor] : loaded_anchor_map) {
    if (destroyed_inos_set.count(ino))
	continue;
    // 两轮按目录项类型分工，文件阶段跳过所有目录。
    if (anchor.d_type == DT_DIR) {
      if (prefetch_state != DIR_INODES)
	continue;
      // MDS 私有目录号本身编码了所属 rank，可直接记录提示。
      if (MDS_INO_IS_MDSDIR(ino)) {
	anchor.auth = MDS_INO_MDSDIR_OWNER(ino);
	continue;
      }
      // 孤儿目录同样可以从号码推导所属 rank，无需发起定位。
      if (MDS_INO_IS_STRAY(ino)) {
	anchor.auth = MDS_INO_STRAY_OWNER(ino);
	continue;
      }
    } else {
      // 普通文件留到目录路径准备好之后再处理。
      if (prefetch_state != FILE_INODES)
	continue;
      // load all file inodes for MDCache::identify_files_to_recover()
    }
    CInode *in = mdcache->get_inode(ino);
    // 已在缓存中的 inode 无需另占一个打开名额。
    if (in)
      continue;

    // 发起前先计数，确保立即回调时也能正确归还。
    num_opening_inodes++;

    // 每个实际请求都有携带原始号码的完成回调。
    auto fin = new C_OFT_OpenInoFinish(this, ino);
    // 有父链接时尝试提供路径和权威位置，减少重新查找。
    if (anchor.dirino != inodeno_t(0)) {
      vector<inode_backpointer_t> ancestors;
      mds_rank_t auth_hint = MDS_RANK_NONE;
      // 从直接父目录向上收集路径，未知权威时保留无效提示。
      _get_ancestors(anchor, ancestors, auth_hint);
      // 两个假值表示不要求取得副本，也不要求以排他锁定方式打开。
      mdcache->open_ino(ino, pool, fin, false, false, &ancestors, auth_hint);
    } else {
      // 没有父链接时仅按号码和池定位，同样不要求副本。
      mdcache->open_ino(ino, pool, fin, false);
    }

    // 长时间遍历时按当前在途计数周期性刷新心跳。
    if (!(num_opening_inodes % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }

  // 所有候选均已登记，现在释放缓存积攒的批量请求。
  mdcache->open_ino_batch_submit();

  // 用零号归还发起循环的占位，空批次也能立即进入下一阶段。
  _open_ino_finish(inodeno_t(0), 0);
}

// 重新加入时先启动目录预取，告知调用者是否需要挂起。
bool OpenFileTable::prefetch_inodes()
{
  dout(10) << __func__ << dendl;
  // 只允许从未启动状态进入一次，异步恢复从内部入口继续。
  ceph_assert(!prefetch_state);
  prefetch_state = DIR_INODES;

  // 表还在读取或恢复时先登记延续操作，不能遍历半成品。
  if (!load_done) {
    wait_for_load(
	new MDSInternalContextWrapper(mds,
	  new LambdaContext([this](int r) {
	    // 加载结束后从已选定的目录阶段继续。
	    _prefetch_inodes();
	    })
	  )
	);
    // 返回真让调用者登记预取完成通知。
    return true;
  }

  // 表已就绪则立即发起，空批次可能同步完成整个流程。
  _prefetch_inodes();
  // 只有仍有阶段未完成时才需要调用方等待。
  return !is_prefetched();
}

// 对照最近启动的表提交和脏记录，判断是否需要另记打开事件。
bool OpenFileTable::should_log_open(CInode *in)
{
  // 只有当前仍在表中跟踪的 inode 才能走免记路径。
  if (in->state_test(CInode::STATE_TRACKEDBYOFT)) {
    // inode just journaled
    // 最近一次记入日志的事件序号达到本轮目标段的起始序号时，无需重复记录。
    if (in->last_journaled >= committing_log_seq)
      return false;
    // item not dirty. it means the item has already been saved
    // 再检查是否还有尚未打包的变更，脏项在提交发起时就会被清走。
    auto p = dirty_items.find(in->ino());
    // 未找到脏项即可免记，不能据此认定正式写回已经完成。
    if (p == dirty_items.end())
      return false;
  }
  // 未被表跟踪或仍有未覆盖的脏变化时需要记打开事件。
  return true;
}

// 重放销毁事件时按所属段累计号码，供后续预取排除。
void OpenFileTable::note_destroyed_inos(uint64_t seq, const vector<inodeno_t>& inos)
{
   // 同一段可含多次销毁，追加而不覆盖已有记录。
   auto& vec = logseg_destroyed_inos[seq];
   vec.insert(vec.end(), inos.begin(), inos.end());
}

// 随重放边界前移清除不再需要的分段销毁记录。
void OpenFileTable::trim_destroyed_inos(uint64_t seq)
{
  // 从最旧的段向前扫描，遇到边界本身或更晚的段即停止。
  auto p = logseg_destroyed_inos.begin();
  while (p != logseg_destroyed_inos.end()) {
    if (p->first >= seq)
      break;
    // 删除当前段前先移到下一项，只清理按段保存的记录。
    logseg_destroyed_inos.erase(p++);
  }
}
