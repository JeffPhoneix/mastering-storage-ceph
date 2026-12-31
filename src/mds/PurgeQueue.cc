// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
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

#include "PurgeQueue.h"
#include "BatchOp.h"
#include "mds/MDSMap.h"

#include "common/debug.h"
#include "common/Formatter.h"
#include "mds/mdstypes.h"
#include "mds/CInode.h"
#include "osdc/Objecter.h"
#include "osdc/Striper.h"

#define dout_context cct
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix _prefix(_dout, rank) << __func__ << ": "

using namespace std;

static ostream& _prefix(std::ostream *_dout, mds_rank_t rank) {
  return *_dout << "mds." << rank << ".purge_queue ";
}

const std::map<std::string, PurgeItem::Action> PurgeItem::actions = {
  {"NONE", PurgeItem::NONE},
  {"PURGE_FILE", PurgeItem::PURGE_FILE},
  {"TRUNCATE_FILE", PurgeItem::TRUNCATE_FILE},
  {"PURGE_DIR", PurgeItem::PURGE_DIR}
};

// 按第二版格式写出清理任务，保留旧读者可识别的公共前缀。
void PurgeItem::encode(bufferlist &bl) const
{
  // 当前版本为二，兼容版本为一。
  ENCODE_START(2, 1, bl);
  // 动作用单字节表示，随后写入对象命名和范围所需的编号与长度。
  encode((uint8_t)action, bl);
  encode(ino, bl);
  encode(size, bl);
  // 以支持新版文件布局的格式保留条带和命名空间。
  encode(layout, bl, CEPH_FEATURE_FS_FILE_LAYOUT_V2);
  // 依次保存历史池、快照上下文和目录分片树，消费时无需访问 inode。
  encode(old_pools, bl);
  encode(snapc, bl);
  encode(fragtree, bl);
  // 第二版把时间戳放在公共字段之后。
  encode(stamp, bl);
  uint8_t static const pad = 0xff;
  // 按指定字节数填入占位内容，长度由外层编码边界涵盖。
  for (unsigned int i = 0; i<pad_size; i++) {
    encode(pad, bl);
  }
  ENCODE_FINISH(bl);
}

// 先尝试含前置时间戳的旧格式，失败再按动作开头的布局解析。
void PurgeItem::decode(bufferlist::const_iterator &p)
{
  // 读取版本和当前结构的结束位置，避免误用下一条记录的内容。
  DECODE_START(2, p);
  bool done = false;
  // 只有第一版存在需要试读的字段排列。
  if (struct_v == 1) {
    // 保存公共头之后的位置，供试读失败时回退。
    auto p_start = p;
    try {
      // bad encoding introduced by v13.2.2
      // 此种排列先存时间戳和填充长度，再跳到动作字段。
      decode(stamp, p);
      decode(pad_size, p);
      p += pad_size;
      uint8_t raw_action;
      // 动作按字节解出，具体值由执行阶段分流。
      decode(raw_action, p);
      action = (Action)raw_action;
      // 恢复目标、文件映射、快照和分片信息。
      decode(ino, p);
      decode(size, p);
      decode(layout, p);
      decode(old_pools, p);
      decode(snapc, p);
      decode(fragtree, p);
      // 即使底层缓冲还有数据，越过本结构末尾也视为试读失败。
      if (p.get_off() > struct_end)
	throw buffer::end_of_buffer();
      // 成功后跳过后面的通用解码路径。
      done = true;
    } catch (const buffer::error &e) {
      // 回到试读起点，让原始第一版记录仍可读取。
      p = p_start;
    }
  }
  // 新版和未匹配前置时间戳的旧版均从动作开始。
  if (!done) {
    uint8_t raw_action;
    decode(raw_action, p);
    action = (Action)raw_action;
    // 字段顺序与编码端的公共前缀一致。
    decode(ino, p);
    decode(size, p);
    decode(layout, p);
    decode(old_pools, p);
    decode(snapc, p);
    decode(fragtree, p);
    // 只有第二版及以后才在分片树之后读取时间戳。
    if (struct_v >= 2) {
      decode(stamp, p);
    }
  }
  // 按结构长度跳过末尾填充及可兼容的扩展字段。
  DECODE_FINISH(p);
}

void PurgeItem::dump(Formatter *f) const
{
  f->dump_int("action", action);
  f->dump_int("ino", ino);
  f->dump_int("size", size);
  f->open_object_section("layout");
  layout.dump(f);
  f->close_section();
  f->open_object_section("SnapContext");
  snapc.dump(f);
  f->close_section();
  f->open_object_section("fragtree");
  fragtree.dump(f);
  f->close_section();
}

std::list<PurgeItem> PurgeItem::generate_test_instances() {
  std::list<PurgeItem> ls;
  ls.push_back(PurgeItem());
  ls.push_back(PurgeItem());
  ls.back().action = PurgeItem::PURGE_FILE;
  ls.back().ino = 1;
  ls.back().size = 2;
  ls.back().layout = file_layout_t();
  ls.back().old_pools = {1, 2};
  ls.back().snapc = SnapContext();
  ls.back().stamp = utime_t(3, 4);
  return ls;
}

// if Objecter has any slow requests, take that as a hint and
// slow down our rate of purging
// 绑定本 rank 的独立持久队列和对象执行环境。
PurgeQueue::PurgeQueue(
      CephContext *cct_,
      mds_rank_t rank_,
      const int64_t metadata_pool_,
      Objecter *objecter_,
      Context *on_error_)
  :
    cct(cct_),
    rank(rank_),
    metadata_pool(metadata_pool_),
    // 使用专用完成线程，定时回调与队列操作共用同一把锁。
    finisher(cct, "PurgeQueue", "mds-pq-fin"),
    timer(cct, lock),
    // 范围操作复用传入的对象访问器，回调交回队列线程。
    filer(objecter_, &finisher),
    objecter(objecter_),
    // 在元数据池用专用基号加 rank 区分各队列日志。
    journaler("pq", MDS_INO_PURGE_QUEUE + rank, metadata_pool,
      CEPH_FS_ONDISK_MAGIC, objecter_, nullptr, 0,
      &finisher),
    on_error(on_error_)
{
  // 配置、错误通知和对象访问器都是后续异步操作的必需依赖。
  ceph_assert(cct != nullptr);
  ceph_assert(on_error != nullptr);
  ceph_assert(objecter != nullptr);
  // 日志写错交给 rank 的回调，由它取得 MDS 主锁后应用写错误策略。
  journaler.set_write_error_handler(on_error);
}

// 后台设施停止后撤销计数器注册并清理回调。
PurgeQueue::~PurgeQueue()
{
  // 未创建计数器时没有注册项需要移除。
  if (logger) {
    g_ceph_context->get_perfcounters_collection()->remove(logger.get());
  }
  // 已移交给完成线程的指针会在移交处置空。
  delete on_error;
}

void PurgeQueue::create_logger()
{
  PerfCountersBuilder pcb(g_ceph_context, "purge_queue", l_pq_first, l_pq_last);

  pcb.add_u64_counter(l_pq_executed_ops, "pq_executed_ops", "Purge queue ops executed",
                      "puro", PerfCountersBuilder::PRIO_INTERESTING);
  pcb.add_u64_counter(l_pq_executed, "pq_executed", "Purge queue tasks executed",
                      "purg", PerfCountersBuilder::PRIO_INTERESTING);

  pcb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
  pcb.add_u64(l_pq_executing_ops, "pq_executing_ops", "Purge queue ops in flight");
  pcb.add_u64(l_pq_executing_ops_high_water, "pq_executing_ops_high_water", "Maximum number of executing file purge ops");
  pcb.add_u64(l_pq_executing, "pq_executing", "Purge queue tasks in flight");
  pcb.add_u64(l_pq_executing_high_water, "pq_executing_high_water", "Maximum number of executing file purges");
  pcb.add_u64(l_pq_item_in_journal, "pq_item_in_journal", "Purge item left in journal");

  logger.reset(pcb.create_perf_counters());
  g_ceph_context->get_perfcounters_collection()->add(logger.get());
}

// 启动消费和刷写之前先准备异步执行环境。
void PurgeQueue::init()
{
  // 在队列锁下初始化，避免启动与其他生命周期操作交错。
  std::lock_guard l(lock);

  ceph_assert(logger != nullptr);

  // 先启动接收回调的线程，再启用定时任务。
  finisher.start();
  timer.init();
}

// 激活时计算积压估算基数，并为尚无回调驱动的旧任务启动消费。
void PurgeQueue::activate()
{
  // 锁住读写位置检查与在途判断，防止完成路径同时补充任务。
  std::lock_guard l(lock);

  {
    PurgeItem item;
    bufferlist bl;

    // calculate purge item serialized size stored in journal
    // used to count how many items still left in journal later
    // 用默认项实际编码长度加日志外层开销，变长任务只作近似估计。
    ::encode(item, bl);
    purge_item_journal_size = bl.length() + journaler.get_journal_envelope_size(); 
  }

  // 只读状态下不再派发恢复出的积压项。
  if (readonly) {
    dout(10) << "skipping activate: PurgeQueue is readonly" << dendl;
    return;
  }

  // 读点已追上写点时没有新条目可取。
  if (journaler.get_read_pos() == journaler.get_write_pos())
    return;

  // 若已有在途项，完成回调会继续驱动读取。
  if (in_flight.empty()) {
    dout(4) << "start work (by drain)" << dendl;
    // 将首次消费交给完成线程，回调执行时重新取得队列锁。
    finisher.queue(new LambdaContext([this](int r) {
	  std::lock_guard l(lock);
	  _consume();
	  }));
  }
}

// 在队列锁下按日志、定时器、完成线程的顺序停用后台设施。
void PurgeQueue::shutdown()
{
  std::lock_guard l(lock);

  // 停止日志访问，再停止可能触发刷写的计时器。
  journaler.shutdown();
  timer.shutdown();
  // 最后停止承接异步回调的线程。
  finisher.stop();
}

// 打开日志后检查头中已提交位置和探测到的物理尾部是否一致。
void PurgeQueue::open(Context *completion)
{
  dout(4) << "opening" << dendl;

  // 先在锁内登记可选等待者，避免恢复结束时漏通知。
  std::lock_guard l(lock);

  if (completion)
    waiting_for_recovery.push_back(completion);

  // 由 Journaler 异步读头并探测日志末端。
  journaler.recover(new LambdaContext([this](int r){
    // 缺少日志按旧版本升级处理，原等待者继续等新日志头。
    if (r == -ENOENT) {
      dout(1) << "Purge Queue not found, assuming this is an upgrade and "
                 "creating it." << dendl;
      // 创建路径自行取锁，沿用先前登记的回调。
      create(NULL);
    } else if (r == 0) {
      // 恢复回调重新取锁，串行更新读点和就绪状态。
      std::lock_guard l(lock);
      dout(4) << "open complete" << dendl;

      // Journaler only guarantees entries before head write_pos have been
      // fully flushed. Before appending new entries, we need to find and
      // drop any partial written entry.
      // 头中写点之前的内容已确认完整，之后可能只有部分记录。
      auto&& last_committed = journaler.get_last_committed();
      // 探测尾部更远时，必须先查明最后一个完整条目的边界。
      if (last_committed.write_pos < journaler.get_write_pos()) {
	dout(4) << "recovering write_pos" << dendl;
	// 从已提交写点开始扫描，此时不执行任务。
	journaler.set_read_pos(last_committed.write_pos);
	_recover();
	// 等扫描结束后再开放追加和通知等待者。
	return;
      }

      // 无额外尾部时直接允许写入，再发布恢复完成状态。
      journaler.set_writeable();
      recovered = true;
      // 一次完成所有已登记的恢复等待者。
      finish_contexts(g_ceph_context, waiting_for_recovery);
    } else {
      derr << "Error " << r << " loading Journaler" << dendl;
      // 其他打开错误转入只读并向等待者传递失败。
      _go_readonly(r);
    }
  }));
}

// 在同一临界区内判断恢复状态或登记等待者，防止错过唤醒。
void PurgeQueue::wait_for_recovery(Context* c)
{
  std::lock_guard l(lock);
  // 优先检查已恢复标志，成功分支在当前调用栈直接完成。
  if (recovered) {
    c->complete(0);
  } else if (readonly) {
    dout(10) << "cannot wait for recovery: PurgeQueue is readonly" << dendl;
    // 尚未恢复就进入只读时，新等待者立即得到只读错误。
    c->complete(-EROFS);
  } else {
    // 恢复仍在进行，由创建或扫描结束路径接管回调。
    waiting_for_recovery.push_back(c);
  }
}

// 逐条验证尾部日志封装，完整扫描后再回到最早可能未完成的任务。
void PurgeQueue::_recover()
{
  // 读点在扫描过程中被临时挪用，调用方必须已持队列锁。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  // Journaler::is_readable() adjusts write_pos if partial entry is encountered
  // 每轮消耗一条完整记录，可读性检查也可能把残缺尾部裁掉。
  while (1) {
    // 尚未到尾且没有读错时才等待下一次可读通知。
    if (!journaler.is_readable() &&
	!journaler.get_error() &&
	journaler.get_read_pos() < journaler.get_write_pos()) {
      journaler.wait_for_readable(new LambdaContext([this](int r) {
        // 异步返回后重新持锁检查日志自身的错误和位置。
        std::lock_guard l(lock);
	_recover();
      }));
      // 当前调用让出执行权，保留扫描进度。
      return;
    }

    // 日志读错时停止扫描，不能以当前读点作为可信尾部。
    if (journaler.get_error()) {
      int r = journaler.get_error();
      derr << "Error " << r << " recovering write_pos" << dendl;
      // 只读路径负责唤醒恢复等待者。
      _go_readonly(r);
      return;
    }

    // 读写位置相等说明尾部扫描已经结束。
    if (journaler.get_read_pos() == journaler.get_write_pos()) {
      dout(4) << "write_pos recovered" << dendl;
      // restore original read_pos
      auto&& last_committed = journaler.get_last_committed();
      // 回到已提交的过期点，避免把扫描过的任务误算成已执行。
      journaler.set_read_pos(last_committed.expire_pos);
      // 开放追加后再设置就绪并完成等待者。
      journaler.set_writeable();
      recovered = true;
      finish_contexts(g_ceph_context, waiting_for_recovery);
      return;
    }

    bufferlist bl;
    // 仅读出并跳过一条日志记录，不解码任务或删除对象。
    bool readable = journaler.try_read_entry(bl);
    ceph_assert(readable);  // we checked earlier
  }
}

// 新建队列时以首个日志头的写入回调作为就绪通知入口。
void PurgeQueue::create(Context *fin)
{
  dout(4) << "creating" << dendl;
  // 将可选创建回调并入已有的恢复等待列表。
  std::lock_guard l(lock);

  if (fin)
    waiting_for_recovery.push_back(fin);

  // 保留默认条带参数，改用本文件系统的元数据池。
  file_layout_t layout = file_layout_t::get_default();
  layout.pool_id = metadata_pool;
  // 先允许写入，再按可恢复的日志格式初始化位置。
  journaler.set_writeable();
  journaler.create(&layout, JOURNAL_FORMAT_RESILIENT);
  // 异步写头，回调重新取得队列锁后发布创建结果。
  journaler.write_head(new LambdaContext([this](int r) {
    std::lock_guard l(lock);
    // 若创建回调收到错误则转只读，Journaler 的底层写头失败另走写错误处理者。
    if (r) {
      _go_readonly(r);
    } else {
      // 创建成功后同时通知直接创建者和打开时排队的等待者。
      recovered = true;
      finish_contexts(g_ceph_context, waiting_for_recovery);
    }
  }));
}

/**
 * The `completion` context will always be called back via a Finisher
 */
// 追加任务并登记安全写入通知，后续对象清理由消费路径独立驱动。
void PurgeQueue::push(const PurgeItem &pi, Context *completion)
{
  dout(4) << "pushing inode " << pi.ino << dendl;
  // 队列锁串行化追加和登记等待者，使回调对应本条记录的末端。
  std::lock_guard l(lock);

  // 已只读时同步返回错误，既不追加也不进入消费循环。
  if (readonly) {
    dout(10) << "cannot push inode: PurgeQueue is readonly" << dendl;
    completion->complete(-EROFS);
    return;
  }

  // Callers should have waited for open() before using us
  // 正常追加依赖创建或恢复路径已经开放日志写入。
  ceph_assert(!journaler.is_readonly());

  bufferlist bl;

  // 先把清理所需字段序列化，调用方随后可释放临时任务。
  encode(pi, bl);
  // 追加会推进写点，此时仍可能只写到日志缓冲。
  journaler.append_entry(bl);
  // 等待安全位置覆盖此次写点，登记本身不强制立即刷写。
  journaler.wait_for_flush(completion);

  // Maybe go ahead and do something with it right away
  // 尝试读取队首积压项，预取也可能驱动未刷数据写出。
  bool could_consume = _consume();
  // 本轮一项都没读到时为持久化通知安排兜底刷写。
  if (!could_consume) {
    // Usually, it is not necessary to explicitly flush here, because the reader
    // will get flushes generated inside Journaler::is_readable.  However,
    // if we remain in a _can_consume()==false state for a long period then
    // we should flush in order to allow MDCache to drop its strays rather
    // than having them wait for purgequeue to progress.
    // 多次追加共用一个事件，避免每项单独定时。
    if (!delayed_flush) {
      delayed_flush = new LambdaContext([this](int r){
            // 定时器持队列锁清空事件槽，再要求日志刷出待写内容。
            delayed_flush = nullptr;
            journaler.flush();
          });

      // 延迟按配置的秒数计算，期间恢复消费可以取消事件。
      timer.add_event_after(
	  g_conf()->mds_purge_queue_busy_flush_period,
          delayed_flush);
    }
  }
}

// 按动作估算应占的对象操作额度，实际请求可能由 Filer 再拆分。
uint32_t PurgeQueue::_calculate_ops(const PurgeItem &item) const
{
  uint32_t ops_required = 0;
  // 目录始终计一个根对象，已分裂时再算全部叶分片。
  if (item.action == PurgeItem::PURGE_DIR) {
    // Directory, count dirfrags to be deleted
    frag_vec_t leaves;
    // 根本身是叶子时不重复枚举。
    if (!item.fragtree.is_leaf(frag_t())) {
      item.fragtree.get_leaves(leaves);
    }
    // One for the root, plus any leaves
    ops_required = 1 + leaves.size();
  } else {
    // File, work out concurrent Filer::purge deletes
    // Account for removing (or zeroing) backtrace
    // 非空范围按条带布局换算对象数，空文件也预留回溯操作。
    const uint64_t num = (item.size > 0) ?
      Striper::get_num_objects(item.layout, item.size) : 1;

    ops_required = num;

    // Account for deletions for old pools
    // 只有完整文件清理会额外处理历史池。
    if (item.action != PurgeItem::TRUNCATE_FILE) {
      ops_required += item.old_pools.size();
    }
  }

  return ops_required;
}

// 用当前已占额度判断能否取下一项，单个大任务可能跨过阈值。
bool PurgeQueue::_can_consume()
{
  // 只读禁止启动任何新任务，包括首项。
  if (readonly) {
    dout(10) << "can't consume: PurgeQueue is readonly" << dendl;
    return false;
  }

  dout(20) << ops_in_flight << "/" << max_purge_ops << " ops, "
           << in_flight.size() << "/" << g_conf()->mds_max_purge_files
           << " files" << dendl;

  // 没有在途项且文件限额非零时允许先取一项，即使操作预算为零。
  if (in_flight.size() == 0 && cct->_conf->mds_max_purge_files > 0) {
    // Always permit consumption if nothing is in flight, so that the ops
    // limit can never be so low as to forbid all progress (unless
    // administrator has deliberately paused purging by setting max
    // purge files to zero).
    return true;
  }

  // 首项之后先检查已经占用的操作额度。
  if (ops_in_flight >= max_purge_ops) {
    dout(20) << "Throttling on op limit " << ops_in_flight << "/"
             << max_purge_ops << dendl;
    return false;
  }

  // 任务数达到上限也暂停，配置为零可禁止首项启动。
  if (in_flight.size() >= cct->_conf->mds_max_purge_files) {
    dout(20) << "Throttling on item limit " << in_flight.size()
             << "/" << cct->_conf->mds_max_purge_files << dendl;
    return false;
  } else {
    // 两种限额均有余量，允许再读一条。
    return true;
  }
}

// 内部失败后停止读写，将错误分送给 rank 和恢复等待者。
void PurgeQueue::_go_readonly(int r)
{
  // 已进入只读时不重复移交同一错误回调。
  if (readonly) return;
  dout(1) << "going readonly because internal IO failed: " << strerror(-r) << dendl;
  // 先封住后续入口，再把错误通知排入完成线程。
  readonly = true;
  finisher.queue(on_error, r);
  // 交出回调所有权，析构时不再释放它。
  on_error = nullptr;
  // 同步关闭日志写入，并以原始错误结束已有的恢复等待。
  journaler.set_readonly();
  finish_contexts(g_ceph_context, waiting_for_recovery, r);
}

// 在限额允许时循环取完整记录，读取不足时让异步通知接续。
bool PurgeQueue::_consume()
{
  // 调用者持有队列锁，读点和在途登记不能被另一消费者拆开。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  // 记录本轮是否曾获得可读条目，供追加路径决定延迟刷写。
  bool could_consume = false;
  // 每派发一项都按更新后的占用重算准入条件。
  while(_can_consume()) {

    // 恢复读取时由预取推动刷写，撤销此前的定时事件。
    if (delayed_flush) {
      // We are now going to read from the journal, so any proactive
      // flush is no longer necessary.  This is not functionally necessary
      // but it can avoid generating extra fragmented flush IOs.
      // 与定时器共用队列锁，取消后立即清空事件指针。
      timer.cancel_event(delayed_flush);
      delayed_flush = nullptr;
    }

    // 上一轮异步读取可能已失败，先检查再继续访问日志。
    if (int r = journaler.get_error()) {
      derr << "Error " << r << " recovering write_pos" << dendl;
      // 保留此前是否读到过条目的结果，同时停止新消费。
      _go_readonly(r);
      return could_consume;
    }

    // 读取不足一条时注册通知，避免在锁内轮询。
    if (!journaler.is_readable()) {
      dout(10) << " not readable right now" << dendl;
      // Because we are the writer and the reader of the journal
      // via the same Journaler instance, we never need to reread_head
      // 整个日志只挂一个可读等待者，多次追加复用它。
      if (!journaler.have_waiter()) {
        journaler.wait_for_readable(new LambdaContext([this](int r) {
          // 通知返回时重新取得队列锁并重新检查额度。
          std::lock_guard l(lock);
          // 成功只表示可以重新尝试读取。
          if (r == 0) {
            _consume();
          } else if (r != -EAGAIN) {
            // 暂时不可用时不转只读，其他错误交给统一失败路径。
            _go_readonly(r);
          }
        }));
      }

      return could_consume;
    }

    // 此标记在解码和对象操作之前置位，不能表示执行成功。
    could_consume = true;
    // The journaler is readable: consume an entry
    bufferlist bl;
    // 读出一条后读点指向该条末端，后面用作在途键。
    bool readable = journaler.try_read_entry(bl);
    ceph_assert(readable);  // we checked earlier

    dout(20) << " decoding entry" << dendl;
    PurgeItem item;
    auto q = bl.cbegin();
    try {
      // 从日志载荷还原任务，后续调度无需查找缓存 inode。
      decode(item, q);
    } catch (const buffer::error &err) {
      derr << "Decode error at read_pos=0x" << std::hex
           << journaler.get_read_pos() << dendl;
      // 此处传入正值 EIO，转只读后没有提前返回，仍会走到下方派发。
      _go_readonly(EIO);
    }
    dout(20) << " executing item (" << item.ino << ")" << dendl;
    // 传入读取后的字节位置，使乱序回调能找到原任务。
    _execute_item(item, journaler.get_read_pos());
  }

  dout(10) << " cannot consume right now" << dendl;

  return could_consume;
}

// 让完成线程接管整组操作，避免持队列锁直接发出对象请求。
class C_IO_PurgeItem_Commit : public Context {
public:
  // 通过移动接收操作列表，消费循环返回后仍可提交。
  C_IO_PurgeItem_Commit(PurgeQueue *pq, std::vector<PurgeItemCommitOp> ops, uint64_t expire_to)
    : purge_queue(pq), ops_vec(std::move(ops)), expire_to(expire_to) {
  }

  // 执行时把调度结果和条目末端一起交给队列。
  void finish(int r) override {
    purge_queue->_commit_ops(r, ops_vec, expire_to);
  }

private:
  // 队列负责实际提交和最终归还额度。
  PurgeQueue *purge_queue;
  // 持有本次派发所需的所有参数副本。
  std::vector<PurgeItemCommitOp> ops_vec;
  // 对应在途表中该任务的结束字节位置。
  uint64_t expire_to;
};

// 将一个日志任务拆成异步对象操作，等全部子回调汇合后再收尾。
void PurgeQueue::_commit_ops(int r, const std::vector<PurgeItemCommitOp>& ops_vec, uint64_t expire_to)
{
  // 调度失败时仅记录并返回，此分支未移除在途项。
  if (r < 0) {
    derr << " r = " << r << dendl;
    return;
  }

  // 目录分片删除使用空快照上下文。
  SnapContext nullsnapc;
  // 为同一条记录下的所有操作建立一个汇合点。
  C_GatherBuilder gather(cct);

  // 逐项构造请求，每个真正提交的操作都分配子回调。
  for (auto &op : ops_vec) {
    dout(10) << op.item.get_type_str() << dendl;
    // 范围操作默认从零号对象覆盖整个文件。
    if (op.type == PurgeItemCommitOp::PURGE_OP_RANGE) {
      uint64_t first_obj = 0, num_obj = 0;
      // 根据记录中的布局和字节上界求对象总数。
      uint64_t num = Striper::get_num_objects(op.item.layout, op.item.size);
      num_obj = num;

      // 截断需保留回溯对象，区间从一号开始。
      if (op.item.action == PurgeItem::TRUNCATE_FILE) {
        first_obj = 1;
        // 只有零号对象时无需范围删除，仍会执行独立的清零操作。
        if (num > 1)
          num_obj = num - 1;
        else
          continue;
      }

      // 把起始对象号和对象个数交给 Filer，由其分批删除并汇报结果。
      filer.purge_range(op.item.ino, &op.item.layout, op.item.snapc,
                        first_obj, num_obj, ceph::real_clock::now(), op.flags,
                        gather.new_sub());
    } else if (op.type == PurgeItemCommitOp::PURGE_OP_REMOVE) {
      // 单对象操作直接使用派发时保存的名字和池定位器。
      if (op.item.action == PurgeItem::PURGE_DIR) {
        // 目录对象位于元数据池，删除时不带文件快照序列。
        objecter->remove(op.oid, op.oloc, nullsnapc,
                         ceph::real_clock::now(), op.flags,
                         gather.new_sub());
      } else {
        // 文件回溯对象沿用记录中的快照上下文，包括历史池目标。
        objecter->remove(op.oid, op.oloc, op.item.snapc,
                         ceph::real_clock::now(), op.flags,
                         gather.new_sub());
      }
    } else if (op.type == PurgeItemCommitOp::PURGE_OP_ZERO) {
      // 截断清零一个对象大小的逻辑区间，末尾真值要求 Filer 保留零号对象。
      filer.zero(op.item.ino, &op.item.layout, op.item.snapc,
                 0, op.item.layout.object_size, ceph::real_clock::now(), 0, true,
                 gather.new_sub());
    } else {
      derr << "Invalid purge op: " << op.type << dendl;
      // 未知操作无法建立有效的完成条件，直接中止。
      ceph_abort();
    }
  }

  // 合法任务至少发出一个操作，否则没有子回调驱动完成。
  ceph_assert(gather.has_subs());

  // 汇合结果先转到队列完成线程，避免在对象回调栈内接续取队。
  gather.set_finisher(new C_OnFinisher(
	              new LambdaContext([this, expire_to](int r) {
    // 重新持锁后才能修改在途表、过期点及消费额度。
    std::lock_guard l(lock);

    // 被列入阻止名单时移交错误通知，保留本项且不推进过期点。
    if (r == -EBLOCKLISTED) {
      finisher.queue(on_error, r);
      // 通知已交给完成线程，清空队列持有的指针。
      on_error = nullptr;
      return;
    }

    // 除上述错误外均按完成记账，此处没有对其他负值重试。
    _execute_item_complete(expire_to);
    // 释放额度后立即补充任务，再判断是否仍有在途操作。
    _consume();

    // Have we gone idle?  If so, do an extra write_head now instead of
    // waiting for next flush after journaler_write_head_interval.
    // Also do this periodically even if not idle, so that the persisted
    // expire_pos doesn't fall too far behind our progress when consuming
    // a very long queue.
    // 可写且已空闲或达到写头间隔时，将过期进度异步写回日志头。
    if (!readonly &&
        (in_flight.empty() || journaler.write_head_needed())) {
      // 异步写头保存过期点和安全写点，重启仍以已提交的头为准。
      journaler.write_head(nullptr);
    }
  }), &finisher));

  // 所有子操作和最终回调均已注册，此时允许触发汇合。
  gather.activate();
}

// 先预占本项额度，再按动作构造能独立执行的操作列表。
void PurgeQueue::_execute_item(
    const PurgeItem &item,
    uint64_t expire_to)
{
  // 取队和登记在途任务共用队列锁，防止另一回调越过本项。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  // 以日志末端为键，同一 inode 的不同任务也能分别收尾。
  in_flight[expire_to] = item;
  logger->set(l_pq_executing, in_flight.size());
  files_high_water = std::max<uint64_t>(files_high_water,
                              in_flight.size());
  logger->set(l_pq_executing_high_water, files_high_water);
  // 按任务内容估算额度，在实际提交之前就计入限流。
  auto ops = _calculate_ops(item);
  ops_in_flight += ops;
  logger->set(l_pq_executing_ops, ops_in_flight);
  ops_high_water = std::max(ops_high_water, ops_in_flight);
  logger->set(l_pq_executing_ops_high_water, ops_high_water);

  // 操作列表按值携带对象参数，离开当前作用域后仍有效。
  std::vector<PurgeItemCommitOp> ops_vec;
  auto submit_ops = [&]() {
    // 把列表及末端位置一起移交完成线程，本次调用无需等待对象结果。
    finisher.queue(new C_IO_PurgeItem_Commit(this, std::move(ops_vec), expire_to));
  };

  // 完整文件清理既覆盖数据范围，也要处理范围之外的回溯对象。
  if (item.action == PurgeItem::PURGE_FILE) {
    // 零长度时不发范围删除，后面仍会补删回溯对象。
    if (item.size > 0) {
      uint64_t num = Striper::get_num_objects(item.layout, item.size);
      dout(10) << " 0~" << item.size << " objects 0~" << num
               << " snapc " << item.snapc << " on " << item.ino << dendl;
      // 记录范围操作，实际提交时再由布局确定删除对象数。
      ops_vec.emplace_back(item, PurgeItemCommitOp::PURGE_OP_RANGE, 0);
    }

    // remove the backtrace object if it was not purged
    // 回溯对象按 inode 和根分片命名。
    object_t oid = CInode::get_object_name(item.ino, frag_t(), "");
    // 没有范围操作或数据另用命名空间时，范围删除覆盖不到默认命名空间的回溯对象。
    if (ops_vec.empty() || !item.layout.pool_ns.empty()) {
      // 只指定当前池号，定位默认命名空间。
      object_locator_t oloc(item.layout.pool_id);
      dout(10) << " remove backtrace object " << oid
               << " pool " << oloc.pool << " snapc " << item.snapc << dendl;
      // 把补删操作纳入同一条任务的完成条件。
      ops_vec.emplace_back(item, PurgeItemCommitOp::PURGE_OP_REMOVE, 0, oid, oloc);
    }

    // remove old backtrace objects
    // 历史池可能仍留有回溯，逐池安排同名对象删除。
    for (const auto &p : item.old_pools) {
      object_locator_t oloc(p);
      dout(10) << " remove backtrace object " << oid
               << " old pool " << p << " snapc " << item.snapc << dendl;
      ops_vec.emplace_back(item, PurgeItemCommitOp::PURGE_OP_REMOVE, 0, oid, oloc);
    }
  } else if (item.action == PurgeItem::PURGE_DIR) {
    // 目录清理使用元数据池，与文件数据布局无关。
    object_locator_t oloc(metadata_pool);
    frag_vec_t leaves;
    // 已分裂的目录要枚举每个叶分片。
    if (!item.fragtree.is_leaf(frag_t()))
      item.fragtree.get_leaves(leaves);
    // 无论是否分裂都追加根对象，未分裂时只删这一项。
    leaves.push_back(frag_t());
    // 逐个把分片标识转换为对象名并登记单对象删除。
    for (const auto &leaf : leaves) {
      object_t oid = CInode::get_object_name(item.ino, leaf, "");
      dout(10) << " remove dirfrag " << oid << dendl;
      ops_vec.emplace_back(item, PurgeItemCommitOp::PURGE_OP_REMOVE, 0, oid, oloc);
    }
  } else if (item.action == PurgeItem::TRUNCATE_FILE) {
    // 截断保留文件本身及其回溯，只处理当前布局的数据。
    const uint64_t num = Striper::get_num_objects(item.layout, item.size);
    dout(10) << " 0~" << item.size << " objects 0~" << num
	     << " snapc " << item.snapc << " on " << item.ino << dendl;

    // keep backtrace object
    // 有后续对象时才安排跳过首对象的范围删除。
    if (num > 1) {
      ops_vec.emplace_back(item, PurgeItemCommitOp::PURGE_OP_RANGE, 0);
    }
    // 即使没有后续对象，也要清零起始区间。
    ops_vec.emplace_back(item, PurgeItemCommitOp::PURGE_OP_ZERO, 0);
  } else {
    derr << "Invalid item (action=" << item.action << ") in purge queue, "
            "dropping it" << dendl;
    // 未识别的动作不发请求，先退回预占的操作数。
    ops_in_flight -= ops;
    logger->set(l_pq_executing_ops, ops_in_flight);
    ops_high_water = std::max(ops_high_water, ops_in_flight);
    logger->set(l_pq_executing_ops_high_water, ops_high_water);
    // 移除临时在途记录，此分支没有调用正常的过期推进路径。
    in_flight.erase(expire_to);
    logger->set(l_pq_executing, in_flight.size());
    files_high_water = std::max<uint64_t>(files_high_water,
                                in_flight.size());
    logger->set(l_pq_executing_high_water, files_high_water);
    return;
  }

  // 所有操作组装完毕后只移交一次。
  submit_ops();
}

// 乱序完成可立即释放额度，日志过期位置只能越过已连续完成的前缀。
void PurgeQueue::_execute_item_complete(
    uint64_t expire_to)
{
  // 与读取和登记使用同一把锁，保证比较期间最早在途项不变。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));
  dout(10) << "complete at 0x" << std::hex << expire_to << std::dec << dendl;
  // 同一条目的汇合回调只能收尾一次。
  ceph_assert(in_flight.count(expire_to) == 1);

  auto iter = in_flight.find(expire_to);
  ceph_assert(iter != in_flight.end());
  // 只有最早在途项完成时，才可能填补当前过期点之后的缺口。
  if (iter == in_flight.begin()) {
    // 先把本条末端作为可推进的候选位置。
    uint64_t pos = expire_to;
    // 已经乱序完成的后续条目可能与本项连成一段。
    if (!pending_expire.empty()) {
      auto n = iter;
      // 找到下一条尚未完成的任务，作为本轮不能跨越的边界。
      ++n;
      // 已无其他在途任务时，所有暂存的完成位置都可合并。
      if (n == in_flight.end()) {
	// 取最大末端并清空已纳入过期范围的暂存项。
	pos = *pending_expire.rbegin();
	pending_expire.clear();
      } else {
	// 仍有在途项时，从最小的乱序完成位置开始检查。
	auto p = pending_expire.begin();
	do {
	  // 到达下一个未完成项就停止，更远的完成位置留待以后合并。
	  if (*p >= n->first)
	    break;
	  // 每纳入一个连续位置就从集合移除，并将候选末端后移。
	  pos = *p;
	  pending_expire.erase(p++);
	} while (p != pending_expire.end());
      }
    }
    dout(10) << "expiring to 0x" << std::hex << pos << std::dec << dendl;
    // 更新内存过期点，持久化由后续日志头写入负责。
    journaler.set_expire_pos(pos);
  } else {
    // This is completely fine, we're not supposed to purge files in
    // order when doing them in parallel.
    dout(10) << "non-sequential completion, not expiring anything" << dendl;
    // 本项前面仍有缺口，仅保存已完成的末端，不改变过期点。
    pending_expire.insert(expire_to);
  }

  // 用原任务重新计算占用，乱序完成也可以立即归还操作额度。
  auto executed_ops = _calculate_ops(iter->second);
  ops_in_flight -= executed_ops;
  logger->set(l_pq_executing_ops, ops_in_flight);
  ops_high_water = std::max(ops_high_water, ops_in_flight);
  logger->set(l_pq_executing_ops_high_water, ops_high_water);

  dout(10) << "completed item for ino " << iter->second.ino << dendl;

  // 释放任务名额后，调用方可继续从日志取新条目。
  in_flight.erase(iter);
  logger->set(l_pq_executing, in_flight.size());
  files_high_water = std::max<uint64_t>(files_high_water,
                              in_flight.size());
  logger->set(l_pq_executing_high_water, files_high_water);
  dout(10) << "in_flight.size() now " << in_flight.size() << dendl;

  // 读取同一轮收尾后的三个字节位置以估算积压。
  uint64_t write_pos = journaler.get_write_pos(); 
  uint64_t read_pos = journaler.get_read_pos(); 
  uint64_t expire_pos = journaler.get_expire_pos(); 
  // 有在途项时从过期点估算，否则只统计读点之后的字节。
  uint64_t item_num = (write_pos - (in_flight.size() ? expire_pos : read_pos)) 
		      / purge_item_journal_size;
  dout(10) << "left purge items in journal: " << item_num 
    << " (purge_item_journal_size/write_pos/read_pos/expire_pos) now at " 
    << "(" << purge_item_journal_size << "/" << write_pos << "/" << read_pos 
    << "/" << expire_pos << ")" << dendl;

  logger->set(l_pq_item_in_journal, item_num);
  logger->inc(l_pq_executed_ops, executed_ops);
  logger->inc(l_pq_executed);
}

// 按当前文件系统的数据池规模为本 rank 分摊操作预算。
void PurgeQueue::update_op_limit(const MDSMap &mds_map)
{
  // 与消费端共用锁，避免读取重算中的限额。
  std::lock_guard l(lock);

  // 只读队列不会启动新操作，无需更新额度。
  if (readonly) {
    dout(10) << "skipping; PurgeQueue is readonly" << dendl;
    return;
  }

  uint64_t pg_count = 0;
  // 在同一份 OSDMap 视图下统计各数据池的 PG。
  objecter->with_osdmap([&](const OSDMap& o) {
    // Number of PGs across all data pools
    const std::vector<int64_t> &data_pools = mds_map.get_data_pools();
    // 只遍历 MDSMap 为此文件系统列出的数据池。
    for (const auto dp : data_pools) {
      // 两份映射可能尚未同步，缺失的池本轮不计入。
      if (o.get_pg_pool(dp) == NULL) {
        // It is possible that we have an older OSDMap than MDSMap,
        // because we don't start watching every OSDMap until after
        // MDSRank is initialized
        dout(4) << " data pool " << dp << " not found in OSDMap" << dendl;
        continue;
      }
      // 累加各可见数据池的 PG 数。
      pg_count += o.get_pg_num(dp);
    }
  });

  // Work out a limit based on n_pgs / n_mdss, multiplied by the user's
  // preference for how many ops per PG
  // 先按最大 MDS 数均分，再乘每个 PG 的操作额度并截成整数。
  max_purge_ops = uint64_t(((double)pg_count / (double)mds_map.get_max_mds()) *
			   cct->_conf->mds_max_purge_ops_per_pg);

  // User may also specify a hard limit, apply this if so.
  // 配置的全局上限为零时跳过封顶，保留动态计算结果。
  if (cct->_conf->mds_max_purge_ops) {
    max_purge_ops = std::min(max_purge_ops, cct->_conf->mds_max_purge_ops);
  }
}

// 响应限流配置更新，区分预算重算和无在途任务时的重新启动。
void PurgeQueue::handle_conf_change(const std::set<std::string>& changed, const MDSMap& mds_map)
{
  // 任一操作额度参数变化都优先走重算分支。
  if (changed.count("mds_max_purge_ops")
      || changed.count("mds_max_purge_ops_per_pg")) {
    update_op_limit(mds_map);
  } else if (changed.count("mds_max_purge_files")) {
    // 仅走到文件上限分支时才持锁检查是否需要主动唤醒。
    std::lock_guard l(lock);
    // 没有在途回调可以接力时，主动安排一次消费尝试。
    if (in_flight.empty()) {
      // We might have gone from zero to a finite limit, so
      // might need to kick off consume.
      dout(4) << "maybe start work again (max_purge_files="
              << g_conf()->mds_max_purge_files << dendl;
      finisher.queue(new LambdaContext([this](int r){
        // 异步执行时重新持锁，按当时的限额判断是否可取队。
        std::lock_guard l(lock);
        _consume();
      }));
    }
  }
}

// 停机调用方反复查询排空情况，返回假时才填写进度输出。
bool PurgeQueue::drain(
    uint64_t *progress,
    uint64_t *progress_total,
    size_t *in_flight_count
    )
{
  // 在锁内一起检查未读字节和在途表，避免遗漏刚取出的任务。
  std::lock_guard l(lock);

  // 只读时直接允许停机流程继续，不能据此断定积压为零。
  if (readonly) {
    dout(10) << "skipping drain; PurgeQueue is readonly" << dendl;
    return true;
  }

  // 可写路径要求调用方提供三个有效输出地址。
  ceph_assert(progress != nullptr);
  ceph_assert(progress_total != nullptr);
  ceph_assert(in_flight_count != nullptr);

  // 读点追上写点且没有已派发任务才算正常排空。
  const bool done = in_flight.empty() && (
      journaler.get_read_pos() == journaler.get_write_pos());
  if (done) {
    return true;
  }

  // 未读字节不包含已经取出但尚未完成的对象任务。
  const uint64_t bytes_remaining = journaler.get_write_pos()
                                   - journaler.get_read_pos();

  // 首次进入排空阶段才调整操作预算。
  if (!draining) {
    // Start of draining: remember how much there was outstanding at
    // this point so that we can give a progress percentage later
    draining = true;

    // Life the op throttle as this daemon now has nothing to do but
    // drain the purge queue, so do it as fast as we can.
    // 把操作限额设为固定值，文件数限制仍由取队条件检查。
    max_purge_ops = 0xffff;
  }

  // 若期间有新追加，进度总量随观察到的最大积压增长。
  drain_initial = std::max(bytes_remaining, drain_initial);

  // 已读字节可能已达总量，调用方还要单独观察在途任务数。
  *progress = drain_initial - bytes_remaining;
  *progress_total = drain_initial;
  *in_flight_count = in_flight.size();

  return false;
}

std::string_view PurgeItem::get_type_str() const
{
  switch(action) {
  case PurgeItem::NONE: return "NONE";
  case PurgeItem::PURGE_FILE: return "PURGE_FILE";
  case PurgeItem::PURGE_DIR: return "PURGE_DIR";
  case PurgeItem::TRUNCATE_FILE: return "TRUNCATE_FILE";
  default:
    return "UNKNOWN";
  }
}
