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

#ifndef PURGE_QUEUE_H_
#define PURGE_QUEUE_H_

#include "common/Finisher.h"
#include "common/snap_types.h" // for class SnapContext
#include "common/Timer.h" // for SafeTimer
#include "include/cephfs/types.h" // for mds_rank_t
#include "osdc/Journaler.h"
#include "include/frag.h"

#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace ceph { class Formatter; }
class MDSMap;

/**
 * Descriptor of the work associated with purging a file.  We record
 * the minimal amount of information from the inode such as the size
 * and layout: all other un-needed inode metadata (times, permissions, etc)
 * has been discarded.
 */
// 把执行清理所需的信息按值写入队列，消费时无需重新查找缓存 inode。
class PurgeItem
{
public:
  // 动作值按单字节写入日志，解码后决定对象操作组合。
  enum Action : uint8_t {
    // 空操作占位，执行分支不会为其派发对象请求。
    NONE = 0,
    // 删除文件数据以及当前池和历史池中的回溯对象。
    PURGE_FILE = 1,
    // 只清理当前版本的数据，保留首对象用于回溯。
    TRUNCATE_FILE,
    // 按目录分片树清理元数据池中的对象。
    PURGE_DIR
  };

  // 默认项没有目标，生产者在入队前填充动作和定位字段。
  PurgeItem() {}

  // 写出可脱离 MDS 缓存执行的任务描述。
  void encode(bufferlist &bl) const;
  // 按记录版本解析，并兼容两种旧版字段排列。
  void decode(bufferlist::const_iterator &p);

  static Action str_to_type(std::string_view str) {
    return PurgeItem::actions.at(std::string(str));
  }

  void dump(Formatter *f) const;
  static std::list<PurgeItem> generate_test_instances();

  std::string_view get_type_str() const;

  // 记录创建清理任务的时刻，不代表对象完成时间。
  utime_t stamp;
  //None PurgeItem serves as NoOp for splicing out journal entries;
  //so there has to be a "pad_size" to specify the size of journal
  //space to be spliced.
  // 需要补齐的字节数，普通任务不填充。
  uint32_t pad_size = 0;
  // 解码所得动作同时决定限流估算和实际提交路径。
  Action action = NONE;
  // 文件对象和目录分片对象共用的 inode 号。
  inodeno_t ino = 0;
  // 可能存在数据的逻辑字节上界，可超过当前文件长度。
  uint64_t size = 0;
  // 用条带参数、池号和命名空间将逻辑范围映射到对象。
  file_layout_t layout;
  // 文件曾用过的其他数据池，逐池补删回溯对象。
  std::vector<int64_t> old_pools;
  // 文件写操作沿用入队时的快照上下文。
  SnapContext snapc;
  // 删除目录时据此枚举叶分片，根分片另行补入。
  fragtree_t fragtree;
private:
  static const std::map<std::string, PurgeItem::Action> actions;
};
WRITE_CLASS_ENCODER(PurgeItem)

enum {
  l_pq_first = 3500,

  // How many items have been finished by PurgeQueue
  l_pq_executing_ops,
  l_pq_executing_ops_high_water,
  l_pq_executing,
  l_pq_executing_high_water,
  l_pq_executed_ops,
  l_pq_executed,
  l_pq_item_in_journal,
  l_pq_last
};

// 为完成线程保存一个待发操作及其独立的任务副本。
struct PurgeItemCommitOp {
public:
  // 同一任务可拆出多种操作，最终共用一次汇合回调。
  enum PurgeType : uint8_t {
    // 按对象编号连续删除，截断时跳过零号对象。
    PURGE_OP_RANGE = 0,
    // 按显式对象名和池定位器删除单个对象。
    PURGE_OP_REMOVE = 1,
    // 通过文件布局清零起始区间，保留零号对象。
    PURGE_OP_ZERO
  };

  // 范围删除和清零只需任务中的文件布局。
  PurgeItemCommitOp(PurgeItem _item, PurgeType _type, int _flags)
    : item(_item), type(_type), flags(_flags) {}

  // 单对象删除还需保存显式目标，可能位于历史池。
  PurgeItemCommitOp(PurgeItem _item, PurgeType _type, int _flags,
                    object_t _oid, object_locator_t _oloc)
    : item(_item), type(_type), flags(_flags), oid(_oid), oloc(_oloc) {}

  // 按值保存任务，脱离消费循环里的临时变量。
  PurgeItem item;
  // 指定提交给 Filer 或 Objecter 的操作种类。
  PurgeType type;
  // 范围与单对象删除传给对象层的标志。
  int flags;
  // 单对象删除要使用的对象名。
  object_t oid;
  // 指定该对象所在池，独立于当前文件布局。
  object_locator_t oloc;
};

/**
 * A persistent queue of PurgeItems.  This class both writes and reads
 * to the queue.  There is one of these per MDS rank.
 *
 * Note that this class does not take a reference to MDSRank: we are
 * independent of all the metadata structures and do not need to
 * take mds_lock for anything.
 */
// 每个 rank 有独立清理日志，队列锁保护调度和进度，元数据回调另取 MDS 主锁。
class PurgeQueue
{
public:
  // 借用对象访问器，在元数据池按 rank 定位队列并接收错误回调。
  PurgeQueue(
      CephContext *cct_,
      mds_rank_t rank_,
      const int64_t metadata_pool_,
      Objecter *objecter_,
      Context *on_error);
  // 释放尚未移交的错误回调，后台设施另由 shutdown 停止。
  ~PurgeQueue();

  // 安装计数器后启动完成线程和刷写定时器。
  void init();
  // 恢复后允许处理积压记录，并初始化积压估算所用的单项长度。
  void activate();
  // 停止日志、定时器和完成线程，排空进度由调用方另行检查。
  void shutdown();

  void create_logger();

  // Write an empty queue, use this during MDS rank creation
  // 建立新队列并等待日志头写入，允许不传回调。
  void create(Context *completion);

  // Read the Journaler header for an existing queue and start consuming
  // 打开已有队列，缺失时创建，必要时扫描不完整的日志尾。
  void open(Context *completion);

  // 已就绪时立即完成，否则等待创建或恢复结果。
  void wait_for_recovery(Context *c);

  // Submit one entry to the work queue.  Call back when it is persisted
  // to the queue (there is no callback for when it is executed)
  // 成功回调确认任务已安全写入队列，实际对象操作独立完成。
  void push(const PurgeItem &pi, Context *completion);

  // 在完成线程发出一个任务的对象请求，用条目末端偏移关联收尾。
  void _commit_ops(int r, const std::vector<PurgeItemCommitOp>& ops_vec, uint64_t expire_to);

  // If the on-disk queue is empty and we are not currently processing
  // anything.
  // 空闲判据同时涉及未读日志和已经取出但仍在执行的任务。
  bool is_idle() const;

  /**
   * Signal to the PurgeQueue that you would like it to hurry up and
   * finish consuming everything in the queue.  Provides progress
   * feedback.
   *
   * @param progress: bytes consumed since we started draining
   * @param progress_total: max bytes that were outstanding during purge
   * @param in_flight_count: number of file purges currently in flight
   *
   * @returns true if drain is complete
   */
  // 停机时轮询排空，未结束时输出字节进度与在途任务数。
  bool drain(
    uint64_t *progress,
    uint64_t *progress_total,
    size_t *in_flight_count);

  // 按数据池的 PG 数和最大 rank 数更新本队列的操作预算。
  void update_op_limit(const MDSMap &mds_map);

  // 接收变更键集合，重算预算或尝试唤醒停顿的消费端。
  void handle_conf_change(const std::set<std::string>& changed, const MDSMap& mds_map);

private:
  // 估算一项任务占用的对象操作额度，收尾时用相同算法归还。
  uint32_t _calculate_ops(const PurgeItem &item) const;

  // 根据只读状态和已有负载判断能否再取一项。
  bool _can_consume();

  // recover the journal write_pos (drop any partial written entry)
  // 扫描旧日志头之后的尾部，确认完整边界后恢复正常读点。
  void _recover();

  /**
   * @return true if we were in a position to try and consume something:
   *         does not mean we necessarily did.
   */
  // 读取并派发可用条目，返回值供追加方决定是否安排延迟刷写。
  bool _consume();

  // 登记在途任务，把操作列表移交完成线程。
  void _execute_item(const PurgeItem &item, uint64_t expire_to);
  // 收回任务额度，只推进无在途缺口的过期位置。
  void _execute_item_complete(uint64_t expire_to);

  // 进入只读状态，通知错误处理者和仍在等待恢复的调用方。
  void _go_readonly(int r);

  // 上下文提供限流配置和异步汇合所需的运行环境。
  CephContext *cct;
  // 决定清理日志使用的专用 inode 号。
  const mds_rank_t rank;
  // 串行化追加、读取、计时器和完成回调对队列状态的修改。
  ceph::mutex lock = ceph::make_mutex("PurgeQueue");
  // 内部错误后阻止继续追加和取新任务。
  bool readonly = false;

  // 队列日志及目录分片对象所在的池号。
  int64_t metadata_pool;

  // Don't use the MDSDaemon's Finisher and Timer, because this class
  // operates outside of MDSDaemon::mds_lock
  // 独立线程接收日志通知并在队列临界区外提交对象操作。
  Finisher finisher;
  // 与队列共用锁，协调延迟刷写的触发和取消。
  SafeTimer timer;
  // 按条带布局执行范围删除和清零。
  Filer filer;
  // 借用 rank 的对象访问器发送单对象删除并读取池信息。
  Objecter *objecter;
  // 队列拥有计数器，初始化前由 rank 调用创建接口。
  std::unique_ptr<PerfCounters> logger;

  // 独立记录清理任务和过期位置，与 MDLog 的段进度分开。
  Journaler journaler;

  // 一次性错误通知，交给完成线程后清空本地指针。
  Context *on_error;

  // Map of Journaler offset to PurgeItem
  // 按条目结束字节位置排序，首项限定当前可以过期的范围。
  std::map<uint64_t, PurgeItem> in_flight;

  // 保存越过未完成前项而先完成的记录末端。
  std::set<uint64_t> pending_expire;

  // Throttled allowances
  // 所有在途任务的估算操作数之和。
  uint64_t ops_in_flight = 0;

  // Dynamic op limit per MDS based on PG count
  // 取下一项前检查的操作阈值，空队列有首项例外。
  uint64_t max_purge_ops = 0;

  // How many bytes were remaining when drain() was first called,
  // used for indicating progress.
  // 排空期间观察到的最大未读字节数，追加可使其增大。
  uint64_t drain_initial = 0;

  // Has drain() ever been called on this instance?
  // 标识是否已为排空调整过操作限额。
  bool draining = false;

  // Do we currently have a flush timer event waiting?
  // 至多保留一个定时刷写事件，触发或取消后清空。
  Context *delayed_flush = nullptr;

  // 表示日志已完成创建或恢复，不要求积压任务执行完毕。
  bool recovered = false;
  // 暂存尚未收到恢复结果的回调，由成功或只读路径统一完成。
  std::vector<Context*> waiting_for_recovery;

  // 默认任务编码加日志封装的字节数，仅用于估算剩余项数。
  size_t purge_item_journal_size;

  // 记录并发估算操作数的峰值。
  uint64_t ops_high_water = 0;
  // 记录并发任务数的峰值，目录任务也计入。
  uint64_t files_high_water = 0;
};
#endif
