// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/intrusive_ptr.hpp>
#include <seastar/core/future.hh>
#include <seastar/core/weak_ptr.hh>
#include "messages/MOSDPGPCT.h"
#include "include/buffer_fwd.h"
#include "osd/osd_types.h"

#include "acked_peers.h"
#include "pg_backend.h"

namespace crimson::osd {
class ShardServices;
class PG;

// 每个复制池 PG 用此后端读本地副本并汇集写事务的提交确认。
class ReplicatedBackend : public PGBackend
{
public:
  // 延续执行前检查 PG 停止和区间变更。
  using interruptor = ::crimson::interruptible::interruptor<
    ::crimson::osd::IOInterruptCondition>;
  // 返回值带着同一中断条件跨越异步等待。
  template <typename T = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, T>;
  // 绑定本地副本身份、集合及 PG 所选的存储实例。
  ReplicatedBackend(pg_t pgid, pg_shard_t whoami,
		    crimson::osd::PG& pg,
		    CollectionRef coll,
		    crimson::osd::ShardServices& shard_services,
		    DoutPrefixProvider &dpp);
  // 由 PG 转交通过时效检查的复制回复。
  void got_rep_op_reply(const MOSDRepOpReply& reply) final;
  // 用关闭异常结束调用时仍登记在表中的等待。
  seastar::future<> stop() final;
  // 成员变化时结束旧批次，异常携带本机是否仍为主的信息。
  void on_actingset_changed(bool same_primary) final;
  // 向上层声明复制池支持自动修复。
  bool auto_repair_supported() const final { return true; }

  // 从本地集合取指定对象的扩展属性并保留存储错误类型。
  PGBackend::get_attr_ierrorator::future<ceph::bufferlist> getxattr(
    const hobject_t& soid,
    std::string&& key) const final;

private:
  // 复制池可直接读取请求的字节范围，无需重组纠删码条带。
  ll_read_ierrorator::future<ceph::bufferlist>
  _read(const hobject_t& hoid,
        uint64_t object_size,
        uint64_t off,
        uint64_t len,
        uint32_t flags) final;
  // 返回发送和全部提交两个完成点，供对象流水线分阶段等待。
  rep_op_fut_t submit_transaction(
    const std::set<pg_shard_t> &pg_shards,
    crimson::osd::ObjectContextRef&& obc,
    crimson::osd::ObjectContextRef&& new_clone,
    crimson::osd::ObjectContextRef&& rollback_to,
    crimson::osd::ObjectContextRef&& head_obc,
    ceph::os::Transaction&& txn,
    osd_op_params_t&& osd_op_p,
    epoch_t min_epoch, epoch_t max_epoch,
    std::vector<pg_log_entry_t>&& log_entries,
    const PGLog &pg_log) final;
  // 同一逻辑 PG 发往不同副本时再配上目标分片号。
  const pg_t pgid;
  // 每笔事务独立计数，本地存储回调通过弱引用观察记录是否仍在。
  class pending_on_t : public seastar::weakly_referencable<pending_on_t> {
  public:
    // 登记时冻结写版本和当时的完整版本，避免回调读到后续写的进度。
    pending_on_t(
      size_t pending,
      const eversion_t& at_version,
      const eversion_t& last_complete)
      : pending{static_cast<unsigned>(pending)},
	at_version(at_version),
	last_complete(last_complete)
    {}
    // 初值取 acting_recovery_backfill 的成员数，本地提交和各远端回复各占一份。
    unsigned pending;
    // The order of pending_txns' at_version must be the same as their
    // corresponding ceph_tid_t, as we rely on this condition for checking
    // whether a client request is already completed. To put it another
    // way, client requests at_version must be updated synchorously/simultaneously
    // with ceph_tid_t.
    // 用写版本查找重复请求对应的在途事务。
    const eversion_t at_version;
    // 保留提交前的完整进度，供最后一个确认者调用 complete_write。
    const eversion_t last_complete;
    // 每次发送前登记目标，回包只更新版本，表长不能表示尚缺的确认数。
    crimson::osd::acked_peers_t acked_peers;
    // 原请求和重发请求可共同等待同一次提交或中断。
    seastar::shared_promise<> all_committed;
  };
  // 以事务号排序，使版本查找能从最早的在途写开始。
  using pending_transactions_t = std::map<ceph_tid_t, pending_on_t>;
  // 由本 PG 的提交、回包和区间清理路径共同维护。
  pending_transactions_t pending_trans;
  // 借用所属 PG 更新日志进度、巡检和回填状态。
  crimson::osd::PG& pg;

  // 为单个远端构造复制消息，空事务仍会携带日志。
  MURef<MOSDRepOp> new_repop_msg(
    const pg_shard_t &pg_shard,
    const hobject_t &hoid,
    bufferlist &encoded_txn_p_bl,
    bufferlist &encoded_txn_d_bl,
    const osd_op_params_t &osd_op_p,
    epoch_t min_epoch,
    epoch_t map_epoch,
    const std::vector<pg_log_entry_t> &log_entries,
    bool send_op,
    ceph_tid_t tid);

  // 根据已识别的请求版本等待旧写，避免重复执行。
  seastar::future<> request_committed(
    const osd_reqid_t& reqid, const eversion_t& at_version) final;

  // 写流暂停后，低分辨率定时器负责补发 PG 提交进度。
  seastar::timer<seastar::lowres_clock> pct_timer;

  // 单独向其他 acting 成员发送当前提交位置。
  /// Invoked by pct_timer to update PCT after a pause in IO
  interruptible_future<> send_pct_update();

  // 仅在事务表已空且特性与池选项允许时安排通知。
  /// Kick pct timer if repop_queue is empty
  void maybe_kick_pct_update();

  // 新写或区间变化使原定的空闲通知失效。
  /// Cancel pct timer if scheduled
  void cancel_pct_update();

public:
  // 将收到的主副本提交位置交给对等状态维护。
  /// Handle MOSDPGPCT message
  void do_pct(const MOSDPGPCT &m);
};

}
