// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 smarttab expandtab

#include <fmt/format.h>
#include <fmt/ostream.h>
#include <seastar/core/future.hh>
#include <seastar/core/do_with.hh>

#include "crimson/common/coroutine.h"
#include "crimson/osd/ec_backend.h"
#include "crimson/osd/ec_recovery_backend.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/pg_backend.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "msg/Message.h"
#include "osd/osd_types_fmt.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

// 将当前 PG 的存储位置和编码布局接到同一恢复实例。
ECRecoveryBackend::ECRecoveryBackend(
  crimson::osd::PG& pg,
  crimson::osd::ShardServices& shard_services,
  crimson::os::CollectionRef coll,
  ECBackend* backend)
// 通过 PG 的存储索引定位处理本地恢复事务的存储实例。
: ::crimson::osd::RecoveryBackend(pg, shard_services, coll, pg.get_store_index(), backend),
  // 共享状态机复用业务读的编码器、条带布局和读流水线。
  ::ECCommon::RecoveryBackend(
    shard_services.get_cct(),
    coll->get_cid(),
    backend->ec_impl,
    backend->sinfo,
    backend->read_pipeline,
    &pg)
{}

// 为已经登记的缺失对象启动指定版本的恢复。
RecoveryBackend::interruptible_future<>
ECRecoveryBackend::recover_object(
  const hobject_t& soid,
  eversion_t need)
{
  logger().debug("{}: {}, {}", __func__, soid, need);
  // always add_recovering(soid) before recover_object(soid)
  // 上层须先创建等待者，后面才能挂接对象上下文。
  assert(is_recovering(soid));
  // 按读模式加载头对象及实际目标，锁由加载器保持到回调结束。
  return pg.obc_loader.with_obc<RWState::RWREAD>(soid,
    [this, soid, need](auto head, auto obc) {
    logger().debug("recover_object: loaded obc: {}", obc->obs.oi.soid);
    // 让等待者继续持有上下文，供全局恢复完成时清理标记。
    auto& recovery_waiter = get_recovering(soid);
    recovery_waiter.obc = obc;
    // 在已有读锁下标记恢复，调用本身不会再取一把读锁。
    recovery_waiter.obc->wait_recovery_read();
    //logger().info("{}: starting {}", __func__, rop);
    // 同一对象不能同时建立两份恢复状态。
    assert(!recovery_ops.count(soid));
    // 由共享实现结合所需版本及头对象信息初始化恢复操作。
    recovery_ops[soid] =
      ECCommon::RecoveryBackend::recover_object(soid, need, head, obc);
    assert(soid == recovery_ops[soid].hoid);
    RecoveryMessages m;
    // 推进状态机，把本轮要读或推送的内容收集在一起。
    continue_recovery_op(recovery_ops[soid], &m);
    // 首轮派发的优先级暂取零，返回时可能还有分片读写在途。
    dispatch_recovery_messages(m, 0/* FIXME: priority */);
    return seastar::now();
  }).handle_error_interruptible(
    // 加载错误在此仅记录并转为正常返回，没有在该分支重试或宣布恢复成功。
    crimson::osd::PG::load_obc_ertr::all_same_way([soid](auto& code) {
    // TODO: may need eio handling?
    logger().error("recover_object saw error code {}, ignoring object {}",
                   code, soid);
    return seastar::now();
  }));
}

// 接管待提交事务和回复表，调用状态机的一方不等待后台协程。
void ECRecoveryBackend::commit_txn_send_replies(
  ceph::os::Transaction&& txn,
  std::map<int, MOSDPGPushReply*> replies)
{
  std::ignore = do_commit_txn_send_replies(std::move(txn), std::move(replies));
}

// 在本地提交完成后才开始分发推送确认。
seastar::future<> ECRecoveryBackend::do_commit_txn_send_replies(
  ceph::os::Transaction txn,
  std::map<int, MOSDPGPushReply*> replies)
{
  // 通过 PG 对应的存储实例和集合提交整批恢复修改。
  co_await crimson::os::with_store_do_transaction(
    shard_services.get_store(pg.get_store_index()),
    crimson::osd::RecoveryBackend::coll,
    std::move(txn));
  // 回复表按节点编号索引，本节点的确认可以直接进入状态机。
  if (auto msgit = replies.find(get_parent()->whoami_shard().osd);
      msgit != std::end(replies)) {
    // 本地回送后删除该项，避免再次通过网络发送。
    std::ignore = handle_push_reply(Ref<MOSDPGPushReply>{msgit->second});
    replies.erase(msgit);
  }
  // all in a plain loop, as PG::send_message_osd_cluster() does
  // 逐节点移交剩余消息，循环不等待发送完成。
  for (auto& [osd, msg] : replies) {
    // 由当前执行分片的服务按 PG 当前映射纪元发送。
    std::ignore = pg.get_shard_services().send_to_osd(
      osd,
      MessageURef{msg},
      pg.get_osdmap_epoch());
  }
}

// 将恢复读取得的属性装入已有上下文并补全恢复信息。
void ECRecoveryBackend::maybe_load_obc(
  const std::map<std::string, ceph::bufferlist, std::less<>>& raw_attrs,
  RecoveryOp &op)
{
  logger().debug("{}", __func__);
  // 调用前必须已经为恢复目标保留上下文。
  ceph_assert(op.obc);
  // attrs only reference the origin bufferlist (decode from
  // ECSubReadReply message) whose size is much greater than attrs
  // in recovery. If obc cache it (get_obc maybe cache the attr),
  // this causes the whole origin bufferlist would not be free
  // until obc is evicted from obc cache. So rebuild the
  // bufferlist before cache it.
  // 遍历恢复操作持有的属性，逐个重建缓冲区以脱离原始大消息。
  for (std::map<std::string, ceph::bufferlist>::iterator it = op.xattrs.begin();
       it != op.xattrs.end();
       ++it) {
    it->second.rebuild();
  }
  // Need to remove ECUtil::get_hinfo_key() since it should not leak out
  // of the backend (see bug #12983)
  // 复制属性映射后滤掉后端私有校验属性，保留恢复操作的原始属性集合。
  std::map<std::string, ceph::bufferlist, std::less<>> sanitized_attrs(op.xattrs);
  sanitized_attrs.erase(ECUtil::get_hinfo_key());
  // 用普通后端的元数据解码规则验证并生成可加载状态。
  if (auto maybe_decoded = backend->decode_metadata2(op.hoid, sanitized_attrs);
      maybe_decoded.has_value()) {
    // 复用加载器安装对象状态和缓存，头对象还会触发加载通知。
    pg.obc_loader.load_obc(op.obc, std::move(*maybe_decoded));
  } else {
    // 解码器返回无值结果时直接中止，没有切换到其他恢复来源。
    ceph_abort_msg("cannot decode obc from attrs");
  }
  // 从恢复属性重读对象信息并核对其身份与目标一致。
  op.obc->obs.oi.decode(op.xattrs.at(OI_ATTR));
  ceph_assert(op.obc->obs.oi.soid == op.hoid);

  // 仅在恢复结果携带快照集时更新相应上下文。
  auto ss_attr_iter = op.xattrs.find(SS_ATTR);
  if (ss_attr_iter != op.xattrs.end()) {
    // 缺少共享上下文时以快照目录标识创建容器。
    if (!op.obc->ssc) {
      op.obc->ssc = new crimson::osd::SnapSetContext(
        op.hoid.get_snapdir());
    }
    try {
      // 解码成功后才标记快照集存在。
      op.obc->ssc->snapset = SnapSet(ss_attr_iter->second);
      op.obc->ssc->exists = true;
    } catch (const buffer::error&) {
      logger().warn("unable to decode SnapSet");
      // 损坏的快照集不能继续用于恢复，记录后中止。
      ceph_abort_msg("undecodable SnapSet during recovery");
    }
  }
#if 0
  pull_info.recovery_info.oi = obc->obs.oi;
  if (pull_info.recovery_info.soid.snap &&
      pull_info.recovery_info.soid.snap < CEPH_NOSNAP) {
      recalc_subsets(pull_info.recovery_info,
                     pull_info.obc->ssc);
  }
  return crimson::osd::PG::load_obc_ertr::now();
#endif

  // 将逻辑字节大小与对象信息同步给后续恢复步骤。
  op.recovery_info.size = op.obc->obs.oi.size;
  op.recovery_info.oi = op.obc->obs.oi;
  // 已被逐出并失效的上下文不能继续参与恢复。
  ceph_assert(op.obc->is_valid());
  logger().debug("{}: filled obc. oi.size={}", __func__, op.obc->obs.oi.size);
}

// 接收端把一条消息中的多项推送合并为一批恢复工作。
RecoveryBackend::interruptible_future<>
ECRecoveryBackend::handle_push(
  Ref<MOSDPGPush> m)
{
  logger().debug("{}: {}", __func__, *m);
  RecoveryMessages rm;
  // 每轮处理一个推送，消息引用在异步等待期间保留其内容。
  for (const auto& push_op : m->pushes) {
    ceph_assert(!local_recover);
    // 共享处理逻辑可能经 PG 回调把异步任务登记到当前槽位。
    handle_recovery_push(push_op, &rm, m->is_repair);
    // on_local_recover() uses push_op and rm.t: finish it before rm.t is
    // committed. See: https://tracker.ceph.com/issues/84440
    // 只有触发本地恢复的推送才需要等待附加事务修改。
    if (local_recover) {
      auto pending = std::move(*local_recover);
      // 挂起前清空共享槽位，当前任务由协程局部变量接管。
      local_recover.reset();
      // 等待回调完成后才能复用批次或提交它引用的事务。
      co_await std::move(pending);
    }
  }
  // 沿用收到的优先级派发，实际提交与回送由后台协程衔接。
  dispatch_recovery_messages(rm, m->get_priority());
}

// 主分片处理一批推送确认并汇总下一轮动作。
RecoveryBackend::interruptible_future<>
ECRecoveryBackend::handle_push_reply(
  Ref<MOSDPGPushReply> m)
{
  logger().debug("{}: {}", __func__, *m);
  RecoveryMessages rm;
  // 同一消息的各对象共享来源分片，分别更新各自的等待集合。
  for (const auto& push_reply_op : m->replies) {
    // 共享实现忽略已结束的对象，对在途对象要求该来源仍在等待集合中。
    handle_recovery_push_reply(push_reply_op, m->from, &rm);
  }
  // 批量派发推进状态机产生的请求和回复。
  dispatch_recovery_messages(rm, m->get_priority());
  return seastar::now();
}

// 只截取纠删码恢复需要专门处理的两类消息。
RecoveryBackend::interruptible_future<>
ECRecoveryBackend::handle_recovery_op(
  Ref<MOSDFastDispatchOp> m,
  crimson::net::ConnectionXcoreRef conn)
{
  switch (m->get_header().type) {
  case MSG_OSD_PG_PUSH:
    // 推送请求进入本地事务组装路径。
    return handle_push(boost::static_pointer_cast<MOSDPGPush>(m));
  case MSG_OSD_PG_PUSH_REPLY:
    // 推送确认进入恢复进度更新路径。
    return handle_push_reply(
      boost::static_pointer_cast<MOSDPGPushReply>(m));
  default:
    // delegate backfill messages to parent class
    // 其余消息连同跨核连接引用交由基类继续分派。
    return ::crimson::osd::RecoveryBackend::handle_recovery_op(std::move(m), conn);
  }
}

} // namespace crimson::osd
