// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/watch.h"
#include "crimson/osd/osd_operations/internal_client_request.h"

#include <fmt/ostream.h>

// This translation unit holds the only part of the Watch machinery that is
// coupled to the PG operation framework: the watch-timeout operation and the
// Watch::do_watch_timeout() member that starts it. Keeping it out of watch.cc
// lets watch.cc (the Notify/Watch bookkeeping) be compiled and unit-tested
// without pulling in the entire OSD operation stack (InternalClientRequest ->
// PG::run_executer/submit_executer -> OpsExecuter -> ObjectContextLoader ...).

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {
class WatchTimeoutRequest;
}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::WatchTimeoutRequest> : fmt::ostream_formatter {};
#endif

namespace crimson::osd {

// a watcher can remove itself if it has not seen a notification after a period of time.
// in the case, we need to drop it also from the persisted `ObjectState` instance.
// this operation resembles a bit the `_UNWATCH` subop.
// 超时清理以内部对象请求进入 PG，复用普通取消监听的持久化路径。
class WatchTimeoutRequest final : public InternalClientRequest {
public:
  // 基类持有目标 PG，派生类保留本次超时的监听记录。
  WatchTimeoutRequest(WatchRef watch, Ref<PG> pg)
    : InternalClientRequest(std::move(pg)),
      watch(std::move(watch)) {
  }

  // 向内部请求流水线提供需要排序和加锁的对象。
  const hobject_t& get_target_oid() const final;
  // 补齐没有外部请求消息时执行器所需的来源信息。
  PG::do_osd_ops_params_t get_do_osd_ops_params() const final;
  // 将一次超时转换为单个取消监听子操作。
  std::vector<OSDOp> create_osd_ops() final;

private:
  // 操作异步执行期间保留监听实例，连接字段仍可能被清空。
  WatchRef watch;
};

// 目标对象由监听绑定的上下文确定。
const hobject_t& WatchTimeoutRequest::get_target_oid() const
{
  // 进入对象流水线前必须仍能从上下文取得对象标识。
  assert(watch->obc);
  return watch->obc->get_oid();
}

// 使用监听者身份构造内部请求，便于按原注册者查找记录。
PG::do_osd_ops_params_t
WatchTimeoutRequest::get_do_osd_ops_params() const
{
  osd_reqid_t reqid;
  // 仅填写请求来源名，其余请求标识字段沿用默认值。
  reqid.name = watch->entity_name;
  // 参数借用监听的连接字段，登记地址、当前时间和地图版本则按值保存。
  PG::do_osd_ops_params_t params{
    watch->conn,
    reqid,
    ceph_clock_now(),
    get_pg().get_osdmap_epoch(),
    entity_inst_t{ watch->entity_name, watch->winfo.addr },
    // 内部操作不声明额外客户端特性。
    0
  };
  logger().debug("{}: params.reqid={}", __func__, params.reqid);
  return params;
}

// 使用与客户端取消监听相同的操作码和注册凭据。
std::vector<OSDOp> WatchTimeoutRequest::create_osd_ops()
{
  logger().debug("{}", __func__);
  // 构造子操作必须仍持有原监听记录。
  assert(watch);
  OSDOp osd_op;
  // 外层选择监听操作，内层指定取消且不附加操作标志。
  osd_op.op.op = CEPH_OSD_OP_WATCH;
  osd_op.op.flags = 0;
  osd_op.op.watch.op = CEPH_OSD_WATCH_OP_UNWATCH;
  // 同一实体可注册多次，凭原 cookie 选中本次超时的监听。
  osd_op.op.watch.cookie = watch->winfo.cookie;
  return std::vector{std::move(osd_op)};
}

// ///////////////////////////////////////////////////////////////////////////
// a 'Watch' timeout handler

// 先启动取消监听，再在内部请求返回后尝试通知断开。
void Watch::do_watch_timeout()
{
  assert(pg);
  // Capture the connection now: the WatchTimeoutRequest started below issues an
  // internal UNWATCH whose obc effect runs Watch::remove() -> discard_state(),
  // which clears this->conn before the continuation runs. Sending the disconnect
  // on the captured handle (rather than this->conn, now null) is what actually
  // delivers CEPH_WATCH_EVENT_DISCONNECT to the client - after the UNWATCH has
  // flushed any NOTIFY_COMPLETE messages, matching the ordering documented in
  // Watch::remove(). Without this the send silently no-ops on a cleared conn and
  // the client never learns the watch timed out (it only finds out much later,
  // when its connection resets and a watch-reconnect is refused with -ENOTCONN).
  // 保存独立的连接引用，后续移除监听会清空成员连接。
  auto conn = this->conn;
  // 在所属 PG 的分片服务启动操作，传入强引用维持监听寿命。
  auto [op, fut] = pg->get_shard_services().start_operation<WatchTimeoutRequest>(
    shared_from_this(), pg);
  // 内部请求会把中断和 std::system_error 转为正常返回，进入回调不能证明取消监听已提交。
  std::ignore = std::move(fut).then(
    [op=std::move(op), conn=std::move(conn), this]() mutable {
      // 操作引用保持监听存活，保存的连接若已为空，发送函数会直接返回。
      return send_disconnect_msg(std::move(conn));
    });
}

} // namespace crimson::osd
