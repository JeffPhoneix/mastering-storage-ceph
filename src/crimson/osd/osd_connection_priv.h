// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <memory>

#include "crimson/common/smp_helpers.h"
#include "crimson/net/Connection.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/osd_operations/replicated_request.h"

namespace crimson::osd {

// Forward-declared and held by pointer so this widely-included header need not
// pull in watch.h (which drags in pg.h). Defined in watch.h; the out-of-line
// members below live in watch_conn.cc, where it is complete.
class WatchConState;

// 同一连接上的操作共享入站顺序和观察者登记，生命周期随连接结束。
struct OSDConnectionPriv : public crimson::net::Connection::user_private_t {
  // 从连接所在核向多个目标核投递时，按目标核分配序号。
  using crosscore_ordering_t = smp_crosscore_ordering_t<crosscore_type_t::ONE_N>;

  // 客户端请求先在连接上等本机激活和地图，再查 PG 所属核。
  ConnectionPipeline client_request_conn_pipeline;
  // 对等事件独立排队，不占用客户端请求的流水线阶段。
  ConnectionPipeline peering_request_conn_pipeline;
  // 为复制请求保留专属流水线，已有映射的快速入口可直接查目标核。
  ConnectionPipeline replicated_request_conn_pipeline;
  // 源核投递前取号，目标核按序调用处理入口，后续异步完成顺序另由各操作控制。
  crosscore_ordering_t crosscore_ordering;

  // Per-connection registry of the watches reachable over this connection,
  // used by OSD::ms_handle_reset() to disconnect them on reset. Lazily created
  // on the first watch (most connections never watch anything).
  // 未注册过观察者的连接无需分配登记表。
  std::unique_ptr<WatchConState> watch_conn_state;
  // 首次登记时才构造，随后返回同一张表。
  WatchConState &ensure_watch_conn_state();

  // out-of-line (defined in watch_conn.cc): WatchConState is incomplete here, so
  // the unique_ptr member's construction/destruction must not be instantiated in
  // includers of this header.
  // 构造和销毁放在可见观察者完整类型的实现文件中。
  OSDConnectionPriv();
  // 释放连接持有的观察者状态。
  ~OSDConnectionPriv();
};

// 调用者借用连接私有区，返回引用不能比连接活得更久。
static inline OSDConnectionPriv &get_osd_priv(crimson::net::Connection *conn) {
  // 首个操作负责安装，后续操作必须复用已有的流水线和序号。
  if (!conn->has_user_private()) {
    conn->set_user_private(std::make_unique<OSDConnectionPriv>());
  }
  // 这里依赖该连接的私有区由 OSD 独占。
  return static_cast<OSDConnectionPriv&>(conn->get_user_private());
}

}
