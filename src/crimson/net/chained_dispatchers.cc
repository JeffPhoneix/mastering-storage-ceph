#include "crimson/common/log.h"
#include "crimson/net/chained_dispatchers.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Dispatcher.h"
#include "msg/Message.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_ms);
  }
}

namespace crimson::net {

// 将消息交给第一个返回有效可选值的处理器。
seastar::future<>
ChainedDispatchers::ms_dispatch(ConnectionRef conn,
                                MessageRef m) {
  try {
    // 逐个传递共享引用，未认领时下一位仍可访问原消息。
    for (auto& dispatcher : dispatchers) {
      auto dispatched = dispatcher->ms_dispatch(conn, m);
      // 即使返回的异步结果已经就绪，也表示已认领并停止遍历。
      if (dispatched.has_value()) {
        // 把读循环的等待交给认领者，保留连接供异步异常路径使用。
        return std::move(*dispatched
        ).handle_exception([conn] (std::exception_ptr eptr) {
          logger().error("{} got unexpected exception in ms_dispatch() throttling {}",
                         *conn, eptr);
          // 认领后异步失败属于未预期异常，不能改交下一位重复处理。
          ceph_abort();
        });
      }
    }
  // 同步抛出也终止进程，区别于正常返回空可选值。
  } catch (...) {
    logger().error("{} got unexpected exception in ms_dispatch() {}",
                   *conn, std::current_exception());
    ceph_abort();
  }
  // 停止后链为空时允许静默跳过，仍在运行才报告漏接消息。
  if (!dispatchers.empty()) {
    logger().error("ms_dispatch unhandled message {}", *m);
  }
  // 没有处理器施加背压，读循环可以继续。
  return seastar::now();
}

// 在旧分片逐一通知使用者停止在这里操作即将迁移的连接。
void
ChainedDispatchers::ms_handle_shard_change(
    ConnectionRef conn,
    seastar::shard_id new_shard,
    bool ac) {
  try {
    for (auto& dispatcher : dispatchers) {
      // 传入目标分片和接入方向，主动建连时方向标志为假。
      dispatcher->ms_handle_shard_change(conn, new_shard, ac);
    }
  // 迁移回调异常会中断广播，无法保证各使用者的归属一致。
  } catch (...) {
    logger().error("{} got unexpected exception in ms_handle_shard_change() {}",
                   *conn, std::current_exception());
    ceph_abort();
  }
}

// 在新归属分片广播被动接入或恢复事件。
void
ChainedDispatchers::ms_handle_accept(
    ConnectionRef conn,
    seastar::shard_id prv_shard,
    bool is_replace) {
  try {
    for (auto& dispatcher : dispatchers) {
      // 旧分片编号与替换标志分别描述迁移来源和同地址连接更替。
      dispatcher->ms_handle_accept(conn, prv_shard, is_replace);
    }
  // 接入通知出错时终止，避免仅部分使用者看到新连接。
  } catch (...) {
    logger().error("{} got unexpected exception in ms_handle_accept() {}",
                   *conn, std::current_exception());
    ceph_abort();
  }
}

// 向所有处理器报告主动建连或重连完成的事件。
void
ChainedDispatchers::ms_handle_connect(
    ConnectionRef conn,
    seastar::shard_id prv_shard) {
  try {
    for(auto& dispatcher : dispatchers) {
      // 原分片可能与当前分片相同，使用者可据此判断是否迁移。
      dispatcher->ms_handle_connect(conn, prv_shard);
    }
  // 同步通知异常不能通过消息流控结果返回。
  } catch (...) {
    logger().error("{} got unexpected exception in ms_handle_connect() {}",
                   *conn, std::current_exception());
    ceph_abort();
  }
}

// 广播连接关闭引起的本地重置。
void
ChainedDispatchers::ms_handle_reset(ConnectionRef conn, bool is_replace) {
  try {
    for (auto& dispatcher : dispatchers) {
      // 让各使用者区分普通断开与即将被另一条连接替换。
      dispatcher->ms_handle_reset(conn, is_replace);
    }
  // 重置回调失败时无法继续保证所有使用者均已清理。
  } catch (...) {
    logger().error("{} got unexpected exception in ms_handle_reset() {}",
                   *conn, std::current_exception());
    ceph_abort();
  }
}

// 把完整会话重置通知给所有注册者。
void
ChainedDispatchers::ms_handle_remote_reset(ConnectionRef conn) {
  try {
    for (auto& dispatcher : dispatchers) {
      // 对端已丢失会话状态，使用者可据此清理相应上下文。
      dispatcher->ms_handle_remote_reset(conn);
    }
  // 远端重置通知同样要求回调不得抛出异常。
  } catch (...) {
    logger().error("{} got unexpected exception in ms_handle_remote_reset() {}",
                   *conn, std::current_exception());
    ceph_abort();
  }
}

}
