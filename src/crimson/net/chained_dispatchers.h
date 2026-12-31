// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/smp.hh>

#include "Fwd.h"
#include "crimson/common/log.h"

namespace crimson::net {

class Dispatcher;

// 按注册顺序分发，消息由首个认领者处理，连接事件则广播。
class ChainedDispatchers {
public:
  // 启动时一次装入非空处理器列表，禁止覆盖正在使用的链。
  void assign(const dispatchers_t& _dispatchers) {
    assert(empty());
    assert(!_dispatchers.empty());
    // 复制指针列表，处理器本身仍由注册方持有。
    dispatchers = _dispatchers;
  }
  // 停止时移除后续回调入口，已返回的异步任务另行收尾。
  void clear() {
    dispatchers.clear();
  }
  // 信使用链是否为空判断当前是否已启动。
  bool empty() const {
    return dispatchers.empty();
  }
  // 返回认领者给出的读流控信号，无人认领时直接完成。
  seastar::future<> ms_dispatch(ConnectionRef, MessageRef);
  // 在旧分片通知即将迁移，布尔值为真表示被动接入。
  void ms_handle_shard_change(ConnectionRef, seastar::shard_id, bool);
  // 在接入分片告知原分片及是否替换同地址连接。
  void ms_handle_accept(ConnectionRef conn, seastar::shard_id, bool is_replace);
  // 主动连接或重连后把原分片编号交给使用者。
  void ms_handle_connect(ConnectionRef conn, seastar::shard_id);
  // 关闭时通知本地重置，并指明是否将被新连接替代。
  void ms_handle_reset(ConnectionRef conn, bool is_replace);
  // 通知对端会话重置，连接对象仍可能继续使用。
  void ms_handle_remote_reset(ConnectionRef conn);

 private:
  // 保存非拥有指针，排列次序决定消息认领优先级。
  dispatchers_t dispatchers;
};

}
