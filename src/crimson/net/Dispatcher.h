// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include "Fwd.h"

class AuthAuthorizer;

namespace crimson::net {

// 消息按注册顺序寻找首个认领者，连接事件则逐个通知分发器。
class Dispatcher {
 public:
  // 支持通过基类销毁分发器，分发链自身只保存借用指针。
  virtual ~Dispatcher() {}

  // 空结果让后继继续尝试，已就绪的异步结果也表示已认领。
  // Dispatchers are put into a chain as described by chain-of-responsibility
  // pattern. If any of the dispatchers claims this message, it returns a valid
  // future to prevent other dispatchers from processing it, and this is also
  // used to throttle the connection if it's too busy.
  // 读循环等返回的异步结果才读下一帧，OSD 可把请求交给后台后立即放行。
  virtual std::optional<seastar::future<>> ms_dispatch(ConnectionRef, MessageRef) = 0;

  // 在旧分片收到迁移通知后停止就地使用连接，参数为真表示接受，为假表示主动连接。
  // The connection is moving to the new_shard under accept/connect.
  // User should not operate conn in this shard thereafter.
  virtual void ms_handle_shard_change(
      ConnectionRef conn,
      seastar::shard_id new_shard,
      bool is_accept_or_connect) {}

  // 在接收分片接管会话，旧分片号可用于衔接上层状态。
  // The connection is accepted or recoverred(lossless), all the followup
  // events and messages will be dispatched to this shard.
  //
  // is_replace=true means the accepted connection has replaced
  // another connecting connection with the same peer_addr, which currently only
  // happens under lossy policy when both sides wish to connect to each other.
  // 替换标记指本次接入取代同地址的主动连接，普通无损恢复不必置位。
  virtual void ms_handle_accept(ConnectionRef conn, seastar::shard_id prv_shard, bool is_replace) {}

  // 主动连接成功后在当前分片恢复分发，参数保留迁移前的位置。
  // The connection is (re)connected, all the followup events and messages will
  // be dispatched to this shard.
  virtual void ms_handle_connect(ConnectionRef conn, seastar::shard_id prv_shard) {}

  // 异常关闭通知允许上层清理旧状态，主动标记断开会抑制此通知。
  // a reset event is dispatched when the connection is closed unexpectedly.
  //
  // is_replace=true means the reset connection is going to be replaced by
  // another accepting connection with the same peer_addr, which currently only
  // happens under lossy policy when both sides wish to connect to each other.
  // 替换标记为真时，同地址另有接入连接将接替这一条。
  virtual void ms_handle_reset(ConnectionRef conn, bool is_replace) {}

  // 完整重置会话时收发序号状态都已重置，上层可据此处理对端遗失的会话。
  virtual void ms_handle_remote_reset(ConnectionRef conn) {}
};

} // namespace crimson::net
