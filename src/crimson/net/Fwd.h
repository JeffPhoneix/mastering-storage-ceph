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

#include <boost/container/small_vector.hpp>
#include <seastar/core/future.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/sharded.hh>

#include "msg/Connection.h"
#include "msg/Message.h"
#include "msg/msg_types.h"

#include "crimson/common/errorator.h"
#include "crimson/common/local_shared_foreign_ptr.h"

// 握手认证元数据供会话创建收发处理器时使用。
class AuthConnectionMeta;

namespace crimson::net {

// 协议标签的底层存储占一个字节。
using msgr_tag_t = uint8_t;
// 异步循环用此结果决定结束还是继续下一轮。
using stop_t = seastar::stop_iteration;

// 上层通过抽象连接收发消息，无需依赖套接字实现。
class Connection;
// 原始共享引用的计数操作属于创建连接的分片。
using ConnectionLRef = seastar::shared_ptr<Connection>;
// 跨分片移交原始引用时，由外来指针把释放送回来源分片。
using ConnectionFRef = seastar::foreign_ptr<ConnectionLRef>;
// 当前分片上的多个使用者共享一份外来引用，复制时只改本地计数。
using ConnectionRef = ::crimson::local_shared_foreign_ptr<ConnectionLRef>;
// 已本地共享的连接引用再次跨分片传递时，需保留这一层的来源。
using ConnectionFFRef = seastar::foreign_ptr<ConnectionRef>;
// 目标分片可再做本地共享，引用存活并不授权任意分片修改连接。
using ConnectionXcoreRef = ::crimson::local_shared_foreign_ptr<ConnectionRef>;

// 分发器负责认领消息和接收连接事件。
class Dispatcher;
// 分发链负责按注册顺序询问各分发器。
class ChainedDispatchers;
// 四是内联容纳的指针数，超过后仍可扩容。
constexpr std::size_t NUM_DISPATCHERS = 4u;
// 列表按顺序借用分发器，注册方需维持其生命周期。
using dispatchers_t = boost::container::small_vector<Dispatcher*, NUM_DISPATCHERS>;

// 信使管理监听、建连及分发链。
class Messenger;
// 工厂返回分片内共享的信使实例。
using MessengerRef = seastar::shared_ptr<Messenger>;

// 消息跨分片排队时保留原分片对消息指针的释放责任。
using MessageFRef = seastar::foreign_ptr<MessageURef>;

} // namespace crimson::net
