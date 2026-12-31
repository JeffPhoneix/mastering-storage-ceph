// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
/*
 * This file is open source software, licensed to you under the terms
 * of the Apache License, Version 2.0 (the "License").  See the NOTICE file
 * distributed with this work for additional information regarding copyright
 * ownership.  You may not use this file except in compliance with the License.
 *
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * Copyright (C) 2014 Cloudius Systems, Ltd.
 */

#ifndef CEPH_MSG_STREAM_H_
#define CEPH_MSG_STREAM_H_

#include <exception>
#include <cassert>

// A stream<> is the producer side.  It may call produce() as long
// as the returned from the previous invocation is ready.
// To signify no more data is available, call close().
//
// A subscription<> is the consumer side.  It is created by a call
// to stream::listen().  Calling subscription::start(),
// which registers the data processing callback, starts processing
// events.  It may register for end-of-stream notifications by
// return the when_done() future, which also delivers error
// events (as exceptions).
//
// The consumer can pause generation of new data by returning
// positive integer; when it becomes ready, the producer
// will resume processing.

template <typename... T>
class subscription;

// 设备和协议均用这条单订阅流同步交付数据，流本身不排队。
template <typename... T>
class stream {
  // 借用唯一订阅的地址，移动订阅时必须同步改写这里。
  subscription<T...>* _sub = nullptr;
  // 由关闭或报错路径写入，默认初始化时没有显式的进行中状态。
  int done;
  // 由订阅启动时置真，成员声明没有提供初值。
  bool ready;
 public:
  // 回调按值接管各项数据，整数结果原样交还生产者。
  using next_fn = std::function<int (T...)>;
  // 默认构造不主动设置两个状态字段，使用前须走对应的写入路径。
  stream() = default;
  // 复制会让多个生产端指向同一个订阅，因此禁用。
  stream(const stream&) = delete;
  // 订阅保存流的地址，流建立后不能搬迁。
  stream(stream&&) = delete;
  // 流先析构时切断仍存活订阅的反向指针。
  ~stream() {
    // 尚无订阅或订阅已经离开时无需清理。
    if (_sub) {
      _sub->_stream = nullptr;
    }
  }

  // 禁止赋值覆盖已经建立的双向关联。
  void operator=(const stream&) = delete;
  // 移动赋值同样无法保留原有的地址约定。
  void operator=(stream&&) = delete;

  // Returns a subscription that reads value from this
  // stream.
  // 只建立订阅关系，消费者还须调用启动函数安装回调。
  subscription<T...> listen() {
    return subscription<T...>(this);
  }

  // Returns a subscription that reads value from this
  // stream, and also sets up the listen function.
  // 一次建立并启动订阅，调用方须保存返回对象。
  subscription<T...> listen(next_fn next) {
    // 先将唯一消费者登记到当前流。
    auto sub = subscription<T...>(this);
    // 回调就位后才设置启动标记。
    sub.start(std::move(next));
    // 返回时若发生移动，由订阅的移动构造修正反向指针。
    return sub;
  }

  // Becomes ready when the listener is ready to accept
  // values.  Call only once, when beginning to produce
  // values.
  // 这里只读启动标记，订阅析构和流关闭都不会清除此标记。
  bool started() {
    return ready;
  }

  // Produce a value.  Call only after started(), and after
  // a previous produce() is ready.
  // 调用前必须有已启动且存活的订阅，函数不检查空指针或终止状态。
  int produce(T... data) {
      // 直接调用消费者并返回其结果，正值也不会让流自动暂停。
      return _sub->_next(std::move(data)...);
  }

  // End the stream.   Call only after started(), and after
  // a previous produce() is ready.  No functions may be called
  // after this.
  // 关闭只记录数值一，后续停止投递由生产者负责。
  void close() {
    done = 1;
  }

  // Signal an error.   Call only after started(), and after
  // a previous produce() is ready.  No functions may be called
  // after this.
  // 原样保存错误码，消费者通过仍关联的订阅读取。
  void set_exception(int error) {
    done = error;
  }
 private:
  // 此处仅声明流侧启动入口，带回调的监听实际调用订阅侧的启动函数。
  void start();
  friend class subscription<T...>;
};

// 订阅拥有消费函数，并在移动或销毁时维护流中登记的地址。
template <typename... T>
class subscription {
 public:
  // 消费函数与对应流使用相同的参数顺序和整数返回类型。
  using next_fn = typename stream<T...>::next_fn;
 private:
  // 借用生产端，流先销毁或订阅移出后指针为空。
  stream<T...>* _stream;
  // 保存逐包调用的函数及其捕获对象。
  next_fn _next;
 private:
  // 由流创建消费者，构造完成即占用唯一订阅位置。
  explicit subscription(stream<T...>* s): _stream(s) {
    // 已有消费者时触发断言，禁止静默替换。
    ceph_assert(!_stream->_sub);
    // 生产端通过这个地址访问订阅所持的回调。
    _stream->_sub = this;
  }

 public:
  // 移动时一起接管生产端关联和消费函数。
  subscription(subscription&& x)
    : _stream(x._stream), _next(std::move(x._next)) {
    // 清空旧对象，避免其析构时注销新对象。
    x._stream = nullptr;
    // 只有生产端仍关联时才需要更新登记地址。
    if (_stream) {
      _stream->_sub = this;
    }
  }
  // 订阅先析构时注销自身，启动标记保持原值。
  ~subscription() {
    // 已移出或流已销毁的订阅不能再访问生产端。
    if (_stream) {
      _stream->_sub = nullptr;
    }
  }

  // 先保存消费函数再标为可投递，调用时须仍连接到流。
  /// \brief Start receiving events from the stream.
  ///
  /// \param next Callback to call for each event
  void start(std::function<int (T...)> next) {
    _next = std::move(next);
    // 此后生产端可通过启动检查，双方需要在外部协调访问。
    _stream->ready = true;
  }

  // Becomes ready when the stream is empty, or when an error
  // happens (in that case, an exception is held).
  // 仅在流仍存活且已写入终止值时读取，调用本身不会等待。
  int done() {
    return _stream->done;
  }

  friend class stream<T...>;
};

#endif /* CEPH_MSG_STREAM_H_ */
