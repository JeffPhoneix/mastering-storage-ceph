// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <concepts>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <boost/circular_buffer.hpp>
#include "common/dout.h"

namespace rgw::dbstore {

// 句柄只需知道连接类型，归还时无需携带创建连接的工厂类型。
template <typename Connection>
class ConnectionHandle;

// 基类集中管理空闲连接，让不同工厂创建的池共用同一套归还逻辑。
/// A thread-safe base class that manages a fixed-size pool of generic database
/// connections and supports the reclamation of ConnectionHandles. This class
/// is the subset of ConnectionPool which doesn't depend on the Factory type.
template <typename Connection>
class ConnectionPoolBase {
 public:
  // 只预留最多 max_connections 个空闲槽位，首次借用时才打开数据库。
  ConnectionPoolBase(std::size_t max_connections)
      : connections(max_connections)
  {}
 private:
  // 允许对应类型的句柄在析构或被覆盖时调用私有归还入口。
  friend class ConnectionHandle<Connection>;

  // 归还只表示连接可再次借出，当前接口无法要求池淘汰出错的连接。
  // TODO: the caller may detect a connection error that prevents the connection
  // from being reused. allow them to indicate these errors here
  void put(std::unique_ptr<Connection> connection)
  {
    // 与 get 共用互斥量，防止借用方在入队和检查队列长度之间取走连接。
    auto lock = std::scoped_lock{mutex};
    // 将所有权交回队尾，连接仍然打开，池内连接总数不变。
    connections.push_back(std::move(connection));

    // 仅在空队列收到首个连接时通知，队列已有空闲项时不会再唤醒等待者。
    if (connections.size() == 1) { // was empty
      // 被唤醒的线程仍须等本作用域释放锁后才能争取这个连接。
      cond.notify_one();
    }
  }
 protected:
  // 每个池用一把锁保护空闲队列和派生类的总数，借出后的 SQL 执行不持有这把锁。
  std::mutex mutex;
  // 达到连接上限的借用者在此等待空闲队列变为非空。
  std::condition_variable cond;
  // 容量限定全池的连接数，当前长度只计尚未借出的连接。
  boost::circular_buffer<std::unique_ptr<Connection>> connections;
};

// 句柄独占一次借用，正常返回和异常退栈都由最后持有连接的句柄负责归还。
/// Handle to a database connection borrowed from the pool. Automatically
/// returns the connection to its pool on the handle's destruction.
template <typename Connection>
class ConnectionHandle {
  // 只记录归还地址，不延长池的寿命，池必须活到所有借出的连接归还为止。
  ConnectionPoolBase<Connection>* pool = nullptr;
  // 是否仍持有连接决定是否需要归还，移走后即使池指针仍在也无需操作。
  std::unique_ptr<Connection> conn;
 public:
  // 空句柄可随后通过移动赋值接收一次借用。
  ConnectionHandle() noexcept = default;
  // 接收池移出的连接，非空连接必须配对其来源池。
  ConnectionHandle(ConnectionPoolBase<Connection>* pool,
                   std::unique_ptr<Connection> conn) noexcept
    : pool(pool), conn(std::move(conn)) {}

  // 离开作用域时结束借用，调用方应先清理依附于该连接的语句状态。
  ~ConnectionHandle() {
    // 跳过默认构造或已移走连接的句柄，避免重复归还。
    if (conn) {
      // 交回原池以保留 SQLite 连接上缓存的预编译语句。
      pool->put(std::move(conn));
    }
  }

  // 默认移动会转移独占指针，源句柄随即失去归还责任。
  ConnectionHandle(ConnectionHandle&&) = default;
  // 覆盖已有借用时先还旧连接，避免直接赋值销毁仍计入原池总数的连接。
  ConnectionHandle& operator=(ConnectionHandle&& o) noexcept {
    // 目标为空时没有旧借用，可直接接管来源句柄。
    if (conn) {
      // 此时 pool 仍指向旧池，必须在改写归还地址之前交还连接。
      pool->put(std::move(conn));
    }
    // 新连接和归还地址一起接管，允许两个句柄来自不同的池。
    conn = std::move(o.conn);
    pool = o.pool;
    return *this;
  }

  // 只判断句柄是否持有连接，不探测数据库是否可用。
  explicit operator bool() const noexcept { return static_cast<bool>(conn); }
  // 非空时可按引用访问连接，归还后不得继续使用该引用。
  Connection& operator*() const noexcept { return *conn; }
  // 配置存储通过非空句柄访问同一连接上的数据库和语句缓存。
  Connection* operator->() const noexcept { return conn.get(); }
  // 返回可空的非拥有指针，调用方不能借此接管连接。
  Connection* get() const noexcept { return conn.get(); }
};


// 编译期检查工厂的调用和移动能力，返回类型本身无法保证指针非空。
// factory_of concept requires the function signature:
//   F(const DoutPrefixProvider*) -> std::unique_ptr<T>
template <typename F, typename T>
concept factory_of = requires (F factory, const DoutPrefixProvider* dpp) {
  // 工厂须能接收日志上下文并将新连接的独占所有权交给池。
  { factory(dpp) } -> std::same_as<std::unique_ptr<T>>;
  // 池按值保存工厂，构造时需要能移入该对象。
  requires std::move_constructible<F>;
};


// SQLite 配置存储将上限设为一，同一池的配置读写都要等前一次借用结束。
/// Generic database connection pool that enforces a limit on open connections.
template <typename Connection, factory_of<Connection> Factory>
class ConnectionPool : public ConnectionPoolBase<Connection> {
 public:
  // 上限应大于零，否则首次借用就会等待，且没有已借出的连接可供归还。
  ConnectionPool(Factory factory, std::size_t max_connections)
      : ConnectionPoolBase<Connection>(max_connections),
        factory(std::move(factory))
  {}

  // 优先复用空闲连接，其次按需创建，只有名额用尽且无空闲连接时才等待归还。
  /// Borrow a connection from the pool. If all existing connections are in use,
  /// use the connection factory to create another one. If we've reached the
  /// limit on open connections, wait on a condition variable for the next one
  /// returned to the pool.
  auto get(const DoutPrefixProvider* dpp)
      -> ConnectionHandle<Connection>
  {
    // 将检查、取出或创建串行化，避免并发借用者同时占用最后一个创建名额。
    auto lock = std::unique_lock{this->mutex};
    // 三条路径都先把连接移到局部指针，再统一交给返回的句柄。
    std::unique_ptr<Connection> conn;

    // 即使总数已达上限，仍可复用队首最早归还的连接。
    if (!this->connections.empty()) {
      // take an existing connection
      // 先移走所有权再弹出空槽，直接弹出会销毁连接。
      conn = std::move(this->connections.front());
      this->connections.pop_front();
    // 队列为空时用总数判断是否还有名额，借出的连接也占用名额。
    } else if (total < this->connections.capacity()) {
      // add another connection to the pool
      // 持锁调用工厂，SQLite 打开失败抛异常时自动解锁，后续借用仍可重试创建。
      conn = factory(dpp);
      // 正常返回即占一个名额，工厂若返回空指针就没有对应连接可归还。
      ++total;
    } else {
      // wait for the next put()
      // TODO: support optional_yield
      ldpp_dout(dpp, 4) << "ConnectionPool waiting on a connection" << dendl;
      // 等待时释放锁供 put 入队，醒来重获锁后若连接已被抢走或发生虚假唤醒就继续等。
      this->cond.wait(lock, [&] { return !this->connections.empty(); });
      ldpp_dout(dpp, 4) << "ConnectionPool done waiting" << dendl;
      // 谓词成立后仍持有锁，可直接取走队首并移除空槽。
      conn = std::move(this->connections.front());
      this->connections.pop_front();
    }

    // 句柄记住来源池，返回时释放池锁，调用方在借用期间独占该连接。
    return {this, std::move(conn)};
  }
 private:
  // 保留创建新连接所需的状态，SQLite 工厂持有数据库地址和打开标志。
  Factory factory;
  // 从零开始累计工厂正常返回的次数，归还只改变空闲数，不释放创建名额。
  std::size_t total = 0;
};

} // namespace rgw::dbstore
