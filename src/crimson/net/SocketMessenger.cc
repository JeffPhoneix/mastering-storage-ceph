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

#include "SocketMessenger.h"

#include <seastar/core/sleep.hh>

#include <tuple>
#include <boost/functional/hash.hpp>
#include <fmt/os.h>
#include <fmt/std.h>

#include "auth/Auth.h"
#include "crimson/common/config_proxy.h" // for local_conf()
#include "Errors.h"
#include "Socket.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_ms);
  }
}

namespace crimson::net {

// 以创建时所在分片管理信使，分别保存分发限制和监听限制。
SocketMessenger::SocketMessenger(const entity_name_t& myname,
                                 const std::string& logic_name,
                                 uint32_t nonce,
                                 bool dispatch_only_on_this_shard,
                                 bool listen_on_primary_only)
  : sid{seastar::this_shard_id()},
    logic_name{logic_name},
    nonce{nonce},
    dispatch_only_on_sid{dispatch_only_on_this_shard},
    listen_on_primary_only{listen_on_primary_only},
    my_name{myname}
{}

// 析构必须回到创建分片，且不能遗留仍需异步销毁的监听器。
SocketMessenger::~SocketMessenger()
{
  logger().debug("~SocketMessenger: {}", logic_name);
  ceph_assert_always(seastar::this_shard_id() == sid);
  ceph_assert(!listener);
}

// 只为本端地址中的空白 IP 寻找同地址族的候选项。
bool SocketMessenger::set_addr_unknowns(const entity_addrvec_t &addrs)
{
  assert(seastar::this_shard_id() == sid);
  bool ret = false;

  // 在副本上逐项补全，遍历结束后统一更新本端地址。
  entity_addrvec_t newaddrs = my_addrs;
  for (auto& a : newaddrs.v) {
    // 已指定 IP 的地址保持不变。
    if (a.is_blank_ip()) {
      // 先保存协议类型、端口和实例标识，候选地址只提供主机信息。
      int type = a.get_type();
      int port = a.get_port();
      uint32_t nonce = a.get_nonce();
      // 从头寻找首个同族地址，不在不同地址族之间转换。
      for (auto& b : addrs.v) {
       if (a.get_family() == b.get_family()) {
         logger().debug(" assuming my addr {} matches provided addr {}", a, b);
         // 复制候选后恢复本地绑定信息，避免误用候选的监听端口。
         a = b;
         a.set_nonce(nonce);
         a.set_type(type);
         a.set_port(port);
         // 返回值记录至少一次匹配，当前地址无需再看后续候选。
         ret = true;
         break;
       }
      }
    }
  }
  my_addrs = newaddrs;
  return ret;
}

// 统一设置地址集合，确保各地址标识同一个信使实例。
void SocketMessenger::set_myaddrs(const entity_addrvec_t& addrs)
{
  assert(seastar::this_shard_id() == sid);
  my_addrs = addrs;
  // 即使地址来自对端观察，也要覆盖其携带的实例标识。
  for (auto& addr : my_addrs.v) {
    addr.nonce = nonce;
  }
}

// 为本次尝试准备分片监听器并将监听结果交给端口选择逻辑。
crimson::net::listen_ertr::future<>
SocketMessenger::do_listen(const entity_addrvec_t& addrs)
{
  // 当前监听入口要求首地址为 IPv4。
  ceph_assert(addrs.front().get_family() == AF_INET);
  // 先保存尝试地址，监听成功后启动路径从这里读取端口。
  set_myaddrs(addrs);
  return seastar::futurize_invoke([this] {
    // 仅首次尝试需要创建监听器，后续端口扫描复用原对象。
    if (!listener) {
      // 分发是否固定与在哪些分片绑定由两个开关分别控制。
      return ShardedServerSocket::create(
        dispatch_only_on_sid, listen_on_primary_only
      ).then([this] (auto _listener) {
        // 异步创建完成后保留指针，关闭时由信使负责销毁。
        listener = _listener;
      });
    } else {
      return seastar::now();
    }
  }).then([this] () -> listen_ertr::future<> {
    // 从已更新的本端地址取得本轮监听目标。
    const entity_addr_t listen_addr = get_myaddr();
    logger().debug("{} do_listen: try listen {}...", *this, listen_addr);
    // 若此时监听器已不存在，直接结束本轮且不再发起监听。
    if (!listener) {
      logger().warn("{} do_listen: listener doesn't exist", *this);
      return listen_ertr::now();
    }
    // 将具体绑定错误传回上层决定是否换端口。
    return listener->listen(listen_addr);
  });
}

// 一轮绑定只选一个二版地址，端口未指定时才逐个扫描。
SocketMessenger::bind_ertr::future<>
SocketMessenger::try_bind(const entity_addrvec_t& addrs,
                          uint32_t min_port, uint32_t max_port)
{
  // the classical OSD iterates over the addrvec and tries to listen on each
  // addr. crimson doesn't need to follow as there is a consensus we need to
  // worry only about proto v2.
  // 此路径要求单地址输入，不能照搬经典 OSD 的多地址循环。
  assert(addrs.size() == 1);
  auto addr = addrs.msgr2_addr();
  // 指定端口失败时交给外层重试，不能擅自改用其他端口。
  if (addr.get_port() != 0) {
    return do_listen(addrs).safe_then([this] {
      logger().info("{} try_bind: done", *this);
    });
  }
  // 最小和最大端口都在候选范围内。
  ceph_assert(min_port <= max_port);
  // 让当前端口跨异步监听调用存活，直到本轮有明确结果。
  return seastar::do_with(uint32_t(min_port),
                          [this, max_port, addr] (auto& port) {
    return seastar::repeat_until_value([this, max_port, addr, &port] {
      // 每次从原地址构造候选，只替换端口。
      auto to_bind = addr;
      to_bind.set_port(port);
      // 等本次监听结束后再决定是否继续，避免同时覆盖本端地址。
      return do_listen(entity_addrvec_t{to_bind}
      ).safe_then([this] () -> seastar::future<std::optional<std::error_code>> {
        logger().info("{} try_bind: done", *this);
        // 有值且错误码为零表示扫描成功，立即结束循环。
        return seastar::make_ready_future<std::optional<std::error_code>>(
          std::make_optional<std::error_code>(std::error_code{/* success! */}));
      }, listen_ertr::all_same_way([this, max_port, &port]
                                   (const std::error_code& e) mutable
                                   -> seastar::future<std::optional<std::error_code>> {
        logger().trace("{} try_bind: {} got error {}", *this, port, e);
        // 已尝试最后一个端口时保留该次错误交给调用者。
        if (port == max_port) {
          return seastar::make_ready_future<std::optional<std::error_code>>(
            std::make_optional<std::error_code>(e));
        }
        // 递增后返回空可选值，让循环尝试下一端口。
        ++port;
        return seastar::make_ready_future<std::optional<std::error_code>>(
          std::optional<std::error_code>{std::nullopt});
      }));
    }).then([] (const std::error_code e) -> bind_ertr::future<> {
      // 将循环携带的普通错误码还原为绑定接口的类型化结果。
      if (!e) {
        return bind_ertr::now(); // success!
      } else if (e == std::errc::address_in_use) {
        // 将地址占用还原为可由外层重试的绑定错误。
        return crimson::ct_error::address_in_use::make();
      } else if (e == std::errc::address_not_available) {
        return crimson::ct_error::address_not_available::make();
      }
      // 其余错误不在此监听接口声明的错误集合内。
      ceph_abort();
    });
  });
}

// 按配置重试整轮端口选择，首次尝试不扣重试次数。
SocketMessenger::bind_ertr::future<>
SocketMessenger::bind(const entity_addrvec_t& addrs)
{
  assert(seastar::this_shard_id() == sid);
  using crimson::common::local_conf;
  // 保存剩余重试次数供各轮失败回调共同更新。
  return seastar::do_with(int64_t{local_conf()->ms_bind_retry_count},
                          [this, addrs] (auto& count) {
    return seastar::repeat_until_value([this, addrs, &count] {
      assert(count >= 0);
      // 每次重试从配置范围起点重新扫描，显式端口仍保持原值。
      return try_bind(addrs,
                      local_conf()->ms_bind_port_min,
                      local_conf()->ms_bind_port_max)
      .safe_then([this] {
        logger().info("{} try_bind: done", *this);
        // 成功结果结束外层循环，不再经过延时。
        return seastar::make_ready_future<std::optional<std::error_code>>(
          std::make_optional<std::error_code>(std::error_code{/* success! */}));
      }, bind_ertr::all_same_way([this, &count] (const std::error_code error) {
        // 先判断再递减，因此配置为零仍会执行首次绑定。
        if (count-- > 0) {
	  logger().info("{} was unable to bind. Trying again in {} seconds",
                        *this, local_conf()->ms_bind_retry_delay);
          // 以秒为单位异步等待，期间让出当前分片。
          return seastar::sleep(
            std::chrono::seconds(local_conf()->ms_bind_retry_delay)
          ).then([] {
            // one more time, please
            // 空结果要求重新开始一轮绑定。
            return seastar::make_ready_future<std::optional<std::error_code>>(
              std::optional<std::error_code>{std::nullopt});
          });
        } else {
          logger().info("{} was unable to bind after {} attempts: {}",
                        *this, local_conf()->ms_bind_retry_count, error);
          // 预算耗尽后把最后一次绑定错误带出循环。
          return seastar::make_ready_future<std::optional<std::error_code>>(
            std::make_optional<std::error_code>(error));
        }
      }));
    }).then([] (const std::error_code error) -> bind_ertr::future<> {
      // 成功直接完成，失败保留地址占用与地址不可用的区别。
      if (!error) {
        return bind_ertr::now(); // success!
      } else if (error == std::errc::address_in_use) {
        return crimson::ct_error::address_in_use::make();
      } else if (error == std::errc::address_not_available) {
        return crimson::ct_error::address_not_available::make();
      }
      // 未识别的错误码违反绑定错误约定。
      ceph_abort();
    });
  });
}

// 在信使分片为每个接入套接字建立独立的握手对象。
seastar::future<> SocketMessenger::accept(
    SocketFRef &&socket, const entity_addr_t &peer_addr)
{
  assert(seastar::this_shard_id() == sid);
  // 新连接借用现有分发链，握手期间由接入集合保留。
  SocketConnectionRef conn =
    seastar::make_shared<SocketConnection>(*this, dispatchers);
  // 移交套接字后立即返回，接入握手仍在后台进行。
  conn->start_accept(std::move(socket), peer_addr);
  return seastar::now();
}

// 先安装消息处理器，再让监听器把新套接字交给信使。
seastar::future<> SocketMessenger::start(
    const dispatchers_t& _dispatchers) {
  assert(seastar::this_shard_id() == sid);

  dispatchers.assign(_dispatchers);
  // 未绑定的主动连接方只需安装分发链即可完成启动。
  if (listener) {
    // make sure we have already bound to a valid address
    // 开始接入前应已确定二版协议及实际监听端口。
    ceph_assert(get_myaddr().is_msgr2());
    ceph_assert(get_myaddr().get_port() > 0);

    // 每次接入都从套接字所在分片取得对端地址。
    return listener->accept([this](SocketRef _socket, entity_addr_t peer_addr) {
      assert(get_myaddr().is_msgr2());
      // 用跨分片引用保留套接字原有的释放归属。
      SocketFRef socket = seastar::make_foreign(std::move(_socket));
      // 固定分发时回调已在信使分片，可直接创建连接。
      if (listener->is_fixed_shard_dispatching()) {
        return accept(std::move(socket), peer_addr);
      } else {
        // 其他分片收到的新套接字先交给信使分片管理握手。
        return seastar::smp::submit_to(sid,
            [this, peer_addr, socket = std::move(socket)]() mutable {
          // 回调持有地址副本和套接字，直到接入路径接管。
          return accept(std::move(socket), peer_addr);
        });
      }
    });
  }
  return seastar::now();
}

// 主动建连按完整地址复用连接，返回引用不代表握手成功。
crimson::net::ConnectionRef
SocketMessenger::connect(const entity_addr_t& peer_addr, const entity_name_t& peer_name)
{
  assert(seastar::this_shard_id() == sid);

  // make sure we connect to a valid peer_addr
  // 拒绝旧协议地址，拨号还必须有确定的目标端口。
  if (!peer_addr.is_msgr2()) {
    ceph_abort_msg("ProtocolV1 is no longer supported");
  }
  ceph_assert(peer_addr.get_port() > 0);

  // 地址命中即可复用，正在握手或等待恢复的连接也可能命中。
  if (auto found = lookup_conn(peer_addr); found) {
    logger().debug("{} connect to existing", *found);
    // 为调用者创建本地共享包装，底层仍引用同一连接。
    return found->get_local_shared_foreign_from_this();
  }
  // 未命中才分配新的收发处理器和握手状态机。
  SocketConnectionRef conn =
    seastar::make_shared<SocketConnection>(*this, dispatchers);
  // 协议在启动异步拨号前登记地址，后续查询可以找到它。
  conn->start_connect(peer_addr, peer_name);
  return conn->get_local_shared_foreign_from_this();
}

// 批量停用同一对端实例在不同端口上的连接。
seastar::future<> SocketMessenger::mark_down_all_ports(const entity_addr_t& a)
{
  assert(seastar::this_shard_id() == sid);
  std::vector<SocketConnectionRef> found;
  // 先收集强引用，再异步停用，避免在遍历地址表时交错注销。
  for (auto& [addr, conn] : connections) {
    // 只忽略端口，协议类型、主机和实例标识仍须全部匹配。
    if (addr.get_type() == a.get_type() &&
        addr.is_same_host(a) &&
        addr.get_nonce() == a.get_nonce()) {
      found.push_back(conn);
    }
  }
  // 各连接可以归不同收发分片，分别投递并等待停用调用返回。
  return seastar::parallel_for_each(std::move(found), [](auto conn) {
    return seastar::smp::submit_to(conn->get_shard_id(), [c=conn.get()] {
      c->mark_down();
    // 原分片的延续持有连接，覆盖目标分片使用裸指针的时间。
    }).then([conn] {});
  });
}

// 先阻止新的接入，再分阶段等待握手、已登记及正在关闭的连接。
seastar::future<> SocketMessenger::shutdown()
{
  assert(seastar::this_shard_id() == sid);
  return seastar::futurize_invoke([this] {
    // 调用者应已停止向上层分发事件。
    assert(dispatchers.empty());
    if (listener) {
      // 先摘除监听入口，再等待各分片监听任务退出和对象销毁。
      auto d_listener = listener;
      listener = nullptr;
      return d_listener->shutdown_destroy();
    } else {
      return seastar::now();
    }
  // close all connections
  }).then([this] {
    // 逐个请求延后关闭，使注销动作避开容器遍历。
    return seastar::parallel_for_each(accepting_conns, [] (auto conn) {
      return conn->close_clean_yielded();
    });
  }).then([this] {
    // 接入集合排空后再处理按地址登记的连接。
    ceph_assert(accepting_conns.empty());
    return seastar::parallel_for_each(connections, [] (auto conn) {
      return conn.second->close_clean_yielded();
    });
  }).then([this] {
    // 等待已从前两类容器移除但仍在清理的连接。
    return seastar::parallel_for_each(closing_conns, [] (auto conn) {
      return conn->close_clean_yielded();
    });
  }).then([this] {
    // 确认地址表排空后才兑现单次等待信号。
    ceph_assert(connections.empty());
    shutdown_promise.set_value();
  });
}

// 按配置选用对端观察到的地址或本地套接字地址。
static entity_addr_t choose_addr(
  const entity_addr_t &peer_addr_for_me,
  const SocketConnection& conn)
{
  using crimson::common::local_conf;
  // XXX: a syscall is here
  // 条件初始化会先查询套接字，即使最终采用对端给出的地址。
  if (const auto local_addr = conn.get_local_address();
      local_conf()->ms_learn_addr_from_peer) {
    logger().info("{} peer {} says I am {} (socket says {})",
                  conn, conn.get_peer_socket_addr(), peer_addr_for_me,
                  local_addr);
    // 信任对端报告时直接交给调用者补齐本端属性。
    return peer_addr_for_me;
  } else {
    const auto local_addr_for_me = conn.get_local_address();
    logger().info("{} socket to {} says I am {} (peer says {})",
                  conn, conn.get_peer_socket_addr(),
                  local_addr, peer_addr_for_me);
    entity_addr_t addr;
    // 从本地套接字复制地址族和网络地址。
    addr.set_sockaddr(&local_addr_for_me.as_posix_sockaddr());
    return addr;
  }
}

// 首次握手补全或确认本端地址，后续握手只接受一致的报告。
void SocketMessenger::learned_addr(
    const entity_addr_t &peer_addr_for_me,
    const SocketConnection& conn)
{
  assert(seastar::this_shard_id() == sid);
  // 学习完成后不再覆盖地址，避免各连接改变已确定的本端身份。
  if (!need_addr) {
    // 通配类型可跳过协议类型比较，地址族和主机仍须匹配。
    if ((!get_myaddr().is_any() &&
         get_myaddr().get_type() != peer_addr_for_me.get_type()) ||
        get_myaddr().get_family() != peer_addr_for_me.get_family() ||
        !get_myaddr().is_same_host(peer_addr_for_me)) {
      logger().warn("{} peer_addr_for_me {} type/family/IP doesn't match myaddr {}",
                    conn, peer_addr_for_me, get_myaddr());
      // 将不一致作为对端地址错误交回握手流程。
      throw std::system_error(
          make_error_code(crimson::net::error::bad_peer_address));
    }
    return;
  }

  // 未绑定时没有可沿用的监听协议和端口。
  if (get_myaddr().get_type() == entity_addr_t::TYPE_NONE) {
    // Not bound
    // 选择本端主机地址后标成通配类型，端口零表示没有监听端口。
    auto addr = choose_addr(peer_addr_for_me, conn);
    addr.set_type(entity_addr_t::TYPE_ANY);
    addr.set_port(0);
    // 结束学习并通过统一入口写入本端实例标识。
    need_addr = false;
    set_myaddrs(entity_addrvec_t{addr});
    logger().info("{} learned myaddr={} (unbound)", conn, get_myaddr());
  } else {
    // Already bound
    // 已绑定且类型明确时，拒绝对端报告的不同协议类型。
    if (!get_myaddr().is_any() &&
        get_myaddr().get_type() != peer_addr_for_me.get_type()) {
      logger().warn("{} peer_addr_for_me {} type doesn't match myaddr {}",
                    conn, peer_addr_for_me, get_myaddr());
      throw std::system_error(
          make_error_code(crimson::net::error::bad_peer_address));
    }
    // 即使本地 IP 仍为空白，也不能更换已绑定的地址族。
    if (get_myaddr().get_family() != peer_addr_for_me.get_family()) {
      logger().warn("{} peer_addr_for_me {} family doesn't match myaddr {}",
                    conn, peer_addr_for_me, get_myaddr());
      throw std::system_error(
          make_error_code(crimson::net::error::bad_peer_address));
    }
    // 只有空白 IP 才需要选择新的主机地址。
    if (get_myaddr().is_blank_ip()) {
      auto addr = choose_addr(peer_addr_for_me, conn);
      // 保留绑定时的类型和端口，避免发布此连接的临时端口。
      addr.set_type(get_myaddr().get_type());
      addr.set_port(get_myaddr().get_port());
      need_addr = false;
      // 保存补全后的地址并使用本实例的标识。
      set_myaddrs(entity_addrvec_t{addr});
      logger().info("{} learned myaddr={} (blank IP)", conn, get_myaddr());
    // 已有明确 IP 时必须与对端所见主机一致。
    } else if (!get_myaddr().is_same_host(peer_addr_for_me)) {
      logger().warn("{} peer_addr_for_me {} IP doesn't match myaddr {}",
                    conn, peer_addr_for_me, get_myaddr());
      throw std::system_error(
          make_error_code(crimson::net::error::bad_peer_address));
    } else {
      // 已绑定地址验证通过，无须重写地址集合。
      need_addr = false;
    }
  }
}

// 按对端类型复制策略，没有专用条目时取默认策略。
SocketPolicy SocketMessenger::get_policy(entity_type_t peer_type) const
{
  assert(seastar::this_shard_id() == sid);
  return policy_set.get(peer_type);
}

// 在信使分片读取默认策略副本。
SocketPolicy SocketMessenger::get_default_policy() const
{
  assert(seastar::this_shard_id() == sid);
  return policy_set.get_default();
}

// 替换默认值，已有连接持有各自的策略副本。
void SocketMessenger::set_default_policy(const SocketPolicy& p)
{
  assert(seastar::this_shard_id() == sid);
  policy_set.set_default(p);
}

// 写入指定类型的策略条目，供后续握手查找。
void SocketMessenger::set_policy(entity_type_t peer_type,
				 const SocketPolicy& p)
{
  assert(seastar::this_shard_id() == sid);
  policy_set.set(peer_type, p);
}

// 将字节限流器装到查找到的策略，未单独配置该类型时会修改默认策略。
void SocketMessenger::set_policy_throttler(entity_type_t peer_type,
					   Throttle* throttle)
{
  assert(seastar::this_shard_id() == sid);
  // only byte throttler is used in OSD
  // 消息条数限流传空指针，收发侧仅申请字节额度。
  policy_set.set_throttlers(peer_type, throttle, nullptr);
}

// 在信使分片按完整地址查询，临时接入集合不参与匹配。
crimson::net::SocketConnectionRef SocketMessenger::lookup_conn(const entity_addr_t& addr)
{
  assert(seastar::this_shard_id() == sid);
  if (auto found = connections.find(addr);
      found != connections.end()) {
    // 返回共享引用，调用者可在后续异步操作中保留连接。
    return found->second;
  } else {
    // 空引用由主动建连路径解释为需要新建连接。
    return nullptr;
  }
}

// 暂存尚未从身份交换获知正式地址的接入连接。
void SocketMessenger::accept_conn(SocketConnectionRef conn)
{
  assert(seastar::this_shard_id() == sid);
  accepting_conns.insert(conn);
}

// 接入完成或放弃时解除临时持有。
void SocketMessenger::unaccept_conn(SocketConnectionRef conn)
{
  assert(seastar::this_shard_id() == sid);
  accepting_conns.erase(conn);
}

// 按协议确认的对端地址建立唯一映射。
void SocketMessenger::register_conn(SocketConnectionRef conn)
{
  assert(seastar::this_shard_id() == sid);
  // 插入不能覆盖旧连接，同地址竞争应先由协议层裁决。
  auto [i, added] = connections.emplace(conn->get_peer_addr(), conn);
  std::ignore = i;
  ceph_assert(added);
}

// 注销前核验对象身份，防止旧连接删除同地址的新连接。
void SocketMessenger::unregister_conn(SocketConnectionRef conn)
{
  assert(seastar::this_shard_id() == sid);
  ceph_assert(conn);
  // 先确认键存在，再比较当前映射的具体连接。
  auto found = connections.find(conn->get_peer_addr());
  ceph_assert(found != connections.end());
  ceph_assert(found->second == conn);
  connections.erase(found);
}

// 在移除原登记前保留关闭中的引用，便于停机等待。
void SocketMessenger::closing_conn(SocketConnectionRef conn)
{
  assert(seastar::this_shard_id() == sid);
  closing_conns.push_back(conn);
}

// 清理完成后移除所有指向此连接的关闭记录。
void SocketMessenger::closed_conn(SocketConnectionRef conn)
{
  assert(seastar::this_shard_id() == sid);
  // 逐项比较对象，删除时使用返回的后继迭代器以免跳过相邻记录。
  for (auto it = closing_conns.begin();
       it != closing_conns.end();) {
    if (*it == conn) {
      it = closing_conns.erase(it);
    } else {
      it++;
    }
  }
}

// 为握手分配信使级序号，重试时可带入对端已知的旧值。
uint32_t SocketMessenger::get_global_seq(uint32_t old)
{
  assert(seastar::this_shard_id() == sid);
  // 仅在对端进度更高时抬升基准，避免较旧报告使本地序号倒退。
  if (old > global_seq) {
    global_seq = old;
  }
  // 先递增再返回，初值为零时首次分配一。
  return ++global_seq;
}

} // namespace crimson::net
