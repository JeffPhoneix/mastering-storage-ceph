// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Socket.h"

#include <seastar/core/sleep.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/do_with.hh>
#include <seastar/net/packet.hh>

#include <span>

#include "crimson/common/config_proxy.h" // for local_conf()
#include "crimson/common/log.h"
#include "include/random.h" // for ceph::util::generate_random_number()
#include "Errors.h"

using crimson::common::local_conf;

namespace crimson::net {

namespace {

seastar::logger& logger() {
  return crimson::get_logger(ceph_subsys_ms);
}

// 输入流每次交出一段可共享底层存储的字节。
using tmp_buf = seastar::temporary_buffer<char>;
// 发送时借助网络包把缓冲链转换为输出流接受的片段。
using packet = seastar::net::packet;

// an input_stream consumer that reads buffer segments into a bufferlist up to
// the given number of remaining bytes
// 每次消费以本次定长读为界，超出的字节留给下一次读。
struct bufferlist_consumer {
  // 累积区由套接字持有，消费器只借用它。
  bufferlist& bl;
  // 每轮扣减实际取走的字节数，供流结束时检查短读。
  size_t& remaining;

  // 两个引用贯穿本轮异步消费，避免将进度留在回调副本中。
  bufferlist_consumer(bufferlist& bl, size_t& remaining)
    : bl(bl), remaining(remaining) {}

  // 返回值同时表达是否继续读取以及退回给流的尾段。
  using consumption_result_type = typename seastar::input_stream<char>::consumption_result_type;

  // consume some or all of a buffer segment
  // 依据剩余需求决定整段接管还是共享前缀。
  seastar::future<consumption_result_type> operator()(tmp_buf&& data) {
    // 整段都在本次请求范围内，可直接移交所有权。
    if (remaining >= data.size()) {
      // consume the whole buffer
      // 移动缓冲区之前先按原长度记账。
      remaining -= data.size();
      bl.append(buffer::create(std::move(data)));
      // 未读满时请求下一段，流提前结束由外层检查。
      if (remaining > 0) {
        // return none to request more segments
        return seastar::make_ready_future<consumption_result_type>(
            seastar::continue_consuming{});
      } else {
        // return an empty buffer to singal that we're done
        // 恰好读满时停止消费，无需退回任何字节。
        return seastar::make_ready_future<consumption_result_type>(
            consumption_result_type::stop_consuming_type({}));
      }
    }
    // 当前段跨过读取边界，只截取还缺的前缀。
    if (remaining > 0) {
      // consume the front
      // 共享前缀的存储，裁去输入视图中已交付的部分。
      bl.append(buffer::create(data.share(0, remaining)));
      data.trim_front(remaining);
      remaining = 0;
    }
    // give the rest back to signal that we're done
    // 把余下字节交还输入流，避免吞掉下一字段的开头。
    return seastar::make_ready_future<consumption_result_type>(
        consumption_result_type::stop_consuming_type{std::move(data)});
  };
};

seastar::future<> inject_delay()
{
  if (float delay_period = local_conf()->ms_inject_internal_delays;
      delay_period) {
    logger().debug("Socket::inject_delay: sleep for {}", delay_period);
    return seastar::sleep(
      std::chrono::milliseconds((int)(delay_period * 1000.0)));
  }
  return seastar::now();
}

void inject_failure()
{
  if (local_conf()->ms_inject_socket_failures) {
    uint64_t rand =
      ceph::util::generate_random_number<uint64_t>(1, RAND_MAX);
    if (rand % local_conf()->ms_inject_socket_failures == 0) {
      logger().warn("Socket::inject_failure: injecting socket failure");
      throw std::system_error(make_error_code(
        error::negotiation_failure));
    }
  }
}

} // anonymous namespace

// 在连接实际落地的分片创建流并固定其归属。
Socket::Socket(
    seastar::connected_socket &&_socket,
    side_t _side,
    uint16_t e_port,
    construct_tag)
  // 后续协议对象即使在别的分片，流也沿用这里的分片号。
  : sid{seastar::this_shard_id()},
    socket(std::move(_socket)),
    in(socket.input()),
    // the default buffer size 8192 is too small that may impact our write
    // performance. see seastar::net::connected_socket::output()
    // 输出缓冲设为每条连接 65536 字节。
    out(socket.output(65536)),
    socket_is_shutdown(false),
    side(_side),
    ephemeral_port(e_port)
{
  // 配置要求低延迟时禁用小包合并等待。
  if (local_conf()->ms_tcp_nodelay) {
    socket.set_nodelay(true);
  }
}

// 销毁必须回到创建分片，流的异步关闭由上层提前安排。
Socket::~Socket()
{
  assert(seastar::this_shard_id() == sid);
#ifndef NDEBUG
  assert(closed);
#endif
}

// 将多次输入拼成指定长度的缓冲链，任何短读都拒绝交付。
seastar::future<bufferlist>
Socket::read(size_t bytes)
{
  assert(seastar::this_shard_id() == sid);
#ifdef UNIT_TESTS_BUILT
  return try_trap_pre(next_trap_read).then([bytes, this] {
#endif
    // 空请求立即完成，避免触碰输入流或等待新数据。
    if (bytes == 0) {
      return seastar::make_ready_future<bufferlist>();
    }
    // 开始新一轮累积，清除上一次中途失败可能留下的段。
    r.buffer.clear();
    r.remaining = bytes;
    // 消费器借用成员保存进度，直到停止消费或输入结束。
    return in.consume(bufferlist_consumer{r.buffer, r.remaining}).then([this] {
      // 输入已经结束却仍缺字节，整次读取以流结束错误失败。
      if (r.remaining) { // throw on short reads
        throw std::system_error(make_error_code(error::read_eof));
      }
      inject_failure();
      return inject_delay().then([this] {
        // 完整缓冲链移交调用方，下一轮可复用成员。
        return seastar::make_ready_future<bufferlist>(std::move(r.buffer));
      });
    });
#ifdef UNIT_TESTS_BUILT
  }).then([this](auto buf) {
    return try_trap_post(next_trap_read
    ).then([buf = std::move(buf)]() mutable {
      return std::move(buf);
    });
  });
#endif
}

// 为要求单块内存的调用者读取精确字节数。
seastar::future<bufferptr>
Socket::read_exactly(size_t bytes) {
  assert(seastar::this_shard_id() == sid);
#ifdef UNIT_TESTS_BUILT
  return try_trap_pre(next_trap_read).then([bytes, this] {
#endif
    // 零长度直接返回空指针包装，不向流索取数据。
    if (bytes == 0) {
      return seastar::make_ready_future<bufferptr>();
    }
    // 由输入流合并跨段数据，回调再校验实际长度。
    return in.read_exactly(bytes).then([bytes](auto buf) {
      // 共享输入缓冲的所有权，使结果能活过本次回调。
      bufferptr ptr(buffer::create(buf.share()));
      // 即使底层正常返回，缺少尾部字节也按提前断流上报。
      if (ptr.length() < bytes) {
        throw std::system_error(make_error_code(error::read_eof));
      }
      inject_failure();
      return inject_delay(
      ).then([ptr = std::move(ptr)]() mutable {
        return seastar::make_ready_future<bufferptr>(std::move(ptr));
      });
    });
#ifdef UNIT_TESTS_BUILT
  }).then([this](auto ptr) {
    return try_trap_post(next_trap_read
    ).then([ptr = std::move(ptr)]() mutable {
      return std::move(ptr);
    });
  });
#endif
}

// 将缓冲链交给本分片输出流，刷新时机由上层选择。
seastar::future<>
Socket::write(bufferlist buf)
{
  assert(seastar::this_shard_id() == sid);
#ifdef UNIT_TESTS_BUILT
  return try_trap_pre(next_trap_write
  ).then([buf = std::move(buf), this]() mutable {
#endif
    inject_failure();
    return inject_delay(
    ).then([buf = std::move(buf), this]() mutable {
      // 把链中各段转为网络包持有的片段。
      packet p(std::move(buf));
      // 写接口只借用片段数组，保留数组到异步写完成。
      return seastar::do_with(p.release(), [this](auto& frags) {
        return out.write(std::span<seastar::temporary_buffer<char>>(frags));
      });
    });
#ifdef UNIT_TESTS_BUILT
  }).then([this] {
    return try_trap_post(next_trap_write);
  });
#endif
}

// 单独刷新此前积累的写入，允许多帧共用一次刷新。
seastar::future<>
Socket::flush()
{
  assert(seastar::this_shard_id() == sid);
  inject_failure();
  return inject_delay().then([this] {
    // 返回本地刷新结果，写错误会沿调用链传播。
    return out.flush();
  });
}

// 串联写入与刷新，写入失败时跳过刷新回调。
seastar::future<>
Socket::write_flush(bufferlist buf)
{
  assert(seastar::this_shard_id() == sid);
#ifdef UNIT_TESTS_BUILT
  return try_trap_pre(next_trap_write
  ).then([buf = std::move(buf), this]() mutable {
#endif
    inject_failure();
    return inject_delay(
    ).then([buf = std::move(buf), this]() mutable {
      // 接管待发数据，直至输出流完成对各片段的使用。
      packet p(std::move(buf));
      return seastar::do_with(p.release(), [this](auto& frags) {
        return out.write(std::span<seastar::temporary_buffer<char>>(frags));
      }).then([this] {
        // 只有全部片段写入成功才刷新本地流。
        return out.flush();
      });
    });
#ifdef UNIT_TESTS_BUILT
  }).then([this] {
    return try_trap_post(next_trap_write);
  });
#endif
}

// 在所属分片打断读写，稍后仍需关闭两条流。
void Socket::shutdown()
{
  assert(seastar::this_shard_id() == sid);
  // 先记录中止状态，随后唤醒可能阻塞的输入和输出操作。
  socket_is_shutdown = true;
  socket.shutdown_input();
  socket.shutdown_output();
}

// 关闭输出流时只容忍连接已断导致的两种系统错误。
static inline seastar::future<>
close_and_handle_errors(seastar::output_stream<char>& out)
{
  return out.close().handle_exception_type([](const std::system_error& e) {
    // 断管或连接复位可发生在先行中止之后，其他系统错误触发终止。
    if (e.code() != std::errc::broken_pipe &&
        e.code() != std::errc::connection_reset) {
      logger().error("Socket::close(): unexpected error {}", e.what());
      ceph_abort();
    }
    // can happen when out is already shutdown, ignore
  });
}

// 汇合两个方向的关闭结果，调用方据此安排销毁。
seastar::future<>
Socket::close()
{
  assert(seastar::this_shard_id() == sid);
#ifndef NDEBUG
  ceph_assert_always(!closed);
  closed = true;
#endif
  // 同时等待输入关闭和经过错误筛选的输出关闭。
  return seastar::when_all_succeed(
    inject_delay(),
    in.close(),
    close_and_handle_errors(out)
  ).then_unpack([] {
    return seastar::make_ready_future<>();
  // 未被输出侧容忍的关闭异常无法在此恢复。
  }).handle_exception([](auto eptr) {
    const char *e_what;
    try {
      std::rethrow_exception(eptr);
    } catch (std::exception &e) {
      e_what = e.what();
    }
    logger().error("Socket::close(): unexpected exception {}", e_what);
    ceph_abort();
  });
}

// 在当前分片建立到指定对端的传输连接。
seastar::future<SocketRef>
Socket::connect(const entity_addr_t &peer_addr)
{
  inject_failure();
  return inject_delay(
  ).then([peer_addr] {
    // 从信使地址提取 IPv4 端点，等待底层连接就绪。
    return seastar::connect(peer_addr.in4_addr());
  }).then([peer_addr](seastar::connected_socket socket) {
    // 主动端暂不知道自己的临时端口，留待握手补录。
    auto ret = std::make_unique<Socket>(
      std::move(socket), side_t::connector, 0, construct_tag{});
    logger().debug("Socket::connect(): connected to {}, socket {}",
                   peer_addr, fmt::ptr(ret.get()));
    return ret;
  });
}

#ifdef UNIT_TESTS_BUILT
void Socket::set_trap(bp_type_t type, bp_action_t action, socket_blocker* blocker_) {
  assert(seastar::this_shard_id() == sid);
  blocker = blocker_;
  if (type == bp_type_t::READ) {
    ceph_assert_always(next_trap_read == bp_action_t::CONTINUE);
    next_trap_read = action;
  } else { // type == bp_type_t::WRITE
    if (next_trap_write == bp_action_t::CONTINUE) {
      next_trap_write = action;
    } else if (next_trap_write == bp_action_t::FAULT) {
      // do_sweep_messages() may combine multiple write events into one socket write
      ceph_assert_always(action == bp_action_t::FAULT || action == bp_action_t::CONTINUE);
    } else {
      ceph_abort();
    }
  }
}

seastar::future<>
Socket::try_trap_pre(bp_action_t& trap) {
  auto action = trap;
  trap = bp_action_t::CONTINUE;
  switch (action) {
   case bp_action_t::CONTINUE:
    break;
   case bp_action_t::FAULT:
    logger().info("[Test] got FAULT");
    throw std::system_error(make_error_code(error::negotiation_failure));
   case bp_action_t::BLOCK:
    logger().info("[Test] got BLOCK");
    return blocker->block();
   case bp_action_t::STALL:
    trap = action;
    break;
   default:
    ceph_abort_msg("unexpected action from trap");
  }
  return seastar::make_ready_future<>();
}

seastar::future<>
Socket::try_trap_post(bp_action_t& trap) {
  auto action = trap;
  trap = bp_action_t::CONTINUE;
  switch (action) {
   case bp_action_t::CONTINUE:
    break;
   case bp_action_t::STALL:
    logger().info("[Test] got STALL and block");
    force_shutdown();
    return blocker->block();
   default:
    ceph_abort_msg("unexpected action from trap");
  }
  return seastar::make_ready_future<>();
}
#endif

// 所有分片副本共享同一主分片号及两项接入策略。
ShardedServerSocket::ShardedServerSocket(
    seastar::shard_id sid,
    bool dispatch_only_on_primary_sid,
    bool listen_on_primary_only,
    construct_tag)
  : primary_sid{sid},
    dispatch_only_on_primary_sid{dispatch_only_on_primary_sid},
    listen_on_primary_only{listen_on_primary_only}
{
}

// 停止服务前应已排空接入并撤下各分片监听器。
ShardedServerSocket::~ShardedServerSocket()
{
  assert(!listener);
  // detect whether user have called destroy() properly
  ceph_assert_always(!service);
}

// 由主分片发起绑定，按监听策略收集各参与者的结果。
listen_ertr::future<>
ShardedServerSocket::listen(entity_addr_t addr)
{
  ceph_assert_always(seastar::this_shard_id() == primary_sid);
  logger().debug("ShardedServerSocket({})::listen()...", addr);
  // 每个参与分片独立更新自己的监听句柄。
  auto bind_on_shard = [addr](auto& ss) {
    // 重新绑定前先中止旧的接入等待，再释放旧句柄。
    if (ss.listener) {
      ss.listener->abort_accept();
      ss.listener.reset();
    }
    // 记录完整信使地址，底层监听只使用其中的网络端点。
    ss.listen_addr = addr;
    seastar::socket_address s_addr(addr.in4_addr());
    seastar::listen_options lo;
    // 允许复用本地地址，固定分发时另指定接收连接的处理器。
    lo.reuse_address = true;
    // 固定回调落点与选择哪些分片注册监听是两个决定。
    if (ss.dispatch_only_on_primary_sid) {
      lo.set_fixed_cpu(ss.primary_sid);
    }
    // 在目标分片保存句柄，供稍后启动接入循环。
    ss.listener = seastar::listen(s_addr, lo);
  };
  // The kernel listen socket lives on reactor 0. A per-reactor messenger
  // also registers on its own reactor so accepted connections are handed
  // there. Listening on every reactor races the other messengers and
  // exhausts ms_bind_port_min..max.
  seastar::future<> bound = seastar::now();
  // 限制监听范围要求新连接都交给主分片。
  if (listen_on_primary_only) {
    ceph_assert_always(dispatch_only_on_primary_sid);
    // 主分片就是零号分片时只需绑定一次。
    if (primary_sid == 0) {
      bound = this->container().invoke_on(0, bind_on_shard);
    } else {
      // 零号分片负责内核监听，非零主分片也要注册以接收连接。
      bound = seastar::when_all_succeed(
        this->container().invoke_on(0, bind_on_shard),
        this->container().invoke_on(primary_sid, bind_on_shard)
      ).discard_result();
    }
  } else {
    // 共享监听模式让所有分片都参与绑定。
    bound = this->container().invoke_on_all(bind_on_shard);
  }
  // 全部绑定成功才报告成功，部分失败时已绑定的句柄留待重绑或停服清理。
  return bound.then([] {
    return listen_ertr::now();
  }).handle_exception_type(
    [addr](const std::system_error& e) -> listen_ertr::future<> {
    // 端口冲突返回可识别的错误，供上层选择其他端口。
    if (e.code() == std::errc::address_in_use) {
      logger().debug("ShardedServerSocket({})::listen(): address in use", addr);
      return crimson::ct_error::address_in_use::make();
    // 本机无法使用指定地址时单独上报，避免误判为端口冲突。
    } else if (e.code() == std::errc::address_not_available) {
      logger().debug("ShardedServerSocket({})::listen(): address not available",
                     addr);
      return crimson::ct_error::address_not_available::make();
    }
    logger().error("ShardedServerSocket({})::listen(): "
                   "got unexpeted error {}", addr, e.what());
    // 其余系统错误不在监听接口的可恢复集合内。
    ceph_abort();
  });
}

// 在已绑定的各分片启动后台循环，每次接入独立移交。
seastar::future<>
ShardedServerSocket::accept(accept_func_t &&_fn_accept)
{
  ceph_assert_always(seastar::this_shard_id() == primary_sid);
  logger().debug("ShardedServerSocket({})::accept()...", listen_addr);
  // 广播安装回调，返回值仅等待各分片完成启动。
  return this->container().invoke_on_all([_fn_accept](auto &ss) {
    // 限制监听时跳过既非零号也非主分片的实例。
    if (ss.listen_on_primary_only &&
        seastar::this_shard_id() != 0 &&
        seastar::this_shard_id() != ss.primary_sid) {
      return;
    }
    assert(ss.listener);
    // 留下回调副本，供启动调用返回后继续接收新连接。
    ss.fn_accept = _fn_accept;
    // gate accepting
    // ShardedServerSocket::shutdown() will drain the continuations in the gate
    // so ignore the returned future
    // 外层门跟踪整个循环，关闭时必须等最后一次接入等待退出。
    std::ignore = seastar::with_gate(ss.shutdown_gate, [&ss] {
      // 每轮等待一条连接，发起移交后即可接收下一条。
      return seastar::keep_doing([&ss] {
        return ss.listener->accept(
        ).then([&ss](seastar::accept_result accept_result) {
#ifndef NDEBUG
          if (ss.dispatch_only_on_primary_sid) {
            // see seastar::listen_options::set_fixed_cpu()
            ceph_assert_always(seastar::this_shard_id() == ss.primary_sid);
          }
#endif
          // 取出连接与对端实际源地址，此时尚不知道对端公布的服务地址。
          auto [socket, paddr] = std::move(accept_result);
          entity_addr_t peer_addr;
          peer_addr.set_sockaddr(&paddr.as_posix_sockaddr());
          // 从监听地址补上协议类型，源端口则保留为对端临时端口。
          peer_addr.set_type(ss.listen_addr.get_type());
          // 在接入回调所在分片构造套接字，确定后续流操作的归属。
          SocketRef _socket = std::make_unique<Socket>(
              std::move(socket), Socket::side_t::acceptor,
              peer_addr.get_port(), Socket::construct_tag{});
          logger().debug("ShardedServerSocket({})::accept(): accepted peer {}, "
                         "socket {}, dispatch_only_on_primary_sid = {}",
                         ss.listen_addr, peer_addr, fmt::ptr(_socket.get()),
                         ss.dispatch_only_on_primary_sid);
          // 内层门单独跟踪移交，循环结束时仍可能有回调尚未返回。
          std::ignore = seastar::with_gate(
              ss.shutdown_gate,
              [socket=std::move(_socket), peer_addr, &ss]() mutable {
            // 信使在自己的分片启动握手后即返回，监听侧只等移交，握手由协议的门跟踪。
            return ss.fn_accept(std::move(socket), peer_addr
            // 接入回调泄出的异常被视为致命错误，握手失败由协议层另行处理。
            ).handle_exception([&ss, peer_addr](auto eptr) {
              const char *e_what;
              try {
                std::rethrow_exception(eptr);
              } catch (std::exception &e) {
                e_what = e.what();
              }
              logger().error("ShardedServerSocket({})::accept(): "
                             "fn_accept(s, {}) got unexpected exception {}",
                             ss.listen_addr, peer_addr, e_what);
              ceph_abort();
            });
          });
        });
      }).handle_exception_type([&ss](const std::system_error& e) {
        // 中止接入或监听参数失效时正常结束循环。
        if (e.code() == std::errc::connection_aborted ||
            e.code() == std::errc::invalid_argument) {
          logger().debug("ShardedServerSocket({})::accept(): stopped ({})",
                         ss.listen_addr, e.what());
        } else {
          // 其他接入错误传给下游终止路径。
          throw;
        }
      }).handle_exception([&ss](auto eptr) {
        const char *e_what;
        try {
          std::rethrow_exception(eptr);
        } catch (std::exception &e) {
          e_what = e.what();
        }
        logger().error("ShardedServerSocket({})::accept(): "
                       "got unexpected exception {}", ss.listen_addr, e_what);
        ceph_abort();
      });
    });
  });
}

// 先让所有分片停止接入并排空回调，再释放监听和服务。
seastar::future<>
ShardedServerSocket::shutdown_destroy()
{
  assert(seastar::this_shard_id() == primary_sid);
  logger().debug("ShardedServerSocket({})::shutdown_destroy()...", listen_addr);
  // shutdown shards
  return this->container().invoke_on_all([](auto& ss) {
    // 未参与监听的分片没有待中止的接入操作。
    if (ss.listener) {
      ss.listener->abort_accept();
    }
    // 等本地循环和已启动的移交全部结束。
    return ss.shutdown_gate.close();
  }).then([this] {
    // destroy shards
    // 所有分片均已排空，此时才清除地址并释放监听句柄。
    return this->container().invoke_on_all([](auto& ss) {
      assert(ss.shutdown_gate.is_closed());
      ss.listen_addr = entity_addr_t();
      ss.listener.reset();
    });
  }).then([this] {
    // stop the sharded service: we should only construct/stop shards on #0
    // 回到持有容器的零号分片停止整个服务。
    return this->container().invoke_on(0, [](auto& ss) {
      assert(ss.service);
      // 将容器移入最终回调，确保停止过程一直有所有者。
      return ss.service->stop().finally([cleanup = std::move(ss.service)] {});
    });
  });
}

// 在零号分片创建容器，再把调用分片的实例交给信使。
seastar::future<ShardedServerSocket*>
ShardedServerSocket::create(bool dispatch_only_on_this_shard,
                             bool listen_on_primary_only)
{
  // 创建方决定主分片，不能用随后执行启动的分片号代替。
  auto primary_sid = seastar::this_shard_id();
  // start the sharded service: we should only construct/stop shards on #0
  return seastar::smp::submit_to(0, [primary_sid, dispatch_only_on_this_shard,
                                     listen_on_primary_only] {
    auto service = std::make_unique<sharded_service_t>();
    // 将同一组策略传给各分片的本地实例。
    return service->start(
        primary_sid, dispatch_only_on_this_shard, listen_on_primary_only,
        construct_tag{}
    ).then([service = std::move(service)]() mutable {
      auto p_shard = service.get();
      // 由零号实例接管容器，保留裸指针供返回路径选择本地实例。
      p_shard->local().service = std::move(service);
      return p_shard;
    });
  }).then([](auto p_shard) {
    // 回调已回到发起分片，取得该分片上的管理入口。
    return &p_shard->local();
  });
}

} // namespace crimson::net
