// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ProtocolV2.h"

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>
#include "include/msgr.h"
#include "include/random.h"
#include "msg/msg_fmt.h"

#include "crimson/auth/AuthClient.h"
#include "crimson/auth/AuthServer.h"
#include "crimson/common/formatter.h"
#include "crimson/common/log.h"

#include "Errors.h"
#include "SocketMessenger.h"

using namespace ceph::msgr::v2;
using crimson::common::local_conf;

namespace {

// TODO: CEPH_MSGR2_FEATURE_COMPRESSION
// 横幅只公布当前实现支持的协议修订位，压缩位未启用。
const uint64_t CRIMSON_MSGR2_SUPPORTED_FEATURES =
  (CEPH_MSGR2_FEATURE_REVISION_1 |
   // CEPH_MSGR2_FEATURE_COMPRESSION |
   UINT64_C(0));

// Log levels in V2 Protocol:
// * error level, something error that cause connection to terminate:
//   - fatal errors;
//   - bugs;
// * warn level: something unusual that identifies connection fault or replacement:
//   - unstable network;
//   - incompatible peer;
//   - auth failure;
//   - connection race;
//   - connection reset;
// * info level, something very important to show connection lifecycle,
//   which doesn't happen very frequently;
// * debug level, important logs for debugging, including:
//   - all the messages sent/received (-->/<==);
//   - all the frames exchanged (WRITE/GOT);
//   - important fields updated (UPDATE);
//   - connection state transitions (TRIGGER);
// * trace level, trivial logs showing:
//   - the exact bytes being sent/received (SEND/RECV(bytes));
//   - detailed information of sub-frames;
//   - integrity checks;
//   - etc.
seastar::logger& logger() {
  return crimson::get_logger(ceph_subsys_ms);
}

// 把协商失败抛给当前阶段，由该阶段决定关闭还是重试。
[[noreturn]] void abort_in_fault() {
  throw std::system_error(make_error_code(crimson::net::error::negotiation_failure));
}

// 状态已被其他路径接管时用协议中止异常截断旧回调链。
[[noreturn]] void abort_protocol() {
  throw std::system_error(make_error_code(crimson::net::error::protocol_aborted));
}

// 先启动关闭再中断当前握手，避免后续回调继续提交状态。
#define ABORT_IN_CLOSE(is_dispatch_reset) { \
  do_close(is_dispatch_reset);              \
  abort_protocol();                         \
}

// 仅有一种合法后继帧时，先检查标签再按预期结构解码。
inline void expect_tag(const Tag& expected,
                       const Tag& actual,
                       crimson::net::SocketConnection& conn,
                       const char *where) {
  // 帧类型与当前阶段不符，本轮协商不能继续。
  if (actual != expected) {
    logger().warn("{} {} received wrong tag: {}, expected {}",
                  conn, where,
                  static_cast<uint32_t>(actual),
                  static_cast<uint32_t>(expected));
    abort_in_fault();
  }
}

// 多种合法回复均未匹配时走统一的协商错误路径。
inline void unexpected_tag(const Tag& unexpected,
                           crimson::net::SocketConnection& conn,
                           const char *where) {
  logger().warn("{} {} received unexpected tag: {}",
                conn, where, static_cast<uint32_t>(unexpected));
  abort_in_fault();
}

// 客户端会话标识从非零范围选取，零留给没有标识的情形。
inline uint64_t generate_client_cookie() {
  return ceph::util::generate_random_number<uint64_t>(
      1, std::numeric_limits<uint64_t>::max());
}

} // namespace anonymous

namespace crimson::net {

// 用可取消的低精度定时等待控制下一次拨号。
seastar::future<> ProtocolV2::Timer::backoff(double seconds)
{
  logger().warn("{} waiting {} seconds ...", conn, seconds);
  // 取消旧等待后再记住本轮秒数，供下次指数退避使用。
  cancel();
  last_dur_ = seconds;
  // 每轮使用独立的中止源，旧轮的取消不影响新等待。
  as = seastar::abort_source();
  // 将带小数的秒数换算成低精度时钟的刻度。
  auto dur = std::chrono::duration_cast<seastar::lowres_clock::duration>(
      std::chrono::duration<double>(seconds));
  // 休眠期间让出执行权，取消时不能继续执行到期后的拨号。
  return seastar::sleep_abortable(dur, *as
  ).handle_exception_type([this] (const seastar::sleep_aborted& e) {
    logger().debug("{} wait aborted", conn);
    // 将定时器取消转换为握手链识别的协议中止。
    abort_protocol();
  });
}

// 将控制状态绑定到这条连接，收发调度由配对的处理器承担。
ProtocolV2::ProtocolV2(SocketConnection& conn,
                       IOHandler &io_handler)
  : conn{conn},
    messenger{conn.messenger},
    io_handler{io_handler},
    // 初始帧组装器归握手侧，建立成功后才随开放指令交出。
    frame_assembler{FrameAssemblerV2::create(conn)},
    // 认证元数据随本次握手保存方法、连接模式及密钥。
    auth_meta{seastar::make_lw_shared<AuthConnectionMeta>()},
    protocol_timer{conn}
{
  // 在异步通知到达前用处理器当前的收发进度初始化快照。
  io_states = io_handler.get_states();
}

// 异步排空在关闭路径完成，析构函数本身不再发起任务。
ProtocolV2::~ProtocolV2() {}

// 主动端先登记逻辑连接，再在后台建立底层连接。
void ProtocolV2::start_connect(const entity_addr_t& _peer_addr,
                               const entity_name_t& _peer_name)
{
  // 连接表和协议状态由信使分片维护，入口只能启动一次。
  assert(seastar::this_shard_id() == conn.get_messenger_shard_id());
  ceph_assert(state == state_t::NONE);
  ceph_assert(!gate.is_closed());
  // 初次拨号以同一地址作为连接表标识和实际目标。
  conn.peer_addr = _peer_addr;
  conn.target_addr = _peer_addr;
  // 根据预期对端类型选定可靠性和特性要求。
  conn.set_peer_name(_peer_name);
  conn.policy = messenger.get_policy(_peer_name.type());
  // 为后续可能跨越多条传输连接的会话分配标识。
  client_cookie = generate_client_cookie();
  logger().info("{} ProtocolV2::start_connect(): peer_addr={}, peer_name={}, client_cookie=0x{:x}"
                " policy(lossy={}, server={}, standby={}, resetcheck={})",
                conn, _peer_addr, _peer_name, client_cookie,
                conn.policy.lossy, conn.policy.server,
                conn.policy.standby, conn.policy.resetcheck);
  // 提前注册使并发拨号和反向接入能找到正在握手的连接。
  messenger.register_conn(
    seastar::static_pointer_cast<SocketConnection>(conn.shared_from_this()));
  // 发起异步握手，此处返回时连接可能尚未建立。
  execute_connecting();
}

// 被动端在信使分片接管来自监听分片的套接字引用。
void ProtocolV2::start_accept(SocketFRef&& new_socket,
                              const entity_addr_t& _peer_addr)
{
  // 接入移交已回到信使分片，套接字的所属分片可以不同。
  assert(seastar::this_shard_id() == conn.get_messenger_shard_id());
  ceph_assert(state == state_t::NONE);
  // until we know better
  // 暂用带临时端口的源地址，等身份帧提供对端公布地址。
  conn.target_addr = _peer_addr;
  // 帧组装器接管外部分片引用，此时套接字存在且可用。
  frame_assembler->set_socket(std::move(new_socket));
  has_socket = true;
  is_socket_valid = true;
  logger().info("{} ProtocolV2::start_accept(): target_addr={}", conn, _peer_addr);
  // 身份尚未确认，先保存在接入集合中等待登记或关闭。
  messenger.accept_conn(
    seastar::static_pointer_cast<SocketConnection>(conn.shared_from_this()));

  // 把首个命令序号留给接入分片安装连接引用，后到的状态命令须等它先执行。
  auto cc_seq = crosscore.prepare_submit();
  gate.dispatch_in_background("set_accepted_sid", conn, [this, cc_seq] {
    // 以套接字所在分片为收发落点，同时传递连接保活引用。
    return io_handler.set_accepted_sid(
        cc_seq,
        frame_assembler->get_socket_shard_id(),
        seastar::make_foreign(conn.shared_from_this()));
  });

  // set_accepted_sid 已同步更新收发分片号，握手可与目标分片安装引用并行。
  execute_accepting();
}

// 第一阶段在信使分片更新状态，并登记稍后需要完成的收发交接。
void ProtocolV2::trigger_state_phase1(state_t new_state)
{
  ceph_assert_always(!gate.is_closed());
  // 重复进入同一状态会重复启动该阶段的后台任务。
  if (new_state == state) {
    logger().error("{} is not allowed to re-trigger state {}",
                   conn, get_state_name(state));
    ceph_abort();
  }
  // 关闭是终态，迟到的回调必须在调用此处之前退出。
  if (state == state_t::CLOSING) {
    logger().error("{} CLOSING is not allowed to trigger state {}",
                   conn, get_state_name(new_state));
    ceph_abort();
  }
  logger().debug("{} TRIGGER {}, was {}",
                 conn, get_state_name(new_state), get_state_name(state));

  // 离开就绪态时帧组装器仍归收发侧，先建立共享等待点。
  if (state == state_t::READY) {
    // from READY
    ceph_assert_always(!need_exit_io);
    ceph_assert_always(!pr_exit_io.has_value());
    // 标记第二阶段须提交一次退出请求，多个等待者共享其完成信号。
    need_exit_io = true;
    pr_exit_io = seastar::shared_promise<>();
  }

  // 只有会主动拨号的待机连接才需在出现待发消息时被唤醒。
  if (new_state == state_t::STANDBY && !conn.policy.server) {
    need_notify_out = true;
  } else {
    need_notify_out = false;
  }

  // 先发布新协议状态，让旧阶段的异步回调能识别自己已失效。
  state = new_state;
}

// 第二阶段把收发状态按序提交给已经确定的目标分片。
void ProtocolV2::trigger_state_phase2(
    state_t new_state, io_state_t new_io_state)
{
  // 两阶段之间可能等待过分片切换，提交时必须仍是目标状态。
  ceph_assert_always(new_state == state);
  ceph_assert_always(!gate.is_closed());
  ceph_assert_always(!pr_switch_io_shard.has_value());

  FrameAssemblerV2Ref fa;
  // 仅进入就绪态时才把帧组装器随开放命令移出握手侧。
  if (new_state == state_t::READY) {
    assert(new_io_state == io_state_t::open);
    // 正常收发直接操作流，处理器必须与套接字同分片。
    assert(io_handler.get_shard_id() ==
           frame_assembler->get_socket_shard_id());
    // 先变更组装器的执行归属，再转交独占引用。
    frame_assembler->set_shard_id(io_handler.get_shard_id());
    fa = std::move(frame_assembler);
  } else {
    assert(new_io_state != io_state_t::open);
  }

  // 跨分片命令使用独立序号，避免调度先后改变状态更新顺序。
  auto cc_seq = crosscore.prepare_submit();
  logger().debug("{} send {} IOHandler::set_io_state(): new_state={}, new_io_state={}, "
                 "fa={}, set_notify_out={}",
                 conn, cc_seq, get_state_name(new_state), new_io_state,
                 fa ? fmt::format("(sid={})", fa->get_shard_id()) : "N/A",
                 need_notify_out);
  // 后台任务由关闭门跟踪，协议状态更新无需阻塞等待远端。
  gate.dispatch_in_background(
      "set_io_state", conn,
      [this, cc_seq, new_io_state, fa=std::move(fa)]() mutable {
    // 在处理器当前分片应用封存的状态和唤醒选项。
    return seastar::smp::submit_to(
        io_handler.get_shard_id(),
        [this, cc_seq, new_io_state,
         fa=std::move(fa), set_notify_out=need_notify_out]() mutable {
      // 处理器按序开放、暂停或丢弃收发，只有开放时收到组装器。
      return io_handler.set_io_state(
          cc_seq, new_io_state, std::move(fa), set_notify_out);
    });
  });

  // 从就绪态退出还要等读写循环实际停止。
  if (need_exit_io) {
    // from READY
    // 退出请求排在暂停或丢弃命令之后。
    auto cc_seq = crosscore.prepare_submit();
    logger().debug("{} send {} IOHandler::wait_io_exit_dispatching() ...",
                   conn, cc_seq);
    assert(pr_exit_io.has_value());
    assert(new_io_state != io_state_t::open);
    // 清除待提交标志，尚未完成的退出仍由共享承诺表示。
    need_exit_io = false;
    gate.dispatch_in_background("exit_io", conn, [this, cc_seq] {
      return seastar::smp::submit_to(
          io_handler.get_shard_id(), [this, cc_seq] {
        // 等处理器交还组装器和停止时的收发快照。
        return io_handler.wait_io_exit_dispatching(cc_seq);
      }).then([this, cc_seq](auto ret) {
        logger().debug("{} finish {} IOHandler::wait_io_exit_dispatching(), {}",
                       conn, cc_seq, ret.io_states);
        // 回到信使分片接管组装器，旧套接字此时必须已失效。
        frame_assembler = std::move(ret.frame_assembler);
        assert(seastar::this_shard_id() == conn.get_messenger_shard_id());
        ceph_assert_always(
            seastar::this_shard_id() == frame_assembler->get_shard_id());
        ceph_assert_always(!frame_assembler->is_socket_valid());
        assert(!need_exit_io);
        // 先更新最终进度再唤醒重连、替换或关闭路径。
        io_states = ret.io_states;
        pr_exit_io->set_value();
        // 后续等待者可直接通过，下一轮退出会建立新的承诺。
        pr_exit_io = std::nullopt;
      });
    });
  }
}

// 根据失败所属阶段、连接策略及待发进度选择恢复路径。
void ProtocolV2::fault(
    state_t expected_state,
    const char *where,
    std::exception_ptr eptr)
{
  // 初始接入尚无可恢复的会话，其异常由接入路径自行关闭。
  assert(expected_state == state_t::CONNECTING ||
         expected_state == state_t::ESTABLISHING ||
         expected_state == state_t::REPLACING ||
         expected_state == state_t::READY);
  const char *e_what;
  try {
    std::rethrow_exception(eptr);
  } catch (std::exception &e) {
    e_what = e.what();
  }

  // 异步错误可能晚于替换或关闭，旧阶段不能再次改变当前状态。
  if (state != expected_state) {
    logger().info("{} protocol {} {} is aborted at inconsistent {} -- {}",
                  conn,
                  get_state_name(expected_state),
                  where,
                  get_state_name(state),
                  e_what);
#ifndef NDEBUG
    if (expected_state == state_t::REPLACING) {
      assert(state == state_t::CLOSING);
    } else if (expected_state == state_t::READY) {
      assert(state == state_t::CLOSING ||
             state == state_t::REPLACING ||
             state == state_t::CONNECTING ||
             state == state_t::STANDBY);
    } else {
      assert(state == state_t::CLOSING ||
             state == state_t::REPLACING);
    }
#endif
    return;
  }
  assert(state == expected_state);

  // 有损连接在拨号阶段以外出错就关闭并请求重置通知。
  if (state != state_t::CONNECTING && conn.policy.lossy) {
    // socket will be shutdown in do_close()
    logger().info("{} protocol {} {} fault on lossy channel, going to CLOSING -- {}",
                  conn, get_state_name(state), where, e_what);
    do_close(true);
    return;
  }

  // 拨号可能在获得套接字之前失败，也可能留下已中止的句柄。
  if (likely(has_socket)) {
    // 握手侧只中止仍可用的套接字，就绪态故障由收发侧先行中止。
    if (likely(is_socket_valid)) {
      ceph_assert_always(state != state_t::READY);
      // 让原分片打断读写，保留句柄供稍后替换或关闭。
      frame_assembler->shutdown_socket<true>(&gate);
      is_socket_valid = false;
    } else {
      ceph_assert_always(state != state_t::ESTABLISHING);
    }
  } else { // !has_socket
    ceph_assert_always(state == state_t::CONNECTING);
    assert(!is_socket_valid);
  }

  // 服务端直接待机，主动端须允许待机且快照中没有待发工作或未确认消息。
  // 待发工作还包括到期的确认、保活请求和保活应答。
  if (conn.policy.server ||
      (conn.policy.standby && !io_states.is_out_queued_or_sent())) {
    if (conn.policy.server) {
      logger().info("{} protocol {} {} fault as server, going to STANDBY {} -- {}",
                    conn,
                    get_state_name(state),
                    where,
                    io_states,
                    e_what);
    } else {
      logger().info("{} protocol {} {} fault with nothing to send, going to STANDBY {} -- {}",
                    conn,
                    get_state_name(state),
                    where,
                    io_states,
                    e_what);
    }
    // 暂停收发并保留逻辑连接，等待接入或发送事件。
    execute_standby();
  // 拨号或替换本身失败时先退避，避免连续发起连接。
  } else if (state == state_t::CONNECTING ||
             state == state_t::REPLACING) {
    logger().info("{} protocol {} {} fault, going to WAIT {} -- {}",
                  conn,
                  get_state_name(state),
                  where,
                  io_states,
                  e_what);
    // 普通故障按历史等待时长递增，未强制使用最大间隔。
    execute_wait(false);
  } else {
    assert(state == state_t::READY ||
           state == state_t::ESTABLISHING);
    logger().info("{} protocol {} {} fault, going to CONNECTING {} -- {}",
                  conn,
                  get_state_name(state),
                  where,
                  io_states,
                  e_what);
    // 就绪或建立阶段首次故障且有主动恢复需求时直接拨号。
    execute_connecting();
  }
}

// 重置会话协商进度，并让收发侧按同一重置强度更新队列。
void ProtocolV2::reset_session(bool full)
{
  // 两种重置都放弃服务端标识和重连序号，下一步重新交换身份。
  server_cookie = 0;
  connect_seq = 0;
  // 完全重置还更换客户端标识，丢弃旧对端全局序号。
  if (full) {
    client_cookie = generate_client_cookie();
    peer_global_seq = 0;
  }

  auto cc_seq = crosscore.prepare_submit();
  logger().debug("{} send {} IOHandler::reset_session({})",
                 conn, cc_seq, full);
  // 先更新本地判断所用快照，再按序异步修改真实队列。
  io_states.reset_session(full);
  gate.dispatch_in_background(
      "reset_session", conn, [this, cc_seq, full] {
    return seastar::smp::submit_to(
        io_handler.get_shard_id(), [this, cc_seq, full] {
      // 两种重置都清零接收进度，完全重置还清空发送状态，未进入 drop 时才通知上层。
      return io_handler.reset_session(cc_seq, full);
    });
  });
  // user can make changes
}

// 双方交换协议横幅和问候帧，返回对端类型及它观察到的本端地址。
seastar::future<std::tuple<entity_type_t, entity_addr_t>>
ProtocolV2::banner_exchange(bool is_connect)
{
  // 1. prepare and send banner
  bufferlist banner_payload;
  // 依次编码支持位和必需位，供对端双向检查兼容性。
  encode((uint64_t)CRIMSON_MSGR2_SUPPORTED_FEATURES, banner_payload, 0);
  encode((uint64_t)CEPH_MSGR2_REQUIRED_FEATURES, banner_payload, 0);

  bufferlist bl;
  // 固定前缀之后是十六位载荷字节数，再接特性位图。
  bl.append(CEPH_BANNER_V2_PREFIX, strlen(CEPH_BANNER_V2_PREFIX));
  auto len_payload = static_cast<uint16_t>(banner_payload.length());
  encode(len_payload, bl, 0);
  // 拼好横幅后先写出并刷新，双方才能继续读取对方横幅。
  bl.claim_append(banner_payload);
  logger().debug("{} SEND({}) banner: len_payload={}, supported=0x{:x}, "
                 "required=0x{:x}, banner=\"{}\"",
                 conn, bl.length(), len_payload,
                 CRIMSON_MSGR2_SUPPORTED_FEATURES,
                 CEPH_MSGR2_REQUIRED_FEATURES,
                 CEPH_BANNER_V2_PREFIX);
#ifdef UNIT_TESTS_BUILT
  return frame_assembler->intercept_frame(custom_bp_t::BANNER_WRITE, true
  ).then([this, bl=std::move(bl)]() mutable {
    return frame_assembler->write_flush(std::move(bl));
  }
#else
  return frame_assembler->write_flush(std::move(bl)
#endif
  ).then([this] {
    // 2. read peer banner
    // 先定长读取前缀和小端长度字段，尚不假定载荷大小。
    unsigned banner_len = strlen(CEPH_BANNER_V2_PREFIX) + sizeof(ceph_le16);
#ifdef UNIT_TESTS_BUILT
    return frame_assembler->intercept_frame(custom_bp_t::BANNER_READ, false
    ).then([this, banner_len] {
      return frame_assembler->read_exactly(banner_len);
    });
#else
    return frame_assembler->read_exactly(banner_len);
#endif
  }).then([this](auto bptr) {
    // 3. process peer banner and read banner_payload
    unsigned banner_prefix_len = strlen(CEPH_BANNER_V2_PREFIX);
    logger().debug("{} RECV({}) banner: \"{}\"",
                   conn, bptr.length(),
                   std::string(bptr.c_str(), banner_prefix_len));

    // 旧版前缀和非法前缀均使本轮协商失败，此处不回退版本。
    if (memcmp(bptr.c_str(), CEPH_BANNER_V2_PREFIX, banner_prefix_len) != 0) {
      if (memcmp(bptr.c_str(), CEPH_BANNER, strlen(CEPH_BANNER)) == 0) {
        logger().warn("{} peer is using V1 protocol", conn);
      } else {
        logger().warn("{} peer sent bad banner", conn);
      }
      abort_in_fault();
    }

    // 将缓冲视图移过前缀，只留下长度字段供解码。
    bptr.set_offset(bptr.offset() + banner_prefix_len);
    bptr.set_length(bptr.length() - banner_prefix_len);
    assert(bptr.length() == sizeof(ceph_le16));

    uint16_t payload_len;
    bufferlist buf;
    buf.append(std::move(bptr));
    auto ti = buf.cbegin();
    try {
      // 依照对端声明的字节数读取接下来的横幅载荷。
      decode(payload_len, ti);
    // 长度无法解码时不能确定下一帧边界。
    } catch (const buffer::error &e) {
      logger().warn("{} decode banner payload len failed", conn);
      abort_in_fault();
    }
    logger().debug("{} GOT banner: payload_len={}", conn, payload_len);
#ifdef UNIT_TESTS_BUILT
    return frame_assembler->intercept_frame(
      custom_bp_t::BANNER_PAYLOAD_READ, false
    ).then([this, payload_len] {
      return frame_assembler->read(payload_len);
    });
#else
    return frame_assembler->read(payload_len);
#endif
  }).then([this, is_connect] (bufferlist bl) {
    // 4. process peer banner_payload and send HelloFrame
    auto p = bl.cbegin();
    uint64_t _peer_supported_features;
    uint64_t _peer_required_features;
    try {
      // 按发送顺序解出对端支持和要求的协议特性。
      decode(_peer_supported_features, p);
      decode(_peer_required_features, p);
    // 缺失任一位图都不能继续选择帧格式。
    } catch (const buffer::error &e) {
      logger().warn("{} decode banner payload failed", conn);
      abort_in_fault();
    }
    logger().debug("{} RECV({}) banner features: supported=0x{:x} required=0x{:x}",
                   conn, bl.length(),
                   _peer_supported_features, _peer_required_features);

    // Check feature bit compatibility
    uint64_t supported_features = CRIMSON_MSGR2_SUPPORTED_FEATURES;
    uint64_t required_features = CEPH_MSGR2_REQUIRED_FEATURES;
    // 对端必须覆盖本端全部必需位，否则关闭且仅主动端请求重置通知。
    if ((required_features & _peer_supported_features) != required_features) {
      logger().error("{} peer does not support all required features"
                     " required=0x{:x} peer_supported=0x{:x}",
                     conn, required_features, _peer_supported_features);
      ABORT_IN_CLOSE(is_connect);
    }
    // 反向检查本端能否满足对端要求，避免单边兼容。
    if ((supported_features & _peer_required_features) != _peer_required_features) {
      logger().error("{} we do not support all peer required features"
                     " peer_required=0x{:x} supported=0x{:x}",
                     conn, _peer_required_features, supported_features);
      ABORT_IN_CLOSE(is_connect);
    }
    // 保存协议层特性，随后据修订位切换帧编解码格式。
    peer_supported_features = _peer_supported_features;
    bool is_rev1 = HAVE_MSGR2_FEATURE(peer_supported_features, REVISION_1);
    frame_assembler->set_is_rev1(is_rev1);

    // 问候帧携带本端实体类型和本端看到的对方地址。
    auto hello = HelloFrame::Encode(messenger.get_mytype(),
                                    conn.target_addr);
    logger().debug("{} WRITE HelloFrame: my_type={}, peer_addr={}",
                   conn, ceph_entity_type_name(messenger.get_mytype()),
                   conn.target_addr);
    // 先刷新问候帧，再等对端的帧前导。
    return frame_assembler->write_flush_frame(hello);
  }).then([this] {
    //5. read peer HelloFrame
    return frame_assembler->read_main_preamble();
  }).then([this](auto ret) {
    // 确认对端也处于问候阶段后才读取载荷。
    expect_tag(Tag::HELLO, ret.tag, conn, "read_hello_frame");
    return frame_assembler->read_frame_payload();
  }).then([this](auto payload) {
    // 6. process peer HelloFrame
    // 解出的地址是对端眼中的本机地址，可用于学习本地端点。
    auto hello = HelloFrame::Decode(payload->back());
    logger().debug("{} GOT HelloFrame: my_type={} peer_addr={}",
                   conn, ceph_entity_type_name(hello.entity_type()),
                   hello.peer_addr());
    return seastar::make_ready_future<std::tuple<entity_type_t, entity_addr_t>>(
      std::make_tuple(hello.entity_type(), hello.peer_addr()));
  });
}

// AUTH

namespace {

// Buffer refcounts aren't atomic in crimson, so a buffer must never be
// referenced from two reactors. Bytes cross to and from the auth reactor
// only as fresh copies.
// 在认证处理器所在分片复制字节，避免跨分片共享非原子引用计数。
ceph::bufferlist copy_bl(const ceph::bufferlist& bl)
{
  ceph::bufferlist ret;
  // 空输入直接保留空链，非空输入分配独立的连续存储。
  if (bl.length()) {
    ceph::bufferptr p(bl.length());
    bl.cbegin().copy(bl.length(), p.c_str());
    ret.append(std::move(p));
  }
  return ret;
}

// 将跨分片传回的字符串重新装入当前分片的缓冲链。
ceph::bufferlist to_bl(const std::string& s)
{
  ceph::bufferlist ret;
  ret.append(s);
  return ret;
}

} // anonymous namespace

/*
 * Run func(meta) on the reactor the auth client and server live on. If
 * that is another reactor, func runs there on remote_auth_meta, which
 * mirrors auth_method and con_mode, and finish_remote_auth() copies the
 * negotiated keys back. func may read the caller's state, but must copy
 * buffers with copy_bl() and return only plain values.
 */
// 把认证操作送到认证对象所属分片，协程等待期间保留可调用对象。
template <typename Func>
seastar::future<std::invoke_result_t<Func&, AuthConnectionMeta&>>
ProtocolV2::call_auth(Func func)
{
  const auto auth_shard = messenger.get_auth_shard();
  // 同分片时直接使用本地元数据，无需维护远端副本。
  if (auth_shard == seastar::this_shard_id()) {
    co_return std::invoke(func, *auth_meta);
  }
  // 首次跨分片调用才创建远端元数据，后续认证轮次沿用它。
  if (!remote_auth_meta) {
    remote_auth_meta = co_await seastar::smp::submit_to(auth_shard, [] {
      // 外部引用让元数据最终由创建它的认证分片释放。
      return seastar::make_foreign(std::make_unique<AuthConnectionMeta>());
    });
  }
  // 每轮复制协商参数，协程等待提交完成后才释放被借用的函数。
  co_return co_await seastar::smp::submit_to(auth_shard,
    [meta=remote_auth_meta.get(),
     auth_method=auth_meta->auth_method,
     con_mode=auth_meta->con_mode,
     &func] {
    // 只同步方法和模式，认证处理器累积的其他状态留在原分片。
    meta->auth_method = auth_method;
    meta->con_mode = con_mode;
    return std::invoke(func, *meta);
  });
}

// 认证结束后将远端生成的会话材料带回握手分片。
seastar::future<> ProtocolV2::finish_remote_auth()
{
  // 本地认证直接写入本地元数据，无需回传。
  if (!remote_auth_meta) {
    co_return;
  }
  // 在元数据所属分片读取结果，跨分片只携带值。
  auto [session_key, connection_secret] = co_await seastar::smp::submit_to(
    remote_auth_meta.get_owner_shard(), [meta=remote_auth_meta.get()] {
    std::optional<std::string> session_key;
    // 空密钥保持缺省状态，非空密钥编码成可独立传递的字节串。
    if (!meta->session_key.empty()) {
      using ceph::encode;
      ceph::bufferlist bl;
      encode(meta->session_key, bl);
      session_key = bl.to_str();
    }
    // 将连接密钥材料与可选的会话密钥一起返回。
    return std::make_pair(std::move(session_key), meta->connection_secret);
  });
  // 在握手分片重建密钥对象，避免借用远端缓冲区。
  if (session_key) {
    using ceph::decode;
    auto bl = to_bl(*session_key);
    auto p = bl.cbegin();
    decode(auth_meta->session_key, p);
  }
  // 保存连接密钥材料后释放远端认证上下文。
  auth_meta->connection_secret = std::move(connection_secret);
  remote_auth_meta = {};
}

// CONNECTING state

// 主动端根据认证回复决定重选方法、继续质询或验证最终结果。
seastar::future<> ProtocolV2::handle_auth_reply()
{
  // 先读帧类型，按对应结构读取本轮认证载荷。
  auto ret = co_await frame_assembler->read_main_preamble();
  switch (ret.tag) {
    // 对端拒绝当前方法并告知可接受的方法和模式。
    case Tag::AUTH_BAD_METHOD: {
      auto payload = co_await frame_assembler->read_frame_payload();
      // handle_auth_bad_method() logic
      auto bad_method = AuthBadMethodFrame::Decode(payload->back());
      logger().warn("{} GOT AuthBadMethodFrame: method={} result={}, "
                    "allowed_methods={}, allowed_modes={}",
                    conn, bad_method.method(), cpp_strerror(bad_method.result()),
                    bad_method.allowed_methods(), bad_method.allowed_modes());
      ceph_assert(messenger.get_auth_client());
      // 在认证分片让客户端结合被拒原因调整后续选择。
      int r = co_await call_auth(
        [this, ac=messenger.get_auth_client(),
         &bad_method](AuthConnectionMeta &meta) {
        return ac->handle_auth_bad_method(
            conn, meta,
            bad_method.method(), bad_method.result(),
            bad_method.allowed_methods(), bad_method.allowed_modes());
      });
      // 客户端找不到可接受的替代方法时结束本次协商。
      if (r < 0) {
        logger().warn("{} auth_client handle_auth_bad_method returned {}",
                      conn, r);
        abort_in_fault();
      }
      // 重新生成首轮请求，方法选择由前面的客户端回调更新。
      co_await client_auth(bad_method.allowed_methods());
      co_return;
    }
    // 对端仍需证明材料，沿用当前认证上下文。
    case Tag::AUTH_REPLY_MORE: {
      auto payload = co_await frame_assembler->read_frame_payload();
      // handle_auth_reply_more() logic
      auto auth_more = AuthReplyMoreFrame::Decode(payload->back());
      logger().debug("{} GOT AuthReplyMoreFrame: payload_len={}",
                     conn, auth_more.auth_payload().length());
      ceph_assert(messenger.get_auth_client());
      // let execute_connecting() take care of the thrown exception
      // 将质询复制到认证分片，响应按值带回后再建本地缓冲链。
      auto reply = to_bl(co_await call_auth(
        [this, ac=messenger.get_auth_client(),
         &auth_more](AuthConnectionMeta &meta) {
        return ac->handle_auth_reply_more(
          conn, meta, copy_bl(auth_more.auth_payload())).to_str();
      }));
      // 续轮请求只携带响应载荷，无需重复声明方法。
      auto more_reply = AuthRequestMoreFrame::Encode(reply);
      logger().debug("{} WRITE AuthRequestMoreFrame: payload_len={}",
                     conn, reply.length());
      // 刷出响应后继续等待下一轮，直到成功或出错。
      co_await frame_assembler->write_flush_frame(more_reply);
      co_await handle_auth_reply();
      co_return;
    }
    // 服务端宣布认证完成后，客户端仍须校验最终载荷。
    case Tag::AUTH_DONE: {
      auto payload = co_await frame_assembler->read_frame_payload();
      // handle_auth_done() logic
      auto auth_done = AuthDoneFrame::Decode(payload->back());
      logger().debug("{} GOT AuthDoneFrame: gid={}, con_mode={}, payload_len={}",
                     conn, auth_done.global_id(),
                     ceph_con_mode_name(auth_done.con_mode()),
                     auth_done.auth_payload().length());
      ceph_assert(messenger.get_auth_client());
      // 将对端分配的全局标识、模式和认证结果交给客户端确认。
      int r = co_await call_auth(
        [this, ac=messenger.get_auth_client(),
         &auth_done](AuthConnectionMeta &meta) {
        return ac->handle_auth_done(
            conn,
            meta,
            auth_done.global_id(),
            auth_done.con_mode(),
            copy_bl(auth_done.auth_payload()));
      });
      // 客户端拒绝最终结果时不能安装会话流处理器。
      if (r < 0) {
        logger().warn("{} auth_client handle_auth_done returned {}", conn, r);
        abort_in_fault();
      }
      // 记录协商模式并等远端密钥回到本地。
      auth_meta->con_mode = auth_done.con_mode();
      co_await finish_remote_auth();
      // 按主动端方向创建流处理器，再校验握手记录签名。
      frame_assembler->create_session_stream_handlers(*auth_meta, false);
      co_await finish_auth();
      co_return;
    }
    default: {
      // 认证阶段不能提前接收会话身份或消息帧。
      unexpected_tag(ret.tag, conn, "handle_auth_reply");
      co_return;
    }
  }
}

// 由认证客户端生成请求，协议层负责封装和驱动应答循环。
seastar::future<> ProtocolV2::client_auth(std::vector<uint32_t> &allowed_methods)
{
  // send_auth_request() logic
  ceph_assert(messenger.get_auth_client());

  // 用值类型传递方法、偏好模式和载荷，避免跨分片共享缓冲链。
  using request_t = std::tuple<uint32_t, std::vector<uint32_t>, std::string>;
  request_t request;
  try {
    // 请求内容取自认证客户端当前状态，此处没有直接筛选传入的方法列表。
    request = co_await call_auth(
      [this, ac=messenger.get_auth_client()](AuthConnectionMeta &meta) {
      auto [auth_method, preferred_modes, bl] = ac->get_auth_request(conn, meta);
      return request_t{auth_method, std::move(preferred_modes), bl.to_str()};
    });
  // 本地认证请求构造失败时主动关闭连接并请求重置通知。
  } catch (const crimson::auth::error& e) {
    logger().error("{} get_initial_auth_request returned {}", conn, e.what());
    ABORT_IN_CLOSE(true);
  }
  auto& [auth_method, preferred_modes, bl_str] = request;
  // 在握手分片重建载荷，并记录下一轮同步所需的方法编号。
  auto bl = to_bl(bl_str);
  auth_meta->auth_method = auth_method;
  // 将方法、偏好模式和初始证明封进同一帧。
  auto frame = AuthRequestFrame::Encode(auth_method, preferred_modes, bl);
  logger().debug("{} WRITE AuthRequestFrame: method={},"
                 " preferred_modes={}, payload_len={}",
                 conn, auth_method, preferred_modes, bl.length());
  // 发出首轮请求后才开始解析认证回复。
  co_await frame_assembler->write_flush_frame(frame);
  co_await handle_auth_reply();
}

// 消费等待帧，把退避决定交还主动连接状态机。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::process_wait()
{
  return frame_assembler->read_frame_payload(
  ).then([this](auto payload) {
    // handle_wait() logic
    logger().debug("{} GOT WaitFrame", conn);
    // 先完成载荷解码，防止将损坏的等待帧当成正常退避。
    WaitFrame::Decode(payload->back());
    return next_step_t::wait;
  });
}

// 新会话交换身份，确定对端、消息特性和可靠性策略。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::client_connect()
{
  // send_client_ident() logic
  uint64_t flags = 0;
  // 有损策略通过身份帧标志告知服务端。
  if (conn.policy.lossy) {
    flags |= CEPH_MSG_CONNECT_LOSSY;
  }

  // 同时声明本端地址集和拨号目标，必需特性合并协议最低要求。
  auto client_ident = ClientIdentFrame::Encode(
      messenger.get_myaddrs(),
      conn.target_addr,
      messenger.get_myname().num(),
      global_seq,
      conn.policy.features_supported,
      conn.policy.features_required | msgr2_required, flags,
      client_cookie);

  logger().debug("{} WRITE ClientIdentFrame: addrs={}, target={}, gid={},"
                 " gs={}, features_supported=0x{:x}, features_required=0x{:x},"
                 " flags=0x{:x}, client_cookie=0x{:x}",
                 conn, messenger.get_myaddrs(), conn.target_addr,
                 messenger.get_myname().num(), global_seq,
                 conn.policy.features_supported,
                 conn.policy.features_required | msgr2_required,
                 flags, client_cookie);
  // 刷出客户端身份后，先根据回复标签选择载荷类型。
  return frame_assembler->write_flush_frame(client_ident
  ).then([this] {
    return frame_assembler->read_main_preamble();
  }).then([this](auto ret) {
    switch (ret.tag) {
      // 服务端报告缺少必需特性，本次身份协商失败。
      case Tag::IDENT_MISSING_FEATURES:
        return frame_assembler->read_frame_payload(
        ).then([this](auto payload) {
          // handle_ident_missing_features() logic
          auto ident_missing = IdentMissingFeaturesFrame::Decode(payload->back());
          logger().warn("{} GOT IdentMissingFeaturesFrame: features=0x{:x}"
                        " (client does not support all server features)",
                        conn, ident_missing.features());
          abort_in_fault();
          return next_step_t::none;
        });
      case Tag::WAIT:
        // 竞争连接尚未裁决，交给外层延后重拨。
        return process_wait();
      case Tag::SERVER_IDENT:
        return frame_assembler->read_frame_payload(
        ).then([this](auto payload) {
          // 读取期间可能被反向接入取代，失效的握手不得修改发送队列。
          if (unlikely(state != state_t::CONNECTING)) {
            logger().debug("{} triggered {} at receiving SERVER_IDENT",
                           conn, get_state_name(state));
            abort_protocol();
          }

          // handle_server_ident() logic
          // 新会话没有旧消息确认边界，先给全部未确认消息重排命令编号。
          auto cc_seq = crosscore.prepare_submit();
          logger().debug("{} send {} IOHandler::requeue_out_sent()",
                         conn, cc_seq);
          // 更新快照后在收发分片执行实际重排，排在开放命令之前。
          io_states.requeue_out_sent();
          gate.dispatch_in_background(
              "requeue_out_sent", conn, [this, cc_seq] {
            return seastar::smp::submit_to(
                io_handler.get_shard_id(), [this, cc_seq] {
              return io_handler.requeue_out_sent(cc_seq);
            });
          });

          // 解析服务端公布的身份及后续重连所需的信息。
          auto server_ident = ServerIdentFrame::Decode(payload->back());
          logger().debug("{} GOT ServerIdentFrame:"
                         " addrs={}, gid={}, gs={},"
                         " features_supported=0x{:x}, features_required=0x{:x},"
                         " flags=0x{:x}, server_cookie=0x{:x}",
                         conn,
                         server_ident.addrs(), server_ident.gid(),
                         server_ident.global_seq(),
                         server_ident.supported_features(),
                         server_ident.required_features(),
                         server_ident.flags(), server_ident.cookie());

          // is this who we intended to talk to?
          // be a bit forgiving here, since we may be connecting based on addresses parsed out
          // of mon_host or something.
          // 对端地址集合必须包含实际拨号目标，否则报告地址错误。
          if (!server_ident.addrs().contains(conn.target_addr)) {
            logger().warn("{} peer identifies as {}, does not include {}",
                          conn, server_ident.addrs(), conn.target_addr);
            throw std::system_error(
                make_error_code(crimson::net::error::bad_peer_address));
          }

          // 保存服务端会话标识，后面还要按有损策略决定是否保留。
          server_cookie = server_ident.cookie();

          // TODO: change peer_addr to entity_addrvec_t
          // 首地址还须匹配连接表使用的对端地址。
          if (server_ident.addrs().front() != conn.peer_addr) {
            logger().warn("{} peer advertises as {}, does not match {}",
                          conn, server_ident.addrs(), conn.peer_addr);
            throw std::system_error(
                make_error_code(crimson::net::error::bad_peer_address));
          }
          // 已指定实体编号时拒绝身份变化，未知编号才允许从回复学习。
          if (conn.get_peer_id() != entity_name_t::NEW &&
              conn.get_peer_id() != server_ident.gid()) {
            logger().error("{} connection peer id ({}) does not match "
                           "what it should be ({}) during connecting, close",
                            conn, server_ident.gid(), conn.get_peer_id());
            ABORT_IN_CLOSE(true);
          }
          // 固定对端编号，消息编码只启用双方支持特性的交集。
          conn.set_peer_id(server_ident.gid());
          conn.set_features(server_ident.supported_features() &
                            conn.policy.features_supported);
          logger().debug("{} UPDATE: features=0x{:x}", conn, conn.get_features());
          // 记住对端全局序号，用于判断后续接入是否过期。
          peer_global_seq = server_ident.global_seq();

          bool lossy = server_ident.flags() & CEPH_MSG_CONNECT_LOSSY;
          // 本地可靠性策略以服务端返回的标志为准。
          if (lossy != conn.policy.lossy) {
            logger().warn("{} UPDATE Policy(lossy={}) from server flags", conn, lossy);
            conn.policy.lossy = lossy;
          }
          // 有损会话不保留可用于续接的序号和服务端标识。
          if (lossy && (connect_seq != 0 || server_cookie != 0)) {
            logger().warn("{} UPDATE cs=0(was {}) server_cookie=0x0(was 0x{:x}) for lossy policy",
                          conn, connect_seq, server_cookie);
            connect_seq = 0;
            server_cookie = 0;
          }

          // 身份校验完成，仍需外层分发连接事件并开放收发。
          return seastar::make_ready_future<next_step_t>(next_step_t::ready);
        });
      default: {
        // 其他帧在新会话身份交换阶段均不合法。
        unexpected_tag(ret.tag, conn, "post_client_connect");
        return seastar::make_ready_future<next_step_t>(next_step_t::none);
      }
    }
  });
}

// 主动端携带旧会话凭据和接收进度尝试续接。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::client_reconnect()
{
  // send_reconnect() logic
  // 携带双方会话标识，in_seq 只说明消息已接收，业务处理可能仍在进行。
  auto reconnect = ReconnectFrame::Encode(messenger.get_myaddrs(),
                                          client_cookie,
                                          server_cookie,
                                          global_seq,
                                          connect_seq,
                                          io_states.in_seq);
  logger().debug("{} WRITE ReconnectFrame: addrs={}, client_cookie=0x{:x},"
                 " server_cookie=0x{:x}, gs={}, cs={}, in_seq={}",
                 conn, messenger.get_myaddrs(),
                 client_cookie, server_cookie,
                 global_seq, connect_seq, io_states.in_seq);
  // 刷出续接请求后按回复选择更新序号、重置或恢复。
  return frame_assembler->write_flush_frame(reconnect).then([this] {
    return frame_assembler->read_main_preamble();
  }).then([this](auto ret) {
    switch (ret.tag) {
      // 对端要求推进全局序号，可能是序号落后或另一轮替换尚未结束。
      case Tag::SESSION_RETRY_GLOBAL:
        return frame_assembler->read_frame_payload(
        ).then([this](auto payload) {
          // handle_session_retry_global() logic
          auto retry = RetryGlobalFrame::Decode(payload->back());
          logger().warn("{} GOT RetryGlobalFrame: gs={}",
                        conn, retry.global_seq());
          // 以返回值为下界推进信使序号，在当前连接上再次发送续接帧。
          global_seq = messenger.get_global_seq(retry.global_seq());
          logger().warn("{} UPDATE: gs={} for retry global", conn, global_seq);
          return client_reconnect();
        });
      // 仅本会话的连接序号落后，无需重新认证。
      case Tag::SESSION_RETRY:
        return frame_assembler->read_frame_payload(
        ).then([this](auto payload) {
          // handle_session_retry() logic
          auto retry = RetryFrame::Decode(payload->back());
          logger().warn("{} GOT RetryFrame: cs={}",
                        conn, retry.connect_seq());
          // 使用对端已见序号的下一个值重新竞争。
          connect_seq = retry.connect_seq() + 1;
          logger().warn("{} UPDATE: cs={}", conn, connect_seq);
          return client_reconnect();
        });
      // 对端无法延续旧会话，改走身份交换。
      case Tag::SESSION_RESET:
        return frame_assembler->read_frame_payload(
        ).then([this](auto payload) {
          // 重置会改动收发状态，先排除关闭或替换已接管的情况。
          if (unlikely(state != state_t::CONNECTING)) {
            logger().debug("{} triggered {} before reset_session()",
                           conn, get_state_name(state));
            abort_protocol();
          }
          // handle_session_reset() logic
          auto reset = ResetFrame::Decode(payload->back());
          logger().warn("{} GOT ResetFrame: full={}", conn, reset.full());

          // 按对端要求选择完整或部分重置，再在当前通道发送新身份。
          reset_session(reset.full());
          // user can make changes

          return client_connect();
        });
      case Tag::WAIT:
        // 沿用新连接的等待处理，由外层安排最大退避。
        return process_wait();
      case Tag::SESSION_RECONNECT_OK:
        return frame_assembler->read_frame_payload(
        ).then([this](auto payload) {
          // 续接成功回复也可能迟到，只有当前拨号仍有效才能安排重发。
          if (unlikely(state != state_t::CONNECTING)) {
            logger().debug("{} triggered {} at receiving RECONNECT_OK",
                           conn, get_state_name(state));
            abort_protocol();
          }

          // handle_reconnect_ok() logic
          // 读取对端已经收到的本端消息序号。
          auto reconnect_ok = ReconnectOkFrame::Decode(payload->back());
          auto cc_seq = crosscore.prepare_submit();
          logger().debug("{} GOT ReconnectOkFrame: msg_seq={}, "
                         "send {} IOHandler::requeue_out_sent_up_to()",
                         conn, reconnect_ok.msg_seq(), cc_seq);

          // 快照缺少逐条消息序号，此调用不改快照，实际重排交给收发分片。
          io_states.requeue_out_sent_up_to();
          auto msg_seq = reconnect_ok.msg_seq();
          // 捕获序号值，使任务无需借用已解码的帧。
          gate.dispatch_in_background(
              "requeue_out_reconnecting", conn, [this, cc_seq, msg_seq] {
            return seastar::smp::submit_to(
                io_handler.get_shard_id(), [this, cc_seq, msg_seq] {
              // 从队首丢弃已确认消息，遇到序号为零或超过 msg_seq 的消息就停止裁剪。
              // 其余已发消息清零序号，按原顺序排到待发队首。
              return io_handler.requeue_out_sent_up_to(cc_seq, msg_seq);
            });
          });

          // 重排已按序提交，后续开放命令不能越过它。
          return seastar::make_ready_future<next_step_t>(next_step_t::ready);
        });
      default: {
        // 非续接回复按协商错误交给拨号故障路径。
        unexpected_tag(ret.tag, conn, "post_client_reconnect");
        return seastar::make_ready_future<next_step_t>(next_step_t::none);
      }
    }
  });
}

// 在信使分片驱动一次主动拨号，完成认证和会话协商后才移交收发。
void ProtocolV2::execute_connecting()
{
  ceph_assert_always(!is_socket_valid);
  // 拨号期间暂停消息收发，握手帧仍由协议直接读写。
  trigger_state(state_t::CONNECTING, io_state_t::delay);
  // 记录本阶段完成信号，反向接入替换时可等待旧拨号退出。
  gated_execute("execute_connecting", conn, [this] {
    // 每次拨号都分配新的全局序号。
    global_seq = messenger.get_global_seq();
    assert(client_cookie != 0);
    // 仅可靠会话且已有服务端标识时才递增会话内重连序号。
    if (!conn.policy.lossy && server_cookie != 0) {
      ++connect_seq;
      logger().debug("{} UPDATE: gs={}, cs={} for reconnect",
                     conn, global_seq, connect_seq);
    } else { // conn.policy.lossy || server_cookie == 0
      // 新会话或有损连接必须从零序号开始。
      assert(connect_seq == 0);
      assert(server_cookie == 0);
      logger().debug("{} UPDATE: gs={} for connect", conn, global_seq);
    }
    // 先等旧收发循环交还帧组装器和最终接收进度。
    return wait_exit_io().then([this] {
#ifdef UNIT_TESTS_BUILT
      // process custom_bp_t::SOCKET_CONNECTING
      // supports CONTINUE/FAULT/BLOCK
      if (!conn.interceptor) {
        return seastar::now();
      }
      return conn.interceptor->intercept(
        conn, {Breakpoint{custom_bp_t::SOCKET_CONNECTING}}
      ).then([this](bp_action_t action) {
        switch (action) {
        case bp_action_t::CONTINUE:
          return seastar::now();
        case bp_action_t::FAULT:
          logger().info("[Test] got FAULT");
          abort_in_fault();
        case bp_action_t::BLOCK:
          logger().info("[Test] got BLOCK");
          return conn.interceptor->blocker.block();
        default:
          ceph_abort_msg("unexpected action from trap");
          return seastar::now();
        }
      });;
    }).then([this] {
#endif
      ceph_assert_always(frame_assembler);
      // 等待期间若已关闭或被替换，不能再发起连接。
      if (unlikely(state != state_t::CONNECTING)) {
        logger().debug("{} triggered {} before Socket::connect()",
                       conn, get_state_name(state));
        abort_protocol();
      }
      // 在信使分片向登记的对端地址发起传输连接。
      return Socket::connect(conn.peer_addr);
    }).then([this](SocketRef _new_socket) {
      logger().debug("{} socket connected", conn);
      // 拨号完成时再次检查是否仍由本轮握手接管。
      if (unlikely(state != state_t::CONNECTING)) {
        logger().debug("{} triggered {} during Socket::connect()",
                       conn, get_state_name(state));
        // 新句柄尚未装入组装器，须自行保活到关闭完成再中止旧链。
        return _new_socket->close().then([sock=std::move(_new_socket)] {
          abort_protocol();
        });
      }
      // 转为可跨分片持有的引用，供后续收发交接使用。
      SocketFRef new_socket = seastar::make_foreign(std::move(_new_socket));
      // 首次获得连接时直接安装，无旧句柄需要回收。
      if (!has_socket) {
        frame_assembler->set_socket(std::move(new_socket));
        has_socket = true;
      } else {
        // 已有失效句柄时先换入新连接，旧连接回原分片异步关闭。
        gate.dispatch_in_background(
          "replace_socket_connecting",
          conn,
          [this, new_socket=std::move(new_socket)]() mutable {
            return frame_assembler->replace_shutdown_socket(std::move(new_socket));
          }
        );
      }
      // 新句柄已可用于握手，旧句柄的关闭仍可能在途。
      is_socket_valid = true;
      return seastar::now();
    }).then([this] {
      // 每条传输连接独立认证，清除本地及远端认证上下文。
      auth_meta = seastar::make_lw_shared<AuthConnectionMeta>();
      remote_auth_meta = {};
      // 清除旧流处理器，从横幅开始记录待验证的握手字节。
      frame_assembler->reset_handlers();
      frame_assembler->start_recording();
      // 主动端遇到互不兼容的协议特性时要求分发重置。
      return banner_exchange(true);
    }).then([this] (auto&& ret) {
      auto [_peer_type, _my_addr_from_peer] = std::move(ret);
      // 问候帧中的实体类型必须与发起拨号时选取的策略一致。
      if (conn.get_peer_type() != _peer_type) {
        logger().warn("{} connection peer type does not match what peer advertises {} != {}",
                      conn, ceph_entity_type_name(conn.get_peer_type()),
                      ceph_entity_type_name(_peer_type));
        ABORT_IN_CLOSE(true);
      }
      // 横幅交换跨越多次等待，继续学习地址前先确认状态。
      if (unlikely(state != state_t::CONNECTING)) {
        logger().debug("{} triggered {} during banner_exchange(), abort",
                       conn, get_state_name(state));
        abort_protocol();
      }
      // 对端观察到的源端口就是本次主动连接的临时端口。
      frame_assembler->learn_socket_ephemeral_port_as_connector(
          _my_addr_from_peer.get_port());
      // 拒绝对端返回的旧版地址，防止将其作为本机新版地址学习。
      if (unlikely(_my_addr_from_peer.is_legacy())) {
        logger().warn("{} peer sent a legacy address for me: {}",
                      conn, _my_addr_from_peer);
        throw std::system_error(
            make_error_code(crimson::net::error::bad_peer_address));
      }
      // 统一地址类型后让信使学习本地地址，再开始认证。
      _my_addr_from_peer.set_type(entity_addr_t::TYPE_MSGR2);
      messenger.learned_addr(_my_addr_from_peer, conn);
      return client_auth();
    }).then([this] {
      // 认证成功后按服务端标识选择重新交换身份还是续接旧会话。
      if (server_cookie == 0) {
        ceph_assert(connect_seq == 0);
        return client_connect();
      } else {
        ceph_assert(connect_seq > 0);
        return client_reconnect();
      }
    }).then([this] (next_step_t next) {
      // 等待会话回复时也可能换入另一条连接，旧结果不能开放收发。
      if (unlikely(state != state_t::CONNECTING)) {
        logger().debug("{} triggered {} at the end of execute_connecting()",
                       conn, get_state_name(state));
        abort_protocol();
      }
      switch (next) {
       case next_step_t::ready: {
        // 分发连接事件前要求仍处于本轮主动连接阶段。
        if (unlikely(state != state_t::CONNECTING)) {
          logger().debug("{} triggered {} before dispatch_connect(), abort",
                         conn, get_state_name(state));
          abort_protocol();
        }

        // 迁移的前半段在当前收发分片消费第一个序号。
        auto cc_seq = crosscore.prepare_submit();
        // there are 2 hops with dispatch_connect()
        // 为目标分片完成迁移预留紧接的第二个序号。
        crosscore.prepare_submit();
        logger().info("{} connected: gs={}, pgs={}, cs={}, "
                      "client_cookie=0x{:x}, server_cookie=0x{:x}, {}, new_sid={}, "
                      "send {} IOHandler::dispatch_connect()",
                      conn, global_seq, peer_global_seq, connect_seq,
                      client_cookie, server_cookie, io_states,
                      frame_assembler->get_socket_shard_id(), cc_seq);

        // set io_handler to a new shard
        // 正常收发必须落在新套接字所属分片。
        auto new_io_shard = frame_assembler->get_socket_shard_id();
        // 用跨分片引用维持连接寿命，直到目标分片接管。
        ConnectionFRef conn_fref = seastar::make_foreign(
            conn.shared_from_this());
        ceph_assert_always(!pr_switch_io_shard.has_value());
        // 发布迁移等待点，关闭或替换须等目标分片确定后才能继续。
        pr_switch_io_shard = seastar::shared_promise<>();
        // 从处理器当前分片启动迁移，目标分片可能与它相同。
        return seastar::smp::submit_to(
            io_handler.get_shard_id(),
            [this, cc_seq, new_io_shard,
             conn_fref=std::move(conn_fref)]() mutable {
          // 目标分片接管连接引用，若上层已标记断开则跳过连接回调。
          return io_handler.dispatch_connect(
              cc_seq, new_io_shard, std::move(conn_fref));
        }).then([this, new_io_shard] {
          ceph_assert_always(io_handler.get_shard_id() == new_io_shard);
          // 确认目标已生效，再唤醒等待迁移结束的路径。
          pr_switch_io_shard->set_value();
          pr_switch_io_shard = std::nullopt;
          // user can make changes

          // 上层连接回调可触发关闭，返回后不能无条件开放收发。
          if (unlikely(state != state_t::CONNECTING)) {
            logger().debug("{} triggered {} after dispatch_connect(), abort",
                           conn, get_state_name(state));
            abort_protocol();
          }
          // 迁移完成且拨号仍有效，才随开放命令交出帧组装器。
          execute_ready();
        });
       }
       // 对端明确要求等待时，先切断本次连接再按最大间隔退避。
       case next_step_t::wait: {
        logger().info("{} execute_connecting(): going to WAIT(max-backoff)", conn);
        ceph_assert_always(is_socket_valid);
        frame_assembler->shutdown_socket<true>(&gate);
        is_socket_valid = false;
        execute_wait(true);
        return seastar::now();
       }
       default: {
        // 主动端只应正常返回就绪或等待，其他路径应已抛出异常。
        ceph_abort_msg("impossible next step");
       }
      }
    }).handle_exception([this](std::exception_ptr eptr) {
      // 统一处理拨号、握手和移交异常，已失效的阶段由故障入口过滤。
      fault(state_t::CONNECTING, "execute_connecting", eptr);
    });
  });
}

// ACCEPTING state

// 被动端拒绝当前方法时告知可选项，允许在原连接重新协商。
seastar::future<> ProtocolV2::_auth_bad_method(int r)
{
  // _auth_bad_method() logic
  ceph_assert(r < 0);
  // 由认证服务按对端类型和当前方法分别查询方法与连接模式。
  auto [allowed_methods, allowed_modes] = co_await call_auth(
    [this, as=messenger.get_auth_server()](AuthConnectionMeta &meta) {
    return std::make_pair(
      as->get_supported_auth_methods(conn.get_peer_type()),
      as->get_supported_con_modes(conn.get_peer_type(), meta.auth_method));
  });
  // 回送被拒的方法、负错误码及替代选项。
  auto bad_method = AuthBadMethodFrame::Encode(
      auth_meta->auth_method, r, allowed_methods, allowed_modes);
  logger().warn("{} WRITE AuthBadMethodFrame: method={}, result={}, "
                "allowed_methods={}, allowed_modes={})",
                conn, auth_meta->auth_method, cpp_strerror(r),
                allowed_methods, allowed_modes);
  // 刷出拒绝原因后重新等首轮认证请求。
  co_await frame_assembler->write_flush_frame(bad_method);
  co_await server_auth();
}

// 驱动服务端一轮认证，区分首次载荷与后续质询响应。
seastar::future<> ProtocolV2::_handle_auth_request(bufferlist& auth_payload, bool more)
{
  // _handle_auth_request() logic
  ceph_assert(messenger.get_auth_server());
  // 在认证分片执行校验，将对端全局标识作为可更新的值传入。
  auto [r, peer_global_id, reply_str] = co_await call_auth(
    [this, as=messenger.get_auth_server(), more, &auth_payload,
     gid=conn.peer_global_id]
    (AuthConnectionMeta &meta) mutable {
    bufferlist reply;
    // 认证处理器根据续轮标志解释独立复制的载荷并生成回复。
    int ret = as->handle_auth_request(
        conn,
        meta,
        more,
        meta.auth_method,
        copy_bl(auth_payload),
        &gid,
        &reply);
    // 仅带回返回码、更新后的标识和回复字节。
    return std::make_tuple(ret, gid, reply.to_str());
  });
  // 保存本轮识别出的全局标识，下一轮仍会使用。
  conn.peer_global_id = peer_global_id;
  auto reply = to_bl(reply_str);
  switch (r) {
   // successful
   // 返回一表示校验完成，先取回认证分片的会话材料。
   case 1: {
    co_await finish_remote_auth();
    // 向客户端确认全局标识、协商模式和最终认证载荷。
    auto auth_done = AuthDoneFrame::Encode(
        conn.peer_global_id, auth_meta->con_mode, reply);
    logger().debug("{} WRITE AuthDoneFrame: gid={}, con_mode={}, payload_len={}",
                   conn, conn.peer_global_id,
                   ceph_con_mode_name(auth_meta->con_mode), reply.length());
    // 完成帧须按原流格式刷出，随后才启用会话处理器。
    co_await frame_assembler->write_flush_frame(auth_done);
    ceph_assert(auth_meta);
    // 按被动端方向安装流处理器，继续交换握手签名。
    frame_assembler->create_session_stream_handlers(*auth_meta, true);
    co_await finish_auth();
    co_return;
   }
   // auth more
   // 返回零表示认证还需一轮，回复载荷作为下一次质询。
   case 0: {
    auto more = AuthReplyMoreFrame::Encode(reply);
    logger().debug("{} WRITE AuthReplyMoreFrame: payload_len={}",
                   conn, reply.length());
    // 刷出质询后只接受续轮请求帧。
    co_await frame_assembler->write_flush_frame(more);
    auto ret = co_await frame_assembler->read_main_preamble();
    expect_tag(Tag::AUTH_REQUEST_MORE, ret.tag, conn, "read_auth_request_more");
    // 解出续轮证明，沿用同一方法和认证上下文。
    auto payload = co_await frame_assembler->read_frame_payload();
    auto auth_more = AuthRequestMoreFrame::Decode(payload->back());
    logger().debug("{} GOT AuthRequestMoreFrame: payload_len={}",
                   conn, auth_more.auth_payload().length());
    // 传入续轮标志并等递归认证完成，期间保留本轮载荷。
    co_await _handle_auth_request(auth_more.auth_payload(), true);
    co_return;
   }
   // 认证服务忙时直接结束本次协商，避免误报为方法不支持。
   case -EBUSY: {
    logger().warn("{} auth_server handle_auth_request returned -EBUSY", conn);
    abort_in_fault();
   }
   default: {
    logger().warn("{} auth_server handle_auth_request returned {}", conn, r);
    // 其余负返回码随可用方法列表交给客户端重选。
    co_await _auth_bad_method(r);
    co_return;
   }
  }
}

// 被动端读取首轮认证请求并选定双方可用的连接模式。
seastar::future<> ProtocolV2::server_auth()
{
  auto ret = co_await frame_assembler->read_main_preamble();
  // 首轮必须声明方法和模式，不能直接发送续轮证明。
  expect_tag(Tag::AUTH_REQUEST, ret.tag, conn, "read_auth_request");
  auto payload = co_await frame_assembler->read_frame_payload();
  // handle_auth_request() logic
  // 解出方法、客户端偏好次序及首轮载荷。
  auto request = AuthRequestFrame::Decode(payload->back());
  logger().debug("{} GOT AuthRequestFrame: method={}, preferred_modes={},"
                 " payload_len={}",
                 conn, request.method(), request.preferred_modes(),
                 request.auth_payload().length());
  // 先保存请求方法，跨分片调用会将其同步到认证上下文。
  auth_meta->auth_method = request.method();
  auth_meta->con_mode = co_await call_auth(
    [this, as=messenger.get_auth_server(), &request](AuthConnectionMeta &meta) {
    // 由服务端结合对端类型和偏好列表选择模式。
    return as->pick_con_mode(
        conn.get_peer_type(), meta.auth_method, request.preferred_modes());
  });
  // 无共同模式时返回不支持错误并允许重选。
  if (auth_meta->con_mode == CEPH_CON_MODE_UNKNOWN) {
    logger().warn("{} auth_server pick_con_mode returned mode CEPH_CON_MODE_UNKNOWN", conn);
    co_await _auth_bad_method(-EOPNOTSUPP);
    co_return;
  }
  // 首轮以非续轮标志进入统一认证处理。
  co_await _handle_auth_request(request.auth_payload(), false);
}

// 复用连接前要求实体类型一致，编号仅在双方已知时比较。
bool ProtocolV2::validate_peer_name(const entity_name_t& peer_name) const
{
  auto my_peer_name = conn.get_peer_name();
  // 同地址但类型不同的对端不能继承已有会话。
  if (my_peer_name.type() != peer_name.type()) {
    return false;
  }
  // 任一侧编号尚未确定时允许后续补全。
  if (my_peer_name.num() != entity_name_t::NEW &&
      peer_name.num() != entity_name_t::NEW &&
      my_peer_name.num() != peer_name.num()) {
    return false;
  }
  return true;
}

// 通知竞争中的主动端先退避，本端随后等它断开。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::send_wait()
{
  auto wait = WaitFrame::Encode();
  logger().debug("{} WRITE WaitFrame", conn);
  // 等待帧刷新成功后才让接入流程进入服务端等待态。
  return frame_assembler->write_flush_frame(wait
  ).then([] {
    return next_step_t::wait;
  });
}

// 把新接入的传输和认证结果转给已有逻辑连接。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::reuse_connection(
    ProtocolV2* existing_proto, bool do_reset,
    bool reconnect, uint64_t conn_seq, uint64_t msg_seq)
{
  // 临时接入若已关闭就不再发起替换。
  if (unlikely(state != state_t::ACCEPTING)) {
    logger().debug("{} triggered {} before trigger_replacing()",
                   conn, get_state_name(state));
    abort_protocol();
  }

  // 已有协议负责后续回复，续接时额外传入连接序号和消息确认边界。
  existing_proto->trigger_replacing(reconnect,
                                    do_reset,
                                    // 移出套接字和会话流处理器，避免重新执行认证。
                                    frame_assembler->to_replace(),
                                    std::move(auth_meta),
                                    peer_global_seq,
                                    client_cookie,
                                    conn.get_peer_name(),
                                    conn.get_features(),
                                    peer_supported_features,
                                    conn_seq,
                                    msg_seq);
  ceph_assert_always(has_socket && is_socket_valid);
  // 临时协议不再拥有该句柄，也不能在自己的关闭流程中中止它。
  is_socket_valid = false;
  has_socket = false;
#ifdef UNIT_TESTS_BUILT
  if (conn.interceptor) {
    conn.interceptor->register_conn_replaced(
        conn.get_local_shared_foreign_from_this());
  }
#endif
  // close this connection because all the necessary information is delivered
  // to the exisiting connection, and jump to error handling code to abort the
  // current state.
  // 无需向上层报告临时连接重置，通过异常结束接入回调链。
  ABORT_IN_CLOSE(false);
  return seastar::make_ready_future<next_step_t>(next_step_t::none);
}

// 同地址已有连接时，按身份、时序和可靠性裁决哪条传输继续。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::handle_existing_connection(SocketConnectionRef existing_conn)
{
  // handle_existing_connection() logic
  // 读取登记连接的协议状态，比较的是两个独立握手实例。
  ProtocolV2 *existing_proto = dynamic_cast<ProtocolV2*>(
      existing_conn->protocol.get());
  ceph_assert(existing_proto);
  logger().debug("{}(gs={}, pgs={}, cs={}, client_cookie=0x{:x}, server_cookie=0x{:x}) connecting,"
                 " found existing {}(state={}, gs={}, pgs={}, cs={}, client_cookie=0x{:x}, server_cookie=0x{:x})",
                 conn, global_seq, peer_global_seq, connect_seq,
                 client_cookie, server_cookie,
                 fmt::ptr(existing_conn.get()), get_state_name(existing_proto->state),
                 existing_proto->global_seq,
                 existing_proto->peer_global_seq,
                 existing_proto->connect_seq,
                 existing_proto->client_cookie,
                 existing_proto->server_cookie);

  // 地址相同仍需验证实体身份，防止复用错误的逻辑连接。
  if (!validate_peer_name(existing_conn->get_peer_name())) {
    logger().error("{} server_connect: my peer_name doesn't match"
                   " the existing connection {}, abort", conn, fmt::ptr(existing_conn.get()));
    abort_in_fault();
  }

  // 已在替换的连接暂不接收第二次移交，要求新来者等待。
  if (existing_proto->state == state_t::REPLACING) {
    logger().warn("{} server_connect: racing replace happened while"
                  " replacing existing connection {}, send wait.",
                  conn, *existing_conn);
    return send_wait();
  }

  // 已登记连接见过更大的对端全局序号，本次接入已过期。
  if (existing_proto->peer_global_seq > peer_global_seq) {
    logger().warn("{} server_connect:"
                  " this is a stale connection, because peer_global_seq({})"
                  " < existing->peer_global_seq({}), close this connection"
                  " in favor of existing connection {}",
                  conn, peer_global_seq,
                  existing_proto->peer_global_seq, *existing_conn);
    abort_in_fault();
  }

  // 有损连接无需延续旧队列，改由新对象登记并关闭旧对象。
  if (existing_conn->policy.lossy) {
    // existing connection can be thrown out in favor of this one
    logger().warn("{} server_connect:"
                  " existing connection {} is a lossy channel. Close existing in favor of"
                  " this connection", conn, *existing_conn);
    // 切换登记对象前确认当前接入仍然有效。
    if (unlikely(state != state_t::ACCEPTING)) {
      logger().debug("{} triggered {} before execute_establishing()",
                     conn, get_state_name(state));
      abort_protocol();
    }
    // 发起建立阶段后接入流程即可退出，收发尚未开放。
    execute_establishing(existing_conn);
    return seastar::make_ready_future<next_step_t>(next_step_t::ready);
  }

  // 已分配服务端标识说明旧会话已推进到身份回复阶段。
  if (existing_proto->server_cookie != 0) {
    // 客户端标识改变表明对端开始了另一会话。
    if (existing_proto->client_cookie != client_cookie) {
      // Found previous session
      // peer has reset and we're going to reuse the existing connection
      // by replacing the socket
      logger().warn("{} server_connect:"
                    " found new session (client_cookie=0x{:x})"
                    " when existing {} {} is with stale session (client_cookie=0x{:x}, server_cookie=0x{:x}),"
                    " peer must have reset",
                    conn,
                    client_cookie,
                    get_state_name(existing_proto->state),
                    *existing_conn,
                    existing_proto->client_cookie,
                    existing_proto->server_cookie);
      // 按重置检查策略决定是否清空旧会话后复用连接对象。
      return reuse_connection(existing_proto, conn.policy.resetcheck);
    } else {
      // session establishment interrupted between client_ident and server_ident,
      // continuing...
      logger().warn("{} server_connect: found client session with existing {} {}"
                    " matched (client_cookie=0x{:x}, e_server_cookie=0x{:x}), continuing session establishment",
                    conn,
                    get_state_name(existing_proto->state),
                    *existing_conn,
                    client_cookie,
                    existing_proto->server_cookie);
      // 客户端标识相同，继续此前尚未完成的身份交换。
      return reuse_connection(existing_proto);
    }
  } else {
    // Looks like a connection race: server and client are both connecting to
    // each other at the same time.
    // 尚无服务端标识且客户端标识不同，可能是双方同时拨号。
    if (existing_proto->client_cookie != client_cookie) {
      // 本端为服务端或本端地址较大时让对端发起的连接胜出。
      if (existing_conn->peer_wins()) {
        // acceptor (this connection, the peer) wins
        logger().warn("{} server_connect: connection race detected"
                      " (client_cookie=0x{:x}, e_client_cookie=0x{:x}, server_cookie=0x0)"
                      " and win, reusing existing {} {}",
                      conn,
                      client_cookie,
                      existing_proto->client_cookie,
                      get_state_name(existing_proto->state),
                      *existing_conn);
        // 将胜出的入站传输移交已有协议，保留原逻辑连接。
        return reuse_connection(existing_proto);
      } else {
        // acceptor (this connection, the peer) loses
        logger().warn("{} server_connect: connection race detected"
                      " (client_cookie=0x{:x}, e_client_cookie=0x{:x}, server_cookie=0x0)"
                      " and lose to existing {}, ask client to wait",
                      conn, client_cookie, existing_proto->client_cookie, *existing_conn);
        // 本端原连接胜出，先在该连接请求保活，再让入站一方退避。
        return existing_conn->send_keepalive().then([this] {
          return send_wait();
        });
      }
    } else {
      logger().warn("{} server_connect: found client session with existing {} {}"
                    " matched (client_cookie=0x{:x}, e_server_cookie=0x{:x}),"
                    " continuing session establishment",
                    conn,
                    get_state_name(existing_proto->state),
                    *existing_conn,
                    client_cookie,
                    existing_proto->server_cookie);
      // 同一客户端标识重试建立时无需再按地址裁决。
      return reuse_connection(existing_proto);
    }
  }
}

// 从客户端身份确定可登记地址和消息特性，再处理同地址竞争。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::server_connect()
{
  return frame_assembler->read_frame_payload(
  ).then([this](auto payload) {
    // handle_client_ident() logic
    // 认证后的身份帧提供服务地址、目标地址、会话标识及能力位。
    auto client_ident = ClientIdentFrame::Decode(payload->back());
    logger().debug("{} GOT ClientIdentFrame: addrs={}, target={},"
                   " gid={}, gs={}, features_supported=0x{:x},"
                   " features_required=0x{:x}, flags=0x{:x}, client_cookie=0x{:x}",
                   conn, client_ident.addrs(), client_ident.target_addr(),
                   client_ident.gid(), client_ident.global_seq(),
                   client_ident.supported_features(),
                   client_ident.required_features(),
                   client_ident.flags(), client_ident.cookie());

    // 首地址将作为连接表键，地址集为空或首项无效都不能登记。
    if (client_ident.addrs().empty() ||
        client_ident.addrs().front() == entity_addr_t()) {
      logger().warn("{} oops, client_ident.addrs() is empty", conn);
      throw std::system_error(
          make_error_code(crimson::net::error::bad_peer_address));
    }
    // 客户端声明的拨号目标必须属于本信使。
    if (!messenger.get_myaddrs().contains(client_ident.target_addr())) {
      logger().warn("{} peer is trying to reach {} which is not us ({})",
                    conn, client_ident.target_addr(), messenger.get_myaddrs());
      throw std::system_error(
          make_error_code(crimson::net::error::bad_peer_address));
    }
    // 以对端公布的首地址替换接入时看到的临时源端点。
    conn.peer_addr = client_ident.addrs().front();
    logger().debug("{} UPDATE: peer_addr={}", conn, conn.peer_addr);
    conn.target_addr = conn.peer_addr;
    // 可靠且会主动重连的连接必须知道对端可拨号端口。
    if (!conn.policy.lossy && !conn.policy.server && conn.target_addr.get_port() <= 0) {
      logger().warn("{} we don't know how to reconnect to peer {}",
                    conn, conn.target_addr);
      throw std::system_error(
          make_error_code(crimson::net::error::bad_peer_address));
    }

    // 如果已有对端编号，身份帧不得将它改变。
    if (conn.get_peer_id() != entity_name_t::NEW &&
        conn.get_peer_id() != client_ident.gid()) {
      logger().error("{} client_ident peer_id ({}) does not match"
                     " what it should be ({}) during accepting, abort",
                      conn, client_ident.gid(), conn.get_peer_id());
      abort_in_fault();
    }
    // 保存实体编号和客户端标识，供后续同地址会话比较。
    conn.set_peer_id(client_ident.gid());
    client_cookie = client_ident.cookie();

    // 从本端要求的特性中扣除对端已支持的位，得到缺失集合。
    uint64_t feat_missing =
      (conn.policy.features_required | msgr2_required) &
      ~(uint64_t)client_ident.supported_features();
    // 存在缺失位时仅告知具体缺项，不登记这条连接。
    if (feat_missing) {
      auto ident_missing_features = IdentMissingFeaturesFrame::Encode(feat_missing);
      logger().warn("{} WRITE IdentMissingFeaturesFrame: features=0x{:x} (peer missing)",
                    conn, feat_missing);
      // 刷出缺失特性帧后等客户端断开。
      return frame_assembler->write_flush_frame(ident_missing_features
      ).then([] {
        return next_step_t::wait;
      });
    }
    // 消息编码使用双方支持位交集，和横幅中的帧修订位分开。
    conn.set_features(client_ident.supported_features() &
                      conn.policy.features_supported);
    logger().debug("{} UPDATE: features=0x{:x}", conn, conn.get_features());

    // 保存对端本次拨号的全局序号以排除过期连接。
    peer_global_seq = client_ident.global_seq();

    bool lossy = client_ident.flags() & CEPH_MSG_CONNECT_LOSSY;
    // 服务端保留自己的有损策略，双方不一致时只记录差异。
    if (lossy != conn.policy.lossy) {
      logger().warn("{} my lossy policy {} doesn't match client {}, ignore",
                    conn, conn.policy.lossy, lossy);
    }

    // Looks good so far, let's check if there is already an existing connection
    // to this peer.

    // 按公布地址查表，临时端口不能用来判断是否已有会话。
    SocketConnectionRef existing_conn = messenger.lookup_conn(conn.peer_addr);

    // 命中时由竞争处理路径决定等待、替换或沿用旧对象。
    if (existing_conn) {
      return handle_existing_connection(existing_conn);
    } else {
      // 未命中也须确认接入还有效，才能把它转入正式连接表。
      if (unlikely(state != state_t::ACCEPTING)) {
        logger().debug("{} triggered {} before execute_establishing()",
                       conn, get_state_name(state));
        abort_protocol();
      }
      // 没有旧连接需要关闭，由当前协议接手建立阶段。
      execute_establishing(nullptr);
      return seastar::make_ready_future<next_step_t>(next_step_t::ready);
    }
  });
}

// 发出重试要求后，只接受重新提交的续接请求。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::read_reconnect()
{
  return frame_assembler->read_main_preamble(
  ).then([this](auto ret) {
    // 标签通过后复用完整续接检查，重新查询当前连接表。
    expect_tag(Tag::SESSION_RECONNECT, ret.tag, conn, "read_session_reconnect");
    return server_reconnect();
  });
}

// 告知客户端本会话已见的连接序号，让它递增后再试。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::send_retry(uint64_t connect_seq)
{
  auto retry = RetryFrame::Encode(connect_seq);
  logger().warn("{} WRITE RetryFrame: cs={}", conn, connect_seq);
  // 刷出序号后在同一传输连接上等新的续接帧。
  return frame_assembler->write_flush_frame(retry
  ).then([this] {
    return read_reconnect();
  });
}

// 要求客户端推进信使级全局序号后重试。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::send_retry_global(uint64_t global_seq)
{
  auto retry = RetryGlobalFrame::Encode(global_seq);
  logger().warn("{} WRITE RetryGlobalFrame: gs={}", conn, global_seq);
  // 回传已见的对端全局序号，随后重新读取续接请求。
  return frame_assembler->write_flush_frame(retry
  ).then([this] {
    return read_reconnect();
  });
}

// 指示主动端放弃原续接流程，按指定强度重置会话。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::send_reset(bool full)
{
  auto reset = ResetFrame::Encode(full);
  logger().warn("{} WRITE ResetFrame: full={}", conn, full);
  // 刷出重置帧后等待重新声明身份，无需重新交换横幅。
  return frame_assembler->write_flush_frame(reset
  ).then([this] {
    return frame_assembler->read_main_preamble();
  }).then([this](auto ret) {
    // 接下来必须是新身份帧，不能继续沿用旧续接请求。
    expect_tag(Tag::CLIENT_IDENT, ret.tag, conn, "post_send_reset");
    return server_connect();
  });
}

// 被动端定位待恢复的会话，并依次核对身份与序号。
seastar::future<ProtocolV2::next_step_t>
ProtocolV2::server_reconnect()
{
  return frame_assembler->read_frame_payload(
  ).then([this](auto payload) {
    // handle_reconnect() logic
    // 解出双方标识、拨号序号和对端的消息接收进度。
    auto reconnect = ReconnectFrame::Decode(payload->back());

    logger().debug("{} GOT ReconnectFrame: addrs={}, client_cookie=0x{:x},"
                   " server_cookie=0x{:x}, gs={}, cs={}, msg_seq={}",
                   conn, reconnect.addrs(),
                   reconnect.client_cookie(), reconnect.server_cookie(),
                   reconnect.global_seq(), reconnect.connect_seq(),
                   reconnect.msg_seq());

    // can peer_addrs be changed on-the-fly?
    // TODO: change peer_addr to entity_addrvec_t
    // 这里直接取首地址作为连接表键，依赖地址列表非空。
    entity_addr_t paddr = reconnect.addrs().front();
    // 只接受新版或通用地址类型，其他类型以地址错误结束。
    if (paddr.is_msgr2() || paddr.is_any()) {
      // good
    } else {
      logger().warn("{} peer's address {} is not v2", conn, paddr);
      throw std::system_error(
          make_error_code(crimson::net::error::bad_peer_address));
    }
    // 首次续接记录对端地址，同一通道后续重试不得改变它。
    if (conn.peer_addr == entity_addr_t()) {
      conn.peer_addr = paddr;
    } else if (conn.peer_addr != paddr) {
      logger().error("{} peer identifies as {}, while conn.peer_addr={},"
                     " reconnect failed",
                     conn, paddr, conn.peer_addr);
      throw std::system_error(
          make_error_code(crimson::net::error::bad_peer_address));
    }
    // 暂存新请求的全局序号，胜出后才移交已有协议。
    peer_global_seq = reconnect.global_seq();

    // 每次重试重新查表，期间旧连接可能已经关闭。
    SocketConnectionRef existing_conn = messenger.lookup_conn(conn.peer_addr);

    // 本端已无可恢复的逻辑连接，要求客户端完全重置。
    if (!existing_conn) {
      // there is no existing connection therefore cannot reconnect to previous
      // session
      logger().warn("{} server_reconnect: no existing connection from address {},"
                    " reseting client", conn, conn.peer_addr);
      return send_reset(true);
    }

    // 从登记对象取出会话标识和已接受的序号。
    ProtocolV2 *existing_proto = dynamic_cast<ProtocolV2*>(
        existing_conn->protocol.get());
    ceph_assert(existing_proto);
    logger().debug("{}(gs={}, pgs={}, cs={}, client_cookie=0x{:x}, server_cookie=0x{:x}) re-connecting,"
                   " found existing {}(state={}, gs={}, pgs={}, cs={}, client_cookie=0x{:x}, server_cookie=0x{:x})",
                   conn, global_seq, peer_global_seq, reconnect.connect_seq(),
                   reconnect.client_cookie(), reconnect.server_cookie(),
                   fmt::ptr(existing_conn.get()),
                   get_state_name(existing_proto->state),
                   existing_proto->global_seq,
                   existing_proto->peer_global_seq,
                   existing_proto->connect_seq,
                   existing_proto->client_cookie,
                   existing_proto->server_cookie);

    // 续接也须核对实体类型和双方已知的编号。
    if (!validate_peer_name(existing_conn->get_peer_name())) {
      logger().error("{} server_reconnect: my peer_name doesn't match"
                     " the existing connection {}, abort", conn, fmt::ptr(existing_conn.get()));
      abort_in_fault();
    }

    // 旧协议尚在替换时要求推进全局序号，避免并发移交。
    if (existing_proto->state == state_t::REPLACING) {
      logger().warn("{} server_reconnect: racing replace happened while "
                    " replacing existing connection {}, retry global.",
                    conn, *existing_conn);
      return send_retry_global(existing_proto->peer_global_seq);
    }

    // 客户端标识不符时按重置检查策略决定是否完全重置。
    if (existing_proto->client_cookie != reconnect.client_cookie()) {
      logger().warn("{} server_reconnect:"
                    " client_cookie mismatch with existing connection {},"
                    " e_client_cookie=0x{:x} r_client_cookie=0x{:x}. I must have reset, reseting client.",
                    conn, *existing_conn,
                    existing_proto->client_cookie, reconnect.client_cookie());
      return send_reset(conn.policy.resetcheck);
    // 此处只检查旧对象是否已有服务端标识，不与请求中的 server_cookie 比较。
    } else if (existing_proto->server_cookie == 0) {
      // this happens when:
      //   - a connects to b
      //   - a sends client_ident
      //   - b gets client_ident, sends server_ident and sets cookie X
      //   - connection fault
      //   - b reconnects to a with cookie X, connect_seq=1
      //   - a has cookie==0
      logger().warn("{} server_reconnect: I was a client (e_client_cookie=0x{:x}) and didn't received the"
                    " server_ident with existing connection {}."
                    " Asking peer to resume session establishment",
                    conn, existing_proto->client_cookie, *existing_conn);
      // 部分重置保留客户端标识和待发状态。
      return send_reset(false);
    }

    // 对端全局序号落后，先要求它赶上本端见过的最新拨号。
    if (existing_proto->peer_global_seq > reconnect.global_seq()) {
      logger().warn("{} server_reconnect: stale global_seq: exist_pgs({}) > peer_gs({}),"
                    " with existing connection {},"
                    " ask client to retry global",
                    conn, existing_proto->peer_global_seq,
                    reconnect.global_seq(), *existing_conn);
      return send_retry_global(existing_proto->peer_global_seq);
    }

    // 全局序号通过后再判断本会话内的连接序号是否过旧。
    if (existing_proto->connect_seq > reconnect.connect_seq()) {
      logger().warn("{} server_reconnect: stale peer connect_seq peer_cs({}) < exist_cs({}),"
                    " with existing connection {}, ask client to retry",
                    conn, reconnect.connect_seq(),
                    existing_proto->connect_seq, *existing_conn);
      return send_retry(existing_proto->connect_seq);
    // 相同序号可能来自双向同时重连，需要确定唯一胜方。
    } else if (existing_proto->connect_seq == reconnect.connect_seq()) {
      // reconnect race: both peers are sending reconnect messages
      // 对端胜出时保留已登记对象，接管新传输和确认进度。
      if (existing_conn->peer_wins()) {
        // acceptor (this connection, the peer) wins
        logger().warn("{} server_reconnect: reconnect race detected (cs={})"
                      " and win, reusing existing {} {}",
                      conn,
                      reconnect.connect_seq(),
                      get_state_name(existing_proto->state),
                      *existing_conn);
        return reuse_connection(
            existing_proto, false,
            true, reconnect.connect_seq(), reconnect.msg_seq());
      } else {
        // acceptor (this connection, the peer) loses
        logger().warn("{} server_reconnect: reconnect race detected (cs={})"
                      " and lose to existing {}, ask client to wait",
                      conn, reconnect.connect_seq(), *existing_conn);
        // 本端原路径胜出，让这条入站重连等待。
        return send_wait();
      }
    } else { // existing_proto->connect_seq < reconnect.connect_seq()
      logger().warn("{} server_reconnect: stale exsiting connect_seq exist_cs({}) < peer_cs({}),"
                    " reusing existing {} {}",
                    conn,
                    existing_proto->connect_seq,
                    reconnect.connect_seq(),
                    get_state_name(existing_proto->state),
                    *existing_conn);
      // 对端连接序号更新，直接按续接方式移交并保留会话。
      return reuse_connection(
          existing_proto, false,
          true, reconnect.connect_seq(), reconnect.msg_seq());
    }
  });
}

// 在后台完成被动握手，接入循环可同时接收其他连接。
void ProtocolV2::execute_accepting()
{
  assert(is_socket_valid);
  // 握手期间暂停业务消息，套接字仍供协议收发控制帧。
  trigger_state(state_t::ACCEPTING, io_state_t::delay);
  // 将整条接入链纳入关闭门，确保关闭会等它退出。
  gate.dispatch_in_background("execute_accepting", conn, [this] {
    return seastar::futurize_invoke([this] {
#ifdef UNIT_TESTS_BUILT
      if (conn.interceptor) {
        // only notify socket accepted
        gate.dispatch_in_background(
            "test_intercept_socket_accepted", conn, [this] {
          return conn.interceptor->intercept(
            conn, {Breakpoint{custom_bp_t::SOCKET_ACCEPTED}}
          ).then([](bp_action_t action) {
            ceph_assert(action == bp_action_t::CONTINUE);
          });
        });
      }
#endif
      // 建立独立认证上下文，清除远端副本和旧流处理器。
      auth_meta = seastar::make_lw_shared<AuthConnectionMeta>();
      remote_auth_meta = {};
      frame_assembler->reset_handlers();
      // 从横幅开始记录双向字节，被动端按接入语义处理失败。
      frame_assembler->start_recording();
      return banner_exchange(false);
    }).then([this] (auto&& ret) {
      auto [_peer_type, _my_addr_from_peer] = std::move(ret);
      ceph_assert(conn.get_peer_type() == 0);
      // 被动端从问候帧得知实体类型，随后才能选择连接策略。
      conn.set_peer_type(_peer_type);

      conn.policy = messenger.get_policy(_peer_type);
      logger().info("{} UPDATE: peer_type={},"
                    " policy(lossy={} server={} standby={} resetcheck={})",
                    conn, ceph_entity_type_name(_peer_type),
                    conn.policy.lossy, conn.policy.server,
                    conn.policy.standby, conn.policy.resetcheck);
      // 本地地址已明确时，核对对端所见端口和实例随机数。
      if (!messenger.get_myaddr().is_blank_ip() &&
          (messenger.get_myaddr().get_port() != _my_addr_from_peer.get_port() ||
          messenger.get_myaddr().get_nonce() != _my_addr_from_peer.get_nonce())) {
        logger().warn("{} my_addr_from_peer {} port/nonce doesn't match myaddr {}",
                      conn, _my_addr_from_peer, messenger.get_myaddr());
        throw std::system_error(
            make_error_code(crimson::net::error::bad_peer_address));
      }
      // 让信使学习对方看到的本机地址，再执行服务端认证。
      messenger.learned_addr(_my_addr_from_peer, conn);
      return server_auth();
    }).then([this] {
      // 认证和签名校验完成后读取会话请求的类型。
      return frame_assembler->read_main_preamble();
    }).then([this](auto ret) {
      switch (ret.tag) {
        // 新身份走地址和特性检查，续接请求走旧会话裁决。
        case Tag::CLIENT_IDENT:
          return server_connect();
        case Tag::SESSION_RECONNECT:
          return server_reconnect();
        default: {
          // 此阶段不能直接接收业务消息或其他握手回复。
          unexpected_tag(ret.tag, conn, "post_server_auth");
          return seastar::make_ready_future<next_step_t>(next_step_t::none);
        }
      }
    }).then([this] (next_step_t next) {
      switch (next) {
       // 返回就绪表示已离开接入阶段，建立任务自行负责开放收发。
       case next_step_t::ready:
        assert(state != state_t::ACCEPTING);
        break;
       case next_step_t::wait:
        // 等待回复发出后若已被关闭，就不能再进入服务端等待态。
        if (unlikely(state != state_t::ACCEPTING)) {
          logger().debug("{} triggered {} at the end of execute_accepting()",
                         conn, get_state_name(state));
          abort_protocol();
        }
        logger().info("{} execute_accepting(): going to SERVER_WAIT", conn);
        // 保留当前传输，只等待对端停止使用它。
        execute_server_wait();
        break;
       default:
        ceph_abort_msg("impossible next step");
      }
    }).handle_exception([this](std::exception_ptr eptr) {
      const char *e_what;
      try {
        std::rethrow_exception(eptr);
      } catch (std::exception &e) {
        e_what = e.what();
      }
      logger().info("{} execute_accepting(): fault at {}, going to CLOSING -- {}",
                    conn, get_state_name(state), e_what);
      // 接入失败或已移交都静默关闭临时对象，重复关闭可安全返回。
      do_close(false);
    });
  });
}

// CONNECTING or ACCEPTING state

// 双方各自签署收到的握手记录，并用发出的记录验证对端。
seastar::future<> ProtocolV2::finish_auth()
{
  ceph_assert(auth_meta);

  // 在发送签名帧前停止记录，避免签名自身被计入。
  auto records = frame_assembler->stop_recording();
  // 有会话密钥时计算接收记录的认证码，无密钥时使用默认摘要。
  const auto sig = auth_meta->session_key.empty() ? sha256_digest_t() :
    auth_meta->session_key.hmac_sha256(nullptr, records.rxbuf);
  auto sig_frame = AuthSignatureFrame::Encode(sig);
  logger().debug("{} WRITE AuthSignatureFrame: signature={}", conn, sig);
  // 刷出本端签名再等对端签名帧。
  return frame_assembler->write_flush_frame(sig_frame
  ).then([this] {
    return frame_assembler->read_main_preamble();
  }).then([this](auto ret) {
    // 只按认证签名帧格式解码，拒绝提前进入身份协商。
    expect_tag(Tag::AUTH_SIGNATURE, ret.tag, conn, "post_finish_auth");
    return frame_assembler->read_frame_payload();
  }).then([this, txbuf=std::move(records.txbuf)](auto payload) {
    // handle_auth_signature() logic
    // 回调持有此前发送的字节，直至对端签名完成解码。
    auto sig_frame = AuthSignatureFrame::Decode(payload->back());
    logger().debug("{} GOT AuthSignatureFrame: signature={}", conn, sig_frame.signature());

    // 对端收到的是本端发送记录，因此验证方向与生成方向相反。
    const auto actual_tx_sig = auth_meta->session_key.empty() ?
      sha256_digest_t() : auth_meta->session_key.hmac_sha256(nullptr, txbuf);
    // 摘要不符则本轮握手失败，不能交出收发权限。
    if (sig_frame.signature() != actual_tx_sig) {
      logger().warn("{} pre-auth signature mismatch actual_tx_sig={}"
                    " sig_frame.signature()={}",
                    conn, actual_tx_sig, sig_frame.signature());
      abort_in_fault();
    }
  });
}

// ESTABLISHING

// 将通过身份检查的接入对象登记为正式连接并分发接入事件。
void ProtocolV2::execute_establishing(SocketConnectionRef existing_conn) {
  // 登记与移出接入集合在同一段同步操作中完成。
  auto accept_me = [this] {
    messenger.register_conn(
      seastar::static_pointer_cast<SocketConnection>(
        conn.shared_from_this()));
    messenger.unaccept_conn(
      seastar::static_pointer_cast<SocketConnection>(
        conn.shared_from_this()));
  };

  ceph_assert_always(is_socket_valid);
  // 进入建立阶段但继续延迟收发，服务端身份尚未发出。
  trigger_state(state_t::ESTABLISHING, io_state_t::delay);
  bool is_replace;
  // 替代旧有损连接时，必须先让旧对象腾出连接表键。
  if (existing_conn) {
    logger().info("{} start establishing: gs={}, pgs={}, cs={}, "
                  "client_cookie=0x{:x}, server_cookie=0x{:x}, {}, new_sid={}, "
                  "close existing {}",
                  conn, global_seq, peer_global_seq, connect_seq,
                  client_cookie, server_cookie,
                  io_states, frame_assembler->get_socket_shard_id(),
                  *existing_conn);
    is_replace = true;
    ProtocolV2 *existing_proto = dynamic_cast<ProtocolV2*>(
        existing_conn->protocol.get());
    // 将登记动作交给旧协议，在注销旧连接后立即执行。
    existing_proto->do_close(
        true, // is_dispatch_reset
        std::move(accept_me));
    // 关闭旧对象可能触发上层操作，重新检查新对象能否继续。
    if (unlikely(state != state_t::ESTABLISHING)) {
      logger().warn("{} triggered {} during execute_establishing(), "
                    "the accept event will not be delivered!",
                    conn, get_state_name(state));
      abort_protocol();
    }
  } else {
    logger().info("{} start establishing: gs={}, pgs={}, cs={}, "
                  "client_cookie=0x{:x}, server_cookie=0x{:x}, {}, new_sid={}, "
                  "no existing",
                  conn, global_seq, peer_global_seq, connect_seq,
                  client_cookie, server_cookie, io_states,
                  frame_assembler->get_socket_shard_id());
    // 首次接入直接登记，回调中不标记为替代旧对象。
    is_replace = false;
    accept_me();
  }

  // 后台跟踪建立链，以便替换时等待此轮退出。
  gated_execute("execute_establishing", conn, [this, is_replace] {
    ceph_assert_always(state == state_t::ESTABLISHING);

    // set io_handler to a new shard
    // 为当前分片发起和目标分片接收迁移各留一个序号。
    auto cc_seq = crosscore.prepare_submit();
    // there are 2 hops with dispatch_accept()
    crosscore.prepare_submit();
    // 以接入套接字所属分片作为正常收发的目标。
    auto new_io_shard = frame_assembler->get_socket_shard_id();
    logger().debug("{} send {} IOHandler::dispatch_accept({})",
                   conn, cc_seq, new_io_shard);
    // 跨分片移交连接引用，确保接入事件期间对象仍然存活。
    ConnectionFRef conn_fref = seastar::make_foreign(
        conn.shared_from_this());
    ceph_assert_always(!pr_switch_io_shard.has_value());
    // 建立共享等待点，使关闭和替换能等分片归属稳定。
    pr_switch_io_shard = seastar::shared_promise<>();
    return seastar::smp::submit_to(
        io_handler.get_shard_id(),
        [this, cc_seq, new_io_shard, is_replace,
         conn_fref=std::move(conn_fref)]() mutable {
      // 目标分片尚未进入 drop 时才分发接入事件，is_replace 标明是否替代旧对象。
      return io_handler.dispatch_accept(
          cc_seq, new_io_shard, std::move(conn_fref), is_replace);
    }).then([this, new_io_shard] {
      ceph_assert_always(io_handler.get_shard_id() == new_io_shard);
      // 确认新分片生效后解除迁移等待。
      pr_switch_io_shard->set_value();
      pr_switch_io_shard = std::nullopt;
      // user can make changes

      // 接入回调可能改变连接状态，仅原建立阶段可继续回送身份。
      if (unlikely(state != state_t::ESTABLISHING)) {
        logger().debug("{} triggered {} after dispatch_accept() during execute_establishing()",
                       conn, get_state_name(state));
        abort_protocol();
      }

      // 上层接入事件先于服务端身份回复，此时业务收发仍暂停。
      return send_server_ident();
    }).then([this] {
      // 刷出身份期间若发生替换或关闭，旧任务不能再进入就绪态。
      if (unlikely(state != state_t::ESTABLISHING)) {
        logger().debug("{} triggered {} at the end of execute_establishing()",
                       conn, get_state_name(state));
        abort_protocol();
      }
      logger().info("{} established, going to ready", conn);
      // 移交帧组装器，允许收发分片开始处理消息。
      execute_ready();
    }).handle_exception([this](std::exception_ptr eptr) {
      // 登记后的失败按建立阶段的恢复策略处理。
      fault(state_t::ESTABLISHING, "execute_establishing", eptr);
    });
  });
}

// ESTABLISHING or REPLACING state

// 新建和复用对象重新交换身份时共用服务端回复路径。
seastar::future<>
ProtocolV2::send_server_ident()
{
  ceph_assert_always(state == state_t::ESTABLISHING ||
                     state == state_t::REPLACING);
  // send_server_ident() logic

  // refered to async-conn v2: not assign gs to global_seq
  // 为这次身份回复分配本端全局序号。
  global_seq = messenger.get_global_seq();
  auto cc_seq = crosscore.prepare_submit();
  logger().debug("{} UPDATE: gs={} for server ident, "
                 "send {} IOHandler::reset_peer_state()",
                 conn, global_seq, cc_seq);

  // this is required for the case when this connection is being replaced
  // 接收进度归零，原有已发消息按新会话重新排队。
  io_states.reset_peer_state();
  gate.dispatch_in_background(
      "reset_peer_state", conn, [this, cc_seq] {
    return seastar::smp::submit_to(
        io_handler.get_shard_id(), [this, cc_seq] {
      // 在收发分片重置对端进度，按序先于之后的开放命令。
      return io_handler.reset_peer_state(cc_seq);
    });
  });

  // 只有可靠会话才生成非零服务端标识供将来续接。
  if (!conn.policy.lossy) {
    server_cookie = ceph::util::generate_random_number<uint64_t>(1, -1ll);
  }

  uint64_t flags = 0;
  // 有损策略随身份帧返回，客户端据此更新自己的策略。
  if (conn.policy.lossy) {
    flags = flags | CEPH_MSG_CONNECT_LOSSY;
  }

  // 回复公布地址、实体编号、特性要求及此次会话标识。
  auto server_ident = ServerIdentFrame::Encode(
          messenger.get_myaddrs(),
          messenger.get_myname().num(),
          global_seq,
          conn.policy.features_supported,
          conn.policy.features_required | msgr2_required,
          flags,
          server_cookie);

  logger().debug("{} WRITE ServerIdentFrame: addrs={}, gid={},"
                 " gs={}, features_supported=0x{:x}, features_required=0x{:x},"
                 " flags=0x{:x}, server_cookie=0x{:x}",
                 conn, messenger.get_myaddrs(), messenger.get_myname().num(),
                 global_seq, conn.policy.features_supported,
                 conn.policy.features_required | msgr2_required,
                 flags, server_cookie);

  // 等身份帧刷新完成后，外层才可转入就绪态。
  return frame_assembler->write_flush_frame(server_ident);
}

// REPLACING state

// 在原逻辑连接上接管新接入的传输，保留连接引用和可恢复的消息队列。
void ProtocolV2::trigger_replacing(bool reconnect,
                                   bool do_reset,
                                   FrameAssemblerV2::mover_t &&mover,
                                   AuthConnectionMetaRef&& new_auth_meta,
                                   uint64_t new_peer_global_seq,
                                   uint64_t new_client_cookie,
                                   entity_name_t new_peer_name,
                                   uint64_t new_conn_features,
                                   uint64_t new_peer_supported_features,
                                   uint64_t new_connect_seq,
                                   uint64_t new_msg_seq)
{
  // 仅允许已登记且尚未替换或关闭的连接接受这次移交。
  ceph_assert_always(state >= state_t::ESTABLISHING);
  ceph_assert_always(state <= state_t::WAIT);
  // 正在拨号的对象可能还没有取得第一条传输连接。
  ceph_assert_always(has_socket || state == state_t::CONNECTING);
  // mover.socket shouldn't be shutdown

  logger().info("{} start replacing ({}): pgs was {}, cs was {}, "
                "client_cookie was 0x{:x}, {}, new_sid={}",
                conn, reconnect ? "reconnected" : "connected",
                peer_global_seq, connect_seq, client_cookie,
                io_states, mover.socket->get_shard_id());
  // 如果旧套接字仍由握手侧使用，先中止它以唤醒旧回调。
  if (is_socket_valid) {
    frame_assembler->shutdown_socket<true>(&gate);
    is_socket_valid = false;
  }
  // 先进入替换态让旧阶段失效，暂不向可能迁移中的处理器发命令。
  trigger_state_phase1(state_t::REPLACING);
  // 后台链持有新套接字及认证材料，直到换入或显式关闭。
  gate.dispatch_in_background(
      "trigger_replacing",
      conn,
      [this,
       reconnect,
       do_reset,
       mover = std::move(mover),
       new_auth_meta = std::move(new_auth_meta),
       new_client_cookie, new_peer_name,
       new_conn_features, new_peer_supported_features,
       new_peer_global_seq,
       new_connect_seq, new_msg_seq] () mutable {
    ceph_assert_always(state == state_t::REPLACING);
    // 新套接字的创建分片决定下一轮消息收发归属。
    auto new_io_shard = mover.socket->get_shard_id();
    // state may become CLOSING below, but we cannot abort the chain until
    // mover.socket is correctly handled (closed or replaced).

    // this is preemptive
    // 等上一次接入或连接回调完成迁移，才能确定暂停命令的目的地。
    return wait_switch_io_shard(
    ).then([this] {
      // 若关闭抢先接管，跳过本步但继续传递到新句柄清理处。
      if (unlikely(state != state_t::REPLACING)) {
        ceph_assert_always(state == state_t::CLOSING);
        return seastar::now();
      }

      // 在稳定的收发分片暂停调度，等待旧循环交还组装器。
      trigger_state_phase2(state_t::REPLACING, io_state_t::delay);
      return wait_exit_io();
    }).then([this] {
      // 等待退出期间发生关闭时，后续仍需处置未安装的句柄。
      if (unlikely(state != state_t::REPLACING)) {
        ceph_assert_always(state == state_t::CLOSING);
        return seastar::now();
      }

      ceph_assert_always(frame_assembler);
      // 取消旧退避，防止替换过程中再次发起主动拨号。
      protocol_timer.cancel();
      // 取走上一个阶段的完成信号，等它不再使用旧握手资源。
      auto done = std::move(execution_done);
      execution_done = seastar::now();
      return done;
    }).then([this, new_io_shard] {
      // 旧阶段退出后若已关闭，跳过本次接入事件。
      if (unlikely(state != state_t::REPLACING)) {
        ceph_assert_always(state == state_t::CLOSING);
        return seastar::now();
      }

      // set io_handler to a new shard
      // we should prevent parallel switching core attemps
      // 为原分片和目标分片的两段切换分别分配序号。
      auto cc_seq = crosscore.prepare_submit();
      // there are 2 hops with dispatch_accept()
      crosscore.prepare_submit();
      logger().debug("{} send {} IOHandler::dispatch_accept({})",
                     conn, cc_seq, new_io_shard);
      // 新分片接管的是原逻辑连接的引用。
      ConnectionFRef conn_fref = seastar::make_foreign(
          conn.shared_from_this());
      ceph_assert_always(!pr_switch_io_shard.has_value());
      // 在发起回调前登记迁移，让并发关闭等待新归属确定。
      pr_switch_io_shard = seastar::shared_promise<>();
      return seastar::smp::submit_to(
          io_handler.get_shard_id(),
          [this, cc_seq, new_io_shard,
           conn_fref=std::move(conn_fref)]() mutable {
        // 此处沿用同一连接对象，接入事件的替代对象标志传假。
        return io_handler.dispatch_accept(
            cc_seq, new_io_shard, std::move(conn_fref), false);
      }).then([this, new_io_shard] {
        // 确认处理器已切至目标分片，再放行等待者。
        ceph_assert_always(io_handler.get_shard_id() == new_io_shard);
        pr_switch_io_shard->set_value();
        pr_switch_io_shard = std::nullopt;
        // user can make changes
      });
    }).then([this,
             reconnect,
             do_reset,
             mover = std::move(mover),
             new_auth_meta = std::move(new_auth_meta),
             new_client_cookie, new_peer_name,
             new_conn_features, new_peer_supported_features,
             new_peer_global_seq,
             new_connect_seq, new_msg_seq] () mutable {
      // 仅在替换仍有效且策略要求时完全重置旧会话。
      if (state == state_t::REPLACING && do_reset) {
        reset_session(true);
        // user can make changes
      }

      // 重置回调也可能触发关闭，安装资源前再检查一次。
      if (unlikely(state != state_t::REPLACING)) {
        logger().debug("{} triggered {} in the middle of trigger_replacing(), abort",
                       conn, get_state_name(state));
        ceph_assert_always(state == state_t::CLOSING);
        // 新句柄尚未装入组装器，直接关闭要求当前分片就是套接字所属分片。
        // 将引用移入回调，等两条流都关闭后再中止替换链。
        return mover.socket->close(
        ).then([sock = std::move(mover.socket)] {
          abort_protocol();
        });
      }

      // 接收新握手生成的认证结果和对端全局序号。
      auth_meta = std::move(new_auth_meta);
      peer_global_seq = new_peer_global_seq;
      // 换入新传输及流处理器，旧句柄的异步回收由门跟踪。
      gate.dispatch_in_background(
        "replace_frame_assembler",
        conn,
        [this, mover=std::move(mover)]() mutable {
          return frame_assembler->replace_by(std::move(mover));
        }
      );
      // 两个标志均指向新安装的套接字，握手侧暂时负责中止。
      is_socket_valid = true;
      has_socket = true;

      // 续接已有会话时保留身份，更新胜出的连接序号。
      if (reconnect) {
        connect_seq = new_connect_seq;
        // send_reconnect_ok() logic

        // 先安排按对端接收进度重排发送队列，再允许正常发送。
        auto cc_seq = crosscore.prepare_submit();
        logger().debug("{} send {} IOHandler::requeue_out_sent_up_to({})",
                       conn, cc_seq, new_msg_seq);
        // 快照无法判断哪些已发消息获确认，这个接口当前不修改快照。
        io_states.requeue_out_sent_up_to();
        gate.dispatch_in_background(
            "requeue_out_replacing", conn, [this, cc_seq, new_msg_seq] {
          return seastar::smp::submit_to(
              io_handler.get_shard_id(), [this, cc_seq, new_msg_seq] {
            // 收发分片移除已确认前缀，剩余消息重新排队。
            return io_handler.requeue_out_sent_up_to(cc_seq, new_msg_seq);
          });
        });

        // 回送本端接收序号，让对端也能裁剪它的重发队列。
        auto reconnect_ok = ReconnectOkFrame::Encode(io_states.in_seq);
        logger().debug("{} WRITE ReconnectOkFrame: msg_seq={}", conn, io_states.in_seq);
        return frame_assembler->write_flush_frame(reconnect_ok);
      } else {
        // 新身份交换使用本次接入的客户端标识。
        client_cookie = new_client_cookie;
        assert(conn.get_peer_type() == new_peer_name.type());
        // 旧对象尚未确定实体编号时才从新身份补全。
        if (conn.get_peer_id() == entity_name_t::NEW) {
          conn.set_peer_id(new_peer_name.num());
        }
        // 分别更新消息特性和横幅协商出的协议特性。
        conn.set_features(new_conn_features);
        peer_supported_features = new_peer_supported_features;
        // 按新对端的修订位设置帧格式，再回复服务端身份。
        bool is_rev1 = HAVE_MSGR2_FEATURE(peer_supported_features, REVISION_1);
        frame_assembler->set_is_rev1(is_rev1);
        return send_server_ident();
      }
    }).then([this, reconnect] {
      // 回复刷新期间若已关闭，不得重新开放消息调度。
      if (unlikely(state != state_t::REPLACING)) {
        logger().debug("{} triggered {} at the end of trigger_replacing(), abort",
                       conn, get_state_name(state));
        ceph_assert_always(state == state_t::CLOSING);
        abort_protocol();
      }
      logger().info("{} replaced ({}), going to ready: "
                    "gs={}, pgs={}, cs={}, "
                    "client_cookie=0x{:x}, server_cookie=0x{:x}, {}",
                    conn, reconnect ? "reconnected" : "connected",
                    global_seq, peer_global_seq, connect_seq,
                    client_cookie, server_cookie, io_states);
      // 替换完成后将装有新套接字的原组装器交给收发处理器。
      execute_ready();
    }).handle_exception([this](std::exception_ptr eptr) {
      // 替换失败进入统一恢复路径，关闭已接管时忽略旧错误。
      fault(state_t::REPLACING, "trigger_replacing", eptr);
    });
  });
}

// READY state

// 在信使分片按序接收读写循环报告的故障和收发进度。
seastar::future<> ProtocolV2::notify_out_fault(
    cc_seq_t cc_seq,
    const char *where,
    std::exception_ptr eptr,
    io_handler_state _io_states)
{
  assert(seastar::this_shard_id() == conn.get_messenger_shard_id());
  // 较早的跨分片通知尚未处理时，不能用当前快照作恢复判断。
  if (!crosscore.proceed_or_wait(cc_seq)) {
    logger().debug("{} got {} notify_out_fault(), wait at {}",
                   conn, cc_seq, crosscore.get_in_seq());
    // 保留异常和快照，等轮到该序号后重新检查。
    return crosscore.wait(cc_seq
    ).then([this, cc_seq, where, eptr, _io_states] {
      return notify_out_fault(cc_seq, where, eptr, _io_states);
    });
  }

  // 先覆盖收发快照，随后 fault 只在仍处于 READY 时决定如何恢复。
  io_states = _io_states;
  logger().debug("{} got {} notify_out_fault(): io_states={}",
                 conn, cc_seq, io_states);
  fault(state_t::READY, where, eptr);
  return seastar::now();
}

// 清除退避历史，将套接字的收发和中止责任一起交给处理器。
void ProtocolV2::execute_ready()
{
  // 可靠连接须具备双方会话标识，才能在断开后续接。
  assert(conn.policy.lossy || (client_cookie != 0 && server_cookie != 0));
  // 本次建立成功，下一轮普通故障从初始退避开始。
  protocol_timer.cancel();
  ceph_assert_always(is_socket_valid);
  // I'm not responsible to shutdown the socket at READY
  // 此处清零只表示握手侧交出中止权，底层连接仍然可用。
  is_socket_valid = false;
  // READY 只提交开放命令，收发侧若已进入 drop，仍会接管组装器并中止套接字。
  trigger_state(state_t::READY, io_state_t::open);
#ifdef UNIT_TESTS_BUILT
  if (conn.interceptor) {
    // FIXME: doesn't support cross-core
    conn.interceptor->register_conn_ready(
        conn.get_local_shared_foreign_from_this());
  }
#endif
}

// STANDBY state

// 无可用传输时保留逻辑连接，暂停调度且不启动重拨定时器。
void ProtocolV2::execute_standby()
{
  ceph_assert_always(!is_socket_valid);
  trigger_state(state_t::STANDBY, io_state_t::delay);
}

// 按序处理收发侧的待发通知，必要时唤醒待机连接。
seastar::future<> ProtocolV2::notify_out(
    cc_seq_t cc_seq)
{
  assert(seastar::this_shard_id() == conn.get_messenger_shard_id());
  // 若前序事件未到，保留序号等待后重入，避免越过故障通知。
  if (!crosscore.proceed_or_wait(cc_seq)) {
    logger().debug("{} got {} notify_out(), wait at {}",
                   conn, cc_seq, crosscore.get_in_seq());
    return crosscore.wait(cc_seq
    ).then([this, cc_seq] {
      return notify_out(cc_seq);
    });
  }

  logger().debug("{} got {} notify_out(): at {}",
                 conn, cc_seq, get_state_name(state));
  // 即使已经离开待机，也要在快照中记下待发需求。
  io_states.is_out_queued = true;
  // 仅主动端仍在待机时发起一次拨号，服务端继续等待入站。
  if (unlikely(state == state_t::STANDBY && !conn.policy.server)) {
    logger().info("{} notify_out(): at {}, going to CONNECTING",
                  conn, get_state_name(state));
    execute_connecting();
  }
  return seastar::now();
}

// WAIT state

// 主动端在暂停消息收发期间执行可取消的退避。
void ProtocolV2::execute_wait(bool max_backoff)
{
  ceph_assert_always(!is_socket_valid);
  trigger_state(state_t::WAIT, io_state_t::delay);
  gated_execute("execute_wait", conn, [this, max_backoff] {
    // 取上一轮秒数，定时器重新启动时会覆盖它。
    double backoff = protocol_timer.last_dur();
    // 对端明确要求等待时直接使用配置上限。
    if (max_backoff) {
      backoff = local_conf().get_val<double>("ms_max_backoff");
    // 普通连续失败将等待秒数翻倍，但不超过最大值。
    } else if (backoff > 0) {
      backoff = std::min(local_conf().get_val<double>("ms_max_backoff"), 2 * backoff);
    } else {
      // 尚无退避记录时从配置的初始秒数起步。
      backoff = local_conf().get_val<double>("ms_initial_backoff");
    }
    // 等待完成后重新核对状态，防止与替换或关闭竞争。
    return protocol_timer.backoff(backoff).then([this] {
      if (unlikely(state != state_t::WAIT)) {
        logger().debug("{} triggered {} at the end of execute_wait()",
                       conn, get_state_name(state));
        abort_protocol();
      }
      logger().info("{} execute_wait(): going to CONNECTING", conn);
      // 仅本轮仍在等待时才开始下一次连接。
      execute_connecting();
    }).handle_exception([this](std::exception_ptr eptr) {
      const char *e_what;
      try {
        std::rethrow_exception(eptr);
      } catch (std::exception &e) {
        e_what = e.what();
      }
      logger().info("{} execute_wait(): protocol aborted at {} -- {}",
                    conn, get_state_name(state), e_what);
      // 取消由替换或关闭负责收尾，此处不再安排重试。
      assert(state == state_t::REPLACING ||
             state == state_t::CLOSING);
    });
  });
}

// SERVER_WAIT state

// 被动端发送等待或缺失特性回复后保留连接，等对端断开。
void ProtocolV2::execute_server_wait()
{
  ceph_assert_always(is_socket_valid);
  // 业务收发保持暂停，当前套接字仍由协议掌握。
  trigger_state(state_t::SERVER_WAIT, io_state_t::delay);
  gated_execute("execute_server_wait", conn, [this] {
    // 只读一个字节探知断开，若真收到数据也视为协议失败。
    return frame_assembler->read_exactly(1
    ).then([this](auto bptr) {
      logger().warn("{} SERVER_WAIT got read, abort", conn);
      abort_in_fault();
    }).handle_exception([this](std::exception_ptr eptr) {
      const char *e_what;
      try {
        std::rethrow_exception(eptr);
      } catch (std::exception &e) {
        e_what = e.what();
      }
      logger().info("{} execute_server_wait(): fault at {}, going to CLOSING -- {}",
                    conn, get_state_name(state), e_what);
      // 断流和意外数据均结束临时接入，不向上层分发重置。
      do_close(false);
    });
  });
}

// CLOSING state

// 收发侧主动标记连接失效后，通知信使注销并异步清理。
seastar::future<> ProtocolV2::notify_mark_down(
    cc_seq_t cc_seq)
{
  assert(seastar::this_shard_id() == conn.get_messenger_shard_id());
  // 按通知序号等待先前事件，避免提前注销尚在移交的连接。
  if (!crosscore.proceed_or_wait(cc_seq)) {
    logger().debug("{} got {} notify_mark_down(), wait at {}",
                   conn, cc_seq, crosscore.get_in_seq());
    return crosscore.wait(cc_seq
    ).then([this, cc_seq] {
      return notify_mark_down(cc_seq);
    });
  }

  logger().debug("{} got {} notify_mark_down()",
                 conn, cc_seq);
  // 发起静默关闭即应答通知，完整清理由独立承诺跟踪。
  do_close(false);
  return seastar::now();
}

// 批量关闭时先让出执行权，再等待这条连接的完整清理信号。
seastar::future<> ProtocolV2::close_clean_yielded()
{
  // yield() so that do_close() can be called *after* close_clean_yielded() is
  // applied to all connections in a container using
  // seastar::parallel_for_each(). otherwise, we could erase a connection in
  // the container when seastar::parallel_for_each() is still iterating in it.
  // that'd lead to a segfault.
  // 推迟注销，避免批量遍历尚未结束就删除当前容器元素。
  return seastar::yield(
  ).then([this] {
    // 即使此前已启动关闭，也统一等待同一个完成承诺。
    do_close(false);
    return pr_closed_clean.get_shared_future();

  // connection may be unreferenced from the messenger,
  // so need to hold the additional reference.
  // 额外持有连接到等待结束，防止信使摘除登记后对象提前释放。
  }).finally([conn_ref = conn.shared_from_this()] {});;
}

// 同步撤销连接登记，再异步排空收发、握手任务和底层套接字。
void ProtocolV2::do_close(
    bool is_dispatch_reset,
    std::optional<std::function<void()>> f_accept_new)
{
  // 首次关闭已接管清理，重入时不重复注销、通知或关闭流。
  if (state == state_t::CLOSING) {
    // already closing
    return;
  }

  // 存在新对象登记回调时，旧连接的重置事件也要携带替换标志。
  bool is_replace = f_accept_new ? true : false;
  logger().info("{} closing: reset {}, replace {}", conn,
                is_dispatch_reset ? "yes" : "no",
                is_replace ? "yes" : "no");

  /*
   * atomic operations
   */

  ceph_assert_always(!gate.is_closed());

  // messenger registrations, must before user events
  // 先加入关闭集合保活，再从原集合移除，整个过程不让出分片。
  messenger.closing_conn(
      seastar::static_pointer_cast<SocketConnection>(
        conn.shared_from_this()));
  // 尚未正式登记的接入和服务端等待对象只需移出接入集合。
  if (state == state_t::ACCEPTING || state == state_t::SERVER_WAIT) {
    messenger.unaccept_conn(
      seastar::static_pointer_cast<SocketConnection>(
        conn.shared_from_this()));
  // 已进入建立阶段的连接按对端地址从正式连接表注销。
  } else if (state >= state_t::ESTABLISHING && state < state_t::CLOSING) {
    messenger.unregister_conn(
      seastar::static_pointer_cast<SocketConnection>(
        conn.shared_from_this()));
  } else {
    // cannot happen
    ceph_assert(false);
  }
  // 旧键释放后立即登记新对象，避免异步等待期间出现空档。
  if (f_accept_new) {
    // the replacing connection must be registerred after the replaced
    // connection is unreigsterred.
    (*f_accept_new)();
  }

  // 取消尚未到期的拨号计划，唤醒等待链退出。
  protocol_timer.cancel();
  // 只主动中止握手侧掌管的句柄，就绪态由收发侧负责。
  if (is_socket_valid) {
    frame_assembler->shutdown_socket<true>(&gate);
    is_socket_valid = false;
  }

  // 先发布关闭终态，阻止旧回调继续推进协议。
  trigger_state_phase1(state_t::CLOSING);
  gate.dispatch_in_background(
      "close_io", conn, [this, is_dispatch_reset, is_replace] {
    // this is preemptive
    // 分片切换若仍在途，等目标确定后再发送丢弃命令。
    return wait_switch_io_shard(
    ).then([this, is_dispatch_reset, is_replace] {
      // 先禁止收发并安排退出，再为关闭处理器分配后继序号。
      trigger_state_phase2(state_t::CLOSING, io_state_t::drop);
      auto cc_seq = crosscore.prepare_submit();
      logger().debug("{} send {} IOHandler::close_io(reset={}, replace={})",
                     conn, cc_seq, is_dispatch_reset, is_replace);

      // 当前任务本身就在门内，另挂排空回调以免等待自己。
      std::ignore = gate.close(
      ).then([this] {
        // 门已排空时退出请求必须完成，组装器已归还握手侧。
        ceph_assert_always(!need_exit_io);
        ceph_assert_always(!pr_exit_io.has_value());
        // 仅关闭仍由本对象持有的句柄，已移交或从未接通时跳过。
        if (has_socket) {
          ceph_assert_always(frame_assembler);
          // 在套接字所属分片关闭已中止的流，并等待结果。
          return frame_assembler->close_shutdown_socket();
        } else {
          return seastar::now();
        }
      }).then([this] {
        logger().debug("{} closed!", conn);
        // 从信使的关闭集合移除后才通知所有清理等待者。
        messenger.closed_conn(
            seastar::static_pointer_cast<SocketConnection>(
              conn.shared_from_this()));
        // 至此收发退出、门内任务及持有的套接字关闭均已完成。
        pr_closed_clean.set_value();
#ifdef UNIT_TESTS_BUILT
        closed_clean = true;
        if (conn.interceptor) {
          conn.interceptor->register_conn_closed(
              conn.get_local_shared_foreign_from_this());
        }
#endif
      // connection is unreferenced from the messenger,
      // so need to hold the additional reference.
      // 最终回调持有连接引用，清理链意外失败时终止进程。
      }).handle_exception([conn_ref = conn.shared_from_this(), this] (auto eptr) {
        logger().error("{} closing got unexpected exception {}",
                       conn, eptr);
        ceph_abort();
      });

      // 将处理器关闭任务的结果返回门内，排空回调因此也会等它。
      return seastar::smp::submit_to(
          io_handler.get_shard_id(),
          [this, cc_seq, is_dispatch_reset, is_replace] {
        // 上层已调用 mark_down 时即使请求重置也不再通知，随后释放连接引用并清理分片状态。
        return io_handler.close_io(cc_seq, is_dispatch_reset, is_replace);
      });
      // user can make changes
    });
  });
}

} // namespace crimson::net
