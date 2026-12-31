// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "FrameAssemblerV2.h"

#include "Errors.h"
#include "SocketConnection.h"

using ceph::msgr::v2::FrameAssembler;
using ceph::msgr::v2::FrameError;
using ceph::msgr::v2::preamble_block_t;
using ceph::msgr::v2::segment_t;
using ceph::msgr::v2::Tag;

namespace {

seastar::logger& logger() {
  return crimson::get_logger(ceph_subsys_ms);
}

} // namespace anonymous

namespace crimson::net {

// 以当前分片作为初始工作位置，先由协议层完成握手。
FrameAssemblerV2::FrameAssemblerV2(SocketConnection &_conn)
  : conn{_conn}, sid{seastar::this_shard_id()}
{
  // 创建位置必须与连接的信使一致，后续才可移交给收发分片。
  assert(seastar::this_shard_id() == conn.get_messenger_shard_id());
}

// 回到信使分片后解除连接对套接字的借用。
FrameAssemblerV2::~FrameAssemblerV2()
{
  assert(seastar::this_shard_id() == conn.get_messenger_shard_id());
  // 收发方若尚未交回工作权，此时不能释放组装器。
  assert(seastar::this_shard_id() == sid);
  // 替换期间可能已将套接字移交给另一条连接。
  if (has_socket()) {
    // 仍持有时先清除连接中的指针，随后释放外来引用。
    std::ignore = move_socket();
  }
}

#ifdef UNIT_TESTS_BUILT
// should be consistent to intercept() in ProtocolV2.cc
seastar::future<> FrameAssemblerV2::intercept_frames(
    std::vector<Breakpoint> bps,
    bp_type_t type)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  if (!conn.interceptor) {
    return seastar::now();
  }
  return conn.interceptor->intercept(conn, bps
  ).then([this, type](bp_action_t action) {
    return seastar::smp::submit_to(
        socket->get_shard_id(),
        [this, type, action] {
      socket->set_trap(type, action, &conn.interceptor->blocker);
    });
  });
}
#endif

// 横幅协商完成后同步两端采用的帧格式。
void FrameAssemblerV2::set_is_rev1(bool _is_rev1)
{
  assert(seastar::this_shard_id() == sid);
  // 保存协商结果，后续建立会话处理器时也要使用。
  is_rev1 = _is_rev1;
  // 让后续发出的帧采用协商格式。
  tx_frame_asm.set_is_rev1(_is_rev1);
  // 接收侧同步调整首段和尾部的解析方式。
  rx_frame_asm.set_is_rev1(_is_rev1);
}

// 根据认证结果为本次连接安装成对的收发处理器。
void FrameAssemblerV2::create_session_stream_handlers(
  const AuthConnectionMeta &auth_meta,
  bool crossed)
{
  assert(seastar::this_shard_id() == sid);
  // 安全模式按角色分配收发初始值，主动端传假、接入端传真，非安全模式返回空处理器。
  session_stream_handlers = ceph::crypto::onwire::rxtx_t::create_handler_pair(
      nullptr, auth_meta, is_rev1, crossed);
}

// 重启握手时去掉上一轮协商留下的流状态。
void FrameAssemblerV2::reset_handlers()
{
  assert(seastar::this_shard_id() == sid);
  // 清空加解密处理器，避免用旧会话状态读取新握手。
  session_stream_handlers = { nullptr, nullptr };
  // 同步解除压缩和解压缩处理器。
  session_comp_handlers = { nullptr, nullptr };
}

// 将接入方已建立的传输通道移交给保留的逻辑连接。
FrameAssemblerV2::mover_t
FrameAssemblerV2::to_replace()
{
  assert(seastar::this_shard_id() == sid);
  // 只能交出仍可收发的通道，已请求停用的套接字不可接管。
  assert(is_socket_valid());

  // 移交只带走会话状态，先丢弃当前帧和签名记录。
  clear();

  // 套接字和两组处理器作为整体移动，保留各自的收发进度。
  return mover_t{
      move_socket(),
      std::move(session_stream_handlers),
      std::move(session_comp_handlers)};
}

// 在接管方替换传输通道，沿用接管方的连接对象。
seastar::future<> FrameAssemblerV2::replace_by(FrameAssemblerV2::mover_t &&mover)
{
  assert(seastar::this_shard_id() == sid);

  // 防止原通道未消费的段或握手字节混入新通道。
  clear();

  // 就地更换处理器，已有编解码器仍引用这两个成员。
  session_stream_handlers = std::move(mover.session_stream_handlers);
  session_comp_handlers = std::move(mover.session_comp_handlers);
  // 仍持有旧套接字时，调用方必须已先将它停用。
  if (has_socket()) {
    // 返回的异步结果还要等旧套接字所在分片完成关闭。
    return replace_shutdown_socket(std::move(mover.socket));
  } else {
    // 没有旧通道可清理，直接接管即可。
    set_socket(std::move(mover.socket));
    // 新通道安装完成，无需再等待跨分片关闭。
    return seastar::now();
  }
}

// 从本次握手的第一个待签名字节开始记录。
void FrameAssemblerV2::start_recording()
{
  assert(seastar::this_shard_id() == sid);
  // 打开记录开关，后续握手读写会分别追加到两个方向的缓冲链。
  record_io = true;
  // 清掉上次握手残留的收发内容，避免签名覆盖多次连接。
  rxbuf.clear();
  txbuf.clear();
}

// 把本轮记录交给协议层计算和验证签名。
FrameAssemblerV2::record_bufs_t
FrameAssemblerV2::stop_recording()
{
  assert(seastar::this_shard_id() == sid);
  // 停止操作必须与先前开始记录配对。
  ceph_assert_always(record_io == true);
  // 在发送签名帧之前关掉记录，排除签名帧自身。
  record_io = false;
  // 移出两条缓冲链，协议层可跨异步回调保留发送记录。
  return record_bufs_t{std::move(rxbuf), std::move(txbuf)};
}

// 判断是否持有套接字，同时核对连接中的借用视图。
bool FrameAssemblerV2::has_socket() const
{
  // 所有权和借用指针必须同时存在或同时为空。
  assert((socket && conn.socket) || (!socket && !conn.socket));
  // 持有引用不代表套接字仍可通信。
  return bool(socket);
}

// 根据工作分片可直接读取的状态判断通道能否继续使用。
bool FrameAssemblerV2::is_socket_valid() const
{
  assert(seastar::this_shard_id() == sid);
#ifndef NDEBUG
  if (has_socket() && socket->get_shard_id() == sid) {
    assert(socket->is_shutdown() == is_socket_shutdown);
  }
#endif
  // 即使远端停用任务尚在排队，本地也应立即拒绝复用。
  return has_socket() && !is_socket_shutdown;
}

// 在套接字可用时获取收发任务应提交到的分片。
seastar::shard_id
FrameAssemblerV2::get_socket_shard_id() const
{
  assert(seastar::this_shard_id() == sid);
  // 已停用的套接字不能作为下一轮正常收发的定位依据。
  assert(is_socket_valid());
  // 读取套接字自身的归属，握手分片可能与之不同。
  return socket->get_shard_id();
}

// 从当前组装器中拆出套接字，交给替换或释放路径。
SocketFRef FrameAssemblerV2::move_socket()
{
  assert(has_socket());
  // 先清掉连接的裸指针，防止所有权转走后仍被访问。
  conn.set_socket(nullptr);
  // 外来引用保留原分片信息，接管者可据此调度关闭。
  return std::move(socket);
}

// 在信使管理连接时安装新通道。
void FrameAssemblerV2::set_socket(SocketFRef &&new_socket)
{
  assert(seastar::this_shard_id() == sid);
  // 要求旧引用已移走且传入引用有效，避免覆盖待关闭的套接字。
  assert(!has_socket());
  assert(new_socket);
  // 先取得所有权，再向连接公开借用指针。
  socket = std::move(new_socket);
  conn.set_socket(socket.get());
  // 停用标记属于旧通道，新套接字从可用状态开始。
  is_socket_shutdown = false;
  assert(is_socket_valid());
}

// 主动连接方把对端观察到的本端端口记在套接字上。
void FrameAssemblerV2::learn_socket_ephemeral_port_as_connector(uint16_t port)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  // Note: may not invoke on the socket core
  // 这里只更新临时端口元数据，不在握手分片直接操作输入输出流。
  socket->learn_ephemeral_port_as_connector(port);
}

// 请求停止双向收发，流的异步关闭留给后续清理阶段。
template <bool may_cross_core>
void FrameAssemblerV2::shutdown_socket(crimson::common::Gated *gate)
{
  assert(seastar::this_shard_id() == sid);
  // 只允许对尚未停用的通道发起一次停用。
  assert(is_socket_valid());
  // 先在工作分片标记不可用，消除跨分片提交和实际执行之间的重复停用窗口。
  is_socket_shutdown = true;
  // 握手路径即使套接字恰好同分片，也按可跨分片的方式跟踪任务。
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    // 后台任务必须纳入门控，关闭流程才可等待它退出。
    assert(gate);
    // 调用立即返回，门控跟踪提交到套接字分片的异步结果。
    gate->dispatch_in_background("shutdown_socket", conn, [this] {
      // 把底层输入输出的停用操作送回套接字所在分片。
      return seastar::smp::submit_to(
          socket->get_shard_id(), [this] {
        // 中断两向套接字操作，让挂起的读写得以退出。
        socket->shutdown();
      });
    });
  } else {
    // 正常收发已经位于套接字分片，不应另传后台门控。
    assert(socket->get_shard_id() == sid);
    assert(!gate);
    // 在本分片直接停用，无需等另一分片调度。
    socket->shutdown();
  }
}
template void FrameAssemblerV2::shutdown_socket<true>(crimson::common::Gated *);
template void FrameAssemblerV2::shutdown_socket<false>(crimson::common::Gated *);

// 换入新通道的同时，为旧套接字安排独立的关闭流程。
seastar::future<> FrameAssemblerV2::replace_shutdown_socket(SocketFRef &&new_socket)
{
  assert(seastar::this_shard_id() == sid);
  // 要替换的旧套接字必须仍被持有且已经停用。
  assert(has_socket());
  assert(!is_socket_valid());
  // 先取走旧引用，保留关闭所需的原分片号。
  auto old_socket = move_socket();
  auto old_socket_shard_id = old_socket->get_shard_id();
  // 旧通道关闭前就安装新通道，后续回调不能再从成员取旧对象。
  set_socket(std::move(new_socket));
  // 只把旧引用送回其归属分片，新通道可能在另一分片。
  return seastar::smp::submit_to(
      old_socket_shard_id,
      [old_socket = std::move(old_socket)]() mutable {
    // 等待旧输入输出流都关闭，空回调捕获引用以延长对象寿命。
    return old_socket->close(
    ).then([sock = std::move(old_socket)] {});
  });
}

// 最终关闭已停用的套接字，组装器继续持有引用。
seastar::future<> FrameAssemblerV2::close_shutdown_socket()
{
  assert(seastar::this_shard_id() == sid);
  // 必须先停用再关闭，且不能在移交套接字后调用。
  assert(has_socket());
  assert(!is_socket_valid());
  // 任务借用组装器，调用方须等返回的异步结果结束再销毁它。
  return seastar::smp::submit_to(
      socket->get_shard_id(), [this] {
    // 把流关闭的完成状态传回信使分片。
    return socket->close();
  });
}

// 读取指定字节数的连续缓冲，短读异常沿异步结果向上传播。
template <bool may_cross_core>
seastar::future<ceph::bufferptr>
FrameAssemblerV2::read_exactly(std::size_t bytes)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  // 握手在信使分片发起读取，实际输入流可能在另一分片。
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    // 将字节数按值带到输入流所在分片。
    return seastar::smp::submit_to(
        socket->get_shard_id(), [this, bytes] {
      // 零字节请求返回空缓冲，可用于没有独立尾部的帧。
      return socket->read_exactly(bytes);
    }).then([this](auto bptr) {
      // 读取成功后回到信使分片，只有签名记录期间才保留这段字节。
      if (record_io) {
        // 追加时保留原缓冲供随后解析使用。
        rxbuf.append(bptr);
      }
      // 把读到的连续数据交给前导块或分段解析路径。
      return bptr;
    });
  } else {
    // 正常收发直接使用本分片输入流，不再收集握手记录。
    assert(socket->get_shard_id() == sid);
    return socket->read_exactly(bytes);
  }
}
template seastar::future<ceph::bufferptr> FrameAssemblerV2::read_exactly<true>(std::size_t);
template seastar::future<ceph::bufferptr> FrameAssemblerV2::read_exactly<false>(std::size_t);

// 按指定字节数读取缓冲链，允许结果由多个片段组成。
template <bool may_cross_core>
seastar::future<ceph::bufferlist>
FrameAssemblerV2::read(std::size_t bytes)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  // 横幅载荷可由信使分片发起读取。
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    // 回到套接字分片消费输入，读不足时不会进入成功回调。
    return seastar::smp::submit_to(
        socket->get_shard_id(), [this, bytes] {
      // 底层按剩余字节数收集片段，直到满足请求。
      return socket->read(bytes);
    }).then([this](auto buf) {
      // 在原工作分片决定本次数据是否计入握手记录。
      if (record_io) {
        // 按原有片段顺序保留收到的载荷。
        rxbuf.append(buf);
      }
      // 记录后仍把缓冲链交给协议解析。
      return buf;
    });
  } else {
    // 同分片读取直接返回底层结果，不经过签名记录路径。
    assert(socket->get_shard_id() == sid);
    return socket->read(bytes);
  }
}
template seastar::future<ceph::bufferlist> FrameAssemblerV2::read<true>(std::size_t);
template seastar::future<ceph::bufferlist> FrameAssemblerV2::read<false>(std::size_t);

// 把缓冲链交给输出流，可由调用方稍后统一刷新。
template <bool may_cross_core>
seastar::future<>
FrameAssemblerV2::write(ceph::bufferlist buf)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  // 可跨分片的写入从信使分片出发。
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    // 若正在记录，必须在移动缓冲链之前留存握手字节。
    if (record_io) {
      txbuf.append(buf);
    }
    // 把缓冲所有权随任务送到套接字分片。
    return seastar::smp::submit_to(
        socket->get_shard_id(), [this, buf = std::move(buf)]() mutable {
      // 返回写入结果，此处没有额外请求刷新。
      return socket->write(std::move(buf));
    });
  } else {
    // 本地批量发送直接使用当前分片的输出流。
    assert(socket->get_shard_id() == sid);
    return socket->write(std::move(buf));
  }
}
template seastar::future<> FrameAssemblerV2::write<true>(ceph::bufferlist);
template seastar::future<> FrameAssemblerV2::write<false>(ceph::bufferlist);

// 刷新此前已写入的输出，单独刷新不会追加握手记录。
template <bool may_cross_core>
seastar::future<>
FrameAssemblerV2::flush()
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  // 信使发起刷新时要定位实际持有输出流的分片。
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    // 将目标分片上刷新的完成或失败传回调用方。
    return seastar::smp::submit_to(
        socket->get_shard_id(), [this] {
      return socket->flush();
    });
  } else {
    // 收发分片可直接刷新，完成仍不表示收到了对端确认。
    assert(socket->get_shard_id() == sid);
    return socket->flush();
  }
}
template seastar::future<> FrameAssemblerV2::flush<true>();
template seastar::future<> FrameAssemblerV2::flush<false>();

// 在一次套接字分片调用中完成写入和刷新。
template <bool may_cross_core>
seastar::future<>
FrameAssemblerV2::write_flush(ceph::bufferlist buf)
{
  assert(seastar::this_shard_id() == sid);
  assert(has_socket());
  // 握手一侧可在信使分片提交整次操作。
  if constexpr (may_cross_core) {
    assert(conn.get_messenger_shard_id() == sid);
    // 只记录待发字节，刷新动作本身没有新的签名内容。
    if (unlikely(record_io)) {
      txbuf.append(buf);
    }
    // 移动缓冲链到目标分片，避免在写入和刷新之间往返调度。
    return seastar::smp::submit_to(
        socket->get_shard_id(), [this, buf = std::move(buf)]() mutable {
      // 由套接字保证写入后再刷新，调用方等待两步的结果。
      return socket->write_flush(std::move(buf));
    });
  } else {
    // 同分片直接移交缓冲并等待组合操作。
    assert(socket->get_shard_id() == sid);
    return socket->write_flush(std::move(buf));
  }
}
template seastar::future<> FrameAssemblerV2::write_flush<true>(ceph::bufferlist);
template seastar::future<> FrameAssemblerV2::write_flush<false>(ceph::bufferlist);

// 每帧先读前导块，返回标签和可供限流决策使用的分段描述。
template <bool may_cross_core>
seastar::future<FrameAssemblerV2::read_main_t>
FrameAssemblerV2::read_main_preamble()
{
  assert(seastar::this_shard_id() == sid);
  // 上一帧的前导块不再参与本次拆段。
  rx_preamble.clear();
  // 以当前修订版和保护模式决定线上字节数，读足后才开始解析。
  return read_exactly<may_cross_core>(
    rx_frame_asm.get_preamble_onwire_len()
  ).then([this](auto bptr) {
    // 保留前导块到载荷解析结束，首段可能有部分字节内嵌于此。
    rx_preamble.append(std::move(bptr));
    Tag tag;
    try {
      // 提取帧类型并将各段描述保存在接收组装器内。
      tag = rx_frame_asm.disassemble_preamble(rx_preamble);
    // 前导块格式错误时不能依赖其长度继续读取。
    } catch (FrameError& e) {
      logger().warn("{} read_main_preamble: {}", conn, e.what());
      // 将帧解析错误转换成网络层协商失败，交给上层故障路径。
      throw std::system_error(make_error_code(crimson::net::error::negotiation_failure));
    }
#ifdef UNIT_TESTS_BUILT
    return intercept_frame(tag, false
    ).then([this, tag] {
      return read_main_t{tag, &rx_frame_asm};
    });
#else
    return read_main_t{tag, &rx_frame_asm};
#endif
  });
}
template seastar::future<FrameAssemblerV2::read_main_t> FrameAssemblerV2::read_main_preamble<true>();
template seastar::future<FrameAssemblerV2::read_main_t> FrameAssemblerV2::read_main_preamble<false>();

// 依照刚解析的前导块串行读完各段和尾部，再决定交付、丢弃或报错。
template <bool may_cross_core>
seastar::future<FrameAssemblerV2::read_payload_t*>
FrameAssemblerV2::read_frame_payload(bool allow_aborted)
{
  assert(seastar::this_shard_id() == sid);
  // 清空上帧结果，之前返回的段指针不再代表旧帧内容。
  rx_segments_data.clear();
  // 每次只读取一个段，成功追加后才推进下一轮。
  return seastar::do_until(
    [this] {
      // 已收集段数达到前导块声明的数量时转入尾部读取。
      return rx_frame_asm.get_num_segments() == rx_segments_data.size();
    },
    [this] {
      // TODO: create aligned and contiguous buffer from socket
      // 已追加的段数正好是下一个段的零基下标。
      const size_t seg_idx = rx_segments_data.size();
      // 非默认对齐要求目前只作记录，读取路径没有据此重新分配。
      if (uint16_t alignment = rx_frame_asm.get_segment_align(seg_idx);
          alignment != segment_t::DEFAULT_ALIGNMENT) {
        logger().trace("{} cannot allocate {} aligned buffer at segment desc index {}",
                       conn, alignment, rx_segments_data.size());
      }
      // 按线上字节数读取，填充、校验和首段内嵌都会影响它与逻辑长度的关系。
      uint32_t onwire_len = rx_frame_asm.get_segment_onwire_len(seg_idx);
      // TODO: create aligned and contiguous buffer from socket
      // 即使线上长度为零也保留段位置，避免后续下标错位。
      return read_exactly<may_cross_core>(onwire_len
      ).then([this](auto bptr) {
        logger().trace("{} RECV({}) frame segment[{}]",
                       conn, bptr.length(), rx_segments_data.size());
        // 用缓冲链承接本段数据，供底层拆段器就地还原。
        bufferlist segment;
        segment.append(std::move(bptr));
        // 仅在读取成功后追加，下一轮据此选取新的段描述。
        rx_segments_data.emplace_back(std::move(segment));
      });
    }
  ).then([this] {
    // 所有段读完才读尾部，协议 2.1 的单段帧尾长为零。
    return read_exactly<may_cross_core>(rx_frame_asm.get_epilogue_onwire_len());
  }).then([this, allow_aborted](auto bptr) -> read_payload_t* {
    logger().trace("{} RECV({}) frame epilogue", conn, bptr.length());
    // 只有拆段器正常返回后才据其结果判断发送方是否撤销。
    bool ok = false;
    try {
      bufferlist rx_epilogue;
      // 将尾部与本帧前导块和各段一起交给拆段器。
      rx_epilogue.append(std::move(bptr));
      // 按协商模式还原并校验分段，正常返回假表示发送方晚撤销。
      ok = rx_frame_asm.disassemble_segments(rx_preamble, rx_segments_data.data(), rx_epilogue);
    // 帧结构或校验出错时不能按正常撤销跳过。
    } catch (FrameError& e) {
      logger().error("read_frame_payload: {} {}", conn, e.what());
      // 把拆段错误交给网络层故障处理。
      throw std::system_error(make_error_code(crimson::net::error::negotiation_failure));
    // 认证标签不匹配时也不允许交付任何段。
    } catch (ceph::crypto::onwire::MsgAuthError&) {
      logger().error("read_frame_payload: {} bad auth tag", conn);
      // 向上报告同一网络错误，允许撤销的选项不会吞掉认证失败。
      throw std::system_error(make_error_code(crimson::net::error::negotiation_failure));
    }
    // we do have a mechanism that allows transmitter to start sending message
    // and abort after putting entire data field on wire. This will be used by
    // the kernel client to avoid unnecessary buffering.
    // 此时完整帧已经消费，输入位置允许直接读取下一帧。
    if (!ok) {
      // The sender aborted the frame late (FRAME_LATE_STATUS_ABORTED).
      // The full frame including the epilogue has already been read off
      // the wire (the sender zero-pads the remainder), so the stream is
      // positioned at the next frame and the aborted frame can simply be
      // dropped -- see ProtocolV2::_handle_read_frame_epilogue_main() for
      // the classic messenger equivalent.
      // 普通消息路径显式允许撤销，握手与控制帧默认拒绝。
      if (allow_aborted) {
        logger().debug("{} read_frame_payload: late frame abort from the"
                       " sender, dropping the frame", conn);
        // 空指针让收发循环归还已申请的字节配额并跳过消息分发。
        return nullptr;
      }
      logger().warn("{} read_frame_payload: unexpected late frame abort",
                    conn);
      // 未授权撤销时以协议故障终止本轮读取。
      throw std::system_error(make_error_code(crimson::net::error::negotiation_failure));
    }
    // 返回内部段容器的借用指针，调用者须在下一帧复用前完成消费。
    return &rx_segments_data;
  });
}
template seastar::future<FrameAssemblerV2::read_payload_t*> FrameAssemblerV2::read_frame_payload<true>(bool);
template seastar::future<FrameAssemblerV2::read_payload_t*> FrameAssemblerV2::read_frame_payload<false>(bool);

void FrameAssemblerV2::log_main_preamble(const ceph::bufferlist &bl)
{
  const auto main_preamble =
    reinterpret_cast<const preamble_block_t*>(bl.front().c_str());
  logger().trace("{} SEND({}) frame: tag={}, num_segments={}, crc={}",
                 conn, bl.length(), (int)main_preamble->tag,
                 (int)main_preamble->num_segments, (uint32_t)main_preamble->crc);
}

// 为每条连接单独分配组装器，移交时保持对象地址稳定。
FrameAssemblerV2Ref FrameAssemblerV2::create(SocketConnection &conn)
{
  return std::make_unique<FrameAssemblerV2>(conn);
}

// 在切换工作分片或替换通道前清空临时状态，保留独立管理的会话处理器。
void FrameAssemblerV2::clear()
{
  // 先停止记录，避免后续读写继续追加到旧握手。
  record_io = false;
  // 释放两个方向积累的签名字节。
  rxbuf.clear();
  txbuf.clear();
  // 同时丢弃前导块和分段，防止跨通道拼接一帧。
  rx_preamble.clear();
  rx_segments_data.clear();
}

} // namespace crimson::net
