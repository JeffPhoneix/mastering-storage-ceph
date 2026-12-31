// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "msg/async/frames_v2.h"
#include "msg/async/crypto_onwire.h"
#include "msg/async/compression_onwire.h"

#include "crimson/common/config_proxy.h" // for local_conf()
#include "crimson/common/gated.h"
#include "crimson/net/Socket.h"

#ifdef UNIT_TESTS_BUILT
#include "Interceptor.h"
#endif

namespace crimson::net {

// 连接保留套接字的借用指针，实际所有权由帧组装器管理。
class SocketConnection;
// 协议握手与正常收发共用同一个有状态的帧组装器。
class FrameAssemblerV2;
// 在协议和收发处理器之间移动唯一指针，确保同一时刻只有一方接管。
using FrameAssemblerV2Ref = std::unique_ptr<FrameAssemblerV2>;

// 把第二版信使协议的帧编解码与分片上的异步套接字操作串起来。
class FrameAssemblerV2 {
public:
  // 在信使分片创建，连接须比组装器存活更久。
  FrameAssemblerV2(SocketConnection &conn);

  // 销毁前应已将组装器交回信使分片。
  ~FrameAssemblerV2();

  // 套接字和会话处理器由此实例独占，禁止复制。
  FrameAssemblerV2(const FrameAssemblerV2 &) = delete;

  // 编解码器指向本对象成员，跨分片只移动持有它的指针。
  FrameAssemblerV2(FrameAssemblerV2 &&) = delete;

  // 由旧工作分片在移交前调用，调用本身不会调度到目标分片。
  void set_shard_id(seastar::shard_id _sid) {
    // 只有当前使用方能交出组装器。
    assert(seastar::this_shard_id() == sid);
    // 先在原分片释放握手记录和当前帧缓冲，保留协商好的会话处理器。
    clear();
    // 更新后应由目标分片继续访问帧状态。
    sid = _sid;
  }

  // 查询组装器的工作分片，握手时它可与套接字分片不同。
  seastar::shard_id get_shard_id() const {
    return sid;
  }

  // 双向编解码必须同时切到协商出的协议修订版。
  void set_is_rev1(bool is_rev1);

  // 认证完成后按连接角色配置收发方向，接入端交换两个方向的初始值。
  void create_session_stream_handlers(
      const AuthConnectionMeta &auth_meta,
      bool crossed);

  // 新一轮握手前解除旧会话的加密和压缩状态。
  void reset_handlers();

  /*
   * replacing
   */

  // 替换连接时把已握手的套接字与对应的流状态一起交给保留的会话。
  struct mover_t {
    // 携带套接字的原分片归属，供接管后定位收发位置。
    SocketFRef socket;
    // 保存双向加解密进度，避免接管时从初始状态重新开始。
    ceph::crypto::onwire::rxtx_t session_stream_handlers;
    // 随套接字一并转交双向压缩处理器。
    ceph::compression::onwire::rxtx_t session_comp_handlers;
  };

  // 交出可用套接字后，本组装器不再持有它。
  mover_t to_replace();

  // 安装传入的会话，若还持有已停用的旧套接字则等待其关闭。
  seastar::future<> replace_by(mover_t &&);

  /*
   * auth signature interfaces
   */

  // 从空记录开始收集本轮签名覆盖的握手字节。
  void start_recording();

  // 保留两个方向的原始字节序列，双方用相反方向的记录核对签名。
  struct record_bufs_t {
    // 收到的握手字节用于计算发给对端的签名。
    ceph::bufferlist rxbuf;
    // 已交给发送路径的握手字节用于核对对端签名。
    ceph::bufferlist txbuf;
  };
  // 终止记录并转移缓冲，随后交换的签名帧不再被记录。
  record_bufs_t stop_recording();

  /*
   * socket maintainence interfaces
   */

  // 检查是否仍持有尚未发起停用的套接字。
  // the socket exists and not shutdown
  bool is_socket_valid() const;

  // 返回实际执行底层读写的分片，要求套接字仍可用。
  seastar::shard_id get_socket_shard_id() const;

  // 接管非空套接字并同步连接中的借用指针。
  void set_socket(SocketFRef &&);

  // 主动端从对端通报的地址中获知本次连接使用的临时端口。
  void learn_socket_ephemeral_port_as_connector(uint16_t port);

  // 跨分片停用要用门控跟踪后台任务，本地停用则传空指针。
  // if may_cross_core == true, gate is required for cross-core shutdown
  template <bool may_cross_core>
  void shutdown_socket(crimson::common::Gated *gate);

  // 先切换到新套接字，再等待原分片关闭旧套接字。
  seastar::future<> replace_shutdown_socket(SocketFRef &&);

  // 等待已停用套接字的输入和输出流关闭，不移走其引用。
  seastar::future<> close_shutdown_socket();

  /*
   * socket read and write interfaces
   */

  // 按字节数读足一个连续缓冲，非零请求短读会使异步结果失败。
  template <bool may_cross_core = true>
  seastar::future<ceph::bufferptr> read_exactly(std::size_t bytes);

  // 按字节数读足缓冲链，握手用它接收可变长横幅载荷。
  template <bool may_cross_core = true>
  seastar::future<ceph::bufferlist> read(std::size_t bytes);

  // 交出待写缓冲链，不要求在这次调用中刷新输出流。
  template <bool may_cross_core = true>
  seastar::future<> write(ceph::bufferlist);

  // 等待本地输出流刷新，不能据此推断对端已处理消息。
  template <bool may_cross_core = true>
  seastar::future<> flush();

  // 将写入与刷新组合为一次调度，握手发出一帧后可接着等回应。
  template <bool may_cross_core = true>
  seastar::future<> write_flush(ceph::bufferlist);

  /*
   * frame read and write interfaces
   */

  // 先返回帧类型和分段描述，收发循环据此决定是否申请字节配额。
  /// may throw negotiation_failure as fault
  struct read_main_t {
    // 标签区分普通消息、确认和握手控制帧等类型。
    ceph::msgr::v2::Tag tag;
    // 借用本次解析产生的描述，下一帧会复用同一接收解码器。
    const ceph::msgr::v2::FrameAssembler *rx_frame_asm;
  };
  // 按当前协议版本和安全模式读取前导块并解析段布局。
  template <bool may_cross_core = true>
  seastar::future<read_main_t> read_main_preamble();

  // 载荷按前导块中的段序号排列，结果保存在组装器内部。
  /// may throw negotiation_failure as fault
  ///
  /// A sender may legally abort a frame after it has started to put it
  /// on the wire (FRAME_LATE_STATUS_ABORTED in the epilogue) -- the kernel
  /// client does this when it revokes an in-flight message (e.g. resending
  /// an osd op after an osdmap change).  With allow_aborted=true such a
  /// frame resolves to nullptr so the caller can drop it and keep reading;
  /// otherwise it throws negotiation_failure (a connection fault).
  using read_payload_t = ceph::msgr::v2::segment_bls_t;
  // FIXME: read_payload_t cannot be no-throw move constructible
  // 仅允许撤销时才可能返回空指针，成功返回的段须在下次复用之前消费。
  template <bool may_cross_core = true>
  seastar::future<read_payload_t*> read_frame_payload(bool allow_aborted = false);

  // 将帧编码成可追加到批量输出中的缓冲链，这一步不写套接字。
  template <class F>
  ceph::bufferlist get_buffer(F &tx_frame) {
    // 发送状态由当前工作分片独占。
    assert(seastar::this_shard_id() == sid);
    // 通过发送方向的组装器应用本会话的帧格式和保护模式。
    auto bl = tx_frame.get_buffer(tx_frame_asm);
    log_main_preamble(bl);
    return bl;
  }

  // 单帧发送会把编码结果交给写入并刷新路径。
  template <class F, bool may_cross_core = true>
  seastar::future<> write_flush_frame(F &tx_frame) {
    assert(seastar::this_shard_id() == sid);
    // 在当前分片完成编码，跨分片时只移交生成的字节链。
    auto bl = get_buffer(tx_frame);
#ifdef UNIT_TESTS_BUILT
    return intercept_frame(F::tag, true
    ).then([this, bl=std::move(bl)]() mutable {
      return write_flush<may_cross_core>(std::move(bl));
    });
#else
    return write_flush<may_cross_core>(std::move(bl));
#endif
  }

  // 为指定连接建立独占的组装器，初始尚无套接字。
  static FrameAssemblerV2Ref create(SocketConnection &conn);

#ifdef UNIT_TESTS_BUILT
  seastar::future<> intercept_frames(
      std::vector<ceph::msgr::v2::Tag> tags,
      bool is_write) {
    auto type = is_write ? bp_type_t::WRITE : bp_type_t::READ;
    std::vector<Breakpoint> bps;
    for (auto &tag : tags) {
      bps.emplace_back(Breakpoint{tag, type});
    }
    return intercept_frames(bps, type);
  }

  seastar::future<> intercept_frame(
      ceph::msgr::v2::Tag tag,
      bool is_write) {
    auto type = is_write ? bp_type_t::WRITE : bp_type_t::READ;
    std::vector<Breakpoint> bps;
    bps.emplace_back(Breakpoint{tag, type});
    return intercept_frames(bps, type);
  }

  seastar::future<> intercept_frame(
      custom_bp_t bp,
      bool is_write) {
    auto type = is_write ? bp_type_t::WRITE : bp_type_t::READ;
    std::vector<Breakpoint> bps;
    bps.emplace_back(Breakpoint{bp});
    return intercept_frames(bps, type);
  }
#endif

private:
#ifdef UNIT_TESTS_BUILT
  seastar::future<> intercept_frames(
      std::vector<Breakpoint> bps,
      bp_type_t type);
#endif

  // 检查是否持有套接字，已停用但尚未释放时也返回真。
  bool has_socket() const;

  // 先撤销连接上的借用指针，再转移套接字所有权。
  SocketFRef move_socket();

  // 清除不能随分片或套接字一起沿用的临时缓冲。
  void clear();

  void log_main_preamble(const ceph::bufferlist &bl);

  // 借用所属连接以查询信使分片并同步套接字视图。
  SocketConnection &conn;

  // 跨分片持有实际套接字，读写仍须回到它的归属分片。
  SocketFRef socket;

  // 本地标记记录停用已经发起，跨分片任务可能还没有执行完。
  // checking Socket::is_shutdown() synchronously is impossible when sid is
  // different from the socket sid.
  bool is_socket_shutdown = false;

  // 当前允许使用组装器的分片，进入正常收发时切到套接字所在分片。
  // the current working shard, can be messenger or socket shard.
  // if is messenger shard, should call interfaces with may_cross_core = true.
  seastar::shard_id sid;

  /*
   * auth signature
   *
   * only in the messenger core
   */

  // 只在握手签名覆盖的时间段内记录读写字节。
  bool record_io = false;

  // 按读取完成顺序累积对端发来的握手内容。
  ceph::bufferlist rxbuf;

  // 在移交发送缓冲前留存本端握手内容。
  ceph::bufferlist txbuf;

  /*
   * frame data and handlers
   */

  // 两个帧编解码器共享这对处理器的地址，初始双向均未启用加密。
  ceph::crypto::onwire::rxtx_t session_stream_handlers = { nullptr, nullptr };

  // 压缩处理器预留双向位置，本类初始不配置压缩。
  // TODO
  ceph::compression::onwire::rxtx_t session_comp_handlers = { nullptr, nullptr };

  // 默认采用第二版协议的初始格式，横幅协商后可启用修订格式。
  bool is_rev1 = false;

  // 发送组装器取本地数据校验配置，并引用当前会话的处理器。
  ceph::msgr::v2::FrameAssembler tx_frame_asm{
    &session_stream_handlers, is_rev1, common::local_conf()->ms_crc_data,
    &session_comp_handlers};

  // 接收组装器独立保存段描述，发送其他帧不会覆盖待解码布局。
  ceph::msgr::v2::FrameAssembler rx_frame_asm{
    &session_stream_handlers, is_rev1, common::local_conf()->ms_crc_data,
    &session_comp_handlers};

  // in the messenger core during handshake,
  // and in the socket core during open,
  // must be cleaned before switching cores.

  // 保存前导块直到拆段结束，安全模式下其中可能内嵌首段数据。
  ceph::bufferlist rx_preamble;

  // 按段序号存储当前帧，已收集的段数也指示下一次读取位置。
  read_payload_t rx_segments_data;
};

} // namespace crimson::net
