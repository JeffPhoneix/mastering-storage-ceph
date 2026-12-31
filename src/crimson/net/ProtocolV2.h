// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/shared_future.hh>
#include <seastar/core/sleep.hh>

#include "io_handler.h"

namespace crimson::net {

// 信使分片上的协议状态机，负责握手、竞争裁决和向收发分片移交连接。
class ProtocolV2 final : public HandshakeListener {
  // 本地认证元数据可在握手和替换过程中转交给另一协议实例。
  using AuthConnectionMetaRef = seastar::lw_shared_ptr<AuthConnectionMeta>;

public:
  // 与同一连接的收发处理器配对，双方通过有序通知协调。
  ProtocolV2(SocketConnection &,
             IOHandler &);

  // 销毁前由关闭流程排空持有本对象的异步回调。
  ~ProtocolV2() final;

  // 后台任务按地址引用状态机，禁止复制和搬迁。
  ProtocolV2(const ProtocolV2 &) = delete;
  ProtocolV2(ProtocolV2 &&) = delete;
  ProtocolV2 &operator=(const ProtocolV2 &) = delete;
  ProtocolV2 &operator=(ProtocolV2 &&) = delete;

/**
 * as HandshakeListener
 */
private:
  // 收发侧发现待发数据时按序通知，允许待机主动端恢复拨号。
  seastar::future<> notify_out(
      cc_seq_t cc_seq) final;

  // 携带故障位置、异常与收发快照，供信使分片决定恢复方式。
  seastar::future<> notify_out_fault(
      cc_seq_t cc_seq,
      const char *where,
      std::exception_ptr,
      io_handler_state) final;

  // 上层已要求断开时，按序启动无需再次通知重置的关闭。
  seastar::future<> notify_mark_down(
      cc_seq_t cc_seq) final;

/*
* as ProtocolV2 to be called by SocketConnection
*/
public:
  // 由信使分片登记对端并启动主动握手，返回时尚未保证可收发。
  void start_connect(const entity_addr_t& peer_addr,
                     const entity_name_t& peer_name);

  // 接收监听分片移交的套接字，源地址暂作握手目标。
  void start_accept(SocketFRef&& socket,
                    const entity_addr_t& peer_addr);

  // 推迟注销以保护批量遍历，返回值等待所有关闭步骤结束。
  seastar::future<> close_clean_yielded();

#ifdef UNIT_TESTS_BUILT
  bool is_ready() const {
    return state == state_t::READY;
  }

  bool is_standby() const {
    return state == state_t::STANDBY;
  }

  bool is_closed_clean() const {
    return closed_clean;
  }

  bool is_closed() const {
    return state == state_t::CLOSING;
  }

#endif
private:
  // 协议阶段和收发状态分别维护，多个握手阶段都要求暂停收发。
  using io_state_t = IOHandler::io_state_t;

  // 关闭和替换共用此等待点，避免向正在迁移的处理器提交状态。
  seastar::future<> wait_switch_io_shard() {
    // 有迁移在途时共享其完成通知，没有迁移则无需让出执行权。
    if (pr_switch_io_shard.has_value()) {
      return pr_switch_io_shard->get_shared_future();
    } else {
      return seastar::now();
    }
  }

  // 等旧收发循环退出并交还帧组装器与最终进度。
  seastar::future<> wait_exit_io() {
    // 多条清理路径可同时等待同一次退出。
    if (pr_exit_io.has_value()) {
      return pr_exit_io->get_shared_future();
    } else {
      // 没有等待点时也不应遗留尚未提交的退出请求。
      assert(!need_exit_io);
      return seastar::now();
    }
  }

  // 部分分支用枚举范围识别已登记阶段，增删状态须同步检查范围判断。
  enum class state_t {
    // 尚未开始主动拨号或被动接入。
    NONE = 0,
    // 握手对象暂存在接入集合，尚未确认对端身份。
    ACCEPTING,
    // 被动端已要求等待或报告特性缺失，只等对端断开。
    SERVER_WAIT,
    // 新接入已进入建立流程，需分发接入事件并回复身份。
    ESTABLISHING,
    // 主动端正在拨号、认证或协商会话。
    CONNECTING,
    // 已向收发侧移交组装器和中止责任，开放命令可能仍在途中。
    READY,
    // 保留会话但不计时重拨，等入站连接或待发通知。
    STANDBY,
    // 主动端按退避秒数等待下一次拨号。
    WAIT,
    // 已登记对象正在换入另一接入对象交出的传输。
    REPLACING,
    // 已启动不可逆的注销和异步排空。
    CLOSING
  };

  static const char *get_state_name(state_t state) {
    const char *const statenames[] = {"NONE",
                                      "ACCEPTING",
                                      "SERVER_WAIT",
                                      "ESTABLISHING",
                                      "CONNECTING",
                                      "READY",
                                      "STANDBY",
                                      "WAIT",
                                      "REPLACING",
                                      "CLOSING"};
    return statenames[static_cast<int>(state)];
  }

  // 立即更新协议阶段并记录收发退出与唤醒需求。
  void trigger_state_phase1(state_t new_state);

  // 目标分片稳定后按序提交对应的收发状态。
  void trigger_state_phase2(state_t new_state, io_state_t new_io_state);

  // 无分片切换在途时可连续完成两个阶段的提交。
  void trigger_state(state_t new_state, io_state_t new_io_state) {
    // 迁移期间只能先做第一阶段，等待后才能提交第二阶段。
    ceph_assert_always(!pr_switch_io_shard.has_value());
    trigger_state_phase1(new_state);
    trigger_state_phase2(new_state, new_io_state);
  }

  // 跟踪最新阶段的结束时刻，供替换路径等待其不再使用握手资源。
  template <typename Func, typename T>
  void gated_execute(const char *what, T &who, Func &&func) {
    // 将阶段任务纳入关闭门，使异步回调可安全借用协议对象。
    gate.dispatch_in_background(what, who, [this, &who, &func] {
      // 前一阶段可能尚在返回途中，单独保留它的等待任务。
      if (!execution_done.available()) {
        // discard the unready future
        gate.dispatch_in_background(
          "gated_execute_abandon",
          who,
          // 移出旧完成信号，覆盖成员也不会丢失对旧任务的跟踪。
          [fut=std::move(execution_done)]() mutable {
            return std::move(fut);
          }
        );
      }
      // 在调用阶段函数前发布新信号，允许函数同步触发下一状态。
      seastar::promise<> pr;
      execution_done = pr.get_future();
      // 把同步异常也纳入异步链，无论成功失败都通知阶段已结束。
      return seastar::futurize_invoke(std::forward<Func>(func)
      ).finally([pr=std::move(pr)]() mutable {
        // 完成信号只表示函数已退出，错误仍由原调用链处理。
        pr.set_value();
      });
    });
  }

  // 只为仍匹配预期阶段的错误安排关闭、待机或重试。
  void fault(state_t expected_state,
             const char *where,
             std::exception_ptr eptr);

  // 部分重置保留发送队列，完全重置还清空发送状态并请求向本地上层报告对端重置。
  void reset_session(bool is_full);
  // 主被动双方共用横幅和问候交换，返回实体类型与对端所见本机地址。
  seastar::future<std::tuple<entity_type_t, entity_addr_t>>
  banner_exchange(bool is_connect);

  // 帧处理的返回值指示外层如何继续当前握手。
  enum class next_step_t {
    // 主动端可分发连接事件，被动端已将建立交给后续阶段。
    ready,
    // 主动端退避，被动端等对方关闭当前通道。
    wait,
    // 异常路径的占位值，正常状态机不应消费它。
    none,       // protocol should have been aborted or failed
  };

  // AUTH
  // 在认证对象所属分片运行函数，返回可跨分片传递的结果。
  template <typename Func>
  seastar::future<std::invoke_result_t<Func&, AuthConnectionMeta&>>
  call_auth(Func func);
  // 异地认证结束时把协商结果复制回本地并释放远端副本。
  seastar::future<> finish_remote_auth();

  // CONNECTING (client)
  // 驱动客户端多轮认证，成功包括握手记录校验。
  seastar::future<> handle_auth_reply();
  // 首轮尚无服务端返回的方法限制，使用空列表启动。
  inline seastar::future<> client_auth() {
    std::vector<uint32_t> empty;
    return client_auth(empty);
  }
  // 重试沿用认证客户端在拒绝回调中选定的状态。
  seastar::future<> client_auth(std::vector<uint32_t> &allowed_methods);

  // 解码对端的等待请求，由主动连接阶段负责安排退避。
  seastar::future<next_step_t> process_wait();
  // 交换新会话身份并协商消息特性与可靠性。
  seastar::future<next_step_t> client_connect();
  // 携带旧会话标识及接收进度续接，必要时转回新会话流程。
  seastar::future<next_step_t> client_reconnect();
  // 调度单次主动拨号，负责将成功结果移交收发侧。
  void execute_connecting();

  // ACCEPTING (server)
  // 回送认证错误和支持列表，等待客户端重新选择。
  seastar::future<> _auth_bad_method(int r);
  // 按首轮或续轮校验证明，返回时可能已经历多次质询。
  seastar::future<> _handle_auth_request(bufferlist& auth_payload, bool more);
  // 读取认证请求并由服务端选择连接模式。
  seastar::future<> server_auth();

  // 实体类型必须相同，未知编号允许由后续身份帧补齐。
  bool validate_peer_name(const entity_name_t& peer_name) const;
  // 告知对端本次竞争应等待，刷出回复才返回等待结果。
  seastar::future<next_step_t> send_wait();
  // 将新传输交给旧协议，续接时同时提交连接序号和消息确认边界。
  seastar::future<next_step_t> reuse_connection(ProtocolV2* existing_proto,
                                                bool do_reset=false,
                                                bool reconnect=false,
                                                uint64_t conn_seq=0,
                                                uint64_t msg_seq=0);

  // 对同地址连接按身份、可靠性和双方发起顺序裁决。
  seastar::future<next_step_t> handle_existing_connection(SocketConnectionRef existing_conn);
  // 核实客户端身份及必需特性，决定登记、复用或拒绝。
  seastar::future<next_step_t> server_connect();

  // 要求重试后读取下一次续接请求，重新核对会话。
  seastar::future<next_step_t> read_reconnect();
  // 以会话内已见连接序号为基准要求对端递增。
  seastar::future<next_step_t> send_retry(uint64_t connect_seq);
  // 以已见的对端全局序号为下界要求重新分配。
  seastar::future<next_step_t> send_retry_global(uint64_t global_seq);
  // 发送完整或部分重置要求，随后等客户端重新声明身份。
  seastar::future<next_step_t> send_reset(bool full);
  // 从已登记连接中寻找可接管本次续接的协议对象。
  seastar::future<next_step_t> server_reconnect();

  // 从传输接入驱动到身份裁决，失败时清理临时连接。
  void execute_accepting();

  // CONNECTING/ACCEPTING
  // 交换并验证双方在认证结束前记录的握手字节摘要。
  seastar::future<> finish_auth();

  // ESTABLISHING
  // 可选旧对象需先注销，再登记当前对象并发出接入事件。
  void execute_establishing(SocketConnectionRef existing_conn);

  // ESTABLISHING/REPLACING (server)
  // 重置对端消息进度并回送服务端身份及会话标识。
  seastar::future<> send_server_ident();

  // REPLACING (server)
  // 原对象接管新握手结果，按续接或新建分别恢复消息进度或交换身份。
  void trigger_replacing(bool reconnect,
                         bool do_reset,
                         FrameAssemblerV2::mover_t &&mover,
                         AuthConnectionMetaRef&& new_auth_meta,
                         uint64_t new_peer_global_seq,
                         // !reconnect
                         uint64_t new_client_cookie,
                         entity_name_t new_peer_name,
                         uint64_t new_conn_features,
                         uint64_t new_peer_supported_features,
                         // reconnect
                         uint64_t new_connect_seq,
                         uint64_t new_msg_seq);

  // READY
  // 清除退避历史并将帧组装器交给目标收发分片。
  void execute_ready();

  // STANDBY
  // 暂停收发，等待入站替换或主动端待发通知。
  void execute_standby();

  // WAIT
  // 对端要求等待时取最大秒数，普通连续故障采用指数退避。
  void execute_wait(bool max_backoff);

  // SERVER_WAIT
  // 只等当前入站通道断开，不启动主动端重试计时器。
  void execute_server_wait();

  // CLOSING
  // reentrant
  // 可重入地发起关闭，按需请求重置并在注销后同步登记替代对象。
  void do_close(bool is_dispatch_reset,
                std::optional<std::function<void()>> f_accept_new=std::nullopt);

private:
  // 所属逻辑连接持有本协议，后台收尾另持连接引用。
  SocketConnection &conn;

  // 在信使分片维护连接表、策略、全局序号和认证入口。
  SocketMessenger &messenger;

  // 接管就绪态消息调度，执行分片可随传输替换而改变。
  IOHandler &io_handler;

  // asynchronously populated from io_handler
  // 最近获知的接收序号与发送队列概况，不能替代真实队列。
  io_handler_state io_states;

  // 为发往处理器的命令编号，并按序接收反向通知。
  proto_crosscore_ordering_t crosscore;

  // 即使句柄已中止也可能仍需关闭，移交给另一对象才放弃所有权。
  bool has_socket = false;

  // the socket exists and it is not shutdown
  // 表示握手侧可使用并负责中止套接字，进入就绪态时主动清零。
  bool is_socket_valid = false;

  // 握手期间持有，就绪时移出，收发退出后取回。
  FrameAssemblerV2Ref frame_assembler;

  // 仅非服务端待机时要求处理器在出现待发数据时通知本端。
  bool need_notify_out = false;

  // 目标分片接管引用并返回后兑现，即使已标记断开而跳过上层回调也会兑现。
  std::optional<seastar::shared_promise<>> pr_switch_io_shard;

  // 离开就绪态时置位，提交一次退出请求后即清除。
  bool need_exit_io = false;

  // 持续到旧收发循环退出且快照已更新，比待提交标志存续更久。
  std::optional<seastar::shared_promise<>> pr_exit_io;

  // 本地保存认证方法、连接模式和建立会话流所需的材料。
  AuthConnectionMetaRef auth_meta;
  // auth_meta's counterpart on the auth reactor, when the auth handlers
  // live on another reactor, see call_auth()
  // 认证对象在其他分片时按需创建，由原分片销毁。
  seastar::foreign_ptr<std::unique_ptr<AuthConnectionMeta>> remote_auth_meta;

  // 跟踪握手、跨分片命令和资源回收，关闭须等门内任务退出。
  crimson::common::Gated gate;

  // 从信使关闭集合移除后兑现，重复关闭者可共享等待。
  seastar::shared_promise<> pr_closed_clean;

#ifdef UNIT_TESTS_BUILT
  bool closed_clean = false;

#endif
  // 信使分片维护的当前阶段，也是过滤迟到回调的依据。
  state_t state = state_t::NONE;

  // 对端横幅公布的协议特性，和消息编码特性交集分开保存。
  uint64_t peer_supported_features = 0;

  // 客户端生成的非零会话标识，完全重置时重新分配。
  uint64_t client_cookie = 0;
  // 服务端分配的续接凭据，零表示没有可用的服务端标识。
  uint64_t server_cookie = 0;
  // 本端向信使申请的拨号或身份回复序号。
  uint64_t global_seq = 0;
  // 对端最近声明的全局序号，用于拒绝较旧的竞争连接。
  uint64_t peer_global_seq = 0;
  // 同一可靠会话内的重连次序，新建和重置时从零开始。
  uint64_t connect_seq = 0;

  // 最近一次受跟踪阶段的退出信号，初始没有需等待的任务。
  seastar::future<> execution_done = seastar::now();

  // 每条逻辑连接独立保存可取消的重拨等待及退避历史。
  class Timer {
    // 上次安排的等待秒数，零表示下次使用初始间隔。
    double last_dur_ = 0.0;
    // 借用所属连接标识这次等待，寿命由外层协议保障。
    const SocketConnection& conn;
    // 到期后仍保留中止源，下一轮退避或显式取消时才清空。
    std::optional<seastar::abort_source> as;
   public:
    // 计时器随协议实例构造，尚未启动等待。
    Timer(SocketConnection& conn) : conn(conn) {}
    // 提供上一轮秒数作为指数退避的计算基数。
    double last_dur() const { return last_dur_; }
    // 替换旧等待，取消时以协议中止结束异步链。
    seastar::future<> backoff(double seconds);
    // 清空退避历史并唤醒可能仍在休眠的拨号任务。
    void cancel() {
      last_dur_ = 0.0;
      // 仅已创建中止源时需要发送取消请求。
      if (as) {
        as->request_abort();
        as = std::nullopt;
      }
    }
  };
  // 就绪、替换和关闭都会取消当前连接的退避。
  Timer protocol_timer;
};

// 将同一逻辑连接的收发处理器和协议状态机一起交给连接对象持有。
struct create_handlers_ret {
  // 通过通用连接处理接口承接上层发送等操作。
  std::unique_ptr<ConnectionHandler> io_handler;
  // 持有握手状态机，同时作为收发侧的事件监听器。
  std::unique_ptr<ProtocolV2> protocol;
};
// 创建互相引用的收发和握手对象，建立反向通知通道后才返回。
inline create_handlers_ret create_handlers(ChainedDispatchers &dispatchers, SocketConnection &conn) {
  // 先创建处理器，使协议构造时可以读取初始收发状态。
  std::unique_ptr<ConnectionHandler> io_handler = std::make_unique<IOHandler>(dispatchers, conn);
  IOHandler &io_handler_concrete = static_cast<IOHandler&>(*io_handler);
  // 协议借用具体处理器以提交状态和分片切换命令。
  auto protocol = std::make_unique<ProtocolV2>(conn, io_handler_concrete);
  // 收发侧通过此监听器把故障、待发和断开通知送回协议。
  io_handler_concrete.set_handshake_listener(*protocol);
  return {std::move(io_handler), std::move(protocol)};
}

} // namespace crimson::net

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::net::ProtocolV2> : fmt::ostream_formatter {};
#endif
