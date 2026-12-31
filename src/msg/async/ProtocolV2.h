// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef _MSG_ASYNC_PROTOCOL_V2_
#define _MSG_ASYNC_PROTOCOL_V2_

#include "Protocol.h"
#include "AsyncConnection.h"
#include "crypto_onwire.h"
#include "compression_meta.h"
#include "compression_onwire.h"
#include "frames_v2.h"

#include <deque>

// 每条异步连接各自推进握手、收发和会话恢复，套接字事件由 AsyncConnection 驱动。
class ProtocolV2 : public Protocol {
private:
  // 故障和限流回退按枚举区间判断，调整顺序会改变清理范围。
  enum State {
    // 尚未启动或正在迁移套接字，此时忽略故障。
    NONE,
    // 主动连接的首次读事件从这里开始。
    START_CONNECT,
    // 等待对端公布帧协议能力。
    BANNER_CONNECTING,
    // 核对目标实体类型并取得对端看到的本地地址。
    HELLO_CONNECTING,
    // 等待认证结果或下一轮挑战。
    AUTH_CONNECTING,
    // 等待对端签名，有会话密钥时才用本地发送记录验签。
    AUTH_CONNECTING_SIGN,
    // 等待服务端选择压缩算法。
    COMPRESSION_CONNECTING,
    // 已发送新会话身份，等待服务端身份。
    SESSION_CONNECTING,
    // 携带旧会话凭据等待重连裁决。
    SESSION_RECONNECTING,
    // 被动接入的首次读事件从这里开始。
    START_ACCEPT,
    // 接入侧与主动侧共用版本协商流程。
    BANNER_ACCEPTING,
    // 从对端声明的类型选择连接策略。
    HELLO_ACCEPTING,
    // 等待客户端提交认证方法和首段凭据。
    AUTH_ACCEPTING,
    // 仅在认证后端要求继续时接收补充凭据。
    AUTH_ACCEPTING_MORE,
    // 已决定认证结果，接下来完成签名交换。
    AUTH_ACCEPTING_SIGN,
    // 等待客户端声明压缩意愿。
    COMPRESSION_ACCEPTING,
    // 接收新身份或重连请求，也用于迁移后回复。
    SESSION_ACCEPTING,
    // 可以接收普通消息，读到消息前导后转入限流。
    READY,
    // 尝试取得一个消息名额。
    THROTTLE_MESSAGE,
    // 消息数检查已通过，等待正文的字节额度。
    THROTTLE_BYTES,
    // 前两项已通过，等待分发队列容量。
    THROTTLE_DISPATCH_QUEUE,
    // 可以读正文，出错仍由协议退还额度。
    THROTTLE_DONE,
    // 解码成功后退出协议的额度回退区间，由 handle_message 退还或移交额度。
    READ_MESSAGE_COMPLETE,
    // 保留会话，等待新工作或对端接入。
    STANDBY,
    // 建连竞争中对端要求让步，故障路径据此选择退避。
    WAIT,
    // 终止后不再重新启动读帧。
    CLOSED
  };

  static const char *get_state_name(int state) {
    const char *const statenames[] = {"NONE",
                                      "START_CONNECT",
                                      "BANNER_CONNECTING",
                                      "HELLO_CONNECTING",
                                      "AUTH_CONNECTING",
                                      "AUTH_CONNECTING_SIGN",
                                      "COMPRESSION_CONNECTING",
                                      "SESSION_CONNECTING",
                                      "SESSION_RECONNECTING",
                                      "START_ACCEPT",
                                      "BANNER_ACCEPTING",
                                      "HELLO_ACCEPTING",
                                      "AUTH_ACCEPTING",
                                      "AUTH_ACCEPTING_MORE",
                                      "AUTH_ACCEPTING_SIGN",
                                      "COMPRESSION_ACCEPTING",
                                      "SESSION_ACCEPTING",
                                      "READY",
                                      "THROTTLE_MESSAGE",
                                      "THROTTLE_BYTES",
                                      "THROTTLE_DISPATCH_QUEUE",
                                      "THROTTLE_DONE",
                                      "READ_MESSAGE_COMPLETE",
                                      "STANDBY",
                                      "WAIT",
                                      "CLOSED"};
    return statenames[state];
  }

  // TODO: move into auth_meta?
  // 安全模式下认证完成后分别维护收发流状态，其他模式两端处理器均为空。
  ceph::crypto::onwire::rxtx_t session_stream_handlers;
  // 收发组帧器共用这对按方向区分的压缩处理器。
  ceph::compression::onwire::rxtx_t session_compression_handlers;
  
private:
  // 用握手确定的实体类型和编号填充入站消息来源。
  entity_name_t peer_name;
  // 表示协议步骤，底层套接字另有连接状态。
  State state;
  // 来自版本交换，决定帧修订版和是否协商压缩。
  uint64_t peer_supported_features;  // CEPH_MSGR2_FEATURE_*

  // 客户端生成的会话标识，可靠连接首次发送身份时取非零值。
  uint64_t client_cookie;
  // 服务端分配的标识，主动侧以零表示尚无可恢复会话。
  uint64_t server_cookie;
  // 本次向对端通告的本地 Messenger 全局序号。
  uint64_t global_seq; // Snapshot of AsyncMessenger::global_seq
  // 同一会话的连接轮次，新建时为零。
  uint64_t connect_seq;
  // 对端通告的全局序号，用于识别过时的连接请求。
  uint64_t peer_global_seq;
  // 接入侧暂存重连请求中对端已收的消息序号。
  uint64_t message_seq;
  // 迁移完成后据此选择重连确认或新身份回复。
  bool reconnecting;
  // 旧对象正在接管新套接字，阻止另一条连接同时替换。
  bool replacing;
  // 写路径以此判断能否发普通消息，握手可在其为假时写控制帧。
  bool can_write;
  // 同时保留消息和编码状态，重发时可要求重新编码。
  struct out_queue_entry_t {
    // 为真时写线程可直接使用已准备好的载荷。
    bool is_prepared {false};
    // 出队时写线程取得消息引用，可靠连接还在 sent 中保留一份。
    MessageRef m;
  };

  /**
   * A queue for each priority value, highest priority first.
   */
  // 在写锁下按优先级取队首，重发项插到最高优先级队列前端。
  std::map<int, std::deque<out_queue_entry_t>, std::greater<int>> out_queue;

  // 可靠连接在尝试写出前就保留引用，直到累计确认或故障回退。
  std::deque<MessageRef> sent;
  // when `sent` last got an ack, or last became non-empty
  // 用单调时钟衡量待确认队列多久没有进展。
  ceph::coarse_mono_time last_ack_progress;
  // 分配发送序号的基数，未确认项回队时同步回退。
  std::atomic<uint64_t> out_seq{0};
  // 最近接受的对端消息序号，用于去重、捎带确认和恢复。
  std::atomic<uint64_t> in_seq{0};
  // 待确认消息数，捎带时取接收序号就清零，独立确认则在追加帧成功后扣减。
  std::atomic<uint64_t> ack_left{0};

  // 表示无参数且无返回值的协议成员函数指针。
  using ProtFuncPtr = void (ProtocolV2::*)();
  // 保存双方完成问候后各自的认证入口，取出即清空。
  Ct<ProtocolV2> *bannerExchangeCallback;

  // 按发送方向的修订版和处理器组织线上字节。
  ceph::msgr::v2::FrameAssembler tx_frame_asm;
  // 从前导解析各段布局，收齐后再验证整帧。
  ceph::msgr::v2::FrameAssembler rx_frame_asm;

  // 保留前导供后续拆段共同使用。
  ceph::bufferlist rx_preamble;
  // 保存可选尾部，长度为零时直接完成拆帧。
  ceph::bufferlist rx_epilogue;
  // 按线上段序存放，空段也占一个下标。
  ceph::msgr::v2::segment_bls_t rx_segments_data;
  // 前导给出的帧种类，决定是否先限流及最终分派目标。
  ceph::msgr::v2::Tag next_tag;
  // 连接失败后的等待时长，注册定时器时换算为微秒。
  utime_t backoff;  // backoff time
  // 消息前导通过检查时的时间。
  utime_t recv_stamp;
  // 三项额度检查完成时的时间。
  utime_t throttle_stamp;

  // 双方分别记录签名交换前的握手字节。
  struct {
    // 对收到的字节计算发给对端的签名。
    ceph::bufferlist rxbuf;
    // 用发出的字节核验对端返回的签名。
    ceph::bufferlist txbuf;
    // 发送自身签名前关闭记录，避免把签名帧也算进去。
    bool enabled {true};
  } pre_auth;

  // 多次保活请求可合并成一次待写标志。
  bool keepalive;
  // 优雅关闭期间仍消费确认，故障时放弃重连。
  bool shutting_down = false;
  // 标记已安排的写工作，避免每次入队都重复唤醒。
  bool write_in_progress = false;

  // 保存本连接协商的压缩模式与算法。
  CompConnectionMeta comp_meta;
  std::ostream& _conn_prefix(std::ostream *_dout);
  // 允许异步操作返回空指针以结束本轮推进。
  void run_continuation(Ct<ProtocolV2> *pcontinuation);
  // 连续执行立即可运行的步骤，直到暂停或结束。
  void run_continuation(Ct<ProtocolV2> &continuation);

  // 续体持有缓冲节点，连接只保存续读所需的地址、长度和回调。
  Ct<ProtocolV2> *read(CONTINUATION_RXBPTR_TYPE<ProtocolV2> &next,
                       rx_buffer_t&& buffer);
  // 先按协商的帧格式编码，再沿用字节写入路径。
  template <class F>
  Ct<ProtocolV2> *write(std::string_view desc,
                        CONTINUATION_TYPE<ProtocolV2> &next,
			F &frame);
  // 本地缓冲排空后接续指定步骤，部分写入由连接保存回调，重置可取消它。
  Ct<ProtocolV2> *write(std::string_view desc,
                        CONTINUATION_TYPE<ProtocolV2> &next,
                        ceph::bufferlist &buffer);

  // 只把完整帧追加到待写缓冲，失败由调用者处理。
  template <class F>
  bool append_frame(F& frame);

  // 在写锁下将未确认消息按原顺序移回队首。
  void requeue_sent();
  // 删除对端已收的重发前缀，返回恢复发送的序号基数。
  uint64_t discard_requeued_up_to(uint64_t out_seq, uint64_t seq);
  // 持写锁取消旧读写步骤并归还尚未移交的额度。
  void reset_recv_state();
  // 清除旧连接的认证材料和双向流状态。
  void reset_security();
  // 依据当前限流阶段只退还已经取得的额度。
  void reset_throttle();
  // 按策略选择关闭、待命或重连，并结束当前续体链。
  Ct<ProtocolV2> *_fault();
  // 持写锁放弃尚未发出和等待确认的消息。
  void discard_out_queue();
  // 丢弃旧会话积压并向分发层报告远端重置。
  void reset_session();
  // 使用指定特性快照准备消息载荷。
  void prepare_send_message(uint64_t features, const MessageRef& m);
  // 持写锁取最高优先级首项，空队列返回空消息引用。
  out_queue_entry_t _get_next_outgoing();
  // 为消息编号并尝试写出，正值表示还有字节待写。
  ssize_t write_message(const MessageRef& m, bool more);
  // 独立确认和捎带确认共用按序号回收引用的入口。
  void handle_message_ack(uint64_t seq);
  // 清除协商结果及两个方向的压缩状态。
  void reset_compression();

  // 版本声明写完后开始读固定前缀。
  CONTINUATION_DECL(ProtocolV2, _wait_for_peer_banner);
  // 保存前缀缓冲及本次读取结果。
  READ_BPTR_HANDLER_CONTINUATION_DECL(ProtocolV2, _handle_peer_banner);
  // 保存变长能力声明，供解码后选择帧格式。
  READ_BPTR_HANDLER_CONTINUATION_DECL(ProtocolV2, _handle_peer_banner_payload);

  // 交换版本声明并记住问候结束后的步骤。
  Ct<ProtocolV2> *_banner_exchange(Ct<ProtocolV2> &callback);
  // 先读已知长度的前缀和长度字段。
  Ct<ProtocolV2> *_wait_for_peer_banner();
  // 核实协议标识并取得剩余字节数。
  Ct<ProtocolV2> *_handle_peer_banner(rx_buffer_t &&buffer, int r);
  // 双向核对必需特性后发送问候。
  Ct<ProtocolV2> *_handle_peer_banner_payload(rx_buffer_t &&buffer, int r);
  // 确认实体类型，再返回发起方或接入方的认证入口。
  Ct<ProtocolV2> *handle_hello(ceph::bufferlist &payload);

  // 控制帧写完或消息处理结束后从下一帧开始。
  CONTINUATION_DECL(ProtocolV2, read_frame);
  // 服务端认证结果写完才能切换流处理器。
  CONTINUATION_DECL(ProtocolV2, finish_auth);
  // 读完前导后确定标签与限流需求。
  READ_BPTR_HANDLER_CONTINUATION_DECL(ProtocolV2, handle_read_frame_preamble_main);
  // 让异步读取持有按要求对齐的段缓冲。
  READ_BPTR_HANDLER_CONTINUATION_DECL(ProtocolV2, handle_read_frame_segment);
  // 尾部到齐后恢复整帧校验。
  READ_BPTR_HANDLER_CONTINUATION_DECL(ProtocolV2, handle_read_frame_epilogue_main);
  // 消息名额不足时可从这一项重试。
  CONTINUATION_DECL(ProtocolV2, throttle_message);
  // 重试字节额度时保留已取得的消息名额。
  CONTINUATION_DECL(ProtocolV2, throttle_bytes);
  // 等待分发容量时不重复申请前两项。
  CONTINUATION_DECL(ProtocolV2, throttle_dispatch_queue);
  // 服务端写完协商结果后启用压缩。
  CONTINUATION_DECL(ProtocolV2, finish_compression);

  // 清理上一帧的缓冲并发起前导读取。
  Ct<ProtocolV2> *read_frame();
  // 服务端按接入方向建立流状态并签署握手记录。
  Ct<ProtocolV2> *finish_auth();
  // 主动侧验签后决定是否先请求压缩。
  Ct<ProtocolV2> *finish_client_auth();
  // 接入侧验签后选择下一种允许的请求。
  Ct<ProtocolV2> *finish_server_auth();
  // 从前导取得段布局，只有普通消息进入限流。
  Ct<ProtocolV2> *handle_read_frame_preamble_main(rx_buffer_t &&buffer, int r);
  // 按当前段的线上长度和对齐要求准备读取。
  Ct<ProtocolV2> *read_frame_segment();
  // 把读满的非空段交给当前帧。
  Ct<ProtocolV2> *handle_read_frame_segment(rx_buffer_t &&rx_buffer, int r);
  // 根据已收段数选择下一段或尾部。
  Ct<ProtocolV2> *_handle_read_frame_segment();
  // 将读到的尾部并入拆帧输入。
  Ct<ProtocolV2> *handle_read_frame_epilogue_main(rx_buffer_t &&buffer, int r);
  // 验证各段并区分发送方中止与帧错误。
  Ct<ProtocolV2> *_handle_read_frame_epilogue_main();
  // 将普通消息和已知控制帧分流。
  Ct<ProtocolV2> *handle_read_frame_dispatch();
  // 依据标签调用对应控制协议步骤。
  Ct<ProtocolV2> *handle_frame_payload();
  // 服务端安装压缩处理器后等待会话请求。
  Ct<ProtocolV2> *finish_compression();

  // 开放消息发送并切换至正常读帧循环。
  Ct<ProtocolV2> *ready();

  // 解码、检查序号并将消息交给分发层。
  Ct<ProtocolV2> *handle_message();
  // 先按连接策略限制在途消息数。
  Ct<ProtocolV2> *throttle_message();
  // 对除消息头外的逻辑字节申请额度。
  Ct<ProtocolV2> *throttle_bytes();
  // 分发队列也有容量后才开始读取各段。
  Ct<ProtocolV2> *throttle_dispatch_queue();

  // 回显请求时间戳并更新本地保活记录。
  Ct<ProtocolV2> *handle_keepalive2(ceph::bufferlist &payload);
  // 用回显的时间更新保活确认，不回收消息。
  Ct<ProtocolV2> *handle_keepalive2_ack(ceph::bufferlist &payload);

  // 解出独立确认帧中的累计接收序号。
  Ct<ProtocolV2> *handle_message_ack(ceph::bufferlist &payload);

public:
  // 接入侧暂存双方消息特性的交集，复用旧对象交换新身份时会在注册前写入旧连接。
  uint64_t connection_features;

  // 绑定所属连接，等待其指定主动或被动角色。
  ProtocolV2(AsyncConnection *connection);
  // 显式停止由连接驱动，析构函数没有额外关闭步骤。
  virtual ~ProtocolV2();

  // 准备主动握手并开启新一轮握手记录。
  virtual void connect() override;
  // 将首次读事件导向被动握手。
  virtual void accept() override;
  // 返回协议是否已经开放普通消息写入。
  virtual bool is_connected() override;
  // 请求排空待发字节、消息及待确认队列，超时由连接触发故障收尾。
  virtual void shutdown() override;
  // 放弃队列并终止底层连接，重复调用可直接返回。
  virtual void stop() override;
  // 将连接层错误交给协议恢复策略。
  virtual void fault() override;
  // 入队时接管消息引用，已关闭时跳过入队，返回时无法据此判断对端是否收到。
  virtual void send_message(MessageRef&& m) override;
  // 登记保活请求并唤醒写事件。
  virtual void send_keepalive() override;

  // 从握手入口、正常收帧或上次受限步骤恢复。
  virtual void read_event() override;
  // 调用者持写锁检查是否还有消息等待确认。
  virtual bool sent_queue_empty() const override;
  // 由事件线程排出积压字节并尝试发送新帧。
  virtual void write_event() override;
  // 持写锁检查消息队列和连接字节缓冲，不含待确认队列。
  virtual bool is_queued() override;
  // 仅在待确认队列非空且无进展时长超过限制时报告停滞。
  virtual bool is_stalled(ceph::coarse_mono_time now,
                          ceph::timespan limit) override;

  virtual void dump(Formatter *f) override;

private:
  // Client Protocol
  // 主动连接首次读事件使用的续体。
  CONTINUATION_DECL(ProtocolV2, start_client_banner_exchange);
  // 收到合法问候后转向客户端认证。
  CONTINUATION_DECL(ProtocolV2, post_client_banner_exchange);

  // 取得全局序号并启动主动侧版本交换。
  Ct<ProtocolV2> *start_client_banner_exchange();
  // 主动侧先发认证请求。
  Ct<ProtocolV2> *post_client_banner_exchange();
  // 首轮没有对端反馈的允许列表，沿用带参数入口。
  inline Ct<ProtocolV2> *send_auth_request() {
    std::vector<uint32_t> empty;
    return send_auth_request(empty);
  }
  // 由认证客户端生成方法、模式偏好和凭据。
  Ct<ProtocolV2> *send_auth_request(std::vector<uint32_t> &allowed_methods);
  // 让认证客户端依据拒绝原因决定能否再试。
  Ct<ProtocolV2> *handle_auth_bad_method(ceph::bufferlist &payload);
  // 回应服务端追加的认证挑战。
  Ct<ProtocolV2> *handle_auth_reply_more(ceph::bufferlist &payload);
  // 验证最终答复并准备本端签名。
  Ct<ProtocolV2> *handle_auth_done(ceph::bufferlist &payload);
  // 两个角色共用签名检查，成功后按角色继续。
  Ct<ProtocolV2> *handle_auth_signature(ceph::bufferlist &payload);
  // 根据是否已有服务端标识选择新建或恢复。
  Ct<ProtocolV2> *start_session_connect();
  // 通告本地身份、目标和消息特性。
  Ct<ProtocolV2> *send_client_ident();
  // 同时提交会话标识、连接轮次及接收进度。
  Ct<ProtocolV2> *send_reconnect();
  // 对端缺少建连所需的共同能力时结束本次尝试。
  Ct<ProtocolV2> *handle_ident_missing_features(ceph::bufferlist &payload);
  // 按重置范围清理旧状态并重新发送身份。
  Ct<ProtocolV2> *handle_session_reset(ceph::bufferlist &payload);
  // 超过对端记录的会话轮次后重试。
  Ct<ProtocolV2> *handle_session_retry(ceph::bufferlist &payload);
  // 更新 Messenger 全局序号后重试。
  Ct<ProtocolV2> *handle_session_retry_global(ceph::bufferlist &payload);
  // 将连接竞争交给退避路径处理。
  Ct<ProtocolV2> *handle_wait(ceph::bufferlist &payload);
  // 按对端确认位置裁剪重发队列并恢复收发。
  Ct<ProtocolV2> *handle_reconnect_ok(ceph::bufferlist &payload);
  // 核实目标地址后采用服务端身份和策略。
  Ct<ProtocolV2> *handle_server_ident(ceph::bufferlist &payload);
  // 按实体类型和安全模式提出压缩偏好。
  Ct<ProtocolV2> *send_compression_request();
  // 接收压缩选择后再进入会话协商。
  Ct<ProtocolV2> *handle_compression_done(ceph::bufferlist &payload);


  // Server Protocol
  // 被动连接首次读事件使用的续体。
  CONTINUATION_DECL(ProtocolV2, start_server_banner_exchange);
  // 问候完成后等待客户端发起认证。
  CONTINUATION_DECL(ProtocolV2, post_server_banner_exchange);
  // 会话回复写完后才开放普通消息收发。
  CONTINUATION_DECL(ProtocolV2, server_ready);

  // 启动接入侧版本交换。
  Ct<ProtocolV2> *start_server_banner_exchange();
  // 进入可接收首轮认证请求的状态。
  Ct<ProtocolV2> *post_server_banner_exchange();
  // 根据请求方法与模式偏好选择连接模式。
  Ct<ProtocolV2> *handle_auth_request(ceph::bufferlist &payload);
  // 接收后续认证材料，沿用先前选择的方法。
  Ct<ProtocolV2> *handle_auth_request_more(ceph::bufferlist &payload);
  // 根据认证后端返回值区分完成、继续和拒绝。
  Ct<ProtocolV2> *_handle_auth_request(ceph::bufferlist& auth_payload, bool more);
  // 将拒绝原因和可选方案送回客户端。
  Ct<ProtocolV2> *_auth_bad_method(int r);
  // 核实客户端身份与必需特性，查找可复用的连接。
  Ct<ProtocolV2> *handle_client_ident(ceph::bufferlist &payload);
  // 此处仅有声明，当前缺失特性回复直接续接读帧。
  Ct<ProtocolV2> *handle_ident_missing_features_write(int r);
  // 查找旧会话并裁决重置、重试、等待或接管。
  Ct<ProtocolV2> *handle_reconnect(ceph::bufferlist &payload);
  // 在新身份与已有连接之间裁决归属。
  Ct<ProtocolV2> *handle_existing_connection(const AsyncConnectionRef& existing);
  // 保留既有连接对象，将新套接字跨事件线程移交给它。
  Ct<ProtocolV2> *reuse_connection(const AsyncConnectionRef& existing,
                                   ProtocolV2 *exproto);
  // 注册接入连接并返回新会话身份。
  Ct<ProtocolV2> *send_server_ident();
  // 以双方各自的接收进度恢复可靠发送。
  Ct<ProtocolV2> *send_reconnect_ok();
  // 接入侧新建与重连的共同完成入口。
  Ct<ProtocolV2> *server_ready();
  // 依据双方支持的算法回复压缩选择。
  Ct<ProtocolV2> *handle_compression_request(ceph::bufferlist &payload);

  // 汇总第一个段之后的逻辑字节数作为限流依据。
  size_t get_current_msg_size() const;
};

#endif /* _MSG_ASYNC_PROTOCOL_V2_ */
