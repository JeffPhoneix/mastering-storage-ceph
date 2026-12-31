// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef _MSG_ASYNC_PROTOCOL_V1_
#define _MSG_ASYNC_PROTOCOL_V1_

#include "Protocol.h"
#include "AsyncConnection.h"

#include <deque>

struct AuthSessionHandler;
class ProtocolV1;
// 指向协议对象内的下一步回调节点，空指针表示本轮停止推进。
using CtPtr = Ct<ProtocolV1>*;

// 第一版协议在同一异步连接上管理双向握手、消息边界和可靠重发。
class ProtocolV1 : public Protocol {
/*
 *  ProtocolV1 State Machine
 *

    send_server_banner                             send_client_banner
            |                                              |
            v                                              v
    wait_client_banner                              wait_server_banner
            |                                              |
            |                                              v
            v                                 handle_server_banner_and_identify
    wait_connect_message <---------\                       |
      |     |                      |                       v
      |  wait_connect_message_auth |           send_connect_message <----------\
      |     |                      |                       |                   |
      v     v                      |                       |                   |
handle_connect_message_2           |                       v                   |
        |           |              |            wait_connect_reply             |
        v           v              |              |        |                   |
     replace -> send_connect_message_reply        |        V                   |
        |                                         |   wait_connect_reply_auth  |
        |                                         |        |                   |
        v                                         v        v                   |
      open ---\                                 handle_connect_reply_2 --------/
        |     |                                            |
        |     v                                            v
        |   wait_seq                                  wait_ack_seq
        |     |                                            |
        v     v                                            v
    server_ready                                      client_ready
            |                                              |
            \------------------> wait_message <------------/
                                 |  ^   |  ^
        /------------------------/  |   |  |
        |                           |   |  \----------------- ------------\
        v                /----------/   v                                 |
handle_keepalive2        |        handle_message_header      read_message_footer
handle_keepalive2_ack    |              |                                 ^
handle_tag_ack           |              v                                 |
        |                |        throttle_message             read_message_data
        \----------------/              |                                 ^
                                        v                                 |
                             read_message_front --> read_message_middle --/
*/

protected:

  // 故障清理按枚举区间判断握手阶段和已取得的额度，顺序参与协议逻辑。
  enum State {
    // 尚未启动或正移交事件中心，旧事件不能触发重连。
    NONE = 0,
    // 主动端等待读事件启动首包。
    START_CONNECT,
    // 正在发送客户端协议标识。
    CONNECTING,
    // 等待服务端标识和双方地址。
    CONNECTING_WAIT_BANNER_AND_IDENTIFY,
    // 发送连接请求并处理认证、重试和成功回复。
    CONNECTING_SEND_CONNECT_MSG,
    // 被动端等待启动服务端标识交换。
    START_ACCEPT,
    // 接收客户端身份或等待连接请求。
    ACCEPTING,
    // 已收到请求头，认证和连接登记返回后需复查此状态。
    ACCEPTING_WAIT_CONNECT_MSG_AUTH,
    // 接入回复已写完，可能仍需对端回传序号。
    ACCEPTING_HANDLED_CONNECT_MSG,
    // 位于帧边界，可以读取下一个控制或消息标签。
    OPENED,
    // 等待策略消息条数名额。
    THROTTLE_MESSAGE,
    // 条数检查已通过，等待策略字节额度。
    THROTTLE_BYTES,
    // 策略检查已通过，等待分派队列预留空间。
    THROTTLE_DISPATCH_QUEUE,
    // 已通过全部限流，覆盖前段、中段和数据段的读取。
    READ_MESSAGE_FRONT,
    // 帧尾读取和解码期间仍可能需要退回本帧额度。
    READ_FOOTER_AND_DISPATCH,
    // 终止状态，拒绝新消息和重复故障恢复。
    CLOSED,
    // 双向竞争落败，按最大退避间隔等待。
    WAIT,
    // 暂无主动连接动作，保留对象供后续重连或接入。
    STANDBY
  };

  static const char *get_state_name(int state) {
    const char *const statenames[] = {"NONE",
                                      "START_CONNECT",
                                      "CONNECTING",
                                      "CONNECTING_WAIT_BANNER_AND_IDENTIFY",
                                      "CONNECTING_SEND_CONNECT_MSG",
                                      "START_ACCEPT",
                                      "ACCEPTING",
                                      "ACCEPTING_WAIT_CONNECT_MSG_AUTH",
                                      "ACCEPTING_HANDLED_CONNECT_MSG",
                                      "OPENED",
                                      "THROTTLE_MESSAGE",
                                      "THROTTLE_BYTES",
                                      "THROTTLE_DISPATCH_QUEUE",
                                      "READ_MESSAGE_FRONT",
                                      "READ_FOOTER_AND_DISPATCH",
                                      "CLOSED",
                                      "WAIT",
                                      "STANDBY"};
    return statenames[state];
  }

  // 供小型固定字段和认证回复复用的 4096 字节接收区。
  std::array<char, 4096> temp_buffer;

  // 区分暂缓发送、正在换线程、允许发送和永久关闭。
  enum class WriteStatus { NOWRITE, REPLACING, CANWRITE, CLOSED };
  // 发送入口和连接查询可直接读取写许可，修改消息队列仍需写锁。
  std::atomic<WriteStatus> can_write = WriteStatus::NOWRITE;
  // 按发送顺序保留可靠消息引用，供累计确认回收或故障回排。
  std::deque<MessageRef> sent;  // the first ceph::buffer::list need to inject seq
  //struct for outbound msgs
  // 同一排队项把消息和可选预编码结果一起移交写线程。
  struct out_q_entry_t {
    // 只存三段正文，头部序号和帧尾在出队后确定。
    ceph::buffer::list bl;
    // 消息引用随出队转移，可靠模式还会在待确认队列留存。
    MessageRef m;
    // 写线程还需检查正文是否为空，特性变化可能已清掉预编码字节。
    bool is_prepared {false};
  };
  // priority queue for outbound msgs

  /**
   * A queue for each priority value, highest priority first.
   */
  // 写锁保护各优先级队列，同级先进先出，重发项插入最高级队首。
  std::map<int, std::deque<out_q_entry_t>, std::greater<int>> out_q;

  // 多次保活请求合并为一个待写标志。
  bool keepalive = false;
  // 标记已经安排写任务，供并发入队者合并唤醒。
  bool write_in_progress = false;

  // 当前会话的连接序号，初始为零，与单条消息编号分开维护。
  __u32 connect_seq = 0;
  // 对端最近一次接入的全局序号，用于拒绝较旧尝试。
  __u32 peer_global_seq = 0;
  // 最近接收的消息序号，供普通累计确认和重连时回报。
  std::atomic<uint64_t> in_seq{0};
  // 本地发送序号基值，出队时递增，故障回排时回退。
  std::atomic<uint64_t> out_seq{0};
  // 待合并确认的消息条数，线上确认值取自接收序号。
  std::atomic<uint64_t> ack_left{0};

  // 可选的会话签名处理器，重置需避开事件线程锁外签名。
  std::shared_ptr<AuthSessionHandler> session_security;

  // Open state
  // 被动端保留的本轮连接请求头，跨认证读取和查表使用。
  ceph_msg_connect connect_msg;
  // 主动端保留的固定回复，决定追加认证和序号交换。
  ceph_msg_connect_reply connect_reply;
  // 被动端按请求声明长度接收的授权数据。
  ceph::buffer::list authorizer_buf;  // auth(orizer) payload read off the wire
  // 主动端保存挑战应答，下一轮请求优先使用。
  ceph::buffer::list authorizer_more;  // connect-side auth retry (we added challenge)

  // 当前重试延迟，零表示尚未开始退避。
  utime_t backoff;  // backoff time
  // 收到消息标签的本地时间。
  utime_t recv_stamp;
  // 通过最后一级限流的本地时间。
  utime_t throttle_stamp;
  // 当前数据段尚未读入的字节数。
  unsigned msg_left = 0;
  // 三段正文合计字节数，用于策略和分派队列记账。
  uint64_t cur_msg_size = 0;
  // 已从临时缓冲复制的帧头，提供各段长度及数据偏移。
  ceph_msg_header current_header;
  // 持有数据段对齐存储，直到异步读取和交接结束。
  ceph::buffer::list data_buf;
  // 指向下一次连续读取的起点，整片读满后才前移。
  ceph::buffer::list::iterator data_blp;
  // 分别收集可供解码器消费的前段、中段和数据段。
  ceph::buffer::list front, middle, data;

  // 标识保留旧连接身份的替换握手，避免把再次请求误判成会话丢失。
  bool replacing = false;  // when replacing process happened, we will reply connect
                   // side with RETRY tag and accept side will clear replaced
                   // connection. So when connect side reissue connect_msg,
                   // there won't exists conflicting connection so we use
                   // "replacing" to skip RESETSESSION to avoid detect wrong
                   // presentation
  // 对端以零序号重开已有会话时，跳过本轮接收序号交换。
  bool is_reset_from_peer = false;
  // 记录本会话曾完成接入或主动握手，供早期故障判定使用。
  bool once_ready = false;
  // 请求排空后关闭，收到最后一批确认时需再次唤醒写端。
  bool shutting_down = false;

  // 连接锁下推进的协议阶段，独立于套接字连接状态。
  State state = NONE;

  // 在当前线程连续运行非空节点，直到等待事件或流程结束。
  void run_continuation(CtPtr pcontinuation);
  // 读满指定字节才推进，空目标选择协议临时缓冲。
  CtPtr read(CONTINUATION_RX_TYPE<ProtocolV1> &next, int len,
             char *buffer = nullptr);
  // 将握手输出交给连接，挂起时由写完成回调恢复。
  CtPtr write(CONTINUATION_TX_TYPE<ProtocolV1> &next,ceph::buffer::list &bl);
  // 发起故障恢复并返回空节点，阻止当前调用链继续解析旧流。
  inline CtPtr _fault() {  // helper fault method that stops continuation
    fault();
    return nullptr;
  }

  // 以下成员保存收帧、限流和控制标签的续接位置，供异步完成后恢复。
  CONTINUATION_DECL(ProtocolV1, wait_message);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_message);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_keepalive2);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_keepalive2_ack);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_tag_ack);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_message_header);
  CONTINUATION_DECL(ProtocolV1, throttle_message);
  CONTINUATION_DECL(ProtocolV1, throttle_bytes);
  CONTINUATION_DECL(ProtocolV1, throttle_dispatch_queue);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_message_front);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_message_middle);
  CONTINUATION_DECL(ProtocolV1, read_message_data);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_message_data);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_message_footer);

  // 双方握手结束后共同启用写端并开始收帧。
  CtPtr ready();
  // 在就绪状态读取一个标签，连接被替换时停止。
  CtPtr wait_message();
  // 按标签安排对应长度的读取或关闭连接。
  CtPtr handle_message(char *buffer, int r);

  // 回显对端探测时间并记录本地活跃时间。
  CtPtr handle_keepalive2(char *buffer, int r);
  // 默认生成主动探测，应答时必须提供原时间戳。
  void append_keepalive_or_ack(bool ack = false, utime_t *t = nullptr);
  // 保存回显时间供连接查询保活进度。
  CtPtr handle_keepalive2_ack(char *buffer, int r);
  // 在写锁内按累计确认序号有限量地移除已发消息。
  CtPtr handle_tag_ack(char *buffer, int r);

  // 校验固定头并从条数限流开始接收新帧。
  CtPtr handle_message_header(char *buffer, int r);
  // 尝试取得一个策略消息名额。
  CtPtr throttle_message();
  // 按正文总长申请策略字节额度。
  CtPtr throttle_bytes();
  // 预留分派字节后才允许读取正文。
  CtPtr throttle_dispatch_queue();
  // 为非空前段安排定长读取。
  CtPtr read_message_front();
  // 前段读齐后进入中段。
  CtPtr handle_message_front(char *buffer, int r);
  // 按中段长度决定读取还是跳过。
  CtPtr read_message_middle();
  // 中段成功后准备数据存储。
  CtPtr handle_message_middle(char *buffer, int r);
  // 根据页内偏移安排接收区和剩余长度。
  CtPtr read_message_data_prepare();
  // 读取当前连续片段或转到帧尾。
  CtPtr read_message_data();
  // 将已读范围加入数据链并推进游标。
  CtPtr handle_message_data(char *buffer, int r);
  // 按协商的签名特性选择尾部大小。
  CtPtr read_message_footer();
  // 验证完整性并解码，更新接收进度后交给分派层。
  CtPtr handle_message_footer(char *buffer, int r);

  // 清除旧会话积压并排入远端重置通知。
  void session_reset();
  // 选择与认证特性相容的发送序号起点。
  void randomize_out_seq();

  // 调用方持写锁取最高优先级队首，空消息表示无积压。
  out_q_entry_t _get_next_outgoing();

  // 按特性预编码正文，保留最终头部计算到发送时。
  void prepare_send_message(uint64_t features, const MessageRef& m, ceph::buffer::list &bl);
  // 在事件线程组帧，返回残留字节数或负错误码。
  ssize_t write_message(const MessageRef& m, ceph::buffer::list &bl, bool more);

  // 持写锁将未确认消息按原顺序放回优先队首。
  void requeue_sent();
  // 裁掉重连对端已收到的前缀并返回新的发送序号基值。
  uint64_t discard_requeued_up_to(uint64_t out_seq, uint64_t seq);
  // 调用方持写锁放弃待发及未确认消息。
  void discard_out_queue();

  // 取消旧读写进度并按阶段退回接收额度。
  void reset_recv_state();
  // 在所属事件线程清除认证与签名状态。
  void reset_security();

  std::ostream& _conn_prefix(std::ostream *_dout);

public:
  // 绑定承载此协议的异步连接。
  ProtocolV1(AsyncConnection *connection);
  // 销毁前待发和待确认队列都应已清空。
  virtual ~ProtocolV1();

  // 初始化主动握手，由后续读事件发送标识。
  virtual void connect() override;
  // 选择被动握手入口。
  virtual void accept() override;
  // 查询普通消息写入是否已经开放。
  virtual bool is_connected() override;
  // 请求排空待发及待确认队列后关闭。
  virtual void shutdown() override;
  // 强制丢弃队列并注销连接。
  virtual void stop() override;
  // 依据策略和握手阶段关闭、待命或安排重试。
  virtual void fault() override;
  // 接管待发送消息，入队不代表收到确认。
  virtual void send_message(MessageRef&& m) override;
  // 标记保活需求并唤醒写线程。
  virtual void send_keepalive() override;

  // 启动握手或从限流等待处恢复读取。
  virtual void read_event() override;
  // 在写锁下检查是否还保留待确认消息。
  virtual bool sent_queue_empty() const override;
  // 推进残留输出、消息队列和累计确认。
  virtual void write_event() override;
  // 检查待发消息及残留字节，不包含待确认引用。
  virtual bool is_queued() override;

  virtual void dump(Formatter *f) override;

  // Client Protocol
private:
  // 主动端从信使取得的全局尝试序号，可按对端要求更新。
  int global_seq = 0;

  // 主动握手的成员节点在异步读写期间保留下一步调用位置。
  CONTINUATION_DECL(ProtocolV1, send_client_banner);
  WRITE_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_client_banner_write);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_server_banner_and_identify);
  WRITE_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_my_addr_write);
  CONTINUATION_DECL(ProtocolV1, send_connect_message);
  WRITE_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_connect_message_write);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_connect_reply_1);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_connect_reply_auth);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_ack_seq);
  WRITE_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_in_seq_write);

  // 发出主动端协议标识。
  CtPtr send_client_banner();
  // 标识写完后等待对端身份信息。
  CtPtr handle_client_banner_write(int r);
  // 按固定长度读取标识和地址对。
  CtPtr wait_server_banner();
  // 核实目标并在必要时学习本端地址。
  CtPtr handle_server_banner_and_identify(char *buffer, int r);
  // 本端地址写完后开始请求协商。
  CtPtr handle_my_addr_write(int r);
  // 组装连接序号、特性和本轮授权数据。
  CtPtr send_connect_message();
  // 请求写出后等待固定回复。
  CtPtr handle_connect_message_write(int r);
  // 为下一轮清空旧回复结构并读取固定头。
  CtPtr wait_connect_reply();
  // 按回复声明判断是否需要补读认证数据。
  CtPtr handle_connect_reply_1(char *buffer, int r);
  // 在临时缓冲容量限制内读取认证回复。
  CtPtr wait_connect_reply_auth();
  // 处理追加挑战或验证最终认证结果。
  CtPtr handle_connect_reply_auth(char *buffer, int r);
  // 按回复标签重试、同步序号或进入就绪阶段。
  CtPtr handle_connect_reply_2();
  // 等待对端报告已接收的发送序号。
  CtPtr wait_ack_seq();
  // 裁剪本地重发前缀并回送接收上界。
  CtPtr handle_ack_seq(char *buffer, int r);
  // 接收上界写完后才继续主动端收尾。
  CtPtr handle_in_seq_write(int r);
  // 安装协商结果并发出主动连接通知。
  CtPtr client_ready();

  // Server Protocol
protected:
  // 成功回复携带序号时，接入端还须等对端回传接收上界。
  bool wait_for_seq = false;

  // 被动握手分别保存重试回复与成功回复的写完成节点。
  CONTINUATION_DECL(ProtocolV1, send_server_banner);
  WRITE_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_server_banner_write);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_client_banner);
  CONTINUATION_DECL(ProtocolV1, wait_connect_message);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_connect_message_1);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_connect_message_auth);
  WRITE_HANDLER_CONTINUATION_DECL(ProtocolV1,
                                  handle_connect_message_reply_write);
  WRITE_HANDLER_CONTINUATION_DECL(ProtocolV1,
                                  handle_ready_connect_message_reply_write);
  READ_HANDLER_CONTINUATION_DECL(ProtocolV1, handle_seq);

  // 发送标识、本端监听地址及观察到的对端地址。
  CtPtr send_server_banner();
  // 服务端标识写完后转入身份读取。
  CtPtr handle_server_banner_write(int r);
  // 等待客户端的标识和单个公布地址。
  CtPtr wait_client_banner();
  // 核实标识并补全空地址，建立查表身份。
  CtPtr handle_client_banner(char *buffer, int r);
  // 读取首次或重试请求的固定头。
  CtPtr wait_connect_message();
  // 保存请求并判断是否有授权载荷。
  CtPtr handle_connect_message_1(char *buffer, int r);
  // 为变长授权数据准备独立缓冲。
  CtPtr wait_connect_message_auth();
  // 授权载荷读齐后进入请求核验，失败时终止当前握手。
  CtPtr handle_connect_message_auth(char *buffer, int r);
  // 核验请求并裁决同地址连接竞争。
  CtPtr handle_connect_message_2();
  // 发送需对方继续握手的标签和可选认证回复。
  CtPtr send_connect_message_reply(char tag, ceph_msg_connect_reply &reply,
                                   ceph::buffer::list &authorizer_reply);
  // 重试回复写完后回到请求读取入口。
  CtPtr handle_connect_message_reply_write(int r);
  // 消费旧连接锁，按可靠性决定淘汰旧对象或移交新套接字。
  CtPtr replace(const AsyncConnectionRef& existing, ceph_msg_connect_reply &reply,
                ceph::buffer::list &authorizer_reply);
  // 登记接入连接并发送就绪或序号协商回复。
  CtPtr open(ceph_msg_connect_reply &reply, ceph::buffer::list &authorizer_reply);
  // 发出接入通知，按协商结果决定是否等待序号。
  CtPtr handle_ready_connect_message_reply_write(int r);
  // 等待主动端的八字节接收上界。
  CtPtr wait_seq();
  // 用对端进度裁剪被动端重发队列。
  CtPtr handle_seq(char *buffer, int r);
  // 清理接入请求并进入公共收发状态。
  CtPtr server_ready();
};

// 本地回环由连接直接投递，沿用第一版协议的写许可查询。
class LoopbackProtocolV1 : public ProtocolV1 {
public:
  // 构造时即允许本地投递，无需套接字握手。
  LoopbackProtocolV1(AsyncConnection *connection) : ProtocolV1(connection) {
    this->can_write = WriteStatus::CANWRITE;
  }
};

#endif /* _MSG_ASYNC_PROTOCOL_V1_ */
