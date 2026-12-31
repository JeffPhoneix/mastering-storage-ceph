// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_MESSAGE_H
#define CEPH_MESSAGE_H

#include <concepts>
#include <cstdlib>
#include <ostream>
#include <sstream>
#include <string_view>

#include <boost/intrusive/list.hpp>

#include <fmt/core.h> // for FMT_VERSION
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "include/Context.h"
#include "common/RefCountedObj.h"
#include "common/ThrottleInterface.h"
#include "common/config.h"
#include "common/ref.h"
#include "common/zipkin_trace.h"
#include "common/tracer.h"
#include "include/ceph_assert.h" // Because intrusive_ptr clobbers our assert...
#include "include/buffer.h"
#include "include/utime.h"
#include "msg/MessageRef.h"
#include "msg_types.h"

#ifndef WITH_CRIMSON
#include "msg/Connection.h"
#endif

// monitor internal
// 消息头的类型号决定接收端构造哪个类，监视器内部协作也用这套编号。
#define MSG_MON_SCRUB              64
#define MSG_MON_ELECTION           65
#define MSG_MON_PAXOS              66
#define MSG_MON_PROBE              67
#define MSG_MON_JOIN               68
#define MSG_MON_SYNC		   69
#define MSG_MON_PING               140

/* monitor <-> mon admin tool */
// 监视器命令应答有独立类型，收到它才可解析命令执行结果。
#define MSG_MON_COMMAND            50
#define MSG_MON_COMMAND_ACK        51
#define MSG_LOG                    52
#define MSG_LOGACK                 53

// 存储池统计查询和回复分别携带筛选条件与统计值。
#define MSG_GETPOOLSTATS           58
#define MSG_GETPOOLSTATSREPLY      59

// 认证全局编号与待用密钥通告使用不同载荷。
#define MSG_MON_GLOBAL_ID          60
#define MSG_MON_USED_PENDING_KEYS  141

// 路由与转发各有外层类型，内嵌消息仍带自己的消息头。
#define MSG_ROUTE                  47
#define MSG_FORWARD                46

// 监视器间的共识消息由专用载荷承载。
#define MSG_PAXOS                  40

// 配置下发和配置请求分开编码。
#define MSG_CONFIG           62
#define MSG_GET_CONFIG       63

// 键值数据有独立类型，不能按配置请求解码。
#define MSG_KV_DATA          54

// 已清理快照查询使用配对的请求和回复。
#define MSG_MON_GET_PURGED_SNAPS 76
#define MSG_MON_GET_PURGED_SNAPS_REPLY 77

// osd internal
// 存储节点的探测、启动及状态报告由不同类型区分。
#define MSG_OSD_PING         70
#define MSG_OSD_BOOT         71
#define MSG_OSD_FAILURE      72
#define MSG_OSD_ALIVE        73
#define MSG_OSD_MARK_ME_DOWN 74
#define MSG_OSD_FULL         75
#define MSG_OSD_MARK_ME_DEAD 123

// removed right after luminous
//#define MSG_OSD_SUBOP        76
//#define MSG_OSD_SUBOPREPLY   77

// 临时放置映射的变更与周期信标分开传递。
#define MSG_OSD_PGTEMP       78

#define MSG_OSD_BEACON       79

// 同一类归置组交互可以同时保留新旧类型号，解码时分别构造。
#define MSG_OSD_PG_NOTIFY      80
#define MSG_OSD_PG_NOTIFY2    130
#define MSG_OSD_PG_QUERY       81
#define MSG_OSD_PG_QUERY2     131
#define MSG_OSD_PG_LOG         83
#define MSG_OSD_PG_REMOVE      84
#define MSG_OSD_PG_INFO        85
#define MSG_OSD_PG_INFO2      132
#define MSG_OSD_PG_TRIM        86

// 统计上报的确认属于业务消息，独立于传输序号确认。
#define MSG_PGSTATS            87
#define MSG_PGSTATSACK         88

// 创建归置组和删除快照是不同的控制请求。
#define MSG_OSD_PG_CREATE      89
#define MSG_REMOVE_SNAPS       90

// 区分校验任务、资源预约和副本侧校验。
#define MSG_OSD_SCRUB          91
#define MSG_OSD_SCRUB_RESERVE  92  // previous PG_MISSING
#define MSG_OSD_REP_SCRUB      93

// 回填扫描、回填控制和移除对象分别编码。
#define MSG_OSD_PG_SCAN        94
#define MSG_OSD_PG_BACKFILL    95
#define MSG_OSD_PG_BACKFILL_REMOVE 96

// 通用命令的请求与回复区别于监视器专用命令。
#define MSG_COMMAND            97
#define MSG_COMMAND_REPLY      98

// 按回填、恢复和池迁移区分资源预约。
#define MSG_OSD_BACKFILL_RESERVE 99
#define MSG_OSD_RECOVERY_RESERVE 150
#define MSG_OSD_FORCE_RECOVERY 151
#define MSG_OSD_POOLMIGRATION_RESERVE 152

// 恢复数据可主动推送或按需拉取，推送回复另有载荷。
#define MSG_OSD_PG_PUSH        105
#define MSG_OSD_PG_PULL        106
#define MSG_OSD_PG_PUSH_REPLY  107

// 纠删码分片读写各有独立回复，不能用写回复解读读结果。
#define MSG_OSD_EC_WRITE       108
#define MSG_OSD_EC_WRITE_REPLY 109
#define MSG_OSD_EC_READ        110
#define MSG_OSD_EC_READ_REPLY  111

// 副本操作与缺失记录更新分别跟踪回复。
#define MSG_OSD_REPOP         112
#define MSG_OSD_REPOPREPLY    113
#define MSG_OSD_PG_UPDATE_LOG_MISSING  114
#define MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY  115

// 归置组可单独向副本通告已提交版本。
#define MSG_OSD_PG_PCT 136

// 归置组创建通知、恢复删除及新版请求各自占用类型号。
#define MSG_OSD_PG_CREATED      116
#define MSG_OSD_REP_SCRUBMAP    117
#define MSG_OSD_PG_RECOVERY_DELETE 118
#define MSG_OSD_PG_RECOVERY_DELETE_REPLY 119
#define MSG_OSD_PG_CREATE2      120
#define MSG_OSD_SCRUB2          121

// 合并就绪与停止合并表达相反的控制动作。
#define MSG_OSD_PG_READY_TO_MERGE 122
#define MSG_OSD_PG_STOP_MERGE     124

// 租约确认携带归置组语义，不能用网络确认替代。
#define MSG_OSD_PG_LEASE        133
#define MSG_OSD_PG_LEASE_ACK    134

// 迁移池归置组通知由独立类型识别。
#define MSG_OSD_PG_MIGRATED_POOL 137

// *** MDS ***

// 元数据服务向监视器发信标，节点间请求和表请求另行编码。
#define MSG_MDS_BEACON             100  // to monitor
#define MSG_MDS_PEER_REQUEST       101
#define MSG_MDS_TABLE_REQUEST      102
#define MSG_MDS_SCRUB              135

                                // 150 already in use (MSG_OSD_RECOVERY_RESERVE)

// 元数据缓存协调涵盖重加入、发现、目录项和索引节点查找。
#define MSG_MDS_RESOLVE            0x200 // 0x2xx are for mdcache of mds
#define MSG_MDS_RESOLVEACK         0x201
#define MSG_MDS_CACHEREJOIN        0x202
#define MSG_MDS_DISCOVER           0x203
#define MSG_MDS_DISCOVERREPLY      0x204
#define MSG_MDS_INODEUPDATE        0x205
#define MSG_MDS_DIRUPDATE          0x206
#define MSG_MDS_CACHEEXPIRE        0x207
#define MSG_MDS_DENTRYUNLINK       0x208
#define MSG_MDS_FRAGMENTNOTIFY     0x209
#define MSG_MDS_OFFLOAD_TARGETS    0x20a
#define MSG_MDS_DENTRYLINK         0x20c
#define MSG_MDS_FINDINO            0x20d
#define MSG_MDS_FINDINOREPLY       0x20e
#define MSG_MDS_OPENINO            0x20f
#define MSG_MDS_OPENINOREPLY       0x210
#define MSG_MDS_SNAPUPDATE         0x211
#define MSG_MDS_FRAGMENTNOTIFYACK  0x212
// 锁状态与文件能力分别传递。
#define MSG_MDS_LOCK               0x300 // 0x3xx are for locker of mds
#define MSG_MDS_INODEFILECAPS      0x301

// 目录迁移用不同消息标明发现、准备、通知、交接与结束阶段。
#define MSG_MDS_EXPORTDIRDISCOVER     0x449 // 0x4xx are for migrator of mds
#define MSG_MDS_EXPORTDIRDISCOVERACK  0x450
#define MSG_MDS_EXPORTDIRCANCEL       0x451
#define MSG_MDS_EXPORTDIRPREP         0x452
#define MSG_MDS_EXPORTDIRPREPACK      0x453
#define MSG_MDS_EXPORTDIRWARNING      0x454
#define MSG_MDS_EXPORTDIRWARNINGACK   0x455
#define MSG_MDS_EXPORTDIR             0x456
#define MSG_MDS_EXPORTDIRACK          0x457
#define MSG_MDS_EXPORTDIRNOTIFY       0x458
#define MSG_MDS_EXPORTDIRNOTIFYACK    0x459
#define MSG_MDS_EXPORTDIRFINISH       0x460

// 能力导出及确认独立于目录导出流程的消息编号。
#define MSG_MDS_EXPORTCAPS            0x470
#define MSG_MDS_EXPORTCAPSACK         0x471
#define MSG_MDS_GATHERCAPS            0x472

// 元数据服务的心跳、负载指标和探测各有用途。
#define MSG_MDS_HEARTBEAT          0x500  // for mds load balancer
#define MSG_MDS_METRICS            0x501  // for mds metric aggregator
#define MSG_MDS_PING               0x502  // for mds pinger
#define MSG_MDS_SCRUB_STATS        0x503  // for mds scrub stack
// 静默操作的数据库清单与回执分别编码。
#define MSG_MDS_QUIESCE_DB_LISTING 0x505  // quiesce db replication
#define MSG_MDS_QUIESCE_DB_ACK     0x506  // quiesce agent ack back to the db

// *** generic ***
// 时间校验与健康状态使用通用消息编号。
#define MSG_TIMECHECK             0x600
#define MSG_MON_HEALTH            0x601

// *** Message::encode() crcflags bits ***
// 数据校验位单独控制大块数据段校验。
#define MSG_CRC_DATA           (1 << 0)
// 该位还控制前段和中段校验，头部本身可单独跳过。
#define MSG_CRC_HEADER         (1 << 1)
// 封装内嵌消息时同时请求两组校验。
#define MSG_CRC_ALL            (MSG_CRC_DATA | MSG_CRC_HEADER)


// Special
#define MSG_NOP                   0x607

#define MSG_MON_HEALTH_CHECKS     0x608
#define MSG_TIMECHECK2            0x609

// *** ceph-mgr <-> OSD/MDS daemons ***
// 守护进程建立管理会话后可交换配置和报告。
#define MSG_MGR_OPEN              0x700
#define MSG_MGR_CONFIGURE         0x701
#define MSG_MGR_REPORT            0x702

// *** ceph-mgr <-> ceph-mon ***
// 管理器通过信标向监视器报告状态。
#define MSG_MGR_BEACON            0x703

// *** ceph-mon(MgrMonitor) -> OSD/MDS daemons ***
// 管理器映射用于通告当前管理服务信息。
#define MSG_MGR_MAP               0x704

// *** ceph-mon(MgrMonitor) -> ceph-mgr
// 摘要、监视器报告及服务映射使用各自的载荷。
#define MSG_MGR_DIGEST               0x705
// *** cephmgr -> ceph-mon
#define MSG_MON_MGR_REPORT        0x706
#define MSG_SERVICE_MAP           0x707

// 关闭管理会话与提交管理命令分别处理。
#define MSG_MGR_CLOSE             0x708
#define MSG_MGR_COMMAND           0x709
#define MSG_MGR_COMMAND_REPLY     0x70a

// *** ceph-mgr <-> MON daemons ***
// 管理会话更新有别于初次打开。
#define MSG_MGR_UPDATE     0x70b

// *** nvmeof mon -> gw daemons ***
// 网关映射与反向上报的信标通过不同编号识别。
#define MSG_MNVMEOF_GW_MAP        0x800

// *** gw daemons -> nvmeof mon  ***
#define MSG_MNVMEOF_GW_BEACON     0x801


// ======================================================

// abstract Message class

// 消息对象把线上信封、分段缓冲和仅在本地有效的收发状态放在一起。
class Message : public RefCountedObject {
public:
// 经典信使由消息保持连接引用，Crimson 在消息之外维护连接。
#ifdef WITH_CRIMSON
  // In crimson, conn is independently maintained outside Message.
  using ConnectionRef = void*;
#else
  using ConnectionRef = ::ConnectionRef;
#endif

protected:
  // 消息头携带类型、版本、事务号、传输序号及三段字节长度。
  ceph_msg_header  header{};      // headerelope
  // 尾部保存各段校验值、标志及签名字段。
  ceph_msg_footer  footer{};
  // 前段由具体消息编码，是否为空决定发送时是否调用编码器。
  ceph::buffer::list       payload;  // "front" unaligned blob
  // 中段可单独传递附加内容，重新编码时与前段一起清空。
  ceph::buffer::list       middle;   // "middle" unaligned blob
  // 数据段单独持有大块缓冲，重建前段时可以继续复用。
  ceph::buffer::list       data;     // data payload (page-alignment will be preserved where possible)

  /* recv_stamp is set when the Messenger starts reading the
   * Message off the wire */
  // 接收起点同时用于普通队列最老消息的年龄计算。
  utime_t recv_stamp;
  /* dispatch_stamp is set when the Messenger starts calling dispatch() on
   * its endpoints */
  // 信使开始调用处理器时记录，后续异步业务仍可能尚未执行。
  utime_t dispatch_stamp;
  /* throttle_stamp is the point at which we got throttle */
  // 接收方取得限流额度的时间，便于分离等待和实际读取耗时。
  utime_t throttle_stamp;
  /* time at which message was fully read */
  // 接收结束后到开始分发之间还可能经历排队。
  utime_t recv_complete_stamp;

  // 经典路径从此引用取得对端地址和上层会话，内嵌消息可为空。
  ConnectionRef connection;

  // 本地附加标记初值为零，不属于通用消息头。
  uint32_t magic = 0;

  // 侵入式链表的节点嵌在消息里，挂链本身不增加消息引用。
  boost::intrusive::list_member_hook<> dispatch_q;

public:
  // zipkin tracing
  ZTracer::Trace trace;
  void encode_trace(ceph::buffer::list &bl, uint64_t features) const;
  void decode_trace(ceph::buffer::list::const_iterator &p, bool create = false);

  // otel tracing
  jspan_context otel_trace{false, false};
  void encode_otel_trace(ceph::buffer::list &bl, uint64_t features) const;
  void decode_otel_trace(ceph::buffer::list::const_iterator &p, bool create = false);

  // 消息析构时调用的收尾钩子，不能由其返回码推断远端执行结果。
  class CompletionHook : public Context {
  protected:
    // 仅借用消息指针，避免钩子自身阻止最后一次释放。
    Message *m;
    friend class Message;
  public:
    // 建立与待收尾消息的关联。
    explicit CompletionHook(Message *_m) : m(_m) {}
    // 允许派生钩子在重新绑定消息时同步自己的状态。
    virtual void set_message(Message *_m) { m = _m; }
  };

  // 依靠成员节点串联消息，使用者须另行维持对象寿命。
  typedef boost::intrusive::list<Message,
				 boost::intrusive::member_hook<
				   Message,
				   boost::intrusive::list_member_hook<>,
				   &Message::dispatch_q>> Queue;

  // 协议发送队列用单调时钟计算排队时长，与接收端时间戳分开。
  ceph::mono_time queue_start;
protected:
  // 可选钩子在消息析构体内完成，此时成员尚未析构。
  CompletionHook* completion_hook = nullptr; // owned by Messenger

  // release our size in bytes back to this throttler when our payload
  // is adjusted or when we are destroyed.
  // 按消息持有的三段逻辑字节计费，换出缓冲时同步调整。
  ThrottleInterface *byte_throttler = nullptr;

  // release a count back to this throttler when we are destroyed
  // 每条消息占一个名额，允许在析构前单独归还。
  ThrottleInterface *msg_throttler = nullptr;

  // keep track of how big this message was when we reserved space in
  // the msgr dispatch_throttler, so that we can properly release it
  // later.  this is necessary because messages can enter the dispatch
  // queue locally (not via read_message()), and those are not
  // currently throttled.
  // 记录接收时预留的分发字节，由分发或撤销路径归还，本地默认零。
  uint64_t dispatch_throttle_size = 0;

  friend class Messenger;

public:
  // 默认构造保留零初始化信封，可由解码路径填入。
  Message() = default;
  // 派生类声明本地支持的版本，接收时先用它检查兼容下限。
  Message(int t, int version=1, int compat_version=0) {
    // 类型号用于对端选择解码类。
    header.type = t;
    // 当前写出版本和旧读者最低所需版本分别记录。
    header.version = version;
    header.compat_version = compat_version;
  }

  // 手动增加一份引用，调用者须配对释放或转交。
  Message *get() {
    return static_cast<Message *>(RefCountedObject::get());
  }

protected:
  // 最后一份引用消失时结算消息自身仍占用的资源。
  ~Message() override {
    // 仅退还仍挂在消息上的字节，已移出的数据先前已结算。
    if (byte_throttler)
      byte_throttler->put(payload.length() + middle.length() + data.length());
    // 消息数额度可以提前释放，此处只结算尚未归还的名额。
    release_message_throttle();
    trace.event("message destructed");
    /* call completion hooks (if any) */
    // 即使消息因丢弃而析构，钩子收到的也是零。
    if (completion_hook)
      completion_hook->complete(0);
  }
public:
  // 经典路径借用消息内的连接句柄，独立管理连接的实现禁止这样读取。
  const ConnectionRef& get_connection() const {
#ifdef WITH_CRIMSON
    ceph_abort("In crimson, conn is independently maintained outside Message");
#endif
    return connection;
  }
  // 传入句柄按值接收，独立维护连接时只允许传空值。
  void set_connection(ConnectionRef c) {
#ifdef WITH_CRIMSON
    // In crimson, conn is independently maintained outside Message.
    ceph_assert(c == nullptr);
#endif
    // 移入新连接并放弃原关联，消息可以比当前接收调用活得更久。
    connection = std::move(c);
  }
  // 借用已安装的收尾钩子，未安装时返回空指针。
  CompletionHook* get_completion_hook() { return completion_hook; }
  // 直接替换钩子指针，这里不会完成旧钩子。
  void set_completion_hook(CompletionHook *hook) { completion_hook = hook; }
  // 挂接协议已预扣的字节额度，此处不重复申请。
  void set_byte_throttler(ThrottleInterface *t) {
    byte_throttler = t;
  }
  // 记录应向哪个限流器归还一条消息的名额。
  void set_message_throttler(ThrottleInterface *t) {
    msg_throttler = t;
  }

  // 保存独立的分发预留量，分发前写零表示本轮已接管。
  void set_dispatch_throttle_size(uint64_t s) { dispatch_throttle_size = s; }
  // 分发与清队列都读取这份快照，不按当前缓冲重新计算。
  uint64_t get_dispatch_throttle_size() const { return dispatch_throttle_size; }

  // 只读访问版本和信封字段，避免复制整个消息头。
  const ceph_msg_header &get_header() const { return header; }
  // 发送路径可直接填入来源等协议字段。
  ceph_msg_header &get_header() { return header; }
  // 兼容性通过后才用接收头覆盖本地默认版本。
  void set_header(const ceph_msg_header &e) { header = e; }
  // 接收时保留尾部校验和标志供后续使用。
  void set_footer(const ceph_msg_footer &e) { footer = e; }
  // 只读借用已填好的消息尾。
  const ceph_msg_footer &get_footer() const { return footer; }
  // 允许协议层补写尾部字段。
  ceph_msg_footer &get_footer() { return footer; }
  // 记录发送实体名，地址仍由连接提供。
  void set_src(const entity_name_t& src) { header.src = src; }

  // 获取本地标记，无需解析消息载荷。
  uint32_t get_magic() const { return magic; }
  // 修改标记不会改变线上消息类型。
  void set_magic(int _magic) { magic = _magic; }

  /*
   * If you use get_[data, middle, payload] you shouldn't
   * use it to change those ceph::buffer::lists unless you KNOW
   * there is no throttle being used. The other
   * functions are throttling-aware as appropriate.
   */

  // 重发前清除可重新编码的两段，保留独立数据段。
  void clear_payload() {
    // 在长度丢失之前先退回前段和中段占用。
    if (byte_throttler) {
      byte_throttler->put(payload.length() + middle.length());
    }
    // 同时清空两段以满足下次编码的空中段断言。
    payload.clear();
    middle.clear();
  }

  // 子类可覆盖此钩子以解除它自己保留的数据引用。
  virtual void clear_buffers() {}
  // 删除大块数据及子类关联缓冲，前段和中段仍然有效。
  void clear_data() {
    // 只有绑定字节限流器的消息才需要退还原长度。
    if (byte_throttler)
      byte_throttler->put(data.length());
    data.clear();
    // 数据列表清空后再让派生类解除其他持有关系。
    clear_buffers(); // let subclass drop buffers as well
  }
  // 允许使用者提前让出消息名额，同时继续持有缓冲。
  void release_message_throttle() {
    // 一次只归还一个消息名额。
    if (msg_throttler)
      msg_throttler->put();
    // 清空指针使后续析构不会重复归还。
    msg_throttler = nullptr;
  }

  // 这里只判断前段，不能据此断言消息没有数据。
  bool empty_payload() const { return payload.length() == 0; }
  // 可写引用绕过额度调整，启用限流时应通过替换接口改变长度。
  ceph::buffer::list& get_payload() { return payload; }
  // 只读借用编码后的前段。
  const ceph::buffer::list& get_payload() const { return payload; }
  // 接管输入列表并按替换前后的字节数调整计费。
  void set_payload(ceph::buffer::list& bl) {
    // 先按原列表长度冲销旧占用。
    if (byte_throttler)
      byte_throttler->put(payload.length());
    // 移动后由消息持有输入列表中的缓冲。
    payload = std::move(bl);
    // 按新前段长度重新计入，包括原先没有前段的情形。
    if (byte_throttler)
      byte_throttler->take(payload.length());
  }

  // 替换中段时不改变前段和数据段的计费。
  void set_middle(ceph::buffer::list& bl) {
    // 退回即将被替换的中段字节。
    if (byte_throttler)
      byte_throttler->put(middle.length());
    // 接管新列表，后续长度以消息内的中段为准。
    middle = std::move(bl);
    // 只在已有计费关系时增加新中段占用。
    if (byte_throttler)
      byte_throttler->take(middle.length());
  }
  // 直接改写中段不会自动调节限流计数。
  ceph::buffer::list& get_middle() { return middle; }
  // 编码或转发时可只读访问中段。
  const ceph::buffer::list& get_middle() const { return middle; }

  // 数据段共享输入缓冲，调用者仍可保留原列表。
  void set_data(const ceph::buffer::list &bl) {
    // 先结清旧数据，再按共享后的逻辑长度登记。
    if (byte_throttler)
      byte_throttler->put(data.length());
    // 共享底层数据，避免复制大块内容。
    data.share(bl);
    // 共享内存仍按本消息持有的逻辑字节计费。
    if (byte_throttler)
      byte_throttler->take(data.length());
  }

  // 只读查看独立数据段，不转移缓冲所有权。
  const ceph::buffer::list& get_data() const { return data; }
  // 直接更改数据长度时需留意限流记账。
  ceph::buffer::list& get_data() { return data; }
  // 将整个数据列表移给接收者，消息不再承担其字节额度。
  void claim_data(ceph::buffer::list& bl) {
    // 趁原长度仍可用时退回计费，接收者可继续使用缓冲。
    if (byte_throttler)
      byte_throttler->put(data.length());
    // 移出后析构只按剩余段结算。
    bl = std::move(data);
  }
  // 返回数据段字节数，不含前段和中段。
  uint32_t get_data_len() const { return data.length(); }

  // 协议收包或回环投递时写入本地接收起点。
  void set_recv_stamp(utime_t t) { recv_stamp = t; }
  // 主队列从这里取得消息的到达排序键。
  const utime_t& get_recv_stamp() const { return recv_stamp; }
  // 快速和普通分发均在开始调用处理器时写入。
  void set_dispatch_stamp(utime_t t) { dispatch_stamp = t; }
  // 读取分发起点，不能用作业务完成时间。
  const utime_t& get_dispatch_stamp() const { return dispatch_stamp; }
  // 保存协议取得接收额度的时刻。
  void set_throttle_stamp(utime_t t) { throttle_stamp = t; }
  // 用于和接收起点比较限流等待时长。
  const utime_t& get_throttle_stamp() const { return throttle_stamp; }
  // 在完整收包后记录，回环路径与接收起点相同。
  void set_recv_complete_stamp(utime_t t) { recv_complete_stamp = t; }
  // 与分发起点配合可观察接收后的等待。
  const utime_t& get_recv_complete_stamp() const { return recv_complete_stamp; }

  // 计算头部校验时排除尾端的校验字段本身。
  void calc_header_crc() {
    header.crc = ceph_crc32c(0, (unsigned char*)&header,
			     sizeof(header) - sizeof(header.crc));
  }
  // 前段和中段分别从零开始计算，接收端能区分哪一段不匹配。
  void calc_front_crc() {
    footer.front_crc = payload.crc32c(0);
    footer.middle_crc = middle.crc32c(0);
  }
  // 数据段的校验可由独立标志控制。
  void calc_data_crc() {
    footer.data_crc = data.crc32c(0);
  }

  // 默认以数据段字节数估计调度成本，派生消息可覆盖。
  virtual int get_cost() const {
    return data.length();
  }

  // type
  // 处理器据此选择具体的业务消息分支。
  int get_type() const { return header.type; }
  // 改写类型号不会改变对象的动态类型。
  void set_type(int t) { header.type = t; }

  // 业务层用事务号把回复匹配到在途请求。
  uint64_t get_tid() const { return header.tid; }
  // 由业务发送方设置请求标识，回复可沿用该值。
  void set_tid(uint64_t t) { header.tid = t; }

  // 协议按连接序号识别旧消息并推进累计确认。
  uint64_t get_seq() const { return header.seq; }
  // 发送协议分配序号，重排重发时由协议维护序列。
  void set_seq(uint64_t s) { header.seq = s; }

  // 队列据此确定调度等级。
  unsigned get_priority() const { return header.priority; }
  // 异步发送时零值会被信使默认优先级替代。
  void set_priority(__s16 p) { header.priority = p; }

  // source/dest
  // 将头中的实体名和连接提供的地址组合成来源实例。
  entity_inst_t get_source_inst() const {
    return entity_inst_t(get_source(), get_source_addr());
  }
  // 名称取自封装头，即使没有连接也能单独读取。
  entity_name_t get_source() const {
    return entity_name_t(header.src);
  }
  // 经典路径取对端地址列表首项，无连接时返回默认地址。
  entity_addr_t get_source_addr() const {
#ifdef WITH_CRIMSON
    ceph_abort("In crimson, conn is independently maintained outside Message");
#else
    if (connection)
      return connection->get_peer_addr();
#endif
    return entity_addr_t();
  }
  // 需要全部候选地址时复制整个向量，无连接时返回空集合。
  entity_addrvec_t get_source_addrs() const {
#ifdef WITH_CRIMSON
    ceph_abort("In crimson, conn is independently maintained outside Message");
#else
    if (connection)
      return connection->get_peer_addrs();
#endif
    return entity_addrvec_t();
  }

  // forwarded?
  // 此处直接沿用当前来源实例，没有递归拆解转发信封。
  entity_inst_t get_orig_source_inst() const {
    return get_source_inst();
  }
  // 原始名称接口仍读取本消息头中的发送实体。
  entity_name_t get_orig_source() const {
    return get_source();
  }
  // 原始地址接口同样依赖关联连接。
  entity_addr_t get_orig_source_addr() const {
    return get_source_addr();
  }
  // 地址集合也沿用当前连接提供的列表。
  entity_addrvec_t get_orig_source_addrs() const {
    return get_source_addrs();
  }

  // virtual bits
  // 信封和三段缓冲就位后由具体类型解释字段。
  virtual void decode_payload() = 0;
  // 发送端按协商特性选择业务字段布局。
  virtual void encode_payload(uint64_t features) = 0;
  virtual std::string_view get_type_name() const = 0;
  virtual void print(std::ostream& out) const {
    out << get_type_name() << " magic: " << magic;
  }

  virtual void dump(ceph::Formatter *f) const;

  // 必要时生成载荷，再刷新段长和所选校验值。
  void encode(uint64_t features, int crcflags, bool skip_header_crc = false);
};

// 复制侵入式句柄时为消息增持一份引用。
inline void intrusive_ptr_add_ref(Message* m)
{
  m->get();
}

// 释放句柄时减少引用，最后一份会触发消息收尾。
inline void intrusive_ptr_release(Message* m)
{
  m->put();
}

// 从已拆分的信封和缓冲恢复消息，成功时交出一份引用。
extern Message *decode_message(CephContext *cct,
                               int crcflags,
                               ceph_msg_header& header,
                               ceph_msg_footer& footer,
                               ceph::buffer::list& front,
                               ceph::buffer::list& middle,
                               ceph::buffer::list& data,
                               Message::ConnectionRef conn);
inline std::ostream& operator<<(std::ostream& out, const Message& m) {
  m.print(out);
  if (m.get_header().version)
    out << " v" << m.get_header().version;
  return out;
}

// 路由或转发时把完整内层消息追加到外层载荷。
extern void encode_message(Message *m, uint64_t features, ceph::buffer::list& bl);
// 从当前位置取出旧尾格式的内嵌消息，不继承外层连接。
extern Message *decode_message(CephContext *cct, int crcflags,
                               ceph::buffer::list::const_iterator& bl);

/// this is a "safe" version of Message. it does not allow calling get/put
/// methods on its derived classes. This is intended to prevent some accidental
/// reference leaks by forcing . Instead, you must either cast the derived class to a
/// RefCountedObject to do the get/put or detach a temporary reference.
// 通过派生类型隐藏手工计数接口，鼓励用句柄转移引用。
class SafeMessage : public Message {
public:
  // 沿用消息基类的类型和版本初始化。
  using Message::Message;
  // 经典路径要求消息已绑定连接，按直接对端角色识别客户端。
  bool is_a_client() const {
#ifdef WITH_CRIMSON
    ceph_abort("In crimson, conn is independently maintained outside Message");
#else
    return get_connection()->get_peer_type() == CEPH_ENTITY_TYPE_CLIENT;
#endif
  }

private:
  // 限制通过派生类直接增减计数，基类指针适配仍能使用。
  using RefCountedObject::get;
  using RefCountedObject::put;
};

namespace ceph {
// 经典工厂直接接管新对象的初始引用，禁止额外增计数。
template<class T, typename... Args>
ceph::ref_t<T> make_message(Args&&... args) {
  return {new T(std::forward<Args>(args)...), false};
}
}

namespace crimson {
// 独占工厂由专用删除器归还初始引用。
template<class T, typename... Args>
MURef<T> make_message(Args&&... args) {
  return {new T(std::forward<Args>(args)...), TOPNSPC::common::UniquePtrDeleter{}};
}
}

namespace fmt {
// placed in the fmt namespace due to an ADL bug in g++ < 12
// (https://gcc.gnu.org/bugzilla/show_bug.cgi?id=92944).
// Specifically - gcc pre-12 can't handle two templated specializations of
// the formatter if in two different namespaces.
template <std::derived_from<Message> M>
struct formatter<M> {
  constexpr auto parse(fmt::format_parse_context& ctx) { return ctx.begin(); }
  template <typename FormatContext>
  auto format(const M& m, FormatContext& ctx) const {
    std::ostringstream oss;
    m.print(oss);
    if (auto ver = m.get_header().version; ver) {
      return fmt::format_to(ctx.out(), "{} v{}", oss.str(), (uint32_t)ver);
    } else {
      return fmt::format_to(ctx.out(), "{}", oss.str());
    }
  }
};
}  // namespace fmt

#endif
