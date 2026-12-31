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
#ifndef CEPH_WATCH_H
#define CEPH_WATCH_H

#include <set>
#include "msg/Connection.h"
#include "include/container_ios.h"
#include "include/Context.h"

// 这里定义待通知和已通知两种枚举值，实际回执进度由下方集合维护。
enum WatcherState {
  // 尚待通知的状态值。
  WATCHER_PENDING,
  // 已通知的状态值，不能据此推断客户端已回执。
  WATCHER_NOTIFIED,
};

class OSDService;
class PrimaryLogPG;
// PG 的侵入式指针复制时通过此接口保留引用。
void intrusive_ptr_add_ref(PrimaryLogPG *pg);
// 最后一个持有者释放时由 PG 的引用机制负责回收。
void intrusive_ptr_release(PrimaryLogPG *pg);
struct ObjectContext;
class MWatchNotify;

class Watch;
// 对象订阅表、会话和回调可共同持有同一订阅。
typedef std::shared_ptr<Watch> WatchRef;
// 订阅自身只保存弱引用，避免延长自身寿命。
typedef std::weak_ptr<Watch> WWatchRef;

class Notify;
// 同一次通知由各订阅的在途表和超时回调共同持有。
typedef std::shared_ptr<Notify> NotifyRef;
// 通知通过弱引用为回调取得共享所有权。
typedef std::weak_ptr<Notify> WNotifyRef;

// 定时器和延迟队列共用可撤销的回调接口。
struct CancelableContext;

/**
 * Notify tracks the progress of a particular notify
 *
 * References are held by Watch and the timeout callback.
 */
// 一次通知聚合所有参与订阅的回执，最终向发起连接发一条完成消息。
class Notify {
  friend class NotifyTimeoutCB;
  friend class Watch;
  // 工厂绑定弱引用，超时清理时据此交回同一个通知实例。
  WNotifyRef self;
  // 保存发起方连接，完成消息沿此连接返回。
  ConnectionRef client;
  // 发起实体的数字标识，随通知传给订阅者。
  uint64_t client_gid;
  // 完成消息已交给连接发送，迟到回执不再改变结果。
  bool complete;
  // PG 放弃这次通知后停止汇总，也不再发送完成消息。
  bool discarded;
  // 到期后即使还有等待者也要返回部分结果和超时错误。
  bool timed_out;  ///< true if the notify timed out
  // 只保留尚未回执或退出的参与者，超时时据此生成遗漏名单。
  std::set<WatchRef> watchers;

  // 保存发起方载荷，供首次投递和重连重发共用。
  ceph::buffer::list payload;
  // 等待整次通知完成的秒数，由主 PG 处理零值默认配置。
  uint32_t timeout;
  // 发起方提供的关联值，用于完成消息。
  uint64_t cookie;
  // OSD 分配的通知编号，用来跨订阅匹配同一次通知。
  uint64_t notify_id;
  // 创建通知时对象的用户版本，随投递和完成消息原样传递。
  uint64_t version;

  // 借用 OSD 服务访问订阅专用定时器及其锁。
  OSDService *osd;
  // 指向当前可撤销的超时回调，未排队或已摘除时为空。
  CancelableContext *cb;
  // 串行化回执、放弃和超时对本次通知结果及回调的修改。
  ceph::mutex lock = ceph::make_mutex("Notify::lock");

  /// (gid,cookie) -> reply_bl for everyone who acked the notify
  // 按订阅者数字标识和订阅 cookie 保存回执，允许键相同的多条记录。
  std::multimap<std::pair<uint64_t,uint64_t>, ceph::buffer::list> notify_replies;

  /// true if this notify is being discarded
  // 主动放弃和已发送完成消息都应忽略后续回执。
  bool is_discarded() {
    return discarded || complete;
  }

  /// Sends notify completion if watchers.empty() or timeout
  // 持通知锁检查等待集合，满足条件才封装最终结果。
  void maybe_complete_notify();

  /// Called on Notify timeout
  // 进入时持通知锁，返回前释放它并清理各订阅的在途记录。
  void do_timeout();

  // 构造只保存请求信息，参与者登记完毕后另行启动计时。
  Notify(
    ConnectionRef client,
    uint64_t client_gid,
    ceph::buffer::list& payload,
    uint32_t timeout,
    uint64_t cookie,
    uint64_t notify_id,
    uint64_t version,
    OSDService *osd);

  /// registers a timeout callback with the watch_timer
  // 在通知锁内把到期处理交给 OSD 定时器。
  void register_cb();

  /// removes the timeout callback, called on completion or cancellation
  // 在通知锁内撤销回调，兼顾已离开定时器队列的回调。
  void unregister_cb();
public:

  std::ostream& gen_dbg_prefix(std::ostream& out) {
    return out << "Notify(" << std::make_pair(cookie, notify_id) << " "
        << " watchers=" << watchers.size()
        << ") ";
  }
  // 工厂创建共享所有权后再绑定自身的弱引用。
  void set_self(NotifyRef _self) {
    self = _self;
  }
  // 返回可供多个 Watch 登记的通知，调用方最后还须调用 init。
  static NotifyRef makeNotifyRef(
    ConnectionRef client,
    uint64_t client_gid,
    ceph::buffer::list &payload,
    uint32_t timeout,
    uint64_t cookie,
    uint64_t notify_id,
    uint64_t version,
    OSDService *osd);

  /// Call after creation to initialize
  // 完成登记后开启超时检查，无参与者时可立即应答。
  void init();

  /// Called once per watcher prior to init()
  // 在初始化前把该订阅加入待回执集合。
  void start_watcher(
    WatchRef watcher ///< [in] watcher to complete
    );

  /// Called once per NotifyAck
  // 收下回执并检查它是否结束了本次等待。
  void complete_watcher(
    WatchRef watcher, ///< [in] watcher to complete
    ceph::buffer::list& reply_bl ///< [in] reply buffer from the notified watcher
    );
  /// Called when a watcher unregisters or times out
  // 撤销等待资格，不为退出者伪造回执。
  void complete_watcher_remove(
    WatchRef watcher ///< [in] watcher to complete
    );

  /// Called when the notify is canceled due to a new peering interval
  // 放弃整次通知并解除对订阅者的引用。
  void discard();
};

/**
 * Watch is a mapping between a Connection and an ObjectContext
 *
 * References are held by ObjectContext and the timeout callback
 */
// 定时器到期时由此回调切换到 PG 锁。
class HandleWatchTimeout;
// 恢复或 scrub 解除写阻塞后由此回调重试超时处理。
class HandleDelayedWatchTimeout;
// 主 PG 用对象上的订阅记录关联当前连接和未完成通知。
class Watch {
  // 通过弱引用把自身交给会话、通知和超时回调。
  WWatchRef self;
  friend class HandleWatchTimeout;
  friend class HandleDelayedWatchTimeout;
  // 当前投递连接，断连后可为空而订阅仍保留。
  ConnectionRef conn;
  // 同一槽位记录定时器回调或等待恢复、清理的延迟回调。
  CancelableContext *cb;

  // 通过所属 OSD 的定时器管理订阅有效期。
  OSDService *osd;
  // 保留所属主 PG，异步路径需重新获取它的锁。
  boost::intrusive_ptr<PrimaryLogPG> pg;
  // 活动订阅持有对象上下文，移除或放弃时解除反向引用。
  std::shared_ptr<ObjectContext> obc;

  // 按通知编号保存待确认消息，重连时遍历重发。
  std::map<uint64_t, NotifyRef> in_progress_notifies;

  // Could have watch_info_t here, but this file includes osd_types.h
  // 从订阅信息取得的超时秒数，与单次通知的等待期限独立。
  uint32_t timeout; ///< timeout in seconds
  // 与订阅实体共同组成对象订阅表的键。
  uint64_t cookie;
  // 保留创建订阅时传入的地址，断连后仍可查询。
  entity_addr_t addr;

  // 支持心跳的客户端连接期间也要定时检查。
  bool will_ping;    ///< is client new enough to ping the watch
  // 最近一次建立心跳连接或收到心跳的时间。
  utime_t last_ping; ///< last client ping

  // 订阅所属实体，通知回执先按此身份筛选。
  entity_name_t entity;
  // 移除或放弃后置位，阻止迟到回调再访问对象。
  bool discarded;

  // 创建时尚未绑定连接，恢复出的订阅可直接进入断连等待。
  Watch(
    PrimaryLogPG *pg, OSDService *osd,
    std::shared_ptr<ObjectContext> obc, uint32_t timeout,
    uint64_t cookie, entity_name_t entity,
    const entity_addr_t& addr);

  /// Registers the timeout callback with watch_timer
  // 注册或刷新订阅到期事件，替换旧回调。
  void register_cb();

  /// send a Notify message when connected for notif
  // 使用本订阅的 cookie 在当前连接上发送指定通知。
  void send_notify(NotifyRef notif);

  /// Cleans up state on discard or remove (including Connection state, obc)
  // 在 PG 锁内解除会话、定时器和对象上下文的关联。
  void discard_state();
public:
  /// Unregisters the timeout callback
  // 撤销当前到期处理，延迟队列中的回调也能识别撤销标记。
  void unregister_cb();

  /// note receipt of a ping
  // 记录心跳时间，仅在仍有关联连接时刷新定时器。
  void got_ping(utime_t t);

  /// True if currently connected
  // 只检查是否保存连接引用，不探测对端是否仍在线。
  bool is_connected() const {
    return conn.get() != NULL;
  }
  // 按连接实例比较，旧会话重置时避免切断新连接。
  bool is_connected(Connection *con) const {
    return conn.get() == con;
  }

  /// NOTE: must be called with pg lock held
  // 析构前调用方必须已释放对象和连接引用。
  ~Watch();

  // 取订阅实体的数字部分，供完成消息标识回执来源。
  uint64_t get_watcher_gid() const {
    return entity.num();
  }

  std::ostream& gen_dbg_prefix(std::ostream& out);
  // 创建已绑定自身弱引用的订阅，连接由调用方另行设置。
  static WatchRef makeWatchRef(
    PrimaryLogPG *pg, OSDService *osd,
    std::shared_ptr<ObjectContext> obc, uint32_t timeout, uint64_t cookie, entity_name_t entity, const entity_addr_t &addr);
  // 让后续回调与对象订阅表共享同一份所有权。
  void set_self(WatchRef _self) {
    self = _self;
  }

  /// Does not grant a ref count!
  // 按值返回侵入式智能指针，调用方可在换锁期间持有 PG。
  boost::intrusive_ptr<PrimaryLogPG> get_pg() { return pg; }

  // 取超时处理需要的对象引用，清理后该引用为空。
  std::shared_ptr<ObjectContext> get_obc() { return obc; }

  // 返回对象内区分同一实体多个订阅的标识。
  uint64_t get_cookie() const { return cookie; }
  // 与订阅标识配对定位持久记录。
  entity_name_t get_entity() const { return entity; }
  // 返回保存的对端地址，无需当前连接仍存在。
  entity_addr_t get_peer_addr() const { return addr; }
  // 返回订阅有效期，单位为秒。
  uint32_t get_timeout() const { return timeout; }

  /// Generates context for use if watch timeout is delayed by scrub or recovery
  // 生成交给 PG 等待队列的回调，当前回调槽必须为空。
  Context *get_delayed_cb();

  /// Transitions Watch to connected, unregister_cb, resends pending Notifies
  // 绑定新连接并按心跳能力决定是否持续计时。
  void connect(
    ConnectionRef con, ///< [in] Reference to new connection
    bool will_ping     ///< [in] client is new and will send pings
    );

  /// Transitions watch to disconnected, register_cb
  // 断开投递连接但保留待确认消息，允许重连补发。
  void disconnect();

  /// Called if Watch state is discarded due to new peering interval
  // 丢弃旧区间的通知和本地订阅状态。
  void discard();

  /// True if removed or discarded
  // 用于换锁后确认订阅是否已经清理。
  bool is_discarded() const;

  /// Called on unwatch
  // 正常退出各通知的等待集合，可选择向在线订阅者发送断开事件。
  void remove(bool send_disconnect);

  /// Adds notif as in-progress notify
  // 检查心跳时效后登记通知，在线时立即投递。
  void start_notify(
    NotifyRef notif ///< [in] Reference to new in-progress notify
    );

  /// Removes timed out notify
  // 通知超时后只移除本订阅中的对应记录。
  void cancel_notify(
    NotifyRef notif ///< [in] notify which timed out
    );

  /// Call when notify_ack received on notify_id
  // 仅在编号仍处于等待状态时将回执交给通知汇总。
  void notify_ack(
    uint64_t notify_id, ///< [in] id of acked notify
    ceph::buffer::list& reply_bl ///< [in] notify reply buffer
    );
};

/**
 * Holds weak refs to Watch structures corresponding to a connection
 * Lives in the Session object of an OSD connection
 */
// 会话按连接维护跨对象的订阅集合，重置时逐个回到所属 PG。
class WatchConState {
  // 只保护会话集合，重置时须先释放它再取各 PG 锁。
  ceph::mutex lock = ceph::make_mutex("WatchConState");
  // 集合实际保存共享指针，移交给重置路径时仍持有订阅。
  std::set<WatchRef> watches;
public:
  // 借用会话所在的 Ceph 上下文。
  CephContext* cct;
  // 新会话从空订阅集合开始。
  explicit WatchConState(CephContext* cct) : cct(cct) {}

  /// Add a watch
  // 连接绑定后将订阅纳入会话重置范围。
  void addWatch(
    WatchRef watch ///< [in] Ref to new watch object
    );

  /// Remove a watch
  // 订阅清理时从会话集合解除引用。
  void removeWatch(
    WatchRef watch ///< [in] Ref to watch object to remove
    );

  /// Called on session reset, disconnects watchers
  // 摘出本批订阅，只断开仍指向被重置连接的项。
  void reset(Connection *con);
};

#endif
