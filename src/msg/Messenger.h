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



#ifndef CEPH_MESSENGER_H
#define CEPH_MESSENGER_H

#include <map>
#include <optional>
#include <vector>

#include <errno.h>
#include <sstream>
#include <memory>

#include "Message.h"
#include "Dispatcher.h"
#include "Policy.h"
#include "common/Formatter.h"
#include "common/Throttle.h"
#include "include/Context.h"
#include "include/types.h"
#include "include/ceph_features.h"
#include "auth/Crypto.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/item_history.h"
#include "auth/AuthRegistry.h"
#include "compressor_registry.h"
#include "include/ceph_assert.h"

#include <errno.h>
#include <sstream>
#include <signal.h>

// 供套接字发送队列选用的低延迟优先级，与消息分派顺序分开。
#define SOCKET_PRIORITY_MIN_DELAY 6

class Timer;

class AuthClient;
class AuthServer;

#ifdef UNIT_TESTS_BUILT

struct Interceptor {
  std::mutex lock;
  std::condition_variable cond_var;

  enum ACTION : uint32_t {
    CONTINUE = 0,
    FAIL,
    STOP
  };

  enum STEP {
    START_CLIENT_BANNER_EXCHANGE = 1,
    START_SERVER_BANNER_EXCHANGE,
    BANNER_EXCHANGE_BANNER_CONNECTING,
    BANNER_EXCHANGE,
    HANDLE_PEER_BANNER_BANNER_CONNECTING,
    HANDLE_PEER_BANNER,
    HANDLE_PEER_BANNER_PAYLOAD_HELLO_CONNECTING,
    HANDLE_PEER_BANNER_PAYLOAD,
    SEND_AUTH_REQUEST,
    HANDLE_AUTH_REQUEST_ACCEPTING_SIGN,
    SEND_CLIENT_IDENTITY,
    SEND_SERVER_IDENTITY,
    SEND_RECONNECT,
    SEND_RECONNECT_OK,
    READY,
    HANDLE_MESSAGE,
    READ_MESSAGE_COMPLETE,
    SESSION_RETRY,
    SEND_COMPRESSION_REQUEST,
    HANDLE_COMPRESSION_REQUEST
  };

  virtual ~Interceptor() {}
  virtual ACTION intercept(Connection *conn, uint32_t step) = 0;
};

#endif

// 消息端点负责选择连接和分派接收事件，传输状态机由具体连接持有。
class Messenger: public md_config_obs_t {
public:
  // 声明本端点直接观察的配置项。
  std::vector<std::string> get_tracked_keys() const noexcept final;
  // 按变更键刷新关闭时限，供连接定时器查询。
  void handle_conf_change(const ConfigProxy& conf, const std::set<std::string>& changed) override;

private:
  // 将处理器和注册时指定的顺序放在一起，供两条分派路径排序。
  struct PriorityDispatcher {
    // 沿用处理器接口的优先级类型。
    using priority_t = Dispatcher::priority_t;
    // 数值较小的注册项先获得处理机会。
    priority_t priority;
    // 这里只借用处理器，调用方须保证分派期间对象仍然有效。
    Dispatcher* dispatcher;

    // 相同优先级视为等价，具体先后由头插或尾插决定。
    bool operator<(const PriorityDispatcher& other) const {
      return priority < other.priority;
    }
  };
  // 普通路径遍历全部注册项，包括支持快速分派的处理器。
  std::vector<PriorityDispatcher> dispatchers;
  // 只保存声明支持快速分派的候选项，每条消息还要单独询问。
  std::vector<PriorityDispatcher> fast_dispatchers;

  // 跟踪端点随公布地址更新，只记录地址向量首项的主机和端口。
  ZTracer::Endpoint trace_endpoint;

  // 在相同优先级的第一项之前插入，仍排在更小优先级值之后。
  static void insert_head(std::vector<PriorityDispatcher>& v,
                          PriorityDispatcher d)
  {
    v.insert(std::lower_bound(v.begin(), v.end(), d), d);
  }
  // 越过所有同优先级项再插入，保留该组已有的调用次序。
  static void insert_tail(std::vector<PriorityDispatcher>& v,
                          PriorityDispatcher d)
  {
    v.insert(std::upper_bound(v.begin(), v.end(), d), d);
  }

protected:
  // 将本端地址转换为跟踪所需的数字主机地址和端口。
  void set_endpoint_addr(const entity_addr_t& a,
                         const entity_name_t &name);

protected:
  /// the "name" of the local daemon. eg client.99
  // 逻辑身份由实体类型和编号组成，可在客户端获分配编号后更新。
  entity_name_t my_name;

  /// my addr
  // 更新时追加新版本，旧地址引用在历史容器存活期间仍指向原版本。
  safe_item_history<entity_addrvec_t> my_addrs;

  // 异步连接用此值补齐优先级为零的外发消息。
  int default_send_priority;
  /// std::set to true once the Messenger has started, and std::set to false on shutdown
  // 标识端点的启动周期，不能据此判断某个对端是否已握手。
  bool started;
  // 实例标记初始为零，由访问接口独立维护。
  uint32_t magic;
  // 套接字优先级初始为负一，供网络实现设置套接字选项。
  int socket_priority;

public:
  // 主动连接握手时借用的认证客户端，初始未安装。
  AuthClient *auth_client = 0;
  // 接受连接时借用的认证服务端，与主动认证接口独立设置。
  AuthServer *auth_server = 0;

#ifdef UNIT_TESTS_BUILT
  Interceptor *interceptor = nullptr;
#endif

  /**
   *  The CephContext this Messenger uses. Many other components initialize themselves
   *  from this value.
   */
  // 上下文提供配置和观察者注册入口，必须活到端点注销之后。
  CephContext *cct;
  // 构造时组合的消息软件校验标志，数据与头部可独立启用。
  int crcflags;

  // 将通用连接策略绑定到本实现使用的限流器类型。
  using Policy = ceph::net::Policy<Throttle>;

public:
  // allow unauthenticated connections.  This is needed for
  // compatibility with pre-nautilus OSDs, which do not authenticate
  // the heartbeat sessions.
  // 默认要求授权凭据，兼容旧心跳会话时可由调用者放宽。
  bool require_authorizer = true;

protected:
  // for authentication
  // 保存本端认证配置，和实际执行认证的回调对象分开。
  AuthRegistry auth_registry;

public:
  /**
   * Messenger constructor. Call this from your implementation.
   * Messenger users should construct full implementations directly,
   * or use the create() function.
   */
  // 供具体传输实现初始化身份、配置和握手所需的注册表。
  Messenger(CephContext *cct_, entity_name_t w);
  // 经基类指针析构时也要撤销配置订阅。
  virtual ~Messenger();

  /**
   * create a new messenger
   *
   * Create a new messenger instance, with whatever implementation is
   * available or specified via the configuration in cct.
   *
   * @param cct context
   * @param type name of messenger type
   * @param name entity name to register
   * @param lname logical name of the messenger in this process (e.g., "client")
   * @param nonce nonce value to uniquely identify this instance on the current host
   */
  // 传输类型决定具体实现，无法识别时返回空指针，成功时由调用者管理对象。
  static Messenger *create(CephContext *cct,
                           const std::string &type,
                           entity_name_t name,
			   std::string lname,
                           uint64_t nonce);

  // 为本次端点实例生成随机标识，独立于实体编号。
  static uint64_t get_random_nonce();

  /**
   * create a new messenger
   *
   * Create a new messenger instance.
   * Same as the above, but a slightly simpler interface for clients:
   * - Generate a random nonce
   * - get the messenger type from cct
   * - use the client entity_type
   *
   * @param cct context
   * @param lname logical name of the messenger in this process (e.g., "client")
   */
  // 使用公共网络配置创建尚未分配编号的客户端端点。
  static Messenger *create_client_messenger(CephContext *cct, std::string lname);

  /**
   * @defgroup Accessors
   * @{
   */
  // 取本端角色，和按对端类型查找的策略键区分。
  int get_mytype() const { return my_name.type(); }

  /**
   * Retrieve the Messenger's name
   *
   * @return A const reference to the name this Messenger
   * currently believes to be its own.
   */
  // 返回本端身份的引用，后续修改名称会反映在同一对象上。
  const entity_name_t& get_myname() { return my_name; }

  /**
   * Retrieve the Messenger's address.
   *
   * @return A const reference to the address this Messenger
   * currently believes to be its own.
   */
  // 取得当前公布地址版本，已有引用不会自动切换到新版。
  const entity_addrvec_t& get_myaddrs() {
    return *my_addrs;
  }

  /**
   * get legacy addr for myself, suitable for protocol v1
   *
   * Note that myaddrs might be a proper addrvec with v1 in it, or it might be an
   * ANY addr (if i am a pure client).
   */
  // 为旧协议生成单地址视图，必要时会改写返回副本的协议标签。
  entity_addr_t get_myaddr_legacy() {
    return my_addrs->as_legacy_addr();
  }

  // 关闭中的异步连接用此毫秒时限判断是否转入故障处理。
  auto get_shutdown_timeout() const {
    return shutdown_timeout;
  }

  /**
   * std::set messenger's instance
   */
  // 读取端点上的实例标记，不查询连接序号。
  uint32_t get_magic() { return magic; }
  // 只改本对象的标记，不更新地址中的实例标识。
  void set_magic(int _magic) { magic = _magic; }

  // 保存主动认证接口指针，不接管对象的销毁。
  void set_auth_client(AuthClient *ac) {
    auth_client = ac;
  }
  // 安装接受端认证接口，供后续入站握手使用。
  void set_auth_server(AuthServer *as) {
    auth_server = as;
  }

  // for compression
  // 二代协议握手时从这里取得本端模式和候选算法。
  CompressorRegistry comp_registry;

protected:
  /**
   * std::set messenger's address
   */
  // 发布整组本端地址，再同步跟踪信息。
  virtual void set_myaddrs(const entity_addrvec_t& a) {
    // 先保存新的地址版本，避免改写仍被读者引用的旧值。
    my_addrs = a;
    // 多个协议地址只取首项，空向量由首项接口返回空地址。
    set_endpoint_addr(a.front(), my_name);
  }
public:
  /**
   * @return the zipkin trace endpoint
   */
  // 返回成员地址，跟踪使用方不能让该指针活得比端点更久。
  const ZTracer::Endpoint* get_trace_endpoint() const {
    return &trace_endpoint;
  }

  /**
   * set the name of the local entity. The name is reported to others and
   * can be changed while the system is running, but doing so at incorrect
   * times may have bad results.
   *
   * @param m The name to std::set.
   */
  // 替换对外报告的身份，不会在此重建已有连接。
  void set_myname(const entity_name_t& m) { my_name = m; }

  /**
   * set the unknown address components for this Messenger.
   * This is useful if the Messenger doesn't know its full address just by
   * binding, but another Messenger on the same interface has already learned
   * its full address. This function does not fill in known address elements,
   * cause a rebind, or do anything of that sort.
   *
   * @param addr The address to use as a template.
   */
  // 异步实现用同地址族的模板补空白地址，保留原端口、类型和实例标识，匹配并替换时返回真。
  virtual bool set_addr_unknowns(const entity_addrvec_t &addrs) = 0;

  /// Get the default send priority.
  // 供发送路径在消息未指定优先级时查询。
  int get_default_send_priority() { return default_send_priority; }
  /**
   * Get the number of Messages which the Messenger has received
   * but not yet dispatched.
   */
  // 统计等待分派的队列长度，不包含业务层已接手的工作。
  virtual int get_dispatch_queue_len() const = 0;

  /**
   * Get age of oldest undelivered message
   * (0 if the queue is empty)
   */
  // 按给定当前时间计算最早待分派消息的等待秒数，空队列返回零。
  virtual double get_dispatch_queue_max_age(utime_t now) const = 0;

  /**
   * @} // Accessors
   */

  /**
   * @defgroup Configuration
   * @{
   */
  /**
   * set the cluster protocol in use by this daemon.
   * This is an init-time function and cannot be called after calling
   * start() or bind().
   *
   * @param p The cluster protocol to use. Defined externally.
   */
  // 在绑定和启动前设置集群协议号，异步实现会检查这两个前提。
  virtual void set_cluster_protocol(int p) = 0;
  /**
   * set a policy which is applied to all peers who do not have a type-specific
   * Policy.
   * This is an init-time function and cannot be called after calling
   * start() or bind().
   *
   * @param p The Policy to apply.
   */
  // 初始化时设置没有专用策略的对端共用的规则。
  virtual void set_default_policy(Policy p) = 0;
  /**
   * set a policy which is applied to all peers of the given type.
   * This is an init-time function and cannot be called after calling
   * start() or bind().
   *
   * @param type The peer type this policy applies to.
   * @param p The policy to apply.
   */
  // 按对端角色整体覆盖策略，后续取策略的连接才会拿到新副本。
  virtual void set_policy(int type, Policy p) = 0;
  /**
   * set the Policy associated with a type of peer.
   *
   * This can be called either on initial setup, or after connections
   * are already established.  However, the policies for existing
   * connections will not be affected; the new policy will only apply
   * to future connections.
   *
   * @param t The peer type to get the default policy for.
   * @return A const Policy reference.
   */
  // 返回指定角色的生效策略副本，未匹配时使用默认项。
  virtual Policy get_policy(int t) = 0;
  /**
   * Get the default Policy
   *
   * @return A const Policy reference.
   */
  // 直接复制默认策略，不执行角色查找。
  virtual Policy get_default_policy() = 0;
  /**
   * set Throttlers applied to all Messages from the given type of peer
   *
   * This is an init-time function and cannot be called after calling
   * start() or bind().
   *
   * @param type The peer type the Throttlers will apply to.
   * @param bytes The Throttle for the number of bytes carried by the message
   * @param msgs The Throttle for the number of messages for this @p type
   * @note The Messenger does not take ownership of the Throttle pointers, but
   * you must not destroy them before you destroy the Messenger.
   */
  // 借用字节和条数限流器，简单策略实现对未配置角色会修改默认项。
  virtual void set_policy_throttlers(int type, Throttle *bytes, Throttle *msgs=NULL) = 0;
  /**
   * set the maximum size of the dispatch queue throttle
   *
   * This is an init-time function and must be called *before* calling
   * start().
   */
  // 设置分派队列的字节额度，异步实现覆盖此空操作并更新限流器。
  virtual void set_dispatch_throttle_size(uint64_t size) {}
  /**
   * set the default send priority
   *
   * This is an init-time function and must be called *before* calling
   * start().
   *
   * @param p The cluster protocol to use. Defined externally.
   */
  // 设置外发消息的兜底优先级，不改变处理器的注册顺序。
  void set_default_send_priority(int p) {
    // 启动后禁止再从这里更改缺省优先级。
    ceph_assert(!started);
    default_send_priority = p;
  }
  /**
   * set the priority(SO_PRIORITY) for all packets to be sent on this socket.
   *
   * Linux uses this value to order the networking queues: packets with a higher
   * priority may be processed first depending on the selected device queueing
   * discipline.
   *
   * @param prio The priority. Setting a priority outside the range 0 to 6
   * requires the CAP_NET_ADMIN capability.
   */
  // 保存网络层发包优先级，供创建套接字时读取。
  void set_socket_priority(int prio) {
    socket_priority = prio;
  }
  /**
   * Get the socket priority
   *
   * @return the socket priority
   */
  // 把当前配置交给网络实现，不查询内核实际排队情况。
  int get_socket_priority() {
    return socket_priority;
  }
  /**
   * Add a new Dispatcher to the front of the list. If you add
   * a Dispatcher which is already included, it will get a duplicate
   * entry. This will reduce efficiency but not break anything.
   *
   * @param d The Dispatcher to insert into the list.
   */
  // 在同优先级组头部注册处理器，重复传入同一对象仍会新增一项。
  void add_dispatcher_head(Dispatcher *d, PriorityDispatcher::priority_t priority=Dispatcher::PRIORITY_DEFAULT) {
    // 在插入前记录是否为首个处理器，只有这一次需要启动接收分派。
    bool first = dispatchers.empty();
    const PriorityDispatcher entry{priority, d};
    // 所有处理器都要进入普通分派链。
    insert_head(dispatchers, entry);
    // 只有声明能快速处理某类消息的对象才进入快速候选链。
    if (d->ms_can_fast_dispatch_any()) {
      insert_head(fast_dispatchers, entry);
    }
    // 两条链都更新后才通知实现，异步端可在此启动监听处理器和分派队列。
    if (first)
      ready();
  }
  /**
   * Add a new Dispatcher to the end of the list. If you add
   * a Dispatcher which is already included, it will get a duplicate
   * entry. This will reduce efficiency but not break anything.
   *
   * @param d The Dispatcher to insert into the list.
   */
  // 在同优先级组末尾注册，让已有同级处理器先尝试接手。
  void add_dispatcher_tail(Dispatcher *d, PriorityDispatcher::priority_t priority=Dispatcher::PRIORITY_DEFAULT) {
    // 以普通链是否为空判断首次注册，快速链可能一直为空。
    bool first = dispatchers.empty();
    const PriorityDispatcher entry{priority, d};
    // 保持普通链按优先级有序，同级沿用注册先后顺序。
    insert_tail(dispatchers, entry);
    // 支持快速分派时也按同样的尾插规则登记。
    if (d->ms_can_fast_dispatch_any()) {
      insert_tail(fast_dispatchers, entry);
    }
    // 首次注册即使没有快速处理器也要启动普通分派。
    if (first)
      ready();
  }
  /**
   * Bind the Messenger to a specific address. If bind_addr
   * is not completely filled in the system will use the
   * valid portions and cycle through the unset ones (eg, the port)
   * in an unspecified order.
   *
   * @param bind_addr The address to bind to.
   * @patam public_addrs The addresses to announce over the network
   * @return 0 on success, or -1 on error, or -errno if
   * we can be more specific about the failure.
   */
  // 本地绑定地址与可选的对外公布地址分开传递，失败返回负值。
  virtual int bind(const entity_addr_t& bind_addr,
		   std::optional<entity_addrvec_t> public_addrs=std::nullopt) = 0;

  // 多地址实现可以覆盖此入口，基类只转交显式旧协议地址。
  virtual int bindv(const entity_addrvec_t& bind_addrs,
                    std::optional<entity_addrvec_t> public_addrs=std::nullopt);

  /**
   * This function performs a full restart of the Messenger component,
   * whatever that means.  Other entities who connect to this
   * Messenger post-rebind() should perceive it as a new entity which
   * they have not previously contacted, and it MUST bind to a
   * different address than it did previously.
   *
   * @param avoid_ports Additional port to avoid binding to.
   */
  // 更换监听地址时可额外避开指定端口，基类返回不支持。
  virtual int rebind(const std::set<int>& avoid_ports) { return -EOPNOTSUPP; }
  /**
   * Bind the 'client' Messenger to a specific address.Messenger will bind
   * the address before connect to others when option ms_bind_before_connect
   * is true.
   * @param bind_addr The address to bind to.
   * @return 0 on success, or -1 on error, or -errno if
   * we can be more specific about the failure.
   */
  // 异步客户端启用连接前绑定时才记录源地址，关闭该选项时也可返回零。
  virtual int client_bind(const entity_addr_t& bind_addr) = 0;

  /**
   * reset the 'client' Messenger. Mark all the existing Connections down
   * and update 'nonce'.
   */
  // 客户端重置会停用旧连接并更新实例标识，使后续连接使用新身份。
  virtual int client_reset() = 0;


  // 异步端未绑定或本地含二代地址时允许二代协议，否则会从目标中滤掉二代地址。
  virtual bool should_use_msgr2() {
    return false;
  }

  /**
   * @} // Configuration
   */

  /**
   * @defgroup Startup/Shutdown
   * @{
   */
  /**
   * Perform any resource allocation, thread startup, etc
   * that is required before attempting to connect to other
   * Messengers or transmit messages.
   * Once this function completes, started shall be set to true.
   *
   * @return 0 on success; -errno on failure.
   */
  // 基类只记录启动状态，具体资源准备由派生类负责。
  virtual int start() { started = true; return 0; }

  // shutdown
  /**
   * Block until the Messenger has finished shutting down (according
   * to the shutdown() function).
   * It is valid to call this after calling shutdown(), but it must
   * be called before deleting the Messenger.
   */
  // 析构前等待停机收尾，异步实现还需等待分派线程退出并清理连接。
  virtual void wait() = 0;
  /**
   * Initiate a shutdown of the Messenger.
   *
   * @return 0 on success, -errno otherwise.
   */
  // 请求停机与等待清理完成分属两个入口，基类只清除启动标志。
  virtual int shutdown() { started = false; return 0; }
  /**
   * @} // Startup/Shutdown
   */

  virtual void dump(
      Formatter* f, std::function<bool(const std::string&)> filter =
                        [](const std::string&) { return true; }) const = 0;

  /**
   * @defgroup Messaging
   * @{
   */
  /**
   * Queue the given Message for the given entity.
   * Success in this function does not guarantee Message delivery, only
   * success in queueing the Message. Other guarantees may be provided based
   * on the Connection policy associated with the dest.
   *
   * @param m The Message to send. The Messenger consumes a single reference
   * when you pass it in.
   * @param dest The entity to send the Message to.
   *
   * DEPRECATED: please do not use this interface for any new code;
   * use the Connection* variant.
   *
   * @return 0 on success, or -errno on failure.
   */
  // 旧接口消费一份消息引用，异步实现遇空目标会释放引用并返回负的参数错误码。
  virtual int send_to(
    // 消息交给连接后，异步实现不转发连接的发送错误，返回零也不能推断已入队。
    Message *m,
    int type,
    const entity_addrvec_t& addr) = 0;
  // 按监视器角色提交消息，返回值不代表监视器已经答复。
  int send_to_mon(
    Message *m, const entity_addrvec_t& addrs) {
    return send_to(m, CEPH_ENTITY_TYPE_MON, addrs);
  }
  // 指定元数据服务器角色，沿用通用发送接口的引用转移约定。
  int send_to_mds(
    Message *m, const entity_addrvec_t& addrs) {
    return send_to(m, CEPH_ENTITY_TYPE_MDS, addrs);
  }

  /**
   * @} // Messaging
   */
  /**
   * @defgroup Connection Management
   * @{
   */
  /**
   * Get the Connection object associated with a given entity. If a
   * Connection does not exist, create one and establish a logical connection.
   * The caller owns a reference when this returns. Call ->put() when you're
   * done!
   *
   * @param dest The entity to get a connection for.
   */
  // 返回可持有的逻辑连接引用，握手可能仍在进行，调用者可先提交消息。
  virtual ConnectionRef connect_to(
    // 异步实现按目标地址查找连接，对端类型用于选择新连接的策略。
    int type, const entity_addrvec_t& dest,
    // 前一开关跳过远端连接复用，后一开关跳过更早进行的本地回环判断。
    bool anon=false, bool not_local_dest=false) = 0;
  // 将监视器角色和两个连接选择开关一并传给具体实现。
  ConnectionRef connect_to_mon(const entity_addrvec_t& dest,
      bool anon=false, bool not_local_dest=false) {
	return connect_to(CEPH_ENTITY_TYPE_MON, dest, anon, not_local_dest);
  }
  // 元数据会话按元数据服务器类型取得连接。
  ConnectionRef connect_to_mds(const entity_addrvec_t& dest,
      bool anon=false, bool not_local_dest=false) {
	return connect_to(CEPH_ENTITY_TYPE_MDS, dest, anon, not_local_dest);
  }
  // 对象请求端用存储守护进程的地址向量取得连接，再单独发送操作。
  ConnectionRef connect_to_osd(const entity_addrvec_t& dest,
      bool anon=false, bool not_local_dest=false) {
	return connect_to(CEPH_ENTITY_TYPE_OSD, dest, anon, not_local_dest);
  }
  // 管理服务连接沿用通用的匿名和回环选择规则。
  ConnectionRef connect_to_mgr(const entity_addrvec_t& dest,
      bool anon=false, bool not_local_dest=false) {
	return connect_to(CEPH_ENTITY_TYPE_MGR, dest, anon, not_local_dest);
  }

  /**
   * Get the Connection object associated with ourselves.
   */
  // 本地目标可直接进入本地投递路径，无需网络握手。
  virtual ConnectionRef get_loopback_connection() = 0;
  /**
   * Mark down a Connection to a remote.
   *
   * This will cause us to discard our outgoing queue for them, and if
   * reset detection is enabled in the policy and the endpoint tries
   * to reconnect they will discard their queue when we inform them of
   * the session reset.
   *
   * If there is no Connection to the given dest, it is a no-op.
   *
   * This generates a RESET notification to the Dispatcher.
   *
   * DEPRECATED: please do not use this interface for any new code;
   * use the Connection* variant.
   *
   * @param a The address to mark down.
   */
  // 主动停用指定地址的连接，待发队列不能再作为业务完成依据。
  virtual void mark_down(const entity_addr_t& a) = 0;
  // 仅支持单地址的实现按旧协议地址查找要停用的连接。
  virtual void mark_down_addrs(const entity_addrvec_t& a) {
    mark_down(a.legacy_addr());
  }
  /**
   * Mark all the existing Connections down. This is equivalent
   * to iterating over all Connections and calling mark_down()
   * on each.
   *
   * This will generate a RESET event for each closed connections.
   */
  // 批量停用已有连接，客户端更换实例标识前也会调用此入口。
  virtual void mark_down_all() = 0;
  /**
   * @} // Connection Management
   */
protected:
  /**
   * @defgroup Subclass Interfacing
   * @{
   */
  /**
   * A courtesy function for Messenger implementations which
   * will be called when we receive our first Dispatcher.
   */
  // 首个处理器登记完成后触发，异步实现会补做延迟绑定并启动分派。
  virtual void ready() { }
  /**
   * @} // Subclass Interfacing
   */
public:
// 在需要屏蔽管道信号的平台，下面的辅助类型保存线程原有的信号掩码。
#ifdef CEPH_USE_SIGPIPE_BLOCKER
  /**
   * We need to disable SIGPIPE on all platforms, and if they
   * don't give us a better mechanism (read: are on Solaris) that
   * means blocking the signal whenever we do a send or sendmsg...
   * That means any implementations must invoke MSGR_SIGPIPE_STOPPER in-scope
   * whenever doing so. On most systems that's blank, but on systems where
   * it's needed we construct an RAII object to plug and un-plug the SIGPIPE.
   * See http://www.microhowto.info/howto/ignore_sigpipe_without_affecting_other_threads_in_a_process.html
   */
  struct sigpipe_stopper {
    bool blocked;
    sigset_t existing_mask;
    sigset_t pipe_mask;
    sigpipe_stopper() {
      sigemptyset(&pipe_mask);
      sigaddset(&pipe_mask, SIGPIPE);
      sigset_t signals;
      sigemptyset(&signals);
      sigpending(&signals);
      if (sigismember(&signals, SIGPIPE)) {
	blocked = false;
      } else {
	blocked = true;
	int r = pthread_sigmask(SIG_BLOCK, &pipe_mask, &existing_mask);
	ceph_assert(r == 0);
      }
    }
    ~sigpipe_stopper() {
      if (blocked) {
	struct timespec nowait{0};
	int r = sigtimedwait(&pipe_mask, 0, &nowait);
	ceph_assert(r == EAGAIN || r == 0);
	r = pthread_sigmask(SIG_SETMASK, &existing_mask, 0);
	ceph_assert(r == 0);
      }
    }
  };
#  define MSGR_SIGPIPE_STOPPER Messenger::sigpipe_stopper stopper();
#else
#  define MSGR_SIGPIPE_STOPPER
#endif
  /**
   * @defgroup Dispatcher Interfacing
   * @{
   */
  /**
   * Determine whether a message can be fast-dispatched. We will
   * query each Dispatcher in sequence to determine if they are
   * capable of handling a particular message via "fast dispatch".
   *
   * @param m The Message we are testing.
   */
  // 接收时探测快速处理能力，二代发送端也用此判断选择能否提前编码。
  bool ms_can_fast_dispatch(const Message& m) {
    // 按注册顺序询问快速候选，遇到首个匹配项即可结束。
    for ([[maybe_unused]] const auto& [priority, dispatcher] : fast_dispatchers) {
      if (dispatcher->ms_can_fast_dispatch2(m)) {
        return true;
      }
    }
    // 全部拒绝时接收路径可转入普通分派队列。
    return false;
  }

  /**
   * Deliver a single Message via "fast dispatch".
   *
   * @param m The Message we are fast dispatching.
   * If none of our Dispatchers can handle it, ceph_abort().
   */
  // 二代接收路径释放连接锁后调用快速分派，重新取锁时还要复查协议状态。
  void ms_fast_dispatch(const ceph::ref_t<Message> &m) {
    // 记录开始分派的时间，与网络接收时间分开。
    m->set_dispatch_stamp(ceph_clock_now());
    for ([[maybe_unused]] const auto& [priority, dispatcher] : fast_dispatchers) {
      // 再次逐条判断，探测阶段没有保存处理器指针。
      if (dispatcher->ms_can_fast_dispatch2(*m)) {
        // 只交给首个匹配者，回调返回后不再向其他候选投递。
        dispatcher->ms_fast_dispatch2(m);
        // 回调可以把工作转交会话队列，此处返回只表示已完成本次移交。
        return;
      }
    }
    // 已进入快速路径却无人匹配属于契约被破坏，不能静默丢弃消息。
    ceph_abort();
  }
  // 裸指针入口接管调用者已有的一份引用，包装时不再增加计数。
  void ms_fast_dispatch(Message *m) {
    return ms_fast_dispatch(ceph::ref_t<Message>(m, false)); /* consume ref */
  }
  /**
   *
   */
  // 接收端在选择快速或排队路径前先让所有快速处理器预处理。
  void ms_fast_preprocess(const ceph::ref_t<Message> &m) {
    for ([[maybe_unused]] const auto& [priority, dispatcher] : fast_dispatchers) {
      // 此处没有首个命中即停的规则，预处理本身不决定消息归属。
      dispatcher->ms_fast_preprocess2(m);
    }
  }
  /**
   *  Deliver a single Message. Send it to each Dispatcher
   *  in sequence until one of them handles it.
   *  If none of our Dispatchers can handle it, ceph_abort().
   *
   *  @param m The Message to deliver.
   */
  // 普通分派按顺序询问处理器，区分接手、知悉和未处理。
  void ms_deliver_dispatch(const ceph::ref_t<Message> &m) {
    // 在出队后记录分派时刻，排队耗时与回调耗时由此分开。
    m->set_dispatch_stamp(ceph_clock_now());
    // 只记录本地处理器是否知悉消息，与协议序号确认无关。
    bool acked = false;
    for ([[maybe_unused]] const auto& [priority, dispatcher] : dispatchers) {
      // 将旧式布尔返回值归一为已处理或未处理，保留显式的知悉状态。
      auto r = Dispatcher::fold_dispatch_result(dispatcher->ms_dispatch2(m));
      // 已有处理器接手时立即结束，后续处理器不会再收到这条消息。
      if (std::holds_alternative<Dispatcher::HANDLED>(r)) {
        return;
      // 仅表示知悉时继续寻找愿意接手的处理器。
      } else if (std::holds_alternative<Dispatcher::ACKNOWLEDGED>(r)) {
        acked = true;
      }
    }
    // 没有处理器接手但至少一个表示知悉时，也跳过未处理告警。
    if (acked)
      return;
    lsubdout(cct, ms, 0) << "ms_deliver_dispatch: unhandled message " << m << " " << *m << " from "
			 << m->get_source_inst() << dendl;
    // 只有全链都未认领才根据配置决定是否触发断言。
    ceph_assert(!cct->_conf->ms_die_on_unhandled_msg);
  }
  /**
   * Notify each Dispatcher of a new Connection. Call
   * this function whenever a new Connection is initiated or
   * reconnects.
   *
   * @param con Pointer to the new Connection.
   */
  // 主动连接建立或恢复后，普通连接事件通过队列通知所有注册者。
  void ms_deliver_handle_connect(Connection *con) {
    for ([[maybe_unused]] const auto& [priority, dispatcher] : dispatchers) {
      dispatcher->ms_handle_connect(con);
    }
  }

  /**
   * Notify each fast Dispatcher of a new Connection. Call
   * this function whenever a new Connection is initiated or
   * reconnects.
   *
   * @param con Pointer to the new Connection.
   */
  // 二代主动端先排入普通连接事件，再直接通知快速处理器，之后才调用协议就绪入口。
  void ms_deliver_handle_fast_connect(Connection *con) {
    for ([[maybe_unused]] const auto& [priority, dispatcher] : fast_dispatchers) {
      dispatcher->ms_handle_fast_connect(con);
    }
  }

  /**
   * Notify each Dispatcher of a new incoming Connection. Call
   * this function whenever a new Connection is accepted.
   *
   * @param con Pointer to the new Connection.
   */
  // 对端来连被接受后，将接受事件广播给全部普通链成员。
  void ms_deliver_handle_accept(Connection *con) {
    for ([[maybe_unused]] const auto& [priority, dispatcher] : dispatchers) {
      dispatcher->ms_handle_accept(con);
    }
  }

  /**
   * Notify each fast Dispatcher of a new incoming Connection. Call
   * this function whenever a new Connection is accepted.
   *
   * @param con Pointer to the new Connection.
   */
  // 接受端在协议路径直接通知快速候选，不逐条探测消息类型。
  void ms_deliver_handle_fast_accept(Connection *con) {
    // 按快速链顺序广播，普通接受事件已在二代协议路径另行排队。
    for ([[maybe_unused]] const auto& [priority, dispatcher] : fast_dispatchers) {
      dispatcher->ms_handle_fast_accept(con);
    }
  }

  /**
   * Notify each Dispatcher of a Connection which may have lost
   * Messages. Call this function whenever you detect that a lossy Connection
   * has been disconnected.
   *
   * @param con Pointer to the broken Connection.
   */
  // 连接重置可能伴随消息丢失，让上层按顺序尝试恢复。
  void ms_deliver_handle_reset(Connection *con) {
    for ([[maybe_unused]] const auto& [priority, dispatcher] : dispatchers) {
      // 首个返回真的处理器接管重置事件，其余处理器不再收到通知。
      if (dispatcher->ms_handle_reset(con)) {
        return;
      }
    }
  }
  /**
   * Notify each Dispatcher of a Connection which has been "forgotten" about
   * by the remote end, implying that messages have probably been lost.
   * Call this function whenever you detect a reset.
   *
   * @param con Pointer to the broken Connection.
   */
  // 对端已遗忘会话时广播远端重置，所有注册者都有机会清理旧状态。
  void ms_deliver_handle_remote_reset(Connection *con) {
    for ([[maybe_unused]] const auto& [priority, dispatcher] : dispatchers) {
      dispatcher->ms_handle_remote_reset(con);
    }
  }

  /**
   * Notify each Dispatcher of a Connection for which reconnection
   * attempts are being refused. Call this function whenever you
   * detect that a lossy Connection has been disconnected and it's
   * impossible to reconnect.
   *
   * @param con Pointer to the broken Connection.
   */
  // 连接尝试遭拒时按注册顺序寻找负责处理的上层。
  void ms_deliver_handle_refused(Connection *con) {
    for ([[maybe_unused]] const auto& [priority, dispatcher] : dispatchers) {
      // 返回真只终止本次拒绝事件的传播，不表示重连成功。
      if (dispatcher->ms_handle_refused(con)) {
        return;
      }
    }
  }

  // 调整是否要求授权凭据，不在这里发起认证。
  void set_require_authorizer(bool b) {
    require_authorizer = b;
  }

  /**
   * @} // Dispatcher Interfacing
   */

private:
  // 连接进入关闭状态后使用的毫秒时限，区别于建连超时。
  std::chrono::milliseconds shutdown_timeout;
};



#endif
