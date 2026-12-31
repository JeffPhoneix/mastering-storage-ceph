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
#ifndef CEPH_MONCLIENT_H
#define CEPH_MONCLIENT_H

#include <functional>
#include <list>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include <boost/asio/append.hpp>
#include <boost/asio/consign.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/any_completion_handler.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/post.hpp>

#include "msg/Dispatcher.h"

#include "MonMap.h"
#include "MonSub.h"

#include "common/admin_socket.h"
#include "common/debug.h"
#include "common/strtol.h" // for strict_strtoll()
#include "common/Timer.h"
#include "common/config.h"
#include "messages/MMonGetVersion.h"

#include "auth/AuthClient.h"
#include "auth/AuthServer.h"

class Messenger;
class MMonMap;
class MConfig;
class MMonGetVersionReply;
class MMonCommandAck;
class LogClient;
class AuthClientHandler;
class AuthRegistry;
class KeyRing;
class RotatingKeyRing;

// 每条候选连接独立推进认证，选中后再把认证器交给客户端。
class MonConnection {
public:
  // 借用认证注册表和所属对象的锁，连接引用随本对象保存。
  MonConnection(CephContext *cct,
		ConnectionRef conn,
		uint64_t global_id,
		AuthRegistry *auth_registry,
                ceph::mutex& m);
  // 析构时关闭仍由本对象持有的连接。
  ~MonConnection();
  // 选出主会话时移动连接，禁止复制或覆盖另一条在用连接。
  MonConnection(MonConnection&& rhs) = default;
  MonConnection& operator=(MonConnection&&) = delete;
  MonConnection(const MonConnection& rhs) = delete;
  MonConnection& operator=(const MonConnection&) = delete;
  // 旧协议先协商再处理应答，返回负的 EAGAIN 表示仍在握手。
  int handle_auth(MAuthReply *m,
		  const EntityName& entity_name,
		  uint32_t want_keys,
		  RotatingKeyRing* keyring);
  // 处理已选协议的应答，也用于主会话续票。
  int authenticate(MAuthReply *m);
  // 按连接协议启动握手，旧协议在首包附带本地映射版本。
  void start(epoch_t epoch,
             const EntityName& entity_name);
  // 仅认证状态进入已建会话时返回真。
  bool have_session() const;
  // 读取这条连接被分配的身份编号。
  uint64_t get_global_id() const {
    return global_id;
  }
  // 按值返回引用，使调用者可在操作期间持有底层连接。
  ConnectionRef get_con() {
    return con;
  }
  // 返回所有权槽位，允许主会话移走或临时换回认证器。
  std::unique_ptr<AuthClientHandler>& get_auth() {
    return auth;
  }

  // 为新版握手填入认证方法、连接模式和首包。
  int get_auth_request(
    uint32_t *method,
    std::vector<uint32_t> *preferred_modes,
    ceph::buffer::list *out,
    const EntityName& entity_name,
    uint32_t want_keys,
    RotatingKeyRing* keyring);
  // 消费中间应答并把下一轮请求交回传输层。
  int handle_auth_reply_more(
    AuthConnectionMeta *auth_meta,
    const ceph::buffer::list& bl,
    ceph::buffer::list *reply);
  // 处理最终应答，把协商结果存入该连接的认证元数据。
  int handle_auth_done(
    AuthConnectionMeta *auth_meta,
    uint64_t global_id,
    const ceph::buffer::list& bl,
    CryptoKey *session_key,
    std::string *connection_secret);
  // 从对端允许的方法中选择本地顺序靠后的下一项。
  int handle_auth_bad_method(
    uint32_t old_auth_method,
    int result,
    const std::vector<uint32_t>& allowed_methods,
    const std::vector<uint32_t>& allowed_modes);

  // 按连接实例匹配，地址相同的重连也要分开。
  bool is_con(Connection *c) const {
    return con.get() == c;
  }
  // 暂存一条定向命令，留给该连接的认证回调发送。
  void queue_command(Message *m) {
    pending_tell_command = m;
  }

private:
  // 根据旧协议首个应答选择认证器并传播协商错误。
  int _negotiate(MAuthReply *m,
		 const EntityName& entity_name,
		 uint32_t want_keys,
		 RotatingKeyRing* keyring);
  // 复用同协议认证器或为新协议初始化身份与票据需求。
  int _init_auth(uint32_t method,
		 const EntityName& entity_name,
		 uint32_t want_keys,
		 RotatingKeyRing* keyring,
		 bool msgr2);

private:
  // 借用所属客户端的进程上下文。
  CephContext *cct;
  // 将旧协议独有的协商阶段与两种协议共用的认证阶段分开。
  enum class State {
    // 尚未启动连接握手。
    NONE,
    // 等待监视器从首包列表中选择协议。
    NEGOTIATING,       // v1 only
    // 等待协议应答，可能还需多轮交互。
    AUTHENTICATING,    // v1 and v2
    // 此连接已通过认证，仍需由客户端选为主会话。
    HAVE_SESSION,
  };
  // 新候选从未启动状态开始。
  State state = State::NONE;
  // 持有底层连接，移交后原对象析构时不再断开它。
  ConnectionRef con;
  // 负值表示新版握手尚未挑选方法。
  int auth_method = -1;
  // 握手开始的时间，用于初始化新版连接的保活应答时间。
  utime_t auth_start;

  // 此连接独占的协议状态，主会话选定后可被移走。
  std::unique_ptr<AuthClientHandler> auth;
  // 重连时携带原编号，零表示尚无可沿用的编号。
  uint64_t global_id;

  // 匿名连接专属的待发命令，与主会话等待队列分开。
  MessageRef pending_tell_command;

  // 查询当前实体可用的认证方法和传输模式。
  AuthRegistry *auth_registry;
  // not necessarily MonClient's monc_lock: the pinger owns a MonConnection
  // and guards it with its own lock
  // 由连接拥有者在进入认证回调前持有，保护握手状态。
  ceph::mutex& auth_lock;
};


struct MonClientPinger : public Dispatcher,
			 public AuthClient {
  ceph::mutex lock = ceph::make_mutex("MonClientPinger::lock");
  ceph::condition_variable ping_recvd_cond;
  std::string *result;
  bool done;
  RotatingKeyRing *keyring;
  std::unique_ptr<MonConnection> mc;

  MonClientPinger(CephContext *cct_,
		  RotatingKeyRing *keyring,
		  std::string *res_) :
    Dispatcher(cct_),
    result(res_),
    done(false),
    keyring(keyring)
  { }

  int wait_for_reply(double timeout = 0.0) {
    std::unique_lock locker{lock};
    if (timeout <= 0) {
      timeout = std::chrono::duration<double>(cct->_conf.get_val<std::chrono::seconds>("client_mount_timeout")).count();
    }
    done = false;
    if (ping_recvd_cond.wait_for(locker,
				 ceph::make_timespan(timeout),
				 [this] { return done; })) {
      return 0;
    } else {
      return ETIMEDOUT;
    }
  }

  bool ms_dispatch(Message *m) override {
    using ceph::decode;
    std::lock_guard l(lock);
    if (m->get_type() != CEPH_MSG_PING)
      return false;

    ceph::buffer::list &payload = m->get_payload();
    if (result && payload.length() > 0) {
      auto p = std::cbegin(payload);
      decode(*result, p);
    }
    done = true;
    ping_recvd_cond.notify_all();
    m->put();
    return true;
  }
  bool ms_handle_reset(Connection *con) override {
    std::lock_guard l(lock);
    done = true;
    ping_recvd_cond.notify_all();
    return true;
  }
  void ms_handle_remote_reset(Connection *con) override {}
  bool ms_handle_refused(Connection *con) override {
    return false;
  }

  // AuthClient
  int get_auth_request(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t *auth_method,
    std::vector<uint32_t> *preferred_modes,
    ceph::buffer::list *bl) override {
    std::lock_guard l(lock);
    return mc->get_auth_request(auth_method, preferred_modes, bl,
				cct->_conf->name, 0, keyring);
  }
  int handle_auth_reply_more(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    const ceph::buffer::list& bl,
    ceph::buffer::list *reply) override {
    std::lock_guard l(lock);
    return mc->handle_auth_reply_more(auth_meta, bl, reply);
  }
  int handle_auth_done(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint64_t global_id,
    uint32_t con_mode,
    const ceph::buffer::list& bl,
    CryptoKey *session_key,
    std::string *connection_secret) override {
    std::lock_guard l(lock);
    return mc->handle_auth_done(auth_meta, global_id, bl,
				session_key, connection_secret);
  }
  int handle_auth_bad_method(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t old_auth_method,
    int result,
    const std::vector<uint32_t>& allowed_methods,
    const std::vector<uint32_t>& allowed_modes) override {
    std::lock_guard l(lock);
    return mc->handle_auth_bad_method(old_auth_method, result,
				      allowed_methods, allowed_modes);
  }
};

// 提供客户端本地错误的统一类别，供异步结果比较。
const boost::system::error_category& monc_category() noexcept;

// 区分本地会话、选址和超时错误，供调用方决定是否重试。
enum class monc_errc {
  // 关闭时拒绝新命令或撤销版本查询。
  shutting_down = 1, // Command failed due to MonClient shutting down
  // 会话重建使原版本查询失效。
  session_reset, // Monitor session was reset
  // 指定序号超出当前监视器表。
  rank_dne, // Requested monitor rank does not exist
  // 指定名称未出现在当前监视器表中。
  mon_dne, // Requested monitor does not exist
  // 命令进入统一取消路径时使用此结果。
  timed_out, // Monitor operation timed out
  // 定向发送已耗尽允许的尝试次数。
  mon_unavailable // Monitor unavailable
};

namespace boost::system {
// 允许异步接口把本地枚举隐式转换为错误码。
template<>
struct is_error_code_enum<::monc_errc> {
  static const bool value = true;
};
}

//  implicit conversion:
// 用客户端类别保留本地错误的具体原因。
inline boost::system::error_code make_error_code(monc_errc e) noexcept {
  return { static_cast<int>(e), monc_category() };
}

// explicit conversion:
// 显式构造同类别条件，供错误匹配使用。
inline boost::system::error_condition make_error_condition(monc_errc e) noexcept {
  return { static_cast<int>(e), monc_category() };
}

const boost::system::error_category& monc_category() noexcept;

// 管理监视器会话、订阅和在途请求，并为其他服务连接提供认证。
class MonClient : public Dispatcher,
		  public AuthClient,
		  public AuthServer, /* for mgr, osd, mds */
		  public AdminSocketHook {
  static constexpr auto dout_subsys = ceph_subsys_monc;
public:
  // Error, Newest, Oldest
  // 版本查询依次返回错误、最新版本和最早版本。
  using VersionSig = void(boost::system::error_code, version_t, version_t);
  // 保存调用方提供的完成处理器，收到回复或撤销查询时移出。
  using VersionCompletion = boost::asio::any_completion_handler<VersionSig>;

  // 命令完成时同时交付状态、文本和二进制结果。
  using CommandSig = void(boost::system::error_code, std::string,
			  ceph::buffer::list);
  // 每条在途命令持有自己的完成处理器。
  using CommandCompletion = boost::asio::any_completion_handler<CommandSig>;

  // 启动时提供候选地址，收到监视器映射后原地更新。
  MonMap monmap;
  // 预留的字符串映射，本实现应用配置时直接读取配置消息。
  std::map<std::string,std::string> config_mgr;

private:
  // 借用外部通信器，引导配置路径会临时创建并自行释放。
  Messenger *messenger;

  // 认证胜出的主连接，重选期间为空。
  std::unique_ptr<MonConnection> active_con;
  // 以地址向量区分并行尝试的候选，回调还会核对连接实例。
  std::map<entity_addrvec_t, MonConnection> pending_cons;
  // 记录本轮已尝试的序号，映射换版或遍历完毕时清空。
  std::set<unsigned> tried;

  // 用于认证和判断是否需要轮换密钥的本地实体名。
  EntityName entity_name;

  // 将收包、定时维护和调用方对会话及请求表的修改串行化。
  mutable ceph::mutex monc_lock = ceph::make_mutex("MonClient::monc_lock");
  // 定时回调持有客户端锁，避免维护过程中主连接被替换。
  SafeTimer timer;
  // 外部事件循环承接命令和版本查询的异步完成。
  boost::asio::io_context& service;
  // 串行应用运行期配置，保持配置消息的处理顺序。
  boost::asio::strand<boost::asio::io_context::executor_type>
      finish_strand{service.get_executor()};

  // 命令入口据此拒绝尚未初始化的请求。
  bool initialized;
  // 关闭期间阻止收包、握手和定时器重启会话。
  bool stopping = false;

  // 可选的日志来源，由调用方管理生命周期。
  LogClient *log_client;
  // 上次取出一批后仍有积压，收到确认可继续发送。
  bool more_log_pending;

  // 尝试从日志客户端取一批消息并交给主会话。
  void send_log(bool flush = false);

  // 消费本客户端负责的消息，返回假时由后续分发器接手。
  bool ms_dispatch(Message *m) override;
  // 按连接身份决定重试定向命令还是重选主会话。
  bool ms_handle_reset(Connection *con) override;
  // 远端重置通知在此没有附加动作。
  void ms_handle_remote_reset(Connection *con) override {}
  // 拒连事件留给其他分发器处理。
  bool ms_handle_refused(Connection *con) override { return false; }

  // 安装监视器映射并复核当前连接是否仍然适用。
  void handle_monmap(MMonMap *m);
  // 引导期交给等待者，运行期异步应用配置。
  void handle_config(MConfig *m);

  // 分流旧协议候选认证、续票和匿名命令应答。
  void handle_auth(MAuthReply *m);

  int call(
    std::string_view command,
    const cmdmap_t& cmdmap,
    const ceph::buffer::list &inbl,
    ceph::Formatter *f,
    std::ostream& errss,
    ceph::buffer::list& out) override;
  
  // monitor session
  // 上次主动发送保活的时刻，用于计算发送间隔。
  utime_t last_keepalive;
  // 上次周期性取日志的时刻，与保活独立计时。
  utime_t last_send_log;

  // 在定时器持锁回调中检查重连、续订和保活。
  void tick();
  // 按是否已有主连接选择下一次维护延迟。
  void schedule_tick();

  // monclient
  // 初始为真，首次处理监视器映射后清除。
  bool want_monmap;
  // 引导配置与取图共用唤醒信号，各自复查等待条件。
  ceph::condition_variable map_cond;
  // 开启后本地处理完映射仍要把消息引用交给后续分发器。
  bool passthrough_monmap = false;

  // 引导期间由同步调用者负责应用配置。
  bool want_bootstrap_config = false;
  // 接管引导配置消息的引用，直到等待者取走或退出。
  ceph::ref_t<MConfig> bootstrap_config;

  // authenticate
  // 主会话移交的认证器，用于续票及构造访问其他服务的凭据。
  std::unique_ptr<AuthClientHandler> auth;
  // 按实体类型组合的服务票据需求位掩码。
  uint32_t want_keys = 0;
  // 主会话分配的全局编号，关闭时归零。
  uint64_t global_id = 0;
  // 认证和轮换密钥等待者共用，唤醒后分别检查条件。
  ceph::condition_variable auth_cond;
  // 重开时置一表示进行中，零为成功，负值为错误。
  int authenticate_err = 0;
  // 同步认证等待成功后置位，重选期间可能仍为真。
  bool authenticated = false;

  // 尚未交给主连接的消息按入队顺序保存，重开时丢弃旧队列。
  std::list<MessageRef> waiting_for_session;
  // 最近一次请求轮换密钥的时间，用于限制重复请求。
  utime_t last_rotating_renew_sent;
  // 完成过一次候选选择即置位，包括候选全部失败的情况。
  bool had_a_connection;
  // 乘在寻址间隔上的无量纲退避系数。
  double reopen_interval_multiplier;

  // 服务端凭据校验后由外部分发器确认能否接纳连接。
  Dispatcher *handle_authentication_dispatcher = nullptr;
  // 已有主连接或正在尝试候选都算已开启。
  bool _opened() const;
  // 以候选集合非空表示仍在寻找监视器。
  bool _hunting() const;
  // 在建立新一批候选前调整退避。
  void _start_hunting();
  // 候选清理完后按结果决定是否发送积压消息。
  void _finish_hunting(int auth_err);
  // 记录认证结果并通知同步等待者。
  void _finish_auth(int auth_err);
  // 默认先查配置中的目标序号，未指定时并行选址。
  void _reopen_session(int rank = -1);
  // 为指定序号创建隔离的握手状态。
  void _add_conn(unsigned rank);
  // 从未尝试过的最低优先级数值组抽取候选。
  void _add_conns();
  // 逐步降低重连倍数，最低降到配置下限。
  void _un_backoff();
  // 持锁调用，有主连接时移交消息，否则排队。
  void _send_mon_message(MessageRef m);

  // 从候选表中识别收到应答的连接实例。
  std::map<entity_addrvec_t, MonConnection>::iterator _find_pending_con(
    const ConnectionRef& con) {
    // 逐个核对引用，避免同地址旧连接冒充本轮候选。
    for (auto i = pending_cons.begin(); i != pending_cons.end(); ++i) {
      if (i->second.get_con() == con) {
	return i;
      }
    }
    // 未命中时由分发入口过滤过期应答。
    return pending_cons.end();
  }

public:
  // AuthClient
  // 监视器连接发起握手，其他服务连接使用已有票据构造凭据。
  int get_auth_request(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t *method,
    std::vector<uint32_t> *preferred_modes,
    ceph::buffer::list *bl) override;
  // 根据连接身份生成下一轮握手数据或响应服务端挑战。
  int handle_auth_reply_more(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    const ceph::buffer::list& bl,
    ceph::buffer::list *reply) override;
  // 完成新版握手，候选胜出后才能接管主会话。
  int handle_auth_done(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint64_t global_id,
    uint32_t con_mode,
    const ceph::buffer::list& bl,
    CryptoKey *session_key,
    std::string *connection_secret) override;
  // 尝试其他认证方法，耗尽后结束对应命令或候选。
  int handle_auth_bad_method(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    uint32_t old_auth_method,
    int result,
    const std::vector<uint32_t>& allowed_methods,
    const std::vector<uint32_t>& allowed_modes) override;
  // AuthServer
  // 验证入站凭据，返回一表示接纳，零要求继续，负值表示失败。
  int handle_auth_request(
    Connection *con,
    AuthConnectionMeta *auth_meta,
    bool more,
    uint32_t auth_method,
    const ceph::buffer::list& bl,
    ceph::buffer::list *reply) override;

  // 覆盖后续握手使用的实体名。
  void set_entity_name(EntityName name) { entity_name = name; }
  // 注册入站认证的最终接纳方，调用者负责维持其有效性。
  void set_handle_authentication_dispatcher(Dispatcher *d) {
    handle_authentication_dispatcher = d;
  }
  // 持锁检查主会话票据，需要时异步请求刷新。
  int _check_auth_tickets();
  // 持锁检查轮换密钥，返回零也可能表示本轮无需发送。
  int _check_auth_rotating();
  // 按秒等待可用密钥，超时返回负的 ETIMEDOUT。
  int wait_auth_rotating(double timeout);

  // 发起认证并等待主连接或错误，非正超时表示无限等待。
  int authenticate(double timeout=0.0);
  // 查询同步认证标记，不能据此判断此刻能否直接发送。
  bool is_authenticated() const {return authenticated;}

  // 仅检查主连接指针，候选握手期间返回假。
  bool is_connected() const { return active_con != nullptr; }

  /**
   * Try to flush as many log messages as we can in a single
   * message.  Use this before shutting down to transmit your
   * last message.
   */
  // 在客户端锁下尝试再发送一批日志，不等待确认。
  void flush_log();

private:
  // mon subscriptions
  // 各主题共用一份订阅状态，由客户端锁保护。
  MonSub sub;
  // 仅发送待发项，重连时由重开路径先装回已发项。
  void _renew_subs();
  // 接收旧协议续订间隔并释放回执。
  void handle_subscribe_ack(MMonSubscribeAck* m);

public:
  // 显式提交累积的订阅变更，调用返回时消息可能仍在本地。
  void renew_subs() {
    // 取快照和发送记账期间禁止收图回调改写起点。
    std::lock_guard l(monc_lock);
    _renew_subs();
  }
  // 查询本地下一次请求起点，零也可能表示主题不存在。
  version_t get_start(const std::string& what) const {
    // 在同一临界区选择待发记录或已发记录。
    std::lock_guard l(monc_lock);
    return sub.get_start(what);
  }
  // 写入主题、起点和标志，返回真时调用者可合并多项后统一发送。
  bool sub_want(std::string what, version_t start, unsigned flags) {
    // 将去重和写入串行化，避免覆盖并发收图推进的记录。
    std::lock_guard l(monc_lock);
    return sub.want(what, start, flags);
  }
  // 由实际消费映射的组件报告进度，例如对象客户端安装 OSDMap 后报告其版本。
  void sub_got(std::string what, version_t have) {
    // 与重连装载互斥，确保更新落到当前优先记录。
    std::lock_guard l(monc_lock);
    sub.got(what, have);
  }
  // 取消本地跟踪，不撤回已经交给连接的消息。
  void sub_unwant(std::string what) {
    // 同时清除两表，避免重连在两次删除之间恢复旧项。
    std::lock_guard l(monc_lock);
    sub.unwant(what);
  }
  // 只接受新增主题或严格前移的起点，同版本不会改标志。
  bool sub_want_increment(std::string what, version_t start, unsigned flags) {
    // 比较与写回共用一把锁，避免并发请求使进度倒退。
    std::lock_guard l(monc_lock);
    return sub.inc_want(what, start, flags);
  }

  // 本地实体的长期密钥，供认证和轮换密钥环使用。
  std::unique_ptr<KeyRing> keyring;
  // 持有服务端验证凭据所需的轮换密钥。
  std::unique_ptr<RotatingKeyRing> rotating_secrets;

 public:
  // 绑定外部事件循环，通信器由后续初始化路径提供。
  MonClient(CephContext *cct_, boost::asio::io_context& service);
  // 会话、定时器及其回调绑定同一实例，禁止复制和赋值。
  MonClient(const MonClient &) = delete;
  MonClient& operator=(const MonClient &) = delete;
  // 调用者应在销毁前显式停止已启动的客户端。
  ~MonClient() override;

  // 准备认证材料、注册消息分发并启动定时维护。
  int init();
  // 停止接收新工作，撤销查询和命令并关闭定时器。
  void shutdown();

  // 接入由外部拥有的日志队列。
  void set_log_client(LogClient *clog) {
    log_client = clog;
  }
  // 返回当前日志来源，未设置时为空。
  LogClient *get_log_client() {
    return log_client;
  }

  // 从启动配置构造首次联系监视器所需的本地映射。
  int build_initial_monmap();
  // 等待首次收到监视器映射，重复调用不强求更新版本。
  int get_monmap();
  // 用临时通信器取回引导映射及可用的集群配置。
  int get_monmap_and_config();
  /**
   * If you want to see MonMap messages, set this and
   * the MonClient will tell the Messenger it hasn't
   * dealt with it.
   * Note that if you do this, *you* are of course responsible for
   * putting the message reference!
   */
  // 允许其他组件在本客户端更新映射后继续消费原消息。
  void set_passthrough_monmap() {
    std::lock_guard l(monc_lock);
    passthrough_monmap = true;
  }
  // 恢复由本客户端独自释放映射消息的方式。
  void unset_passthrough_monmap() {
    std::lock_guard l(monc_lock);
    passthrough_monmap = false;
  }
  /**
   * Ping monitor with ID @p mon_id and record the resulting
   * reply in @p result_reply.
   *
   * @param[in]  mon_id Target monitor's ID
   * @param[out] result_reply reply from mon.ID, if param != NULL
   * @returns    0 in case of success; < 0 in case of error,
   *             -ETIMEDOUT if monitor didn't reply before timeout
   *             expired (default: conf->client_mount_timeout).
   */
  int ping_monitor(const std::string &mon_id, std::string *result_reply);

  // 接管调用者交出的消息引用，不额外增加引用计数。
  void send_mon_message(Message *m) {
    send_mon_message(MessageRef{m, false});
  }
  // 消息交给当前主连接或等待队列，调用不等待远端确认。
  void send_mon_message(MessageRef m);

  // 主动放弃当前会话并从已记录的订阅恢复。
  void reopen_session() {
    // 与认证完成回调互斥，防止旧候选在重建中途胜出。
    std::lock_guard l(monc_lock);
    _reopen_session();
  }

  // 返回当前映射内的集群标识引用，调用本身不加锁。
  const uuid_d& get_fsid() const {
    return monmap.fsid;
  }

  // 按当前序号复制地址，序号失效时返回空向量。
  entity_addrvec_t get_mon_addrs(unsigned i) const {
    // 将范围检查和取地址放在同一版映射上。
    std::lock_guard l(monc_lock);
    if (i < monmap.size())
      return monmap.get_addrs(i);
    return entity_addrvec_t();
  }
  // 返回持锁读取的监视器数量，解锁后成员仍可变化。
  int get_num_mon() const {
    std::lock_guard l(monc_lock);
    return monmap.size();
  }

  // 读取主会话移交的编号，尚未分配时为零。
  uint64_t get_global_id() const {
    std::lock_guard l(monc_lock);
    return global_id;
  }

  // 在初始化前指定外部通信器。
  void set_messenger(Messenger *m) { messenger = m; }
  // 从通信器取得本端地址向量。
  entity_addrvec_t get_myaddrs() const;
  // 用当前认证器创建指定服务的凭据，暂不可用时返回空。
  AuthAuthorizer* build_authorizer(int service_id) const;

  // 设置握手时需要向监视器申请的服务类型集合。
  void set_want_keys(uint32_t want) {
    want_keys = want;
  }

  // admin commands
private:
  // 命令事务号单独递增，零留给未携带编号的旧应答。
  uint64_t last_mon_command_tid;

  // 保留命令输入、重试目标和完成处理器，直到统一收尾。
  struct MonCommand {
    // for tell only
    // 按名称定向时保留调用方给出的目标。
    std::string target_name;
    // 普通命令上次发送所用的监视器名称，供重连时复核。
    std::string sent_name;
    // 非负值指定目标序号，负一表示未按序号指定。
    int target_rank = -1;
    // 新版定向命令专用匿名连接，重试时会替换。
    ConnectionRef target_con;
    // 隔离定向命令的认证状态，不占用主会话。
    std::unique_ptr<MonConnection> target_session;
    // 每次定向发送尝试都计数，首次也计入上限。
    unsigned send_attempts = 0;  ///< attempt count for legacy mons
    // 匿名握手启动后的时间戳，零值不参与周期重试。
    utime_t last_send_attempt;
    // 重发沿用同一事务号以便匹配应答。
    uint64_t tid;
    // 保留命令参数，重发时重新填入消息。
    std::vector<std::string> cmd;
    // 保留二进制输入，直到命令完成。
    ceph::buffer::list inbl;
    // 完成时移入事件循环，命令对象随后可被删除。
    CommandCompletion onfinish;
    // 仅配置正超时秒数时建立，覆盖整个命令周期。
    std::optional<boost::asio::steady_timer> cancel_timer;

    // 接管完成处理器并按配置安排超时取消。
    MonCommand(MonClient& monc, uint64_t t, CommandCompletion&& onfinish);
    // 销毁可选定时器会取消尚未完成的等待。
    ~MonCommand();

    // 指定名称或非负序号任一成立即按定向命令发送。
    bool is_tell() const {
      return target_name.size() || target_rank >= 0;
    }
  };
  friend MonCommand;
  // 按事务号持有未完成命令，统一收尾负责移除并删除对象。
  std::map<uint64_t,MonCommand*> mon_commands;

  // 选择主会话或匿名连接，目标无效时可能同步删除请求。
  void _send_command(MonCommand *r);
  // 定时检查已启动匿名握手的命令是否需要重试。
  void _check_tell_commands();
  // 主会话恢复时重发仍依赖该会话的命令。
  void _resend_mon_commands();
  // 按事务号取消，找不到已收尾请求时返回负的 ENOENT。
  int _cancel_mon_command(uint64_t tid);
  // 移交结果并释放专属连接、索引和请求对象。
  void _finish_command(MonCommand *r, boost::system::error_code ret, std::string_view rs,
		       bufferlist&& bl);
  // 无参重载在此仅作声明，实际认证路径传入结果码。
  void _finish_auth();
  // 匹配主会话命令回执并转换监视器错误。
  void handle_mon_command_ack(MMonCommandAck *ack);
  // 接收匿名连接上的定向命令结果。
  void handle_command_reply(MCommandReply *reply);

public:
  // 无目标命令沿用序号负一的普通发送路径。
  template<typename CompletionToken>
  auto start_mon_command(std::vector<std::string>&& cmd,
                         ceph::buffer::list&& inbl,
			 CompletionToken&& token) {
    return start_mon_command(-1, std::move(cmd), std::move(inbl), std::forward<CompletionToken>(token));
  }

  // 按序号发起命令，负一允许使用当前主会话。
  template<typename CompletionToken>
  auto start_mon_command(int mon_rank, std::vector<std::string>&& cmd,
			 ceph::buffer::list&& inbl,
			 CompletionToken&& token) {
    namespace asio = boost::asio;
    namespace sys = boost::system;
    ldout(cct,10) << __func__ << " cmd=" << cmd << dendl;
    // 让关联执行器在异步操作持有完成令牌期间保持工作。
    auto consigned = asio::consign(
      std::forward<CompletionToken>(token), asio::make_work_guard(
	asio::get_associated_executor(token, service.get_executor())));
    // 将参数移动到发起函数，支持延迟启动的完成令牌。
    return asio::async_initiate<decltype(consigned), CommandSig>(
      [this, mon_rank, cmd = std::move(cmd),
       inbl = std::move(inbl)](auto handler) mutable {
	// 在同一临界区检查关闭状态并登记事务。
	std::scoped_lock l(monc_lock);
	// 未就绪或已停止时直接交付关闭错误，不创建请求。
	if (!initialized || stopping) {
	  asio::dispatch(
	    asio::get_associated_immediate_executor(handler,
						    service.get_executor()),
	    asio::append(std::move(handler),
			 make_error_code(monc_errc::shutting_down),
			 std::string{}, bufferlist{}));
	} else {
	  // 为本次调用分配事务号并把处理器交给命令对象。
	  auto r = new MonCommand(*this, ++last_mon_command_tid,
				  std::move(handler));
	  // 保存目标和输入，以便会话切换后重发。
	  r->target_rank = mon_rank;
	  r->cmd = std::move(cmd);
	  r->inbl = std::move(inbl);
	  // 发送可能立即失败并删除命令，因此必须先入表。
	  mon_commands.emplace(r->tid, r);
	  _send_command(r);
	}
      }, consigned);
  }

  // 按名称发起定向命令，也接受十进制序号字符串。
  template<typename CompletionToken>
  auto start_mon_command(std::string&& mon_name,
                         std::vector<std::string>&& cmd,
			 ceph::buffer::list&& inbl,
			 CompletionToken&& token) {
    namespace asio = boost::asio;
    ldout(cct,10) << __func__ << " cmd=" << cmd << dendl;
    // 将执行器工作守卫绑定到令牌，覆盖等待应答的时间。
    auto consigned = asio::consign(
      std::forward<CompletionToken>(token), asio::make_work_guard(
	asio::get_associated_executor(token, service.get_executor())));
    // 捕获名称和命令输入，实际发起时再取得客户端锁。
    return asio::async_initiate<decltype(consigned), CommandSig>(
      [this, mon_name = std::move(mon_name), cmd = std::move(cmd),
       inbl = std::move(inbl)](auto handler) mutable {
	// 与关闭清表互斥，避免停机后留下新事务。
	std::scoped_lock l(monc_lock);
	// 关闭错误通过处理器的即时执行器交付，输出为空。
	if (!initialized || stopping) {
	  asio::dispatch(
	    asio::get_associated_immediate_executor(handler,
						    service.get_executor()),
	    asio::append(std::move(handler),
			 make_error_code(monc_errc::shutting_down),
			 std::string{}, bufferlist{}));
	} else {
	  // 请求对象接管处理器，后续失败也走统一收尾。
	  auto r = new MonCommand(*this, ++last_mon_command_tid,
				  std::move(handler));
	  // detect/tolerate mon *rank* passed as a string
	  std::string err;
	  // 严格按十进制解析，只有完整且非负的结果才作为序号。
	  int rank = strict_strtoll(mon_name.c_str(), 10, &err);
	  if (err.size() == 0 && rank >= 0) {
	    ldout(cct,10) << __func__ << " interpreting name '" << mon_name
			  << "' as rank " << rank << dendl;
	    r->target_rank = rank;
	  } else {
	    // 解析失败或为负时保留原名称交给映射查找。
	    r->target_name = std::move(mon_name);
	  }
	  // 持有重发所需的输入，避免借用调用者缓冲区。
	  r->cmd = std::move(cmd);
	  r->inbl = std::move(inbl);
	  // 先登记再发送，让错误和应答都能按事务号找到请求。
	  mon_commands.emplace(r->tid, r);
	  _send_command(r);
	}
      }, consigned);
  }

  // 将异步结果转换为旧接口的输出指针和完成通知。
  class ContextVerter;

  // 普通命令完成时先写可选输出，再通知调用者。
  void start_mon_command(std::vector<std::string>&& cmd, bufferlist&& inbl,
			 bufferlist *outbl, std::string *outs,
			 Context *onfinish);
  // 指定序号的旧接口也沿用统一超时与重发机制。
  void start_mon_command(int mon_rank, std::vector<std::string>&& cmd,
			 bufferlist&& inbl, bufferlist *outbl, std::string *outs,
			 Context *onfinish);
  // 名称定向接口要求输出位置在异步完成前保持有效。
  void start_mon_command(std::string&& mon_name,  ///< mon name, with mon. prefix
			 std::vector<std::string>&& cmd, bufferlist&& inbl,
			 bufferlist *outbl, std::string *outs,
			 Context *onfinish);

  // version requests
public:
  /**
   * get latest known version(s) of cluster map
   *
   * @param map string name of map (e.g., 'osdmap')
   * @param token context that will be triggered on completion
   * @return (via Completion) {} on success,
   *         boost::system::errc::resource_unavailable_try_again if we need to
   *         resubmit our request
   */
  // 查询版本范围，不改变主题订阅或获取映射内容。
  template<typename CompletionToken>
  auto get_version(std::string&& map, CompletionToken&& token) {
    namespace asio = boost::asio;
    // 保持关联执行器有工作，直到查询处理器被释放。
    auto consigned = asio::consign(
      std::forward<CompletionToken>(token), asio::make_work_guard(
	asio::get_associated_executor(token, service.get_executor())));
    // 把映射名保留到实际发起查询时。
    return asio::async_initiate<decltype(consigned), VersionSig>(
      [this, map = std::move(map)](auto handler) mutable {
	// 与会话重置和回包处理互斥，避免登记与发送分属两轮会话。
	std::scoped_lock l(monc_lock);
	auto m = ceph::make_message<MMonGetVersion>();
	// 主题决定监视器查询哪项服务的版本。
	m->what = std::move(map);
	// 每次查询分配独立句柄，同一主题也能区分并发请求。
	m->handle = ++version_req_id;
	// 先保存回调，便于应答、重连和关闭路径竞争同一条记录。
	version_requests.emplace(m->handle, std::move(handler));
	// 当前没有主会话时消息随其他请求排队。
	_send_mon_message(m);
      }, consigned);
  }

  /**
   * Run a callback within our lock, with a reference
   * to the MonMap
   */
  // 在映射稳定期间同步调用，回调须避免再次获取客户端锁。
  template<typename Callback, typename...Args>
  auto with_monmap(Callback&& cb, Args&&...args) const ->
    decltype(cb(monmap, std::forward<Args>(args)...)) {
    // 锁覆盖整个回调，返回后借出的映射内容可能改变。
    std::lock_guard l(monc_lock);
    return std::forward<Callback>(cb)(monmap, std::forward<Args>(args)...);
  }

  // 安装解析监视器配置时使用的回调，只允许注册一次。
  void register_config_callback(md_config_t::config_callback fn);
  // 设置运行期配置应用完成后的可选通知。
  void register_config_notify_callback(std::function<void(void)> f) {
    config_notify_cb = f;
  }
  // 按值取出当前配置回调。
  md_config_t::config_callback get_config_callback();

private:
  // 认证版本前进时清除旧密钥和票据并尝试续取。
  void _wipe_secrets_and_tickets();

  // 按查询句柄保存完成处理器，重连时通知上层自行重试。
  std::map<ceph_tid_t, VersionCompletion> version_requests;
  // 版本查询独立编号，首个句柄从一开始。
  ceph_tid_t version_req_id;
  // 只完成仍在表中的查询，迟到应答直接释放。
  void handle_get_version_reply(MMonGetVersionReply* m);
  // 引导和运行期应用监视器配置时共用的回调。
  md_config_t::config_callback config_cb;
  // 运行期配置写入后在串行执行器上调用的通知。
  std::function<void(void)> config_notify_cb;
};

#endif
