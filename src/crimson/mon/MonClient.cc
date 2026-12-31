// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "MonClient.h"

#include <random>
#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/util/log.hh>

#include "auth/AuthClientHandler.h"
#include "auth/RotatingKeyRing.h"

#include "common/Clock.h" // for ceph_clock_now()
#include "common/hostname.h"
#include "include/utime_fmt.h"

#include "crimson/auth/KeyRing.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/log.h"
#include "crimson/common/logclient.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Errors.h"
#include "crimson/net/Messenger.h"

#include "messages/MAuth.h"
#include "messages/MAuthReply.h"
#include "messages/MConfig.h"
#include "messages/MLogAck.h"
#include "messages/MMonCommand.h"
#include "messages/MMonCommandAck.h"
#include "messages/MMonGetMap.h"
#include "messages/MMonGetVersion.h"
#include "messages/MMonGetVersionReply.h"
#include "messages/MMonMap.h"
#include "messages/MMonSubscribe.h"
#include "messages/MMonSubscribeAck.h"

using std::string;
using std::tuple;
using std::vector;

namespace {
  seastar::logger& logger()
  {
    return crimson::get_logger(ceph_subsys_monc);
  }
}

namespace crimson::mon {

using crimson::common::local_conf;

/* Used by both Client and Connection. */
// 将凭证拒绝按本地策略转换成进程退出或协议错误。
static int handle_auth_failure()
{
  // 读取当前分片配置，负值允许进程继续运行。
  int ecode =
    crimson::common::local_conf().get_val<int64_t>("auth_exit_on_failure");
  // 零也属于指定退出码，直接退出会跳过常规异步清理。
  if (ecode >= 0) {
    logger().info("{}: exiting with {}", __func__, ecode);
    _exit(ecode);
  }
  // 让协议层按访问被拒绝结束本次认证。
  return -EACCES;
}

// 每个候选独立保存握手和续期状态，异步回调可持有自身以跨越候选移除。
class Connection : public seastar::enable_shared_from_this<Connection> {
public:
  // 绑定一条网络连接并借用客户端的注册表和密钥环。
  Connection(const AuthRegistry& auth_registry,
             crimson::net::ConnectionRef conn,
             KeyRing* keyring);
  // 区分已完成的握手、认证失败和本地关闭导致的取消。
  enum class auth_result_t {
    // 握手等待者可进入候选检查，最终校验结果另存于认证标志。
    success = 0,
    // 无处理器或续期收到错误时结束本轮。
    failure,
    // 连接已关闭，调用者应放弃这条候选。
    canceled
  };
  // 把非空续期回复交给当前一轮共享等待者。
  seastar::future<> handle_auth_reply(Ref<MAuthReply> m);
  // v2
  // 触发二代协议握手并等待完成回调或关闭通知。
  seastar::future<auth_result_t> authenticate_v2();
  // 根据实体身份和所需服务集合构造首个认证帧的内容。
  auth::AuthClient::auth_request_t
  get_auth_request(const EntityName& name,
                   uint32_t want_keys);
  // 连接秘密以字符串承载，与会话密钥分开传回协议层。
  using secret_t = string;
  // 继续握手时一起返回密钥材料和下一轮请求。
  tuple<CryptoKey, secret_t, bufferlist>
  handle_auth_reply_more(const ceph::buffer::list& bl);
  // 方法被拒后在本地后续选项中查找对端允许的方法。
  int handle_auth_bad_method(uint32_t old_auth_method,
                             int result,
                             const std::vector<uint32_t>& allowed_methods,
                             const std::vector<uint32_t>& allowed_modes);
  // 返回最终密钥材料和协议校验码，同时唤醒选址流程。
  tuple<CryptoKey, secret_t, int>
  handle_auth_done(uint64_t new_global_id,
                   const ceph::buffer::list& bl);
  // 解除两类认证等待并通知网络层停用连接。
  void close();
  // 供候选晋升前排除已经被停机流程关闭的对象。
  bool is_closed() const {
    return closed;
  }
  // 比较网络对象身份以隔离同地址的不同握手。
  bool is_conn(const crimson::net::Connection& c) const;
  // 为指定服务生成由调用者接管的凭证，缺少处理器时返回空。
  AuthAuthorizer* get_authorizer(entity_type_t peer) const;
  // 向入站验证器提供本连接的轮换密钥存储。
  KeyStore& get_keys();
  // 使旧代次的服务密钥和出站票据同时失效。
  void _wipe_secrets_and_tickets();
  // 按处理器报告的需要申请服务票据。
  seastar::future<> renew_tickets();
  // 检查轮换密钥存量和有效期，限制短时间内重复申请。
  seastar::future<> renew_rotating_keyring();

  // 返回底层连接的持有引用，供发送或读取对端地址。
  crimson::net::ConnectionRef get_conn();
  // whether the mon accepted this connection's authentication
  // 只有最终响应校验返回零才可替换留存的认证会话。
  bool is_authenticated() const {
    return authenticated;
  }

private:
  // 为当前协议建立处理器并设置身份、服务集合和全局标识。
  std::unique_ptr<AuthClientHandler> create_auth(crimson::auth::method_t,
                                                 uint64_t global_id,
                                                 const EntityName& name,
                                                 uint32_t want_keys);
  // 同一续期循环按用途选择不同的载荷构造方法。
  enum class request_t {
    // 申请验证入站服务凭证所需的轮换密钥。
    rotating,
    // 申请本实体访问其他服务所需的票据。
    general,
  };
  // 空结果要求继续交换，非空结果结束续期循环。
  seastar::future<std::optional<auth_result_t>> do_auth_single(request_t);
  // 在整个多轮交换期间保留当前连接对象。
  seastar::future<auth_result_t> do_auth(request_t);

private:
  // 标记底层连接已被停用，发送返回后也要复查。
  bool closed = false;
  // 单独记录最终载荷是否验证通过，供客户端决定是否保留票据来源。
  bool authenticated = false;
  // 同一轮等待者共享回复，关闭时用空消息表示取消。
  seastar::shared_promise<Ref<MAuthReply>> auth_reply;
  // v2
  // 以低分辨率系统时钟记录握手和密钥请求时刻。
  using clock_t = seastar::lowres_system_clock;
  // 握手开始时间用作初始保活确认时间。
  clock_t::time_point auth_start;
  // 零为初值，构造首帧时写入选定的认证方法。
  crimson::auth::method_t auth_method = 0;
  // 首次发送返回后才登记的握手等待者，可能在关闭时尚不存在。
  std::optional<seastar::promise<auth_result_t>> auth_done;
  // 所有候选借用客户端刷新过配置的认证注册表。
  const AuthRegistry& auth_registry;
  // 持有消息器返回的网络对象，供回调按对象身份匹配。
  crimson::net::ConnectionRef conn;
  // 由首帧构造路径初始化，负责解释后续认证载荷。
  std::unique_ptr<AuthClientHandler> auth;
  // 每条连接独享轮换状态，长期密钥由外层客户端提供。
  std::unique_ptr<RotatingKeyRing> rotating_keyring;
  // 初次请求携带零，完成帧到达后保存监视器返回的全局标识。
  uint64_t global_id = 0;
  // 记录上次发起轮换请求的时刻，失败也占用限频窗口。
  clock_t::time_point last_rotating_renew_sent;
};

// 将候选绑定到网络对象，并以 OSD 服务类型创建独立的轮换密钥环。
Connection::Connection(const AuthRegistry& auth_registry,
                       crimson::net::ConnectionRef conn,
                       KeyRing* keyring)
  : auth_registry{auth_registry},
    conn{conn},
    // 使用客户端提供的密钥环查找长期密钥，轮换材料留在本候选内。
    rotating_keyring{
      std::make_unique<RotatingKeyRing>(nullptr,
                                        CEPH_ENTITY_TYPE_OSD,
                                        keyring)}
{}

// 将网络回复发布给本轮续期等待者并准备下一轮通知。
seastar::future<> Connection::handle_auth_reply(Ref<MAuthReply> m)
{
  logger().info("{}", __func__);
  // 空消息专供关闭路径使用，正常分发必须携带回复。
  ceph_assert(m);
  // 先兑现旧的共享结果，已取得该结果的回调仍可读取消息。
  auth_reply.set_value(m);
  // 更换通知对象，下一轮不能再消费本次回复。
  auth_reply = {};
  return seastar::now();
}

// 仅在认证处理器需要新票据时启动普通续期交换。
seastar::future<> Connection::renew_tickets()
{
  // 票据仍足够时直接返回就绪结果，避免向监视器发送空请求。
  if (auth->need_tickets()) {
    logger().info("{}: retrieving new tickets", __func__);
    // 等待多轮认证结束，异常仍沿返回的异步链传播。
    return do_auth(request_t::general).then([](const auth_result_t r) {
      // 显式失败只记日志，取消也不会在这里触发重连。
      if (r == auth_result_t::failure)  {
        logger().info("renew_tickets: ignoring failed auth reply");
      }
    });
  } else {
    logger().debug("{}: don't need new tickets", __func__);
    return seastar::now();
  }
}

// 认证代次变化时同时废弃两个方向使用的旧材料。
void Connection::_wipe_secrets_and_tickets() {
  logger().info("{}: wiping rotating secrets and invalidating tickets", __func__);
  // 擦除用于验证对端凭证的轮换秘密。
  rotating_keyring->wipe();
  // 使处理器下次检查时重新评估所需票据。
  auth->invalidate_all_tickets();
}

// 结合服务票据寿命和最近请求时刻决定是否向监视器索取轮换密钥。
seastar::future<> Connection::renew_rotating_keyring()
{
  auto&& conf = crimson::common::local_conf();
  // 配置以秒表示，转换为整数秒后再计算四分之一寿命。
  auto const service_ticket_ttl = conf.get_val<double>("auth_service_ticket_ttl");
  auto ttl = std::chrono::seconds{static_cast<long>(service_ticket_ttl)};
  auto now = clock_t::now();
  // 从当前时间向过去回退至多三十秒，作为判断过期的宽限界线。
  auto cutoff = utime_t{now - std::min(std::chrono::seconds{30}, ttl / 4)};
  // 密钥数量足够且当前密钥到期时间晚于界线时跳过本轮。
  if (!rotating_keyring->need_new_secrets(cutoff)) {
    logger().debug("renew_rotating_keyring secrets are up-to-date "
                   "(they expire after {})", cutoff);
    return seastar::now();
  } else {
    logger().info("renew_rotating_keyring renewing rotating keys "
                  " (they expired before {})", cutoff);
  }
  // 仅当时间严格前进且间隔不足一秒时抑制重复请求。
  if ((now > last_rotating_renew_sent) &&
      (now - last_rotating_renew_sent < std::chrono::seconds{1})) {
    logger().info("renew_rotating_keyring called too often (last: {})",
                  utime_t{last_rotating_renew_sent});
    return seastar::now();
  }
  // 请求发出前记时，限制的是尝试间隔而非成功间隔。
  last_rotating_renew_sent = now;
  // 复用认证循环，但构造轮换密钥专用载荷。
  return do_auth(request_t::rotating).then([](const auth_result_t r) {
    // 显式失败留给后续检查处理，当前调用不返回失败码。
    if (r == auth_result_t::failure)  {
      logger().info("renew_rotating_keyring: ignoring failed auth reply");
    }
  });
}

// 利用本会话的认证处理器为指定服务创建出站凭证。
AuthAuthorizer* Connection::get_authorizer(entity_type_t peer) const
{
  // 尚未构造首个认证请求时没有可用的处理器。
  if (auth) {
    return auth->build_authorizer(peer);
  } else {
    return nullptr;
  }
}

// 向验证器借出本连接持有的密钥存储。
KeyStore& Connection::get_keys() {
  return *rotating_keyring;
}

// 创建并初始化协议专用处理器，后续请求沿用其认证状态。
std::unique_ptr<AuthClientHandler>
Connection::create_auth(crimson::auth::method_t protocol,
                        uint64_t global_id,
                        const EntityName& name,
                        uint32_t want_keys)
{
  // 静态上下文跨越本次工厂调用，供处理器继续使用。
  static crimson::common::CephContext cct;
  std::unique_ptr<AuthClientHandler> auth;
  // 将本候选的轮换密钥环传给工厂，返回对象由独占指针接管。
  auth.reset(AuthClientHandler::create(&cct,
                                       protocol,
                                       rotating_keyring.get()));
  // 无法实例化所选协议时以协商异常中止握手。
  if (!auth) {
    logger().error("no handler for protocol {}", protocol);
    throw std::system_error(make_error_code(
      crimson::net::error::negotiation_failure));
  }
  // 先绑定本地实体，再声明需要哪些服务的票据。
  auth->init(name);
  auth->set_want_keys(want_keys);
  // 将当前全局标识同步给处理器，初次握手时可为零。
  auth->set_global_id(global_id);
  return auth;
}

// 发送一条续期请求并把协议返回码转换成循环控制结果。
seastar::future<std::optional<Connection::auth_result_t>>
Connection::do_auth_single(Connection::request_t what)
{
  // 握手未经过本对象的首帧路径时不能构造请求，直接结束循环。
  if (!auth) {
    // the handshake of this connection did not go through
    // get_auth_request(), see Client::find_pending_conn()
    logger().error("do_auth_single: no auth handler on {}", *conn);
    return seastar::make_ready_future<std::optional<auth_result_t>>(
      auth_result_t::failure);
  }
  // 每轮新建消息并标明处理器正在使用的协议。
  auto m = crimson::make_message<MAuth>();
  m->protocol = auth->get_protocol();
  // 先让处理器准备本轮状态，再按请求目的填充载荷。
  auth->prepare_build_request();
  switch (what) {
  case request_t::rotating:
    // 轮换请求只构造取得服务秘密所需的内容。
    auth->build_rotating_request(m->auth_payload);
    break;
  case request_t::general:
    // 普通请求构造失败时尚未发送，直接抛出协商异常。
    if (int ret = auth->build_request(m->auth_payload); ret) {
      logger().error("missing/bad key for '{}'", local_conf()->name);
      throw std::system_error(make_error_code(
        crimson::net::error::negotiation_failure));
    }
    break;
  default:
    // 未定义的请求类别属于内部调用错误。
    assert(0);
  }
  logger().info("sending {}", *m);
  // 将消息交给网络后再取得共享回复，发送完成本身没有认证结果。
  return conn->send(std::move(m)).then([this] {
    logger().info("waiting");
    return auth_reply.get_shared_future();
  // 续体持有连接直至回复处理完毕，即使客户端已移除它也能识别取消。
  }).then([this, life_extender=shared_from_this()] (Ref<MAuthReply> m) {
    // 关闭路径以空消息唤醒等待者，不再进入协议解码。
    if (!m) {
      ceph_assert(closed);
      logger().info("do_auth_single: connection closed");
      return std::make_optional(auth_result_t::canceled);
    }
    logger().info("do_auth_single: {} returns {}: {}",
                  *conn, *m, (int)m->result);
    // 从回复载荷起点解析，续期无需向网络层输出新的握手密钥。
    auto p = m->result_bl.cbegin();
    auto ret = auth->handle_response(m->result, p,
				     nullptr, nullptr);
    std::optional<Connection::auth_result_t> auth_result;
    switch (ret) {
    // 处理器要求继续时返回空值，让外层循环再发一轮。
    case -EAGAIN:
      auth_result = std::nullopt;
      break;
    // 零表示本次认证交换结束，可以停止重复。
    case 0:
      auth_result = auth_result_t::success;
      break;
    // 其余返回码收敛为显式失败，交由续期调用者决定如何处理。
    default:
      auth_result = auth_result_t::failure;
      logger().error(
        "do_auth_single: got error {} on mon {}",
        ret, conn->get_peer_addr());
      break;
    }
    return auth_result;
  });
}

// 只在单轮结果为空时以相同请求类别继续认证。
seastar::future<Connection::auth_result_t>
Connection::do_auth(Connection::request_t what) {
  return seastar::repeat_until_value(
    // 循环闭包持有本对象，跨轮等待时无需依赖活动连接槽位。
    [this, life_extender=shared_from_this(), what]() {
    return do_auth_single(what);
  });
}

// 用地图请求触发网络握手，另等协议回调通知选址流程。
seastar::future<Connection::auth_result_t> Connection::authenticate_v2()
{
  // 在首次发送前记录时间，完成回调据此初始化保活时间。
  auth_start = seastar::lowres_system_clock::now();
  // 地图回复走消息分发路径，这里等待的是握手结果。
  return conn->send(crimson::make_message<MMonGetMap>()).then([this] {
    // 若发送期间已关闭，直接返回取消，避免登记无人兑现的等待者。
    if (closed) {
      // close() came first and had no auth_done to cancel
      return seastar::make_ready_future<auth_result_t>(
        auth_result_t::canceled);
    }
    // 连接仍有效才创建由完成帧或关闭路径兑现的通知。
    auth_done.emplace();
    return auth_done->get_future();
  });
}

// 选择本地首选认证方法并按监视器握手格式编码身份。
auth::AuthClient::auth_request_t
Connection::get_auth_request(const EntityName& entity_name,
                             uint32_t want_keys)
{
  // choose method
  // 每次构造首帧都重新选择方法，先前记录的备选值不会直接沿用。
  auth_method = [&] {
    std::vector<crimson::auth::method_t> methods;
    // 只查询适用于当前对端类型的本地方法。
    auth_registry.get_supported_methods(conn->get_peer_type(), &methods);
    // 本地没有可提议的方法，无法构造首帧。
    if (methods.empty()) {
      logger().info("get_auth_request no methods is supported");
      throw crimson::auth::error("no methods is supported");
    }
    return methods.front();
  }();

  std::vector<uint32_t> modes;
  // 按所选方法取得连接模式偏好，供协议层连同首帧发送。
  auth_registry.get_supported_modes(conn->get_peer_type(), auth_method,
                                    &modes);
  logger().info("method {} preferred_modes {}", auth_method, modes);
  // 即使存在认证方法，也必须至少提供一种连接模式。
  if (modes.empty()) {
    throw crimson::auth::error("no modes is supported");
  }
  // 为这次首帧新建处理器，保存后续挑战所需的状态。
  auth = create_auth(auth_method, global_id, entity_name, want_keys);

  using ceph::encode;
  bufferlist bl;
  // initial request includes some boilerplate...
  // 线上的固定前缀依次为监视器认证模式、实体名和全局标识。
  encode((char)AUTH_MODE_MON, bl);
  encode(entity_name, bl);
  encode(global_id, bl);
  // and (maybe) some method-specific initial payload
  // 由所选协议在固定前缀之后追加特有内容。
  auth->build_initial_request(&bl);
  return {auth_method, modes, bl};
}

// 解析监视器要求继续握手的载荷并生成下一帧。
tuple<CryptoKey, Connection::secret_t, bufferlist>
Connection::handle_auth_reply_more(const ceph::buffer::list& payload)
{
  CryptoKey session_key;
  secret_t connection_secret;
  bufferlist reply;
  // 缺少与前一轮对应的处理器时无法延续握手。
  if (!auth) {
    // see do_auth_single()
    throw crimson::auth::error("no auth handler on this connection");
  }
  auto p = payload.cbegin();
  // 让处理器更新会话密钥和连接秘密，并决定是否还需请求。
  int r = auth->handle_response(0, p, &session_key,	&connection_secret);
  // 继续帧预期得到重试指示，据此准备并构造下一轮载荷。
  if (r == -EAGAIN) {
    auth->prepare_build_request();
    auth->build_request(reply);
    logger().info(" responding with {} bytes", reply.length());
    // 将密钥材料与待发送内容一起交回连接元数据维护方。
    return {session_key, connection_secret, reply};
  // 其余负值表示协议处理失败，抛给握手调用者。
  } else if (r < 0) {
    logger().error(" handle_response returned {}",  r);
    throw crimson::auth::error("unable to build auth");
  } else {
    logger().info("authenticated!");
    // 在继续帧中直接得到完成结果违反此处的状态约定，会终止进程。
    std::terminate();
  }
}

// 分别通知选址等待者握手已结束，并向协议层返回实际校验码。
tuple<CryptoKey, Connection::secret_t, int>
Connection::handle_auth_done(uint64_t new_global_id,
                             const ceph::buffer::list& payload)
{
  // 未建立处理器时无法验证完成帧，协议层收到对象缺失错误。
  if (!auth) {
    // see do_auth_single()
    logger().error("handle_auth_done: no auth handler on {}", *conn);
    // 若已登记等待者，先明确报告失败再释放通知对象。
    if (auth_done) {
      auth_done->set_value(auth_result_t::failure);
      auth_done.reset();
    }
    return {CryptoKey{}, secret_t{}, -ENOENT};
  }
  // 将监视器分配的全局标识同时写入连接和协议处理器。
  global_id = new_global_id;
  auth->set_global_id(global_id);
  auto p = payload.begin();
  CryptoKey session_key;
  secret_t connection_secret;
  // 解码最终载荷，取得用于后续网络会话的密钥材料。
  int r = auth->handle_response(0, p, &session_key, &connection_secret);
  // 只有零返回码才允许本连接成为后续出站凭证来源。
  authenticated = (r == 0);
  // 采用握手开始时刻作为保活确认基线，包含握手耗时。
  conn->set_last_keepalive_ack(auth_start);
  // 已有处理器时即使校验码非零也通知选址成功，协议层另查返回码。
  if (auth_done) {
    auth_done->set_value(auth_result_t::success);
    auth_done.reset();
  }
  // 将原始校验码交回二代协议，负值会使协议层中止握手。
  return {session_key, connection_secret, r};
}

// 按本地偏好从被拒方法之后寻找服务端允许的下一种方法。
int Connection::handle_auth_bad_method(uint32_t old_auth_method,
                                       int result,
                                       const std::vector<uint32_t>& allowed_methods,
                                       const std::vector<uint32_t>& allowed_modes)
{
  logger().info("old_auth_method {} result {} allowed_methods {}",
                old_auth_method, cpp_strerror(result), allowed_methods);
  std::vector<uint32_t> auth_supported;
  // 重新取得本地支持列表，以其顺序限定本轮搜索范围。
  auth_registry.get_supported_methods(conn->get_peer_type(), &auth_supported);
  auto p = std::find(auth_supported.begin(), auth_supported.end(),
                     old_auth_method);
  // 被拒的方法应当来自本地列表，否则不能从其后继续查找。
  assert(p != auth_supported.end());
  // 此处只求方法交集，未用对端允许的连接模式筛选。
  p = std::find_first_of(std::next(p), auth_supported.end(),
                         allowed_methods.begin(), allowed_methods.end());
  // 候选耗尽时同时向握手等待者报告异常并向协议层返回拒绝。
  if (p == auth_supported.end()) {
    logger().error("server allowed_methods {} but i only support {}",
                   allowed_methods, auth_supported);
    assert(auth_done);
    auth_done->set_exception(std::system_error(make_error_code(
      crimson::net::error::negotiation_failure)));
    return -EACCES;
  }
  // 记录备选并允许协议层重新请求首帧，实际方法仍由首帧构造决定。
  auth_method = *p;
  logger().info("will try {} next", auth_method);
  return 0;
}

// 先解除续期与握手等待，再对底层连接执行一次停用。
void Connection::close()
{
  logger().info("{}", __func__);
  // 空回复让已取得共享结果的续期循环以取消结束。
  auth_reply.set_value(Ref<MAuthReply>(nullptr));
  auth_reply = {};
  // 只有已登记的握手等待者才需要在这里兑现取消。
  if (auth_done) {
    auth_done->set_value(auth_result_t::canceled);
    auth_done.reset();
  }
  // 交换关闭标志使重复调用不会再次通知网络层下线。
  if (conn && !std::exchange(closed, true)) {
    conn->mark_down();
  }
}

// 比较底层对象地址，区分同一监视器上的新旧连接。
bool Connection::is_conn(const crimson::net::Connection& c) const
{
  ceph_assert(conn);
  return conn.get() == &c;
}

// 复制连接引用，让发送方可在调用期间持有网络对象。
crimson::net::ConnectionRef Connection::get_conn() {
  return conn;
}

// 接管重发用的命令副本，保留事务号供确认匹配。
Client::mon_command_t::mon_command_t(MURef<MMonCommand> req)
  : req(std::move(req))
{}

// 为 OSD 配置所需票据类型，并把定时回调和认证接口接到本客户端。
Client::Client(crimson::net::Messenger& messenger,
               crimson::common::AuthHandler& auth_handler)
  // currently, crimson is OSD-only
  : want_keys{CEPH_ENTITY_TYPE_MON |
              CEPH_ENTITY_TYPE_OSD |
              CEPH_ENTITY_TYPE_MGR},
    // 定时器只绑定回调，启动流程加载初始地图后才设置周期。
    timer{[this] { tick(); }},
    msgr{messenger},
    log_client{nullptr},
    // 注册表依赖成员上下文，验证通过后由外部处理器接收权限。
    auth_registry{&cct},
    auth_handler{auth_handler}
{}

// 沿用成员的移动语义，调用方仍须注意已绑定实例的回调。
Client::Client(Client&&) = default;
// 默认析构不等待在途任务，关停由显式停止流程负责。
Client::~Client() = default;

// 准备本地身份和监视器地址，在首次认证前开启周期重试。
seastar::future<> Client::start() {
  // 以当前分片配置中的实体名发起后续握手。
  entity_name = crimson::common::local_conf()->name;
  // 在检查是否支持 CephX 前刷新注册表。
  auth_registry.refresh_config();
  // 从版本零登记持续配置订阅，待会话打开后统一发送。
  sub.want("config", 0, 0);
  std::exception_ptr ep;
  try {
    // 先取得认证材料，再从本地配置构建首次选址所需的地图。
    co_await load_keyring();
    co_await monmap.build_initial(crimson::common::local_conf(), false);
    // 两次异步加载都可能让出执行权，停机后不能再启动定时器。
    if (stopped) {
      // stop() was called while we loaded the keyring or the monmap
      co_return;
    }
    // Tick before the first hunt ends, as the classic MonClient::init()
    // does, so that a hunt stuck on down monitors is replaced.
    // 将配置的秒数转换成低分辨率定时器使用的时长。
    auto interval =
      std::chrono::duration_cast<seastar::lowres_clock::duration>(
        std::chrono::duration<double>(
          local_conf().get_val<double>("mon_client_ping_interval")));
    // 首次选址尚未完成时也允许下一次定时回调替换停滞的候选。
    timer.arm_periodic(interval);
    // TODO: register rotate-key and wipe-rotating-secrets
    //       asock commands
    // 等待本轮选址及可能的会话初始化，无胜者时由定时器继续。
    co_await authenticate();
  } catch (...) {
    // 暂存原始异常，离开捕获块后才能异步等待清理。
    ep = std::current_exception();
  }
  // 启动失败也要排空可能已经由定时器发起的后台连接。
  if (ep) {
    // A tick may have started a hunt in the background: wait for it, as
    // the caller may not call stop() when start() fails.
    co_await stop();
    // 清理完成后把启动失败原因交回调用者。
    std::rethrow_exception(ep);
  }
}

// 仅为启用 CephX 的本地实体加载长期密钥。
seastar::future<> Client::load_keyring()
{
  // 不支持该方法时直接完成，避免要求其他认证方式也提供密钥文件。
  if (!auth_registry.is_supported_method(msgr.get_mytype(), CEPH_AUTH_CEPHX)) {
    return seastar::now();
  } else {
    // 先从密钥环加载，再把同一对象交给单独的密钥文件加载器。
    return crimson::auth::load_from_keyring(&keyring).then([](KeyRing* keyring) {
      return crimson::auth::load_from_keyfile(keyring);
    }).then([](KeyRing* keyring) {
      // 最后处理配置中直接提供的密钥，保留各阶段的异常传播。
      return crimson::auth::load_from_key(keyring);
    }).then([](KeyRing*) {
      // 调用者只等待加载完成，密钥环仍由客户端持有。
      return seastar::now();
    });
  }
}

// 同时检查出站票据和入站验证所需的轮换密钥。
seastar::future<> Client::_check_auth_tickets()
{
  // 汇合两条异步链，显式失败已在各自续期函数内处理。
  return seastar::when_all_succeed(
    active_con->renew_tickets(),
    active_con->renew_rotating_keyring()).then_unpack([] {
      logger().info("_check_auth_tickets: renewed tickets");
  });
}

// 将每个周期的连接维护工作登记到当前分片的门内。
void Client::tick()
{
  // 定时回调本身不等待网络操作，停机通过关门等待这些任务。
  gates.dispatch_in_background(__func__, *this, [this] {
    // 已有活动连接时并行安排日志发送、保活和认证材料检查。
    if (active_con) {
      return seastar::when_all_succeed(wait_for_send_log(),
                                       active_con->get_conn()->send_keepalive(),
                                       _check_auth_tickets()).discard_result();
    } else {
      // 没有活动连接就重启选址，即使上一轮仍有未完成的候选。
      assert(is_hunting());
      logger().info("{} continuing the hunt", __func__);
      return authenticate();
    }
  });
}

seastar::future<> Client::wait_for_send_log() {
  utime_t now = ceph_clock_now();
  if (now > last_send_log + cct._conf->mon_client_log_interval) {
    last_send_log = now;
    return send_log(log_flushing_t::NO_FLUSH);
  }
  return seastar::now();
}

seastar::future<> Client::send_log(log_flushing_t flush_flag) {
  if (log_client) {
    if (auto lm = log_client->get_mon_log_message(flush_flag); lm) {
      return send_message(std::move(lm));
    }
    more_log_pending = log_client->are_pending();
  }
  return seastar::now();
}

// 寻找状态由活动连接是否缺失定义，和候选数量无关。
bool Client::is_hunting() const {
  return !active_con;
}

// 区分本客户端接手的控制消息和需要交给其他分发器的消息。
std::optional<seastar::future<>>
Client::ms_dispatch(crimson::net::ConnectionRef conn, MessageRef m)
{
  bool dispatched = true;
  // 门内同步选择分支并取得处理结果，后续异步等待由门跟踪。
  gates.dispatch_in_background(__func__, *this, [this, conn, &m, &dispatched] {
    // we only care about these message types
    switch (m->get_type()) {
    // 地图可能改变当前监视器的成员资格和认证代次。
    case CEPH_MSG_MON_MAP:
      return handle_monmap(*conn, boost::static_pointer_cast<MMonMap>(m));
    // 续期回复需携带来源连接，以免投递给同地址的新会话。
    case CEPH_MSG_AUTH_REPLY:
      return handle_auth_reply(
	*conn, boost::static_pointer_cast<MAuthReply>(m));
    // 订阅确认只更新续订时间，不代表订阅的数据已经到达。
    case CEPH_MSG_MON_SUBSCRIBE_ACK:
      return handle_subscribe_ack(
	boost::static_pointer_cast<MMonSubscribeAck>(m));
    // 版本查询用回复内的句柄唤醒原调用者。
    case CEPH_MSG_MON_GET_VERSION_REPLY:
      return handle_get_version_reply(
	boost::static_pointer_cast<MMonGetVersionReply>(m));
    // 命令确认携带事务号和返回数据，交由未完成命令表匹配。
    case MSG_MON_COMMAND_ACK:
      return handle_mon_command_ack(
	boost::static_pointer_cast<MMonCommandAck>(m));
    case MSG_LOGACK:
      return handle_log_ack(
	boost::static_pointer_cast<MLogAck>(m));
    // 先应用监视器配置，再通知等待配置的启动流程。
    case MSG_CONFIG:
      return handle_config(
	boost::static_pointer_cast<MConfig>(m));
    default:
      // 未识别的类型留给后续分发器，例如由 OSD 自行接收地图数据。
      dispatched = false;
      return seastar::now();
    }
  });
  // 就绪结果表示消息已被接手，后台处理可能仍在等待网络。
  return (dispatched ? std::make_optional(seastar::now()) : std::nullopt);
}

// 在当前候选中查找拥有指定网络对象的会话。
std::vector<seastar::shared_ptr<Connection>>::iterator
Client::find_pending_conn(const crimson::net::Connection& conn)
{
  // By the net connection, not the peer address, as the classic MonClient
  // does. See: https://tracker.ceph.com/issues/84453
  // 逐个比对对象身份，旧连接的回调不能按地址命中新候选。
  return std::find_if(pending_conns.begin(), pending_conns.end(),
                      [&conn](auto& mc) {
                        return mc->is_conn(conn);
                      });
}

// 根据被重置连接的身份决定只移除候选还是重建整个会话。
void Client::ms_handle_reset(crimson::net::ConnectionRef conn, bool /* is_replace */)
{
  // 将重连过程纳入当前分片的在途计数，重置通知无需阻塞等待。
  gates.dispatch_in_background(__func__, *this, [this, conn] {
    // 先检查尚在握手的候选，重置原因标志不参与选择。
    auto found = find_pending_conn(*conn);
    if (found != pending_conns.end()) {
      logger().warn("pending conn reset by {}", conn->get_peer_addr());
      // 先解除该候选的握手等待，再移除列表引用，其他候选继续。
      (*found)->close();
      pending_conns.erase(found);
      return seastar::now();
    // 只有当前胜者被重置才需要替换活动会话。
    } else if (active_con && active_con->is_conn(*conn)) {
      logger().warn("active conn reset {}", conn->get_peer_addr());
      // 自动重新选址，取得开启权后才执行一次恢复流程。
      return reopen_session(-1).then([this](bool opened) {
        if (opened) {
          return on_session_opened();
        } else {
          // 未连上或其他轮次已接手时不重复通知上层。
          return seastar::now();
        }
      });
    } else {
      // 忽略已被替换或从未受本客户端管理的连接。
      return seastar::now();
    }
  });
}

// 向服务端握手流程提供当前对端类型允许的认证方法。
std::vector<uint32_t>
Client::get_supported_auth_methods(int peer_type)
{
    std::vector<uint32_t> methods;
    // 此处只取方法列表，连接模式在选定方法后另查。
    auth_registry.get_supported_methods(peer_type, &methods, nullptr);
    return methods;
}

// 根据对端类型和已选方法列出可接受的连接模式。
std::vector<uint32_t>
Client::get_supported_con_modes(int peer_type,
				uint32_t auth_method)
{
    std::vector<uint32_t> modes;
    // 交给注册表按本地配置过滤可用模式。
    auth_registry.get_supported_modes(peer_type, auth_method, &modes);
    return modes;
}

// 让注册表在对端偏好和本地允许范围内确定连接模式。
uint32_t Client::pick_con_mode(int peer_type,
                               uint32_t auth_method,
                               const std::vector<uint32_t>& preferred_modes)
{
  return auth_registry.pick_mode(peer_type, auth_method, preferred_modes);
}

// 取得注册表管理的验证器，调用方需处理无对应实现的情形。
AuthAuthorizeHandler* Client::get_auth_authorize_handler(int peer_type,
                                                         int auth_method)
{
  return auth_registry.get_handler(peer_type, auth_method);
}


// 在认证分片上验证入站凭证，返回值决定协议层完成、继续或拒绝握手。
int Client::handle_auth_request(crimson::net::Connection &conn,
                                AuthConnectionMeta &auth_meta,
                                bool more,
                                uint32_t auth_method,
                                const ceph::bufferlist& payload,
                                uint64_t *p_peer_global_id,
                                ceph::bufferlist *reply)
{
  // 首字节标识认证模式，空载荷不能读取该字段。
  if (payload.length() == 0) {
    return handle_auth_failure();
  }
  // 把模式存到本次连接元数据，后续只接受凭证认证范围内的值。
  auth_meta.auth_mode = payload[0];
  if (auth_meta.auth_mode < AUTH_MODE_AUTHORIZER ||
      auth_meta.auth_mode > AUTH_MODE_AUTHORIZER_MAX) {
    return handle_auth_failure();
  }
  // 按对端类型和协商的方法查找验证器。
  AuthAuthorizeHandler* ah = get_auth_authorize_handler(conn.get_peer_type(),
                                                        auth_method);
  // 缺少协议实现时明确报告不支持，区别于凭证校验失败。
  if (!ah) {
    logger().error("no AuthAuthorizeHandler found for auth method: {}",
                   auth_method);
    return -EOPNOTSUPP;
  }
  // 默认允许验证器通过连接元数据写回挑战，供下一轮使用。
  auto authorizer_challenge = &auth_meta.authorizer_challenge;
  // 跳过挑战时传空指针，验证器不能经此参数创建挑战。
  if (auth_meta.skip_authorizer_challenge) {
    logger().info("skipping challenge on {}", conn);
    authorizer_challenge = nullptr;
  }
  // 入站验证依赖当前连接的密钥，只有留存的旧认证会话时也返回忙。
  if (!active_con) {
    logger().info("auth request during inactivity period");
    // let's instruct the client to come back later
    return -EBUSY;
  }
  // 保存调用前是否已有挑战，稍后据此识别本轮新生成的挑战。
  bool was_challenge = (bool)auth_meta.authorizer_challenge;
  EntityName name;
  AuthCapsInfo caps_info;
  // 用活动会话的密钥校验载荷，输出对端身份、权限和握手回复。
  bool is_valid = ah->verify_authorizer(
    &cct,
    active_con->get_keys(),
    payload,
    // 按当前连接要求的长度生成连接秘密，结果与会话密钥写入元数据。
    auth_meta.get_connection_secret_length(),
    reply,
    &name,
    p_peer_global_id,
    &caps_info,
    &auth_meta.session_key,
    &auth_meta.connection_secret,
    authorizer_challenge);
  // 只有验证通过才把实体名和权限交给上层，并让协议层发送完成帧。
  if (is_valid) {
    auth_handler.handle_authentication(name, caps_info);
    return 1;
  }
  // 仅首轮从无到有生成挑战才允许继续，避免无效应答反复触发挑战。
  if (!more && !was_challenge && auth_meta.authorizer_challenge) {
    logger().info("added challenge on {}", conn);
    return 0;
  } else {
    logger().info("bad authorizer on {}", conn);
    // 未能通过且不满足继续条件时执行配置的认证失败策略。
    return handle_auth_failure();
  }
}

// 二代协议通过 call_auth 在消息器指定的认证分片调用此接口。
auth::AuthClient::auth_request_t
Client::get_auth_request(crimson::net::Connection &conn,
                         AuthConnectionMeta &auth_meta)
{
  logger().info("get_auth_request(conn={}, auth_method={})",
                conn, auth_meta.auth_method);
  // connection to mon?
  // 访问监视器时必须找到仍在选址的候选，访问其他服务则使用已有票据。
  if (conn.get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    auto found = find_pending_conn(conn);
    // 已被新一轮选址淘汰的连接不能再初始化认证处理器。
    if (found == pending_conns.end()) {
      throw crimson::auth::error{"unknown connection"};
    }
    // 用本地实体名和服务集合构造候选自己的握手首帧。
    return (*found)->get_auth_request(entity_name, want_keys);
  } else {
    // generate authorizer from the last mon session that authenticated
    // 尚无任何通过校验的会话时不能签发出站服务凭证。
    if (!auth_con) {
      logger().error("get_auth_request: no mon session has authenticated,"
                     " cannot build an authorizer for {}", conn);
      throw crimson::auth::error("no auth available");
    }
    // 活动会话中断期间仍可尝试使用最近保留的认证状态。
    if (!active_con) {
      logger().info("get_auth_request: no mon session, building the"
                    " authorizer for {} from the last session", conn);
    }
    // 按目标服务类型取票构造凭证，留有会话也可能构造失败。
    auto authorizer = auth_con->get_authorizer(conn.get_peer_type());
    if (!authorizer) {
      logger().error("failed to build_authorizer for type {}",
                     ceph_entity_type_name(conn.get_peer_type()));
      throw crimson::auth::error("unable to build auth");
    }
    // 将凭证所有权移交本次握手，后续挑战和最终校验复用它。
    auth_meta.authorizer.reset(authorizer);
    auth_meta.auth_method = authorizer->protocol;
    vector<uint32_t> modes;
    // 按凭证实际使用的协议取得可供对端选择的连接模式。
    auth_registry.get_supported_modes(conn.get_peer_type(),
                                      auth_meta.auth_method,
                                      &modes);
    // 协议层将方法、模式列表和凭证内容编码成请求帧。
    return {authorizer->protocol, modes, authorizer->bl};
  }
}

// 将继续认证载荷交给候选处理器或当前连接已有的服务凭证。
ceph::bufferlist Client::handle_auth_reply_more(crimson::net::Connection &conn,
                                                AuthConnectionMeta &auth_meta,
                                                const bufferlist& bl)
{
  // 监视器的多轮握手每次都要复查候选是否仍然存在。
  if (conn.get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    auto found = find_pending_conn(conn);
    // 被淘汰后到达的继续帧不能转给另一候选。
    if (found == pending_conns.end()) {
      throw crimson::auth::error{"unknown connection"};
    }
    bufferlist reply;
    // 密钥留在连接元数据中，只将下一轮请求载荷交回网络层。
    tie(auth_meta.session_key, auth_meta.connection_secret, reply) =
      (*found)->handle_auth_reply_more(bl);
    return reply;
  } else {
    // authorizer challenges
    // the challenge needs only the authorizer, not a mon session
    // 服务端挑战依赖首帧留下的凭证，缺失时无法继续。
    if (!auth_meta.authorizer) {
      logger().error("handle_auth_reply_more: no authorizer for {}", conn);
      throw crimson::auth::error("no auth available");
    }
    // 将挑战合入原凭证并返回更新后的编码内容。
    auth_meta.authorizer->add_challenge(&cct, bl);
    return auth_meta.authorizer->bl;
  }
}

// 校验完成帧并把后续网络会话需要的密钥交回协议层。
int Client::handle_auth_done(crimson::net::Connection &conn,
                             AuthConnectionMeta &auth_meta,
                             uint64_t global_id,
                             uint32_t /*con_mode*/,
                             const bufferlist& bl)
{
  // 监视器完成帧携带分配给本实体的全局标识。
  if (conn.get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    auto found = find_pending_conn(conn);
    // 找不到原候选时返回对象缺失，防止旧完成帧改变新会话。
    if (found == pending_conns.end()) {
      return -ENOENT;
    }
    int r = 0;
    // 同时接收候选解析出的密钥和校验码，原样返回校验码。
    tie(auth_meta.session_key, auth_meta.connection_secret, r) =
      (*found)->handle_auth_done(global_id, bl);
    return r;
  } else {
    // verify authorizer reply
    auto p = bl.begin();
    // 非监视器连接使用首帧凭证验证对端回复并提取连接秘密。
    if (!auth_meta.authorizer->verify_reply(p, &auth_meta.connection_secret)) {
      logger().error("failed verifying authorizer reply");
      return handle_auth_failure();
    }
    // 回复可信后才把凭证持有的会话密钥交给协议层。
    auth_meta.session_key = auth_meta.authorizer->session_key;
    return 0;
  }
}

 // Handle server's indication that the previous auth attempt failed
// 将监视器的方法拒绝转给对应候选，其他服务走统一失败策略。
int Client::handle_auth_bad_method(crimson::net::Connection &conn,
                                   AuthConnectionMeta &auth_meta,
                                   uint32_t old_auth_method,
                                   int result,
                                   const std::vector<uint32_t>& allowed_methods,
                                   const std::vector<uint32_t>& allowed_modes)
{
  // 只有监视器握手在此实现了备选方法搜索。
  if (conn.get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    auto found = find_pending_conn(conn);
    // 仍在选址列表中才允许尝试其他方法。
    if (found != pending_conns.end()) {
      return (*found)->handle_auth_bad_method(
	old_auth_method, result,
	allowed_methods, allowed_modes);
    } else {
      // 迟到的拒绝帧无法关联候选，通知协议层停止本次协商。
      return -ENOENT;
    }
  } else {
    // huh...
    logger().info("hmm, they didn't like {} result {}",
                  old_auth_method, cpp_strerror(result));
    // 非监视器凭证被拒时不在这里重新向监视器申请票据。
    return handle_auth_failure();
  }
}

// 应用监视器地图后复查会话目标和认证材料是否仍有效。
seastar::future<> Client::handle_monmap(crimson::net::Connection &conn,
                                        Ref<MMonMap> m)
{
  // 解码会覆盖原地图，先保留认证代次作为失效判据。
  const auto old_auth_epoch = monmap.auth_epoch;

  // 就地替换地图，后续成员查找及重选都使用新地址表。
  monmap.decode(m->monmapbl);
  // 以消息来源地址定位成员，避免依赖更新前的排名。
  const auto peer_addr = conn.get_peer_addr();
  auto cur_mon = monmap.get_name(peer_addr);
  logger().info("got monmap {}, mon.{}, is now rank {}",
                 monmap.epoch, cur_mon, monmap.get_rank(cur_mon));
  // 将收到的地图版本反馈给订阅状态机，推进后续请求位置。
  sub.got("monmap", monmap.get_epoch());

  // 来源地址已经不在新地图内时按新成员表重新选址。
  if (monmap.get_addr_name(peer_addr, cur_mon) == false) {
    logger().warn("mon.{} went away", cur_mon);
    bool opened = co_await reopen_session(-1);
    // 只有取得开启权才恢复队列和订阅，等待期间活动连接可能改变。
    if (opened) {
      co_await on_session_opened();
    }
  }

  // 只在认证代次严格增加时废弃旧票据，普通地图更新无需清空。
  if (old_auth_epoch < monmap.auth_epoch) {
    logger().warn("mon.{} auth epoch has changed: "
                  "invalidating tickets and rotating secrets", cur_mon);
    // 同时清理留存会话和可能不同的活动会话。
    co_await _wipe_secrets_and_tickets();
  }

  // TODO: we can probably renew tickets only if the session was reopened
  // 重新读取当前连接状态，即使清理路径已检查过票据也可能再检查一次。
  if (active_con) {
    logger().info("handle_monmap: renewing tickets");
    co_await _check_auth_tickets();
  }
}

// 仅把认证消息交给与来源网络对象一致的候选或活动连接。
seastar::future<> Client::handle_auth_reply(crimson::net::Connection &conn,
                                            Ref<MAuthReply> m)
{
  logger().info("handle_auth_reply {} returns {}: {}",
                conn, *m, (int)m->result);
  // 优先检查候选，候选收到回复时只唤醒它自己的等待者。
  auto found = find_pending_conn(conn);
  if (found != pending_conns.end()) {
    return (*found)->handle_auth_reply(m);
  // 排除已被替换的活动连接，避免旧回复唤醒新的续期循环。
  } else if (active_con && active_con->is_conn(conn)) {
    // 活动连接发布回复后再检查两类认证材料是否仍需补充。
    return active_con->handle_auth_reply(m).then([this] {
      return _check_auth_tickets();
    });
  } else {
    logger().error("unknown auth reply from {}", conn.get_peer_addr());
    // 未匹配的迟到回复直接丢弃，分发任务正常结束。
    return seastar::now();
  }
}

// 将确认中的秒数交给订阅状态机，按发送时刻计算半周期续订时间。
seastar::future<> Client::handle_subscribe_ack(Ref<MMonSubscribeAck> m)
{
  sub.acked(m->interval);
  return seastar::now();
}

// 登记可跨会话重发的地图版本查询，返回等待实际回复的结果。
Client::get_version_t Client::get_version(const std::string& map)
{
  // 关停后不再建立等待者，启动流程可捕获此异常并放弃启动。
  if (stopped) {
    return seastar::make_exception_future<std::tuple<version_t, version_t>>(
      crimson::common::system_shutdown_exception());
  }
  // 在独立的版本查询编号空间内分配新句柄。
  auto tid = ++last_version_req_id;
  // 先保存地图名和完成通知，保证重发时还能找到原调用者。
  auto& req = version_reqs[tid];
  req.what = map;
  // 发送前取得等待结果，后续由回复分发或关停流程兑现。
  auto result = req.result.get_future();
  // with no session yet, on_session_opened() sends it
  // 会话已允许直发才立即查询，否则开会话流程会遍历此表。
  if (active_con && ready_to_send) {
    send_version_req(tid, map);
  }
  return result;
}

// 按原句柄重建查询消息，使不同会话的回复都能结束同一次等待。
void Client::send_version_req(ceph_tid_t tid, const std::string& what)
{
  // 每次发送创建新消息，请求表只需保存查询条件。
  auto m = crimson::make_message<MMonGetVersion>();
  // 监视器在回复中回显句柄，地图名指定要查询的版本范围。
  m->handle = tid;
  m->what = what;
  // a request lost with the session is sent again by on_session_opened()
  // 不用发送结果兑现查询，未答复的记录留给下次开会话重发。
  std::ignore = active_con->get_conn()->send(std::move(m));
}

// 按回复句柄一次性交付最新和最老可用版本。
seastar::future<>
Client::handle_get_version_reply(Ref<MMonGetVersionReply> m)
{
  // 跨会话重发可能产生重复回复，只有仍在表中的句柄可以兑现。
  if (auto found = version_reqs.find(m->handle);
      found != version_reqs.end()) {
    auto& result = found->second.result;
    logger().trace("{}: {} returns {}",
                 __func__, m->handle, m->version);
    // 返回顺序为最新在前、最老在后，OSD 启动时会按此顺序解包。
    result.set_value(std::make_tuple(m->version, m->oldest_version));
    // 兑现后移除记录，后续同句柄回复只会产生告警。
    version_reqs.erase(found);
  } else {
    logger().warn("{}: version request with handle {} not found",
                __func__, m->handle);
  }
  return seastar::now();
}

// 将监视器命令确认交付给事务号相符的调用者。
seastar::future<> Client::handle_mon_command_ack(Ref<MMonCommandAck> m)
{
  // 取出监视器回显的事务号，不能假定确认按提交顺序到达。
  const auto tid = m->get_tid();
  // 遍历保留的命令副本，找到首个事务号匹配的未完成命令。
  if (auto found = std::find_if(mon_commands.begin(),
                                mon_commands.end(),
                                [tid](auto& cmd) {
                                  return cmd.req->get_tid() == tid;
                                });
      found != mon_commands.end()) {
    auto& command = *found;
    logger().trace("{} {}", __func__, tid);
    // 连同状态码和文本一起移交二进制输出，避免再复制数据。
    command.result.set_value(std::make_tuple(m->r, m->rs, std::move(m->get_data())));
    // 删除重发副本，重复确认或关停后到达的确认不再交付。
    mon_commands.erase(found);
  } else {
    logger().warn("{} {} not found", __func__, tid);
  }
  return seastar::now();
}

seastar::future<> Client::handle_log_ack(Ref<MLogAck> m)
{
  if (log_client) {
    return log_client->handle_log_ack(m).then([this] {
      if (more_log_pending) {
        return send_log(log_flushing_t::NO_FLUSH);
      } else {
        return seastar::now();
      }
    });
  }
  return seastar::now();
}

// 将配置应用完成作为引导等待者可以继续的条件。
seastar::future<> Client::handle_config(Ref<MConfig> m)
{
  // 即使无人等待也更新配置，应用失败时不会执行成功续体。
  return crimson::common::local_conf().set_mon_vals(m->config).then([this] {
    // 仅在已有引导等待者时通知，未登记时不缓存此次通知。
    if (config_updated) {
      config_updated->set_value();
    }
  });
}

// 按监视器公布的顺序选取首个二代协议地址。
static entity_addr_t choose_client_addr(
  const entity_addrvec_t& my_addrs,
  const entity_addrvec_t& client_addrs)
{
  // here is where we decide which of the addrs to connect to.  always prefer
  // the first one, if we support it.
  // 逐个跳过旧协议地址，当前实现未使用本机地址列表筛选地址族。
  for (const auto& a : client_addrs.v) {
    if (a.is_msgr2()) {
      // FIXME: for ipv4 vs ipv6, check whether local host can handle ipv6 before
      // trying it?  for now, just pick whichever is listed first.
      return a;
    }
  }
  // 空地址表示没有可用入口，供候选筛选和实际连接两处判断。
  return entity_addr_t{};
}

// 在可用监视器中按优先级分组，再随机限制本轮并行数量。
std::vector<unsigned> Client::get_random_mons(unsigned n) const
{
  // Only monitors with a msgr2 address: a v1-only "-legacy" entry must not
  // take one of the n places.
  // 候选暂存当前地图排名与优先级，后续按排名取回地址。
  std::vector<std::pair<unsigned, uint16_t>> usable; // rank, priority
  // 遍历地图成员，先排除无二代协议地址的条目再比较优先级。
  for (const auto& [name, info] : monmap.mon_info) {
    if (choose_client_addr(msgr.get_myaddrs(), info.public_addrs) !=
        entity_addr_t{}) {
      usable.emplace_back(monmap.get_rank(name), info.priority);
    }
  }
  // 无候选只告警，后续返回空列表并由周期任务再次尝试。
  if (usable.empty()) {
    logger().warn("{}: no monitor in the monmap has a msgr2 address", __func__);
  }
  // 以最大值为初值，扫描所有可用成员取数值最小的优先级。
  uint16_t min_priority = std::numeric_limits<uint16_t>::max();
  for (const auto& [rank, priority] : usable) {
    min_priority = std::min(min_priority, priority);
  }
  vector<unsigned> ranks;
  // 第二遍仅保留同属最小优先级的排名，不用其他组补足名额。
  for (const auto& [rank, priority] : usable) {
    if (priority == min_priority) {
      ranks.push_back(rank);
    }
  }
  // 每轮重新播种并打乱同组成员，截取前缀时不重复抽取。
  std::random_device rd;
  std::default_random_engine rng{rd()};
  std::shuffle(ranks.begin(), ranks.end(), rng);
  // 零表示不限数量，上限超过可用数量时也返回整组。
  if (n == 0 || n > ranks.size()) {
    return ranks;
  } else {
    // 以半开区间取前若干个排名，限制本轮同时尝试的连接数。
    return {ranks.begin(), ranks.begin() + n};
  }
}

// 发起自动选址，并让唯一取得开启权的调用恢复会话。
seastar::future<> Client::authenticate()
{
  // 负排名启用配置控制的并行选择。
  return reopen_session(-1).then([this](bool opened) {
    // 真值表示需要本轮负责初始化，假值也可能是另一轮已接手。
    if (opened) {
      return on_session_opened();
    } else {
      return seastar::now();
    }
  });
}

// 认证代次推进后清理可能分属两个会话的认证材料。
seastar::future<> Client::_wipe_secrets_and_tickets()
{
  logger().info("{} wiping rotating secrets and invalidating tickets", __func__);
  // 即使当前正在重连，也要清掉用于出站认证的旧票据。
  if (auth_con) {
    auth_con->_wipe_secrets_and_tickets();
  }
  // 活动连接与留存连接可能相同，仅在不同对象上再执行一次清理。
  if (active_con && active_con != auth_con) {
    active_con->_wipe_secrets_and_tickets();
  }
  // 无活动会话就等待下一轮重新认证，此时没有续期通道。
  if (!active_con) {
    // hunting: the next session authenticates afresh
    return seastar::now();
  }
  // 尚有活动连接时立即尝试补齐票据和轮换密钥。
  return _check_auth_tickets();
}


// 将所有停止请求汇合到首次发起的异步关停流程。
seastar::future<> Client::stop()
{
  // start() calls it when it fails, and the caller may call it again
  // 只有首次调用负责取消等待和关闭各分片的门。
  if (!stopped) {
    stopped.emplace(do_stop());
  }
  // 每个调用者取得独立的等待结果，共享同一次关停的完成状态。
  return stopped->get_future();
}

// 先解除可能阻塞后台任务的等待，再排空各分片的回调。
seastar::future<> Client::do_stop()
{
  logger().info("{}", __func__);
  // Release first what waits for a mon session that will not come, as the
  // classic MonClient::shutdown() does: the gates may wait for it.
  logger().info("{}: discarding {} pending message(s), cancelling {} version"
                " request(s) and {} command(s)", __func__,
                pending_messages.size(), version_reqs.size(),
                mon_commands.size());
  // 逐个解除排队消息的发送等待，消息本身不会再交给网络。
  for (auto& m : pending_messages) {
    m.pr.set_value();
  }
  // 释放丢弃的消息，防止随后开会话时再次取出。
  pending_messages.clear();
  // 每个版本查询都以关停异常结束，让等待版本的启动协程退出。
  for (auto& [tid, req] : version_reqs) {
    req.result.set_exception(crimson::common::system_shutdown_exception());
  }
  // 移除所有查询句柄，晚到回复无法再次兑现。
  version_reqs.clear();
  // 命令使用普通结果报告取消，文本和二进制输出均为空。
  for (auto& command : mon_commands) {
    command.result.set_value(
      std::make_tuple(-ECANCELED, std::string{}, ceph::bufferlist{}));
  }
  // 销毁命令重发副本，随后不再补发这些命令。
  mon_commands.clear();
  // 先发起各分片关门，暂不等待，以便继续取消门内任务依赖的握手。
  auto fut = gates.close_all();
  // 停止产生新的周期维护工作，并阻止走直发路径。
  timer.cancel();
  ready_to_send = false;
  // 逐个关闭候选以唤醒并行选址中的等待者，列表项此时仍可能存在。
  for (auto& pending_con : pending_conns) {
    pending_con->close();
  }
  // 主动解除活动连接上的续期等待，避免关门一直等待网络回复。
  if (active_con) {
    active_con->close();
  }
  // 无论关门成功或异常，都在门内任务结束后释放留存认证引用。
  return fut.finally([this] {
    // after the gates close, so that no reopen_session() sets it again
    auth_con = nullptr;
  });
}

// 替换旧一轮连接并行尝试新候选，返回本轮是否应执行会话恢复。
seastar::future<bool> Client::reopen_session(int rank)
{
  logger().info("{} to mon.{}", __func__, rank);
  // 先关闭直发入口，让重连期间的新消息进入等待队列。
  ready_to_send = false;
  // 已有胜者时停用其网络连接，保留独立的最近认证引用。
  if (active_con) {
    active_con->close();
    active_con = nullptr;
    // 旧会话即使尚未执行开启回调也不能再被领取。
    session_to_open = false;
    // 晋升胜者时应已移除所有候选，两个集合不能同时占用。
    ceph_assert(pending_conns.empty());
  } else {
    // 尚未选出胜者时逐个取消旧握手，旧回调仍可持有这些对象。
    for (auto& pending_con : pending_conns) {
      pending_con->close();
    }
    // 清空旧列表，使迟到的成功通知无法通过候选身份复查。
    pending_conns.clear();
  }
  vector<unsigned> mons;
  // 非负排名只尝试指定成员，地址兼容性留到连接前检查。
  if (rank >= 0) {
    mons.push_back(rank);
  } else {
    // 自动选址读取本轮并行上限，零允许尝试整个最优组。
    const auto parallel =
      crimson::common::local_conf().get_val<uint64_t>("mon_client_hunt_parallel");
    mons = get_random_mons(parallel);
  }
  // 按候选数预留容量，再并行发起同一轮的各条握手。
  pending_conns.reserve(mons.size());
  return seastar::parallel_for_each(mons, [this](auto rank) {
    // 根据当前地图排名取地址，并再次筛选二代协议入口。
    auto peer = choose_client_addr(msgr.get_myaddrs(),
                                   monmap.get_addrs(rank));
    // 指定成员也可能只有旧协议地址，跳过它不阻止其他尝试。
    if (peer == entity_addr_t{}) {
      // crimson msgr only uses the first bound addr
      logger().warn("mon.{} does not have an addr compatible with me", rank);
      return seastar::now();
    }
    logger().info("connecting to mon.{}", rank);
    // 消息器返回网络连接引用，此时尚未取得认证结果。
    auto conn = msgr.connect(peer, CEPH_ENTITY_TYPE_MON);
    // 在触发握手前登记候选，协议回调才能按网络对象找到它。
    auto& mc = pending_conns.emplace_back(
      seastar::make_shared<Connection>(auth_registry, conn, &keyring));
    assert(conn->get_peer_addr().is_msgr2());
    // 续体按值持有候选，即使后续选址清空列表也能安全复查。
    return mc->authenticate_v2().then([mc, this](auto result) {
      // 仅握手报告成功时尝试晋升，失败或取消不抢占其他候选。
      if (result == Connection::auth_result_t::success) {
        _finish_auth(mc);
      }
      logger().debug("reopen_session mon connection attempts complete");
    // 单条连接的异常继续向并行等待者传播，区别于普通取消结果。
    }).handle_exception([](auto ep) {
      logger().error("mon connections failed with ep {}", ep);
      return seastar::make_exception_future(ep);
    });
  // 等待本轮各尝试正常结束，再检查可能已由交叠轮次更新的状态。
  }).then([this] {
    // 尚无胜者则无需恢复会话，后续周期仍可重新尝试。
    if (!active_con) {
      logger().warn("cannot establish the active_con with any mon");
      return false;
    }
    // Hunts can overlap: only the first to end after a connection was made
    // active opens the session, so on_session_opened() runs once.
    // 读取并清除开启标记，中间没有异步等待，交叠轮次只能领取一次。
    return std::exchange(session_to_open, false);
  });
}

// 在握手回调恢复执行时复查候选资格并选出唯一活动连接。
void Client::_finish_auth(const seastar::shared_ptr<Connection>& mc)
{
  // 若已有胜者，迟到的成功回调不能替换当前连接。
  if (!is_hunting()) {
    // another connection has won the race
    return;
  }
  const auto peer = mc->get_conn()->get_peer_addr();
  // Promote mc itself, not another pending connection to the same address,
  // which may not have authenticated yet.
  // 按候选对象本身查找，不能将一次握手的结果授予同地址的另一连接。
  auto found = std::find(pending_conns.begin(), pending_conns.end(), mc);
  // 新一轮可能已删除候选，关停也可能只关闭连接而保留列表项。
  if (found == pending_conns.end() || mc->is_closed()) {
    // stop() closes the pending connections and leaves them in the list
    logger().info("mon.{} at {} is no longer pending, a newer hunt or stop() "
                  "closed it", monmap.get_name(peer), peer);
    return;
  }
  logger().info("found mon.{}", monmap.get_name(peer));

  // 晋升前要求没有活动会话且当前候选仍在列表内。
  ceph_assert(!active_con && !pending_conns.empty());
  // It's too early to toggle the `ready_to_send` flag. It will
  // be set atfer finishing the MAuth exchange and draining out
  // the `pending_messages` queue.
  // 转移胜者的持有引用，此时普通消息仍排队等待会话恢复。
  active_con = std::move(*found);
  // 最终载荷校验通过才替换凭证来源，避免丢失之前可用的认证状态。
  if (active_con->is_authenticated()) {
    auth_con = active_con;
  }
  // 留空胜者原槽位，下面关闭其余连接时据此跳过胜者。
  *found = nullptr;
  // 发布一次开启机会，交给最先完成并行等待的选址流程领取。
  session_to_open = true;
  // 遍历剩余非空候选，取消握手使各自的等待链能够退出。
  for (auto& conn : pending_conns) {
    if (conn) {
      conn->close();
    }
  }
  // 移除所有候选引用，未结束的续体仍持有各自的连接。
  pending_conns.clear();
}

// 保存可重发的命令副本，调用方最终等待监视器确认或本地取消。
Client::command_result_t
Client::run_command(std::string&& cmd,
                    bufferlist&& bl)
{
  // 停机后直接返回与在途命令取消相同的结果，不再分配事务号。
  if (stopped) {
    co_return std::make_tuple(-ECANCELED, std::string{}, ceph::bufferlist{});
  }
  // 用当前集群标识构造命令，避免把目标集群信息留给重发时决定。
  auto m = crimson::make_message<MMonCommand>(monmap.fsid);
  // 独立分配命令事务号，确认和重发都沿用此编号。
  auto tid = ++last_mon_command_id;
  m->set_tid(tid);
  // 接管命令文本和二进制输入，组成完整请求。
  m->cmd = {std::move(cmd)};
  m->set_data(std::move(bl));
  // 先登记副本并取走等待结果，再把原消息交给发送路径。
  auto fut = mon_commands.emplace_back(crimson::make_message<MMonCommand>(*m))
                 .result.get_future();
  // 发送等待解除后仍需等待命令结果，只有确认或取消才能兑现它。
  co_await send_message(std::move(m));
  co_return co_await std::move(fut);
}

// 根据当前会话是否允许直发选择移交网络或保留消息排队。
seastar::future<> Client::send_message(MessageURef m)
{
  // 停止后直接丢弃消息并正常解除发送等待，与清理旧队列的语义一致。
  if (stopped) {
    // as the messages that were waiting for a session when stop() came
    logger().debug("{}: stopped, discarding {}", __func__, m->get_type_name());
    return seastar::now();
  }
  // 已选出连接且旧队列排空时才允许直发，避免新消息越过旧消息。
  if (active_con && ready_to_send) {
    assert(pending_messages.empty());
    // 直发时把底层发送结果直接交给调用者。
    return active_con->get_conn()->send(std::move(m));
  } else {
    // 队尾记录同时持有消息和通知，开会话或关停时解除等待。
    auto& delayed = pending_messages.emplace_back(std::move(m));
    return delayed.pr.get_future();
  }
}

// 恢复会话发送能力，并按各类请求的完成条件重建在途工作。
seastar::future<> Client::on_session_opened()
{
  // A wait below can end after a newer session has opened, which runs its
  // own on_session_opened(): go on only with the session we were called for.
  // 持有本次会话引用跨越异步等待，供恢复执行时比较对象身份。
  const auto con = active_con;
  // 在开放普通发送前先尝试取得验证入站凭证所需的轮换密钥。
  co_await con->renew_rotating_keyring();
  // 若另一会话已接管，旧续体不能再动共享队列。
  if (active_con != con) {
    logger().info("on_session_opened {}: connection closed", __LINE__);
    co_return;
  }
  // 按排队顺序把积压消息移交当前网络连接。
  for (auto& m : pending_messages) {
    // 不等待底层发送结果，下一行就会唤醒对应发送者。
    (void) active_con->get_conn()->send(std::move(m.msg));
    m.pr.set_value();
  }
  // 先清空队列再允许直发，随后上层回调可立即提交新消息。
  pending_messages.clear();
  ready_to_send = true;
  // The mon answers on the session the request came on: send the
  // unanswered ones again, as their callers wait for the reply.
  // See: https://tracker.ceph.com/issues/84451
  // 遍历所有尚未兑现的版本查询，包含断线前已发和重连期间新建的请求。
  for (const auto& [tid, req] : version_reqs) {
    logger().info("{}: sending the {} version request {} again",
                  __func__, req.what, tid);
    // 保留原句柄和地图名，让新会话的回复仍能唤醒原调用者。
    send_version_req(tid, req.what);
  }
  // 经典 OSD 在连接通知中持锁补发，Crimson 的主分片回调按状态安排后台补发。
  if (session_opened_handler) {
    session_opened_handler();
  }
  // 将已发订阅补回待发集合，保留断线期间已修改的同名条目。
  if (sub.reload()) {
    co_await renew_subs();
  }
  // 续订可能让出执行权，再次核对会话后才能重发命令。
  if (active_con != con) {
    logger().info("on_session_opened {}: connection closed", __LINE__);
    co_return;
  }
  // 并行重发仍未确认的命令，此处只等发送，不等命令执行结果。
  co_await seastar::parallel_for_each(mon_commands,
    [this](auto &command) {
    // 每次以副本构造新消息，保留原记录供确认匹配或再次重连。
    return send_message(crimson::make_message<MMonCommand>(*command.req));
  });
}

// 按主题登记起点和标志，完全相同的已登记请求无需重发。
bool Client::sub_want(const std::string& what, version_t start, unsigned flags)
{
  return sub.want(what, start, flags);
}

// 收到满足起点的版本后，一次性订阅移除，持续订阅推进到下一版本。
void Client::sub_got(const std::string& what, version_t have)
{
  sub.got(what, have);
}

// 从待发和已发集合中删除主题，防止下次会话恢复它。
void Client::sub_unwant(const std::string& what)
{
  sub.unwant(what);
}

// 只在新增或提高订阅起点时同步更新标志，避免回退已请求的位置。
bool Client::sub_want_increment(const std::string& what,
                                version_t start,
                                unsigned flags)
{
  return sub.inc_want(what, start, flags);
}

// 将待发主题打包发送，发送等待解除后再更新本地订阅记录。
seastar::future<> Client::renew_subs()
{
  // 没有新增或重新加载的主题时无需构造空订阅消息。
  if (!sub.have_new()) {
    logger().warn("{} - empty", __func__);
    return seastar::now();
  }
  logger().trace("{}", __func__);

  // 为本批订阅复制待发集合，并附上本机短主机名。
  auto m = crimson::make_message<MMonSubscribe>();
  m->what = sub.get_subs();
  m->hostname = ceph_get_short_hostname();
  // 这一续体依赖发送路径的完成，独立的订阅确认由分发器处理。
  return send_message(std::move(m)).then([this] {
    // 将待发记录合并到已发集合并记录续订时间基准。
    sub.renewed();
  });
}

// 为配置引导创建一次性等待，由配置应用成功的回调兑现。
seastar::future<> Client::wait_for_config()
{
  // 可选对象在兑现后仍存在，因此同一客户端不能再次登记。
  assert(!config_updated);
  config_updated = seastar::promise<>();
  // 返回等待下一次配置应用的结果，先前的更新不会自动补发通知。
  return config_updated->get_future();
}

void Client::print(std::ostream& out) const
{
  out << "mon." << entity_name;
}

} // namespace crimson::mon
