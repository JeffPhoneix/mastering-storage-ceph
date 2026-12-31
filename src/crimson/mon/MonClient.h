// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/timer.hh>

#include "auth/AuthRegistry.h"
#include "auth/KeyRing.h"
#include "common/ceph_context.h"

#include "crimson/auth/AuthClient.h"
#include "crimson/auth/AuthServer.h"
#include "crimson/common/auth_handler.h"
#include "crimson/common/gated.h"
#include "crimson/net/Dispatcher.h"
#include "crimson/net/Fwd.h"

#include "mon/MonMap.h"

#include "mon/MonSub.h"

// 让分发器转换消息类型后仍能跨异步回调持有同一条消息。
template<typename Message> using Ref = boost::intrusive_ptr<Message>;
namespace crimson::net {
  class Messenger;
}

class LogClient;

struct AuthAuthorizeHandler;
class MAuthReply;
struct MMonMap;
struct MMonSubscribeAck;
struct MMonGetVersionReply;
struct MMonCommand;
struct MMonCommandAck;
struct MLogAck;
struct MConfig;

enum class log_flushing_t;

namespace crimson::mon {

// 每条候选网络连接各有一份握手状态，具体实现留在源文件内。
class Connection;

// OSD 将同一客户端注册为消息分发器和双向认证接口，主分片负责监视器会话。
class Client : public crimson::net::Dispatcher,
	       public crimson::auth::AuthClient,
	       public crimson::auth::AuthServer
{
  // 启动时从本地配置取得实体名，供各轮认证声明身份。
  EntityName entity_name;
  // 各连接的轮换密钥环借用这份长期密钥材料。
  KeyRing keyring;
  // 按实体类型组合所需服务票据，覆盖监视器、OSD 和管理器。
  const uint32_t want_keys;

  // 初始地址来自配置，收到监视器地图后按新成员表选址。
  MonMap monmap;
  // 选出连接后仍要排空旧消息，置位才允许新消息直发。
  bool ready_to_send = false;
  // 当前胜出的连接负责发送和入站凭证验证，重新选址期间可为空。
  seastar::shared_ptr<Connection> active_con;
  // The latest mon session that authenticated, kept between sessions to
  // build the authorizers for non-mon peers, as classic keeps its `auth`.
  // See: https://tracker.ceph.com/issues/84623
  // 保留最近通过校验的会话，让出站连接在重选监视器期间仍可构造凭证。
  seastar::shared_ptr<Connection> auth_con;
  // 并行尝试中的候选按连接对象匹配，允许同一地址先后出现不同连接。
  std::vector<seastar::shared_ptr<Connection>> pending_conns;
  // set when _finish_auth() makes a pending connection the active one, and
  // taken by the one reopen_session() that then opens its session
  // 多轮选址可能交叠，只有取走此标记的那一轮执行开会话回调。
  bool session_to_open = false;
  // 周期触发保活和续票，无活动连接时重新选址。
  seastar::timer<seastar::lowres_clock> timer;

  // 借用 OSD 提供的消息器发起监视器连接。
  crimson::net::Messenger& msgr;

  LogClient *log_client;
  bool more_log_pending = false;
  utime_t last_send_log;

  seastar::future<> send_log(log_flushing_t flush_flag);
  seastar::future<> wait_for_send_log();

  // commands
  // 查询结果依次为最新版本和仍可取得的最老版本。
  using get_version_t = seastar::future<std::tuple<version_t, version_t>>;

  // 保存跨会话重发所需的查询条件和原调用者的完成通知。
  struct version_req_t {
    // 地图名称随每次重发写回请求。
    std::string what;
    // 按回复中的句柄兑现，停机时改以关停异常结束。
    typename get_version_t::promise_type result;
  };
  // 先递增再分配，首次查询的句柄为一。
  ceph_tid_t last_version_req_id = 0;
  // each is sent again on every new session until it is answered, see
  // on_session_opened()
  // 以请求句柄索引尚未收到答复的查询，重发沿用原句柄。
  std::map<ceph_tid_t, version_req_t> version_reqs;
  // 用指定句柄发出一次查询，回复由分发器另行匹配。
  void send_version_req(ceph_tid_t tid, const std::string& what);

  // 会话可直发后同步调用，OSD 据自身状态安排补发启动消息或报告。
  std::function<void()> session_opened_handler;

  // 命令独立编号，首个事务号为一。
  ceph_tid_t last_mon_command_id = 0;
  // 命令结果依次携带返回码、文本说明和二进制输出。
  using command_result_t =
    seastar::future<std::tuple<std::int32_t, std::string, ceph::bufferlist>>;
  // 每条未确认命令同时保留重发副本和等待结果的通道。
  struct mon_command_t {
    // 原消息交给网络后仍可用这份副本按原事务号重发。
    MURef<MMonCommand> req;
    // 正常由命令确认兑现，关停也通过结果元组返回取消码。
    typename command_result_t::promise_type result;
    // 接管命令副本，等待者由入队方从同一记录取得。
    mon_command_t(MURef<MMonCommand> req);
  };
  // 收到对应确认才移除记录，开新会话时遍历剩余命令。
  std::vector<mon_command_t> mon_commands;

  // 按主题区分待发送与已发送订阅，断线后可恢复请求位置。
  MonSub sub;

public:
  // 借用消息器和认证结果接收方，构造时尚未开始连接。
  Client(crimson::net::Messenger&, crimson::common::AuthHandler&);
  // 提供移动构造，定时器回调在普通构造时绑定实例地址。
  Client(Client&&);
  // 析构使用成员默认清理，异步关停由调用者另行等待。
  ~Client();
  // 加载密钥和初始地图后启动周期任务，首轮结束时可能仍在寻找监视器。
  seastar::future<> start();
  // 重复调用共享首次关停结果，等待各分片已登记的后台工作退出。
  seastar::future<> stop();

  void set_log_client(LogClient *clog) {
    log_client = clog;
  }

  // 返回当前监视器地图中的集群标识，引用依附于本客户端。
  const uuid_d& get_fsid() const {
    return monmap.fsid;
  }
  // 等待地图版本回复，缺少可用会话时保留查询供开会话时发送。
  get_version_t get_version(const std::string& map);
  // Called on every new mon session, once messages can be sent on it, as
  // the classic ms_handle_connect() is for a mon connection.
  // 替换会话就绪通知，后续每次开会话都可触发。
  void set_session_opened_handler(std::function<void()> handler) {
    session_opened_handler = std::move(handler);
  }
  // 接管命令及输入，等待确认或关停返回取消结果。
  command_result_t run_command(std::string&& cmd,
                               bufferlist&& bl);
  // 接管消息，排队路径的完成只表示解除等待，关停时可能直接丢弃。
  seastar::future<> send_message(MessageURef);
  // 登记主题、起始版本和标志，返回是否新增或改变请求。
  bool sub_want(const std::string& what, version_t start, unsigned flags);
  // 报告已收到的版本，满足条件时推进起点或移除一次性订阅。
  void sub_got(const std::string& what, version_t have);
  // 同时删除本地待发和已发记录，不单独发送退订消息。
  void sub_unwant(const std::string& what);
  // 仅在新增主题或提高起始版本时采用传入标志。
  bool sub_want_increment(const std::string& what, version_t start, unsigned flags);
  // 发送待发订阅并更新本地记录，监视器确认另行到达。
  seastar::future<> renew_subs();
  // 为配置引导登记一次等待，配置应用完成后才通知。
  seastar::future<> wait_for_config();

  void print(std::ostream&) const;
private:
  // AuthServer methods
  // 按对端实体类型列出本地认证方法。
  std::vector<uint32_t> get_supported_auth_methods(int peer_type) final;
  // 列出该对端和认证方法可用的连接模式。
  std::vector<uint32_t> get_supported_con_modes(int peer_type,
						uint32_t auth_method) final;
  // 在对端偏好的模式中按注册表策略选择。
  uint32_t pick_con_mode(int peer_type,
			 uint32_t auth_method,
			 const std::vector<uint32_t>& preferred_modes) final;
  // 按对端和方法查找凭证验证器，缺失时返回空指针。
  AuthAuthorizeHandler* get_auth_authorize_handler(int peer_type,
						   int auth_method) final;
  // 入站验证返回一表示通过，零要求继续挑战，负值交给协议层处理。
  int handle_auth_request(crimson::net::Connection &conn,
			  AuthConnectionMeta &auth_meta,
			  bool more,
			  uint32_t auth_method,
			  const ceph::bufferlist& payload,
			  uint64_t *p_peer_global_id,
			  ceph::bufferlist *reply) final;

  // 为认证注册表及凭证校验提供上下文，先于注册表构造。
  crimson::common::CephContext cct; // for auth_registry
  // 按启动配置提供认证方法、连接模式与验证器。
  AuthRegistry auth_registry;
  // 借用上层处理器接收通过验证的实体名和权限。
  crimson::common::AuthHandler& auth_handler;

  // AuthClient methods
  // 出站访问监视器时发起握手，访问其他服务时提供票据凭证。
  crimson::auth::AuthClient::auth_request_t
  get_auth_request(crimson::net::Connection &conn,
		   AuthConnectionMeta &auth_meta) final;

   // Handle server's request to continue the handshake
  // 消费继续认证帧，更新连接元数据并返回下一轮载荷。
  ceph::bufferlist handle_auth_reply_more(crimson::net::Connection &conn,
					  AuthConnectionMeta &auth_meta,
					  const bufferlist& bl) final;

   // Handle server's indication that authentication succeeded
  // 校验完成帧并回填密钥，协议层根据返回码决定能否继续。
  int handle_auth_done(crimson::net::Connection &conn,
		       AuthConnectionMeta &auth_meta,
		       uint64_t global_id,
		       uint32_t con_mode,
		       const bufferlist& bl) final;

   // Handle server's indication that the previous auth attempt failed
  // 监视器拒绝方法时查找备选，其他服务拒绝时走认证失败策略。
  int handle_auth_bad_method(crimson::net::Connection &conn,
			     AuthConnectionMeta &auth_meta,
			     uint32_t old_auth_method,
			     int result,
			     const std::vector<uint32_t>& allowed_methods,
			     const std::vector<uint32_t>& allowed_modes) final;

private:
  // 汇合活动连接上的服务票据和轮换密钥检查。
  seastar::future<> _check_auth_tickets();

  // 将定时工作登记在当前分片的门内，供关停等待。
  void tick();

  // 已接手的消息立即返回就绪对象，空结果让后续分发器继续尝试。
  std::optional<seastar::future<>> ms_dispatch(crimson::net::ConnectionRef conn,
                                               MessageRef m) override;
  // 连接重置时移除对应候选，只有当前活动连接失效才重新选址。
  void ms_handle_reset(crimson::net::ConnectionRef conn, bool is_replace) override;

  // 更新地图后复查对端是否仍在成员表内及认证代次是否提高。
  seastar::future<> handle_monmap(crimson::net::Connection &conn,
				  Ref<MMonMap> m);
  // 按网络连接将续期回复交给仍在跟踪该连接的会话。
  seastar::future<> handle_auth_reply(crimson::net::Connection &conn,
				      Ref<MAuthReply> m);
  // 将确认携带的续订间隔交给订阅状态机。
  seastar::future<> handle_subscribe_ack(Ref<MMonSubscribeAck> m);
  // 按句柄结束版本等待，迟到的重复回复不会再次兑现。
  seastar::future<> handle_get_version_reply(Ref<MMonGetVersionReply> m);
  // 按事务号交付命令结果并移除重发副本。
  seastar::future<> handle_mon_command_ack(Ref<MMonCommandAck> m);
  seastar::future<> handle_log_ack(Ref<MLogAck> m);
  // 将监视器配置应用到配置代理后唤醒引导流程。
  seastar::future<> handle_config(Ref<MConfig> m);

  // 先检查轮换密钥，再排空队列、通知上层并恢复订阅和命令。
  seastar::future<> on_session_opened();

  // 本地支持 CephX 时依次加载各配置来源的密钥。
  seastar::future<> load_keyring();
  // 发起自动选址，只有取得开启权的调用才初始化会话。
  seastar::future<> authenticate();

  // 认证代次推进时清除留存凭证，活动会话随后尝试续期。
  seastar::future<> _wipe_secrets_and_tickets();

  // 仅以缺少活动连接判定寻找状态，候选列表可以为空。
  bool is_hunting() const;
  // @param rank, rank of the monitor to be connected, if it is less than 0,
  //              try to connect to all monitors in monmap, until one of them
  //              is connected.
  // @return true if a connection to monitor is established
  // 负数按优先级和并行上限选址，返回真表示本次负责打开会话。
  seastar::future<bool> reopen_session(int rank);
  // 从具备二代协议地址的最高优先级组抽取至多指定数量，零表示全取。
  std::vector<unsigned> get_random_mons(unsigned n) const;
  // 声明按排名和全局标识添加连接的接口，当前选址流程直接构造候选。
  seastar::future<> _add_conn(unsigned rank, uint64_t global_id);
  // 仅允许仍在候选列表且未关闭的胜者接管会话。
  void _finish_auth(const seastar::shared_ptr<Connection>& mc);
  // the pending mon connection that owns conn, if any
  // 以底层连接身份查找，未命中时返回候选容器尾迭代器。
  std::vector<seastar::shared_ptr<Connection>>::iterator
  find_pending_conn(const crimson::net::Connection& conn);
  // 每个分片分别跟踪在途回调，门只负责生命周期，不串行化会话修改。
  crimson::common::gate_per_shard gates;
  // set by the first stop(), which every later one waits for
  // 首次关停创建共享结果，其存在也阻止新请求继续排队。
  std::optional<seastar::shared_future<>> stopped;
  // 先释放业务等待者，再关闭连接并等待各分片的门排空。
  seastar::future<> do_stop();

  // messages that are waiting for the active_con to be available
  // 把待发消息和解除发送等待的通知绑定在同一队列项中。
  struct pending_msg_t {
    // 入队时转移消息所有权，调用者只保留等待结果。
    pending_msg_t(MessageURef m) : msg(std::move(m)) {}
    // 开会话时移交网络，关停时随队列清理释放。
    MessageURef msg;
    // 交给网络或因关停丢弃均可兑现，不能据此推断对端已收到。
    seastar::promise<> pr;
  };
  // 维持待发顺序，队列清空后才允许新消息绕过队列。
  std::deque<pending_msg_t> pending_messages;
  // 仅支持登记一次配置等待，未登记时收到配置也会应用。
  std::optional<seastar::promise<>> config_updated;
};

inline std::ostream& operator<<(std::ostream& out, const Client& client) {
  client.print(out);
  return out;
}

} // namespace crimson::mon

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::mon::Client> : fmt::ostream_formatter {};
#endif
