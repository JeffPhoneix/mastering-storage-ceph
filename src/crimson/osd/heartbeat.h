// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <seastar/core/future.hh>
#include "common/ceph_time.h"
#include "crimson/common/gated.h"
#include "crimson/net/Dispatcher.h"
#include "crimson/net/Fwd.h"

// 心跳请求和应答共用这一消息类型，由操作码区分。
class MOSDPing;

namespace crimson::osd {
  // 从本地分片服务读取地图，并委托它向对端补发地图。
  class ShardServices;
}

namespace crimson::mon {
  // 故障报告与撤销消息都交给 OSD 持有的监视器客户端。
  class Client;
}

// 异步回调按值保留消息引用，直到最后一个使用者释放它。
template<typename Message> using Ref = boost::intrusive_ptr<Message>;

// OSD 在主分片创建一个心跳分发器，前后两个信使都限定在该分片分发。
class Heartbeat : public crimson::net::Dispatcher {
public:
  // 对端表以 OSD 编号索引，同一 OSD 的两条链路共用一项。
  using osd_id_t = int;

  // 借用 OSD 的服务、监视器客户端和两个信使，调用方须让它们活到停机收尾。
  Heartbeat(osd_id_t whoami,
	    crimson::osd::ShardServices& service,
	    crimson::mon::Client& monc,
	    crimson::net::Messenger &front_msgr,
	    crimson::net::Messenger &back_msgr);

  // 两个网络都完成绑定和启动后才开启周期探测。
  seastar::future<> start(entity_addrvec_t front,
			  entity_addrvec_t back);
  // 停止新分发，等门内任务退出后关闭两端信使。
  seastar::future<> stop();

  // 只传递对端编号，避免向调用者暴露可变连接状态。
  using osds_t = std::vector<osd_id_t>;
  // 同一编号重复加入时只刷新最近需要它的地图版本。
  void add_peer(osd_id_t peer, epoch_t epoch);
  // 调用方先登记本轮 PG 邻居，再由这里补充报告者并裁剪旧项。
  void update_peers(int whoami);
  // 调用者须确认该对端仍在表内，删除会同时释放两路连接。
  void remove_peer(osd_id_t peer);
  // 返回当前成员快照，供 OSD 填充统计信息中的心跳邻居列表。
  osds_t get_peers() const;

  // 启动通告使用前端信使实际绑定的地址和端口。
  const entity_addrvec_t& get_front_addrs() const;
  // 后端地址单独发布，供其他 OSD 在集群网上探测。
  const entity_addrvec_t& get_back_addrs() const;

  // 允许启动流程用公网地址补全前端未指定的地址部分。
  crimson::net::Messenger &get_front_msgr() const;
  // 允许启动流程用集群网地址补全后端未指定的地址部分。
  crimson::net::Messenger &get_back_msgr() const;

  // Dispatcher methods
  // 返回空值表示交给其他分发器，就绪的结果只表示已接手消息。
  std::optional<seastar::future<>> ms_dispatch(
      crimson::net::ConnectionRef conn, MessageRef m) override;
  // 将连接替换标志传给对端，决定是否等候入站连接接管。
  void ms_handle_reset(crimson::net::ConnectionRef conn, bool is_replace) override;
  // 主动连接完成时核对原分片，按连接对象认领回调。
  void ms_handle_connect(crimson::net::ConnectionRef conn, seastar::shard_id) override;
  // 入站连接按地图地址认领，替换事件还会影响后续重连方向。
  void ms_handle_accept(crimson::net::ConnectionRef conn, seastar::shard_id, bool is_replace) override;

  /// send every pending failure report again, e.g. on a new mon session
  // 监视器会话重建后重报仍在线的待决对象，保留原故障起点。
  seastar::future<> send_failures_again();

  void print(std::ostream&) const;
private:
  // 按操作码将消息交给请求、应答或死亡通知路径。
  seastar::future<> handle_osd_ping(crimson::net::ConnectionRef conn,
				    Ref<MOSDPing> m);
  // 沿来路回送探测时间戳，发送调用正常完成后再检查地图差距。
  seastar::future<> handle_ping(crimson::net::ConnectionRef conn,
				Ref<MOSDPing> m);
  // 先更新对端健康状态，再检查是否需要补发地图。
  seastar::future<> handle_reply(crimson::net::ConnectionRef conn,
				 Ref<MOSDPing> m);
  // 当前收到死亡通知即完成，尚未向监视器请求新地图。
  seastar::future<> handle_you_died();

  /// remove down OSDs
  /// @return peers not added in this epoch
  // 删除地图中已离线的成员，返回仍在线但本轮未刷新的候选项。
  osds_t remove_down_peers();
  /// add enough reporters for fast failure detection
  // 在 PG 邻居外加入编号相邻以及其他故障域的在线 OSD。
  void add_reporter_peers(int whoami);

  // 绑定成功才安装本分发器，绑定错误会触发终止。
  seastar::future<> start_messenger(crimson::net::Messenger& msgr,
				    const entity_addrvec_t& addrs);
  // 依据对端自报版本和已预计发送的版本决定补图起点。
  seastar::future<> maybe_share_osdmap(crimson::net::ConnectionRef,
                                       Ref<MOSDPing> m);
private:
  // 本地 OSD 编号用于排除自身以及裁决双向建连竞争。
  const osd_id_t whoami;
  // 主分片的服务入口提供地图、启动以来的单调时长和上线版本。
  crimson::osd::ShardServices& service;
  // 通过同一监视器客户端取得集群标识并提交故障状态变化。
  crimson::mon::Client& monc;
  // 公网心跳使用独立于客户端业务流量的信使。
  crimson::net::Messenger &front_msgr;
  // 集群网心跳通过另一信使独立建连和收发。
  crimson::net::Messenger &back_msgr;

  // 低分辨率定时器按配置的秒数触发检查和下一轮探测。
  seastar::timer<seastar::lowres_clock> timer;
  // use real_clock so it can be converted to utime_t
  // 用可转换为消息时间戳的实时时钟计算期限和失联时长。
  using clock = ceph::coarse_real_clock;

  // 汇总多条连接的就绪与断开事件。
  class ConnectionListener;
  // 每个实例负责一侧的连接引用和竞争状态。
  class Connection;
  // 跟踪一个对端两侧共享的探测历史及地图进度。
  class Session;
  // 将两条链路的事件汇入同一会话。
  class Peer;
  // 按编号原地构造不可移动的对端，保持监听器引用稳定。
  using peers_map_t = std::map<osd_id_t, Peer>;
  // 定时器和信使回调在主分片直接访问这张表。
  peers_map_t peers;

  // osds which are considered failed
  // osd_id => when was the last time that both front and back pings were acked
  //           or sent.
  //           use for calculating how long the OSD has been unresponsive
  // 本轮超时快照保存失联起点，发送时再换算整秒数。
  using failure_queue_t = std::map<osd_id_t, clock::time_point>;
  // 对本轮超时对象去重，只为首次待决的报告收集发送结果。
  seastar::future<> send_failures(failure_queue_t&& failure_queue);
  // 聚合本轮实际提交的发送，不等待远端回包。
  seastar::future<> send_heartbeats();
  // 用同一检查时刻筛选超时对端并在后台发报告。
  void heartbeat_check();

  // osds we've reported to monior as failed ones, but they are not marked down
  // yet
  // 此门跟踪入站分发的异步工作，定时器直接发起的发送不经过它。
  crimson::common::Gated gate;

  // 跨检查轮次保存已报告的故障，支持换会话重报和恢复时撤销。
  class FailingPeers {
   public:
    // 回指所属心跳实例以访问地图和监视器客户端。
    FailingPeers(Heartbeat& heartbeat) : heartbeat(heartbeat) {}
    // 首次登记才追加发送任务，已有待决记录时返回假。
    bool add_pending(osd_id_t peer,
                     clock::time_point failed_since,
                     clock::time_point now,
                     std::vector<seastar::future<>>& futures);
    // 按原地址发出存活通知后立即移除待决项，返回发送结果。
    seastar::future<> cancel_one(osd_id_t peer);
    /// send the report of every pending peer again; they stay pending
    // 遍历待决表时只跳过已离线对象，不清除其记录。
    seastar::future<> send_again();

   private:
    // 用存活标志和零时长撤销此前对该地址的报告。
    seastar::future<> send_still_alive(osd_id_t, const entity_addrvec_t&);

    // 所属实例同时拥有本表，引用无需另行延长其寿命。
    Heartbeat& heartbeat;

    // 固定首次报告时的失联起点和地址，供后续消息复用。
    struct failure_info_t {
      // 重报时从此时刻重新计算累计失联秒数。
      clock::time_point failed_since;
      // 保存报告所指实例的地址，避免撤销时改用新地图中的地址。
      entity_addrvec_t addrs;
    };
    // 每个 OSD 编号只保留一条待决记录，独立于探测成员表。
    std::map<osd_id_t, failure_info_t> failure_pending;
  // 这份待决表随心跳实例构造，所有对端共用。
  } failing_peers;
};

inline std::ostream& operator<<(std::ostream& out, const Heartbeat& hb) {
  hb.print(out);
  return out;
}

/*
 * Event driven interface for Heartbeat::Peer to be notified when both hb_front
 * and hb_back are connected, or connection is lost.
 */
// 将单侧事件转换为双路全部就绪和首次失去就绪两个边沿。
class Heartbeat::ConnectionListener {
 public:
  // 对端构造时指定必须同时就绪的链路总数。
  ConnectionListener(size_t connections) : connections{connections} {}

  // 每侧仅在转为已连接时计入一次。
  void increase_connected() {
    // 超过总路数意味着有重复的连接通知。
    assert(connected < connections);
    ++connected;
    // 只有最后一路就绪才允许启动会话。
    if (connected == connections) {
      // 通知对端清理旧历史并检查是否有待发探测。
      on_connected();
    }
  }
  // 一侧断开时只在离开全连接状态的瞬间通知会话。
  void decrease_connected() {
    // 未曾计入的链路不能再次扣减。
    assert(connected > 0);
    // 在减计数前辨认第一条断开的链路。
    if (connected == connections) {
      // 让会话保留最早期限，后续断链不再重复处理。
      on_disconnected();
    }
    // 以后必须补齐缺失的路数才能再次启动。
    --connected;
  }
  // 区分公网前端和集群网后端，选择相应地址与接收时间。
  enum class type_t { front, back };
  // 建连和校验都向所属对端查询该侧当前地址。
  virtual entity_addr_t get_peer_addr(type_t) = 0;

 protected:
  // 全部链路就绪时由对端启动探测会话。
  virtual void on_connected() = 0;
  // 任意一路首次掉线时由对端停用会话。
  virtual void on_disconnected() = 0;

 private:
  // 对当前对端固定为两路。
  const size_t connections;
  // 只统计已经确认连通的链路，发起连接不占计数。
  size_t connected = 0;
};

// 单侧连接负责处理主动拨出与被动接入相互替换的情况。
class Heartbeat::Connection {
 public:
  // 与监听器共用方向枚举，确保查询的是本侧地址。
  using type_t = ConnectionListener::type_t;
  // 绑定所属对端、网络方向和竞争优先权后立即尝试建连。
  Connection(osd_id_t peer, bool is_winner_side, type_t type,
             crimson::net::Messenger& msgr,
             ConnectionListener& listener)
    : peer{peer}, type{type},
      msgr{msgr}, listener{listener},
      is_winner_side{is_winner_side} {
    // 若信使复用已连通的对象，构造期间就可能通知监听器。
    connect();
  }
  // 禁止复制或移动，避免多个包装对象对同一链路重复记账。
  Connection(const Connection&) = delete;
  Connection(Connection&&) = delete;
  Connection& operator=(const Connection&) = delete;
  Connection& operator=(Connection&&) = delete;

  // 析构时将尚持有的底层连接标为关闭。
  ~Connection();

  // 只接收当前连接对象的回调，同一编号的旧引用也不匹配。
  bool matches(crimson::net::ConnectionRef _conn) const;
  // 主动连接回调通过身份检查后才更新计数。
  void connected() {
    // 复用主动和被动建连共用的状态转换。
    set_connected();
  }
  // 地址匹配才接管入站连接，并返回是否由本侧接收。
  bool accepted(crimson::net::ConnectionRef, bool is_replace);
  // 替换重置等待接入事件，普通重置按竞争结果决定是否拨出。
  void reset(bool is_replace=false);
  // 转交消息所有权，返回底层发送结果，不等待对端应答。
  seastar::future<> send(MessageURef msg);
  // 验证已连接地址是否仍与当前地图一致。
  void validate();
  // retry connection if still pending
  // 周期探测持续挂起时重新尝试未就绪的链路。
  void retry();

 private:
  // 将已确认的连接计入对端的就绪路数。
  void set_connected();
  // 丢弃当前引用并从就绪路数中扣除本侧。
  void set_unconnected();
  // 用本侧最新心跳地址获取连接，未就绪时等异步回调。
  void connect();

  // 拨号时指定的远端 OSD 身份。
  const osd_id_t peer;
  // 构造时固定本侧查询哪组心跳地址。
  const type_t type;
  // 仅通过对应网络的信使发起连接。
  crimson::net::Messenger& msgr;
  // 由外层对端持有，负责查址和汇总就绪路数。
  ConnectionListener& listener;

/*
 * Resolve the following racing when both me and peer are trying to connect
 * each other symmetrically, under SocketPolicy::lossy_client:
 *
 * OSD.A               OSD.B
 * -                       -
 * |-[1]---->       <----[2]-|
 *           \     /
 *             \ /
 *    delay..   X   delay..
 *             / \
 * |-[1]x>   /     \   <x[2]-|
 * |<-[2]---         ---[1]->|
 * |(reset#1)       (reset#2)|
 * |(reconnectB) (reconnectA)|
 * |-[2]--->         <---[1]-|
 *  delay..           delay..
 *   (remote close populated)
 * |-[2]x>             <x[1]-|
 * |(reset#2)       (reset#1)|
 * | ...                 ... |
 *         (dead loop!)
 *
 * Our solution is to remember if such racing was happened recently, and
 * establish connection asymmetrically only from the winner side whose osd-id
 * is larger.
 */
  // 双向竞争后，本地编号较大的一方可主动重连。
  const bool is_winner_side;
  // 替换事件置位，地址变更或周期重试时解除等待限制。
  bool racing_detected = false;

  // 非空也可能仍在建连，不能仅凭引用判断可以发送。
  crimson::net::ConnectionRef conn;
  // 表示本侧已通知监听器并计入就绪数。
  bool is_connected = false;

  friend std::ostream& operator<<(std::ostream& os, const Connection& c) {
    if (c.type == type_t::front) {
      return os << "con_front(osd." << c.peer << ")";
    } else {
      return os << "con_back(osd." << c.peer << ")";
    }
  }
};

/*
 * Track the ping history and ping reply (the pong) from the same session, clean up
 * history once hb_front or hb_back loses connection and restart the session once
 * both connections are connected again.
 *
 * We cannot simply remove the entire Heartbeat::Peer once hb_front or hb_back
 * loses connection, because we would end up with the following deadloop:
 *
 * OSD.A                                   OSD.B
 * -                                           -
 * hb_front reset <--(network)--- hb_front close
 *       |                             ^
 *       |                             |
 *  remove Peer B  (dead loop!)   remove Peer A
 *       |                             |
 *       V                             |
 * hb_back close ----(network)---> hb_back reset
 */
// 会话以对端为单位跨重连保留时间和版本信息，单独重建在途历史。
class Heartbeat::Session {
 public:
  // 记录对端编号以便超时时定位失联对象。
  Session(osd_id_t peer) : peer{peer} {}

  // 每次重新选中该对端时刷新需求版本。
  void set_epoch_added(epoch_t epoch_) { epoch = epoch_; }
  // 裁剪成员时与本地地图版本比较。
  epoch_t get_epoch_added() const { return epoch; }

  // 记录预计对端处理完补图后可达到的版本。
  void set_projected_epoch(epoch_t epoch_) { projected_epoch = epoch_; }
  // 用于去重补图请求，不能据此确认远端已应用。
  epoch_t get_projected_epoch() const { return projected_epoch; }

  // 仅在两侧均连通时接纳回包。
  bool is_started() const { return connected; }
  // 首次安排探测就算开始计时，即使连接仍未就绪。
  bool pinged() const {
    // 零值表示还没进入过周期发送路径。
    if (clock::is_zero(first_tx)) {
      // i can never receive a pong without sending any ping message first.
      // 此前没有探测记录时，两侧都不应有有效回包时间。
      assert(clock::is_zero(last_rx_front) &&
             clock::is_zero(last_rx_back));
      return false;
    } else {
      return true;
    }
  }

  // 将证据不足与明确超时分开，避免首次探测前误报。
  enum class health_state {
    // 未开始探测或尚缺一侧回包且未超时。
    UNKNOWN,
    // 最早未清除的记录已超过宽限期。
    UNHEALTHY,
    // 没有超时记录且两侧均有过有效回包。
    HEALTHY,
  };
  // 先检查超时，再使用两侧最近一次接收记录判定健康。
  health_state do_health_screen(clock::time_point now) const {
    // 从未安排过探测时没有失联依据。
    if (!pinged()) {
      // we are not healty nor unhealty because we haven't sent anything yet
      return health_state::UNKNOWN;
    // 仅严格超过最早期限才判超时，等于期限时继续检查回包。
    } else if (!ping_history.empty() && ping_history.begin()->second.deadline < now) {
      return health_state::UNHEALTHY;
    // 两侧时间都非零即可，未要求来自同一轮探测。
    } else if (!clock::is_zero(last_rx_front) &&
               !clock::is_zero(last_rx_back)) {
      // only declare to be healthy until we have received the first
      // replies from both front/back connections
      return health_state::HEALTHY;
    } else {
      // 仍缺一侧的首次回包时保留未知状态。
      return health_state::UNKNOWN;
    }
  }

  // 仅超时时返回失联起点，其他状态均返回零时刻。
  clock::time_point failed_since(clock::time_point now) const;

  // 每轮调度先记时间，使一直未连通的对端也能累计失联时长。
  void set_tx(clock::time_point now) {
    // 首轮之后不再改写起点。
    if (!pinged()) {
      first_tx = now;
    }
    // 最近调度时刻随每轮更新，不代表消息已入队。
    last_tx = now;
  }

  // 两路重新齐备时开启新一轮回包跟踪。
  void on_connected() {
    // 重复启动会错误清空仍有效的探测记录。
    assert(!connected);
    connected = true;
    // 清除断线期间的占位项，但保留两侧上次收包时间。
    ping_history.clear();
  }

  // 将同一轮两路请求共用的时间戳登记为回包查找键。
  void on_ping(const utime_t& sent_stamp,
               const clock::time_point& deadline) {
    // 只有全连接会话才能登记实际待确认的轮次。
    assert(connected);
    // 每个新时间戳初始等待两次应答，键冲突时不会覆盖旧项。
    [[maybe_unused]] auto [reply, added] =
      ping_history.emplace(sent_stamp, reply_t{deadline, 2});
  }

  // 接受仍在历史中的时间戳，返回本次回包是否参与健康判断。
  bool on_pong(const utime_t& ping_stamp,
               Connection::type_t type,
               clock::time_point now) {
    assert(connected);
    // 根据原样回显的发送时间定位探测轮次。
    auto ping = ping_history.find(ping_stamp);
    // 已被较新轮次清除的回包不能刷新接收时间。
    if (ping == ping_history.end()) {
      // old replies, deprecated by newly sent pings.
      return false;
    }
    // 每轮只保存剩余次数，没有按方向单独去重。
    auto& unacked = ping->second.unacknowledged;
    // 断线占位项的计数为零，不能拿来确认回包。
    assert(unacked);
    // 按实际到达的链路更新各自最近接收时刻。
    if (type == Connection::type_t::front) {
      last_rx_front = now;
      // 两路共同消耗同一个计数。
      unacked--;
    } else {
      // 后端回包也用本地接收时刻，避免依赖对端时钟。
      last_rx_back = now;
      unacked--;
    }
    // 收够两次应答后，较早轮次即使缺包也不再阻塞。
    if (unacked == 0) {
      // 删除范围包含本轮，保留时间戳更晚的记录。
      ping_history.erase(ping_history.begin(), ++ping);
    }
    // 只收到一次也返回真，调用者还要单独检查健康状态。
    return true;
  }

  // 首条链路断开后停止接纳当前会话的回包。
  void on_disconnected() {
    assert(connected);
    connected = false;
    // 有未完成的探测时不能因断链重新获得完整宽限期。
    if (!ping_history.empty()) {
      // we lost our ping_history of the last session, but still need to keep
      // the oldest deadline for unhealthy check.
      // 按发送时间取最早一项，先复制键和期限再清空容器。
      auto oldest = ping_history.begin();
      auto sent_stamp = oldest->first;
      auto deadline = oldest->second.deadline;
      // 丢弃旧会话所有待确认计数。
      ping_history.clear();
      // 用零计数保留超时依据，直至两路重新连通。
      ping_history.emplace(sent_stamp, reply_t{deadline, 0});
    }
  }

  // maintain an entry in ping_history for unhealthy check
  // 未连通且无历史时创建一个只用于计时的占位项。
  void set_inactive_history(clock::time_point);

 private:
  // 该会话对应的远端编号。
  const osd_id_t peer;
  // 由双路监听器切换，单侧连通仍为假。
  bool connected = false;
  // time we sent our first ping request
  // 首次调度时刻在某侧从未回包时充当失联起点。
  clock::time_point first_tx;
  // last time we sent a ping request
  // 最后一次周期调度时刻，包括未能发包的轮次。
  clock::time_point last_tx;
  // last time we got a ping reply on the front side
  // 前端最近一次匹配历史的本地接收时刻，初始为零。
  clock::time_point last_rx_front;
  // last time we got a ping reply on the back side
  // 后端独立记时，任一侧无回包都会影响故障起点。
  clock::time_point last_rx_back;
  // most recent epoch we wanted this peer
  // 最近一次选中此对端的地图版本，由加入路径赋值。
  epoch_t epoch; // rename me to epoch_added
  // epoch we expect peer to be at once our sent incrementals are processed
  // 初始为零，收到对端版本或安排补图时向前推进。
  epoch_t projected_epoch = 0;

  // 同一发送时间戳下两路共享的超时和应答信息。
  struct reply_t {
    // 实时时钟下的绝对截止时刻。
    clock::time_point deadline;
    // one sent over front conn, another sent over back conn
    // 正常探测从二递减，断线占位项直接置零。
    uint8_t unacknowledged = 0;
  };
  // history of inflight pings, arranging by timestamp we sent
  // 按发送时间排序，表首决定是否超时。
  std::map<utime_t, reply_t> ping_history;
};

// 对端把两侧连接、探测历史和成员版本组织在一起。
class Heartbeat::Peer final : private Heartbeat::ConnectionListener {
 public:
  // 构造即向两个网络发起连接。
  Peer(Heartbeat&, osd_id_t);
  // 成员析构分别关闭两侧仍持有的连接。
  ~Peer();
  // 两侧监听器都引用本对象，因此禁止复制和移动。
  Peer(Peer&&) = delete;
  Peer(const Peer&) = delete;
  Peer& operator=(Peer&&) = delete;
  Peer& operator=(const Peer&) = delete;

  // set/get the epoch at which the peer was added
  // 将 PG 或报告者的本轮需求标记写入会话。
  void set_epoch_added(epoch_t epoch) { session.set_epoch_added(epoch); }
  // 返回最近需求版本，供成员裁剪使用。
  epoch_t get_epoch_added() const { return session.get_epoch_added(); }

  // 更新该对端的预计地图进度。
  void set_projected_epoch(epoch_t epoch) { session.set_projected_epoch(epoch); }
  // 返回补图时用于跳过已安排版本的上界。
  epoch_t get_projected_epoch() const { return session.get_projected_epoch(); }

  // if failure, return time_point since last active
  // else, return clock::zero()
  // 将会话计算出的失联起点交给周期检查。
  clock::time_point failed_since(clock::time_point now) const {
    return session.failed_since(now);
  }
  // 周期调用时提交双路探测或标记等待连接。
  void send_heartbeat(
      clock::time_point, ceph::signedspan, std::vector<seastar::future<>>&);
  // 只让当前双路会话的有效回包触发故障撤销。
  seastar::future<> handle_reply(crimson::net::ConnectionRef, Ref<MOSDPing>);

  // 找到持有该引用的一侧执行重置。
  void handle_reset(crimson::net::ConnectionRef conn, bool is_replace);

  // 将主动建连成功事件归给对应的连接对象。
  void handle_connect(crimson::net::ConnectionRef conn);

  // 入站连接尚未登记，按地址尝试接管。
  void handle_accept(crimson::net::ConnectionRef conn, bool is_replace);

 private:
  // 从当前地图读取指定网络的首个心跳地址。
  entity_addr_t get_peer_addr(type_t type) override;
  // 两侧就绪后重启会话并处理挂起标志。
  void on_connected() override;
  // 任一侧失联后暂停双路探测。
  void on_disconnected() override;
  // 登记探测并构造两条消息，只有提供结果容器才调用发送。
  void do_send_heartbeat(
      clock::time_point, ceph::signedspan, std::vector<seastar::future<>>*);

  // 在当前分片同步遍历两个连接，回调可直接引用调用栈。
  template <typename Func>
  void for_each_conn(Func&& f) {
    // 先访问公网侧。
    f(con_front);
    // 再访问集群网侧，两侧都能更新共享会话。
    f(con_back);
  }

  // 借用所属心跳服务访问地图与待决故障表。
  Heartbeat& heartbeat;
  // 两侧共同使用的远端编号。
  const osd_id_t peer;
  // 会话先于连接构造，以便接收立即就绪的通知。
  Session session;
  // if need to send heartbeat when session connected
  // 标记已有一轮因未连通而挂起，下一轮仍挂起时触发重试。
  bool pending_send = false;
  // 公网侧单独持有连接并跟踪重连竞争。
  Connection con_front;
  // 集群网侧独立建连，与前端共同决定会话是否可用。
  Connection con_back;

  friend std::ostream& operator<<(std::ostream& os, const Peer& p) {
    return os << "peer(osd." << p.peer << ")";
  }
};

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<Heartbeat> : fmt::ostream_formatter {};
template <> struct fmt::formatter<Heartbeat::Connection> : fmt::ostream_formatter {};
template <> struct fmt::formatter<Heartbeat::Peer> : fmt::ostream_formatter {};
#endif
