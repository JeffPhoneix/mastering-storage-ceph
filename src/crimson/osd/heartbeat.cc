// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "heartbeat.h"

#include <boost/range/join.hpp>
#include <fmt/chrono.h>
#include <fmt/os.h>

#include "common/ceph_time_fmt.h"
#include "messages/MOSDPing.h"
#include "messages/MOSDFailure.h"
#include "msg/msg_types.h"

#include "crimson/common/config_proxy.h"
#include "crimson/common/formatter.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Messenger.h"
#include "crimson/osd/shard_services.h"
#include "crimson/mon/MonClient.h"

#include "osd/OSDMap.h"

using std::set;
using std::string;
using crimson::common::local_conf;

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

// OSD 在主分片创建心跳服务，两个信使都限制在创建分片分发。
Heartbeat::Heartbeat(osd_id_t whoami,
                     crimson::osd::ShardServices& service,
                     crimson::mon::Client& monc,
                     crimson::net::Messenger &front_msgr,
                     crimson::net::Messenger &back_msgr)
  // 保存本地编号，供对端筛选和双向建连竞争使用。
  : whoami{whoami},
    // 借用同一 OSD 的分片服务和监视器客户端，分别负责地图与故障上报。
    service{service},
    monc{monc},
    // 两个网络分别持有自己的信使，连接事件汇入同一对端表。
    front_msgr{front_msgr},
    back_msgr{back_msgr},
    // do this in background
    // 构造时只安装回调，等两端都启动后才开始计时。
    timer{[this] {
      // 先检查之前的探测，避免本轮重试改变待检查的历史。
      heartbeat_check();
      // 发起下一轮后立即退出定时器回调，不等发送入队或收到应答。
      (void)send_heartbeats();
    }},
    // 让待决报告表通过所属实例访问当前地图和监视器客户端。
    failing_peers{*this}
{}

// 为公网和集群网分别启动心跳监听，再启用周期检查。
seastar::future<> Heartbeat::start(entity_addrvec_t front_addrs,
                                   entity_addrvec_t back_addrs)
{
  logger().info("heartbeat: start front_addrs={}, back_addrs={}",
                front_addrs, back_addrs);
  // i only care about the address, so any unused port would work
  // 两组地址按值传入，逐一修改副本不会改变业务信使的端口。
  for (auto& addr : boost::join(front_addrs.v, back_addrs.v)) {
    // 清零端口，让绑定流程选择可用的心跳端口。
    addr.set_port(0);
  }

  using crimson::net::SocketPolicy;
  // 前端对 OSD 使用有损策略，断链后由心跳连接逻辑恢复。
  front_msgr.set_policy(entity_name_t::TYPE_OSD,
                         SocketPolicy::lossy_client(0));
  // 后端采用相同策略，单侧失联会暂停整个对端会话。
  back_msgr.set_policy(entity_name_t::TYPE_OSD,
                        SocketPolicy::lossy_client(0));
  // 同时发起两侧启动，只有两侧都成功才启用定时器。
  return seastar::when_all_succeed(start_messenger(front_msgr,
						   front_addrs),
                                   start_messenger(back_msgr,
						   back_addrs))
    .then_unpack([this] {
      // 以秒为单位设置周期，启动完成时才开始计算首个间隔。
      timer.arm_periodic(
        std::chrono::seconds(local_conf()->osd_heartbeat_interval));
    });
}

// 单侧启动按绑定、注册分发器的顺序进行。
seastar::future<>
Heartbeat::start_messenger(crimson::net::Messenger& msgr,
                           const entity_addrvec_t& addrs)
{
  // 异步绑定期间由 OSD 保持信使存活，成功后才使用捕获的引用。
  return msgr.bind(addrs).safe_then([this, &msgr]() mutable {
    // 将本实例注册为该心跳信使的消息和连接事件接收者。
    return msgr.start({this});
  }, crimson::net::Messenger::bind_ertr::assert_all_func(
      // 按值保留绑定地址用于报错，错误处理器调用此回调后会终止进程。
      [addrs] (const std::error_code& e) {
    logger().error("heartbeat messenger bind({}): {}", addrs, e);
  }));
}

// 先截断新工作来源，再等待已接手的消息处理结束。
seastar::future<> Heartbeat::stop()
{
  logger().info("{}", __func__);
  // 取消后续周期回调，已经发起的发送不由定时器回收。
  timer.cancel();
  // 从两个信使清除分发器，阻止新的入站回调。
  front_msgr.stop();
  back_msgr.stop();
  // 关闭主分片的门并等待已接手的入站任务，定时发送不计入其中。
  return gate.close().then([this] {
    // 两侧并行关闭，全部成功后才向 OSD 返回正常完成。
    return seastar::when_all_succeed(front_msgr.shutdown(),
				     back_msgr.shutdown());
  }).then_unpack([] {
    // 将两侧成功结果合并为停机调用方等待的空结果。
    return seastar::now();
  });
}

// 读取前端实际监听地址，供启动通告携带分配到的端口。
const entity_addrvec_t& Heartbeat::get_front_addrs() const
{
  return front_msgr.get_myaddrs();
}

// 读取后端实际监听地址，供远端在集群网建连。
const entity_addrvec_t& Heartbeat::get_back_addrs() const
{
  return back_msgr.get_myaddrs();
}

// 启动通告前允许 OSD 按公网地址补齐前端通配地址。
crimson::net::Messenger& Heartbeat::get_front_msgr() const
{
  return front_msgr;
}

// 启动通告前允许 OSD 按集群网地址补齐后端通配地址。
crimson::net::Messenger& Heartbeat::get_back_msgr() const
{
  return back_msgr;
}

// 合并各 PG 的成员和额外报告者对同一 OSD 的探测需求。
void Heartbeat::add_peer(osd_id_t _peer, epoch_t epoch)
{
  // 调用方必须先排除本地编号，不能向自己建立心跳。
  assert(whoami != _peer);
  // 只为新编号原地构造双路连接，重复选中时保留原会话。
  auto [iter, added] = peers.try_emplace(_peer, *this, _peer);
  auto& peer = iter->second;
  // 新旧成员都刷新需求版本，以免被本轮裁剪。
  peer.set_epoch_added(epoch);
}

// 立即移除已离线成员，另收集本轮未选中的在线成员。
Heartbeat::osds_t Heartbeat::remove_down_peers()
{
  osds_t old_osds; // osds not added in this epoch
  // 遍历时区分删除和保留两种迭代器推进方式。
  for (auto i = peers.begin(); i != peers.end(); ) {
    // 用分片服务当前可见的地图核对在线状态与需求版本。
    auto osdmap = service.get_map();
    const auto& [osd, peer] = *i;
    // 已不在在线集合中的对端无需等待心跳超时。
    if (!osdmap->is_up(osd)) {
      // 析构对端并从下一个有效位置继续，不再额外递增。
      i = peers.erase(i);
    } else {
      // 最近需求版本落后才有资格被裁剪，不能误删本轮 PG 邻居。
      if (peer.get_epoch_added() < osdmap->get_epoch()) {
        // 暂留在线候选，交给调用者按最少邻居数决定去留。
        old_osds.push_back(osd);
      }
      ++i;
    }
  }
  // 只交出编号，后续删除无需持有表内迭代器。
  return old_osds;
}

// 在 PG 成员以外补充在线邻居和跨故障域探测对象。
void Heartbeat::add_reporter_peers(int whoami)
{
  // 本轮选人和标记需求版本使用同一份地图。
  auto osdmap = service.get_map();
  // include next and previous up osds to ensure we have a fully-connected set
  // 前后邻居可能是同一台 OSD，用集合合并。
  set<int> want;
  // 沿编号环向后查找，负值表示没有其他在线对象。
  if (auto next = osdmap->get_next_up_osd_after(whoami); next >= 0) {
    want.insert(next);
  }
  // 反向再找一台，覆盖本机在编号环上的另一侧。
  if (auto prev = osdmap->get_previous_up_osd_before(whoami); prev >= 0) {
    want.insert(prev);
  }
  // make sure we have at least **min_down** osds coming from different
  // subtree level (e.g., hosts) for fast failure detection.
  // 读取监视器要求的报告者数，作为额外选取的数量上限。
  auto min_down = local_conf().get_val<uint64_t>("mon_osd_min_down_reporters");
  // 用配置的 CRUSH 层级区分报告者所在的故障域。
  auto subtree = local_conf().get_val<string>("mon_osd_reporter_subtree_level");
  // 跳过本机所在子树和已选编号，每个可用子树至多补一台。
  osdmap->get_random_up_osds_by_subtree(
    whoami, subtree, min_down, want, &want);
  // 即使可选子树不足，也按当前版本登记实际选中的成员。
  auto epoch = osdmap->get_epoch();
  // 逐个刷新需求版本，已由 PG 选中的对端不会重复建连。
  for (int osd : want) {
    add_peer(osd, epoch);
  };
}

// PG 邻居已由调用方登记，在此基础上调整心跳成员集合。
void Heartbeat::update_peers(int whoami)
{
  // 最少邻居数限制旧项裁剪，也决定是否需要沿编号环补齐。
  const auto min_peers = static_cast<size_t>(
    local_conf().get_val<int64_t>("osd_heartbeat_min_peers"));
  // 先标记本轮报告者，避免它们被当成过期成员。
  add_reporter_peers(whoami);
  // 清除离线对象后再以剩余成员数判断是否过多。
  auto extra = remove_down_peers();
  // too many?
  // 仅遍历仍在线且本轮未刷新的编号。
  for (auto& osd : extra) {
    // 达到下限即保留其余旧成员，本轮必需成员可能使总数超过下限。
    if (peers.size() <= min_peers) {
      break;
    }
    // 删除一个候选后，下一轮按新的表大小重新判断。
    remove_peer(osd);
  }
  // or too few?
  // 补齐时按当前地图中的在线顺序选人。
  auto osdmap = service.get_map();
  auto epoch = osdmap->get_epoch();
  // 满足数量、找不到下一台或绕回本机时结束，允许最终数量不足。
  for (auto next = osdmap->get_next_up_osd_after(whoami);
    peers.size() < min_peers && next >= 0 && next != whoami;
    next = osdmap->get_next_up_osd_after(next)) {
    // 已存在的编号只刷新版本，循环仍沿编号环前进。
    add_peer(next, epoch);
  }
}

// 为 OSD 统计信息复制当前对端编号，保留编号排序。
Heartbeat::osds_t Heartbeat::get_peers() const
{
  osds_t osds;
  // 按当前成员数预留空间，避免复制期间反复扩容。
  osds.reserve(peers.size());
  // 只取键，不复制持有连接和监听器的对端对象。
  for (auto& peer : peers) {
    osds.push_back(peer.first);
  }
  return osds;
}

// 裁剪成员时释放该编号的双路连接，待决故障表独立保留。
void Heartbeat::remove_peer(osd_id_t peer)
{
  // 删除前要求该编号仍在表内。
  assert(peers.count(peer) == 1);
  // 擦除触发对端及其连接成员析构。
  peers.erase(peer);
}

// 同步决定是否接手消息，实际处理的异步链由主分片的门跟踪。
std::optional<seastar::future<>>
Heartbeat::ms_dispatch(crimson::net::ConnectionRef conn, MessageRef m)
{
  // 默认接手，只有消息类型不匹配才交还分发权。
  bool dispatched = true;
  // 门内入口同步读取栈上的消息和标志，后续异步处理按值持有连接与消息。
  gate.dispatch_in_background(__func__, *this, [this, conn, &m, &dispatched] {
    switch (m->get_type()) {
    // 只在消息类型匹配后转换为心跳消息。
    case MSG_OSD_PING:
      // 返回给门的任务包括应答、可能的撤销和补图等后续工作。
      return handle_osd_ping(conn, boost::static_pointer_cast<MOSDPing>(m));
    default:
      // 未识别的消息不占用分发权。
      dispatched = false;
      return seastar::now();
    }
  });
  // 就绪结果表示已接手，网络层无需等待门内处理完成。
  return (dispatched ? std::make_optional(seastar::now()) : std::nullopt);
}

// 将重置转给仍受监视的 OSD，迟到事件不能重新创建成员。
void Heartbeat::ms_handle_reset(crimson::net::ConnectionRef conn, bool is_replace)
{
  // 从连接取得已协商的远端编号。
  auto peer = conn->get_peer_id();
  // 非 OSD 或尚未确定编号的连接没有可定位的会话。
  if (conn->get_peer_type() != entity_name_t::TYPE_OSD ||
      peer == entity_name_t::NEW) {
    return;
  }
  // 成员可能在重置到达前已被新地图移除。
  if (auto found = peers.find(peer);
      found != peers.end()) {
    // 保留替换标志，让对应链路决定是否立即重连。
    found->second.handle_reset(conn, is_replace);
  }
}

// 主动连接完成后在原分片更新该对端的就绪路数。
void Heartbeat::ms_handle_connect(
    crimson::net::ConnectionRef conn,
    seastar::shard_id prv_shard)
{
  // 心跳信使限定本分片分发，回调不应随连接迁移到其他分片。
  ceph_assert_always(seastar::this_shard_id() == prv_shard);
  auto peer = conn->get_peer_id();
  // 只有身份已确定的 OSD 才能匹配探测成员。
  if (conn->get_peer_type() != entity_name_t::TYPE_OSD ||
      peer == entity_name_t::NEW) {
    return;
  }
  // 连接建立期间对端可能已被裁剪，回调只查现存项。
  if (auto found = peers.find(peer);
      found != peers.end()) {
    // 由对端进一步核对具体连接，防止旧拨号结果覆盖新连接。
    found->second.handle_connect(conn);
  }
}

// 被动接入时按对端身份和地图地址认领连接。
void Heartbeat::ms_handle_accept(
    crimson::net::ConnectionRef conn,
    seastar::shard_id prv_shard,
    bool is_replace)
{
  // 接入前后须在同一分片，才能直接更新本地对端表。
  ceph_assert_always(seastar::this_shard_id() == prv_shard);
  auto peer = conn->get_peer_id();
  // 忽略其他实体以及尚未分配编号的连接。
  if (conn->get_peer_type() != entity_name_t::TYPE_OSD ||
      peer == entity_name_t::NEW) {
    return;
  }
  // 允许未被本机选中的 OSD 发来探测，但不为其创建主动探测会话。
  if (auto found = peers.find(peer);
      found != peers.end()) {
    // 通知已有对端检查两侧地址和连接替换关系。
    found->second.handle_accept(conn, is_replace);
  }
}

// 在心跳消息内部按操作码选择应答、确认或死亡通知路径。
seastar::future<> Heartbeat::handle_osd_ping(crimson::net::ConnectionRef conn,
                                             Ref<MOSDPing> m)
{
  switch (m->op) {
  case MOSDPing::PING:
    // 请求沿原连接应答，保留请求所走的网络方向。
    return handle_ping(conn, m);
  case MOSDPing::PING_REPLY:
    // 回包必须由当前对端会话进一步确认。
    return handle_reply(conn, m);
  case MOSDPing::YOU_DIED:
    // 对端称本机已失效时进入独立通知分支。
    return handle_you_died();
  default:
    // 未实现的操作码直接完成，不改动探测历史。
    return seastar::now();
  }
}

// 优先提交回显消息，避免补图工作延后心跳应答。
seastar::future<> Heartbeat::handle_ping(crimson::net::ConnectionRef conn,
                                         Ref<MOSDPing> m)
{
  // 从本地配置取得应答消息的最小填充大小，单位为字节。
  auto min_message = static_cast<uint32_t>(
    local_conf()->osd_heartbeat_min_size);
  auto reply =
    crimson::make_message<MOSDPing>(
      // 沿用请求的集群标识，同时告知本地当前地图版本。
      m->fsid,
      service.get_map()->get_epoch(),
      MOSDPing::PING_REPLY,
      // 回显发送方的实时时间戳和单调时长，供其关联原探测。
      m->ping_stamp,
      m->mono_ping_stamp,
      // 附上本机启动以来的单调时长和本次上线的地图版本。
      service.get_mnow(),
      service.get_up_epoch(),
      min_message);
  // 将应答交给来路连接，底层处于丢弃状态时也可能正常完成。
  return conn->send(std::move(reply)
  // 按值保留原请求和连接，仅在发送成功后继续比较地图。
  ).then([this, m, conn] {
    return maybe_share_osdmap(conn, m);
  });
}

// 根据来信版本和已安排的补图进度决定是否通过集群网发送地图。
seastar::future<> Heartbeat::maybe_share_osdmap(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPing> m)
{
  // 以消息来源定位对端，补图使用 OSD 编号而非心跳连接。
  const osd_id_t from = m->get_source().num();
  // 读取执行此回调时的地图版本，可能已高于应答构造时的版本。
  const epoch_t current_osdmap_epoch = service.get_map()->get_epoch();
  // 异步发送后重新查表，避免沿用等待前的成员引用。
  auto found = peers.find(from);
  // 对端未被监视或已被移除时不维护其地图进度。
  if (found == peers.end()) {
    return seastar::now();
  }
  auto& peer = found->second;

  // 只接受更高的自报版本，迟到的心跳不能让进度倒退。
  if (m->map_epoch > peer.get_projected_epoch()) {
    logger().debug("{} updating peer {} session's projected_epoch"
                   "from {} to ping map epoch of {}",
                   __func__, from, peer.get_projected_epoch(),
                   m->map_epoch);
    // 先吸收对端已知版本，再判断本地还有哪些版本可补。
    peer.set_projected_epoch(m->map_epoch);
  }

  // 本地没有超出预计进度的版本时无需重复发送。
  if (current_osdmap_epoch <= peer.get_projected_epoch()) {
    logger().debug("{} peer {} projected_epoch {} is already later "
		   "than our osdmap epoch of {}",
		   __func__ , from, peer.get_projected_epoch(),
		   current_osdmap_epoch);
    return seastar::now();
  }

  // 从预计已覆盖版本的下一版开始请求增量。
  const epoch_t send_from = peer.get_projected_epoch() + 1;
  logger().debug("{} sending peer {} peer maps ({}, {}]",
		 __func__,
		 from,
		 send_from,
		 current_osdmap_epoch);
  // 提交前先推进预计值以抑制重复补图，此处没有失败回滚或远端确认。
  peer.set_projected_epoch(current_osdmap_epoch);
  // 分片服务经集群信使另行发送，若对端已离线则直接完成。
  return service.send_incremental_map_to_osd(from, send_from);
}

// 按消息来源查找对端，将回包记账与后续地图检查串联。
seastar::future<> Heartbeat::handle_reply(crimson::net::ConnectionRef conn,
                                          Ref<MOSDPing> m)
{
  const osd_id_t from = m->get_source().num();
  // 用当前成员表过滤在途期间已被移除的对象。
  auto found = peers.find(from);
  // 不再为旧成员的回包重新创建连接。
  if (found == peers.end()) {
    // stale reply
    return seastar::now();
  }
  auto& peer = found->second;
  // 如需撤销故障，先等待撤销消息的发送结果。
  return peer.handle_reply(conn, m
  ).then([this, conn, m] {
    // 即使内层忽略了旧连接的回包，只要正常完成仍会检查地图。
    return maybe_share_osdmap(conn, m);
  });
}

// 当前死亡通知分支直接完成，未触发拉图或本地状态切换。
seastar::future<> Heartbeat::handle_you_died()
{
  // TODO: ask for newer osdmap
  return seastar::now();
}

// 每次定时器触发先生成一份超时快照，再决定是否上报。
void Heartbeat::heartbeat_check()
{
  // 临时表只保存本轮超时的编号和失联起点。
  failure_queue_t failure_queue;
  // 所有对端共用检查时刻，避免遍历顺序改变超时边界。
  const auto now = clock::now();
  // 逐个检查会话，尚未双路连通的对端也可能已超时。
  for (const auto& [osd, peer] : peers) {
    auto failed_since = peer.failed_since(now);
    // 零时刻同时涵盖健康与证据不足两种情况。
    if (!clock::is_zero(failed_since)) {
      // 保存失联起点，稍后按报告时刻计算持续秒数。
      failure_queue.emplace(osd, failed_since);
    }
  }
  // 没有超时成员时无需构造发送批次。
  if (!failure_queue.empty()) {
    // send_failures can run in background, because
    // 	1. After the execution of send_failures, no msg is actually
    // 	   sent, which means the sending operation is not done,
    // 	   which further seems to involve problems risks that when
    // 	   osd shuts down, the left part of the sending operation
    // 	   may reference OSD and Heartbeat instances that are already
    // 	   deleted. However, remaining work of that sending operation
    // 	   involves no reference back to OSD or Heartbeat instances,
    // 	   which means it wouldn't involve the above risks.
    // 	2. messages are sent in order, if later checks find out
    // 	   the previous "failed" peers to be healthy, that "still
    // 	   alive" messages would be sent after the previous "osd
    // 	   failure" messages which is totally safe.
    // 将快照移交给报告路径，定时器不等待监视器客户端发送完成。
    (void)send_failures(std::move(failure_queue));
  }
}

// 为本轮所有对端收集实际发起的心跳发送结果。
seastar::future<> Heartbeat::send_heartbeats()
{
  // 单调时长写入协议，实时时刻用作探测键和超时计算基准。
  const auto mnow = service.get_mnow();
  const auto now = clock::now();

  // 每个已就绪对端可向同一批次追加两路发送结果。
  std::vector<seastar::future<>> futures;
  // 所有对端复用本轮时间，各自在独立历史中匹配回包。
  for (auto& [osd, peer] : peers) {
    peer.send_heartbeat(now, mnow, futures);
  }
  // 汇合本轮发送结果，远端确认由后续消息分发处理。
  return seastar::when_all_succeed(futures.begin(), futures.end());
}

// 将本轮超时快照与跨轮次的待决表合并。
seastar::future<> Heartbeat::send_failures(failure_queue_t&& failure_queue)
{
  std::vector<seastar::future<>> futures;
  // 用同一报告时刻计算各成员的失联时长。
  const auto now = clock::now();
  // 每个超时编号只尝试登记一次，已待决的报告不会重复发送。
  for (auto [osd, failed_since] : failure_queue) {
    // 由登记函数决定是否追加发送任务，调用方只汇合实际追加的结果。
    failing_peers.add_pending(osd, failed_since, now, futures);
  }

  // 即使全部被去重，空批次也可直接完成。
  return seastar::when_all_succeed(futures.begin(), futures.end());
}

// 活跃 OSD 重建监视器会话后，等待待决报告重发再继续发送信标。
seastar::future<> Heartbeat::send_failures_again()
{
  // 复用首次上报时保存的地址和起点。
  return failing_peers.send_again();
}

void Heartbeat::print(std::ostream& out) const
{
  out << "heartbeat";
}

// 对端被移除时显式停用本侧仍持有的连接。
Heartbeat::Connection::~Connection()
{
  // 建连竞争期间可能已放弃引用，此时无需再次关闭。
  if (conn) {
    conn->mark_down();
  }
}

// 通过对象身份区分当前链路和同一 OSD 的过期连接。
bool Heartbeat::Connection::matches(crimson::net::ConnectionRef _conn) const
{
  // 本侧没有连接时不能认领任何事件。
  return (conn && conn == _conn);
}

// 按本侧最新心跳地址判断是否接管入站连接。
bool Heartbeat::Connection::accepted(
    crimson::net::ConnectionRef accepted_conn,
    bool is_replace)
{
  // 接入事件必须提供一个不同于当前引用的新连接。
  ceph_assert(accepted_conn);
  ceph_assert(accepted_conn != conn);
  // 地址不属于本侧时保留原状态，让另一侧尝试认领。
  if (accepted_conn->get_peer_addr() != listener.get_peer_addr(type)) {
    return false;
  }

  // 替换接入说明发生了双向建连竞争，后续重置要按编号打破对称。
  if (is_replace) {
    logger().info("Heartbeat::Connection::accepted(): "
                  "{} racing", *this);
    racing_detected = true;
  }
  // 接入可能先于旧连接的重置通知到达。
  if (conn) {
    // there is no assumption about the ordering of the reset and accept
    // events for the 2 racing connections.
    // 只有旧连接已经计入就绪数才需要先扣减。
    if (is_connected) {
      logger().warn("Heartbeat::Connection::accepted(): "
                    "{} is accepted while connected, is_replace={}",
                    *this, is_replace);
      // 停用旧链路，迟到的重置将无法匹配新引用。
      conn->mark_down();
      // 先通知会话失去一路，再登记新连接，避免重复计数。
      set_unconnected();
    }
  }
  // 尚在拨号的旧引用未计入就绪数，可直接替换。
  conn = accepted_conn;
  // 新连接接管后可能凑齐两路并触发会话重启。
  set_connected();
  // 返回真让外层统计认领该事件的链路数。
  return true;
}

// 区分连接被替换和普通断链，避免双方反复同时拨号。
void Heartbeat::Connection::reset(bool is_replace)
{
  // 替换重置先记下竞争，即便接入事件尚未到达也不立即拨出。
  if (is_replace) {
    logger().info("Heartbeat::Connection::reset(): "
                  "{} racing, waiting for the replacing accept",
                  *this);
    racing_detected = true;
  }

  // 已连通的链路必须同步撤销就绪计数。
  if (is_connected) {
    set_unconnected();
  } else {
    // 尚在建连时只释放引用，无需通知对端断开。
    conn = nullptr;
  }

  // 本次因替换而重置时，两方都先等待接入事件。
  if (is_replace) {
    // waiting for the replacing accept event
  // 普通断链若无竞争记录，或本机编号较大，就主动重连。
  } else if (!racing_detected || is_winner_side) {
    connect();
  // 竞争中编号较小的一方暂等对端拨入，周期重试仍可解除等待。
  } else { // racing_detected && !is_winner_side
    logger().info("Heartbeat::Connection::reset(): "
                  "{} racing detected and lose, "
                  "waiting for peer connect me", *this);
  }
}

// 将本侧探测消息移交给已经连通的底层连接。
seastar::future<> Heartbeat::Connection::send(MessageURef msg)
{
  // 只有本侧已经计入就绪数，调用方才可发送。
  assert(is_connected);
  // 发送结果只反映底层提交过程，回包另由消息分发路径接收。
  return conn->send(std::move(msg));
}

// 周期探测提交后检查地图是否已更换该侧地址。
void Heartbeat::Connection::validate()
{
  assert(is_connected);
  // 重新查询当前地图，不能只看建连时保存的地址。
  auto peer_addr = listener.get_peer_addr(type);
  // 地址一致时沿用现有连接和会话。
  if (conn->get_peer_addr() != peer_addr) {
    logger().info("Heartbeat::Connection::validate(): "
                  "{} has new address {} over {}, reset",
                  *this, peer_addr, conn->get_peer_addr());
    // 地址变化时主动停用旧连接。
    conn->mark_down();
    // 旧地址上的竞争记录不能阻止向新地址拨号。
    racing_detected = false;
    // 走普通重置路径，更新就绪计数并按新地图重连。
    reset();
  }
}

// 探测已挂起至少一个周期时，给未连通的一侧重新拨号的机会。
void Heartbeat::Connection::retry()
{
  // 本轮重试解除之前由编号竞争产生的等待限制。
  racing_detected = false;
  // 保留已连通的另一侧，避免双路同时反复断开。
  if (!is_connected) {
    // 有引用但仍未连通时先终止旧尝试。
    if (conn) {
      conn->mark_down();
      // 通过重置清掉未就绪引用后立即重拨。
      reset();
    } else {
      // 等待接入而没有引用时可直接发起连接。
      connect();
    }
  }
}

// 在底层确认连通后，将本侧计入对端就绪总数。
void Heartbeat::Connection::set_connected()
{
  // 必须持有有效引用且此前尚未计数。
  assert(conn);
  assert(!is_connected);
  // 以底层实际连接状态核对上层通知。
  ceph_assert(conn->is_connected());
  // 先更新本侧状态，监听器回调可能立即使用两路连接。
  is_connected = true;
  // 若这是最后一路，就绪通知将同步启动会话。
  listener.increase_connected();
}

// 撤销已完成的建连登记，让旧引用不再匹配回调。
void Heartbeat::Connection::set_unconnected()
{
  // 只允许持有连接且计过数的链路进入此路径。
  assert(conn);
  assert(is_connected);
  // 在通知监听器前清空引用和本侧就绪标志。
  conn = nullptr;
  is_connected = false;
  // 首次从双路齐备降为单路时会暂停会话。
  listener.decrease_connected();
}

// 用地图中的心跳地址向指定 OSD 发起或复用连接。
void Heartbeat::Connection::connect()
{
  // 调用前须先释放原引用，不能覆盖仍受跟踪的连接。
  assert(!conn);
  // 每次重拨都按本侧方向重新查址。
  auto addr = listener.get_peer_addr(type);
  // 保存返回的连接以匹配稍后的主动建连回调。
  conn = msgr.connect(addr, entity_name_t(CEPH_ENTITY_TYPE_OSD, peer));
  // 复用已经就绪的连接时立即记账，否则等待连接事件。
  if (conn->is_connected()) {
    set_connected();
  }
}

// 只有明确超时时才换算出报告所需的失联起点。
Heartbeat::clock::time_point
Heartbeat::Session::failed_since(Heartbeat::clock::time_point now) const
{
  // 超时保证历史非空，健康或未知状态都不读取表首。
  if (do_health_screen(now) == health_state::UNHEALTHY) {
    auto oldest_deadline = ping_history.begin()->second.deadline;
    // 取两侧最后接收时刻中较早者，反映较久没有响应的一侧。
    auto failed_since = std::min(last_rx_back, last_rx_front);
    // 任意一侧从未回包，较早者就为零。
    if (clock::is_zero(failed_since)) {
      logger().error("Heartbeat::Session::failed_since(): no reply from osd.{} "
                     "ever on either front or back, first ping sent {} "
                     "(oldest deadline {})",
                     peer, first_tx, oldest_deadline);
      // 回退到首次安排探测的时刻，可能早于首次真正发包。
      failed_since = first_tx;
    } else {
      logger().error("Heartbeat::Session::failed_since(): no reply from osd.{} "
                     "since back {} front {} (oldest deadline {})",
                     peer, last_rx_back, last_rx_front, oldest_deadline);
    }
    // 上报从失联起点累计时长，截止时刻仅用于判断是否超时。
    return failed_since;
  } else {
    // 零值让上层跳过本轮报告。
    return clock::zero();
  }
}

// 为尚不能双路发送的对端保留一个可超时的记录。
void Heartbeat::Session::set_inactive_history(clock::time_point now)
{
  // 仅在会话未启动时允许设置零应答计数的占位项。
  assert(!connected);
  // 已有断链前留下的期限时不能向后推迟。
  if (ping_history.empty()) {
    // 以本次调度时间作为占位键，此时没有消息发出。
    const utime_t sent_stamp{now};
    // 按配置的宽限秒数计算绝对期限。
    const auto deadline =
      now + std::chrono::seconds(local_conf()->osd_heartbeat_grace);
    // 零计数表示只做超时检查，无需等待真实回包。
    ping_history.emplace(sent_stamp, reply_t{deadline, 0});
  } else { // the entry is already added
    // 断开后的历史应当至多保留最早一项。
    assert(ping_history.size() == 1);
  }
}

// 每个对端要求两路都就绪，两路均由编号较大的一方赢得重连竞争。
Heartbeat::Peer::Peer(Heartbeat& heartbeat, osd_id_t peer)
  // 先构造监听器与会话，连接构造时可能同步回报就绪。
  : ConnectionListener(2), heartbeat{heartbeat}, peer{peer}, session{peer},
  // 前端使用公网信使，并将本对端作为连接监听器。
  con_front(peer, heartbeat.whoami > peer, Connection::type_t::front,
            heartbeat.front_msgr, *this),
  // 后端使用集群网信使，与前端共享同一个监听器。
  con_back(peer, heartbeat.whoami > peer, Connection::type_t::back,
           heartbeat.back_msgr, *this)
{
  logger().info("Heartbeat::Peer: osd.{} added", peer);
}

// 从成员表移除后，两侧连接会随成员析构分别停用。
Heartbeat::Peer::~Peer()
{
  logger().info("Heartbeat::Peer: osd.{} removed", peer);
}

// 周期到达时按双路就绪状态选择发送、首次挂起或重试。
void Heartbeat::Peer::send_heartbeat(
    clock::time_point now, ceph::signedspan mnow,
    std::vector<seastar::future<>>& futures)
{
  // 即使尚未就绪也记录调度时刻，使从未连通的对象同样能超时。
  session.set_tx(now);
  // 两侧都就绪才进入正常发送路径。
  if (session.is_started()) {
    // 提供批次容器，让两路发送结果归入本轮等待集合。
    do_send_heartbeat(now, mnow, &futures);
    // 发起发送后逐侧检查地址，本轮消息可能已交给旧连接。
    for_each_conn([] (auto& conn) {
      // 某侧地址改变时只重置该侧，双路会话随之暂停。
      conn.validate();
    });
  } else {
    // we should send MOSDPing but still cannot at this moment
    // 上一轮已挂起且至今没有恢复，才主动干预建连。
    if (pending_send) {
      // we have already pending for a entire heartbeat interval
      logger().warn("Heartbeat::Peer::send_heartbeat(): "
                    "heartbeat to osd.{} is still pending...", peer);
      // 两侧各自检查连接状态，已连通的一侧不会被强制断开。
      for_each_conn([] (auto& conn) {
        // 丢弃卡住的拨号尝试或结束被动等待。
        conn.retry();
      });
    } else {
      logger().info("Heartbeat::Peer::send_heartbeat(): "
                    "heartbeat to osd.{} is pending send...", peer);
      // 首次挂起时保留旧期限或新建超时占位项。
      session.set_inactive_history(now);
      // 后续周期据此重试，双路就绪回调负责清除此标记。
      pending_send = true;
    }
  }
}

// 重置事件只作用于当前持有该连接对象的链路。
void Heartbeat::Peer::handle_reset(
    crimson::net::ConnectionRef conn, bool is_replace)
{
  int cnt = 0;
  // 前后两侧都检查引用，旧连接的迟到事件可能两边都不匹配。
  for_each_conn([&] (auto& _conn) {
    // 匹配后才更新本侧状态，避免重置已接管的新连接。
    if (_conn.matches(conn)) {
      ++cnt;
      // 让该侧按替换标志选择等待接入或重拨。
      _conn.reset(is_replace);
    }
  });

  // 零次匹配无需处理，多次匹配说明两侧错误地共用了引用。
  if (cnt == 0) {
    logger().info("Heartbeat::Peer::handle_reset(): {} ignores conn, is_replace={} -- {}",
                  *this, is_replace, *conn);
  } else if (cnt > 1) {
    logger().error("Heartbeat::Peer::handle_reset(): {} handles conn {} times -- {}",
                  *this, cnt, *conn);
  }
}

// 主动建连完成时只登记仍由本对端持有的连接。
void Heartbeat::Peer::handle_connect(crimson::net::ConnectionRef conn)
{
  int cnt = 0;
  // 逐侧核对发起连接时登记的引用。
  for_each_conn([&] (auto& _conn) {
    // 只有当前拨号对象可以增加就绪数。
    if (_conn.matches(conn)) {
      ++cnt;
      // 若另一侧已就绪，这次通知可同步启动会话。
      _conn.connected();
    }
  });

  // 已被替换的拨号结果不再属于任何一侧。
  if (cnt == 0) {
    logger().error("Heartbeat::Peer::handle_connect(): {} ignores conn -- {}",
                   *this, *conn);
    // 主动关闭无人认领的成功连接，避免遗留额外链路。
    conn->mark_down();
  // 同一对象被两侧认领时只记录异常，不回滚计数。
  } else if (cnt > 1) {
    logger().error("Heartbeat::Peer::handle_connect(): {} handles conn {} times -- {}",
                  *this, cnt, *conn);
  }
}

// 被动接入没有预先保存的拨号引用，改由两侧分别核对地址。
void Heartbeat::Peer::handle_accept(crimson::net::ConnectionRef conn, bool is_replace)
{
  int cnt = 0;
  // 两路均尝试接管，以发现同一地址被重复认领的情况。
  for_each_conn([&] (auto& _conn) {
    // 接管成功已经更新连接状态，外层只累加匹配次数。
    if (_conn.accepted(conn, is_replace)) {
      ++cnt;
    }
  });

  // 未匹配的入站连接只记日志，此处不会像主动建连那样关闭它。
  if (cnt == 0) {
    logger().warn("Heartbeat::Peer::handle_accept(): {} ignores conn -- {}",
                  *this, *conn);
  // 多侧接管同一连接属于异常，当前路径不撤销接管。
  } else if (cnt > 1) {
    logger().error("Heartbeat::Peer::handle_accept(): {} handles conn {} times -- {}",
                  *this, cnt, *conn);
  }
}

// 过滤旧会话和旧链路的回包，仅在恢复健康时尝试撤销报告。
seastar::future<> Heartbeat::Peer::handle_reply(
    crimson::net::ConnectionRef conn, Ref<MOSDPing> m)
{
  // 单侧失联期间仍可能收到旧回包，不能让它消耗断线占位项。
  if (!session.is_started()) {
    // we haven't sent any ping yet
    return seastar::now();
  }
  type_t type;
  // 根据当前连接身份选择要刷新的最近接收时间。
  if (con_front.matches(conn)) {
    type = type_t::front;
  // 前端不匹配时再核对后端，避免把未知链路算作后端。
  } else if (con_back.matches(conn)) {
    type = type_t::back;
  } else {
    // 已被替换的连接即使带着有效时间戳也不能参与确认。
    return seastar::now();
  }
  // 回包记账和随后的超时复查使用同一接收时刻。
  const auto now = clock::now();
  // 历史中仍有对应时间戳才会更新接收时间和剩余应答数。
  if (session.on_pong(m->ping_stamp, type, now)) {
    // 还要排除较早记录超时和任一侧从未回包的情形。
    if (session.do_health_screen(now) == Session::health_state::HEALTHY) {
      // 恢复健康后按编号查待决表，有报告时将撤销发送结果交给上层。
      return heartbeat.failing_peers.cancel_one(peer);
    }
  }
  // 过期或尚不足以证明恢复的回包不改变待决报告。
  return seastar::now();
}

// 每次建连、接入和地址校验都按方向取当前地图中的首个地址。
entity_addr_t Heartbeat::Peer::get_peer_addr(type_t type)
{
  // 从所属心跳服务读取最新可见地图。
  const auto osdmap = heartbeat.service.get_map();
  // 公网侧只使用前端心跳地址列表。
  if (type == type_t::front) {
    return osdmap->get_hb_front_addrs(peer).front();
  } else {
    // 集群网侧独立选取后端心跳地址，不遍历备用地址。
    return osdmap->get_hb_back_addrs(peer).front();
  }
}

// 最后一路就绪时重启会话并消费先前挂起的探测意图。
void Heartbeat::Peer::on_connected()
{
  logger().info("Heartbeat::Peer: osd.{} connected (send={})",
                peer, pending_send);
  // 清空旧历史，使断线占位项不再参与新会话的超时检查。
  session.on_connected();
  // 未挂起时等下一次定时回调才安排探测。
  if (pending_send) {
    // 在重新登记探测前清除挂起标志。
    pending_send = false;
    // 此处传空指针，只登记历史并构造消息，两侧都不会调用发送。
    do_send_heartbeat(clock::now(), heartbeat.service.get_mnow(), nullptr);
  }
}

// 双路首次失去一路时暂停会话，保留对端及另一条连接。
void Heartbeat::Peer::on_disconnected()
{
  logger().info("Heartbeat::Peer: osd.{} disconnected", peer);
  // 丢弃旧应答计数，但保留最早期限以便持续检查失联。
  session.on_disconnected();
}

// 为同一轮双路探测登记共同期限，并按结果容器是否存在决定发送。
void Heartbeat::Peer::do_send_heartbeat(
    Heartbeat::clock::time_point now,
    ceph::signedspan mnow,
    std::vector<seastar::future<>>* futures)
{
  // 将本地实时时刻转换为可由对端原样回显的历史键。
  const utime_t sent_stamp{now};
  // 以配置的宽限秒数计算本轮的绝对截止时刻。
  const auto deadline =
    now + std::chrono::seconds(local_conf()->osd_heartbeat_grace);
  // 在构造消息前登记两次待确认计数，即使没有结果容器也会登记。
  session.on_ping(sent_stamp, deadline);
  // 分别构造两条可独立移交所有权的消息，共用时间戳。
  for_each_conn([&, this] (auto& conn) {
    // 读取按字节配置的心跳消息最小填充大小。
    auto min_message = static_cast<uint32_t>(
      local_conf()->osd_heartbeat_min_size);
    auto ping = crimson::make_message<MOSDPing>(
      // 将本集群标识和当前地图版本传给对端，供其判断补图需求。
      heartbeat.monc.get_fsid(),
      heartbeat.service.get_map()->get_epoch(),
      MOSDPing::PING,
      // 两侧回包都用这个发送时间戳定位本轮记录。
      sent_stamp,
      // 初始请求的两个单调时间字段均取本机启动以来的时长。
      mnow,
      mnow,
      // 同时携带本次上线的地图版本。
      heartbeat.service.get_up_epoch(),
      min_message);
    // 发送调用本身也受非空条件限制，重连回调传空时只留下待确认记录。
    if (futures) {
      // 正常周期将消息交给对应连接并收集发送结果。
      futures->push_back(conn.send(std::move(ping)));
    }
  });
}

// 首次超时时记录报告所指的实例，并提交给监视器客户端。
bool Heartbeat::FailingPeers::add_pending(
  osd_id_t peer,
  clock::time_point failed_since,
  clock::time_point now,
  std::vector<seastar::future<>>& futures)
{
  // 同一编号已有待决报告时跳过，周期检查不会刷新原始起点。
  if (failure_pending.count(peer)) {
    return false;
  }
  // 将失联时长截为整秒，报告中传递持续时间而非绝对时间。
  auto failed_for = std::chrono::duration_cast<std::chrono::seconds>(
      now - failed_since).count();
  // 从同一地图取得被报告地址及报告版本。
  auto osdmap = heartbeat.service.get_map();
  auto failure_report =
      // 使用集群标识和目标 OSD 编号构造故障报告。
      crimson::make_message<MOSDFailure>(heartbeat.monc.get_fsid(),
                                peer,
                                // 报告使用地图中的 OSD 地址，区别于单侧心跳连接地址。
                                osdmap->get_addrs(peer),
                                static_cast<int>(failed_for),
                                osdmap->get_epoch());
  // 发送前保存失联起点和地址，后续重报与撤销都依据这份快照。
  failure_pending.emplace(peer, failure_info_t{failed_since,
                                               osdmap->get_addrs(peer)});
  // 监视器会话未就绪时消息可能排队，此时待决记录已经生效。
  futures.push_back(heartbeat.monc.send_message(std::move(failure_report)));
  logger().info("{}: osd.{} failed for {}", __func__, peer, failed_for);
  // 返回真表示本次新增报告，不能据此判定监视器已将对端标为离线。
  return true;
}

// 监视器会话重建后重发尚有意义的报告，弥补旧会话可能丢失的消息。
seastar::future<> Heartbeat::FailingPeers::send_again()
{
  std::vector<seastar::future<>> futures;
  // 整批重报按同一时刻和当前地图版本计算。
  const auto now = clock::now();
  const auto osdmap = heartbeat.service.get_map();
  const auto epoch = osdmap->get_epoch();
  // 遍历待决表而非当前探测成员表，重报不消费记录。
  for (auto& [peer, info] : failure_pending) {
    // 地图已判离线时跳过本次重报，但该编号仍留在待决表。
    if (!osdmap->is_up(peer)) {
      // marked down already: the mon would drop the report
      continue;
    }
    // 从原失联起点重新累计整秒数，包含会话中断期间的时间。
    auto failed_for = std::chrono::duration_cast<std::chrono::seconds>(
        now - info.failed_since).count();
    // 向新会话提交报告并收集发送结果。
    futures.push_back(heartbeat.monc.send_message(
      crimson::make_message<MOSDFailure>(heartbeat.monc.get_fsid(),
                                         peer,
                                         // 沿用首次上报的地址，报告版本则取当前地图版本。
                                         info.addrs,
                                         static_cast<int>(failed_for),
                                         epoch)));
    logger().info("{}: osd.{} failed for {}", __func__, peer, failed_for);
  }
  // 返回整批发送结果，供 OSD 在继续发信标前等待。
  return seastar::when_all_succeed(futures.begin(), futures.end());
}

// 回包证明健康后，仅对已登记的故障发送撤销通知。
seastar::future<> Heartbeat::FailingPeers::cancel_one(osd_id_t peer)
{
  // 按编号查找原报告，避免连续健康回包反复撤销。
  if (auto pending = failure_pending.find(peer);
      pending != failure_pending.end()) {
    // 趁记录仍有效，用保存的地址构造并提交存活通知。
    auto fut = send_still_alive(peer, pending->second.addrs);
    // 不等发送完成就删除记录，异步发送失败时此处没有回填。
    failure_pending.erase(peer);
    // 将发送结果向上传递，成功后外层才继续检查地图。
    return fut;
  }
  // 没有对应报告时直接完成，无需联系监视器。
  return seastar::now();
}

// 用同一种故障消息携带存活标志，撤销对原地址的故障判断。
seastar::future<>
Heartbeat::FailingPeers::send_still_alive(
    osd_id_t osd, const entity_addrvec_t& addrs)
{
  // 以本地集群标识和原报告的目标实例构造通知。
  auto still_alive = crimson::make_message<MOSDFailure>(
    heartbeat.monc.get_fsid(),
    osd,
    addrs,
    // 失联时长填零，地图版本取撤销时的本地版本。
    0,
    heartbeat.service.get_map()->get_epoch(),
    // 存活标志明确区分撤销与普通故障报告。
    MOSDFailure::FLAG_ALIVE);
  logger().info("{}: osd.{}", __func__, osd);
  // 交给监视器客户端发送或排队，完成结果不代表监视器已应用撤销。
  return heartbeat.monc.send_message(std::move(still_alive));
}
