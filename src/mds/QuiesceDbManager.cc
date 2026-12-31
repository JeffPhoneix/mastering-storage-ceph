/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM, Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#include "mds/QuiesceDbManager.h"
#include "common/debug.h"
#include "fmt/format.h"
#include "include/ceph_assert.h"
#include <algorithm>
#include <random>
#include <ranges>
#include <type_traits>
#include "boost/url.hpp"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds_quiesce
#undef dout_prefix
#define dout_prefix *_dout << "quiesce.mgr." << membership.me << " <" << __func__ << "> "

#undef dout
#define dout(lvl)                                                        \
  do {                                                                   \
    auto subsys = ceph_subsys_mds;                                       \
    if ((dout_context)->_conf->subsys.should_gather(dout_subsys, lvl)) { \
      subsys = dout_subsys;                                              \
    }                                                                    \
  dout_impl(dout_context, ceph::dout::need_dynamic(subsys), lvl) dout_prefix

#undef dendl
#define dendl \
  dendl_impl; \
  }           \
  while (0)

#define dset(suffix) "[" << set_id << "@" << set.version << "] " << suffix
#define dsetroot(suffix) "[" << set_id << "@" << set.version << "," << root << "] " << suffix

// 未指定成员时使用 MDS 全局编号的空值。
const QuiesceInterface::PeerId QuiesceClusterMembership::INVALID_MEMBER = MDS_GID_NONE;

// 先比较时间点再相减，得到两个计时起点之间的非负偏差。
static QuiesceTimeInterval time_distance(QuiesceTimePoint lhs, QuiesceTimePoint rhs) {
  if (lhs > rhs) {
    return lhs - rhs;
  } else {
    return rhs - lhs;
  }
}

// 在提交锁内判断哪些事件无需等到下一次定时检查。
bool QuiesceDbManager::db_thread_has_work() const
{
  // 退出请求和任一输入队列非空都需要立即结束等待。
  return db_thread_should_exit
      || pending_acks.size() > 0
      || pending_requests.size() > 0
      || pending_db_updates.size() > 0
      // 代理落后时即使没有收到新清单也需要重新推送。
      || (agent_callback.has_value() && agent_callback->if_newer < db.version())
      // 只比较存在的新配置，单独的清库标志没有列入此谓词。
      || (cluster_membership.has_value() && cluster_membership->epoch != membership.epoch);
}

// 按轮次接收配置与输入，完成本轮状态推进后再通知本机代理。
void* QuiesceDbManager::quiesce_db_thread_main()
{
  // 让条件检查、等待和批量取走输入共用提交锁。
  std::unique_lock ls(submit_mutex);
  // 用最大库龄表示尚无定时事件，后续保存的是截止值而非剩余时长。
  QuiesceTimeInterval next_event_at_age = QuiesceTimeInterval::max();
  // 只跟踪本线程同步发送成功的版本，代理异步确认另走提交入口。
  QuiesceDbVersion last_acked = {0, 0};

  dout(5) << "Entering the main thread" << dendl;
  bool keep_working = true;
  // 退出标志在成员维护时读取，当前轮仍有机会交付已决请求。
  while (keep_working) {
    // QuiesceTimeInterval::max() value of next_event_at_age
    // may cause an overflow in some stdlib implementations when calling
    // std::condition_variable::wait_for(ls, next_event_at_age - db_age).
    // The overflow can make the call timeout immediately,
    // resulting in a busy-loop.
    // The solution is to cap the wait duration to a value which can
    // certainly fit in whichever clock std library is using internally.
    // 单次等待最多十秒，避免把接近时长上限的值直接交给条件变量。
    const auto max_wait = std::chrono::duration_cast<QuiesceTimeInterval>(
        std::chrono::seconds(10)
    );

    // 每次被唤醒都重新检查队列和期限，通知本身不代表有可消费的输入。
    while (!db_thread_has_work()) {
      auto db_age = db.get_age();
      // 即使没有新消息，到期也要推进集合或结束等待请求。
      if (next_event_at_age <= db_age) {
        break;
      }
      dout(20) << "db idle, age: " << db_age << " next_event_at_age: " << next_event_at_age << dendl;
      // 将截止库龄换算为本次允许休眠的时长。
      auto timeout = std::min(max_wait, next_event_at_age - db_age);
      // 等待期间释放提交锁，让消息线程能够入队并唤醒本线程。
      submit_condition.wait_for(ls, timeout);
    }

    // 取队列前先按新角色处置旧领导手里的等待和未执行命令。
    auto [is_member, should_exit] = membership_upkeep();
    // 是否退出与本轮是否仍有成员资格分别判断。
    keep_working = !should_exit;

    // 只有仍参与的实例才按角色取走本轮输入。
    if (is_member) {
      // 同时移出三类输入，随后到达的消息留在共享队列供下一轮处理。
      decltype(pending_acks) acks(std::move(pending_acks));
      decltype(pending_requests) requests(std::move(pending_requests));
      decltype(pending_db_updates) db_updates(std::move(pending_db_updates));

      // 释放提交锁后才能安全调用可能回环提交的发送接口。
      ls.unlock();

      // 领导先收集缺失的副本信息，再用选定的数据库处理客户端请求。
      if (membership.is_leader()) {
        // 消费探测答复并计算距离下次探测还需等待多久。
        const QuiesceTimeInterval bootstrap_delay = leader_bootstrap(std::move(db_updates));
        // 零延迟表示本轮无需再等未知成员。
        if (bootstrap_delay == QuiesceTimeInterval::zero()){
          // we're good to process things
          // 正常维护返回下次检查集合或等待者的截止库龄。
          next_event_at_age = leader_upkeep(std::move(acks), std::move(requests));
        } else {
          // not yet there. Put the acks and requests back onto the queue and wait for updates
          // We should mark the next event age in case we get caught up in the sleep above
          // 未完成探测时把相对延迟转换为外层循环使用的截止库龄。
          next_event_at_age = db.get_age() + bootstrap_delay;
          // 重新锁住提交队列，以便和解锁期间收到的输入合并。
          ls.lock();
          // 从批尾逐项放回队首，保留原顺序并排在新到的普通请求之前。
          while (!requests.empty()) {
            pending_requests.emplace_front(std::move(requests.back()));
            requests.pop_back();
          }
          // 同样恢复旧确认的顺序，避免先消费新报告再被旧报告覆盖。
          while (!acks.empty()) {
            pending_acks.emplace_front(std::move(acks.back()));
            acks.pop_back();
          }
          // 已有清单就直接重查，只有缺少答复时才绕过普通工作谓词等待。
          if (pending_db_updates.empty()) {
            // we are waiting here because if requests/acks aren't empty
            // the code above will skip the sleep due to the `db_thread_has_work`
            // returning true, causing a busy-loop of the quiesce manager thread.
            // This sleep may be interrupted by the submit_condition, in which case
            // we will re-consider everything and may end up here again, but with a shorter
            // bootstrap_delay.
            dout(5) << "bootstrap: waiting for new peers with pending acks: " << pending_acks.size()
              << " requests: " << pending_requests.size()
              << ". Wait timeout: " << bootstrap_delay << dendl;
            // 等待会释放提交锁，收到消息后可提前重算剩余探测间隔。
            submit_condition.wait_for(ls, bootstrap_delay);
          }
          // 此时仍持提交锁，跳过依赖已完成初始化的响应和代理通知。
          continue;
        }
      } else {
        // 副本只应用清单或答复探测，不在本地裁决集合状态。
        next_event_at_age = replica_upkeep(std::move(db_updates));
      }
    } else {
      // 退群时仍需在锁外完成被中断的请求。
      ls.unlock();
      dout(15) << "not a cluster member, keeping idle " << dendl;
      // 不再按原集合的期限调度本机维护。
      next_event_at_age = QuiesceTimeInterval::max();
    }
  
    // 先交付本批结果，因此普通写请求成功时代理可能尚未收到新目标。
    complete_requests();

    // by default, only send ack if the version has changed
    // 没有代理时只为与上次同步发送不同的版本准备空差异确认。
    bool send_ack = last_acked != db.version();
    // 即使没有活跃根，确认中也要带上当前数据库版本。
    QuiesceMap quiesce_map(db.version());
    {
      // 锁住代理绑定直到通知返回并写回进度，避免并发替换丢失新门槛。
      std::lock_guard lc(agent_mutex);
      if (agent_callback) {
        // 已通知过的版本无需再次交给同一个代理。
        if (agent_callback->if_newer < db.version()) {
          dout(20) << "notifying agent with db version " << db.version() << dendl;
          // 将各集合的根合并成代理可执行的视图。
          calculate_quiesce_map(quiesce_map);
          // 活跃代理返回假并自行异步回报，返回真时沿用回调改写后的差异表。
          send_ack = agent_callback->notify(quiesce_map);
          // 记录已交付版本，不能据此判断根已静默或领导已收到确认。
          agent_callback->if_newer = db.version();
        } else {
          // 回调没有接收新视图时也不替它发送默认确认。
          send_ack = false;
        }
      } else {
        // by default, ack the db version and agree to whatever was sent
        // This means that a quiesce cluster member with an empty agent callback 
        // will cause roots to stay quiescing indefinitely
        dout(5) << "no agent callback registered, responding with an empty ack" << dendl;
      }
    }

    // 只有本轮仍属成员且需要同步回报时才调用配置中的发送入口。
    if (is_member && send_ack) {
      // 发送会移交整张表，先保留成功后要记录的版本。
      auto db_version = quiesce_map.db_version;
      dout(20) << "synchronous agent ack: " << quiesce_map << dendl;
      // 代理锁和提交锁都已释放，本机领导可经此入口回环入队。
      auto rc = membership.send_ack(std::move(quiesce_map));
      // 发送失败时保留上次成功版本，已推进的代理通知门槛不会回退。
      if (rc != 0) {
        dout(1) << "ERROR ("<< rc <<") when sending synchronous agent ack " 
        << quiesce_map << dendl;
      } else {
        // 只记录发送接口返回成功的版本。
        last_acked = db_version;
      }
    }

    // 重新取得提交锁，再检查处理期间积累的配置和队列变化。
    ls.lock();
  }

  // 最后一轮交付结束后释放提交锁，允许关闭方回收线程。
  ls.unlock();

  dout(5) << "Exiting the main thread" << dendl;

  return 0;
}

// 在提交锁内公布新成员配置，并可同时插入一条优先命令。
void QuiesceDbManager::update_membership(const QuiesceClusterMembership& new_membership, RequestContext* inject_request)
{
  // 工作线程要取得同一把锁才会观察到此次更新的完整结果。
  std::unique_lock lock(submit_mutex);

  // 以本实例的全局编号是否仍在成员表中决定参与资格。
  bool will_participate = new_membership.members.contains(new_membership.me);
  dout(20) << "will participate: " << std::boolalpha << will_participate << std::noboolalpha << dendl;

  // 首次参与才创建工作线程，已有线程可跨成员变更复用。
  if (will_participate && !quiesce_db_thread.is_started()) {
    // start the thread
    dout(5) << "starting the db mgr thread at epoch: " << new_membership.epoch << dendl;
    // 启动前撤销旧退出标志，避免新线程第一轮就结束。
    db_thread_should_exit = false;
    quiesce_db_thread.create("mds-q-db");
  // 已启动的线程也要获知退群，通知后须等本函数解锁才能取配置。
  } else if (quiesce_db_thread.is_started()) {
    submit_condition.notify_all();
  }

  // 降级时领导可随配置注入取消全部集合的请求。
  if (inject_request) {
    // 已有线程即使即将退群，也能通过成员维护路径拒绝请求。
    if (will_participate || quiesce_db_thread.is_started()) {
      // 放在当前共享队列头部，使其先于队中普通命令执行。
      pending_requests.push_front(inject_request);
    } else {
      // 无线程可接管时在此直接用正的错误码完成注入请求。
      inject_request->complete(ENOTTY);
    }
  }

  // 参与时复制配置及发送函数，供提交入口立即检查。
  if (will_participate) {
    cluster_membership = new_membership;
  } else {
    // 撤销提交资格，旧库留给工作线程自行清理。
    cluster_membership.reset();
    // 即使清理前重新入群，也要丢弃上次参与时的数据库。
    db_thread_should_clear_db = true;
  }

  // 保持先提交锁后代理锁的顺序，等正在进行的通知写回进度。
  std::lock_guard lc(agent_mutex);
  if (agent_callback) {
      // 清掉旧通知门槛，使非零版本可在配置变化后重新交付。
      agent_callback->if_newer = {0, 0};
  }
}

// 在工作线程持有提交锁时切换成员视图，分别返回参与资格和退出意图。
std::pair<QuiesceDbManager::IsMemberBool, QuiesceDbManager::ShouldExitBool>
QuiesceDbManager::membership_upkeep()
{
  // 初次参与和退群后的首次维护都从空库开始。
  if (db_thread_should_clear_db) {
    dout(5) << "a reset of the db has been requested" << dendl;
    // 消费一次清理标志，避免随后每轮都重置数据库。
    db_thread_should_clear_db = false;
    // 清零本轮纪元，使非零配置重新经过角色初始化。
    membership.epoch = 0;
    // clear the peers to bootstrap from scratch if we are the leader
    // 丢弃上次参与时记录的确认，后续担任领导需重新探测。
    peers.clear();
    // reset the db
    // 同时清除集合和计时起点，遗留请求另行收尾。
    db.clear();
    // not clearing awaits and requests, they will be handled below
  }

  // 纪元未变时沿用原角色和确认表，仍需把关闭意图交回主循环。
  if (cluster_membership && cluster_membership->epoch == membership.epoch) {
    // no changes
    return {true, db_thread_should_exit};
  }

  bool was_leader = membership.epoch > 0 && membership.leader == membership.me;
  // 新配置缺失也按失去领导资格处理。
  bool is_leader = cluster_membership && cluster_membership->leader == cluster_membership->me;
  if (cluster_membership) {
    dout(10) << "epoch:" << cluster_membership->epoch << " leader:" 
      << std::boolalpha << was_leader << "->" << is_leader << std::noboolalpha
      << " members:" << cluster_membership->members << dendl;
  } else {
    dout(10) << "not a member! was_leader: " << was_leader << dendl;
  }

  // 当前领导按新成员表修剪并补齐确认记录。
  if (is_leader) {
    // remove peers that aren't present anymore
    // 遍历原确认表，仅保留继续参与的实例及其既有进度。
    for (auto peer_it = peers.begin(); peer_it != peers.end();) {
      if (cluster_membership->members.contains(peer_it->first)) {
        peer_it++;
      } else {
        // 删除后使用返回的迭代器，避免跳过下一个离群实例。
        peer_it = peers.erase(peer_it);
      }
    }
    // create empty info for new peers
    // 为新增实例建立空记录，本机也参与后续全员确认。
    for (auto peer : cluster_membership->members) {
      peers.try_emplace(peer);
    }
    // update the db epoch
    // 领导立即采用新纪元，原集合版本留给探测阶段比较。
    db.epoch = cluster_membership->epoch;
  } else {
    // 副本和退群实例都不再汇总其他成员的报告。
    peers.clear();
    // abort awaits with EINPROGRESS
    // the reason is that we don't really have a new version
    // of any of the sets, we just aren't authoritative anymore
    // hence, EINPROGRESS is a more appropriate response than, say, EINTR
    // 已执行的请求可能仍在新领导处推进，只结束本机的等待。
    for (auto & [_, await_ctx]: awaits) {
      done_requests[await_ctx.req_ctx] = EINPROGRESS;
    }
    // 等待上下文已转入完成表，不能再按集合状态重复完成。
    awaits.clear();
    // reject pending requests as not leader
    // 尚未执行的命令逐个以领导身份不符拒绝，留给调用方重新定位。
    while (!pending_requests.empty()) {
      done_requests[pending_requests.front()] = ENOTTY;
      pending_requests.pop_front();
    }
  }

  // 仅在有新视图时替换工作副本，退群时靠返回值阻止继续按旧角色工作。
  if (cluster_membership) {
    membership = *cluster_membership;
    dout(15) << "Updated membership" << dendl;
  }

  // 退群不等于关闭线程，后续配置仍可让它重新参与。
  return { cluster_membership.has_value(), db_thread_should_exit };
}

// 副本按到达顺序选取最后一份清单，区分探测与数据更新。
QuiesceTimeInterval QuiesceDbManager::replica_upkeep(decltype(pending_db_updates)&& db_updates)
{
  // as a replica, we only care about the latest update
  // 丢弃同批较早到达的清单，此处没有按版本排序。
  while (db_updates.size() > 1) {
    dout(10) << "skipping an older update from " << db_updates.front().origin << " version " << db_updates.front().db.db_version << dendl;
    db_updates.pop();
  }

  // 没有清单时不为副本另设集合定时器。
  if (db_updates.empty()) {
    // no db updates, wait forever
    return QuiesceTimeInterval::max();
  }

  // 直接复用末条清单的存储空间构造答复或移入集合。
  QuiesceDbListing &update = db_updates.back().db;

  // 零集合版本是领导索取副本全库的标记。
  if (update.db_version.set_version == 0) {
    // this is a call from the leader to upload our local db version
    // 保留探测携带的纪元，填入本地集合、版本和当前库龄。
    update.sets = db.sets;
    update.db_version.set_version = db.set_version;
    update.db_age = db.get_age();
    // 答复送到本轮领导，若未送达可由领导再次探测。
    membership.send_listing_to(membership.leader, std::move(update));
    return QuiesceTimeInterval::max();
  }

  // 通过清单携带的库龄在本机重建时间起点。
  auto time_zero = QuiesceClock::now() - update.db_age;
  if (time_distance(time_zero, db.time_zero) > std::chrono::seconds(1)) {
    dout(10) << "significant db_time_zero change to " << time_zero << " from " << db.time_zero << dendl;
  }
  // 即使两端计时起点偏差超过一秒也采用新起点。
  db.time_zero = time_zero;
  db.epoch = update.db_version.epoch;

  // 本地版本领先时不能把旧增量拼到较新的库上。
  if (db.set_version > update.db_version.set_version) {
    dout(3) << "got an older version of DB from the leader: " << update.db_version.set_version << " < " << db.set_version << dendl;
    dout(3) << "discarding the DB" << dendl;
    // 清空整个本地库，本轮不再应用这份清单。
    db.clear();
  } else {
    // 只覆盖清单列出的集合，其余集合保留上轮内容。
    for (auto& [qs_id, qs] : update.sets) {
      db.sets.insert_or_assign(qs_id, std::move(qs));
    }
    // 所列集合处理完毕后再公布清单版本。
    db.set_version = update.db_version.set_version;
  }

  // wait forever
  return QuiesceTimeInterval::max();
}

// 领导从尚未识别的成员收集数据库，返回继续等待所需的相对时长。
QuiesceTimeInterval QuiesceDbManager::leader_bootstrap(decltype(pending_db_updates)&& db_updates)
{
  // 每个未知成员的重复探测间隔为一秒。
  const QuiesceTimeInterval PEER_DISCOVERY_INTERVAL = std::chrono::seconds(1);
  QuiesceTimeInterval bootstrap_delay = PEER_DISCOVERY_INTERVAL;

  // check that we've heard from all peers in this epoch
  std::unordered_set<QuiesceInterface::PeerId> unknown_peers;
  // 从确认记录筛选仍需索取全库的实例。
  for (auto&& [peer, info] : peers) {
    // 只有纪元落后且集合版本为零才视为未知，已有非零进度可跨纪元保留。
    if (info.diff_map.db_version.epoch < membership.epoch && info.diff_map.db_version.set_version == 0) {
      // 本机数据库已在手中，无需向自己发探测。
      if (peer != membership.me) {
        unknown_peers.insert(peer);
      }
    }
  }

  // only consider db submissions from unknown peers
  // 已找齐成员就停止取答复，剩余清单不会当作代理确认处理。
  while (!unknown_peers.empty() && !db_updates.empty()) {
    auto &from = db_updates.front().origin;
    auto &update = db_updates.front().db;
    // 只接纳当前纪元且仍在未知表中的首份答复，重复答复不能再次替换库。
    if (update.db_version.epoch == membership.epoch && unknown_peers.erase(from) > 0) {
      // see if this peer's version is newer than mine
      // 仅当对端集合版本严格高于此刻的本地版本才整体接管。
      if (db.set_version < update.db_version.set_version) {
        dout(3) << "preferring version from peer " 
          << from << " (" << update.db_version 
          << ") over mine (" << db.version() << ")" 
          << " and incrementing it to collect acks" << dendl;
        // 从答复库龄恢复时间基准，让已有状态继续按原来的相对时间计时。
        db.time_zero = QuiesceClock::now() - update.db_age;
        // 接管后立即加一以收集新确认，后续答复也与加一后的值比较。
        db.set_version = update.db_version.set_version + 1;
        // 替换整张集合表，避免混合两个数据库各自的集合记录。
        db.sets = update.sets;
      }
      // record that we've seen this peer;
      // set the epoch correctly but use set version 0 because it's not an ack yet.
      // 用当前纪元标记已发现，集合版本仍为零，后续仍需同步并确认。
      peers[from] =  PeerInfo {QuiesceMap({membership.epoch, 0}), QuiesceClock::now()};
    }
    // 过期或重复答复也从本批队列中移除。
    db_updates.pop();
  }

  QuiesceTimePoint const now = QuiesceClock::now();
  // 对仍缺答复的每个实例独立计算下一次探测时间。
  for (auto & peer: unknown_peers) {
    PeerInfo & info = peers[peer];

    QuiesceTimePoint next_discovery = info.last_activity + PEER_DISCOVERY_INTERVAL;
    // 只有越过该成员的探测间隔才再次发送。
    if (next_discovery < now) {
      // send a discovery request to unknown peers
      dout(5) << " sending a discovery request to " << peer << dendl;
      // 只带当前纪元的清单以零集合版本触发副本上传。
      membership.send_listing_to(peer, QuiesceDbListing(membership.epoch));
      // 即使发送失败也记录尝试时刻，避免连续探测同一个成员。
      info.last_activity = now;
      next_discovery = info.last_activity + PEER_DISCOVERY_INTERVAL;
    }
    // next_discovery is >= now
    // 取所有未知成员中最早到期的剩余时长。
    if (bootstrap_delay > next_discovery - now) {
      bootstrap_delay = (next_discovery - now);
    }
  }

  bool all_peers_known = unknown_peers.empty();
  
  if (!all_peers_known) {
    dout(10) << "unknown peers: " << unknown_peers << dendl;
  }

  // add some margin to hit the discovery interval for the earliest discovery.
  // 额外留出一百毫秒，使唤醒时更可能越过严格的探测时间界限。
  const QuiesceTimeInterval a_little_more = std::chrono::milliseconds(100);
  // 仅在未知表为空时放行本轮确认和命令。
  return all_peers_known ? QuiesceTimeInterval::zero() : (bootstrap_delay + a_little_more);
}

// 领导按确认、命令、集合维护、等待收尾的顺序处理一批输入。
QuiesceTimeInterval QuiesceDbManager::leader_upkeep(decltype(pending_acks)&& acks, decltype(pending_requests)&& requests)
{
  // record peer acks
  // 先按队列顺序采纳报告，使同批命令能看到新进展。
  while (!acks.empty()) {
    auto& [from, diff_map] = acks.front();
    // 校验报告与本地版本的关系后再更新成员进度。
    leader_record_ack(from, std::move(diff_map));
    acks.pop_front();
  }

  // process requests
  // 逐个执行命令，后续命令可见本批前面已经写入的集合变化。
  while (!requests.empty()) {
    auto req_ctx = requests.front();
    // 请求可能立即得到结果，也可能把上下文移交等待表。
    int result = leader_process_request(req_ctx);
    // 忙状态只在内部标记延迟完成，其余结果统一留到锁外回调。
    if (result != EBUSY) {
      done_requests[req_ctx] = result;
    }
    requests.pop_front();
  }

  // 先推进集合并复制变更，满足条件的等待者可在这一步完成登记。
  QuiesceTimeInterval next_db_event_at_age = leader_upkeep_db();
  // 再检查剩余等待者的期限和失败原因。
  QuiesceTimeInterval next_await_event_at_age = leader_upkeep_awaits();

  // 两类时限共用一个工作线程，按较早的截止库龄唤醒。
  return std::min(next_db_event_at_age, next_await_event_at_age);
}

// 用整批处理结束时的视图填充响应，再把控制权交还请求方。
void QuiesceDbManager::complete_requests() {
  // 完成表按上下文索引，回调顺序不依赖命令提交顺序。
  for (auto [req, res]: done_requests) {
    auto & r = req->response;
    // 先清空响应，避免没有可返回集合时留下旧内容。
    r.clear();
    // 此处只比较工作副本中的身份，未再次检查提交侧成员资格。
    if (membership.leader == membership.me) {
      // 即使结果是错误也可附带当前库龄和版本。
      r.db_age = db.get_age();
      r.db_version = db.version();

      // 指定或自动生成了集合名时只查这一项。
      if (req->request.set_id) {
        Db::Sets::const_iterator it = db.sets.find(*req->request.set_id);
        // 找不到集合就保留空列表，不在这里改写处理结果。
        if (it != db.sets.end()) {
          r.sets.emplace(*it);
        }
      // 仅无集合名的查询复制全库，取消全部不会返回所有集合。
      } else if (req->request.is_query()) {
        for (auto && it : std::as_const(db.sets)) {
          r.sets.emplace(it);
        }
      }
    }

    // non-zero result codes are all errors
    dout(10) << "completing " << req->request << " with rc: " << -res << dendl;
    // 将内部错误码取负后完成上下文，回调后不再解引用请求。
    req->complete(-res);
  }
  // 所有结果均已交付，清掉本轮保存的指针。
  done_requests.clear();
}

// 根据本轮成员表和数据库版本决定能否采纳代理报告。
void QuiesceDbManager::leader_record_ack(QuiesceInterface::PeerId from, QuiesceMap&& diff_map)
{
  auto it = peers.find(from);

  // 从提交到消费之间成员可能离开，未知发送方的报告直接丢弃。
  if (it == peers.end()) {
    dout(5) << "unknown peer " << from << dendl;
    // ignore updates from unknown peers
    return;
  }

  auto & info = it->second;

  // 超前于本地库的确认不能用来证明当前集合已同步。
  if (diff_map.db_version > db.version()) {
    dout(15) << "future version ack by peer " << from << " (" << diff_map.db_version << " > " << db.version() << ")" << dendl;
    // 只有纪元领先而集合进度未超前时保留旧记录，等待本机配置更新。
    if (diff_map.db_version.epoch > db.version().epoch && diff_map.db_version.set_version <= db.version().set_version) {
      dout(15) << "my epoch is behind, ignoring this until my membership is updated" << dendl;
    } else {
      dout(5) << "will send the peer a full DB" << dendl;
      // 集合版本超前时清除该成员进度，后续维护可从零版本选取待发集合。
      info.clear();
    }
  } else {
    dout(20) << "ack " << diff_map << " from peer " << from << dendl;
    // 对不超前的报告直接覆盖旧记录，这里没有按该成员的历史版本去重。
    info.diff_map = std::move(diff_map);
    // 以收到报告的时间更新后续重复发送的计时基准。
    info.last_activity = QuiesceClock::now();
  }
}

// 为未命名的新集合生成十六进制候选名，唯一性由插入前的查重保证。
static std::string random_hex_string() {
  std::mt19937 gen(std::random_device {} ());
  return fmt::format("{:x}", gen());
}

// 将同一根的不同写法归并为统一键，任一地址非法就拒绝整批根。
bool QuiesceDbManager::sanitize_roots(QuiesceDbRequest::Roots& roots)
{
  static const std::string file_scheme = "file";
  static const std::string inode_scheme = "inode";
  // 只接受路径和索引节点两类根地址。
  static const std::unordered_set<std::string> supported_schemes { file_scheme, inode_scheme };
  // 另建结果集，避免中途失败而只改写了部分输入。
  QuiesceDbRequest::Roots result;
  // 逐个解析根地址，全部通过后才交回调用方。
  for (auto &root : roots) {
    // 按 URI 引用解析，使未带方案的普通路径也能进入规范化流程。
    auto parsed_uri = boost::urls::parse_uri_reference(root);
    // 无法解析的引用直接让外层请求返回参数错误。
    if (!parsed_uri) {
      dout(2) << "Couldn't parse root '" << root << "' as URI (error: " << parsed_uri.error() << ")" << dendl;
      return false;
    }

    boost::url root_url = parsed_uri.value();
    // 先按 URL 规则规范化，再检查方案和文件系统限定。
    root_url.normalize();

    // 没有显式方案时按文件路径解释。
    if (!root_url.has_scheme()) {
      root_url.set_scheme(file_scheme);
    // 未知方案无法转换成代理可处理的根。
    } else if (!supported_schemes.contains(root_url.scheme())) {
      dout(2) << "Unsupported root URL scheme '" << root_url.scheme() << "'" << dendl;
      return false;
    }

    // 地址包含 authority 时，先核对它所指的文件系统。
    if (root_url.has_authority()) {
      auto auth_str = root_url.authority().buffer();
      bool ok_remove = false;
      // 名称匹配即可省去文件系统限定。
      if (auth_str == membership.fs_name) {
        ok_remove = true;
      } else {
        try {
          // 否则尝试按有符号整数与配置标识比较，转换异常时仍按不匹配处理。
          ok_remove = std::stoll(auth_str) == membership.fs_id;
        } catch (...) { }
      }
      // 只对匹配的地址移除限定，让带限定和不带限定的根共用键。
      if (ok_remove) {
        // OK, but remove the authority for now
        // we may want to enforce it if we decide to keep a single database for all file systems
        dout(10) << "Removing the fs name or id '" << auth_str << "' from the root url authority section" << dendl;
        root_url.remove_authority();
      } else {
        dout(2) << "The root url '" << root_url.buffer() 
          << "' includes an authority section '" << auth_str 
          << "' which doesn't match the fs id (" << membership.fs_id 
          << ") or name ('" << membership.fs_name << "')" << dendl;
        // 不允许把其他文件系统的根混入当前数据库。
        return false;
      }
    }

    std::string sanitized_path;
    sanitized_path.reserve(root_url.path().size());
    // deal with the file path
    //  * make it absolute (start with a slash)
    //  * remove repeated slashes
    //  * remove the trailing slash
    // 初始即跳过斜杠，先得到不带前导分隔符的路径。
    bool skip_slash = true;
    // 顺序扫描解码后的路径字符，保留段间的单个分隔符。
    for (auto&& c : root_url.path()) {
      // 普通字符始终保留，斜杠仅在前一字符不是斜杠时写入。
      if (c != '/' || !skip_slash) {
        sanitized_path.push_back(c);
      }
      // 用当前字符决定下一轮是否跳过连续分隔符。
      skip_slash = c == '/';
    }

    // 删去末尾剩下的分隔符，空路径无需回退。
    if (sanitized_path.size() > 0 && sanitized_path.back() == '/') {
      sanitized_path.pop_back();
    }

    // 文件根统一补一个前导斜杠，空路径也因此表示根目录。
    if (root_url.scheme() == file_scheme) {
      sanitized_path.insert(sanitized_path.begin(), '/');
    // 索引节点根只保留数字部分，不补文件路径的前缀。
    } else if (root_url.scheme() == inode_scheme) {
      uint64_t inodeno = 0;
      try {
        // 转换异常时沿用零值，由下一步统一拒绝。
        inodeno = std::stoull(sanitized_path);
      } catch (...) { }

      // 要求非零且十进制回写完全一致，排除前导零、符号和尾随字符。
      if (!inodeno || fmt::format("{}", inodeno) != sanitized_path) {
        dout(2) << "Root '" << root << "' does not encode a vaild inode number" << dendl;
        return false;
      }
    }

    // 把处理过的路径放回原地址，由 URL 对象生成编码后的键。
    root_url.set_path(sanitized_path);

    if (root_url.buffer() != root) {
      dout(10) << "Normalized root '" << root << "' to '" << root_url.buffer() << "'" << dendl;
    }
    // 集合插入会合并规范化后相同的根。
    result.insert(root_url.buffer());
  }
  // 所有地址都通过才一次性替换原始集合。
  roots.swap(result);
  return true;
}

// 领导校验命令并定位集合，必要时把请求保留到状态或期限满足。
int QuiesceDbManager::leader_process_request(RequestContext* req_ctx)
{
  QuiesceDbRequest &request = req_ctx->request;

  // 先检查操作及集合名、根和可选参数的组合是否合法。
  if (!request.is_valid()) {
    dout(2) << "rejecting an invalid request" << dendl;
    return EINVAL;
  }

  // 根地址不合法时尚未创建集合，也不会改写现有成员。
  if (!sanitize_roots(request.roots)) {
    dout(2) << "failed to sanitize roots for a request" << dendl;
    return EINVAL;
  }

  dout(20) << request << dendl;

  // 同一次批量取消或等待登记使用本次采样的库龄。
  const auto db_age = db.get_age();

  // 无集合名的取消命令作用于全库，降级时注入的请求也走这里。
  if (request.is_cancel_all()) {
    dout(3) << "WARNING: got a cancel all request" << dendl;
    // special case - reset all
    // this will only work on active sets
    // 遍历现有集合，跳过已经结束的集合以保留其终态。
    for (auto &[set_id, set]: db.sets) {
      if (set.is_active()) {
        bool did_update = false;
        // 保留成员记录并逐个排除，生成代理视图时不再计入本集合的要求。
        for (auto&& [_, member]: set.members) {
          // 记录是否确有仍在参与的根，以核对活跃集合的不变量。
          did_update |= !member.excluded;
          member.excluded = true;
        }

        // 活跃集合应至少含一个未排除的成员。
        ceph_assert(did_update);
        // 直接写入取消状态，等待者稍后按集合终态收尾。
        ceph_assert(set.rstate.update(QS_CANCELED, db_age));
        // 本批所有被取消的集合共享下一数据库版本。
        set.version = db.set_version+1;
      }
    }
    // 即使没有活跃集合，取消全部也已满足要求。
    return 0;
  }

  // figure out the set to update
  auto set_it = db.sets.end();

  // 显式指定集合名时先尝试命中已有记录。
  if (request.set_id) {
    set_it = db.sets.find(*request.set_id);
  // 正版本条件必须有明确比较对象，不能用于自动命名。
  } else if (request.if_version > 0) {
    dout(2) << "can't expect a non-zero version (" << *request.if_version << ") for a new set" << dendl;
    return EINVAL;
  }

  // 未命中时区分允许创建、必须已有和可以返回空结果的命令。
  if (set_it == db.sets.end()) {
    // 只有带根的加入或重置且未要求正版本时才能创建。
    if (request.includes_roots() && request.if_version <= 0) {
      // such requests may introduce a new set
      // 未指定名称时由领导在当前库中选一个空闲标识。
      if (!request.set_id) {
        // we should generate a unique set id
        QuiesceSetId new_set_id;
        do {
          // 每次碰撞都重新生成，不能误用已有集合。
          new_set_id = random_hex_string();
        } while (db.sets.contains(new_set_id));
        // update the set_id in the request so that we can
        // later know which set got created
        // 回填标识，完成阶段据此查找并返回刚创建的集合。
        request.set_id.emplace(std::move(new_set_id));
      }
      // 新记录从版本零开始，后续与已有集合共用更新路径。
      set_it = db.sets.emplace(*request.set_id, QuiesceSet()).first;
    // 找不到目标时更改和等待都报不存在，纯查询可成功返回空列表。
    } else if (request.is_mutating() || request.await) {
      ceph_assert(request.set_id.has_value());
      dout(2) << "coudn't find set with id '" << *request.set_id <<  "'" << dendl;
      return ENOENT;
    }
  }

  // 有实际目标才需要检查条件版本、更新或登记等待。
  if (set_it != db.sets.end()) {
    auto& [set_id, set] = *set_it;

    // 先应用本次变更，再按变更后的集合状态判断能否等待。
    int result = leader_update_set(*set_it, request);
    // 版本冲突或状态不允许时直接返回，不留下等待上下文。
    if (result != 0) {
      return result;
    }

    // 可选时长即使为零也要登记，以便本轮先检查是否已达目标。
    if (request.await) {
      // quiesce-await is only allowed for sets that are quiescing or quiesced.
      // this check may have a false negative for a quiesced set
      // that will be released in another request in the same batch
      // in that case, this await will be enqueued but then found and completed
      // with the same error in `leader_upkeep_awaits`
      // 已进入释放或后续状态时拒绝普通静默等待，释放请求另行判断。
      if (set.rstate.state > QS_QUIESCED && !request.is_release()) {
        dout(2) << dset("can't quiesce-await a set in the state: ") << set.rstate.state << dendl;
        return EPERM;
      }

      // 用饱和加法计算等待截止库龄，防止过长的等待回绕成早期时间。
      auto expire_at_age = interval_saturate_add(db_age, *request.await);
      // 同一集合可挂多个请求，每个请求保留自己的截止值。
      awaits.emplace(std::piecewise_construct,
          std::forward_as_tuple(set_id),
          std::forward_as_tuple(expire_at_age, req_ctx));
      // let the caller know that the request isn't done yet
      // 通知批处理方暂缓回调，由等待表接管上下文。
      return EBUSY;
    }
  }

  // if we got here it must be a success
  // 无需等待的成功只说明命令处理完毕，根可能仍在静默中。
  return 0;
}

// 在单个集合内检查版本、更新成员和时限，并中断因目标变化而失效的等待。
int QuiesceDbManager::leader_update_set(Db::Sets::value_type& set_it, const QuiesceDbRequest& request)
{
  auto & [set_id, set] = set_it;
  // 对比目标集合自己的版本，显式零也参与比较，纯查询同样受约束。
  if (request.if_version && set.version != *request.if_version) {
    dout(10) << dset("is newer than requested (") << *request.if_version << ") " << dendl;
    return ESTALE;
  }

  // 通过版本检查的只读请求无需触碰集合的状态时间。
  if (!request.is_mutating()) {
    return 0;
  }

  // 分别记录一般变更和成员变更，只有后者会立即中断旧等待。
  bool did_update = false;
  bool did_update_roots = false;

  // 释放走独立状态转换，不按重置命令重新挑选根。
  if (request.is_release()) {
    // the release command is allowed in states
    // quiesced, releasing, released
    // 根据当前阶段区分首次释放、重复释放和非法释放。
    switch (set.rstate.state) {
      case QS_QUIESCED:
        // we only update the state to RELEASING,
        // and not the age. This is to keep counting
        // towards the quiesce expiration.
        // TODO: this could be reconsidered, but would
        // then probably require an additional timestamp
        // 只改变阶段，沿用进入静默时的计时起点以继续消耗原有效期。
        set.rstate.state = QS_RELEASING;
        did_update = true;
        dout(15) << dset("") << "updating state to: " << set.rstate.state << dendl;
      // 正在释放或已经释放时重复请求成功，不再次推进版本。
      case QS_RELEASING:
      case QS_RELEASED:
        break;
      // 尚未达到静默或已经失败的集合不能直接释放。
      default:
        dout(2) << dset("can't release in the state: ") << set.rstate.state << dendl;
        return EPERM;
    }
  } else {
    // 为本次成员调整和状态迁移取统一的时间戳。
    const auto db_age = db.get_age();
    // 仅当重置需要让旧成员重新静默时才置位。
    bool reset = false;

    // 普通变更不能像重置那样重新启用已结束的集合。
    if (!request.is_reset()) {
      // only active or new sets can be modified
      // 版本零的新集合允许首次填充，已有终态集合拒绝普通修改。
      if (!set.is_active() && set.version > 0) {
        dout(2) << dset("rejecting modification in the terminal state: ") << set.rstate.state << dendl;
        return EPERM;
      // 释放过程中不能通过加入根让集合重新承担静默任务。
      } else if (request.includes_roots() && set.is_releasing()) {
        dout(2) << dset("rejecting new roots in the QS_RELEASING state") << dendl;
        return EPERM;
      }
    } else {
      // a reset request can be used to resurrect a set from whichever state it's in now
      // 重置处在释放阶段或更晚的集合时重新开始静默。
      if (set.rstate.state > QS_QUIESCED) {
        dout(5) << dset("reset back to a QUIESCING state") << dendl;
        // 先恢复集合的活跃状态，再重设计入本轮的旧根。
        did_update = set.rstate.update(QS_QUIESCING, db_age);
        ceph_assert(did_update);
        reset = true;
      }
    }

    // 为静默中的成员更新超时时长，未提供时沿用原值。
    if (request.timeout) {
      set.timeout = *request.timeout;
      did_update = true;
    }

    // 更新静默及释放阶段共享的有效期，显式零也会生效。
    if (request.expiration) {
      set.expiration = *request.expiration;
      did_update = true;
    }

    // 统计调整后仍参与的根，决定集合是否因清空而取消。
    size_t included_count = 0;
    // 用上界哨兵开始取最小值，使最慢的根决定集合进度。
    QuiesceState min_member_state = QS__MAX;

    // 先扫描原有成员，再单独处理新增或重新纳入的根。
    for (auto& [root, info] : set.members) {
      // 排除命令移出指定根，取消移出全部，重置移出新名单以外的根。
      if (request.should_exclude(root)) {
        // 已排除的根再次被排除不构成成员变化。
        did_update_roots |= !info.excluded;
        info.excluded = true;
      // 旧的排除记录暂不计数，后续若被重新纳入再计入。
      } else if (!info.excluded) {
        included_count ++;

        QuiesceState effective_member_state;

        // 重新启用集合时，保留的成员也要放弃原静默结果。
        if (reset) {
          dout(5) << dsetroot("reset back to a QUIESCING state") << dendl;
          info.rstate.state = QS_QUIESCING;
          // 从本次重启的库龄重新计算该根的静默超时。
          info.rstate.at_age = db_age;
          did_update_roots = true;
          effective_member_state = info.rstate.state;
        } else {
          QuiesceState min_reported_state;
          QuiesceState max_reported_state;
          // 普通调整要参考各实例对保留根的报告，避免沿用已经失效的进度。
          size_t reporting_peers = check_peer_reports(set_id, set, root, info, min_reported_state, max_reported_state);

          // 只有全员版本达标且无人报告失败时才按最慢报告重新推算状态。
          if (reporting_peers == peers.size() && max_reported_state < QS__FAILURE) {
            // 按集合所处阶段解释报告，释放阶段和静默阶段的含义不同。
            effective_member_state = set.get_effective_member_state(min_reported_state);
          } else {
            // 报告不足或含失败时暂用已记状态，后续集合维护再裁决。
            effective_member_state = info.rstate.state;
          }
        }

        // 把保留成员中进度最慢的状态传给集合状态机。
        min_member_state = std::min(min_member_state, effective_member_state);
      }
    }

    // 只有加入和带根重置会引入成员。
    if (request.includes_roots()) {
      // 逐个检查目标根是否需要新建或从排除状态恢复。
      for (auto const& root : request.roots) {
        // 已有记录不覆盖，防止重复加入刷新仍在参与的根的时间戳。
        auto const& [member_it, emplaced] = set.members.try_emplace(root, db_age);
        auto& [_, info] = *member_it;
        // 新根和重新纳入的根都要从本轮重新取得静默确认。
        if (emplaced || info.excluded) {
          info.excluded = false;
          did_update_roots = true;
          included_count++;
          // 重新计时，不能复用该根上次被排除前的状态。
          info.rstate = { QS_QUIESCING, db_age };
          // 新加入的根会把集合进度限制在静默进行中。
          min_member_state = std::min(min_member_state, QS_QUIESCING);
        }
      }
    }

    // 成员变化即使未改变集合阶段，也要向副本发布新版本。
    did_update |= did_update_roots;

    // 最后一个参与根被移出后，集合转为取消而非静默成功。
    if (included_count == 0) {
      dout(20) << dset("cancelled due to 0 included members") << dendl;
      did_update = set.rstate.update(QS_CANCELED, db_age);
      ceph_assert(did_update);
    // 有参与根时用最低有效状态计算集合下一阶段。
    } else if (min_member_state < QS__MAX) {
      // 释放中的特殊状态由集合自身的转换规则解释。
      auto next_state = set.next_state(min_member_state);
      // 累积状态变化，不能覆盖前面已经记录的成员或期限变更。
      if (did_update |= set.rstate.update(next_state, db_age)) {
        dout(15) << dset("updated to match the min state of the remaining (") << included_count << ") members: " << set.rstate.state << dendl;
      }
    }
  }

  // 本次修改确有变化才重新标记集合版本，未确认的旧版本仍可被重发。
  if (did_update) {
    dout(20) << dset("updating version from ") << set.version << " to " << db.set_version + 1 << dendl;
    // 数据库版本在整批结束时汇总，多次修改可以共用该版本。
    set.version = db.set_version + 1;
    // 旧等待针对原有根名单，移除慢根后即使立即静默也不能按原目标报成功。
    if (did_update_roots) {
      // any awaits pending on this set must be interrupted
      // NB! even though the set may be QUIESCED now, it could only
      // get there due to exclusion of quiescing roots, which is
      // not a vaild way to successfully await a set, hence EINTR
      // However, if the set had all roots removed then we
      // should respond in ECANCELED to notify that no more await
      // attempts will be permitted
      // 只提取当前集合先前登记的等待者。
      auto range = awaits.equal_range(set_id);
      // 成员变化但集合仍活跃时返回中断，调用者可按新名单重新等待。
      int rc = EINTR;
      // 已清空的集合用取消错误告知旧等待者目标已消失。
      if (!set.is_active()) {
        ceph_assert(set.rstate.state == QS_CANCELED);
        rc = ECANCELED;
      }
      // 将同一集合的所有旧等待移交统一完成路径。
      for (auto it = range.first; it != range.second; it++) {
        done_requests[it->second.req_ctx] = rc;
      }
      if (range.first != range.second) {
        dout(10) << dset("interrupting awaits with rc = ") << rc << " due to a change in members" << dendl;
      }
      // 从等待表移除已决条目，避免随后被集合维护改判为成功。
      awaits.erase(range.first, range.second);
    }
  }

  return 0;
}

// 推进全库状态，并为每个远端成员分别计算尚未确认的集合清单。
QuiesceTimeInterval QuiesceDbManager::leader_upkeep_db()
{
  // 从无定时事件开始，扫描时取各集合最早的截止库龄。
  QuiesceTimeInterval next_event_at_age = QuiesceTimeInterval::max();
  // 以当前库版本为下界，防止没有集合变化时退回较小版本。
  QuiesceSetVersion max_set_version = db.set_version;

  // 在本轮扫描期间把远端成员与应发给它的集合引用放在一起。
  struct PeerUpdate {
    // 消息投递使用的目标实例编号。
    QuiesceInterface::PeerId peer;
    // 直接引用确认记录，发送成功后原地更新发送进度。
    PeerInfo& info;
    // 先收集待复制集合的引用，确定最终库版本后才复制内容。
    std::deque<std::reference_wrapper<Db::Sets::value_type>> set_refs;
    // 创建空的待发列表并绑定对应的成员记录。
    PeerUpdate(QuiesceInterface::PeerId peer, PeerInfo& info)
        : peer(peer)
        , info(info)
    {}

    // 以对端报告的集合版本为增量起点，不能用本机上次发送的版本替代。
    QuiesceSetVersion known_set_version() const
    {
      return info.diff_map.db_version.set_version;
    }
  };

  // populate peer_updates with peers except me
  // 为每个远端成员保留独立的增量范围。
  std::vector<PeerUpdate> peer_updates;
  for (auto& [peer, info]: peers) {
    // no need to replicate to myself
    // 本机直接从数据库生成代理视图，无需发送清单给自己。
    if (peer != membership.me) {
      peer_updates.emplace_back(peer, info);
    }
  }

  // 一次扫描同时推进集合、汇总版本并划分各成员的增量。
  for(auto & set_it: db.sets) {
    auto & [set_id, set] = set_it;
    // 先应用报告和期限检查，使本轮产生的状态变化也能进入清单。
    auto next_set_event_at_age = leader_upkeep_set(set_it);

    // 即使集合已转入终态，也要把其变更计入数据库版本。
    max_set_version = std::max(max_set_version, set.version);
    // 尚未结束的集合中最早的期限决定下次数据库检查时间。
    next_event_at_age = std::min(next_event_at_age, next_set_event_at_age);

    // 逐个比较每个对端已确认的进度，同一集合可发给多个副本。
    for(auto & peer_update: peer_updates) {
      // update remote peers if their version is lower than this set's
      // 只选严格晚于对端进度的集合，发送时复制该集合完整记录。
      if (peer_update.known_set_version() < set.version) {
        peer_update.set_refs.emplace_back(set_it);
      }
    }
  }

  // 扫描结束后统一公布版本，使所有清单使用相同的批次边界。
  db.set_version = max_set_version;

  // update the peers
  const auto now = QuiesceClock::now();
  // 一秒是同版本重复发送的间隔限制，不单独设置重传定时器。
  static const QuiesceTimeInterval PEER_REPEATED_UPDATE_INTERVAL = std::chrono::seconds(1);
  // 逐个决定是否发送，即使增量为空也可能需要同步新纪元。
  for (auto const & peer_update: peer_updates) {
    // 仅在已发送过相同数据库版本时检查节流条件。
    if (peer_update.info.last_sent_version == db.version()) {
      // 距上次活动不足一秒就跳过该成员，新版本不受此限制。
      if (now < (peer_update.info.last_activity + PEER_REPEATED_UPDATE_INTERVAL)) {
        // don't spam the peer with the same version
        continue;
      }
      dout(5) << "repeated update of the peer " << peer_update.peer << " with version " << db.version() << dendl;
    }

    QuiesceDbListing listing;
    // 携带发送时的库龄，让副本能够重建相对计时基准。
    listing.db_age = db.get_age();
    listing.db_version = db.version();
    // 在交给消息层前把所选集合从引用复制到清单自有存储。
    std::ranges::copy(peer_update.set_refs, std::inserter(listing.sets, listing.sets.end()));

    dout(20) << "updating peer " << peer_update.peer << " with " << peer_update.set_refs.size() 
      << " sets modified in db version range (" 
      << peer_update.known_set_version() << ".." << db.set_version << "]" << dendl;

    // 将清单移交给当前配置绑定的发送函数。
    auto rc = membership.send_listing_to(peer_update.peer, std::move(listing));
    // 失败时不更新发送记录，后续维护仍可按原进度选取增量。
    if (rc != 0) {
      dout(1) << "ERROR (" << rc << ") trying to replicate db version " 
        << db.set_version << " with " << peer_update.set_refs.size() 
        << " sets to the peer " << peer_update.peer << dendl;
    } else {
      // 发送接口成功只更新节流信息，对端进度仍由确认报告决定。
      peer_update.info.last_activity = now;
      peer_update.info.last_sent_version = db.version();
    }
  }

  // 返回集合的最近期限，由上层再与等待请求的期限比较。
  return next_event_at_age;
}

// 以最慢成员的状态决定集合进度，同时避免释放中的集合退回静默完成。
QuiesceState QuiesceSet::next_state(QuiesceState min_member_state) const {
  // 调用者必须传入有效成员状态，终态集合不能在这里继续推进。
  ceph_assert(min_member_state > QS__INVALID);
  ceph_assert(rstate.state < QS__TERMINAL);

  // 正在释放时遇到仍静默的成员，继续等待释放。
  if (is_releasing() && min_member_state == QS_QUIESCED) {
    // keep releasing
    return QS_RELEASING;
  }

  // otherwise, follow the member state
  // 其他情况直接跟随成员下界，新增根也可使集合退回静默进行中。
  return min_member_state;
}

// 分开计算版本足够新的成员数和所有可用报告的状态范围。
size_t QuiesceDbManager::check_peer_reports(const QuiesceSetId& set_id, const QuiesceSet& set, const QuiesceRoot& root, const QuiesceSet::MemberInfo& member, QuiesceState& min_reported_state, QuiesceState& max_reported_state) {
  // 从相反方向的哨兵开始聚合，以便识别没有有效报告的情况。
  min_reported_state = QS__MAX;
  max_reported_state = QS__INVALID;

  // 这个计数只用于判断能否按全员确认向前推进。
  size_t up_to_date_peers = 0;
  std::multimap<QuiesceState, std::pair<QuiesceInterface::PeerId, QuiesceDbVersion>> reporting_peers;

  // 检查每个参与实例，包括通过回环提交报告的领导本机。
  for (auto& [peer, info] : peers) {
    // we consider the last bit of information we had from the peer
    // 每张差异表只为偏离目标的根保留显式状态。
    auto dit = info.diff_map.roots.find(root);
    // 缺少该根时按请求状态解释，静默目标仍是进行中。
    QuiesceState reported_state = set.get_requested_member_state();

    // 有显式差异时优先采用代理报告的实际状态。
    if (dit != info.diff_map.roots.end()) {
      // the peer has something to say about this root
      auto const& pr_state = dit->second;
      // 无效的根报告既不计入版本达标数，也不参与状态聚合。
      if (!pr_state.is_valid()) {
        dout(5) << dsetroot("ignoring an invalid peer state ") << pr_state.state << dendl;
        continue;
      }
      reported_state = pr_state.state;
    }

    // but we only consider the peer up to date given the version
    // 以当前纪元和本集合版本为门槛，不必追平其他集合的最新修改。
    if (info.diff_map.db_version >= QuiesceDbVersion { membership.epoch, set.version }) {
      up_to_date_peers++;
    }

    // we keep track of reported states only if the peer actually said something
    // even if for an older version
    // 零集合版本只表明已发现成员，较旧的非零报告仍可暴露失败或回退。
    if (info.diff_map.db_version.set_version > 0) {
      reporting_peers.insert({ reported_state, { peer, info.diff_map.db_version } });
      // 最小值反映最慢进度，最大值用于发现任一实例报告的失败。
      min_reported_state = std::min(min_reported_state, reported_state);
      max_reported_state = std::max(max_reported_state, reported_state);
    }
  }

  // 没有可用报告时以请求状态填充两端，不能据空结果推断成功。
  if (min_reported_state == QS__MAX) {
    // this means that we had 0 eligible peer reports
    min_reported_state = set.get_requested_member_state();
    max_reported_state = set.get_requested_member_state();
  }

  dout(20) << dsetroot("")
           << "up_to_date_peers: " << up_to_date_peers
           << " min_reported_state: " << min_reported_state
           << " max_reported_state: " << max_reported_state
           << " peer_acks: " << reporting_peers
           << dendl;

  // 将版本达标数交给调用方，与参与实例总数比较。
  return up_to_date_peers;
}

// 对活跃集合逐根裁决报告，处理等待完成和集合到期的先后关系。
QuiesceTimeInterval QuiesceDbManager::leader_upkeep_set(Db::Sets::value_type& set_it)
{
  auto& [set_id, set] = set_it;

  // 终态集合保留供查询，不再安排定时推进。
  if (!set.is_active()) {
    return QuiesceTimeInterval::max();
  }

  // 先假定没有期限，再纳入根超时或集合有效期。
  QuiesceTimeInterval end_of_life = QuiesceTimeInterval::max();

  // 本轮对同一集合的所有判断共用一次库龄采样。
  const auto db_age = db.get_age();
  // no quiescing could have started before the current db_age

  // 从状态上界开始查找仍参与的根中最慢的一项。
  QuiesceState min_member_state = QS__MAX;
  size_t included_members = 0;
  // for each included member, apply recorded acks and check quiesce timeouts
  // 每轮先合并一个根在各实例上的报告，再检查这个根的期限。
  for (auto& [root, member] : set.members) {
    // 被排除的记录不限制进度，也不触发集合超时。
    if (member.excluded) {
      continue;
    }
    included_members++;

    QuiesceState min_reported_state;
    QuiesceState max_reported_state;

    // 分别取得版本达标数、最慢状态和可能的失败状态。
    size_t reporting_peers = check_peer_reports(set_id, set, root, member, min_reported_state, max_reported_state);
    // 按集合阶段换算报告，释放时已静默至已释放范围内的报告可视为已释放。
    auto effective_state = set.get_effective_member_state(min_reported_state);

    // 任一有效报告达到失败状态就优先采纳，无需等齐当前版本。
    if (max_reported_state >= QS__FAILURE) {
      // if at least one peer is reporting a failure state then move to it
      dout(5) << dsetroot("reported by at least one peer as: ") << max_reported_state << dendl;
      // 仅在根状态确有变化时刷新时间并标记本批版本。
      if (member.rstate.update(max_reported_state, db_age)) {
        dout(15) << dsetroot("updating member state to ") << member.rstate.state << dendl;
        set.version = db.set_version + 1;
      }
    // 观察到进度回退也无需等齐确认，避免继续宣称根已静默。
    } else if (effective_state < member.rstate.state) {
      // someone has reported a rollback state for the root
      dout(15) << dsetroot("reported by at least one peer as ") << min_reported_state << " vs. the expected " << member.rstate.state << dendl;
      // 回退时重新记录进入该阶段的库龄，后续根超时从这里计算。
      if (member.rstate.update(effective_state, db_age)) {
        dout(15) << dsetroot("updating member state to ") << member.rstate.state << dendl;
        set.version = db.set_version + 1;
      }
    // 正向推进要求所有参与实例都已确认到本集合所需的版本。
    } else if (reporting_peers == peers.size()) {
      dout(20) << dsetroot("min reported state for all (") << reporting_peers << ") peers: " << min_reported_state 
          << ". Effective state: " << effective_state << dendl;
      // 状态相同时保留原时间，重复确认不能持续延长根超时。
      if (member.rstate.update(effective_state, db_age)) {
        dout(15) << dsetroot("updating member state to ") << member.rstate.state << dendl;
        set.version = db.set_version + 1;
      }
    }

    // 先应用本轮确认，再决定该根是否仍受静默超时约束。
    if (member.is_quiescing()) {
      // the quiesce timeout applies in this case
      // 每个根从各自进入静默进行中的时间起算，饱和相加避免溢出。
      auto timeout_at_age = interval_saturate_add(member.rstate.at_age, set.timeout);
      // 到达截止库龄仍未静默时，整个集合超时。
      if (timeout_at_age <= db_age) {
        // NB: deliberately not changing the member state
        dout(10) << dsetroot("detected a member quiesce timeout") << dendl;
        // 只改变集合状态，保留导致超时的根的原始进度。
        ceph_assert(set.rstate.update(QS_TIMEDOUT, db_age));
        set.version = db.set_version + 1;
        // 集合已经终止，后面的根无需继续参与本轮裁决。
        break;
      }
      // 仍在静默的根中最早到期者决定下次唤醒上界。
      end_of_life = std::min(end_of_life, timeout_at_age);
    // 成员已失败时把失败状态传给整个集合。
    } else if (member.is_failed()) {
      // if at least one member is in a failure state
      // then the set must receive it as well
      dout(5) << dsetroot("propagating the terminal member state to the set level: ") << member.rstate.state << dendl;
      // 用当前库龄标记集合终止并发布该次变化。
      ceph_assert(set.rstate.update(member.rstate.state, db_age));
      set.version = db.set_version + 1;
      break;
    }

    // 仅对未触发终止的参与根汇总已记录的最低状态。
    min_member_state = std::min(min_member_state, member.rstate.state);
  }

  // 超时或失败后直接返回，不能让部分扫描的最小值覆盖终态。
  if (!set.is_active()) {
    return QuiesceTimeInterval::max();
  }

  // we should have at least one included members to be active
  // 活跃集合必须至少有一个参与根，否则上游应已将其取消。
  ceph_assert(included_members > 0);
  // 所有参与根检查完毕后才按最低状态推进整个集合。
  auto next_state = set.next_state(min_member_state);

  // 进入新阶段时同时记录起始库龄，作为后续有效期的基准。
  if (set.rstate.update(next_state, db_age)) {
    set.version = db.set_version + 1;
    dout(15) << dset("updated set state to match member reports: ") << set.rstate.state << dendl;
  }

  // 达到静默或释放目标时，先判定等待成功，再检查可能立即到期的有效期。
  if (set.is_quiesced() || set.is_released()) {
    // any awaits pending on this set should be completed now,
    // before the set may enter a QS_EXPIRED state
    // due to a zero expiration timeout.
    // this could be used for barriers.
    // 取出该集合的全部等待者，本轮统一登记成功。
    auto range = awaits.equal_range(set_id);
    for (auto it = range.first; it != range.second; it++) {
      // 此处仅写入结果，实际响应在整批维护结束后生成。
      done_requests[it->second.req_ctx] = 0;
      // 只有静默完成且确有等待者时才从本轮重新计算有效期。
      if (set.is_quiesced()) {
        // since we've just completed a _quiesce_ await
        // we should also reset the recorded age of the QUIESCED state
        // to postpone the expiration time checked below
        // 刷新静默起点也要复制给副本，接管后才能沿用延长的期限。
        set.rstate.at_age = db_age;
        set.version = db.set_version + 1;
        dout(20) << dset("reset quiesced state age upon successful await") << dendl;
      }
    }
    // 成功结果已固定，后续等待扫描不再按到期状态改判。
    awaits.erase(range.first, range.second);
  }

  // check timeouts:
  // 仍在静默时应已从至少一个参与根取得未来的超时点。
  if (set.is_quiescing()) {
    // sanity check that we haven't missed this before
    ceph_assert(end_of_life > db_age);
  // 余下的活跃阶段是已静默或释放中，两者共用集合有效期。
  } else if (set.is_active()) {
    // 从已记录的阶段起点饱和相加，释放命令本身不会重置起点。
    auto expire_at_age = interval_saturate_add(set.rstate.at_age, set.expiration);
    // 零有效期允许同一轮先完成等待再使集合过期。
    if (expire_at_age <= db_age) {
      // we have expired
      // 到期后集合退出代理目标，先前登记的成功结果仍保留。
      ceph_assert(set.rstate.update(QS_EXPIRED, db_age));
      set.version = db.set_version + 1;
    } else {
      // 尚未到期时把有效期截止库龄纳入下次唤醒时间。
      end_of_life = std::min(end_of_life, expire_at_age);
    }
  }

  // 返回本集合的下一检查库龄，无待办期限时保持最大值。
  return end_of_life;
}

// 检查尚未被成员变更或目标达成路径取走的等待请求。
QuiesceTimeInterval QuiesceDbManager::leader_upkeep_awaits()
{
  QuiesceTimeInterval next_event_at_age = QuiesceTimeInterval::max();
  // 逐个按各自期限判定，同一集合的等待请求可在不同轮次结束。
  for (auto it = awaits.begin(); it != awaits.end();) {
    auto & [set_id, actx] = *it;
    // 重新查找当前集合，等待期间数据库内容可能已被替换。
    Db::Sets::const_iterator set_it = db.sets.find(set_id);
    QuiesceState set_state = QS__INVALID;

    // 等待期限届满只表示操作仍在进行，后面的集合结果可以覆盖这一初值。
    int rc = db.get_age() >= actx.expire_at_age ? EINPROGRESS : EBUSY;

    // 集合已不存在时无法继续等待，返回目标缺失。
    if (set_it == db.sets.cend()) {
      rc = ENOENT;
    } else {
      auto const& set = set_it->second;
      set_state = set.rstate.state;
      // 按最新阶段区分已达目标、仍可等待和不可继续的失败。
      switch(set_state) {
        // 集合被取消后，等待者也以取消结束。
        case QS_CANCELED:
          rc = ECANCELED;
          break;
        // 集合有效期耗尽与根静默超时都向等待者报告超时。
        case QS_EXPIRED:
        case QS_TIMEDOUT:
          rc = ETIMEDOUT;
          break;
        // 已静默则登记成功，并与静默进行中共用请求类型校验。
        case QS_QUIESCED:
          rc = 0; // fallthrough
        case QS_QUIESCING:
          // 释放等待不应处在尚未开始释放的阶段。
          ceph_assert(!actx.req_ctx->request.is_release());
          break;
        // 已释放时先置成功，再检查等待的是否确为释放操作。
        case QS_RELEASED:
          rc = 0; // fallthrough
        case QS_RELEASING:
          // 同批命令可能在登记静默等待后发起释放，此时不能按原目标继续等。
          if (!actx.req_ctx->request.is_release()) {
            // technically possible for a quiesce await
            // to get here if a concurrent release request
            // was submitted in the same batch;
            // see the corresponding check in
            // `leader_process_request`
            rc = EPERM;
          }
          break;
        // 将集合失败映射为接口错误码 EBADF，区别于取消和超时。
        case QS_FAILED:
          rc = EBADF;
          break;
        // 遇到未定义的集合阶段不能推断等待结果。
        default: ceph_abort("unexpected quiesce set state");
      }
    }

    // 只有内部忙状态保留在等待表中，其他结果都应交付。
    if (rc != EBUSY) {
      done_requests[actx.req_ctx] = rc;
      // 移交上下文后用删除操作返回的下一项继续扫描。
      it = awaits.erase(it);
    } else {
      // 仅未决请求的截止库龄参与下次唤醒时间的计算。
      next_event_at_age = std::min(next_event_at_age, actx.expire_at_age);
      ++it;
    }
  }
  return next_event_at_age;
}

// 把集合和成员的相对期限换算为代理从现在起可用的剩余时长。
static QuiesceTimeInterval get_root_ttl(const QuiesceSet & set, const QuiesceSet::MemberInfo &member, QuiesceTimeInterval db_age) {

  // 默认截止值就是当前库龄，没有有效计时规则时返回零。
  QuiesceTimeInterval end_of_life = db_age;

  // 已静默和释放中的根均沿用集合的有效期。
  if (set.is_quiesced() || set.is_releasing()) {
    end_of_life = set.rstate.at_age + set.expiration;
  // 集合仍在静默时用根的超时时长估算剩余时间。
  } else if (set.is_active()) {
    // 已先行静默的根没有独立倒计时，暂以完整超时时长为上界。
    auto age = db_age; // taking the upper bound here
    // 尚在静默的根已有明确起点，必须扣掉已经消耗的时间。
    if (member.is_quiescing()) {
      // we know that this member is on a timer
      age = member.rstate.at_age;
    }
    end_of_life = age + set.timeout; 
  }

  // 只在期限仍在未来时相减，避免过期后得到回绕的大时长。
  if (end_of_life > db_age) {
    return end_of_life - db_age;
  } else {
    return QuiesceTimeInterval::zero();
  }
}

// 从当前数据库重建本机代理目标，同一根跨集合只保留一项。
void QuiesceDbManager::calculate_quiesce_map(QuiesceMap &map)
{
  // 清除上轮目标，使不再被任何活跃集合引用的根从视图消失。
  map.roots.clear();
  // 代理后续按这里的版本回报，所有根共用本次库龄采样。
  map.db_version = db.version();
  auto db_age = db.get_age();

  // 扫描全部集合以合并同一根在不同集合中的要求。
  for(auto & [set_id, set]: db.sets) {
    // 终态集合无需代理继续维持静默。
    if (set.is_active()) {
      // 已静默的集合仍请求静默进行中，促使代理明确报告实际完成状态。
      auto requested = set.get_requested_member_state();
      // we only report active sets;
      // 逐个投影本集合仍参与的根。
      for(auto & [root, member]: set.members) {
        // 被排除的根不能延长其他集合对同一根的要求。
        if (member.excluded) {
          continue;
        }

        // for a quiesce map, we want to report active roots as either QUIESCING or RELEASING
        // this is to make sure that clients always have a reason to report back and confirm
        // the quiesced state.
        // 计算此集合对该根单独要求的剩余时长。
        auto ttl = get_root_ttl(set, member, db_age);
        // 首次出现时建立目标，后续同名根复用原条目。
        auto root_it = map.roots.try_emplace(root, QuiesceMap::RootInfo { requested, ttl }).first;

        // the logic below resolves conditions when members representing the same root have different state/ttl
        // The state should be min, e.g. QUIESCING if at least one member is QUIESCING
        // The ttl should be large enough to cover all aggregated states, i.e. max
        // 只要还有集合需要静默，另一集合的释放要求就不能解除该根的静默。
        root_it->second.state = std::min(root_it->second.state, requested);
        // 跨集合取最长剩余时长，避免较短期限提前结束共同需求。
        root_it->second.ttl = std::max(root_it->second.ttl, ttl);
      }
    }
  }
}
