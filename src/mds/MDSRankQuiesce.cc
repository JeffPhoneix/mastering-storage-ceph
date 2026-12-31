/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2024 IBM, Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "MDSRank.h"
#include "MDCache.h"
#include "mon/MonClient.h"

#include "QuiesceDbManager.h"
#include "QuiesceAgent.h"

#include "messages/MMDSQuiesceDbListing.h"
#include "messages/MMDSQuiesceDbAck.h"

#include <boost/url.hpp>
#include <chrono>
#include <ranges>
#include <algorithm>
#include <queue>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds_quiesce
#undef dout_prefix
#define dout_prefix *_dout << "quiesce.mds." << whoami << " <" << __func__ << "> "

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

// 校验静默集合命令并提交给本机数据库管理器，成功入队后由上下文答复。
void MDSRank::command_quiesce_db(const cmdmap_t& cmdmap, asok_finisher on_finish)
{
  // validate the command:
  using ceph::common::cmd_getval;
  using ceph::common::cmd_getval_or;
  using std::chrono::duration_cast;
  // 命令时间参数以浮点秒表示，进入数据库前统一换算为纳秒。
  using dd = std::chrono::duration<double>;

  // 六个动作分别读取，保留同时指定多个动作的证据。
  bool op_include = cmd_getval_or<bool>(cmdmap, "include", false);
  bool op_query = cmd_getval_or<bool>(cmdmap, "query", false);
  bool op_exclude = cmd_getval_or<bool>(cmdmap, "exclude", false);
  bool op_reset = cmd_getval_or<bool>(cmdmap, "reset", false);
  bool op_release = cmd_getval_or<bool>(cmdmap, "release", false);
  bool op_cancel = cmd_getval_or<bool>(cmdmap, "cancel", false);
  // 全选影响取消范围的校验和返回集合过滤，集合标识另行保存。
  bool all = cmd_getval_or<bool>(cmdmap, "all", false);
  std::optional<std::string> set_id = cmd_getval<std::string>(cmdmap, "set_id");

  // 缺少根列表时传空容器，空与非空会改变同一操作码的含义。
  auto roots = cmd_getval_or<std::vector<std::string>>(cmdmap, "roots", std::vector<std::string> {});

  // 只统计动作开关，等待和版本条件可以附加到动作上。
  int all_ops = op_include + op_exclude + op_reset + op_release + op_cancel + op_query;

  // 多个动作无法编码为一次根操作，直接返回参数错误。
  if (all_ops > 1) {
    bufferlist bl;
    on_finish(-EINVAL, "Operations [include, exclude, reset, release, cancel, query] are mutually exclusive", bl);
    return;
  // 默认采用包含操作，未给根时自然编码成查询。
  } else if (all_ops == 0) {
    op_include = true;
  }

  // 释放和取消面向整个集合，带根会被解释成重置或排除。
  if ((op_release || op_cancel) && roots.size() > 0) {
    bufferlist bl;
    on_finish(-EINVAL, "Operations [release, cancel] don't take roots", bl);
    return;
  }

  // 显式取消未指名集合时要求确认全选，避免误取消全部活动集合。
  if (op_cancel && !set_id && !all) {
    bufferlist bl;
    on_finish(-EINVAL, "Operation `cancel` requires a `--set-id` or `--all` to cancel all active sets", bl);
    return;
  }

  // 重置必须指明要替换成员的集合。
  if (op_reset && !set_id) {
    bufferlist bl;
    on_finish(-EINVAL, "Operation `reset` requires a `--set-id`", bl);
    return;
  }

  // 空根会把重置编码成释放，在命令入口拒绝这种歧义。
  if (op_reset && roots.empty()) {
    bufferlist bl;
    on_finish(-EINVAL, "Operation `reset` expects at least one root", bl);
    return;
  }

  // 查询不能带根，否则同一操作码表达的是添加成员。
  if (op_query && roots.size() > 0) {
    bufferlist bl;
    on_finish(-EINVAL, "Operation `query` doesn't take any roots", bl);
    return;
  }

  // 本机没有管理器时无法接管回调，直接向命令端返回故障。
  if (!quiesce_db_manager) {
    bufferlist bl;
    on_finish(-EFAULT, "No quiesce db manager instance", bl);
    return;
  }

  // 上下文随请求排队，保存等待结束后生成答复所需的信息。
  struct Ctx : public QuiesceDbManager::RequestContext {
    // 命令完成函数移入后只通过本上下文调用。
    asok_finisher on_finish;
    // 决定是否返回未点名的非活动集合。
    bool all = false;
    // 保存受理请求的守护进程全局编号，供成功提交后的响应使用。
    mds_gid_t me;

    // 将数据库时长还原为命令接口使用的秒数。
    double sec(QuiesceTimeInterval duration) {
      return duration_cast<dd>(duration).count();
    }

    // 事件与参考点都是数据库年龄，二者相减得到经过时间。
    double age(QuiesceTimeInterval of, QuiesceTimeInterval ref) {
      return sec(ref - of);
    }

    // 缺省以生成响应时的数据库年龄作为观察时刻。
    double age(QuiesceTimeInterval of = QuiesceTimeInterval::zero()) {
      return age(of, response.db_age);
    }

    // 管理器完成请求或结束等待后，将返回码和集合视图一起交付。
    void finish(int rc)
    {
      auto f = Formatter::create_unique("json-pretty");
      CachedStackStringStream css;
      bufferlist outbl;

      auto dump_seconds = [&f](const std::string_view& name, double seconds) {
        f->dump_format_unquoted(name, "%0.1f", seconds);
      };

      f->open_object_section("response"); {
        f->dump_int("epoch", response.db_version.epoch);
        f->dump_int("leader", me);
        f->dump_int("set_version", response.db_version.set_version);
        f->open_object_section("sets"); {
          // 遍历本次响应所含的集合，逐个决定是否向命令端展示。
          for (auto&& [set_id, set] : response.sets) {
            // 默认略过已结束的集合，但保留显式点名的那一个。
            if (!all && !set.is_active() && set_id != request.set_id) {
              continue;
            }
            f->open_object_section(set_id); {
              f->dump_int("version", set.version);
              QuiesceTimeInterval ref = response.db_age;
              // 非活动集合用最后记录的状态时间作参考，成员年龄不再随查询时间增长。
              if (!set.is_active()) {
                ref = set.rstate.at_age;
              }
              dump_seconds("age_ref", age(ref));
              f->open_object_section("state"); {
                f->dump_string("name", quiesce_state_name(set.rstate.state));
                dump_seconds("age", age(set.rstate.at_age, ref));
              } f->close_section();
              dump_seconds("timeout", sec(set.timeout));
              dump_seconds("expiration", sec(set.expiration));
              f->open_object_section("members"); {
                // 包括已排除的成员，以便调用方区分成员状态和参与资格。
                for (auto&& [root, info] : set.members) {
                  f->open_object_section(root); {
                    f->dump_bool("excluded", info.excluded);
                    f->open_object_section("state"); {
                      f->dump_string("name", quiesce_state_name(info.rstate.state));
                      dump_seconds("age", age(info.rstate.at_age, ref));
                    } f->close_section();
                  } f->close_section();
                }
              } f->close_section();
            } f->close_section();
          }
        } f->close_section();
      } f->close_section();

      f->flush(outbl);
      // 传回管理器的结果码，响应中有集合信息也可能表示等待失败。
      on_finish(rc, css->str(), outbl);
    }
  };

  // 上下文需要跨越命令函数的返回点，提交失败时由本函数回收。
  auto* ctx = new Ctx();

  // 采用监视器分配的全局编号，与成员和领导者标识保持一致。
  QuiesceInterface::PeerId me = mds_gid_t(monc->get_global_id());
  // 转移完成函数并保留本次过滤选项，不依赖命令栈的寿命。
  ctx->on_finish = std::move(on_finish);
  ctx->all = all;
  ctx->me = me;

  // 先清空请求再填入选项，显式查询可沿用默认空根操作。
  ctx->request.reset([&](auto& r) {
    // 不指定集合时由动作决定是新建、查询全部还是取消全部。
    r.set_id = set_id;

    // 将根列表转成去重的集合，空列表等价于查询。
    if (op_include) {
      r.include_roots(roots);
    // 排除操作与取消共用编码，空列表会被识别为取消。
    } else if (op_exclude) {
      r.exclude_roots(roots);
    // 重置同时纳入所列根并排除未列出的旧成员。
    } else if (op_reset) {
      r.reset_roots(roots);
    // 请求正常释放，能否进入释放阶段由管理器按集合状态判断。
    } else if (op_release) {
      r.release();
    // 用空根排除表示取消，未指定集合时作用于所有活动集合。
    } else if (op_cancel) {
      r.cancel();
    }

    double timeout;

    // 有限等待优先于无限等待，仅决定本次请求等待结果的时长。
    if (cmd_getval(cmdmap, "await_for", timeout)) {
      r.await = duration_cast<QuiesceTimeInterval>(dd(timeout));
    // 只给等待开关时使用最大时长，集合本身仍可能超时或过期。
    } else if (cmd_getval_or<bool>(cmdmap, "await", false)) {
      r.await = QuiesceTimeInterval::max();
    }

    // 设置静默达成后允许维持的时长，释放阶段沿用这一期限。
    if (cmd_getval(cmdmap, "expiration", timeout)) {
      r.expiration = duration_cast<QuiesceTimeInterval>(dd(timeout));
    }

    // 各新成员从加入时分别计算达成静默的时间预算。
    if (cmd_getval(cmdmap, "timeout", timeout)) {
      r.timeout = duration_cast<QuiesceTimeInterval>(dd(timeout));
    }

    int64_t ifv;
    // 将条件版本留给管理器在执行时与目标集合版本比较。
    if (cmd_getval(cmdmap, "if_version", ifv)) {
      r.if_version = QuiesceSetVersion(ifv);
    }
  });

  dout(20) << "Submitting " << ctx->request << dendl;
  // 只有本机担任领导者才接收入队，返回零后由管理器完成上下文。
  int rc = quiesce_db_manager->submit_request(ctx);
  // 同步拒绝时补充当前映射中的任期和领导者，供调用方重新定位。
  if (rc != 0) {
    bufferlist bl;
    auto f = Formatter::create_unique("json-pretty");
    f->open_object_section("response");
    f->dump_int("epoch", mdsmap->get_epoch());
    f->dump_int("leader", mdsmap->get_quiesce_db_cluster_leader());
    f->close_section();
    f->flush(bl);
    // on_finish was moved there, so should only call via the ctx.
    // 回调已移入上下文，拒绝入队时也只能从这里答复一次。
    ctx->on_finish(rc, "Error submitting the command to the local db manager", bl);
    // 管理器没有接管失败的提交，调用方负责释放上下文。
    delete ctx;
  }
}

// 绑定管理器到代理的通知通道，避免回调长期持有代理。
static void rebind_agent_callback(std::shared_ptr<QuiesceAgent> agt, std::shared_ptr<QuiesceDbManager> mgr) {
  // 任一端尚未就绪时不安装通知。
  if (!agt || !mgr) {
    return;
  }
  std::weak_ptr<QuiesceAgent> weak_agent = agt;
  // 替换先前的应答策略，让后续版本交由当前代理执行。
  mgr->reset_agent_callback([weak_agent](QuiesceMap& update) {
    // 通知期间临时持有代理，把是否同步确认的决定交给它。
    if (auto agent = weak_agent.lock()) {
      return agent->db_update(update);
    } else {
      // 代理已销毁时禁止将未执行的视图当作同步确认。
      return false;
    }
  });
}

// 随 MDSMap 更新重建静默成员关系、消息路由和本地应答方式。
void MDSRank::quiesce_cluster_update() {
  // the quiesce leader is the lowest rank with the highest state up to ACTIVE
  QuiesceClusterMembership membership;
  // 使用进程全局编号识别成员，同一 rank 重启后可对应不同实例。
  QuiesceInterface::PeerId me = mds_gid_t(monc->get_global_id());

  // 直接取映射指定的领导者和成员，不在本地重新选举。
  mdsmap->get_quiesce_db_cluster(membership.leader, membership.members);

  // 将映射版本、进程身份和文件系统名随本次成员关系一起发布。
  membership.epoch = mdsmap->get_epoch();
  membership.me = me;
  membership.fs_name = mdsmap->get_fs_name();

  dout(5) << "epoch:" << membership.epoch << " me:" << me << " leader:" << membership.leader << " members:" << membership.members 
    << (mdsmap->is_degraded() ? " (degraded)" : "") << dendl;

  // 只有存在有效领导者时才安装确认与数据库复制通道。
  if (membership.leader != QuiesceClusterMembership::INVALID_MEMBER) {
    // 发送时按本次成员快照决定目标，远端地址从当时的映射获取。
    membership.send_ack = [=, this](QuiesceMap&& ack) {
      // 本机领导者走本地队列，省去消息编解码。
      if (me == membership.leader) {
        // loopback
        // 此分支不传播入队返回值，返回零不能证明确认已被采纳。
        quiesce_db_manager->submit_peer_ack({me, std::move(ack)});
        return 0;
      } else {
        // 持有 MDS 锁检查目标并读取地址，防止两步之间映射被替换。
        std::lock_guard guard(mds_lock);

        // 快照中的领导者已离开当前映射时返回找不到目标。
        if (mdsmap->get_state_gid(membership.leader) == MDSMap::STATE_NULL) {
          dout(5) << "couldn't find the leader " << membership.leader << " in the map" << dendl;
          return -ENOENT;
        }
        auto addrs = mdsmap->get_info_gid(membership.leader).addrs;

        dout(10) << "sending ack " << ack << " to the leader " << membership.leader << dendl;
        // 连同发送者全局编号封装差异表，供领导者按成员汇总。
        auto ack_msg = make_message<MMDSQuiesceDbAck>(
            QuiesceDbPeerAck{me, std::move(ack)});
        // 将消息交给发送路径，此时尚未收到对端处理结果。
        return send_message_mds(ack_msg, addrs);
      }
    };

    // 同一清单通道用于复制集合变化和领导者接管时的版本探询。
    membership.send_listing_to = [=, this](QuiesceInterface::PeerId to, QuiesceDbListing&& db) {
      // 在 MDS 锁下按目标进程编号找地址，避免向复用同一 rank 的实例误投。
      std::lock_guard guard(mds_lock);
      // 对端已从映射消失时停止发送并返回负错误码。
      if (mdsmap->get_state_gid(to) == MDSMap::STATE_NULL) {
        dout(5) << "couldn't find the peer " << to << " in the map" << dendl;
        return -ENOENT;
      }
      auto addrs = mdsmap->get_info_gid(to).addrs;
      dout(10) << "sending listing " << db << " to the peer " << to << dendl;
      // 将本机身份与清单一起移入消息，接收方可识别来源。
      auto listing_msg = make_message<MMDSQuiesceDbListing>(
          QuiesceDbPeerListing{me, std::move(db)});
      // 返回消息发送路径的结果，副本应用进度另由确认反映。
      return send_message_mds(listing_msg, addrs);
    };
  }

  // 默认只更新成员信息，必要时同时交付一条内部请求。
  QuiesceDbManager::RequestContext* inject_request = nullptr;

  bool degraded = mdsmap->is_degraded();

  // 仅降级时的领导者发起全量取消，避免继续依赖不完整的成员确认。
  if (degraded && membership.is_leader()) {
    dout(5) << "WARNING: injecting a cancel all request"
      << " members: " << membership.members
      << " in: " << mdsmap->get_num_in_mds() 
      << " up: " << mdsmap->get_num_up_mds() 
      << " sr: " << mdsmap->get_num_standby_replay_mds()
      << dendl;
    
    // 内部取消复用普通请求队列，无需外部命令回调。
    struct CancelAll: public QuiesceDbManager::RequestContext {
      // 保留发起 rank 供完成时记录来源。
      mds_rank_t whoami;
      // 不指定集合编号，使空根取消匹配全部活动集合。
      CancelAll(mds_rank_t whoami) : whoami(whoami) {
        request.cancel();
      }
      // 内部请求只记录完成结果，不向某个命令客户端答复。
      void finish(int rc) override {
        dout(rc == 0 ? 15 : 3) << "injected cancel all completed with rc: " << rc << dendl;
      }
    };

    // 随成员变更交给管理器，参与处理时插到待处理请求队首。
    inject_request = new CancelAll(whoami);
  }

  // 非活动实例改用同步应答，不再向本地缓存提交静默请求。
  if (!is_active()) {
    // 固定本次映射的降级状态和回放身份，直接改写待确认的根表。
    quiesce_db_manager->reset_agent_callback([whoami = whoami, degraded, is_sr = is_standby_replay()](QuiesceMap& quiesce_map) {
      // 仅保留需要显式报告状态差异的根，删除时沿返回位置继续。
      for (auto it = quiesce_map.roots.begin(); it != quiesce_map.roots.end();) {
        switch (it->second.state) {
        // 对要求建立静默的根，按本机能否参与给出替代结果。
        case QS_QUIESCING:
          // 降级优先于备用回放身份，明确报告失败。
          if (degraded) {
            it->second.state = QS_FAILED;
            dout(3) << "DEGRADED RESPONDER: reporting '" << it->first << "' as " << it->second.state << dendl;
            ++it;
          // 健康的备用回放实例直接报告已静默，无需提交路径请求。
          } else if (is_sr) {
            it->second.state = QS_QUIESCED;
            dout(15) << "STANDBY REPLAY RESPONDER: reporting '" << it->first << "' as " << it->second.state << dendl;
            ++it;
          } else {
            // just ack.
            dout(20) << "INACTIVE RESPONDER: reporting '" << it->first << "' as " << it->second.state << dendl;
            // 普通非活动实例只确认版本，不声称本地已达成静默。
            it = quiesce_map.roots.erase(it);
          }
          break;
        default:
          // 其它目标不产生本地差异，从同步回报中移除。
          it = quiesce_map.roots.erase(it);
          break;
        }
      }
      // 返回真让管理器使用改写后的表同步发送确认。
      return true;
    });

    // 已有代理失去通知来源后仍可能持有旧的静默请求。
    if (quiesce_agent) {
      // reset the agent if it's present
      // because it won't receive any more callbacks
      // 异步交付空表，避免在持有 MDS 锁时等待取消路径重新取锁。
      quiesce_agent->reset_async();
    }
  } else {
    // 活动实例恢复由代理执行请求并异步报告进度。
    rebind_agent_callback(quiesce_agent, quiesce_db_manager);
  }

  // 应答策略就绪后再发布成员变更和可选的取消请求。
  quiesce_db_manager->update_membership(membership, inject_request);
}

// 在普通消息处理前识别静默清单和确认，返回值表示消息是否已消费。
bool MDSRank::quiesce_dispatch(const cref_t<Message> &m) {
  const int type = m->get_type();
  // 其它消息留给原有的 MDS 分派路径。
  if (type != MSG_MDS_QUIESCE_DB_LISTING && type != MSG_MDS_QUIESCE_DB_ACK) {
    return false;
  }

  /* Quiesce db messages are consumed here, from the top of _dispatch(), and
   * so never reach MDSRank::handle_message() where the other message phases
   * are charged; the timer has to live here to see them at all. */
  MDSPhaseTracker::Timer phase_timer(&phase_tracker, l_mdsp_quiesce_message);

  try {
    switch(type) {
      // 清单携带数据库记录，可用于副本更新或接管时交换版本。
      case MSG_MDS_QUIESCE_DB_LISTING:
      {
        const auto& req = ref_cast<MMDSQuiesceDbListing>(m);
        mds_gid_t gid;
        QuiesceDbPeerListing peer_listing;
        // 先完整解出来源和清单，解码失败时不向管理器提交半份记录。
        req->decode_payload_into(peer_listing);
        // 管理器缺失时只丢弃这条清单，消息仍算已消费。
        if (quiesce_db_manager) {
          dout(10) << "got " << peer_listing << dendl;
          // 由管理器检查成员关系和任期，入队后再由数据库线程应用。
          int result = quiesce_db_manager->submit_peer_listing(std::move(peer_listing));
          // 拒收只记录结果，本层不重放旧清单。
          if (result != 0) {
            dout(3) << "submit error (" << result << ")" << dendl;
          }
        } else {
          dout(5) << "no db manager to process " << peer_listing << dendl;
        }
        return true;
      }
      // 确认携带发送者对某个数据库版本的根状态差异。
      case MSG_MDS_QUIESCE_DB_ACK:
      {
        const auto& req = ref_cast<MMDSQuiesceDbAck>(m);
        mds_gid_t gid;
        QuiesceDbPeerAck peer_ack;
        // 从消息载荷恢复发送者和差异表，供领导者核对成员身份。
        req->decode_payload_into(peer_ack);
        // 缺少管理器时无法汇总确认，也不交给其它消息处理器。
        if (quiesce_db_manager) {
          dout(10) << "got " << peer_ack << dendl;
          // 本机必须仍是领导者且来源仍属成员，确认才可进入队列。
          int result = quiesce_db_manager->submit_peer_ack(std::move(peer_ack));
          // 提交失败不会改变本层已识别这条消息的事实。
          if (result != 0) {
            dout(3) << "error (" << result << ") submitting and ack" << dendl;
          }
        } else {
          dout(5) << "no db manager to process " << peer_ack << dendl;
        }
        return true;
      }
      default: break;
    }
  }
  // 缓冲区解码异常跳过提交，未触发致命策略时返回未消费。
  catch (const ceph::buffer::error &e) {
    if (cct) {
      dout(-1) << "failed to decode message of type " << m->get_type()
                 << " v" << m->get_header().version
                 << ": " << e.what() << dendl;
      dout(10) << "dump: \n";
      m->get_payload().hexdump(*_dout);
      *_dout << dendl;
      if (cct->_conf->ms_die_on_bad_msg) {
        ceph_abort();
      }
    }
  }
  // 让调用方决定解码失败后的后续分派。
  return false;
}

// 将本地代理的提交、取消和上报操作接到缓存及静默数据库。
void MDSRank::quiesce_agent_setup() {
  // TODO: replace this with a non-debug implementation
  //       Potentially, allow the debug interface under some runtime configuration

  // 代理启动后即可回报结果，因此必须先有管理器。
  ceph_assert(quiesce_db_manager);

  using RequestHandle = QuiesceInterface::RequestHandle;
  using QuiescingRoot = std::pair<RequestHandle, Context*>;

  std::shared_ptr<std::unordered_map<QuiesceRoot, QuiescingRoot>> dummy_requests;
#ifdef QUIESCE_ROOT_DEBUG_PARAMS
  dummy_requests = std::make_shared<std::unordered_map<QuiesceRoot, QuiescingRoot>>();
#endif

  // 先配齐三个入口，再创建会立即启动线程的代理。
  QuiesceAgent::ControlInterface ci;

  // 接收根标识和完成上下文，返回值只负责标识可取消的请求。
  ci.submit_request = [this, dummy_requests](QuiesceRoot root, Context* c)
      -> std::optional<RequestHandle> {
    // 按 URI 引用解析根，真实路径从路径部分提取。
    auto uri = boost::urls::parse_uri_reference(root);
    // 解析失败立即完成上下文并返回空句柄，不创建缓存请求。
    if (!uri) {
      dout(5) << "error parsing the quiesce root as an URI: " << uri.error() << dendl;
      c->complete(uri.error());
      return std::nullopt;
    }

    dout(10) << "submit_request: " << uri << dendl;

    bool the_real_deal = true;
    std::chrono::milliseconds quiesce_delay_ms = 0ms;
#ifdef QUIESCE_ROOT_DEBUG_PARAMS
    if (auto pit = uri->params().find("delayms"); pit != uri->params().end()) {
      try {
        quiesce_delay_ms = std::chrono::milliseconds((*pit).has_value ? std::stoul((*pit).value) : 1000);
      } catch (...) {
        dout(5) << "error parsing the time to quiesce for query: " << uri->query() << dendl;
        c->complete(-EINVAL);
        return std::nullopt;
      }
    }
    std::optional<double> debug_quiesce_after;
    if (auto pit = uri->params().find("q"); pit != uri->params().end()) {
      try {
        debug_quiesce_after = (*pit).has_value ? std::stod((*pit).value) : 1 /*second*/;
      } catch (...) {
        dout(5) << "error parsing the time for debug quiesce for query: " << uri->query() << dendl;
        c->complete(-EINVAL);
        return std::nullopt;
      }
    }
    std::optional<double> debug_fail_after;
    if (auto pit = uri->params().find("f"); pit != uri->params().end()) {
      try {
        debug_fail_after = (*pit).has_value ? std::stod((*pit).value) : 1 /*second*/;
      } catch (...) {
        dout(5) << "error parsing the time for debug fail for query: " << uri->query() << dendl;
        c->complete(-EINVAL);
        return std::nullopt;
      }
    }
    std::optional<mds_rank_t> debug_rank;
    if (auto pit = uri->params().find("r"); pit != uri->params().end()) {
      try {
        if ((*pit).has_value) {
          debug_rank = (mds_rank_t)std::stoul((*pit).value);
        }
      } catch (...) {
        dout(5) << "error parsing the rank for debug pin for query: " << uri->query() << dendl;
        c->complete(-EINVAL);
        return std::nullopt;
      }
    }

    if (debug_rank && (debug_rank >= mdsmap->get_max_mds())) {
        dout(5) << "invalid rank: " << uri->query() << dendl;
        c->complete(-EINVAL);
        return std::nullopt;
    }

    the_real_deal = !debug_quiesce_after && !debug_fail_after && !debug_rank;
#endif

    // 提取路径交给元数据缓存，查询串不参与路径遍历。
    auto path = uri->path();

    // 在 MDS 锁内重新检查降级状态并创建内部请求。
    std::lock_guard l(mds_lock);

    if (the_real_deal) {
      // 即使收到有效指令，实际提交时已经降级也要拒绝。
      if (mdsmap->is_degraded()) {
        dout(3) << "DEGRADED: refusing to quiesce" << dendl;
        // 此处以正的权限错误完成回调，代理按非零结果判失败。
        c->complete(EPERM);
        return std::nullopt;
      }
      // 包装代理回调，由缓存路径静默的完成上下文转交结果。
      auto qc = new MDCache::C_MDS_QuiescePath(mdcache, c);
      // 创建内部路径请求，延迟参数以毫秒计，零值直接分派。
      auto mdr = mdcache->quiesce_path(filepath(path), qc, nullptr, quiesce_delay_ms);
      // 保存请求号供日后取消，取得请求号并不表明静默已达成。
      return mdr ? mdr->reqid : std::optional<RequestHandle>();
    } else {
#ifndef QUIESCE_ROOT_DEBUG_PARAMS
      ceph_abort("quiesce debug parameters are disabled");
#else
      /* we use this branch to allow for quiesce emulation for testing purposes */
      // always create a new request id
      auto req_id = metareqid_t(entity_name_t::MDS(whoami), issue_tid());
      auto [it, inserted] = dummy_requests->try_emplace(path, req_id, c);

      if (!inserted) {
        dout(3) << "duplicate quiesce request for root '" << it->first << "'" << dendl;
        // report error for the duplicate request, just as MDCache would do
        c->complete(-EINPROGRESS);
        return std::nullopt;
      } else if (debug_rank && (debug_rank != whoami)) {
        // the root was pinned to a different rank
        // we should acknowledge the quiesce regardless of the other flags
        it->second.second->complete(0);
        it->second.second = nullptr;
      } else {
        // do quiesce or fail

        bool do_fail = false;
        double delay;
        if (debug_quiesce_after.has_value() && debug_fail_after.has_value()) {
          do_fail = debug_fail_after < debug_quiesce_after;
        } else {
          do_fail = debug_fail_after.has_value();
        }

        if (do_fail) {
          delay = debug_fail_after.value();
        } else {
          delay = debug_quiesce_after.value();
        }

        auto quiesce_task = new LambdaContext([dummy_requests, req_id, do_fail, this](int) {
          // the mds lock should be held by the timer
          ceph_assert(ceph_mutex_is_locked_by_me(mds_lock));
          dout(20) << "quiesce_task: callback by the timer" << dendl;
          auto it = std::ranges::find(*dummy_requests, req_id, [](auto x) { return x.second.first; });
          if (it != dummy_requests->end() && it->second.second != nullptr) {
            dout(20) << "quiesce_task: completing the root '" << it->first << "' as failed: " << do_fail << dendl;
            it->second.second->complete(do_fail ? -EBADF : 0);
            it->second.second = nullptr;
          }
          dout(20) << "quiesce_task: done" << dendl;
        });

        dout(20) << "scheduling a quiesce_task (" << quiesce_task
                 << ") to fire after " << delay
                 << " seconds on timer " << &timer << dendl;
        timer.add_event_after(delay, quiesce_task);
      }
      return it->second.first;
#endif // QUIESCE_ROOT_DEBUG_PARAMS
    }
  };

  // 按提交时返回的请求号在本机查找并中止静默。
  ci.cancel_request = [this, dummy_requests](RequestHandle h) {
    // 查找和终止共用 MDS 锁，避免请求在两步之间被清理。
    std::lock_guard l(mds_lock);

    // 仅对缓存仍持有的请求执行终止。
    if (mdcache->have_request(h)) {
      auto qimdr = mdcache->request_get(h);
      // 交给缓存中止内部请求，返回零表示找到了请求并发起取消。
      mdcache->request_kill(qimdr);
      // no reason to waste time checking for dummy requests
      return 0;
    }

#ifdef QUIESCE_ROOT_DEBUG_PARAMS
    // if we get here then it could be a test (dummy) quiesce
    auto it = std::ranges::find(*dummy_requests, h, [](auto x) { return x.second.first; });
    if (it != dummy_requests->end()) {
      if (auto ctx = it->second.second; ctx) {
        dout(20) << "canceling request with id '" << h << "' for root '" << it->first << "'" << dendl;
        ctx->complete(-ECANCELED);
      }
      dummy_requests->erase(it);
      return 0;
    }
#endif // QUIESCE_ROOT_DEBUG_PARAMS

    // we must indicate that the handle wasn't found
    // so that the agent can properly report a missing
    // outstanding quiesce, preventing a RELEASED transition 
    // 找不到句柄时返回非零，代理将此前已静默的根标为过期。
    return ENOENT;
  };

  // 回报通道只弱引用管理器，允许管理器先于代理退出。
  std::weak_ptr<QuiesceDbManager> weak_db_manager = quiesce_db_manager;
  ci.agent_ack = [weak_db_manager](QuiesceMap && update) {
    // 临时取得管理器引用，保证提交期间对象仍在。
    if (auto manager = weak_db_manager.lock()) {
      // 管理器按当前身份选择本地入队或转发给领导者。
      return manager->submit_agent_ack( std::move(update));
    } else {
      // 管理器已销毁时无法投递本轮结果。
      return ENOENT;
    }
  };

  // 用完整接口启动工作线程，再把管理器的通知绑定到新代理。
  quiesce_agent.reset(new QuiesceAgent(ci));
  // 后续数据库版本经弱引用送入该代理的待处理表。
  rebind_agent_callback(quiesce_agent, quiesce_db_manager);
};
