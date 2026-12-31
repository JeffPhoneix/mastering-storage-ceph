#include "mds/QuiesceAgent.h"
#include "common/debug.h"
#include "include/ceph_assert.h"
#include "include/Context.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds_quiesce
#undef dout_prefix
#define dout_prefix *_dout << "quiesce.agt <" << __func__ << "> "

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

template <class CharT, class Traits>
std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceAgent::TrackedRootsVersion& tr)
{
  return os << "tracked_roots[armed: " << tr.armed << ", v: " << tr.db_version << " r: " << tr.roots.size() << "]";
}

// 按新视图重建根索引，复用仍在跟踪的请求并把执行交给代理线程。
bool QuiesceAgent::db_update(QuiesceMap& map)
{
  // copy of the current roots
  // 复制当前表的共享引用，后续逐根更新无需一直占用代理锁。
  TrackedRoots current_roots = tracked_roots();
  TrackedRoots new_roots;

  dout(20) << "got a db update version " << map.db_version << " with " << map.roots.size() << " roots" << dendl;

  // 遍历下发的完整根表，删除条目时用返回的迭代器接续。
  for (auto their_it = map.roots.begin(); their_it != map.roots.end();) {
    auto &[root, info] = *their_it;
    TrackedRootRef tracked_root_ref;

    // 无效占位状态不能作为代理指令。
    ceph_assert(info.state > QS__INVALID);

    // 失败根既不进入下一版索引，也不保留在差异表中。
    if (info.state >= QS__FAILURE) {
      // we don't care about roots in failed states
      dout(5) << "ignoring a root in a failed state: '" << root << "', " << info.state << dendl;
      their_it = map.roots.erase(their_it);
      continue;
    }

    // 同名根沿用已有句柄和结果，避免版本变化导致重复提交。
    if (const auto& my_it = current_roots.find(root); my_it != current_roots.end()) {
      // keep the existing root
      new_roots.insert(*my_it);
      tracked_root_ref = my_it->second;
    } else {
      // introduce a new root
      // 首次遇到的根以当前目标和剩余时长建立记录。
      tracked_root_ref = std::make_shared<TrackedRoot>(info.state, info.ttl);
      new_roots[root] = tracked_root_ref;
    }

    // 单根加锁，使目标刷新和结果比较不会被完成回调拆开。
    std::lock_guard l(*tracked_root_ref);
    // 即便状态相同也要按本次通知刷新本机截止点。
    tracked_root_ref->update_committed(info);

    // 根据已收到的静默与取消结果计算本地进度。
    auto actual_state = tracked_root_ref->get_actual_state();
    
    // 仅把偏离下发目标的根改写成实际状态及剩余时间。
    if (actual_state != info.state) {
      // we have an update for the state
      info.state = actual_state;
      info.ttl = tracked_root_ref->get_ttl();
    } else {
      // our tracked root has the same state as the db
      // we can just drop it from the response
      // 从差异表删除不影响新索引中对该根的持有。
      their_it = map.roots.erase(their_it);
      continue;
    }
    ++their_it;
  }

  // ack with the known state stored in `map`
  // 一次交付完整的新索引，未再出现的根随旧引用释放而退出。
  set_pending_roots(map.db_version, std::move(new_roots));

  // to avoid ack races with the agent_thread,
  // never send a synchronous ack
  // 禁止管理器同步发送这份差异，统一由工作线程按处理版本回报。
  return false;
}

// 在同一线程串行发起静默、取消和版本确认。
void* QuiesceAgent::agent_thread_main() {
  // 共享阶段标志在代理锁下交接，调用外部接口时释放此锁。
  std::unique_lock agent_lock(agent_mutex);

  // 停止请求只在轮次边界生效，已开始的一轮仍会收尾。
  while (!stop_agent_thread) {
    TrackedRootsVersion old;

    // 仅有结果回调时复查当前表，有新通知才切换版本。
    if (pending.armed) {
      // 先保留旧表的引用，避免在代理锁内析构根并回调 MDS。
      std::swap(old, current);
      current.roots.swap(pending.roots);
      // 让后面的确认携带与本轮根表配套的版本。
      current.db_version = pending.db_version;
    }

    dout(20)
        << "old = " << old.db_version
        << ", current = " << current.db_version
        << dendl;

    // it's safe to clear the pending roots under agent_lock because it shouldn't
    // ever hold a last shared ptr to quiesced tracked roots, causing their destructors to run cancel.
    // 清空已消费的待处理标记，再宣布当前轮开始。
    pending.clear();
    current.armed = true;
    // 先消费旧的复查请求，解锁后到达的回调可再次置位。
    upkeep_needed = false;

    // for somebody waiting for the internal state to progress
    // 通知等待阶段变化的调用方，再放锁执行可能重入的请求。
    agent_cond.notify_all();
    agent_lock.unlock();

    _agent_thread_will_work();

    // 即使没有根差异，也可用空表确认处理的版本。
    QuiesceMap ack(current.db_version);
  
    // upkeep what we believe is the current state.
    // 逐根决定本轮动作，期间数据库线程仍可刷新共享根的目标。
    for (auto& [root, info] : current.roots) {

      // 在根锁内一次读取目标、句柄和完成结果，外部调用留到解锁后。
      info->lock();
      bool should_quiesce = info->should_quiesce();
      // 没有句柄也没有结果才首次提交，同步失败留下的结果会阻止重发。
      bool issue_quiesce = should_quiesce && !info->quiesce_request && !info->quiesce_result;
      std::optional<QuiesceInterface::RequestHandle> cancel_handle;
      // 不再要求保持静默且尚未取消时，取出可选句柄供锁外使用。
      if (!should_quiesce && !info->cancel_result) {
        cancel_handle = info->quiesce_request;
      }
      // 本轮差异取自动作前的状态，稍后写入的结果不追改此表。
      auto actual_state = info->get_actual_state();
      // 一致的根省略，管理器可按请求状态解释未列出的根。
      if (info->committed_state != actual_state) {
        ack.roots[root] = { actual_state, info->get_ttl() };
      }
      // 提交可能同步调用完成上下文，持有根锁会阻塞回调。
      info->unlock();

      if (issue_quiesce) {
        // 弱引用允许弃用的根析构并取消请求，但不延长回调中代理自身的寿命。
        std::weak_ptr<TrackedRoot> weak_info = info;
        // 交出完成上下文，返回的句柄只用来定位后续取消操作。
        auto request_handle = quiesce_control.submit_request(root, new LambdaContext([weak_info, submitted_root = root, this](int rc) {
          // 旧根已经销毁时忽略迟到的结果，不按路径误写新根。
          if (auto info = weak_info.lock()) {
            dout(20) << "completing request (rc=" << rc << ") for '" << submitted_root << "'" << dendl;
            // 在根锁下发布结果，允许回调先于提交函数返回。
            info->lock();
            info->quiesce_result = rc;
            info->unlock();

            // TODO: capturing QuiesceAgent& `this` is potentially dangerous
            //       the assumption is that since the tracked root pointer is weak
            //       it will have been deleted by the QuiesceAgent shutdown sequence
            // 释放根锁后再取得代理锁，唤醒线程重新汇总状态。
            set_upkeep_needed();
          }
          dout(20) << "done with submit callback for '" << submitted_root << "'" << dendl;
        }));

        dout(10) << "got request handle <" << request_handle << "> for '" << root << "'" << dendl;
        // 把句柄和析构所需的取消函数一起保存，保留可能已到达的结果。
        info->lock();
        info->quiesce_request = request_handle;
        info->cancel = quiesce_control.cancel_request;
        info->unlock();
      // 只有保存过有效句柄才可向缓存请求取消。
      } else if (cancel_handle) {
        dout(10) << "Calling `cancel` on `" << root << "` with handle <" << *cancel_handle << ">" << dendl;
        // 锁外按请求号取消，避免与 MDS 内部完成路径互相等待。
        int rc = quiesce_control.cancel_request(*cancel_handle);
        if (rc != 0) {
          dout(1) << "ERROR (" << rc << ") when trying to cancel quiesce request id: " << *cancel_handle << dendl;
        }
        // 无论成功失败都记录本次结果，供以后区分已释放与过期。
        info->lock();
        info->cancel_result = rc;
        info->unlock();
      }
    }

    _agent_thread_did_work();

    // send the ack and clear the old roots outside of the lock
    // 未换表时旧视图仍是默认零版本，此处并非比较上次发送的版本。
    bool new_version = current.db_version != old.db_version;
    // 版本有别或存在根差异时发送，允许空差异确认。
    if (new_version || !ack.roots.empty()) {
      dout(20) << "asynchronous ack for " << (new_version ? "a new" : "the current") << " version: " << ack << dendl;
      // 将差异表移交给管理器，本轮不等待领导者应用确认。
      int rc = quiesce_control.agent_ack(std::move(ack));
      // 接口报错只记日志，这里不重新排队该确认。
      if (rc != 0) {
        dout(3) << "asynchronous ack for " << (new_version ? "a new" : "the current") << " version got error: " << rc << dendl;
      }
    }
    // 锁外放弃旧表，已移除根可能在此触发取消。
    old.clear();
    ack.clear();

    // 重新持锁检查工作期间到达的通知和回调。
    agent_lock.lock();

    // 本轮遍历结束，等待方还要检查是否有后续工作。
    current.armed = false;
    // a new pending version could be set while we weren't locked
    // if that's the case just go for another pass
    // otherwise, wait for updates
    // 只有既无工作又未停止才睡眠，唤醒后重新检查全部条件。
    while (!pending.armed && !current.armed && !upkeep_needed && !stop_agent_thread) {
      // for somebody waiting for the thread to idle
      agent_cond.notify_all();
      // 等待期间释放代理锁，使通知方能够写入更新。
      agent_cond.wait(agent_lock);
    }
  }
  // 退出循环前唤醒仍在等阶段变化的线程。
  agent_cond.notify_all();
  return nullptr;
}

// 用最新通知覆盖待处理视图，包括重置所用的零版本。
void QuiesceAgent::set_pending_roots(QuiesceDbVersion version, TrackedRoots&& new_roots)
{
  // 与工作线程的换表操作互斥，避免取到版本和根表的不同组合。
  std::unique_lock l(agent_mutex);

  // 版本回退只作记录，不能因此丢掉清空根的请求。
  bool rollback = current.db_version > version;

  if (rollback) {
    dout(5) << "version rollback to " << version 
      << ". current = " << current.db_version
      << ", pending = " << pending.db_version << dendl;
  }

  // set the pending version unconditionally
  // 在同一临界区发布版本、根表和就绪标记。
  pending.db_version = version;
  pending.roots = std::move(new_roots);
  pending.armed = true;

  // 唤醒工作线程，使空根表也能触发旧请求清理。
  agent_cond.notify_all();
}

// 将一个或多个完成回调合并成一次待复查信号。
void QuiesceAgent::set_upkeep_needed()
{
  // 持有等待谓词所用的锁，避免检查与睡眠之间漏掉完成通知。
  std::unique_lock l(agent_mutex);

  dout(20)
      << "current = " << current.db_version
      << ", pending = " << pending.db_version << dendl;

  // 即使当前轮尚在遍历也保留下一轮复查要求。
  upkeep_needed = true;
  agent_cond.notify_all();
}

// 根失去最后一个持有者时，补做尚未显式执行的取消。
QuiesceAgent::TrackedRoot::~TrackedRoot()
{
  std::optional<QuiesceInterface::RequestHandle> request_handle;

  // 在根锁内移出请求号并核对是否已有取消结果。
  lock();
  request_handle.swap(quiesce_request);
  // 已经取消过即使失败也不在析构中重试。
  bool should_cancel = !cancel_result.has_value();
  unlock();

  // 同时具备句柄和取消入口时才在锁外终止遗留请求。
  if (should_cancel && request_handle && cancel) {
    dout(10) << "Calling `cancel` on an abandoned root with handle <" << request_handle << ">" << dendl;
    // 根已退出跟踪，取消结果无需再写回差异表。
    cancel(*request_handle);
  }

  dout(20) << "done with request handle <" << request_handle << ">" << dendl;
}
