/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM, Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License db_version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#pragma once

#include "mds/QuiesceDb.h"
#include "common/Thread.h"

#include <algorithm> // for std::max()
#include <condition_variable>
#include <mutex>
#include <optional>
#include <thread>

// 将数据库下发的根视图转换为本 rank 持续持有或取消的静默请求。
class QuiesceAgent {
  public:
    // 由 MDSRank 注入缓存操作和数据库回报通道。
    struct ControlInterface {
      // 提交返回可取消的句柄，静默是否达成另由完成上下文报告。
      QuiesceInterface::RequestSubmit submit_request;
      // 按原请求号解除静默，非零结果会影响根的释放判定。
      QuiesceInterface::RequestCancel cancel_request;
      // 将带数据库版本的本地差异异步交回管理器。
      QuiesceInterface::AgentAck agent_ack;
      // TODO: do we need a "cancel all"?
    };

    // 先保存控制接口，再启动可调用这些接口的工作线程。
    QuiesceAgent(const ControlInterface& quiesce_control)
        : quiesce_control(quiesce_control)
        , stop_agent_thread(false)
        , agent_thread(this) {
      // 独立线程负责遍历根，数据库通知方只需交付新视图。
      agent_thread.create("mds-q-agt");
    };

    // 析构时先等工作线程退出，再释放所跟踪的根。
    virtual ~QuiesceAgent() {
      shutdown();
    }

    /// @brief  WARNING: will reset syncrhonously
    ///         this may call cancel on active roots
    ///         which may lead to a deadlock if the MDS
    ///         lock is being held when calling this.
    ///         Consider `reset_async` if you're holding
    ///         the MDS lock.
    // 同步重置会等待本轮结束，调用者须允许取消路径取得 MDS 锁。
    void reset() {
      // 先锁住视图交换和阶段标志，避免清空时工作线程接走待处理版本。
      std::unique_lock l(agent_mutex);

      // prevent any pending change
      // 放弃尚未生效的根列表。
      pending.clear();

      // let the system settle
      // 等待时释放代理锁，让工作线程完成本轮并通知空闲。
      await_idle_locked(l);

      // we are idle, hence the current holds
      // our only tracked set
      // 空闲后移走当前表，暂存引用以推迟根的析构。
      TrackedRoots current_roots = current.clear();

      l.unlock();

      // do this outside of the lock
      // 锁外释放最后的引用，析构可能回到缓存取消请求。
      current_roots.clear();
    }

    // 持有 MDS 锁时可提交空视图，让工作线程稍后取消被移除的根。
    void reset_async() {
      // 零版本和空根表一起覆盖尚未处理的更新。
      set_pending_roots({0, 0}, {});
    }

    // 通知停止并等待线程退出，之后再清理两个版本持有的引用。
    void shutdown()
    {
      std::unique_lock l(agent_mutex);
      // 在等待谓词使用的锁内置位，唤醒正在等待新版本的线程。
      stop_agent_thread = true;
      agent_cond.notify_all();
      // 退出循环前工作线程还要重新获取代理锁，不能持锁等待它。
      l.unlock();

      // 仅在已启动时等待线程结束，避免再次等待已回收的线程。
      if (agent_thread.is_started()) {
        agent_thread.join();
      }

      // 线程不再遍历后，两张表都可以放弃对根的持有。
      current.clear();
      pending.clear();
    }

    // 接收完整根视图并就地筛出差异，返回假表示由代理线程另发确认。
    bool db_update(QuiesceMap& map);

    // 同一路径跨版本复用请求及结果，直到最后一个持有者放弃该根。
    struct TrackedRoot {
        // 有值表示提交取得了可用于取消的请求号。
        std::optional<QuiesceInterface::RequestHandle> quiesce_request;
        // we could have hidden the request handle
        // inside the cancel functor, but then we'd lose
        // the ability to identify individual requests
        // when looking at the tracked root.
        // 保存与句柄配套的取消入口，供根从新视图消失时使用。
        QuiesceInterface::RequestCancel cancel; 
        // 空值表示尚未收到静默结果，零才表示本地已静默。
        std::optional<int> quiesce_result;
        // 即使取消失败也保留结果，防止后续轮次反复取消。
        std::optional<int> cancel_result;

        // 管理器最近要求的状态，与本地回调推导出的状态分开存放。
        QuiesceState committed_state;
        // 将剩余时长换成本机截止时刻，便于回报时扣除经过的时间。
        QuiesceTimePoint expires_at;

        // 新根按收到通知时的本机时间起算，极长时限按最大值饱和。
        TrackedRoot(QuiesceState state, QuiesceTimeInterval ttl)
            : committed_state(state)
            , expires_at(interval_saturate_add_now(ttl))
            , busy_lock(false)
        {
        }

        // 默认根没有有效指令，也没有剩余时间。
        TrackedRoot() : TrackedRoot(QS__INVALID, QuiesceTimeInterval::zero()) {}

        // 请求建立和已达成静默都需要继续持有底层请求。
        bool should_quiesce() const
        {
          return committed_state == QS_QUIESCING || committed_state == QS_QUIESCED;
        }

        // 进入释放流程或已经释放都无需继续维持静默。
        bool should_release() const {
          return committed_state == QS_RELEASING || committed_state == QS_RELEASED;
        }

        // 最后一个引用消失时尝试取消尚未处理的请求。
        ~TrackedRoot();

        // 在根锁内刷新目标与到期时间，保留先前提交的句柄和结果。
        void update_committed(QuiesceMap::RootInfo const & info) {
          committed_state = info.state;
          // 每次更新以新收到的剩余时间重新计算截止点。
          expires_at = interval_saturate_add_now(info.ttl);
        }

        // 计算本轮上报的剩余纳秒数，时间耗尽后保持零。
        QuiesceTimeInterval get_ttl() const
        {
          auto now = QuiesceClock::now();
          // 饱和截止点表示无限期，不能因减去当前时间而缩短。
          if (expires_at.time_since_epoch() == QuiesceTimeInterval::max()) {
            return QuiesceTimeInterval::max();
          }
          // 仅在截止点尚未来临时相减，避免无符号时长回绕。
          if (expires_at > now) {
            return expires_at - now;
          } else {
            return QuiesceTimeInterval::zero();
          }
        }

        // 根据两次操作的实际结果推导本地状态，供与数据库指令比较。
        QuiesceState get_actual_state() const {
          // 尚未收到结果且仍要求静默时保留进行中状态。
          QuiesceState result = QS_QUIESCING;
          // 空的可选值与零不相等，提交成功取得句柄也不能代替回调。
          bool did_quiesce = quiesce_result == 0;
          bool did_cancel = cancel_result == 0;
          if (did_quiesce) {
            // 先前已静默时，只有确实执行过取消才能判定释放结果。
            if (cancel_result.has_value()) {
              // 取消失败意味着无法确认静默一直维持到释放，按过期报告。
              result = did_cancel ? QS_RELEASED : QS_EXPIRED;
            } else {
              // 静默成功且尚无取消结果时仍按已静默报告。
              result = QS_QUIESCED;
            }
          } else {
            // 已收到的非零静默结果优先判为失败。
            if (quiesce_result.has_value()) {
              result = QS_FAILED;
            // 要求释放却没有静默结果时，保守地把根视为已过期。
            } else if (should_release()) {
              // we must have lost track of this root,
              // probably, due to expiration. But even if due to an error,
              // this is our best guess for the situation
              result = QS_EXPIRED;
            }
          }
          return result;
        }

        // 获取单根自旋锁，与数据库更新和请求完成回调同步。
        void lock() const {
          while (busy_lock.test_and_set(std::memory_order_acquire))
            ; // spin
        }

        // 发布刚写入的目标或结果，使下一位持锁者可见。
        void unlock() const {
          busy_lock.clear(std::memory_order_release);
        }
      private:
        // 只保护本根短暂的字段读写，调用缓存前必须释放。
        mutable std::atomic_flag busy_lock;
    };

    // 多个版本可指向同一根，旧表释放时仍在使用的请求得以保留。
    using TrackedRootRef = std::shared_ptr<TrackedRoot>;

    // 以根字符串为键合并多个集合对同一路径的需求。
    using TrackedRoots = std::unordered_map<QuiesceRoot, TrackedRootRef>;

    // 在代理锁内复制当前索引，根对象仍由原表和副本共享。
    TrackedRoots tracked_roots() {
      std::lock_guard l(agent_mutex);
      return current.roots;
    }

    // 只查询已经切换到的版本，待处理表中的新根暂不可见。
    TrackedRootRef get_tracked_root(QuiesceRoot root) {
      std::lock_guard l(agent_mutex);
      // 持锁查找并复制引用，换表后调用方仍可访问该根。
      if (auto it = current.roots.find(root); it != current.roots.end()) {
        return it->second;
      } else {
        // 当前版本没有该根时返回空引用。
        return nullptr;
      }
    }

    // 获取当前表对应的版本，尚未切换的通知不计入。
    QuiesceDbVersion get_current_version() {
      std::lock_guard l(agent_mutex);
      return current.db_version;
    }

  protected:
    // 工作线程通过这份接口副本访问 MDS 和管理器。
    ControlInterface quiesce_control;

    // 把根表、数据库版本和处理阶段一起交给工作线程。
    struct TrackedRootsVersion {
      // 表项共享根对象，版本切换只需要交换索引。
      TrackedRoots roots;
      // 零版本表示还没有关联数据库更新。
      QuiesceDbVersion db_version = {0, 0};
      // 在待处理表中表示已有更新，在当前表中表示正在执行一轮。
      bool armed = false;
      // 重置阶段和版本并移交旧引用，让调用者选择何时触发析构。
      TrackedRoots clear() {
        armed = false;
        db_version = {0, 0};
        // 先移出整表，清空后的对象可立即接收另一版根。
        TrackedRoots old = std::move(roots);
        roots.clear();
        return old;
      }
    };

    template <class CharT, class Traits>
    friend std::basic_ostream<CharT, Traits>&
    operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceAgent::TrackedRootsVersion& tr);

    // 由工作线程切换并在代理锁外遍历的版本。
    TrackedRootsVersion current;
    // 只保留最新一次尚未接走的通知。
    TrackedRootsVersion pending;

    // 保护表的切换及线程等待条件，单根结果另由根锁保护。
    std::mutex agent_mutex;
    // 同时通知工作线程有新任务和重置方阶段已改变。
    std::condition_variable agent_cond;
    // 关闭方置位后工作线程在循环边界退出。
    bool stop_agent_thread;
    // 异步结果要求重查当前根，即使数据库版本没有变化。
    bool upkeep_needed;
  
    // 两个阶段均未激活且没有待复查结果时才算空闲。
    template<class L>
    QuiesceDbVersion await_idle_locked(L &lock) {
      return await_phase_locked(lock, false, false);
    }

    // 用调用方持有的代理锁等待指定的两个阶段同时成立。
    template <class L>
    QuiesceDbVersion await_phase_locked(L& lock, bool pending_armed, bool current_armed)
    {
      // 每次唤醒后重新检查，不能越过回调刚提出的复查请求。
      agent_cond.wait(lock, [=, this] {
        return ( !upkeep_needed
          && current.armed == current_armed 
          && pending.armed == pending_armed);
      });

      // 返回两份视图中较大的版本，回退期间可能仍是旧的当前版本。
      return std::max(current.db_version, pending.db_version);
    }

    // 发布完整的待处理表并唤醒代理线程。
    virtual void set_pending_roots(QuiesceDbVersion db_version, TrackedRoots&& new_roots);

    // 回调写完根结果后请求下一轮汇总。
    void set_upkeep_needed();

    // 将 Ceph 线程入口连接到所属代理的工作循环。
    class AgentThread : public Thread {
      public:
          // 线程只借用代理，关闭时由代理负责等待线程退出。
          explicit AgentThread(QuiesceAgent* qa)
              : qa(qa)
          {
          }
          // 进入代理循环后直到停止标志生效才返回。
          void* entry() override
          {
            return qa->agent_thread_main();
          }

      private:
          // 所属代理必须存活到线程退出。
          QuiesceAgent* qa;
    } agent_thread;

    // 逐轮切换视图、维护本地请求并回报差异。
    void* agent_thread_main();

    virtual void _agent_thread_will_work() { }
    virtual void _agent_thread_did_work() { }

};
