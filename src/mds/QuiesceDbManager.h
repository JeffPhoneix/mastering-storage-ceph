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
#pragma once
#include "mds/QuiesceDb.h"
#include "include/Context.h"
#include <memory>
#include <functional>
#include <mutex>
#include <condition_variable>
#include <deque>
#include <set>
#include <optional>
#include <queue>
#include <unordered_map>
#include <unordered_set>

#include "include/cephfs/types.h" // for fs_cluster_id_t
#include "include/types.h" // for epoch_t

// MDSRank 按一次 MDSMap 更新打包成员身份和对应的消息发送入口。
struct QuiesceClusterMembership {
  // 用无效全局编号表示尚未确定的实例。
  static const QuiesceInterface::PeerId INVALID_MEMBER;

  // 成员配置沿用 MDSMap 的纪元，零表示初始视图。
  epoch_t epoch = 0;
  // 根地址中的数字标识与此值比较，默认尚未指定文件系统。
  fs_cluster_id_t fs_id = FS_CLUSTER_ID_NONE;
  // 根地址也可用当前文件系统名限定作用域。
  std::string fs_name;

  // 本进程的全局实例编号用于识别回环消息。
  QuiesceInterface::PeerId me = INVALID_MEMBER;
  // 只有指定的领导实例接收客户端请求并汇总确认。
  QuiesceInterface::PeerId leader = INVALID_MEMBER;
  // 以实例编号判定本机是否参与以及哪些发送方有资格提交确认。
  std::unordered_set<QuiesceInterface::PeerId> members;

  // A courier interface to decouple from the messaging layer
  // Failures can be ignored, manager will call this repeatedly if needed
  // 按目标实例传递探测请求、全库答复或增量清单。
  QuiesceInterface::DbPeerUpdate send_listing_to;
  // 将代理报告送往这份配置指定的领导实例。
  QuiesceInterface::AgentAck send_ack;

  // 初始时两个编号都无效，相等也不能受理请求。
  bool is_leader() const { return leader == me && me != INVALID_MEMBER; }
};

// 用一个工作线程串行维护静默集合，外部线程只提交配置、请求和报告。
class QuiesceDbManager {
  public:

    // 请求入队后由管理器安排完成，调用者在完成回调中读取响应。
    struct RequestContext : public Context {
      // 处理时会规范化根地址并回填自动分配的集合名。
      QuiesceDbRequest request;
      // 完成前按当时的数据库视图复制请求涉及的集合。
      QuiesceDbListing response;
    };

    // 构造时只绑定线程入口，首次加入静默集群才启动线程。
    QuiesceDbManager() : quiesce_db_thread(this) {};
    // 销毁队列和数据库之前先等工作线程结束。
    virtual ~QuiesceDbManager()
    {
      // 复用显式关闭流程，未启动时无需等待。
      shutdown();
    }

    // 先撤销成员身份，再通知已启动的线程收尾。
    void shutdown() {
      // 空配置使后续提交无法继续使用旧的领导身份。
      update_membership({});

      // 从未参与或已经回收的线程无需再次等待。
      if (quiesce_db_thread.is_started()) {
        // 与工作线程检查退出条件使用同一把锁，避免检查后错过唤醒。
        submit_mutex.lock();
        db_thread_should_exit = true;
        // 唤醒可能正在等待到期事件或副本答复的线程。
        submit_condition.notify_all();
        // 先放开提交锁，工作线程才能从条件等待中返回并退出。
        submit_mutex.unlock();
        // 等到线程停止使用管理器的成员。
        quiesce_db_thread.join();
      }
    }

    // This will reset the manager state
    // according to the new cluster config
    // 普通配置更新不附带需要优先执行的请求。
    void update_membership(const QuiesceClusterMembership& new_membership) {
      update_membership(new_membership, nullptr);
    }
    // 允许 MDSRank 在降级时随配置一起提交取消全部集合的请求。
    void update_membership(const QuiesceClusterMembership& new_membership, RequestContext* inject_request);

    // ============================
    // quiesce db leader interface: 
    //    -> ENOTTY unless this is the leader
    
    // client interface to the DB
    // 返回零仅表示管理器接管了上下文，立即拒绝时仍由调用方收尾。
    int submit_request(RequestContext* ctx) {
      // 在同一配置下检查领导身份并入队，防止换届插在两步之间。
      std::lock_guard l(submit_mutex);

      // 未参与或已失去领导权时由命令入口向调用者提示领导位置。
      if (!cluster_membership || !cluster_membership->is_leader()) {
        return -ENOTTY;
      }

      // 保留请求顺序，唤醒工作线程异步生成响应。
      pending_requests.push_back(ctx);
      submit_condition.notify_all();
      return 0;
    }
  
    // acks the messaging system
    // 接收对端代理的差异报告，版本关系留给工作线程判断。
    int submit_peer_ack(QuiesceDbPeerAck&& ack) {
      // 把发送方资格检查和移交报告放在同一轮配置内。
      std::lock_guard l(submit_mutex);

      // 只有领导实例维护各成员的确认进度。
      if (!cluster_membership || !cluster_membership->is_leader()) {
        return -EPERM;
      }

      // 已离开当前成员表的实例不能继续贡献确认。
      if (!cluster_membership->members.contains(ack.origin)) {
        return -ESTALE;
      }

      // 转移报告内容后通知工作线程重新评估集合。
      pending_acks.emplace_back(std::move(ack));
      submit_condition.notify_all();
      return 0;
    }
    
    // =============================
    // quiesce db replica interface:
    //    -> EPERM if this is the leader

    // process an incoming listing from a leader
    // 副本接收更新，领导实例也通过此入口接收探测答复。
    int submit_peer_listing(QuiesceDbPeerListing&& listing) {
      // 在提交锁内以最新公布的配置筛选清单。
      std::lock_guard l(submit_mutex);

      // 本机退出后不再接收数据库清单。
      if (!cluster_membership) {
        return -EPERM;
      }

      // 跨纪元的清单不能用于当前配置的同步。
      if (cluster_membership->epoch != listing.db.db_version.epoch) {
        return -ESTALE;
      }

      // 按到达顺序排队，由工作线程按本轮角色消费。
      pending_db_updates.push(std::move(listing));
      submit_condition.notify_all();
      return 0;
    }

    // =============================
    // Quiesce Agent interface:

    // 本地代理异步回报时按最新成员配置选择投递路径。
    int submit_agent_ack(QuiesceMap&& diff_map)
    {
      // 锁住配置直到确定本地入队或取得远程发送函数的副本。
      std::unique_lock l(submit_mutex);
      // 退出集群后无法为报告选择有效接收方。
      if (!cluster_membership) {
        return -EPERM;
      }

      // 本机是领导时直接排队，也要等工作线程统一处理。
      if (cluster_membership->leader == cluster_membership->me) {
        // local delivery
        pending_acks.emplace_back(cluster_membership->me, std::move(diff_map));
        submit_condition.notify_all();
      } else {
        // send to the leader outside of the lock
        // 复制发送入口后释放提交锁，避免持锁进入需要 MDS 锁的消息路径。
        auto send_ack = cluster_membership->send_ack;
        l.unlock();
        // 此处不向代理传回远端发送函数的返回码。
        send_ack(std::move(diff_map));
      }
      return 0;
    }

    // 记录代理接收数据库视图的方式和已通知的版本。
    struct AgentCallback {
      // 回调可把目标表改成差异表，返回真表示由管理器立即回报。
      using Notify = std::function<bool(QuiesceMap&)>;
      // 在代理锁内调用，替换回调要等本次通知结束。
      Notify notify;
      // 仅推送严格更新的版本，零值允许从首个非零版本开始。
      QuiesceDbVersion if_newer = {0, 0};

      // 用调用方提供的进度初始化通知门槛。
      AgentCallback(const Notify &notify, QuiesceDbVersion if_newer = {0, 0})
          : notify(notify)
          , if_newer(if_newer)
      {
      }
    };

    // 用通知函数和起始版本注册代理，并返回被替换的绑定。
    std::optional<AgentCallback> reset_agent_callback(AgentCallback::Notify notify, QuiesceDbVersion if_newer = {0, 0}) {
      return reset_agent_callback(AgentCallback(notify, if_newer));
    }

    // 传空值解除绑定，交换后旧绑定交还给调用方。
    std::optional<AgentCallback> reset_agent_callback(std::optional<AgentCallback> callback_if_newer = std::nullopt)
    {
      // 先锁提交状态再锁代理，与成员更新采用相同顺序。
      std::lock_guard ls(submit_mutex);
      std::lock_guard lc(agent_mutex);
      // 在通知调用结束后交换整个绑定，避免新函数继承旧进度。
      agent_callback.swap(callback_if_newer);
      // 有新绑定时唤醒线程检查当前版本是否已满足推送条件。
      if (agent_callback) {
        submit_condition.notify_all();
      }
      return callback_if_newer;
    }

    // 只调整现有代理的版本门槛，返回调整后的绑定副本。
    std::optional<AgentCallback> reset_agent_callback(QuiesceDbVersion if_newer)
    {
      // 同时排除工作检查和代理通知对门槛的访问。
      std::lock_guard ls(submit_mutex);
      std::lock_guard lc(agent_mutex);
      // 尚无代理时不创建空的通知函数。
      if (agent_callback) {
        agent_callback->if_newer = if_newer;
        // 降低门槛后即使没有新请求也可能需要重发。
        submit_condition.notify_all();
      }
      return agent_callback;
    }

    // 返回受锁保护的绑定快照，调用者不持有内部引用。
    std::optional<AgentCallback> get_agent_callback() const
    {
      // 等正在执行的通知写回版本后再复制。
      std::lock_guard lc(agent_mutex);
      return agent_callback;
    }

  protected:
    // 保护提交侧配置、三条输入队列、线程控制标志和等待条件。
    mutable std::mutex submit_mutex;
    // 串行化代理回调的执行、版本写回及绑定替换。
    mutable std::mutex agent_mutex;
    // 配置或队列变化可提前结束等待，定时事件仍需按库龄复查。
    std::condition_variable submit_condition;

    // 未注册代理时由管理器按版本变化决定是否发送空差异。
    std::optional<AgentCallback> agent_callback;
    // 提交入口立即使用的新配置，工作线程在轮次边界接收它。
    std::optional<QuiesceClusterMembership> cluster_membership;
    // 同一队列承载领导探测答复和发给副本的清单。
    std::queue<QuiesceDbPeerListing> pending_db_updates;
    // 本地回环和远端报告在这里汇合。
    std::deque<QuiesceDbPeerAck> pending_acks;
    // 普通命令从尾部加入，随配置注入的请求从头部加入。
    std::deque<RequestContext*> pending_requests;
    // 关闭时置位，工作线程在成员维护后决定是否再循环。
    bool db_thread_should_exit = false;
    // 初次启动或退群后要求工作线程丢弃旧库。
    bool db_thread_should_clear_db = true;

    // 将线程框架的入口转发给所属管理器。
    class QuiesceDbThread : public Thread {
      public:
        // 线程随管理器存在，不单独持有其所有权。
        explicit QuiesceDbThread(QuiesceDbManager* qm)
            : qm(qm)
        {
        }
        // 线程启动后运行数据库事件循环。
        void* entry() override
        {
          return qm->quiesce_db_thread_main();
        }

      private:
        // 管理器在析构时等待线程退出，保证此指针的使用期。
        QuiesceDbManager* qm;
    // 线程对象随管理器构造，退出集群本身不要求销毁线程。
    } quiesce_db_thread;

    // =============================================
    // The below is managed by the quiesce db thread

    // the database.
    // 工作线程独占的内存数据库，以相对库龄记录状态变化时间。
    struct Db {
      // 由当前时钟减去收到的库龄可在本机还原计时起点。
      QuiesceTimePoint time_zero;
      // 领导采用成员纪元，副本从清单取得数据库纪元。
      epoch_t epoch = 0;
      // 汇总本批集合变更的版本，零还用于清单探测。
      QuiesceSetVersion set_version = 0;
      // 按集合标识查找状态及根成员记录。
      using Sets = std::unordered_map<QuiesceSetId, QuiesceSet>;
      // 终态集合仍可供查询或重置。
      Sets sets;

      // 返回从计时起点到现在的时长，供各类截止时间比较。
      QuiesceTimeInterval get_age() const {
        return QuiesceClock::now() - time_zero;
      }
      // 清库同时重置版本和时间基准，旧集合的计时不再适用。
      void clear() { 
        set_version = 0;
        epoch = 0;
        sets.clear();
        time_zero = QuiesceClock::now();
      }

      // 先比较纪元再比较集合版本，供通知和确认判定使用。
      QuiesceDbVersion version() const { return {epoch, set_version}; }
    } db;

    // 工作线程本轮使用的配置副本，释放提交锁后仍可用它发送消息。
    QuiesceClusterMembership membership;

    // 领导实例分别跟踪每个参与者的确认和发送进度。
    struct PeerInfo {
        // 最近采纳的报告同时携带确认版本及各根与目标的差异。
        QuiesceMap diff_map;
        // 探测、成功发送或采纳确认时记录的本地时间，用于限制重复发送。
        QuiesceTimePoint last_activity;
        // 记录上次成功交给发送接口的版本，不能据此认定对端已确认。
        QuiesceDbVersion last_sent_version;
        // 收到探测答复时可用当前纪元和零集合版本登记对端。
        PeerInfo(QuiesceMap&& diff_map, QuiesceTimePoint last_activity)
            : diff_map(diff_map)
            , last_activity(last_activity)
        {
        }
        // 新成员从最早时间点起算，首次探测无需等满一秒。
        PeerInfo() {
          last_activity = QuiesceTimePoint::min();
        }
        // 发现异常超前的版本时清除该成员的报告和发送历史。
        void clear() {
          diff_map.clear();
          last_activity = QuiesceTimePoint::min();
          last_sent_version = {};
        }
    };
    // 以实例编号索引，包含领导自己，计算全员确认时也要计入本机。
    std::unordered_map<QuiesceInterface::PeerId, PeerInfo> peers;

    // 把一次等待请求保留到状态满足、被中断或等待期限届满。
    struct AwaitContext {
      // 截止值是相对数据库起点的时长，区别于集合本身的超时。
      QuiesceTimeInterval expire_at_age = QuiesceTimeInterval::zero();
      // 尚待完成的请求，移入完成表后由统一回调路径接管。
      RequestContext* req_ctx = nullptr;
      // 登记时固定本次等待的截止库龄。
      AwaitContext(QuiesceTimeInterval exp, RequestContext* r)
          : expire_at_age(exp)
          , req_ctx(r)
      {
      }
    };
    // multiple awaits may be active per set
    // 同一集合可有多个等待者，各自保留独立期限。
    std::unordered_multimap<QuiesceSetId, AwaitContext> awaits;
    // 以请求指针归集本轮结果，通常存正错误码，回调前统一取负。
    std::unordered_map<RequestContext*, int> done_requests;

    // 线程入口负责取走一批输入、推进状态并交付结果。
    void* quiesce_db_thread_main();
    // 持提交锁检查即时工作，定时到期由外层等待循环判断。
    virtual bool db_thread_has_work() const;

    // 第一项决定本轮能否按成员角色工作。
    using IsMemberBool = bool;
    // 第二项决定本轮收尾后是否结束线程。
    using ShouldExitBool = bool;
    // 在提交锁内切换角色并安置失去领导权时遗留的请求。
    std::pair<IsMemberBool, ShouldExitBool> membership_upkeep();

    // 副本消费末条清单，不自行安排集合超时。
    QuiesceTimeInterval replica_upkeep(decltype(pending_db_updates)&& db_updates);
    // returns zero interval if bootstrapped, otherwise the time to sleep while we wait for peer responses
    // 返回零表示可处理请求，正时长表示下一次探测前的等待。
    QuiesceTimeInterval leader_bootstrap(decltype(pending_db_updates)&& db_updates);
    // 先采纳确认再处理命令，返回下次应检查的库龄。
    QuiesceTimeInterval leader_upkeep(decltype(pending_acks)&& acks, decltype(pending_requests)&& requests);
    

    // 把发送方的版本和根差异登记到对应成员记录。
    void leader_record_ack(QuiesceInterface::PeerId from, QuiesceMap&& diff_map);
    // 校验并执行单个命令，忙状态表示上下文已转入等待表。
    int leader_process_request(RequestContext* req_ctx);
    // 所有根都合法才整体替换成规范化后的地址集合。
    bool sanitize_roots(QuiesceDbRequest::Roots &roots);
    // 按条件版本修改集合，成员变化时中断原有等待。
    int leader_update_set(Db::Sets::value_type& set_it, const QuiesceDbRequest& req);
    // 汇总各根报告并返回此集合下一次需要检查的库龄。
    QuiesceTimeInterval leader_upkeep_set(Db::Sets::value_type& set_it);
    // 推进各集合并按每个副本已确认的进度发送清单。
    QuiesceTimeInterval leader_upkeep_db();
    // 收尾仍在等待表中的请求并给出最近等待期限。
    QuiesceTimeInterval leader_upkeep_awaits();

    // 返回版本达标的成员数，另以输出参数给出有效报告的状态范围。
    size_t check_peer_reports(const QuiesceSetId& set_id, const QuiesceSet& set, const QuiesceRoot& root, const QuiesceSet::MemberInfo& member, QuiesceState& min_reported_state, QuiesceState& max_reported_state);

    // 把多个活跃集合对同一根的要求合并为一条代理指令。
    void calculate_quiesce_map(QuiesceMap &map);

    // 在提交锁外填充响应并调用每个已决请求的完成回调。
    void complete_requests();
};
