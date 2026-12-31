// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef LIBRBD_TASK_FINISHER_H
#define LIBRBD_TASK_FINISHER_H

#include "include/common_fwd.h"
#include "include/Context.h"
#include "common/ceph_context.h"
#include "common/Finisher.h"
#include "common/ceph_mutex.h"
#include "common/Timer.h"
#include <map>
#include <utility>


namespace librbd {

// 同一集群上下文内的任务表共用定时器和完成线程。
struct TaskFinisherSingleton {
  // 同时保护定时事件操作与各实例的按键任务表。
  ceph::mutex m_lock = ceph::make_mutex("librbd::TaskFinisher::m_lock");
  // 负责到期触发，生命周期由单例管理。
  SafeTimer *m_safe_timer;
  // 接收无需延迟的任务并在后台调用完成函数。
  Finisher *m_finisher;

  // 以固定名字按集群上下文查找，首次使用才创建资源。
  static TaskFinisherSingleton& get_singleton(CephContext* cct) {
    return cct->lookup_or_create_singleton_object<
      TaskFinisherSingleton>("librbd::TaskFinisherSingleton", false, cct);
  }

  // 创建两种调度设施，允许到期回调自行取得任务锁。
  explicit TaskFinisherSingleton(CephContext *cct) {
    // 关闭持锁回调模式，避免到期后查表重复取锁。
    m_safe_timer = new SafeTimer(cct, m_lock, false);
    // 启动计时线程以接收延迟事件。
    m_safe_timer->init();
    // 为立即任务建立独立的完成队列。
    m_finisher = new Finisher(cct, "librbd::TaskFinisher::m_finisher", "taskfin_librbd");
    // 启动消费者以执行随后投递的上下文。
    m_finisher->start();
  }
  // 先停定时器，再等完成队列消费完已有任务。
  virtual ~TaskFinisherSingleton() {
    {
      // 按定时器约定持锁关闭，互斥新增和撤销事件。
      std::lock_guard l{m_lock};
      m_safe_timer->shutdown();
      delete m_safe_timer;
    }
    // 在锁外等待，允许已排队的任务取锁查表。
    m_finisher->wait_for_empty();
    // 排空后停止并释放完成线程。
    m_finisher->stop();
    delete m_finisher;
  }

  // 直接移交上下文和结果码，不参与按键去重。
  void queue(Context* ctx, int r) {
    m_finisher->queue(ctx, r);
  }
};


// 用任务键合并镜像通知等工作，定时与立即执行共用同一张表。
template <typename Task>
class TaskFinisher {
public:
  // 借用单例资源，各实例仅维护自己的任务记录。
  TaskFinisher(CephContext &cct) : m_cct(cct) {
    auto& singleton = TaskFinisherSingleton::get_singleton(&cct);
    // 查表和定时器操作必须使用同一把锁。
    m_lock = &singleton.m_lock;
    m_safe_timer = singleton.m_safe_timer;
    m_finisher = singleton.m_finisher;
  }

  // 撤销表中尚未被取走的任务，返回是否找到记录。
  bool cancel(const Task& task) {
    // 与到期取走回调互斥，取消通知本身也在锁内运行。
    std::lock_guard l{*m_lock};
    typename TaskContexts::iterator it = m_task_contexts.find(task);
    // 找不到时可能已开始执行业务回调，无法再撤回。
    if (it == m_task_contexts.end()) {
      return false;
    }
    // 先通知原任务取消，回调不能同步重入这把锁。
    it->second.first->complete(-ECANCELED);
    // 尝试撤销定时包装，立即队列中的包装仍可能执行。
    m_safe_timer->cancel_event(it->second.second);
    // 删除后到达的包装只会按键重新查表。
    m_task_contexts.erase(it);
    return true;
  }

  // 取消本实例登记的全部任务，不影响无键投递。
  void cancel_all() {
    // 持锁遍历，阻止定时和队列线程同时取走业务上下文。
    std::lock_guard l{*m_lock};
    // 每个键先交付取消结果，再尝试移除定时事件。
    for (auto &[task, pair] : m_task_contexts) {
      pair.first->complete(-ECANCELED);
      m_safe_timer->cancel_event(pair.second);
    }
    // 整批清空后，未被重新登记的键将查找失败。
    m_task_contexts.clear();
  }

  // 按相对秒数安排延迟执行，重复键保留原任务。
  bool add_event_after(const Task& task, double seconds, Context *ctx) {
    // 将检查、登记和启动计时放在同一临界区。
    std::lock_guard l{*m_lock};
    // 已有定时或立即任务均拒绝本次登记。
    if (m_task_contexts.count(task) != 0) {
      // task already scheduled on finisher or timer
      // 重复时直接销毁新上下文，不调用它的完成函数。
      delete ctx;
      return false;
    }
    // 定时器只持有携带任务键的包装。
    C_Task *timer_ctx = new C_Task(this, task);
    // 同时保存业务回调和供撤销使用的定时包装。
    m_task_contexts[task] = std::make_pair(ctx, timer_ctx);

    // 到期后由包装查表，再决定是否交付成功。
    m_safe_timer->add_event_after(seconds, timer_ctx);
    return true;
  }

  // 保留原业务上下文，仅重新计算延迟秒数。
  bool reschedule_event_after(const Task& task, double seconds) {
    // 锁住旧记录直至新定时包装登记完毕。
    std::lock_guard l{*m_lock};
    auto it = m_task_contexts.find(task);
    // 未登记的任务不能通过改期创建。
    if (it == m_task_contexts.end()) {
      return false;
    }
    // 只有成功撤回旧定时事件才能替换它。
    bool canceled = m_safe_timer->cancel_event(it->second.second);
    // 已被取走或没有定时包装时保持原记录。
    if (!canceled) {
      return false;
    }
    // 原包装已撤销，重新创建携带同一键的包装。
    auto timer_ctx = new C_Task(this, task);
    it->second.second = timer_ctx;
    // 从此次安排起重新计时。
    m_safe_timer->add_event_after(seconds, timer_ctx);
    return true;
  }

  // 无键任务直接转交完成线程，按键取消无法触及。
  void queue(Context *ctx, int r = 0) {
    m_finisher->queue(ctx, r);
  }

  // 立即投递可替换尚能撤销的同键延迟任务。
  bool queue(const Task& task, Context *ctx) {
    // 锁内决定保留哪一个业务回调并发布新记录。
    std::lock_guard l{*m_lock};
    typename TaskContexts::iterator it = m_task_contexts.find(task);
    // 有同键记录时先辨别是否还能从定时器撤下。
    if (it != m_task_contexts.end()) {
      // 非空包装且撤销成功才允许立即任务取代它。
      if (it->second.second != NULL &&
          m_safe_timer->cancel_event(it->second.second)) {
        // 被取代的旧回调在锁内收到取消结果。
        it->second.first->complete(-ECANCELED);
      } else {
        // task already scheduled on the finisher
        // 已有立即任务或定时器已取走包装时取消新回调。
        ctx->complete(-ECANCELED);
        return false;
      }
    }
    // 空的第二项标明本次由完成队列触发。
    m_task_contexts[task] = std::make_pair(ctx, reinterpret_cast<Context *>(0));

    // 队列只拿到键，实际执行时再领取业务回调。
    m_finisher->queue(new C_Task(this, task));
    return true;
  }

private:
  // 两种触发源共用包装，按键定位执行时仍有效的记录。
  class C_Task : public Context {
  public:
    // 复制键，使调用方的临时任务标识可以先销毁。
    C_Task(TaskFinisher *task_finisher, const Task& task)
      : m_task_finisher(task_finisher), m_task(task)
    {
    }
  protected:
    // 触发结果不直接交给业务层，是否执行由表中记录决定。
    void finish(int r) override {
      m_task_finisher->complete(m_task);
    }
  private:
    // 借用任务表所属实例，包装回调运行时它必须仍有效。
    TaskFinisher *m_task_finisher;
    // 仅保存键，不携带可区分同键不同轮次的序号。
    Task m_task;
  };

  // 保存构造时借用的集群上下文。
  CephContext &m_cct;

  // 指向单例的定时器锁，也保护本实例任务表。
  ceph::mutex *m_lock;
  // 借用共享完成线程执行立即任务。
  Finisher *m_finisher;
  // 借用共享定时器安排或撤销延迟任务。
  SafeTimer *m_safe_timer;

  // 每个键对应业务上下文和可为空的定时包装。
  typedef std::map<Task, std::pair<Context *, Context *> > TaskContexts;
  // 只跟踪本实例按键提交且尚未领取的任务。
  TaskContexts m_task_contexts;

  // 取走触发时该键对应的回调，锁外报告成功。
  void complete(const Task& task) {
    Context *ctx = NULL;
    {
      // 与取消、改期和同键替换串行查表。
      std::lock_guard l{*m_lock};
      typename TaskContexts::iterator it = m_task_contexts.find(task);
      // 键已被删除且未重用时直接忽略迟到的触发。
      if (it != m_task_contexts.end()) {
        ctx = it->second.first;
        // 先删记录，使业务回调可重新安排同键任务。
        m_task_contexts.erase(it);
      }
    }

    // 仅领取到上下文的触发者负责锁外交付零值。
    if (ctx != NULL) {
      ctx->complete(0);
    }
  }
};

} // namespace librbd

#endif // LIBRBD_TASK_FINISHER
