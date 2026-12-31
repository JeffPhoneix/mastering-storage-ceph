// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_INSTANCES_H
#define CEPH_RBD_MIRROR_INSTANCES_H

#include <map>
#include <vector>

#include "include/buffer_fwd.h"
#include "include/rados/librados_fwd.hpp"
#include "common/AsyncOpTracker.h"
#include "common/ceph_mutex.h"
#include "librbd/Watcher.h"
#include "tools/rbd_mirror/instances/Types.h"

namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> struct Threads;

// 领导实例根据注册表和心跳应答维护成员，超时后发起清退。
template <typename ImageCtxT = librbd::ImageCtx>
class Instances {
public:
  // 一批实例标识可来自注册表、心跳或待通知名单。
  typedef std::vector<std::string> InstanceIds;

  // 绑定领导实例自身的标识和接收成员变更的监听器。
  static Instances *create(Threads<ImageCtxT> *threads,
                           librados::IoCtx &ioctx,
                           const std::string& instance_id,
                           instances::Listener& listener) {
    return new Instances(threads, ioctx, instance_id, listener);
  }
  // 关闭排空异步工作后才允许删除成员管理器。
  void destroy() {
    delete this;
  }

  // 借用池上下文与监听器，成员初始通知默认受阻。
  Instances(Threads<ImageCtxT> *threads, librados::IoCtx &ioctx,
            const std::string& instance_id, instances::Listener& listener);
  // 析构本身不负责撤销定时任务。
  virtual ~Instances();

  // 读取现有注册名单，为成员建立初始应答时间。
  void init(Context *on_finish);
  // 停止安排超时清退，等待已排队的处理和通知。
  void shut_down(Context *on_finish);

  // 领导初始化完成后放行积压的新增通知。
  void unblock_listener();

  // 异步接收本轮实际应答的实例标识。
  void acked(const InstanceIds& instance_ids);

  // 向调用者的列表追加表内所有标识，包括状态转换中的成员。
  void list(std::vector<std::string> *instance_ids);

private:
  /**
   * @verbatim
   *
   * <uninitialized> <---------------------\
   *    | (init)           ^               |
   *    v          (error) *               |
   * GET_INSTANCES * * * * *            WAIT_FOR_OPS
   *    |                                  ^
   *    v          (shut_down)             |
   * <initialized> ------------------------/
   *      .
   *      . (remove_instance)
   *      v
   *   REMOVE_INSTANCE
   *
   * @endverbatim
   */

  // 成员状态决定能否发送新增通知和再次发起清退。
  enum InstanceState {
    // 初次发现后等待监听器接收新增事件。
    INSTANCE_STATE_ADDING,
    // 已向监听器报告新增，继续等待心跳。
    INSTANCE_STATE_IDLE,
    // 清退已经发出，后续应答不会把状态改回空闲。
    INSTANCE_STATE_REMOVING
  };

  // 用实时时钟记录应答并计算定时器的绝对触发时刻。
  using clock_t = ceph::real_clock;
  // 每个实例独立保存最后应答时刻和通知状态。
  struct Instance {
    // 初始名单按读取后的处理时刻计时，后续由应答刷新。
    clock_t::time_point acked_time{};
    // 新条目先进入待通知状态，监听器返回后才可能转为空闲。
    InstanceState state = INSTANCE_STATE_ADDING;
  };

  // 将排队等待和执行监听器的时间都计入关闭等待范围。
  struct C_NotifyBase : public Context {
    // 借用成员管理器，操作计数使关闭等待本回调。
    Instances *instances;
    // 按值保存本批名单，避免异步执行时引用调用方的局部容器。
    InstanceIds instance_ids;

    // 回调构造即登记，覆盖尚未被工作线程取出的时间。
    C_NotifyBase(Instances *instances, const InstanceIds& instance_ids)
      : instances(instances), instance_ids(instance_ids) {
      instances->m_async_op_tracker.start_op();
    }

    // 先执行派生动作，再交还计数，动作中可以派生新通知。
    void finish(int r) override {
      execute();
      instances->m_async_op_tracker.finish_op();
    }

    // 子类决定本批标识用于更新时间还是通知成员变更。
    virtual void execute() = 0;
  };

  // 将领导心跳的应答处理移出原调用栈。
  struct C_HandleAcked : public C_NotifyBase {
    // 复制这次收到的应答名单并开始跟踪。
    C_HandleAcked(Instances *instances, const InstanceIds& instance_ids)
      : C_NotifyBase(instances, instance_ids) {
    }

    // 在工作线程复查关闭状态并重算超时。
    void execute() override {
      this->instances->handle_acked(this->instance_ids);
    }
  };

  // 保存可能仍需报告新增的候选实例。
  struct C_NotifyInstancesAdded : public C_NotifyBase {
    // 将候选名单独立保留到监听器可以接收时。
    C_NotifyInstancesAdded(Instances *instances,
                           const InstanceIds& instance_ids)
      : C_NotifyBase(instances, instance_ids) {
    }

    // 执行时按当前成员状态过滤过期候选。
    void execute() override {
      this->instances->notify_instances_added(this->instance_ids);
    }
  };

  // 在整批清退回调返回后异步通知移除。
  struct C_NotifyInstancesRemoved : public C_NotifyBase {
    // 保存待从成员表删除的实例标识。
    C_NotifyInstancesRemoved(Instances *instances,
                            const InstanceIds& instance_ids)
      : C_NotifyBase(instances, instance_ids) {
    }

    // 由通知路径在监听器返回后擦除条目。
    void execute() override {
      this->instances->notify_instances_removed(this->instance_ids);
    }
  };

  // 工作队列运行通知，定时器触发超时清退。
  Threads<ImageCtxT> *m_threads;
  // 注册表读取和清退均在该池上下文执行。
  librados::IoCtx &m_ioctx;
  // 当前领导实例的标识，用来排除自身。
  std::string m_instance_id;
  // 借用上层成员事件接收器，调用期间不持有成员锁。
  instances::Listener& m_listener;
  // 从池上下文取得心跳配置和汇合回调所需环境。
  CephContext *m_cct;

  // 保护成员状态、监听器开关以及初始化和关闭回调。
  ceph::mutex m_lock;
  // 初始化异步读取注册表的输出缓冲。
  InstanceIds m_instance_ids;
  // 以实例标识索引成员，移除通知结束后才删表。
  std::map<std::string, Instance> m_instances;
  // 初始化与关闭共用的单个回调槽，非空时拒收应答。
  Context *m_on_finish = nullptr;
  // 同时跟踪应答处理、监听器通知和批量清退。
  AsyncOpTracker m_async_op_tracker;

  // 在定时器锁和成员锁下维护的唯一超时任务。
  Context *m_timer_task = nullptr;

  // 放行前只积累待新增成员，不排入新增通知。
  bool m_listener_blocked = true;

  // 按同一时刻刷新本批成员并重新预约最早超时。
  void handle_acked(const InstanceIds& instance_ids);
  // 通知前后分别复查成员仍处于待新增状态。
  void notify_instances_added(const InstanceIds& instance_ids);
  // 先交付移除事件，再从内存表删除。
  void notify_instances_removed(const InstanceIds& instance_ids);

  // 经实例观察者读取领导对象上的名单。
  void get_instances();
  // 读成功时将初始名单当成一批应答。
  void handle_get_instances(int r);

  // 等待派生任务和在途清退都结束。
  void wait_for_ops();
  // 在锁外交付关闭回调。
  void handle_wait_for_ops(int r);

  // 选取最后应答不晚于给定时刻的其他实例。
  void remove_instances(const clock_t::time_point& time);
  // 清退汇合后排入移除通知并重排计时。
  void handle_remove_instances(int r, const InstanceIds& instance_ids);

  // 在两把锁下撤销未触发的清退事件。
  void cancel_remove_task();
  // 从最早应答时刻加上容忍窗口得到绝对期限。
  void schedule_remove_task(const clock_t::time_point& time);
};

} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_INSTANCES_H
