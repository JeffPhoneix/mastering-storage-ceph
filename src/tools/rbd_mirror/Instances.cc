// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/stringify.h"
#include "common/Timer.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "InstanceWatcher.h"
#include "Instances.h"
#include "Threads.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::Instances: " \
                           << this << " " << __func__ << ": "

namespace rbd {
namespace mirror {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 领导观察者传入自身标识，清退时据此跳过本实例。
template <typename I>
Instances<I>::Instances(Threads<I> *threads, librados::IoCtx &ioctx,
                        const std::string& instance_id,
                        instances::Listener& listener) :
  m_threads(threads), m_ioctx(ioctx), m_instance_id(instance_id),
  m_listener(listener), m_cct(reinterpret_cast<CephContext *>(ioctx.cct())),
  m_lock(ceph::make_mutex("rbd::mirror::Instances " + ioctx.get_pool_name())) {
}

// 析构没有异步清理步骤，关闭必须先行完成。
template <typename I>
Instances<I>::~Instances() {
}

// 从领导对象恢复已注册实例，首次新增通知仍保持阻塞。
template <typename I>
void Instances<I>::init(Context *on_finish) {
  dout(10) << dendl;

  // 持锁独占生命周期回调槽，读取结束前不接受心跳更新。
  std::lock_guard locker{m_lock};
  ceph_assert(m_on_finish == nullptr);
  m_on_finish = on_finish;
  // 发起异步名单读取，结果写入成员缓冲。
  get_instances();
}

// 先设置关闭标志，阻止新应答继续生成任务。
template <typename I>
void Instances<I>::shut_down(Context *on_finish) {
  dout(10) << dendl;

  // 与应答入队共用成员锁，关闭不能覆盖未交付的初始化回调。
  std::lock_guard locker{m_lock};
  ceph_assert(m_on_finish == nullptr);
  m_on_finish = on_finish;

  Context *ctx = new LambdaContext(
    [this](int r) {
      // 在工作线程同时取得两把锁，避免持成员锁等待定时器回调。
      std::scoped_lock locker{m_threads->timer_lock, m_lock};
      // 先撤销未来的超时事件，再等待已经开始的清退与通知。
      cancel_remove_task();
      wait_for_ops();
    });

  // 退出当前持锁调用栈后执行关闭任务。
  m_threads->work_queue->queue(ctx, 0);
}

// 上层准备好接收成员变更时，一次性放行积压的新增事件。
template <typename I>
void Instances<I>::unblock_listener() {
  dout(5) << dendl;

  // 在同一把锁下开放通知并收集此前发现的成员。
  std::lock_guard locker{m_lock};
  ceph_assert(m_listener_blocked);
  m_listener_blocked = false;

  InstanceIds added_instance_ids;
  // 逐项挑出尚未完成新增通知且没有进入清退的实例。
  for (auto& pair : m_instances) {
    if (pair.second.state == INSTANCE_STATE_ADDING) {
      added_instance_ids.push_back(pair.first);
    }
  }

  // 有候选才排队，实际执行时还会复查状态。
  if (!added_instance_ids.empty()) {
    m_threads->work_queue->queue(
      new C_NotifyInstancesAdded(this, added_instance_ids), 0);
  }
}

// 领导心跳回调把本轮已应答名单交给工作队列。
template <typename I>
void Instances<I>::acked(const InstanceIds& instance_ids) {
  dout(10) << "instance_ids=" << instance_ids << dendl;

  // 检查和回调登记保持互斥，防止关闭遗漏新排入的工作。
  std::lock_guard locker{m_lock};
  // 生命周期回调槽被占用时忽略这批应答。
  if (m_on_finish != nullptr) {
    dout(5) << "received on shut down, ignoring" << dendl;
    return;
  }

  // 构造时复制名单并登记操作，随后才交给工作线程。
  Context *ctx = new C_HandleAcked(this, instance_ids);
  m_threads->work_queue->queue(ctx, 0);
}

// 初始化名单和后续心跳共用同一套应答更新逻辑。
template <typename I>
void Instances<I>::handle_acked(const InstanceIds& instance_ids) {
  dout(5) << "instance_ids=" << instance_ids << dendl;

  // 刷新时间与重排定时器需要同时保护成员表和计时事件。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};
  // 排队之后可能已进入关闭，不能再创建新事件。
  if (m_on_finish != nullptr) {
    dout(5) << "handled on shut down, ignoring" << dendl;
    return;
  }

  InstanceIds added_instance_ids;
  // 整批使用处理时刻计时，同批首次出现的成员可能一起超时。
  auto time = clock_t::now();
  // 逐个插入或复用条目，保留已有成员的状态。
  for (auto& instance_id : instance_ids) {
    auto &instance = m_instances.insert(
      std::make_pair(instance_id, Instance{})).first->second;
    // 即便清退期间又收到应答，也只更新时间而不撤销清退。
    instance.acked_time = time;
    // 仍待新增的成员进入本批候选，空闲成员无需重复报告。
    if (instance.state == INSTANCE_STATE_ADDING) {
      added_instance_ids.push_back(instance_id);
    }
  }

  // 应答会改变最早超时的成员，必须重新计算期限。
  schedule_remove_task(time);
  // 监听器尚未开放时由后续放行动作补发新增通知。
  if (!m_listener_blocked && !added_instance_ids.empty()) {
    m_threads->work_queue->queue(
      new C_NotifyInstancesAdded(this, added_instance_ids), 0);
  }
}

// 通知排队和执行之间可能发生清退或另一批新增通知。
template <typename I>
void Instances<I>::notify_instances_added(const InstanceIds& instance_ids) {
  // 在成员锁内重新筛选，不能直接使用入队时的名单。
  std::unique_lock locker{m_lock};
  InstanceIds added_instance_ids;
  // 每项都要仍在表中且尚未转为空闲或清退。
  for (auto& instance_id : instance_ids) {
    auto it = m_instances.find(instance_id);
    if (it != m_instances.end() && it->second.state == INSTANCE_STATE_ADDING) {
      added_instance_ids.push_back(instance_id);
    }
  }

  // 候选全部失效时不调用外部监听器。
  if (added_instance_ids.empty()) {
    return;
  }

  dout(5) << "instance_ids=" << added_instance_ids << dendl;
  // 释放成员锁后通知上层，允许回调期间查询或修改成员状态。
  locker.unlock();
  m_listener.handle_added(added_instance_ids);
  locker.lock();

  // 重新取锁后逐项查表，不能沿用解锁前的迭代器。
  for (auto& instance_id : added_instance_ids) {
    auto it = m_instances.find(instance_id);
    // 仅对仍待新增的条目置为空闲，避免覆盖并发清退。
    if (it != m_instances.end() && it->second.state == INSTANCE_STATE_ADDING) {
      it->second.state = INSTANCE_STATE_IDLE;
    }
  }
}

// 清退返回后通知上层，通知期间成员仍保留在表内。
template <typename I>
void Instances<I>::notify_instances_removed(const InstanceIds& instance_ids) {
  dout(5) << "instance_ids=" << instance_ids << dendl;
  // 在锁外调用监听器，让上层处理成员离开。
  m_listener.handle_removed(instance_ids);

  // 回调返回后持锁删除整批条目，后续应答可重新建立成员。
  std::lock_guard locker{m_lock};
  for (auto& instance_id : instance_ids) {
    m_instances.erase(instance_id);
  }
}

// 按当前内存表追加成员，不主动读取注册对象。
template <typename I>
void Instances<I>::list(std::vector<std::string> *instance_ids) {
  dout(20) << dendl;

  // 持锁遍历以免通知回调同时擦除条目。
  std::lock_guard locker{m_lock};

  // 不按状态过滤，正在清退的实例也可能出现在结果中。
  for (auto it : m_instances) {
    instance_ids->push_back(it.first);
  }
}


// 初始化期间借用成员缓冲接收异步读取结果。
template <typename I>
void Instances<I>::get_instances() {
  dout(10) << dendl;

  // 调用者已持有成员锁并登记初始化回调。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  Context *ctx = create_context_callback<
    Instances, &Instances<I>::handle_get_instances>(this);

  // 由观察者解码领导对象中的注册表，缺失对象按空名单处理。
  InstanceWatcher<I>::get_instances(m_ioctx, &m_instance_ids, ctx);
}

// 初始读取成功后必须先处理名单，才能交付初始化完成。
template <typename I>
void Instances<I>::handle_get_instances(int r) {
  dout(10) << "r=" << r << dendl;

  Context *on_finish = nullptr;
  {
    // 先在锁内取走初始化回调，使应答处理能通过状态检查。
    std::lock_guard locker{m_lock};
    std::swap(on_finish, m_on_finish);
  }

  // 读取错误原样上报，不用未确认的名单安排超时。
  if (r < 0) {
    derr << "error retrieving instances: " << cpp_strerror(r) << dendl;
  } else {
    // 把已登记实例视为刚刚应答，给它们完整的心跳容忍窗口。
    handle_acked(m_instance_ids);
  }
  // 首次新增通知仍可由领导初始化流程延后放行。
  on_finish->complete(r);
}

// 关闭已禁止新应答，继续等待已有任务及其派生通知。
template <typename I>
void Instances<I>::wait_for_ops() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 即使计数已为零也切回工作队列，避免持锁重入关闭回调。
  Context *ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
    Instances, &Instances<I>::handle_wait_for_ops>(this));

  // 最后一项归还计数后才允许结束关闭。
  m_async_op_tracker.wait_for_ops(ctx);
}

// 在途操作已经排空，取走关闭时保存的回调。
template <typename I>
void Instances<I>::handle_wait_for_ops(int r) {
  dout(10) << "r=" << r << dendl;

  ceph_assert(r == 0);

  Context *on_finish = nullptr;
  {
    // 持锁清空回调槽，锁外通知上层可以销毁对象。
    std::lock_guard locker{m_lock};
    std::swap(on_finish, m_on_finish);
  }
  on_finish->complete(r);
}

// 定时器传入预约时最老的应答时刻，据此选取同批超时成员。
template <typename I>
void Instances<I>::remove_instances(const Instances<I>::clock_t::time_point& time) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  InstanceIds instance_ids;
  // 逐个核对当前记录，跳过领导实例自身。
  for (auto& instance_pair : m_instances) {
    if (instance_pair.first == m_instance_id) {
      continue;
    }
    auto& instance = instance_pair.second;
    // 已在清退的条目不能重复发起，较新的应答也不在本批范围内。
    if (instance.state != INSTANCE_STATE_REMOVING &&
        instance.acked_time <= time) {
      // 先标记清退再发送请求，后续调度会跳过这些成员。
      instance.state = INSTANCE_STATE_REMOVING;
      instance_ids.push_back(instance_pair.first);
    }
  }
  // 预约时至少有一个符合该时间界限的其他实例。
  ceph_assert(!instance_ids.empty());

  dout(10) << "instance_ids=" << instance_ids << dendl;
  // 按值保留整批标识，供异步汇合后通知监听器。
  Context* ctx = new LambdaContext([this, instance_ids](int r) {
      handle_remove_instances(r, instance_ids);
    });
  // 将完成处理移至工作队列，避开当前定时器临界区。
  ctx = create_async_context_callback(m_threads->work_queue, ctx);

  // 每个实例各占一个子回调，整批返回后才发移除通知。
  auto gather_ctx = new C_Gather(m_cct, ctx);
  for (auto& instance_id : instance_ids) {
    // 由临时观察者查询持锁者、尝试破锁并清理实例登记。
    InstanceWatcher<I>::remove_instance(m_ioctx, *m_threads->asio_engine,
                                        instance_id, gather_ctx->new_sub());
  }

  // 激活汇合之前先登记整批操作，关闭须等待它返回。
  m_async_op_tracker.start_op();
  gather_ctx->activate();
}

// 清退流程汇合后再交给监听器，不逐条提前删表。
template <typename I>
void Instances<I>::handle_remove_instances(
    int r, const InstanceIds& instance_ids) {
  // 持两把锁重算剩余成员期限，与心跳刷新和关闭互斥。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};

  dout(10) << "r=" << r << ", instance_ids=" << instance_ids << dendl;
  // 汇合要求清退接口返回成功，内部清理错误可能仅被记录。
  ceph_assert(r == 0);

  // fire removed notification now that instances have been blocklisted
  // 新通知在构造时独立记账，整批操作结束后仍受关闭等待保护。
  m_threads->work_queue->queue(
    new C_NotifyInstancesRemoved(this, instance_ids), 0);

  // reschedule the timer for the next batch
  // 跳过仍标记为清退的成员，关闭期间不会再挂计时事件。
  schedule_remove_task(clock_t::now());
  // 等后续通知已登记再释放本批计数。
  m_async_op_tracker.finish_op();
}

// 撤销旧期限时要同时固定成员状态和定时器句柄。
template <typename I>
void Instances<I>::cancel_remove_task() {
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 任务已触发或没有候选时无需取消。
  if (m_timer_task == nullptr) {
    return;
  }

  dout(10) << dendl;

  // 在定时器锁内撤销后再清空指针，避免重复取消。
  bool canceled = m_threads->timer->cancel_event(m_timer_task);
  ceph_assert(canceled);
  m_timer_task = nullptr;
}

// 全部成员共享一个按最早应答时刻计算的超时事件。
template <typename I>
void Instances<I>::schedule_remove_task(const Instances<I>::clock_t::time_point& time) {
  // 先取消原期限，防止旧回调按过期名单发起清退。
  cancel_remove_task();
  // 关闭开始后，即使清退操作返回也不再预约。
  if (m_on_finish != nullptr) {
    dout(10) << "received on shut down, ignoring" << dendl;
    return;
  }

  // 以秒计算窗口，含一个心跳周期、允许漏失的周期及破锁前尝试次数。
  int after = m_cct->_conf.get_val<uint64_t>("rbd_mirror_leader_heartbeat_interval") *
    (1 + m_cct->_conf.get_val<uint64_t>("rbd_mirror_leader_max_missed_heartbeats") +
     m_cct->_conf.get_val<uint64_t>("rbd_mirror_leader_max_acquire_attempts_before_break"));

  bool schedule = false;
  // 用本次调度时刻作为初值，在其余成员中寻找更早的应答。
  auto oldest_time = time;
  // 每轮只考虑其他实例，领导自身不参与清退计时。
  for (auto& instance : m_instances) {
    if (instance.first == m_instance_id) {
      continue;
    }
    // 已交给异步清退的条目不再决定下一次期限。
    if (instance.second.state == INSTANCE_STATE_REMOVING) {
      // removal is already in-flight
      continue;
    }

    // 记录最早时刻，多个相同时刻可由一次回调共同处理。
    oldest_time = std::min(oldest_time, instance.second.acked_time);
    schedule = true;
  }

  // 没有可清退的其他成员时保持定时器空闲。
  if (!schedule) {
    return;
  }

  dout(10) << dendl;

  // schedule a time to fire when the oldest instance should be removed
  // 按值捕获原应答时刻，后面加窗口得到的触发时刻不会改变筛选界限。
  m_timer_task = new LambdaContext(
    [this, oldest_time](int r) {
      ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
      // 定时器已持自身锁，再取成员锁并消费当前句柄。
      std::lock_guard locker{m_lock};
      m_timer_task = nullptr;

      // 用捕获的界限筛选成员，下一轮由清退回调或新应答安排。
      remove_instances(oldest_time);
    });

  // 在最早应答时刻上加秒数，按绝对时间预约，避免每次心跳都重置整个窗口。
  oldest_time += ceph::make_timespan(after);
  m_threads->timer->add_event_at(oldest_time, m_timer_task);
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::Instances<librbd::ImageCtx>;
