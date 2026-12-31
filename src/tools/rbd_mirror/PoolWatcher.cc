// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/PoolWatcher.h"
#include "include/rbd_types.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "librbd/ImageCtx.h"
#include "librbd/internal.h"
#include "librbd/MirroringWatcher.h"
#include "librbd/Utils.h"
#include "librbd/api/Image.h"
#include "librbd/api/Mirror.h"
#include "librbd/asio/ContextWQ.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/pool_watcher/RefreshImagesRequest.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::PoolWatcher: " << this << " " \
                           << __func__ << ": "

using std::list;
using std::string;
using std::unique_ptr;
using std::vector;
using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

namespace rbd {
namespace mirror {

// 将底层镜像目录事件转换为全量刷新或单镜像增量。
template <typename I>
class PoolWatcher<I>::MirroringWatcher : public librbd::MirroringWatcher<I> {
public:
  // 从共享线程对象推导订阅回调使用的工作队列类型。
  using ContextWQ = typename std::decay<
    typename std::remove_pointer<
      decltype(Threads<I>::work_queue)>::type>::type;

  // 订阅与扫描使用同一命名空间，回调借用外层观察器。
  MirroringWatcher(librados::IoCtx &io_ctx, ContextWQ *work_queue,
                   PoolWatcher *pool_watcher)
    : librbd::MirroringWatcher<I>(io_ctx, work_queue),
      m_pool_watcher(pool_watcher) {
  }

  // 重连结果交给外层判断能否继续扫描。
  void handle_rewatch_complete(int r) override {
    m_pool_watcher->handle_rewatch_complete(r);
  }

  // 模式变化可能影响整个目录，延迟五秒重新枚举。
  void handle_mode_updated(cls::rbd::MirrorMode mirror_mode) override {
    // invalidate all image state and refresh the pool contents
    m_pool_watcher->schedule_refresh_images(5);
  }

  // 将单镜像状态通知连同两种标识交给增量队列。
  void handle_image_updated(cls::rbd::MirrorImageState state,
                            const std::string &image_id,
                            const std::string &global_image_id) override {
    // 只有明确启用才加入目录，其余状态均按移除处理。
    bool enabled = (state == cls::rbd::MIRROR_IMAGE_STATE_ENABLED);
    m_pool_watcher->handle_image_updated(image_id, global_image_id,
                                         enabled);
  }

private:
  // 外层对象等待注销完成后才释放此适配器。
  PoolWatcher *m_pool_watcher;
};

// 固定目录来源和通知接收者，实际注册留到初始化阶段。
template <typename I>
PoolWatcher<I>::PoolWatcher(Threads<I> *threads,
                            librados::IoCtx &io_ctx,
                            const std::string& mirror_uuid,
                            pool_watcher::Listener &listener)
  : m_threads(threads),
    m_io_ctx(io_ctx),
    m_mirror_uuid(mirror_uuid),
    m_listener(listener),
    m_lock(ceph::make_mutex(librbd::util::unique_lock_name(
                              "rbd::mirror::PoolWatcher", this))) {
  // 创建底层观察器并将目录事件引回本对象。
  m_mirroring_watcher = new MirroringWatcher(m_io_ctx,
                                             m_threads->work_queue, this);
}

// 关闭流程排空回调后释放订阅对象。
template <typename I>
PoolWatcher<I>::~PoolWatcher() {
  delete m_mirroring_watcher;
}

// 向池线程提供最近的封禁判断。
template <typename I>
bool PoolWatcher<I>::is_blocklisted() const {
  // 与注册、重连和扫描回调写入封禁标志互斥。
  std::lock_guard locker{m_lock};
  return m_blocklisted;
}

// 首次扫描前先注册订阅，接收枚举期间的变化。
template <typename I>
void PoolWatcher<I>::init(Context *on_finish) {
  dout(5) << dendl;

  {
    // 在锁内同时保存可选回调和占用刷新机会。
    std::lock_guard locker{m_lock};
    m_on_init_finish = on_finish;

    // 首次注册也算一次在途刷新，不能与定时扫描并发。
    ceph_assert(!m_refresh_in_progress);
    m_refresh_in_progress = true;
  }

  // start async updates for mirror image directory
  // 释放目录锁后进入会再次取锁的注册流程。
  register_watcher();
}

// 停止新增调度，等已有任务不再引用观察器后通知上层。
template <typename I>
void PoolWatcher<I>::shut_down(Context *on_finish) {
  dout(5) << dendl;

  {
    // 同时保护定时事件和关闭标志，避免取消后又被重排。
    std::scoped_lock locker{m_threads->timer_lock, m_lock};

    // 每个观察器只接受一次关闭。
    ceph_assert(!m_shutting_down);
    m_shutting_down = true;
    // 尚未触发的事件直接撤销，已转交队列的任务由计数跟踪。
    if (m_timer_ctx != nullptr) {
      m_threads->timer->cancel_event(m_timer_ctx);
      m_timer_ctx = nullptr;
    }
  }

  // in-progress unregister tracked as async op
  // 先给注销操作记账，再检查是否已经排空。
  unregister_watcher();

  // 最后一个在途任务结束时才允许上层销毁对象。
  m_async_op_tracker.wait_for_ops(on_finish);
}

// 在每轮刷新前检查是否需要重新建立订阅。
template <typename I>
void PoolWatcher<I>::register_watcher() {
  {
    // 锁内核对旧视图已失效且本轮独占刷新机会。
    std::lock_guard locker{m_lock};
    ceph_assert(m_image_ids_invalid);
    ceph_assert(m_refresh_in_progress);
  }

  // if the watch registration is in-flight, let the watcher
  // handle the transition -- only (re-)register if it's not registered
  // 底层已注册或正在转换状态时复用其订阅流程。
  if (!m_mirroring_watcher->is_unregistered()) {
    // 直接读取目录，避免再提交一次注册。
    refresh_images();
    return;
  }

  // first time registering or the watch failed
  dout(5) << dendl;
  // 登记注册回调，关闭期间仍须等它作出下一步决定。
  m_async_op_tracker.start_op();

  Context *ctx = create_context_callback<
    PoolWatcher, &PoolWatcher<I>::handle_register_watcher>(this);
  // 注册结果由回调解释，提交本身不会完成初始化。
  m_mirroring_watcher->register_watch(ctx);
}

// 分开处理可重试的订阅故障和需要通知上层的首次结果。
template <typename I>
void PoolWatcher<I>::handle_register_watcher(int r) {
  dout(5) << "r=" << r << dendl;

  {
    // 在锁内更新刷新占用状态，防止与新失效事件交错修改。
    std::lock_guard locker{m_lock};
    ceph_assert(m_image_ids_invalid);
    ceph_assert(m_refresh_in_progress);
    // 注册失败不会进入扫描，须先允许后续定时重试。
    if (r < 0) {
      m_refresh_in_progress = false;
    }
  }

  Context *on_init_finish = nullptr;
  // 注册成功后延续本轮刷新，扫描接手在途计数。
  if (r >= 0) {
    refresh_images();
  } else if (r == -EBLOCKLISTED) {
    // 客户端已被封禁，停止本路径重试并交给池层重建。
    dout(0) << "detected client is blocklisted" << dendl;

    // 锁内标记封禁并取走尚未交付的初始化回调。
    std::lock_guard locker{m_lock};
    m_blocklisted = true;
    std::swap(on_init_finish, m_on_init_finish);
  } else if (r == -ENOENT) {
    // 订阅目标不存在时向上层报告缺失，同时保留重试机会。
    dout(5) << "mirroring directory does not exist" << dendl;
    {
      std::lock_guard locker{m_lock};
      // 取走回调后，后续扫描不会再次报告首次结果。
      std::swap(on_init_finish, m_on_init_finish);
    }

    // 若观察器仍保留，三十秒后重新检查目录。
    schedule_refresh_images(30);
  } else {
    derr << "unexpected error registering mirroring directory watch: "
         << cpp_strerror(r) << dendl;
    // 其他注册错误保留初始化回调，十秒后再试。
    schedule_refresh_images(10);
  }

  // 先结束本次注册计数，再在锁外交付已取出的结果。
  m_async_op_tracker.finish_op();
  // 后台重试或调用者未要求通知时无需回调。
  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
  }
}

// 异步断开底层订阅，注销失败也要结束关闭等待。
template <typename I>
void PoolWatcher<I>::unregister_watcher() {
  dout(5) << dendl;

  // 在提交注销前计数，避免关闭回调先行释放对象。
  m_async_op_tracker.start_op();
  Context *ctx = new LambdaContext([this](int r) {
      dout(5) << "unregister_watcher: r=" << r << dendl;
      // 注销错误只记录，不替换等待者的完成结果。
      if (r < 0) {
        derr << "error unregistering watcher for "
             << m_mirroring_watcher->get_oid() << " object: " << cpp_strerror(r)
             << dendl;
      }
      // 无论注销结果如何都归还这次计数。
      m_async_op_tracker.finish_op();
    });

  // 由底层注销完成回调结束这一项操作。
  m_mirroring_watcher->unregister_watch(ctx);
}

// 重建目录基准，扫描期间到达的新事件稍后叠加。
template <typename I>
void PoolWatcher<I>::refresh_images() {
  dout(5) << dendl;

  {
    // 持锁划定本轮扫描与先前增量的分界。
    std::lock_guard locker{m_lock};
    ceph_assert(m_image_ids_invalid);
    ceph_assert(m_refresh_in_progress);

    // clear all pending notification events since we need to perform
    // a full image list refresh
    // 旧增删事件由全量结果覆盖，清空后再接收新通知。
    m_pending_added_image_ids.clear();
    m_pending_removed_image_ids.clear();
  }

  // 从发出请求到处理最后一页期间保持对象存活。
  m_async_op_tracker.start_op();
  // 请求独占临时集合，不直接覆盖上轮已发布的基准。
  m_refresh_image_ids.clear();
  Context *ctx = create_context_callback<
    PoolWatcher, &PoolWatcher<I>::handle_refresh_images>(this);
  // 让分页请求把全局 ID 和池内 ID 写入临时集合。
  auto req = pool_watcher::RefreshImagesRequest<I>::create(m_io_ctx,
                                                           &m_refresh_image_ids,
                                                           ctx);
  // 请求在完成通知后自行销毁。
  req->send();
}

// 扫描结束后只发布未再次失效的目录。
template <typename I>
void PoolWatcher<I>::handle_refresh_images(int r) {
  dout(5) << "r=" << r << dendl;

  bool deferred_refresh = false;
  bool retry_refresh = false;
  Context *on_init_finish = nullptr;
  {
    // 将刷新结束、结果取舍和通知排队放在同一临界区。
    std::lock_guard locker{m_lock};
    ceph_assert(m_image_ids_invalid);
    ceph_assert(m_refresh_in_progress);
    // 释放本轮刷新资格，锁外才能再安排重扫。
    m_refresh_in_progress = false;

    // 若扫描回调报告目录不存在，按空目录成功处理。
    if (r == -ENOENT) {
      dout(5) << "mirroring directory not found" << dendl;
      r = 0;
      m_refresh_image_ids.clear();
    }

    // 在途时已有新的失效请求，本轮结果不交付监听器。
    if (m_deferred_refresh) {
      // need to refresh -- skip the notification
      deferred_refresh = true;
    } else if (r >= 0) {
      // 成功时先替换候选集，保留旧基准供通知任务比较。
      m_pending_image_ids = std::move(m_refresh_image_ids);
      m_image_ids_invalid = false;
      // 取走初始化回调，此时尚未等待监听器消费差异。
      std::swap(on_init_finish, m_on_init_finish);

      // 合并扫描过程中收到的增量后再生成通知。
      schedule_listener();
    } else if (r == -EBLOCKLISTED) {
      // 封禁时保持目录无效并把错误交给初始化等待者。
      dout(0) << "detected client is blocklisted during image refresh" << dendl;

      m_blocklisted = true;
      std::swap(on_init_finish, m_on_init_finish);
    } else {
      // 普通读取错误不交付部分结果，保留等待者以便重试。
      retry_refresh = true;
    }
  }

  // 离开目录锁后再同时请求定时器锁和目录锁。
  if (deferred_refresh) {
    dout(5) << "scheduling deferred refresh" << dendl;
    // 已知结果过期时以零秒延时重排。
    schedule_refresh_images(0);
  } else if (retry_refresh) {
    derr << "failed to retrieve mirroring directory: " << cpp_strerror(r)
         << dendl;
    // 普通扫描失败间隔十秒再尝试。
    schedule_refresh_images(10);
  }

  // 结束分页请求计数，已排队的通知另有计数。
  m_async_op_tracker.finish_op();
  // 首次扫描成功或封禁时才可能持有待完成的回调。
  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
  }
}

// 合并重复的失效请求，延时参数以秒计。
template <typename I>
void PoolWatcher<I>::schedule_refresh_images(double interval) {
  // 与关闭路径共同保护定时器指针和刷新状态。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};
  // 关闭中、已有刷新或定时器时均不再添加事件。
  if (m_shutting_down || m_refresh_in_progress || m_timer_ctx != nullptr) {
    // 在途刷新只需记一次补扫，已有定时器则沿用原期限。
    if (m_refresh_in_progress && !m_deferred_refresh) {
      dout(5) << "deferring refresh until in-flight refresh completes" << dendl;
      m_deferred_refresh = true;
    }
    return;
  }

  // 从安排重扫起停止发布基于旧目录的差异。
  m_image_ids_invalid = true;
  // 保存可取消的事件句柄，触发时转入工作队列。
  m_timer_ctx = m_threads->timer->add_event_after(
    interval,
    new LambdaContext([this](int r) {
	process_refresh_images();
      }));
}

// 重新订阅后补齐断线期间可能漏掉的镜像变化。
template <typename I>
void PoolWatcher<I>::handle_rewatch_complete(int r) {
  dout(5) << "r=" << r << dendl;

  // 被封禁的连接交给上层替换，不再安排本轮补扫。
  if (r == -EBLOCKLISTED) {
    dout(0) << "detected client is blocklisted" << dendl;

    // 与池线程读取封禁状态同步。
    std::lock_guard locker{m_lock};
    m_blocklisted = true;
    return;
  } else if (r == -ENOENT) {
    // 目录被删也要重查，以发现之后重新创建的目录。
    dout(5) << "mirroring directory deleted" << dendl;
  } else if (r < 0) {
    // 其他重连错误仍沿用延时检查路径。
    derr << "unexpected error re-registering mirroring directory watch: "
         << cpp_strerror(r) << dendl;
  }

  // 即使重连成功也在五秒后校准目录。
  schedule_refresh_images(5);
}

// 按全局镜像 ID 合并尚未交付的相反事件。
template <typename I>
void PoolWatcher<I>::handle_image_updated(const std::string &id,
                                          const std::string &global_image_id,
                                          bool enabled) {
  dout(10) << "image_id=" << id << ", "
           << "global_image_id=" << global_image_id << ", "
           << "enabled=" << enabled << dendl;

  // 在同一把锁下替换旧意图并申请通知，防止扫描回调读到中间状态。
  std::lock_guard locker{m_lock};
  ImageId image_id(global_image_id, id);
  // 集合按全局 ID 比较，先删旧项才能替换其中的池内 ID。
  m_pending_added_image_ids.erase(image_id);
  m_pending_removed_image_ids.erase(image_id);

  // 启用事件在下一轮将新标识覆盖到候选目录。
  if (enabled) {
    m_pending_added_image_ids.insert(image_id);
    // 已有通知在途时只标记还有变化。
    schedule_listener();
  } else {
    // 非启用事件在合并阶段从候选目录移除该镜像。
    m_pending_removed_image_ids.insert(image_id);
    // 目录无效时暂存删除意图，等全量结果回来再合并。
    schedule_listener();
  }
}

// 消费定时事件并把可能重入定时器的工作移出回调。
template <typename I>
void PoolWatcher<I>::process_refresh_images() {
  // 定时器持锁调用，此处清空句柄后关闭路径不再取消它。
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(m_timer_ctx != nullptr);
  m_timer_ctx = nullptr;

  {
    // 在目录锁内认领刷新并消费先前合并的补扫请求。
    std::lock_guard locker{m_lock};
    ceph_assert(!m_refresh_in_progress);
    m_refresh_in_progress = true;
    m_deferred_refresh = false;
  }

  // execute outside of the timer's lock
  // 先记账再排队，覆盖定时器返回到工作线程接手的间隔。
  m_async_op_tracker.start_op();
  Context *ctx = new LambdaContext([this](int r) {
      // 注册或扫描接手后即可结束这次队列任务的计数。
      register_watcher();
      m_async_op_tracker.finish_op();
    });
  // 队列任务无需持有定时器锁即可检查订阅。
  m_threads->work_queue->queue(ctx, 0);
}

// 串行派发监听通知，避免并行回调看到颠倒的目录差异。
template <typename I>
void PoolWatcher<I>::schedule_listener() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 即使暂时无法排队，也要让当前通知知道还有后续事件。
  m_pending_updates = true;
  // 关闭时停止派发，目录失效或已有任务时留给后续阶段。
  if (m_shutting_down || m_image_ids_invalid || m_notify_listener_in_progress) {
    return;
  }

  dout(20) << dendl;

  // 通知计数覆盖锁外调用监听器的整个过程。
  m_async_op_tracker.start_op();
  Context *ctx = new LambdaContext([this](int r) {
      notify_listener();
      // 直到可能的下一轮通知完成排队才结束本轮计数。
      m_async_op_tracker.finish_op();
    });

  // 入队前标记占用，阻止另一条事件重复排队。
  m_notify_listener_in_progress = true;
  m_threads->work_queue->queue(ctx, 0);
}

// 先合并增量再双向比较目录，最后在锁外交付差异。
template <typename I>
void PoolWatcher<I>::notify_listener() {
  dout(10) << dendl;

  std::string mirror_uuid;
  ImageIds added_image_ids;
  ImageIds removed_image_ids;
  {
    // 确认本任务仍持有唯一的通知资格。
    std::lock_guard locker{m_lock};
    ceph_assert(m_notify_listener_in_progress);
  }

  // 局部删除集此时尚未填充，实际差异在下方计算。
  if (!removed_image_ids.empty()) {
    m_listener.handle_update(mirror_uuid, {}, std::move(removed_image_ids));
    removed_image_ids.clear();
  }

  {
    // 重新取锁后必须检查期间是否又触发了全量刷新。
    std::lock_guard locker{m_lock};
    ceph_assert(m_notify_listener_in_progress);

    // if the watch failed while we didn't own the lock, we are going
    // to need to perform a full refresh
    // 旧目录已失效时让出通知资格，等待重扫结果。
    if (m_image_ids_invalid) {
      m_notify_listener_in_progress = false;
      return;
    }

    // merge add/remove notifications into pending set (a given image
    // can only be in one set or another)
    // 逐个移除已停用的全局 ID，重复擦除不会产生额外差异。
    for (auto &image_id : m_pending_removed_image_ids) {
      dout(20) << "image_id=" << image_id << dendl;
      m_pending_image_ids.erase(image_id);
    }

    // 启用项可能沿用全局 ID 却换了池内 ID。
    for (auto &image_id : m_pending_added_image_ids) {
      dout(20) << "image_id=" << image_id << dendl;
      // 先擦除再插入，否则集合会保留旧的池内 ID。
      m_pending_image_ids.erase(image_id);
      m_pending_image_ids.insert(image_id);
    }
    // 已应用的新增项可丢弃，删除项留到反向事件或重扫。
    m_pending_added_image_ids.clear();

    // compute added/removed images
    // 从旧基准查找消失或已被替换的镜像。
    for (auto &image_id : m_image_ids) {
      auto it = m_pending_image_ids.find(image_id);
      // 全局 ID 仍在但池内 ID 改变时也要报告旧项移除。
      if (it == m_pending_image_ids.end() || it->id != image_id.id) {
        removed_image_ids.insert(image_id);
      }
    }
    // 反向遍历候选目录找出新增项和替换后的新项。
    for (auto &image_id : m_pending_image_ids) {
      auto it = m_image_ids.find(image_id);
      // 同一全局 ID 的替换会同时出现在增删两组中。
      if (it == m_image_ids.end() || it->id != image_id.id) {
        added_image_ids.insert(image_id);
      }
    }

    // 清除本批标志并推进基准，之后的事件归下一批。
    m_pending_updates = false;
    m_image_ids = m_pending_image_ids;
  }

  // 释放目录锁后交付两组差异，监听器可回查镜像数。
  m_listener.handle_update(m_mirror_uuid, std::move(added_image_ids),
                           std::move(removed_image_ids));

  {
    // 重新持锁检查外部回调执行期间积累的更新。
    std::lock_guard locker{m_lock};
    m_notify_listener_in_progress = false;
    // 先释放本轮资格，再为新变化申请一次通知。
    if (m_pending_updates) {
      schedule_listener();
    }
  }
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::PoolWatcher<librbd::ImageCtx>;
