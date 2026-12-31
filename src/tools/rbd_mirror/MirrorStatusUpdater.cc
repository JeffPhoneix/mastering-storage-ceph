// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/MirrorStatusUpdater.h"
#include "include/Context.h"
#include "include/stringify.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "tools/rbd_mirror/MirrorStatusWatcher.h"
#include "tools/rbd_mirror/Threads.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::MirrorStatusUpdater " << this \
                           << " " << __func__ << ": "

namespace rbd {
namespace mirror {

// 每隔三十秒重发缓存中的全部站点状态。
static const double UPDATE_INTERVAL_SECONDS = 30;
// 一次对象写最多组合一百条设置或删除操作。
static const uint32_t MAX_UPDATES_PER_OP = 100;

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 绑定目标命名空间，单独保存写入该目标时使用的站点身份。
template <typename I>
MirrorStatusUpdater<I>::MirrorStatusUpdater(
    librados::IoCtx& io_ctx, Threads<I> *threads,
    const std::string& local_mirror_uuid)
  : m_io_ctx(io_ctx), m_threads(threads),
    m_local_mirror_uuid(local_mirror_uuid),
    m_lock(ceph::make_mutex("rbd::mirror::MirrorStatusUpdater " +
                              stringify(m_io_ctx.get_id()))) {
  dout(10) << "local_mirror_uuid=" << local_mirror_uuid << ", "
           << "pool_id=" << m_io_ctx.get_id() << dendl;
}

// 正常退出后释放观察者，初始化失败时指针已清空。
template <typename I>
MirrorStatusUpdater<I>::~MirrorStatusUpdater() {
  ceph_assert(!m_initialized);
  delete m_mirror_status_watcher;
}

// 先允许周期任务排队，再异步建立状态观察。
template <typename I>
void MirrorStatusUpdater<I>::init(Context* on_finish) {
  dout(10) << dendl;

  // 同一更新器不能重复启动刷新链。
  ceph_assert(!m_initialized);
  m_initialized = true;

  {
    // 与到期和取消共用定时器锁，防止重复登记。
    std::lock_guard timer_locker{m_threads->timer_lock};
    schedule_timer_task();
  }

  // 注册结果决定初始化是否成功，失败还要撤销上述定时任务。
  init_mirror_status_watcher(on_finish);
}

// 在状态写入所用连接上建立观察以标识发布者。
template <typename I>
void MirrorStatusUpdater<I>::init_mirror_status_watcher(Context* on_finish) {
  dout(10) << dendl;

  // 将外层完成回调保留到清理和注册均返回。
  auto ctx = new LambdaContext([this, on_finish](int r) {
      handle_init_mirror_status_watcher(r, on_finish);
    });
  // 让观察和写入指向同一个镜像元数据对象。
  m_mirror_status_watcher = MirrorStatusWatcher<I>::create(
    m_io_ctx, m_threads->work_queue);
  // 先清除已失联发布者的状态，再注册观察。
  m_mirror_status_watcher->init(ctx);
}

// 注册失败按关闭路径回滚，成功则异步通知上层。
template <typename I>
void MirrorStatusUpdater<I>::handle_init_mirror_status_watcher(
    int r, Context* on_finish) {
  dout(10) << "r=" << r << dendl;

  // 清理或注册失败都没有可继续使用的观察者。
  if (r < 0) {
    derr << "failed to init mirror status watcher: " << cpp_strerror(r)
         << dendl;

    // 释放失败对象并清空指针，关闭时据此跳过注销。
    delete m_mirror_status_watcher;
    m_mirror_status_watcher = nullptr;

    // 捕获原始错误，避免关闭结果掩盖初始化失败。
    on_finish = new LambdaContext([r, on_finish](int) {
        on_finish->complete(r);
      });
    // 复用关闭流程撤销定时任务并等待已有批次。
    shut_down(on_finish);
    return;
  }

  // 初始化成功由共享工作队列交还给命名空间重放器。
  m_threads->work_queue->queue(on_finish, 0);
}

// 分别停止定时入口和批次入口，再注销对象观察。
template <typename I>
void MirrorStatusUpdater<I>::shut_down(Context* on_finish) {
  dout(10) << dendl;

  {
    // 先用定时器锁排除到期回调正在重排下一次事件。
    std::lock_guard timer_locker{m_threads->timer_lock};
    ceph_assert(m_timer_task != nullptr);
    // 取消未来刷新，已进入工作队列的批次仍需单独等待。
    m_threads->timer->cancel_event(m_timer_task);
  }

  {
    // 释放定时器锁后再单独锁住批次状态。
    std::unique_lock locker(m_lock);
    ceph_assert(m_initialized);
    // 后续调度即使来自旧批次的完成回调也会被拒绝。
    m_initialized = false;
  }

  // 注销结果和已有批次共同决定何时结束关闭。
  shut_down_mirror_status_watcher(on_finish);
}

// 区分初始化失败回滚和正常注销。
template <typename I>
void MirrorStatusUpdater<I>::shut_down_mirror_status_watcher(
    Context* on_finish) {
  // 失败对象已被清空时直接检查剩余批次。
  if (m_mirror_status_watcher == nullptr) {
    finalize_shutdown(0, on_finish);
    return;
  }

  dout(10) << dendl;

  // 保留关闭回调直到基类完成注销。
  auto ctx = new LambdaContext([this, on_finish](int r) {
      handle_shut_down_mirror_status_watcher(r, on_finish);
    });
  // 观察者对象仍由更新器持有，析构时才释放。
  m_mirror_status_watcher->shut_down(ctx);
}

// 注销返回后继续等待可能尚未完成的写任务。
template <typename I>
void MirrorStatusUpdater<I>::handle_shut_down_mirror_status_watcher(
    int r, Context* on_finish) {
  dout(10) << "r=" << r << dendl;

  // 记录注销错误并将其保留到最终关闭通知。
  if (r < 0) {
    derr << "failed to shut down mirror status watcher: " << cpp_strerror(r)
         << dendl;
  }

  // 即使注销失败也不能跳过批次收尾。
  finalize_shutdown(r, on_finish);
}

// 将关闭等待者与批次完成路径在同一把锁下衔接。
template <typename I>
void MirrorStatusUpdater<I>::finalize_shutdown(int r, Context* on_finish) {
  dout(10) << dendl;

  {
    // 让检查运行状态与登记回调不可被批次结束打断。
    std::unique_lock locker(m_lock);
    // 已排队但尚未取批的任务也可能访问本对象。
    if (m_update_in_progress) {
      // 批次唤醒统一传零，需要另存注销失败码。
      if (r < 0) {
        on_finish = new LambdaContext([r, on_finish](int) {
            on_finish->complete(r);
          });
      }

      // 由当前批次完成函数接手关闭通知。
      m_update_on_finish_ctxs.push_back(on_finish);
      return;
    }
  }

  // 无任务占用更新器时直接排队返回注销结果。
  m_threads->work_queue->queue(on_finish, r);
}

// 查询本机是否还会周期性发布该镜像状态。
template <typename I>
bool MirrorStatusUpdater<I>::exists(const std::string& global_image_id) {
  dout(15) << "global_image_id=" << global_image_id << dendl;

  // 在缓存锁下查询，不向集群读取已经发布的值。
  std::unique_lock locker(m_lock);
  return (m_global_image_status.count(global_image_id) > 0);
}

// 接收镜像重放器报告的状态，连续更新只保留最新值。
template <typename I>
void MirrorStatusUpdater<I>::set_mirror_image_status(
    const std::string& global_image_id,
    const cls::rbd::MirrorImageSiteStatus& mirror_image_site_status,
    bool immediate_update) {
  dout(15) << "global_image_id=" << global_image_id << ", "
           << "mirror_image_site_status=" << mirror_image_site_status << dendl;

  // 将替换缓存和登记立即刷新放在同一临界区。
  std::unique_lock locker(m_lock);

  // 以全局镜像编号覆盖旧值，不保存重放断点。
  m_global_image_status[global_image_id] = mirror_image_site_status;
  // 未要求立即刷新时只改缓存，可被已排队的取批或周期刷新读取。
  if (immediate_update) {
    // 集合去重后把锁移交给调度器，避免重复启动批次。
    m_update_global_image_ids.insert(global_image_id);
    queue_update_task(std::move(locker));
  }
}

// 停止刷新无需额外登记对象删除。
template <typename I>
void MirrorStatusUpdater<I>::remove_refresh_mirror_image_status(
    const std::string& global_image_id,
    Context* on_finish) {
  // 两个假值分别禁止登记删除和立即调度，冲突时内部接管回调。
  if (try_remove_mirror_image_status(global_image_id, false, false,
                                     on_finish)) {
    // 未延后时仍经工作队列异步通知调用方。
    m_threads->work_queue->queue(on_finish, 0);
  }
}

// 请求删除状态，可选择立即调度或等待后续批次。
template <typename I>
void MirrorStatusUpdater<I>::remove_mirror_image_status(
    const std::string& global_image_id, bool immediate_update,
    Context* on_finish) {
  // 允许登记删除，具体写操作由取批时的缓存内容决定。
  if (try_remove_mirror_image_status(global_image_id, true, immediate_update,
                                     on_finish)) {
    // 回调表示删除请求已受理，尚未等待对象写结果。
    m_threads->work_queue->queue(on_finish, 0);
  }
}

// 先排除同一镜像的批次冲突，再改变缓存及待写集合。
template <typename I>
bool MirrorStatusUpdater<I>::try_remove_mirror_image_status(
    const std::string& global_image_id, bool queue_update,
    bool immediate_update, Context* on_finish) {
  dout(15) << "global_image_id=" << global_image_id << ", "
           << "queue_update=" << queue_update << ", "
           << "immediate_update=" << immediate_update << dendl;

  // 在同一把锁下检查已取批、待取批两组编号并登记等待者。
  std::unique_lock locker(m_lock);
  // 本批已包含该镜像，或任务已安排且待写集合含它时都须等待。
  if ((m_update_in_flight &&
       m_updating_global_image_ids.count(global_image_id) > 0) ||
      ((m_update_in_progress || m_update_requested) &&
       m_update_global_image_ids.count(global_image_id) > 0)) {
    // if update is scheduled/in-progress, wait for it to complete
    // 保留原删除方式和回调，不能因延后而改成强制删除。
    on_finish = new LambdaContext(
      [this, global_image_id, queue_update, immediate_update,
             on_finish](int r) {
        // 唤醒前可能已有下一批，重试时必须重新检查冲突。
        if (try_remove_mirror_image_status(global_image_id, queue_update,
                                           immediate_update, on_finish)) {
          // 只有这次重试已完成缓存变更才交还原回调。
          on_finish->complete(0);
        }
      });
    // 把重试挂到批次末尾，返回假阻止外层重复完成。
    m_update_on_finish_ctxs.push_back(on_finish);
    return false;
  }

  // 无冲突后移除最新值，之后周期扫描不再主动加入此编号。
  m_global_image_status.erase(global_image_id);
  // 只有显式删除才另行登记待写编号。
  if (queue_update) {
    m_update_global_image_ids.insert(global_image_id);
    // 非立即删除保留在待写集合，等下次任务取走。
    if (immediate_update) {
      queue_update_task(std::move(locker));
    }
  }

  // 返回真表示调用方可以通知完成，无需等待批写。
  return true;
}

// 登记下一次单次事件，由到期回调维持周期。
template <typename I>
void MirrorStatusUpdater<I>::schedule_timer_task() {
  dout(10) << dendl;

  // 定时器锁下检查旧句柄已清空，避免产生两条刷新链。
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(m_timer_task == nullptr);
  m_timer_task = create_context_callback<
    MirrorStatusUpdater<I>,
    &MirrorStatusUpdater<I>::handle_timer_task>(this);
  // 按秒设置下一次触发时间。
  m_threads->timer->add_event_after(UPDATE_INTERVAL_SECONDS, m_timer_task);
}

// 到期后先续订，再收集所有仍需刷新的状态。
template <typename I>
void MirrorStatusUpdater<I>::handle_timer_task(int r) {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(m_timer_task != nullptr);
  // 清除已消费的事件句柄，允许下一次登记。
  m_timer_task = nullptr;
  // 刷新周期从本次触发起算，无需等写请求结束。
  schedule_timer_task();

  // 持定时器锁进入缓存锁，关闭路径分段取锁以免顺序反转。
  std::unique_lock locker(m_lock);
  // 每轮把全部缓存键并入待写集合，保留此前登记的删除项。
  for (auto& pair : m_global_image_status) {
    m_update_global_image_ids.insert(pair.first);
  }

  // 将锁连同本轮调度决定交给批次入口。
  queue_update_task(std::move(locker));
}

// 在持锁状态下决定合并到当前任务还是留给下一批。
template <typename I>
void MirrorStatusUpdater<I>::queue_update_task(
  std::unique_lock<ceph::mutex> locker) {
  // 关闭后禁止启动新批次，待写集合不会在此强制刷出。
  if (!m_initialized) {
    return;
  }

  // 已经排队但尚未取批时，新编号自然并入当前任务。
  if (m_update_in_progress) {
    // 已经取批时只能追加一次后续调度请求。
    if (m_update_in_flight) {
      dout(10) << "deferring update due to in-flight ops" << dendl;
      // 多次请求共用一个标志，具体编号仍保存在待写集合。
      m_update_requested = true;
    }
    return;
  }

  // 排队前先占用批次，避免其他线程同时提交第二个任务。
  m_update_in_progress = true;
  ceph_assert(!m_update_in_flight);
  ceph_assert(!m_update_requested);
  // 状态已发布，入队时无需继续占用缓存锁。
  locker.unlock();

  dout(10) << dendl;
  auto ctx = create_context_callback<
    MirrorStatusUpdater<I>,
    &MirrorStatusUpdater<I>::update_task>(this);
  // 队列稍后调用取批函数，此前仍可合并新值。
  m_threads->work_queue->queue(ctx);
}

// 锁内截取一致的状态，锁外拆分并异步写入对象。
template <typename I>
void MirrorStatusUpdater<I>::update_task(int r) {
  dout(10) << dendl;

  // 取批和设置在途标志不能与删除检查交错。
  std::unique_lock locker(m_lock);
  ceph_assert(m_update_in_progress);
  ceph_assert(!m_update_in_flight);
  // 从此处起，新调度请求留给下一批。
  m_update_in_flight = true;

  // 交换集合腾出待写位置，同时保留本批编号供删除路径检查。
  std::swap(m_updating_global_image_ids, m_update_global_image_ids);
  // 复制编号和值，使锁外构造请求不会读到后续修改。
  auto updating_global_image_ids = m_updating_global_image_ids;
  auto global_image_status = m_global_image_status;
  // 释放缓存锁后再组装并提交各子请求。
  locker.unlock();

  // 所有子请求共用一次批次收尾。
  Context* ctx = create_context_callback<
    MirrorStatusUpdater<I>,
    &MirrorStatusUpdater<I>::handle_update_task>(this);
  // 空批也要清除运行标志并唤醒等待者。
  if (updating_global_image_ids.empty()) {
    ctx->complete(0);
    return;
  }

  // 汇合多个对象操作的完成结果，避免首个返回就结束整批。
  auto gather = new C_Gather(g_ceph_context, ctx);

  auto it = updating_global_image_ids.begin();
  // 每轮外层循环构造一个独立请求，共用迭代器继续处理剩余编号。
  while (it != updating_global_image_ids.end()) {
    librados::ObjectWriteOperation op;
    uint32_t op_count = 0;

    // 每个请求按镜像计数，到达上限就提交当前组。
    while (it != updating_global_image_ids.end() &&
           op_count < MAX_UPDATES_PER_OP) {
      auto& global_image_id = *it;
      ++it;

      // 以取批时的值决定操作类型，删除后重新设置可能变回写入。
      auto status_it = global_image_status.find(global_image_id);
      // 只有待写编号而没有状态值时构造删除操作。
      if (status_it == global_image_status.end()) {
        librbd::cls_client::mirror_image_status_remove(&op, global_image_id);
        // 删除同样占用一条配额，随后跳过设置路径。
        ++op_count;
        continue;
      }

      // 在副本中填入站点身份，本地写空串，远端写本地镜像站点编号。
      status_it->second.mirror_uuid = m_local_mirror_uuid;
      // 这里只发布站点状态，日志提交位置和快照复制进度另有记录。
      librbd::cls_client::mirror_image_status_set(&op, global_image_id,
                                                  status_it->second);
      ++op_count;
    }

    // 每个对象写对应一个汇合子回调。
    auto aio_comp = create_rados_callback(gather->new_sub());
    // 提交到目标命名空间的镜像元数据对象，返回零只确认已受理。
    int r = m_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op);
    ceph_assert(r == 0);
    // 放掉提交方引用，实际执行结果仍送到汇合回调。
    aio_comp->release();
  }

  // 登记完全部子请求才允许触发最终完成，即使某些请求已提前返回。
  gather->activate();
}

// 批次完成后先恢复可调度状态，再在锁外唤醒等待者。
template <typename I>
void MirrorStatusUpdater<I>::handle_update_task(int r) {
  dout(10) << dendl;
  // 写失败只记录错误，缓存中的值可再刷新，失败删除不会自动补回。
  if (r < 0) {
    derr << "failed to update mirror image statuses: " << cpp_strerror(r)
         << dendl;
  }

  // 在缓存锁内一次性取走本批等待者并重置批次状态。
  std::unique_lock locker(m_lock);

  Contexts on_finish_ctxs;
  // 后续登记的等待者留给下一批，避免与当前遍历交错。
  std::swap(on_finish_ctxs, m_update_on_finish_ctxs);

  ceph_assert(m_update_in_progress);
  // 同时结束排队占用和取批后的在途状态。
  m_update_in_progress = false;

  ceph_assert(m_update_in_flight);
  m_update_in_flight = false;

  // 清除本批编号，下一轮交换时待写集合才能重新置空。
  m_updating_global_image_ids.clear();

  // 取批期间有新请求时优先安排下一轮。
  if (m_update_requested) {
    // 消费请求标志，再由统一入口检查是否已经关闭。
    m_update_requested = false;
    queue_update_task(std::move(locker));
  } else {
    // 无后续调度接管锁时显式解锁，允许删除回调重新进入。
    locker.unlock();
  }

  // 逐个通知本批已结束，写入错误不经这些等待者传播。
  for (auto on_finish : on_finish_ctxs) {
    on_finish->complete(0);
  }
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::MirrorStatusUpdater<librbd::ImageCtx>;
