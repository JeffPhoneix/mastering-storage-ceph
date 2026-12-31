// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/image_deleter/TrashWatcher.h"
#include "include/rbd_types.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/image_deleter/Types.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_deleter::TrashWatcher: " \
                           << this << " " << __func__ << ": "

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

namespace rbd {
namespace mirror {
namespace image_deleter {

namespace {

// 每页最多读取的条目数，满页必须继续查询才能确认结束。
const size_t MAX_RETURN = 1024;

} // anonymous namespace

// 基类负责接收回收站通知，本实例补充目录扫描和删除任务派发。
template <typename I>
TrashWatcher<I>::TrashWatcher(librados::IoCtx &io_ctx, Threads<I> *threads,
                              TrashListener& trash_listener)
  : librbd::TrashWatcher<I>(io_ctx, threads->work_queue),
    m_io_ctx(io_ctx), m_threads(threads), m_trash_listener(trash_listener),
    m_lock(ceph::make_mutex(librbd::util::unique_lock_name(
      "rbd::mirror::image_deleter::TrashWatcher", this))) {
}

// 把首次创建、注册和扫描视为同一轮初始化。
template <typename I>
void TrashWatcher<I>::init(Context *on_finish) {
  dout(5) << dendl;

  {
    // 锁内保存一次性回调并占用刷新状态，避免其他调度同时开始。
    std::lock_guard locker{m_lock};
    m_on_init_finish = on_finish;

    // 初始化要求尚无在途扫描，标志在首个异步提交前置位。
    ceph_assert(!m_trash_list_in_progress);
    m_trash_list_in_progress = true;
  }

  // 释放观察者锁后准备回收站对象。
  create_trash();
}

// 先阻止定时刷新，再等待在途工作并注销目录观察。
template <typename I>
void TrashWatcher<I>::shut_down(Context *on_finish) {
  dout(5) << dendl;

  {
    // 同时保护定时事件和关闭状态，防止取消与重新调度交错。
    std::scoped_lock locker{m_threads->timer_lock, m_lock};

    // 关闭只允许发起一次，置位后调度入口不再新增定时事件。
    ceph_assert(!m_shutting_down);
    m_shutting_down = true;
    // 仍挂在定时器上的刷新可以取消，已转入工作队列的任务另行等待。
    if (m_timer_ctx != nullptr) {
      m_threads->timer->cancel_event(m_timer_ctx);
      // 取消后清除事件指针，避免把旧事件当成待触发任务。
      m_timer_ctx = nullptr;
    }
  }

  // 把注销留到等待回调中，最终关闭回调继续向下传递。
  auto ctx = new LambdaContext([this, on_finish](int r) {
      unregister_watcher(on_finish);
    });
  // 不持定时器锁和观察者锁等待，让在途回调能正常收尾。
  m_async_op_tracker.wait_for_ops(ctx);
}

// 将实时新增事件送入与目录扫描共用的筛选流程。
template <typename I>
void TrashWatcher<I>::handle_image_added(const std::string &image_id,
                                         const cls::rbd::TrashImageSpec& spec) {
  dout(10) << "image_id=" << image_id << dendl;

  // 与分页回调使用同一把锁，串行提交条目给工作队列。
  std::lock_guard locker{m_lock};
  add_image(image_id, spec);
}

// 移除通知不主动撤销排队任务，删除请求会容忍条目已消失。
template <typename I>
void TrashWatcher<I>::handle_image_removed(const std::string &image_id) {
  // ignore removals -- the image deleter will ignore -ENOENTs
}

// 观察恢复后尝试补扫目录，覆盖断开期间可能漏掉的新增事件。
template <typename I>
void TrashWatcher<I>::handle_rewatch_complete(int r) {
  dout(5) << "r=" << r << dendl;

  // 客户端已被列入阻止名单时不在这里继续调度。
  if (r == -EBLOCKLISTED) {
    dout(0) << "detected client is blocklisted" << dendl;
    return;
  // 目录已消失时仍可通过下一轮创建步骤恢复。
  } else if (r == -ENOENT) {
    dout(5) << "trash directory deleted" << dendl;
  // 其余注册错误记录后也走延迟刷新。
  } else if (r < 0) {
    derr << "unexpected error re-registering trash directory watch: "
         << cpp_strerror(r) << dendl;
  }
  // 重新注册成功同样尝试在三十秒后刷新。
  schedule_trash_list(30);
}

// 非排他地创建回收站目录，使空池也有可观察的对象。
template <typename I>
void TrashWatcher<I>::create_trash() {
  dout(20) << dendl;
  {
    // 在锁内确认调用方已经占用本轮刷新状态。
    std::lock_guard locker{m_lock};
    ceph_assert(m_trash_list_in_progress);
  }

  librados::ObjectWriteOperation op;
  // 允许同名对象已存在，避免和其他创建者互斥。
  op.create(false);

  // 提交前登记创建操作，关闭流程会等待对应回调。
  m_async_op_tracker.start_op();
  auto aio_comp = create_rados_callback<
    TrashWatcher<I>, &TrashWatcher<I>::handle_create_trash>(this);
  // 异步创建目录对象，提交返回值只用于检查是否成功发出。
  int r = m_io_ctx.aio_operate(RBD_TRASH, aio_comp, &op);
  ceph_assert(r == 0);
  // 释放调用方持有的完成句柄引用，结果由回调接收。
  aio_comp->release();
}

// 根据创建结果决定注册、重试或以错误结束初始化。
template <typename I>
void TrashWatcher<I>::handle_create_trash(int r) {
  dout(20) << "r=" << r << dendl;
  {
    // 核验创建回调仍属于在途刷新。
    std::lock_guard locker{m_lock};
    ceph_assert(m_trash_list_in_progress);
  }

  Context* on_init_finish = nullptr;
  // 被阻止或池已不存在时结束本轮，不再安排创建重试。
  if (r == -EBLOCKLISTED || r == -ENOENT) {
    if (r == -EBLOCKLISTED) {
      dout(0) << "detected client is blocklisted" << dendl;
    } else {
      dout(0) << "detected pool no longer exists" << dendl;
    }

    // 锁内取走尚未完成的初始化回调，并释放刷新标志。
    std::lock_guard locker{m_lock};
    std::swap(on_init_finish, m_on_init_finish);
    m_trash_list_in_progress = false;
  // 对象已存在可继续注册，其余创建错误保留初始化回调等待重试。
  } else if (r < 0 && r != -EEXIST) {
    derr << "failed to create trash object: " << cpp_strerror(r) << dendl;
    {
      // 先在锁内结束本轮，否则调度入口会拒绝新定时事件。
      std::lock_guard locker{m_lock};
      m_trash_list_in_progress = false;
    }

    // 解锁后按三十秒间隔重新尝试创建。
    schedule_trash_list(30);
  } else {
    // 目录可用后先建立观察，再枚举已有条目。
    register_watcher();
  }

  // 下一阶段已登记或本轮已结束，此时归还创建操作计数。
  m_async_op_tracker.finish_op();
  // 只有取到初始化回调的终止路径才在锁外报告错误。
  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
  }
}

// 依据基类注册状态决定是否需要发起新的观察请求。
template <typename I>
void TrashWatcher<I>::register_watcher() {
  {
    // 确认注册属于当前刷新，避免另起一轮分页。
    std::lock_guard locker{m_lock};
    ceph_assert(m_trash_list_in_progress);
  }

  // if the watch registration is in-flight, let the watcher
  // handle the transition -- only (re-)register if it's not registered
  // 已注册或正在转换状态时由基类继续处理，当前直接从首页扫描。
  if (!this->is_unregistered()) {
    trash_list(true);
    return;
  }

  // first time registering or the watch failed
  dout(5) << dendl;
  // 为新注册单独记账，直至注册结果交给后续阶段。
  m_async_op_tracker.start_op();

  Context *ctx = create_context_callback<
    TrashWatcher, &TrashWatcher<I>::handle_register_watcher>(this);
  // 向基类提交注册，首次扫描要等回调成功。
  this->register_watch(ctx);
}

// 注册成功衔接首轮扫描，失败时释放刷新状态。
template <typename I>
void TrashWatcher<I>::handle_register_watcher(int r) {
  dout(5) << "r=" << r << dendl;

  {
    // 在观察者锁内更新标志，供稍后的重试调度检查。
    std::lock_guard locker{m_lock};
    ceph_assert(m_trash_list_in_progress);
    // 只有失败才在这里结束本轮，成功时分页继续占用标志。
    if (r < 0) {
      m_trash_list_in_progress = false;
    }
  }

  Context *on_init_finish = nullptr;
  // 注册成功后从头列举，覆盖注册之前已有的条目。
  if (r >= 0) {
    trash_list(true);
  // 被阻止时取走初始化回调，不再启动定时重试。
  } else if (r == -EBLOCKLISTED) {
    dout(0) << "detected client is blocklisted" << dendl;

    std::lock_guard locker{m_lock};
    std::swap(on_init_finish, m_on_init_finish);
  // 普通注册错误保留初始化回调，十秒后重新走创建和注册流程。
  } else {
    derr << "unexpected error registering trash directory watch: "
         << cpp_strerror(r) << dendl;
    schedule_trash_list(10);
  }

  // 先结束注册计数，再向可能释放观察者的调用方报告终止错误。
  m_async_op_tracker.finish_op();
  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
  }
}

// 注销期间继续跟踪基类操作并携带调用方的关闭回调。
template <typename I>
void TrashWatcher<I>::unregister_watcher(Context* on_finish) {
  dout(5) << dendl;

  // 登记注销操作，在基类回调内配对结束。
  m_async_op_tracker.start_op();
  Context *ctx = new LambdaContext([this, on_finish](int r) {
      handle_unregister_watcher(r, on_finish);
    });
  // 异步撤销目录观察，等待基类返回注销结果。
  this->unregister_watch(ctx);
}

// 注销完成后允许删除器释放此观察者。
template <typename I>
void TrashWatcher<I>::handle_unregister_watcher(int r, Context* on_finish) {
  dout(5) << "unregister_watcher: r=" << r << dendl;
  // 注销错误只记日志，关闭回调仍收到成功。
  if (r < 0) {
    derr << "error unregistering watcher for trash directory: "
         << cpp_strerror(r) << dendl;
  }
  // 先归还注销计数，调用完成回调后不再访问实例。
  m_async_op_tracker.finish_op();
  on_finish->complete(0);
}

// 整轮分页共用一次在途登记和一个按镜像标识排序的游标。
template <typename I>
void TrashWatcher<I>::trash_list(bool initial_request) {
  // 仅首页增加计数并清除上一轮游标，续页不能重置。
  if (initial_request) {
    m_async_op_tracker.start_op();
    m_last_image_id = "";
  }

  dout(5) << "last_image_id=" << m_last_image_id << dendl;

  {
    // 锁内确认当前分页仍占用刷新状态。
    std::lock_guard locker{m_lock};
    ceph_assert(m_trash_list_in_progress);
  }

  librados::ObjectReadOperation op;
  // 从上页最后一个标识之后读取，最多取一页条目。
  librbd::cls_client::trash_list_start(&op, m_last_image_id, MAX_RETURN);

  librados::AioCompletion *aio_comp = create_rados_callback<
    TrashWatcher<I>, &TrashWatcher<I>::handle_trash_list>(this);
  // 上页已经解码，清空缓冲区接收当前页。
  m_out_bl.clear();
  int r = m_io_ctx.aio_operate(RBD_TRASH, aio_comp, &op, &m_out_bl);
  // 提交成功即可释放调用方句柄引用，不能据此结束扫描。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 按页内条目数决定是否续读，末页或出错时结束整轮计数。
template <typename I>
void TrashWatcher<I>::handle_trash_list(int r) {
  dout(5) << "r=" << r << dendl;

  std::map<std::string, cls::rbd::TrashImageSpec> images;
  // 读取成功后解码为按本地镜像标识排序的映射。
  if (r >= 0) {
    auto bl_it = m_out_bl.cbegin();
    r = librbd::cls_client::trash_list_finish(&bl_it, &images);
  }

  Context *on_init_finish = nullptr;
  {
    // 锁内协调实时通知、刷新结束标志和初始化回调归属。
    std::lock_guard locker{m_lock};
    ceph_assert(m_trash_list_in_progress);
    // 读取和解码均成功才逐条派发，避免使用部分解码结果。
    if (r >= 0) {
      // 每个条目都要按来源筛选，分页仍按未筛选的总数判断。
      for (auto& image : images) {
        add_image(image.first, image.second);
      }
    // 列举时目录已不存在按空目录结束。
    } else if (r == -ENOENT) {
      r = 0;
    }

    // 被阻止时终止扫描并取走尚未完成的初始化回调。
    if (r == -EBLOCKLISTED) {
      dout(0) << "detected client is blocklisted during trash refresh" << dendl;
      m_trash_list_in_progress = false;
      std::swap(on_init_finish, m_on_init_finish);
    // 不足一页表示已到末尾，释放刷新状态并准备报告初始化完成。
    } else if (r >= 0 && images.size() < MAX_RETURN) {
      m_trash_list_in_progress = false;
      std::swap(on_init_finish, m_on_init_finish);
    // 其他失败只释放刷新状态，保留初始化回调供下一轮使用。
    } else if (r < 0) {
      m_trash_list_in_progress = false;
    }
  }

  // 恰好满页时即使已经读到最后一项也要再查一页。
  if (r >= 0 && images.size() == MAX_RETURN) {
    // 用本页最大标识推进游标，续页复用本轮计数。
    m_last_image_id = images.rbegin()->first;
    trash_list(false);
    return;
  // 普通读取或解码错误在十秒后从头重扫，已交付的条目可能再次出现。
  } else if (r < 0 && r != -EBLOCKLISTED) {
    derr << "failed to retrieve trash directory: " << cpp_strerror(r) << dendl;
    schedule_trash_list(10);
  }

  // 末页或错误才归还扫描计数，已经排队的条目各自单独记账。
  m_async_op_tracker.finish_op();
  // 在锁外完成初始化，不等待监听者实际执行删除。
  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
  }
}

// 把重复调度合并到已有事件，避免多个扫描同时操作分页游标。
template <typename I>
void TrashWatcher<I>::schedule_trash_list(double interval) {
  // 联合检查关闭状态、在途刷新和定时事件，防止与关闭取消交错。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};
  // 正在关闭、已有扫描或已有定时事件时均不再添加事件。
  if (m_shutting_down || m_trash_list_in_progress || m_timer_ctx != nullptr) {
    // 扫描期间首次遇到重复请求只置标志，此处没有另排定时任务。
    if (m_trash_list_in_progress && !m_deferred_trash_list) {
      dout(5) << "deferring refresh until in-flight refresh completes" << dendl;
      m_deferred_trash_list = true;
    }
    return;
  }

  dout(5) << dendl;
  // 按给定秒数延迟触发，并保存事件指针供关闭时取消。
  m_timer_ctx = m_threads->timer->add_event_after(
    interval,
    new LambdaContext([this](int r) {
	process_trash_list();
      }));
}

// 定时器到期后把刷新工作转交给普通工作队列。
template <typename I>
void TrashWatcher<I>::process_trash_list() {
  dout(5) << dendl;

  // 回调已持定时器锁，可安全清空已触发的事件指针。
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(m_timer_ctx != nullptr);
  m_timer_ctx = nullptr;

  {
    // 在观察者锁内标记扫描开始，覆盖工作队列尚未执行的时间窗口。
    std::lock_guard locker{m_lock};
    ceph_assert(!m_trash_list_in_progress);
    m_trash_list_in_progress = true;
  }

  // execute outside of the timer's lock
  // 入队前计入在途操作，防止关闭在任务开始前结束等待。
  m_async_op_tracker.start_op();
  Context *ctx = new LambdaContext([this](int r) {
      // 先让创建请求完成自身登记，再归还排队阶段的计数。
      create_trash();
      m_async_op_tracker.finish_op();
    });
  // 工作线程执行目录创建，定时器回调无需等待对象操作。
  m_threads->work_queue->queue(ctx, 0);
}

// 把镜像来源条目异步交给删除器，由删除器去重并按时间调度。
template <typename I>
void TrashWatcher<I>::add_image(const std::string& image_id,
                                const cls::rbd::TrashImageSpec& spec) {
  // 跳过其他来源的回收站条目，避免接管普通用户删除任务。
  if (spec.source != cls::rbd::TRASH_IMAGE_SOURCE_MIRRORING) {
    return;
  }

  // 调用者须持观察者锁，排队前读取该条目的绝对截止时间。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  auto& deferment_end_time = spec.deferment_end_time;
  dout(10) << "image_id=" << image_id << ", "
           << "deferment_end_time=" << deferment_end_time << dendl;

  // 为每次异步交付单独登记，关闭流程可等待监听者返回。
  m_async_op_tracker.start_op();
  // 按值捕获标识和时间，避免回调引用已经释放的页面或通知对象。
  auto ctx = new LambdaContext([this, image_id, deferment_end_time](int r) {
      // 转换为实时时钟时间点交给监听者，此处不等待延期届满。
      m_trash_listener.handle_trash_image(image_id,
					  deferment_end_time.to_real_time());
      // 监听者返回后才归还本次交付计数。
      m_async_op_tracker.finish_op();
    });
  // 通过工作队列派发，避免在当前持锁调用栈中直接进入删除器。
  m_threads->work_queue->queue(ctx, 0);
}

} // namespace image_deleter;
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_deleter::TrashWatcher<librbd::ImageCtx>;
