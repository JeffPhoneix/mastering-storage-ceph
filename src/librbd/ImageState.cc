// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/ImageState.h"
#include "include/rbd/librbd.hpp"
#include "common/dout.h"
#include "common/errno.h"
#include "common/Cond.h"
#include "common/WorkQueue.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/TaskFinisher.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/image/CloseRequest.h"
#include "librbd/image/OpenRequest.h"
#include "librbd/image/RefreshRequest.h"
#include "librbd/image/SetSnapRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ImageState: " << this << " "

namespace librbd {

using util::create_async_context_callback;
using util::create_context_callback;

// 将本地更新通知串行投递，按句柄跟踪已经排队的调用。
class ImageUpdateWatchers {
public:

  // 绑定共享线程池所在的进程上下文，首次注册时再建队列。
  explicit ImageUpdateWatchers(CephContext *cct) : m_cct(cct),
    m_lock(ceph::make_mutex(util::unique_lock_name("librbd::ImageUpdateWatchers::m_lock", this))) {
  }

  // 析构前注册、在途通知及延迟完成项都应清空。
  ~ImageUpdateWatchers() {
    ceph_assert(m_watchers.empty());
    ceph_assert(m_in_flight.empty());
    ceph_assert(m_pending_unregister.empty());
    ceph_assert(m_on_shut_down_finish == nullptr);

    // 等工作队列彻底退出后才释放队列对象。
    destroy_work_queue();
  }

  // 等待此前的更新通知执行完毕，不涉及镜像数据刷盘。
  void flush(Context *on_finish) {
    ldout(m_cct, 20) << "ImageUpdateWatchers::" << __func__ << dendl;
    {
      // 在登记通知所用的同一把锁下确定等待位置。
      std::lock_guard locker{m_lock};
      // 尚有通知时把完成标记排在它们后面。
      if (!m_in_flight.empty()) {
	Context *ctx = new LambdaContext(
	  [this, on_finish](int r) {
	    ldout(m_cct, 20) << "ImageUpdateWatchers::" << __func__
	                     << ": completing flush" << dendl;
	    on_finish->complete(r);
	  });
	// 单工作线程会在前面的监听者返回后执行标记。
	m_work_queue->queue(ctx, 0);
	return;
      }
    }
    ldout(m_cct, 20) << "ImageUpdateWatchers::" << __func__
		     << ": completing flush" << dendl;
    // 没有在途项时在锁外直接返回成功。
    on_finish->complete(0);
  }

  // 停止向已有监听者派发，并等待先前投递的工作。
  void shut_down(Context *on_finish) {
    ldout(m_cct, 20) << "ImageUpdateWatchers::" << __func__ << dendl;
    // 已创建队列时把最终通知也放回该队列，排在已有刷新标记之后。
    if (m_work_queue != nullptr) {
      // ensure all pending flush() callbacks execute before completing
      on_finish = create_async_context_callback(m_work_queue, on_finish);
    }
    {
      // 在同一临界区清空注册并检查剩余通知，避免漏掉最后一次返回。
      std::lock_guard locker{m_lock};
      ceph_assert(m_on_shut_down_finish == nullptr);
      m_watchers.clear();
      // 仍有调用时由最后一个通知取走关闭回调。
      if (!m_in_flight.empty()) {
	m_on_shut_down_finish = on_finish;
	return;
      }
    }
    // 无需等待时触发完成，包装过的回调仍会排队。
    on_finish->complete(0);
  }

  // 将外部监听者绑定到本实例分配的句柄。
  void register_watcher(UpdateWatchCtx *watcher, uint64_t *handle) {
    ldout(m_cct, 20) << "ImageUpdateWatchers::" << __func__ << ": watcher="
                     << watcher << dendl;

    // 注册与通知遍历互斥，不能在关闭等待期间插入新监听者。
    std::lock_guard locker{m_lock};
    ceph_assert(m_on_shut_down_finish == nullptr);

    // 首次注册才需要分配通知队列。
    create_work_queue();

    // 在锁内分配递增句柄并发布对应指针。
    *handle = m_next_handle++;
    m_watchers.insert(std::make_pair(*handle, watcher));
  }

  // 删除注册后，已排队的调用仍可能持有监听者指针。
  void unregister_watcher(uint64_t handle, Context *on_finish) {
    ldout(m_cct, 20) << "ImageUpdateWatchers::" << __func__ << ": handle="
		     << handle << dendl;
    int r = 0;
    {
      // 将句柄查找、在途检查和删除串行化，阻止通知插入间隙。
      std::lock_guard locker{m_lock};
      auto it = m_watchers.find(handle);
      // 未找到句柄时向调用者报告不存在。
      if (it == m_watchers.end()) {
	r = -ENOENT;
      } else {
	// 只等待这个句柄的通知，其他监听者不阻塞注销。
	if (m_in_flight.find(handle) != m_in_flight.end()) {
	  ceph_assert(m_pending_unregister.find(handle) == m_pending_unregister.end());
	  // 把完成权转给该句柄最后一次返回的通知。
	  m_pending_unregister[handle] = on_finish;
	  on_finish = nullptr;
	}
	// 立即从注册表移除，后续遍历不会再投递。
	m_watchers.erase(it);
      }
    }

    // 没有移交的回调在锁外收到成功或查找错误。
    if (on_finish) {
      ldout(m_cct, 20) << "ImageUpdateWatchers::" << __func__
		       << ": completing unregister" << dendl;
      on_finish->complete(r);
    }
  }

  // 为此刻仍注册的每个监听者各排一次通知。
  void notify() {
    ldout(m_cct, 20) << "ImageUpdateWatchers::" << __func__ << dendl;

    // 锁覆盖遍历和在途登记，注销不会漏看已选中的监听者。
    std::lock_guard locker{m_lock};
    for (auto it : m_watchers) {
      send_notify(it.first, it.second);
    }
  }

  // 在投递前登记一次调用，并把句柄带回完成路径。
  void send_notify(uint64_t handle, UpdateWatchCtx *watcher) {
    ceph_assert(ceph_mutex_is_locked(m_lock));

    ldout(m_cct, 20) << "ImageUpdateWatchers::" << __func__ << ": handle="
		     << handle << ", watcher=" << watcher << dendl;

    // 同一句柄可以累积多次通知，多重集合保留每一份。
    m_in_flight.insert(handle);

    Context *ctx = new LambdaContext(
      [this, handle, watcher](int r) {
	handle_notify(handle, watcher);
      });

    // 由专用队列调用外部监听者，避免在登记线程内重入。
    m_work_queue->queue(ctx, 0);
  }

  // 外部调用结束后分别检查单个注销和整体关闭的等待条件。
  void handle_notify(uint64_t handle, UpdateWatchCtx *watcher) {

    ldout(m_cct, 20) << "ImageUpdateWatchers::" << __func__ << ": handle="
		     << handle << ", watcher=" << watcher << dendl;

    // 在监听者锁外调用用户代码，此时在途记录仍保护其生命周期。
    watcher->handle_notify();

    Context *on_unregister_finish = nullptr;
    Context *on_shut_down_finish = nullptr;

    {
      // 再次持锁，检查调用期间是否有人申请注销或关闭。
      std::lock_guard locker{m_lock};

      auto in_flight_it = m_in_flight.find(handle);
      ceph_assert(in_flight_it != m_in_flight.end());
      // 仅删除本次对应的一个记录，保留同句柄其他通知。
      m_in_flight.erase(in_flight_it);

      // If there is no more in flight notifications for this watcher
      // and it is pending unregister, complete it now.
      // 当前句柄已无在途引用时才允许释放监听者。
      if (m_in_flight.find(handle) == m_in_flight.end()) {
	auto it = m_pending_unregister.find(handle);
	// 取出并删除待注销项，避免重复完成。
	if (it != m_pending_unregister.end()) {
	  on_unregister_finish = it->second;
	  m_pending_unregister.erase(it);
	}
      }

      // 全部通知退出后，所有延迟注销都应已取走。
      if (m_in_flight.empty()) {
	ceph_assert(m_pending_unregister.empty());
	// 只有最后退出的通知能取得关闭完成权。
	if (m_on_shut_down_finish != nullptr) {
	  std::swap(m_on_shut_down_finish, on_shut_down_finish);
	}
      }
    }

    // 锁外先通知单个监听者注销完毕。
    if (on_unregister_finish != nullptr) {
      ldout(m_cct, 20) << "ImageUpdateWatchers::" << __func__
		       << ": completing unregister" << dendl;
      on_unregister_finish->complete(0);
    }

    // 随后触发整体关闭，防止提前拆除通知资源。
    if (on_shut_down_finish != nullptr) {
      on_shut_down_finish->complete(0);
    }
  }

private:
  // 同一进程上下文下的更新队列共用单工作线程。
  class ThreadPoolSingleton : public ThreadPool {
  public:
    // 创建时即启动线程，队列标记依赖串行执行。
    explicit ThreadPoolSingleton(CephContext *cct)
      : ThreadPool(cct, "librbd::ImageUpdateWatchers::thread_pool", "tp_librbd",
		   1) {
      start();
    }
    // 单例析构时停止共享线程。
    ~ThreadPoolSingleton() override {
      stop();
    }
  };

  // 提供线程池单例与工作线程超时配置。
  CephContext *m_cct;
  // 保护注册表、在途多重集合和等待回调。
  ceph::mutex m_lock;
  // 按需创建的本地通知队列，线程池由进程上下文共享。
  ContextWQ *m_work_queue = nullptr;
  // 句柄对应调用者提供的监听者指针。
  std::map<uint64_t, UpdateWatchCtx*> m_watchers;
  // 下一次分配的句柄，从零开始。
  uint64_t m_next_handle = 0;
  // 每份尚未返回的通知都占一个元素。
  std::multiset<uint64_t> m_in_flight;
  // 按句柄保存延迟到最后一次通知后的注销回调。
  std::map<uint64_t, Context*> m_pending_unregister;
  // 非空表示关闭正在等所有通知返回。
  Context *m_on_shut_down_finish = nullptr;

  // 延迟分配每个镜像自己的通知队列。
  void create_work_queue() {
    // 后续注册直接复用已有队列。
    if (m_work_queue != nullptr) {
      return;
    }
    // 从进程上下文取得共享线程池，避免逐镜像创建线程。
    auto& thread_pool = m_cct->lookup_or_create_singleton_object<
      ThreadPoolSingleton>("librbd::ImageUpdateWatchers::thread_pool",
			   false, m_cct);
    // 以配置的操作线程超时时长创建队列。
    m_work_queue = new ContextWQ("librbd::ImageUpdateWatchers::work_queue",
                                 ceph::make_timespan(
                                   m_cct->_conf.get_val<uint64_t>("rbd_op_thread_timeout")),
                                 &thread_pool);
  }

  // 释放本镜像的队列，保留共享线程池。
  void destroy_work_queue() {
    // 从未注册监听者时没有队列需要清理。
    if (m_work_queue == nullptr) {
      return;
    }
    // 等队列中已投递的任务退出再销毁。
    m_work_queue->drain();
    delete m_work_queue;
  }
};

// 将暂停请求与恢复通知配对，区分投递返回和监听者真正静默。
class QuiesceWatchers {
public:
  // 借用镜像的异步工作队列执行监听者调用。
  explicit QuiesceWatchers(CephContext *cct, asio::ContextWQ* work_queue)
    : m_cct(cct),
      m_work_queue(work_queue),
      m_lock(ceph::make_mutex(util::unique_lock_name(
        "librbd::QuiesceWatchers::m_lock", this))) {
  }

  // 销毁时不应还有等待注销或通知结果的调用者。
  ~QuiesceWatchers() {
    ceph_assert(m_pending_unregister.empty());
    ceph_assert(m_on_notify == nullptr);
  }

  // 为静默和恢复共用的监听者分配句柄。
  void register_watcher(QuiesceWatchCtx *watcher, uint64_t *handle) {
    ldout(m_cct, 20) << "QuiesceWatchers::" << __func__ << ": watcher="
                     << watcher << dendl;

    // 在通知遍历所用的锁下登记，确保本轮人数与遍历一致。
    std::lock_guard locker{m_lock};

    *handle = m_next_handle++;
    m_watchers[*handle] = watcher;
  }

  // 将监听者移出后续轮次，通知进行中则暂存注销回调。
  void unregister_watcher(uint64_t handle, Context *on_finish) {
    int r = 0;
    {
      // 与当前通知的建立和结束互斥，避免误判监听者已空闲。
      std::lock_guard locker{m_lock};
      auto it = m_watchers.find(handle);
      // 未注册或已删除的句柄返回不存在。
      if (it == m_watchers.end()) {
        r = -ENOENT;
      } else {
        // 当前有通知等待完成时，将注销交给恢复收尾路径。
        if (m_on_notify != nullptr) {
          ceph_assert(!m_pending_unregister.count(handle));
          m_pending_unregister[handle] = on_finish;
          on_finish = nullptr;
        }
        // 即刻停止后续投递，已捕获的指针仍可能被使用。
        m_watchers.erase(it);
      }
    }

    // 未延迟的结果在释放锁后返回。
    if (on_finish) {
      ldout(m_cct, 20) << "QuiesceWatchers::" << __func__
                       << ": completing unregister " << handle << dendl;
      on_finish->complete(r);
    }
  }

  // 同一时间只允许一轮静默占用监听者。
  void notify_quiesce(Context *on_finish) {
    std::lock_guard locker{m_lock};
    // 上一轮尚未恢复时按到达顺序保存新请求。
    if (m_blocked) {
      ldout(m_cct, 20) << "QuiesceWatchers::" << __func__ << ": queue" << dendl;
      m_pending_notify.push_back(on_finish);
      return;
    }

    // 空闲时直接在锁内建立本轮通知。
    notify(QUIESCE, on_finish);
  }

  // 发起与当前静默配对的恢复事件。
  void notify_unquiesce(Context *on_finish) {
    std::lock_guard locker{m_lock};

    // 由统一入口创建恢复通知的汇总回调。
    notify(UNQUIESCE, on_finish);
  }

  // 汇总监听者显式提交的静默结果。
  void quiesce_complete(uint64_t handle, int r) {
    Context *on_notify = nullptr;
    {
      // 锁内检查有活动轮次且尚有欠缺的应答。
      std::lock_guard locker{m_lock};
      ceph_assert(m_on_notify != nullptr);
      ceph_assert(m_handle_quiesce_cnt > 0);

      // 计数按应答次数扣减，调用者必须保证每个监听者只应答一次。
      m_handle_quiesce_cnt--;

      // 失败句柄用于跳过恢复，多次失败时保留最后收到的负值。
      if (r < 0) {
        ldout(m_cct, 10) << "QuiesceWatchers::" << __func__ << ": watcher "
                         << handle << " failed" << dendl;
        m_failed_watchers.insert(handle);
        m_ret_val = r;
      }

      // 即使已有错误也等其余应答到齐。
      if (m_handle_quiesce_cnt > 0) {
        return;
      }

      // 最后一个应答取走总回调和整轮结果。
      std::swap(on_notify, m_on_notify);
      r = m_ret_val;
    }

    // 锁外通知请求方，允许其随后发起恢复。
    on_notify->complete(r);
  }

private:
  // 区分需要显式确认的静默和只等调用返回的恢复。
  enum EventType {QUIESCE, UNQUIESCE};

  // 为通知汇总对象提供进程上下文。
  CephContext *m_cct;
  // 借用异步队列投递外部调用与恢复收尾。
  asio::ContextWQ *m_work_queue;

  // 保护当前轮次、应答计数和待处理队列。
  ceph::mutex m_lock;
  // 句柄索引当前仍接收通知的监听者。
  std::map<uint64_t, QuiesceWatchCtx*> m_watchers;
  // 递增分配静默监听句柄。
  uint64_t m_next_handle = 0;
  // 当前事件的总回调，静默和恢复分别取得完成权。
  Context *m_on_notify = nullptr;
  // 上一轮恢复之前到达的静默请求。
  std::list<Context *> m_pending_notify;
  // 等待恢复收尾的注销回调，按句柄保存。
  std::map<uint64_t, Context*> m_pending_unregister;
  // 本轮还需收到的显式静默应答数。
  uint64_t m_handle_quiesce_cnt = 0;
  // 记录静默失败者，恢复分发时据此过滤。
  std::set<uint64_t> m_failed_watchers;
  // 从开始静默到恢复收尾期间阻止下一轮开始。
  bool m_blocked = false;
  // 本轮最后一次失败的错误码，无失败时为零。
  int m_ret_val = 0;

  // 持锁确定本轮参与者并建立对应事件的完成条件。
  void notify(EventType event_type, Context *on_finish) {
    ceph_assert(ceph_mutex_is_locked(m_lock));

    // 无监听者时只排入成功回调，直接跳过轮次状态变更。
    if (m_watchers.empty()) {
      m_work_queue->queue(on_finish);
      return;
    }

    ldout(m_cct, 20) << "QuiesceWatchers::" << __func__ << " event: "
                     << event_type << dendl;

    Context *ctx = nullptr;
    // 静默必须从未阻塞且没有遗留应答的状态开始。
    if (event_type == QUIESCE) {
      ceph_assert(!m_blocked);
      ceph_assert(m_handle_quiesce_cnt == 0);

      // 在派发前封住下一轮入口，并按当前注册数初始化应答计数。
      m_blocked = true;
      m_handle_quiesce_cnt = m_watchers.size();
      // 清除上一轮的失败集合和汇总结果。
      m_failed_watchers.clear();
      m_ret_val = 0;
    } else {
      // 恢复要求此前已有静默轮次。
      ceph_assert(event_type == UNQUIESCE);
      ceph_assert(m_blocked);

      // 将所有恢复调用返回后的收尾转回工作队列。
      ctx = create_async_context_callback(
        m_work_queue, create_context_callback<
          QuiesceWatchers, &QuiesceWatchers::handle_notify_unquiesce>(this));
    }
    // 汇总子调用的返回，静默阶段的业务结果另由显式应答确定。
    auto gather_ctx = new C_Gather(m_cct, ctx);

    ceph_assert(m_on_notify == nullptr);

    // 发布总回调后才允许监听者开始应答。
    m_on_notify = on_finish;

    // 每个已注册句柄分得一个汇总子回调。
    for (auto &[handle, watcher] : m_watchers) {
      send_notify(handle, watcher, event_type, gather_ctx->new_sub());
    }

    // 全部子项登记后激活汇总，防止提前结束。
    gather_ctx->activate();
  }

  // 将事件及监听者指针捕获到异步调用中。
  void send_notify(uint64_t handle, QuiesceWatchCtx *watcher,
                   EventType event_type, Context *on_finish) {
    auto ctx = new LambdaContext(
      [this, handle, watcher, event_type, on_finish](int) {
        ldout(m_cct, 20) << "QuiesceWatchers::" << __func__ << ": handle="
                         << handle << ", event_type=" << event_type << dendl;
        switch (event_type) {
        case QUIESCE:
          // 只请求监听者暂停，真正完成要另报 quiesce_complete。
          watcher->handle_quiesce();
          break;
        case UNQUIESCE:
          {
            // 在锁内读取静默应答留下的失败集合。
            std::lock_guard locker{m_lock};

            // 静默失败者不执行恢复，但仍需结束汇总子项。
            if (m_failed_watchers.count(handle)) {
              ldout(m_cct, 20) << "QuiesceWatchers::" << __func__
                               << ": skip for failed watcher" << dendl;
              break;
            }
          }
          // 释放内部锁后才执行外部恢复逻辑。
          watcher->handle_unquiesce();
          break;
        default:
          ceph_abort_msgf("invalid event_type %d", event_type);
        }

        // 这里确认调用已返回或被跳过，不替代静默应答。
        on_finish->complete(0);
      });

    // 用工作队列把实际调用移出注册表临界区。
    m_work_queue->queue(ctx);
  }

  // 所有恢复子项返回后，处理延迟注销并放行下一轮。
  void handle_notify_unquiesce(int r) {
    ldout(m_cct, 20) << "QuiesceWatchers::" << __func__ << ": r=" << r
                     << dendl;

    // 每个子调用均以零结束，静默错误另行汇总。
    ceph_assert(r == 0);

    std::unique_lock locker{m_lock};

    // 先移出待注销表，再解锁逐个回调，允许外部代码重新注册。
    if (!m_pending_unregister.empty()) {
      std::map<uint64_t, Context*> pending_unregister;
      std::swap(pending_unregister, m_pending_unregister);
      locker.unlock();
      for (auto &it : pending_unregister) {
        ldout(m_cct, 20) << "QuiesceWatchers::" << __func__
                         << ": completing unregister " << it.first << dendl;
        it.second->complete(0);
      }
      // 重取锁后再检查回调期间到来的新请求。
      locker.lock();
    }

    Context *on_notify = nullptr;
    // 保存本轮回调，下一轮会复用同一成员。
    std::swap(on_notify, m_on_notify);

    ceph_assert(m_blocked);
    // 解除本轮阻塞，允许重新建立应答计数。
    m_blocked = false;

    // 只取队首的一轮，其余继续等待后续恢复。
    if (!m_pending_notify.empty()) {
      auto on_finish = m_pending_notify.front();
      m_pending_notify.pop_front();
      // 持锁启动下一轮，避免新到请求越过等待者。
      notify(QUIESCE, on_finish);
    }

    // 解锁后向原请求方确认恢复结束。
    locker.unlock();
    on_notify->complete(0);
  }
};

// 初始化未打开状态和两个相同的刷新序号，分开管理更新与静默通知。
template <typename I>
ImageState<I>::ImageState(I *image_ctx)
  : m_image_ctx(image_ctx), m_state(STATE_UNINITIALIZED),
    m_lock(ceph::make_mutex(util::unique_lock_name("librbd::ImageState::m_lock", this))),
    m_last_refresh(0), m_refresh_seq(0),
    m_update_watchers(new ImageUpdateWatchers(image_ctx->cct)),
    m_quiesce_watchers(new QuiesceWatchers(
      image_ctx->cct, image_ctx->asio_engine->get_work_queue())) {
}

// 只在没有活动镜像动作时拆除两组监听者。
template <typename I>
ImageState<I>::~ImageState() {
  ceph_assert(m_state == STATE_UNINITIALIZED || m_state == STATE_CLOSED);
  delete m_update_watchers;
  delete m_quiesce_watchers;
}

// 将异步打开转换为同步等待，返回实际打开结果。
template <typename I>
int ImageState<I>::open(uint64_t flags) {
  C_SaferCond ctx;
  open(flags, &ctx);

  // 等待时状态锁已释放，失败回调可能已删除镜像。
  int r = ctx.wait();
  return r;
}

// 为尚未初始化的镜像登记打开动作。
template <typename I>
void ImageState<I>::open(uint64_t flags, Context *on_finish) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 在状态锁内核对起点并保存传给打开请求的选项。
  m_lock.lock();
  ceph_assert(m_state == STATE_UNINITIALIZED);
  m_open_flags = flags;

  Action action(ACTION_TYPE_OPEN);
  // 记录入队时的通知序号，后续通知仍会独立递增。
  action.refresh_seq = m_refresh_seq;

  // 提交动作并交出状态锁，打开结果由完成路径分发。
  execute_action_unlock(action, on_finish);
}

// 同步等待关闭，返回后不能再访问所属镜像。
template <typename I>
int ImageState<I>::close() {
  C_SaferCond ctx;
  close(&ctx);

  // 仅使用栈上的等待对象取得销毁后的结果。
  int r = ctx.wait();
  return r;
}

// 在已有动作之后安排镜像关闭。
template <typename I>
void ImageState<I>::close(Context *on_finish) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 把重复关闭检查与入队放在同一把锁下。
  m_lock.lock();
  ceph_assert(!is_closed());

  Action action(ACTION_TYPE_CLOSE);
  action.refresh_seq = m_refresh_seq;
  // 若前面仍有动作，由它的完成路径继续推进关闭。
  execute_action_unlock(action, on_finish);
}

// 登记镜像元数据可能已经变化。
template <typename I>
void ImageState<I>::handle_update_notification() {
  std::lock_guard locker{m_lock};
  // 先推进序号，即使不转发通知也保留变更痕迹。
  ++m_refresh_seq;

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << ": refresh_seq = " << m_refresh_seq << ", "
		 << "last_refresh = " << m_last_refresh << dendl;

  // 未开放使用或正拆除的镜像不通知本地监听者。
  switch (m_state) {
  case STATE_UNINITIALIZED:
  case STATE_CLOSED:
  case STATE_OPENING:
  case STATE_CLOSING:
    ldout(cct, 5) << "dropping update notification to watchers" << dendl;
    return;
  default:
    break;
  }

  // 可用期间异步投递更新，实际刷新由使用方按需触发。
  m_update_watchers->notify();
}

// 为读写分发等调用方判断是否需要等待刷新。
template <typename I>
bool ImageState<I>::is_refresh_required() const {
  // 在同一把锁下比较变更序号并查找可匹配的排队项。
  std::lock_guard locker{m_lock};
  // 序号落后或找到匹配的刷新时，镜像刷新分发层可暂缓请求并交出续调回调。
  return (m_last_refresh != m_refresh_seq || find_pending_refresh() != nullptr);
}

// 用条件变量等待显式刷新结束。
template <typename I>
int ImageState<I>::refresh() {
  C_SaferCond refresh_ctx;
  // 即便没有序号差异也进入异步刷新入口。
  refresh(&refresh_ctx);
  return refresh_ctx.wait();
}

// 提交以当前变更序号为目标的刷新动作。
template <typename I>
void ImageState<I>::refresh(Context *on_finish) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 持锁检查关闭边界，避免在关闭动作之后排入刷新。
  m_lock.lock();
  if (is_closed()) {
    // 释放状态锁后向调用者报告镜像已停止服务。
    m_lock.unlock();
    on_finish->complete(-ESHUTDOWN);
    return;
  }

  Action action(ACTION_TYPE_REFRESH);
  // 固定本次目标，不能把执行期间才到达的通知一起消掉。
  action.refresh_seq = m_refresh_seq;
  // 相同目标可共用队列项，由同一结果唤醒。
  execute_action_unlock(action, on_finish);
}

// 按已有动作、序号差异和关闭状态决定是否同步等待刷新。
template <typename I>
int ImageState<I>::refresh_if_required() {
  C_SaferCond ctx;
  {
    // 锁内取得通知序号并查队列，避免检查与入队之间漏掉变化。
    m_lock.lock();
    Action action(ACTION_TYPE_REFRESH);
    action.refresh_seq = m_refresh_seq;

    auto refresh_action = find_pending_refresh();
    // 找到匹配项就沿用它的序号，使等待者并入该项。
    if (refresh_action != nullptr) {
      // if a refresh is in-flight, delay until it is finished
      action = *refresh_action;
    } else if (m_last_refresh == m_refresh_seq) {
      // 未匹配到动作且序号已追平时无需等待。
      m_lock.unlock();
      return 0;
    } else if (is_closed()) {
      // 仍需刷新但已进入关闭边界，无法再安排新请求。
      m_lock.unlock();
      return -ESHUTDOWN;
    }

    // 交给统一入队逻辑再次按完整动作比较。
    execute_action_unlock(action, &ctx);
  }

  // 状态锁已交出，完成线程可以出队并唤醒等待者。
  return ctx.wait();
}

// 从队尾查找与临时刷新动作相等的项。
template <typename I>
const typename ImageState<I>::Action *
ImageState<I>::find_pending_refresh() const {
  // 返回的是队列内部地址，调用者须在持锁期间使用。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 逆向扫描使后入队的匹配项优先。
  auto it = std::find_if(m_actions_contexts.rbegin(),
                         m_actions_contexts.rend(),
                         [](const ActionContexts& action_contexts) {
      // 枚举隐式构造序号为零的动作，因此这里匹配不到非零序号的刷新。
      return (action_contexts.first == ACTION_TYPE_REFRESH);
    });
  // 命中后返回原动作，未命中则由调用者判断序号差异。
  if (it != m_actions_contexts.rend()) {
    return &it->first;
  }
  return nullptr;
}

// 将目标快照作为动作参数，与刷新和锁操作串行执行。
template <typename I>
void ImageState<I>::snap_set(uint64_t snap_id, Context *on_finish) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << ": snap_id=" << snap_id << dendl;

  Action action(ACTION_TYPE_SET_SNAP);
  // 头版本也通过同一入口传入特殊快照号。
  action.snap_id = snap_id;

  // 持锁入队，只有相同目标的切换才可合并。
  m_lock.lock();
  execute_action_unlock(action, on_finish);
}

// 为锁处理方预留一个不可合并的动作位置。
template <typename I>
void ImageState<I>::prepare_lock(Context *on_ready) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << dendl;

  m_lock.lock();
  // 已关闭或关闭已排队时，解锁后拒绝进入准备阶段。
  if (is_closed()) {
    m_lock.unlock();
    on_ready->complete(-ESHUTDOWN);
    return;
  }

  Action action(ACTION_TYPE_LOCK);
  // 就绪回调独立保存在动作中，不登记普通结束回调。
  action.on_ready = on_ready;
  execute_action_unlock(action, nullptr);
}

// 由外部锁处理流程交还执行权。
template <typename I>
void ImageState<I>::handle_prepare_lock_complete() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << __func__ << dendl;

  m_lock.lock();
  // 当前没有锁准备动作时忽略通知，不能误弹其他队首。
  if (m_state != STATE_PREPARING_LOCK) {
    m_lock.unlock();
    return;
  }

  // 回到打开状态并允许后续动作运行。
  complete_action_unlock(STATE_OPEN, 0);
}

// 注册镜像元数据更新通知并把分配的句柄返回调用者。
template <typename I>
int ImageState<I>::register_update_watcher(UpdateWatchCtx *watcher,
					 uint64_t *handle) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 由监听者集合自行加锁，无需占用生命周期动作队列。
  m_update_watchers->register_watcher(watcher, handle);

  ldout(cct, 20) << __func__ << ": handle=" << *handle << dendl;
  return 0;
}

// 异步注销更新监听者，允许已有通知先返回。
template <typename I>
void ImageState<I>::unregister_update_watcher(uint64_t handle,
                                              Context *on_finish) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << ": handle=" << handle << dendl;

  // 完成时机由该句柄的在途记录决定。
  m_update_watchers->unregister_watcher(handle, on_finish);
}

// 将异步注销转换为同步等待。
template <typename I>
int ImageState<I>::unregister_update_watcher(uint64_t handle) {
  C_SaferCond ctx;
  unregister_update_watcher(handle, &ctx);
  // 返回注销结果后调用者可据此判断句柄是否存在。
  return ctx.wait();
}

// 为此前的监听者通知设置完成标记。
template <typename I>
void ImageState<I>::flush_update_watchers(Context *on_finish) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 等待范围只覆盖更新队列中的通知。
  m_update_watchers->flush(on_finish);
}

// 关闭镜像时停止新的本地更新投递。
template <typename I>
void ImageState<I>::shut_down_update_watchers(Context *on_finish) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 由监听者集合排空在途通知后再完成。
  m_update_watchers->shut_down(on_finish);
}

// 判断当前是否必须由已有动作的完成路径继续推进。
template <typename I>
bool ImageState<I>::is_transition_state() const {
  switch (m_state) {
  // 三个稳定状态本身都不占用执行位置。
  case STATE_UNINITIALIZED:
  case STATE_OPEN:
  case STATE_CLOSED:
    return false;
  // 其余状态都代表队首尚未结束。
  case STATE_OPENING:
  case STATE_CLOSING:
  case STATE_REFRESHING:
  case STATE_SETTING_SNAP:
  case STATE_PREPARING_LOCK:
    break;
  }
  return true;
}

// 将排在队尾的关闭也视为拒绝新操作的边界。
template <typename I>
bool ImageState<I>::is_closed() const {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 同时读取已发布状态与队尾，覆盖关闭尚未启动的窗口。
  return ((m_state == STATE_CLOSED) ||
          (!m_actions_contexts.empty() &&
           m_actions_contexts.back().first.action_type == ACTION_TYPE_CLOSE));
}

// 在执行中和等待中的动作里寻找可共享结果的项。
template <typename I>
void ImageState<I>::append_context(const Action &action, Context *context) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  ActionContexts *action_contexts = nullptr;
  // 按队列顺序选择第一个相等动作，包含当前队首。
  for (auto &action_ctxs : m_actions_contexts) {
    if (action == action_ctxs.first) {
      action_contexts = &action_ctxs;
      break;
    }
  }

  // 没有匹配项才在队尾新建等待列表。
  if (action_contexts == nullptr) {
    m_actions_contexts.push_back({action, {}});
    action_contexts = &m_actions_contexts.back();
  }

  // 锁准备使用单独的就绪回调，无需加入普通完成列表。
  if (context != nullptr) {
    action_contexts->second.push_back(context);
  }
}

// 在锁内选取队首，由具体发送入口设置过渡状态并释放锁。
template <typename I>
void ImageState<I>::execute_next_action_unlock() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_actions_contexts.empty());
  // 队首先保留在队列中，执行期间其他请求仍可附加等待者。
  switch (m_actions_contexts.front().first.action_type) {
  case ACTION_TYPE_OPEN:
    // 打开时传递本次保存的选项。
    send_open_unlock();
    return;
  case ACTION_TYPE_CLOSE:
    // 关闭请求接管资源拆除。
    send_close_unlock();
    return;
  case ACTION_TYPE_REFRESH:
    // 刷新保留入队时的目标序号。
    send_refresh_unlock();
    return;
  case ACTION_TYPE_SET_SNAP:
    // 由切换请求安装目标快照视图。
    send_set_snap_unlock();
    return;
  case ACTION_TYPE_LOCK:
    // 通知锁处理方接手，等待其显式归还执行权。
    send_prepare_lock_unlock();
    return;
  }
  ceph_abort();
}

// 登记等待者，并决定由当前线程还是已有动作启动队首。
template <typename I>
void ImageState<I>::execute_action_unlock(const Action &action,
                                          Context *on_finish) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 先合并或排队，再检查是否有执行者。
  append_context(action, on_finish);
  // 空闲时立即派发队首，可能早于本次新加入的动作。
  if (!is_transition_state()) {
    execute_next_action_unlock();
  } else {
    // 已有动作运行时只释放锁，避免重复发送。
    m_lock.unlock();
  }
}

// 发布动作结果，终态交给独立线程回收，其他状态继续推进。
template <typename I>
void ImageState<I>::complete_action_unlock(State next_state, int r) {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_actions_contexts.empty());

  // 移走队首及其全部等待者，新到请求不能再附着到已完成动作。
  ActionContexts action_contexts(std::move(m_actions_contexts.front()));
  m_actions_contexts.pop_front();

  // 解锁前公布下一状态，让重入调用看到一致的队列和状态。
  m_state = next_state;
  m_lock.unlock();

  // 关闭无论成败都销毁上下文，打开失败也走相同路径。
  if (next_state == STATE_CLOSED ||
      (next_state == STATE_UNINITIALIZED && r < 0)) {
    // the ImageCtx must be deleted outside the scope of its callback threads
    // 将镜像指针和等待列表一起转移，销毁后不再引用状态机成员。
    auto ctx = new LambdaContext(
      [image_ctx=m_image_ctx, contexts=std::move(action_contexts.second)]
      (int r) {
        // 先释放镜像及其状态机，再逐个通知外部等待者。
        delete image_ctx;
        for (auto ctx : contexts) {
          ctx->complete(r);
        }
      });
    // 使用独立完成线程，避免在镜像自己的回调线程上拆除它。
    TaskFinisherSingleton::get_singleton(m_image_ctx->cct).queue(ctx, r);
  } else {
    // 非终态向共享该动作的每个调用方交付同一个结果。
    for (auto ctx : action_contexts.second) {
      // 回到打开状态后才可借用镜像队列异步转交结果。
      if (next_state == STATE_OPEN) {
        // we couldn't originally wrap the open callback w/ an async wrapper in
        // case the image failed to open
        ctx = create_async_context_callback(*m_image_ctx, ctx);
      }
      // 包装后的完成动作会先排队，不能假定调用者已经返回。
      ctx->complete(r);
    }

    // 锁外通知期间可能已有其他线程启动动作，重取锁后必须复查。
    m_lock.lock();
    // 仅当仍然空闲且队列非空时接续派发。
    if (!is_transition_state() && !m_actions_contexts.empty()) {
      execute_next_action_unlock();
    } else {
      m_lock.unlock();
    }
  }
}

// 从队首启动打开请求。
template <typename I>
void ImageState<I>::send_open_unlock() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 先标记打开中，避免等待元数据期间重复启动队首。
  m_state = STATE_OPENING;

  // 打开完成直接回到状态机，失败时不能依赖镜像队列存活。
  Context *ctx = create_context_callback<
    ImageState<I>, &ImageState<I>::handle_open>(this);
  // 把保存的打开选项交给镜像初始化流程。
  image::OpenRequest<I> *req = image::OpenRequest<I>::create(
    m_image_ctx, m_open_flags, ctx);

  // 解锁后发送，允许请求完成路径重新取得状态锁。
  m_lock.unlock();
  req->send();
}

// 打开结果决定是否保留镜像上下文。
template <typename I>
void ImageState<I>::handle_open(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  // 对象不存在只免去错误日志，仍按打开失败收尾。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to open image: " << cpp_strerror(r) << dendl;
  }

  // 持锁发布成功状态或进入未初始化的失败回收路径。
  m_lock.lock();
  complete_action_unlock(r < 0 ? STATE_UNINITIALIZED : STATE_OPEN, r);
}

// 将队首关闭动作交给镜像资源清理流程。
template <typename I>
void ImageState<I>::send_close_unlock() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 先进入关闭中，后续变更通知不再转发。
  m_state = STATE_CLOSING;

  // 将关闭结果接回统一终态处理。
  Context *ctx = create_context_callback<
    ImageState<I>, &ImageState<I>::handle_close>(this);
  image::CloseRequest<I> *req = image::CloseRequest<I>::create(
    m_image_ctx, ctx);

  // 锁外启动清理，避免在等待子系统时占用状态锁。
  m_lock.unlock();
  req->send();
}

// 结束关闭动作并保留清理错误。
template <typename I>
void ImageState<I>::handle_close(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  if (r < 0) {
    lderr(cct) << "error occurred while closing image: " << cpp_strerror(r)
               << dendl;
  }

  // 即使部分清理失败也进入关闭终态，不能继续使用镜像。
  m_lock.lock();
  complete_action_unlock(STATE_CLOSED, r);
}

// 发送一次常规元数据刷新。
template <typename I>
void ImageState<I>::send_refresh_unlock() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 保留刷新动作在队首，完成时仍需取其序号。
  m_state = STATE_REFRESHING;
  ceph_assert(!m_actions_contexts.empty());
  auto &action_context = m_actions_contexts.front().first;
  ceph_assert(action_context.action_type == ACTION_TYPE_REFRESH);

  // 通过异步包装将刷新结果转回镜像工作队列。
  Context *ctx = create_async_context_callback(
    *m_image_ctx, create_context_callback<
      ImageState<I>, &ImageState<I>::handle_refresh>(this));
  // 此次不处于获取独占锁阶段，也不要求跳过打开父镜像。
  image::RefreshRequest<I> *req = image::RefreshRequest<I>::create(
    *m_image_ctx, false, false, ctx);

  // 放开状态锁后读取元数据，允许新通知继续累积。
  m_lock.unlock();
  req->send();
}

// 依据刷新完成码决定是否推进本地序号。
template <typename I>
void ImageState<I>::handle_refresh(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  // 与变更通知串行核对当前队首，防止序号回退。
  m_lock.lock();
  ceph_assert(!m_actions_contexts.empty());

  ActionContexts &action_contexts(m_actions_contexts.front());
  ceph_assert(action_contexts.first.action_type == ACTION_TYPE_REFRESH);
  ceph_assert(m_last_refresh <= action_contexts.first.refresh_seq);

  // 刷新不完整时向本轮等待者返回成功，保留原序号供以后判断。
  if (r == -ERESTART) {
    ldout(cct, 5) << "incomplete refresh: not updating sequence" << dendl;
    r = 0;
  } else {
    // 其他结果包括普通错误也记录队首序号，更新的通知仍保留差异。
    m_last_refresh = action_contexts.first.refresh_seq;
  }

  // 结束本轮刷新，普通错误原样交给等待者，分发层据此决定是否继续。
  complete_action_unlock(STATE_OPEN, r);
}

// 从队首取目标版本，启动快照视图切换。
template <typename I>
void ImageState<I>::send_set_snap_unlock() {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 标记切换中，使后续刷新等待视图稳定。
  m_state = STATE_SETTING_SNAP;

  ceph_assert(!m_actions_contexts.empty());
  // 使用动作保存的版本，不能用当前读视图代替目标。
  ActionContexts &action_contexts(m_actions_contexts.front());
  ceph_assert(action_contexts.first.action_type == ACTION_TYPE_SET_SNAP);

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": "
                 << "snap_id=" << action_contexts.first.snap_id << dendl;

  // 把切换结果异步转交状态机。
  Context *ctx = create_async_context_callback(
    *m_image_ctx, create_context_callback<
      ImageState<I>, &ImageState<I>::handle_set_snap>(this));
  // 由切换请求协调父镜像和对象映射等版本资源。
  image::SetSnapRequest<I> *req = image::SetSnapRequest<I>::create(
    *m_image_ctx, action_contexts.first.snap_id, ctx);

  // 在状态锁外启动切换，允许后续动作入队。
  m_lock.unlock();
  req->send();
}

// 将版本切换错误与镜像关闭区分开。
template <typename I>
void ImageState<I>::handle_set_snap(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << " r=" << r << dendl;

  // 找不到快照时省略错误日志，结果仍交还调用者。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to set snapshot: " << cpp_strerror(r) << dendl;
  }

  // 无论切换成败都结束过渡状态，镜像保持打开。
  m_lock.lock();
  complete_action_unlock(STATE_OPEN, r);
}

// 在动作队列中为外部锁流程建立独占的准备阶段。
template <typename I>
void ImageState<I>::send_prepare_lock_unlock() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 标记后即使放开互斥锁也不会并行启动其他动作。
  m_state = STATE_PREPARING_LOCK;

  ceph_assert(!m_actions_contexts.empty());
  ActionContexts &action_contexts(m_actions_contexts.front());
  ceph_assert(action_contexts.first.action_type == ACTION_TYPE_LOCK);

  // 先保存就绪回调再解锁，外部处理方可能立即回调。
  Context *on_ready = action_contexts.first.on_ready;
  m_lock.unlock();

  // 空回调分支直接尝试结束动作，此处已解锁而完成入口要求持锁。
  if (on_ready == nullptr) {
    complete_action_unlock(STATE_OPEN, 0);
    return;
  }

  // wake up the lock handler now that its safe to proceed
  // 只通知可以开始，动作仍需等待锁流程显式结束。
  on_ready->complete(0);
}

// 向静默监听集合注册并返回后续应答所用的句柄。
template <typename I>
int ImageState<I>::register_quiesce_watcher(QuiesceWatchCtx *watcher,
                                                uint64_t *handle) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 由静默集合独立分配句柄，与更新监听句柄分开。
  m_quiesce_watchers->register_watcher(watcher, handle);

  ldout(cct, 20) << __func__ << ": handle=" << *handle << dendl;
  return 0;
}

// 同步等待静默监听者注销。
template <typename I>
int ImageState<I>::unregister_quiesce_watcher(uint64_t handle) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << ": handle=" << handle << dendl;

  C_SaferCond ctx;
  // 通知期间可能延迟完成，等待时不持有状态锁。
  m_quiesce_watchers->unregister_watcher(handle, &ctx);
  return ctx.wait();
}

// 请求开始静默，允许前一轮尚未恢复时排队。
template <typename I>
void ImageState<I>::notify_quiesce(Context *on_finish) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 将总回调交给应答计数路径。
  m_quiesce_watchers->notify_quiesce(on_finish);
}

// 通知监听者恢复，并等待恢复子调用退出。
template <typename I>
void ImageState<I>::notify_unquiesce(Context *on_finish) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 恢复收尾还会放行排队的下一轮静默。
  m_quiesce_watchers->notify_unquiesce(on_finish);
}

// 转发单个监听者对本轮静默的应答。
template <typename I>
void ImageState<I>::quiesce_complete(uint64_t handle, int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << ": handle=" << handle << " r=" << r << dendl;
  // 句柄用于记录失败者，结果参与本轮汇总。
  m_quiesce_watchers->quiesce_complete(handle, r);
}

} // namespace librbd

template class librbd::ImageState<librbd::ImageCtx>;
