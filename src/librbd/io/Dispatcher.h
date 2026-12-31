// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_DISPATCHER_H
#define CEPH_LIBRBD_IO_DISPATCHER_H

#include "include/int_types.h"
#include "include/Context.h"
#include "common/ceph_mutex.h"
#include "common/dout.h"
#include "common/AsyncOpTracker.h"
#include "librbd/Utils.h"
#include "librbd/io/DispatcherInterface.h"
#include "librbd/io/Types.h"
#include <map>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::Dispatcher: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace io {

// 用有序注册表驱动逐层分派，允许处理层异步恢复同一请求。
template <typename ImageCtxT, typename DispatchInterfaceT>
class Dispatcher : public DispatchInterfaceT {
public:
  // 具体调度接口规定每层必须实现的操作。
  typedef typename DispatchInterfaceT::Dispatch Dispatch;
  // 层号既是注册键也是遍历游标。
  typedef typename DispatchInterfaceT::DispatchLayer DispatchLayer;
  // 规格对象携带跨回调保留的请求状态。
  typedef typename DispatchInterfaceT::DispatchSpec DispatchSpec;

  // 为当前镜像的这张注册表建立独立读写锁。
  Dispatcher(ImageCtxT* image_ctx)
    : m_image_ctx(image_ctx),
      m_lock(ceph::make_shared_mutex(
        librbd::util::unique_lock_name("librbd::io::Dispatcher::lock",
                                       this))) {
  }

  // 析构前应已摘下全部层，析构本身不启动异步关闭。
  virtual ~Dispatcher() {
    ceph_assert(m_dispatches.empty());
  }

  // 一次摘下全部层，再从最高层号开始串行关闭。
  void shut_down(Context* on_finish) override {
    auto cct = m_image_ctx->cct;
    ldout(cct, 5) << dendl;

    std::map<DispatchLayer, DispatchMeta> dispatches;
    {
      // 独占注册表，阻止发送方在交换期间取得新层指针。
      std::unique_lock locker{m_lock};
      // 将当前各层整体转交本地变量，后续遍历看不到这些层。
      std::swap(dispatches, m_dispatches);
    }

    // 按升序把每层清理包装到现有回调外侧，执行时顺序相反。
    for (auto it : dispatches) {
      // 每一层都先等正在调用该层的线程退出。
      shut_down_dispatch(it.second, &on_finish);
    }
    // 从最外层启动关闭链，空表时直接通知调用者。
    on_finish->complete(0);
  }

  // 每个层号只允许注册一个处理实例。
  void register_dispatch(Dispatch* dispatch) override {
    auto cct = m_image_ctx->cct;
    // 使用处理层自己声明的编号决定先后位置。
    auto type = dispatch->get_dispatch_layer();
    ldout(cct, 5) << "dispatch_layer=" << type << dendl;

    // 独占插入，避免发送方看到未配好跟踪器的记录。
    std::unique_lock locker{m_lock};

    // 为这一层单独统计已进入且尚未返回的调用。
    auto result = m_dispatches.insert(
      {type, {dispatch, new AsyncOpTracker()}});
    // 同层号冲突不会替换旧实现。
    ceph_assert(result.second);
  }

  // 检查层是否仍已注册，返回后没有为调用者保留该层。
  bool exists(DispatchLayer dispatch_layer) override {
    // 在独占锁内与注册和摘除串行化。
    std::unique_lock locker{m_lock};
    return m_dispatches.find(dispatch_layer) != m_dispatches.end();
  }

  // 停止向目标层派发新调用，再等待旧调用退出。
  void shut_down_dispatch(DispatchLayer dispatch_layer,
                          Context* on_finish) override {
    auto cct = m_image_ctx->cct;
    ldout(cct, 5) << "dispatch_layer=" << dispatch_layer << dendl;

    DispatchMeta dispatch_meta;
    {
      // 查找与摘除不可分开，否则并发关闭可能重复取得所有权。
      std::unique_lock locker{m_lock};
      auto it = m_dispatches.find(dispatch_layer);
      // 未注册时直接在锁内回报成功，未安装清理链。
      if (it == m_dispatches.end()) {
        on_finish->complete(0);
        return;
      }

      // 先保存实例和跟踪器，再移除可查找的入口。
      dispatch_meta = it->second;
      m_dispatches.erase(it);
    }

    // 离开写锁后包装等待、关闭与释放步骤。
    shut_down_dispatch(dispatch_meta, &on_finish);
    // 启动包装后的回调，实际清理可能异步结束。
    on_finish->complete(0);
  }

  // 从上次访问的层之后开始，直到某层接手或没有后继。
  void send(DispatchSpec* dispatch_spec) {
    auto cct = m_image_ctx->cct;
    ldout(cct, 20) << "dispatch_spec=" << dispatch_spec << dendl;

    auto dispatch_layer = dispatch_spec->dispatch_layer;

    // apply the IO request to all layers -- this method will be re-invoked
    // by the dispatch layer if continuing / restarting the IO
    // 每轮重新查表，避免跨层调用保留旧迭代器。
    while (true) {
      // 共享锁保护本轮查找及调用登记，摘除方需取得写锁。
      m_lock.lock_shared();
      // 以规格中最新的游标为准，重启路径可能已回退它。
      dispatch_layer = dispatch_spec->dispatch_layer;
      // 严格大于当前编号，自动略过未注册层。
      auto it = m_dispatches.upper_bound(dispatch_layer);
      // 所有剩余层都跳过时让内嵌上下文走终态。
      if (it == m_dispatches.end()) {
        // the request is complete if handled by all layers
        dispatch_spec->dispatch_result = DISPATCH_RESULT_COMPLETE;
        // 解锁后才能回调，因为完成链可能再次进入调度器。
        m_lock.unlock_shared();
        break;
      }

      auto& dispatch_meta = it->second;
      // 在锁内取出实例及对应跟踪器供锁外使用。
      auto dispatch = dispatch_meta.dispatch;
      auto async_op_tracker = dispatch_meta.async_op_tracker;
      // 清掉上一层的决定，接手方须重新指定恢复方式。
      dispatch_spec->dispatch_result = DISPATCH_RESULT_INVALID;

      // prevent recursive locking back into the dispatcher while handling IO
      // 解锁前登记调用，关闭链必须等待这次调用返回。
      async_op_tracker->start_op();
      // 层内可能同步重入发送路径，不能持表锁执行。
      m_lock.unlock_shared();

      // advance to next layer in case we skip or continue
      // 先推进游标，保证同步恢复也从正确位置继续。
      dispatch_spec->dispatch_layer = dispatch->get_dispatch_layer();

      // 具体调度器按操作类型调用本层接口。
      bool handled = send_dispatch(dispatch, dispatch_spec);
      // 这里只跟踪层函数的执行期，异步请求可在返回后继续。
      async_op_tracker->finish_op();

      // handled ops will resume when the dispatch ctx is invoked
      // 已接手时由回调驱动后续动作，不能再访问可能已回收的规格。
      if (handled) {
        return;
      }
    }

    // skipped through to the last layer
    // 无层接手时由遍历方触发一次终态通知。
    dispatch_spec->dispatcher_ctx.complete(0);
  }

protected:
  // 将处理实例与保护其调用期的跟踪器成对管理。
  struct DispatchMeta {
    // 注册表移除后由清理回调释放实例。
    Dispatch* dispatch = nullptr;
    // 等待进入该层的调用返回后才允许关闭实例。
    AsyncOpTracker* async_op_tracker = nullptr;

    // 单层摘除时先准备空记录接收表项。
    DispatchMeta() {
    }
    // 注册时绑定同一层的两个资源。
    DispatchMeta(Dispatch* dispatch, AsyncOpTracker* async_op_tracker)
      : dispatch(dispatch), async_op_tracker(async_op_tracker) {
    }
  };

  // 借用所属镜像供具体调度路径访问。
  ImageCtxT* m_image_ctx;

  // 读侧查层并登记调用，写侧更改注册表。
  ceph::shared_mutex m_lock;
  // 以层号排序，注册时间不决定访问次序。
  std::map<DispatchLayer, DispatchMeta> m_dispatches;

  // 返回真表示已接手，返回假允许立即尝试下一层。
  virtual bool send_dispatch(Dispatch* dispatch,
                             DispatchSpec* dispatch_spec) = 0;

protected:
  // 为缓存失效等无请求规格的操作保留跨回调遍历位置。
  struct C_LayerIterator : public Context {
    // 每次恢复都从所属调度器重新查表。
    Dispatcher* dispatcher;
    // 遍历结束后只交付一次的外部回调。
    Context* on_finish;
    // 最近访问的层号，初始值为需跳过的起始位置。
    DispatchLayer dispatch_layer;

    // 绑定起始游标和最终接收者。
    C_LayerIterator(Dispatcher* dispatcher,
                    DispatchLayer start_layer,
                    Context* on_finish)
    : dispatcher(dispatcher), on_finish(on_finish), dispatch_layer(start_layer) {
    }

    // 无论上一层返回何值都继续向后遍历。
    void complete(int r) override {
      // 未接手的层在当前栈内连续跳过。
      while (true) {
        // 共享锁覆盖本轮定位和跟踪登记。
        dispatcher->m_lock.lock_shared();
        // 每次从保存的层号之后重新定位。
        auto it = dispatcher->m_dispatches.upper_bound(dispatch_layer);
        // 末尾先释放表锁，再由基类执行收尾和回收。
        if (it == dispatcher->m_dispatches.end()) {
          dispatcher->m_lock.unlock_shared();
          // 调用基类完成入口，避免再次进入本遍历循环。
          Context::complete(r);
          return;
        }

        auto& dispatch_meta = it->second;
        auto dispatch = dispatch_meta.dispatch;

        // prevent recursive locking back into the dispatcher while handling IO
        // 先登记本次调用，使清理链等待执行结束。
        dispatch_meta.async_op_tracker->start_op();
        // 允许具体层同步回调并重新查表。
        dispatcher->m_lock.unlock_shared();

        // next loop should start after current layer
        // 执行前记录当前位置，异步返回后无需保存迭代器。
        dispatch_layer = dispatch->get_dispatch_layer();

        // 把迭代器自身作为恢复回调交给该层。
        auto handled = execute(dispatch, this);
        // 调用返回后仍通过表项引用撤销跟踪，此处依赖该表项在解锁后保持有效。
        dispatch_meta.async_op_tracker->finish_op();

        // 接手方负责重新调用完成入口，否则本轮继续查找。
        if (handled) {
          break;
        }
      }
    }

    // 遍历结束固定回报成功，层传入的错误值未向外转交。
    void finish(int r) override {
      on_finish->complete(0);
    }
    // 子类返回真时须安排后续恢复。
    virtual bool execute(Dispatch* dispatch,
                         Context* on_finish) = 0;
  };

  // 将通用分层遍历用于逐层失效缓存。
  struct C_InvalidateCache : public C_LayerIterator {
    // 从指定层之后开始访问缓存实现。
    C_InvalidateCache(Dispatcher* dispatcher, DispatchLayer start_layer, Context* on_finish)
      : C_LayerIterator(dispatcher, start_layer, on_finish) {
    }

    // 由当前层决定是否需要等待失效回调。
    bool execute(Dispatch* dispatch,
                 Context* on_finish) override {
      // 原样返回接手标志，跳过的层不会触发回调。
      return dispatch->invalidate_cache(on_finish);
    }
  };

private:
  // 逆向构造清理链，使执行顺序为等待、关闭、删除和通知。
  void shut_down_dispatch(DispatchMeta& dispatch_meta,
                          Context** on_finish) {
    // 将指针复制进闭包，摘除时的局部记录无需存活到回调。
    auto dispatch = dispatch_meta.dispatch;
    auto async_op_tracker = dispatch_meta.async_op_tracker;

    // 保留原后续步骤，待资源释放后才可进入。
    auto ctx = *on_finish;
    ctx = new LambdaContext(
      [dispatch, async_op_tracker, ctx](int r) {
        // 层的关闭回调已经到达，此时释放实例和跟踪器。
        delete dispatch;
        delete async_op_tracker;

        // 把本层关闭结果交给原后续步骤。
        ctx->complete(r);
      });
    // 等调用跟踪清空后才进入层自身的异步关闭。
    ctx = new LambdaContext([dispatch, ctx](int r) {
        dispatch->shut_down(ctx);
      });
    // 最外层先等所有已登记的层调用返回。
    *on_finish = new LambdaContext([async_op_tracker, ctx](int r) {
        async_op_tracker->wait_for_ops(ctx);
      });
  }

};

} // namespace io
} // namespace librbd

#undef dout_subsys
#undef dout_prefix
#define dout_prefix *_dout

#endif // CEPH_LIBRBD_IO_DISPATCHER_H
