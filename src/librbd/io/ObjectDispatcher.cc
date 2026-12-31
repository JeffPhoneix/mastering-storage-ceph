// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/ObjectDispatcher.h"
#include "include/Context.h"
#include "common/AsyncOpTracker.h"
#include "common/dout.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/ObjectDispatch.h"
#include "librbd/io/ObjectDispatchSpec.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::ObjectDispatcher: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace io {

// 用通用异步迭代器依次重置各层保存的对象存在性信息。
template <typename I>
struct ObjectDispatcher<I>::C_ResetExistenceCache : public C_LayerIterator {
  // 从空层标记之后开始，确保首个注册层也被访问。
  C_ResetExistenceCache(ObjectDispatcher* object_dispatcher, Context* on_finish)
    : C_LayerIterator(object_dispatcher, OBJECT_DISPATCH_LAYER_NONE, on_finish) {
  }

  // 为当前层提供续行回调，交由基类控制迭代位置。
  bool execute(ObjectDispatchInterface* object_dispatch,
               Context* on_finish) override {
    // 返回真时等待该层回调，返回假时迭代器立即继续。
    return object_dispatch->reset_existence_cache(on_finish);
  }
};

// 将请求变体拆成当前对象层所需的参数，返回值表示该层是否接管。
template <typename I>
struct ObjectDispatcher<I>::SendVisitor {
  // 仅指向本轮由注册表选出的处理层。
  ObjectDispatchInterface* object_dispatch;
  // 借用贯穿各层的描述，层回调完成时可能将其销毁。
  ObjectDispatchSpec* object_dispatch_spec;

  // 每次访问只绑定一个层和一份请求，续发会重新选择层。
  SendVisitor(ObjectDispatchInterface* object_dispatch,
              ObjectDispatchSpec* object_dispatch_spec)
    : object_dispatch(object_dispatch),
      object_dispatch_spec(object_dispatch_spec) {
  }

  // 读操作透传原地回填的区间、读视图和可选对象版本。
  bool operator()(ObjectDispatchSpec::ReadRequest& read) const {
    // ObjectCacher 缺数据时另发请求跳过自身，父缓存读文件失败则让原请求续发。
    // 最终回调地址供中间层包装，内嵌上下文供该层完成本轮分派。
    return object_dispatch->read(
      read.object_no, read.extents, object_dispatch_spec->io_context,
      object_dispatch_spec->op_flags, read.read_flags,
      object_dispatch_spec->parent_trace, read.version,
      &object_dispatch_spec->object_dispatch_flags,
      &object_dispatch_spec->dispatch_result,
      &object_dispatch_spec->dispatcher_ctx.on_finish,
      &object_dispatch_spec->dispatcher_ctx);
  }

  // 丢弃把对象内字节范围和克隆策略一起交给当前层。
  bool operator()(ObjectDispatchSpec::DiscardRequest& discard) const {
    // 传入可更新的日志编号，使后续层能看到本轮调整。
    return object_dispatch->discard(
      discard.object_no, discard.object_off, discard.object_len,
      object_dispatch_spec->io_context, discard.discard_flags,
      object_dispatch_spec->parent_trace,
      &object_dispatch_spec->object_dispatch_flags, &discard.journal_tid,
      &object_dispatch_spec->dispatch_result,
      &object_dispatch_spec->dispatcher_ctx.on_finish,
      &object_dispatch_spec->dispatcher_ctx);
  }

  // 普通写同时携带通用提示、对象写条件和可选版本断言。
  bool operator()(ObjectDispatchSpec::WriteRequest& write) const {
    // 右值引用允许接管层移走数据，直接放行的层需保留载荷。
    return object_dispatch->write(
      write.object_no, write.object_off, std::move(write.data),
      object_dispatch_spec->io_context, object_dispatch_spec->op_flags,
      write.write_flags, write.assert_version,
      object_dispatch_spec->parent_trace,
      &object_dispatch_spec->object_dispatch_flags, &write.journal_tid,
      &object_dispatch_spec->dispatch_result,
      &object_dispatch_spec->dispatcher_ctx.on_finish,
      &object_dispatch_spec->dispatcher_ctx);
  }

  // 重复写同时提供模式、总长度和缓冲映射。
  bool operator()(ObjectDispatchSpec::WriteSameRequest& write_same) const {
    // 当前层可按映射展开模式，也可保留原请求供下一层执行。
    return object_dispatch->write_same(
      write_same.object_no, write_same.object_off, write_same.object_len,
      std::move(write_same.buffer_extents), std::move(write_same.data),
      object_dispatch_spec->io_context, object_dispatch_spec->op_flags,
      object_dispatch_spec->parent_trace,
      &object_dispatch_spec->object_dispatch_flags, &write_same.journal_tid,
      &object_dispatch_spec->dispatch_result,
      &object_dispatch_spec->dispatcher_ctx.on_finish,
      &object_dispatch_spec->dispatcher_ctx);
  }

  // 比较和替换共用一个对象位置以及一条最终完成链。
  bool operator()(
      ObjectDispatchSpec::CompareAndWriteRequest& compare_and_write) const {
    // 传递两份数据和可选的失配位置，比较结果通过层回调返回。
    return object_dispatch->compare_and_write(
      compare_and_write.object_no, compare_and_write.object_off,
      std::move(compare_and_write.cmp_data), std::move(compare_and_write.data),
      object_dispatch_spec->io_context, object_dispatch_spec->op_flags,
      object_dispatch_spec->parent_trace, compare_and_write.mismatch_offset,
      &object_dispatch_spec->object_dispatch_flags,
      &compare_and_write.journal_tid,
      &object_dispatch_spec->dispatch_result,
      &object_dispatch_spec->dispatcher_ctx.on_finish,
      &object_dispatch_spec->dispatcher_ctx);
  }

  // 刷新没有对象范围，只需传递来源、跟踪及日志状态。
  bool operator()(ObjectDispatchSpec::FlushRequest& flush) const {
    // 各层可在刷新结束后通过内嵌上下文继续遍历。
    return object_dispatch->flush(
      flush.flush_source, object_dispatch_spec->parent_trace,
      &flush.journal_tid,
      &object_dispatch_spec->dispatch_result,
      &object_dispatch_spec->dispatcher_ctx.on_finish,
      &object_dispatch_spec->dispatcher_ctx);
  }

  // 快照查询携带同一对象的全部范围及对应版本序列。
  bool operator()(ObjectDispatchSpec::ListSnapsRequest& list_snaps) const {
    // 交给接管层填充独立结果槽位，跨对象汇总留给镜像层。
    return object_dispatch->list_snaps(
      list_snaps.object_no, std::move(list_snaps.extents),
      std::move(list_snaps.snap_ids), list_snaps.list_snaps_flags,
      object_dispatch_spec->parent_trace, list_snaps.snapshot_delta,
      &object_dispatch_spec->object_dispatch_flags,
      &object_dispatch_spec->dispatch_result,
      &object_dispatch_spec->dispatcher_ctx.on_finish,
      &object_dispatch_spec->dispatcher_ctx);
  }
};

// 创建镜像专属的对象分派器并安装核心处理层。
template <typename I>
ObjectDispatcher<I>::ObjectDispatcher(I* image_ctx)
  : Dispatcher<I, ObjectDispatcherInterface>(image_ctx) {
  // configure the core object dispatch handler on startup
  // 核心层使用同一镜像上下文构造底层对象请求。
  auto object_dispatch = new ObjectDispatch(image_ctx);
  // 按层编号注册，后续加入的缓存层仍可排在核心层之前。
  this->register_dispatch(object_dispatch);
}

// 从首层开始异步遍历数据缓存失效接口。
template <typename I>
void ObjectDispatcher<I>::invalidate_cache(Context* on_finish) {
  auto image_ctx = this->m_image_ctx;
  auto cct = image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 包装最终回调，让调用方在镜像异步上下文中收到通知。
  on_finish = util::create_async_context_callback(*image_ctx, on_finish);
  // 迭代器保存当前层位置，已接管的层回调后从下一层继续。
  auto ctx = new C_InvalidateCache(
    this, OBJECT_DISPATCH_LAYER_NONE, on_finish);
  // 迭代器收到负值也继续查找，链尾回报零只表示遍历结束。
  ctx->complete(0);
}

// 父镜像关系变化后逐层重置存在性判断。
template <typename I>
void ObjectDispatcher<I>::reset_existence_cache(Context* on_finish) {
  auto image_ctx = this->m_image_ctx;
  auto cct = image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 即使所有层都跳过，也异步通知上层遍历结束。
  on_finish = util::create_async_context_callback(*image_ctx, on_finish);
  // 使用专用迭代器调用存在性接口，避免要求各层清空数据。
  auto ctx = new C_ResetExistenceCache(this, on_finish);
  // 启动第一轮查找，基类在遍历结束时向外报告成功。
  ctx->complete(0);
}

// 把同一对象范围的覆盖关系同步通知所有层。
template <typename I>
void ObjectDispatcher<I>::extent_overwritten(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    uint64_t journal_tid, uint64_t new_journal_tid) {
  auto cct = this->m_image_ctx->cct;
  ldout(cct, 20) << object_no << " " << object_off << "~" << object_len
                 << dendl;

  // 共享锁覆盖遍历和调用，阻止并发注销使当前层指针失效。
  std::shared_lock locker{this->m_lock};
  // 按层编号递增广播，后注册的缓存层也能先于核心层收到通知。
  for (auto it : this->m_dispatches) {
    auto& object_dispatch_meta = it.second;
    // 从注册信息取得处理器，此处不走可暂停的请求分派循环。
    auto object_dispatch = object_dispatch_meta.dispatch;
    // 日志层可先等待新事件安全写入，再提交被覆盖的旧范围。
    object_dispatch->extent_overwritten(object_no, object_off, object_len,
                                        journal_tid, new_journal_tid);
  }
}

// 在写入子对象前，让各层按序处理同一份快照稀疏数据。
template <typename I>
int ObjectDispatcher<I>::prepare_copyup(
    uint64_t object_no,
    SnapshotSparseBufferlist* snapshot_sparse_bufferlist) {
  auto cct = this->m_image_ctx->cct;
  ldout(cct, 20) << "object_no=" << object_no << dendl;

  // 共享锁固定注册表，层的增删需等同步准备结束。
  std::shared_lock locker{this->m_lock};
  // 当前层的变换结果会直接作为下一层的输入。
  for (auto it : this->m_dispatches) {
    auto& object_dispatch_meta = it.second;
    auto object_dispatch = object_dispatch_meta.dispatch;
    // 将对象编号与可修改的各快照缓冲一并交给当前层。
    auto r = object_dispatch->prepare_copyup(
            object_no, snapshot_sparse_bufferlist);
    // 首个失败阻止后续层继续，已做的原地修改不会在此回滚。
    if (r < 0) {
      // 把错误交给复制请求，退出时自动释放共享锁。
      return r;
    }
  }

  // 所有层均接受这份数据后才允许调用方继续。
  return 0;
}

// 通用发送循环选定层后，在此按变体选择具体操作。
template <typename I>
bool ObjectDispatcher<I>::send_dispatch(
    ObjectDispatchInterface* object_dispatch,
    ObjectDispatchSpec* object_dispatch_spec) {
  // 基类已释放注册表锁并记下当前层，接管方可在返回前同步回调并续发。
  return std::visit(
    SendVisitor{object_dispatch, object_dispatch_spec},
    object_dispatch_spec->request);
}

} // namespace io
} // namespace librbd

template class librbd::io::ObjectDispatcher<librbd::ImageCtx>;
