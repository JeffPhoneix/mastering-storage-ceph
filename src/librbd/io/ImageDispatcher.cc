// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/ImageDispatcher.h"
#include "include/Context.h"
#include "common/AsyncOpTracker.h"
#include "common/dout.h"
#include "librbd/ImageCtx.h"
#include "librbd/io/ImageDispatch.h"
#include "librbd/io/ImageDispatchInterface.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/QueueImageDispatch.h"
#include "librbd/io/QosImageDispatch.h"
#include "librbd/io/RefreshImageDispatch.h"
#include "librbd/io/Utils.h"
#include "librbd/io/WriteBlockImageDispatch.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::ImageDispatcher: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace io {

// 按规格中的操作类型调用当前层，返回值决定是否暂停遍历。
template <typename I>
struct ImageDispatcher<I>::SendVisitor : public boost::static_visitor<bool> {
  // 本轮查表选中的处理层，仅在层调用期间使用。
  ImageDispatchInterface* image_dispatch;
  // 保存跨层共享的输入、状态和两条回调路径。
  ImageDispatchSpec* image_dispatch_spec;

  // 绑定本轮处理层和仍可继续分派的规格。
  SendVisitor(ImageDispatchInterface* image_dispatch,
              ImageDispatchSpec* image_dispatch_spec)
    : image_dispatch(image_dispatch),
      image_dispatch_spec(image_dispatch_spec) {
  }

  // 读操作同时传递通用标志、读策略及确定的快照视图。
  bool operator()(ImageDispatchSpec::Read& read) const {
    // 传入可包装的整笔完成入口和固定的本层恢复入口。
    return image_dispatch->read(
      image_dispatch_spec->aio_comp,
      std::move(image_dispatch_spec->image_extents),
      std::move(read.read_result), image_dispatch_spec->io_context,
      image_dispatch_spec->op_flags, read.read_flags,
      image_dispatch_spec->parent_trace, image_dispatch_spec->tid,
      &image_dispatch_spec->image_dispatch_flags,
      &image_dispatch_spec->dispatch_result,
      &image_dispatch_spec->aio_comp->image_dispatcher_ctx,
      &image_dispatch_spec->dispatcher_ctx);
  }

  // 丢弃层需要按字节解释粒度和镜像范围。
  bool operator()(ImageDispatchSpec::Discard& discard) const {
    // 传递裁剪后的区间，接手层可更新调度决定。
    return image_dispatch->discard(
      image_dispatch_spec->aio_comp,
      std::move(image_dispatch_spec->image_extents),
      discard.discard_granularity_bytes, image_dispatch_spec->parent_trace,
      image_dispatch_spec->tid, &image_dispatch_spec->image_dispatch_flags,
      &image_dispatch_spec->dispatch_result,
      &image_dispatch_spec->aio_comp->image_dispatcher_ctx,
      &image_dispatch_spec->dispatcher_ctx);
  }

  // 普通写把输入链随区间传给当前层。
  bool operator()(ImageDispatchSpec::Write& write) const {
    // 右值引用允许最终接手者移走数据，跳过的层须保留内容。
    return image_dispatch->write(
      image_dispatch_spec->aio_comp,
      std::move(image_dispatch_spec->image_extents), std::move(write.bl),
      image_dispatch_spec->op_flags, image_dispatch_spec->parent_trace,
      image_dispatch_spec->tid, &image_dispatch_spec->image_dispatch_flags,
      &image_dispatch_spec->dispatch_result,
      &image_dispatch_spec->aio_comp->image_dispatcher_ctx,
      &image_dispatch_spec->dispatcher_ctx);
  }

  // 用单独的重复写入口保留模式语义。
  bool operator()(ImageDispatchSpec::WriteSame& write_same) const {
    // 让拦截层看到完整目标范围和一份重复模式。
    return image_dispatch->write_same(
      image_dispatch_spec->aio_comp,
      std::move(image_dispatch_spec->image_extents), std::move(write_same.bl),
      image_dispatch_spec->op_flags, image_dispatch_spec->parent_trace,
      image_dispatch_spec->tid, &image_dispatch_spec->image_dispatch_flags,
      &image_dispatch_spec->dispatch_result,
      &image_dispatch_spec->aio_comp->image_dispatcher_ctx,
      &image_dispatch_spec->dispatcher_ctx);
  }

  // 比较写要把两份输入与可选失配输出交给同一层。
  bool operator()(
      ImageDispatchSpec::CompareAndWrite& compare_and_write) const {
    // 保持期望值在前、替换值在后的比较顺序。
    return image_dispatch->compare_and_write(
      image_dispatch_spec->aio_comp,
      std::move(image_dispatch_spec->image_extents),
      std::move(compare_and_write.cmp_bl), std::move(compare_and_write.bl),
      compare_and_write.mismatch_offset,
      image_dispatch_spec->op_flags, image_dispatch_spec->parent_trace,
      image_dispatch_spec->tid, &image_dispatch_spec->image_dispatch_flags,
      &image_dispatch_spec->dispatch_result,
      &image_dispatch_spec->aio_comp->image_dispatcher_ctx,
      &image_dispatch_spec->dispatcher_ctx);
  }

  // 刷新没有数据区间，层根据来源决定等待策略。
  bool operator()(ImageDispatchSpec::Flush& flush) const {
    // 传下原请求编号，等待结束后经内嵌上下文恢复。
    return image_dispatch->flush(
      image_dispatch_spec->aio_comp, flush.flush_source,
      image_dispatch_spec->parent_trace, image_dispatch_spec->tid,
      &image_dispatch_spec->image_dispatch_flags,
      &image_dispatch_spec->dispatch_result,
      &image_dispatch_spec->aio_comp->image_dispatcher_ctx,
      &image_dispatch_spec->dispatcher_ctx);
  }

  // 快照查询携带编号集合及借用的结果容器。
  bool operator()(ImageDispatchSpec::ListSnaps& list_snaps) const {
    // 将查询选项和镜像范围交给相应层解释。
    return image_dispatch->list_snaps(
      image_dispatch_spec->aio_comp,
      std::move(image_dispatch_spec->image_extents),
      std::move(list_snaps.snap_ids), list_snaps.list_snaps_flags,
      list_snaps.snapshot_delta, image_dispatch_spec->parent_trace,
      image_dispatch_spec->tid, &image_dispatch_spec->image_dispatch_flags,
      &image_dispatch_spec->dispatch_result,
      &image_dispatch_spec->aio_comp->image_dispatcher_ctx,
      &image_dispatch_spec->dispatcher_ctx);
  }
};

// 首次发送时按操作分类校验，返回真表示已因失败接管完成。
template <typename I>
struct ImageDispatcher<I>::PreprocessVisitor
  : public boost::static_visitor<bool> {
  // 通过调度器读取镜像范围和当前快照状态。
  ImageDispatcher<I>* image_dispatcher;
  // 裁剪直接更新这份规格，后继层复用修改后的长度。
  ImageDispatchSpec* image_dispatch_spec;

  // 将本次预处理关联到所属镜像和请求。
  PreprocessVisitor(ImageDispatcher<I>* image_dispatcher,
                    ImageDispatchSpec* image_dispatch_spec)
    : image_dispatcher(image_dispatcher),
      image_dispatch_spec(image_dispatch_spec) {
  }

  // 把各段长度限制在选定区域内，遇错停止下发。
  bool clip_request() const {
    // 加密头与数据区具有不同的可访问边界。
    auto area = (image_dispatch_spec->image_dispatch_flags &
        IMAGE_DISPATCH_FLAG_CRYPTO_HEADER ? ImageArea::CRYPTO_HEADER :
                                            ImageArea::DATA);
    // 工具函数在镜像读锁下逐段检查并原地缩短长度。
    int r = util::clip_request(image_dispatcher->m_image_ctx,
                               &image_dispatch_spec->image_extents, area);
    // 任一段非法都终止整笔请求，不发送已裁剪的前缀。
    if (r < 0) {
      // 经完成对象传播裁剪错误，返回真阻止访问当前层。
      image_dispatch_spec->fail(r);
      return true;
    }
    // 校验通过时由调用者继续发送。
    return false;
  }

  // 读请求允许由读专用标志显式绕过范围裁剪。
  bool operator()(ImageDispatchSpec::Read& read) const {
    // 禁用裁剪时直接放行原始范围。
    if ((read.read_flags & READ_FLAG_DISABLE_CLIPPING) != 0) {
      return false;
    }
    // 普通读只检查范围，允许读取只读镜像和快照。
    return clip_request();
  }

  // 刷新走范围检查但无需写权限，通常没有任何区间。
  bool operator()(ImageDispatchSpec::Flush&) const {
    return clip_request();
  }

  // 快照差异查询跳过本轮范围和写权限检查。
  bool operator()(ImageDispatchSpec::ListSnaps&) const {
    return false;
  }

  // 剩余的写、丢弃、重复写和比较写都要求可写的当前版本。
  template <typename T>
  bool operator()(T&) const {
    // 范围错误已经安排完成，不能再报告第二次失败。
    if (clip_request()) {
      return true;
    }

    // 裁剪返回后另取读锁，一起检查快照选择和只读属性。
    std::shared_lock image_locker{image_dispatcher->m_image_ctx->image_lock};
    // 选中快照或镜像只读均禁止修改。
    if (image_dispatcher->m_image_ctx->snap_id != CEPH_NOSNAP ||
        image_dispatcher->m_image_ctx->read_only) {
      // 在登记对象分段前用只读文件系统错误结束。
      image_dispatch_spec->fail(-EROFS);
      return true;
    }
    // 两项校验都通过才能进入具体调度层。
    return false;
  }
};

// 安装默认镜像层，实际访问次序由枚举编号决定。
template <typename I>
ImageDispatcher<I>::ImageDispatcher(I* image_ctx)
  : Dispatcher<I, ImageDispatcherInterface>(image_ctx) {
  // configure the core image dispatch handler on startup
  // 核心层最终把镜像操作交给镜像请求实现。
  auto image_dispatch = new ImageDispatch(image_ctx);
  this->register_dispatch(image_dispatch);

  // 队列层可把非阻塞请求转交执行器。
  auto queue_image_dispatch = new QueueImageDispatch(image_ctx);
  this->register_dispatch(queue_image_dispatch);

  // 保留限流层地址，供后续动态调整令牌桶。
  m_qos_image_dispatch = new QosImageDispatch<I>(image_ctx);
  this->register_dispatch(m_qos_image_dispatch);

  // 刷新层负责在需要时更新镜像状态。
  auto refresh_image_dispatch = new RefreshImageDispatch(image_ctx);
  this->register_dispatch(refresh_image_dispatch);

  // 注册写阻塞层并保留控制入口。
  m_write_block_dispatch = new WriteBlockImageDispatch<I>(image_ctx);
  this->register_dispatch(m_write_block_dispatch);
}

// 通过通用遍历器逐层请求缓存失效。
template <typename I>
void ImageDispatcher<I>::invalidate_cache(Context* on_finish) {
  auto image_ctx = this->m_image_ctx;
  auto cct = image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 从零号哨兵之后开始，核心层还会转入对象调度器。
  auto ctx = new C_InvalidateCache(
      this, IMAGE_DISPATCH_LAYER_NONE, on_finish);
  // 主动触发第一轮查找，后续由已接手的层恢复。
  ctx->complete(0);
}

// 关闭前先覆盖调度层调用计数以外的预读和读时复制。
template <typename I>
void ImageDispatcher<I>::shut_down(Context* on_finish) {
  // TODO ensure all IOs are executed via a dispatcher
  // ensure read-ahead / copy-on-read ops are finished since they are
  // currently outside dispatcher tracking
  // 建立专用于本次关闭的镜像在途节点。
  auto async_op = new AsyncOperation();

  // 最内层回调在所有注册层清理后执行。
  on_finish = new LambdaContext([async_op, on_finish](int r) {
      // 摘掉关闭节点再释放它，使更晚的等待者可以推进。
      async_op->finish_op();
      delete async_op;
      // 此处固定向关闭调用者报告成功。
      on_finish->complete(0);
    });
  // 将拆除各层安排在更早的镜像操作退出之后。
  on_finish = new LambdaContext([this, on_finish](int r) {
      // 基类负责摘表、等待层调用并逐层释放资源。
      Dispatcher<I, ImageDispatcherInterface>::shut_down(on_finish);
    });
  // 先登记节点以固定本次关闭所等的前序范围。
  async_op->start_op(*this->m_image_ctx);
  // 只等待比关闭节点更早的操作，不会等待自身。
  async_op->flush(on_finish);
}

// 把以毫秒计的调度下限交给各限流桶。
template <typename I>
void ImageDispatcher<I>::apply_qos_schedule_tick_min(uint64_t tick) {
  m_qos_image_dispatch->apply_qos_schedule_tick_min(tick);
}

// 由限流层按标志选择桶并更新速率和突发秒数。
template <typename I>
void ImageDispatcher<I>::apply_qos_limit(uint64_t flag, uint64_t limit,
                                         uint64_t burst, uint64_t burst_seconds) {
  m_qos_image_dispatch->apply_qos_limit(flag, limit, burst, burst_seconds);
}

// 将操作类型位图交给限流层决定哪些请求免限流。
template <typename I>
void ImageDispatcher<I>::apply_qos_exclude_ops(uint64_t exclude_ops) {
  m_qos_image_dispatch->apply_qos_exclude_ops(exclude_ops);
}

// 从实际维护阻塞计数的层读取当前状态。
template <typename I>
bool ImageDispatcher<I>::writes_blocked() const {
  return m_write_block_dispatch->writes_blocked();
}

// 同步调用沿用阻塞层的等待结果。
template <typename I>
int ImageDispatcher<I>::block_writes() {
  return m_write_block_dispatch->block_writes();
}

// 将回调交给阻塞层，在已有写退出并刷新后通知。
template <typename I>
void ImageDispatcher<I>::block_writes(Context *on_blocked) {
  m_write_block_dispatch->block_writes(on_blocked);
}

// 递减阻塞层计数，最后一个阻塞者离开才放行。
template <typename I>
void ImageDispatcher<I>::unblock_writes() {
  m_write_block_dispatch->unblock_writes();
}

// 由阻塞层在同一把锁下判断能否立即通知或需要排队。
template <typename I>
void ImageDispatcher<I>::wait_on_writes_unblocked(Context *on_unblocked) {
  m_write_block_dispatch->wait_on_writes_unblocked(on_unblocked);
}

// 以请求编号区分首次进入与继续、重启后的再次进入。
template <typename I>
bool ImageDispatcher<I>::send_dispatch(
    ImageDispatchInterface* image_dispatch,
    ImageDispatchSpec* image_dispatch_spec) {
  // 只有尚未分配编号的规格需要预处理。
  if (image_dispatch_spec->tid == 0) {
    // 原子分配镜像内编号，后续各层可用它关联结束回调。
    image_dispatch_spec->tid = ++m_next_tid;

    // 在第一层消费参数前先检查范围和权限。
    bool finished = preprocess(image_dispatch_spec);
    // 已经安排失败完成时返回已接手，避免基类继续遍历。
    if (finished) {
      return true;
    }
  }

  // 按具体操作调用选定层，原样返回该层的接手决定。
  return std::visit(
    SendVisitor{image_dispatch, image_dispatch_spec},
    image_dispatch_spec->request);
}

// 将不同操作的预处理规则集中在变体访问器中。
template <typename I>
bool ImageDispatcher<I>::preprocess(
    ImageDispatchSpec* image_dispatch_spec) {
  // 由当前变体选择读、刷新、快照查询或通用写检查。
  return std::visit(
    PreprocessVisitor{this, image_dispatch_spec},
    image_dispatch_spec->request);
}

} // namespace io
} // namespace librbd

template class librbd::io::ImageDispatcher<librbd::ImageCtx>;
