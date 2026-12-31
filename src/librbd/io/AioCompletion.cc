// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/AioCompletion.h"
#include <errno.h>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/perf_counters.h"

#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/internal.h"
#include "librbd/Journal.h"
#include "librbd/Types.h"
#include <boost/asio/dispatch.hpp>
#include <boost/asio/post.hpp>

#ifdef WITH_LTTNG
#include "tracing/librbd.h"
#else
#define tracepoint(...)
#endif

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::AioCompletion: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace io {

// 阻塞到完成标志发布，实际读写结果须另取。
int AioCompletion::wait_for_complete() {
  tracepoint(librbd, aio_wait_for_complete_enter, this);
  // 与发布端的释放存储配对，唤醒后可见此前写入的结果。
  completed.wait(false, std::memory_order_acquire);
  tracepoint(librbd, aio_wait_for_complete_exit, 0);
  return 0;
}

// 最后一次回报负责裁决错误并按需拼回读数据。
void AioCompletion::finalize() {
  // 结果组装仍需要有效的镜像上下文。
  ceph_assert(ictx != nullptr);
  CephContext *cct = ictx->cct;

  // finalize any pending error results since we won't be
  // atomically incrementing rval anymore
  int err_r = error_rval;
  // 任一已登记错误都优先于其他分段累计的成功字节数。
  if (err_r < 0) {
    rval = err_r;
  }

  ssize_t r = rval;
  ldout(cct, 20) << "r=" << r << dendl;
  // 失败读跳过组装，其他操作也没有待读出的分段。
  if (r >= 0 && aio_type == AIO_TYPE_READ) {
    // 按缓冲区映射重排对象结果，回调随后才能使用完整输出。
    read_result.assemble_result(cct);
  }
}

// 根据镜像寿命和回调来源选择通知路径。
void AioCompletion::complete() {
  ceph_assert(ictx != nullptr);

  ssize_t r = rval;
  // 关闭无论成败以及打开失败时镜像上下文都可能已销毁。
  if ((aio_type == AIO_TYPE_CLOSE) || (aio_type == AIO_TYPE_OPEN && r < 0)) {
    // 清空地址并禁用依赖镜像执行器的外部回调路径。
    ictx = nullptr;
    external_callback = false;
  } else {
    CephContext *cct = ictx->cct;

    tracepoint(librbd, aio_complete_enter, this, r);
    if (ictx->perfcounter != nullptr) {
      ceph::timespan elapsed = coarse_mono_clock::now() - start_time;
      switch (aio_type) {
      case AIO_TYPE_GENERIC:
      case AIO_TYPE_OPEN:
        break;
      case AIO_TYPE_READ:
        ictx->perfcounter->tinc(l_librbd_rd_latency, elapsed); break;
      case AIO_TYPE_WRITE:
        ictx->perfcounter->tinc(l_librbd_wr_latency, elapsed); break;
      case AIO_TYPE_DISCARD:
        ictx->perfcounter->tinc(l_librbd_discard_latency, elapsed); break;
      case AIO_TYPE_FLUSH:
        ictx->perfcounter->tinc(l_librbd_flush_latency, elapsed); break;
      case AIO_TYPE_WRITESAME:
        ictx->perfcounter->tinc(l_librbd_ws_latency, elapsed); break;
      case AIO_TYPE_COMPARE_AND_WRITE:
        ictx->perfcounter->tinc(l_librbd_cmp_latency, elapsed); break;
      default:
        lderr(cct) << "completed invalid aio_type: " << aio_type << dendl;
        break;
      }
    }
  }

  // 有回调时须等其返回才发布完成标志。
  if (complete_cb) {
    // 外部接口要求串行执行，通知责任随回调一起移交。
    if (external_callback) {
      complete_external_callback();
    } else {
      // 内部回调直接接收创建时保存的句柄和参数。
      complete_cb(rbd_comp, complete_arg);
      // 回调返回后才允许等待者观察完成。
      mark_complete_and_notify();
    }
  } else {
    // 无回调的请求仍须唤醒等待者并退出在途链。
    mark_complete_and_notify();
  }

  tracepoint(librbd, aio_complete_exit);
}

// 仅在首次初始化时记录整笔操作的计时起点。
void AioCompletion::init_time(ImageCtx *i, aio_type_t t) {
  // 已绑定时保留原镜像、类型和起点。
  if (ictx == nullptr) {
    ictx = i;
    aio_type = t;
    start_time = coarse_mono_clock::now();
  }
}

// 为后续刷新建立可等待的镜像在途记录。
void AioCompletion::start_op() {
  ceph_assert(ictx != nullptr);

  // 打开和关闭本身不作为镜像数据操作挂链。
  if (aio_type == AIO_TYPE_OPEN || aio_type == AIO_TYPE_CLOSE) {
    // no need to track async open/close operations
    return;
  }

  // 同一节点不能重复登记。
  ceph_assert(!async_op.started());
  // 在镜像链首记录当前操作的先后位置。
  async_op.start_op(*ictx);
}

// 没有剩余回报者时排入一个异步回报，避开当前持锁栈。
void AioCompletion::queue_complete() {
  uint32_t zero = 0;
  // 只允许把零改为一，失败时比较参数会带回非零旧值。
  pending_count.compare_exchange_strong(zero, 1);
  ceph_assert(zero == 0);

  // 为捕获裸指针的任务保留引用直到回报结束。
  add_request();

  // ensure completion fires in clean lock context
  // 使用投递确保当前调用栈不会内联执行收尾。
  boost::asio::post(ictx->asio_engine->get_api_strand(), [this]() {
      // 零值只消耗预留名额，保留已有错误或字节数。
      complete_request(0);
    });
}

// 用户写缓冲区尚被借用时阻止整笔请求提前完成。
void AioCompletion::block(CephContext* cct) {
  ldout(cct, 20) << dendl;
  // 阻塞必须在设数或提前失败前建立。
  ceph_assert(!was_armed);

  // 同时延长对象寿命并增加一个待解除条件。
  get();
  ++pending_count;
}

// 用户缓冲区释放时撤销阻塞并检查是否只剩本次回报。
void AioCompletion::unblock(CephContext* cct) {
  ldout(cct, 20) << dendl;
  // 此时必须已确定子请求数或走过提前失败分支。
  ceph_assert(was_armed);

  // 用递减前的值识别唯一使计数归零的线程。
  uint32_t previous_pending_count = pending_count--;
  ceph_assert(previous_pending_count > 0);

  // 若所有子请求都已返回，由缓冲区释放路径补排完成。
  if (previous_pending_count == 1) {
    queue_complete();
  }
  // 排队任务已有独立引用，现在可归还阻塞引用。
  put();
}

// 在尚未设定子请求总数时报告整笔失败。
void AioCompletion::fail(int r)
{
  ceph_assert(ictx != nullptr);
  // 只接受负错误码，不能把成功长度送入失败路径。
  ceph_assert(r < 0);

  bool queue_required = true;
  // 打开或关闭出错时不能借已销毁的镜像排队。
  if (aio_type == AIO_TYPE_CLOSE || aio_type == AIO_TYPE_OPEN) {
    // executing from a safe context and the ImageCtx has been destructed
    queue_required = false;
  } else {
    CephContext *cct = ictx->cct;
    lderr(cct) << cpp_strerror(r) << dendl;
  }

  // 失败与正常设数互斥，已有阻塞仍须等待解除。
  ceph_assert(!was_armed);
  was_armed = true;

  // 直接保存整笔错误，后续零值回报不会改写它。
  rval = r;

  uint32_t previous_pending_count = pending_count.load();
  // 有阻塞时由最后一次解除动作接手完成。
  if (previous_pending_count == 0) {
    // 普通失败异步退出当前锁环境。
    if (queue_required) {
      queue_complete();
    } else {
      // 无法再访问镜像执行器时就地通知。
      complete();
    }
  }
}

// 发出首个子请求前一次性公布全部回报数。
void AioCompletion::set_request_count(uint32_t count) {
  ceph_assert(ictx != nullptr);
  CephContext *cct = ictx->cct;

  // 重复设数会留下没有回调可抵消的计数。
  ceph_assert(!was_armed);
  was_armed = true;

  ldout(cct, 20) << "pending=" << count << dendl;
  // 原子加法保留借用用户缓冲区产生的阻塞。
  uint32_t previous_pending_count = pending_count.fetch_add(count);
  // 既无分段又无阻塞时不会再有回调主动触发收尾。
  if (previous_pending_count == 0 && count == 0) {
    queue_complete();
  }
}

// 每个回报先贡献结果，再递减剩余数并交还引用。
void AioCompletion::complete_request(ssize_t r)
{
  ceph_assert(ictx != nullptr);
  CephContext *cct = ictx->cct;

  // 正值累加为成功字节数，零只表示这一份已结束。
  if (r > 0) {
    rval += r;
  // 此处明确忽略分段返回的已存在错误，其他负值参与裁决。
  } else if (r < 0 && r != -EEXIST) {
    // might race w/ another thread setting an error code but
    // first one wins
    int zero = 0;
    // 只有首次把零替换为错误码的回报能决定最终错误。
    error_rval.compare_exchange_strong(zero, r);
  }

  // 先登记结果再减数，最后一份才能看到此前所有贡献。
  uint32_t previous_pending_count = pending_count--;
  // 重复回报或少计请求会破坏剩余数约束。
  ceph_assert(previous_pending_count > 0);
  auto pending_count = previous_pending_count - 1;

  ldout(cct, 20) << "cb=" << complete_cb << ", "
                 << "pending=" << pending_count << dendl;
  // 只有本次递减得到零的线程负责整笔收尾。
  if (pending_count == 0) {
    // 先确定错误优先级并组装成功读。
    finalize();
    // 再把最终值交给回调和等待者。
    complete();
  }
  // 每份回报都要归还引用，最后一次可能销毁自身。
  put();
}

// 轮询端以获取语义观察完成端发布的结果。
bool AioCompletion::is_complete() {
  tracepoint(librbd, aio_is_complete_enter, this);
  bool done = completed.load(std::memory_order_acquire);
  tracepoint(librbd, aio_is_complete_exit, done);
  return done;
}

// 返回当前值而不等待，分段尚未收齐时可能只是部分长度。
ssize_t AioCompletion::get_return_value() {
  tracepoint(librbd, aio_get_return_value_enter, this);
  ssize_t r = rval;
  tracepoint(librbd, aio_get_return_value_exit, r);
  return r;
}

// 把外部回调及其后续通知一起交给串行执行器。
void AioCompletion::complete_external_callback() {
  // 原回报线程可能先退出，单独持有引用跨越调度。
  get();

  // ensure librbd external users never experience concurrent callbacks
  // from multiple librbd-internal threads.
  // 已在目标串行执行器内时允许直接运行。
  boost::asio::dispatch(ictx->asio_engine->get_api_strand(), [this]() {
      // 用户回调可以释放自己的引用，此处仍有任务引用。
      complete_cb(rbd_comp, complete_arg);
      // 等用户代码返回后再发布完成状态。
      mark_complete_and_notify();
      // 任务不再访问对象后归还额外引用。
      put();
    });
}

// 发布结果、发送通知，最后解除镜像在途约束。
void AioCompletion::mark_complete_and_notify() {
  // 先发布结果，轮询端可能早于后续调度清理看到完成。
  completed.store(true, std::memory_order_release);

  // 镜像仍可用、调用方订阅且套接字有效才发送事件。
  if (ictx != nullptr && event_notify && ictx->event_socket.is_valid()) {
    // 先把完成对象加入可取队列，再唤醒事件消费者。
    ictx->event_socket_completions.push(this);
    ictx->event_socket.notify();
  }

  // 唤醒所有等待同一完成标志的线程。
  completed.notify_all();

  // 仅挂接镜像调度链的操作需要逐层执行收尾回调。
  if (image_dispatcher_ctx != nullptr) {
    // 向包装过的完成链传入整笔结果，最终回收调度规格。
    image_dispatcher_ctx->complete(rval);
  }

  // note: possible for image to be closed after op marked finished
  // 只有实际挂链的操作才摘链，随后镜像可能被关闭。
  if (async_op.started()) {
    async_op.finish_op();
  }
}

} // namespace io
} // namespace librbd
