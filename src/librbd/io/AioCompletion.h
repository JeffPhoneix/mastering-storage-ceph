// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_AIO_COMPLETION_H
#define CEPH_LIBRBD_IO_AIO_COMPLETION_H

#include "common/ceph_time.h"
#include "include/common_fwd.h"
#include "include/Context.h"
#include "include/utime.h"
#include "include/rbd/librbd.hpp"

#include "librbd/ImageCtx.h"
#include "librbd/io/AsyncOperation.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Types.h"

#include <atomic>
#include <condition_variable>
#include <mutex>

struct Context;

namespace librbd {
namespace io {

// 一次镜像请求共享一个完成对象，分段回调和用户缓冲区各自持有引用。
/**
 * AioCompletion is the overall completion for a single
 * rbd I/O request. It may be composed of many AioObjectRequests,
 * which each go to a single object.
 *
 * The retrying of individual requests is handled at a lower level,
 * so all AioCompletion cares about is the count of outstanding
 * requests. The number of expected individual requests should be
 * set initially using set_request_count() prior to issuing the
 * requests.  This ensures that the completion will not be completed
 * within the caller's thread of execution (instead via a librados
 * context or via a thread pool context for cache read hits).
 */
struct AioCompletion {
  // 读回调持此锁向同一重排器添加片段，初始化与挂链状态查询也取此锁。
  mutable std::mutex lock;

  // 可选的完成函数在发布完成标志之前执行。
  callback_t complete_cb = nullptr;
  // 回调原样接收创建者传入的私有参数。
  void *complete_arg = nullptr;
  // 对外传递的完成句柄可指向包装对象，内部适配器使用自身地址。
  rbd_completion_t rbd_comp = nullptr;

  // 等待者通过此标志获取已发布的结果，初值表示仍在执行。
  std::atomic<bool> completed{false};

  // 正值按字节累加，收尾时有效错误可覆盖累计值。
  std::atomic<ssize_t> rval{0};
  // 初值为零，保留首个成功登记的分段错误码。
  std::atomic<int> error_rval{0};
  // 初始引用归创建方，异步回调和缓冲区可另行持有。
  std::atomic<uint32_t> ref{1};
  // 未返回的分段和未解除的阻塞共用此数，归零才允许收尾。
  std::atomic<uint32_t> pending_count{0};   ///< number of requests/blocks
  // 单独记录创建方是否已释放，不能用剩余引用数判断重复释放。
  std::atomic<bool> released{false};

  // 关联镜像提供执行器，关闭或打开失败后不能再访问。
  ImageCtx *ictx = nullptr;
  // 首次初始化的单调时钟采样点用于计算整笔耗时。
  coarse_mono_time start_time;
  // 未初始化时无操作类型，成功读才需要组装输出。
  aio_type_t aio_type = AIO_TYPE_NONE;

  // 保存读目标和对象片段到用户缓冲区的映射。
  ReadResult read_result;

  // 嵌入的链表节点让后续刷新能等到本请求退出。
  AsyncOperation async_op;

  // 调用方要求经事件套接字通知时才尝试入队。
  bool event_notify = false;
  // 设定预期数或提前失败后置位，禁止再次设数。
  bool was_armed = false;
  // 外部回调经镜像的 API 串行执行器运行。
  bool external_callback = false;

  // 指向镜像调度完成链的入口，各层可包装它以便逆序收尾。
  Context* image_dispatcher_ctx = nullptr;

  // 把通用句柄回调转换成内部对象接收整数结果的成员调用。
  template <typename T, void (T::*MF)(int)>
  static void callback_adapter(completion_t cb, void *arg) {
    AioCompletion *comp = reinterpret_cast<AioCompletion *>(cb);
    T *t = reinterpret_cast<T *>(arg);
    // 在释放创建方引用之前交付最终结果。
    (t->*MF)(comp->get_return_value());
    // 内部创建者由适配器代为释放一次。
    comp->release();
  }

  // 为接口调用保存用户回调及其可选的外部句柄。
  static AioCompletion *create(void *cb_arg, callback_t cb_complete,
                               rbd_completion_t rbd_comp) {
    AioCompletion *comp = new AioCompletion();
    // 把参数与回调绑定，完成时无需再查询调用方。
    comp->set_complete_cb(cb_arg, cb_complete);
    // 未提供包装句柄时直接传回完成对象。
    comp->rbd_comp = (rbd_comp != nullptr ? rbd_comp : comp);
    return comp;
  }

  // 内部请求默认把结果交给目标对象的完成方法。
  template <typename T, void (T::*MF)(int) = &T::complete>
  static AioCompletion *create(T *obj) {
    AioCompletion *comp = new AioCompletion();
    // 适配器需要目标地址和能转回自身的句柄。
    comp->set_complete_cb(obj, &callback_adapter<T, MF>);
    comp->rbd_comp = comp;
    return comp;
  }

  // 为已知镜像和类型的内部操作一次完成创建、计时与登记。
  template <typename T, void (T::*MF)(int) = &T::complete>
  static AioCompletion *create_and_start(T *obj, ImageCtx *image_ctx,
                                         aio_type_t type) {
    AioCompletion *comp = create<T, MF>(obj);
    // 先绑定镜像，登记时需要访问其在途链表。
    comp->init_time(image_ctx, type);
    // 打开和关闭由启动逻辑自行排除。
    comp->start_op();
    return comp;
  }

  // 新对象仅持有初始引用，尚未绑定镜像。
  AioCompletion() {
  }

  // 最后一个引用退出时一并销毁嵌入的操作节点。
  ~AioCompletion() {
  }

  // 等待完成标志，返回值只表示等待结束。
  int wait_for_complete();

  // 所有分段返回后确定最终错误或组装读结果。
  void finalize();

  // 同时核对已绑定镜像和预期操作类型。
  inline bool is_initialized(aio_type_t type) const {
    std::unique_lock<std::mutex> locker(lock);
    return ((ictx != nullptr) && (aio_type == type));
  }
  // 查询当前是否仍挂在镜像的异步操作链上。
  inline bool is_started() const {
    std::unique_lock<std::mutex> locker(lock);
    return async_op.started();
  }

  // 在设定请求数前为尚在借用的缓冲区增加阻塞。
  void block(CephContext* cct);
  // 借用结束时撤销一次阻塞，必要时异步收尾。
  void unblock(CephContext* cct);

  // 首次绑定镜像和操作类型并记录起点。
  void init_time(ImageCtx *i, aio_type_t t);
  // 将需要跟踪的操作登记到镜像。
  void start_op();
  // 尚未分发子请求时用负错误码结束整笔操作。
  void fail(int r);

  // 根据回调类型选择执行位置并安排完成通知。
  void complete();

  // 保存回调及配套参数，允许只等待而不设回调。
  void set_complete_cb(void *cb_arg, callback_t cb) {
    complete_cb = cb;
    complete_arg = cb_arg;
  }

  // 一次性登记预期回报数，保留已有阻塞。
  void set_request_count(uint32_t num);
  // 为已计入总数的回调增持引用，不再增加待完成数。
  void add_request() {
    // 调用方必须先预留对应的完成名额。
    ceph_assert(pending_count > 0);
    get();
  }
  // 汇入一次结果并归还该回调持有的引用。
  void complete_request(ssize_t r);

  // 非阻塞检查完成标志是否已发布。
  bool is_complete();

  // 读取当前汇总值，调用者需自行确认完成时机。
  ssize_t get_return_value();

  // 仅允许在对象仍有持有者时延长其寿命。
  void get() {
    ceph_assert(ref > 0);
    ++ref;
  }
  // 创建方只能交还初始引用一次。
  void release() {
    // 原子交换让并发的重复释放也能被发现。
    bool previous_released = released.exchange(true);
    ceph_assert(!previous_released);
    // 其他在途引用仍可保持对象存活。
    put();
  }
  // 归还一份引用，由看到旧值为一的线程销毁对象。
  void put() {
    uint32_t previous_ref = ref--;
    // 防止在零引用上再次递减。
    ceph_assert(previous_ref > 0);

    // 此后不得再经原指针访问成员。
    if (previous_ref == 1) {
      delete this;
    }
  }

  // 控制完成时是否尝试投递事件。
  void set_event_notify(bool s) {
    event_notify = s;
  }

  // 取回注册回调时保存的调用方参数。
  void *get_arg() {
    return complete_arg;
  }

private:
  // 没有真实回调可接手时补排一次零结果回报。
  void queue_complete();
  // 在串行执行器上调用外部函数并完成通知。
  void complete_external_callback();
  // 发布完成状态后依次通知事件消费者、等待者和调度层。
  void mark_complete_and_notify();
};

// 把单个子请求的上下文完成转换为一次汇总回报。
class C_AioRequest : public Context {
public:
  // 构造时占用已预留的名额并持有完成对象。
  C_AioRequest(AioCompletion *completion) : m_completion(completion) {
    m_completion->add_request();
  }
  // 引用由结果回报路径归还，析构不再减计数。
  ~C_AioRequest() override {}
  // 将子请求状态交给整笔请求裁决。
  void finish(int r) override {
    m_completion->complete_request(r);
  }
protected:
  // 从构造到回报期间由额外引用保护的汇总对象。
  AioCompletion *m_completion;
};

} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_AIO_COMPLETION_H
