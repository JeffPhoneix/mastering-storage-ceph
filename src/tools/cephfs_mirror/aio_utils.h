// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_AIO_UTILS_H
#define CEPHFS_MIRROR_AIO_UTILS_H

#include "include/Context.h"
#include "include/rados/librados.hpp"

namespace cephfs {
namespace mirror {

// 将 RADOS 异步操作的最终结果转交给 Ceph 完成上下文。
inline void rados_ctx_callback(rados_completion_t c, void *arg) {
  // 取回创建完成对象时传入的上下文，调用方须保证它仍然有效。
  Context *on_finish = reinterpret_cast<Context *>(arg);
  // 读取操作返回值并完成上下文，默认完成路径会销毁上下文。
  on_finish->complete(rados_aio_get_return_value(c));
}

// 为同步统计的异步写入或删除绑定回调，提交方仍需释放完成对象引用。
inline librados::AioCompletion *create_rados_callback(Context *on_finish) {
  // 若提交本身失败，调用者需自行回收不会被回调的上下文。
  return librados::Rados::aio_create_completion(on_finish, rados_ctx_callback);
}

// 将底层回调适配为指定类型的成员函数，供监听请求等复用。
template <typename T, void(T::*MF)(int)>
void rados_callback(rados_completion_t c, void *arg) {
  // 回调参数必须是绑定成员函数所属类型的有效对象指针。
  T *obj = reinterpret_cast<T*>(arg);
  // 取出异步操作结果，区别于提交接口的即时返回值。
  int r = rados_aio_get_return_value(c);
  // 将结果交给目标方法，目标对象的寿命由该路径管理。
  (obj->*MF)(r);
}

// 把接收整数结果的成员方法包装成可排队的完成上下文。
template <typename T, void (T::*MF)(int)>
class C_CallbackAdapter : public Context {
  // 仅借用目标对象，适配器不负责释放它。
  T *obj;
public:
  // 创建时固定接收者，具体方法由模板参数选择。
  C_CallbackAdapter(T *obj)
    : obj(obj) {
  }

protected:
  // 在完成此上下文的线程上调用目标方法。
  void finish(int r) override {
    (obj->*MF)(r);
  }
};

// 将完成通知转交指定工作队列，避免在原回调线程直接执行后续步骤。
template <typename WQ>
struct C_AsyncCallback : public Context {
  // 队列由外层维护，须存活到通知入队。
  WQ *op_work_queue;
  // 暂存最终上下文，入队后由队列负责完成。
  Context *on_finish;

  // 同时绑定目标队列与尚未交付的完成通知。
  C_AsyncCallback(WQ *op_work_queue, Context *on_finish)
    : op_work_queue(op_work_queue), on_finish(on_finish) {
  }
  // 包装对象被销毁时只清理尚未移交的上下文。
  ~C_AsyncCallback() override {
    delete on_finish;
  }
  // 原操作完成时保留结果码并切换执行线程。
  void finish(int r) override {
    // 将完成责任交给队列，此刻不要求下游回调已执行。
    op_work_queue->queue(on_finish, r);
    // 清空指针，避免包装对象析构时再次删除已交付的上下文。
    on_finish = nullptr;
  }
};

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_AIO_UTILS_H
