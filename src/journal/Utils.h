// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_UTILS_H
#define CEPH_JOURNAL_UTILS_H

#include "include/int_types.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"
#include <string>

namespace journal {
namespace utils {

namespace detail {

// 将当前回调转换为元数据工作队列上的一次通知。
template <typename M>
struct C_AsyncCallback : public Context {
  // 按传入类型保存元数据句柄，供完成时定位工作队列。
  M journal_metadata;
  // 原始通知由队列接手完成。
  Context *on_finish;

  // 同时保存排队入口和通知目标，等待异步结果。
  C_AsyncCallback(M journal_metadata, Context *on_finish)
    : journal_metadata(journal_metadata), on_finish(on_finish) {
  }
  // 在当前回调栈只负责投递，不直接调用外层逻辑。
  void finish(int r) override {
    // 保留原结果码，让后续处理脱离当前持锁环境。
    journal_metadata->queue(on_finish, r);
  }
};

} // namespace detail

// 将底层完成事件直接分派给模板指定的成员方法。
template <typename T, void(T::*MF)(int)>
void rados_state_callback(rados_completion_t c, void *arg) {
  // 调用方负责让绑定的状态对象存活到回调发生。
  T *obj = reinterpret_cast<T*>(arg);
  // 读取实际操作结果，区别于投递接口的返回值。
  int r = rados_aio_get_return_value(c);
  // 在当前回调线程推进指定对象的状态。
  (obj->*MF)(r);
}

// 根据日志前缀和绝对对象号定位数据对象。
std::string get_object_name(const std::string &prefix, uint64_t number);

// 将实例地址纳入同类锁的名称。
std::string unique_lock_name(const std::string &name, void *address);

// 把底层返回码交给用户参数指向的完成上下文。
void rados_ctx_callback(rados_completion_t c, void *arg);

// 创建可交给异步接口的一次性转发上下文。
template <typename M>
Context *create_async_context_callback(M journal_metadata, Context *on_finish) {
  // use async callback to acquire a clean lock context
  // 包装对象等待首次完成，随后由元数据队列接管原始通知。
  return new detail::C_AsyncCallback<M>(journal_metadata, on_finish);
}

} // namespace utils
} // namespace journal

#endif // CEPH_JOURNAL_UTILS_H
