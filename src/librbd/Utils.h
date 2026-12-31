// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_UTILS_H
#define CEPH_LIBRBD_UTILS_H

#include "include/rados/librados.hpp"
#include "include/rbd_types.h"
#include "include/ceph_assert.h"
#include "include/Context.h"
#include "common/snap_types.h"
#include "common/zipkin_trace.h"
#include "common/RefCountedObj.h"

#include <atomic>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>
#include <stdio.h>

namespace librbd {

class ImageCtx;

namespace util {
namespace detail {

// 将提交时登记的对象指针还原，交给对象自身的完成入口。
template <typename T>
void rados_callback(rados_completion_t c, void *arg) {
  // 读取异步操作的最终返回值，提交函数的返回值不经过这里。
  reinterpret_cast<T*>(arg)->complete(rados_aio_get_return_value(c));
}

// 允许请求把不同阶段的 RADOS 完成事件绑定到不同成员函数。
template <typename T, void(T::*MF)(int)>
void rados_callback(rados_completion_t c, void *arg) {
  T *obj = reinterpret_cast<T*>(arg);
  int r = rados_aio_get_return_value(c);
  // 成员函数接管后续流程，适配器不负责销毁请求。
  (obj->*MF)(r);
}

// 用状态函数的返回指针判定本次 RADOS 回调是否结束整个请求。
template <typename T, Context*(T::*MF)(int*), bool destroy>
void rados_state_callback(rados_completion_t c, void *arg) {
  T *obj = reinterpret_cast<T*>(arg);
  int r = rados_aio_get_return_value(c);
  // 传入结果地址，允许状态函数在推进流程时修正最终返回值。
  Context *on_finish = (obj->*MF)(&r);
  // 空指针表示本轮无需对上层发出完成通知，请求仍由后续流程管理。
  if (on_finish != nullptr) {
    // 先以修正后的结果完成上层回调，再按约定释放请求对象。
    on_finish->complete(r);
    // 只有模板参数指定由此处销毁，才回收已结束的请求。
    if (destroy) {
      delete obj;
    }
  }
}

// 把普通成员函数包装为可交给异步接口的一次性上下文。
template <typename T, void (T::*MF)(int)>
class C_CallbackAdapter : public Context {
  // 只借用接收对象，调用方需保证它活到成员函数被调用。
  T *obj;
public:
  // 绑定对象实例，目标方法由模板实参指定。
  C_CallbackAdapter(T *obj) : obj(obj) {
  }

protected:
  // 基类完成路径负责销毁适配器，成员函数只接收本轮结果。
  void finish(int r) override {
    (obj->*MF)(r);
  }
};

// 在成员回调执行期间额外持有调用方指定的引用。
template <typename T, void (T::*MF)(int)>
class C_RefCallbackAdapter : public Context {
  // 引用随外层适配器析构而释放，可保护回调依赖的其他对象。
  RefCountedPtr refptr;
  // 内层上下文负责把结果送到目标方法。
  Context *on_finish;

public:
  // 接管保活引用并为本次调用创建独立的转发上下文。
  C_RefCallbackAdapter(T *obj, RefCountedPtr refptr)
    : refptr(std::move(refptr)),
      on_finish(new C_CallbackAdapter<T, MF>(obj)) {
  }

protected:
  // 在保活引用仍有效时完成内层上下文。
  void finish(int r) override {
    on_finish->complete(r);
  }
};

// 将返回后续上下文的状态函数接入 Context 完成协议。
template <typename T, Context*(T::*MF)(int*), bool destroy>
class C_StateCallbackAdapter : public Context {
  // 跨阶段保留请求指针，只有取得最终回调后才考虑销毁请求。
  T *obj;
public:
  // 每次等待异步结果都绑定当前要推进的请求。
  C_StateCallbackAdapter(T *obj) : obj(obj){
  }

protected:
  // 区分本阶段适配器的结束和整个请求的结束。
  void complete(int r) override {
    // 状态函数可以改写结果并返回本次应唤醒的最终回调。
    Context *on_finish = (obj->*MF)(&r);
    // 返回空指针时跳过最终通知和请求回收。
    if (on_finish != nullptr) {
      // 交付状态函数决定的结果，回调结束后才可按约定销毁请求。
      on_finish->complete(r);
      // 外部管理生命周期的请求可用模板参数关闭自动删除。
      if (destroy) {
        delete obj;
      }
    }
    // 即使请求还要继续，本轮适配器也通过基类完成路径自删。
    Context::complete(r);
  }
  // 状态推进已在 complete 中执行，基类调用此钩子时无需重复推进。
  void finish(int r) override {
  }
};

// 为状态回调附加一份持续到本轮完成的引用。
template <typename T, Context*(T::*MF)(int*)>
class C_RefStateCallbackAdapter : public Context {
  // 外层持有该引用，内层状态切换期间仍可访问被引用对象。
  RefCountedPtr refptr;
  // 内层适配器独立判断请求是否已到终态。
  Context *on_finish;

public:
  // 此重载固定由内层在终态通知后删除请求。
  C_RefStateCallbackAdapter(T *obj, RefCountedPtr refptr)
    : refptr(std::move(refptr)),
      on_finish(new C_StateCallbackAdapter<T, MF, true>(obj)) {
  }

protected:
  // 内层完成并返回后，外层才随基类清理释放引用。
  void finish(int r) override {
    on_finish->complete(r);
  }
};

// 把最终回调移交工作队列，避免在当前持锁调用栈中直接执行。
template <typename WQ>
struct C_AsyncCallback : public Context {
  // 借用接收队列，队列必须存活到回调移交时。
  WQ *op_work_queue;
  // 排队前由适配器持有，成功移交后清空。
  Context *on_finish;

  // 保存目标队列并接管尚未执行的回调。
  C_AsyncCallback(WQ *op_work_queue, Context *on_finish)
    : op_work_queue(op_work_queue), on_finish(on_finish) {
  }
  // 若适配器未经完成就被销毁，回收尚未交出的上下文。
  ~C_AsyncCallback() override {
    delete on_finish;
  }
  // 把原结果一并交给队列，入队时无需等待目标回调执行完毕。
  void finish(int r) override {
    op_work_queue->queue(on_finish, r);
    // 队列已接管回调，防止析构时再次删除。
    on_finish = nullptr;
  }
};

} // namespace detail

// 生成可放入固定长度数据对象名前缀的候选镜像标识。
std::string generate_image_id(librados::IoCtx &ioctx);

// 允许带类型参数的调用沿用同一套标识生成规则。
template <typename T>
inline std::string generate_image_id(librados::IoCtx &ioctx) {
  return generate_image_id(ioctx);
}

// 用组标识构造组元数据对象名。
const std::string group_header_name(const std::string &group_id);
// 由镜像名定位新格式的标识映射对象。
const std::string id_obj_name(const std::string &name);
// 由镜像标识定位新格式的头对象。
const std::string header_name(const std::string &image_id);
// 旧格式头对象查找直接使用镜像名。
const std::string old_header_name(const std::string &image_name);
// 为不同实例的同名本地锁附加地址。
std::string unique_lock_name(const std::string &name, void *address);

// 将布局映射所得的对象序号转换为缓存层和底层访问共用的对象名。
template <typename I>
std::string data_object_name(I* image_ctx, uint64_t object_no) {
  char buf[RBD_MAX_OBJ_NAME_SIZE];
  // 镜像初始化时已选好对象前缀，旧格式序号至少十二位，新格式至少十六位。
  size_t length = snprintf(buf, RBD_MAX_OBJ_NAME_SIZE,
                           image_ctx->format_string, object_no);
  // 格式化结果还需留出终止符，截断会把请求指向错误对象。
  ceph_assert(length < RBD_MAX_OBJ_NAME_SIZE);

  std::string oid;
  // 为对象名预留空间，只复制实际内容，不包含末尾空字符。
  oid.reserve(RBD_MAX_OBJ_NAME_SIZE);
  oid.append(buf, length);
  return oid;
}

// 创建向 Context 转交结果的完成句柄，提交方负责释放句柄引用。
librados::AioCompletion *create_rados_callback(Context *on_finish);

// 适用于自带 complete 方法的对象，注册时只保存对象指针。
template <typename T>
librados::AioCompletion *create_rados_callback(T *obj) {
  return librados::Rados::aio_create_completion(
    obj, &detail::rados_callback<T>);
}

// 把 RADOS 完成事件绑定到指定的单阶段处理方法。
template <typename T, void(T::*MF)(int)>
librados::AioCompletion *create_rados_callback(T *obj) {
  return librados::Rados::aio_create_completion(
    obj, &detail::rados_callback<T, MF>);
}

// 状态方法返回非空上下文时结束请求，默认同时回收请求实例。
template <typename T, Context*(T::*MF)(int*), bool destroy=true>
librados::AioCompletion *create_rados_callback(T *obj) {
  return librados::Rados::aio_create_completion(
    obj, &detail::rados_state_callback<T, MF, destroy>);
}

// 将指定方法包装为 Context，未指定时调用对象的 complete。
template <typename T, void(T::*MF)(int) = &T::complete>
Context *create_context_callback(T *obj) {
  return new detail::C_CallbackAdapter<T, MF>(obj);
}

// 状态方法可延后最终通知，调用者可选择保留终态请求。
template <typename T, Context*(T::*MF)(int*), bool destroy=true>
Context *create_context_callback(T *obj) {
  return new detail::C_StateCallbackAdapter<T, MF, destroy>(obj);
}

//for reference counting objects
// 普通回调可额外携带一份引用，直到目标方法执行完毕。
template <typename T, void(T::*MF)(int) = &T::complete>
Context *create_context_callback(T *obj, RefCountedPtr refptr) {
  return new detail::C_RefCallbackAdapter<T, MF>(obj, refptr);
}

// 状态回调持有额外引用，同时沿用终态自动销毁请求的约定。
template <typename T, Context*(T::*MF)(int*)>
Context *create_context_callback(T *obj, RefCountedPtr refptr) {
  return new detail::C_RefStateCallbackAdapter<T, MF>(obj, refptr);
}

//for objects that don't inherit from RefCountedObj, to handle unit tests
template <typename T, void(T::*MF)(int) = &T::complete, typename R>
typename std::enable_if<not std::is_base_of<RefCountedPtr, R>::value, Context*>::type
create_context_callback(T *obj, R *refptr) {
  return new detail::C_CallbackAdapter<T, MF>(obj);
}

template <typename T, Context*(T::*MF)(int*), typename R, bool destroy=true>
typename std::enable_if<not std::is_base_of<RefCountedPtr, R>::value, Context*>::type
create_context_callback(T *obj, R *refptr) {
  return new detail::C_StateCallbackAdapter<T, MF, destroy>(obj);
}

// 通过镜像操作队列移交回调，使缓存层能在持锁时交出结果而不内联执行上层逻辑。
template <typename I>
Context *create_async_context_callback(I &image_ctx, Context *on_finish) {
  // use async callback to acquire a clean lock context
  return new detail::C_AsyncCallback<
    typename std::decay<decltype(*image_ctx.op_work_queue)>::type>(
      image_ctx.op_work_queue, on_finish);
}

// 由调用方指定接收队列，回调和结果一起移交。
template <typename WQ>
Context *create_async_context_callback(WQ *work_queue, Context *on_finish) {
  // use async callback to acquire a clean lock context
  return new detail::C_AsyncCallback<WQ>(work_queue, on_finish);
}

// 向需要具体 ImageCtx 指针的完成接口透传当前镜像。
// TODO: temporary until AioCompletion supports templated ImageCtx
inline ImageCtx *get_image_ctx(ImageCtx *image_ctx) {
  return image_ctx;
}

// 取得默认镜像特性的位掩码。
uint64_t get_rbd_default_features(CephContext* cct);

// 按正数字节粒度推进扫描，返回真时取走写段并按新游标重置累计状态。
bool calc_sparse_extent(const bufferptr &bp,
                        size_t sparse_size,
                        uint64_t length,
                        size_t *write_offset,
                        size_t *write_length,
                        size_t *offset);

template <typename I>
inline ZTracer::Trace create_trace(const I &image_ctx, const char *trace_name,
				   const ZTracer::Trace &parent_trace) {
  if (parent_trace.valid()) {
    return ZTracer::Trace(trace_name, &image_ctx.trace_endpoint, &parent_trace);
  }
  return ZTracer::Trace();
}

// 仅在元数据键含有非空配置名时写出剥离前缀后的名称。
bool is_metadata_config_override(const std::string& metadata_key,
                                 std::string* config_key);

// 在同一连接上按池标识创建上下文，省略命名空间时继承源值。
int create_ioctx(librados::IoCtx& src_io_ctx, const std::string& pool_desc,
                 int64_t pool_id,
                 const std::optional<std::string>& pool_namespace,
                 librados::IoCtx* dst_io_ctx);

// 转换互斥的静默选项，遇到未知位或冲突组合返回参数错误。
int snap_create_flags_api_to_internal(CephContext *cct, uint32_t api_flags,
                                      uint64_t *internal_flags);

// 用镜像配置决定单镜像快照的默认公开标志。
uint32_t get_default_snap_create_flags(ImageCtx *ictx);
// 用组上下文所属的配置决定组快照的默认公开标志。
uint32_t get_default_snap_create_flags(librados::IoCtx& group_ioctx);

// 从写快照序号和列表构造独立副本，缺省时返回空上下文。
SnapContext get_snap_context(
    const std::optional<
      std::pair<std::uint64_t,
                std::vector<std::uint64_t>>>& write_snap_context);

// 分配进程内请求序号，配合客户端标识关联远端进度和完成通知。
uint64_t reserve_async_request_id();

// 判断字符串是否采用 MON 配置键引用形式。
bool is_config_key_uri(const std::string& uri);
// 查询引用指向的配置值，失败时输出保持原值。
int get_config_key(librados::Rados& rados, const std::string& uri,
                   std::string* value);

} // namespace util
} // namespace librbd

#endif // CEPH_LIBRBD_UTILS_H
