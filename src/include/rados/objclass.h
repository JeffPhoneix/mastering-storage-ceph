// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OBJCLASS_OBJCLASS_PUBLIC_H
#define CEPH_OBJCLASS_OBJCLASS_PUBLIC_H

#ifdef __cplusplus

#include "buffer.h"
#include "cls_traits.hpp"

extern "C" {
#endif

// 让动态装载器能从对象类共享库找到初始化入口。
#define CEPH_CLS_API [[gnu::visibility("default")]]

// 同时定义带版本号的符号和可分别读取的主次版本。
#define CLS_VER(maj,min) \
int __cls_ver__## maj ## _ ##min = 0; \
int __cls_ver_maj = maj; \
int __cls_ver_min = min;

// 把类名写入符号和字符串，便于按名称识别对象类。
#define CLS_NAME(name) \
int __cls_name__## name = 0; \
const char *__cls_name = #name;

// 各共享库都以固定名称提供注册入口，加载时才执行其中的方法登记。
#define CLS_INIT(name) \
CEPH_CLS_API void __cls_init()

#define CLS_LOG(level, fmt, ...)                                        \
  cls_log(level, "<cls> %s:%d: " fmt, __FILE__, __LINE__, ##__VA_ARGS__)
#define CLS_ERR(fmt, ...) CLS_LOG(0, fmt, ##__VA_ARGS__)

// 初始化函数建立类与方法的绑定，实际对象请求稍后才调用方法。
/**
 * Initialize a class.
 */
void __cls_init();

// 注册时取得 ClassHandler 管理的类记录，后续方法登记复用该句柄。
/**
 * @typdef cls_handle_t
 *
 * A handle for interacting with the object class.
 */
typedef void *cls_handle_t;

// 标识类的方法表中的一项，可用于注销该方法。
/**
 * @typedef cls_method_handle_t
 *
 * A handle for interacting with the method of the object class.
 */
typedef void *cls_method_handle_t;

// 仅在方法执行期间借用当前 PG 操作上下文，子操作沿用同一请求。
/**
 * @typedef cls_method_context_t
 *
 * A context for the method of the object class.
 */
typedef void* cls_method_context_t;

/*class utils*/
extern int cls_log(int level, const char *format, ...)
  __attribute__((__format__(printf, 2, 3)));

/* class registration api */
// 按名称注册并回填类句柄，返回一表示取得了非空句柄，零表示失败。
extern int cls_register(const char *name, cls_handle_t *handle);

// 下方 C++ 方法回调从 inbl 取参数，把结果写入 outbl 并返回执行状态。
// ClassRegistrar 的构造函数把已注册的类句柄保存在 h_class，ClassDef 限定可接受的方法定义。
// register_cxx_method 通过 FlagTraits 从 Tag 取读写等标志，再把方法名和回调交给类记录。
// 底层仅在 handle 非空时回填方法句柄，注册器的 void 接口不转交底层成功标志。
// cls_cxx_create 按 exclusive 决定是否排斥已有对象，cls_cxx_remove 在当前请求内安排删除。
// cls_cxx_stat 成功后按需返回字节数和秒级修改时间，解码失败返回 -EIO。
// cls_cxx_read 按字节偏移和长度同步读取，成功时返回输出缓冲区的实际字节数。
// cls_cxx_write 把输入和字节范围交给当前 PG 执行，返回值不代表整个请求已落盘。
// cls_cxx_getxattr 成功时返回属性值的字节数，cls_cxx_setxattr 按输入缓冲区长度写入二进制值。
// cls_cxx_map_get_val 查不到指定键返回 -ENOENT，解码失败返回 -EIO。
// cls_cxx_map_set_val 将单个键值对编码为当前对象的 OMAP 更新。
#ifdef __cplusplus
}

/**
 * @typedef cls_method_cxx_call_t
 *
 */
typedef int (*cls_method_cxx_call_t)(cls_method_context_t ctx,
    class ceph::buffer::list *inbl, class ceph::buffer::list *outbl);

/**
 * Register a method.
 *
 * @param hclass
 * @param method
 * @param flags
 * @param class_call
 * @param handle
 */
namespace detail {
extern int cls_register_cxx_method_impl(cls_handle_t hclass, const char *method, int flags,
                                   cls_method_cxx_call_t class_call, cls_method_handle_t *handle);
}

template <typename ClassDef>
struct ClassRegistrar {
  cls_handle_t h_class;

  ClassRegistrar(cls_handle_t h) : h_class(h) {}

  template <typename Tag>
  void register_cxx_method(const ClsMethod<Tag, ClassDef>& method_def,
                    cls_method_cxx_call_t class_call,
                    cls_method_handle_t* handle) {

    int flags = FlagTraits<Tag>::value;
    detail::cls_register_cxx_method_impl(h_class, method_def.name, flags, class_call, handle);
  }
};

/**
 * Create an object.
 *
 * @param hctx
 * @param exclusive
 */
extern int cls_cxx_create(cls_method_context_t hctx, bool exclusive);

/**
 * Remove an object.
 *
 * @param hctx
 */
extern int cls_cxx_remove(cls_method_context_t hctx);

/**
 * Check on the status of an object.
 *
 * @param hctx
 * @param size
 * @param mtime
 */
extern int cls_cxx_stat(cls_method_context_t hctx, uint64_t *size, time_t *mtime);

/**
 * Read contents of an object.
 *
 * @param hctx
 * @param ofs
 * @param len
 * @param bl
 */
extern int cls_cxx_read(cls_method_context_t hctx, int ofs, int len, ceph::bufferlist *bl);

/**
 * Write to the object.
 *
 * @param hctx
 * @param ofs
 * @param len
 * @param bl
 */
extern int cls_cxx_write(cls_method_context_t hctx, int ofs, int len, ceph::bufferlist *bl);

/**
 * Get xattr of the object.
 *
 * @param hctx
 * @param name
 * @param outbl
 */
extern int cls_cxx_getxattr(cls_method_context_t hctx, const char *name,
                            ceph::bufferlist *outbl);

/**
 * Set xattr of the object.
 *
 * @param hctx
 * @param name
 * @param inbl
 */
extern int cls_cxx_setxattr(cls_method_context_t hctx, const char *name,
                            ceph::bufferlist *inbl);

/**
 * Get value corresponding to a key from the map.
 *
 * @param hctx
 * @param key
 * @param outbl
 */
extern int cls_cxx_map_get_val(cls_method_context_t hctx,
                               const std::string &key, ceph::bufferlist *outbl);

/**
 * Set value corresponding to a key in the map.
 *
 * @param hctx
 * @param key
 * @param inbl
 */
extern int cls_cxx_map_set_val(cls_method_context_t hctx,
                               const std::string &key, ceph::bufferlist *inbl);

#endif

#endif
