// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef LIBRBD_API_IO_H
#define LIBRBD_API_IO_H

#include "include/int_types.h"
#include "librbd/io/ReadResult.h"

namespace librbd {

struct ImageCtx;
namespace io { struct AioCompletion; }

namespace api {

// 将镜像数据区的字节请求交给分派器，同步接口也复用异步完成路径。
template<typename ImageCtxT = ImageCtx>
struct Io {
  // 等待读取结束，由结果容器接收按镜像偏移拼好的数据。
  static ssize_t read(ImageCtxT &image_ctx, uint64_t off, uint64_t len,
                      io::ReadResult &&read_result, int op_flags);
  // 写入成功返回裁剪后的字节数，失败返回负错误码。
  static ssize_t write(ImageCtxT &image_ctx, uint64_t off, uint64_t len,
                       bufferlist &&bl, int op_flags);
  // 按指定字节粒度丢弃范围，返回长度不表示实际回收空间。
  static ssize_t discard(ImageCtxT &image_ctx, uint64_t off, uint64_t len,
                         uint32_t discard_granularity_bytes);
  // 用给定模式重复覆盖目标范围，长度指总覆盖字节数。
  static ssize_t write_same(ImageCtxT &image_ctx, uint64_t off, uint64_t len,
                            bufferlist &&bl, int op_flags);
  // 清零策略由零写标志决定，普通操作标志另行传递。
  static ssize_t write_zeroes(ImageCtxT &image_ctx, uint64_t off, uint64_t len,
                              int zero_flags, int op_flags);
  // 仅在旧值匹配时写入，失配位置由下层通过指针回填。
  static ssize_t compare_and_write(ImageCtxT &image_ctx, uint64_t off,
                                   uint64_t len, bufferlist &&cmp_bl,
                                   bufferlist &&bl, uint64_t *mismatch_off,
                                   int op_flags);
  // 等待用户发起的刷新完成，成功返回零。
  static int flush(ImageCtxT &image_ctx);

  // 读结果的目标存储须保持有效至完成，原生异步模式可另发事件通知。
  static void aio_read(ImageCtxT &image_ctx, io::AioCompletion *c, uint64_t off,
                       uint64_t len, io::ReadResult &&read_result, int op_flags,
                       bool native_async);
  // 移交写缓冲区，调用方从完成对象取得最终状态。
  static void aio_write(ImageCtxT &image_ctx, io::AioCompletion *c,
                        uint64_t off, uint64_t len, bufferlist &&bl,
                        int op_flags, bool native_async);
  // 将粒度随丢弃请求下传，零允许处理对象内的部分区间。
  static void aio_discard(ImageCtxT &image_ctx, io::AioCompletion *c,
                          uint64_t off, uint64_t len,
                          uint32_t discard_granularity_bytes,
                          bool native_async);
  // 异步传递重复模式，由对象请求按条带取用。
  static void aio_write_same(ImageCtxT &image_ctx, io::AioCompletion *c,
                             uint64_t off, uint64_t len, bufferlist &&bl,
                             int op_flags, bool native_async);
  // 一次厚置备清零可能拆为多次写，共用一个对外完成信号。
  static void aio_write_zeroes(ImageCtxT &image_ctx, io::AioCompletion *c,
                               uint64_t off, uint64_t len, int zero_flags,
                               int op_flags, bool native_async);
  // 比较和替换缓冲区一起移交，失配输出须存活至完成。
  static void aio_compare_and_write(ImageCtxT &image_ctx, io::AioCompletion *c,
                                    uint64_t off, uint64_t len,
                                    bufferlist &&cmp_bl, bufferlist &&bl,
                                    uint64_t *mismatch_off, int op_flags,
                                    bool native_async);
  // 从用户入口刷新，完成结果经调用方的完成对象返回。
  static void aio_flush(ImageCtxT &image_ctx, io::AioCompletion *c,
                        bool native_async);
};

} // namespace api
} // namespace librbd

// 同步和异步读写共用实现文件中针对常规镜像上下文的实例。
extern template class librbd::api::Io<librbd::ImageCtx>;

#endif // LIBRBD_API_IO_H
