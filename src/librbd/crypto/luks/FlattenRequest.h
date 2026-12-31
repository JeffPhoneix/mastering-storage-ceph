// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_LUKS_FLATTEN_REQUEST_H
#define CEPH_LIBRBD_CRYPTO_LUKS_FLATTEN_REQUEST_H

#include "librbd/ImageCtx.h"

namespace librbd {

namespace crypto {
namespace luks {

// 在对象扁平化之后重写子镜像加密头，完成后外层才能继续解除父子关系。
template <typename I>
class FlattenRequest {
public:
    // 沿用镜像上下文持有加密格式的类型。
    using EncryptionFormat = decltype(I::encryption_format);

    // 创建由最终回调路径自行释放的请求。
    static FlattenRequest* create(I* image_ctx, Context* on_finish) {
      return new FlattenRequest(image_ctx, on_finish);
    }

    // 借用已加载加密格式的镜像和外层完成通知。
    FlattenRequest(I* image_ctx, Context* on_finish);
    // 从头区读取开始，写回成功后还要等待刷新。
    void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * READ_HEADER
   *    |
   *    v
   * WRITE_HEADER (replacing magic back from RBDL to LUKS if needed)
   *    |
   *    v
   * FLUSH
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */
    // 通过当前镜像的加密接口确定头区边界。
    I* m_image_ctx;
    // 将首个失败或最终刷新结果交回扁平化操作。
    Context* m_on_finish;
    // 保存按镜像顺序组装的头区字节，写回时移交给写请求。
    ceph::bufferlist m_bl;

    // 从头区零偏移读到加密数据起点之前。
    void read_header();
    // 判断是否需要恢复克隆标记，读取失败则终止。
    void handle_read_header(int r);
    // 将整个读回范围写入子镜像。
    void write_header();
    // 仅在写请求成功时提交内部刷新。
    void handle_write_header(int r);
    // 等待在途操作并向对象层发出刷新。
    void flush();
    // 将刷新失败也计入本次扁平化结果。
    void handle_flush(int r);
    // 通知外层后销毁请求，回调路径到此终止。
    void finish(int r);
};

} // namespace luks
} // namespace crypto
} // namespace librbd

extern template class librbd::crypto::luks::FlattenRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CRYPTO_LUKS_FLATTEN_REQUEST_H
