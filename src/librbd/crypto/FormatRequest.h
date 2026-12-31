// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_FORMAT_REQUEST_H
#define CEPH_LIBRBD_CRYPTO_FORMAT_REQUEST_H

#include "include/rbd/librbd.hpp"
#include "librbd/ImageCtx.h"

struct Context;

namespace librbd {

class ImageCtx;

namespace crypto {

// 协调旧层卸载、格式头创建和刷新，最终向镜像接口报告一次结果。
template <typename I>
class FormatRequest {
public:
    // 沿用镜像持有格式的独占指针类型。
    using EncryptionFormat = decltype(I::encryption_format);

    // 将新格式移入可跨回调存活的请求。
    static FormatRequest* create(
            I* image_ctx, EncryptionFormat format, Context* on_finish) {
      return new FormatRequest(image_ctx, std::move(format), on_finish);
    }

    // 保存目标和完成通知，构造阶段不写镜像。
    FormatRequest(I* image_ctx, EncryptionFormat format, Context* on_finish);
    // 检查日志特性与克隆限制，再决定是否卸载旧层。
    void send();
    // 仅在旧层成功退出后继续格式化。
    void handle_shutdown_crypto(int r);
    // 将格式头的创建交给具体格式实现。
    void format();
    // 依据创建结果决定是否提交刷新。
    void handle_format(int r);
    // 通过镜像分派链刷新格式写入。
    void flush();
    // 将刷新结果作为最终安装条件。
    void handle_flush(int r);
    // 按父镜像状态决定是否安装，再通知调用方并销毁请求。
    void finish(int r);

private:
    // 借用目标镜像，刷新和安装均针对它。
    I* m_image_ctx;

    // 请求持有待安装格式，未移交时随请求释放。
    EncryptionFormat m_format;
    // 唤醒等待格式化结果的调用者。
    Context* m_on_finish;
};

} // namespace crypto
} // namespace librbd

extern template class librbd::crypto::FormatRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CRYPTO_FORMAT_REQUEST_H
