// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_SHUT_DOWN_CRYPTO_REQUEST_H
#define CEPH_LIBRBD_CRYPTO_SHUT_DOWN_CRYPTO_REQUEST_H

#include "librbd/ImageCtx.h"

struct Context;

namespace librbd {

class ImageCtx;

namespace crypto {

// 从当前镜像向祖先逐层卸载，先撤下分派层再释放它借用的接口。
template <typename I>
class ShutDownCryptoRequest {
public:
    // 创建跨越各层关闭回调的单个请求。
    static ShutDownCryptoRequest* create(I* image_ctx, Context* on_finish) {
      return new ShutDownCryptoRequest(image_ctx, on_finish);
    }

    // 记录起始镜像及全链共用的完成通知。
    ShutDownCryptoRequest(I* image_ctx, Context* on_finish);

    // 启动第一层卸载。
    void send();
    // 检查当前层是否存在，存在时交给对象分派器关闭。
    void shut_down_object_dispatch();
    // 接收单层关闭结果，失败时停止向上遍历。
    void handle_shut_down_object_dispatch(int r);
    // 成功则释放当前格式并尝试父层，最终通知后自销毁。
    void finish(int r);

private:
    // 借用当前层镜像指针，每次成功后向父链移动。
    I* m_image_ctx;
    // 仅在遇到错误或遍历结束后完成。
    Context* m_on_finish;
};

} // namespace crypto
} // namespace librbd

extern template class librbd::crypto::ShutDownCryptoRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CRYPTO_SHUT_DOWN_CRYPTO_REQUEST_H
