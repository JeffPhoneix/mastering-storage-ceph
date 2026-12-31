// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ShutDownCryptoRequest.h"

#include "common/dout.h"
#include "common/errno.h"
#include "librbd/Utils.h"
#include "librbd/crypto/CryptoObjectDispatch.h"
#include "librbd/crypto/EncryptionFormat.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/io/ObjectDispatcherInterface.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::crypto::ShutDownCryptoRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace crypto {

using librbd::util::create_context_callback;

// 保存卸载起点，遍历父链时沿用同一完成回调。
template <typename I>
ShutDownCryptoRequest<I>::ShutDownCryptoRequest(I* image_ctx,
                                                Context* on_finish)
    : m_image_ctx(image_ctx), m_on_finish(on_finish) {}

// 从调用者指定的镜像开始撤下加密层。
template <typename I>
void ShutDownCryptoRequest<I>::send() {
  shut_down_object_dispatch();
}

// 先让对象分派器停止向当前加密层转交新请求。
template <typename I>
void ShutDownCryptoRequest<I>::shut_down_object_dispatch() {
  // 未注册加密层也按本层成功收尾，仍需检查父镜像。
  if (!m_image_ctx->io_object_dispatcher->exists(
          io::OBJECT_DISPATCH_LAYER_CRYPTO)) {
    finish(0);
    return;
  }

  // 绑定当前层的关闭通知，此时格式仍由镜像持有。
  auto ctx = create_context_callback<
          ShutDownCryptoRequest<I>,
          &ShutDownCryptoRequest<I>::handle_shut_down_object_dispatch>(this);

  // 分派器移除注册项并等待受跟踪的分派调用退出，再关闭和销毁该层。
  m_image_ctx->io_object_dispatcher->shut_down_dispatch(
          io::OBJECT_DISPATCH_LAYER_CRYPTO, ctx);
}

// 接收分派器完成通知，保留原状态供收尾判断。
template <typename I>
void ShutDownCryptoRequest<I>::handle_shut_down_object_dispatch(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 关闭出错时不在此重试或重新注册。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "failed to shut down object dispatch: "
                            << cpp_strerror(r) << dendl;
  }

  // 由统一路径决定是否允许释放格式。
  finish(r);
}

// 逐层释放，后续层失败不会恢复已卸载的子层。
template <typename I>
void ShutDownCryptoRequest<I>::finish(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 仅成功时清空本层格式，失败直接通知调用方。
  if (r == 0) {
    {
      // 与安装时使用同一把镜像独占锁，防止同时改写格式所有权。
      std::unique_lock image_locker{m_image_ctx->image_lock};
      // 分派层已退出或不存在，此时释放持有加密接口的格式。
      m_image_ctx->encryption_format.reset();
    }
    
    // 先释放本层锁再访问父层，避免递归持有多层镜像锁。
    if (m_image_ctx->parent != nullptr) {
      // move to shutting down parent crypto
      // 将请求游标移到父镜像，保留最初的完成通知。
      m_image_ctx = m_image_ctx->parent;
      // 父层可能同步完成并销毁本请求，发起后立即返回。
      shut_down_object_dispatch();
      return;
    }
  }

  // 在链尾或首个失败处只通知一次。
  m_on_finish->complete(r);
  // 所有后续步骤均已结束，释放遍历请求。
  delete this;
}

} // namespace crypto
} // namespace librbd

template class librbd::crypto::ShutDownCryptoRequest<librbd::ImageCtx>;
