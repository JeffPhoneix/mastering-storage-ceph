// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "LoadRequest.h"

#include "common/dout.h"
#include "common/errno.h"
#include "librbd/Utils.h"
#include "librbd/ImageCtx.h"
#include "librbd/crypto/EncryptionFormat.h"
#include "librbd/crypto/Types.h"
#include "librbd/crypto/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/Types.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::crypto::LoadRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace crypto {

using librbd::util::create_context_callback;

// 从第零项开始，首层必须使用调用者提供的格式。
template <typename I>
LoadRequest<I>::LoadRequest(
        I* image_ctx, std::vector<EncryptionFormat>&& formats,
        Context* on_finish) : m_image_ctx(image_ctx),
                              m_on_finish(on_finish),
                              m_format_idx(0),
                              m_is_current_format_assumed(false),
                              m_formats(std::move(formats)) {
}

// 在探测头部之前排除无效配置和不兼容镜像。
template <typename I>
void LoadRequest<I>::send() {
  // 没有首个格式便无法开始探测，也无配置可供克隆。
  if (m_formats.empty()) {
    lderr(m_image_ctx->cct) << "no encryption formats were specified" << dendl;
    finish(-EINVAL);
    return;
  }

  ldout(m_image_ctx->cct, 20) << "got " << m_formats.size() << " formats"
                              << dendl;

  // 目标已加载时返回已存在，避免重复注册同一分派层。
  if (m_image_ctx->encryption_format.get() != nullptr) {
    lderr(m_image_ctx->cct) << "encryption already loaded" << dendl;
    finish(-EEXIST);
    return;
  }

  // 用独立游标预查整条父链，保留原目标供后续刷新。
  auto ictx = m_image_ctx;
  // 逐层检查直到没有父镜像，即使后续可能提前遇到明文祖先。
  while (ictx != nullptr) {
    // 任一层启用日志都终止整个加载。
    if (ictx->test_features(RBD_FEATURE_JOURNALING)) {
      lderr(m_image_ctx->cct) << "cannot use encryption with journal."
                              << " image name: " << ictx->name << dendl;
      finish(-ENOTSUP);
      return;
    }
    ictx = ictx->parent;
  }

  // 从目标镜像开始匹配格式，先刷新其已有写入。
  m_current_image_ctx = m_image_ctx;
  flush();
}

// 以当前尚未安装新格式的视图发起内部刷新。
template <typename I>
void LoadRequest<I>::flush() {
  // 刷新回调负责决定能否开始探测。
  auto ctx = create_context_callback<
          LoadRequest<I>, &LoadRequest<I>::handle_flush>(this);
  // 用镜像异步完成对象跟踪刷新状态。
  auto aio_comp = io::AioCompletion::create_and_start(
    ctx, librbd::util::get_image_ctx(m_image_ctx), io::AIO_TYPE_FLUSH);
  // 从内部分派起点构造针对原目标的刷新请求。
  auto req = io::ImageDispatchSpec::create_flush(
    *m_image_ctx, io::IMAGE_DISPATCH_LAYER_INTERNAL_START, aio_comp,
    io::FLUSH_SOURCE_INTERNAL, {});
  // 提交后等待完成通知，父链探测尚未开始。
  req->send();
}

// 接收刷新结果并启动第一轮加载。
template <typename I>
void LoadRequest<I>::handle_flush(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 刷新报错时保留错误码，不读取头部或安装加密层。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "failed to flush image" << dendl;
    finish(r);
    return;
  }

  // 只有刷新未报错才使用首个格式探测目标。
  load();
}

// 每次只加载一层，回调返回后才推进下标。
template <typename I>
void LoadRequest<I>::load() {
  ldout(m_image_ctx->cct, 20) << "format_idx=" << m_format_idx << dendl;

  // 清除上一层的探测名，避免失败时误用旧结果。
  m_detected_format_name = "";
  // 绑定到当前请求，保留跨层遍历状态。
  auto ctx = create_context_callback<
          LoadRequest<I>, &LoadRequest<I>::handle_load>(this);
  // 将名称写入请求成员，使错误回调也能检查探测结论。
  m_formats[m_format_idx]->load(m_current_image_ctx, &m_detected_format_name,
                                ctx);
}

// 根据探测结果区分失败、明文边界和下一层加密镜像。
template <typename I>
void LoadRequest<I>::handle_load(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 负值可能表示推测格式未命中，先检查是否允许提前结束。
  if (r < 0) {
    // 仅推测配置且明确未识别格式时接受明文，显式配置失败仍须上报。
    if (m_is_current_format_assumed &&
        m_detected_format_name == UNKNOWN_FORMAT) {
      // encryption format was not detected, assume plaintext
      ldout(m_image_ctx->cct, 5) << "assuming plaintext for image "
                                 << m_current_image_ctx->name << dendl;
      // 去掉未加载的末项，安装时只遍历此前成功的层。
      m_formats.pop_back();
      // 不再向更远祖先探测，转入切换前的缓存失效。
      invalidate_cache();
      return;
    }

    lderr(m_image_ctx->cct) << "failed to load encryption. image name: "
                            << m_current_image_ctx->name << dendl;
    // 已识别格式的加载错误也走这里，不能当作明文继续。
    finish(r);
    return;
  }

  ldout(m_image_ctx->cct, 5) << "loaded format " << m_detected_format_name
                             << (m_is_current_format_assumed ? " (assumed)" : "")
                             << " for image " << m_current_image_ctx->name
                             << dendl;

  // 当前层已成功，下一项将与父镜像匹配。
  m_format_idx++;
  // 迁移源占据父链中的一个位置，需要额外的格式实例。
  if (!m_current_image_ctx->migration_info.empty()) {
    // prepend the format to use for the migration source image
    // it's done implicitly here because this image is moved to the
    // trash when migration is prepared
    // 迁移信息要求存在对应的源镜像。
    ceph_assert(m_current_image_ctx->parent != nullptr);
    ldout(m_image_ctx->cct, 20) << "under migration, cloning format" << dendl;
    // 将当前配置的副本插到下一项，保留其后显式配置的对应顺序。
    m_formats.insert(m_formats.begin() + m_format_idx,
                     m_formats[m_format_idx - 1]->clone());
  }

  // 镜像游标与已推进的格式下标同步。
  m_current_image_ctx = m_current_image_ctx->parent;
  // 仍有父镜像时继续为它选择配置。
  if (m_current_image_ctx != nullptr) {
    // move on to loading parent
    // 已无现成配置时才启用祖先格式推测。
    if (m_format_idx >= m_formats.size()) {
      // try to load next ancestor using the same format
      ldout(m_image_ctx->cct, 20) << "out of formats, cloning format" << dendl;
      // 克隆最后一项供下一层独立加载，避免覆盖当前层的密钥状态。
      m_formats.push_back(m_formats[m_formats.size() - 1]->clone());
      // 后续推测遇到未知头部时允许在该层停止。
      m_is_current_format_assumed = true;
    }

    // 发起下一轮异步探测，此时尚未注册任何新层。
    load();
  } else {
    // 父链已尽仍有多余配置时拒绝整批加载。
    if (m_formats.size() != m_format_idx) {
      lderr(m_image_ctx->cct) << "got " << m_formats.size()
                              << " encryption specs to load, "
                              << "but image has " << m_format_idx - 1
                              << " ancestors" << dendl;
      finish(-EINVAL);
      return;
    }

    // 配置与镜像全部匹配后再清理旧缓存。
    invalidate_cache();
  }
}

// 在安装新加密层前清除原目标旧视图的缓存内容。
template <typename I>
void LoadRequest<I>::invalidate_cache() {
  // 安装动作须等待失效回调，不能只等请求提交。
  auto ctx = create_context_callback<
          LoadRequest<I>, &LoadRequest<I>::handle_invalidate_cache>(this);
  // 从镜像分派器发起失效，具体缓存由相应分派层清理。
  // 镜像核心层会转交对象分派器，使对象缓存也能在启用解密前清理旧内容。
  m_image_ctx->io_image_dispatcher->invalidate_cache(ctx);
}

// 保留缓存失效的结果作为最终状态。
template <typename I>
void LoadRequest<I>::handle_invalidate_cache(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 失效失败时不允许发布已加载的格式。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "failed to invalidate image cache" << dendl;
  }

  // 成功与失败均交给统一收尾路径。
  finish(r);
}

// 只有全部前置步骤成功才逐层发布，失败则丢弃暂存格式。
template <typename I>
void LoadRequest<I>::finish(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 零状态才进入安装循环，避免探测中途失败却只启用部分镜像。
  if (r == 0) {
    // 从原目标重新遍历，探测游标可能已到链尾。
    auto ictx = m_image_ctx;
    // 按加载顺序遍历保留下来的格式，明文祖先没有对应项。
    for (auto& format : m_formats) {
      // 一次只锁定并安装当前镜像，整条链并非一次原子更新。
      util::set_crypto(ictx, std::move(format));
      // 每移交一个实例就前进到对应父镜像。
      ictx = ictx->parent;
    }
  }

  // 所有安装完成或失败路径确定后唤醒等待者。
  m_on_finish->complete(r);
  // 销毁请求，同时释放未移交的格式实例。
  delete this;
}

} // namespace crypto
} // namespace librbd

template class librbd::crypto::LoadRequest<librbd::ImageCtx>;
