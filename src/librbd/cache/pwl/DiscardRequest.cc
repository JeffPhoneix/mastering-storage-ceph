// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <filesystem>

#include "common/dout.h"
#include "common/errno.h"
#include "common/hostname.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/cache/pwl/DiscardRequest.h"

#include "librbd/cache/pwl/ImageCacheState.h"

#include "librbd/cache/Types.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"


#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl:DiscardRequest: " \
                           << this << " " << __func__ << ": "

namespace fs = std::filesystem;

namespace librbd {
namespace cache {
namespace pwl {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;

// 插件的整缓存丢弃钩子创建请求，生命周期延续至最终通知。
template <typename I>
DiscardRequest<I>* DiscardRequest<I>::create(
    I &image_ctx,
    plugin::Api<I>& plugin_api,
    Context *on_finish) {
  return new DiscardRequest(image_ctx, plugin_api, on_finish);
}

// 保存借用的镜像接口，将上层回调转到镜像工作队列。
template <typename I>
DiscardRequest<I>::DiscardRequest(
    I &image_ctx,
    plugin::Api<I>& plugin_api,
    Context *on_finish)
  : m_image_ctx(image_ctx),
    m_plugin_api(plugin_api),
    m_on_finish(create_async_context_callback(image_ctx, on_finish)),
    m_error_result(0) {
}

// 先定位本地文件，清除元数据后将失去路径依据。
template <typename I>
void DiscardRequest<I>::send() {
  delete_image_cache_file();
}

// 按已有状态尝试删除文件，不打开日志池或回放脏数据。
template <typename I>
void DiscardRequest<I>::delete_image_cache_file() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 宽松读取缓存描述，缺少内容时不会按当前配置创建新状态。
  m_cache_state = ImageCacheState<I>::get_image_cache_state(&m_image_ctx, m_plugin_api);
  // 无记录可清时直接尝试清除镜像头的脏缓存位。
  if (!m_cache_state) {
    remove_feature_bit();
    return;
  }
  // 只有记录声明文件存在、短主机名相同且路径存在时才删除。
  if (m_cache_state->present &&
      !m_cache_state->host.compare(ceph_get_short_hostname()) &&
      fs::exists(m_cache_state->path)) {
    std::error_code ec;
    // 用错误码接收删除结果，避免删除失败阻断后续元数据清理。
    fs::remove(m_cache_state->path, ec);
    // 删除报错只留日志，不计入最终错误。
    if (ec) {
      lderr(cct) << "failed to remove persistent cache file: " << ec.message()
                 << dendl;
      // not fatal
    }
  }

  // 即使文件在别的主机或已不存在，也继续移除镜像上的记录。
  remove_image_cache_state();
}

// 通过插件提交状态键删除，等待回调决定能否清位。
template <typename I>
void DiscardRequest<I>::remove_image_cache_state() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = DiscardRequest<I>;
  // 回调持有请求地址，状态对象保留到整个流程结束。
  Context *ctx = create_context_callback<klass, &klass::handle_remove_image_cache_state>(
    this);

  // 删除的是镜像元数据键，特性位另行修改。
  m_cache_state->clear_image_cache_state(ctx);
}

// 删除状态键的结果决定是否继续修改镜像头。
template <typename I>
void DiscardRequest<I>::handle_remove_image_cache_state(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 删除失败便停止，已删除的本地文件不会恢复。
  if (r < 0) {
    lderr(cct) << "failed to remove the image cache state: " << cpp_strerror(r)
               << dendl;
    // 保存元数据错误并让统一出口释放状态对象。
    save_result(r);
    finish();
    return;
  }

  // 状态键已清除，接着取消镜像的脏缓存标记。
  remove_feature_bit();
}

// 仅修改脏缓存位，并把同步调用结果交给统一收尾回调。
template <typename I>
void DiscardRequest<I>::remove_feature_bit() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 用掩码限制头对象修改范围，避免改动其他特性。
  uint64_t new_features = m_image_ctx.features & ~RBD_FEATURE_DIRTY_CACHE;
  uint64_t features_mask = RBD_FEATURE_DIRTY_CACHE;
  ldout(cct, 10) << "old_features=" << m_image_ctx.features
                 << ", new_features=" << new_features
                 << ", features_mask=" << features_mask
                 << dendl;

  // 根据镜像头标识向元数据池提交清位操作。
  int r = librbd::cls_client::set_features(&m_image_ctx.md_ctx, m_image_ctx.header_oid,
                                           new_features, features_mask);
  // 此处无条件更新本地副本，远端是否成功仍以返回码为准。
  m_image_ctx.features &= ~RBD_FEATURE_DIRTY_CACHE;
  using klass = DiscardRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_remove_feature_bit>(
    this);
  // 直接运行清位回调，回调结束时请求可能已释放。
  ctx->complete(r);
}

// 清位是最后一步，失败时不重建已移除的缓存状态。
template <typename I>
void DiscardRequest<I>::handle_remove_feature_bit(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 将头对象更新失败传给插件调用方。
  if (r < 0) {
    lderr(cct) << "failed to remove the feature bit: " << cpp_strerror(r)
               << dendl;
    save_result(r);
  }
  // 成功与失败共用同一释放路径。
  finish();
}

// 先回收缓存描述，再异步通知并自毁。
template <typename I>
void DiscardRequest<I>::finish() {
  // 未读到状态的路径没有描述对象需要释放。
  if (m_cache_state) {
    delete m_cache_state;
    m_cache_state = nullptr;
  }

  // 通知使用保存的错误码，随后不再访问请求成员。
  m_on_finish->complete(m_error_result);
  delete this;
}

} // namespace pwl
} // namespace cache
} // namespace librbd

template class librbd::cache::pwl::DiscardRequest<librbd::ImageCtx>;
