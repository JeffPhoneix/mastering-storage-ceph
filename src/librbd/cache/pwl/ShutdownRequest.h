// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_RWL_SHUTDOWN_REQUEST_H
#define CEPH_LIBRBD_CACHE_RWL_SHUTDOWN_REQUEST_H

class Context;

namespace librbd {

class ImageCtx;

namespace plugin { template <typename> struct Api; }

namespace cache {
namespace pwl {

template<typename>
class AbstractWriteLog;

template<typename>
class ImageCacheState;

// 按缓存停机、清除脏标志、删除状态的顺序关闭，失败时停止后续步骤。
template <typename ImageCtxT = ImageCtx>
class ShutdownRequest {
public:
  // 创建由完成路径自行销毁的请求，调用者随后启动它。
  static ShutdownRequest* create(
      ImageCtxT &image_ctx,
      AbstractWriteLog<ImageCtxT> *image_cache,
      plugin::Api<ImageCtxT>& plugin_api,
      Context *on_finish);

  // 从缓存停机开始，最终结果通过创建时提供的回调返回。
  void send();

private:

  /**
   * @verbatim
   *
   * Shutdown request goes through the following state machine:
   *
   * <start>
   *    |
   *    v
   * SHUTDOWN_IMAGE_CACHE
   *    |
   *    v
   * REMOVE_IMAGE_FEATURE_BIT
   *    |
   *    v
   * REMOVE_IMAGE_CACHE_STATE
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 保存关闭目标并将外部通知包装为异步回调。
  ShutdownRequest(ImageCtxT &image_ctx,
    AbstractWriteLog<ImageCtxT> *image_cache,
    plugin::Api<ImageCtxT>& plugin_api,
    Context *on_finish);

  // 借用镜像上下文访问镜像头、特性位和工作队列。
  ImageCtxT &m_image_ctx;
  // 非空时等待缓存停机成功才在本请求内删除实例。
  AbstractWriteLog<ImageCtxT> *m_image_cache;
  // 删除镜像持久缓存状态时使用的插件接口。
  plugin::Api<ImageCtxT>& m_plugin_api;
  // 最终通知交给镜像工作队列，避免在关闭栈内直接调用上层。
  Context *m_on_finish;

  // 零表示尚无错误，负值保留首个失败原因。
  int m_error_result;

  // 对空缓存直接结束，否则等待写日志关闭。
  void send_shutdown_image_cache();
  // 停机成功才销毁缓存并尝试清除镜像脏标志。
  void handle_shutdown_image_cache(int r);

  // 只请求更改镜像头中的脏缓存位。
  void send_remove_feature_bit();
  // 检查镜像头更新结果，失败时保留缓存状态元数据。
  void handle_remove_feature_bit(int r);

  // 通过插件异步删除持久缓存状态键。
  void send_remove_image_cache_state();
  // 记录删除错误后统一结束，不回滚先前的特性更新。
  void handle_remove_image_cache_state(int r);

  // 将保存的结果交给外层回调后释放本请求。
  void finish();

  // 防止后续状态覆盖最早的失败原因。
  void save_result(int result) {
    // 仅首次负返回值能替换初始成功值。
    if (m_error_result == 0 && result < 0) {
      m_error_result = result;
    }
  }
};

} // namespace pwl
} // namespace cache
} // namespace librbd

extern template class librbd::cache::pwl::ShutdownRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CACHE_RWL_SHUTDOWN_REQUEST_H
