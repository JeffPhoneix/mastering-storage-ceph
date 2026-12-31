// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PWL_SHUTDOWN_REQUEST_H
#define CEPH_LIBRBD_CACHE_PWL_SHUTDOWN_REQUEST_H

class Context;

namespace librbd {

class ImageCtx;
namespace plugin { template <typename> struct Api; }

namespace cache {

namespace pwl {

template<typename>
class ImageCacheState;

// 插件丢弃整个持久缓存时使用此请求，不涉及镜像区间的 discard。
template <typename ImageCtxT = ImageCtx>
class DiscardRequest {
public:
  // 分配自管理请求，完成结果交回插件调用方。
  static DiscardRequest* create(
      ImageCtxT &image_ctx,
      plugin::Api<ImageCtxT>& plugin_api,
      Context *on_finish);

  // 从尝试删除本机缓存文件开始清理。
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
   * REMOVE_IMAGE_CACHE_FILE
   *    |
   *    v
   * REMOVE_IMAGE_CACHE_STATE
   *    |
   *    v
   * REMOVE_IMAGE_FEATURE_BIT
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用镜像和插件接口，将完成通知包装为异步回调。
  DiscardRequest(ImageCtxT &image_ctx,
    plugin::Api<ImageCtxT>& plugin_api,
    Context *on_finish);

  // 提供镜像头位置和内存中的特性副本。
  ImageCtxT &m_image_ctx;
  // 查询后持有可空的缓存描述，由结束路径释放。
  ImageCacheState<ImageCtxT>* m_cache_state;
  // 用于通过镜像操作删除缓存状态键。
  plugin::Api<ImageCtxT>& m_plugin_api;
  // 接收整次清理结果的异步通知。
  Context *m_on_finish;

  // 只保留影响清理结果的首个负值。
  int m_error_result;

  // 仅尝试移除属于本机且存在的文件。
  void delete_image_cache_file();

  // 有状态记录时先请求清除元数据。
  void remove_image_cache_state();
  // 元数据删除失败时保留镜像头的特性位。
  void handle_remove_image_cache_state(int r);

  // 清除镜像头和本地副本中的脏缓存位。
  void remove_feature_bit();
  // 汇总头对象修改结果，结束清理。
  void handle_remove_feature_bit(int r);

  // 回收查询结果并通知调用方。
  void finish();

  // 文件删除错误不传入此处，元数据错误才参与汇总。
  void save_result(int result) {
    // 已有失败时保持原错误不变。
    if (m_error_result == 0 && result < 0) {
      m_error_result = result;
    }
  }

};

} // namespace pwl
} // namespace cache
} // namespace librbd

extern template class librbd::cache::pwl::DiscardRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CACHE_PWL_SHUTDOWN_REQUEST_H
