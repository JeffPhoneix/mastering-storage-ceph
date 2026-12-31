// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_RWL_INIT_REQUEST_H
#define CEPH_LIBRBD_CACHE_RWL_INIT_REQUEST_H

class Context;

namespace librbd {

class ImageCtx;

namespace io { class ImageDispatchInterface; }

namespace plugin { template <typename> struct Api; }

namespace cache {

class ImageWritebackInterface;

namespace pwl {

template<typename>
class AbstractWriteLog;

template<typename>
class ImageCacheState;

// 取得镜像独占锁后，由此请求决定是否接入本机持久写日志。
template <typename ImageCtxT = ImageCtx>
class InitRequest {
public:
  // 创建尚未启动的请求，完成通知交回插件钩子。
  static InitRequest* create(
      ImageCtxT &image_ctx,
      librbd::cache::ImageWritebackInterface& image_writeback,
      plugin::Api<ImageCtxT>& plugin_api,
      Context *on_finish);

  // 从镜像特性和缓存元数据开始选择后端。
  void send();

private:

  /**
   * @verbatim
   *
   * Init request goes through the following state machine:
   *
   * <start>
   *    |
   *    v
   * GET_IMAGE_CACHE_STATE
   *    |
   *    v
   * INIT_IMAGE_CACHE
   *    |
   *    v
   * SET_FEATURE_BIT * * * > CLOSE_IMAGE_CACHE
   *    |                         |
   *    v                         |
   * <finish> <-------------------/
   *
   * @endverbatim
   */

  // 将最终回调包装为异步通知，允许无缓存路径直接结束。
  InitRequest(ImageCtxT &image_ctx,
              librbd::cache::ImageWritebackInterface& image_writeback,
	      plugin::Api<ImageCtxT>& plugin_api,
              Context *on_finish);

  // 借用镜像上下文访问头对象和分发器。
  ImageCtxT &m_image_ctx;
  // 供日志将未命中读和脏写送往缓存层之后。
  librbd::cache::ImageWritebackInterface& m_image_writeback;
  // 借用插件接口查询特性并更新镜像元数据。
  plugin::Api<ImageCtxT>& m_plugin_api;
  // 选择后端后才赋值，初始化失败时由请求销毁。
  AbstractWriteLog<ImageCtxT> *m_image_cache;
  // 保存包装后的独占锁钩子完成通知。
  Context *m_on_finish;

  // 零也表示正常跳过缓存，负值记录首个错误。
  int m_error_result;

  // 本类仅声明此检查，实际启用判断由状态工厂执行。
  bool is_pwl_enabled();

  // 区分不启用、恢复旧日志和新建日志。
  void get_image_cache_state();

  // 请求后端打开日志池并发布初始状态。
  void init_image_cache();
  // 初始化成功才进入镜像特性更新阶段。
  void handle_init_image_cache(int r);

  // 仅对镜像头的脏缓存位发起修改。
  void set_feature_bit();
  // 处理置位结果并将缓存适配器注册到镜像分发器。
  void handle_set_feature_bit(int r);

  // 置位失败时启动已打开日志的关闭流程。
  void shutdown_image_cache();
  // 关闭回调负责释放缓存并结束请求。
  void handle_shutdown_image_cache(int r);

  // 通知上层后销毁本请求，后续不得再引用它。
  void finish();

  // 后续清理结果不得覆盖先前记录的失败。
  void save_result(int result) {
    // 仅在尚无错误时接受负返回值。
    if (m_error_result == 0 && result < 0) {
      m_error_result = result;
    }
  }
};

} // namespace pwl
} // namespace cache
} // namespace librbd

extern template class librbd::cache::pwl::InitRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CACHE_RWL_INIT_REQUEST_H
