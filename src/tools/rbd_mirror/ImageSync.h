// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_SYNC_H
#define RBD_MIRROR_IMAGE_SYNC_H

#include "include/int_types.h"
#include "librbd/ImageCtx.h"
#include "librbd/Types.h"
#include "common/ceph_mutex.h"
#include "tools/rbd_mirror/CancelableRequest.h"
#include "tools/rbd_mirror/image_sync/Types.h"

class Context;
namespace journal { class Journaler; }
namespace librbd { template <typename> class DeepCopyRequest; }

namespace rbd {
namespace mirror {

class ProgressContext;
template <typename> class InstanceWatcher;
template <typename> class Threads;

namespace image_sync { struct SyncPointHandler; }

// 日志镜像引导时按远端快照复制基线，完成后由上层启动持续回放。
template <typename ImageCtxT = librbd::ImageCtx>
class ImageSync : public CancelableRequest {
public:
  // 创建可取消请求，调用者若要保留取消入口需另持引用。
  static ImageSync* create(
      Threads<ImageCtxT>* threads,
      ImageCtxT *local_image_ctx,
      ImageCtxT *remote_image_ctx,
      const std::string &local_mirror_uuid,
      image_sync::SyncPointHandler* sync_point_handler,
      InstanceWatcher<ImageCtxT> *instance_watcher,
      ProgressContext *progress_ctx,
      Context *on_finish) {
    return new ImageSync(threads, local_image_ctx, remote_image_ctx,
                         local_mirror_uuid, sync_point_handler,
                         instance_watcher, progress_ctx, on_finish);
  }

  // 借用两端已打开的镜像和同步点处理器，完成回调交给基类。
  ImageSync(
      Threads<ImageCtxT>* threads,
      ImageCtxT *local_image_ctx,
      ImageCtxT *remote_image_ctx,
      const std::string &local_mirror_uuid,
      image_sync::SyncPointHandler* sync_point_handler,
      InstanceWatcher<ImageCtxT> *instance_watcher,
      ProgressContext *progress_ctx,
      Context *on_finish);
  // 销毁前深复制和定时更新均须退出。
  ~ImageSync() override;

  // 先向领导实例申请同步名额。
  void send() override;
  // 标记取消并尝试中断当前阶段，最终结果仍由完成回调交付。
  void cancel() override;

protected:
  // 进入复制准备后，结束时还要通知观察者清理同步登记。
  void finish(int r) override;

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * NOTIFY_SYNC_REQUEST
   *    |
   *    v
   * PRUNE_CATCH_UP_SYNC_POINT
   *    |
   *    v
   * CREATE_SYNC_POINT (skip if already exists and
   *    |               not disconnected)
   *    v
   * COPY_IMAGE . . . . . . . . . . . . . .
   *    |                                 .
   *    v                                 .
   * FLUSH_SYNC_POINT                     .
   *    |                                 . (image sync canceled)
   *    v                                 .
   * PRUNE_SYNC_POINTS                    .
   *    |                                 .
   *    v                                 .
   * <finish> < . . . . . . . . . . . . . .
   *
   * @endverbatim
   */

  // 将深复制的连续对象进度转交给同步点更新逻辑。
  class ImageCopyProgressHandler;

  // 借用工作队列和受定时器锁保护的计时服务。
  Threads<ImageCtxT>* m_threads;
  // 本地写入目标，其镜像标识也用作同步请求键。
  ImageCtxT *m_local_image_ctx;
  // 在远端源镜像上创建、查找和清理同步快照。
  ImageCtxT *m_remote_image_ctx;
  // 本地镜像站点的标识参与构造远端快照名。
  std::string m_local_mirror_uuid;
  // 由引导请求管理，负责读取和提交日志客户端的同步元数据。
  image_sync::SyncPointHandler* m_sync_point_handler;
  // 通过实例间通知申请和释放同步名额。
  InstanceWatcher<ImageCtxT> *m_instance_watcher;
  // 可空的阶段报告接口，不承担断点保存。
  ProgressContext *m_progress_ctx;

  // 串行化取消、深复制指针交接和进度更新状态。
  ceph::mutex m_lock;
  // 取消后保持置位，供尚未启动复制的回调复查。
  bool m_canceled = false;

  // 额外持有在途复制请求的引用，完成时清空取消入口。
  librbd::DeepCopyRequest<ImageCtxT> *m_image_copy_request = nullptr;
  // 每轮深复制独享的回调适配器，由复制完成路径删除。
  ImageCopyProgressHandler *m_image_copy_prog_handler = nullptr;

  // 已送出进度更新时，复制完成路径必须让出最终提交权。
  bool m_updating_sync_point = false;
  // 非空表示下一次检查已排入定时器，复制结束时撤销。
  Context *m_update_sync_ctx = nullptr;
  // 两次进度检查之间的等待秒数，从上一次更新回调开始算。
  double m_update_sync_point_interval;
  // 最近上报的连续完成对象数，减一才是可恢复的对象编号。
  uint64_t m_image_copy_object_no = 0;
  // 同一次回调给出的对象总数，单位为对象。
  uint64_t m_image_copy_object_count = 0;

  // 深复制维护的快照序号映射，随同步点一起提交。
  librbd::SnapSeqs m_snap_seqs_copy;
  // 本轮操作的同步点副本，队首限定当前复制范围。
  image_sync::SyncPoints m_sync_points_copy;

  // 异步进度更新尚未返回时暂存复制结果，零表示没有复制错误。
  int m_ret_val = 0;

  // 用本地镜像标识登记同步申请。
  void send_notify_sync_request();
  // 启动回调成功后复查取消状态，再进入断点检查。
  void handle_notify_sync_request(int r);

  // 重新引导时清除无效主同步点及多余追赶点。
  void send_prune_catch_up_sync_point();
  // 裁剪成功后才能决定复用还是新建快照。
  void handle_prune_catch_up_sync_point(int r);

  // 没有可复用的同步点时才创建远端快照。
  void send_create_sync_point();
  // 创建失败直接结束本次同步。
  void handle_create_sync_point(int r);

  // 本文件只声明对象数更新入口，当前复制路径直接提交同步点。
  void send_update_max_object_count();
  // 对应的独立对象数回调在本实现中没有调用点。
  void handle_update_max_object_count(int r);

  // 解析队首快照范围并从已记录对象之后继续复制。
  void send_copy_image();
  // 回收复制资源，与在途进度更新协调收尾。
  void handle_copy_image(int r);
  // 接收连续完成数和总数，合并更新期间到达的新进度。
  void handle_copy_image_update_progress(uint64_t object_no,
                                         uint64_t object_count);
  // 持锁检查进度是否前移，按需发起一次元数据更新。
  void send_update_sync_point();
  // 复制仍在进行时安排下一次检查，否则接管最终提交。
  void handle_update_sync_point(int r);

  // 复制成功后强制提交末尾位置，即使周期更新没有触发。
  void send_flush_sync_point();
  // 只有最终提交成功才允许清理同步点。
  void handle_flush_sync_point(int r);

  // 以本轮已完成的语义移除队首并更新远端记录。
  void send_prune_sync_points();
  // 仍有同步点时继续复制，否则向引导请求报成功。
  void handle_prune_sync_points(int r);

  // 为可选的进度报告统一添加同步阶段前缀。
  void update_progress(const std::string &description);
};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::ImageSync<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_SYNC_H
