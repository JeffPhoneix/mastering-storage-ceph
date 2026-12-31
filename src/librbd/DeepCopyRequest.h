// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_DEEP_COPY_REQUEST_H
#define CEPH_LIBRBD_DEEP_COPY_REQUEST_H

#include "common/ceph_mutex.h"
#include "common/RefCountedObj.h"
#include "include/int_types.h"
#include "librbd/ImageCtx.h"
#include "librbd/Types.h"
#include "librbd/deep_copy/Types.h"

#include <map>
#include <vector>

class Context;

namespace librbd {

class ImageCtx;
namespace asio { struct ContextWQ; }

namespace deep_copy {

template <typename> class ImageCopyRequest;
template <typename> class SnapshotCopyRequest;
struct Handler;

}

// 串联快照、对象数据、对象映射和元数据复制，按引用计数管理寿命。
template <typename ImageCtxT = ImageCtx>
class DeepCopyRequest : public RefCountedObject {
public:
  // 只创建请求，调用方准备好映射表和进度接收者后再发送。
  static DeepCopyRequest* create(ImageCtxT *src_image_ctx,
                                 ImageCtxT *dst_image_ctx,
                                 librados::snap_t src_snap_id_start,
                                 librados::snap_t src_snap_id_end,
                                 librados::snap_t dst_snap_id_start,
                                 bool flatten,
                                 const deep_copy::ObjectNumber &object_number,
                                 asio::ContextWQ *work_queue,
                                 SnapSeqs *snap_seqs,
                                 deep_copy::Handler *handler,
                                 Context *on_finish) {
    return new DeepCopyRequest(src_image_ctx, dst_image_ctx, src_snap_id_start,
                               src_snap_id_end, dst_snap_id_start, flatten,
                               object_number, work_queue, snap_seqs, handler,
                               on_finish);
  }

  // 保存复制边界和续传位置，异步阶段共用调用方提供的资源。
  DeepCopyRequest(ImageCtxT *src_image_ctx, ImageCtxT *dst_image_ctx,
                  librados::snap_t src_snap_id_start,
                  librados::snap_t src_snap_id_end,
                  librados::snap_t dst_snap_id_start,
                  bool flatten, const deep_copy::ObjectNumber &object_number,
                  asio::ContextWQ *work_queue, SnapSeqs *snap_seqs,
                  deep_copy::Handler *handler, Context *on_finish);
  // 销毁前两个可取消的子请求都必须已解除登记。
  ~DeepCopyRequest();

  // 检查数据池及源快照，校验失败可能同步通知。
  void send();
  // 向活动的快照或数据复制请求转发取消，后续阶段没有同样的检查。
  void cancel();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * COPY_SNAPSHOTS
   *    |
   *    v
   * COPY_IMAGE . . . . . . . . . . . . . .
   *    |                                 .
   *    v                                 .
   * COPY_OBJECT_MAP (skip if object      .
   *    |             map disabled)       .
   *    v                                 .
   * REFRESH_OBJECT_MAP (skip if object   . (image copy canceled)
   *    |                map disabled)    .
   *    v                                 .
   * COPY_METADATA                        .
   *    |                                 .
   *    v                                 .
   * <finish> < . . . . . . . . . . . . . .
   *
   * @endverbatim
   */

  // 表示一组快照编号，元素为快照标识而非数组下标。
  typedef std::vector<librados::snap_t> SnapIds;
  // 以快照编号索引一组编号，实际跨镜像对应关系由外部序列表传入。
  typedef std::map<librados::snap_t, SnapIds> SnapMap;

  // 借用源镜像以检查快照和读取数据。
  ImageCtxT *m_src_image_ctx;
  // 借用目标镜像以写入副本并替换当前对象映射。
  ImageCtxT *m_dst_image_ctx;
  // 源起点为零表示没有作为基线的快照。
  librados::snap_t m_src_snap_id_start;
  // 源终点可为指定快照或代表当前版本的特殊值。
  librados::snap_t m_src_snap_id_end;
  // 增量复制在目标侧对应的起始快照。
  librados::snap_t m_dst_snap_id_start;
  // 为真时子请求需展平父镜像依赖。
  bool m_flatten;
  // 可选的最后已复制对象号，续传从下一号开始。
  deep_copy::ObjectNumber m_object_number;
  // 供快照子请求调度后续工作的借用队列。
  asio::ContextWQ *m_work_queue;
  // 由调用方持有，快照阶段填入源到目标的编号对应关系。
  SnapSeqs *m_snap_seqs;
  // 数据子请求借用它报告对象复制进度。
  deep_copy::Handler *m_handler;
  // 整个复制流程的单次结果接收者。
  Context *m_on_finish;

  // 以目标镜像所属集群作为请求上下文。
  CephContext *m_cct;
  // 协调取消标志与两个活动子请求指针的发布和撤回。
  ceph::mutex m_lock;
  // 一旦置真，在快照和数据阶段边界将成功转成取消。
  bool m_canceled = false;

  // 非空期间保留快照子请求引用供取消路径访问。
  deep_copy::SnapshotCopyRequest<ImageCtxT> *m_snapshot_copy_request = nullptr;
  // 数据阶段单独持有子请求，完成时释放。
  deep_copy::ImageCopyRequest<ImageCtxT> *m_image_copy_request = nullptr;
  // 暂存待打开的新映射，交换后转为待释放的旧映射。
  decltype(ImageCtxT::object_map) m_object_map = nullptr;

  // 先在目标建立快照对应关系。
  void send_copy_snapshots();
  // 成功时补齐当前版本映射，再转入数据复制。
  void handle_copy_snapshots(int r);

  // 将快照序列与可选续传点交给对象复制流程。
  void send_copy_image();
  // 数据失败或取消时终止，不再更新目标映射。
  void handle_copy_image(int r);

  // 按目标特性及源终点决定是否回滚对象映射。
  void send_copy_object_map();
  // 回滚成功才重新载入当前版本映射。
  void handle_copy_object_map(int r);

  // 先独立打开候选映射，避免读者看见加载中状态。
  void send_refresh_object_map();
  // 在目标镜像写锁内发布已打开的映射。
  void handle_refresh_object_map(int r);

  // 启动最后的镜像元数据复制。
  void send_copy_metadata();
  // 把元数据结果汇入总完成通知。
  void handle_copy_metadata(int r);

  // 只验证源侧指定的快照是否存在。
  int validate_copy_points();

  // 通知调用方后归还请求自身的引用。
  void finish(int r);
};

} // namespace librbd

extern template class librbd::DeepCopyRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_DEEP_COPY_REQUEST_H
