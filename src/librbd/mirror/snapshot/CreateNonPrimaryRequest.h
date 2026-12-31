// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_CREATE_NON_PRIMARY_REQUEST_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_CREATE_NON_PRIMARY_REQUEST_H

#include "include/buffer.h"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/Types.h"
#include "librbd/internal.h"
#include "librbd/mirror/snapshot/Types.h"

#include <string>
#include <set>

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {

// 在本地建立非主快照，供回放器记录复制进度或供提升流程切断来源。
template <typename ImageCtxT = librbd::ImageCtx>
class CreateNonPrimaryRequest {
public:
  // 调用者提供来源及状态，返回的请求在最终回调后自行释放。
  static CreateNonPrimaryRequest *create(ImageCtxT *image_ctx,
                                         bool demoted,
                                         const std::string &primary_mirror_uuid,
                                         uint64_t primary_snap_id,
                                         const SnapSeqs& snap_seqs,
                                         const ImageState &image_state,
                                         uint64_t *snap_id,
                                         Context *on_finish) {
    return new CreateNonPrimaryRequest(image_ctx, demoted, primary_mirror_uuid,
                                       primary_snap_id, snap_seqs, image_state,
                                       snap_id, on_finish);
  }

  // 复制跨回调使用的映射和状态，输出地址须保持到请求结束。
  CreateNonPrimaryRequest(ImageCtxT *image_ctx,
                          bool demoted,
                          const std::string &primary_mirror_uuid,
                          uint64_t primary_snap_id,
                          const SnapSeqs& snap_seqs,
                          const ImageState &image_state, uint64_t *snap_id,
                          Context *on_finish);

  // 启动后可能在前置检查失败时直接回调。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * REFRESH_IMAGE
   *    |
   *    v
   * GET_MIRROR_IMAGE
   *    |
   *    v (skip if not needed)
   * GET_MIRROR_PEERS
   *    |
   *    v
   * CREATE_SNAPSHOT
   *    |
   *    v
   * WRITE_IMAGE_STATE
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用本地镜像上下文，快照操作和状态对象都落在这一侧。
  ImageCtxT *m_image_ctx;
  // 为真时保留来源的降级标记并查询可发送的对端。
  bool m_demoted;
  // 主站池的镜像 UUID，空串表示本请求创建孤立快照。
  std::string m_primary_mirror_uuid;
  // 来源快照编号，与本地新分配的编号分开保存。
  uint64_t m_primary_snap_id;
  // 远端快照编号到本地编号的映射，随快照命名空间保存。
  SnapSeqs m_snap_seqs;
  // 保存远端采集的镜像属性，供后续恢复回放使用。
  ImageState m_image_state;
  // 可选的本地编号输出，写状态失败时也可能已经赋值。
  uint64_t *m_snap_id;
  // 由最终成功或首个失败路径完成一次。
  Context *m_on_finish;

  // 独立切到池默认命名空间，避免改动镜像自身的元数据上下文。
  librados::IoCtx m_default_ns_ctx;
  // 降级快照关联的发送或双向对端，按标识去重。
  std::set<std::string> m_mirror_peer_uuids;

  // 创建与回查编号共用同一个随机名称。
  std::string m_snap_name;

  // 依次接收镜像记录和池对端列表的编码结果。
  bufferlist m_out_bl;
  // 忽略创建快照的进度，数据复制进度另由回放器维护。
  NoOpProgressContext m_prog_ctx;

  // 仅按来源标识判定，降级标志本身不代表孤立。
  bool is_orphan() const {
    return m_primary_mirror_uuid.empty();
  }

  // 必要时先更新用于判断前一快照的本地视图。
  void refresh_image();
  // 刷新成功才查询镜像的复制模式。
  void handle_refresh_image(int r);

  // 在镜像所在命名空间按本地编号读取镜像记录。
  void get_mirror_image();
  // 核实快照模式和前序状态，再确定内部名称。
  void handle_get_mirror_image(int r);

  // 仅降级路径需要池级对端信息。
  void get_mirror_peers();
  // 解码列表并排除仅接收的方向。
  void handle_get_mirror_peers(int r);

  // 将来源、编号映射和初始完成位交给快照操作。
  void create_snapshot();
  // 创建成功才有可关联状态对象的本地快照。
  void handle_create_snapshot(int r);

  // 回填本地编号，普通回放还要保存来源状态。
  void write_image_state();
  // 将状态写入结果交给调用者，不回滚已建快照。
  void handle_write_image_state(int r);

  // 通知调用者后销毁请求及其持有的状态副本。
  void finish(int r);
};

} // namespace snapshot
} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::snapshot::CreateNonPrimaryRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_CREATE_NON_PRIMARY_REQUEST_H
