// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_CREATE_PRIMARY_REQUEST_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_CREATE_PRIMARY_REQUEST_H

#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/internal.h"
#include "librbd/mirror/snapshot/Types.h"

#include <string>
#include <set>

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {

// 创建供对端回放的主快照，并尽力清理旧的对端关联。
template <typename ImageCtxT = librbd::ImageCtx>
class CreatePrimaryRequest {
public:
  // 调用者分别传入底层快照选项和主快照策略，可省略编号输出。
  static CreatePrimaryRequest *create(ImageCtxT *image_ctx,
                                      const std::string& global_image_id,
                                      uint64_t clean_since_snap_id,
                                      uint64_t snap_create_flags,
                                      uint32_t flags, uint64_t *snap_id,
                                      Context *on_finish) {
    return new CreatePrimaryRequest(image_ctx, global_image_id,
                                    clean_since_snap_id, snap_create_flags, flags,
                                    snap_id, on_finish);
  }

  // 保留全局标识及本轮策略，另建池级对端查询上下文。
  CreatePrimaryRequest(ImageCtxT *image_ctx,
                       const std::string& global_image_id,
                       uint64_t clean_since_snap_id, uint64_t snap_create_flags,
                       uint32_t flags, uint64_t *snap_id, Context *on_finish);

  // 启动前序状态检查，拒绝时可同步完成并释放请求。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_MIRROR_PEERS
   *    |
   *    v
   * CREATE_SNAPSHOT
   *    |
   *    v
   * REFRESH_IMAGE
   *    |
   *    v
   * UNLINK_PEER (skip if not needed,
   *    |         repeat if needed)
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用源镜像上下文，刷新和清理都基于其快照表。
  ImageCtxT *m_image_ctx;
  // 用于组成内部快照名的跨站镜像标识。
  std::string m_global_image_id;
  // 数据未变的起始快照编号，传入无快照哨兵时不声明这样的起点。
  uint64_t m_clean_since_snap_id;
  // 原样传给底层快照创建操作的标志位。
  const uint64_t m_snap_create_flags;
  // 控制降级、强制创建和是否接受空对端集合。
  const uint32_t m_flags;
  // 刷新成功后按需写回本地快照编号。
  uint64_t *m_snap_id;
  // 创建、刷新或清理流程结束时通知调用者。
  Context *m_on_finish;

  // 池级对端配置使用默认命名空间。
  librados::IoCtx m_default_ns_ctx;
  // 本轮可发送的对端，也是旧快照清理的遍历范围。
  std::set<std::string> m_mirror_peer_uuids;
  // 随机名称用于创建后从快照表反查编号。
  std::string m_snap_name;

  // 接收对端列表的编码数据，存活到异步读取完成。
  bufferlist m_out_bl;
  // 不向外层报告底层创建操作的进度。
  NoOpProgressContext m_prog_ctx;

  // 异步读取池的全部镜像对端。
  void get_mirror_peers();
  // 过滤方向并按策略检查是否允许没有发送目标。
  void handle_get_mirror_peers(int r);

  // 用降级标志选择快照状态并提交创建。
  void create_snapshot();
  // 创建成功后仍须刷新本地快照信息。
  void handle_create_snapshot(int r);

  // 重新取得快照编号和完成位。
  void refresh_image();
  // 回填可选编号，再进入旧关联清理。
  void handle_refresh_image(int r);

  // 每轮只选一个快照和一个对端，退出读锁后再操作。
  void unlink_peer();
  // 成功时重新扫描，失败时结束清理并保留创建成功结果。
  void handle_unlink_peer(int r);

  // 向调用者交付结果后自行释放。
  void finish(int r);
};

} // namespace snapshot
} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::snapshot::CreatePrimaryRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_CREATE_PRIMARY_REQUEST_H
