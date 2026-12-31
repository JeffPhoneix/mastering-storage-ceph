// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_APPLY_IMAGE_STATE_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_APPLY_IMAGE_STATE_REQUEST_H

#include "common/ceph_mutex.h"
#include "librbd/mirror/snapshot/Types.h"
#include <map>
#include <string>

struct Context;

namespace librbd {

struct ImageCtx;

} // namespace librbd

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace snapshot {

template <typename> class EventPreprocessor;
template <typename> class ReplayStatusFormatter;
template <typename> class StateBuilder;

// 将目标镜像快照保存的映像属性和用户快照状态应用到本地。
template <typename ImageCtxT>
class ApplyImageStateRequest {
public:
  // 调用方提供两端上下文和目标状态，完成结果经回调返回。
  static ApplyImageStateRequest* create(
      const std::string& local_mirror_uuid,
      const std::string& remote_mirror_uuid,
      ImageCtxT* local_image_ctx,
      ImageCtxT* remote_image_ctx,
      librbd::mirror::snapshot::ImageState image_state,
      Context* on_finish) {
    return new ApplyImageStateRequest(local_mirror_uuid, remote_mirror_uuid,
                                      local_image_ctx, remote_image_ctx,
                                      image_state, on_finish);
  }

  // 构造时固定特性基线及两端快照对应关系。
  ApplyImageStateRequest(
      const std::string& local_mirror_uuid,
      const std::string& remote_mirror_uuid,
      ImageCtxT* local_image_ctx,
      ImageCtxT* remote_image_ctx,
      librbd::mirror::snapshot::ImageState image_state,
      Context* on_finish);

  // 从映像名称开始串行应用差异，失败时不回滚已完成步骤。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * RENAME_IMAGE
   *    |
   *    |       /---------\
   *    |       |         |
   *    v       v         |
   * UPDATE_FEATURES -----/
   *    |
   *    v
   * GET_IMAGE_META
   *    |
   *    |       /---------\
   *    |       |         |
   *    v       v         |
   * UPDATE_IMAGE_META ---/
   *    |
   *    |       /---------\
   *    |       |         |
   *    v       v         |
   * UNPROTECT_SNAPSHOT   |
   *    |                 |
   *    v                 |
   * REMOVE_SNAPSHOT      |
   *    |                 |
   *    v                 |
   * PROTECT_SNAPSHOT     |
   *    |                 |
   *    v                 |
   * RENAME_SNAPSHOT -----/
   *    |
   *    v
   * SET_SNAPSHOT_LIMIT
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 在远端非主快照中辨认原先由本站提供的快照。
  std::string m_local_mirror_uuid;
  // 在本地非主快照中限定当前远端来源。
  std::string m_remote_mirror_uuid;
  // 各项变更的目标，整个请求期间须保持打开。
  ImageCtxT* m_local_image_ctx;
  // 角色切换后可能需要读取其反向快照映射。
  ImageCtxT* m_remote_image_ctx;
  // 复制时固定的目标状态，避免随远端当前映像继续变化。
  librbd::mirror::snapshot::ImageState m_image_state;
  // 最后一步或首个错误触发的完成通知。
  Context* m_on_finish;

  // 键为本地快照编号，值为远端编号或未匹配哨兵。
  std::map<uint64_t, uint64_t> m_local_to_remote_snap_ids;

  // 排除隐式特性后按每批操作推算的本地位图。
  uint64_t m_features = 0;

  // 从本地映像头读取的键值，用于计算删除与写入集合。
  std::map<std::string, bufferlist> m_metadata;

  // 上次选中的本地编号，初值零，阶段切换用 CEPH_NOSNAP 从头扫描。
  uint64_t m_prev_snap_id = 0;
  // 保护和删除使用当前名称，改名时保存目标名称。
  std::string m_snap_name;

  // 名称已经一致时直接进入特性比较。
  void rename_image();
  // 改名成功才继续应用其他属性。
  void handle_rename_image(int r);

  // 每批只执行一个方向的特性变更，先关后开。
  void update_features();
  // 成功后重新计算是否还有另一批差异。
  void handle_update_features(int r);

  // 读取本地元数据作为比较基线。
  void get_image_meta();
  // 读取失败时不能据空结果推断差异。
  void handle_get_image_meta(int r);

  // 将待删键和新增或变化的键合并到一次头对象写入。
  void update_image_meta();
  // 写入成功才进入用户快照调整阶段。
  void handle_update_image_meta(int r);

  // 逐个解除待删除或目标已不再保护的快照。
  void unprotect_snapshot();
  // 解保护成功后从下一个本地编号继续。
  void handle_unprotect_snapshot(int r);

  // 删除目标状态中找不到的本地用户快照。
  void remove_snapshot();
  // 删除后重新定位，避免复用失效迭代器。
  void handle_remove_snapshot(int r);

  // 为目标明确要求保护的用户快照补上保护。
  void protect_snapshot();
  // 一次保护完成后再挑选下一项。
  void handle_protect_snapshot(int r);

  // 按编号对应关系找出名称有变化的用户快照。
  void rename_snapshot();
  // 改名出错时终止，成功则继续这一轮扫描。
  void handle_rename_snapshot(int r);

  // 用户快照调整后写入允许的快照数量上限。
  void set_snapshot_limit();
  // 将设置上限的结果作为整条成功路径的最终返回值。
  void handle_set_snapshot_limit(int r);

  // 先通知回放器，再销毁当前请求。
  void finish(int r);

  // 双向查找历史映射，未命中返回 CEPH_NOSNAP。
  uint64_t compute_remote_snap_id(uint64_t snap_id);
  // 在两端快照表稳定期间建立本地到远端的索引。
  void compute_local_to_remote_snap_ids();
};

} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::snapshot::ApplyImageStateRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_APPLY_IMAGE_STATE_REQUEST_H
