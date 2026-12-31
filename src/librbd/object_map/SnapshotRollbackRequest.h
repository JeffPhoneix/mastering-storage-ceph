// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_SNAPSHOT_ROLLBACK_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_SNAPSHOT_ROLLBACK_REQUEST_H

#include "include/int_types.h"
#include "include/rados.h" // for CEPH_NOSNAP
#include "librbd/object_map/Request.h"

class Context;

namespace librbd {

class ImageCtx;

namespace object_map {

// 将指定快照的映射复制到可写头，数据对象和缓存刷新由上层负责。
class SnapshotRollbackRequest : public Request {
public:
  /**
   * Snapshot rollback goes through the following state machine:
   *
   * @verbatim
   *
   * <start>
   *    |
   *    v           (error)
   * STATE_READ_MAP * * * * > STATE_INVALIDATE_MAP
   *    |                         |
   *    v                         v
   * STATE_WRITE_MAP -------> <finish>
   *
   * @endverbatim
   *
   * If an error occurs within the READ_MAP state, the associated snapshot's
   * object map will be flagged as invalid.  Otherwise, an error from any state
   * will result in the HEAD object map being flagged as invalid via the base
   * class.
   */
  // 记录派生请求正在等待的操作，基类另行跟踪目标失效进度。
  enum State {
    // 等待源快照映射的整对象读取。
    STATE_READ_MAP,
    // 源读取失败后等待失效处理。
    STATE_INVALIDATE_MAP,
    // 等待可写头映射的覆盖写及其可能触发的失效处理。
    STATE_WRITE_MAP
  };

  // 把可写头交给基类作为错误处理目标，另存源快照号。
  SnapshotRollbackRequest(ImageCtx &image_ctx, uint64_t snap_id,
                          Context *on_finish)
    : Request(image_ctx, CEPH_NOSNAP, on_finish),
      m_snap_id(snap_id), m_ret_val(0) {
    // 回滚必须以实际快照为源，不能从可写头复制到自身。
    ceph_assert(snap_id != CEPH_NOSNAP);
  }

  // 异步启动源读取，结束时通过构造时传入的上下文通知调用方。
  void send() override;

protected:
  // 根据阶段和返回码判断是否还要等待后续操作。
  bool should_complete(int r) override;

private:
  // 初始等待读取，发起后续操作前切换阶段。
  State m_state = STATE_READ_MAP;
  // 只用于定位源快照及其标志，与基类的目标编号分开。
  uint64_t m_snap_id;
  // 零表示尚未见错，首次负值跨失效回调保留。
  int m_ret_val;

  // 保存源映射的完整编码，直接用作整对象写入内容。
  bufferlist m_read_bl;

  // 从元数据池读取快照映射原文。
  void send_read_map();
  // 读失败时先处理源快照的有效性。
  void send_invalidate_map();
  // 校验目标锁并覆盖可写头映射。
  void send_write_map();

};

} // namespace object_map
} // namespace librbd

#endif // CEPH_LIBRBD_OBJECT_MAP_SNAPSHOT_ROLLBACK_REQUEST_H
