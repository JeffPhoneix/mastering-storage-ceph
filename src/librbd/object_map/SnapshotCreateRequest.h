// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_SNAPSHOT_CREATE_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_SNAPSHOT_CREATE_REQUEST_H

#include "include/int_types.h"
#include "common/bit_vector.hpp"
#include "librbd/object_map/Request.h"

class Context;
class RWLock;

namespace librbd {

class ImageCtx;

namespace object_map {

// 在上层阻塞写入期间保存 HEAD 映射，并为快速差异建立新的比较基线。
class SnapshotCreateRequest : public Request {
public:
  /**
   * Snapshot create goes through the following state machine:
   *
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * STATE_READ_MAP
   *    |
   *    v            (skip)
   * STATE_WRITE_MAP . . . . . . .
   *    |                        .
   *    v                        v
   * STATE_ADD_SNAPSHOT ---> <finish>
   *
   * @endverbatim
   *
   * The _ADD_SNAPSHOT state is skipped if the FAST_DIFF feature isn't enabled.
   */
  // 记录当前在途的映射操作，失败后的失效阶段由基类另行管理。
  enum State {
    // 等待 HEAD 映射的完整编码。
    STATE_READ_MAP,
    // 等待原始编码写到新快照的映射对象。
    STATE_WRITE_MAP,
    // 等待服务端重置 HEAD 的清洁状态。
    STATE_ADD_SNAPSHOT
  };

  // 借用 HEAD 位图及其锁，把新快照 ID 交给基类作为目标版本。
  SnapshotCreateRequest(ImageCtx &image_ctx, ceph::shared_mutex* object_map_lock,
                        ceph::BitVector<2> *object_map, uint64_t snap_id,
                        Context *on_finish)
    : Request(image_ctx, snap_id, on_finish),
      m_object_map_lock(object_map_lock), m_object_map(*object_map),
      m_ret_val(0) {
  }

  // 调用方持有镜像锁时启动复制。
  void send() override;

protected:
  // 各阶段成功后推进，出错后把后续回调一并转给基类。
  bool should_complete(int r) override;

private:
  // 保护 HEAD 位图，写入清洁状态时需要独占。
  ceph::shared_mutex* m_object_map_lock;
  // 引用仍在使用的 HEAD 位图，快照副本单独写入元数据池。
  ceph::BitVector<2> &m_object_map;

  // 第一次回调解释为读取结果，后续由每次提交前的赋值决定。
  State m_state = STATE_READ_MAP;
  // 跨读写两次异步操作保存未经重新编码的映射内容。
  bufferlist m_read_bl;
  // 零表示尚未失败，首个负值用于阻止后续回调重返复制流程。
  int m_ret_val;

  // 读取 HEAD 映射的全部字节。
  void send_read_map();
  // 用已读内容完整覆盖快照映射。
  void send_write_map();
  // 无需快速差异时返回真，否则等待 HEAD 更新。
  bool send_add_snapshot();

  // 在本地复现对象类对已存在条目的清洁转换。
  void update_object_map();

};

} // namespace object_map
} // namespace librbd

#endif // CEPH_LIBRBD_OBJECT_MAP_SNAPSHOT_CREATE_REQUEST_H
