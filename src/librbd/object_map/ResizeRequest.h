// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_RESIZE_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_RESIZE_REQUEST_H

#include "include/int_types.h"
#include "librbd/object_map/Request.h"
#include "common/bit_vector.hpp"

class Context;

namespace librbd {

class ImageCtx;

namespace object_map {

// 调整单个版本的持久化映射，成功后同步本地两位状态表。
class ResizeRequest : public Request {
public:
  // 借用映射和对应锁，记录目标字节数和扩展时的初始状态。
  ResizeRequest(ImageCtx &image_ctx, ceph::shared_mutex *object_map_lock,
                ceph::BitVector<2> *object_map, uint64_t snap_id,
                uint64_t new_size, uint8_t default_object_state,
                Context *on_finish)
    : Request(image_ctx, snap_id, on_finish),
      m_object_map_lock(object_map_lock), m_object_map(object_map),
      m_num_objs(0), m_new_size(new_size),
      m_default_object_state(default_object_state)
  {
  }

  // 直接调整传入位图的条目数，共享位图的写锁由调用方提供。
  static void resize(ceph::BitVector<2> *object_map, uint64_t num_objs,
                     uint8_t default_state);

  // 将目标字节数转换成对象数并异步提交调整。
  void send() override;

protected:
  // 原始写入成功后才用提交时的条目数修改内存。
  void finish_request() override;

private:
  // 与 ObjectMap 的索引读取及状态写入共用的锁。
  ceph::shared_mutex* m_object_map_lock;
  // 所属 ObjectMap 提供的位图，每个对象占两位。
  ceph::BitVector<2> *m_object_map;
  // 发送时计算的目标对象数，回调不再按镜像当前大小推算。
  uint64_t m_num_objs;
  // 目标镜像逻辑长度，单位为字节。
  uint64_t m_new_size;
  // 新增条目的状态，也用于服务端校验将被截去的条目。
  uint8_t m_default_object_state;
};

} // namespace object_map
} // namespace librbd

#endif // CEPH_LIBRBD_OBJECT_MAP_RESIZE_REQUEST_H
