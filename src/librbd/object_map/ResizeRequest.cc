// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/ResizeRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "osdc/Striper.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "cls/lock/cls_lock_client.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::ResizeRequest: "

namespace librbd {
namespace object_map {

// 按对象数调整内存位图，仅初始化新增区间。
void ResizeRequest::resize(ceph::BitVector<2> *object_map, uint64_t num_objs,
                           uint8_t default_state) {
  // 调整前保存旧边界，调整可能改变底层存储位置。
  size_t orig_object_map_size = object_map->size();
  object_map->resize(num_objs);
  // 缩小或等长时没有新条目，已有前缀保持原值。
  if (num_objs > orig_object_map_size) {
    // 用调整后的迭代器定位从旧末尾到新末尾的半开区间。
    auto it = object_map->begin() + orig_object_map_size;
    auto end_it = object_map->begin() + num_objs;
    // 逐对象填入调用方选定的两位状态。
    for (;it != end_it; ++it) {
      *it = default_state;
    }
  }
}

// 先提交元数据变更，内存长度留到成功回调再调整。
void ResizeRequest::send() {
  CephContext *cct = m_image_ctx.cct;

  // 与本地映射更新互斥到提交结束，等待期间不持有这把锁。
  std::unique_lock l{*m_object_map_lock};
  // 条带布局决定目标字节范围实际覆盖的对象数。
  m_num_objs = Striper::get_num_objects(m_image_ctx.layout, m_new_size);

  // 只改调用方传入的版本，不连带调整历史快照。
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));
  ldout(cct, 5) << this << " resizing on-disk object map: "
                << "ictx=" << &m_image_ctx << ", "
                << "oid=" << oid << ", num_objs=" << m_num_objs << dendl;

  librados::ObjectWriteOperation op;
  // HEAD 在同一写操作内校验映射对象的独占锁，快照省略该断言。
  if (m_snap_id == CEPH_NOSNAP) {
    rados::cls::lock::assert_locked(&op, RBD_LOCK_NAME, ClsLockType::EXCLUSIVE, "", "");
  }
  // 服务端扩展时填默认值，缩短时若尾部状态不符则返回 ESTALE。
  cls_client::object_map_resize(&op, m_num_objs, m_default_object_state);

  // 完成结果交给 Request，失败时由它决定是否标记映射失效。
  librados::AioCompletion *rados_completion = create_callback_completion();
  int r = m_image_ctx.md_ctx.aio_operate(oid, rados_completion, &op);
  // 这里只确认提交并释放句柄引用，不能据此修改内存。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 持久化调整成功后按相同边界和初值更新本地表。
void ResizeRequest::finish_request() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " resizing in-memory object map: "
		<< m_num_objs << dendl;

  // 重新独占位图锁，读者不会看到已扩容但尚未填完的尾部。
  std::unique_lock object_map_locker{*m_object_map_lock};
  // 复用提交时保存的对象数，避免回调时重新换算。
  resize(m_object_map, m_num_objs, m_default_object_state);
}

} // namespace object_map
} // namespace librbd
