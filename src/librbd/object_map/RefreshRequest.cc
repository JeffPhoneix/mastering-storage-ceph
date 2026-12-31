// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/RefreshRequest.h"
#include "cls/lock/cls_lock_client.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/object_map/InvalidateRequest.h"
#include "librbd/object_map/LockRequest.h"
#include "librbd/object_map/ResizeRequest.h"
#include "librbd/Utils.h"
#include "osdc/Striper.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::RefreshRequest: "

namespace librbd {

using util::create_context_callback;
using util::create_rados_callback;

namespace object_map {

// 保留外部位图及锁，初始不要求截断持久化对象。
template <typename I>
RefreshRequest<I>::RefreshRequest(I &image_ctx, ceph::shared_mutex* object_map_lock,
                                  ceph::BitVector<2> *object_map,
                                  uint64_t snap_id, Context *on_finish)
  : m_image_ctx(image_ctx), m_object_map_lock(object_map_lock),
     m_object_map(object_map), m_snap_id(snap_id), m_on_finish(on_finish),
    m_object_count(0), m_truncate_on_disk_object_map(false) {
}

// 以目标版本的逻辑大小确定这次打开至少需要多少条目。
template <typename I>
void RefreshRequest<I>::send() {
  {
    // 读锁保护按版本查大小，计算完就释放，避免跨异步操作持锁。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    // 把字节长度按条带布局转换成对象数，作为加载和修复的共同边界。
    m_object_count = Striper::get_num_objects(
      m_image_ctx.layout, m_image_ctx.get_image_size(m_snap_id));
  }


  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": "
                 << "object_count=" << m_object_count << dendl;
  // 先检查对象数和版本类型，再决定是否实际申请锁。
  send_lock();
}

// 发布已解码或保守填充的表，替换前复查当前所需长度。
template <typename I>
void RefreshRequest<I>::apply() {
  uint64_t num_objs;
  {
    // 加载期间镜像锁已释放，重新读目标大小以核实表仍能覆盖全部对象。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    num_objs = Striper::get_num_objects(
      m_image_ctx.layout, m_image_ctx.get_image_size(m_snap_id));
  }
  // 允许多余尾项，但不能让读者索引到表外。
  ceph_assert(m_on_disk_object_map.size() >= num_objs);

  // 离开镜像锁域后独占映射锁，一次替换读者可见的整张表。
  std::unique_lock object_map_locker{*m_object_map_lock};
  *m_object_map = m_on_disk_object_map;
}

// 先排除容量超限和只读快照，再为 HEAD 安排加锁。
template <typename I>
void RefreshRequest<I>::send_lock() {
  CephContext *cct = m_image_ctx.cct;
  // 超过对象类条目上限时连备用表也不分配。
  if (m_object_count > cls::rbd::MAX_OBJECT_MAP_OBJECT_COUNT) {
    // 走非强制失效路径，完成时直接清空现有映射。
    send_invalidate_and_close();
    return;
  // 快照映射无需取得 HEAD 的写锁，直接读取。
  } else if (m_snap_id != CEPH_NOSNAP) {
    send_load();
    return;
  }

  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));
  ldout(cct, 10) << this << " " << __func__ << ": oid=" << oid << dendl;

  using klass = RefreshRequest<I>;
  // 将锁请求的终态接到本次刷新，加载尚未启动。
  Context *ctx = create_context_callback<
    klass, &klass::handle_lock>(this);

  // 锁请求自行处理占用和破锁重试，刷新只等最终通知。
  LockRequest<I> *req = LockRequest<I>::create(m_image_ctx, ctx);
  req->send();
}

// 映射锁流程结束后开始加载，不把返回零当作持锁证明。
template <typename I>
Context *RefreshRequest<I>::handle_lock(int *ret_val) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 锁请求会过滤无法恢复的锁错误，这里只核对其回调契约。
  ceph_assert(*ret_val == 0);
  // 移交给读取回调，当前适配器不能销毁刷新请求。
  send_load();
  return nullptr;
}

// 按照目标版本读取映射，暂不修改共享位图。
template <typename I>
void RefreshRequest<I>::send_load() {
  CephContext *cct = m_image_ctx.cct;
  // 同一个镜像的 HEAD 与快照各有自己的映射对象。
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));
  ldout(cct, 10) << this << " " << __func__ << ": oid=" << oid << dendl;

  librados::ObjectReadOperation op;
  // 编码对象类加载调用，返回内容由完成阶段解码。
  cls_client::object_map_load_start(&op);

  using klass = RefreshRequest<I>;
  // 清空旧回复，确保解码迭代器从本次响应开头读取。
  m_out_bl.clear();
  // 请求成员在异步读取完成前一直持有输出缓冲区。
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_load>(this);
  int r = m_image_ctx.md_ctx.aio_operate(oid, rados_completion, &op, &m_out_bl);
  // 只确认提交成功并交还句柄，读取错误留到回调分流。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 合并读取和解码结果，区分可修复格式错误与一般读取失败。
template <typename I>
Context *RefreshRequest<I>::handle_load(int *ret_val) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *ret_val << dendl;

  // 只有对象类调用成功才有可供解析的回复。
  if (*ret_val == 0) {
    auto bl_it = m_out_bl.cbegin();
    // 先解码到私有表，客户端解码异常会返回 EBADMSG。
    *ret_val = cls_client::object_map_load_finish(&bl_it,
                                                  &m_on_disk_object_map);
  }

  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));
  // 按 EINVAL 识别需要清空原内容的损坏情形。
  if (*ret_val == -EINVAL) {
     // object map is corrupt on-disk -- clear it and properly size it
     // so future IO can keep the object map in sync
    lderr(cct) << "object map corrupt on-disk: " << oid << dendl;
    // 记录截断意图，失效完成前不动原对象。
    m_truncate_on_disk_object_map = true;
    // 先尝试标记无效，避免把修复填入的缺省值当成真实对象分布。
    send_resize_invalidate();
    return nullptr;
  // 其他读取或解码错误没有足够依据截断映射。
  } else if (*ret_val < 0) {
    lderr(cct) << "failed to load object map: " << oid << dendl;
    // 配置要求保留超时时直接返回原错误，不发布备用表。
    if (*ret_val == -ETIMEDOUT &&
        !cct->_conf.get_val<bool>("rbd_invalidate_object_map_on_timeout")) {
      return m_on_finish;
    }

    // 一般读取失败只走失效和内存降级，不调整持久化长度。
    send_invalidate();
    return nullptr;
  }

  // 表比所需对象数短时，缺失尾部不能直接解释为空洞。
  if (m_on_disk_object_map.size() < m_object_count) {
    lderr(cct) << "object map smaller than current object count: "
               << m_on_disk_object_map.size() << " != "
               << m_object_count << dendl;
    // 保留可读的盘上前缀，失效后仅补足长度。
    send_resize_invalidate();
    return nullptr;
  }

  ldout(cct, 20) << "refreshed object map: num_objs="
                 << m_on_disk_object_map.size() << dendl;
  // 表过长可能来自中断的调整，此处不删尾项。
  if (m_on_disk_object_map.size() > m_object_count) {
    // resize op might have been interrupted
    ldout(cct, 1) << "object map larger than current object count: "
                  << m_on_disk_object_map.size() << " != "
                  << m_object_count << dendl;
  }

  // 长度足够才发布原表，并把成功交给打开回调。
  apply();
  return m_on_finish;
}

// 一般加载失败时准备不会跳过任何对象的内存替代值。
template <typename I>
void RefreshRequest<I>::send_invalidate() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 丢弃可能残留的解码内容，让整个区间都按新增条目填充。
  m_on_disk_object_map.clear();
  // 全部设为可能存在，避免误判空洞导致漏读。
  object_map::ResizeRequest::resize(&m_on_disk_object_map, m_object_count,
                                    OBJECT_EXISTS);

  using klass = RefreshRequest<I>;
  // 失效结果直接进入发布步骤，不再安排修复。
  Context *ctx = create_context_callback<
    klass, &klass::handle_invalidate>(this);
  // 强制模式跳过 HEAD 持有者检查，仍需监听器才能写镜像头。
  InvalidateRequest<I> *req = InvalidateRequest<I>::create(
    m_image_ctx, m_snap_id, true, ctx);

  // 先稳定所有权上下文，再独占镜像标志，子请求启动后即释放。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  std::unique_lock image_locker{m_image_ctx.image_lock};
  req->send();
}

// 即便失效通知失败，也不让本地读者使用不完整的表。
template <typename I>
Context *RefreshRequest<I>::handle_invalidate(int *ret_val) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *ret_val << dendl;

  // 保留失效错误给打开方，区别于已经被替代的加载错误。
  if (*ret_val < 0) {
    lderr(cct) << "failed to invalidate object map: " << cpp_strerror(*ret_val)
               << dendl;
  }

  // 先发布全存在的备用表，再由适配器完成打开通知。
  apply();
  return m_on_finish;
}

// 损坏和过短两条路径都先准备备用表，再尝试持久化失效标记。
template <typename I>
void RefreshRequest<I>::send_resize_invalidate() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 清除原表以确保连已解码的前缀也会重新填充。
  m_on_disk_object_map.clear();
  // 本地所有位置都按存在处理，不能依赖随后补出的盘上条目。
  object_map::ResizeRequest::resize(&m_on_disk_object_map, m_object_count,
                                    OBJECT_EXISTS);

  using klass = RefreshRequest<I>;
  // 回调需要检查失效结果，决定是否还允许调整长度。
  Context *ctx = create_context_callback<
    klass, &klass::handle_resize_invalidate>(this);
  // 传入强制模式，使 HEAD 修复前的失效不依赖本地持锁者判断。
  InvalidateRequest<I> *req = InvalidateRequest<I>::create(
    m_image_ctx, m_snap_id, true, ctx);

  // 按所有权锁、镜像写锁的顺序保护失效检查及本地置位。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  std::unique_lock image_locker{m_image_ctx.image_lock};
  req->send();
}

// 以失效结果作为能否修复持久化映射的条件。
template <typename I>
Context *RefreshRequest<I>::handle_resize_invalidate(int *ret_val) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *ret_val << dendl;

  // 失效失败时不能继续截断或补写，保留该错误。
  if (*ret_val < 0) {
    lderr(cct) << "failed to invalidate object map: " << cpp_strerror(*ret_val)
               << dendl;
    // 仍发布保守表以避免本地留下过短的映射。
    apply();
    return m_on_finish;
  }

  // 失效成功后才启动修复，等待下一次回调收尾。
  send_resize();
  return nullptr;
}

// 将可选的截断和长度调整合并到同一对象操作中。
template <typename I>
void RefreshRequest<I>::send_resize() {
  CephContext *cct = m_image_ctx.cct;
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));
  ldout(cct, 10) << this << " " << __func__ << ": oid=" << oid << dendl;

  librados::ObjectWriteOperation op;
  // HEAD 写入前由服务端验证映射锁，快照修复不加此断言。
  if (m_snap_id == CEPH_NOSNAP) {
    rados::cls::lock::assert_locked(&op, RBD_LOCK_NAME, ClsLockType::EXCLUSIVE, "", "");
  }
  // 只有损坏路径清零对象长度，过短路径复用原内容。
  if (m_truncate_on_disk_object_map) {
    op.truncate(0);
  }
  // 盘上新增条目标为不存在，映射仍无效，不能据此跳过数据读取。
  cls_client::object_map_resize(&op, m_object_count, OBJECT_NONEXISTENT);

  using klass = RefreshRequest<I>;
  // 把修复结果交给专用回调，避免再次进入加载错误分支。
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_resize>(this);
  int r = m_image_ctx.md_ctx.aio_operate(oid, rados_completion, &op);
  // 提交成功后释放句柄引用，实际修复结果尚未返回。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 失效已完成，修复结果不影响本次保守打开。
template <typename I>
Context *RefreshRequest<I>::handle_resize(int *ret_val) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *ret_val << dendl;

  // 调整失败只记录错误，不撤回此前设置的失效位。
  if (*ret_val < 0) {
    lderr(cct) << "failed to adjust object map size: " << cpp_strerror(*ret_val)
               << dendl;
    // 向打开方屏蔽修复错误，后续仍可按对象可能存在处理。
    *ret_val = 0;
  }

  // 无论盘上是否补齐，都使用先前准备的全存在位图。
  apply();
  return m_on_finish;
}

// 超限时放弃打开，只尝试禁止使用该版本映射。
template <typename I>
void RefreshRequest<I>::send_invalidate_and_close() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  using klass = RefreshRequest<I>;
  // 完成回调负责释放现有位图内容和选择返回码。
  Context *ctx = create_context_callback<
    klass, &klass::handle_invalidate_and_close>(this);
  // 非强制模式保留 HEAD 所有权检查，超限本身不授予写权限。
  InvalidateRequest<I> *req = InvalidateRequest<I>::create(
    m_image_ctx, m_snap_id, false, ctx);

  lderr(cct) << "object map too large: " << m_object_count << dendl;
  // 稳定所有权并独占镜像标志后再发起失效，等待时不持锁。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  std::unique_lock image_locker{m_image_ctx.image_lock};
  req->send();
}

// 超限路径不发布替代表，清空本地内容后交回打开错误。
template <typename I>
Context *RefreshRequest<I>::handle_invalidate_and_close(int *ret_val) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *ret_val << dendl;

  // 失效失败时优先保留具体错误，调用方不能按普通超限处理。
  if (*ret_val < 0) {
    lderr(cct) << "failed to invalidate object map: " << cpp_strerror(*ret_val)
               << dendl;
  } else {
    // 失效成功仍返回 EFBIG，取锁后打开流程可放弃映射继续。
    *ret_val = -EFBIG;
  }

  // 与并发索引读取互斥，清空后才允许完成通知交给上层。
  std::unique_lock object_map_locker{*m_object_map_lock};
  m_object_map->clear();
  return m_on_finish;
}

} // namespace object_map
} // namespace librbd

template class librbd::object_map::RefreshRequest<librbd::ImageCtx>;
