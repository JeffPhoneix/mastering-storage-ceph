// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/SnapshotRollbackRequest.h"
#include "include/rados/librados.hpp"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/AsyncObjectThrottle.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/operation/ResizeRequest.h"
#include "osdc/Striper.h"
#include <boost/lambda/bind.hpp>
#include <boost/lambda/construct.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::SnapshotRollbackRequest: "

namespace librbd {
namespace operation {

using util::create_context_callback;
using util::create_rados_callback;

namespace {

// 为限流器执行单个对象的回滚，能够确认两端都为空时同步跳过。
template <typename I>
class C_RollbackObject : public C_AsyncObjectThrottle<I> {
public:
  // 固定本轮对象序号、调容前的范围和请求持有的快照映射。
  C_RollbackObject(AsyncObjectThrottle<I> &throttle, I *image_ctx,
                   uint64_t snap_id, uint64_t object_num,
                   uint64_t head_num_objects,
                   decltype(I::object_map) snap_object_map)
    : C_AsyncObjectThrottle<I>(throttle, *image_ctx), m_snap_id(snap_id),
      m_object_num(object_num), m_head_num_objects(head_num_objects),
      m_snap_object_map(snap_object_map) {
  }

  // 返回正数表示无需等待，返回零表示限流器还要等待对象回调。
  int send() override {
    I &image_ctx = this->m_image_ctx;
    CephContext *cct = image_ctx.cct;
    ldout(cct, 20) << "C_RollbackObject: " << __func__ << ": object_num="
                   << m_object_num << dendl;

    {
      // 在镜像读锁下读取当前映射并核对两个版本的对象状态。
      std::shared_lock image_locker{image_ctx.image_lock};
      // 仅原范围内且两份映射都能排除对象存在时才省去回滚。
      if (m_object_num < m_head_num_objects &&
          m_snap_object_map != nullptr &&
          !image_ctx.object_map->object_may_exist(m_object_num) &&
          !m_snap_object_map->object_may_exist(m_object_num)) {
        // 限流器会立即释放本项并继续取下一个序号。
        return 1;
      }
    }

    // 按镜像的对象命名规则定位实际数据对象。
    std::string oid = image_ctx.get_object_name(m_object_num);

    librados::ObjectWriteOperation op;
    // 指定自管理快照编号，让数据池恢复该对象的快照版本。
    op.selfmanaged_snap_rollback(m_snap_id);

    // 完成结果经单对象上下文送回限流器，归还并发名额。
    librados::AioCompletion *rados_completion =
      util::create_rados_callback(this);
    // 提交后释放本地句柄引用，实际结果留给异步回调。
    image_ctx.data_ctx.aio_operate(oid, rados_completion, &op);
    rados_completion->release();
    return 0;
  }

private:
  // 指定数据池中要恢复到的快照版本。
  uint64_t m_snap_id;
  // 从零开始的镜像数据对象序号。
  uint64_t m_object_num;
  // 旧容量对应的对象数量，新增范围不能按旧映射跳过。
  uint64_t m_head_num_objects;
  // 借用外层请求持有的快照映射，空值表示逐对象执行。
  decltype(I::object_map) m_snap_object_map;
};

} // anonymous namespace

// 保存已解析的目标大小和编号，两个映射引用均在后续按需取得。
template <typename I>
SnapshotRollbackRequest<I>::SnapshotRollbackRequest(I &image_ctx,
                                                    Context *on_finish,
						    const cls::rbd::SnapshotNamespace &snap_namespace,
                                                    const std::string &snap_name,
                                                    uint64_t snap_id,
                                                    uint64_t snap_size,
                                                    ProgressContext &prog_ctx)
  : Request<I>(image_ctx, on_finish), m_snap_namespace(snap_namespace),
    m_snap_name(snap_name), m_snap_id(snap_id),
    m_snap_size(snap_size), m_prog_ctx(prog_ctx),
    m_object_map(nullptr), m_snap_object_map(nullptr) {
}

// 通过析构统一回收跨越多个异步阶段的阻写计数和映射引用。
template <typename I>
SnapshotRollbackRequest<I>::~SnapshotRollbackRequest() {
  I &image_ctx = this->m_image_ctx;
  // 只要曾发起阻写就配对解除，包括排空失败的路径。
  if (m_blocking_writes) {
    image_ctx.io_image_dispatcher->unblock_writes();
  }
  // 释放请求尚持有的候选映射或交换得来的旧映射。
  if (m_object_map) {
    m_object_map->put();
    m_object_map = nullptr;
  }
  // 快照映射独立于当前版本映射，需单独归还引用。
  if (m_snap_object_map) {
    m_snap_object_map->put();
    m_snap_object_map = nullptr;
  }
}

// 该请求沿用基类的普通日志入口，进入派生操作后才阻写。
template <typename I>
void SnapshotRollbackRequest<I>::send_op() {
  // 在任何调容或对象恢复之前隔离并发写入。
  send_block_writes();
}

// 为整个回滚流程登记一层持续到请求销毁的阻写。
template <typename I>
void SnapshotRollbackRequest<I>::send_block_writes() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 发起前就记录解除责任，排空返回错误也会执行析构清理。
  m_blocking_writes = true;
  // 等分发层完成在途写入及刷新，再进入容量检查。
  image_ctx.io_image_dispatcher->block_writes(create_context_callback<
    SnapshotRollbackRequest<I>,
    &SnapshotRollbackRequest<I>::handle_block_writes>(this));
}

// 检查写入是否已成功排空。
template <typename I>
Context *SnapshotRollbackRequest<I>::handle_block_writes(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 失败时直接进入完成路径，析构负责解除阻写。
  if (*result < 0) {
    lderr(cct) << "failed to block writes: " << cpp_strerror(*result) << dendl;
    return this->create_context_finisher(*result);
  }

  // 保持外层阻写，检查当前大小与目标是否一致。
  send_resize_image();
  return nullptr;
}

// 在可能调容前记录原对象上界，供稍后的跳过判断使用。
template <typename I>
void SnapshotRollbackRequest<I>::send_resize_image() {
  I &image_ctx = this->m_image_ctx;

  uint64_t current_size;
  {
    // 先取所有权读锁再取镜像读锁，按当前版本的可见边界读取容量。
    std::shared_lock owner_locker{image_ctx.owner_lock};
    std::shared_lock image_locker{image_ctx.image_lock};
    current_size = image_ctx.get_image_size(CEPH_NOSNAP);
  }

  // 按条带布局把原始字节数换成原对象数量。
  m_head_num_objects = Striper::get_num_objects(image_ctx.layout, current_size);

  // 等长无需调容，仍需恢复映射和数据。
  if (current_size == m_snap_size) {
    send_get_snap_object_map();
    return;
  }

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 重新取得所有权读锁，在不持镜像锁时启动调容子请求。
  std::shared_lock owner_locker{image_ctx.owner_lock};
  Context *ctx = create_context_callback<
    SnapshotRollbackRequest<I>,
    &SnapshotRollbackRequest<I>::handle_resize_image>(this);
  // 允许缩容，忽略调容进度并禁用嵌套日志，回滚操作已有自己的日志路径。
  ResizeRequest<I> *req = ResizeRequest<I>::create(image_ctx, ctx, m_snap_size,
                                                   true, m_no_op_prog_ctx, 0, true);
  // 子请求独立配对其阻写计数，外层计数继续生效。
  req->send();
}

// 只有调容完成后才可按目标布局范围恢复对象。
template <typename I>
Context *SnapshotRollbackRequest<I>::handle_resize_image(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 调容失败时停止回滚，此处不再发起逆向调容。
  if (*result < 0) {
    lderr(cct) << "failed to resize image for rollback: "
               << cpp_strerror(*result) << dendl;
    return this->create_context_finisher(*result);
  }

  // 新容量已发布，继续尝试加载目标快照映射。
  send_get_snap_object_map();
  return nullptr;
}

// 判断能否利用快照映射减少逐对象回滚次数。
template <typename I>
void SnapshotRollbackRequest<I>::send_get_snap_object_map() {
  I &image_ctx = this->m_image_ctx;

  uint64_t flags = 0;
  bool object_map_enabled;
  CephContext *cct = image_ctx.cct;
  {
    // 在两把读锁内核对当前映射是否存在及目标快照的标志。
    std::shared_lock owner_locker{image_ctx.owner_lock};
    std::shared_lock image_locker{image_ctx.image_lock};
    object_map_enabled = (image_ctx.object_map != nullptr);
    // 按目标编号取标志，不能用当前版本标志代替。
    int r = image_ctx.get_flags(m_snap_id, &flags);
    // 读取失败只关闭本阶段的跳过优化。
    if (r < 0) {
      object_map_enabled = false;
    }
  }
  // 已标为无效的快照映射不能用于证明对象不存在。
  if (object_map_enabled &&
      (flags & RBD_FLAG_OBJECT_MAP_INVALID) != 0) {
    lderr(cct) << "warning: object-map is invalid for snapshot" << dendl;
    object_map_enabled = false;
  }
  // 没有可用的快照映射仍需独立判断是否回滚当前映射。
  if (!object_map_enabled) {
    send_rollback_object_map();
    return;
  }

  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 为目标快照创建单独的映射实例，保留原当前映射供比较。
  m_snap_object_map = image_ctx.create_object_map(m_snap_id);

  Context *ctx = create_context_callback<
    SnapshotRollbackRequest<I>,
    &SnapshotRollbackRequest<I>::handle_get_snap_object_map>(this);
  // 异步打开后由回调决定是否保留该实例。
  m_snap_object_map->open(ctx);
  return;
}

// 将辅助映射打开失败降级为逐对象回滚。
template <typename I>
Context *SnapshotRollbackRequest<I>::handle_get_snap_object_map(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 打开失败时释放该引用并清空指针，避免误用或重复释放。
  if (*result < 0) {
    lderr(cct) << this << " " << __func__ << ": failed to open object map: "
               << cpp_strerror(*result) << dendl;
    m_snap_object_map->put();
    m_snap_object_map = nullptr;
  }

  // 无论辅助映射是否可用，都继续检查持久映射回滚。
  send_rollback_object_map();
  return nullptr;
}

// 在数据对象回滚前请求将快照映射恢复到当前版本的映射对象。
template <typename I>
void SnapshotRollbackRequest<I>::send_rollback_object_map() {
  I &image_ctx = this->m_image_ctx;

  {
    // 在所有权和镜像读锁保护下复查并使用当前映射。
    std::shared_lock owner_locker{image_ctx.owner_lock};
    std::shared_lock image_locker{image_ctx.image_lock};
    // 此处只看当前映射是否存在，与辅助映射是否打开成功无关。
    if (image_ctx.object_map != nullptr) {
      CephContext *cct = image_ctx.cct;
      ldout(cct, 5) << this << " " << __func__ << dendl;

      Context *ctx = create_context_callback<
        SnapshotRollbackRequest<I>,
        &SnapshotRollbackRequest<I>::handle_rollback_object_map>(this);
      // 由对象映射层读取快照映射并处理当前映射写入或失效。
      image_ctx.object_map->rollback(m_snap_id, ctx);
      return;
    }
  }

  // 未启用当前映射时直接进入数据回滚。
  send_rollback_objects();
}

// 映射层返回失败时移除不能继续信任的本地映射。
template <typename I>
Context *SnapshotRollbackRequest<I>::handle_rollback_object_map(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 失败时不再启动对象回滚。
  if (*result < 0) {
    lderr(cct) << this << " " << __func__ << ": failed to roll back object "
               << "map: " << cpp_strerror(*result) << dendl;

    // 此时还未刷新映射，用空候选交换出旧映射交给析构释放。
    ceph_assert(m_object_map == nullptr);
    apply();
    return this->create_context_finisher(*result);
  }

  // 映射阶段通过后再并发恢复数据对象。
  send_rollback_objects();
  return nullptr;
}

// 按当前条带布局计算待恢复范围，并让限流器汇总结果。
template <typename I>
void SnapshotRollbackRequest<I>::send_rollback_objects() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 启动限流器时持有所有权读锁，满足首批对象发送条件。
  std::shared_lock owner_locker{image_ctx.owner_lock};
  uint64_t num_objects;
  {
    // 在镜像读锁内按调容后的实际容量计算对象数。
    std::shared_lock image_locker{image_ctx.image_lock};
    num_objects = Striper::get_num_objects(image_ctx.layout,
                                           image_ctx.get_current_size());
  }

  // 由限流器在所有在途项结束后回调一次。
  Context *ctx = create_context_callback<
    SnapshotRollbackRequest<I>,
    &SnapshotRollbackRequest<I>::handle_rollback_objects>(this);
  // 工厂按序号创建任务，每项都使用调容前范围和同一份快照映射。
  typename AsyncObjectThrottle<I>::ContextFactory context_factory(
    boost::lambda::bind(boost::lambda::new_ptr<C_RollbackObject<I> >(),
      boost::lambda::_1, &image_ctx, m_snap_id, boost::lambda::_2,
      m_head_num_objects, m_snap_object_map));
  // 限流器遍历从零到新对象数的左闭右开区间，检查外层取消标记并按序号报告进度。
  AsyncObjectThrottle<I> *throttle = new AsyncObjectThrottle<I>(
    this, image_ctx, context_factory, ctx, &m_prog_ctx, 0, num_objects);
  // 以管理操作并发配置限制同时等待的对象请求数。
  throttle->start_ops(
    image_ctx.config.template get_val<uint64_t>("rbd_concurrent_management_ops"));
}

// 限流器忽略对象完成时的未找到错误，其他汇总失败会阻止刷新映射。
template <typename I>
Context *SnapshotRollbackRequest<I>::handle_rollback_objects(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 取消会阻止继续派发并等待在途项结束，此处向上保留重启信号。
  if (*result == -ERESTART) {
    ldout(cct, 5) << "snapshot rollback operation interrupted" << dendl;
    return this->create_context_finisher(*result);
  // 其他失败也直接收尾，已经恢复的对象不会在此撤销。
  } else if (*result < 0) {
    lderr(cct) << "failed to rollback objects: " << cpp_strerror(*result)
               << dendl;
    return this->create_context_finisher(*result);
  }

  // 全部任务结束后才切换到回滚后的映射视图。
  return send_refresh_object_map();
}

// 为当前版本重新打开持久映射，避免沿用原有内存内容。
template <typename I>
Context *SnapshotRollbackRequest<I>::send_refresh_object_map() {
  I &image_ctx = this->m_image_ctx;

  bool object_map_enabled;
  {
    // 在所有权和镜像读锁下重新采样当前映射是否启用。
    std::shared_lock owner_locker{image_ctx.owner_lock};
    std::shared_lock image_locker{image_ctx.image_lock};
    object_map_enabled = (image_ctx.object_map != nullptr);
  }
  // 无映射可刷新时仍要使回滚前的数据缓存失效。
  if (!object_map_enabled) {
    return send_invalidate_cache();
  }

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 用无快照哨兵创建当前版本的候选映射。
  m_object_map = image_ctx.create_object_map(CEPH_NOSNAP);

  Context *ctx = create_context_callback<
    SnapshotRollbackRequest<I>,
    &SnapshotRollbackRequest<I>::handle_refresh_object_map>(this);
  // 先异步载入候选内容，成功前不将其发布给镜像。
  m_object_map->open(ctx);
  return nullptr;
}

// 决定发布新映射还是清除已过期的旧映射。
template <typename I>
Context *SnapshotRollbackRequest<I>::handle_refresh_object_map(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 刷新失败时丢弃未成功打开的候选实例。
  if (*result < 0) {
    lderr(cct) << this << " " << __func__ << ": failed to open object map: "
               << cpp_strerror(*result) << dendl;
    m_object_map->put();
    m_object_map = nullptr;
    // 用空指针换出旧映射，直接返回错误并跳过缓存失效阶段。
    apply();

    return this->create_context_finisher(*result);
  }

  // 新映射已载入，下一步切换映射并清理缓存。
  return send_invalidate_cache();
}

// 先应用映射变更，再清除仍可能含旧对象内容的缓存。
template <typename I>
Context *SnapshotRollbackRequest<I>::send_invalidate_cache() {
  I &image_ctx = this->m_image_ctx;

  // 交换后请求字段可能持有被替换下来的旧映射。
  apply();

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 有旧映射时将其传给带引用参数的回调工厂。
  if(m_object_map != nullptr) {
    Context *ctx = create_context_callback<
      SnapshotRollbackRequest<I>,
      &SnapshotRollbackRequest<I>::handle_invalidate_cache>(this, m_object_map);
    // 等分发层返回失效结果再结束请求。
    image_ctx.io_image_dispatcher->invalidate_cache(ctx);
  }
  else {
    // 无旧映射时使用仅绑定请求的回调执行同一缓存清理。
    Context *ctx = create_context_callback<
      SnapshotRollbackRequest<I>,
      &SnapshotRollbackRequest<I>::handle_invalidate_cache>(this);
    image_ctx.io_image_dispatcher->invalidate_cache(ctx);
  }
  return nullptr;
}

// 保留缓存失效的实际结果，即使对象数据已经回滚。
template <typename I>
Context *SnapshotRollbackRequest<I>::handle_invalidate_cache(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 此处不豁免忙错误，负值也会交给最终收尾。
  if (*result < 0) {
    lderr(cct) << "failed to invalidate cache: " << cpp_strerror(*result)
               << dendl;
  }
  // 如需提交结束事件，阻写将一直保留到提交回调销毁请求。
  return this->create_context_finisher(*result);
}

// 以一次指针交换发布新映射，错误路径也可用空值撤下旧映射。
template <typename I>
void SnapshotRollbackRequest<I>::apply() {
  I &image_ctx = this->m_image_ctx;

  // 按所有权读锁、镜像写锁的顺序隔离映射读者和替换操作。
  std::shared_lock owner_locker{image_ctx.owner_lock};
  std::unique_lock image_locker{image_ctx.image_lock};
  // 只有镜像仍持有映射时才交换，避免重新启用已关闭的映射。
  if (image_ctx.object_map != nullptr) {
    // 旧引用随交换转入请求，由析构统一释放。
    std::swap(m_object_map, image_ctx.object_map);
  }
}

} // namespace operation
} // namespace librbd

template class librbd::operation::SnapshotRollbackRequest<librbd::ImageCtx>;
