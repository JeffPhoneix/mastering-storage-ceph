// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "DeepCopyRequest.h"
#include "common/errno.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/deep_copy/ImageCopyRequest.h"
#include "librbd/deep_copy/MetadataCopyRequest.h"
#include "librbd/deep_copy/SnapshotCopyRequest.h"
#include "librbd/internal.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::DeepCopyRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {

using namespace librbd::deep_copy;

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;
using librbd::util::unique_lock_name;

// 以目标集群管理引用计数，保存跨阶段使用的复制参数。
template <typename I>
DeepCopyRequest<I>::DeepCopyRequest(I *src_image_ctx, I *dst_image_ctx,
                                    librados::snap_t src_snap_id_start,
                                    librados::snap_t src_snap_id_end,
                                    librados::snap_t dst_snap_id_start,
                                    bool flatten,
                                    const ObjectNumber &object_number,
                                    asio::ContextWQ *work_queue,
                                    SnapSeqs *snap_seqs,
                                    deep_copy::Handler *handler,
                                    Context *on_finish)
  : RefCountedObject(dst_image_ctx->cct), m_src_image_ctx(src_image_ctx),
    m_dst_image_ctx(dst_image_ctx), m_src_snap_id_start(src_snap_id_start),
    m_src_snap_id_end(src_snap_id_end), m_dst_snap_id_start(dst_snap_id_start),
    // 续传点按值保存，避免依赖调用方临时对象。
    m_flatten(flatten), m_object_number(object_number),
    // 队列、快照对应表和进度接收者由外部维持寿命。
    m_work_queue(work_queue), m_snap_seqs(snap_seqs), m_handler(handler),
    m_on_finish(on_finish), m_cct(dst_image_ctx->cct),
    // 每笔复制单独协调取消和子请求切换。
    m_lock(ceph::make_mutex(unique_lock_name("DeepCopyRequest::m_lock", this))) {
}

// 检查两个可取消阶段都已释放额外引用。
template <typename I>
DeepCopyRequest<I>::~DeepCopyRequest() {
  ceph_assert(m_snapshot_copy_request == nullptr);
  ceph_assert(m_image_copy_request == nullptr);
}

// 在修改目标之前检查数据访问条件与源复制边界。
template <typename I>
void DeepCopyRequest<I>::send() {
  // 源数据池不可用时以设备不存在结束，无法读取对象。
  if (!m_src_image_ctx->data_ctx.is_valid()) {
    lderr(m_cct) << "missing data pool for source image" << dendl;
    finish(-ENODEV);
    return;
  }

  // 即使源可读，目标没有有效数据池也不能开始复制。
  if (!m_dst_image_ctx->data_ctx.is_valid()) {
    lderr(m_cct) << "missing data pool for destination image" << dendl;
    finish(-ENODEV);
    return;
  }

  // 在源镜像锁下检查显式指定的快照。
  int r = validate_copy_points();
  // 原样交付校验错误，不创建快照子请求。
  if (r < 0) {
    finish(r);
    return;
  }

  // 先复制快照结构，后续对象写入依赖目标快照编号。
  send_copy_snapshots();
}

// 记录取消意图，并通知当前仍可访问的子请求。
template <typename I>
void DeepCopyRequest<I>::cancel() {
  // 与完成路径清空指针互斥，防止取消已释放的子请求。
  std::lock_guard locker{m_lock};

  ldout(m_cct, 20) << dendl;

  // 阶段切换间隙没有子请求时也保留取消意图。
  m_canceled = true;

  // 快照复制仍登记时由它协调自身的停止时机。
  if (m_snapshot_copy_request != nullptr) {
    m_snapshot_copy_request->cancel();
  }

  // 数据复制已接手时向对象复制流程转发取消。
  if (m_image_copy_request != nullptr) {
    m_image_copy_request->cancel();
  }
}

// 建立源到目标的快照映射，并让取消路径能找到子请求。
template <typename I>
void DeepCopyRequest<I>::send_copy_snapshots() {
  // 从检查标志到发布指针持续持锁，避免漏掉并发取消。
  m_lock.lock();
  // 若启动前已取消，先解锁再交付终态，回调可能释放本对象。
  if (m_canceled) {
    m_lock.unlock();
    finish(-ECANCELED);
    return;
  }

  ldout(m_cct, 20) << dendl;

  // 将快照阶段结果交回父请求判断能否继续。
  Context *ctx = create_context_callback<
    DeepCopyRequest<I>, &DeepCopyRequest<I>::handle_copy_snapshots>(this);
  // 两端基线和展平选择共同传给快照子请求。
  m_snapshot_copy_request = SnapshotCopyRequest<I>::create(
    m_src_image_ctx, m_dst_image_ctx, m_src_snap_id_start, m_src_snap_id_end,
    m_dst_snap_id_start, m_flatten, m_work_queue, m_snap_seqs, ctx);
  // 额外保留一份引用，直到完成处理撤回可取消指针。
  m_snapshot_copy_request->get();
  // 发布后解锁，允许发送过程中立即回调。
  m_lock.unlock();

  // 从此由快照子请求负责推进本阶段。
  m_snapshot_copy_request->send();
}

// 收回快照请求引用，保留实际错误优先于并发取消。
template <typename I>
void DeepCopyRequest<I>::handle_copy_snapshots(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  {
    // 取消线程不能在释放引用与清空指针之间访问子请求。
    std::lock_guard locker{m_lock};
    // 归还发送前为转发取消保留的引用。
    m_snapshot_copy_request->put();
    m_snapshot_copy_request = nullptr;
    // 子请求成功但父请求已取消时仍须阻止数据复制。
    if (r == 0 && m_canceled) {
      r = -ECANCELED;
    }
  }

  // 已取消时直接通知发起者，不再启动对象操作。
  if (r == -ECANCELED) {
    ldout(m_cct, 10) << "snapshot copy canceled" << dendl;
    finish(r);
    return;
  // 快照失败时映射可能不完整，原样交付错误。
  } else if (r < 0) {
    lderr(m_cct) << "failed to copy snapshot metadata: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 复制到当前版本时还需补上快照列表之外的对应项。
  if (m_src_snap_id_end == CEPH_NOSNAP) {
    // 两端当前版本都用同一特殊编号表示。
    (*m_snap_seqs)[CEPH_NOSNAP] = CEPH_NOSNAP;
  }

  // 现在对象复制可按已建立的编号关系写入目标。
  send_copy_image();
}

// 启动数据复制并登记可取消的活动请求。
template <typename I>
void DeepCopyRequest<I>::send_copy_image() {
  // 在发布新指针前重新检查快照收尾之后到达的取消。
  m_lock.lock();
  // 命中取消时先释放请求锁，再结束父请求。
  if (m_canceled) {
    m_lock.unlock();
    finish(-ECANCELED);
    return;
  }

  ldout(m_cct, 20) << dendl;

  // 让所有对象的汇总结果回到数据阶段收尾函数。
  Context *ctx = create_context_callback<
    DeepCopyRequest<I>, &DeepCopyRequest<I>::handle_copy_image>(this);
  // 子请求按快照映射、展平选项和已完成对象号安排复制。
  m_image_copy_request = ImageCopyRequest<I>::create(
    m_src_image_ctx, m_dst_image_ctx, m_src_snap_id_start, m_src_snap_id_end,
    m_dst_snap_id_start, m_flatten, m_object_number, *m_snap_seqs, m_handler,
    ctx);
  // 保留活动引用直到数据完成处理接管。
  m_image_copy_request->get();
  // 锁外启动，避免回调重新取得同一把锁。
  m_lock.unlock();

  // 对象拆分和进度汇报由数据子请求承担。
  m_image_copy_request->send();
}

// 结束可取消的数据阶段，成功后才处理目标对象映射。
template <typename I>
void DeepCopyRequest<I>::handle_copy_image(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  {
    // 与取消转发互斥地释放并撤下活动子请求。
    std::lock_guard locker{m_lock};
    m_image_copy_request->put();
    m_image_copy_request = nullptr;
    // 并发取消只覆盖成功结果，不掩盖复制错误。
    if (r == 0 && m_canceled) {
      r = -ECANCELED;
    }
  }

  // 取消后跳过对象映射和元数据阶段。
  if (r == -ECANCELED) {
    ldout(m_cct, 10) << "image copy canceled" << dendl;
    finish(r);
    return;
  // 对象复制失败直接返回，父请求不在此撤销已写对象。
  } else if (r < 0) {
    lderr(m_cct) << "failed to copy image: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 通过最后一次取消检查后开始整理目标对象映射。
  send_copy_object_map();
}

// 按目标特性和复制终点选择跳过、刷新或先回滚对象映射。
template <typename I>
void DeepCopyRequest<I>::send_copy_object_map() {
  // local ref so the unlocks don't touch 'this', which rollback() may free
  I &dst_image_ctx = *m_dst_image_ctx;
  // 先稳定独占锁对象，再读取目标特性和映射指针。
  dst_image_ctx.owner_lock.lock_shared();
  dst_image_ctx.image_lock.lock_shared();

  // 目标未启用对象映射时释放两把读锁，直接进入元数据阶段。
  if (!dst_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP,
                                   dst_image_ctx.image_lock)) {
    dst_image_ctx.image_lock.unlock_shared();
    dst_image_ctx.owner_lock.unlock_shared();
    send_copy_metadata();
    return;
  }
  // 源终点为当前版本时无需从某个快照恢复映射。
  if (m_src_snap_id_end == CEPH_NOSNAP) {
    dst_image_ctx.image_lock.unlock_shared();
    dst_image_ctx.owner_lock.unlock_shared();
    // 解锁后仅重新打开目标当前版本的映射。
    send_refresh_object_map();
    return;
  }

  // 快照回滚依赖目标镜像已有对象映射实例。
  ceph_assert(dst_image_ctx.object_map != nullptr);

  ldout(m_cct, 20) << dendl;

  Context *finish_op_ctx = nullptr;
  // if exclusive_lock is null, start_op() is never called and never sets r
  // 若独占锁对象已消失，默认提示上层重新启动操作。
  int r = -ERESTART;
  // 锁对象仍在也需登记操作，释放锁期间可能拒绝新操作。
  if (dst_image_ctx.exclusive_lock != nullptr) {
    finish_op_ctx = dst_image_ctx.exclusive_lock->start_op(&r);
  }
  // 未获操作凭据时按逆序解锁并返回登记错误。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    dst_image_ctx.image_lock.unlock_shared();
    dst_image_ctx.owner_lock.unlock_shared();
    finish(r);
    return;
  }

  // rollback the object map (copy snapshot object map to HEAD)
  // 回调分别负责复制结果和独占锁在途计数。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      // 先推进父请求，该调用可能释放当前对象。
      handle_copy_object_map(r);
      // 无论回滚成功与否都结束这次锁内操作登记。
      finish_op_ctx->complete(0);
    });
  // 快照阶段必须已为源终点建立目标编号。
  ceph_assert(m_snap_seqs->count(m_src_snap_id_end) > 0);
  // 取目标快照号，不能直接用源编号回滚。
  librados::snap_t copy_snap_id = (*m_snap_seqs)[m_src_snap_id_end];
  // 用该快照的对象映射恢复目标当前版本。
  dst_image_ctx.object_map->rollback(copy_snap_id, ctx);
  // 回调可能已同步结束父请求，后续只访问局部镜像引用。
  dst_image_ctx.image_lock.unlock_shared();
  dst_image_ctx.owner_lock.unlock_shared();
}

// 确认目标映射回滚结果后决定是否重载。
template <typename I>
void DeepCopyRequest<I>::handle_copy_object_map(int r) {
  ldout(m_cct, 20) << dendl;

  // 回滚失败时不发布新映射，保留底层错误。
  if (r < 0) {
    lderr(m_cct) << "failed to roll back object map: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 持久映射已更新，重新打开以同步内存状态。
  send_refresh_object_map();
}

// 为加载目标当前版本映射单独登记一次独占锁操作。
template <typename I>
void DeepCopyRequest<I>::send_refresh_object_map() {
  // if exclusive_lock is null, start_op() is never called and never sets r
  // 锁对象缺失时沿用可重启错误。
  int r = -ERESTART;
  Context *finish_op_ctx = nullptr;
  {
    // 读锁保证检查指针与登记操作期间锁对象稳定。
    std::shared_lock owner_locker{m_dst_image_ctx->owner_lock};
    // 即使前一步已获准回滚，刷新仍需重新取得操作凭据。
    if (m_dst_image_ctx->exclusive_lock != nullptr) {
      finish_op_ctx = m_dst_image_ctx->exclusive_lock->start_op(&r);
    }
  }
  // 无凭据时停止，避免在失去所有权后替换映射。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    finish(r);
    return;
  }

  ldout(m_cct, 20) << dendl;

  // 打开回调先处理发布或清理，再结束本次操作登记。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      handle_refresh_object_map(r);
      finish_op_ctx->complete(0);
    });
  // 新建当前版本映射，加载期间原映射仍在目标上。
  m_object_map = m_dst_image_ctx->create_object_map(CEPH_NOSNAP);
  // 异步打开完成后才能决定是否交换指针。
  m_object_map->open(ctx);
}

// 只发布完整打开的映射，失败时保留原映射。
template <typename I>
void DeepCopyRequest<I>::handle_refresh_object_map(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 打开失败的候选对象尚未交付镜像。
  if (r < 0) {
    lderr(m_cct) << "failed to open object map: " << cpp_strerror(r)
                 << dendl;
    // 直接销毁候选对象并将错误交给发起者。
    delete m_object_map;

    finish(r);
    return;
  }

  {
    // 排他持有目标镜像锁，避免读者与指针替换交错。
    std::unique_lock image_locker{m_dst_image_ctx->image_lock};
    // 镜像接管新映射，本请求接手原映射。
    std::swap(m_dst_image_ctx->object_map, m_object_map);
  }
  // 锁外归还旧映射引用，其他持有者仍可用自己的引用。
  m_object_map->put();

  // 映射切换完成后再复制镜像元数据。
  send_copy_metadata();
}

// 将剩余的镜像元数据交给专门的复制请求。
template <typename I>
void DeepCopyRequest<I>::send_copy_metadata() {
  ldout(m_cct, 20) << dendl;

  // 最后一个子请求的结果决定总完成状态。
  Context *ctx = create_context_callback<
    DeepCopyRequest<I>, &DeepCopyRequest<I>::handle_copy_metadata>(this);
  // 元数据沿相同源和目标镜像复制。
  auto request = MetadataCopyRequest<I>::create(m_src_image_ctx,
                                                m_dst_image_ctx, ctx);
  // 此阶段未登记可取消指针，由完成回调接续。
  request->send();
}

// 汇总最后阶段结果，已完成的数据阶段不会在这里重跑。
template <typename I>
void DeepCopyRequest<I>::handle_copy_metadata(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 元数据失败仍使整笔深拷贝返回错误。
  if (r < 0) {
    lderr(m_cct) << "failed to copy metadata: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 所需阶段均成功后才报告零。
  finish(0);
}

// 在同一份源快照视图中检查两个边界。
template <typename I>
int DeepCopyRequest<I>::validate_copy_points() {
  // 共享锁阻止检查期间快照表被并发修改。
  std::shared_lock image_locker{m_src_image_ctx->image_lock};

  // 零起点无需查表，指定的基线缺失则参数无效。
  if (m_src_snap_id_start != 0 &&
      m_src_image_ctx->snap_info.find(m_src_snap_id_start) ==
      m_src_image_ctx->snap_info.end()) {
    lderr(m_cct) << "invalid start snap_id " << m_src_snap_id_start << dendl;
    return -EINVAL;
  }

  // 当前版本无需快照记录，其他终点必须存在。
  if (m_src_snap_id_end != CEPH_NOSNAP &&
      m_src_image_ctx->snap_info.find(m_src_snap_id_end) ==
      m_src_image_ctx->snap_info.end()) {
    lderr(m_cct) << "invalid end snap_id " << m_src_snap_id_end << dendl;
    return -EINVAL;
  }

  // 这里只确认存在性，未比较两个编号的先后。
  return 0;
}

// 统一交付结果并结束本请求持有的生命周期。
template <typename I>
void DeepCopyRequest<I>::finish(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 回调运行期间仍保留请求自己的引用。
  m_on_finish->complete(r);
  // 最后一个引用可能在这里释放，此后不能访问成员。
  put();
}

} // namespace librbd

template class librbd::DeepCopyRequest<librbd::ImageCtx>;
