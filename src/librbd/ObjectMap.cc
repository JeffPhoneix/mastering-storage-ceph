// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/ObjectMap.h"
#include "librbd/BlockGuard.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/object_map/RefreshRequest.h"
#include "librbd/object_map/ResizeRequest.h"
#include "librbd/object_map/SnapshotCreateRequest.h"
#include "librbd/object_map/SnapshotRemoveRequest.h"
#include "librbd/object_map/SnapshotRollbackRequest.h"
#include "librbd/object_map/UnlockRequest.h"
#include "librbd/object_map/UpdateRequest.h"
#include "librbd/Utils.h"
#include "common/dout.h"
#include "common/errno.h"

#include "include/rados/librados.hpp"

#include "cls/lock/cls_lock_client.h"
#include "cls/rbd/cls_rbd_types.h"
#include "include/stringify.h"
#include "osdc/Striper.h"

#include <iomanip>
#include <shared_mutex> // for std::shared_lock
#include <sstream>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ObjectMap: " << this << " " << __func__ \
                           << ": "

namespace librbd {

using librbd::util::create_context_callback;

// 为指定镜像版本建立本地锁和独立的更新区间集合。
template <typename I>
ObjectMap<I>::ObjectMap(I &image_ctx, uint64_t snap_id)
  : RefCountedObject(image_ctx.cct),
    m_image_ctx(image_ctx), m_snap_id(snap_id),
    m_lock(ceph::make_shared_mutex(util::unique_lock_name("librbd::ObjectMap::lock", this))),
    m_update_guard(new UpdateGuard(m_image_ctx.cct)) {
}

// 实例引用耗尽时释放区间保护器。
template <typename I>
ObjectMap<I>::~ObjectMap() {
  delete m_update_guard;
}

// 只删除头版本的映射对象，返回提交结果。
template <typename I>
int ObjectMap<I>::aio_remove(librados::IoCtx &io_ctx, const std::string &image_id,
			     librados::AioCompletion *c) {
  return io_ctx.aio_remove(object_map_name(image_id, CEPH_NOSNAP), c);
}

// 按镜像标识和快照号生成元数据池内的映射对象名。
template <typename I>
std::string ObjectMap<I>::object_map_name(const std::string &image_id,
				          uint64_t snap_id) {
  // 头版本直接使用公共前缀和镜像标识。
  std::string oid(RBD_OBJECT_MAP_PREFIX + image_id);
  // 快照使用独立对象，后缀为补零到十六位的十六进制编号。
  if (snap_id != CEPH_NOSNAP) {
    std::stringstream snap_suffix;
    snap_suffix << "." << std::setfill('0') << std::setw(16) << std::hex
		<< snap_id;
    oid += snap_suffix.str();
  }
  return oid;
}

// 用实际布局换算镜像容量，核对服务端可表示的条目数。
template <typename I>
bool ObjectMap<I>::is_compatible(const file_layout_t& layout, uint64_t size) {
  // 条带可能跨多个对象，不能只用字节数除以对象大小。
  uint64_t object_count = Striper::get_num_objects(layout, size);
  return (object_count <= cls::rbd::MAX_OBJECT_MAP_OBJECT_COUNT);
}

// 取得单个对象的状态副本。
template <typename I>
uint8_t ObjectMap<I>::operator[](uint64_t object_no) const
{
  // 将下标校验和取值放在同一次读锁内，防止缩容使下标失效。
  std::shared_lock locker{m_lock};
  ceph_assert(object_no < m_object_map.size());
  return m_object_map[object_no];
}

// 读请求先核对请求快照与当前视图相同，再据此判断能否跳过本层读取。
template <typename I>
bool ObjectMap<I>::object_may_exist(uint64_t object_no) const
{
  // 调用方稳定当前快照和特性，再由位图读锁保护单项访问。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));

  // Fall back to default logic if object map is disabled or invalid
  // 未启用映射时没有依据排除本层数据。
  if (!m_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP,
                                 m_image_ctx.image_lock)) {
    return true;
  }

  bool flags_set;
  // 查询当前读视图的失效位，快照和头版本各有自己的标志。
  int r = m_image_ctx.test_flags(m_image_ctx.snap_id,
                                 RBD_FLAG_OBJECT_MAP_INVALID,
                                 m_image_ctx.image_lock, &flags_set);
  // 查询出错和明确失效都要回退，不能据此把数据当成空洞。
  if (r < 0 || flags_set) {
    return true;
  }

  // 可信映射仅在明确缺失时允许转查父层，待删除状态仍可能有数据。
  uint8_t state = (*this)[object_no];
  bool exists = (state != OBJECT_NONEXISTENT);
  ldout(m_image_ctx.cct, 20) << "object_no=" << object_no << " r=" << exists
			     << dendl;
  return exists;
}

// 在发出元数据写之前过滤重复或不适用的状态转换。
template <typename I>
bool ObjectMap<I>::update_required(const ceph::BitVector<2>::Iterator& it,
                                   uint8_t new_state) {
  // 迭代器要求调用者一直持有位图锁。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  uint8_t state = *it;
  // 已缺失的对象无需进入待删除态，只有待删除项才可转为不存在。
  if ((state == new_state) ||
      (new_state == OBJECT_PENDING && state == OBJECT_NONEXISTENT) ||
      (new_state == OBJECT_NONEXISTENT && state != OBJECT_PENDING)) {
    return false;
  }
  return true;
}

// 将映射的加载和校验委托给刷新请求。
template <typename I>
void ObjectMap<I>::open(Context *on_finish) {
  // 将刷新结果转给打开调用者，调用者在回调前须保留映射实例。
  Context *ctx = create_context_callback<Context>(on_finish, this);

  // 刷新请求借用同一把锁发布加载后的位图。
  auto req = object_map::RefreshRequest<I>::create(
    m_image_ctx, &m_lock, &m_object_map, m_snap_id, ctx);
  req->send();
}

// 按版本决定是否需要排空更新并释放存储端锁。
template <typename I>
void ObjectMap<I>::close(Context *on_finish) {
  // 统一包装关闭通知，外层释放锁的请求会在关闭返回后放下映射引用。
  Context *ctx = create_context_callback<Context>(on_finish, this);

  // 快照无需解头版本锁，仍通过工作队列异步完成。
  if (m_snap_id != CEPH_NOSNAP) {
    m_image_ctx.op_work_queue->queue(ctx, 0);
    return;
  }

  // 等待回调触发后才向存储端发出解锁请求。
  ctx = new LambdaContext([this, ctx](int r) {
      auto req = object_map::UnlockRequest<I>::create(m_image_ctx, ctx);
      req->send();
    });

  // ensure the block guard for aio updates is empty before unlocking
  // the object map
  // 包括被重叠区间挡住而尚未发出的更新也必须退出。
  m_async_op_tracker.wait_for_ops(ctx);
}

// 用调用者准备好的整张位图替换本地内容。
template <typename I>
bool ObjectMap<I>::set_object_map(ceph::BitVector<2> &target_object_map) {
  // 外层锁稳定所有权和镜像特性，要求对象映射已启用。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  ceph_assert(m_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP,
                                        m_image_ctx.image_lock));
  // 独占位图锁使读者只能看到替换前或替换后的完整内容。
  std::unique_lock locker{m_lock};
  m_object_map = target_object_map;
  return true;
}

// 提交从快照恢复头版本映射的请求。
template <typename I>
void ObjectMap<I>::rollback(uint64_t snap_id, Context *on_finish) {
  // 调用方保持镜像视图稳定，内部写锁串行化回滚的发起。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));

  std::unique_lock locker{m_lock};
  // 将回滚结果接回发起方的完成接口。
  Context *ctx = create_context_callback<Context>(on_finish, this);

  // 回滚请求按快照编号读取源映射，这里不直接改写内存条目。
  object_map::SnapshotRollbackRequest *req =
    new object_map::SnapshotRollbackRequest(m_image_ctx, snap_id, ctx);
  req->send();
}

// 发起新快照的映射创建。
template <typename I>
void ObjectMap<I>::snapshot_add(uint64_t snap_id, Context *on_finish) {
  // 在镜像锁下确认启用了映射且目标是实际快照。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  ceph_assert((m_image_ctx.features & RBD_FEATURE_OBJECT_MAP) != 0);
  ceph_assert(snap_id != CEPH_NOSNAP);

  // 先包装调用者回调，再把内存位图地址交给异步创建请求。
  Context *ctx = create_context_callback<Context>(on_finish, this);

  // 将位图和保护锁一并交给创建请求维护快照状态。
  object_map::SnapshotCreateRequest *req =
    new object_map::SnapshotCreateRequest(m_image_ctx, &m_lock, &m_object_map,
                                          snap_id, ctx);
  req->send();
}

// 为将被移除的快照启动映射清理。
template <typename I>
void ObjectMap<I>::snapshot_remove(uint64_t snap_id, Context *on_finish) {
  // 删除路径要求镜像写锁，避免与快照表变化交错。
  ceph_assert(ceph_mutex_is_wlocked(m_image_ctx.image_lock));
  ceph_assert((m_image_ctx.features & RBD_FEATURE_OBJECT_MAP) != 0);
  ceph_assert(snap_id != CEPH_NOSNAP);

  // 通过回调通知上层何时结束本次清理。
  Context *ctx = create_context_callback<Context>(on_finish, this);

  // 由删除请求处理指定版本及其对后续版本的影响。
  object_map::SnapshotRemoveRequest *req =
    new object_map::SnapshotRemoveRequest(m_image_ctx, &m_lock, &m_object_map,
                                          snap_id, ctx);
  req->send();
}

// 保存当前版本的完整对象映射。
template <typename I>
void ObjectMap<I>::aio_save(Context *on_finish) {
  // 在所有权和镜像视图稳定期间核实映射功能可用。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  ceph_assert(m_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP,
                                        m_image_ctx.image_lock));
  // 编码时禁止其他线程改变位图长度或表项。
  std::shared_lock locker{m_lock};

  librados::ObjectWriteOperation op;
  // 头版本把存储端独占锁校验和写入放进同一个操作。
  if (m_snap_id == CEPH_NOSNAP) {
    rados::cls::lock::assert_locked(&op, RBD_LOCK_NAME, ClsLockType::EXCLUSIVE, "", "");
  }
  // 把当前两位状态序列编码进写操作。
  cls_client::object_map_save(&op, m_object_map);

  // 将保存结果适配为可由存储端完成对象触发的回调。
  Context *ctx = create_context_callback<Context>(on_finish, this);

  // 按绑定版本选定目标，完成对象将存储端结果转给上层。
  std::string oid(object_map_name(m_image_ctx.id, m_snap_id));
  librados::AioCompletion *comp = util::create_rados_callback(ctx);

  // 通过元数据池提交，返回零只确认提交成功。
  int r = m_image_ctx.md_ctx.aio_operate(oid, comp, &op);
  ceph_assert(r == 0);
  // 释放提交方的完成对象引用，异步路径仍持有自己的引用。
  comp->release();
}

// 发起镜像容量变化所需的映射扩缩。
template <typename I>
void ObjectMap<I>::aio_resize(uint64_t new_size, uint8_t default_object_state,
			      Context *on_finish) {
  // 调用者持锁稳定镜像特性和独占锁对象。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  ceph_assert(m_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP,
                                        m_image_ctx.image_lock));
  // 需要监听者，启用独占锁时还必须由当前持有者执行。
  ceph_assert(m_image_ctx.image_watcher != NULL);
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  // 调整请求借用本实例的锁和位图，完成前这些成员必须有效。
  Context *ctx = create_context_callback<Context>(on_finish, this);

  // 传入目标字节数和扩容默认状态，由请求换算条目数。
  object_map::ResizeRequest *req = new object_map::ResizeRequest(
    m_image_ctx, &m_lock, &m_object_map, m_snap_id, new_size,
    default_object_state, ctx);
  req->send();
}

// 为头版本更新取得区间，冲突时保留整项等待重试。
template <typename I>
void ObjectMap<I>::detained_aio_update(UpdateOperation &&op) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  // 先稳定镜像视图，再独占位图以便立即复查并发变化。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  ceph_assert(ceph_mutex_is_wlocked(m_lock));

  BlockGuardCell *cell;
  // 以半开对象区间申请占用，成功时取回用于释放的单元。
  int r = m_update_guard->detain({op.start_object_no, op.end_object_no},
                                 &op, &cell);
  // 登记失败不会再有存储端回调，需自行报告错误并销账。
  if (r < 0) {
    lderr(cct) << "failed to detain object map update: " << cpp_strerror(r)
               << dendl;
    // 当前仍持锁，通过队列转交错误以避免重入。
    m_image_ctx.op_work_queue->queue(op.on_finish, r);
    // 配对入口处的登记，避免关闭永久等待。
    m_async_op_tracker.finish_op();
    return;
  } else if (r > 0) {
    ldout(cct, 20) << "detaining object map update due to in-flight update: "
                   << "start=" << op.start_object_no << ", "
		   << "end=" << op.end_object_no << ", "
                   << (op.current_state ?
                         stringify(static_cast<uint32_t>(*op.current_state)) :
                         "")
		   << "->" << static_cast<uint32_t>(op.new_state) << dendl;
    // 冲突项已由保护器保存，保留在途计数等待重新竞争。
    return;
  }

  ldout(cct, 20) << "in-flight update cell: " << cell << dendl;
  // 占用成功后将区间单元和原回调一起带入完成路径。
  Context *on_finish = op.on_finish;
  Context *ctx = new LambdaContext([this, cell, on_finish](int r) {
      handle_detained_aio_update(cell, r, on_finish);
    });
  // 即使重查后无需写入，也必须经包装回调释放区间。
  aio_update(CEPH_NOSNAP, op.start_object_no, op.end_object_no, op.new_state,
             op.current_state, op.parent_trace, op.ignore_enoent, ctx);
}

// 无论写入成功或失败都释放当前占用并推进等待者。
template <typename I>
void ObjectMap<I>::handle_detained_aio_update(BlockGuardCell *cell, int r,
                                              Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "cell=" << cell << ", r=" << r << dendl;

  typename UpdateGuard::BlockOperations block_ops;
  // 先从保护器取回被本区间阻塞的操作，再重新获取镜像锁。
  m_update_guard->release(cell, &block_ops);

  {
    // 按镜像锁、位图锁的顺序恢复提交条件。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    std::unique_lock locker{m_lock};
    // 逐项重新申请，仍与其他在途区间相交的项会再次排队。
    for (auto &op : block_ops) {
      detained_aio_update(std::move(op));
    }
  }

  // 在锁外传递原操作结果，等待项各自独立完成。
  on_finish->complete(r);
  // 最后销账，关闭路径此时才可能继续解锁。
  m_async_op_tracker.finish_op();
}

// 为已接管回调的区间执行最终校验并提交更新。
template <typename I>
void ObjectMap<I>::aio_update(uint64_t snap_id, uint64_t start_object_no,
                              uint64_t end_object_no, uint8_t new_state,
                              const boost::optional<uint8_t> &current_state,
                              const ZTracer::Trace &parent_trace,
                              bool ignore_enoent, Context *on_finish) {
  // 要求镜像锁稳定映射特性和监听者，存在独占锁时验证持有权。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  ceph_assert((m_image_ctx.features & RBD_FEATURE_OBJECT_MAP) != 0);
  ceph_assert(m_image_ctx.image_watcher != nullptr);
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());
  ceph_assert(start_object_no < end_object_no);

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "start=" << start_object_no << ", "
		 << "end=" << end_object_no << ", "
                 << (current_state ?
                       stringify(static_cast<uint32_t>(*current_state)) : "")
		 << "->" << static_cast<uint32_t>(new_state) << dendl;
  // 等待期间头版本可能缩容或已被先行操作改到目标状态。
  if (snap_id == CEPH_NOSNAP) {
    ceph_assert(ceph_mutex_is_wlocked(m_lock));
    // 按最新长度重新裁剪，避免访问已经移除的条目。
    end_object_no = std::min(end_object_no, m_object_map.size());
    // 区间已消失时异步报成功，让包装回调照常释放占用。
    if (start_object_no >= end_object_no) {
      ldout(cct, 20) << "skipping update of invalid object map" << dendl;
      m_image_ctx.op_work_queue->queue(on_finish, 0);
      return;
    }

    auto it = m_object_map.begin() + start_object_no;
    auto end_it = m_object_map.begin() + end_object_no;
    // 只需找到一项仍要更新，旧值条件留给实际更新请求检查。
    for (; it != end_it; ++it) {
      if (update_required(it, new_state)) {
        break;
      }
    }
    // 全部已满足时也要触发回调，与公开接口的同步跳过不同。
    if (it == end_it) {
      ldout(cct, 20) << "object map update not required" << dendl;
      m_image_ctx.op_work_queue->queue(on_finish, 0);
      return;
    }
  }

  // 将目标版本、条件和缺失容忍策略交给分批更新请求。
  auto req = object_map::UpdateRequest<I>::create(
    m_image_ctx, &m_lock, &m_object_map, snap_id, start_object_no,
    end_object_no, new_state, current_state, parent_trace, ignore_enoent,
    on_finish);
  // 各批返回后由更新请求汇总，失败还可能转入映射失效流程。
  req->send();
}

} // namespace librbd

template class librbd::ObjectMap<librbd::ImageCtx>;

