// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/CopyupRequest.h"
#include "include/neorados/RADOS.hpp"
#include "common/ceph_context.h"
#include "common/ceph_mutex.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/AsioEngine.h"
#include "librbd/AsyncObjectThrottle.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/asio/Utils.h"
#include "librbd/deep_copy/ObjectCopyRequest.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/ObjectRequest.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Utils.h"

#include <boost/lambda/bind.hpp>
#include <boost/lambda/construct.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::CopyupRequest: " << this            \
                           << " " << __func__ << ": "                          \
                           << data_object_name(m_image_ctx, m_object_no) << " "

namespace librbd {
namespace io {

using librbd::util::data_object_name;

namespace {

// 每个节流任务只更新一个指定版本中同一对象的映射状态。
template <typename I>
class C_UpdateObjectMap : public C_AsyncObjectThrottle<I> {
public:
  // 按下标借用复制请求保存的版本列表，避免每个任务复制整表。
  C_UpdateObjectMap(AsyncObjectThrottle<I> &throttle, I *image_ctx,
                    uint64_t object_no, uint8_t head_object_map_state,
                    const std::vector<uint64_t> *snap_ids,
                    bool first_snap_is_clean, const ZTracer::Trace &trace,
                    size_t snap_id_idx)
    : C_AsyncObjectThrottle<I>(throttle, *image_ctx), m_object_no(object_no),
      m_head_object_map_state(head_object_map_state), m_snap_ids(*snap_ids),
      m_first_snap_is_clean(first_snap_is_clean), m_trace(trace),
      m_snap_id_idx(snap_id_idx)
  {
  }

  // 返回正数让节流器同步跳过，返回零表示还有异步回调。
  int send() override {
    auto& image_ctx = this->m_image_ctx;
    // 调度方须持有所有权锁，先确认独占锁组件仍可用。
    ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
    // 没有独占锁组件时不再发起映射修改。
    if (image_ctx.exclusive_lock == nullptr) {
      return 1;
    }
    // 有组件时必须实际拥有镜像独占锁，进程内读锁不能替代它。
    ceph_assert(image_ctx.exclusive_lock->is_lock_owner());

    // 先持所有权锁再读锁镜像，稳定映射指针和特性位。
    std::shared_lock image_locker{image_ctx.image_lock};
    // 等待节流期间映射可能已撤下，此项同步结束。
    if (image_ctx.object_map == nullptr) {
      return 1;
    }

    // 节流器传入的是列表下标，取出后才是实际版本号。
    uint64_t snap_id = m_snap_ids[m_snap_id_idx];
    // 当前可写版本使用专门的哨兵值。
    if (snap_id == CEPH_NOSNAP) {
      // 当前版本采用上层按最后一项写决定的状态。
      return update_head();
    } else {
      // 历史版本按快照继承关系选择干净标志。
      return update_snapshot(snap_id);
    }
  }

  // 仅在当前版本的映射确实有更新时等待回调。
  int update_head() {
    auto& image_ctx = this->m_image_ctx;
    // 调用者须保持镜像锁以稳定对象映射。
    ceph_assert(ceph_mutex_is_locked(image_ctx.image_lock));

    // 允许映射层判断是否需要为当前对象提交更新。
    bool sent = image_ctx.object_map->template aio_update<Context>(
      CEPH_NOSNAP, m_object_no, m_head_object_map_state, {}, m_trace, false,
      this);
    // 未发送时不会收到回调，须告诉节流器立即回收任务。
    return (sent ? 0 : 1);
  }

  // 为一个历史快照标记对象已存在及其差异状态。
  int update_snapshot(uint64_t snap_id) {
    auto& image_ctx = this->m_image_ctx;
    // 在同一镜像锁保护下读取快速差异特性并提交更新。
    ceph_assert(ceph_mutex_is_locked(image_ctx.image_lock));

    // 默认按有变化的已存在对象处理。
    uint8_t state = OBJECT_EXISTS;
    // 开启快速差异时，后继版本或已有继承依据的首版本可标干净。
    if (image_ctx.test_features(RBD_FEATURE_FAST_DIFF, image_ctx.image_lock) &&
        (m_snap_id_idx > 0 || m_first_snap_is_clean)) {
      // first snapshot should be exists+dirty since it contains
      // the copyup data -- later snapshots inherit the data.
      state = OBJECT_EXISTS_CLEAN;
    }

    // 对指定快照提交更新，完成时由当前任务归还节流名额。
    bool sent = image_ctx.object_map->template aio_update<Context>(
      snap_id, m_object_no, state, {}, m_trace, true, this);
    // 快照分支要求确已发送，随后返回零等待回调。
    ceph_assert(sent);
    return 0;
  }

private:
  // 各版本映射中待更新的同一对象下标。
  uint64_t m_object_no;
  // 当前版本的预期状态，历史快照另行计算。
  uint8_t m_head_object_map_state;
  // 借用外层复制请求保存的待更新版本序列。
  const std::vector<uint64_t> &m_snap_ids;
  // 首个待更新快照是否也可沿用更早版本的数据。
  bool m_first_snap_is_clean;
  // 借用复制请求的跟踪上下文关联映射更新。
  const ZTracer::Trace &m_trace;
  // 本任务在待更新列表内的零基下标。
  size_t m_snap_id_idx;
};

} // anonymous namespace

// 创建时将复制单独纳入子镜像的异步操作链。
template <typename I>
CopyupRequest<I>::CopyupRequest(I *ictx, uint64_t objectno,
                                Extents &&image_extents, ImageArea area,
                                const ZTracer::Trace &parent_trace)
  : m_image_ctx(ictx), m_object_no(objectno),
    m_image_extents(std::move(image_extents)), m_image_area(area),
    m_trace(librbd::util::create_trace(*m_image_ctx, "copy-up", parent_trace))
{
  // 对象写入需要可用的数据池上下文。
  ceph_assert(m_image_ctx->data_ctx.is_valid());
  // 后台读时复制可能晚于原读结束，单独挂链供关闭路径等待。
  m_async_op.start_op(*librbd::util::get_image_ctx(m_image_ctx));
}

// 在最后一次交付后撤销后台复制登记。
template <typename I>
CopyupRequest<I>::~CopyupRequest() {
  // 析构时不应还有等待本轮写结果的请求。
  ceph_assert(m_pending_requests.empty());
  // 摘链可能放行正在等待此复制的镜像关闭流程。
  m_async_op.finish_op();
}

// 把同一子对象的并发写分到本轮合并集合或下轮重试队列。
template <typename I>
void CopyupRequest<I>::append_request(AbstractObjectWriteRequest<I> *req,
                                      const Extents& object_extents) {
  // 与父读完成时冻结集合共用请求锁，防止只登记写却漏记覆盖范围。
  std::lock_guard locker{m_lock};

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "object_request=" << req << ", "
                 << "append=" << m_append_request_permitted << dendl;
  // 只有截止前的请求能改变本轮待复制数据。
  if (m_append_request_permitted) {
    // 保持追加顺序，后续合并操作和确定最终映射状态都依赖它。
    m_pending_requests.push_back(req);

    // 遍历这项写承诺覆盖的对象内区间，比较写可给出空集合。
    for (auto [offset, length] : object_extents) {
      // 空写不占据任何父数据范围。
      if (length > 0) {
        // 合并相交区间，后面从父读结果中一次扣除。
        m_write_object_extents.union_insert(offset, length);
      }
    }
  } else {
    // 迟到写未参与本轮数据准备，不能按已写入直接完成。
    m_restart_requests.push_back(req);
  }
}

// 启动时重新检查创建以来可能变化的父关系。
template <typename I>
void CopyupRequest<I>::send() {
  // 重试也从父关系选择入口开始。
  read_from_parent();
}

// 在子镜像读锁下选择父数据来源并发出请求。
template <typename I>
void CopyupRequest<I>::read_from_parent() {
  auto cct = m_image_ctx->cct;
  // 防止检查父指针和取得父读上下文之间插入父层分离。
  std::shared_lock image_locker{m_image_ctx->image_lock};

  // 父层已经分离时按没有父数据进入统一回调。
  if (m_image_ctx->parent == nullptr) {
    ldout(cct, 5) << "parent detached" << dendl;

    // 投递到执行器，避免在持镜像锁的当前栈重入父读完成路径。
    m_image_ctx->asio_engine->post(
      [this]() { handle_read_from_parent(-ENOENT); });
    return;
  // 迁移中的镜像需按版本映射复制对象。
  } else if (is_deep_copy()) {
    // 深拷贝接管后不再发普通父读。
    deep_copy();
    return;
  }

  // 在父镜像登记独立读操作，完成适配器把结果交回本请求。
  auto comp = AioCompletion::create_and_start<
    CopyupRequest<I>,
    &CopyupRequest<I>::handle_read_from_parent>(
      this, librbd::util::get_image_ctx(m_image_ctx->parent), AIO_TYPE_READ);

  ldout(cct, 20) << "completion=" << comp
                 << " image_extents=" << m_image_extents
                 << " area=" << m_image_area << dendl;
  // 从内部入口读取重叠范围，同时收集稀疏位置和紧密排列的字节。
  auto req = io::ImageDispatchSpec::create_read(
    *m_image_ctx->parent, io::IMAGE_DISPATCH_LAYER_INTERNAL_START, comp,
    std::move(m_image_extents), m_image_area,
    ReadResult{&m_copyup_extent_map, &m_copyup_data},
    m_image_ctx->parent->get_data_io_context(), 0, 0, m_trace);
  // 父镜像调度器接手，后续由父读完成函数恢复。
  req->send();
}

// 处理普通父读结果并在固定写集合后准备对象复制。
template <typename I>
void CopyupRequest<I>::handle_read_from_parent(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 缺失父数据仍可能有写需执行，其他读错误直接结束。
  if (r < 0 && r != -ENOENT) {
    // 取请求锁阻止并发写在失败判定后加入本轮。
    m_lock.lock();
    // 关闭追加入口后再解锁通知，迟到写可重新执行。
    disable_append_requests();
    m_lock.unlock();

    lderr(cct) << "error reading from parent: " << cpp_strerror(r) << dendl;
    // 将父读错误交给本轮写，随后释放复制请求。
    finish(r);
    return;
  }

  // 先把父读的镜像偏移转换成可与覆盖集合比较的对象偏移。
  convert_copyup_extent_map();

  // 先取镜像读锁稳定快照，再取请求锁固定写集合。
  m_image_ctx->image_lock.lock_shared();
  m_lock.lock();
  // 从此新到的写不能改变即将裁剪的父数据。
  disable_append_requests();

  // 按快照需求保留父数据并让对象调度层预处理。
  r = prepare_copyup_data();
  // 预处理失败不能提交已被部分加工的缓冲区。
  if (r < 0) {
    // 按取锁逆序释放两把锁，再进入可能回调原写的收尾路径。
    m_lock.unlock();
    m_image_ctx->image_lock.unlock_shared();

    lderr(m_image_ctx->cct) << "failed to prepare copyup data: "
                            << cpp_strerror(r) << dendl;
    // 把对象层准备失败的错误交回本轮写。
    finish(r);
    return;
  }

  // 以处理后的有效数据判零，被覆盖的父字节可能已经剔除。
  m_copyup_is_zero = m_copyup_data.is_zero();
  // 连同待合并写的实际内容判断是否仍需复制。
  m_copyup_required = is_copyup_required();
  // 没有复制工作时连映射更新也跳过。
  if (!m_copyup_required) {
    // 先释放请求锁和镜像锁，避免持锁唤醒原写。
    m_lock.unlock();
    m_image_ctx->image_lock.unlock_shared();

    ldout(cct, 20) << "no-op, skipping" << dendl;
    // 以成功结束无需改动对象的空操作。
    finish(0);
    return;
  }

  // copyup() will affect snapshots only if parent data is not all
  // zeros.
  // 非零父数据可能影响快照，才需要枚举历史版本。
  if (!m_copyup_is_zero) {
    // 反向遍历镜像快照列表，使较早的版本先进入更新序列。
    m_snap_ids.insert(m_snap_ids.end(), m_image_ctx->snaps.rbegin(),
                      m_image_ctx->snaps.rend());
  }

  // 先退出数据准备临界区，映射阶段会按所有权锁在前的顺序重新取锁。
  m_lock.unlock();
  m_image_ctx->image_lock.unlock_shared();

  // 在真正写对象前协调历史版本和当前版本的对象映射。
  update_object_maps();
}

// 迁移路径通过对象深拷贝保留源到目标的版本关系。
template <typename I>
void CopyupRequest<I>::deep_copy() {
  auto cct = m_image_ctx->cct;
  // 父指针和迁移映射须在调用者持有镜像锁时读取。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->image_lock));
  ceph_assert(m_image_ctx->parent != nullptr);

  // 与写追加互斥，使用此刻已知的需求选择是否展开父层。
  m_lock.lock();
  // 标明走过深拷贝，后续不再按普通后台读复制组装操作。
  m_deep_copied = true;
  // 当前请求需要复制就强制展开，否则采用迁移自身的展开设置。
  m_flatten = is_copyup_required() ? true : m_image_ctx->migration_info.flatten;
  m_lock.unlock();

  ldout(cct, 20) << "flatten=" << m_flatten << dendl;

  // 明确标记迁移复制，使对象复制请求按迁移语义执行。
  uint32_t flags = deep_copy::OBJECT_COPY_REQUEST_FLAG_MIGRATION;
  // 仅在本轮确定展开时加入展开标志。
  if (m_flatten) {
    flags |= deep_copy::OBJECT_COPY_REQUEST_FLAG_FLATTEN;
  }

  // 用独立完成上下文接收深拷贝结果并复查写集合。
  auto ctx = librbd::util::create_context_callback<
    CopyupRequest<I>, &CopyupRequest<I>::handle_deep_copy>(this);
  // 以父镜像为源、当前镜像为目标，传入迁移快照映射和对象号。
  auto req = deep_copy::ObjectCopyRequest<I>::create(
    m_image_ctx->parent, m_image_ctx, 0, 0,
    m_image_ctx->migration_info.snap_map, m_object_no, flags, nullptr, ctx);

  // 提交后仍允许新写加入，结果到达前不冻结集合。
  req->send();
}

// 对照深拷贝结果和等待期间新增的写决定是否重试。
template <typename I>
void CopyupRequest<I>::handle_deep_copy(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 按镜像锁、请求锁的顺序同时稳定迁移状态与待写列表。
  m_image_ctx->image_lock.lock_shared();
  m_lock.lock();
  // 异步复制期间可能加入非空写，必须重算本轮需求。
  m_copyup_required = is_copyup_required();
  // 未展开且源对象缺失时，新增的复制需求可能要求读取更深父层。
  if (r == -ENOENT && !m_flatten && m_copyup_required) {
    // 释放两把锁并保持追加入口开放，让重试重新选择父路径。
    m_lock.unlock();
    m_image_ctx->image_lock.unlock_shared();

    ldout(cct, 10) << "restart deep-copy with flatten" << dendl;
    // 重新进入发送入口，若仍在迁移且需要复制将强制展开。
    send();
    return;
  }

  // 本轮不再重启深拷贝，之后到达的写只进入重试队列。
  disable_append_requests();

  // 除对象缺失外的深拷贝错误不能继续更新映射。
  if (r < 0 && r != -ENOENT) {
    // 在报告失败前先解除请求锁和镜像读锁。
    m_lock.unlock();
    m_image_ctx->image_lock.unlock_shared();

    lderr(cct) << "error encountered during deep-copy: " << cpp_strerror(r)
               << dendl;
    // 深拷贝失败通过本轮写的原回调传播。
    finish(r);
    return;
  }

  // 既无后续复制又无目标映射需补写时可提前收尾。
  if (!m_copyup_required && !is_update_object_map_required(r)) {
    // 无需继续检查迁移状态，先释放两把锁。
    m_lock.unlock();
    m_image_ctx->image_lock.unlock_shared();

    // 此分支没有待写数据，缺失对象也算完成。
    if (r == -ENOENT) {
      r = 0;
    }

    ldout(cct, 20) << "skipping" << dendl;
    // 直接通知本轮请求，不再进入对象写阶段。
    finish(r);
    return;
  }

  // For deep-copy, copyup() will never affect snapshots.  However,
  // this state machine is responsible for updating object maps for
  // snapshots that have been created on destination image after
  // migration started.
  // 只有成功复制的对象才需筛查目标侧新增快照。
  if (r != -ENOENT) {
    // 跳过已更新或与父层不重叠的快照。
    compute_deep_copy_snap_ids();
  }

  // 释放当前锁组合后再按映射阶段的锁顺序进入。
  m_lock.unlock();
  m_image_ctx->image_lock.unlock_shared();

  // 统一安排尚未覆盖的版本映射更新。
  update_object_maps();
}

// 确定对象各版本的映射目标并限制并发更新数量。
template <typename I>
void CopyupRequest<I>::update_object_maps() {
  // 先稳定镜像所有权，再读锁镜像检查映射与特性。
  std::shared_lock owner_locker{m_image_ctx->owner_lock};
  std::shared_lock image_locker{m_image_ctx->image_lock};
  // 未启用对象映射时直接进入数据阶段。
  if (m_image_ctx->object_map == nullptr) {
    // 逆序解锁，避免数据阶段再次取得同一镜像锁。
    image_locker.unlock();
    owner_locker.unlock();

    // 即使跳过映射也必须检查是否需要实际写入。
    copyup();
    return;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 没有合并写时按读时复制选择当前版本状态。
  bool copy_on_read = m_pending_requests.empty();
  // 默认记录为存在且有变化。
  uint8_t head_object_map_state = OBJECT_EXISTS;
  // 读时复制已有历史快照承载变化且启用快速差异时，当前版本可标干净。
  if (copy_on_read && !m_snap_ids.empty() &&
      m_image_ctx->test_features(RBD_FEATURE_FAST_DIFF,
                                 m_image_ctx->image_lock)) {
    // HEAD is non-dirty since data is tied to first snapshot
    head_object_map_state = OBJECT_EXISTS_CLEAN;
  }

  // 写集合已冻结，取最后加入的一项决定当前版本预写状态。
  auto r_it = m_pending_requests.rbegin();
  // 存在合并写时以该写的要求覆盖默认状态。
  if (r_it != m_pending_requests.rend()) {
    // last write-op determines the final object map state
    head_object_map_state = (*r_it)->get_pre_write_object_map_state();
  }

  // 只有现有映射与目标不同才把当前版本加入任务列表。
  if ((*m_image_ctx->object_map)[m_object_no] != head_object_map_state) {
    // (maybe) need to update the HEAD object map state
    // 将当前版本哨兵放在历史快照之后。
    m_snap_ids.push_back(CEPH_NOSNAP);
  }
  // 释放镜像读锁，单项任务会重新检查映射是否仍存在。
  image_locker.unlock();

  // 所有权读锁仍在，提交更新前确认本端持有镜像独占锁。
  ceph_assert(m_image_ctx->exclusive_lock->is_lock_owner());
  // 工厂按下标为每个版本生成任务，共享已固定的状态和列表。
  typename AsyncObjectThrottle<I>::ContextFactory context_factory(
    boost::lambda::bind(boost::lambda::new_ptr<C_UpdateObjectMap<I>>(),
    boost::lambda::_1, m_image_ctx, m_object_no, head_object_map_state,
    &m_snap_ids, m_first_snap_is_clean, m_trace, boost::lambda::_2));
  // 全部任务结束后只向复制请求回报一个汇总结果。
  auto ctx = librbd::util::create_context_callback<
    CopyupRequest<I>, &CopyupRequest<I>::handle_update_object_maps>(this);
  // 用版本列表长度限定任务下标范围，允许没有待更新项。
  auto throttle = new AsyncObjectThrottle<I>(
    nullptr, *m_image_ctx, context_factory, ctx, nullptr, 0, m_snap_ids.size());
  // 使用镜像管理操作并发上限启动节流器。
  throttle->start_ops(
    m_image_ctx->config.template get_val<uint64_t>("rbd_concurrent_management_ops"));
}

// 由映射批次的汇总结果决定能否提交数据。
template <typename I>
void CopyupRequest<I>::handle_update_object_maps(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 映射更新出错时本路径不再发送复制写。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "failed to update object map: "
                            << cpp_strerror(r) << dendl;

    // 交付失败并结束，当前函数没有回滚已成功的映射更新。
    finish(r);
    return;
  }

  // 映射阶段已结束，继续判断是否仍需写对象。
  copyup();
}

// 按快照可见性把父数据复制与当前版本修改组合成一笔或两笔对象操作。
template <typename I>
void CopyupRequest<I>::copyup() {
  auto cct = m_image_ctx->cct;
  // 在同一次镜像读锁内取得快照状态和数据操作上下文。
  m_image_ctx->image_lock.lock_shared();
  auto snapc = m_image_ctx->snapc;
  auto io_context = m_image_ctx->get_data_io_context();
  // 保留取得的上下文，构造对象操作期间不再持有镜像锁。
  m_image_ctx->image_lock.unlock_shared();

  // 请求锁保护操作构造期间的待回报数和写列表访问。
  m_lock.lock();
  // 迁移可能只需补更新映射，此时不再写对象。
  if (!m_copyup_required) {
    // 先释放请求锁才能通知等待写并销毁自身。
    m_lock.unlock();

    ldout(cct, 20) << "skipping copyup" << dendl;
    // 映射阶段已完成，按成功交付。
    finish(0);
    return;
  }

  ldout(cct, 20) << dendl;

  // 仅没有待写且未走迁移深拷贝时按普通读时复制发送。
  bool copy_on_read = m_pending_requests.empty() && !m_deep_copied;
  // 有历史快照且父数据非零时要把初始内容和当前修改分开。
  bool deep_copyup = !snapc.snaps.empty() && !m_copyup_is_zero;
  // 全零内容无需携带数据或稀疏位置，复制指令仍可保留。
  if (m_copyup_is_zero) {
    m_copyup_data.clear();
    m_copyup_extent_map.clear();
  }

  // 独立复制使用空写快照上下文，另一笔使用当前版本上下文。
  neorados::WriteOp copyup_op;
  neorados::WriteOp write_op;
  neorados::WriteOp* op;
  // 读时复制或需要维护历史版本时单独构造复制操作。
  if (copy_on_read || deep_copyup) {
    // copyup-op will use its own request issued to the initial object revision
    op = &copyup_op;
    // 发出前先为独立复制预留一份回报。
    ++m_pending_copyups;
  } else {
    // copyup-op can be combined with the write-ops (if any)
    // 可合并时把复制指令放到实际写操作之前。
    op = &write_op;
  }

  // 稀疏复制直接传递有效区间与紧密排列的数据。
  if (m_image_ctx->enable_sparse_copyup) {
    // 将稀疏复制指令加入选定的操作，尚未发送。
    cls_client::sparse_copyup(op, m_copyup_extent_map, m_copyup_data);
  } else {
    // convert the sparse read back into a standard (thick) read
    Striper::StripedReadResult destriper;
    // 不支持稀疏复制时按整个对象的字节范围还原数据位置。
    destriper.add_partial_sparse_result(
      cct, std::move(m_copyup_data), m_copyup_extent_map, 0,
      {{0, m_image_ctx->layout.object_size}});

    bufferlist thick_bl;
    // 将稀疏片段组装成普通复制接口所需的连续缓冲链。
    destriper.assemble_result(cct, thick_bl, false);
    // 追加普通复制指令，位置由前面的快照判断决定。
    cls_client::copyup(op, thick_bl);
  }
  // 把对象分配提示附在承载复制指令的操作上。
  ObjectRequest<I>::add_write_hint(*m_image_ctx, op);

  // 普通读时复制没有当前版本的修改需要追加。
  if (!copy_on_read) {
    // merge all pending write ops into this single RADOS op
    // 按加入顺序逐项询问原写可合入哪些操作。
    for (auto req : m_pending_requests) {
      ldout(cct, 20) << "add_copyup_ops " << req << dendl;
      // 比较写在此不追加指令，须待复制后单独比较。
      req->add_copyup_ops(&write_op);
    }

    // 只有实际构造出操作才预留当前版本写的回报。
    if (write_op.size() > 0) {
      ++m_pending_copyups;
    }
  }
  // 两笔可能的回报都已计入，快速返回的第一笔不能提前结束整轮。
  m_lock.unlock();

  // issue librados ops at the end to simplify test cases
  // 用子镜像的数据对象名定位目标，两笔操作共用此对象。
  auto object = neorados::Object{data_object_name(m_image_ctx, m_object_no)};
  // 只有独立复制才需要另建空快照上下文。
  if (copyup_op.size() > 0) {
    // send only the copyup request with a blank snapshot context so that
    // all snapshots are detected from the parent for this object.  If
    // this is a CoW request, a second request will be created for the
    // actual modification.
    ldout(cct, 20) << "copyup with empty snapshot context" << dendl;

    // 复制上下文后再清空写快照，保留另一笔写的原视图。
    auto copyup_io_context = *io_context;
    copyup_io_context.set_write_snap_context({});

    // 先提交初始内容，回调进入共用计数路径。
    m_image_ctx->rados_api.execute(
      object, copyup_io_context, std::move(copyup_op),
      librbd::asio::util::get_callback_adapter(
        [this](int r) { handle_copyup(r); }), nullptr,
        (this->m_trace.valid() ? this->m_trace.get_info() : nullptr));
  }

  // 当前版本操作非空就继续提交，无需等独立复制回调。
  if (write_op.size() > 0) {
    // compare-and-write doesn't add any write ops (copyup+cmpext+write
    // can't be executed in the same RADOS op because, unless the object
    // was already present in the clone, cmpext wouldn't see it)
    ldout(cct, 20) << (!deep_copyup && write_op.size() > 2 ?
                        "copyup + ops" : !deep_copyup ? "copyup" : "ops")
                   << " with current snapshot context" << dendl;

    // 保留当前写快照上下文，提交合并复制或独立的后续修改。
    m_image_ctx->rados_api.execute(
      object, *io_context, std::move(write_op),
      librbd::asio::util::get_callback_adapter(
        [this](int r) { handle_copyup(r); }), nullptr,
        (this->m_trace.valid() ? this->m_trace.get_info() : nullptr));
  }
}

// 汇合对象复制和当前写的回调，按锁内首次负结果裁决。
template <typename I>
void CopyupRequest<I>::handle_copyup(int r) {
  auto cct = m_image_ctx->cct;
  unsigned pending_copyups;
  // 没有已登记错误时暂用本次返回值。
  int copyup_ret_val = r;
  {
    // 在同一把锁下减少待回报数并选择错误，防止两个回调分别收尾。
    std::lock_guard locker{m_lock};
    // 每次回调都须对应构造阶段预留的一笔操作。
    ceph_assert(m_pending_copyups > 0);
    // 保存本次递减后的局部值，只有得到零的一方可交付。
    pending_copyups = --m_pending_copyups;
    // 已有负值时沿用它，即使当前回报为另一种错误。
    if (m_copyup_ret_val < 0) {
      copyup_ret_val = m_copyup_ret_val;
    // 首次负结果留给尚未到达的回调读取。
    } else if (r < 0) {
      m_copyup_ret_val = r;
    }
  }

  ldout(cct, 20) << "r=" << r << ", "
                 << "pending=" << pending_copyups << dendl;

  // 必须收齐所有已提交操作，单笔失败也不能提前释放请求。
  if (pending_copyups == 0) {
    // 首个负值为对象缺失时按成功收尾，其他错误需先传播。
    if (copyup_ret_val < 0 && copyup_ret_val != -ENOENT) {
      lderr(cct) << "failed to copyup object: " << cpp_strerror(copyup_ret_val)
                 << dendl;
      // 禁止覆盖迟到写的结果，使两组写都收到本次对象错误。
      complete_requests(false, copyup_ret_val);
    }

    // 若错误路径已清空两组请求，此处只完成剩余清理。
    finish(0);
  }
}

// 完成尚未通知的写后自毁并解除异步登记。
template <typename I>
void CopyupRequest<I>::finish(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 正常收尾给合并写原结果，迟到写统一重新执行。
  complete_requests(true, r);
  // 销毁后不能再访问成员，析构会摘除在途节点。
  delete this;
}

// 先从共享索引摘除，再按两组请求各自的结果规则回调。
template <typename I>
void CopyupRequest<I>::complete_requests(bool override_restart_retval, int r) {
  auto cct = m_image_ctx->cct;
  // 与按对象查找和追加的路径同步，后来的写不再进入本请求。
  remove_from_list();

  // 按原加入顺序逐个归还已参与本轮的写。
  while (!m_pending_requests.empty()) {
    auto it = m_pending_requests.begin();
    auto req = *it;
    ldout(cct, 20) << "completing request " << req << dendl;
    // 原写自行决定继续更新映射、补发比较写还是报告失败。
    req->handle_copyup(r);
    // 回调可能已销毁原写，之后只移除保存指针的槽位。
    m_pending_requests.erase(it);
  }

  // 只有调用者要求重试时才替换第二组的返回值。
  if (override_restart_retval) {
    // 让未合并的写重新进入对象写路径，不能当作已完成。
    r = -ERESTART;
  }

  // 逐项通知合并截止后挂入的等待者。
  while (!m_restart_requests.empty()) {
    auto it = m_restart_requests.begin();
    auto req = *it;
    ldout(cct, 20) << "restarting request " << req << dendl;
    // 依据传入值重新发写或直接结束失败。
    req->handle_copyup(r);
    // 当前项交付完毕，下一轮从新的队首继续。
    m_restart_requests.erase(it);
  }
}

// 关闭本轮的写合并入口，后续追加只进重试队列。
template <typename I>
void CopyupRequest<I>::disable_append_requests() {
  // 调用方必须与追加路径共用请求锁。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  m_append_request_permitted = false;
}

// 按对象号从镜像共享的复制请求表中撤下登记。
template <typename I>
void CopyupRequest<I>::remove_from_list() {
  // 与对象读写创建或复用复制请求时使用同一把表锁。
  std::lock_guard copyup_list_locker{m_image_ctx->copyup_list_lock};

  // 查询键是子对象编号，查找与删除受同一临界区保护。
  auto it = m_image_ctx->copyup_list.find(m_object_no);
  // 对象错误路径可能两次进入这里，删除条件只检查对象号是否存在。
  if (it != m_image_ctx->copyup_list.end()) {
    m_image_ctx->copyup_list.erase(it);
  }
}

// 在稳定的待写集合上判断能否跳过实际复制。
template <typename I>
bool CopyupRequest<I>::is_copyup_required() {
  // 判断期间不得有并发追加改变空写结论。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 没有等待写表示按读时复制需求判断。
  bool copy_on_read = m_pending_requests.empty();
  // 即使父数据全零，读时复制也强制继续。
  if (copy_on_read) {
    // always force a copyup if CoR enabled
    return true;
  }

  // 非零父数据本身就要求保留未覆盖内容。
  if (!m_copyup_is_zero) {
    return true;
  }

  // 全零时逐项检查待合并的写是否仍有实际动作。
  for (auto req : m_pending_requests) {
    // 发现任一非空写即可确定不能跳过。
    if (!req->is_empty_write_op()) {
      return true;
    }
  }
  // 只有存在待写、全部为空且父数据为零时才省略复制。
  return false;
}

// 依据当前迁移信息判断是否需要按版本深拷贝。
template <typename I>
bool CopyupRequest<I>::is_deep_copy() const {
  // 读取迁移状态须与镜像元数据更新互斥。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->image_lock));
  // 有迁移信息才使用深拷贝，普通克隆走父读。
  return !m_image_ctx->migration_info.empty();
}

// 在无需额外复制时判断迁移结果是否还要补更新对象映射。
template <typename I>
bool CopyupRequest<I>::is_update_object_map_required(int r) {
  // 检查期间保持迁移映射和对象映射指针稳定。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->image_lock));

  // 深拷贝未成功时不因其结果单独启动映射更新。
  if (r < 0) {
    return false;
  }

  // 没有对象映射就没有补写目标。
  if (m_image_ctx->object_map == nullptr) {
    return false;
  }

  // 迁移信息可能已在异步等待期间清除，保守进入更新流程。
  if (m_image_ctx->migration_info.empty()) {
    // migration might have completed while IO was in-flight,
    // assume worst-case and perform an object map update
    return true;
  }

  // 查找源当前版本对应的目标版本序列。
  auto it = m_image_ctx->migration_info.snap_map.find(CEPH_NOSNAP);
  // 迁移仍有效时该映射必须存在。
  ceph_assert(it != m_image_ctx->migration_info.snap_map.end());
  // 首个目标为历史快照时需要额外检查目标侧版本状态。
  return it->second[0] != CEPH_NOSNAP;
}

// 从目标快照中筛出深拷贝未处理且仍与父对象重叠的版本。
template <typename I>
void CopyupRequest<I>::compute_deep_copy_snap_ids() {
  // 持镜像锁遍历迁移映射、快照列表并读取父层重叠范围。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->image_lock));

  // don't copy ids for the snaps updated by object deep copy or
  // that don't overlap
  std::set<uint64_t> deep_copied;
  // 逐项检查源版本与目标版本的对应关系。
  for (auto &it : m_image_ctx->migration_info.snap_map) {
    // 源当前版本另行判断，不归入已处理的历史版本。
    if (it.first != CEPH_NOSNAP) {
      // 每个源快照取其映射序列的首个目标编号去重。
      deep_copied.insert(it.second.front());
    }
  }
  ldout(m_image_ctx->cct, 15) << "deep_copied=" << deep_copied << dendl;

  // 从较早的目标快照起筛选，按遍历顺序追加待更新项。
  std::copy_if(m_image_ctx->snaps.rbegin(), m_image_ctx->snaps.rend(),
               std::back_inserter(m_snap_ids),
               [this, cct=m_image_ctx->cct, &deep_copied](uint64_t snap_id) {
      // 已由深拷贝处理的快照不重复提交映射更新。
      if (deep_copied.count(snap_id)) {
        // 记录已有继承依据，供快速差异路径判断首个待更新版本。
        m_first_snap_is_clean = true;
        return false;
      }

      // 默认按无重叠处理，查询失败时也保持零。
      uint64_t raw_overlap = 0;
      uint64_t object_overlap = 0;
      // 取该快照仍可从父层继承的原始字节上界。
      int r = m_image_ctx->get_parent_overlap(snap_id, &raw_overlap);
      // 查询失败只记录错误，本项不会进入待更新集合。
      if (r < 0) {
        ldout(cct, 5) << "failed getting parent overlap for snap_id: "
                      << snap_id << ": " << cpp_strerror(r) << dendl;
      // 只有镜像仍有重叠才继续计算本对象所占部分。
      } else if (raw_overlap > 0) {
        // 用完整对象长度反查镜像区域及其条带区间。
        auto [parent_extents, area] = util::object_to_area_extents(
            m_image_ctx, m_object_no, {{0, m_image_ctx->layout.object_size}});
        // 将区间裁到该版本的父层边界并取得剩余字节数。
        object_overlap = m_image_ctx->prune_parent_extents(parent_extents, area,
                                                           raw_overlap, false);
      }
      // 对象实际有重叠才把快照编号加入更新列表。
      return object_overlap > 0;
    });
}

// 将稀疏父读返回的区域偏移重新映射为子对象内偏移。
template <typename I>
void CopyupRequest<I>::convert_copyup_extent_map() {
  auto cct = m_image_ctx->cct;

  Extents image_extent_map;
  // 移出原区间表，避免遍历输入时把新生成的项也读进去。
  image_extent_map.swap(m_copyup_extent_map);
  // 先按输入段数预留空间，条带映射仍可能拆出更多段。
  m_copyup_extent_map.reserve(image_extent_map.size());

  // convert the image-extent extent map to object-extents
  // 保持父读有效数据的排列顺序，逐段转换坐标。
  for (auto [image_offset, image_length] : image_extent_map) {
    striper::LightweightObjectExtents object_extents;
    // 按原区域和子镜像布局计算对象内字节位置。
    util::area_to_object_extents(m_image_ctx, image_offset, image_length,
                                 m_image_area, 0, &object_extents);
    // 每个映射结果都要与紧密缓冲区中对应的字节保持一致。
    for (auto& object_extent : object_extents) {
      // 只保存对象偏移和长度，数据链本身不在这里改动。
      m_copyup_extent_map.emplace_back(
        object_extent.offset, object_extent.length);
    }
  }

  ldout(cct, 20) << "image_extents=" << image_extent_map << ", "
                 << "object_extents=" << m_copyup_extent_map << dendl;
}

// 构造对象层可加工的稀疏数据，再重建复制操作的输入。
template <typename I>
int CopyupRequest<I>::prepare_copyup_data() {
  // 镜像锁保护快照判断，调用者还已冻结本轮写集合。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->image_lock));
  auto cct = m_image_ctx->cct;

  SnapshotSparseBufferlist snapshot_sparse_bufferlist;
  // 普通父读的稀疏数据统一放入键为零的条目。
  auto& sparse_bufferlist = snapshot_sparse_bufferlist[0];

  // 无待写时不存在可以扣除的覆盖范围。
  bool copy_on_read = m_pending_requests.empty();
  // 只要有快照就先保留可能需要写入历史版本的父数据。
  bool maybe_deep_copyup = !m_image_ctx->snapc.snaps.empty();
  // 后台读复制或可能需要独立复制时保留所有有效父区间。
  if (copy_on_read || maybe_deep_copyup) {
    // stand-alone copyup that will not be overwritten until HEAD revision
    ldout(cct, 20) << "processing full copy-up" << dendl;

    // 缓冲区游标只累计有效字节，不计算对象空洞。
    uint64_t buffer_offset = 0;
    // 按对象区间顺序取出紧密缓冲区中的对应数据。
    for (auto [object_offset, object_length] : m_copyup_extent_map) {
      bufferlist sub_bl;
      // 从当前缓冲区游标截取整段，不能直接用对象偏移索引。
      sub_bl.substr_of(m_copyup_data, buffer_offset, object_length);
      // 下一段紧接当前有效数据，空洞不推动游标。
      buffer_offset += object_length;

      // 以对象内偏移为键插入带实际内容的稀疏区间。
      sparse_bufferlist.insert(
        object_offset, object_length,
        {SPARSE_EXTENT_STATE_DATA, object_length, std::move(sub_bl)});
    }
  } else {
    // copyup that will concurrently written to the HEAD revision with the
    // associated write-ops so only process partial extents
    // 无历史版本且能合并写时只需保留未覆盖的父字节。
    uint64_t buffer_offset = 0;
    // 每轮独立计算一个父数据段扣除写覆盖后的剩余部分。
    for (auto [object_offset, object_length] : m_copyup_extent_map) {
      interval_set<uint64_t> copyup_object_extents;
      // 先把整个父段作为复制候选。
      copyup_object_extents.insert(object_offset, object_length);

      interval_set<uint64_t> intersection;
      // 先求交集，避免扣除落在本段之外的写范围。
      intersection.intersection_of(copyup_object_extents,
                                   m_write_object_extents);

      // extract only portions of the parent copyup data that have not
      // been overwritten by write-ops
      // 移除确定会被合并写替换的部分，整段覆盖时结果为空。
      copyup_object_extents.subtract(intersection);
      // 一段可能被中间的写切成多段，逐段保留剩余字节。
      for (auto [copyup_offset, copyup_length] : copyup_object_extents) {
        bufferlist sub_bl;
        // 用父段缓冲起点加段内偏移，定位剩余部分的实际数据。
        sub_bl.substr_of(
          m_copyup_data, buffer_offset + (copyup_offset - object_offset),
          copyup_length);
        // 截取长度必须与保留的对象范围一致。
        ceph_assert(sub_bl.length() == copyup_length);

        // 把未覆盖部分按原对象位置交给后续调度层。
        sparse_bufferlist.insert(
          copyup_offset, copyup_length,
          {SPARSE_EXTENT_STATE_DATA, copyup_length, std::move(sub_bl)});
      }
      // 即使整段被覆盖也要跨过原始全长，才能对齐下一父段。
      buffer_offset += object_length;
    }

    ldout(cct, 20) << "processing partial copy-up: " << sparse_bufferlist
                   << dendl;
  }

  // Let dispatch layers have a chance to process the data
  // 由对象调度器逐层加工稀疏数据，允许改变内容和有效区间。
  auto r = m_image_ctx->io_object_dispatcher->prepare_copyup(
    m_object_no, &snapshot_sparse_bufferlist);
  // 任一层失败即停止，不能继续用部分处理的结果发写。
  if (r < 0) {
    return r;
  }

  // Convert sparse extents back to extent map
  // 清空旧读结果，以处理后的稀疏表重新生成位置和数据。
  m_copyup_data.clear();
  m_copyup_extent_map.clear();
  // 按处理后的区间数预留输出位置。
  m_copyup_extent_map.reserve(sparse_bufferlist.ext_count());
  // 按稀疏表次序遍历，确保区间和缓冲链同步生成。
  for (auto& extent : sparse_bufferlist) {
    auto& sbe = extent.get_val();
    // 只输出携带实际数据的区间，其他状态不占数据链空间。
    if (sbe.state == SPARSE_EXTENT_STATE_DATA) {
      // 先记录对象内偏移及字节数，再顺序拼接相应内容。
      m_copyup_extent_map.emplace_back(extent.get_off(), extent.get_len());
      m_copyup_data.append(sbe.bl);
    }
  }

  // 数据和范围已重新配对，调用方可据此判零。
  return 0;
}

} // namespace io
} // namespace librbd

template class librbd::io::CopyupRequest<librbd::ImageCtx>;
