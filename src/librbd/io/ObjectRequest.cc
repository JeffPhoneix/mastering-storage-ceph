// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/ObjectRequest.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/ceph_mutex.h"
#include "include/Context.h"
#include "include/err.h"
#include "include/neorados/RADOS.hpp"
#include "osd/osd_types.h"
#include "librados/snap_set_diff.h"
#include "librbd/AsioEngine.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/asio/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/CopyupRequest.h"
#include "librbd/io/ImageRequest.h"
#include "librbd/io/Utils.h"

#include <boost/optional.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::ObjectRequest: " << this           \
                           << " " << __func__ << ": "                         \
                           << data_object_name(this->m_ictx,                  \
                                               this->m_object_no) << " "

namespace librbd {
namespace io {

using librbd::util::data_object_name;
using librbd::util::create_context_callback;
using librbd::util::create_trace;

namespace {

// 判断父读成功后是否允许把父数据复制到子镜像。
template <typename I>
inline bool is_copy_on_read(I *ictx, const IOContext& io_context) {
  // 共享锁保护镜像配置和独占锁指针，稍后真正发起复制前还要复查所有权。
  std::shared_lock image_locker{ictx->image_lock};
  // 只有启用读时复制、镜像可写且读的是当前版本才允许修改子对象。
  return (ictx->clone_copy_on_read && !ictx->read_only &&
          io_context->get_read_snap() == CEPH_NOSNAP &&
          // 镜像有独占锁机制时还必须由本客户端持锁。
          (ictx->exclusive_lock == nullptr ||
           ictx->exclusive_lock->is_lock_owner()));
}

// 将新接口返回的快照集转为差异计算函数所需的旧结构。
template <typename S, typename D>
void convert_snap_set(const S& src_snap_set,
                      D* dst_snap_set) {
  // 先保留对象快照序号，后续按原顺序追加克隆。
  dst_snap_set->seq = src_snap_set.seq;
  // 调用处传入空目标，预留全部克隆的空间。
  dst_snap_set->clones.reserve(src_snap_set.clones.size());
  // 每个源克隆对应一条目标记录，保持版本顺序。
  for (auto& src_clone : src_snap_set.clones) {
    // 先追加再取末项引用，供本轮填写。
    dst_snap_set->clones.emplace_back();
    auto& dst_clone = dst_snap_set->clones.back();
    // 克隆编号及所属快照决定哪些版本共用对象内容。
    dst_clone.cloneid = src_clone.cloneid;
    dst_clone.snaps = src_clone.snaps;
    // 保留共享区间和对象字节大小，供后续识别改写及截断。
    dst_clone.overlap = src_clone.overlap;
    dst_clone.size = src_clone.size;
  }
}

} // anonymous namespace

// 构造一个尚未提交的普通对象写请求。
template <typename I>
ObjectRequest<I>*
ObjectRequest<I>::create_write(
    I *ictx, uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
    IOContext io_context, int op_flags, int write_flags,
    std::optional<uint64_t> assert_version,
    const ZTracer::Trace &parent_trace, Context *completion) {
  // 移交写数据，同时保留独占创建和版本约束供提交时选择。
  return new ObjectWriteRequest<I>(ictx, object_no, object_off,
                                   std::move(data), io_context, op_flags,
                                   write_flags, assert_version,
                                   parent_trace, completion);
}

// 创建对象范围内的丢弃请求。
template <typename I>
ObjectRequest<I>*
ObjectRequest<I>::create_discard(
    I *ictx, uint64_t object_no, uint64_t object_off, uint64_t object_len,
    IOContext io_context, int discard_flags,
    const ZTracer::Trace &parent_trace, Context *completion) {
  // 转交对象内起点、字节数和丢弃策略，由具体类型选择动作。
  return new ObjectDiscardRequest<I>(ictx, object_no, object_off,
                                     object_len, io_context, discard_flags,
                                     parent_trace, completion);
}

// 为可直接重复的模式创建对象写请求。
template <typename I>
ObjectRequest<I>*
ObjectRequest<I>::create_write_same(
    I *ictx, uint64_t object_no, uint64_t object_off, uint64_t object_len,
    ceph::bufferlist&& data, IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, Context *completion) {
  // 将模式缓冲链和总覆盖长度分开传递。
  return new ObjectWriteSameRequest<I>(ictx, object_no, object_off,
                                       object_len, std::move(data), io_context,
                                       op_flags, parent_trace, completion);
}

// 创建比较写请求并保留可选的失配位置输出。
template <typename I>
ObjectRequest<I>*
ObjectRequest<I>::create_compare_and_write(
    I *ictx, uint64_t object_no, uint64_t object_off,
    ceph::bufferlist&& cmp_data, ceph::bufferlist&& write_data,
    IOContext io_context, uint64_t *mismatch_offset, int op_flags,
    const ZTracer::Trace &parent_trace, Context *completion) {
  // 同时移交旧内容和新内容，实际比较延后到提交时。
  return new ObjectCompareAndWriteRequest<I>(ictx, object_no, object_off,
                                             std::move(cmp_data),
                                             std::move(write_data), io_context,
                                             mismatch_offset, op_flags,
                                             parent_trace, completion);
}

// 为一次对象操作绑定镜像、快照视图和完成链。
template <typename I>
ObjectRequest<I>::ObjectRequest(
    I *ictx, uint64_t objectno, IOContext io_context,
    const char *trace_name, const ZTracer::Trace &trace, Context *completion)
  : m_ictx(ictx), m_object_no(objectno), m_io_context(io_context),
    m_completion(completion),
    m_trace(create_trace(*ictx, "", trace)) {
  // 对象操作依赖已初始化的数据池上下文。
  ceph_assert(m_ictx->data_ctx.is_valid());
  if (m_trace.valid()) {
    m_trace.copy_name(trace_name + std::string(" ") +
                      data_object_name(ictx, objectno));
    m_trace.event("start");
  }
}

// 依据镜像配置向对象操作追加空间分配提示。
template <typename I>
void ObjectRequest<I>::add_write_hint(I& image_ctx, neorados::WriteOp* wr) {
  // 将镜像配置的策略位转成底层接口使用的枚举。
  auto alloc_hint_flags = static_cast<neorados::alloc_hint::alloc_hint_t>(
    image_ctx.alloc_hint_flags);
  // 开启大小提示时，预期对象大小和写入大小都以完整对象字节数给出。
  if (image_ctx.enable_alloc_hint) {
    wr->set_alloc_hint(image_ctx.get_object_size(),
                       image_ctx.get_object_size(),
                       alloc_hint_flags);
  // 未开启大小提示仍可单独传递策略位，两个大小参数均置零。
  } else if (image_ctx.alloc_hint_flags != 0U) {
    wr->set_alloc_hint(0, 0, alloc_hint_flags);
  }
}

// 计算整个子对象可从父镜像继承的范围，供复制流程使用。
template <typename I>
bool ObjectRequest<I>::compute_parent_extents(Extents *parent_extents,
                                              ImageArea *area,
                                              bool read_request) {
  // 调用方需锁住镜像元数据，保证父关系与裁剪依据一致。
  ceph_assert(ceph_mutex_is_locked(m_ictx->image_lock));

  // 先清除旧结果，防止迁移结束后重算仍沿用先前的重叠。
  m_has_parent = false;
  parent_extents->clear();
  // 区域默认为数据区，映射成功后按实际位置修正。
  *area = ImageArea::DATA;

  uint64_t raw_overlap;
  // 按本次读快照取得镜像级父重叠字节数。
  int r = m_ictx->get_parent_overlap(
      m_io_context->get_read_snap(), &raw_overlap);
  // 快照可能已被删除，查询失败时本次不报告可复制的父范围。
  if (r < 0) {
    // NOTE: it's possible for a snapshot to be deleted while we are
    // still reading from it
    lderr(m_ictx->cct) << "failed to retrieve parent overlap: "
                       << cpp_strerror(r) << dendl;
    return false;
  }
  // 仅迁移中的写使用迁移记录的重叠量。
  bool migration_write = !read_request && !m_ictx->migration_info.empty();
  if (migration_write) {
    // 用迁移源覆盖范围替代普通克隆的重叠边界。
    raw_overlap = m_ictx->migration_info.overlap;
  }
  // 镜像没有父重叠时可跳过对象反向映射。
  if (raw_overlap == 0) {
    return false;
  }

  // 从对象零偏移映射完整对象，保留本次局部写以外可能需要继承的数据。
  std::tie(*parent_extents, *area) = io::util::object_to_area_extents(
      m_ictx, m_object_no, {{0, m_ictx->layout.object_size}});
  // 按区域和重叠边界裁剪，返回当前对象实际覆盖的字节数。
  uint64_t object_overlap = m_ictx->prune_parent_extents(
      *parent_extents, *area, raw_overlap, migration_write);
  // 镜像有父关系也可能不覆盖这个对象，只有交集非空才置位。
  if (object_overlap > 0) {
    m_has_parent = true;
    return true;
  }
  return false;
}

// 把快速结束路径移到执行器上，避免在提交栈中直接回调。
template <typename I>
void ObjectRequest<I>::async_finish(int r) {
  ldout(m_ictx->cct, 20) << "r=" << r << dendl;
  // 保留请求和结果，直到投递的任务调用统一收尾函数。
  m_ictx->asio_engine->post([this, r]() { finish(r); });
}

// 通知对象分派层并结束本请求的生命周期。
template <typename I>
void ObjectRequest<I>::finish(int r) {
  ldout(m_ictx->cct, 20) << "r=" << r << dendl;
  // 先交还最终状态，回调可能立即消费请求输出。
  m_completion->complete(r);
  // 请求自行销毁，此后不能再访问其成员。
  delete this;
}

/** read **/

// 读请求借用上层提供的区间表和可选版本输出。
template <typename I>
ObjectReadRequest<I>::ObjectReadRequest(
    I *ictx, uint64_t objectno, ReadExtents* extents,
    IOContext io_context, int op_flags, int read_flags,
    const ZTracer::Trace &parent_trace, uint64_t* version,
    Context *completion)
  : ObjectRequest<I>(ictx, objectno, io_context, "read", parent_trace,
                     completion),
    m_extents(extents), m_op_flags(op_flags),m_read_flags(read_flags),
    m_version(version) {
}

// 先尝试读取子镜像对应的对象。
template <typename I>
void ObjectReadRequest<I>::send() {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << dendl;

  // 是否需要回退父镜像由子对象存在性决定。
  read_object();
}

// 用对象映射排除确定缺失的对象，否则向数据池发起读。
template <typename I>
void ObjectReadRequest<I>::read_object() {
  I *image_ctx = this->m_ictx;

  // 共享锁使当前快照编号与对应对象映射在检查期间保持一致。
  std::shared_lock image_locker{image_ctx->image_lock};
  // 请求携带的读快照可能不同于镜像当前选中的快照。
  auto read_snap_id = this->m_io_context->get_read_snap();
  // 只信任匹配当前快照且能明确排除对象存在的映射。
  if (read_snap_id == image_ctx->snap_id &&
      image_ctx->object_map != nullptr &&
      !image_ctx->object_map->object_may_exist(this->m_object_no)) {
    // 跳过子对象读，投递父读以避开当前持锁调用栈。
    image_ctx->asio_engine->post([this]() { read_parent(); });
    return;
  }
  // 释放元数据锁后再组装和提交底层操作。
  image_locker.unlock();

  ldout(image_ctx->cct, 20) << "snap_id=" << read_snap_id << dendl;

  neorados::ReadOp read_op;
  // 将同一对象的各段读放入一个操作，输出分别落回原区间。
  for (auto& extent: *this->m_extents) {
    // 按单段字节长度与阈值比较，等于阈值也采用稀疏读。
    if (extent.length >= image_ctx->sparse_read_threshold_bytes) {
      // 稀疏读同时返回紧密数据和对象内的有效范围。
      read_op.sparse_read(extent.offset, extent.length, &extent.bl,
                          &extent.extent_map);
    } else {
      // 小段直接读入数据链，省去显式稀疏映射。
      read_op.read(extent.offset, extent.length, &extent.bl);
    }
  }
  // 合并调用者提示和对应读快照的镜像策略。
  util::apply_op_flags(
    m_op_flags, image_ctx->get_read_flags(read_snap_id), &read_op);

  // 将组合读移交给数据池，区间表和版本指针需保持到回调。
  image_ctx->rados_api.execute(
    {data_object_name(this->m_ictx, this->m_object_no)},
    *this->m_io_context, std::move(read_op), nullptr,
    // 适配异步结果后再决定是否回退到父镜像。
    librbd::asio::util::get_callback_adapter(
      [this](int r) { handle_read_object(r); }), m_version,
      (this->m_trace.valid() ? this->m_trace.get_info() : nullptr));
}

// 根据子对象读状态选择父读、失败或成功收尾。
template <typename I>
void ObjectReadRequest<I>::handle_read_object(int r) {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << "r=" << r << dendl;
  if (m_version != nullptr) {
    ldout(image_ctx->cct, 20) << "version=" << *m_version << dendl;
  }

  // 只有对象缺失可能由克隆继承解释。
  if (r == -ENOENT) {
    // 父读可能直接完成并销毁请求，调用后立即返回。
    read_parent();
    return;
  // 其他错误不可用父数据掩盖。
  } else if (r < 0) {
    lderr(image_ctx->cct) << "failed to read from object: "
                          << cpp_strerror(r) << dendl;
    // 把底层失败原样交还对象调度链。
    this->finish(r);
    return;
  }

  // 各段已原地填好，逻辑字节数由上层读回调计算。
  this->finish(0);
}

// 子对象缺失后依照内部读策略查询父镜像。
template <typename I>
void ObjectReadRequest<I>::read_parent() {
  // 显式禁止父读时保留缺失状态交给调用者解释。
  if ((m_read_flags & READ_FLAG_DISABLE_READ_FROM_PARENT) != 0) {
    this->finish(-ENOENT);
    return;
  }

  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << dendl;

  // 将父读的完成状态接回当前对象请求。
  auto ctx = create_context_callback<
    ObjectReadRequest<I>, &ObjectReadRequest<I>::handle_read_parent>(this);

  // 辅助函数按读快照裁剪所请求的区间，无重叠时可同步返回缺失。
  io::util::read_parent<I>(
    image_ctx, this->m_object_no, this->m_extents,
    this->m_io_context->get_read_snap(), this->m_trace,
    ctx);
}

// 父数据已回填或父读失败后决定是否启动后台复制。
template <typename I>
void ObjectReadRequest<I>::handle_read_parent(int r) {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << "r=" << r << dendl;

  // 父范围也缺失时原样上报，由镜像对象读回调解释为空洞。
  if (r == -ENOENT) {
    this->finish(r);
    return;
  // 父读发生其他错误时不再尝试复制。
  } else if (r < 0) {
    lderr(image_ctx->cct) << "failed to read parent extents: "
                          << cpp_strerror(r) << dendl;
    this->finish(r);
    return;
  }

  // 成功取得父数据后才检查读时复制资格。
  copyup();
}

// 为将来的读取按需启动整对象复制，不阻塞本次读完成。
template <typename I>
void ObjectReadRequest<I>::copyup() {
  I *image_ctx = this->m_ictx;
  // 不满足复制条件时已取得的父数据仍可直接返回。
  if (!is_copy_on_read(image_ctx, this->m_io_context)) {
    this->finish(0);
    return;
  }

  // 先共享持有所有权锁，防止启动复制期间独占锁交接。
  image_ctx->owner_lock.lock_shared();
  // 再锁住镜像元数据，重新确定整对象父范围和锁归属。
  image_ctx->image_lock.lock_shared();
  Extents parent_extents;
  ImageArea area;
  // 父范围可能已消失，也可能在初次判断后失去独占锁。
  if (!this->compute_parent_extents(&parent_extents, &area, true) ||
      (image_ctx->exclusive_lock != nullptr &&
       !image_ctx->exclusive_lock->is_lock_owner())) {
    // 放弃复制时按相反顺序解锁，再成功完成原读。
    image_ctx->image_lock.unlock_shared();
    image_ctx->owner_lock.unlock_shared();
    this->finish(0);
    return;
  }

  ldout(image_ctx->cct, 20) << dendl;

  // 在同一临界区查找和登记，避免并发读写为同一对象重复启动复制。
  image_ctx->copyup_list_lock.lock();
  // 以对象编号查找同一镜像内正在进行的复制。
  auto it = image_ctx->copyup_list.find(this->m_object_no);
  // 仅第一个请求需要创建后台任务。
  if (it == image_ctx->copyup_list.end()) {
    // create and kick off a CopyupRequest
    // 将整对象的父范围移交给独立请求，不借用本次读的输出。
    auto new_req = CopyupRequest<I>::create(
        image_ctx, this->m_object_no, std::move(parent_extents), area,
        this->m_trace);

    // 先公布任务，使随后到达的写可找到它。
    image_ctx->copyup_list[this->m_object_no] = new_req;
    // 释放列表锁和镜像锁后再启动，避免下层重入这些锁。
    image_ctx->copyup_list_lock.unlock();
    image_ctx->image_lock.unlock_shared();
    // 仍持有所有权锁，后台任务从读取父数据开始。
    new_req->send();
  } else {
    // 已有复制任务时只释放锁，当前读无需加入写等待队列。
    image_ctx->copyup_list_lock.unlock();
    image_ctx->image_lock.unlock_shared();
  }

  // 结束所有权保护后才调用上层完成链。
  image_ctx->owner_lock.unlock_shared();
  // 父读已成功，后台复制的最终结果不会改变本次返回值。
  this->finish(0);
}

/** write **/

// 在写请求构造阶段记录覆盖范围并判断是否需要保护父数据。
template <typename I>
AbstractObjectWriteRequest<I>::AbstractObjectWriteRequest(
    I *ictx, uint64_t object_no, uint64_t object_off, uint64_t len,
    IOContext io_context, const char *trace_name,
    const ZTracer::Trace &parent_trace, Context *completion)
  : ObjectRequest<I>(ictx, object_no, io_context, trace_name, parent_trace,
                     completion),
    m_object_off(object_off), m_object_len(len)
{
  // 只有从首字节写满整个对象才可选择完整替换。
  if (this->m_object_off == 0 &&
      this->m_object_len == ictx->get_object_size()) {
    m_full_object = true;
  }

  // 依据整对象覆盖情况与写快照上下文判断复制需求。
  compute_parent_info();

  // 共享读取迁移信息，避免与镜像元数据更新交错访问。
  ictx->image_lock.lock_shared();
  // 当时有迁移记录就记下后续需要检查的序号条件。
  if (!ictx->migration_info.empty()) {
    m_guarding_migration_write = true;
  }
  // 只保留判断结果，提交时不长期占用镜像锁。
  ictx->image_lock.unlock_shared();
}

// 初次构造或迁移源消失时重新确定父范围。
template <typename I>
void AbstractObjectWriteRequest<I>::compute_parent_info() {
  I *image_ctx = this->m_ictx;
  // 锁内同时读取父关系、迁移重叠量和对象布局。
  std::shared_lock image_locker{image_ctx->image_lock};

  // 传入写方向，使迁移期间按迁移源重叠边界裁剪。
  this->compute_parent_extents(&m_parent_extents, &m_image_area, false);

  // 这里也会从基类构造函数进入，此时复制后是否另写按基类实现判断。
  // 无父范围时无需复制，整对象覆盖还要检查快照及复制后写入要求。
  if (!this->has_parent() ||
      (m_full_object &&
       !this->m_io_context->get_write_snap_context() &&
       !is_post_copyup_write_required())) {
    // 这里只会关闭复制，后续重算不会主动重新开启。
    m_copyup_enabled = false;
  }
}

// 选择需要向底层提供空间分配信息的写。
template <typename I>
void AbstractObjectWriteRequest<I>::add_write_hint(
    neorados::WriteOp *wr) {
  I *image_ctx = this->m_ictx;
  // 在共享锁下查看对象映射是否可用。
  std::shared_lock image_locker{image_ctx->image_lock};
  // 无映射、已知对象缺失或有显式策略位时尝试附加提示。
  if (image_ctx->object_map == nullptr || !this->m_object_may_exist ||
      image_ctx->alloc_hint_flags != 0U) {
    // 基类再按配置决定提供对象大小还是只提供策略位。
    ObjectRequest<I>::add_write_hint(*image_ctx, wr);
  }
}

// 查询对象可能存在的状态，先排除不会改变数据的操作。
template <typename I>
void AbstractObjectWriteRequest<I>::send() {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << this->get_op_type() << " "
                            << this->m_object_off << "~" << this->m_object_len
                            << dendl;
  {
    // 共享锁覆盖映射指针和状态查询，离开作用域后再推进写流程。
    std::shared_lock image_lock{image_ctx->image_lock};
    // 缺少对象映射时不能据此省略写入。
    if (image_ctx->object_map == nullptr) {
      m_object_may_exist = true;
    } else {
      // should have been flushed prior to releasing lock
      // 使用对象映射的写应在独占锁交接前完成。
      ceph_assert(image_ctx->exclusive_lock->is_lock_owner());
      // 映射无效时也会保守返回可能存在，仍需接受底层缺失结果。
      m_object_may_exist = image_ctx->object_map->object_may_exist(
        this->m_object_no);
    }
  }

  // 仅明确缺失且具体操作允许跳过时才能直接成功。
  if (!m_object_may_exist && is_no_op_for_nonexistent_object()) {
    ldout(image_ctx->cct, 20) << "skipping no-op on nonexistent object"
                              << dendl;
    // 通过执行器通知完成，不再提交映射更新或对象操作。
    this->async_finish(0);
    return;
  }

  // 其余写先判断是否需要预更新当前版本的对象映射。
  pre_write_object_map_update();
}

// 决定先更新映射、直接写入还是直接复制父数据。
template <typename I>
void AbstractObjectWriteRequest<I>::pre_write_object_map_update() {
  I *image_ctx = this->m_ictx;

  // 固定对象映射指针直到判断结束或异步更新已登记。
  image_ctx->image_lock.lock_shared();
  // 没有映射或操作显式禁止更新时跳过本阶段。
  if (image_ctx->object_map == nullptr || !is_object_map_update_enabled()) {
    // 释放镜像锁，后续构造写提示时可能再次取锁。
    image_ctx->image_lock.unlock_shared();
    // 直接提交仍可通过写前条件检测对象缺失。
    write_object();
    return;
  }

  // 已知对象缺失且需要父数据时可省去一次必然失败的存在性检查。
  if (!m_object_may_exist && m_copyup_enabled) {
    // optimization: copyup required
    // 查找共享复制任务前先退出镜像锁保护区。
    image_ctx->image_lock.unlock_shared();
    // 由复制流程协调父数据和待写操作。
    copyup();
    return;
  }

  // 删除先申请待定状态，其他修改通常申请存在状态。
  uint8_t new_state = this->get_pre_write_object_map_state();
  ldout(image_ctx->cct, 20) << this->m_object_off << "~" << this->m_object_len
                            << dendl;

  // 针对当前版本提交单对象更新，返回真才有后续回调。
  if (image_ctx->object_map->template aio_update<
        AbstractObjectWriteRequest<I>,
        &AbstractObjectWriteRequest<I>::handle_pre_write_object_map_update>(
          CEPH_NOSNAP, this->m_object_no, new_state, {}, this->m_trace, false,
          this)) {
    // 更新已登记，解锁后等待回调接续写入。
    image_ctx->image_lock.unlock_shared();
    return;
  }

  // 没有需要提交的状态变化时不会收到回调。
  image_ctx->image_lock.unlock_shared();
  // 解锁后由当前路径自行发起数据写。
  write_object();
}

// 写前对象映射更新完成后决定是否允许修改数据。
template <typename I>
void AbstractObjectWriteRequest<I>::handle_pre_write_object_map_update(int r) {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << "r=" << r << dendl;
  // 预更新失败时本次数据写尚未发出。
  if (r < 0) {
    lderr(image_ctx->cct) << "failed to update object map: "
                          << cpp_strerror(r) << dendl;
    // 将映射错误交给上层，停止本次写。
    this->finish(r);
    return;
  }

  // 映射阶段成功才继续组装对象操作。
  write_object();
}

// 将父数据保护条件与实际修改放入同一次对象操作。
template <typename I>
void AbstractObjectWriteRequest<I>::write_object() {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << dendl;

  neorados::WriteOp write_op;
  // 只有保留复制路径时才在写前检查父数据依赖。
  if (m_copyup_enabled) {
    // 迁移中的目标还需要满足快照序号约束。
    if (m_guarding_migration_write) {
      // 从写快照上下文取得序号，未携带上下文时使用零。
      auto snap_seq = (this->m_io_context->get_write_snap_context() ?
          this->m_io_context->get_write_snap_context()->first : 0);
      ldout(image_ctx->cct, 20) << "guarding write: snap_seq=" << snap_seq
                                << dendl;

      // 要求写序号不大于对象快照集序号，对象缺失或序号落后会返回范围错误。
      cls_client::assert_snapc_seq(
        &write_op, snap_seq, cls::rbd::ASSERT_SNAPC_SEQ_LE_SNAPSET_SEQ);
    } else {
      ldout(image_ctx->cct, 20) << "guarding write" << dendl;
      // 普通克隆要求子对象已经存在，避免局部写直接创建对象遮蔽父数据。
      write_op.assert_exists();
    }
  }

  // 先加入具体写类型的前置条件及分配提示。
  add_write_hint(&write_op);
  // 再由子类追加写入、清零或比较等操作。
  add_write_ops(&write_op);
  // 禁止向数据池提交空操作。
  ceph_assert(write_op.size() != 0);

  // 将组合操作连同请求的快照上下文异步提交到目标对象。
  image_ctx->rados_api.execute(
    {data_object_name(this->m_ictx, this->m_object_no)},
    *this->m_io_context, std::move(write_op),
    // 回调接收底层状态，随后才能决定重试或更新映射。
    librbd::asio::util::get_callback_adapter(
      [this](int r) { handle_write_object(r); }), nullptr,
      (this->m_trace.valid() ? this->m_trace.get_info() : nullptr));
}

// 先解释具体写类型的返回值，再判断复制、重试及最终状态。
template <typename I>
void AbstractObjectWriteRequest<I>::handle_write_object(int r) {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << "r=" << r << dendl;

  // 比较写在这里记录失配位置并转换错误码。
  r = filter_write_result(r);
  // 对象缺失单独处理，关闭复制时会落到写后映射阶段。
  if (r == -ENOENT) {
    // 允许复制时先补齐父数据，不直接结束本次写。
    if (m_copyup_enabled) {
      copyup();
      return;
    }
  // 只有记录了迁移保护的范围错误才触发迁移状态复查。
  } else if (r == -ERANGE && m_guarding_migration_write) {
    // 请求在途期间迁移可能结束，重新持共享锁读取当前状态。
    image_ctx->image_lock.lock_shared();
    m_guarding_migration_write = !image_ctx->migration_info.empty();
    // 释放锁后再进入复制或重新计算父范围的路径。
    image_ctx->image_lock.unlock_shared();

    // 迁移仍在进行时走复制流程补齐目标对象。
    if (m_guarding_migration_write) {
      copyup();
    } else {
      ldout(image_ctx->cct, 10) << "migration parent gone, restart io" << dendl;
      // 原迁移源已消失，重新计算当前父关系和覆盖范围。
      compute_parent_info();
      // 从组装对象操作处重试，无需再次走写前映射阶段。
      write_object();
    }
    return;
  // 比较不匹配是确定的条件失败，保留失配码结束。
  } else if (r == -EILSEQ) {
    ldout(image_ctx->cct, 10) << "failed to write object" << dendl;
    this->finish(r);
    return;
  // 其余负值直接上报，不再进行写后状态转换。
  } else if (r < 0) {
    lderr(image_ctx->cct) << "failed to write object: " << cpp_strerror(r)
                          << dendl;
    this->finish(r);
    return;
  }

  // 写成功或缺失无需复制时检查是否需要确认删除。
  post_write_object_map_update();
}

// 将当前写挂到按对象编号共享的复制请求上。
template <typename I>
void AbstractObjectWriteRequest<I>::copyup() {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << dendl;

  // 同一写在收到前一次复制回调前不得再次加入。
  ceph_assert(!m_copyup_in_progress);
  // 先标记等待状态，再允许复制请求接触本请求。
  m_copyup_in_progress = true;

  // 列表锁串行化同一对象的查找、挂接与新任务登记。
  image_ctx->copyup_list_lock.lock();
  auto it = image_ctx->copyup_list.find(this->m_object_no);
  // 尚无任务时由当前写负责启动复制。
  if (it == image_ctx->copyup_list.end()) {
    // 将预先裁剪的父范围和对应区域移交给新任务。
    auto new_req = CopyupRequest<I>::create(
        image_ctx, this->m_object_no, std::move(this->m_parent_extents),
        m_image_area, this->m_trace);
    // 移交后不再从本请求使用原来的范围列表。
    this->m_parent_extents.clear();

    // make sure to wait on this CopyupRequest
    // 先挂入当前写，并告知复制流程哪些字节将被覆盖。
    new_req->append_request(this, std::move(get_copyup_overwrite_extents()));
    // 公布已经带有首笔写的复制任务。
    image_ctx->copyup_list[this->m_object_no] = new_req;

    // 解锁后才发起父读，允许其他请求继续查找或加入。
    image_ctx->copyup_list_lock.unlock();
    // 复制任务通过回调归还控制权，本次写仍在等待。
    new_req->send();
  } else {
    // 已有任务会按是否仍允许合并，将写纳入本轮或留待重试。
    it->second->append_request(this, std::move(get_copyup_overwrite_extents()));
    // 挂接完成即释放列表锁，无需重复启动任务。
    image_ctx->copyup_list_lock.unlock();
  }
}

// 复制回调区分已合并的写、需要重发的写和失败的写。
template <typename I>
void AbstractObjectWriteRequest<I>::handle_copyup(int r) {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << "r=" << r << dendl;

  // 只有此前进入等待状态的请求才能接收该回调。
  ceph_assert(m_copyup_in_progress);
  // 重发仍可能需要复制，先清除上一轮等待状态。
  m_copyup_in_progress = false;

  // 重新提交信号只在内部流转，其他负值才作为复制失败返回。
  if (r < 0 && r != -ERESTART) {
    lderr(image_ctx->cct) << "failed to copyup object: " << cpp_strerror(r)
                          << dendl;
    // 本轮复制失败时停止推进写后映射。
    this->finish(r);
    return;
  }

  // 未赶上合并的写和必须单独比较的写都要重新发出对象操作。
  if (r == -ERESTART || is_post_copyup_write_required()) {
    // 从写前条件重新组装操作，保留原始数据和比较内容。
    write_object();
    return;
  }

  // 已随复制完成的修改只剩写后映射阶段。
  post_write_object_map_update();
}

// 删除完成后有条件地将对象映射从待定改为不存在。
template <typename I>
void AbstractObjectWriteRequest<I>::post_write_object_map_update() {
  I *image_ctx = this->m_ictx;

  // 重新取得镜像共享锁，不能沿用异步写之前的映射指针。
  image_ctx->image_lock.lock_shared();
  // 映射不可用、禁止更新或操作保留对象时均无需写后更新。
  if (image_ctx->object_map == nullptr || !is_object_map_update_enabled() ||
      !is_non_existent_post_write_object_map_state()) {
    // 在通知完成之前释放镜像锁，避免完成链重入。
    image_ctx->image_lock.unlock_shared();
    this->finish(0);
    return;
  }

  ldout(image_ctx->cct, 20) << dendl;

  // should have been flushed prior to releasing lock
  // 维护当前版本的映射仍要求本客户端持有独占锁。
  ceph_assert(image_ctx->exclusive_lock->is_lock_owner());
  // 以待定为预期旧状态，避免把其他写已改为存在的对象再次标为缺失。
  if (image_ctx->object_map->template aio_update<
        AbstractObjectWriteRequest<I>,
        &AbstractObjectWriteRequest<I>::handle_post_write_object_map_update>(
          CEPH_NOSNAP, this->m_object_no, OBJECT_NONEXISTENT, OBJECT_PENDING,
          this->m_trace, false, this)) {
    // 已发出映射更新，释放锁并等待回调报告最终状态。
    image_ctx->image_lock.unlock_shared();
    return;
  }

  // 没有需要更新的条目时解锁并直接成功结束。
  image_ctx->image_lock.unlock_shared();
  this->finish(0);
}

// 接收数据操作之后的映射维护结果。
template <typename I>
void AbstractObjectWriteRequest<I>::handle_post_write_object_map_update(int r) {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << "r=" << r << dendl;
  // 此时数据操作已经结束，映射失败仍会导致请求报错。
  if (r < 0) {
    lderr(image_ctx->cct) << "failed to update object map: "
                          << cpp_strerror(r) << dendl;
    // 只上报映射错误，此处不回滚对象数据。
    this->finish(r);
    return;
  }

  // 写后维护成功，通知原对象完成链。
  this->finish(0);
}

// 普通写在实际数据操作前设置互斥的创建或版本条件。
template <typename I>
void ObjectWriteRequest<I>::add_write_hint(neorados::WriteOp* wr) {
  // 要求独占创建时，已存在的对象不能被直接覆盖。
  if ((m_write_flags & OBJECT_WRITE_FLAG_CREATE_EXCLUSIVE) != 0) {
    wr->create(true);
  // 仅在未要求独占创建且指定了版本时检查目标版本。
  } else if (m_assert_version.has_value()) {
    wr->assert_version(m_assert_version.value());
  }
  // 条件设置完毕后沿用通用分配提示策略。
  AbstractObjectWriteRequest<I>::add_write_hint(wr);
}

// 将保留的写数据编码到此次操作中。
template <typename I>
void ObjectWriteRequest<I>::add_write_ops(neorados::WriteOp* wr) {
  // 整对象覆盖可以直接替换全部内容。
  if (this->m_full_object) {
    wr->write_full(bufferlist{m_write_data});
  } else {
    // 局部写从对象内偏移开始，保留其余内容。
    wr->write(this->m_object_off, bufferlist{m_write_data});
  }
  // 将本次访问提示附到对象操作。
  util::apply_op_flags(m_op_flags, 0U, wr);
}

// 根据构造时选定的动作提交删除、截断或清零。
template <typename I>
void ObjectDiscardRequest<I>::add_write_ops(neorados::WriteOp* wr) {
  switch (m_discard_action) {
  // 真正移除对象的分支才配合写后不存在标记。
  case DISCARD_ACTION_REMOVE:
    wr->remove();
    break;
  // 需要遮蔽父数据时先非独占创建，再沿用截断动作。
  case DISCARD_ACTION_REMOVE_TRUNCATE:
    wr->create(false);
    // fall through
  case DISCARD_ACTION_TRUNCATE:
    // 丢弃起点就是保留的前缀长度，整对象时为零。
    wr->truncate(this->m_object_off);
    break;
  case DISCARD_ACTION_ZERO:
    // 局部清零明确给出字节数，避免删除后面的数据。
    wr->zero(this->m_object_off, this->m_object_len);
    break;
  default:
    // 构造阶段必须已选出受支持的丢弃动作。
    ceph_abort();
    break;
  }
}

// 用一个模式写操作表达整个目标范围。
template <typename I>
void ObjectWriteSameRequest<I>::add_write_ops(neorados::WriteOp* wr) {
  // 传递对象内偏移和总覆盖字节数，缓冲链只含模式。
  wr->writesame(this->m_object_off, this->m_object_len,
                bufferlist{m_write_data});
  // 模式写也继承这笔请求的底层访问提示。
  util::apply_op_flags(m_op_flags, 0U, wr);
}

// 使比较和修改在同一个对象操作内按顺序执行。
template <typename I>
void ObjectCompareAndWriteRequest<I>::add_write_ops(neorados::WriteOp* wr) {
  // 先比较预期内容，底层通过成员地址返回失配位置。
  wr->cmpext(this->m_object_off, bufferlist{m_cmp_bl}, &m_mismatch_object_offset);

  // 比较通过后按覆盖范围选择完整替换或局部修改。
  if (this->m_full_object) {
    wr->write_full(bufferlist{m_write_bl});
  } else {
    // 局部修改与比较使用相同的对象起点。
    wr->write(this->m_object_off, bufferlist{m_write_bl});
  }
  // 对组合操作应用调用方的访问提示。
  util::apply_op_flags(m_op_flags, 0U, wr);
}

// 把底层比较失配转换为上层可识别的状态和坐标。
template <typename I>
int ObjectCompareAndWriteRequest<I>::filter_write_result(int r) const {
  // Error code value for cmpext mismatch. Works for both neorados and
  // mock image, which seems to be short-circuiting on nonexistence.
  // 只在专用失配返回码下使用底层填入的位置。
  if (r == -MAX_ERRNO) {
    I *image_ctx = this->m_ictx;

    // object extent compare mismatch
    // 将返回的位置作为对象内偏移，按条带布局反向映射到镜像区域。
    auto [image_extents, _] = io::util::object_to_area_extents(
        image_ctx, this->m_object_no, {{m_mismatch_object_offset, this->m_object_len}});
    // 此处要求换算结果只包含一个镜像区间。
    ceph_assert(image_extents.size() == 1);

    // 只有调用方提供输出地址才回填镜像偏移。
    if (m_mismatch_offset) {
      *m_mismatch_offset = image_extents[0].first;
    }
    // 即便不要求位置，仍以比较不匹配结束请求。
    r = -EILSEQ;
  }
  // 其他状态保持原值，交给通用写回调判断。
  return r;
}

// 保存需要比较的快照集合和对象区间，独立设置查询视图。
template <typename I>
ObjectListSnapsRequest<I>::ObjectListSnapsRequest(
    I *ictx, uint64_t objectno, Extents&& object_extents, SnapIds&& snap_ids,
    int list_snaps_flags, const ZTracer::Trace &parent_trace,
    SnapshotDelta* snapshot_delta, Context *completion)
  : ObjectRequest<I>(
      // 复制数据上下文，避免修改镜像其他读请求使用的快照。
      ictx, objectno, ictx->duplicate_data_io_context(), "snap_list",
      parent_trace, completion),
    m_object_extents(std::move(object_extents)),
    m_snap_ids(std::move(snap_ids)), m_list_snaps_flags(list_snaps_flags),
    m_snapshot_delta(snapshot_delta) {
  // 选中快照目录，以便读取对象各个克隆的元数据。
  this->m_io_context->set_read_snap(CEPH_SNAPDIR);
}

// 在访问数据池之前校验差异查询的端点。
template <typename I>
void ObjectListSnapsRequest<I>::send() {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << dendl;

  // 至少需要基线和终点两个不同的快照编号。
  if (m_snap_ids.size() < 2) {
    lderr(image_ctx->cct) << "invalid snap ids: " << m_snap_ids << dendl;
    // 参数无效时通过异步完成链返回错误。
    this->async_finish(-EINVAL);
    return;
  }

  // 端点齐备后查询这个对象的快照集。
  list_snaps();
}

// 提交一次对象快照目录读。
template <typename I>
void ObjectListSnapsRequest<I>::list_snaps() {
  I *image_ctx = this->m_ictx;
  ldout(image_ctx->cct, 20) << dendl;

  neorados::ReadOp read_op;
  // 分别保存快照结果和列举子操作的错误状态。
  read_op.list_snaps(&m_snap_set, &m_ec);

  // 使用独立的快照目录上下文异步访问目标对象。
  image_ctx->rados_api.execute(
    {data_object_name(this->m_ictx, this->m_object_no)},
    *this->m_io_context, std::move(read_op), nullptr,
    // 回调在查询结束后统一解释两层状态。
    librbd::asio::util::get_callback_adapter(
      [this](int r) { handle_list_snaps(r); }), nullptr,
      (this->m_trace.valid() ? this->m_trace.get_info() : nullptr));
}

// 按请求快照顺序计算对象区间的变化并生成稀疏结果。
template <typename I>
void ObjectListSnapsRequest<I>::handle_list_snaps(int r) {
  I *image_ctx = this->m_ictx;
  auto cct = image_ctx->cct;

  // 外层执行成功时才采用列举子操作的错误码。
  if (r >= 0) {
    // 将错误值转换为本层使用的负错误码。
    r = -m_ec.value();
  }

  ldout(cct, 20) << "r=" << r << dendl;

  // 先清空调用方的旧结果，避免混入上一次查询的区间。
  m_snapshot_delta->clear();
  auto& snapshot_delta = *m_snapshot_delta;

  // 入口已经校验端点数量，下文需要访问首尾元素。
  ceph_assert(!m_snap_ids.empty());
  // 从零开始计算基线时的对象状态。
  librados::snap_t start_snap_id = 0;
  // 最小编号是差异基线，最大编号限制可读取的版本。
  librados::snap_t first_snap_id = *m_snap_ids.begin();
  librados::snap_t last_snap_id = *m_snap_ids.rbegin();

  // 对象目录缺失时先标记请求范围，再检查是否有父数据。
  if (r == -ENOENT) {
    // the object does not exist -- mark the missing extents
    // 在基线快照记录对象不存在，过滤零区间时可省略。
    zero_extent(first_snap_id, true);
    // 父查询负责最终通知，当前路径到此为止。
    list_from_parent();
    return;
  // 其他列举错误无法通过父关系推断，直接失败。
  } else if (r < 0) {
    lderr(cct) << "failed to retrieve object snapshot list: " << cpp_strerror(r)
               << dendl;
    this->finish(r);
    return;
  }

  // helper function requires the librados legacy data structure
  librados::snap_set_t snap_set;
  // 将新接口返回的克隆记录复制到空的旧版快照集。
  convert_snap_set(m_snap_set, &snap_set);

  // 记录从零开始的首次比较是否发现本次请求范围内的内容。
  bool initial_extents_written = false;

  interval_set<uint64_t> object_interval;
  // 把所有对象内请求范围汇入区间集合，供各轮求交。
  for (auto& object_extent : m_object_extents) {
    object_interval.insert(object_extent.first, object_extent.second);
  }
  ldout(cct, 20) << "object_interval=" << object_interval << dendl;

  // loop through all expected snapshots and build interval sets for
  // data and zeroed ranges for each snapshot
  // 上一轮对象大小用于识别下一快照中被截掉的尾部。
  uint64_t prev_end_size = 0;
  interval_set<uint64_t> initial_written_extents;
  // 每轮比较前一端点和当前端点，并为下一轮保留大小。
  for (auto end_snap_id : m_snap_ids) {
    // 跳过相同端点，尤其是显式给出的零基线。
    if (start_snap_id == end_snap_id) {
      continue;
    // 超出复制终点的快照不参与比较。
    } else if (end_snap_id > last_snap_id) {
      break;
    }

    interval_set<uint64_t> diff;
    uint64_t end_size;
    bool exists;
    librados::snap_t clone_end_snap_id;
    bool read_whole_object;
    // 取得改动范围、终点大小、存在性以及可共用内容的克隆终点。
    calc_snap_set_diff(cct, snap_set, start_snap_id,
                       end_snap_id, &diff, &end_size, &exists,
                       &clone_end_snap_id, &read_whole_object);

    // 辅助函数无法提供精确差异时，按整对象存在且需要读取处理。
    if (read_whole_object) {
      ldout(cct, 1) << "need to read full object" << dendl;
      // 使用布局对象大小覆盖所有可能的数据位置。
      diff.insert(0, image_ctx->layout.object_size);
      exists = true;
      end_size = image_ctx->layout.object_size;
      // 无可靠的克隆终点时直接从本轮快照读取。
      clone_end_snap_id = end_snap_id;
    // 调用者要求整对象差异时仅扩大非空变化，仍保留原存在性。
    } else if ((m_list_snaps_flags & LIST_SNAPS_FLAG_WHOLE_OBJECT) != 0 &&
               !diff.empty()) {
      ldout(cct, 20) << "expanding diff from " << diff << dendl;
      // 清除细粒度差异后以整个对象区间替换。
      diff.clear();
      diff.insert(0, image_ctx->layout.object_size);
    }

    // 仅对象存在时才需要确定数据读取快照。
    if (exists) {
      // reads should be issued against the newest (existing) snapshot within
      // the associated snapshot object clone. writes should be issued
      // against the oldest snapshot in the snap_map.
      // 克隆的可读终点不能早于本轮目标快照。
      ceph_assert(clone_end_snap_id >= end_snap_id);
      // 即使后续版本共享内容，读取也不能越过请求终点。
      if (clone_end_snap_id > last_snap_id) {
        // do not read past the copy point snapshot
        clone_end_snap_id = last_snap_id;
      }
    }

    // clip diff to current object extent
    interval_set<uint64_t> diff_interval;
    // 把计算或扩大的变化限制在本次请求的对象区间内。
    diff_interval.intersection_of(object_interval, diff);

    // clip diff to size of object (in case it was truncated)
    interval_set<uint64_t> zero_interval;
    // 细粒度模式下对象缩短的尾部应单独标为清零。
    if (end_size < prev_end_size &&
        (m_list_snaps_flags & LIST_SNAPS_FLAG_WHOLE_OBJECT) == 0) {
      // 从新末端到旧末端的差值就是本轮截断范围。
      zero_interval.insert(end_size, prev_end_size - end_size);
      // 不为调用者未请求的尾部生成零区间。
      zero_interval.intersection_of(object_interval);

      interval_set<uint64_t> trunc_interval;
      // 只取截断范围和数据差异重合的部分。
      trunc_interval.intersection_of(zero_interval, diff_interval);
      // 有交集时必须从数据集合扣除，避免同一段同时要求读取和清零。
      if (!trunc_interval.empty()) {
        diff_interval.subtract(trunc_interval);
        ldout(cct, 20) << "clearing truncate diff: " << trunc_interval << dendl;
      }
    }

    ldout(cct, 20) << "start_snap_id=" << start_snap_id << ", "
                   << "end_snap_id=" << end_snap_id << ", "
                   << "clone_end_snap_id=" << clone_end_snap_id << ", "
                   << "diff=" << diff << ", "
                   << "diff_interval=" << diff_interval<< ", "
                   << "zero_interval=" << zero_interval<< ", "
                   << "end_size=" << end_size << ", "
                   << "prev_end_size=" << prev_end_size << ", "
                   << "exists=" << exists << ", "
                   << "read_whole_object=" << read_whole_object << dendl;

    // check if object exists prior to start of incremental snap delta so that
    // we don't DNE the object if no additional deltas exist
    // 从零比较时记录范围内已有的内容，避免后续无变化就误判为缺失。
    if (exists && start_snap_id == 0 &&
        (!diff_interval.empty() || !zero_interval.empty())) {
      ldout(cct, 20) << "object exists at snap id " << end_snap_id << dendl;
      initial_extents_written = true;
    }

    // 即使本轮只用于确定基线，也要保存终点大小和编号。
    prev_end_size = end_size;
    start_snap_id = end_snap_id;

    // 基线及之前的变化不作为本次增量输出。
    if (end_snap_id <= first_snap_id) {
      // don't include deltas from the starting snapshots, but we iterate over
      // it to track its existence and size
      ldout(cct, 20) << "skipping prior snapshot " << dendl;
      continue;
    }

    // 终点存在时才为变化范围安排数据读取。
    if (exists) {
      // 逐段记录需要写入的目标版本和可取数据的克隆版本。
      for (auto& interval : diff_interval) {
        // 键的首项对应写入快照，次项对应读取快照。
        snapshot_delta[{end_snap_id, clone_end_snap_id}].insert(
          interval.first, interval.second,
          SparseExtent(SPARSE_EXTENT_STATE_DATA, interval.second));
      }
    } else {
      // 对象已经不存在时将变化并入清零集合，不再要求读取。
      zero_interval.union_of(diff_interval);
    }

    // 调用者可只请求数据变化并过滤清零记录。
    if ((m_list_snaps_flags & LIST_SNAPS_FLAG_IGNORE_ZEROED_EXTENTS) == 0) {
      // 每个零区间均使用本轮终点，不依赖其他克隆版本。
      for (auto& interval : zero_interval) {
        // 以相同的读写快照编号保存清零状态和字节数。
        snapshot_delta[{end_snap_id, end_snap_id}].insert(
          interval.first, interval.second,
          SparseExtent(SPARSE_EXTENT_STATE_ZEROED, interval.second));
      }
    }
  }

  // 在补基线标记之前记下增量是否为空，避免占位记录阻止父查询。
  bool snapshot_delta_empty = snapshot_delta.empty();
  // 初始范围没有内容时补充基线状态。
  if (!initial_extents_written) {
    // 正编号基线记为不存在，零基线使用清零状态。
    zero_extent(first_snap_id, first_snap_id > 0);
  }
  ldout(cct, 20) << "snapshot_delta=" << snapshot_delta << dendl;

  // 未得到实际增量时再检查是否满足父查询条件。
  if (snapshot_delta_empty) {
    list_from_parent();
    return;
  }

  // 已有增量时直接交付本对象的差异结果。
  this->finish(0);
}

// 仅在允许从初始状态继承数据时向父镜像查询。
template <typename I>
void ObjectListSnapsRequest<I>::list_from_parent() {
  I *image_ctx = this->m_ictx;
  auto cct = image_ctx->cct;

  // 查询端点沿用已经校验的有序集合。
  ceph_assert(!m_snap_ids.empty());
  librados::snap_t snap_id_start = *m_snap_ids.begin();
  librados::snap_t snap_id_end = *m_snap_ids.rbegin();

  // 独占持有镜像锁，固定父指针及重叠元数据直到提交父请求。
  std::unique_lock image_locker{image_ctx->image_lock};
  // 非零基线、无父镜像或显式禁止父查询时保留当前结果。
  if ((snap_id_start > 0) || (image_ctx->parent == nullptr) ||
      ((m_list_snaps_flags & LIST_SNAPS_FLAG_DISABLE_LIST_FROM_PARENT) != 0)) {
    // 早退前先解锁，再通知完成链。
    image_locker.unlock();

    this->finish(0);
    return;
  }

  Extents parent_extents;
  uint64_t raw_overlap = 0;
  uint64_t object_overlap = 0;
  // 按子镜像查询终点取重叠量，此处只检查输出的字节数。
  image_ctx->get_parent_overlap(snap_id_end, &raw_overlap);
  // 镜像有重叠时才反向映射当前对象的请求范围。
  if (raw_overlap > 0) {
    // calculate reverse mapping onto the parent image
    // 保存所属区域以便父查询回调按同一区域还原对象偏移。
    std::tie(parent_extents, m_image_area) = io::util::object_to_area_extents(
        image_ctx, this->m_object_no, m_object_extents);
    // 去掉父镜像不覆盖的部分，统计本对象实际重叠量。
    object_overlap = image_ctx->prune_parent_extents(
        parent_extents, m_image_area, raw_overlap, false);
  }
  // 当前对象落在重叠区外时无需向父镜像发请求。
  if (object_overlap == 0) {
    // 释放镜像锁后以已有差异结束。
    image_locker.unlock();

    this->finish(0);
    return;
  }

  // 通过回调把父镜像的汇总结果接回当前对象。
  auto ctx = create_context_callback<
    ObjectListSnapsRequest<I>,
    &ObjectListSnapsRequest<I>::handle_list_from_parent>(this);
  // 为父镜像差异查询创建独立的通用完成对象。
  auto aio_comp = AioCompletion::create_and_start(
    ctx, librbd::util::get_image_ctx(image_ctx->parent), AIO_TYPE_GENERIC);
  ldout(cct, 20) << "completion=" << aio_comp
                 << " parent_extents=" << parent_extents
                 << " area=" << m_image_area << dendl;

   // 强制忽略父镜像的清零区间，只取需要继承的数据。
   auto list_snaps_flags = (
     m_list_snaps_flags | LIST_SNAPS_FLAG_IGNORE_ZEROED_EXTENTS);

  // 从零查询到父镜像选中的快照，结果暂存在本请求中。
  ImageListSnapsRequest<I> req(
    *image_ctx->parent, aio_comp, std::move(parent_extents), m_image_area,
    {0, image_ctx->parent->snap_id}, list_snaps_flags, &m_parent_snapshot_delta,
    this->m_trace);
  // 发出父请求后作用域结束并释放镜像锁，结果由回调接收。
  req.send();
}

// 根据父结果容器决定是否替换子对象的初始记录。
template <typename I>
void ObjectListSnapsRequest<I>::handle_list_from_parent(int r) {
  I *image_ctx = this->m_ictx;
  auto cct = image_ctx->cct;

  ldout(cct, 20) << "r=" << r << ", "
                 << "parent_snapshot_delta=" << m_parent_snapshot_delta
                 << dendl;

  // ignore special-case of fully empty dataset (we ignore zeroes)
  // 此处不按回调状态分支，父结果为空时保留原记录并返回成功。
  if (m_parent_snapshot_delta.empty()) {
    this->finish(0);
    return;
  }

  // the write/read snapshot id key is not useful for parent images so
  // map the special-case INITIAL_WRITE_READ_SNAP_IDS key
  // 有父数据时清除此前为子对象写入的占位状态。
  *m_snapshot_delta = {};
  // 父快照编号不属于子镜像，统一归入初始读写键。
  auto& intervals = (*m_snapshot_delta)[INITIAL_WRITE_READ_SNAP_IDS];
  // 遍历父结果的所有快照组，不沿用组键。
  for (auto& [key, image_extents] : m_parent_snapshot_delta) {
    // 逐个取出父镜像区间及其稀疏状态。
    for (auto image_extent : image_extents) {
      auto state = image_extent.get_val().state;

      // map image-extents back to this object
      striper::LightweightObjectExtents object_extents;
      // 用子镜像布局把区域内的字节范围重新拆成对象片段。
      io::util::area_to_object_extents(image_ctx, image_extent.get_off(),
                                       image_extent.get_len(), m_image_area, 0,
                                       &object_extents);
      // 一段镜像区间可能被拆开，逐片恢复对象偏移。
      for (auto& object_extent : object_extents) {
        // 父查询只覆盖本对象映出的范围，结果不应落入其他对象。
        ceph_assert(object_extent.object_no == this->m_object_no);
        // 保留父区间状态，长度使用映射后的对象片段长度。
        intervals.insert(
          object_extent.offset, object_extent.length,
          {state, object_extent.length});
      }
    }
  }

  ldout(cct, 20) << "snapshot_delta=" << *m_snapshot_delta << dendl;
  // 所有父片段已归入初始键，以成功结束查询。
  this->finish(0);
}

// 为请求范围生成基线缺失或清零记录。
template <typename I>
void ObjectListSnapsRequest<I>::zero_extent(uint64_t snap_id, bool dne) {
  I *image_ctx = this->m_ictx;
  auto cct = image_ctx->cct;

  // the object does not exist or is (partially) under whiteout -- mark the
  // missing extents which would be any portion of the object that does not
  // have data in the initial snapshot set
  // 忽略零区间的标志同时抑制不存在标记。
  if ((m_list_snaps_flags & LIST_SNAPS_FLAG_IGNORE_ZEROED_EXTENTS) == 0) {
    interval_set<uint64_t> interval;
    // 将当前请求的对象范围整理成区间集合。
    for (auto [object_offset, object_length] : m_object_extents) {
      interval.insert(object_offset, object_length);
    }

    // 逐段输出对象内字节位置，避免把未请求的区域也标为空。
    for (auto [offset, length] : interval) {
      ldout(cct, 20) << "snapshot " << snap_id << ": "
                     << (dne ? "DNE" : "zeroed") << " extent "
                     << offset << "~" << length << dendl;
      // 基线标记使用相同的读写快照编号。
      (*m_snapshot_delta)[{snap_id, snap_id}].insert(
        offset, length,
        SparseExtent(
          // 根据调用处传入的缺失标志区分不存在和已清零。
          (dne ? SPARSE_EXTENT_STATE_DNE : SPARSE_EXTENT_STATE_ZEROED),
          length));
    }
  }
}

} // namespace io
} // namespace librbd

template class librbd::io::ObjectRequest<librbd::ImageCtx>;
template class librbd::io::ObjectReadRequest<librbd::ImageCtx>;
template class librbd::io::AbstractObjectWriteRequest<librbd::ImageCtx>;
template class librbd::io::ObjectWriteRequest<librbd::ImageCtx>;
template class librbd::io::ObjectDiscardRequest<librbd::ImageCtx>;
template class librbd::io::ObjectWriteSameRequest<librbd::ImageCtx>;
template class librbd::io::ObjectCompareAndWriteRequest<librbd::ImageCtx>;
template class librbd::io::ObjectListSnapsRequest<librbd::ImageCtx>;
