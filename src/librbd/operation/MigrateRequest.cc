// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/MigrateRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/AsyncObjectThrottle.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/deep_copy/ObjectCopyRequest.h"
#include "librbd/io/AsyncOperation.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/io/ObjectRequest.h"
#include "osdc/Striper.h"
#include <boost/lambda/bind.hpp>
#include <boost/lambda/construct.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::MigrateRequest: " << this << " " \
                           << __func__ << ": "

namespace librbd {
namespace operation {

using util::create_context_callback;
using util::create_async_context_callback;

namespace {

// 单个迁移对象在阻写期间让出在途登记，恢复后重新判断复制方式。
template <typename I>
class C_MigrateObject : public C_AsyncObjectThrottle<I> {
public:
  // 保留调度器分派的编号和本轮数据访问上下文。
  C_MigrateObject(AsyncObjectThrottle<I> &throttle, I *image_ctx,
                  IOContext io_context, uint64_t object_no)
    : C_AsyncObjectThrottle<I>(throttle, *image_ctx), m_io_context(io_context),
      m_object_no(object_no) {
  }

  // 派发前检查当前客户端是否仍有写入资格。
  int send() override {
    I &image_ctx = this->m_image_ctx;
    // 调度器持有 owner_lock，保护对独占锁组件的访问。
    ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
    CephContext *cct = image_ctx.cct;

    // 失去独占锁时要求重启整批，不再登记新的在途操作。
    if (image_ctx.exclusive_lock != nullptr &&
        !image_ctx.exclusive_lock->is_lock_owner()) {
      ldout(cct, 1) << "lost exclusive lock during migrate" << dendl;
      return -ERESTART;
    }

    // 登记后可能立即复制，也可能等待写入恢复。
    start_async_op();
    // 两种路径都通过回调归还调度槽位。
    return 0;
  }

private:
  // 对象写入使用的目标数据池上下文。
  IOContext m_io_context;
  // 本轮迁移的目标对象号，从零开始。
  uint64_t m_object_no;

  // 仅在复制尝试期间持有的在途记录，等待解阻时为空。
  io::AsyncOperation *m_async_op = nullptr;

  // 在检查阻写之前登记，确保后续刷新能看见本次操作。
  void start_async_op() {
    I &image_ctx = this->m_image_ctx;
    // 首次派发和解阻重入都要求持有本地所有权锁。
    ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
    CephContext *cct = image_ctx.cct;
    ldout(cct, 10) << dendl;

    // 同一对象重新尝试前必须已撤销上次登记。
    ceph_assert(m_async_op == nullptr);
    m_async_op = new io::AsyncOperation();
    // 将对象迁移纳入镜像异步操作跟踪。
    m_async_op->start_op(image_ctx);

    // 未阻写时保留登记，直到复制完成。
    if (!image_ctx.io_image_dispatcher->writes_blocked()) {
      migrate_object();
      return;
    }

    // 把唤醒转入工作队列，避免在解阻方的锁上下文中重入。
    auto ctx = create_async_context_callback(
      image_ctx, create_context_callback<
        C_MigrateObject<I>, &C_MigrateObject<I>::handle_start_async_op>(this));
    // 先结束登记，避免阻写方等待本操作而本操作又等待解阻。
    m_async_op->finish_op();
    delete m_async_op;
    // 清空指针，使下次尝试能重新登记。
    m_async_op = nullptr;
    // 等待期间仍占调度槽位，但不再占用镜像在途记录。
    image_ctx.io_image_dispatcher->wait_on_writes_unblocked(ctx);
  }

  // 写入恢复通知只允许重试，不能保证此刻仍未阻写。
  void handle_start_async_op(int r) {
    I &image_ctx = this->m_image_ctx;
    CephContext *cct = image_ctx.cct;
    ldout(cct, 10) << "r=" << r << dendl;

    // 等待失败时已无在途登记，直接结束该对象。
    if (r < 0) {
      lderr(cct) << "failed to start async op: " << cpp_strerror(r) << dendl;
      this->complete(r);
      return;
    }

    // 重新共享获取 owner_lock，再登记并复查阻写状态。
    std::shared_lock owner_locker{image_ctx.owner_lock};
    start_async_op();
  }

  // 逐对象判断当前 HEAD 能否通过常规写路径覆盖该位置。
  bool is_within_overlap_bounds() {
    I &image_ctx = this->m_image_ctx;
    // 共享锁下配对读取镜像大小和迁移重叠范围。
    std::shared_lock image_locker{image_ctx.image_lock};

    // 取两者较小的字节数，兼顾迁移期间的镜像缩小。
    auto overlap = std::min(image_ctx.size, image_ctx.migration_info.overlap);
    // 非空范围按条带布局换算为对象数，末端编号不包含在内。
    return overlap > 0 &&
      Striper::get_num_objects(image_ctx.layout, overlap) > m_object_no;
  }

  // 为同一对象选择写路径复制或按快照映射深拷贝。
  void migrate_object() {
    I &image_ctx = this->m_image_ctx;
    // 在本地所有权锁保护下发起所选请求。
    ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
    CephContext *cct = image_ctx.cct;

    // 两种复制方式共用同一个释放在途记录的回调。
    auto ctx = create_context_callback<
      C_MigrateObject<I>, &C_MigrateObject<I>::handle_migrate_object>(this);

    // 当前重叠区内可借助目标镜像写路径从源端复制。
    if (is_within_overlap_bounds()) {
      bufferlist bl;
      // 在对象偏移零处发空写触发复制，不携带覆盖数据。
      auto req = new io::ObjectWriteRequest<I>(&image_ctx, m_object_no, 0,
                                               std::move(bl), m_io_context, 0,
                                               0, std::nullopt, {}, ctx);

      ldout(cct, 20) << "copyup object req " << req << ", object_no "
                     << m_object_no << dendl;

      // 异步完成前保留本对象的在途登记。
      req->send();
    } else {
      // 超出当前范围的对象仍可能有快照数据，需要可用的源镜像。
      ceph_assert(image_ctx.parent != nullptr);

      // 深拷贝使用迁移语义，按迁移设置决定是否展开父数据。
      uint32_t flags = deep_copy::OBJECT_COPY_REQUEST_FLAG_MIGRATION;
      // 要求扁平化时追加对应标志，保留迁移标志。
      if (image_ctx.migration_info.flatten) {
        flags |= deep_copy::OBJECT_COPY_REQUEST_FLAG_FLATTEN;
      }

      // 从迁移父镜像复制到当前镜像，按快照映射对应源和目标版本。
      auto req = deep_copy::ObjectCopyRequest<I>::create(
        image_ctx.parent, &image_ctx, 0, 0, image_ctx.migration_info.snap_map,
        m_object_no, flags, nullptr, ctx);

      ldout(cct, 20) << "deep copy object req " << req << ", object_no "
                     << m_object_no << dendl;
      // 深拷贝完成后同样回到单对象收尾。
      req->send();
    }
  }

  // 汇合两种复制结果，先结束在途跟踪再归还槽位。
  void handle_migrate_object(int r) {
    CephContext *cct = this->m_image_ctx.cct;
    ldout(cct, 10) << "r=" << r << dendl;

    // 源对象不存在按稀疏空洞处理，不使整批失败。
    if (r == -ENOENT) {
      r = 0;
    }

    // 通知等待异步操作的刷新路径，再销毁跟踪对象。
    m_async_op->finish_op();
    delete m_async_op;
    // 交还调度器后当前对象上下文可能被销毁。
    this->complete(r);
  }
};

} // anonymous namespace

// 启动迁移的数据复制阶段。
template <typename I>
void MigrateRequest<I>::send_op() {
  I &image_ctx = this->m_image_ctx;
  // 操作入口已在本地所有权锁保护下核验迁移前提。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
  CephContext *cct = image_ctx.cct;
  ldout(cct, 10) << dendl;

  migrate_objects();
}

// 批量复制回调决定最终状态，这里无需重试单个对象。
template <typename I>
bool MigrateRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 记录汇总错误并保留给调用方。
  if (r < 0) {
    lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
  }

  return true;
}

// 按迁移记录中的完整范围建立固定调度区间。
template <typename I>
void MigrateRequest<I>::migrate_objects() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  // 首轮对象派发沿用调用者的所有权锁。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  // 先确定总对象数，各对象执行时再按当前大小选路径。
  uint64_t overlap_objects = get_num_overlap_objects();

  ldout(cct, 10) << "from 0 to " << overlap_objects << dendl;

  // 批次收尾后由单一回调完成外层请求。
  auto ctx = create_context_callback<
    MigrateRequest<I>, &MigrateRequest<I>::handle_migrate_objects>(this);

  // 为每个对象绑定同一轮的数据上下文及其独立编号。
  typename AsyncObjectThrottle<I>::ContextFactory context_factory(
    boost::lambda::bind(boost::lambda::new_ptr<C_MigrateObject<I> >(),
      boost::lambda::_1, &image_ctx, image_ctx.get_data_io_context(),
      boost::lambda::_2));
  // 从零开始遍历，结束对象号不参与迁移。
  AsyncObjectThrottle<I> *throttle = new AsyncObjectThrottle<I>(
    this, image_ctx, context_factory, ctx, &m_prog_ctx, 0, overlap_objects);
  // 用管理操作并发配置限制同时占用的槽位。
  throttle->start_ops(
    image_ctx.config.template get_val<uint64_t>("rbd_concurrent_management_ops"));
}

// 将调度器保留的批次结果传回操作层。
template <typename I>
void MigrateRequest<I>::handle_migrate_objects(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 错误只在这里记录，已完成的对象不会被回滚。
  if (r < 0) {
    lderr(cct) << "failed to migrate objects: " << cpp_strerror(r) << dendl;
  }

  // 交给外层完成包装器处理更新通知。
  this->complete(r);
}

// 计算调度上界时保留可能只在快照中可见的范围。
template <typename I>
uint64_t MigrateRequest<I>::get_num_overlap_objects() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 在镜像读锁保护下读取迁移重叠字节数。
  std::shared_lock image_locker{image_ctx.image_lock};

  auto overlap = image_ctx.migration_info.overlap;

  // 空范围无需派发，否则按条带布局换算对象数。
  return overlap > 0 ?
    Striper::get_num_objects(image_ctx.layout, overlap) : 0;
}

} // namespace operation
} // namespace librbd

template class librbd::operation::MigrateRequest<librbd::ImageCtx>;
