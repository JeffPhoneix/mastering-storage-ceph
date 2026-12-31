// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/SnapshotUnprotectRequest.h"
#include "include/rados/librados.hpp"
#include "include/stringify.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/AsyncObjectThrottle.h"
#include "librbd/ImageCtx.h"
#include "librbd/internal.h"
#include "librbd/Types.h"
#include "librbd/Utils.h"
#include <list>
#include <set>
#include <shared_mutex> // for std::shared_lock
#include <vector>
#include <boost/lambda/bind.hpp>
#include <boost/lambda/construct.hpp>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::SnapshotUnprotectRequest: "

namespace librbd {
namespace operation {

namespace {

// // 池编号用于访问，名称仅用于标识枚举时看到的池。
typedef std::pair<int64_t, std::string> Pool;
// // 按下标分配扫描任务，池编号本身无需连续。
typedef std::vector<Pool> Pools;

template <typename I>
std::ostream& operator<<(std::ostream& os,
                         const typename SnapshotUnprotectRequest<I>::State& state) {
  switch(state) {
  case SnapshotUnprotectRequest<I>::STATE_UNPROTECT_SNAP_START:
    os << "UNPROTECT_SNAP_START";
    break;
  case SnapshotUnprotectRequest<I>::STATE_SCAN_POOL_CHILDREN:
    os << "SCAN_POOL_CHILDREN";
    break;
  case SnapshotUnprotectRequest<I>::STATE_UNPROTECT_SNAP_FINISH:
    os << "UNPROTECT_SNAP_FINISH";
    break;
  case SnapshotUnprotectRequest<I>::STATE_UNPROTECT_SNAP_ROLLBACK:
    os << "UNPROTECT_SNAP_ROLLBACK";
    break;
  default:
    os << "UNKNOWN (" << static_cast<uint32_t>(state) << ")";
    break;
  }
  return os;
}

// // 每个任务查询一个基础池中的旧式克隆索引，并将结果交给限流器。
template <typename I>
class C_ScanPoolChildren : public C_AsyncObjectThrottle<I> {
public:
  // // 复制父快照标识和本次选中的池，避免依赖枚举函数的栈变量。
  C_ScanPoolChildren(AsyncObjectThrottle<I> &throttle, I *image_ctx,
                     const cls::rbd::ParentImageSpec &pspec, const Pools &pools,
                     size_t pool_idx)
    : C_AsyncObjectThrottle<I>(throttle, *image_ctx), m_pspec(pspec),
      m_pool(pools[pool_idx]) {
  }

  // // 正值表示同步跳过，零表示等待异步读，负值让限流器停止派发。
  int send() override {
    I &image_ctx = this->m_image_ctx;
    // // 首批和后续补发都要求调度方持有镜像所有权锁。
    ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

    CephContext *cct = image_ctx.cct;
    ldout(cct, 10) << this << " scanning pool '" << m_pool.second << "'"
                   << dendl;

    // // 复用元数据池所在的集群连接查询候选池的层级。
    librados::Rados rados(image_ctx.md_ctx);
    int64_t base_tier;
    // // 按编号查基础池，避免池改名后用旧名称误查。
    int r = rados.pool_get_base_tier(m_pool.first, &base_tier);
    // // 枚举之后已删除的池无需再查，也不会产生异步回调。
    if (r == -ENOENT) {
      ldout(cct, 1) << "pool '" << m_pool.second << "' no longer exists"
                    << dendl;
      return 1;
    // // 其他查询失败无法排除子镜像依赖，向上返回原错误。
    } else if (r < 0) {
      lderr(cct) << "error retrieving base tier for pool '"
                 << m_pool.second << "'" << dendl;
      return r;
    }
    // // 只从基础池查询，缓存层不单独作为子镜像所在池。
    if (m_pool.first != base_tier) {
      // pool is a cache; skip it
      return 1;
    }

    // // 空的可选参数让目标池沿用父镜像元数据上下文的命名空间。
    r = util::create_ioctx(image_ctx.md_ctx, "child image", m_pool.first, {},
                           &m_pool_ioctx);
    // // 层级查询与打开池之间仍可能发生删除。
    if (r == -ENOENT) {
      return 1;
    // // 打开失败时不能把访问错误当作索引为空。
    } else if (r < 0) {
      return r;
    }

    librados::ObjectReadOperation op;
    // // 索引键编码父池编号、父镜像标识和快照编号。
    cls_client::get_children_start(&op, m_pspec);

    // // 将异步读结果交回本任务的 finish 解析。
    librados::AioCompletion *rados_completion =
      util::create_rados_callback(this);
    // // 查询候选池的公共索引对象，响应缓冲区随任务存活。
    r = m_pool_ioctx.aio_operate(RBD_CHILDREN, rados_completion, &op,
                                 &m_children_bl);
    // // 这里只检查提交结果，是否有子镜像要等读回调。
    ceph_assert(r == 0);
    // // 释放提交方持有的引用，异步操作仍持有完成对象。
    rados_completion->release();
    return 0;
  }

protected:
  // // 将索引读取或解码结果转换为本池是否允许解除保护。
  void finish(int r) override {
    I &image_ctx = this->m_image_ctx;
    CephContext *cct = image_ctx.cct;

    // // 只有读取成功时缓冲区才包含待解码的子镜像集合。
    if (r == 0) {
      auto it = m_children_bl.cbegin();
      // // 解码失败也必须阻止本次解除保护。
      r= cls_client::get_children_finish(&it, &m_children);
    }

    ldout(cct, 10) << this << " retrieved children: r=" << r << dendl;
    // // 索引对象或父快照键缺失都表示本池没有登记依赖。
    if (r == -ENOENT) {
      // no children -- proceed with unprotect
      r = 0;
    // // 保留其余读错误或解码错误供整批汇总。
    } else if (r < 0) {
      lderr(cct) << "cannot get children for pool '" << m_pool.second << "'"
                 << dendl;
    // // 查到索引即按存在依赖处理，此处没有按集合大小再次判断。
    } else {
      lderr(cct) << "cannot unprotect: at least " << m_children.size() << " "
                 << "child(ren) [" << joinify(m_children.begin(),
                                              m_children.end(),
                                              std::string(",")) << "] "
                 << "in pool '" << m_pool.second << "'" << dendl;
      // // 任一池命中即可阻止最终写入，无需汇总所有子镜像。
      r = -EBUSY;
    }
    // // 归还在途名额，失败时限流器等已发读请求结束再报告。
    C_AsyncObjectThrottle<I>::finish(r);
  }

private:
  // // 作为跨池查询键的父快照身份，所有任务取同一份值。
  cls::rbd::ParentImageSpec m_pspec;
  // // 当前候选池的编号和枚举时名称。
  Pool m_pool;

  // // 持有本池的访问上下文直至异步读取结束。
  IoCtx m_pool_ioctx;
  // // 从索引值解出的子镜像标识集合。
  std::set<std::string> m_children;
  // // 接收对象类返回的编码结果，读完成前不能销毁。
  bufferlist m_children_bl;
};

} // anonymous namespace

// // 保存命名空间和名称，先以无快照编号和无错误启动。
template <typename I>
SnapshotUnprotectRequest<I>::SnapshotUnprotectRequest(I &image_ctx,
                                                      Context *on_finish,
                                                      const cls::rbd::SnapshotNamespace &snap_namespace,
						      const std::string &snap_name)
  : Request<I>(image_ctx, on_finish), m_snap_namespace(snap_namespace),
    m_snap_name(snap_name), m_state(STATE_UNPROTECT_SNAP_START),
    m_ret_val(0), m_snap_id(CEPH_NOSNAP) {
}

// // 基类完成必要的日志准备后，从标记解除保护开始。
template <typename I>
void SnapshotUnprotectRequest<I>::send_op() {
  send_unprotect_snap_start();
}

// // 按刚结束的阶段决定继续扫描、写最终状态或结束请求。
template <typename I>
bool SnapshotUnprotectRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": state=" << m_state << ", "
                << "r=" << r << dendl;
  // // 所有负值都进入失败路径，包括已解除保护返回的无效参数。
  if (r < 0) {
    if (r == -EINVAL) {
      ldout(cct, 1) << "snapshot is already unprotected" << dendl;
    } else {
      lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
    }
    // // 首次错误决定对外结果，恢复保护失败也不覆盖它。
    if (m_ret_val == 0) {
      m_ret_val = r;
    }
  }

  // use a different state machine once an error is encountered
  // // 即使回滚回调成功，仍按已保存的失败状态收尾。
  if (m_ret_val < 0) {
    return should_complete_error();
  }

  // // 回调重新取得共享所有权锁，仅覆盖下一步的派发过程。
  std::shared_lock owner_lock{image_ctx.owner_lock};
  bool finished = false;
  switch (m_state) {
  case STATE_UNPROTECT_SNAP_START:
    // // 中间状态写入成功后再查依赖，让并发旧式克隆能复查保护状态。
    send_scan_pool_children();
    break;
  case STATE_SCAN_POOL_CHILDREN:
    // // 各池均未报告依赖或错误，才允许改成未保护。
    send_unprotect_snap_finish();
    break;
  case STATE_UNPROTECT_SNAP_FINISH:
    // // 最终头写入已经完成，基类可提交相应日志并通知上层。
    finished = true;
    break;
  default:
    // // 回滚只应从失败路径返回，不能进入正常状态转换。
    ceph_abort();
    break;
  }
  // // 只要已派发下一步，就保留请求等待新的回调。
  return finished;
}

// // 只在已成功写入中间状态的两个后续阶段尝试恢复保护。
template <typename I>
bool SnapshotUnprotectRequest<I>::should_complete_error() {
  I &image_ctx = this->m_image_ctx;
  // // 与正常派发一样，在共享所有权锁下提交补偿写入。
  std::shared_lock owner_locker{image_ctx.owner_lock};
  CephContext *cct = image_ctx.cct;
  lderr(cct) << this << " " << __func__ << ": "
             << "ret_val=" << m_ret_val << dendl;

  // // 起始失败或回滚已返回时直接结束，避免重复补偿。
  bool finished = true;
  // // 扫描出错和最终写入失败都可能留下正在解除保护的状态。
  if (m_state == STATE_SCAN_POOL_CHILDREN ||
      m_state == STATE_UNPROTECT_SNAP_FINISH) {
    // // 对原快照编号写回保护状态，等待这次写入再对外报告。
    send_unprotect_snap_rollback();
    finished = false;
  }
  return finished;
}

// // 启动时把同步校验失败和异步写入结果汇入同一状态机。
template <typename I>
void SnapshotUnprotectRequest<I>::send_unprotect_snap_start() {
  I &image_ctx = this->m_image_ctx;
  // // 调用方需在所有权锁内进入，内部再取镜像元数据锁。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // // 校验通过时已安排头写入回调，不能再主动完成一次。
  int r = verify_and_send_unprotect_snap_start();
  // // 本地失败没有存储端回调，排队完成以避开当前持锁调用栈。
  if (r < 0) {
    this->async_complete(r);
    return;
  }
}

// // 枚举集群中的池并限并发查找引用该快照的子镜像。
template <typename I>
void SnapshotUnprotectRequest<I>::send_scan_pool_children() {
  I &image_ctx = this->m_image_ctx;
  // // 扫描启动期间沿用状态机取得的所有权锁。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;
  // // 先设置阶段，即使没有候选池也能正确解释汇总回调。
  m_state = STATE_SCAN_POOL_CHILDREN;

  // search all pools for children depending on this snapshot
  // TODO add async version of wait_for_latest_osdmap
  librados::Rados rados(image_ctx.md_ctx);
  // // 同步等待最新集群映射再枚举，当前路径未检查等待返回值。
  rados.wait_for_latest_osdmap();

  // protect against pools being renamed/deleted
  std::list<Pool> pool_list;
  // // 保存编号与名称的配对，后续逐池处理枚举后的删除。
  rados.pool_list2(pool_list);

  // // 固定父镜像所在池及快照身份，查询时只切换子镜像所在池。
  cls::rbd::ParentImageSpec pspec(image_ctx.md_ctx.get_id(),
                                  image_ctx.md_ctx.get_namespace(),
                                  image_ctx.id, m_snap_id);
  // // 转为可按连续下标访问的任务列表。
  Pools pools(pool_list.begin(), pool_list.end());

  // // 整批只回调一次，结果重新进入 should_complete。
  Context *ctx = this->create_callback_context();
  // // 工厂按值绑定父标识和池列表，补发时仍能取出对应池。
  typename AsyncObjectThrottle<I>::ContextFactory context_factory(
    boost::lambda::bind(boost::lambda::new_ptr<C_ScanPoolChildren<I> >(),
      boost::lambda::_1, &image_ctx, pspec, pools, boost::lambda::_2));
  // // 扫描范围为全部池下标，未绑定外层取消检查和进度报告。
  AsyncObjectThrottle<I> *throttle = new AsyncObjectThrottle<I>(
    nullptr, image_ctx, context_factory, ctx, NULL, 0, pools.size());
  // // 按管理操作并发上限启动，全部同步跳过时由工作队列回调。
  throttle->start_ops(
    image_ctx.config.template get_val<uint64_t>("rbd_concurrent_management_ops"));
}

// // 扫描通过后在镜像头持久化最终保护状态。
template <typename I>
void SnapshotUnprotectRequest<I>::send_unprotect_snap_finish() {
  I &image_ctx = this->m_image_ctx;
  // // 持锁派发头写入，完成时由状态机重新取锁。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // // 将本次写入失败与起始失败区分开，前者还要回滚。
  m_state = STATE_UNPROTECT_SNAP_FINISH;

  librados::ObjectWriteOperation op;
  // // 只更新指定快照的保护字段，保留快照本身。
  cls_client::set_protection_status(&op, m_snap_id,
                                    RBD_PROTECTION_STATUS_UNPROTECTED);

  // // 最终写入的结果由通用完成回调交回状态机。
  librados::AioCompletion *comp = this->create_callback_completion();
  // // 操作目标是父镜像元数据池中的镜像头。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, comp, &op);
  ceph_assert(r == 0);
  // // 提交后交出本地引用，等待实际写入结果。
  comp->release();
}

// // 依赖检查或最终写入失败后尝试恢复原快照的保护。
template <typename I>
void SnapshotUnprotectRequest<I>::send_unprotect_snap_rollback() {
  I &image_ctx = this->m_image_ctx;
  // // 补偿写入也遵守所有权锁下派发的约定。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // // 先标记回滚阶段，保证补偿失败时不会再次发送。
  m_state = STATE_UNPROTECT_SNAP_ROLLBACK;

  librados::ObjectWriteOperation op;
  // // 对同一快照写回受保护状态，不改动各池中的克隆索引。
  cls_client::set_protection_status(&op, m_snap_id,
                                    RBD_PROTECTION_STATUS_PROTECTED);

  // // 回调负责结束恢复尝试，最终错误取自首次失败。
  librados::AioCompletion *comp = this->create_callback_completion();
  // // 发往原镜像头，提交成功尚不能证明保护已经恢复。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, comp, &op);
  ceph_assert(r == 0);
  // // 释放调用方引用，回滚结果仍由异步回调接收。
  comp->release();
}

// // 在同一份镜像元数据视图中核对特性、名称和保护状态。
template <typename I>
int SnapshotUnprotectRequest<I>::verify_and_send_unprotect_snap_start() {
  I &image_ctx = this->m_image_ctx;
  // // 在所有权锁内共享读取快照表，防止刷新在查名与查状态之间替换它。
  std::shared_lock image_locker{image_ctx.image_lock};

  CephContext *cct = image_ctx.cct;
  // // 不支持分层的镜像无法执行快照保护操作。
  if ((image_ctx.features & RBD_FEATURE_LAYERING) == 0) {
    lderr(cct) << "image must support layering" << dendl;
    return -ENOSYS;
  }

  // // 重新按命名空间和名称查找，后续跨池和头写入统一使用该编号。
  m_snap_id = image_ctx.get_snap_id(m_snap_namespace, m_snap_name);
  // // 查不到目标时不能把当前版本当作快照写入。
  if (m_snap_id == CEPH_NOSNAP) {
    return -ENOENT;
  }

  bool is_unprotected;
  // // 这里只判断是否已完全解除保护，中间状态也会返回假。
  int r = image_ctx.is_snap_unprotected(m_snap_id, &is_unprotected);
  // // 快照信息缺失等查询错误直接交由起始阶段收尾。
  if (r < 0) {
    return r;
  }

  // // 已解除保护时返回无效参数，不重复扫描各池。
  if (is_unprotected) {
    lderr(cct) << "snapshot is already unprotected" << dendl;
    return -EINVAL;
  }

  librados::ObjectWriteOperation op;
  // // 先写中间状态，使旧式克隆登记后刷新父镜像时无法通过受保护检查。
  cls_client::set_protection_status(&op, m_snap_id,
                                    RBD_PROTECTION_STATUS_UNPROTECTING);

  // // 写入结果交给起始阶段回调，成功后才会枚举池。
  librados::AioCompletion *comp = this->create_callback_completion();
  // // 用元数据上下文更新镜像头，保持本地快照表只读。
  r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, comp, &op);
  ceph_assert(r == 0);
  // // 交还提交引用后退出，离开函数时释放镜像共享锁。
  comp->release();

  // TODO legacy code threw a notification post UNPROTECTING update -- required?
  // // 零只表示已提交，解除保护仍需扫描和第二次头更新。
  return 0;
}

} // namespace operation
} // namespace librbd

template class librbd::operation::SnapshotUnprotectRequest<librbd::ImageCtx>;
