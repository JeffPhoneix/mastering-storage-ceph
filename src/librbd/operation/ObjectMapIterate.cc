// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/ObjectMapIterate.h"
#include "common/dout.h"
#include "common/errno.h"
#include "osdc/Striper.h"
#include "librbd/AsyncObjectThrottle.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageWatcher.h"
#include "librbd/internal.h"
#include "librbd/ObjectMap.h"
#include "librbd/operation/ResizeRequest.h"
#include "librbd/object_map/InvalidateRequest.h"
#include "librbd/Utils.h"
#include <boost/lambda/bind.hpp>
#include <boost/lambda/construct.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ObjectMapIterateRequest: "

namespace librbd {
namespace operation {

namespace {

// 每个对象独立查询版本列表，再把推导出的状态交给差异策略。
template <typename I>
class C_VerifyObjectCallback : public C_AsyncObjectThrottle<I> {
public:
  // 固定目标快照和对象号，多个并发实例共享失效标记。
  C_VerifyObjectCallback(AsyncObjectThrottle<I> &throttle, I *image_ctx,
			 uint64_t snap_id, uint64_t object_no,
			 ObjectIterateWork<I> handle_mismatch,
			 std::atomic_flag *invalidate)
    : C_AsyncObjectThrottle<I>(throttle, *image_ctx),
    m_snap_id(snap_id), m_object_no(object_no),
    // 按镜像命名规则取得数据对象名。
    m_oid(image_ctx->get_object_name(m_object_no)),
    m_handle_mismatch(handle_mismatch),
    m_invalidate(invalidate)
  {
    // 复制数据池上下文，避免改动镜像正常读取使用的快照选择。
    m_io_ctx.dup(image_ctx->data_ctx);
    // 选择快照目录视图，以便列出对象的各个版本。
    m_io_ctx.snap_set_read(CEPH_SNAPDIR);
  }

  // 处理异步查询完成并回收本对象占用的资源。
  void complete(int r) override {
    I &image_ctx = this->m_image_ctx;
    // 先核对版本结果，必要时在归还槽位前登记差异。
    if (should_complete(r)) {
      ldout(image_ctx.cct, 20) << m_oid << " C_VerifyObjectCallback completed "
			       << dendl;
      // 关闭本对象专用的快照目录上下文。
      m_io_ctx.close();

      // 传给调度器的是外层原始返回值，局部子操作结果不会改写它。
      this->finish(r);
      // 调度器已收到完成通知，由当前回调自行销毁。
      delete this;
    }
  }

  // 每个槽位只提交一次版本列表读取。
  int send() override {
    send_list_snaps();
    // 零表示等待异步回调，调度器须保留槽位。
    return 0;
  }

private:
  // 独立设置为快照目录视图的数据池上下文。
  librados::IoCtx m_io_ctx;
  // 此次核验针对的快照编号，CEPH_NOSNAP 表示 HEAD。
  uint64_t m_snap_id;
  // 对象号也是对象映射中的下标。
  uint64_t m_object_no;
  // 读取版本列表所用的数据对象名称。
  std::string m_oid;
  // 检查或重建操作传入的差异策略。
  ObjectIterateWork<I> m_handle_mismatch;
  // 借用外层请求的标志，生命周期覆盖整个并发批次。
  std::atomic_flag *m_invalidate;

  // 保存对象版本序列及每个版本覆盖的快照集合。
  librados::snap_set_t m_snap_set;
  // 列举子操作的返回值，与外层异步读取状态分开。
  int m_snap_list_ret = 0;

  // 仅在查询结果可解释时推导对象状态。
  bool should_complete(int r) {
    I &image_ctx = this->m_image_ctx;
    CephContext *cct = image_ctx.cct;
    // 外层读取成功后才采用子操作状态，参数按值传入。
    if (r == 0) {
      r = m_snap_list_ret;
    }
    // 对象缺失可按空版本列表处理，其他错误跳过状态比较。
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << m_oid << " C_VerifyObjectCallback::should_complete: "
                 << "encountered an error: " << cpp_strerror(r) << dendl;
      return true;
    }

    ldout(cct, 20) << m_oid << " C_VerifyObjectCallback::should_complete: "
		   << " r="
                   << r << dendl;
    // 从版本区间推导期望值，再与当前映射项比较。
    return object_map_action(get_object_state());
  }

  // 向数据池异步读取该对象的克隆和快照信息。
  void send_list_snaps() {
    I &image_ctx = this->m_image_ctx;
    // 首发和补充派发都要求调度器持有所有权锁。
    ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
    ldout(image_ctx.cct, 5) << m_oid
			    << " C_VerifyObjectCallback::send_list_snaps"
                            << dendl;

    librados::ObjectReadOperation op;
    // 将版本列表和子操作状态分别写回当前上下文。
    op.list_snaps(&m_snap_set, &m_snap_list_ret);

    // 完成时回到本对象的 complete，查询缓冲区此时仍有效。
    librados::AioCompletion *comp = util::create_rados_callback(this);
    int r = m_io_ctx.aio_operate(m_oid, comp, &op, NULL);
    // 断言仅检查提交，释放本地句柄引用后仍要等待结果。
    ceph_assert(r == 0);
    comp->release();
  }

  // 通过目标快照所在的版本区间判断对象存在性和变化情况。
  uint8_t get_object_state() {
    I &image_ctx = this->m_image_ctx;
    // 共享锁保护下面使用的有效快照索引与特性位。
    std::shared_lock image_locker{image_ctx.image_lock};
    // 按版本顺序逐个求覆盖区间，命中或越过目标即停止。
    for (std::vector<librados::clone_info_t>::const_iterator r =
           m_snap_set.clones.begin(); r != m_snap_set.clones.end(); ++r) {
      librados::snap_t from_snap_id;
      librados::snap_t to_snap_id;
      // HEAD 覆盖对象快照序列之后的有效快照直到当前版本。
      if (r->cloneid == librados::SNAP_HEAD) {
        // 跳过序列之后已删除的快照，找到首个仍有效的编号。
        from_snap_id = next_valid_snap_id(m_snap_set.seq + 1);
        to_snap_id = librados::SNAP_HEAD;
      } else {
        // 历史克隆以首个仍有效的快照为起点，末个记录为闭区间上界。
        from_snap_id = next_valid_snap_id(r->snaps[0]);
        to_snap_id = r->snaps[r->snaps.size()-1];
      }

      // 该版本已早于目标，继续寻找较新的版本。
      if (to_snap_id < m_snap_id) {
        continue;
      // 目标落在下一区间之前的空隙，后续版本也不会覆盖它。
      } else if (m_snap_id < from_snap_id) {
        break;
      }

      // 开启快速差异且目标不是该版本首个有效快照时，前一快照共享相同数据。
      if ((image_ctx.features & RBD_FEATURE_FAST_DIFF) != 0 &&
          from_snap_id != m_snap_id) {
        return OBJECT_EXISTS_CLEAN;
      }
      // 首个有效快照或未启用快速差异时只标记存在。
      return OBJECT_EXISTS;
    }
    // 没有版本覆盖目标，映射应表示对象不存在。
    return OBJECT_NONEXISTENT;
  }

  // 查找不小于给定编号的第一个有效快照。
  uint64_t next_valid_snap_id(uint64_t snap_id) {
    I &image_ctx = this->m_image_ctx;
    // 调用方在整个版本遍历期间保持镜像读锁。
    ceph_assert(ceph_mutex_is_locked(image_ctx.image_lock));

    std::map<librados::snap_t, SnapInfo>::iterator it =
      // 使用有序索引跨过已删除的快照编号。
      image_ctx.snap_info.lower_bound(snap_id);
    // 没有更晚的快照时以 HEAD 作为边界。
    if (it == image_ctx.snap_info.end()) {
      return CEPH_NOSNAP;
    }
    return it->first;
  }

  // 比较查询结果与当前映射，把差异处理留给调用方。
  bool object_map_action(uint8_t new_state) {
    I &image_ctx = this->m_image_ctx;
    CephContext *cct = image_ctx.cct;
    // 重新共享获取 owner_lock，核实异步期间未脱离锁所有者路径。
    std::shared_lock owner_locker{image_ctx.owner_lock};

    // should have been canceled prior to releasing lock
    // 释放独占锁之前应已取消相关操作。
    ceph_assert(image_ctx.exclusive_lock == nullptr ||
                image_ctx.exclusive_lock->is_lock_owner());

    // 再持有镜像读锁，防止访问期间映射组件被替换。
    std::shared_lock image_locker{image_ctx.image_lock};
    ceph_assert(image_ctx.object_map != nullptr);

    // 读取当前对象号对应的映射项，后续写入仍可能并发改变它。
    uint8_t state = (*image_ctx.object_map)[m_object_no];
    ldout(cct, 10) << "C_VerifyObjectCallback::object_map_action"
		   << " object " << image_ctx.get_object_name(m_object_no)
		   << " state " << (int)state
		   << " new_state " << (int)new_state << dendl;

    // 一致的项不调用策略，也不改变共享标志。
    if (state != new_state) {
      int r = 0;

      ceph_assert(m_handle_mismatch);
      // 普通检查允许把缺失对象保守地记为存在，重建策略则会尝试修正映射。
      r = m_handle_mismatch(image_ctx, m_object_no, state, new_state);
      // 真值表示整个版本需要失效，不是单对象错误码。
      if (r) {
	lderr(cct) << "object map error: object "
		   << image_ctx.get_object_name(m_object_no)
		   << " marked as " << (int)state << ", but should be "
		   << (int)new_state << dendl;
	// 多个回调可并发置位，统一留到批次结束后处理。
	m_invalidate->test_and_set();
      // 策略返回假时仅记录差异，不清除其他回调的失效要求。
      } else {
	ldout(cct, 1) << "object map inconsistent: object "
		   << image_ctx.get_object_name(m_object_no)
		   << " marked as " << (int)state << ", but should be "
		   << (int)new_state << dendl;
      }
    }

    // 本对象到此结束，无需等待全局失效操作。
    return true;
  }
};

} // anonymous namespace

// 首先检查是否有可用于枚举版本的数据池。
template <typename I>
void ObjectMapIterateRequest<I>::send() {
  // 无有效数据上下文时异步报错，避免将不可读误判为空镜像。
  if (!m_image_ctx.data_ctx.is_valid()) {
    this->async_complete(-ENODEV);
    return;
  }

  // 有效时按所选镜像版本启动并发核验。
  send_verify_objects();
}

// 汇总扫描状态，必要时让失效操作接替完成职责。
template <typename I>
bool ObjectMapIterateRequest<I>::should_complete(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " should_complete: " << " r=" << r << dendl;

  // 数据池不可用时直接结束，跳过失效判断。
  if (r == -ENODEV) {
    lderr(cct) << "missing data pool" << dendl;
    return true;
  }

  // 先记录批次错误，是否还要失效由下方标志决定。
  if (r < 0) {
    lderr(cct) << "object map operation encountered an error: "
	       << cpp_strerror(r) << dendl;
  }

  // 共享持有所有权锁进入后续操作。
  std::shared_lock owner_lock{m_image_ctx.owner_lock};
  switch (m_state) {
  case STATE_VERIFY_OBJECTS:
    // 读取置位前的值，已有任一失效要求就优先发起失效操作。
    if (m_invalidate.test_and_set()) {
      send_invalidate_object_map();
      // 返回假保留请求，等待失效回调提供下一次结果。
      return false;
    // 无需失效且扫描成功即可完成。
    } else if (r == 0) {
      return true;
    }
    break;

  case STATE_INVALIDATE_OBJECT_MAP:
    // 失效阶段成功后不再重新扫描。
    if (r == 0) {
      return true;
    }
    break;

  default:
    // 未定义的阶段没有合法完成路径。
    ceph_abort();
    break;
  }

  // 没有移交给下一阶段的负值直接结束请求。
  if (r < 0) {
    return true;
  }

  return false;
}

// 固定本轮版本和遍历区间，避免各槽位各自选择快照。
template <typename I>
void ObjectMapIterateRequest<I>::send_verify_objects() {
  // 调度器首轮发出对象查询时依赖外层所有权锁。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  CephContext *cct = m_image_ctx.cct;

  uint64_t snap_id;
  uint64_t num_objects;
  {
    // 在同一镜像读锁下获取快照编号和对应大小。
    std::shared_lock l{m_image_ctx.image_lock};
    snap_id = m_image_ctx.snap_id;
    // 使用该版本的字节数按布局换算，不调用下方的调整队列辅助函数。
    num_objects = Striper::get_num_objects(m_image_ctx.layout,
                                           m_image_ctx.get_image_size(snap_id));
  }
  ldout(cct, 5) << this << " send_verify_objects" << dendl;

  // 在可能触发回调前登记当前阶段。
  m_state = STATE_VERIFY_OBJECTS;

  // 每个对象独享查询上下文，共享策略和失效标记。
  typename AsyncObjectThrottle<I>::ContextFactory context_factory(
    boost::lambda::bind(boost::lambda::new_ptr<C_VerifyObjectCallback<I> >(),
			boost::lambda::_1, &m_image_ctx, snap_id,
			boost::lambda::_2, m_handle_mismatch, &m_invalidate));
  // 扫描从零到对象数之前的所有下标，批次完成回到状态判断。
  AsyncObjectThrottle<I> *throttle = new AsyncObjectThrottle<I>(
    this, m_image_ctx, context_factory, this->create_callback_context(),
    &m_prog_ctx, 0, num_objects);
  // 以管理操作并发配置控制在途查询数。
  throttle->start_ops(
    m_image_ctx.config.template get_val<uint64_t>("rbd_concurrent_management_ops"));
}

// 该辅助函数可读取调整后的目标大小，当前派发路径没有调用它。
template <typename I>
uint64_t ObjectMapIterateRequest<I>::get_image_size() const {
  // 读取快照选择和调整队列时需要镜像锁。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  // 只有 HEAD 的大小可能受调整队列影响。
  if (m_image_ctx.snap_id == CEPH_NOSNAP) {
    // 存在调整请求时采用队首目标字节数。
    if (!m_image_ctx.resize_reqs.empty()) {
      return m_image_ctx.resize_reqs.front()->get_image_size();
    } else {
      // 没有待处理的调整时使用当前镜像大小。
      return m_image_ctx.size;
    }
  }
  // 历史版本按快照自身记录的大小计算。
  return  m_image_ctx.get_image_size(m_image_ctx.snap_id);
}

// 将各对象的失效要求合并成一次版本级请求。
template <typename I>
void ObjectMapIterateRequest<I>::send_invalidate_object_map() {
  CephContext *cct = m_image_ctx.cct;

  ldout(cct, 5) << this << " send_invalidate_object_map" << dendl;
  // 先切换状态，使下次回调不会再次检查原子标志。
  m_state = STATE_INVALIDATE_OBJECT_MAP;

  // 强制模式绕过子请求对 HEAD 所有权的限制，仍需满足观察者等条件。
  object_map::InvalidateRequest<I>*req =
    object_map::InvalidateRequest<I>::create(m_image_ctx, m_image_ctx.snap_id,
					     true,
					     this->create_callback_context());

  // 外层已持有 owner_lock，修改内存标志前再独占 image_lock。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  std::unique_lock image_locker{m_image_ctx.image_lock};
  // 子请求先检查并更新内存标志，按需异步写镜像头。
  req->send();
}

} // namespace operation
} // namespace librbd

template class librbd::operation::ObjectMapIterateRequest<librbd::ImageCtx>;
