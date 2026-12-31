// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/TrimRequest.h"
#include "librbd/AsyncObjectThrottle.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/internal.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/io/ObjectDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "common/ContextCompletion.h"
#include "common/dout.h"
#include "common/errno.h"
#include "osdc/Striper.h"

#include <boost/lambda/bind.hpp>
#include <boost/lambda/construct.hpp>
#include <boost/scope_exit.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::TrimRequest: "

namespace librbd {
namespace operation {

// // 对可能仍被子镜像快照引用的父数据，走支持写时复制的整对象丢弃路径。
template <typename I>
class C_CopyupObject : public C_AsyncObjectThrottle<I> {
public:
  // // 每个任务保存派发时的写入快照上下文及目标对象号。
  C_CopyupObject(AsyncObjectThrottle<I> &throttle, I *image_ctx,
                 IOContext io_context, uint64_t object_no)
    : C_AsyncObjectThrottle<I>(throttle, *image_ctx), m_io_context(io_context),
      m_object_no(object_no)
  {
  }

  // // 把整对象交给分派层，由下层判断实际是否需要复制父数据。
  int send() override {
    I &image_ctx = this->m_image_ctx;
    // // 限流器派发时持有所有权锁，稳定独占锁指针。
    ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
    // // 启用独占锁时，清理只能由当前持有者发起。
    ceph_assert(image_ctx.exclusive_lock == nullptr ||
                image_ctx.exclusive_lock->is_lock_owner());

    std::string oid = image_ctx.get_object_name(m_object_no);
    ldout(image_ctx.cct, 10) << "removing (with copyup) " << oid << dendl;

    // // 从首层分派覆盖整个对象的丢弃，映射由外层成批更新，完成时回调本任务。
    auto object_dispatch_spec = io::ObjectDispatchSpec::create_discard(
      &image_ctx, io::OBJECT_DISPATCH_LAYER_NONE, m_object_no, 0,
      image_ctx.layout.object_size, m_io_context,
      io::OBJECT_DISCARD_FLAG_DISABLE_OBJECT_MAP_UPDATE, 0, {}, this);
    // // 异步发送后保留在途名额，由丢弃结果驱动下一次派发。
    object_dispatch_spec->send();
    return 0;
  }
private:
  // // 保存本批共用的数据池和写入快照信息。
  IOContext m_io_context;
  // // 需要通过丢弃处理的对象编号，按条带布局计算。
  uint64_t m_object_no;
};

// // 对无需保留父数据的整对象直接向数据池提交删除。
template <typename I>
class C_RemoveObject : public C_AsyncObjectThrottle<I> {
public:
  // // 以限流器分配的对象编号定位本次删除目标。
  C_RemoveObject(AsyncObjectThrottle<I> &throttle, I *image_ctx,
                 uint64_t object_no)
    : C_AsyncObjectThrottle<I>(throttle, *image_ctx), m_object_no(object_no)
  {
  }

  // // 可确认不存在时同步跳过，否则等异步删除返回。
  int send() override {
    I &image_ctx = this->m_image_ctx;
    // // 调度方须持有所有权锁，防止派发时切换独占锁实例。
    ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
    // // 若配置了独占锁，此时应仍由本客户端持有。
    ceph_assert(image_ctx.exclusive_lock == nullptr ||
                image_ctx.exclusive_lock->is_lock_owner());

    {
      // // 共享访问镜像的映射指针，检查结束后释放锁再发删除。
      std::shared_lock image_locker{image_ctx.image_lock};
      // // 只有映射能排除对象存在时才跳过，返回正值无需等待回调。
      if (image_ctx.object_map != nullptr &&
          !image_ctx.object_map->object_may_exist(m_object_no)) {
        return 1;
      }
    }

    // // 按镜像的对象命名格式将编号转换为数据池对象名。
    std::string oid = image_ctx.get_object_name(m_object_no);
    ldout(image_ctx.cct, 10) << "removing " << oid << dendl;

    // // 删除完成后由限流器汇总结果，异步返回对象不存在可忽略。
    librados::AioCompletion *rados_completion =
      util::create_rados_callback(this);
    // // 直接按对象名删除，绕过前一批使用的丢弃分派。
    int r = image_ctx.data_ctx.aio_remove(oid, rados_completion);
    // // 提交成功后释放本地完成对象引用，返回零保留异步任务。
    ceph_assert(r == 0);
    rados_completion->release();
    return 0;
  }

private:
  // // 直接删除区内的对象序号，区别于镜像字节偏移。
  uint64_t m_object_no;
};

// // 根据条带周期把旧镜像尾部分成保留周期内的字节段和后续整对象。
template <typename I>
TrimRequest<I>::TrimRequest(I &image_ctx, Context *on_finish,
                            uint64_t original_size, uint64_t new_size,
                            ProgressContext &prog_ctx)
  : AsyncRequest<I>(image_ctx, on_finish), m_new_size(new_size),
    m_prog_ctx(prog_ctx)
{
  // // 一个完整周期覆盖条带数乘以对象大小的字节数。
  uint64_t period = image_ctx.get_stripe_period();
  // // 向上取整，含有任一保留字节的周期都不能整批删除。
  uint64_t new_num_periods = ((m_new_size + period - 1) / period);
  // // 边界丢弃最多延伸到旧末尾，避免清理原来就不在镜像内的区间。
  m_delete_off = std::min(new_num_periods * period, original_size);
  // first object we can delete free and clear
  // // 每个周期占一组对象，跳过保留周期即可得到首个整删对象号。
  m_delete_start = new_num_periods * image_ctx.get_stripe_count();
  // // 保存原始起点，后续划走复制区间也不缩小映射更新范围。
  m_delete_start_min = m_delete_start;
  // // 旧末尾可能只覆盖部分条带，用实际布局计算排他上界。
  m_num_objects = Striper::get_num_objects(image_ctx.layout, original_size);

  CephContext *cct = image_ctx.cct;
  ldout(cct, 10) << this << " trim image " << original_size << " -> "
		 << m_new_size << " periods " << new_num_periods
                 << " discard to offset " << m_delete_off
                 << " delete objects " << m_delete_start
                 << " to " << m_num_objects << dendl;
}

// // 消费上一批的结果，成功时推进，失败时将原错误直接交回调用方。
template <typename I>
bool TrimRequest<I>::should_complete(int r)
{
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " should_complete: r=" << r << dendl;
  // // 取消会使限流器停止派发，已发任务汇合后向上返回中断。
  if (r == -ERESTART) {
    ldout(cct, 5) << "trim operation interrupted" << dendl;
    return true;
  // // 任一阶段失败都停止后续清理，此处不撤销已完成的删除。
  } else if (r < 0) {
    lderr(cct) << "trim encountered an error: " << cpp_strerror(r) << dendl;
    return true;
  }

  // // 异步回调重新共享持有所有权锁，保护下一阶段的派发。
  std::shared_lock owner_lock{image_ctx.owner_lock};
  switch (m_state) {
  case STATE_PRE_TRIM:
    ldout(cct, 5) << " PRE_TRIM" << dendl;
    // // 待删除标记已处理，先区分哪些对象可能需要为快照复制数据。
    send_copyup_objects();
    break;

  case STATE_COPYUP_OBJECTS:
    ldout(cct, 5) << " COPYUP_OBJECTS" << dendl;
    // // 前一批已覆盖父重叠区，只删除余下的整对象。
    send_remove_objects();
    break;

  case STATE_REMOVE_OBJECTS:
    ldout(cct, 5) << " REMOVE_OBJECTS" << dendl;
    // // 整对象操作都结束后才确认映射中的不存在状态。
    send_post_trim();
    break;

  case STATE_POST_TRIM:
    ldout(cct, 5) << " POST_TRIM" << dendl;
    // // 映射更新完成后，继续清理不属于整删区间的尾部字节。
    send_clean_boundary();
    break;

  case STATE_CLEAN_BOUNDARY:
    ldout(cct, 5) << "CLEAN_BOUNDARY" << dendl;
    // // 边界子请求已汇合，排入独立的最终完成回调。
    send_finish(0);
    break;

  case STATE_FINISHED:
    ldout(cct, 5) << "FINISHED" << dendl;
    // // 允许基类移出异步请求列表并通知缩容或删除请求。
    return true;

  default:
    lderr(cct) << "invalid state: " << m_state << dendl;
    // // 未知阶段无法确定已清理范围，禁止继续派发。
    ceph_abort();
    break;
  }
  // // 下一步已接管完成责任，当前回调不能销毁请求。
  return false;
}

// // 缩容传入目标大小，删除镜像则以零为目标启动同一流程。
template <typename I>
void TrimRequest<I>::send() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // // 数据池不可用时先报设备缺失，避免提前改动映射。
  if (!image_ctx.data_ctx.is_valid()) {
    lderr(cct) << "missing data pool" << dendl;
    // // 将失败也排入工作队列，避免在调用方持锁时直接通知。
    send_finish(-ENODEV);
    return;
  }

  // // 先决定整对象是否需要预标记，再动数据。
  send_pre_trim();
}

// // 将整删范围内符合条件的映射项置为待删除。
template<typename I>
void TrimRequest<I>::send_pre_trim() {
  I &image_ctx = this->m_image_ctx;
  // // 调用方持有所有权锁，访问对象映射时再嵌套镜像锁。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  // // 起点已越过最后一个实际对象时，仍可能有周期内的尾部要丢弃。
  if (m_delete_start >= m_num_objects) {
    send_clean_boundary();
    return;
  }

  {
    // // 共享锁保护映射指针直至更新提交，异步等待不持有这把锁。
    std::shared_lock image_locker{image_ctx.image_lock};
    // // 没有对象映射时直接按数据范围清理。
    if (image_ctx.object_map != nullptr) {
      ldout(image_ctx.cct, 5) << this << " send_pre_trim: "
                              << " delete_start_min=" << m_delete_start_min
                              << " num_objects=" << m_num_objects << dendl;
      // // 在提交前设置阶段，让更新回调从复制判定继续。
      m_state = STATE_PRE_TRIM;

      // // 修改当前版本的对象映射要求独占锁所有权。
      ceph_assert(image_ctx.exclusive_lock->is_lock_owner());

      // // 对原始整删区间按已存在条件改为待删除，返回真才有回调接管。
      if (image_ctx.object_map->template aio_update<AsyncRequest<I> >(
            CEPH_NOSNAP, m_delete_start_min, m_num_objects, OBJECT_PENDING,
            OBJECT_EXISTS, {}, false, this)) {
        return;
      }
    }
  }

  // // 映射未启用或没有需要更新的项时，离开锁区直接推进。
  send_copyup_objects();
}

// // 找出整删区与父镜像重叠的部分，已有快照时交给丢弃路径。
template<typename I>
void TrimRequest<I>::send_copyup_objects() {
  I &image_ctx = this->m_image_ctx;
  // // 本批计算和启动都在调用方的所有权锁范围内。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  IOContext io_context;
  bool has_snapshots;
  uint64_t copyup_end;
  {
    // // 一起读取写入上下文、快照列表和父重叠，避免混用两次刷新结果。
    std::shared_lock image_locker{image_ctx.image_lock};

    // // 为本批丢弃保留同一份写入快照上下文。
    io_context = image_ctx.get_data_io_context();
    // // 只有存在本地快照时才需要考虑保存旧的父数据。
    has_snapshots = !image_ctx.snaps.empty();

    // // 加密头占用镜像起始对象，数据区对象号需加上这段偏移。
    uint64_t crypto_header_objects = Striper::get_num_objects(
        image_ctx.layout,
        image_ctx.get_area_size(io::ImageArea::CRYPTO_HEADER));

    uint64_t raw_overlap;
    // // 查询当前版本的原始父重叠字节数，包含区域换算前的偏移。
    int r = image_ctx.get_parent_overlap(CEPH_NOSNAP, &raw_overlap);
    ceph_assert(r == 0);
    // // 按普通写入规则换算区域，并限制在已打开父镜像的对应区域内。
    auto overlap = image_ctx.reduce_parent_overlap(raw_overlap, false);
    // // 重叠若只落在加密头，数据区需要复制的对象数为零。
    uint64_t data_overlap_objects = Striper::get_num_objects(
        image_ctx.layout,
        (overlap.second == io::ImageArea::DATA ? overlap.first : 0));

    // copyup is only required for portion of image that overlaps parent
    // // 整删范围应位于加密头之后，不能把头对象当数据复制。
    ceph_assert(m_delete_start >= crypto_header_objects);
    // // 转回镜像对象编号，得到父重叠区的排他上界。
    copyup_end = crypto_header_objects + data_overlap_objects;
  }

  // TODO: protect against concurrent shrink and snap create?
  // skip to remove if no copyup is required.
  // // 重叠没有进入整删区或镜像没有快照，任一条件都足以跳过复制批次。
  if (copyup_end <= m_delete_start || !has_snapshots) {
    // // 此时直接删除仍从原始起点开始。
    send_remove_objects();
    return;
  }

  // // 先保存本批起点，再把下一批直接删除的起点移到重叠区之后。
  uint64_t copyup_start = m_delete_start;
  m_delete_start = copyup_end;

  ldout(image_ctx.cct, 5) << this << " send_copyup_objects: "
                          << " start object=" << copyup_start << ", "
                          << " end object=" << copyup_end << dendl;
  // // 本批回调成功时转入直接删除阶段。
  m_state = STATE_COPYUP_OBJECTS;

  // // 整批共享一个完成入口，单个丢弃成功不会提前推进。
  Context *ctx = this->create_callback_context();
  // // 工厂绑定写入上下文，按限流器提供的编号构造丢弃任务。
  typename AsyncObjectThrottle<I>::ContextFactory context_factory(
    boost::lambda::bind(boost::lambda::new_ptr<C_CopyupObject<I> >(),
      boost::lambda::_1, &image_ctx, io_context, boost::lambda::_2));
  // // 在左闭右开的重叠区间内派发，关联外层取消标记和进度接口。
  AsyncObjectThrottle<I> *throttle = new AsyncObjectThrottle<I>(
    this, image_ctx, context_factory, ctx, &m_prog_ctx, copyup_start,
    copyup_end);
  // // 并发上限来自镜像配置，在途任务结束后再补发。
  throttle->start_ops(
    image_ctx.config.template get_val<uint64_t>("rbd_concurrent_management_ops"));
}

// // 删除未被复制批次覆盖的整对象，允许剩余区间为空。
template <typename I>
void TrimRequest<I>::send_remove_objects() {
  I &image_ctx = this->m_image_ctx;
  // // 直接删除任务会在所有权锁下复核独占锁归属。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  ldout(image_ctx.cct, 5) << this << " send_remove_objects: "
			    << " delete_start=" << m_delete_start
			    << " num_objects=" << m_num_objects << dendl;
  // // 即使没有剩余对象，汇总回调也要进入映射后更新。
  m_state = STATE_REMOVE_OBJECTS;

  // // 由整批完成回调传递首个未忽略的错误。
  Context *ctx = this->create_callback_context();
  // // 每次只为当前待发编号构造一个删除任务。
  typename AsyncObjectThrottle<I>::ContextFactory context_factory(
    boost::lambda::bind(boost::lambda::new_ptr<C_RemoveObject<I> >(),
      boost::lambda::_1, &image_ctx, boost::lambda::_2));
  // // 从可移动起点删到旧对象总数之前，取消时停止补发并等在途任务结束。
  AsyncObjectThrottle<I> *throttle = new AsyncObjectThrottle<I>(
    this, image_ctx, context_factory, ctx, &m_prog_ctx, m_delete_start,
    m_num_objects);
  // // 按管理并发度启动，空批次经工作队列完成以避免重入。
  throttle->start_ops(
    image_ctx.config.template get_val<uint64_t>("rbd_concurrent_management_ops"));
}

// // 两批整对象清理成功后，将仍待删除的映射项改为不存在。
template<typename I>
void TrimRequest<I>::send_post_trim() {
  I &image_ctx = this->m_image_ctx;
  // // 继续按所有权锁在外、镜像锁在内的顺序访问映射。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  {
    // // 重新读取当前映射指针，不跨异步删除保存旧指针。
    std::shared_lock image_locker{image_ctx.image_lock};
    // // 无映射时无需确认状态，直接处理边界。
    if (image_ctx.object_map != nullptr) {
      ldout(image_ctx.cct, 5) << this << " send_post_trim:"
                              << " delete_start_min=" << m_delete_start_min
                              << " num_objects=" << m_num_objects << dendl;
      // // 异步确认完成后再由状态机派发边界请求。
      m_state = STATE_POST_TRIM;

      // // 写入当前版本映射前确认仍是独占锁持有者。
      ceph_assert(image_ctx.exclusive_lock->is_lock_owner());

      // // 从固定起点覆盖两批对象，只转换仍处于待删除状态的项。
      if (image_ctx.object_map->template aio_update<AsyncRequest<I> >(
            CEPH_NOSNAP, m_delete_start_min, m_num_objects, OBJECT_NONEXISTENT,
            OBJECT_PENDING, {}, false, this)) {
        // // 已提交更新，由回调继续，避免重复清理边界。
        return;
      }
    }
  }

  // // 无需发出更新时，离开镜像共享锁再执行丢弃。
  send_clean_boundary();
}

// // 按条带布局清理保留周期内超出目标大小的字节。
template <typename I>
void TrimRequest<I>::send_clean_boundary() {
  I &image_ctx = this->m_image_ctx;
  // // 所有权锁覆盖边界请求的构造和发送。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
  CephContext *cct = image_ctx.cct;
  // // 新末尾已对齐或无剩余字节时，不构造零长度丢弃。
  if (m_delete_off <= m_new_size) {
    send_finish(0);
    return;
  }

  // should have been canceled prior to releasing lock
  // // 启用独占锁时应在失锁前取消清理，此处要求仍持锁。
  ceph_assert(image_ctx.exclusive_lock == nullptr ||
              image_ctx.exclusive_lock->is_lock_owner());
  // // 半开区间从新末尾起，到周期边界或旧末尾为止。
  uint64_t delete_len = m_delete_off - m_new_size;
  ldout(image_ctx.cct, 5) << this << " send_clean_boundary: "
			    << " delete_off=" << m_delete_off
			    << " length=" << delete_len << dendl;
  // // 等待所有边界对象完成后才能转入最终回调。
  m_state = STATE_CLEAN_BOUNDARY;

  IOContext io_context;
  {
    // // 重新在镜像锁下取得本次边界写入所用的快照上下文。
    std::shared_lock image_locker{image_ctx.image_lock};
    io_context = image_ctx.get_data_io_context();
  }

  // discard the weird boundary
  std::vector<ObjectExtent> extents;
  // // 将连续镜像字节区间拆为各对象内的偏移和长度。
  Striper::file_to_extents(cct, image_ctx.format_string,
			   &image_ctx.layout, m_new_size, delete_len, 0,
                           extents);

  // // 汇合时忽略对象缺失，其他首个错误经工作队列送回状态机。
  ContextCompletion *completion =
    new ContextCompletion(this->create_async_callback_context(), true);
  // // 同一个条带周期可能涉及多个对象，每段独立发出丢弃。
  for (auto& extent : extents) {
    ldout(cct, 20) << " ex " << extent << dendl;
    // // 先登记在途计数，防止快速完成的请求漏记。
    Context *req_comp = new C_ContextCompletion(*completion);

    // // 从对象头开始说明没有需保留的前缀，可扩大为整对象删除。
    if (extent.offset == 0) {
      // treat as a full object delete on the boundary
      extent.length = image_ctx.layout.object_size;
    }

    // // 其余对象保留起始偏移之前的数据，边界操作允许下层自行更新映射。
    auto object_dispatch_spec = io::ObjectDispatchSpec::create_discard(
      &image_ctx, io::OBJECT_DISPATCH_LAYER_NONE, extent.objectno, extent.offset,
      extent.length, io_context, 0, 0, {}, req_comp);
    // // 分派完成后由各自的计数回调归还名额。
    object_dispatch_spec->send();
  }
  // // 封闭登记窗口，此后在途数归零才触发汇总并释放汇合对象。
  completion->finish_adding_requests();
}

// // 统一排队完成，让异步请求基类负责通知调用方和销毁请求。
template <typename I>
void TrimRequest<I>::send_finish(int r) {
  // // 排队前先设终态，成功回调不会再次进入边界清理。
  m_state = STATE_FINISHED;
  // // 保留传入结果，工作队列回调再执行完成判断。
  this->async_complete(r);
}

} // namespace operation
} // namespace librbd

template class librbd::operation::TrimRequest<librbd::ImageCtx>;
