// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/cache/ObjectCacherObjectDispatch.h"
#include "include/neorados/RADOS.hpp"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "librbd/ImageCtx.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/cache/ObjectCacherWriteback.h"
#include "librbd/io/ObjectDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Types.h"
#include "librbd/io/Utils.h"
#include "osd/osd_types.h"
#include "osdc/WritebackHandler.h"
#include <vector>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::ObjectCacherObjectDispatch: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace cache {

using librbd::util::data_object_name;

namespace {

// 收集需要按对象字节范围清理或刷出的区间。
typedef std::vector<ObjectExtent> ObjectExtents;

} // anonymous namespace

// 刷新回调在缓存锁内决定是否强制清除以及最终返回值。
template <typename I>
struct ObjectCacherObjectDispatch<I>::C_InvalidateCache : public Context {
  // 借用分派实例定位同一把锁和对象集合。
  ObjectCacherObjectDispatch* dispatcher;
  // 关闭时允许普通错误触发强制清除，常规失效时保留未刷数据。
  bool purge_on_error;
  // 接收按剩余字节修正后的结果。
  Context *on_finish;

  // 保存这次清理的错误策略，供异步刷新完成后使用。
  C_InvalidateCache(ObjectCacherObjectDispatch* dispatcher,
                    bool purge_on_error, Context *on_finish)
    : dispatcher(dispatcher), purge_on_error(purge_on_error),
      on_finish(on_finish) {
  }

  // 再次释放刷新后变干净的对象并检查残留。
  void finish(int r) override {
    // 刷新完成与新缓存操作必须串行，直到检查完剩余字节。
    ceph_assert(ceph_mutex_is_locked(dispatcher->m_cache_lock));
    auto cct = dispatcher->m_image_ctx->cct;

    // 客户端已被列入阻止名单时，即使常规失效也强制清除。
    if (r == -EBLOCKLISTED) {
      lderr(cct) << "blocklisted during flush (purging)" << dendl;
      // 放弃该集合的缓存状态，包括未成功刷出的部分。
      dispatcher->m_object_cacher->purge_set(dispatcher->m_object_set);
    // 关闭路径遇到其他负错误也允许放弃残留数据。
    } else if (r < 0 && purge_on_error) {
      lderr(cct) << "failed to invalidate cache (purging): "
                 << cpp_strerror(r) << dendl;
      // 清除无法继续回写的缓存项，随后仍检查是否全部释放。
      dispatcher->m_object_cacher->purge_set(dispatcher->m_object_set);
    // 普通失效保留报错现场，继续尝试释放干净部分。
    } else if (r != 0) {
      lderr(cct) << "failed to invalidate cache: " << cpp_strerror(r) << dendl;
    }

    // 返回值是未能释放的字节数。
    auto unclean = dispatcher->m_object_cacher->release_set(
      dispatcher->m_object_set);
    // 没有残留时按失效成功返回，即使先前刷新报错。
    if (unclean == 0) {
      r = 0;
    } else {
      lderr(cct) << "could not release all objects from cache: "
                 << unclean << " bytes remain" << dendl;
      // 仍有残留时优先保留原错误，刷新成功才改报忙。
      if (r == 0) {
        r = -EBUSY;
      }
    }

    // 交给外层异步包装，避免在这里直接停缓存。
    on_finish->complete(r);
  }
};

// 固定镜像级策略，并为该实例创建独立缓存锁。
template <typename I>
ObjectCacherObjectDispatch<I>::ObjectCacherObjectDispatch(
    I* image_ctx, size_t max_dirty, bool writethrough_until_flush)
  : m_image_ctx(image_ctx), m_max_dirty(max_dirty),
    m_writethrough_until_flush(writethrough_until_flush),
    m_cache_lock(ceph::make_mutex(util::unique_lock_name(
      "librbd::cache::ObjectCacherObjectDispatch::cache_lock", this))) {
  // 创建对象集合需要有效的数据池上下文。
  ceph_assert(m_image_ctx->data_ctx.is_valid());
}

// 在关闭流程停止后台工作后拆除相互依赖的成员。
template <typename I>
ObjectCacherObjectDispatch<I>::~ObjectCacherObjectDispatch() {
  // 先释放可能引用集合和回写器的缓存主体。
  delete m_object_cacher;
  delete m_object_set;

  // 缓存不再发出补读或写回后才能释放处理器。
  delete m_writeback_handler;
}

// 配置并启动对象缓存，最后向对象分派器开放。
template <typename I>
void ObjectCacherObjectDispatch<I>::init() {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 持锁建立集合与回写器，后台线程启动后也受此锁约束。
  m_cache_lock.lock();
  ldout(cct, 5) << "enabling caching..." << dendl;
  // 将同一把锁交给回写器，使完成通知能安全更新缓存状态。
  m_writeback_handler = new ObjectCacherWriteback(m_image_ctx, m_cache_lock);

  // 默认直接使用配置的脏字节上限。
  auto init_max_dirty = m_max_dirty;
  // 要求首次刷新前直写时暂时关闭脏数据积累。
  if (m_writethrough_until_flush) {
    init_max_dirty = 0;
  }

  // 读取缓存总容量，单位为字节。
  auto cache_size =
    m_image_ctx->config.template get_val<Option::size_t>("rbd_cache_size");
  // 后台回写使用的目标脏字节数与上限分开配置。
  auto target_dirty =
    m_image_ctx->config.template get_val<Option::size_t>("rbd_cache_target_dirty");
  // 脏数据的最长缓存时间以秒计。
  auto max_dirty_age =
    m_image_ctx->config.template get_val<double>("rbd_cache_max_dirty_age");
  // 决定写入受限时是否在当前路径等待空间。
  auto block_writes_upfront =
    m_image_ctx->config.template get_val<bool>("rbd_cache_block_writes_upfront");
  // 对象数量限制独立于字节容量，零值由下方估算。
  auto max_dirty_object =
    m_image_ctx->config.template get_val<uint64_t>("rbd_cache_max_dirty_object");

  ldout(cct, 5) << "Initial cache settings:"
                << " size=" << cache_size
                << " num_objects=" << 10
                << " max_dirty=" << init_max_dirty
                << " target_dirty=" << target_dirty
                << " max_dirty_age=" << max_dirty_age << dendl;

  // 先用临时对象数创建缓存，并传入实际生效的直写或回写参数。
  m_object_cacher = new ObjectCacher(cct, m_image_ctx->perfcounter->get_name(),
                                     *m_writeback_handler, m_cache_lock,
                                     nullptr, nullptr, cache_size,
                                     10,  /* reset this in init */
                                     init_max_dirty, target_dirty,
                                     max_dirty_age, block_writes_upfront);

  // size object cache appropriately
  // 未显式指定时按缓存容量的百分之一估算对象元数据可容纳的数量。
  if (max_dirty_object == 0) {
    // 将估算结果限制在十到两千个对象之间。
    max_dirty_object = std::min<uint64_t>(
      2000, std::max<uint64_t>(10, cache_size / 100 /
                                 sizeof(ObjectCacher::Object)));
  }
  ldout(cct, 5) << " cache bytes " << cache_size
                << " -> about " << max_dirty_object << " objects" << dendl;
  // 用确定的对象数替换构造时的临时值。
  m_object_cacher->set_max_objects(max_dirty_object);

  // 以数据池编号建立本镜像专用集合。
  m_object_set = new ObjectCacher::ObjectSet(nullptr,
                                             m_image_ctx->data_ctx.get_id(), 0);
  // 集合就绪后启动后台回写工作。
  m_object_cacher->start();
  // 注册到外部分派器前释放内部缓存锁。
  m_cache_lock.unlock();

  // add ourself to the IO object dispatcher chain
  // 即使当前暂时直写，只要以后能缓存脏数据就要考虑提前应答。
  if (m_max_dirty > 0) {
    // 防止应答后调用方复用仍被缓存引用的写缓冲区。
    m_image_ctx->disable_zero_copy = true;
  }
  // 此后对象请求可以进入本层。
  m_image_ctx->io_object_dispatcher->register_dispatch(this);
}

// 反向组装关闭回调，使实际执行顺序为刷新、失效、停止、通知。
template <typename I>
void ObjectCacherObjectDispatch<I>::shut_down(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // chain shut down in reverse order

  // shut down the cache
  // 把停止操作放到失效检查之后。
  on_finish = new LambdaContext([this, on_finish](int r) {
      // 等后台工作停止再允许上层拆除实例。
      m_object_cacher->stop();
      // 传回失效回调最终判定的状态。
      on_finish->complete(r);
    });

  // ensure we aren't holding the cache lock post-flush
  // 将停止操作移出持有缓存锁的回调栈。
  on_finish = util::create_async_context_callback(*m_image_ctx, on_finish);

  // invalidate any remaining cache entries
  // 关闭时允许刷新失败后强制清理。
  on_finish = new C_InvalidateCache(this, true, on_finish);

  // flush all pending writeback state
  // 在同一临界区内释放干净项并发起余下的回写。
  std::lock_guard locker{m_cache_lock};
  // 先缩小需要保留到刷新结束的集合。
  m_object_cacher->release_set(m_object_set);
  // 无待写数据时也经同一完成链收尾。
  m_object_cacher->flush_set(m_object_set, on_finish);
}

// 把对象内离散读区间映射到缓存使用的连续输出空间。
template <typename I>
bool ObjectCacherObjectDispatch<I>::read(
    uint64_t object_no, io::ReadExtents* extents, IOContext io_context,
    int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
    uint64_t* version, int* object_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  // IO chained in reverse order
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "object_no=" << object_no << " " << *extents << dendl;

  // 没有区间时无法选择输出缓冲区，交给后续层。
  if (extents->size() == 0) {
    ldout(cct, 20) << "no extents to read" << dendl;
    return false;
  }

  // 要求返回对象版本时缓存不能满足，区间个数另行判断。
  if (version != nullptr) {
    // we currently don't cache read versions
    // and don't support reading more than one extent
    return false;
  }

  // ensure we aren't holding the cache lock post-read
  // 把上层完成动作排到当前缓存回调栈之外。
  on_dispatched = util::create_async_context_callback(*m_image_ctx,
                                                      on_dispatched);

  // embed the RBD-internal read flags in the generic RADOS op_flags and
  // 此处左移二十四位再与低十六位内的掩码相交，移入的读标志不会保留。
  op_flags = ((op_flags & ~ObjectCacherWriteback::READ_FLAGS_MASK) |
              ((read_flags << ObjectCacherWriteback::READ_FLAGS_SHIFT) &
               ObjectCacherWriteback::READ_FLAGS_MASK));

  ceph::bufferlist* bl;
  // 多段读先收集连续数据，再由回调逐段拆回。
  if (extents->size() > 1) {
    // 合并回调会校验总长度，过短或有剩余都报输入输出错误。
    auto req = new io::ReadResult::C_ObjectReadMergedExtents(
            cct, extents, on_dispatched);
    // 先拆分结果，再通知分派器。
    on_dispatched = req;
    // 缓存把数据写到回调持有的临时列表。
    bl = &req->bl;
  } else {
    // 单段直接使用请求自身的列表，省去拆分。
    bl = &extents->front().bl;
  }

  // 在镜像共享锁内准备读描述，随后释放以免与缓存锁嵌套。
  m_image_ctx->image_lock.lock_shared();
  // 使用请求携带的读快照，区分不同版本的数据。
  auto rd = m_object_cacher->prepare_read(
    io_context->get_read_snap(), bl, op_flags);
  m_image_ctx->image_lock.unlock_shared();

  // 累计的是结果列表内的字节偏移，从零开始。
  uint64_t off = 0;
  // 按请求顺序为同一对象的每段建立独立映射。
  for (auto& read_extent: *extents) {
    // 对象内偏移可以不连续，不能用结果偏移代替。
    ObjectExtent extent(data_object_name(m_image_ctx, object_no), object_no,
                        read_extent.offset, read_extent.length, 0);
    // 将缓存查找限定到镜像数据池。
    extent.oloc.pool = m_image_ctx->data_ctx.get_id();
    // 每段输出紧接前一段，不保留对象地址之间的空洞。
    extent.buffer_extents.push_back({off, read_extent.length});
    // 把带缓冲区映射的区间交给缓存读描述。
    rd->extents.push_back(extent);
    // 下一段从本段末尾开始填充。
    off += read_extent.length;
  }

  ZTracer::Trace trace(parent_trace);
  // 接管原读，缺失部分由回写器另行向下读取。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;

  // 串行化缓存命中判断与缺失读登记。
  m_cache_lock.lock();
  // 返回零表示缓存接管后续回调，非零由本层通知。
  int r = m_object_cacher->readx(rd, m_object_set, on_dispatched, &trace);
  // 同步结果也在解锁后转交，避免重入缓存。
  m_cache_lock.unlock();
  // 命中字节数或即时错误都要显式完成一次。
  if (r != 0) {
    // 多段请求先经过拆分回调，单段直接进入异步通知。
    on_dispatched->complete(r);
  }
  return true;
}

// 在下层丢弃前后分别处理旧回写与并发预读。
template <typename I>
bool ObjectCacherObjectDispatch<I>::discard(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    IOContext io_context, int discard_flags,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "object_no=" << object_no << " " << object_off << "~"
                 << object_len << dendl;

  ObjectExtents object_extents;
  // 只影响目标对象上指定的字节范围。
  object_extents.emplace_back(data_object_name(m_image_ctx, object_no),
                              object_no, object_off, object_len, 0);

  // discard the cache state after changes are committed to disk (and to
  // prevent races w/ readahead)
  // 保留原最终回调，与允许继续下发的回调分开。
  auto ctx = *on_finish;
  // 按值保存范围，直到下层丢弃结束。
  *on_finish = new LambdaContext(
    [this, object_extents, ctx](int r) {
      // 与可能重新填入该区间的预读串行。
      m_cache_lock.lock();
      // 无论下层成功或失败都再次清除这段缓存。
      m_object_cacher->discard_set(m_object_set, object_extents);
      m_cache_lock.unlock();

      // 解锁后把原始结果交还上层。
      ctx->complete(r);
    });

  // ensure we aren't holding the cache lock post-write
  // 回写等待可能在锁内结束，异步恢复后续分派。
  on_dispatched = util::create_async_context_callback(*m_image_ctx,
                                                      on_dispatched);

  // 本层只安排顺序，实际丢弃仍需下发。
  *dispatch_result = io::DISPATCH_RESULT_CONTINUE;

  // ensure any in-flight writeback is complete before advancing
  // the discard request
  // 在缓存锁下查找相交数据并登记等待者。
  std::lock_guard locker{m_cache_lock};
  // 移除目标范围的缓存状态，待在途回写结束后放行。
  m_object_cacher->discard_writeback(m_object_set, object_extents,
                                     on_dispatched);
  return true;
}

// 按写入条件选择缓存接管或清理后透传。
template <typename I>
bool ObjectCacherObjectDispatch<I>::write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
    IOContext io_context, int op_flags, int write_flags,
    std::optional<uint64_t> assert_version,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "object_no=" << object_no << " " << object_off << "~"
                 << data.length() << dendl;

  // ensure we aren't holding the cache lock post-write
  // 两条路径都可能在缓存锁内通知，先包装继续分派的回调。
  on_dispatched = util::create_async_context_callback(*m_image_ctx,
                                                      on_dispatched);

  // cache layer does not handle version checking
  // 版本断言和独占创建必须由能判断对象状态的下层执行。
  if (assert_version.has_value() ||
      (write_flags & io::OBJECT_WRITE_FLAG_CREATE_EXCLUSIVE) != 0) {
    ObjectExtents object_extents;
    // 按本次写入的实际字节数确定清理范围。
    object_extents.emplace_back(data_object_name(m_image_ctx, object_no),
                                object_no, object_off, data.length(), 0);

    // 保留原请求及其条件供下层检查。
    *dispatch_result = io::DISPATCH_RESULT_CONTINUE;

    // ensure any in-flight writeback is complete before advancing
    // the write request
    // 清理旧缓存与等待在途写必须和其他缓存变更互斥。
    std::lock_guard locker{m_cache_lock};
    // 等重叠回写结束再交给下层，避免旧写随后覆盖新值。
    m_object_cacher->discard_writeback(m_object_set, object_extents,
                                       on_dispatched);
    return true;
  }

  // 未携带写快照上下文时沿用空集合。
  SnapContext snapc;
  // 有快照时需保存写入当时的序列和快照列表。
  if (io_context->get_write_snap_context()) {
    auto write_snap_context = *io_context->get_write_snap_context();
    // 转成对象缓存使用的快照表示，供延迟回写恢复。
    snapc = SnapContext(write_snap_context.first,
                        {write_snap_context.second.begin(),
                         write_snap_context.second.end()});
  }

  // 持镜像共享锁准备写描述，进入缓存临界区之前释放。
  m_image_ctx->image_lock.lock_shared();
  // 关联数据、访问提示和日志事务号，供覆盖与回写追踪。
  ObjectCacher::OSDWrite *wr = m_object_cacher->prepare_write(
    snapc, data, ceph::real_clock::zero(), op_flags, *journal_tid);
  m_image_ctx->image_lock.unlock_shared();

  // 用对象内目标偏移和输入长度定义写入范围。
  ObjectExtent extent(data_object_name(m_image_ctx, object_no),
                      object_no, object_off, data.length(), 0);
  // 指定对象所属的数据池。
  extent.oloc.pool = m_image_ctx->data_ctx.get_id();
  // 此次对象写使用输入缓冲区从零开始的全部数据。
  extent.buffer_extents.push_back({0, data.length()});
  // 将唯一目标区间加入写描述。
  wr->extents.push_back(extent);

  ZTracer::Trace trace(parent_trace);
  // 原写由缓存完成，不再把同一请求继续下发。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;

  // 在缓存锁内更新脏区间并协调后台回写。
  std::lock_guard locker{m_cache_lock};
  // 直写或强制单元访问写等待刷出，普通回写可在取得空间后提前应答。
  m_object_cacher->writex(wr, m_object_set, on_dispatched, &trace);
  return true;
}

// 将重复模式展开为缓存可接收的普通对象写。
template <typename I>
bool ObjectCacherObjectDispatch<I>::write_same(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    io::LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
    IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "object_no=" << object_no << " " << object_off << "~"
                 << object_len << dendl;

  // ObjectCacher doesn't support write-same so convert to regular write
  // 目标长度取对象区间长度，可能超过模式自身长度。
  io::LightweightObjectExtent extent(object_no, object_off, object_len, 0);
  // 保留条带映射给出的源缓冲区位置。
  extent.buffer_extents = std::move(buffer_extents);

  bufferlist ws_data;
  // 强制按映射展开模式，生成本对象实际写入的数据。
  io::util::assemble_write_same_extent(extent, data, &ws_data, true);

  // 不附加独占或版本条件，沿用原日志事务和完成链。
  return write(object_no, object_off, std::move(ws_data), io_context, op_flags,
               0, std::nullopt, parent_trace, object_dispatch_flags,
               journal_tid, dispatch_result, on_finish, on_dispatched);
}

// 先使下层看到缓存中的最新值，再由下层执行条件更新。
template <typename I>
bool ObjectCacherObjectDispatch<I>::compare_and_write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
    ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
    int* object_dispatch_flags, uint64_t* journal_tid,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "object_no=" << object_no << " " << object_off << "~"
                 << cmp_data.length() << dendl;

  // pass-through the compare-and-write request since it's not a supported
  // operation of the ObjectCacher

  ObjectExtents object_extents;
  // 用比较数据的长度确定需要刷出和失效的范围。
  object_extents.emplace_back(data_object_name(m_image_ctx, object_no),
                              object_no, object_off, cmp_data.length(), 0);

  // if compare succeeds, discard the cache state after changes are
  // committed to disk
  // 保存原完成通知，以便在成功更新缓存状态后再返回。
  auto ctx = *on_finish;
  // 最终回调只负责处理条件写执行后的缓存一致性。
  *on_finish = new LambdaContext(
    [this, object_extents, ctx](int r) {
      // ObjectCacher doesn't provide a way to reliably invalidate
      // extents: in case of a racing read (if the bh is in RX state),
      // release_set() just returns while discard_set() populates the
      // extent with zeroes.  Neither is OK but the latter is better
      // because it is at least deterministic...
      // 比较不匹配或写失败时保留缓存，只有成功才清除旧值。
      if (r == 0) {
        // 在缓存锁内与并发读的回填串行。
        m_cache_lock.lock();
        // 对正在接收数据的区间可能填零，不能假定下一次读必定未命中。
        m_object_cacher->discard_set(m_object_set, object_extents);
        m_cache_lock.unlock();
      }

      // 把比较或写入结果原样交给调用方。
      ctx->complete(r);
    });

  // ensure we aren't holding the cache lock post-flush
  // 避免在刷新持锁的回调栈中继续向下比较。
  on_dispatched = util::create_async_context_callback(*m_image_ctx,
                                                      on_dispatched);

  // flush any pending writes from the cache before compare
  ZTracer::Trace trace(parent_trace);
  // 本层只准备比较前提，原比较和替换数据仍归下层。
  *dispatch_result = io::DISPATCH_RESULT_CONTINUE;

  // 在锁内确定相交脏区间并登记刷新通知。
  std::lock_guard cache_locker{m_cache_lock};
  // 仅刷新目标范围，成功后继续比较，错误经分派回调返回。
  m_object_cacher->flush_set(m_object_set, object_extents, &trace,
                             on_dispatched);
  return true;
}

// 在刷新入口判断是否结束初始直写期，再刷新本镜像集合。
template <typename I>
bool ObjectCacherObjectDispatch<I>::flush(
    io::FlushSource flush_source, const ZTracer::Trace &parent_trace,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // ensure we aren't holding the cache lock post-flush
  // 将后续层的刷新移出缓存锁所在的调用栈。
  on_dispatched = util::create_async_context_callback(*m_image_ctx,
                                                      on_dispatched);

  // 锁住首次刷新判断和上限更新，避免并发写观察到中间状态。
  std::lock_guard locker{m_cache_lock};
  // 只有首个用户刷新触发切换，内部刷新不会消耗机会。
  if (flush_source == io::FLUSH_SOURCE_USER && !m_user_flushed) {
    // 标志在刷新结果返回前就置位，失败也没有在此回滚。
    m_user_flushed = true;
    // 仅临时直写且配置允许脏数据时才切换。
    if (m_writethrough_until_flush && m_max_dirty > 0) {
      // 恢复配置的脏字节上限，后续写可延迟回写。
      m_object_cacher->set_max_dirty(m_max_dirty);
      ldout(cct, 5) << "saw first user flush, enabling writeback" << dendl;
    }
  }

  // 本层刷完仍需继续下层刷新。
  *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
  // 集合的回写结果决定继续分派还是返回错误。
  m_object_cacher->flush_set(m_object_set, on_dispatched);
  return true;
}

// 常规失效尝试回写脏数据，并报告无法释放的残留。
template <typename I>
bool ObjectCacherObjectDispatch<I>::invalidate_cache(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // ensure we aren't holding the cache lock post-flush
  // 避免外层失效处理在缓存锁内重入。
  on_finish = util::create_async_context_callback(*m_image_ctx, on_finish);

  // invalidate any remaining cache entries
  // 关闭普通错误下的强制清理，阻止名单错误仍会清除。
  on_finish = new C_InvalidateCache(this, false, on_finish);

  // 将初次释放和发起刷新放在同一临界区。
  std::lock_guard locker{m_cache_lock};
  // 先释放无需回写的缓存项。
  m_object_cacher->release_set(m_object_set);
  // 回写结束后由失效回调再次检查未释放字节数。
  m_object_cacher->flush_set(m_object_set, on_finish);
  return true;
}

// 同步清除对象不存在的缓存结论。
template <typename I>
bool ObjectCacherObjectDispatch<I>::reset_existence_cache(
    Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 与缓存读写对对象存在性的更新互斥。
  std::lock_guard locker{m_cache_lock};
  // 下次访问不再沿用旧的不存在记录。
  m_object_cacher->clear_nonexistence(m_object_set);
  // 此处没有接管异步通知，分派器可继续遍历。
  return false;
}

} // namespace cache
} // namespace librbd

template class librbd::cache::ObjectCacherObjectDispatch<librbd::ImageCtx>;
