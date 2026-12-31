// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/ImageRequest.h"
#include "librbd/ImageCtx.h"
#include "librbd/internal.h"
#include "librbd/Journal.h"
#include "librbd/Types.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/AsyncOperation.h"
#include "librbd/io/ObjectDispatchInterface.h"
#include "librbd/io/ObjectDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/Utils.h"
#include "librbd/journal/Types.h"
#include "include/rados/librados.hpp"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/errno.h"
#include "common/perf_counters.h"
#include "osdc/Striper.h"
#include <algorithm>
#include <functional>
#include <map>
#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::ImageRequest: " << __func__ << ": "

namespace librbd {
namespace io {

using librbd::util::data_object_name;
using librbd::util::get_image_ctx;

namespace {

// 子完成对象收齐各对象的差异后，只向外层请求报告一次结果。
template <typename I>
struct C_AssembleSnapshotDeltas : public C_AioRequest {
  // 借用镜像布局，将对象内字节位置还原到所属区域。
  I* image_ctx;
  // 调用方持有最终结果，只有汇总成功才覆盖原值。
  SnapshotDelta* snapshot_delta;

  // 互斥保护结果表的建项和遍历，各对象在自己的槽位填充差异。
  ceph::mutex lock = ceph::make_mutex(
    "librbd::io::C_AssembleSnapshotDeltas::lock", false);
  // 键是对象编号，同一对象的多个区间共用一份快照差异。
  std::map<uint64_t, SnapshotDelta> object_snapshot_delta;

  // 基类为本次汇总持有外层完成对象的引用。
  C_AssembleSnapshotDeltas(I* image_ctx, AioCompletion* aio_comp,
                           SnapshotDelta* snapshot_delta)
    : C_AioRequest(aio_comp),
      image_ctx(image_ctx), snapshot_delta(snapshot_delta) {
  }

  // 发出对象查询前先取得稳定的输出地址。
  SnapshotDelta* get_snapshot_delta(uint64_t object_no) {
    // 串行化按编号插入，解锁后其他节点的插入不会移动已有节点。
    std::unique_lock locker{lock};
    // 首次访问时创建空表，返回的指针只供对应对象写入。
    return &object_snapshot_delta[object_no];
  }

  // 子请求全部结束后，按聚合返回码决定是否发布差异。
  void finish(int r) override {
    auto cct = image_ctx->cct;

    // 聚合失败时跳过清空和转换，避免把部分结果当成完整差异。
    if (r < 0) {
      lderr(cct) << "C_AssembleSnapshotDeltas: list snaps failed: "
                 << cpp_strerror(r) << dendl;
      // 将错误交给外层计数并结束本次汇总。
      C_AioRequest::finish(r);
      return;
    }

    // 内层计数归零时各对象已写完自己的槽位，这把锁只保护外层映射。
    std::unique_lock locker{lock};
    // 成功时从空结果重建，零个对象也会清掉旧区间。
    *snapshot_delta = {};
    // 每轮把一个对象的全部快照差异并入公共输出。
    for (auto& [object_no, object_snapshot_delta] : object_snapshot_delta) {
      // 单独保留该对象转换后的区间，下一轮重新创建。
      SnapshotDelta image_snapshot_delta;
      // 同一次反向映射同时填充单对象视图和最终结果。
      object_to_image_intervals(object_no, object_snapshot_delta,
                                &image_snapshot_delta, snapshot_delta);

      ldout(cct, 20) << "object_no=" << object_no << ", "
                     << "object_snapshot_delta="
                     << object_snapshot_delta << ", "
                     << "image_snapshot_delta=" << image_snapshot_delta
                     << dendl;
    }

    ldout(cct, 20) << "snapshot_delta=" << *snapshot_delta << dendl;
    // 所有区间写完才交还外层唯一的完成份额。
    C_AioRequest::finish(0);
  }

  // 反向映射只改变区间坐标，保留写入和读取快照的配对。
  void object_to_image_intervals(
      uint64_t object_no, const SnapshotDelta& object_snapshot_delta,
      SnapshotDelta* image_snapshot_delta,
      SnapshotDelta* assembled_image_snapshot_delta) {
    // 逐个快照对处理，防止跨版本合并相同的字节位置。
    for (auto& [key, object_extents] : object_snapshot_delta) {
      // 每段稀疏区间都有自己的数据状态。
      for (auto& object_extent : object_extents) {
        // 按布局拆回区域内的字节段，交错条带可让一段对应多个位置。
        auto [image_extents, _] = io::util::object_to_area_extents(
            image_ctx, object_no,
            {{object_extent.get_off(), object_extent.get_len()}});

        // 用原快照对分别找到本轮和跨对象的区间表。
        auto& intervals = (*image_snapshot_delta)[key];
        auto& assembled_intervals = (*assembled_image_snapshot_delta)[key];
        // 按反向映射得到的每段长度写入，不能复用整段对象长度。
        for (auto [image_offset, image_length] : image_extents) {
          // 继承源段的稀疏状态，长度改用当前镜像片段的字节数。
          SparseExtent sparse_extent{object_extent.get_val().state,
                                     image_length};
          // 先记录该对象贡献的位置。
          intervals.insert(image_offset, image_length, sparse_extent);
          // 再按相同坐标并入调用方可见的快照差异。
          assembled_intervals.insert(image_offset, image_length,
                                     sparse_extent);
        }
      }
    }
  }
};

// 每次预读独立持有接收缓冲，不占前台读的完成计数。
template <typename I>
struct C_RBD_Readahead : public Context {
  // 借用镜像的预读跟踪器直到对象回调结束。
  I *ictx;
  // 标识本次预测范围落到的对象。
  uint64_t object_no;
  // 对象层异步回填这一段，回调销毁时释放读回的数据。
  io::ReadExtents extents;

  // 用对象内字节偏移和长度构造单段预读。
  C_RBD_Readahead(I *ictx, uint64_t object_no, uint64_t offset, uint64_t length)
    : ictx(ictx), object_no(object_no), extents({{offset, length}}) {
    // 先登记在途预读，避免快速完成时计数尚未增加。
    ictx->readahead.inc_pending();
  }

  // 预读失败也只结清后台计数，不影响用户读取。
  void finish(int r) override {
    // 每个回调只对应一个对象片段。
    ceph_assert(extents.size() == 1);
    auto& extent = extents.front();
    ldout(ictx->cct, 20) << "C_RBD_Readahead on "
                         << data_object_name(ictx, object_no) << ": "
                         << extent.offset << "~" << extent.length << dendl;
    // 成功和失败都释放一个在途名额。
    ictx->readahead.dec_pending();
  }
};

// 用本次前台访问更新预测窗口，再按对象提交后台读。
template <typename I>
void readahead(I *ictx, const Extents& image_extents, IOContext io_context) {
  // 累加本次访问的逻辑字节数，不把预测窗口计入访问量。
  uint64_t total_bytes = 0;
  // 各输入段只贡献长度，段间空隙不计入。
  for (auto& image_extent : image_extents) {
    total_bytes += image_extent.second;
  }

  // 共享锁下读取预读阈值和数据区大小，避免与镜像状态更新交错。
  ictx->image_lock.lock_shared();
  // 原子累加返回本次访问之前的总量，并发读各自计入一次。
  auto total_bytes_read = ictx->total_bytes_read.fetch_add(total_bytes);
  // 阈值为零时不限量，旧值恰好等于阈值时仍允许预测。
  bool abort = (
    ictx->readahead_disable_after_bytes != 0 &&
    total_bytes_read > ictx->readahead_disable_after_bytes);
  // 超限只跳过预读，本次访问量已经记入。
  if (abort) {
    // 提前返回也要释放镜像共享锁。
    ictx->image_lock.unlock_shared();
    return;
  }

  // 用数据区末端限制预测范围，排除加密头。
  uint64_t data_size = ictx->get_area_size(ImageArea::DATA);
  // 取到大小后解锁，预测和下发对象读都在锁外执行。
  ictx->image_lock.unlock_shared();

  // 把访问序列交给预读器，返回下一窗口的字节起点和长度。
  auto readahead_extent = ictx->readahead.update(image_extents, data_size);
  uint64_t readahead_offset = readahead_extent.first;
  uint64_t readahead_length = readahead_extent.second;

  // 零长度表示本轮无需发起后台读。
  if (readahead_length > 0) {
    ldout(ictx->cct, 20) << "(readahead logical) " << readahead_offset << "~"
                         << readahead_length << dendl;
    LightweightObjectExtents readahead_object_extents;
    // 从缓冲偏移零映射预测窗口，独立于前台结果布局。
    io::util::area_to_object_extents(ictx, readahead_offset, readahead_length,
                                     ImageArea::DATA, 0,
                                     &readahead_object_extents);
    // 每个对象片段都有独立的结果缓冲和在途计数。
    for (auto& object_extent : readahead_object_extents) {
      ldout(ictx->cct, 20) << "(readahead) "
                           << data_object_name(ictx,
                                               object_extent.object_no) << " "
                           << object_extent.offset << "~"
                           << object_extent.length << dendl;

      // 让回调持有区间，避免异步读引用循环内的临时变量。
      auto req_comp = new C_RBD_Readahead<I>(ictx, object_extent.object_no,
                                             object_extent.offset,
                                             object_extent.length);
      // 沿用前台快照视图，两组标志都置零，不继承前台的禁读父镜像标志。
      auto req = io::ObjectDispatchSpec::create_read(
        ictx, io::OBJECT_DISPATCH_LAYER_NONE, object_extent.object_no,
        &req_comp->extents, io_context, 0, 0, {}, nullptr, req_comp);
      // 交给对象分派链，前台读无需等待预读回调。
      req->send();
    }

    ictx->perfcounter->inc(l_librbd_readahead);
    ictx->perfcounter->inc(l_librbd_readahead_bytes, readahead_length);
  }
}

// 时间戳写入单独跟踪，数据请求无需等待头对象更新。
template <typename I>
struct C_UpdateTimestamp : public Context {
public:
  // 通过镜像的元数据上下文定位头对象。
  I& m_image_ctx;
  // 保存本次要更新的时间种类，供异步提交选择类方法。
  bool m_modify; // if modify set to 'true', modify timestamp is updated,
                 // access timestamp otherwise
  // 在途记录使镜像能跟踪独立于数据回调的元数据操作。
  AsyncOperation m_async_op;

  // 构造回调时就登记操作，覆盖提交到回调销毁的整个期间。
  C_UpdateTimestamp(I& ictx, bool m) : m_image_ctx(ictx), m_modify(m) {
    // 挂入所属镜像的异步操作链。
    m_async_op.start_op(*get_image_ctx(&m_image_ctx));
  }
  // 回调销毁时解除登记，包括头对象更新失败的情况。
  ~C_UpdateTimestamp() override {
    // 唤醒或转交等待本操作结束的刷新回调。
    m_async_op.finish_op();
  }

  // 只向镜像头提交选定的一种时间戳更新。
  void send() {
    librados::ObjectWriteOperation op;
    // 数据修改与读取分别调用不同的头对象方法。
    if (m_modify) {
      // 将修改时间更新加入本次写操作。
      cls_client::set_modify_timestamp(&op);
    } else {
      // 读取路径只更新访问时间。
      cls_client::set_access_timestamp(&op);
    }

    // 将底层完成通知转交给当前上下文。
    auto comp = librbd::util::create_rados_callback(this);
    // 通过元数据池异步写镜像头，返回值仅表示提交结果。
    int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, comp, &op);
    // 提交必须成功，异步执行错误由完成函数忽略。
    ceph_assert(r == 0);
    // 释放提交者的引用，后续通知由底层持有的引用维持。
    comp->release();
  }

  // 不把时间戳错误传给数据请求，也不回滚本地时间。
  void finish(int r) override {
    // ignore errors updating timestamp
  }
};

// 以秒为间隔检查更新期限，零间隔表示禁用。
bool should_update_timestamp(const utime_t& now, const utime_t& timestamp,
                             uint64_t interval) {
    return (interval &&
            (static_cast<uint64_t>(now.sec()) >= interval + timestamp));
}

} // anonymous namespace

#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::ImageRequest: " << this \
                           << " " << __func__ << ": "

// 镜像核心层把读目标和快照视图交给本次拆分。
template <typename I>
void ImageRequest<I>::aio_read(I *ictx, AioCompletion *c,
                               Extents &&image_extents, ImageArea area,
                               ReadResult &&read_result, IOContext io_context,
                               int op_flags, int read_flags,
			       const ZTracer::Trace &parent_trace) {
  // 栈上请求只负责组织下发，读结果会移入完成对象。
  ImageReadRequest<I> req(*ictx, c, std::move(image_extents), area,
                          std::move(read_result), io_context, op_flags,
                          read_flags, parent_trace);
  // 发起读后允许栈对象析构，各片段由独立回调接续。
  req.send();
}

// 普通写接管输入数据，拆分时再确定各对象取用的片段。
template <typename I>
void ImageRequest<I>::aio_write(I *ictx, AioCompletion *c,
                                Extents &&image_extents, ImageArea area,
                                bufferlist &&bl, int op_flags,
				const ZTracer::Trace &parent_trace) {
  // 将镜像范围和整份缓冲一并移交给写请求。
  ImageWriteRequest<I> req(*ictx, c, std::move(image_extents), area,
                           std::move(bl), op_flags, parent_trace);
  // 进入写类共用的分段和日志流程。
  req.send();
}

// 保留调用方指定的字节粒度，等得到对象坐标后再裁剪。
template <typename I>
void ImageRequest<I>::aio_discard(I *ictx, AioCompletion *c,
                                  Extents &&image_extents, ImageArea area,
                                  uint32_t discard_granularity_bytes,
                                  const ZTracer::Trace &parent_trace) {
  // 丢弃只需范围和粒度，无需构造等长零缓冲。
  ImageDiscardRequest<I> req(*ictx, c, std::move(image_extents), area,
                             discard_granularity_bytes, parent_trace);
  // 由写路径先筛掉不满足粒度的片段。
  req.send();
}

// 刷新面向在途操作和各对象层，无需镜像区间。
template <typename I>
void ImageRequest<I>::aio_flush(I *ictx, AioCompletion *c,
                                FlushSource flush_source,
                                const ZTracer::Trace &parent_trace) {
  // 来源决定是否追加日志以及是否等待较早的操作。
  ImageFlushRequest<I> req(*ictx, c, flush_source, parent_trace);
  // 启动刷新流程，由完成回调通知调用方。
  req.send();
}

// 重复写只接收一份模式数据，目标长度取自镜像区间。
template <typename I>
void ImageRequest<I>::aio_writesame(I *ictx, AioCompletion *c,
                                    Extents &&image_extents, ImageArea area,
                                    bufferlist &&bl, int op_flags,
				    const ZTracer::Trace &parent_trace) {
  // 移入模式以便后续按对象判断能否直接重复写。
  ImageWriteSameRequest<I> req(*ictx, c, std::move(image_extents), area,
                               std::move(bl), op_flags, parent_trace);
  // 在共同写路径中为每个对象选择写入形式。
  req.send();
}

// 比较写保留预期值、新值和可选的不匹配位置输出。
template <typename I>
void ImageRequest<I>::aio_compare_and_write(I *ictx, AioCompletion *c,
                                            Extents &&image_extents,
                                            ImageArea area,
                                            bufferlist &&cmp_bl,
                                            bufferlist &&bl,
                                            uint64_t *mismatch_offset,
                                            int op_flags,
                                            const ZTracer::Trace &parent_trace) {
  // 两份缓冲使用同一镜像范围，输出指针由调用方维持到完成。
  ImageCompareAndWriteRequest<I> req(*ictx, c, std::move(image_extents), area,
                                     std::move(cmp_bl), std::move(bl),
                                     mismatch_offset, op_flags, parent_trace);
  // 先检查对象和条带边界，再决定能否下发比较写。
  req.send();
}

// 所有镜像请求共用启动检查，具体分段由派生类执行。
template <typename I>
void ImageRequest<I>::send() {
  I &image_ctx = this->m_image_ctx;
  // 校验上层初始化的完成类型与本次操作一致。
  ceph_assert(m_aio_comp->is_initialized(get_aio_type()));
  // 确认上层已满足该类型的启动条件。
  ceph_assert(m_aio_comp->is_started());

  CephContext *cct = image_ctx.cct;
  AioCompletion *aio_comp = this->m_aio_comp;
  ldout(cct, 20) << get_request_type() << ": ictx=" << &image_ctx << ", "
                 << "completion=" << aio_comp << dendl;

  // 按请求类型尝试更新时间，刷新和快照查询会跳过。
  update_timestamp();
  // 进入具体请求的计数与下发流程。
  send_request();
}

// 先读后写两次检查期限，减少并发请求重复写镜像头。
template <typename I>
void ImageRequest<I>::update_timestamp() {
  // 使用默认实现的请求中，只有读更新访问时间。
  bool modify = (get_aio_type() != AIO_TYPE_READ);
  uint64_t update_interval;
  // 修改和访问使用各自的秒级更新间隔。
  if (modify) {
    update_interval = m_image_ctx.mtime_update_interval;
  } else {
    update_interval = m_image_ctx.atime_update_interval;
  }

  // 禁用时不取时间戳锁，也不提交元数据操作。
  if (update_interval == 0) {
    return;
  }

  // 将同一类时间戳的读取与写入函数配对。
  utime_t (I::*get_timestamp_fn)() const;
  void (I::*set_timestamp_fn)(utime_t);
  // 两次检查和最终赋值都要针对同一个时间字段。
  if (modify) {
    get_timestamp_fn = &I::get_modify_timestamp;
    set_timestamp_fn = &I::set_modify_timestamp;
  } else {
    get_timestamp_fn = &I::get_access_timestamp;
    set_timestamp_fn = &I::set_access_timestamp;
  }

  // 固定本次检查的时间，换锁后仍以该时刻为准。
  utime_t ts = ceph_clock_now();
  {
    // 共享读取本地时间戳，让未到期的请求并行通过。
    std::shared_lock timestamp_locker{m_image_ctx.timestamp_lock};
    // 尚未到期就退出，作用域结束时自动解锁。
    if(!should_update_timestamp(ts, std::invoke(get_timestamp_fn, m_image_ctx),
                                update_interval)) {
      return;
    }
  }

  {
    // 改取独占锁后才能修改本地时间戳。
    std::unique_lock timestamp_locker{m_image_ctx.timestamp_lock};
    // 换锁间隙可能已有其他请求更新，必须重读并复核。
    bool update = should_update_timestamp(
      ts, std::invoke(get_timestamp_fn, m_image_ctx), update_interval);
    // 若已被其他请求刷新，本次不再写头对象。
    if (!update) {
      return;
    }

    // 先在锁内推进本地时间，让后续请求看见新的期限。
    std::invoke(set_timestamp_fn, m_image_ctx, ts);
  }

  // TODO we fire and forget this outside the IO path to prevent
  // potential race conditions with librbd client IO callbacks
  // between different threads (e.g. librados and object cacher)
  ldout(m_image_ctx.cct, 10) << get_request_type() << dendl;
  // 解锁后单独登记元数据操作，避免在时间戳锁内触发回调。
  auto req = new C_UpdateTimestamp<I>(m_image_ctx, modify);
  // 异步提交后继续数据路径，无需等待时间戳持久化。
  req->send();
}

// 固定读快照和标志，把最终接收目标交给长寿命的完成对象。
template <typename I>
ImageReadRequest<I>::ImageReadRequest(I &image_ctx, AioCompletion *aio_comp,
                                      Extents &&image_extents, ImageArea area,
                                      ReadResult &&read_result,
                                      IOContext io_context, int op_flags,
				      int read_flags,
                                      const ZTracer::Trace &parent_trace)
  : ImageRequest<I>(image_ctx, aio_comp, std::move(image_extents), area,
                    "read", parent_trace),
    m_io_context(io_context), m_op_flags(op_flags), m_read_flags(read_flags) {
  // 各对象回调通过同一完成对象重排数据，栈上请求无需留存。
  aio_comp->read_result = std::move(read_result);
}

// 前台读按条带拆分，并为乱序返回保留原缓冲位置。
template <typename I>
void ImageReadRequest<I>::send_request() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  auto &image_extents = this->m_image_extents;
  // 仅缓存开启、窗口非零且未提示随机访问的数据区读尝试预读。
  if (this->m_image_area == ImageArea::DATA &&
      image_ctx.cache && image_ctx.readahead_max_bytes > 0 &&
      !(m_op_flags & LIBRADOS_OP_FLAG_FADVISE_RANDOM)) {
    // 预测读复用同一快照视图，另走独立回调。
    readahead(get_image_ctx(&image_ctx), image_extents, m_io_context);
  }

  // map image extents to object extents
  LightweightObjectExtents object_extents;
  // 缓冲偏移从零连续累计，与镜像中的绝对位置无关。
  uint64_t buffer_ofs = 0;
  // 按调用方给出的顺序映射各段，保留拼接顺序。
  for (auto &extent : image_extents) {
    // 空段不产生对象请求，也不推进缓冲偏移。
    if (extent.second == 0) {
      continue;
    }

    // 按区域和条带布局记录对象范围及其对应的缓冲片段。
    util::area_to_object_extents(&image_ctx, extent.first, extent.second,
                                 this->m_image_area, buffer_ofs,
                                 &object_extents);
    // 下一段紧接前一段有效数据，跳过镜像地址之间的空隙。
    buffer_ofs += extent.second;
  }

  AioCompletion *aio_comp = this->m_aio_comp;
  // 下发前按目标类型更新线性缓冲的有效长度或保存稀疏缓冲的镜像区间。
  aio_comp->read_result.set_image_extents(image_extents);

  // issue the requests
  // 先登记全部片段数，零片段且没有其他待办时排队完成。
  aio_comp->set_request_count(object_extents.size());
  // 每个映射片段独立发送，返回顺序可与遍历顺序不同。
  for (auto &oe : object_extents) {
    ldout(cct, 20) << data_object_name(&image_ctx, oe.object_no) << " "
                   << oe.offset << "~" << oe.length << " from "
                   << oe.buffer_extents << dendl;

    // 回调持有区间和缓冲映射，最终返回 -ENOENT 的空洞也计入逻辑读取长度。
    auto req_comp = new io::ReadResult::C_ObjectReadRequest(
      aio_comp, {{oe.offset, oe.length, std::move(oe.buffer_extents)}});
    // 从首个对象层开始，允许缓存接管，普通读不索取对象版本。
    auto req = ObjectDispatchSpec::create_read(
      &image_ctx, OBJECT_DISPATCH_LAYER_NONE, oe.object_no,
      &req_comp->extents, m_io_context, m_op_flags, m_read_flags,
      this->m_trace, nullptr, req_comp);
    // 成功或对象缺失时，回调先在完成对象的锁内合并稀疏结果，解锁后再减计数。
    // 其他读错误也会扣减计数，最终结果为负时跳过读缓冲组装。
    req->send();
  }

  image_ctx.perfcounter->inc(l_librbd_rd);
  image_ctx.perfcounter->inc(l_librbd_rd_bytes, buffer_ofs);
}

// 写类请求先确定有效对象范围，再记录日志并分发。
template <typename I>
void AbstractImageWriteRequest<I>::send_request() {
  I &image_ctx = this->m_image_ctx;

  bool journaling = false;

  AioCompletion *aio_comp = this->m_aio_comp;
  {
    // prevent image size from changing between computing clip and recording
    // pending async operation
    // 共享锁保护日志指针和追加状态的读取，后续映射在锁外进行。
    std::shared_lock image_locker{image_ctx.image_lock};
    // 只有日志存在且处于追加状态时才生成本次事件。
    journaling = (image_ctx.journal != nullptr &&
                  image_ctx.journal->is_journal_appending());
  }

  // 累计输入有效字节数，兼作缓冲偏移和裁剪前统计长度。
  uint64_t clip_len = 0;
  LightweightObjectExtents object_extents;
  // 遍历镜像区间，按同一缓冲坐标系累积对象片段。
  for (auto &extent : this->m_image_extents) {
    // 零长度不占用缓冲位置，也不产生写操作。
    if (extent.second == 0) {
      continue;
    }

    // map to object extents
    // 将本段映射到对象内位置，同时记录从写缓冲取数的范围。
    io::util::area_to_object_extents(&image_ctx, extent.first, extent.second,
                                     this->m_image_area, clip_len,
                                     &object_extents);
    // 按输入长度推进，后续丢弃对齐不会改变累计值。
    clip_len += extent.second;
  }

  // 让丢弃请求调整区间，或让比较写检查能否保持原子性。
  int ret = prune_object_extents(&object_extents);
  // 负值表示整笔请求被拒绝，此时尚未登记子请求或追加日志。
  if (ret < 0) {
    // 在计数启用前直接报告错误，无需等待对象回调。
    aio_comp->fail(ret);
    return;
  }

  // reflect changes in object_extents back to m_image_extents
  // 返回一表示范围改变，日志必须改用实际保留的镜像区间。
  if (ret == 1) {
    // 丢掉裁剪前的范围，防止重放时扩大丢弃范围。
    this->m_image_extents.clear();
    // 逐个反向映射保留的对象片段，全部被删时结果保持为空。
    for (auto& object_extent : object_extents) {
      // 按条带布局恢复区域坐标，一个对象片段可能分解成多段。
      auto [image_extents, _] = io::util::object_to_area_extents(
          &image_ctx, object_extent.object_no,
          {{object_extent.offset, object_extent.length}});
      // 把本轮所有镜像段追加到重新构造的范围表。
      this->m_image_extents.insert(this->m_image_extents.end(),
                                   image_extents.begin(), image_extents.end());
    }
  }

  // 只等待裁剪后仍会发出的对象请求。
  aio_comp->set_request_count(object_extents.size());
  // 全部被裁掉时跳过日志和对象写，由零计数路径收尾。
  if (!object_extents.empty()) {
    // 零表示没有要交给下层跟踪的日志事件。
    uint64_t journal_tid = 0;
    // 日志启用时先追加镜像事件，再把同一编号传给各片段。
    if (journaling) {
      // in-flight ops are flushed prior to closing the journal
      // 日志关闭前需排空在途请求，此处依赖该生命周期保证。
      ceph_assert(image_ctx.journal != NULL);
      // 取得事件编号供对象层等待或提交，追加返回不代表数据已落盘。
      journal_tid = append_journal_event();
    }

    // it's very important that IOContext is captured here instead of
    // e.g. at the API layer so that an up-to-date snap context is used
    // when owning the exclusive lock
    // 到下发时才取得当前写快照上下文，避免沿用获取独占锁前的旧视图。
    send_object_requests(object_extents, image_ctx.get_data_io_context(),
                         journal_tid);
  }

  // 统计映射时累计的字节数，可能大于最终丢弃量。
  update_stats(clip_len);
}

// 为每个有效片段建立独立回调，复用本批写视图和事件号。
template <typename I>
void AbstractImageWriteRequest<I>::send_object_requests(
    const LightweightObjectExtents &object_extents, IOContext io_context,
    uint64_t journal_tid) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  AioCompletion *aio_comp = this->m_aio_comp;
  // 仅有一个片段时才可能把整份输入缓冲直接移走。
  bool single_extent = (object_extents.size() == 1);
  // 每轮对应此前登记的一份待完成计数。
  for (auto& oe : object_extents) {
    ldout(cct, 20) << data_object_name(&image_ctx, oe.object_no) << " "
                   << oe.offset << "~" << oe.length << " from "
                   << oe.buffer_extents << dendl;
    // 构造回调只增加完成对象引用，待完成数已在循环前一次登记。
    C_AioRequest *req_comp = new C_AioRequest(aio_comp);
    // 派生类根据对象范围、日志编号和缓冲归属构造具体操作。
    auto request = create_object_request(oe, io_context, journal_tid,
                                         single_extent, req_comp);
    // 各段回调独立扣减计数，除对象已存在错误外，首个记入的负值决定最终错误。
    request->send();
  }
}

// 从整笔写的输入缓冲抽取同一对象所需的数据。
template <typename I>
void ImageWriteRequest<I>::assemble_extent(
    const LightweightObjectExtent &object_extent, bufferlist *bl) {
  // 按对象内顺序遍历缓冲映射，源数据在镜像中可能不连续。
  for (auto q = object_extent.buffer_extents.begin();
       q != object_extent.buffer_extents.end(); ++q) {
    bufferlist sub_bl;
    // 按缓冲字节偏移和长度截取对应的子链。
    sub_bl.substr_of(m_bl, q->first, q->second);
    // 将子链移入对象数据尾部，保留条带映射顺序。
    bl->claim_append(sub_bl);
  }
}

// 普通写在拆走缓冲前把镜像范围和数据一并记入日志。
template <typename I>
uint64_t ImageWriteRequest<I>::append_journal_event() {
  I &image_ctx = this->m_image_ctx;

  // 只有存在有效写范围才允许生成事件。
  ceph_assert(!this->m_image_extents.empty());
  // 返回供所有对象片段共享的写事件编号。
  return image_ctx.journal->append_write_event(
    this->m_image_extents, m_bl, false);
}

// 为一个对象片段准备恰好覆盖目标范围的写缓冲。
template <typename I>
ObjectDispatchSpec *ImageWriteRequest<I>::create_object_request(
    const LightweightObjectExtent &object_extent, IOContext io_context,
    uint64_t journal_tid, bool single_extent, Context *on_finish) {
  I &image_ctx = this->m_image_ctx;

  bufferlist bl;
  // 单对象段、单缓冲段且长度完全相等时才能直接移走原缓冲。
  if (single_extent && object_extent.buffer_extents.size() == 1 &&
      m_bl.length() == object_extent.length) {
    // optimization for single object/buffer extent writes
    // 之后没有其他片段需要引用原输入。
    bl = std::move(m_bl);
  } else {
    // 多段或输入超长时只拼接本对象应写的部分。
    assemble_extent(object_extent, &bl);
  }

  // 从对象链起点提交普通写，不附加对象写标志或版本断言。
  auto req = ObjectDispatchSpec::create_write(
    &image_ctx, OBJECT_DISPATCH_LAYER_NONE, object_extent.object_no,
    object_extent.offset, std::move(bl), io_context, m_op_flags, 0,
    std::nullopt, journal_tid, this->m_trace, on_finish);
  return req;
}

// 普通写按镜像请求计一次，字节数来自拆分前的有效输入。
template <typename I>
void ImageWriteRequest<I>::update_stats(size_t length) {
  I &image_ctx = this->m_image_ctx;
  image_ctx.perfcounter->inc(l_librbd_wr);
  image_ctx.perfcounter->inc(l_librbd_wr_bytes, length);
}

// 丢弃事件使用反向映射后的范围，保留原始粒度。
template <typename I>
uint64_t ImageDiscardRequest<I>::append_journal_event() {
  I &image_ctx = this->m_image_ctx;

  // 空范围不应进入日志追加路径。
  ceph_assert(!this->m_image_extents.empty());
  // 记录实际丢弃范围，供重放时按相同粒度处理。
  return image_ctx.journal->append_discard_event(
    this->m_image_extents, m_discard_granularity_bytes, false);
}

// 将已对齐的对象范围交给下层决定截断、清零或删除。
template <typename I>
ObjectDispatchSpec *ImageDiscardRequest<I>::create_object_request(
    const LightweightObjectExtent &object_extent, IOContext io_context,
    uint64_t journal_tid, bool single_extent, Context *on_finish) {
  I &image_ctx = this->m_image_ctx;
  // 整对象丢弃且有父数据时禁止直接删除，以免重新暴露父数据。
  auto req = ObjectDispatchSpec::create_discard(
    &image_ctx, OBJECT_DISPATCH_LAYER_NONE, object_extent.object_no,
    object_extent.offset, object_extent.length, io_context,
    OBJECT_DISCARD_FLAG_DISABLE_CLONE_REMOVE, journal_tid, this->m_trace,
    on_finish);
  return req;
}

// 丢弃统计沿用输入长度，即使部分区间因粒度不足被跳过。
template <typename I>
void ImageDiscardRequest<I>::update_stats(size_t length) {
  I &image_ctx = this->m_image_ctx;
  image_ctx.perfcounter->inc(l_librbd_discard);
  image_ctx.perfcounter->inc(l_librbd_discard_bytes, length);
}

// 在对象内向内对齐丢弃范围，只保留允许释放的部分。
template <typename I>
int ImageDiscardRequest<I>::prune_object_extents(
    LightweightObjectExtents* object_extents) const {
  // 粒度为零表示无需按边界筛选，原范围保持不变。
  if (m_discard_granularity_bytes == 0) {
    return 0;
  }

  // Align the range to discard_granularity_bytes boundary and skip
  // and discards that are too small to free up any space.
  //
  // discard_granularity_bytes >= object_size && tail truncation
  // is a special case for filestore
  // 分别记录需要删除空段和需要重建非空短段的情况。
  bool prune_required = false;
  bool length_modified = false;
  auto object_size = this->m_image_ctx.layout.object_size;
  // 有效粒度最多取一个对象的字节数。
  auto discard_granularity_bytes = std::min(m_discard_granularity_bytes,
                                            object_size);
  // 同一轮扫描就地调整各段，并让两个变化标记跨段累积。
  auto xform_lambda =
    [discard_granularity_bytes, object_size, &prune_required, &length_modified]
    (LightweightObjectExtent& object_extent) {
      auto& offset = object_extent.offset;
      auto& length = object_extent.length;
      // 用不含在区间内的右端点计算对齐后的长度。
      auto next_offset = offset + length;

      // 只有粒度等于对象大小且区间到达对象末尾时保留原尾段。
      if ((discard_granularity_bytes < object_size) ||
          (next_offset < object_size)) {
        // 左端向上、右端向下对齐，避免丢弃请求范围外的数据。
        offset = p2roundup<uint64_t>(offset, discard_granularity_bytes);
        next_offset = p2align<uint64_t>(next_offset, discard_granularity_bytes);
        // 没有完整粒度可保留时先标为空段，稍后统一删除。
        if (offset >= next_offset) {
          prune_required = true;
          length = 0;
        } else {
          // 两个对齐边界之差就是可实际丢弃的字节数。
          auto new_length = next_offset - offset;
          // 非空段被缩短也需要通知上层重建镜像范围。
          if (length != new_length) {
            length_modified = true;
            length = new_length;
          }
        }
      }
    };
  // 先完成原地变换，避免遍历时删除元素导致迭代器失效。
  std::for_each(object_extents->begin(), object_extents->end(),
                xform_lambda);

  // 仅在出现空段时再扫描并压缩容器。
  if (prune_required) {
    // one or more object extents were skipped
    auto remove_lambda =
      [](const LightweightObjectExtent& object_extent) {
        // 长度为零的标记段不再下发。
        return (object_extent.length == 0);
      };
    // 移除标记段，让后续完成计数与实际请求数一致。
    object_extents->erase(
      std::remove_if(object_extents->begin(), object_extents->end(),
                     remove_lambda),
      object_extents->end());
  }

  // object extents were modified, image extents needs updating
  // 缩短或移除任一片段都会使原始镜像区间失效。
  if (length_modified || prune_required) {
    return 1;
  }

  // 未发生变化时可沿用原镜像范围。
  return 0;
}

// 将较早操作的等待与对象层刷新串接为一次镜像完成。
template <typename I>
void ImageFlushRequest<I>::send_request() {
  I &image_ctx = this->m_image_ctx;

  bool journaling = false;
  {
    // 在镜像共享锁下检查日志是否可追加，退出作用域后再发请求。
    std::shared_lock image_locker{image_ctx.image_lock};
    // 仅用户刷新且日志正在追加时记录刷新事件。
    journaling = (m_flush_source == FLUSH_SOURCE_USER &&
                  image_ctx.journal != nullptr &&
                  image_ctx.journal->is_journal_appending());
  }

  AioCompletion *aio_comp = this->m_aio_comp;
  // 无论经过多少层，最终只有一份刷新结果返回镜像层。
  aio_comp->set_request_count(1);

  // 对象刷新回调负责向镜像完成对象报告这一次结果。
  Context *ctx = new C_AioRequest(aio_comp);

  // ensure no locks are held when flush is complete
  // 通过异步回调切换执行上下文，避免在下层锁内完成镜像请求。
  ctx = librbd::util::create_async_context_callback(image_ctx, ctx);

  // 未记录刷新事件时向对象层传零。
  uint64_t journal_tid = 0;
  // 用户刷新需要在对象分派前建立日志事件。
  if (journaling) {
    // in-flight ops are flushed prior to closing the journal
    // 依赖关闭日志前排空在途操作的约定。
    ceph_assert(image_ctx.journal != NULL);
    // 刷新事件没有数据范围，保留编号供日志层等待。
    journal_tid = image_ctx.journal->append_io_event(
      journal::EventEntry(journal::AioFlushEvent()), 0, 0, false, 0);
    // 通知日志模块已经收到用户刷新。
    image_ctx.journal->user_flushed();
  }

  // 先构造对象刷新，等前置条件满足再真正发送。
  auto object_dispatch_spec = ObjectDispatchSpec::create_flush(
    &image_ctx, OBJECT_DISPATCH_LAYER_NONE, m_flush_source, journal_tid,
    this->m_trace, ctx);
  // 捕获待发请求，前置通知只负责触发下发。
  ctx = new LambdaContext([object_dispatch_spec](int r) {
      // 最终结果由对象刷新回调报告。
      object_dispatch_spec->send();
    });

  // ensure all in-flight IOs are settled if non-user flush request
  // 只有回写来源直接下发，用户刷新也会走下面的等待路径。
  if (m_flush_source == FLUSH_SOURCE_WRITEBACK) {
    // 立即触发发送回调，此时对象层尚未报告刷新完成。
    ctx->complete(0);
  } else {
    // 把回调挂到更早的在途操作上，没有前序操作时异步投递。
    aio_comp->async_op.flush(ctx);
  }

  // might be flushing during image shutdown
  // 关闭镜像期间计数器可能已释放，跳过统计不影响刷新。
  if (image_ctx.perfcounter != nullptr) {
    image_ctx.perfcounter->inc(l_librbd_flush);
  }
}

// 重复写按镜像范围和原始模式记录一次日志事件。
template <typename I>
uint64_t ImageWriteSameRequest<I>::append_journal_event() {
  I &image_ctx = this->m_image_ctx;

  // 没有目标区间时不能记录模式写。
  ceph_assert(!this->m_image_extents.empty());
  // 日志保留模式，具体对象是否展开由分段结果决定。
  return image_ctx.journal->append_write_same_event(
    this->m_image_extents, m_data_bl, false);
}

// 根据每段在模式中的起点选择重复写或普通写。
template <typename I>
ObjectDispatchSpec *ImageWriteSameRequest<I>::create_object_request(
    const LightweightObjectExtent &object_extent, IOContext io_context,
    uint64_t journal_tid, bool single_extent, Context *on_finish) {
  I &image_ctx = this->m_image_ctx;

  bufferlist bl;
  ObjectDispatchSpec *req;

  // 所有缓冲段的起点和长度都按模式长度对齐时可直接重复。
  if (util::assemble_write_same_extent(object_extent, m_data_bl, &bl, false)) {
    // 复制缓冲映射供下层需要展开模式时使用。
    auto buffer_extents{object_extent.buffer_extents};

    // 同时传递目标总长度和一份模式数据，两者可以不同。
    req = ObjectDispatchSpec::create_write_same(
      &image_ctx, OBJECT_DISPATCH_LAYER_NONE, object_extent.object_no,
      object_extent.offset, object_extent.length, std::move(buffer_extents),
      std::move(bl), io_context, m_op_flags, journal_tid,
      this->m_trace, on_finish);
    return req;
  }
  // 未对齐时辅助函数已按模式相位展开数据，改发普通写。
  req = ObjectDispatchSpec::create_write(
    &image_ctx, OBJECT_DISPATCH_LAYER_NONE, object_extent.object_no,
    object_extent.offset, std::move(bl), io_context, m_op_flags, 0,
    std::nullopt, journal_tid, this->m_trace, on_finish);
  return req;
}

// 按目标逻辑字节数统计重复写，模式本身可能更短。
template <typename I>
void ImageWriteSameRequest<I>::update_stats(size_t length) {
  I &image_ctx = this->m_image_ctx;
  image_ctx.perfcounter->inc(l_librbd_ws);
  image_ctx.perfcounter->inc(l_librbd_ws_bytes, length);
}

// 将预期值和新值共同记录，供重放时执行同一条件写。
template <typename I>
uint64_t ImageCompareAndWriteRequest<I>::append_journal_event() {
  I &image_ctx = this->m_image_ctx;

  uint64_t tid = 0;
  // 该日志接口只接收一对起点和长度，要求单个镜像区间。
  ceph_assert(this->m_image_extents.size() == 1);
  auto &extent = this->m_image_extents.front();
  // 用同一范围绑定比较数据和写入数据。
  tid = image_ctx.journal->append_compare_and_write_event(extent.first,
                                                          extent.second,
                                                          m_cmp_bl,
                                                          m_bl,
                                                          false);

  return tid;
}

// 按同一组缓冲映射组装新值和预期值。
template <typename I>
void ImageCompareAndWriteRequest<I>::assemble_extent(
    const LightweightObjectExtent &object_extent, bufferlist *bl,
    bufferlist *cmp_bl) {
  // 每轮从两个输入中抽取相同的字节位置。
  for (auto q = object_extent.buffer_extents.begin();
       q != object_extent.buffer_extents.end(); ++q) {
    bufferlist sub_bl;
    // 先把成功匹配后要写入的片段接到新值末尾。
    sub_bl.substr_of(m_bl, q->first, q->second);
    bl->claim_append(sub_bl);

    bufferlist sub_cmp_bl;
    // 再取同一位置的预期值，保持逐字节对应。
    sub_cmp_bl.substr_of(m_cmp_bl, q->first, q->second);
    cmp_bl->claim_append(sub_cmp_bl);
  }
}

// 将比较和写入绑定为一个对象操作，避免分开发送。
template <typename I>
ObjectDispatchSpec *ImageCompareAndWriteRequest<I>::create_object_request(
    const LightweightObjectExtent &object_extent, IOContext io_context,
    uint64_t journal_tid, bool single_extent, Context *on_finish) {
  I &image_ctx = this->m_image_ctx;

  bufferlist bl;
  bufferlist cmp_bl;
  // 按对象顺序准备长度对应的两条缓冲链。
  assemble_extent(object_extent, &bl, &cmp_bl);
  // 先传预期值再传新值，失配位置由实际执行比较的对象层回填。
  auto req = ObjectDispatchSpec::create_compare_and_write(
    &image_ctx, OBJECT_DISPATCH_LAYER_NONE, object_extent.object_no,
    object_extent.offset, std::move(cmp_bl), std::move(bl), io_context,
    m_mismatch_offset, m_op_flags, journal_tid, this->m_trace, on_finish);
  return req;
}

// 比较写按目标范围计量，比较缓冲不重复计入字节数。
template <typename I>
void ImageCompareAndWriteRequest<I>::update_stats(size_t length) {
  I &image_ctx = this->m_image_ctx;
  image_ctx.perfcounter->inc(l_librbd_cmp);
  image_ctx.perfcounter->inc(l_librbd_cmp_bytes, length);
}

// 比较写不允许拆成多个独立提交的对象操作。
template <typename I>
int ImageCompareAndWriteRequest<I>::prune_object_extents(
    LightweightObjectExtents* object_extents) const {
  // 多个映射片段无法由这里的一次对象比较写覆盖。
  if (object_extents->size() > 1)
    return -EINVAL;

  I &image_ctx = this->m_image_ctx;
  // 取布局的条带单元字节数，检查对象内的边界。
  uint64_t su = image_ctx.layout.stripe_unit;
  // 此处直接取首段，依赖输入映射后至少保留一个片段。
  auto& object_extent = object_extents->front();
  // 先排除零单元，再检查段尾是否越界，恰好到边界仍有效。
  if (su == 0 || (object_extent.offset % su + object_extent.length > su))
    return -EINVAL;

  // 保持原范围，后续可直接追加日志并下发。
  return 0;
}

// 接管查询范围和快照序列，最终差异仍写回外部结果表。
template <typename I>
ImageListSnapsRequest<I>::ImageListSnapsRequest(
    I& image_ctx, AioCompletion* aio_comp, Extents&& image_extents,
    ImageArea area, SnapIds&& snap_ids, int list_snaps_flags,
    SnapshotDelta* snapshot_delta, const ZTracer::Trace& parent_trace)
  : ImageRequest<I>(image_ctx, aio_comp, std::move(image_extents), area,
                    "list-snaps", parent_trace),
    m_snap_ids(std::move(snap_ids)), m_list_snaps_flags(list_snaps_flags),
    m_snapshot_delta(snapshot_delta) {
}

// 按对象编号合并查询，再通过两级完成对象还原镜像差异。
template <typename I>
void ImageListSnapsRequest<I>::send_request() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // map image extents to object extents
  auto &image_extents = this->m_image_extents;
  // 每个对象编号对应一组对象内字节区间。
  std::map<uint64_t, Extents> object_number_extents;
  // 逐段映射镜像范围，同一对象可能由多段共同命中。
  for (auto& image_extent : image_extents) {
    // 空区间不会新增待查询的对象。
    if (image_extent.second == 0) {
      continue;
    }

    striper::LightweightObjectExtents object_extents;
    // 查询只需对象位置，不需要记录用户缓冲偏移。
    io::util::area_to_object_extents(&image_ctx, image_extent.first,
                                     image_extent.second, this->m_image_area, 0,
                                     &object_extents);
    // 将各片段归入对应对象，避免按条带重复发起快照查询。
    for (auto& object_extent : object_extents) {
      object_number_extents[object_extent.object_no].emplace_back(
        object_extent.offset, object_extent.length);
    }
  }

  // reassemble the deltas back into image-extents when complete
  auto aio_comp = this->m_aio_comp;
  // 外层只等待一次汇总，避免在反向映射前通知调用方。
  aio_comp->set_request_count(1);
  // 汇总回调持有所有对象的临时差异表。
  auto assemble_ctx = new C_AssembleSnapshotDeltas<I>(
    &image_ctx, aio_comp, m_snapshot_delta);
  // 内层通用完成对象收齐结果后才调用汇总回调。
  auto sub_aio_comp = AioCompletion::create_and_start<
    Context, &Context::complete>(assemble_ctx, get_image_ctx(&image_ctx),
                                 AIO_TYPE_GENERIC);

  // issue the requests
  // 空集合也会排队完成内层请求，此时不会进入对象层校验快照数量。
  sub_aio_comp->set_request_count(object_number_extents.size());
  // 每轮移动一个对象的全部范围，快照序列则需分别复制。
  for (auto& oe : object_number_extents) {
    ldout(cct, 20) << data_object_name(&image_ctx, oe.first) << " "
                   << oe.second << dendl;
    // 对象回调只归还内层计数，不直接完成外层请求。
    auto ctx = new C_AioRequest(sub_aio_comp);
    // 将该对象专属的差异槽位交给查询，避免并发写同一张结果表。
    auto req = ObjectDispatchSpec::create_list_snaps(
      &image_ctx, OBJECT_DISPATCH_LAYER_NONE, oe.first, std::move(oe.second),
      SnapIds{m_snap_ids}, m_list_snaps_flags, this->m_trace,
      assemble_ctx->get_snapshot_delta(oe.first), ctx);
    // 下发后由最后一个内层完成通知触发坐标转换。
    req->send();
  }
}

} // namespace io
} // namespace librbd

template class librbd::io::ImageRequest<librbd::ImageCtx>;
template class librbd::io::ImageReadRequest<librbd::ImageCtx>;
template class librbd::io::AbstractImageWriteRequest<librbd::ImageCtx>;
template class librbd::io::ImageWriteRequest<librbd::ImageCtx>;
template class librbd::io::ImageDiscardRequest<librbd::ImageCtx>;
template class librbd::io::ImageFlushRequest<librbd::ImageCtx>;
template class librbd::io::ImageWriteSameRequest<librbd::ImageCtx>;
template class librbd::io::ImageCompareAndWriteRequest<librbd::ImageCtx>;
template class librbd::io::ImageListSnapsRequest<librbd::ImageCtx>;
