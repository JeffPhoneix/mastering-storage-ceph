// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_WRITE_AROUND_OBJECT_DISPATCH_H
#define CEPH_LIBRBD_CACHE_WRITE_AROUND_OBJECT_DISPATCH_H

#include "librbd/io/ObjectDispatchInterface.h"
#include "include/interval_set.h"
#include "common/ceph_mutex.h"
#include "librbd/io/Types.h"
#include <map>
#include <set>
#include <string>

struct Context;

namespace librbd {

struct ImageCtx;

namespace cache {

// 以对象范围和在途字节数协调提前应答，数据仍由下层直接写入。
template <typename ImageCtxT = ImageCtx>
class WriteAroundObjectDispatch : public io::ObjectDispatchInterface {
public:
  // 打开镜像时为绕写策略创建独立分派实例。
  static WriteAroundObjectDispatch* create(ImageCtxT* image_ctx,
                                           size_t max_dirty,
                                          bool writethrough_until_flush) {
    return new WriteAroundObjectDispatch(image_ctx, max_dirty,
                                         writethrough_until_flush);
  }

  // 同时保存配置上限与首次用户刷新前的生效上限。
  WriteAroundObjectDispatch(ImageCtxT* image_ctx, size_t max_dirty,
                            bool writethrough_until_flush);
  // 析构本身不执行刷新或排空操作。
  ~WriteAroundObjectDispatch() override;

  // 与普通对象缓存占用同一策略层，由打开流程择一注册。
  io::ObjectDispatchLayer get_dispatch_layer() const override {
    return io::OBJECT_DISPATCH_LAYER_CACHE;
  }

  // 根据提前应答的可能性调整缓冲区策略并注册。
  void init();
  // 直接完成关闭通知，本层没有后台缓存线程。
  void shut_down(Context* on_finish) override;

  // 检查各读区间是否需要等相交的写放行。
  bool read(
      uint64_t object_no, io::ReadExtents* extents, IOContext io_context,
      int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
      uint64_t* version, int* object_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 丢弃按目标字节数参与绕写限流。
  bool discard(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      IOContext io_context, int discard_flags,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context**on_finish, Context* on_dispatched) override;

  // 按输入长度检查重叠和容量，实际写仍交给后续层。
  bool write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
      IOContext io_context, int op_flags, int write_flags,
      std::optional<uint64_t> assert_version,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context**on_finish, Context* on_dispatched) override;

  // 重复写以覆盖范围计费，模式数据保留给下层。
  bool write_same(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      io::LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
      IOContext io_context, int op_flags,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context**on_finish, Context* on_dispatched) override;

  // 仅等待重叠写，比较结果必须由后端返回。
  bool compare_and_write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
      ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
      const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
      int* object_dispatch_flags, uint64_t* journal_tid,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 在先前写已下发后放行刷新，完成还需检查更早的在途写。
  bool flush(
      io::FlushSource flush_source, const ZTracer::Trace &parent_trace,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 快照差异查询不参与绕写调度。
  bool list_snaps(
      uint64_t object_no, io::Extents&& extents, io::SnapIds&& snap_ids,
      int list_snap_flags, const ZTracer::Trace &parent_trace,
      io::SnapshotDelta* snapshot_delta, int* object_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override {
    return false;
  }

  // 本层不保存可供失效的数据副本。
  bool invalidate_cache(Context* on_finish) override {
    return false;
  }

  // 不维护对象存在性缓存。
  bool reset_existence_cache(Context* on_finish) override {
    return false;
  }

  // 绕写没有需要在此结算的被覆盖缓存区间。
  void extent_overwritten(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      uint64_t journal_tid, uint64_t new_journal_tid) override {
  }

  // 复制到子镜像之前无需调整快照缓冲区。
  int prepare_copyup(
      uint64_t object_no,
      io::SnapshotSparseBufferlist* snapshot_sparse_bufferlist) override {
    return 0;
  }

private:
  // 已获得区间但尚未取得在途字节额度的请求。
  struct QueuedIO {
    // 分开保存对上应答和继续向下分派的入口。
    QueuedIO(uint64_t length, Context* on_finish, Context* on_dispatched)
      : length(length), on_finish(on_finish), on_dispatched(on_dispatched) {
    }

    // 请求覆盖的对象字节数，放行时计入额度。
    uint64_t length;
    // 原调用方的异步通知，放行后可提前完成。
    Context* on_finish;
    // 恢复实际对象操作的分派回调。
    Context* on_dispatched;
  };

  // 需要等待先前写下发的刷新请求。
  struct QueuedFlush {
    // 将刷新下发与最终通知拆成两个阶段。
    QueuedFlush(Context* on_finish, Context* on_dispatched)
      : on_finish(on_finish), on_dispatched(on_dispatched) {
    }

    // 后端刷新返回且更早写完成后才通知。
    Context* on_finish;
    // 不再有更早的待发写时恢复下层刷新。
    Context* on_dispatched;
  };


  // 由于范围冲突暂停的请求，额外保存起点供重新判断。
  struct BlockedIO : public QueuedIO {
    // 继承长度和回调，普通读等无需提前应答时完成指针为空。
    BlockedIO(uint64_t offset, uint64_t length, Context* on_finish,
              Context* on_dispatched)
      : QueuedIO(length, on_finish, on_dispatched), offset(offset) {
    }

    // 对象内起始字节，与继承的长度共同确定范围。
    uint64_t offset;
  };

  // 按本层序号排列待分配容量的写。
  typedef std::map<uint64_t, QueuedIO> QueuedIOs;
  // 按序号排列尚不能向下发送的刷新。
  typedef std::map<uint64_t, QueuedFlush> QueuedFlushes;

  // 单个对象内按请求序号记录被阻塞的范围。
  typedef std::map<uint64_t, BlockedIO> BlockedObjectIOs;
  // 外层按对象编号隔离不相干的冲突。
  typedef std::map<uint64_t, BlockedObjectIOs> BlockedIOs;

  // 用序号维持一批回调的执行次序。
  typedef std::map<uint64_t, Context*> Contexts;
  // 有序编号集合便于找到最早未结束的请求。
  typedef std::set<uint64_t> Tids;
  // 单个对象上已占用的字节区间并集。
  typedef interval_set<uint64_t> InFlightObjectExtents;
  // 按对象编号查找已经预留的范围。
  typedef std::map<uint64_t, InFlightObjectExtents> InFlightExtents;

  // 借用镜像工作队列和对象分派器。
  ImageCtxT* m_image_ctx;
  // 首次用户刷新后允许的在途字节数。
  size_t m_init_max_dirty;
  // 当前生效的字节上限，零时禁用提前应答。
  size_t m_max_dirty;

  // 将区间预留、容量计数和刷新队列更新置于同一临界区。
  ceph::mutex m_lock;
  // 首次收到用户刷新即置位，不等待其结果。
  bool m_user_flushed = false;

  // 写、被阻塞的普通操作和受跟踪的刷新共用递增序号。
  uint64_t m_last_tid = 0;
  // 已获准发送且尚未收到下层结果的写入字节总数。
  uint64_t m_in_flight_bytes = 0;

  // 用最早的在途写判断哪些刷新可以向上完成。
  Tids m_in_flight_io_tids;
  // 包含容量排队中的预留范围，可能多于已发送的写。
  InFlightExtents m_in_flight_extents;

  // 尚未取得目标区间的绕写请求。
  BlockedIOs m_blocked_ios;
  // 已预留区间、等待字节额度的绕写请求。
  QueuedIOs m_queued_ios;
  // 合并两种未下发写的序号，用于判断刷新能否发送。
  Tids m_queued_or_blocked_io_tids;

  // 读、比较写和强制单元访问写只等待范围，不提前应答。
  BlockedIOs m_blocked_unoptimized_ios;

  // 尚有更早的写未下发，暂存两种刷新回调。
  QueuedFlushes m_queued_flushes;
  // 已放行的刷新按序号保存原完成通知。
  Contexts m_in_flight_flushes;
  // 下层已返回但尚需核对前序写的刷新。
  Contexts m_pending_flushes;
  // 暂存首个绕写负错误，取走时恢复为零。
  int m_pending_flush_error = 0;

  // 只在重叠时截留原请求的继续分派回调。
  bool dispatch_unoptimized_io(uint64_t object_no, uint64_t object_off,
                               uint64_t object_len,
                               io::DispatchResult* dispatch_result,
                               Context* on_dispatched);
  // 为允许提前应答的写预留范围并申请额度。
  bool dispatch_io(uint64_t object_no, uint64_t object_off,
                   uint64_t object_len, int op_flags,
                   io::DispatchResult* dispatch_result, Context** on_finish,
                   Context* on_dispatch);

  // 有冲突返回真，无冲突则当场登记范围。
  bool block_overlapping_io(InFlightObjectExtents* in_flight_object_extents,
                            uint64_t object_off, uint64_t object_len);
  // 释放刚完成的区间，再收集可恢复的普通操作和绕写。
  void unblock_overlapping_ios(uint64_t object_no, uint64_t object_off,
                               uint64_t object_len,
                               Contexts* unoptimized_io_dispatches);

  // 成功时同时登记在途序号和字节数。
  bool can_dispatch_io(uint64_t tid, uint64_t length);

  // 接收后端写结果，释放资源并推进等待中的请求。
  void handle_in_flight_io_complete(int r, uint64_t tid, uint64_t object_no,
                                    uint64_t object_off, uint64_t object_len);
  // 将下层已返回的刷新移入等待最终通知的集合。
  void handle_in_flight_flush_complete(int r, uint64_t tid);

  // 从容量队列按序取出能获得额度的写。
  QueuedIOs collect_ready_ios();
  // 取出所有前序写已获准发送的刷新。
  Contexts collect_ready_flushes();
  // 取出下层已返回且前序写已完成的刷新。
  Contexts collect_finished_flushes();

};

} // namespace cache
} // namespace librbd

extern template class librbd::cache::WriteAroundObjectDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CACHE_WRITE_AROUND_OBJECT_DISPATCH_H
