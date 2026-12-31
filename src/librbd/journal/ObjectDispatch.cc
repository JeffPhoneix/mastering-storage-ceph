// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/journal/ObjectDispatch.h"
#include "common/dout.h"
#include "osdc/Striper.h"
#include "librbd/ImageCtx.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/ObjectDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::journal::ObjectDispatch: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace journal {

using librbd::util::data_object_name;
using util::create_context_callback;

namespace {

// 把一次对象请求的最终结果分摊到对应的镜像日志区间。
template <typename I>
struct C_CommitIOEvent : public Context {
  // 提供条带布局以还原镜像范围。
  I* image_ctx;
  // 接收每个区间结果的日志实例。
  Journal<I>* journal;
  // 条带映射中的对象序号。
  uint64_t object_no;
  // 对象内起始字节偏移。
  uint64_t object_off;
  // 本次覆盖的字节总数。
  uint64_t object_len;
  // 原镜像日志事件的事务号。
  uint64_t journal_tid;
  // 保存分发时的重试约定，决定失败能否结算。
  int object_dispatch_flags;
  // 原完成回调，单纯覆盖旧范围时可为空。
  Context* on_finish;

  // 固定本次请求的范围和重试标志以跨越异步分发。
  C_CommitIOEvent(I* image_ctx, Journal<I>* journal, uint64_t object_no,
                  uint64_t object_off, uint64_t object_len,
                  uint64_t journal_tid, int object_dispatch_flags,
                  Context* on_finish)
    : image_ctx(image_ctx), journal(journal), object_no(object_no),
      object_off(object_off), object_len(object_len), journal_tid(journal_tid),
      object_dispatch_flags(object_dispatch_flags), on_finish(on_finish) {
  }

  // 只有终局结果才从日志事件的待完成范围中扣除本次区间。
  void finish(int r) override {
    // don't commit the IO extent if a previous dispatch handler will just
    // retry the failed IO
    // 成功可直接结算，失败且上层将重试时保留待完成范围。
    if (r >= 0 ||
        (object_dispatch_flags &
           io::OBJECT_DISPATCH_FLAG_WILL_RETRY_ON_ERROR) == 0) {
      // 对象内连续字节经条带映射可能落到多个镜像区间。
      auto [image_extents, _] = io::util::object_to_area_extents(
          image_ctx, object_no, {{object_off, object_len}});
      // 逐段交回偏移和长度，日志层会与尚未完成的范围求交。
      for (const auto& extent : image_extents) {
        // 传入原错误码，让日志在所有范围结束后决定是否仍需重放。
        journal->commit_io_event_extent(journal_tid, extent.first,
                                        extent.second, r);
      }
    }

    // 覆盖通知没有上游请求，其余路径仍须把结果交回原回调。
    if (on_finish != nullptr) {
      on_finish->complete(r);
    }
  }
};

} // anonymous namespace

// 绑定镜像布局与该分发层服务的日志。
template <typename I>
ObjectDispatch<I>::ObjectDispatch(I* image_ctx, Journal<I>* journal)
  : m_image_ctx(image_ctx), m_journal(journal) {
}

// 本层无独立追加器，借镜像队列异步报告退出。
template <typename I>
void ObjectDispatch<I>::shut_down(Context* on_finish) {
  // 避免在调用方当前栈内完成分发层拆除。
  m_image_ctx->op_work_queue->queue(on_finish, 0);
}

// 为丢弃请求建立日志先于对象修改的顺序。
template <typename I>
bool ObjectDispatch<I>::discard(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    IOContext io_context, int discard_flags,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 零事务号表示没有日志依赖，无需接管回调。
  if (*journal_tid == 0) {
    // non-journaled IO
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << object_len << dendl;

  // 记录丢弃区间，等对象请求结束才扣减待完成范围。
  *on_finish = new C_CommitIOEvent<I>(m_image_ctx, m_journal, object_no,
                                      object_off, object_len, *journal_tid,
                                      *object_dispatch_flags, *on_finish);
  // 用关联日志的回调适配器转发完成通知。
  *on_finish = create_context_callback<
    Context, &Context::complete>(*on_finish, m_journal);

  // 让分发器在日志等待结束后从下一层继续。
  *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
  // 当前仅接管放行通知，对象丢弃尚未完成。
  wait_or_flush_event(*journal_tid, *object_dispatch_flags, on_dispatched);
  return true;
}

// 按实际写入字节数关联对象写和日志事件。
template <typename I>
bool ObjectDispatch<I>::write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
    IOContext io_context, int op_flags, int write_flags,
    std::optional<uint64_t> assert_version,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 未登记日志的写沿原分发链继续。
  if (*journal_tid == 0) {
    // non-journaled IO
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << data.length() << dendl;

  // 保存数据长度而不取走缓冲区，后续层仍要使用写入内容。
  *on_finish = new C_CommitIOEvent<I>(m_image_ctx, m_journal, object_no,
                                      object_off, data.length(), *journal_tid,
                                      *object_dispatch_flags, *on_finish);
  // 将区间结算接在原完成路径上并关联日志实例。
  *on_finish = create_context_callback<
    Context, &Context::complete>(*on_finish, m_journal);

  // 标明等待完成后继续向下分发。
  *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
  // 等待的是日志安全，写入结果另由完成链回报。
  wait_or_flush_event(*journal_tid, *object_dispatch_flags, on_dispatched);
  return true;
}

// 让重复写的整个目标范围受同一日志事件约束。
template <typename I>
bool ObjectDispatch<I>::write_same(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    io::LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
    IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 无日志事务时不包装重复写的完成回调。
  if (*journal_tid == 0) {
    // non-journaled IO
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << object_len << dendl;

  // 目标总长可大于模式缓冲区，按对象区间长度结算。
  *on_finish = new C_CommitIOEvent<I>(m_image_ctx, m_journal, object_no,
                                      object_off, object_len, *journal_tid,
                                      *object_dispatch_flags, *on_finish);
  // 将重复写的区间回调绑定到对应日志。
  *on_finish = create_context_callback<
    Context, &Context::complete>(*on_finish, m_journal);

  // 保留下层执行重复写的职责。
  *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
  // 依据本次分发标志选择等待或主动刷新。
  wait_or_flush_event(*journal_tid, *object_dispatch_flags, on_dispatched);
  return true;
}

// 对比较后写入操作跟踪可能被修改的字节。
template <typename I>
bool ObjectDispatch<I>::compare_and_write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
    ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
    int* object_dispatch_flags, uint64_t* journal_tid,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  // 没有关联事件时直接保留原比较写路径。
  if (*journal_tid == 0) {
    // non-journaled IO
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << write_data.length()
                 << dendl;

  // 按写入缓冲区长度结算，不把比较数据再计一次。
  *on_finish = new C_CommitIOEvent<I>(m_image_ctx, m_journal, object_no,
                                      object_off, write_data.length(),
                                      *journal_tid, *object_dispatch_flags,
                                      *on_finish);
  // 经适配器向区间回调传递下层比较写结果。
  *on_finish = create_context_callback<
    Context, &Context::complete>(*on_finish, m_journal);

  // 由下一层执行比较并填写失配位置。
  *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
  // 等对应日志安全后再放行有条件写入。
  wait_or_flush_event(*journal_tid, *object_dispatch_flags, on_dispatched);
  return true;
}

// 把对象刷新结果反馈给整条日志刷新事件。
template <typename I>
bool ObjectDispatch<I>::flush(
    io::FlushSource flush_source, const ZTracer::Trace &parent_trace,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 无日志事件时不为对象刷新建立额外依赖。
  if (*journal_tid == 0) {
    // non-journaled IO
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 保存原完成通知，再替换为整条事件的结算回调。
  auto ctx = *on_finish;
  *on_finish = new LambdaContext(
    // 按值捕获事务号，跨越异步等待后无需再访问输入指针。
    [image_ctx=m_image_ctx, ctx, journal_tid=*journal_tid](int r) {
      // 刷新没有待扣减的字节范围，直接回报整个事件。
      image_ctx->journal->commit_io_event(journal_tid, r);
      // 先完成日志记账再把同一结果交还上层。
      ctx->complete(r);
    });

  // 日志刷新之后仍需继续对象层刷新。
  *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
  // 强制使用主动刷新标志，避免仅等待后续批次。
  wait_or_flush_event(*journal_tid, io::OBJECT_DISPATCH_FLAG_FLUSH,
                      on_dispatched);
  return true;
}

// 缓存覆盖使旧范围不再单独下发，需为旧事件补上完成通知。
template <typename I>
void ObjectDispatch<I>::extent_overwritten(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    uint64_t journal_tid, uint64_t new_journal_tid) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << object_no << " " << object_off << "~" << object_len
                 << dendl;

  // 旧范围没有独立请求或重试者，仅需回报日志区间。
  Context *ctx = new C_CommitIOEvent<I>(m_image_ctx, m_journal, object_no,
                                        object_off, object_len, journal_tid, false,
                                        nullptr);
  // 存在替代事件时要等它安全后才能结算旧范围。
  if (new_journal_tid != 0) {
    // ensure new journal event is safely committed to disk before
    // committing old event
    // 新事件的刷新错误也会传给旧范围回调。
    m_journal->flush_event(new_journal_tid, ctx);
  } else {
    // 没有替代事务可等待，直接通过适配器结算。
    ctx = create_context_callback<
      Context, &Context::complete>(ctx, m_journal);
    // 以成功状态解除旧事件对该区间的等待。
    ctx->complete(0);
  }
}

// 在日志安全点唤醒对象分发器。
template <typename I>
void ObjectDispatch<I>::wait_or_flush_event(
    uint64_t journal_tid, int object_dispatch_flags, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "journal_tid=" << journal_tid << dendl;

  // 刷新标志要求推动事件写出，普通等待允许日志继续批处理。
  if ((object_dispatch_flags & io::OBJECT_DISPATCH_FLAG_FLUSH) != 0) {
    // 主动请求刷新并把结果交给分发器。
    m_journal->flush_event(journal_tid, on_dispatched);
  } else {
    // 仅登记安全通知，不额外催促日志写出。
    m_journal->wait_event(journal_tid, on_dispatched);
  }
}

} // namespace journal
} // namespace librbd

template class librbd::journal::ObjectDispatch<librbd::ImageCtx>;
