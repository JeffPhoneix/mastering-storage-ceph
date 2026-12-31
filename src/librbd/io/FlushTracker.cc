// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/FlushTracker.h"
#include "include/container_ios.h"
#include "common/dout.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::FlushTracker: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace io {

// 为每个使用跟踪器的调度层单独构造登记锁。
template <typename I>
FlushTracker<I>::FlushTracker(I* image_ctx)
  : m_image_ctx(image_ctx),
    m_lock(ceph::make_shared_mutex(
      util::unique_lock_name("librbd::io::FlushTracker::m_lock", this))) {
}

// 析构时检查关闭或正常完成路径已清空等待表。
template <typename I>
FlushTracker<I>::~FlushTracker() {
  // 在锁内检查，避免与摘取等待者的路径交错。
  std::unique_lock locker{m_lock};
  ceph_assert(m_flush_contexts.empty());
}

// 关闭时统一接走等待者，即使仍有登记的操作也放行。
template <typename I>
void FlushTracker<I>::shut_down() {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 独占等待表，避免正常结束路径同时领取同一回调。
  std::unique_lock locker{m_lock};
  Contexts flush_ctxs;
  // 按边界顺序收集每批回调。
  for (auto& [flush_tid, ctxs] : m_flush_contexts) {
    flush_ctxs.insert(flush_ctxs.end(), ctxs.begin(), ctxs.end());
  }
  // 清空共享表后，迟到的结束通知不会重复交付。
  m_flush_contexts.clear();
  // 在回调可能重入本层之前解锁。
  locker.unlock();

  // 逐个通知关闭时取出的等待者继续调度。
  for (auto ctx : flush_ctxs) {
    ctx->complete(0);
  }
}

// 为请求在当前层建立一次可由刷新观察的登记。
template <typename I>
uint64_t FlushTracker<I>::start_io(uint64_t tid) {
  auto cct = m_image_ctx->cct;

  // 加锁后才分号，刷新不会看到已分号但尚未入集合的请求。
  std::unique_lock locker{m_lock};
  // 重复键仍消耗候选号，但插入返回原有映射。
  auto [it, inserted] = m_tid_to_flush_tid.insert({tid, ++m_next_flush_tid});
  auto flush_tid = it->second;
  // 集合按实际映射去重，同一请求只需结束一次。
  m_in_flight_flush_tids.insert(flush_tid);
  // 两份索引一致后允许刷新读取边界。
  locker.unlock();

  ldout(cct, 20) << "tid=" << tid << ", flush_tid=" << flush_tid << dendl;
  return flush_tid;
}

// 根据最早未完成的登记决定哪些刷新已能继续。
template <typename I>
void FlushTracker<I>::finish_io(uint64_t tid) {
  auto cct = m_image_ctx->cct;

  // 持锁完成反查、删除和等待队列截取，避免并发重复放行。
  std::unique_lock locker{m_lock};
  auto tid_to_flush_tid_it = m_tid_to_flush_tid.find(tid);
  // 未跟踪或已结束的请求无需再推进边界。
  if (tid_to_flush_tid_it == m_tid_to_flush_tid.end()) {
    return;
  }

  // 保存本层序号后同时删除请求映射和在途记录。
  auto flush_tid = tid_to_flush_tid_it->second;
  m_tid_to_flush_tid.erase(tid_to_flush_tid_it);
  m_in_flight_flush_tids.erase(flush_tid);

  ldout(cct, 20) << "tid=" << tid << ", flush_tid=" << flush_tid << dendl;
  // 空集合用最大值作哨兵，使所有已登记的边界都可通过。
  auto oldest_flush_tid = std::numeric_limits<uint64_t>::max();
  // 仍有在途操作时，最小序号决定最早的阻塞点。
  if (!m_in_flight_flush_tids.empty()) {
    oldest_flush_tid = *m_in_flight_flush_tids.begin();
  }

  // all flushes tagged before the oldest tid should be completed
  Contexts flush_ctxs;
  // 从最小刷新边界开始提取已满足的连续前缀。
  auto flush_contexts_it = m_flush_contexts.begin();
  while (flush_contexts_it != m_flush_contexts.end()) {
    // 边界等于最早在途序号时也必须等待，后面各批同样不能放行。
    if (flush_contexts_it->first >= oldest_flush_tid) {
      ldout(cct, 20) << "pending IOs: [" << m_in_flight_flush_tids << "], "
                     << "pending flushes=" << m_flush_contexts << dendl;
      break;
    }

    auto& ctxs = flush_contexts_it->second;
    // 同一边界的等待者一起移到本地列表。
    flush_ctxs.insert(flush_ctxs.end(), ctxs.begin(), ctxs.end());
    // 删除后沿返回的迭代器继续检查下一批。
    flush_contexts_it = m_flush_contexts.erase(flush_contexts_it);
  }
  // 解锁后才运行可能再次发起调度的回调。
  locker.unlock();

  // 乱序完成可能没有推进最早边界。
  if (!flush_ctxs.empty()) {
    ldout(cct, 20) << "completing flushes: " << flush_ctxs << dendl;
    // 对每个已满足的刷新只报告等待结束，不转发写结果。
    for (auto ctx : flush_ctxs) {
      ctx->complete(0);
    }
  }
}

// 以当前最大在途序号为等待上界，后来登记的操作无需等待。
template <typename I>
void FlushTracker<I>::flush(Context* on_finish) {
  auto cct = m_image_ctx->cct;

  // 取边界和挂入回调共用写锁，防止最后一次结束先行漏唤醒。
  std::unique_lock locker{m_lock};
  // 当前没有在途记录时可直接继续。
  if (m_in_flight_flush_tids.empty()) {
    // 同步完成前先解锁以允许回调重新登记。
    locker.unlock();
    on_finish->complete(0);
    return;
  }

  // 最大在途序号涵盖此时所有较早登记。
  auto flush_tid = *m_in_flight_flush_tids.rbegin();
  // 相同上界的多个刷新共享一次边界判断。
  m_flush_contexts[flush_tid].push_back(on_finish);
  ldout(cct, 20) << "flush_tid=" << flush_tid << ", ctx=" << on_finish << ", "
                 << "flush_contexts=" << m_flush_contexts << dendl;
}

} // namespace io
} // namespace librbd

template class librbd::io::FlushTracker<librbd::ImageCtx>;
