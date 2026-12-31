// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/SimpleSchedulerObjectDispatch.h"
#include "include/neorados/RADOS.hpp"
#include "common/ceph_time.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/Timer.h"
#include "common/errno.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/io/FlushTracker.h"
#include "librbd/io/ObjectDispatchSpec.h"
#include "librbd/io/ObjectDispatcher.h"
#include "librbd/io/Utils.h"

#include <boost/accumulators/accumulators.hpp>
#include <boost/accumulators/statistics/rolling_count.hpp>
#include <boost/accumulators/statistics/rolling_sum.hpp>
#include <boost/accumulators/statistics/stats.hpp>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::SimpleSchedulerObjectDispatch: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace io {

using namespace boost::accumulators;
using ceph::operator<<;
using librbd::util::data_object_name;

// 自动延迟模式要先收满十次下发耗时，后续样本滚动替换最早一项。
static const int LATENCY_STATS_WINDOW_SIZE = 10;

// 整个调度器共用一个窗口，由调度锁串行化采样和读取。
class LatencyStats {
private:
  // 同时维护窗口内样本数和耗时总和，耗时以纳秒记。
  accumulator_set<uint64_t, stats<tag::rolling_count, tag::rolling_sum>> m_acc;

public:
  // 把计数和求和限定在同一个固定大小的窗口内。
  LatencyStats()
    : m_acc(tag::rolling_window::window_size = LATENCY_STATS_WINDOW_SIZE) {
  }

  // 未满窗时普通写直接下发，以便从完成回调继续采样。
  bool is_ready() const {
    return rolling_count(m_acc) == LATENCY_STATS_WINDOW_SIZE;
  }

  // 每次下发完成记一个样本，合并写只按实际下发次数计。
  void add(uint64_t latency) {
    m_acc(latency);
  }

  // 名称虽为平均值，非空时实际返回滚动总和，调用方只再除以二。
  uint64_t avg() const {
    auto count = rolling_count(m_acc);

    // 样本数只用来判断窗口是否为空。
    if (count > 0) {
      return rolling_sum(m_acc);
    }
    // 还没有完成样本时返回零。
    return 0;
  }
};

// 尝试接管同一对象的后续写，拒绝时保留原数据和回调供原请求继续分派。
template <typename I>
bool SimpleSchedulerObjectDispatch<I>::ObjectRequests::try_delay_request(
    uint64_t object_off, ceph::bufferlist&& data, IOContext io_context,
    int op_flags, int object_dispatch_flags, Context* on_dispatched) {
  // 本批已有延迟写时，先检查能否共用一次下发的上下文和操作提示。
  if (!m_delayed_requests.empty()) {
    // 已存上下文为空时拒绝追加，否则要求传入上下文可解引用且值相同。
    // 操作提示不一致、空写或与已有段重叠也会迫使本次写独立下发。
    if (!m_io_context || *m_io_context != *io_context ||
        op_flags != m_op_flags || data.length() == 0 ||
        intersects(object_off, data.length())) {
      // 在修改区间集合前退出，调用方会先发出旧批次。
      return false;
    }
  } else {
    // 第一笔延迟写选定本批上下文，后续比较解引用后的值。
    m_io_context = io_context;
    // 操作提示要求整批一致，不能像分派标志那样取并集。
    m_op_flags = op_flags;
  }

  // 空写没有可登记的字节范围，但仍须单独保留其操作语义。
  if (data.length() == 0) {
    // a zero length write is usually a special case,
    // and we don't want it to be merged with others
    // 前面的兼容性检查保证空写只能作为本批第一笔。
    ceph_assert(m_delayed_requests.empty());
    // 用从零开始、长度为 UINT64_MAX 的哨兵让有效的非空对象区间都判为相交。
    m_delayed_request_extents.insert(0, UINT64_MAX);
  } else {
    // 按对象内起点和字节数登记覆盖范围，允许相邻但禁止重叠。
    m_delayed_request_extents.insert(object_off, data.length());
  }
  // 所有合并段下发时都带上本批累计的分派标志。
  m_object_dispatch_flags |= object_dispatch_flags;

  // 已有段按起点排序，先找能接在新数据右侧的段。
  if (!m_delayed_requests.empty()) {
    // try to merge front to an existing request
    // 新段末字节的下一位置正好等于旧段起点时才能前插。
    auto iter = m_delayed_requests.find(object_off + data.length());
    if (iter != m_delayed_requests.end()) {
      // 映射键不可改，把拼接结果放在更小的新起点下。
      auto new_iter = m_delayed_requests.insert({object_off, {}}).first;
      // 先放低地址数据，再接原段，保持对象字节顺序。
      new_iter->second.data = std::move(data);
      new_iter->second.data.append(std::move(iter->second.data));
      // 原回调随段迁移，新回调追加在末尾，通知顺序可与字节顺序不同。
      new_iter->second.requests = std::move(iter->second.requests);
      new_iter->second.requests.push_back(on_dispatched);
      // 移除旧键，防止同一段被再次下发。
      m_delayed_requests.erase(iter);

      // 新写可能正好填平两段之间的空隙，还要检查左邻。
      if (new_iter != m_delayed_requests.begin()) {
        auto prev = new_iter;
        // 若左邻也相接，由左邻接管刚拼好的段。
        try_merge_delayed_requests(--prev, new_iter);
      }
      // 数据和回调都已转交，本次原请求停止向下分派。
      return true;
    }

    // try to merge back to an existing request
    // 右侧未命中时，从首个起点不小于新偏移的段向左找。
    iter = m_delayed_requests.lower_bound(object_off);
    // 只有存在前驱且当前位置越过目标时才回退，兼顾尾后迭代器。
    if (iter != m_delayed_requests.begin() &&
        (iter == m_delayed_requests.end() || iter->first > object_off)) {
      iter--;
    }
    // 左段末端必须恰好落在新起点，不能填充未写的空洞。
    if (iter != m_delayed_requests.end() &&
        iter->first + iter->second.data.length() == object_off) {
      // 以后缀方式接入数据并保留这笔写的独立完成通知。
      iter->second.data.append(std::move(data));
      iter->second.requests.push_back(on_dispatched);

      auto next = iter;
      // 若后面还有一段，再按延长后的末端检查是否连续。
      if (++next != m_delayed_requests.end()) {
        try_merge_delayed_requests(iter, next);
      }
      // 已并入左段，无须新增下发单元。
      return true;
    }
  }

  // create a new request
  // 没有相邻段也能延迟，在同一对象下另存一个连续区间。
  auto iter = m_delayed_requests.insert({object_off, {}}).first;
  // 转移缓冲区并关联原请求的分派回调，等该区间写完再通知。
  iter->second.data = std::move(data);
  iter->second.requests.push_back(on_dispatched);
  return true;
}

// 把按地址排列且首尾相接的两段收为一次写，保留两边的完成责任。
template <typename I>
void SimpleSchedulerObjectDispatch<I>::ObjectRequests::try_merge_delayed_requests(
    typename std::map<uint64_t, MergedRequests>::iterator &iter1,
    typename std::map<uint64_t, MergedRequests>::iterator &iter2) {
  // 中间有间隔就维持两笔独立写，避免改动空隙中的旧数据。
  if (iter1->first + iter1->second.data.length() != iter2->first) {
    return;
  }

  // 右段字节追加到左段，合并后的起点仍取左键。
  iter1->second.data.append(std::move(iter2->second.data));
  // 把右段每个原请求的通知一起转交给左段。
  iter1->second.requests.insert(iter1->second.requests.end(),
                                iter2->second.requests.begin(),
                                iter2->second.requests.end());
  // 右段已被接管，删除后第二个迭代器失效。
  m_delayed_requests.erase(iter2);
}

// 将每个连续段交给调度层之后的对象层，完成时按段分发结果。
template <typename I>
void SimpleSchedulerObjectDispatch<I>::ObjectRequests::dispatch_delayed_requests(
    I *image_ctx, LatencyStats *latency_stats, ceph::mutex *latency_stats_lock) {
  // 按对象内起点递增下发，间隔分开的段各有自己的返回码。
  for (auto &it : m_delayed_requests) {
    auto offset = it.first;
    auto &merged_requests = it.second;

    // 把回调列表移入异步上下文，使它在对象批次移出索引后仍然有效。
    auto ctx = new LambdaContext(
        [requests=std::move(merged_requests.requests), latency_stats,
         latency_stats_lock, start_time=ceph_clock_now()](int r) {
          // 仅自动模式记录从创建下发回调到完成的耗时，不含排队等待。
          if (latency_stats) {
            // 与准入判断共用调度锁，更新窗口后先解锁再通知原请求。
	    std::lock_guard locker{*latency_stats_lock};
            auto latency = ceph_clock_now() - start_time;
            // 无论成功或失败，每个合并段只追加一次纳秒样本。
            latency_stats->add(latency.to_nsec());
          }
          // 同段原请求共享结果，负错误码也逐个回传，不在此重试。
          for (auto on_dispatched : requests) {
            // 原分派状态已设为完成，回调会走各自的收尾链。
            on_dispatched->complete(r);
          }
        });

    // 从调度层之后续发普通写，跳过已走的缓存和日志层，不携带版本断言或日志序号。
    auto req = ObjectDispatchSpec::create_write(
        image_ctx, OBJECT_DISPATCH_LAYER_SCHEDULER,
        m_object_no, offset, std::move(merged_requests.data), m_io_context,
        m_op_flags, 0, std::nullopt, 0, {}, ctx);

    // 把整批累计的分派位交给下层，再提交这一段。
    req->object_dispatch_flags = m_object_dispatch_flags;
    // 这里只启动下层请求，原写仍要等完成回调。
    req->send();
  }

  // 清零时间标记已发出，队列稍后可跳过仍持有的旧条目。
  m_dispatch_time = {};
}

// 为单个镜像创建冲刷跟踪器和调度锁，并读入固定延迟配置。
template <typename I>
SimpleSchedulerObjectDispatch<I>::SimpleSchedulerObjectDispatch(
    I* image_ctx)
  : m_image_ctx(image_ctx),
    m_flush_tracker(new FlushTracker<I>(image_ctx)),
    m_lock(ceph::make_mutex(librbd::util::unique_lock_name(
      "librbd::io::SimpleSchedulerObjectDispatch::lock", this))),
    m_max_delay(image_ctx->config.template get_val<uint64_t>(
      "rbd_io_scheduler_simple_max_delay")) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 5) << "ictx=" << image_ctx << dendl;

  // 借用镜像提供的定时器及其配套锁，调度器只管理自己的事件。
  I::get_timer_instance(cct, &m_timer, &m_timer_lock);

  // 配置为零时改用耗时窗口推算等待时间。
  if (m_max_delay == 0) {
    m_latency_stats = std::make_unique<LatencyStats>();
  }
}

// 调度器拥有跟踪器，销毁时由跟踪器检查等待通知已清空。
template <typename I>
SimpleSchedulerObjectDispatch<I>::~SimpleSchedulerObjectDispatch() {
  delete m_flush_tracker;
}

// 打开可写镜像且选用 simple 策略后，注册到对象分派链。
template <typename I>
void SimpleSchedulerObjectDispatch<I>::init() {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // add ourself to the IO object dispatcher chain
  m_image_ctx->io_object_dispatcher->register_dispatch(this);
}

// 关闭本层时释放跟踪器中的冲刷等待者，再通知分派器。
template <typename I>
void SimpleSchedulerObjectDispatch<I>::shut_down(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 跟踪器以成功唤醒等待者，此处没有主动下发队列或等待写落盘。
  m_flush_tracker->shut_down();
  on_finish->complete(0);
}

// 读请求只触发冲突检查，数据仍由后续对象层读取。
template <typename I>
bool SimpleSchedulerObjectDispatch<I>::read(
    uint64_t object_no, ReadExtents* extents, IOContext io_context,
    int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
    uint64_t* version, int* object_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " " << extents
                 << dendl;

  // 持锁完成检查和提前下发，避免定时任务在两步之间移走批次。
  std::lock_guard locker{m_lock};
  // 一笔对象读可含多段，逐段对照尚未下发的写范围。
  for (auto& extent : *extents) {
    // 任一段相交就先提交整个对象的延迟写，不等写回调返回。
    if (intersects(object_no, extent.offset, extent.length)) {
      dispatch_delayed_requests(object_no);
      // 对象批次已经移出索引，其余读段无需再查。
      break;
    }
  }

  // 返回假让分派器继续原读，不从延迟数据直接应答。
  return false;
}

// 丢弃前先发同对象的旧写，再用丢弃请求建立新的在途记录。
template <typename I>
bool SimpleSchedulerObjectDispatch<I>::discard(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    IOContext io_context, int discard_flags,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << object_len << dendl;

  // 锁内连续完成旧记录移除和新记录登记。
  std::lock_guard locker{m_lock};
  // 即便丢弃范围与旧写不相交也先下发整批。
  dispatch_delayed_requests(object_no);
  // 空起始时间使丢弃参与冲刷跟踪但不计入延迟统计。
  register_in_flight_request(object_no, {}, on_finish);

  // 丢弃操作本身交给下一层。
  return false;
}

// 区分需独立下发的条件写、可接管的延迟写和新一轮直通写。
template <typename I>
bool SimpleSchedulerObjectDispatch<I>::write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
    IOContext io_context, int op_flags, int write_flags,
    std::optional<uint64_t> assert_version,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << data.length() << dendl;

  // 同一把锁保护准入、序号分配和回调替换，防止完成路径抢先取走批次。
  std::lock_guard locker{m_lock};

  // don't try to batch assert version writes
  // 带版本断言或要求独占创建的写必须由下层独立检查条件。
  if (assert_version.has_value() ||
      (write_flags & OBJECT_WRITE_FLAG_CREATE_EXCLUSIVE) != 0) {
    // 先发旧批次，再让条件写原样通过，此分支不登记新的在途记录。
    dispatch_delayed_requests(object_no);
    return false;
  }

  // 只有成功入批才移走数据并托管原分派回调。
  if (try_delay_write(object_no, object_off, std::move(data), io_context,
                      op_flags, *object_dispatch_flags, on_dispatched)) {

    // 每笔原写单独编号，合并后仍能逐笔解除冲刷等待。
    auto dispatch_seq = ++m_dispatch_seq;
    // 先登记在途，再把对应的注销动作装入最终回调。
    m_flush_tracker->start_io(dispatch_seq);
    *on_finish = new LambdaContext(
      [this, dispatch_seq, ctx=*on_finish](int r) {
        // 先传回原始结果，出错也要在通知之后结束跟踪。
        ctx->complete(r);
        // 最后一个相关序号退出时，跟踪器可唤醒等待的冲刷。
        m_flush_tracker->finish_io(dispatch_seq);
      });

    // 完成态指示未来的分派回调直接收尾，此刻数据可能仍在队列里。
    *dispatch_result = DISPATCH_RESULT_COMPLETE;
    // 已接管原请求，阻止分派器再提交同一份数据。
    return true;
  }

  // 本次无法延迟时先交出旧批次，再为直通写开启新一轮。
  dispatch_delayed_requests(object_no);
  // 记录直通写开始时间，完成时可采样并提前发送后继写。
  register_in_flight_request(object_no, ceph_clock_now(), on_finish);

  // 原请求仍持有数据，继续走下层写路径。
  return false;
}

// 重复写保留模式和映射供下层处理，只作为后续普通写的在途前驱。
template <typename I>
bool SimpleSchedulerObjectDispatch<I>::write_same(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
    IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << object_len << dendl;

  // 锁内先切断旧批次，再发布新的在途序号。
  std::lock_guard locker{m_lock};
  // 先发出该对象积累的普通写，避免与重复写混拼。
  dispatch_delayed_requests(object_no);
  // 跟踪重复写完成，空时间排除此类耗时样本。
  register_in_flight_request(object_no, {}, on_finish);

  // 由后续层执行原重复写。
  return false;
}

// 比较写需保留比较数据和不匹配位置，不能化为普通合并写。
template <typename I>
bool SimpleSchedulerObjectDispatch<I>::compare_and_write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
    ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
    int* object_dispatch_flags, uint64_t* journal_tid,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << cmp_data.length() << dendl;

  // 在锁内将该对象的旧批次替换为比较写的在途记录。
  std::lock_guard locker{m_lock};
  // 先提交旧写，比较操作本身仍留给下层。
  dispatch_delayed_requests(object_no);
  // 登记完成回调但不把比较耗时用于调节等待时间。
  register_in_flight_request(object_no, {}, on_finish);

  // 返回假继续传递原比较条件和结果指针。
  return false;
}

// 冲刷先迫使所有对象交出延迟写，再等跟踪范围内的原请求收尾。
template <typename I>
bool SimpleSchedulerObjectDispatch<I>::flush(
    FlushSource flush_source, const ZTracer::Trace &parent_trace,
    uint64_t* journal_tid, DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  {
    // 持锁遍历对象表，退出作用域后才允许跟踪器同步唤醒下层。
    std::lock_guard locker{m_lock};
    // 提交队列中的写并清除各对象当前记录，序号仍由完成回调注销。
    dispatch_all_delayed_requests();
  }

  // 唤醒后还要继续执行下层冲刷，不能在调度层直接结束。
  *dispatch_result = DISPATCH_RESULT_CONTINUE;
  // 以调用时跟踪器中的最大在途编号为界，无在途项时可立即回调。
  m_flush_tracker->flush(on_dispatched);

  // 本层已接管续发时机，分派循环在此暂停。
  return true;
}

// 在调度锁下查询指定对象尚未下发的写是否覆盖读区间。
template <typename I>
bool SimpleSchedulerObjectDispatch<I>::intersects(
    uint64_t object_no, uint64_t object_off, uint64_t len) const {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  auto cct = m_image_ctx->cct;

  // 没有当前记录就直接判为不相交，已有记录只查延迟部分。
  auto it = m_requests.find(object_no);
  bool intersects = (it != m_requests.end()) &&
      it->second->intersects(object_off, len);

  ldout(cct, 20) << intersects << dendl;

  return intersects;
}

// 仅给已有在途记录的对象积累后续普通写，首次入批时安排唤醒。
template <typename I>
bool SimpleSchedulerObjectDispatch<I>::try_delay_write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
    IOContext io_context, int op_flags, int object_dispatch_flags,
    Context* on_dispatched) {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  auto cct = m_image_ctx->cct;

  // 自动模式先让写直通，直到已有足够的完成样本。
  if (m_latency_stats && !m_latency_stats->is_ready()) {
    ldout(cct, 20) << "latency stats not collected yet" << dendl;
    return false;
  }

  // 以对象号隔离合并范围，找不到记录时由调用方登记首笔直通写。
  auto it = m_requests.find(object_no);
  if (it == m_requests.end()) {
    ldout(cct, 20) << "no pending requests" << dendl;
    return false;
  }

  auto &object_requests = it->second;
  // 由对象批次核对上下文和覆盖范围，失败时仍可用原数据下发。
  bool delayed = object_requests->try_delay_request(
      object_off, std::move(data), io_context, op_flags, object_dispatch_flags,
      on_dispatched);

  ldout(cct, 20) << "delayed: " << delayed << dendl;

  // schedule dispatch on the first request added
  // 只给首笔成功延迟的写定时，后续追加不会延长等待。
  if (delayed && !object_requests->is_scheduled_dispatch()) {
    // 按实时时钟计算绝对唤醒点，供共享定时器使用。
    auto dispatch_time = ceph::real_clock::now();
    // 自动模式使用窗口总纳秒数的一半，整数除法舍去余数。
    if (m_latency_stats) {
      dispatch_time += std::chrono::nanoseconds(m_latency_stats->avg() / 2);
    } else {
      // 非零配置按毫秒加入当前时间。
      dispatch_time += std::chrono::milliseconds(m_max_delay);
    }
    // 先标记批次有效，再按入队顺序排到末尾。
    object_requests->set_scheduled_dispatch(dispatch_time);
    m_dispatch_queue.push_back(object_requests);
    // 仅当此项成为队首才安装事件，队列没有按截止时间重排。
    if (m_dispatch_queue.front() == object_requests) {
      schedule_dispatch_delayed_requests();
    }
  }

  // 返回数据是否已由对象批次接管。
  return delayed;
}

// 冲刷按对象表逐项下发和移除，包含尚无后继写的在途记录。
template <typename I>
void SimpleSchedulerObjectDispatch<I>::dispatch_all_delayed_requests() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 每轮重新取表首，直至本轮所有对象都不再接受追加。
  while (!m_requests.empty()) {
    auto it = m_requests.begin();
    // 有定时标记才提交数据，随后统一移除对象索引。
    dispatch_delayed_requests(it->second);
    m_requests.erase(it);
  }
}

// 跟踪直通请求，并让其完成回调只接管自己这一轮的后继写。
template <typename I>
void SimpleSchedulerObjectDispatch<I>::register_in_flight_request(
    uint64_t object_no, const utime_t &start_time, Context **on_finish) {
  // 调用方持调度锁且已移除同号旧记录，每个对象只允许一条当前记录。
  auto res = m_requests.insert(
      {object_no, std::make_shared<ObjectRequests>(object_no)});
  // 插入失败表示旧记录尚在，不能覆盖其完成归属。
  ceph_assert(res.second);
  auto it = res.first;

  // 分配本层递增序号，交给跟踪器建立冲刷顺序。
  auto dispatch_seq = ++m_dispatch_seq;
  m_flush_tracker->start_io(dispatch_seq);

  // 对象记录和回调保存相同序号，用于识别迟到的完成事件。
  it->second->set_dispatch_seq(dispatch_seq);
  // 保留原完成链并按值捕获对象号、序号和采样起点。
  *on_finish = new LambdaContext(
    [this, object_no, dispatch_seq, start_time, ctx=*on_finish](int r) {
      // 先在调度锁外回传结果，原回调执行期间同一对象可能进入新一轮。
      ctx->complete(r);

      // 重新取锁后再更新共享窗口并复查当前记录。
      std::unique_lock locker{m_lock};
      // 只统计提供了非零起点的直通写，失败结果也会采样。
      if (m_latency_stats && start_time != utime_t()) {
        auto latency = ceph_clock_now() - start_time;
        // 转为纳秒后与合并段的样本放进同一窗口。
        m_latency_stats->add(latency.to_nsec());
      }

      // 按对象号重新查表，不能沿用注册时的迭代器。
      auto it = m_requests.find(object_no);
      // 记录消失或序号已换说明旧批次已移走，不能误发新一轮。
      if (it == m_requests.end() ||
          it->second->get_dispatch_seq() != dispatch_seq) {
        ldout(m_image_ctx->cct, 20) << "already dispatched" << dendl;
      } else {
        // 即使前驱报错，也让本轮后继写独立下发并取得自己的结果。
        dispatch_delayed_requests(it->second);
        // 完成后不再向这一轮追加新写。
        m_requests.erase(it);
      }
      // 先释放调度锁，避免跟踪器唤醒冲刷时在锁内重入。
      locker.unlock();

      // 即使批次早被定时器取走，原序号也必须在这里注销。
      m_flush_tracker->finish_io(dispatch_seq);
    });
}

// 按对象号取走当前批次，供冲突请求和定时任务提前下发。
template <typename I>
void SimpleSchedulerObjectDispatch<I>::dispatch_delayed_requests(
    uint64_t object_no) {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  auto cct = m_image_ctx->cct;

  // 持锁重新查表，其他完成路径可能已经清除此项。
  auto it = m_requests.find(object_no);
  // 对象已无记录时直接退出，不重复提交。
  if (it == m_requests.end()) {
    ldout(cct, 20) << "object_no=" << object_no << ": not found" << dendl;
    return;
  }

  // 下发尚未发送的段后移除索引，下次直通请求可重新登记。
  dispatch_delayed_requests(it->second);
  m_requests.erase(it);
}

// 按共享引用下发一轮写，调用者另行负责删除对象表中的记录。
template <typename I>
void SimpleSchedulerObjectDispatch<I>::dispatch_delayed_requests(
    ObjectRequestsRef object_requests) {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  auto cct = m_image_ctx->cct;

  ldout(cct, 20) << "object_no=" << object_requests->get_object_no() << ", "
                 << object_requests->delayed_requests_size() << " requests, "
                 << "dispatch_time=" << object_requests->get_dispatch_time()
                 << dendl;

  // 零时间表示尚未积累延迟写或已经发过，均无需再发。
  if (!object_requests->is_scheduled_dispatch()) {
    return;
  }

  // 合并写异步完成时借用同一把锁更新可选的耗时窗口。
  object_requests->dispatch_delayed_requests(m_image_ctx, m_latency_stats.get(),
                                             &m_lock);

  // 有定时标记的对象必须仍在队列内。
  ceph_assert(!m_dispatch_queue.empty());
  // 只有队首变化才需要重设事件，非队首已清零的项留待以后回收。
  if (m_dispatch_queue.front() == object_requests) {
    // 先弹出已发队首，再为下一有效批次安排定时器。
    m_dispatch_queue.pop_front();
    schedule_dispatch_delayed_requests();
  }
}

// 在调度锁内维护唯一的队首事件，按需取消旧事件并清理失效项。
template <typename I>
void SimpleSchedulerObjectDispatch<I>::schedule_dispatch_delayed_requests() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  auto cct = m_image_ctx->cct;

  // 先持调度锁再取定时器锁，与定时回调对事件指针的修改互斥。
  std::lock_guard timer_locker{*m_timer_lock};

  // 队首提前下发时，旧事件若尚未触发就要撤销。
  if (m_timer_task != nullptr) {
    ldout(cct, 20) << "canceling task " << m_timer_task << dendl;

    // 在定时器锁内取消仍登记的事件，成功后才清空指针。
    bool canceled = m_timer->cancel_event(m_timer_task);
    ceph_assert(canceled);
    m_timer_task = nullptr;
  }

  // 队列已空时不再注册唤醒。
  if (m_dispatch_queue.empty()) {
    ldout(cct, 20) << "nothing to schedule" << dendl;
    return;
  }

  // 队列的共享引用维持队首寿命，弹出后必须重新取指针。
  auto object_requests = m_dispatch_queue.front().get();

  // 连续跳过曾在非队首位置提前下发的批次。
  while (!object_requests->is_scheduled_dispatch()) {
    ldout(cct, 20) << "garbage collecting " << object_requests << dendl;
    // 释放队列持有的引用，旧指针可能随即失效。
    m_dispatch_queue.pop_front();

    // 若剩余项全已失效，就没有下一次唤醒。
    if (m_dispatch_queue.empty()) {
      ldout(cct, 20) << "nothing to schedule" << dendl;
      return;
    }
    // 从新队首继续检查时间标记。
    object_requests = m_dispatch_queue.front().get();
  }

  // 事件只捕获对象号，不保留队首指针或这一轮的序号。
  m_timer_task = new LambdaContext(
    [this, object_no=object_requests->get_object_no()](int r) {
      // 定时器执行回调时已经持有定时器锁。
      ceph_assert(ceph_mutex_is_locked(*m_timer_lock));
      auto cct = m_image_ctx->cct;
      ldout(cct, 20) << "running timer task " << m_timer_task << dendl;

      // 先标记事件已触发，之后重排队首时就不会再次取消它。
      m_timer_task = nullptr;
      // 改投异步执行器，避免持定时器锁反向获取调度锁。
      m_image_ctx->asio_engine->post(
        [this, object_no]() {
          // 异步任务运行时重新加锁，期间原批次可能已被别的路径取走。
          std::lock_guard locker{m_lock};
          // 这里按对象号查当前记录，没有像直通完成回调那样核对序号。
          dispatch_delayed_requests(object_no);
        });
    });

  ldout(cct, 20) << "scheduling task " << m_timer_task << " at "
                 << object_requests->get_dispatch_time() << dendl;

  // 按队首保存的绝对时间注册一次唤醒。
  m_timer->add_event_at(object_requests->get_dispatch_time(), m_timer_task);
}

} // namespace io
} // namespace librbd

// 在此生成生产镜像上下文对应的调度器实现。
template class librbd::io::SimpleSchedulerObjectDispatch<librbd::ImageCtx>;
