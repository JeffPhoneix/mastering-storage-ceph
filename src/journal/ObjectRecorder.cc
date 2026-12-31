// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "journal/ObjectRecorder.h"
#include "journal/Future.h"
#include "journal/Utils.h"
#include "include/ceph_assert.h"
#include "include/container_ios.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/Timer.h"
#include "common/errno.h"
#include "cls/journal/cls_journal_client.h"

#define dout_subsys ceph_subsys_journaler
#undef dout_prefix
#define dout_prefix *_dout << "ObjectRecorder: " << this << " " \
                           << __func__ << " (" << m_oid << "): "

using namespace cls::journal;
using std::shared_ptr;

namespace journal {

// 绑定一个分条对象并根据集群最低兼容版本选择追加协议。
ObjectRecorder::ObjectRecorder(librados::IoCtx &ioctx, std::string_view oid,
                               uint64_t object_number, ceph::mutex* lock,
                               ContextWQ *work_queue, Handler *handler,
                               uint8_t order, int32_t max_in_flight_appends)
  : m_oid(oid), m_object_number(object_number),
    m_op_work_queue(work_queue), m_handler(handler),
    // 用对象阶数换算软上限字节数，不预先假定已有对象的真实长度。
    m_order(order), m_soft_max_size(1 << m_order),
    m_max_in_flight_appends(max_in_flight_appends),
    m_lock(lock)
{
  // 复制数据池句柄，异步写期间不依赖传入句柄的寿命。
  m_ioctx.dup(ioctx);
  m_cct = reinterpret_cast<CephContext*>(m_ioctx.cct());
  // 关闭和溢出都需要有效的上层通知入口。
  ceph_assert(m_handler != NULL);

  librados::Rados rados(m_ioctx);
  int8_t require_osd_release = 0;
  // 从集群获取最低兼容版本，决定是否能使用合并追加方法。
  int r = rados.get_min_compatible_osd(&require_osd_release);
  // 查询失败只记错，后续仍按版本变量的值选择路径。
  if (r < 0) {
    ldout(m_cct, 0) << "failed to retrieve min OSD release: "
                    << cpp_strerror(r) << dendl;
  }
  // 低于 Octopus 时将容量检查和普通追加组合提交。
  m_compat_mode = require_osd_release < CEPH_RELEASE_OCTOPUS;

  ldout(m_cct, 20) << dendl;
}

// 校验所有缓冲已结算或交给后继对象。
ObjectRecorder::~ObjectRecorder() {
  ldout(m_cct, 20) << dendl;
  // 未回调的批号和等待迁移的数据都不能遗留。
  ceph_assert(m_pending_buffers.empty());
  ceph_assert(m_in_flight_tids.empty());
  ceph_assert(m_in_flight_appends.empty());
}

// 保存批量条件，到下一次尝试发送时才求值。
void ObjectRecorder::set_append_batch_options(int flush_interval,
                                              uint64_t flush_bytes,
                                              double flush_age) {
  ldout(m_cct, 5) << "flush_interval=" << flush_interval << ", "
                  << "flush_bytes=" << flush_bytes << ", "
                  << "flush_age=" << flush_age << dendl;

  // 槽锁同时保护发送端对三个阈值的读取。
  ceph_assert(ceph_mutex_is_locked(*m_lock));
  m_flush_interval = flush_interval;
  m_flush_bytes = flush_bytes;
  m_flush_age = flush_age;
}

// 将新条目或迁移条目按原顺序接到本对象队尾。
bool ObjectRecorder::append(AppendBuffers &&append_buffers) {
  ldout(m_cct, 20) << "count=" << append_buffers.size() << dendl;

  // 调用方须在选择槽位后一直持锁到入队结束。
  ceph_assert(ceph_mutex_is_locked(*m_lock));

  // 若多条已请求刷写，只需记住最后一条作为发送终点。
  ceph::ref_t<FutureImpl> last_flushed_future;
  // 同批凭据共用一个可定位本对象的入口。
  auto flush_handler = get_flush_handler();
  // 逐条接管凭据并按编码后的实际长度记账。
  for (auto& append_buffer : append_buffers) {
    ldout(m_cct, 20) << *append_buffer.first << ", "
                     << "size=" << append_buffer.second.length() << dendl;
    // 绑定时检查凭据在入队或迁移期间是否已收到刷写请求。
    bool flush_requested = append_buffer.first->attach(flush_handler);
    // 用较后的请求覆盖较早的终点，发送前缀会包含两者。
    if (flush_requested) {
      last_flushed_future = append_buffer.first;
    }

    // 保持条目边界，容量不足时整条留给下一组。
    m_pending_buffers.push_back(append_buffer);
    m_pending_bytes += append_buffer.second.length();
  }

  // 存在等待者就强制尝试发送，否则应用普通限流条件。
  return send_appends(!!last_flushed_future, last_flushed_future);
}

// 选择当前最后一条追加作为整个对象的刷写等待点。
void ObjectRecorder::flush(Context *on_safe) {
  ldout(m_cct, 20) << dendl;

  Future future;
  {
    // 与出队和回调取走批次互斥，避免漏选仍待通知的凭据。
    std::unique_lock locker{*m_lock};

    // if currently handling flush notifications, wait so that
    // we notify in the correct order (since lock is dropped on
    // callback)
    // 条件等待释放槽锁供回调重入，醒后重新检查回调数。
    while (m_in_flight_callbacks > 0) {
      m_in_flight_callbacks_cond.wait(locker);
    }

    // attach the flush to the most recent append
    // 待发尾条比已提交批次更新，优先等待它。
    if (!m_pending_buffers.empty()) {
      future = Future(m_pending_buffers.rbegin()->first);
    // 无待发数据时选批号最大的保留批次及其最后一条。
    } else if (!m_in_flight_appends.empty()) {
      AppendBuffers &append_buffers = m_in_flight_appends.rbegin()->second;
      ceph_assert(!append_buffers.empty());
      future = Future(append_buffers.rbegin()->first);
    }
  }

  // 有尾条时交给工作队列，避免在外层锁内回调追加路径。
  if (future.is_valid()) {
    // cannot be invoked while the same lock context
    m_op_work_queue->queue(new LambdaContext(
      [future, on_safe] (int r) mutable {
        // 凭据沿前驱链催写并在顺序条件满足后通知调用方。
        future.flush(on_safe);
      }));
  } else {
    // 两个队列均空且通知已退出，可直接报告成功。
    on_safe->complete(0);
  }
}

// 响应指定凭据发来的定向刷写。
void ObjectRecorder::flush(const ceph::ref_t<FutureImpl>& future) {
  ldout(m_cct, 20) << "flushing " << *future << dendl;

  // 持槽锁核对凭据当前归属，防止与交接同时发送。
  std::unique_lock locker{*m_lock};
  auto flush_handler = future->get_flush_handler();
  auto my_handler = get_flush_handler();
  // 入口不匹配时不能再从这个旧对象选取发送范围。
  if (flush_handler != my_handler) {
    // if we don't own this future, re-issue the flush so that it hits the
    // correct journal object owner
    // 交回凭据的刷写逻辑重新判断状态。
    future->flush();
    return;
  // 已经进入发送阶段的条目无需再次提交。
  } else if (future->is_flush_in_progress()) {
    return;
  }

  // 仍可写时强制发到目标条目，若触及容量则通知换组。
  if (!m_object_closed && !m_overflowed && send_appends(true, future)) {
    // 通知期间会释放槽锁，先计入正在执行的回调。
    ++m_in_flight_callbacks;
    notify_handler_unlock(locker, true);
  }
}

// 将停写对象的剩余队列整体交给同槽后继。
void ObjectRecorder::claim_append_buffers(AppendBuffers *append_buffers) {
  ldout(m_cct, 20) << dendl;

  // 持槽锁且所有已发批次已收回，才能安全移走队列。
  ceph_assert(ceph_mutex_is_locked(*m_lock));
  ceph_assert(m_in_flight_tids.empty());
  ceph_assert(m_in_flight_appends.empty());
  ceph_assert(m_object_closed || m_overflowed);

  // 逐一解绑旧入口，保留凭据中已经提出的刷写意图。
  for (auto& append_buffer : m_pending_buffers) {
    ldout(m_cct, 20) << "detached " << *append_buffer.first << dendl;
    append_buffer.first->detach();
  }
  // 移动链表节点，不重新编码或重新分配提交序号。
  append_buffers->splice(append_buffers->end(), m_pending_buffers,
                         m_pending_buffers.begin(), m_pending_buffers.end());
}

// 尝试发出剩余数据后封闭本对象的发送路径。
bool ObjectRecorder::close() {
  ceph_assert(ceph_mutex_is_locked(*m_lock));

  ldout(m_cct, 20) << dendl;

  // 封闭之前强制尝试一次，已溢出时数据仍留在队列。
  send_appends(true, {});

  ceph_assert(!m_object_closed);
  // 此后接受的缓冲只能等候迁移。
  m_object_closed = true;

  // 写结果未到齐或通知尚在执行时，改由回调报告关闭。
  if (!m_in_flight_tids.empty() || m_in_flight_callbacks > 0) {
    m_object_closed_notify = true;
    return false;
  }

  // 没有需要等待的工作，上层可同步完成关闭。
  return true;
}

// 根据写结果区分必须迁移的整批数据和可以通知的凭据。
void ObjectRecorder::handle_append_flushed(uint64_t tid, int r) {
  ldout(m_cct, 20) << "tid=" << tid << ", r=" << r << dendl;

  // 在槽锁内同步批次表、限流计数与关闭状态。
  std::unique_lock locker{*m_lock};
  // 即便稍后放锁通知凭据，刷写方也能知道回调未退出。
  ++m_in_flight_callbacks;

  // 每个批号只能收到一次结果，先归还在途请求名额。
  auto tid_iter = m_in_flight_tids.find(tid);
  ceph_assert(tid_iter != m_in_flight_tids.end());
  m_in_flight_tids.erase(tid_iter);

  // 数据表独立于请求集合，溢出时还需保留载荷。
  InFlightAppends::iterator iter = m_in_flight_appends.find(tid);
  ceph_assert(iter != m_in_flight_appends.end());

  bool notify_overflowed = false;
  AppendBuffers append_buffers;
  // 服务端发现对象已满，本批不能当作业务失败直接完成。
  if (r == -EOVERFLOW) {
    ldout(m_cct, 10) << "append overflowed: "
                     << "idle=" << m_in_flight_tids.empty() << ", "
                     << "previous_overflow=" << m_overflowed << dendl;
    // 在此溢出回调收齐最后一个请求时统一重排保留批次。
    if (m_in_flight_tids.empty()) {
      append_overflowed();
    }

    // 已经关闭或已标记溢出时避免重复发起切组。
    if (!m_object_closed && !m_overflowed) {
      notify_overflowed = true;
    }
    // 阻止后续发送继续使用已满对象。
    m_overflowed = true;
  } else {
    // 成功和其他错误都取出本批，稍后将原始状态交给凭据。
    append_buffers.swap(iter->second);
    ceph_assert(!append_buffers.empty());

    // 按条把长度从在途转入本地容量估算，非溢出错误也走此分支。
    for (auto& append_buffer : append_buffers) {
      auto length = append_buffer.second.length();
      m_object_bytes += length;

      ceph_assert(m_in_flight_bytes >= length);
      m_in_flight_bytes -= length;
    }
    ldout(m_cct, 20) << "object_bytes=" << m_object_bytes << dendl;

    // 已移出的批次不再参与溢出重排。
    m_in_flight_appends.erase(iter);
  }
  // 凭据可能触发外层回调，通知期间不能占用槽锁。
  locker.unlock();

  // Flag the associated futures as complete.
  // 只遍历已取出的批次，溢出条目仍等待迁移。
  for (auto& append_buffer : append_buffers) {
    ldout(m_cct, 20) << *append_buffer.first << " marked safe" << dendl;
    // 标记本条写操作返回，最终通知还受前驱完成状态约束。
    append_buffer.first->safe(r);
  }

  // attempt to kick off more appends to the object
  // 重新持锁检查通知期间发生的关闭、溢出和新增排队。
  locker.lock();
  // 有空闲名额时尝试续发，本地容量也可能在这次耗尽。
  if (!m_object_closed && !m_overflowed && send_appends(false, {})) {
    notify_overflowed = true;
  }

  ldout(m_cct, 20) << "pending tids=" << m_in_flight_tids << dendl;

  // notify of overflow if one just occurred or indicate that all in-flight
  // appends have completed on a closed object (or wake up stalled flush
  // requests that was waiting for this strand to complete).
  // 统一处理上层通知并归还回调名额，返回时锁已释放。
  notify_handler_unlock(locker, notify_overflowed);
}

// 按原发送顺序重建下一组要接收的队列。
void ObjectRecorder::append_overflowed() {
  ldout(m_cct, 10) << dendl;

  // 在槽锁内独占保留批次，防止与迁移同时取走条目。
  ceph_assert(ceph_mutex_is_locked(*m_lock));
  ceph_assert(!m_in_flight_appends.empty());

  InFlightAppends in_flight_appends;
  // 先清空对象的在途数据表，使后续交接能核对已收回状态。
  in_flight_appends.swap(m_in_flight_appends);

  AppendBuffers restart_append_buffers;
  // 按批号升序展开，批内也保持原条目顺序。
  for (InFlightAppends::iterator it = in_flight_appends.begin();
       it != in_flight_appends.end(); ++it) {
    restart_append_buffers.insert(restart_append_buffers.end(),
                                  it->second.begin(), it->second.end());
  }

  // 尚未发送的新条目必须排在退回的旧批次之后。
  restart_append_buffers.splice(restart_append_buffers.end(),
                                m_pending_buffers,
                                m_pending_buffers.begin(),
                                m_pending_buffers.end());
  // 队列只供迁移，新对象入队时会重新统计字节数。
  restart_append_buffers.swap(m_pending_buffers);
}

// 从待发队首选取能容纳的连续整条记录，最多投递一个批次。
bool ObjectRecorder::send_appends(bool force, ceph::ref_t<FutureImpl> flush_future) {
  ldout(m_cct, 20) << dendl;

  ceph_assert(ceph_mutex_is_locked(*m_lock));
  // 停写后即使强制刷写也不向旧对象发请求。
  if (m_object_closed || m_overflowed) {
    ldout(m_cct, 20) << "already closed or overflowed" << dendl;
    return false;
  }

  // 没有待发条目无需创建空写操作。
  if (m_pending_buffers.empty()) {
    ldout(m_cct, 20) << "append buffers empty" << dendl;
    return false;
  }

  // 任一启用的阈值达到就强制发送，时间条件只在调用时检查。
  if (!force &&
      ((m_flush_interval > 0 && m_pending_buffers.size() >= m_flush_interval) ||
       (m_flush_bytes > 0 && m_pending_bytes >= m_flush_bytes) ||
       (m_flush_age > 0 && !m_last_flush_time.is_zero() &&
        m_last_flush_time + m_flush_age <= ceph_clock_now()))) {
    ldout(m_cct, 20) << "forcing batch flush" << dendl;
    force = true;
  }

  // start tracking flush time after the first append event
  // 首次有待发数据时建立时间基准，不额外注册定时器。
  if (m_last_flush_time.is_zero()) {
    m_last_flush_time = ceph_clock_now();
  }

  auto max_in_flight_appends = m_max_in_flight_appends;
  // 开启任一批量条件后，普通发送对零上限采用单批并发。
  if (m_flush_interval > 0 || m_flush_bytes > 0 || m_flush_age > 0) {
    // 显式强制发送无需套用这一默认值。
    if (!force && max_in_flight_appends == 0) {
      ldout(m_cct, 20) << "attempting to batch AIO appends" << dendl;
      max_in_flight_appends = 1;
    }
  // 未开启批量条件时负值也按不限制并发处理。
  } else if (max_in_flight_appends < 0) {
    max_in_flight_appends = 0;
  }

  // 非强制请求达上限则保留队列，批量模式下负值也会阻止普通发送。
  if (!force && max_in_flight_appends != 0 &&
      static_cast<int32_t>(m_in_flight_tids.size()) >= max_in_flight_appends) {
    ldout(m_cct, 10) << "max in flight appends reached" << dendl;
    return false;
  }

  librados::ObjectWriteOperation op;
  // 兼容模式先把服务端容量检查放在所有追加子操作之前。
  if (m_compat_mode) {
    client::guard_append(&op, m_soft_max_size);
  }

  size_t append_bytes = 0;
  AppendBuffers append_buffers;
  bufferlist append_bl;
  // 从队首逐条试装，不能越过放不下的条目。
  for (auto it = m_pending_buffers.begin(); it != m_pending_buffers.end(); ) {
    auto& future = it->first;
    auto& bl = it->second;
    // 同时计入已返回、已发送、本批已选及候选条目的字节。
    auto size = m_object_bytes + m_in_flight_bytes + append_bytes + bl.length();
    // 恰好填满时本条仍加入本批，但已需要切组。
    if (size == m_soft_max_size) {
      ldout(m_cct, 10) << "object at capacity (" << size << ") " << *future << dendl;
      m_overflowed = true;
    // 放不下则连同后续条目留在队列，禁止拆开一条日志。
    } else if (size > m_soft_max_size) {
      ldout(m_cct, 10) << "object beyond capacity (" << size << ") " << *future << dendl;
      m_overflowed = true;
      break;
    }

    // 定向强刷包含目标本身，在移出该条后停止。
    bool flush_break = (force && flush_future && flush_future == future);
    ldout(m_cct, 20) << "flushing " << *future << dendl;
    // 先标记凭据已在发送中，防止重复催写。
    future->set_flush_in_progress();

    // 旧协议逐条追加，并提示底层无需长期缓存数据。
    if (m_compat_mode) {
      op.append(bl);
      op.set_op_flags2(CEPH_OSD_OP_FLAG_FADVISE_DONTNEED);
    } else {
      // 新协议把多条编码内容合成一次对象类追加。
      append_bl.append(bl);
    }

    // 将选中条目从待发链表移交给本批，保留凭据关联。
    append_bytes += bl.length();
    append_buffers.push_back(*it);
    it = m_pending_buffers.erase(it);

    // 目标之后的条目可等待下一次发送。
    if (flush_break) {
      ldout(m_cct, 20) << "stopping at requested flush future" << dendl;
      break;
    }
  }

  // 首条就放不下时只返回溢出状态，不投递空操作。
  if (append_bytes > 0) {
    // 实际发送才刷新后续批量判断的时间基准。
    m_last_flush_time = ceph_clock_now();

    // 分配对象内批号，在提交前登记请求及其完整数据。
    uint64_t append_tid = m_append_tid++;
    m_in_flight_tids.insert(append_tid);
    m_in_flight_appends[append_tid].swap(append_buffers);
    // 对应字节由待发转为在途，后续试装不能重复占用空间。
    m_in_flight_bytes += append_bytes;

    ceph_assert(m_pending_bytes >= append_bytes);
    m_pending_bytes -= append_bytes;

    // 新协议由对象类按写入前的实际长度检查软上限并追加。
    if (!m_compat_mode) {
      client::append(&op, m_soft_max_size, append_bl);
    }

    // 完成上下文持有对象引用和批号，以便结果返回后找回凭据。
    auto rados_completion = librados::Rados::aio_create_completion(
      new C_AppendFlush(this, append_tid), utils::rados_ctx_callback);
    // 投递成功只表示请求已受理，异步结果可能仍是溢出。
    int r = m_ioctx.aio_operate(m_oid, rados_completion, &op);
    ceph_assert(r == 0);
    // 释放调用端完成句柄引用，异步路径继续持有请求。
    rados_completion->release();
    ldout(m_cct, 20) << "flushing journal tid=" << append_tid << ", "
                     << "append_bytes=" << append_bytes << ", "
                     << "in_flight_bytes=" << m_in_flight_bytes << ", "
                     << "pending_bytes=" << m_pending_bytes << dendl;
  }

  // 即使本批已发出，恰好填满也要让上层切组。
  return m_overflowed;
}

// 完成一次锁外通知的记账，唤醒等待稳定尾条的刷写方。
void ObjectRecorder::wake_up_flushes() {
  ceph_assert(ceph_mutex_is_locked(*m_lock));
  // 在槽锁下递减，防止等待者错过归零事件。
  --m_in_flight_callbacks;
  // 仍有其他通知在执行时继续阻塞等待者。
  if (m_in_flight_callbacks == 0) {
    m_in_flight_callbacks_cond.notify_all();
  }
}

// 在不持槽锁时向上层报告溢出和关闭，避免倒置总锁与槽锁。
void ObjectRecorder::notify_handler_unlock(
    std::unique_lock<ceph::mutex>& locker, bool notify_overflowed) {
  ceph_assert(ceph_mutex_is_locked(*m_lock));
  ceph_assert(m_in_flight_callbacks > 0);

  // 仅在对象还未关闭时主动要求切组。
  if (!m_object_closed && notify_overflowed) {
    // TODO need to delay completion until after aio_notify completes
    ldout(m_cct, 10) << "overflow" << dendl;
    ceph_assert(m_overflowed);

    // 上层可能在溢出处理内重新锁定此槽并发起关闭。
    locker.unlock();
    m_handler->overflow(this);
    // 重新取锁读取通知期间新登记的关闭请求。
    locker.lock();
  }

  // wake up blocked flush requests
  // 溢出通知已返回，可以归还本次回调占用的名额。
  wake_up_flushes();

  // An overflow notification might have blocked a close. A close
  // notification could lead to the immediate destruction of this object
  // so the object shouldn't be referenced anymore
  bool object_closed_notify = false;
  // 所有写结果到齐后才取走一次性关闭通知。
  if (m_in_flight_tids.empty()) {
    std::swap(object_closed_notify, m_object_closed_notify);
  }
  // 核实确已关闭，再释放槽锁以便上层迁移队列。
  ceph_assert(m_object_closed || !object_closed_notify);
  locker.unlock();

  // 只有异步关闭才需要回报，回报后本对象可能已被替换。
  if (object_closed_notify) {
    ldout(m_cct, 10) << "closed" << dendl;
    m_handler->closed(this);
  }
}

} // namespace journal
