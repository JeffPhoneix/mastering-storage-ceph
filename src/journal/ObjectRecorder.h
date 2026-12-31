// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_OBJECT_RECORDER_H
#define CEPH_JOURNAL_OBJECT_RECORDER_H

#include "include/utime.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"
#include "common/ceph_mutex.h"
#include "common/RefCountedObj.h"
#include "common/WorkQueue.h"
#include "common/Timer.h"
#include "journal/FutureImpl.h"
#include <list>
#include <map>
#include <set>
#include <boost/noncopyable.hpp>
#include "include/ceph_assert.h"

namespace journal {

// 单个数据对象由槽表、刷写入口和异步回调共同持有。
class ObjectRecorder;
// 复制侵入式指针时增加对象引用。
void intrusive_ptr_add_ref(ObjectRecorder*);
// 引用释放时由对象自身判断能否析构。
void intrusive_ptr_release(ObjectRecorder*);

// 将完成凭据与已编码的整条日志绑定，换组时一起迁移。
typedef std::pair<ceph::ref_t<FutureImpl>, bufferlist> AppendBuffer;
// 链表顺序决定同一分条内的发送和重排顺序。
typedef std::list<AppendBuffer> AppendBuffers;

// 管理单个日志对象的排队、批量发送及溢出交接。
class ObjectRecorder : public RefCountedObject, boost::noncopyable {
public:
  // 上层以同一接收者协调各对象的组切换。
  struct Handler {
    // 允许通过通知接口析构派生实现。
    virtual ~Handler() {
    }
    // 仅异步关闭需要此通知，接收者可立即替换对象。
    virtual void closed(ObjectRecorder *object_recorder) = 0;
    // 报告需要切组的对象，由上层按原组号去重。
    virtual void overflow(ObjectRecorder *object_recorder) = 0;
  };

  // 持槽锁修改条数、字节和时间三个强制发送条件。
  void set_append_batch_options(int flush_interval, uint64_t flush_bytes,
                                double flush_age);

  // 完整对象号可还原组号和槽位。
  inline uint64_t get_object_number() const {
    return m_object_number;
  }
  // 返回本实例持有的数据对象名。
  inline const std::string &get_oid() const {
    return m_oid;
  }

  // 调用者持槽锁入队，返回真表示本次发送发现对象已满。
  bool append(AppendBuffers &&append_buffers);
  // 等待当前尾条及其前驱，空队列可能同步完成。
  void flush(Context *on_safe);
  // 按凭据请求强制发送到指定条目为止。
  void flush(const ceph::ref_t<FutureImpl> &future);

  // 旧对象停止发送且批次已收回后移交待发链表。
  void claim_append_buffers(AppendBuffers *append_buffers);

  // 持槽锁判断是否已关闭且没有未移交的在途批次。
  bool is_closed() const {
    ceph_assert(ceph_mutex_is_locked(*m_lock));
    return (m_object_closed && m_in_flight_appends.empty());
  }
  // 返回假时由后续回调通知上层关闭结束。
  bool close();

  // 提供该对象所属的进程上下文。
  inline CephContext *cct() const {
    return m_cct;
  }

  // 只统计尚在待发链表中的条目，不含已发批次。
  inline size_t get_pending_appends() const {
    // 与发送移出链表的路径互斥，返回瞬时计数。
    std::lock_guard locker{*m_lock};
    return m_pending_buffers.size();
  }

private:
  FRIEND_MAKE_REF(ObjectRecorder);
  // 从上层借用槽锁、工作队列及事件接收者。
  ObjectRecorder(librados::IoCtx &ioctx, std::string_view oid,
                 uint64_t object_number, ceph::mutex* lock,
                 ContextWQ *work_queue, Handler *handler, uint8_t order,
                 int32_t max_in_flight_appends);
  // 析构时不得遗留待发或尚未收回的批次。
  ~ObjectRecorder() override;

  // 尚未收到异步结果的对象内批号集合。
  typedef std::set<uint64_t> InFlightTids;
  // 按批号保存载荷，溢出后仍可按发送顺序重排。
  typedef std::map<uint64_t, AppendBuffers> InFlightAppends;

  // 将凭据的刷写请求路由到当前对象。
  struct FlushHandler : public FutureImpl::FlushHandler {
    // 凭据持有此入口期间保持记录器存活。
    ceph::ref_t<ObjectRecorder> object_recorder;
    // 由记录器核对迁移后是否仍归本对象发送。
    virtual void flush(const ceph::ref_t<FutureImpl> &future) override {
      object_recorder->flush(future);
    }
    // 接管记录器引用，供多个凭据共用一个入口。
    FlushHandler(ceph::ref_t<ObjectRecorder> o) : object_recorder(std::move(o)) {}
  };
  // 为一批异步追加保存对象与批号。
  struct C_AppendFlush : public Context {
    // 回调收尾前对象不能因槽表替换而销毁。
    ceph::ref_t<ObjectRecorder> object_recorder;
    // 用对象内批号找回该次请求中的所有凭据。
    uint64_t tid;
    // 创建完成上下文时固定批次身份。
    C_AppendFlush(ceph::ref_t<ObjectRecorder> o, uint64_t _tid)
        : object_recorder(std::move(o)), tid(_tid) {
    }
    // 将整批共用的结果交还发送端分发。
    void finish(int r) override {
      object_recorder->handle_append_flushed(tid, r);
    }
  };

  // 向单个数据对象投递操作的池句柄副本。
  librados::IoCtx m_ioctx;
  // 当前对象的完整名称。
  std::string m_oid;
  // 跨组的绝对对象编号，实例存活期间不变。
  uint64_t m_object_number;
  // 数据池关联的进程上下文。
  CephContext *m_cct = nullptr;

  // 在原调用栈之外发起尾条刷写的队列。
  ContextWQ *m_op_work_queue;

  // 借用上层的关闭与溢出事件入口。
  Handler *m_handler;

  // 对象额定字节数的以二为底的对数。
  uint8_t m_order;
  // 发送端估算容量和服务端检查所用的软上限。
  uint64_t m_soft_max_size;

  // 触发强制发送的待发条数，零禁用。
  uint32_t m_flush_interval = 0;
  // 触发强制发送的编码字节数，零禁用。
  uint64_t m_flush_bytes = 0;
  // 尝试发送时检查的秒数阈值，零禁用。
  double m_flush_age = 0;
  // 普通发送的并发批数参数，零和负数的解释取决于批量设置。
  int32_t m_max_in_flight_appends;

  // 旧版对象存储服务使用容量检查与追加组成的复合操作。
  bool m_compat_mode;

  /* So that ObjectRecorder::FlushHandler doesn't create a circular reference: */
  // 仅弱引用刷写入口，避免该入口反向持有本对象形成环。
  std::weak_ptr<FlushHandler> m_flush_handler;
  // 在槽锁保护下为同一对象的凭据复用刷写入口。
  auto get_flush_handler() {
    // 尝试提升为强引用，先前的入口可能已经释放。
    auto h = m_flush_handler.lock();
    // 没有存活入口时才创建并缓存新入口。
    if (!h) {
      h = std::make_shared<FlushHandler>(this);
      m_flush_handler = h;
    }
    return h;
  }

  // 指向上层按槽分配的锁，同槽换组时地址保持不变。
  mutable ceph::mutex* m_lock;
  // 暂未发送的整条记录，溢出收回的批次排在新追加之前。
  AppendBuffers m_pending_buffers;
  // 待发编码字节计数，迁移后由新对象重新累加。
  uint64_t m_pending_bytes = 0;
  // 首次尝试建立时间基准，实际发送后刷新。
  utime_t m_last_flush_time;

  // 下一个对象内批号，从零开始递增。
  uint64_t m_append_tid = 0;

  // 用于限流和判定是否收齐所有写回调。
  InFlightTids m_in_flight_tids;
  // 保存尚未正常结算的批次，含等待重排的溢出批次。
  InFlightAppends m_in_flight_appends;
  // 按非溢出回调累计的编码长度，不含服务端填充。
  uint64_t m_object_bytes = 0;

  // 本地触及容量或服务端拒绝后停止向此对象发送。
  bool m_overflowed = false;

  // 已请求关闭，之后入队的条目留给下一组。
  bool m_object_closed = false;
  // 异步关闭须向上层通知一次，由收尾路径取走。
  bool m_object_closed_notify = false;

  // 本实现未在容量估算中使用这块预读缓冲。
  bufferlist m_prefetch_bl;

  // 统计可能在锁外通知凭据或上层的回调。
  uint32_t m_in_flight_callbacks = 0;
  // 回调归零时唤醒等候选择刷写尾条的线程。
  ceph::condition_variable m_in_flight_callbacks_cond;
  // 已发但尚未按非溢出结果核销的编码字节数。
  uint64_t m_in_flight_bytes = 0;

  // 强制模式跳过并发限制，可用指定凭据限制本批末尾。
  bool send_appends(bool force, ceph::ref_t<FutureImpl> flush_sentinel);
  // 按批号结算或保留溢出数据，在锁外完成凭据。
  void handle_append_flushed(uint64_t tid, int r);
  // 将保留批次按原顺序放回待发队首。
  void append_overflowed();

  // 归还一个回调名额，必要时唤醒刷写等待者。
  void wake_up_flushes();
  // 协调溢出与关闭通知，返回时不再持有槽锁。
  void notify_handler_unlock(std::unique_lock<ceph::mutex>& locker,
                             bool notify_overflowed);
};

// 增加记录器自身维护的引用计数。
inline void intrusive_ptr_add_ref(ObjectRecorder* o)
{
  o->get();
}

// 归还引用，最后一位持有者可触发析构。
inline void intrusive_ptr_release(ObjectRecorder* o)
{
  o->put();
}

} // namespace journal

#endif // CEPH_JOURNAL_OBJECT_RECORDER_H
