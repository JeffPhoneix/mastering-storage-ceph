// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "librbd/cache/ObjectCacherWriteback.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "common/ceph_mutex.h"
#include "osdc/Striper.h"
#include "include/Context.h"
#include "include/neorados/RADOS.hpp"
#include "include/rados/librados.hpp"
#include "include/rbd/librbd.hpp"

#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/internal.h"
#include "librbd/ObjectMap.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ObjectDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Utils.h"

#include "include/ceph_assert.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::ObjectCacherWriteback: "

using namespace std;

namespace librbd {
namespace cache {

/**
 * context to wrap another context in a Mutex
 *
 * @param cct cct
 * @param c context to finish
 * @param l mutex to lock
 */
// 为下层读结果恢复对象缓存要求的持锁回调环境。
class C_ReadRequest : public Context {
public:
  // 记住原通知及与缓存共享的互斥锁。
  C_ReadRequest(CephContext *cct, Context *c, ceph::mutex *cache_lock)
    : m_cct(cct), m_ctx(c), m_cache_lock(cache_lock) {
  }
  // 下层数据已装入结果缓冲区或读操作已报错。
  void finish(int r) override {
    ldout(m_cct, 20) << "aio_cb completing " << dendl;
    {
      // 与缓存区间的覆盖和回收串行，避免并发改变回填状态。
      std::lock_guard cache_locker{*m_cache_lock};
      // 交给缓存处理读结果及等待该区间的请求。
      m_ctx->complete(r);
    }
    ldout(m_cct, 20) << "aio_cb finished" << dendl;
  }
private:
  // 回调所用的进程上下文。
  CephContext *m_cct;
  // 缓存提供的读完成通知。
  Context *m_ctx;
  // 借用发起补读的缓存实例所用的锁。
  ceph::mutex *m_cache_lock;
};

// 将可能乱序的底层写结果转为按对象顺序提交的通知。
class C_OrderedWrite : public Context {
public:
  // 回调引用已经排入对象队列的节点。
  C_OrderedWrite(CephContext *cct,
                 ObjectCacherWriteback::write_result_d *result,
                 const ZTracer::Trace &trace, ObjectCacherWriteback *wb)
    : m_cct(cct), m_result(result), m_trace(trace), m_wb_handler(wb) {}
  // 节点的释放由出队路径负责。
  ~C_OrderedWrite() override {}
  // 发布本次结果并检查是否可以连带完成后续写。
  void finish(int r) override {
    ldout(m_cct, 20) << "C_OrderedWrite completing " << m_result << dendl;
    {
      // 与新写入队和其他完成回调共用缓存锁。
      std::lock_guard l{m_wb_handler->m_lock};
      // 同一节点只能接收一次下层结果。
      ceph_assert(!m_result->done);
      // 先在锁内标记就绪并保存成功或错误码。
      m_result->done = true;
      m_result->ret = r;
      // 尝试推进所属对象的队首，返回后节点可能已被释放。
      m_wb_handler->complete_writes(m_result->oid);
    }
    ldout(m_cct, 20) << "C_OrderedWrite finished " << m_result << dendl;
    m_trace.event("finish");
  }
private:
  // 供异步完成阶段使用的进程上下文。
  CephContext *m_cct;
  // 队列持有的写结果，本回调只负责填入。
  ObjectCacherWriteback::write_result_d *m_result;
  // 保留本次回写的跟踪上下文直到下层返回。
  ZTracer::Trace m_trace;
  // 借用负责队列和锁的回写器。
  ObjectCacherWriteback *m_wb_handler;
};

// 等替代数据的日志刷新返回后，结算被覆盖的旧事件区间。
struct C_CommitIOEventExtent : public Context {
  // 通过原镜像访问尚未关闭的日志。
  ImageCtx *image_ctx;
  // 记录被替代的旧事件编号。
  uint64_t journal_tid;
  // 旧事件内待结算范围的镜像字节起点。
  uint64_t offset;
  // 本段被覆盖的字节数。
  uint64_t length;

  // 在异步等待新事件期间保留旧事件及其范围。
  C_CommitIOEventExtent(ImageCtx *image_ctx, uint64_t journal_tid,
                        uint64_t offset, uint64_t length)
    : image_ctx(image_ctx), journal_tid(journal_tid), offset(offset),
      length(length) {
  }

  // 将新事件刷新结果用于旧事件的区间结算。
  void finish(int r) override {
    // all IO operations are flushed prior to closing the journal
    // 日志关闭前必须先排空这些在途操作。
    ceph_assert(image_ctx->journal != nullptr);

    // 刷新失败也传递原错误，不能把它当成成功覆盖。
    image_ctx->journal->commit_io_event_extent(journal_tid, offset, length, r);
  }
};

// 将本地写序号清零，复用调用方持有的缓存锁。
ObjectCacherWriteback::ObjectCacherWriteback(ImageCtx *ictx, ceph::mutex& lock)
  : m_tid(0), m_lock(lock), m_ictx(ictx) {
}

// 对象缓存缺失时从缓存层之后发起单段补读。
void ObjectCacherWriteback::read(const object_t& oid, uint64_t object_no,
                                 const object_locator_t& oloc,
                                 uint64_t off, uint64_t len, snapid_t snapid,
                                 bufferlist *pbl, uint64_t trunc_size,
                                 __u32 trunc_seq, int op_flags,
                                 const ZTracer::Trace &parent_trace,
                                 Context *onfinish)
{
  ZTracer::Trace trace;
  if (parent_trace.valid()) {
    trace.init("", &m_ictx->trace_endpoint, &parent_trace);
    trace.copy_name("cache read " + oid.name);
    trace.event("start");
  }

  // on completion, take the mutex and then call onfinish.
  // 先包住缓存回调，确保下层完成时重新取得缓存锁。
  onfinish = new C_ReadRequest(m_ictx->cct, onfinish, &m_lock);

  // re-use standard object read state machine
  // 给这次补读单独建立完成对象，隔离原镜像请求的计数。
  auto aio_comp = io::AioCompletion::create_and_start(onfinish, m_ictx,
                                                      io::AIO_TYPE_READ);
  // 把结果直接写入缓存指定的列表。
  aio_comp->read_result = io::ReadResult{pbl};
  // 一次补读只等待一个对象请求，读回调会把对象不存在按空洞处理。
  aio_comp->set_request_count(1);

  // 从对象内指定位置读取，结果放在输出列表的零偏移处。
  auto req_comp = new io::ReadResult::C_ObjectReadRequest(
    aio_comp, {{off, len, {{0, len}}}});

  // 复制数据上下文，避免设置快照时改变其他请求的读视图。
  auto io_context = m_ictx->duplicate_data_io_context();
  // 仅显式快照需要覆盖副本中的读快照。
  if (snapid != CEPH_NOSNAP) {
    io_context->set_read_snap(snapid);
  }

  // extract the embedded RBD read flags from the op_flags
  // 掩码保留的位低于右移量，此表达式得到零。
  int read_flags = (op_flags & READ_FLAGS_MASK) >> READ_FLAGS_SHIFT;
  // 清除通用操作标志中的预留位，再交给下层。
  op_flags &= ~READ_FLAGS_MASK;

  // 从对象缓存层之后读取，避免缺失读再次查找自身。
  auto req = io::ObjectDispatchSpec::create_read(
    m_ictx, io::OBJECT_DISPATCH_LAYER_CACHE, object_no, &req_comp->extents,
    io_context, op_flags, read_flags, trace, nullptr, req_comp);
  // 结果先由对象读回调组装，再持锁交还缓存。
  req->send();
}

// 按整个对象的父区重叠判断写入是否可能触发复制。
bool ObjectCacherWriteback::may_copy_on_write(const object_t& oid,
                                              uint64_t read_off,
                                              uint64_t read_len,
                                              snapid_t snapid)
{
  // 共享锁保证读取当前快照和裁剪父区间时镜像关系一致。
  std::shared_lock image_locker(m_ictx->image_lock);
  uint64_t raw_overlap = 0;
  uint64_t object_overlap = 0;
  // 使用镜像当前快照查询重叠字节数，未使用形参中的快照。
  m_ictx->get_parent_overlap(m_ictx->snap_id, &raw_overlap);
  // 没有重叠时无需反算对象的条带映射。
  if (raw_overlap > 0) {
    // 从对象名恢复编号以应用镜像布局。
    uint64_t object_no = oid_to_object_no(oid.name, m_ictx->object_prefix);
    // 将整个对象映射回所属镜像区域，覆盖所有条带。
    auto [parent_extents, area] = io::util::object_to_area_extents(
        m_ictx, object_no, {{0, m_ictx->layout.object_size}});
    // 裁去父镜像范围之外的部分，得到实际重叠字节数。
    object_overlap = m_ictx->prune_parent_extents(parent_extents, area,
                                                  raw_overlap, false);
  }
  // 任一条带重叠即返回真，读区间自身可能并不重叠。
  bool may = object_overlap > 0;
  ldout(m_ictx->cct, 10) << "may_copy_on_write " << oid << " " << read_off
                         << "~" << read_len << " = " << may << dendl;
  return may;
}

// 先登记写入顺序，再把脏数据交给对象缓存之后的分派层。
ceph_tid_t ObjectCacherWriteback::write(const object_t& oid,
                                        const object_locator_t& oloc,
                                        uint64_t off, uint64_t len,
                                        const SnapContext& snapc,
                                        const bufferlist &bl,
                                        ceph::real_time mtime,
                                        uint64_t trunc_size,
                                        __u32 trunc_seq, ceph_tid_t journal_tid,
                                        const ZTracer::Trace &parent_trace,
                                        Context *oncommit)
{
  ZTracer::Trace trace;
  if (parent_trace.valid()) {
    trace.init("", &m_ictx->trace_endpoint, &parent_trace);
    trace.copy_name("writeback " + oid.name);
    trace.event("start");
  }

  // 对象缓存给出名称，下层分派按编号寻址。
  uint64_t object_no = oid_to_object_no(oid.name, m_ictx->object_prefix);

  // 保存提交回调，待同对象前序操作也返回后再通知。
  write_result_d *result = new write_result_d(oid.name, oncommit);
  // 调用方持缓存锁，先入队使异步完成能找到对应位置。
  m_writes[oid.name].push(result);
  ldout(m_ictx->cct, 20) << "write will wait for result " << result << dendl;

  // 复制缓冲列表供下层移动，保留缓存原列表。
  bufferlist bl_copy(bl);

  // 让下层只报告节点结果，由队首决定通知时机。
  Context *ctx = new C_OrderedWrite(m_ictx->cct, result, trace, this);
  // 异步转交以免同步返回时重入已持有的缓存锁。
  ctx = util::create_async_context_callback(*m_ictx, ctx);

  // 用独立上下文承载脏数据形成时的快照信息。
  auto io_context = m_ictx->duplicate_data_io_context();
  // 有写快照时恢复缓存保存的序列号与快照集合。
  if (!snapc.empty()) {
    io_context->set_write_snap_context(
      {{snapc.seq, {snapc.snaps.begin(), snapc.snaps.end()}}});
  }

  // 跳过对象缓存，携带日志编号下发普通写，写入长度由列表给出。
  auto req = io::ObjectDispatchSpec::create_write(
    m_ictx, io::OBJECT_DISPATCH_LAYER_CACHE, object_no, off, std::move(bl_copy),
    io_context, 0, 0, std::nullopt, journal_tid, trace, ctx);
  // 标明这是刷出操作且上层会处理失败重试，避免下层过早结算失败写。
  req->object_dispatch_flags = (
    io::OBJECT_DISPATCH_FLAG_FLUSH |
    io::OBJECT_DISPATCH_FLAG_WILL_RETRY_ON_ERROR);
  // 发送后由有序回调负责把结果交回缓存。
  req->send();

  // 返回供缓存追踪此次写入的序号，首笔为一。
  return ++m_tid;
}


// 旧脏数据被覆盖而不再单独回写时，按范围更新旧日志事件。
void ObjectCacherWriteback::overwrite_extent(const object_t& oid, uint64_t off,
                                             uint64_t len,
                                             ceph_tid_t original_journal_tid,
                                             ceph_tid_t new_journal_tid) {
  ldout(m_ictx->cct, 20) << __func__ << ": " << oid << " "
                         << off << "~" << len << " "
                         << "journal_tid=" << original_journal_tid << ", "
                         << "new_journal_tid=" << new_journal_tid << dendl;

  // 先恢复对象编号，才能把对象内范围转换为镜像地址。
  uint64_t object_no = oid_to_object_no(oid.name, m_ictx->object_prefix);

  // all IO operations are flushed prior to closing the journal
  // 只有已关联旧事件且日志仍打开时才能走此路径。
  ceph_assert(original_journal_tid != 0 && m_ictx->journal != NULL);

  // 单个对象范围可能跨越多条不连续的镜像条带。
  auto [image_extents, _] = io::util::object_to_area_extents(m_ictx, object_no,
                                                             {{off, len}});
  // 逐个结算映射后的镜像区间，不能假定它们连续。
  for (auto it = image_extents.begin(); it != image_extents.end(); ++it) {
    // 替代数据有新日志事件时，旧事件的结算依赖新事件刷新结果。
    if (new_journal_tid != 0) {
      // ensure new journal event is safely committed to disk before
      // committing old event
      // 将旧编号和当前镜像区间交给新事件的刷新回调。
      m_ictx->journal->flush_event(
        new_journal_tid, new C_CommitIOEventExtent(m_ictx,
                                                   original_journal_tid,
                                                   it->first, it->second));
    } else {
      // 没有新事件需要等待，直接以成功结算旧区间。
      m_ictx->journal->commit_io_event_extent(original_journal_tid, it->first,
                                              it->second, 0);
    }
  }
}

// 仅释放指定对象队首连续就绪的结果。
void ObjectCacherWriteback::complete_writes(const std::string& oid)
{
  // 入队、取出和通知都在调用方持有的缓存锁下进行。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 不同对象的写入顺序相互独立。
  std::queue<write_result_d*>& results = m_writes[oid];
  ldout(m_ictx->cct, 20) << "complete_writes() oid " << oid << dendl;
  // 先摘下整批节点，避免回调过程中再依赖原队列引用。
  std::list<write_result_d*> finished;

  // 从最早提交的写开始检查，遇到首个未完成项即停。
  while (!results.empty()) {
    write_result_d *result = results.front();
    // 队尾即使先返回也不能越过尚无结果的队首。
    if (!result->done)
      break;
    // 将节点按原顺序移到待通知列表。
    finished.push_back(result);
    results.pop();
  }

  // 队列耗尽后去掉该对象的索引项。
  if (results.empty())
    m_writes.erase(oid);

  // 依次交还这批节点各自的结果，前一笔失败不跳过后续通知。
  for (std::list<write_result_d*>::iterator it = finished.begin();
       it != finished.end(); ++it) {
    write_result_d *result = *it;
    ldout(m_ictx->cct, 20) << "complete_writes() completing " << result
                           << dendl;
    // 缓存据此更新对应写入的干净或待重试状态。
    result->oncommit->complete(result->ret);
    // 通知已消费，释放该笔写独有的节点。
    delete result;
  }
}

} // namespace cache
} // namespace librbd
