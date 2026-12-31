// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OSDC_WRITEBACKHANDLER_H
#define CEPH_OSDC_WRITEBACKHANDLER_H

#include "include/Context.h"
#include "include/types.h"
#include "common/zipkin_trace.h"
#include "osd/osd_types.h"

// ObjectCacher 通过此接口补读和回写对象区间，CephFS 在进入缓存前已由 Striper 把文件范围映射到对象。
// 缓存持锁发起请求，后端须等缓存记完在途状态再持同一把锁回调，CephFS 由 Finisher 调度并取得 client_lock。
class WritebackHandler {
 public:
  // 基类不保存请求状态，具体后端在构造时接入各自的提交队列和缓存锁。
  WritebackHandler() {}
  // Client 通过基类指针持有后端，释放时需调用具体实现的析构函数。
  virtual ~WritebackHandler() {}

  // 为已标记为读入中的缓存块异步读取指定快照，off 和 len 均按对象内字节计。
  // CephFS 用 oid 和 oloc 定位对象，并把对象截断边界及序号交给 read_trunc，RBD 用 object_no 分派并解析 op_flags。
  // pbl 属于 onfinish，后端通过该回调报告结果，缓存对成功短读补零，并按读事务号跳过已被替换的块。
  // 对象不存在时缓存还要判断该结果是否可信，其他负错误码记入匹配的缓存块。
  virtual void read(const object_t& oid, uint64_t object_no,
		    const object_locator_t& oloc, uint64_t off, uint64_t len,
		    snapid_t snapid, ceph::buffer::list *pbl, uint64_t trunc_size,
		    __u32 trunc_seq, int op_flags,
                    const ZTracer::Trace &parent_trace, Context *onfinish) = 0;
  // 允许返回对象不存在时，若写入可能改变读取结果，缓存先提交该对象的脏块，有在途写就等其完成后重试读取。
  // CephFS 返回假，RBD 按整个对象与父镜像的重叠情况判断，返回真时写回调还会在对象从缺失转为存在时撤销完整标记。
  /**
   * check if a given extent read result may change due to a write
   *
   * Check if the content we see at the given read offset may change
   * due to a write to this object.
   *
   * @param oid object
   * @param read_off read offset
   * @param read_len read length
   * @param snapid read snapid
   */
  virtual bool may_copy_on_write(const object_t& oid, uint64_t read_off,
				 uint64_t read_len, snapid_t snapid) = 0;
  // 回写单个脏块的对象内字节区间，沿用写入时的快照上下文和修改时间，CephFS 同时下传截断边界及序号。
  // RBD 用 journal_tid 关联日志事件并沿用父追踪上下文，返回的事务号供缓存识别本次回写。
  // 缓存收到 oncommit 时只更新事务号仍匹配的在途块，成功转为干净并清除日志号，失败重新标脏以待重写。
  virtual ceph_tid_t write(const object_t& oid, const object_locator_t& oloc,
			   uint64_t off, uint64_t len,
			   const SnapContext& snapc,
			   const ceph::buffer::list &bl, ceph::real_time mtime,
			   uint64_t trunc_size, __u32 trunc_seq,
                           ceph_tid_t journal_tid,
                           const ZTracer::Trace &parent_trace,
                           Context *oncommit) = 0;

  // 缓存替换非零日志号前通知后端，旧事件无需再等该字节区间回写，无日志的后端可忽略。
  // RBD 等新事件刷盘后再确认旧事件的对应范围，新日志号为零时直接确认旧范围。
  virtual void overwrite_extent(const object_t& oid, uint64_t off, uint64_t len,
                                ceph_tid_t original_journal_tid,
                                ceph_tid_t new_journal_tid) {}

  // ObjectCacher 构造时记下此能力，默认逐块回写，返回真时后端必须实现下方的批量提交和回调。
  virtual bool can_scattered_write() { return false; }
  // 将同一对象的多段数据合为一次回写，每项给出对象内字节偏移和数据，长度取自各自的缓冲区。
  // 缓存选用批内序号最大的快照上下文和最晚的写入时间，所有区间共用一个事务号和一次 oncommit。
  virtual ceph_tid_t write(const object_t& oid, const object_locator_t& oloc,
			   std::vector<std::pair<uint64_t, ceph::buffer::list> >& io_vec,
			   const SnapContext& snapc, ceph::real_time mtime,
			   uint64_t trunc_size, __u32 trunc_seq,
			   Context *oncommit) {
    // 默认实现既不提交也不回调，零值不能当作回写成功。
    return 0;
  }
};

#endif
