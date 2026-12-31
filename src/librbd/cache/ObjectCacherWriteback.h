// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_OBJECT_CACHER_WRITEBACK_H
#define CEPH_LIBRBD_CACHE_OBJECT_CACHER_WRITEBACK_H

#include "common/snap_types.h"
#include "osd/osd_types.h"
#include "osdc/WritebackHandler.h"

#include <queue>
#include <unordered_map>

class Context;

namespace librbd {

struct ImageCtx;

namespace cache {

// 把对象缓存的补读、回写和覆盖通知接回镜像的对象分派与日志。
class ObjectCacherWriteback : public WritebackHandler {
public:
  // 读写两端共用的位掩码只覆盖第十二至十五位。
  static const int READ_FLAGS_MASK  = 0xF000;
  // 当前移位量为二十四，与上面的掩码范围不重合。
  static const int READ_FLAGS_SHIFT = 24;

  // 借用对象缓存的互斥锁，使结果发布与入队串行。
  ObjectCacherWriteback(ImageCtx *ictx, ceph::mutex& lock);

  // Note that oloc, trunc_size, and trunc_seq are ignored
  // 在指定快照读取对象内的一段字节，持缓存锁交还结果。
  void read(const object_t& oid, uint64_t object_no,
            const object_locator_t& oloc, uint64_t off, uint64_t len,
            snapid_t snapid, bufferlist *pbl, uint64_t trunc_size,
            __u32 trunc_seq, int op_flags,
            const ZTracer::Trace &parent_trace, Context *onfinish) override;

  // Determine whether a read to this extent could be affected by a
  // write-triggered copy-on-write
  // 按整个对象是否落入父镜像重叠区保守判断复制风险。
  bool may_copy_on_write(const object_t& oid, uint64_t read_off,
                         uint64_t read_len, snapid_t snapid) override;

  // Note that oloc, trunc_size, and trunc_seq are ignored
  // 返回缓存内部写序号，同对象的提交回调按入队顺序执行。
  ceph_tid_t write(const object_t& oid, const object_locator_t& oloc,
                   uint64_t off, uint64_t len,
                   const SnapContext& snapc, const bufferlist &bl,
                   ceph::real_time mtime, uint64_t trunc_size,
                   __u32 trunc_seq, ceph_tid_t journal_tid,
                   const ZTracer::Trace &parent_trace,
                   Context *oncommit) override;
  // 保留基类提供的其他写入重载。
  using WritebackHandler::write;

  // 缓存覆盖旧数据时，按镜像区间衔接新旧日志事件。
  void overwrite_extent(const object_t& oid, uint64_t off,
                        uint64_t len, ceph_tid_t original_journal_tid,
                        ceph_tid_t new_journal_tid) override;

  // 每笔在途写拥有一个队列节点，允许底层乱序返回。
  struct write_result_d {
    // 已收到下层结果时置真，仍可能等待前序写。
    bool done;
    // 完成时保存的返回码，到队首才交给缓存。
    int ret;
    // 使用对象名定位独立的提交队列。
    std::string oid;
    // 仅由按序出队路径完成一次。
    Context *oncommit;
    // 入队时尚无结果，初始零值不能作为完成依据。
    write_result_d(const std::string& oid, Context *oncommit) :
      done(false), ret(0), oid(oid), oncommit(oncommit) {}
  private:
    // 禁止复制节点，避免重复持有同一提交回调。
    write_result_d(const write_result_d& rhs);
    // 禁止赋值覆盖仍待通知的写结果。
    const write_result_d& operator=(const write_result_d& rhs);
  };

private:
  // 持缓存锁取出队首连续完成的节点并依次通知。
  void complete_writes(const std::string& oid);

  // 从零递增的本地写序号，与日志事务号分开。
  ceph_tid_t m_tid;
  // 缓存提交与异步完成共用此锁保护队列和节点状态。
  ceph::mutex& m_lock;
  // 借用镜像布局、快照上下文及下层分派入口。
  librbd::ImageCtx *m_ictx;
  // 按对象名分队，某个对象的慢写不会阻塞其他对象出队。
  std::unordered_map<std::string, std::queue<write_result_d*>> m_writes;
  // 允许写完成回调在锁内发布结果并推进队列。
  friend class C_OrderedWrite;
};

} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_OBJECT_CACHER_WRITEBACK_H
