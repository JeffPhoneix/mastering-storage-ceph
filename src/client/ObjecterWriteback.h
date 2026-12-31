// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OSDC_OBJECTERWRITEBACKHANDLER_H
#define CEPH_OSDC_OBJECTERWRITEBACKHANDLER_H

#include "osdc/Objecter.h"
#include "osdc/WritebackHandler.h"

// 把 ObjectCacher 已按条带拆好的对象区间交给 Objecter，完成时再回到客户端锁内。
class ObjecterWriteback : public WritebackHandler {
 public:
  // Client 同时把这把锁交给缓存，三个指针都由外部管理。
  ObjecterWriteback(Objecter *o, Finisher *fin, ceph::mutex *lock)
    : m_objecter(o),
      m_finisher(fin),
      m_lock(lock) { }
  // 销毁适配器不会停止完成队列或等待在途请求。
  ~ObjecterWriteback() override {}

  // 读取指定快照下的对象字节，结果填入缓存提供的 pbl。
  void read(const object_t& oid, uint64_t object_no,
		    const object_locator_t& oloc, uint64_t off, uint64_t len,
		    snapid_t snapid, bufferlist *pbl, uint64_t trunc_size,
		    __u32 trunc_seq, int op_flags,
                    const ZTracer::Trace &parent_trace,
                    Context *onfinish) override {
    // oid 和 oloc 已确定对象及位置，截断大小与序号随读下发，操作标志固定传零。
    m_objecter->read_trunc(oid, oloc, off, len, snapid, pbl, 0,
			   trunc_size, trunc_seq,
			   // 外层把结果排入 Finisher，内层取锁后才由缓存按读事务号核对仍在等待的数据。
			   new C_OnFinisher(new C_Lock(m_lock, onfinish),
					    m_finisher));
  }

  // 返回假使缓存不会因猜测发生写时复制而清除对象的完整标记。
  bool may_copy_on_write(const object_t& oid, uint64_t read_off,
				 uint64_t read_len, snapid_t snapid) override {
    return false;
  }

  // 单段写提交后返回事务号，缓存用它标记正在发送的区间。
  ceph_tid_t write(const object_t& oid, const object_locator_t& oloc,
			   uint64_t off, uint64_t len,
			   const SnapContext& snapc, const bufferlist &bl,
			   ceph::real_time mtime, uint64_t trunc_size,
			   __u32 trunc_seq, ceph_tid_t journal_tid,
                           const ZTracer::Trace &parent_trace,
			   Context *oncommit) override {
    // 携带写快照上下文、修改时间和截断信息，接口中的日志事务号不传给 Objecter。
    return m_objecter->write_trunc(oid, oloc, off, len, snapc, bl, mtime, 0,
				   trunc_size, trunc_seq,
				   // 完成队列取回客户端锁后才交付结果，使缓存有机会先登记返回的事务号。
				   new C_OnFinisher(new C_Lock(m_lock,
							       oncommit),
						    m_finisher));
  }

  // 允许缓存把同一对象上不连续的脏区间合为一次提交。
  bool can_scattered_write() override { return true; }
  // 将基类的写接口引入当前作用域，下面的重载接收多个区间。
  using WritebackHandler::write;
  // 多段写共享一个对象位置、一个快照上下文和一次提交回调。
  ceph_tid_t write(const object_t& oid, const object_locator_t& oloc,
                           std::vector<std::pair<uint64_t, bufferlist> >& io_vec,
			   const SnapContext& snapc, ceph::real_time mtime,
			   uint64_t trunc_size, __u32 trunc_seq,
			   Context *oncommit) override {
    // 先收集子操作，循环内不单独发送请求。
    ObjectOperation op;
    // 每段的偏移按对象内字节计算，长度取自该段缓冲区。
    for (auto& [offset, bl] : io_vec)
      op.write(offset, bl, trunc_size, trunc_seq);

    // 一次 mutate 返回的事务号会记到本批所有参与回写的缓存段。
    return m_objecter->mutate(oid, oloc, op, snapc, mtime, 0,
			      // 缓存只处理仍匹配该事务号的在途段，成功转干净，出错重新标脏。
			      new C_OnFinisher(new C_Lock(m_lock, oncommit),
					       m_finisher));
  }

 private:
  // 借用 Client 的对象请求入口定位并提交读写。
  Objecter *m_objecter;
  // 承接 Objecter 的完成结果，延后执行缓存回调。
  Finisher *m_finisher;
  // 与 ObjectCacher 共用 client_lock，串行化发送记账和完成更新。
  ceph::mutex *m_lock;
};

#endif
