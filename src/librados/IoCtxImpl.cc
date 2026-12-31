// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2012 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <limits.h>

#include "IoCtxImpl.h"

#include "librados/librados_c.h"
#include "librados/AioCompletionImpl.h"
#include "librados/PoolAsyncCompletionImpl.h"
#include "librados/RadosClient.h"
#include "include/ceph_assert.h"
#include "common/valgrind.h"
#include "common/EventTrace.h"

#define dout_subsys ceph_subsys_rados
#undef dout_prefix
#define dout_prefix *_dout << "librados: "

using std::string;
using std::map;
using std::unique_lock;
using std::vector;

namespace bs = boost::system;
namespace ca = ceph::async;
namespace cb = ceph::buffer;

namespace librados {
namespace {

// 接收通知的汇总回复，先交付可能存在的部分数据，再报告最终状态。
struct CB_notify_Finish {
  // 借用客户端环境以记录本次通知的结束信息。
  CephContext *cct;
  // 指向同步等待条件或异步汇合对象，输出写完后才通知它。
  Context *ctx;
  // 保留注册时传入的请求引擎指针，此回调不负责注销。
  Objecter *objecter;
  // 借用长驻请求标识，生命周期由外层通知流程维持。
  Objecter::LingerOp *linger_op;
  // 可选的列表输出，最后接收回复的所有权。
  bufferlist *preply_bl;
  // 可选的裸缓冲区输出，非空回复会为调用者另行分配。
  char **preply_buf;
  // 可独立请求回复字节数，无需同时索取数据指针。
  size_t *preply_buf_len;

  // 保存两种输出形式和最终接收者，异步执行时仍会访问这些地址。
  CB_notify_Finish(CephContext *_cct, Context *_ctx, Objecter *_objecter,
		   Objecter::LingerOp *_linger_op, bufferlist *_preply_bl,
		   char **_preply_buf, size_t *_preply_buf_len)
    : cct(_cct), ctx(_ctx), objecter(_objecter), linger_op(_linger_op),
      preply_bl(_preply_bl), preply_buf(_preply_buf),
      preply_buf_len(_preply_buf_len) {}


  // move-only
  // 禁止复制，避免同一个汇总结果被重复交付。
  CB_notify_Finish(const CB_notify_Finish&) = delete;
  CB_notify_Finish& operator =(const CB_notify_Finish&) = delete;
  // 允许执行器移动保存这份回调。
  CB_notify_Finish(CB_notify_Finish&&) = default;
  CB_notify_Finish& operator =(CB_notify_Finish&&) = default;

  // 即使通知超时，也把已经收到的回复交给用户。
  void operator()(bs::error_code ec, bufferlist&& reply_bl) {
    ldout(cct, 10) << __func__ << " completed notify (linger op "
                   << linger_op << "), ec = " << ec << dendl;

    // pass result back to user
    // NOTE: we do this regardless of what error code we return
    // 只有请求了裸指针才需要准备单独的存储。
    if (preply_buf) {
      // 非空时按实际字节数分配并复制，不追加字符串结束符。
      if (reply_bl.length()) {
        *preply_buf = (char*)malloc(reply_bl.length());
        memcpy(*preply_buf, reply_bl.c_str(), reply_bl.length());
      } else {
        // 空回复明确写回空指针。
        *preply_buf = NULL;
      }
    }
    // 在移动回复前取长度，避免读到移走后的列表。
    if (preply_buf_len)
      *preply_buf_len = reply_bl.length();
    // 列表调用者可直接接收剩余数据，无需再拷贝。
    if (preply_bl)
      *preply_bl = std::move(reply_bl);

    // 将错误转换为整数返回码后唤醒同步方或进入异步汇合。
    ctx->complete(ceph::from_error_code(ec));
  }
};

// 把长驻请求的注销工作转交给客户端执行器。
struct CB_aio_linger_cancel {
  // 经原请求引擎移除登记。
  Objecter *objecter;
  // 强引用保证延迟执行时长驻请求仍然存在。
  boost::intrusive_ptr<Objecter::LingerOp> linger_op;

  // 从完成处理器接过待注销请求的引用。
  CB_aio_linger_cancel(Objecter *_objecter,
                       boost::intrusive_ptr<Objecter::LingerOp> op)
    : objecter(_objecter), linger_op(std::move(op))
  {
  }

  // 执行器运行到此任务时才实际请求注销。
  void operator()() {
    objecter->linger_cancel(linger_op.get());
  }
};

// 统一交付观察注册、撤销与通知结果，按操作类型决定是否保留登记。
struct C_aio_linger_Complete : public Context {
  // 保存用户完成对象供结果发布和回调派发使用。
  AioCompletionImpl *c;
  // 在结束前持有长驻请求，必要时再移交注销任务。
  boost::intrusive_ptr<Objecter::LingerOp> linger_op;
  // 为真时成功也注销，为假时仅失败才注销。
  bool cancel;

  // 把请求引用和成功后的注销策略一起交给完成路径。
  C_aio_linger_Complete(AioCompletionImpl *_c,
                        boost::intrusive_ptr<Objecter::LingerOp> op,
                        bool _cancel)
    : c(_c), linger_op(std::move(op)), cancel(_cancel)
  {
    // 用户提前释放句柄也不能销毁尚待填充的结果。
    c->get();
  }

  // 收到操作结果后分别安排注销和用户通知。
  void finish(int r) override {
    // 成功注册的观察者需继续存活，撤销、通知结束或注册失败则清理。
    if (cancel || r < 0)
      // 延后执行注销并转移强引用，此处不等待注销任务返回。
      boost::asio::defer(c->io->client->finish_strand,
			 CB_aio_linger_cancel(c->io->objecter,
					      std::move(linger_op)));

    // 持锁发布状态和完成位，使等待者看到同一次请求的结果。
    c->lock.lock();
    c->rval = r;
    c->complete = true;
    // 唤醒只等结果的线程，回调可能尚未执行。
    c->cond.notify_all();

    // 任一入口已注册就用同一个任务按顺序派发两者。
    if (c->callback_complete ||
	c->callback_safe) {
      // 在锁内为回调取独立引用，用户代码交给串行执行器。
      boost::asio::defer(c->io->client->finish_strand, CB_AioComplete(c));
    }
    // 释放当前处理器的引用并让等待者取得完成锁。
    c->put_unlock();
  }
};

// 通知的发起应答和汇总回复可乱序到达，第二个到达者负责最终完成。
struct C_aio_notify_Complete : public C_aio_linger_Complete {
  // 这把锁只保护两路到达标记和首个错误，与用户完成锁分开。
  ceph::mutex lock = ceph::make_mutex("C_aio_notify_Complete::lock");
  // 表示已收到发起操作的应答，包括发起失败。
  bool acked = false;
  // 表示汇总回调已处理完回复输出。
  bool finished = false;
  // 初值表示尚无错误，两路都失败时保留先观察到的负值。
  int ret_val = 0;

  // 先保留登记，等两路结果都就绪才切换为注销。
  C_aio_notify_Complete(AioCompletionImpl *_c,
                        boost::intrusive_ptr<Objecter::LingerOp> op)
    : C_aio_linger_Complete(_c, std::move(op), false) {
  }

  // 记录发起状态后把锁交给共同的收尾函数。
  void handle_ack(int r) {
    // invoked by C_aio_notify_Ack
    // 与汇总回调互斥，防止双方都误以为自己先到。
    lock.lock();
    acked = true;
    complete_unlock(r);
  }

  // 覆盖默认完成行为，汇总回复先到时仍要保留对象供应答使用。
  void complete(int r) override {
    // invoked by C_notify_Finish
    // 在同一把锁下登记输出已处理，再检查应答是否已到。
    lock.lock();
    finished = true;
    complete_unlock(r);
  }

  // 每条路径各调用一次，退出时均释放汇合锁。
  void complete_unlock(int r) {
    // 后到的成功或其他错误都不能覆盖首个失败原因。
    if (ret_val == 0 && r < 0) {
      ret_val = r;
    }

    // 两个标记齐全后才允许基类结束并销毁此上下文。
    if (acked && finished) {
      // 在进入基类完成逻辑前放锁，之后不能再依赖本对象存活。
      lock.unlock();
      // 通知只用一次，成功也应移除长驻登记。
      cancel = true;
      // 基类完成入口调用继承的 finish 并回收上下文。
      C_aio_linger_Complete::complete(ret_val);
    } else {
      // 第一条路径只留下状态，等待另一条路径收尾。
      lock.unlock();
    }
  }
};

// 单独接收通知发起应答，避免将它误当成所有观察者的回复。
struct C_aio_notify_Ack : public Context {
  // 客户端环境用于关联应答日志。
  CephContext *cct;
  // 借用汇合对象，后者直到两路均到达才销毁。
  C_aio_notify_Complete *oncomplete;

  // 将这次发起应答与对应汇总回调关联。
  C_aio_notify_Ack(CephContext *_cct,
                   C_aio_notify_Complete *_oncomplete)
    : cct(_cct), oncomplete(_oncomplete)
  {
  }

  // 把发起返回码交给汇合对象，本处理器随后即可销毁。
  void finish(int r) override
  {
    ldout(cct, 10) << __func__ << " linger op " << oncomplete->linger_op << " "
                   << "acked (" << r << ")" << dendl;
    // 若汇总结果已先到，这次调用会结束整个通知。
    oncomplete->handle_ack(r);
  }
};

// 自管理快照增删共用完成逻辑，不进入对象写刷新队列。
struct C_aio_selfmanaged_snap_op_Complete : public Context {
  // 经发起客户端的串行执行器派发用户回调。
  librados::RadosClient *client;
  // 请求期间持有完成对象，保存快照操作结果。
  librados::AioCompletionImpl *c;

  // 绑定客户端与句柄，提交前先增加异步引用。
  C_aio_selfmanaged_snap_op_Complete(librados::RadosClient *client,
                                     librados::AioCompletionImpl *c)
    : client(client), c(c) {
    c->get();
  }

  // 先发布快照操作返回码，再按登记情况安排回调。
  void finish(int r) override {
    // 用完成锁保证结果写入与等待者检查完成位互斥。
    c->lock.lock();
    c->rval = r;
    c->complete = true;
    // 同步等待者无需等用户回调退出。
    c->cond.notify_all();

    // 有任一种回调时才为执行器构造持引用的任务。
    if (c->callback_complete || c->callback_safe) {
      boost::asio::defer(client->finish_strand, librados::CB_AioComplete(c));
    }
    // 结束快照请求对句柄的持有并释放完成锁。
    c->put_unlock();
  }
};

// 分配快照号还需在发布成功前转换并写回编号。
struct C_aio_selfmanaged_snap_create_Complete : public C_aio_selfmanaged_snap_op_Complete {
  // 引擎将分配结果暂存在处理器内，跨过提交函数返回。
  snapid_t snapid;
  // 借用调用方输出地址，失败时保留原值。
  uint64_t *dest_snapid;

  // 将用户输出与基类持有的完成对象绑定。
  C_aio_selfmanaged_snap_create_Complete(librados::RadosClient *client,
                                         librados::AioCompletionImpl *c,
                                         uint64_t *dest_snapid)
    : C_aio_selfmanaged_snap_op_Complete(client, c),
      dest_snapid(dest_snapid) {
  }

  // 先处理编号，再委托基类统一唤醒和释放。
  void finish(int r) override {
    // 失败时临时编号不可用，跳过写回。
    if (r >= 0) {
      *dest_snapid = snapid;
    }
    // 成败都要发布状态，避免调用方一直等待。
    C_aio_selfmanaged_snap_op_Complete::finish(r);
  }
};

} // anonymous namespace
} // namespace librados

// 空构造用于随后填入已有上下文的请求设置。
librados::IoCtxImpl::IoCtxImpl() = default;

// 绑定池、读视图与引擎，默认通知秒数来自客户端配置。
librados::IoCtxImpl::IoCtxImpl(RadosClient *c, Objecter *objecter,
			       int64_t poolid, snapid_t s)
  : client(c), poolid(poolid), snap_seq(s),
    notify_timeout(c->cct->_conf->client_notify_timeout),
    oloc(poolid),
    aio_write_seq(0), objecter(objecter)
{
  // 禁止对象类采用副本读策略时，仅屏蔽本地优先和均衡读两位。
  if (!c->cct->_conf.get_val<bool>("rados_replica_read_policy_on_objclass")) {
    objclass_flags_mask = ~(CEPH_OSD_FLAG_LOCALIZE_READS | CEPH_OSD_FLAG_BALANCE_READS);
  }
}

// 选择后续请求看到的对象版本。
void librados::IoCtxImpl::set_snap_read(snapid_t s)
{
  // 外部传零表示恢复当前视图，内部用专门的无快照值表示。
  if (!s)
    s = CEPH_NOSNAP;
  ldout(client->cct, 10) << "set snap read " << snap_seq << " -> " << s << dendl;
  snap_seq = s;
}

// 先验证整组写快照信息，失败不会部分更新上下文。
int librados::IoCtxImpl::set_snap_write_context(snapid_t seq, vector<snapid_t>& snaps)
{
  ::SnapContext n;
  ldout(client->cct, 10) << "set snap write context: seq = " << seq
			 << " and snaps = " << snaps << dendl;
  // 将序列号和快照列表放进同一个候选上下文。
  n.seq = seq;
  n.snaps = snaps;
  // 序号不能超过最大快照号，非空列表必须严格递减且首项不大于序号。
  if (!n.is_valid())
    return -EINVAL;
  // 只有合法候选才替换后续写请求携带的上下文。
  snapc = n;
  return 0;
}

// 求对象在当前池与命名空间内的哈希位置。
int librados::IoCtxImpl::get_object_hash_position(
    const std::string& oid, uint32_t *hash_position)
{
  // 用有符号宽类型同时容纳完整的无符号哈希和负错误码。
  int64_t r = objecter->get_object_hash_position(poolid, oid, oloc.nspace);
  // 先排除错误再缩窄，防止负值被当成合法位置。
  if (r < 0)
    return r;
  *hash_position = (uint32_t)r;
  return 0;
}

// 请求按当前池的放置组分布换算哈希位置。
int librados::IoCtxImpl::get_object_pg_hash_position(
    const std::string& oid, uint32_t *pg_hash_position)
{
  // 对象名相同时命名空间也参与定位。
  int64_t r = objecter->get_object_pg_hash_position(poolid, oid, oloc.nspace);
  // 失败保留原输出，成功才转换为三十二位位置。
  if (r < 0)
    return r;
  *pg_hash_position = (uint32_t)r;
  return 0;
}

// 在提交给 Objecter 前登记写，使并发刷新能看到已登记但尚未发出的请求。
void librados::IoCtxImpl::queue_aio_write(AioCompletionImpl *c)
{
  // 这份引用保护整个上下文，直到对应写摘链后归还。
  get();
  // 与刷新取边界及完成摘链互斥，序号分配和节点入链必须一起可见。
  std::scoped_lock l{aio_write_list_lock};
  // 完成时按这个指针返回原队列，不能跨上下文登记。
  ceph_assert(c->io == this);
  // 预增使首笔写取得一，零留给不参与刷新的请求。
  c->aio_write_seq = ++aio_write_seq;
  ldout(client->cct, 20) << "queue_aio_write " << this << " completion " << c
			 << " write_seq " << aio_write_seq << dendl;
  // 从尾部加入，队首始终代表最小的未完成写序号。
  aio_write_list.push_back(&c->aio_write_list_item);
}

// 每笔写无论成功失败都摘链，按剩余队首推进刷新。
void librados::IoCtxImpl::complete_aio_write(AioCompletionImpl *c)
{
  ldout(client->cct, 20) << "complete_aio_write " << c << dendl;
  // 普通写从持有本次完成锁的 finish 进入，再取上下文写队列锁。
  aio_write_list_lock.lock();
  // 只允许从登记它的上下文移除节点。
  ceph_assert(c->io == this);
  // 按内嵌节点摘除本次写，允许后发请求先完成。
  c->aio_write_list_item.remove_myself();

  // 从最早的刷新边界开始，后续边界覆盖的写只会更多。
  map<ceph_tid_t, std::list<AioCompletionImpl*> >::iterator waiters = aio_write_waiters.begin();
  // 每轮处理同一序号上挂起的整组刷新请求。
  while (waiters != aio_write_waiters.end()) {
    // 若最早在途写仍在该边界内，当前及以后各组都必须继续等待。
    if (!aio_write_list.empty() &&
	aio_write_list.front()->aio_write_seq <= waiters->first) {
      ldout(client->cct, 20) << " next outstanding write is " << aio_write_list.front()->aio_write_seq
			     << " <= waiter " << waiters->first
			     << ", stopping" << dendl;
      break;
    }
    ldout(client->cct, 20) << " waking waiters on seq " << waiters->first << dendl;
    // 队列为空或队首已越过边界时，逐个交付该组刷新。
    for (std::list<AioCompletionImpl*>::iterator it = waiters->second.begin();
	 it != waiters->second.end(); ++it) {
      // 任务先持有刷新句柄，执行时用默认零值完成，不合并各笔写的错误。
      boost::asio::defer(client->finish_strand, CB_AioCompleteAndSafe(*it));
      // 任务接手后归还等待表原来持有的引用。
      (*it)->put();
    }
    // 擦除已派发的一组并推进迭代器，防止下一次写完成时重复派发。
    aio_write_waiters.erase(waiters++);
  }

  // 同步刷新使用独立条件变量，每个等待者醒来后复查自己的边界。
  aio_write_cond.notify_all();
  // 在归还上下文引用前先释放其内嵌的队列锁。
  aio_write_list_lock.unlock();
  // 与登记时的 get 配对，最后一笔写可能释放上下文。
  put();
}

// 按当前已分配的最大写序号安排一次异步刷新。
void librados::IoCtxImpl::flush_aio_writes_async(AioCompletionImpl *c)
{
  ldout(client->cct, 20) << "flush_aio_writes_async " << this
			 << " completion " << c << dendl;
  // 锁住边界采样和等待登记，避免最后一笔写恰好在两步之间退出。
  std::lock_guard l(aio_write_list_lock);
  // 保存的是上下文写序号，与 Objecter 事务号无关。
  ceph_tid_t seq = aio_write_seq;
  // 没有在途写时也通过执行器完成，调用线程不直接运行用户函数。
  if (aio_write_list.empty()) {
    ldout(client->cct, 20) << "flush_aio_writes_async no writes. (tid "
			   << seq << ")" << dendl;
    // 由任务自己发布完成位和返回值，入队时即持有句柄。
    boost::asio::defer(client->finish_strand, CB_AioCompleteAndSafe(c));
  } else {
    ldout(client->cct, 20) << "flush_aio_writes_async " << aio_write_list.size()
			   << " writes in flight; waiting on tid " << seq << dendl;
    // 有在途写时先为等待表增加引用，防止外部提前释放。
    c->get();
    // 相同边界的刷新共享一个桶，后续新写不会扩大等待范围。
    aio_write_waiters[seq].push_back(c);
  }
}

// 同步等待本次采样所覆盖的写全部摘链。
void librados::IoCtxImpl::flush_aio_writes()
{
  ldout(client->cct, 20) << "flush_aio_writes" << dendl;
  // 取队列锁后才能读取一致的最大序号和队首。
  std::unique_lock l{aio_write_list_lock};
  // 按值固定边界，睡眠时让出锁供写完成路径摘链，醒后持锁重查。
  aio_write_cond.wait(l, [seq=aio_write_seq, this] {
    // 空队列或只剩后来登记的写即可返回，不等待用户回调执行完毕。
    return (aio_write_list.empty() ||
	    aio_write_list.front()->aio_write_seq > seq);
  });
}

// 用池号查缓存名称，供按名称构造监视器命令。
string librados::IoCtxImpl::get_cached_pool_name()
{
  std::string pn;
  // 这里没有传播查询返回码，调用方只取得输出字符串。
  client->pool_get_name(get_id(), &pn);
  return pn;
}

// SNAPS

// 将按名称创建池快照的异步请求包装成同步调用。
int librados::IoCtxImpl::snap_create(const char *snapName)
{
  int reply;
  string sName(snapName);

  // 这把局部锁只协调本次请求的完成标志和返回码。
  ceph::mutex mylock = ceph::make_mutex("IoCtxImpl::snap_create::mylock");
  ceph::condition_variable cond;
  bool done;
  // 条件回调先初始化完成标志，结束时在同一锁内写回结果。
  Context *onfinish = new C_SafeCond(mylock, cond, &done, &reply);
  // 将池号、快照名和唤醒责任一起交给请求引擎。
  objecter->create_pool_snap(poolid, sName, onfinish);

  // 即使提交返回前已完成，持锁检查标志也不会漏掉通知。
  std::unique_lock l{mylock};
  // 等待时释放局部锁，完成后再把实际返回码交给调用方。
  cond.wait(l, [&done] { return done; });
  return reply;
}

// 同步分配自管理快照号，仅成功时更新用户输出。
int librados::IoCtxImpl::selfmanaged_snap_create(uint64_t *psnapid)
{
  int reply;

  // 局部条件与锁把回调写回的状态交给当前线程。
  ceph::mutex mylock = ceph::make_mutex("IoCtxImpl::selfmanaged_snap_create::mylock");
  ceph::condition_variable cond;
  bool done;
  // 用完成回调关联栈上的标志和返回码。
  Context *onfinish = new C_SafeCond(mylock, cond, &done, &reply);
  snapid_t snapid;
  // 暂存编号，等待完成前不能让该栈地址失效。
  objecter->allocate_selfmanaged_snap(poolid, &snapid, onfinish);

  {
    // 等待期间允许回调取得同一把锁并发布分配结果。
    std::unique_lock l{mylock};
    cond.wait(l, [&done] { return done; });
  }
  // 只有明确成功才可读取分配出的编号。
  if (reply == 0)
    *psnapid = snapid;
  return reply;
}

// 异步创建时将编号暂存到堆上的完成处理器。
void librados::IoCtxImpl::aio_selfmanaged_snap_create(uint64_t *snapid,
                                                      AioCompletionImpl *c)
{
  // 处理器持有完成引用，并记住用户提供的输出地址。
  C_aio_selfmanaged_snap_create_Complete *onfinish =
    new C_aio_selfmanaged_snap_create_Complete(client, c, snapid);
  // 引擎先填处理器成员，再由成功分支写入用户地址。
  objecter->allocate_selfmanaged_snap(poolid, &onfinish->snapid,
				      onfinish);
}

// 按当前池内的快照名称发起删除并等待结果。
int librados::IoCtxImpl::snap_remove(const char *snapName)
{
  int reply;
  string sName(snapName);

  // 此锁保护本次删除的完成标志和回复。
  ceph::mutex mylock = ceph::make_mutex("IoCtxImpl::snap_remove::mylock");
  ceph::condition_variable cond;
  bool done;
  // 先建立回调与局部等待状态的联系。
  Context *onfinish = new C_SafeCond(mylock, cond, &done, &reply);
  // 交给引擎删除命名快照，返回时可能仍在进行。
  objecter->delete_pool_snap(poolid, sName, onfinish);
  // 等待释放锁供回调写回，重获锁后确认删除已经结束。
  unique_lock l{mylock};
  cond.wait(l, [&done] { return done; });
  return reply;
}

// 在指定写快照上下文中请求单对象回滚。
int librados::IoCtxImpl::selfmanaged_snap_rollback_object(const object_t& oid,
							  ::SnapContext& snapc,
							  uint64_t snapid)
{
  int reply;

  // 本次回滚的返回码由条件回调在局部锁内发布。
  ceph::mutex mylock = ceph::make_mutex("IoCtxImpl::snap_rollback::mylock");
  ceph::condition_variable cond;
  bool done;
  // 提交前让回调持有等待期间有效的栈地址。
  Context *onack = new C_SafeCond(mylock, cond, &done, &reply);

  ::ObjectOperation op;
  // 将可能存在的对象版本条件放在回滚之前。
  prepare_assert_ops(&op);
  // 目标编号指定恢复来源，与写入所用的快照上下文分开。
  op.rollback(snapid);
  // 按当前定位和修改时间发出变更，不要求回填对象版本。
  objecter->mutate(oid, oloc,
		   op, snapc, ceph::real_clock::now(),
		   extra_op_flags,
		   onack, NULL);

  // 循环检查完成标志，等待时释放锁，最终透传回滚返回码。
  std::unique_lock l{mylock};
  cond.wait(l, [&done] { return done; });
  return reply;
}

// 将名称形式的池快照回滚转换为按编号操作。
int librados::IoCtxImpl::rollback(const object_t& oid, const char *snapName)
{
  snapid_t snap;

  // 在当前池内解析名称，防止拿其他池的快照作恢复来源。
  int r = objecter->pool_snap_by_name(poolid, snapName, &snap);
  // 查找失败时不发回滚，也不会消耗待用的版本断言。
  if (r < 0) {
    return r;
  }

  // 沿用上下文中的写快照集合执行单对象回滚。
  return selfmanaged_snap_rollback_object(oid, snapc, snap);
}

// 同步等待按编号删除自管理快照。
int librados::IoCtxImpl::selfmanaged_snap_remove(uint64_t snapid)
{
  int reply;

  // 删除回调与等待方通过这把锁交接状态。
  ceph::mutex mylock = ceph::make_mutex("IoCtxImpl::selfmanaged_snap_remove::mylock");
  ceph::condition_variable cond;
  bool done;
  // 转换为内部快照编号，并将唤醒条件随请求交出。
  objecter->delete_selfmanaged_snap(poolid, snapid_t(snapid),
				    new C_SafeCond(mylock, cond, &done, &reply));

  // 等待时允许删除回调持锁更新结果，完成后再退出栈帧。
  std::unique_lock l{mylock};
  cond.wait(l, [&done] { return done; });
  return (int)reply;
}

// 异步删除只需报告状态，无需暂存新编号。
void librados::IoCtxImpl::aio_selfmanaged_snap_remove(uint64_t snapid,
                                                      AioCompletionImpl *c)
{
  // 共用快照完成处理器持有用户句柄。
  Context *onfinish = new C_aio_selfmanaged_snap_op_Complete(client, c);
  // 提交即返回，由删除回调负责通知等待者。
  objecter->delete_selfmanaged_snap(poolid, snapid, onfinish);
}

// 按当前池号取快照列表，沿用引擎的返回码。
int librados::IoCtxImpl::snap_list(vector<uint64_t> *snaps)
{
  return objecter->pool_snap_list(poolid, snaps);
}

// 在当前池按名查号，直接将输出地址交给内部编号接口。
int librados::IoCtxImpl::snap_lookup(const char *name, uint64_t *snapid)
{
  return objecter->pool_snap_by_name(poolid, name, (snapid_t *)snapid);
}

// 从池快照信息中提取名称。
int librados::IoCtxImpl::snap_get_name(uint64_t snapid, std::string *s)
{
  pool_snap_info_t info;
  // 以池号和快照编号共同定位记录。
  int ret = objecter->pool_snap_get_info(poolid, snapid, &info);
  // 查询失败不访问临时记录，也不修改输出名称。
  if (ret < 0) {
    return ret;
  }
  // 复制名称以脱离局部快照记录的生命周期。
  *s = info.name.c_str();
  return 0;
}

// 从快照记录提取创建时间的秒数。
int librados::IoCtxImpl::snap_get_stamp(uint64_t snapid, time_t *t)
{
  pool_snap_info_t info;
  // 获取完整记录后再选择时间字段。
  int ret = objecter->pool_snap_get_info(poolid, snapid, &info);
  // 查不到记录时透传错误，调用方时间保持原值。
  if (ret < 0) {
    return ret;
  }
  // 接口只交付整秒，舍弃秒以下部分。
  *t = info.stamp.sec();
  return 0;
}


// IO

// 在枚举上下文上同步拉取一批对象。
int librados::IoCtxImpl::nlist(Objecter::NListContext *context, int max_entries)
{
  bool done;
  int r = 0;
  // 局部锁让本次批量读取与条件回调交接完成状态。
  ceph::mutex mylock = ceph::make_mutex("IoCtxImpl::nlist::mylock");
  ceph::condition_variable cond;

  // 已到结束位置时无需再提交枚举请求。
  if (context->at_end())
    return 0;

  // 为这一批设置条目上限和当前命名空间。
  context->max_entries = max_entries;
  context->nspace = oloc.nspace;

  // 引擎更新枚举上下文，通过条件回调交付本批状态。
  objecter->list_nobjects(context, new C_SafeCond(mylock, cond, &done, &r));

  // 等待时释放锁，重新持锁确认已完成后才允许调用方使用本批数据。
  std::unique_lock l{mylock};
  cond.wait(l, [&done] { return done; });
  return r;
}

// 按哈希位置调整枚举进度并返回引擎实际定位的位置。
uint32_t librados::IoCtxImpl::nlist_seek(Objecter::NListContext *context,
					uint32_t pos)
{
  // 清掉尚未消费的旧条目，避免跳转后仍交付旧批次。
  context->list.clear();
  return objecter->list_nobjects_seek(context, pos);
}

// 以完整对象游标恢复枚举进度。
uint32_t librados::IoCtxImpl::nlist_seek(Objecter::NListContext *context,
                                    const rados_object_list_cursor& cursor)
{
  // 先丢弃缓存条目，再把不透明游标还原为内部对象位置。
  context->list.clear();
  return objecter->list_nobjects_seek(context, *(const hobject_t *)cursor);
}

// 导出独立游标，枚举继续推进时仍保留此次位置。
rados_object_list_cursor librados::IoCtxImpl::nlist_get_cursor(Objecter::NListContext *context)
{
  // 由调用方通过游标释放接口回收这份对象。
  hobject_t *c = new hobject_t;

  // 让请求引擎根据当前枚举状态填充位置。
  objecter->list_nobjects_get_cursor(context, c);
  return (rados_object_list_cursor)c;
}

// 同步创建对象，可要求对象事先不存在。
int librados::IoCtxImpl::create(const object_t& oid, bool exclusive)
{
  ::ObjectOperation op;
  // 若有限定版本，先追加条件再追加创建子操作。
  prepare_assert_ops(&op);
  // 独占标志由服务端在执行创建时检查。
  op.create(exclusive);
  // 交给同步写入口选取修改时间并等待结果。
  return operate(oid, &op, NULL);
}

/*
 * add any version assert operations that are appropriate given the
 * stat in the IoCtx, either the target version assert or any src
 * object asserts.  these affect a single ioctx operation, so clear
 * the ioctx state when we're doing.
 *
 * return a pointer to the ObjectOperation if we added any events;
 * this is convenient for passing the extra_ops argument into Objecter
 * methods.
 */
// 将上下文中待用的版本约束追加到本次操作。
::ObjectOperation *librados::IoCtxImpl::prepare_assert_ops(::ObjectOperation *op)
{
  ::ObjectOperation *pop = NULL;
  // 零表示不附加条件，返回空指针供可选附加操作参数使用。
  if (assert_ver) {
    // 先把期望版本编码进操作，再清除上下文中的待用值。
    op->assert_version(assert_ver);
    // 构造时即消耗断言，即便后续提交失败也不会自动恢复。
    assert_ver = 0;
    pop = op;
  }
  return pop;
}

// 将输入前缀写到对象的指定字节偏移。
int librados::IoCtxImpl::write(const object_t& oid, bufferlist& bl,
			       size_t len, uint64_t off)
{
  // 超过单次写长度上限时先报错，不消耗版本条件。
  if (len > UINT_MAX/2)
    return -E2BIG;
  ::ObjectOperation op;
  // 先限定原对象版本，再执行偏移写。
  prepare_assert_ops(&op);
  bufferlist mybl;
  // 输入起点固定为零，对象起点由 off 单独指定。
  mybl.substr_of(bl, 0, len);
  // 只将截取出的字节范围加入写操作。
  op.write(off, mybl);
  // 使用上下文的写快照设置并同步取得状态。
  return operate(oid, &op, NULL);
}

// 追加指定字节数，尾部位置由执行追加的一方确定。
int librados::IoCtxImpl::append(const object_t& oid, bufferlist& bl, size_t len)
{
  // 在截取输入前拒绝超过写上限的长度。
  if (len > UINT_MAX/2)
    return -E2BIG;
  ::ObjectOperation op;
  // 让版本检查排在追加之前。
  prepare_assert_ops(&op);
  bufferlist mybl;
  // 只选取调用者声明的输入前缀。
  mybl.substr_of(bl, 0, len);
  // 追加操作不需客户端先查对象长度。
  op.append(mybl);
  // 等待复合写返回，避免把构造成功当成追加成功。
  return operate(oid, &op, NULL);
}

// 以整个列表替换原内容，不保留旧对象较长的尾部。
int librados::IoCtxImpl::write_full(const object_t& oid, bufferlist& bl)
{
  // 全量写依据列表自身长度检查上限。
  if (bl.length() > UINT_MAX/2)
    return -E2BIG;
  ::ObjectOperation op;
  // 在替换数据前检查可能指定的旧版本。
  prepare_assert_ops(&op);
  // 将完整输入交给覆盖操作。
  op.write_full(bl);
  // 经同步写路径取得覆盖状态。
  return operate(oid, &op, NULL);
}

// 用一份模式填充指定长度的对象范围。
int librados::IoCtxImpl::writesame(const object_t& oid, bufferlist& bl,
				   size_t write_len, uint64_t off)
{
  // 模式字节数与展开总字节数都受写长度限制。
  if ((bl.length() > UINT_MAX/2) || (write_len > UINT_MAX/2))
    return -E2BIG;
  // 先排除空模式避免除零，再要求总长可被模式长度整除。
  if ((bl.length() == 0) || (write_len % bl.length()))
    return -EINVAL;
  ::ObjectOperation op;
  // 通过参数校验后才消耗版本条件。
  prepare_assert_ops(&op);
  bufferlist mybl;
  // 仅取一份完整模式，客户端无需构造展开后的数据。
  mybl.substr_of(bl, 0, bl.length());
  // 编码起点、目标长度和单份模式。
  op.writesame(off, write_len, mybl);
  // 等待重复写执行结果。
  return operate(oid, &op, NULL);
}

// 将复合写交给请求引擎，并用局部条件把完成转换为同步返回。
int librados::IoCtxImpl::operate(const object_t& oid, ::ObjectOperation *o,
				 ceph::real_time *pmtime, int flags, const jspan_context* otel_trace)
{
  // 调用者指定的修改时间优先，否则采用提交时的墙上时钟。
  ceph::real_time ut = (pmtime ? *pmtime :
    ceph::real_clock::now());

  /* can't write to a snapshot */
  // 先拒绝快照视图下的写，即使子操作列表为空也返回只读错误。
  if (snap_seq != CEPH_NOSNAP)
    return -EROFS;

  // 当前视图下空操作直接成功，避免读取不存在的首个子操作。
  if (!o->size())
    return 0;

  // 局部锁隔离不同同步请求各自的完成标志和结果。
  ceph::mutex mylock = ceph::make_mutex("IoCtxImpl::operate::mylock");
  ceph::condition_variable cond;
  bool done;
  int r;
  version_t ver;

  // 完成回调负责在锁内设置结果并通知等待线程。
  Context *oncommit = new C_SafeCond(mylock, cond, &done, &r);

  int op = o->ops[0].op.op;
  ldout(client->cct, 10) << ceph_osd_op_name(op) << " oid=" << oid;
  if (!oloc.nspace.empty()) {
    *_dout << " nspace=" << oloc.nspace;
  }
  *_dout << dendl;

  // 将子操作、写快照、时间和合并后的标志装入请求，版本回填到局部变量。
  Objecter::Op *objecter_op = objecter->prepare_mutate_op(
    oid, oloc,
    *o, snapc, ut,
    flags | extra_op_flags,
    oncommit, &ver, osd_reqid_t(), nullptr, otel_trace);
  // 提交后由引擎控制发包和重试，此时还不能返回最终状态。
  objecter->op_submit(objecter_op);

  {
    // 条件等待会让出锁，醒来后持锁复查，兼容回调早于等待发生。
    std::unique_lock l{mylock};
    cond.wait(l, [&done] { return done;});
  }
  ldout(client->cct, 10) << "Objecter returned from "
	<< ceph_osd_op_name(op) << " r=" << r << dendl;

  // 这里没有按返回码过滤版本更新，调用方仍需单独检查操作结果。
  set_sync_op_version(ver);

  return r;
}

// 决定读请求是否需要引擎回填对象版本。
version_t *librados::IoCtxImpl::get_objver_for_read(version_t *objver_p) const {
  // 默认把原输出地址传下去，允许应答写入实际版本。
  if (!no_version_on_read) {
    return objver_p;
  }

  // 禁用时若有接收位置，则以最大值标记未取得版本。
  if (objver_p) {
    *objver_p = std::numeric_limits<version_t>::max();
  }
  // 空指针阻止后续应答覆盖占位值。
  return nullptr;
}

// 切换后续调用版本辅助函数时的读版本策略。
void librados::IoCtxImpl::set_no_version_on_read(bool _val) {
  no_version_on_read = _val;
}

// 同步执行复合读，等待输出和操作状态准备好。
int librados::IoCtxImpl::operate_read(const object_t& oid,
				      ::ObjectOperation *o,
				      bufferlist *pbl,
				      int flags,
                                      int flags_mask)
{
  // 空操作直接成功，不读取首个子操作也不更新最近版本。
  if (!o->size())
    return 0;

  // 本次读的完成状态由局部锁保护，不与写刷新共享等待队列。
  ceph::mutex mylock = ceph::make_mutex("IoCtxImpl::operate_read::mylock");
  ceph::condition_variable cond;
  bool done;
  int r;
  version_t ver;

  // 读回调在结果可用时设置标志并唤醒本线程。
  Context *onack = new C_SafeCond(mylock, cond, &done, &r);

  int op = o->ops[0].op.op;
  ldout(client->cct, 10) << ceph_osd_op_name(op) << " oid=" << oid;
  if (!oloc.nspace.empty()) {
    *_dout << " nspace=" << oloc.nspace;
  }
  *_dout << dendl;
  // 按读快照和输出列表构造请求，合并标志后同时传入允许的掩码。
  Objecter::Op *objecter_op = objecter->prepare_read_op(
    oid, oloc,
    *o, snap_seq, pbl,
    flags | extra_op_flags,
    flags_mask,
    // 由读版本策略决定实际回填版本还是保留占位值。
    onack, get_objver_for_read(&ver));
  // 将请求交出，栈上的版本和结果必须保留到完成。
  objecter->op_submit(objecter_op);

  {
    // 等待时释放锁让应答方发布结果，唤醒后重查完成标志。
    std::unique_lock l{mylock};
    cond.wait(l, [&done] { return done; });
  }
  ldout(client->cct, 10) << "Objecter returned from "
	<< ceph_osd_op_name(op) << " r=" << r << dendl;

  // 更新共享的同步版本槽，禁用版本时这里写入最大值。
  set_sync_op_version(ver);

  return r;
}

// 异步复合读由子操作或整体输出列表接收数据。
int librados::IoCtxImpl::aio_operate_read(const object_t &oid,
					  ::ObjectOperation *o,
					  AioCompletionImpl *c,
					  int flags,
					  bufferlist *pbl,
                                          const blkin_trace_info *trace_info)
{
  FUNCTRACE(client->cct);
  // 提交前持有完成引用，让处理器负责最终状态交付。
  Context *oncomplete = new C_aio_Complete(c);

#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) oncomplete)->oid = oid;
#endif
  // 标记读请求并绑定上下文以便派发回调，不登记写序号。
  c->is_read = true;
  c->io = this;

  ZTracer::Trace trace;
  if (trace_info) {
    ZTracer::Trace parent_trace("", nullptr, trace_info);
    trace.init("rados operate read", &objecter->trace_endpoint, &parent_trace);
  }

  trace.event("init root span");
  // 引擎接走子操作与输出绑定，按当前快照读，掩码全一表示不额外过滤标志。
  Objecter::Op *objecter_op = objecter->prepare_read_op(
    oid, oloc,
    *o, snap_seq, pbl, flags | extra_op_flags, -1,
    oncomplete, get_objver_for_read(&c->objver), nullptr, 0, &trace);
  // 提交时记录事务号，读结果通过完成对象另行交付。
  objecter->op_submit(objecter_op, &c->tid);
  trace.event("rados operate read submitted");

  return 0;
}

// 提交调用方已组装的复合写，使用显式传入的写快照上下文。
int librados::IoCtxImpl::aio_operate(const object_t& oid,
				     ::ObjectOperation *o, AioCompletionImpl *c,
				     const SnapContext& snap_context,
				     const ceph::real_time *pmtime, int flags,
                                     const blkin_trace_info *trace_info, const jspan_context *otel_trace)
{
  FUNCTRACE(client->cct);
  OID_EVENT_TRACE(oid.name.c_str(), "RADOS_WRITE_OP_BEGIN");
  // 有指定时间时直接取值，避免提交后再访问外部时间指针。
  const ceph::real_time ut = (pmtime ? *pmtime : ceph::real_clock::now());
  /* can't write to a snapshot */
  // 当前读视图指向快照时同步拒绝，不排队也不触发完成回调。
  if (snap_seq != CEPH_NOSNAP)
    return -EROFS;

  // 通过只读检查后才为引擎取得完成引用。
  Context *oncomplete = new C_aio_Complete(c);
#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) oncomplete)->oid = oid;
#endif

  // 先绑定上下文再登记，保证回包时能回到同一个刷新队列。
  c->io = this;
  // 此时并发刷新即可覆盖该写，即使请求尚未交给引擎。
  queue_aio_write(c);

  ZTracer::Trace trace;
  if (trace_info) {
    ZTracer::Trace parent_trace("", nullptr, trace_info);
    trace.init("rados operate", &objecter->trace_endpoint, &parent_trace);
  }

  trace.event("init root span");
  // 合并本次与上下文标志，把操作结果和对象版本关联到同一完成对象。
  Objecter::Op *op = objecter->prepare_mutate_op(
    oid, oloc, *o, snap_context, ut, flags | extra_op_flags,
    oncomplete, &c->objver, osd_reqid_t(), &trace, otel_trace);
  // 保存提交事务号以供取消，返回零不代表变更已完成。
  objecter->op_submit(op, &c->tid);
  trace.event("rados operate op submitted");

  return 0;
}

// 向调用方的缓冲列表异步读取指定快照的一段数据。
int librados::IoCtxImpl::aio_read(const object_t oid, AioCompletionImpl *c,
				  bufferlist *pbl, size_t len, uint64_t off,
				  uint64_t snapid, const blkin_trace_info *info)
{
  FUNCTRACE(client->cct);
  // 读结果以有符号整数表示字节数，超出范围立即报错。
  if (len > (size_t) INT_MAX)
    return -EDOM;

  OID_EVENT_TRACE(oid.name.c_str(), "RADOS_READ_OP_BEGIN");
  // 通过长度检查后才建立异步完成引用。
  Context *oncomplete = new C_aio_Complete(c);

#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) oncomplete)->oid = oid;
#endif
  // 读只借用上下文派发回调，不像排队写那样为上下文增加引用。
  c->is_read = true;
  c->io = this;
  // 完成时从调用者列表的实际长度计算返回值。
  c->blp = pbl;

  ZTracer::Trace trace;
  if (info)
    trace.init("rados read", &objecter->trace_endpoint, info);

  // 按字节偏移和长度构造读请求，指定快照和接收列表。
  Objecter::Op *o = objecter->prepare_read_op(
    oid, oloc,
    off, len, snapid, pbl, extra_op_flags,
    oncomplete, get_objver_for_read(&c->objver), nullptr, 0, &trace);
  // 引擎接手并回填事务号，调用者应保留列表直到完成。
  objecter->op_submit(o, &c->tid);
  return 0;
}

// 将调用者提供的连续内存包装为异步读的接收区。
int librados::IoCtxImpl::aio_read(const object_t oid, AioCompletionImpl *c,
				  char *buf, size_t len, uint64_t off,
				  uint64_t snapid, const blkin_trace_info *info)
{
  FUNCTRACE(client->cct);
  // 拒绝无法用返回类型表示的读长度，不建立异步任务。
  if (len > (size_t) INT_MAX)
    return -EDOM;

  OID_EVENT_TRACE(oid.name.c_str(), "RADOS_READ_OP_BEGIN");
  // 先保住完成对象及其内嵌接收列表。
  Context *oncomplete = new C_aio_Complete(c);

#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) oncomplete)->oid = oid;
#endif
  // 绑定读上下文，结果由普通完成处理器结算。
  c->is_read = true;
  c->io = this;
  // 清空旧列表后借用用户内存，包装不会延长该内存的寿命。
  c->bl.clear();
  c->bl.push_back(buffer::create_static(len, buf));
  // 记录实际返回列表和原地址，供完成时判断是否需要拷回。
  c->blp = &c->bl;
  c->out_buf = buf;

  ZTracer::Trace trace;
  if (info)
    trace.init("rados read", &objecter->trace_endpoint, info);

  // 使用完成对象内的列表接收指定快照的数据。
  Objecter::Op *o = objecter->prepare_read_op(
    oid, oloc,
    off, len, snapid, &c->bl, extra_op_flags,
    oncomplete, get_objver_for_read(&c->objver), nullptr, 0, &trace);
  // 交给引擎后仍需等完成才能复用用户缓冲区。
  objecter->op_submit(o, &c->tid);
  return 0;
}

// 将复合操作的存储与转发结果的上下文放在同一个生命周期内。
class C_ObjectOperation : public Context {
public:
  // 保存稀疏读或区间比较的子操作及输出绑定。
  ::ObjectOperation m_ops;
  // 保存下游完成入口，等引擎处理完子操作后再调用。
  explicit C_ObjectOperation(Context *c) : m_ctx(c) {}
  // 保留原始返回码，让内层处理器负责用户通知。
  void finish(int r) override {
    m_ctx->complete(r);
  }
private:
  // 通过 complete 交给内层上下文自行收尾。
  Context *m_ctx;
};

// 稀疏读分别交付有效区段映射和拼接后的数据。
int librados::IoCtxImpl::aio_sparse_read(const object_t oid,
					 AioCompletionImpl *c,
					 std::map<uint64_t,uint64_t> *m,
					 bufferlist *data_bl, size_t len,
					 uint64_t off, uint64_t snapid)
{
  FUNCTRACE(client->cct);
  // 超过读长度上限时不创建嵌套处理器。
  if (len > (size_t) INT_MAX)
    return -EDOM;

  // 内层持有用户完成对象，外层保存具体读操作。
  Context *nested = new C_aio_Complete(c);
  C_ObjectOperation *onack = new C_ObjectOperation(nested);

#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) nested)->oid = oid;
#endif
  // 借用上下文派发回调，未设置 blp，完成时不按数据长度改写返回码。
  c->is_read = true;
  c->io = this;

  // 子操作直接绑定两个输出位置，调用者须保持它们有效。
  onack->m_ops.sparse_read(off, len, m, data_bl, NULL);

  // 显式指定快照，整体输出为空，由子操作解码回复。
  Objecter::Op *o = objecter->prepare_read_op(
    oid, oloc,
    onack->m_ops, snapid, NULL, extra_op_flags, -1,
    onack, get_objver_for_read(&c->objver));
  // 提交后由外层将状态转交给内层完成处理器。
  objecter->op_submit(o, &c->tid);
  return 0;
}

// 在当前读视图中异步比较指定偏移处的数据。
int librados::IoCtxImpl::aio_cmpext(const object_t& oid,
				    AioCompletionImpl *c,
				    uint64_t off,
				    bufferlist& cmp_bl)
{
  // 输入过大时直接拒绝，尚无在途请求。
  if (cmp_bl.length() > UINT_MAX/2)
    return -E2BIG;

  // 保留完成引用以接收比较成功或不匹配等结果。
  Context *onack = new C_aio_Complete(c);

  // 标为读以描述操作性质，比较不会加入写队列。
  c->is_read = true;
  c->io = this;

  // 按比较列表构建专用请求，并按读策略接收版本。
  Objecter::Op *o = objecter->prepare_cmpext_op(
    oid, oloc, off, cmp_bl, snap_seq, extra_op_flags,
    onack, get_objver_for_read(&c->objver));
  // 记录可用于取消的事务号，实际比较结果稍后获取。
  objecter->op_submit(o, &c->tid);

  return 0;
}

/* use m_ops.cmpext() + prepare_read_op() for non-bufferlist C API */
// 将裸指针形式的区间比较组装为复合读。
int librados::IoCtxImpl::aio_cmpext(const object_t& oid,
				    AioCompletionImpl *c,
				    const char *cmp_buf,
				    size_t cmp_len,
				    uint64_t off)
{
  // 校验字节数后再访问输入缓冲区。
  if (cmp_len > UINT_MAX/2)
    return -E2BIG;

  bufferlist cmp_bl;
  // 此处生成局部副本，下面构造比较子操作仍直接传原指针。
  cmp_bl.append(cmp_buf, cmp_len);

  // 用外层上下文保存比较操作，内层完成对象负责通知用户。
  Context *nested = new C_aio_Complete(c);
  C_ObjectOperation *onack = new C_ObjectOperation(nested);

  // 绑定上下文供比较完成后调度回调。
  c->is_read = true;
  c->io = this;

  // cmpext 从原指针另复制 cmp_len 字节，提交后不再借用这段输入。
  onack->m_ops.cmpext(off, cmp_len, cmp_buf, NULL);

  // 整体不接收数据，由比较结果码表达是否匹配。
  Objecter::Op *o = objecter->prepare_read_op(
    oid, oloc, onack->m_ops, snap_seq, NULL, extra_op_flags, -1, onack,
    get_objver_for_read(&c->objver));
  // 提交比较并为可能的取消保存事务号。
  objecter->op_submit(o, &c->tid);
  return 0;
}

// 单段写通过本地检查后，完成处理器持有完成对象，写队列另持有 IoCtx。
int librados::IoCtxImpl::aio_write(const object_t &oid, AioCompletionImpl *c,
				   const bufferlist& bl, size_t len,
				   uint64_t off, const blkin_trace_info *info)
{
  FUNCTRACE(client->cct);
  // 记录本次写的修改时间，后续排队耗时不改变该值。
  auto ut = ceph::real_clock::now();
  ldout(client->cct, 20) << "aio_write " << oid << " " << off << "~" << len << " snapc=" << snapc << " snap_seq=" << snap_seq << dendl;
  OID_EVENT_TRACE(oid.name.c_str(), "RADOS_WRITE_OP_BEGIN");

  // C 入口在复制数据前也检查长度，此处还要覆盖其他调用者。
  if (len > UINT_MAX/2)
    return -E2BIG;
  /* can't write to a snapshot */
  // 指向快照时同步返回只读错误，尚未登记写，也不会补发完成通知。
  if (snap_seq != CEPH_NOSNAP)
    return -EROFS;

  // 完成处理器持有句柄，用户释放外部引用不会中断请求。
  Context *oncomplete = new C_aio_Complete(c);

#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) oncomplete)->oid = oid;
#endif
  ZTracer::Trace trace;
  if (info)
    trace.init("rados write", &objecter->trace_endpoint, info);

  // 指明回调执行器和写队列归属，登记时会核对该指针。
  c->io = this;
  // 登记取得的是上下文引用和本地序号，此刻尚未向 OSD 发包。
  queue_aio_write(c);

  // 构造写子操作并关联完成入口及版本地址，这条直写路径未附加版本断言。
  Objecter::Op *o = objecter->prepare_write_op(
    oid, oloc,
    // 偏移和长度均以字节计，写快照集合描述应保留的历史视图。
    off, len, snapc, bl, ut, extra_op_flags,
    oncomplete, &c->objver, nullptr, 0, &trace);
  // Objecter 可能先等限流额度，暂停发送时仍可登记事务号，期间这笔写已计入刷新范围。
  objecter->op_submit(o, &c->tid);

  // 若定位时发现池带 FLAG_EIO，引擎可在回填事务号前以 -EIO 完成请求，这里仍返回零。
  return 0;
}

// 提交尾部追加，客户端不预先计算末尾偏移。
int librados::IoCtxImpl::aio_append(const object_t &oid, AioCompletionImpl *c,
				    const bufferlist& bl, size_t len)
{
  FUNCTRACE(client->cct);
  // 以本次调用时间作为追加的修改时间。
  auto ut = ceph::real_clock::now();

  // 在排队前拒绝过大的追加字节数。
  if (len > UINT_MAX/2)
    return -E2BIG;
  /* can't write to a snapshot */
  // 读快照不允许作为追加目标。
  if (snap_seq != CEPH_NOSNAP)
    return -EROFS;

  // 注册处理器以保留追加完成状态。
  Context *oncomplete = new C_aio_Complete(c);
#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) oncomplete)->oid = oid;
#endif

  // 先绑定原上下文，便于完成时返回其写队列。
  c->io = this;
  // 追加与偏移写共用同一刷新序列。
  queue_aio_write(c);

  // 把追加长度、输入和写快照交给专用操作，版本写回本次句柄。
  Objecter::Op *o = objecter->prepare_append_op(
    oid, oloc,
    len, snapc, bl, ut, extra_op_flags,
    oncomplete, &c->objver);
  // 记录提交时的事务号，追加错误通过异步结果获取。
  objecter->op_submit(o, &c->tid);

  return 0;
}

// 用列表的全部内容异步替换对象。
int librados::IoCtxImpl::aio_write_full(const object_t &oid,
					AioCompletionImpl *c,
					const bufferlist& bl)
{
  FUNCTRACE(client->cct);
  // 提交前采样本次覆盖的修改时间。
  auto ut = ceph::real_clock::now();

  // 全量覆盖没有独立长度参数，直接检查输入总字节数。
  if (bl.length() > UINT_MAX/2)
    return -E2BIG;
  /* can't write to a snapshot */
  // 在只读快照上立即失败，未创建回调引用。
  if (snap_seq != CEPH_NOSNAP)
    return -EROFS;

  // 为全量写保留完成对象至最终处理。
  Context *oncomplete = new C_aio_Complete(c);
#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) oncomplete)->oid = oid;
#endif

  // 绑定上下文以定位覆盖操作所属的刷新队列。
  c->io = this;
  // 先登记再提交，避免快速完成时找不到队列节点。
  queue_aio_write(c);

  // 使用全量覆盖语义，不需要偏移或单独截断旧尾部。
  Objecter::Op *o = objecter->prepare_write_full_op(
    oid, oloc,
    snapc, bl, ut, extra_op_flags,
    oncomplete, &c->objver);
  // 将事务号写入句柄，最终状态由覆盖请求的完成入口交付。
  objecter->op_submit(o, &c->tid);

  return 0;
}

// 以单份输入模式异步填充指定对象范围。
int librados::IoCtxImpl::aio_writesame(const object_t &oid,
				       AioCompletionImpl *c,
				       const bufferlist& bl,
				       size_t write_len,
				       uint64_t off)
{
  FUNCTRACE(client->cct);
  // 在检查和排队前取本次修改时间。
  auto ut = ceph::real_clock::now();

  // 模式长度和总写入长度任一超限均拒绝。
  if ((bl.length() > UINT_MAX/2) || (write_len > UINT_MAX/2))
    return -E2BIG;
  // 空模式不能做除数，非空模式必须能恰好铺满目标范围。
  if ((bl.length() == 0) || (write_len % bl.length()))
    return -EINVAL;
  /* can't write to a snapshot */
  // 快照只读检查在模式校验之后，多个条件同时失败时先报长度问题。
  if (snap_seq != CEPH_NOSNAP)
    return -EROFS;

  // 参数全部通过后才持有用户完成对象。
  Context *oncomplete = new C_aio_Complete(c);

#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) oncomplete)->oid = oid;
#endif
  // 设置归属上下文供写完成路径使用。
  c->io = this;
  // 以一次请求登记，重复次数不增加写序号数量。
  queue_aio_write(c);

  // 分别传入展开字节数、对象偏移和单份模式，由底层执行重复写。
  Objecter::Op *o = objecter->prepare_writesame_op(
    oid, oloc,
    write_len, off,
    snapc, bl, ut, extra_op_flags,
    oncomplete, &c->objver);
  // 记录本次重复写事务号，完成时再摘除写节点。
  objecter->op_submit(o, &c->tid);

  return 0;
}

// 对象删除也属于需要刷新跟踪的异步变更。
int librados::IoCtxImpl::aio_remove(const object_t &oid, AioCompletionImpl *c, int flags)
{
  FUNCTRACE(client->cct);
  // 将当前时间随删除请求交给引擎。
  auto ut = ceph::real_clock::now();

  /* can't write to a snapshot */
  // 不允许通过快照视图删除对象。
  if (snap_seq != CEPH_NOSNAP)
    return -EROFS;

  // 保留删除完成对象，失败应答也要走同一收尾路径。
  Context *oncomplete = new C_aio_Complete(c);

#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) oncomplete)->oid = oid;
#endif
  // 将删除请求关联到原上下文。
  c->io = this;
  // 登记后刷新需要等待本次删除出队。
  queue_aio_write(c);

  // 合并显式标志和上下文标志，此处不自行追加满池强制位。
  Objecter::Op *o = objecter->prepare_remove_op(
    oid, oloc,
    snapc, ut, flags | extra_op_flags,
    oncomplete, &c->objver);
  // 提交删除并保存事务号，返回零不说明对象原先存在。
  objecter->op_submit(o, &c->tid);

  return 0;
}


// 异步获取对象大小和秒级修改时间。
int librados::IoCtxImpl::aio_stat(const object_t& oid, AioCompletionImpl *c,
				  uint64_t *psize, time_t *pmtime)
{
  // 将时间接收区放在处理器内，保存可选的用户输出地址。
  C_aio_stat_Ack *onack = new C_aio_stat_Ack(c, pmtime);
  // 构造处理器检查句柄未绑定后，再设置读属性与所属上下文。
  c->is_read = true;
  c->io = this;
  // 大小直接交给用户输出，原始时间先进入处理器等待转换。
  Objecter::Op *o = objecter->prepare_stat_op(
    oid, oloc,
    snap_seq, psize, &onack->mtime, extra_op_flags,
    onack, get_objver_for_read(&c->objver));
  // 记录状态查询事务号，完成时由专用处理器发布结果。
  objecter->op_submit(o, &c->tid);
  return 0;
}

// 异步获取对象大小和保留纳秒的修改时间。
int librados::IoCtxImpl::aio_stat2(const object_t& oid, AioCompletionImpl *c,
				  uint64_t *psize, struct timespec *pts)
{
  // 让专用处理器持有完成引用和可选的时间结构地址。
  C_aio_stat2_Ack *onack = new C_aio_stat2_Ack(c, pts);
  // 按读请求绑定上下文，不登记在途写。
  c->is_read = true;
  c->io = this;
  // 在当前快照查询大小，原始修改时间由回调转换为秒和纳秒。
  Objecter::Op *o = objecter->prepare_stat_op(
    oid, oloc,
    snap_seq, psize, &onack->mtime, extra_op_flags,
    onack, get_objver_for_read(&c->objver));
  // 提交后用户需等完成再读取输出。
  objecter->op_submit(o, &c->tid);
  return 0;
}

// 用复合读异步取得一个扩展属性。
int librados::IoCtxImpl::aio_getxattr(const object_t& oid, AioCompletionImpl *c,
				      const char *name, bufferlist& bl)
{
  ::ObjectOperation rd;
  // 将待用版本条件放到属性读取之前。
  prepare_assert_ops(&rd);
  // 指定名称和属性值的接收列表。
  rd.getxattr(name, &bl, NULL);
  // 复合读把属性值交给 bl，外层接口的内部回调再按实际长度结算用户结果。
  int r = aio_operate_read(oid, &rd, c, 0, &bl);
  return r;
}

// 删除单个扩展属性也会进入异步写刷新范围。
int librados::IoCtxImpl::aio_rmxattr(const object_t& oid, AioCompletionImpl *c,
				     const char *name)
{
  ::ObjectOperation op;
  // 先在复合操作中加入可能存在的版本约束。
  prepare_assert_ops(&op);
  // 只删除指定名称的属性，保留对象其他内容。
  op.rmxattr(name);
  // 沿用当前写快照，由通用入口决定修改时间并登记写。
  return aio_operate(oid, &op, c, snapc, nullptr, 0);
}

// 异步设置命名扩展属性。
int librados::IoCtxImpl::aio_setxattr(const object_t& oid, AioCompletionImpl *c,
				      const char *name, bufferlist& bl)
{
  ::ObjectOperation op;
  // 组装时先消耗待用的对象版本条件。
  prepare_assert_ops(&op);
  // 以列表存放属性值，允许值中包含零字节。
  op.setxattr(name, bl);
  // 把属性变更交给复合写入口并由用户句柄接收最终状态。
  return aio_operate(oid, &op, c, snapc, nullptr, 0);
}

namespace {
// 用两层完成对象隔开内部属性解码与最终用户通知。
struct AioGetxattrsData {
  // 保存调用者的结果地址，并为外层句柄取得独立引用。
  AioGetxattrsData(librados::AioCompletionImpl *c, map<string, bufferlist>* attrset,
		   librados::RadosClient *_client) :
    user_completion(c), user_attrset(attrset), client(_client) {}
  // 内部回调整理完输出后通过此任务发布用户结果。
  struct librados::CB_AioCompleteAndSafe user_completion;
  // 解码先写到临时表，避免用户看到正在填充的集合。
  map<string, bufferlist> result_attrset;
  // 借用外部集合，调用方须保持其有效直到完成。
  map<std::string, bufferlist>* user_attrset;
  // 保留客户端指针供回调访问上下文。
  librados::RadosClient *client;
};
}

// 在内部读回调中整理属性，再同步调用外层完成任务。
static void aio_getxattrs_complete(rados_completion_t c, void *arg) {
  // 取回提交时分配的跨回调状态。
  AioGetxattrsData *cdata = reinterpret_cast<AioGetxattrsData*>(arg);
  // 从内部句柄获取最终结果，不能沿用提交返回值。
  int rc = rados_aio_get_return_value(c);
  // 失败也清空先前内容，避免调用者误用上次结果。
  cdata->user_attrset->clear();
  // 只有读成功才逐项转交属性值。
  if (rc >= 0) {
    // 遍历已解码的全部条目，按原属性名写入外部集合。
    for (map<string,bufferlist>::iterator p = cdata->result_attrset.begin();
	 p != cdata->result_attrset.end();
	 ++p) {
      ldout(cdata->client->cct, 10) << "IoCtxImpl::getxattrs: xattr=" << p->first << dendl;
      (*cdata->user_attrset)[p->first] = p->second;
    }
  }
  // 集合就绪后发布同一返回码，并在当前回调中执行用户通知。
  cdata->user_completion(rc);
  // 归还内部句柄创建时的引用，回调任务还持有自己的引用。
  ((librados::AioCompletionImpl*)c)->put();
  // 用户通知已返回，可以释放临时表及关联状态。
  delete cdata;
}

// 异步读取全部扩展属性，先完成内部读再交付整理后的集合。
int librados::IoCtxImpl::aio_getxattrs(const object_t& oid, AioCompletionImpl *c,
				       map<std::string, bufferlist>& attrset)
{
  // 为跨越异步边界的临时属性表和用户回调分配存储。
  AioGetxattrsData *cdata = new AioGetxattrsData(c, &attrset, client);
  ::ObjectOperation rd;
  // 先附加版本条件，再绑定内部解码目标。
  prepare_assert_ops(&rd);
  // 结果由子操作写入临时表，整体读无需另收数据。
  rd.getxattrs(&cdata->result_attrset, NULL);
  // 使用独立句柄，防止内部读结束时过早唤醒用户。
  librados::AioCompletionImpl *comp = new librados::AioCompletionImpl;
  // 把临时状态作为回调参数交给内部完成路径回收。
  comp->set_complete_callback(cdata, aio_getxattrs_complete);
  // 事务号记在内部句柄上，外层用户句柄不直接接收它。
  return aio_operate_read(oid, &rd, comp, 0, NULL);
}

// 按首次提交的事务号申请取消，请求已结束或换号重提时即使未命中也可返回零。
int librados::IoCtxImpl::aio_cancel(AioCompletionImpl *c)
{
  // 普通请求命中后以 -ECANCELED 完成，拆分读则逐个取消子请求，由子请求汇合收尾。
  return objecter->op_cancel(c->tid, -ECANCELED);
}


// 按哈希定位放置组，异步列出命中集合的时间区间。
int librados::IoCtxImpl::hit_set_list(uint32_t hash, AioCompletionImpl *c,
			      std::list< std::pair<time_t, time_t> > *pls)
{
  // 用普通读完成处理器交付状态，不登记写。
  Context *oncomplete = new C_aio_Complete(c);
  c->is_read = true;
  c->io = this;

  ::ObjectOperation rd;
  // 子操作将解码后的时间区间直接填入调用方列表。
  rd.hit_set_ls(pls, NULL);
  // 这里只需当前池和传入的哈希，无需对象名称。
  object_locator_t oloc(poolid);
  // 构造放置组级读取，不要求对象版本。
  Objecter::Op *o = objecter->prepare_pg_read_op(
    hash, oloc, rd, NULL, extra_op_flags, oncomplete, NULL, NULL);
  // 提交列表查询并保留取消所需的事务号。
  objecter->op_submit(o, &c->tid);
  return 0;
}

// 在目标放置组查找指定时间对应的命中集合。
int librados::IoCtxImpl::hit_set_get(uint32_t hash, AioCompletionImpl *c,
				     time_t stamp,
				     bufferlist *pbl)
{
  // 让读完成处理器持有用户句柄，并绑定回调执行上下文。
  Context *oncomplete = new C_aio_Complete(c);
  c->is_read = true;
  c->io = this;

  ::ObjectOperation rd;
  // 将秒级时间戳转换为内部时间，结果写入指定列表。
  rd.hit_set_get(ceph::real_clock::from_time_t(stamp), pbl, 0);
  // 构造只指定池的定位器，让传入哈希选择放置组。
  object_locator_t oloc(poolid);
  // 以放置组读提交该子操作，数据由子操作自行接收。
  Objecter::Op *o = objecter->prepare_pg_read_op(
    hash, oloc, rd, NULL, extra_op_flags, oncomplete, NULL, NULL);
  // 保存查询事务号，命中集合内容在完成后可读。
  objecter->op_submit(o, &c->tid);
  return 0;
}

// 默认删除允许在满池条件下请求释放空间。
int librados::IoCtxImpl::remove(const object_t& oid)
{
  ::ObjectOperation op;
  // 先把待用版本作为删除前提。
  prepare_assert_ops(&op);
  // 对整个对象发出移除操作。
  op.remove();
  // 显式附加满池强制标志并等待结果。
  return operate(oid, &op, nullptr, CEPH_OSD_FLAG_FULL_FORCE);
}

// 按调用者给出的标志同步删除。
int librados::IoCtxImpl::remove(const object_t& oid, int flags)
{
  ::ObjectOperation op;
  // 先检查可能设置的对象版本再移除。
  prepare_assert_ops(&op);
  // 将删除作为复合写的变更项。
  op.remove();
  // 此重载原样传入单次标志，不补默认重载的强制位。
  return operate(oid, &op, NULL, flags);
}

// 同步调整对象的逻辑长度。
int librados::IoCtxImpl::trunc(const object_t& oid, uint64_t size)
{
  ::ObjectOperation op;
  // 将原对象版本约束放在修改长度之前。
  prepare_assert_ops(&op);
  // 参数是目标总字节数，并非要裁掉的字节数。
  op.truncate(size);
  // 等待对象长度变更的实际结果。
  return operate(oid, &op, NULL);
}

int librados::IoCtxImpl::get_inconsistent_objects(const pg_t& pg,
						  const librados::object_id_t& start_after,
						  uint64_t max_to_get,
						  AioCompletionImpl *c,
						  std::vector<inconsistent_obj_t>* objects,
						  uint32_t* interval)
{
  Context *oncomplete = new C_aio_Complete(c);
  c->is_read = true;
  c->io = this;

  ::ObjectOperation op;
  op.scrub_ls(start_after, max_to_get, objects, interval, &c->rval);
  object_locator_t oloc{poolid, pg.ps()};
  Objecter::Op *o = objecter->prepare_pg_read_op(
    oloc.hash, oloc, op, nullptr, extra_op_flags, oncomplete,
    nullptr, nullptr);
  objecter->op_submit(o, &c->tid);
  return 0;
}

int librados::IoCtxImpl::get_inconsistent_snapsets(const pg_t& pg,
						   const librados::object_id_t& start_after,
						   uint64_t max_to_get,
						   AioCompletionImpl *c,
						   std::vector<inconsistent_snapset_t>* snapsets,
						   uint32_t* interval)
{
  Context *oncomplete = new C_aio_Complete(c);
  c->is_read = true;
  c->io = this;

  ::ObjectOperation op;
  op.scrub_ls(start_after, max_to_get, snapsets, interval, &c->rval);
  object_locator_t oloc{poolid, pg.ps()};
  Objecter::Op *o = objecter->prepare_pg_read_op(
    oloc.hash, oloc, op, nullptr, extra_op_flags, oncomplete,
    nullptr, nullptr);
  objecter->op_submit(o, &c->tid);
  return 0;
}

// 提交旧式映射的编码更新命令。
int librados::IoCtxImpl::tmap_update(const object_t& oid, bufferlist& cmdbl)
{
  ::ObjectOperation wr;
  // 更新前附加一次性版本约束。
  prepare_assert_ops(&wr);
  // 将命令列表作为映射更新的输入。
  wr.tmap_update(cmdbl);
  // 经同步写入口等待映射变更结果。
  return operate(oid, &wr, NULL);
}

// 通过读路径执行对象类方法并取回输出。
int librados::IoCtxImpl::exec(const object_t& oid,
			      const char *cls, const char *method,
			      bufferlist& inbl, bufferlist& outbl)
{
  ::ObjectOperation rd;
  // 在方法调用前加入待用版本检查。
  prepare_assert_ops(&rd);
  // 把类名、方法名和编码参数合成调用子操作。
  rd.call(cls, method, inbl);
  // 将对象类专用的副本读限制传给同步读入口。
  return operate_read(oid, &rd, &outbl, 0, objclass_flags_mask);
}

// 异步执行对象类方法，直接用外部列表接收输出。
int librados::IoCtxImpl::aio_exec(const object_t& oid, AioCompletionImpl *c,
				  const char *cls, const char *method,
				  bufferlist& inbl, bufferlist *outbl)
{
  FUNCTRACE(client->cct);
  // 让普通完成处理器持有方法调用的结果句柄。
  Context *oncomplete = new C_aio_Complete(c);

#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) oncomplete)->oid = oid;
#endif
  // 按读路径绑定上下文，不参加写刷新。
  c->is_read = true;
  c->io = this;

  ::ObjectOperation rd;
  // 先附加本次方法调用所需的版本约束。
  prepare_assert_ops(&rd);
  // 编码目标类、方法和输入参数。
  rd.call(cls, method, inbl);
  // 应用对象类掩码并直接提供版本地址，此处不经过读版本辅助函数。
  Objecter::Op *o = objecter->prepare_read_op(
    oid, oloc, rd, snap_seq, outbl, extra_op_flags, objclass_flags_mask, oncomplete, &c->objver);
  // 引擎接手后方法状态和列表内容要等完成再取。
  objecter->op_submit(o, &c->tid);
  return 0;
}

// 使用调用方的连续缓冲区接收异步对象类方法输出。
int librados::IoCtxImpl::aio_exec(const object_t& oid, AioCompletionImpl *c,
				  const char *cls, const char *method,
				  bufferlist& inbl, char *buf, size_t out_len)
{
  FUNCTRACE(client->cct);
  // 保留完成对象，使内嵌接收列表一直存活到方法返回。
  Context *oncomplete = new C_aio_Complete(c);

#if defined(WITH_EVENTTRACE)
  ((C_aio_Complete *) oncomplete)->oid = oid;
#endif
  // 绑定读上下文供结果回调派发使用。
  c->is_read = true;
  c->io = this;
  // 清除旧内容，再按给定容量借用外部接收内存。
  c->bl.clear();
  c->bl.push_back(buffer::create_static(out_len, buf));
  // 同时保存列表与原地址，完成时检查是否需要复制。
  c->blp = &c->bl;
  c->out_buf = buf;

  ::ObjectOperation rd;
  // 将版本要求排在方法调用之前。
  prepare_assert_ops(&rd);
  // 方法输入独立于用户提供的输出区。
  rd.call(cls, method, inbl);
  // 使用内嵌接收列表及对象类读掩码，并直接请求回填版本。
  Objecter::Op *o = objecter->prepare_read_op(
    oid, oloc, rd, snap_seq, &c->bl, extra_op_flags, objclass_flags_mask, oncomplete, &c->objver);
  // 提交事务号可用于取消，缓冲区需保留到方法完成。
  objecter->op_submit(o, &c->tid);
  return 0;
}

// 同步读取连续数据，成功时报告实际取得的字节数。
int librados::IoCtxImpl::read(const object_t& oid,
			      bufferlist& bl, size_t len, uint64_t off)
{
  // 读长度必须能用有符号返回类型表示。
  if (len > (size_t) INT_MAX)
    return -EDOM;
  OID_EVENT_TRACE(oid.name.c_str(), "RADOS_READ_OP_BEGIN");

  ::ObjectOperation rd;
  // 读取前先检查待用的对象版本条件。
  prepare_assert_ops(&rd);
  // 在指定字节范围读取，输出列表同时用于接收数据。
  rd.read(off, len, &bl, NULL, NULL);
  // 等待复合读结束后才解释输出长度。
  int r = operate_read(oid, &rd, &bl);
  // 错误优先于输出内容，不能把失败当成零字节读取。
  if (r < 0)
    return r;

  if (bl.length() < len) {
    ldout(client->cct, 10) << "Returned length " << bl.length()
	     << " less than original length "<< len << dendl;
  }

  // 短读仍然成功，不能用请求长度替代实际长度。
  return bl.length();
}

// 比较对象指定起点的数据，调用方直接获取比较状态。
int librados::IoCtxImpl::cmpext(const object_t& oid, uint64_t off,
                                bufferlist& cmp_bl)
{
  // 先限制比较输入的总字节数。
  if (cmp_bl.length() > UINT_MAX/2)
    return -E2BIG;

  ::ObjectOperation op;
  // 在区间比较之前先加入对象版本约束。
  prepare_assert_ops(&op);
  // 以输入列表决定比较长度，不另设子操作返回地址。
  op.cmpext(off, cmp_bl, NULL);
  // 无需读出对象内容，只等待比较结果。
  return operate_read(oid, &op, NULL);
}

// 获取指定范围的区段分布，成功值为区段数量。
int librados::IoCtxImpl::mapext(const object_t& oid,
				uint64_t off, size_t len,
				std::map<uint64_t,uint64_t>& m)
{
  bufferlist bl;

  // 这把局部锁保护映射查询的应答标志和返回码。
  ceph::mutex mylock = ceph::make_mutex("IoCtxImpl::read::mylock");
  ceph::condition_variable cond;
  bool done;
  int r;
  // 让引擎结束时通过条件回调通知本线程。
  Context *onack = new C_SafeCond(mylock, cond, &done, &r);

  // 在当前快照查询字节范围，编码后的映射暂存到局部列表。
  objecter->mapext(oid, oloc,
		   off, len, snap_seq, &bl, extra_op_flags,
		   onack);

  {
    // 等待阶段释放锁，完成后才可解码应答缓冲区。
    unique_lock l{mylock};
    cond.wait(l, [&done] { return done;});
  }
  ldout(client->cct, 10) << "Objecter returned from read r=" << r << dendl;

  // 失败回复不能作为有效的区段映射解码。
  if (r < 0)
    return r;

  // 从回复开头读取各段的字节起点和长度。
  auto iter = bl.cbegin();
  decode(m, iter);

  // 返回映射条目数，区段本身的数据没有传回。
  return m.size();
}

// 同步稀疏读分别输出区段布局及有效数据。
int librados::IoCtxImpl::sparse_read(const object_t& oid,
				     std::map<uint64_t,uint64_t>& m,
				     bufferlist& data_bl, size_t len,
				     uint64_t off)
{
  // 即使区间包含空洞也按请求总长检查读上限。
  if (len > (size_t) INT_MAX)
    return -EDOM;

  ::ObjectOperation rd;
  // 将版本条件放到稀疏读取之前。
  prepare_assert_ops(&rd);
  // 将区段映射和数据列表直接绑定到子操作的解码位置。
  rd.sparse_read(off, len, &m, &data_bl, NULL);

  // 不另接收整体输出，等待子操作处理完回复。
  int r = operate_read(oid, &rd, NULL);
  // 失败直接返回错误，避免解释不完整的区段表。
  if (r < 0)
    return r;

  // 返回区段个数，数据字节数需从输出列表获得。
  return m.size();
}

// 请求按指定算法和分块计算对象范围的校验值。
int librados::IoCtxImpl::checksum(const object_t& oid, uint8_t type,
				  const bufferlist &init_value, size_t len,
				  uint64_t off, size_t chunk_size,
				  bufferlist *pbl)
{
  // 校验覆盖范围也不能超过此处允许的读长度。
  if (len > (size_t) INT_MAX) {
    return -EDOM;
  }

  ::ObjectOperation rd;
  // 在计算前约束目标对象的版本。
  prepare_assert_ops(&rd);
  // 传入算法初值、字节范围和块大小，结果由子操作写入输出列表。
  rd.checksum(type, init_value, off, len, chunk_size, pbl, nullptr, nullptr);

  // 通过读请求等待计算和解码结束。
  int r = operate_read(oid, &rd, nullptr);
  // 负值透传，成功统一返回零而非校验值个数。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 同步读取对象大小并按需输出整秒修改时间。
int librados::IoCtxImpl::stat(const object_t& oid, uint64_t *psize, time_t *pmtime)
{
  uint64_t size;
  real_time mtime;

  // 调用者只关心时间时用栈变量接收大小。
  if (!psize)
    psize = &size;

  ::ObjectOperation rd;
  // 先附加可选版本约束，确保查询针对期望版本。
  prepare_assert_ops(&rd);
  // 大小直接回填，修改时间暂用内部时间类型保存。
  rd.stat(psize, &mtime, nullptr);
  // 等待状态子操作解码完毕。
  int r = operate_read(oid, &rd, NULL);

  // 查询成功且需要时间时才转换，失败不改写用户时间。
  if (r >= 0 && pmtime) {
    *pmtime = real_clock::to_time_t(mtime);
  }

  return r;
}

// 查询对象属性并在输出中保留修改时间的纳秒部分。
int librados::IoCtxImpl::stat2(const object_t& oid, uint64_t *psize, struct timespec *pts)
{
  uint64_t size;
  ceph::real_time mtime;

  // 未提供大小地址时就地接收并丢弃该字段。
  if (!psize)
    psize = &size;

  ::ObjectOperation rd;
  // 先消耗可能存在的版本条件。
  prepare_assert_ops(&rd);
  // 底层仍使用统一的内部时间类型接收回复。
  rd.stat(psize, &mtime, nullptr);
  // 同步等待对象状态查询结束。
  int r = operate_read(oid, &rd, NULL);
  // 失败时不转换未取得的时间。
  if (r < 0) {
    return r;
  }

  // 仅对要求时间的调用者拆分秒和纳秒。
  if (pts) {
    *pts = ceph::real_clock::to_timespec(mtime);
  }

  return 0;
}

// 同步读取单个属性，成功返回值的实际长度。
int librados::IoCtxImpl::getxattr(const object_t& oid,
				    const char *name, bufferlist& bl)
{
  ::ObjectOperation rd;
  // 在取属性前限定对象版本。
  prepare_assert_ops(&rd);
  // 绑定属性名及二进制值的接收列表。
  rd.getxattr(name, &bl, NULL);
  // 等待读请求和属性输出完成。
  int r = operate_read(oid, &rd, &bl);
  // 属性不存在等错误不能等同于属性值为空。
  if (r < 0)
    return r;

  // 按字节计数，不依赖字符串终止符。
  return bl.length();
}

// 同步移除命名扩展属性。
int librados::IoCtxImpl::rmxattr(const object_t& oid, const char *name)
{
  ::ObjectOperation op;
  // 删除前追加待用的版本约束。
  prepare_assert_ops(&op);
  // 指定要移除的属性名。
  op.rmxattr(name);
  // 通过对象变更路径等待删除结果。
  return operate(oid, &op, NULL);
}

// 同步更新单个扩展属性。
int librados::IoCtxImpl::setxattr(const object_t& oid,
				    const char *name, bufferlist& bl)
{
  ::ObjectOperation op;
  // 将待用的版本断言排在属性更新前。
  prepare_assert_ops(&op);
  // 以属性名绑定待写入的二进制值。
  op.setxattr(name, bl);
  // 依照当前写快照提交并等待执行结果。
  return operate(oid, &op, NULL);
}

// 获取全部属性，用本次查询结果替换用户集合。
int librados::IoCtxImpl::getxattrs(const object_t& oid,
				     map<std::string, bufferlist>& attrset)
{
  map<string, bufferlist> aset;

  ::ObjectOperation rd;
  // 如有版本要求，在枚举属性前检查。
  prepare_assert_ops(&rd);
  // 先解码到本次调用独有的临时表。
  rd.getxattrs(&aset, NULL);
  // 等待属性表填充结束，无需接收整体数据列表。
  int r = operate_read(oid, &rd, NULL);

  // 即使请求失败也不保留用户集合中的旧条目。
  attrset.clear();
  // 只在成功时转交解码出的属性。
  if (r >= 0) {
    // 逐一复制属性名和对应的值列表，直到临时表末尾。
    for (map<string,bufferlist>::iterator p = aset.begin(); p != aset.end(); ++p) {
      ldout(client->cct, 10) << "IoCtxImpl::getxattrs: xattr=" << p->first << dendl;
      attrset[p->first.c_str()] = p->second;
    }
  }

  return r;
}

// 保存同步操作返回的版本，多个线程共享同一个槽位。
void librados::IoCtxImpl::set_sync_op_version(version_t ver)
{
  ANNOTATE_BENIGN_RACE_SIZED(&last_objver, sizeof(last_objver),
                             "IoCtxImpl last_objver");
  // 直接覆盖旧值，无最大值比较，也不区分对象。
  last_objver = ver;
}

namespace librados {
// 观察处理器等持有侵入式指针时延长上下文寿命。
void intrusive_ptr_add_ref(IoCtxImpl *p) { p->get(); }
// 最后一份上下文引用归还时可能直接销毁对象。
void intrusive_ptr_release(IoCtxImpl *p) { p->put(); }
}

// 将请求引擎的观察事件转交给两代用户接口。
struct WatchInfo {
  // 观察期间持有上下文，旧接口自动应答仍需要它。
  boost::intrusive_ptr<librados::IoCtxImpl> ioctx;
  // 保存被观察的对象名，以便把应答送回同一对象。
  object_t oid;
  // 旧回调只接收通知内容，适配层负责应答。
  librados::WatchCtx *ctx;
  // 新回调可获取通知标识并接收观察错误。
  librados::WatchCtx2 *ctx2;

  // 保留上下文和对象名，普通模式仅借用两种回调指针。
  WatchInfo(librados::IoCtxImpl *io, object_t o,
	    librados::WatchCtx *c, librados::WatchCtx2 *c2)
    : ioctx(io), oid(o), ctx(c), ctx2(c2) {}

  // 将一次通知分发给实际登记的观察者。
  void handle_notify(uint64_t notify_id,
		     uint64_t cookie,
		     uint64_t notifier_id,
		     bufferlist& bl) {
    ldout(ioctx->client->cct, 10) << __func__ << " " << notify_id
				  << " cookie " << cookie
				  << " notifier_id " << notifier_id
				  << " len " << bl.length()
				  << dendl;

    // 新接口拿到通知号、句柄和发送方标识，可自行应答。
    if (ctx2)
      ctx2->handle_notify(notify_id, cookie, notifier_id, bl);
    // 两个入口分别检查，旧接口仍按兼容参数调用。
    if (ctx) {
      ctx->notify(0, 0, bl);

      // send ACK back to OSD if using legacy protocol
      bufferlist empty;
      // 旧回调返回后自动发送空应答，关联本次通知号与观察句柄。
      ioctx->notify_ack(oid, notify_id, cookie, empty);
    }
  }
  // 按观察句柄报告长驻请求的错误。
  void handle_error(uint64_t cookie, int err) {
    ldout(ioctx->client->cct, 10) << __func__ << " cookie " << cookie
				  << " err " << err
				  << dendl;
    // 只有新接口提供独立错误入口。
    if (ctx2)
      ctx2->handle_error(cookie, err);
  }

  // 将请求引擎交来的事件按错误状态分流。
  void operator()(bs::error_code ec,
		  uint64_t notify_id,
		  uint64_t cookie,
		  uint64_t notifier_id,
		  bufferlist&& bl) {
    // 错误事件转换为整数码，不按正常通知发送应答。
    if (ec) {
      handle_error(cookie, ceph::from_error_code(ec));
    } else {
      // 成功事件保留发送者身份并转交数据列表。
      handle_notify(notify_id, cookie, notifier_id, bl);
    }
  }
};

// internal WatchInfo that owns the context memory
// 内部适配器负责在观察生命周期结束后销毁回调对象。
struct InternalWatchInfo : public WatchInfo {
  // 持有旧式接口包装对象，基类只借用它。
  std::unique_ptr<librados::WatchCtx> ctx;
  // 持有支持错误通知的新式接口包装对象。
  std::unique_ptr<librados::WatchCtx2> ctx2;

  // 基类负责分发，派生类同时接管两个传入指针的所有权。
  InternalWatchInfo(librados::IoCtxImpl *io, object_t o,
                    librados::WatchCtx *c, librados::WatchCtx2 *c2)
    : WatchInfo(io, o, c, c2), ctx(c), ctx2(c2) {}
};

// 未指定断连保留时间时沿用零值的注册语义。
int librados::IoCtxImpl::watch(const object_t& oid, uint64_t *handle,
                               librados::WatchCtx *ctx,
                               librados::WatchCtx2 *ctx2,
                               bool internal)
{
  // 转发用户选择的回调所有权，不在这里重复登记。
  return watch(oid, handle, ctx, ctx2, 0, internal);
}

// 同步建立持续观察，只有注册成功才保留有效句柄。
int librados::IoCtxImpl::watch(const object_t& oid, uint64_t *handle,
                               librados::WatchCtx *ctx,
                               librados::WatchCtx2 *ctx2,
                               uint32_t timeout,
                               bool internal)
{
  ::ObjectOperation wr;
  version_t objver;
  C_SaferCond onfinish;

  // 先在引擎登记长驻请求，后续通知按其句柄路由。
  boost::intrusive_ptr linger_op = objecter->linger_register(oid, oloc,
                                                             extra_op_flags);
  // 发往服务端的观察标识与本地返回的句柄一致。
  *handle = linger_op->get_cookie();
  // 内部包装对象由观察处理器持有，外部传入的对象只借用。
  if (internal) {
    linger_op->handle = InternalWatchInfo(this, oid, ctx, ctx2);
  } else {
    linger_op->handle = WatchInfo(this, oid, ctx, ctx2);
  }
  // 让待用的版本检查先于服务端注册操作。
  prepare_assert_ops(&wr);
  // 编码观察句柄和以秒计的断连保留时间。
  wr.watch(*handle, CEPH_OSD_WATCH_OP_WATCH, timeout);
  bufferlist bl;
  // 将注册请求和后续事件处理器关联，初次应答另交给等待条件。
  objecter->linger_watch(linger_op.get(), wr,
			 snapc, ceph::real_clock::now(), bl,
			 &onfinish,
			 &objver);

  // 等的是注册结果，后续通知可在此函数返回后继续到达。
  int r = onfinish.wait();

  // 记录这次同步注册操作的对象版本。
  set_sync_op_version(objver);

  // 注册失败要撤销本地登记并使已经写出的句柄失效。
  if (r < 0) {
    // 先注销引擎中的长驻请求，再把调用方句柄清零。
    objecter->linger_cancel(linger_op.get());
    *handle = 0;
  }

  return r;
}

// 默认超时的异步观察沿用带超时版本的所有权规则。
int librados::IoCtxImpl::aio_watch(const object_t& oid,
                                   AioCompletionImpl *c,
                                   uint64_t *handle,
                                   librados::WatchCtx *ctx,
                                   librados::WatchCtx2 *ctx2,
                                   bool internal) {
  // 传零表示本次没有另行指定断连保留时长。
  return aio_watch(oid, c, handle, ctx, ctx2, 0, internal);
}

// 异步注册时先交出句柄，再经完成对象报告是否注册成功。
int librados::IoCtxImpl::aio_watch(const object_t& oid,
                                   AioCompletionImpl *c,
                                   uint64_t *handle,
                                   librados::WatchCtx *ctx,
                                   librados::WatchCtx2 *ctx2,
                                   uint32_t timeout,
                                   bool internal)
{
  // 在提交观察之前创建可按句柄查找的长驻请求。
  boost::intrusive_ptr linger_op = objecter->linger_register(oid, oloc,
                                                             extra_op_flags);
  // 绑定上下文供注册失败时安排注销和用户回调。
  c->io = this;
  // 成功时保留观察，只有失败才延后注销。
  Context *oncomplete = new C_aio_linger_Complete(c, linger_op, false);

  ::ObjectOperation wr;
  // 提前写出观察标识，单凭非零句柄不能判断注册成功。
  *handle = linger_op->get_cookie();
  // 内部模式接管回调对象，外部模式要求调用方维持其寿命。
  if (internal) {
    linger_op->handle = InternalWatchInfo(this, oid, ctx, ctx2);
  } else {
    linger_op->handle = WatchInfo(this, oid, ctx, ctx2);
  }

  // 先将版本断言纳入本次注册。
  prepare_assert_ops(&wr);
  // 将观察标识和秒级超时写入服务端操作。
  wr.watch(*handle, CEPH_OSD_WATCH_OP_WATCH, timeout);
  bufferlist bl;
  // 初次应答写回版本并触发完成处理器，后续事件走观察处理器。
  objecter->linger_watch(linger_op.get(), wr,
                         snapc, ceph::real_clock::now(), bl,
                         oncomplete, &c->objver);

  // 此处不等待注册，也不会像同步失败分支那样清零句柄。
  return 0;
}


// 对指定通知返回观察者的应答内容。
int librados::IoCtxImpl::notify_ack(
  const object_t& oid,
  uint64_t notify_id,
  uint64_t cookie,
  bufferlist& bl)
{
  ::ObjectOperation rd;
  // 将待用版本条件放在应答操作之前。
  prepare_assert_ops(&rd);
  // 用通知号和观察句柄标明此次回复属于哪轮通知和哪位观察者。
  rd.notify_ack(notify_id, cookie, bl);
  // notify_ack must go to the primary OSD
  // 强制发往主副本且不传完成处理器，返回零不确认对端已收到。
  objecter->read_primary(oid, oloc, rd, snap_seq, (bufferlist*)NULL,
                         extra_op_flags, 0, 0);
  return 0;
}

// 检查观察是否仍连接，成功时给出以毫秒计的时间上界。
int librados::IoCtxImpl::watch_check(uint64_t cookie)
{
  // 按句柄取强引用，保证检查期间观察记录仍在。
  boost::intrusive_ptr linger_op = objecter->linger_by_cookie(cookie);
  // 本地找不到登记时直接报告未连接。
  if (!linger_op) {
    return -ENOTCONN;
  }
  // 引擎同时考虑有效时间、未处理事件和最近错误。
  auto r = objecter->linger_check(linger_op.get());
  // 成功时截断到毫秒再加一，避免低估时长或返回零。
  if (r)
    return 1 + std::chrono::duration_cast<
      std::chrono::milliseconds>(*r).count();
  else
    // 失败时将引擎错误转换为负返回码。
    return ceph::from_error_code(r.error());
}

// 同步撤销观察，区分本地注销与服务端请求结束。
int librados::IoCtxImpl::unwatch(uint64_t cookie)
{
  // 通过句柄恢复原观察目标并保持其存活。
  boost::intrusive_ptr linger_op = objecter->linger_by_cookie(cookie);
  // 无本地登记时不构造远端撤销请求。
  if (!linger_op) {
    return -ENOTCONN;
  }

  C_SaferCond onfinish;
  version_t ver = 0;

  ::ObjectOperation wr;
  // 在撤销前附加待用版本要求。
  prepare_assert_ops(&wr);
  // 用原句柄标识要移除的观察关系。
  wr.watch(cookie, CEPH_OSD_WATCH_OP_UNWATCH);
  // 针对登记中的原对象发出变更，结果和版本由等待路径接收。
  objecter->mutate(linger_op->target.base_oid, oloc, wr,
		   snapc, ceph::real_clock::now(), extra_op_flags,
		   &onfinish, &ver);
  // 提交后立即停止本地长驻跟踪，不等服务端结果。
  objecter->linger_cancel(linger_op.get());

  // 等待撤销返回码，失败时这里也不会重建本地观察。
  int r = onfinish.wait();
  // 保存本次同步变更得到的版本。
  set_sync_op_version(ver);
  return r;
}

// 异步撤销用同一完成接口报告无效句柄和远端结果。
int librados::IoCtxImpl::aio_unwatch(uint64_t cookie, AioCompletionImpl *c)
{
  // 先绑定上下文，再按句柄查找长驻请求。
  c->io = this;
  boost::intrusive_ptr linger_op = objecter->linger_by_cookie(cookie);
  // 失效句柄没有远端请求可等待，仍须异步完成。
  if (!linger_op) {
    // reject invalid cookies with ENOTCONN, but deliver to the
    // AioCompletion instead of returning directly
    // 由执行器把未连接错误写入句柄并运行已登记的回调。
    boost::asio::defer(client->finish_strand,
        boost::asio::append(CB_AioCompleteAndSafe(c), -ENOTCONN));

    // 提交返回零与完成结果为负可以同时成立。
    return 0;
  }
  // 有效句柄在变更结束后总要安排注销，包含远端失败的情形。
  Context *oncomplete = new C_aio_linger_Complete(c, linger_op, true);

  ::ObjectOperation wr;
  // 在撤销操作前加入版本约束。
  prepare_assert_ops(&wr);
  // 沿用原观察标识构造撤销子操作。
  wr.watch(cookie, CEPH_OSD_WATCH_OP_UNWATCH);
  // 以登记的对象为目标，异步交付变更状态和版本。
  objecter->mutate(linger_op->target.base_oid, oloc, wr,
		   snapc, ceph::real_clock::now(), extra_op_flags,
		   oncomplete, &c->objver);
  return 0;
}

// 同步通知分两步等待发起应答和观察者回复汇总。
int librados::IoCtxImpl::notify(const object_t& oid, bufferlist& bl,
				uint64_t timeout_ms,
				bufferlist *preply_bl,
				char **preply_buf, size_t *preply_buf_len)
{
  // 登记临时长驻请求，用句柄关联稍后到达的通知结果。
  boost::intrusive_ptr linger_op = objecter->linger_register(oid, oloc,
                                                             extra_op_flags);

  // 汇总回复有独立等待条件，不能用发起应答替代。
  C_SaferCond notify_finish_cond;
  // 持有待执行工作，供汇总回调在引擎的执行环境中完成。
  auto e = boost::asio::prefer(
    objecter->service.get_executor(),
    boost::asio::execution::outstanding_work.tracked);
  // 发起前先装好汇总入口，避免快速回复找不到接收者。
  linger_op->on_notify_finish =
    boost::asio::bind_executor(
      std::move(e),
      // 先填用户输出再唤醒汇总等待者，因此相关栈地址必须保留到回调结束。
      CB_notify_Finish(client->cct, &notify_finish_cond,
                       objecter, linger_op.get(), preply_bl,
                       preply_buf, preply_buf_len));
  // 未显式指定毫秒数时使用上下文配置的秒数。
  uint32_t timeout = notify_timeout;
  // 非零参数除以一千向下取整，例如五百毫秒会编码为零秒。
  if (timeout_ms)
    timeout = timeout_ms / 1000;

  // Construct RADOS op
  ::ObjectOperation rd;
  // 附加版本约束后再请求发出通知。
  prepare_assert_ops(&rd);
  bufferlist inbl;
  // 以登记句柄关联通知，将协议版本、秒级超时和内容编码到输入中。
  rd.notify(linger_op->get_cookie(), 1, timeout, bl, &inbl);

  // Issue RADOS op
  // 另建条件接收发起操作的返回码。
  C_SaferCond onack;
  version_t objver;
  // 在当前读快照发出长驻通知，初次应答负责回填版本。
  objecter->linger_notify(linger_op.get(),
			  rd, snap_seq, inbl, NULL,
			  &onack, &objver);

  ldout(client->cct, 10) << __func__ << " issued linger op " << linger_op << dendl;
  // 首先确定发起是否成功，此时汇总回调也可能已经到达。
  int r = onack.wait();
  ldout(client->cct, 10) << __func__ << " linger op " << linger_op
			 << " acked (" << r << ")" << dendl;

  // 发起成功才用汇总状态作为最终返回码。
  if (r == 0) {
    ldout(client->cct, 10) << __func__ << " waiting for watch_notify finish "
			   << linger_op << dendl;
    // 等待输出填写完毕，超时等汇总错误也会传回。
    r = notify_finish_cond.wait();

  } else {
    ldout(client->cct, 10) << __func__ << " failed to initiate notify, r = "
			   << r << dendl;
    // 发起失败时引擎也会派发汇总回调，等它停止访问栈上条件，仍返回发起错误。
    notify_finish_cond.wait();
  }

  // 两路均结束后解除长驻登记，避免后续再跟踪该通知。
  objecter->linger_cancel(linger_op.get());

  // 保存发起请求取得的对象版本，返回码则按上述两阶段选择。
  set_sync_op_version(objver);
  return r;
}

// 异步通知由两路回调汇合，无需调用线程阻塞等待。
int librados::IoCtxImpl::aio_notify(const object_t& oid, AioCompletionImpl *c,
                                    bufferlist& bl, uint64_t timeout_ms,
                                    bufferlist *preply_bl, char **preply_buf,
                                    size_t *preply_buf_len)
{
  // 在发送前先建立能接收汇总消息的长驻请求。
  boost::intrusive_ptr linger_op = objecter->linger_register(oid, oloc,
                                                             extra_op_flags);

  // 保存派发最终回调和延迟注销所需的上下文。
  c->io = this;

  // 汇合对象同时保留长驻请求与用户完成句柄。
  C_aio_notify_Complete *oncomplete = new C_aio_notify_Complete(c, linger_op);
  // 让执行器跟踪尚未运行的汇总任务。
  auto e = boost::asio::prefer(
    objecter->service.get_executor(),
    boost::asio::execution::outstanding_work.tracked);
  // 将回复处理器绑定到引擎执行器，先装好入口再发起通知。
  linger_op->on_notify_finish =
    boost::asio::bind_executor(
      std::move(e),
      // 输出写完后调用汇合对象的完成入口，单独到达时仍需等待应答。
      CB_notify_Finish(client->cct, oncomplete,
                       objecter, linger_op.get(),
                       preply_bl, preply_buf,
                       preply_buf_len));
  // 另一路处理器只负责把发起状态送到同一汇合对象。
  Context *onack = new C_aio_notify_Ack(client->cct, oncomplete);

  // 默认超时本身以秒表示，无需再次换算。
  uint32_t timeout = notify_timeout;
  // 非零毫秒参数取整到秒，不足一秒的部分丢弃。
  if (timeout_ms)
    timeout = timeout_ms / 1000;

  // Construct RADOS op
  ::ObjectOperation rd;
  // 版本约束与通知子操作一起提交。
  prepare_assert_ops(&rd);
  bufferlist inbl;
  // 把本次长驻请求的句柄、协议版本和秒级期限编入通知。
  rd.notify(linger_op->get_cookie(), 1, timeout, bl, &inbl);

  // Issue RADOS op
  // 发起应答交给独立处理器，汇总消息由长驻请求上的入口接收。
  objecter->linger_notify(linger_op.get(),
			  rd, snap_seq, inbl, NULL,
			  onack, &c->objver);
  // 返回时两路结果未必齐全，调用者仍须保留回复输出地址。
  return 0;
}

// 向存储端提供预期大小提示，不在这里分配实际对象空间。
int librados::IoCtxImpl::set_alloc_hint(const object_t& oid,
                                        uint64_t expected_object_size,
                                        uint64_t expected_write_size,
					uint32_t flags)
{
  ::ObjectOperation wr;
  // 如有版本限制，先确认目标版本再应用提示。
  prepare_assert_ops(&wr);
  // 将预期对象字节数、单次写字节数和提示标志编码在一起。
  wr.set_alloc_hint(expected_object_size, expected_write_size, flags);
  // 作为对象变更等待提示操作的执行结果。
  return operate(oid, &wr, NULL);
}

// 读取同步请求共用的最近版本，不能据此区分并发请求。
version_t librados::IoCtxImpl::last_version()
{
  return last_objver;
}

// 设置后续构造操作时可消耗一次的对象版本，零会撤销条件。
void librados::IoCtxImpl::set_assert_version(uint64_t ver)
{
  assert_ver = ver;
}

// 修改通知未显式传入毫秒超时时使用的默认秒数。
void librados::IoCtxImpl::set_notify_timeout(uint32_t timeout)
{
  notify_timeout = timeout;
}

// 提交缓存固定请求以限制对象被驱逐。
int librados::IoCtxImpl::cache_pin(const object_t& oid)
{
  ::ObjectOperation wr;
  // 先对目标对象应用待用版本约束。
  prepare_assert_ops(&wr);
  // 将固定动作加入本次对象变更。
  wr.cache_pin();
  // 等待固定请求返回，透传服务端错误。
  return operate(oid, &wr, NULL);
}

// 解除对象在缓存中的固定状态。
int librados::IoCtxImpl::cache_unpin(const object_t& oid)
{
  ::ObjectOperation wr;
  // 解除前检查用户指定的对象版本。
  prepare_assert_ops(&wr);
  // 仅请求解除固定，不在这里发起驱逐。
  wr.cache_unpin();
  // 用同步变更路径取得解除状态。
  return operate(oid, &wr, NULL);
}


///////////////////////////// C_aio_stat_Ack ////////////////////////////

// 为异步状态查询保留完成对象和可选的秒级时间输出。
librados::IoCtxImpl::C_aio_stat_Ack::C_aio_stat_Ack(AioCompletionImpl *_c,
						    time_t *pm)
   : c(_c), pmtime(pm)
{
  // 提交方应在构造完成处理器后才绑定上下文，防止重复使用已绑定句柄。
  ceph_assert(!c->io);
  // 取一份持续到查询结果交付的引用。
  c->get();
}

// 在等待者重新取得完成锁前转换并写出整秒时间。
void librados::IoCtxImpl::C_aio_stat_Ack::finish(int r)
{
  // 保护返回码、完成位及时间写回，等待者必须先重获此锁。
  c->lock.lock();
  c->rval = r;
  c->complete = true;
  // 通知不会释放锁，等待方不能越过下方的时间转换。
  c->cond.notify_all();

  // 查询成功且提供了输出地址才写回整秒时间。
  if (r >= 0 && pmtime) {
    *pmtime = real_clock::to_time_t(mtime);
  }

  // 此处只检查完成回调，单独登记安全回调不会触发派发。
  if (c->callback_complete) {
    // 任务取得独立引用后，按通用顺序运行已登记的两种回调。
    boost::asio::defer(c->io->client->finish_strand, CB_AioComplete(c));
  }

  // 归还查询引用并解锁，让等待线程读取状态与时间。
  c->put_unlock();
}

///////////////////////////// C_aio_stat2_Ack ////////////////////////////

// 为高精度状态查询保留完成对象和时间结构地址。
librados::IoCtxImpl::C_aio_stat2_Ack::C_aio_stat2_Ack(AioCompletionImpl *_c,
						     struct timespec *pt)
   : c(_c), pts(pt)
{
  // 确认句柄尚未绑定请求上下文。
  ceph_assert(!c->io);
  // 由处理器持有引用直到纳秒时间转换结束。
  c->get();
}

// 发布查询结果并按需把原始时间拆成秒和纳秒。
void librados::IoCtxImpl::C_aio_stat2_Ack::finish(int r)
{
  // 与结果查询者共用完成锁，状态和时间写回在同一临界区。
  c->lock.lock();
  c->rval = r;
  c->complete = true;
  // 等待者虽已被唤醒，也要等本函数交出锁才能检查完成位。
  c->cond.notify_all();

  // 失败或未请求时间时跳过输出，保留原有内容。
  if (r >= 0 && pts) {
    *pts = real_clock::to_timespec(mtime);
  }

  // 只有完成回调非空才派发，仅登记安全回调时其指针仍会保留。
  if (c->callback_complete) {
    // 若已派发，通用任务还会继续检查安全回调。
    boost::asio::defer(c->io->client->finish_strand, CB_AioComplete(c));
  }

  // 释放状态查询持有的引用，同时结束结果写入临界区。
  c->put_unlock();
}

//////////////////////////// C_aio_Complete ////////////////////////////////

// 将请求引擎的完成上下文与用户句柄关联。
librados::IoCtxImpl::C_aio_Complete::C_aio_Complete(AioCompletionImpl *_c)
  : c(_c)
{
  // 在提交之前持有独立引用，直到结果处理和写队列收尾全部结束。
  c->get();
}

// 接收最终状态，Objecter 收到 -EAGAIN 且未设 FAIL_ON_EAGAIN 时会先重提，写仍留在原队列。
void librados::IoCtxImpl::C_aio_Complete::finish(int r)
{
  // 在同一把锁下更新完成状态和最终返回值，等待者不能看到中途结果。
  c->lock.lock();
  // Leave an existing rval unless r != 0
  // 非零状态覆盖已有结果，零则允许保留子操作预先写入的错误。
  if (r)
    c->rval = r; // This clears the error set in C_ObjectOperation_scrub_ls::finish()
  // 无论成功失败都标记结束，完成位本身不表达成功。
  c->complete = true;
  // 先唤醒等待线程，线程还需重获锁才能读取下方修正后的返回值。
  c->cond.notify_all();

  // 仅底层返回零且绑定了非空输出时，才按实际数据量重新结算。
  if (r == 0 && c->blp && c->blp->length() > 0) {
    // 裸缓冲区路径遇到非连续结果时报告范围错误，列表接口不受此限制。
    if (c->out_buf && !c->blp->is_contiguous()) {
      c->rval = -ERANGE;
    } else {
      // 返回数据已落在用户地址时省去复制，否则将连续结果拷回。
      if (c->out_buf && !c->blp->is_provided_buffer(c->out_buf))
        // 复制长度取自返回列表，调用方提供的地址在这一刻仍须可写。
        c->blp->begin().copy(c->blp->length(), c->out_buf);

      // 以实际字节数报告短读等情况，不使用提交时的请求长度。
      c->rval = c->blp->length();
    }
  }

  // 任一用户入口存在就排一个任务，先调用完成回调再调用安全回调。
  if (c->callback_complete ||
      c->callback_safe) {
    // 持锁构造任务以取得独立引用，执行器可在写摘链前开始调用用户函数。
    boost::asio::defer(c->io->client->finish_strand, CB_AioComplete(c));
  }

  // 只有登记过的写需要摘链，失败或取消也必须解除对刷新的阻塞。
  if (c->aio_write_seq) {
    // 保持本次完成锁进入写队列，先派发本次回调再推进已满足的刷新。
    c->io->complete_aio_write(c);
  }

#if defined(WITH_EVENTTRACE)
  OID_EVENT_TRACE(oid.name.c_str(), "RADOS_OP_COMPLETE");
#endif
  // 最后归还构造时的引用并释放完成锁，此后不能再访问该句柄。
  c->put_unlock();
}

// 将对象枚举范围按哈希顺序切成相邻区间，返回从零计数的第 n 段。
void librados::IoCtxImpl::object_list_slice(
  const hobject_t start,
  const hobject_t finish,
  const size_t n,
  const size_t m,
  hobject_t *split_start,
  hobject_t *split_finish)
{
  // 起点已是末尾时所有分片均为空，两个边界都用结束哨兵。
  if (start.is_max()) {
    *split_start = hobject_t::get_max();
    *split_finish = hobject_t::get_max();
    return;
  }

  // 反转哈希位序以匹配枚举顺序，用宽整数容纳末尾后一位。
  uint64_t start_hash = hobject_t::_reverse_bits(start.get_hash());
  uint64_t finish_hash =
    // 结束哨兵按二的三十二次方参与计算，避免三十二位回绕。
    finish.is_max() ? 0x100000000 :
    hobject_t::_reverse_bits(finish.get_hash());

  // 以哈希跨度分片，不能据此推断每片对象数相同。
  uint64_t diff = finish_hash - start_hash;
  // 调用者应保证分片数非零且下标合法，相邻两段共享同一个整除边界。
  uint64_t rev_start = start_hash + (diff * n / m);
  uint64_t rev_finish = start_hash + (diff * (n + 1) / m);
  // 首片沿用原始对象起点，保留同哈希内的具体位置。
  if (n == 0) {
    *split_start = start;
  } else {
    // 内部边界反转回对象哈希，使用空对象名构造分界游标。
    *split_start = hobject_t(
      object_t(), string(), CEPH_NOSNAP,
      hobject_t::_reverse_bits(rev_start), poolid, string());
  }

  // 最后一片沿用完整的原结束位置。
  if (n == m - 1)
    *split_finish = finish;
  // 超出可表示的哈希范围时必须改用结束哨兵。
  else if (rev_finish >= 0x100000000)
    *split_finish = hobject_t::get_max();
  else
    // 普通内部终点与下一片起点使用相同的位序转换。
    *split_finish = hobject_t(
      object_t(), string(), CEPH_NOSNAP,
      hobject_t::_reverse_bits(rev_finish), poolid, string());
}

// 同步启用池应用，命令成功后还需等待客户端跟上集群映射。
int librados::IoCtxImpl::application_enable(const std::string& app_name,
                                            bool force)
{
  // 单独分配池完成对象，将异步监视器命令转换成同步等待。
  auto c = new PoolAsyncCompletionImpl();
  // 启动命令或安排本地不支持错误，两条路径都会结束等待。
  application_enable_async(app_name, force, c);

  // 等待只保证完成位已设置，断言检查的是等待本身。
  int r = c->wait();
  ceph_assert(r == 0);

  // 另取池操作返回码，随后可以释放调用方持有的句柄。
  r = c->get_return_value();
  // 池句柄释放只设置标志，仍需显式归还初始引用。
  c->release();
  c->put();
  // 命令失败直接返回，不再等待映射更新。
  if (r < 0) {
    return r;
  }

  // 命令成功后仍可能在等待最新映射时返回错误。
  return client->wait_for_latest_osdmap();
}

// 异步启用应用只交付命令结果，不在此等待映射更新。
void librados::IoCtxImpl::application_enable_async(const std::string& app_name,
                                                   bool force,
                                                   PoolAsyncCompletionImpl *c)
{
  // pre-Luminous clusters will return -EINVAL and application won't be
  // preserved until Luminous is configured as minimim version.
  // 检查监视器要求的特性集合能否保证应用信息持久保留。
  if (!client->get_required_monitor_features().contains_all(
        ceph::features::mon::FEATURE_LUMINOUS)) {
    // 缺少特性时通过串行执行器异步报告不支持，不发送命令。
    boost::asio::defer(client->finish_strand,
		       [cb = CB_PoolAsync_Safe(c)]() mutable {
			 cb(-EOPNOTSUPP);
		       });
    // 避免继续下发命令导致同一完成对象被再次通知。
    return;
  }

  // 使用缓存池名与应用名组装启用请求。
  std::stringstream cmd;
  cmd << "{"
      << "\"prefix\": \"osd pool application enable\","
      << "\"pool\": \"" << get_cached_pool_name() << "\","
      << "\"app\": \"" << app_name << "\"";
  // 仅显式强制时附带监视器要求的确认字段。
  if (force) {
    cmd << ",\"yes_i_really_mean_it\": true";
  }
  cmd << "}";

  // 不接收命令输出正文，只将最终返回码交给持有池句柄的回调。
  client->mon_command_async({cmd.str()}, {}, nullptr, nullptr,
                            make_lambda_context(CB_PoolAsync_Safe(c)));
}

// 从客户端当前映射列出该池的应用名。
int librados::IoCtxImpl::application_list(std::set<std::string> *app_names)
{
  int r = 0;
  // 先清除旧集合，池不存在时也不会残留旧结果。
  app_names->clear();
  // 在引擎提供的映射访问范围内查池并复制名字。
  objecter->with_osdmap([&](const OSDMap& o) {
      auto pg_pool = o.get_pg_pool(poolid);
      // 映射中缺池时记录错误并退出本次访问。
      if (pg_pool == nullptr) {
	r = -ENOENT;
        return;
      }

      // 每个应用只取外层键，不展开旗下的元数据。
      for (auto &pair : pg_pool->application_metadata) {
        app_names->insert(pair.first);
      }
    });
  return r;
}

// 在同一份本地映射内依次查找池、应用和元数据键。
int librados::IoCtxImpl::application_metadata_get(const std::string& app_name,
                                                  const std::string &key,
                                                  std::string* value)
{
  int r = 0;
  // 限制池记录与迭代器的使用范围，退出回调前复制结果。
  objecter->with_osdmap([&](const OSDMap& o) {
      auto pg_pool = o.get_pg_pool(poolid);
      // 池已不存在时立即终止查找。
      if (pg_pool == nullptr) {
	r = -ENOENT;
        return;
      }

      // 先选择应用自己的键值集合。
      auto app_it = pg_pool->application_metadata.find(app_name);
      // 应用未启用也返回找不到，不修改用户输出。
      if (app_it == pg_pool->application_metadata.end()) {
        r = -ENOENT;
        return;
      }

      // 只在选定应用的元数据内查键。
      auto it = app_it->second.find(key);
      // 缺键与值为空不同，缺键以负返回码报告。
      if (it == app_it->second.end()) {
        r = -ENOENT;
        return;
      }

      // 三层查找均成功才把值复制到外部。
      *value = it->second;
    });
  return r;
}

// 通过监视器更新指定池应用的元数据。
int librados::IoCtxImpl::application_metadata_set(const std::string& app_name,
                                                  const std::string &key,
                                                  const std::string& value)
{
  // 用缓存池名、应用、键和值构造设置命令。
  std::stringstream cmd;
  cmd << "{"
      << "\"prefix\":\"osd pool application set\","
      << "\"pool\":\"" << get_cached_pool_name() << "\","
      << "\"app\":\"" << app_name << "\","
      << "\"key\":\"" << key << "\","
      << "\"value\":\"" << value << "\""
      << "}";

  // 同步执行监视器命令，只需要操作状态。
  int r = client->mon_command({cmd.str()}, {}, nullptr, nullptr);
  // 命令被拒绝时原样返回错误，不进入映射等待。
  if (r < 0) {
    return r;
  }

  // ensure we have the latest osd map epoch before proceeding
  // 成功后等待客户端映射更新，供后续本地查询使用。
  return client->wait_for_latest_osdmap();
}

// 从指定池应用下移除单个元数据键。
int librados::IoCtxImpl::application_metadata_remove(const std::string& app_name,
                                                     const std::string &key)
{
  // 以池名、应用名和键定位要删除的记录。
  std::stringstream cmd;
  cmd << "{"
      << "\"prefix\":\"osd pool application rm\","
      << "\"pool\":\"" << get_cached_pool_name() << "\","
      << "\"app\":\"" << app_name << "\","
      << "\"key\":\"" << key << "\""
      << "}";

  // 将删除命令发往监视器并同步取回状态。
  int r = client->mon_command({cmd.str()}, {}, nullptr, nullptr);
  // 失败直接返回，不假设本地映射将产生对应变化。
  if (r < 0) {
    return r;
  }

  // ensure we have the latest osd map epoch before proceeding
  // 命令成功后再等待最新映射，避免紧接着读到旧键。
  return client->wait_for_latest_osdmap();
}

// 从本地映射复制指定应用的全部元数据。
int librados::IoCtxImpl::application_metadata_list(const std::string& app_name,
                                                   std::map<std::string, std::string> *values)
{
  int r = 0;
  // 无论查找结果如何，先丢弃上次查询留下的键值。
  values->clear();
  // 在同一映射访问范围内取得池和应用记录。
  objecter->with_osdmap([&](const OSDMap& o) {
      auto pg_pool = o.get_pg_pool(poolid);
      // 找不到目标池时保留空输出并返回错误。
      if (pg_pool == nullptr) {
        r = -ENOENT;
        return;
      }

      // 从池的应用目录选择指定名称。
      auto it = pg_pool->application_metadata.find(app_name);
      // 应用不存在时报错，与已启用但没有元数据的应用区分。
      if (it == pg_pool->application_metadata.end()) {
        r = -ENOENT;
        return;
      }

      // 在退出映射访问前复制整张键值表，避免外部持有内部引用。
      *values = it->second;
    });
  return r;
}

