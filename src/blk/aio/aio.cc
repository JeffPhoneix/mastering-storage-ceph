// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <iterator>
#include "aio.h"

std::ostream& operator<<(std::ostream& os, const aio_t& aio)
{
  unsigned i = 0;
  os << "aio: ";
  for (auto& iov : aio.iov) {
    os << "\n [" << i++ << "] 0x"
       << std::hex << iov.iov_base << "~" << iov.iov_len << std::dec;
  }
  return os;
}

// 将设备已计入在途数的请求交给内核，提交期间完成线程就可能回收请求。
int aio_queue_t::submit_batch(aio_iter begin, aio_iter end, 
			      void *priv,
			      int *retries, int submit_retries, int initial_delay_us)
{
  // 2^16 * 125us = ~8 seconds, so default max sleep is ~16 seconds
  // 每轮允许在首次提交之外再重试指定次数，部分接收也会消耗重试机会。
  int attempts = submit_retries;
  // 首次退避以微秒计，连续遇到队列暂时无法接收时逐次翻倍。
  uint64_t delay = initial_delay_us;
  int r;

  // libaio 收集指针时就推进游标，POSIX 要等当前请求被接收才换到下一项。
  aio_iter cur = begin;
  // 指针数组只借用链表节点，利用首成员 iocb 与 aio_t 同址批量传给内核。
#if defined(HAVE_LIBAIO)
  struct aio_t *piocb[max_iodepth];
#endif
  // 跨轮累计已接收的请求数，每个向量请求只计一次。
  int done = 0;
  // 当前数组前 pushed 项已被接收，即使这些请求已完成也无需再访问它们。
  int pushed = 0; //used for LIBAIO only
  // pulled 记录本轮已填入数组的项数，达到队列深度就停止收集。
  int pulled = 0;
  // 即使游标已到末尾，数组里仍可能有上次提交未被接收的尾部。
  while (cur != end || pushed < pulled) {
    // 两条路径都要在提交前写好 priv，完成线程才能定位负责计数的 IOContext。
    // libaio 仅提交从 pushed 开始的剩余项，短提交先累计已接收数，再按 EAGAIN 退避。
    // POSIX 先保存后继，再让一次性事件携带当前请求地址，避免成功后访问已释放的节点。
    // 写标记选择向量写，其余按读提交，失败时将 errno 转为下方统一判断的负值。
#if defined(HAVE_LIBAIO)
    while (cur != end && pulled < max_iodepth) {
      cur->priv = priv;
      piocb[pulled] = &(*cur);
      ++pulled;
      ++cur;
    }
    int toSubmit = pulled - pushed;
    r = io_submit(ctx, toSubmit, (struct iocb**)(piocb + pushed));
    if (r >= 0 && r < toSubmit) {
      pushed += r;
      done += r;
      r = -EAGAIN;
    }
#elif defined(HAVE_POSIXAIO)
    // Take the successor before submitting: once submitted, this aio_t can
    // complete and, as the last aio of a transaction, be released by
    // release_running_aios() before we get to advance the iterator.
    aio_t& a = *cur;
    auto next = std::next(cur);
    a.priv = priv;
    a.aio.aio_sigevent.sigev_notify = SIGEV_KEVENT;
    a.aio.aio_sigevent.sigev_notify_kqueue = ctx;
    a.aio.aio_sigevent.sigev_notify_kevent_flags = EV_ONESHOT;
    a.aio.aio_sigevent.sigev_value.sival_ptr = &(*cur);
    if (a.aio.aio_lio_opcode == LIO_WRITE) {
      r = aio_writev(&a.aio);
    } else {
      r = aio_readv(&a.aio);
    }
    // aio_writev()/aio_readv() follow the classic POSIX convention: 0 on
    // success, -1 with errno set on failure -- not -errno, and not a count
    // of submitted items like Linux io_submit(). Normalize to Ceph's
    // -errno convention so the retry handling below works.
    if (r < 0) {
      r = -errno;
    }
#endif
    // 包括内核本次接收零项的情况，此时不能把当前批次当作已经提交完毕。
    if (r < 0) {
      // 只有暂时无法接收且仍有预算时才等待，其他错误直接交给设备层。
      if (r == -EAGAIN && attempts-- > 0) {
	// 暂停提交线程，完成线程仍可取走事件以腾出队列容量。
	usleep(delay);
	// 下次连续重试等待更久，调用方的计数则跨批次累计。
	delay *= 2;
	(*retries)++;
	// 保留未提交的数组尾部或当前 POSIX 节点，避免重复发出已接收的写。
	continue;
      }
      // 已接收的前缀不会撤销，KernelDevice 对此错误触发断言，不能整批重放。
      return r;
    }
    // 到这里 libaio 已接收所有剩余项，POSIX 的零返回值则对应一个已接收的请求。
#if defined(HAVE_LIBAIO)
    ceph_assert(r > 0);
    done += r;
#elif defined(HAVE_POSIXAIO)
    // Success means r == 0; count one aio_t submitted (matching the
    // pending/running accounting in KernelDevice, which is per aio_t).
    // Advance only here -- on -EAGAIN the retry above must resubmit this
    // same aio_t, not skip past it.
    cur = next;
    done += 1;
#endif
    // 本轮全部交出后才恢复重试预算和初始延迟，下一轮从数组头重新填充。
    attempts = submit_retries;
    delay = initial_delay_us;
    pushed = pulled = 0;
  }
  // 空区间返回零，非空时这里只确认提交数量，读写结果由完成线程另取。
  return done;
}

// 为设备完成线程收取一轮事件，把每个结果配回发起读写的请求。
int aio_queue_t::get_next_completed(int timeout_ms, aio_t **paio, int max)
{
  // 临时事件数组和调用方的指针数组共用同一个容量上限。
#if defined(HAVE_LIBAIO)
  io_event events[max];
#elif defined(HAVE_POSIXAIO)
  struct kevent events[max];
#endif
  // 将轮询毫秒数拆成整秒和不足一秒的纳秒余量。
  struct timespec t = {
    timeout_ms / 1000,
    (timeout_ms % 1000) * 1000 * 1000
  };

  int r = 0;
  // libaio 等待至少一项，kqueue 只收取已有注册的事件并把调用失败转换为负错误码。
  do {
#if defined(HAVE_LIBAIO)
    r = io_getevents(ctx, 1, max, events, &t);
#elif defined(HAVE_POSIXAIO)
    r = kevent(ctx, NULL, 0, events, max, &t);
    if (r < 0)
      r = -errno;
#endif
  // 信号中断时继续等待，超时返回零让设备线程重新检查停止条件。
  } while (r == -EINTR);

  // 只填写实际收到的事件，按事件携带的地址匹配请求，无需假设完成顺序。
  for (int i=0; i<r; ++i) {
    // libaio 从控制块首地址还原请求并直接取结果，kqueue 从用户数据取回原指针。
    // POSIX 先保存单项错误或查询失败的 errno，再无条件调用 aio_return 回收内核任务。
    // 有错误时优先写入负错误码，否则保留实际字节数供设备检查是否传输完整。
#if defined(HAVE_LIBAIO)
    paio[i] = (aio_t *)events[i].obj;
    paio[i]->rval = events[i].res;
#elif defined(HAVE_POSIXAIO)
    paio[i] = (aio_t*)events[i].udata;
    // Always reap with aio_return(), even when aio_error() reports failure:
    // a completed aiocb that is never returned leaks its kernel job entry.
    int err = aio_error(&paio[i]->aio);
    if (err == -1) {
      // In the odd case that aio_error() failed, report it
      err = errno;
    }
    ssize_t ret = aio_return(&paio[i]->aio);
    paio[i]->rval = err ? -err : ret;
#endif
  }
  // 单项读写失败也计入事件数，只有收取事件本身失败才在这里返回负值。
  return r;
}
