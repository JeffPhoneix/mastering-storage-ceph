// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "acconfig.h"

#if defined(HAVE_LIBAIO)
#include <libaio.h>
#elif defined(HAVE_POSIXAIO)
#include <aio.h>
#include <sys/event.h>
#endif

#include <boost/intrusive/list.hpp>
#include <boost/container/small_vector.hpp>

#include "include/buffer.h"
#include "include/types.h"

// 一次向量读写对应一个在途计数，IOContext 用链表节点保持请求地址稳定。
struct aio_t {
  // libaio 通过首成员地址找回整个请求，POSIX 则把请求地址随完成事件传回。
#if defined(HAVE_LIBAIO)
  struct iocb iocb{};  // must be first element; see shenanigans in aio_queue_t
#elif defined(HAVE_POSIXAIO)
  // A single aiocb carrying the iov array, submitted with
  // aio_writev()/aio_readv(). One aiocb per aio_t, mirroring the libaio path's
  //  io_prep_pwritev() shape -- no per-segment aiocb array, no lio_listio(), 
  // no allocation.
  struct aiocb aio{};
#endif
  // 提交时写入所属 IOContext，完成线程靠它找到整批请求的计数和通知方式。
  void *priv;
  // 借用设备选定的文件描述符，请求结束时由设备继续持有。
  int fd;
  // 内联容纳四段缓冲区描述符，控制块引用数组后就不能再让它搬迁。
  boost::container::small_vector<iovec,4> iov;
  // 设备起点和预期传输量均以字节计，完成线程用后者检查短读或短写。
  uint64_t offset, length;
  // 回收事件时写入实际字节数或负错误码，提交返回值不会填到这里。
  long rval;
  // 写时接管源数据，读时与调用方共享目标缓冲区，使各段内存在异步访问期间有效。
  ceph::buffer::list bl;  ///< write payload (so that it remains stable for duration)

  boost::intrusive::list_member_hook<> queue_item;

  // 先关联上下文和设备，读写范围留给准备阶段填写，初值 -1000 仅作占位。
  aio_t(void *p, int f) : priv(p), fd(f), offset(0), length(0), rval(-1000) {
  }

  // 用已经填好的非空向量准备一次定位写，等设备批量提交时才发起。
  void pwritev(uint64_t _offset, uint64_t len) {
    // 起点取设备字节偏移，内核按各段长度写入，调用方传入的总长供完成时核对。
    offset = _offset;
    length = len;
    // libaio 直接准备向量写，POSIX 清空旧控制块后绑定同一数组并标记写方向。
#if defined(HAVE_LIBAIO)
    io_prep_pwritev(&iocb, fd, &iov[0], iov.size(), offset);
#elif defined(HAVE_POSIXAIO)
    aio = {};
    aio.aio_fildes = fd;
    aio.aio_offset = offset;
    aio.aio_iov = iov.data();
    aio.aio_iovcnt = iov.size();
    // aio_writev() ignores aio_lio_opcode; we keep it as our own tag so
    // submit_batch() knows which call to make.
    aio.aio_lio_opcode = LIO_WRITE;
#endif
  }

  // 把设备上连续的一段数据映射到调用方已备好的各段读缓冲区。
  void preadv(uint64_t _offset, uint64_t len) {
    // 记录预期读取的字节范围，控制块中的向量计数只表示目标缓冲区有几段。
    offset = _offset;
    length = len;
    // libaio 在准备时指定向量读，POSIX 记下读标记供提交时选择 aio_readv。
#if defined(HAVE_LIBAIO)
    io_prep_preadv(&iocb, fd, &iov[0], iov.size(), offset);
#elif defined(HAVE_POSIXAIO)
    aio = {};
    aio.aio_fildes = fd;
    aio.aio_offset = offset;
    aio.aio_iov = iov.data();
    aio.aio_iovcnt = iov.size();
    aio.aio_lio_opcode = LIO_READ;
#endif
  }

  // 只读取回收时保存的单项结果，调用本身不会等待内核完成。
  long get_return_value() {
    return rval;
  }
};

std::ostream& operator<<(std::ostream& os, const aio_t& aio);

typedef boost::intrusive::list<
  aio_t,
  boost::intrusive::constant_time_size<false>,
  boost::intrusive::member_hook<
    aio_t,
    boost::intrusive::list_member_hook<>,
    &aio_t::queue_item> > aio_list_t;

// KernelDevice 通过同一接口提交在途链表中的请求并从完成线程取回结果。
struct io_queue_t {
  // 迭代器界定本轮新移入的节点，避免再次提交链表里原有的请求。
  typedef std::list<aio_t>::iterator aio_iter;

  // 允许设备通过基类指针销毁所选后端。
  virtual ~io_queue_t() {};

  // 启动完成线程前建立队列，设备提供可供后端注册的直接 I/O 描述符。
  virtual int init(std::vector<int> &fds) = 0;
  // 设备等完成线程退出后再释放队列，避免线程继续访问已关闭的上下文。
  virtual void shutdown() = 0;
  // 提交左闭右开区间内的请求，并把 priv 留给完成线程定位所属上下文。
  virtual int submit_batch(aio_iter begin, aio_iter end,
			   void *priv, int *retries, int submit_retries, int initial_delay_us) = 0;
  // 最多向调用方数组写入 max 个请求指针，返回本次取到的个数或负错误码。
  virtual int get_next_completed(int timeout_ms, aio_t **paio, int max) = 0;
};

// 设备未选用 io_uring 时，由编译平台决定使用 libaio 还是 POSIX AIO。
struct aio_queue_t final : public io_queue_t {
  // libaio 用此正值建立队列并限制每轮收集的指针数，POSIX 路径逐项提交。
  int max_iodepth;
  // 提交和回收共用一个内核上下文或 kqueue 描述符，约定零表示未打开。
#if defined(HAVE_LIBAIO)
  io_context_t ctx;
#elif defined(HAVE_POSIXAIO)
  int ctx;
#endif

  // 构造时只保存设备配置的深度，内核资源留到 init 申请。
  explicit aio_queue_t(unsigned max_iodepth)
    : max_iodepth(max_iodepth),
      ctx(0) {
  }
  // 析构时核对设备已完成显式关闭。
  ~aio_queue_t() final {
    ceph_assert(ctx == 0);
  }

  // 建立接收异步完成事件的队列，成功返回零。
  int init(std::vector<int> &fds) final {
    // 每个请求自带描述符，这两个后端无需预先注册整组文件。
    (void)fds;
    // 防止重复初始化覆盖仍需销毁的句柄。
    ceph_assert(ctx == 0);
    // io_setup 失败时销毁可能留下的上下文并保留原错误，kqueue 失败时返回负 errno。
#if defined(HAVE_LIBAIO)
    int r = io_setup(max_iodepth, &ctx);
    if (r < 0) {
      if (ctx) {
	io_destroy(ctx);
	ctx = 0;
      }
    }
    return r;
#elif defined(HAVE_POSIXAIO)
    ctx = kqueue();
    if (ctx < 0)
      return -errno;
    else
      return 0;
#endif
  }
  // 根据后端销毁 libaio 上下文或关闭 kqueue 描述符。
  void shutdown() final {
    // 已清零的队列无需再次关闭。
    if (ctx) {
#if defined(HAVE_LIBAIO)
      int r = io_destroy(ctx);
#elif defined(HAVE_POSIXAIO)
      int r = close(ctx);
#endif
      // 关闭失败会触发断言，只有成功后才恢复未打开状态。
      ceph_assert(r == 0);
      ctx = 0;
    }
  }

  // 返回已接收的请求数，遇到负错误码时先前接收的请求仍可能完成。
  int submit_batch(aio_iter begin, aio_iter end,
		   void *priv, int *retries, int submit_retries, int initial_delay_us) final;
  // 按毫秒限时等待事件，返回前将每项读写结果写回原请求。
  int get_next_completed(int timeout_ms, aio_t **paio, int max) final;
};
