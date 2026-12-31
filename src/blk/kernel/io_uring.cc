// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "io_uring.h"

// 编入 liburing 时实现真实队列，否则仅保留探测失败和断言桩。
#if defined(HAVE_LIBURING)

#include "liburing.h"
#include <sys/epoll.h>
#include <map>

using std::list;
using std::make_unique;

// 同一设备的提交者与完成线程共享环，各自串行访问所用的一端。
struct ioring_data {
  // 提交项和完成项都通过这份环映射与内核交换。
  struct io_uring io_uring;
  // 保护从读取完成项到推进消费位置的整个区间。
  pthread_mutex_t cq_mutex;
  // 防止不同提交者交错领取、填写和发布提交项。
  pthread_mutex_t sq_mutex;
  // 只监听本环的可读事件，负值表示尚未建立或已经关闭。
  int epoll_fd = -1;
  // 键是进程描述符，值是内核注册文件数组中从零开始的槽号。
  std::map<int, int> fixed_fds_map;
};

// 在完成队列锁内取走一批结果，把请求本身交回设备完成线程。
static int ioring_get_cqe(struct ioring_data *d, unsigned int max,
			  struct aio_t **paio)
{
  struct io_uring *ring = &d->io_uring;
  struct io_uring_cqe *cqe;

  // 已复制条目数同时决定输出下标和本次消费步长。
  unsigned nr = 0;
  unsigned head;
  // 按完成队列的顺序遍历，原批次中的请求可能乱序结束。
  io_uring_for_each_cqe(ring, head, cqe) {
    // 按提交时保存的地址找回请求，即使上层已把节点转移到另一条链表。
    struct aio_t *io = (struct aio_t *)(uintptr_t) io_uring_cqe_get_data(cqe);
    // 原样保留实际字节数或负错误码，由设备层核对长度和错误策略。
    io->rval = cqe->res;

    // 输出数组只接收指针，不接管请求节点的存储。
    paio[nr++] = io;

    // 达到调用方数组容量就停，剩余完成项留给下轮。
    if (nr == max)
      break;
  }
  // 结果复制完才归还对应槽位，空队列时消费步长为零。
  io_uring_cq_advance(ring, nr);

  return nr;
}

// 将实际描述符转换成当前环的文件索引，缺项用负值表示。
static int find_fixed_fd(struct ioring_data *d, int real_fd)
{
  auto it = d->fixed_fds_map.find(real_fd);
  // 查询失败不能默认使用零号槽，因为它对应一个有效文件。
  if (it == d->fixed_fds_map.end())
    return -1;

  return it->second;
}

// 按通用请求中保存的操作码和字节偏移填写一个向量读写提交项。
static void init_sqe(struct ioring_data *d, struct io_uring_sqe *sqe,
		     struct aio_t *io)
{
  // 写入寿命提示已由设备层选成不同描述符，此处只做槽号转换。
  int fixed_fd = find_fixed_fd(d, io->fd);

  // 未注册的文件不能配合固定文件标志提交。
  ceph_assert(fixed_fd != -1);

  // 写请求引用原向量及其段数，数据由请求持有到完成。
  if (io->iocb.aio_lio_opcode == IO_CMD_PWRITEV)
    io_uring_prep_writev(sqe, fixed_fd, &io->iov[0],
			 io->iov.size(), io->offset);
  // 读请求让内核直接填充请求中预先分配的各段内存。
  else if (io->iocb.aio_lio_opcode == IO_CMD_PREADV)
    io_uring_prep_readv(sqe, fixed_fd, &io->iov[0],
			io->iov.size(), io->offset);
  // 此适配层只接受向量读写，其他操作码无法编码。
  else
    ceph_assert(0);

  // 将原请求地址随完成项带回，避免依赖提交顺序匹配结果。
  io_uring_sqe_set_data(sqe, io);
  // 明确要求内核把文件参数解释为注册槽号。
  io_uring_sqe_set_flags(sqe, IOSQE_FIXED_FILE);
}

// 在提交锁内尽量填入一个批次的前缀，并返回本次提交结果。
static int ioring_queue(struct ioring_data *d, void *priv,
			list<aio_t>::iterator beg, list<aio_t>::iterator end)
{
  struct io_uring *ring = &d->io_uring;
  struct aio_t *io = nullptr;

  // 调用者必须先过滤空批次，循环首轮会直接访问起点。
  ceph_assert(beg != end);

  do {
    // 每个请求占用一个提交槽位，环满时停止取新请求。
    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
    if (!sqe)
      break;

    // 只为取得槽位的节点关联完成线程需要的上下文。
    io = &*beg;
    io->priv = priv;

    // 发布前填好向量、偏移、文件槽号和回传指针。
    init_sqe(d, sqe, io);

  // 迭代器按值传入，循环结束不会把剩余区间传回调用者。
  } while (++beg != end);

  // 连首项都放不下时返回零，本函数不会等待空槽。
  if (!io)
    /* Queue is full, go and reap something first */
    return 0;

  // 返回提交结果，具体读写字节数要等完成队列给出。
  return io_uring_submit(ring);
}

// 在文件注册成功后按同一顺序建立反查表。
static void build_fixed_fds_map(struct ioring_data *d,
				std::vector<int> &fds)
{
  int fixed_fd = 0;
  // 每个描述符对应注册数组中的当前位置，不能直接拿描述符当下标。
  for (int real_fd : fds) {
    d->fixed_fds_map[real_fd] = fixed_fd++;
  }
}

// 先分配私有状态并保存选项，探测用的小环不会沿用到这里。
ioring_queue_t::ioring_queue_t(unsigned iodepth_, bool hipri_, bool sq_thread_) :
  d(make_unique<ioring_data>()),
  iodepth(iodepth_),
  hipri(hipri_),
  sq_thread(sq_thread_)
{
}

// 环资源由显式关闭路径回收，空析构体不再重复注销。
ioring_queue_t::~ioring_queue_t()
{
}

// 创建设备专用环，注册直接访问文件并建立完成事件监听。
int ioring_queue_t::init(std::vector<int> &fds)
{
  unsigned flags = 0;

  // 两端分别加锁，使等待完成的线程不必占用提交锁。
  pthread_mutex_init(&d->cq_mutex, NULL);
  pthread_mutex_init(&d->sq_mutex, NULL);

  // 完成轮询和提交轮询可以独立启用，标志可叠加。
  if (hipri)
    flags |= IORING_SETUP_IOPOLL;
  // 请求内核线程主动检查新提交项。
  if (sq_thread)
    flags |= IORING_SETUP_SQPOLL;

  // 用配置深度和实际选项建环，普通环探测成功仍可能在此失败。
  int ret = io_uring_queue_init(iodepth, &d->io_uring, flags);
  // 尚无成功创建的环，直接返回建环错误。
  if (ret < 0)
    return ret;

  // 注册整个直接访问数组，后续提交项只携带数组下标。
  ret = io_uring_register_files(&d->io_uring,
			  &fds[0], fds.size());
  // 注册失败时此处从 errno 重新取值，只退出已建好的环。
  if (ret < 0) {
    ret = -errno;
    goto close_ring_fd;
  }

  // 文件表生效后才能发布描述符与槽号的对应关系。
  build_fixed_fds_map(d.get(), fds);

  // 为完成线程提供带超时的等待入口。
  d->epoll_fd = epoll_create1(0);
  // 创建监听器失败时仍需先撤销文件注册。
  if (d->epoll_fd < 0) {
    ret = -errno;
    goto unregister_files;
  }

  struct epoll_event ev;
  // 环可读只表示应重新查看完成队列。
  ev.events = EPOLLIN;
  // 把环描述符加入监听集合，失败时还需回收监听器自身。
  ret = epoll_ctl(d->epoll_fd, EPOLL_CTL_ADD, d->io_uring.ring_fd, &ev);
  if (ret < 0) {
    ret = -errno;
    goto close_epoll_fd;
  }

  return 0;

// 仅添加监听失败的路径已持有有效的监听描述符。
close_epoll_fd:
  close(d->epoll_fd);
// 文件注销须在销毁所属环之前执行。
unregister_files:
  io_uring_unregister_files(&d->io_uring);
// 所有建环后失败的路径都在这里解除映射并关闭环。
close_ring_fd:
  io_uring_queue_exit(&d->io_uring);

  return ret;
}

// 在没有并发提交和收割后，按依赖顺序拆除设备队列。
void ioring_queue_t::shutdown()
{
  // 先废弃本地槽号映射，再关闭等待入口。
  d->fixed_fds_map.clear();
  close(d->epoll_fd);
  d->epoll_fd = -1;
  // 撤销内核持有的文件引用，原描述符仍由设备负责关闭。
  io_uring_unregister_files(&d->io_uring);
  // 最后释放环本身的资源。
  io_uring_queue_exit(&d->io_uring);
}

// 一次持锁覆盖取槽到提交，避免并发批次共用尚未发布的槽位。
int ioring_queue_t::submit_batch(aio_iter beg, aio_iter end,
                                 void *priv,
                                 int *retries, int submit_retries, int initial_delay_us)
{
  // 通用接口传来的重试计数、上限和初始延迟在此后端均未使用。
  (void)retries;

  // 提交锁只串行化生产者，完成线程可同时取回先前的结果。
  pthread_mutex_lock(&d->sq_mutex);
  // 只调用一次，零或部分提交都直接交还设备层。
  int rc = ioring_queue(d.get(), priv, beg, end);
  pthread_mutex_unlock(&d->sq_mutex);

  return rc;
}

// 优先取现成结果，队列为空才按毫秒等待环可读。
int ioring_queue_t::get_next_completed(int timeout_ms, aio_t **paio, int max)
{
get_cqe:
  // 将读取和推进队首放在同一临界区，防止重复交付。
  pthread_mutex_lock(&d->cq_mutex);
  int events = ioring_get_cqe(d.get(), max, paio);
  // 睡眠前释放完成锁，唤醒后重新取得锁再检查队列。
  pthread_mutex_unlock(&d->cq_mutex);

  // 已取到结果就立即返回，不等待凑满输出数组。
  if (events == 0) {
    struct epoll_event ev;
    // 信号中断时重试等待，超时则保持零个完成项。
    int ret = TEMP_FAILURE_RETRY(epoll_wait(d->epoll_fd, &ev, 1, timeout_ms));
    // 其他等待错误转成负错误码供设备完成线程识别。
    if (ret < 0)
      events = -errno;
    // 就绪事件没有请求结果，必须回到环上重新取项。
    else if (ret > 0)
      /* Time to reap */
      goto get_cqe;
  }

  return events;
}

// 仅验证当前环境能否创建普通环，未测试正式队列的轮询标志和文件注册。
bool ioring_queue_t::supported()
{
  struct io_uring ring;
  // 用深度为十六的临时环探测，任何创建错误都让构造方选择备用队列。
  int ret = io_uring_queue_init(16, &ring, 0);
  if (ret) {
    return false;
  }
  // 探测成功也立即释放临时环，正式环在打开设备时另建。
  io_uring_queue_exit(&ring);
  return true;
}

#else // #if defined(HAVE_LIBURING)

// 未编入后端时保留完整类型供独占指针析构，运行时只能调用能力探测。
struct ioring_data {};

ioring_queue_t::ioring_queue_t(unsigned iodepth_, bool hipri_, bool sq_thread_)
{
  ceph_assert(0);
}

ioring_queue_t::~ioring_queue_t()
{
  ceph_assert(0);
}

int ioring_queue_t::init(std::vector<int> &fds)
{
  ceph_assert(0);
  return -1;
}

void ioring_queue_t::shutdown()
{
  ceph_assert(0);
}

int ioring_queue_t::submit_batch(aio_iter beg, aio_iter end,
                                 void *priv,
                                 int *retries, int submit_retries, int initial_delay_us)
{
  ceph_assert(0);
  return -1;
}

int ioring_queue_t::get_next_completed(int timeout_ms, aio_t **paio, int max)
{
  ceph_assert(0);
  return -1;
}

// 让设备构造函数绕开上面不可执行的队列操作。
bool ioring_queue_t::supported()
{
  return false;
}

#endif // #if defined(HAVE_LIBURING)
