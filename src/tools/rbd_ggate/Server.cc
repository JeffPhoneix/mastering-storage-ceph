// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/debug.h"
#include "common/errno.h"
#include "Driver.h"
#include "Server.h"
#include "Request.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "rbd::ggate::Server: " << this \
                           << " " << __func__ << ": "

namespace rbd {
namespace ggate {

// 将同一映射的接收和回送循环分别绑定到两个线程。
Server::Server(Driver *drv, librbd::Image& image)
  : m_drv(drv), m_image(image),
    m_reader_thread(this, &Server::reader_entry),
    m_writer_thread(this, &Server::writer_entry) {
}

// 启动服务后等待任一工作线程请求停止。
void Server::run() {
  dout(10) << dendl;

  // 两个循环启动后，主线程只负责等待和收尾。
  int r = start();
  ceph_assert(r == 0);

  dout(20) << "entering run loop" << dendl;

  {
    // 在同一把锁下检查停止标志，避免错过先于等待发出的通知。
    std::unique_lock locker{m_lock};
    // 等待期间释放锁，普通请求完成也会唤醒这里，需重新检查停止标志。
    m_cond.wait(locker, [this] { return m_stopping;});
  }

  dout(20) << "exiting run loop" << dendl;

  // 离开临界区后再等线程退出，工作线程仍可能需要队列锁。
  stop();
}

// 启动收发线程，函数本身不等待首笔请求。
int Server::start() {
  dout(10) << dendl;

  // 接收线程负责向镜像提交操作。
  m_reader_thread.create("rbd_reader");
  // 发送线程独立等待回调产生的结果。
  m_writer_thread.create("rbd_writer");
  return 0;
}

// 先等工作线程退出，再接管队列中剩余的上下文。
void Server::stop() {
  dout(10) << dendl;

  {
    // 在发布停止标志所用的锁下确认已进入停机阶段。
    std::lock_guard locker{m_lock};
    ceph_assert(m_stopping);
  }

  // 条件变量无法唤醒阻塞在内核接收中的线程，这里要等接收返回。
  m_reader_thread.join();
  // 发送线程退出后才可由清理路径独占消费完成队列。
  m_writer_thread.join();

  // 已提交的镜像操作仍可能回调，需等它们移出在途队列。
  wait_clean();
}

// 把本次请求登记为停机时必须等待的在途操作。
void Server::io_start(IOContext *ctx) {
  dout(20) << ctx << dendl;

  // 与回调移除节点和停机检查队列共用一把锁。
  std::lock_guard locker{m_lock};
  m_io_pending.push_back(&ctx->item);
}

// 将已写好结果的上下文从在途队列移交给应答线程。
void Server::io_finish(IOContext *ctx) {
  dout(20) << ctx << dendl;

  // 锁住整个转移过程，清理线程不会看到节点暂时离开两条队列的状态。
  std::lock_guard locker{m_lock};
  // 正常回调到达时节点应仍挂在在途队列上。
  ceph_assert(ctx->item.is_on_list());

  // 两个队列复用同一节点，必须先摘链再插入。
  ctx->item.remove_myself();
  // 按取得锁的顺序追加，后提交的请求可以先进入完成队列。
  m_io_finished.push_back(&ctx->item);
  // 新结果可供发送，最后一个在途项移出也可能满足清理条件。
  m_cond.notify_all();
}

// 阻塞到有结果可取或服务停止，并在锁内取走至多一个结果。
Server::IOContext *Server::wait_io_finish() {
  dout(20) << dendl;

  // 与回调共用队列锁，等待时释放以便回调入队。
  std::unique_lock locker{m_lock};
  // 唤醒后重新检查，避免其他用途的通知被当作请求完成。
  m_cond.wait(locker, [this] { return !m_io_finished.empty() || m_stopping;});

  // 在谓词成立的前提下，空队列意味着停机，发送线程应退出。
  if (m_io_finished.empty()) {
    return nullptr;
  }

  // 即使已收到停止通知，本次等待仍可取走现有队首。
  IOContext *ret = m_io_finished.front();
  // 锁内摘除后由发送线程单独持有，回送时不占队列锁。
  m_io_finished.pop_front();

  return ret;
}

// 停机时等待在途节点全部移出，再销毁无人回送的上下文。
void Server::wait_clean() {
  dout(20) << dendl;

  // 必须先阻止新增请求，否则一次队列为空无法说明接收已结束。
  ceph_assert(!m_reader_thread.is_started());

  // 与最后一次回调转移节点互斥，等待期间允许回调推进。
  std::unique_lock locker{m_lock};
  // 这里只等在途队列清空，不要求每笔结果都已送达内核。
  m_cond.wait(locker, [this] { return m_io_pending.empty();});

  // 发送线程已经退出，剩余项只清理上下文，不再调用驱动回送。
  while (!m_io_finished.empty()) {
    // 智能指针只接管上下文本身，其中的请求是裸指针。
    std::unique_ptr<IOContext> free_ctx(m_io_finished.front());
    // 在本轮析构上下文前先摘下其内嵌节点。
    m_io_finished.pop_front();
  }
}

// 接收整笔镜像操作的完成通知，将结果转交对应映射。
void Server::aio_callback(librbd::completion_t cb, void *arg) {
  // 恢复提交时创建的 C++ 完成对象，以取得镜像层汇总结果。
  librbd::RBD::AioCompletion *aio_completion =
    reinterpret_cast<librbd::RBD::AioCompletion*>(cb);

  // 回调参数指向接收线程在提交前登记的上下文。
  IOContext *ctx = reinterpret_cast<IOContext *>(arg);
  // 成功读返回实际字节数，失败通常返回负错误码。
  int r = aio_completion->get_return_value();

  // 发布结果后发送线程即可销毁上下文，后面只访问完成对象。
  ctx->server->handle_aio(ctx, r);
  // 释放创建完成对象时取得的引用。
  aio_completion->release();
}

// 将镜像返回值转换为内核应答所需的状态和完整读长度。
void Server::handle_aio(IOContext *ctx, int r) {
  dout(20) << ctx << ": r=" << r << dendl;

  // 为兼容缩容后的越界回写，这里屏蔽所有异步返回的无效参数错误，未核实原因。
  if (r == -EINVAL) {
    // if shrinking an image, a pagecache writeback might reference
    // extents outside of the range of the new image extents
    dout(5) << "masking IO out-of-bounds error" << dendl;
    // 丢弃已有数据，读请求随后会按零字节读入补齐整个范围。
    ctx->req->bl.clear();
    r = 0;
  }

  // 其他负值保留失败语义，失败读不会复制缓冲区。
  if (r < 0) {
    // 内核控制块使用正的错误号。
    ctx->req->set_error(-r);
  // 成功读按返回字节数判断是否需要补齐，假定返回值不超过请求长度。
  } else if ((ctx->req->get_cmd() == Request::Read) &&
             r != static_cast<int>(ctx->req->get_length())) {
    // 从要求的字节数扣除已读部分，只在尾部补零。
    int pad_byte_count = static_cast<int> (ctx->req->get_length()) - r;
    ctx->req->bl.append_zero(pad_byte_count);
    dout(20) << ctx << ": pad byte count: " << pad_byte_count << dendl;
    // 补齐后按完整成功读回送。
    ctx->req->set_error(0);
  } else {
    // 完整读及成功的非读操作都向内核报告零错误。
    ctx->req->set_error(0);
  }
  // 数据和状态都已就绪，此时才允许发送线程取走请求。
  io_finish(ctx);
}

// 从内核逐笔取出请求，登记后提交给对应的镜像异步接口。
void Server::reader_entry() {
  dout(20) << dendl;

  // 循环顶部直接读取停止标志，未持有写入该标志时使用的锁。
  while (!m_stopping) {
    // 接收成功前由局部智能指针负责回收上下文。
    std::unique_ptr<IOContext> ctx(new IOContext(this));

    dout(20) << "waiting for ggate request" << dendl;

    // 阻塞等待驱动交出控制块，写请求还会带回已接管的数据。
    int r = m_drv->recv(&ctx->req);
    // 接收失败时尚未登记在途节点，无需等待镜像回调。
    if (r < 0) {
      // 取消按正常停机处理，其他接收错误额外记录原因。
      if (r != -ECANCELED) {
        derr << "recv: " << cpp_strerror(r) << dendl;
      }
      // 加锁发布停止状态，使主线程和等待结果的发送线程都能观察到。
      std::lock_guard locker{m_lock};
      m_stopping = true;
      // 唤醒两类等待者后退出接收循环。
      m_cond.notify_all();
      return;
    }

    // 解除局部所有权，让上下文跨越本轮循环存活到出队。
    IOContext *pctx = ctx.release();

    dout(20) << pctx << ": start: " << *pctx << dendl;

    // 在任何可能触发回调的提交之前先挂入在途队列。
    io_start(pctx);
    // 每笔内核请求绑定一个镜像完成对象，对象分段和汇总由 librbd 负责。
    librbd::RBD::AioCompletion *c =
      new librbd::RBD::AioCompletion(pctx, aio_callback);
    // 下列提交均依赖回调推进队列，此处没有检查同步返回值。
    switch (pctx->req->get_cmd())
    {
    case rbd::ggate::Request::Write:
      // 按原字节范围提交写载荷，接口返回时尚不能据此向内核应答。
      m_image.aio_write(pctx->req->get_offset(), pctx->req->get_length(),
                        pctx->req->bl, c);
      break;
    case rbd::ggate::Request::Read:
      // 读结果直接汇入请求持有的缓冲链，回调前必须保持其有效。
      m_image.aio_read(pctx->req->get_offset(), pctx->req->get_length(),
                       pctx->req->bl, c);
      break;
    case rbd::ggate::Request::Flush:
      // 刷新整个镜像，使用独立完成通知向内核报告结果。
      m_image.aio_flush(c);
      break;
    case rbd::ggate::Request::Discard:
      // 将内核删除命令转换为镜像区间丢弃，具体粒度交给 librbd。
      m_image.aio_discard(pctx->req->get_offset(), pctx->req->get_length(), c);
      break;
    // 未知命令没有对应的镜像提交，也就不会产生正常完成回调。
    default:
      derr << pctx << ": invalid request command: " << pctx->req->get_cmd()
           << dendl;
      // 这里只释放完成对象，已登记节点未移出，停机清理可能持续等待。
      c->release();
      // 在锁内设置停止标志并通知其他线程退出。
      std::lock_guard locker{m_lock};
      m_stopping = true;
      m_cond.notify_all();
      return;
    }
  }
  dout(20) << "terminated" << dendl;
}

// 按完成队列顺序回送结果，内核通过原序号关联请求。
void Server::writer_entry() {
  dout(20) << dendl;

  // 此处无锁检查停止标志，停机后可能留下尚未回送的完成项。
  while (!m_stopping) {
    dout(20) << "waiting for io request" << dendl;

    // 出队后由本轮智能指针回收上下文，驱动另行释放请求。
    std::unique_ptr<IOContext> ctx(wait_io_finish());
    // 停机且没有可取结果时结束线程。
    if (!ctx) {
      dout(20) << "no io requests, terminating" << dendl;
      return;
    }

    dout(20) << ctx.get() << ": got: " << *ctx << dendl;

    // 此时已释放队列锁，内核回送不会阻塞其他回调入队。
    int r = m_drv->send(ctx->req);
    // 回送失败时驱动已消耗请求，发送线程不会重试。
    if (r < 0) {
      derr << ctx.get() << ": send: " << cpp_strerror(r) << dendl;
      // 在锁内发布停机并唤醒条件变量等待者，未直接取消内核接收。
      std::lock_guard locker{m_lock};
      m_stopping = true;
      m_cond.notify_all();
      return;
    }
    dout(20) << ctx.get() << " finish" << dendl;
  }
  dout(20) << "terminated" << dendl;
}

std::ostream &operator<<(std::ostream &os, const Server::IOContext &ctx) {

  os << "[" << ctx.req->get_id();

  switch (ctx.req->get_cmd())
  {
  case rbd::ggate::Request::Write:
    os << " Write ";
    break;
  case rbd::ggate::Request::Read:
    os << " Read ";
    break;
  case rbd::ggate::Request::Flush:
    os << " Flush ";
    break;
  case rbd::ggate::Request::Discard:
    os << " Discard ";
    break;
  default:
    os << " Unknow(" << ctx.req->get_cmd() << ") ";
    break;
  }

  os << ctx.req->get_offset() << "~" << ctx.req->get_length() << " "
     << ctx.req->get_error() << "]";

  return os;
}

} // namespace ggate
} // namespace rbd

