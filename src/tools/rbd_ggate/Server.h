// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_GGATE_SERVER_H
#define CEPH_RBD_GGATE_SERVER_H

#include "include/rbd/librbd.hpp"
#include "include/xlist.h"
#include "common/ceph_mutex.h"
#include "common/Thread.h"

namespace rbd {
namespace ggate {

class Driver;
struct Request;

// 在单个映射上分离内核请求接收、镜像异步完成和应答发送。
class Server {
public:
  // 借用已创建的驱动和已打开的镜像，服务运行期间由映射入口持有。
  Server(Driver *drv, librbd::Image& image);

  // 阻塞到收到停止信号、工作线程退出并清理在途队列。
  void run();

private:
  // 每笔请求分配一个上下文，回调通过它找回服务和原请求。
  struct IOContext {
    // 同一节点先挂在在途队列，完成后移入待应答队列。
    xlist<IOContext*>::item item;
    // 回调借此访问所属映射的队列和条件变量。
    Server *server;
    // 接收成功才填入，正常路径由驱动发送函数删除请求。
    Request *req = nullptr;

    // 让链表节点指回本上下文，便于出队时恢复指针。
    IOContext(Server *server) : item(this), server(server) {
    }
  };

  // 将两个成员函数适配为相互独立的线程入口。
  class ThreadHelper : public Thread {
  public:
    // 每个线程绑定一个无需额外参数的服务成员函数。
    typedef void (Server::*entry_func)();

    // 保存执行对象和入口，直到线程真正启动才调用。
    ThreadHelper(Server *server, entry_func func)
      : server(server), func(func) {
    }

  protected:
    // 在工作线程中运行构造时选定的循环。
    virtual void* entry() {
      (server->*func)();
      return nullptr;
    }

  private:
    // 借用创建线程的服务实例，服务退出前会等待线程结束。
    Server *server;
    // 区分从内核取请求和向内核回应这两种职责。
    entry_func func;
  };

  friend std::ostream &operator<<(std::ostream &os, const IOContext &ctx);

  // 两个线程通过同一个设备句柄接收和完成请求。
  Driver *m_drv;
  // 所有命令提交到映射入口已选好快照视图的镜像。
  librbd::Image &m_image;

  // 保护两个队列的转移及停止通知，工作循环顶部另有无锁读取。
  mutable ceph::mutex m_lock =
    ceph::make_mutex("rbd::ggate::Server::m_lock");
  // 主线程、发送线程和清理阶段共用，各自按不同谓词等待。
  ceph::condition_variable m_cond;
  // 收发失败或命令未知时置位，镜像单笔错误通常只写入应答。
  bool m_stopping = false;
  // 接收线程提交所有类型的操作，发送线程也负责所有类型的应答。
  ThreadHelper m_reader_thread, m_writer_thread;
  // 已登记且尚未由完成路径移出的上下文。
  xlist<IOContext*> m_io_pending;
  // 按回调入队顺序等待回送的上下文，可与接收顺序不同。
  xlist<IOContext*> m_io_finished;

  // 从 librbd 完成对象取结果并释放本次完成对象的引用。
  static void aio_callback(librbd::completion_t cb, void *arg);

  // 启动内核请求接收与应答线程。
  int start();
  // 在停止标志置位后等待线程退出和在途操作收尾。
  void stop();

  // 逐笔接收并提交镜像操作，无需等待上一笔回调。
  void reader_entry();
  // 取走已完成的请求并使用原序号应答内核。
  void writer_entry();

  // 提交前登记，避免快速回调找不到在途节点。
  void io_start(IOContext *ctx);
  // 在锁内将结果移入待应答队列并唤醒等待者。
  void io_finish(IOContext *ctx);

  // 取走一个完成项，停机且没有可取项时返回空指针。
  IOContext *wait_io_finish();
  // 接收线程退出后等在途队列清空，再清理剩余上下文。
  void wait_clean();

  // 将镜像返回值转换为设备状态并处理短读。
  void handle_aio(IOContext *ctx, int r);
};

std::ostream &operator<<(std::ostream &os, const Server::IOContext &ctx);

} // namespace ggate
} // namespace rbd

#endif // CEPH_RBD_GGATE_SERVER_H
