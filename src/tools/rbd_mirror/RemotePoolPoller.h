// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_REMOTE_POOL_POLLER_H
#define CEPH_RBD_MIRROR_REMOTE_POOL_POLLER_H

#include "include/rados/librados.hpp"
#include "tools/rbd_mirror/Types.h"
#include <string>

struct Context;
namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> struct Threads;

namespace remote_pool_poller {

// 池重放器通过此接口接收远端身份变化。
struct Listener {
  // 允许持有基类指针的池重放器销毁具体监听器。
  virtual ~Listener() {}

  // 同步借用轮询器的缓存，需要跨轮保存时由接收方复制。
  virtual void handle_updated(const RemotePoolMeta& remote_pool_meta) = 0;
};

}; // namespace remote_pool_poller

// 串行探测远端池身份及本端在远端的登记记录。
template <typename ImageCtxT>
class RemotePoolPoller {
public:
  // 返回由池重放器接管的实例，此时尚未发出远端请求。
  static RemotePoolPoller* create(
      Threads<ImageCtxT>* threads,
      librados::IoCtx& remote_io_ctx,
      const std::string& site_name,
      const std::string& local_mirror_uuid,
      remote_pool_poller::Listener& listener) {
    return new RemotePoolPoller(threads, remote_io_ctx, site_name,
                                local_mirror_uuid, listener);
  }

  // 站点名和本地池标识按值保存，远端上下文与监听器须活到轮询结束。
  RemotePoolPoller(
      Threads<ImageCtxT>* threads,
      librados::IoCtx& remote_io_ctx,
      const std::string& site_name,
      const std::string& local_mirror_uuid,
      remote_pool_poller::Listener& listener)
    : m_threads(threads),
      m_remote_io_ctx(remote_io_ctx),
      m_site_name(site_name),
      m_local_mirror_uuid(local_mirror_uuid),
      m_listener(listener) {
  }
  // 调用方须先等初始化失败或关闭回调完成。
  ~RemotePoolPoller();

  // 首轮读取有效池标识后还要走完对等端探测才报告成功。
  void init(Context* on_finish);
  // 停止安排后续轮询，已有探测完成后才允许调用方释放实例。
  void shut_down(Context* on_finish);

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    |/----------------------------\
   *    |                             |
   *    v                             |
   * MIRROR_UUID_GET                  |
   *    |                             |
   *    v                             |
   * MIRROR_PEER_PING                 |
   *    |                             |
   *    v                             |
   * MIRROR_PEER_LIST                 |
   *    |                             |
   *    v                             |
   * MIRROR_UUID_GET                  |
   *    |                             |
   *    v (skip if no changes)        |
   * NOTIFY_LISTENER                  |
   *    |                             |
   *    |   (repeat periodically)     |
   *    |\----------------------------/
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 状态决定本轮结束时应继续计时还是交还回调。
  enum State {
    // 首次尚未确认远端池标识，读取失败直接返回给调用方。
    STATE_INITIALIZING,
    // 已取得过有效标识，允许在本轮收尾时安排下一轮。
    STATE_POLLING,
    // 关闭请求已接管收尾，禁止再安装定时事件。
    STATE_SHUTTING_DOWN
  };

  // 借用守护进程的定时器和工作队列。
  Threads<ImageCtxT>* m_threads;
  // 读写远端池的镜像元数据对象，引用由池重放器持有的上下文。
  librados::IoCtx& m_remote_io_ctx;
  // 远端登记和按名称回退匹配都使用本地站点名。
  std::string m_site_name;
  // 在远端对等端表中精确识别本地池的镜像 UUID。
  std::string m_local_mirror_uuid;
  // 首轮通知和后续变更均同步交给同一个监听器。
  remote_pool_poller::Listener& m_listener;

  // 串行复用的读响应缓冲区，下一次提交前清空。
  bufferlist m_out_bl;

  // 分别缓存远端池 UUID 和远端为本端分配的对等端 UUID。
  RemotePoolMeta m_remote_pool_meta;
  // 合并一轮中两处比较产生的变化，在通知前消费。
  bool m_updated = false;

  // 初始读取成功后切换为轮询，关闭与续排在定时器锁下协调。
  State m_state = STATE_INITIALIZING;
  // 定时器锁下记录待触发事件，轮询期间为空表示任务已移交执行。
  Context* m_timer_task = nullptr;
  // 首轮暂存初始化回调，后续仅在关闭需等待在途轮询时复用。
  Context* m_on_finish = nullptr;

  // 从远端镜像对象异步读取池身份。
  void get_mirror_uuid();
  // 解析池标识并决定能否进入持续探测。
  void handle_get_mirror_uuid(int r);

  // 向远端提供本地站点名和池标识以刷新登记。
  void mirror_peer_ping();
  // 根据远端是否支持探测决定是否读取对等端表。
  void handle_mirror_peer_ping(int r);

  // 查询远端视角下的对等端及传输方向。
  void mirror_peer_list();
  // 优先按本地池标识匹配，找不到才采用同名站点。
  void handle_mirror_peer_list(int r);

  // 按变化标记通知池重放器，再统一收尾。
  void notify_listener();

  // 依据当前状态安排下轮或交回初始化错误及关闭结果。
  void schedule_task(int r);
  // 在定时器锁内将新一轮读取转交工作队列。
  void handle_task();

};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::RemotePoolPoller<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_REMOTE_POOL_POLLER_H
