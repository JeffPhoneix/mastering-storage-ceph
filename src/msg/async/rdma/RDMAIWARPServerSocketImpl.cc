#include <poll.h>

#include "msg/async/net_handler.h"
#include "RDMAStack.h"

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix *_dout << " RDMAIWARPServerSocketImpl "

// 沿用监听地址和槽位，由连接管理器提供监听描述符。
RDMAIWARPServerSocketImpl::RDMAIWARPServerSocketImpl(
  CephContext *cct, std::shared_ptr<Infiniband>& ib,
  std::shared_ptr<RDMADispatcher>& rdma_dispatcher, RDMAWorker *w,
  entity_addr_t& a, unsigned addr_slot)
  : RDMAServerSocketImpl(cct, ib, rdma_dispatcher, w, a, addr_slot)
{
}

// 建立监听标识并将管理通道接入非阻塞事件循环。
int RDMAIWARPServerSocketImpl::listen(entity_addr_t &sa,
				      const SocketOptions &opt)
{
  ldout(cct, 20) << __func__ << " bind to rdma point" << dendl;
  // 监听通道承载新请求，每个接入连接另建通道。
  cm_channel = rdma_create_event_channel();
  // 在面向连接的端口空间创建监听标识，此处未单独检查创建结果。
  rdma_create_id(cm_channel, &cm_id, NULL, RDMA_PS_TCP);
  ldout(cct, 20) << __func__ << " successfully created cm id: " << cm_id << dendl;
  // 将监听标识绑定到调用方选择的本地地址。
  int rc = rdma_bind_addr(cm_id, const_cast<struct sockaddr*>(sa.get_sockaddr()));
  // 先保存绑定错误，随后统一销毁已创建资源。
  if (rc < 0) {
    rc = -errno;
    ldout(cct, 10) << __func__ << " unable to bind to " << sa.get_sockaddr()
                   << " on port " << sa.get_port() << ": " << cpp_strerror(errno) << dendl;
    goto err;
  }
  // 将等待接入的请求队列长度设为一百二十八。
  rc = rdma_listen(cm_id, 128);
  // 启动监听失败时沿用绑定失败的清理顺序。
  if (rc < 0) {
    rc = -errno;
    ldout(cct, 10) << __func__ << " unable to listen to " << sa.get_sockaddr()
                   << " on port " << sa.get_port() << ": " << cpp_strerror(errno) << dendl;
    goto err;
  }
  // 上层轮询的是管理事件通道，数据收发走各连接的队列对。
  server_setup_socket = cm_channel->fd;
  // 接入循环需要在没有下一条事件时及时返回。
  rc = net.set_nonblock(server_setup_socket);
  // 非阻塞设置失败也要撤销已开始的监听。
  if (rc < 0) {
    goto err;
  }
  ldout(cct, 20) << __func__ << " fd of cm_channel is " << server_setup_socket << dendl;
  return 0;

err:
  // 清除对外描述符，避免失败对象被当作有效监听端。
  server_setup_socket = -1;
  // 先销毁依附于通道的标识，再释放通道。
  rdma_destroy_id(cm_id);
  rdma_destroy_event_channel(cm_channel);
  return rc;
}

// 从监听事件中取出新连接，将其迁移至独立通道后交给目标工作线程。
int RDMAIWARPServerSocketImpl::accept(ConnectedSocket *sock, const SocketOptions &opt,
    entity_addr_t *out, Worker *w)
{
  ldout(cct, 15) << __func__ << dendl;

  ceph_assert(sock);
  // 仅检查监听通道当前是否有输入事件。
  struct pollfd pfd = {
    .fd = cm_channel->fd,
    .events = POLLIN,
    .revents = 0,
  };
  // 零毫秒超时避免在接入循环里等待下一个请求。
  int ret = poll(&pfd, 1, 0);
  ceph_assert(ret >= 0);
  // 暂无事件时由上层等待下一次可读通知。
  if (!ret)
    return -EAGAIN;

  struct rdma_cm_event *cm_event;
  // 后续按连接请求解释事件，依赖获取成功且事件类型符合预期。
  rdma_get_cm_event(cm_channel, &cm_event);
  ldout(cct, 20) << __func__ << " event name: " << rdma_event_str(cm_event->event) << dendl;

  // rdma_get_cm_event() handed us a new cm id for the incoming connection; on any
  // error path before it is adopted into a socket (whose destructor would free it)
  // we must rdma_destroy_id() it ourselves -- acking the event does not.  The event
  // must be acked *before* destroying the id: rdma_destroy_id() blocks until the
  // connect-request event for that id has been acknowledged.
  // 保存新连接标识，确认事件后仍要用它获取对端地址。
  struct rdma_cm_id *event_cm_id = cm_event->id;
  // 单独分配通道，使后续连接事件可以由目标工作线程监听。
  struct rdma_event_channel *event_channel = rdma_create_event_channel();
  // 通道分配失败时尚无套接字接管新标识。
  if (!event_channel) {
    lderr(cct) << __func__ << " failed to create event channel: " << cpp_strerror(errno) << dendl;
    // 先确认请求解除销毁等待，再释放新标识并报告描述符不足。
    rdma_ack_cm_event(cm_event);
    rdma_destroy_id(event_cm_id);
    return -EMFILE;
  }

  // 迁移前先让新通道支持非阻塞读取。
  if (net.set_nonblock(event_channel->fd) < 0) {
      lderr(cct) << __func__ << " failed to switch event channel to non-block, close event channel " << dendl;
      // 尚未迁移，可先销毁空通道，再确认原事件并释放标识。
      rdma_destroy_event_channel(event_channel);
      rdma_ack_cm_event(cm_event);
      rdma_destroy_id(event_cm_id);
      return -errno;
  }

  // 后续事件改投新通道，此处没有按迁移返回值分支。
  rdma_migrate_id(event_cm_id, event_channel);

  // 在确认事件前读取对端提交的队列参数。
  struct rdma_conn_param *remote_conn_param = &cm_event->param.conn;
  struct rdma_conn_param local_conn_param;

  // 使用接入方指定的工作线程，后续销毁也回到该线程。
  RDMAWorker *rw = dynamic_cast<RDMAWorker*>(w);
  // 将新标识、通道及对端队列号一并交给连接构造函数。
  RDMACMInfo info(event_cm_id, event_channel, remote_conn_param->qp_num);
  RDMAIWARPConnectedSocketImpl* server =
    new RDMAIWARPConnectedSocketImpl(cct, ib, dispatcher, rw, &info);

  // Construction can fail under fd pressure (eventfd) or on queue pair creation;
  // such a socket must not reach the messenger (its fd() is -1).  Free it on its
  // owning worker thread (close() marks it closed so ~IWARP won't block and frees
  // the adopted cm id/channel) and return an honest errno (fd-first).
  // 通知描述符与队列对都有效才可提交接受请求。
  if (server->fd() < 0 || !server->get_qp()) {
    // 优先报告描述符耗尽，其次报告队列对创建失败。
    int err = server->fd() < 0 ? -EMFILE : -EIO;
    lderr(cct) << __func__ << " failed to create connected socket: "
               << cpp_strerror(err) << dendl;
    // 标识已由连接接管，必须先确认事件再同步等待工作线程销毁对象。
    rdma_ack_cm_event(cm_event);
    rw->center.submit_to(rw->center.get_id(), [server]() { server->close(); delete server; }, false);
    return err;
  }

  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(&local_conn_param, 0, sizeof(local_conn_param));
  // 接受参数使用服务端刚分配的本地队列号。
  local_conn_param.qp_num = server->get_local_qpn();

  // 接受失败时不能向上层交付已经构造的连接。
  if (rdma_accept(event_cm_id, &local_conn_param)) {
    lderr(cct) << __func__ << " rdma_accept failed: " << cpp_strerror(errno) << dendl;
    // 先解除事件对标识的占用，再在所属线程关闭并删除连接。
    rdma_ack_cm_event(cm_event);
    rw->center.submit_to(rw->center.get_id(), [server]() { server->close(); delete server; }, false);
    // 将本次接入失败作为暂时不可接受返回。
    return -EAGAIN;
  }
  // 服务端在接受请求成功后立即激活，无需等后续建立事件才交付。
  server->activate();
  ldout(cct, 20) << __func__ << " accepted a new QP" << dendl;

  // 此后只使用连接保存的标识，不再访问请求事件。
  rdma_ack_cm_event(cm_event);

  // 由输出套接字独占该连接的后续生命周期。
  std::unique_ptr<RDMAConnectedSocketImpl> csi(server);
  *sock = ConnectedSocket(std::move(csi));
  // 从新连接的路由中取得对端地址，监听地址仍属于服务端。
  struct sockaddr *addr = &event_cm_id->route.addr.dst_addr;
  out->set_sockaddr(addr);

  return 0;
}

// 停止监听时释放监听标识及其通道，已迁移的连接另行管理。
void RDMAIWARPServerSocketImpl::abort_accept()
{
  // 监听初始化失败会把描述符置负，跳过重复清理。
  if (server_setup_socket >= 0) {
    rdma_destroy_id(cm_id);
    rdma_destroy_event_channel(cm_channel);
  }
}
