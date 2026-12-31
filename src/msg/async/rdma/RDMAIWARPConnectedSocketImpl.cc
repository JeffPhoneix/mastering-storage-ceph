#include "RDMAStack.h"

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix *_dout << " RDMAIWARPConnectedSocketImpl "

// 地址解析和路由解析各自使用三秒超时，参数单位为毫秒。
#define TIMEOUT_MS 3000
// 主动建连时传给连接管理器的重试次数。
#define RETRY_COUNT 7

// 由连接管理器负责建连，沿用基类的完成分发和字节收发。
RDMAIWARPConnectedSocketImpl::RDMAIWARPConnectedSocketImpl(CephContext *cct, std::shared_ptr<Infiniband>& ib,
                                                           std::shared_ptr<RDMADispatcher>& rdma_dispatcher,
                                                           RDMAWorker *w, RDMACMInfo *info)
  : RDMAConnectedSocketImpl(cct, ib, rdma_dispatcher, w), cm_con_handler(new C_handle_cm_connection(this))
{
  // 初始状态尚无可交给析构函数销毁的连接标识。
  status = IDLE;
  // Take ownership of the CM id/channel *before* creating the notify eventfd, so
  // that if eventfd() fails (e.g. under fd exhaustion) the destructor still frees
  // them (it only does so for status >= RDMA_ID_CREATED).  Every failure path
  // calls close_notify() so a later delete cannot block on close_condition.
  // 被动接入直接接管监听端迁移出的标识和独立事件通道。
  if (info) {
    is_server = true;
    cm_id = info->cm_id;
    cm_channel = info->cm_channel;
    // 到此已承担销毁责任，即使随后通知描述符创建失败。
    status = RDMA_ID_CREATED;
    // 先复制请求携带的对端队列号，事件确认后不能再借用其参数。
    peer_qpn = info->qp_num;
  } else {
    is_server = false;
    // 主动端为本次连接单独创建事件通道。
    cm_channel = rdma_create_event_channel();
    // 通道创建失败时没有标识需要销毁，仍须解除析构等待。
    if (!cm_channel) {
      lderr(cct) << __func__ << " failed to create cm event channel: " << cpp_strerror(errno) << dendl;
      close_notify();
      return;
    }
    // 用面向连接的端口空间创建标识，后续解析均关联此标识。
    if (rdma_create_id(cm_channel, &cm_id, NULL, RDMA_PS_TCP)) {
      lderr(cct) << __func__ << " failed to create cm id: " << cpp_strerror(errno) << dendl;
      // 创建标识失败时就地释放尚未移交给析构路径的通道。
      rdma_destroy_event_channel(cm_channel);
      cm_channel = nullptr;
      close_notify();
      return;
    }
    // 从此阶段开始由析构函数依次销毁标识和通道。
    status = RDMA_ID_CREATED;
    ldout(cct, 20) << __func__ << " successfully created cm id: " << cm_id << dendl;
  }

  // 上层监听通知计数器，连接管理事件由另一个描述符接收。
  notify_fd = eventfd(0, EFD_CLOEXEC|EFD_NONBLOCK);
  // 保留负值供工作线程拒绝半构造的连接。
  if (notify_fd < 0) {
    lderr(cct) << __func__ << " failed to create eventfd: " << cpp_strerror(errno) << dendl;
    close_notify();
    return;
  }

  // 服务端已有请求路由，客户端要等路由解析事件才分配队列对。
  if (info) {
    // 分配失败先标记可析构，接入方将按空队列对拒绝连接。
    if (alloc_resource()) {
      close_notify();
      return;
    }
    // 同步在目标工作线程注册回调，确保返回后才推进资源状态。
    worker->center.submit_to(worker->center.get_id(), [this]() {
      worker->center.create_file_event(cm_channel->fd, EVENT_READABLE, cm_con_handler);
      status = CHANNEL_FD_CREATED;
    }, false);
    // 此状态也满足关闭时撤销通道监听的条件。
    status = RESOURCE_ALLOCATED;
    // 在双方元数据中记录同一个远端队列号。
    qp->get_local_cm_meta().peer_qpn = peer_qpn;
    qp->get_peer_cm_meta().local_qpn = peer_qpn;
  }
}

// 等待关闭通知后再销毁由本连接持有的管理资源。
RDMAIWARPConnectedSocketImpl::~RDMAIWARPConnectedSocketImpl() {
  ldout(cct, 20) << __func__ << " destruct." << dendl;
  // 与关闭路径共用互斥量，保护关闭谓词的检查和修改。
  std::unique_lock l(close_mtx);
  // 等待时释放锁，唤醒后重新检查，提前到达的关闭通知也有效。
  close_condition.wait(l, [&] { return closed; });
  // 仅在已接管标识时按标识、通道的顺序释放。
  if (status >= RDMA_ID_CREATED) {
    rdma_destroy_id(cm_id);
    rdma_destroy_event_channel(cm_channel);
  }
}

// 主动端先监听管理事件，再异步发起地址解析。
int RDMAIWARPConnectedSocketImpl::try_connect(const entity_addr_t& peer_addr, const SocketOptions &opts) {
  // 监听管理通道以接收解析、连接和断开结果。
  worker->center.create_file_event(cm_channel->fd, EVENT_READABLE, cm_con_handler);
  status = CHANNEL_FD_CREATED;
  // 源地址交给连接管理器选择，返回零只代表解析已发起。
  if (rdma_resolve_addr(cm_id, NULL, const_cast<struct sockaddr*>(peer_addr.get_sockaddr()), TIMEOUT_MS)) {
    lderr(cct) << __func__ << " failed to resolve addr" << dendl;
    // 同步失败直接返回，此分支没有调用关闭通知。
    return -1;
  }
  return 0;
}

// 主动关闭时先禁止收发，再按当前阶段决定是否请求断开。
void RDMAIWARPConnectedSocketImpl::close() {
  error = ECONNRESET;
  active = false;
  // 状态按枚举顺序比较，已断开状态也满足此条件。
  if (status >= CONNECTED) {
    rdma_disconnect(cm_id);
  }
  // 无需等待断开事件就可以解除析构等待。
  close_notify();
}

// 这里只标记本地停用，未撤销事件或唤醒等待析构的线程。
void RDMAIWARPConnectedSocketImpl::shutdown() {
  error = ECONNRESET;
  active = false;
}

// 每次管理通道可读时消费一条事件，按阶段发起下一步。
void RDMAIWARPConnectedSocketImpl::handle_cm_connection() {
  struct rdma_cm_event *event;
  // 下文直接使用事件指针，依赖本次获取成功。
  rdma_get_cm_event(cm_channel, &event);
  ldout(cct, 20) << __func__ << " event name: " << rdma_event_str(event->event)
                             << " (cm id: " << cm_id << ")" << dendl;
  struct rdma_conn_param cm_params;
  switch (event->event) {
    // 地址解析完成后才有条件查询到目标的路由。
    case RDMA_CM_EVENT_ADDR_RESOLVED:
      status = ADDR_RESOLVED;
      // 路由请求同步失败仅通知上层，此处没有写入拒绝码。
      if (rdma_resolve_route(cm_id, TIMEOUT_MS)) {
        lderr(cct) << __func__ << " failed to resolve rdma addr" << dendl;
        notify();
      }
      break;

    // 主动端获得路由后才能为对应设备创建队列对。
    case RDMA_CM_EVENT_ROUTE_RESOLVED:
      status = ROUTE_RESOLVED;
      // 分配失败时跳过连接请求，改由上层读取负连接状态。
      if (alloc_resource()) {
        lderr(cct) << __func__ << " failed to alloc resource while resolving the route" << dendl;
        // 先发布拒绝码再写通知，让连接状态机能识别失败。
        connected = -ECONNREFUSED;
        notify();
        break;
      }

      // FIPS zeroization audit 20191115: this memset is not security related.
      memset(&cm_params, 0, sizeof(cm_params));
      // 把重试次数和刚分配的本地队列号交给连接管理器。
      cm_params.retry_count = RETRY_COUNT;
      cm_params.qp_num = local_qpn;
      // 请求提交成功仍需等待连接建立事件。
      if (rdma_connect(cm_id, &cm_params)) {
        lderr(cct) << __func__ << " failed to connect remote rdma port" << dendl;
        // 同步提交失败同样映射为连接被拒绝。
        connected = -ECONNREFUSED;
        notify();
      }
      break;

    // 连接管理器已完成传输层建连。
    case RDMA_CM_EVENT_ESTABLISHED:
      ldout(cct, 20) << __func__ << " qp_num=" << cm_id->qp->qp_num << dendl;
      status = CONNECTED;
      // 被动端已在接受请求时激活，此处仅主动端需要发布就绪。
      if (!is_server) {
        // 在确认事件前取出远端队列号。
        peer_qpn = event->param.conn.qp_num;
        // 设置基类读写路径检查的两个就绪标志。
        activate();
        qp->get_local_cm_meta().peer_qpn = peer_qpn;
        qp->get_peer_cm_meta().local_qpn = peer_qpn;
        // 元数据填好后再唤醒等待连接结果的上层。
        notify();
      }
      break;

    // 地址、路由和建连阶段的异步失败统一报告拒绝。
    case RDMA_CM_EVENT_ADDR_ERROR:
    case RDMA_CM_EVENT_ROUTE_ERROR:
    case RDMA_CM_EVENT_CONNECT_ERROR:
    case RDMA_CM_EVENT_UNREACHABLE:
    case RDMA_CM_EVENT_REJECTED:
      lderr(cct) << __func__ << " rdma connection rejected" << dendl;
      // 负值使上层连接检查进入失败分支。
      connected = -ECONNREFUSED;
      notify();
      break;

    // 断开事件首先终止对管理通道的监听。
    case RDMA_CM_EVENT_DISCONNECTED:
      status = DISCONNECTED;
      // 发布关闭谓词，允许析构路径继续。
      close_notify();
      // 本地主动关闭已设置错误时不再重复通知上层。
      if (!error) {
        error = ECONNRESET;
        notify();
      }
      break;

    // 设备移除事件在此仅被确认，不推进连接状态。
    case RDMA_CM_EVENT_DEVICE_REMOVAL:
      break;

    // 未列出的事件被视为不可恢复的状态错误。
    default:
      ceph_abort_msg("unhandled event");
      break;
  }
  // 正常返回前确认本次管理事件，之后不得继续访问事件内容。
  rdma_ack_cm_event(event);
}

// 连接管理器负责硬件状态转换，此处只发布软件就绪状态。
void RDMAIWARPConnectedSocketImpl::activate() {
  ldout(cct, 30) << __func__ << dendl;
  active = true;
  connected = 1;
}

// 创建与当前连接标识关联的可靠队列对并接入共享调度器。
int RDMAIWARPConnectedSocketImpl::alloc_resource() {
  ldout(cct, 30) << __func__ << dendl;
  // 收发完成使用与普通路径相同的两条完成队列。
  qp = ib->create_queue_pair(cct, dispatcher->get_tx_cq(),
      dispatcher->get_rx_cq(), IBV_QPT_RC, cm_id);
  // 创建失败时不登记队列号，调用方按建连阶段收尾。
  if (!qp) {
    return -1;
  }
  // 从硬件句柄取得本地队列号，供连接参数和完成分发共用。
  local_qpn = qp->get_local_qp_number();
  // 登记后调度器可按本地队列号找到此连接。
  dispatcher->register_qp(qp, this);
  dispatcher->perf_logger->inc(l_msgr_rdma_created_queue_pair);
  dispatcher->perf_logger->inc(l_msgr_rdma_active_queue_pair);
  return 0;
}

// 撤销管理事件并发布允许析构的条件。
void RDMAIWARPConnectedSocketImpl::close_notify() {
  ldout(cct, 30) << __func__ << dendl;
  // 尚未注册通道的构造失败路径无需删除事件。
  if (status >= CHANNEL_FD_CREATED) {
    worker->center.delete_file_event(cm_channel->fd, EVENT_READABLE);
  }
  // 在析构等待所用的锁下修改关闭条件，避免检查和等待之间漏掉通知。
  std::unique_lock l(close_mtx);
  // 仅第一次关闭需要改变谓词并唤醒等待者。
  if (!closed) {
    closed = true;
    close_condition.notify_all();
  }
}
