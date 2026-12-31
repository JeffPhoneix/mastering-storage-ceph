// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 XSKY <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "Infiniband.h"
#include "common/errno.h"
#include "common/debug.h"
#include "RDMAStack.h"
#include <sys/time.h>
#include <sys/resource.h>

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix *_dout << "Infiniband "

// 每个共享接收请求只引用一个连续的数据区。
static const uint32_t MAX_SHARED_RX_SGE_COUNT = 1;
// 创建队列对时不申请内联发送容量。
static const uint32_t MAX_INLINE_DATA = 0;
// 控制通道按固定宽度收发十六进制字段，长度包含末尾空字符。
static const uint32_t TCP_MSG_LEN = sizeof("0000:00000000:00000000:00000000:00000000000000000000000000000000");
// 收发完成队列分别按此条目数创建。
static const uint32_t CQ_DEPTH = 30000;

// 查询候选物理端口的地址和属性，供设备筛选及后续握手使用。
Port::Port(CephContext *cct, struct ibv_context* ictxt, uint8_t ipn): ctxt(ictxt), port_num(ipn),
  gid_idx(cct->_conf.get_val<int64_t>("ms_async_rdma_gid_idx"))
{
  // 从同一设备上下文取出该端口的链路状态和地址表长度。
  int r = ibv_query_port(ctxt, port_num, &port_attr);
  // 返回负一时中止初始化，不再尝试以空属性配置队列对。
  if (r == -1) {
    lderr(cct) << __func__  << " query port failed  " << cpp_strerror(errno) << dendl;
    ceph_abort();
  }

  // 保存端口本地标识，稍后会随队列对参数发给对端。
  lid = port_attr.lid;
  // 先检查配置索引上界，普通分支直接按索引查询全局标识。
  ceph_assert(gid_idx < port_attr.gid_tbl_len);
// 实验接口按地址和协议版本遍历匹配，地址未解析出十六字节时使用首项。
#ifdef HAVE_IBV_EXP
  union ibv_gid cgid;
  struct ibv_exp_gid_attr gid_attr;
  bool malformed = false;

  ldout(cct,1) << __func__ << " using experimental verbs for gid" << dendl;


  // search for requested GID in GIDs table
  ldout(cct, 1) << __func__ << " looking for local GID " << (cct->_conf->ms_async_rdma_local_gid)
    << " of type " << (cct->_conf->ms_async_rdma_roce_ver) << dendl;
  r = sscanf(cct->_conf->ms_async_rdma_local_gid.c_str(),
	     "%02hhx%02hhx:%02hhx%02hhx:%02hhx%02hhx:%02hhx%02hhx"
	     ":%02hhx%02hhx:%02hhx%02hhx:%02hhx%02hhx:%02hhx%02hhx",
	     &cgid.raw[ 0], &cgid.raw[ 1],
	     &cgid.raw[ 2], &cgid.raw[ 3],
	     &cgid.raw[ 4], &cgid.raw[ 5],
	     &cgid.raw[ 6], &cgid.raw[ 7],
	     &cgid.raw[ 8], &cgid.raw[ 9],
	     &cgid.raw[10], &cgid.raw[11],
	     &cgid.raw[12], &cgid.raw[13],
	     &cgid.raw[14], &cgid.raw[15]);

  if (r != 16) {
    ldout(cct, 1) << __func__ << " malformed or no GID supplied, using GID index 0" << dendl;
    malformed = true;
  }

  gid_attr.comp_mask = IBV_EXP_QUERY_GID_ATTR_TYPE;

  for (gid_idx = 0; gid_idx < port_attr.gid_tbl_len; gid_idx++) {
    r = ibv_query_gid(ctxt, port_num, gid_idx, &gid);
    if (r) {
      lderr(cct) << __func__  << " query gid of port " << port_num << " index " << gid_idx << " failed  " << cpp_strerror(errno) << dendl;
      ceph_abort();
    }
    r = ibv_exp_query_gid_attr(ctxt, port_num, gid_idx, &gid_attr);
    if (r) {
      lderr(cct) << __func__  << " query gid attributes of port " << port_num << " index " << gid_idx << " failed  " << cpp_strerror(errno) << dendl;
      ceph_abort();
    }

    if (malformed) break; // stay with gid_idx=0
    if ( (gid_attr.type == cct->_conf->ms_async_rdma_roce_ver) &&
	 (memcmp(&gid, &cgid, 16) == 0) ) {
      ldout(cct, 1) << __func__ << " found at index " << gid_idx << dendl;
      break;
    }
  }

  if (gid_idx == port_attr.gid_tbl_len) {
    lderr(cct) << __func__ << " Requested local GID was not found in GID table" << dendl;
    ceph_abort();
  }
#else
  r = ibv_query_gid(ctxt, port_num, gid_idx, &gid);
  if (r) {
    lderr(cct) << __func__  << " query gid failed  " << cpp_strerror(errno) << dendl;
    ceph_abort();
  }
#endif
}

// 普通路径自行打开枚举到的设备，暂不选择物理端口。
Device::Device(CephContext *cct, ibv_device* ib_dev): device(ib_dev), active_port(nullptr)
{
  ceph_assert(device);
  // 打开设备获得后续查询、注册内存和创建队列所用的上下文。
  ctxt = ibv_open_device(device);
  ceph_assert(ctxt);

  // 保存设备名供配置匹配，名称来自设备对象。
  name = ibv_get_device_name(device);

  // 查询端口数和队列容量等设备上限。
  int r = ibv_query_device(ctxt, &device_attr);
  // 缺少设备能力就无法确定合法队列深度，直接终止。
  if (r) {
    lderr(cct) << __func__ << " failed to query rdma device. " << cpp_strerror(errno) << dendl;
    ceph_abort();
  }
}

// 连接管理器路径复用其已打开的设备上下文。
Device::Device(CephContext *cct, struct ibv_context *ib_ctx): device(ib_ctx->device),
                                                              active_port(nullptr)
{
  ceph_assert(device);
  // 后续保护域须与连接标识指向同一上下文。
  ctxt = ib_ctx;
  ceph_assert(ctxt);

  // 仍按底层设备名参加配置筛选。
  name = ibv_get_device_name(device);

  // 从复用的上下文读取与普通路径相同的能力限制。
  int r = ibv_query_device(ctxt, &device_attr);
  // 查询失败不会回退到重新打开另一设备。
  if (r) {
    lderr(cct) << __func__ << " failed to query rdma device. " << cpp_strerror(errno) << dendl;
    ceph_abort();
  }
}

// 仅绑定配置指定且链路已经激活的物理端口。
void Device::binding_port(CephContext *cct, int port_num) {
  // 枚举上限来自设备查询，物理端口号从一开始。
  port_cnt = device_attr.phys_port_cnt;
  for (uint8_t port_id = 1; port_id <= port_cnt; ++port_id) {
    // 在比较端口号之前就会查询该候选端口的地址属性。
    Port *port = new Port(cct, ctxt, port_id);
    // 编号匹配但端口未激活时也不接纳。
    if (port_id == port_num && port->get_port_attr()->state == IBV_PORT_ACTIVE) {
      // 保留命中的端口供地址查询，此后不再扫描。
      active_port = port;
      ldout(cct, 1) << __func__ << " found active port " << static_cast<int>(port_id) << dendl;
      break;
    } else {
      ldout(cct, 10) << __func__ << " port " << port_id << " is not what we want. state: "
                     << ibv_port_state_str(port->get_port_attr()->state) << dendl;
      // 未被选中的临时端口立即释放。
      delete port;
    }
  }
  // 没有符合条件的端口时触发断言，不自动换用其他活动端口。
  if (nullptr == active_port) {
    lderr(cct) << __func__ << "  port not found" << dendl;
    ceph_assert(active_port);
  }
}


// 保存建队参数，实际硬件句柄留给初始化阶段申请。
Infiniband::QueuePair::QueuePair(
    CephContext *c, Infiniband& infiniband, ibv_qp_type type,
    int port, ibv_srq *srq,
    Infiniband::CompletionQueue* txcq, Infiniband::CompletionQueue* rxcq,
    uint32_t tx_queue_len, uint32_t rx_queue_len, struct rdma_cm_id *cid, uint32_t q_key)
: cct(c), infiniband(infiniband),
  type(type),
  ctxt(infiniband.device->ctxt),
  ib_physical_port(port),
  pd(infiniband.pd->pd),
  srq(srq),
  qp(NULL),
  // 双方握手记录先清零，连接管理器标识只在对应模式下使用。
  cm_id(cid), peer_cm_meta{0}, local_cm_meta{0},
  txcq(txcq),
  rxcq(rxcq),
  // 随机起始包序号限制在二十四位，供本端发送和对端接收配对。
  initial_psn(lrand48() & PSN_MSK),
  // One extra WR for beacon
  // 为关闭时的排空标记额外预留一个请求位置。
  max_send_wr(tx_queue_len + 1),
  max_recv_wr(rx_queue_len),
  q_key(q_key),
  dead(false)
{
  // 只接纳初始化掩码明确支持的队列类型。
  if (type != IBV_QPT_RC && type != IBV_QPT_UD && type != IBV_QPT_RAW_PACKET) {
    lderr(cct) << __func__ << " invalid queue pair type" << cpp_strerror(errno) << dendl;
    ceph_abort();
  }
}

// 强制队列对进入错误态，让未完成请求进入清退流程。
int Infiniband::QueuePair::modify_qp_to_error(void)
{
    ibv_qp_attr qpa;
    // FIPS zeroization audit 20191115: this memset is not security related.
    memset(&qpa, 0, sizeof(qpa));
    qpa.qp_state = IBV_QPS_ERR;
    // 只提交状态字段，失败时调用方不能继续依赖排空标记。
    if (ibv_modify_qp(qp, &qpa, IBV_QP_STATE)) {
      lderr(cct) << __func__ << " failed to transition to ERROR state: " << cpp_strerror(errno) << dendl;
      return -1;
    }
    ldout(cct, 20) << __func__ << " transition to ERROR state successfully." << dendl;
    return 0;
}

// 接收就绪后配置本端发送起点及链路重试策略。
int Infiniband::QueuePair::modify_qp_to_rts(void)
{
  // move from RTR state RTS
  ibv_qp_attr qpa;
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(&qpa, 0, sizeof(qpa));
  qpa.qp_state = IBV_QPS_RTS;
  /*
   * How long to wait before retrying if packet lost or server dead.
   * Supposedly the timeout is 4.096us*2^timeout.  However, the actual
   * timeout appears to be 4.096us*2^(timeout+1), so the setting
   * below creates a 135ms timeout.
   */
  // 超时字段使用设备的指数编码，不能直接按毫秒解释。
  qpa.timeout = 0x12;
  // How many times to retry after timeouts before giving up.
  // 普通超时允许有限次重试，与接收端未就绪的重试分开。
  qpa.retry_cnt = 7;
  /*
   * How many times to retry after RNR (receiver not ready) condition
   * before giving up. Occurs when the remote side has not yet posted
   * a receive request.
   */
  // 对端未备好接收请求时使用无限重试编码。
  qpa.rnr_retry = 7; // 7 is infinite retry.
  // 本端发送起点必须与握手公布给对方的序号一致。
  qpa.sq_psn = local_cm_meta.psn;
  // 限制本端同时发起的读或原子操作数。
  qpa.max_rd_atomic = 1;

  // 仅掩码列出的属性会随状态切换提交给设备。
  int attr_mask = IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC;
  // 发送状态修改失败时向激活流程返回负一。
  int r = ibv_modify_qp(qp, &qpa, attr_mask);
  if (r) {
    lderr(cct) << __func__ << " failed to transition to RTS state: " << cpp_strerror(errno) << dendl;
    return -1;
  }
  ldout(cct, 20) << __func__ << " transition to RTS state successfully." << dendl;
  return 0;
}

// 用对端的握手记录建立接收路径及返回报文的寻址信息。
int Infiniband::QueuePair::modify_qp_to_rtr(void)
{
  // move from INIT to RTR state
  ibv_qp_attr qpa;
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(&qpa, 0, sizeof(qpa));
  qpa.qp_state = IBV_QPS_RTR;
  // 路径最大传输单元固定为一千零二十四字节。
  qpa.path_mtu = IBV_MTU_1024;
  // 对端自报的本地队列号就是本端的目的队列号。
  qpa.dest_qp_num = peer_cm_meta.local_qpn;
  // 接收端期待的首包序号取自对端发送起点。
  qpa.rq_psn = peer_cm_meta.psn;
  // 限定可响应的并发读或原子操作数，并配置接收未就绪计时器。
  qpa.max_dest_rd_atomic = 1;
  qpa.min_rnr_timer = 0x12;
  // 启用全局路由头并限制报文可经过的跳数。
  qpa.ah_attr.is_global = 1;
  qpa.ah_attr.grh.hop_limit = 6;
  // 目的地址由对端公布，源地址则按本机端口表索引选择。
  qpa.ah_attr.grh.dgid = peer_cm_meta.gid;
  qpa.ah_attr.grh.sgid_index = infiniband.get_device()->get_gid_idx();
  // 将配置的流量类别写入全局路由头。
  qpa.ah_attr.grh.traffic_class = cct->_conf->ms_async_rdma_dscp;
  //qpa.ah_attr.grh.flow_label = 0;

  // 本地路由使用对端端口标识和配置的服务等级。
  qpa.ah_attr.dlid = peer_cm_meta.lid;
  qpa.ah_attr.sl = cct->_conf->ms_async_rdma_sl;
  qpa.ah_attr.src_path_bits = 0;
  // 出口使用初始化时实际选中的物理端口。
  qpa.ah_attr.port_num = (uint8_t)(ib_physical_port);

  ldout(cct, 20) << __func__ << " Choosing gid_index " << (int)qpa.ah_attr.grh.sgid_index << ", sl " << (int)qpa.ah_attr.sl << dendl;

  // 同一次状态转换提交路径、目的队列和接收起点。
  int attr_mask = IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN | IBV_QP_MIN_RNR_TIMER | IBV_QP_MAX_DEST_RD_ATOMIC;

  // 设备拒绝这些参数时不能继续进入发送就绪态。
  int r = ibv_modify_qp(qp, &qpa, attr_mask);
  if (r) {
    lderr(cct) << __func__ << " failed to transition to RTR state: " << cpp_strerror(errno) << dendl;
    return -1;
  }
  ldout(cct, 20) << __func__ << " transition to RTR state successfully." << dendl;
  return 0;
}

// 普通路径创建队列对后先指定端口及对应类型需要的权限。
int Infiniband::QueuePair::modify_qp_to_init(void)
{
  // move from RESET to INIT state
  ibv_qp_attr qpa;
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(&qpa, 0, sizeof(qpa));
  qpa.qp_state   = IBV_QPS_INIT;
  // 选用分区键表首项，并绑定已选物理端口。
  qpa.pkey_index = 0;
  qpa.port_num   = (uint8_t)(ib_physical_port);
  // 权限与数据报键先备好，实际生效字段由类型掩码决定。
  qpa.qp_access_flags = IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_LOCAL_WRITE;
  qpa.qkey       = q_key;

  // 所有支持的类型都要提交状态和端口。
  int mask = IBV_QP_STATE | IBV_QP_PORT;
  switch (type) {
    // 消息连接使用可靠连接类型，附加访问权限和分区键索引。
    case IBV_QPT_RC:
      mask |= IBV_QP_ACCESS_FLAGS;
      mask |= IBV_QP_PKEY_INDEX;
      break;
    // 无连接数据报需要队列键及分区键索引。
    case IBV_QPT_UD:
      mask |= IBV_QP_QKEY;
      mask |= IBV_QP_PKEY_INDEX;
      break;
    // 原始报文只使用公共字段。
    case IBV_QPT_RAW_PACKET:
      break;
    // 未支持的类型没有可用的初始化掩码。
    default:
      ceph_abort();
  }

  // 修改失败交由创建路径释放已分配的硬件句柄。
  if (ibv_modify_qp(qp, &qpa, mask)) {
    lderr(cct) << __func__ << " failed to switch to INIT state Queue Pair, qp number: " << qp->qp_num
               << " Error: " << cpp_strerror(errno) << dendl;
    return -1;
  }
  ldout(cct, 20) << __func__ << " successfully switch to INIT state Queue Pair, qp number: " << qp->qp_num << dendl;
  return 0;
}

// 绑定完成队列并按普通或连接管理器路径创建队列对。
int Infiniband::QueuePair::init()
{
  ldout(cct, 20) << __func__ << " started." << dendl;
  ibv_qp_init_attr qpia;
  // FIPS zeroization audit 20191115: this memset is not security related.
  // 先清零未使用的属性，再指定收发队列及容量。
  memset(&qpia, 0, sizeof(qpia));
  // 收发使用不同的完成队列，调度器分别轮询。
  qpia.send_cq = txcq->get_cq();
  qpia.recv_cq = rxcq->get_cq();
  // 共享接收队列已有容量设置，无需再申请专属接收深度。
  if (srq) {
    qpia.srq = srq;                      // use the same shared receive queue
  } else {
    // 独立接收队列按请求数设限，每条请求只用一个数据段。
    qpia.cap.max_recv_wr = max_recv_wr;
    qpia.cap.max_recv_sge = 1;
  }
  // 发送深度已包含用于关闭排空的额外位置。
  qpia.cap.max_send_wr  = max_send_wr; // max outstanding send requests
  qpia.cap.max_send_sge = 1;           // max send scatter-gather elements
  qpia.cap.max_inline_data = MAX_INLINE_DATA;          // max bytes of immediate data on send q
  qpia.qp_type = type;                 // RC, UC, UD, or XRC
  // 由每个发送请求显式要求完成通知。
  qpia.sq_sig_all = 0;                 // only generate CQEs on requested WQEs

  // 普通路径需要自行创建并推进到初始状态。
  if (!cct->_conf->ms_async_rdma_cm) {
    // 在与注册内存相同的保护域内建立队列对。
    qp = ibv_create_qp(pd, &qpia);
    // 创建失败时返回给工厂，由工厂释放包装对象。
    if (qp == NULL) {
      lderr(cct) << __func__ << " failed to create queue pair" << cpp_strerror(errno) << dendl;
      if (errno == ENOMEM) {
        lderr(cct) << __func__ << " try reducing ms_async_rdma_receive_queue_length, "
                                  " ms_async_rdma_send_buffers or"
                                  " ms_async_rdma_buffer_size" << dendl;
      }
      return -1;
    }
    // 初始状态设置失败时销毁句柄，但未将成员指针清空。
    if (modify_qp_to_init() != 0) {
      ibv_destroy_qp(qp);
      return -1;
    }
  } else {
    // 连接管理器选择的设备必须与已有保护域一致。
    ceph_assert(cm_id->verbs == pd->context);
    // 将新队列对绑定到连接标识，后续状态由连接管理器推进。
    if (rdma_create_qp(cm_id, pd, &qpia)) {
      lderr(cct) << __func__ << " failed to create queue pair with rdmacm library"
                 << cpp_strerror(errno) << dendl;
      return -1;
    }
    // 获取连接标识持有的句柄，供公共收发路径使用。
    qp = cm_id->qp;
  }
  ldout(cct, 20) << __func__ << " successfully create queue pair: "
                 << "qp=" << qp << dendl;
  // 填入本端实际队列号、起始序号及端口地址。
  local_cm_meta.local_qpn = get_local_qp_number();
  local_cm_meta.psn = get_initial_psn();
  local_cm_meta.lid = infiniband.get_lid();
  // 对端队列号暂时未知，普通握手用零标识首次请求。
  local_cm_meta.peer_qpn = 0;
  local_cm_meta.gid = infiniband.get_gid();
  // 共享队列已在设备初始化时预投递，独立队列需要逐连接填充。
  if (!srq) {
    // 请求填满接收队列，返回值为实际投递条数。
    int rq_wrs = infiniband.post_chunks_to_rq(max_recv_wr, this);
    // 允许部分填充，连一条接收请求也没有才判定初始化失败。
    if (rq_wrs  == 0) {
      lderr(cct) << __func__ << " intialize no SRQ Queue Pair, qp number: " << qp->qp_num
                 << " fatal error: can't post SQ WR " << dendl;
      return -1;
    }
    ldout(cct, 20) << __func__ << " initialize no SRQ Queue Pair, qp number: "
                   << qp->qp_num << " post SQ WR " << rq_wrs << dendl;
  }
  return 0;
}

// 将握手文本中的三十二个十六进制字符还原为全局地址。
void Infiniband::QueuePair::wire_gid_to_gid(const char *wgid, ib_cm_meta_t* cm_meta_data)
{
  char tmp[9];
  uint32_t v32;
  int i;

  // 每轮截取八个字符，末尾补零以限制本次解析范围。
  for (tmp[8] = 0, i = 0; i < 4; ++i) {
    memcpy(tmp, wgid + i * 8, 8);
    sscanf(tmp, "%x", &v32);
    // 将解析出的三十二位整数转换后写入对应四字节位置。
    *(uint32_t *)(&cm_meta_data->gid.raw[i * 4]) = ntohl(v32);
  }
}

// 把全局地址逐段编码为固定宽度文本供 TCP 交换。
void Infiniband::QueuePair::gid_to_wire_gid(const ib_cm_meta_t& cm_meta_data, char wgid[])
{
  // 四段各占八个字符，后一段覆盖前一段的字符串结束符。
  for (int i = 0; i < 4; ++i)
    sprintf(&wgid[i * 8], "%08x", htonl(*(uint32_t *)(cm_meta_data.gid.raw + i * 4)));
}

/*
 * return value
 *   1: means no valid buffer read
 *   0: means got enough buffer
 * < 0: means error
 */
// 实际返回完整记录的正字节数、断开时的零或负错误码。
int Infiniband::QueuePair::recv_cm_meta(CephContext *cct, int socket_fd)
{
  char msg[TCP_MSG_LEN];
  char gid[33];
  // 一次读取整条握手记录，未维护跨次读取的拼接缓冲区。
  ssize_t r = ::read(socket_fd, &msg, sizeof(msg));
  // Drop incoming qpt
  if (cct->_conf->ms_inject_socket_failures && socket_fd >= 0) {
    if (rand() % cct->_conf->ms_inject_socket_failures == 0) {
      ldout(cct, 0) << __func__ << " injecting socket failure" << dendl;
      return -EINVAL;
    }
  }
  // 读取失败时保留负错误码，调用者只对暂不可读继续等待。
  if (r < 0) {
    r = -errno;
    lderr(cct) << __func__ << " got error " << r << ": "
               << cpp_strerror(r) << dendl;
  // 对端关闭保持零返回，调用者将其作为握手失败处理。
  } else if (r == 0) { // valid disconnect message of length 0
    ldout(cct, 10) << __func__ << " got disconnect message " << dendl;
  // 正数短读被判为无效记录，下一轮不会续读剩余部分。
  } else if ((size_t)r != sizeof(msg)) { // invalid message
    ldout(cct, 1) << __func__ << " got bad length (" << r << ") " << dendl;
    r = -EINVAL;
  } else { // valid message
    // 长度符合后按发送端视角解析队列号，此处未检查转换项数。
    sscanf(msg, "%hx:%x:%x:%x:%s", &(peer_cm_meta.lid), &(peer_cm_meta.local_qpn), &(peer_cm_meta.psn), &(peer_cm_meta.peer_qpn), gid);
    // 将文本地址转换为可写入路由属性的二进制全局标识。
    wire_gid_to_gid(gid, &peer_cm_meta);
    ldout(cct, 5) << __func__ << " recevd: " << peer_cm_meta.lid << ", " << peer_cm_meta.local_qpn
                  << ", " << peer_cm_meta.psn << ", " << peer_cm_meta.peer_qpn << ", " << gid << dendl;
  }
  // 返回读取结果本身，完整记录不会改写为零。
  return r;
}

// 将本端队列信息连同当前已知的对端队列号写入控制连接。
int Infiniband::QueuePair::send_cm_meta(CephContext *cct, int socket_fd)
{
  int retry = 0;
  ssize_t r;

  char msg[TCP_MSG_LEN];
  char gid[33];
retry:
  // 先把二进制全局地址编码到可容纳结束符的字符数组。
  gid_to_wire_gid(local_cm_meta, gid);
  // 固定字段顺序与接收端的格式串配对。
  sprintf(msg, "%04x:%08x:%08x:%08x:%s", local_cm_meta.lid, local_cm_meta.local_qpn, local_cm_meta.psn, local_cm_meta.peer_qpn, gid);
  ldout(cct, 10) << __func__ << " sending: " << local_cm_meta.lid << ", " << local_cm_meta.local_qpn
                 << ", " << local_cm_meta.psn << ", " << local_cm_meta.peer_qpn << ", "  << gid  << dendl;
  // 整条记录连同末尾空字符一起写出。
  r = ::write(socket_fd, msg, sizeof(msg));
  // Drop incoming qpt
  if (cct->_conf->ms_inject_socket_failures && socket_fd >= 0) {
    if (rand() % cct->_conf->ms_inject_socket_failures == 0) {
      ldout(cct, 0) << __func__ << " injecting socket failure" << dendl;
      return -EINVAL;
    }
  }

  // 只有写满才走正常成功分支。
  if ((size_t)r != sizeof(msg)) {
    // FIXME need to handle EAGAIN instead of retry
    // 负返回且被中断或暂不可写时最多额外尝试三次。
    if (r < 0 && (errno == EINTR || errno == EAGAIN) && retry < 3) {
      retry++;
      goto retry;
    }
    // 正数短写不续传，下面也沿用当前错误号返回。
    if (r < 0)
      lderr(cct) << __func__ << " send returned error " << errno << ": "
                 << cpp_strerror(errno) << dendl;
    else
      lderr(cct) << __func__ << " send got bad length (" << r << ") " << cpp_strerror(errno) << dendl;
    return -errno;
  }
  return 0;
}

/**
 * Switch QP to ERROR state and then post a beacon to be able to drain all
 * WCEs and then safely destroy QP. See RDMADispatcher::handle_tx_event()
 * for details.
 *
 * \return
 *      -errno if the QueuePair can't switch to ERROR
 *      0 for success.
 */
// 启动队列对退役流程，真正删除由完成调度器安排。
int Infiniband::QueuePair::to_dead()
{
  // 已成功投递排空标记时不再重复提交。
  if (dead)
    return 0;

  // 切换失败返回负一，调度器改为直接加入待销毁列表。
  if (modify_qp_to_error()) {
    return -1;
  }
  ldout(cct, 20) << __func__ << " force trigger error state Queue Pair, qp number: " << local_cm_meta.local_qpn
                 << " bound remote QueuePair, qp number: " << local_cm_meta.peer_qpn << dendl;

  struct ibv_send_wr *bad_wr = nullptr, beacon;
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(&beacon, 0, sizeof(beacon));
  // 调度器按固定编号识别标记，待收发完成队列都空闲后再删除队列对。
  beacon.wr_id = BEACON_WRID;
  beacon.opcode = IBV_WR_SEND;
  // 请求完成记录，即使队列已处于错误态也需要观察清退结果。
  beacon.send_flags = IBV_SEND_SIGNALED;
  // 标记投递失败时不置退役标志，调用者另行安排销毁。
  if (ibv_post_send(qp, &beacon, &bad_wr)) {
    lderr(cct) << __func__ << " failed to send a beacon: " << cpp_strerror(errno) << dendl;
    return -errno;
  }
  ldout(cct, 20) << __func__ << " trigger error state Queue Pair, qp number: " << local_cm_meta.local_qpn << " Beacon sent " << dendl;
  // 这里只表示已启动清退，还不能据此立即释放队列对。
  dead = true;

  return 0;
}

int Infiniband::QueuePair::get_remote_qp_number(uint32_t *rqp) const
{
  ibv_qp_attr qpa;
  ibv_qp_init_attr qpia;

  int r = ibv_query_qp(qp, &qpa, IBV_QP_DEST_QPN, &qpia);
  if (r) {
    lderr(cct) << __func__ << " failed to query qp: "
      << cpp_strerror(errno) << dendl;
    return -1;
  }

  if (rqp)
    *rqp = qpa.dest_qp_num;
  return 0;
}

/**
 * Get the remote infiniband address for this QueuePair, as set in #plumb().
 * LIDs are "local IDs" in infiniband terminology. They are short, locally
 * routable addresses.
 */
int Infiniband::QueuePair::get_remote_lid(uint16_t *lid) const
{
  ibv_qp_attr qpa;
  ibv_qp_init_attr qpia;

  int r = ibv_query_qp(qp, &qpa, IBV_QP_AV, &qpia);
  if (r) {
    lderr(cct) << __func__ << " failed to query qp: "
      << cpp_strerror(errno) << dendl;
    return -1;
  }

  if (lid)
    *lid = qpa.ah_attr.dlid;
  return 0;
}

/**
 * Get the state of a QueuePair.
 */
int Infiniband::QueuePair::get_state() const
{
  ibv_qp_attr qpa;
  ibv_qp_init_attr qpia;

  int r = ibv_query_qp(qp, &qpa, IBV_QP_STATE, &qpia);
  if (r) {
    lderr(cct) << __func__ << " failed to get state: "
      << cpp_strerror(errno) << dendl;
    return -1;
  }
  return qpa.qp_state;
}

// 初始没有绑定完成队列，也没有待确认的通道事件。
Infiniband::CompletionChannel::CompletionChannel(CephContext *c, Infiniband &ib)
  : cct(c), infiniband(ib), channel(NULL), cq(NULL), cq_events_that_need_ack(0)
{
}

// 关联的完成队列释放后再销毁事件通道。
Infiniband::CompletionChannel::~CompletionChannel()
{
  // 创建通道前失败时没有设备资源可销毁。
  if (channel) {
    int r = ibv_destroy_comp_channel(channel);
    if (r < 0)
      lderr(cct) << __func__ << " failed to destroy cc: " << cpp_strerror(errno) << dendl;
    // 销毁失败触发断言，不能带着仍被使用的通道退出。
    ceph_assert(r == 0);
  }
}

// 为完成队列创建可供调度器等待的非阻塞事件通道。
int Infiniband::CompletionChannel::init()
{
  ldout(cct, 20) << __func__ << " started." << dendl;
  // 通道与后续完成队列必须来自同一设备上下文。
  channel = ibv_create_comp_channel(infiniband.device->ctxt);
  // 创建失败让工厂返回空指针。
  if (!channel) {
    lderr(cct) << __func__ << " failed to create receive completion channel: "
                          << cpp_strerror(errno) << dendl;
    return -1;
  }
  // 设为非阻塞，使调度器能一直取到当前事件耗尽为止。
  int rc = ceph::NetHandler(cct).set_nonblock(channel->fd);
  // 设置失败时就地销毁通道，此处未清空成员指针。
  if (rc < 0) {
    ibv_destroy_comp_channel(channel);
    return -1;
  }
  return 0;
}

// 停止轮询时批量确认尚未达到阈值的本地队列事件。
void Infiniband::CompletionChannel::ack_events()
{
  // 确认的是通知事件数，与消息协议的应答无关。
  ibv_ack_cq_events(cq, cq_events_that_need_ack);
  cq_events_that_need_ack = 0;
}

// 尝试从通道取一次通知，具体工作结果仍需轮询完成队列。
bool Infiniband::CompletionChannel::get_cq_event()
{
  ibv_cq *cq = NULL;
  void *ev_ctx;
  // 读取失败不增加待确认计数，暂时无事件和中断都返回假。
  if (ibv_get_cq_event(channel, &cq, &ev_ctx)) {
    if (errno != EAGAIN && errno != EINTR)
      lderr(cct) << __func__ << " failed to retrieve CQ event: "
                 << cpp_strerror(errno) << dendl;
    return false;
  }

  /* accumulate number of cq events that need to
   *    * be acked, and periodically ack them
   *       */
  // 每取得一次通知计一次，达到阈值才批量确认。
  if (++cq_events_that_need_ack == MAX_ACK_EVENT) {
    ldout(cct, 20) << __func__ << " ack aq events." << dendl;
    // 此处使用本次事件返回的完成队列，确认后重新计数。
    ibv_ack_cq_events(cq, MAX_ACK_EVENT);
    cq_events_that_need_ack = 0;
  }

  return true;
}


// 销毁已经停止使用的完成队列，通道由调度器另行释放。
Infiniband::CompletionQueue::~CompletionQueue()
{
  // 初始化失败且已清空句柄时跳过销毁。
  if (cq) {
    int r = ibv_destroy_cq(cq);
    if (r < 0)
      lderr(cct) << __func__ << " failed to destroy cq: " << cpp_strerror(errno) << dendl;
    ceph_assert(r == 0);
  }
}

// 将完成队列与通知通道绑定，并首次请求事件通知。
int Infiniband::CompletionQueue::init()
{
  // 以条目为单位申请队列，将当前对象作为事件上下文。
  cq = ibv_create_cq(infiniband.device->ctxt, queue_depth, this, channel->get_channel(), 0);
  // 创建失败时尚无需要撤销的通知。
  if (!cq) {
    lderr(cct) << __func__ << " failed to create receive completion queue: "
      << cpp_strerror(errno) << dendl;
    return -1;
  }

  // 请求下一次完成通知，不限定为对端特别请求的事件。
  if (ibv_req_notify_cq(cq, 0)) {
    lderr(cct) << __func__ << " ibv_req_notify_cq failed: " << cpp_strerror(errno) << dendl;
    // 通知申请失败则销毁队列并清空句柄，防止析构再次销毁。
    ibv_destroy_cq(cq);
    cq = nullptr;
    return -1;
  }

  // 保存反向关联，停机时通道可确认不足一批的剩余事件。
  channel->bind_cq(cq);
  ldout(cct, 20) << __func__ << " successfully create cq=" << cq << dendl;
  return 0;
}

// 调度器准备转入等待时重新申请一次性完成通知。
int Infiniband::CompletionQueue::rearm_notify(bool solicite_only)
{
  ldout(cct, 20) << __func__ << " started." << dendl;
  // 此实现固定传零，形参不会限制通知种类。
  int r = ibv_req_notify_cq(cq, 0);
  if (r < 0)
    lderr(cct) << __func__ << " failed to notify cq: " << cpp_strerror(errno) << dendl;
  return r;
}

// 批量取出完成记录，零表示目前没有可消费条目。
int Infiniband::CompletionQueue::poll_cq(int num_entries, ibv_wc *ret_wc_array) {
  // 最多填入调用方提供的条目数，正值是实际填入数。
  int r = ibv_poll_cq(cq, num_entries, ret_wc_array);
  // 轮询错误统一转换成负一，与空队列区分。
  if (r < 0) {
    lderr(cct) << __func__ << " poll_completion_queue occur met error: "
      << cpp_strerror(errno) << dendl;
    return -1;
  }
  return r;
}


// 在选定设备上创建供队列对与注册内存共用的保护域。
Infiniband::ProtectionDomain::ProtectionDomain(CephContext *cct, Device *device)
  : pd(ibv_alloc_pd(device->ctxt))
{
  // 缺少保护域无法继续注册缓冲区，初始化直接中止。
  if (pd == NULL) {
    lderr(cct) << __func__ << " failed to allocate infiniband protection domain: " << cpp_strerror(errno) << dendl;
    ceph_abort();
  }
}

// 在队列和内存注册解除后释放保护域。
Infiniband::ProtectionDomain::~ProtectionDomain()
{
  ibv_dealloc_pd(pd);
}


// 每块描述一段注册内存，读写位置和边界都以字节计。
Infiniband::MemoryManager::Chunk::Chunk(ibv_mr* m, uint32_t bytes, char* buffer,
    uint32_t offset, uint32_t bound, uint32_t lkey, QueuePair* qp)
  : mr(m), qp(qp), lkey(lkey), bytes(bytes), offset(offset), bound(bound), buffer(buffer)
{
}

// 块本身不解除注册，整片内存由所属池统一释放。
Infiniband::MemoryManager::Chunk::~Chunk()
{
}

// 返回接收已读量或发送已写量，取决于当前用途。
uint32_t Infiniband::MemoryManager::Chunk::get_offset()
{
  return offset;
}

// 用有效终点减去游标，得到当前区间剩余字节数。
uint32_t Infiniband::MemoryManager::Chunk::get_size() const
{
  return bound - offset;
}

// 以本次接收完成的实际长度重新开放可读区间。
void Infiniband::MemoryManager::Chunk::prepare_read(uint32_t b)
{
  // 即使复用旧块也要从头开始读取。
  offset = 0;
  bound = b;
}

// 返回有效区间的尾后偏移，接收时可能小于容量。
uint32_t Infiniband::MemoryManager::Chunk::get_bound()
{
  return bound;
}

// 从上次停下的位置继续读取，返回本次实际复制量。
uint32_t Infiniband::MemoryManager::Chunk::read(char* buf, uint32_t len)
{
  // 只允许读取有效载荷中还未消费的部分。
  uint32_t left = get_size();
  // 在目标剩余空间与块内剩余字节之间取较小值。
  uint32_t read_len = left <= len ? left : len;
  memcpy(buf, buffer + offset, read_len);
  // 仅推进实际复制的长度，保留未读后缀。
  offset += read_len;
  return read_len;
}

// 向发送块尾部追加数据，源段装不下时交给调用者换块。
uint32_t Infiniband::MemoryManager::Chunk::write(char* buf, uint32_t len)
{
  // 写入上限由物理容量扣除已写偏移决定。
  uint32_t write_len = (bytes - offset) <= len ? (bytes - offset) : len;
  memcpy(buffer + offset, buf, write_len);
  // 更新后的偏移会直接作为发送数据段的长度。
  offset += write_len;
  return write_len;
}

// 发送游标到达容量上限时必须切换到下一块。
bool Infiniband::MemoryManager::Chunk::full()
{
  return offset == bytes;
}

// 归还接收块前撤销旧数据的可读范围。
void Infiniband::MemoryManager::Chunk::reset_read_chunk()
{
  offset = 0;
  bound = 0;
}

// 发送完成后恢复整块可写区间，不需要清零载荷。
void Infiniband::MemoryManager::Chunk::reset_write_chunk()
{
  offset = 0;
  bound = bytes;
}

// 记录发送块的统一字节容量，内存由填充阶段一次分配。
Infiniband::MemoryManager::Cluster::Cluster(MemoryManager& m, uint32_t s)
  : manager(m), buffer_size(s)
{
}

// 所有发送块共享一次注册，析构时也只注销一次。
Infiniband::MemoryManager::Cluster::~Cluster()
{
  // 借首块取得整片注册句柄，要求池已成功填充且非空。
  int r = ibv_dereg_mr(chunk_base->mr);
  ceph_assert(r == 0);
  const auto chunk_end = chunk_base + num_chunk;
  // 与原地构造配对，逐个结束描述符对象的生命周期。
  for (auto chunk = chunk_base; chunk != chunk_end; chunk++) {
    chunk->~Chunk();
  }

  // 描述符使用普通堆，载荷则按管理器选择的分配方式释放。
  ::free(chunk_base);
  manager.free(base);
}

// 将一段连续的注册内存等分成固定容量的发送块。
int Infiniband::MemoryManager::Cluster::fill(uint32_t num)
{
  // 只允许首次填充，已有地址不能被新分配覆盖。
  ceph_assert(!base);
  num_chunk = num;
  // 总载荷字节数等于每块容量乘以块数。
  uint32_t bytes = buffer_size * num;

  // 记录数据区的半开地址范围，供直接发送时判定归属。
  base = (char*)manager.malloc(bytes);
  end = base + bytes;
  ceph_assert(base);
  // 描述符单独连续分配，索引与载荷分块一一对应。
  chunk_base = static_cast<Chunk*>(::malloc(sizeof(Chunk) * num));
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(static_cast<void*>(chunk_base), 0, sizeof(Chunk) * num);
  // 预留全部指针槽位，回收时最多恢复到这个数量。
  free_chunks.reserve(num);
  // 整片载荷只向设备注册一次，各块共用本地键。
  ibv_mr* m = ibv_reg_mr(manager.pd->pd, base, bytes, IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_LOCAL_WRITE);
  ceph_assert(m);
  Chunk* chunk = chunk_base;
  // 按单块容量递增字节偏移，每次构造一个描述符。
  for (uint32_t offset = 0; offset < bytes; offset += buffer_size){
    // 发送块从零偏移开始，初始上界为整块容量。
    new(chunk) Chunk(m, buffer_size, base + offset, 0, buffer_size, m->lkey);
    // 初始化完成即可加入待分配列表。
    free_chunks.push_back(chunk);
    chunk++;
  }
  return 0;
}

// 把完成队列已交回的发送块批量放回池中。
void Infiniband::MemoryManager::Cluster::take_back(std::vector<Chunk*> &ck)
{
  // 与工作线程领块共用一把锁，复位完成后才允许再次取走。
  std::lock_guard l{lock};
  // 逐块清除上次发送的写入位置。
  for (auto c : ck) {
    c->reset_write_chunk();
    free_chunks.push_back(c);
  }
}

// 按字节需求领取发送块，返回实际领取块数，允许部分满足。
int Infiniband::MemoryManager::Cluster::get_buffers(std::vector<Chunk*> &chunks, size_t block_size)
{
  // 将检查库存和取出块放在同一临界区，避免多个工作线程重复领块。
  std::lock_guard l{lock};
  // 按块容量向上取整，末尾不足一块也需要独占一块。
  uint32_t chunk_buffer_number = (block_size + buffer_size - 1) / buffer_size;
  // 库存不足时只领取当前空闲部分，剩余需求交由连接重试。
  chunk_buffer_number = free_chunks.size() < chunk_buffer_number ? free_chunks.size(): chunk_buffer_number;
  uint32_t r = 0;

  // 每轮从空闲表尾部移走一块并追加到调用者已有的向量。
  for (r = 0; r < chunk_buffer_number; ++r) {
    chunks.push_back(free_chunks.back());
    free_chunks.pop_back();
  }
  return r;
}

// 按接收池已分配总块数判断能否再注册一批内存。
bool Infiniband::MemoryManager::MemPoolContext::can_alloc(unsigned nbufs)
{
  /* unlimited */
  // 配置非正时不按接收缓冲区数量限制扩容。
  if (manager->cct->_conf->ms_async_rdma_receive_buffers <= 0)
    return true;

  // 正上限覆盖池中空闲及已借出的块，超限时整批申请被拒绝。
  if (n_bufs_allocated + nbufs > (unsigned)manager->cct->_conf->ms_async_rdma_receive_buffers) {
    lderr(manager->cct) << __func__ << " WARNING: OUT OF RX BUFFERS: allocated: " <<
        n_bufs_allocated << " requested: " << nbufs <<
        " limit: " << manager->cct->_conf->ms_async_rdma_receive_buffers << dendl;
    return false;
  }

  return true;
}

// 调度器启动时接入统计对象，补录此前已经分配的接收块。
void Infiniband::MemoryManager::MemPoolContext::set_stat_logger(PerfCounters *logger) {
  perf_logger = logger;
  if (perf_logger != nullptr)
    perf_logger->set(l_msgr_rdma_rx_bufs_total, n_bufs_allocated);
}

// 按整片注册内存的增减更新池容量，借还单块不改变该数。
void Infiniband::MemoryManager::MemPoolContext::update_stats(int nbufs)
{
  // 即使统计对象尚未安装，容量限制也依赖这个计数。
  n_bufs_allocated += nbufs;

  // 早期预投递可能发生在调度器设置统计对象之前。
  if (!perf_logger)
    return;

  // 正值表示新增注册块，负值按绝对量扣减。
  if (nbufs > 0) {
    perf_logger->inc(l_msgr_rdma_rx_bufs_total, nbufs);
  } else {
    perf_logger->dec(l_msgr_rdma_rx_bufs_total, -nbufs);
  }
}

// 空闲链耗尽时为底层扩容临时绑定当前接收池的上下文。
void *Infiniband::MemoryManager::mem_pool::slow_malloc()
{
  // this will trigger pool expansion via PoolAllocator::malloc()
  // 外层持有本池锁，扩容期间再串行访问分配器共享的上下文。
  return PoolAllocator::with_context(ctx, [this] {
    return boost::pool<PoolAllocator>::malloc();
  });
}

// 各个池共用的静态分配入口通过此指针找到本次申请的归属。
Infiniband::MemoryManager::MemPoolContext*
Infiniband::MemoryManager::PoolAllocator::g_ctx = nullptr;

// lock is taken by mem_pool::slow_malloc()
// 进程内的池共用此锁，防止另一个池覆盖正在使用的上下文。
ceph::mutex& Infiniband::MemoryManager::PoolAllocator::get_lock()
{
  static ceph::mutex lock = ceph::make_mutex("pool-alloc-lock");
  return lock;
}

// 为接收池分配整片内存，注册载荷所在区间并构造块描述符。
char *Infiniband::MemoryManager::PoolAllocator::malloc(const size_type block_size)
{
  // 只有经带上下文的扩容入口调用时才能确定分配所属的池。
  ceph_assert(g_ctx);
  MemoryManager *manager = g_ctx->manager;
  CephContext *cct = manager->cct;
  // 接收块的描述符与数据区相邻，步长必须同时包含两者。
  size_t chunk_buffer_size = sizeof(Chunk) + cct->_conf->ms_async_rdma_buffer_size;
  // 只统计整片中能放下的完整块数。
  size_t chunk_buffer_number = block_size / chunk_buffer_size;

  // 先检查池总量，超限时不申请底层内存。
  if (!g_ctx->can_alloc(chunk_buffer_number))
    return NULL;

  // 在交给池的地址之前另留管理头，供整片释放时反查。
  mem_info *minfo= static_cast<mem_info *>(manager->malloc(block_size + sizeof(mem_info)));
  // 底层申请失败时尚未注册，也无需回滚容量。
  if (!minfo) {
    lderr(cct) << __func__ << " failed to allocate " << chunk_buffer_number << " buffers "
      " Its block size is : " << block_size + sizeof(mem_info) << dendl;
    return NULL;
  }

  // 注册从首块开始的区间，管理头留在注册范围外。
  minfo->mr = ibv_reg_mr(manager->pd->pd, minfo->chunks, block_size, IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_LOCAL_WRITE);
  // 注册失败只需释放刚申请的内存，不计入池容量。
  if (minfo->mr == NULL) {
    lderr(cct) << __func__ << " failed to do rdma memory registration " << block_size << " bytes. "
      " relase allocated memory now." << dendl;
    manager->free(minfo);
    return NULL;
  }

  // 记录整片的块数和所属池，释放时不依赖当时的全局上下文。
  minfo->nbufs = chunk_buffer_number;
  // save this chunk context
  minfo->ctx   = g_ctx;

  // note that the memory can be allocated before perf logger is set
  // 注册成功后才把本批加入容量统计。
  g_ctx->update_stats(chunk_buffer_number);

  /* initialize chunks */
  Chunk *chunk = minfo->chunks;
  // 逐块原地构造，初始可读长度为零。
  for (unsigned i = 0; i < chunk_buffer_number; i++) {
    // 数据紧随描述符，所有块复用整片注册所得的本地键。
    new(chunk) Chunk(minfo->mr, cct->_conf->ms_async_rdma_buffer_size, chunk->data, 0, 0, minfo->mr->lkey);
    // 按包含载荷的字节步长前进，不能只跳过一个描述符。
    chunk = reinterpret_cast<Chunk *>(reinterpret_cast<char *>(chunk) + chunk_buffer_size);
  }

  // 返回第一块地址，隐藏前面的管理头。
  return reinterpret_cast<char *>(minfo->chunks);
}


// 释放整片接收池内存时通过管理头找回原注册与记账信息。
void Infiniband::MemoryManager::PoolAllocator::free(char * const block)
{
  mem_info *m;
  // 与扩容串行，避免同时改动池容量和注册资源。
  std::lock_guard l{get_lock()};
    
  Chunk *mem_info_chunk = reinterpret_cast<Chunk *>(block);
  // 按成员偏移从首块地址回退到分配起点。
  m = reinterpret_cast<mem_info *>(reinterpret_cast<char *>(mem_info_chunk) - offsetof(mem_info, chunks));
  // 按整片扣除块数，再解除注册并交回原管理器。
  m->ctx->update_stats(-m->nbufs);
  ibv_dereg_mr(m->mr);
  m->ctx->manager->free(m);
}

// 接收池首次扩容以两倍接收队列配置为目标，正数总量限制可将其截小。
Infiniband::MemoryManager::MemoryManager(CephContext *c, Device *d, ProtectionDomain *p)
  : cct(c), device(d), pd(p),
    rxbuf_pool_ctx(this),
    // 池元素包含描述符和载荷，单次扩容上限由设备最大注册字节数折算。
    rxbuf_pool(&rxbuf_pool_ctx, sizeof(Chunk) + c->_conf->ms_async_rdma_buffer_size,
               c->_conf->ms_async_rdma_receive_buffers > 0 ?
                  // if possible make initial pool size 2 * receive_queue_len
                  // that way there will be no pool expansion upon receive of the
                  // first packet.
                  (c->_conf->ms_async_rdma_receive_buffers < 2 * c->_conf->ms_async_rdma_receive_queue_len ?
                   c->_conf->ms_async_rdma_receive_buffers :  2 * c->_conf->ms_async_rdma_receive_queue_len) :
                  // rx pool is infinite, we can set any initial size that we want
                   2 * c->_conf->ms_async_rdma_receive_queue_len,
                   device->device_attr.max_mr_size / (sizeof(Chunk) + cct->_conf->ms_async_rdma_buffer_size))
{
}

// 显式释放独立创建的发送池，接收池随成员析构。
Infiniband::MemoryManager::~MemoryManager()
{
  // 未创建发送池时跳过释放。
  if (send)
    delete send;
}

// 优先申请大页映射，在额外的前置页保存实际分配方式。
void* Infiniband::MemoryManager::huge_pages_malloc(size_t size)
{
  // 载荷向上对齐到两兆字节，再留同样大小的前缀。
  size_t real_size = ALIGN_TO_PAGE_2MB(size) + HUGE_PAGE_SIZE_2MB;
  // 尝试预先填充匿名大页映射，供后续设备注册。
  char *ptr = (char *)mmap(NULL, real_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_POPULATE | MAP_HUGETLB, -1, 0);
  // 映射失败时改用同样大小的堆分配，保持返回偏移一致。
  if (ptr == MAP_FAILED) {
    ptr = (char *)std::malloc(real_size);
    // 两种方式都失败才向调用者返回空指针。
    if (ptr == NULL) return NULL;
    // 用零长度标识普通堆分配，释放时不能执行解除映射。
    real_size = 0;
  }
  // 在真实起点写入标记，对调用者只暴露后面的数据区。
  *((size_t *)ptr) = real_size;
  return ptr + HUGE_PAGE_SIZE_2MB;
}

// 从前置页还原分配地址和应使用的释放方式。
void Infiniband::MemoryManager::huge_pages_free(void *ptr)
{
  // 空指针没有可供回退的分配头。
  if (ptr == NULL) return;
  // 退回一个预留页才能读到原映射长度。
  void *real_ptr = (char *)ptr - HUGE_PAGE_SIZE_2MB;
  size_t real_size = *((size_t *)real_ptr);
  // 非零映射长度必须是整页的倍数，堆分配的零标记也满足检查。
  ceph_assert(real_size % HUGE_PAGE_SIZE_2MB == 0);
  // 非零时解除整段映射，零时释放回退得到的堆起点。
  if (real_size != 0)
    munmap(real_ptr, real_size);
  else
    std::free(real_ptr);
}


// 发送与接收池共用按配置选择的底层分配方式。
void* Infiniband::MemoryManager::malloc(size_t size)
{
  // 启用大页时即便回退到堆分配也会带有前置页。
  if (cct->_conf->ms_async_rdma_enable_hugepage)
    return huge_pages_malloc(size);
  else
    return std::malloc(size);
}

// 按分配时的配置解释指针，普通堆地址不能按大页布局回退。
void Infiniband::MemoryManager::free(void *ptr)
{
  // 大页入口自行区分真实映射和带前缀的堆内存。
  if (cct->_conf->ms_async_rdma_enable_hugepage)
    huge_pages_free(ptr);
  else
    std::free(ptr);
}

// 在设备和保护域准备好后一次建齐发送池。
void Infiniband::MemoryManager::create_tx_pool(uint32_t size, uint32_t tx_num)
{
  ceph_assert(device);
  ceph_assert(pd);

  // 先设定单块容量，再按发送队列深度分配并注册。
  send = new Cluster(*this, size);
  send->fill(tx_num);
}

// 调度器取得发送完成记录后通过此处归还一批发送块。
void Infiniband::MemoryManager::return_tx(std::vector<Chunk*> &chunks)
{
  send->take_back(chunks);
}

// 将字节需求交给发送池，向工作线程返回实际取得的块数。
int Infiniband::MemoryManager::get_send_buffers(std::vector<Chunk*> &c, size_t bytes)
{
  return send->get_buffers(c, bytes);
}

// 进程级标志表示前置检查已经执行，不代表设备资源已创建。
static std::atomic<bool> init_prereq = {false};

// 在使用注册内存前设置大页与派生进程所需的运行环境。
void Infiniband::verify_prereq(CephContext *cct) {
   int rc = 0;
   ldout(cct, 20) << __func__ << " ms_async_rdma_enable_hugepage value is: " << cct->_conf->ms_async_rdma_enable_hugepage <<  dendl;
   // 仅启用大页时才设置 libibverbs 所需的环境变量。
   if (cct->_conf->ms_async_rdma_enable_hugepage){
     rc =  setenv("RDMAV_HUGEPAGES_SAFE","1",1);
     ldout(cct, 0) << __func__ << " RDMAV_HUGEPAGES_SAFE is set as: " << getenv("RDMAV_HUGEPAGES_SAFE") <<  dendl;
     // 环境设置失败直接终止，不能假定大页保护已经启用。
     if (rc) {
       lderr(cct) << __func__ << " failed to export RDMA_HUGEPAGES_SAFE. On RDMA must be exported before using huge pages. Application aborts." << dendl;
       ceph_abort();
     }
   }

  //On RDMA MUST be called before fork
   // 在派生进程前初始化 libibverbs 对已注册内存的保护。
   rc = ibv_fork_init();
   // 初始化失败不能继续进入设备使用阶段。
   if (rc) {
      lderr(cct) << __func__ << " failed to call ibv_for_init(). On RDMA must be called before fork. Application aborts." << dendl;
      ceph_abort();
   }

   //Check ulimit
   struct rlimit limit;
   // 检查进程允许锁定的内存额度，注册大量缓冲区会受其约束。
   getrlimit(RLIMIT_MEMLOCK, &limit);
   // 软硬限制任一有限都只发出警告，此处不会调整额度。
   if (limit.rlim_cur != RLIM_INFINITY || limit.rlim_max != RLIM_INFINITY) {
      lderr(cct) << __func__ << "!!! WARNING !!! For RDMA to work properly user memlock (ulimit -l) must be big enough to allow large amount of registered memory."
				  " We recommend setting this parameter to infinity" << dendl;
   }
   // 发布前置检查完成标志，后续构造可据此跳过检查。
   init_prereq = true;
}

// 先保存设备选择条件，具体资源推迟到工作线程首次使用时创建。
Infiniband::Infiniband(CephContext *cct)
  : cct(cct),
    device_name(cct->_conf->ms_async_rdma_device_name),
    port_num( cct->_conf->ms_async_rdma_port_num)
{
  // 若尚未做过进程级检查，在此补做。
  if (!init_prereq)
    verify_prereq(cct);
  ldout(cct, 20) << __func__ << " constructing Infiniband..." << dendl;
}

// 多个工作线程共用同一组设备、保护域和缓冲池。
void Infiniband::init()
{
  // 持锁覆盖检查和全部资源创建，其他初始化调用只能在本轮结束后进入。
  std::lock_guard l{lock};

  // 已由其他监听或连接路径完成初始化时直接复用。
  if (initialized)
    return;

  // 枚举设备后标记已初始化，后续初始化调用仍受同一把锁约束。
  device_list = new DeviceList(cct);
  initialized = true;

  // 按配置名选择设备，空名称采用枚举到的第一项。
  device = device_list->get_device(device_name.c_str());
  ceph_assert(device);
  // 在所选设备上查找指定的活动物理端口。
  device->binding_port(cct, port_num);
  // 缓存实际端口号，后续队列对均从此端口发送。
  ib_physical_port = device->active_port->get_port_num();
  // 让队列对和收发内存注册使用同一个保护域。
  pd = new ProtectionDomain(cct, device);
  // 设备异步事件由调度器非阻塞读取，独立于收发完成队列。
  ceph_assert(ceph::NetHandler(cct).set_nonblock(device->ctxt->async_fd) == 0);

  // 配置决定接收请求是由所有连接共享还是逐队列对申请。
  support_srq = cct->_conf->ms_async_rdma_support_srq;
  // 启用共享模式必须有硬件支持，并采用共享队列请求上限。
  if (support_srq) {
    ceph_assert(device->device_attr.max_srq);
    rx_queue_len = device->device_attr.max_srq_wr;
  }
  else
    // 独立队列使用设备对单个队列对的请求数限制。
    rx_queue_len = device->device_attr.max_qp_wr;
  // 在硬件上限内按配置缩小接收深度，单位为工作请求条数。
  if (rx_queue_len > cct->_conf->ms_async_rdma_receive_queue_len) {
    rx_queue_len = cct->_conf->ms_async_rdma_receive_queue_len;
    ldout(cct, 1) << __func__ << " assigning: " << rx_queue_len << " receive buffers" << dendl;
  } else {
    ldout(cct, 0) << __func__ << " using the max allowed receive buffers: " << rx_queue_len << dendl;
  }

  // check for the misconfiguration
  // 若显式限制接收池总块数，至少应容纳一条队列的目标深度。
  if (cct->_conf->ms_async_rdma_receive_buffers > 0 &&
      rx_queue_len > (unsigned)cct->_conf->ms_async_rdma_receive_buffers) {
    lderr(cct) << __func__ << " rdma_receive_queue_len (" <<
                  rx_queue_len << ") > ms_async_rdma_receive_buffers(" <<
                  cct->_conf->ms_async_rdma_receive_buffers << ")." << dendl;
    ceph_abort();
  }

  // Keep extra one WR for a beacon to indicate all WCEs were consumed
  // 从硬件发送深度扣除一个排空标记位置，构造队列对时再加回。
  tx_queue_len = device->device_attr.max_qp_wr - 1;
  // 数据请求数还不能超过配置的发送块数。
  if (tx_queue_len > cct->_conf->ms_async_rdma_send_buffers) {
    tx_queue_len = cct->_conf->ms_async_rdma_send_buffers;
    ldout(cct, 1) << __func__ << " assigning: " << tx_queue_len << " send buffers"  << dendl;
  } else {
    ldout(cct, 0) << __func__ << " using the max allowed send buffers: " << tx_queue_len << dendl;
  }

  //check for the memory region size misconfiguration
  // 发送池整体注册为单个区域，按字节核对设备的单区域容量。
  if ((uint64_t)cct->_conf->ms_async_rdma_buffer_size * tx_queue_len > device->device_attr.max_mr_size) {
    lderr(cct) << __func__ << " Out of max memory region size " << dendl;
    ceph_abort();
  }

  ldout(cct, 1) << __func__ << " device allow " << device->device_attr.max_cqe
                << " completion entries" << dendl;

  // 在确定收发容量后创建内存管理器，接收块按需扩容。
  memory_manager = new MemoryManager(cct, device, pd);
  // 发送池按裁剪后的数据请求数预分配。
  memory_manager->create_tx_pool(cct->_conf->ms_async_rdma_buffer_size, tx_queue_len);

  // 共享模式只在这里集中预投递一次，独立模式由各队列对填充。
  if (support_srq) {
    // 每条接收工作请求使用一个连续数据段。
    srq = create_shared_receive_queue(rx_queue_len, MAX_SHARED_RX_SGE_COUNT);
    // 空队列对指针表示直接填充共享队列，这里没有检查实际填充数。
    post_chunks_to_rq(rx_queue_len, NULL); //add to srq
  }
}

// 按接收队列、注册内存、保护域和设备的依赖顺序拆除资源。
Infiniband::~Infiniband()
{
  // 尚未进入延迟初始化时没有设备资源需要回收。
  if (!initialized)
    return;
  // 先撤销共享队列对接收缓冲区的引用。
  if (support_srq)
    ibv_destroy_srq(srq);
  // 先解除内存注册，随后才能释放保护域及设备上下文。
  delete memory_manager;
  delete pd;
  delete device_list;
}

/**
 * Create a shared receive queue. This basically wraps the verbs call. 
 *
 * \param[in] max_wr
 *      The max number of outstanding work requests in the SRQ.
 * \param[in] max_sge
 *      The max number of scatter elements per WR.
 * \return
 *      A valid ibv_srq pointer, or NULL on error.
 */
// 用指定的请求深度和单请求数据段上限建立共享接收队列。
ibv_srq* Infiniband::create_shared_receive_queue(uint32_t max_wr, uint32_t max_sge)
{
  ibv_srq_init_attr sia;
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(&sia, 0, sizeof(sia));
  // 将共享队列关联到创建保护域的设备上下文。
  sia.srq_context = device->ctxt;
  sia.attr.max_wr = max_wr;
  sia.attr.max_sge = max_sge;
  // 直接交回设备句柄，申请失败时可能为空。
  return ibv_create_srq(pd->pd, &sia);
}

// 为工作线程按字节申请注册块，返回值按块计数。
int Infiniband::get_tx_buffers(std::vector<Chunk*> &c, size_t bytes)
{
  return memory_manager->get_send_buffers(c, bytes);
}

/**
 * Create a new QueuePair. This factory should be used in preference to
 * the QueuePair constructor directly, since this lets derivatives of
 * Infiniband, e.g. MockInfiniband (if it existed),
 * return mocked out QueuePair derivatives.
 *
 * \return
 *      QueuePair on success or NULL if init fails
 * See QueuePair::QueuePair for parameter documentation.
 */
// 用设备级资源和连接指定的完成队列构造队列对。
Infiniband::QueuePair* Infiniband::create_queue_pair(CephContext *cct, CompletionQueue *tx,
    CompletionQueue* rx, ibv_qp_type type, struct rdma_cm_id *cm_id)
{
  // 共享队列可为空，连接管理器标识只在对应模式下提供。
  Infiniband::QueuePair *qp = new QueuePair(
      cct, *this, type, ib_physical_port, srq, tx, rx, tx_queue_len, rx_queue_len, cm_id);
  // 初始化失败由工厂删除包装对象，并向连接返回空指针。
  if (qp->init()) {
    delete qp;
    return NULL;
  }
  return qp;
}

// 批量准备接收工作请求，按共享模式选择投递目标。
int Infiniband::post_chunks_to_rq(int rq_wr_num, QueuePair *qp)
{
  int ret = 0;
  Chunk *chunk = nullptr;

  // 临时数组只保存请求及数据段描述，实际接收区来自注册池。
  ibv_recv_wr *rx_work_request = static_cast<ibv_recv_wr*>(::calloc(rq_wr_num, sizeof(ibv_recv_wr)));
  ibv_sge *isge = static_cast<ibv_sge*>(::calloc(rq_wr_num, sizeof(ibv_sge)));
  ceph_assert(rx_work_request);
  ceph_assert(isge);

  int i = 0;
  // 每轮准备一条请求，直到达到目标条数或接收池耗尽。
  while (i < rq_wr_num) {
    // 从锁保护的接收池取得一个可供设备写入的块。
    chunk = get_memory_manager()->get_rx_buffer();
    // 内存不足时区分尚无请求与已准备部分请求。
    if (chunk == nullptr) {
      lderr(cct) << __func__ << " WARNING: out of memory. Request " << rq_wr_num <<
                 " rx buffers. Only get " << i << " rx buffers." << dendl;
      // 第一块就申请失败时释放两组临时描述符并返回零。
      if (i == 0) {
        ::free(rx_work_request);
        ::free(isge);
        return 0;
      }
      // 已准备的前缀仍可一次投递，调用者据实际条数计算缺口。
      break; //get some buffers, so we need post them to recevie queue
    }

    // 数据写入描述符之后的载荷区，长度给出设备最多可写的字节数。
    isge[i].addr = reinterpret_cast<uint64_t>(chunk->data);
    isge[i].length = chunk->bytes;
    isge[i].lkey = chunk->lkey;

    // 完成时用请求编号反查块，无需根据地址遍历内存池。
    rx_work_request[i].wr_id = reinterpret_cast<uint64_t>(chunk);// assign chunk address as work request id

    // 从第二条开始串到前驱后面，零初始化保证末项没有后继。
    if (i != 0) {
      rx_work_request[i - 1].next = &rx_work_request[i];
    }
    // 一条接收请求只指向本轮准备的一个数据段。
    rx_work_request[i].sg_list = &isge[i];
    rx_work_request[i].num_sge = 1;

    // 独立接收块记录所属队列对，共享块投递时还不知道由哪条连接接收。
    if (qp && !qp->get_srq()) {
       chunk->set_qp(qp);
       // 在提交给设备前登记，以便完成或销毁时找回未归还的块。
       qp->add_rq_wr(chunk);
    }
    i++;
  }

  ibv_recv_wr *badworkrequest = nullptr;
  // 共享模式下整批请求可供绑定到该共享队列的任一连接使用。
  if (support_srq) {
    ret = ibv_post_srq_recv(srq, rx_work_request, &badworkrequest);
  } else {
    // 独立模式必须明确指定目标队列对。
    ceph_assert(qp);
    ret = ibv_post_recv(qp->get_qp(), rx_work_request, &badworkrequest);
  }

  // 投递调用返回后可以释放临时描述符，接收块仍归在途请求使用。
  ::free(rx_work_request);
  ::free(isge);
  // 设备拒绝请求会触发断言，部分返回只处理准备阶段的缺块情况。
  ceph_assert(badworkrequest == nullptr && ret == 0);
  return i;
}

// 创建调度器等待完成通知所用的通道。
Infiniband::CompletionChannel* Infiniband::create_comp_channel(CephContext *c)
{
  Infiniband::CompletionChannel *cc = new Infiniband::CompletionChannel(c, *this);
  // 初始化失败删除包装对象，调用方只能得到空指针。
  if (cc->init()) {
    delete cc;
    return NULL;
  }
  return cc;
}

// 按固定深度创建一条完成队列，调用者需提供已初始化的通道。
Infiniband::CompletionQueue* Infiniband::create_comp_queue(
    CephContext *cct, CompletionChannel *cc)
{
  Infiniband::CompletionQueue *cq = new Infiniband::CompletionQueue(
      cct, *this, CQ_DEPTH, cc);
  // 队列或通知注册失败时不交付半初始化对象。
  if (cq->init()) {
    delete cq;
    return NULL;
  }
  return cq;
}

// 结束队列对生命周期并回收独立接收队列遗留的块。
Infiniband::QueuePair::~QueuePair()
{
  ldout(cct, 20) << __func__ << " destroy Queue Pair, qp number: " << qp->qp_num << " left SQ WR " << recv_queue.size() << dendl;
  // 按非空指针判断是否销毁句柄，依赖此前没有销毁后仍保留该指针。
  if (qp) {
    ldout(cct, 20) << __func__ << " destroy qp=" << qp << dendl;
    ceph_assert(!ibv_destroy_qp(qp));
  }

  // 正常完成时已摘除的块不在此表，剩余块直接退回接收池。
  for (auto& chunk: recv_queue) {
    infiniband.get_memory_manager()->release_rx_buffer(chunk);
  }
  // 清除记录，避免把已归还的块继续视作在途请求。
  recv_queue.clear();
}

/**
 * Given a string representation of the `status' field from Verbs
 * struct `ibv_wc'.
 *
 * \param[in] status
 *      The integer status obtained in ibv_wc.status.
 * \return
 *      A string corresponding to the given status.
 */
const char* Infiniband::wc_status_to_string(int status)
{
  static const char *lookup[] = {
      "SUCCESS",
      "LOC_LEN_ERR",
      "LOC_QP_OP_ERR",
      "LOC_EEC_OP_ERR",
      "LOC_PROT_ERR",
      "WR_FLUSH_ERR",
      "MW_BIND_ERR",
      "BAD_RESP_ERR",
      "LOC_ACCESS_ERR",
      "REM_INV_REQ_ERR",
      "REM_ACCESS_ERR",
      "REM_OP_ERR",
      "RETRY_EXC_ERR",
      "RNR_RETRY_EXC_ERR",
      "LOC_RDD_VIOL_ERR",
      "REM_INV_RD_REQ_ERR",
      "REM_ABORT_ERR",
      "INV_EECN_ERR",
      "INV_EEC_STATE_ERR",
      "FATAL_ERR",
      "RESP_TIMEOUT_ERR",
      "GENERAL_ERR"
  };

  if (status < IBV_WC_SUCCESS || status > IBV_WC_GENERAL_ERR)
    return "<status out of range!>";
  return lookup[status];
}

const char* Infiniband::qp_state_string(int status) {
  switch(status) {
    case IBV_QPS_RESET : return "IBV_QPS_RESET";
    case IBV_QPS_INIT  : return "IBV_QPS_INIT";
    case IBV_QPS_RTR   : return "IBV_QPS_RTR";
    case IBV_QPS_RTS   : return "IBV_QPS_RTS";
    case IBV_QPS_SQD   : return "IBV_QPS_SQD";
    case IBV_QPS_SQE   : return "IBV_QPS_SQE";
    case IBV_QPS_ERR   : return "IBV_QPS_ERR";
    default: return " out of range.";
  }
}
