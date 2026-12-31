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

#include <poll.h>
#include <errno.h>
#include <sys/time.h>
#include <sys/resource.h>

#include "include/str_list.h"
#include "include/compat.h"
#include "common/Cycles.h"
#include "common/deleter.h"
#include "RDMAStack.h"

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix *_dout << "RDMAStack "

// 最后一个持有者释放分发器时，先结束轮询再核对队列对是否全部回收。
RDMADispatcher::~RDMADispatcher()
{
  ldout(cct, 20) << __func__ << " destructing rdma dispatcher" << dendl;
  // 等待线程处理完待销毁队列对后才能检查容器。
  polling_stop();

  // 注册表、条目计数和延迟销毁列表分别核对，避免只看计数漏掉残留对象。
  ceph_assert(qp_conns.empty());
  ceph_assert(num_qp_conn == 0);
  ceph_assert(dead_queue_pairs.empty());
}

// 保留共享设备并准备轮询计时，设备资源由首次监听或建连触发初始化。
RDMADispatcher::RDMADispatcher(CephContext* c, std::shared_ptr<Infiniband>& ib)
  : cct(c), ib(ib)
{
  PerfCountersBuilder plb(cct, "AsyncMessenger::RDMADispatcher", l_msgr_rdma_dispatcher_first, l_msgr_rdma_dispatcher_last);

  plb.add_u64_counter(l_msgr_rdma_polling, "polling", "Whether dispatcher thread is polling");
  plb.add_u64_counter(l_msgr_rdma_inflight_tx_chunks, "inflight_tx_chunks", "The number of inflight tx chunks");
  plb.add_u64_counter(l_msgr_rdma_rx_bufs_in_use, "rx_bufs_in_use", "The number of rx buffers that are holding data and being processed");
  plb.add_u64_counter(l_msgr_rdma_rx_bufs_total, "rx_bufs_total", "The total number of rx buffers");

  plb.add_u64_counter(l_msgr_rdma_tx_total_wc, "tx_total_wc", "The number of tx work comletions");
  plb.add_u64_counter(l_msgr_rdma_tx_total_wc_errors, "tx_total_wc_errors", "The number of tx errors");
  plb.add_u64_counter(l_msgr_rdma_tx_wc_retry_errors, "tx_retry_errors", "The number of tx retry errors");
  plb.add_u64_counter(l_msgr_rdma_tx_wc_wr_flush_errors, "tx_wr_flush_errors", "The number of tx work request flush errors");

  plb.add_u64_counter(l_msgr_rdma_rx_total_wc, "rx_total_wc", "The number of total rx work completion");
  plb.add_u64_counter(l_msgr_rdma_rx_total_wc_errors, "rx_total_wc_errors", "The number of total rx error work completion");
  plb.add_u64_counter(l_msgr_rdma_rx_fin, "rx_fin", "The number of rx finish work request");

  plb.add_u64_counter(l_msgr_rdma_total_async_events, "total_async_events", "The number of async events");
  plb.add_u64_counter(l_msgr_rdma_async_last_wqe_events, "async_last_wqe_events", "The number of last wqe events");

  plb.add_u64_counter(l_msgr_rdma_handshake_errors, "handshake_errors", "The number of handshake errors");


  plb.add_u64_counter(l_msgr_rdma_created_queue_pair, "created_queue_pair", "Active queue pair number");
  plb.add_u64_counter(l_msgr_rdma_active_queue_pair, "active_queue_pair", "Created queue pair number");

  perf_logger = plb.create_perf_counters();
  cct->get_perfcounters_collection()->add(perf_logger);
  // 轮询循环用周期差计算进入阻塞等待前经过的微秒数。
  Cycles::init();
}

// 在设备已初始化的前提下，为整个栈启动唯一的完成轮询线程。
void RDMADispatcher::polling_start()
{
  // take lock because listen/connect can happen from different worker threads
  // 将线程检查与两组队列的创建放在同一临界区，避免并发启动覆盖指针。
  std::lock_guard l{lock};

  // 已有可等待的线程时直接复用它所监听的队列。
  if (t.joinable()) 
    return; // dispatcher thread already running 

  // 接收内存池从此使用分发器的统计对象记录缓冲区变化。
  ib->get_memory_manager()->set_rx_stat_logger(perf_logger);

  // 发送和接收各用一个通知通道，任一资源创建失败都会触发断言。
  tx_cc = ib->create_comp_channel(cct);
  ceph_assert(tx_cc);
  rx_cc = ib->create_comp_channel(cct);
  ceph_assert(rx_cc);
  // 分别绑定对应通道，后续创建的队列对共用这两个完成队列。
  tx_cq = ib->create_comp_queue(cct, tx_cc);
  ceph_assert(tx_cq);
  rx_cq = ib->create_comp_queue(cct, rx_cc);
  ceph_assert(rx_cq);

  // 所有队列指针就绪后才让轮询线程访问它们。
  t = std::thread(&RDMADispatcher::polling, this);
}

// 停止请求只结束等待阶段，实际退出还要满足轮询循环的排空条件。
void RDMADispatcher::polling_stop()
{
  {
    // 写入停机标志后释放注册表锁，轮询线程收尾时还要取得此锁。
    std::lock_guard l{lock};
    done = true;
  }

  // 从未启动轮询时没有线程或完成队列需要回收。
  if (!t.joinable())
    return;

  // 等最后一次完成项分发和队列对删除结束，期间不持有注册表锁。
  t.join();

  // 补交两条通道上未达到批量确认阈值的事件计数，确认对象是本地完成队列。
  tx_cc->ack_events();
  rx_cc->ack_events();
  // 先销毁队列，再释放它们绑定的通知通道。
  delete tx_cq;
  delete rx_cq;
  delete tx_cc;
  delete rx_cc;
}

// 在轮询转入等待前取尽设备异步事件，分别处理设备状态和连接故障。
void RDMADispatcher::handle_async_event()
{
  ldout(cct, 30) << __func__ << dendl;
  // 每次成功取得一个事件都要在本轮末尾向设备确认。
  while (1) {
    ibv_async_event async_event;
    // 设备异步描述符已设为非阻塞，暂时无事件或读取出错均结束本次排查。
    if (ibv_get_async_event(ib->get_device()->ctxt, &async_event)) {
      // 暂时无数据时静默返回，其他错误才记录失败原因。
      if (errno != EAGAIN)
       lderr(cct) << __func__ << " ibv_get_async_event failed. (errno=" << errno
                  << " " << cpp_strerror(errno) << ")" << dendl;
      return;
    }
    perf_logger->inc(l_msgr_rdma_total_async_events);
    ldout(cct, 1) << __func__ << "Event : " << ibv_event_type_str(async_event.event_type) << dendl;

    switch (async_event.event_type) {
      /***********************CQ events********************/
      // 共享完成队列出错会波及多个队列对，此分支仅报告而未重建资源。
      case IBV_EVENT_CQ_ERR:
        lderr(cct) << __func__ << " Fatal Error, effect all QP bound with same CQ, "
                   << " CQ Overflow, dev = " << ib->get_device()->ctxt
                   << " Need destroy and recreate resource " << dendl;
        break;
      /***********************QP events********************/
      case IBV_EVENT_QP_FATAL:
        {
          /* Error occurred on a QP and it transitioned to error state */
          // 事件携带底层队列对，用本地编号找回封装对象以读取状态。
          ibv_qp* ib_qp = async_event.element.qp;
          uint32_t qpn = ib_qp->qp_num;
          // 此处直接使用查找结果，依赖事件所指队列对仍能查到。
          QueuePair* qp = get_qp(qpn);
          lderr(cct) << __func__ << " Fatal Error, event associate qp number: " << qpn
                     << " Queue Pair status: " << Infiniband::qp_state_string(qp->get_state())
                     << " Event : " << ibv_event_type_str(async_event.event_type) << dendl;
        }
        break;
      case IBV_EVENT_QP_LAST_WQE_REACHED:
        {
          /*
           * 1. The QP bound with SRQ is in IBV_QPS_ERR state & no more WQE on the RQ of the QP
           *    Reason: QP is force switched into Error before posting Beacon WR.
           *            The QP's WRs will be flushed into CQ with IBV_WC_WR_FLUSH_ERR status
           *            For SRQ, only WRs on the QP which is switched into Error status will be flushed.
           *    Handle: Only confirm that qp enter into dead queue pairs
           * 2. The CQE with error was generated for the last WQE
           *    Handle: output error log
           */
          perf_logger->inc(l_msgr_rdma_async_last_wqe_events);
          ibv_qp* ib_qp = async_event.element.qp;
          uint32_t qpn = ib_qp->qp_num;
          // 同一把锁下核对连接和队列对，避免套接字析构在两次查找间解除映射。
          std::lock_guard l{lock};
          RDMAConnectedSocketImpl *conn = get_conn_lockless(qpn);
          QueuePair* qp = get_qp_lockless(qpn);

          // 最后一个工作项事件也可能出现在尚未标死的队列对上。
          if (qp && !qp->is_dead()) {
            lderr(cct) << __func__ << " QP not dead, event associate qp number: " << qpn
                       << " Queue Pair status: " << Infiniband::qp_state_string(qp->get_state())
                       << " Event : " << ibv_event_type_str(async_event.event_type) << dendl;
          }
          // 连接已经脱离时跳过故障通知，保留原有销毁安排。
          if (!conn) {
            ldout(cct, 20) << __func__ << " Connection's QP maybe entered into dead status. "
                           << " qp number: " << qpn << dendl;
          } else {
             // 仍有关联连接时记录重置并通过事件描述符唤醒读端。
             conn->fault();
             if (qp) {
                // 仅普通握手路径在此移出注册表，连接管理路径不做这次转移。
                if (!cct->_conf->ms_async_rdma_cm) {
                  // 当前已持锁，直接把队列对交给空闲轮次回收。
                  enqueue_dead_qp_lockless(qpn);
                }
             }
          }
        }
        break;
      // 以下请求、路径、共享接收队列和端口事件仅走公共确认步骤。
      case IBV_EVENT_QP_REQ_ERR:
        /* Invalid Request Local Work Queue Error */
        [[fallthrough]];
      case IBV_EVENT_QP_ACCESS_ERR:
        /* Local access violation error */
        [[fallthrough]];
      case IBV_EVENT_COMM_EST:
        /* Communication was established on a QP */
        [[fallthrough]];
      case IBV_EVENT_SQ_DRAINED:
        /* Send Queue was drained of outstanding messages in progress */
        [[fallthrough]];
      case IBV_EVENT_PATH_MIG:
        /* A connection has migrated to the alternate path */
        [[fallthrough]];
      case IBV_EVENT_PATH_MIG_ERR:
        /* A connection failed to migrate to the alternate path */
        break;
      /***********************SRQ events*******************/
      case IBV_EVENT_SRQ_ERR:
        /* Error occurred on an SRQ */
        [[fallthrough]];
      case IBV_EVENT_SRQ_LIMIT_REACHED:
        /* SRQ limit was reached */
        break;
      /***********************Port events******************/
      case IBV_EVENT_PORT_ACTIVE:
        /* Link became active on a port */
        [[fallthrough]];
      case IBV_EVENT_PORT_ERR:
        /* Link became unavailable on a port */
        [[fallthrough]];
      case IBV_EVENT_LID_CHANGE:
        /* LID was changed on a port */
        [[fallthrough]];
      case IBV_EVENT_PKEY_CHANGE:
        /* P_Key table was changed on a port */
        [[fallthrough]];
      case IBV_EVENT_SM_CHANGE:
        /* SM was changed on a port */
        [[fallthrough]];
      case IBV_EVENT_CLIENT_REREGISTER:
        /* SM sent a CLIENT_REREGISTER request to a port */
        [[fallthrough]];
      case IBV_EVENT_GID_CHANGE:
        /* GID table was changed on a port */
        break;

      /***********************CA events******************/
      //CA events:
      case IBV_EVENT_DEVICE_FATAL:
        /* CA is in FATAL state */
        lderr(cct) << __func__ << " ibv_get_async_event: dev = " << ib->get_device()->ctxt
                   << " evt: " << ibv_event_type_str(async_event.event_type) << dendl;
        break;
      default:
        lderr(cct) << __func__ << " ibv_get_async_event: dev = " << ib->get_device()->ctxt
                   << " unknown event: " << async_event.event_type << dendl;
        break;
    }
    // 每个成功取出的事件都要归还给设备，包括未改变连接状态的事件。
    ibv_ack_async_event(&async_event);
  }
}

// 连接读完数据或析构丢弃未读数据时归还一个接收块。
void RDMADispatcher::post_chunk_to_pool(Chunk* chunk)
{
  // 与接收完成处理串行，归还时可能还要从队列对移除接收请求记录。
  std::lock_guard l{lock};
  // 释放到接收池后该块可以再次用于投递。
  ib->post_chunk_to_pool(chunk);
  perf_logger->dec(l_msgr_rdma_rx_bufs_in_use);
}

// 工作线程释放接收块后经此入口尝试补投，返回实际投递数。
int RDMADispatcher::post_chunks_to_rq(int num, QueuePair *qp)
{
  // 与轮询线程补充接收队列的操作互斥，独立队列还要登记块的归属。
  std::lock_guard l{lock};
  // 内存不足可能只取得部分块，调用方需要根据返回值更新积压。
  return ib->post_chunks_to_rq(num, qp);
}

// 依次取出发送和接收完成项，两侧都空时才清理队列对并考虑休眠。
void RDMADispatcher::polling()
{
  ceph_pthread_setname("rdma-polling");
  // 每个方向每轮最多取三十二项，处理完发送批次后复用同一数组。
  static int MAX_COMPLETIONS = 32;
  ibv_wc wc[MAX_COMPLETIONS];

  std::map<RDMAConnectedSocketImpl*, std::vector<ibv_wc> > polled;
  std::vector<ibv_wc> tx_cqe;
  ldout(cct, 20) << __func__ << " going to poll tx cq: " << tx_cq << " rx cq: " << rx_cq << dendl;
  // 忙轮询计时从启动或上次结束通道等待开始，有数据时不重置。
  uint64_t last_inactive = Cycles::rdtsc();
  // 记录是否已请求下一次通知并准备再次检查队列。
  bool rearmed = false;
  int r = 0;

  // 每轮都检查两个方向，单侧持续有流量也会给另一侧处理机会。
  while (true) {
    // 先取发送完成项，以便尽早把注册块退给等待发送的线程。
    int tx_ret = tx_cq->poll_cq(MAX_COMPLETIONS, wc);
    // 正数才是可遍历的完成项数，负值既不分发也不算空队列。
    if (tx_ret > 0) {
      ldout(cct, 20) << __func__ << " tx completion queue got " << tx_ret
                     << " responses."<< dendl;
      // 在接收轮询覆盖数组前处理完发送标识和缓冲区。
      handle_tx_event(wc, tx_ret);
    }

    // 接收完成项使用同一数组，需按本次返回的数量读取。
    int rx_ret = rx_cq->poll_cq(MAX_COMPLETIONS, wc);
    if (rx_ret > 0) {
      ldout(cct, 20) << __func__ << " rx completion queue got " << rx_ret
                     << " responses."<< dendl;
      // 将成功项按连接移交，失败项在轮询线程内回收。
      handle_rx_event(wc, rx_ret);
    }

    // 必须两次轮询都返回零，发送销毁标记可能早于最后一批接收项到达。
    if (!tx_ret && !rx_ret) {
      perf_logger->set(l_msgr_rdma_inflight_tx_chunks, inflight);
      //
      // Clean up dead QPs when rx/tx CQs are in idle. The thing is that
      // we can destroy QPs even earlier, just when beacon has been received,
      // but we have two CQs (rx & tx), thus beacon WC can be poped from tx
      // CQ before other WCs are fully consumed from rx CQ. For safety, we
      // wait for beacon and then "no-events" from CQs.
      //
      // Calling size() on vector without locks is totally fine, since we
      // use it as a hint (accuracy is not important here)
      //
      // 锁外只检查是否值得进入回收分支，实际取走列表在锁内完成。
      if (!dead_queue_pairs.empty()) {
        decltype(dead_queue_pairs) dead_qps;
        {
          // 与新加入的待销毁项互斥，一次换出当前整批指针。
          std::lock_guard l{lock};
          dead_queue_pairs.swap(dead_qps);
        }

        // 锁外逐个析构，避免设备释放操作占住其他连接的注册表锁。
        for (auto& qp: dead_qps) {
          perf_logger->dec(l_msgr_rdma_active_queue_pair);
          ldout(cct, 10) << __func__ << " finally delete qp = " << qp << dendl;
          delete qp;
        }
      }

      // 只有已请求停机、注册数为零且没有待删除对象时才退出线程。
      if (!num_qp_conn && done && dead_queue_pairs.empty())
        break;

      // 比较周期差换算出的微秒数，尚未超过配置时限就继续忙轮询。
      uint64_t now = Cycles::rdtsc();
      if (Cycles::to_microseconds(now - last_inactive) > cct->_conf->ms_async_rdma_polling_us) {
        // 进入通道等待前先消费设备事件，其中可能包含队列对故障。
        handle_async_event();
        // 首次达到等待条件时先请求通知，再重新轮询一次。
        if (!rearmed) {
          // Clean up cq events after rearm notify ensure no new incoming event
          // arrived between polling and rearm
          // 两侧都需重新请求通知，此处没有根据请求返回值调整等待策略。
          tx_cq->rearm_notify();
          rx_cq->rearm_notify();
          rearmed = true;
          // 重新查队列以覆盖上次查空到启用通知之间到达的完成项。
          continue;
        }

        // 两个通道都监听可读事件，实际工作完成项仍从各自队列取出。
        struct pollfd channel_poll[2];
        channel_poll[0].fd = tx_cc->get_fd();
        channel_poll[0].events = POLLIN;
        channel_poll[0].revents = 0;
        channel_poll[1].fd = rx_cc->get_fd();
        channel_poll[1].events = POLLIN;
        channel_poll[1].revents = 0;
        r = 0;
        perf_logger->set(l_msgr_rdma_polling, 0);
        // 超时只复查停止标志，未停机时继续等待通道事件。
        while (!done && r == 0) {
          // 每次最多等一百毫秒，被信号中断时重试系统调用。
          r = TEMP_FAILURE_RETRY(poll(channel_poll, 2, 100));
          // 其余等待错误转成负错误号后终止进程，没有连接级重试。
          if (r < 0) {
            r = -errno;
            lderr(cct) << __func__ << " poll failed " << r << dendl;
            ceph_abort();
          }
        }
        // 任一通道就绪就分别尝试取出两侧通知，未就绪的一侧可返回假。
        if (r > 0 && tx_cc->get_cq_event())
          ldout(cct, 20) << __func__ << " got tx cq event." << dendl;
        if (r > 0 && rx_cc->get_cq_event())
          ldout(cct, 20) << __func__ << " got rx cq event." << dendl;
        // 结束等待后重新开始计时，下次休眠前还需重新请求通知。
        last_inactive = Cycles::rdtsc();
        perf_logger->set(l_msgr_rdma_polling, 1);
        rearmed = false;
      }
    }
  }
}

// 发送块释放或某个线程清空积压后，给下一个等待线程一次重试机会。
void RDMADispatcher::notify_pending_workers() {
  // 原子计数用于跳过空闲路径，实际取出前还需在锁内复查。
  if (num_pending_workers) {
    RDMAWorker *w = nullptr;
    {
      // 与登记等待及其他通知方互斥，避免重复取走同一线程。
      std::lock_guard l{w_lock};
      // 计数检查后队首可能已被另一通知方取走。
      if (!pending_workers.empty()) {
        // 每次只摘下队首并同步减计数，其余线程继续排队。
        w = pending_workers.front();
        pending_workers.pop_front();
        --num_pending_workers;
      }
    }
    // 释放等待列表锁后再投递回调，重试缺内存时允许重新登记。
    if (w)
      w->notify_worker();
  }
}

// 队列对创建成功后登记路由，使完成项能按本地编号找到连接。
void RDMADispatcher::register_qp(QueuePair *qp, RDMAConnectedSocketImpl* csi)
{
  // 与完成项查找和析构移除互斥，禁止覆盖尚未移出的同号条目。
  std::lock_guard l{lock};
  ceph_assert(!qp_conns.count(qp->get_local_qp_number()));
  // 同时保存队列对和套接字，两者在关闭期间可以先后失效。
  qp_conns[qp->get_local_qp_number()] = std::make_pair(qp, csi);
  // 计入停机时必须等待移出的注册条目。
  ++num_qp_conn;
}

// 调用方持锁查找还能接收完成通知的套接字。
RDMAConnectedSocketImpl* RDMADispatcher::get_conn_lockless(uint32_t qp)
{
  auto it = qp_conns.find(qp);
  // 已移出注册表的编号即使仍在延迟销毁列表中也不交付数据。
  if (it == qp_conns.end())
    return nullptr;
  // 队列对标死后保留条目只为排空，不能再使用其连接。
  if (it->second.first->is_dead())
    return nullptr;
  return it->second.second;
}

// 在注册和待销毁两个阶段都允许按编号辨认队列对。
Infiniband::QueuePair* RDMADispatcher::get_qp_lockless(uint32_t qp)
{
  // Try to find the QP in qp_conns firstly.
  auto it = qp_conns.find(qp);
  if (it != qp_conns.end())
    return it->second.first;

  // Try again in dead_queue_pairs.
  // 销毁标记可能先于接收完成项到达，按本地编号查找已移出的对象。
  for (auto &i: dead_queue_pairs)
    if (i->get_local_qp_number() == qp)
      return i;

  // 两处都未命中时调用方不能再据此取得队列对状态。
  return nullptr;
}

// 为未持锁的事件处理路径提供查找，锁只覆盖本次检索。
Infiniband::QueuePair* RDMADispatcher::get_qp(uint32_t qp)
{
  std::lock_guard l{lock};
  return get_qp_lockless(qp);
}

// 持锁将注册条目转为待销毁项，推迟到底层完成队列都空时删除。
void RDMADispatcher::enqueue_dead_qp_lockless(uint32_t qpn)
{
  auto it = qp_conns.find(qpn);
  // 迟到或重复的移出请求找不到条目时直接返回，避免重复扣减。
  if (it == qp_conns.end()) {
    lderr(cct) << __func__ << " QP [" << qpn << "] is not registered." << dendl;
    return ;
  }
  QueuePair *qp = it->second.first;
  // 先保存队列对指针，再撤销连接映射并减少注册数。
  dead_queue_pairs.push_back(qp);
  qp_conns.erase(it);
  --num_qp_conn;
}

// 发送标记完成时尚未持有注册表锁，在此串行执行移出操作。
void RDMADispatcher::enqueue_dead_qp(uint32_t qpn)
{
  std::lock_guard l{lock};
  enqueue_dead_qp_lockless(qpn);
}

// 套接字析构时启动队列对排空，成功与失败走不同的移出时机。
void RDMADispatcher::schedule_qp_destroy(uint32_t qpn)
{
  // 从查找到切断连接引用始终持锁，防止轮询线程交付给正在析构的对象。
  std::lock_guard l{lock};
  auto it = qp_conns.find(qpn);
  // 异步事件可能已经移走该条目，此时不再向设备投递标记。
  if (it == qp_conns.end()) {
    lderr(cct) << __func__ << " QP [" << qpn << "] is not registered." << dendl;
    return;
  }
  QueuePair *qp = it->second.first;
  // 切换错误状态或投递销毁标记失败时，不能继续依赖标记完成通知。
  if (qp->to_dead()) {
    //
    // Failed to switch to dead. This is abnormal, but we can't
    // do anything, so just destroy QP.
    //
    // 直接转入延迟列表，仍由轮询线程在两侧查空后删除。
    dead_queue_pairs.push_back(qp);
    qp_conns.erase(it);
    --num_qp_conn;
  } else {
    //
    // Successfully switched to dead, thus keep entry in the map.
    // But only zero out socked pointer in order to return null from
    // get_conn_lockless();
    // 成功时只断开套接字引用，保留编号供后续发送标记完成时移出。
    it->second.second = nullptr;
  }
}

// 处理本地发送完成项，回收注册块不代表消息协议确认或业务完成。
void RDMADispatcher::handle_tx_event(ibv_wc *cqe, int n)
{
  // 暂存本批可以归还的普通数据块，控制请求没有对应数据块。
  std::vector<Chunk*> tx_chunks;

  // 按本轮实际取出的项数检查标识和完成状态。
  for (int i = 0; i < n; ++i) {
    ibv_wc* response = &cqe[i];

    // If it's beacon WR, enqueue the QP to be destroyed later
    // 先按保留标识识别销毁请求，即使状态为清退错误也要移出队列对。
    if (response->wr_id == BEACON_WRID) {
      enqueue_dead_qp(response->qp_num);
      // 标记值不是指针，不能进入下方的块地址判定。
      continue;
    }

    ldout(cct, 20) << __func__ << " QP number: " << response->qp_num << " len: " << response->byte_len
                   << " status: " << ib->wc_status_to_string(response->status) << dendl;

    // 失败项按状态决定是否通知连接，随后仍需辨别并回收数据块。
    if (response->status != IBV_WC_SUCCESS) {
      switch(response->status) {
        // 设备重试耗尽时仅记录对端信息，此分支没有调用连接故障处理。
        case IBV_WC_RETRY_EXC_ERR:
          {
            perf_logger->inc(l_msgr_rdma_tx_wc_retry_errors);

            ldout(cct, 1) << __func__ << " Responder ACK timeout, possible disconnect, or Remote QP in bad state "
                          << " WCE status(" << response->status << "): " << ib->wc_status_to_string(response->status)
                          << " WCE QP number " << response->qp_num << " Opcode " << response->opcode
                          << " wr_id: 0x" << std::hex << response->wr_id << std::dec << dendl;

            // 在注册表锁内读取仍关联的对端编号，已关闭连接允许查不到。
            std::lock_guard l{lock};
            RDMAConnectedSocketImpl *conn = get_conn_lockless(response->qp_num);
            if (conn) {
              ldout(cct, 1) << __func__ << " SQ WR return error, remote Queue Pair, qp number: "
                            << conn->get_peer_qpn() << dendl;
            }
          }
          break;
        // 工作请求被清退时要区分主动关闭和未预期的失败。
        case IBV_WC_WR_FLUSH_ERR:
          {
            perf_logger->inc(l_msgr_rdma_tx_wc_wr_flush_errors);

            // 同时检查注册表与延迟列表，销毁标记可能已经先行完成。
            std::lock_guard l{lock};
            QueuePair *qp = get_qp_lockless(response->qp_num);
            if (qp) {
              ldout(cct, 20) << __func__ << " qp state is " << Infiniband::qp_state_string(qp->get_state()) << dendl;
            }
            // 已标死队列对的遗留请求被清退属于排空过程。
            if (qp && qp->is_dead()) {
              ldout(cct, 20) << __func__ << " outstanding SQ WR is flushed into CQ since QueuePair is dead " << dendl;
            } else {
              lderr(cct) << __func__ << " Invalid/Unsupported request to consume outstanding SQ WR,"
                         << " WCE status(" << response->status << "): " << ib->wc_status_to_string(response->status)
                         << " WCE QP number " << response->qp_num << " Opcode " << response->opcode
                         << " wr_id: 0x" << std::hex << response->wr_id << std::dec << dendl;

              // 非预期清退也只补充对端信息，不在这里重新提交数据。
              RDMAConnectedSocketImpl *conn = get_conn_lockless(response->qp_num);
              if (conn) {
                ldout(cct, 1) << __func__ << " SQ WR return error, remote Queue Pair, qp number: "
                              << conn->get_peer_qpn() << dendl;
              }
            }
          }
          break;

        default:
          {
            lderr(cct) << __func__ << " SQ WR return error,"
                       << " WCE status(" << response->status << "): " << ib->wc_status_to_string(response->status)
                       << " WCE QP number " << response->qp_num << " Opcode " << response->opcode
                       << " wr_id: 0x" << std::hex << response->wr_id << std::dec << dendl;

            // 其他发送错误需要在锁内定位连接并完成故障通知。
            std::lock_guard l{lock};
            RDMAConnectedSocketImpl *conn = get_conn_lockless(response->qp_num);
            // 仅在连接仍可查且状态值非零时报告重置。
            if (conn && conn->is_connected()) {
              ldout(cct, 20) << __func__ << " SQ WR return error Queue Pair error state is : " << conn->get_qp_state()
                             << " remote Queue Pair, qp number: " << conn->get_peer_qpn() << dendl;
              // 写入连接错误并唤醒上层，消息恢复由上层继续处理。
              conn->fault();
            } else {
              ldout(cct, 1) << __func__ << " Disconnected, qp_num = " << response->qp_num << " discard event" << dendl;
            }
          }
          break;
      }
    }

    // 普通发送和断连请求都以地址作为标识，必须先区分地址归属。
    auto chunk = reinterpret_cast<Chunk *>(response->wr_id);
    //TX completion may come either from
    // 1) regular send message, WCE wr_id points to chunk
    // 2) 'fin' message, wr_id points to the QP
    // 只有来自发送池的块才进入本批归还列表，失败的工作请求也适用。
    if (ib->get_memory_manager()->is_valid_chunk(chunk)) {
      tx_chunks.push_back(chunk);
    // 零长度断连请求保存队列对地址，校验本地编号后无需归还内存块。
    } else if (reinterpret_cast<QueuePair*>(response->wr_id)->get_local_qp_number() == response->qp_num ) {
      ldout(cct, 1) << __func__ << " sending of the disconnect msg completed" << dendl;
    } else {
      ldout(cct, 1) << __func__ << " not tx buffer, chunk " << chunk << dendl;
      // 无法匹配任一请求类型时终止，避免把未知地址放回发送池。
      ceph_abort();
    }
  }

  perf_logger->inc(l_msgr_rdma_tx_total_wc, n);
  // 合并本批归还动作，避免逐个完成项唤醒等待线程。
  post_tx_buffer(tx_chunks);
}

/**
 * Add the given Chunks to the given free queue.
 *
 * \param[in] chunks
 *      The Chunks to enqueue.
 * \return
 *      0 if success or -1 for failure
 */
// 批量归还已完成的发送块，并在内存可用后安排一次重试。
void RDMADispatcher::post_tx_buffer(std::vector<Chunk*> &chunks)
{
  // 只有控制请求时没有释放发送容量，无需唤醒等待者。
  if (chunks.empty())
    return ;

  // 按实际归还块数冲减领用计数，随后把块放回共享发送池。
  inflight -= chunks.size();
  ib->get_memory_manager()->return_tx(chunks);
  ldout(cct, 30) << __func__ << " release " << chunks.size()
                 << " chunks, inflight " << inflight << dendl;
  // 先完成归还再通知，工作线程执行回调时才能重新申请。
  notify_pending_workers();
}

// 把接收完成项分为可交给连接的数据和必须立即归还的块。
void RDMADispatcher::handle_rx_event(ibv_wc *cqe, int rx_number)
{
  perf_logger->inc(l_msgr_rdma_rx_total_wc, rx_number);
  // 本批先全部计入占用，丢弃时就地扣减，移交后由连接归还时扣减。
  perf_logger->inc(l_msgr_rdma_rx_bufs_in_use, rx_number);

  // 每个连接独立保留本批接收顺序，避免为每个块单独通知。
  std::map<RDMAConnectedSocketImpl*, std::vector<ibv_wc> > polled;
  // 从查表到最后一次移交都持有注册表锁，阻止析构路径撤销映射。
  std::lock_guard l{lock};//make sure connected socket alive when pass wc

  // 每个接收请求的标识都保存了投递时的块地址。
  for (int i = 0; i < rx_number; ++i) {
    ibv_wc* response = &cqe[i];
    Chunk* chunk = reinterpret_cast<Chunk *>(response->wr_id);
    // 连接只在可交付时返回，队列对在延迟销毁期间仍可能查到。
    RDMAConnectedSocketImpl *conn = get_conn_lockless(response->qp_num);
    QueuePair *qp = get_qp_lockless(response->qp_num);

    switch (response->status) {
      case IBV_WC_SUCCESS:
        // 成功项必须来自接收操作，零长度断连也交给连接识别。
        ceph_assert(response->opcode == IBV_WC_RECV);
        // 连接已脱离时即使接收成功也没有读者，应立即回收。
        if (!conn) {
          ldout(cct, 1) << __func__ << " csi with qpn " << response->qp_num << " may be dead. chunk 0x"
                        << std::hex << chunk << " will be back." << std::dec << dendl;
          // 当前已持分发器锁，直接调用设备归还以免重复加锁。
          ib->post_chunk_to_pool(chunk);
          perf_logger->dec(l_msgr_rdma_rx_bufs_in_use);
        } else {
          // 成功消费一个接收请求就尝试补一个，内存不足由连接记录缺口。
          conn->post_chunks_to_rq(1);
          // 复制完成项以便下一轮复用数组，数据本身仍在注册块中。
          polled[conn].push_back(*response);

          // 独立接收队列逐块跟踪未完成请求，共享队列无需解绑单个队列对。
          if (qp != nullptr && !qp->get_srq()) {
            // 从未完成集合移除并清空反向指针，避免读完归还时再次移除。
            qp->remove_rq_wr(chunk);
            chunk->clear_qp();
          }
        }
        break;

      // 被清退的接收请求不交付数据，也不在此分支触发连接故障。
      case IBV_WC_WR_FLUSH_ERR:
        perf_logger->inc(l_msgr_rdma_rx_total_wc_errors);

        if (qp) {
          ldout(cct, 20) << __func__ << " qp state is " << Infiniband::qp_state_string(qp->get_state()) << dendl;
        }
        // 队列对标死后的清退属于正常排空，其他情况尝试定位关联连接。
        if (qp && qp->is_dead()) {
          ldout(cct, 20) << __func__ << " outstanding RQ WR is flushed into CQ since QueuePair is dead " << dendl;
        } else {
          ldout(cct, 1) << __func__ << " RQ WR return error,"
                     << " WCE status(" << response->status << "): " << ib->wc_status_to_string(response->status)
                     << " WCE QP number " << response->qp_num << " Opcode " << response->opcode
                     << " wr_id: 0x" << std::hex << response->wr_id << std::dec << dendl;
          if (conn) {
            ldout(cct, 1) << __func__ << " RQ WR return error, remote Queue Pair, qp number: "
                       << conn->get_peer_qpn() << dendl;
          }
        }

        // 清退项仍占用接收块，归还时一并移除残留的队列对关联。
        ib->post_chunk_to_pool(chunk);
        perf_logger->dec(l_msgr_rdma_rx_bufs_in_use);
        break;

      default:
        perf_logger->inc(l_msgr_rdma_rx_total_wc_errors);

        ldout(cct, 1) << __func__ << " RQ WR return error,"
                      << " WCE status(" << response->status << "): " << ib->wc_status_to_string(response->status)
                      << " WCE QP number " << response->qp_num << " Opcode " << response->opcode
                      << " wr_id: 0x" << std::hex << response->wr_id << std::dec << dendl;
        // 其他接收错误只在连接存在且状态非零时唤醒上层报告重置。
        if (conn && conn->is_connected())
          conn->fault();

        // 无论还能否通知连接，失败项的块都不能留给读路径。
        ib->post_chunk_to_pool(chunk);
        perf_logger->dec(l_msgr_rdma_rx_bufs_in_use);
        break;
    }
  }

  // 每个连接只交接一次，连接在自身锁内接收这批记录并写入通知描述符。
  for (auto &i : polled)
    i.first->pass_wc(std::move(i.second));
  polled.clear();
}

// 为每个工作线程创建一个可重复投递的发送重试回调。
RDMAWorker::RDMAWorker(CephContext *c, unsigned worker_id)
  : Worker(c, worker_id),
    tx_handler(new C_handle_cq_tx(this))
{
  // initialize perf_logger
  char name[128];
  sprintf(name, "AsyncMessenger::RDMAWorker-%u", id);
  PerfCountersBuilder plb(cct, name, l_msgr_rdma_first, l_msgr_rdma_last);

  plb.add_u64_counter(l_msgr_rdma_tx_no_mem, "tx_no_mem", "The count of no tx buffer");
  plb.add_u64_counter(l_msgr_rdma_tx_parital_mem, "tx_parital_mem", "The count of parital tx buffer");
  plb.add_u64_counter(l_msgr_rdma_tx_failed, "tx_failed_post", "The number of tx failed posted");

  plb.add_u64_counter(l_msgr_rdma_tx_chunks, "tx_chunks", "The number of tx chunks transmitted");
  plb.add_u64_counter(l_msgr_rdma_tx_bytes, "tx_bytes", "The bytes of tx chunks transmitted", NULL, 0, unit_t(UNIT_BYTES));
  plb.add_u64_counter(l_msgr_rdma_rx_chunks, "rx_chunks", "The number of rx chunks transmitted");
  plb.add_u64_counter(l_msgr_rdma_rx_bytes, "rx_bytes", "The bytes of rx chunks transmitted", NULL, 0, unit_t(UNIT_BYTES));
  plb.add_u64_counter(l_msgr_rdma_pending_sent_conns, "pending_sent_conns", "The count of pending sent conns");

  perf_logger = plb.create_perf_counters();
  cct->get_perfcounters_collection()->add(perf_logger);
}

// 工作线程结束后释放回调，外部投递不接管该对象。
RDMAWorker::~RDMAWorker()
{
  delete tx_handler;
}

// 工作线程开始服务前检查栈已提供共享分发器。
void RDMAWorker::initialize()
{
  ceph_assert(dispatcher);
}

// 为消息层指定的地址槽建立监听，只有监听成功才交出套接字。
int RDMAWorker::listen(entity_addr_t &sa, unsigned addr_slot,
		       const SocketOptions &opt,ServerSocket *sock)
{
  // The rdma_cm path and the iwarp socket classes are coupled: only the iwarp
  // classes implement rdma_cm, and they always use it.  Any other pairing leaves a
  // socket half-built (the base ctor skips queue pair / eventfd creation when
  // ms_async_rdma_cm=true, and a non-cm iwarp socket has no usable cm channel), so
  // require the two to be enabled together and fail fast with a clear message.
  // 连接管理开关与传输类型必须匹配，否则在初始化设备前返回不支持。
  if (cct->_conf->ms_async_rdma_cm != (cct->_conf->ms_async_rdma_type == "iwarp")) {
    lderr(cct) << __func__ << " ms_async_rdma_cm and ms_async_rdma_type=iwarp must be "
                  "enabled together" << dendl;
    return -EOPNOTSUPP;
  }

  // 设备初始化内部查重，先准备内存池和设备上下文再建立完成队列。
  ib->init();
  // 首次监听启动轮询，其他地址槽沿用同一分发器。
  dispatcher->polling_start();

  RDMAServerSocketImpl *p;
  // 根据类型选择连接管理通道或普通握手套接字作为监听入口。
  if (cct->_conf->ms_async_rdma_type == "iwarp") {
    p = new RDMAIWARPServerSocketImpl(cct, ib, dispatcher, this, sa, addr_slot);
  } else {
    p = new RDMAServerSocketImpl(cct, ib, dispatcher, this, sa, addr_slot);
  }
  // 把地址和套接字选项交给所选实现执行绑定及监听。
  int r = p->listen(sa, opt);
  // 失败时释放尚未交出的实现，负值原样传回绑定流程。
  if (r < 0) {
    delete p;
    return r;
  }

  // 监听成功后由输出对象独占实现，后续接受连接由它负责。
  *sock = ServerSocket(std::unique_ptr<ServerSocketImpl>(p));
  return 0;
}

// 主动端创建传输套接字并启动握手，最终进度由异步连接状态机复查。
int RDMAWorker::connect(const entity_addr_t &addr, const SocketOptions &opts, ConnectedSocket *socket)
{
  // 用同一次类型判断选择实现并决定何时必须具备队列对。
  const bool iwarp = cct->_conf->ms_async_rdma_type == "iwarp";
  // The rdma_cm (connection manager) path and the iwarp socket classes are coupled:
  // only the iwarp classes implement rdma_cm, and they always use it.  Any other
  // pairing leaves a socket half-built -- with ms_async_rdma_cm=true and a non-iwarp
  // type the base ctor skips queue pair / eventfd creation (fd() == -1 on every
  // connection); with an iwarp type and ms_async_rdma_cm=false the cm channel is
  // never set up.  Require the two together and fail fast.
  // 与监听端执行相同的配对检查，拒绝无法完整初始化的组合。
  if (cct->_conf->ms_async_rdma_cm != iwarp) {
    lderr(cct) << __func__ << " ms_async_rdma_cm and ms_async_rdma_type=iwarp must be "
                  "enabled together" << dendl;
    return -EOPNOTSUPP;
  }

  // 主动端可能从未监听，仍须先初始化设备并启动共享轮询。
  ib->init();
  dispatcher->polling_start();

  RDMAConnectedSocketImpl* p;
  // 主动连接管理路径先创建通道，普通路径在构造时就分配队列对。
  if (iwarp) {
    p = new RDMAIWARPConnectedSocketImpl(cct, ib, dispatcher, this);
  } else {
    p = new RDMAConnectedSocketImpl(cct, ib, dispatcher, this);
  }

  // Reject a socket whose construction failed before wiring it up, otherwise it
  // reaches the messenger with fd() == -1.  fd-first so eventfd exhaustion maps to
  // -EMFILE; the non-iwarp qp check then catches a queue pair failure that left a
  // valid eventfd (an iwarp client legitimately has a null qp until its route is
  // resolved, so it is excluded here).
  // 两种实现都必须能向上层报告可读事件，描述符无效统一返回文件数超限。
  if (p->fd() < 0) {
    lderr(cct) << __func__ << " failed to create eventfd (fd limit reached?)" << dendl;
    delete p;
    return -EMFILE;
  }
  // 仅普通路径此时缺少队列对才是构造失败，释放对象并返回输入输出错误。
  if (!iwarp && !p->get_qp()) {
    lderr(cct) << __func__ << " failed to create queue pair" << dendl;
    delete p;
    return -EIO;
  }

  // 普通路径发起握手连接，连接管理路径先发起地址解析。
  int r = p->try_connect(addr, opts);

  // 同步失败时直接析构并传回错误，连接管理实现的析构还要等待关闭标志。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " try connecting failed." << dendl;
    delete p;
    return r;
  }
  // 将对象移入输出套接字，调用方随后监听可读事件并查询连接状态。
  std::unique_ptr<RDMAConnectedSocketImpl> csi(p);
  *socket = ConnectedSocket(std::move(csi));
  return 0;
}

// 从共享池按字节申请发送容量，部分分配时登记剩余数据的重试。
int RDMAWorker::get_reged_mem(RDMAConnectedSocketImpl *o, std::vector<Chunk*> &c, size_t bytes)
{
  // 仅所属线程能修改连接等待标志和本地待发列表。
  ceph_assert(center.in_thread());
  // 返回值是本次追加到向量中的块数，可能为零。
  int r = ib->get_tx_buffers(c, bytes);
  // 用单块容量换算本次取得的字节数，不计向量中已有的块。
  size_t got = ib->get_memory_manager()->get_tx_buffer_size() * r;
  ldout(cct, 30) << __func__ << " need " << bytes << " bytes, reserve " << got << " registered  bytes, inflight " << dispatcher->inflight << dendl;
  // 已领到的块即计入在途数，即使它们只够发送部分数据。
  dispatcher->inflight += r;
  // 容量足够时直接返回块数，不新增重试请求。
  if (got >= bytes)
    return r;

  // 只有提供连接才能把未满足的申请交回事件线程重试。
  if (o) {
    // 重试时连接可能仍带等待标志，避免同一连接重复入队。
    if (!o->is_pending()) {
      pending_sent_conns.push_back(o);
      perf_logger->inc(l_msgr_rdma_pending_sent_conns, 1);
      // 保持标志直到提交完成或遇到不可重试的错误。
      o->set_pending(1);
    }
    // 即使连接已登记，工作线程也可能已被唤醒并从全局列表取走。
    dispatcher->make_pending_worker(this);
  }
  // 返回实际块数，调用方可先投递已复制的前缀。
  return r;
}


// 在所属事件线程重试积压连接，内存再次不足时暂停本轮。
void RDMAWorker::handle_pending_message()
{
  ldout(cct, 20) << __func__ << " pending conns " << pending_sent_conns.size() << dendl;
  // 依次处理本地队首，直到清空列表或有连接需要再次等待。
  while (!pending_sent_conns.empty()) {
    RDMAConnectedSocketImpl *o = pending_sent_conns.front();
    // 先摘下连接但保留等待标志，提交期间再次申请不足不会重复插入。
    pending_sent_conns.pop_front();
    // 直接尝试提交已有积压，无需上层重新传入原始字节。
    ssize_t r = o->submit(false);
    ldout(cct, 20) << __func__ << " sent pending bl socket=" << o << " r=" << r << dendl;
    if (r < 0) {
      // 尚有未投递字节时把连接轮转到队尾，保留等待标志和计数。
      if (r == -EAGAIN) {
        pending_sent_conns.push_back(o);
        // 重新登记本线程并退出，避免反复争抢已耗尽的发送块。
        dispatcher->make_pending_worker(this);
        return ;
      }
      // 其他负值按连接故障通知上层，随后结束本次等待。
      o->fault();
    }
    // 已提交完毕或已报告故障，清除标志使后续申请可重新排队。
    o->set_pending(0);
    perf_logger->dec(l_msgr_rdma_pending_sent_conns, 1);
  }
  // 本线程清空后继续通知下一个等待者，让剩余容量可被其他线程使用。
  dispatcher->notify_pending_workers();
}

// 栈构造时创建共享设备对象和分发器，实际轮询推迟到使用传输时。
RDMAStack::RDMAStack(CephContext *cct)
  : NetworkStack(cct), ib(std::make_shared<Infiniband>(cct)),
    rdma_dispatcher(std::make_shared<RDMADispatcher>(cct, ib))
{
  ldout(cct, 20) << __func__ << " constructing RDMAStack..." << dendl;
  ldout(cct, 20) << " creating RDMAStack:" << this << " with dispatcher:" << rdma_dispatcher.get() << dendl;
}

// 栈析构时按配置撤销设备为大页模式设置的进程环境变量。
RDMAStack::~RDMAStack()
{
  if (cct->_conf->ms_async_rdma_enable_hugepage) {
    unsetenv("RDMAV_HUGEPAGES_SAFE");	//remove env variable on destruction
  }
}

// 为指定编号创建事件工作线程对象，接入栈内同一套收发资源。
Worker* RDMAStack::create_worker(CephContext *c, unsigned worker_id)
{
  auto w = new RDMAWorker(c, worker_id);
  // 在交给网络栈初始化前，同时注入完成分发器和它使用的设备。
  w->set_dispatcher(rdma_dispatcher);
  w->set_ib(ib);
  return w;
}

// 将网络栈构造的事件循环移入新线程，按启动顺序保存句柄。
void RDMAStack::spawn_worker(std::function<void ()> &&func)
{
  threads.emplace_back(std::move(func));
}

// 网络栈停止时按下标等待工作线程结束，完成轮询由分发器另行收尾。
void RDMAStack::join_worker(unsigned i)
{
  // 下标必须已启动且尚未等待过，防止重复回收同一线程。
  ceph_assert(threads.size() > i && threads[i].joinable());
  threads[i].join();
}
