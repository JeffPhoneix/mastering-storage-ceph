// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
/*
 * This file is open source software, licensed to you under the terms
 * of the Apache License, Version 2.0 (the "License").  See the NOTICE file
 * distributed with this work for additional information regarding copyright
 * ownership.  You may not use this file except in compliance with the License.
 *
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * Copyright (C) 2014 Cloudius Systems, Ltd.
 */
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <memory>
#include <sys/types.h>
#include <sys/stat.h>
#include <unistd.h>

#include <tuple>

#include "common/ceph_argparse.h"
#include "dpdk_rte.h"
#include "DPDKStack.h"
#include "DPDK.h"
#include "IP.h"
#include "TCP-Stack.h"

#include "common/dout.h"
#include "include/ceph_assert.h"
#include "common/Cond.h"

#define dout_subsys ceph_subsys_dpdk
#undef dout_prefix
#define dout_prefix *_dout << "dpdkstack "

// 将环境抽象层要求的线程入口适配到网络栈保存的工作函数。
static int dpdk_thread_adaptor(void* f)
{
  // 参数指向栈内保存的函数对象，调用持续到工作循环退出。
  (*static_cast<std::function<void ()>*>(f))();
  return 0;
}

// 先共享端口，再逐队列就绪，最后由零号线程启动端口。
void DPDKWorker::initialize()
{
  // 静态阶段由本轮所有工作线程共用，区分设备发布和端口启动。
  static enum {
    WAIT_DEVICE_STAGE,
    WAIT_PORT_FIN_STAGE,
    DONE
  } create_stage = WAIT_DEVICE_STAGE;
  // 同一把锁保护阶段切换、队列计数和最后一次共享引用清理。
  static ceph::mutex lock = ceph::make_mutex("DPDKStack::lock");
  // 多个等待条件共用通知，醒来时各自重新检查谓词。
  static ceph::condition_variable cond;
  // 建队时递增，取得各自的设备引用后再递减至零。
  static unsigned queue_init_done = 0;
  // 本轮需要到达屏障的线程数来自异步线程配置。
  static unsigned cores = 0;
  // 初始化期间暂持设备，之后由各线程的实现对象接续持有。
  static std::shared_ptr<DPDKDevice> sdev;

  // 事件中心编号同时用作设备队列和工作线程表的下标。
  unsigned i = center.get_id();
  // 只有零号线程执行端口配置，其余线程等待设备发布。
  if (i == 0) {
    // Hardcoded port index 0.
    // TODO: Inherit it from the opts
    cores = cct->_conf->ms_async_op_threads;
    // 按配置的端口号、线程数、接收合并和流控选项创建设备。
    std::unique_ptr<DPDKDevice> dev = create_dpdk_net_device(
        cct, cores, cct->_conf->ms_dpdk_port_id,
        cct->_conf->ms_dpdk_lro,
        cct->_conf->ms_dpdk_hw_flow_control);
    // 将唯一所有权转为共享所有权，预留各线程登记位置。
    sdev = std::shared_ptr<DPDKDevice>(dev.release());
    sdev->workers.resize(cores);
    ldout(cct, 1) << __func__ << " using " << cores << " cores " << dendl;

    // 在锁内推进阶段，使等待者取锁后能看到设备及已扩容的表。
    std::lock_guard l{lock};
    create_stage = WAIT_PORT_FIN_STAGE;
    // 唤醒全部等待建队的线程，零号线程也要建立自己的队列。
    cond.notify_all();
  } else {
    // 等待时释放锁，让零号线程能发布设备并发出通知。
    std::unique_lock l{lock};
    // 阶段已越过初始值时可直接继续，避免错过先前的通知。
    cond.wait(l, [] { return create_stage > WAIT_DEVICE_STAGE; });
  }
  // 两条初始化路径在此汇合，后续建队必须已有共享设备。
  ceph_assert(sdev);
  // 每个工作线程必须有对应的硬件队列。
  if (i < sdev->hw_queues_count()) {
    // 在所属事件中心创建队列对及其轮询器。
    auto qp = sdev->init_local_queue(cct, &center, cct->_conf->ms_dpdk_hugepages, i);
    std::map<unsigned, float> cpu_weights;
    // 按硬件队列数跨步枚举额外线程，但循环实际写入的键始终是本线程编号。
    for (unsigned j = sdev->hw_queues_count() + i % sdev->hw_queues_count();
         j < cores; j+= sdev->hw_queues_count())
      cpu_weights[i] = 1;
    // 配置值覆盖本线程先前的权重，映射中仍只有本线程。
    cpu_weights[i] = cct->_conf->ms_dpdk_hw_queue_weight;
    // 仅含自身时跳过代理表和代理发包来源的建立。
    qp->configure_proxies(cpu_weights);
    // 把队列所有权交给设备后才允许将它计入就绪数。
    sdev->set_local_queue(i, std::move(qp));
    // 并发建队的线程在锁内累加，避免丢失任一到达通知。
    std::lock_guard l{lock};
    ++queue_init_done;
    // 让等待全部队列就绪的零号线程复查计数。
    cond.notify_all();
  } else {
    // auto master = qid % sdev->hw_queues_count();
    // sdev->set_local_queue(create_proxy_net_device(master, sdev.get()));
    // 超出硬件队列数的代理路径未启用，此处直接终止。
    ceph_abort();
  }
  // 端口启动也只允许零号线程执行一次。
  if (i == 0) {
    {
      // 持锁核对到达数，等待期间释放锁供其他线程登记。
      std::unique_lock l{lock};
      // 目标是全部工作线程，其他线程要等端口完成后才会递减。
      cond.wait(l, [] { return queue_init_done >= cores; });
    }

    // 离开计数锁后启动端口并检查链路，失败时终止初始化。
    if (sdev->init_port_fini() < 0) {
      lderr(cct) << __func__ << " init_port_fini failed " << dendl;
      ceph_abort();
    }
    // 重新取锁发布完成阶段，其他线程才可建立协议栈。
    std::lock_guard l{lock};
    create_stage = DONE;
    // 唤醒等待端口启动的全部线程。
    cond.notify_all();
  } else {
    // 等待时释放锁，重新取锁后确认端口已进入完成阶段。
    std::unique_lock  l{lock};
    cond.wait(l, [&] { return create_stage > WAIT_PORT_FIN_STAGE; });
  }

  // 记录本线程入口，供跨线程转发和 ARP 学习事件定位。
  sdev->workers[i] = this;
  // 在端口可用后建立本地接口和 IPv4 栈，各自持有设备引用。
  _impl = std::unique_ptr<DPDKWorker::Impl>(
          new DPDKWorker::Impl(cct, i, &center, sdev));
  {
    // 在同一把锁内裁定最后一个完成本地初始化的线程。
    std::lock_guard l{lock};
    // 所有实现对象均已接手设备后，才允许重置共享阶段。
    if (!--queue_init_done) {
      create_stage = WAIT_DEVICE_STAGE;
      // 仅释放初始化用的引用，设备仍由本轮各线程共享。
      sdev.reset();
    }
  }
}

// 同一下标的主机地址、网关和掩码构成一组配置。
using AvailableIPAddress = std::tuple<std::string, std::string, std::string>;
// 将三列配置按位置配对，此步只检查数量。
static bool parse_available_address(
        const std::string &ips, const std::string &gates,
	const std::string &masks, std::vector<AvailableIPAddress> &res)
{
  std::vector<std::string> ip_vec, gate_vec, mask_vec;
  // 分别拆出各列，保留相同的配置顺序。
  string_to_vec(ip_vec, ips);
  string_to_vec(gate_vec, gates);
  string_to_vec(mask_vec, masks);
  // 主机地址为空或三列不等长时无法安全地按下标组合。
  if (ip_vec.empty() || ip_vec.size() != gate_vec.size() || ip_vec.size() != mask_vec.size())
    return false;

  // 将每一组追加到结果中，当前初始化只消费首组。
  for (size_t i = 0; i < ip_vec.size(); ++i) {
    res.push_back(AvailableIPAddress{ip_vec[i], gate_vec[i], mask_vec[i]});
  }
  return true;
}

// 此辅助函数按主机地址寻找首个匹配项，当前监听路径未调用它。
static bool match_available_address(const std::vector<AvailableIPAddress> &avails,
                                    const entity_addr_t &ip, int &res)
{
  // 按配置顺序逐项尝试解析主机地址。
  for (size_t i = 0; i < avails.size(); ++i) {
    entity_addr_t addr;
    auto a = std::get<0>(avails[i]).c_str();
    // 单项格式错误时跳过，仍可匹配后续配置。
    if (!addr.parse(a))
      continue;
    // 只按主机匹配，成功后通过输出参数交回配置下标。
    if (addr.is_same_host(ip)) {
      res = i;
      return true;
    }
  }
  // 全部失配时没有可供使用的新下标。
  return false;
}

// 把本地二层接口、共享设备和 IPv4 协议栈绑定到同一事件中心。
DPDKWorker::Impl::Impl(CephContext *cct, unsigned i, EventCenter *c, std::shared_ptr<DPDKDevice> dev)
    : id(i), _netif(cct, dev, c), _dev(dev), _inet(cct, c, &_netif)
{
  std::vector<AvailableIPAddress> tuples;
  // 一次取出主机、网关和掩码三列，避免按不同下标配置路由。
  bool parsed = parse_available_address(cct->_conf.get_val<std::string>("ms_dpdk_host_ipv4_addr"),
                                        cct->_conf.get_val<std::string>("ms_dpdk_gateway_ipv4_addr"),
                                        cct->_conf.get_val<std::string>("ms_dpdk_netmask_ipv4_addr"), tuples);
  // 没有完整配置组时终止，不能继续访问首项。
  if (!parsed) {
    lderr(cct) << __func__ << " no available address "
               << cct->_conf.get_val<std::string>("ms_dpdk_host_ipv4_addr") << ", "
               << cct->_conf.get_val<std::string>("ms_dpdk_gateway_ipv4_addr") << ", "
               << cct->_conf.get_val<std::string>("ms_dpdk_netmask_ipv4_addr") << ", "
               << dendl;
    ceph_abort();
  }
  // 各线程都选首组，设置本机地址也会更新本地 ARP 映射。
  _inet.set_host_address(ipv4_address(std::get<0>(tuples[0])));
  // 跨网段发送时以这个网关作为待解析的下一跳。
  _inet.set_gw_address(ipv4_address(std::get<1>(tuples[0])));
  // 掩码供 IPv4 判断目标是否直连。
  _inet.set_netmask_address(ipv4_address(std::get<2>(tuples[0])));
}

// 本地协议栈退出时撤下本线程独占的收发队列。
DPDKWorker::Impl::~Impl()
{
  // 清空设备中的对应槽位，触发队列析构及接收回收。
  _dev->unset_local_queue(id);
}

// 用本工作线程的 IPv4 栈创建监听套接字。
int DPDKWorker::listen(entity_addr_t &sa,
		       unsigned addr_slot,
		       const SocketOptions &opt,
                       ServerSocket *sock)
{
  // 仅接受 IPv4 且必须有可接收套接字的输出位置。
  ceph_assert(sa.get_family() == AF_INET);
  ceph_assert(sock);

  ldout(cct, 10) << __func__ << " addr " << sa << dendl;
  // vector<AvailableIPAddress> tuples;
  // bool parsed = parse_available_address(cct->_conf->ms_dpdk_host_ipv4_addr,
  //                                       cct->_conf->ms_dpdk_gateway_ipv4_addr,
  //                                       cct->_conf->ms_dpdk_netmask_ipv4_addr, tuples);
  // if (!parsed) {
  //   lderr(cct) << __func__ << " no available address "
  //              << cct->_conf->ms_dpdk_host_ipv4_addr << ", "
  //              << cct->_conf->ms_dpdk_gateway_ipv4_addr << ", "
  //              << cct->_conf->ms_dpdk_netmask_ipv4_addr << ", "
  //              << dendl;
  //   return -EINVAL;
  // }
  // int idx;
  // parsed = match_available_address(tuples, sa, idx);
  // if (!parsed) {
  //   lderr(cct) << __func__ << " no matched address for " << sa << dendl;
  //   return -EINVAL;
  // }
  // _inet.set_host_address(ipv4_address(std::get<0>(tuples[idx])));
  // _inet.set_gw_address(ipv4_address(std::get<1>(tuples[idx])));
  // _inet.set_netmask_address(ipv4_address(std::get<2>(tuples[idx])));
  // 按端口监听并保留地址类型及槽号，原样返回注册结果。
  return tcpv4_listen(_impl->_inet.get_tcp(), sa.get_port(), opt, sa.get_type(),
		      addr_slot, sock);
}

// 发起用户态 TCP 连接，完成状态由上层随后查询。
int DPDKWorker::connect(const entity_addr_t &addr, const SocketOptions &opts, ConnectedSocket *socket)
{
  // ceph_assert(addr.get_family() == AF_INET);
  // 此处只传入目的地址和输出套接字，未转交套接字选项。
  int r =  tcpv4_connect(_impl->_inet.get_tcp(), addr, socket);
  ldout(cct, 10) << __func__ << " addr " << addr << dendl;
  // 成功表示已取得连接封装，异步连接仍需检查握手结果。
  return r;
}

// 保存工作函数，再委托环境抽象层主线程启动对应逻辑核。
void DPDKStack::spawn_worker(std::function<void ()> &&func)
{
  // create a extra master thread
  //
  // 远端入口持有元素地址，预留容量内追加不会移动已有元素。
  funcs.push_back(std::move(func));
  int r = 0;
  // 首次调用启动主线程，已初始化时返回正值也可继续。
  r = eal.start();
  // 核心配置等启动错误使整个网络栈无法继续初始化。
  if (r < 0) {
    lderr(cct) << __func__ << " start dpdk rte failed, r=" << r << dendl;
    ceph_abort();
  }
  // if eal.start already called by NVMEDevice, we will select 1..n
  // cores
  // 用已登记函数数目作为从一开始的工作核序号。
  unsigned nr_worker = funcs.size();
  // 此断言核对逻辑核总数，下面的枚举只遍历工作核。
  ceph_assert(rte_lcore_count() >= nr_worker);
  unsigned core_id;
  // 按枚举顺序找到本次要启动的工作核。
  RTE_LCORE_FOREACH_WORKER(core_id) {
    if (--nr_worker == 0) {
      break;
    }
  }
  // 传递函数对象地址，实际执行由远端适配器完成。
  void *adapted_func = static_cast<void*>(&funcs.back());
  // 调用者等待主线程完成启动操作，工作循环可继续异步运行。
  eal.execute_on_master([adapted_func, core_id, this]() {
    // 在选出的逻辑核上运行网络工作函数。
    int r = rte_eal_remote_launch(dpdk_thread_adaptor, adapted_func, core_id);
    // 远端启动失败会使初始化屏障缺员，因此直接终止。
    if (r < 0) {
      lderr(cct) << __func__ << " remote launch failed, r=" << r << dendl;
      ceph_abort();
    }
  });
}

// 按工作线程编号等待逻辑核退出，最后再停止主线程。
void DPDKStack::join_worker(unsigned i)
{
  // 通过主线程同步执行等待，返回前引用的下标仍然有效。
  eal.execute_on_master([&]() {
    // 此处假定工作核从一开始连续编号，未重新枚举启动时的核号。
    rte_eal_wait_lcore(i+1);
  });
  // 按顺序回收至最后一个线程时停止并等待环境主线程退出。
  if (i+1 == get_num_worker())
    eal.stop();
}
