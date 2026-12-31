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
 */

#include "net.h"
#include "DPDK.h"
#include "DPDKStack.h"

#include "common/dout.h"
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_dpdk
#undef dout_prefix
#define dout_prefix *_dout << "net "

// 为当前工作线程订阅设备收包流，并向同一队列注册按需封装以太网帧的回调。
interface::interface(CephContext *cct, std::shared_ptr<DPDKDevice> dev, EventCenter *center)
    : cct(cct), _dev(dev),
      // 保存订阅以维持回调关联，设备在安装监听函数后启动接收。
      _rx(_dev->receive(
          // 设备按事件中心编号索引已经建立的本地队列。
          center->get_id(),
          [center, this] (Packet p) {
            // 将整帧交给本接口，保留事件中心供后续判断是否跨线程。
            return dispatch_packet(center, std::move(p));
          }
      )),
      // 缓存端口地址和卸载配置，供组帧和上层协议查询。
      _hw_address(_dev->hw_address()),
      _hw_features(_dev->get_hw_features()) {
  // 从第一个协议开始轮询，回调按值捕获游标并在多次调用间保留进度。
  auto idx = 0u;
  unsigned qid = center->get_id();
  // 设备拉取待发包时才执行回调，捕获的接口必须仍然存活。
  dev->queue_for_cpu(center->get_id()).register_packet_provider([this, idx, qid] () mutable {
    // 空值表示本轮没有可交给设备的帧。
    std::optional<Packet> p;
    // 每次拉取最多检查一轮，避免所有协议都空闲时原地空转。
    for (size_t i = 0; i < _pkt_providers.size(); i++) {
      // 无论是否取到包都推进游标，让下次查询从后继协议开始。
      auto l3p = _pkt_providers[idx++]();
      // 访问末项后立即回绕，即使这次成功返回也不会留下越界下标。
      if (idx == _pkt_providers.size())
        idx = 0;
      // 首个有数据的协议占用本次发送机会。
      if (l3p) {
        // 从可选值接管负载及其下一跳信息。
        auto l3pv = std::move(*l3p);
        // 在原负载前腾出以太网头，保留已有的上层报文。
        auto eh = l3pv.p.prepend_header<eth_hdr>();
        // 目的地址取协议给出的下一跳，跨网段时可以是网关的地址。
        eh->dst_mac = l3pv.to;
        // 用本端口地址标明发送方。
        eh->src_mac = _hw_address;
        // 由供包方给出的类型决定对端如何解释负载。
        eh->eth_proto = uint16_t(l3pv.proto_num);
        // 所有字段填好后统一转为线上字节序。
        *eh = eh->hton();
        ldout(this->cct, 10) << "=== tx === proto " << std::hex << uint16_t(l3pv.proto_num)
                       << " " << _hw_address << " -> " << l3pv.to
                       << " length " << std::dec << l3pv.p.len() << dendl;
        // 这里只把完整帧交回队列，设备还可能将其回送到本机接收流。
        p = std::move(l3pv.p);
        return p;
      }
    }
    // 没有协议注册或整轮均无包时，让设备结束本次拉取。
    return p;
  });
}

// 为一种以太网类型绑定转发字段提取函数和本地收包函数。
subscription<Packet, ethernet_address> interface::register_l3(
    eth_protocol_num proto_num,
    std::function<int (Packet p, ethernet_address from)> next,
    std::function<bool (forward_hash&, Packet& p, size_t)> forward)
{
  // 按主机序类型号原地构造表项，避免移动内部地址固定的流。
  auto i = _proto_map.emplace(std::piecewise_construct, std::make_tuple(uint16_t(proto_num)), std::forward_as_tuple(std::move(forward)));
  // 重复注册会沿用旧表项，因此直接断言失败，禁止覆盖原订阅。
  ceph_assert(i.second);
  // 从插入结果取得实际驻留在表内的流。
  l3_rx_stream& l3_rx = i.first->second;
  // 启动监听并把订阅交给协议对象保存，后续投递通过它找到回调。
  return l3_rx.packet_stream.listen(std::move(next));
}

// 让设备按重定向表选择工作线程，供重组报文和主动连接选端口使用。
unsigned interface::hash2cpu(uint32_t hash) {
  return _dev->hash2cpu(hash);
}

// 借用设备选定的密钥，使软件计算与端口配置使用同一组字节。
const rss_key_type& interface::rss_key() const {
  return _dev->rss_key();
}

// 返回硬件队列数，单队列时主动连接无需按哈希筛选源端口。
uint16_t interface::hw_queues_count() const {
  return _dev->hw_queues_count();
}

// 跨线程事件持有完整帧，目标事件中心执行时再进入该队列的接收流。
class C_handle_l2forward : public EventCallback {
  // 延长设备对象寿命，事件中心本身仍由外部管理。
  std::shared_ptr<DPDKDevice> sdev;
  // 引用源线程的在途数，目标回调会写回它，计数操作没有原子保护。
  unsigned &queue_depth;
  // 等待投递时仍需保留以太网头供目标接口解析。
  Packet p;
  // 目标工作线程编号也用作设备队列下标。
  unsigned dst;

 public:
  // 复制设备引用并移入报文，源线程计数的存储须活到回调结束。
  C_handle_l2forward(std::shared_ptr<DPDKDevice> &p, unsigned &qd, Packet pkt, unsigned target)
      : sdev(p), queue_depth(qd), p(std::move(pkt)), dst(target) {}
  // 目标线程消费一次性事件，事件参数不参与选队列。
  void do_request(uint64_t fd) {
    // 在目标队列同步调用收包函数，返回时上层可能仍持有包数据。
    sdev->l2receive(dst, std::move(p));
    // 接收调用返回才归还转发名额，与报文底层内存释放分开。
    queue_depth--;
    // 事件自行销毁，释放持有的设备引用。
    delete this;
  }
};

// 把整帧投递给目标工作线程，同时将原始缓冲区的释放安排回源事件中心。
void interface::forward(EventCenter *source, unsigned target, Packet p) {
  // 每个发起线程各有一个计数，同一线程发往不同目标的事件共用额度。
  static __thread unsigned queue_depth;

  // 计数达到一千时直接让参数包析构，本层没有等待队列或重试。
  if (queue_depth < 1000) {
    // 先计入在途事件，正常路径由目标回调递减。
    queue_depth++;
    // FIXME: need ensure this event not be called after EventCenter destruct
    // 目标事件中心的外部锁保护入队和事件计数，不保护这里的在途数或两端中心的寿命。
    _dev->workers[target]->center.dispatch_event_external(
        // 包装原释放器，使最后一次释放通过源事件中心执行。
        new C_handle_l2forward(_dev, queue_depth, std::move(p.free_on_cpu(source)), target));
  }
}

// 按以太网类型选择协议，决定整帧转交其他线程还是本地剥头投递。
int interface::dispatch_packet(EventCenter *center, Packet p) {
  // 从包首取得完整帧头，长度不足时跳过整个分发流程。
  auto eh = p.get_header<eth_hdr>();
  if (eh) {
    // 将线上类型号还原为注册表使用的主机序键。
    auto i = _proto_map.find(ntoh(eh->eth_proto));
    auto hwrss = p.rss_hash();
    if (hwrss) {
      ldout(cct, 10) << __func__ << " === rx === proto " << std::hex << ::ntoh(eh->eth_proto)
                     << " "<< eh->src_mac.ntoh() << " -> " << eh->dst_mac.ntoh()
                     << " length " << std::dec << p.len() << " rss_hash " << *p.rss_hash() << dendl;
    } else {
      ldout(cct, 10) << __func__ << " === rx === proto " << std::hex << ::ntoh(eh->eth_proto)
                     << " "<< eh->src_mac.ntoh() << " -> " << eh->dst_mac.ntoh()
                     << " length " << std::dec << p.len() << dendl;
    }
    // 未注册的类型直接丢弃，不尝试按其他协议解析。
    if (i != _proto_map.end()) {
      l3_rx_stream& l3 = i->second;
      // 设备没有软件重定向表时直接返回当前编号，有表时现有断言会先于取哈希执行。
      auto fw = _dev->forward_dst(center->get_id(), [&p, &l3, this] () {
        // 只有设备调用这个函数时才为选队列取哈希。
        auto hwrss = p.rss_hash();
        // 可选值存在就采用硬件结果，数值为零也有效。
        if (hwrss) {
          return *hwrss;
        } else {
          // 缺少硬件结果时由协议按包头顺序提供散列输入。
          forward_hash data;
          // 偏移以字节计，跳过仍保留在包内的以太网头。
          if (l3.forward(data, p, sizeof(eth_hdr))) {
            // 用设备密钥和已填入的字段计算软件散列。
            return toeplitz_hash(rss_key(), data);
          }
          // 协议拒绝提供字段时返回散列值零，队列选择仍由设备决定。
          return 0u;
        }
      });
      // 目标不同就保留帧头，目标队列会重新走二层接收入口。
      if (fw != center->get_id()) {
        ldout(cct, 1) << __func__ << " forward to " << fw << dendl;
        // 移交后本线程不再向协议流递送同一份包。
        forward(center, fw, std::move(p));
      } else {
        // 本地处理先复制并转换帧头，裁剪后不再依赖原头指针。
        auto h = eh->ntoh();
        // 单独保存源地址，供上层学习发送方的地址映射。
        auto from = h.src_mac;
        // 使协议回调看到的零偏移直接指向三层头。
        p.trim_front(sizeof(*eh));
        // avoid chaining, since queue length is unlimited
        // drop instead.
        // 只对已启动的流投递，订阅存活由协议对象保证。
        if (l3.ready()) {
          // 同步返回协议回调的整数结果，设备的二层入口没有继续转发这个返回值。
          return l3.packet_stream.produce(std::move(p), from);
        }
      }
    }
  }
  // 短帧、未知类型、未就绪和已转交都能返回零，不能据此判断交付成功。
  return 0;
}

// 用一次性事件将学到的邻居地址对带到指定工作线程。
class C_arp_learn : public EventCallback {
  // 工作线程由设备侧管理，事件仅借用其地址。
  DPDKWorker *worker;
  // 解析成功后交给等待者的下一跳硬件地址。
  ethernet_address l2_addr;
  // 用作各线程本地邻居表的查找键。
  ipv4_address l3_addr;

 public:
  // 为每个事件复制地址对，避免借用已经离开接收路径的包头。
  C_arp_learn(DPDKWorker *w, ethernet_address l2, ipv4_address l3)
      : worker(w), l2_addr(l2), l3_addr(l3) {}
  // 在目标事件中心更新该线程自己的解析状态。
  void do_request(uint64_t id) {
    // 学习路径会取消对应超时并用成功状态唤起已有等待者。
    worker->arp_learn(l2_addr, l3_addr);
    // 处理完成后释放本次通知对象。
    delete this;
  }
};

// 将邻居学习结果分别投递给设备的所有工作线程。
void interface::arp_learn(ethernet_address l2, ipv4_address l3)
{
  // 逐个覆盖本地和其他工作线程，各自可能都有同一地址的待发包。
  for (auto &&w : _dev->workers) {
    // 返回时仅已提交事件，各线程更新缓存的时刻可以不同。
    w->center.dispatch_event_external(
        new C_arp_learn(w, l2, l3));
  }
}

// 构造协议适配器时先接入发送轮询，接收订阅由协议另行建立。
l3_protocol::l3_protocol(interface* netif, eth_protocol_num proto_num, packet_provider_type func)
    : _netif(netif), _proto_num(proto_num)  {
  // 将供包函数移入接口列表，由设备需要更多发送帧时调用。
  _netif->register_packet_provider(std::move(func));
}

// 用构造时保存的类型号将本地接收和转发查询绑定到同一表项。
subscription<Packet, ethernet_address> l3_protocol::receive(
    std::function<int (Packet, ethernet_address)> rx_fn,
    std::function<bool (forward_hash &h, Packet &p, size_t s)> forward) {
  // 两个回调交由接口保存，调用方接管返回的订阅。
  return _netif->register_l3(_proto_num, std::move(rx_fn), std::move(forward));
};
