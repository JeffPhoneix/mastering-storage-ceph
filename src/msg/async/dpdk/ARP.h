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
 *
 */

#ifndef CEPH_MSG_ARP_H_
#define CEPH_MSG_ARP_H_

#include <errno.h>

#include <unordered_map>
#include <functional>

#include "msg/async/Event.h"

#include "ethernet.h"
#include "circular_buffer.h"
#include "ip_types.h"
#include "net.h"
#include "Packet.h"

class arp;
template <typename L3>
class arp_for;

// 每种网络层协议通过这个接口向共享的 ARP 分发器登记。
class arp_for_protocol {
 protected:
  // 借用所属接口的分发器，析构时还要访问它。
  arp& _arp;
  // 保存主机序协议号，供销毁时撤销登记。
  uint16_t _proto_num;
 public:
  // 构造即登记，调用者须让分发器活得更久。
  arp_for_protocol(arp& a, uint16_t proto_num);
  // 通过基类释放时也会撤销该协议的映射。
  virtual ~arp_for_protocol();
  // 接管已去掉以太网头的报文，由具体协议校验地址布局。
  virtual int received(Packet p) = 0;
  // 默认不提供散列字段，偏移从原帧起点按字节计算。
  virtual bool forward(forward_hash& out_hash_data, Packet& p, size_t off) { return false; }
};

class interface;

// 每个网络接口用一个 ARP 实例复用以太网协议入口。
class arp {
  // 从所属接口取得本机 MAC，并向各工作线程发布学习结果。
  interface* _netif;
  // 按以太网类型注册 ARP 包的提供函数。
  l3_protocol _proto;
  // 持有接收流订阅，使分发器能持续接收报文。
  subscription<Packet, ethernet_address> _rx_packets;
  // 键是 ARP 负载中的协议类型，值由各子协议自行管理。
  std::unordered_map<uint16_t, arp_for_protocol*> _arp_for_protocol;
  // 请求和应答共用先进先出的待发队列，元素已带目的 MAC。
  circular_buffer<l3_protocol::l3packet> _packetq;
 private:
  // 分流只取各类 ARP 报文共有的头两个字段。
  struct arp_hdr {
    // 硬件类型标识链路层地址格式。
    uint16_t htype;
    // 协议类型决定后续地址应按哪个子协议解释。
    uint16_t ptype;
    // 在副本上转换两个多字节字段，保留原始报文字节。
    arp_hdr ntoh() {
      arp_hdr hdr = *this;
      hdr.htype = ::ntoh(htype);
      hdr.ptype = ::ntoh(ptype);
      return hdr;
    }
    // 生成可写入报文的网络序公共头。
    arp_hdr hton() {
      arp_hdr hdr = *this;
      hdr.htype = ::hton(htype);
      hdr.ptype = ::hton(ptype);
      return hdr;
    }
  };
 public:
  // 将本实例的收发入口绑定到指定接口。
  explicit arp(interface* netif);
  // 以协议类型为键借用处理器指针。
  void add(uint16_t proto_num, arp_for_protocol* afp);
  // 子协议离开前按原键撤销登记。
  void del(uint16_t proto_num);
 private:
  // 发送方硬件地址取自当前接口。
  ethernet_address l2self() { return _netif->hw_address(); }
  // 消费本地帧并按内层协议号分派。
  int process_packet(Packet p, ethernet_address from);
  // 分流阶段保留帧头，返回是否提供了散列输入。
  bool forward(forward_hash& out_hash_data, Packet& p, size_t off);
  // 接口轮询时取走队首，队列空则返回空值。
  std::optional<l3_protocol::l3packet> get_packet();
  // 允许子协议直接使用接口和共享待发队列。
  template <class l3_proto>
  friend class arp_for;
};

// 每个协议实例独立维护下一跳地址缓存和正在等待的报文。
template <typename L3>
class arp_for : public arp_for_protocol {
 public:
  // 本模块的链路层地址固定为以太网地址。
  using l2addr = ethernet_address;
  // 网络地址的宽度和字节序转换由协议类型决定。
  using l3addr = typename L3::address_type;
 private:
  // 上限按单个待解析地址计算，超出时只拒绝新请求。
  static constexpr auto max_waiters = 512;
  // 操作码决定收到的是地址询问还是映射通告。
  enum oper {
    // 请求方广播询问目标协议地址。
    op_request = 1,
    // 应答方用发送者字段公布自己的映射。
    op_reply = 2,
  };
  // 完整报文的地址字段随网络层协议实例化。
  struct arp_hdr {
    // 标识以太网硬件类型。
    uint16_t htype;
    // 标识待解析地址所属的协议。
    uint16_t ptype;
    // 每个硬件地址占用的字节数。
    uint8_t hlen;
    // 每个协议地址占用的字节数。
    uint8_t plen;
    // 转成主机序后用于选择请求或应答分支。
    uint16_t oper;
    // 应答中该字段是要学习的 MAC。
    l2addr sender_hwaddr;
    // 应答中该字段是写入缓存的键。
    l3addr sender_paddr;
    // 回复时改填原请求者的硬件地址。
    l2addr target_hwaddr;
    // 收到请求后用它与本机协议地址比较。
    l3addr target_paddr;

    // 复制后解码类型、操作码和两对地址，单字节长度保持原值。
    arp_hdr ntoh() {
      arp_hdr hdr = *this;
      hdr.htype = ::ntoh(htype);
      hdr.ptype = ::ntoh(ptype);
      hdr.oper = ::ntoh(oper);
      hdr.sender_hwaddr = sender_hwaddr.ntoh();
      hdr.sender_paddr = sender_paddr.ntoh();
      hdr.target_hwaddr = target_hwaddr.ntoh();
      hdr.target_paddr = target_paddr.ntoh();
      return hdr;
    }

    // 组包前按各地址类型的规则编码，避免直接发送主机序整数。
    arp_hdr hton() {
      arp_hdr hdr = *this;
      hdr.htype = ::hton(htype);
      hdr.ptype = ::hton(ptype);
      hdr.oper = ::hton(oper);
      hdr.sender_hwaddr = sender_hwaddr.hton();
      hdr.sender_paddr = sender_paddr.hton();
      hdr.target_hwaddr = target_hwaddr.hton();
      hdr.target_paddr = target_paddr.hton();
      return hdr;
    }
  };
  // 同一下一跳的并发查询共用一份解析状态。
  struct resolution {
    // 每个回调与它要取回的包配对，TCP 输出也可传入空包。
    std::vector<std::pair<resolution_cb, Packet>> _waiters;
    // 保存最近一次重挂的时间事件编号，供学习成功或析构时取消。
    uint64_t timeout_fd;
  };
  // 定时器按地址重发查询，并结束这一轮仍在等待的调用。
  class C_handle_arp_timeout : public EventCallback {
    // 借用解析器以访问事件中心和待解析表。
    arp_for *arp;
    // 保存地址副本，触发时重新定位该项。
    l3addr paddr;
    // 记录创建时是否首查，当前超时处理未据此区分轮次。
    bool first_request;

   public:
    // 时间事件跨越调用栈，按值保留查询目标。
    C_handle_arp_timeout(arp_for *a, l3addr addr, bool first):
        arp(a), paddr(addr), first_request(first) {}
    // 触发时先发下一次查询，再将上一批等待者逐一退回。
    void do_request(uint64_t r) {
      // 即使当前没有等待者，保留的解析项也会继续广播。
      arp->send_query(paddr);
      // 通过地址重新取状态，不跨事件保存散列表迭代器。
      auto &res = arp->_in_progress[paddr];

      // 每个等待者都取回自己的包，空 MAC 随超时错误返回。
      for (auto& p : res._waiters) {
        // 主动建连的 TCP 控制块若仍在等待握手，会据此记录超时并清理。
        p.first(ethernet_address(), std::move(p.second), -ETIMEDOUT);
      }
      // 清空这一批，迟到的应答不会再对它们回调成功。
      res._waiters.clear();
      // 延迟一百万微秒复用当前回调，直到学到地址或解析器析构。
      res.timeout_fd = arp->center->create_time_event(
          1*1000*1000, this);
    }
  };
  friend class C_handle_arp_timeout;

 private:
  // 保存所属 Ceph 上下文，本模板的查表路径未读取它。
  CephContext *cct;
  // 由本工作线程的事件中心安排并取消查询超时。
  EventCenter *center;
  // 初始广播地址充当尚未配置本机地址的标记。
  l3addr _l3self = L3::broadcast_address();
  // 从下一跳协议地址映射到可直接填入帧头的 MAC。
  std::unordered_map<l3addr, l2addr> _table;
  // 只要该键存在，后续等待者就复用已有查询和定时器。
  std::unordered_map<l3addr, resolution> _in_progress;
 private:
  // 用本机地址和待查地址构造 ARP 请求负载。
  Packet make_query_packet(l3addr paddr);
  // 校验完整地址布局后按操作码处理。
  virtual int received(Packet p) override;
  // 仅为明确指向本机的请求生成回复。
  int handle_request(arp_hdr* ah);
  // 经分发器取得接口当前的硬件地址。
  l2addr l2self() { return _arp.l2self(); }
  // 移交已编码的负载，等待以太网层取包。
  void send(l2addr to, Packet &&p);
 public:
  // 首查和定时重查都使用链路层广播。
  void send_query(const l3addr& paddr);
  // 按网络层协议号登记，并预置广播地址的映射。
  explicit arp_for(CephContext *c, arp& a, EventCenter *cen)
      : arp_for_protocol(a, L3::arp_protocol_type()), cct(c), center(cen) {
    _table[L3::broadcast_address()] = ethernet::broadcast_address();
  }
  // 析构时逐项撤销仍引用此实例的定时事件。
  ~arp_for() {
    for (auto && p : _in_progress)
      // 这里只取消计时，没有逐个通知等待者。
      center->delete_time_event(p.second.timeout_fd);
  }
  // 缓存命中和队满都可同步回调，其余请求等待学习或超时。
  void wait(const l3addr& addr, Packet p, resolution_cb cb);
  // 更新缓存并完成仍在等该地址的请求。
  void learn(l2addr l2, l3addr l3);
  // 此处仅声明运行入口，查询由等待路径直接启动。
  void run();
  // 更换本机地址时同步替换缓存中的本地映射。
  void set_self_addr(l3addr addr) {
    // 首次设置时旧键就是构造时预置的广播地址。
    _table.erase(_l3self);
    // 使发往本机新地址的查找可直接命中。
    _table[addr] = l2self();
    // 后续请求的目标检查和发包源地址都使用新值。
    _l3self = addr;
  }
  friend class arp;
};

// 将负载和目的 MAC 一并排队，实际取包由接口轮询驱动。
template <typename L3>
void arp_for<L3>::send(l2addr to, Packet &&p) {
  // 标记外层类型为 ARP，让接口随后补以太网头。
  _arp._packetq.push_back(l3_protocol::l3packet{eth_protocol_num::arp, to, std::move(p)});
}

// 构造询问指定下一跳的请求，返回包持有头部字节。
template <typename L3>
Packet arp_for<L3>::make_query_packet(l3addr paddr) {
  arp_hdr hdr;
  // 填入两层地址的类型及各自字节数，供对端核对布局。
  hdr.htype = ethernet::arp_hardware_type();
  hdr.ptype = L3::arp_protocol_type();
  hdr.hlen = sizeof(l2addr);
  hdr.plen = sizeof(l3addr);
  // 请求中公布本机地址对，供对端定向回复。
  hdr.oper = op_request;
  hdr.sender_hwaddr = l2self();
  hdr.sender_paddr = _l3self;
  // 目标 MAC 尚未解析，目标协议地址才是查询键。
  hdr.target_hwaddr = ethernet::broadcast_address();
  hdr.target_paddr = paddr;
  // 整个头转成网络序后复制进包，局部变量可随函数退出。
  hdr = hdr.hton();
  return Packet(reinterpret_cast<char*>(&hdr), sizeof(hdr));
}

// 请求的外层目的 MAC 也用广播，使同一链路上的目标可见。
template <typename L3>
void arp_for<L3>::send_query(const l3addr& paddr) {
  send(ethernet::broadcast_address(), make_query_packet(paddr));
}

// 本地学习先更新缓存，再把地址交给尚未超时的等待者。
template <typename L3>
void arp_for<L3>::learn(l2addr hwaddr, l3addr paddr) {
  // 即使无人等待也覆盖旧映射，回调中再查询可直接命中。
  _table[paddr] = hwaddr;
  auto i = _in_progress.find(paddr);
  // 仅对已有解析项取消计时并执行回调。
  if (i != _in_progress.end()) {
    auto& res = i->second;
    // 先撤销本轮定时器，避免继续为已知地址广播。
    center->delete_time_event(res.timeout_fd);
    // 逐个移交原包和已知 MAC，零表示地址解析成功。
    for (auto &&p : res._waiters) {
      // TCP 输出回调在此把控制块和目的 MAC 排入待轮询队列。
      p.first(hwaddr, std::move(p.second), 0);
    }
    // 全部通知完毕再移除共享状态。
    _in_progress.erase(i);
  }
}

// 按下一跳合并未命中的查询，并对每个包单独报告结果。
template <typename L3>
void arp_for<L3>::wait(const l3addr& paddr, Packet p, resolution_cb cb) {
  // 先查本地缓存，命中时无需建立计时器。
  auto i = _table.find(paddr);
  if (i != _table.end()) {
    // 同步移交原包，调用者在返回前就可能开始排队输出。
    cb(i->second, std::move(p), 0);
    return ;
  }

  // 区分从未发起查询与上一批已超时但仍在重查的情况。
  auto j = _in_progress.find(paddr);
  auto first_request = j == _in_progress.end();
  // 只有首次查询才在表中创建状态。
  auto& res = first_request ? _in_progress[paddr] : j->second;

  // 同地址后来者沿用剩余等待时间，不另算一秒。
  if (first_request) {
    // 一百万微秒后触发首轮超时，保存编号供提前取消。
    res.timeout_fd = center->create_time_event(
        1*1000*1000, new C_handle_arp_timeout(this, paddr, first_request));
    // 首轮立即排入广播请求，无需等定时器触发。
    send_query(paddr);
  }

  // 单个地址已有 512 个等待者时保留旧队列。
  if (res._waiters.size() >= max_waiters) {
    // 新请求立即拿回原包和忙错误，TCP 输出回调会清除轮询标记并启动重传计时。
    cb(ethernet_address(), std::move(p), -EBUSY);
    return ;
  }

  // 等待期间由解析项持有包，成功或超时时再移动给回调。
  res._waiters.emplace_back(cb, std::move(p));
  return ;
}

// 校验完整头后区分需要本机回答的请求和可学习的应答。
template <typename L3>
int arp_for<L3>::received(Packet p) {
  auto ah = p.get_header<arp_hdr>();
  // 无法取出完整协议头时静默丢弃。
  if (!ah) {
    return 0;
  }
  // 在主机序副本上检查布局并准备可能的回复。
  auto h = ah->ntoh();
  // 任一地址长度与模板类型不符都不能按当前布局处理。
  if (h.hlen != sizeof(l2addr) || h.plen != sizeof(l3addr)) {
    return 0;
  }
  switch (h.oper) {
    // 请求只走目标匹配路径，不在这里学习请求者映射。
    case op_request:
      return handle_request(&h);
    // 应答交给接口向各工作线程投递学习事件。
    case op_reply:
      _arp._netif->arp_learn(h.sender_hwaddr, h.sender_paddr);
      return 0;
    // 未识别的操作码既不更新缓存也不回包。
    default:
      return 0;
  }
}

// 复用解码后的请求头构造定向应答。
template <typename L3>
int arp_for<L3>::handle_request(arp_hdr* ah) {
  // 必须命中本机地址且已脱离初始广播占位状态。
  if (ah->target_paddr == _l3self
      && _l3self != L3::broadcast_address()) {
    // 改为应答并先保存请求者地址，避免被本机字段覆盖。
    ah->oper = op_reply;
    ah->target_hwaddr = ah->sender_hwaddr;
    ah->target_paddr = ah->sender_paddr;
    // 用本机地址对声明目标协议地址对应的 MAC。
    ah->sender_hwaddr = l2self();
    ah->sender_paddr = _l3self;
    // 编码后将应答排给原请求者，随后由接口取走。
    *ah = ah->hton();
    send(ah->target_hwaddr, Packet(reinterpret_cast<char*>(ah), sizeof(*ah)));
  }
  // 不匹配的请求也正常结束，返回值不表示已经发送。
  return 0;
}

#endif /* CEPH_MSG_ARP_H_ */
