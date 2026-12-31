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

#include "common/perf_counters.h"

#include "capture.h"
#include "IP.h"
#include "toeplitz.h"

#include "common/dout.h"
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_dpdk
#undef dout_prefix
#define dout_prefix *_dout << "dpdk "

std::ostream& operator<<(std::ostream& os, const ipv4_address& a) {
  auto ip = a.ip;
  return os << ((ip >> 24) & 0xff) << "." << ((ip >> 16) & 0xff)
            << "." << ((ip >> 8) & 0xff) << "." << ((ip >> 0) & 0xff);
}

// 超时扫描以首个到达的分片为起点，保留期限为三十秒。
utime_t ipv4::_frag_timeout = utime_t(30, 0);
// 为按字节估算的回收目标提供类外定义。
constexpr uint32_t ipv4::_frag_low_thresh;
// 超过高水位才触发按到达顺序淘汰。
constexpr uint32_t ipv4::_frag_high_thresh;

// 由事件中心调用同一个回调对象，逐次扫描该协议栈的重组表。
class C_handle_frag_timeout : public EventCallback {
  // 只借用所属协议栈，回调执行期间该实例必须存活。
  ipv4 *_ipv4;

 public:
  // 构造时绑定重组表所属的实例。
  C_handle_frag_timeout(ipv4 *i): _ipv4(i) {}
  // 一次事件扫描整张年龄表，无需用事件编号定位单个分片。
  void do_request(uint64_t fd_or_id) {
    // 超期删除和后续事件安排都由协议栈决定。
    _ipv4->frag_timeout();
  }
};

enum {
  l_dpdk_qp_first = 99000,
  l_dpdk_total_linearize_operations,
  l_dpdk_qp_last
};

// 按报文布局读取回显头，以便在原包上构造回复。
struct icmp_hdr {
  // 这里只区分回显请求和回复两种类型。
  enum class msg_type : uint8_t {
    // 回复沿用请求中的标识、序号和数据。
    echo_reply = 0,
    // 仅此类型会触发本地回显。
    echo_request = 8,
  };
  // 首字节决定是否进入回显分支。
  msg_type type;
  // 构造回显回复时将代码置零。
  uint8_t code;
  // 校验范围包括回显头和随后的数据。
  uint16_t csum;
  // 回显标识和序号占用这四字节，回复时原样保留。
  uint32_t rest;
} __attribute__((packed));

// 将接口的 IPv4 收发回调绑定到当前事件中心使用的协议栈。
ipv4::ipv4(CephContext *c, EventCenter *cen, interface* netif)
  : cct(c), center(cen), _netif(netif), _global_arp(netif),
    // 让 IPv4 地址解析复用同一接口上的 ARP 协议入口。
    _arp(c, _global_arp, cen),
    // 地址配置前主机、网关和掩码均为零。
    _host_address(0), _gw_address(0), _netmask(0),
    // 接口轮询到 IPv4 时才拉取一个待发包。
    _l3(netif, eth_protocol_num::ipv4, [this] { return get_packet(); }),
    _rx_packets(
      // 分别注册去掉以太网头后的接收入口和保留帧头时的分流入口。
      _l3.receive(
        [this] (Packet p, ethernet_address ea) {
          // 转移包所有权，同时保留上一跳的物理地址供学习。
          return handle_received_packet(std::move(p), ea);
        },
        [this] (forward_hash& out_hash_data, Packet& p, size_t off) {
          // 按接口给出的帧内偏移读取地址，供软件计算分流哈希。
          return forward(out_hash_data, p, off);
        }
      )
    ),
    // 两个协议适配器构造时各自注册待发包来源。
    _tcp(*this, cen), _icmp(c, *this),
    // 按报头中的八位协议号查找本实例的接收处理器。
    _l4({{ uint8_t(ip_protocol_num::tcp), &_tcp },
         { uint8_t(ip_protocol_num::icmp), &_icmp }}),
    // 默认不截获报文，后续可安装单个过滤器。
    _packet_filter(nullptr)
{
  PerfCountersBuilder plb(cct, "ipv4", l_dpdk_qp_first, l_dpdk_qp_last);
  plb.add_u64_counter(l_dpdk_total_linearize_operations, "dpdk_ip_linearize_operations", "DPDK IP Packet linearization operations");
  perf_logger = plb.create_perf_counters();
  cct->get_perfcounters_collection()->add(perf_logger);
  // 此处只创建回调对象，尚未向事件中心登记定时事件。
  frag_handler = new C_handle_frag_timeout(this);
}

// 为接口的软件分流填充哈希输入，此时包仍含以太网头。
bool ipv4::forward(forward_hash& out_hash_data, Packet& p, size_t off)
{
  // 调用路径须能读出固定首部，下面直接使用返回指针。
  auto iph = p.get_header<ip_hdr>(off);

  // 源、目的地址直接按报文中的网络序加入，顺序与入站流一致。
  out_hash_data.push_back(iph->src_ip.ip);
  out_hash_data.push_back(iph->dst_ip.ip);

  // 分片标志和偏移要在主机序副本上判断。
  auto h = iph->ntoh();
  // 协议号决定能否继续提取端口。
  auto l4 = _l4[h.ip_proto];
  // 没有对应处理器时只保留地址对。
  if (l4) {
    // 首片即使含有端口也要与后续片使用相同的地址哈希。
    if (h.mf() == false && h.offset() == 0) {
      // This IP datagram is atomic, forward according to tcp connection hash
      // 此处按固定首部跳到传输层，未按 IHL 增加选项长度。
      l4->forward(out_hash_data, p, off + sizeof(ip_hdr));
    }
    // else forward according to ip fields only
  }
  // 返回真允许接口计算哈希，未在此投递报文。
  return true;
}

// 接收去掉帧头的包，丢弃、暂存和交给上层均可返回零。
int ipv4::handle_received_packet(Packet p, ethernet_address from)
{
  // 只要求固定首部连续，跨内存段时由包对象合并。
  auto iph = p.get_header<ip_hdr>(0);
  // 连固定首部都取不到时直接结束本包处理。
  if (!iph) {
    return 0;
  }

  // Skip checking csum of reassembled IP datagram
  // 仅在硬件未代验且不是本地重组转入的包时做软件验算。
  if (!get_hw_features().rx_csum_offload && !p.offload_info_ref().reassembled) {
    checksummer csum;
    // 连同原校验字段累加固定首部，未覆盖可选字段。
    csum.sum(reinterpret_cast<char*>(iph), sizeof(*iph));
    // 反码非零表示验算未通过，不再学习地址或投递。
    if (csum.get() != 0) {
      return 0;
    }
  }

  // 保留包内网络序字节，后续长度和地址判断使用主机序副本。
  auto h = iph->ntoh();
  // 总长度含本片的 IP 首部，单位为字节。
  unsigned ip_len = h.len;
  // IHL 以四字节为单位，裁剪前换算成字节。
  unsigned ip_hdr_len = h.ihl * 4;
  // 实收长度可能包含链路层填充。
  unsigned pkt_len = p.len();
  // 将片偏移还原为相对原始负载起点的字节数。
  auto offset = h.offset();

  ldout(cct, 10) << __func__ << " get " << std::hex << int(h.ip_proto)
                 << std::dec << " packet from "
                 << h.src_ip << " -> " << h.dst_ip << " id=" << h.id
                 << " ip_len=" << ip_len << " ip_hdr_len=" << ip_hdr_len
                 << " pkt_len=" << pkt_len << " offset=" << offset << dendl;

  // 实收有余时按声明长度截尾，避免填充进入传输层。
  if (pkt_len > ip_len) {
    // Trim extra data in the packet beyond IP total length
    p.trim_back(pkt_len - ip_len);
  // 实收不足时不能用后续分片补齐本片缺失的字节。
  } else if (pkt_len < ip_len) {
    // Drop if it contains less than IP total length
    return 0;
  }
  // Drop if the reassembled datagram will be larger than maximum IP size
  // 将本片含头长度与负载偏移相加，排除超出 IPv4 长度上限的范围。
  if (offset + p.len() > ip_packet_len_max) {
    return 0;
  }

  // FIXME: process options
  // 只从同网段且非本机的源地址学习，避免给远端主机记入网关的物理地址。
  if (in_my_netmask(h.src_ip) && h.src_ip != _host_address) {
    ldout(cct, 20) << __func__ << " learn mac " << from << " with " << h.src_ip << dendl;
    // 目的地址筛选前即可用上一跳地址更新解析表。
    _arp.learn(from, h.src_ip);
  }

  // 过滤器先于本机地址匹配和分片重组运行。
  if (_packet_filter) {
    bool handled = false;
    // 传入原包和主机序首部副本，由引用参数带回是否已接管。
    _packet_filter->handle(p, &h, from, handled);
    // 已接管则停止默认处理，避免再向传输层交付一次。
    if (handled) {
      return 0;
    }
  }

  // 未被截获的非本机报文在这里丢弃。
  if (h.dst_ip != _host_address) {
    // FIXME: forward
    return 0;
  }

  // Does this IP datagram need reassembly
  auto mf = h.mf();
  // 末片的 MF 已清零，仍须靠非零偏移识别它。
  if (mf == true || offset != 0) {
    // 先按已有占用执行回收，新片的增量要等合并后才计入。
    frag_limit_mem();
    // 以两端地址、标识和协议区分同时在途的数据报。
    auto frag_id = ipv4_frag_id{h.src_ip, h.dst_ip, h.id, h.ip_proto};
    // 同一键的乱序分片共用一份重组状态。
    auto& frag = _frags[frag_id];
    // 即使末片最先到达，也要记住已见到结束边界。
    if (mf == false) {
      frag.last_frag_received = true;
    }
    // This is a newly created frag_id
    // 新条目尚未记账，只在第一次收到时登记年龄。
    if (frag.mem_size == 0) {
      // 队尾放最新条目，后续片不刷新淘汰顺序。
      _frags_age.push_back(frag_id);
      // 超时从首次到达计时，和偏移零的首片何时到达无关。
      frag.rx_time = ceph_clock_now();
    }
    // 合并去头后的有效区间，返回相对旧占用的变化量。
    auto added_size = frag.merge(h, offset, std::move(p));
    // 重叠数据可能被裁去，不能按本次包长直接增加总量。
    _frag_mem += added_size;
    // 收到末片且从零开始只剩一个连续区间时才可交付。
    if (frag.is_complete()) {
      // All the fragments are received
      // 移走包之前保存整项占用，供后续删除时扣账。
      auto dropped_size = frag.mem_size;
      // 此区间起点已是传输层首部。
      auto& ip_data = frag.data.map.begin()->second;
      // Choose a cpu to forward this packet
      // 默认在当前工作线程交付，重组后再用完整信息选核。
      auto cpu_id = center->get_id();
      auto l4 = _l4[h.ip_proto];
      // 只有找到协议处理器才会重新计算分流哈希。
      if (l4) {
        // 各片的 IP 首部已剥离，传输层从零偏移开始。
        size_t l4_offset = 0;
        forward_hash hash_data;
        // 将主机序地址转回网络序，复现未分片时的哈希输入。
        hash_data.push_back(hton(h.src_ip.ip));
        hash_data.push_back(hton(h.dst_ip.ip));
        // TCP 此时可以追加源端口和目的端口。
        l4->forward(hash_data, ip_data, l4_offset);
        // 用接口的 RSS 密钥和队列映射选择连接所属的处理器。
        cpu_id = _netif->hash2cpu(toeplitz_hash(_netif->rss_key(), hash_data));
      }

      // No need to forward if the dst cpu is the current cpu
      // 本地分支直接解引用协议处理器，依赖该协议已登记。
      if (cpu_id == center->get_id()) {
        // 当前线程可直接移交负载，无需重新构造链路层首部。
        l4->received(std::move(ip_data), h.src_ip, h.dst_ip);
      } else {
        // 跨线程转交的帧以本接口为二层目的地。
        auto to = _netif->hw_address();
        // 重建两层首部，使目标线程能够重新走收帧入口。
        auto pkt = frag.get_assembled_packet(from, to);
        // 将帧交给接口尝试异步转发，此处不等待目标线程接收。
        _netif->forward(center, cpu_id, std::move(pkt));
      }

      // Delete this frag from _frags and _frags_age
      // 无论本地交付还是尝试转发，都释放重组表项并扣账。
      frag_drop(frag_id, dropped_size);
      // 完成顺序不一定等于到达顺序，按键移除年龄记录。
      _frags_age.remove(frag_id);
      perf_logger->set(l_dpdk_total_linearize_operations,
                       ipv4_packet_merger::linearizations());
    } else {
      // Some of the fragments are missing
      // 仅在已有事件编号时才进入此分支，初始空值不会启动首次计时。
      if (frag_timefd) {
        // 再登记事件会覆盖保存的编号，此处没有取消旧事件。
        frag_arm();
      }
    }
    // 分片已交付或暂存，不能再按普通包向下传递。
    return 0;
  }

  // 未分片报文直接按协议号选择接收入口。
  auto l4 = _l4[h.ip_proto];
  // 找不到处理器时跳过交付，包随本次调用结束释放。
  if (l4) {
    // Trim IP header and pass to upper layer
    // 按声明的首部长度裁剪，依赖该长度不超过剩余包长。
    p.trim_front(ip_hdr_len);
    // 把传输层报文和主机序地址一起移交，TCP 据此查连接表。
    l4->received(std::move(p), h.src_ip, h.dst_ip);
  }
  return 0;
}

// 选择待解析的下一跳地址，最终 IP 目的地仍由发送方保留。
void ipv4::wait_l2_dst_address(ipv4_address to, Packet p, resolution_cb cb) {
  // Figure out where to send the packet to. If it is a directly connected
  // host, send to it directly, otherwise send to the default gateway.
  ipv4_address dst;
  // 同网段直接解析目的主机的物理地址。
  if (in_my_netmask(to)) {
    dst = to;
  } else {
    // 跨网段只解析默认网关的物理地址。
    dst = _gw_address;
  }

  // 命中缓存可同步回调，未命中时交给 ARP 等待，队满或超时会携包回报错误。
  _arp.wait(std::move(dst), std::move(p), std::move(cb));
}

// 以底层接口公布的能力决定校验、分片和分段方式。
const hw_features& ipv4::get_hw_features() const
{
  return _netif->get_hw_features();
}

// 为已有下一跳物理地址的负载封装 IPv4 首部并排入本地发送队列。
void ipv4::send(ipv4_address to, ip_protocol_num proto_num,
        Packet p, ethernet_address e_dst) {
  // 将固定首部开销和 TCP 硬件分段能力都纳入判断。
  auto needs_frag = this->needs_frag(p, proto_num, get_hw_features());

  // 每次封装一片，剩余量不含本片，偏移从原负载起点按字节计算。
  auto send_pkt = [this, to, proto_num, needs_frag, e_dst] (Packet& pkt, uint16_t remaining, uint16_t offset) mutable  {
    // 静态计数器跨调用共享，此处没有对多个工作线程的递增操作加锁。
    static uint16_t id = 0;
    // 在当前切片前预留连续可写的固定首部。
    auto iph = pkt.prepend_header<ip_hdr>();
    // 无选项时用固定首部的四字节字数填写 IHL。
    iph->ihl = sizeof(*iph) / 4;
    iph->ver = 4;
    // 默认不指定差分服务或拥塞通知。
    iph->dscp = 0;
    iph->ecn = 0;
    // 前插后包长已包含本片首部。
    iph->len = pkt.len();
    // FIXME: a proper id
    // 每次封装都递增标识，同一负载的多片也会得到不同的重组键。
    iph->id = id++;
    // 仅软件分片时写入后续片标志和偏移。
    if (needs_frag) {
      // 本片后仍有数据才置 MF，末片保留偏移但清除此位。
      uint16_t mf = remaining > 0;
      // The fragment offset is measured in units of 8 octets (64 bits)
      // 整数除法舍去低三位，要求非末片负载按八字节对齐。
      auto off = offset / 8;
      // 把后续片标志放到第十三位，低位保存偏移。
      iph->frag = (mf << uint8_t(ip_hdr::frag_bits::mf)) | off;
    } else {
      // 整包路径清除全部分片标志和偏移。
      iph->frag = 0;
    }
    // 本地发出的数据报使用固定初始生存时间。
    iph->ttl = 64;
    // 对端按这个协议号选择传输层处理器。
    iph->ip_proto = (uint8_t)proto_num;
    // 计算前清零，避免校验字段自身影响结果。
    iph->csum = 0;
    // 使用本机和最终目的地址，跨网段也不把网关写成 IP 目的地。
    iph->src_ip = _host_address;
    iph->dst_ip = to;
    ldout(cct, 20) << " ipv4::send " << " id=" << iph->id << " " << _host_address << " -> " << to
                   << " len " << pkt.len() << dendl;
    // 先把多字节字段转为线上表示，再对实际发送字节求和。
    *iph = iph->hton();

    // 硬件代算时保留零校验字段并通知发送队列设置卸载标志。
    if (get_hw_features().tx_csum_ip_offload) {
      iph->csum = 0;
      pkt.offload_info_ref().needs_ip_csum = true;
    } else {
      checksummer csum;
      // 软件只覆盖当前 IP 首部，负载校验由上层负责。
      csum.sum(reinterpret_cast<char*>(iph), sizeof(*iph));
      // 返回值已经是网络序，可直接写入。
      iph->csum = csum.get();
    }

    // 将封装后的包和下一跳地址交给接口轮询，入队时尚未上网。
    _packetq.push_back(
            l3_protocol::l3packet{eth_protocol_num::ipv4, e_dst, std::move(pkt)});
  };

  // 超过 MTU 且不能交给硬件分段时才拆分负载。
  if (needs_frag) {
    uint16_t offset = 0;
    // 剩余字节数保存在十六位变量中，依赖输入长度可表示。
    uint16_t remaining = p.len();
    auto mtu = get_hw_features().mtu;

    // 每轮从原包共享一个区间，直到剩余字节耗尽。
    while (remaining) {
      // 每片预留固定首部空间，这里没有把可用长度向下对齐到八字节。
      auto can_send = std::min(uint16_t(mtu - ipv4_hdr_len_min), remaining);
      // 先扣除本片长度，让封装逻辑能识别末片。
      remaining -= can_send;
      // 切片共享底层数据，各自拥有独立的首部空间。
      auto pkt = p.share(offset, can_send);
      // 按本片的起始偏移封装并入队。
      send_pkt(pkt, remaining, offset);
      // 下一片紧接本片最后一个字节。
      offset += can_send;
    }
  } else {
    // The whole packet can be send in one shot
    // 整包一次入队，硬件分段所需信息仍随包传递。
    send_pkt(p, 0, 0);
  }
}

// 接口每次最多取走一个 IPv4 包，优先排空上次封装留下的分片。
std::optional<l3_protocol::l3packet> ipv4::get_packet() {
  // _packetq will be mostly empty here unless it hold remnants of previously
  // fragmented packet
  // 已有待发片时不向其他协议继续取包。
  if (_packetq.empty()) {
    // 从上次停止处轮询，最多检查每个提供者一次。
    for (size_t i = 0; i < _pkt_providers.size(); i++) {
      // 即便本次没有数据也推进下次轮询的位置。
      auto l4p = _pkt_providers[_pkt_provider_idx++]();
      // 取过最后一个提供者后从头开始。
      if (_pkt_provider_idx == _pkt_providers.size()) {
        _pkt_provider_idx = 0;
      }
      // 第一个有包的协议获得本轮封装机会。
      if (l4p) {
        ldout(cct, 20) << " ipv4::get_packet len " << l4p->p.len() << dendl;
        // 一次封装可能生成多个待发片，本轮不再拉取其他负载。
        send(l4p->to, l4p->proto_num, std::move(l4p->p), l4p->e_dst);
        break;
      }
    }
  }

  std::optional<l3_protocol::l3packet> p;
  // 所有来源均为空时保留空结果。
  if (!_packetq.empty()) {
    // 先移出队首包的所有权，再删除队列槽位。
    p = std::move(_packetq.front());
    _packetq.pop_front();
  }
  return p;
}

// 只在已记账占用超过高水位后批量回收到低水位。
void ipv4::frag_limit_mem() {
  // 等于高水位时仍允许接纳新片。
  if (_frag_mem <= _frag_high_thresh) {
    return;
  }
  // 回收目标按估算字节数计算，避免每到一片就淘汰一次。
  auto drop = _frag_mem - _frag_low_thresh;
  // 每轮丢弃一份完整重组状态，直到回收目标归零。
  while (drop) {
    // 没有年龄记录时无法继续选择淘汰对象。
    if (_frags_age.empty()) {
      return;
    }
    // Drop the oldest frag (first element) from _frags_age
    // 从最早到达的未完成数据报开始，后到的补片不会延长其寿命。
    auto frag_id = _frags_age.front();
    _frags_age.pop_front();

    // Drop from _frags as well
    auto& frag = _frags[frag_id];
    // 在删除表项前取出其占用，删除后引用即失效。
    auto dropped_size = frag.mem_size;
    // 同步删除键对应的数据并扣减全局估算量。
    frag_drop(frag_id, dropped_size);

    // 最后一项可能大于差额，限制扣减量以免无符号下溢。
    drop -= std::min(drop, dropped_size);
  }
}

// 在事件回调中按首次到达时间清理过期数据报。
void ipv4::frag_timeout() {
  // 表已清空时直接返回，不续约事件。
  if (_frags.empty()) {
    return;
  }
  // 一轮扫描共用同一时间点。
  auto now = ceph_clock_now();
  // 从最老条目向后检查，删除后由返回的迭代器继续。
  for (auto it = _frags_age.begin(); it != _frags_age.end();) {
    auto frag_id = *it;
    auto& frag = _frags[frag_id];
    // 严格晚于首个到达时间加期限才丢弃，恰好到期仍保留。
    if (now > frag.rx_time + _frag_timeout) {
      auto dropped_size = frag.mem_size;
      // Drop from _frags
      // 删除负载并扣账，年龄表由本轮扫描单独维护。
      frag_drop(frag_id, dropped_size);
      // Drop from _frags_age
      // 删除当前节点并取得仍然有效的下一位置。
      it = _frags_age.erase(it);
    } else {
      // The further items can only be younger
      // 后续条目更年轻，首个未过期条目即可结束扫描。
      break;
    }
  }
  // 尚有缺片的数据报才尝试安排下次扫描。
  if (_frags.size() != 0) {
    frag_arm(now);
  } else {
    // 清空后重置累计占用。
    _frag_mem = 0;
  }
}

// 合并一片并按合并前后的包内存估算差额记账。
int32_t ipv4::frag::merge(ip_hdr &h, uint16_t offset, Packet p) {
  uint32_t old = mem_size;
  // 每片按自己的 IHL 剥离首部。
  unsigned ip_hdr_len = h.ihl * 4;
  // Store IP header
  // 只有原始数据报起点处的首部用于跨线程重建。
  if (offset == 0) {
    // 先共享首部字节，保证下方裁剪后仍可访问。
    header = p.share(0, ip_hdr_len);
  }
  // Sotre IP payload
  // 各片的首部不参与负载区间拼接。
  p.trim_front(ip_hdr_len);
  // 按字节偏移合并重叠或相邻区间，空洞仍保留。
  data.merge(offset, std::move(p));
  // Update mem size
  // 从保留的首部包开始重算，空包也含固定管理开销。
  mem_size = header.memory();
  // 对合并后仍存在的区间逐一计费，重复片不会简单累加。
  for (const auto& x : data.map) {
    mem_size += x.second.memory();
  }
  // 合并可能减少区间数量，接口用有符号差值返回变化。
  auto added_size = mem_size - old;
  return added_size;
}

// 在至少已有一个区间的前提下判断重组是否可交付。
bool ipv4::frag::is_complete() {
  // If all the fragments are received, ipv4::frag::merge() should merge all
  // the fragments into a single packet
  // 有序表首键给出当前最早收到的负载位置。
  auto offset = data.map.begin()->first;
  auto nr_packet = data.map.size();
  // 缺末片、存在空洞或缺少开头时均需继续等待。
  return last_frag_received && nr_packet == 1 && offset == 0;
}

// 为跨工作线程的二层接收入口恢复完整帧，消耗已保存的首部和负载。
Packet ipv4::frag::get_assembled_packet(ethernet_address from, ethernet_address to) {
  auto& ip_header = header;
  // 完成检查保证负载只剩一个区间。
  auto& ip_data = data.map.begin()->second;
  // Append a ethernet header, needed for forwarding
  // 在偏移零分片保留的 IP 首部前加入以太网头。
  auto eh = ip_header.prepend_header<eth_hdr>();
  // 沿用上一跳源地址，将目的地址设为本机接口。
  eh->src_mac = from;
  eh->dst_mac = to;
  // 目标线程按以太网协议字段重新选择 IPv4。
  eh->eth_proto = uint16_t(eth_protocol_num::ipv4);
  *eh = eh->hton();
  // Prepare a packet contains both ethernet header, ip header and ip data
  // 拼入合并后的负载后才能确定整个数据报长度。
  ip_header.append(std::move(ip_data));
  auto pkt = std::move(ip_header);
  // 重新定位首部，避免沿用追加操作前的内存指针。
  auto iph = pkt.get_header<ip_hdr>(sizeof(eth_hdr));
  // len is the sum of each fragment
  // 总长度只包括 IP 首部和负载，排除新加的帧头。
  iph->len = hton(uint16_t(pkt.len() - sizeof(eth_hdr)));
  // No fragmentation for the assembled datagram
  // 清除标志和偏移，防止目标线程再次重组。
  iph->frag = 0;
  // Since each fragment's csum is checked, no need to csum
  // again for the assembled datagram
  offload_info oi;
  // 长度和标志已变更，目标线程据此跳过旧 IP 校验字段的验算。
  oi.reassembled = true;
  // 用本次重组的元数据替换首片原有的卸载信息。
  pkt.set_offload_info(oi);
  return pkt;
}

// 在收到的回显请求上直接构造回复，再异步解析回程下一跳。
void icmp::received(Packet p, ipaddr from, ipaddr to) {
  auto hdr = p.get_header<icmp_hdr>(0);
  // 头部不完整或类型不是回显请求时不产生回复。
  if (!hdr || hdr->type != icmp_hdr::msg_type::echo_request) {
    return;
  }
  // 仅改写类型、代码和校验值，沿用标识、序号及回显数据。
  hdr->type = icmp_hdr::msg_type::echo_reply;
  hdr->code = 0;
  // 清除请求的校验值后再计算回复的校验值。
  hdr->csum = 0;
  checksummer csum;
  // 这里按整包长度从首部地址连续读取，取头操作本身只保证头部连续。
  csum.sum(reinterpret_cast<char*>(hdr), p.len());
  hdr->csum = csum.get();

  // 限流器在内部锁下检查并预占回复字节数，额度不足或已有等待者时直接丢弃。
  if (_queue_space.get_or_fail(p.len())) { // drop packets that do not fit the queue
    // 捕获请求源地址作为最终回复目的地，包由地址解析回调交回。
    auto cb = [this, from] (const ethernet_address e_dst, Packet p, int r) mutable {
        // 只有解析成功才入队，错误路径未在此归还预占额度。
        if (r == 0) {
          // 排队后等待 IPv4 轮询取走回复，届时才归还额度。
          _packetq.emplace_back(ipv4_traits::l4packet{from, std::move(p), e_dst, ip_protocol_num::icmp});
        }
    };
    // 地址缓存命中时回调可在本次调用内执行，未命中时由 ARP 持包等待。
    _inet.wait_l2_dst_address(from, std::move(p), cb);
  }
}
