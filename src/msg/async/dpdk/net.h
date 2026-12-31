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

#ifndef CEPH_MSG_DPDK_NET_H
#define CEPH_MSG_DPDK_NET_H

#include "const.h"
#include "ethernet.h"
#include "Packet.h"
#include "stream.h"
#include "toeplitz.h"

// 端口协商出的卸载能力和长度限制由接口缓存，协议据此决定软件还需做哪些工作。
struct hw_features {
  // Enable tx ip header checksum offload
  // 启用时发送方可把 IPv4 头校验和交给设备填写。
  bool tx_csum_ip_offload = false;
  // Enable tx l4 (TCP or UDP) checksum offload
  // 控制发送端能否委托设备计算传输层校验和。
  bool tx_csum_l4_offload = false;
  // Enable rx checksum offload
  // IPv4 接收路径据此决定是否自行验证普通报文的头校验和。
  bool rx_csum_offload = false;
  // LRO is enabled
  // 开启大包接收合并时，设备收包路径还要识别非连续缓冲区。
  bool rx_lro = false;
  // Enable tx TCP segment offload
  // TCP 可提交超过单段上限的负载，由设备完成分段。
  bool tx_tso = false;
  // Enable tx UDP fragmentation offload
  // 记录 UDP 分片卸载能力，默认关闭。
  bool tx_ufo = false;
  // Maximum Transmission Unit
  // 以字节计的三层报文上限，普通发送据此判断是否分片。
  uint16_t mtu = 1500;
  // Maximun packet len when TCP/UDP offload is enabled
  // 卸载时可用的包长预算已扣除以太网头，TCP 还要减去网络层和传输层头长。
  uint16_t max_packet_len = ip_packet_len_max - eth_hdr_len;
};

// 按协议指定的次序收集散列输入，供软件计算接收侧扩展散列值。
class forward_hash {
  // 固定缓冲最多容纳六十四个字节，未写入的尾部不参与计算。
  uint8_t data[64];
  // 下一写入位置同时表示已积累的字节数。
  size_t end_idx = 0;
 public:
  // 散列循环只遍历已填充的前缀。
  size_t size() const {
    return end_idx;
  }
  // 单字节追加是所有字段写入的共同边界检查点。
  void push_back(uint8_t b) {
    // 超出容量会触发断言，调用方不能依赖截断。
    ceph_assert(end_idx < sizeof(data));
    // 先写当前空位再推进下标。
    data[end_idx++] = b;
  }
  // 端口按数值低字节在前拆分，小端主机可直接传入线上字段。
  void push_back(uint16_t b) {
    push_back(uint8_t(b));
    push_back(uint8_t(b >> 8));
  }
  // 地址先拆低半字再拆高半字，沿用端口的字节写入次序。
  void push_back(uint32_t b) {
    push_back(uint16_t(b));
    push_back(uint16_t(b >> 16));
  }
  // 只读索引不检查边界，调用方应限制在已写入长度内。
  const uint8_t& operator[](size_t idx) const {
    return data[idx];
  }
};

class interface;

// 将一种以太网负载协议接到接口的发送轮询和接收分发表。
class l3_protocol {
 public:
  // 协议提供下一跳和负载，公共接口据此补齐帧头。
  struct l3packet {
    // 写入帧头的类型号，区分 IPv4 和 ARP 等负载。
    eth_protocol_num proto_num;
    // 当前链路的目的硬件地址，可以属于下一跳网关。
    ethernet_address to;
    // 尚未加以太网头的报文，取出后随帧移交设备。
    Packet p;
  };
  // 每次轮询至多返回一包，空值表示暂时没有待发数据。
  using packet_provider_type = std::function<std::optional<l3packet> ()>;

 private:
  // 借用所属接口，注册回调时接口须已建好。
  interface* _netif;
  // 接收注册使用的类型号，发送则读取每个包自带的类型号。
  eth_protocol_num _proto_num;

 public:
  // 构造时即注册发送来源，接收方向需另行订阅。
  explicit l3_protocol(interface* netif, eth_protocol_num proto_num, packet_provider_type func);
  // 调用方保存订阅，收包函数接收去头负载和源地址，转发函数按字节偏移提取字段。
  subscription<Packet, ethernet_address> receive(
      std::function<int (Packet, ethernet_address)> rx_fn,
      std::function<bool (forward_hash &h, Packet &p, size_t s)> forward);

 private:
  friend class interface;
};

class DPDKDevice;
struct ipv4_address;

// 每个工作线程通过自己的接口连接共享设备和本地协议实例。
class interface {
  // 借用进程上下文供收发路径记录日志。
  CephContext *cct;
  // 一个类型号对应一条本地接收流和一个按需提取散列字段的函数。
  struct l3_rx_stream {
    // 同步传递去掉帧头的包及单独保存的发送方硬件地址。
    stream<Packet, ethernet_address> packet_stream;
    // 返回真才使用填好的字节计算散列，最后一项是协议头在包内的字节偏移。
    std::function<bool (forward_hash&, Packet&, size_t)> forward;
    // 只读取启动标记，调用者另须保证订阅尚未析构。
    bool ready() { return packet_stream.started(); }
    // 创建表项时保存字段提取函数，接收回调随后由监听操作安装。
    explicit l3_rx_stream(std::function<bool (forward_hash&, Packet&, size_t)>&& fw) : forward(fw) {}
  };
  // 用主机序以太网类型号查找协议，同一接口内禁止重复注册。
  std::unordered_map<uint16_t, l3_rx_stream> _proto_map;
  // 共享设备的所有权，跨线程转发事件还会另持一份引用。
  std::shared_ptr<DPDKDevice> _dev;
  // 持有本队列的二层接收订阅，析构时解除流的反向关联。
  subscription<Packet> _rx;
  // 构造时读取的本端口硬件地址，作为发出帧的源地址。
  ethernet_address _hw_address;
  // 端口能力的本地副本，后续查询直接读取该快照。
  struct hw_features _hw_features;
  // 按注册顺序保存可轮询的协议发送来源。
  std::vector<l3_protocol::packet_provider_type> _pkt_providers;

 private:
  // 接收完整帧并选择去向，返回零也可能是丢包或已异步转交。
  int dispatch_packet(EventCenter *c, Packet p);
 public:
  // 事件中心编号必须对应设备中已安装的本地队列。
  explicit interface(CephContext *cct, std::shared_ptr<DPDKDevice> dev, EventCenter *center);
  // 返回本机链路地址供协议填充报文。
  ethernet_address hw_address() { return _hw_address; }
  // 借用本接口的能力快照，引用不能超过接口寿命。
  const struct hw_features& get_hw_features() const { return _hw_features; }
  // 按类型注册唯一消费者，返回的订阅必须覆盖后续投递期。
  subscription<Packet, ethernet_address> register_l3(
      eth_protocol_num proto_num,
      std::function<int (Packet, ethernet_address)> next,
      std::function<bool (forward_hash&, Packet&, size_t)> forward);
  // 向目标事件中心提交完整帧，源中心负责原缓冲区的释放。
  void forward(EventCenter *source, unsigned target, Packet p);
  // 将流散列值按设备队列映射转换为工作线程编号。
  unsigned hash2cpu(uint32_t hash);
  // 追加发送来源，下一轮设备拉取时参与轮询。
  void register_packet_provider(l3_protocol::packet_provider_type func) {
    _pkt_providers.push_back(std::move(func));
  }
  // 返回设备用于接收分流的密钥引用。
  const rss_key_type& rss_key() const;
  // 查询硬件队列数量，供 TCP 判断是否需要按流选端口。
  uint16_t hw_queues_count() const;
  // 把同一组硬件地址和网络地址异步分发给各线程的邻居表。
  void arp_learn(ethernet_address l2, ipv4_address l3);
  friend class l3_protocol;
};

#endif //CEPH_MSG_DPDK_NET_H
