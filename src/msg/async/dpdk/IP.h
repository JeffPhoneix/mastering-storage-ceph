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

#ifndef CEPH_MSG_IP_H_
#define CEPH_MSG_IP_H_

#include <arpa/inet.h>
#include <unordered_map>
#include <cstdint>
#include <array>
#include <map>
#include <list>
#include <chrono>

#include "msg/async/Event.h"
#include "common/Throttle.h"

#include "array_map.h"
#include "ARP.h"
#include "IPChecksum.h"
#include "ip_types.h"
#include "const.h"
#include "net.h"
#include "PacketUtil.h"
#include "toeplitz.h"

// 单个接口上的 IPv4 实例持有协议处理器和重组状态。
class ipv4;
// 由模板参数固定上层协议号，避免各发送方重复填写。
template <ip_protocol_num ProtoNum>
class ipv4_l4;

// TCP 通过地址族特征取得网络层接口和校验规则。
template <typename InetTraits>
class tcp;

// 为 TCP 模板提供 IPv4 地址类型、待发包格式和伪首部算法。
struct ipv4_traits {
  // 连接两端使用主机序 IPv4 地址参与比较。
  using address_type = ipv4_address;
  // TCP 通过此适配器注册发包来源并请求下一跳解析。
  using inet_type = ipv4_l4<ip_protocol_num::tcp>;
  // 上层交出的负载已取得下一跳物理地址，尚未附加 IP 首部。
  struct l4packet {
    // 最终目的主机，跨网段时与下一跳网关不同。
    ipv4_address to;
    // 移交给 IP 层的报文从传输层首部开始。
    Packet p;
    // 以太网帧实际使用的目的地址。
    ethernet_address e_dst;
    // 由协议适配器在取包时填入，随后写进 IPv4 首部。
    ip_protocol_num proto_num;
  };
  // 一次轮询至多返回一个包，空值表示本轮没有可发数据。
  using packet_provider_type = std::function<std::optional<l4packet> ()>;
  // 将主机序地址、保留字节、协议号和 TCP 长度按伪首部顺序计入校验。
  static void tcp_pseudo_header_checksum(checksummer& csum, ipv4_address src, ipv4_address dst, uint16_t len) {
    // 长度按字节给出，硬件分段路径可用零作为伪首部长度。
    csum.sum_many(src.ip, dst.ip, uint8_t(0), uint8_t(ip_protocol_num::tcp), len);
  }
  // TCP 计算可用负载时需扣除最小 IPv4 首部开销。
  static constexpr uint8_t ip_hdr_len_min = ipv4_hdr_len_min;
};

// 把特定协议的发包和地址解析请求转交给同一 IPv4 实例。
template <ip_protocol_num ProtoNum>
class ipv4_l4 {
 public:
  // 借用所属网络层，适配器不负责销毁它。
  ipv4& _inet;
 public:
  // 构造时确定后续请求使用的接口和地址表。
  ipv4_l4(ipv4& inet) : _inet(inet) {}
  // 包装取包函数，为每个非空结果补上模板指定的协议号。
  void register_packet_provider(ipv4_traits::packet_provider_type func);
  // 移交待发包，回调取得解析结果和原包，缓存命中时可同步执行。
  void wait_l2_dst_address(ipv4_address to, Packet p, resolution_cb cb);
};

// 用统一入口对接按协议号分发的接收和分流操作。
class ip_protocol {
 public:
  // 允许经协议基类析构具体适配器。
  virtual ~ip_protocol() {}
  // 接管去掉 IP 首部的包，两个地址均已转成主机序。
  virtual void received(Packet p, ipv4_address from, ipv4_address to) = 0;
  // 默认沿用地址哈希，需要端口的协议可从指定字节偏移追加字段。
  virtual bool forward(forward_hash& out_hash_data, Packet& p, size_t off) { return true; }
};

// 按本端和对端的方向保存连接四元组，收包时目的端对应本端。
template <typename InetTraits>
struct l4connid {
  // 地址类型由具体网络层决定。
  using ipaddr = typename InetTraits::address_type;
  // 保留该地址族对应的传输层适配器类型。
  using inet_type = typename InetTraits::inet_type;
  // 连接表使用此散列器，与网卡分流散列分开。
  struct connid_hash;

  // 本机监听或主动连接使用的地址。
  ipaddr local_ip;
  // 接收报文中作为源地址的远端地址。
  ipaddr foreign_ip;
  // 本地监听端口或主动连接选出的源端口。
  uint16_t local_port;
  // 对端在连接中使用的端口，按主机序保存。
  uint16_t foreign_port;

  // 四个位置都相等才视为同一连接，交换两端会改变方向。
  bool operator==(const l4connid& x) const {
    return local_ip == x.local_ip
           && foreign_ip == x.foreign_ip
           && local_port == x.local_port
           && foreign_port == x.foreign_port;
  }

  // 主动连接选端口时，按预期回包的方向预测 RSS 落点。
  uint32_t hash(const rss_key_type& rss_key) {
    forward_hash hash_data;
    // 回包从远端到本机，先按网络序放入源、目的地址。
    hash_data.push_back(hton(foreign_ip.ip));
    hash_data.push_back(hton(local_ip.ip));
    // 端口顺序同样按入站报文排列。
    hash_data.push_back(hton(foreign_port));
    hash_data.push_back(hton(local_port));
    // 与接口使用相同密钥，使选端口时的计算可与收包分流对应。
    return toeplitz_hash(rss_key, hash_data);
  }
};

// 在 IPv4 协议表和具体 TCP 状态机之间转交包。
class ipv4_tcp final : public ip_protocol {
  // 先构造网络层适配器，供后面的 TCP 实例持有引用。
  ipv4_l4<ip_protocol_num::tcp> _inet_l4;
  // 独占本实例的 TCP 栈，其中维护监听端口和连接控制块。
  std::unique_ptr<tcp<ipv4_traits>> _tcp;
 public:
  // 在指定事件中心创建 TCP 实例并接入发包轮询。
  ipv4_tcp(ipv4& inet, EventCenter *c);
  // 在 TCP 类型完整可见的实现文件中销毁所持实例。
  ~ipv4_tcp();
  // 交给 TCP 校验首部并按四元组查找连接。
  virtual void received(Packet p, ipv4_address from, ipv4_address to) override;
  // 从指定偏移读取 TCP 首部，读到时追加两个网络序端口。
  virtual bool forward(forward_hash& out_hash_data, Packet& p, size_t off) override;
  friend class ipv4;
};


// 处理回显请求，并把解析成功的回复留给网络层轮询。
class icmp {
 public:
  // 请求源地址也是回复的目的地址。
  using ipaddr = ipv4_address;
  // 回复使用 ICMP 协议号接入 IPv4。
  using inet_type = ipv4_l4<ip_protocol_num::icmp>;
  // 为等待解析和取走的回显回复设置按字节计的额度。
  explicit icmp(CephContext *c, inet_type& inet)
      : cct(c), _inet(inet), _queue_space(c, "DPDK::icmp::_queue_space", 212992) {
    // 注册延后执行的取包函数，捕获的对象需覆盖轮询期。
    _inet.register_packet_provider([this] {
      // 默认为空，本轮无回复时允许轮询其他协议。
      std::optional<ipv4_traits::l4packet> l4p;
      // 仅从已经取得物理地址的队列中取包。
      if (!_packetq.empty()) {
        // 先转移队首包，随后移除空槽。
        l4p = std::move(_packetq.front());
        _packetq.pop_front();
        // 上交 IPv4 时按 ICMP 包长归还额度，无需等待网卡发出。
        _queue_space.put(l4p->p.len());
      }
      return l4p;
    });
  }
  // 仅为回显请求构造回复，解析下一跳后再入队。
  void received(Packet p, ipaddr from, ipaddr to);

 private:
  // 保存创建此协议处理器的 Ceph 上下文。
  CephContext *cct;
  // ipv4_l4<ip_protocol_num::icmp>
  // 借用外层适配器以请求地址解析和注册轮询。
  inet_type& _inet;
  // 按解析成功后的入队顺序保存待发回复。
  circular_buffer<ipv4_traits::l4packet> _packetq;
  // 解析前预占字节，正常路径在出队时归还。
  Throttle _queue_space;
};

// 将回显处理器接入按 IP 协议号索引的统一接口。
class ipv4_icmp final : public ip_protocol {
  // 保留与所属网络层一致的上下文。
  CephContext *cct;
  // 为下面的回显处理器提供专用发包入口。
  ipv4_l4<ip_protocol_num::icmp> _inet_l4;
  // 内嵌回显处理器持有回复队列及其额度。
  icmp _icmp;
 public:
  // 按成员顺序先绑定网络层，再由回显处理器注册取包函数。
  ipv4_icmp(CephContext *c, ipv4& inet) : cct(c), _inet_l4(inet), _icmp(c, _inet_l4) {}
  // 以移动方式把剥去 IP 头的报文交给回显逻辑。
  virtual void received(Packet p, ipv4_address from, ipv4_address to) override {
    _icmp.received(std::move(p), from, to);
  }
  friend class ipv4;
};

// 过滤器通过指针读取已经转为主机序的固定首部。
struct ip_hdr;

// 在目的地址筛选和重组前提供一次截获机会。
struct ip_packet_filter {
  // 允许通过过滤器接口释放派生对象。
  virtual ~ip_packet_filter() {};
  // 将 handled 置真可终止默认接收路径，包引用仅在本次调用期间借用。
  virtual void handle(Packet& p, ip_hdr* iph, ethernet_address from, bool & handled) = 0;
};

// 同一数据报的各片必须共享以下四项，片偏移另作区间索引。
struct ipv4_frag_id {
  // 重组表按该散列器选桶，再比较完整键。
  struct hash;
  // 区分不同发送主机使用的相同标识。
  ipv4_address src_ip;
  // 区分发往不同地址的分片。
  ipv4_address dst_ip;
  // 取自 IP 标识字段，重组期间各片应保持一致。
  uint16_t identification;
  // 即使地址和标识相同，不同上层协议也分开重组。
  uint8_t protocol;
  // 年龄表移除和重组表查找都按四项完全相等匹配。
  bool operator==(const ipv4_frag_id& x) const {
    return src_ip == x.src_ip &&
           dst_ip == x.dst_ip &&
           identification == x.identification &&
           protocol == x.protocol;
  }
};

// 复用地址、十六位标识和八位协议号各自的散列实现。
struct ipv4_frag_id::hash : private std::hash<ipv4_address>,
                            private std::hash<uint16_t>, private std::hash<uint8_t> {
  // 把重组键映射到无序表使用的散列值。
  size_t operator()(const ipv4_frag_id& id) const noexcept {
    using h1 = std::hash<ipv4_address>;
    using h2 = std::hash<uint16_t>;
    using h3 = std::hash<uint8_t>;
    // 异或组合可能碰撞，最终仍以完整键判断归属。
    return h1::operator()(id.src_ip) ^
           h1::operator()(id.dst_ip) ^
           h2::operator()(id.identification) ^
           h3::operator()(id.protocol);
  }
};

// 通过标签将 IPv4 合并统计与 TCP 乱序合并统计分开。
struct ipv4_tag {};
// 按原始负载的字节偏移组织 IPv4 分片区间。
using ipv4_packet_merger = packet_merger<uint32_t, ipv4_tag>;

// 网络接口负责二层收发、硬件能力查询及跨工作线程转交。
class interface;

// 在一个工作线程上连接以太网、地址解析和上层协议。
class ipv4 {
 public:
  // ARP 模板以此类型保存要解析的网络层地址。
  using address_type = ipv4_address;
  // ARP 中的协议类型占十六位，区别于 IP 首部的八位协议号。
  using proto_type = uint16_t;
  // 返回全一的受限广播地址，供 ARP 初始化本机地址。
  static address_type broadcast_address() { return ipv4_address(0xffffffff); }
  // 在 ARP 报文中标明待解析地址属于 IPv4。
  static proto_type arp_protocol_type() { return proto_type(eth_protocol_num::ipv4); }
  // 协议栈和内嵌处理器共用的运行上下文。
  CephContext *cct;
  // 提供当前工作线程编号和重组定时事件入口。
  EventCenter *center;

 private:
  // 借用所属接口，取包和转交均经此对象进行。
  interface* _netif;
  // 各协议注册的取包函数按下标轮询。
  std::vector<ipv4_traits::packet_provider_type> _pkt_providers;
  // 未登记时为空，有值时保存最近一次创建的事件编号。
  std::optional<uint64_t> frag_timefd;
  // 重组超时事件共用此回调，由 IPv4 实例负责删除。
  EventCallbackRef frag_handler;
  // 在接口上收发 ARP 帧并按网络层协议分发。
  arp _global_arp;
  // 维护 IPv4 到物理地址的映射及尚在等待的包。
  arp_for<ipv4> _arp;
  // 本机地址用于发送源地址和接收目的地址匹配。
  ipv4_address _host_address;
  // 目的地不在本地网段时解析此网关。
  ipv4_address _gw_address;
  // 置位部分参与同网段比较，零掩码会让所有地址都匹配。
  ipv4_address _netmask;
  // 将以太网 IPv4 类型关联到本实例的收发入口。
  l3_protocol _l3;
  // 保存接收订阅，使收包回调随协议栈存在。
  subscription<Packet, ethernet_address> _rx_packets;
  // 连接状态和端口分流由此适配器转交给 TCP。
  ipv4_tcp _tcp;
  // 回显处理独立于 TCP 连接状态。
  ipv4_icmp _icmp;
  // 以八位协议号直接索引，未指定的槽位为空指针。
  array_map<ip_protocol*, 256> _l4;
  // 可选的外部过滤器，安装方负责其生命周期。
  ip_packet_filter *_packet_filter;
  // 记录一个数据报在乱序到达期间的全部重组状态。
  struct frag {
    // 仅保存偏移零的 IP 首部，供跨线程时恢复帧。
    Packet header;
    // 按负载偏移保存合并后仍被空洞隔开的区间。
    ipv4_packet_merger data;
    // 首次接收该键的时间，后续片不会刷新。
    utime_t rx_time;
    // 包含首部和各区间的估算字节数，零表示新建未记账。
    uint32_t mem_size = 0;
    // fragment with MF == 0 inidates it is the last fragment
    // 收到末片后保持为真，仍需检查开头和中间是否缺失。
    bool last_frag_received = false;

    // 消耗完整负载并恢复目标工作线程需要的二层和三层首部。
    Packet get_assembled_packet(ethernet_address from, ethernet_address to);
    // 按字节偏移插入一片，返回估算内存的有符号增量。
    int32_t merge(ip_hdr &h, uint16_t offset, Packet p);
    // 合并后从零起连续且已见末片才算完整。
    bool is_complete();
  };
  // 每个重组键至多对应一份未完成状态。
  std::unordered_map<ipv4_frag_id, frag, ipv4_frag_id::hash> _frags;
  // 按首次到达顺序保存键，供超时扫描和限额淘汰。
  std::list<ipv4_frag_id> _frags_age;
  // 与首次接收时间相加得到过期判断边界。
  static utime_t _frag_timeout;
  // 触发回收后以 3 MiB 为目标，整项淘汰可能使占用更低。
  static constexpr uint32_t _frag_low_thresh{3 * 1024 * 1024};
  // 已有占用超过 4 MiB 时在接纳下一片之前回收。
  static constexpr uint32_t _frag_high_thresh{4 * 1024 * 1024};
  // 汇总本实例所有未完成重组项的估算字节数。
  uint32_t _frag_mem = 0;
  // 已封装的待发包，可能含同一次软件分片留下的多片。
  circular_buffer<l3_protocol::l3packet> _packetq;
  // 下次优先轮询的协议下标，走到末尾后回绕。
  unsigned _pkt_provider_idx = 0;
  PerfCounters *perf_logger;

 private:
  // 接收去掉帧头的包，返回值不区分丢弃、暂存和上交。
  int handle_received_packet(Packet p, ethernet_address from);
  // 从帧内指定字节偏移提取分流字段，返回是否允许据此计算哈希。
  bool forward(forward_hash& out_hash_data, Packet& p, size_t off);
  // 每次向链路层提供至多一个已经封装的包。
  std::optional<l3_protocol::l3packet> get_packet();
  // 比较地址与本机地址在掩码选中位上的差异。
  bool in_my_netmask(ipv4_address a) const {
    // 异或后所有差异均被掩掉才可直接解析目标。
    return !((a.ip ^ _host_address.ip) & _netmask.ip);
  }
  // 超过高水位时按首次到达顺序淘汰未完成的数据报。
  void frag_limit_mem();
  // 删除重组内容并扣账，调用方另行移除年龄表中的键。
  void frag_drop(ipv4_frag_id frag_id, uint32_t dropped_size) {
    // 擦除后原表项引用失效，占用量必须提前保存。
    _frags.erase(frag_id);
    // 扣除整个数据报的估算量，包含各区间的管理开销。
    _frag_mem -= dropped_size;
  }
  // 扫描后仍有缺片时，以扫描时间加超时量构造计时参数。
  void frag_arm(utime_t now) {
    auto tp = now + _frag_timeout;
    // 接口要求相对延迟微秒数，此处传入的却是绝对时间换算值。
    frag_timefd = center->create_time_event(tp.to_nsec() / 1000, frag_handler);
  }
  // 缺片路径使用当前时刻构造事件参数，没有加上重组期限。
  void frag_arm() {
    auto now = ceph_clock_now();
    // 从纳秒换算到微秒后直接作为相对延迟传入，未减去当前时刻。
    frag_timefd = center->create_time_event(now.to_nsec() / 1000, frag_handler);
  }

 public:
  // 清理超过保留期限的重组项，剩余条目由后续事件继续检查。
  void frag_timeout();

 public:
  // 在指定接口和事件中心初始化收发、地址解析及上层协议。
  explicit ipv4(CephContext *c, EventCenter *cen, interface* netif);
  // 销毁时直接删除回调，依赖事件中心不再调用它。
  ~ipv4() {
    delete frag_handler;
  }
  // 配置本机地址时同步更新 ARP 的本地协议地址。
  void set_host_address(ipv4_address ip) {
    _host_address = ip;
    // 使 ARP 查询和应答使用与 IPv4 一致的地址。
    _arp.set_self_addr(ip);
  }
  // 主动连接用此地址构造本地端点。
  ipv4_address host_address() {
    return _host_address;
  }
  // 设置非直连目的地共用的下一跳。
  void set_gw_address(ipv4_address ip) {
    _gw_address = ip;
  }
  // 返回当前默认网关地址。
  ipv4_address gw_address() const {
    return _gw_address;
  }
  // 更新用于学习邻居和选择下一跳的掩码。
  void set_netmask_address(ipv4_address ip) {
    _netmask = ip;
  }
  // 返回当前同网段判断所用的掩码。
  ipv4_address netmask_address() const {
    return _netmask;
  }
  // 向 TCP 提供接口以查询队列映射和 RSS 密钥。
  interface *netif() const {
    return _netif;
  }
  // TODO or something. Should perhaps truly be a list
  // of filters. With ordering. And blackjack. Etc.
  // But for now, a simple single raw pointer suffices
  // 替换唯一的过滤器指针，传空即可停用。
  void set_packet_filter(ip_packet_filter *f) {
    _packet_filter = f;
  }
  // 返回当前借用的过滤器，可能为空。
  ip_packet_filter * packet_filter() const {
    return _packet_filter;
  }
  // 以最终 IP 地址和已解析的下一跳封装负载，完成后留在本地队列。
  void send(ipv4_address to, ip_protocol_num proto_num, Packet p, ethernet_address e_dst);
  // 供工作线程在同一个 TCP 实例上发起监听和连接。
  tcp<ipv4_traits>& get_tcp() { return *_tcp._tcp; }
  // 声明按协议号登记处理器的接口，当前内置协议由构造函数直接填表。
  void register_l4(proto_type id, ip_protocol* handler);
  // 返回接口持有的硬件能力，调用方无需复制配置。
  const hw_features& get_hw_features() const;
  // 判断本层是否必须软件分片，输入包尚未加 IP 首部。
  static bool needs_frag(Packet& p, ip_protocol_num proto_num, hw_features hw_features) {
    // 加上最小首部仍能装入 MTU 时整包发送。
    if (p.len() + ipv4_hdr_len_min <= hw_features.mtu)
      return false;

    // TCP 可用硬件分段时，即使超过 MTU 也跳过 IP 软件分片。
    if ((proto_num == ip_protocol_num::tcp && hw_features.tx_tso))
      return false;

    // 其余超长报文需要在本层拆片。
    return true;
  }
  // 将外部传来的邻居映射交给本实例的 ARP 表。
  void learn(ethernet_address l2, ipv4_address l3) {
    _arp.learn(l2, l3);
  }
  // 按注册顺序保存提供者，实际取包推迟到接口轮询。
  void register_packet_provider(ipv4_traits::packet_provider_type&& func) {
    _pkt_providers.push_back(std::move(func));
  }
  // 根据网段解析主机或网关，回调接收物理地址、原包和状态码。
  // TCP 控制块可传空包占位，解析成功后才加入待轮询队列。
  void wait_l2_dst_address(ipv4_address to, Packet p, resolution_cb cb);
};

// 适配上层取包回调，使协议号由注册入口统一确定。
template <ip_protocol_num ProtoNum>
inline void ipv4_l4<ProtoNum>::register_packet_provider(
    ipv4_traits::packet_provider_type func) {
  // 保存回调副本，让注册结束后的轮询仍可调用它。
  _inet.register_packet_provider([func] {
    // 每次轮询只向该协议请求一次。
    auto l4p = func();
    // 空结果原样返回，不构造占位报文。
    if (l4p) {
      // 用适配器绑定的协议号覆盖包中的原值。
      (*l4p).proto_num = ProtoNum;
    }
    return l4p;
  });
}

// 沿用 IPv4 的下一跳选择和等待机制，转交包与回调。
template <ip_protocol_num ProtoNum>
inline void ipv4_l4<ProtoNum>::wait_l2_dst_address(ipv4_address to, Packet p, resolution_cb cb) {
  _inet.wait_l2_dst_address(to, std::move(p), std::move(cb));
}

// 固定 IPv4 首部按线上布局排列，变长选项不计入结构体大小。
struct ip_hdr {
  // 首部长度以四字节为单位，包括选项。
  uint8_t ihl : 4;
  // 发送时写入版本号四。
  uint8_t ver : 4;
  // 差分服务字段，本地发包时清零。
  uint8_t dscp : 6;
  // 显式拥塞通知字段，本地发包时清零。
  uint8_t ecn : 2;
  // 本片从 IP 首部起的总字节数。
  uint16_t len;
  // 接收端用此标识区分同一地址对和协议的不同数据报。
  uint16_t id;
  // 高三位保存标志，低十三位以八字节为单位记录片偏移。
  uint16_t frag;
  // 标志位置按主机序位号定义，偏移左移三位换算为字节。
  enum class frag_bits : uint8_t { mf = 13, df = 14, reserved = 15, offset_shift = 3 };
  // 生存时间，本地封装初值为六十四。
  uint8_t ttl;
  // 接收端据此索引传输层处理器表。
  uint8_t ip_proto;
  // 只校验 IP 首部，独立于 TCP 校验值。
  uint16_t csum;
  // 发送主机地址，也是重组键的一部分。
  ipv4_address src_ip;
  // 最终目的地址，用于本机接收判断。
  ipv4_address dst_ip;
  // 标记可选字段起点，实际范围由 IHL 给出。
  uint8_t options[0];
  // 返回网络序副本，按字节存放的字段无需交换。
  ip_hdr hton() {
    ip_hdr hdr = *this;
    // 将长度、标识和标志偏移作为完整十六位值转换。
    hdr.len = ::hton(len);
    hdr.id = ::hton(id);
    hdr.frag = ::hton(frag);
    hdr.csum = ::hton(csum);
    // 两个地址都按三十二位整数写成网络序。
    hdr.src_ip.ip = ::hton(src_ip.ip);
    hdr.dst_ip.ip = ::hton(dst_ip.ip);
    return hdr;
  }
  // 返回主机序副本，保留包内原始字节供共享或转交。
  ip_hdr ntoh() {
    ip_hdr hdr = *this;
    // 恢复长度和标志数值后才可比较或提取位域。
    hdr.len = ::ntoh(len);
    hdr.id = ::ntoh(id);
    hdr.frag = ::ntoh(frag);
    hdr.csum = ::ntoh(csum);
    // 地址转换后才能与本机配置和连接键比较。
    hdr.src_ip = src_ip.ntoh();
    hdr.dst_ip = dst_ip.ntoh();
    return hdr;
  }

  // 在主机序字段中检查本片之后是否还有分片。
  bool mf() { return frag & (1 << uint8_t(frag_bits::mf)); }
  // 读取禁止分片标志，发送路径没有借此决定是否拆片。
  bool df() { return frag & (1 << uint8_t(frag_bits::df)); }
  // 左移三位并截为十六位，丢掉高三位标志并得到字节偏移。
  uint16_t offset() { return frag << uint8_t(frag_bits::offset_shift); }
} __attribute__((packed));

// 连接表的本地散列只用于查桶，选核另用带密钥的入站哈希。
template <typename InetTraits>
struct l4connid<InetTraits>::connid_hash : private std::hash<ipaddr>, private std::hash<uint16_t> {
  // 将两个地址和两个端口组合成无序容器的索引依据。
  size_t operator()(const l4connid<InetTraits>& id) const noexcept {
    using h1 = std::hash<ipaddr>;
    using h2 = std::hash<uint16_t>;
    // 异或不保留方向，碰撞时依靠四元组逐项比较。
    return h1::operator()(id.local_ip)
           ^ h1::operator()(id.foreign_ip)
           ^ h2::operator()(id.local_port)
           ^ h2::operator()(id.foreign_port);
  }
};

#endif /* CEPH_MSG_IP_H */
