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

#ifndef CEPH_DPDK_TCP_H_
#define CEPH_DPDK_TCP_H_

#include <unordered_map>
#include <map>
#include <queue>
#include <functional>
#include <deque>
#include <chrono>
#include <stdexcept>
#include <system_error>

#include "msg/async/dpdk/EventDPDK.h"

#include "include/utime.h"
#include "common/Throttle.h"
#include "common/ceph_time.h"
#include "common/ceph_crypto.h"
#include "msg/async/Event.h"
#include "IPChecksum.h"
#include "IP.h"
#include "const.h"
#include "byteorder.h"
#include "shared_ptr.h"
#include "PacketUtil.h"

#include "include/random.h"

// 报文首部由选项编码器和连接状态机共同使用。
struct tcp_hdr;

// 每个状态占独立一位，便于用掩码判断多个可能的当前状态。
enum class tcp_state : uint16_t {
  // 新建或已关闭的控制块不生成输出。
  CLOSED          = (1 << 0),
  // 表示等待主动打开请求，实际监听端口另由监听表维护。
  LISTEN          = (1 << 1),
  // 主动端已请求发送 SYN，等待对端回应。
  SYN_SENT        = (1 << 2),
  // 已收到对端 SYN，等待对本端 SYN 的确认。
  SYN_RECEIVED    = (1 << 3),
  // TCP 握手已完成，上层仍有自己的协议协商。
  ESTABLISHED     = (1 << 4),
  // 主动关闭后等待本端 FIN 被确认。
  FIN_WAIT_1      = (1 << 5),
  // 本端 FIN 已确认，等待对端结束发送。
  FIN_WAIT_2      = (1 << 6),
  // 已收到对端 FIN，等待本地关闭写方向。
  CLOSE_WAIT      = (1 << 7),
  // 两端同时关闭，尚缺对本端 FIN 的确认。
  CLOSING         = (1 << 8),
  // 被动关闭后已请求发送本端 FIN。
  LAST_ACK        = (1 << 9),
  // 当前实现进入此状态即清理，未保留等待计时。
  TIME_WAIT       = (1 << 10)
};

// 合并候选状态供 in_state 测试，控制块本身仍保存单个状态。
inline tcp_state operator|(tcp_state s1, tcp_state s2) {
  return tcp_state(uint16_t(s1) | uint16_t(s2));
}

inline std::ostream & operator<<(std::ostream & str, const tcp_state& s) {
  switch (s) {
    case tcp_state::CLOSED: return str << "CLOSED";
    case tcp_state::LISTEN: return str << "LISTEN";
    case tcp_state::SYN_SENT: return str << "SYN_SENT";
    case tcp_state::SYN_RECEIVED: return str << "SYN_RECEIVED";
    case tcp_state::ESTABLISHED: return str << "ESTABLISHED";
    case tcp_state::FIN_WAIT_1: return str << "FIN_WAIT_1";
    case tcp_state::FIN_WAIT_2: return str << "FIN_WAIT_2";
    case tcp_state::CLOSE_WAIT: return str << "CLOSE_WAIT";
    case tcp_state::CLOSING: return str << "CLOSING";
    case tcp_state::LAST_ACK: return str << "LAST_ACK";
    case tcp_state::TIME_WAIT: return str << "TIME_WAIT";
    default: return str << "UNKNOWN";
  }
}

// 保存握手选项的线格式和本连接协商所得的收发参数。
struct tcp_option {
  // The kind and len field are fixed and defined in TCP protocol
  // 类型四表示允许选择确认，时间戳类型在当前解析中按未知项跳过。
  enum class option_kind: uint8_t { mss = 2, win_scale = 3, sack = 4, timestamps = 8,  nop = 1, eol = 0 };
  // 长度按字节计，包含类型和存在时的长度字段。
  enum class option_len:  uint8_t { mss = 4, win_scale = 3, sack = 2, timestamps = 10, nop = 1, eol = 1 };
  // 最大段选项通告接收方允许的单段数据上限。
  struct mss {
    // 默认构造即填好类型及四字节总长。
    option_kind kind = option_kind::mss;
    option_len len = option_len::mss;
    // 只计算 TCP 载荷字节，不含协议头。
    uint16_t mss;
    // 仅数值字段跨字节，转换副本后写回报文。
    struct mss hton() {
      struct mss m = *this;
      m.mss = ::hton(m.mss);
      return m;
    }
  } __attribute__((packed));
  // 缩放选项给出还原通告窗口时的位移量。
  struct win_scale {
    // 类型和三字节长度随原位构造写入。
    option_kind kind = option_kind::win_scale;
    option_len len = option_len::win_scale;
    // 此值是移位次数，实际倍率为二的相应次幂。
    uint8_t shift;
  } __attribute__((packed));
  // 允许选择确认的选项只有类型与长度，没有确认区间。
  struct sack {
    option_kind kind = option_kind::sack;
    option_len len = option_len::sack;
  } __attribute__((packed));
  // 描述时间戳布局，当前 fill 不写入该选项。
  struct timestamps {
    // 固定前缀包含选项号和十字节总长。
    option_kind kind = option_kind::timestamps;
    option_len len = option_len::timestamps;
    // 发送端给出的时间戳值。
    uint32_t t1;
    // 回显对端的时间戳值。
    uint32_t t2;
  } __attribute__((packed));
  // 单字节空操作用于对齐末尾。
  struct nop {
    option_kind kind = option_kind::nop;
  } __attribute__((packed));
  // 单字节结束标记终止解析。
  struct eol {
    option_kind kind = option_kind::eol;
  } __attribute__((packed));
  // 选项区补齐到四字节才能编码首部偏移。
  static const uint8_t align = 4;

  // 从首部选项起点解析到不含末指针的边界。
  void parse(uint8_t* beg, uint8_t* end);
  // 将实际编码长度与预留字节数核对。
  uint8_t fill(tcp_hdr* th, uint8_t option_size);
  // 依据 SYN 和 ACK 判定主动通告还是按收到的选项应答。
  uint8_t get_size(bool syn_on, bool ack_on);

  // For option negotiattion
  // 应答时据此决定是否回送本端 MSS。
  bool _mss_received = false;
  // 记录对端是否提出窗口缩放。
  bool _win_scale_received = false;
  // 当前解析路径没有设置这个时间戳标志。
  bool _timestamps_received = false;
  // 仅记录对端的选择确认能力。
  bool _sack_received = false;

  // Option data
  // 对端未通告 MSS 时使用 536 字节作为发送分段上限。
  uint16_t _remote_mss = 536;
  // 按本地接口 MTU 算出的接收上限。
  uint16_t _local_mss;
  // 对端窗口还原时左移的位数，默认不放大。
  uint8_t _remote_win_scale = 0;
  // 本端窗口编码时右移的位数，主动握手时设为七。
  uint8_t _local_win_scale = 0;
};
// 按选项总字节数移动裸缓冲区游标。
inline uint8_t*& operator+=(uint8_t*& x, tcp_option::option_len len) { x += uint8_t(len); return x; }
// 同样的长度枚举也可累加到首部空间预算。
inline uint8_t& operator+=(uint8_t& x, tcp_option::option_len len) { x += uint8_t(len); return x; }

// 用独立类型区分环绕的 TCP 序号和普通长度。
struct tcp_sequence {
  // 保存模二的三十二次方的序号值。
  uint32_t raw;
};

// 收包后把四字节序号还原为主机序再比较。
tcp_sequence ntoh(tcp_sequence ts) {
  return tcp_sequence { ::ntoh(ts.raw) };
}

// 发送时对序号底层整数换序。
tcp_sequence hton(tcp_sequence ts) {
  return tcp_sequence { ::hton(ts.raw) };
}

inline std::ostream& operator<<(std::ostream& os, const tcp_sequence& s) {
  return os << s.raw;
}

// 将初始序号计算结果封装为序号类型。
inline tcp_sequence make_seq(uint32_t raw) { return tcp_sequence{raw}; }
// 原地推进允许越过无符号最大值。
inline tcp_sequence& operator+=(tcp_sequence& s, int32_t n) { s.raw += n; return s; }
// 回退也在相同的序号空间中进行。
inline tcp_sequence& operator-=(tcp_sequence& s, int32_t n) { s.raw -= n; return s; }
// 求段末边界时保留起始序号。
inline tcp_sequence operator+(tcp_sequence s, int32_t n) { return s += n; }
// 可由尾后位置得到最后一个已发序号。
inline tcp_sequence operator-(tcp_sequence s, int32_t n) { return s -= n; }
// 两序号先做无符号减法，再以有符号差判断相对距离。
inline int32_t operator-(tcp_sequence s, tcp_sequence q) { return s.raw - q.raw; }
// 相等只取决于底层序号是否相同。
inline bool operator==(tcp_sequence s, tcp_sequence q)  { return s.raw == q.raw; }
inline bool operator!=(tcp_sequence s, tcp_sequence q) { return !(s == q); }
// 比较依赖两点相距小于半个序号空间，可跨零判断先后。
inline bool operator<(tcp_sequence s, tcp_sequence q) { return s - q < 0; }
// 反向比较沿用同一距离规则。
inline bool operator>(tcp_sequence s, tcp_sequence q) { return q < s; }
// 包含相等情形的比较用于窗口和确认边界。
inline bool operator<=(tcp_sequence s, tcp_sequence q) { return !(s > q); }
inline bool operator>=(tcp_sequence s, tcp_sequence q) { return !(s < q); }

// 按报文字节紧凑排列固定首部，选项跟在结构末尾。
struct tcp_hdr {
  // 发送端口，收包后作为远端端口。
  uint16_t src_port;
  // 接收端口，初次 SYN 据此寻找监听者。
  uint16_t dst_port;
  // 本段起始序号，重传时沿用未确认位置。
  tcp_sequence seq;
  // 累计确认指向下一个期待收到的位置。
  tcp_sequence ack;
  // 保留位与首部长度共占一个字节。
  uint8_t rsvd1 : 4;
  // 从首部起点到载荷的距离，单位为四字节。
  uint8_t data_offset : 4;
  // 结束发送方向并占一个序号。
  uint8_t f_fin : 1;
  // 同步初始序号，握手时占一个序号。
  uint8_t f_syn : 1;
  // 复位请求终止匹配连接。
  uint8_t f_rst : 1;
  // 当前发送路径不主动设置推送标志。
  uint8_t f_psh : 1;
  // 置位时确认字段才参与发送状态更新。
  uint8_t f_ack : 1;
  // 紧急字段有效标志，当前接收分支尚未实现紧急数据处理。
  uint8_t f_urg : 1;
  // 控制位字节内剩余的保留区域。
  uint8_t rsvd2 : 2;
  // 通告窗口的十六位编码值，结合缩放位数还原。
  uint16_t window;
  // 软件填最终校验和，卸载时预填伪首部部分和。
  uint16_t checksum;
  // 紧急指针仅在紧急标志有效时有意义。
  uint16_t urgent;

  // 发包前在副本中换序所有多字节字段，单字节位域保持原样。
  tcp_hdr hton() {
    tcp_hdr hdr = *this;
    // 转换两端端口和两个序号，供对端按网络序解释。
    hdr.src_port = ::hton(src_port);
    hdr.dst_port = ::hton(dst_port);
    hdr.seq = ::hton(seq);
    hdr.ack = ::hton(ack);
    // 窗口、校验字段和紧急指针也按两字节转换。
    hdr.window = ::hton(window);
    hdr.checksum = ::hton(checksum);
    hdr.urgent = ::hton(urgent);
    return hdr;
  }

  // 返回主机序副本，保留包内原始首部供选项定位。
  tcp_hdr ntoh() {
    tcp_hdr hdr = *this;
    // 还原四元组中的端口以及后续窗口判断使用的序号。
    hdr.src_port = ::ntoh(src_port);
    hdr.dst_port = ::ntoh(dst_port);
    hdr.seq = ::ntoh(seq);
    hdr.ack = ::ntoh(ack);
    // 恢复窗口等字段的整数值，窗口缩放留给连接处理。
    hdr.window = ::ntoh(window);
    hdr.checksum = ::ntoh(checksum);
    hdr.urgent = ::ntoh(urgent);
    return hdr;
  }
} __attribute__((packed));

// 用类型标签区分 TCP 的乱序合并实例。
struct tcp_tag {};
// 以支持回绕比较的 TCP 序号索引报文片段。
using tcp_packet_merger = packet_merger<tcp_sequence, tcp_tag>;

// 单个事件中心对应的 TCP 实例持有连接表、监听表和输出轮询队列。
template <typename InetTraits>
class tcp {
 public:
  // 地址与下层协议接口由网络层特征提供。
  using ipaddr = typename InetTraits::address_type;
  using inet_type = typename InetTraits::inet_type;
  // 本端和对端的地址端口组成查表键。
  using connid = l4connid<InetTraits>;
  // 连接表沿用四元组定义的散列方式。
  using connid_hash = typename connid::connid_hash;
  // 面向已发起或已接收连接的可移动句柄。
  class connection;
  // 按端口维护等待上层取走的连接。
  class listener;
 private:
  // 每个四元组的协议状态由控制块保存。
  class tcb;

  // 延迟确认到期时请求按最新接收进度回包。
  class C_handle_delayed_ack : public EventCallback {
    // 借用拥有此回调的控制块，析构前须撤销定时器。
    tcb *tc;

   public:
    // 建立定时器回调与连接之间的反向引用。
    C_handle_delayed_ack(tcb *t): tc(t) { }
    // 到期事件已消费，先清编号再开始新一轮满段计数。
    void do_request(uint64_t r) {
      tc->_delayed_ack_fd.reset();
      tc->_nr_full_seg_received = 0;
      // 调度输出，仍可与待发送数据共用一个段。
      tc->output();
    }
  };

  // 超时事件将重发决策交回原控制块。
  class C_handle_retransmit : public EventCallback {
    // 原始指针不增加连接引用计数。
    tcb *tc;

   public:
    // 回调固定对应创建它的连接。
    C_handle_retransmit(tcb *t): tc(t) { }
    // 先解除旧编号，再允许重传逻辑按退避间隔重新登记。
    void do_request(uint64_t r) {
      tc->retransmit_fd.reset();
      // 根据当前状态区分 SYN、FIN 和数据重发。
      tc->retransmit();
    }
  };

  // 对端通告零窗口后由独立定时器触发探测。
  class C_handle_persist : public EventCallback {
    // 探测事件借用控制块中的发送窗口状态。
    tcb *tc;

   public:
    // 绑定本次探测所属的连接。
    C_handle_persist(tcb *t): tc(t) { }
    // 清除已触发的编号，以便登记下一轮探测。
    void do_request(uint64_t r) {
      tc->persist_fd.reset();
      // 临时允许探测组包并更新探测间隔。
      tc->persist();
    }
  };

  // 关闭时通过专用可读事件继续执行收尾。
  class C_all_data_acked : public EventCallback {
    // 由控制块保存回调，回调本身不拥有控制块。
    tcb *tc;

   public:
    // 把等待事件绑定到正在关闭的连接。
    C_all_data_acked(tcb *t): tc(t) {}
    // 正常排空和复位都可能唤醒此事件，不能据此认定发送成功。
    void do_request(uint64_t fd_or_id) {
      // 回收等待描述符并尝试推进关闭状态。
      tc->close_final_cleanup();
    }
  };

  // 从连接表移除前另持引用，推迟到事件中心处理外部事件时再释放。
  class C_actual_remove_tcb : public EventCallback {
    // 控制块可能还被套接字、地址解析或输出队列引用。
    lw_shared_ptr<tcb> tc;
   public:
    // 在擦除四元组前取得强引用。
    C_actual_remove_tcb(tcb *t): tc(t->shared_from_this()) {}
    // 回调销毁自身时释放这一份引用，最后一个持有者才触发析构。
    void do_request(uint64_t r) {
      delete this;
    }
  };

  // 控制块集中管理一个 TCP 字节流的序号、窗口、缓冲区与事件。
  class tcb : public enable_lw_shared_from_this<tcb> {
    // 握手和数据发送时间使用同一种粗粒度实时时钟。
    using clock_type = ceph::coarse_real_clock;
    // 为状态判断引入枚举别名，掩码组合仅用于测试。
    static constexpr tcp_state CLOSED         = tcp_state::CLOSED;
    static constexpr tcp_state LISTEN         = tcp_state::LISTEN;
    static constexpr tcp_state SYN_SENT       = tcp_state::SYN_SENT;
    static constexpr tcp_state SYN_RECEIVED   = tcp_state::SYN_RECEIVED;
    static constexpr tcp_state ESTABLISHED    = tcp_state::ESTABLISHED;
    static constexpr tcp_state FIN_WAIT_1     = tcp_state::FIN_WAIT_1;
    static constexpr tcp_state FIN_WAIT_2     = tcp_state::FIN_WAIT_2;
    static constexpr tcp_state CLOSE_WAIT     = tcp_state::CLOSE_WAIT;
    static constexpr tcp_state CLOSING        = tcp_state::CLOSING;
    static constexpr tcp_state LAST_ACK       = tcp_state::LAST_ACK;
    static constexpr tcp_state TIME_WAIT      = tcp_state::TIME_WAIT;
    // 从关闭状态出发，主动和被动握手分别切换状态。
    tcp_state _state = CLOSED;
    // 所属协议实例负责查表及调度发送。
    tcp& _tcp;
    // 借用所属驱动的事件表，编号只在该表内有效。
    UserspaceEventManager &manager;
    // 指回当前连接句柄，移动句柄时更新，析构时解除。
    connection* _conn = nullptr;
    // 握手成功后置位，查询时错误及流结束优先。
    bool _connect_done = false;
    // 本地地址用作发包源和连接键的一部分。
    ipaddr _local_ip;
    // 对端地址用于路由及下一跳解析。
    ipaddr _foreign_ip;
    // 本端监听端口或主动选出的源端口。
    uint16_t _local_port;
    // 对端端口取自主连接目标或被动来包。
    uint16_t _foreign_port;
    // 每个在途段保存可重发的载荷与确认记账依据。
    struct unacked_segment {
      // 部分确认时裁掉已经确认的前缀，只保留还需重传的字节。
      Packet p;
      // 初始载荷字节数不随裁剪变化，整段确认后按此归还配额。
      uint16_t data_len;
      // 初发时为零，超时或快速重发均递增。
      unsigned nr_transmits;
      // 初次组包时间，未重传的段可用于往返采样。
      clock_type::time_point tx_time;
    };
    // 发送方向分开维护还未组成段的数据和已经组段等待确认的数据。
    struct send {
      // 最早尚未获累计确认的序号。
      tcp_sequence unacknowledged;
      // 新数据使用的下一序号，重发不重复推进。
      tcp_sequence next;
      // 对端通告的窗口字节数。
      uint32_t window;
      // 还原对端窗口时的左移位数。
      uint8_t window_scale;
      // 对端可接收的最大段载荷字节数。
      uint16_t mss;
      // 预留发送紧急指针，当前输出关闭紧急标志。
      tcp_sequence urgent;
      // 最近一次采纳窗口更新时的段序号。
      tcp_sequence wl1;
      // 段序号相同时按这个确认号判断更新是否倒退。
      tcp_sequence wl2;
      // 首次发送与重发 SYN 共用本端初始序号。
      tcp_sequence initial;
      // 按发送顺序排列的未确认段，确认和重发都从队首开始。
      std::deque<unacked_segment> data;
      // 用户交入但尚未切分发送的包。
      std::deque<Packet> unsent;
      // 未发送队列中剩余的载荷字节总量。
      uint32_t unsent_len = 0;
      // 进入未发送队列前的过渡字节计数，当前 send 同步增减。
      uint32_t queued_len = 0;
      // 关闭收尾或清理时置位，禁止继续提交数据。
      bool closed = false;
      // Wait for all data are acked
      // 负一表示没有为等待数据排空分配额外事件。
      int _all_data_acked_fd = -1;
      // Limit number of data queued into send queue
      // 以字节限制用户交入且仍占用额度的数据。
      Throttle user_queue_space;
      // Round-trip time variation
      // 往返时间偏差的平滑估计，单位为微秒。
      std::chrono::microseconds rttvar;
      // Smoothed round-trip time
      // 平滑往返时间与偏差共同决定重传期限。
      std::chrono::microseconds srtt;
      // 首个样本直接初始化估计值，不套用历史权重。
      bool first_rto_sample = true;
      // 握手开始时间，在进入已建立状态时取样。
      clock_type::time_point syn_tx_time;
      // Congestion window
      // 拥塞控制给出的发送窗口，单位为字节。
      uint32_t cwnd;
      // Slow start threshold
      // 窗口达到此字节阈值后改为拥塞避免。
      uint32_t ssthresh;
      // Duplicated ACKs
      // 连续重复确认次数，第三次触发快速恢复判断。
      uint16_t dupacks = 0;
      // 握手控制段单独累计超时重试次数。
      unsigned syn_retransmit = 0;
      // 关闭控制段有独立的重试预算。
      unsigned fin_retransmit = 0;
      // 前两次重复确认期间 can_send 累计的有限发送额度。
      uint32_t limited_transfer = 0;
      // 恢复期部分确认次数，首次部分确认会重启计时。
      uint32_t partial_ack = 0;
      // 快速恢复的序号边界，累计确认越过它才完整恢复。
      tcp_sequence recover;
      // 探测组包期间临时允许一字节发送额度。
      bool window_probe = false;
      // 每个连接的用户发送额度上限初始化为 81920 字节。
      send(CephContext *c): user_queue_space(c, "DPDK::tcp::tcb::user_queue_space", 81920) {}
    } _snd;
    // 接收方向把可读字节和仍有缺口的区间分开存放。
    struct receive {
      // 首个尚未连续收到的序号，也是回包的累计确认号。
      tcp_sequence next;
      // 本端可通告的接收窗口字节数。
      uint32_t window;
      // 写入首部时将窗口右移的位数。
      uint8_t window_scale;
      // 本机接收段长上限，也用于识别满段。
      uint16_t mss;
      // 被动握手时初始化到首个期待的数据位置。
      tcp_sequence urgent;
      // 对端 SYN 携带的初始序号。
      tcp_sequence initial;
      // 连续载荷可按队列顺序一次移交给读取方。
      std::deque<Packet> data;
      // 尚未接上连续区间的载荷按起始序号合并。
      tcp_packet_merger out_of_order;
    } _rcv;
    // 在所属事件中心注册定时器和文件事件。
    EventCenter *center;
    // 连接自己的用户态编号，与监听编号分开。
    int fd;
    // positive means no errno, 0 means eof, nagetive means error
    // 正值允许继续读，零表示流结束，负值携带连接错误。
    int16_t _errno = 1;
    // 保存本端通告值和对端握手时提供的参数。
    tcp_option _option;
    // 延迟确认使用控制块持有的可复用回调。
    EventCallbackRef delayed_ack_event;
    // 有值表示已登记延迟确认时间事件。
    std::optional<uint64_t> _delayed_ack_fd;
    // Retransmission timeout
    // 重传间隔初始一秒，向事件中心传微秒计数。
    std::chrono::microseconds _rto{1000*1000};
    // 零窗口探测独立退避，启动时从当前重传间隔取值。
    std::chrono::microseconds _persist_time_out{1000*1000};
    // 采样所得的重传间隔至少一秒。
    static constexpr std::chrono::microseconds _rto_min{1000*1000};
    // 重传与窗口探测退避均以六十秒为上限。
    static constexpr std::chrono::microseconds _rto_max{60000*1000};
    // Clock granularity
    // 计算超时时给时钟误差至少一毫秒余量。
    static constexpr std::chrono::microseconds _rto_clk_granularity{1000};
    // SYN 和 FIN 各可超时重试五次，数据段判断是否还能超时重试时也计入快速重传。
    static constexpr uint16_t _max_nr_retransmit{5};
    // 可重复绑定到新重传期限的回调对象。
    EventCallbackRef retransmit_event;
    // 当前重传事件编号，替换前先删除旧事件。
    std::optional<uint64_t> retransmit_fd;
    // 窗口探测使用独立回调以免混淆重传。
    EventCallbackRef persist_event;
    // 关闭期间等待发送队列排空的文件事件回调。
    EventCallbackRef all_data_ack_event;
    // 空值表示目前没有挂起的窗口探测。
    std::optional<uint64_t> persist_fd;
    // 已累计的满段数，用于每两个满段立即确认一次。
    uint16_t _nr_full_seg_received = 0;
    // 为初始序号计算保存共享随机材料。
    struct isn_secret {
      // 512 bits secretkey for ISN generating
      // 十六个三十二位字组成一次初始化的输入。
      uint32_t key[16];
      // 初始化时逐字取随机值。
      isn_secret () {
        // 每轮填入一个完整宽度的无符号字。
        for (auto& k : key) {
          k = ceph::util::generate_random_number<uint32_t>(0, std::numeric_limits<uint32_t>::max());
        }
      }
    };
    // 同一模板实例的连接共享这份静态数据。
    static isn_secret _isn_secret;
    // 计算此次握手使用的本地起始序号。
    tcp_sequence get_isn();
    // 暂存已封装、尚未被下层取走的四层报文。
    circular_buffer<typename InetTraits::l4packet> _packetq;
    // 地址解析或轮询尚未消费时合并重复输出请求。
    bool _poll_active = false;
   public:
    // callback
    // 结束排空等待并按当前状态安排本地 FIN。
    void close_final_cleanup();
    std::ostream& _prefix(std::ostream *_dout);

   public:
    // 从四元组和所属 TCP 实例取得地址、事件编号与回调。
    tcb(tcp& t, connid id);
    // 撤销仍挂起的时间事件并回收连接编号。
    ~tcb();
    // 被动打开时接收首个 SYN 并准备应答。
    void input_handle_listen_state(tcp_hdr* th, Packet p);
    // 主动打开时判断 SYN、ACK 和复位是否有效。
    void input_handle_syn_sent_state(tcp_hdr* th, Packet p);
    // 其余状态共用序号检查、数据交付与关闭处理。
    void input_handle_other_state(tcp_hdr* th, Packet p);
    // 构造一个待取走的段，参数为真时重用最早未确认载荷。
    void output_one(bool data_retransmit = false);
    // 只有在途和未发数据均为空时才能直接开始正常关闭。
    bool is_all_data_acked();
    // 接管报文并返回入队字节数，确认另由收包路径处理。
    int send(Packet p);
    // 启动主动握手，结果通过事件和状态查询取得。
    void connect();
    // 取走全部连续数据，空结果还需结合连接错误判断。
    std::optional<Packet> read();
    // 撤销普通读写订阅，必要时另等排空事件。
    void close();
    // 从查找表撤销此连接，外部强引用仍可保留对象。
    void remove_from_tcbs() {
      // 按建连时一致的本端、对端顺序恢复查表键。
      auto id = connid{_local_ip, _foreign_ip, _local_port, _foreign_port};
      _tcp._tcbs.erase(id);
    }
    // 每轮至多交给 IP 层一个已封装的段。
    std::optional<typename InetTraits::l4packet> get_packet();
    // 合并输出请求，先异步解析下一跳再让下层轮询。
    void output() {
      // 已有解析或轮询请求时避免同一控制块重复排队。
      if (!_poll_active) {
        // 在调用地址解析前置位，回调可能直接取得缓存结果。
        _poll_active = true;

        // 捕获强引用，让解析等待期间控制块仍存活。
        auto tcb = this->shared_from_this();
        // 这里只请求地址，实际报文仍由控制块保存或在取包时生成。
        _tcp._inet.wait_l2_dst_address(_foreign_ip, Packet(), [tcb] (const ethernet_address &dst, Packet p, int r) {
          // 解析成功后将下一跳 MAC 和连接一起交给轮询队列。
          if (r == 0) {
            // 闭包按值捕获且未声明 mutable，传给 poll_tcb 时复制强引用，回调结束后队列仍持有控制块。
            tcb->_tcp.poll_tcb(dst, std::move(tcb));
          // 地址解析超时只在下面的主动握手状态直接结束连接。
          } else if (r == -ETIMEDOUT) {
            // in other states connection should time out
            // 只有 SYN_SENT 在这里清理，其他状态既不清除 _poll_active 也不重新排队。
            if (tcb->in_state(SYN_SENT)) {
              tcb->_errno = -ETIMEDOUT;
              // 清理连接表和收发队列，通知读者复查错误。
              tcb->cleanup();
            }
          // 解析忙时允许重新发起输出。
          } else if (r == -EBUSY) {
            // retry later
            // 先解除轮询占用，否则超时回调会被入口去重。
            tcb->_poll_active = false;
            // 到期由 retransmit 检查握手、FIN 和在途段，未组包的积压本身不会触发重发。
            tcb->start_retransmit_timer();
          }
        });
      }
    }

    // 读写适配器通过此值区分可用、流结束与负错误。
    int16_t get_errno() const {
      return _errno;
    }

    // 返回当前状态的引用，供收包分流判断。
    tcp_state& state() {
      return _state;
    }

    // 查询调用者本次可提交的用户队列字节数。
    uint64_t peek_sent_available() {
      // 未处于已建立状态时不向套接字提供新发送额度。
      if (!in_state(ESTABLISHED))
        return 0;
      // 配额按本地占用计算，不能据此推断对端窗口或网卡完成。
      uint64_t left = _snd.user_queue_space.get_max() - _snd.user_queue_space.get_current();
      return left;
    }

    // AsyncConnection 建连时将负值交给协议故障路径，零继续等待，正值才进入协议握手。
    int is_connected() const {
      // 错误或流结束覆盖此前握手成功的标志。
      if (_errno <= 0)
        return _errno;
      // 正常情况下零表示握手未完成，一表示已建立。
      return _connect_done;
    }

   private:
    // 使用本连接地址构造对来包的复位回复。
    void respond_with_reset(tcp_hdr* th);
    // 尝试把缓存区间接到顺序队列，返回是否新增连续数据。
    bool merge_out_of_order();
    // 把提前到达的载荷交给序号区间合并器。
    void insert_out_of_order(tcp_sequence seq, Packet p);
    // 接收窗口右缘裁剪尚未实现，调用会终止进程。
    void trim_receive_data_after_window();
    // 根据载荷字节数判定立即确认或登记延迟事件。
    bool should_send_ack(uint16_t seg_len);
    // 撤销未触发的确认定时器。
    void clear_delayed_ack();
    // 按窗口和设备能力从未发队列取一次载荷。
    Packet get_transmit_packet();
    // 强制走重发路径，调用前须有未确认段。
    void retransmit_one() {
      bool data_retransmit = true;
      // 仅把补发段放入连接队列，调用方另行请求轮询。
      output_one(data_retransmit);
    }
    // 从当前时刻按最新重传间隔重新计时。
    void start_retransmit_timer() {
      // 已有事件时先撤销，避免同一连接重复超时。
      if (retransmit_fd)
        center->delete_time_event(*retransmit_fd);
      // 微秒计数传给事件中心，保存新编号以便确认后取消。
      retransmit_fd.emplace(center->create_time_event(_rto.count(), retransmit_event));
    };
    // 停止等待未确认段的超时事件。
    void stop_retransmit_timer() {
      // 事件尚未触发时才需要向事件中心删除。
      if (retransmit_fd) {
        center->delete_time_event(*retransmit_fd);
        // 清空编号后下一次新发数据可以重新启动计时。
        retransmit_fd.reset();
      }
    };
    // 按零窗口探测自己的间隔登记一次回调。
    void start_persist_timer() {
      // 替换原有探测，避免同时存在多个探测期限。
      if (persist_fd)
        center->delete_time_event(*persist_fd);
      // 记录新编号供窗口重新开放时撤销。
      persist_fd.emplace(center->create_time_event(_persist_time_out.count(), persist_event));
    };
    // 停止零窗口探测，不影响数据重传。
    void stop_persist_timer() {
      // 只删除仍有编号的探测事件。
      if (persist_fd) {
        // 在清空编号之前用它取消旧回调。
        center->delete_time_event(*persist_fd);
        // 解除了注册后同步清除本地标记。
        persist_fd.reset();
      }
    };
    // 输出一次窗口探测并安排下一轮退避。
    void persist();
    // 超时后决定重发控制段、队首载荷或放弃连接。
    void retransmit();
    // 重复确认触发立即补发，绕过超时等待。
    void fast_retransmit();
    // 从发送时间采样并修正重传期限。
    void update_rto(clock_type::time_point tx_time);
    // 根据新增确认字节数扩大拥塞窗口。
    void update_cwnd(uint32_t acked_bytes);
    // 释放队列并撤销连接表项，控制块可能延后析构。
    void cleanup();
    // 估算本轮可取的载荷字节数，有限发送期间还会累计额度。
    uint32_t can_send() {
      // 探测时允许一个字节，即使对端通告窗口为零。
      if (_snd.window_probe) {
        return 1;
      }
      // Can not send more than advertised window allows
      // 窗口右界与发送游标之差先转无符号数，若右界退到游标之前，负差不会截为零。
      auto x = std::min(uint32_t(_snd.unacknowledged + _snd.window - _snd.next), _snd.unsent_len);
      // Can not send more than congestion window allows
      // 再以当前拥塞窗口限制本次取数。
      x = std::min(_snd.cwnd, x);
      // 前两个重复确认期间额外约束有限发送的在途总量。
      if (_snd.dupacks == 1 || _snd.dupacks == 2) {
        // RFC5681 Step 3.1
        // Send cwnd + 2 * smss per RFC3042
        // 统计尚未累计确认的有效载荷。
        auto flight = flight_size();
        // 在途预算以拥塞窗口加两个最大段为界。
        auto max = _snd.cwnd + 2 * _snd.mss;
        // 已超过预算时不给新额度，否则只取剩余额度以内。
        x = flight <= max ? std::min(x, max - flight) : 0;
        // 累加的是此次计算值，调用者即使只做判断也会改变统计。
        _snd.limited_transfer += x;
      // 进入快速恢复后一次最多允许一个发送段。
      } else if (_snd.dupacks >= 3) {
        // RFC5681 Step 3.5
        // Sent 1 full-sized segment at most
        x = std::min(uint32_t(_snd.mss), x);
      }
      return x;
    }
    // 统计重传队列中尚未被确认的载荷字节。
    uint32_t flight_size() {
      uint32_t size = 0;
      // 以裁剪后的实际长度求和，部分确认的前缀不再计算。
      std::for_each(_snd.data.begin(), _snd.data.end(),
                    [&] (unacked_segment& seg) { size += seg.p.len(); });
      return size;
    }
    // 从接口 MTU 扣除最小 IP 与 TCP 首部得到本端 MSS。
    uint16_t local_mss() {
      return _tcp.get_hw_features().mtu - tcp_hdr_len_min - InetTraits::ip_hdr_len_min;
    }
    // 封装后的包按对端 IP 进入本连接输出队列。
    void queue_packet(Packet p) {
      _packetq.emplace_back(
          typename InetTraits::l4packet{_foreign_ip, std::move(p)});
    }
    // 只激活读事件，数据、流结束和错误都可触发该通知。
    void signal_data_received() {
      manager.notify(fd, EVENT_READABLE);
    }
    // 对正在等待关闭的调用者发布排空信号。
    void signal_all_data_acked() {
      // 调用路径已检查在途队列，这里再要求有等待者且没有待发字节。
      if (_snd._all_data_acked_fd >= 0 && _snd.unsent_len == 0 && _snd.queued_len == 0)
        // 激活专用事件，避免与普通套接字可读混用。
        manager.notify(_snd._all_data_acked_fd, EVENT_READABLE);
    }
    // 主动打开先转到等待同步应答状态。
    void do_syn_sent() {
      _state = SYN_SENT;
      // 记录请求输出前的时间作为握手采样起点。
      _snd.syn_tx_time = clock_type::now();
      // Send <SYN> to remote
      // 输出按当前状态生成不带确认的 SYN。
      output();
    }
    // 被动或同时打开时等待对端确认本地 SYN。
    void do_syn_received() {
      _state = SYN_RECEIVED;
      // 记下应答调度时刻，供握手完成后计算超时。
      _snd.syn_tx_time = clock_type::now();
      // Send <SYN,ACK> to remote
      // 此状态同时满足 SYN 和 ACK 两个输出条件。
      output();
    }
    // 先完成 TCP 状态更新，再让事件循环看到读写就绪。
    void do_established() {
      _state = ESTABLISHED;
      // 以握手耗时初始化后续重传估计。
      update_rto(_snd.syn_tx_time);
      // 套接字下次查询可观察到握手成功。
      _connect_done = true;
      // 两方向都可唤醒，读事件本身不保证已有应用数据。
      manager.notify(fd, EVENT_READABLE|EVENT_WRITABLE);
    }
    // 收到有效复位时终止收发并唤醒相关等待者。
    void do_reset() {
      _state = CLOSED;
      // Free packets to be sent which are waiting for user_queue_space
      // 放弃未完成发送占用的用户队列额度。
      _snd.user_queue_space.reset();
      // 清空数据并摘除连接表项。
      cleanup();
      // 记录复位错误供读写适配器查询。
      _errno = -ECONNRESET;
      // 再次通知会由事件管理器合并到已有的读就绪位。
      manager.notify(fd, EVENT_READABLE);

      // 即使数据没有全部确认，也要解除关闭等待。
      if (_snd._all_data_acked_fd >= 0)
        manager.notify(_snd._all_data_acked_fd, EVENT_READABLE);
    }
    // 当前等待状态没有独立的两倍报文寿命定时器。
    void do_time_wait() {
      // FIXME: Implement TIME_WAIT state timer
      _state = TIME_WAIT;
      // 立即开始清理，后续来包无法再按原表项匹配。
      cleanup();
    }
    // 将连接明确标为关闭，再释放排队数据和表项。
    void do_closed() {
      _state = CLOSED;
      cleanup();
    }
    // 初始化发送序号空间，SYN 占用首个位置。
    void do_setup_isn() {
      _snd.initial = get_isn();
      // SYN 尚待确认，未确认起点仍是初始序号。
      _snd.unacknowledged = _snd.initial;
      // 首个数据字节从初始序号之后开始。
      _snd.next = _snd.initial + 1;
      // 用初始序号建立第一次快速恢复判断的基准。
      _snd.recover = _snd.initial;
    }
    // FIN 获确认后两个发送游标同时补进一格。
    void do_local_fin_acked() {
      _snd.unacknowledged += 1;
      _snd.next += 1;
    }
    // 两个握手状态的首次发送与重发均携带 SYN。
    bool syn_needs_on() {
      return in_state(SYN_SENT | SYN_RECEIVED);
    }
    // 只有处于待发 FIN 的关闭阶段且没有积压数据才设置 FIN。
    bool fin_needs_on() {
      return in_state(FIN_WAIT_1 | CLOSING | LAST_ACK) && _snd.closed &&
             _snd.unsent_len == 0 && _snd.queued_len == 0;
    }
    // 主动首个 SYN 尚无对端序号可确认。
    bool ack_needs_on() {
      return !in_state(CLOSED | LISTEN | SYN_SENT);
    }
    // 判定对端发送方向已结束或连接已关闭的状态集合。
    bool foreign_will_not_send() {
      return in_state(CLOSING | TIME_WAIT | CLOSE_WAIT | LAST_ACK | CLOSED);
    }
    // 按位求交使同一判断能匹配多个候选状态。
    bool in_state(tcp_state state) {
      return uint16_t(_state) & uint16_t(state);
    }
    // 结束一轮恢复，同时清除重复确认、有限发送及部分确认统计。
    void exit_fast_recovery() {
      _snd.dupacks = 0;
      _snd.limited_transfer = 0;
      _snd.partial_ack = 0;
    }
    // 消费累计确认覆盖的队首范围并返回本次确认量。
    uint32_t data_segment_acked(tcp_sequence seg_ack);
    // 依据段首、段尾和接收窗口判断是否继续处理。
    bool segment_acceptable(tcp_sequence seg_seq, unsigned seg_len);
    // 从握手首部和选项建立双向窗口与初始拥塞控制参数。
    void init_from_options(tcp_hdr* th, uint8_t* opt_start, uint8_t* opt_end);
    // 允许外层句柄在移动时维护反向指针。
    friend class connection;

    // 事件回调直接访问对应的计时与关闭状态。
    friend class C_handle_delayed_ack;
    friend class C_handle_retransmit;
    friend class C_handle_persist;
    friend class C_all_data_acked;
  };

  // 所属 Ceph 上下文供限流器等连接资源使用。
  CephContext *cct;
  // ipv4_l4<ip_protocol_num::tcp>
  // 借用 IPv4 提供的四层接口，登记取包函数并请求地址解析。
  inet_type& _inet;
  // 控制块和工作队列使用同一事件中心。
  EventCenter *center;
  // 引用该中心 DPDK 驱动内的用户态事件管理器。
  UserspaceEventManager &manager;
  // 按四元组持有控制块，半开连接也会占表项。
  std::unordered_map<connid, lw_shared_ptr<tcb>, connid_hash> _tcbs;
  // 按本地端口借用监听对象，停止监听时须摘除。
  std::unordered_map<uint16_t, listener*> _listening;
  // 为临时端口抽样引擎提供初始种子。
  std::random_device _rd;
  // 同一 TCP 实例连续抽取候选端口。
  std::default_random_engine _e;
  // 主动连接的端口候选区间包含两端。
  std::uniform_int_distribution<uint16_t> _port_dist{41952, 65535};
  // 已获得下一跳地址的连接在此等待 IP 层取包。
  circular_buffer<std::pair<lw_shared_ptr<tcb>, ethernet_address>> _poll_tcbs;
  // queue for packets that do not belong to any tcb
  // 没有关联控制块的复位等报文单独排队。
  circular_buffer<ipv4_traits::l4packet> _packetq;
  // 独立报文按包长占用共享字节额度。
  Throttle _queue_space;
  // Limit number of data queued into send queue
 public:
  // 套接字持有可移动的连接句柄，让控制块可跨异步操作存活。
  class connection {
    // 与连接表和待轮询队列共享控制块所有权。
    lw_shared_ptr<tcb> _tcb;
   public:
    // 接管引用后将控制块反向指针指向当前句柄。
    explicit connection(lw_shared_ptr<tcb> tcbp) : _tcb(std::move(tcbp)) { _tcb->_conn = this; }
    // 禁止复制，避免两个句柄分别发起关闭。
    connection(const connection&) = delete;
    // 移动只转交引用，原句柄析构时没有控制块可关。
    connection(connection&& x) noexcept : _tcb(std::move(x._tcb)) {
      // 修正控制块中原本指向旧句柄的地址。
      _tcb->_conn = this;
    }
    // 尚持有控制块时启动关闭流程。
    ~connection();
    // 赋值也不允许复制连接所有权。
    void operator=(const connection&) = delete;
    // 移动赋值先结束旧连接，再就地接管新连接。
    connection& operator=(connection&& x) {
      // 自移动不能先析构唯一的来源。
      if (this != &x) {
        // 显式析构会触发旧句柄的读写收尾。
        this->~connection();
        // 用移动构造重新建立新控制块的反向关联。
        new (this) connection(std::move(x));
      }
      return *this;
    }
    // 返回供事件中心注册的连接编号。
    int fd() const {
      return _tcb->fd;
    }
    // 转交载荷所有权，返回本地接受的字节数或负错误。
    int send(Packet p) {
      return _tcb->send(std::move(p));
    }
    // 只读出已连续到达的数据。
    std::optional<Packet> read() {
      return _tcb->read();
    }
    // 套接字可在读取空结果前检查流结束和故障。
    int16_t get_errno() const {
      return _tcb->get_errno();
    }
    // 当前读半关闭接口没有额外动作。
    void close_read();
    // 写半关闭会触发数据排空和 FIN 流程。
    void close_write();
    // 为 accept 提供对端 IPv4 地址，此处未填写远端端口。
    entity_addr_t remote_addr() const {
      entity_addr_t addr;
      // 先转换为网络序再复制到套接字地址字段。
      auto net_ip = _tcb->_foreign_ip.hton();
      memcpy((void*)&addr.in4_addr().sin_addr.s_addr,
             &net_ip, sizeof(addr.in4_addr().sin_addr.s_addr));
      // 明确标为 IPv4 地址族。
      addr.set_family(AF_INET);
      return addr;
    }
    // 向上层暴露本地发送队列剩余字节数。
    uint64_t peek_sent_available() {
      return _tcb->peek_sent_available();
    }
    // 传回非阻塞握手查询结果，保留负错误码。
    int is_connected() const { return _tcb->is_connected(); }
  };
  // 每个监听端口拥有独立的已建立连接队列和可读事件。
  class listener {
    // 监听对象借用管理该端口的协议实例。
    tcp& _tcp;
    // 本地端口是监听表的唯一查找键。
    uint16_t _port;
    // 未登记或已撤销时没有有效事件编号。
    int _fd = -1;
    // 供 accept 适配器查询的状态，构造时为零。
    int16_t _errno;
    // 握手已完成但尚未被上层接收的句柄按到达顺序排列。
    std::queue<connection> _q;
    // 积压限制以等待接收的连接数计。
    size_t _q_max_length;

   private:
    // 构造仅保存端口和上限，登记动作留给 listen。
    listener(tcp& t, uint16_t port, size_t queue_length)
        : _tcp(t), _port(port), _errno(0), _q(), _q_max_length(queue_length) {
    }
   public:
    // 监听表记录对象地址，禁止复制出另一个注册者。
    listener(const listener&) = delete;
    void operator=(const listener&) = delete;
    // 移动时转交积压队列，此初始化列表没有传递队列上限。
    listener(listener&& x)
        : _tcp(x._tcp), _port(x._port), _fd(std::move(x._fd)), _errno(x._errno),
          _q(std::move(x._q)) {
      // 若已有编号则重定向监听表，整数移动本身不会清空源编号。
      if (_fd >= 0)
        _tcp._listening[_port] = this;
    }
    // 析构时放弃未取走的连接并撤销监听。
    ~listener() {
      abort_accept();
    }
    // 在本 TCP 实例注册端口和监听事件。
    int listen() {
      // 端口已有监听者时返回地址占用，不覆盖旧表项。
      if (_tcp._listening.find(_port) != _tcp._listening.end())
        return -EADDRINUSE;
      // 注册对象后再分配用于通知新连接的编号。
      _tcp._listening.emplace(_port, this);
      _fd = _tcp.manager.get_eventfd();
      return 0;
    }
    // 非阻塞取走一个已完成握手的连接。
    std::optional<connection> accept() {
      std::optional<connection> c;
      // 仅在非空时先移出队首再弹出，避免销毁所接收的连接。
      if (!_q.empty()) {
        c = std::move(_q.front());
        _q.pop();
      }
      // 空结果由套接字适配器转换为稍后重试。
      return c;
    }
    // 停止接收时先释放积压句柄，再撤销端口和事件。
    void abort_accept() {
      // 逐项弹出会触发仍持有控制块的句柄析构。
      while (!_q.empty())
        _q.pop();
      // 未成功登记或已经关闭时不再重复回收。
      if (_fd >= 0) {
        // 先让后续 SYN 无法找到旧监听者。
        _tcp._listening.erase(_port);
        // 归还事件编号并标为无效。
        _tcp.manager.close(_fd);
        _fd = -1;
      }
    }
    // 提供监听层错误状态，空队列另用可选值表示。
    int16_t get_errno() const {
      return _errno;
    }
    // 队列长度等于上限时拒绝新入队。
    bool full() const {
      return _q.size() == _q_max_length;
    }
    // 事件中心监听这个编号以触发 accept。
    int fd() const {
      return _fd;
    }
    // 协议实例负责构造监听对象和向其队列投递连接。
    friend class tcp;
  };
 public:
  // 绑定网络层与事件中心并注册输出提供函数。
  explicit tcp(CephContext *c, inet_type& inet, EventCenter *cen);
  // 按到达方向的两端地址和 TCP 端口分发来包。
  void received(Packet p, ipaddr from, ipaddr to);
  // 向分流散列补入传输层端口。
  bool forward(forward_hash& out_hash_data, Packet& p, size_t off);
  // 建立未登记的监听对象，默认最多积压一百个已建立连接。
  listener listen(uint16_t port, size_t queue_length = 100);
  // 为指定地址启动握手，返回时可能仍在等待响应。
  connection connect(const entity_addr_t &addr);
  // 从下层接口查询 MTU、校验卸载和分段能力。
  const hw_features& get_hw_features() const { return _inet._inet.get_hw_features(); }
  // 保存地址解析结果和控制块强引用供下一轮取包。
  void poll_tcb(const ethernet_address &dst, lw_shared_ptr<tcb> tcb) {
    _poll_tcbs.emplace_back(std::move(tcb), dst);
  }
  // 握手完成后再次查找监听者并投递可接收句柄。
  bool push_listen_queue(uint16_t port, tcb *t) {
    auto listener = _listening.find(port);
    // 端口已撤销或积压已满时拒绝投递。
    if (listener == _listening.end() || listener->second->full()) {
      return false;
    }
    // 先让队列持有连接，再通知监听编号可读。
    listener->second->_q.push(connection(t->shared_from_this()));
    // 监听事件提示可以尝试 accept，多次入队可合并为一次通知。
    manager.notify(listener->second->_fd, EVENT_READABLE);
    return true;
  }

 private:
  // 无需控制块的报文走独立限流及地址解析。
  void send_packet_without_tcb(ipaddr from, ipaddr to, Packet p);
  // 以收到的主机序首部为依据生成反向复位包。
  void respond_with_reset(tcp_hdr* rth, ipaddr local_ip, ipaddr foreign_ip);
  friend class listener;
};

// 从事件中心取得 DPDK 专用事件表，并为 IPv4 注册按需取包入口。
template <typename InetTraits>
tcp<InetTraits>::tcp(CephContext *c, inet_type& inet, EventCenter *cen)
    : cct(c), _inet(inet), center(cen),
      // 此转换依赖传入的事件中心已选用 DPDKDriver。
      manager(static_cast<DPDKDriver*>(cen->get_driver())->manager),
      // 用随机设备初始化端口抽样，独立报文共享 81920 字节配额。
      _e(_rd()), _queue_space(cct, "DPDK::tcp::queue_space", 81920) {
  // 可变闭包保存轮询次数，初值为零，独立报文出队不会增加计数。
  int tcb_polled = 0u;
  // 下层每次调用最多得到一个四层报文。
  _inet.register_packet_provider([this, tcb_polled] () mutable {
    std::optional<typename InetTraits::l4packet> l4p;
    // 对本轮候选连接数取快照，重新排队的连接留到以后。
    auto c = _poll_tcbs.size();
    // 计数为 128 的倍数或没有候选连接时优先取独立报文。
    if (!_packetq.empty() && (!(tcb_polled % 128) || c == 0)) {
      // 移走队首报文后才能释放队列节点。
      l4p = std::move(_packetq.front());
      _packetq.pop_front();
      // 这里归还的是排队空间，尚未发生网卡发送完成。
      _queue_space.put(l4p->p.len());
    } else {
      // 最多扫描快照中的连接，遇到第一个有效报文就停止。
      while (c--) {
        // 计数按尝试轮询的连接增加，包括没有返回报文的连接。
        tcb_polled++;
        lw_shared_ptr<tcb> tcb;
        ethernet_address dst;
        // 一起取出连接引用和已解析的下一跳地址。
        std::tie(tcb, dst) = std::move(_poll_tcbs.front());
        _poll_tcbs.pop_front();
        // 由连接选择已封装报文或现场组段，关闭连接可能返回空。
        l4p = std::move(tcb->get_packet());
        // 只有取得包时才补上对应的链路层目的地址。
        if (l4p) {
          l4p->e_dst = dst;
          break;
        }
      }
    }
    // 空结果通知下层本次没有可提供的 TCP 包。
    return l4p;
  });
}

// 构造指定积压上限的监听者，实际端口冲突在 listener::listen 检查。
template <typename InetTraits>
auto tcp<InetTraits>::listen(uint16_t port, size_t queue_length) -> listener {
  return listener(*this, port, queue_length);
}

// 主动连接需同时满足四元组空闲和返回流量归属当前工作线程。
template <typename InetTraits>
typename tcp<InetTraits>::connection tcp<InetTraits>::connect(const entity_addr_t &addr) {
  uint16_t src_port;
  connid id;
  // 源地址取当前网络接口，对端地址和端口来自连接目标。
  auto src_ip = _inet._inet.host_address();
  auto dst_ip = ipv4_address(addr);
  auto dst_port = addr.get_port();

  // 反复抽取临时端口直到满足条件，此处没有尝试次数上限。
  do {
    src_port = _port_dist(_e);
    // 每个候选端口都会改变连接键和接收分流结果。
    id = connid{src_ip, dst_ip, src_port, (uint16_t)dst_port};
    // 同一四元组尚在表内时不能复用。
    if (_tcbs.find(id) == _tcbs.end()) {
      // 单硬件队列直接接受，多队列要求散列映射到当前事件中心。
      if (_inet._inet.netif()->hw_queues_count() == 1 ||
          _inet._inet.netif()->hash2cpu(
              id.hash(_inet._inet.netif()->rss_key())) == center->get_id())
        break;
    }
  } while (true);

  // 用选定的四元组创建持有独立事件编号的控制块。
  auto tcbp = make_lw_shared<tcb>(*this, id);
  // 先放入连接表，收到应答时才能定位正在握手的控制块。
  _tcbs.insert({id, tcbp});
  // 发起 SYN 调度，握手在后续收包时完成。
  tcbp->connect();
  // 返回句柄与散列表共享同一个控制块。
  return connection(tcbp);
}

// 接收分流沿用包内原始字节序的端口对。
template <typename InetTraits>
bool tcp<InetTraits>::forward(forward_hash& out_hash_data, Packet& p, size_t off) {
  // 从调用者给出的字节偏移读取固定 TCP 首部。
  auto th = p.get_header<tcp_hdr>(off);
  // 取不到完整首部时不追加任何端口。
  if (th) {
    out_hash_data.push_back(th->src_port);
    out_hash_data.push_back(th->dst_port);
  }
  // 返回真也可能未取得首部，不能据此认定报文通过校验。
  return true;
}

// IPv4 已剥离自身首部，从 TCP 首部开始校验并查找控制块。
template <typename InetTraits>
void tcp<InetTraits>::received(Packet p, ipaddr from, ipaddr to) {
  auto th = p.get_header<tcp_hdr>(0);
  // 固定首部不完整时直接丢弃。
  if (!th) {
    return;
  }
  // th->data_offset is correct even before ntoh()
  // 偏移字段以四字节为单位，这里只检查不短于固定首部。
  if (unsigned(th->data_offset * 4) < sizeof(*th)) {
    return;
  }

  // 未启用接收校验卸载时由软件验证整个 TCP 段。
  if (!get_hw_features().rx_csum_offload) {
    checksummer csum;
    // 先计入源和目的 IP、协议及段长，再覆盖首部和载荷。
    InetTraits::tcp_pseudo_header_checksum(csum, from, to, p.len());
    csum.sum(p);
    // 含收到的校验字段一起计算后结果非零即丢包。
    if (csum.get() != 0) {
      return;
    }
  }
  // 对主机序副本做查表和状态判断，包内字节保留给后续解析。
  auto h = th->ntoh();
  // 接收方向以目的端为本端，将源端放在对端位置。
  auto id = connid{to, from, h.dst_port, h.src_port};
  auto tcbi = _tcbs.find(id);
  lw_shared_ptr<tcb> tcbp;
  // 未匹配已知四元组时才按本地端口寻找监听者。
  if (tcbi == _tcbs.end()) {
    auto listener = _listening.find(id.local_port);
    // 未监听或积压已满都不新建控制块。
    if (listener == _listening.end() || listener->second->full()) {
      // 1) In CLOSE state
      // 1.1 all data in the incoming segment is discarded.  An incoming
      // segment containing a RST is discarded. An incoming segment not
      // containing a RST causes a RST to be sent in response.
      // FIXME:
      //      if ACK off: <SEQ=0><ACK=SEG.SEQ+SEG.LEN><CTL=RST,ACK>
      //      if ACK on:  <SEQ=SEG.ACK><CTL=RST>
      // 交给复位入口决定回包，收到的 RST 会被静默忽略。
      return respond_with_reset(&h, id.local_ip, id.foreign_ip);
    } else {
      // 2) In LISTEN state
      // 2.1 first check for an RST
      // 监听者没有这条连接可供复位，直接丢弃。
      if (h.f_rst) {
        // An incoming RST should be ignored
        return;
      }
      // 2.2 second check for an ACK
      // 对尚未建立控制块的流，带 ACK 的来包不能发起被动打开。
      if (h.f_ack) {
        // Any acknowledgment is bad if it arrives on a connection
        // still in the LISTEN state.
        // <SEQ=SEG.ACK><CTL=RST>
        // 使用来包的确认号构造复位序号。
        return respond_with_reset(&h, id.local_ip, id.foreign_ip);
      }
      // 2.3 third check for a SYN
      // 只有通过前述检查的 SYN 才创建半开连接。
      if (h.f_syn) {
        // check the security
        // NOTE: Ignored for now
        // 创建时便为该连接分配独立编号。
        tcbp = make_lw_shared<tcb>(*this, id);
        // 登记半开控制块，使末次握手确认可命中原连接。
        _tcbs.insert({id, tcbp});
        // 转交首包初始化接收序号和应答选项，此时仍未进入接收队列。
        return tcbp->input_handle_listen_state(&h, std::move(p));
      }
      // 2.4 fourth other text or control
      // So you are unlikely to get here, but if you do, drop the
      // segment, and return.
      // 既无有效建连请求也无已知连接，丢弃其余内容。
      return;
    }
  } else {
    // 取得局部强引用，处理过程中即使删表仍能用完控制块。
    tcbp = tcbi->second;
    // 主动打开等待响应时使用专门的确认范围检查。
    if (tcbp->state() == tcp_state::SYN_SENT) {
      // 3) In SYN_SENT State
      // 移交来包，可能建立连接、转为同时打开或被复位。
      return tcbp->input_handle_syn_sent_state(&h, std::move(p));
    } else {
      // 4) In other state, can be one of the following:
      // SYN_RECEIVED, ESTABLISHED, FIN_WAIT_1, FIN_WAIT_2
      // CLOSE_WAIT, CLOSING, LAST_ACK, TIME_WAIT
      // 其余已登记状态共同处理确认、载荷及关闭标志。
      return tcbp->input_handle_other_state(&h, std::move(p));
    }
  }
}

// Send packet does not belong to any tcb
// 复位等独立报文无需连接队列，先占用协议实例的共享额度。
template <typename InetTraits>
void tcp<InetTraits>::send_packet_without_tcb(ipaddr from, ipaddr to, Packet p) {
  // 不能立即取得整个包的字节额度时直接丢弃。
  if (_queue_space.get_or_fail(p.len())) { // drop packets that do not fit the queue
    // 载荷所有权交给地址解析路径，跨网段时解析网关地址。
    _inet.wait_l2_dst_address(to, std::move(p), [this, to] (const ethernet_address &e_dst, Packet p, int r) mutable {
      // 只在成功时入队，失败分支未在此归还先前取得的额度。
      if (r == 0)
        _packetq.emplace_back(ipv4_traits::l4packet{to, std::move(p), e_dst, ip_protocol_num::tcp});
    });
  }
}

// 最后持有该句柄内容的对象析构时发起关闭。
template <typename InetTraits>
tcp<InetTraits>::connection::~connection() {
  // 移动后的源句柄不再持有控制块，无须重复收尾。
  if (_tcb) {
    // 先断开借用指针，避免后续异步路径指回已析构的句柄。
    _tcb->_conn = nullptr;
    // 读侧当前为空操作，写侧负责实际关闭。
    close_read();
    close_write();
  }
}

// 保存四元组和事件中心，为每个连接建立回调及发送额度。
template <typename InetTraits>
tcp<InetTraits>::tcb::tcb(tcp& t, connid id)
    : _tcp(t), manager(t.manager), _local_ip(id.local_ip) , _foreign_ip(id.foreign_ip),
      _local_port(id.local_port), _foreign_port(id.foreign_port),
      // 用协议上下文构造本连接的字节限流器。
      _snd(_tcp.cct),
      center(t.center),
      // 从同一驱动分配读写共用的用户态编号。
      fd(t.manager.get_eventfd()),
      // 三种时间事件与排空文件事件各有一个借用本对象的回调。
      delayed_ack_event(new tcp<InetTraits>::C_handle_delayed_ack(this)),
      retransmit_event(new tcp<InetTraits>::C_handle_retransmit(this)),
      persist_event(new tcp<InetTraits>::C_handle_persist(this)),
      all_data_ack_event(new tcp<InetTraits>::C_all_data_acked(this)) {}

// 控制块最后一份引用释放后，按注册关系拆除回调资源。
template <typename InetTraits>
tcp<InetTraits>::tcb::~tcb()
{
  // 仍在等待延迟确认时先撤销对应时间事件。
  if (_delayed_ack_fd)
    center->delete_time_event(*_delayed_ack_fd);
  // 防止数据重传回调再次引用本对象。
  if (retransmit_fd)
    center->delete_time_event(*retransmit_fd);
  // 窗口探测有独立的事件编号，也需单独撤销。
  if (persist_fd)
    center->delete_time_event(*persist_fd);
  // 取消时间事件后释放控制块创建的四个回调。
  delete delayed_ack_event;
  delete retransmit_event;
  delete persist_event;
  delete all_data_ack_event;
  // 最后把主事件编号还给驱动，排空编号另在关闭收尾时释放。
  manager.close(fd);
  fd = -1;
}

// 复用协议实例的独立发包通道，回复方向由控制块地址确定。
template <typename InetTraits>
void tcp<InetTraits>::tcb::respond_with_reset(tcp_hdr* rth)
{
  _tcp.respond_with_reset(rth, _local_ip, _foreign_ip);
}

// 根据累计确认逐段释放额度，再处理未覆盖整个队首的余量。
template <typename InetTraits>
uint32_t tcp<InetTraits>::tcb::data_segment_acked(tcp_sequence seg_ack) {
  // 只统计本次新确认的部分，供快速恢复调整窗口。
  uint32_t total_acked_bytes = 0;
  // Full ACK of segment
  // 确认号达到当前队首剩余载荷的尾后位置时可移除整段。
  while (!_snd.data.empty()
         && (_snd.unacknowledged + _snd.data.front().p.len() <= seg_ack)) {
    // 之前已裁掉的前缀不能重复计入本次确认。
    auto acked_bytes = _snd.data.front().p.len();
    // 先推进未确认边界，下一轮据此判断下一个段。
    _snd.unacknowledged += acked_bytes;
    // Ignore retransmitted segments when setting the RTO
    // 重传后无法区分应答对应哪次发送，跳过往返采样。
    if (_snd.data.front().nr_transmits == 0) {
      // 用首次组包时间更新后续重传间隔。
      update_rto(_snd.data.front().tx_time);
    }
    // 按新增字节扩展拥塞窗口并累计本次进展。
    update_cwnd(acked_bytes);
    total_acked_bytes += acked_bytes;
    // 配额在整段确认时按初始长度一次归还，包括此前已裁掉的字节。
    _snd.user_queue_space.put(_snd.data.front().data_len);
    // 通知本地套接字可重试写入，尚未涉及消息层确认。
    manager.notify(fd, EVENT_WRITABLE);
    // 移除队首的重传记录，再检查下一段是否也被覆盖。
    _snd.data.pop_front();
  }
  // Partial ACK of segment
  // 整段处理后确认号仍领先时继续消费剩余序号差。
  if (_snd.unacknowledged < seg_ack) {
    auto acked_bytes = seg_ack - _snd.unacknowledged;
    // 只有存在数据段才裁剪，握手确认也可能推进序号。
    if (!_snd.data.empty()) {
      auto& unacked_seg = _snd.data.front();
      // 保留未确认后缀供重发，此处尚不归还整段额度。
      unacked_seg.p.trim_front(acked_bytes);
    }
    // 按确认号推进边界并将差额计入窗口更新。
    _snd.unacknowledged = seg_ack;
    update_cwnd(acked_bytes);
    total_acked_bytes += acked_bytes;
  }
  // 返回本次推进量，供部分恢复逻辑扣减拥塞窗口。
  return total_acked_bytes;
}

// 根据载荷是否为空和接收窗口是否开放选择序号检查方式。
template <typename InetTraits>
bool tcp<InetTraits>::tcb::segment_acceptable(tcp_sequence seg_seq, unsigned seg_len) {
  // 零窗口只接收恰好位于下一期待位置的空段。
  if (seg_len == 0 && _rcv.window == 0) {
    // SEG.SEQ = RCV.NXT
    return seg_seq == _rcv.next;
  // 开窗时空段序号必须落入左闭右开的窗口。
  } else if (seg_len == 0 && _rcv.window > 0) {
    // RCV.NXT =< SEG.SEQ < RCV.NXT+RCV.WND
    return (_rcv.next <= seg_seq) && (seg_seq < _rcv.next + _rcv.window);
  // 非空段只测试首字节或末字节是否落在窗口内。
  } else if (seg_len > 0 && _rcv.window > 0) {
    // RCV.NXT =< SEG.SEQ < RCV.NXT+RCV.WND
    //    or
    // RCV.NXT =< SEG.SEQ+SEG.LEN-1 < RCV.NXT+RCV.WND
    // 段首在窗口内即可通过，右侧超出部分没有在这里裁剪。
    bool x = (_rcv.next <= seg_seq) && seg_seq < (_rcv.next + _rcv.window);
    // 段尾是起点加长度减一，可识别带重复前缀的来包。
    bool y = (_rcv.next <= seg_seq + seg_len - 1) && (seg_seq + seg_len - 1 < _rcv.next + _rcv.window);
    return x || y;
  } else  {
    // SEG.LEN > 0 RCV.WND = 0, not acceptable
    // 零窗口拒绝带载荷的报文。
    return false;
  }
}

// 把对端握手参数转换为本连接收发方向的窗口与拥塞控制初值。
template <typename InetTraits>
void tcp<InetTraits>::tcb::init_from_options(tcp_hdr* th, uint8_t* opt_start, uint8_t* opt_end) {
  // Handle tcp options
  // 解析只更新识别出的选项，缺失项沿用控制块当前值。
  _option.parse(opt_start, opt_end);

  // Remote receive window scale factor
  // 对端通告的缩放决定本端怎样解释发送额度。
  _snd.window_scale = _option._remote_win_scale;
  // Local receive window scale factor
  // 本端缩放用于编码对外公布的接收窗口。
  _rcv.window_scale = _option._local_win_scale;

  // Maximum segment size remote can receive
  // 发送时遵守对端可接收的最大载荷。
  _snd.mss = _option._remote_mss;
  // Maximum segment size local can receive
  // 接收段长按本地 MTU 计算，并写回供握手应答使用。
  _rcv.mss = _option._local_mss = local_mss();

  // Linux's default window size
  // 本端用固定基值放大，对端窗口则由来包字段放大。
  _rcv.window = 29200 << _rcv.window_scale;
  _snd.window = th->window << _snd.window_scale;

  // Segment sequence number used for last window update
  // 记录建立窗口时的序号及确认号，供后续更新比较。
  _snd.wl1 = th->seq;
  // Segment acknowledgment number used for last window update
  _snd.wl2 = th->ack;

  // Setup initial congestion window
  // 大于 2190 字节的 MSS 仅给两个段的初始拥塞窗口。
  if (2190 < _snd.mss) {
    _snd.cwnd = 2 * _snd.mss;
  // 中等段长从三个段起步。
  } else if (1095 < _snd.mss && _snd.mss <= 2190) {
    _snd.cwnd = 3 * _snd.mss;
  } else {
    // 不超过 1095 字节时允许四个段。
    _snd.cwnd = 4 * _snd.mss;
  }

  // Setup initial slow start threshold
  // 慢启动阈值初值取放大后的对端窗口字节数。
  _snd.ssthresh = th->window << _snd.window_scale;
}

// 按发送预算和网卡能力从未发队首移交完整包或共享前缀。
template <typename InetTraits>
Packet tcp<InetTraits>::tcb::get_transmit_packet() {
  // easy case: empty queue
  // 没有待发载荷时返回空包，调用者仍可加上控制首部。
  if (_snd.unsent.empty()) {
    return Packet();
  }
  // 先计算通告窗口与拥塞控制允许的字节数。
  auto can_send = this->can_send();
  // Max number of TCP payloads we can pass to NIC
  uint32_t len;
  // 支持硬件分段时单次提交可超过一个 MSS。
  if (_tcp.get_hw_features().tx_tso) {
    // FIXME: Info tap device the size of the split packet
    // 设备允许的最大包长还要扣去固定协议头。
    len = _tcp.get_hw_features().max_packet_len - tcp_hdr_len_min - InetTraits::ip_hdr_len_min;
  } else {
    // 软件分段同时遵守接口 MTU 和对端 MSS。
    len = std::min(uint16_t(_tcp.get_hw_features().mtu - tcp_hdr_len_min - InetTraits::ip_hdr_len_min), _snd.mss);
  }
  // 把设备限制叠加到连接本次发送预算。
  can_send = std::min(can_send, len);
  // easy case: one small packet
  // 整个队首放得下就直接返回，即使还有剩余额度。
  if (_snd.unsent.front().len() <= can_send) {
    // 移出对象后弹出空壳，按实际取出长度扣减积压。
    auto p = std::move(_snd.unsent.front());
    _snd.unsent.pop_front();
    _snd.unsent_len -= p.len();
    return p;
  }
  // moderate case: need to split one packet
  // 队首超过预算时只交出可发前缀，零预算也走此分支。
  if (_snd.unsent.front().len() > can_send) {
    // 共享底层片段，不复制整个包。
    auto p = _snd.unsent.front().share(0, can_send);
    // 原队列保留后缀，下一次从新的起点继续。
    _snd.unsent.front().trim_front(can_send);
    // 按共享出的字节更新未发总量。
    _snd.unsent_len -= p.len();
    return p;
  }
  // hard case: merge some packets, possibly split last
  // 前面小于等于与大于两种情况均已返回，以下多包拼接路径当前不可达。
  auto p = std::move(_snd.unsent.front());
  _snd.unsent.pop_front();
  can_send -= p.len();
  while (!_snd.unsent.empty()
         && _snd.unsent.front().len() <= can_send) {
    can_send -= _snd.unsent.front().len();
    p.append(std::move(_snd.unsent.front()));
    _snd.unsent.pop_front();
  }
  // FIXME: this will result in calling "deleter" of packet which free managed objects
  // will used later
  // if (!_snd.unsent.empty() && can_send) {
  //   auto& q = _snd.unsent.front();
  //   p.append(q.share(0, can_send));
  //   q.trim_front(can_send);
  // }
  _snd.unsent_len -= p.len();
  return p;
}

// 生成一个待轮询的 TCP 段，并在需要时保存重发依据。
template <typename InetTraits>
void tcp<InetTraits>::tcb::output_one(bool data_retransmit) {
  // 已关闭的控制块可能仍留在轮询队列中，此时不再组包。
  if (in_state(CLOSED)) {
    return;
  }

  // 重发共享最早未确认段的剩余载荷，新发才从未发队列取数。
  Packet p = data_retransmit ? _snd.data.front().p.share() : get_transmit_packet();
  // 加首部前共享纯载荷，重发副本不应带上旧 TCP 首部。
  Packet clone = p.share();  // early clone to prevent share() from calling packet::unuse_internal_data() on header.
  // 记录不含首部的字节数，供序号推进及配额记账使用。
  uint16_t len = p.len();
  // 从当前状态决定是否同步序号、携带确认。
  bool syn_on = syn_needs_on();
  bool ack_on = ack_needs_on();

  // 按这次握手标志算出含填充的选项长度。
  auto options_size = _option.get_size(syn_on, ack_on);
  // 一次预留固定首部和选项区，固定字段由 Packet 值初始化。
  auto th = p.prepend_header<tcp_hdr>(options_size);

  // 发送方向以本端为源、对端为目的。
  th->src_port = _local_port;
  th->dst_port = _foreign_port;

  // 写入与长度预估相同的握手标志。
  th->f_syn = syn_on;
  th->f_ack = ack_on;
  // 本段会携带最新累计确认，撤销单独的延迟确认。
  if (ack_on) {
    clear_delayed_ack();
  }
  // 当前发送路径不主动使用紧急或推送标志。
  th->f_urg = false;
  th->f_psh = false;

  tcp_sequence seq;
  // 重发从首个未确认字节开始，不再次占用序号空间。
  if (data_retransmit) {
    seq = _snd.unacknowledged;
  } else {
    // SYN 复用初始序号，普通新数据从下一发送位置开始。
    seq = syn_on ? _snd.initial : _snd.next;
    // 只推进新载荷所占字节，SYN 与 FIN 由状态转换单独记账。
    _snd.next += len;
  }
  th->seq = seq;
  // 确认号只覆盖已连续收到的区间。
  th->ack = _rcv.next;
  // 首部偏移按四字节计，包含已经对齐的选项。
  th->data_offset = (sizeof(*th) + options_size) / 4;
  // 将内部字节窗口压缩为向对端通告的字段。
  th->window = _rcv.window >> _rcv.window_scale;
  // 先清零，避免旧值参与校验。
  th->checksum = 0;

  // FIXME: does the FIN have to fit in the window?
  // 结合关闭状态和积压计数决定能否携带 FIN。
  bool fin_on = fin_needs_on();
  th->f_fin = fin_on;

  // Add tcp options
  // 仍按主机序标志填写预留区，选项内部自行换序。
  _option.fill(th, options_size);
  // 固定首部转成线格式后才能进行校验。
  *th = th->hton();

  offload_info oi;
  checksummer csum;
  // 伪首部段长先置零，硬件分段路径保留这个值。
  uint16_t pseudo_hdr_seg_len = 0;

  // 告知下层 TCP 首部的完整字节数，含选项。
  oi.tcp_hdr_len = sizeof(tcp_hdr) + options_size;

  // 启用四层卸载时要求设备补完校验。
  if (_tcp.get_hw_features().tx_csum_l4_offload) {
    oi.needs_csum = true;

    //
    // tx checksum offloading: both virtio-net's VIRTIO_NET_F_CSUM dpdk's
    // PKT_TX_TCP_CKSUM - requires th->checksum to be initialized to ones'
    // complement sum of the pseudo header.
    //
    // For TSO the csum should be calculated for a pseudo header with
    // segment length set to 0. All the rest is the same as for a TCP Tx
    // CSUM offload case.
    //
    // 设备支持分段且载荷大于对端 MSS 时才设置分段尺寸。
    if (_tcp.get_hw_features().tx_tso && len > _snd.mss) {
      // 每个硬件分段按对端允许的载荷上限切分。
      oi.tso_seg_size = _snd.mss;
    } else {
      // 普通校验卸载仍需把真实 TCP 总长度纳入伪首部。
      pseudo_hdr_seg_len = sizeof(*th) + options_size + len;
    }
  } else {
    // 软件校验包含首部、选项及全部载荷。
    pseudo_hdr_seg_len = sizeof(*th) + options_size + len;
    oi.needs_csum = false;
  }

  // 先累加本端到对端方向的 IP 伪首部。
  InetTraits::tcp_pseudo_header_checksum(csum, _local_ip, _foreign_ip,
                                         pseudo_hdr_seg_len);

  // 设备接手时按其约定写入未取反的部分和。
  if (_tcp.get_hw_features().tx_csum_l4_offload) {
    th->checksum = ~csum.get();
  } else {
    // 软件路径再遍历实际 TCP 段，写回最终校验值。
    csum.sum(p);
    th->checksum = csum.get();
  }

  // 标明四层协议以便下层解释分段和校验参数。
  oi.protocol = ip_protocol_num::tcp;

  // 卸载元数据随包一起交给下层。
  p.set_offload_info(oi);

  // 纯 ACK 无需重发跟踪，数据重发也不能再插入同一个未确认段。
  if (!data_retransmit && (len || syn_on || fin_on)) {
    auto now = clock_type::now();
    // 只有非空载荷才需要保存数据副本，控制位由状态机重建。
    if (len) {
      unsigned nr_transmits = 0;
      // 保存原始长度、零次重发和组包时间，供累计确认与超时使用。
      _snd.data.emplace_back(unacked_segment{std::move(clone),
                                             len, nr_transmits, now});
    }
    // 已有较早的等待期限时不因新发数据推迟它。
    if (!retransmit_fd) {
      // 首个待确认段启动重传计时，此时包还未被下层取走。
      start_retransmit_timer();
    }
  }

  // 到此只完成本连接的出包排队。
  queue_packet(std::move(p));
}

// 正常关闭要等已发未确认、未发和过渡中的数据全部排空。
template <typename InetTraits>
bool tcp<InetTraits>::tcb::is_all_data_acked() {
  // 仅看重传队列为空会漏掉受窗口限制的未发数据。
  if (_snd.data.empty() && _snd.unsent_len == 0 && _snd.queued_len == 0) {
    return true;
  }
  return false;
}

// 读取当前全部连续载荷，乱序缓存仍由控制块保留。
template <typename InetTraits>
std::optional<Packet> tcp<InetTraits>::tcb::read() {
  std::optional<Packet> p;
  // 没有顺序数据时返回空可选值，上层结合错误状态决定是否重试。
  if (_rcv.data.empty())
    return p;

  // 先构造结果包，再按接收顺序转移各包片段。
  p.emplace();
  // 一次读取可合并多个 TCP 段，不保留上层消息边界。
  for (auto&& q : _rcv.data) {
    p->append(std::move(q));
  }
  // 清空已移走内容的队列，避免下次重复交付。
  _rcv.data.clear();
  return p;
}

// 接纳上层已按可用额度截取的字节，并尝试调度发送。
template <typename InetTraits>
int tcp<InetTraits>::tcb::send(Packet p) {
  // We can not send after the connection is closed
  // 调用者不得在本端已禁止发送后继续交包。
  ceph_assert(!_snd.closed);

  // 状态已关闭时拒绝入队并返回连接重置。
  if (in_state(CLOSED))
    return -ECONNRESET;

  auto len = p.len();
  // 按整个载荷长度预占用户队列额度，不在这里等待。
  if (!_snd.user_queue_space.get_or_fail(len)) {
    // note: caller must ensure enough queue space to send
    // 额度不足违反调用约定，会中止进程，套接字需事先限制长度。
    ceph_abort();
  }
  // TODO: Handle p.len() > max user_queue_space case
  // 先记入过渡计数，随后把同一批字节转到未发计数。
  _snd.queued_len += len;
  _snd.unsent_len += len;
  _snd.queued_len -= len;
  // 套接字把已接纳的 bufferlist 存进包的删除器，共享载荷的重传副本也能延长其寿命。
  _snd.unsent.push_back(std::move(p));
  // 当前窗口允许时主动请求输出，否则由后续确认等事件推动。
  if (can_send() > 0) {
    output();
  }
  // 返回的是本地已接受的字节数，对端此时可能尚未收到。
  return len;
}

// 关闭上层读写入口，按是否有积压选择立即收尾或等待回调。
template <typename InetTraits>
void tcp<InetTraits>::tcb::close() {
  // shutdown、close 和句柄析构都能到达这里，等待排空期间 _snd.closed 仍为假。
  if (in_state(CLOSED) || _snd.closed) {
    return ;
  }
  // TODO: We should make this asynchronous

  // 向后续访问者报告管道已关闭。
  _errno = -EPIPE;
  // 撤销套接字上的普通读写监听，内部 TCP 仍能处理确认。
  center->delete_file_event(fd, EVENT_READABLE|EVENT_WRITABLE);
  // 同时检查在途段和尚未发送的字节。
  bool acked = is_all_data_acked();
  // 有积压时不立即发 FIN。
  if (!acked) {
    // 此处不检查已有等待编号，排空前再次关闭会覆盖上次登记的编号。
    _snd._all_data_acked_fd = manager.get_eventfd();
    // 注册可读回调后返回，正常确认或复位可唤醒收尾。
    center->create_file_event(_snd._all_data_acked_fd, EVENT_READABLE, all_data_ack_event);
  } else {
    // 无数据需要等待时直接进入关闭状态转换。
    close_final_cleanup();
  }
}

// 返回真表示当前收包路径应立即安排确认。
template <typename InetTraits>
bool tcp<InetTraits>::tcb::should_send_ack(uint16_t seg_len) {
  // We've received a TSO packet, do ack immediately
  // 超过本地 MSS 的载荷按聚合段处理，立即确认并清空满段计数。
  if (seg_len > _rcv.mss) {
    _nr_full_seg_received = 0;
    // 如果此前已安排延迟确认，先撤销再清除事件编号。
    if (_delayed_ack_fd) {
      center->delete_time_event(*_delayed_ack_fd);
      _delayed_ack_fd.reset();
    }
    return true;
  }

  // We've received a full sized segment, ack for every second full sized segment
  // 只有长度恰为一个接收 MSS 才累加满段次数。
  if (seg_len == _rcv.mss) {
    // 用递增前的值判断，本轮第二个满段触发立即确认。
    if (_nr_full_seg_received++ >= 1) {
      _nr_full_seg_received = 0;
      // 取消首个满段可能留下的等待事件。
      if (_delayed_ack_fd) {
        center->delete_time_event(*_delayed_ack_fd);
        _delayed_ack_fd.reset();
      }
      return true;
    }
  }

  // If the timer is armed and its callback hasn't been run.
  // 已有期限时沿用原期限，后来的小段不会反复推迟确认。
  if (_delayed_ack_fd) {
    return false;
  }

  // If the timer is not armed, schedule a delayed ACK.
  // The maximum delayed ack timer allowed by RFC1122 is 500ms, most
  // implementations use 200ms.
  // 按微秒登记二百毫秒的一次性事件，返回假让当前路径暂缓确认。
  _delayed_ack_fd.emplace(center->create_time_event(200*1000, delayed_ack_event));
  return false;
}

// 撤销计时和清空编号配对执行，此函数不修改满段计数。
template <typename InetTraits>
void tcp<InetTraits>::tcb::clear_delayed_ack() {
  // 没有未决事件时无需通知事件中心。
  if (_delayed_ack_fd) {
    center->delete_time_event(*_delayed_ack_fd);
    _delayed_ack_fd.reset();
  }
}

// 从最早的乱序区间开始，尽可能延长连续可读范围。
template <typename InetTraits>
bool tcp<InetTraits>::tcb::merge_out_of_order() {
  bool merged = false;
  // 缓存为空时本轮没有补上额外数据。
  if (_rcv.out_of_order.map.empty()) {
    return merged;
  }
  // 按起始序号递增检查，删除后继续使用返回的后继位置。
  for (auto it = _rcv.out_of_order.map.begin(); it != _rcv.out_of_order.map.end();) {
    auto& p = it->second;
    auto seg_beg = it->first;
    auto seg_len = p.len();
    // 以尾后序号表示区间终点，便于判断是否有新字节。
    auto seg_end = seg_beg + seg_len;
    // 缓存区覆盖当前缺口且末尾仍有新数据才能接入。
    if (seg_beg <= _rcv.next && seg_end > _rcv.next) {
      // This segment has been received out of order and its previous
      // segment has been received now
      // 当前期待位置之前的部分已经交付。
      auto trim = _rcv.next - seg_beg;
      // 有重叠时同步裁掉载荷前缀并减少可推进长度。
      if (trim) {
        p.trim_front(trim);
        seg_len -= trim;
      }
      // 只按未重复的后缀推进累计确认边界。
      _rcv.next += seg_len;
      // 把新接上的连续字节移入可读队列。
      _rcv.data.push_back(std::move(p));
      // Since c++11, erase() always returns the value of the following element
      // 删除已消费区间并接着检查下一个区间。
      it = _rcv.out_of_order.map.erase(it);
      // 记录发生过补洞，让收包路径立即发确认。
      merged = true;
    // 缓存段已完全落在累计确认点之前，删除而不重复交付。
    } else if (_rcv.next >= seg_end) {
      // This segment has been receive already, drop it
      it = _rcv.out_of_order.map.erase(it);
    } else {
      // seg_beg > _rcv.need, can not merge. Note, seg_beg can grow only,
      // so we can stop looking here.
      // 首个仍有缺口的区间之后不会再出现更小的起点，本轮停止。
      it++;
      break;
    }
  }
  return merged;
}

// 按序号把提前到达的数据交给区间合并器，暂不通知读者。
template <typename InetTraits>
void tcp<InetTraits>::tcb::insert_out_of_order(tcp_sequence seg, Packet p) {
  _rcv.out_of_order.merge(seg, std::move(p));
}

// 窗口右缘裁剪只有占位实现，不能当作可用的裁剪路径。
template <typename InetTraits>
void tcp<InetTraits>::tcb::trim_receive_data_after_window() {
  abort();
}

// 快速重传优先补发最早未确认的段，不等待计时器到期。
template <typename InetTraits>
void tcp<InetTraits>::tcb::fast_retransmit() {
  // 没有在途数据时不能访问重传队首。
  if (!_snd.data.empty()) {
    auto& unacked_seg = _snd.data.front();
    // 增加重传次数，后续确认不再用这个段采集往返时间。
    unacked_seg.nr_transmits++;
    // 先构造重发副本，再请求下层轮询。
    retransmit_one();
    output();
  }
}

// 用握手或未重发数据的往返样本估计后续重传间隔。
template <typename InetTraits>
void tcp<InetTraits>::tcb::update_rto(clock_type::time_point tx_time) {
  // Update RTO according to RFC6298
  // 从记录的发送时刻到现在取微秒差值。
  auto R = std::chrono::duration_cast<std::chrono::microseconds>(clock_type::now() - tx_time);
  // 第一个样本没有历史均值，单独初始化。
  if (_snd.first_rto_sample) {
    _snd.first_rto_sample = false;
    // RTTVAR <- R/2
    // SRTT <- R
    // 偏差初值为样本的一半，平滑值初值为样本自身。
    _snd.rttvar = R / 2;
    _snd.srtt = R;
  } else {
    // RTTVAR <- (1 - beta) * RTTVAR + beta * |SRTT - R'|
    // SRTT <- (1 - alpha) * SRTT + alpha * R'
    // where alpha = 1/8 and beta = 1/4
    // 先以旧均值计算绝对误差，不能提前更新均值。
    auto delta = _snd.srtt > R ? (_snd.srtt - R) : (R - _snd.srtt);
    // 新偏差样本权重四分之一，新往返样本权重八分之一。
    _snd.rttvar = _snd.rttvar * 3 / 4 + delta / 4;
    _snd.srtt = _snd.srtt * 7 / 8 +  R / 8;
  }
  // RTO <- SRTT + max(G, K * RTTVAR)
  // 在平滑时间上加四倍偏差，至少留一个时钟粒度。
  _rto =  _snd.srtt + std::max(_rto_clk_granularity, 4 * _snd.rttvar);

  // Make sure 1 sec << _rto << 60 sec
  // 依次应用一秒下限和六十秒上限。
  _rto = std::max(_rto, _rto_min);
  _rto = std::min(_rto, _rto_max);
}

// 根据当前拥塞阶段和新增确认量扩大按字节计的窗口。
template <typename InetTraits>
void tcp<InetTraits>::tcb::update_cwnd(uint32_t acked_bytes) {
  uint32_t smss = _snd.mss;
  // 严格低于阈值才使用慢启动增量。
  if (_snd.cwnd < _snd.ssthresh) {
    // In slow start phase
    // 每次更新至多增加一个发送 MSS。
    _snd.cwnd += std::min(acked_bytes, smss);
  } else {
    // In congestion avoidance phase
    // 拥塞避免按窗口大小递减增量，整数除法截断时至少增加一字节。
    uint32_t round_up = 1;
    _snd.cwnd += std::max(round_up, smss * smss / _snd.cwnd);
  }
}


// 复位、超时和关闭共用此清理路径，具体错误与状态由入口决定。
template <typename InetTraits>
void tcp<InetTraits>::tcb::cleanup() {
  // 这里只激活主编号，超时直接进入 cleanup 时不会像 do_reset 那样另行唤醒排空回调。
  manager.notify(fd, EVENT_READABLE);
  // 禁止新发送并丢弃未发及等待重传的载荷。
  _snd.closed = true;
  _snd.unsent.clear();
  _snd.data.clear();
  // 乱序缓存和已经连续但尚未读取的包也会被丢弃。
  _rcv.out_of_order.map.clear();
  _rcv.data.clear();
  // 取消重传和延迟确认，探测事件另由停止探测或析构路径撤销。
  stop_retransmit_timer();
  clear_delayed_ack();
  // 先将持有强引用的回调放入事件中心外部队列，避免当前删表立即销毁对象。
  center->dispatch_event_external(new tcp<InetTraits>::C_actual_remove_tcb(this));
  // 四元组立即停止参与收包查找，实际析构仍取决于其余引用。
  remove_from_tcbs();
}

// 为新握手生成三十二位初始序号。
template <typename InetTraits>
tcp_sequence tcp<InetTraits>::tcb::get_isn() {
  // Per RFC6528, TCP SHOULD generate its Initial Sequence Numbers
  // with the expression:
  //   ISN = M + F(localip, localport, remoteip, remoteport, secretkey)
  //   M is the 4 microsecond timer
  using namespace std::chrono;
  // 先把本端、对端地址和端口写入四字缓冲区，随后复用它接收摘要。
  uint32_t hash[4];
  hash[0] = _local_ip.ip;
  hash[1] = _foreign_ip.ip;
  hash[2] = (_local_port << 16) + _foreign_port;
  hash[3] = _isn_secret.key[15];
  ceph::crypto::MD5 md5;
  // 本次更新传入的是共享随机数组。
  md5.Update((const unsigned char*)_isn_secret.key, sizeof(_isn_secret.key));
  // 最终摘要写回整个缓冲区，后续读取的是写回后的首字。
  md5.Final((unsigned char*)hash);
  auto seq = hash[0];
  // 将时钟值换算到微秒，再以四微秒为单位加入序号。
  auto m = duration_cast<microseconds>(clock_type::now().time_since_epoch());
  seq += m.count() / 4;
  // 包装成支持回绕运算的 TCP 序号。
  return make_seq(seq);
}

// 供协议级轮询取出一包，并在仍有发送需求时重新排队。
template <typename InetTraits>
std::optional<typename InetTraits::l4packet> tcp<InetTraits>::tcb::get_packet() {
  // 本轮轮询资格已被消费，后续 output 可再次登记。
  _poll_active = false;
  // 优先取已封装的重发或控制段，队列空才现场组包。
  if (_packetq.empty()) {
    output_one();
  }

  std::optional<typename InetTraits::l4packet> p;
  // 从排队到取包之间可能已关闭，此时返回空结果。
  if (in_state(CLOSED)) {
    return p;
  }

  // 非关闭状态经过组包后应至少有一个可供移交的段。
  ceph_assert(!_packetq.empty());

  // 移走队首，保留其他已封装报文的顺序。
  p = std::move(_packetq.front());
  _packetq.pop_front();
  // 已组包仍可继续排队，新数据则要求重复确认少于三次且有额度。
  if (!_packetq.empty() || (_snd.dupacks < 3 && can_send() > 0)) {
    // If there are packets to send in the queue or tcb is allowed to send
    // more add tcp back to polling set to keep sending. In addition, dupacks >= 3
    // is an indication that an segment is lost, stop sending more in this case.
    // 重新请求解析和轮询，让本次取包先把当前报文返回下层。
    output();
  }
  return p;
}

// 读半关闭当前不改变控制块，也不单独发出可读通知。
template <typename InetTraits>
void tcp<InetTraits>::connection::close_read() {
  // do nothing
  // _tcb->manager.notify(_tcb->fd, EVENT_READABLE);
}

// 写半关闭委托控制块等待排空并推进 FIN 流程。
template <typename InetTraits>
void tcp<InetTraits>::connection::close_write() {
  _tcb->close();
}

// 为模板静态重试上限提供类外定义。
template <typename InetTraits>
constexpr uint16_t tcp<InetTraits>::tcb::_max_nr_retransmit;

// 提供重传最短间隔的静态存储。
template <typename InetTraits>
constexpr std::chrono::microseconds tcp<InetTraits>::tcb::_rto_min;

// 最长退避间隔由重传和零窗口探测共用。
template <typename InetTraits>
constexpr std::chrono::microseconds tcp<InetTraits>::tcb::_rto_max;

// 为超时估算所用时钟粒度提供类外定义。
template <typename InetTraits>
constexpr std::chrono::microseconds tcp<InetTraits>::tcb::_rto_clk_granularity;

// 每个网络特征实例化一份供连接共享的初始序号材料。
template <typename InetTraits>
typename tcp<InetTraits>::tcb::isn_secret tcp<InetTraits>::tcb::_isn_secret;


#endif /* TCP_HH_ */
