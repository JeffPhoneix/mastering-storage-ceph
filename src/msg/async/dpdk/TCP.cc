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

#include "align.h"
#include "TCP.h"
#include "IP.h"
#include "DPDKStack.h"

#include "common/dout.h"
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_dpdk
#undef dout_prefix
#define dout_prefix *_dout << "tcp "

// 在握手首部给出的左闭右开范围内读取对端选项，提前返回时保留已解析的值。
void tcp_option::parse(uint8_t* beg, uint8_t* end)
{
  // 每轮从当前类型字节开始，按该选项的长度前进。
  while (beg < end) {
    auto kind = option_kind(*beg);
    // 单字节填充和结束标记不携带长度字段。
    if (kind != option_kind::nop && kind != option_kind::eol) {
      // Make sure there is enough room for this option
      // 读取长度前这里假定还有第二字节，后续检查只比较声明的总长。
      auto len = *(beg + 1);
      // 声明长度跨过首部末端时停止，调用方收不到单独的解析错误。
      if (beg + len > end) {
        // 之前记录的选项仍会被握手初始化逻辑使用。
        return;
      }
    }
    switch (kind) {
      // 已知项按固定结构读取和前进，此处未核对声明长度与结构大小相等。
      case option_kind::mss:
        _mss_received = true;
        // 将对端可接收的最大载荷字节数转为主机序。
        _remote_mss = ntoh(reinterpret_cast<mss*>(beg)->mss);
        beg += option_len::mss;
        break;
      // 记录对端通告窗口的左移位数，并启用本端缩放协商。
      case option_kind::win_scale:
        _win_scale_received = true;
        _remote_win_scale = reinterpret_cast<win_scale*>(beg)->shift;
        // We can turn on win_scale option, 7 is Linux's default win scale size
        // 本端通告窗口时按七位压缩，和对端给出的位数相互独立。
        _local_win_scale = 7;
        beg += option_len::win_scale;
        break;
      // 类型四只记录允许选择确认的能力，未在此解析缺失区间。
      case option_kind::sack:
        _sack_received = true;
        beg += option_len::sack;
        break;
      // 跳过一字节填充继续寻找有效选项。
      case option_kind::nop:
        beg += option_len::nop;
        break;
      // 结束标记后的首部填充不再解释。
      case option_kind::eol:
        return;
      default:
        // Ignore options we do not understand
        // 未识别的类型按报文声明的总长度跳过。
        auto len = *(beg + 1);
        beg += len;
        // Prevent infinite loop
        // 零长度无法推进游标，必须退出本轮解析。
        if (len == 0) {
            return;
        }
        break;
    }
  }
}

// 在预留的 TCP 首部尾部原位编码选项，返回含填充的实际字节数。
uint8_t tcp_option::fill(tcp_hdr* th, uint8_t options_size)
{
  auto hdr = reinterpret_cast<uint8_t*>(th);
  // 从固定首部之后开始写，载荷起点由预先计算的长度决定。
  auto off = hdr + sizeof(tcp_hdr);
  uint8_t size = 0;
  // 按最终报文标志区分主动 SYN 和应答 SYN+ACK。
  bool syn_on = th->f_syn;
  bool ack_on = th->f_ack;

  // 非握手段不写这些协商选项。
  if (syn_on) {
    // 主动发起时通告本端 MSS，应答时要求先收到对端 MSS。
    if (_mss_received || !ack_on) {
      // 原位构造会写入固定类型和长度。
      auto mss = new (off) tcp_option::mss;
      // 报出本端接收上限，发送分段另受对端 MSS 约束。
      mss->mss = _local_mss;
      // 写指针和累计字节数必须同步推进。
      off += mss->len;
      size += mss->len;
      // 多字节的 MSS 在写完后转换成网络序。
      *mss = mss->hton();
    }
    // 无 ACK 的 SYN 主动提出缩放，带 ACK 时只回应已收到的选项。
    if (_win_scale_received || !ack_on) {
      auto win_scale = new (off) tcp_option::win_scale;
      // 单字节位移量可直接写入。
      win_scale->shift = _local_win_scale;
      off += win_scale->len;
      size += win_scale->len;
    }
  }
  // 空选项区不单独添加结束标记。
  if (size > 0) {
    // Insert NOP option
    // 先为结束字节留位，再向上对齐到四字节。
    auto size_max = align_up(uint8_t(size + 1), tcp_option::align);
    // 逐字节填充到只剩最后一个结束位置。
    while (size < size_max - uint8_t(option_len::eol)) {
      new (off) tcp_option::nop;
      off += option_len::nop;
      size += option_len::nop;
    }
    // 用结束标记封住整个选项区。
    new (off) tcp_option::eol;
    size += option_len::eol;
  }
  // 检查编码和预估长度是否一致，此时写入已经完成。
  ceph_assert(size == options_size);

  return size;
}

// 在分配包头之前按与 fill 相同的条件估算选项字节数。
uint8_t tcp_option::get_size(bool syn_on, bool ack_on)
{
  uint8_t size = 0;
  // 只有带 SYN 的段需要为协商预留空间。
  if (syn_on) {
    // 首次请求或对端已提供 MSS 时预留四字节。
    if (_mss_received || !ack_on) {
      size += option_len::mss;
    }
    // 缩放选项独立判断，命中时再加三字节。
    if (_win_scale_received || !ack_on) {
      size += option_len::win_scale;
    }
  }
  // 只要存在选项就计入结束标记及对齐开销。
  if (size > 0) {
    size += option_len::eol;
    // Insert NOP option to align on 32-bit
    // 对齐后首部长度才能用整数个三十二位字表示。
    size = align_up(size, tcp_option::align);
  }
  return size;
}

// 将本 IPv4 实例的四层接口和事件中心交给同一个 TCP 实例。
ipv4_tcp::ipv4_tcp(ipv4& inet, EventCenter *c)
    : _inet_l4(inet), _tcp(std::unique_ptr<tcp<ipv4_traits>>(new tcp<ipv4_traits>(inet.cct, _inet_l4, c)))
{ }

// 由独占指针随 IPv4 协议适配器释放 TCP 实例。
ipv4_tcp::~ipv4_tcp() { }

// IPv4 已去掉网络层首部，连同源和目的地址移交 TCP 分流。
void ipv4_tcp::received(Packet p, ipv4_address from, ipv4_address to)
{
  _tcp->received(std::move(p), from, to);
}

// 在已有地址散列材料后补入偏移处的端口，供队列选择使用。
bool ipv4_tcp::forward(forward_hash& out_hash_data, Packet& p, size_t off)
{
  return _tcp->forward(out_hash_data, p, off);
}

// 为 DPDK 工作线程建立监听套接字，成功注册后才写回输出参数。
int tcpv4_listen(tcp<ipv4_traits>& tcpv4, uint16_t port, const SocketOptions &opts,
                 int type, unsigned addr_slot, ServerSocket *sock)
{
  // 包装器保存地址类型和槽号，构造监听者时未采用 opts 中的设置，积压上限沿用默认值 100。
  auto p = new DPDKServerSocketImpl<tcp<ipv4_traits>>(tcpv4, port, opts,
						      type, addr_slot);
  // 此时才向当前 TCP 实例登记端口并分配监听事件编号。
  int r = p->listen();
  // 端口已占用时释放尚未交给调用者的包装对象，透传负错误码。
  if (r < 0) {
    delete p;
    return r;
  }
  // 成功后由 ServerSocket 独占实现对象。
  *sock = ServerSocket(std::unique_ptr<ServerSocketImpl>(p));
  return 0;
}

// 启动主动握手并交回可轮询的套接字，连接结果另查 is_connected。
int tcpv4_connect(tcp<ipv4_traits>& tcpv4, const entity_addr_t &addr,
                  ConnectedSocket *sock)
{
  // 选定本地端口并登记控制块后请求发送 SYN。
  auto conn = tcpv4.connect(addr);
  // 把连接句柄移入原生套接字，后续读写沿同一控制块进行。
  *sock = ConnectedSocket(std::unique_ptr<ConnectedSocketImpl>(
          new NativeConnectedSocketImpl<tcp<ipv4_traits>>(std::move(conn))));
  return 0;
}

// 对无匹配连接或状态不允许的来包构造独立复位段。
template <typename InetTraits>
void tcp<InetTraits>::respond_with_reset(tcp_hdr* rth, ipaddr local_ip, ipaddr foreign_ip)
{
  ldout(cct, 20) << __func__ << " tcp header rst=" << bool(rth->f_rst) << " fin=" << bool(rth->f_fin)
                 << " syn=" << bool(rth->f_syn) << dendl;
  // 对收到的复位保持静默，避免双方互发复位。
  if (rth->f_rst) {
    return;
  }
  Packet p;
  // 新包只需要固定首部，交换收发端口以沿原连接返回。
  auto th = p.prepend_header<tcp_hdr>();
  th->src_port = rth->dst_port;
  th->dst_port = rth->src_port;
  // 对端已给出确认号时，将其作为复位段序号。
  if (rth->f_ack) {
    th->seq = rth->ack;
  }
  // If this RST packet is in response to a SYN packet. We ACK the ISN.
  // 收到 SYN 时确认它占用的一个序号。
  if (rth->f_syn) {
    th->ack = rth->seq + 1;
    th->f_ack = true;
  }
  // 复位段没有选项，首部长度以四字节为单位。
  th->f_rst = true;
  th->data_offset = sizeof(*th) / 4;
  // 先清校验字段再转换首部，后续按线上的字节计算。
  th->checksum = 0;
  *th = th->hton();

  checksummer csum;
  offload_info oi;
  // 将回复方向的地址和 TCP 长度计入伪首部。
  InetTraits::tcp_pseudo_header_checksum(csum, local_ip, foreign_ip, sizeof(*th));
  // 硬件可接手时只写伪首部部分和并标记待补算。
  if (get_hw_features().tx_csum_l4_offload) {
    th->checksum = ~csum.get();
    oi.needs_csum = true;
  } else {
    // 软件路径再覆盖完整报文，填入最终校验和。
    csum.sum(p);
    th->checksum = csum.get();
    oi.needs_csum = false;
  }

  // 将协议和固定首部字节数交给下层识别卸载范围。
  oi.protocol = ip_protocol_num::tcp;
  oi.tcp_hdr_len = sizeof(tcp_hdr);
  p.set_offload_info(oi);

  // 复位无需依赖原连接存活，经独立队列等待下一跳地址。
  send_packet_without_tcb(local_ip, foreign_ip, std::move(p));
}

#undef dout_prefix
#define dout_prefix _prefix(_dout)
template<typename InetTraits>
std::ostream& tcp<InetTraits>::tcb::_prefix(std::ostream *_dout) {
  return *_dout << "tcp " << _local_ip << ":" << _local_port << " -> " << _foreign_ip << ":" << _foreign_port
                << " tcb(" << this << " fd=" << fd << " s=" << _state << ").";
}

// 被动端已为首次 SYN 建立控制块，初始化两端序号后请求回复。
template<typename InetTraits>
void tcp<InetTraits>::tcb::input_handle_listen_state(tcp_hdr* th, Packet p)
{
  // 数据偏移以四字节计，扣除固定首部得到选项长度。
  auto opt_len = th->data_offset * 4 - sizeof(tcp_hdr);
  // 按声明的完整首部取连续视图，此处未再检查取址结果。
  auto opt_start = reinterpret_cast<uint8_t*>(p.get_header(0, th->data_offset * 4)) + sizeof(tcp_hdr);
  auto opt_end = opt_start + opt_len;
  // 从包视图移除首部，后续仍使用先前取得的选项范围。
  p.trim_front(th->data_offset * 4);
  // 从主机序首部副本取得对端起始序号，不再依赖裁剪后的包头。
  tcp_sequence seg_seq = th->seq;

  // Set RCV.NXT to SEG.SEQ+1, IRS is set to SEG.SEQ
  // 对端 SYN 占一格，首个数据字节紧随初始序号。
  _rcv.next = seg_seq + 1;
  _rcv.initial = seg_seq;

  // ISS should be selected and a SYN segment sent of the form:
  // <SEQ=ISS><ACK=RCV.NXT><CTL=SYN,ACK>
  // SND.NXT is set to ISS+1 and SND.UNA to ISS
  // NOTE: In previous code, _snd.next is set to ISS + 1 only when SYN is
  // ACKed. Now, we set _snd.next to ISS + 1 here, so in output_one(): we
  // have
  //     th->seq = syn_on ? _snd.initial : _snd.next
  // to make sure retransmitted SYN has correct SEQ number.
  // 建立本端初始序号和未确认边界，重发 SYN 仍用原序号。
  do_setup_isn();

  // 紧急指针起点随接收边界初始化。
  _rcv.urgent = _rcv.next;

  ldout(_tcp.cct, 10) << __func__ << " listen: LISTEN -> SYN_RECEIVED" << dendl;
  // 回包前先根据对端选项设置分段上限和窗口。
  init_from_options(th, opt_start, opt_end);
  // 切换到等待末次确认的状态，尚未交给 accept。
  do_syn_received();
}

// 主动端收到回应时依次检查确认范围、复位和同步标志。
template <typename InetTraits>
void tcp<InetTraits>::tcb::input_handle_syn_sent_state(tcp_hdr* th, Packet p)
{
  // 从首部字数还原握手选项范围，只有后续确认成立才应用协商值。
  auto opt_len = th->data_offset * 4 - sizeof(tcp_hdr);
  auto opt_start = reinterpret_cast<uint8_t*>(p.get_header(0, th->data_offset * 4)) + sizeof(tcp_hdr);
  auto opt_end = opt_start + opt_len;
  // 去除首部后从独立的主机序副本读取序号。
  p.trim_front(th->data_offset * 4);
  tcp_sequence seg_seq = th->seq;
  auto seg_ack = th->ack;

  ldout(_tcp.cct, 20) << __func__ << " tcp header seq " << seg_seq.raw << " ack " << seg_ack.raw
                      << " fin=" << bool(th->f_fin) << " syn=" << bool(th->f_syn) << dendl;

  // 没有 ACK 时默认不能凭复位终止本次主动打开。
  bool acceptable = false;
  // 3.1 first check the ACK bit
  // 只有置位时才解释确认字段。
  if (th->f_ack) {
    // If SEG.ACK =< ISS, or SEG.ACK > SND.NXT, send a reset (unless the
    // RST bit is set, if so drop the segment and return)
    // 未越过初始序号或确认了尚未发送的位置时拒绝该段。
    if (seg_ack <= _snd.initial || seg_ack > _snd.next) {
      // 由复位构造入口过滤本身已带 RST 的来包。
      return respond_with_reset(th);
    }

    // If SND.UNA =< SEG.ACK =< SND.NXT then the ACK is acceptable.
    // 记录 ACK 是否落在本端仍可接受的范围内。
    acceptable = _snd.unacknowledged <= seg_ack && seg_ack <= _snd.next;
  }

  // 3.2 second check the RST bit
  // 复位分支先于 SYN 处理。
  if (th->f_rst) {
    // If the ACK was acceptable then signal the user "error: connection
    // reset", drop the segment, enter CLOSED state, delete TCB, and
    // return.  Otherwise (no ACK) drop the segment and return.
    // 只有可接受的确认才能触发连接清理并通知上层。
    if (acceptable) {
      return do_reset();
    } else {
      // 无有效确认的复位直接忽略，保留握手状态。
      return;
    }
  }

  // 3.3 third check the security and precedence
  // NOTE: Ignored for now

  // 3.4 fourth check the SYN bit
  // 只有收到对端 SYN 才能确定接收序号起点。
  if (th->f_syn) {
    // RCV.NXT is set to SEG.SEQ+1, IRS is set to SEG.SEQ.  SND.UNA should
    // be advanced to equal SEG.ACK (if there is an ACK), and any segments
    // on the retransmission queue which are thereby acknowledged should be
    // removed.
    // 将对端同步位计入下一期待序号。
    _rcv.next = seg_seq + 1;
    _rcv.initial = seg_seq;
    // 同时携带 ACK 时推进本端未确认边界。
    if (th->f_ack) {
      // TODO: clean retransmission queue
      _snd.unacknowledged = seg_ack;
    }
    // 本端 SYN 已被覆盖才进入已建立状态。
    if (_snd.unacknowledged > _snd.initial) {
      // If SND.UNA > ISS (our SYN has been ACKed), change the connection
      // state to ESTABLISHED, form an ACK segment
      // <SEQ=SND.NXT><ACK=RCV.NXT><CTL=ACK>
      ldout(_tcp.cct, 20) << __func__ << " syn: SYN_SENT -> ESTABLISHED" << dendl;
      // 先设置窗口和 MSS，再让连接使用者看到握手完成。
      init_from_options(th, opt_start, opt_end);
      // 发布连接状态并通知读写方向。
      do_established();
      // 调度握手末次 ACK，实际取包由 IP 层驱动。
      output();
    } else {
      // Otherwise enter SYN_RECEIVED, form a SYN,ACK segment
      // <SEQ=ISS><ACK=RCV.NXT><CTL=SYN,ACK>
      ldout(_tcp.cct, 20) << __func__ << " syn: SYN_SENT -> SYN_RECEIVED" << dendl;
      // 同时主动打开时仅收到 SYN，改为等待对方确认 SYN+ACK。
      do_syn_received();
    }
  }

  // 3.5 fifth, if neither of the SYN or RST bits is set then drop the
  // segment and return.
  // 没有可处理的同步或复位时维持原状态。
  return;
}

// 处理握手末次确认及之后的报文，先检查接收顺序再推进发送和关闭状态。
template <typename InetTraits>
void tcp<InetTraits>::tcb::input_handle_other_state(tcp_hdr* th, Packet p)
{
  // 去掉含选项的首部，使后续长度只计算载荷。
  p.trim_front(th->data_offset * 4);
  // 区分必须立即回复和仅在有可发数据时尝试输出。
  bool do_output = false;
  bool do_output_data = false;
  tcp_sequence seg_seq = th->seq;
  auto seg_ack = th->ack;
  auto seg_len = p.len();
  ldout(_tcp.cct, 20) << __func__ << " tcp header seq " << seg_seq.raw << " ack " << seg_ack.raw
                      << " snd next " << _snd.next.raw << " unack " << _snd.unacknowledged.raw
                      << " rcv next " << _rcv.next.raw << " len " << seg_len
                      << " fin=" << bool(th->f_fin) << " syn=" << bool(th->f_syn) << dendl;

  // 4.1 first check sequence number
  // 不满足接收窗口条件时按当前状态安排回复，跳过后续控制位。
  if (!segment_acceptable(seg_seq, seg_len)) {
    //<SEQ=SND.NXT><ACK=RCV.NXT><CTL=ACK>
    return output();
  }

  // In the following it is assumed that the segment is the idealized
  // segment that begins at RCV.NXT and does not exceed the window.
  // 段首早于下一期待序号时，裁掉已连续收到的前缀，即使本端还没发出 ACK。
  if (seg_seq < _rcv.next) {
    // ignore already acknowledged data
    // 重复字节数不能超过本段载荷。
    auto dup = std::min(uint32_t(_rcv.next - seg_seq), seg_len);
    ldout(_tcp.cct, 10) << __func__ << " dup segment len " << dup << dendl;
    // 一并修正数据视图、剩余长度和首字节序号。
    p.trim_front(dup);
    seg_len -= dup;
    seg_seq += dup;
  }
  // FIXME: We should trim data outside the right edge of the receive window as well

  // 裁剪后仍未对齐接收边界时先处理乱序，不提前交给读者。
  if (seg_seq != _rcv.next) {
    ldout(_tcp.cct, 10) << __func__ << " out of order, expect " << _rcv.next.raw
                        << " actual " << seg_seq.raw
                        << " out of order size " << _rcv.out_of_order.map.size()
                        << dendl;
    // 把载荷移入按序号合并的缓存，保留当前累计确认号。
    insert_out_of_order(seg_seq, std::move(p));
    // A TCP receiver SHOULD send an immediate duplicate ACK
    // when an out-of-order segment arrives.
    // 请求回复当前累计确认号并返回，本段携带的 ACK 和 FIN 也不会进入下方状态机。
    return output();
  }

  // 4.2 second check the RST bit
  // 到达这里的复位已通过前面的序号检查。
  if (th->f_rst) {
    // 握手尚未完成时也进入统一的复位路径。
    if (in_state(SYN_RECEIVED)) {
      // If this connection was initiated with a passive OPEN (i.e.,
      // came from the LISTEN state), then return this connection to
      // LISTEN state and return.  The user need not be informed.  If
      // this connection was initiated with an active OPEN (i.e., came
      // from SYN_SENT state) then the connection was refused, signal
      // the user "connection refused".  In either case, all segments
      // on the retransmission queue should be removed.  And in the
      // active OPEN case, enter the CLOSED state and delete the TCB,
      // and return.
      // 此处赋给 errno，随后 do_reset 会将连接的 _errno 设为连接重置。
      errno = -ECONNREFUSED;
      return do_reset();
    }
    // 已建立或仍有一侧可传输时，复位会唤醒读者及关闭等待者。
    if (in_state(ESTABLISHED | FIN_WAIT_1 | FIN_WAIT_2 | CLOSE_WAIT)) {
      // If the RST bit is set then, any outstanding RECEIVEs and SEND
      // should receive "reset" responses.  All segment queues should be
      // flushed.  Users should also receive an unsolicited general
      // "connection reset" signal.  Enter the CLOSED state, delete the
      // TCB, and return.
      return do_reset();
    }
    // 双方进入关闭尾声时直接关闭并清理控制块。
    if (in_state(CLOSING | LAST_ACK | TIME_WAIT)) {
      // If the RST bit is set then, enter the CLOSED state, delete the
      // TCB, and return.
      return do_closed();
    }
  }

  // 4.3 third check security and precedence
  // NOTE: Ignored for now

  // 4.4 fourth, check the SYN bit
  // 这些状态下再次收到通过序号检查的 SYN 被视为异常。
  if (th->f_syn) {
    // SYN_RECEIVED, ESTABLISHED, FIN_WAIT_1, FIN_WAIT_2
    // CLOSE_WAIT, CLOSING, LAST_ACK, TIME_WAIT

    // If the SYN is in the window it is an error, send a reset, any
    // outstanding RECEIVEs and SEND should receive "reset" responses,
    // all segment queues should be flushed, the user should also
    // receive an unsolicited general "connection reset" signal, enter
    // the CLOSED state, delete the TCB, and return.
    // 先向对端安排复位，再清理本地连接并报告错误。
    respond_with_reset(th);
    return do_reset();

    // If the SYN is not in the window this step would not be reached
    // and an ack would have been sent in the first step (sequence
    // number check).
  }

  // 4.5 fifth check the ACK field
  // 未置 ACK 时不再处理本段载荷或 FIN。
  if (!th->f_ack) {
    // if the ACK bit is off drop the segment and return
    return;
  } else {
    // SYN_RECEIVED STATE
    // 等待第三次握手的连接必须先通过确认号检查。
    if (in_state(SYN_RECEIVED)) {
      // If SND.UNA =< SEG.ACK =< SND.NXT then enter ESTABLISHED state
      // and continue processing.
      // 这里接受含两端边界的区间，未要求严格大于未确认起点。
      if (_snd.unacknowledged <= seg_ack && seg_ack <= _snd.next) {
        ldout(_tcp.cct, 20) << __func__ << " SYN_RECEIVED -> ESTABLISHED" << dendl;
        // 先发布连接已建立，再尝试把句柄交给监听队列。
        do_established();
        // 握手期间监听可能撤销或队列已满，入队时必须重新检查。
        if (_tcp.push_listen_queue(_local_port, this)) {
          ldout(_tcp.cct, 20) << __func__ << " successfully accepting socket" << dendl;
        } else {
          ldout(_tcp.cct, 5) << __func__ << " not exist listener or full queue, reset" << dendl;
          // 此分支只安排回复复位，没有调用本地 do_reset。
          return respond_with_reset(th);
        }
      } else {
        // <SEQ=SEG.ACK><CTL=RST>
        // 确认号越界时拒绝建立连接。
        return respond_with_reset(th);
      }
    }
    // 只有确定要采纳对端窗口时才执行更新及探测定时器切换。
    auto update_window = [this, th, seg_seq, seg_ack] {
      ldout(_tcp.cct, 20) << __func__ << " window update seg_seq=" << seg_seq
                          << " seg_ack=" << seg_ack << " old window=" << th->window
                          << " new window=" << int(_snd.window_scale) << dendl;
      // 将十六位通告值放大到实际字节数。
      _snd.window = th->window << _snd.window_scale;
      // 保存此次窗口更新的序号和确认号，供后续判别新旧。
      _snd.wl1 = seg_seq;
      _snd.wl2 = seg_ack;
      // 零窗口时以当前重传间隔开始探测。
      if (_snd.window == 0) {
        _persist_time_out = _rto;
        // 安排独立于重传的窗口探测事件。
        start_persist_timer();
      } else {
        // 窗口已开放，取消尚未触发的探测。
        stop_persist_timer();
      }
    };
    // ESTABLISHED STATE or
    // CLOSE_WAIT STATE: Do the same processing as for the ESTABLISHED state.
    // 已建立和对端已半关闭时仍允许确认本端发出的数据。
    if (in_state(ESTABLISHED | CLOSE_WAIT)) {
      // If SND.UNA < SEG.ACK =< SND.NXT then, set SND.UNA <- SEG.ACK.
      // 只有累计确认前移且未越过发送边界，才按新确认处理。
      if (_snd.unacknowledged < seg_ack && seg_ack <= _snd.next) {
        // Remote ACKed data we sent
        // 返回本次推进的序号数，被动握手的末次 ACK 也可能只确认 SYN。
        auto acked_bytes = data_segment_acked(seg_ack);

        // If SND.UNA < SEG.ACK =< SND.NXT, the send window should be updated.
        // 序号更新或同序号下确认号未倒退时才采纳通告窗口。
        if (_snd.wl1 < seg_seq || (_snd.wl1 == seg_seq && _snd.wl2 <= seg_ack)) {
          update_window();
        }

        // some data is acked, try send more data
        // 留到收包末尾再检查窗口是否允许继续发数据。
        do_output_data = true;

        // 根据尚未确认的段决定停止还是重置重传计时。
        auto set_retransmit_timer = [this] {
          // 当前已发段清空时仍可能有未发送的数据。
          if (_snd.data.empty()) {
            // All outstanding segments are acked, turn off the timer.
            // 不再为已确认的段保留超时事件。
            stop_retransmit_timer();
            // Signal the waiter of this event
            // 关闭等待者还要求未发送及排队字节数同时为零。
            signal_all_data_acked();
          } else {
            // Restart the timer becasue new data is acked.
            // 队首仍未确认，按更新后的间隔重新计时。
            start_retransmit_timer();
          }
        };

        // 已累计至少三个重复确认时，按快速恢复规则判断此次进展。
        if (_snd.dupacks >= 3) {
          // We are in fast retransmit / fast recovery phase
          uint32_t smss = _snd.mss;
          // 确认号越过恢复点才覆盖进入恢复时的全部在途数据。
          if (seg_ack > _snd.recover) {
            ldout(_tcp.cct, 20) << __func__ << " ack: full_ack" << dendl;
            // Set cwnd to min (ssthresh, max(FlightSize, SMSS) + SMSS)
            // 收缩拥塞窗口，并用慢启动阈值封顶。
            _snd.cwnd = std::min(_snd.ssthresh, std::max(flight_size(), smss) + smss);
            // Exit the fast recovery procedure
            // 清除恢复期统计，再按剩余在途段调整计时器。
            exit_fast_recovery();
            set_retransmit_timer();
          } else {
            ldout(_tcp.cct, 20) << __func__ << " ack: partial_ack" << dendl;
            // Retransmit the first unacknowledged segment
            // 部分确认表明还有缺口，优先补发当前队首。
            fast_retransmit();
            // Deflate the congestion window by the amount of new data
            // acknowledged by the Cumulative Acknowledgment field
            // 从恢复期窗口扣除刚确认的字节。
            _snd.cwnd -= acked_bytes;
            // If the partial ACK acknowledges at least one SMSS of new
            // data, then add back SMSS bytes to the congestion window
            // 若至少覆盖一个完整段，再给窗口补回一个段的额度。
            if (acked_bytes >= smss) {
              _snd.cwnd += smss;
            }
            // Send a new segment if permitted by the new value of
            // cwnd.  Do not exit the fast recovery procedure For
            // the first partial ACK that arrives during fast
            // recovery, also reset the retransmit timer.
            // 同一轮恢复只在首次部分确认时重启重传计时。
            if (++_snd.partial_ack == 1) {
              start_retransmit_timer();
            }
          }
        } else {
          // RFC5681: The fast retransmit algorithm uses the arrival
          // of 3 duplicate ACKs (as defined in section 2, without
          // any intervening ACKs which move SND.UNA) as an
          // indication that a segment has been lost.
          //
          // So, here we reset dupacks to zero becasue this ACK moves
          // SND.UNA.
          // 普通累计确认打断连续重复确认的计数。
          exit_fast_recovery();
          // 按队列是否清空决定下一次超时或关闭通知。
          set_retransmit_timer();
        }
      // 仍有在途数据且纯 ACK 的确认号与窗口均未变化，才累计重复次数。
      } else if (!_snd.data.empty() && seg_len == 0 &&
                 th->f_fin == 0 && th->f_syn == 0 &&
                 th->ack == _snd.unacknowledged &&
                 uint32_t(th->window << _snd.window_scale) == _snd.window) {
        // Note:
        // RFC793 states:
        // If the ACK is a duplicate (SEG.ACK < SND.UNA), it can be ignored
        // RFC5681 states:
        // The TCP sender SHOULD use the "fast retransmit" algorithm to detect
        // and repair loss, based on incoming duplicate ACKs.
        // Here, We follow RFC5681.
        // 本次没有推进未确认边界，转而判断丢段迹象。
        _snd.dupacks++;
        uint32_t smss = _snd.mss;
        // 3 duplicated ACKs trigger a fast retransmit
        // 前两次重复确认可尝试有限发送，实际额度由 can_send 约束。
        if (_snd.dupacks == 1 || _snd.dupacks == 2) {
          // RFC5681 Step 3.1
          // Send cwnd + 2 * smss per RFC3042
          do_output_data = true;
        // 第三次重复确认进入快速重传判断。
        } else if (_snd.dupacks == 3) {
          // RFC6582 Step 3.2
          // 仅在已确认位置越过上次恢复点时重新计算阈值并补发。
          if (seg_ack - 1 > _snd.recover) {
            // 记录本轮开始时最后一个已发序号。
            _snd.recover = _snd.next - 1;
            // RFC5681 Step 3.2
            // 扣除有限发送额度后折半，阈值至少为两个完整段。
            _snd.ssthresh = std::max((flight_size() - _snd.limited_transfer) / 2, 2 * smss);
            // 立即重发最早未确认段，无需等待超时。
            fast_retransmit();
          } else {
            // Do not enter fast retransmit and do not reset ssthresh
          }
          // RFC5681 Step 3.3
          // 无论上面是否实际补发，第三次重复确认都会按阈值加三个段调整窗口。
          _snd.cwnd = _snd.ssthresh + 3 * smss;
        // 后续每个重复确认再放宽一个段并尝试输出。
        } else if (_snd.dupacks > 3) {
          // RFC5681 Step 3.4
          _snd.cwnd += smss;
          // RFC5681 Step 3.5
          do_output_data = true;
        }
      // 确认号越过已发范围时请求回复当前确认并丢弃余下内容。
      } else if (seg_ack > _snd.next) {
        // If the ACK acks something not yet sent (SEG.ACK > SND.NXT)
        // then send an ACK, drop the segment, and return
        return output();
      // 即使累计确认未前移，零窗口重新开放也要恢复发送。
      } else if (_snd.window == 0 && th->window > 0) {
        // 更新窗口并停止探测，允许末尾尝试发送积压数据。
        update_window();
        do_output_data = true;
      }
    }
    // FIN_WAIT_1 STATE
    // 主动关闭后等待本端 FIN 的确认。
    if (in_state(FIN_WAIT_1)) {
      // In addition to the processing for the ESTABLISHED state, if
      // our FIN is now acknowledged then enter FIN-WAIT-2 and continue
      // processing in that state.
      // 本实现将 FIN 占用的序号留到获确认时才计入发送游标。
      if (seg_ack == _snd.next + 1) {
        ldout(_tcp.cct, 20) << __func__ << " ack: FIN_WAIT_1 -> FIN_WAIT_2" << dendl;
        // 本端 FIN 已获确认，仍可继续接收对端数据。
        _state = FIN_WAIT_2;
        // 同步推进已确认与下次发送两个边界。
        do_local_fin_acked();
      }
    }
    // FIN_WAIT_2 STATE
    // 此处未额外向上层交付关闭完成事件。
    if (in_state(FIN_WAIT_2)) {
      // In addition to the processing for the ESTABLISHED state, if
      // the retransmission queue is empty, the user’s CLOSE can be
      // acknowledged ("ok") but do not delete the TCB.
      // TODO
    }
    // CLOSING STATE
    // 同时关闭时只等本端 FIN 被确认。
    if (in_state(CLOSING)) {
      // 恰好覆盖 FIN 才推进序号并进入等待结束路径。
      if (seg_ack == _snd.next + 1) {
        ldout(_tcp.cct, 20) << __func__ << " ack: CLOSING -> TIME_WAIT" << dendl;
        do_local_fin_acked();
        // 当前等待路径直接清理，没有启动两倍报文寿命计时器。
        return do_time_wait();
      } else {
        // 尚未确认本端 FIN，保留关闭中状态。
        return;
      }
    }
    // LAST_ACK STATE
    // 被动关闭一方发出 FIN 后只剩末次确认。
    if (in_state(LAST_ACK)) {
      // 完整覆盖 FIN 后即可结束此控制块。
      if (seg_ack == _snd.next + 1) {
        ldout(_tcp.cct, 20) << __func__ << " ack: LAST_ACK -> CLOSED" << dendl;
        do_local_fin_acked();
        // 标记关闭并从连接表移除。
        return do_closed();
      }
    }
    // TIME_WAIT STATE
    // 此处尚未实现重收 FIN 后重置等待时间。
    if (in_state(TIME_WAIT)) {
      // The only thing that can arrive in this state is a
      // retransmission of the remote FIN. Acknowledge it, and restart
      // the 2 MSL timeout.
      // TODO
    }
  }

  // 4.6 sixth, check the URG bit
  // 紧急标志目前不改变载荷交付方式。
  if (th->f_urg) {
    // TODO
  }

  // 4.7 seventh, process the segment text
  // 本端先关闭写方向后仍可接收对端的顺序数据。
  if (in_state(ESTABLISHED | FIN_WAIT_1 | FIN_WAIT_2)) {
    // 空载荷不产生新的可读数据。
    if (p.len()) {
      // Once the TCP takes responsibility for the data it advances
      // RCV.NXT over the data accepted, and adjusts RCV.WND as
      // apporopriate to the current buffer availability.  The total of
      // RCV.NXT and RCV.WND should not be reduced.
      // 先把载荷交给顺序队列，再推进下一期待序号。
      _rcv.data.push_back(std::move(p));
      _rcv.next += seg_len;
      // 新数据可能填平缺口，继续吸收已缓存的连续后缀。
      auto merged = merge_out_of_order();
      // 读事件可一次取走本段及刚合并的多个段。
      signal_data_received();
      // Send an acknowledgment of the form:
      // <SEQ=SND.NXT><ACK=RCV.NXT><CTL=ACK>
      // This acknowledgment should be piggybacked on a segment being
      // transmitted if possible without incurring undue delay.
      // 补齐缺口后立即通告新的累计确认边界。
      if (merged) {
        // TCP receiver SHOULD send an immediate ACK when the
        // incoming segment fills in all or part of a gap in the
        // sequence space.
        do_output = true;
      } else {
        // 普通顺序段按段长、满段计数和定时器决定是否延迟确认。
        do_output = should_send_ack(seg_len);
      }
      ldout(_tcp.cct, 20) << __func__ << " merged=" << merged << " do_output=" << do_output << dendl;
    }
  // 已经收到对端 FIN 的状态在这里返回，不再交付后续载荷。
  } else if (in_state(CLOSE_WAIT | CLOSING | LAST_ACK | TIME_WAIT)) {
    // This should not occur, since a FIN has been received from the
    // remote side. Ignore the segment text.
    return;
  }

  // 4.8 eighth, check the FIN bit
  // 先处理载荷再判断同一段末尾的关闭请求。
  if (th->f_fin) {
    // 无法核实序号的状态不接受 FIN。
    if (in_state(CLOSED | LISTEN | SYN_SENT)) {
      // Do not process the FIN if the state is CLOSED, LISTEN or SYN-SENT
      // since the SEG.SEQ cannot be validated; drop the segment and return.
      return;
    }
    // FIN 的序号紧随本段最后一个数据字节。
    auto fin_seq = seg_seq + seg_len;
    // 只有正好接在当前连续数据之后才消费 FIN。
    if (fin_seq == _rcv.next) {
      // 将 FIN 自身计入累计确认号。
      _rcv.next = fin_seq + 1;

      // If this <FIN> packet contains data as well, we can ACK both data
      // and <FIN> in a single packet, so canncel the previous ACK.
      // 取消为同段数据安排的延迟确认，避免另发一次。
      clear_delayed_ack();
      do_output = false;
      // Send ACK for the FIN!
      // 请求立即确认数据和 FIN。
      output();
      // 通知读者复查连接，zero_copy_read 会先检查结束标志，再尝试取队列里的数据。
      signal_data_received();
      _errno = 0;

      // 对端先关写时转入等待本地关闭的状态。
      if (in_state(SYN_RECEIVED | ESTABLISHED)) {
        ldout(_tcp.cct, 20) << __func__ << " fin: SYN_RECEIVED or ESTABLISHED -> CLOSE_WAIT" << dendl;
        _state = CLOSE_WAIT;
        // EOF
      }
      // 本端 FIN 还未获确认就收到对端 FIN，属于同时关闭。
      if (in_state(FIN_WAIT_1)) {
        // If our FIN has been ACKed (perhaps in this segment), then
        // enter TIME-WAIT, start the time-wait timer, turn off the other
        // timers; otherwise enter the CLOSING state.
        // Note: If our FIN has been ACKed, we should be in FIN_WAIT_2
        // not FIN_WAIT_1 if we reach here.
        ldout(_tcp.cct, 20) << __func__ << " fin: FIN_WAIT_1 -> CLOSING" << dendl;
        _state = CLOSING;
      }
      // 本端 FIN 已获确认时两侧都已结束发送。
      if (in_state(FIN_WAIT_2)) {
        ldout(_tcp.cct, 20) << __func__ << " fin: FIN_WAIT_2 -> TIME_WAIT" << dendl;
        // 进入当前实现的等待清理路径。
        return do_time_wait();
      }
    }
  }
  // 立即确认无需数据额度，只有续发数据才额外检查可发字节。
  if (do_output || (do_output_data && can_send())) {
    // Since we will do output, we can canncel scheduled delayed ACK.
    // 取消旧的延迟事件，交由本次输出携带确认。
    clear_delayed_ack();
    output();
  }
}

// 初始化主动连接的本地序号、接收能力和首次 SYN 调度。
template <typename InetTraits>
void tcp<InetTraits>::tcb::connect()
{
  ldout(_tcp.cct, 20) << __func__ << dendl;
  // An initial send sequence number (ISS) is selected.  A SYN segment of the
  // form <SEQ=ISS><CTL=SYN> is sent.  Set SND.UNA to ISS, SND.NXT to ISS+1,
  // enter SYN-SENT state, and return.
  // 预留 SYN 消耗的一个序号。
  do_setup_isn();

  // Local receive window scale factor
  // 将本端缩放位数同时写入接收状态和待发送选项。
  _rcv.window_scale = _option._local_win_scale = 7;
  // Maximum segment size local can receive
  // 按接口 MTU 扣掉固定首部后通告可接收的段长。
  _rcv.mss = _option._local_mss = local_mss();
  // Linux's default window size
  // 内部按字节保存窗口，编码首部时再右移。
  _rcv.window = 29200 << _rcv.window_scale;

  // 记录握手起点并请求输出，返回时仍需等对端响应。
  do_syn_sent();
}

// 关闭等待回调或无积压的同步关闭路径在此汇合。
template <typename InetTraits>
void tcp<InetTraits>::tcb::close_final_cleanup()
{
  // 仅异步等待路径分配了额外事件编号。
  if (_snd._all_data_acked_fd >= 0) {
    // 先解除回调注册，再归还编号，防止复用时沿用旧订阅。
    center->delete_file_event(_snd._all_data_acked_fd, EVENT_READABLE);
    _tcp.manager.close(_snd._all_data_acked_fd);
    // 标记等待资源已回收。
    _snd._all_data_acked_fd = -1;
  }

  // 封住本端发送入口并通知读方向重新检查状态。
  _snd.closed = true;
  signal_data_received();
  ldout(_tcp.cct, 20) << __func__ << " unsent_len=" << _snd.unsent_len << dendl;
  // 对端先结束时本端发 FIN 后等待最后确认。
  if (in_state(CLOSE_WAIT)) {
    ldout(_tcp.cct, 20) << __func__ << " CLOSE_WAIT -> LAST_ACK" << dendl;
    _state = LAST_ACK;
  // 本端先结束时转入等待对端确认 FIN 的状态。
  } else if (in_state(ESTABLISHED)) {
    ldout(_tcp.cct, 20) << __func__ << " ESTABLISHED -> FIN_WAIT_1" << dendl;
    _state = FIN_WAIT_1;
  }
  // Send <FIN> to remote
  // Note: we call output_one to make sure a packet with FIN actually
  // sent out. If we only call output() and _packetq is not empty,
  // tcp::tcb::get_packet(), packet with FIN will not be generated.
  // 队列里可能已有其他段，显式构造一段以免取包时跳过 FIN。
  output_one();
  // 登记发送轮询，真正取走报文仍由下层驱动。
  output();
  // 撤销连接的读写回调，描述符在控制块析构时归还。
  center->delete_file_event(fd, EVENT_READABLE|EVENT_WRITABLE);
}

// 超时回调按握手、关闭和最早未确认数据分别处理重发。
template <typename InetTraits>
void tcp<InetTraits>::tcb::retransmit()
{
  // 共用输出和退避步骤，超时上限限制连续重试间隔。
  auto output_update_rto = [this] {
    // 请求下层重新轮询该连接。
    output();
    // According to RFC6298, Update RTO <- RTO * 2 to perform binary exponential back-off
    // 当前重传间隔翻倍，至多六十秒。
    this->_rto = std::min(this->_rto * 2, this->_rto_max);
    // 用退避后的微秒数重新登记超时。
    start_retransmit_timer();
  };

  // Retransmit SYN
  // 只有仍处于握手阶段才重试 SYN。
  if (syn_needs_on()) {
    // 先用原计数判断预算，再递增本次尝试。
    if (_snd.syn_retransmit++ < _max_nr_retransmit) {
      // 握手段由取包路径按当前状态重新生成。
      output_update_rto();
    } else {
      _errno = -ECONNABORTED;
      ldout(_tcp.cct, 5) << __func__ << " syn retransmit exceed max "
                         << _max_nr_retransmit << dendl;
      // 最终对外错误为超时，覆盖前面暂写的中止状态。
      _errno = -ETIMEDOUT;
      // 唤醒读者并移除连接表项，终止此次重试。
      cleanup();
      return;
    }
  }

  // Retransmit FIN
  // 仅关闭状态和发送队列仍满足 FIN 条件时重发。
  if (fin_needs_on()) {
    // FIN 使用独立于 SYN 的重试次数。
    if (_snd.fin_retransmit++ < _max_nr_retransmit) {
      output_update_rto();
    } else {
      ldout(_tcp.cct, 5) << __func__ << " fin retransmit exceed max "
                         << _max_nr_retransmit << dendl;
      // 关闭重试耗尽后以超时结束并清理。
      _errno = -ETIMEDOUT;
      cleanup();
      return;
    }
  }

  // Retransmit Data
  // 没有在途段就返回，即使地址解析报忙时还有未组包的数据。
  if (_snd.data.empty()) {
    return;
  }

  // If there are unacked data, retransmit the earliest segment
  // 队首是最早未获确认的载荷，超时本身无法区分数据丢失和确认丢失。
  auto& unacked_seg = _snd.data.front();

  // According to RFC5681
  // Update ssthresh only for the first retransmit
  uint32_t smss = _snd.mss;
  // 同一个段首次超时重传时才根据在途量下调阈值。
  if (unacked_seg.nr_transmits == 0) {
    // 取在途量的一半与两个发送段中的较大者。
    _snd.ssthresh = std::max(flight_size() / 2, 2 * smss);
  }
  // RFC6582 Step 4
  // 记住本轮超时前最后发出的序号。
  _snd.recover = _snd.next - 1;
  // Start the slow start process
  // 从一个段的拥塞窗口重新慢启动。
  _snd.cwnd = smss;
  // End fast recovery
  // 清空重复确认及部分确认统计，结束快速恢复。
  exit_fast_recovery();

  ldout(_tcp.cct, 20) << __func__ << " unack data size " << _snd.data.size()
                      << " nr=" << unacked_seg.nr_transmits << dendl;
  // 队首的重发计数也包含此前的快速重传。
  if (unacked_seg.nr_transmits < _max_nr_retransmit) {
    unacked_seg.nr_transmits++;
  } else {
    // Delete connection when max num of retransmission is reached
    ldout(_tcp.cct, 5) << __func__ << " seg retransmit exceed max "
                       << _max_nr_retransmit << dendl;
    // 重发预算耗尽时向读者暴露超时，放弃积压数据。
    _errno = -ETIMEDOUT;
    cleanup();
    return;
  }
  // 复用队首剩余载荷重新封装，不再次推进发送序号。
  retransmit_one();

  // 提交轮询并为下一次未获确认的情况退避。
  output_update_rto();
}

// 零窗口探测到期时临时放宽发送限制，再按退避间隔继续探测。
template <typename InetTraits>
void tcp<InetTraits>::tcb::persist() {
  ldout(_tcp.cct, 20) << __func__ << " persist timer fired" << dendl;
  // Send 1 byte packet to probe peer's window size
  // 只在本次组包期间允许一个字节的探测额度。
  _snd.window_probe = true;
  // 有待发数据时取至多一字节，空队列时仍可生成控制段。
  output_one();
  // 后续普通取包恢复窗口约束。
  _snd.window_probe = false;

  // 请求轮询刚生成的探测包。
  output();
  // Perform binary exponential back-off per RFC1122
  // 探测间隔单独翻倍并沿用重传上限。
  _persist_time_out = std::min(_persist_time_out * 2, _rto_max);
  // 继续等待窗口更新，收到非零通告后可取消。
  start_persist_timer();
}
