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

#include "ARP.h"

// 协议实例在构造时借用分发器，注册键采用主机序的协议类型。
arp_for_protocol::arp_for_protocol(arp& a, uint16_t proto_num)
    : _arp(a), _proto_num(proto_num)
{
  // 后续收到相同类型的 ARP 帧时直接回调这个实例。
  _arp.add(proto_num, this);
}

// 分发器只保存裸指针，实例退出时须撤掉入口。
arp_for_protocol::~arp_for_protocol()
{
  _arp.del(_proto_num);
}

// 将 ARP 的发包来源、收包回调和分流回调接到同一以太网接口。
arp::arp(interface* netif):
    _netif(netif),
    // 接口轮询到 ARP 时才从待发队列取包。
    _proto(netif, eth_protocol_num::arp, [this] { return get_packet(); }),
    _rx_packets(
        // 保存订阅以维持接收回调的有效期。
        _proto.receive(
            [this] (Packet p, ethernet_address ea) {
              // 本地分发已剥去以太网头，把剩余报文移交协议处理。
              return process_packet(std::move(p), ea);
            },
            [this](forward_hash& out_hash_data, Packet& p, size_t off) {
              // 分流时仍保留以太网头，须沿用调用者给出的字节偏移。
              return forward(out_hash_data, p, off);
            }
        )
    )
{}

// 每轮至多交出一个 ARP 包，空结果让接口继续询问其他协议。
std::optional<l3_protocol::l3packet> arp::get_packet()
{
  std::optional<l3_protocol::l3packet> p;
  // 只有队首存在时才移动包及其目的地址并移除槽位。
  if (!_packetq.empty()) {
    p = std::move(_packetq.front());
    _packetq.pop_front();
  }
  return p;
}

// 在尚未剥头的帧中查找子协议能否提供软件散列输入。
bool arp::forward(forward_hash& out_hash_data, Packet& p, size_t off)
{
  // 此处假定偏移处可读出公共头，后面直接解引用。
  auto ah = p.get_header<arp_hdr>(off);
  // 只转换查表需要的协议号，不改动原包。
  auto i = _arp_for_protocol.find(ntoh(ah->ptype));
  // 命中后由子协议决定是否填入散列数据。
  if (i != _arp_for_protocol.end()) {
    return i->second->forward(out_hash_data, p, off);
  }
  // 未注册时接口无法从 ARP 获得散列输入。
  return false;
}

// 同一协议号只保留最近登记的处理器。
void arp::add(uint16_t proto_num, arp_for_protocol* afp)
{
  _arp_for_protocol[proto_num] = afp;
}

// 按协议号删除映射，调用者须保证登记与撤销配对。
void arp::del(uint16_t proto_num)
{
  _arp_for_protocol.erase(proto_num);
}

// 本地收包按 ARP 内层协议号分派，外层源地址不参与查表。
int arp::process_packet(Packet p, ethernet_address from)
{
  // 此处直接读取公共头，子协议对完整头的长度检查发生在后面。
  auto ah = p.get_header<arp_hdr>()->ntoh();
  auto i = _arp_for_protocol.find(ah.ptype);
  // 只给已登记的协议转交包，未知类型随参数析构释放。
  if (i != _arp_for_protocol.end()) {
    i->second->received(std::move(p));
  }
  // 返回零也涵盖忽略报文的情况，子处理器的返回值未向上传递。
  return 0;
}
