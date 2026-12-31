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

#ifndef CEPH_MSG_ETHERNET_H_
#define CEPH_MSG_ETHERNET_H_

#include <array>
#include <sstream>

#include "include/ceph_assert.h"
#include "byteorder.h"

// 按帧中出现的顺序存放六个地址字节。
struct ethernet_address {
  // 默认构造不填充地址，使用前需另行写入。
  ethernet_address() {}

  // 调用方需提供至少六个可读字节，复制后不再依赖原缓冲区。
  ethernet_address(const uint8_t *eaddr) {
    std::copy(eaddr, eaddr + 6, mac.begin());
  }

  // 列表构造要求完整指定每个字节。
  ethernet_address(std::initializer_list<uint8_t> eaddr) {
    ceph_assert(eaddr.size() == mac.size());
    std::copy(eaddr.begin(), eaddr.end(), mac.begin());
  }

  // MAC 是字节序列，收包时不反转顺序。
  ethernet_address ntoh() {
    return *this;
  }
  // 发包时同样按原顺序复制地址。
  ethernet_address hton() {
    return *this;
  }
  // 紧凑排列使地址可直接嵌入帧头。
  std::array<uint8_t, 6> mac;
} __attribute__((packed));

// 六个字节全部一致才视为同一链路地址。
inline bool operator==(const ethernet_address& a, const ethernet_address& b) {
  return a.mac == b.mac;
}
std::ostream& operator<<(std::ostream& os, const ethernet_address& ea);

// 为链路层泛型代码提供以太网地址和 ARP 参数。
struct ethernet {
  // 以此类型传递下一跳的硬件地址。
  using address = ethernet_address;
  // 地址解析时可用全一目的地址向本链路广播。
  static address broadcast_address() {
      return {0xff, 0xff, 0xff, 0xff, 0xff, 0xff};
  }
  // ARP 首部用硬件类型一标识以太网。
  static constexpr uint16_t arp_hardware_type() { return 1; }
};

// 紧凑帧头按目的地址、源地址和类型的线序布局。
struct eth_hdr {
  // 目的地址指向本链路的下一跳。
  ethernet_address dst_mac;
  // 源地址标识发出该帧的接口。
  ethernet_address src_mac;
  // 两字节类型决定交给 ARP 还是 IP 等上层协议。
  uint16_t eth_proto;
  // 发包时在副本中转换类型字段，保留原地址字节。
  eth_hdr hton() {
    eth_hdr hdr = *this;
    hdr.eth_proto = ::hton(eth_proto);
    return hdr;
  }
  // 收包时还原主机序，便于与协议常量比较。
  eth_hdr ntoh() {
    eth_hdr hdr = *this;
    hdr.eth_proto = ::ntoh(eth_proto);
    return hdr;
  }
} __attribute__((packed));

// 声明从文本生成六字节地址的入口。
ethernet_address parse_ethernet_address(std::string addr);

#endif /* CEPH_MSG_ETHERNET_H_ */
