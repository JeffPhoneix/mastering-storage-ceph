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

#ifndef CEPH_IP_TYPES_H_H
#define CEPH_IP_TYPES_H_H

#include <boost/asio/ip/address_v4.hpp>
#include <string>

class Packet;
class ethernet_address;
// 地址解析回调交还传入的包，TCP 轮询可传空包，只有状态为零时下一跳硬件地址才有效。
using resolution_cb = std::function<void (const ethernet_address&, Packet, int)>;

// 传输层端点同时保存 IPv4 地址和端口，供连接路径使用。
struct ipv4_addr {
  // 从套接字地址导入时转成主机序的三十二位地址。
  uint32_t ip;
  // 主机序端口与地址分开保存，单独提取网络地址时会丢弃它。
  uint16_t port;

  // 默认端点不指定地址和端口。
  ipv4_addr() : ip(0), port(0) {}
  // 数值构造直接保存两个参数，调用者负责字节序。
  ipv4_addr(uint32_t ip, uint16_t port) : ip(ip), port(port) {}
  // 只给端口时保留零地址，不限定具体本地地址。
  ipv4_addr(uint16_t port) : ip(0), port(port) {}
  // 声明从单个文本参数构造端点的入口。
  ipv4_addr(const std::string &addr);
  // 允许调用方在地址文本之外单独提供端口。
  ipv4_addr(const std::string &addr, uint16_t port);

  // 从 Ceph 地址提取 IPv4 端点，调用方须提供可按 IPv4 读取的地址。
  ipv4_addr(const entity_addr_t &ad) {
    // 套接字结构中的地址按网络序存放，进入协议栈时先转换。
    ip = ntoh(ad.in4_addr().sin_addr.s_addr);
    // 端口访问器已返回主机序数值，无需再次交换字节。
    port = ad.get_port();
  }

  // 右值也只提取地址和端口，不接管原地址对象的存储。
  ipv4_addr(entity_addr_t &&addr) : ipv4_addr(addr) {}
};

// 可嵌入紧凑报文头的纯 IPv4 地址，不包含传输层端口。
struct ipv4_address {
  // 默认值对应未指定地址。
  ipv4_address() : ip(0) {}
  // 原样接收三十二位数，显式构造不改变字节序。
  explicit ipv4_address(uint32_t ip) : ip(ip) {}
  // 将点分十进制地址解析为主机序数值，解析异常由调用方处理。
  explicit ipv4_address(const std::string& addr) {
    ip = static_cast<uint32_t>(boost::asio::ip::address_v4::from_string(addr).to_ulong());
  }
  // TCP 主动连接通过端点转换提取目的地址，目的端口由连接标识另行保存。
  ipv4_address(ipv4_addr addr) {
    ip = addr.ip;
  }

  // 同一字段也承载线上表示，比较前应确保双方字节序一致。
  uint32_t ip;

  // 生成写入网络头的副本，保留原地址供本地查表。
  ipv4_address hton() {
    ipv4_address addr;
    addr.ip = ::hton(ip);
    return addr;
  }
  // 从收到的网络序字段生成主机序副本。
  ipv4_address ntoh() {
    ipv4_address addr;
    addr.ip = ::ntoh(ip);
    return addr;
  }

  // 只比较地址位，端口不参与网络层地址判等。
  friend bool operator==(ipv4_address x, ipv4_address y) {
    return x.ip == y.ip;
  }
  // 任何地址位不同都视为不同地址。
  friend bool operator!=(ipv4_address x, ipv4_address y) {
    return x.ip != y.ip;
  }
} __attribute__((packed));

// 仅全零地址表示未指定，广播地址不会命中。
static inline bool is_unspecified(ipv4_address addr) { return addr.ip == 0; }

std::ostream& operator<<(std::ostream& os, const ipv4_address& a);

namespace std {

  // 为以地址为键的散列表提供与地址判等一致的散列规则。
  template <>
  struct hash<ipv4_address> {
    // 直接使用存储的地址数值，查找和插入须使用相同字节序。
    size_t operator()(ipv4_address a) const { return a.ip; }
  };

}

#endif //CEPH_IP_TYPES_H_H
