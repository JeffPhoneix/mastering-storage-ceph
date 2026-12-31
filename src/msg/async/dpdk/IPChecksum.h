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

#ifndef CEPH_MSG_CHECKSUM_H_
#define CEPH_MSG_CHECKSUM_H_

#include <cstdint>
#include <cstddef>
#include <arpa/inet.h>

#include "Packet.h"

// 对连续的 len 字节一次求和，返回可直接写入报头的网络序校验值。
uint16_t ip_checksum(const void* data, size_t len);

// 把伪首部和分散的报文视作同一条字节流，最后统一折叠进位。
struct checksummer {
  // 宽累加器容纳整块相加产生的进位，初始时尚未计入任何字段。
  __int128 csum = 0;
  // 已输入奇数个字节时，上一字的高八位已计入，下一字节应补低位。
  bool odd = false;
  // 按网络字节顺序续算，若前段留下半个字，本段须至少提供一个字节。
  void sum(const char* data, size_t len);
  // 遍历包内所有内存段，相邻段之间不补零。
  void sum(const Packet& p);
  // 单字节字段按在整个输入流中的位置决定权重。
  void sum(uint8_t data) {
    // 字边界上的首字节占高位，末尾缺低位时等效于补零。
    if (!odd) {
      csum += data << 8;
    } else {
      // 与上一字节配对，直接累加低八位。
      csum += data;
    }
    // 每消费一个字节就切换下次写入的半字位置。
    odd = !odd;
  }
  // 接受主机序的十六位数值，跨字时分别处理两个字节。
  void sum(uint16_t data) {
    // 已有高字节时，先用参数的高八位补齐前一个字。
    if (odd) {
      sum(uint8_t(data >> 8));
      // 剩余低八位成为下一字的高位。
      sum(uint8_t(data));
    } else {
      // 对齐时整数本身就是该网络序字的数值。
      csum += data;
    }
  }
  // 三十二位字段可把两个十六位字的相加推迟到最终折叠。
  void sum(uint32_t data) {
    // 跨字时拆成两个半字分别按奇数位置累加，两次调用后奇偶性不变。
    if (odd) {
      sum(uint16_t(data));
      sum(uint16_t(data >> 16));
    } else {
      // 对齐时保留高半字，最终折叠会把它加回低位。
      csum += data;
    }
  }
  // 所有字段都已消费时终止模板递归。
  void sum_many() {}
  // 按实参宽度依次累加，避免把结构体填充字节算入伪首部。
  template <typename T0, typename... T>
  void sum_many(T0 data, T... rest) {
    // 首字段的重载决定消费的字节数。
    sum(data);
    // 后续字段沿用当前的半字状态。
    sum_many(rest...);
  }
  // 读取网络序反码而不改变累加状态，含校验字段验算通过时结果为零。
  uint16_t get() const;
};

#endif /* CEPH_MSG_CHECKSUM_H_ */
