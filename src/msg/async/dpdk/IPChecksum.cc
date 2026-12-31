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

#include <arpa/inet.h>
#include "net.h"
#include "IPChecksum.h"

// 续算一段连续内存，段首和段尾都可能落在十六位字中间。
void checksummer::sum(const char* data, size_t len) {
  // 循环会耗尽剩余长度，保留原始字节数供最后更新奇偶性。
  auto orig_len = len;
  // 前段留下高字节时直接取本段首字节，调用方须保证本段非空。
  if (odd) {
    // 按无符号低字节累加，避免字符符号扩展。
    csum += uint8_t(*data++);
    --len;
  }
  // 从下一个完整校验字起批量读取，指针转换本身不调整地址对齐。
  auto p64 = reinterpret_cast<const uint64_t*>(data);
  // 每轮消费八字节，将四个校验字的折叠留给 get。
  while (len >= 8) {
    // 先把网络序整块转成主机数值再加入宽累加器。
    csum += ntohq(*p64++);
    len -= 8;
  }
  // 从整块读取结束的位置接着取十六位字。
  auto p16 = reinterpret_cast<const uint16_t*>(p64);
  // 剩余不足八字节时逐对累加，最多留下一个字节。
  while (len >= 2) {
    csum += ntohs(*p16++);
    len -= 2;
  }
  auto p8 = reinterpret_cast<const uint8_t*>(p16);
  // 孤立的尾字节先占高位，下次调用可继续补低位。
  if (len) {
    csum += *p8++ << 8;
    len -= 1;
  }
  // 只有本次输入长度为奇数才翻转原状态，包含开头可能补过的那一字节。
  odd ^= orig_len & 1;
}

// 对累加值的副本做回卷进位并取反，原对象仍可继续追加输入。
uint16_t checksummer::get() const {
  // 高六十四位加回低半部，暂用宽类型保住进位。
  __int128 csum1 = (csum & 0xffffffffffffffff) + (csum >> 64);
  // 再回卷一次以收纳上一步产生的高位。
  uint64_t csum = (csum1 & 0xffffffffffffffff) + (csum1 >> 64);
  // 将四个十六位字相加，得到尚未回卷的校验和。
  csum = (csum & 0xffff) + ((csum >> 16) & 0xffff) + ((csum >> 32) & 0xffff) + (csum >> 48);
  // 先加回超出十六位的部分。
  csum = (csum & 0xffff) + (csum >> 16);
  // 前一次加法仍可能越过十六位边界，最后再折叠一次。
  csum = (csum & 0xffff) + (csum >> 16);
  // 低十六位取反并转网络序，收包验算时全一的和会变成零。
  return htons(~csum);
}

// 沿包的逻辑顺序跨段求和，无需先复制为连续缓冲区。
void checksummer::sum(const Packet& p) {
  // 每段只提交可见范围，沿用上一段留下的奇偶状态。
  for (auto&& f : p.fragments()) {
    sum(f.base, f.size);
  }
}

// 为一次性校验创建独立累加器。
uint16_t ip_checksum(const void* data, size_t len) {
  checksummer cksum;
  // 以字节为单位读取原始报文，不做字段级转换。
  cksum.sum(reinterpret_cast<const char*>(data), len);
  // 与增量接口共用同一套进位和字节序规则。
  return cksum.get();
}
