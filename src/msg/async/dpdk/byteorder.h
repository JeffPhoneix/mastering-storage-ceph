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

#ifndef CEPH_MSG_BYTEORDER_H_
#define CEPH_MSG_BYTEORDER_H_

#include <arpa/inet.h>  // for ntohs() and friends
#include <iosfwd>
#include <utility>

// 六十四位接收路径无条件反转八个字节，依赖小端主机。
inline uint64_t ntohq(uint64_t v) {
  return __builtin_bswap64(v);
}
// 发送方向也直接交换字节，没有按主机端序分支。
inline uint64_t htonq(uint64_t v) {
  return __builtin_bswap64(v);
}

// 空参数重载允许无字段时结束转换。
inline void ntoh() {}
inline void hton() {}

// 单字节在主机和网络表示中位置相同。
inline uint8_t ntoh(uint8_t x) { return x; }
inline uint8_t hton(uint8_t x) { return x; }
// 端口和窗口等两字节字段交给系统短整数转换。
inline uint16_t ntoh(uint16_t x) { return ntohs(x); }
inline uint16_t hton(uint16_t x) { return htons(x); }
// 序号等四字节字段使用网络长整数转换。
inline uint32_t ntoh(uint32_t x) { return ntohl(x); }
inline uint32_t hton(uint32_t x) { return htonl(x); }
// 八字节字段走上面的固定换序实现。
inline uint64_t ntoh(uint64_t x) { return ntohq(x); }
inline uint64_t hton(uint64_t x) { return htonq(x); }

// 有符号单字节也无需调整顺序。
inline int8_t ntoh(int8_t x) { return x; }
inline int8_t hton(int8_t x) { return x; }
// 两字节有符号值按位换序后返回原宽度。
inline int16_t ntoh(int16_t x) { return ntohs(x); }
inline int16_t hton(int16_t x) { return htons(x); }
// 四字节有符号重载沿用系统的无符号换序函数。
inline int32_t ntoh(int32_t x) { return ntohl(x); }
inline int32_t hton(int32_t x) { return htonl(x); }
// 有符号八字节值与无符号版本采用相同的字节排列。
inline int64_t ntoh(int64_t x) { return ntohq(x); }
inline int64_t hton(int64_t x) { return htonq(x); }

#endif /* CEPH_MSG_BYTEORDER_H_ */
