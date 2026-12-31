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

// tcp/network-stack integration

#ifndef CEPH_MSG_DPDK_TCP_STACK_H
#define CEPH_MSG_DPDK_TCP_STACK_H

// 监听成功时由输出对象接管服务端套接字实现。
class ServerSocket;
// 主动连接的输出对象持有 TCP 连接，可在握手完成前返回。
class ConnectedSocket;

// 为通用 TCP 栈指定 IPv4 地址和伪首部规则。
class ipv4_traits;
// 工作线程将自身持有的协议栈实例传给下列两个入口。
template <typename InetTraits>
class tcp;

// 按本地端口注册监听并保留地址类型和槽位，端口冲突返回负错误码且不写输出。
int tcpv4_listen(tcp<ipv4_traits>& tcpv4, uint16_t port, const SocketOptions &opts,
                 int type, unsigned addr_slot, ServerSocket *sa);

// 向目标地址发起握手并交出套接字，返回零时仍需通过连接状态判断是否已建立。
// 解析队列忙时由 TCP 安排重试，在等待握手应答期间解析超时则记录错误并清理连接。
int tcpv4_connect(tcp<ipv4_traits>& tcpv4, const entity_addr_t &addr,
                  ConnectedSocket *sa);

#endif
