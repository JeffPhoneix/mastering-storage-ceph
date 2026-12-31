// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_BLOBHASH_H
#define CEPH_BLOBHASH_H

#include <cstdint>
#include "hash.h"

// 消息地址的容器散列直接读取对象内存，调用方须保证参与比较的字节表示稳定。
class blobhash {
public:
  // 只在本次调用内借用从 p 开始的 len 个字节，不要求起点对齐。
  uint32_t operator()(const void* p, size_t len) {
    // 各次调用复用无状态混合器，累积值则留在各自栈上。
    static rjhash<std::uint32_t> H;
    std::uint32_t acc = 0;
    // 按无符号字节访问，尾部高位为一时也不会发生符号扩展。
    auto buf = static_cast<const unsigned char*>(p);
    // 只在剩余空间足够时读完整的四字节块。
    while (len >= sizeof(acc)) {
      // 异或折叠会丢失整块顺序，散列相同仍须比较地址。
      acc ^= unaligned_load(buf);
      // 指针和剩余字节数同步推进，退出时至多剩三字节。
      buf += sizeof(std::uint32_t);
      len -= sizeof(std::uint32_t);
    }
    // handle the last few bytes of p[-(len % 4):]
    // 从最后一个尾字节开始逐项向下执行，余数为零时不访问缓冲区。
    switch (len) {
    case 3:
      // 只在还剩三字节时读取下标二，将它放到第十六至二十三位。
      acc ^= buf[2] << 16;
      [[fallthrough]];
    case 2:
      // 第二个尾字节占第八到十五位。
      acc ^= buf[1] << 8;
      [[fallthrough]];
    case 1:
      // 最低字节也参与折叠，无需向后补读。
      acc ^= buf[0];
    }
    // 空输入也会对初值零执行一次整数混合。
    return H(acc);
  }
private:
  // 将可能未对齐的字节复制到本地整数，完整块按主机字节序解释。
  static inline std::uint32_t unaligned_load(const unsigned char* p) {
    std::uint32_t result;
    // 固定复制四字节，避免通过未对齐的整数指针解引用。
    __builtin_memcpy(&result, p, sizeof(result));
    return result;
  }
};


#endif
