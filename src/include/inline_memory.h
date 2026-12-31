// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Copyright (C) 2025 Sun Yuechi <sunyuechi@iscas.ac.cn>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */
#ifndef CEPH_INLINE_MEMORY_H
#define CEPH_INLINE_MEMORY_H

#include <cstdint>
#include <cstddef> // For size_t
#include <cstring> // for memcpy

// 调用方按字节传入长度和内联上限，源与目标须满足 memcpy 的不重叠约束。
// GNU 路径超过上限仍复制全部字节，其他编译器直接调用标准库。
#if defined(__GNUC__)

// optimize for the common case, which is very small copies
// 缓冲区传来的上限只控制小块优化，返回值始终指向目标起点。
static inline void *maybe_inline_memcpy(void *dest, const void *src, size_t l,
				       size_t inline_len)
  __attribute__((always_inline));

void *maybe_inline_memcpy(void *dest, const void *src, size_t l,
			 size_t inline_len)
{
  // 长拷贝交给库实现，避免按小块循环展开。
  if (l > inline_len) {
    return std::memcpy(dest, src, l);
  }
  // 常见长度直接给出编译期常量，三字节也无需读取第四字节。
  switch (l) {
  case 8:
    return __builtin_memcpy(dest, src, 8);
  case 4:
    return __builtin_memcpy(dest, src, 4);
  case 3:
    return __builtin_memcpy(dest, src, 3);
  case 2:
    return __builtin_memcpy(dest, src, 2);
  case 1:
    return __builtin_memcpy(dest, src, 1);
  default:
    // 其他长度用同一字节偏移定位读写两端，剩余量由 l 维护。
    int cursor = 0;
    // 只复制完整八字节块，避免越过源片段末端。
    while (l >= sizeof(uint64_t)) {
      __builtin_memcpy((char*)dest + cursor, (char*)src + cursor,
		       sizeof(uint64_t));
      // 两端同步前进，下一轮只处理尚未复制的部分。
      cursor += sizeof(uint64_t);
      l -= sizeof(uint64_t);
    }
    // 八字节块之后若还够四字节，再复制一个完整字。
    while (l >= sizeof(uint32_t)) {
      __builtin_memcpy((char*)dest + cursor, (char*)src + cursor,
		       sizeof(uint32_t));
      cursor += sizeof(uint32_t);
      l -= sizeof(uint32_t);
    }
    // 逐字节收尾，零长度直接跳过所有循环。
    while (l > 0) {
      *((char*)dest + cursor) = *((char*)src + cursor);
      cursor++;
      l--;
    }
  }
  return dest;
}

#else

#define maybe_inline_memcpy(d, s, l, x) std::memcpy(d, s, l)

#endif


// 缓冲链逐片调用零值检查，任一非零字节就能否定整条链全零。
// BlueStore 处理小块写入时，若仍需分配空间就先解除旧映射，开启检测且整链全零才跳过新 Blob 的创建。
#if defined(__GNUC__) && defined(__x86_64__)

namespace ceph {
// 用十六字节整数一次比较一个对齐块。
typedef unsigned uint128_t __attribute__ ((mode (TI)));
}
using ceph::uint128_t;

static inline bool mem_is_zero(const char *data, size_t len)
  __attribute__((always_inline));

// 只检查调用方给出的有效区间，不依赖末尾填充。
bool mem_is_zero(const char *data, size_t len)
{
  // we do have XMM registers in x86-64, so if we need to check at least
  // 16 bytes, make use of them
  // 至少有十六字节才足够覆盖最坏十五字节的对齐前缀。
  if (len / sizeof(uint128_t) > 0) {
    // align data pointer to 16 bytes, otherwise it'll segfault due to bug
    // in (at least some) GCC versions (using MOVAPS instead of MOVUPS).
    // check up to 15 first bytes while at it.
    // 先检查未对齐的头部，每消费一字节就扣减剩余长度。
    while (((unsigned long long)data) & 15) {
      // 头部已发现非零就无需访问后面的宽字。
      if (*(uint8_t*)data != 0) {
	return false;
      }
      data += sizeof(uint8_t);
      --len;
    }

    // 保存对齐后的起点，结算宽字消耗时排除已扣过的前缀。
    const char* data_start = data;
    // 向下取整得到完整块的尾后地址。
    const char* max128 = data + (len / sizeof(uint128_t))*sizeof(uint128_t);

    // 逐块比较，块中任一位为一即可提前结束。
    while (data < max128) {
      if (*(uint128_t*)data != 0) {
	return false;
      }
      data += sizeof(uint128_t);
    }
    // 扣除整块后，剩余字节与最初不足十六字节的输入共用收尾路径。
    len -= (data - data_start);
  }

  // 保留真实终点，四字节边界只限制宽读循环。
  const char* max = data + len;
  const char* max32 = data + (len / sizeof(uint32_t))*sizeof(uint32_t);
  // 每轮检查一个完整的三十二位字。
  while (data < max32) {
    if (*(uint32_t*)data != 0) {
      return false;
    }
    data += sizeof(uint32_t);
  }
  // 最多再查三个字节，避免宽读越界。
  while (data < max) {
    if (*(uint8_t*)data != 0) {
      return false;
    }
    data += sizeof(uint8_t);
  }
  // 空区间也满足全零条件。
  return true;
}

#elif defined(__GNUC__) && defined(__aarch64__) && defined(__ARM_NEON) // gcc and aarch64 neon

#include <arm_neon.h>

// NEON 路径先成对加载两个向量，再缩小检查粒度。
static inline bool mem_is_zero(const char *data, size_t len) {
  const char *end = data + len;
  // 完整的三十二字节组以外的部分留给后续分支。
  const char *end256 = data + (len / sizeof(uint64x2x2_t)) * sizeof(uint64x2x2_t);
  while (data < end256) {
    uint64x2x2_t value = vld1q_u64_x2((uint64_t *)data);
    // 四个六十四位分量有一个非零就结束。
    if (value.val[0][0] != 0 || value.val[0][1] != 0 ||
        value.val[1][0] != 0 || value.val[1][1] != 0) {
      return false;
    }
    data += sizeof(uint64x2x2_t);
  }

  const char *end128 = data + sizeof(uint64x2_t);
  // 这里严格要求余量大于十六字节，恰好十六字节会走后面的窄读。
  if (end128 < end) {
    uint64x2_t value = vld1q_u64((uint64_t *)data);
    if (value[0] != 0 || value[1] != 0) {
      return false;
    }
    data += sizeof(uint64x2_t);
  }

  const char *end64 = data + sizeof(uint64_t);
  // 恰好剩八字节时也交给逐字节循环。
  if (end64 < end) {
    if(*(uint64_t *)data != 0) {
      return false;
    }
    data += sizeof(uint64_t);
  }

  // 检查所有尚未消费的字节，包括被严格小于判断跳过的整块。
  while (data < end) {
    if (*data != 0) {
      return false;
    }
    ++data;
  }

  return true;
}

#elif defined(__riscv_v_intrinsic)

#include <riscv_vector.h>

// 向量长度由硬件和本轮剩余字节数共同决定。
static inline bool mem_is_zero(const char *data, size_t len) {
  const uint8_t *p = reinterpret_cast<const uint8_t *>(data);

  while (len > 0) {
    // 按八位元素取得本轮实际可加载的数量。
    size_t vector_len = __riscv_vsetvl_e8m8(len);

    // 只加载有效元素，为每个非零字节设置掩码位。
    vuint8m8_t v = __riscv_vle8_v_u8m8(p, vector_len);
    vbool1_t mask = __riscv_vmsne_vx_u8m8_b1(v, 0, vector_len);

    // 首个置位下标为零也表示命中，只有负值才继续。
    long idx = __riscv_vfirst_m_b1(mask, vector_len);
    if (idx >= 0) {
      return false;
    }

    // 按实际向量长度推进，最后一轮无需额外尾部读取。
    p += vector_len;
    len -= vector_len;
  }

  return true;
}

#else  // gcc and x86_64

// 通用路径先查完整八字节块，再检查不足一块的余量。
static inline bool mem_is_zero(const char *data, size_t len) {
  const char *end = data + len;
  const char* end64 = data + (len / sizeof(uint64_t))*sizeof(uint64_t);

  // 遇到非零整字即可返回，无需定位其中具体字节。
  while (data < end64) {
    if (*(uint64_t*)data != 0) {
      return false;
    }
    data += sizeof(uint64_t);
  }

  // 从最后一个整块之后逐字节检查到原始终点。
  while (data < end) {
    if (*data != 0) {
      return false;
    }
    ++data;
  }
  return true;
}

#endif  // !x86_64

#endif
