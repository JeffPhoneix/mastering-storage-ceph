// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <bit>
#include <array>
#include <concepts>
#include <algorithm>
#include <stdio.h>
#include "include/crc32c.h"
#include <boost/crc.hpp>
#include "spdk/crc64.h"

namespace rgw { namespace digest {

  /* crib impl of c++23 std::byteswap from
   * https://en.cppreference.com/w/cpp/numeric/byteswap */
  // 将整数的对象表示按字节反转，供小端主机输出大端校验值。
  template <std::integral T> constexpr T byteswap(T value) noexcept {
    // 排除带填充位等无法保证对象表示唯一的整数类型。
    static_assert(std::has_unique_object_representations_v<T>,
		  "T may not have padding bits");
    // 按原宽度复制位模式，避免数值转换改变高位字节。
    auto value_representation =
      std::bit_cast<std::array<std::byte, sizeof(T)>>(value);
    // 只调整字节顺序，每个字节内部的位序保持不变。
    std::ranges::reverse(value_representation);
    return std::bit_cast<T>(value_representation);
  } /* byteswap */

  /* impl. using  boost::crc, as configured by imtzw  */
  // 将 Boost 的 CRC32 适配到对象校验和的增量摘要接口。
  class Crc32 {
  private:
    // 固定多项式、初值、末尾异或值和输入输出反射参数。
    using crc32_type = boost::crc_optimal<
    32, 0x04C11DB7, 0xFFFFFFFF, 0xFFFFFFFF, true, true>;
    // 在多次数据更新之间保留同一份计算状态。
    crc32_type crc;

  public:
    // 输出缓冲区需要容纳四个原始摘要字节。
    static constexpr uint16_t digest_size = 4;

    // 新实例从空数据对应的初值开始。
    Crc32() { Restart(); }

    // 复用实例前丢弃上一条数据流的累积值。
    void Restart() { crc.reset(); }

    // 按传入的字节数续算，分段边界不参与校验。
    void Update(const unsigned char *data, uint64_t len) {
      crc.process_bytes(data, len);
    }

    // 取出当前校验值并按协议字节序写入调用者缓冲区。
    void Final(unsigned char* digest) {
      /* XXX crc32 and cksfb utilities both treat the byteswapped result
       * as canonical--possibly this needs to be omitted when BigEndian? */
      // 用局部副本换序，保留计算器内部状态。
      uint32_t final = crc();
      // 大端主机可按内存原序直接输出。
      if constexpr (std::endian::native != std::endian::big) {
	final = rgw::digest::byteswap(final);
      }
      // 复制二进制值，文本编码留给上层。
      memcpy((char*) digest, &final, sizeof(final));
    }
  }; /* Crc32 */

  /* use Ceph hw-specialized crc32c (0x1EDC6F41) */
  // CRC32C 使用 Ceph 的增量实现，不能与普通 CRC32 混用。
  class Crc32c {
  private:
    // 暂存尚未执行末尾异或的分段结果。
    uint32_t crc;

  public:
    // CRC32C 与 CRC32 的结果同为四字节。
    static constexpr uint16_t digest_size = 4;
    // 首段从三十二位全一开始。
    static constexpr uint32_t initial_value = 0xffffffff;

    // 构造时建立首段所需的种子。
    Crc32c() { Restart(); }

    // 清除上次收尾对成员值的修改。
    void Restart() { crc = initial_value; }

    // 每段使用上一段返回的状态作为初值。
    void Update(const unsigned char *data, uint64_t len) {
      crc = ceph_crc32c(crc, data, len);
    }

    // 收尾会原地改变状态，下一条数据流应先重置。
    void Final(unsigned char* digest) {
      // 仅在全部分段处理完后对结果取反一次。
      crc = crc ^ 0xffffffff;
      // 非大端主机在复制前将结果换序。
      if constexpr (std::endian::native != std::endian::big) {
	crc = rgw::digest::byteswap(crc);
      }
      // 调用者接收四字节的大端校验值。
      memcpy((char*) digest, &crc, sizeof(crc));
    }
  }; /* Crc32c */

  // NVMe 校验和由 SPDK 实现，上层沿用同一增量接口。
  class Crc64Nvme {
  private:
    // 保留上一段返回的六十四位校验值。
    uint64_t crc;

  public:
    // 输出长度为八字节，调用者据此分配摘要空间。
    static constexpr uint16_t digest_size = 8;
    // SPDK 接口的首段续算值为零。
    static constexpr uint64_t initial_value = 0ULL;

    // 新实例从零种子开始。
    Crc64Nvme() { Restart(); }

    // 丢弃上一轮已经换序的结果。
    void Restart() { crc = initial_value; }

    // 按字节传入当前分段，第三个参数承接前段的返回值。
    void Update(const unsigned char *data, uint64_t len) {
      crc = spdk_crc64_nvme(data, len, crc);
    }

    // 最终值按大端字节序写出，无需再做 CRC32C 的末尾异或。
    void Final(unsigned char* digest) {
      /* due to AWS (and other) convention, the at-rest
       * digest is byteswapped (on LE?); */
      /* XXX is this really endian specific? don't want
       * break ARM */
      // 非大端主机原地换序，后续不能直接用此值续算。
      if constexpr (std::endian::native != std::endian::big) {
	crc = rgw::digest::byteswap(crc);
      }
      // 复制全部八个字节，保留前导零。
      memcpy((char*) digest, &crc, sizeof(crc));
    }
  }; /* Crc64Nvme */

}} /* namespace */
