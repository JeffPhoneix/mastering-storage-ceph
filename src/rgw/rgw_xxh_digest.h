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

#include <stdint.h>
#include <stdio.h>
#include "rgw_crc_digest.h"

#define XXH_INLINE_ALL 1 /* required for streaming variants */
#include "xxhash.h"

namespace rgw { namespace digest {

  // 用统一摘要接口封装 XXH3 的六十四位流式计算。
  class XXHash3 {
  private:
    // 每个摘要实例独立保留跨数据段的累积状态。
    XXH3_state_t s;

  public:
    // 调用方须预留八字节二进制输出。
    static constexpr uint16_t digest_size = 8;

    // 首次重置前先初始化库要求的状态字段。
    XXHash3() {
      XXH3_INITSTATE(&s);
      // 使空输入也有确定的起始状态。
      Restart();
    }

    // 开始下一份输入时丢弃前一轮累积值。
    void Restart() { XXH3_64bits_reset(&s); }

    // 按给定字节数把当前段接到先前输入之后。
    void Update(const unsigned char *data, uint64_t len) {
      XXH3_64bits_update(&s, data, len);
    }

    // 提取当前摘要，不在此处开始新一轮。
    void Final(unsigned char* digest) {
      XXH64_hash_t final = XXH3_64bits_digest(&s);
      // 非大端主机写出前先转换整数的字节序。
      if constexpr (std::endian::native != std::endian::big) {
	final = rgw::digest::byteswap(final);
      }
      // 逐字节复制，输出地址无需按整数对齐。
      memcpy((char*) digest, &final, sizeof(final));
    }
  }; /* XXHash3 */

  // 传统 XXH64 与 XXH3 输出等长，使用不同的状态和算法。
  class XXHash64 {
  private:
    // 保存零种子计算过程中尚未收尾的数据。
    XXH64_state_t s;

  public:
    // 输出宽度按字节给出，供通用摘要封装分配空间。
    static constexpr uint16_t digest_size = 8;

    // 构造即建立第一轮的零种子状态。
    XXHash64() {
      Restart();
    }

    // 每轮固定使用种子零，分段方式不改变种子。
    void Restart() { XXH64_reset(&s, 0); }

    // 将本段的字节数传给增量接口。
    void Update(const unsigned char *data, uint64_t len) {
      XXH64_update(&s, data, len);
    }

    // 把累积的六十四位值导出为大端字节串。
    void Final(unsigned char* digest) {
      XXH64_hash_t final = XXH64_digest(&s);
      // 大端主机可直接沿用整数内存布局。
      if constexpr (std::endian::native != std::endian::big) {
	final = rgw::digest::byteswap(final);
      }
      // 写出原始八字节，编码交给摘要消费者。
      memcpy((char*) digest, &final, sizeof(final));
    }
  }; /* XXHash64 */

  // 用 XXH3 的一百二十八位接口生成双字摘要。
  class XXHash128 {
  private:
    // 高低两半由同一份流式状态计算。
    XXH3_state_t s;

  public:
    // 两个六十四位字合计占十六字节。
    static constexpr uint16_t digest_size = 16;

    // 初次使用先初始化状态，再选择一百二十八位模式。
    XXHash128() {
      XXH3_INITSTATE(&s);
      Restart();
    }

    // 复用实例时清除上一份输入的累积状态。
    void Restart() { XXH3_128bits_reset(&s); }

    // 分段更新必须与重置时选择的摘要宽度一致。
    void Update(const unsigned char *data, uint64_t len) {
      XXH3_128bits_update(&s, data, len);
    }

    // 先确定每半的字节序，再显式安排高低字顺序。
    void Final(unsigned char* digest) {
      XXH128_hash_t final = XXH3_128bits_digest(&s);
      // 在非大端主机上分别交换两个字内的字节。
      if constexpr (std::endian::native != std::endian::big) {
	final.low64 = rgw::digest::byteswap(final.low64);
	final.high64 = rgw::digest::byteswap(final.high64);
      }
      // 高位字从输出起点开始，低位字紧随其后。
      memcpy((char*) digest, &final.high64, sizeof(final.high64));
      memcpy((char*) digest + sizeof(final.high64), &final.low64, sizeof(final.low64));
    }
  }; /* XXHash128 */
}} /* namespace */
