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
#include "BLAKE3/c/blake3.h"

namespace rgw { namespace digest {

// 为网关校验和接口提供可分段输入的 BLAKE3 摘要实现。
class Blake3 {
  private:
    // 每个实例独立累积自上次初始化以来的数据。
    blake3_hasher h;

  public:
    // 输出大小以字节计，供上层预留固定长度的摘要空间。
    static constexpr uint16_t digest_size = BLAKE3_OUT_LEN /* 32 bytes */;

    // 新实例可直接接收第一块数据。
    Blake3() { Restart(); }

    // 复用实例计算下一份数据前须显式重置累计状态。
    void Restart() { blake3_hasher_init(&h); }

    // 按调用顺序追加指定字节数，分块边界不写入摘要输入。
    void Update(const unsigned char *data, uint64_t len) {
	blake3_hasher_update(&h, data, len);
    }

    // 将当前摘要写入调用方提供的缓冲区，此处不重置状态。
    void Final(unsigned char* digest) {
	// 固定输出完整摘要，调用方须提供至少三十二字节。
	blake3_hasher_finalize(&h, digest, digest_size);
    }
}; /* Blake3 */

}} /* namespace */
