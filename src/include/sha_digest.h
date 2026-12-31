// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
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
#ifndef CEPH_SHA_DIGEST_H
#define CEPH_SHA_DIGEST_H

#include <array>
#include <cstdint>
#include <cstring> // for memcmp(), memcpy()
#include <list>
#include <ostream>
#include <string>

#include <fmt/core.h> // for FMT_VERSION
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "common/Formatter.h"
#include "include/encoding.h"

// 按字节数区分摘要类型，调用方负责计算摘要并填入结果。
template <uint8_t S>
struct sha_digest_t {
  // 对外公布二进制长度，供调用方传递含零字节的摘要。
  constexpr static uint32_t SIZE = S;
  // TODO: we might consider std::array in the future. Avoiding it for now
  // as sha_digest_t is a part of our public API.
  // 对象内嵌完整字节序列，默认全零，首尾都可包含零。
  unsigned char v[S] = {0};

  // RGW 构造待签名字符串时需要保持原字节顺序的小写十六进制文本。
  std::string to_str() const {
    // 每个字节占两位，末尾另留一个字符串终止符。
    char str[S * 2 + 1] = {0};
    str[0] = '\0';
    // 逐字节补足两位，下一轮从上一轮的终止符处继续写。
    for (size_t i = 0; i < S; i++) {
      ::sprintf(&str[i * 2], "%02x", static_cast<int>(v[i]));
    }
    // 返回独立字符串，局部字符数组随函数退出失效。
    return std::string(str);
  }
  // 源地址须至少可读 SIZE 字节，复制后无需保留源缓冲区。
  sha_digest_t(const unsigned char *_v) { memcpy(v, _v, SIZE); };
  // 沿用成员的全零初值，供摘要计算接口直接写入。
  sha_digest_t() {}

  // 按固定长度比较，嵌入的零不会截断比较范围。
  bool operator==(const sha_digest_t& r) const {
    return ::memcmp(v, r.v, SIZE) == 0;
  }
  // 任一字节不同就判为不等。
  bool operator!=(const sha_digest_t& r) const {
    return ::memcmp(v, r.v, SIZE) != 0;
  }

  // 向缓冲链追加固定长度的二进制摘要，长度由双方约定的类型决定。
  void encode(ceph::buffer::list &bl) const {
    // copy to avoid reinterpret_cast, is_pod and other nasty things
    using ceph::encode;
    std::array<unsigned char, SIZE> tmparr;
    // 复制到同长度的标准数组，沿用数组编码且不改变公开字段类型。
    memcpy(tmparr.data(), v, SIZE);
    encode(tmparr, bl);
  }
  // 从当前位置读取约定数量的字节，调用方须选对摘要类型。
  void decode(ceph::buffer::list::const_iterator &bl) {
    using ceph::decode;
    std::array<unsigned char, SIZE> tmparr;
    // 先解到临时数组，输入不足抛异常时原摘要仍保持不变。
    decode(tmparr, bl);
    // 整段读取成功后才覆盖对象内的字节。
    memcpy(v, tmparr.data(), SIZE);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_string("sha1", to_str());
  }
  static std::list<sha_digest_t> generate_test_instances() {
    std::list<sha_digest_t> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().v[0] = 1;
    ls.emplace_back();
    ls.back().v[0] = 2;
    return ls;
  }
};

// 流输出复用十六进制表示，避免将摘要字节当字符写出。
template<uint8_t S>
inline std::ostream &operator<<(std::ostream &out, const sha_digest_t<S> &b) {
  std::string str = b.to_str();
  return out << str;
}

#if FMT_VERSION >= 90000
template <uint8_t S> struct fmt::formatter<sha_digest_t<S>> : fmt::ostream_formatter {};
#endif

// SHA-1 占二十字节，下方宏把成员编解码接入通用接口。
using sha1_digest_t = sha_digest_t<20>;
WRITE_CLASS_ENCODER(sha1_digest_t)

// SHA-256 的三十二字节结果展开为六十四个十六进制字符。
using sha256_digest_t = sha_digest_t<32>;
WRITE_CLASS_ENCODER(sha256_digest_t)

// SHA-512 占六十四字节，此处只声明类型别名。
using sha512_digest_t = sha_digest_t<64>;

// MD5 复用十六字节容器和相同的数组编码。
using md5_digest_t = sha_digest_t<16>;
WRITE_CLASS_ENCODER(md5_digest_t)

#endif
