// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

/// tells code that must also build on older trees that hashed keys exist
#define HAVE_CONF_CKEY 1

namespace crimson::common {

/**
 * conf_key_t
 *
 * A configuration option's name together with a hash of that name, computed
 * at compile time:
 *
 *   get_conf<bool>("osd_skip_data_digest"_ckey)
 *
 * ConfigProxy keeps the effective values of the options that were read this
 * way in a per-shard table indexed by the hash, so that reading one neither
 * searches the schema by name nor copies an Option::value_t.
 *
 * The name is carried along for the first read of an option (which goes
 * through the by-name path), and to detect two names having the same hash.
 * It must outlive the ConfigProxy; a string literal does.
 */
// 把编译期散列和原名一起交给分片缓存，首次读取仍需按名字查值。
struct conf_key_t {
  // 完整的六十四位散列用于探测，低位决定起始槽。
  uint64_t hash;
  // 名称视图不拥有字符，缓存存续期间须保持有效。
  std::string_view name;
};

/// 64-bit FNV-1a. Only ever run at compile time on option names, so its
/// speed is of no interest.
// 对选项名逐字节计算与运行时槽位查找配套的散列。
constexpr uint64_t conf_name_hash(std::string_view name) noexcept
{
  // 从固定初值开始，空名称直接得到此值。
  uint64_t h = 0xcbf29ce484222325ull;
  // 把字符当作无符号字节混入，乘法按六十四位无符号整数回绕。
  for (const unsigned char c : name) {
    h ^= c;
    h *= 0x100000001b3ull;
  }
  return h;
}

inline namespace literals {

// 在编译期构造键，名称视图和散列都使用不含末尾终止符的长度。
consteval conf_key_t operator""_ckey(const char* s, std::size_t len)
{
  return conf_key_t{conf_name_hash(std::string_view{s, len}),
                    std::string_view{s, len}};
}

} // inline namespace literals
} // namespace crimson::common

namespace crimson {
// so that "name"_ckey is usable anywhere under crimson::
using crimson::common::literals::operator""_ckey;
}
