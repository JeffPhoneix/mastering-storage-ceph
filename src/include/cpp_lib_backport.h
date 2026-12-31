#pragma once

#include <cstring>
#include <type_traits>

namespace std {

// 标准库缺少 bit_cast 时补齐等宽、可平凡复制类型之间的位模式转换。
// 浮点编码先保留原始位模式再处理字节序，内建转换不可用时用内存复制并要求目标可平凡构造。
#ifndef __cpp_lib_bit_cast
#define __cpp_lib_bit_cast 201806L

/// Create a value of type `To` from the bits of `from`.
template<typename To, typename From>
requires (sizeof(To) == sizeof(From)) &&
         std::is_trivially_copyable_v<From> &&
         std::is_trivially_copyable_v<To>
[[nodiscard]] constexpr To
bit_cast(const From& from) noexcept {
#if __has_builtin(__builtin_bit_cast)
  return __builtin_bit_cast(To, from);
#else
  static_assert(std::is_trivially_constructible_v<To>);
  To to;
  std::memcpy(&to, &from, sizeof(To));
  return to;
#endif
}

#endif // __cpp_lib_bit_cast

} // namespace std
