///////////////////////// ankerl::unordered_dense::{map, set} /////////////////////////

// A fast & densely stored hashmap and hashset based on robin-hood backward shift deletion.
// Version 3.1.0
// https://github.com/martinus/unordered_dense
//
// Licensed under the MIT License <http://opensource.org/licenses/MIT>.
// SPDX-License-Identifier: MIT
// Copyright (c) 2022-2023 Martin Leitner-Ankerl <martin.ankerl@gmail.com>
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

#ifndef ANKERL_UNORDERED_DENSE_H
#define ANKERL_UNORDERED_DENSE_H

// see https://semver.org/spec/v2.0.0.html
#define ANKERL_UNORDERED_DENSE_VERSION_MAJOR 3 // NOLINT(cppcoreguidelines-macro-usage) incompatible API changes
#define ANKERL_UNORDERED_DENSE_VERSION_MINOR 1 // NOLINT(cppcoreguidelines-macro-usage) backwards compatible functionality
#define ANKERL_UNORDERED_DENSE_VERSION_PATCH 0 // NOLINT(cppcoreguidelines-macro-usage) backwards compatible bug fixes

// API versioning with inline namespace, see https://www.foonathan.net/2018/11/inline-namespaces/
#define ANKERL_UNORDERED_DENSE_VERSION_CONCAT1(major, minor, patch) v##major##_##minor##_##patch
#define ANKERL_UNORDERED_DENSE_VERSION_CONCAT(major, minor, patch) ANKERL_UNORDERED_DENSE_VERSION_CONCAT1(major, minor, patch)
#define ANKERL_UNORDERED_DENSE_NAMESPACE   \
    ANKERL_UNORDERED_DENSE_VERSION_CONCAT( \
        ANKERL_UNORDERED_DENSE_VERSION_MAJOR, ANKERL_UNORDERED_DENSE_VERSION_MINOR, ANKERL_UNORDERED_DENSE_VERSION_PATCH)

#if defined(_MSVC_LANG)
#    define ANKERL_UNORDERED_DENSE_CPP_VERSION _MSVC_LANG
#else
#    define ANKERL_UNORDERED_DENSE_CPP_VERSION __cplusplus
#endif

#if defined(__GNUC__)
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#    define ANKERL_UNORDERED_DENSE_PACK(decl) decl __attribute__((__packed__))
#elif defined(_MSC_VER)
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#    define ANKERL_UNORDERED_DENSE_PACK(decl) __pragma(pack(push, 1)) decl __pragma(pack(pop))
#endif

// exceptions
#if defined(__cpp_exceptions) || defined(__EXCEPTIONS) || defined(_CPPUNWIND)
#    define ANKERL_UNORDERED_DENSE_HAS_EXCEPTIONS() 1
#else
#    define ANKERL_UNORDERED_DENSE_HAS_EXCEPTIONS() 0
#endif
#ifdef _MSC_VER
#    define ANKERL_UNORDERED_DENSE_NOINLINE __declspec(noinline)
#else
#    define ANKERL_UNORDERED_DENSE_NOINLINE __attribute__((noinline))
#endif

#if ANKERL_UNORDERED_DENSE_CPP_VERSION < 201703L
#    error ankerl::unordered_dense requires C++17 or higher
#else
#    include <array>            // for array
#    include <cstdint>          // for uint64_t, uint32_t, uint8_t, UINT64_C
#    include <cstring>          // for size_t, memcpy, memset
#    include <functional>       // for equal_to, hash
#    include <initializer_list> // for initializer_list
#    include <iterator>         // for pair, distance
#    include <limits>           // for numeric_limits
#    include <memory>           // for allocator, allocator_traits, shared_ptr
#    include <stdexcept>        // for out_of_range
#    include <string>           // for basic_string
#    include <string_view>      // for basic_string_view, hash
#    include <tuple>            // for forward_as_tuple
#    include <type_traits>      // for enable_if_t, declval, conditional_t, ena...
#    include <utility>          // for forward, exchange, pair, as_const, piece...
#    include <vector>           // for vector
#    if ANKERL_UNORDERED_DENSE_HAS_EXCEPTIONS() == 0
#        include <cstdlib> // for abort
#    endif

#    define ANKERL_UNORDERED_DENSE_PMR 0 // NOLINT(cppcoreguidelines-macro-usage)
#    if defined(__has_include)
#        if __has_include(<memory_resource>)
#            undef ANKERL_UNORDERED_DENSE_PMR
#            define ANKERL_UNORDERED_DENSE_PMR 1 // NOLINT(cppcoreguidelines-macro-usage)
#            define ANKERL_UNORDERED_DENSE_PMR_ALLOCATOR \
                std::pmr::polymorphic_allocator // NOLINT(cppcoreguidelines-macro-usage)
#            include <memory_resource>          // for polymorphic_allocator
#        elif __has_include(<experimental/memory_resource>)
#            undef ANKERL_UNORDERED_DENSE_PMR
#            define ANKERL_UNORDERED_DENSE_PMR 1 // NOLINT(cppcoreguidelines-macro-usage)
#            define ANKERL_UNORDERED_DENSE_PMR_ALLOCATOR \
                std::experimental::pmr::polymorphic_allocator // NOLINT(cppcoreguidelines-macro-usage)
#            include <experimental/memory_resource>           // for polymorphic_allocator
#        endif
#    endif

#    if defined(_MSC_VER) && defined(_M_X64)
#        include <intrin.h>
#        pragma intrinsic(_umul128)
#    endif

#    if defined(__GNUC__) || defined(__INTEL_COMPILER) || defined(__clang__)
#        define ANKERL_UNORDERED_DENSE_LIKELY(x) __builtin_expect(x, 1)   // NOLINT(cppcoreguidelines-macro-usage)
#        define ANKERL_UNORDERED_DENSE_UNLIKELY(x) __builtin_expect(x, 0) // NOLINT(cppcoreguidelines-macro-usage)
#    else
#        define ANKERL_UNORDERED_DENSE_LIKELY(x) (x)   // NOLINT(cppcoreguidelines-macro-usage)
#        define ANKERL_UNORDERED_DENSE_UNLIKELY(x) (x) // NOLINT(cppcoreguidelines-macro-usage)
#    endif

// POSIX 的 Inotify 用两张进程内表维护监听关系，桶列表条目另由 BucketCache 写入 LMDB。
namespace ankerl::unordered_dense {
inline namespace ANKERL_UNORDERED_DENSE_NAMESPACE {

namespace detail {

// at 缺键、扩容到顶和替换时元素过多都走不返回的错误路径，禁用异常时直接终止进程。
#    if ANKERL_UNORDERED_DENSE_HAS_EXCEPTIONS()

// make sure this is not inlined as it is slow and dramatically enlarges code, thus making other
// inlinings more difficult. Throws are also generally the slow path.
[[noreturn]] inline ANKERL_UNORDERED_DENSE_NOINLINE void on_error_key_not_found() {
    throw std::out_of_range("ankerl::unordered_dense::map::at(): key not found");
}
[[noreturn]] inline ANKERL_UNORDERED_DENSE_NOINLINE void on_error_bucket_overflow() {
    throw std::overflow_error("ankerl::unordered_dense: reached max bucket size, cannot increase size");
}
[[noreturn]] inline ANKERL_UNORDERED_DENSE_NOINLINE void on_error_too_many_elements() {
    throw std::out_of_range("ankerl::unordered_dense::map::replace(): too many elements");
}

#    else

[[noreturn]] inline void on_error_key_not_found() {
    abort();
}
[[noreturn]] inline void on_error_bucket_overflow() {
    abort();
}
[[noreturn]] inline void on_error_too_many_elements() {
    abort();
}

#    endif

} // namespace detail

// hash ///////////////////////////////////////////////////////////////////////

// This is a stripped-down implementation of wyhash: https://github.com/wangyi-fudan/wyhash
// No big-endian support (because different values on different machines don't matter),
// hardcodes seed and the secret, reformattes the code, and clang-tidy fixes.
namespace detail::wyhash {

// 将无符号乘积的低、高各 64 位分别写回 a 和 b，分拆计算时两次低位加法的进位都计入高半部。
static inline void mum(uint64_t* a, uint64_t* b) {
#    if defined(__SIZEOF_INT128__)
    __uint128_t r = *a;
    r *= *b;
    *a = static_cast<uint64_t>(r);
    *b = static_cast<uint64_t>(r >> 64U);
#    elif defined(_MSC_VER) && defined(_M_X64)
    *a = _umul128(*a, *b, b);
#    else
    uint64_t ha = *a >> 32U;
    uint64_t hb = *b >> 32U;
    uint64_t la = static_cast<uint32_t>(*a);
    uint64_t lb = static_cast<uint32_t>(*b);
    uint64_t hi{};
    uint64_t lo{};
    uint64_t rh = ha * hb;
    uint64_t rm0 = ha * lb;
    uint64_t rm1 = hb * la;
    uint64_t rl = la * lb;
    uint64_t t = rl + (rm0 << 32U);
    auto c = static_cast<uint64_t>(t < rl);
    lo = t + (rm1 << 32U);
    c += static_cast<uint64_t>(lo < t);
    hi = rh + (rm0 >> 32U) + (rm1 >> 32U) + c;
    *a = lo;
    *b = hi;
#    endif
}

// multiply and xor mix function, aka MUM
// 将乘积两半异或，让高位也参与生成后续用作指纹的低位。
[[nodiscard]] static inline auto mix(uint64_t a, uint64_t b) -> uint64_t {
    mum(&a, &b);
    return a ^ b;
}

// read functions. WARNING: we don't care about endianness, so results are different on big endian!
// 用字节复制读取可能未对齐的八字节片段，结果只需在本机查表时一致。
[[nodiscard]] static inline auto r8(const uint8_t* p) -> uint64_t {
    uint64_t v{};
    std::memcpy(&v, p, 8U);
    return v;
}

// 先取四字节再零扩展，使短键片段可以直接左移到高半部。
[[nodiscard]] static inline auto r4(const uint8_t* p) -> uint64_t {
    uint32_t v{};
    std::memcpy(&v, p, 4);
    return v;
}

// reads 1, 2, or 3 bytes
// 仅在长度为一至三字节时取首、中、尾，单字节键会重复取同一个位置。
[[nodiscard]] static inline auto r3(const uint8_t* p, size_t k) -> uint64_t {
    return (static_cast<uint64_t>(p[0]) << 16U) | (static_cast<uint64_t>(p[k >> 1U]) << 8U) | p[k - 1];
}

// 按字节长度散列目录名等变长键，调用者无需提供结尾空字符。
[[maybe_unused]] [[nodiscard]] static inline auto hash(void const* key, size_t len) -> uint64_t {
    // 固定常量分别参与初始状态、分块混合和最后折叠。
    static constexpr auto secret = std::array{UINT64_C(0xa0761d6478bd642f),
                                              UINT64_C(0xe7037ed1a0b428db),
                                              UINT64_C(0x8ebc6af09c88c6e3),
                                              UINT64_C(0x589965cc75374cc3)};

    // 用字节指针推进读位置，保留原始长度供最后一步混入。
    auto const* p = static_cast<uint8_t const*>(key);
    uint64_t seed = secret[0];
    uint64_t a{};
    uint64_t b{};
    // 最多十六字节时直接拼出两个输入字，省去分块循环。
    if (ANKERL_UNORDERED_DENSE_LIKELY(len <= 16)) {
        // 至少四字节才可整段读取，随长度选择偏移，允许首尾片段重叠。
        if (ANKERL_UNORDERED_DENSE_LIKELY(len >= 4)) {
            a = (r4(p) << 32U) | r4(p + ((len >> 3U) << 2U));
            b = (r4(p + len - 4) << 32U) | r4(p + len - 4 - ((len >> 3U) << 2U));
        // 剩余一至三字节只填第一个输入字，避免越过键的边界。
        } else if (ANKERL_UNORDERED_DENSE_LIKELY(len > 0)) {
            a = r3(p, len);
            b = 0;
        } else {
            // 空键不解引用指针，两个输入字都取零。
            a = 0;
            b = 0;
        }
    } else {
        // 用 i 记录未消费的字节数，p 加 i 始终指向原输入末尾。
        size_t i = len;
        // 超过四十八字节时并行维护三条混合链，每条每轮接收十六字节。
        if (ANKERL_UNORDERED_DENSE_UNLIKELY(i > 48)) {
            uint64_t see1 = seed;
            uint64_t see2 = seed;
            do {
                seed = mix(r8(p) ^ secret[1], r8(p + 8) ^ seed);
                see1 = mix(r8(p + 16) ^ secret[2], r8(p + 24) ^ see1);
                see2 = mix(r8(p + 32) ^ secret[3], r8(p + 40) ^ see2);
                // 三组读取完成后一起移动起点并扣减余量。
                p += 48;
                i -= 48;
            } while (ANKERL_UNORDERED_DENSE_LIKELY(i > 48));
            // 将三条链合并，后续不足一轮的部分沿用同一个状态。
            seed ^= see1 ^ see2;
        }
        // 每轮再消耗十六字节，恰好剩十六字节时留给结尾处理。
        while (ANKERL_UNORDERED_DENSE_UNLIKELY(i > 16)) {
            seed = mix(r8(p) ^ secret[1], r8(p + 8) ^ seed);
            i -= 16;
            p += 16;
        }
        // 固定从原输入末尾倒取十六字节，余量不足时会重读上一块的末段。
        a = r8(p + i - 16);
        b = r8(p + i - 8);
    }

    // 最后混入原始字节数，使不同长度但采样字相同的键也能参与区分。
    return mix(secret[1] ^ len, mix(a ^ secret[1], b ^ seed));
}

// 整数键直接与固定奇数相乘并折叠，监听描述符走这条路径。
[[nodiscard]] static inline auto hash(uint64_t x) -> uint64_t {
    return detail::wyhash::mix(x, UINT64_C(0x9E3779B97F4A7C15));
}

} // namespace detail::wyhash

// 未专门适配的键沿用标准库散列及其异常约定，表内还会检查是否需要再次混合。
template <typename T, typename Enable = void>
struct hash {
    auto operator()(T const& obj) const noexcept(noexcept(std::declval<std::hash<T>>().operator()(std::declval<T const&>())))
        -> uint64_t {
        return std::hash<T>{}(obj);
    }
};

// 字符串按字符宽度换算字节数，目录名中每个有效字节都参与散列。
template <typename CharT>
struct hash<std::basic_string<CharT>> {
    // 此标记告诉表实现可直接利用散列结果的高位选槽。
    using is_avalanching = void;
    auto operator()(std::basic_string<CharT> const& str) const noexcept -> uint64_t {
        return detail::wyhash::hash(str.data(), sizeof(CharT) * str.size());
    }
};

// 视图与同内容字符串使用相同字节范围，不要求拥有底层存储。
template <typename CharT>
struct hash<std::basic_string_view<CharT>> {
    using is_avalanching = void;
    auto operator()(std::basic_string_view<CharT> const& sv) const noexcept -> uint64_t {
        return detail::wyhash::hash(sv.data(), sizeof(CharT) * sv.size());
    }
};

// 裸指针以地址为键，散列时无需读取所指对象。
template <class T>
struct hash<T*> {
    using is_avalanching = void;
    auto operator()(T* ptr) const noexcept -> uint64_t {
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        return detail::wyhash::hash(reinterpret_cast<uintptr_t>(ptr));
    }
};

// 独占指针只借用所存地址计算散列，所有权留在调用者手中。
template <class T>
struct hash<std::unique_ptr<T>> {
    using is_avalanching = void;
    auto operator()(std::unique_ptr<T> const& ptr) const noexcept -> uint64_t {
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        return detail::wyhash::hash(reinterpret_cast<uintptr_t>(ptr.get()));
    }
};

// 共享指针按 get 返回的地址散列，引用计数不影响选槽。
template <class T>
struct hash<std::shared_ptr<T>> {
    using is_avalanching = void;
    auto operator()(std::shared_ptr<T> const& ptr) const noexcept -> uint64_t {
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        return detail::wyhash::hash(reinterpret_cast<uintptr_t>(ptr.get()));
    }
};

// 枚举先还原为底层整数，使不同宽度的枚举共用整数混合函数。
template <typename Enum>
struct hash<Enum, typename std::enable_if<std::is_enum<Enum>::value>::type> {
    using is_avalanching = void;
    auto operator()(Enum e) const noexcept -> uint64_t {
        using underlying = typename std::underlying_type_t<Enum>;
        return detail::wyhash::hash(static_cast<underlying>(e));
    }
};

// 下列整数特化统一转成无符号六十四位数，并标明结果已充分混合。
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#    define ANKERL_UNORDERED_DENSE_HASH_STATICCAST(T)                    \
        template <>                                                      \
        struct hash<T> {                                                 \
            using is_avalanching = void;                                 \
            auto operator()(T const& obj) const noexcept -> uint64_t {   \
                return detail::wyhash::hash(static_cast<uint64_t>(obj)); \
            }                                                            \
        }

#    if defined(__GNUC__) && !defined(__clang__)
#        pragma GCC diagnostic push
#        pragma GCC diagnostic ignored "-Wuseless-cast"
#    endif
// see https://en.cppreference.com/w/cpp/utility/hash
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(bool);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(char);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(signed char);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(unsigned char);
#    if ANKERL_UNORDERED_DENSE_CPP_VERSION >= 202002L
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(char8_t);
#    endif
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(char16_t);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(char32_t);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(wchar_t);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(short);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(unsigned short);
// 监听表以 int 类型的 wd 为键，连续编号也会先混合再取高位定位。
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(int);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(unsigned int);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(long);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(long long);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(unsigned long);
ANKERL_UNORDERED_DENSE_HASH_STATICCAST(unsigned long long);

#    if defined(__GNUC__) && !defined(__clang__)
#        pragma GCC diagnostic pop
#    endif

// bucket_type //////////////////////////////////////////////////////////

namespace bucket_type {

// 标准槽只保存探测信息和值下标，实际键值对紧密存放在另一个容器。
struct standard {
    // 每前进一槽只增加高位距离，低八位始终保留原指纹。
    static constexpr uint32_t dist_inc = 1U << 8U;             // skip 1 byte fingerprint
    static constexpr uint32_t fingerprint_mask = dist_inc - 1; // mask for 1 byte of fingerprint

    // 距离从一开始编码，所以即使指纹为零也能用全零标记空槽。
    uint32_t m_dist_and_fingerprint; // upper 3 byte: distance to original bucket. lower byte: fingerprint from hash
    // 这里记录值容器下标，删除时若用末项补位就要同步修正它。
    uint32_t m_value_idx;            // index into the m_values vector.
};

// 大表沿用同一距离和指纹编码，把值下标放宽到 size_t，并压紧两个字段间的布局。
ANKERL_UNORDERED_DENSE_PACK(struct big {
    static constexpr uint32_t dist_inc = 1U << 8U;             // skip 1 byte fingerprint
    static constexpr uint32_t fingerprint_mask = dist_inc - 1; // mask for 1 byte of fingerprint

    uint32_t m_dist_and_fingerprint; // upper 3 byte: distance to original bucket. lower byte: fingerprint from hash
    size_t m_value_idx;              // index into the m_values vector.
});

} // namespace bucket_type

namespace detail {

// 探测表达式不成立时用占位类型承接结果，让调用者仍能读取真假标记。
struct nonesuch {};

// 默认分支保留备用类型，避免直接引用不存在的成员。
template <class Default, class AlwaysVoid, template <class...> class Op, class... Args>
struct detector {
    using value_t = std::false_type;
    using type = Default;
};

// 只有目标类型表达式可形成时才选中特化，同时暴露探测到的类型。
template <class Default, template <class...> class Op, class... Args>
struct detector<Default, std::void_t<Op<Args...>>, Op, Args...> {
    using value_t = std::true_type;
    using type = Op<Args...>;
};

// 将探测结果封装为类型特征供模板选择。
template <template <class...> class Op, class... Args>
using is_detected = typename detail::detector<detail::nonesuch, void, Op, Args...>::value_t;

// 编译期分支直接读取布尔值，无需构造待检测类型。
template <template <class...> class Op, class... Args>
constexpr bool is_detected_v = is_detected<Op, Args...>::value;

// 检查散列器是否声明其结果已经充分混合。
template <typename T>
using detect_avalanching = typename T::is_avalanching;

// 透明标记允许调用者用不同于存储键的类型查询。
template <typename T>
using detect_is_transparent = typename T::is_transparent;

// 用迭代器成员区分自带容器和只提供分配器的参数。
template <typename T>
using detect_iterator = typename T::iterator;

// 只检查按元素数预留空间的调用是否合法，不实际分配。
template <typename T>
using detect_reserve = decltype(std::declval<T&>().reserve(size_t{}));

// enable_if helpers

// 映射值类型为 void 时只存键，并关闭依赖映射值的接口。
template <typename Mapped>
constexpr bool is_map_v = !std::is_void_v<Mapped>;

// 只有散列和相等比较都支持异构键时才开放透明重载。
// clang-format off
template <typename Hash, typename KeyEqual>
constexpr bool is_transparent_v = is_detected_v<detect_is_transparent, Hash>&& is_detected_v<detect_is_transparent, KeyEqual>;
// clang-format on

// 排除能转成迭代器的实参，避免把位置提示当成查询键。
template <typename From, typename To1, typename To2>
constexpr bool is_neither_convertible_v = !std::is_convertible_v<From, To1> && !std::is_convertible_v<From, To2>;

// 让预留容量的实现能跳过不支持 reserve 的值容器。
template <typename T>
constexpr bool has_reserve = is_detected_v<detect_reserve, T>;

// base type for map has mapped_type
// 只有映射需要向外公开键所关联的值类型。
template <class T>
struct base_table_type_map {
    using mapped_type = T;
};

// base type for set doesn't have mapped_type
// 集合借助空基类省去映射值接口。
struct base_table_type_set {};

// This is it, the table. Doubles as map and set, and uses `void` for T when its used as a set.
// 表内不加锁，Inotify 用同一把 map_mutex 保护两张表的登记、查找和撤销。
template <class Key,
          class T, // when void, treat it as a set.
          class Hash,
          class KeyEqual,
          class AllocatorOrContainer,
          class Bucket>
class table : public std::conditional_t<is_map_v<T>, base_table_type_map<T>, base_table_type_set> {
public:
    // 传入容器时直接采用，否则按映射或集合选择存放键值对或键的向量。
    using value_container_type = std::conditional_t<
        is_detected_v<detect_iterator, AllocatorOrContainer>,
        AllocatorOrContainer,
        typename std::vector<typename std::conditional_t<is_map_v<T>, std::pair<Key, T>, Key>, AllocatorOrContainer>>;

private:
    // 从值容器的分配器派生槽分配器，使两块存储可使用同一内存资源。
    using bucket_alloc =
        typename std::allocator_traits<typename value_container_type::allocator_type>::template rebind_alloc<Bucket>;
    using bucket_alloc_traits = std::allocator_traits<bucket_alloc>;

    // 初始右移六十一位，取最高三位可寻址八个槽。
    static constexpr uint8_t initial_shifts = 64 - 3; // 2^(64-m_shift) number of buckets
    // 默认按八成占用率计算扩容门槛，给冲突探测留出空槽。
    static constexpr float default_max_load_factor = 0.8F;

public:
    // 键决定散列与相等比较，迭代器解引用得到的则是完整元素。
    using key_type = Key;
    using value_type = typename value_container_type::value_type;
    // 数量和迭代器偏移沿用值容器的类型，槽号另由槽结构决定。
    using size_type = typename value_container_type::size_type;
    using difference_type = typename value_container_type::difference_type;
    // 保存调用者指定的散列和判等策略，重建索引时也必须沿用。
    using hasher = Hash;
    using key_equal = KeyEqual;
    // 对外的分配器、引用和指针都针对实际元素。
    using allocator_type = typename value_container_type::allocator_type;
    using reference = typename value_container_type::reference;
    using const_reference = typename value_container_type::const_reference;
    using pointer = typename value_container_type::pointer;
    using const_pointer = typename value_container_type::const_pointer;
    using const_iterator = typename value_container_type::const_iterator;
    // 集合只提供只读迭代器，防止原地改键后原槽无法命中。
    using iterator = std::conditional_t<is_map_v<T>, typename value_container_type::iterator, const_iterator>;
    using bucket_type = Bucket;

private:
    // 分别推导下标和探测信息的宽度，以兼容不同槽布局。
    using value_idx_type = decltype(Bucket::m_value_idx);
    using dist_and_fingerprint_type = decltype(Bucket::m_dist_and_fingerprint);

    // 槽按整块内存复制和释放，不能依赖逐个析构来回收资源。
    static_assert(std::is_trivially_destructible_v<Bucket>, "assert there's no need to call destructor / std::destroy");
    static_assert(std::is_trivially_copyable_v<Bucket>, "assert we can just memset / memcpy");

    // 迭代顺序由紧密排列的元素决定，删除中间项会改变末项位置。
    value_container_type m_values{}; // Contains all the key-value pairs in one densely stored container. No holes.
    // 独立分配的槽数组只索引元素，首次分配前指针为空。
    typename std::allocator_traits<bucket_alloc>::pointer m_buckets{};
    // 已分配的槽数包含空位，释放后归零。
    size_t m_num_buckets = 0;
    // 达到该元素数时下一次插入先扩容，初值零也触发首次分配。
    size_t m_max_bucket_capacity = 0;
    // 保存计算容量门槛时使用的比例。
    float m_max_load_factor = default_max_load_factor;
    // 同一个散列器负责插入、查找和搬移后的重新定位。
    Hash m_hash{};
    // 指纹相同仍须用此比较器确认完整键。
    KeyEqual m_equal{};
    // 右移位数越小，可用于选择起始槽的高位越多。
    uint8_t m_shifts = initial_shifts;

    // 线性探测越过末槽时绕回零号槽，使跨数组边界的冲突链保持连续。
    [[nodiscard]] auto next(value_idx_type bucket_idx) const -> value_idx_type {
        return ANKERL_UNORDERED_DENSE_UNLIKELY(bucket_idx + 1U == m_num_buckets)
                   ? 0
                   : static_cast<value_idx_type>(bucket_idx + 1U);
    }

    // Helper to access bucket through pointer types
    // 按分配器指针的差值类型定位槽，偏移单位是槽数。
    [[nodiscard]] static constexpr auto at(typename std::allocator_traits<bucket_alloc>::pointer bucket_ptr, size_t offset)
        -> Bucket& {
        return *(bucket_ptr + static_cast<typename std::allocator_traits<bucket_alloc>::difference_type>(offset));
    }

    // use the dist_inc and dist_dec functions so that uint16_t types work without warning
    // 向后探测一步时增加距离，保留用于快速筛选的指纹。
    [[nodiscard]] static constexpr auto dist_inc(dist_and_fingerprint_type x) -> dist_and_fingerprint_type {
        return static_cast<dist_and_fingerprint_type>(x + Bucket::dist_inc);
    }

    // 删除后把槽前移一步时同步减小距离，后续查找才能匹配新位置。
    [[nodiscard]] static constexpr auto dist_dec(dist_and_fingerprint_type x) -> dist_and_fingerprint_type {
        return static_cast<dist_and_fingerprint_type>(x - Bucket::dist_inc);
    }

    // The goal of mixed_hash is to always produce a high quality 64bit hash.
    // 将各类键的散列结果统一成可同时取高位和低位的六十四位数。
    template <typename K>
    [[nodiscard]] constexpr auto mixed_hash(K const& key) const -> uint64_t {
        if constexpr (is_detected_v<detect_avalanching, Hash>) {
            // we know that the hash is good because is_avalanching.
            // 已混合但不足六十四位的结果仍需扩散到高位，否则起始槽会集中在表头。
            if constexpr (sizeof(decltype(m_hash(key))) < sizeof(uint64_t)) {
                // 32bit hash and is_avalanching => multiply with a constant to avalanche bits upwards
                return m_hash(key) * UINT64_C(0x9ddfea08eb382d69);
            } else {
                // 64bit and is_avalanching => only use the hash itself.
                // 足宽且带标记时直接采用，避免对目录名或监听编号重复混合。
                return m_hash(key);
            }
        } else {
            // not is_avalanching => apply wyhash
            // 未声明混合质量时再做一次整数散列，避免原始整数的高位过于集中。
            return wyhash::hash(m_hash(key));
        }
    }

    // 起始距离编码为一并拼上散列低位，之后整字段比较会先比距离再比指纹。
    [[nodiscard]] constexpr auto dist_and_fingerprint_from_hash(uint64_t hash) const -> dist_and_fingerprint_type {
        return Bucket::dist_inc | (static_cast<dist_and_fingerprint_type>(hash) & Bucket::fingerprint_mask);
    }

    // 取散列高位得到理想槽，扩容改变移位数后必须重新定位。
    [[nodiscard]] constexpr auto bucket_idx_from_hash(uint64_t hash) const -> value_idx_type {
        return static_cast<value_idx_type>(hash >> m_shifts);
    }

    // 映射只比较键值对的第一项，集合则用整个元素作键。
    [[nodiscard]] static constexpr auto get_key(value_type const& vt) -> key_type const& {
        if constexpr (is_map_v<T>) {
            return vt.first;
        } else {
            return vt;
        }
    }

    // 跳过优先级更高的在位项，停在首个可能匹配或允许插入的位置。
    template <typename K>
    [[nodiscard]] auto next_while_less(K const& key) const -> Bucket {
        auto hash = mixed_hash(key);
        auto dist_and_fingerprint = dist_and_fingerprint_from_hash(hash);
        auto bucket_idx = bucket_idx_from_hash(hash);

        // 每跳过一个槽都要增加待查键的距离，再与下一槽比较。
        while (dist_and_fingerprint < at(m_buckets, bucket_idx).m_dist_and_fingerprint) {
            dist_and_fingerprint = dist_inc(dist_and_fingerprint);
            bucket_idx = next(bucket_idx);
        }
        // 此处借用第二个字段返回槽号，写入槽数组时才换成实际值下标。
        return {dist_and_fingerprint, bucket_idx};
    }

    // 从选定位置开始依次挤走旧槽，只移动索引记录，值容器中的顺序不变。
    void place_and_shift_up(Bucket bucket, value_idx_type place) {
        while (0 != at(m_buckets, place).m_dist_and_fingerprint) {
            // 交换后局部变量保存刚被挤出的记录，下一轮为它寻找位置。
            bucket = std::exchange(at(m_buckets, place), bucket);
            // 被挤出的记录离自己的理想槽又远了一步。
            bucket.m_dist_and_fingerprint = dist_inc(bucket.m_dist_and_fingerprint);
            place = next(place);
        }
        // 首个空槽接收最后一条记录，至此整条链都可查到。
        at(m_buckets, place) = bucket;
    }

    // 根据可用高位数计算二次幂槽数，并限制在下标可表示的规模内。
    [[nodiscard]] static constexpr auto calc_num_buckets(uint8_t shifts) -> size_t {
        return std::min(max_bucket_count(), size_t{1} << (64U - shifts));
    }

    // 从初始规模寻找能按当前负载比例容纳 s 个元素的移位数。
    [[nodiscard]] constexpr auto calc_shifts_for_size(size_t s) const -> uint8_t {
        auto shifts = initial_shifts;
        // 容量向下取整后仍不足时多取一位散列高位。
        while (shifts > 0 && static_cast<size_t>(static_cast<float>(calc_num_buckets(shifts)) * max_load_factor()) < s) {
            --shifts;
        }
        return shifts;
    }

    // assumes m_values has data, m_buckets=m_buckets_end=nullptr, m_shifts is INITIAL_SHIFTS
    // 值容器已按原顺序复制，可以直接复用源表的下标布局。
    void copy_buckets(table const& other) {
        // 空表不复制预留空间，非空表先恢复相同的寻址位数。
        if (!empty()) {
            m_shifts = other.m_shifts;
            allocate_buckets_from_shift();
            // 槽数组长度一致后按字节复制，省去逐键散列。
            std::memcpy(m_buckets, other.m_buckets, sizeof(Bucket) * bucket_count());
        }
    }

    /**
     * True when no element can be added any more without increasing the size
     */
    // 比较的是元素数和扩容门槛，尚有空槽也可能需要扩容。
    [[nodiscard]] auto is_full() const -> bool {
        return size() >= m_max_bucket_capacity;
    }

    // 在更换值容器前用当前分配器归还索引存储。
    void deallocate_buckets() {
        auto ba = bucket_alloc(m_values.get_allocator());
        // 延迟分配或已经移走的表没有槽数组可释放。
        if (nullptr != m_buckets) {
            bucket_alloc_traits::deallocate(ba, m_buckets, bucket_count());
        }
        // 清空指针和两项计数，避免后续把已释放的槽当作可用容量。
        m_buckets = nullptr;
        m_num_buckets = 0;
        m_max_bucket_capacity = 0;
    }

    // 依据当前移位数分配槽数组，调用者负责清零或复制槽内容。
    void allocate_buckets_from_shift() {
        auto ba = bucket_alloc(m_values.get_allocator());
        m_num_buckets = calc_num_buckets(m_shifts);
        m_buckets = bucket_alloc_traits::allocate(ba, m_num_buckets);
        // 槽数已到上限时不再按比例保留空位，允许使用最后一个槽。
        if (m_num_buckets == max_bucket_count()) {
            // reached the maximum, make sure we can use each bucket
            m_max_bucket_capacity = max_bucket_count();
        } else {
            // 普通规模按负载比例向下取整，得到允许存放的元素数。
            m_max_bucket_capacity = static_cast<value_idx_type>(static_cast<float>(m_num_buckets) * max_load_factor());
        }
    }

    // 只重置索引，不销毁值，因而清表和重新散列都能复用此操作。
    void clear_buckets() {
        // 尚未分配时不能对槽指针解引用。
        if (m_buckets != nullptr) {
            std::memset(&*m_buckets, 0, sizeof(Bucket) * bucket_count());
        }
    }

    // 从键已唯一的值容器重建索引，保留每个元素原来的下标。
    void clear_and_fill_buckets_from_values() {
        clear_buckets();
        // 逐个计算新布局中的理想槽和探测距离，已放入的槽也参与避让。
        for (value_idx_type value_idx = 0, end_idx = static_cast<value_idx_type>(m_values.size()); value_idx < end_idx;
             ++value_idx) {
            auto const& key = get_key(m_values[value_idx]);
            auto [dist_and_fingerprint, bucket] = next_while_less(key);

            // we know for certain that key has not yet been inserted, so no need to check it.
            // 键已去重，找到插入点后直接推移冲突链即可。
            place_and_shift_up({dist_and_fingerprint, value_idx}, bucket);
        }
    }

    // 扩容只替换槽数组，值容器仍是重建索引的依据。
    void increase_size() {
        // 已用尽最大容量时先报告溢出，保留当前索引。
        if (ANKERL_UNORDERED_DENSE_UNLIKELY(m_max_bucket_capacity == max_bucket_count())) {
            on_error_bucket_overflow();
        }
        // 多取一位高位后释放旧槽，再按新布局重新插入全部索引。
        --m_shifts;
        deallocate_buckets();
        allocate_buckets_from_shift();
        clear_and_fill_buckets_from_values();
    }

    // 删除分两步完成，先封住探测链的缺口，再消除值容器的空洞。
    void do_erase(value_idx_type bucket_idx) {
        // 槽即将被覆盖，先记住真正要移除的元素位置。
        auto const value_idx_to_remove = at(m_buckets, bucket_idx).m_value_idx;

        // shift down until either empty or an element with correct spot is found
        auto next_bucket_idx = next(bucket_idx);
        // 距离编码至少为二才可前移，遇到空槽或位于理想位置的项就停止。
        while (at(m_buckets, next_bucket_idx).m_dist_and_fingerprint >= Bucket::dist_inc * 2) {
            // 复制后继的值下标并将距离减一，指纹保持不变。
            at(m_buckets, bucket_idx) = {dist_dec(at(m_buckets, next_bucket_idx).m_dist_and_fingerprint),
                                         at(m_buckets, next_bucket_idx).m_value_idx};
            // 原后继成为新缺口，下一轮继续考察它后面的槽。
            bucket_idx = std::exchange(next_bucket_idx, next(next_bucket_idx));
        }
        // 清掉最后一个缺口，避免留下指向同一元素的重复索引。
        at(m_buckets, bucket_idx) = {};

        // update m_values
        // 删除末项可直接缩短容器，删除中间项才需要搬移末项。
        if (value_idx_to_remove != m_values.size() - 1) {
            // no luck, we'll have to replace the value with the last one and update the index accordingly
            auto& val = m_values[value_idx_to_remove];
            // 原位置现在代表另一个键，调用者不能再把旧引用当作原记录。
            val = std::move(m_values.back());

            // update the values_idx of the moved entry. No need to play the info game, just look until we find the values_idx
            // 用补入元素的键重新定位，因为它的槽可能已在前面的回移中改变。
            auto mh = mixed_hash(get_key(val));
            bucket_idx = bucket_idx_from_hash(mh);

            auto const values_idx_back = static_cast<value_idx_type>(m_values.size() - 1);
            // 旧末项下标唯一标识目标槽，无需再次比较完整键。
            while (values_idx_back != at(m_buckets, bucket_idx).m_value_idx) {
                bucket_idx = next(bucket_idx);
            }
            // 将该槽改指补位处，之后才可丢弃旧末项。
            at(m_buckets, bucket_idx).m_value_idx = value_idx_to_remove;
        }
        // 此时索引中已没有记录引用被截去的位置。
        m_values.pop_back();
    }

    // 按键删除返回实际移除数，撤销不存在的监听关系时为零。
    template <typename K>
    auto do_erase_key(K&& key) -> size_t {
        // 空表可能尚未分配槽，直接返回可避免访问空指针。
        if (empty()) {
            return 0;
        }

        // 先跳过按探测顺序不可能匹配的槽。
        auto [dist_and_fingerprint, bucket_idx] = next_while_less(key);

        // 距离和指纹相同但键不同属于碰撞，继续比较下一位置。
        while (dist_and_fingerprint == at(m_buckets, bucket_idx).m_dist_and_fingerprint &&
               !m_equal(key, get_key(m_values[at(m_buckets, bucket_idx).m_value_idx]))) {
            dist_and_fingerprint = dist_inc(dist_and_fingerprint);
            bucket_idx = next(bucket_idx);
        }

        // 停下时编码不等说明已越过可能的匹配位置，保留原表。
        if (dist_and_fingerprint != at(m_buckets, bucket_idx).m_dist_and_fingerprint) {
            return 0;
        }
        // 只有完整键匹配才同时修复槽数组和值容器。
        do_erase(bucket_idx);
        return 1;
    }

    // 优先尝试新增，返回标记区分新建和覆盖。
    template <class K, class M>
    auto do_insert_or_assign(K&& key, M&& mapped) -> std::pair<iterator, bool> {
        auto it_isinserted = try_emplace(std::forward<K>(key), std::forward<M>(mapped));
        // 重复键未消耗构造参数，此时才把新值赋给现有记录。
        if (!it_isinserted.second) {
            it_isinserted.first->second = std::forward<M>(mapped);
        }
        return it_isinserted;
    }

    // 已知键不存在且插入点确定后，分别转发键和值的构造参数。
    template <typename K, typename... Args>
    auto do_place_element(dist_and_fingerprint_type dist_and_fingerprint, value_idx_type bucket_idx, K&& key, Args&&... args)
        -> std::pair<iterator, bool> {

        // emplace the new value. If that throws an exception, no harm done; index is still in a valid state
        // 先在末尾构造键值对，构造失败时还没有槽指向新元素。
        m_values.emplace_back(std::piecewise_construct,
                              std::forward_as_tuple(std::forward<K>(key)),
                              std::forward_as_tuple(std::forward<Args>(args)...));

        // place element and shift up until we find an empty spot
        // 构造成功后才能取得新下标并发布到探测链。
        auto value_idx = static_cast<value_idx_type>(m_values.size() - 1);
        place_and_shift_up({dist_and_fingerprint, value_idx}, bucket_idx);
        return {begin() + static_cast<difference_type>(value_idx), true};
    }

    // 先用键查重，仅在缺键时构造映射值。
    template <typename K, typename... Args>
    auto do_try_emplace(K&& key, Args&&... args) -> std::pair<iterator, bool> {
        // 扩容可能改变理想槽，因此在计算位置之前就检查容量。
        if (ANKERL_UNORDERED_DENSE_UNLIKELY(is_full())) {
            increase_size();
        }

        auto hash = mixed_hash(key);
        auto dist_and_fingerprint = dist_and_fingerprint_from_hash(hash);
        auto bucket_idx = bucket_idx_from_hash(hash);

        // 沿环形槽数组探测，直到命中已有键或找到插入点。
        while (true) {
            auto* bucket = &at(m_buckets, bucket_idx);
            // 编码相同只说明可能命中，还要排除指纹碰撞。
            if (dist_and_fingerprint == bucket->m_dist_and_fingerprint) {
                if (m_equal(key, m_values[bucket->m_value_idx].first)) {
                    // 返回原元素和未插入标记，保留原映射值。
                    return {begin() + static_cast<difference_type>(bucket->m_value_idx), false};
                }
            // 当前编码大于在位项时，若键已存在就应在此前命中。
            } else if (dist_and_fingerprint > bucket->m_dist_and_fingerprint) {
                return do_place_element(dist_and_fingerprint, bucket_idx, std::forward<K>(key), std::forward<Args>(args)...);
            }
            // 仍有匹配可能时增加距离，再向后探测一槽。
            dist_and_fingerprint = dist_inc(dist_and_fingerprint);
            bucket_idx = next(bucket_idx);
        }
    }

    // 查找返回值容器中的迭代器，缺键时统一返回尾后位置。
    template <typename K>
    auto do_find(K const& key) -> iterator {
        // 空表无需散列，也不要求已经分配索引。
        if (ANKERL_UNORDERED_DENSE_UNLIKELY(empty())) {
            return end();
        }

        // 从同一散列拆出初始槽和指纹，必须与插入时的计算一致。
        auto mh = mixed_hash(key);
        auto dist_and_fingerprint = dist_and_fingerprint_from_hash(mh);
        auto bucket_idx = bucket_idx_from_hash(mh);
        auto* bucket = &at(m_buckets, bucket_idx);

        // unrolled loop. *Always* check a few directly, then enter the loop. This is faster.
        // 首槽先比编码，仅在相同时才读取值容器并比较完整键。
        if (dist_and_fingerprint == bucket->m_dist_and_fingerprint && m_equal(key, get_key(m_values[bucket->m_value_idx]))) {
            return begin() + static_cast<difference_type>(bucket->m_value_idx);
        }
        // 第二次比较前同步推进距离和槽号，末槽的下一位置是零号槽。
        dist_and_fingerprint = dist_inc(dist_and_fingerprint);
        bucket_idx = next(bucket_idx);
        bucket = &at(m_buckets, bucket_idx);

        // 第二槽也先检查指纹，前两次均未命中才转入通用循环。
        if (dist_and_fingerprint == bucket->m_dist_and_fingerprint && m_equal(key, get_key(m_values[bucket->m_value_idx]))) {
            return begin() + static_cast<difference_type>(bucket->m_value_idx);
        }
        dist_and_fingerprint = dist_inc(dist_and_fingerprint);
        bucket_idx = next(bucket_idx);
        bucket = &at(m_buckets, bucket_idx);

        // 从第三槽起每轮同时判断是否命中和是否可以提前停止。
        while (true) {
            if (dist_and_fingerprint == bucket->m_dist_and_fingerprint) {
                // 指纹碰撞时继续向后查找，不能把另一目录的监听记录返回给调用者。
                if (m_equal(key, get_key(m_values[bucket->m_value_idx]))) {
                    return begin() + static_cast<difference_type>(bucket->m_value_idx);
                }
            // 编码已超过在位项时，按插入规则目标键不可能排在更后面。
            } else if (dist_and_fingerprint > bucket->m_dist_and_fingerprint) {
                return end();
            }
            // 继续探测时同步更新编码、槽号和槽指针。
            dist_and_fingerprint = dist_inc(dist_and_fingerprint);
            bucket_idx = next(bucket_idx);
            bucket = &at(m_buckets, bucket_idx);
        }
    }

    // 只读重载共用同一探测过程，并将结果限制为只读迭代器。
    template <typename K>
    auto do_find(K const& key) const -> const_iterator {
        return const_cast<table*>(this)->do_find(key); // NOLINT(cppcoreguidelines-pro-type-const-cast)
    }

    // 仅映射提供按键取值，命中时直接借用已存储的值。
    template <typename K, typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto do_at(K const& key) -> Q& {
        if (auto it = find(key); ANKERL_UNORDERED_DENSE_LIKELY(end() != it)) {
            return it->second;
        }
        // 缺键进入错误路径，调用者若允许缺键应先用 find。
        on_error_key_not_found();
    }

    // 只读取值沿用相同的缺键处理，禁止通过返回引用改值。
    template <typename K, typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto do_at(K const& key) const -> Q const& {
        return const_cast<table*>(this)->at(key); // NOLINT(cppcoreguidelines-pro-type-const-cast)
    }

public:
    // 默认空表延迟分配，首次插入才建立槽数组。
    table()
        : table(0) {}

    // 保存散列、判等和分配策略，非零容量交给 reserve 换算实际槽数。
    explicit table(size_t bucket_count,
                   Hash const& hash = Hash(),
                   KeyEqual const& equal = KeyEqual(),
                   allocator_type const& alloc_or_container = allocator_type())
        : m_values(alloc_or_container)
        , m_hash(hash)
        , m_equal(equal) {
        // 此参数虽名为桶数，传给 reserve 时按预期元素数计算。
        if (0 != bucket_count) {
            reserve(bucket_count);
        }
    }

    // 指定容量和分配器时使用默认的键散列和比较规则。
    table(size_t bucket_count, allocator_type const& alloc)
        : table(bucket_count, Hash(), KeyEqual(), alloc) {}

    // 允许单独指定散列器，相等判断仍采用默认策略。
    table(size_t bucket_count, Hash const& hash, allocator_type const& alloc)
        : table(bucket_count, hash, KeyEqual(), alloc) {}

    // 只指定分配器时保留空表的延迟分配行为。
    explicit table(allocator_type const& alloc)
        : table(0, Hash(), KeyEqual(), alloc) {}

    // 先按指定策略建表，再逐个插入半开区间中的元素。
    template <class InputIt>
    table(InputIt first,
          InputIt last,
          size_type bucket_count = 0,
          Hash const& hash = Hash(),
          KeyEqual const& equal = KeyEqual(),
          allocator_type const& alloc = allocator_type())
        : table(bucket_count, hash, equal, alloc) {
        // 区间内重复的键沿用首次成功插入的值。
        insert(first, last);
    }

    // 以给定分配器接收区间元素，自动补齐两项键策略。
    template <class InputIt>
    table(InputIt first, InputIt last, size_type bucket_count, allocator_type const& alloc)
        : table(first, last, bucket_count, Hash(), KeyEqual(), alloc) {}

    // 区间构造可保留有状态的散列器并使用默认判等方式。
    template <class InputIt>
    table(InputIt first, InputIt last, size_type bucket_count, Hash const& hash, allocator_type const& alloc)
        : table(first, last, bucket_count, hash, KeyEqual(), alloc) {}

    // 普通复制沿用源值容器的分配器。
    table(table const& other)
        : table(other, other.m_values.get_allocator()) {}

    // 指定分配器的副本独立保存元素，并复制决定探测结果的两项策略。
    table(table const& other, allocator_type const& alloc)
        : m_values(other.m_values, alloc)
        , m_max_load_factor(other.m_max_load_factor)
        , m_hash(other.m_hash)
        , m_equal(other.m_equal) {
        // 先有按相同顺序排列的值，复制过来的槽下标才有效。
        copy_buckets(other);
    }

    // 默认移动构造沿用源分配器接收两块存储。
    table(table&& other) noexcept
        : table(std::move(other), other.m_values.get_allocator()) {}

    // 移动值容器的同时接管槽指针及寻址参数，源表交出指针以免重复释放。
    table(table&& other, allocator_type const& alloc) noexcept
        : m_values(std::move(other.m_values), alloc)
        , m_buckets(std::exchange(other.m_buckets, nullptr))
        , m_num_buckets(std::exchange(other.m_num_buckets, 0))
        , m_max_bucket_capacity(std::exchange(other.m_max_bucket_capacity, 0))
        , m_max_load_factor(std::exchange(other.m_max_load_factor, default_max_load_factor))
        , m_hash(std::exchange(other.m_hash, {}))
        , m_equal(std::exchange(other.m_equal, {}))
        , m_shifts(std::exchange(other.m_shifts, initial_shifts)) {
        // 显式清空源容器，使其元素数与已归零的槽容量一致。
        other.m_values.clear();
    }

    // 初始化列表走普通插入流程，重复键不会覆盖先前记录。
    table(std::initializer_list<value_type> ilist,
          size_t bucket_count = 0,
          Hash const& hash = Hash(),
          KeyEqual const& equal = KeyEqual(),
          allocator_type const& alloc = allocator_type())
        : table(bucket_count, hash, equal, alloc) {
        insert(ilist);
    }

    // 列表和分配器一起传入时沿用默认键策略。
    table(std::initializer_list<value_type> ilist, size_type bucket_count, allocator_type const& alloc)
        : table(ilist, bucket_count, Hash(), KeyEqual(), alloc) {}

    // 列表也可指定散列器，仍由默认比较器判定重复键。
    table(std::initializer_list<value_type> init, size_type bucket_count, Hash const& hash, allocator_type const& alloc)
        : table(init, bucket_count, hash, KeyEqual(), alloc) {}

    // 析构时单独归还槽数组，值及其资源由成员容器自行销毁。
    ~table() {
        // 未分配或已交出槽指针的表跳过释放。
        if (nullptr != m_buckets) {
            auto ba = bucket_alloc(m_values.get_allocator());
            bucket_alloc_traits::deallocate(ba, m_buckets, bucket_count());
        }
    }

    // 复制赋值先排除自赋值，避免释放仍需读取的源索引。
    auto operator=(table const& other) -> table& {
        if (&other != this) {
            // 原分配器可能随值容器赋值而改变，旧槽必须先归还。
            deallocate_buckets(); // deallocate before m_values is set (might have another allocator)
            m_values = other.m_values;
            m_max_load_factor = other.m_max_load_factor;
            m_hash = other.m_hash;
            m_equal = other.m_equal;
            // 先恢复空表的寻址参数，非空时再由源槽布局覆盖。
            m_shifts = initial_shifts;
            copy_buckets(other);
        }
        return *this;
    }

    // 移动赋值把元素、槽及对应的散列策略一起转移。
    auto operator=(table&& other) noexcept(
        noexcept(std::is_nothrow_move_assignable_v<value_container_type>&& std::is_nothrow_move_assignable_v<Hash>&&
                     std::is_nothrow_move_assignable_v<KeyEqual>)) -> table& {
        // 自移动时保留原表，否则先用旧分配器释放目标槽数组。
        if (&other != this) {
            deallocate_buckets(); // deallocate before m_values is set (might have another allocator)
            m_values = std::move(other.m_values);
            // 交接槽指针时同时清空源指针，后续析构只由新表释放这块内存。
            m_buckets = std::exchange(other.m_buckets, nullptr);
            m_num_buckets = std::exchange(other.m_num_buckets, 0);
            m_max_bucket_capacity = std::exchange(other.m_max_bucket_capacity, 0);
            // 恢复源表的默认负载、键策略和初始移位数，供后续重新插入。
            m_max_load_factor = std::exchange(other.m_max_load_factor, default_max_load_factor);
            m_hash = std::exchange(other.m_hash, {});
            m_equal = std::exchange(other.m_equal, {});
            m_shifts = std::exchange(other.m_shifts, initial_shifts);
            other.m_values.clear();
        }
        return *this;
    }

    // 列表赋值清除旧元素后逐项插入，可复用原槽空间。
    auto operator=(std::initializer_list<value_type> ilist) -> table& {
        clear();
        insert(ilist);
        return *this;
    }

    // 返回值容器的分配器，槽分配器也由它派生。
    auto get_allocator() const noexcept -> allocator_type {
        return m_values.get_allocator();
    }

    // iterators //////////////////////////////////////////////////////////////

    // 迭代从值容器首项开始，无需扫描空槽。
    auto begin() noexcept -> iterator {
        return m_values.begin();
    }

    // 只读表借用相同的元素顺序。
    auto begin() const noexcept -> const_iterator {
        return m_values.begin();
    }

    // 显式取得只读起点，便于按迭代器差值求元素下标。
    auto cbegin() const noexcept -> const_iterator {
        return m_values.cbegin();
    }

    // 尾后位置同时表示查找未命中，增删后需重新取得。
    auto end() noexcept -> iterator {
        return m_values.end();
    }

    // 只读尾界供区间删除计算右侧剩余元素数。
    auto cend() const noexcept -> const_iterator {
        return m_values.cend();
    }

    // 常量表的查找结果与此尾后位置比较。
    auto end() const noexcept -> const_iterator {
        return m_values.end();
    }

    // capacity ///////////////////////////////////////////////////////////////

    // 空表仍可能保留已分配的槽，判空只看元素。
    [[nodiscard]] auto empty() const noexcept -> bool {
        return m_values.empty();
    }

    // 返回实际键数，冲突造成的探测步数不会计入。
    [[nodiscard]] auto size() const noexcept -> size_t {
        return m_values.size();
    }

    // 按值下标宽度计算能用二次幂表示的规模上界。
    [[nodiscard]] static constexpr auto max_size() noexcept -> size_t {
        // 下标与 size_t 同宽时，最高可表示的二次幂只能移到最高有效位。
        if constexpr (std::numeric_limits<value_idx_type>::max() == std::numeric_limits<size_t>::max()) {
            return size_t{1} << (sizeof(value_idx_type) * 8 - 1);
        } else {
            // 下标较窄时，size_t 能表示全部下标对应的元素总数。
            return size_t{1} << (sizeof(value_idx_type) * 8);
        }
    }

    // modifiers //////////////////////////////////////////////////////////////

    // 销毁全部元素后同时抹去槽记录，保留空间供再次插入。
    void clear() {
        m_values.clear();
        clear_buckets();
    }

    // 复制插入遇到重复键时返回已有元素和 false。
    auto insert(value_type const& value) -> std::pair<iterator, bool> {
        return emplace(value);
    }

    // Inotify 登记监听时传入临时键值对，重复 wd 不会覆盖原 WatchRecord。
    auto insert(value_type&& value) -> std::pair<iterator, bool> {
        return emplace(std::move(value));
    }

    // 可构造为元素的其他类型直接转发给原位构造入口。
    template <class P, std::enable_if_t<std::is_constructible_v<value_type, P&&>, bool> = true>
    auto insert(P&& value) -> std::pair<iterator, bool> {
        return emplace(std::forward<P>(value));
    }

    // 哈希位置由键决定，忽略提示并只返回最终元素的位置。
    auto insert(const_iterator /*hint*/, value_type const& value) -> iterator {
        return insert(value).first;
    }

    // 带提示移动插入同样可能返回旧元素，调用者拿不到新增标记。
    auto insert(const_iterator /*hint*/, value_type&& value) -> iterator {
        return insert(std::move(value)).first;
    }

    // 转发可转换实参，提示位置不参与探测。
    template <class P, std::enable_if_t<std::is_constructible_v<value_type, P&&>, bool> = true>
    auto insert(const_iterator /*hint*/, P&& value) -> iterator {
        return insert(std::forward<P>(value)).first;
    }

    // 顺序消费半开区间，每次插入都独立处理重复键。
    template <class InputIt>
    void insert(InputIt first, InputIt last) {
        while (first != last) {
            // 即使当前键已存在也继续读下一项。
            insert(*first);
            ++first;
        }
    }

    // 列表复用区间插入的去重规则。
    void insert(std::initializer_list<value_type> ilist) {
        insert(ilist.begin(), ilist.end());
    }

    // nonstandard API: *this is emptied.
    // Also see "A Standard flat_map" https://www.open-std.org/jtc1/sc22/wg21/docs/papers/2022/p0429r9.pdf
    // 仅允许从右值表移出值容器，槽数组未随结果移交。
    auto extract() && -> value_container_type {
        return std::move(m_values);
    }

    // nonstandard API:
    // Discards the internally held container and replaces it with the one passed. Erases non-unique elements.
    // 整批接管外部元素，边建立索引边剔除重复键。
    auto replace(value_container_type&& container) {
        // 在清除旧索引前拒绝下标范围无法容纳的输入。
        if (ANKERL_UNORDERED_DENSE_UNLIKELY(container.size() > max_size())) {
            on_error_too_many_elements();
        }
        // 按去重前的元素数选择容量，避免建表途中再扩容。
        auto shifts = calc_shifts_for_size(container.size());
        // 尚无槽、容量不足或分配器不同时重新分配，否则沿用原空间。
        if (0 == m_num_buckets || shifts < m_shifts || container.get_allocator() != m_values.get_allocator()) {
            m_shifts = shifts;
            deallocate_buckets();
            allocate_buckets_from_shift();
        }
        // 清空旧槽后才接收新元素，原有下标已不再适用。
        clear_buckets();

        m_values = std::move(container);

        // can't use clear_and_fill_buckets_from_values() because container elements might not be unique
        // 下标之前的元素已完成去重并入表，后面的元素仍待检查。
        auto value_idx = value_idx_type{};

        // loop until we reach the end of the container. duplicated entries will be replaced with back().
        // 每轮重新读取容器大小，因为剔除重复键会缩短尾界。
        while (value_idx != static_cast<value_idx_type>(m_values.size())) {
            auto const& key = get_key(m_values[value_idx]);

            // 以当前元素的键为起点，仅与已建好的索引比较。
            auto hash = mixed_hash(key);
            auto dist_and_fingerprint = dist_and_fingerprint_from_hash(hash);
            auto bucket_idx = bucket_idx_from_hash(hash);

            bool key_found = false;
            while (true) {
                auto const& bucket = at(m_buckets, bucket_idx);
                // 编码超过在位项即找到插入点，结束本轮查重。
                if (dist_and_fingerprint > bucket.m_dist_and_fingerprint) {
                    break;
                }
                // 编码相同时比较已入表键值对的第一项，确认是否重复。
                if (dist_and_fingerprint == bucket.m_dist_and_fingerprint &&
                    m_equal(key, m_values[bucket.m_value_idx].first)) {
                    key_found = true;
                    break;
                }
                // 尚未确定时同步推进探测距离和槽号。
                dist_and_fingerprint = dist_inc(dist_and_fingerprint);
                bucket_idx = next(bucket_idx);
            }

            // 重复项不写入索引，若它位于中间就从未检查的尾部搬一项来补位。
            if (key_found) {
                if (value_idx != static_cast<value_idx_type>(m_values.size() - 1)) {
                    m_values[value_idx] = std::move(m_values.back());
                }
                // 缩短容器但不递增下标，下一轮仍须检查刚搬来的元素。
                m_values.pop_back();
            } else {
                // 唯一键写入索引后才能把已检查范围向右扩展。
                place_and_shift_up({dist_and_fingerprint, value_idx}, bucket_idx);
                ++value_idx;
            }
        }
    }

    // 按常量键新增或覆盖，返回的布尔值仅表示是否新增。
    template <class M, typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto insert_or_assign(Key const& key, M&& mapped) -> std::pair<iterator, bool> {
        return do_insert_or_assign(key, std::forward<M>(mapped));
    }

    // 右值键在新增时才被移入表，命中只更新映射值。
    template <class M, typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto insert_or_assign(Key&& key, M&& mapped) -> std::pair<iterator, bool> {
        return do_insert_or_assign(std::move(key), std::forward<M>(mapped));
    }

    // 透明散列和判等允许先用其他键类型探测，再决定是否构造存储键。
    template <typename K,
              typename M,
              typename Q = T,
              typename H = Hash,
              typename KE = KeyEqual,
              std::enable_if_t<is_map_v<Q> && is_transparent_v<H, KE>, bool> = true>
    auto insert_or_assign(K&& key, M&& mapped) -> std::pair<iterator, bool> {
        return do_insert_or_assign(std::forward<K>(key), std::forward<M>(mapped));
    }

    // 带提示的覆盖接口只返回最终位置，忽略提示和新增标记。
    template <class M, typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto insert_or_assign(const_iterator /*hint*/, Key const& key, M&& mapped) -> iterator {
        return do_insert_or_assign(key, std::forward<M>(mapped)).first;
    }

    // 允许移动新键，已有键的位置仍由散列结果决定。
    template <class M, typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto insert_or_assign(const_iterator /*hint*/, Key&& key, M&& mapped) -> iterator {
        return do_insert_or_assign(std::move(key), std::forward<M>(mapped)).first;
    }

    // 异构键也可用于带提示的覆盖操作，提示不影响查找顺序。
    template <typename K,
              typename M,
              typename Q = T,
              typename H = Hash,
              typename KE = KeyEqual,
              std::enable_if_t<is_map_v<Q> && is_transparent_v<H, KE>, bool> = true>
    auto insert_or_assign(const_iterator /*hint*/, K&& key, M&& mapped) -> iterator {
        return do_insert_or_assign(std::forward<K>(key), std::forward<M>(mapped)).first;
    }

    // 透明集合可先查传入的单个键，避免为重复项构造元素。
    // Single arguments for unordered_set can be used without having to construct the value_type
    template <class K,
              typename Q = T,
              typename H = Hash,
              typename KE = KeyEqual,
              std::enable_if_t<!is_map_v<Q> && is_transparent_v<H, KE>, bool> = true>
    auto emplace(K&& key) -> std::pair<iterator, bool> {
        // 容量不足先换槽数组，使下面的探测位置在插入时仍有效。
        if (is_full()) {
            increase_size();
        }

        auto hash = mixed_hash(key);
        auto dist_and_fingerprint = dist_and_fingerprint_from_hash(hash);
        auto bucket_idx = bucket_idx_from_hash(hash);

        // 只要在位项编码不小于目标就仍可能命中，空槽自然结束循环。
        while (dist_and_fingerprint <= at(m_buckets, bucket_idx).m_dist_and_fingerprint) {
            if (dist_and_fingerprint == at(m_buckets, bucket_idx).m_dist_and_fingerprint &&
                m_equal(key, m_values[at(m_buckets, bucket_idx).m_value_idx])) {
                // found it, return without ever actually creating anything
                // 完整键相等时直接返回已有元素，不消耗传入键。
                return {begin() + static_cast<difference_type>(at(m_buckets, bucket_idx).m_value_idx), false};
            }
            // 碰撞后继续增加距离，直至越过所有可能匹配项。
            dist_and_fingerprint = dist_inc(dist_and_fingerprint);
            bucket_idx = next(bucket_idx);
        }

        // value is new, insert element first, so when exception happens we are in a valid state
        // 确认缺键才构造集合元素，构造成功后再写入它的下标。
        m_values.emplace_back(std::forward<K>(key));
        // now place the bucket and shift up until we find an empty spot
        auto value_idx = static_cast<value_idx_type>(m_values.size() - 1);
        place_and_shift_up({dist_and_fingerprint, value_idx}, bucket_idx);
        return {begin() + static_cast<difference_type>(value_idx), true};
    }

    // 通用插入需要先构造完整元素才能提取键，监听表登记走此入口。
    template <class... Args>
    auto emplace(Args&&... args) -> std::pair<iterator, bool> {
        // 查重前就可能扩容，因此重复插入也可能重建槽数组。
        if (is_full()) {
            increase_size();
        }

        // we have to instantiate the value_type to be able to access the key.
        // 1. emplace_back the object so it is constructed. 2. If the key is already there, pop it later in the loop.
        // 暂存在值容器末尾以取得键，此时槽数组还没有指向它的记录。
        auto& key = get_key(m_values.emplace_back(std::forward<Args>(args)...));
        auto hash = mixed_hash(key);
        auto dist_and_fingerprint = dist_and_fingerprint_from_hash(hash);
        auto bucket_idx = bucket_idx_from_hash(hash);

        // 沿探测链比较编码，只有编码相同才访问已有元素核对键。
        while (dist_and_fingerprint <= at(m_buckets, bucket_idx).m_dist_and_fingerprint) {
            if (dist_and_fingerprint == at(m_buckets, bucket_idx).m_dist_and_fingerprint &&
                m_equal(key, get_key(m_values[at(m_buckets, bucket_idx).m_value_idx]))) {
                // 重复时只撤销刚追加的元素，原键对应的监听信息保持不变。
                m_values.pop_back(); // value was already there, so get rid of it
                return {begin() + static_cast<difference_type>(at(m_buckets, bucket_idx).m_value_idx), false};
            }
            // 指纹相同而键不同仍要继续查找，不能据此撤销新项。
            dist_and_fingerprint = dist_inc(dist_and_fingerprint);
            bucket_idx = next(bucket_idx);
        }

        // value is new, place the bucket and shift up until we find an empty spot
        // 确定唯一后将末项下标放入找到的槽，并顺移后续冲突项。
        auto value_idx = static_cast<value_idx_type>(m_values.size() - 1);
        place_and_shift_up({dist_and_fingerprint, value_idx}, bucket_idx);

        // 返回值容器中的新增位置，槽的移动不影响该下标。
        return {begin() + static_cast<difference_type>(value_idx), true};
    }

    // 原位构造忽略位置提示，只取插入结果中的迭代器。
    template <class... Args>
    auto emplace_hint(const_iterator /*hint*/, Args&&... args) -> iterator {
        return emplace(std::forward<Args>(args)...).first;
    }

    // 先按常量键查询，缺键时才用其余参数构造映射值。
    template <class... Args, typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto try_emplace(Key const& key, Args&&... args) -> std::pair<iterator, bool> {
        return do_try_emplace(key, std::forward<Args>(args)...);
    }

    // 右值键可在新增时移入，重复时不会用它替换原键。
    template <class... Args, typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto try_emplace(Key&& key, Args&&... args) -> std::pair<iterator, bool> {
        return do_try_emplace(std::move(key), std::forward<Args>(args)...);
    }

    // 提示不改变查重过程，命中时直接返回原元素位置。
    template <class... Args, typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto try_emplace(const_iterator /*hint*/, Key const& key, Args&&... args) -> iterator {
        return do_try_emplace(key, std::forward<Args>(args)...).first;
    }

    // 带提示的右值重载同样延迟到确认缺键后才移动键。
    template <class... Args, typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto try_emplace(const_iterator /*hint*/, Key&& key, Args&&... args) -> iterator {
        return do_try_emplace(std::move(key), std::forward<Args>(args)...).first;
    }

    // 透明键重载排除迭代器实参，避免与带位置提示的接口混淆。
    template <
        typename K,
        typename... Args,
        typename Q = T,
        typename H = Hash,
        typename KE = KeyEqual,
        std::enable_if_t<is_map_v<Q> && is_transparent_v<H, KE> && is_neither_convertible_v<K&&, iterator, const_iterator>,
                         bool> = true>
    auto try_emplace(K&& key, Args&&... args) -> std::pair<iterator, bool> {
        return do_try_emplace(std::forward<K>(key), std::forward<Args>(args)...);
    }

    // 显式提供位置提示时仍按异构键查重，提示不决定落槽位置。
    template <
        typename K,
        typename... Args,
        typename Q = T,
        typename H = Hash,
        typename KE = KeyEqual,
        std::enable_if_t<is_map_v<Q> && is_transparent_v<H, KE> && is_neither_convertible_v<K&&, iterator, const_iterator>,
                         bool> = true>
    auto try_emplace(const_iterator /*hint*/, K&& key, Args&&... args) -> iterator {
        return do_try_emplace(std::forward<K>(key), std::forward<Args>(args)...).first;
    }

    // 按有效迭代器删除时已知值下标，仍需找出指向它的槽。
    auto erase(iterator it) -> iterator {
        auto hash = mixed_hash(get_key(*it));
        auto bucket_idx = bucket_idx_from_hash(hash);

        // 以迭代器偏移标识目标，从键的理想槽向后查到该下标为止。
        auto const value_idx_to_remove = static_cast<value_idx_type>(it - cbegin());
        while (at(m_buckets, bucket_idx).m_value_idx != value_idx_to_remove) {
            bucket_idx = next(bucket_idx);
        }

        // 删除后原下标可能容纳补入的末项，若删的是末项则返回新尾界。
        do_erase(bucket_idx);
        return begin() + static_cast<difference_type>(value_idx_to_remove);
    }

    // 映射可把只读位置转换为相同下标的可写迭代器复用删除逻辑。
    template <typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto erase(const_iterator it) -> iterator {
        return erase(begin() + (it - cbegin()));
    }

    // 删除半开区间前先保存两个端点的下标，避免沿用失效的迭代器。
    auto erase(const_iterator first, const_iterator last) -> iterator {
        auto const idx_first = first - cbegin();
        auto const idx_last = last - cbegin();
        // 分别统计要删的项数和右侧可用来补位的项数。
        auto const first_to_last = std::distance(first, last);
        auto const last_to_end = std::distance(last, cend());

        // remove elements from left to right which moves elements from the end back
        // 左起最多删除右侧可补足的项数，避免把仍待删除的元素移入已处理区。
        auto const mid = idx_first + std::min(first_to_last, last_to_end);
        auto idx = idx_first;
        // 每个补入项都来自待删区间之外，可直接越过它。
        while (idx != mid) {
            erase(begin() + idx);
            ++idx;
        }

        // all elements from the right are moved, now remove the last element until all done
        // 若右侧保留项已用完，剩余待删区间恰在容器尾部。
        idx = idx_last;
        while (idx != mid) {
            // 从右向左逐个删尾，避免再次搬移保留项。
            --idx;
            erase(begin() + idx);
        }

        // 返回原起点下标，删除整个后缀时它就是新的尾后位置。
        return begin() + idx_first;
    }

    // Inotify 撤销监听时分别按 wd 和目录名删除，两次调用各自返回零或一。
    auto erase(Key const& key) -> size_t {
        return do_erase_key(key);
    }

    // 透明比较允许直接按异构键删除，缺键也不创建临时表项。
    template <class K, class H = Hash, class KE = KeyEqual, std::enable_if_t<is_transparent_v<H, KE>, bool> = true>
    auto erase(K&& key) -> size_t {
        return do_erase_key(std::forward<K>(key));
    }

    // 以整表为单位交换，使槽下标与其对应的元素和键策略一同转移。
    void swap(table& other) noexcept(noexcept(std::is_nothrow_swappable_v<value_container_type>&&
                                                  std::is_nothrow_swappable_v<Hash>&& std::is_nothrow_swappable_v<KeyEqual>)) {
        using std::swap;
        swap(other, *this);
    }

    // lookup /////////////////////////////////////////////////////////////////

    // 按存储键借用映射值，缺键时不会自动插入。
    template <typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto at(key_type const& key) -> Q& {
        return do_at(key);
    }

    // 透明重载允许用查询类型定位并修改已有映射值。
    template <typename K,
              typename Q = T,
              typename H = Hash,
              typename KE = KeyEqual,
              std::enable_if_t<is_map_v<Q> && is_transparent_v<H, KE>, bool> = true>
    auto at(K const& key) -> Q& {
        return do_at(key);
    }

    // 常量映射只允许读取命中的值，缺键仍走错误路径。
    template <typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto at(key_type const& key) const -> Q const& {
        return do_at(key);
    }

    // 异构键只读访问也由同一查找逻辑确认完整键。
    template <typename K,
              typename Q = T,
              typename H = Hash,
              typename KE = KeyEqual,
              std::enable_if_t<is_map_v<Q> && is_transparent_v<H, KE>, bool> = true>
    auto at(K const& key) const -> Q const& {
        return do_at(key);
    }

    // 下标访问缺键时用空参数构造映射值，因此可能改变表大小。
    template <typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto operator[](Key const& key) -> Q& {
        return try_emplace(key).first->second;
    }

    // 以右值下标访问时，只有新建元素才需要移入键。
    template <typename Q = T, std::enable_if_t<is_map_v<Q>, bool> = true>
    auto operator[](Key&& key) -> Q& {
        return try_emplace(std::move(key)).first->second;
    }

    // 异构下标先尝试匹配已有键，未命中才构造存储键和值。
    template <typename K,
              typename Q = T,
              typename H = Hash,
              typename KE = KeyEqual,
              std::enable_if_t<is_map_v<Q> && is_transparent_v<H, KE>, bool> = true>
    auto operator[](K&& key) -> Q& {
        return try_emplace(std::forward<K>(key)).first->second;
    }

    // 键唯一，查找结果只可能对应零个或一个元素。
    auto count(Key const& key) const -> size_t {
        return find(key) == end() ? 0 : 1;
    }

    // 异构查询同样按是否命中计数，指纹相同的其他键不计入。
    template <class K, class H = Hash, class KE = KeyEqual, std::enable_if_t<is_transparent_v<H, KE>, bool> = true>
    auto count(K const& key) const -> size_t {
        return find(key) == end() ? 0 : 1;
    }

    // 事件线程持有 map_mutex 查找 wd，命中后在解锁前复制目录名和 opaque 指针。
    auto find(Key const& key) -> iterator {
        return do_find(key);
    }

    // 常量表返回只读位置，未命中时与该表的 end 相等。
    auto find(Key const& key) const -> const_iterator {
        return do_find(key);
    }

    // 透明策略允许直接查询另一种键表示，无需先插入或转换成存储元素。
    template <class K, class H = Hash, class KE = KeyEqual, std::enable_if_t<is_transparent_v<H, KE>, bool> = true>
    auto find(K const& key) -> iterator {
        return do_find(key);
    }

    // 常量表的异构查找也只借用已有元素。
    template <class K, class H = Hash, class KE = KeyEqual, std::enable_if_t<is_transparent_v<H, KE>, bool> = true>
    auto find(K const& key) const -> const_iterator {
        return do_find(key);
    }

    // 只需判断存在性时将尾后位置转换成否定结果。
    auto contains(Key const& key) const -> bool {
        return find(key) != end();
    }

    // 异构键能否命中仍由散列和完整键比较共同决定。
    template <class K, class H = Hash, class KE = KeyEqual, std::enable_if_t<is_transparent_v<H, KE>, bool> = true>
    auto contains(K const& key) const -> bool {
        return find(key) != end();
    }

    // 唯一键命中时区间只含一项，未命中时两个端点都在尾后。
    auto equal_range(Key const& key) -> std::pair<iterator, iterator> {
        auto it = do_find(key);
        return {it, it == end() ? end() : it + 1};
    }

    // 常量版本以只读迭代器界定相同的半开区间。
    auto equal_range(const Key& key) const -> std::pair<const_iterator, const_iterator> {
        auto it = do_find(key);
        return {it, it == end() ? end() : it + 1};
    }

    // 异构键复用单次查找，只有命中时才向后移动右端点。
    template <class K, class H = Hash, class KE = KeyEqual, std::enable_if_t<is_transparent_v<H, KE>, bool> = true>
    auto equal_range(K const& key) -> std::pair<iterator, iterator> {
        auto it = do_find(key);
        return {it, it == end() ? end() : it + 1};
    }

    // 只读异构查询保留空区间语义，避免对尾后迭代器再加一。
    template <class K, class H = Hash, class KE = KeyEqual, std::enable_if_t<is_transparent_v<H, KE>, bool> = true>
    auto equal_range(K const& key) const -> std::pair<const_iterator, const_iterator> {
        auto it = do_find(key);
        return {it, it == end() ? end() : it + 1};
    }

    // bucket interface ///////////////////////////////////////////////////////

    // 返回实际槽数，包含为后续探测保留的空位。
    auto bucket_count() const noexcept -> size_t { // NOLINT(modernize-use-nodiscard)
        return m_num_buckets;
    }

    // 槽号与值下标共用类型，因此两者的规模上界相同。
    static constexpr auto max_bucket_count() noexcept -> size_t { // NOLINT(modernize-use-nodiscard)
        return max_size();
    }

    // hash policy ////////////////////////////////////////////////////////////

    // 当前负载按实际键数除以槽数计算，尚未分配时约定为零。
    [[nodiscard]] auto load_factor() const -> float {
        return bucket_count() ? static_cast<float>(size()) / static_cast<float>(bucket_count()) : 0.0F;
    }

    // 读取计算扩容门槛的比例，与当前占用率分开保存。
    [[nodiscard]] auto max_load_factor() const -> float {
        return m_max_load_factor;
    }

    // 修改比例只更新后续插入所用的门槛，此处不会立即搬移索引。
    void max_load_factor(float ml) {
        m_max_load_factor = ml;
        // 到达最大槽数后保留使用全部槽的规则。
        if (m_num_buckets != max_bucket_count()) {
            m_max_bucket_capacity = static_cast<value_idx_type>(static_cast<float>(bucket_count()) * max_load_factor());
        }
    }

    // 按请求规模和现有元素数中的较大者选择布局，允许缩小槽数组。
    void rehash(size_t count) {
        count = std::min(count, max_size());
        auto shifts = calc_shifts_for_size(std::max(count, size()));
        // 移位数相同则维持原状，变化时才释放旧索引并尝试收紧值容器。
        if (shifts != m_shifts) {
            m_shifts = shifts;
            deallocate_buckets();
            m_values.shrink_to_fit();
            // 新槽数改变了散列高位的取法，必须逐键重建索引。
            allocate_buckets_from_shift();
            clear_and_fill_buckets_from_values();
        }
    }

    // 按预期元素数预留空间，已有槽数组足够大时不缩小。
    void reserve(size_t capa) {
        capa = std::min(capa, max_size());
        // 仅在底层容器支持预留时提前为元素分配空间。
        if constexpr (has_reserve<value_container_type>) {
            // std::deque doesn't have reserve(). Make sure we only call when available
            m_values.reserve(capa);
        }
        // 即使请求较小也要能容纳当前所有元素。
        auto shifts = calc_shifts_for_size(std::max(capa, size()));
        // 初次分配或需要更多寻址位时才重建槽数组。
        if (0 == m_num_buckets || shifts < m_shifts) {
            m_shifts = shifts;
            deallocate_buckets();
            allocate_buckets_from_shift();
            clear_and_fill_buckets_from_values();
        }
    }

    // observers //////////////////////////////////////////////////////////////

    // 返回散列器副本，外部修改副本不会更换表内策略。
    auto hash_function() const -> hasher {
        return m_hash;
    }

    // 返回当前用于确认键相等的比较器副本。
    auto key_eq() const -> key_equal {
        return m_equal;
    }

    // nonstandard API: expose the underlying values container
    // 只读暴露紧密排列的元素，增删后先前借用的位置可能失效。
    [[nodiscard]] auto values() const noexcept -> value_container_type const& {
        return m_values;
    }

    // non-member functions ///////////////////////////////////////////////////

    // 按键和值比较内容，删除补位造成的迭代顺序差异不影响结果。
    friend auto operator==(table const& a, table const& b) -> bool {
        // 同一张表无需再次查找每个键。
        if (&a == &b) {
            return true;
        }
        // 元素数不同即可排除相等，无需比较槽容量。
        if (a.size() != b.size()) {
            return false;
        }
        // 以右表每个键查询左表，唯一性和相同大小使单向检查足够。
        for (auto const& b_entry : b) {
            auto it = a.find(get_key(b_entry));
            if constexpr (is_map_v<T>) {
                // map: check that key is here, then also check that value is the same
                // 映射必须同时命中键且值相等，短路判断避免解引用尾后位置。
                if (a.end() == it || !(b_entry.second == it->second)) {
                    return false;
                }
            } else {
                // set: only check that the key is here
                // 集合只需确认每个键都存在。
                if (a.end() == it) {
                    return false;
                }
            }
        }
        return true;
    }

    // 不等关系直接取反，沿用忽略排列顺序的比较规则。
    friend auto operator!=(table const& a, table const& b) -> bool {
        return !(a == b);
    }
};

} // namespace detail

// Inotify 用 map 从 wd 找到监听记录，再用另一张表从目录名反查 wd 以便撤销。
template <class Key,
          class T,
          class Hash = hash<Key>,
          class KeyEqual = std::equal_to<Key>,
          class AllocatorOrContainer = std::allocator<std::pair<Key, T>>,
          class Bucket = bucket_type::standard>
using map = detail::table<Key, T, Hash, KeyEqual, AllocatorOrContainer, Bucket>;

// 集合通过 void 关闭映射接口，与映射共用探测和删除算法。
template <class Key,
          class Hash = hash<Key>,
          class KeyEqual = std::equal_to<Key>,
          class AllocatorOrContainer = std::allocator<Key>,
          class Bucket = bucket_type::standard>
using set = detail::table<Key, void, Hash, KeyEqual, AllocatorOrContainer, Bucket>;

// 提供内存资源支持时，下面两个别名分别为键值对和单独的键选用多态分配器。
#    if ANKERL_UNORDERED_DENSE_PMR

namespace pmr {

template <class Key,
          class T,
          class Hash = hash<Key>,
          class KeyEqual = std::equal_to<Key>,
          class Bucket = bucket_type::standard>
using map = detail::table<Key, T, Hash, KeyEqual, ANKERL_UNORDERED_DENSE_PMR_ALLOCATOR<std::pair<Key, T>>, Bucket>;

template <class Key, class Hash = hash<Key>, class KeyEqual = std::equal_to<Key>, class Bucket = bucket_type::standard>
using set = detail::table<Key, void, Hash, KeyEqual, ANKERL_UNORDERED_DENSE_PMR_ALLOCATOR<Key>, Bucket>;

} // namespace pmr

#    endif

// deduction guides ///////////////////////////////////////////////////////////

// deduction guides for alias templates are only possible since C++20
// see https://en.cppreference.com/w/cpp/language/class_template_argument_deduction

} // namespace ANKERL_UNORDERED_DENSE_NAMESPACE
} // namespace ankerl::unordered_dense

// std extensions /////////////////////////////////////////////////////////////

namespace std { // NOLINT(cert-dcl58-cpp)

// 按谓词从尾向前删除，使补到当前位置的末项一定已经检查过。
template <class Key, class T, class Hash, class KeyEqual, class AllocatorOrContainer, class Bucket, class Pred>
// NOLINTNEXTLINE(cert-dcl58-cpp)
auto erase_if(ankerl::unordered_dense::detail::table<Key, T, Hash, KeyEqual, AllocatorOrContainer, Bucket>& map, Pred pred)
    -> size_t {
    using map_t = ankerl::unordered_dense::detail::table<Key, T, Hash, KeyEqual, AllocatorOrContainer, Bucket>;

    // going back to front because erase() invalidates the end iterator
    // 保存删除前的元素数，后面只按下标访问尚未检查的前缀。
    auto const old_size = map.size();
    auto idx = old_size;
    while (idx) {
        // 先递减再取元素，空表不会进入循环，也不用保存会失效的尾迭代器。
        --idx;
        auto it = map.begin() + static_cast<typename map_t::difference_type>(idx);
        // 谓词为真才删除，补位后下一轮继续检查左侧元素。
        if (pred(*it)) {
            map.erase(it);
        }
    }

    // 此处按新大小减原大小，删掉一项时无符号结果会回绕到 size_t 的最大值。
    return map.size() - old_size;
}

} // namespace std

#endif
#endif
