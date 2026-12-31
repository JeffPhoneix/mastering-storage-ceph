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
 * Copyright 2014 Cloudius Systems
 */
/*
 * C++2014 dependencies removed.  Uses of std::string_view adapted to
 * std::string_view.  Matt Benjamin <mbenjamin@redhat.com>
 */

#ifndef SSTRING_HH_
#define SSTRING_HH_

#include <string_view>
#include <type_traits>

#include "include/buffer.h"
#include "include/denc.h"

// 模板参数分别限定字符类型、长度字段类型和内联数组字节数。
template <typename char_type, typename Size, Size max_size>
class basic_sstring;

// 默认内联数组还要容纳终止符，因此最多内联十四个内容字节。
using sstring = basic_sstring<char, uint32_t, 15>;

// 允许调用方选择转换后的短字符串类型。
template <typename string_type = sstring, typename T>
inline string_type to_sstring(T value);

// 让短内容直接驻留在对象内，较长内容由对象独占外部分配。
template <typename char_type, typename Size, Size max_size>
class basic_sstring {
    // 后续按字节分配、填充和编码，只接受单字节字符类型。
    static_assert(
            (std::is_same<char_type, char>::value
             || std::is_same<char_type, char8_t>::value
             || std::is_same<char_type, signed char>::value
             || std::is_same<char_type, unsigned char>::value),
            "basic_sstring only supports single byte char types");
    // 两种表示复用同一片存储，通过内联长度的符号判别。
    union contents {
        // 长串以独占指针及实际长度描述内容。
        struct external_type {
            // 指向包含末尾空字符的独立分配，销毁时用同一分配体系释放。
            char_type* str;
            // 保存内容字节数，不计末尾空字符。
            Size size;
            // 外部布局中的占位字节不参与长度计算。
            int8_t pad;
        } external;
        // 内联表示把长度放在字符数组之后。
        struct internal_type {
            // 数组同时容纳正文和终止符。
            char_type str[max_size];
            // 非负值直接表示长度，负值指示读取外部布局。
            int8_t size;
        } internal;
        // 外部描述结构必须能装进内联布局的空间。
        static_assert(sizeof(external_type) <= sizeof(internal_type), "max_size too small");
        // 内联长度使用有符号单字节，需保留负值作为标志。
        static_assert(max_size <= 127, "max_size too large");
    } u;
    // 每次访问先用长度字节确定当前存储方式。
    bool is_internal() const noexcept {
        return u.internal.size >= 0;
    }
    // 只有外部表示需要归还堆内存。
    bool is_external() const noexcept {
        return !is_internal();
    }
    // 借出当前内容的只读地址，替换存储后应重新获取。
    const char_type* str() const {
        return is_internal() ? u.internal.str : u.external.str;
    }
    // 写入时选择实际字符区，调用者负责维持长度和终止符。
    char_type* str() {
        return is_internal() ? u.internal.str : u.external.str;
    }

    // 先把数字格式化到栈上，再按实际输出长度复制到结果。
    template <typename string_type, typename T>
    static inline string_type to_sstring_sprintf(T value, const char* fmt) {
        // 临时空间按数值类型宽度估算，另留符号与终止符空间。
        char tmp[sizeof(value) * 3 + 2];
        // 格式化返回的长度不包含末尾空字符。
        auto len = std::sprintf(tmp, fmt, value);
        using ch_type = typename string_type::value_type;
        // 结果持有自己的字节，函数返回后不依赖临时数组。
        return string_type(reinterpret_cast<ch_type*>(tmp), len);
    }

    // 有符号整数按十进制保留负号。
    template <typename string_type>
    static inline string_type to_sstring(int value) {
        return to_sstring_sprintf<string_type>(value, "%d");
    }

    // 无符号整数使用对应的无符号格式避免符号误读。
    template <typename string_type>
    static inline string_type to_sstring(unsigned value) {
        return to_sstring_sprintf<string_type>(value, "%u");
    }

    // 长整数使用匹配参数宽度的十进制格式。
    template <typename string_type>
    static inline string_type to_sstring(long value) {
        return to_sstring_sprintf<string_type>(value, "%ld");
    }

    // 无符号长整数按完整取值范围输出。
    template <typename string_type>
    static inline string_type to_sstring(unsigned long value) {
        return to_sstring_sprintf<string_type>(value, "%lu");
    }

    // 为 long long 选择匹配宽度的有符号十进制格式。
    template <typename string_type>
    static inline string_type to_sstring(long long value) {
        return to_sstring_sprintf<string_type>(value, "%lld");
    }

    // 为 unsigned long long 选择无符号格式，保留最高位含义。
    template <typename string_type>
    static inline string_type to_sstring(unsigned long long value) {
        return to_sstring_sprintf<string_type>(value, "%llu");
    }

    // 单精度实参提升后使用通用浮点格式。
    template <typename string_type>
    static inline string_type to_sstring(float value) {
        return to_sstring_sprintf<string_type>(value, "%g");
    }

    // 双精度按通用格式选择普通或指数表示。
    template <typename string_type>
    static inline string_type to_sstring(double value) {
        return to_sstring_sprintf<string_type>(value, "%g");
    }

    // 扩展精度需要专用长度修饰符。
    template <typename string_type>
    static inline string_type to_sstring(long double value) {
        return to_sstring_sprintf<string_type>(value, "%Lg");
    }

    // 字符指针输入按空字符结尾的文本构造。
    template <typename string_type>
    static inline string_type to_sstring(const char* value) {
        return string_type(value);
    }

    // 已有短字符串按值返回，允许转移其存储。
    template <typename string_type>
    static inline string_type to_sstring(sstring value) {
        return value;
    }

public:
    // 字符类型同时决定元素、引用和连续迭代器的类型。
    using value_type = char_type;
    // 比较操作使用与字符类型对应的特征类。
    using traits_type = std::char_traits<char_type>;
    // 公开标准分配器类型，外部字符区实际由下方的分配函数管理。
    using allocator_type = std::allocator<char_type>;
    // 可写引用可直接改变已有字符。
    using reference = char_type&;
    // 常量访问只借出字符，避免复制内容。
    using const_reference = const char_type&;
    // 可写指针只在当前存储有效期间使用。
    using pointer = char_type*;
    // 只读指针与字符串共享生命周期约束。
    using const_pointer = const char_type*;
    // 迭代器直接指向连续字符区，重新分配会使旧位置失效。
    using iterator = char_type*;
    // 常量遍历禁止经迭代器修改内容。
    using const_iterator = const char_type*;
    // FIXME: add reverse_iterator and friend
    // 迭代器距离需表示负差值，可能宽于长度字段。
    using difference_type = ssize_t;  // std::make_signed_t<Size> can be too small
    // 长度字段的可表示范围也限制可构造的字符串大小。
    using size_type = Size;
    // 未命中标志按模板长度类型生成，可能比平台字长窄。
    static constexpr size_type  npos = static_cast<size_type>(-1);
public:
    // 此标记要求只准备空间和终止符，正文由调用方随后填满。
    struct initialized_later {};

    // 空串直接使用内联表示，并满足空结尾约定。
    basic_sstring() noexcept {
        u.internal.size = 0;
        u.internal.str[0] = '\0';
    }
    // 复制后两个实例分别拥有自己的可写内容。
    basic_sstring(const basic_sstring& x) {
        // 内联数据连同长度和终止符一起复制。
        if (x.is_internal()) {
            u.internal = x.u.internal;
        } else {
            // 长串先标记为外部表示，再为独立副本申请空间。
            u.internal.size = -1;
            u.external.str = reinterpret_cast<char_type*>(std::malloc(x.u.external.size + 1));
            // 分配失败抛出异常，不能继续复制到空地址。
            if (!u.external.str) {
                throw std::bad_alloc();
            }
            // 连同终止符一起复制，另记不含终止符的长度。
            std::copy(x.u.external.str, x.u.external.str + x.u.external.size + 1, u.external.str);
            u.external.size = x.u.external.size;
        }
    }
    // 移动时整体转移布局，长串无需复制正文。
    basic_sstring(basic_sstring&& x) noexcept {
        u = x.u;
        // 将源改为空内联串，避免双方释放同一外部指针。
        x.u.internal.size = 0;
        x.u.internal.str[0] = '\0';
    }
    // 为拼接或替换一次备好最终长度，暂不初始化正文。
    basic_sstring(initialized_later, size_t size) {
        // 长度转换后必须能还原原值，防止窄字段截断。
        if (size_type(size) != size) {
            throw std::overflow_error("sstring overflow");
        }
        // 判断内联容量时必须把一个终止字节算在内。
        if (size + 1 <= sizeof(u.internal.str)) {
            u.internal.str[size] = '\0';
            u.internal.size = size;
        } else {
            // 内联放不下时记录负标志并分配正文及终止符。
            u.internal.size = -1;
            u.external.str = reinterpret_cast<char_type*>(std::malloc(size + 1));
            // 分配失败时构造中止，调用方不能获得半成品。
            if (!u.external.str) {
                throw std::bad_alloc();
            }
            // 建立长度和末尾空字符，正文仍待填充。
            u.external.size = size;
            u.external.str[size] = '\0';
        }
    }
    // 按显式长度复制输入区间，正文中可以包含零字节。
    basic_sstring(const char_type* x, size_t size) {
        // 先拒绝无法存入长度字段的输入。
        if (size_type(size) != size) {
            throw std::overflow_error("sstring overflow");
        }
        // 能连同终止符放入内联区时直接复制。
        if (size + 1 <= sizeof(u.internal.str)) {
            std::copy(x, x + size, u.internal.str);
            // 自行补上终止符，无需读取输入尾后字节。
            u.internal.str[size] = '\0';
            u.internal.size = size;
        } else {
            // 超出内联容量时改为持有独立的堆缓冲区。
            u.internal.size = -1;
            u.external.str = reinterpret_cast<char_type*>(std::malloc(size + 1));
            // 分配失败以异常向调用者报告。
            if (!u.external.str) {
                throw std::bad_alloc();
            }
            // 保存原始长度，只复制有效区间并补终止符。
            u.external.size = size;
            std::copy(x, x + size, u.external.str);
            u.external.str[size] = '\0';
        }
    }

    // 先建立指定长度的表示，再用同一字节填满正文。
    basic_sstring(size_t size, char_type x) : basic_sstring(initialized_later(), size) {
        memset(begin(), x, size);
    }

    // 仅指针重载在首个空字符处停止计长。
    basic_sstring(const char* x) : basic_sstring(reinterpret_cast<const char_type*>(x), std::strlen(x)) {}
    // 从可写标准字符串复制时使用显式长度以保留内嵌零字节。
    basic_sstring(std::basic_string<char_type>& x) : basic_sstring(x.c_str(), x.size()) {}
    // 初始化列表按元素个数复制，无需附带终止符。
    basic_sstring(std::initializer_list<char_type> x) : basic_sstring(x.begin(), x.end() - x.begin()) {}
    // 指针区间采用左闭右开约定。
    basic_sstring(const char_type* b, const char_type* e) : basic_sstring(b, e - b) {}
    // 只读标准字符串也按实际长度复制。
    basic_sstring(const std::basic_string<char_type>& s)
        : basic_sstring(s.data(), s.size()) {}
    // 先计算距离再遍历复制，输入范围需支持再次读取。
    template <typename InputIterator>
    basic_sstring(InputIterator first, InputIterator last)
            : basic_sstring(initialized_later(), std::distance(first, last)) {
        std::copy(first, last, begin());
    }
    // 只有外部表示持有需要单独释放的内存。
    ~basic_sstring() noexcept {
        if (is_external()) {
            // 与构造时的分配方式配对，内联数组随对象自动回收。
            std::free(u.external.str);
        }
    }
    // 先复制再交换，副本构造失败不会破坏当前内容。
    basic_sstring& operator=(const basic_sstring& x) {
        basic_sstring tmp(x);
        // 临时对象接手旧存储并在离开作用域时释放。
        swap(tmp);
        return *this;
    }
    // 移动赋值将源内容转给目标并清空源。
    basic_sstring& operator=(basic_sstring&& x) noexcept {
        // 排除自移动，避免把自己的内容重置。
        if (this != &x) {
            swap(x);
            // 交换后源持有目标原来的缓冲区，在此归还。
            x.reset();
        }
        return *this;
    }
    // 按实际长度生成拥有独立存储的标准字符串。
    operator std::basic_string<char_type>() const {
        return { str(), size() };
    }
    // 读取与当前布局对应的长度，避免扫描正文中的零字节。
    size_t size() const noexcept {
        return is_internal() ? u.internal.size : u.external.size;
    }

    // 与大小接口返回相同的内容字节数。
    size_t length() const noexcept {
        return size();
    }

    // 从给定偏移向后查找一个字节，调用方需提供有效的起始位置。
    size_t find(char_type t, size_t pos = 0) const noexcept {
        const char_type* it = str() + pos;
        const char_type* end = str() + size();
        // 只检查正文区间，末尾终止符不参与匹配。
        while (it < end) {
            // 找到后返回相对整串首地址的偏移。
            if (*it == t) {
                return it - str();
            }
            it++;
        }
        // 扫描耗尽时返回长度类型定义的未命中值。
        return npos;
    }

    // 逐个尝试正文中的候选起点，查找完整子串。
    size_t find(const basic_sstring& s, size_t pos = 0) const noexcept {
        const char_type* it = str() + pos;
        const char_type* end = str() + size();
        // 以显式长度限定模式串，内嵌零字节也参与匹配。
        const char_type* c_str = s.str();
        const char_type* c_str_end = s.str() + s.size();

        // 只尝试尾后之前的位置，空文本不会进入循环。
        while (it < end) {
            auto i = it;
            auto j = c_str;
            // 从本轮起点同时推进两个游标，遇到不等或任一端耗尽即停止。
            while ( i < end && j < c_str_end && *i == *j) {
                i++;
                j++;
            }
            // 只有模式全部耗尽才算匹配，返回本轮起点。
            if (j == c_str_end) {
                return it - str();
            }
            // 失败时起点只前进一字节，保留重叠匹配机会。
            it++;
        }
        return npos;
    }

    /**
     * find_last_of find the last occurrence of c in the string.
     * When pos is specified, the search only includes characters
     * at or before position pos.
     *
     */
    // 从指定位置向前寻找最后一个匹配字节。
    size_t find_last_of (char_type c, size_t pos = npos) const noexcept {
        const char_type* str_start = str();
        // 空串不能计算最后一个字符的下标。
        if (size()) {
            // 未给位置或超出范围时从末字符开始。
            if (pos >= size()) {
                pos = size() - 1;
            }
            // 先定位到候选之后，使每轮递减都能落在有效字符上。
            const char_type* p = str_start + pos + 1;
            do {
                p--;
                // 命中就返回从串首计算的偏移。
                if (*p == c) {
                    return (p - str_start);
                }
            // 检查过首字节后停止，避免再向前越界。
            } while (p != str_start);
        }
        return npos;
    }

    /**
     *  Append a C substring.
     *  @param s  The C string to append.
     *  @param n  The number of characters to append.
     *  @return  Reference to this string.
     */
    // 为原文和新增区间一次分配结果，复制完成前旧存储仍然有效。
    basic_sstring& append (const char_type* s, size_t n) {
        basic_sstring ret(initialized_later(), size() + n);
        // 先填原有前缀，再紧接着写入指定字节数。
        std::copy(begin(), end(), ret.begin());
        std::copy(s, s + n, ret.begin() + size());
        // 移入结果并归还旧缓冲区，原迭代器可能失效。
        *this = std::move(ret);
        return *this;
    }

    /**
     *  Replace characters with a value of a C style substring.
     *
     */
    // 用指定长度的源区间替换从给定偏移开始的正文。
    basic_sstring& replace(size_type pos, size_type n1, const char_type* s,
             size_type n2) {
        // 起点恰在末尾允许追加，超过末尾才抛异常。
        if (pos > size()) {
            throw std::out_of_range("sstring::replace out of range");
        }

        // 实际删除长度最多为剩余正文长度。
        if (n1 > size() - pos) {
            n1 = size() - pos;
        }

        // 等长替换无需改变布局或移动后缀。
        if (n1 == n2) {
            // 零长度时跳过复制，使空源指针可用于删除。
            if (n2) {
                std::copy(s, s + n2, begin() + pos);
            }
            return *this;
        }
        // 长度变化时按净增减量准备新结果。
        basic_sstring ret(initialized_later(), size() + n2 - n1);
        char_type* p= ret.begin();
        // 先复制被替换区间之前的内容。
        std::copy(begin(), begin() + pos, p);
        p += pos;
        // 有新内容时填入空出的区间。
        if (n2) {
            std::copy(s, s + n2, p);
        }
        p += n2;
        // 跳过原来删除的字节，把剩余后缀接到新内容之后。
        std::copy(begin() + pos + n1, end(), p);
        // 完整结果构造好后再替换当前存储。
        *this = std::move(ret);
        return *this;
    }

    // 迭代器版本以两段距离决定能否原地覆盖，输入迭代器需可相减。
    template <class InputIterator>
    basic_sstring& replace (const_iterator i1, const_iterator i2,
            InputIterator first, InputIterator last) {
        // 检查目标起点和终点下界，区间顺序仍需调用者保证。
        if (i1 < begin() || i1 > end() || i2 < begin()) {
            throw std::out_of_range("sstring::replace out of range");
        }
        // 终点超过正文时只替换到末尾。
        if (i2 > end()) {
            i2 = end();
        }

        // 两段等长时直接写回当前对象的可写字符区。
        if (i2 - i1 == last - first) {
            //in place replacement
            std::copy(first, last, const_cast<char_type*>(i1));
            return *this;
        }
        // 长度不同时另建容纳前缀、新区间和后缀的结果。
        basic_sstring ret(initialized_later(), size() + (last - first) - (i2 - i1));
        char_type* p = ret.begin();
        // 每次沿用上次复制的尾后位置，避免各段重叠。
        p = std::copy(cbegin(), i1, p);
        p = std::copy(first, last, p);
        std::copy(i2, cend(), p);
        // 移动替换后不能再使用旧区间指针。
        *this = std::move(ret);
        return *this;
    }

    // 删除区间后返回新存储中紧接删除位置的迭代器。
    iterator erase(iterator first, iterator last) {
        // 先保存相对偏移，替换可能切换内联和外部表示。
        size_t pos = first - begin();
        // 用空输入替换整个待删除范围。
        replace(pos, last - first, nullptr, 0);
        // 从新的首地址恢复后继位置。
        return begin() + pos;
    }

    /**
     * Inserts additional characters into the string right before
     * the character indicated by p.
     */
    // 把插入位置视作长度为零的待替换区间。
    template <class InputIterator>
    void insert(const_iterator p, InputIterator beg, InputIterator end) {
        replace(p, p, beg, end);
    }

    /**
     *  Returns a read/write reference to the data at the last
     *  element of the string.
     *  This function shall not be called on empty strings.
     */
    // 非空时返回最后一个正文字符的可写引用。
    reference
    back() noexcept {
        return operator[](size() - 1);
    }

    /**
     *  Returns a  read-only (constant) reference to the data at the last
     *  element of the string.
     *  This function shall not be called on empty strings.
     */
    // 只读访问也要求长度非零，避免下标下溢。
    const_reference
    back() const noexcept {
        return operator[](size() - 1);
    }

    // 从指定位置复制出独立子串。
    basic_sstring substr(size_t from, size_t len = npos)  const {
        // 起点等于长度可生成空串，超过长度则报错。
        if (from > size()) {
            throw std::out_of_range("sstring::substr out of range");
        }
        // 限制请求长度到剩余字符数，默认长度按此截断。
        if (len > size() - from) {
            len = size() - from;
        }
        // 空结果直接构造空串。
        if (len == 0) {
            return "";
        }
        // 按裁剪后的长度复制，结果不借用原存储。
        return { str() + from , len };
    }

    // 只读访问先检查下标，末尾终止符不属于正文。
    const char_type& at(size_t pos) const {
        if (pos >= size()) {
            throw std::out_of_range("sstring::at out of range");
        }
        return *(str() + pos);
    }

    // 取得可写引用前同样拒绝尾后位置。
    char_type& at(size_t pos) {
        if (pos >= size()) {
            throw std::out_of_range("sstring::at out of range");
        }
        return *(str() + pos);
    }

    // 外部表示的标记为负，只有内联长度零才表示空串。
    bool empty() const noexcept {
        return u.internal.size == 0;
    }
    // 归还外部资源并恢复可立即重用的空串。
    void reset() noexcept {
        // 改写联合体之前必须先释放仍由它保存的外部地址。
        if (is_external()) {
            std::free(u.external.str);
        }
        // 同时恢复内联标记和首字节终止符。
        u.internal.size = 0;
        u.internal.str[0] = '\0';
    }

    // 按字典序比较两个完整字符串。
    int compare(const basic_sstring& x) const noexcept {
        // 只比较双方都有的字节，防止越过较短一方。
        auto n = traits_type::compare(begin(), x.begin(), std::min(size(), x.size()));
        // 首个不同字节已决定顺序时直接返回。
        if (n != 0) {
            return n;
        }
        // 公共前缀相同则较短者在前，长度也相同才相等。
        if (size() < x.size()) {
            return -1;
        } else if (size() > x.size()) {
            return 1;
        } else {
            return 0;
        }
    }

    // 将当前串的一段与另一整串比较，无需构造临时子串。
    int compare(size_t pos, size_t sz, const basic_sstring& x) const {
        // 超出末尾的起始位置不能形成有效子区间。
        if (pos > size()) {
            throw std::out_of_range("pos larger than string size");
        }

        // 先裁剪可用区间，再按两侧较短长度比较。
        sz = std::min(size() - pos, sz);
        auto n = traits_type::compare(begin() + pos, x.begin(), std::min(sz, x.size()));
        // 区间内存在差异时无需再比较长度。
        if (n != 0) {
            return n;
        }
        // 公共部分相同后按有效子区间长度判定先后。
        if (sz < x.size()) {
            return -1;
        } else if (sz > x.size()) {
            return 1;
        } else {
            return 0;
        }
    }

    // 整体交换表示和所有权，短串与长串也可直接互换。
    void swap(basic_sstring& x) noexcept {
        contents tmp;
        tmp = x.u;
        x.u = u;
        u = tmp;
    }
    // 返回借用的空结尾地址，内嵌零字节仍需配合长度读取。
    const char_type* c_str() const {
        return str();
    }
    // 只读遍历从当前布局的首字节开始。
    const char_type* begin() const { return str(); }
    // 尾后位置落在终止符处，遍历不包含它。
    const char_type* end() const { return str() + size(); }
    // 显式请求只读首地址。
    const char_type* cbegin() const { return str(); }
    // 只读区间也按实际长度确定终点。
    const char_type* cend() const { return str() + size(); }
    // 可写遍历直接修改持有的字符区。
    char_type* begin() { return str(); }
    // 可写区间的终点同样排除终止字节。
    char_type* end() { return str() + size(); }
    // 先比较长度，长度相同才逐字节检查内容。
    bool operator==(const basic_sstring& x) const {
        return size() == x.size() && std::equal(begin(), end(), x.begin());
    }
    // 与相等判断共用完全相同的字节范围。
    bool operator!=(const basic_sstring& x) const {
        return !operator==(x);
    }
    // 以字典序比较的符号供有序容器排序。
    bool operator<(const basic_sstring& x) const {
        return compare(x) < 0;
    }
    // 两串拼接只构造一个按总长度准备的结果。
    basic_sstring operator+(const basic_sstring& x) const {
        basic_sstring ret(initialized_later(), size() + x.size());
        // 先填左串，右串紧接其后，双方终止符都不复制。
        std::copy(begin(), end(), ret.begin());
        std::copy(x.begin(), x.end(), ret.begin() + size());
        return ret;
    }
    // 先生成完整拼接值，再以移动赋值替换原串。
    basic_sstring& operator+=(const basic_sstring& x) {
        return *this = *this + x;
    }
    // 可写下标没有边界检查，由调用方保证位置有效。
    char_type& operator[](size_type pos) {
        return str()[pos];
    }
    // 只读下标直接访问当前存储。
    const char_type& operator[](size_type pos) const {
        return str()[pos];
    }
    // 视图只借用地址和长度，原串销毁或换存储后不能继续依赖它。
    operator std::basic_string_view<char_type, traits_type>() const {
		return std::basic_string_view<char_type, traits_type>(str(), size());
    }
    // 允许外部转换入口调用内部按类型选择的重载。
    template <typename string_type, typename T>
    friend inline string_type to_sstring(T value);
};
// 为各长度类型提供对应的未命中常量定义。
template <typename char_type, typename Size, Size max_size>
constexpr Size basic_sstring<char_type, Size, max_size>::npos;

// 左侧按带终止符的字符数组处理，右侧按实际长度处理。
template <typename char_type, typename size_type, size_type Max, size_type N>
inline
basic_sstring<char_type, size_type, Max>
operator+(const char(&s)[N], const basic_sstring<char_type, size_type, Max>& t) {
    using sstring = basic_sstring<char_type, size_type, Max>;
    // don't copy the terminating NUL character
    // 只为两段正文及结果自己的终止符留空间。
    sstring ret(typename sstring::initialized_later(), N-1 + t.size());
    // 用第一次复制返回的位置承接右串。
    auto p = std::copy(std::begin(s), std::end(s)-1, ret.begin());
    std::copy(t.begin(), t.end(), p);
    return ret;
}

// 字符数组约定最后一字节为终止符，计算拼接长度时扣除。
template <size_t N>
static inline
size_t str_len(const char(&s)[N]) { return N - 1; }

// 复制数组从首地址开始。
template <size_t N>
static inline
const char* str_begin(const char(&s)[N]) { return s; }

// 数组复制的尾后位置排除末尾空字符。
template <size_t N>
static inline
const char* str_end(const char(&s)[N]) { return str_begin(s) + str_len(s); }

// 短字符串的复制区间从当前表示的首字节开始。
template <typename char_type, typename size_type, size_type max_size>
static inline
const char_type* str_begin(const basic_sstring<char_type, size_type, max_size>& s) { return s.begin(); }

// 用正文尾后位置界定要拼接的区间。
template <typename char_type, typename size_type, size_type max_size>
static inline
const char_type* str_end(const basic_sstring<char_type, size_type, max_size>& s) { return s.end(); }

// 直接采用短字符串存储的长度，无需查找空字符。
template <typename char_type, typename size_type, size_type max_size>
static inline
size_type str_len(const basic_sstring<char_type, size_type, max_size>& s) { return s.size(); }

// 递归合计各段内容长度，供一次性分配。
template <typename First, typename Second, typename... Tail>
static inline
size_t str_len(const First& first, const Second& second, const Tail&... tail) {
    return str_len(first) + str_len(second, tail...);
}

// 让通用交换调用使用成员的整体布局交换。
template <typename char_type, typename size_type, size_type max_size>
inline
void swap(basic_sstring<char_type, size_type, max_size>& x,
          basic_sstring<char_type, size_type, max_size>& y) noexcept
{
    return x.swap(y);
}

// 按长度写入流，正文中的空字符不会提前截断输出。
template <typename char_type, typename size_type, size_type max_size, typename char_traits>
inline
std::basic_ostream<char_type, char_traits>&
operator<<(std::basic_ostream<char_type, char_traits>& os,
        const basic_sstring<char_type, size_type, max_size>& s) {
    return os.write(s.begin(), s.size());
}

// 借助标准字符串的流提取规则读取一个字段。
template <typename char_type, typename size_type, size_type max_size, typename char_traits>
inline
std::basic_istream<char_type, char_traits>&
operator>>(std::basic_istream<char_type, char_traits>& is,
        basic_sstring<char_type, size_type, max_size>& s) {
    std::string tmp;
    // 先读入临时值，再将其复制到短字符串，流状态由调用方检查。
    is >> tmp;
    s = tmp;
    return is;
}

namespace std {

// 按内容视图计算哈希，结果不依赖字符存放在堆上还是对象内。
template <typename char_type, typename size_type, size_type max_size>
struct hash<basic_sstring<char_type, size_type, max_size>> {
    size_t operator()(const basic_sstring<char_type, size_type, max_size>& s) const {
		using traits_type = std::char_traits<char_type>;
		return std::hash<std::basic_string_view<char_type,traits_type>>()(s);
    }
};

}

// 没有剩余片段时返回最终写入位置。
static inline
char* copy_str_to(char* dst) {
    return dst;
}

// 每次复制一段正文，把尾后位置传给下一段。
template <typename Head, typename... Tail>
static inline
char* copy_str_to(char* dst, const Head& head, const Tail&... tail) {
    return copy_str_to(std::copy(str_begin(head), str_end(head), dst), tail...);
}

// 按总长度构造拼接结果，避免多次追加反复分配。
template <typename String = sstring, typename... Args>
static String make_sstring(Args&&... args)
{
    // 先准备最终布局和终止符，再按参数顺序填满正文。
    String ret(sstring::initialized_later(), str_len(args...));
    copy_str_to(ret.begin(), args...);
    return ret;
}

// 按输入类型分派到内部转换函数。
template <typename string_type, typename T>
inline string_type to_sstring(T value) {
    return sstring::to_sstring<string_type>(value);
}


// encode/decode
// 为内联和外部表示提供统一的连续缓冲区编码。
template <typename Char, typename Size, Size Max>
struct denc_traits<basic_sstring<Char, Size, Max>> {
private:
  // 保留模板长度类型，它也决定线上长度前缀的宽度。
  using value_type = basic_sstring<Char, Size, Max>;
public:
  // 向通用编码器声明该字符串有专用实现。
  static constexpr bool supported = true;
  // 编码布局不依赖协商特性位。
  static constexpr bool featured = false;
  // 编码所需空间随实际内容长度变化。
  static constexpr bool bounded = false;

  // 累加长度前缀和正文字节数，不为内存中的终止符计费。
  static void bound_encode(const value_type& s, size_t& p, uint64_t f=0) {
    p += sizeof(Size) + s.size();
  }

  // 外层已提供长度时只追加正文，省去重复的长度字段。
  static void encode_nohead(const value_type& s,
                            buffer::list::contiguous_appender& p)
  {
    auto len = s.size();
    // 空串不追加任何字节，非空串按显式长度保留内嵌零值。
    if (len) {
      p.append(reinterpret_cast<const char*>(s.c_str()), len);
    }
  }

  // 按外层给出的字节数从连续缓冲区复制出独立字符串。
  static void decode_nohead(size_t len, value_type& s,
                            buffer::ptr::const_iterator& p)
  {
    // 读取前先释放旧值，后续取数失败也不会恢复原串。
    s.reset();
    // 零长度时保持空串且不推进正文游标。
    if (len) {
      // 取得推进前的地址并前移指定字节数，追加操作将内容复制到本串。
      s.append(reinterpret_cast<const Char*>(p.get_pos_add(len)), len);
    }
  }

  // 自带长度的格式先编码模板指定宽度的计数。
  static void encode(const value_type& s,
                     buffer::list::contiguous_appender& p,
                     uint64_t f=0)
  {
    // 内存长度转换回构造时已检查的长度类型。
    Size len = (Size)(s.size());
    // 通过通用整数编码写入长度，即使空串也保留该字段。
    ::denc(len, p);
    // 非空时紧跟实际内容，省略终止符和存储方式标志。
    if (len) {
      p.append(reinterpret_cast<const char*>(s.c_str()), len);
    }
  }

  // 先取长度再按无头格式读取正文，游标最终指向下一字段。
  static void decode(value_type& s,
                     buffer::ptr::const_iterator& p,
                     uint64_t f=0)
  {
    Size len;
    // 长度读取成功后才进入重置旧值的路径。
    ::denc(len, p);
    // 复用按长度读取的逻辑，由内容大小重新选择存储布局。
    decode_nohead(len, s, p);
  }
};

#if 0 /* XXX conflicts w/Ceph types.h */
template <typename T>
inline
std::ostream& operator<<(std::ostream& os, const std::vector<T>& v) {
    bool first = true;
    os << "{";
    for (auto&& elem : v) {
        if (!first) {
            os << ", ";
        } else {
            first = false;
        }
        os << elem;
    }
    os << "}";
    return os;
}
#endif

#endif /* SSTRING_HH_ */
