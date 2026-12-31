// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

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
#ifndef CEPH_BUFFER_H
#define CEPH_BUFFER_H

#if defined(__linux__) || defined(__FreeBSD__)
#include <stdlib.h>
#endif
#include <limits.h>

#ifndef _XOPEN_SOURCE
# define _XOPEN_SOURCE 600
#endif

#include <stdio.h>
#include <sys/uio.h>

#if defined(__linux__)	// For malloc(2).
#include <malloc.h>
#endif

#include <inttypes.h>
#include <stdint.h>
#include <string.h>

#if !defined(__CYGWIN__) && !defined(_WIN32)
# include <sys/mman.h>
#endif

#include <iosfwd>
#include <list>
#include <memory>
#include <vector>
#include <string>
#if __cplusplus >= 201703L
#include <string_view>
#endif // __cplusplus >= 201703L

#include <exception>
#include <type_traits>

#include "page.h"
#include "crc32c.h"
#include "buffer_fwd.h"


#ifdef __CEPH__
# include "include/ceph_assert.h"
#else
# include <assert.h>
#endif

#include "inline_memory.h"

#define CEPH_BUFFER_API

#ifdef WITH_CRIMSON
namespace seastar {
template <typename T> class temporary_buffer;
namespace net {
class packet;
}
}
#endif // WITH_CRIMSON
class deleter;

template<typename T> class DencDumper;

namespace ceph {

// 空删除器只让包装具备移动语义，离开作用域不会释放指针。
template <class T>
struct nop_delete {
  void operator()(T*) {}
};

// This is not unique_ptr-like smart pointer! It just signalizes ownership
// but DOES NOT manage the resource. It WILL LEAK if not manually deleted.
// It's rather a replacement for raw pointer than any other smart one.
//
// Considered options:
//  * unique_ptr with custom deleter implemented in .cc (would provide
//    the non-zero-cost resource management),
//  * GSL's owner<T*> (pretty neat but would impose an extra depedency),
//  * unique_ptr with nop deleter,
//  * raw pointer (doesn't embed ownership enforcement - std::move).
// 工厂把待接管的分配交给视图，丢弃这个返回值会泄漏底层对象。
template <class T>
struct unique_leakable_ptr : public std::unique_ptr<T, ceph::nop_delete<T>> {
  using std::unique_ptr<T, ceph::nop_delete<T>>::unique_ptr;
};

namespace buffer CEPH_BUFFER_API {
inline namespace v15_2_0 {

/// Actual definitions in common/error_code.h
// 缓冲异常的公共基类便于上层统一捕获。
struct error;
// 分配器无法取得所需存储时报告分配失败。
struct bad_alloc;
// 请求读写位置超过可用字节时抛出边界异常。
struct end_of_buffer;
// 长度或版本等输入内容不符合格式时可报告解析失败。
struct malformed_input;
// 将负的系统错误返回值转为通用错误类别下的异常。
struct error_code;

  /// count of cached crc hits (matching input)
  int get_cached_crc();
  /// count of cached crc hits (mismatching input, required adjustment)
  int get_cached_crc_adjusted();
  /// count of crc cache misses
  int get_missed_crc();
  /// enable/disable tracking of cached crcs
  void track_cached_crc(bool b);

  /*
   * an abstract raw buffer.  with a reference count.
   */
  // 底层分配保存整块容量和所有视图共享的引用计数。
  class raw;
  // 使用与 free 配对的内存来源。
  class raw_malloc;
  // 仅包装外部地址，销毁包装不会延长或终结外部存储的寿命。
  class raw_static;
  // 独立保存按指定边界分配的数据区。
  class raw_posix_aligned;
  // 手动对齐时另存原始地址，释放时不能使用偏移后的地址。
  class raw_hack_aligned;
  // 现有析构实现没有释放传入的字符数组。
  class raw_claimed_char;
  class raw_unshareable; // diagnostic, unshareable char buffer
  // 合并分配数据区与底层管理对象，链节点仍可单独分配。
  class raw_combined;
  // 供零区间复用的专用底层类型。
  class raw_zeros;
  // 随包装保存调用者交付的清理器。
  class raw_claim_buffer;


  /*
   * named constructors
   */
  // 复制指定字节形成独立分配，源地址随后可失效。
  ceph::unique_leakable_ptr<raw> copy(const char *c, unsigned len);
  // 申请指定字节数，不承诺初始内容为零。
  ceph::unique_leakable_ptr<raw> create(unsigned len);
  // 分配后用同一个字节填满数据区。
  ceph::unique_leakable_ptr<raw> create(unsigned len, char c);
  // 将期望的统计池传给对齐分配路径。
  ceph::unique_leakable_ptr<raw> create_in_mempool(unsigned len, int mempool);
  // 包装已有字符数组，调用方不能据此推断会执行数组删除。
  ceph::unique_leakable_ptr<raw> claim_char(unsigned len, char *buf);
  // 新建由底层对象负责调用 free 的缓冲。
  ceph::unique_leakable_ptr<raw> create_malloc(unsigned len);
  // 接管可用 free 释放的地址，调用方不得再次释放。
  ceph::unique_leakable_ptr<raw> claim_malloc(unsigned len, char *buf);
  // 借用外部内存，所有切片使用结束前地址必须有效。
  ceph::unique_leakable_ptr<raw> create_static(unsigned len, char *buf);
  // 按字节指定地址对齐要求，长度仍由首个参数决定。
  ceph::unique_leakable_ptr<raw> create_aligned(unsigned len, unsigned align);
  // 合并分配分支使用指定池，独立对齐分支未传递池编号。
  ceph::unique_leakable_ptr<raw> create_aligned_in_mempool(unsigned len, unsigned align, int mempool);
  // 让数据起点落在页边界，长度可以不是整页。
  ceph::unique_leakable_ptr<raw> create_page_aligned(unsigned len);
  // 请求小于一页时按分配单元对齐，否则按页对齐。
  ceph::unique_leakable_ptr<raw> create_small_page_aligned(unsigned len);
  // 将清理器随地址移入包装，最后一个视图释放后才销毁包装。
  ceph::unique_leakable_ptr<raw> claim_buffer(unsigned len, char *buf, deleter del);

// 跨核传递须保留归还所属核的机制，本地版本要求析构仍在原核。
#ifdef WITH_CRIMSON
  /// create a raw buffer to wrap seastar cpu-local memory, using foreign_ptr to
  /// make it safe to share between cpus
  ceph::unique_leakable_ptr<buffer::raw> create(seastar::temporary_buffer<char>&& buf);
  /// create a raw buffer to wrap seastar cpu-local memory, without the safety
  /// of foreign_ptr. the caller must otherwise guarantee that the buffer ptr is
  /// destructed on this cpu
  ceph::unique_leakable_ptr<buffer::raw> create_local(seastar::temporary_buffer<char>&& buf);
#endif

  /*
   * a buffer pointer.  references (a subsequence of) a raw buffer.
   */
  // 用一份底层引用描述连续区间，复制视图后对字节的修改仍可相互看见。
  class CEPH_BUFFER_API ptr {
    friend class list;
  protected:
    // 空视图可没有分配，持有时由释放路径归还这一份引用。
    raw *_raw;
    // 起点从整块首地址起算，长度只统计当前视图可见的字节。
    unsigned _off, _len;
  private:

    // 先摘下指针，独占或递减到零时删除底层对象，随后不能再依赖其存储。
    void release();

    // 单段游标借用父视图，遍历期间不能让父视图失效或改变范围。
    template<bool is_const>
    class iterator_impl {
      // 用父视图恢复浅拷贝所需的相对位置。
      const ptr *bp;     ///< parent ptr
      // 记录加过初始偏移的地址，供统计本次遍历消耗量。
      const char *start; ///< starting pointer into bp->c_str()
      // 指向下一次读取的首字节。
      const char *pos;   ///< pointer into bp->c_str()
      // 缓存可读区间的尾后地址，不能在此处解引用。
      const char *end_ptr;   ///< pointer to bp->end_c_str()
      // 深拷贝模式让返回片段脱离原始数据的生命周期。
      const bool deep;   ///< if true, do not allow shallow ptr copies

      // 调用者须提供有效起点，构造时直接把偏移加到视图首地址。
      iterator_impl(typename std::conditional<is_const, const ptr*, ptr*>::type p,
		    size_t offset, bool d)
	: bp(p),
	  start(p->c_str() + offset),
	  pos(start),
	  end_ptr(p->end_c_str()),
	  deep(d)
      {}

      friend class ptr;

    public:
      // 只读游标对外提供常量字节指针。
      using pointer = typename std::conditional<is_const, const char*, char *>::type;
      // 取出旧位置并消费指定字节，推进失败时不返回旧地址。
      pointer get_pos_add(size_t n) {
	auto r = pos;
	*this += n;
	return r;
      }
      // 根据游标的复制策略取得下一段连续数据。
      ptr get_ptr(size_t len) {
	// 深拷贝先检查推进范围，再复制到独立分配。
	if (deep) {
	  return buffer::copy(get_pos_add(len), len);
	} else {
	  // 切片偏移相对父视图计算，不能直接用本次遍历的消耗量。
	  size_t off = pos - bp->c_str();
	  // 先推进并检查尾界，再让新视图持有同一底层对象。
	  *this += len;
	  return ptr(*bp, off, len);
	}
      }

      // 越过尾后位置会抛出异常，推进操作不会自动恢复原位置。
      iterator_impl& operator+=(size_t len);

      // 借用当前地址供解码器记录字段起点。
      const char *get_pos() {
	return pos;
      }
      // 返回可读范围上界，供版本化解码检查声明长度。
      const char *get_end() {
	return end_ptr;
      }

      // 只计算自构造以来前进的字节，不含起始偏移。
      size_t get_offset() {
	return pos - start;
      }

      // 恰好消费完整个视图时到达结束位置。
      bool end() const {
	return pos == end_ptr;
      }
    };

  public:
    // 两种游标由父视图的常量性选择。
    using const_iterator = iterator_impl<true>;
    using iterator = iterator_impl<false>;

    // 默认状态没有底层对象，不能直接取数据地址。
    ptr() : _raw(nullptr), _off(0), _len(0) {}
    // 从工厂接收整块分配并建立首份引用。
    ptr(ceph::unique_leakable_ptr<raw> r);
    // 按给定字节数创建覆盖整块的新视图。
    // cppcheck-suppress noExplicitConstructor
    ptr(unsigned l);
    // 复制外部字节，调用者仍管理原地址。
    ptr(const char *d, unsigned l);
    // 复制区间并增加引用，不复制数据。
    ptr(const ptr& p);
    // 移走原引用，源对象不再负责释放它。
    ptr(ptr&& p) noexcept;
    // 相对原视图起点取子区间，范围必须落在原视图内。
    ptr(const ptr& p, unsigned o, unsigned l);
    // 沿用原偏移和长度但接管新的分配，调用方须确保容量足够。
    ptr(const ptr& p, ceph::unique_leakable_ptr<raw> r);
    // 先增加源引用再释放旧引用，允许两者指向同一分配。
    ptr& operator= (const ptr& p);
    // 释放原内容后接收源引用，移出方不再持有数据。
    ptr& operator= (ptr&& p) noexcept;
    // 析构只归还当前这份引用，其余切片可以继续使用。
    ~ptr() {
      // BE CAREFUL: this destructor is called also for hypercombined ptr_node.
      // After freeing underlying raw, `*this` can become inaccessible as well!
      release();
    }

    // 是否持有分配与可见长度是否为零是两个条件。
    bool have_raw() const { return _raw ? true:false; }

    // 连同偏移和长度一起交换归属，引用总数不变。
    void swap(ptr& other) noexcept;

    // 从视图内指定字节开始，默认允许取共享切片。
    iterator begin(size_t offset=0) {
      return iterator(this, offset, false);
    }
    // 只读遍历同样可共享数据，常量性不等于深拷贝。
    const_iterator begin(size_t offset=0) const {
      return const_iterator(this, offset, false);
    }
    // 从首字节取得只读游标。
    const_iterator cbegin() const {
      return begin();
    }
    // 强制取出的片段自有数据，适合不能保留输入存储的解码。
    const_iterator begin_deep(size_t offset=0) const {
      return const_iterator(this, offset, true);
    }

    // misc
    // 用低位掩码检查视图首地址，要求对齐值为非零的二次幂。
    bool is_aligned(unsigned align) const {
      return ((uintptr_t)c_str() & (align-1)) == 0;
    }
    // 即使底层按页分配，切片起点也可能偏离页界。
    bool is_page_aligned() const { return is_aligned(CEPH_PAGE_SIZE); }
    // 按非零粒度检查可见长度是否为整数倍。
    bool is_n_align_sized(unsigned align) const
    {
      return (length() % align) == 0;
    }
    // 只检查视图长度是否为整页字节数，不检查起址。
    bool is_n_page_sized() const { return is_n_align_sized(CEPH_PAGE_SIZE); }
    // 有分配且前后任一侧未覆盖整块时才是局部视图。
    bool is_partial() const {
      return have_raw() && (start() > 0 || end() < raw_length());
    }

    // 无底层对象时返回匿名池编号。
    int get_mempool() const;
    // 迁移的是整块的统计归属，其他视图也会看到变化。
    void reassign_to_mempool(int pool);
    // 已有明确归属的块不会被重新认领。
    void try_assign_to_mempool(int pool);

    // accessors
    // 取视图首地址，二进制数据不保证以零字节结束。
    const char *c_str() const;
    // 直接写入会影响其他视图，指针访问本身不清除校验缓存。
    char *c_str();
    // 返回最后一个可见字节之后的位置。
    const char *end_c_str() const;
    // 尾后地址仅在仍有余量时才能用于追加。
    char *end_c_str();
    // 返回可见字节数，不包含前缀和空闲尾部。
    unsigned length() const { return _len; }
    // 为按容器大小读取长度的调用方提供同一数值。
    unsigned size() const { return length(); }
    // 返回相对底层分配的字节偏移。
    unsigned offset() const { return _off; }
    // 区间起点包含在视图内，空区间除外。
    unsigned start() const { return _off; }
    // 区间终点使用底层坐标且不包含在视图内。
    unsigned end() const { return _off + _len; }
    // 从整块容量扣除前缀和可见区，无分配时余量为零。
    unsigned unused_tail_length() const;
    // 下标从视图首字节开始计数。
    const char& operator[](unsigned n) const;
    // 可写引用直接指向共享字节，不触发写时复制。
    char& operator[](unsigned n);

    // 绕过切片偏移取得整块首地址。
    const char *raw_c_str() const;
    // 整块长度也包括当前视图没有覆盖的区域。
    unsigned raw_length() const;
    // 引用数是读取时的快照，不能据此排除随后出现的新引用。
    int raw_nref() const;

    // 先检查源区间，越界抛出异常，否则复制到调用方准备的空间。
    void copy_out(unsigned o, unsigned l, char *dest) const;

    // 统计整块中本视图未覆盖的字节，其他切片仍可能使用它们。
    unsigned wasted() const;

    // 先比较公共前缀的字节，相同时再按长度判序。
    int cmp(const ptr& o) const;
    // 快速路径只识别专用零块，普通缓冲即使全零也会返回假。
    /// is_zero_fast() is a variant aware about deduplicated zeros.
    /// In Tentacle it shall NOT be used by anybody except ECBackend.
    bool is_zero_fast() const;
    // 检查当前区间实际内容是否全为零。
    bool is_zero() const;

    // modifiers
    // 单独检查偏移不超过容量，调用者还须保证加上长度后仍在块内。
    void set_offset(unsigned o) {
#ifdef __CEPH__
      ceph_assert(raw_length() >= o);
#else
      assert(raw_length() >= o);
#endif
      _off = o;
    }
    // 只改变可见长度，非零起点时还需自行扣除前缀。
    void set_length(unsigned l) {
#ifdef __CEPH__
      ceph_assert(raw_length() >= l);
#else
      assert(raw_length() >= l);
#endif
      _len = l;
    }

    // 追加一个字节须有尾部余量，返回更新后的底层结束偏移。
    unsigned append(char c);
    // 原地复制指定字节并延长视图，空间不足时不会扩容。
    unsigned append(const char *p, unsigned l);
#if __cplusplus >= 201703L
    inline unsigned append(std::string_view s) {
      return append(s.data(), s.length());
    }
#endif // __cplusplus >= 201703L
    // 覆写已有区间，默认使整块校验缓存失效，关闭时由调用方负责一致性。
    void copy_in(unsigned o, unsigned l, const char *src, bool crc_reset = true);
    // 将整个可见区清零，保留视图边界。
    void zero(bool crc_reset = true);
    // 只清零指定子区间，同样可选择是否清除旧校验。
    void zero(unsigned o, unsigned l, bool crc_reset = true);
    // 从当前末尾写入零并延长视图，须预先留足空间。
    unsigned append_zeros(unsigned l);

// 转交临时缓冲时左值保留一份引用，右值把原引用移交给清理器。
#ifdef WITH_CRIMSON
    /// create a temporary_buffer, copying the ptr as its deleter
    operator seastar::temporary_buffer<char>() &;
    /// convert to temporary_buffer, stealing the ptr as its deleter
    operator seastar::temporary_buffer<char>() &&;
#endif // WITH_CRIMSON

  };


  // 侵入式单链只需后继指针，根哨兵无需携带实际数据。
  struct ptr_hook {
    // 可经常量位置更新链接，字节内容不参与改链。
    mutable ptr_hook* next;

    // 普通节点的后继由插入操作填写。
    ptr_hook() = default;
    // 显式传入后继可让空链的根指回自身。
    ptr_hook(ptr_hook* const next)
      : next(next) {
    }
  };

  // 链接与数据视图共处一个节点，摘链和释放数据引用是两个步骤。
  class ptr_node : public ptr_hook, public ptr {
  public:
    // 克隆时分配独立节点以便改链，底层字节仍共享。
    struct cloner {
      ptr_node* operator()(const ptr_node& clone_this);
    };
    // 统一处理从链中移除或尚未移交的节点。
    struct disposer {
      void operator()(ptr_node* const delete_this) {
	// 先辨别是否处于底层对象的内嵌槽，当前实现禁止这种布局。
	if (!__builtin_expect(dispose_if_hypercombined(delete_this), 0)) {
	  // 独立节点通过删除触发基类析构，归还其数据引用。
	  delete delete_this;
	}
      }
    };

    // 默认析构沿用视图的引用释放规则。
    ~ptr_node() = default;

    // 接管工厂返回的分配，挂链前由带删除器的指针持有节点。
    static std::unique_ptr<ptr_node, disposer>
    create(ceph::unique_leakable_ptr<raw> r) {
      return create_hypercombined(std::move(r));
    }
    // 先分配指定容量，再交给相同的节点构造路径。
    static std::unique_ptr<ptr_node, disposer>
    create(const unsigned l) {
      return create_hypercombined(buffer::create(l));
    }
    // 其余构造参数转交视图，可据此复制、移动或截取片段。
    template <class... Args>
    static std::unique_ptr<ptr_node, disposer>
    create(Args&&... args) {
      return std::unique_ptr<ptr_node, disposer>(
	new ptr_node(std::forward<Args>(args)...));
    }

    // 这里只声明内嵌节点复制入口，普通克隆走独立节点分配。
    static ptr_node* copy_hypercombined(const ptr_node& copy_this);

  private:
    friend list;

    // 只初始化数据视图，链接在进入目标链时重新设置。
    template <class... Args>
    ptr_node(Args&&... args) : ptr(std::forward<Args>(args)...) {
    }
    // 按默认复制构造取得另一份底层引用。
    ptr_node(const ptr_node&) = default;

    // 禁止通过赋值或交换单独替换链中节点，避免链表计数脱节。
    ptr& operator= (const ptr& p) = delete;
    ptr& operator= (ptr&& p) noexcept = delete;
    ptr_node& operator= (const ptr_node& p) = delete;
    ptr_node& operator= (ptr_node&& p) noexcept = delete;
    void swap(ptr& other) noexcept = delete;
    void swap(ptr_node& other) noexcept = delete;

    // 用节点地址与内嵌槽地址判断是否需要单独删除。
    static bool dispose_if_hypercombined(ptr_node* delete_this);
    // 当前实现用普通分配创建节点，名称不代表已启用内嵌存储。
    static std::unique_ptr<ptr_node, disposer> create_hypercombined(
      ceph::unique_leakable_ptr<raw> r);
  };
  /*
   * list - the useful bit!
   */

  // 按节点顺序呈现一条逻辑字节流，链结构和追加位置的并发修改须由外层协调。
  class CEPH_BUFFER_API list {
  public:
    // this the very low-level implementation of singly linked list
    // ceph::buffer::list is built on. We don't use intrusive slist
    // of Boost (or any other 3rd party) to save extra dependencies
    // in our public headers.
    // 自带根哨兵的侵入式单链只维护链接，字节数和节点数由外层维护。
    class buffers_t {
      // _root.next can be thought as _head
      // 根的后继指向首节点，空链时指回根本身。
      ptr_hook _root;
      // 缓存末节点以便常数时间尾插，空链时同样指向根。
      ptr_hook* _tail;

    public:
      // 此游标每步跨过一个节点，区别于外层逐字节遍历。
      template <class T>
      class buffers_iterator {
	// 按节点的常量性保存链接地址，根也可作为结束位置。
	typename std::conditional<
	  std::is_const<T>::value, const ptr_hook*, ptr_hook*>::type cur;
	template <class U> friend class buffers_iterator;
      public:
	// 以节点为单位提供前向迭代器所需的类型。
	using value_type = T;
	using reference = typename std::add_lvalue_reference<T>::type;
	using pointer = typename std::add_pointer<T>::type;
	using difference_type = std::ptrdiff_t;
	using iterator_category = std::forward_iterator_tag;

	// 可从实际节点或哨兵的链接地址构造位置。
	template <class U>
	buffers_iterator(U* const p)
	  : cur(p) {
	}
	// copy constructor
	// 同类型复制只保存位置，不增加底层引用。
	buffers_iterator(const buffers_iterator<T>& other)
	  : cur(other.cur) {
	}
	// converting constructor, from iterator -> const_iterator only
	// 允许可写位置转为只读位置，反向转换会丢失常量限定。
	template <class U, typename std::enable_if<
	    std::is_const<T>::value && !std::is_const<U>::value, int>::type = 0>
	buffers_iterator(const buffers_iterator<U>& other)
	  : cur(other.cur) {
	}
	// 默认构造后须先绑定有效位置才能遍历。
	buffers_iterator() = default;

	// 只有实际节点才含视图，不能把结束哨兵作为数据解引用。
	T& operator*() const {
	  return *reinterpret_cast<T*>(cur);
	}
	// 取当前节点地址供访问其长度和字节区间。
	T* operator->() const {
	  return reinterpret_cast<T*>(cur);
	}

	// 顺着单链进入下一个节点，经过尾节点后到达根。
	buffers_iterator& operator++() {
	  cur = cur->next;
	  return *this;
	}
	// 后置递增保留旧位置，允许调用者在前进后销毁原节点。
	buffers_iterator operator++(int) {
	  const auto temp(*this);
	  ++*this;
	  return temp;
	}

	// 赋值只替换游标指向的链接。
	template <class U>
	buffers_iterator& operator=(buffers_iterator<U>& other) {
	  cur = other.cur;
	  return *this;
	}

	// 以节点地址判断位置，即使共享数据也可能是不同节点。
	bool operator==(const buffers_iterator& rhs) const {
	  return cur == rhs.cur;
	}
	// 不等判断沿用链接身份比较。
	bool operator!=(const buffers_iterator& rhs) const {
	  return !(*this==rhs);
	}
      };

      // 为常量链与可写链分别暴露节点游标和引用。
      typedef buffers_iterator<const ptr_node> const_iterator;
      typedef buffers_iterator<ptr_node> iterator;

      typedef const ptr_node& const_reference;
      typedef ptr_node& reference;

      // 首尾都落在本链的根上，首次插入无需另设空指针分支。
      buffers_t()
        : _root(&_root),
	  _tail(&_root) {
      }
      // 禁止直接复制链接，复制整链需逐节点克隆。
      buffers_t(const buffers_t&) = delete;
      // 移动空链时替换哨兵地址，非空时直接接管首尾节点。
      buffers_t(buffers_t&& other)
	: _root(other._root.next == &other._root ? &_root : other._root.next),
	  _tail(other._tail == &other._root ? &_root : other._tail) {
	// 将源恢复成自环，防止清理源时遍历已转移的节点。
	other._root.next = &other._root;
	other._tail = &other._root;

	// 尾节点必须回到新根，否则遍历会越过目标链。
	_tail->next = &_root;
      }
      // 移动赋值前先释放目标原有节点。
      buffers_t& operator=(buffers_t&& other) {
	// 自移时不能先清空待接收的链。
	if (&other != this) {
	  clear_and_dispose();
	  // 清空后交换使源接收空链。
	  swap(other);
	}
	return *this;
      }

      // 尾插接管独立节点，先让它指向结束哨兵。
      void push_back(reference item) {
	item.next = &_root;
	// this updates _root.next when called on empty
	// 空链时旧尾就是根，这一步同时建立首链接。
	_tail->next = &item;
	_tail = &item;
      }

      // 头插先接住旧首节点，再让根指向新节点。
      void push_front(reference item) {
	item.next = _root.next;
	_root.next = &item;
	// 只有原链为空时才同时改尾。
	_tail = _tail == &_root ? &item : _tail;
      }

      // *_after
      // 摘下指定位置的后继并返回下一位置，调用者仍负责被摘节点的释放。
      iterator erase_after(const_iterator it) {
	// 传入位置必须有可摘除的实际后继。
	const auto* to_erase = it->next;

	// 绕过目标节点，删除首项时保持根指向新的首项。
	it->next = to_erase->next;
	_root.next = _root.next == to_erase ? to_erase->next : _root.next;
	// 移除末项后前驱成为新尾，删除唯一节点时退回根。
	_tail = _tail == to_erase ? (ptr_hook*)&*it : _tail;
	return it->next;
      }

      // 在指定前驱后接入节点，先保存原后继以免断链。
      void insert_after(const_iterator it, reference item) {
	item.next = it->next;
	it->next = &item;
	// 以结束哨兵为前驱等同头插，原尾为前驱时还需更新尾指针。
	_root.next = it == end() ? &item : _root.next;
	_tail = const_iterator(_tail) == it ? &item : _tail;
      }

      // 将另一条链的全部节点接到末尾，双方必须是不同的链。
      void splice_back(buffers_t& other) {
	// 空源没有可移交的节点，保留当前尾链接。
	if (other.empty()) {
	  return;
	}

	// 先让源尾接入目标哨兵，再把目标旧尾接到源首。
	other._tail->next = &_root;
	// will update root.next if empty() == true
	_tail->next = other._root.next;
	_tail = other._tail;

	// 重置源的两个入口，后续析构不会重复释放已移交节点。
	other._root.next = &other._root;
	other._tail = &other._root;
      }

      // 节点数为零才是空链，预留的零长度节点仍算节点。
      bool empty() const { return _tail == &_root; }

      // 只读遍历从根的后继开始。
      const_iterator begin() const {
	return _root.next;
      }
      // 用根充当第一个节点的前驱，便于删除首项。
      const_iterator before_begin() const {
	return &_root;
      }
      // 只读遍历以根作为终止标记。
      const_iterator end() const {
	return &_root;
      }
      // 可写遍历同样跳过根本身。
      iterator begin() {
	return _root.next;
      }
      // 插入首项时可直接用此位置作为前驱。
      iterator before_begin() {
	return &_root;
      }
      // 最后一个可写节点的后继就是结束位置。
      iterator end() {
	return &_root;
      }

      // 非空链才能从根的后继取得首节点。
      reference front() {
	return reinterpret_cast<reference>(*_root.next);
      }
      // 通过尾缓存直接访问末节点，要求链非空。
      reference back() {
	return reinterpret_cast<reference>(*_tail);
      }
      // 只读首项仍借用链中节点，摘链后不能继续依赖它。
      const_reference front() const {
	return reinterpret_cast<const_reference>(*_root.next);
      }
      // 只读末项不一定是外层用于追加数据的节点。
      const_reference back() const {
	return reinterpret_cast<const_reference>(*_tail);
      }

      // 克隆之前清除目标旧链，源必须独立于目标。
      void clone_from(const buffers_t& other) {
	clear_and_dispose();
	// 按源顺序复制每个视图，分离链接但保留共享数据。
	for (auto& node : other) {
	  ptr_node* clone = ptr_node::cloner()(node);
	  // 新节点的后继由目标链重新填写。
	  push_back(*clone);
	}
      }
      // 释放全部节点并恢复可再次插入的空链。
      void clear_and_dispose() {
        ptr_node::disposer dispose;
        // 每轮在销毁当前节点前先读出后继，避免访问已释放的链接。
        for (auto it = begin(), e = end(); it != e; /* nop */) {
          auto& node = *it++;
          // 删除节点时一并减少它持有的底层引用。
          dispose(&node);
        }
        // 释放完成后重置尾和首链接，二者都指向本地根。
        _tail = &_root;
        _root.next = _tail;
      }
      // 摘链并销毁后继，返回值可直接继续遍历。
      iterator erase_after_and_dispose(iterator it) {
	// 先保留待删地址，改链后原前驱已无法找到它。
	auto* to_dispose = &*std::next(it);
	auto ret = erase_after(it);
	// 链接修复后才能安全销毁节点。
	ptr_node::disposer()(to_dispose);
	return ret;
      }

      // 交换首尾链接时根本身不移动，空链引用必须指回各自的根。
      void swap(buffers_t& other) {
	// 暂存旧首链接，供另一方接收。
	const auto copy_root = _root;
	_root.next = \
	  other._root.next == &other._root ? &this->_root : other._root.next;
	other._root.next = \
	  copy_root.next == &_root ? &other._root : copy_root.next;

	// 交换尾指针时同样区分实际节点和哨兵。
	const auto copy_tail = _tail;
	_tail = other._tail == &other._root ? &this->_root : other._tail;
	other._tail = copy_tail == &_root ? &other._root : copy_tail;

	// 分别闭合两条链，避免尾部仍连到对方。
	_tail->next = &_root;
	other._tail->next = &other._root;
      }
    };

    // 外层可写游标在通用读取能力上增加跨段覆写。
    class iterator;

  private:
    // my private bits
    // 拥有所有节点，顺序决定逻辑字节偏移。
    buffers_t _buffers;

    // track bufferptr we can modify (especially ::append() to). Not all bptrs
    // bufferlist holds have this trait -- if somebody ::push_back(const ptr&),
    // he expects it won't change.
    // 指向可继续使用的追加区，插入共享片段后它可能已不在链尾。
    ptr_node* _carriage;
    // 分别缓存逻辑字节数与节点数，预留空节点只增加后者。
    unsigned _len, _num;

    // 字节游标同步保存全局和段内位置，跨段时扣除走完的片段长度。
    template <bool is_const>
    class CEPH_BUFFER_API iterator_impl {
    protected:
      // 由同一常量限定选择父链、节点容器及节点游标的访问权限。
      typedef typename std::conditional<is_const,
					const list,
					list>::type bl_t;
      typedef typename std::conditional<is_const,
					const buffers_t,
					buffers_t >::type list_t;
      typedef typename std::conditional<is_const,
					typename buffers_t::const_iterator,
					typename buffers_t::iterator>::type list_iter_t;
      // 借用父链，用于查询逻辑总长和比较位置归属。
      bl_t* bl;
      // 缓存父链的节点容器地址，父链移动后不能沿用旧游标。
      list_t* ls;  // meh.. just here to avoid an extra pointer dereference..
      // 定位当前片段，读尽后指向根哨兵。
      list_iter_t p;
      // 从整条链起点累计已前进的字节数。
      unsigned off; // in bl
      // 相对当前片段首字节的偏移，换段后重新从零计算。
      unsigned p_off;   // in *p
      friend class iterator_impl<true>;

    public:
      // 对外以单字节为遍历单位，节点边界对读者透明。
      using iterator_category = std::forward_iterator_tag;
      using value_type = typename std::conditional<is_const, const char, char>::type;
      using difference_type = std::ptrdiff_t;
      using pointer = typename std::add_pointer<value_type>::type;
      using reference = typename std::add_lvalue_reference<value_type>::type;

      // constructor.  position.
      // 默认游标未绑定父链，不能查询剩余长度。
      iterator_impl()
	: bl(0), ls(0), off(0), p_off(0) {}
      // 从链首推进到给定的全局字节偏移。
      iterator_impl(bl_t *l, unsigned o=0);
      // 已知节点位置时直接构造，调用者保证两种偏移相互对应。
      iterator_impl(bl_t *l, unsigned o, list_iter_t ip, unsigned po)
	: bl(l), ls(&bl->_buffers), p(ip), off(o), p_off(po) {}
      // 从可写游标保留同一节点和两级偏移。
      iterator_impl(const list::iterator& i);

      /// get current iterator offset in buffer::list
      // 返回全局偏移，解码器可据此记录字段起点。
      unsigned get_off() const { return off; }

      /// get number of bytes remaining from iterator position to the end of the buffer::list
      // 剩余量包含后续所有节点，不能据此推断当前段连续可读的长度。
      unsigned get_remaining() const { return bl->length() - off; }

      /// true if iterator is at the end of the buffer::list
      // 以节点游标是否到哨兵判断结束。
      bool end() const {
	return p == ls->end();
	//return off == bl->length();
      }
      // 从链首重新定位，参数是绝对字节位置。
      void seek(unsigned o);
      // 读取当前字节而不推进，到末尾时抛出边界异常。
      char operator*() const;
      // 跨过完整片段后保留段内余量，越界时节点位置可能已经改变。
      iterator_impl& operator+=(unsigned o);
      // 前进一个字节，必要时跳到下一片段。
      iterator_impl& operator++();
      // 返回当前段尚未消费的共享切片，到末尾时无法取得。
      ptr get_current_ptr() const;
      // 只比较底层分配身份，不要求偏移或长度相同。
      bool is_pointing_same_raw(const ptr& other) const;

      // 返回借用的父链，供需要结合全局偏移的操作使用。
      bl_t& get_bl() const { return *bl; }

      // copy data out.
      // note that these all _append_ to dest!
      // 按段复制到外部地址，输入不足时之前复制的前缀不会回滚。
      void copy(unsigned len, char *dest);
      // deprecated, use copy_deep()
      // 旧接口按深拷贝处理，新代码应显式选择复制策略。
      void copy(unsigned len, ptr &dest) __attribute__((deprecated));
      // 非零请求分配独立连续区，零长度请求保持目标原状。
      void copy_deep(unsigned len, ptr &dest);
      // 当前段能容纳时共享，否则分配连续区并跨段复制。
      void copy_shallow(unsigned len, ptr &dest);
      // 逐段把共享子区间追加到目标链，同时推进源游标。
      void copy(unsigned len, list &dest);
      // 逐段追加到字符串，已有内容保留在前面。
      void copy(unsigned len, std::string &dest);
      // 字节向量先调整到目标长度，再从下标零开始填充。
      template<typename A>
      void copy(unsigned len, std::vector<uint8_t,A>& u8v) {
        u8v.resize(len);
        // 输入不足时向量已经改变大小，调用者不能当作完整结果。
        copy(len, (char*)u8v.data());
      }

      // 将当前位置到链尾的字节复制追加到目标。
      void copy_all(list &dest);

      // get a pointer to the currenet iterator position, return the
      // number of bytes we can read from that position (up to want),
      // and advance the iterator by that amount.
      // 最多借出当前段剩余部分，按实际返回量推进，末尾可返回零。
      size_t get_ptr_and_advance(size_t want, const char **p);

      /// calculate crc from iterator position
      // 按剩余量截断请求，跨段累积校验并推进游标。
      uint32_t crc32c(size_t length, uint32_t crc);

      // 两个位置相等要求同属一条链且全局偏移相同。
      friend bool operator==(const iterator_impl& lhs,
			     const iterator_impl& rhs) {
	return &lhs.get_bl() == &rhs.get_bl() && lhs.get_off() == rhs.get_off();
      }
      // 不同链即使指向相同底层字节也视为不同位置。
      friend bool operator!=(const iterator_impl& lhs,
			     const iterator_impl& rhs) {
	return &lhs.get_bl() != &rhs.get_bl() || lhs.get_off() != rhs.get_off();
      }
    };

  public:
    // 只读字节游标用于跨段解析输入。
    typedef iterator_impl<true> const_iterator;

    // 可写游标只覆盖现有范围，不会自动扩展链。
    class CEPH_BUFFER_API iterator : public iterator_impl<false> {
    public:
      // 未绑定的游标需先赋予实际位置。
      iterator() = default;
      // 按全局偏移选择起写位置。
      iterator(bl_t *l, unsigned o=0);
      // 已知段及段内位置时省去从头查找。
      iterator(bl_t *l, unsigned o, list_iter_t ip, unsigned po);
      // copy data in
      // 逐段覆写并按开关使校验失效，目的链过短时已写前缀仍然存在。
      void copy_in(unsigned len, const char *src, bool crc_reset = true);
      // 源片段耗尽或达到指定字节数即停止，源过短不会自动补零。
      void copy_in(unsigned len, const list& otherl);
    };

    // 预留结果借用数据地址和两级长度计数器，使用期间不能重建链。
    struct reserve_t {
      // 首个尚未计入长度的可写字节。
      char* bp_data;
      // 回填当前节点增加的可见字节数。
      unsigned* bp_len;
      // 同步更新整条链的逻辑长度。
      unsigned* bl_len;
    };

    // 先按编码上界取得连续区，再按实际推进量分批计入链长。
    class contiguous_appender {
      // 目标链必须活到写入器完成最后一次结算。
      ceph::bufferlist& bl;
      // 保存本轮起点及长度指针，插入共享段后需要重新获取。
      ceph::bufferlist::reserve_t space;
      // 下一可写地址，直接写入只推进它而不立即更新链长。
      char* pos;
      // 开启后也把传入的缓冲内容复制进预留区。
      bool deep;

      /// running count of bytes appended that are not reflected by @pos
      // 累计绕过连续区、直接挂到目标链的字节数。
      size_t out_of_band_offset = 0;

      // 预留量必须覆盖所有直接写入，后续推进不会逐次检查容量。
      contiguous_appender(bufferlist& bl, size_t len, bool d)
	: bl(bl),
	  // 尾部不足时新建空节点，已有余量时可复用原分配。
	  space(bl.obtain_contiguous_space(len)),
	  pos(space.bp_data),
	  deep(d) {
      }

      // 结算自上次刷新以来的连续写入量，不涉及文件或网络提交。
      void flush_and_continue() {
	const size_t l = pos - space.bp_data;
	// 同一增量同时计入节点和整链，保证两级长度一致。
	*space.bp_len += l;
	*space.bl_len += l;
	// 把结算起点移到当前位置，重复刷新不会重复计数。
	space.bp_data = pos;
      }

      friend class list;
      template<typename Type> friend class ::DencDumper;

    public:
      // 析构也会结算已推进的前缀，异常退出不提供回滚。
      ~contiguous_appender() {
	flush_and_continue();
      }

      // 供版本头回填时补上指针差无法表示的共享片段长度。
      size_t get_out_of_band_offset() const {
	return out_of_band_offset;
      }
      // 从不重叠的源复制字节，实际长度留待刷新时统计。
      void append(const char* __restrict__ p, size_t l) {
	maybe_inline_memcpy(pos, p, l, 16);
	pos += l;
      }
      // 先留出一段供调用方直接写入，返回推进前的首地址。
      char *get_pos_add(size_t len) {
	char *r = pos;
	pos += len;
	return r;
      }
      // 提供当前位置供保存回填点或计算已写字节。
      char *get_pos() const {
	return pos;
      }

      // 追加单个视图时按复制策略决定是否沿用其分配。
      void append(const bufferptr& p) {
	const auto plen = p.length();
	// 空片段无需刷新或改动节点链接。
	if (!plen) {
	  return;
	}
	// 深拷贝占用预留区，后续写入紧接复制的字节。
	if (deep) {
	  append(p.c_str(), plen);
	} else {
	  // 先结算前缀，再挂共享片段，确保下一字段排在片段之后。
	  flush_and_continue();
	  bl.append(p);
	  // 重新取得追加区的计数器，原分配的剩余空间可由新尾节点引用。
	  space = bl.obtain_contiguous_space(0);
	  // 共享字节未推进连续地址，须另计其长度。
	  out_of_band_offset += plen;
	}
      }
      // 整链追加与单段追加使用同一复制策略。
      void append(const bufferlist& l) {
	if (deep) {
	  // 深拷贝按源链顺序填充预留区，消除源节点边界。
	  for (const auto &p : l._buffers) {
	    append(p.c_str(), p.length());
	  }
	} else {
	  // 浅拷贝先提交已写长度，再复制链接并共享各段。
	  flush_and_continue();
	  bl.append(l);
	  // 更新后续结算目标，单独记录整条外接链的字节数。
	  space = bl.obtain_contiguous_space(0);
	  out_of_band_offset += l.length();
	}
      }

      // 合计外接字节和本轮尚未结算的字节，不含之前已刷新的连续前缀。
      size_t get_logical_offset() const {
	return out_of_band_offset + (pos - space.bp_data);
      }
    };

    // 默认允许挂接共享片段，要求整组实际连续时需开启深拷贝。
    contiguous_appender get_contiguous_appender(size_t len, bool deep=false) {
      return contiguous_appender(*this, len, deep);
    }

    // 回填器只保存游标，预留洞的长度在创建时已经计入链长。
    class contiguous_filler {
      friend buffer::list;
      // 借用预留区地址，不持有底层引用或结束界限。
      char* pos;

      // 只有链表能用实际洞口初始化回填位置。
      contiguous_filler(char* const pos) : pos(pos) {}

    public:
      // 空回填器在获得有效地址前不可写。
      contiguous_filler() : pos(nullptr) {}
      // 跳过已由外部填写的字节，调用者负责不越过洞尾。
      void advance(const unsigned len) {
	pos += len;
      }
      // 原地覆盖预留字节并推进，不再次增加链长。
      void copy_in(const unsigned len, const char* const src) {
	memcpy(pos, src, len);
	advance(len);
      }
      // 允许调用者直接填写剩余区间。
      char* c_str() {
        return pos;
      }
    };
    // The contiguous_filler is supposed to be not costlier than a single
    // pointer. Keep it dumb, please.
    // 限制回填器只付出一个地址的存储成本。
    static_assert(sizeof(contiguous_filler) == sizeof(char*),
		  "contiguous_filler should be no costlier than pointer");

    // 优先使用已有尾部，新申请的数据区才按页对齐。
    class page_aligned_appender {
      // 借用接收数据的链，实际节点归该链所有。
      bufferlist& bl;
      // 以字节保存一次补充空间的最低分配量。
      unsigned min_alloc;

      // 将调用者指定的最少页数换算为字节。
      page_aligned_appender(list *l, unsigned min_pages)
	: bl(*l),
	  min_alloc(min_pages * CEPH_PAGE_SIZE) {
      }

      // 按页向上取整并满足最小容量，新节点初始可见长度为零。
      void _refill(size_t len);

      // 普通复制和补零共用先消耗尾部、再分配余量的策略。
      template <class Func>
      void _append_common(size_t len, Func&& impl_f) {
	// 第一轮最多使用当前追加区剩余的字节。
	const auto free_in_last = bl.get_append_buffer_unused_tail_length();
	const auto first_round = std::min(len, free_in_last);
	// 有可用尾部时才调用写入操作。
	if (first_round) {
	  impl_f(first_round);
	}
	// no C++17 for the sake of the C++11 guarantees of librados, sorry.
	// 扣掉第一轮已写量，避免恰好写满时再申请一页。
	const auto second_round = len - first_round;
	if (second_round) {
	  // 先为全部余量补足空间，再执行第二轮写入。
	  _refill(second_round);
	  impl_f(second_round);
	}
      }

      friend class list;

    public:
      // 挂接已有链时保留原片段，不强制重排其对齐方式。
      void append(const bufferlist& l) {
	bl.append(l);
	// 让后续追加位置落在新挂片段之后。
	bl.obtain_contiguous_space(0);
      }

      void refill() {
        _refill(min_alloc);
      }

      // 从外部地址复制，回调在两轮之间保留源位置。
      void append(const char* buf, size_t entire_len) {
	 _append_common(entire_len,
			[buf, this] (const size_t chunk_len) mutable {
	  bl.append(buf, chunk_len);
	  // 移过本轮已经复制的前缀，避免第二轮重复取数。
	  buf += chunk_len;
	});
      }

      // 按同一分段规则在链尾补足零字节。
      void append_zero(size_t entire_len) {
	_append_common(entire_len, [this] (const size_t chunk_len) {
	  bl.append_zero(chunk_len);
	});
      }

      // 按源链偏移复制至目标尾部，源不足时只追加能遍历到的部分。
      void substr_of(const list& bl, unsigned off, unsigned len) {
	// 逐段将全局起点折算成首个命中片段的局部偏移。
	for (const auto& bptr : bl.buffers()) {
	  // 整段位于起点之前时扣掉段长继续查找。
	  if (off >= bptr.length()) {
	    off -= bptr.length();
	    continue;
	  }
	  // 每段最多复制剩余请求量，长度耗尽后不会再追加有效字节。
	  const auto round_size = std::min(bptr.length() - off, len);
	  append(bptr.c_str() + off, round_size);
	  // 后续片段从头读取，只保留尚未满足的长度。
	  len -= round_size;
	  off = 0;
	}
      }
    };

    // 最小分配量默认一页，创建写入器本身不分配数据页。
    page_aligned_appender get_page_aligned_appender(unsigned min_pages=1) {
      return page_aligned_appender(this, min_pages);
    }

  private:
    // always_empty_bptr has no underlying raw but its _len is always 0.
    // This is useful for e.g. get_append_buffer_unused_tail_length() as
    // it allows to avoid conditionals on hot paths.
    // 无可用追加区时共用这个空节点，查询尾部余量得到零。
    static ptr_node always_empty_bptr;
    // 按请求补充分配并把新节点设为下一次追加位置。
    ptr_node& refill_append_space(const unsigned len);

    // for page_aligned_appender; never ever expose this publicly!
    // carriage / append_buffer is just an implementation's detail.
    // 仅内部写入器可直接取得追加视图，外部改长会绕过整链计数。
    ptr& get_append_buffer() {
      return *_carriage;
    }

    // 取得可供多个零区间引用的底层零块。
    ptr always_zeroed_bptr();

  public:
    // cons/des
    // 空链初始化不分配数据，首次写入再取得空间。
    list()
      : _carriage(&always_empty_bptr),
        _len(0),
        _num(0) {
    }
    // 预留构造保持可见长度为零，但可能已含一个节点。
    // cppcheck-suppress noExplicitConstructor
    // cppcheck-suppress noExplicitConstructor
    list(unsigned prealloc)
      : _carriage(&always_empty_bptr),
        _len(0),
        _num(0) {
      // 只有现有尾部余量不足才追加预留节点。
      reserve(prealloc);
    }

    // 复制长度和节点数，追加位置重置以免两条链共用空闲尾部。
    list(const list& other)
      : _carriage(&always_empty_bptr),
        _len(other._len),
        _num(other._num) {
      // 克隆节点链接，保留对原字节的共享引用。
      _buffers.clone_from(other._buffers);
    }

    // 移动时节点地址不变，可连同原追加指针一起接收。
    list(list&& other) noexcept
      : _buffers(std::move(other._buffers)),
        _carriage(other._carriage),
        _len(other._len),
        _num(other._num) {
      // 源链已移交节点，只需恢复空链计数和追加状态。
      other.clear();
    }

    // 逐个销毁节点，底层数据由最后一个引用归还。
    ~list() {
      _buffers.clear_and_dispose();
    }

    // 复制赋值替换整条链，保留源链内容。
    list& operator= (const list& other) {
      // 自赋值时不能清除作为复制来源的节点。
      if (this != &other) {
        // 先断开旧追加位置，克隆操作会释放旧节点。
        _carriage = &always_empty_bptr;
        _buffers.clone_from(other._buffers);
        // 用源链的两级计数匹配新链接。
        _len = other._len;
        _num = other._num;
      }
      return *this;
    }
    // 移动赋值先由节点容器清理旧链，再接收源的追加状态。
    list& operator= (list&& other) noexcept {
      _buffers = std::move(other._buffers);
      _carriage = other._carriage;
      _len = other._len;
      _num = other._num;
      // 清空移出方，避免继续使用已经移走的追加区。
      other.clear();
      return *this;
    }

    // 去重底层分配后扣除逻辑长度，重叠切片可能低估闲置量。
    uint64_t get_wasted_space() const;
    // 计入零长度预留节点，不能用节点数代替有效字节数。
    unsigned get_num_buffers() const { return _num; }
    // 借用首节点，调用者须保证节点链非空。
    const ptr_node& front() const { return _buffers.front(); }
    // 末节点可能只是空预留区，不一定含有最后一个有效字节。
    const ptr_node& back() const { return _buffers.back(); }

    // 取末节点的池作为分配参考，空链返回匿名池。
    int get_mempool() const;
    // 逐段迁移底层分配的记账归属。
    void reassign_to_mempool(int pool);
    // 仅迁移仍属匿名池的块，避免覆盖已有归属。
    void try_assign_to_mempool(int pool);

    // 查询指定追加区的剩余容量，即使它暂时不在链尾。
    size_t get_append_buffer_unused_tail_length() const {
      return _carriage->unused_tail_length();
    }

    // 以只读方式逐段访问，避免合并整条链。
    const buffers_t& buffers() const { return _buffers; }
    // 直接改链不会自动同步外层长度、节点数和追加位置。
    buffers_t& mut_buffers() { return _buffers; }
    // 交换节点时连同计数及追加指针一起转移。
    void swap(list& other) noexcept;

    // 返回已结算的逻辑长度，未刷新的写入器仍可能持有新字节。
    unsigned length() const {
#if 0
      // DEBUG: verify _len
      unsigned len = 0;
      for (std::list<ptr>::const_iterator it = _buffers.begin();
	   it != _buffers.end();
	   it++) {
	len += (*it).length();
      }
#ifdef __CEPH__
      ceph_assert(len == _len);
#else
      assert(len == _len);
#endif // __CEPH__
#endif
      return _len;
    }
    // 容器大小按可见字节计。
    unsigned size() const { return length(); }

    // 按字节流比较内容，允许两条链的分段方式不同。
    bool contents_equal(const buffer::list& other) const;
    // 与指定长度的外部连续区域比较，无需字符串终止符。
    bool contents_equal(const void* other, size_t length) const;

    // 仅非空单节点链的首地址等于给定地址时才命中。
    bool is_provided_buffer(const char *dst) const;
    // 逐段核对起始地址的对齐条件。
    bool is_aligned(unsigned align) const;
    // 检查所有片段起点是否位于页边界。
    bool is_page_aligned() const;
    // 每一段长度都须为指定粒度的整数倍。
    bool is_n_align_sized(unsigned align) const;
    // 整链总长为整页仍不足以说明各段均为整页。
    bool is_n_page_sized() const;
    // 分开指定每段长度和起始地址的对齐要求。
    bool is_aligned_size_and_memory(unsigned align_size,
				    unsigned align_memory) const;

    // 逐段检查实际字节，遇到非零内容即可结束。
    bool is_zero() const;

    // modifiers
    // 恢复空链前先取消可能指向待删节点的追加指针。
    void clear() noexcept {
      _carriage = &always_empty_bptr;
      // 释放各节点引用后把逻辑长度和节点数同时归零。
      _buffers.clear_and_dispose();
      _len = 0;
      _num = 0;
    }
    // 复制非空视图到独立节点，保留原追加区。
    void push_back(const ptr& bp) {
      // 零长度视图不作为普通数据节点加入。
      if (bp.length() == 0)
	return;
      // 节点挂链后由链表负责销毁，并分别累计字节和节点。
      _buffers.push_back(*ptr_node::create(bp).release());
      _len += bp.length();
      _num += 1;
    }
    // 移动非空视图时接管其引用。
    void push_back(ptr&& bp) {
      // 空视图直接返回，源对象不会被移动。
      if (bp.length() == 0)
	return;
      // 在源视图被移走前取得长度并计入整链。
      _len += bp.length();
      _num += 1;
      _buffers.push_back(*ptr_node::create(std::move(bp)).release());
      // 移入普通视图后取消原追加位置。
      _carriage = &always_empty_bptr;
    }
    // 禁止直接挂接裸节点引用，避免同一链接同时属于两条链。
    void push_back(const ptr_node&) = delete;
    void push_back(ptr_node&) = delete;
    void push_back(ptr_node&&) = delete;
    // 接管完整节点时允许它只提供预留空间。
    void push_back(std::unique_ptr<ptr_node, ptr_node::disposer> bp) {
      // 记录新追加区，并把零长度节点也计入节点总数。
      _carriage = bp.get();
      _len += bp->length();
      _num += 1;
      // 交出独占指针后由链表清理节点。
      _buffers.push_back(*bp.release());
    }
    // 裸指针无法表达移交，须使用工厂返回的所有权包装。
    void push_back(raw* const r) = delete;
    // 接收整块分配并让新尾节点承担后续追加。
    void push_back(ceph::unique_leakable_ptr<raw> r) {
      _buffers.push_back(*ptr_node::create(std::move(r)).release());
      _carriage = &_buffers.back();
      // 以新建视图的可见长度更新总量。
      _len += _buffers.back().length();
      _num += 1;
    }

    // 原地清零全部片段，其他共享视图也能看到修改。
    void zero();
    // 从全局偏移跨段清零指定字节数。
    void zero(unsigned o, unsigned l);

    // 至多一个节点才算连续，空链也满足条件。
    bool is_contiguous() const;
    // 合并有效数据到单个新节点，空链则清除预留节点。
    void rebuild();
    // 传入与总长度匹配的新节点承接复制，完成后释放旧链并使校验失效。
    void rebuild(std::unique_ptr<ptr_node, ptr_node::disposer> nb);
    // 让段长和首地址共用同一对齐粒度，返回是否发生重建。
    bool rebuild_aligned(unsigned align);
    // max_buffers = 0 mean don't care _buffers.size(), other
    // must make _buffers.size() <= max_buffers after rebuilding.
    // 按两种粒度选择需合并的片段，非零节点上限还参与调整目标段长。
    bool rebuild_aligned_size_and_memory(unsigned align_size,
					 unsigned align_memory,
					 unsigned max_buffers = 0);
    // 以页大小同时约束段长和起址。
    bool rebuild_page_aligned();

    // 预留至少指定字节的连续尾部余量，不增加逻辑长度。
    void reserve(size_t prealloc);

    // 旧式接管接口通过移动赋值替换当前内容。
    [[deprecated("in favor of operator=(list&&)")]] void claim(list& bl) {
      *this = std::move(bl);
    }
    // 整链移到当前尾部并清空源，调用者须避免自己拼接自己。
    void claim_append(list& bl);
    // 临时链也走同一套摘链和计数移交流程。
    void claim_append(list&& bl) {
      claim_append(bl);
    }

    // copy with explicit volatile-sharing semantics
    // 共享字节时重建节点链接，不继承源链的可写尾部。
    void share(const list& bl)
    {
      // 排除自共享，避免清空源数据。
      if (this != &bl) {
        clear();
	// 逐个克隆节点，使双方能够独立调整分段。
	for (const auto& bp : bl._buffers) {
          _buffers.push_back(*ptr_node::create(bp).release());
        }
        // 完整复制所有节点后沿用源的字节数和节点数。
        _len = bl._len;
        _num = bl._num;
      }
    }

#ifdef WITH_CRIMSON
    /// convert the bufferlist into a network packet
    operator seastar::net::packet() &&;
#endif

    // 从指定逻辑偏移创建可写字节游标。
    iterator begin(size_t offset=0) {
      return iterator(this, offset);
    }
    // 直接用缓存长度和根哨兵构造尾后位置，省去遍历。
    iterator end() {
      return iterator(this, _len, _buffers.end(), 0);
    }

    // 只读链按全局偏移定位首个待解析字节。
    const_iterator begin(size_t offset=0) const {
      return const_iterator(this, offset);
    }
    // 显式要求只读访问时复用常量起点构造。
    const_iterator cbegin(size_t offset=0) const {
      return begin(offset);
    }
    // 只读结束位置同样记录完整链长和零段内偏移。
    const_iterator end() const {
      return const_iterator(this, _len, _buffers.end(), 0);
    }

    // 追加单字节，必要时补充空间或重接原追加区。
    void append(char c);
    // 复制指定字节，已有尾部空间不足时可分两次写入。
    void append(const char *data, unsigned len);
    // 按字符串实际长度复制，保留内嵌零字节。
    void append(std::string s) {
      append(s.data(), s.length());
    }
// 数组重载按完整数组大小追加，指针重载按首个零字节截断，视图和向量按显式长度复制。
#if __cplusplus >= 201703L
    // To forcibly disambiguate between string and string_view in the
    // case of arrays
    template<std::size_t N>
    void append(const char (&s)[N]) {
      append(s, N);
    }
    void append(const char* s) {
      append(s, strlen(s));
    }
    void append(std::string_view s) {
      append(s.data(), s.length());
    }
    template<typename A>
    void append(const std::vector<uint8_t,A>& u8v) {
      append((const char *)u8v.data(), u8v.size());
    }
#endif // __cplusplus >= 201703L
    // 非空视图按引用共享底层分配。
    void append(const ptr& bp);
    // 移动追加将非空源的引用交给新节点。
    void append(ptr&& bp);
    // 子区间与尾段同属一块且首尾相邻时可直接延长尾段。
    void append(const ptr& bp, unsigned off, unsigned len);
    // 按源顺序增加独立节点并共享数据，源链须与目标分离。
    void append(const list& bl);
    /// append each non-empty line from the stream and add '\n',
    /// so a '\n' will be added even the stream does not end with EOL.
    ///
    /// For example, if the stream contains "ABC\n\nDEF", "ABC\nDEF\n" is
    /// actually appended.
    // 按行追加时跳过空行，并为每个非空行补换行符。
    void append(std::istream& in);
    // 立即将连续洞计入长度，后续可用返回的游标回填字段。
    contiguous_filler append_hole(unsigned len);
    // 在可写尾部补零，不足部分另行分配。
    void append_zero(unsigned len);
    // 专用路径反复引用同一零块，使用方不能假定零区间可独立覆写。
    /// append_zero2() is a temporary, short-living variant that deduplicates zeros.
    /// In Tentacle it shall NOT be used by anybody except ECBackend.
    /// In future release it will likely replace the append_zero() variant but
    /// other changes at the interface are needed to make the transition safe.
    void append_zero2(unsigned len);
    // 在链首插入新分配的零区间。
    void prepend_zero(unsigned len);

    // 取得未计长的连续空间和计数器，余量足够但位置落后时另挂尾部视图。
    reserve_t obtain_contiguous_space(const unsigned len);

    /*
     * get a char
     */
    // 全局下标达到链长时抛出边界异常，返回的引用依赖原分配仍然有效。
    const char& operator[](unsigned n) const;
    // 空数据返回空指针，首段未覆盖全部内容时会重建链。
    char *c_str();
    // 逐段复制出拥有独立存储的字符串。
    std::string to_str() const;

    // 先检查源区间，再清空目标并分享切片，源目标须分开。
    void substr_of(const list& other, unsigned off, unsigned len);

    // funky modifer
    // 从链中移走指定区间，可选地交给另一条链接收。
    void splice(unsigned off, unsigned len, list *claim_by=0 /*, bufferlist& replace_with */);
    // 从逻辑偏移起向输出流写指定字节。
    void write(int off, int len, std::ostream& out) const;

    // 将本链内容转成编码文本后追加到参数链。
    void encode_base64(list& o);
    // 从参数链解码并追加到本链，格式错误时抛出异常。
    void decode_base64(list& o);

    // 按片段顺序输出原始字节，无需先重建。
    void write_stream(std::ostream &out) const;
    void hexdump(std::ostream &out, bool trailing_newline = true) const;
    // 按文件偏移读取，超过文件尾的请求会截短，成功返回零。
    ssize_t pread_file(const char *fn, uint64_t off, uint64_t len, std::string *error);
    // 读取文件并追加，提前遇到文件尾可能只留下警告。
    int read_file(const char *fn, std::string *error);
    // 读取非负时按实际字节数挂链，负值返回时临时节点自动释放。
    ssize_t read_fd(int fd, size_t len);
    // 从套接字接收，失败不挂接临时缓冲。
    ssize_t recv_fd(int fd, size_t len);
    // 打开文件后写出整链，调用者通过返回值检查错误。
    int write_file(const char *fn, int mode=0644);
    // 按文件描述符当前位置写出，失败前可能已有部分字节写出。
    int write_fd(int fd) const;
    // 以指定文件偏移为写入起点，偏移按字节计。
    int write_fd(int fd, uint64_t offset) const;
    // 将分段内容发送到给定描述符，调用方仍负责其生命周期。
    int send_fd(int fd) const;
    // 单批向量要求节点数不超过系统上限，向量本身不持有数据引用。
    template<typename VectorT>
    void prepare_iov(VectorT *piov) const {
#ifdef __CEPH__
      ceph_assert(_num <= IOV_MAX);
#else
      assert(_num <= IOV_MAX);
#endif
      // 为每个节点保留一项，预留节点也可能产生零长度项。
      piov->resize(_num);
      unsigned n = 0;
      // 按链序借出片段地址与可见长度，使用完成前须保留对应存储。
      for (auto& p : _buffers) {
	(*piov)[n].iov_base = (void *)p.c_str();
	(*piov)[n].iov_len = p.length();
	++n;
      }
    }

    // 单批分散读写描述，记录在整条逻辑流中的范围。
    struct iovec_t {
      // 该批首字节相对链首的偏移。
      uint64_t offset;
      // 本批各向量项的字节数之和。
      uint64_t length;
      // 保存地址和长度描述，不复制实际负载。
      std::vector<iovec> iov;
    };
    // 多批向量按字节流顺序排列。
    using iov_vec_t = std::vector<iovec_t>;
    // 每批至多容纳系统允许的项数，恰好整批时结果可能有空尾批。
    iov_vec_t prepare_iovs() const;

    // 按链序传递校验种子，相同底层区间命中时可按新种子修正结果。
    uint32_t crc32c(uint32_t crc) const;
    // 直接改写共享字节后可逐段废弃底层缓存。
    void invalidate_crc();

    // These functions return a bufferlist with a pointer to a single
    // static buffer. They /must/ not outlive the memory they
    // reference.
    // 只包装指定内存范围，调用者维持地址有效。
    static list static_from_mem(char* c, size_t l);
    // 按首个零字节确定借用长度，不含终止符。
    static list static_from_cstring(char* c);
    // 借用字符串当前存储，扩容或销毁可能使地址失效。
    static list static_from_string(std::string& s);
  };

} // inline namespace v15_2_0

  /*
   * efficient hash of one or more bufferlists
   */

  // 对多条链按更新顺序累积同一份校验状态。
  class hash {
    // 保存上轮结果作为下轮输入，共享实例的更新需要外部串行化。
    uint32_t crc;

  public:
    // 缺省从零开始计算。
    hash() : crc(0) { }
    // 显式种子可接续已有结果，也允许调用方指定非零起值。
    // cppcheck-suppress noExplicitConstructor
    hash(uint32_t init) : crc(init) { }

    // 将整条链的校验结果保留给下一次追加。
    void update(const buffer::list& bl) {
      crc = bl.crc32c(crc);
    }

    // 读取当前摘要不会重置累积状态。
    uint32_t digest() {
      return crc;
    }
  };

// 按逻辑字节判断相等，分段边界不参与比较。
inline bool operator==(const bufferlist &lhs, const bufferlist &rhs) {
  // 长度不同即可排除相等，也避免右侧提前耗尽。
  if (lhs.length() != rhs.length())
    return false;
  // 等长时从双方首字节开始逐个比较。
  return std::equal(lhs.begin(), lhs.end(), rhs.begin());
}

// 以游标返回的字符值按字典序比较。
inline bool operator<(const bufferlist& lhs, const bufferlist& rhs) {
  auto l = lhs.begin(), r = rhs.begin();
  // 同步推进到首个不同字符或任意一侧耗尽。
  for (; l != lhs.end() && r != rhs.end(); ++l, ++r) {
    if (*l < *r) return true;
    if (*l > *r) return false;
  }
  // 公共前缀相同时只有左侧更短才严格小于。
  return (l == lhs.end()) && (r != rhs.end()); // lhs.length() < rhs.length()
}

// 非严格比较在公共前缀内仍由首次不同的字符决定。
inline bool operator<=(const bufferlist& lhs, const bufferlist& rhs) {
  auto l = lhs.begin(), r = rhs.begin();
  for (; l != lhs.end() && r != rhs.end(); ++l, ++r) {
    if (*l < *r) return true;
    if (*l > *r) return false;
  }
  // 左侧先耗尽或双方同时耗尽均成立。
  return l == lhs.end(); // lhs.length() <= rhs.length()
}

// 对完整的字节相等结果取反。
inline bool operator!=(const bufferlist &l, const bufferlist &r) {
  return !(l == r);
}
// 调换比较方向以复用严格次序。
inline bool operator>(const bufferlist& lhs, const bufferlist& rhs) {
  return rhs < lhs;
}
// 调换两条链后沿用包含相等的比较。
inline bool operator>=(const bufferlist& lhs, const bufferlist& rhs) {
  return rhs <= lhs;
}

std::ostream& operator<<(std::ostream& out, const buffer::ptr& bp);

std::ostream& operator<<(std::ostream& out, const buffer::raw &r);

std::ostream& operator<<(std::ostream& out, const buffer::list& bl);

// 将一条链接入累积校验并返回原实例，允许继续串接。
inline bufferhash& operator<<(bufferhash& l, const bufferlist &r) {
  l.update(r);
  return l;
}

// 将实际读到的有效字节分散写入调用方提供的各段内存。
static inline
void copy_bufferlist_to_iovec(const struct iovec *iov, unsigned iovcnt,
                              bufferlist *bl, int64_t r)
{
  // 从源链首开始，目标向量换段时源位置保持连续。
  auto iter = bl->cbegin();
  // 剩余量使用无符号计数，调用者须先排除负错误码并确保长度可表示。
  for (unsigned j = 0, resid = r; j < iovcnt && resid > 0; j++) {
         /*
          * This piece of code aims to handle the case that bufferlist
          * does not have enough data to fill in the iov
          */
         // 本轮最多写入当前目标容量和剩余有效字节数中的较小者。
         const auto round_size = std::min<unsigned>(resid, iov[j].iov_len);
         // 源游标可跨节点前进，实际源数据不足会抛出边界异常。
         iter.copy(round_size, reinterpret_cast<char*>(iov[j].iov_base));
         // 短读时最后一项未覆盖的尾部保持原样。
         resid -= round_size;
         /* iter is self-updating */
  }
}

} // namespace buffer

} // namespace ceph


#endif
