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

#include <atomic>
#include <cstring>
#include <errno.h>
#include <limits.h>

#include <sys/uio.h>

#include <iomanip> // for std::setw()
#include <iostream>
#include <sstream>

#include "include/ceph_assert.h"
#include "include/types.h"
#include "include/buffer_raw.h"
#include "include/compat.h"
#include "include/mempool.h"
#include "armor.h"
#include "common/environment.h"
#include "common/errno.h"
#include "common/error_code.h"
#include "common/safe_io.h"
#include "common/strtol.h"
#include "common/likely.h"
#include "common/valgrind.h"
#include "common/deleter.h"
#include "common/error_code.h"
#include "include/intarith.h"
#include "include/spinlock.h"
#include "include/scope_guard.h"

using std::cerr;
using std::make_pair;
using std::pair;
using std::string;

using namespace ceph;

// 追加时按 4096 字节规划整块空间，数据预算还要扣除尾部控制块。
#define CEPH_BUFFER_ALLOC_UNIT  4096u
#define CEPH_BUFFER_APPEND_SIZE (CEPH_BUFFER_ALLOC_UNIT - sizeof(raw_combined))

// 256K is the maximum "small" object size in tcmalloc above which allocations come from
// the central heap.  For now let's keep this below that threshold.
// 追加扩容时只限制翻倍增长的候选值，单次大请求仍可超过此值。
#define CEPH_BUFFER_ALLOC_UNIT_MAX std::size_t { 256*1024 }

#ifdef BUFFER_DEBUG
static ceph::spinlock debug_lock;
# define bdout { std::lock_guard<ceph::spinlock> lg(debug_lock); std::cout
# define bendl std::endl; }
#else
# define bdout if (0) { std::cout
# define bendl std::endl; }
#endif

  static ceph::atomic<unsigned> buffer_cached_crc { 0 };
  static ceph::atomic<unsigned> buffer_cached_crc_adjusted { 0 };
  static ceph::atomic<unsigned> buffer_missed_crc { 0 };

  static bool buffer_track_crc = get_env_bool("CEPH_BUFFER_TRACK");

  void buffer::track_cached_crc(bool b) {
    buffer_track_crc = b;
  }
  int buffer::get_cached_crc() {
    return buffer_cached_crc;
  }
  int buffer::get_cached_crc_adjusted() {
    return buffer_cached_crc_adjusted;
  }

  int buffer::get_missed_crc() {
    return buffer_missed_crc;
  }

  /*
   * raw_combined is always placed within a single allocation along
   * with the data buffer.  the data goes at the beginning, and
   * raw_combined at the end.
   */
  // 让数据从分配基址开始，尾部控制块与数据共用一次释放。
  class buffer::raw_combined : public buffer::raw {
  public:
    // 基类只按请求的有效容量记账，排除对齐填充和对象本身。
    raw_combined(char *dataptr, unsigned l, int mempool)
      : raw(dataptr, l, mempool) {
    }

    // 返回分配基址和控制块的字节偏移，供普通块和共享零块分别构造对象。
    static std::pair<char*, size_t> alloc_data_n_controlblock(
      unsigned len,
      unsigned align)
    {
      // posix_memalign() requires a multiple of sizeof(void *)
      // 把较小的对齐要求提升到指针宽度，调用方仍需提供合法的对齐值。
      align = std::max<unsigned>(align, sizeof(void *));
      // 控制块占用按自身对齐量向上取整。
      size_t rawlen = round_up_to(sizeof(buffer::raw_combined),
				  alignof(buffer::raw_combined));
      // 数据末端也要补齐，否则在此地址构造控制块可能未对齐。
      size_t datalen = round_up_to(len, alignof(buffer::raw_combined));

      // 两段只申请一次，非 Darwin 路径将分配器返回的错误码转成异常。
#ifdef DARWIN
      char *ptr = (char *) valloc(rawlen + datalen);
#else
      char *ptr = 0;
      int r = ::posix_memalign((void**)(void*)&ptr, align, rawlen + datalen);
      if (r)
	throw bad_alloc();
#endif /* DARWIN */
      // 分配未得到基址时不能继续计算对象地址。
      if (!ptr)
	throw bad_alloc();
      // 第二项含填充，不能用作对外可见的数据长度。
      return {ptr, datalen};
    }

    // 先取得整块内存，再在数据区之后就地构造带池归属的控制块。
    static ceph::unique_leakable_ptr<buffer::raw>
    create(unsigned len,
	   unsigned align,
	   int mempool = mempool::mempool_buffer_anon)
    {
      // 保留基址供数据访问和最终释放，偏移只用于定位对象。
      const auto [ptr, datalen] = alloc_data_n_controlblock(len, align);
      // actual data first, since it has presumably larger alignment restriction
      // then put the raw_combined at the end
      // 返回的 unique_leakable_ptr 只表示所有权，析构不释放，须交给 ptr 接管或显式删除。
      return ceph::unique_leakable_ptr<buffer::raw>(
	new (ptr + datalen) raw_combined(ptr, len, mempool));
    }

    // Custom delete operator that properly handles cleanup of a combined allocation
    // where the object is placed after its data buffer. The operator must:
    // 1. Save the data pointer before the object is destroyed
    // 2. Explicitly call the destructor to clean up the object's members
    // 3. Free the entire combined allocation through the data pointer
    // Uses std::destroying_delete_t to prevent automatic destructor call after delete
    // 最后一个引用删除尾部对象时，由此处负责析构和整块回收。
    static void operator delete(raw_combined *raw, std::destroying_delete_t) {
      // 必须在析构前取出分配基址，控制块地址不能传给释放器。
      char * dataptr = raw->data;
      // 先执行析构链以撤销内存池记账。
      raw->~raw_combined();
      // 用与对齐分配配套的接口归还整块内存。
      aligned_free(dataptr);
    }
  };

  // 多个逻辑区间可引用同一片零页，消费者必须保持其内容不变。
  class buffer::raw_zeros : public buffer::raw_combined {
    // 先写满零再设保护，非 Windows 平台设置只读失败会终止进程。
    raw_zeros(char *dataptr, unsigned l, int mempool)
      : raw_combined(dataptr, l, mempool) {
      memset(dataptr, 0, l);
#ifndef _WIN32
      if (mprotect(dataptr, l, PROT_READ) != 0) {
        ceph_abort_msg("mprotect on raw_zeros failed");
      }
#endif
    }

    // 非 Windows 平台在归还分配器前恢复读写权限，恢复失败同样终止。
    ~raw_zeros() {
#ifndef _WIN32
      if (mprotect(data, len, PROT_WRITE | PROT_READ) != 0) {
        ceph_abort_msg("mprotect on destroing raw_zeros failed");
      }
#endif
    }

    // 共享区固定为四个系统页，长零串通过重复引用表示。
    static constexpr unsigned ZERO_AREA_NUM_PAGES = 4;

  public:
    // 按整页划定保护范围，使尾部控制块能独立更新引用计数。
    static ceph::unique_leakable_ptr<buffer::raw>
    create(int mempool = mempool::mempool_buffer_anon)
    {
      // 从页数换算出实际字节数，随平台页大小变化。
      const auto ZERO_AREA_SIZE = ZERO_AREA_NUM_PAGES * CEPH_PAGE_SIZE;
      // 起点和长度均按页对齐，避免保护覆盖相邻对象。
      const auto [ptr, datalen] = alloc_data_n_controlblock(
        ZERO_AREA_SIZE, /* align to */CEPH_PAGE_SIZE);
      // 复用组合布局，在受保护区之后构造零块对象。
      return ceph::unique_leakable_ptr<buffer::raw>(
	new (ptr + datalen) raw_zeros(ptr, ZERO_AREA_SIZE, mempool));
    }
  };

  // 将自行申请和外部移交的内存统一交给 free 回收。
  class buffer::raw_malloc : public buffer::raw {
  public:
    MEMPOOL_CLASS_HELPERS();

    // 分配独立的数据区，控制块由基类按长度记账。
    explicit raw_malloc(unsigned l) : raw(l) {
      // 零长度直接保留空地址，避免把零字节分配的空返回当作失败。
      if (len) {
	data = (char *)malloc(len);
        // 非空请求失败时抛出异常，已构造的基类随栈展开撤销记账。
        if (!data)
          throw bad_alloc();
      } else {
	data = 0;
      }
      bdout << "raw_malloc " << this << " alloc " << (void *)data << " " << l << bendl;
    }
    // 接管已有地址，调用方必须保证它能用 free 释放。
    raw_malloc(unsigned l, char *b) : raw(b, l) {
      bdout << "raw_malloc " << this << " alloc " << (void *)data << " " << l << bendl;
    }
    // 最后一个引用消失时归还数据区，空地址也可传给 free。
    ~raw_malloc() override {
      free(data);
      bdout << "raw_malloc " << this << " free " << (void *)data << " " << bendl;
    }
  };

// 常规平台单独分配对齐数据区并用 aligned_free 释放，分配失败抛出异常。
#ifndef __CYGWIN__
  class buffer::raw_posix_aligned : public buffer::raw {
  public:
    MEMPOOL_CLASS_HELPERS();

    raw_posix_aligned(unsigned l, unsigned align) : raw(l) {
      // posix_memalign() requires a multiple of sizeof(void *)
      align = std::max<unsigned>(align, sizeof(void *));
#ifdef DARWIN
      data = (char *) valloc(len);
#else
      int r = ::posix_memalign((void**)(void*)&data, align, len);
      if (r)
	throw bad_alloc();
#endif /* DARWIN */
      if (!data)
	throw bad_alloc();
      bdout << "raw_posix_aligned " << this << " alloc " << (void *)data
	    << " l=" << l << ", align=" << align << bendl;
    }
    ~raw_posix_aligned() override {
      aligned_free(data);
      bdout << "raw_posix_aligned " << this << " free " << (void *)data << bendl;
    }
  };
#endif

// Cygwin 多申请至多一个对齐单位减一的空间，保存原始数组首址供 delete[] 使用。
#ifdef __CYGWIN__
  class buffer::raw_hack_aligned : public buffer::raw {
    char *realdata;
  public:
    raw_hack_aligned(unsigned l, unsigned align) : raw(l) {
      realdata = new char[len+align-1];
      unsigned off = ((uintptr_t)realdata) & (align-1);
      if (off)
	data = realdata + align - off;
      else
	data = realdata;
      //cout << "hack aligned " << (unsigned)data
      //<< " in raw " << (unsigned)realdata
      //<< " off " << off << std::endl;
      ceph_assert(((uintptr_t)data & (align-1)) == 0);
    }
    ~raw_hack_aligned() {
      delete[] realdata;
    }
  };
#endif

  /*
   * primitive buffer types
   */
  // 该包装记录外部字符区，析构路径没有释放字符数组的操作。
  class buffer::raw_claimed_char : public buffer::raw {
  public:
    MEMPOOL_CLASS_HELPERS();

    // 直接沿用传入地址，调用方需保证共享期间数据仍有效。
    explicit raw_claimed_char(unsigned l, char *b) : raw(b, l) {
      bdout << "raw_claimed_char " << this << " alloc " << (void *)data
	    << " " << l << bendl;
    }
    // 此处只输出调试信息，基类随后撤销池记账。
    ~raw_claimed_char() override {
      bdout << "raw_claimed_char " << this << " free " << (void *)data
	    << bendl;
    }
  };

  // 静态视图只持有控制块，外部存储必须覆盖所有切片的使用期。
  class buffer::raw_static : public buffer::raw {
  public:
    MEMPOOL_CLASS_HELPERS();

    // 去掉指针的常量限定不会改变底层内存的可写性。
    raw_static(const char *d, unsigned l) : raw((char*)d, l) { }
    // 析构时保留外部数据。
    ~raw_static() override {}
  };

  // 把外部缓冲区的清理策略绑定到共享控制块的生命周期。
  class buffer::raw_claim_buffer : public buffer::raw {
    // 保存移入的清理句柄，让所有切片共用同一份回收安排。
    deleter del;
   public:
    // 原样引用外部字节并取得清理句柄的所有权。
    raw_claim_buffer(const char *b, unsigned l, deleter d)
        : raw((char*)b, l), del(std::move(d)) { }
    // 空析构体之后仍会析构 del，按其持有的策略清理资源。
    ~raw_claim_buffer() override {}
  };

  // 为输入字节建立独立副本，源地址只需在复制期间有效。
  ceph::unique_leakable_ptr<buffer::raw> buffer::copy(const char *c, unsigned len) {
    // 先申请默认对齐的目标容量，分配异常直接向上传播。
    auto r = buffer::create_aligned(len, sizeof(size_t));
    // 只复制指定长度，二进制内容无需终止符。
    memcpy(r->get_data(), c, len);
    return r;
  }

  // 创建默认对齐的未初始化数据区。
  ceph::unique_leakable_ptr<buffer::raw> buffer::create(unsigned len) {
    return buffer::create_aligned(len, sizeof(size_t));
  }
  // 创建按指定字节填满的独立缓冲区。
  ceph::unique_leakable_ptr<buffer::raw> buffer::create(unsigned len, char c) {
    auto ret = buffer::create_aligned(len, sizeof(size_t));
    // 填充范围限于请求长度，不触碰后面的控制块。
    memset(ret->get_data(), c, len);
    return ret;
  }
  // 将指定池编号交给对齐分配路径选择实现。
  ceph::unique_leakable_ptr<buffer::raw>
  buffer::create_in_mempool(unsigned len, int mempool) {
    return buffer::create_aligned_in_mempool(len, sizeof(size_t), mempool);
  }
  // 包装已有字符区，此实现不会在释放控制块时删除数组。
  ceph::unique_leakable_ptr<buffer::raw>
  buffer::claim_char(unsigned len, char *buf) {
    return ceph::unique_leakable_ptr<buffer::raw>(
      new raw_claimed_char(len, buf));
  }
  // 为需要用 free 回收的缓冲区分配新空间。
  ceph::unique_leakable_ptr<buffer::raw> buffer::create_malloc(unsigned len) {
    return ceph::unique_leakable_ptr<buffer::raw>(new raw_malloc(len));
  }
  // 接管可由 free 释放的外部内存，原持有者不能再次释放。
  ceph::unique_leakable_ptr<buffer::raw>
  buffer::claim_malloc(unsigned len, char *buf) {
    return ceph::unique_leakable_ptr<buffer::raw>(new raw_malloc(len, buf));
  }
  // 借用调用方提供的地址，释放视图不会延长外部存储的寿命。
  ceph::unique_leakable_ptr<buffer::raw>
  buffer::create_static(unsigned len, char *buf) {
    return ceph::unique_leakable_ptr<buffer::raw>(new raw_static(buf, len));
  }
  // 让最后释放控制块的一方接手外部清理策略。
  ceph::unique_leakable_ptr<buffer::raw>
  buffer::claim_buffer(unsigned len, char *buf, deleter del) {
    // 移动清理句柄，避免调用方和控制块分别执行同一份清理。
    return ceph::unique_leakable_ptr<buffer::raw>(
      new raw_claim_buffer(buf, len, std::move(del)));
  }

  // 综合起始地址对齐和字节数选择分配布局。
  ceph::unique_leakable_ptr<buffer::raw> buffer::create_aligned_in_mempool(
    unsigned len, unsigned align, int mempool)
  {
    // If alignment is a page multiple, use a separate buffer::raw to
    // avoid fragmenting the heap.
    //
    // Somewhat unexpectedly, I see consistently better performance
    // from raw_combined than from raw even when the allocation size is
    // a page multiple (but alignment is not).
    //
    // I also see better performance from a separate buffer::raw once the
    // size passes 8KB.
    // 要求整页倍数对齐或长度达到两页就分开分配，此分支未转交指定池编号。
    if ((align & ~CEPH_PAGE_MASK) == 0 ||
	len >= CEPH_PAGE_SIZE * 2) {
#ifndef __CYGWIN__
      return ceph::unique_leakable_ptr<buffer::raw>(new raw_posix_aligned(len, align));
#else
      return ceph::unique_leakable_ptr<buffer::raw>(new raw_hack_aligned(len, align));
#endif
    }
    // 较小且无需整页对齐的请求把池编号传给组合控制块。
    return raw_combined::create(len, align, mempool);
  }
  // 未指定池时从匿名缓冲池开始记账。
  ceph::unique_leakable_ptr<buffer::raw> buffer::create_aligned(
    unsigned len, unsigned align) {
    return create_aligned_in_mempool(len, align,
				     mempool::mempool_buffer_anon);
  }

  // 只要求首地址按系统页对齐，长度保持原值。
  ceph::unique_leakable_ptr<buffer::raw> buffer::create_page_aligned(unsigned len) {
    return create_aligned(len, CEPH_PAGE_SIZE);
  }
  // 小于一页时使用固定分配单位对齐，其余使用系统页大小。
  ceph::unique_leakable_ptr<buffer::raw> buffer::create_small_page_aligned(unsigned len) {
    // 在大页大小的平台上，小请求仍按 4096 字节对齐。
    if (len < CEPH_PAGE_SIZE) {
      return create_aligned(len, CEPH_BUFFER_ALLOC_UNIT);
    } else {
      return create_aligned(len, CEPH_PAGE_SIZE);
    }
  }

  // 接管新建控制块并把全部容量作为初始可见区间。
  buffer::ptr::ptr(ceph::unique_leakable_ptr<raw> r)
    : _raw(r.release()),
      _off(0),
      _len(_raw->get_len())
  {
    // 从独占句柄转入共享计数，此时只有当前视图持有引用。
    _raw->nref.store(1, std::memory_order_release);
    bdout << "ptr " << this << " get " << _raw << bendl;
  }
  // 按字节数申请独立存储，内容留给调用方初始化。
  buffer::ptr::ptr(unsigned l) : _off(0), _len(l)
  {
    // 取出临时句柄传递的地址，后续由最后一个 ptr 删除控制块。
    _raw = buffer::create(l).release();
    _raw->nref.store(1, std::memory_order_release);
    bdout << "ptr " << this << " get " << _raw << bendl;
  }
  // 从外部数据深拷贝构造，后续写入不会修改源地址。
  buffer::ptr::ptr(const char *d, unsigned l) : _off(0), _len(l)    // ditto.
  {
    // 副本拥有自己的控制块，引用计数从一开始。
    _raw = buffer::copy(d, l).release();
    _raw->nref.store(1, std::memory_order_release);
    bdout << "ptr " << this << " get " << _raw << bendl;
  }
  // 复制视图保留相同的起点和长度，底层字节仍然共享。
  buffer::ptr::ptr(const ptr& p) : _raw(p._raw), _off(p._off), _len(p._len)
  {
    // 是否增加引用取决于控制块是否存在，预留的零长视图也可能持有它。
    if (_raw) {
      _raw->nref++;
      bdout << "ptr " << this << " get " << _raw << bendl;
    }
  }
  // 移动直接转交已有引用，源对象清空后析构不会再减计数。
  buffer::ptr::ptr(ptr&& p) noexcept : _raw(p._raw), _off(p._off), _len(p._len)
  {
    p._raw = nullptr;
    p._off = p._len = 0;
  }
  // 子区间的偏移相对父视图，叠加后才是相对 raw 的偏移。
  buffer::ptr::ptr(const ptr& p, unsigned o, unsigned l)
    : _raw(p._raw), _off(p._off + o), _len(l)
  {
    // 切片必须落在父视图内且有可引用的控制块。
    ceph_assert(o+l <= p._len);
    ceph_assert(_raw);
    // 独立持有引用，父视图先销毁也不影响切片。
    _raw->nref++;
    bdout << "ptr " << this << " get " << _raw << bendl;
  }
  // 在新控制块上复用原区间，调用方须保证新容量能覆盖该范围。
  buffer::ptr::ptr(const ptr& p, ceph::unique_leakable_ptr<raw> r)
    : _raw(r.release()),
      _off(p._off),
      _len(p._len)
  {
    // 新块单独起算引用，不沿用原块的共享次数。
    _raw->nref.store(1, std::memory_order_release);
    bdout << "ptr " << this << " get " << _raw << bendl;
  }
  // 复制赋值先取得新引用，避免自赋值时提前删除唯一的控制块。
  buffer::ptr& buffer::ptr::operator= (const ptr& p)
  {
    // 只要来源绑定了控制块，就先为目标增加一次引用。
    if (p._raw) {
      p._raw->nref++;
      bdout << "ptr " << this << " get " << _raw << bendl;
    }
    // 先保存来源地址，因 release 会清空当前对象的指针。
    buffer::raw *raw = p._raw; 
    // 归还旧引用后再安装已保留的视图。
    release();
    // 有控制块时连同偏移和长度一起复制。
    if (raw) {
      _raw = raw;
      _off = p._off;
      _len = p._len;
    } else {
      // 来源没有控制块时，偏移和长度一并归零。
      _off = _len = 0;
    }
    return *this;
  }
  // 移动赋值先释放目标，再从来源转入已有引用。
  buffer::ptr& buffer::ptr::operator= (ptr&& p) noexcept
  {
    release();
    buffer::raw *raw = p._raw;
    // 来源持有数据时原样迁移视图边界。
    if (raw) {
      _raw = raw;
      _off = p._off;
      _len = p._len;
      // 清空来源，防止其析构时重复归还引用。
      p._raw = nullptr;
      p._off = p._len = 0;
    } else {
      // 未绑定控制块的来源只需让目标清除残留范围。
      _off = _len = 0;
    }
    return *this;
  }

  // 成组交换控制块和区间，两个控制块的持有次数都不变。
  void buffer::ptr::swap(ptr& other) noexcept
  {
    raw *r = _raw;
    unsigned o = _off;
    unsigned l = _len;
    _raw = other._raw;
    _off = other._off;
    _len = other._len;
    other._raw = r;
    other._off = o;
    other._len = l;
  }

  // 释放一个视图，删除底层块后不再访问可能与其共用存储的节点。
  void buffer::ptr::release()
  {
    // BE CAREFUL: this is called also for hypercombined ptr_node. After
    // freeing underlying raw, `*this` can become inaccessible as well!
    //
    // cache the pointer to avoid unncecessary reloads and repeated
    // checks.
    // 先摘下当前指针，未绑定控制块时无需归还引用。
    if (auto* const cached_raw = std::exchange(_raw, nullptr);
	cached_raw) {
      bdout << "ptr " << this << " release " << cached_raw << bendl;
      // optimize the common case where a particular `buffer::raw` has
      // only a single reference. Altogether with initializing `nref` of
      // freshly fabricated one with `1` through the std::atomic's ctor
      // (which doesn't impose a memory barrier on the strongly-ordered
      // x86), this allows to avoid all atomical operations in such case.
      // 以获取语义观察计数，独占时可跳过原子减法，前提是没有并发复制同一个视图。
      const bool last_one = \
        (1 == cached_raw->nref.load(std::memory_order_acquire));
      // 多引用时只有递减到零的一方能删除，计数不保护数据区的并发读写。
      if (likely(last_one) || --cached_raw->nref == 0) {
	bdout << "deleting raw " << static_cast<void*>(cached_raw)
	      << " len " << cached_raw->get_len() << bendl;
	ANNOTATE_HAPPENS_AFTER(&cached_raw->nref);
	ANNOTATE_HAPPENS_BEFORE_FORGET_ALL(&cached_raw->nref);
        // 虚析构按分配来源回收资源，大页池派生类在这里把映射放回队列。
	delete cached_raw;  // dealloc old (if any)
      } else {
	ANNOTATE_HAPPENS_BEFORE(&cached_raw->nref);
      }
    }
  }

  // 查询整块数据的记账归属，切片没有独立的池编号。
  int buffer::ptr::get_mempool() const {
    if (_raw) {
      return _raw->mempool;
    }
    // 未绑定控制块时以匿名池作为默认值。
    return mempool::mempool_buffer_anon;
  }

  // 有控制块才迁移记账，所有共享视图都将看到新池编号。
  void buffer::ptr::reassign_to_mempool(int pool) {
    if (_raw) {
      // 由 raw 按完整容量在旧池扣减并在新池增加。
      _raw->reassign_to_mempool(pool);
    }
  }
  // 只尝试接收尚未划归专用池的内存。
  void buffer::ptr::try_assign_to_mempool(int pool) {
    if (_raw) {
      // 基类检查匿名池条件，已有专用归属时保持原样。
      _raw->try_assign_to_mempool(pool);
    }
  }

  // 只读起点包含切片偏移，数据末端没有附加字符串终止符。
  const char *buffer::ptr::c_str() const {
    ceph_assert(_raw);
    return _raw->get_data() + _off;
  }
  // 可写指针直接指向共享区，调用方需自行协调修改和校验失效。
  char *buffer::ptr::c_str() {
    ceph_assert(_raw);
    return _raw->get_data() + _off;
  }
  // 只读尾指针指向最后一个可见字节之后。
  const char *buffer::ptr::end_c_str() const {
    ceph_assert(_raw);
    return _raw->get_data() + _off + _len;
  }
  // 可写尾指针只有在剩余容量充足且允许写入时才能用于追加。
  char *buffer::ptr::end_c_str() {
    ceph_assert(_raw);
    return _raw->get_data() + _off + _len;
  }

  // 按分配容量扣除视图末端偏移，预留节点即使长度为零也可能有可用空间。
  unsigned buffer::ptr::unused_tail_length() const
  {
    return _raw ? _raw->get_len() - (_off + _len) : 0;
  }
  // 按视图内下标取字节，不能利用底层多余容量越界读取。
  const char& buffer::ptr::operator[](unsigned n) const
  {
    ceph_assert(_raw);
    ceph_assert(n < _len);
    return _raw->get_data()[_off + n];
  }
  // 返回共享字节的可写引用，赋值不会自动重置校验缓存。
  char& buffer::ptr::operator[](unsigned n)
  {
    ceph_assert(_raw);
    ceph_assert(n < _len);
    return _raw->get_data()[_off + n];
  }

  // 取得分配基址，切片也从原始块的零偏移算起。
  const char *buffer::ptr::raw_c_str() const { ceph_assert(_raw); return _raw->get_data(); }
  // 返回整块容量，包含当前视图之外的字节。
  unsigned buffer::ptr::raw_length() const { ceph_assert(_raw); return _raw->get_len(); }
  // 引用计数只是读取时的快照，不能据此排除随后新增的共享者。
  int buffer::ptr::raw_nref() const { ceph_assert(_raw); return _raw->nref; }

  // 从当前切片复制到调用方提供的连续空间。
  void buffer::ptr::copy_out(unsigned o, unsigned l, char *dest) const {
    ceph_assert(_raw);
    // 请求越过可见末端时先抛异常，本次尚未写入目标。
    if (o+l > _len)
        throw end_of_buffer();
    // 先叠加切片偏移，再定位本次复制的首字节。
    char* src =  _raw->get_data() + _off + o;
    maybe_inline_memcpy(dest, src, l, 8);
  }

  // 统计本视图未覆盖的容量，其他切片仍可能使用其中的字节。
  unsigned buffer::ptr::wasted() const
  {
    return _raw->get_len() - _len;
  }

  // 按二进制字典序比较两个可见区间。
  int buffer::ptr::cmp(const ptr& o) const
  {
    // 最多比较较短一方的长度，空前缀无需访问地址。
    int l = _len < o._len ? _len : o._len;
    if (l) {
      int r = memcmp(c_str(), o.c_str(), l);
      // 公共范围有差异时直接采用首次不同字节的比较结果。
      if (r)
	return r;
    }
    // 公共前缀一致时短者在前，长度也相同才相等。
    if (_len < o._len)
      return -1;
    if (_len > o._len)
      return 1;
    return 0;
  }

  // 只识别共享零块类型，普通缓冲即使全零也会返回假。
  bool buffer::ptr::is_zero_fast() const
  {
    return dynamic_cast<const buffer::raw_zeros*>(_raw) != nullptr;
  }

  // 实际扫描可见区间，普通存储中的全零内容也能识别。
  bool buffer::ptr::is_zero() const
  {
    return /*is_zero_fast() ||*/ mem_is_zero(c_str(), _len);
  }

  // 在现有容量中追加一个字节，不负责扩容。
  unsigned buffer::ptr::append(char c)
  {
    ceph_assert(_raw);
    // 先确认尾部仍有空间，再写入第一个不可见字节。
    ceph_assert(1 <= unused_tail_length());
    char* ptr = _raw->get_data() + _off + _len;
    *ptr = c;
    // 写完扩大视图，返回相对原始基址的新尾偏移。
    _len++;
    return _len + _off;
  }

  // 批量追加要求一次容纳全部源字节。
  unsigned buffer::ptr::append(const char *p, unsigned l)
  {
    ceph_assert(_raw);
    // 先检查尾部容量，避免复制越过分配边界。
    ceph_assert(l <= unused_tail_length());
    char* c = _raw->get_data() + _off + _len;
    // 复制到当前尾端后再增加长度，返回值包含原切片偏移。
    maybe_inline_memcpy(c, p, l, 32);
    _len += l;
    return _len + _off;
  }

  // 在现有数据区补零，保留原有前缀。
  unsigned buffer::ptr::append_zeros(unsigned l)
  {
    ceph_assert(_raw);
    // 新增零串必须能完整放入剩余容量。
    ceph_assert(l <= unused_tail_length());
    char* c = _raw->get_data() + _off + _len;
    // FIPS zeroization audit 20191115: this memset is not security related.
    // 只填新增区间并返回扩展后的绝对尾偏移。
    memset(c, 0, l);
    _len += l;
    return _len + _off;
  }

  // 原位覆盖切片内已有字节，其他共享视图会看到修改。
  void buffer::ptr::copy_in(unsigned o, unsigned l, const char *src, bool crc_reset)
  {
    ceph_assert(_raw);
    // 起点和终点都必须在当前视图范围内，覆盖不扩展长度。
    ceph_assert(o <= _len);
    ceph_assert(o+l <= _len);
    char* dest = _raw->get_data() + _off + o;
    // 请求重置时先让整块的缓存失效，关闭时由调用方保证不会复用陈旧值。
    if (crc_reset)
        _raw->invalidate_crc();
    // 失效操作的自旋锁已释放，调用方仍需避免与校验读取并发。
    maybe_inline_memcpy(dest, src, l, 64);
  }

  // 清零整个视图，不修改前后未覆盖的字节。
  void buffer::ptr::zero(bool crc_reset)
  {
    // 仅在指定时作废共享校验记录，缓存锁不覆盖随后的填充。
    if (crc_reset)
        _raw->invalidate_crc();
    // FIPS zeroization audit 20191115: this memset is not security related.
    memset(c_str(), 0, _len);
  }

  // 清零视图内指定的子区间。
  void buffer::ptr::zero(unsigned o, unsigned l, bool crc_reset)
  {
    // 相对偏移加字节数不能超过可见长度。
    ceph_assert(o+l <= _len);
    // 即使只改一部分，请求重置时也清除整条缓存记录。
    if (crc_reset)
        _raw->invalidate_crc();
    // FIPS zeroization audit 20191115: this memset is not security related.
    memset(c_str()+o, 0, l);
  }

  // 单段游标允许恰好到达尾后位置。
  template<bool B>
  buffer::ptr::iterator_impl<B>& buffer::ptr::iterator_impl<B>::operator +=(size_t len) {
    pos += len;
    // 检查发生在移动之后，越界抛出时不会恢复原位置。
    if (pos > end_ptr)
      throw end_of_buffer();
    return *this;
  }

  // 为可写和只读单段游标分别生成前移操作。
  template buffer::ptr::iterator_impl<false>&
  buffer::ptr::iterator_impl<false>::operator +=(size_t len);
  template buffer::ptr::iterator_impl<true>&
  buffer::ptr::iterator_impl<true>::operator +=(size_t len);

  // -- buffer::list::iterator --
  /*
  buffer::list::iterator operator=(const buffer::list::iterator& other)
  {
    if (this != &other) {
      bl = other.bl;
      ls = other.ls;
      off = other.off;
      p = other.p;
      p_off = other.p_off;
    }
    return *this;
    }*/

  // 从首节点和零偏移出发，按链表逻辑字节位置定位。
  template<bool is_const>
  buffer::list::iterator_impl<is_const>::iterator_impl(bl_t *l, unsigned o)
    : bl(l), ls(&bl->_buffers), p(ls->begin()), off(0), p_off(0)
  {
    // 复用跨段推进逻辑，连起始处的空节点也一并跳过。
    *this += o;
  }

  // 从已有可写游标复制节点、全局偏移和段内偏移，无需重新扫描。
  template<bool is_const>
  buffer::list::iterator_impl<is_const>::iterator_impl(const buffer::list::iterator& i)
    : iterator_impl<is_const>(i.bl, i.off, i.p, i.p_off) {}

  // 将相对步长分摊到各节点，同时维护链表位置和段内位置。
  template<bool is_const>
  auto buffer::list::iterator_impl<is_const>::operator +=(unsigned o)
    -> iterator_impl&
  {
    //cout << this << " advance " << o << " from " << off
    //     << " (p_off " << p_off << " in " << p->length() << ")"
    //     << std::endl;

    // 先按仍在当前段估算目标偏移。
    p_off +=o;
    // 每经过一个完整节点就扣除其长度，直到目标落在段内。
    while (p != ls->end()) {
      // 恰好到边界也转入下一段，零长节点只移动节点指针。
      if (p_off >= p->length()) {
        // skip this buffer
        p_off -= p->length();
        p++;
      } else {
        // somewhere in this buffer!
        break;
      }
    }
    // 到达尾哨兵仍有余量才算越界，此时节点位置已变而全局偏移尚未提交。
    if (p == ls->end() && p_off) {
      throw end_of_buffer();
    }
    // 定位成功后一次计入原始步长。
    off += o;
    return *this;
  }

  // 按绝对字节偏移重定位，可用于恢复失效的节点位置。
  template<bool is_const>
  void buffer::list::iterator_impl<is_const>::seek(unsigned o)
  {
    // 丢弃旧节点和两种偏移，再从链首前进。
    p = ls->begin();
    off = p_off = 0;
    *this += o;
  }

  // 解引用只读取当前段内的一个字节，尾哨兵不可读。
  template<bool is_const>
  char buffer::list::iterator_impl<is_const>::operator*() const
  {
    if (p == ls->end())
      throw end_of_buffer();
    return (*p)[p_off];
  }

  // 逐字节前进也沿用跨段边界规则。
  template<bool is_const>
  buffer::list::iterator_impl<is_const>&
  buffer::list::iterator_impl<is_const>::operator++()
  {
    // 已处于尾后时不能继续递增。
    if (p == ls->end())
      throw end_of_buffer();
    *this += 1;
    return *this;
  }

  // 返回当前段尚未消费的共享切片，游标本身保持不动。
  template<bool is_const>
  buffer::ptr buffer::list::iterator_impl<is_const>::get_current_ptr() const
  {
    // 尾后没有可用于构造切片的节点。
    if (p == ls->end())
      throw end_of_buffer();
    return ptr(*p, p_off, p->length() - p_off);
  }

  // 比较底层控制块身份，起始偏移和长度可以不同。
  template<bool is_const>
  bool buffer::list::iterator_impl<is_const>::is_pointing_same_raw(
    const ptr& other) const
  {
    // 到达链尾时没有当前块可比较。
    if (p == ls->end())
      throw end_of_buffer();
    return p->_raw == other._raw;
  }

  // copy data out.
  // note that these all _append_ to dest!
  // 按请求长度把多段数据铺到调用方的连续目标中。
  template<bool is_const>
  void buffer::list::iterator_impl<is_const>::copy(unsigned len, char *dest)
  {
    // 游标停在旧链尾时按已消费字节数重找位置，以看到后来追加的数据。
    if (p == ls->end()) seek(off);
    // 每轮只复制当前节点能提供的部分。
    while (len > 0) {
      // 源提前耗尽会抛异常，已经写入的目标前缀不会撤回。
      if (p == ls->end())
	throw end_of_buffer();

      // 取当前段剩余量与未完成请求中较小者。
      unsigned howmuch = p->length() - p_off;
      if (len < howmuch) howmuch = len;
      // 按段内偏移读出后，让目标地址跟随已复制字节数前移。
      p->copy_out(p_off, howmuch, dest);
      dest += howmuch;

      // 扣减剩余请求并同步推进源游标。
      len -= howmuch;
      *this += howmuch;
    }
  }

  // 目标为单个 ptr 时默认生成独立副本。
  template<bool is_const>
  void buffer::list::iterator_impl<is_const>::copy(unsigned len, ptr &dest)
  {
    copy_deep(len, dest);
  }

  // 深拷贝先替换目标，再分段写满新块。
  template<bool is_const>
  void buffer::list::iterator_impl<is_const>::copy_deep(unsigned len, ptr &dest)
  {
    // 零长度保留目标原值，也不移动游标。
    if (!len) {
      return;
    }
    // 起点已到链尾时在分配前失败。
    if (p == ls->end())
      throw end_of_buffer();
    // 先分配整个请求的长度，后续跨段失败时目标可能只填了一部分。
    dest = create(len);
    copy(len, dest.c_str());
  }
  // 尽可能共享单段数据，跨段时仍须生成连续副本。
  template<bool is_const>
  void buffer::list::iterator_impl<is_const>::copy_shallow(unsigned len,
							   ptr &dest)
  {
    // 空请求不覆盖已有目标。
    if (!len) {
      return;
    }
    // 非空请求必须从有效节点开始。
    if (p == ls->end())
      throw end_of_buffer();
    unsigned howmuch = p->length() - p_off;
    // 当前段不足时分配连续空间，由跨段复制推进游标。
    if (howmuch < len) {
      dest = create(len);
      copy(len, dest.c_str());
    } else {
      // 整个区间都在本段时只增加引用并跳过该区间。
      dest = ptr(*p, p_off, len);
      *this += len;
    }
  }

  // 解码到链表时逐段追加共享视图，目标原有内容由上层决定是否清空。
  template<bool is_const>
  void buffer::list::iterator_impl<is_const>::copy(unsigned len, list &dest)
  {
    // 从旧尾位置恢复全局偏移对应的节点。
    if (p == ls->end())
      seek(off);
    // 按剩余字节数逐段消费，最后一段可能只取前缀。
    while (len > 0) {
      // 编码声明的长度超过输入时抛出异常，目标保留此前已追加的切片。
      if (p == ls->end())
	throw end_of_buffer();

      // 从当前段内位置起算可用量，以请求余量为上限。
      unsigned howmuch = p->length() - p_off;
      if (len < howmuch)
	howmuch = len;
      // 交给区间追加接口判断能否与目标尾段合并。
      dest.append(*p, p_off, howmuch);

      // 只推进实际加入目标的字节数。
      len -= howmuch;
      *this += howmuch;
    }
  }

  // 向字符串追加二进制数据，保留原前缀和内嵌零字节。
  template<bool is_const>
  void buffer::list::iterator_impl<is_const>::copy(unsigned len, std::string &dest)
  {
    // 遇到尾哨兵先按全局位置重查，以兼容后续追加。
    if (p == ls->end())
      seek(off);
    // 逐段追加到满足长度，提前到尾则抛出且保留已有输出。
    while (len > 0) {
      if (p == ls->end())
	throw end_of_buffer();

      // 当前段只取未消费部分，末段再受剩余请求限制。
      unsigned howmuch = p->length() - p_off;
      const char *c_str = p->c_str();
      if (len < howmuch)
	howmuch = len;
      // 用显式长度复制，随后同步更新剩余量和源位置。
      dest.append(c_str + p_off, howmuch);

      len -= howmuch;
      *this += howmuch;
    }
  }

  // 将当前位置之后的所有字节复制到目标链表的追加空间。
  template<bool is_const>
  void buffer::list::iterator_impl<is_const>::copy_all(list &dest)
  {
    // 先检查旧尾之后是否已经有新节点。
    if (p == ls->end())
      seek(off);
    while (1) {
      // 读到链尾即正常完成，无需满足预设长度。
      if (p == ls->end())
	return;

      // 取完当前段余下的字节，按地址追加会复制内容。
      unsigned howmuch = p->length() - p_off;
      const char *c_str = p->c_str();
      dest.append(c_str + p_off, howmuch);

      // 游标跨到下一节点继续，直到尾哨兵。
      *this += howmuch;
    }
  }

  // 借出至多一段连续数据并消费它，返回实际可用的字节数。
  template<bool is_const>
  size_t buffer::list::iterator_impl<is_const>::get_ptr_and_advance(
    size_t want, const char **data)
  {
    // 重新定位后仍在末尾就返回零，此时不写出数据地址。
    if (p == ls->end()) {
      seek(off);
      if (p == ls->end()) {
	return 0;
      }
    }
    // 地址借自当前节点，调用方需保持对应存储存活。
    *data = p->c_str() + p_off;
    // 单次返回量受请求和当前连续区间双重限制。
    size_t l = std::min<size_t>(p->length() - p_off, want);
    p_off += l;
    // 用尽本段时转向下一节点并重置段内位置。
    if (p_off == p->length()) {
      ++p;
      p_off = 0;
    }
    // 全局游标只累计本次实际借出的长度。
    off += l;
    return l;
  }

  // 从当前游标起逐段累积校验值并消费相应数据。
  template<bool is_const>
  uint32_t buffer::list::iterator_impl<is_const>::crc32c(
    size_t length, uint32_t crc)
  {
    // 超出可读范围的请求截到链尾，空范围直接返回种子。
    length = std::min<size_t>(length, get_remaining());
    // 每轮取一段连续输入，把上轮结果作为下一段的初值。
    while (length > 0) {
      const char *p = nullptr;
      // 取地址的同时已推进游标，无需再次跳过这一段。
      size_t l = get_ptr_and_advance(length, &p);
      ceph_assert(p);
      // 直接计算本段字节，不查询整段的共享缓存。
      crc = ceph_crc32c(crc, (unsigned char*)p, l);
      length -= l;
    }
    return crc;
  }

  // explicitly instantiate only the iterator types we need, so we can hide the
  // details in this compilation unit without introducing unnecessary link time
  // dependencies.
  // 链表的只读和可写游标共用上述定位与读取实现。
  template class buffer::list::iterator_impl<true>;
  template class buffer::list::iterator_impl<false>;

  // 从链首定位到指定字节，得到可执行覆盖操作的游标。
  buffer::list::iterator::iterator(bl_t *l, unsigned o)
    : iterator_impl(l, o)
  {}

  // 已知节点和段内位置时直接恢复游标，调用方须确保两种偏移一致。
  buffer::list::iterator::iterator(bl_t *l, unsigned o, list_iter_t ip, unsigned po)
    : iterator_impl(l, o, ip, po)
  {}

  // copy data in
  // 从连续源覆盖多个已有节点，不会为短目标扩容。
  void buffer::list::iterator::copy_in(unsigned len, const char *src, bool crc_reset)
  {
    // copy
    // 旧尾位置可能已有新数据，先按全局偏移恢复节点。
    if (p == ls->end())
      seek(off);
    // 每轮覆盖一段，目标耗尽时前面完成的修改仍然可见。
    while (len > 0) {
      if (p == ls->end())
	throw end_of_buffer();
      
      // 当前段余量与剩余输入共同决定本轮写入量。
      unsigned howmuch = p->length() - p_off;
      if (len < howmuch)
	howmuch = len;
      // 把校验失效选项传到每个实际修改的控制块。
      p->copy_in(p_off, howmuch, src, crc_reset);
	
      // 源地址、剩余量和目标游标按同一个字节数更新。
      src += howmuch;
      len -= howmuch;
      *this += howmuch;
    }
  }
  
  // 按源链各段依次覆盖目标，源提前耗尽时循环自然结束。
  void buffer::list::iterator::copy_in(unsigned len, const list& otherl)
  {
    // 先从记录的逻辑位置恢复目标节点。
    if (p == ls->end())
      seek(off);
    unsigned left = len;
    // 每个源节点都可以跨越多个目标节点。
    for (const auto& node : otherl._buffers) {
      unsigned l = node.length();
      // 最后一段最多取尚未写入的字节数。
      if (left < l)
	l = left;
      // 由连续源重载完成跨段写入并推进目标位置。
      copy_in(l, node.c_str());
      left -= l;
      // 已满足请求就停止，忽略源链剩余内容。
      if (left == 0)
	break;
    }
  }

  // -- buffer::list --

  // 交换整条链的所有权，同时迁移统计值和可追加节点。
  void buffer::list::swap(list& other) noexcept
  {
    std::swap(_len, other._len);
    std::swap(_num, other._num);
    // 追加指针必须跟随节点链，否则后续写入会落入另一条链。
    std::swap(_carriage, other._carriage);
    _buffers.swap(other._buffers);
  }

  // 比较逻辑字节序列，允许两条链采用不同的分段边界。
  bool buffer::list::contents_equal(const ceph::buffer::list& other) const
  {
    // 总字节数不同可直接排除相等。
    if (length() != other.length())
      return false;

    // buffer-wise comparison
    if (true) {
      // 两边各维护一个节点和该节点内已比较的字节数。
      auto a = std::cbegin(_buffers);
      auto b = std::cbegin(other._buffers);
      unsigned aoff = 0, boff = 0;
      // 沿左链推进，每轮只比较两侧当前都连续的部分。
      while (a != std::cend(_buffers)) {
	unsigned len = a->length() - aoff;
        // 右段先结束时缩短本轮范围，左段余量留到下一轮。
	if (len > b->length() - boff)
	  len = b->length() - boff;
        // 任意字节不同即可停止，无需拼成连续缓冲。
	if (memcmp(a->c_str() + aoff, b->c_str() + boff, len) != 0)
	  return false;
	aoff += len;
        // 左段耗尽后从下一段首字节继续。
	if (aoff == a->length()) {
	  aoff = 0;
	  ++a;
	}
	boff += len;
        // 右侧独立换段，不能假定两边同时到达边界。
	if (boff == b->length()) {
	  boff = 0;
	  ++b;
	}
      }
      return true;
    }

    // byte-wise comparison
    // 逐字节比较分支被常量关闭，实际走上面的分段比较。
    if (false) {
      bufferlist::const_iterator me = begin();
      bufferlist::const_iterator him = other.begin();
      while (!me.end()) {
	if (*me != *him)
	  return false;
	++me;
	++him;
      }
      return true;
    }
  }

  // 逐段与外部连续内存比较，调用方提供可读字节数。
  bool buffer::list::contents_equal(const void* const other,
                                    size_t length) const
  {
    // 长度不等时无需访问外部地址。
    if (this->length() != length) {
      return false;
    }

    const auto* other_buf = reinterpret_cast<const char*>(other);
    // 每个节点对应外部区间中紧接上轮的一段。
    for (const auto& bp : buffers()) {
      assert(bp.length() <= length);
      // 只要当前段不同就提前返回。
      if (std::memcmp(bp.c_str(), other_buf, bp.length()) != 0) {
        return false;
      } else {
        // 匹配成功后同步缩小剩余长度并移动外部指针。
        length -= bp.length();
        other_buf += bp.length();
      }
    }

    return true;
  }

  // 判断数据是否仍从调用方给定的地址连续提供。
  bool buffer::list::is_provided_buffer(const char* const dst) const
  {
    // 空链没有可比较的首地址。
    if (_buffers.empty()) {
      return false;
    }
    // 要求节点数至多为一且起点相同，此处不检查目标容量。
    return (is_contiguous() && (_buffers.front().c_str() == dst));
  }

  // 按每段可见首地址检查对齐，底层掩码判断要求对齐量为二的幂。
  bool buffer::list::is_aligned(const unsigned align) const
  {
    for (const auto& node : _buffers) {
      // 一段起点不合要求就不能按该对齐量直接使用整链。
      if (!node.is_aligned(align)) {
	return false;
      }
    }
    return true;
  }

  // 逐段检查字节数是否为指定单位的整数倍，取模要求单位非零。
  bool buffer::list::is_n_align_sized(const unsigned align) const
  {
    for (const auto& node : _buffers) {
      // 即便总长满足倍数要求，单段带余数也会失败。
      if (!node.is_n_align_sized(align)) {
	return false;
      }
    }
    return true;
  }

  // 分别指定段长度单位和内存起点的对齐量。
  bool buffer::list::is_aligned_size_and_memory(
    const unsigned align_size,
    const unsigned align_memory) const
  {
    for (const auto& node : _buffers) {
      // 同一节点必须同时满足两个条件，遇到首个不合格段即返回。
      if (!node.is_aligned(align_memory) || !node.is_n_align_sized(align_size)) {
	return false;
      }
    }
    return true;
  }

  // 检查所有可见字节，空链也视为全零。
  bool buffer::list::is_zero() const {
    for (const auto& node : _buffers) {
      // 任一段扫描出非零字节即可结束。
      if (!node.is_zero()) {
	return false;
      }
    }
    return true;
  }

  // 原位清零每个节点，调用方须保证所引用的区间可写。
  void buffer::list::zero()
  {
    for (auto& node : _buffers) {
      // 默认让该节点所属控制块的校验缓存失效。
      node.zero();
    }
  }

  // 把逻辑清零区间拆成与各节点重叠的部分。
  void buffer::list::zero(const unsigned o, const unsigned l)
  {
    // 请求必须落在链内，不能通过清零扩展数据。
    ceph_assert(o+l <= _len);
    // 以累计字节数记录当前节点在链中的起点。
    unsigned p = 0;
    for (auto& node : _buffers) {
      // 跳过终点未越过清零起点的节点。
      if (p + node.length() > o) {
        // 节点完全落在请求内时一次清空整段。
        if (p >= o && p+node.length() <= o+l) {
          // 'o'------------- l -----------|
          //      'p'-- node.length() --|
	  node.zero();
        // 节点从请求内开始却越过终点，只清空前缀。
        } else if (p >= o) {
          // 'o'------------- l -----------|
          //    'p'------- node.length() -------|
	  node.zero(0, o+l-p);
        // 节点跨过请求起点并在请求内结束，只清空后缀。
        } else if (p + node.length() <= o+l) {
          //     'o'------------- l -----------|
          // 'p'------- node.length() -------|
	  node.zero(o-p, node.length()-(o-p));
        } else {
          //       'o'----------- l -----------|
          // 'p'---------- node.length() ----------|
          // 两个边界都在本段内，换算为段内偏移后保留原长度。
          node.zero(o-p, l);
        }
      }
      // 累加整段长度得到下个起点，到达请求终点就停止。
      p += node.length();
      if (o+l <= p) {
	break;  // done
      }
    }
  }

  // 这里按节点数判断连续性，额外的零长节点也计数。
  bool buffer::list::is_contiguous() const
  {
    return _num <= 1;
  }

  // 要求每段长度都是系统页大小的整数倍。
  bool buffer::list::is_n_page_sized() const
  {
    return is_n_align_sized(CEPH_PAGE_SIZE);
  }

  // 检查各段首地址是否落在系统页边界。
  bool buffer::list::is_page_aligned() const
  {
    return is_aligned(CEPH_PAGE_SIZE);
  }

  // 后续分配参考尾段的池编号，链内各段可以来自不同池。
  int buffer::list::get_mempool() const
  {
    // 没有尾段时回退到匿名池。
    if (_buffers.empty()) {
      return mempool::mempool_buffer_anon;
    }
    return _buffers.back().get_mempool();
  }

  // 逐段把底层分配重新记入指定池。
  void buffer::list::reassign_to_mempool(int pool)
  {
    for (auto& p : _buffers) {
      // 同一块再次遇到时，基类会跳过已经完成的迁移。
      p._raw->reassign_to_mempool(pool);
    }
  }

  // 只为仍属匿名池的底层分配指定新归属。
  void buffer::list::try_assign_to_mempool(int pool)
  {
    for (auto& p : _buffers) {
      // 已有专用池的共享块由基类保留原记账。
      p._raw->try_assign_to_mempool(pool);
    }
  }

  // 用不同底层块的总容量减去逻辑长度，估算未使用字节。
  uint64_t buffer::list::get_wasted_space() const
  {
    // 单节点无需收集和去重控制块地址。
    if (_num == 1)
      return _buffers.back().wasted();

    // 先按节点数预留指针空间，再收集每个视图的控制块。
    std::vector<const raw*> raw_vec;
    raw_vec.reserve(_num);
    for (const auto& p : _buffers)
      raw_vec.push_back(p._raw);
    // 排序后共享同一块的条目相邻，只需与前一项比较。
    std::sort(raw_vec.begin(), raw_vec.end());

    uint64_t total = 0;
    const raw *last = nullptr;
    // 每个不同的控制块只贡献一次完整容量。
    for (const auto r : raw_vec) {
      // 跳过重复地址，避免切片数量放大已分配字节数。
      if (r == last)
	continue;
      last = r;
      total += r->get_len();
    }
    // If multiple buffers are sharing the same raw buffer and they overlap
    // with each other, the wasted space will be underestimated.
    // 重叠视图可能使逻辑长度超过实际容量，此时返回零以避免无符号下溢。
    if (total <= length())
      return 0;
    return total - length();
  }

  // 将分段内容重建为单个连续节点，逻辑字节顺序不变。
  void buffer::list::rebuild()
  {
    // 零字节链仍可能持有预分配节点。
    if (_len == 0) {
      // 先断开追加指针再释放节点，避免保留悬空地址。
      _carriage = &always_empty_bptr;
      _buffers.clear_and_dispose();
      _num = 0;
      return;
    }
    // 总长恰为整页倍数时给新块选页对齐地址。
    if ((_len & ~CEPH_PAGE_MASK) == 0)
      rebuild(ptr_node::create(buffer::create_page_aligned(_len)));
    else
      // 其他长度使用默认对齐并按实际字节数分配。
      rebuild(ptr_node::create(buffer::create(_len)));
  }

  // 用调用方准备的节点收纳整链，原链须有首节点且新块须能容纳全部数据。
  void buffer::list::rebuild(
    std::unique_ptr<buffer::ptr_node, buffer::ptr_node::disposer> nb)
  {
    unsigned pos = 0;
    // 连续副本继承原首段的记账归属。
    int mempool = _buffers.front().get_mempool();
    nb->reassign_to_mempool(mempool);
    // 按节点顺序累加目标偏移，保证拼接前后的字节位置一致。
    for (auto& node : _buffers) {
      // 复制期间暂缓逐段清除校验，换链完成后统一失效。
      nb->copy_in(pos, node.length(), node.c_str(), false);
      pos += node.length();
    }
    // 所有源字节复制完才能释放旧节点及其引用。
    _buffers.clear_and_dispose();
    // 非空副本成为唯一节点，同时接管后续追加位置。
    if (likely(nb->length())) {
      _carriage = nb.get();
      // 从独占句柄移交给侵入式链表，逻辑总长沿用旧值。
      _buffers.push_back(*nb.release());
      _num = 1;
    } else {
      // 空副本不入链，恢复空的追加哨兵。
      _carriage = &always_empty_bptr;
      _num = 0;
    }
    // 使新布局上的后续校验重新取值。
    invalidate_crc();
  }

  // 地址和长度要求相同时共用一个对齐参数。
  bool buffer::list::rebuild_aligned(unsigned align)
  {
    return rebuild_aligned_size_and_memory(align, align);
  }
  
  // 尽量保留可直接用于向量写入的段，只合并需要重排的区间。
  bool buffer::list::rebuild_aligned_size_and_memory(unsigned align_size,
						    unsigned align_memory,
						    unsigned max_buffers)
  {
    // 返回值记录是否实际调用重建，单纯重新挂接不会置位。
    bool had_to_rebuild = false;

    // 非零段数预算被突破且数据足够多时，增大每组的长度单位。
    if (max_buffers && _num > max_buffers && _len > (max_buffers * align_size)) {
      // 先向上求每段平均字节数，再取原长度单位的整数倍。
      align_size = round_up_to(round_up_to(_len, max_buffers) / max_buffers, align_size);
    }
    auto p = std::begin(_buffers);
    // 单链表用前驱定位摘除和插回位置。
    auto p_prev = _buffers.before_begin();
    // 从首个未处理节点继续，直到整条链扫描完成。
    while (p != std::end(_buffers)) {
      // keep anything that's already align and sized aligned
      // 起点合规、长度成倍且非空的节点可原地保留。
      if (p->is_aligned(align_memory) && 
          p->is_n_align_sized(align_size) && 
          p->length()) {
        /*cout << " segment " << (void*)p->c_str()
  	     << " offset " << ((unsigned long)p->c_str() & (align - 1))
  	     << " length " << p->length()
  	     << " " << (p->length() & (align - 1)) << " ok" << std::endl;
        */
        // 前驱跟到已保留节点，下一轮从其后开始。
        p_prev = p++;
        continue;
      }
      
      // consolidate unaligned items, until we get something that is sized+aligned
      // 先把相邻的待整理节点移到临时链，累计本组字节数。
      list unaligned;
      unsigned offset = 0;
      do {
        /*cout << " segment " << (void*)p->c_str()
               << " offset " << ((unsigned long)p->c_str() & (align - 1))
               << " length " << p->length() << " " << (p->length() & (align - 1))
               << " overall offset " << offset << " " << (offset & (align - 1))
  	     << " not ok" << std::endl;
        */
        // 组长决定能否在下一段之前结束合并。
        offset += p->length();
        // no need to reallocate, relinking is enough thankfully to bi::list.
        // 摘下节点但不析构，原链最终字节总量不变，只调整节点数。
        auto p_after = _buffers.erase_after(p_prev);
        _num -= 1;
        // 临时链接手原节点和引用，暂时无需复制数据。
        unaligned._buffers.push_back(*p);
        unaligned._len += p->length();
        unaligned._num += 1;
        // 继续检查摘除后的后继节点。
        p = p_after;
      // 下段不合规、为空或本组尚未凑齐长度单位时继续收集，链尾允许余数。
      } while (p != std::end(_buffers) &&
  	     (!p->is_aligned(align_memory) ||
  	      !p->is_n_align_sized(align_size) ||
  	      (offset % align_size) ||
  	      !p->length()));
      // 单段且首址已对齐时可以复用，末组不足整单位也不会补零。
      if (!(unaligned.is_contiguous() && unaligned._buffers.front().is_aligned(align_memory))) {
        // 多段或地址不合规时按本组实际长度分配对齐空间并拼接。
        unaligned.rebuild(
          ptr_node::create(
            buffer::create_aligned(unaligned._len, align_memory)));
        // 只要有一组执行了重建，最终就报告发生过重建。
        had_to_rebuild = true;
      }
      // 临时链若被重建为空，则没有节点需要插回。
      if (unaligned.get_num_buffers()) {
        // 在原位置插入共享该结果的新节点，让临时链随后释放自己的引用。
        _buffers.insert_after(p_prev, *ptr_node::create(unaligned._buffers.front()).release());
        _num += 1;
      } else {
        // a bufferlist containing only 0-length bptrs is rebuilt as empty
      }
      ++p_prev;
    }
    return had_to_rebuild;
  }
  
  // 用系统页大小同时约束每段起点和长度单位。
  bool buffer::list::rebuild_page_aligned()
  {
   return  rebuild_aligned(CEPH_PAGE_SIZE);
  }

  // 为将来的追加保留连续容量，不增加可读字节数。
  void buffer::list::reserve(size_t prealloc)
  {
    // 现有追加区能容纳请求时保持原布局。
    if (get_append_buffer_unused_tail_length() < prealloc) {
      // 容量不足时单独申请能放下全部预留字节的对齐块。
      auto ptr = ptr_node::create(buffer::create_small_page_aligned(prealloc));
      // 把新块的可见长度置零，保留底层容量。
      ptr->set_length(0);   // unused, so far.
      // 登记新的追加节点并移交链表，节点数增加而总长不变。
      _carriage = ptr.get();
      _buffers.push_back(*ptr.release());
      _num += 1;
    }
  }

  // 把源链的节点整体移到末尾，供破坏性编码等路径转交数据。
  void buffer::list::claim_append(list& bl)
  {
    // check overflow
    // 检查合并后的无符号字节数是否回绕。
    assert(_len + bl._len >= _len);
    // steal the other guy's buffers
    // 同时累加逻辑长度和节点数，保留目标原来的追加位置。
    _len += bl._len;
    _num += bl._num;
    // 直接拼接节点，避免为每段新建视图或复制字节。
    _buffers.splice_back(bl._buffers);
    // 源链已移空，清除它的追加指针和统计值。
    bl.clear();
  }

  // 在链尾增加单个字节，优先复用已有的可写余量。
  void buffer::list::append(char c)
  {
    // put what we can into the existing append_buffer.
    unsigned gap = get_append_buffer_unused_tail_length();
    // 追加区耗尽时新建固定大小的组合块。
    if (!gap) {
      // make a new buffer!
      // 扣除控制块开销后确定数据容量，并沿用当前链的池归属。
      auto buf = ptr_node::create(
	raw_combined::create(CEPH_BUFFER_APPEND_SIZE, 0, get_mempool()));
      // 先以空节点接入，实际写入后才增加可见长度。
      buf->set_length(0);   // unused, so far.
      _carriage = buf.get();
      _buffers.push_back(*buf.release());
      _num += 1;
    // 追加区后已有其他节点时，直接延长旧节点会改变字节顺序。
    } else if (unlikely(_carriage != &_buffers.back())) {
      // 从旧视图末端切出零长视图挂到链尾，继续利用同一块空间。
      auto bptr = ptr_node::create(*_carriage, _carriage->length(), 0);
      _carriage = bptr.get();
      _buffers.push_back(*bptr.release());
      _num += 1;
    }
    // 节点追加负责增长段长，链表再单独累计一个字节。
    _carriage->append(c);
    _len++;
  }

  // 没有可追加节点时共用这个无底层存储的哨兵。
  buffer::ptr_node buffer::list::always_empty_bptr;

  // 为放不下的追加内容申请新尾段，返回仍为空的可写节点。
  buffer::ptr_node& buffer::list::refill_append_space(const unsigned len)
  {
    // make a new buffer.  fill out a complete page, factoring in the
    // raw_combined overhead.
    // 先对齐所需数据字节数，再加上尾部控制块的大小。
    size_t need = round_up_to(len, sizeof(size_t)) + sizeof(raw_combined);
    // 整块申请量向上取到分配单位的整数倍。
    size_t alen = round_up_to(need, CEPH_BUFFER_ALLOC_UNIT);
    // 只有当前追加节点就在链尾时才参考前次容量增长。
    if (_carriage == &_buffers.back()) {
      // 将旧容量按分配单位取整后翻倍，减少连续小写入的分配次数。
      size_t nlen = round_up_to(_carriage->raw_length(), CEPH_BUFFER_ALLOC_UNIT) * 2;
      // 限制推测出的增长量，本次实际需求较大时仍须一次满足。
      nlen = std::min(nlen, CEPH_BUFFER_ALLOC_UNIT_MAX);
      alen = std::max(alen, nlen);
    }
    // 从整块预算扣除控制块，剩余才是可用数据容量。
    alen -= sizeof(raw_combined);

    // 直接选择组合布局，基于尾段确定内存池。
    auto new_back = \
      ptr_node::create(raw_combined::create(alen, 0, get_mempool()));
    // 新容量尚未填入数据，登记追加位置并只增长节点数。
    new_back->set_length(0);   // unused, so far.
    _carriage = new_back.get();
    _buffers.push_back(*new_back.release());
    _num += 1;
    // 交回链表持有的尾节点，由调用方决定写入多少字节。
    return _buffers.back();
  }

  // 按值返回共享零块的视图，每个接收者独立持有引用。
  buffer::ptr buffer::list::always_zeroed_bptr() {
    // See https://en.cppreference.com/w/cpp/language/storage_duration.html
    // Section on static block variables states that since C++11 this is
    // lazily evaluated and thread safe.
    // 局部静态对象仅在首次调用时初始化，线程间共享的是同一块零页。
    static ptr always_zeroed_bptr = raw_zeros::create();
    return always_zeroed_bptr;
  }

  // 将连续输入复制到链尾，先用旧块余量，再为余下字节扩容。
  void buffer::list::append(const char *data, unsigned len)
  {
    // 总长在复制和分配前一次计入，后续分配异常时此处没有回滚。
    _len += len;

    // 以追加节点的剩余容量限制第一轮复制量。
    const unsigned free_in_last = get_append_buffer_unused_tail_length();
    const unsigned first_round = std::min(len, free_in_last);
    // 只有实际可写入字节时才使用追加节点的底层指针。
    if (first_round) {
      // _buffers and carriage can desynchronize when 1) a new ptr
      // we don't own has been added into the _buffers 2) _buffers
      // has been emptied as as a result of std::move or stolen by
      // claim_append.
      // 在追加区之后插入过共享段时，必须把新内容接到这些段之后。
      if (unlikely(_carriage != &_buffers.back())) {
        // 用原追加区末端建立零长尾节点，保留旧节点的逻辑位置。
        auto bptr = ptr_node::create(*_carriage, _carriage->length(), 0);
	_carriage = bptr.get();
	_buffers.push_back(*bptr.release());
        _num += 1;
      }
      // What ptr::append() does, minus its checks: first_round is no more
      // than the room just measured, so the carriage has a raw.  Most
      // appends are the few bytes of an encoded integer, for which the
      // call and the checks cost more than the copy.
      ptr& c = *_carriage;
      // 从视图末端直接复制已核定能放下的字节。
      maybe_inline_memcpy(c._raw->get_data() + c._off + c._len, data,
			  first_round, 32);
      // 本轮只更新段长，整链长度已在入口累计。
      c._len += first_round;
    }

    // 扣掉已复制部分，剩余全放进同一个新节点。
    const unsigned second_round = len - first_round;
    // 输入恰好放下时无需再分配。
    if (second_round) {
      // 按剩余字节申请新尾段，从源区尚未复制的位置继续。
      auto& new_back = refill_append_space(second_round);
      new_back.append(data + first_round, second_round);
    }
  }

  // 为连续编码器提供写指针和两级长度的地址，由编码器刷新时提交实际增量。
  buffer::list::reserve_t buffer::list::obtain_contiguous_space(
    const unsigned len)
  {
    // note: if len < the normal append_buffer size it *might*
    // be better to allocate a normal-sized append_buffer and
    // use part of it.  however, that optimizes for the case of
    // old-style types including new-style types.  and in most
    // such cases, this won't be the very first thing encoded to
    // the list, so append_buffer will already be allocated.
    // OTOH if everything is new-style, we *should* allocate
    // only what we need and conserve memory.
    // 剩余空间不足时整段另行分配，避免一个编码区间跨节点。
    if (unlikely(get_append_buffer_unused_tail_length() < len)) {
      // 新建恰能容纳请求的节点，并将所有权交给链表。
      auto new_back = \
	buffer::ptr_node::create(buffer::create(len)).release();
      // 预留区尚无有效数据，暂不计入可见长度。
      new_back->set_length(0);   // unused, so far.
      _buffers.push_back(*new_back);
      _num += 1;
      _carriage = new_back;
      // 返回首个可写地址以及节点和链表的长度字段，使用期间须保持节点有效。
      return { new_back->c_str(), &new_back->_len, &_len };
    } else {
      // 复用路径需要已有节点，即使本次只请求零字节。
      ceph_assert(!_buffers.empty());
      // 可写余量在较早节点时，先在链尾建立同一块的后续视图。
      if (unlikely(_carriage != &_buffers.back())) {
        auto bptr = ptr_node::create(*_carriage, _carriage->length(), 0);
	_carriage = bptr.get();
	_buffers.push_back(*bptr.release());
        _num += 1;
      }
      // 从已有内容末端继续编码，刷新时同时更新两处长度。
      return { _carriage->end_c_str(), &_carriage->_len, &_len };
    }
  }

  // 追加非空左值视图时新建节点并共享底层字节。
  void buffer::list::append(const ptr& bp)
  {
      push_back(bp);
  }

  // 转移非空右值视图的引用，所调用的重载会重置追加指针。
  void buffer::list::append(ptr&& bp)
  {
      push_back(std::move(bp));
  }

  // 追加指定切片，优先与共享同一底层块的相邻尾段合并。
  void buffer::list::append(const ptr& bp, unsigned off, unsigned len)
  {
    // 偏移相对传入视图，切片必须完全落在该视图内。
    ceph_assert(len+off <= bp.length());
    // 只有已有尾段才有机会消除节点边界。
    if (!_buffers.empty()) {
      ptr &l = _buffers.back();
      // 除控制块相同外，旧尾偏移还须恰好等于新切片起点。
      if (l._raw == bp._raw && l.end() == bp.start() + off) {
	// yay contiguous with tail bp!
        // 合并只扩大尾段和总长度，节点数及引用次数不变。
	l.set_length(l.length()+len);
	_len += len;
	return;
      }
    }
    // add new item to list
    // 无法合并时新建持有引用的切片节点，并计入长度与节点数。
    _buffers.push_back(*ptr_node::create(bp, off, len).release());
    _len += len;
    _num += 1;
  }

  // 逐节点共享源链数据，设备异步读在此建立输出引用，数据就绪仍要等完成通知。
  void buffer::list::append(const list& bl)
  {
    // 源节点逐个对应目标新节点，先累计两项统计值。
    _len += bl._len;
    _num += bl._num;
    // 每个新节点独立持有原块，源链释放后目标仍可引用其内容。
    for (const auto& node : bl._buffers) {
      _buffers.push_back(*ptr_node::create(node).release());
    }
  }

  // 按行读入文本，输出换行规则会改变原始字节序列。
  void buffer::list::append(std::istream& in)
  {
    // 循环以流的结束标志为准，未单独判断其他失败状态。
    while (!in.eof()) {
      std::string s;
      // 读取时去掉换行，再按字符串长度追加正文。
      getline(in, s);
      append(s.c_str(), s.length());
      // 只为非空行补换行，空行不会在输出中占位。
      if (s.length())
	append("\n", 1);
    }
  }

  // 为稍后回填的字段预留连续区间，返回的地址依赖原存储保持有效。
  buffer::list::contiguous_filler buffer::list::append_hole(const unsigned len)
  {
    // 预留长度立即计入总长，调用方须在读取或发送前完成填充。
    _len += len;

    // 旧尾放不下整个字段时不拆分，改在新块上留出完整空间。
    if (unlikely(get_append_buffer_unused_tail_length() < len)) {
      // make a new append_buffer.  fill out a complete page, factoring in
      // the raw_combined overhead.
      // 申请新尾段并把待填区间纳入可见长度。
      auto& new_back = refill_append_space(len);
      new_back.set_length(len);
      return { new_back.c_str() };
    // 余量来自较早节点时，先把这段余量接到逻辑尾部。
    } else if (unlikely(_carriage != &_buffers.back())) {
      auto bptr = ptr_node::create(*_carriage, _carriage->length(), 0);
      _carriage = bptr.get();
      _buffers.push_back(*bptr.release());
      _num += 1;
    }
    // 扩展后从新尾回退预留长度，得到字段起点。
    _carriage->set_length(_carriage->length() + len);
    return { _carriage->end_c_str() - len };
  }

  // 在链首插入独立且可写的全零节点。
  void buffer::list::prepend_zero(unsigned len)
  {
    // 按指定长度分配新段，新存储没有旧校验需要清除。
    auto bp = ptr_node::create(len);
    bp->zero(false);
    // 增加长度和节点数，原有尾部追加位置不受影响。
    _len += len;
    _num += 1;
    _buffers.push_front(*bp.release());
  }
  
  // 用共享零页表示长零串，追加的切片不能作为普通可写区使用。
  void buffer::list::append_zero2(unsigned len)
  {
    // 逻辑字节数只计一次，物理零区可被反复引用。
    _len += len;
    // 每轮最多追加整个共享区，最后一次只取所需前缀。
    while (len > 0) {
      const auto round_size = std::min(len, always_zeroed_bptr().length());
      // 每个节点都从同一个零块的起点切片，保留独立引用。
      auto bptr = ptr_node::create(always_zeroed_bptr(), 0, round_size);
      // 挂入链尾但不把共享零块登记为可写追加区。
      _buffers.push_back(*bptr.release());
      _num += 1;
      // 按本轮实际表示的字节数缩小剩余请求。
      len -= round_size;
    }
  }

  // 在可写存储中实际填零，优先利用追加区余量。
  void buffer::list::append_zero(unsigned len)
  {
    // 无论分几段完成，逻辑长度都只增长一次。
    _len += len;

    // 先算原有容量能容纳多少零字节。
    const unsigned free_in_last = get_append_buffer_unused_tail_length();
    const unsigned first_round = std::min(len, free_in_last);
    if (first_round) {
      // 旧追加区已偏离链尾时，切出新尾视图以保留已有数据顺序。
      if (unlikely(_carriage != &_buffers.back())) {
        auto bptr = ptr_node::create(*_carriage, _carriage->length(), 0);
	_carriage = bptr.get();
	_buffers.push_back(*bptr.release());
        _num += 1;
      }
      // 在旧容量中只清零新增部分，保留原有字节。
      _carriage->append_zeros(first_round);
    }

    const unsigned second_round = len - first_round;
    // 剩余零串非空才另行扩容。
    if (second_round) {
      // 新段的可见长度取剩余量，额外分配的空间留给以后追加。
      auto& new_back = refill_append_space(second_round);
      new_back.set_length(second_round);
      // 新块没有旧校验记录，跳过失效操作。
      new_back.zero(false);
    }
  }

  
  /*
   * get a char
   */
  // 用整链的逻辑下标查找对应节点中的字节。
  const char& buffer::list::operator[](unsigned n) const
  {
    // 尾后下标也越界，在扫描节点前拒绝。
    if (n >= _len)
      throw end_of_buffer();
    
    // 依次扣除完整节点的长度，直到下标落在本段。
    for (const auto& node : _buffers) {
      if (n >= node.length()) {
	n -= node.length();
	continue;
      }
      // 此时剩下的下标已相对当前视图起点。
      return node[n];
    }
    // 合法下标却找不到节点说明总长度与链内数据不一致。
    ceph_abort();
  }

  /*
   * return a contiguous ptr to whole bufferlist contents.
   */
  // 提供覆盖全部内容的连续地址，必要时重建会替换原节点。
  char *buffer::list::c_str()
  {
    // 只预留了空间而无有效字节时也返回空指针。
    if (const auto len = length(); len == 0) {
      return nullptr;                         // no non-empty buffers
    // 首段未覆盖全部字节才重新拼接，尾随空节点无需复制。
    } else if (len != _buffers.front().length()) {
      rebuild();
    } else {
      // there are two *main* scenarios that hit this branch:
      //   1. bufferlist with single, non-empty buffer;
      //   2. bufferlist with single, non-empty buffer followed by
      //      empty buffer. splice() tries to not waste our appendable
      //      space; to carry it an empty bptr is added at the end.
      // we account for these and don't rebuild unnecessarily
    }
    // 调用方借用首段地址，不能假设末端有字符串终止符。
    return _buffers.front().c_str();
  }

  // 复制成独立字符串，保留原链的分段结构。
  string buffer::list::to_str() const {
    string s;
    // 按总长度预留目标容量，减少逐段追加时的重新分配。
    s.reserve(length());
    for (const auto& node : _buffers) {
      // 跳过空节点，其他段按显式长度保留内嵌零字节。
      if (node.length()) {
	s.append(node.c_str(), node.length());
      }
    }
    return s;
  }

  // 用另一条链的指定逻辑区间替换当前内容，底层字节仍共享。
  void buffer::list::substr_of(const list& other, unsigned off, unsigned len)
  {
    // 越界先抛异常，原有目标此时尚未清空。
    if (off + len > other.length())
      throw end_of_buffer();

    // 先释放目标旧节点，因此源链须独立于目标。
    clear();

    // skip off
    auto curbuf = std::cbegin(other._buffers);
    // 扣去起点前的完整节点，把全局偏移换算成首段内偏移。
    while (off > 0 && off >= curbuf->length()) {
      // skip this buffer
      //cout << "skipping over " << *curbuf << std::endl;
      off -= (*curbuf).length();
      ++curbuf;
    }
    // 只有空请求允许起点位于链尾。
    ceph_assert(len == 0 || curbuf != std::cend(other._buffers));
    
    // 按剩余长度逐段建立新视图，不继承源链的追加指针。
    while (len > 0) {
      // partial?
      // 终点在当前段内时只取最后这段子区间。
      if (off + len < curbuf->length()) {
	//cout << "copying partial of " << *curbuf << std::endl;
        // 新节点持有原块引用，计入剩余长度后即可停止。
	_buffers.push_back(*ptr_node::create(*curbuf, off, len).release());
	_len += len;
        _num += 1;
	break;
      }
      
      // through end
      //cout << "copying end (all?) of " << *curbuf << std::endl;
      // 否则从段内起点一直取到段尾。
      unsigned howmuch = curbuf->length() - off;
      // 追加共享视图并分别累计逻辑字节和节点数。
      _buffers.push_back(*ptr_node::create(*curbuf, off, howmuch).release());
      _len += howmuch;
      _num += 1;
      // 后续节点从零偏移开始，只需继续满足剩余长度。
      len -= howmuch;
      off = 0;
      ++curbuf;
    }
  }

  // funky modifer
  // 从本链移除一段字节，可选地把移出的区间追加到接收链。
  void buffer::list::splice(unsigned off, unsigned len, list *claim_by /*, bufferlist& replace_with */)
  {    // fixme?
    // 空操作直接返回，不检查起点。
    if (len == 0)
      return;

    // 非空请求先检查起点，调用方还须保证要移除的长度足够可读。
    if (off >= length())
      throw end_of_buffer();

    ceph_assert(len > 0);
    //cout << "splice off " << off << " len " << len << " ... mylen = " << length() << std::endl;
      
    // skip off
    // 保留当前节点及其前驱，以便在单链表上插入和摘除。
    auto curbuf = std::begin(_buffers);
    auto curbuf_prev = _buffers.before_begin();
    // 逐段消耗起始偏移，直到边界或目标段内部。
    while (off > 0) {
      ceph_assert(curbuf != std::end(_buffers));
      // 起点在本段末端或更远时，整段保留并向后移动前驱。
      if (off >= (*curbuf).length()) {
	// skip this buffer
	//cout << "off = " << off << " skipping over " << *curbuf << std::endl;
	off -= (*curbuf).length();
	curbuf_prev = curbuf++;
      } else {
	// somewhere in this buffer!
	//cout << "off = " << off << " somewhere in " << *curbuf << std::endl;
	break;
      }
    }
    
    // 起点落在段内时，先用独立视图保留原节点的前缀。
    if (off) {
      // add a reference to the front bit, insert it before curbuf (which
      // we'll lose).
      //cout << "keeping front " << off << " of " << *curbuf << std::endl;
      // 在原节点前插入前缀，稍后会从原节点扣掉这部分长度。
      _buffers.insert_after(curbuf_prev,
			    *ptr_node::create(*curbuf, 0, off).release());
      _len += off;
      _num += 1;
      // 新前缀成为删除区间的前驱。
      ++curbuf_prev;
    }
    
    // 每轮移除当前节点的一部分或全部剩余字节。
    while (len > 0) {
      // partial or the last (appendable) one?
      // 终点在本段内部时原节点可缩成后缀，无需摘链。
      if (const auto to_drop = off + len; to_drop < curbuf->length()) {
	//cout << "keeping end of " << *curbuf << ", losing first " << off+len << std::endl;
        // 先把真正移出的区间交给接收链，避免混入已保留的前缀。
	if (claim_by) 
	  claim_by->append(*curbuf, off, len);
        // 前移视图起点并缩短长度，同时抵消先前额外计入的前缀。
	curbuf->set_offset(to_drop + curbuf->offset());    // ignore beginning big
	curbuf->set_length(curbuf->length() - to_drop);
	_len -= to_drop;
	//cout << " now " << *curbuf << std::endl;
	break;
      }

      // hose though the end
      // 跨过段尾时只把起点之后的字节算作本轮移除量。
      unsigned howmuch = curbuf->length() - off;
      //cout << "discarding " << howmuch << " of " << *curbuf << std::endl;
      // 接收链若存在，就在释放原节点之前取得它的后半段引用。
      if (claim_by) 
	claim_by->append(*curbuf, off, howmuch);
      // 原节点整体退出逻辑内容，保留的前缀已另行记账。
      _len -= curbuf->length();
      // 当前节点若负责追加，保留底层未用容量以供后续写入。
      if (curbuf == _carriage) {
        // no need to reallocate, shrinking and relinking is enough.
        // 先摘链再把起点移至旧尾，零长视图重新挂到末尾，节点数不变。
        curbuf = _buffers.erase_after(curbuf_prev);
	_carriage->set_offset(_carriage->offset() + _carriage->length());
	_carriage->set_length(0);
	_buffers.push_back(*_carriage);
      } else {
        // 普通节点直接摘除并释放引用，前驱不动以继续删除后继。
	curbuf = _buffers.erase_after_and_dispose(curbuf_prev);
	_num -= 1;
      }
      // 从剩余请求扣掉实际移出量，后续节点都从头开始。
      len -= howmuch;
      off = 0;
    }

    // splice in *replace (implement me later?)
  }

  // 按指定范围向输出流写二进制内容，不必把整链合成单块。
  void buffer::list::write(int off, int len, std::ostream& out) const
  {
    list s;
    // 先用共享切片限定范围，越界在写流之前抛出。
    s.substr_of(*this, off, len);
    for (const auto& node : s._buffers) {
      // 空段不写，非空段以自身长度输出。
      if (node.length()) {
	out.write(node.c_str(), node.length());
      }
    }
  }
  
// 把本链的二进制内容编码成连续的 Base64 文本并追加到输出链。
void buffer::list::encode_base64(buffer::list& o)
{
  // 按每三字节产生四个字符估算空间，并留出末组补齐余量。
  bufferptr bp(length() * 4 / 3 + 3);
  // 输入若分散在多段，取连续地址时可能重建原链。
  int l = ceph_armor(bp.c_str(), bp.c_str() + bp.length(), c_str(), c_str() + length());
  // 只公开实际编码出的字符数，再把结果视图移入目标。
  bp.set_length(l);
  o.push_back(std::move(bp));
}

// 将输入链的 Base64 文本解到独立缓冲，成功后才追加结果。
void buffer::list::decode_base64(buffer::list& e)
{
  // 以四个字符还原至多三个字节估算目标容量。
  bufferptr bp(4 + ((e.length() * 3) / 4));
  // 解码器同时接收输入和输出边界，格式或空间错误以负值返回。
  int l = ceph_unarmor(bp.c_str(), bp.c_str() + bp.length(), e.c_str(), e.c_str() + e.length());
  // 失败时把错误转为输入格式异常，临时缓冲由栈展开回收。
  if (l < 0) {
    std::ostringstream oss;
    oss << "decode_base64: decoding failed:\n";
    hexdump(oss);
    throw buffer::malformed_input(oss.str().c_str());
  }
  // 核对产出未超过预留容量，裁掉余量再转交当前链。
  ceph_assert(l <= (int)bp.length());
  bp.set_length(l);
  push_back(std::move(bp));
}

// 从指定文件偏移读取至多给定字节数并追加，正常返回值为零。
ssize_t buffer::list::pread_file(const char *fn, uint64_t off, uint64_t len, std::string *error)
{
  int fd;
  // 文件名为短横线时复制标准输入描述符，以便独立关闭，文件位置仍共享。
  if (strcmp(fn, "-") == 0) {
    /* FIXME dup3 for O_CLOEXEC */
    fd = TEMP_FAILURE_RETRY(::dup(STDIN_FILENO));
  } else {
    // 普通路径以只读方式打开，遇到信号中断重试。
    fd = TEMP_FAILURE_RETRY(::open(fn, O_RDONLY|O_CLOEXEC|O_BINARY));
  }
  // 获取描述符失败时保存原始错误号，写入说明并返回负值。
  if (fd < 0) {
    int err = errno;
    std::ostringstream oss;
    oss << "can't open " << fn << ": " << cpp_strerror(err);
    *error = oss.str();
    return -err;
  }

  struct stat st;
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(&st, 0, sizeof(st));
  // 用文件大小限定区间，查询失败时保留错误号供关闭后返回。
  if (::fstat(fd, &st) < 0) {
    int err = errno;
    std::ostringstream oss;
    oss << "bufferlist::read_file(" << fn << "): stat error: "
        << cpp_strerror(err);
    *error = oss.str();
    // 释放已取得的描述符，忽略关闭结果以保留查询错误。
    VOID_TEMP_FAILURE_RETRY(::close(fd));
    return -err;
  }

  // 起点超过文件末端时填写说明并关闭文件，返回零且不追加。
  if (off > (uint64_t)st.st_size) {
    std::ostringstream oss;
    oss << "bufferlist::read_file(" << fn << "): read error: size < offset";
    *error = oss.str();
    VOID_TEMP_FAILURE_RETRY(::close(fd));
    return 0;
  }

  // 用文件剩余长度截短请求，起点正好在末尾时长度为零。
  if (len > st.st_size - off) {
    len = st.st_size - off;
  }
  // 先改变描述符位置再顺序读取，因此输入需要支持定位。
  ssize_t ret = lseek64(fd, off, SEEK_SET);
  // 定位未到目标就直接返回负错误号，此路径未关闭已取得的描述符。
  if (ret != (ssize_t)off) {
    return -errno;
  }

  // 从定位后的当前位置读取，链表只接收实际读到的字节。
  ret = read_fd(fd, len);
  // 读取失败时记录原因并关闭描述符，向上保留原负值。
  if (ret < 0) {
    std::ostringstream oss;
    oss << "bufferlist::read_file(" << fn << "): read error:"
	<< cpp_strerror(ret);
    *error = oss.str();
    VOID_TEMP_FAILURE_RETRY(::close(fd));
    return ret;
  // 提前到达文件尾只写警告，已追加的数据仍然有效。
  } else if (ret != (ssize_t)len) {
    // Premature EOF.
    // Perhaps the file changed between stat() and read()?
    std::ostringstream oss;
    oss << "bufferlist::read_file(" << fn << "): warning: got premature EOF.";
    *error = oss.str();
    // not actually an error, but weird
  }
  // 成功和短读共用关闭路径，调用方需从链长变化判断新增字节数。
  VOID_TEMP_FAILURE_RETRY(::close(fd));
  return 0;
}

// 按查询到的文件大小追加数据，通过错误字符串补充失败或短读信息。
int buffer::list::read_file(const char *fn, std::string *error)
{
  int fd;
  // 复制标准输入后只关闭副本，普通文件则单独打开。
  if (strcmp(fn, "-") == 0) {
    /* FIXME dup3 for O_CLOEXEC */
    fd = TEMP_FAILURE_RETRY(::dup(STDIN_FILENO));
  } else {
    fd = TEMP_FAILURE_RETRY(::open(fn, O_RDONLY|O_CLOEXEC|O_BINARY));
  }
  // 打开失败时先保存错误号，避免生成说明时覆盖它。
  if (fd < 0) {
    int err = errno;
    std::ostringstream oss;
    oss << "can't open " << fn << ": " << cpp_strerror(err);
    *error = oss.str();
    return -err;
  }

  struct stat st;
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(&st, 0, sizeof(st));
  // 读取长度取自文件元数据，查询失败则无法继续分配。
  if (::fstat(fd, &st) < 0) {
    int err = errno;
    std::ostringstream oss;
    oss << "bufferlist::read_file(" << fn << "): stat error: "
        << cpp_strerror(err);
    *error = oss.str();
    // 关闭本次打开的描述符后返回查询错误。
    VOID_TEMP_FAILURE_RETRY(::close(fd));
    return -err;
  }

  // 按查询时的大小读取，文件随后增长的部分不在请求范围内。
  ssize_t ret = read_fd(fd, st.st_size);
  // 负值表示读取失败，关闭后返回同一个错误。
  if (ret < 0) {
    std::ostringstream oss;
    oss << "bufferlist::read_file(" << fn << "): read error:"
	<< cpp_strerror(ret);
    *error = oss.str();
    VOID_TEMP_FAILURE_RETRY(::close(fd));
    return ret;
  }
  // 文件缩短等情况会导致短读，保留已读前缀并写入警告。
  else if (ret != st.st_size) {
    // Premature EOF.
    // Perhaps the file changed between stat() and read()?
    std::ostringstream oss;
    oss << "bufferlist::read_file(" << fn << "): warning: got premature EOF.";
    *error = oss.str();
    // not actually an error, but weird
  }
  // 关闭文件后返回状态零，实际字节数已计入链表。
  VOID_TEMP_FAILURE_RETRY(::close(fd));
  return 0;
}

// 从调用方持有的描述符读取，返回实际字节数或负错误号。
ssize_t buffer::list::read_fd(int fd, size_t len)
{
  // 先用独占节点承接输入，读取失败时自动释放而不接入链表。
  auto bp = ptr_node::create(buffer::create(len));
  // 底层循环处理短读和信号中断，到文件尾返回累计量。
  ssize_t ret = safe_read(fd, (void*)bp->c_str(), len);
  // 非负结果都移交节点，读到零字节也可能留下空节点。
  if (ret >= 0) {
    // 可见长度只覆盖已初始化数据，未填满的容量留在尾部。
    bp->set_length(ret);
    push_back(std::move(bp));
  }
  return ret;
}

// 从套接字接收数据，描述符仍由调用方负责关闭。
ssize_t buffer::list::recv_fd(int fd, size_t len)
{
  // 在独立节点中接收，出错时不会向链表暴露未完成的内容。
  auto bp = ptr_node::create(buffer::create(len));
  // 平台封装负责重试可恢复的中断，对端关闭时返回累计字节数。
  ssize_t ret = safe_recv(fd, (void*)bp->c_str(), len);
  // 只在非负返回时收缩可见长度并把节点移入链表。
  if (ret >= 0) {
    bp->set_length(ret);
    push_back(std::move(bp));
  }
  return ret;
}

// 创建或截断文件后写入整条链，失败不会恢复原文件内容。
int buffer::list::write_file(const char *fn, int mode)
{
  // 创建时使用传入权限，已有文件在打开时即被截断。
  int fd = TEMP_FAILURE_RETRY(::open(fn, O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC|O_BINARY, mode));
  // 打开失败没有描述符需要关闭，保存并返回负错误号。
  if (fd < 0) {
    int err = errno;
    cerr << "bufferlist::write_file(" << fn << "): failed to open file: "
	 << cpp_strerror(err) << std::endl;
    return -err;
  }
  // 分段写入由描述符接口完成，此处负责文件生命周期。
  int ret = write_fd(fd);
  // 写入失败仍关闭描述符，保留首个写错误，已写前缀可能留在文件中。
  if (ret) {
    cerr << "bufferlist::write_fd(" << fn << "): write_fd error: "
	 << cpp_strerror(ret) << std::endl;
    VOID_TEMP_FAILURE_RETRY(::close(fd));
    return ret;
  }
  // 写入成功后还要检查关闭错误，此路径没有额外执行持久化同步。
  if (TEMP_FAILURE_RETRY(::close(fd))) {
    int err = errno;
    cerr << "bufferlist::write_file(" << fn << "): close error: "
	 << cpp_strerror(err) << std::endl;
    return -err;
  }
  return 0;
}

// 在指定文件偏移写完一批向量，短写时就地调整调用方提供的向量描述。
static int do_writev(int fd, struct iovec *vec, uint64_t offset, unsigned veclen, unsigned bytes)
{
  // 剩余量按字节计算，零字节批次无需发起系统调用。
  while (bytes > 0) {
    ssize_t r = 0;
    // 优先使用定位写，回退路径先移动共享文件位置再写，定位失败直接返回。
#ifdef HAVE_PWRITEV
    r = ::pwritev(fd, vec, veclen, offset);
#else
    r = ::lseek64(fd, offset, SEEK_SET);
    if (r != offset) {
      return -errno;
    }
    r = ::writev(fd, vec, veclen);
#endif
    // 向量写失败时只有信号中断会原位置重试，其他错误保留已写前缀。
    if (r < 0) {
      if (errno == EINTR)
        continue;
      return -errno;
    }

    // 以实际写入量推进文件位置并更新待写字节数。
    bytes -= r;
    offset += r;
    // 全部写完即可返回，无需再修改向量。
    if (bytes == 0) break;

    // 将本次写入量分摊到向量头部，找到下一次写入的首字节。
    while (r > 0) {
      // 完整写出的项直接移出待写范围，同时减少剩余项数。
      if (vec[0].iov_len <= (size_t)r) {
        // drain this whole item
        r -= vec[0].iov_len;
        ++vec;
        --veclen;
      } else {
        // 落在项内时只跳过已写前缀，下一轮从该项剩余部分继续。
        vec[0].iov_base = (char *)vec[0].iov_base + r;
        vec[0].iov_len -= r;
        break;
      }
    }
  }
  return 0;
}

// 非 Windows 顺序写跳过空段，按 IOV_MAX 分批，短写后调整首项地址和长度再试。
// 同平台发送复用顺序写，定位写则交给 do_writev，整批成功后才推进批次偏移。
// Windows 分别调用文件写和套接字发送，短写后这里仅缩减请求长度，传入的仍是段首地址。
#ifndef _WIN32
int buffer::list::write_fd(int fd) const
{
  // use writev!
  iovec iov[IOV_MAX];
  int iovlen = 0;
  ssize_t bytes = 0;

  auto p = std::cbegin(_buffers);
  while (p != std::cend(_buffers)) {
    if (p->length() > 0) {
      iov[iovlen].iov_base = (void *)p->c_str();
      iov[iovlen].iov_len = p->length();
      bytes += p->length();
      iovlen++;
    }
    ++p;

    if (iovlen == IOV_MAX ||
	p == _buffers.end()) {
      iovec *start = iov;
      int num = iovlen;
      ssize_t wrote;
    retry:
      wrote = ::writev(fd, start, num);
      if (wrote < 0) {
	int err = errno;
	if (err == EINTR)
	  goto retry;
	return -err;
      }
      if (wrote < bytes) {
	// partial write, recover!
	while ((size_t)wrote >= start[0].iov_len) {
	  wrote -= start[0].iov_len;
	  bytes -= start[0].iov_len;
	  start++;
	  num--;
	}
	if (wrote > 0) {
	  start[0].iov_len -= wrote;
	  start[0].iov_base = (char *)start[0].iov_base + wrote;
	  bytes -= wrote;
	}
	goto retry;
      }
      iovlen = 0;
      bytes = 0;
    }
  }
  return 0;
}

int buffer::list::send_fd(int fd) const {
  return buffer::list::write_fd(fd);
}

int buffer::list::write_fd(int fd, uint64_t offset) const
{
  iovec iov[IOV_MAX];

  auto p = std::cbegin(_buffers);
  uint64_t left_pbrs = get_num_buffers();
  while (left_pbrs) {
    ssize_t bytes = 0;
    unsigned iovlen = 0;
    uint64_t size = std::min<uint64_t>(left_pbrs, IOV_MAX);
    left_pbrs -= size;
    while (size > 0) {
      iov[iovlen].iov_base = (void *)p->c_str();
      iov[iovlen].iov_len = p->length();
      iovlen++;
      bytes += p->length();
      ++p;
      size--;
    }

    int r = do_writev(fd, iov, offset, iovlen, bytes);
    if (r < 0)
      return r;
    offset += bytes;
  }
  return 0;
}
#else
int buffer::list::write_fd(int fd) const
{
  // There's no writev on Windows. WriteFileGather may be an option,
  // but it has strict requirements in terms of buffer size and alignment.
  auto p = std::cbegin(_buffers);
  uint64_t left_pbrs = get_num_buffers();
  while (left_pbrs) {
    int written = 0;
    while (written < p->length()) {
      int r = ::write(fd, p->c_str(), p->length() - written);
      if (r < 0)
        return -errno;

      written += r;
    }

    left_pbrs--;
    p++;
  }

  return 0;
}

int buffer::list::send_fd(int fd) const
{
  // There's no writev on Windows. WriteFileGather may be an option,
  // but it has strict requirements in terms of buffer size and alignment.
  auto p = std::cbegin(_buffers);
  uint64_t left_pbrs = get_num_buffers();
  while (left_pbrs) {
    int written = 0;
    while (written < p->length()) {
      int r = ::send(fd, p->c_str(), p->length() - written, 0);
      if (r < 0)
        return -ceph_sock_errno();

      written += r;
    }

    left_pbrs--;
    p++;
  }

  return 0;
}

int buffer::list::write_fd(int fd, uint64_t offset) const
{
  int r = ::lseek64(fd, offset, SEEK_SET);
  if (r != offset)
    return -errno;

  return write_fd(fd);
}
#endif

// 按系统向量数量上限分批描述链表，SeaStore 用 do_with 保留数据直到异步写结束。
buffer::list::iov_vec_t buffer::list::prepare_iovs() const
{
  // 批内下标按节点计数，全局偏移按字节累计。
  size_t index = 0;
  uint64_t off = 0;
  // 按商加一建立批次数组，恰好整除时末尾会多出一个空批次。
  iov_vec_t iovs{_num / IOV_MAX + 1};
  auto it = iovs.begin();
  // 每个节点占一个向量项，零长节点也参与计数。
  for (auto& bp : _buffers) {
    // 新批次以此前所有节点的累计长度作为相对起点。
    if (index == 0) {
      it->offset = off;
      it->length = 0;
      // 根据已创建批次数算出剩余节点数，最后一批只分配所需项数。
      size_t nr_iov_created = std::distance(iovs.begin(), it);
      it->iov.resize(
	std::min(_num - IOV_MAX * nr_iov_created, (size_t)IOV_MAX));
    }
    // 向量只借用视图首地址及长度，不增加控制块引用。
    it->iov[index].iov_base = (void*)bp.c_str();
    it->iov[index].iov_len = bp.length();
    // 同时累计下一批的起点和本批期望写入量，供完成时核对短写。
    off += bp.length();
    it->length += bp.length();
    // 到达项数上限后切换批次并重置批内下标。
    if (++index == IOV_MAX) {
      // continue with a new vector<iov> if we have more buf
      ++it;
      index = 0;
    }
  }
  return iovs;
}

// 按逻辑顺序串联各段的 CRC32C，消息层可将结果与消息尾中的校验值比较。
__u32 buffer::list::crc32c(__u32 crc) const
{
  // 分别累计本次调用的未命中、直接命中和初值调整次数。
  int cache_misses = 0;
  int cache_hits = 0;
  int cache_adjusts = 0;

  // 每段的输出作为下一段的输入，空段不改变累计值。
  for (const auto& node : _buffers) {
    if (node.length()) {
      raw* const r = node._raw;
      // 以相对原始块的左闭右开区间为键，不同切片不能仅凭地址相同复用结果。
      pair<size_t, size_t> ofs(node.offset(), node.offset() + node.length());
      pair<uint32_t, uint32_t> ccrc;
      // 在该块的自旋锁内匹配区间并取出初值和结果，返回后锁已释放。
      if (r->get_crc(ofs, &ccrc)) {
        // 区间和输入初值都一致时，可直接沿用缓存的段末结果。
	if (ccrc.first == crc) {
	  // got it already
	  crc = ccrc.second;
	  cache_hits++;
	} else {
	  /* If we have cached crc32c(buf, v) for initial value v,
	   * we can convert this to a different initial value v' by:
	   * crc32c(buf, v') = crc32c(buf, v) ^ adjustment
	   * where adjustment = crc32c(0*len(buf), v ^ v')
	   *
	   * http://crcutil.googlecode.com/files/crc-doc.1.0.pdf
	   * note, u for our crc32c implementation is 0
	   */
          // 初值不同时用等长零串计算差值的影响，无需重读该段数据。
	  crc = ccrc.second ^ ceph_crc32c(ccrc.first ^ crc, NULL, node.length());
	  cache_adjusts++;
	}
      } else {
        // 未命中时先保存当前初值，供下次判断是否需要调整。
	cache_misses++;
	uint32_t base = crc;
        // 在缓存锁外读取实际字节，调用方需避免同时修改这段数据。
	crc = ceph_crc32c(crc, (unsigned char*)node.c_str(), node.length());
        // 重新加锁成对发布区间和校验记录，会替换同一块上次缓存的切片。
	r->set_crc(ofs, make_pair(base, crc));
      }
    }
  }

  // 开关只控制全局统计累加，关闭时仍会查询和更新校验缓存。
  if (buffer_track_crc) {
    if (cache_adjusts)
      buffer_cached_crc_adjusted += cache_adjusts;
    if (cache_hits)
      buffer_cached_crc += cache_hits;
    if (cache_misses)
      buffer_missed_crc += cache_misses;
  }

  // 没有非空节点时原样返回调用方的初值。
  return crc;
}

// 使链内各共享块的缓存失效，供绕过常规覆盖接口的写入路径使用。
void buffer::list::invalidate_crc()
{
  // 逐节点处理，共享同一块时可能重复失效。
  for (const auto& node : _buffers) {
    // 仅对有控制块的节点操作，底层用同一把自旋锁清除区间键。
    if (node._raw) {
      node._raw->invalidate_crc();
    }
  }
}

/**
 * Binary write all contents to a C++ stream
 */
// 直接把各段写到二进制流，保持原有分段和引用关系。
void buffer::list::write_stream(std::ostream &out) const
{
  for (const auto& node : _buffers) {
    // 只向流传递非空区间，写入状态由输出流保存。
    if (node.length() > 0) {
      out.write(node.c_str(), node.length());
    }
  }
}


void buffer::list::hexdump(std::ostream &out, bool trailing_newline) const
{
  if (!length())
    return;

  std::ios_base::fmtflags original_flags = out.flags();

  // do our best to match the output of hexdump -C, for better
  // diff'ing!

  out.setf(std::ios::right);
  out.fill('0');

  unsigned per = 16;
  char last_row_char = '\0';
  bool was_same = false, did_star = false;
  for (unsigned o=0; o<length(); o += per) {
    if (o == 0) {
      last_row_char = (*this)[o];
    }

    if (o + per < length()) {
      bool row_is_same = true;
      for (unsigned i=0; i<per && o+i<length(); i++) {
        char current_char = (*this)[o+i];
        if (current_char != last_row_char) {
          if (i == 0) {
            last_row_char = current_char;
            was_same = false;
            did_star = false;
          } else {
	    row_is_same = false;
          }
	}
      }
      if (row_is_same) {
	if (was_same) {
	  if (!did_star) {
	    out << "\n*";
	    did_star = true;
	  }
	  continue;
	}
	was_same = true;
      } else {
	was_same = false;
	did_star = false;
      }
    }
    if (o)
      out << "\n";
    out << std::hex << std::setw(8) << o << " ";

    unsigned i;
    for (i=0; i<per && o+i<length(); i++) {
      if (i == 8)
	out << ' ';
      out << " " << std::setw(2) << ((unsigned)(*this)[o+i] & 0xff);
    }
    for (; i<per; i++) {
      if (i == 8)
	out << ' ';
      out << "   ";
    }
    
    out << "  |";
    for (i=0; i<per && o+i<length(); i++) {
      char c = (*this)[o+i];
      if (isupper(c) || islower(c) || isdigit(c) || c == ' ' || ispunct(c))
	out << c;
      else
	out << '.';
    }
    out << '|' << std::dec;
  }
  if (trailing_newline) {
    out << "\n" << std::hex << std::setw(8) << length();
    out << "\n";
  }

  out.flags(original_flags);
}


// 从外部内存构造单段借用视图，调用方须保证地址在所有引用期间有效。
buffer::list buffer::list::static_from_mem(char* c, size_t l) {
  list bl;
  // 链表接管包装节点，外部数据本身不会被复制或释放。
  bl.push_back(ptr_node::create(create_static(l, c)));
  return bl;
}

// 以首个零字符确定借用范围，终止符不计入链长。
buffer::list buffer::list::static_from_cstring(char* c) {
  return static_from_mem(c, std::strlen(c));
}

// 借用字符串现有存储，字符串析构或重新分配会使地址失效。
buffer::list buffer::list::static_from_string(string& s) {
  // C++14 just has string::data return a char* from a non-const
  // string.
  // 采用字符串记录的长度，因此中间的零字节也包含在视图内。
  return static_from_mem(const_cast<char*>(s.data()), s.length());
  // But the way buffer::list mostly doesn't work in a sane way with
  // const makes me generally sad.
}

// 通过成员相对地址计算预留节点槽的位置，供释放时识别内嵌布局。
// buffer::raw is not a standard layout type.
#define BUF_OFFSETOF(type, field)					\
  (reinterpret_cast<std::uintptr_t>(&(((type*)1024)->field)) - 1024u)

// 判断节点是否位于自身控制块内部，决定外层释放器能否单独删除节点。
bool buffer::ptr_node::dispose_if_hypercombined(
  buffer::ptr_node* const delete_this)
{
  // in case _raw is nullptr
  // 用整数地址加成员偏移推算槽位，无需通过可能为空的指针读取成员。
  const std::uintptr_t bptr =
    (reinterpret_cast<std::uintptr_t>(delete_this->_raw) +
     BUF_OFFSETOF(buffer::raw, bptr_storage));
  // 只有节点自身地址等于预留槽地址才符合内嵌布局。
  const bool is_hypercombined =
    reinterpret_cast<std::uintptr_t>(delete_this) == bptr;
  // 当前禁用内嵌构造，命中会触发强制断言，不能把后面的手动析构当成常规路径。
  if (is_hypercombined) {
    ceph_assert_always("hypercombining is currently disabled" == nullptr);
    delete_this->~ptr_node();
    return true;
  } else {
    // 普通节点交还外层释放器执行 delete，并由视图析构归还引用。
    return false;
  }
}

// 接管新控制块并创建节点，当前实现仍为节点单独分配内存。
std::unique_ptr<buffer::ptr_node, buffer::ptr_node::disposer>
buffer::ptr_node::create_hypercombined(ceph::unique_leakable_ptr<buffer::raw> r)
{
  // FIXME: we don't currently hypercombine buffers due to crashes
  // observed in the rados suite. After fixing we'll use placement
  // new to create ptr_node on buffer::raw::bptr_storage.
  // 由带专用释放器的独占句柄持有节点，直到移入链表。
  return std::unique_ptr<buffer::ptr_node, buffer::ptr_node::disposer>(
    new ptr_node(std::move(r)));
}

// 克隆链表时分配独立节点，复制的视图继续引用同一底层块。
buffer::ptr_node* buffer::ptr_node::cloner::operator()(
  const buffer::ptr_node& clone_this)
{
  return new ptr_node(clone_this);
}

std::ostream& buffer::operator<<(std::ostream& out, const buffer::raw &r) {
  return out << "buffer::raw("
             << (void*)r.get_data() << " len " << r.get_len()
             << " nref " << r.nref.load() << ")";
}

std::ostream& buffer::operator<<(std::ostream& out, const buffer::ptr& bp) {
  if (bp.have_raw())
    out << "buffer::ptr(" << bp.offset() << "~" << bp.length()
	<< " " << (void*)bp.c_str()
	<< " in raw " << (void*)bp.raw_c_str()
	<< " len " << bp.raw_length()
	<< " nref " << bp.raw_nref() << ")";
  else
    out << "buffer:ptr(" << bp.offset() << "~" << bp.length() << " no raw)";
  return out;
}

std::ostream& buffer::operator<<(std::ostream& out, const buffer::list& bl) {
  out << "buffer::list(len=" << bl.length() << ",\n";

  for (const auto& node : bl.buffers()) {
    out << "\t" << node;
    if (&node != &bl.buffers().back()) {
      out << ",\n";
    }
  }
  out << "\n)";
  return out;
}

// 这些独立控制块对象记入元数据池，数据容量另由 raw 基类记账。
MEMPOOL_DEFINE_OBJECT_FACTORY(buffer::raw_malloc, buffer_raw_malloc,
			      buffer_meta);
MEMPOOL_DEFINE_OBJECT_FACTORY(buffer::raw_posix_aligned,
			      buffer_raw_posix_aligned, buffer_meta);
MEMPOOL_DEFINE_OBJECT_FACTORY(buffer::raw_claimed_char, buffer_raw_claimed_char,
			      buffer_meta);
MEMPOOL_DEFINE_OBJECT_FACTORY(buffer::raw_static, buffer_raw_static,
			      buffer_meta);


// 为按页追加的写入器补充一段起点对齐且容量为整页倍数的空间。
void ceph::buffer::list::page_aligned_appender::_refill(size_t len) {
  // 将所需字节数向上补齐到页边界，并满足构造时指定的最小分配字节数。
  const unsigned alloc =
    std::max(min_alloc,
	     shift_round_up(static_cast<unsigned>(len),
			    static_cast<unsigned>(CEPH_PAGE_SHIFT)));
  // 以系统页对齐分配整段，交给新节点持有。
  auto new_back = \
    ptr_node::create(buffer::create_page_aligned(alloc));
  // 先以零有效长度加入链尾，实际追加后再计入逻辑字节。
  new_back->set_length(0);   // unused, so far.
  bl.push_back(std::move(new_back));
}

namespace ceph::buffer {
inline namespace v15_2_0 {

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wnon-virtual-dtor"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wnon-virtual-dtor"
// 在缓冲区专用错误、通用错误条件和负错误号之间建立映射。
class buffer_error_category : public ceph::converting_category {
public:
  // 类别本身不保存某次失败的信息，错误值由调用者传入。
  buffer_error_category(){}
  // 为错误码提供稳定的类别名称。
  const char* name() const noexcept override;
  // 返回固定文本，无需调用者提供可写空间。
  const char* message(int ev, char*, std::size_t) const noexcept override;
  // 为需要自有字符串的调用方提供同一组说明。
  std::string message(int ev) const override;
  // 把专用错误归并成可跨类别比较的通用条件。
  boost::system::error_condition default_error_condition(int ev) const noexcept
    override;
  // 保留基类提供的其他等价比较重载。
  using ceph::converting_category::equivalent;
  // 按映射后的条件判断错误是否等价。
  bool equivalent(int ev, const boost::system::error_condition& c) const
    noexcept override;
  // 为使用负错误号的接口转换缓冲区错误。
  int from_code(int ev) const noexcept override;
};
#pragma GCC diagnostic pop
#pragma clang diagnostic pop

// 所有缓冲区错误共享同一类别名。
const char* buffer_error_category::name() const noexcept {
  return "buffer";
}

// 直接选择固定文本，避免在无异常接口内构造字符串。
const char*
buffer_error_category::message(int ev, char*, std::size_t) const noexcept {
  using ceph::buffer::errc;
  // 零值单独表示没有错误。
  if (ev == 0)
    return "No error";

  // 区分分配失败、越过末端和输入格式异常。
  switch (static_cast<errc>(ev)) {
  case errc::bad_alloc:
    return "Bad allocation";

  case errc::end_of_buffer:
    return "End of buffer";

  case errc::malformed_input:
    return "Malformed input";
  }

  // 无法识别的数值使用统一的未知错误说明。
  return "Unknown error";
}

// 复用固定文本映射并返回独立字符串。
std::string buffer_error_category::message(int ev) const {
  return message(ev, nullptr, 0);
}

// 将具体缓冲区错误映射到通用条件，供上层统一判断。
boost::system::error_condition
buffer_error_category::default_error_condition(int ev)const noexcept {
  using ceph::buffer::errc;
  switch (static_cast<errc>(ev)) {
  // 分配失败保留内存不足这一独立原因。
  case errc::bad_alloc:
    return boost::system::errc::not_enough_memory;
  // 数据不足和输入损坏在通用条件层面都归为读写错误。
  case errc::end_of_buffer:
  case errc::malformed_input:
    return boost::system::errc::io_error;
  }
  // 没有通用映射时保留原类别和数值。
  return { ev, *this };
}

// 比较通用条件时沿用默认映射，避免只比较不同类别中的数值。
bool buffer_error_category::equivalent(int ev, const boost::system::error_condition& c) const noexcept {
  return default_error_condition(ev) == c;
}

// 将缓冲区错误转换为传统接口返回的负错误号。
int buffer_error_category::from_code(int ev) const noexcept {
  using ceph::buffer::errc;
  switch (static_cast<errc>(ev)) {
  // 分配异常转换为内存不足，便于与输入错误区分。
  case errc::bad_alloc:
    return -ENOMEM;

  // 越界和格式错误都返回负 EIO，转换后无法仅凭错误号区分两者。
  case errc::end_of_buffer:
    return -EIO;

  case errc::malformed_input:
    return -EIO;
  }
  // 未列出的数值统一回退到负 EDOM。
  return -EDOM;
}

// 返回进程内共享的静态类别对象，错误码可长期引用它。
const boost::system::error_category& buffer_category() noexcept {
  static const buffer_error_category c;
  return c;
}
}
}
