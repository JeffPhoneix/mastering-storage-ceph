// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Allen Samuels <allen.samuels@sandisk.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef _CEPH_INCLUDE_MEMPOOL_H
#define _CEPH_INCLUDE_MEMPOOL_H

#include <cstddef>
#include <map>
#include <unordered_map>
#include <set>
#include <vector>
#include <list>
#include <mutex>
#include <typeinfo>
#include <boost/container/flat_set.hpp>
#include <boost/container/flat_map.hpp>

#if defined(_GNU_SOURCE)
#  define MEMPOOL_SCHED_GETCPU
#  include <sched.h>
#endif

#include "common/Formatter.h"
#include "include/ceph_assert.h"
#include "include/compact_map.h"
#include "include/compact_set.h"
#include "include/compat.h"


/*

Memory Pools
============

A memory pool is a method for accounting the consumption of memory of
a set of containers.

Memory pools are statically declared (see pool_index_t).

Each memory pool tracks the number of bytes and items it contains.

Allocators can be declared and associated with a type so that they are
tracked independently of the pool total.  This additional accounting
is optional and only incurs an overhead if the debugging is enabled at
runtime.  This allows developers to see what types are consuming the
pool resources.


Declaring
---------

Using memory pools is very easy.

To create a new memory pool, simply add a new name into the list of
memory pools that's defined in "DEFINE_MEMORY_POOLS_HELPER".  That's
it.  :)

For each memory pool that's created a C++ namespace is also
automatically created (name is same as in DEFINE_MEMORY_POOLS_HELPER).
That namespace contains a set of common STL containers that are predefined
with the appropriate allocators.

Thus for mempool "osd" we have automatically available to us:

   mempool::osd::map
   mempool::osd::multimap
   mempool::osd::set
   mempool::osd::multiset
   mempool::osd::list
   mempool::osd::vector
   mempool::osd::unordered_map


Putting objects in a mempool
----------------------------

In order to use a memory pool with a particular type, a few additional
declarations are needed.

For a class:

  struct Foo {
    MEMPOOL_CLASS_HELPERS();
    ...
  };

Then, in an appropriate .cc file,

  MEMPOOL_DEFINE_OBJECT_FACTORY(Foo, foo, osd);

The second argument can generally be identical to the first, except
when the type contains a nested scope.  For example, for
BlueStore::Onode, we need to do

  MEMPOOL_DEFINE_OBJECT_FACTORY(BlueStore::Onode, bluestore_onode,
                                bluestore_meta);

(This is just because we need to name some static variables and we
can't use :: in a variable name.)

XXX Note: the new operator hard-codes the allocation size to the size of the
object given in MEMPOOL_DEFINE_OBJECT_FACTORY. For this reason, you cannot
incorporate mempools into a base class without also defining a helper/factory
for the child class as well (as the base class is usually smaller than the
child class).

In order to use the STL containers, simply use the namespaced variant
of the container type.  For example,

  mempool::osd::map<int> myvec;

Introspection
-------------

The simplest way to interrogate the process is with

  Formater *f = ...
  mempool::dump(f);

This will dump information about *all* memory pools.  When debug mode
is enabled, the runtime complexity of dump is O(num_shards *
num_types).  When debug name is disabled it is O(num_shards).

You can also interrogate a specific pool programmatically with

  size_t bytes = mempool::unittest_2::allocated_bytes();
  size_t items = mempool::unittest_2::allocated_items();

The runtime complexity is O(num_shards).

Note that you cannot easily query per-type, primarily because debug
mode is optional and you should not rely on that information being
available.

*/

namespace mempool {

// --------------------------------------------------------------
// define memory pools

// 池名清单同时生成编号、名称和容器别名，三者按同一顺序对应。
#define DEFINE_MEMORY_POOLS_HELPER(f) \
  f(bloom_filter)		      \
  f(bluestore_alloc)		      \
  f(bluestore_cache_data)	      \
  f(bluestore_cache_onode)	      \
  f(bluestore_cache_meta)	      \
  f(bluestore_cache_other)	      \
  f(bluestore_cache_buffer)	      \
  f(bluestore_extent)		      \
  f(bluestore_blob)		      \
  f(bluestore_shared_blob)	      \
  f(bluestore_inline_bl)	      \
  f(bluestore_fsck)		      \
  f(bluestore_txc)		      \
  f(bluestore_writing_deferred)      \
  f(bluestore_writing)		      \
  f(bluefs)			      \
  f(bluefs_file_reader)              \
  f(bluefs_file_writer)              \
  f(buffer_anon)		      \
  f(buffer_meta)		      \
  f(osd)			      \
  f(osd_mapbl)			      \
  f(osd_pglog)			      \
  f(osdmap)			      \
  f(osdmap_mapping)		      \
  f(pgmap)			      \
  f(mds_co)			      \
  f(ec_extent_cache)                  \
  f(unittest_1)			      \
  f(unittest_2)


// give them integer ids
#define P(x) mempool_##x,
// 枚举值直接作为分片中各池计数的下标。
enum pool_index_t {
  DEFINE_MEMORY_POOLS_HELPER(P)
  // 末项用于确定数组长度，不代表可访问的池。
  num_pools        // Must be last.
};
#undef P

// 普通分配器在初始化时读取此开关，切换开关不会更新已有实例缓存的类型指针。
extern bool debug_mode;
extern void set_debug_mode(bool d);

// --------------------------------------------------------------
// 每个池共享一份类型登记表，频繁增减的总量另存于分片。
class pool_t;

// 硬件并发度经上下限约束后向上取二的幂，便于用掩码选片。
enum {
#if defined(MEMPOOL_SCHED_GETCPU)
  MIN_SHARDS = 1,        //1
#else
  MIN_SHARDS = 1<<5,     //32
#endif
  // 无法获知硬件并发度时按三十二个分片计算。
  DEFAULT_SHARDS = 1<<5, //32
  // 限制每个登记类型需要分配的计数数组长度。
  MAX_SHARDS = 1<<7      //128
};

// 支持查询当前处理器时按处理器选片，否则在线程首次访问时轮转分配。
int pick_a_shard_int(void);
// 首次计算后复用同一分片数，池总量与类型明细使用相同下标范围。
size_t get_num_shards(void);

// 两项分别原子更新，读取它们不构成同一时刻的快照。
struct stats_t {
  // 统计元素数量差额，一次容器分配可涉及多个元素。
  std::atomic<size_t> items = {0};
  // 统计请求字节数，不含底层分配器管理开销。
  std::atomic<size_t> bytes = {0};

  void dump(ceph::Formatter *f) const {
    f->dump_int("items", items);
    f->dump_int("bytes", bytes);
  }

  // 分别累加元素数和字节数，其他线程仍可更新源统计。
  stats_t& operator+=(const stats_t& o) {
    items += o.items;
    bytes += o.bytes;
    return *this;
  }
};

// Align shard to a cacheline, group stats for all mempools in the
// same shard to improve cache line density.
//
// It would be possible to retrieve the value at runtime (for instance
// with getconf LEVEL1_DCACHE_LINESIZE or grep -m1 cache_alignment
// /proc/cpuinfo). It is easier to hard code the largest cache
// linesize for all known processors (128 bytes). If the actual cache
// linesize is smaller on a given processor, it will just waste a few
// bytes.
//
// 按一百二十八字节对齐以隔开相邻分片的热点计数。
struct shard_t {
  // 先选分片，再按池编号定位对应的一对计数。
  stats_t pool[num_pools];
} __attribute__ ((aligned (128)));
static_assert(sizeof(shard_t)%128 == 0, "shard_t should be cacheline-sized");

// 进程内共享分片数组，释放时无需找到最初分配的线程。
extern std::unique_ptr<shard_t[]> shards;

// 固定池表在首次使用时初始化，分配器可长期缓存相应元素地址。
pool_t& get_pool(pool_index_t ix);
// 按池下标查找同一清单生成的名称。
const char *get_pool_name(pool_index_t ix);

// 登记类型按固定大小换算用量，只需单独记录各片元素数。
struct type_t {
  // 借用类型信息的名称指针，同时用作登记表的键。
  const char *type_name;
  // 每个元素所占字节数由分配器登记。
  size_t item_size;
  // 同一类型的不同分片分别更新自己的计数。
  struct type_shard_t {
    // 跨线程释放可能使某一分片的净数量为负。
    std::atomic<ssize_t> items = {0}; // signed
    // 补足一百二十八字节，隔开相邻的原子计数。
    char __padding[128 - sizeof(std::atomic<ssize_t>)];
  } __attribute__ ((aligned (128)));
  static_assert(sizeof(type_shard_t) == 128,
                "type_shard_t should be cacheline-sized");
  // 登记时按全局分片数为该类型一次分配计数数组。
  std::unique_ptr<type_shard_t[]> shards = std::make_unique<type_shard_t[]>(get_num_shards());
};

// 此哈希器接受类型信息对象，下方名称指针表使用默认指针哈希。
struct type_info_hash {
  std::size_t operator()(const std::type_info& k) const {
    return k.hash_code();
  }
};

// 池只归集用量，实际存储由普通或对齐分配接口提供。
class pool_t {
  // 查建和遍历类型表共用此锁，日常分片计数无需持锁。
  mutable std::mutex lock;  // only used for types list
  // 按名称指针身份查找，分配器缓存表内记录的地址。
  std::unordered_map<const char *, type_t> type_map;

  template<pool_index_t, typename T>
  friend class pool_allocator;
public:
  // 池表初始化时写入本池编号，供后续选取分片内的计数。
  pool_index_t pool_index;

  //
  // How much this pool consumes. O(<num_shards>)
  //
  // 跨片累加字节差额，并发读到负总量时按零返回。
  size_t allocated_bytes() const;
  // 跨片汇总元素净数量，和字节统计一样将读到的负总量截为零。
  size_t allocated_items() const;

  // raw 构造和析构按整块长度增减用量，共享同一块的切片只增加引用，不重复计入载荷。
  // 换池时先扣旧池再加新池，两次调整之间读取统计可能暂时漏计该块。
  void adjust_count(ssize_t items, ssize_t bytes);

  // 同池同一名称指针复用类型记录，后续增减直接访问分片。
  type_t *get_type(const std::type_info& ti, size_t size) {
    // 查找和首次填充一起加锁，避免读到未初始化完的记录。
    std::lock_guard<std::mutex> l(lock);
    auto p = type_map.find(ti.name());
    // 命中时沿用原有明细，保留已经累计的数量。
    if (p != type_map.end()) {
      return &p->second;
    }
    // 未命中才创建记录，在放锁前补全名称和元素大小。
    type_t &t = type_map[ti.name()];
    t.type_name = ti.name();
    t.item_size = size;
    return &t;
  }

  // get pool stats.  by_type is not populated if !debug
  void get_stats(stats_t *total,
		 std::map<std::string, stats_t> *by_type) const;

  void dump(ceph::Formatter *f, stats_t *ptotal=0) const;
};

void dump(ceph::Formatter *f);


// STL allocator for use with containers.  All actual state
// is stored in the static pool_allocator_base_t, which saves us from
// passing the allocator to container constructors.

// 模板参数确定费用归属和元素类型，容器按元素数请求存储。
template<pool_index_t pool_ix, typename T>
class pool_allocator {
  // 借用静态池表中的记录，分配器销毁时无需释放。
  pool_t *pool;
  // 空指针表示本实例只更新池总量。
  type_t *type = nullptr;

public:
  // 为容器保留当前池与元素类型的组合。
  typedef pool_allocator<pool_ix, T> allocator_type;
  // 分配数量以该类型为单位。
  typedef T value_type;
  // 两种指针分别提供对元素存储的可写和只读访问。
  typedef value_type *pointer;
  typedef const value_type * const_pointer;
  // 引用别名用于访问已经构造的元素。
  typedef value_type& reference;
  typedef const value_type& const_reference;
  // 元素数使用无符号类型，指针距离允许为负。
  typedef std::size_t size_type;
  typedef std::ptrdiff_t difference_type;

  // 容器改为分配内部节点时保留池编号，按节点类型重新计量。
  template<typename U> struct rebind {
    typedef pool_allocator<pool_ix,U> other;
  };

  // 初始化决定本实例是否维护明细，后续只检查缓存指针。
  void init(bool force_register) {
    // 即使未登记类型也必须关联池总量。
    pool = &get_pool(pool_ix);
    // 工厂可强制登记，普通实例仅在启用明细时查询类型表。
    if (debug_mode || force_register) {
      type = pool->get_type(typeid(T), sizeof(T));
    }
  }

  // 默认构造不强制登记，工厂可以显式覆盖。
  pool_allocator(bool force_register=false) {
    init(force_register);
  }
  // 同池跨类型转换重新查找本类型，避免沿用错误的元素大小。
  template<typename U>
  pool_allocator(const pool_allocator<pool_ix,U>&) {
    init(false);
  }

  // 为多个元素取得未构造的连续空间，位置提示未参与选址。
  T* allocate(size_t n, void *p = nullptr) {
    // 将元素数换算成请求的字节数。
    size_t total = sizeof(T) * n;
    // 本次总量和类型明细使用同一分片。
    const auto shid = pick_a_shard_int();
    auto& shard = shards[shid].pool[pool->pool_index];
    // 在申请底层存储前先增加字节和元素计数。
    shard.bytes += total;
    shard.items += n;
    // 仅登记过的类型需要同步增加明细。
    if (type) {
      type->shards[shid].items += n;
    }
    // 字节数组分配若抛出异常，此处没有撤销前面的计数。
    T* r = reinterpret_cast<T*>(new char[total]);
    return r;
  }

  // 调用方须传回原元素数，销毁元素与释放存储分开进行。
  void deallocate(T* p, size_t n) {
    size_t total = sizeof(T) * n;
    // 按释放时的执行位置重新选片，单片增减未必平衡。
    const auto shid = pick_a_shard_int();
    auto& shard = shards[shid].pool[pool->pool_index];
    // 同时冲减字节和元素数，不能只扣一次分配。
    shard.bytes -= total;
    shard.items -= n;
    // 有明细记录时还要冲减对应类型的数量。
    if (type) {
      type->shards[shid].items -= n;
    }
    // 按原字节数组形式释放，不再调用元素析构函数。
    delete[] reinterpret_cast<char*>(p);
  }

  // 对齐要求以字节为单位，记账仍按元素大小乘数量。
  T* allocate_aligned(size_t n, size_t align, void *p = nullptr) {
    size_t total = sizeof(T) * n;
    // 对齐要求不影响选片，池总量和明细共用当前下标。
    const auto shid = pick_a_shard_int();
    auto& shard = shards[shid].pool[pool->pool_index];
    // 先计入请求量，不额外计算对齐填充。
    shard.bytes += total;
    shard.items += n;
    // 有类型记录时也在底层分配前增加明细。
    if (type) {
      type->shards[shid].items += n;
    }
    char *ptr;
    // 将地址对齐要求和总字节数分别交给底层接口。
    int rc = ::posix_memalign((void**)(void*)&ptr, align, total);
    // 非零返回码统一转为分配异常，这条失败路径没有回滚计数。
    if (rc)
      throw std::bad_alloc();
    T* r = reinterpret_cast<T*>(ptr);
    return r;
  }

  // 对齐存储须走配套释放入口，数量仍以元素为单位。
  void deallocate_aligned(T* p, size_t n) {
    size_t total = sizeof(T) * n;
    // 释放线程可以不同于分配线程，扣减落在当前分片。
    const auto shid = pick_a_shard_int();
    auto& shard = shards[shid].pool[pool->pool_index];
    // 撤销原请求对应的字节和元素用量。
    shard.bytes -= total;
    shard.items -= n;
    // 按登记状态同步扣减类型明细。
    if (type) {
      type->shards[shid].items -= n;
    }
    // 通过平台配套的对齐释放接口归还原地址。
    aligned_free(p);
  }

  // 结束单个元素寿命，保留容器持有的空间。
  void destroy(T* p) {
    p->~T();
  }

  // 节点中实际构造的子对象按自身类型析构。
  template<class U>
  void destroy(U *p) {
    p->~U();
  }

  // 在现有存储上复制构造元素，不重复记账。
  void construct(T* p, const T& val) {
    ::new ((void *)p) T(val);
  }

  // 转发参数以便容器在节点内直接构造其他类型。
  template<class U, class... Args> void construct(U* p,Args&&... args) {
    ::new((void *)p) U(std::forward<Args>(args)...);
  }

  // 同一池和元素类型的实例视为可互换，不比较明细指针。
  bool operator==(const pool_allocator&) const { return true; }
  bool operator!=(const pool_allocator&) const { return false; }
};


// Namespace mempool

// 各池的容器别名自动选用对应分配器，查询入口汇总该池所有分片。
#define P(x)								\
  namespace x {								\
    static const mempool::pool_index_t id = mempool::mempool_##x;	\
    template<typename v>						\
    using pool_allocator = mempool::pool_allocator<id,v>;		\
                                                                        \
    using string = std::basic_string<char,std::char_traits<char>,       \
                                     pool_allocator<char>>;             \
                                                                        \
    template<typename k,typename v, typename cmp = std::less<k> >	\
    using map = std::map<k, v, cmp,					\
			 pool_allocator<std::pair<const k,v>>>;		\
                                                                        \
    template<typename k,typename v, typename cmp = std::less<k> >       \
    using compact_map = compact_map<k, v, cmp,                          \
			 pool_allocator<std::pair<const k,v>>>;         \
                                                                        \
    template<typename k,typename v, typename cmp = std::less<k> >       \
    using compact_multimap = compact_multimap<k, v, cmp,                \
			 pool_allocator<std::pair<const k,v>>>;         \
                                                                        \
    template<typename k, typename cmp = std::less<k> >                  \
    using compact_set = compact_set<k, cmp, pool_allocator<k>>;         \
                                                                        \
    template<typename k,typename v, typename cmp = std::less<k> >	\
    using multimap = std::multimap<k,v,cmp,				\
				   pool_allocator<std::pair<const k,	\
							    v>>>;	\
                                                                        \
    template<typename k, typename cmp = std::less<k> >			\
    using set = std::set<k,cmp,pool_allocator<k>>;			\
                                                                        \
    template<typename k, typename cmp = std::less<k> >			\
    using flat_set = boost::container::flat_set<k,cmp,pool_allocator<k>>; \
									\
    template<typename k, typename v, typename cmp = std::less<k> >	\
    using flat_map = boost::container::flat_map<k,v,cmp,		\
						pool_allocator<std::pair<k,v>>>; \
                                                                        \
    template<typename v>						\
    using list = std::list<v,pool_allocator<v>>;			\
                                                                        \
    template<typename v>						\
    using vector = std::vector<v,pool_allocator<v>>;			\
                                                                        \
    template<typename k, typename v,					\
	     typename h=std::hash<k>,					\
	     typename eq = std::equal_to<k>>				\
    using unordered_map =						\
      std::unordered_map<k,v,h,eq,pool_allocator<std::pair<const k,v>>>;\
                                                                        \
    inline size_t allocated_bytes() {					\
      return mempool::get_pool(id).allocated_bytes();			\
    }									\
    inline size_t allocated_items() {					\
      return mempool::get_pool(id).allocated_items();			\
    }									\
  };

DEFINE_MEMORY_POOLS_HELPER(P)

#undef P

};

// the elements allocated by mempool is in the same memory space as the ones
// allocated by the default allocator. so compare them in an efficient way:
// libstdc++'s std::equal is specialized to use memcmp if T is integer or
// pointer. this is good enough for our usecase. use
// std::is_trivially_copyable<T> to expand the support to more types if
// nececssary.
// 跨分配器比较先核对长度，避免按左侧长度越过右侧末尾。
template<typename T, mempool::pool_index_t pool_index>
bool operator==(const std::vector<T, std::allocator<T>>& lhs,
		const std::vector<T, mempool::pool_allocator<pool_index, T>>& rhs)
{
  return (lhs.size() == rhs.size() &&
	  std::equal(lhs.begin(), lhs.end(), rhs.begin()));
}

// 不等判断复用内容相等规则，忽略内存所属池。
template<typename T, mempool::pool_index_t pool_index>
bool operator!=(const std::vector<T, std::allocator<T>>& lhs,
		const std::vector<T, mempool::pool_allocator<pool_index, T>>& rhs)
{
  return !(lhs == rhs);
}

// 池容器在左时交换两端，统一使用标准容器在左的比较入口。
template<typename T, mempool::pool_index_t pool_index>
bool operator==(const std::vector<T, mempool::pool_allocator<pool_index, T>>& lhs,
		const std::vector<T, std::allocator<T>>& rhs)
{
  return rhs == lhs;
}

// 反向不等比较同样对内容相等结果取反。
template<typename T, mempool::pool_index_t pool_index>
bool operator!=(const std::vector<T, mempool::pool_allocator<pool_index, T>>& lhs,
		const std::vector<T, std::allocator<T>>& rhs)
{
  return !(lhs == rhs);
}

// Use this for any type that is contained by a container (unless it
// is a class you defined; see below).
// 声明共享工厂实例，使不同使用点引用同一类型的分配器。
#define MEMPOOL_DECLARE_FACTORY(obj, factoryname, pool)			\
  namespace mempool {							\
    namespace pool {							\
      extern pool_allocator<obj> alloc_##factoryname;			\
    }									\
  }

// 工厂传入真值强制登记类型，即使普通容器未开启明细。
#define MEMPOOL_DEFINE_FACTORY(obj, factoryname, pool)			\
  namespace mempool {							\
    namespace pool {							\
      pool_allocator<obj> alloc_##factoryname = {true};			\
    }									\
  }

// Use this for each class that belongs to a mempool.  For example,
//
//   class T {
//     MEMPOOL_CLASS_HELPERS();
//     ...
//   };
//
// 类内只允许单对象分配和释放，数组入口会主动终止。
#define MEMPOOL_CLASS_HELPERS()						\
  void *operator new(size_t size);					\
  void *operator new[](size_t size) noexcept {				\
    ceph_abort_msg("no array new");					\
    return nullptr; }							\
  void  operator delete(void *);					\
  void  operator delete[](void *) { ceph_abort_msg("no array delete"); }


// Use this in some particular .cc file to match each class with a
// MEMPOOL_CLASS_HELPERS().
// BlueStore 的 Onode 等对象按工厂绑定类型分配一个元素，传入的动态大小未用于扩容。
#define MEMPOOL_DEFINE_OBJECT_FACTORY(obj,factoryname,pool)		\
  MEMPOOL_DEFINE_FACTORY(obj, factoryname, pool)			\
  void *obj::operator new(size_t size) {				\
    return mempool::pool::alloc_##factoryname.allocate(1); \
  }									\
  void obj::operator delete(void *p)  {					\
    return mempool::pool::alloc_##factoryname.deallocate((obj*)p, 1);	\
  }

#endif
