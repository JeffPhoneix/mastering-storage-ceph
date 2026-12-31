// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

//
// Ceph - scalable distributed file system
//
// Copyright (C) 2018 Red Hat, Inc.
//
// This is free software; you can redistribute it and/or
// modify it under the terms of the GNU Lesser General Public
// License version 2.1, as published by the Free Software
// Foundation.  See file COPYING.
//

#ifndef CEPH_COMMON_CONTAINERS_H
#define CEPH_COMMON_CONTAINERS_H

#include <cstdint>
#include <type_traits>

namespace ceph::containers {

// tiny_vector – CPU friendly, small_vector-like container for mutexes,
// atomics and other non-movable things.
//
// The purpose of the container is to store arbitrary number of objects
// with absolutely minimal requirements regarding constructibility
// and assignability while minimizing memory indirection.
// There is no obligation for MoveConstructibility, CopyConstructibility,
// MoveAssignability, CopyAssignability nor even DefaultConstructibility
// which allows to handle std::mutexes, std::atomics or any type embedding
// them.
//
// Few requirements translate into tiny interface. The container isn't
// Copy- nor MoveConstructible. Although it does offer random access
// iterator, insertion in the middle is not allowed. The maximum number
// of elements must be known at run-time. This shouldn't be an issue in
// the intended use case: sharding.
//
// For the special case of no internal slots (InternalCapacity eq 0),
// tiny_vector doesn't require moving any elements (changing pointers
// is enough), and thus should be MoveConstructibile.
//
// Alternatives:
//  1. std::vector<boost::optional<ValueT>> initialized with the known
//     size and emplace_backed(). boost::optional inside provides
//     the DefaultConstructibility. Imposes extra memory indirection.
//  2. boost::container::small_vector + boost::optional always
//     requires MoveConstructibility.
//  3. boost::container::static_vector feed via emplace_back().
//     Good for performance but enforces upper limit on elements count.
//     For sharding this means we can't handle arbitrary number of
//     shards (weird configs).
//  4. std::unique_ptr<ValueT>: extra indirection together with memory
//     fragmentation.

// 为不可移动的分片对象一次选定存储，构造期间无需搬迁已有元素。
template<typename Value, std::size_t InternalCapacity = 0>
class tiny_vector {
  // NOTE: to avoid false sharing consider aligning to cache line
  // 每个槽满足元素的对齐要求，但分配槽时还未构造元素。
  struct alignas(Value) storage_unit_t {
    // 预留恰好一个元素大小的字节空间。
    unsigned char data[sizeof(Value)];
  };

  // 记录已领取的连续槽数，正常完成构造后即为实际元素数。
  std::size_t _size = 0;
  // 构造时选定内嵌区或堆数组，之后不会扩容换址。
  storage_unit_t* const data = nullptr;
  // 模板参数按元素个数决定对象内部可容纳多少槽。
  storage_unit_t internal[InternalCapacity];

public:
  // 下标和数量均使用本机大小类型。
  typedef std::size_t size_type;
  // 下标直接返回原位元素的左值引用。
  typedef std::add_lvalue_reference_t<Value> reference;
  // 对引用本身添加常量限定不会使被引用的元素变成只读。
  typedef std::add_const_t<reference> const_reference;
  // 迭代位置直接表示为元素指针。
  typedef std::add_pointer_t<Value> pointer;

  // emplacer is the piece of weirdness that comes from handling
  // unmovable-and-uncopyable things. The only way to instantiate
  // such types I know is to create instances in-place perfectly
  // forwarding necessary data to constructor.
  // Abstracting that is the exact purpose of emplacer.
  //
  // The usage scenario is:
  //   1. The tiny_vector's ctor is provided with a) maximum number
  //      of instances and b) a callable taking emplacer.
  //   2. The callable can (but isn't obliged to!) use emplacer to
  //      construct an instance without knowing at which address
  //      in memory it will be put. Callable is also supplied with
  //      an unique integer from the range <0, maximum number of
  //      instances).
  //   3. If callable decides to instantiate, it calls ::emplace
  //      of emplacer passing all arguments required by the type
  //      hold in tiny_vector.
  //
  // Example:
  // ```
  //   static constexpr const num_internally_allocated_slots = 32;
  //   tiny_vector<T, num_internally_allocated_slots> mytinyvec {
  //     num_of_instances,
  //     [](const size_t i, auto emplacer) {
  //       emplacer.emplace(argument_for_T_ctor);
  //     }
  //   }
  // ```
  //
  // For the sake of supporting the ceph::make_mutex() family of
  // factories, which relies on C++17's guaranteed copy elision,
  // the emplacer provides `data()` to retrieve the location for
  // constructing the instance with placement-new. This is handy
  // as the `emplace()` depends on perfect forwarding, and thus
  // interfere with the elision for cases like:
  // ```
  //   emplacer.emplace(ceph::make_mutex("mtx-name"));
  // ```
  // See: https://stackoverflow.com/a/52498826

  // 向每轮构造回调提供一个领取下一空槽的入口。
  class emplacer {
    // 仅容器可从自身指针建立构造入口。
    friend class tiny_vector;

    // 借用正在构造的容器，领取后清空本实例的指针。
    tiny_vector* parent;
    // 回调可以跳过本轮，此时不消耗存储。
    emplacer(tiny_vector* const parent)
      : parent(parent) {
    }

  public:
    // 供锁工厂直接原位构造，领取地址后调用方必须完成初始化。
    void* data() {
      // 先推进计数再交出地址，构造抛错时这里没有回退步骤。
      void* const ret = &parent->data[parent->_size++];
      // 使当前入口失效，不能再次直接取地址。
      parent = nullptr;
      return ret;
    }

    // 将构造参数原样转发给槽内对象。
    template<class... Args>
    void emplace(Args&&... args) {
      // 当前入口已被使用时跳过重复构造。
      if (parent) {
        // 直接在最终槽位建立对象，避免复制互斥量等不可移动类型。
        new (data()) Value(std::forward<Args>(args)...);
      }
    }
  };

  // 按调用方给出的上限分配空间，再逐次提供构造机会。
  template<typename F>
  tiny_vector(const std::size_t count, F&& f)
    // 上限能放进内嵌区时不分配堆内存，否则一次分配全部槽。
    : data(count <= InternalCapacity ? internal
                                     : new storage_unit_t[count]) {
    // 遍历所有候选下标，跳过某轮不会在存储中留下空洞。
    for (std::size_t i = 0; i < count; ++i) {
      // caller MAY emplace up to `count` elements but it IS NOT
      // obliged to do so. The emplacer guarantees that the limit
      // will never be exceeded.
      // 每一轮传入独立入口，回调下标可能与实际槽号不同。
      f(i, emplacer(this));
    }
  }

  // 先结束元素寿命，再按存储来源决定是否释放数组。
  ~tiny_vector() {
    // 只析构实际领取并完成初始化的前缀。
    for (auto& elem : *this) {
      elem.~Value();
    }

    // 把地址转换成整数，以判断存储是否位于容器自身范围内。
    const auto data_addr = reinterpret_cast<std::uintptr_t>(data);
    const auto this_addr = reinterpret_cast<std::uintptr_t>(this);
    // 只有落在对象范围之外的槽数组才由此处释放。
    if (data_addr < this_addr ||
        data_addr >= this_addr + sizeof(*this)) {
      delete[] data;
    }
  }

  // 下标访问不检查边界，调用方只能访问已经构造的槽。
  reference       operator[](size_type pos) {
    return reinterpret_cast<reference>(data[pos]);
  }
  // 常量容器沿用引用别名，访问时仍需遵守有效下标范围。
  const_reference operator[](size_type pos) const {
    return reinterpret_cast<const_reference>(data[pos]);
  }

  // 返回实际元素数，未使用的预留槽不参与迭代。
  size_type size() const {
    return _size;
  }

  // 将首槽地址解释为元素迭代器。
  pointer begin() {
    return reinterpret_cast<pointer>(&data[0]);
  }
  // 末端由实际大小决定，排除未构造的预留空间。
  pointer end() {
    return reinterpret_cast<pointer>(&data[_size]);
  }

  // 常量重载限定的是指针本身，未改变元素类型。
  const pointer begin() const {
    return reinterpret_cast<pointer>(&data[0]);
  }
  // 为常量容器提供同一已构造区间的尾后位置。
  const pointer end() const {
    return reinterpret_cast<pointer>(&data[_size]);
  }

  // 显式常量起点仍使用原元素指针别名。
  const pointer cbegin() const {
    return reinterpret_cast<pointer>(&data[0]);
  }
  // 显式常量终点同样指向已用前缀之后。
  const pointer cend() const {
    return reinterpret_cast<pointer>(&data[_size]);
  }
};

} // namespace ceph::containers

#endif // CEPH_COMMON_CONTAINERS_H
