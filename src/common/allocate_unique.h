// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <memory>

namespace ceph {

// 将释放所需的分配器状态随独占指针一起保存。
/// An allocator-aware 'Deleter' for std::unique_ptr<T, Deleter>. The
/// allocator's traits must have a value_type of T.
template <typename Alloc>
class deallocator {
  // 这里的分配器已绑定到实际对象类型。
  using allocator_type = Alloc;
  // 通过分配器特征统一调用析构和空间归还接口。
  using allocator_traits = std::allocator_traits<allocator_type>;
  // 使用分配器声明的指针类型接收待销毁对象。
  using pointer = typename allocator_traits::pointer;
  // 按值保存分配器，释放时无需再访问原分配器变量。
  allocator_type alloc;
 public:
  // 复制分配时使用的状态，确保归还到相容的资源。
  explicit deallocator(const allocator_type& alloc) noexcept : alloc(alloc) {}
  // 独占指针销毁所管对象时分两步清理。
  void operator()(pointer p) {
    // 先结束对象生命周期，使成员能在存储仍有效时释放资源。
    allocator_traits::destroy(alloc, p);
    // 再按分配时相同的单元素数量归还空间。
    allocator_traits::deallocate(alloc, p, 1);
  }
};

// 调用者传来的分配器可以面向其他类型，删除器需重新绑定到目标类型。
/// deallocator alias that rebinds Alloc's value_type to T
template <typename T, typename Alloc>
using deallocator_t = deallocator<typename std::allocator_traits<Alloc>
      ::template rebind_alloc<T>>;

// 把目标类型与对应删除器固定在返回类型中。
/// std::unique_ptr alias that rebinds Alloc if necessary, and avoids repetition
/// of the template parameter T.
template <typename T, typename Alloc>
using allocated_unique_ptr = std::unique_ptr<T, deallocator_t<T, Alloc>>;


// 先分配单个对象的空间，构造成功后才移交独占所有权。
/// Returns a std::unique_ptr whose memory is managed by the given allocator.
template <typename T, typename Alloc, typename... Args>
static auto allocate_unique(Alloc& alloc, Args&&... args)
  -> allocated_unique_ptr<T, Alloc>
{
  // 删除器只析构一个对象，编译期排除数组。
  static_assert(!std::is_array_v<T>, "allocate_unique() does not support T[]");

  // 重新绑定后，分配数量以目标类型的元素为单位。
  using allocator_type = typename std::allocator_traits<Alloc>
      ::template rebind_alloc<T>;
  using allocator_traits = std::allocator_traits<allocator_type>;
  // 从调用方分配器保留资源状态。
  auto a = allocator_type{alloc};
  // 分配失败时尚无空间可归还，异常直接传出。
  auto p = allocator_traits::allocate(a, 1);
  try {
    // 在已分配的地址上构造，保留实参的值类别。
    allocator_traits::construct(a, p, std::forward<Args>(args)...);
    // 指针和分配器副本一并移交，正常路径由删除器收尾。
    return {p, deallocator<allocator_type>{a}};
  } catch (...) {
    // 构造失败时没有完整对象可析构，只退还原始空间。
    allocator_traits::deallocate(a, p, 1);
    // 清理后保留原异常供上层处理。
    throw;
  }
}

} // namespace ceph
