// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013- Sage Weil <sage@inktank.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.	See file COPYING.
 *
 */

#ifndef CEPH_PAGESET_H
#define CEPH_PAGESET_H

#include <algorithm>
#include <atomic>
#include <cassert>
#include <mutex>
#include <vector>
#include <boost/intrusive/avl_set.hpp>
#include <boost/intrusive_ptr.hpp>

#include "include/encoding.h"

// 每个页节点连同数据一次分配，按对象内的页首偏移挂入有序索引。
struct Page {
  // 指向整块分配的起点，页内容可写但起始地址固定。
  char *const data;
  // 树链接嵌在页内，摘除节点后才能释放页。
  boost::intrusive::avl_set_member_hook<> hook;
  // 以字节记录页首位置，挂树期间必须保持键不变。
  uint64_t offset;

  // avoid RefCountedObject because it has a virtual destructor
  // 初值一留给页树，临时引用另计，原子计数只保护生存期。
  std::atomic<uint16_t> nrefs;
  // 取出页供调用者使用时增加引用，防止摘树后立即释放。
  void get() { ++nrefs; }
  // 最后一个持有者负责销毁页及其前面的数据区。
  void put() { if (--nrefs == 0) delete this; }

  // 页向量用侵入式指针在离开索引操作后继续持有页面。
  typedef boost::intrusive_ptr<Page> Ref;
  // 构造或复制智能指针时向页本身登记持有关系。
  friend void intrusive_ptr_add_ref(Page *p) { p->get(); }
  // 覆盖或清空向量元素时归还对应引用。
  friend void intrusive_ptr_release(Page *p) { p->put(); }

  // key-value comparison functor for avl
  // 三种比较共用页首字节序，查找时可以直接传偏移。
  struct Less {
    // 用查找键判断候选页是否位于目标之后。
    bool operator()(uint64_t offset, const Page &page) const {
      return offset < page.offset;
    }
    // 反向比较用于跳过页首早于查找键的节点。
    bool operator()(const Page &page, uint64_t offset) const {
      return page.offset < offset;
    }
    // 插入页节点时同一页首只能对应一页。
    bool operator()(const Page &lhs, const Page &rhs) const {
      return lhs.offset < rhs.offset;
    }
  };
  // 按整页数据在前、页首偏移在后的顺序保存已分配页。
  void encode(ceph::buffer::list &bl, size_t page_size) const {
    using ceph::encode;
    // 复制固定长度的页内容，编码结果不依赖原页继续存活。
    bl.append(ceph::buffer::copy(data, page_size));
    // 单独保存位置才能在恢复时保留页之间的空洞。
    encode(offset, bl);
  }
  // 页大小由外层先解出，读满数据后再恢复索引键。
  void decode(ceph::buffer::list::const_iterator &p, size_t page_size) {
    using ceph::decode;
    // 从同一游标消费整页，下一字段紧接有效数据而非对齐填充。
    p.copy(page_size, data);
    decode(offset, p);
  }

  // 为新写入或解码预留未初始化的数据区和页节点。
  static Ref create(size_t page_size, uint64_t offset = 0) {
    // ensure proper alignment of the Page
    const auto align = alignof(Page);
    // 向上补齐的是节点放置位置，逻辑页长仍由页集维护。
    page_size = (page_size + align - 1) & ~(align - 1);
    // allocate the Page and its data in a single buffer
    auto buffer = new char[page_size + sizeof(Page)];
    // place the Page structure at the end of the buffer
    // 在尾部原地构造节点，返回的临时引用与初始引用分开计数。
    return new (buffer + page_size) Page(buffer, offset);
  }

  // copy disabled
  // 树钩子和数据地址绑定当前分配，禁止复制或搬动单页。
  Page(const Page&) = delete;
  const Page& operator=(const Page&) = delete;
  Page(Page&&) = delete;
  Page& operator=(Page&&) = delete;

 private: // private constructor, use create() instead
  // 初始引用在插入树后由页集负责释放。
  Page(char *data, uint64_t offset) : data(data), offset(offset), nrefs(1) {}

  // Custom delete operator that uses std::destroying_delete_t to ensure proper cleanup
  // of the buffer-Page layout. Since Page is placed at the end of a larger allocated buffer
  // containing both the data array and the Page object itself, we need to:
  // 1. Store the buffer pointer before destroying the Page object
  // 2. Call the Page destructor explicitly to destroy the object in-place
  // 3. Delete the entire buffer containing both data and Page
  // Without std::destroying_delete_t, the compiler would call the destructor
  // before our delete operator, leading to unitialized memory access.
  // 销毁节点前先保留数组首地址，不能直接释放位于尾部的节点地址。
  static void operator delete(Page *p, std::destroying_delete_t) {
    auto* buffer = p->data;
    p->~Page();
    delete[] buffer;
  }
};

// 页集只索引实际分配的页，对象逻辑长度由外层另存。
class PageSet {
 public:
  // alloc_range() and get_range() return page refs in a vector
  // 按页首升序交给读写方，缺页由读取方根据偏移识别。
  typedef std::vector<Page::Ref> page_vector;

 private:
  // store pages in a boost intrusive avl_set
  // 查找和插入采用同一套偏移比较规则。
  typedef Page::Less page_cmp;
  // 指定节点内的链接字段，树无需另外分配索引节点。
  typedef boost::intrusive::member_hook<Page,
          boost::intrusive::avl_set_member_hook<>,
          &Page::hook> member_option;
  // 有序集合支持从包含起始字节的页开始扫描。
  typedef boost::intrusive::avl_set<Page,
          boost::intrusive::compare<page_cmp>, member_option> page_set;

  // 删除时沿树迭代器推进，避免重新按偏移定位。
  typedef typename page_set::iterator iterator;

  // 每个在树中的节点都保留一份初始引用。
  page_set pages;
  // 页长以字节计，下面的掩码对齐要求它是非零的二次幂。
  uint64_t page_size;

  // 分配与裁剪使用同一种互斥锁。
  typedef std::mutex lock_type;
  // 只串行化修改树的操作，查页和页内容访问依赖外层排序。
  lock_type mutex;

  // 在独占修改树或析构时释放左闭右开的节点区间。
  void free_pages(iterator cur, iterator end) {
    // 逐页摘链，仍被读写向量持有的页可以晚于摘链销毁。
    while (cur != end) {
      Page *page = &*cur;
      // 先取后继再归还引用，防止继续使用已销毁的钩子。
      cur = pages.erase(cur);
      page->put();
    }
  }

  // 为非空写区间计算输出槽数，包括两端未覆盖整页的部分。
  int count_pages(uint64_t offset, uint64_t len) const {
    // count the overlapping pages
    int count = 0;
    // 起点不对齐时先单算首个残页。
    if (offset % page_size) {
      count++;
      // 扣除首个残页覆盖的字节，短写在这里就已计完。
      size_t rem = page_size - offset % page_size;
      len = len <= rem ? 0 : len - rem;
    }
    // 剩余每个完整页占一个槽。
    count += len / page_size;
    // 不足整页的尾部仍需独立页引用。
    if (len % page_size)
      count++;
    return count;
  }

 public:
  // 新页集只记录页长，首次写入时才申请数据页。
  explicit PageSet(size_t page_size) : page_size(page_size) {}
  // 转移整棵树及其页长，目标实例使用自己的互斥锁。
  PageSet(PageSet &&rhs)
    : pages(std::move(rhs.pages)), page_size(rhs.page_size) {}
  // 析构时归还树持有的所有引用。
  ~PageSet() {
    free_pages(pages.begin(), pages.end());
  }

  // disable copy
  // 禁止两棵树共用同一批侵入式节点。
  PageSet(const PageSet&) = delete;
  const PageSet& operator=(const PageSet&) = delete;

  // 解码前通过空树检查避免与已有页混合。
  bool empty() const { return pages.empty(); }
  // 返回实际节点数，空洞不占节点。
  size_t size() const { return pages.size(); }
  // 调用方按此字节数划分页内范围。
  size_t get_page_size() const { return page_size; }

  // allocate all pages that intersect the range [offset,length)
  // 确保从指定偏移起的非空写区间都有页，并按正序返回引用。
  void alloc_range(uint64_t offset, uint64_t length, page_vector &range) {
    // loop in reverse so we can provide hints to avl_set::insert_check()
    //	and get O(1) insertions after the first
    // 用最后一个写入字节定位尾页，调用者应传非零长度以免未对齐空区间多算一页。
    uint64_t position = offset + length - 1;

    // 先在锁外调整向量大小，再从末槽向前填入。
    range.resize(count_pages(offset, length));
    auto out = range.rbegin();

    // 从检查到插入都持锁，避免另一次分配抢占同一页首或截断删除提示节点。
    std::lock_guard<lock_type> lock(mutex);
    iterator cur = pages.end();
    // 每轮处理剩余区间最靠后的一页。
    while (length) {
      // 清除页内低位得到树的查找键。
      const uint64_t page_offset = position & ~(page_size-1);

      typename page_set::insert_commit_data commit;
      // 以上轮较大的页为提示，同时取得缺页时的插入位置。
      auto insert = pages.insert_check(cur, page_offset, page_cmp(), commit);
      // 只有缺页才分配和补零，已有页须保留区间外旧数据。
      if (insert.second) {
        // 新页的数据区尚未初始化，写区间内的内容由调用方补齐。
        auto page = Page::create(page_size, page_offset);
        // 使用同一锁内得到的位置挂树，临时智能指针离开后仍有树引用。
        cur = pages.insert_commit(*page, commit);

        // assume that the caller will write to the range [offset,length),
        //  so we only need to zero memory outside of this range

        // zero end of page past offset + length
        // 未写满新页时清零尾部，避免以后扩大对象时读到未初始化内容。
        if (offset + length < page->offset + page_size)
          std::fill(page->data + offset + length - page->offset,
                    page->data + page_size, 0);
        // zero front of page between page_offset and offset
        // 首个写字节之前也要补零，短写可能同时留下两端空白。
        if (offset > page->offset)
          std::fill(page->data, page->data + offset - page->offset, 0);
      } else { // exists
        // 命中时复用该节点作为下一轮查找提示。
        cur = insert.first;
      }
      // add a reference to output vector
      // 另取引用供调用方解锁后填入写区间内的全部字节。
      out->reset(&*cur);
      ++out;

      // 从页首到当前位置包含当前位置本身，首轮或末轮都不能超出剩余长度。
      auto c = std::min(length, (position & (page_size-1)) + 1);
      // 退到前一段的末字节，长度归零后不再使用位置。
      position -= c;
      length -= c;
    }
    // make sure we sized the vector correctly
    // 反向填充必须恰好用完预先计算的槽数。
    ceph_assert(out == range.rend());
  }

  // return all allocated pages that intersect the range [offset,length)
  // 仅追加与请求相交的已有页，调用方须排除并发改树并自行处理空洞。
  void get_range(uint64_t offset, uint64_t length, page_vector &range) {
    // 起点先向下对齐，避免遗漏覆盖起点但页首更早的节点。
    auto cur = pages.lower_bound(offset & ~(page_size-1), page_cmp());
    // 页首到达请求右边界就停止，树中缺失的页没有占位项。
    while (cur != pages.end() && cur->offset < offset + length)
      range.push_back(&*cur++);
  }

  // 截断时释放页首位于新末尾及其后的节点。
  void free_pages_after(uint64_t offset) {
    // 持锁覆盖边界查找与整段删除，防止分配穿插进来。
    std::lock_guard<lock_type> lock(mutex);
    auto cur = pages.lower_bound(offset & ~(page_size-1), page_cmp());
    // 末尾落在最后一个已分配页之后时无需删除。
    if (cur == pages.end())
      return;
    // 只有跨越截断点的页需要保留，页内尾部由对象层清零。
    if (cur->offset < offset)
      cur++;
    // 从首个完全落在保留区外的页起归还树引用。
    free_pages(cur, pages.end());
  }

  // 保存页长和实际页数，再按页首降序写出各页。
  void encode(ceph::buffer::list &bl) const {
    using ceph::encode;
    // 恢复时需要先知道每个数据块的字节数。
    encode(page_size, bl);
    // 只对已分配页计数，逻辑空洞不写入文件。
    unsigned count = pages.size();
    encode(count, bl);
    // 逆序输出使解码端可将下一页直接插到当前页之前。
    for (auto p = pages.rbegin(); p != pages.rend(); ++p)
      p->encode(bl, page_size);
  }
  // 按编码端的降序约定在空树中重建稀疏布局。
  void decode(ceph::buffer::list::const_iterator &p) {
    using ceph::decode;
    // 直接按位置插入要求没有旧节点干扰顺序。
    ceph_assert(empty());
    // 用文件中的页长替换构造时的配置值。
    decode(page_size, p);
    unsigned count;
    // 读取记录数作为本页集的结束边界。
    decode(count, p);
    auto cur = pages.end();
    // 每条记录先分配数据区，再解码出用于排序的偏移。
    for (unsigned i = 0; i < count; i++) {
      // 先按解出的页长申请整页，默认偏移稍后由页记录覆盖。
      auto page = Page::create(page_size);
      // 恢复数据和页首键后才能将节点挂树。
      page->decode(p, page_size);
      // 当前页比前一页靠前，挂入后留下初始引用归树所有。
      cur = pages.insert_before(cur, *page);
    }
  }
};

#endif // CEPH_PAGESET_H
