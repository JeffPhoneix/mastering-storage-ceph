// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.	See file COPYING.
 *
 */

#ifndef COMMON_STACKSTRINGSTREAM_H
#define COMMON_STACKSTRINGSTREAM_H

#include <boost/container/small_vector.hpp>

#include <algorithm>
#include <memory>
#include <ostream>
#include <string>
#include <string_view>
#include <vector>

#include "include/inline_memory.h"

// 用带内置空间的向量承接流写入，超过初始字节数后仍可增长。
template<std::size_t SIZE>
class StackStringBuf : public std::basic_streambuf<char>
{
public:
  // 预留可直接写入的字符区，初始内容不计入有效文本。
  StackStringBuf()
    : vec{SIZE, boost::container::default_init_t{}}
  {
    // 写指针从首字节开始，向量末尾是当前可写边界。
    setp(vec.data(), vec.data() + vec.size());
  }
  // 流缓冲内部指针指向自身存储，禁止通过复制或移动沿用旧地址。
  StackStringBuf(const StackStringBuf&) = delete;
  StackStringBuf& operator=(const StackStringBuf&) = delete;
  StackStringBuf(StackStringBuf&& o) = delete;
  StackStringBuf& operator=(StackStringBuf&& o) = delete;
  // 析构时由向量释放可能扩展出的动态存储。
  ~StackStringBuf() override = default;

  // 恢复初始写区并丢弃旧文本，不要求归还已分配的额外容量。
  void clear()
  {
    // 向量长度重新表示初始可写字节数。
    vec.resize(SIZE);
    // 重设边界同时把写指针退回开头。
    setp(vec.data(), vec.data() + SIZE);
  }

  // 借出已写前缀，扩容或复用缓冲后不能继续依赖原视图。
  std::string_view strv() const
  {
    // 以写指针差计算长度，无需扫描终止符。
    return std::string_view(pbase(), pptr() - pbase());
  }

protected:
  // 批量写入先用尽现有写区，再为余下的字节扩容。
  std::streamsize xsputn(const char *s, std::streamsize n) final
  {
    // 这里只统计写指针之后的可用字节，区别于向量总容量。
    std::streamsize capacity = epptr() - pptr();
    std::streamsize left = n;
    // 剩余空间足够时直接复制，无需改变底层存储。
    if (capacity >= left) {
      maybe_inline_memcpy(pptr(), s, left, 32);
      // 推进写指针，让新字节进入可见前缀。
      pbump(left);
    } else {
      // 先填满旧写区，后续插入即可从向量末尾接续。
      maybe_inline_memcpy(pptr(), s, capacity, 64);
      // 同步推进输入地址并扣除已复制的字节数。
      s += capacity;
      left -= capacity;
      // 只追加尚未写入的尾段，插入可能改变存储地址。
      vec.insert(vec.end(), s, s + left);
      // 重新绑定写区，旧指针可能已失效。
      setp(vec.data(), vec.data() + vec.size());
      // 此时整个向量都是有效内容，写指针应位于末尾。
      pbump(vec.size());
    }
    // 两条正常路径都消费了本次请求的全部字节。
    return n;
  }

  // 在单字符写入超出写区时扩展向量。
  int overflow(int c) final
  {
    // 条件按转换结果的真假分支，零字符也可能进入失败路径。
    if (traits_type::not_eof(c)) {
      char str = traits_type::to_char_type(c);
      // 追加字符后底层地址可能改变，须重新设置写区。
      vec.push_back(str);
      setp(vec.data(), vec.data() + vec.size());
      // 将新字符也计入已写长度。
      pbump(vec.size());
      return c;
    } else {
      // 以流结束标记向上层报告写入失败。
      return traits_type::eof();
    }
  }

private:

  // 内置空间按字节计，实际有效长度由流写指针决定。
  boost::container::small_vector<char, SIZE> vec;
};

// 将自有字符缓冲包装成可用插入运算符写入的输出流。
template<std::size_t SIZE>
class StackStringStream : public std::basic_ostream<char>
{
public:
  // 绑定成员缓冲，并记录构造时的格式标志供复用。
  StackStringStream() : basic_ostream<char>(&ssb), default_fmtflags(flags()) {}
  // 基类保存成员缓冲地址，因此禁止复制和移动流对象。
  StackStringStream(const StackStringStream& o) = delete;
  StackStringStream& operator=(const StackStringStream& o) = delete;
  StackStringStream(StackStringStream&& o) = delete;
  StackStringStream& operator=(StackStringStream&& o) = delete;
  // 随流销毁其嵌入的字符缓冲。
  ~StackStringStream() override = default;

  // 复用前恢复错误状态、格式标志和写区，精度与填充字符未在此恢复。
  void reset() {
    // 清除失败状态，允许新一轮插入。
    clear(); /* reset state flags */
    // 撤销上轮设置的进制等格式标志。
    flags(default_fmtflags); /* reset fmtflags to constructor defaults */
    // 清空有效前缀，避免拼入上次的结果。
    ssb.clear();
  }

  // 只读借用当前文本，适合同步传给复制数据的消费者。
  std::string_view strv() const {
    return ssb.strv();
  }
  // 需要在流归还后保留内容时创建独立字符串。
  std::string str() const {
    return std::string(ssb.strv());
  }

private:
  // 本流独占写区，视图只引用其中的已写部分。
  StackStringBuf<SIZE> ssb;
  // 保存初始标志，避免复用时沿用前一调用的进制选择。
  fmtflags const default_fmtflags;
};

/* In an ideal world, we could use StackStringStream indiscriminately, but alas
 * it's very expensive to construct/destruct. So, we cache them in a
 * thread_local vector. DO NOT share these with other threads. The copy/move
 * constructors are deliberately restrictive to make this more difficult to
 * accidentally do.
 */
// 在当前线程内独占借用一条流，析构时尝试归还。
class CachedStackStringStream {
public:
  // 每条流内置 4096 字节写区，较长内容可继续扩容。
  using sss = StackStringStream<4096>;
  // 空闲队列和借用者之间通过独占指针转移所有权。
  using osptr = std::unique_ptr<sss>;

  // 从本线程最近归还的流开始取用。
  CachedStackStringStream() {
    // 缓存已进入析构或没有空闲流时单独创建，嵌套借用不会共用写区。
    if (cache().destructed || cache().c.empty()) {
      osp = std::make_unique<sss>();
    } else {
      // 先移出所有权，再删除空槽，避免同时借出同一条流。
      osp = std::move(cache().c.back());
      cache().c.pop_back();
      // 仅复用路径需要清除上一轮的输出状态。
      osp->reset();
    }
  }
  // 禁止复制和移动借用对象，避免重复归还或转移到其他线程。
  CachedStackStringStream(const CachedStackStringStream&) = delete;
  CachedStackStringStream& operator=(const CachedStackStringStream&) = delete;
  CachedStackStringStream(CachedStackStringStream&&) = delete;
  CachedStackStringStream& operator=(CachedStackStringStream&&) = delete;
  // 结束借用时检查本线程是否仍可接收空闲流。
  ~CachedStackStringStream() {
    // 缓存已满或已进入析构时，由成员独占指针直接释放流。
    if (!cache().destructed && cache().c.size() < max_elems) {
      // 移入缓存后本对象不再持有该流，先前借出的视图不宜再用。
      cache().c.emplace_back(std::move(osp));
    }
  }

  // 返回可写引用，供格式化器直接插入内容。
  sss& operator*() {
    return *osp;
  }
  // 常量借用只能通过只读引用访问流。
  sss const& operator*() const {
    return *osp;
  }
  // 提供流成员访问，所有权仍在当前借用对象中。
  sss* operator->() {
    return osp.get();
  }
  // 只读访问可在不复制文本的情况下查询视图。
  sss const* operator->() const {
    return osp.get();
  }

  // 获取只读裸指针，其有效使用期受本次借用限制。
  sss const* get() const {
    return osp.get();
  }
  // 将流临时传给接收指针的接口，接收方无需释放。
  sss* get() {
    return osp.get();
  }

private:
  // 每线程至多保留八条空闲流，不限制同时借出的数量或单条流容量。
  static constexpr std::size_t max_elems = 8;

  /* The thread_local cache may be destructed before other static structures.
   * If those destructors try to create a CachedStackStringStream (e.g. for
   * logging) and access this cache, that access will be undefined. So note if
   * the cache has been destructed and check before use.
   */
  // 将空闲流集合与线程退出时的析构标志放在一起。
  struct Cache {
    // 容器只持有尚未借出的流。
    using container = std::vector<osptr>;

    // 每个线程初次访问时从空容器开始。
    Cache() {}
    // 在成员容器析构前标记退出，供后续借还路径判断。
    ~Cache() { destructed = true; }

    // 尾部作为下一次借用的首选位置。
    container c;
    // 初始允许复用，析构函数体内置真。
    bool destructed = false;
  };

  // 取得调用线程自己的缓存，借还操作不需要跨线程共享队列。
  static Cache& cache() {
    // 同一线程中的不同借用对象访问同一个空闲集合。
    static thread_local Cache c;
    return c;
  }

  // 借用期间唯一持有流，未归还时随成员析构释放。
  osptr osp;
};

#endif
