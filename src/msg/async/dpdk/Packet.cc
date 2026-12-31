// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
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
 * Copyright (C) 2014 Cloudius Systems, Ltd.
 */
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <iostream>
#include <algorithm>
#include <cctype>

#include "capture.h"
#include "Packet.h"

// 为包内首部缓冲区大小提供类外定义。
constexpr size_t Packet::internal_data_size;
// 默认段容量用于小包分配和扩容下限。
constexpr size_t Packet::default_nr_frags;

// 从指定段起合并足以覆盖目标字节数的整段，调用方须保证范围存在。
void Packet::linearize(size_t at_frag, size_t desired_size) {
  // 先迁出内嵌首段，后续替换描述符时不再引用包内数组。
  _impl->unuse_internal_data();
  // 记录本次要折成一个连续区间的段数。
  size_t nr_frags = 0;
  // 累加完整段长，实际复制量可大于请求长度。
  size_t accum_size = 0;
  // 每轮纳入下一整段，直到目标区间全部落在合并范围内。
  while (accum_size < desired_size) {
    accum_size += _impl->frags[at_frag + nr_frags].size;
    ++nr_frags;
  }
  // 按实际覆盖量分配，保留末段超出请求的尾部数据。
  char *new_frag = new char[accum_size];
  auto p = new_frag;
  // 依次复制原段，维持报文的逻辑字节顺序。
  for (size_t i = 0; i < nr_frags; ++i) {
    auto& f = _impl->frags[at_frag + i];
    // 利用复制返回的尾指针确定下一段写入位置。
    p = std::copy(f.base, f.base + f.size, p);
  }
  // collapse nr_frags into one fragment
  // 把未参与合并的后续描述符前移，给合并结果留一个槽。
  std::copy(_impl->frags + at_frag + nr_frags, _impl->frags + _impl->_nr_frags,
            _impl->frags + at_frag + 1);
  // 多段变成一段，包的总字节数不变。
  _impl->_nr_frags -= nr_frags - 1;
  // 以新缓冲区替换合并起点处的描述符。
  _impl->frags[at_frag] = fragment{new_frag, accum_size};
  // 只有明确请求整个包时，才在此放弃对全部旧缓冲区的引用。
  if (at_frag == 0 && desired_size == len()) {
    // We can drop the old buffer safely
    // 旧释放链移到局部对象，离开分支时释放本包持有的引用。
    auto x = std::move(_impl->_deleter);
    // 整包数据都已复制，新释放链只需回收新数组。
    _impl->_deleter = make_deleter([new_frag] { delete []new_frag; });
  } else {
    // 局部合并后其他段仍可能指向旧数据，绑定旧释放链使其继续存活。
    auto del = std::bind(
            [new_frag](deleter &d) { delete []new_frag; }, std::move(_impl->_deleter));
    // 最后一个持有者销毁时一并清理新数组和保留的旧链。
    _impl->_deleter = make_deleter(std::move(del));
  }
}

// 把跨线程转交前的释放责任带回来源事件中心。
class C_free_on_cpu : public EventCallback {
  // 持有原包释放链，排队期间底层资源仍被引用。
  deleter del;
  // 来源线程在释放本次引用前执行的通知函数。
  std::function<void()> cb;
 public:
  // 从外部事件提交方接管释放链和通知函数。
  C_free_on_cpu(deleter &&d, std::function<void()> &&c):
      del(std::move(d)), cb(std::move(c)) {}
  // 来源线程取出事件后执行一次，无需按文件描述符查包。
  void do_request(uint64_t fd) {
    // deleter needs to be moved from lambda capture to be destroyed here
    // otherwise deleter destructor will be called on a cpu that called
    // create_external_event when work_item is destroyed.
    // 把释放链移到栈上，确保它在本次回调退出时于当前线程析构。
    deleter xxx(std::move(del));
    // 此时局部释放链仍存活，通知本身不能证明缓冲区已经回收。
    cb();
    // 事件自行销毁，随后局部对象才放下原包引用。
    delete this;
  }
};

// 返回供其他线程使用的包，将原释放链的析构安排回指定事件中心。
Packet Packet::free_on_cpu(EventCenter *center, std::function<void()> cb)
{
  // 先把旧释放链绑定到延迟动作，当前调用不会立即投递事件。
  auto del = std::bind(
      [center, cb] (deleter &del) mutable {
        // 释放时才投递事件，来源事件中心必须仍可用，其内部锁只保护入队和计数。
        center->dispatch_event_external(new C_free_on_cpu(std::move(del), std::move(cb)));
      }, std::move(_impl->_deleter));
  // make new deleter that runs old deleter on an origin cpu
  // 用投递动作接替直接释放，让消费线程无需执行原回收逻辑。
  _impl->_deleter = make_deleter(deleter(), std::move(del));

  // 迁移描述符和释放责任，外部数据仍用原地址，调用方应改用返回的包。
  return Packet(impl::copy(_impl.get()));
}

std::ostream& operator<<(std::ostream& os, const Packet& p) {
  os << "Packet{";
  bool first = true;
  for (auto&& frag : p.fragments()) {
    if (!first) {
      os << ", ";
    }
    first = false;
    if (std::all_of(frag.base, frag.base + frag.size, [] (int c) { return c >= 9 && c <= 0x7f; })) {
      os << '"';
      for (auto p = frag.base; p != frag.base + frag.size; ++p) {
        auto c = *p;
        if (isprint(c)) {
          os << c;
        } else if (c == '\r') {
          os << "\\r";
        } else if (c == '\n') {
          os << "\\n";
        } else if (c == '\t') {
          os << "\\t";
        } else {
          uint8_t b = c;
          os << "\\x" << (b / 16) << (b % 16);
        }
      }
      os << '"';
    } else {
      os << "{";
      bool nfirst = true;
      for (auto p = frag.base; p != frag.base + frag.size; ++p) {
        if (!nfirst) {
          os << " ";
        }
        nfirst = false;
        uint8_t b = *p;
        os << b;
      }
      os << "}";
    }
  }
  os << "}";
  return os;
}
