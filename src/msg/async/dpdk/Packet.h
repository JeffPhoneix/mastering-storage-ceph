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

#ifndef CEPH_MSG_PACKET_H_
#define CEPH_MSG_PACKET_H_

#include <vector>
#include <algorithm>
#include <iosfwd>

#include "include/types.h"
#include "common/deleter.h"
#include "msg/async/Event.h"

#include "const.h"

// 描述包内一段连续内存，释放责任由整个包另行持有。
struct fragment {
    // 当前可见区间的首地址，裁去前缀时可向后移动。
    char* base;
    // 从首地址起可用的字节数，不包含已裁去的部分。
    size_t size;
};

// 随包携带收发卸载信息，供协议栈和网卡队列交换处理要求。
struct offload_info {
  // 默认未指定协议，TCP 发包时设置以便队列选择校验类型。
  ip_protocol_num protocol = ip_protocol_num::unused;
  // 上层记录是否请求传输层校验卸载，区别于 IP 首部校验。
  bool needs_csum = false;
  // 网卡定位传输层时使用的 IP 首部字节数，默认无选项。
  uint8_t ip_hdr_len = 20;
  // TCP 首部字节数，发送时可包含选项供硬件分段使用。
  uint8_t tcp_hdr_len = 20;
  // 为 UDP 保留的首部长度，单位为字节。
  uint8_t udp_hdr_len = 8;
  // 置真时发送队列要求网卡填写 IPv4 首部校验值。
  bool needs_ip_csum = false;
  // 本地重组后跨线程转交时置真，接收端跳过旧 IP 校验值。
  bool reassembled = false;
  // 非零时指定硬件分段的每段负载字节数，由 TCP 的 MSS 给出。
  uint16_t tso_seg_size = 0;
  // HW stripped VLAN header (CPU order)
  // 有值表示硬件剥离的 VLAN 标记信息，按主机序保存。
  std::optional<uint16_t> vlan_tci;
};

// Zero-copy friendly packet class
//
// For implementing zero-copy, we need a flexible destructor that can
// destroy packet data in different ways: decrementing a reference count,
// or calling a free()-like function.
//
// Moreover, we need different destructors for each set of fragments within
// a single fragment. For example, a header and trailer might need delete[]
// to be called, while the internal data needs a reference count to be
// released.  Matters are complicated in that fragments can be split
// (due to virtual/physical translation).
//
// To implement this, we associate each packet with a single destructor,
// but allow composing a packet from another packet plus a fragment to
// be added, with its own destructor, causing the destructors to be chained.
//
// The downside is that the data needed for the destructor is duplicated,
// if it is already available in the fragment itself.
//
// As an optimization, when we allocate small fragments, we allocate some
// extra space, so prepending to the packet does not require extra
// allocations.  This is useful when adding headers.
//
// 用独立的段描述符和可共享的释放链表示一个逻辑报文。
class Packet {
  // enough for lots of headers, not quite two cache lines:
  // 内嵌区域共一百一十二字节，小包和前插首部可直接使用。
  static constexpr size_t internal_data_size = 128 - 16;
  // 默认给四个段描述符留位，减少短包拼接时的扩容。
  static constexpr size_t default_nr_frags = 4;

  // 在已有描述符数组上提供遍历视图，不拥有数组或数据。
  struct pseudo_vector {
    // 指向第一个在用的段描述符。
    fragment* _start;
    // 尾后指针只反映创建视图时的段数。
    fragment* _finish;
    // 用有效段数限定范围，不暴露尚未使用的容量。
    pseudo_vector(fragment* start, size_t nr)
        : _start(start), _finish(_start + nr) {}
    // 从逻辑包头所在的段开始迭代。
    fragment* begin() { return _start; }
    // 遍历到此位置即停止，不能解引用。
    fragment* end() { return _finish; }
    // 直接按段号访问，调用方负责检查下标。
    fragment& operator[](size_t idx) { return _start[idx]; }
  };

  // 把包的元数据、内嵌字节和尾随段数组放在同一块分配中。
  struct impl {
    // when destroyed, virtual destructor will reclaim resources
    // 统一持有外部缓冲区的释放动作，切片可共享其引用。
    deleter _deleter;
    // 所有可见段的总字节数，裁剪和拼接时同步维护。
    unsigned _len = 0;
    // 只有数组前这么多项参与收发，初始为空。
    uint16_t _nr_frags = 0;
    // 本次分配容纳的描述符上限，扩容时按段数比较。
    uint16_t _allocated_frags;
    // 协议层填入的校验、分段和重组信息。
    offload_info _offload_info;
    // 硬件提供的接收流哈希，缺失时接口可改用软件计算。
    std::optional<uint32_t> rss_hash;
    // 仅首段允许指入这块随实现对象移动的内嵌存储。
    char data[internal_data_size]; // only frags[0] may use
    // 记录可供前插使用的内嵌字节数，初始为整块容量。
    unsigned headroom = internal_data_size; // in data
    // FIXME: share data/frags space

    // 尾随数组的空间由定制分配函数按容量追加。
    fragment frags[];

    // 建立空包元数据，参数表示已预留的槽数。
    explicit impl(size_t nr_frags = default_nr_frags);
    // 禁止浅拷贝释放责任和可能指向自身的首段。
    impl(const impl&) = delete;
    // 从单段复制数据，按长度选择内嵌区或外部缓冲区。
    impl(fragment frag, size_t nr_frags = default_nr_frags);

    // 只为已使用的描述符构造临时视图。
    pseudo_vector fragments() { return { frags, _nr_frags }; }

    // 一次分配实现对象和尾随数组，交给独占指针管理。
    static std::unique_ptr<impl> allocate(size_t nr_frags) {
      // 即使为空包也保留默认槽数。
      nr_frags = std::max(nr_frags, default_nr_frags);
      // 将段容量同时传给分配函数和构造函数。
      return std::unique_ptr<impl>(new (nr_frags) impl(nr_frags));
    }

    // 向指定容量的新对象迁移元数据和释放链，旧对象不再负责释放外部数据。
    static std::unique_ptr<impl> copy(impl* old, size_t nr) {
      // 请求的容量必须容纳全部在用描述符。
      auto n = allocate(nr);
      // 转移释放责任，避免旧对象销毁时回收仍在使用的内存。
      n->_deleter = std::move(old->_deleter);
      // 包长和在用段数保持原值，容量由新分配决定。
      n->_len = old->_len;
      n->_nr_frags = old->_nr_frags;
      // 保留首段在内嵌区中的位置，供后续重定位。
      n->headroom = old->headroom;
      // 卸载要求和接收哈希随原报文一起迁移。
      n->_offload_info = old->_offload_info;
      n->rss_hash = old->rss_hash;
      // 外部段只复制地址和长度，不搬动负载。
      std::copy(old->frags, old->frags + old->_nr_frags, n->frags);
      // 内嵌首段必须改指新对象，否则原对象销毁后地址会失效。
      old->copy_internal_fragment_to(n.get());
      return n;
    }

    // 只按在用段数请求新容量，用于跨线程转交前迁移。
    static std::unique_ptr<impl> copy(impl* old) {
      return copy(old, old->_nr_frags);
    }

    // 预留额外描述符，已有空间充足时原样交还所有权。
    static std::unique_ptr<impl> allocate_if_needed(std::unique_ptr<impl> old, size_t extra_frags) {
      // 比较的是当前段数加新增段数，不能只与新增量比较。
      if (old->_allocated_frags >= old->_nr_frags + extra_frags) {
        return old;
      }
      // 容量不足时至少满足本次需求，并尝试按现有段数翻倍。
      return copy(old.get(), std::max<size_t>(old->_nr_frags + extra_frags, 2 * old->_nr_frags));
    }
    // 在实现对象末尾为指定数量的描述符追加存储。
    void* operator new(size_t size, size_t nr_frags = default_nr_frags) {
      // 容量字段只有十六位，截断前先检查是否能完整表示。
      ceph_assert(nr_frags == uint16_t(nr_frags));
      // 一次申请对象和数组所需的总字节数。
      return ::operator new(size + nr_frags * sizeof(fragment));
    }
    // Matching the operator new above
    // 构造失败时匹配带段数的分配形式，整块内存一起归还。
    void operator delete(void* ptr, size_t nr_frags) {
      return ::operator delete(ptr);
    }
    // Since the above "placement delete" hides the global one, expose it
    // 正常析构后由独占指针使用普通释放入口。
    void operator delete(void* ptr) {
      return ::operator delete(ptr);
    }

    // 先确认包非空，再按首段地址是否落在内嵌区判断归属。
    bool using_internal_data() const {
      return _nr_frags
              && frags[0].base >= data
              && frags[0].base < data + internal_data_size;
    }

    // 把内嵌首段迁到独立存储，允许切片或追加后脱离原对象存活。
    void unuse_internal_data() {
      // 已使用外部存储或没有段时无需迁移。
      if (!using_internal_data()) {
        return;
      }
      // 只为首段当前仍可见的字节申请空间。
      auto buf = static_cast<char*>(::malloc(frags[0].size));
      // 分配失败时抛出异常，原首段尚未改址。
      if (!buf) {
        throw std::bad_alloc();
      }
      // 用匹配的释放动作接管新分配的缓冲区。
      deleter d = make_free_deleter(buf);
      // 先复制有效内容，再让首段描述符指向外部。
      std::copy(frags[0].base, frags[0].base + frags[0].size, buf);
      frags[0].base = buf;
      // 将新缓冲区的释放动作接入已有链，保留其他段的回收责任。
      _deleter.append(std::move(d));
      // 迁出后整块内嵌区域可再次容纳新首部。
      headroom = internal_data_size;
    }
    // 扩容迁移时复制内嵌首段并修正目标地址。
    void copy_internal_fragment_to(impl* to) {
      // 外部段可沿用已复制的指针，无需再搬数据。
      if (!using_internal_data()) {
        return;
      }
      // 按原有前置空间定位新对象内的首段。
      to->frags[0].base = to->data + headroom;
      // 只搬运有效字节，预留区域保持未使用。
      std::copy(frags[0].base, frags[0].base + frags[0].size,
              to->frags[0].base);
    }
  };
  // 直接接管已迁移好的实现对象，避免再分配段数组。
  explicit Packet(std::unique_ptr<impl>&& impl) : _impl(std::move(impl)) {}
  // 每个包独占元数据，底层负载可通过释放链共享。
  std::unique_ptr<impl> _impl;
public:
  // 借用静态数据且不负责释放，调用方须保证存储始终有效并遵守原有只读约束。
  static Packet from_static_data(const char* data, size_t len) {
    return {fragment{const_cast<char*>(data), len}, deleter()};
  }

  // build empty Packet
  // 构造长度为零但可继续追加的包。
  Packet();
  // build empty Packet with nr_frags allocated
  // 预留指定数量的段槽，初始没有可见负载。
  explicit Packet(size_t nr_frags);
  // move existing Packet
  // 接管源包元数据，移出后的对象不再支持常规读写。
  Packet(Packet&& x) noexcept;
  // copy data into Packet
  // 复制连续输入，调用结束后无需保留原缓冲区。
  Packet(const char* data, size_t len);
  // copy data into Packet
  // 复制描述符指向的字节，生成独立内容。
  explicit Packet(fragment frag);
  // zero-copy single fragment
  // 借用单段地址并接管调用方提供的释放动作。
  Packet(fragment frag, deleter del);
  // zero-copy multiple fragments
  // 按向量顺序引用多段数据，统一使用传入的释放链。
  Packet(std::vector<fragment> frag, deleter del);
  // build Packet with iterator
  // 从可多次遍历的区间复制描述符，数据由传入的释放动作管理。
  template <typename Iterator>
  Packet(Iterator begin, Iterator end, deleter del);
  // append fragment (copying new fragment)
  // 接管原包并在尾部追加新段的独立副本。
  Packet(Packet&& x, fragment frag);
  // prepend fragment (copying new fragment, with header optimization)
  // 接管原包并复制前缀，优先复用内嵌空间。
  Packet(fragment frag, Packet&& x);
  // prepend fragment (zero-copy)
  // 声明带独立释放动作的零拷贝前插接口。
  Packet(fragment frag, deleter del, Packet&& x);
  // append fragment (zero-copy)
  // 在包尾引用外部段并合并两份释放责任。
  Packet(Packet&& x, fragment frag, deleter d);
  // append deleter
  // 保持包内容不变，只追加生命周期结束时的动作。
  Packet(Packet&& x, deleter d);

  // 移动赋值先放下原包资源，再原位接管源包。
  Packet& operator=(Packet&& x) {
    // 避免自移动时提前销毁唯一的数据来源。
    if (this != &x) {
      // 析构旧实现，释放本对象持有的引用。
      this->~Packet();
      // 在同一对象地址调用移动构造，接管新实现。
      new (this) Packet(std::move(x));
    }
    return *this;
  }

  // 返回所有可见段的总长度，单位为字节。
  unsigned len() const { return _impl->_len; }
  // 重组限额只估算包长加固定对象开销，未逐项统计尾随数组和共享分配。
  unsigned memory() const { return len() +  sizeof(Packet::impl); }

  // 只读访问返回描述符副本，数据本身仍由包持有。
  fragment frag(unsigned idx) const { return _impl->frags[idx]; }
  // 可写访问直接引用段槽，扩容后须重新获取。
  fragment& frag(unsigned idx) { return _impl->frags[idx]; }

  // 返回有效段数，区别于预留容量。
  unsigned nr_frags() const { return _impl->_nr_frags; }
  // 遍历视图借用当前数组，包重排后不能沿用。
  pseudo_vector fragments() const { return { _impl->frags, _impl->_nr_frags }; }
  // 暴露底层数组首地址，使用范围受有效段数限制。
  fragment* fragment_array() const { return _impl->frags; }

  // share Packet data (reference counted, non COW)
  // 创建覆盖全包的共享视图，修改共享字节对其他持有者也可见。
  Packet share();
  // 按字节起点和长度切片，调用方保证区间在包内。
  Packet share(size_t offset, size_t len);

  // 消耗尾包并合并释放链，拼接后数据可分散在多个段中。
  void append(Packet&& p);

  // 从包头移除指定字节数，不能超过当前包长。
  void trim_front(size_t how_much);
  // 从包尾缩短可见范围，保留原释放链。
  void trim_back(size_t how_much);

  // get a header pointer, linearizing if necessary
  // 从字节偏移处取得固定类型首部，范围不足时返回空指针。
  template <typename Header>
  Header* get_header(size_t offset = 0);

  // get a header pointer, linearizing if necessary
  // 只保证请求范围连续，跨段合并可能使先前取得的指针失效。
  char* get_header(size_t offset, size_t size);

  // prepend a header (default-initializing it)
  // 为固定首部及附加字节预留连续前缀，只初始化固定对象。
  template <typename Header>
  Header* prepend_header(size_t extra_size = 0);

  // prepend a header (uninitialized!)
  // 返回可直接填写的连续前缀，调用方负责写入所有有效字节。
  char* prepend_uninitialized_header(size_t size);

  // 使用返回包跨线程转交，原释放链将在指定事件中心的回调退出时析构。
  Packet free_on_cpu(EventCenter *c, std::function<void()> cb = []{});

  // 请求把整包复制为一个连续段，旧的段指针可能失效。
  void linearize() { return linearize(0, len()); }

  // 释放当前实现，重新赋值前不能像已构造的空包那样访问。
  void reset() { _impl.reset(); }

  // 按目标总段数预留空间，不增加可见段数。
  void reserve(int n_frags) {
    // 目标不超过在用段数时无需检查扩容。
    if (n_frags > _impl->_nr_frags) {
      // 将目标总数换成扩容接口所需的额外槽数。
      auto extra = n_frags - _impl->_nr_frags;
      // 已分配容量足够时会返回原实现。
      _impl = impl::allocate_if_needed(std::move(_impl), extra);
    }
  }
  // 读取可选接收哈希，零哈希仍与缺失有别。
  std::optional<uint32_t> rss_hash() {
    return _impl->rss_hash;
  }
  // 记录硬件给出的哈希，供接口决定分流目的地。
  void set_rss_hash(uint32_t hash) {
    _impl->rss_hash = hash;
  }
private:
  // 从给定段号开始合并完整段，直到覆盖所需字节数。
  void linearize(size_t at_frag, size_t desired_size);
  // 尝试从内嵌区向前扩展，失败时由调用方决定回退方式。
  bool allocate_headroom(size_t size);
public:
  // 取得卸载信息副本，适合发送队列读取。
  class offload_info offload_info() const { return _impl->_offload_info; }
  // 返回可写引用，供协议层就地标记卸载要求。
  class offload_info& offload_info_ref() { return _impl->_offload_info; }
  // 整体替换包的卸载和重组元数据。
  void set_offload_info(class offload_info oi) { _impl->_offload_info = oi; }
};

std::ostream& operator<<(std::ostream& os, const Packet& p);

// 移动只转移独占指针，内嵌区随实现对象保持原地址。
inline Packet::Packet(Packet&& x) noexcept
    : _impl(std::move(x._impl)) {
}

// 空实现只登记容量，首个有效段由后续操作建立。
inline Packet::impl::impl(size_t nr_frags)
    : _len(0), _allocated_frags(nr_frags) {
}

// 为需要独立副本的单段选择存储位置。
inline Packet::impl::impl(fragment frag, size_t nr_frags)
    : _len(frag.size), _allocated_frags(nr_frags) {
    // 写入第一个描述符之前确认至少有一个空槽。
    ceph_assert(_allocated_frags > _nr_frags);
  // 能装入内嵌区时将数据靠后放置，前方留给协议首部。
  if (frag.size <= internal_data_size) {
    // 扣除当前内容占用的字节，剩余值也是起始偏移。
    headroom -= frag.size;
    frags[0] = { data + headroom, frag.size };
  } else {
    // 超过内嵌容量时按实际长度单独申请存储。
    auto buf = static_cast<char*>(::malloc(frag.size));
    // 分配失败直接抛出，避免向空地址复制。
    if (!buf) {
      throw std::bad_alloc();
    }
    // 为外部存储配对注册释放动作。
    deleter d = make_free_deleter(buf);
    frags[0] = { buf, frag.size };
    // 让包的释放链持有该缓冲区。
    _deleter.append(std::move(d));
  }
  // 无论使用哪种存储，都从输入复制完整有效区间。
  std::copy(frag.base, frag.base + frag.size, frags[0].base);
  // 数据就绪后登记首个可见段。
  ++_nr_frags;
}

// 空包也分配实现对象，实际段容量至少为默认值。
inline Packet::Packet(): _impl(impl::allocate(1)) {
}

// 按调用方预计的段数预留尾随数组。
inline Packet::Packet(size_t nr_frags): _impl(impl::allocate(nr_frags)) {
}

// 通过实现对象的单段构造函数复制负载。
inline Packet::Packet(fragment frag): _impl(new impl(frag)) {
}

// 将只读字节范围包装为临时描述符，再走复制构造路径。
inline Packet::Packet(const char* data, size_t size):
    Packet(fragment{const_cast<char*>(data), size}) {
}

// 单段零拷贝构造只接管描述符和释放动作。
inline Packet::Packet(fragment frag, deleter d)
    : _impl(impl::allocate(1)) {
  // 由传入的释放链决定何时归还外部存储。
  _impl->_deleter = std::move(d);
  // 登记原地址并将有效段数从零增至一。
  _impl->frags[_impl->_nr_frags++] = frag;
  _impl->_len = frag.size;
}

// 接管一组外部段的共同释放责任，保持输入顺序。
inline Packet::Packet(std::vector<fragment> frag, deleter d)
    : _impl(impl::allocate(frag.size())) {
  _impl->_deleter = std::move(d);
  // 只复制描述符，原向量随后可以销毁。
  std::copy(frag.begin(), frag.end(), _impl->frags);
  // 先确定有效范围，再遍历计算包长。
  _impl->_nr_frags = frag.size();
  _impl->_len = 0;
  // 逐段累加可见字节数，段数本身不能代表包长。
  for (auto&& f : _impl->fragments()) {
    _impl->_len += f.size;
  }
}

// 从迭代器区间构建多段包，要求可以重复遍历同一区间。
template <typename Iterator>
inline Packet::Packet(Iterator begin, Iterator end, deleter del) {
  unsigned nr_frags = 0, len = 0;
  // 首次遍历确定描述符容量。
  nr_frags = std::distance(begin, end);
  // 再按各段实际字节数汇总逻辑包长。
  std::for_each(begin, end, [&] (fragment& frag) { len += frag.size; });
  // 按段数分配实现对象，不为负载另开副本。
  _impl = impl::allocate(nr_frags);
  // 接管保证整个输入区间数据存活的释放链。
  _impl->_deleter = std::move(del);
  _impl->_len = len;
  _impl->_nr_frags = nr_frags;
  // 将描述符写入包自有的数组，后续不再依赖输入容器。
  std::copy(begin, end, _impl->frags);
}

// 复用原包并为追加的副本预留一个描述符。
inline Packet::Packet(Packet&& x, fragment frag)
    : _impl(impl::allocate_if_needed(std::move(x._impl), 1)) {
  // 追加长度只包含新段可见字节。
  _impl->_len += frag.size;
  // 为尾段单独分配副本，避免依赖调用方缓冲区。
  char* buf = new char[frag.size];
  std::copy(frag.base, frag.base + frag.size, buf);
  // 将副本放在所有旧段之后。
  _impl->frags[_impl->_nr_frags++] = {buf, frag.size};
  // 原包释放动作与新数组的释放动作共同保留。
  _impl->_deleter = make_deleter(std::move(_impl->_deleter), [buf] {
    delete[] buf;
  });
}

// 尝试在首段之前开辟连续字节，空间不足时保持原状。
inline bool Packet::allocate_headroom(size_t size) {
  // 仅在剩余内嵌空间足够时更新包长和段布局。
  if (_impl->headroom >= size) {
    _impl->_len += size;
    // 原首段在外部或包为空时，先建立新的内嵌首段。
    if (!_impl->using_internal_data()) {
      // 为新增的首段确保一个空槽。
      _impl = impl::allocate_if_needed(std::move(_impl), 1);
      // 从后向前移动重叠的描述符区间，避免覆盖尚未搬走的项。
      std::copy_backward(_impl->frags, _impl->frags + _impl->_nr_frags,
              _impl->frags + _impl->_nr_frags + 1);
      // 先将零长段放在内嵌区尾后，随后统一向前扩展。
      _impl->frags[0] = { _impl->data + internal_data_size, 0 };
      ++_impl->_nr_frags;
    }
    // 消耗前置空间并将首地址向低地址移动。
    _impl->headroom -= size;
    _impl->frags[0].base -= size;
    // 新字节加入首段，原有数据保持原位。
    _impl->frags[0].size += size;
    return true;
  } else {
    // 返回失败供上层迁出旧首段或单独分配。
    return false;
  }
}


// 接管原包并在最前面添加输入数据的副本。
inline Packet::Packet(fragment frag, Packet&& x)
    : _impl(std::move(x._impl)) {
  // try to prepend into existing internal fragment
  // 内嵌前缀足够时直接把字节写入刚扩出的区域。
  if (allocate_headroom(frag.size)) {
    std::copy(frag.base, frag.base + frag.size, _impl->frags[0].base);
    return;
  } else {
    // didn't work out, allocate and copy
    // 旧首段即将移到第二个槽，先解除它对内嵌区的引用。
    _impl->unuse_internal_data();
    // 扩容后才可将原有描述符整体后移。
    _impl = impl::allocate_if_needed(std::move(_impl), 1);
    _impl->_len += frag.size;
    // 此路径直接为新前缀分配独立数组。
    char *buf = new char[frag.size];
    std::copy(frag.base, frag.base + frag.size, buf);
    // 逆序搬移为首槽腾出空间，原有效顺序不变。
    std::copy_backward(_impl->frags, _impl->frags + _impl->_nr_frags,
            _impl->frags + _impl->_nr_frags + 1);
    ++_impl->_nr_frags;
    // 新段成为第一个可见区间。
    _impl->frags[0] = {buf, frag.size};
    // 将新前缀的释放动作与原包资源绑定。
    _impl->_deleter = make_deleter(
            std::move(_impl->_deleter), [buf] { delete []buf; });
  }
}

// 零拷贝追加外部段时只扩展描述符数组。
inline Packet::Packet(Packet&& x, fragment frag, deleter d)
    : _impl(impl::allocate_if_needed(std::move(x._impl), 1)) {
  _impl->_len += frag.size;
  // 保存原始地址，外部字节不发生复制。
  _impl->frags[_impl->_nr_frags++] = frag;
  // 将旧包的回收链接到新段释放动作之后。
  d.append(std::move(_impl->_deleter));
  // 由结果包接管组合后的释放链。
  _impl->_deleter = std::move(d);
}

// 沿用原有内容，为包的释放过程另加一个动作。
inline Packet::Packet(Packet&& x, deleter d): _impl(std::move(x._impl)) {
  _impl->_deleter.append(std::move(d));
}

// 将另一个包接到尾部，尽量只搬运段描述符。
inline void Packet::append(Packet&& p) {
  // 当前包为空时可直接接管整个来源实现及其元数据。
  if (!_impl->_len) {
    *this = std::move(p);
    return;
  }
  // 一次为来源包的所有段确保足够的空槽。
  _impl = impl::allocate_if_needed(std::move(_impl), p._impl->_nr_frags);
  // 合并后逻辑长度等于两包长度之和。
  _impl->_len += p._impl->_len;
  // 来源实现随后可被销毁，须先迁出指向其内嵌区的字节。
  p._impl->unuse_internal_data();
  // 从当前段数组末尾起依序复制来源描述符。
  std::copy(p._impl->frags, p._impl->frags + p._impl->_nr_frags,
            _impl->frags + _impl->_nr_frags);
  // 纳入新增的全部有效段。
  _impl->_nr_frags += p._impl->_nr_frags;
  // 拼接两包的释放动作，确保旧段和新段都能存活到使用结束。
  p._impl->_deleter.append(std::move(_impl->_deleter));
  // 组合后的释放责任归目标包，来源包不应再作为独立数据使用。
  _impl->_deleter = std::move(p._impl->_deleter);
}

// 在逻辑包内定位首部，必要时只合并覆盖请求范围的若干段。
inline char* Packet::get_header(size_t offset, size_t size) {
  // 请求末端超过包长时无法提供完整首部。
  if (offset + size > _impl->_len) {
    return nullptr;
  }
  size_t i = 0;
  // 跳过位于请求起点之前的整段，边界上的起点归下一段。
  while (i != _impl->_nr_frags && offset >= _impl->frags[i].size) {
    // 每越过一段就把全包偏移换算成剩余偏移。
    offset -= _impl->frags[i++].size;
  }
  // 扫到尾后仍没有可作起点的段，返回空指针。
  if (i == _impl->_nr_frags) {
    return nullptr;
  }
  // 首部在当前段放不下时才需要复制合并。
  if (offset + size > _impl->frags[i].size) {
    // 合并从段首开始，因此请求量还要包含段内前缀。
    linearize(i, offset + size);
  }
  // 使用合并后可能已经改变的首地址加段内偏移。
  return _impl->frags[i].base + offset;
}

// 以类型大小请求连续字节，原始查找失败时仍返回空指针。
template <typename Header>
inline Header* Packet::get_header(size_t offset) {
  return reinterpret_cast<Header*>(get_header(offset, sizeof(Header)));
}

// 从前端裁剪逻辑范围，底层资源仍由包级释放链管理。
inline void Packet::trim_front(size_t how_much) {
  // 在无符号长度相减前拒绝越界裁剪。
  ceph_assert(how_much <= _impl->_len);
  _impl->_len -= how_much;
  size_t i = 0;
  // 逐段消费可完全丢弃的前缀，剩余量留给新的首段。
  while (how_much && how_much >= _impl->frags[i].size) {
    how_much -= _impl->frags[i++].size;
  }
  // 将保留的描述符移回数组开头，无需移动有效负载。
  std::copy(_impl->frags + i, _impl->frags + _impl->_nr_frags, _impl->frags);
  _impl->_nr_frags -= i;
  // 原内嵌段已全部移除时恢复整块前置空间。
  if (!_impl->using_internal_data()) {
    _impl->headroom = internal_data_size;
  }
  // 还有不足整段的裁剪量时只调整新首段。
  if (how_much) {
    // 若仍在内嵌区，被跳过的字节可用于后续前插。
    if (_impl->using_internal_data()) {
      _impl->headroom += how_much;
    }
    // 同时后移起点和缩短长度，保留原尾端。
    _impl->frags[0].base += how_much;
    _impl->frags[0].size -= how_much;
  }
}

// 从末段向前缩短包，整段删除只改变有效描述符数量。
inline void Packet::trim_back(size_t how_much) {
  // 先确认请求不会越过包头。
  ceph_assert(how_much <= _impl->_len);
  _impl->_len -= how_much;
  size_t i = _impl->_nr_frags - 1;
  // 从尾部扣除完全被覆盖的段，直到只剩局部裁剪量。
  while (how_much && how_much >= _impl->frags[i].size) {
    how_much -= _impl->frags[i--].size;
  }
  // 将新的末段下标换回有效段数。
  _impl->_nr_frags = i + 1;
  // 有剩余量时缩短末段，首地址保持原值。
  if (how_much) {
    _impl->frags[i].size -= how_much;
    // 若裁到内嵌首段，代码把尾部减少量也计入前置空间。
    if (i == 0 && _impl->using_internal_data()) {
        _impl->headroom += how_much;
    }
  }
}

// 一次为固定首部和附加区域留位，再原位构造首部对象。
template <typename Header>
Header* Packet::prepend_header(size_t extra_size) {
  // 附加字节紧跟固定部分，常用于可变长度选项。
  auto h = prepend_uninitialized_header(sizeof(Header) + extra_size);
  // 只初始化固定类型，附加区域由调用方填写。
  return new (h) Header{};
}

// prepend a header (uninitialized!)
// 为新首部取得连续可写前缀，优先使用包内预留空间。
inline char* Packet::prepend_uninitialized_header(size_t size) {
  // 首次尝试无法容纳时，可能只是旧首段占据了内嵌区。
  if (!allocate_headroom(size)) {
    // didn't work out, allocate and copy
    // 迁出已有内嵌数据，使前置空间恢复到完整容量。
    _impl->unuse_internal_data();
    // try again, after unuse_internal_data we may have space after all
    // 重试仍失败时，改用独立数组保存整个新首部。
    if (!allocate_headroom(size)) {
      // failed
      // 外部分配路径自行更新总长度和描述符容量。
      _impl->_len += size;
      _impl = impl::allocate_if_needed(std::move(_impl), 1);
      char *buf = new char[size];
      // 从末端倒序移动旧槽位，避免覆盖旧首段。
      std::copy_backward(_impl->frags, _impl->frags + _impl->_nr_frags,
              _impl->frags + _impl->_nr_frags + 1);
      ++_impl->_nr_frags;
      // 将新分配的未初始化数组登记为首段。
      _impl->frags[0] = {buf, size};
      // 把外部首部的释放动作接到原有释放链上。
      _impl->_deleter = make_deleter(std::move(_impl->_deleter),
              [buf] { delete []buf; });
    }
  }
  // 所有成功路径都让首段起点指向新首部。
  return _impl->frags[0].base;
}

// 以当前总长度创建全包视图，仍与原包共用底层字节。
inline Packet Packet::share() {
    return share(0, _impl->_len);
}

// 构造独立描述符覆盖指定区间，不执行写时复制或越界检查。
inline Packet Packet::share(size_t offset, size_t len) {
  // 先迁出内嵌首段，使视图可以比原包活得更久。
  _impl->unuse_internal_data(); // FIXME: eliminate?
  Packet n;
  // 以原包段数作为所需描述符数量的上界。
  n._impl = impl::allocate_if_needed(std::move(n._impl), _impl->_nr_frags);
  size_t idx = 0;
  // 跳过切片起点前的完整段，将偏移折算到首个相交段内。
  while (offset > 0 && offset >= _impl->frags[idx].size) {
    offset -= _impl->frags[idx++].size;
  }
  // 持续截取相邻段，直到视图达到请求的总字节数。
  while (n._impl->_len < len) {
    auto& f = _impl->frags[idx++];
    // 取剩余请求量和本段可见尾部中较小者，避免越过切片终点。
    auto fsize = std::min(len - n._impl->_len, f.size - offset);
    // 新描述符直接引用原字节，裁剪视图无需改动原包的描述符。
    n._impl->frags[n._impl->_nr_frags++] = { f.base + offset, fsize };
    // 以实际纳入的字节推进切片进度。
    n._impl->_len += fsize;
    // 只有首个相交段可能从中间开始，之后从各段起点取数据。
    offset = 0;
  }
  // 复制卸载信息，此处没有复制原包的可选 RSS 哈希。
  n._impl->_offload_info = _impl->_offload_info;
  // 新视图尚未持有独立释放动作，才能直接接管共享引用。
  ceph_assert(!n._impl->_deleter);
  // 共享原包的释放链，最后一个持有者放下引用后才执行对应回收动作。
  n._impl->_deleter = _impl->_deleter.share();
  return n;
}

#endif /* CEPH_MSG_PACKET_H_ */
