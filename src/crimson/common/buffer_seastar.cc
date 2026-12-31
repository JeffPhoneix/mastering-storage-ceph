// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <seastar/core/sharded.hh>
#include <seastar/net/packet.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/alien.hh>

#include "include/buffer_raw.h"
#include "buffer_seastar.h"

// 以下适配器以字节为单位接管 Seastar 缓冲区。
using temporary_buffer = seastar::temporary_buffer<char>;

namespace ceph::buffer {

// 接收端内存可能在其他分片或普通线程上失去最后一个 Ceph 引用。
class raw_seastar_foreign_ptr : public raw {
  // 保留缓冲区和所属分片，供最终释放时定位。
  seastar::foreign_ptr<temporary_buffer> ptr;
  // 构造时记住投递入口，外部线程析构时无法从当前线程取得反应器。
  seastar::alien::instance& alien;
 public:
  // 先让基类指向原字节区，再移动所有权，避免复制网络数据。
  raw_seastar_foreign_ptr(temporary_buffer&& buf)
    : raw(buf.get_write(), buf.size()), ptr(std::move(buf)),
      alien(seastar::engine().alien()) {}

  // 在反应器线程上由成员自行析构，外部线程需要显式投递。
  ~raw_seastar_foreign_ptr() {
    // 当前线程没有可用引擎时不能直接销毁分片内存。
    if (!seastar::engine_is_ready()) {
      // we should let a seastar reactor destroy this memory, we are alien.
      // 把持有者移入所属分片的回调，投递后析构函数无需等待。
      seastar::alien::run_on(alien, ptr.get_owner_shard(),
      [_ptr = std::move(ptr)]() mutable noexcept {
        // 回到原分片后释放缓冲区引用。
        _ptr.reset();
      });
    }
  }
};

// 仅在本地使用的版本没有跨分片释放机制。
class raw_seastar_local_ptr : public raw {
  // 成员直接持有基类暴露的字节区。
  temporary_buffer buf;
 public:
  // 取得可写地址和字节数后接管原缓冲区。
  raw_seastar_local_ptr(temporary_buffer&& buf)
    : raw(buf.get_write(), buf.size()), buf(std::move(buf)) {}
};

inline namespace v15_2_0 {

// 套接字读出的数据用此入口包装，允许后续在外部线程释放引用。
ceph::unique_leakable_ptr<buffer::raw> create(temporary_buffer&& buf) {
  return ceph::unique_leakable_ptr<buffer::raw>(
    new raw_seastar_foreign_ptr(std::move(buf)));
}

// 调用者能保证本地释放时可省去所属分片记录。
ceph::unique_leakable_ptr<buffer::raw> create_local(temporary_buffer&& buf) {
  return ceph::unique_leakable_ptr<buffer::raw>(
    new raw_seastar_local_ptr(std::move(buf)));
}

} // inline namespace v15_2_0

// buffer::ptr conversions

// 左值转换把指针副本交给删除器，原指针仍可使用同一段数据。
ptr::operator seastar::temporary_buffer<char>() &
{
  return {c_str(), _len, seastar::make_object_deleter(*this)};
}

// 右值转换把原引用直接交给删除器，由临时缓冲区延长数据寿命。
ptr::operator seastar::temporary_buffer<char>() &&
{
  // 移动指针前先保存当前切片的起点和字节数。
  auto data = c_str();
  auto length = _len;
  return {data, length, seastar::make_object_deleter(std::move(*this))};
}

// buffer::list conversions

// 消耗整条缓冲链并保留分段结构，供网络层发送。
list::operator seastar::net::packet() &&
{
  // 按段数为包预留空间，段数与总字节数含义不同。
  seastar::net::packet p(_num);
  // 依次移交每段引用，包内次序与链上次序一致。
  for (auto& ptr : _buffers) {
    // append each ptr as a temporary_buffer
    p = seastar::net::packet(std::move(p), std::move(ptr));
  }
  // 各段已由包接管，清除源链节点和长度记录。
  clear();
  return p;
}

} // namespace ceph::buffer

namespace {

using ceph::buffer::raw;
// 可写迭代器用共享引用保留原缓冲区，调用方仍持有原对象。
class raw_seastar_local_shared_ptr : public raw {
  // 共享同一片字节，任一方修改内容都会影响另一方。
  temporary_buffer buf;
public:
  // 共享从原缓冲区起点开始的完整范围。
  raw_seastar_local_shared_ptr(temporary_buffer& buf)
    : raw(buf.get_write(), buf.size()), buf(buf.share()) {}
};
}

// 从缓冲区起点共享前缀，此路径不读取或推进迭代器游标。
buffer::ptr seastar_buffer_iterator::get_ptr(size_t len)
{
  buffer::ptr p{ceph::unique_leakable_ptr<buffer::raw>(
    new raw_seastar_local_shared_ptr{buf})};
  // 限制视图的可见字节数，底层仍持有完整缓冲区。
  p.set_length(len);
  return p;
}

// 只读路径从当前游标复制指定字节并推进，结果不依赖源缓冲区。
buffer::ptr const_seastar_buffer_iterator::get_ptr(size_t len)
{
  return buffer::ptr{ buffer::copy(get_pos_add(len), len) };
}
