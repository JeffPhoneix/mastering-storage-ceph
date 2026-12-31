// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025-2026 International Business Machines Corp. (IBM)
 *      
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#ifndef CEPH_FDB_H
 #define CEPH_FDB_H

/* Welcome, brave adventurer! This where Ceph types are converted back and forth 
between FDB's types! If you have a user type to add, this is the place!
*/
 
#include "include/buffer.h"

#include "fdb/fdb.h"

#include <span>
#include <vector>
#include <cstdint>
#include <string_view>

/*** Conversions: */

namespace ceph::buffer {

// 可写列表走解档路径，用归档中的字节序列替换目标内容。
auto serialize(auto& archive, ceph::buffer::list& target)
{
 // This should be revisited after the library is separated from the larger
 // surrounding project-- essentially, we can't write directly /into/ the buffer::list
 // that I know of; yet, it would obviously be great to eliminate the copy
 // here. I believe that somewhere in zpp::bits there's probably a way to get the
 // archive to call a custom function-- but it is not clear to me at this time and
 // I need to move on for now, unfortunately:
 // 临时向量为解档器提供可调整大小的连续空间。
 std::vector<std::uint8_t> out;

 // 先保存归档状态，后面的替换操作没有成功条件。
 auto r = archive(out);

 // JFW: this is really annoying, but again buffer::list is not something I find
 // easy to wrangle-- I'm not sure there's a straightforward way to just assign
 // a new value... so if you know what that is, please improve this:
 // 即使解档报错也会丢弃原内容，调用方不能靠旧值回滚。
 target.clear();
 // 复制当前向量中的字节，临时向量随后可以销毁。
 target.append(out);

 // 由上层检查解档结果后再使用目标列表。
 return r;
}

// 只读列表可能跨多个缓冲段，归档前先拼成连续字节。
auto serialize(auto& archive, const ceph::buffer::list& src)
{
 std::vector<std::uint8_t> bytes;

 // 从首段起读，不改变源列表的内容。
 auto i = std::cbegin(src);

 // buffer::list copy already resizes the vector:
 // 按总字节数复制，保留段内的零字节。
 i.copy(src.length(), bytes);

 // 视图借用局部向量的存储，只在本次归档调用期间有效。
 return archive(std::span<const std::uint8_t> { bytes.data(), bytes.size() });
}

// This transliteration is one-way: we read from a buffer::ptr to an archive; writing 
// to a ceph::buffer::ptr as output seems pointless to me, as we already support spans 
// and buffer::list-- I feel in fact like we would be courting danger we don't need as it
// is a non-owning structure. 
// 单个缓冲段已有连续存储，只提供向归档写出的方向。
auto serialize(auto& archive, const ceph::buffer::ptr& src)
{
 // 显式传入字节长度，避免把二进制内容当作以零结尾的字符串。
 const auto bytes = ceph::libfdb::detail::as_byte_view(
  std::string_view(src.c_str(), src.length()));

 // 直接传递借用源缓冲区的视图并返回归档状态。
 return archive(bytes);
}

} // namespace ceph::buffer

#endif
