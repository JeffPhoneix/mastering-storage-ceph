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

#include "object.h"
#include "common/Formatter.h"

#include <cstdio>

// 对象标识只编码名称，池和命名空间由外层定位信息携带。
void object_t::encode(ceph::buffer::list &bl) const {
  using ceph::encode;
  // 字符串编码先写长度再追加原始字节，不依赖结尾的零字符。
  encode(name, bl);
}

// 从当前迭代位置恢复名称，输入不足时由底层复制操作向上传递异常。
void object_t::decode(ceph::buffer::list::const_iterator &bl) {
  using ceph::decode;
  // 读出长度后会先清空旧名称，失败时不能假定原值仍在。
  decode(name, bl);
}

void object_t::dump(ceph::Formatter *f) const {
  f->dump_string("name", name);
}

std::list<object_t> object_t::generate_test_instances() {
  std::list<object_t> o;
  o.emplace_back();
  o.push_back(object_t{"myobject"});
  return o;
}

std::ostream& operator<<(std::ostream& out, const object_t& o) {
  return out << o.name;
}

// 为文件对象延迟生成名称，返回的指针随当前实例失效。
const char *file_object_t::c_str() const {
  // 首字节非零时直接复用上次结果，修改编号不会自动刷新缓存。
  if (!buf[0])
    // 两个编号都用十六进制，点后的对象号至少八位，超过八位不会截断。
    snprintf(buf, sizeof(buf), "%llx.%08llx", (long long unsigned)ino, (long long unsigned)bno);
  // 需要跨越临时实例生命周期时应复制为拥有名称的对象。
  return buf;
}

std::ostream& operator<<(std::ostream& out, const snapid_t& s) {
  if (s == CEPH_NOSNAP)
    return out << "head";
  else if (s == CEPH_SNAPDIR)
    return out << "snapdir";
  else
    return out << std::hex << s.val << std::dec;
}

auto fmt::formatter<snapid_t>::format(const snapid_t& snp, format_context& ctx) const -> format_context::iterator
{
  if (snp == CEPH_NOSNAP) {
    return fmt::format_to(ctx.out(), "head");
  }
  if (snp == CEPH_SNAPDIR) {
    return fmt::format_to(ctx.out(), "snapdir");
  }
  return fmt::format_to(ctx.out(), FMT_COMPILE("{:x}"), snp.val);
}

void sobject_t::dump(ceph::Formatter *f) const {
  f->dump_stream("oid") << oid;
  f->dump_stream("snap") << snap;
}

std::list<sobject_t> sobject_t::generate_test_instances() {
  std::list<sobject_t> o;
  o.emplace_back();
  o.push_back(sobject_t{object_t("myobject"), 123});
  return o;
}

std::ostream& operator<<(std::ostream& out, const sobject_t &o) {
  return out << o.oid << "/" << o.snap;
}
