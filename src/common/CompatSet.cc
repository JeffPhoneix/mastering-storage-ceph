// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "include/CompatSet.h"

#include <iostream>

#include "common/Formatter.h"
#include "include/container_ios.h"

// 把一类特性的位图和编号到名称的映射依次追加到同一缓冲链。
void CompatSet::FeatureSet::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  /* See below, mask always has the lowest bit set in memory, but
   * unset in the encoding */
  // 只清除编码副本的最低位，让解码端能识别旧格式。
  encode(mask & (~(uint64_t)1), bl);
  // 保留编号和名称的对应关系，旧位图损坏时可据此重建。
  encode(names, bl);
}

// 从当前位置消费一组特性，恢复内存中最低位恒为一的约定。
void CompatSet::FeatureSet::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  // 先保留线上原值，提前补位会让新格式也走重建路径。
  decode(mask, bl);
  // 名称表紧随位图，读取失败时异常向上传递，已读字段不会回滚。
  decode(names, bl);
  /**
   * Previously, there was a bug where insert did
   * mask |= f.id rather than mask |= (1 << f.id).
   * In FeatureSets from those version, mask always
   * has the lowest bit set.  Since then, masks always
   * have the lowest bit unset.
   *
   * When we encounter such a FeatureSet, we have to
   * reconstruct the mask from the names map.
   */
  // 旧实现直接把编号并入掩码，读到最低位为一时需舍弃其余位。
  if (mask & 1) {
    // 只留下保留位，避免把旧编号的二进制位误认成其他特性。
    mask = 1;
    std::map<uint64_t, std::string> temp_names;
    // 换出旧表，让遍历来源与插入目标分离。
    temp_names.swap(names);
    // 逐项采用表中的编号，缺失的条目无法从旧位图补出。
    for (auto i = temp_names.begin(); i != temp_names.end(); ++i) {
      // 插入时断言编号在一至六十三之间，再设置对应位并恢复名称。
      insert(Feature(i->first, i->second));
    }
  } else {
    // 新格式已有正确特性位，只需补回内存保留位。
    mask |= 1;
  }
}

void CompatSet::FeatureSet::dump(ceph::Formatter *f) const {
  for (auto p = names.cbegin(); p != names.cend(); ++p) {
    char s[18];
    snprintf(s, sizeof(s), "feature_%llu", (unsigned long long)p->first);
    f->dump_string(s, p->second);
  }
}

std::ostream& CompatSet::printlite(std::ostream& o) const {
  o << "{c=[" << std::hex << compat.mask << "]";
  o << ",r=[" << std::hex << ro_compat.mask << "]";
  o << ",i=[" << std::hex << incompat.mask << "]}";
  o << std::dec;
  return o;
}

// 三组特性共用一条缓冲链，读端依靠固定顺序区分类别。
void CompatSet::encode(ceph::buffer::list& bl) const {
  // 先写缺失时仍允许读写的特性。
  compat.encode(bl);
  // 再写缺失时只允许读取的特性。
  ro_compat.encode(bl);
  // 最后写入读端必须支持的特性。
  incompat.encode(bl);
}

// 顺序推进调用方的迭代器，三组解码完成后才能比较能力。
void CompatSet::decode(ceph::buffer::list::const_iterator& bl) {
  // 普通兼容组也参与完整比较，不能因不影响可写性而跳读。
  compat.decode(bl);
  // 写端还必须支持本组列出的每项特性。
  ro_compat.decode(bl);
  // 可读性检查用最后一组排除无法解释的格式。
  incompat.decode(bl);
}

void CompatSet::dump(ceph::Formatter *f) const {
  f->open_object_section("compat");
  compat.dump(f);
  f->close_section();
  f->open_object_section("ro_compat");
  ro_compat.dump(f);
  f->close_section();
  f->open_object_section("incompat");
  incompat.dump(f);
  f->close_section();
}

std::list<CompatSet> CompatSet::generate_test_instances() {
  std::list<CompatSet> o;
  o.emplace_back();
  o.emplace_back();
  o.back().compat.insert(Feature(1, "one"));
  o.back().compat.insert(Feature(2, "two"));
  o.back().ro_compat.insert(Feature(4, "four"));
  o.back().incompat.insert(Feature(3, "three"));
  return o;
}

std::ostream& operator<<(std::ostream& out, const CompatSet::Feature& f)
{
  return out << "F(" << f.id << ", \"" << f.name << "\")";
}

std::ostream& operator<<(std::ostream& out, const CompatSet::FeatureSet& fs)
{
  return out << fs.names;
}

std::ostream& operator<<(std::ostream& out, const CompatSet& compat)
{
  return out << "compat=" << compat.compat
	     << ",rocompat=" << compat.ro_compat
	     << ",incompat=" << compat.incompat;
}
