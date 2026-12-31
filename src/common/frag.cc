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

#include "include/frag.h"
#include "include/container_ios.h"
#include "common/debug.h"
#include "common/Formatter.h"
#include "common/StackStringStream.h"

#include <boost/endian/conversion.hpp>
#include <fmt/format.h>

#include <iomanip> // for std::hex, std::setw(), std::setfill()
#include <iostream>
#include <sstream>

// 从十六进制分片值和十进制前缀位数构造目录分片。
bool frag_t::parse(const char *s) {
  int pvalue, pbits;
  int r = sscanf(s, "%x/%d", &pvalue, &pbits);
  // 只有两项都读到才覆盖原值，此处没有单独校验位数范围或尾随字符。
  if (r == 2) {
    *this = frag_t(pvalue, pbits);
    return true;
  }
  return false;
}

// 将前缀位数和分片值作为一个三十二位编码写入缓冲区。
void frag_t::encode(ceph::buffer::list& bl) const {
  ceph::encode(_enc, bl);
}

// 读取打包的分片值和位数，兼容历史数据中可能颠倒的字节序。
void frag_t::decode(ceph::buffer::list::const_iterator& p) {
  ceph::decode(_enc, p);
  // 位数超过二十四或掩码外有非零位才尝试纠正，合法原值优先保留。
  if (!is_frag_valid()) {
    /* Oops, did this get encoded as big-endian?
     * See: https://tracker.ceph.com/issues/73792
     */
    // 先将整个编码反转到候选对象，避免未校验就接受替代值。
    auto nfg = frag_t(boost::endian::endian_reverse(_enc));
    // 交换后仍须满足相同的位数和掩码约束。
    if (nfg.is_frag_valid()) {
      std::cerr << "correcting byte swapped frag_t(0x" << std::hex << std::setfill('0') << std::setw(8) << _enc
                << ") to frag_t(0x" << std::hex << std::setfill('0') << std::setw(8) << nfg._enc << ")"
                << " aka " << nfg
                << std::endl;
      // 只有候选分片有效时才替换已读入的编码。
      _enc = nfg._enc;
    } else {
      // 两种字节序都不合法，保留原始编码供上层定位损坏输入。
      CachedStackStringStream css;
      *css << "Invalid frag_t(0x" << std::hex << std::setfill('0') << std::setw(8) << _enc << ")";
      // 以缓冲区异常中断外层解码，迭代器已经读过这个分片。
      throw ceph::buffer::malformed_input(css->str());
    }
  }

}

void frag_t::dump(ceph::Formatter *f) const {
  f->dump_unsigned("value", value());
  f->dump_unsigned("bits", bits());
}

std::list<frag_t> frag_t::generate_test_instances() {
  std::list<frag_t> ls;
  ls.emplace_back();
  ls.push_back(frag_t((1<<22), 2));
  ls.push_back(frag_t((1<<21), 3));
  return ls;
}

std::ostream& operator<<(std::ostream& out, const frag_t& hb)
{
  //out << std::hex << hb.value() << std::dec << "/" << hb.bits() << '=';
  if (auto b = hb.bits(); b > 0) {
    auto v = hb.value() >> hb.mask_shift();
    return out << fmt::format("{0:0{1}b}*", v, b);
  } else {
    return out << '*';
  }
}

// 调整目录分片树，使调用方指定的范围恰好对应一个叶子。
bool fragtree_t::force_to_leaf(CephContext *cct, frag_t x) {
  // 已是叶子时树没有变化，返回假表示无需调整。
  if (is_leaf(x))
    return false;

  lgeneric_dout(cct, 10) << "force_to_leaf " << x << " on " << _splits << dendl;

  // 找到包含目标的现有分支或叶子，可能正好就是目标本身。
  frag_t parent = get_branch_or_leaf(x);
  // 包含目标的节点不能比目标拥有更长的前缀。
  ceph_assert(parent.bits() <= x.bits());
  lgeneric_dout(cct, 10) << "parent is " << parent << dendl;

  // do we need to split from parent to x?
  // 现有节点比目标粗时，需要补出目标所在的那一级。
  if (parent.bits() < x.bits()) {
    // 差值是要补的前缀位数，补一位会把覆盖范围一分为二。
    int spread = x.bits() - parent.bits();
    // 读取父节点当前的分裂位数，零表示尚未分裂。
    int nb = get_split(parent);
    lgeneric_dout(cct, 10) << "spread " << spread << ", parent splits by " << nb << dendl;
    // 父节点还是叶子时一次拆到目标深度即可。
    if (nb == 0) {
	// easy: split parent (a leaf) by the difference
	lgeneric_dout(cct, 10) << "splitting parent " << parent << " by spread " << spread << dendl;
	// 同时生成目标及同层其他范围，保持父节点原有的覆盖范围。
	split(parent, spread);
	// 此路径没有旧子树需要折叠，核实目标已经成为叶子即可返回。
	ceph_assert(is_leaf(x));
	return true;
    }
    // 现有分裂跨过目标深度时，才需要把一次分裂改成两级。
    ceph_assert(nb > spread);
    
    // add an intermediary split
    // 移除原分裂点并关闭自动简化，避免中间结构被提前合并。
    merge(parent, nb, false);
    // 先按差值拆出目标所在层，使目标成为可单独操作的节点。
    split(parent, spread, false);

    frag_vec_t subs;
    // 枚举新层的所有前缀，连目标之外的范围也需接回原来的下一层。
    parent.split(spread, subs);
    for (auto& frag : subs) {
	lgeneric_dout(cct, 10) << "splitting intermediate " << frag << " by " << (nb-spread) << dendl;
	// 每个中间节点补足剩余位数，两级合计仍为原分裂深度。
	split(frag, nb - spread, false);
    }
  }

  // x is now a leaf or split.  
  // hoover up any children.
  // 接下来只折叠目标覆盖的子树，其他中间节点保留原先的细分范围。
  frag_vec_t s;
  s.push_back(x);
  // 用后进先出的待办列表逐个清除分裂点，直到目标下再无分支。
  while (!s.empty()) {
    frag_t t = s.back();
    s.pop_back();
    // 先记住当前分裂位数，删除分裂点后无法再从树中查到它。
    int nb = get_split(t);
    // 叶子没有下级需要排队，只有分支才继续展开。
    if (nb) {
	lgeneric_dout(cct, 10) << "merging child " << t << " by " << nb << dendl;
	// 仅移除当前分裂记录，禁止顺带简化其上层结构。
	merge(t, nb, false);    // merge this point, and
	// 用刚保存的位数重建直接子节点列表，以便继续清理更深的分裂点。
	t.split(nb, s);         // queue up children
    }
  }

  lgeneric_dout(cct, 10) << "force_to_leaf done" << dendl;
  // 返回前确认目标已是叶子，客户端据此清理失效的分片路由。
  ceph_assert(is_leaf(x));
  return true;
}

// 常规编码连同映射项数保存分裂点，叶子可以由分裂关系推导。
void fragtree_t::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  encode(_splits, bl);
}

// 由容器解码器读取项数并恢复分片到分裂位数的映射。
void fragtree_t::decode(ceph::buffer::list::const_iterator& p) {
  using ceph::decode;
  decode(_splits, p);
}

// 无头格式省略项数，外层必须另行记录有多少对字段。
void fragtree_t::encode_nohead(ceph::buffer::list& bl) const {
  using ceph::encode;
  // 按映射迭代顺序逐项写出，接收端按同样的键值顺序读取。
  for (compact_map<frag_t,int32_t>::const_iterator p = _splits.begin();
       p != _splits.end();
       ++p) {
    // 每项先写分片编码，再写分裂位数，位数为二时对应四个子片。
    encode(p->first, bl);
    encode(p->second, bl);
  }
}

// 按外层提供的记录条数恢复无头映射，参数单位为键值对。
void fragtree_t::decode_nohead(int n, ceph::buffer::list::const_iterator& p) {
  using ceph::decode;
  // 先丢弃旧树，途中解码失败时这里不会恢复原映射。
  _splits.clear();
  // 每轮消耗一个分片及其分裂位数，读满指定项数即停。
  while (n-- > 0) {
    frag_t f;
    decode(f, p);
    // 直接写入以分片为键的槽位，重复键会覆盖此前读入的值。
    decode(_splits[f], p);
  }
}

void fragtree_t::print(std::ostream& out) {
  out << "fragtree_t(";
  frag_vec_t s;
  s.push_back(frag_t());
  while (!s.empty()) {
    frag_t t = s.back();
    s.pop_back();
    // newline + indent?
    if (t.bits()) {
	out << std::endl;
	for (unsigned i=0; i<t.bits(); i++) out << ' ';
    }
    int nb = get_split(t);
    if (nb) {
	out << t << " %" << nb;
	t.split(nb, s);   // queue up children
    } else {
	out << t;
    }
  }
  out << ")";
}

void fragtree_t::dump(ceph::Formatter *f) const {
  f->open_array_section("splits");
  for (auto p = _splits.begin(); p != _splits.end(); ++p) {
    f->open_object_section("split");
    std::ostringstream frag_str;
    frag_str << p->first;
    f->dump_string("frag", frag_str.str());
    f->dump_int("children", p->second);
    f->close_section(); // split
  }
  f->close_section(); // splits
}

std::list<fragtree_t> fragtree_t::generate_test_instances() {
  std::list<fragtree_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  return ls;
}

std::ostream& operator<<(std::ostream& out, const fragtree_t& ft)
{
  out << "fragtree_t(";
  
  for (compact_map<frag_t,int32_t>::const_iterator p = ft._splits.begin();
       p != ft._splits.end();
       ++p) {
    if (p != ft._splits.begin())
      out << " ";
    out << p->first << "^" << p->second;
  }
  return out << ")";
}

// 将完整的二叉兄弟对折叠为父片，保持集合所覆盖的哈希范围。
void fragset_t::simplify() {
  auto it = _set.begin();
  // 遍历已收集的分片，合并后从父片继续尝试向上收缩。
  while (it != _set.end()) {
    // 根片没有兄弟，非根片也必须等另一半在集合中才能折叠。
    if (!it->is_root() &&
	_set.count(it->get_sibling())) {
	  // 先删除另一半，当前迭代器仍可用于求父片。
	  _set.erase(it->get_sibling());
	  // 插入结果即使指向已有父片，也可作为下一轮检查位置。
	  auto ret = _set.insert(it->parent());
	  // 父片已经覆盖两半，可以删除当前片并放弃原迭代器。
	  _set.erase(it);
	  // 立即检查父片能否再合并，避免遗漏排在当前位置之前的新键。
	  it = ret.first;
	} else {
	  // 本片不能合并时才顺序前进。
	  ++it;
	}
  }
}

// 按当前集合写出分片，编码过程不会额外调用简化逻辑。
void fragset_t::encode(ceph::buffer::list& bl) const {
  ceph::encode(_set, bl);
}

// 从缓冲区恢复分片集合，是否继续合并由调用方决定。
void fragset_t::decode(ceph::buffer::list::const_iterator& p) {
  ceph::decode(_set, p);
}

std::ostream& operator<<(std::ostream& out, const fragset_t& fs) 
{
  return out << "fragset_t(" << fs.get() << ")";
}
