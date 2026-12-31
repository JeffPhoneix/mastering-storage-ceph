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

#ifndef CEPH_FRAG_H
#define CEPH_FRAG_H

#include <boost/container/small_vector.hpp>

#include <iosfwd>
#include <list>
#include <set>

#include <stdint.h>

#include "buffer.h"
#include "compact_map.h"

#include "ceph_frag.h"
#include "include/encoding.h"
#include "include/ceph_assert.h"

namespace ceph { class Formatter; }

/*
 * 
 * the goal here is to use a binary split strategy to partition a namespace.  
 * frag_t represents a particular fragment.  bits() tells you the size of the
 * fragment, and value() it's name.  this is roughly analogous to an ip address
 * and netmask.
 * 
 * fragtree_t represents an entire namespace and it's partition.  it essentially 
 * tells you where fragments are split into other fragments, and by how much 
 * (i.e. by how many bits, resulting in a power of 2 number of child fragments).
 * 
 * this vaguely resembles a btree, in that when a fragment becomes large or small
 * we can split or merge, except that there is no guarantee of being balanced.
 *
 * presumably we are partitioning the output of a (perhaps specialized) hash 
 * function.
 */

/**
 * frag_t
 *
 * description of an individual fragment.  that is, a particular piece
 * of the overall namespace.
 *
 * this is conceptually analogous to an ip address and netmask.
 *
 * a value v falls "within" fragment f iff (v & f.mask()) == f.value().
 *
 * we write it as v/b, where v is a value and b is the number of bits.
 * 0/0 (bits==0) corresponds to the entire namespace.  if we bisect that,
 * we get 0/1 and 1/1.  quartering gives us 0/2, 1/2, 2/2, 3/2.  and so on.
 *
 * this makes the right most bit of v the "most significant", which is the 
 * opposite of what we usually see.
 */

/*
 * TODO:
 *  - get_first_child(), next_sibling(int parent_bits) to make (possibly partial) 
 *    iteration efficient (see, e.g., try_assimilate_children()
 *  - rework frag_t so that we mask the left-most (most significant) bits instead of
 *    the right-most (least significant) bits.  just because it's more intuitive, and
 *    matches the network/netmask concept.
 */

// 目录分片由哈希前缀和长度确定，实际取低二十四位中的高位，方向以 ceph_frag_make 为准。
class frag_t {
  /*
   * encoding is dictated by frag_* functions in ceph_fs.h.  use those
   * helpers _exclusively_.
   */
public:
  // 高八位存前缀长度，低二十四位存对齐后的前缀值。
  using _frag_t = uint32_t;
  
  // 默认编码为零，根分片覆盖全部哈希值。
  frag_t() = default;
  // 从值和位数构造时清掉前缀以外的位，调用者须保证长度不超过二十四。
  frag_t(unsigned v, unsigned b) : _enc(ceph_frag_make(b, v)) { }
  // 单参数接收完整编码，保留长度和未校验的原始位。
  frag_t(_frag_t e) : _enc(e) { }

  // constructors
  // 用已有编码覆盖分片，外部输入仍需单独检查合法性。
  void from_unsigned(unsigned e) { _enc = e; }
  
  // accessors
  // 取出低二十四位，前缀仍在原位，便于直接和掩码结果比较。
  unsigned value() const { return ceph_frag_value(_enc); }
  // 前缀越长，分片覆盖的哈希范围越小。
  unsigned bits() const { return ceph_frag_bits(_enc); }
  // 掩码只保留用于路由的前缀位。
  unsigned mask() const { return ceph_frag_mask(_enc); }
  // 右移这个位数可把有效前缀移到最低位。
  unsigned mask_shift() const { return ceph_frag_mask_shift(_enc); }

  // 转成整数时连同长度一起返回，不能当成纯前缀值排序。
  operator _frag_t() const { return _enc; }

  // 解码器用此检查决定是否尝试颠倒字节序。
  bool is_frag_valid() const {
    // 先排除过长前缀，避免计算掩码时移位量越界。
    if (bits() > 24) {
      /* bits must be in range [0,24] */
      return false;
    // 同一前缀只允许一种编码，未参与匹配的低位必须清零。
    } else if ((value() & ~mask()) != 0) {
      /* unused bits must be 0 */
      return false;
    } else {
      return true;
    }
  }

  // tests
  // 哈希值只需在本分片掩码覆盖的位上匹配。
  bool contains(unsigned v) const { return ceph_frag_contains_value(_enc, v); }
  // 子分片还必须至少同样具体，相同分片也满足包含关系。
  bool contains(frag_t sub) const { return ceph_frag_contains_frag(_enc, sub._enc); }
  // 合法编码中只有根不限制任何哈希位。
  bool is_root() const { return bits() == 0; }
  // 每次只退一位，所得前缀可能被树中的多位分裂跳过。
  frag_t parent() const {
    // 根没有父分片，不能继续缩短前缀。
    ceph_assert(bits() > 0);
    return frag_t(ceph_frag_parent(_enc));
  }

  // splitting
  // 在当前前缀后追加编号的 nb 位，总长度须由调用者限制在二十四位内。
  frag_t make_child(int i, int nb) const {
    // 编号从零开始，上界由本次新增的位数决定。
    ceph_assert(i < (1<<nb));
    return frag_t(ceph_frag_make_child(_enc, nb, i));
  }
  // 把所有等宽子分片追加到调用者的容器，不修改分裂树。
  template<typename T>
  void split(int nb, T& fragments) const {
    // 至少增加一位才能让向下遍历取得进展。
    ceph_assert(nb > 0);
    // 新增 nb 位共有二的 nb 次方种组合。
    unsigned nway = 1 << nb;
    // 按编号递增生成子分片，若用作栈则最后一个先被取出。
    for (unsigned i=0; i<nway; i++) 
      fragments.push_back(make_child(i, nb));
  }

  // binary splitting
  // 二分时在前缀末尾补零得到左半区。
  frag_t left_child() const { return frag_t(ceph_frag_left_child(_enc)); }
  // 在同一位置补一得到右半区。
  frag_t right_child() const { return frag_t(ceph_frag_right_child(_enc)); }

  // 非根分片最后一个有效位为零时位于左侧。
  bool is_left() const { return ceph_frag_is_left_child(_enc); }
  // 底层把掩码结果与整数一比较，前缀不足二十四位时置位也不会返回真。
  bool is_right() const { return ceph_frag_is_right_child(_enc); }
  // 翻转最后一个有效位得到同一二分父区间内的另一半。
  frag_t get_sibling() const {
    // 根已覆盖整个空间，没有兄弟可取。
    ceph_assert(!is_root());
    return frag_t(ceph_frag_sibling(_enc));
  }

  // sequencing
  // 前缀全零时从哈希空间的起点开始。
  bool is_leftmost() const { return ceph_frag_is_leftmost(_enc); }
  // 有效位全为一时达到当前深度的末端。
  bool is_rightmost() const { return ceph_frag_is_rightmost(_enc); }
  // 按当前宽度前进一个区间，结果未必是分裂树中的叶子。
  frag_t next() const {
    // 末端再前进会越出当前深度的编号范围。
    ceph_assert(!is_rightmost());
    return frag_t(ceph_frag_next(_enc));
  }

  // parse
  // 按十六进制值和十进制位数读取，两项未读齐时保留原分片。
  bool parse(const char *s);

  // 把长度和前缀合成的单个整数写入缓冲链。
  void encode(ceph::buffer::list& bl) const;
  // 原编码无效时尝试交换字节序，仍无效则抛出 malformed_input。
  void decode(ceph::buffer::list::const_iterator& p);

  void dump(ceph::Formatter *f) const;

  static std::list<frag_t> generate_test_instances() ;

  // 有序容器先按区间起点排列，避免编码高位的长度主导顺序。
  bool operator<(const frag_t& b) const
  {
    if (value() != b.value())
      return value() < b.value();
    else
      // 起点相同时短前缀排在它覆盖的长前缀之前。
      return bits() < b.bits();
  }
private:
  // 只存一份打包值，零同时表示长度和前缀均为零。
  _frag_t _enc = 0;
};
// 让容器编码器按单个分片的格式读写元素。
WRITE_CLASS_ENCODER(frag_t)

std::ostream& operator<<(std::ostream& out, const frag_t& hb);

// 常见的小规模分裂可在容器内直接存放四个分片，更多时再扩容。
using frag_vec_t = boost::container::small_vector<frag_t, 4>;

/**
 * fragtree_t -- partition an entire namespace into one or more frag_t's. 
 */
// 只记录内部节点，查找时从根按每个节点指定的位数向下展开。
class fragtree_t {
  // pairs <f, b>:
  //  frag_t f is split by b bits.
  //  if child frag_t does not appear, it is not split.
public:
  // 键为分裂点，值为这一步新增的位数，叶子无需单独占用表项。
  compact_map<frag_t,int32_t> _splits;

public:
  // -------------
  // basics
  // 一次交换两棵树的全部分裂记录，无需重新枚举叶子。
  void swap(fragtree_t& other) {
    _splits.swap(other._splits);
  }
  // 移除所有分裂后，整个目录重新由根叶子覆盖。
  void clear() {
    _splits.clear();
  }

  // -------------
  // accessors
  // 空表表示目录尚未分裂，仍然可以定位哈希值。
  bool empty() const { 
    return _splits.empty();
  }
  // 精确查找该前缀的分裂宽度，零也可能表示这个前缀根本不在树上。
  int get_split(const frag_t hb) const {
    compact_map<frag_t,int32_t>::const_iterator p = _splits.find(hb);
    // 未记录时不创建条目，遍历者据此停止展开已知节点。
    if (p == _splits.end())
      return 0;
    else
      return p->second;
  }

  
  // 验证指定前缀本身恰好是一个叶子。
  bool is_leaf(frag_t x) const {
    frag_vec_t s;
    // 从实际树结构枚举完全落在查询范围内的叶子。
    get_leaves_under(x, s);
    //generic_dout(10) << "is_leaf(" << x << ") -> " << ls << dendl;
    // 同时检查数量和前缀，排除被更大叶子覆盖或已经细分的情况。
    return s.size() == 1 && s.front() == x;
  }

  /**
   * get_leaves -- list all leaves
   */
  // 根是任意树都可用的遍历起点，结果追加到已有容器。
  template<typename T>
  void get_leaves(T& c) const {
    return get_leaves_under_split(frag_t(), c);
  }

  /**
   * get_leaves_under_split -- list all leaves under a known split point (or root)
   */
  // 起点须为树中已知节点，否则查不到分裂记录时会把它当作叶子。
  template<typename T>
  void get_leaves_under_split(frag_t under, T& c) const {
    frag_vec_t s;
    // 用局部栈保存待访问分片，避免递归占用调用栈。
    s.push_back(under);
    // 每轮弹出一个节点，直到所有后代都已访问。
    while (!s.empty()) {
      frag_t t = s.back();
      s.pop_back();
      // 按当前节点自己的分裂宽度决定下一层的深度。
      int nb = get_split(t);
      if (nb) 
	// 内部节点只把子分片压栈，自身不进入结果。
	t.split(nb, s);   // queue up children
      else
	// 仅把无法再细分的节点交给调用者。
	c.push_back(t);  // not spit, it's a leaf.
    }
  }

  /**
   * get_branch -- get branch point at OR above frag @a x
   *  - may be @a x itself, if @a x is a split
   *  - may be root (frag_t())
   */
  // 从查询前缀本身开始寻找最近的分裂点。
  frag_t get_branch(frag_t x) const {
    while (1) {
      // 即使整棵树没有分裂，也能在根终止。
      if (x == frag_t()) return x;  // root
      // 当前前缀已有记录时无需继续向上查。
      if (get_split(x)) return x;   // found it!
      // 逐位回退，越过多位分裂中未单独建节点的前缀。
      x = x.parent();
    }
  }

  /**
   * get_branch_above -- get a branch point above frag @a x
   *  - may be root (frag_t())
   *  - may NOT be @a x, even if @a x is a split.
   */
  // 查找可吸收本次变更的上层分裂点，根作为回退结果。
  frag_t get_branch_above(frag_t x) const {
    while (1) {
      // 根没有更高一层，直接返回以免继续取父节点。
      if (x == frag_t()) return x;  // root
      // 先退一位再查，排除非根的查询节点自身。
      x = x.parent();
      if (get_split(x)) return x;   // found it!
    }
  }


  /**
   * get_branch_or_leaf -- get branch or leaf point parent for frag @a x
   *  - may be @a x itself, if @a x is a split or leaf
   *  - may be root (frag_t())
   */
  // 找到覆盖查询范围的最近实际节点，供局部遍历和强制调整使用。
  frag_t get_branch_or_leaf(frag_t x) const {
    // 先定位不比查询前缀更长的最近分裂点或根。
    frag_t branch = get_branch(x);
    int nb = get_split(branch);
    // 若下一层仍能完整覆盖查询范围，就可直接定位到对应子节点。
    if (nb > 0 &&                                  // if branch is a split, and
	branch.bits() + nb <= x.bits())            // one of the children is or contains x 
      // 按该层总位数截取查询前缀，更近的分裂点已在向上查找时排除。
      return frag_t(x.value(), branch.bits()+nb);  // then return that child (it's a leaf)
    else
      // 多位分裂跨过查询深度时，必须留在上层检查多个子区间。
      return branch;
  }

  /**
   * get_leaves_under(x, ls) -- search for any leaves fully contained by x
   */
  // 任意查询前缀都可作为范围，只收集完全包含在其中的叶子。
  template<typename T>
  void get_leaves_under(frag_t x, T& c) const {
    frag_vec_t s;
    // 从覆盖查询范围的节点开始，省去扫描无关的上层分支。
    s.push_back(get_branch_or_leaf(x));
    // 深度优先展开候选节点，使用独立的栈保存尚未检查的兄弟。
    while (!s.empty()) {
      frag_t t = s.back();
      s.pop_back();
      // 节点已足够具体却不匹配前缀时，整个子树都可跳过。
      if (t.bits() >= x.bits() &&    // if t is more specific than x, and
	  !x.contains(t))            // x does not contain t,
	continue;         // then skip
      int nb = get_split(t);
      // 较浅的分裂点仍可能包含目标，需要继续展开。
      if (nb) 
	t.split(nb, s);   // queue up children
      // 覆盖查询范围的大叶子不能作为范围内的叶子返回。
      else if (x.contains(t))
	c.push_back(t);  // not spit, it's a leaf.
    }
  }

  /**
   * contains(fg) -- does fragtree contain the specific frag @a x
   */
  // 这里要求精确命中叶子，祖先覆盖和内部节点都不算命中。
  bool contains(frag_t x) const {
    frag_vec_t s;
    // 从最近分裂点出发，验证目标能否沿实际分裂路径到达。
    s.push_back(get_branch(x));
    // 逐个弹出候选，发现确切结果即可提前结束。
    while (!s.empty()) {
      frag_t t = s.back();
      s.pop_back();
      // 已越过查询深度且前缀不符的分支不可能再命中。
      if (t.bits() >= x.bits() &&  // if t is more specific than x, and
	  !x.contains(t))          // x does not contain t,
	continue;         // then skip 
      int nb = get_split(t);
      if (nb) {
	// 命中分裂点说明该区间已交给多个后代负责。
	if (t == x) return false;  // it's split.
	// 尚未命中时把所有直接子节点列入候选。
	t.split(nb, s);   // queue up children
      } else {
	// 到达未分裂节点后仍须核对完整编码。
	if (t == x) return true;   // it's there.
      }
    }
    // 候选耗尽也没有找到与目标完全相同的叶子。
    return false;
  }

  /** 
   * operator[] -- map a (hash?) value to a frag
   */
  // 客户端用目录项哈希定位叶子，再以叶子为键查找负责的 MDS。
  frag_t operator[](unsigned v) const {
    // 从覆盖全部哈希值的根开始。
    frag_t t;
    while (1) {
      // 每轮选出的区间都必须继续覆盖原哈希值。
      ceph_assert(t.contains(v));
      int nb = get_split(t);

      // is this a leaf?
      // 到达未分裂节点后即可返回，空树在第一轮就返回根。
      if (nb == 0) return t;  // done.
      
      // pick appropriate child fragment.
      // 本层可能一次消耗多位，需检查相应数量的子区间。
      unsigned nway = 1 << nb;
      unsigned i;
      // 子区间互不重叠，找到包含目标的一个后就转入下一层。
      for (i=0; i<nway; i++) {
	frag_t n = t.make_child(i, nb);
	if (n.contains(v)) {
	  // 缩小搜索范围，保留原哈希值供下一轮匹配。
	  t = n;
	  break;
	}
      }
      // 所有子区间应覆盖父区间，未命中说明分裂信息违反此前提。
      ceph_assert(i < nway);
    }
  }


  // ---------------
  // modifiers
  // 将现有叶子按 b 位展开，调用者负责给出合法的正分裂宽度。
  void split(frag_t x, int b, bool simplify=true) {
    // 拒绝覆盖已有分裂或在树外插入孤立分裂点。
    ceph_assert(is_leaf(x));
    // 写入新增位数后，后续查找会从这里继续向下。
    _splits[x] = b;
    
    // 调整中间层时可关闭简化，避免刚建好的层级被立即吸收。
    if (simplify)
      try_assimilate_children(get_branch_above(x));
  }
  // 撤销指定宽度的一次分裂，深层记录由调用者另行整理。
  void merge(frag_t x, int b, bool simplify=true) {
    ceph_assert(!is_leaf(x));
    // 旧宽度必须与待撤销的分裂一致。
    ceph_assert(_splits[x] == b);
    // 这里只删当前键，未递归删除其后代。
    _splits.erase(x);

    // 若允许简化，重新检查上层各个子区间能否统一表示。
    if (simplify)
      try_assimilate_children(get_branch_above(x));
  }

  /*
   * if all of a given split's children are identically split,
   * then the children can be assimilated.
   */
  // 把连续两层相同宽度的子分裂压成一步，叶子覆盖范围保持不变。
  void try_assimilate_children(frag_t x) {
    int nb = get_split(x);
    // 未分裂的节点没有下一层可吸收。
    if (!nb) return;
    frag_vec_t children;
    // 先列出所有直接子节点，检查结束前不改原表。
    x.split(nb, children);
    // 零表示还没有从首个子节点取得统一宽度。
    int childbits = 0;
    // 每个子节点都必须继续分裂相同的位数。
    for (auto& frag : children) {
      int cb = get_split(frag);
      // 任何一个叶子都会使合并后的深度改变，须保留原树。
      if (!cb) return;  // nope.
      // 宽度不同就无法用父节点的单个整数表示。
      if (childbits && cb != childbits) return;  // not the same
      childbits = cb;
    }
    // all children are split with childbits!
    // 全部通过后才删除中间层的分裂记录。
    for (auto& frag : children)
      _splits.erase(frag);
    // 父节点一次消耗两层的位数，仍能直接到达原孙节点。
    _splits[x] += childbits;
  }

  // 已是目标叶子时返回假，否则调整上层分裂并清除目标以下的分裂。
  bool force_to_leaf(CephContext *cct, frag_t x);

  // encoding
  // 常规编码随映射写出条目数以及每个分裂点和宽度。
  void encode(ceph::buffer::list& bl) const;
  // 从带条目数的映射恢复树，叶子仍由分裂信息推导。
  void decode(ceph::buffer::list::const_iterator& p);
  // 外层已保存数量时只顺序写出分片和位数对。
  void encode_nohead(ceph::buffer::list& bl) const;
  // 先清空旧树再读 n 对记录，途中失败可能留下部分新条目。
  void decode_nohead(int n, ceph::buffer::list::const_iterator& p);

  void print(std::ostream& out);

  void dump(ceph::Formatter *f) const;

  static std::list<fragtree_t> generate_test_instances();
};
// 将分裂树注册为可直接在消息中编解码的类型。
WRITE_CLASS_ENCODER(fragtree_t)

// 比较实际分裂记录，覆盖相同叶子的不同层级表示可能不相等。
inline bool operator==(const fragtree_t& l, const fragtree_t& r) {
  return l._splits == r._splits;
}
// 任一分裂点或其宽度不同都会使两张表不等。
inline bool operator!=(const fragtree_t& l, const fragtree_t& r) {
  return l._splits != r._splits;
}

std::ostream& operator<<(std::ostream& out, const fragtree_t& ft);

/**
 * fragset_t -- a set of fragments
 */
// 用若干前缀表示覆盖区域，可把成对的兄弟折叠为父前缀。
class fragset_t {
  // 有序集合按分片编码对应的逻辑顺序去重。
  std::set<frag_t> _set;

public:
  // 返回内部集合的只读引用，生命周期受当前对象限制。
  const std::set<frag_t> &get() const { return _set; }
  // 从起点最小的已存前缀开始遍历。
  std::set<frag_t>::const_iterator begin() const { return _set.begin(); }
  // 尾后位置只作终止判断，不能解引用。
  std::set<frag_t>::const_iterator end() const { return _set.end(); }

  // 空集不覆盖任何分片，与没有分裂记录的树含义不同。
  bool empty() const { return _set.empty(); }

  // 查询是否存在一个已存前缀完整覆盖目标。
  bool contains(frag_t f) const {
    while (1) {
      // 先查自身，再查逐位缩短的祖先，兼容兄弟折叠后的表示。
      if (_set.count(f)) return true;
      // 根也未命中时已没有更大的候选区间。
      if (f.bits() == 0) return false;
      // 每轮去掉一位，最多回退到零位根。
      f = f.parent();
    }
  }

  // 清除全部已存前缀，后续覆盖查询均失败。
  void clear() {
    _set.clear();
  }

  // 只插入并去重，批量插入后可由调用者统一简化。
  void insert_raw(frag_t f){
    _set.insert(f);
  }
  // 插入后立即检查能否用更短的父前缀表示同一范围。
  void insert(frag_t f) {
    _set.insert(f);
    // 折叠兄弟后还会继续检查新得到的父节点。
    simplify();
  }

  // 将同时存在的两个二分兄弟替换为其父分片。
  void simplify();

  // 按当前集合表示写出数量和分片，不额外执行折叠。
  void encode(ceph::buffer::list& bl) const;
  // 恢复编码中的分片集合，读取过程不主动调用简化逻辑。
  void decode(ceph::buffer::list::const_iterator& p);
};
// 让通用容器和消息复用集合的成员编解码。
WRITE_CLASS_ENCODER(fragset_t)


std::ostream& operator<<(std::ostream& out, const fragset_t& fs);

#endif
