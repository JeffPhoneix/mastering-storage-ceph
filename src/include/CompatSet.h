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

#ifndef CEPH_COMPATSET_H
#define CEPH_COMPATSET_H

#include <iosfwd>
#include <map>
#include <string>

#include "include/buffer.h"
#include "include/encoding.h"

namespace ceph { class Formatter; }

// 把实现支持的能力和磁盘要求表示成同一结构，比较时由调用方决定方向。
struct CompatSet {

  // 单个特性只携带所属类别内的编号和借用的名称。
  struct Feature {
    // 编号直接作为位移量，同一编号在三个类别中独立解释。
    uint64_t id;
    // 名称的底层字符至少要保持有效到插入集合时。
    std::string_view name;

    // 常量特性可直接引用字符串字面量，构造描述符时不复制字符。
    constexpr Feature(uint64_t _id, const std::string_view _name) : id(_id), name(_name) {}
  };

  // 每一类同时维护用于集合运算的位图和用于追溯缺项的名称表。
  class FeatureSet {
    // 内存中第零位恒置一，空集也如此，写入缓冲时才清除该位。
    uint64_t mask = 1;
    // 按编号持有名称副本，差集可以在原集合销毁后独立使用。
    std::map<uint64_t, std::string> names;

  public:
    // 外层直接对三组私有位图做包含判断，无须逐个比较字符串。
    friend struct CompatSet;
    friend class CephCompatSet_AllSet_Test;
    friend class CephCompatSet_other_Test;
    friend class CephCompatSet_merge_Test;
    friend std::ostream& operator<<(std::ostream& out, const CompatSet::FeatureSet& fs);
    friend std::ostream& operator<<(std::ostream& out, const CompatSet& compat);

    // 插入时须同时更新两种表示，重复编号只替换名称。
    void insert(const Feature& f) {
      // 零位留给旧编码识别，最高有效编号为 63。
      ceph_assert(f.id > 0);
      ceph_assert(f.id < 64);
      // 从无符号 64 位的数值一开始移位，保留已有特性。
      mask |= ((uint64_t)1<<f.id);
      // 在这里把视图复制到集合拥有的字符串中。
      names[f.id] = f.name;
    }

    // 按编号判断成员资格，同名但编号不同的特性互不匹配。
    bool contains(const Feature& f) const {
      return names.count(f.id);
    }
    // 已知编号时直接查表，查询不存在的键不会补出空名称。
    bool contains(uint64_t f) const {
      return names.count(f);
    }
    /**
     * Getter instead of using name[] to be const safe
     */
    // 返回表内字符串的视图，删除或改写该项后不能继续依赖原视图。
    std::string_view get_name(uint64_t const f) const noexcept {
      std::map<uint64_t, std::string>::const_iterator i = names.find(f);
      // 调用者须先确认编号存在，缺项会触发断言。
      ceph_assert(i != names.end());
      return i->second;
    }

    // 删除已有项时同步撤销对应位，避免后续比较仍报告支持。
    void remove(uint64_t f) {
      // 缺项直接略过，也不会对未经确认的编号做移位。
      if (names.count(f)) {
	names.erase(f);
	mask &= ~((uint64_t)1<<f);
      }
    }
    // 允许用名称不同但编号相同的描述符撤销特性。
    void remove(const Feature& f) {
      remove(f.id);
    }

    // 先写清除零位的掩码，再写编号到名称的映射。
    void encode(ceph::buffer::list& bl) const;
    // 读到最低位为一的旧格式时按名称表重建位图，否则只补回内存标记。
    void decode(ceph::buffer::list::const_iterator& bl);

    void dump(ceph::Formatter *f) const;
  };

  // These features have no impact on the read / write status
  // 缺少这一类仍可读写，但会影响完整特性比较。
  FeatureSet compat;
  // If any of these features are missing, read is possible ( as long
  // as no incompat feature is missing ) but it is not possible to write
  // 只有读取所需的特性齐全时，才用这一组决定能否写入。
  FeatureSet ro_compat;
  // If any of these features are missing, read or write is not possible
  // 读取就必须具备的特性，缺一项也不能继续写入。
  FeatureSet incompat;

  // 按类别复制三份集合，之后的合并只修改当前对象。
  CompatSet(FeatureSet& _compat, FeatureSet& _ro_compat, FeatureSet& _incompat) :
    compat(_compat), ro_compat(_ro_compat), incompat(_incompat) {}

  // 三组都从仅含保留位、没有名称的状态开始。
  CompatSet() : compat(), ro_compat(), incompat() { }


  /* does this filesystem implementation have the
     features required to read the other? */
  // 把当前对象当作实现，检查能否读取对方要求的格式。
  bool readable(CompatSet const& other) const {
    // 异或找出差异，再与对方相交，排除仅本端多出的位。
    return !((other.incompat.mask ^ incompat.mask) & other.incompat.mask);
  }

  /* does this filesystem implementation have the
     features required to write the other? */
  // 写入必须同时覆盖对方的两类强制要求。
  bool writeable(CompatSet const& other) const {
    // 读检查失败即短路，普通兼容项不参与写权限判断。
    return readable(other) &&
      !((other.ro_compat.mask ^ ro_compat.mask) & other.ro_compat.mask);
  }

  /* Compare this CompatSet to another.
   * CAREFULLY NOTE: This operation is NOT commutative.
   * a > b DOES NOT imply that b < a.
   * If returns:
   * 0: The CompatSets have the same feature set.
   * 1: This CompatSet's features are a strict superset of the other's.
   * -1: This CompatSet is missing at least one feature
   *     described in the other. It may still have more features, though.
   */
  // OSD 启动时用此结果判断是否完整支持超级块记录的特性。
  int compare(const CompatSet& other) const {
    // 三组位图都相等就返回零，同一编号下名称改变不算差异。
    if ((other.compat.mask == compat.mask) &&
	(other.ro_compat.mask == ro_compat.mask) &&
	(other.incompat.mask == incompat.mask)) return 0;
    //okay, they're not the same

    //if we're writeable we have a superset of theirs on incompat and ro_compat
    // 已排除相等情形，能写且普通兼容项也齐全才是严格超集。
    if (writeable(other) && !((other.compat.mask ^ compat.mask)
			      & other.compat.mask)) return 1;
    //if we make it here, we weren't writeable or had a difference compat set
    // 双方各缺一项时两个方向都返回负一，不能用它建立全序。
    return -1;
  }

  /* Get the features supported by other CompatSet but not this one,
   * as a CompatSet.
   */
  // 生成对方要求而本端缺少的清单，调用方向决定是报告缺失还是准备升级。
  CompatSet unsupported(const CompatSet& other) const {
    // 从空集开始，结果只保留缺项及其原类别。
    CompatSet diff;
    // 普通兼容项也要列出，以解释能写却未通过完整比较的情况。
    uint64_t other_compat =
      ((other.compat.mask ^ compat.mask) & other.compat.mask);
    // 单独计算只限制写入的缺项。
    uint64_t other_ro_compat =
      ((other.ro_compat.mask ^ ro_compat.mask) & other.ro_compat.mask);
    // 再找出阻止读取的缺项，不混用不同类别的同号位。
    uint64_t other_incompat =
      ((other.incompat.mask ^ incompat.mask) & other.incompat.mask);
    // 跳过保留位，逐位检查全部有效编号。
    for (int id = 1; id < 64; ++id) {
      uint64_t mask = (uint64_t)1 << id;
      // 位图命中后从对方取名，若表中缺键则 at 会抛出异常。
      if (mask & other_compat) {
	diff.compat.insert( Feature(id, other.compat.names.at(id)));
      }
      // 各类别独立判断，同一轮可以同时收录多项。
      if (mask & other_ro_compat) {
	diff.ro_compat.insert(Feature(id, other.ro_compat.names.at(id)));
      }
      // 保留阻止读写的类别，供升级路径按编号识别特殊格式。
      if (mask & other_incompat) {
	diff.incompat.insert( Feature(id, other.incompat.names.at(id)));
      }
    }
    // 两个输入均保持原样，调用方可在合并前保存这份差集。
    return diff;
  }
  
  /* Merge features supported by other CompatSet into this one.
   * Return: true if some features were merged
   */
  // 原地补齐对方独有的位，返回值只说明内存集合是否改变。
  bool merge(CompatSet const & other) {
    // 三组分别扣除已有位，避免用对方名称覆盖本地同号项。
    uint64_t other_compat =
      ((other.compat.mask ^ compat.mask) & other.compat.mask);
    uint64_t other_ro_compat =
      ((other.ro_compat.mask ^ ro_compat.mask) & other.ro_compat.mask);
    uint64_t other_incompat =
      ((other.incompat.mask ^ incompat.mask) & other.incompat.mask);
    // 没有任何新增位时，OSD 可跳过这次超级块升级写入。
    if (!other_compat && !other_ro_compat && !other_incompat)
      return false;
    // 按编号遍历差集，每次只向命中的类别复制名称。
    for (int id = 1; id < 64; ++id) {
      uint64_t mask = (uint64_t)1 << id;
      // 普通兼容项的新增也会使整个合并报告变化。
      if (mask & other_compat) {
	compat.insert( Feature(id, other.compat.get_name(id)));
      }
      // 保留只读兼容分类，使后续写检查能识别新增要求。
      if (mask & other_ro_compat) {
	ro_compat.insert(Feature(id, other.ro_compat.get_name(id)));
      }
      // 新增的强制读取要求会影响旧实现能否打开该格式。
      if (mask & other_incompat) {
	incompat.insert( Feature(id, other.incompat.get_name(id)));
      }
    }
    // 调用方仍须自行提交更新后的超级块，返回真不表示已落盘。
    return true;
  }

  std::ostream& printlite(std::ostream& o) const;

  // 固定按普通兼容、只读兼容、不兼容的顺序追加到同一缓冲链。
  void encode(ceph::buffer::list& bl) const;
  // 三类共用一个前移的迭代器，解码顺序必须与写入一致。
  void decode(ceph::buffer::list::const_iterator& bl);

  void dump(ceph::Formatter *f) const;

  static std::list<CompatSet> generate_test_instances();
};
// 让外层超级块的通用编解码调用转入上述成员函数。
WRITE_CLASS_ENCODER(CompatSet)

std::ostream& operator<<(std::ostream& out, const CompatSet::Feature& f);
std::ostream& operator<<(std::ostream& out, const CompatSet::FeatureSet& fs);
std::ostream& operator<<(std::ostream& out, const CompatSet& compat);

#endif
