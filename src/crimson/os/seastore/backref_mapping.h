// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/btree/btree_types.h"
#include "crimson/os/seastore/backref/backref_tree_node.h"

namespace crimson::os::seastore {

// 封装反向树中的一条映射，供段回收从物理起址追查可能仍存活的区间。
class BackrefMapping {
  // 通过侵入式引用计数持有游标，游标再持有叶节点引用。
  using BackrefCursorRef = backref::BackrefCursorRef;
  // 游标只借用缓存和事务，持有叶节点不会延长原事务的生命周期。
  BackrefCursorRef cursor;

  // 接管树迭代器生成的游标，后续直接从叶节点读取映射值。
  BackrefMapping(BackrefCursorRef cursor)
      : cursor(std::move(cursor)) {}

public:
  // 反向树管理器在查到条目或插入成功后，用对应位置构造返回值。
  static BackrefMapping create(BackrefCursorRef cursor) {
    // 将游标引用移入结果，保留定位时记录的叶节点修改计数。
    return BackrefMapping(std::move(cursor));
  }

  // 默认构造的空对象须先接收有效映射，才能查询或更换事务。
  BackrefMapping() = default;

  // 禁止复制映射，换绑事务时会移走原游标中的叶节点引用和迭代器。
  BackrefMapping(const BackrefMapping &) = delete;
  // 移动构造把游标交给接收方，源对象随即为空。
  BackrefMapping(BackrefMapping &&) = default;

  // 赋值也禁止复制，避免两个映射共用同一个可被移空的游标。
  BackrefMapping &operator=(const BackrefMapping &) = delete;
  // 移动赋值释放目标原持有的引用并接管传入的游标。
  BackrefMapping &operator=(BackrefMapping &&) = default;

  // 析构只放下游标引用，反向树中的条目仍由管理器维护。
  ~BackrefMapping() = default;

  // 判断当前事务能否继续使用保存的叶节点位置。
  bool is_viewable() const {
    // 空对象不能用此方法探测是否已有映射。
    assert(cursor);
    // 叶节点失效或修改计数变化时直接返回假，否则再检查事务可见性。
    return cursor->is_viewable();
  }

  // 返回映射覆盖的字节数，回收时与物理起址一起界定候选区间。
  extent_len_t get_length() const {
    assert(cursor);
    // 底层要求游标可见且未到叶尾，读取的是条目长度。
    return cursor->get_length();
  }

  // 返回反向映射的逻辑地址，供回收路径核对逻辑区间是否仍指向原物理位置。
  laddr_t get_val() const {
    assert(cursor);
    // 从当前可见的叶条目取值，跨事务使用前要先换绑游标。
    return cursor->get_laddr();
  }

  // 返回区间的绝对物理起址，段回收据此剔除从扫描起点之前跨入的首项。
  paddr_t get_key() const {
    assert(cursor);
    // 直接读取游标保存的键，取得地址本身不能证明区间仍存活。
    return cursor->get_paddr();
  }

  // 返回被映射区间的类型，供事务管理器选择存活性检查路径。
  extent_types_t get_type() const {
    assert(cursor);
    // 类型取自叶条目的值，区别于承载该条目的反向树叶节点类型。
    return cursor->get_type();
  }

  // 段回收把读事务的查询结果交给写事务后，须在读取条目值前换用写事务。
  void renew_cursor(Transaction &t) {
    // 沿用缓存、叶节点、修改计数和迭代位置替换旧游标，不重新查树或修复失效位置。
    cursor.reset(cursor->renew_cursor(t));
  }
};

// 范围查询按物理键顺序收集与查询区间相交的映射，首项起址可能小于查询下界。
using backref_mapping_list_t = std::list<BackrefMapping>;

} // namespace crimson::os::seastore
