// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank <info@inktank.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OSD_HITSET_H
#define CEPH_OSD_HITSET_H

#include <string_view>

#include <boost/scoped_ptr.hpp>

#include "include/encoding.h"
#include "common/hobject.h"

/**
 * generic container for a HitSet
 *
 * Encapsulate a HitSetImpl of any type.  Expose a generic interface
 * to users and wrap the encoded object with a type so that it can be
 * safely decoded later.
 */

// 主 PG 以一个实例记录一个时间窗，归档后换用新实例接收访问。
class HitSet {
public:
  // 参数和集合共用这些单字节类型编号，读取旧归档时仍按原编号分派。
  typedef enum {
    // 无实现时写入空类型，类型之后没有集合载荷。
    TYPE_NONE = 0,
    // 以对象哈希去重，碰撞会合并不同对象。
    TYPE_EXPLICIT_HASH = 1,
    // 以完整对象标识区分访问目标。
    TYPE_EXPLICIT_OBJECT = 2,
    // 用位表近似回答成员查询。
    TYPE_BLOOM = 3
  } impl_type_t;

  static std::string_view get_type_name(impl_type_t t) {
    switch (t) {
    case TYPE_NONE: return "none";
    case TYPE_EXPLICIT_HASH: return "explicit_hash";
    case TYPE_EXPLICIT_OBJECT: return "explicit_object";
    case TYPE_BLOOM: return "bloom";
    default: return "???";
    }
  }
  std::string_view get_type_name() const {
    if (impl)
      return get_type_name(impl->get_type());
    return get_type_name(TYPE_NONE);
  }

  // 各实现统一暴露成员查询和两种计数，便于主 PG 按同一路径轮换窗口。
  /// abstract interface for a HitSet implementation
  class Impl {
  public:
    // 返回与本实现载荷布局匹配的类型编号。
    virtual impl_type_t get_type() const = 0;
    // 指示本次插入后是否应尝试提前归档。
    virtual bool is_full() const = 0;
    // 记录一次访问，重试去重由持有请求的主 PG 负责。
    virtual void insert(const hobject_t& o) = 0;
    // 命中含义取决于键的精度，不能据此断定对象存在。
    virtual bool contains(const hobject_t& o) const = 0;
    // 统计所有插入，包括同一键的重复访问。
    virtual unsigned insert_count() const = 0;
    // 估算不同项数，供下一窗按时间比例推算容量。
    virtual unsigned approx_unique_insert_count() const = 0;
    // 仅写具体实现的状态，外层另写类型与封存标志。
    virtual void encode(ceph::buffer::list &bl) const = 0;
    // 从已越过类型标记的迭代器恢复实现状态。
    virtual void decode(ceph::buffer::list::const_iterator& p) = 0;
    virtual void dump(ceph::Formatter *f) const = 0;
    // 分配独立副本，调用者负责接管其生命周期。
    virtual Impl* clone() const = 0;
    // 默认无需整理，布隆实现可在此压缩位表。
    virtual void seal() {}
    // 允许外层通过基类指针销毁具体集合。
    virtual ~Impl() {}
  };

  // 独占本窗的实现，空指针只能用于允许空类型的操作。
  boost::scoped_ptr<Impl> impl;
  // 标记本实例是否已执行封存，不能据此判断归档事务已提交。
  bool sealed;

  // 将可复制的池配置与每个窗口不断变化的访问记录分开。
  class Params {
    /// create an Impl* of the given type
    // 按标签替换参数实现，未知编号返回失败。
    bool create_impl(impl_type_t t);

  public:
    // 具体参数可选择性提供载荷，显式集合只需标签。
    class Impl {
    public:
      // 参数类型同时决定主 PG 下一窗采用的集合类型。
      virtual impl_type_t get_type() const = 0;
      // 返回新分配的默认实现，调用者接管指针。
      virtual HitSet::Impl *get_new_impl() const = 0;
      // 无附加配置时不在标签后写入数据。
      virtual void encode(ceph::buffer::list &bl) const {}
      // 默认空载荷不消耗后续字段。
      virtual void decode(ceph::buffer::list::const_iterator& p) {}
      virtual void dump(ceph::Formatter *f) const {}
      virtual void dump_stream(std::ostream& o) const {}
      // 通过统一参数接口释放派生对象。
      virtual ~Impl() {}
    };

    // 默认没有配置，查询类型得到空类型。
    Params()  {}
    // 接管传入的具体配置，后续由成员指针释放。
    explicit Params(Impl *i) : impl(i) {}
    // 销毁包装对象时一并释放所持配置。
    virtual ~Params() {}

    // 独占参数副本，主 PG 可单独调整一窗的容量和误报率。
    boost::scoped_ptr<Params::Impl> impl;

    // 允许在尚未配置实现时判断是否启用命中记录。
    impl_type_t get_type() const {
      if (impl)
	return impl->get_type();
      // 无配置时让主 PG 走停用分支。
      return TYPE_NONE;
    }

    // 深拷贝池参数，按窗调整时不改动池配置。
    Params(const Params& o) noexcept;
    // 按源类型重建本地配置，空源会清空旧配置。
    const Params& operator=(const Params& o);

    // 写入类型标签及可选参数载荷。
    void encode(ceph::buffer::list &bl) const;
    // 根据流内标签恢复配置，无法识别时抛出格式异常。
    void decode(ceph::buffer::list::const_iterator& bl);
    void dump(ceph::Formatter *f) const;
    static std::list<HitSet::Params> generate_test_instances();

    friend std::ostream& operator<<(std::ostream& out, const HitSet::Params& p);
  };

  // 先创建无实现的容器，归档读取完成后才能查询成员。
  HitSet() : impl(NULL), sealed(false) {}
  // 接管已有实现并将窗口标为尚未封存。
  explicit HitSet(Impl *i) : impl(i), sealed(false) {}
  // 调用方应先排除禁用类型，再按配置创建活动窗口。
  explicit HitSet(const HitSet::Params& params);

  // 复制窗口时保持封存状态与实现内容一致。
  HitSet(const HitSet& o) {
    sealed = o.sealed;
    // 有实现时克隆底层数据，避免两个窗口共享可变集合。
    if (o.impl)
      impl.reset(o.impl->clone());
    // 空源没有可供克隆的载荷。
    else
      impl.reset(NULL);
  }
  // 赋值会替换原有记录及封存标记。
  const HitSet& operator=(const HitSet& o) {
    sealed = o.sealed;
    // 先克隆源，再由智能指针释放目标的旧实现。
    if (o.impl)
      impl.reset(o.impl->clone());
    // 即使源为空也要丢弃目标原有的访问记录。
    else
      impl.reset(NULL);
    return *this;
  }


  // 容量判断要求已装入实现，到期时间由主 PG 另行检查。
  bool is_full() const {
    return impl->is_full();
  }
  /// insert a hash into the set
  // 这里只转发插入，封存后停止写入依靠主 PG 切换窗口。
  void insert(const hobject_t& o) {
    impl->insert(o);
  }
  /// query whether a hash is in the set
  // 主 PG 在记录本次访问前查询，避免本次插入影响先前命中的判断。
  bool contains(const hobject_t& o) const {
    return impl->contains(o);
  }

  // 取包含重复项的总次数，可用于识别尚无访问的窗口。
  unsigned insert_count() const {
    return impl->insert_count();
  }
  // 取去重规模，布隆过滤器只能给出估计值。
  unsigned approx_unique_insert_count() const {
    return impl->approx_unique_insert_count();
  }
  // 归档编码前只允许封存一次。
  void seal() {
    // 重复封存会触发断言，避免对同一窗重复整理。
    ceph_assert(!sealed);
    sealed = true;
    // 交由具体实现整理内存，此时还未发起归档写入。
    impl->seal();
  }

  // 把封存标志、实现类型和可选载荷一起写入归档。
  void encode(ceph::buffer::list &bl) const;
  // 读取归档时按其自身的类型恢复，允许池配置此后发生变化。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<HitSet> generate_test_instances();

private:
  // 此处仅声明类型重置接口，实际归档解码在分支中直接替换实现。
  void reset_to_type(impl_type_t type);
};
WRITE_CLASS_ENCODER(HitSet)
WRITE_CLASS_ENCODER(HitSet::Params)

// 主 PG 换窗后，分层代理仍可持有旧窗口用于估算热度。
typedef boost::shared_ptr<HitSet> HitSetRef;

std::ostream& operator<<(std::ostream& out, const HitSet::Params& p);

#endif
