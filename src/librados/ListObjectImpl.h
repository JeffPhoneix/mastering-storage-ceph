// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 David Zafman <dzafman@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_LIBRADOS_LISTOBJECTIMPL_H
#define CEPH_LIBRADOS_LISTOBJECTIMPL_H

#include <string>
#include <include/rados/librados.hpp>

namespace librados {
// 枚举批次按值保存对象标识，取下一项时前一项可能已从队首移除。
struct ListObjectImpl {
  // 跨命名空间枚举时，同名对象靠各自所属的命名空间区分。
  std::string nspace;
  // 对象名按返回的字节长度复制，保留其中的零字节。
  std::string oid;
  // 重建游标时优先用定位键计算哈希，键为空才用对象名。
  std::string locator;

  // 首次取到结果时先创建空条目，再按各字段的实际长度填充。
  ListObjectImpl() {}
  // 把命名空间、对象名和定位键一起保存，脱离原始响应的生命周期。
  ListObjectImpl(std::string n, std::string o, std::string l):
      nspace(n), oid(o), locator(l) {}

  // 默认比较依次检查三个字符串，比较结果不代表池内的哈希遍历顺序。
  auto operator<=>(const ListObjectImpl&) const = default;

  // 返回条目内的命名空间引用，空串表示默认命名空间。
  const std::string& get_nspace() const { return nspace; }
  // 只借出对象名，跨迭代步保留旧值时需自行复制。
  const std::string& get_oid() const { return oid; }
  // 保留空定位键的原义，调用者可据此决定是否用对象名定位。
  const std::string& get_locator() const { return locator; }
};
inline std::ostream& operator<<(std::ostream& out, const struct ListObjectImpl& lop) {
  out << (lop.nspace.size() ? lop.nspace + "/" : "") << lop.oid
      << (lop.locator.size() ? "@" + lop.locator : "");
  return out;
}

// 将底层分批枚举包装为逐对象访问，解引用只读取已取出的当前项。
class NObjectIteratorImpl {
  public:
    // 默认没有枚举上下文，用于表示结束哨兵。
    NObjectIteratorImpl() {}
    // 释放上下文引用，最后一个持有者负责销毁枚举状态。
    ~NObjectIteratorImpl();
    // 通过赋值逻辑复制遍历进度，使副本可以独立前进。
    NObjectIteratorImpl(const NObjectIteratorImpl &rhs);
    // 自赋值保持原位，复制哨兵只重置上下文，普通赋值复制批次和当前项。
    NObjectIteratorImpl& operator=(const NObjectIteratorImpl& rhs);

    // 与空哨兵比较时检查是否到池尾，双方都有上下文时只比较上下文地址。
    bool operator==(const NObjectIteratorImpl& rhs) const;
    // 取相等判断的反值，使已到池尾的迭代器退出遍历循环。
    bool operator!=(const NObjectIteratorImpl& rhs) const;
    // 仅在尚未到达末尾时使用当前项，读到池尾不会清掉旧值。
    const ListObject& operator*() const;
    // 返回当前项的借用指针，推进时同一存储会被复用。
    const ListObject* operator->() const;
    // 前置递增取下一项并返回自身。
    NObjectIteratorImpl &operator++(); // Preincrement
    // 后置递增先保存独立副本，供调用方读取推进前的对象。
    NObjectIteratorImpl operator++(int); // Postincrement
    // 直接借出成员地址，地址非空不能证明枚举成功。
    const ListObject *get_listobjectp() { return &cur_obj; }

    // 底层读取遍历位置 pos 的哈希值，不按已返回的对象数计数。
    /// get current hash position of the iterator, rounded to the current pg
    uint32_t get_pg_hash_position() const;

    // 清空旧批次并从指定哈希重新取项，当前实现返回传入的哈希值。
    /// move the iterator to a given hash position.  this may (will!) be rounded to the nearest pg.
    uint32_t seek(uint32_t pos);

    // 用完整游标恢复位置并取项，返回定位时由池映射算出的 PG 编号。
    /// move the iterator to a given cursor position
    uint32_t seek(const librados::ObjectCursor& cursor);

    // 批次非空时用队首对象重建游标，空批次则复制底层遍历位置。
    /// get current cursor position
    librados::ObjectCursor get_cursor();

    // 需要有效上下文，通常在首次取项前设置过滤内容，已有批次不会重新过滤。
    void set_filter(const bufferlist &bl);

    // 接管打开列表时分配的句柄，此时尚未读取首项。
    NObjectIteratorImpl(ObjListCtx *ctx_);
    // 到池尾直接返回，取项遇到 -ENOENT 标记结束，其余错误抛出系统异常。
    // 批次耗尽时由 IoCtxImpl::nlist 等待 Objecter 回调唤醒，提交取批请求后仍须等到结果就绪。
    void get_next();
    // 持有私有的 I/O 上下文和当前批次，空指针代表无活动枚举。
    std::shared_ptr < ObjListCtx > ctx;
    // 成功取项才覆盖这份副本，避免引用下次调用会弹出的队首字符串。
    ListObject cur_obj;
};

}
#endif
