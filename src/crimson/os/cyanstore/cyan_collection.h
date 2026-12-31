// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <unordered_map>
#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include "include/buffer.h"
#include "osd/osd_types.h"

#include "crimson/os/futurized_collection.h"

namespace crimson::os {

// 集合通过引用持有对象，具体页布局由对象实现管理。
class Object;
// CyanStore 用同一集合句柄承接预创建、事务发布和后续对象访问。
/**
 * a collection also orders transactions
 *
 * Any transactions queued under a given collection will be applied in
 * sequence.  Transactions queued under different collections may run
 * in parallel.
 *
 * ObjectStore users may get collection handles with open_collection() (or,
 * for bootstrapping a new collection, create_new_collection()).
 */
struct Collection final : public FuturizedCollection {
  // 两张索引各持一份引用，指向同一份可变对象。
  using ObjectRef = boost::intrusive_ptr<Object>;
  // 创建或合并事务给出的划分位数，挂载解码不会恢复此字段。
  int bits = 0;
  // always use bufferlist object for testing
  // 文件格式保留这个标志，当前创建对象时统一使用分页实现。
  bool use_page_set = false;
  // 按完整对象标识查找，读写和删除先查这张表。
  std::unordered_map<ghobject_t, ObjectRef> object_hash;  ///< for lookup
  // 按对象标识排序，供范围枚举、合并和卸载编码使用。
  std::map<ghobject_t, ObjectRef> object_map;        ///< for iteration
  // 集合级属性随集合头保存，与各对象自己的属性分开。
  std::map<std::string,bufferptr> xattr;
  // 读和存在性查询检查此标志，移出分片索引时并不将它置为假。
  bool exists = true;

  // 保存调用方设置的池选项，生命周期限于当前集合实例。
  pool_opts_t pool_opts;

  // 由调用方提供集合标识，构造本身不向分片登记。
  Collection(const coll_t& c);
  // 销毁时释放索引持有的引用，文件写出由分片卸载负责。
  ~Collection() final;

  // 返回尚未加入任一索引的空对象。
  ObjectRef create_object() const;
  // 只查找已有对象，未命中返回空引用。
  ObjectRef get_object(ghobject_t oid);
  // 首次访问时同时建立点查和遍历入口。
  ObjectRef get_or_create_object(ghobject_t oid);
  // 汇总对象逻辑长度，空洞和共享页也按各自对象长度计入。
  uint64_t used_bytes() const;

  // 将集合属性和有序对象记录追加到卸载缓冲区。
  void encode(bufferlist& bl) const;
  // 挂载时从当前位置向新集合填充两张索引。
  void decode(bufferlist::const_iterator& p);
};

}
