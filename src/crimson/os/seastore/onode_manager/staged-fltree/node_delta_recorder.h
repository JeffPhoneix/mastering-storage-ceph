// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "include/buffer.h"
#include "node_types.h"
#include "value.h"

namespace crimson::os::seastore::onode {

/**
 * DeltaRecorder
 *
 * An abstracted class to encapsulate different implementations to apply delta
 * to a specific node layout.
 */
// 按节点种类和字段布局封装增量，供事务收集修改或恢复时逐条重放。
class DeltaRecorder {
 public:
  // 冲突中止的事务可能从未取走增量，析构不要求缓冲区已清空。
  virtual ~DeltaRecorder() {
    /* May be non-empty if transaction is abandoned without
     * being submitted -- conflicts are a particularly common
     * example (denoted generally by returning crimson::ct_error::eagain).
     */
  }

  // 只检查本地是否积累了编码字节，不能据此判断事务是否提交。
  bool is_empty() const {
    return encoded.length() == 0;
  }

  // 将已编码的操作序列移交给区间的增量收集路径。
  ceph::bufferlist get_delta() {
    // 移出缓冲区只转交内容，日志提交由事务管理器另行执行。
    return std::move(encoded);
  }

  // 编码值载荷修改时借用与本节点共用输出缓冲区的记录器。
  ValueDeltaRecorder* get_value_recorder() const {
    // 仅在已通过值构造器安装编码器的路径上可取用。
    assert(value_recorder);
    return value_recorder.get();
  }

  // 区分叶值和内部子地址，决定重放时如何解释槽内容。
  virtual node_type_t node_type() const = 0;
  // 标识节点头对应的字段布局，重放时必须使用相同编码。
  virtual field_type_t field_type() const = 0;
  // 从输入迭代器消费一条操作并推进它，由外层循环处理剩余字节。
  virtual void apply_delta(ceph::bufferlist::const_iterator&,
                           // 在目标节点的可写范围内按原布局执行已解码操作。
                           NodeExtentMutable&,
                           // 目标区间提供重放所需的节点上下文。
                           const NodeExtent&) = 0;

 protected:
  // 重放直接消费已有字节，无需创建写入侧的值编码器。
  DeltaRecorder() = default;
  // 编码路径让值修改和节点结构修改按发生顺序写入同一缓冲区。
  DeltaRecorder(const ValueBuilder& vb)
    : value_recorder{vb.build_value_recorder(encoded)} {}

  // 缓存本节点尚待提取的操作字节，声明在引用它的编码器之前。
  ceph::bufferlist encoded;
  // 独占值编码器，默认重放构造时为空。
  std::unique_ptr<ValueDeltaRecorder> value_recorder;
};

}
