// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OSDC_STRIPER_TYPES_H
#define CEPH_OSDC_STRIPER_TYPES_H

#include "include/container_ios.h"
#include <boost/container/small_vector.hpp>
#include <ios>
#include <utility>

namespace striper {

// off -> len extents in (striped) buffer being mapped
// 两项依次为目标缓冲区中的字节偏移和长度，偏移已计入调用方指定的起点。
typedef std::pair<uint64_t,uint64_t> BufferExtent;
// 同一对象可对应多个不相邻的缓冲区片段，前四段可直接存放在容器内。
typedef boost::container::small_vector<
    BufferExtent, 4> LightweightBufferExtents;

// 描述一个对象内的连续范围，保留数字编号，供调用方按自己的规则生成对象名。
struct LightweightObjectExtent {
  // 禁止先构造缺少对象编号和范围的记录。
  LightweightObjectExtent() = delete;
  // 先固定对象范围和截断边界，映射每个条带单元时再追加缓冲区片段。
  LightweightObjectExtent(uint64_t object_no, uint64_t offset,
                          uint64_t length, uint64_t truncate_size)
    : object_no(object_no), offset(offset), length(length),
      truncate_size(truncate_size) {
  }

  // 从零开始的全局对象序号，跨对象组递增。
  uint64_t object_no;
  // 首字节相对该对象起点的偏移。
  uint64_t offset;        // in-object
  // 连续覆盖的字节数，合并相邻对象段时随之增长。
  uint64_t length;        // in-object
  // 文件截断位置折算到本对象后的字节数，传入的全一值原样保留。
  uint64_t truncate_size; // in-object
  // 按对象内数据顺序记录各段去向，长度之和应等于本段的 length。
  LightweightBufferExtents buffer_extents;
};

// 映射器按对象号非降序维护结果，超过四段时容器仍可扩展。
typedef boost::container::small_vector<
    LightweightObjectExtent, 4> LightweightObjectExtents;

inline std::ostream& operator<<(std::ostream& os,
                                const LightweightObjectExtent& ex) {
  return os << "extent("
            << ex.object_no << " "
            << ex.offset << "~" << ex.length
            << " -> " << ex.buffer_extents
            << ")";
}

} // namespace striper

#endif // CEPH_OSDC_STRIPER_TYPES_H
