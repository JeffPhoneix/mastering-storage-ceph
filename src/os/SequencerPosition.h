// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef __CEPH_OS_SEQUENCERPOSITION_H
#define __CEPH_OS_SEQUENCERPOSITION_H

#include "include/types.h"
#include "include/encoding.h"
#include "common/Formatter.h"

#include <ostream>

/**
 * transaction and op offset
 */
// 用三级位置区分同一序号下各事务内的操作。
struct SequencerPosition {
  // 最外层序号决定跨批次的比较顺序。
  uint64_t seq;  ///< seq
  // 同一序号内从零开始的事务下标。
  uint32_t trans; ///< transaction in that seq (0-based)
  // 同一事务内从零开始的操作下标。
  uint32_t op;    ///< op in that transaction (0-based)

  // 省略的层级从零起算，传入的有符号下标会转存为无符号值。
  SequencerPosition(uint64_t s=0, int32_t t=0, int32_t o=0) : seq(s), trans(t), op(o) {}

  // 默认比较依次看序号、事务下标和操作下标，前一层相同才比较下一层。
  auto operator<=>(const SequencerPosition&) const = default;

  // 将位置作为一个带版本和长度的结构追加到缓冲。
  void encode(ceph::buffer::list& bl) const {
    // 当前格式与最低兼容版本均为一。
    ENCODE_START(1, 1, bl);
    // 先写六十四位序号，再按层级写两个三十二位下标。
    encode(seq, bl);
    encode(trans, bl);
    encode(op, bl);
    // 回填本结构的编码长度，供解码时确定结束位置。
    ENCODE_FINISH(bl);
  }
  // 从调用方当前游标恢复位置并推进到结构末尾。
  void decode(ceph::buffer::list::const_iterator& p) {
    // 先读取版本与长度，检查当前解码器能否接受该格式。
    DECODE_START(1, p);
    // 两个下标宽度相同，必须按编码次序分别还原。
    decode(seq, p);
    decode(trans, p);
    decode(op, p);
    // 按结构边界结束解码，避免把剩余字段当作下一个对象。
    DECODE_FINISH(p);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("seq", seq);
    f->dump_unsigned("trans", trans);
    f->dump_unsigned("op", op);
  }
  static std::list<SequencerPosition> generate_test_instances() {
    std::list<SequencerPosition> o;
    o.emplace_back();
    o.push_back(SequencerPosition(1, 2, 3));
    o.push_back(SequencerPosition(4, 5, 6));
    return o;
  }
};
// 让通用编码接口转调此类型的成员函数。
WRITE_CLASS_ENCODER(SequencerPosition)

inline std::ostream& operator<<(std::ostream& out, const SequencerPosition& t) {
  return out << t.seq << "." << t.trans << "." << t.op;
}

#endif
