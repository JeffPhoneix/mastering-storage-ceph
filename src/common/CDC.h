// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <vector>
#include <string>

#include "include/types.h"
#include "include/buffer.h"

// 分块器只描述输入中的连续字节区间，数据切片和去重对象命名由调用方完成。
class CDC {
public:
  // 工厂交出基类独占指针，释放时经虚析构销毁具体算法。
  virtual ~CDC() = default;

  /// calculate chunk boundaries as vector of (offset, length) pairs
  // 向调用方的向量追加从零起算的字节偏移和长度，空输入保留已有结果。
  virtual void calc_chunks(
    const bufferlist& inputdata,
    std::vector<std::pair<uint64_t, uint64_t>> *chunks) const = 0;

  /// set target chunk size as a power of 2, and number of bits for hard min/max
  // 目标字节数为二的 bits 次方，窗口调节内容分块的上下限。
  virtual void set_target_bits(int bits, int windowbits = 2) = 0;

  // 按池配置的算法名创建实例，无法识别时返回空指针。
  static std::unique_ptr<CDC> create(
    const std::string& type,
    int bits,
    int windowbits = 0);
};

void generate_buffer(int size, bufferlist *outbl, int seed = 0);
