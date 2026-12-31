// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <ostream>

namespace librbd {
namespace io {

  // 把已知操作位按名称输出为逗号列表，可选错误流接收未知位提示。
  std::string rbd_io_operations_to_string(uint64_t ops,
                                          std::ostream *err);
  // 空白取默认值，数字过滤未知位，名称按项相加且重复项可能进位，错误流可为空。
  uint64_t rbd_io_operations_from_string(const std::string& value,
                                         std::ostream *err);

} // namespace io
} // namespace librbd
