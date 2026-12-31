// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <ostream>

namespace librbd {

  // 将可识别的特性位转为逗号分隔的名称，错误流可为空。
  std::string rbd_features_to_string(uint64_t features,
				     std::ostream *err);
  // 接受数值或名称列表，空白输入选默认集合，警告单独写入可选流。
  uint64_t rbd_features_from_string(const std::string& value,
				    std::ostream *err);

} // librbd
