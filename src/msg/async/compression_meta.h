// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "compressor/Compressor.h"

// 保存本连接的压缩协商结果，重置会话时回到禁用状态。
struct CompConnectionMeta {
  // 模式决定是否尝试建立处理器，默认不压缩。
  TOPNSPC::Compressor::CompressionMode con_mode =
    TOPNSPC::Compressor::COMP_NONE;  // negotiated mode
  // 算法由双方能力交集选出，初值表示尚未选定。
  TOPNSPC::Compressor::CompressionAlgorithm con_method =
    TOPNSPC::Compressor::COMP_ALG_NONE; // negotiated method

  // 模式启用只代表允许压缩，每帧仍要看大小和实际压缩结果。
  bool is_compress() const {
    return con_mode != TOPNSPC::Compressor::COMP_NONE;
  }
  // 提供创建压缩器所需的算法编号。
  TOPNSPC::Compressor::CompressionAlgorithm get_method() const {
    return con_method;
  }
  // 将协商模式传给发送处理器。
  TOPNSPC::Compressor::CompressionMode get_mode() const {
    return con_mode;
  }
};
