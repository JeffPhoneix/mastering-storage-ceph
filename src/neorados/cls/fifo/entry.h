// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM
 *
 * See file COPYING for license information.
 *
 */

/// \file neorados/cls/fifo/entry.h
///
/// \brief Entries returned by FIFO list
///
/// Part of the public FIFO interface but needed by `FIFOImpl`.

#pragma once

#include "include/buffer.h"
#include "common/ceph_time.h"

namespace neorados::cls::fifo {
// 调用方须让结果数组存活到异步列举完成，成功后只读取返回的 span 所覆盖的条目。
/// Entries to be returned by the list operation
struct entry {
  // list_part 等待读请求完成后，从解码出的条目移入载荷，业务格式由调用方解码。
  /// Data stored in the entry
  ceph::buffer::list data;
  // 标记由分片号和条目在片内的起始字节偏移组成，续列时跳过该条。
  // 用此标记裁剪时，exclusive 为真会保留该条，为假则连同该条一起裁掉。
  /// Marker (for trimming, continuing list operations)
  std::string marker;
  // OSD 在一次分片追加中为各条目写入同一时间戳，列举时从条目头取回，不能据此区分同批条目。
  /// Time stored (set by the OSD)
  ceph::real_time mtime;
};

inline std::ostream& operator <<(std::ostream& m, const entry& e) {
  return m << "[data: " << e.data
	   << ", marker: " << e.marker
	   << ", mtime: " << e.mtime << "]";
}
} // neorados::cls::fifo
