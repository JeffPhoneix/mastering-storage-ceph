// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_MEMORYMODEL_H
#define CEPH_MEMORYMODEL_H

#include <fstream>
#include <string>
#include <string_view>
#include "include/common_fwd.h"
#include "include/compat.h"
#include "include/expected.hpp"


// 复用本进程的两个文件流采样，调用方需避免并发移动同一读位置。
class MemoryModel {
public:
  // 状态文件的六个数值沿用内核的 kB 标度，每单位为一千零二十四字节，映射估算另按字节记录。
  struct mem_snap_t {
    // 进程虚拟地址空间的历史峰值。
    long peak{0};
    // 当前虚拟地址空间大小，包括尚未驻留的映射。
    long size{0};
    // 驻留集的历史最高值。
    long hwm{0};
    // 当前驻留集大小，缺少对应行时保留零。
    long rss{0};
    // 状态文件报告的数据段大小。
    long data{0};
    // 共享库代码对应的虚拟空间大小。
    long lib{0};
    // 累计选中映射的字节数，包含符合条件的栈映射。
    long heap{0};

    // 返回虚拟空间总量，不表示物理内存占用。
    long get_total() const { return size; }
    // 返回本轮采样获得的驻留量。
    long get_rss() const { return rss; }
    // 返回映射估算值，零也可能表示映射文件不可用。
    long get_heap() const { return heap; }
  };

private:
  // 状态文件提供进程级的内存计数。
  static inline constexpr const char* proc_stat_fn = PROCPREFIX "/proc/self/status";
  // 映射文件提供逐段地址和权限。
  static inline constexpr const char* proc_maps_fn = PROCPREFIX "/proc/self/maps";

  // 构造时打开状态文件，失败会使完整采样返回错误。
  std::ifstream proc_status{proc_stat_fn};
  // 映射流独立打开，失败时仍可保留状态文件的结果。
  std::ifstream proc_maps{proc_maps_fn};

  /**
   * @brief Get the mapped heap size
   *
   * Read /proc/self/maps to get the heap size.
   * \retval the mapped heap size, or an error message if the file had not been opened
   *    when the object was constructed.
   */
  // 按地址区间估算字节总数，无法打开时返回错误文本。
  tl::expected<int64_t, std::string> get_mapped_heap();

  /**
   * @brief Compare a line against an expected data label
   *
   * If the line starts with the expected label, extract the value and store it in v.
   * \retval true if the line starts with the expected label
   */
  // 返回值表示行通过长度和前缀检查，未验证数字转换结果。
  bool cmp_against(const std::string& ln, std::string_view param, long& v) const;

public:
  /**
   * @brief extract memory usage information from /proc/self/status &
   *        /proc/self/maps
   *
   * Read /proc/self/status and /proc/self/maps to get memory usage information.
   * \retval a structure containing the memory usage information, or an error
   *    message if /proc/status had not been opened when the object was
   *    constructed.
   *    Note that no error is returned if only /proc/maps is not open (the heap
   *    size will be reported as 0).
   */
  // 读取一次进程快照，主文件不可用时由调用方决定是否继续采样。
  tl::expected<mem_snap_t, std::string> full_sample();
};

#endif
