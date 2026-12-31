// -*- mode:C++; tab-width:8; c-basic-offset:2;
// vim: ts=8 sw=2 sts=2 expandtab
/*
 * Ceph - scalable distributed file system
 *
 * Author: Gabriel BenHanokh <gbenhano@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once
#include "common/dout.h"
#include <unordered_map>
#include <cstring>
#include <string>


namespace rgw::dedup {
  // 同一摘要分片的各遍扫描共用映射，使短编号始终指向同一存储类。
  class remapper_t
  {
  public:
    // 保留全一字节表示无法分配，不能把它当作正常编号写入键。
    static inline constexpr uint8_t NULL_IDX = 0xFF;
    // 上限由调用者控制，后台传入 128 并先登记标准存储类。
    remapper_t(uint32_t max_entries) : d_max_entries(max_entries) {}
    // 查找或分配编号，只有新名称超限时才累加调用方的溢出次数。
    uint8_t remap(const std::string &key,
                  const DoutPrefixProvider* dpp,
                  uint64_t *p_overflow_count) { // IN-OUT
      uint8_t idx;

      // 容量检查前先查旧名称，表满后已登记的类别仍可参与匹配。
      auto itr = d_map.find(key);
      if (itr != d_map.end()) {
        // 后续属性读取用同一编号重建首遍的键。
        idx = itr->second;
        ldpp_dout(dpp, 20) << __func__ << "::Existing key: " << key
                           << " is mapped to idx=" << (int)idx << dendl;
      }
      // 尚有空间时按首次出现的顺序从零连续分配。
      else if (d_num_entries < d_max_entries) {
        // assign it the next entry
        idx = d_num_entries++;
        // 留存名称副本，原始记录缓冲区可被下一批数据复用。
        d_map[key] = idx;
        ldpp_dout(dpp, 20) << __func__ << "::New key: " << key
                           << " was mapped to idx=" << (int)idx << dendl;
      }
      else {
        // 不缓存失败项，同一超限名称再次出现会再次计数。
        (*p_overflow_count) ++;
        ldpp_dout(dpp, 10) << __func__ << "::ERR: Failed adding key: "
                           << key << dendl;
        // 建表方据此返回溢出错误，避免多个未知类别共用一个键。
        idx = NULL_IDX;
      }

      return idx;
    }

  private:
    // 已分配的名称数也是下一次分配的下标。
    uint32_t d_num_entries = 0;
    // 可登记的名称总数，包含预先登记的标准类。
    const uint32_t d_max_entries;
    // 仅在本次分片处理期间保存名称到单字节编号的对应关系。
    std::unordered_map<std::string, uint8_t> d_map;
  };

} //namespace rgw::dedup
