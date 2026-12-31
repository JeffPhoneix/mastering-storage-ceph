// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
/*
 * This file is open source software, licensed to you under the terms
 * of the Apache License, Version 2.0 (the "License").  See the NOTICE file
 * distributed with this work for additional information regarding copyright
 * ownership.  You may not use this file except in compliance with the License.
 *
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * Copyright (C) 2014 Cloudius Systems, Ltd.
 */

#ifndef CEPH_MSG_PACKET_UTIL_H_
#define CEPH_MSG_PACKET_UTIL_H_

#include <map>
#include <iostream>

#include "Packet.h"

// 按字节区间合并 IPv4 分片或 TCP 乱序段，偏移类型决定位置比较规则。
template <typename Offset, typename Tag>
class packet_merger {
 private:
  // 同一模板实例在当前线程内共用一个线性化计数。
  static uint64_t& linearizations_ref() {
    // 线程局部存储隔离不同工作线程，标签再区分协议用途。
    static thread_local uint64_t linearization_count;
    return linearization_count;
  }
 public:
  // 键为区间起点，值是从该处开始的连续逻辑数据，可由多个内存段组成。
  std::map<Offset, Packet> map;

  // 返回当前线程此类合并器累计调用线性化的次数。
  static uint64_t linearizations() {
    return linearizations_ref();
  }

  // 插入一段数据，先处理首次相交，再把因填洞而连起来的区间合并。
  void merge(Offset offset, Packet p) {
    // 若能直接扩展已有节点，后面就不必按新起点插入。
    bool insert = true;
    // 保留新段起点，裁剪或移交包后仍可用作表键。
    auto beg = offset;
    // 右端点指向最后一个字节之后，相等的边界表示相邻。
    auto end = beg + p.len();
    // First, try to merge the packet with existing segment
    // 按起点遍历旧段，第一次找到可合并区间就结束本轮搜索。
    for (auto it = map.begin(); it != map.end();) {
      // 引用表内的包，允许直接延长已有节点。
      auto& seg_pkt = it->second;
      auto seg_beg = it->first;
      // 用该节点当前的逻辑长度确定覆盖上界。
      auto seg_end = seg_beg + seg_pkt.len();
      // There are 6 cases:
      // 旧段已包含新段时保留旧字节，重复到达不触发复制。
      if (seg_beg <= beg && end <= seg_end) {
        // 1) seg_beg beg end seg_end
        // We already have data in this packet
        return;
      // 新段完整覆盖旧段时以后插入的新段为准。
      } else if (beg <= seg_beg && seg_end <= end) {
        // 2) beg seg_beg seg_end end
        // The new segment contains more data than this old segment
        // Delete the old one, insert the new one
        // 删除已被覆盖的节点，其他重叠留给第二轮检查。
        it = map.erase(it);
        insert = true;
        break;
      // 新段从左侧接上旧段，重叠部分采用新段数据。
      } else if (beg < seg_beg && seg_beg <= end && end <= seg_end) {
        // 3) beg seg_beg end seg_end
        // Merge two segments, trim front of old segment
        // 相邻时裁剪量为零，否则只去掉旧段已覆盖的前缀。
        auto trim = end - seg_beg;
        seg_pkt.trim_front(trim);
        // 把旧段剩余尾部移到新段后，保持新起点不变。
        p.append(std::move(seg_pkt));
        // Delete the old one, insert the new one
        // 合并后的起点已经改变，必须移除原键。
        it = map.erase(it);
        insert = true;
        break;
      // 新段从右侧延长旧段，重叠部分保留旧段数据。
      } else if (seg_beg <= beg && beg <= seg_end && seg_end < end) {
        // 4) seg_beg beg seg_end end
        // Merge two segments, trim front of new segment
        // 算出旧段已持有的新段前缀长度。
        auto trim = seg_end - beg;
        // 裁掉重复前缀后只追加超出旧区间的字节。
        p.trim_front(trim);
        // Append new data to the old segment, keep the old segment
        // 旧节点仍以原起点索引，直接接管新增尾部。
        seg_pkt.append(std::move(p));
        // 将扩展后的逻辑区间复制到连续缓冲区。
        seg_pkt.linearize();
        // 按实际发生的线性化调用计数，不按收到的包数计数。
        ++linearizations_ref();
        // 新包已移入旧节点，禁止再次插入。
        insert = false;
        break;
      } else {
        // 5) beg end < seg_beg seg_end
        //   or
        // 6) seg_beg seg_end < beg end
        // Can not merge with this segment, keep looking
        // 两段之间存在空洞，继续检查下一旧段。
        it++;
        insert = true;
      }
    }

    // 新起点尚无可复用节点时，才需要单独插入。
    if (insert) {
      // 将待插入的包整理为单段，随后按原起点建索引。
      p.linearize();
      // 计入本次新节点的整包复制。
      ++linearizations_ref();
      // 节点取得包的所有权，第二轮将按键序重新检查邻居。
      map.emplace(beg, std::move(p));
    }

    // Second, merge adjacent segments after this packet has been merged,
    // because this packet might fill a "whole" and make two adjacent
    // segments mergable
    // 每次比较相邻两段，合并成功后保持左侧迭代器不动。
    for (auto it = map.begin(); it != map.end();) {
      // The first segment
      auto& seg_pkt = it->second;
      auto seg_beg = it->first;
      // 上轮可能延长了左段，每次都要重新计算其结束位置。
      auto seg_end = seg_beg + seg_pkt.len();

      // The second segment
      // 先复制迭代器再取后继，保留可继续扩展的左节点。
      auto it_next = it;
      it_next++;
      // 没有下一个区间时本轮合并完成。
      if (it_next == map.end()) {
        break;
      }
      // 引用右节点的包，后续只移交左段尚未覆盖的部分。
      auto& p = it_next->second;
      auto beg = it_next->first;
      // 起点加当前长度得到右段的排他上界。
      auto end = beg + p.len();

      // Merge the the second segment into first segment if possible
      // 右段起点未越过左段末端且覆盖更远时，可延长左段。
      if (seg_beg <= beg && beg <= seg_end && seg_end < end) {
        // Merge two segments, trim front of second segment
        // 只裁去右段与左段重叠的字节，相邻时完整保留。
        auto trim = seg_end - beg;
        p.trim_front(trim);
        // Append new data to the first segment, keep the first segment
        // 这里只拼接描述符，合并后的逻辑区间不保证物理连续。
        seg_pkt.append(std::move(p));

        // Delete the second segment
        // 右段内容已移走，删除右键后左节点仍有效。
        map.erase(it_next);

        // Keep merging this first segment with its new next packet
        // So we do not update the iterator: it
        // 继续用延长后的左段尝试跨越下一个旧边界。
        continue;
      // 右段完全落在左段内时丢弃它，无需再复制。
      } else if (end <= seg_end) {
        // The first segment has all the data in the second segment
        // Delete the second segment
        // 去掉冗余节点后仍须检查新的后继。
        map.erase(it_next);
        continue;
      // 左右之间仍有缺口，保留两段等待后续数据填补。
      } else if (seg_end < beg) {
        // Can not merge first segment with second segment
        // 将右节点作为下一轮比较的左节点。
        it = it_next;
        continue;
      } else {
        // If we reach here, we have a bug with merge.
        std::cout << "packet_merger: merge error\n";
        // 区间关系未落入上述任一情况时直接终止，无法返回部分合并结果。
        abort();
      }
    }
  }
};

#endif
