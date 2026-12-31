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

#include "rgw_dedup_table.h"
#include "include/ceph_assert.h"
#include <cstring>
#include <iostream>

namespace rgw::dedup {

  //---------------------------------------------------------------------------
  // 在当前摘要分片的外部缓冲区内建立定长开放寻址表。
  dedup_table_t::dedup_table_t(const DoutPrefixProvider* _dpp,
                               uint32_t _head_object_size,
                               uint32_t _min_obj_size_for_dedup,
                               bool     _split_head,
                               uint8_t *p_slab,
                               uint64_t slab_size)
  {
    // 沿用后台的日志上下文和本轮空间估算参数。
    dpp = _dpp;
    // 头部大小和普通对象的最小去重阈值都以字节计。
    head_object_size = _head_object_size;
    min_obj_size_for_dedup = _min_obj_size_for_dedup;
    // 是否拆出头部数据决定普通对象能否按全长估算。
    split_head = _split_head;
    // 缓冲区可能刚用于索引扫描，整块清零使所有槽的占用位失效。
    memset(p_slab, 0, slab_size);
    // 直接复用传入内存，调用方必须保持其有效直到分片处理结束。
    hash_tab = (table_entry_t*)p_slab;
    // 只计算能放下的完整槽，后续取模要求容量非零。
    entries_count = slab_size/sizeof(table_entry_t);
    // 新分片从零个不同键开始累计。
    occupied_count = 0;
  }

  //---------------------------------------------------------------------------
  // 首遍计数结束后清除无用候选，并尽量把保留键移到探测路径前端。
  void dedup_table_t::remove_singletons_and_redistribute_keys()
  {
    // 按物理槽位顺序扫描，后续位置的单例也可能提前被覆盖。
    for (uint32_t tab_idx = 0; tab_idx < entries_count; tab_idx++) {
      // 空槽和先前搬空的槽都无需再处理。
      if (!hash_tab[tab_idx].val.is_occupied()) {
        continue;
      }

      // 仅有一条记录时找不到共享对象，直接释放该槽。
      if (hash_tab[tab_idx].val.is_singleton()) {
        // 清除占用和来源标志即可，后续查找不会采用残留的键。
        hash_tab[tab_idx].val.clear_flags();
        redistributed_clear++;
        continue;
      }

      const key_t &key = hash_tab[tab_idx].key;
      // This is an approximation only since size is stored in 4KB resolution
      // 由向上取整的块数还原近似字节数，无法恢复精确长度。
      uint64_t byte_size_approx = disk_blocks_to_byte_size(key.size_4k_units);
      // 分段对象不受最小大小限制，普通对象低于阈值时移除。
      if (!dedupable_object(key.multipart_object(), min_obj_size_for_dedup, byte_size_approx)) {
        // 与移除单例一样只清标志，不回减建表阶段的占用计数。
        hash_tab[tab_idx].val.clear_flags();
        redistributed_clear++;
        continue;
      }

      // 从该键原本的散列起点重新检查沿途是否已有可用位置。
      uint32_t key_idx = key.hash() % entries_count;
      // 偏离起点的键可能因前方出现空槽而无法被普通查找命中。
      if (key_idx != tab_idx) {
        // 搜索长度包含起始槽，即使第一步就能安放也记一次。
        uint64_t count = 1;
        redistributed_count++;
        uint32_t idx = key_idx;
        // 跳过其他非单例占用项，遇到空槽、可覆盖单例或本键即停止。
        while (hash_tab[idx].val.is_occupied()   &&
               !hash_tab[idx].val.is_singleton() &&
               (hash_tab[idx].key != key)) {
          count++;
          // 到达表尾后从零继续，保持与查找相同的探测顺序。
          idx = (idx + 1) % entries_count;
        }

        // 只有找到了更早的落点才需要搬移整项。
        if (idx != tab_idx) {
          // 目标是尚未遍历的单例时，把被覆盖项计入清除数。
          if (hash_tab[idx].val.is_occupied() && hash_tab[idx].val.is_singleton() ) {
            redistributed_clear++;
          }
          // 回到散列起点意味着此键不再需要额外探测。
          if (idx == key_idx) {
            redistributed_perfect++;
          }
          // 先复制键、计数和来源位置，再清除旧槽，避免丢失来源。
          hash_tab[idx] = hash_tab[tab_idx];
          hash_tab[tab_idx].val.clear_flags();
        }
        else {
          // 找回原槽表示沿途没有可让出的空间。
          redistributed_loopback++;
        }

        // we no longer need the counter, reuse it to count actual dedup
        // 在最终槽上清零首遍出现次数，后续读取属性时重新计数。
        hash_tab[idx].val.reset_count();
        // 同时记录最坏和累计探测长度，包含未能移动的搜索。
        redistributed_search_max = std::max(redistributed_search_max, count);
        redistributed_search_total += count;
      }
      else {
        // we no longer need the counter, reuse it to count actual dedup
        // 已处于起点的保留键也要切换计数用途。
        hash_tab[tab_idx].val.reset_count();
        redistributed_not_needed++;
      }
    }
  }

  //---------------------------------------------------------------------------
  // find_entry() assumes that entries are not removed during operation
  // remove_entry() is only called from remove_singletons_and_redistribute_keys()
  //       doing a linear pass over the array.
  // 沿连续探测路径找同键或首个空槽，供插入与查询共用。
  uint32_t dedup_table_t::find_entry(const key_t *p_key) const
  {
    // 摘要低半部只决定起点，不足以证明候选相同。
    uint32_t idx = p_key->hash() % entries_count;

    // search until we either find the key, or find an empty slot.
    // 满表查找缺失键时没有空槽终止循环，后面的容量判断无法兜底。
    while (hash_tab[idx].val.is_occupied() && (hash_tab[idx].key != *p_key)) {
      // 冲突时逐槽前进，末槽之后回到下标零。
      idx = (idx + 1) % entries_count;
    }
    // 调用者仍须检查占用位才能区分命中和可插入位置。
    return idx;
  }

  //---------------------------------------------------------------------------
  // 将一条额外副本折算成估计可节省的字节数。
  void dedup_table_t::inc_counters(const key_t *p_key,
                                   dedup_stats_t *p_dedup_stats)
  {
    // This is an approximation only since size is stored in 4KB resolution
    // 按四千零九十六字节分配单位换算，结果可能高于逻辑长度。
    uint64_t byte_size_approx = disk_blocks_to_byte_size(p_key->size_4k_units);

    // 分段对象按全长估算，普通对象先检查阈值，再按拆头策略决定是否扣除头部。
    uint64_t dup_bytes_approx = calc_deduped_bytes(head_object_size,
                                                   min_obj_size_for_dedup,
                                                   split_head,
                                                   p_key->num_parts,
                                                   byte_size_approx);
    // 节省量为零时不增加重复统计，但外层仍累计同键出现次数。
    if (dup_bytes_approx) {
      p_dedup_stats->duplicate_count ++;
      // 这里只累加估算值，尚未核验正文或改写共享清单。
      p_dedup_stats->dedup_bytes_estimate += dup_bytes_approx;
    }
  }

  //---------------------------------------------------------------------------
  // 决定同键候选是否替换来源，优先共享清单，其次比较压缩等级。
  static bool should_replace_f(const dedup_table_t::value_t &val,
                               bool new_shared_manifest,
                               compression_match_level_t new_comp_match)
  {
    // The first pass (STEP_BUILD_TABLE) works with records created from
    //    Bucket-Index abridged info (no compression/shared_manifest)
    // It will never set shared_manifest and its comp_match will always be
    //    COMPRESSION_MATCH_NONE.
    // The [block-id, rec-id] from the first pass must be replaced in the
    //    second pass (since their matching disk records no longer exist)
    //
    // The second pass (STEP_READ_ATTRIBUTES) calls update_entry() with new
    // [block_id/rec_id] and the real compression_rank / shared_manifest.
    // Replace rules:
    //   - shared_manifest in table: locked, never replace
    //   - else:
    //       - new has shared_manifest (table doesn't) -> replace and lock
    //       - else:
    //           - prefer the new entry unless table-entry better match the
    //               placement compression setting
    bool should_replace = false;
    // 已共享的来源保持不变，即使新候选的压缩等级更高。
    if (val.has_shared_manifest()) {
      // never replace a shared_manifest SRC
      should_replace = false;
    // 当前来源尚未共享时优先采用已有共享清单的候选。
    } else if (new_shared_manifest) {
      // table entry is not shared_manifest SRC -> take new shared_manifest SRC
      should_replace = true;
    } else {
      // Both table entry and new entry are not shared_manifest SRC
      // Always prefer the new entry unless table-entry better match the
      //        system compression setting
      // 两者都未共享时，压缩匹配等级相同也优先使用新记录位置。
      compression_match_level_t table_comp_match = val.compression_rank();
      // 新候选完全匹配时无需再比较旧等级。
      if (new_comp_match == COMPRESSION_MATCH_EXACT) {
        should_replace = true;
      }
      // 部分匹配只能替换部分匹配或最低等级。
      else if (new_comp_match == COMPRESSION_MATCH_PARTIAL &&
               table_comp_match != COMPRESSION_MATCH_EXACT) {
        should_replace = true;
      }
      // 旧来源没有匹配优势时接受新位置，使属性记录可以替换首遍位置。
      else if (table_comp_match == COMPRESSION_MATCH_NONE) {
        should_replace = true;
      }
    }

    return should_replace;
  }

  //---------------------------------------------------------------------------
  // 将一条索引摘要记录并入候选表，同时维护组大小和估算统计。
  int dedup_table_t::add_entry(key_t *p_key,
                               disk_block_id_t block_id,
                               record_id_t rec_id,
                               bool new_shared_manifest,
                               compression_match_level_t new_comp_match,
                               dedup_stats_t *p_dedup_stats)
  {
    // 构造计数为一的候选值，命中旧组后再决定是否采用该位置。
    value_t new_val(block_id, rec_id, new_shared_manifest, new_comp_match);
    // 查找返回的可能是空槽，必须先看占用位。
    uint32_t idx = find_entry(p_key);
    value_t &val = hash_tab[idx].val;
    // 只有此前未见的完整键才需增加槽位计数。
    if (!val.is_occupied()) {
      // 这里检查的是已找到空槽后的建表计数，无法限制前面的探测次数。
      if (occupied_count < entries_count) {
        occupied_count++;
      }
      else {
        // 计数已达容量时拒绝写入，保持原槽不变。
        return -EOVERFLOW;
      }

      // 连同来源位置保存完整键，以便区分低半部相同的摘要。
      hash_tab[idx].key = *p_key;
      hash_tab[idx].val = new_val;
      ldpp_dout(dpp, 20) << __func__ << "::add new entry" << dendl;
      // 首条记录是候选来源，本身不计为额外副本。
      ceph_assert(val.count == 1);
    }
    else {
      // 占用槽必须是完整键命中，才能合并出现次数。
      ceph_assert(hash_tab[idx].key == *p_key);
      // 用递增前的次数判断，包含来源在内最多为一百二十八条额外副本估算空间。
      if (val.count <= MAX_COPIES_PER_OBJ) {
        // 按当前对象的分段和大小信息增加该组的节省估算。
        inc_counters(p_key, p_dedup_stats);
      }
      // 超出估算上限后仍跟踪出现次数，直至十六位计数饱和。
      if (val.count < std::numeric_limits<std::uint16_t>::max()) {
        val.count ++;
      }

      // 选源与是否继续估算相互独立，超过估算上限也会比较来源。
      if (should_replace_f(val, new_shared_manifest, new_comp_match)) {
        ldpp_dout(dpp, 20) << __func__ << "::Replace SRC::["
                           << val.block_idx << "/" << (int)val.rec_id << "] -> ["
                           << block_id << "/" << (int)rec_id << "]" << dendl;
        // 替换来源时带走已累计的组大小，避免退回单例状态。
        new_val.count = val.count;
        hash_tab[idx].val = new_val;
      }
      // 已经命中过的键至少包含两条记录。
      ceph_assert(val.count > 1);
    }
    ldpp_dout(dpp, 20) << __func__ << "::COUNT="<< val.count << dendl;
    return 0;
  }

  //---------------------------------------------------------------------------
  // 属性记录写入中间块后，用真实清单和压缩信息重新选源。
  void dedup_table_t::update_entry(key_t *p_key,
                                   disk_block_id_t block_id,
                                   record_id_t rec_id,
                                   bool new_shared_manifest,
                                   compression_match_level_t new_comp_match)
  {
    // 此阶段只能更新首遍筛选保留的键，不在空位插入新项。
    uint32_t idx = find_entry(p_key);
    ceph_assert(hash_tab[idx].key == *p_key);
    value_t &val = hash_tab[idx].val;
    // 即使空槽残留相同键字节也不能作为有效来源。
    ceph_assert(val.is_occupied());

    // 新记录符合替换规则时才改变后续加载来源的位置。
    if (should_replace_f(val, new_shared_manifest, new_comp_match)) {
      // 用新块号和记录号重建来源标志，旧属性不直接沿用。
      value_t new_val(block_id, rec_id, new_shared_manifest, new_comp_match);
      // 保留本阶段已经计入的对象数，更新位置本身不增加计数。
      new_val.count = val.count;
      ldpp_dout(dpp, 20) << __func__ << "::Replaced table entry::["
                         << val.block_idx << "/" << (int)val.rec_id << "] -> ["
                         << block_id << "/" << (int)rec_id << "]" << dendl;
      // 原位换入新值，键和探测路径保持不变。
      val = new_val;
    }
  }

  //---------------------------------------------------------------------------
  // 将已完成的来源属性操作反映到内存表，两个标志可独立设置。
  int dedup_table_t::set_src_mode(const key_t *p_key,
                                  disk_block_id_t block_id,
                                  record_id_t rec_id,
                                  bool set_shared_manifest_src,
                                  bool set_has_valid_hash_src)
  {
    // 先按完整键定位同一组，再核对是否仍为指定来源。
    uint32_t idx = find_entry(p_key);
    value_t &val = hash_tab[idx].val;
    // 遇到空槽不得修改其中遗留的标志。
    if (val.is_occupied()) {
      // 同键的其他副本不应继承本次操作结果，块号和块内编号必须同时命中。
      if (val.block_idx == block_id && val.rec_id == rec_id) {
        // 成功建立共享关系后固定来源，传假保留原位值。
        if (set_shared_manifest_src) {
          val.set_shared_manifest_src();
        }
        // 即使没有建立共享关系，也可单独记下已写入的强哈希。
        if (set_has_valid_hash_src) {
          val.set_has_valid_hash_src();
        }
        return 0;
      }
    }

    // 键不存在或来源位置不符均按未找到返回。
    return -ENOENT;
  }

  //---------------------------------------------------------------------------
  // 属性扫描对当前来源名下的候选重新计数。
  int dedup_table_t::inc_count(const key_t *p_key,
                               disk_block_id_t block_id,
                               record_id_t rec_id)
  {
    // 重新定位整组，不能依靠调用方持有的值副本更新计数。
    uint32_t idx = find_entry(p_key);
    value_t &val = hash_tab[idx].val;
    // 只有有效槽才有可增加的组计数。
    if (val.is_occupied()) {
      // 两个位置字段共同确认调用者读到的来源仍然匹配。
      if (val.block_idx == block_id && val.rec_id == rec_id) {
        // 此处直接加一，属性读取方在调用前检查副本上限。
        val.inc_count();
        return 0;
      }
      else {
        ldpp_dout(dpp, 5) << __func__ << "::ERR Failed Ncopies bloc/rec" << dendl;
      }
    }
    else {
      ldpp_dout(dpp, 5) << __func__ << "::ERR Failed Ncopies key" << dendl;
    }

    // 无对应键和来源位置不符都不会改动计数。
    return -ENOENT;
  }

  //---------------------------------------------------------------------------
  // 查找候选并复制来源信息，供后台决定是否继续读取属性或正文。
  int dedup_table_t::get_val(const key_t *p_key, struct value_t *p_val /*OUT*/)
  {
    // 探测在匹配项或空槽处停止。
    uint32_t idx = find_entry(p_key);
    const value_t &val = hash_tab[idx].val;
    // 只在确认占用后写输出，避免暴露清理留下的旧值。
    if (val.is_occupied()) {
      // 返回副本，后续选源变化不会反映到这份快照中。
      *p_val = val;
      return 0;
    }
    else {
      // 未命中时保持调用方输出不变。
      return -ENOENT;
    }
  }

  //---------------------------------------------------------------------------
  // 首遍建表完成后按键分组统计，必须早于重排清零。
  void dedup_table_t::count_duplicates(dedup_stats_t *p_dedup_stats)
  {
    // 每个有效槽代表一个不同键，组内记录不再逐条遍历。
    for (uint32_t tab_idx = 0; tab_idx < entries_count; tab_idx++) {
      // 忽略未使用槽，避免把初始零计数当作重复组。
      if (!hash_tab[tab_idx].val.is_occupied()) {
        continue;
      }

      // 仅出现一次的键单独计数，执行阶段会移除它们。
      if (hash_tab[tab_idx].val.is_singleton()) {
        p_dedup_stats->singleton_count++;
      }
      else {
        // 有效的非单例此时必须至少出现两次。
        ceph_assert(hash_tab[tab_idx].val.count > 1);
        // 每组只增加一次，不能把该字段当成额外副本总数。
        p_dedup_stats->unique_count ++;
      }
    }
  }

} // namespace rgw::dedup

#if 0
#include <climits>
#include <cstdlib>
#include <iostream>
#include <cmath>
#include <iomanip>
#include <random>

//---------------------------------------------------------------------------
int main()
{
  static constexpr unsigned MAX_ENTRIES = 1024;
  rgw::dedup::key_t *key_tab = new rgw::dedup::key_t[MAX_ENTRIES];
  if (!key_tab) {
    std::cerr << "faild alloc!" << std::endl;
    return 1;
  }
  rgw::dedup::key_t *p_key = key_tab;
  //rgw::dedup::dedup_table_t tab(MAX_ENTRIES + MAX_ENTRIES/5);
  rgw::dedup::dedup_table_t tab(MAX_ENTRIES);

  std::cout << "sizeof(key)=" << sizeof(rgw::dedup::key_t) << std::endl;
  // Seed with a real random value, if available
  std::random_device r;
  // Choose a random mean between 1 ULLONG_MAX
  std::default_random_engine e1(r());
  std::uniform_int_distribution<uint64_t> uniform_dist(1, std::numeric_limits<uint64_t>::max());

  for (unsigned i = 0; i < MAX_ENTRIES; i++) {
    uint64_t md5_high  = uniform_dist(e1);
    uint64_t md5_low   = uniform_dist(e1);
    uint32_t size_4k_units  = std::rand();
    uint16_t num_parts = std::rand();
    //std::cout << std::hex << md5_high << "::" << md5_low << "::" << block_id << std::endl;
    rgw::dedup::key_t key(md5_high, md5_low, size_4k_units, num_parts);
    *p_key = key;
    p_key++;
  }
  work_shard_t work_shard = 3;
  for (unsigned i = 0; i < MAX_ENTRIES; i++) {
    disk_block_id_t block_id(worker_id, std::rand());
    tab.add_entry(key_tab+i, block_id, 0, false, false);
  }
  double avg = (double)total / MAX_ENTRIES;
  std::cout << "Insert::num entries=" << MAX_ENTRIES << ", total=" << total
            << ", avg=" << avg << ", max=" << max << std::endl;
  std::cout << "==========================================\n";

  total = 0;
  max = 0;
  for (unsigned i = 0; i < MAX_ENTRIES; i++) {
    tab.find_entry(key_tab+i);
  }
  avg = (double)total / MAX_ENTRIES;
  std::cout << "Find::num entries=" << MAX_ENTRIES << ", total=" << total
            << ", avg=" << avg << ", max=" << max << std::endl;
  std::cout << "==========================================\n";
  tab.remove_singletons_and_redistribute_keys();
  tab.print_redistribute_stats();
  tab.stat_counters_reset();
  std::cout << "==========================================\n";
  total = 0;
  max = 0;
  uint32_t cnt = 0;
  for (unsigned i = 0; i < MAX_ENTRIES; i++) {
    rgw::dedup::key_t *p_key = key_tab+i;
    tab.find_entry(p_key);
    cnt++;
#if 0
    if (p_key->md5_high % 5 == 0) {
      tab.find_entry(p_key);
      cnt++;
    }
#endif
  }
  avg = (double)total / cnt;
  std::cout << "num entries=" << cnt << ", total=" << total
            << ", avg=" << avg << ", max=" << max << std::endl;
}
#endif
