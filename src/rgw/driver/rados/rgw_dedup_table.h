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
#include <cstdint>
#include <cstddef>
#include <iterator>
#include "common/dout.h"
#include "rgw_dedup_store.h"
namespace rgw::dedup {

  // 来源候选按对象压缩方式与放置策略的一致程度分级。
  enum compression_match_level_t : uint8_t {
    // 首遍未读取属性或压缩设置不匹配时使用最低等级。
    COMPRESSION_MATCH_NONE    = 0,
    // 两边都启用压缩但算法不同，优先于完全不匹配。
    COMPRESSION_MATCH_PARTIAL = 1,  // both compressed, different algo
    // 两边方式相同即完全匹配，包括都未压缩。
    COMPRESSION_MATCH_EXACT   = 2,  // object type == placement type
  };

  // 24 Bytes key
  // 聚合索引候选所用的紧凑键，键相等仍需后续强哈希核验。
  struct key_t {
    // 默认构造不初始化各字段，比较前须填入完整键。
    key_t() { ;}
    // 用索引摘要、向上取整的块数、分段数及分片内类别编号构造键。
    key_t(uint64_t _md5_high,
          uint64_t _md5_low,
          uint32_t _size_4k_units,
          uint16_t _num_parts,
          uint8_t  _stor_class_idx) {
      // 摘要的两半都参与判等，即使定位槽位只用低半部。
      md5_high       = _md5_high;
      md5_low        = _md5_low;
      // 同摘要但块数、分段数或存储类不同的记录分组处理。
      size_4k_units  = _size_4k_units;
      num_parts      = _num_parts;
      stor_class_idx = _stor_class_idx;
      // 整键按字节比较，保留字节也必须有确定值。
      pad8           = 0;
    }

    // 比较全部二十四字节，不用散列槽位判断相等。
    bool operator==(const struct key_t& other) const {
      return (memcmp(this, &other, sizeof(other)) == 0);
    }

    // 线性探测依靠同一判等规则跳过冲突项。
    bool operator!=(const struct key_t& other) const {
      return !operator==(other);
    }

    // 直接用摘要低半部计算起始槽，碰撞由完整键区分。
    uint64_t hash() const {
      // The MD5 is already a hashing function so no need for another hash
      return this->md5_low;
    }

    // 分段数非零时按分段上传对象估算可共享空间。
    bool multipart_object() const {
      return num_parts > 0;
    }

    // 从索引条目的实体标签解析出的摘要高半部。
    uint64_t md5_high;      // High Bytes of the Object Data MD5
    // 摘要低半部兼作探测起点的散列值。
    uint64_t md5_low;       // Low  Bytes of the Object Data MD5
    // 逻辑字节数向上取整后的四千零九十六字节块数。
    uint32_t size_4k_units; // Object size in 4KB units max out at 16TB (AWS MAX-SIZE is 5TB)
    // 分段上传的段数，普通对象为零。
    uint16_t num_parts;     // How many parts were used in multipart upload (AWS MAX-PART is 10,000)
    // 当前摘要分片内重映射得到的存储类编号。
    uint8_t  stor_class_idx;// storage class id
    // 固定为零的比较字节，使紧凑键占满二十四字节。
    uint8_t  pad8;
  } __attribute__((__packed__));
  // 防止布局变化破坏每槽的内存预算。
  static_assert(sizeof(key_t) == 24);

  // 每个摘要分片借用一块内存建表，只保存候选键和来源记录位置。
  class dedup_table_t {
    // 用一字节同时记录槽位占用、来源状态与压缩匹配等级。
    struct __attribute__ ((packed)) table_flags_t {
    private:
      // 来源已有可复用的强哈希标记。
      static constexpr uint8_t RGW_TABLE_FLAG_HAS_VALID_HASH            = 0x01;
      // 已提供共享清单的来源不再参与替换。
      static constexpr uint8_t RGW_TABLE_FLAG_SHARED_MANIFEST           = 0x02;
      // 探测仅凭此位判断槽位是否有效。
      static constexpr uint8_t RGW_TABLE_FLAG_OCCUPIED                  = 0x04;
      // 对象与放置策略压缩方式一致。
      static constexpr uint8_t RGW_TABLE_FLAG_COMPRESSION_EXACT_MATCH   = 0x08;
      // 对象和策略都使用压缩但算法不同。
      static constexpr uint8_t RGW_TABLE_FLAG_COMPRESSION_PARTIAL_MATCH = 0x10;
    public:
      // 初始无占用位，也没有可继承的来源属性。
      table_flags_t() : flags(0) {}
      // 从已有位组合恢复标记，构造时不校验互斥关系。
      table_flags_t(uint8_t _flags) : flags(_flags) {}
      // 清槽时一并丢弃原来源的属性位。
      inline void clear() { this->flags = 0; }
      // 查询是否已记录来源强哈希有效。
      inline bool has_valid_hash() const { return ((flags & RGW_TABLE_FLAG_HAS_VALID_HASH) != 0); }
      // 只设置哈希位，保留原有共享状态。
      inline void set_has_valid_hash()  { flags |= RGW_TABLE_FLAG_HAS_VALID_HASH; }
      // 选源前检查当前清单是否已被共享。
      inline bool has_shared_manifest() const { return ((flags & RGW_TABLE_FLAG_SHARED_MANIFEST) != 0); }
      // 将已共享的来源固定为该组后续使用的来源。
      inline void set_shared_manifest() { flags |= RGW_TABLE_FLAG_SHARED_MANIFEST; }
      // 空槽终止探测，即使内存中还保留旧键。
      inline bool is_occupied() const {return ((this->flags & RGW_TABLE_FLAG_OCCUPIED) != 0); }
      // 发布槽内的键值为有效项。
      inline void set_occupied() {this->flags |= RGW_TABLE_FLAG_OCCUPIED; }
      // 只撤销占用，不清除其他状态位。
      inline void clear_occupied() { this->flags &= ~RGW_TABLE_FLAG_OCCUPIED; }
      // 优先检查最高压缩匹配等级。
      inline bool has_compression_exact_match() const { return ((flags & RGW_TABLE_FLAG_COMPRESSION_EXACT_MATCH) != 0); }
      // 标记与放置策略完全一致的来源。
      inline void set_compression_exact_match() { flags |= RGW_TABLE_FLAG_COMPRESSION_EXACT_MATCH; }
      // 查询两边均压缩但算法不同的情况。
      inline bool has_compression_partial_match() const { return ((flags & RGW_TABLE_FLAG_COMPRESSION_PARTIAL_MATCH) != 0); }
      // 为部分匹配的候选设置次优等级。
      inline void set_compression_partial_match() { flags |= RGW_TABLE_FLAG_COMPRESSION_PARTIAL_MATCH; }
    private:
      // 各位共同描述当前来源，重新选源时随新值重建。
      uint8_t flags;
    };

  public:
    // 8 Bytes Value
    // 一个值定位一条来源记录，计数含义随处理阶段变化。
    struct value_t {
      friend class dedup_table_t;
      // 默认输出值不指向有效来源，查找成功后才可读取。
      value_t() {
        // 块号和记录号使用全一哨兵，初始计数为零。
        this->block_idx = 0xFFFFFFFF;
        this->count  = 0;
        this->rec_id = 0xFF;
        this->flags.clear();
      }

      // 为首个候选或替换来源构造占用值，替换方另行继承组计数。
      value_t(disk_block_id_t block_id, record_id_t rec_id,
              bool shared_manifest,
              compression_match_level_t comp_match = COMPRESSION_MATCH_NONE) {
        // 同时保存块号与块内编号，才能定位记录。
        this->block_idx = block_id;
        this->count  = 1;
        this->rec_id = rec_id;
        // 新来源不继承旧来源的哈希和清单标志。
        this->flags.clear();
        this->flags.set_occupied();
        // 已共享的清单在后续比较中优先保留。
        if (shared_manifest) {
          flags.set_shared_manifest();
        }
        // 从空标记开始只设置一个匹配位，最低等级不设位。
        if (comp_match == COMPRESSION_MATCH_EXACT) {
          flags.set_compression_exact_match();
        } else if (comp_match == COMPRESSION_MATCH_PARTIAL) {
          flags.set_compression_partial_match();
        }
      }
      // 后台据此判断是否需要首次标记共享来源。
      inline bool has_shared_manifest() const {return flags.has_shared_manifest(); }
      // 返回该阶段的组内计数，供调用者限制来源引用规模。
      inline uint16_t        get_count() { return this->count; }
      // 取得存放来源记录的中间块编号。
      inline disk_block_id_t get_src_block_id() { return this->block_idx; }
      // 取得块内记录号，与块编号一起识别来源自身。
      inline record_id_t     get_src_rec_id() { return this->rec_id; }
      // 供后续强哈希检查判断来源是否已有有效标记。
      inline bool has_valid_hash() const {return flags.has_valid_hash(); }
      // 从位标志还原优先级，先检查完全匹配。
      inline compression_match_level_t compression_rank() const {
        if (flags.has_compression_exact_match()) return COMPRESSION_MATCH_EXACT;
        if (flags.has_compression_partial_match()) return COMPRESSION_MATCH_PARTIAL;
        // 两个匹配位均未设置时按最低等级参与选源。
        return COMPRESSION_MATCH_NONE;
      }
    private:
      // 去重成功后将该来源标记为已有共享清单。
      inline void set_shared_manifest_src() { this->flags.set_shared_manifest(); }
      // 属性阶段由调用者限制计数，此处直接递增。
      inline void inc_count() { count ++; }
      // 重排后复用计数字段，重新统计属性阶段的候选。
      inline void reset_count() { count = 0; }
      // 删除候选时清除所有标志，旧键值字节仍在槽内。
      inline void clear_flags() { flags.clear(); }
      // 来源强哈希写入成功后记下可复用状态。
      inline void set_has_valid_hash_src() { this->flags.set_has_valid_hash(); }
      // 只有首遍恰好出现一次的键属于单例。
      inline bool is_singleton() const { return (count == 1); }
      // 占用状态与计数独立，重排后零计数也可能有效。
      inline bool is_occupied() const { return flags.is_occupied(); }
      // 将槽标为有效而不重置其他来源位。
      inline void set_occupied() { this->flags.set_occupied();  }
      // 单独撤销占用位，不改变来源定位字段。
      inline void clear_occupied() { this->flags.clear_occupied(); }


      // 来源所在中间记录块的编号，并非用户对象的数据偏移。
      disk_block_id_t block_idx; // 32 bits
      // 首遍累计同键记录数，重排后从零开始重新计数。
      uint16_t        count;     // 16 bits
      // 在来源块内选择具体记录的单字节下标。
      record_id_t     rec_id;    //  8 bits
      // 保存占用状态及当前来源的属性。
      table_flags_t   flags;     //  8 bits
    } __attribute__((__packed__));
    // 固定值宽度以维持每项三十二字节的布局。
    static_assert(sizeof(value_t) == 8);

    // 借用调用者的缓冲区，容量以字节给出且须容纳至少一个完整槽。
    dedup_table_t(const DoutPrefixProvider* _dpp,
                  uint32_t _head_object_size,
                  uint32_t _min_obj_size_for_dedup,
                  bool     _split_head,
                  uint8_t *p_slab,
                  uint64_t slab_size);
    // 首遍插入或合并索引候选，并累加可节省字节的估算值。
    int add_entry(key_t *p_key,
                  disk_block_id_t block_id,
                  record_id_t rec_id,
                  bool shared_manifest,
                  compression_match_level_t comp_match,
                  dedup_stats_t *p_dedup_stats);

    // 属性阶段只更新已保留的键，调用前必须确认命中。
    void update_entry(key_t *p_key,
                      disk_block_id_t block_id,
                      record_id_t rec_id,
                      bool shared_manifest,
                      compression_match_level_t comp_match);

    // 命中时复制来源快照到输出参数，未命中返回负的无条目错误。
    int  get_val(const key_t *p_key, struct value_t *p_val /*OUT*/);

    // 仅当键和来源位置均匹配才为该组计数加一。
    int inc_count(const key_t *p_key, disk_block_id_t block_id, record_id_t rec_id);

    // 此处只声明共享来源专用接口，后台实际使用下方的组合接口。
    int set_shared_manifest_src_mode(const key_t *p_key,
                                     disk_block_id_t block_id,
                                     record_id_t rec_id);

    // 两个布尔参数分别请求置位，传假不会清除已有状态。
    int set_src_mode(const key_t *p_key,
                     disk_block_id_t block_id,
                     record_id_t rec_id,
                     bool set_shared_manifest_src,
                     bool set_has_valid_hash_src);

    // 在重排清零前分别统计单例键和有重复的键组。
    void count_duplicates(dedup_stats_t *p_dedup_stats);
    // 执行去重前剔除单例和过小对象，并为保留项重建探测路径。
    void remove_singletons_and_redistribute_keys();
  private:
    // 32 Bytes unified entries
    // 连续存放完整键值，使一次槽位移动同时迁移来源信息。
    struct table_entry_t {
      // 探测碰撞时用于逐字节判等的候选键。
      key_t key;
      // 决定槽是否有效并记录当前来源。
      value_t val;
    } __attribute__((__packed__));
    // 固定槽宽用于将共享缓冲区字节数换算为容量。
    static_assert(sizeof(table_entry_t) == 32);

    // 返回同键槽或首个空槽，查找缺失键时要求表内仍有空位。
    uint32_t find_entry(const key_t *p_key) const;
    // 只把可节省字节非零的重复记录计入估算统计。
    void     inc_counters(const key_t *p_key,
                          dedup_stats_t *p_dedup_stats);

    // 缓冲区可容纳的完整槽数，也是环形探测的模数。
    uint32_t       entries_count = 0;
    // 首遍累计插入的不同键数，清理阶段不会随腾空槽位递减。
    uint32_t       occupied_count = 0;
    // 普通对象不能共享头部时扣除的头部字节数上限。
    uint32_t       head_object_size;
    // 普通对象参与去重所需的最小字节数。
    uint32_t       min_obj_size_for_dedup;
    // 是否能将头部数据拆到尾部，从而按全量字节估算。
    bool           split_head;
    // 指向外部提供的连续槽区，表本身不释放该内存。
    table_entry_t *hash_tab = nullptr;

    // stat counters
    // 重排时偏离散列起点而需要重新探测的次数。
    uint64_t redistributed_count = 0;
    // 重新探测累计检查的槽数，包含每次起始槽。
    uint64_t redistributed_search_total = 0;
    // 单次重新探测访问的最大槽数。
    uint64_t redistributed_search_max = 0;
    // 重新探测仍落回原位置的次数。
    uint64_t redistributed_loopback = 0;
    // 搬移后恰好回到散列起点的次数。
    uint64_t redistributed_perfect = 0;
    // 清除单例、过小项或覆盖单例所释放的项数。
    uint64_t redistributed_clear = 0;
    // 已在散列起点而无需重新探测的次数。
    uint64_t redistributed_not_needed = 0;
    // 借用后台的日志前缀提供者，随该分片处理过程使用。
    const DoutPrefixProvider* dpp;
  };

} //namespace rgw::dedup
