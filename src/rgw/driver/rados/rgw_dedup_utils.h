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
#include <string>
#include "include/rados/buffer.h"
#include "include/encoding.h"
#include "common/Formatter.h"
#include "common/ceph_json.h"
#include <time.h>
#include <chrono>
#include "include/utime.h"
#include "include/encoding.h"
#include "common/dout.h"

#define FULL_DEDUP_SUPPORT

namespace rgw::dedup {
  using namespace std::chrono;
  // 标识分摊桶索引扫描工作的分片。
  using work_shard_t   = uint16_t;
  // 标识按摘要聚集候选记录的分片。
  using md5_shard_t    = uint16_t;

  // 限速窗口为一秒，等待及累计时间均换算为微秒。
  const uint64_t MICROSECONDS_PER_SECOND = 1000000;
  // settings to help debug small systems
  // 小规模扫描配置的工作分片数下限。
  const work_shard_t MIN_WORK_SHARD = 2;
  // 摘要分片使用独立的最小规模。
  const md5_shard_t  MIN_MD5_SHARD  = 4;

  // Those are the correct values for production system
  // 工作分片上限为第二轮预留一个编码值。
  const work_shard_t MAX_WORK_SHARD = 255;
  // 摘要分片配置上限小于编号位域所能表示的最大值。
  const md5_shard_t  MAX_MD5_SHARD  = 2048;

  // 无有效扫描分片时使用超出正常范围的哨兵。
  const work_shard_t NULL_WORK_SHARD = 0xFFFF;
  // 摘要分片的无效值也必须与合法编号分离。
  const md5_shard_t  NULL_MD5_SHARD  = 0xFFFF;
  // 通用分片参数用此值表示未指定。
  const unsigned     NULL_SHARD      = 0xFFFF;

  // work_shard  is an 8 bits int with 255 legal values for the first iteration
  // and one value (0xFF) reserved for second iteration
  // 工作分片编码只保留低八位的取值范围。
  const unsigned     WORK_SHARD_HARD_LIMIT = 0x0FF;
  // md5_shard_t is a 12 bits int with 4096 possible values
  // 摘要分片编号需能放入十二位。
  const unsigned     MD5_SHARD_HARD_LIMIT  = 0xFFF;

  // 编译期检查两类配置上限都不会与哨兵冲突或超出编码范围。
  static_assert(MAX_WORK_SHARD < NULL_WORK_SHARD);
  static_assert(MAX_WORK_SHARD < NULL_SHARD);
  static_assert(MAX_WORK_SHARD <= WORK_SHARD_HARD_LIMIT);
  static_assert(MAX_MD5_SHARD  < NULL_MD5_SHARD);
  static_assert(MAX_MD5_SHARD  < NULL_SHARD);
  static_assert(MAX_MD5_SHARD  <= MD5_SHARD_HARD_LIMIT);

  // Limit the number of duplicates allowed per unique object to control
  // the number of ref_count entries in the SRC-OBJ
  // 限制同一来源的共享规模，约束源对象引用记录数。
  const uint8_t MAX_COPIES_PER_OBJ = 128;

  //---------------------------------------------------------------------------
  // 区分无任务、仅估算收益和实际执行去重。
  enum dedup_req_type_t {
    DEDUP_TYPE_NONE     = 0,
    DEDUP_TYPE_ESTIMATE = 1,
    DEDUP_TYPE_EXEC     = 2
  };

  std::ostream& operator<<(std::ostream &out, const dedup_req_type_t& dedup_type);

  // 用固定一秒窗口控制后台调用频率，获取令牌依赖单线程推进。
  class alignas(8) Throttle {
    // 允许布局检查函数核对私有上限字段的位置。
    friend void validate_max_calls_offset();
  public:
    // @max_calls_per_sec - max requests per second allowed, 0 means unlimited
    // disbaled by default
    // 初始化时立即用给定上限填充首个窗口。
    Throttle(uint32_t max_calls_per_sec=0) {
      set_max_calls_per_sec(max_calls_per_sec);
      reset();
    }

    // set the number of calls per second
    // zero means unlimited
    // 只改每秒调用上限，现有令牌要到下次重置才刷新。
    inline void set_max_calls_per_sec(uint32_t max_calls_per_sec) {
      max_calls = max_calls_per_sec;
    }

    // 读取配置上限，供持久化时保存。
    inline uint32_t get_max_calls_per_second() const {
      return max_calls;
    }

    // 返回实例累计发生的限速休眠次数。
    inline uint64_t get_sleep_events() const {
      return sleep_events;
    }

    // 返回累计请求的休眠微秒数，不包含调度延迟。
    inline uint64_t get_sleep_time_usec() const {
      return sleep_time_usec;
    }

    // 将上限置零使后续获取直接通过。
    inline void disable() {
      set_max_calls_per_sec(0);
    }

    // 零表示不限速，不能解释为禁止调用。
    inline bool is_disabled() const {
      return (max_calls == 0);
    }

    // Blocks until allowed to proceed
    // 每次放行消耗一个令牌，窗口耗尽时阻塞调用线程。
    void acquire() {
      // 关闭限速时不扣减令牌也不更新窗口。
      if (is_disabled()) {
        return;
      }
      // Should work fine without atomic since acquire is single threaded
      // 用单调时钟测量距窗口开始的时间。
      const steady_clock::time_point now = steady_clock::now();
      // 转成整微秒以便计算剩余等待。
      uint64_t elapsed_usec = duration_cast<microseconds>(now - last_reset).count();
      // 满一秒或起点晚于当前时间时重新开窗。
      if (elapsed_usec >= MICROSECONDS_PER_SECOND || last_reset > now) {
        // Renew tokens if a second (or more) has passed since last_reset
        // 新窗口不累积此前未用完的额度。
        reset();
        // 本次调用也占用新窗口的一次额度。
        --tokens;
        return;
      }

      // 本窗口尚有余额就立即放行。
      if (tokens > 0) {
        --tokens;
        return;
      }

      // if reached here, all tokens were exhausted, wait for the next time slot
      // 走到这里时窗口尚未结束且额度已用尽。
      ceph_assert(MICROSECONDS_PER_SECOND > elapsed_usec);
      // 只等待当前窗口余下的微秒数。
      uint64_t wait_time_usec = MICROSECONDS_PER_SECOND - elapsed_usec;
      // 在休眠前累计次数和计划时长。
      sleep_events ++;
      sleep_time_usec += wait_time_usec;

      // 同步等待期间调用线程不会继续访问后端。
      std::this_thread::sleep_for(microseconds(wait_time_usec));
      // After sleeping, reset and return
      // 从实际醒来时刻计新窗口，并扣除本次调用。
      reset();
      tokens --;
    }

  private:
    // 重新装满当前窗口，累计休眠统计跨窗口保留。
    void reset() {
      // atomic operation because it is 8 Bytes aligned
      // 重置时才将最新配置复制为可用次数。
      tokens = max_calls;
      // 以本次重置时刻作为下一次计算的起点。
      last_reset = steady_clock::now();
    }

    // @max_calls must be the first data member to guarantee 8 Bytes alignment
    // 每秒上限在内存中为三十二位，首字段位置由静态断言检查。
    uint32_t max_calls;
    // 当前窗口剩余调用次数。
    uint32_t tokens;
    // 当前窗口对应的单调时钟起点。
    steady_clock::time_point last_reset;
    // 自实例创建以来需要等待的次数。
    uint64_t sleep_events = 0;
    // 累计传给休眠函数的微秒数。
    uint64_t sleep_time_usec = 0;
  } __attribute__ ((aligned (8)));

  // 只检查布局，不提供线程间同步。
  void validate_max_calls_offset();
  // 编码限速配置，跳过本地窗口和累计统计。
  void encode(const Throttle& t, ceph::bufferlist& bl);
  // 恢复调用上限，沿用接收实例的窗口状态。
  void decode(Throttle& t, ceph::bufferlist::const_iterator& bl);

  // 按候选表中的键分组估计可共享的重复数据。
  struct dedup_stats_t {
    // 合并不同分片已算出的组数、重复数和收益。
    dedup_stats_t& operator+=(const dedup_stats_t& other);

    // 只出现一次的已占用键数。
    uint64_t singleton_count = 0;
    // 出现多次的键按组计一次。
    uint64_t unique_count = 0;
    // 对估算可节省字节数非零的重复项计数。
    uint64_t duplicate_count = 0;
    // 使用块粒度长度估出的可共享字节数。
    uint64_t dedup_bytes_estimate = 0;
  };

  std::ostream& operator<<(std::ostream &out, const dedup_stats_t& stats);
  // 以固定顺序保存三类计数及字节估值。
  void encode(const dedup_stats_t& ds, ceph::bufferlist& bl);
  // 覆盖读入一份估算结果，跨分片累加另行执行。
  void decode(dedup_stats_t& ds, ceph::bufferlist::const_iterator& bl);

  // 工作分片从桶索引筛选候选并写中间记录时的统计。
  struct worker_stats_t {
    // 累加数量和字节总量，最大记录长度取较大值。
    worker_stats_t& operator +=(const worker_stats_t& other);
    void dump(Formatter *f, unsigned num_shards = 0) const;

    // 通过索引 ETag 解析的输入对象数，包含随后被过滤的对象。
    uint64_t ingress_obj = 0;
    // 将计费长度按四千零九十六字节向上取整后的总量。
    uint64_t ingress_obj_bytes = 0;
    // 扫描阶段向中间存储输出的记录数。
    uint64_t egress_records = 0;
    // 承载输出记录的数据块数。
    uint64_t egress_blocks = 0;
    // 汇集输出块后写出的批次数。
    uint64_t egress_slabs = 0;
    // 批量写入中间数据失败的次数。
    uint64_t write_slab_failure = 0;
    // 访问桶索引前因额度耗尽而休眠的次数。
    uint64_t bidx_throttle_sleep_events = 0;
    // 桶索引限速器累计计划等待的微秒数。
    uint64_t bidx_throttle_sleep_time_usec = 0;

    // 通过筛选并进入制表阶段的普通对象数。
    uint64_t single_part_objs = 0;
    // 通过筛选的分段对象数，包含低于大小门槛者。
    uint64_t multipart_objs = 0;
    // 因分段布局仍被接纳的小对象数。
    uint64_t small_multipart_obj = 0;

    // 存储类别过滤后属于标准类别的对象数。
    uint64_t default_storage_class_objs = 0;
    // 标准类别对象按块取整后的字节总量。
    uint64_t default_storage_class_objs_bytes = 0;

    // 通过类别过滤的非标准类别对象数。
    uint64_t non_default_storage_class_objs = 0;
    // 非标准类别对象按块取整后的字节总量。
    uint64_t non_default_storage_class_objs_bytes = 0;

    // 索引 ETag 解析失败的条目数。
    uint64_t ingress_corrupted_etag = 0;

    // 低于门槛而跳过的普通对象估算字节数。
    uint64_t ingress_skip_too_small_bytes = 0;
    // 低于门槛而跳过的普通对象个数。
    uint64_t ingress_skip_too_small = 0;

    // 桶名过滤命中次数，计数单位是桶。
    uint64_t ingress_skip_filtered_bucket = 0;
    // 对象因存储类别不在允许范围而跳过的次数。
    uint64_t ingress_skip_filtered_storage_class = 0;
    // 池不支持截断时跳过的头部内普通标准对象数。
    uint64_t ingress_skip_no_truncate_support = 0;
    // 无法拆头而跳过的对象按块取整后的字节数。
    uint64_t ingress_skip_no_truncate_support_bytes = 0;

    // 由桶索引构造的单条候选记录最大字节长度。
    uint64_t max_bidx_record_length = 0;
    // 候选记录自身累计字节数，不含所指对象正文。
    uint64_t total_bidx_record_length = 0;

    // 中间记录长度超过格式上限的次数。
    uint64_t failed_rec_overflow = 0;
    // 校验中间记录时版本不受支持的次数。
    uint64_t failed_wrong_ver = 0;

    // 工作分片结束与开始的时间差，单独保存而不参与累加。
    utime_t  duration = {0, 0};
  };
  std::ostream& operator<<(std::ostream &out, const worker_stats_t &s);
  // 保存扫描结果、过滤原因、记录长度及耗时。
  void encode(const worker_stats_t& w, ceph::bufferlist& bl);
  // 恢复单个工作分片的统计快照。
  void decode(worker_stats_t& w, ceph::bufferlist::const_iterator& bl);


  // 摘要分片从建表、复查头属性到共享正文各阶段的计数。
  struct md5_stats_t {
    // 合并分片计数并保留最大属性记录长度。
    md5_stats_t& operator +=(const md5_stats_t& other);
    void dump(Formatter *f) const;

    // 嵌套保存候选分组及预估收益。
    dedup_stats_t big_objs_stat;
    // 从中间存储读入的批次数。
    uint64_t ingress_slabs = 0;
    // 两轮扫描之间重新加载桶失败的次数。
    uint64_t ingress_failed_load_bucket = 0;
    // 按索引键无法取得对象句柄的次数。
    uint64_t ingress_failed_get_object = 0;
    // 已有句柄但读取头属性失败的次数。
    uint64_t ingress_failed_get_obj_attrs = 0;
    // 头属性中缺失或无法解析 ETag 的次数。
    uint64_t ingress_corrupted_etag = 0;
    // 追加属性记录时返回无效参数的次数。
    uint64_t ingress_corrupted_obj_attrs = 0;
    // 因存在加密属性而排除的对象数。
    uint64_t ingress_skip_encrypted = 0;
    // 被排除的加密对象按块取整后的字节数。
    uint64_t ingress_skip_encrypted_bytes = 0;
    // 保留压缩属性并继续检查的对象数。
    uint64_t ingress_compressed = 0;
    // 这些压缩对象按索引逻辑长度取整的字节数。
    uint64_t ingress_compressed_bytes = 0;
    // 因配置跳过压缩对象的次数。
    uint64_t ingress_skip_compressed = 0;
    // 被跳过压缩对象按块取整的字节数。
    uint64_t ingress_skip_compressed_bytes = 0;
    // 头属性重建的候选键与先前索引键不一致的次数。
    uint64_t ingress_skip_changed_objs = 0;
    // 去重路径不支持逐项显式清单而跳过的数量。
    uint64_t ingress_skip_explicit_objs = 0;
    // 追加写标记或不支持的规则组合触发的跳过次数。
    uint64_t ingress_skip_alibaba = 0;

    // 对已共享清单按候选规则估算的可共享字节数。
    uint64_t shared_manifest_dedup_bytes = 0;
    // 已有共享来源时跳过的其他共享清单对象数。
    uint64_t skipped_shared_manifest = 0;
    // 建表后被清除且低于大小门槛的记录数。
    uint64_t skipped_purged_small = 0;
    // 查表未命中且满足大小条件的孤立候选数。
    uint64_t skipped_singleton = 0;
    // 孤立候选按块取整后的字节数。
    uint64_t skipped_singleton_bytes = 0;
    // 同一来源的引用规模越过上限而跳过的次数。
    uint64_t skipped_too_many_copies = 0;
    // 块号和记录号均指向来源自身的次数。
    uint64_t skipped_source_record = 0;
    // 源和目标引用标签相同而判为重复记录的次数。
    uint64_t duplicate_records = 0;
    // 分组后逐字节长度复核不一致的次数。
    uint64_t size_mismatch = 0;
    // 强摘要比较不一致的次数。
    uint64_t hash_mismatch = 0;
    // 根据表中位置加载来源记录失败的次数。
    uint64_t failed_src_load = 0;
    // 从块内解析记录失败的次数。
    uint64_t failed_rec_load = 0;
    // 从批数据读取块失败的次数。
    uint64_t failed_block_load = 0;
    // 属性记录超过允许长度的次数。
    uint64_t failed_rec_overflow = 0;
    // 中间记录版本校验失败的次数。
    uint64_t failed_wrong_ver = 0;

    // 头属性或清单尾部的存储类别与候选记录不一致的次数。
    uint64_t different_storage_class = 0;
    // 来源无需拆头但缺少有效强摘要的次数。
    uint64_t invalid_hash_no_split_head = 0;
    // 无法为候选恢复有效存储类别编号的次数。
    uint64_t invalid_storage_class_mapping = 0;
    // 清理候选表后找不到对应组的目标数。
    uint64_t singleton_after_purge = 0;
    // 清理后仍带共享清单标记的目标数。
    uint64_t shared_manifest_after_purge = 0;
    // 为拆头阶段缺失尾部放置的情况保留计数。
    uint64_t split_head_no_tail_placement = 0;
    // 检查拆头条件时因池不支持原子截断而返回假的次数。
    uint64_t split_head_skip_no_truncate = 0;
    // 写入返回的块内记录号达到或超过上限的次数。
    uint64_t illegal_rec_id = 0;
    // 遍历批数据时未找到末块标记的次数。
    uint64_t missing_last_block_marker = 0;

    // 从对象属性取得可用强摘要的次数。
    uint64_t valid_hash_attrs = 0;
    // 对象属性未提供有效强摘要的次数。
    uint64_t invalid_hash_attrs = 0;
    // 设置强摘要属性的尝试次数，包含写操作尚未提交时的计数。
    uint64_t set_hash_attrs = 0;
    // 对比尾条带发现两侧已引用同一底层对象的次数。
    uint64_t skip_shared_tail_objs = 0;
    // 为跳过强摘要比较的路径保留统计位置。
    uint64_t skip_hash_cmp = 0;
    // 为清单使用原始对象地址的情况保留计数。
    uint64_t manifest_raw_obj = 0;
    // 清单缺少尾部放置信息的次数。
    uint64_t manifest_no_tail_placement = 0;
    // 回滚时尝试删除新尾对象的次数，删除失败也会计入。
    uint64_t rollback_tail_obj = 0;
    // 拆头时独占创建尾对象遇到同名对象的次数。
    uint64_t failed_split_head_creat = 0;
    // 为来源写操作加入清单更新和头部截断的次数。
    uint64_t split_head_src = 0;
    // 为目标写操作加入头部截断的次数。
    uint64_t split_head_tgt = 0;
    // 目标拆头后成功去重的块对齐字节数。
    uint64_t split_head_dedup_bytes = 0;
    // 为原先未压缩的目标安排写入来源压缩属性的次数。
    uint64_t set_compression_on_tgt = 0;
    // 来源未压缩时为目标安排删除旧压缩属性的次数。
    uint64_t clear_compression_on_tgt = 0;
    // 成功去重时两侧都带压缩信息的对象数。
    uint64_t deduped_compressed_objects = 0;
    // 成功后首次把来源标为共享清单提供者的次数。
    uint64_t set_shared_manifest_src = 0;
    // 成功加载到候选表的记录数。
    uint64_t loaded_objects = 0;
    // 进入复查的记录数，后续发现已清除的小对象会扣回。
    uint64_t processed_objects = 0;
    // counter is using on-disk size affected by block-size
    // 执行成功时每个目标递增一次，计量单位是对象。
    uint64_t deduped_objects = 0;
    // counter is using s3 byte size disregarding the on-disk size affected by block-size
    // 成功目标按可共享范围累计的字节数，执行路径传入块对齐长度。
    uint64_t deduped_objects_bytes = 0;
    // 执行共享操作失败的次数。
    uint64_t failed_dedup = 0;
    // 元数据访问限速导致的累计休眠次数。
    uint64_t md_throttle_sleep_events = 0;
    // 元数据访问限速的累计计划休眠微秒数。
    uint64_t md_throttle_sleep_time_usec = 0;
    // 向候选表装入记录失败的次数。
    uint64_t failed_table_load = 0;
    // 存储类别重映射容量溢出的次数。
    uint64_t failed_map_overflow = 0;
    // 记录过大而改为后续回读头属性的次数。
    uint64_t remote_attrs_records = 0;
    // 按需回读源或目标头属性失败的次数。
    uint64_t failed_remote_attrs_fetch = 0;
    // 加入中间存储前统计的属性记录最大字节长度。
    uint64_t max_attrs_record_length = 0;
    // 所有属性记录的累计字节长度。
    uint64_t total_attrs_record_length = 0;
    // 对应长度统计的样本条数。
    uint64_t attrs_record_count = 0;
    // 摘要分片写出中间批数据失败的次数。
    uint64_t write_slab_failure = 0;
    // 本分片的实际处理时间差，不参与跨分片求和。
    utime_t  duration = {0, 0};
  };
  std::ostream &operator<<(std::ostream &out, const md5_stats_t &s);
  // 依次写出估算、处理结果、失败原因和耗时。
  void encode(const md5_stats_t& m, ceph::bufferlist& bl);
  // 按协议顺序覆盖恢复单份摘要分片统计。
  void decode(md5_stats_t& m, ceph::bufferlist::const_iterator& bl);

  // 提取用于构造候选键的摘要与上传段数。
  struct parsed_etag_t {
    // 前十六个十六进制字符对应的高半部。
    uint64_t md5_high;  // High Bytes of the Object Data MD5
    // 后十六个十六进制字符对应的低半部。
    uint64_t md5_low;   // Low  Bytes of the Object Data MD5
    // 连字符后的十进制段数，零按普通对象处理。
    uint16_t num_parts; // How many parts were used in multipart upload
                        // Setting num_parts to zero when multipart is not used
  };

#define DIV_UP(a, b) ( ((a)+(b-1)) / b)
  // CEPH min allocation unit on disk is 4KB
  // TBD: take from config
  // 估算统一采用四千零九十六字节粒度，不查询实际池配置。
  static constexpr uint64_t DISK_ALLOC_SIZE = 4*1024;
  // 16 bytes hexstring  -> 8 Byte uint64_t
  // 每十六个十六进制字符恰好表示一个六十四位整数。
  static inline constexpr unsigned HEX_UNIT_SIZE = 16;

  //---------------------------------------------------------------------------
  // 按估算粒度向上取整，不足一块仍计一块。
  static inline uint64_t byte_size_to_disk_blocks(uint64_t byte_size) {
    return DIV_UP(byte_size, DISK_ALLOC_SIZE);
  }

  //---------------------------------------------------------------------------
  // 由块数恢复对齐字节数，无法还原末块实际占用。
  static inline uint64_t disk_blocks_to_byte_size(uint64_t disk_blocks) {
    return disk_blocks * DISK_ALLOC_SIZE;
  }

  //---------------------------------------------------------------------------
  // ceph store full blocks so need to round up and multiply by block_size
  // 将对象长度统一到候选表使用的块粒度。
  static inline uint64_t calc_on_disk_byte_size(uint64_t byte_size) {
    // 先计算占用单元数，再换回字节供门槛比较。
    uint64_t size_4k_units = byte_size_to_disk_blocks(byte_size);
    return disk_blocks_to_byte_size(size_4k_units);
  }

  // 后台通知用枚举值区分中止、暂停、恢复、重启和调速。
  enum urgent_msg_t {
    URGENT_MSG_NONE = 0,
    URGENT_MSG_ABORT,
    URGENT_MSG_PASUE,
    URGENT_MSG_RESUME,
    URGENT_MSG_RESTART,
    URGENT_MSG_THROTTLE,
    URGENT_MSG_INVALID
  };
  // 越界消息编号映射到无效名称。
  const char* get_urgent_msg_names(int msg);
  // 限速动作按操作类别解释数值，具体支持范围由接收端判断。
  enum op_type_t {
    NO_OP = 0,
    BUCKET_INDEX_OP,
    METADATA_ACCESS_OP,
    DATA_READ_WRITE_OP,
    STAT,
    INVALID_OP
  };

  // 一项控制请求只指定一个操作类别及其限额。
  struct throttle_action_t {
    // 接收端按此字段选择桶索引或元数据限速器。
    op_type_t op_type;
    // 上述两类以每秒调用次数为单位，零表示解除限制。
    uint32_t  limit;
  };
  // 将操作编号和限额封装为独立的版本化动作。
  void encode(const throttle_action_t& m, ceph::bufferlist& bl);
  // 还原动作字段，不在此校验接收端是否支持。
  void decode(throttle_action_t& m, ceph::bufferlist::const_iterator& bl);
  std::ostream& operator<<(std::ostream &out, const throttle_action_t& action);
  // 一条调速通知可以顺序携带多个动作。
  struct throttle_msg_t {
    // 保留发送顺序，同类动作可能多次改写上限。
    std::vector<throttle_action_t> vec;
  };

  std::ostream& operator<<(std::ostream &out, const throttle_msg_t& msg);
  // 在消息版本头内编码整个动作序列。
  void encode(const throttle_msg_t& m, ceph::bufferlist& bl);
  // 缓冲区解码错误由通知接收方捕获并应答。
  void decode(throttle_msg_t& m, ceph::bufferlist::const_iterator& bl);

  // 解析左闭右开的十六进制范围，最多十六个字符。
  bool hex2int(const char *p, const char *p_end, uint64_t *p_val);
  // 从摘要文本及可选段数构造候选键所需字段。
  bool parse_etag_string(const std::string& etag, parsed_etag_t *parsed_etag);
  // 向已有缓冲区追加不带引号的 ETag 文本。
  void etag_to_bufferlist(uint64_t md5_high, uint64_t md5_low, uint16_t num_parts,
                          ceph::bufferlist *bl);
  // 返回连续数据的借用指针，跨片时使用调用者提供的暂存区。
  const char* get_next_data_ptr(bufferlist::const_iterator &bl_itr,
                                char data_buff[],
                                size_t len,
                                const DoutPrefixProvider* dpp);

  //---------------------------------------------------------------------------
  // 按分段标记和字节门槛初筛，后续仍需复核对象属性。
  static inline bool dedupable_object(bool     multipart_object,
                                      uint64_t min_obj_size_for_dedup,
                                      uint64_t object_byte_size)
  {
    // all multipart objects are dedupable because the head-object is empty
    // otherwise make sure object_byte_size is large enough
    // 分段正文全部位于尾部，普通对象须达到指定下限。
    return (multipart_object || object_byte_size >= min_obj_size_for_dedup);
  }

  //---------------------------------------------------------------------------
  // 按头部是否可共享估算单个重复目标能节省的字节数。
  static inline uint64_t calc_deduped_bytes(uint32_t head_obj_size,
                                            uint32_t min_obj_size_for_dedup,
                                            bool     split_head,
                                            uint16_t num_parts,
                                            uint64_t size_bytes)
  {
    // 非零段数优先于大小限制，分段对象按全长估算。
    if (num_parts > 0) {
      // multipart objects with an empty head i.e. we achive full dedup
      return size_bytes;
    }
    // 普通对象未达到最小长度时即使允许拆头也不计收益。
    else if (size_bytes < min_obj_size_for_dedup) {
      return 0;
    }
    // 可拆头时内联正文能移到尾部，整段都计入。
    else if (split_head) {
      // Head is splitted into an empty obj and a new tail enabling a full dedup
      return size_bytes;
    }
    else {
      // reduce the head size which is not dedup
      // 保留头部时至多扣掉对象全长，避免无符号减法下溢。
      return size_bytes - std::min(size_bytes, (uint64_t)head_obj_size);
    }
  }

} //namespace rgw::dedup
