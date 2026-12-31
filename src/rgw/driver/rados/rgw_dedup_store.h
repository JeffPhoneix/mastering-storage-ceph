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
#include "rgw_common.h"
#include "rgw_realm_reloader.h"
#include <string>
#include <unordered_map>
#include <variant>
#include <iostream>
#include <ostream>
#include <cstring>
#include <boost/endian/conversion.hpp>
#include <string>
#include "include/rados/rados_types.hpp"
#include "include/rados/buffer.h"
#include "include/rados/librados.hpp"
#include "rgw_dedup_utils.h"
#include "BLAKE3/c/blake3.h"

namespace rgw::dedup {
  // 去重表使用候选键，磁盘记录另存定位对象所需的信息。
  struct key_t;
  // 将块内偏移和字段长度从小端还原为主机序。
  inline uint16_t CEPHTOH_16(uint16_t v) { return boost::endian::little_to_native(v); }
  // 还原块编号和时间分量。
  inline uint32_t CEPHTOH_32(uint32_t v) { return boost::endian::little_to_native(v); }
  // 还原对象大小和摘要的各个字。
  inline uint64_t CEPHTOH_64(uint64_t v) { return boost::endian::little_to_native(v); }
  // 将记录计数和各段长度写成小端。
  inline uint16_t HTOCEPH_16(uint16_t v) { return boost::endian::native_to_little(v); }
  // 统一块编号和时间分量的磁盘字节序。
  inline uint32_t HTOCEPH_32(uint32_t v) { return boost::endian::native_to_little(v); }
  // 对象大小和摘要按八字节单元转换。
  inline uint64_t HTOCEPH_64(uint64_t v) { return boost::endian::native_to_little(v); }

  // 完整强摘要分成若干个可独立转换字节序的字。
  static constexpr unsigned HASH_UNITS = BLAKE3_OUT_LEN/sizeof(uint64_t);
  // 每个块固定占八千一百九十二字节，支持按块定位。
  static constexpr unsigned DISK_BLOCK_SIZE  = 8*1024;
  // we use 16 bit offset
  static_assert(DISK_BLOCK_SIZE < 64*1024);
  // 每个 slab 最多容纳二百五十六块，恰能用低八位寻址。
  static constexpr unsigned DISK_BLOCK_COUNT = 256;
  // 限制整批缓冲不超过四兆字节。
  static_assert(DISK_BLOCK_COUNT <= (4*1024*1024/DISK_BLOCK_SIZE));
  // 偏移表只有三十二个槽位，达到上限即使有空字节也要换块。
  static constexpr unsigned MAX_REC_IN_BLOCK = 32;
  // we use 8bit record indices
  static_assert(MAX_REC_IN_BLOCK < 0xFF);
  // 同一对分片内的 slab 序号。
  using slab_id_t      = uint16_t;
  // 块在 slab 内的下标，乘块大小才得到字节偏移。
  using block_offset_t = uint8_t;
  // 记录在块头偏移表中的下标。
  using record_id_t    = uint8_t;

  // disk_block_id_t is a 32 bits concataion of shard_id, slab_id and block_off
  // ---8---- | -------16------- | ---8----
  // shard_id |      slab_id     | block_off
  // 块号编码工作分片和连续块序号，定位对象时还需另给摘要分片。
  struct __attribute__ ((packed)) disk_block_id_t
  {
  public:
    // 尚未分配位置的校验调用使用零值块号。
    disk_block_id_t() {
      block_id = 0;
    }

    // 把两个独立维度压入同一个三十二位编号。
    disk_block_id_t(work_shard_t shard_id, uint32_t seq_number) {
      // 序号必须能放进低二十四位，避免覆盖工作分片。
      ceph_assert((seq_number & SEQ_NUMBER_MASK) == seq_number);
      // 工作分片必须能放进最高字节。
      ceph_assert(shard_id <= MAX_WORK_SHARD);
      block_id = (uint32_t)shard_id << OBJ_SHARD_SHIFT | seq_number;
    }

    // 复制完整块号以便连同槽号交给去重表。
    disk_block_id_t& operator =(const disk_block_id_t &other) {
      this->block_id = other.block_id;
      return *this;
    }

    // 接收经过字节序转换的整型块号。
    inline disk_block_id_t& operator =(uint32_t val) {
      this->block_id = val;
      return *this;
    }

    // 同时比较工作分片和块序号，供回读校验。
    inline bool operator ==(const disk_block_id_t &other) const {
      return (this->block_id == other.block_id);
    }

    // 显式取出编码值供块头序列化。
    inline explicit operator uint32_t() const {
      return this->block_id;
    }

    friend std::ostream& operator<<(std::ostream& os, const disk_block_id_t& block_id);

    // 用摘要分片、工作分片和 slab 序号拼出中间对象名。
    std::string get_slab_name(md5_shard_t md5_shard) const;

    // 去掉低八位块下标，取得包含该块的 slab 序号。
    static inline slab_id_t seq_num_to_slab_id(uint32_t seq_number) {
      return (seq_number & SLAB_ID_MASK) >> SLAB_ID_SHIFT;
    }

    // 左移后低八位为零，定位该 slab 的第一块。
    static inline uint32_t slab_id_to_seq_num(uint32_t slab_id) {
      return (slab_id << SLAB_ID_SHIFT);
    }

    // 取出当前块在中间对象中的相对块号。
    inline block_offset_t get_block_offset() const {
      return get_block_offset(get_seq_num());
    }

    // 取出生成这条块序列的工作分片。
    inline work_shard_t get_work_shard_id() const {
      return (block_id & OBJ_SHARD_MASK) >> OBJ_SHARD_SHIFT;
    }

  private:
    // 屏蔽工作分片，留下跨 slab 连续的块序号。
    inline uint32_t get_seq_num() const {
      return (block_id & SEQ_NUMBER_MASK);
    }

    // 从当前块号提取对象名所需的序号。
    inline slab_id_t get_slab_id() const {
      return seq_num_to_slab_id(get_seq_num());
    }

    // 低八位每满二百五十六块便从零重新开始。
    inline block_offset_t get_block_offset(uint32_t seq_number) const {
      return (seq_number & BLOCK_OFF_MASK);
    }

    // 高八位保存工作分片。
    static constexpr uint32_t OBJ_SHARD_SHIFT  = 24;
    static constexpr uint32_t OBJ_SHARD_MASK   = 0xFF000000;

    // 连续块序号从最低位起占二十四位。
    static constexpr uint32_t SEQ_NUMBER_SHIFT = 0;
    static constexpr uint32_t SEQ_NUMBER_MASK  = 0x00FFFFFF;

    // 中间十六位标识一批块共用的 slab。
    static constexpr uint32_t SLAB_ID_SHIFT    = 8;
    static constexpr uint32_t SLAB_ID_MASK     = 0x00FFFF00;

    // 最低字节只参与对象内定位。
    static constexpr uint32_t BLOCK_OFF_SHIFT  = 0;
    static constexpr uint32_t BLOCK_OFF_MASK   = 0x000000FF;

    // 块头用一个四字节字段保存上述三段。
    uint32_t block_id;
  };

  // 一个字节同时记录候选来源、摘要状态和属性获取方式。
  struct __attribute__ ((packed)) record_flags_t {
  private:
    // 强摘要可供比较，来源可能是已有属性。
    static constexpr uint8_t RGW_RECORD_FLAG_HAS_VALID_HASH  = 0x01;
    // 共享清单对象不能再当作替换目标。
    static constexpr uint8_t RGW_RECORD_FLAG_SHARED_MANIFEST = 0x02;
    // 标识本轮计算出的摘要，供后续决定是否更新属性。
    static constexpr uint8_t RGW_RECORD_FLAG_HASH_CALCULATED = 0x04;
    // 首轮只带桶索引提供的候选信息。
    static constexpr uint8_t RGW_RECORD_FLAG_FASTLANE        = 0x08;
    // 标记拆分头对象时采用的布局。
    static constexpr uint8_t RGW_RECORD_FLAG_SPLIT_HEAD      = 0x10;
    // 区分尾部引用标签与对象标识标签。
    static constexpr uint8_t RGW_RECORD_FLAG_TAIL_REFTAG     = 0x20;
    // 大属性省略后，执行去重前需重新读取对象头。
    static constexpr uint8_t RGW_RECORD_FLAG_REMOTE_ATTRS    = 0x40;
  public:
    // 新记录默认不声明任何属性有效。
    record_flags_t() : flags(0) {}
    // 从已有标志字节恢复组合状态。
    record_flags_t(uint8_t _flags) : flags(_flags) {}
    // 读取对象属性后重建标志时清除首轮状态。
    inline void clear() { this->flags = 0; }
    // 判断是否需要考虑回写本轮计算的摘要。
    inline bool hash_calculated() const { return ((flags & RGW_RECORD_FLAG_HASH_CALCULATED) != 0); }
    // 计算完成后记录摘要来源。
    inline void set_hash_calculated()  { flags |= RGW_RECORD_FLAG_HASH_CALCULATED; }
    // 重新从属性取得摘要后取消本轮计算标记。
    inline void clear_hash_calculated()  { flags &= ~RGW_RECORD_FLAG_HASH_CALCULATED; }
    // 判断能否使用记录中的强摘要。
    inline bool has_valid_hash() const { return ((flags & RGW_RECORD_FLAG_HAS_VALID_HASH) != 0); }
    // 标记已有或新算出的摘要有效。
    inline void set_has_valid_hash()  { flags |= RGW_RECORD_FLAG_HAS_VALID_HASH; }
    // 判断候选是否已经使用共享清单。
    inline bool has_shared_manifest() const { return ((flags & RGW_RECORD_FLAG_SHARED_MANIFEST) != 0); }
    // 读取到共享清单属性后记录这一限制。
    inline void set_shared_manifest() { flags |= RGW_RECORD_FLAG_SHARED_MANIFEST; }
    // 编解码据此跳过完整记录才有的属性。
    inline bool is_fastlane()  const { return ((flags & RGW_RECORD_FLAG_FASTLANE) != 0); }
    // 扫描桶索引时选用精简记录。
    inline void set_fastlane()  { flags |= RGW_RECORD_FLAG_FASTLANE; }
    // 后续引用更新按此区分拆头路径。
    inline bool is_split_head() const { return ((flags & RGW_RECORD_FLAG_SPLIT_HEAD) != 0); }
    // 标出已按拆头流程处理的对象。
    inline void set_split_head() { flags |= RGW_RECORD_FLAG_SPLIT_HEAD; }
    // 选择引用标签应对应的对象属性。
    inline bool is_ref_tag_from_tail() const { return ((flags & RGW_RECORD_FLAG_TAIL_REFTAG) != 0); }
    // 优先采用尾标签时保留来源。
    inline void set_ref_tag_from_tail() { flags |= RGW_RECORD_FLAG_TAIL_REFTAG; }
    // 检查处理前是否需要回源补齐大属性。
    inline bool has_remote_attrs() const { return ((flags & RGW_RECORD_FLAG_REMOTE_ATTRS) != 0); }
    // 缩减超长记录时通知读方另取属性。
    inline void set_remote_attrs() { flags |= RGW_RECORD_FLAG_REMOTE_ATTRS; }
  private:
    // 各状态按位组合，编解码时整体复制。
    uint8_t flags;
  };

  // 后台去重候选的内存形式，固定头后另持有可变长内容。
  struct disk_record_t
  {
    // 从块内记录起点解码，使用前还要调用校验函数。
    disk_record_t(const char *buff);
    // 从桶及索引条目提取对象身份、逻辑大小和候选摘要。
    disk_record_t(const rgw::sal::Bucket *p_bucket,
                  const std::string      &obj_name,
                  const parsed_etag_t    *p_parsed_etag,
                  const std::string      &instance,
                  uint64_t                obj_size,
                  const std::string      &storage_class);
    // 允许先构造输出容器，待成功回读后整体赋值。
    disk_record_t() {}
    // 在调用者提供的连续空间中编码，返回实际写入字节数。
    size_t serialize(char *buff) const;
    // 按固定头中缓存的长度预估整条记录占用。
    size_t length() const;
    // 检查格式版本和单块容量，错误计入调用阶段对应的统计。
    int validate(const char *caller,
                 const DoutPrefixProvider* dpp,
                 disk_block_id_t block_id,
                 record_id_t rec_id,
                 worker_stats_t *p_worker_stats,
                 md5_stats_t    *p_md5_stats) const;
    // 分段数大于零表示分段上传对象。
    inline bool multipart_object() { return (this->s.num_parts > 0); }
    // 固定头按既定布局占一百零四字节，后接按长度切分的字段。
    struct packed_rec_t
    {
      // 四个字合成强摘要，仅在有效标记成立时参与比较。
      uint64_t      hash[4];         // 4 * 8 Bytes of HASH
      // 源清单的摘要与清单原始编码分开保存。
      uint64_t      shared_manifest; // 64bit hash of the SRC object manifest
      // 保存从实体标签解析出的摘要高半部。
      uint64_t      md5_high;        // High Bytes of the Object Data MD5
      // 低半部还用于选择输出分片。
      uint64_t      md5_low;         // Low  Bytes of the Object Data MD5
      // 桶索引提供的逻辑字节数，压缩对象也按未压缩大小比较。
      uint64_t      obj_bytes_size;

      // 分段上传的段数也参与候选匹配。
      uint16_t      num_parts;       // For multipart upload (AWS MAX-PART is 10,000)
      // 首个变长字段的字节数。
      uint16_t      obj_name_len;
      // 桶名紧随对象名，占用长度由此给出。
      uint16_t      bucket_name_len;
      // 桶实例标识长度与桶名长度分开保存。
      uint16_t      bucket_id_len;

      // 租户名所占字节数。
      uint16_t      tenant_name_len;
      // 对象版本标识的字节数。
      uint16_t      instance_len;
      // 存储类别字符串占用的字节数。
      uint16_t      stor_class_len;
      // 引用标签的字节数，首轮为零。
      uint16_t      ref_tag_len;
      // 内联清单的编码长度，省略时为零。
      uint16_t      manifest_len;
      // 紧随清单的压缩信息字节数。
      uint16_t      compression_len;

      // 当前只接受版本零。
      uint8_t       rec_version;     // allows changing record format
      // 标志决定是否解码扩展属性。
      record_flags_t flags;           // 1 Byte flags
      // 显式占位保持后续时间字段在固定位置。
      uint8_t       pad[4];
      // 修改时间的整秒部分，首轮初始化为零。
      uint32_t      mtime_sec;       // bucket-index mtime, LE on disk
      // 同一时间戳中不足一秒的纳秒部分。
      uint32_t      mtime_nsec;
    }s;
    // 桶内对象名与版本一起定位候选。
    std::string obj_name;
    // TBD: find pool name making it easier to get ioctx
    // 保存桶名供后续重新打开桶。
    std::string bucket_name;
    // 区分同名桶的不同实例。
    std::string bucket_id;
    // 保留桶所属租户以限定名字空间。
    std::string tenant_name;
    // 保存引用计数操作所需的标签内容。
    std::string ref_tag;
    // 指定候选对象的版本实例。
    std::string instance;
    // 比较时要求源和目标存储类别一致。
    std::string stor_class;
    // 清单编码描述数据布局，不包含对象正文。
    bufferlist  manifest_bl;
    // 可选压缩属性与清单一同内联或省略。
    bufferlist  compression_bl;
  };
  // 防止摘要长度与固定头预留空间不一致。
  static_assert(BLAKE3_OUT_LEN == sizeof(disk_record_t::packed_rec_t::hash));
  // 编译期约束固定头字节布局。
  static_assert(sizeof(disk_record_t::packed_rec_t) == sizeof(uint64_t)*13);
  std::ostream &operator<<(std::ostream &stream, const disk_record_t & rec);

  // 普通封块标记表示读方还要继续取块。
  static constexpr unsigned BLOCK_MAGIC = 0xFACE;
  // 终止标记表示本序列到此结束。
  static constexpr unsigned LAST_BLOCK_MAGIC = 0xCAD7;
  // 块头既服务于内存追加，也供读方定位各条变长记录。
  struct  __attribute__ ((packed)) disk_block_header_t {
    // 原地恢复主机字节序，随后才能核对块号和标记。
    void deserialize();
    // 核对封块标记、槽数上限和期望块号。
    int verify(disk_block_id_t block_id, const DoutPrefixProvider* dpp);
    // 开放时是下一写入字节位置，封块后改存延续或终止标记。
    uint16_t        offset;
    // 有效槽数为零时顺序读方结束扫描。
    uint16_t        rec_count;
    // 把该块绑定到工作分片和序号。
    disk_block_id_t block_id;
    // 每个有效槽保存从块首算起的记录起始字节位置。
    uint16_t        rec_offsets[MAX_REC_IN_BLOCK];
  };
  // 单条记录不可跨块，最大长度要扣除整个块头。
  static constexpr unsigned MAX_REC_SIZE = (DISK_BLOCK_SIZE - sizeof(disk_block_header_t));

  // 固定大小的读写单元，头部和记录共用一段存储。
  struct  __attribute__ ((packed)) disk_block_t
  {
    // 只读访问块首的偏移目录。
    const disk_block_header_t* get_header() const { return (disk_block_header_t*)data; }
    // 追加和原地解码需要可写块头。
    disk_block_header_t* get_header() { return (disk_block_header_t*)data; }
    // 按记录数识别空块，封块后偏移字段已改变含义。
    bool is_empty() const { return (get_header()->rec_count == 0); }

    // 复用块空间时设置新编号和首个可写位置。
    void init(work_shard_t worker_id, uint32_t seq_number);
    // 返回从零开始的槽号，达到槽数上限表示需换块。
    record_id_t add_record(const disk_record_t *p_rec, const DoutPrefixProvider *dpp);
    // 结束追加并以是否还有后续块选择标记。
    void close_block(const DoutPrefixProvider* dpp, bool has_more);
    // 在封块转换字节序之前取得可交给去重表的编号。
    disk_block_id_t get_block_id() {
      disk_block_header_t *p_header = get_header();
      return p_header->block_id;
    }
    // 整个数组按固定块大小参与读写。
    char data[DISK_BLOCK_SIZE];
  };

  // 按块和槽随机读取源候选，再与目标的候选条件核对。
  int load_record(librados::IoCtx          &ioctx,
                  const disk_record_t      *p_tgt_rec,
                  disk_record_t            *p_src_rec, /* OUT */
                  disk_block_id_t           block_id,
                  record_id_t               rec_id,
                  md5_shard_t               md5_shard,
                  const DoutPrefixProvider *dpp,
                  md5_stats_t              *p_md5_stats);

  // 读出包含指定序号的整个中间对象，正常返回正字节数。
  int load_slab(librados::IoCtx &ioctx,
                bufferlist &bl,
                md5_shard_t md5_shard,
                work_shard_t worker_id,
                uint32_t seq_number,
                const DoutPrefixProvider* dpp);

  // 以完整缓冲区覆盖指定 slab，返回底层写结果。
  int store_slab(librados::IoCtx &ioctx,
                 bufferlist &bl,
                 md5_shard_t md5_shard,
                 work_shard_t worker_id,
                 uint32_t seq_number,
                 const DoutPrefixProvider* dpp);

  // 每个工作分片持有一组按摘要分片划分的输出序列。
  class disk_block_array_t;
  // 管理一对分片的连续块编号和可循环使用的写缓冲。
  class disk_block_seq_t
  {
    friend class disk_block_array_t;
  public:
    // 去重表保存这对坐标，摘要分片由处理上下文提供。
    struct record_info_t {
      // 块号决定中间对象和对象内位置。
      disk_block_id_t block_id;
      // 槽号指向该块偏移表的一项。
      record_id_t     rec_id;
    };

    // 绑定外部块数组并从零号块开始追加。
    disk_block_seq_t(const DoutPrefixProvider* dpp_in,
                     disk_block_t *p_arr_in,
                     work_shard_t worker_id,
                     md5_shard_t md5_shard,
                     worker_stats_t *p_worker_stats_in);
    // 即使没有候选也写终止块，供下一阶段停止扫描。
    int flush_disk_records(librados::IoCtx &ioctx, md5_stats_t *p_md5_stats);
    // 返回本序列面向的摘要分片。
    md5_shard_t get_md5_shard() { return d_md5_shard; }
    // 追加并返回内存中的记录位置，必要时先写出上一批。
    int add_record(librados::IoCtx  &ioctx,
                   disk_record_t   *p_rec,
                   record_info_t   *p_rec_info,
                   md5_stats_t     *p_md5_stats = nullptr);

  private:
    // 数组中的序列先默认构造，只有分配到空间的项才激活。
    disk_block_seq_t() {;}
    // 将外部缓冲、分片身份及统计对象绑定到同一序列。
    void activate(const DoutPrefixProvider* _dpp,
                  disk_block_t *_p_arr,
                  work_shard_t worker_id,
                  md5_shard_t md5_shard,
                  worker_stats_t *p_worker_stats);
    // 判断当前块后面是否还有本批可用空间。
    inline const disk_block_t* last_block() { return &p_arr[DISK_BLOCK_COUNT-1]; }
    // 写出已封块并重置游标，写失败也会推进序号。
    int flush(librados::IoCtx &ioctx, md5_stats_t *p_md5_stats);
    // 复用数组首地址，保留调用方推进后的逻辑块序号。
    void slab_reset() {
      p_curr_block = p_arr;
      p_curr_block->init(d_worker_id, d_seq_number);
    }

    // 借用调用者提供的连续块数组。
    disk_block_t   *p_arr         = nullptr;
    // 指向当前追加块，写出时也用于计算有效范围。
    disk_block_t   *p_curr_block  = nullptr;
    // 未传摘要阶段统计时使用工作分片统计。
    worker_stats_t *p_worker_stats = nullptr;
    // 借用当前后台任务的日志上下文。
    const DoutPrefixProvider *dpp = nullptr;
    // 跨批次递增的块序号，低八位定位批内位置。
    uint32_t        d_seq_number  = 0;
    // 工作分片区分产生记录的扫描任务。
    work_shard_t    d_worker_id   = NULL_WORK_SHARD;
    // 摘要分片决定后续哪组候选一同处理。
    md5_shard_t     d_md5_shard   = NULL_MD5_SHARD;
  };

  // 把工作线程提供的内存切成各摘要分片独立使用的缓冲区。
  class disk_block_array_t
  {
  public:
    // 调用者须提供足以容纳全部启用分片的连续内存。
    disk_block_array_t(const DoutPrefixProvider* _dpp,
                       uint8_t *raw_mem,
                       uint64_t raw_mem_size,
                       work_shard_t worker_id,
                       worker_stats_t *p_worker_stats,
                       md5_shard_t num_md5_shards);
    // 逐分片写出最后一批，接口未向调用者汇总写错误。
    void flush_output_buffers(const DoutPrefixProvider* dpp,
                              librados::IoCtx &ioctx);
    // 用摘要低半部取模，相同摘要将进入同一输出序列。
    disk_block_seq_t* get_shard_block_seq(uint64_t md5_low) {
      // 启用的分片数必须非零且不超过数组容量。
      md5_shard_t md5_shard = md5_low % d_num_md5_shards;
      return d_disk_arr + md5_shard;
    }

    //private:
    // 只激活数组开头与实际分片数相等的序列。
    disk_block_seq_t  d_disk_arr[MAX_MD5_SHARD];
    // 这组输出共享同一个工作分片编号。
    work_shard_t      d_worker_id;
    // 实际分片数同时限定取模范围和收尾循环次数。
    md5_shard_t       d_num_md5_shards;
  };
} //namespace rgw::dedup
