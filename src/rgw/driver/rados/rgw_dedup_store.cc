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

#include "include/rados/rados_types.hpp"
#include "include/rados/buffer.h"
#include "include/rados/librados.hpp"
#include "svc_zone.h"
#include "common/config.h"
#include "common/Cond.h"
#include "common/debug.h"
#include "common/errno.h"
#include "rgw_common.h"
#include "include/denc.h"
#include "rgw_sal.h"
#include "driver/rados/rgw_sal_rados.h"
#include "rgw_dedup_utils.h"
#include "rgw_dedup.h"
#include "rgw_dedup_store.h"
#include "fmt/ranges.h"
#include <span>

namespace rgw::dedup {

  //---------------------------------------------------------------------------
  // 从已筛选的桶索引条目构造候选，调用者随后设置首轮精简标志。
  disk_record_t::disk_record_t(const rgw::sal::Bucket *p_bucket,
                               const std::string      &obj_name,
                               const parsed_etag_t    *p_parsed_etag,
                               const std::string      &instance,
                               uint64_t                obj_size,
                               const std::string      &storage_class)
  {
    // 以当前格式和空标志开始，尚无对象头属性可用。
    this->s.rec_version     = 0;
    this->s.flags           = 0;
    // 保留实体标签中的分段数，后续与摘要一起匹配。
    this->s.num_parts       = p_parsed_etag->num_parts;
    // 复制对象名并缓存其字节数，用于追加前计算空间。
    this->obj_name          = obj_name;
    this->s.obj_name_len    = this->obj_name.length();
    // 从存储抽象层取得桶名，记录不依赖桶指针继续存活。
    this->bucket_name       = p_bucket->get_name();
    this->s.bucket_name_len = this->bucket_name.length();

    // 分开保存实体标签摘要的两半，低半部也用于分片。
    this->s.md5_high        = p_parsed_etag->md5_high;
    this->s.md5_low         = p_parsed_etag->md5_low;
    // 调用方传入索引中的逻辑大小，未按磁盘块向上取整。
    this->s.obj_bytes_size  = obj_size;

    // 保存桶实例标识，避免只靠桶名重新定位。
    this->bucket_id         = p_bucket->get_bucket_id();
    this->s.bucket_id_len   = this->bucket_id.length();
    // 租户与桶名共同限定桶的归属。
    this->tenant_name       = p_bucket->get_tenant();
    this->s.tenant_name_len = this->tenant_name.length();
    // 对象版本单独保存，不能用桶实例标识代替。
    this->instance          = instance;

    this->s.instance_len    = instance.length();
    // 同一摘要的候选还需按存储类别区分。
    this->stor_class        = storage_class;
    this->s.stor_class_len  = storage_class.length();
    // 首轮无需内联引用标签、清单和压缩属性。
    this->s.ref_tag_len     = 0;
    this->s.manifest_len    = 0;
    this->s.compression_len = 0;

    // 尚未取到共享清单或强摘要，是否有效另由标志指示。
    this->s.shared_manifest = 0;
    memset(this->s.hash, 0, sizeof(this->s.hash));
    // 修改时间留待从对象属性补齐。
    this->s.mtime_sec       = 0;
    this->s.mtime_nsec      = 0;
    // 将变长属性内容与零长度保持一致。
    this->ref_tag           = "";
    this->manifest_bl.clear();
    this->compression_bl.clear();
  }

  //---------------------------------------------------------------------------
  // 从记录首字节还原固定头，再沿变长区依次提取内容。
  disk_record_t::disk_record_t(const char *buff)
  {
    // 借用输入的固定头布局，不从磁盘读取内存中的字符串对象。
    disk_record_t *p_rec = (disk_record_t*)buff;
    this->s.rec_version     = p_rec->s.rec_version;
    // wrong version, bail out
    // 保留未知版本供 validate 拒绝，后续字段尚不可用。
    if (unlikely(p_rec->s.rec_version != 0)) {
      return;
    }

    // 单字节标志直接复制，多字节计数和长度须还原主机序。
    this->s.flags           = p_rec->s.flags;
    this->s.num_parts       = CEPHTOH_16(p_rec->s.num_parts);
    this->s.obj_name_len    = CEPHTOH_16(p_rec->s.obj_name_len);
    this->s.bucket_name_len = CEPHTOH_16(p_rec->s.bucket_name_len);

    // 还原候选匹配所需的摘要和逻辑大小。
    this->s.md5_high        = CEPHTOH_64(p_rec->s.md5_high);
    this->s.md5_low         = CEPHTOH_64(p_rec->s.md5_low);
    this->s.obj_bytes_size  = CEPHTOH_64(p_rec->s.obj_bytes_size);

    // 先取得各身份字段的长度，才能确定扩展属性起点。
    this->s.bucket_id_len   = CEPHTOH_16(p_rec->s.bucket_id_len);
    this->s.tenant_name_len = CEPHTOH_16(p_rec->s.tenant_name_len);
    this->s.instance_len    = CEPHTOH_16(p_rec->s.instance_len);
    this->s.stor_class_len  = CEPHTOH_16(p_rec->s.stor_class_len);

    // 即使尚未取出属性，也要把声明的长度计入整条记录。
    this->s.ref_tag_len     = CEPHTOH_16(p_rec->s.ref_tag_len);
    this->s.manifest_len    = CEPHTOH_16(p_rec->s.manifest_len);
    this->s.compression_len = CEPHTOH_16(p_rec->s.compression_len);

    // 这里只检查单条记录上限，未传入当前槽到块尾的剩余长度。
    if (this->length() > MAX_REC_SIZE) {
      // Prevent out-of-bounds reads below on corrupt/stale data.
      // 借用不支持的版本值使后续校验走协议错误分支。
      this->s.rec_version = 1; // force validate() failure
      return;
    }

    // 时间按秒和纳秒两个独立分量恢复。
    this->s.mtime_sec       = CEPHTOH_32(p_rec->s.mtime_sec);
    this->s.mtime_nsec      = CEPHTOH_32(p_rec->s.mtime_nsec);

    // 跳过固定头，后续字符串均按精确字节数截取。
    const char *p = buff + sizeof(this->s);
    this->obj_name = std::string(p, this->s.obj_name_len);
    p += this->s.obj_name_len;

    // 跨过对象名后读取桶名。
    this->bucket_name = std::string(p, this->s.bucket_name_len);
    p += this->s.bucket_name_len;

    // 桶实例紧跟桶名，长度由独立字段给出。
    this->bucket_id = std::string(p, this->s.bucket_id_len);
    p += this->s.bucket_id_len;

    // 读取租户后游标落在对象版本起点。
    this->tenant_name = std::string(p, this->s.tenant_name_len);
    p += this->s.tenant_name_len;

    // 版本长度为零时不消耗后续存储类别的字节。
    this->instance = std::string(p, this->s.instance_len);
    p += this->s.instance_len;

    // 存储类别是两种记录格式共有的最后一段。
    this->stor_class = std::string(p, this->s.stor_class_len);
    p += this->s.stor_class_len;

    // 首轮记录到此结束，要求引用标签和清单长度均为零。
    if (this->s.flags.is_fastlane()) {
      // TBD:: remove asserts
      ceph_assert(this->s.ref_tag_len == 0);
      ceph_assert(this->s.manifest_len == 0);
    }
    else {
      // 完整记录另行恢复共享清单摘要。
      this->s.shared_manifest = CEPHTOH_64(p_rec->s.shared_manifest);
      // BLAKE3 hash has 256 bit splitted into multiple 64bit units
      // 依次转换强摘要的四个字，保留原有排列顺序。
      for (unsigned i = 0; i < HASH_UNITS; i++) {
        this->s.hash[i] = CEPHTOH_64(p_rec->s.hash[i]);
      }
      // 引用标签按长度提取，允许内容中含零字节。
      this->ref_tag = std::string(p, this->s.ref_tag_len);
      p += this->s.ref_tag_len;

      // 按原编码复制清单，具体布局留给去重阶段解析。
      this->manifest_bl.append(p, this->s.manifest_len);
      p += this->s.manifest_len;

      // 仅在尾部声明了压缩属性时追加其编码。
      if (this->s.compression_len > 0) {
        this->compression_bl.append(p, this->s.compression_len);
      }
    }
  }

  //---------------------------------------------------------------------------
  // 将固定头及变长内容依次写入调用者预留的块内区域。
  size_t disk_record_t::serialize(char *buff) const
  {
    // 只生成版本零的记录。
    ceph_assert(this->s.rec_version  == 0);
    disk_record_t *p_rec = (disk_record_t*)buff;
    // 断言记录能放入空块，当前块剩余空间由追加方检查。
    ceph_assert(this->length() <= MAX_REC_SIZE);

    // 版本和标志各占一字节，分段数按小端存放。
    p_rec->s.rec_version     = 0;
    p_rec->s.flags           = this->s.flags;
    p_rec->s.num_parts       = HTOCEPH_16(this->s.num_parts);
    // 编码采用实际字符串长度，须与预估空间所用的缓存长度一致。
    p_rec->s.obj_name_len    = HTOCEPH_16(this->obj_name.length());
    p_rec->s.bucket_name_len = HTOCEPH_16(this->bucket_name.length());

    // 将候选比较用的两个摘要字和逻辑大小写入固定头。
    p_rec->s.md5_high        = HTOCEPH_64(this->s.md5_high);
    p_rec->s.md5_low         = HTOCEPH_64(this->s.md5_low);
    p_rec->s.obj_bytes_size  = HTOCEPH_64(this->s.obj_bytes_size);

    // 身份字段分别记录字节数，读方无需搜索终止符。
    p_rec->s.bucket_id_len   = HTOCEPH_16(this->bucket_id.length());
    p_rec->s.tenant_name_len = HTOCEPH_16(this->tenant_name.length());
    p_rec->s.instance_len    = HTOCEPH_16(this->instance.length());
    p_rec->s.stor_class_len  = HTOCEPH_16(this->stor_class.length());

    // 从当前属性内容取长度，省略的大属性应已清空。
    p_rec->s.ref_tag_len     = HTOCEPH_16(this->ref_tag.length());
    p_rec->s.manifest_len    = HTOCEPH_16(this->manifest_bl.length());
    p_rec->s.compression_len = HTOCEPH_16(this->compression_bl.length());

    // 时间两个分量各用四字节小端值。
    p_rec->s.mtime_sec       = HTOCEPH_32(this->s.mtime_sec);
    p_rec->s.mtime_nsec      = HTOCEPH_32(this->s.mtime_nsec);

    // 从固定头末尾连续写入变长区，不额外写字符串结束符。
    char *p = buff + sizeof(this->s);
    unsigned len = this->obj_name.length();
    std::memcpy(p, this->obj_name.data(), len);
    p += len;

    // 紧跟对象名写桶名。
    len = this->bucket_name.length();
    std::memcpy(p, this->bucket_name.data(), len);
    p += len;

    // 将桶实例写在租户之前，与解码顺序一致。
    len = this->bucket_id.length();
    std::memcpy(p, this->bucket_id.data(), len);
    p += len;

    // 复制租户后按实际长度推进写位置。
    len = this->tenant_name.length();
    std::memcpy(p, this->tenant_name.data(), len);
    p += len;

    // 对象版本可为空，下一段仍从当前游标开始。
    len = this->instance.length();
    std::memcpy(p, this->instance.data(), len);
    p += len;

    // 存储类别写完后才按记录类型区分布局。
    len = this->stor_class.length();
    std::memcpy(p, this->stor_class.data(), len);
    p += len;

    // 精简记录不写扩展区，首轮构造时相应属性应为空。
    if (this->s.flags.is_fastlane()) {
      // TBD:: remove asserts
      ceph_assert(this->s.ref_tag_len == 0);
      ceph_assert(this->s.manifest_len == 0);
    }
    else {
      // 完整记录把共享清单摘要放回固定头。
      p_rec->s.shared_manifest = HTOCEPH_64(this->s.shared_manifest);
      // BLAKE3 hash has 256 bit splitted into multiple 64bit units
      // 按原顺序逐字转换强摘要，避免整体反转。
      for (unsigned i = 0; i < HASH_UNITS; i++) {
        p_rec->s.hash[i] = HTOCEPH_64(this->s.hash[i]);
      }
      // 变长扩展区从引用标签开始。
      len = this->ref_tag.length();
      std::memcpy(p, this->ref_tag.data(), len);
      p += len;

      // 取得清单的连续字节并复制到标签之后。
      len = this->manifest_bl.length();
      const char *p_manifest = const_cast<disk_record_t*>(this)->manifest_bl.c_str();
      std::memcpy(p, p_manifest, len);
      p += len;

      // 压缩属性为最后一段，空属性无需取得数据指针。
      len = this->compression_bl.length();
      if (len > 0) {
        const char *p_comp = const_cast<disk_record_t*>(this)->compression_bl.c_str();
        std::memcpy(p, p_comp, len);
        p += len;
      }
    }
    // 返回实际游标跨度，块追加方另以 length 推进偏移。
    return (p - buff);
  }

  //---------------------------------------------------------------------------
  // 用固定头加九段缓存长度计算字节数，修改内容时须同步对应长度。
  size_t disk_record_t::length() const
  {
    return (sizeof(this->s) +
            this->s.obj_name_len +
            this->s.bucket_name_len +
            this->s.bucket_id_len +
            this->s.tenant_name_len +
            this->s.instance_len +
            this->s.stor_class_len +
            this->s.ref_tag_len +
            this->s.manifest_len +
            this->s.compression_len);
  }

  //---------------------------------------------------------------------------
  // 校验候选能否按当前格式存入单块，并按阶段归集失败。
  int disk_record_t::validate(const char *caller,
                              const DoutPrefixProvider* dpp,
                              disk_block_id_t block_id,
                              record_id_t rec_id,
                              worker_stats_t *p_worker_stats,
                              md5_stats_t    *p_md5_stats) const
  {
    // optimistic approach
    // 版本和长度都通过即可返回，此处不比较对象内容。
    if (likely((this->s.rec_version == 0) && (this->length() <= MAX_REC_SIZE))) {
      ldpp_dout(dpp, 20) << caller << "::validate disk_record success" << dendl;
      return 0;
    }

    // 未知版本优先报协议错误，也包括解码时标记为无效的超长记录。
    if (this->s.rec_version != 0) {
      ldpp_dout(dpp, 5) << __func__ << "::" << caller << "::ERR: Bad record version: "
                        << this->s.rec_version
                        << "::block_id=" << block_id
                        << "::rec_id=" << rec_id
                        << dendl;

      // 优先计入摘要分片，否则在有工作分片统计时计入扫描阶段。
      if (p_md5_stats) {
        p_md5_stats->failed_wrong_ver++;
      }
      else if (p_worker_stats) {
        p_worker_stats->failed_wrong_ver++;
      }
      return -EPROTO;
    }

    ldpp_dout(dpp, 5) << __func__ << "::" << caller << "::ERR: record size too big: "
                      << this->length()
                      << "::block_id=" << block_id
                      << "::rec_id=" << rec_id
                      << dendl;
    // 版本有效但长度仍超限时单独累计溢出次数。
    if (p_md5_stats) {
      p_md5_stats->failed_rec_overflow++;
    }
    else if (p_worker_stats) {
      p_worker_stats->failed_rec_overflow++;
    }
    // 让上层放弃无法放进空块的候选。
    return -EOVERFLOW;
  }

  //---------------------------------------------------------------------------
  std::ostream &operator<<(std::ostream &stream, const disk_record_t & rec)
  {
    stream << rec.obj_name << "::" << rec.s.obj_name_len << "\n";
    stream << rec.bucket_name << "::" << rec.s.bucket_name_len << "\n";
    stream << rec.bucket_id << "::" << rec.s.bucket_id_len << "\n";
    stream << rec.tenant_name << "::" << rec.s.tenant_name_len << "\n";
    stream << rec.instance << "::" << rec.s.instance_len  << "\n";
    stream << rec.stor_class << "::" << rec.s.stor_class_len  << "\n";
    stream << rec.ref_tag << "::" << rec.s.ref_tag_len << "\n";
    stream << "num_parts = " << rec.s.num_parts << "\n";
    stream << "obj_size  = " << rec.s.obj_bytes_size/1024 <<" KiB"  << "\n";
    stream << "MD5       = " << std::hex << rec.s.md5_high << rec.s.md5_low << "\n";
    stream << "HASH      = ";
    // BLAKE3 hash has 256 bit splitted into multiple 64bit units
    for (unsigned i = 0; i < HASH_UNITS; i++) {
      stream << rec.s.hash[i];
    }
    stream << "\n";

    if (rec.s.flags.has_shared_manifest()) {
      stream << "Shared Manifest Object\n";
    }
    else {
      stream << "Dedicated Manifest Object\n";
    }
    stream << "Manifest len=" << rec.s.manifest_len << "\n";
    if (rec.s.compression_len) {
      stream << "Compression len=" << rec.s.compression_len << "\n";
    }
    return stream;
  }

  //---------------------------------------------------------------------------
  // 复用块时重置写游标和有效槽数，并绑定新的逻辑位置。
  void disk_block_t::init(work_shard_t worker_id, uint32_t seq_number)
  {
    disk_block_header_t *p_header = get_header();
    // 为整张偏移表预留空间，首条记录从块头之后开始。
    p_header->offset = sizeof(disk_block_header_t);
    // 旧槽位内容不再属于有效记录。
    p_header->rec_count = 0;
    // 工作分片与连续序号共同标识此块。
    p_header->block_id  = disk_block_id_t(worker_id, seq_number);
  }

  //---------------------------------------------------------------------------
  // 以主机序检查已封块的头部是否符合预期位置。
  int disk_block_header_t::verify(disk_block_id_t expected_block_id, const DoutPrefixProvider* dpp)
  {
    // 偏移字段必须已经从写游标替换成两种封块标记之一。
    if (unlikely(offset != BLOCK_MAGIC && offset != LAST_BLOCK_MAGIC)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR::bad magic number (0x" << std::hex << offset << std::dec << ")" << dendl;
      return -EINVAL;
    }

    // 声明的记录数不能超过固定偏移表容量。
    if (unlikely(rec_count > MAX_REC_IN_BLOCK) ) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR::rec_count=" << rec_count << " > MAX_REC_IN_BLOCK" << dendl;
      return -EINVAL;
    }

    // 即使标记正确，也要排除从其他位置读来的块。
    if (unlikely(this->block_id != expected_block_id)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR::block_id=" << block_id
                        << "!= expected_block_id=" << expected_block_id << dendl;
      return -EINVAL;
    }

    return 0;
  }

  //---------------------------------------------------------------------------
  // 尝试在当前块追加整条记录，空间不足时保留原块状态。
  record_id_t disk_block_t::add_record(const disk_record_t *p_rec,
                                       const DoutPrefixProvider *dpp)
  {
    disk_block_header_t *p_header = get_header();
    // 先检查槽位，避免偏移表写越界。
    if (unlikely(p_header->rec_count >= MAX_REC_IN_BLOCK)) {
      ldpp_dout(dpp, 20)  << __func__ << "::rec_count=" << p_header->rec_count
                          << ", MAX_REC_IN_BLOCK=" << MAX_REC_IN_BLOCK << dendl;
      // 返回首个无效槽号，通知序列换块。
      return MAX_REC_IN_BLOCK;
    }

    // 剩余字节恰好够用时也允许追加。
    if ((DISK_BLOCK_SIZE - p_header->offset) >= p_rec->length()) {
      // 以递增前的记录数作为下标，保存从块首计算的起点。
      p_header->rec_offsets[p_header->rec_count] = p_header->offset;
      unsigned rec_id = p_header->rec_count;
      p_header->rec_count ++;
      // 在预留位置编码，再按缓存长度推进下一个写入位置。
      p_rec->serialize(data+p_header->offset);
      p_header->offset += p_rec->length();
      return rec_id;
    }
    else {
      // 字节不足与槽位耗尽使用同一换块信号。
      return MAX_REC_IN_BLOCK;
    }
  }

  //---------------------------------------------------------------------------
  // 把可追加块转换为可供下一阶段读取的固定大小块。
  void disk_block_t::close_block(const DoutPrefixProvider* dpp, bool has_more)
  {
    disk_block_header_t *p_header = get_header();
    ldpp_dout(dpp, 20) << __func__ << "::rec_count=" << p_header->rec_count
                       << ", has_more=" << (has_more? "TRUE" : "FALSE") << dendl;

    // 清零记录区未使用的尾部，避免将上次使用的尾部内容带入输出。
    memset(data + p_header->offset, 0, (DISK_BLOCK_SIZE - p_header->offset));
    // 后续仍有记录时标为延续，即便下一块属于另一个对象。
    if (has_more) {
      p_header->offset = HTOCEPH_16(BLOCK_MAGIC);
    }
    else {
      // 收尾时用终止标记覆盖原来的可写位置。
      p_header->offset = HTOCEPH_16(LAST_BLOCK_MAGIC);
    }
    // 仍按主机序计数遍历，只转换已有记录对应的偏移。
    for (unsigned i = 0; i < p_header->rec_count; i++) {
      p_header->rec_offsets[i] = HTOCEPH_16(p_header->rec_offsets[i]);
    }
    // 最后再转换计数和块号，封块后不能继续按写游标追加。
    p_header->rec_count = HTOCEPH_16(p_header->rec_count);
    p_header->block_id  = HTOCEPH_32((uint32_t)p_header->block_id);
    // TBD: CRC
  }

  //---------------------------------------------------------------------------
  // 原地转换磁盘块头，调用者随后按主机序验证。
  void disk_block_header_t::deserialize()
  {
    // 这里还原的是封块标记，不能用于计算剩余空间。
    this->offset    = CEPHTOH_16(this->offset);
    this->rec_count = CEPHTOH_16(this->rec_count);
    this->block_id  = CEPHTOH_32((uint32_t)this->block_id);
    // 循环直接使用读出的计数，调用者稍后才检查槽数上限。
    for (unsigned i = 0; i < this->rec_count; i++) {
      this->rec_offsets[i] = CEPHTOH_16(this->rec_offsets[i]);
    }
  }

  //---------------------------------------------------------------------------
  // 为单独构造的块序列建立与分片数组相同的初始状态。
  disk_block_seq_t::disk_block_seq_t(const DoutPrefixProvider* dpp_in,
                                     disk_block_t *p_arr_in,
                                     work_shard_t worker_id,
                                     md5_shard_t md5_shard,
                                     worker_stats_t *p_worker_stats_in)
  {
    // 把外部缓冲和统计对象转交统一初始化入口。
    activate(dpp_in, p_arr_in, worker_id, md5_shard, p_worker_stats_in);
  }

  //---------------------------------------------------------------------------
  // 激活一条独立的输出序列，不在这里分配块存储。
  void disk_block_seq_t::activate(const DoutPrefixProvider* dpp_in,
                                  disk_block_t *p_arr_in,
                                  work_shard_t worker_id,
                                  md5_shard_t md5_shard,
                                  worker_stats_t *p_worker_stats_in)
  {
    // 保存借用的上下文和数组，调用方须覆盖整个写出周期。
    dpp            = dpp_in;
    p_arr          = p_arr_in;
    // 两个分片号共同区分不同输出流的中间对象。
    d_worker_id    = worker_id;
    d_md5_shard    = md5_shard;
    // 工作分片统计供未提供摘要统计的路径使用。
    p_worker_stats = p_worker_stats_in;
    p_curr_block   = nullptr;
    // 新序列从第一个 slab 的零号块开始。
    d_seq_number   = 0;

    // 此处只清一个块的大小，其余块在切换时初始化块头。
    memset(p_arr, 0, sizeof(disk_block_t));
    // 将当前指针指向数组首块并写入初始编号。
    slab_reset();
  }

  //---------------------------------------------------------------------------
  [[maybe_unused]]static int print_manifest(const DoutPrefixProvider *dpp,
                                            RGWRados                 *rados,
                                            const bufferlist         &manifest_bl)
  {
    RGWObjManifest manifest;
    try {
      auto bl_iter = manifest_bl.cbegin();
      decode(manifest, bl_iter);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 1)  << __func__ << "::ERROR: unable to decode manifest" << dendl;
      return -EINVAL;
    }

    unsigned idx = 0;
    for (auto p = manifest.obj_begin(dpp); p != manifest.obj_end(dpp); ++p, ++idx) {
      rgw_raw_obj raw_obj = p.get_location().get_raw_obj(rados);
      ldpp_dout(dpp, 20) << idx << "] " << raw_obj.oid << dendl;
    }
    ldpp_dout(dpp, 20) << "==============================================" << dendl;
    return 0;
  }

  //---------------------------------------------------------------------------
  std::ostream& operator<<(std::ostream& out, const disk_block_id_t& block_id)
  {
    std::ios_base::fmtflags flags = out.flags();
    out << std::hex << "0x"
        << (uint32_t)block_id.get_work_shard_id() << "::"
        << (uint32_t)block_id.get_slab_id() << "::"
        << (uint32_t)block_id.get_block_offset();

    if (flags & std::ios::dec) {
      out << std::dec;
    }
    return out;
  }

  //---------------------------------------------------------------------------
  // 将同一批块映射到同一个去重中间对象。
  std::string disk_block_id_t::get_slab_name(md5_shard_t md5_shard) const
  {
    // SLAB.MD5_ID.WORKER_ID.SLAB_SEQ_ID
    // 三段十六进制字段依次编码摘要分片、工作分片和批号。
    const char *SLAB_NAME_FORMAT = "SLB.%03X.%02X.%04X";
    static constexpr uint32_t SLAB_NAME_SIZE = 16;
    char name_buf[SLAB_NAME_SIZE];
    // 提取批号时舍弃块内下标，随机读再单独换算字节偏移。
    slab_id_t slab_id = get_slab_id();
    work_shard_t work_id = get_work_shard_id();
    // 按固定顺序拼接，供写入、整批扫描和随机回读共用。
    unsigned n = snprintf(name_buf, sizeof(name_buf), SLAB_NAME_FORMAT,
                          md5_shard, work_id, slab_id);
    std::string oid(name_buf, n);
    return oid;
  }

  //---------------------------------------------------------------------------
  // 从去重表保存的位置回读源候选，并复核与目标的匹配条件。
  int load_record(librados::IoCtx          &ioctx,
                  const disk_record_t      *p_tgt_rec,
                  disk_record_t            *p_src_rec, /* OUT */
                  disk_block_id_t           block_id,
                  record_id_t               rec_id,
                  md5_shard_t               md5_shard,
                  const DoutPrefixProvider *dpp,
                  md5_stats_t              *p_md5_stats)

  {
    // 块号未编码摘要分片，须由处理当前候选的调用者提供。
    std::string oid(block_id.get_slab_name(md5_shard));
    // 即便只需一条记录，也要读整块以取得偏移表。
    int read_len = DISK_BLOCK_SIZE;
    static_assert(sizeof(disk_block_t) == DISK_BLOCK_SIZE);
    // 低八位是块下标，转换成对象内字节偏移后才能读。
    int byte_offset = block_id.get_block_offset() * DISK_BLOCK_SIZE;
    bufferlist bl;
    // 同步读取该块，返回值是字节数或负错误码。
    int ret = ioctx.read(oid, bl, read_len, byte_offset);
    // 短读直接原样返回，读到零字节时也会返回零且未填写输出。
    if (unlikely(ret != read_len)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed to read block from " << oid
                        << "::ret=" << ret << "::err=" << cpp_strerror(-ret)<<dendl;
      return ret;
    }
    else {
      ldpp_dout(dpp, 20) << __func__ << "::oid=" << oid << "::ret=" << ret
                         << "::len=" << bl.length() << dendl;
    }

    // 把读缓冲整理成连续内存，以块首为基址访问记录。
    const char *p = bl.c_str();
    disk_block_t *p_disk_block = (disk_block_t*)p;
    disk_block_header_t *p_header = p_disk_block->get_header();
    // 先恢复主机序，再核对标记、槽数和请求的块号。
    p_header->deserialize();
    ret = p_header->verify(block_id, dpp);
    // 块头不符时不再解释变长区。
    if (ret != 0) {
      return ret;
    }

    // 直接以调用方给出的槽号取偏移，此处未与有效槽数比较。
    unsigned offset = p_header->rec_offsets[rec_id];
    // We deserialize the record inside the CTOR
    // 从指定起点解码并计入摘要处理阶段的校验统计。
    disk_record_t rec(p + offset);
    ret = rec.validate(__func__, dpp, block_id, rec_id, nullptr, p_md5_stats);
    // 格式错误时不向调用者交付源记录。
    if (unlikely(ret != 0)) {
      return ret;
    }

    // 两半摘要、分段数、逻辑大小及存储类别须同时相同。
    if (rec.s.md5_high       == p_tgt_rec->s.md5_high       &&
        rec.s.md5_low        == p_tgt_rec->s.md5_low        &&
        rec.s.num_parts      == p_tgt_rec->s.num_parts      &&
        rec.s.obj_bytes_size == p_tgt_rec->s.obj_bytes_size &&
        rec.stor_class       == p_tgt_rec->stor_class) {
      // 只在候选条件匹配后填写输出，强摘要比较留给后续流程。
      *p_src_rec = rec;
      return 0;
    }
    else {
      ldpp_dout(dpp, 5) << __func__ << "::ERR: Bad record in block=" << block_id
                        << ", rec_id=" << rec_id << dendl;
      // 位置可读但候选不匹配时报告输入输出错误。
      return -EIO;
    }

    return 0;
  }

  //---------------------------------------------------------------------------
  [[maybe_unused]]static void
  copy_bl_multi_parts(const bufferlist &bl_in, bufferlist &bl_out,
                      const DoutPrefixProvider* dpp)
  {
    const size_t MAX = 260*1024;
    char buff[MAX];
    std::srand(std::time({}));

    std::vector<int> vec;
    auto bl_itr = bl_in.cbegin();
    size_t len = bl_in.length();
    while (len) {
      const int random_value = std::rand();
      size_t req_len = std::min((random_value % MAX), len);
      if (len < MAX) {
        req_len = len;
      }
      vec.push_back(req_len);
      const char *p = get_next_data_ptr(bl_itr, buff, req_len, dpp);
      bufferptr ptr(p, req_len);
      bl_out.append(ptr);
      len -= req_len;
    }
    ldpp_dout(dpp, 20) << __func__ << "::req_len=" << vec << dendl;
  }

  //---------------------------------------------------------------------------
  // 顺序处理阶段一次读取整个中间对象，返回读取字节数或错误。
  int load_slab(librados::IoCtx &ioctx,
                bufferlist &bl_out,
                md5_shard_t md5_shard,
                work_shard_t worker_id,
                uint32_t seq_number,
                const DoutPrefixProvider* dpp)
  {
    // 用当前块序号推导批号，读取从对象起点开始且长度参数为零。
    disk_block_id_t block_id(worker_id, seq_number);
    std::string oid(block_id.get_slab_name(md5_shard));
    ldpp_dout(dpp, 20) << __func__ << "::worker_id=" << (uint32_t)worker_id
                       << ", md5_shard=" << (uint32_t)md5_shard
                       << ", seq_number=" << seq_number
                       << ":: oid=" << oid << dendl;
#ifndef DEBUG_FRAGMENTED_BUFFERLIST
    int ret = ioctx.read(oid, bl_out, 0, 0);
    if (ret > 0) {
      ldpp_dout(dpp, 20) << __func__ << "::oid=" << oid << ", len="
                         << bl_out.length() << dendl;
    }
#else
    // DEBUG MODE to test with fragmented bufferlist
    bufferlist bl_in;
    // read full object
    int ret = ioctx.read(oid, bl_in, 0, 0);
    if (ret > 0) {
      ldpp_dout(dpp, 20) << __func__ << "::oid=" << oid << ", len="
                         << bl_in.length() << dendl;
      copy_bl_multi_parts(bl_in, bl_out, dpp);
    }
#endif
    else {
      // 读到空对象不能代替终止块，改报无数据供上层决定是否跳批。
      if (ret == 0) {
        // no error reported, but we read nothing which should never happen
        ldpp_dout(dpp, 1) << __func__ << "::ERR: Empty SLAB " << oid << dendl;
        ret = -ENODATA;
      }
      ldpp_dout(dpp, 5) << __func__ << "::ERR: failed to read " << oid
                        << ", error is " << cpp_strerror(-ret) << dendl;
    }
    // 正常返回原始字节数，底层负错误也保留。
    return ret;
  }

  //---------------------------------------------------------------------------
  // 把已封好的连续块写入后台去重使用的中间对象。
  int store_slab(librados::IoCtx &ioctx,
                 bufferlist &bl,
                 md5_shard_t md5_shard,
                 work_shard_t worker_id,
                 uint32_t seq_number,
                 const DoutPrefixProvider* dpp)
  {
    // 使用当前批的块序号命名，不能提前推进到下一批。
    disk_block_id_t block_id(worker_id, seq_number);
    std::string oid(block_id.get_slab_name(md5_shard));
    ldpp_dout(dpp, 20) << __func__ << "::oid=" << oid << ", len="
                       << bl.length() << dendl;
    // 无候选时也应传入一个终止块，禁止写空缓冲。
    ceph_assert(bl.length());

    // 同步覆盖这个中间对象，不更新用户对象正文或桶索引。
    int ret = ioctx.write_full(oid, bl);
    if (ret == 0) {
      ldpp_dout(dpp, 20) << __func__ << "::SLAB was written successfully" << dendl;
    }
    else {
      ldpp_dout(dpp, 1) << "ERROR: failed to write " << oid
                        << "::ret=" << ret << "::" << cpp_strerror(-ret) << dendl;
    }

    // 原样交回写结果，由块序列统计失败。
    return ret;
  }

  //---------------------------------------------------------------------------
  // 写出截至当前块的有效区域，调用返回后复用整个数组。
  int disk_block_seq_t::flush(librados::IoCtx &ioctx, md5_stats_t *p_md5_stats)
  {
    // 指针差加一以包含刚刚封好的当前块。
    unsigned len = (p_curr_block + 1 - p_arr) * sizeof(disk_block_t);
    // 直接引用外部数组内存，必须等同步写返回才能重用。
    bufferlist bl = bufferlist::static_from_mem((char*)p_arr, len);
    // 用尚未递增的序号确定当前批的对象名。
    int ret = store_slab(ioctx, bl, d_md5_shard, d_worker_id, d_seq_number, dpp);
    // 写失败按当前处理阶段计数，下面仍会继续重置缓冲。
    if (unlikely(ret != 0)) {
      if (p_md5_stats) {
        p_md5_stats->write_slab_failure++;
      }
      // 扫描阶段没有摘要统计，失败归入工作分片。
      else {
        p_worker_stats->write_slab_failure++;
      }
    }
    // Need to make sure the call to rgw_put_system_obj was fully synchronous

    // d_seq_number++ must be called **after** flush!!
    // 无论成功与否都推进块号，这里没有保留原批次重试。
    d_seq_number++;
    // 扫描阶段按写出尝试累计批数，不能据此判断成功数。
    if (!p_md5_stats) {
      p_worker_stats->egress_slabs++;
    }
    // 从数组首块重新开始，向调用者保留本次写结果。
    slab_reset();
    return ret;
  }

  //---------------------------------------------------------------------------
  // 在本阶段结束时强制写出尾批，给顺序读方提供终止信号。
  int disk_block_seq_t::flush_disk_records(librados::IoCtx &ioctx,
                                           md5_stats_t     *p_md5_stats)
  {
    // 只有绑定过缓冲的序列才能收尾。
    ceph_assert(p_arr);
    ldpp_dout(dpp, 20) << __func__ << "::worker_id=" << (uint32_t)d_worker_id
                       << ", md5_shard=" << (uint32_t)d_md5_shard << dendl;

    // we need to force flush at the end of a cycle even if there was no work done
    // it is used as a signal to worker in the next step
    // 首块为空也继续封块，读方可据零记录数结束扫描。
    if (p_curr_block == &p_arr[0] && p_curr_block->is_empty()) {
      ldpp_dout(dpp, 20) << __func__ << "::Empty buffers, generate terminating block" << dendl;
    }
    // 工作分片的输出块计数包含终止块。
    if (!p_md5_stats) {
      p_worker_stats->egress_blocks++;
    }
    // 传入假值，明确本序列不再有后续块。
    p_curr_block->close_block(dpp, false);

    // 即使只有一个空块也写出，返回底层结果。
    int ret = flush(ioctx, p_md5_stats);
    return ret;
  }

  //---------------------------------------------------------------------------
  // 原地缩减超长候选，让完整去重流程按需回读对象头。
  static void set_remote_attrs_mode(disk_record_t *p_rec,
                                    const DoutPrefixProvider *dpp,
                                    md5_stats_t *p_md5_stats)
  {
    // 同时清除清单内容和长度，让空间预估与实际编码一致。
    p_rec->manifest_bl.clear();
    p_rec->s.manifest_len = 0;
    // 压缩属性也移出记录，保留对象身份及引用标签。
    p_rec->compression_bl.clear();
    p_rec->s.compression_len = 0;
    // 标记属性须另取，以区别于对象本身没有这些属性。
    p_rec->s.flags.set_remote_attrs();
    // 只有提供摘要阶段统计时才累计这种退化记录。
    if (p_md5_stats) {
      p_md5_stats->remote_attrs_records++;
    }
    ldpp_dout(dpp, 20) << __func__ << "::record too large (" << p_rec->length()
                       << "), set remote_attrs for " << p_rec->obj_name << dendl;
  }

  //---------------------------------------------------------------------------
  // 将候选追加到当前序列，跨块时按需写出已满的一批。
  int disk_block_seq_t::add_record(librados::IoCtx  &ioctx,
                                   disk_record_t   *p_rec,
                                   record_info_t   *p_rec_info,
                                   md5_stats_t     *p_md5_stats)
  {
    // When manifest/compression make the record too large, drop them and
    // set a flag so STEP_REMOVE_DUPLICATES fetches them from the object head.
    // 仅在空块也容纳不下时才移除大属性。
    if (p_rec->length() > MAX_REC_SIZE) {
      set_remote_attrs_mode(p_rec, dpp, p_md5_stats);
    }

    // 尚无实际槽位，以占位坐标调用校验。
    disk_block_id_t null_block_id;
    int ret = p_rec->validate(__func__, dpp, null_block_id, MAX_REC_IN_BLOCK,
                              p_worker_stats, p_md5_stats);
    // 缩减后仍然超限或版本错误则退出，不改变块游标。
    if (unlikely(ret != 0)) {
      return ret;
    }

    // 工作分片在写入内存前计数，后续写出仍可能失败。
    if (!p_md5_stats) {
      p_worker_stats->egress_records ++;
    }

    // first, try and add the record to the current open block
    // 先尝试在当前块分配槽位。
    p_rec_info->rec_id = p_curr_block->add_record(p_rec, dpp);
    // 返回有效槽号时立即交回坐标，当前块仍在内存中。
    if (p_rec_info->rec_id < MAX_REC_IN_BLOCK) {
      p_rec_info->block_id = p_curr_block->get_block_id();
      return 0;
    }
    else {
      // Not enough space left in current block, close it and open the next block
      ldpp_dout(dpp, 20) << __func__ << "::Block is full-> close and move to next" << dendl;
      // 换块时扫描阶段累计刚填完的块。
      if (!p_md5_stats) {
        p_worker_stats->egress_blocks++;
      }
      // 待追加的记录还未存下，旧块必须标明后面有数据。
      p_curr_block->close_block(dpp, true);
    }

    // Do we have more Blocks in the block-array ?
    // 当前批还有空间时只换块，不访问存储池。
    if (p_curr_block < last_block()) {
      // 物理指针和逻辑序号各推进一块。
      p_curr_block ++;
      d_seq_number ++;
      // 初始化新块后重试同一记录，之前已校验可放入空块。
      p_curr_block->init(d_worker_id, d_seq_number);
      p_rec_info->rec_id = p_curr_block->add_record(p_rec, dpp);
    }
    else {
      ldpp_dout(dpp, 20)  << __func__ << "::calling flush()" << dendl;
      // 数组耗尽时写出整批，返回后首块已经重置。
      ret = flush(ioctx, p_md5_stats);
      // 上一批写失败也会继续追加本条记录，返回码仍保留写错误。
      p_rec_info->rec_id = p_curr_block->add_record(p_rec, dpp);
    }

    // 返回新位置时须一并检查返回码，坐标本身不能证明写出成功。
    p_rec_info->block_id = p_curr_block->get_block_id();
    return ret;
  }

  //---------------------------------------------------------------------------
  // 将外部内存依次划给当前工作分片下的各个摘要分片。
  disk_block_array_t::disk_block_array_t(const DoutPrefixProvider* dpp,
                                         uint8_t *raw_mem,
                                         uint64_t raw_mem_size,
                                         work_shard_t worker_id,
                                         worker_stats_t *p_worker_stats,
                                         md5_shard_t num_md5_shards)
  {
    // 保存启用的分片数和这些序列共同使用的工作编号。
    d_num_md5_shards = num_md5_shards;
    d_worker_id = worker_id;
    // 先按字节求缓冲末端，再以固定块为单位切分。
    disk_block_t *p     = (disk_block_t *)raw_mem;
    disk_block_t *p_end = (disk_block_t *)(raw_mem + raw_mem_size);

    // 每个摘要分片独占一整批块，互不共用写游标。
    for (unsigned md5_shard = 0; md5_shard < d_num_md5_shards; md5_shard++) {
      ldpp_dout(dpp, 20) << __func__ << "::p=" << p << "::p_end=" << p_end << dendl;
      // 剩余区域必须能容纳完整的一批，不能只分配部分块。
      if (p + DISK_BLOCK_COUNT <= p_end) {
        // 把当前区间交给该分片并越过已分配的块。
        d_disk_arr[md5_shard].activate(dpp, p, d_worker_id, md5_shard, p_worker_stats);
        p += DISK_BLOCK_COUNT;
      }
      else {
        ldpp_dout(dpp, 1) << __func__ << "::ERR: buffer overflow! "
                          << "::md5_shard=" << md5_shard << "/" << d_num_md5_shards
                          << "::raw_mem_size=" << raw_mem_size << dendl;
        ldpp_dout(dpp, 1) << __func__
                          << "::sizeof(disk_block_t)=" << sizeof(disk_block_t)
                          << "::DISK_BLOCK_COUNT=" << DISK_BLOCK_COUNT << dendl;
        // 空间不足直接中止，无法留下部分激活的数组继续工作。
        ceph_abort();
      }
    }
  }

  //---------------------------------------------------------------------------
  // 结束工作分片的扫描输出，逐个写出摘要分片的终止块。
  void disk_block_array_t::flush_output_buffers(const DoutPrefixProvider* dpp,
                                                librados::IoCtx &ioctx)
  {
    // 遍历所有已启用序列，包括未收到记录的分片。
    for (md5_shard_t md5_shard = 0; md5_shard < d_num_md5_shards; md5_shard++) {
      ldpp_dout(dpp, 20) <<__func__ << "::flush buffers:: worker_id="
                         << d_worker_id<< ", md5_shard=" << md5_shard << dendl;
      // 空统计指针选择工作分片记账，此处忽略单批错误并继续下一项。
      d_disk_arr[md5_shard].flush_disk_records(ioctx, nullptr);
    }
  }
} // namespace rgw::dedup
