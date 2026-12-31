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

#include "rgw_dedup_utils.h"
#include "common/ceph_crypto.h"
#include "include/container_ios.h"

namespace rgw::dedup {

  //---------------------------------------------------------------------------
  std::ostream& operator<<(std::ostream &out, const dedup_req_type_t& dedup_type)
  {
    if (dedup_type == dedup_req_type_t::DEDUP_TYPE_NONE) {
      out << "DEDUP_TYPE_NONE";
    }
    else if (dedup_type == dedup_req_type_t::DEDUP_TYPE_ESTIMATE) {
      out << "DEDUP_TYPE_ESTIMATE";
    }
    else if (dedup_type == dedup_req_type_t::DEDUP_TYPE_EXEC) {
      out << "DEDUP_TYPE_EXEC (full dedup)";
    }
    else {
      out << "\n*** unexpected dedup_type ***\n";
    }

    return out;
  }

  //---------------------------------------------------------------------------
  // 编译期只验证上限位于对象起点，对齐本身不提供并发同步。
  void validate_max_calls_offset()
  {
    // max_calls must be the first data member to guarantee 8 Bytes alignment
    // this will allow us to avoid using std::atomic (which is expensive)
    static_assert(offsetof(Throttle, max_calls) == 0);
  }

  //---------------------------------------------------------------------------
  // 持久化限速策略时只传递每秒上限。
  void encode(const Throttle& t, ceph::bufferlist& bl)
  {
    ENCODE_START(1, 1, bl);
    // 第一版按六十四位编码，不能直接改用内存字段宽度。
    uint64_t max_calls_per_sec = t.get_max_calls_per_second();
    encode(max_calls_per_sec, bl);
    ENCODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 从版本化数据恢复配置，不恢复发送方的剩余令牌。
  void decode(Throttle& t, ceph::bufferlist::const_iterator& bl)
  {
    DECODE_START(1, bl);
    uint64_t max_calls_per_sec;
    decode(max_calls_per_sec, bl);
    // 收窄为三十二位后只修改上限，此处没有范围检查或重开窗口。
    t.set_max_calls_per_sec(static_cast<uint32_t>(max_calls_per_sec));
    DECODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  std::ostream& operator<<(std::ostream &out, const throttle_action_t& msg)
  {
    if (msg.op_type == BUCKET_INDEX_OP) {
      out << "Set Bucket Index Throttling to ";
      if (msg.limit) {
        out << msg.limit << " IOPS";
      }
      else {
        out << "unlimited IOPS";
      }
    }
    else if (msg.op_type == METADATA_ACCESS_OP) {
      out << "Set Metadata Throttling to ";
      if (msg.limit) {
        out << msg.limit << " IOPS";
      }
      else {
        out << "unlimited IOPS";
      }
    }
    else if (msg.op_type == DATA_READ_WRITE_OP) {
      out << "Set Read/Write Throttling to " << msg.limit << " MB/sec";
    }
    else {
      out << "\n*** unexpected throttling type ***\n";
    }

    return out;
  }

  //---------------------------------------------------------------------------
  std::ostream& operator<<(std::ostream &out, const throttle_msg_t& msg)
  {
    for (auto action : msg.vec) {
      out << action << " :: ";
    }
    return out;
  }

  //---------------------------------------------------------------------------
  // 单个动作使用独立版本头，便于作为消息向量元素传输。
  void encode(const throttle_action_t& m, ceph::bufferlist& bl)
  {
    ENCODE_START(1, 1, bl);
    // 先按整数写出类别，再写依赖类别解释的限额。
    encode((int)m.op_type, bl);
    encode(m.limit, bl);
    ENCODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 通知接收端先还原动作，随后才按类别更新本地限速器。
  void decode(throttle_action_t& m, ceph::bufferlist::const_iterator& bl)
  {
    DECODE_START(1, bl);
    int tmp;
    // 按编码使用的整数类型读取，避免依赖枚举底层表示。
    decode(tmp, bl);
    // 强制转换不筛除未知编号，是否接受由通知处理分支决定。
    m.op_type = (op_type_t)tmp;
    // 桶索引和元数据动作的零限额会关闭相应限速。
    decode(m.limit, bl);
    DECODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 整条调速通知在各动作之外另有消息版本。
  void encode(const throttle_msg_t& m, ceph::bufferlist& bl)
  {
    ENCODE_START(1, 1, bl);
    // 按向量顺序保存，保留同类动作的先后关系。
    encode(m.vec, bl);
    ENCODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 还原调速批次，外层通知回调捕获缓冲区异常并应答无效参数。
  void decode(throttle_msg_t& m, ceph::bufferlist::const_iterator& bl)
  {
    DECODE_START(1, bl);
    // 向量解码逐项调用动作解码器，此处尚未应用限额。
    decode(m.vec, bl);
    DECODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 合并已分组的候选统计，不在累加时重新匹配对象。
  dedup_stats_t& dedup_stats_t::operator+=(const dedup_stats_t& other)
  {
    // 单例键数与有重复项的组数按各自口径累加。
    this->singleton_count += other.singleton_count;
    this->unique_count += other.unique_count;
    // 重复项数量和估算节省的字节数分别累计。
    this->duplicate_count += other.duplicate_count;
    this->dedup_bytes_estimate += other.dedup_bytes_estimate;
    return *this;
  }

  //---------------------------------------------------------------------------
  std::ostream& operator<<(std::ostream &out, const dedup_stats_t& stats)
  {
    out << "::singleton_count="  << stats.singleton_count
        << "::unique_count="     << stats.unique_count
        << "::duplicate_count="  << stats.duplicate_count
        << "::duplicated_bytes=" << stats.dedup_bytes_estimate;
    return out;
  }

  //---------------------------------------------------------------------------
  // 将候选分组结果写成可嵌入摘要分片统计的第一版记录。
  void encode(const dedup_stats_t& ds, ceph::bufferlist& bl)
  {
    ENCODE_START(1, 1, bl);
    // 先保存只出现一次的键数和含重复项的组数。
    encode(ds.singleton_count, bl);
    encode(ds.unique_count, bl);
    // 再保存可获益的重复项数量和预计节省的字节数。
    encode(ds.duplicate_count, bl);
    encode(ds.dedup_bytes_estimate, bl);
    ENCODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 按第一版字段次序恢复估算快照。
  void decode(dedup_stats_t& ds, ceph::bufferlist::const_iterator& bl)
  {
    DECODE_START(1, bl);
    // 前两项的单位是键组，第三项统计重复记录。
    decode(ds.singleton_count, bl);
    decode(ds.unique_count, bl);
    decode(ds.duplicate_count, bl);
    // 最后一项为预估字节，不能当作已经释放的空间。
    decode(ds.dedup_bytes_estimate, bl);
    DECODE_FINISH(bl);
  }

  // convert a hex-string to a 64bit integer (max 16 hex digits)
  //---------------------------------------------------------------------------
  // 将一段十六进制文本按高位在前转换为候选摘要的一半。
  bool hex2int(const char *p, const char *p_end, uint64_t *p_val)
  {
    // 每个字符占四位，超过十六个字符就无法放入结果。
    if (p_end - p <= (int)(sizeof(uint64_t) * 2)) {
      uint64_t val = 0;
      // 逐字符累积，遇到非法字符时保留调用者原有输出。
      while (p < p_end) {
        // get current character then increment
        uint8_t byte = *p++;
        // transform hex character to the 4bit equivalent number, using the ASCII table indexes
        // 数字字符直接映射为零到九。
        if (byte >= '0' && byte <= '9') {
          byte = byte - '0';
        }
        // 小写字母接在数字之后表示十到十五。
        else if (byte >= 'a' && byte <='f') {
          byte = byte - 'a' + 10;
        }
        // 大写字母与小写字母具有相同数值。
        else if (byte >= 'A' && byte <='F') {
          byte = byte - 'A' + 10;
        }
        else {
          // terminate on the first non hex char
          return false;
        }
        // shift 4 to make space for new digit, and add the 4 bits of the new digit
        // 已读部分左移四位，将本次数字并入最低位。
        val = (val << 4) | (byte & 0xF);
      }
      // 整个区间通过后才写出，空区间会得到零。
      *p_val = val;
      return true;
    }
    else {
      // 超长输入直接失败，不截取低位。
      return false;
    }
  }

  //---------------------------------------------------------------------------
  // 将分段数后缀按十进制读入十六位无符号数。
  bool dec2int(const char *p, const char* p_end, uint16_t *p_val)
  {
    uint16_t val = 0;
    // 按给定末端结束，不要求缓冲区以空字符结尾。
    while (p < p_end) {
      uint8_t byte = *p++;
      // 段数只允许十进制数字。
      if (byte >= '0' && byte <= '9') {
        // 每轮结果写回十六位变量，上层检查上限前就可能发生回绕。
        val = val * 10 + (byte - '0');
      }
      else {
        // terminate on the first non hex char
        // 非数字使整个后缀解析失败。
        return false;
      }
    }
    // 没读到字符时也会把初值零写回。
    *p_val = val;
    return true;
  }

  // 16Bytes MD5 takes 32 chars
  // 固定摘要区对应十六字节的十六进制表示。
  const unsigned MD5_LENGTH = 32;

  //---------------------------------------------------------------------------
  // 识别可选的分段数后缀，摘要字符另行解析。
  static bool get_num_parts(const std::string & etag, uint16_t *p_num_parts)
  {
    // Amazon S3 multipart upload Maximum number = 10,000
    const unsigned MAX_PARTS = 10000;
    // 此处只判定没有后缀，长度不足也会被归到普通对象。
    if (etag.length() <= MD5_LENGTH) {
      // i.e. no multipart
      *p_num_parts = 0;
      return true;
    }

    // Amazon S3 multipart upload Maximum number = 10,000 (5 decimal digits)
    // We need 1 extra byte for the '-' delimiter and 1 extra byte for '"' at the end
    // 7 Bytes should suffice, but we roundup to 8 Bytes
    const unsigned MAX_PART_LEN = 8;
    // 限制整个输入长度，使后缀搜索只需覆盖末尾八个字符。
    if (unlikely(etag.length() > MD5_LENGTH + MAX_PART_LEN)) {
      // illegal ETAG
      return false;
    }

    // 只在尾部窗口查找连字符，未强制它紧随第三十二个字符。
    std::string::size_type n = etag.find('-', etag.length() - MAX_PART_LEN);
    // 找不到分隔符时不能把多余文本当成普通摘要。
    if (n != std::string::npos) {
      char buff[MAX_PART_LEN];
      // again, 1 extra byte for the '-' delimiter
      // 从连字符后一字节起复制，分隔符本身不参与转换。
      unsigned copy_size = etag.length() - (n + 1);
      // 先限制拷贝范围，再按实际复制长度解释内容。
      if (copy_size <= MAX_PART_LEN) {
        unsigned nbytes = etag.copy(buff, copy_size, n+1);
        uint16_t num_parts;
        const unsigned MAX_UINT16_DIGITS = 5; // 65536
        // 最多读取五位，但这里没有要求后缀非空。
        if (nbytes <= MAX_UINT16_DIGITS) {
          // 先转换再检查一万上限，零也满足这个比较。
          if (dec2int(buff, buff+nbytes, &num_parts) && num_parts <= MAX_PARTS) {
            *p_num_parts = num_parts;
            return true;
          } // else, not all digits are legal
        }   // else, more than 5 digits
      }     // else, copy len too large
    }       // else, '-' delimiter was not found

    // illegal number of parts
    // 未命中合法后缀时不更新输出段数。
    return false;
  }

  //---------------------------------------------------------------------------
  // 从桶索引或头属性的 ETag 提取两半摘要与段数。
  bool parse_etag_string(const std::string& etag, parsed_etag_t *parsed_etag)
  {
    char buff[MD5_LENGTH*2];
    uint16_t num_parts = 0;
    // 先确定分段数，减少明显非法后缀进入摘要解析的机会。
    if (get_num_parts(etag, &num_parts)) {
      // 后面固定读取三十二个字符，这里没有核对短输入的实际复制长度。
      etag.copy(buff, MD5_LENGTH, 0);
      uint64_t high, low;
      // 前十六个字符按高半部解释。
      if (hex2int(buff, buff+16, &high)) {
        // 后半部也必须完整通过十六进制检查。
        if (hex2int(buff+16, buff+32, &low)) {
          // 所有转换都成功后才一起更新调用方的结果。
          parsed_etag->md5_high  = high;      // High Bytes of the Object Data MD5
          parsed_etag->md5_low   = low;       // Low  Bytes of the Object Data MD5
          parsed_etag->num_parts = num_parts; // How many parts were used in multipart upload
          return true;
        }
      }
    }

    // an illegal etag string
    // 任一阶段失败都让上层跳过该候选或报告属性异常。
    return false;
  }

  //---------------------------------------------------------------------------
  // 将候选记录中的数值字段还原为可写入属性的 ETag。
  void etag_to_bufferlist(uint64_t md5_high, uint64_t md5_low, uint16_t num_parts,
                          ceph::bufferlist *bl)
  {
    char buff[64];
    // 两半各补足十六个字符，保留前导零和高低顺序。
    int n = snprintf(buff, sizeof(buff), "%016lx%016lx", md5_high, md5_low);
    // 只有正段数才附加连字符及十进制后缀。
    if (num_parts >= 1) {
      n += snprintf(buff + n, sizeof(buff) - n, "-%u", num_parts);
    }
    // 按有效文本长度追加，不带字符串终止字节。
    bl->append(buff, n);
  }

  //---------------------------------------------------------------------------
  // 从分散缓冲区消费固定长度，调用者须保证剩余数据和暂存区足够。
  const char* get_next_data_ptr(bufferlist::const_iterator &bl_itr,
                                char data_buff[],
                                size_t len,
                                const DoutPrefixProvider* dpp)
  {
    const char *p = nullptr;
    // 取得首段连续地址的同时迭代器已经前移。
    size_t n = bl_itr.get_ptr_and_advance(len, &p);
    // 一段就足够时借用原缓冲区，返回值依赖其生命周期。
    if (n == len) {
      // we got a zero-copy raw pointer to contiguous data on the buffer-list
      return p;
    }

    std::vector<int> vec;
    // otherwise - copy the data to the @data_buff
    // 跨片时从调用方暂存区起点开始拼接。
    char *p_buff = data_buff;
    // 首次先复制已经取出的片段，不能再次推进而漏掉它。
    do {
      vec.push_back(n);
      std::memcpy(p_buff, p, n);
      // 写指针与尚缺字节数按本轮实际取得的长度同步更新。
      p_buff += n;
      len -= n;
      // 只有还缺数据才继续取下一片，循环依赖每轮能取得非零长度。
      if (len > 0) {
        n = bl_itr.get_ptr_and_advance(len, &p);
      }
    } while (len > 0);

    ldpp_dout(dpp, 20) << __func__ << "::vec=" << vec << dendl;
    // 跨片结果由调用方暂存区承载，复用前需消费完毕。
    return data_buff;
  }

  // 名称表顺序与紧急控制消息的枚举值逐项对应。
  static const char* s_urgent_msg_names[] = {
    "URGENT_MSG_NONE",
    "URGENT_MSG_ABORT",
    "URGENT_MSG_PASUE",
    "URGENT_MSG_RESUME",
    "URGENT_MSG_RESTART",
    "URGENT_MSG_THROTTLE",
    "URGENT_MSG_INVALID"
  };

  //---------------------------------------------------------------------------
  // 将通知编号映射为名称，避免直接用外部整数访问数组。
  const char* get_urgent_msg_names(int msg)
  {
    // 包括无效哨兵本身在内的合法下标都可直接查表。
    if (msg <= URGENT_MSG_INVALID && msg >= URGENT_MSG_NONE) {
      return s_urgent_msg_names[msg];
    }
    else {
      // 负数或超过哨兵的编号统一返回无效名称。
      return s_urgent_msg_names[URGENT_MSG_INVALID];
    }
  }

  //---------------------------------------------------------------------------
  // 汇总工作分片的累计量，保留当前对象原有的耗时字段。
  worker_stats_t& worker_stats_t::operator+=(const worker_stats_t& other)
  {
    // 输入对象规模和写出的记录、块、批次分别统计。
    this->ingress_obj += other.ingress_obj;
    this->ingress_obj_bytes += other.ingress_obj_bytes;
    this->egress_records += other.egress_records;
    this->egress_blocks += other.egress_blocks;
    this->egress_slabs += other.egress_slabs;
    this->write_slab_failure += other.write_slab_failure;
    // 限速等待次数和微秒总量不能混为同一指标。
    this->bidx_throttle_sleep_events += other.bidx_throttle_sleep_events;
    this->bidx_throttle_sleep_time_usec += other.bidx_throttle_sleep_time_usec;
    // 小分段对象已包含在分段总数中，单独累计供细分。
    this->single_part_objs += other.single_part_objs;
    this->multipart_objs += other.multipart_objs;
    this->small_multipart_obj += other.small_multipart_obj;
    // 按标准与非标准类别分别合计数量和块对齐长度。
    this->default_storage_class_objs += other.default_storage_class_objs;
    this->default_storage_class_objs_bytes += other.default_storage_class_objs_bytes;
    this->non_default_storage_class_objs += other.non_default_storage_class_objs;
    this->non_default_storage_class_objs_bytes += other.non_default_storage_class_objs_bytes;
    // 保留各个筛选阶段的失败和跳过原因。
    this->ingress_corrupted_etag += other.ingress_corrupted_etag;
    this->ingress_skip_too_small_bytes += other.ingress_skip_too_small_bytes;
    this->ingress_skip_too_small += other.ingress_skip_too_small;
    this->ingress_skip_filtered_bucket += other.ingress_skip_filtered_bucket;
    this->ingress_skip_filtered_storage_class += other.ingress_skip_filtered_storage_class;
    this->ingress_skip_no_truncate_support += other.ingress_skip_no_truncate_support;
    this->ingress_skip_no_truncate_support_bytes += other.ingress_skip_no_truncate_support_bytes;

    // 总长度直接求和，单条长度峰值则需跨分片比较。
    this->total_bidx_record_length += other.total_bidx_record_length;
    // when aggregating stats from multiple shards we need to preserve the max logic
    // 只有来源分片出现更长记录时才替换全局最大值。
    if (other.max_bidx_record_length > this->max_bidx_record_length) {
      this->max_bidx_record_length = other.max_bidx_record_length;
    }

    // 记录越界和格式版本错误分别累计。
    this->failed_rec_overflow += other.failed_rec_overflow;
    this->failed_wrong_ver += other.failed_wrong_ver;

    return *this;
  }
  //---------------------------------------------------------------------------
  void worker_stats_t::dump(Formatter *f, unsigned num_shards) const
  {
    // main section
    {
      Formatter::ObjectSection main(*f, "main");
      if (num_shards) {
        f->dump_unsigned("Num Work-Shards", num_shards);
      }
      f->dump_unsigned("Ingress Objs count", this->ingress_obj);
      f->dump_unsigned("Accum byte size Ingress Objs", this->ingress_obj_bytes);
      f->dump_unsigned("Egress Records count", this->egress_records);
      f->dump_unsigned("Egress Blocks count", this->egress_blocks);
      f->dump_unsigned("Egress Slabs count", this->egress_slabs);
      if (this->egress_records) {
        f->dump_unsigned("Max Bucket-Index Record Length", this->max_bidx_record_length);
        f->dump_unsigned("Avg Bucket-Index Record Length",
                         this->total_bidx_record_length / this->egress_records);
      }
      f->dump_unsigned("Single part obj count", this->single_part_objs);
      f->dump_unsigned("Multipart obj count", this->multipart_objs);
      if (this->small_multipart_obj) {
        f->dump_unsigned("Small Multipart obj count", this->small_multipart_obj);
      }
    }

    {
      Formatter::ObjectSection notify(*f, "notify");
      if (this->bidx_throttle_sleep_events) {
        f->dump_unsigned("Bucket-Index Throttle Sleep Events",
                         this->bidx_throttle_sleep_events);
        f->dump_unsigned("Bucket-Index Throttle Sleep Time (sec)",
                         this->bidx_throttle_sleep_time_usec/MICROSECONDS_PER_SECOND);
      }

      if (this->non_default_storage_class_objs) {
        f->dump_unsigned("non default storage class objs",
                         this->non_default_storage_class_objs);
        f->dump_unsigned("non default storage class objs bytes",
                         this->non_default_storage_class_objs_bytes);
      }
      else {
        if (this->default_storage_class_objs != this->ingress_obj) {
          f->dump_unsigned("default storage class objs",
                           this->default_storage_class_objs);
        }
        if (this->default_storage_class_objs_bytes != this->ingress_obj_bytes) {
          f->dump_unsigned("default storage class objs bytes",
                           this->default_storage_class_objs_bytes);
        }
      }
    }

    {
      Formatter::ObjectSection skipped(*f, "skipped");
      if (this->ingress_skip_too_small) {
        f->dump_unsigned("Ingress skip: too small objs",
                         this->ingress_skip_too_small);
        f->dump_unsigned("Ingress skip: too small bytes",
                         this->ingress_skip_too_small_bytes);
      }

      if (this->ingress_skip_filtered_bucket) {
        auto skip_filtered_count = this->ingress_skip_filtered_bucket;
        if (num_shards) {
          // buckets are scanned once per worker-shard
          skip_filtered_count /= num_shards;
        }
        f->dump_unsigned("Ingress skip: filtered bucket", skip_filtered_count);
      }
      if (this->ingress_skip_filtered_storage_class) {
        f->dump_unsigned("Ingress skipped filtered storage class, num objects skipped",
                         this->ingress_skip_filtered_storage_class);
      }
      if (this->ingress_skip_no_truncate_support) {
        f->dump_unsigned("Ingress skip: EC no truncate support",
                         this->ingress_skip_no_truncate_support);
        f->dump_unsigned("Ingress skip: EC no truncate support bytes",
                         this->ingress_skip_no_truncate_support_bytes);
      }
    }

    {
      Formatter::ObjectSection failed(*f, "failed");
      if (this->write_slab_failure) {
        f->dump_unsigned("Write SLAB failures", this->write_slab_failure);
      }
      if (this->ingress_corrupted_etag) {
        f->dump_unsigned("Corrupted ETAG", this->ingress_corrupted_etag);
      }
      if (this->failed_rec_overflow) {
        f->dump_unsigned("Failed Record Overflow", this->failed_rec_overflow);
      }
      if (this->failed_wrong_ver) {
        f->dump_unsigned("Failed Wrong Version", this->failed_wrong_ver);
      }
    }
  }

  //---------------------------------------------------------------------------
  std::ostream& operator<<(std::ostream &out, const worker_stats_t &s)
  {
    JSONFormatter formatter(false);
    s.dump(&formatter);
    std::stringstream sstream;
    formatter.flush(sstream);
    out << sstream.str();
    return out;
  }

  //---------------------------------------------------------------------------
  // 将一次工作分片扫描的结果按第一版顺序保存。
  void encode(const worker_stats_t& w, ceph::bufferlist& bl)
  {
    ENCODE_START(1, 1, bl);
    // 输入规模后依次记录中间存储输出量和失败次数。
    encode(w.ingress_obj, bl);
    encode(w.ingress_obj_bytes, bl);
    encode(w.egress_records, bl);
    encode(w.egress_blocks, bl);
    encode(w.egress_slabs, bl);
    encode(w.write_slab_failure, bl);
    // 等待次数在前，累计微秒数在后。
    encode(w.bidx_throttle_sleep_events, bl);
    encode(w.bidx_throttle_sleep_time_usec, bl);

    // 保留普通、分段及其中小分段对象的计数。
    encode(w.single_part_objs, bl);
    encode(w.multipart_objs, bl);
    encode(w.small_multipart_obj, bl);

    // 两组存储类别各按对象数、字节数顺序写出。
    encode(w.default_storage_class_objs, bl);
    encode(w.default_storage_class_objs_bytes, bl);
    encode(w.non_default_storage_class_objs, bl);
    encode(w.non_default_storage_class_objs_bytes, bl);

    // 先写 ETag 错误，再写各类跳过原因。
    encode(w.ingress_corrupted_etag, bl);
    // 小对象先写数量再写字节，与结构体声明顺序不同。
    encode(w.ingress_skip_too_small, bl);
    encode(w.ingress_skip_too_small_bytes, bl);
    encode(w.ingress_skip_filtered_bucket, bl);
    encode(w.ingress_skip_filtered_storage_class, bl);
    encode(w.ingress_skip_no_truncate_support, bl);
    encode(w.ingress_skip_no_truncate_support_bytes, bl);

    // 先保存记录峰值与总长度，再保存两种格式错误。
    encode(w.max_bidx_record_length, bl);
    encode(w.total_bidx_record_length, bl);
    encode(w.failed_rec_overflow, bl);
    encode(w.failed_wrong_ver, bl);

    // 分片耗时单独编码，即使汇总运算不累加它。
    encode(w.duration, bl);
    ENCODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 按线上的字段次序恢复工作分片结果。
  void decode(worker_stats_t& w, ceph::bufferlist::const_iterator& bl)
  {
    DECODE_START(1, bl);
    // 先还原扫描规模和中间存储输出，再读取限速等待。
    decode(w.ingress_obj, bl);
    decode(w.ingress_obj_bytes, bl);
    decode(w.egress_records, bl);
    decode(w.egress_blocks, bl);
    decode(w.egress_slabs, bl);
    decode(w.write_slab_failure, bl);
    decode(w.bidx_throttle_sleep_events, bl);
    decode(w.bidx_throttle_sleep_time_usec, bl);
    // 恢复分段分类和各存储类别的规模。
    decode(w.single_part_objs, bl);
    decode(w.multipart_objs, bl);
    decode(w.small_multipart_obj, bl);
    decode(w.default_storage_class_objs, bl);
    decode(w.default_storage_class_objs_bytes, bl);
    decode(w.non_default_storage_class_objs, bl);
    decode(w.non_default_storage_class_objs_bytes, bl);
    // 过滤原因中的小对象数量必须先于字节数读取。
    decode(w.ingress_corrupted_etag, bl);
    decode(w.ingress_skip_too_small, bl);
    decode(w.ingress_skip_too_small_bytes, bl);
    decode(w.ingress_skip_filtered_bucket, bl);
    decode(w.ingress_skip_filtered_storage_class, bl);
    decode(w.ingress_skip_no_truncate_support, bl);
    decode(w.ingress_skip_no_truncate_support_bytes, bl);

    // 峰值和总长在读入时直接覆盖，合并时才分别取最大值和求和。
    decode(w.max_bidx_record_length, bl);
    decode(w.total_bidx_record_length, bl);
    decode(w.failed_rec_overflow, bl);
    decode(w.failed_wrong_ver, bl);

    // 末项恢复本分片耗时。
    decode(w.duration, bl);
    DECODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 汇总摘要分片处理结果，耗时由外层单独管理。
  md5_stats_t& md5_stats_t::operator+=(const md5_stats_t& other)
  {
    // 嵌套的候选统计按自身规则合并。
    this->big_objs_stat                 += other.big_objs_stat;
    // 分开累计中间批次以及重新打开桶、对象和属性的失败。
    this->ingress_slabs                 += other.ingress_slabs;
    this->ingress_failed_load_bucket    += other.ingress_failed_load_bucket;
    this->ingress_failed_get_object     += other.ingress_failed_get_object;
    this->ingress_failed_get_obj_attrs  += other.ingress_failed_get_obj_attrs;
    this->ingress_corrupted_etag        += other.ingress_corrupted_etag;
    this->ingress_corrupted_obj_attrs   += other.ingress_corrupted_obj_attrs;
    // 区分被排除的加密对象和可继续处理的压缩对象。
    this->ingress_skip_encrypted        += other.ingress_skip_encrypted;
    this->ingress_skip_encrypted_bytes  += other.ingress_skip_encrypted_bytes;
    this->ingress_compressed            += other.ingress_compressed;
    this->ingress_compressed_bytes      += other.ingress_compressed_bytes;
    this->ingress_skip_compressed       += other.ingress_skip_compressed;
    this->ingress_skip_compressed_bytes += other.ingress_skip_compressed_bytes;
    // 单独记录两轮之间变化及不支持的布局。
    this->ingress_skip_changed_objs     += other.ingress_skip_changed_objs;
    this->ingress_skip_explicit_objs    += other.ingress_skip_explicit_objs;
    this->ingress_skip_alibaba          += other.ingress_skip_alibaba;
    this->shared_manifest_dedup_bytes   += other.shared_manifest_dedup_bytes;

    // 已共享、已清除和单例候选各自有不同跳过原因。
    this->skipped_shared_manifest += other.skipped_shared_manifest;
    this->skipped_purged_small    += other.skipped_purged_small;
    this->skipped_singleton       += other.skipped_singleton;
    this->skipped_singleton_bytes += other.skipped_singleton_bytes;
    // 达到引用上限和来源自身都不能再作为普通目标处理。
    this->skipped_too_many_copies += other.skipped_too_many_copies;
    this->skipped_source_record   += other.skipped_source_record;
    this->duplicate_records       += other.duplicate_records;
    // 内容不一致与中间记录读取失败分开计数。
    this->size_mismatch           += other.size_mismatch;
    this->hash_mismatch           += other.hash_mismatch;
    this->failed_src_load         += other.failed_src_load;
    this->failed_rec_load         += other.failed_rec_load;
    this->failed_block_load       += other.failed_block_load;
    this->failed_rec_overflow     += other.failed_rec_overflow;
    this->failed_wrong_ver        += other.failed_wrong_ver;

    // 合并存储类别、摘要有效性和清表后仍残留的异常。
    this->different_storage_class       += other.different_storage_class;
    this->invalid_hash_no_split_head    += other.invalid_hash_no_split_head;
    this->invalid_storage_class_mapping += other.invalid_storage_class_mapping;
    this->singleton_after_purge         += other.singleton_after_purge;
    this->shared_manifest_after_purge   += other.shared_manifest_after_purge;
    // 拆头限制与中间块结构错误均保留各自计数。
    this->split_head_no_tail_placement  += other.split_head_no_tail_placement;
    this->split_head_skip_no_truncate   += other.split_head_skip_no_truncate;
    this->illegal_rec_id                += other.illegal_rec_id;
    this->missing_last_block_marker     += other.missing_last_block_marker;

    // 区分复用已有强摘要、摘要不可用及新写属性。
    this->valid_hash_attrs        += other.valid_hash_attrs;
    this->invalid_hash_attrs      += other.invalid_hash_attrs;
    this->set_hash_attrs          += other.set_hash_attrs;
    this->skip_hash_cmp           += other.skip_hash_cmp;
    // 累加布局异常、尾部回滚及拆头结果。
    this->manifest_raw_obj        += other.manifest_raw_obj;
    this->manifest_no_tail_placement += other.manifest_no_tail_placement;
    this->rollback_tail_obj       += other.rollback_tail_obj;
    this->failed_split_head_creat += other.failed_split_head_creat;
    this->skip_shared_tail_objs   += other.skip_shared_tail_objs;
    this->split_head_src          += other.split_head_src;
    this->split_head_tgt          += other.split_head_tgt;
    this->split_head_dedup_bytes  += other.split_head_dedup_bytes;

    // 目标压缩属性变化与两侧都压缩的成功数分别统计。
    this->set_compression_on_tgt     += other.set_compression_on_tgt;
    this->clear_compression_on_tgt   += other.clear_compression_on_tgt;
    this->deduped_compressed_objects += other.deduped_compressed_objects;

    // 来源状态变更、加载量、处理量和成功收益按各自阶段累计。
    this->set_shared_manifest_src += other.set_shared_manifest_src;
    this->loaded_objects          += other.loaded_objects;
    this->processed_objects       += other.processed_objects;
    this->deduped_objects         += other.deduped_objects;
    this->deduped_objects_bytes   += other.deduped_objects_bytes;

    // 保留实际失败数和元数据限速等待成本。
    this->failed_dedup                += other.failed_dedup;
    this->md_throttle_sleep_events    += other.md_throttle_sleep_events;
    this->md_throttle_sleep_time_usec += other.md_throttle_sleep_time_usec;
    // 建表失败与回读外置属性失败分开汇总。
    this->failed_table_load           += other.failed_table_load;
    this->failed_map_overflow         += other.failed_map_overflow;
    this->remote_attrs_records        += other.remote_attrs_records;
    this->failed_remote_attrs_fetch   += other.failed_remote_attrs_fetch;

    // 同时累加长度和样本数，便于按记录计算总体均值。
    this->total_attrs_record_length   += other.total_attrs_record_length;
    this->attrs_record_count          += other.attrs_record_count;
    // when aggregating stats from multiple shards we need to preserve the max logic
    // 最大属性记录长度只保留各分片峰值中的最大者。
    if (other.max_attrs_record_length > this->max_attrs_record_length) {
      this->max_attrs_record_length = other.max_attrs_record_length;
    }
    // 最后并入中间批次写失败数。
    this->write_slab_failure          += other.write_slab_failure;

    return *this;
  }

  //---------------------------------------------------------------------------
  std::ostream& operator<<(std::ostream &out, const md5_stats_t &s)
  {
    JSONFormatter formatter(false);
    s.dump(&formatter);
    std::stringstream sstream;
    formatter.flush(sstream);
    out << sstream.str();
    return out;
  }

  //---------------------------------------------------------------------------
  void md5_stats_t::dump(Formatter *f) const
  {
    // main section
    {
      Formatter::ObjectSection main(*f, "main");

      f->dump_unsigned("Total processed objects", this->processed_objects);
      f->dump_unsigned("Loaded objects", this->loaded_objects);
      if (this->attrs_record_count) {
        f->dump_unsigned("Max Attrs Record Length", this->max_attrs_record_length);
        f->dump_unsigned("Avg Attrs Record Length",
                         this->total_attrs_record_length / this->attrs_record_count);
      }
      f->dump_unsigned("Ingress Slabs", this->ingress_slabs);
      f->dump_unsigned("Set Shared-Manifest SRC", this->set_shared_manifest_src);
      f->dump_unsigned("Deduped Obj (this cycle)", this->deduped_objects);
      f->dump_unsigned("Deduped Bytes(this cycle)", this->deduped_objects_bytes);
      f->dump_unsigned("Already Deduped bytes (prev cycles)",
                       this->shared_manifest_dedup_bytes);

      const dedup_stats_t &ds = this->big_objs_stat;
      f->dump_unsigned("Singleton Obj", ds.singleton_count);
      f->dump_unsigned("Unique Obj", ds.unique_count);
      f->dump_unsigned("Duplicate Obj", ds.duplicate_count);
      f->dump_unsigned("Dedup Bytes Estimate", ds.dedup_bytes_estimate);
    }

    {
      Formatter::ObjectSection notify(*f, "notify");
      if (this->md_throttle_sleep_events) {
        f->dump_unsigned("Metadata Throttle Sleep Events", this->md_throttle_sleep_events);
        f->dump_unsigned("Metadata Throttle Sleep Time (sec)",
                         this->md_throttle_sleep_time_usec/MICROSECONDS_PER_SECOND);
      }

      if (this->failed_table_load) {
        f->dump_unsigned("Failed Table Load", this->failed_table_load);
      }
      if (this->failed_map_overflow) {
        f->dump_unsigned("Failed Remap Overflow", this->failed_map_overflow);
      }
      if (this->remote_attrs_records) {
        f->dump_unsigned("Remote Attrs Records", this->remote_attrs_records);
      }
      if (this->write_slab_failure) {
        f->dump_unsigned("Write SLAB failures", this->write_slab_failure);
      }

      f->dump_unsigned("Valid HASH attrs", this->valid_hash_attrs);
      f->dump_unsigned("Invalid HASH attrs", this->invalid_hash_attrs);

      if (this->set_hash_attrs) {
        f->dump_unsigned("Set HASH", this->set_hash_attrs);
      }

      if (this->skip_shared_tail_objs) {
        f->dump_unsigned("Skip Shared Tail Objs (server-side-copy)", this->skip_shared_tail_objs);
      }
      if (this->skip_hash_cmp) {
        f->dump_unsigned("Can't run HASH compare", this->skip_hash_cmp);
      }
      if (this->manifest_raw_obj) {
        f->dump_unsigned("Manifest has RAW OBJ", this->manifest_raw_obj);
      }
      if (this->manifest_no_tail_placement) {
        f->dump_unsigned("Manifest has no tail placement", this->manifest_no_tail_placement);
      }
      if (this->rollback_tail_obj) {
        f->dump_unsigned("Rollback tail obj", this->rollback_tail_obj);
      }
      if (this->split_head_src) {
        f->dump_unsigned("Split-Head Src OBJ", this->split_head_src);
      }
      if (this->split_head_tgt) {
        f->dump_unsigned("Split-Head Tgt OBJ", this->split_head_tgt);
      }
      if (this->split_head_dedup_bytes) {
        f->dump_unsigned("Split-Head Dedup-Bytes", this->split_head_dedup_bytes);
      }
      if (this->ingress_compressed) {
        f->dump_unsigned("Compressed objs", this->ingress_compressed);
        f->dump_unsigned("Compressed Bytes", this->ingress_compressed_bytes);
      }
      if (this->set_compression_on_tgt) {
        f->dump_unsigned("Set Compression on TGT", this->set_compression_on_tgt);
      }
      if (this->clear_compression_on_tgt) {
        f->dump_unsigned("Clear Compression on TGT", this->clear_compression_on_tgt);
      }
      if (this->deduped_compressed_objects) {
        f->dump_unsigned("Deduped Compressed objs", this->deduped_compressed_objects);
      }
    }

    {
      Formatter::ObjectSection skipped(*f, "skipped");
      f->dump_unsigned("Skipped shared_manifest", this->skipped_shared_manifest);
      f->dump_unsigned("Skipped purged small objs", this->skipped_purged_small);
      f->dump_unsigned("Skipped singleton objs", this->skipped_singleton);
      if (this->skipped_singleton) {
        f->dump_unsigned("Skipped singleton Bytes", this->skipped_singleton_bytes);
      }
      if (this->skipped_too_many_copies) {
        f->dump_unsigned("Skipped Too Many Copies", this->skipped_too_many_copies);
      }
      f->dump_unsigned("Skipped source record", this->skipped_source_record);

      if (this->ingress_skip_encrypted) {
        f->dump_unsigned("Skipped Encrypted objs", this->ingress_skip_encrypted);
        f->dump_unsigned("Skipped Encrypted Bytes",this->ingress_skip_encrypted_bytes);
      }
      if (this->ingress_skip_compressed) {
        f->dump_unsigned("Skipped Compressed objs", this->ingress_skip_compressed);
        f->dump_unsigned("Skipped Compressed Bytes", this->ingress_skip_compressed_bytes);
      }
      if (this->ingress_skip_changed_objs) {
        f->dump_unsigned("Skipped Changed Object", this->ingress_skip_changed_objs);
      }
      if (this->ingress_skip_explicit_objs) {
        f->dump_unsigned("Skipped Explicit Objs", this->ingress_skip_explicit_objs);
      }
      if (this->ingress_skip_alibaba) {
        f->dump_unsigned("Skipped Alibaba Cloud OSS", this->ingress_skip_alibaba);
      }
    }

    {
      Formatter::ObjectSection sys_failures(*f, "system failures");
      if (this->ingress_failed_load_bucket) {
        f->dump_unsigned("Failed load_bucket()", this->ingress_failed_load_bucket);
      }
      if (this->ingress_failed_get_object) {
        f->dump_unsigned("Failed get_object()", this->ingress_failed_get_object);
      }
      if (this->ingress_failed_get_obj_attrs) {
        f->dump_unsigned("Failed get_obj_attrs", this->ingress_failed_get_obj_attrs);
      }
      if (this->ingress_corrupted_etag) {
        f->dump_unsigned("Corrupted ETAG", this->ingress_corrupted_etag);
      }
      if (this->ingress_corrupted_obj_attrs) {
        f->dump_unsigned("Corrupted obj attributes", this->ingress_corrupted_obj_attrs);
      }
      if (this->failed_src_load) {
        f->dump_unsigned("Failed SRC-Load ", this->failed_src_load);
      }
      if (this->failed_rec_load) {
        f->dump_unsigned("Failed Record-Load ", this->failed_rec_load);
      }
      if (this->failed_block_load) {
        f->dump_unsigned("Failed Block-Load ", this->failed_block_load);
      }
      if (this->failed_rec_overflow) {
        f->dump_unsigned("Failed Record Overflow", this->failed_rec_overflow);
      }
      if (this->failed_wrong_ver) {
        f->dump_unsigned("Failed Wrong Version", this->failed_wrong_ver);
      }
      if (this->failed_remote_attrs_fetch) {
        f->dump_unsigned("Failed Remote Attrs Fetch", this->failed_remote_attrs_fetch);
      }

      if (this->illegal_rec_id) {
        f->dump_unsigned("Failed illegal_rec_id", this->illegal_rec_id );
      }
      if (this->missing_last_block_marker) {
        f->dump_unsigned("Failed missing_last_block_marker in rec",
                         this->missing_last_block_marker);
      }

      if (this->failed_split_head_creat) {
        f->dump_unsigned("Failed Split-Head Create (EEXIST)", this->failed_split_head_creat);
      }
      if (this->failed_dedup) {
        f->dump_unsigned("Failed Dedup", this->failed_dedup);
      }
    }

    {
      Formatter::ObjectSection logical_failures(*f, "logical failures");
      if (this->hash_mismatch) {
        f->dump_unsigned("HASH mismatch", this->hash_mismatch);
      }
      if (this->duplicate_records) {
        f->dump_unsigned("Duplicate SRC/TGT", this->duplicate_records);
      }
      if (this->size_mismatch) {
        f->dump_unsigned("Size mismatch SRC/TGT", this->size_mismatch);
      }
      if (this->different_storage_class) {
        f->dump_unsigned("different_storage_class",
                         this->different_storage_class);
      }
      if (this->invalid_hash_no_split_head) {
        f->dump_unsigned("Failed rec has invalid hash w/o split-head ",
                         this->invalid_hash_no_split_head);
      }
      if (this->invalid_storage_class_mapping) {
        f->dump_unsigned("Failed, invalid_storage_class_mapping",
                         this->invalid_storage_class_mapping);
      }
      if (this->singleton_after_purge) {
        f->dump_unsigned("Failed, has singleton after purge",
                         this->singleton_after_purge);
      }
      if (this->shared_manifest_after_purge) {
        f->dump_unsigned("Failed, has shared manifest after purge",
                         this->shared_manifest_after_purge);
      }
      if (this->split_head_no_tail_placement) {
        f->dump_unsigned("No Tail Placement during Split-Head processing",
                         this->split_head_no_tail_placement);
      }
      if (this->split_head_skip_no_truncate) {
        f->dump_unsigned("Split-Head skipped: EC no truncate support",
                         this->split_head_skip_no_truncate);
      }
    }
  }

  //---------------------------------------------------------------------------
  // 将摘要分片各阶段结果打包为第一版快照。
  void encode(const md5_stats_t& m, ceph::bufferlist& bl)
  {
    ENCODE_START(1, 1, bl);

    // 先写具有独立版本头的候选估算，再写实际处理计数。
    encode(m.big_objs_stat, bl);
    encode(m.ingress_slabs, bl);
    encode(m.ingress_failed_load_bucket, bl);
    encode(m.ingress_failed_get_object, bl);
    encode(m.ingress_failed_get_obj_attrs, bl);
    encode(m.ingress_corrupted_etag, bl);
    encode(m.ingress_corrupted_obj_attrs, bl);
    // 加密和压缩相关项按数量、字节数成对保存。
    encode(m.ingress_skip_encrypted, bl);
    encode(m.ingress_skip_encrypted_bytes, bl);
    encode(m.ingress_compressed, bl);
    encode(m.ingress_compressed_bytes, bl);
    encode(m.ingress_skip_compressed, bl);
    encode(m.ingress_skip_compressed_bytes, bl);
    // 记录复查时的变更、布局限制和已共享字节估值。
    encode(m.ingress_skip_changed_objs, bl);
    encode(m.ingress_skip_explicit_objs, bl);
    encode(m.ingress_skip_alibaba, bl);
    encode(m.shared_manifest_dedup_bytes, bl);

    // 保留各类跳过原因，区分单例与已有共享来源。
    encode(m.skipped_shared_manifest, bl);
    encode(m.skipped_purged_small, bl);
    encode(m.skipped_singleton, bl);
    encode(m.skipped_singleton_bytes, bl);
    encode(m.skipped_too_many_copies, bl);
    encode(m.skipped_source_record, bl);
    encode(m.duplicate_records, bl);
    // 分开编码内容不一致和中间存储错误。
    encode(m.size_mismatch, bl);
    encode(m.hash_mismatch, bl);
    encode(m.failed_src_load, bl);
    encode(m.failed_rec_load, bl);
    encode(m.failed_block_load, bl);
    encode(m.failed_rec_overflow, bl);
    encode(m.failed_wrong_ver, bl);

    // 依次记录类别映射、清表后状态和拆头限制。
    encode(m.different_storage_class, bl);
    encode(m.invalid_hash_no_split_head, bl);
    encode(m.invalid_storage_class_mapping, bl);
    encode(m.singleton_after_purge, bl);
    encode(m.shared_manifest_after_purge, bl);
    encode(m.split_head_no_tail_placement, bl);
    encode(m.split_head_skip_no_truncate, bl);
    encode(m.illegal_rec_id, bl);
    encode(m.missing_last_block_marker, bl);

    // 保存强摘要属性的复用与更新情况。
    encode(m.valid_hash_attrs, bl);
    encode(m.invalid_hash_attrs, bl);
    encode(m.set_hash_attrs, bl);
    // 此处先写跳过摘要比较，已共享尾对象计数在拆头失败之后。
    encode(m.skip_hash_cmp, bl);
    encode(m.manifest_raw_obj, bl);
    encode(m.manifest_no_tail_placement, bl);
    encode(m.rollback_tail_obj, bl);
    encode(m.failed_split_head_creat, bl);
    encode(m.skip_shared_tail_objs, bl);
    // 来源和目标的拆头次数之后记录相应字节收益。
    encode(m.split_head_src, bl);
    encode(m.split_head_tgt, bl);
    encode(m.split_head_dedup_bytes, bl);
    // 接着记录压缩属性调整及来源共享标记。
    encode(m.set_compression_on_tgt, bl);
    encode(m.clear_compression_on_tgt, bl);
    encode(m.deduped_compressed_objects, bl);
    encode(m.set_shared_manifest_src, bl);

    // 加载、处理、成功、收益和失败对应不同处理阶段。
    encode(m.loaded_objects, bl);
    encode(m.processed_objects, bl);
    encode(m.deduped_objects, bl);
    encode(m.deduped_objects_bytes, bl);
    encode(m.failed_dedup, bl);
    // 将限速成本、建表和外置属性读取结果放在一起。
    encode(m.md_throttle_sleep_events, bl);
    encode(m.md_throttle_sleep_time_usec, bl);
    encode(m.failed_table_load, bl);
    encode(m.failed_map_overflow, bl);
    encode(m.remote_attrs_records, bl);
    encode(m.failed_remote_attrs_fetch, bl);
    // 属性记录长度按最大值、总和、样本数排列。
    encode(m.max_attrs_record_length, bl);
    encode(m.total_attrs_record_length, bl);
    encode(m.attrs_record_count, bl);
    encode(m.write_slab_failure, bl);

    // 以本分片耗时结束快照。
    encode(m.duration, bl);
    ENCODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 依照第一版编码次序恢复摘要分片统计。
  void decode(md5_stats_t& m, ceph::bufferlist::const_iterator& bl)
  {
    DECODE_START(1, bl);
    // 先消费嵌套估算记录，后续才是分片计数。
    decode(m.big_objs_stat, bl);
    decode(m.ingress_slabs, bl);
    decode(m.ingress_failed_load_bucket, bl);
    decode(m.ingress_failed_get_object, bl);
    decode(m.ingress_failed_get_obj_attrs, bl);
    decode(m.ingress_corrupted_etag, bl);
    decode(m.ingress_corrupted_obj_attrs, bl);
    // 按数量和字节对恢复加密及压缩筛选结果。
    decode(m.ingress_skip_encrypted, bl);
    decode(m.ingress_skip_encrypted_bytes, bl);
    decode(m.ingress_compressed, bl);
    decode(m.ingress_compressed_bytes, bl);
    decode(m.ingress_skip_compressed, bl);
    decode(m.ingress_skip_compressed_bytes, bl);
    // 恢复对象变化、清单限制与既有共享收益。
    decode(m.ingress_skip_changed_objs, bl);
    decode(m.ingress_skip_explicit_objs, bl);
    decode(m.ingress_skip_alibaba, bl);
    decode(m.shared_manifest_dedup_bytes, bl);

    // 依序读取未进入实际共享操作的各类原因。
    decode(m.skipped_shared_manifest, bl);
    decode(m.skipped_purged_small, bl);
    decode(m.skipped_singleton, bl);
    decode(m.skipped_singleton_bytes, bl);
    decode(m.skipped_too_many_copies, bl);
    decode(m.skipped_source_record, bl);
    decode(m.duplicate_records, bl);
    // 区分候选不匹配、加载失败和记录格式错误。
    decode(m.size_mismatch, bl);
    decode(m.hash_mismatch, bl);
    decode(m.failed_src_load, bl);
    decode(m.failed_rec_load, bl);
    decode(m.failed_block_load, bl);
    decode(m.failed_rec_overflow, bl);
    decode(m.failed_wrong_ver, bl);

    // 读取类别映射及清表后检查结果。
    decode(m.different_storage_class, bl);
    decode(m.invalid_hash_no_split_head, bl);
    decode(m.invalid_storage_class_mapping, bl);
    decode(m.singleton_after_purge, bl);
    decode(m.shared_manifest_after_purge, bl);
    // 拆头限制之后紧跟块内编号和结束标记异常。
    decode(m.split_head_no_tail_placement, bl);
    decode(m.split_head_skip_no_truncate, bl);
    decode(m.illegal_rec_id, bl);
    decode(m.missing_last_block_marker, bl);

    // 恢复强摘要属性计数及跳过比较次数。
    decode(m.valid_hash_attrs, bl);
    decode(m.invalid_hash_attrs, bl);
    decode(m.set_hash_attrs, bl);
    decode(m.skip_hash_cmp, bl);
    decode(m.manifest_raw_obj, bl);
    decode(m.manifest_no_tail_placement, bl);
    decode(m.rollback_tail_obj, bl);
    decode(m.failed_split_head_creat, bl);
    // 已共享尾对象计数按协议位于拆头创建失败之后。
    decode(m.skip_shared_tail_objs, bl);
    decode(m.split_head_src, bl);
    decode(m.split_head_tgt, bl);
    decode(m.split_head_dedup_bytes, bl);
    // 目标压缩变化与来源共享标记在成功总量之前。
    decode(m.set_compression_on_tgt, bl);
    decode(m.clear_compression_on_tgt, bl);
    decode(m.deduped_compressed_objects, bl);
    decode(m.set_shared_manifest_src, bl);

    // 分别恢复加载、处理、成功目标数和字节收益。
    decode(m.loaded_objects, bl);
    decode(m.processed_objects, bl);
    decode(m.deduped_objects, bl);
    decode(m.deduped_objects_bytes, bl);
    decode(m.failed_dedup, bl);
    // 接着读取限速、建表和属性回读的统计。
    decode(m.md_throttle_sleep_events, bl);
    decode(m.md_throttle_sleep_time_usec, bl);
    decode(m.failed_table_load, bl);
    decode(m.failed_map_overflow, bl);
    decode(m.remote_attrs_records, bl);
    decode(m.failed_remote_attrs_fetch, bl);
    // 长度峰值、总量与样本数共同恢复记录大小分布的摘要。
    decode(m.max_attrs_record_length, bl);
    decode(m.total_attrs_record_length, bl);
    decode(m.attrs_record_count, bl);
    decode(m.write_slab_failure, bl);

    // 最后读取耗时并结束本条版本化记录。
    decode(m.duration, bl);
    DECODE_FINISH(bl);
  }
} //namespace rgw::dedup
