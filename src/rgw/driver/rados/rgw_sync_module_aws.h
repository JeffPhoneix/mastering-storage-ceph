// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_sync_module.h"

struct rgw_bucket_entry_owner;

// 单片记录同时保存源端读取范围和目标端完成清单所需的标签。
struct rgw_sync_aws_multipart_part_info {
  // 新上传从一开始编号，零是尚未分配的初值。
  int part_num{0};
  // 以字节表示相对源对象开头的偏移。
  uint64_t ofs{0};
  // 本片实际字节数，末片可能小于配置片长。
  uint64_t size{0};
  // 目标端上传该片返回的标签，完成请求必须按片号携带。
  std::string etag;

  // 将片号、读取范围和远端标签写入同一版本框架。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(part_num, bl);
    encode(ofs, bl);
    encode(size, bl);
    encode(etag, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复每片的范围和标签，供续传及最终合并使用。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(part_num, bl);
    decode(ofs, bl);
    decode(size, bl);
    decode(etag, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_sync_aws_multipart_part_info)

// 记录本次复制对应的源对象属性，供条件读取和恢复比较使用。
struct rgw_sync_aws_src_obj_properties {
  // 源修改时间既参与恢复检查，也作为读取时间条件。
  ceph::real_time mtime;
  // 源标签用于识别对象变化，区别于目标端的分片标签。
  std::string etag;
  // 来源站点短标识，零值不会生成对应条件头。
  uint32_t zone_short_id{0};
  // 源端归置组版本与站点标识一起传给读取请求。
  uint64_t pg_ver{0};
  // 事件携带的版本代次，缺省时云模块传零。
  uint64_t versioned_epoch{0};

  // 将源属性随上传状态持久化，保留后续读取所需的条件。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(mtime, bl);
    encode(etag, bl);
    encode(zone_short_id, bl);
    encode(pg_ver, bl);
    encode(versioned_epoch, bl);
    ENCODE_FINISH(bl);
  }

  // 按写入次序恢复时间、标签和版本信息。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(mtime, bl);
    decode(etag, bl);
    decode(zone_short_id, bl);
    decode(pg_ver, bl);
    decode(versioned_epoch, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_sync_aws_src_obj_properties)

// 日志池中的单对象上传状态，独立于数据日志的分片游标。
struct rgw_sync_aws_multipart_upload_info {
  // 目标端创建的上传标识，上传、合并和中止都靠它定位会话。
  std::string upload_id;
  // 源对象总字节数，新建路径在初始化请求返回后赋值。
  uint64_t obj_size;
  // 保存首次上传时的源属性，恢复时只比较其中的时间和标签以及对象大小。
  rgw_sync_aws_src_obj_properties src_properties;
  // 规划片长以字节计，用三十二位无符号数保存。
  uint32_t part_size{0};
  // 总片数按对象大小除以片长向上取整。
  uint32_t num_parts{0};

  // 保存状态时仍为本轮片号，循环尾才会递增。
  int cur_part{0};
  // 当前字节偏移在发片前按规划片长推进，可能越过末片结尾。
  uint64_t cur_ofs{0};

  // 以片号排序，合并时按键依次输出片号和标签。
  std::map<int, rgw_sync_aws_multipart_part_info> parts;

  // 将会话、源快照、游标和分片清单编码成一个状态对象。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(upload_id, bl);
    encode(obj_size, bl);
    encode(src_properties, bl);
    encode(part_size, bl);
    encode(num_parts, bl);
    // 按成员当前值记录两个游标，编码时不额外推进片号。
    encode(cur_part, bl);
    encode(cur_ofs, bl);
    encode(parts, bl);
    ENCODE_FINISH(bl);
  }

  // 读取已保存的上传状态，调用方负责检查源对象是否变化。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(upload_id, bl);
    decode(obj_size, bl);
    decode(src_properties, bl);
    decode(part_size, bl);
    decode(num_parts, bl);
    // 原样恢复片号与偏移，不从已上传片数重新计算。
    decode(cur_part, bl);
    decode(cur_ofs, bl);
    decode(parts, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_sync_aws_multipart_upload_info)

// 注册为云端写入目标的同步工厂。
class RGWAWSSyncModule : public RGWSyncModule {
 public:
  RGWAWSSyncModule() {}
  // 此类型不能充当多站点数据导出源。
  bool supports_data_export() override { return false;}
  // 配置解析成功才交付实例，连接在取得同步实例号后初始化。
  int create_instance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config, RGWSyncModuleInstanceRef *instance) override;
};
