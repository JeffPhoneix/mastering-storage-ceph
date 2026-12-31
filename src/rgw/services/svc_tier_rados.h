// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */


#pragma once

#include <iomanip>

#include "rgw_multipart_meta_filter.h"
#include "driver/rados/rgw_service.h"

// 在原始对象键、分段上传元数据名和各分段名之间转换。
class RGWMPObj {
  // 保留未附加上传标识的键，写桶索引时可用它确定分片。
  std::string oid;
  // 缓存各分段共用的前缀，末尾尚未拼接分段号。
  std::string prefix;
  // 完整的元数据对象名由原键、上传标识和固定后缀组成。
  std::string meta;
  // 标识同一对象键下的一次上传，独立于自定义分段前缀。
  std::string upload_id;
public:
  // 允许先构造空对象，再从索引中的元数据名恢复上传信息。
  RGWMPObj() {}
  // 已知键和上传标识时默认用上传标识区分分段。
  RGWMPObj(const std::string& _oid, const std::string& _upload_id) {
    init(_oid, _upload_id, _upload_id);
  }
  // 可选值决定首个参数表示原键还是已拼好的元数据名。
  RGWMPObj(const std::string& _oid, std::optional<std::string> _upload_id) {
    // 只检查是否提供了值，显式传入空字符串仍走原键路径。
    if (_upload_id) {
      init(_oid, *_upload_id, *_upload_id);
    } else {
      // 未提供上传标识时尝试反解，构造函数不向外返回解析状态。
      from_meta(_oid);
    }
  }
  // 复用对象时沿用上传标识作为分段名的唯一区分串。
  void init(const std::string& _oid, const std::string& _upload_id) {
    init(_oid, _upload_id, _upload_id);
  }
  // 允许分段使用单独的区分串，同时保持元数据名可由上传标识定位。
  void init(const std::string& _oid, const std::string& _upload_id, const std::string& part_unique_str) {
    // 空键表示清空状态，不能继续生成只有后缀的名字。
    if (_oid.empty()) {
      // 连同上一次上传派生出的两个名字一起丢弃。
      clear();
      return;
    }
    // 先保留原键和上传标识，便于调用方单独取回。
    oid = _oid;
    upload_id = _upload_id;
    // 两类对象名都从原键和点号开始。
    prefix = oid + ".";
    // 在附加分段区分串之前固定元数据名。
    meta = prefix + upload_id + MP_META_SUFFIX;
    // 此后前缀只供生成分段名使用。
    prefix.append(part_unique_str);
  }
  // 返回缓存的元数据名，后续初始化会改写它。
  const std::string& get_meta() const { return meta; }
  // 按十进制分段号构造名字，不在此处校验上传协议的编号范围。
  std::string get_part(int num) const {
    char buf[16];
    // 把分隔符与编号一起格式化，编号不补前导零。
    snprintf(buf, 16, ".%d", num);
    // 在副本上追加编号，下一段仍从相同前缀开始。
    std::string s = prefix;
    s.append(buf);
    return s;
  }
  // 文本形式的分段标识按原样保留，包括前导零。
  std::string get_part(const std::string& part) const {
    std::string s = prefix;
    // 调用方只需提供分段标识，分隔符在这里补齐。
    s.append(".");
    s.append(part);
    return s;
  }
  // 取回用于定位元数据的上传标识。
  const std::string& get_upload_id() const {
    return upload_id;
  }
  // 取回原键，避免把上传标识也算入桶索引哈希。
  const std::string& get_key() const {
    return oid;
  }
  // 按末尾的分隔符反解字段，不校验最后一段是否确为 meta。
  bool from_meta(const std::string& meta) {
    int end_pos = meta.rfind('.'); // search for ".meta"
    // 找不到末尾分隔符时直接失败，已有成员保持原值。
    if (end_pos < 0)
      return false;
    // 从右侧再找上传标识的起点，保留对象键内部的点号。
    int mid_pos = meta.rfind('.', end_pos - 1); // <key>.<upload_id>
    // 无法定位第二处分隔符时仍未修改成员。
    if (mid_pos < 0)
      return false;
    // 左侧整体作为键，两个分隔符之间作为上传标识。
    oid = meta.substr(0, mid_pos);
    upload_id = meta.substr(mid_pos + 1, end_pos - mid_pos - 1);
    // 只能从名字恢复默认分段前缀，自定义区分串未写入元数据名。
    init(oid, upload_id, upload_id);
    // 成功只表示走完拆分流程，空键仍会触发初始化中的清空分支。
    return true;
  }
  // 同步重置原始字段和派生名字，避免复用时混用两次上传的信息。
  void clear() {
    oid = "";
    prefix = "";
    meta = "";
    upload_id = "";
  }
  friend std::ostream& operator<<(std::ostream& out, const RGWMPObj& obj) {
    return out << "RGWMPObj:{ prefix=" << std::quoted(obj.prefix) <<
      ", meta=" << std::quoted(obj.meta) << " }";
  }
}; // class RGWMPObj

// 提供 RADOS 原始对象名到网关逻辑对象的转换入口。
class RGWSI_Tier_RADOS : public RGWServiceInstance
{
  // 保存外部站点服务指针，静态解码路径无需访问它。
  RGWSI_Zone *zone_svc{nullptr};

public:
  // 构造阶段仅接入服务上下文。
  RGWSI_Tier_RADOS(CephContext *cct): RGWServiceInstance(cct) {}

  // 记录站点依赖，所有权仍由服务集合持有。
  void init(RGWSI_Zone *_zone_svc) {
    zone_svc = _zone_svc;
  }

  // 调用方给定所属桶，只从原始对象名恢复逻辑键。
  static inline bool raw_obj_to_obj(const rgw_bucket& bucket, const rgw_raw_obj& raw_obj, rgw_obj *obj) {
    // 从桶标记长度处开始寻找下划线，跳过标记内部的下划线但不核对前缀内容。
    ssize_t pos = raw_obj.oid.find('_', bucket.marker.length());
    // 缺少分隔符时尚未触碰输出对象。
    if (pos < 0) {
      return false;
    }

    // 解码剩余名字中的命名空间、版本和转义，失败时键的部分字段可能已清空。
    if (!rgw_obj_key::parse_raw_oid(raw_obj.oid.substr(pos + 1), &obj->key)) {
      return false;
    }
    // 仅在键解析成功后才把调用方提供的桶写入结果。
    obj->bucket = bucket;

    return true;
  }
};

