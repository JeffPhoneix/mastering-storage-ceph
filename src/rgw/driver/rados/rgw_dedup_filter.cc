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

#include "rgw_dedup_filter.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/encoding.h"
#include "rgw_rest_s3.h"
#include <cctype>
#include <fstream>
#include <iostream>
#include <string>
#include <algorithm>

#define dout_subsys ceph_subsys_rgw_dedup

namespace rgw::dedup {

  //---------------------------------------------------------------------------
  // 在列出桶索引前按桶名决定是否保留该桶。
  bool dedup_filter_t::allow_bucket(const std::string& bucket_name) const
  {
    switch (bucket_mode) {
    // 未配置桶规则时不限制另一个维度。
    case filter_mode_t::FILTER_NONE:
      return true;
    // 允许名单只放行命中的桶。
    case filter_mode_t::FILTER_ALLOW:
      return bucket_set.contains(bucket_name);
    // 排除名单反转命中结果。
    case filter_mode_t::FILTER_DENY:
      return !bucket_set.contains(bucket_name);
    // 未识别的桶模式也会放行。
    default:
      return true;
    }
  }

  //---------------------------------------------------------------------------
  // 对桶索引条目提供的规范存储类名做精确匹配。
  bool dedup_filter_t::allow_storage_class(const std::string& storage_class) const
  {
    // 未启用该维度时省去逐项查找。
    if (storage_class_mode == filter_mode_t::FILTER_NONE) {
      return true;
    }

    // 名单较短，直接查找区分大小写的完整名称。
    auto it = std::find(sc_vec.begin(), sc_vec.end(), storage_class);
    // 允许模式需要找到匹配项。
    if (storage_class_mode == filter_mode_t::FILTER_ALLOW) {
      return it != sc_vec.end();
    }
    // 其余非零模式按排除名单解释，包括未知模式值。
    else {
      return it == sc_vec.end();
    }
  }

  //---------------------------------------------------------------------------
  // 桶名校验回调当前接受所有非空解析结果，不检查建桶规则。
  static inline int valid_bucket_name(const std::string& name)
  {
    // per Casey instructions - nothing should be filtered here
    return 0;

    // return -(valid_s3_bucket_name(name, true /* relaxed */));
  }

  //---------------------------------------------------------------------------
  // 存储类校验回调不向区域配置查询名称是否存在。
  static int valid_storage_class_name(const std::string& name)
  {
    // per Casey instructions - nothing should be filtered here
    return 0;
  }

  //---------------------------------------------------------------------------
  // Private static helper: read filter file, one name per line.
  // 读取一个维度的名单，只有实际收集到名称时才能启用。
  int dedup_filter_t::read_filter_file(const std::string& path,
                                       std::unordered_set<std::string>& name_set,
                                       int (*validator)(const std::string&),
                                       const DoutPrefixProvider* dpp)
  {
    std::ifstream f(path);
    // 打开失败统一返回文件不存在，不区分权限等底层原因。
    if (!f.is_open()) {
      ldpp_dout(dpp, 1) << __func__ << "::Failed to open filter file: " << path << dendl;
      return -ENOENT;
    }

    std::string line;
    int line_num = 0;
    // 按原文件行号累计，空行和注释行也占一个行号。
    while (std::getline(f, line)) {
      line_num++;

      // Strip comment (everything from '#' onward)
      auto comment_pos = line.find('#');
      // 首个井号之后的内容不参与名称匹配。
      if (comment_pos != std::string::npos) {
        line = line.substr(0, comment_pos);
      }

      // Trim leading and trailing whitespace
      const char* ws = " \t\r\n";
      auto start = line.find_first_not_of(ws);
      // 去掉注释后只剩空白的行不产生名单项。
      if (start == std::string::npos) {
        continue; // blank line after stripping
      }

      // 只裁剪两端，保留名称内部的空白。
      auto end = line.find_last_not_of(ws);
      std::string name = line.substr(start, end - start + 1);
      if (!name.empty()) {
        // 由调用方选择桶名或存储类校验规则。
        int ret = validator(name);
        if (ret == 0) {
          ldpp_dout(dpp, 20) << __func__ << "::" << name << dendl;
          // 集合按名称去重，重复行不会增加匹配项。
          name_set.insert(std::move(name));
        }
        else {
          ldpp_dout(dpp, 1) << __func__ << "::" << path << "::" << line_num
                            << "::invalid name '" << name << "'" << dendl;
          // 遇到非法名称立即终止，已插入的名称不会回滚。
          return -EINVAL;
        }
      }
    }

    // 指定了空名单与未传文件路径不同，前者返回无数据错误。
    if (name_set.empty()) {
      // we should have at least one valid filter
      ldpp_dout(dpp, 1) << __func__ << "::No valid filter in file: " << path << dendl;
      return -ENODATA;
    }

    return 0;
  }

  //---------------------------------------------------------------------------
  // 先检查两组路径冲突，再依次装入桶名和存储类规则。
  dedup_filter_t::dedup_filter_t(const std::string& allow_bucket_file,
                                 const std::string& deny_bucket_file,
                                 const std::string& allow_sc_file,
                                 const std::string& deny_sc_file,
                                 const DoutPrefixProvider* dpp)
  {
    // Validate mutual exclusivity
    // 同时指定桶允许和排除名单时拒绝整组配置。
    if (!allow_bucket_file.empty() && !deny_bucket_file.empty()) {
      ldpp_dout(dpp, 1) << __func__
                        << ":: --allow-bucket-list and --deny-bucket-list are mutually exclusive"
                        << dendl;
      d_errcode = -EINVAL;
      return;
    }
    // 不同维度可混用模式，同一存储类维度只能选一种。
    if (!allow_sc_file.empty() && !deny_sc_file.empty()) {
      ldpp_dout(dpp, 1) << __func__
                        << ":: --allow-storage-class-list and --deny-storage-class-list are mutually exclusive"
                        << dendl;
      d_errcode = -EINVAL;
      return;
    }

    // Bucket filter
    // 传入桶允许文件时直接填充长期使用的查找集合。
    if (!allow_bucket_file.empty()) {
      d_errcode = read_filter_file(allow_bucket_file, bucket_set,
                                   valid_bucket_name, dpp);
      // 读入失败保留错误码，停止加载后续维度。
      if (d_errcode != 0) {
        return;
      }
      // 名单有效后才要求桶名必须命中。
      bucket_mode = filter_mode_t::FILTER_ALLOW;
    }
    // 未指定允许名单时才尝试读取要跳过的桶。
    else if (!deny_bucket_file.empty()) {
      d_errcode = read_filter_file(deny_bucket_file, bucket_set,
                                   valid_bucket_name, dpp);
      // 排除名单不可读时也不能静默退回全量扫描。
      if (d_errcode != 0) {
        return;
      }
      // 读取成功后命中桶名即跳过。
      bucket_mode = filter_mode_t::FILTER_DENY;
    }

    // Storage-class filter
    // First, read the filtered storage-class names into a set to prevent duplicates
    //       and then move them into a vector for better efficiency.
    // 两种存储类名单都先用临时集合消除重复行。
    std::unordered_set<std::string> name_set;
    if (!allow_sc_file.empty()) {
      // 允许名单使用存储类校验回调，与桶名集合相互独立。
      d_errcode = read_filter_file(allow_sc_file, name_set,
                                   valid_storage_class_name, dpp);
      // 此时桶规则可能已生效，调用者仍须拒绝整个失败结果。
      if (d_errcode != 0) {
        return;
      }
      // 只有名单中的类别可进入后续处理。
      storage_class_mode = filter_mode_t::FILTER_ALLOW;
    }
    else if (!deny_sc_file.empty()) {
      // 读取应从扫描记录中排除的类别。
      d_errcode = read_filter_file(deny_sc_file, name_set,
                                   valid_storage_class_name, dpp);
      // 失败时不把临时集合中的部分结果复制到成员中。
      if (d_errcode != 0) {
        return;
      }
      // 令查询在命中名单时返回假。
      storage_class_mode = filter_mode_t::FILTER_DENY;
    }
    // move elements from set to vector
    // 从无序集合复制名称，未提供路径时得到空向量。
    sc_vec.assign(name_set.begin(), name_set.end());
  }

  //---------------------------------------------------------------------------
  // 按版本一格式传输规则内容，不传文件路径或本地错误码。
  void encode(const dedup_filter_t& f, ceph::bufferlist& bl)
  {
    ENCODE_START(1, 1, bl);
    // 桶模式占一字节，紧跟对应的桶名集合。
    encode(static_cast<uint8_t>(f.bucket_mode), bl);
    encode(f.bucket_set, bl);
    // 存储类模式后写入向量，接收方须按相同容器格式读取。
    encode(static_cast<uint8_t>(f.storage_class_mode), bl);
    encode(f.sc_vec, bl);
    ENCODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 重启回调按发送顺序恢复两个维度，截断异常交由回调应答。
  void decode(dedup_filter_t& f, ceph::bufferlist::const_iterator& bl)
  {
    DECODE_START(1, bl);
    uint8_t mode;
    // 先恢复桶模式及名单，转换枚举时不验证取值范围。
    decode(mode, bl);
    f.bucket_mode = static_cast<filter_mode_t>(mode);
    decode(f.bucket_set, bl);
    // 复用临时字节读取独立的存储类模式和名称向量。
    decode(mode, bl);
    f.storage_class_mode = static_cast<filter_mode_t>(mode);
    decode(f.sc_vec, bl);
    DECODE_FINISH(bl);
  }

} // namespace rgw::dedup
