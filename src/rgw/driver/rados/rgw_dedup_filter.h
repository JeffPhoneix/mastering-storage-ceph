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
#include "include/rados/buffer.h"
#include "include/encoding.h"
#include <string>
#include <unordered_set>
#include <vector>

namespace rgw::dedup {

  // 每个维度独立选择放行全部、仅接受命中项或排除命中项。
  enum class filter_mode_t : uint8_t {
    FILTER_NONE,   // no filter active
    FILTER_ALLOW,  // allowlist: only listed items pass
    FILTER_DENY    // denylist:  listed items are blocked
  };

  // 重启通知携带解析后的规则，接收端无需访问发起端的文件。
  struct dedup_filter_t {
    // 编码器直接读取两个私有模式及各自的名称容器。
    friend void encode(const dedup_filter_t& f, ceph::bufferlist& bl);
    // 解码器在后台现有过滤器中恢复规则。
    friend void decode(dedup_filter_t& f, ceph::bufferlist::const_iterator& bl);

    // Default constructor: no filter (all buckets/storage classes pass)
    // 不带规则的重启用默认值清除上一轮的限制。
    dedup_filter_t() = default;

    // Constructor from file paths. Empty string = no filter for that dimension.
    // allow and deny are mutually exclusive per dimension.
    // Check errcode() after construction to detect any error.
    // 同一维度只能指定一个文件，构造后须先检查错误再使用规则。
    dedup_filter_t(const std::string& allow_bucket_file,
                   const std::string& deny_bucket_file,
                   const std::string& allow_sc_file,
                   const std::string& deny_sc_file,
                   const DoutPrefixProvider* dpp);

    // Returns 0 on success, negative errno if construction failed.
    // 返回首次构造失败的负错误码，失败时对象可能已有部分名称。
    int errcode() const { return d_errcode; }

    // Returns true if any filter dimension is active.
    // 任一模式启用即有过滤条件，不能只看某一个名单的大小。
    bool is_active() const {
      return (bucket_mode != filter_mode_t::FILTER_NONE ||
              storage_class_mode != filter_mode_t::FILTER_NONE);
    }

    // Returns true if the bucket should be processed
    // 工作分片用桶名决定是否继续扫描该桶的索引。
    bool allow_bucket(const std::string& bucket_name) const;
    // Returns true if the storage class should be processed
    // 输入为调用者规范化后的存储类名称。
    bool allow_storage_class(const std::string& storage_class) const;

    // 借用去重后的桶名集合，引用随过滤器失效。
    const std::unordered_set<std::string>& get_bucket_filter() const {
      return bucket_set;
    }

    // 返回供遍历的类别列表，顺序不代表匹配优先级。
    const std::vector<std::string>& get_storage_class_filter() const {
      return sc_vec;
    }

  private:
    // Read filter file: one name per line, '#' starts a comment, whitespace trimmed
    // On success returns 0 and populates name_set; on error returns negative errno.
    // 逐行调用对应维度的校验器，把有效名称并入输出集合。
    static int read_filter_file(const std::string& path,
                                std::unordered_set<std::string>& name_set,
                                int (*validator)(const std::string&),
                                const DoutPrefixProvider* dpp);

    // 默认放行全部桶，只有成功读入名单才切换模式。
    filter_mode_t bucket_mode = filter_mode_t::FILTER_NONE;
    // we can have many buckets, use unordered_set for a quick search
    // 桶名按完整字符串查找，重复名称只保留一次。
    std::unordered_set<std::string> bucket_set;

    // 存储类可独立于桶名单选择允许或排除。
    filter_mode_t storage_class_mode = filter_mode_t::FILTER_NONE;
    // there are only a few active storage_classes, a vector will suffice
    // 少量存储类按名称线性匹配。
    std::vector<std::string> sc_vec;

    // 仅记录本地构造结果，不随重启消息传输。
    int d_errcode = 0;
  };

  // 将两组模式及名单追加到重启消息的存在标记之后。
  void encode(const dedup_filter_t& f, ceph::bufferlist& bl);
  // 从消息当前位置读取规则，不再执行文件校验。
  void decode(dedup_filter_t& f, ceph::bufferlist::const_iterator& bl);

} // namespace rgw::dedup
