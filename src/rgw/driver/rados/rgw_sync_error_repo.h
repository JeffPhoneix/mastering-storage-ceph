// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <optional>
#include "include/rados/librados_fwd.hpp"
#include "include/buffer_fwd.h"
#include "common/ceph_time.h"

class RGWCoroutine;
struct rgw_raw_obj;
struct rgw_bucket_shard;

// 这里保存数据日志分片待重试的桶任务，扫描位置由同步协程另行维护。
namespace rgw::error_repo {

// binary-encode a bucket/shard/gen and return it as a string
// 缺省代号表示需展开桶的全量同步任务，显式零仍指向一个确定的代。
std::string encode_key(const rgw_bucket_shard& bs,
                       std::optional<uint64_t> gen);

// try to decode a key. returns -EINVAL if not in binary format
// 失败时两个输出均不变，仅前缀不匹配返回 -EINVAL，回退解析旧键时需另行处理代号。
int decode_key(std::string encoded,
               rgw_bucket_shard& bs,
               std::optional<uint64_t>& gen);

// decode a timestamp as a uint64_t for CMPXATTR_MODE_U64
// 将无符号纳秒计数还原为条件更新用的时间戳，解码异常时返回纪元起点。
ceph::real_time decode_value(const ceph::bufferlist& bl);

// write an omap key iff the given timestamp is newer
// 给调用者的写操作追加严格递增的条件更新，此处不提交请求。
int write(librados::ObjectWriteOperation& op,
          const std::string& key,
          ceph::real_time timestamp);
// 返回待调度的写协程，复制仓库对象和键并借用集群连接。
RGWCoroutine* write_cr(librados::Rados* rados,
                       const rgw_raw_obj& obj,
                       const std::string& key,
                       ceph::real_time timestamp);

// remove an omap key iff there isn't a newer timestamp
// 追加按本轮时间清除旧记录的操作，保留同键上更晚的失败。
int remove(librados::ObjectWriteOperation& op,
           const std::string& key,
           ceph::real_time timestamp);
// 由调用栈等待条件删除完成，成功时仍可能留有较新的重试记录。
RGWCoroutine* remove_cr(librados::Rados* rados,
                        const rgw_raw_obj& obj,
                        const std::string& key,
                        ceph::real_time timestamp);

} // namespace rgw::error_repo
