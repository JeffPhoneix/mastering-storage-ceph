// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp


#include "svc_bucket.h"

#define dout_subsys ceph_subsys_rgw

// 入口按租户和桶名寻址，切换实例后仍能通过原键查找。
std::string RGWSI_Bucket::get_entrypoint_meta_key(const rgw_bucket& bucket)
{
  // 未携带实例号时直接复用桶的标准键格式。
  if (bucket.bucket_id.empty()) {
    return bucket.get_key();
  }

  // 在副本中去掉实例号，保留调用者后续访问具体实例所需的信息。
  rgw_bucket b(bucket);
  b.bucket_id.clear();

  // 让桶自身的编码规则处理租户前缀。
  return b.get_key();
}

// 实例元数据使用完整桶键，避免同名桶的不同实例相互覆盖。
std::string RGWSI_Bucket::get_bi_meta_key(const rgw_bucket& bucket)
{
  // 保留传入的实例号，此处不补查当前入口。
  return bucket.get_key();
}

