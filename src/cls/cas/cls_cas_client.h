// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_CAS_CLIENT_H
#define CEPH_CLS_CAS_CLIENT_H

#include "include/types.h"
#include "include/rados/librados_fwd.hpp"
#include "common/hobject.h"
#include "cls_cas_types.h"

//
// basic methods
//

// 向写操作追加创建或增引用请求，提交时指定目标分块，默认不校验已有内容。
/// create a chunk, or get additional reference if it already exists
void cls_cas_chunk_create_or_get_ref(
  librados::ObjectWriteOperation& op,
  const hobject_t& soid,
  const bufferlist& data,
  bool verify=false);

// 追加一次来自 soid 的引用，目标分块缺失时服务端返回对象不存在。
/// get ref on existing chunk
void cls_cas_chunk_get_ref(
  librados::ObjectWriteOperation& op,
  const hobject_t& soid);

// 追加一次引用释放，最后一条引用移除后服务端会删除目标分块。
/// drop reference on existing chunk
void cls_cas_chunk_put_ref(
  librados::ObjectWriteOperation& op,
  const hobject_t& soid);


//
// advanced (used for scrub, repair, etc.)
//

// 同步查询 oid 的清单，返回正引用数、无链接错误或其他负错误码。
/// check if a tiered rados object links to a chunk
int cls_cas_references_chunk(
  librados::IoCtx& io_ctx,
  const std::string& oid,
  const std::string& chunk_oid);

#endif
