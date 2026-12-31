// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "cls/cas/cls_cas_client.h"
#include "cls/cas/cls_cas_ops.h"
#include "include/rados/librados.hpp"

using std::set;
using std::string;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

using namespace cls::cas;

// 构造带数据的类调用，实际提交和完成通知由持有写操作的调用者负责。
void cls_cas_chunk_create_or_get_ref(
  librados::ObjectWriteOperation& op,
  const hobject_t& soid,
  const bufferlist& data,
  bool verify)
{
  bufferlist in;
  cls_cas_chunk_create_or_get_ref_op call;
  // 来源对象用于记账，目标分块由提交写操作时的对象名决定。
  call.source = soid;
  // 调用者要求逐字节比对时才设置校验位。
  if (verify) {
    call.flags |= cls_cas_chunk_create_or_get_ref_op::FLAG_VERIFY;
  }
  // 目标是否存在由服务端判断，所以即使关闭校验也要携带完整数据。
  call.data = data;
  // 按创建请求的版本格式封装来源、标志和数据。
  encode(call, in);
  // 将类方法追加到复合操作，此时还没有服务端结果。
  op.exec(method::chunk_create_or_get_ref, in);
}

// 为已有分块构造一次增引用操作。
void cls_cas_chunk_get_ref(
  librados::ObjectWriteOperation& op,
  const hobject_t& soid)
{
  bufferlist in;
  cls_cas_chunk_get_ref_op call;
  // 使用调用者给出的完整来源标识，此封装不转换快照号。
  call.source = soid;
  // 请求体只需携带来源，无需再次传输分块内容。
  encode(call, in);
  // 追加增引用调用，目标缺失的错误在提交后才能得到。
  op.exec(method::chunk_get_ref, in);
}

// 为目标分块构造一次释放引用的操作。
void cls_cas_chunk_put_ref(
  librados::ObjectWriteOperation& op,
  const hobject_t& soid)
{
  bufferlist in;
  cls_cas_chunk_put_ref_op call;
  // 指定要扣减的来源，精确表会按该标识查找。
  call.source = soid;
  // 将来源封装为释放请求，扣减次数固定为一次。
  encode(call, in);
  // 由服务端在扣减后决定是否删块，客户端无需另发删除请求。
  op.exec(method::chunk_put_ref, in);
}

// 同步检查来源对象对指定分块的引用次数。
int cls_cas_references_chunk(
  librados::IoCtx& io_ctx,
  const string& oid,
  const string& chunk_oid)
{
  bufferlist in, out;
  // 输入只编码待查的分块名称，来源名称作为执行目标另传。
  encode(chunk_oid, in);
  // 在来源对象所在的池执行查询，计数取自返回值，输出缓冲区没有计数载荷。
  int r = io_ctx.exec(oid, method::references_chunk, in, out);
  // 保留正计数及负错误码，让调用者区分无引用和查询失败。
  return r;
}
