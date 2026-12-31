// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_VERSION_CLIENT_H
#define CEPH_CLS_VERSION_CLIENT_H

#include "include/rados/librados_fwd.hpp"
#include "cls_version_ops.h"

/*
 * version objclass
 */

// 追加无条件覆盖，要求旧版本匹配时应先追加检查。
void cls_version_set(librados::ObjectWriteOperation& op, obj_version& ver);

/* increase anyway */
// 追加无条件递增，缺少属性时服务端先初始化再递增。
void cls_version_inc(librados::ObjectWriteOperation& op);

/* conditional increase, return -EAGAIN if condition fails */
// 当前服务端在条件失败时返回 -ECANCELED，错误在执行写操作时才可见。
void cls_version_inc(librados::ObjectWriteOperation& op, obj_version& ver, VersionCond cond);

// 追加版本读取，调用方须让非空输出地址保持有效直到完成回调结束。
void cls_version_read(librados::ObjectReadOperation& op, obj_version *objv);

// 下方同步重载直接执行读取，回包损坏时返回 -EIO，RGW 应使用上方组合接口。
// these overloads which call io_ctx.operate() or io_ctx.exec() should not be called in the rgw.
// rgw_rados_operate() should be called after the overloads w/o calls to io_ctx.operate()/exec()
#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_version_read(librados::IoCtx& io_ctx, std::string& oid, obj_version *ver);
#endif

// 基类重载仅保留给旧调用方，新代码可直接传读操作或写操作。
[[deprecated("in favor of read/write variants")]]
void cls_version_check(librados::ObjectOperation& op, obj_version& ver, VersionCond cond);

// 为读写操作追加只读条件检查，默认在不匹配时阻止后续子操作。
template <typename ObjectOperation>
void cls_version_check(ObjectOperation& op, obj_version& objv, VersionCond cond)
{
  bufferlist in;
  cls_version_check_op call;
  // 顶层版本随请求编码，实际判断依据来自下方条件列表。
  call.objv = objv;

  obj_version_cond c;
  // 指定比较规则，并复制此刻的期望值以供服务端比较。
  c.cond = cond;
  c.ver = objv;

  // 把单项条件放入协议允许的多条件列表。
  call.conds.push_back(c);

  // 将条件编码到独立输入缓冲区，避免依赖原版本对象后续的生命周期。
  encode(call, in);
  // 这里只确定检查在复合操作中的顺序，尚未向 OSD 提交。
  op.exec(cls::version::method::check_conds, in);
}

#endif
