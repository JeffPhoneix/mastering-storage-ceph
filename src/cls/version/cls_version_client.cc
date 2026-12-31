// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "cls/version/cls_version_client.h"
#include "include/rados/librados.hpp"


using namespace librados;
using namespace cls::version;

// 将一次完整版本覆盖追加到写操作，提交时机由持有该操作的调用方决定。
void cls_version_set(librados::ObjectWriteOperation& op, obj_version& objv)
{
  bufferlist in;
  cls_version_set_op call;
  // 复制当前值，调用方随后修改原版本不会改变这次请求。
  call.objv = objv;
  // 按 set 请求格式封装，服务端取出其中的版本再写属性。
  encode(call, in);
  // 在当前子操作位置安排覆盖，不会自动检查旧值。
  op.exec(method::set, in);
}

// 用默认构造的空条件列表请求服务端递增。
void cls_version_inc(librados::ObjectWriteOperation& op)
{
  bufferlist in;
  cls_version_inc_op call;
  // 无条件调用仍需发送完整结构，供两个递增入口共用解码器。
  encode(call, in);
  // 只追加调用，执行结果随整个写操作返回。
  op.exec(method::inc, in);
}

// 让服务端在同一次递增中先验证给定条件。
void cls_version_inc(librados::ObjectWriteOperation& op, obj_version& objv, VersionCond cond)
{
  bufferlist in;
  cls_version_inc_op call;
  // 顶层版本也按协议填入，真正要递增的值由服务端读取。
  call.objv = objv;

  obj_version_cond c;
  // 把比较方式和本次比较基准放在同一个条件中。
  c.cond = cond;
  c.ver = objv;

  // 此重载只构造一个条件，服务端按列表逐项校验。
  call.conds.push_back(c);

  // 编码时保留顶层版本和条件中的版本两份数据。
  encode(call, in);
  // 指定条件递增入口，冲突由执行写操作的一方接收。
  op.exec(method::inc_conds, in);
}

// This function is deprecated, but calls other deprecated functions.
// 为持有旧版基类引用的调用者构造与模板重载相同的检查请求。
void cls_version_check(librados::ObjectOperation& op, obj_version& objv, VersionCond cond)
{
  bufferlist in;
  cls_version_check_op call;
  // 保持请求布局，服务端判断时取条件项内的版本。
  call.objv = objv;

  obj_version_cond c;
  // 固定比较方式及其右侧的期望版本。
  c.cond = cond;
  c.ver = objv;

  // 将单项检查转换为服务端接受的条件列表。
  call.conds.push_back(c);

  // 先编码完整请求，再把检查放到需要保护的子操作之前。
  encode(call, in);
  op.exec(method::check_conds, in);
}

// 接收单个 read 子操作的结果，完成后由 librados 释放回调对象。
class VersionReadCtx : public ObjectOperationCompletion {
  // 只借用调用方的输出地址，目标必须存活到回调结束。
  obj_version *objv;
public:
  // 记录稍后接收版本的位置，构造时不改写原值。
  explicit VersionReadCtx(obj_version *_objv) : objv(_objv) {}
  // 在 librados 交付子操作状态和对应回包时尝试更新版本。
  void handle_completion(int r, bufferlist& outbl) override {
    // 负值表示调用失败，此时保留调用方原有版本。
    if (r >= 0) {
      cls_version_read_ret ret;
      try {
        auto iter = outbl.cbegin();
        // 先解到临时结构，避免截断的回包只更新序号却留下旧标签。
        decode(ret, iter);
	// 两个字段都解出后才写入调用方提供的非空地址。
	*objv = ret.objv;
      // 该回调没有错误返回通道，解码异常被忽略且输出保持原值。
      } catch (ceph::buffer::error& err) {
        // nothing we can do about it atm
      }
    }
  }
};

// 把读取和完成回调一起追加到复合读操作。
void cls_version_read(librados::ObjectReadOperation& op, obj_version *objv)
{
  bufferlist inbl;
  // read 无输入参数，交给 librados 的回调在收到结果后负责解码。
  op.exec(method::read, inbl, new VersionReadCtx(objv));
}

// 对指定对象同步执行读取，直接向调用者报告调用和解码错误。
int cls_version_read(librados::IoCtx& io_ctx, std::string& oid, obj_version *ver)
{
  bufferlist in, out;
  // 由 io_ctx 确定访问的池和命名空间，oid 指定目标对象。
  int r = io_ctx.exec(oid, method::read, in, out);
  // 执行失败时透传负值，不尝试解释输出缓冲区。
  if (r < 0)
    return r;

  cls_version_read_ret ret;
  try {
    auto iter = out.cbegin();
    // 按服务端 read 返回的外层结构解码。
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    // 同步接口可以显式报告回包损坏，保留原输出值。
    return -EIO;
  }

  // 成功后才替换调用方版本，并保留 exec 的非负返回值。
  *ver = ret.objv;

  return r;
}
