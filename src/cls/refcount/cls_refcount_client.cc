// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "cls/refcount/cls_refcount_client.h"
#include "cls/refcount/cls_refcount_ops.h"
#include "include/rados/librados.hpp"

using std::list;
using std::string;

using ceph::bufferlist;
using namespace cls::refcount;

// 把取得引用的类调用追加到调用方持有的写操作中。
void cls_refcount_get(librados::ObjectWriteOperation& op, const string& tag, bool implicit_ref,
                      const string& src_tag)
{
  bufferlist in;
  cls_refcount_get_op call;
  // 目标标签是服务端去重的键，保留 RGW 传入的尾部空字符。
  call.tag = tag;
  // 开启后，缺少属性的旧对象会在新引用之外保留一份通配引用。
  call.implicit_ref = implicit_ref;
  // 源标签供服务端判断谁可以释放通配引用，空值表示未指定。
  call.src_tag = src_tag;
  // 按请求版本序列化三个字段，供服务端 get 方法解码。
  encode(call, in);
  // 这里只组装子操作，目标对象和提交时机由外层调用方决定。
  op.exec(method::get, in);
}

// 构造释放请求，供正常清理或复制失败后撤销已取得的引用。
void cls_refcount_put(librados::ObjectWriteOperation& op, const string& tag, bool implicit_ref)
{
  bufferlist in;
  cls_refcount_put_op call;
  // 释放时须沿用取得引用时的完整标签，避免精确匹配失败。
  call.tag = tag;
  // 显式开启才允许未命中的标签尝试释放通配引用。
  call.implicit_ref = implicit_ref;
  // 请求只携带释放标签与开关，通配归属由服务端读取。
  encode(call, in);
  // 将可能删除对象的调用加入写操作，执行结果随外层提交返回。
  op.exec(method::put, in);
}

// 构造整体替换请求，调用者负责提交到目标对象。
void cls_refcount_set(librados::ObjectWriteOperation& op, list<string>& refs)
{
  bufferlist in;
  cls_refcount_set_op call;
  // 复制完整列表，保留空列表所表达的删除语义。
  call.refs = refs;
  // 按列表编码传输，重复标签由服务端构建映射时合并。
  encode(call, in);
  // 将替换请求追加到写操作，此处无法获知写入是否成功。
  op.exec(method::set, in);
}

// 同步查询指定对象，只有收到并成功解码完整响应后才覆盖输出列表。
int cls_refcount_read(librados::IoCtx& io_ctx, string& oid, list<string> *refs, bool implicit_ref)
{
  bufferlist in, out;
  cls_refcount_read_op call;
  // 调用方决定是否把缺失的引用属性解释为一份通配引用。
  call.implicit_ref = implicit_ref;
  // 只编码查询选项，对象标识通过下方调用单独传递。
  encode(call, in);
  // 在指定的 I/O 上下文中直接执行只读方法并等待响应。
  int r = io_ctx.exec(oid, method::read, in, out);
  // 执行失败时保留原错误和调用方原有的列表。
  if (r < 0)
    return r;

  cls_refcount_read_ret ret;
  try {
    auto iter = out.cbegin();
    // 先解码到局部结果，避免不完整的响应污染调用方数据。
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    // 将响应格式错误报告为 I/O 错误。
    return -EIO;
  }

  // 成功路径要求 refs 指向可写列表，空结果也会覆盖原内容。
  *refs = ret.refs;

  // 返回执行状态，引用数量由输出列表给出。
  return r;
}
