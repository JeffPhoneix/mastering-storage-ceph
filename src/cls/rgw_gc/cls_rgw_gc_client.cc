// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw_gc/cls_rgw_gc_ops.h"
#include "cls/queue/cls_queue_ops.h"
#include "cls/rgw_gc/cls_rgw_gc_const.h"
#include "cls/queue/cls_queue_const.h"
#include "cls/rgw_gc/cls_rgw_gc_client.h"

using std::list;
using std::string;

using ceph::decode;
using ceph::encode;

using namespace librados;
using namespace cls::rgw_gc;

// 把初始化调用加入上层构造的分片写操作。
void cls_rgw_gc_queue_init(ObjectWriteOperation& op, uint64_t size, uint64_t num_deferred_entries)
{
  bufferlist in;
  cls_rgw_gc_queue_init_op call;
  // 数据区按字节计，头部大小由通用队列另加。
  call.size = size;
  // 延期标签按条计，RGW 初始化分片时传零。
  call.num_deferred_entries = num_deferred_entries;
  // 将两个限制打包为对象类的输入缓冲区。
  encode(call, in);
  // 这里只追加子操作，上层还会在同一写操作中设置版本。
  op.exec(method::init, in);
}

// 通过通用队列类同步读取 GC 分片的容量。
int cls_rgw_gc_queue_get_capacity(IoCtx& io_ctx, const string& oid, uint64_t& size)
{
  bufferlist in, out;
  // 容量查询只需目标对象，空输入即可读取队列头。
  int r = io_ctx.exec(oid, cls::queue::method::get_capacity, in, out);
  // 执行失败直接保留底层错误，不使用输出缓冲区。
  if (r < 0)
    return r;

  cls_queue_get_capacity_ret op_ret;
  auto iter = out.cbegin();
  try {
    // 按通用队列的返回格式解包容量。
    decode(op_ret, iter);
  } catch (ceph::buffer::error& err) {
    // 调用成功但响应无法解码时向调用方报告 I/O 错误。
    return -EIO;
  }

  // 扣除头部后的总容量包含已占用空间。
  size = op_ret.queue_capacity;

  return 0;
}

// 复用 RGW 的设置条目消息组装队列入队调用。
void cls_rgw_gc_queue_enqueue(ObjectWriteOperation& op, uint32_t expiration_secs, const cls_rgw_gc_obj_info& info)
{
  bufferlist in;
  cls_rgw_gc_set_entry_op call;
  // 传入相对秒数，避免客户端提前确定到期时刻。
  call.expiration_secs = expiration_secs;
  // 复制标签与对象链，供服务端编码为一条队列记录。
  call.info = info;
  // 输入缓冲区同时携带等待时长和待回收对象信息。
  encode(call, in);
  // 将入队接在上层版本检查之后，结果由提交写操作的调用方接收。
  op.exec(method::enqueue, in);
}

// 同步列举一个分片，完整解码成功后再交付这一页。
int cls_rgw_gc_queue_list_entries(IoCtx& io_ctx, const string& oid, const string& marker, uint32_t max, bool expired_only,
                                  list<cls_rgw_gc_obj_info>& entries, bool& truncated, string& next_marker)
{
  bufferlist in, out;
  cls_rgw_gc_list_op op;
  // 将上次返回的游标原样传回，空串表示从队首读取。
  op.marker = marker;
  // 限制过滤后的返回条数，零由服务端替换为默认值。
  op.max = max;
  // 为真时遇到首个未到期的有效条目就停止。
  op.expired_only = expired_only;
  // 使用与 RGW 列举接口共用的请求格式。
  encode(op, in);

  // 对指定分片直接执行只读方法并接收编码结果。
  int r = io_ctx.exec(oid, method::list_entries, in, out);
  // 类调用失败时保留调用方原有的列表和分页状态。
  if (r < 0)
    return r;

  cls_rgw_gc_list_ret ret;
  auto iter = out.cbegin();
  try {
    // 先在局部结果中恢复条目、续读游标及截断标志。
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    // 响应损坏时不交付部分解出的对象链。
    return -EIO;
  }

  // 交换整页内容，调用方原有条目随局部结果销毁。
  entries.swap(ret.entries);

  // 截断标志决定本轮是否还需继续请求。
  truncated = ret.truncated;

  // 移交服务端返回的游标，末页会覆盖掉上次的续读位置。
  next_marker = std::move(ret.next_marker);

  return 0;
}

// 将消费完成的有效条数打包成队首移除操作。
void cls_rgw_gc_queue_remove_entries(ObjectWriteOperation& op, uint32_t num_entries)
{
  bufferlist in, out;
  cls_rgw_gc_queue_remove_entries_op rem_op;
  // RGW 后台先取得有期限的分片独占锁，排空在途操作未报错后才传入本批条数。
  // 把客户端计数写入协议的六十四位字段。
  rem_op.num_entries = num_entries;
  // 只编码数量，服务端重新扫描以定位物理边界。
  encode(rem_op, in);
  // 由上层在对应分片提交，无法按单个标签选择删除。
  op.exec(method::remove_entries, in);
}

// 把延期请求映射到服务端更新方法。
void cls_rgw_gc_queue_defer_entry(ObjectWriteOperation& op, uint32_t expiration_secs, const cls_rgw_gc_obj_info& info)
{
  bufferlist in;
  cls_rgw_gc_queue_defer_entry_op defer_op;
  // 服务端将从执行时刻起加上这段秒数。
  defer_op.expiration_secs = expiration_secs;
  // 复制对象信息以携带延期索引所需的标签。
  defer_op.info = info;
  // 按更新方法要求编码时长和对象信息。
  encode(defer_op, in);
  // 仅追加更新调用，这里不会再发起一次入队。
  op.exec(method::update_entry, in);
}
