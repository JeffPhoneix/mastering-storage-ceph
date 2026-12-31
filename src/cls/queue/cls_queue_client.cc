// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "cls/queue/cls_queue_ops.h"
#include "cls/queue/cls_queue_const.h"
#include "cls/queue/cls_queue_client.h"

using namespace std;
using namespace librados;
using namespace cls::queue;

// 组装初始化子操作，queue_name 不参与编码，目标对象由提交者指定。
void cls_queue_init(ObjectWriteOperation& op, const string& queue_name, uint64_t size)
{
  bufferlist in;
  cls_queue_init_op call;
  // 普通队列不额外预留应用数据空间。
  call.max_urgent_data_size = 0;
  // 仅传数据区容量，服务端会加上队头预留字节。
  call.queue_size = size;
  // 把建队参数封装为带版本的请求体。
  encode(call, in);
  // 这里只向写操作追加类调用，调用方仍需提交整个操作。
  op.exec(method::init, in);
}

// 直接对指定对象同步执行容量查询。
int cls_queue_get_capacity(IoCtx& io_ctx, const string& oid, uint64_t& size)
{
  bufferlist in, out;
  // 以空请求体调用只读方法，回包保存在 out。
  int r = io_ctx.exec(oid, method::get_capacity, in, out);
  // 类调用失败时保留原错误和调用方的 size。
  if (r < 0)
    return r;

  cls_queue_get_capacity_ret op_ret;
  auto iter = out.cbegin();
  try {
    // 先在局部结果中恢复容量，避免暴露解码到一半的值。
    decode(op_ret, iter);
  } catch (buffer::error& err) {
    // 成功回包无法按协议解析时报告本地 I/O 错误。
    return -EIO;
  }

  // 返回数据区总字节数，与当前记录占用无关。
  size = op_ret.queue_capacity;

  return 0;
}

// 组装批量入队请求，协议中没有 expiration_secs 对应的过期字段。
void cls_queue_enqueue(ObjectWriteOperation& op, uint32_t expiration_secs, vector<bufferlist> bl_data_vec)
{
  bufferlist in;
  cls_queue_enqueue_op call;
  // 接管按值传入的负载向量，保持调用方指定的顺序。
  call.bl_data_vec = std::move(bl_data_vec);
  // 将整批编码成一个方法参数。
  encode(call, in);
  // 提交后由同一次对象类调用处理整批记录。
  op.exec(method::enqueue, in);
}

// 两种列举请求共用同步执行和结果交付逻辑。
int cls_queue_list_entries_inner(IoCtx& io_ctx, const string& oid, vector<cls_queue_entry>& entries,
                                 bool *truncated, string& next_marker, bufferlist& in, bufferlist& out)
{
  // 对目标对象执行已经编码好的分页或区间查询。
  int r = io_ctx.exec(oid, method::list_entries, in, out);
  // 服务端返回负值时不改动调用方的三个输出。
  if (r < 0)
    return r;

  cls_queue_list_ret ret;
  auto iter = out.cbegin();
  try {
    // 将记录和分页状态作为一份结果解码。
    decode(ret, iter);
  } catch (buffer::error& err) {
    // 回包损坏时返回错误，避免调用方按残缺的页推进游标。
    return -EIO;
  }

  // 用本页记录替换旧结果，转移向量持有的缓冲区。
  entries = std::move(ret.entries);
  // 成功路径直接解引用，调用方须提供有效指针。
  *truncated = ret.is_truncated;

  // 即使没有更多数据也交回终点，可用来删除已读前缀。
  next_marker = std::move(ret.next_marker);

  return 0;
}

// 构造按记录数限制的请求，终点保持为空。
int cls_queue_list_entries(IoCtx& io_ctx, const string& oid, const string& marker, uint32_t max,
                            vector<cls_queue_entry>& entries,
                            bool *truncated, string& next_marker)
{
  bufferlist in, out;
  cls_queue_list_op op;
  // 起点指向本页第一条，续页时可直接传上页的 next_marker。
  op.start_marker = marker;
  // 原样传入条数上限，服务端在收录记录后判断是否达到上限。
  op.max = max;
  // 按统一的列举协议写入起点和上限。
  encode(op, in);

  // 同步取回本页及续读状态。
  return cls_queue_list_entries_inner(io_ctx, oid, entries, truncated, next_marker, in, out);
}

// 构造按标记限定的区间查询。
int cls_queue_list_entries(IoCtx& io_ctx, const string& oid, const string& marker, const string& end_marker,
                           vector<cls_queue_entry>& entries,
                           bool *truncated, string& next_marker)
{
  bufferlist in, out;
  cls_queue_list_op op;
  // 从指定记录本身开始匹配。
  op.start_marker = marker;
  // 把条数限制放宽到字段最大值，让终点或队尾决定停止位置。
  op.max = std::numeric_limits<uint64_t>::max();
  // 服务端按记录起点字符串匹配，命中的记录不计入结果。
  op.end_marker = end_marker;
  // 使用包含终点字段的新版请求格式。
  encode(op, in);

  // 沿用分页查询的解码路径，截断状态仍相对于队尾。
  return cls_queue_list_entries_inner(io_ctx, oid, entries, truncated, next_marker, in, out);
}

// 将消费确认编码为从当前队首开始的前缀删除。
void cls_queue_remove_entries(ObjectWriteOperation& op, const string& end_marker)
{
  bufferlist in, out;
  cls_queue_remove_op rem_op;
  // 传入第一条要保留的记录位置，删除整页时使用页末续读标记。
  rem_op.end_marker = end_marker;
  // 请求只携带终点，队首由执行时的对象头提供。
  encode(rem_op, in);
  // 将删除追加到写操作，最终结果需从提交该操作的调用处取得。
  op.exec(method::remove_entries, in);
}
