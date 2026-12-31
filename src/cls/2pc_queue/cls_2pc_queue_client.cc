// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/2pc_queue/cls_2pc_queue_client.h"
#include "cls/2pc_queue/cls_2pc_queue_ops.h"
#include "cls/2pc_queue/cls_2pc_queue_const.h"
#include "cls/queue/cls_queue_ops.h"
#include "cls/queue/cls_queue_const.h"

using namespace librados;
using namespace cls::tpc_queue;

// 构造初始化子操作，形参中的队列名不参与请求编码。
void cls_2pc_queue_init(ObjectWriteOperation& op, const std::string& queue_name, uint64_t size) {
  bufferlist in;
  cls_queue_init_op call;
  // 这里只传数据区字节数，队头空间由对象类另加。
  call.queue_size = size;
  // 沿用通用队列的初始化格式。
  encode(call, in);
  // 将方法名和参数附到写操作，实际目标由执行方选择。
  op.exec(method::init, in);
}

// 解析容量回包，保持协议错误与服务端返回的错误分离。
int cls_2pc_queue_get_capacity_result(const bufferlist& bl, uint64_t& size) {
  cls_queue_get_capacity_ret op_ret;
  auto iter = bl.cbegin();
  try {
    // 按通用队列容量格式读取，不需要解析预留表。
    decode(op_ret, iter);
  } catch (buffer::error& err) {
    // 回包不完整时返回输入输出错误，不覆盖调用方的容量。
    return -EIO;
  }

  // 总容量不会随着入队和撤销变化。
  size = op_ret.queue_capacity;

  return 0;
}

// 从同一份统计响应提取已提交条数和占用字节。
int cls_2pc_queue_get_topic_stats_result(const bufferlist& bl, uint32_t& committed_entries, uint64_t& size) {
  cls_queue_get_stats_ret op_ret;
  auto iter = bl.cbegin();
  try {
    // 先在临时结果中恢复两个字段。
    decode(op_ret, iter);
  } catch (buffer::error& err) {
    // 任一字段解码失败都不发布部分统计。
    return -EIO;
  }

  // 条数来自队头计数，字节数来自环形偏移计算。
  committed_entries = op_ret.queue_entries;
  size = op_ret.queue_size;

  return 0;
}

// 同步容量查询直接执行空参调用，失败透传错误，成功才解析容量。
#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_2pc_queue_get_capacity(IoCtx& io_ctx, const std::string& queue_name, uint64_t& size) {
  bufferlist in, out;
  const auto r = io_ctx.exec(queue_name, method::get_capacity, in, out);
  if (r < 0 ) {
    return r;
  }

  return cls_2pc_queue_get_capacity_result(out, size);
}
#endif

// optionally async method for getting capacity (bytes) 
// after answer is received, call cls_2pc_queue_get_capacity_result() to parse the results
// 为稍后提交的读操作绑定容量回包和子操作状态。
void cls_2pc_queue_get_capacity(ObjectReadOperation& op, bufferlist* obl, int* prval) {
  bufferlist in;
  // 服务端从目标对象读取布局，无需附加查询参数。
  op.exec(method::get_capacity, in, obl, prval);
}

// 同步统计查询在执行成功后复用双字段解析，执行失败时跳过解码。
#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_2pc_queue_get_topic_stats(IoCtx& io_ctx, const std::string& queue_name, uint32_t& committed_entries, uint64_t& size) {
  bufferlist in, out;
  const auto r = io_ctx.exec(queue_name, method::get_topic_stats, in, out);
  if (r < 0 ) {
    return r;
  }

  return cls_2pc_queue_get_topic_stats_result(out, committed_entries, size);
}
#endif

// optionally async method for getting number of commited entries and size (bytes)
// after answer is received, call cls_2pc_queue_get_topic_stats_result() to parse the results
// 组装一次读取当前队列占用和条数的请求。
void cls_2pc_queue_get_topic_stats(ObjectReadOperation& op, bufferlist* obl, int* prval) {
  bufferlist in;
  // 输出在操作完成后交给统计解析函数。
  op.exec(method::get_topic_stats, in, obl, prval);
}


// 从写操作返回的数据中取出后续提交或撤销所需的编号。
int cls_2pc_queue_reserve_result(const bufferlist& bl, cls_2pc_reservation::id_t& res_id) {
  cls_2pc_queue_reserve_ret op_ret;
  auto iter = bl.cbegin();
  try {
    // 编号封装在预留响应中，不能把方法返回码当成编号。
    decode(op_ret, iter);
  } catch (buffer::error& err) {
    // 回包损坏无法据此判断服务端是否仍保有预留。
    return -EIO;
  }
  // 成功解码才替换调用方持有的编号。
  res_id = op_ret.id;

  return 0;
}

// 同步申请在本函数内执行写操作并等待编号回包。
int cls_2pc_queue_reserve(IoCtx& io_ctx, const std::string& queue_name,
        uint64_t res_size, uint32_t entries, cls_2pc_reservation::id_t& res_id) {
  bufferlist in, out;
  cls_2pc_queue_reserve_op reserve_op;
  // 分开传递载荷字节数与用于计算额外开销的条数。
  reserve_op.size = res_size;
  reserve_op.entries = entries;

  // 将预算编码为对象类识别的预留请求。
  encode(reserve_op, in);
  int rval;
  ObjectWriteOperation op;
  // 分别接收子操作的结果数据和返回码。
  op.exec(method::reserve, in, &out, &rval);
  // 写操作启用返回向量才能取回服务端分配的编号。
  const auto r = io_ctx.operate(queue_name, &op, librados::OPERATION_RETURNVEC);

  // 此处按整体执行状态判断失败，没有单独检查子操作状态。
  if (r < 0) {
    return r;
  }
  
  // 只有解析成功才把编号交还调用方。
  return cls_2pc_queue_reserve_result(out, res_id);
}

// 为外部执行器组装预留请求，供 RGW 在目标分片上提交。
void cls_2pc_queue_reserve(ObjectWriteOperation& op, uint64_t res_size, 
    uint32_t entries, bufferlist* obl, int* prval) {
  bufferlist in;
  cls_2pc_queue_reserve_op reserve_op;
  // 预算不含记录头，服务端按预计条数另加。
  reserve_op.size = res_size;
  reserve_op.entries = entries;
  // 将两项预算放入同一份请求。
  encode(reserve_op, in);
  // 执行方需启用返回向量并在操作完成后读取输出。
  op.exec(method::reserve, in, obl, prval);
}

// 将预留编号与待提交的有序批次封装成写操作。
void cls_2pc_queue_commit(ObjectWriteOperation& op, std::vector<bufferlist> bl_data_vec, 
        cls_2pc_reservation::id_t res_id) {
  bufferlist in;
  cls_2pc_queue_commit_op commit_op;
  // 编号必须来自执行此操作的同一队列。
  commit_op.id = res_id;
  // 接管按值传入的向量，保留每个条目的缓冲区边界。
  commit_op.bl_data_vec = std::move(bl_data_vec);
  // 编码后请求中已包含本批实际载荷。
  encode(commit_op, in);
  // RGW 随后异步提交，最终执行错误由完成回调读取。
  op.exec(method::commit, in);
}

// 按编号构造撤销操作，不向队列追加数据。
void cls_2pc_queue_abort(ObjectWriteOperation& op, cls_2pc_reservation::id_t res_id) {
  bufferlist in;
  cls_2pc_queue_abort_op abort_op;
  // 无需重报预算，服务端按原预留归还空间。
  abort_op.id = res_id;
  // 将编号打包为独立的撤销请求。
  encode(abort_op, in);
  // 调用方仍需执行写操作并检查结果。
  op.exec(method::abort, in);
}

// 完整解析一页条目后一起交付截断标志和下一游标。
int cls_2pc_queue_list_entries_result(const bufferlist& bl, std::vector<cls_queue_entry>& entries,
                            bool *truncated, std::string& next_marker) {
  cls_queue_list_ret ret;
  auto iter = bl.cbegin();
  try {
    // 从通用队列的分页响应中恢复条目及边界。
    decode(ret, iter);
  } catch (buffer::error& err) {
    // 解码失败时保留原分页位置，避免跳过未交付的条目。
    return -EIO;
  }

  // 将本页移交调用方，替换此前保存的条目。
  entries = std::move(ret.entries);
  // 成功路径直接写入该指针，调用方必须提供有效地址。
  *truncated = ret.is_truncated;

  // 即使已到队尾也返回边界，便于移除已消费的前缀。
  next_marker = std::move(ret.next_marker);

  return 0;
}

// 同步分页把起点和条数上限直接发给目标队列，执行失败时不解析页面。
#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_2pc_queue_list_entries(IoCtx& io_ctx,
                               const std::string& queue_name,
                               const std::string& marker, uint32_t max,
                               std::vector<cls_queue_entry>& entries,
                               bool *truncated, std::string& next_marker) {
  bufferlist in, out;
  cls_queue_list_op op;
  op.start_marker = marker;
  op.max = max;
  encode(op, in);

  const auto r  = io_ctx.exec(queue_name, method::list_entries, in, out);
  if (r < 0) {
    return r;
  }
  return cls_2pc_queue_list_entries_result(out, entries, truncated, next_marker);
}
#endif

// 将按游标读取一页的请求附到读操作。
void cls_2pc_queue_list_entries(ObjectReadOperation& op, const std::string& marker, uint32_t max, bufferlist* obl, int* prval) {
  bufferlist in;
  cls_queue_list_op list_op;
  // 起点为空时由服务端选取当前队首。
  list_op.start_marker = marker;
  list_op.max = max;
  // 复用通用队列的分页格式，不传预留编号。
  encode(list_op, in);

  // 保留本次枚举的独立回包供完成后解析。
  op.exec(method::list_entries, in, obl, prval);
}

// 写操作允许附带只读方法，枚举结果仍由调用方在操作完成后解析。
void cls_2pc_queue_list_entries(ObjectWriteOperation& op, const std::string& marker, uint32_t max, bufferlist* obl, int* prval) {
  bufferlist in;
  cls_queue_list_op list_op;
  // 游标与最大条数限定本次读取范围。
  list_op.start_marker = marker;
  list_op.max = max;
  // 与读操作重载共用同一种请求编码。
  encode(list_op, in);

  // 即使外层是写操作，枚举方法本身也不会删除条目。
  op.exec(method::list_entries, in, obl, prval);
}

// 解析整个队列的待提交预留快照。
int cls_2pc_queue_list_reservations_result(const bufferlist& bl, cls_2pc_reservations& reservations) {
  cls_2pc_queue_reservations_ret ret;
  auto iter = bl.cbegin();
  try {
    // 两处存储已在服务端合并，客户端只需解码一张表。
    decode(ret, iter);
  } catch (buffer::error& err) {
    // 不完整的映射不能用来判定某个编号是否存在。
    return -EIO;
  }

  // 用新快照替换旧表，已释放的编号不会残留。
  reservations = std::move(ret.reservations);

  return 0;
}

// 同步枚举直接执行无参调用，失败时透传错误并保留原表。
#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_2pc_queue_list_reservations(IoCtx& io_ctx, const std::string& queue_name, cls_2pc_reservations& reservations) {
  bufferlist in, out;

  const auto r = io_ctx.exec(queue_name, method::list_reservations, in, out);
  if (r < 0) {
    return r;
  }
  return cls_2pc_queue_list_reservations_result(out, reservations);
}
#endif

// 将全量预留枚举附到读操作。
void cls_2pc_queue_list_reservations(ObjectReadOperation& op, bufferlist* obl, int* prval) {
  bufferlist in;

  // 不指定游标，结果缓冲区接收整张编号表。
  op.exec(method::list_reservations, in, obl, prval);
}

// 构造按游标删除队首前缀的请求。
void cls_2pc_queue_remove_entries(ObjectWriteOperation& op, const std::string& end_marker, uint64_t entries_to_remove) {
  bufferlist in;
  cls_2pc_queue_remove_op rem_op;
  // 游标决定实际移除区间，条数只用于记账。
  rem_op.end_marker = end_marker;
  // 接口接受六十四位计数，赋给三十二位协议字段时高位会丢失。
  rem_op.entries_to_remove = entries_to_remove;
  // 第二版请求同时携带边界和可选计数。
  encode(rem_op, in);
  // RGW 在同一操作中先断言独占锁归属，再执行删除。
  op.exec(method::remove_entries, in);
}

// 请求按调用方选定的截止时刻清理未完成的预留。
void cls_2pc_queue_expire_reservations(librados::ObjectWriteOperation& op, ceph::coarse_real_time stale_time) {
  bufferlist in;
  cls_2pc_queue_expire_op expire_op;
  // RGW 已从当前时间扣除允许的存活时长。
  expire_op.stale_time = stale_time;
  // 将绝对时间编码到清理请求中。
  encode(expire_op, in);
  // 独占锁归属由 RGW 在同一写操作的前置断言中检查。
  op.exec(method::expire_reservations, in);
}

