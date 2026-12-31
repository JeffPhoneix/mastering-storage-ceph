// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "cls/timeindex/cls_timeindex_ops.h"
#include "cls/timeindex/cls_timeindex_client.h"
#include "include/compat.h"

using namespace cls::timeindex;

// 将整批条目封装为一次类方法调用，以便服务端跟踪批内重复的扩展名。
void cls_timeindex_add(
  librados::ObjectWriteOperation& op,
  const std::list<cls_timeindex_entry>& entries)
{
  librados::bufferlist in;
  cls_timeindex_add_op call;
  // 保留输入顺序，服务端按此顺序替换同名条目。
  call.entries = entries;

  // 把条目列表编码为服务端 add 接受的请求体。
  encode(call, in);
  // 只向写操作追加调用，目标对象和提交时机由调用者决定。
  op.exec(method::add, in);
}

// 将单条记录装入与批量写入相同的请求结构。
void cls_timeindex_add(
  librados::ObjectWriteOperation& op,
  const cls_timeindex_entry& entry)
{
  librados::bufferlist in;
  cls_timeindex_add_op call;
  // 单项也按列表传输，服务端无需区分重载。
  call.entries.push_back(entry);

  // 序列化包含一项的请求，供对象类统一解码。
  encode(call, in);
  // 追加不带结果载荷的写调用，错误由提交该操作的调用方接收。
  op.exec(method::add, in);
}

// 组装可复用于单条和批量写入的记录，不访问对象存储。
void cls_timeindex_add_prepare_entry(
  cls_timeindex_entry& entry,
  const utime_t& key_timestamp,
  const std::string& key_ext,
  const librados::bufferlist& bl)
{
  // 保留传入时间的精度，生成微秒键的步骤在服务端。
  entry.key_ts = key_timestamp;
  // 非空后缀同时用于定位同一对象中上一次写入的主键。
  entry.key_ext = key_ext;
  // 载荷已经由业务方编码，时间索引无需解释其内部格式。
  entry.value = bl;
}

// 将时间、后缀和载荷转换为单条写请求。
void cls_timeindex_add(
  librados::ObjectWriteOperation& op,
  const utime_t& key_timestamp,
  const std::string& key_ext,
  const librados::bufferlist& bl)
{
  cls_timeindex_entry entry;
  // RGW 由此把到期时间和对象标识与已编码的过期提示放在一起。
  cls_timeindex_add_prepare_entry(entry, key_timestamp, key_ext, bl);
  // 复用单条重载向调用方的写操作追加一次 add。
  cls_timeindex_add(op, entry);
}

// 构造一轮清理请求，重复提交由外层控制。
void cls_timeindex_trim(
  librados::ObjectWriteOperation& op,
  const utime_t& from_time,
  const utime_t& to_time,
  const std::string& from_marker,
  const std::string& to_marker)
{
  librados::bufferlist in;
  cls_timeindex_trim_op call;
  // 保留两个时间端点，服务端在对应游标为空时使用它们。
  call.from_time = from_time;
  call.to_time = to_time;
  // 两端游标分别覆盖对应时间，起点排除，终点按前缀包含。
  call.from_marker = from_marker;
  call.to_marker = to_marker;

  // 按协议先编码两个时间，再编码两个游标。
  encode(call, in);

  // 这里只追加一次 trim，RGW 在自己的循环中提交并检查结果。
  op.exec(method::trim, in);
}

// 在指定对象上同步重复清理，直到服务端确认本轮没有删除。
int cls_timeindex_trim(
  librados::IoCtx& io_ctx,
  const std::string& oid,
  const utime_t& from_time,
  const utime_t& to_time,
  const std::string& from_marker,
  const std::string& to_marker)
{
  bool done = false;

  // 每轮创建独立写操作，避免重复携带前一轮的类调用。
  do {
    librados::ObjectWriteOperation op;
    // 复用原范围，前一轮已删除的键不会再占用本轮扫描名额。
    cls_timeindex_trim(op, from_time, to_time, from_marker, to_marker);
    // 等待该对象操作返回，再决定是否需要下一轮。
    int r = io_ctx.operate(oid, &op);

    // 服务端用 ENODATA 表示没有可删项，在此转换为整体成功。
    if (r == -ENODATA)
      done = true;
    // 其他负值立即返回，之前成功的轮次不会随本轮撤销。
    else if (r < 0)
      return r;
  // 本轮成功删除过条目时继续，最后一批也要再查一次。
  } while (!done);

  return 0;
}

// 组装一页读请求并挂接回调，结果在操作完成时写入调用方提供的存储。
void cls_timeindex_list(
  librados::ObjectReadOperation& op,
  const utime_t& from,
  const utime_t& to,
  const std::string& in_marker,
  const int max_entries,
  std::list<cls_timeindex_entry>& entries,
  std::string *out_marker,
  bool *truncated)
{
  librados::bufferlist in;
  cls_timeindex_list_op call;
  // 两端时间同时参与上界判断，即使续读时也要传入。
  call.from_time = from;
  call.to_time = to;
  // 续页传回上一页的原始主键，避免从返回时间重建位置。
  call.marker = in_marker;
  // 传递期望条数，实际扫描量还受服务端和 OSD 限制。
  call.max_entries = max_entries;

  // 将分页条件编码为只读类方法的输入。
  encode(call, in);

  // librados 完成时调用并删除回调对象，三个输出位置仍归调用方所有。
  op.exec(method::list, in,
          new TimeindexListCtx(&entries, out_marker, truncated));
}
