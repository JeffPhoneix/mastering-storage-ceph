// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "cls/log/cls_log_ops.h"
#include "include/rados/librados.hpp"
#include "include/compat.h"


using std::vector;
using std::string;

using ceph::bufferlist;

using namespace librados;
using namespace cls::log;


// 将整批条目封装成一次追加调用，实际提交由持有写操作的调用方负责。
void cls_log_add(librados::ObjectWriteOperation& op, vector<cls::log::entry>& entries, bool monotonic_inc)
{
  bufferlist in;
  cls::log::ops::add_op call;
  // 这里只复制条目，形参 monotonic_inc 未赋给请求，传入 false 仍会编码默认的 true。
  call.entries = entries;
  // 编码的是当前副本，服务端生成的 ID 不会写回原向量。
  encode(call, in);
  // 把带读写标签的类方法加入操作，RGW 随后可同步或异步提交。
  op.exec(method::add, in);
}

// 单条记录沿用批量协议，保留调用方已经填写的 ID。
void cls_log_add(librados::ObjectWriteOperation& op, cls::log::entry& entry)
{
  bufferlist in;
  cls::log::ops::add_op call;
  // 仅放入这一条记录，索引时间策略沿用请求默认值。
  call.entries.push_back(entry);
  // 在局部请求销毁前将条目序列化。
  encode(call, in);
  // 追加方法只返回状态，无需为条目分配结果回调。
  op.exec(method::add, in);
}

// 填写事件内容供单条追加或批量收集复用，不改动已有 ID。
void cls_log_add_prepare_entry(cls::log::entry& entry, ceph::real_time timestamp,
			       const string& section, const string& name, bufferlist& bl)
{
  // 保存事件本身的时间，生成索引时才会考虑历史最大时间。
  entry.timestamp = timestamp;
  // 业务分类和名称随条目保存，不参与自动键的拼接。
  entry.section = section;
  entry.name = name;
  // 将上层已编码的内容作为不透明载荷保留。
  entry.data = bl;
}

// 将分散的事件参数组装成一条由服务端分配键的记录。
void cls_log_add(librados::ObjectWriteOperation& op, ceph::real_time timestamp,
                 const string& section, const string& name, bufferlist& bl)
{
  // 新建条目的 ID 为空，避免沿用其他事件的键。
  cls::log::entry entry;

  // 先填写事件字段，以便复用接收完整条目的重载。
  cls_log_add_prepare_entry(entry, timestamp, section, name, bl);
  // 只把追加请求放入传入的写操作。
  cls_log_add(op, entry);
}

// 构造一轮范围裁剪，是否重复提交由外层调用方决定。
void cls_log_trim(librados::ObjectWriteOperation& op, ceph::real_time from_time,
		  ceph::real_time to_time, const string& from_marker, const string& to_marker)
{
  bufferlist in;
  cls::log::ops::trim_op call;
  // 即使提供标记也发送两个时间，服务端按端点分别选择。
  call.from_time = from_time;
  call.to_time = to_time;
  // 非空起始标记本身保留，非空结束标记本身删除。
  call.from_marker = from_marker;
  call.to_marker = to_marker;
  // 按第二版格式把标记放在两个时间之后。
  encode(call, in);
  // 此处没有完成回调，裁剪结果随外层写操作返回。
  op.exec(method::trim, in);
}

// 对同一对象同步重复裁剪，直到服务端明确报告范围已空。
int cls_log_trim(librados::IoCtx& io_ctx, const string& oid,
		 ceph::real_time from_time, ceph::real_time to_time,
                 const string& from_marker, const string& to_marker)
{
  bool done = false;

  // 每轮创建独立写操作，避免将上一轮的类调用再次累加。
  do {
    ObjectWriteOperation op;

    // 保持原边界，由服务端重新定位尚未删除的首键。
    cls_log_trim(op, from_time, to_time, from_marker, to_marker);

    // 等待本轮操作返回后再决定是否继续。
    int r = io_ctx.operate(oid, &op);
    // 只有无数据才表示循环完成，对外将其转换为成功。
    if (r == -ENODATA)
      done = true;
    // 其他错误立即交还调用方，已成功的前几轮不会因此撤销。
    else if (r < 0)
      return r;

  // 返回零仍要再发一轮，以确认范围已空。
  } while (!done);


  return 0;
}

// 持有调用方的输出地址，等列举子操作完成后再解码整页。
class LogListCtx : public ObjectOperationCompletion {
  // 借用结果向量，成功时用新页替换原内容。
  vector<cls::log::entry>* entries;
  // 可选的续读位置，接收服务端最后检查的键。
  string *marker;
  // 可选的截断标志，即使条目不足一页也可能为真。
  bool *truncated;
public:
  // 只保存地址，调用方需让对应存储持续到回调结束。
  LogListCtx(vector<cls::log::entry> *_entries, string *_marker, bool *_truncated) :
    entries(_entries), marker(_marker), truncated(_truncated) {}
  // 由 librados 传入该子操作的返回码和应答缓冲区。
  void handle_completion(int r, bufferlist& outbl) override {
    // 负返回码时跳过解码，保留调用方原有输出。
    if (r >= 0) {
      cls::log::ops::list_ret ret;
      try {
        auto iter = outbl.cbegin();
        // 先完整解码到局部结果，避免损坏的应答只更新部分输出。
        decode(ret, iter);
        // 有接收向量时移交整页条目，避免逐条复制载荷。
        if (entries)
          *entries = std::move(ret.entries);
        // 调用方需要时才写入是否还有下一页。
        if (truncated)
          *truncated = ret.truncated;
        // 独立回填扫描标记，不能从返回条数推算续读位置。
        if (marker)
          *marker = std::move(ret.marker);
      // 解码失败时不更新输出，此回调也不会把异常转成操作错误码。
      } catch (ceph::buffer::error& err) {
        // nothing we can do about it atm
      }
    }
  }
};

// 把分页参数和一次性结果回调一起挂到读操作上。
void cls_log_list(librados::ObjectReadOperation& op, ceph::real_time from,
		  ceph::real_time to, const string& in_marker, int max_entries,
		  vector<cls::log::entry>& entries,
                  string *out_marker, bool *truncated)
{
  bufferlist inbl;
  cls::log::ops::list_op call;
  // 起始时间还参与上界判断，因此续页时也要传递。
  call.from_time = from;
  call.to_time = to;
  // 请求中保存输入标记的副本，回调稍后才写输出标记。
  call.marker = in_marker;
  // 原样传送条数限制，零值和超限值由对象类处理。
  call.max_entries = max_entries;

  // 将本页查询条件编码到类方法输入缓冲区。
  encode(call, inbl);

  // librados 在调用完成处理函数后删除回调对象，输出容器仍归调用方。
  op.exec(method::list, inbl, new LogListCtx(&entries, out_marker, truncated));
}

// 将查询应答中的历史上界交还调用方。
class LogInfoCtx : public ObjectOperationCompletion {
  // 借用可空的头指针，异步提交时目标需存活到完成。
  cls::log::header* header;
public:
  // 构造时只记录地址，不预先清空已有头。
  explicit LogInfoCtx(cls::log::header *_header) : header(_header) {}
  // 由读操作完成路径交付状态和编码后的查询结果。
  void handle_completion(int r, bufferlist& outbl) override {
    // 操作失败时不能用默认值覆盖原头。
    if (r >= 0) {
      cls::log::ops::info_ret ret;
      try {
        auto iter = outbl.cbegin();
        // 先解开应答外层，再由嵌套的头解码两个上界。
        decode(ret, iter);
        // 仅在提供目标时复制完整的头。
        if (header)
	  *header = ret.header;
      // 解码异常被忽略，调用方原值保留且操作状态不变。
      } catch (ceph::buffer::error& err) {
        // nothing we can do about it atm
      }
    }
  }
};

// 构造只读的头查询，结果要等外层操作完成后才能使用。
void cls_log_info(librados::ObjectReadOperation& op, cls::log::header *header)
{
  bufferlist inbl;
  cls::log::ops::info_op call;

  // 无业务参数的请求仍需编码版本和长度。
  encode(call, inbl);

  // 将回调交由 librados 在完成后释放，头本身不会随回调销毁。
  op.exec(method::info, inbl, new LogInfoCtx(header));
}
