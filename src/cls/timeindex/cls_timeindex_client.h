// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_TIMEINDEX_CLIENT_H
#define CEPH_CLS_TIMEINDEX_CLIENT_H

#include "include/rados/librados.hpp"

#include "cls_timeindex_ops.h"

/**
 * timeindex objclass
 */
// 保存调用方的输出地址，在类方法完成后将同一页的结果一起交回。
class TimeindexListCtx : public librados::ObjectOperationCompletion {
  // 有效条目写入此列表，成功时替换原内容。
  std::list<cls_timeindex_entry> *entries;
  // 可选的续读位置，保存原始时间主键。
  std::string *marker;
  // 可选的截断标志，供调用方决定是否继续列举。
  bool *truncated;

public:
  ///* ctor
  // 只借用输出地址，调用方须保持所选输出有效直到回调结束。
  TimeindexListCtx(
    std::list<cls_timeindex_entry> *_entries,
    std::string *_marker,
    bool *_truncated)
    : entries(_entries), marker(_marker), truncated(_truncated) {}

  ///* dtor
  // 回调由 librados 在完成处理后删除，不释放调用方的输出对象。
  ~TimeindexListCtx() {}

  // 仅在方法成功且整页解码成功后更新输出。
  void handle_completion(int r, ceph::buffer::list& bl) override {
    // 负返回码由外层操作传递，此处保留调用方原有数据。
    if (r >= 0) {
      cls_timeindex_list_ret ret;
      try {
        auto iter = bl.cbegin();
        // 先解到临时结果，避免应答缺字段时只更新部分输出。
        decode(ret, iter);
        // 请求接收条目时覆盖上一页，跨页汇总由调用方负责。
        if (entries)
          *entries = ret.entries;
        // 允许忽略截断标志，不能仅凭返回条数判断是否还有候选键。
        if (truncated)
          *truncated = ret.truncated;
        // 续读位置可独立接收，最后扫描的键未必对应有效条目。
        if (marker)
          *marker = ret.marker;
      // 解码异常被吞掉，回调没有向外层返回新错误码的途径。
      } catch (ceph::buffer::error& err) {
        // nothing we can do about it atm
      }
    }
  }
};

// 填充一条待写记录，可先累积多条再一次提交。
void cls_timeindex_add_prepare_entry(
  cls_timeindex_entry& entry,
  const utime_t& key_timestamp,
  const std::string& key_ext,
  const ceph::buffer::list& bl);

// 将有序列表追加为一次写调用，同批重复的非空扩展名以后项为准。
void cls_timeindex_add(
  librados::ObjectWriteOperation& op,
  const std::list<cls_timeindex_entry>& entry);

// 将一条已组装记录追加到写操作，调用方负责提交。
void cls_timeindex_add(
  librados::ObjectWriteOperation& op,
  const cls_timeindex_entry& entry);

// 用时间和名称构造主键所需字段，载荷由业务方预先编码。
void cls_timeindex_add(
  librados::ObjectWriteOperation& op,
  const utime_t& timestamp,
  const std::string& name,
  const ceph::buffer::list& bl);

// 追加一页读取，非空输入游标指定排他起点，输出地址须保留到操作完成。
void cls_timeindex_list(
  librados::ObjectReadOperation& op,
  const utime_t& from,
  const utime_t& to,
  const std::string& in_marker,
  const int max_entries,
  std::list<cls_timeindex_entry>& entries,
  std::string *out_marker,
  bool *truncated);

// 追加一轮清理，返回零后仍需重复提交，直到收到 ENODATA。
void cls_timeindex_trim(
  librados::ObjectWriteOperation& op,
  const utime_t& from_time,
  const utime_t& to_time,
  const std::string& from_marker = std::string(),
  const std::string& to_marker = std::string());

// 同步重载自行提交并把清理终止信号转换为成功，RGW 另有提交循环。
// these overloads which call io_ctx.operate() should not be called in the rgw.
// rgw_rados_operate() should be called after the overloads w/o calls to io_ctx.operate()
#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_timeindex_trim(
  librados::IoCtx& io_ctx,
  const std::string& oid,
  const utime_t& from_time,
  const utime_t& to_time,
  const std::string& from_marker = std::string(),
  const std::string& to_marker = std::string());
#endif

#endif
