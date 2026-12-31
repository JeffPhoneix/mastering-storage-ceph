// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/journal/Utils.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/journal/Types.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::journal::"

namespace librbd {
namespace journal {
namespace util {

// 新分配和查询所得的标签共用同一套属主与前驱解码规则。
int C_DecodeTag::decode(bufferlist::const_iterator *it, TagData *tag_data) {
  try {
    using ceph::decode;
    // 直接写入调用方的结构，游标随字段依次前移。
    decode(*tag_data, *it);
  // 缓冲区截断等解码异常统一报告为标签数据损坏。
  } catch (const buffer::error &err) {
    return -EBADMSG;
  }
  return 0;
}

// 在分配回调中把底层标签转换成 Journal 的当前标签状态。
int C_DecodeTag::process(int r) {
  // 底层分配失败时原样返回，避免使用未填充的标签。
  if (r < 0) {
    lderr(cct) << "C_DecodeTag: " << this << " " << __func__ << ": "
               << "failed to allocate tag: " << cpp_strerror(r)
      	 << dendl;
    return r;
  }

  // 与 Journal 查询属主和编号共用互斥锁，阻止读取者在更新中途插入。
  std::lock_guard locker{*lock};
  // 编号来自标签头，先于负载解码写入。
  *tag_tid = tag.tid;

  auto data_it = tag.data.cbegin();
  // 从负载起点读取镜像属主和前驱提交位置。
  r = decode(&data_it, tag_data);
  // 失败时不会回滚编号或已解出的字段，返回错误并由作用域释放锁。
  if (r < 0) {
    lderr(cct) << "C_DecodeTag: " << this << " " << __func__ << ": "
               << "failed to decode allocated tag" << dendl;
    return r;
  }

  ldout(cct, 20) << "C_DecodeTag: " << this << " " << __func__ << ": "
                 << "allocated journal tag: "
                 << "tid=" << tag.tid << ", "
                 << "data=" << *tag_data << dendl;
  return 0;
}

// 打开或刷新日志只取本次查询中最新的标签。
int C_DecodeTags::process(int r) {
  // 先传递查询错误，以免将失败误报成列表为空。
  if (r < 0) {
    lderr(cct) << "C_DecodeTags: " << this << " " << __func__ << ": "
               << "failed to retrieve journal tags: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 查询成功也可能没有匹配的标签，此时没有可供判断属主的记录。
  if (tags.empty()) {
    lderr(cct) << "C_DecodeTags: " << this << " " << __func__ << ": "
               << "no journal tags retrieved" << dendl;
    return -ENOENT;
  }

  // 只在写回结果期间持锁，返回后再由完成入口通知调用方。
  std::lock_guard locker{*lock};
  // 按返回顺序取末项，编号与负载必须来自同一个标签。
  *tag_tid = tags.back().tid;
  auto data_it = tags.back().data.cbegin();
  // 复用单个标签的格式解析，不逐个回放历史标签。
  r = C_DecodeTag::decode(&data_it, tag_data);
  // 最新项损坏就报告失败，不能退用旧标签推断当前属主。
  if (r < 0) {
    lderr(cct) << "C_DecodeTags: " << this << " " << __func__ << ": "
               << "failed to decode journal tag" << dendl;
    return r;
  }

  ldout(cct, 20) << "C_DecodeTags: " << this << " " << __func__ << ": "
                 << "most recent journal tag: "
                 << "tid=" << *tag_tid << ", "
                 << "data=" << *tag_data << dendl;
  return 0;
}

} // namespace util
} // namespace journal
} // namespace librbd
