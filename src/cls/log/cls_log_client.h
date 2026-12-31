// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_LOG_CLIENT_H
#define CEPH_CLS_LOG_CLIENT_H

#include "include/rados/librados_fwd.hpp"
#include "cls_log_types.h"

/*
 * log objclass
 */

// 填充时间、业务分类、名称和载荷，复用条目时原 ID 会保留。
void cls_log_add_prepare_entry(cls::log::entry& entry, ceph::real_time timestamp,
			       const std::string& section,
			       const std::string& name, ceph::buffer::list& bl);

// 追加一批记录到写操作，当前实现未传递单调开关，实际使用协议默认值。
void cls_log_add(librados::ObjectWriteOperation& op, std::vector<cls::log::entry>& entries, bool monotonic_inc);
// 追加一条完整记录，非空 ID 指定写入键，空 ID 由服务端生成且不回填。
void cls_log_add(librados::ObjectWriteOperation& op, cls::log::entry& entry);
// 直接用事件字段构造单条追加，调用方仍需提交写操作。
void cls_log_add(librados::ObjectWriteOperation& op, ceph::real_time timestamp,
                 const std::string& section, const std::string& name, ceph::buffer::list& bl);

// 从输入标记之后列举一页，结果向量和可选的标记、截断输出须存活至完成。
void cls_log_list(librados::ObjectReadOperation& op, ceph::real_time from,
		  ceph::real_time to, const std::string& in_marker,
		  int max_entries, std::vector<cls::log::entry>& entries,
                  std::string *out_marker, bool *truncated);

// 只组装一轮裁剪，非空标记分别覆盖对应时间，起始标记保留而终止标记删除。
void cls_log_trim(librados::ObjectWriteOperation& op, ceph::real_time from_time,
		  ceph::real_time to_time, const std::string& from_marker,
		  const std::string& to_marker);

// 下方同步重载重复提交至收到无数据并返回零，其他负值原样返回。
// these overloads which call io_ctx.operate() should not be called in the rgw.
// rgw_rados_operate() should be called after the overloads w/o calls to io_ctx.operate()
#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_log_trim(librados::IoCtx& io_ctx, const std::string& oid,
		 ceph::real_time from_time, ceph::real_time to_time,
                 const std::string& from_marker, const std::string& to_marker);
#endif

// 追加头查询，调用方提供的非空输出地址须保持有效直到读操作完成。
void cls_log_info(librados::ObjectReadOperation& op, cls::log::header* header);

#endif
