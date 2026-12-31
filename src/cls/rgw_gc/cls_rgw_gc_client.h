// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "include/rados/librados.hpp"

#include "common/ceph_time.h"

#include "cls/queue/cls_queue_ops.h"
#include "cls/rgw/cls_rgw_types.h"
#include "cls/rgw_gc/cls_rgw_gc_types.h"

// 按数据区字节数和延期标签上限构造初始化请求，由调用方提交到目标分片。
void cls_rgw_gc_queue_init(librados::ObjectWriteOperation& op, uint64_t size, uint64_t num_deferred_entries);
// 同步查询指定对象的数据区总字节数，成功才改写 size。
int cls_rgw_gc_queue_get_capacity(librados::IoCtx& io_ctx, const std::string& oid, uint64_t& size);
// 追加一条对象链，等待秒数由服务端从执行入队时算起。
void cls_rgw_gc_queue_enqueue(librados::ObjectWriteOperation& op, uint32_t expiration_secs, const cls_rgw_gc_obj_info& info);
// 从指定游标同步列举，空游标从队首开始，成功时替换结果并由 truncated 指示是否续读。
int cls_rgw_gc_queue_list_entries(librados::IoCtx& io_ctx, const std::string& oid, const std::string& marker, uint32_t max, bool expired_only,
				  std::list<cls_rgw_gc_obj_info>& entries, bool& truncated, std::string& next_marker);
// 追加按有效条数移除队首的请求，传零会采用默认批量。
void cls_rgw_gc_queue_remove_entries(librados::ObjectWriteOperation& op, uint32_t num_entries);
// 追加按标签更新延期时间的请求，调用方仍需提交写操作并检查配额错误。
void cls_rgw_gc_queue_defer_entry(librados::ObjectWriteOperation& op, uint32_t expiration_secs, const cls_rgw_gc_obj_info& info);
