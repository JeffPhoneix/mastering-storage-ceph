#ifndef CEPH_CLS_QUEUE_CLIENT_H
#define CEPH_CLS_QUEUE_CLIENT_H

#include "include/rados/librados.hpp"
#include "cls/queue/cls_queue_types.h"
#include "cls_queue_ops.h"
#include "common/ceph_time.h"

// 将初始化追加到写操作，size 为数据区字节数，提交时指定的对象决定队列身份。
void cls_queue_init(librados::ObjectWriteOperation& op, const std::string& queue_name, uint64_t size);
// 同步查询总容量，成功才覆盖 size，单位为字节。
int cls_queue_get_capacity(librados::IoCtx& io_ctx, const std::string& oid, uint64_t& size);
// 按向量顺序追加批量入队操作，通用队列未使用 expiration_secs。
void cls_queue_enqueue(librados::ObjectWriteOperation& op, uint32_t expiration_secs, std::vector<bufferlist> bl_data_vec);
// 从指定记录开始按条数分页，空标记从队首开始，truncated 必须可写。
int cls_queue_list_entries(librados::IoCtx& io_ctx, const std::string& oid, const std::string& marker, uint32_t max,
                    std::vector<cls_queue_entry>& entries, bool *truncated, std::string& next_marker);
// 按起止标记列举，命中终点时保留该条供续读，truncated 必须可写。
int cls_queue_list_entries(librados::IoCtx& io_ctx, const std::string& oid, const std::string& marker, const std::string& end_marker,
                           std::vector<cls_queue_entry>& entries, bool *truncated, std::string& next_marker);
// 追加删除队首前缀的操作，可传入已消费页的 next_marker 作为排他终点。
void cls_queue_remove_entries(librados::ObjectWriteOperation& op, const std::string& end_marker);

#endif
