// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_gc_log.h"

#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw_gc/cls_rgw_gc_client.h"
#include "cls/version/cls_version_client.h"


// 将分片格式切换的前提、队列初始化和版本发布放进同一次对象写。
void gc_log_init2(librados::ObjectWriteOperation& op,
                  uint64_t max_size, uint64_t max_deferred)
{
  // 默认版本零代表尚未发布新版队列。
  obj_version objv; // objv.ver = 0
  // 只有仍处于旧版本的分片才能执行后续初始化。
  cls_version_check(op, objv, VER_COND_EQ);
  // 分别传入队列字节容量和可延后记录数上限。
  cls_rgw_gc_queue_init(op, max_size, max_deferred);
  // 在同一操作末尾发布版本一，后续入队据此选择格式。
  objv.ver = 1;
  cls_version_set(op, objv);
}

// 为旧索引拼装带版本约束的登记操作，实际提交由调用方负责。
void gc_log_enqueue1(librados::ObjectWriteOperation& op,
                     uint32_t expiration, cls_rgw_gc_obj_info& info)
{
  obj_version objv; // objv.ver = 0
  // 阻止这条旧版写路径在格式切换后继续登记。
  cls_version_check(op, objv, VER_COND_EQ);
  // 将按秒给出的等待期与对象链一起交给旧索引。
  cls_rgw_gc_set_entry(op, expiration, info);
}

// 拼装新版入队操作，让版本不匹配的结果返回给发送方。
void gc_log_enqueue2(librados::ObjectWriteOperation& op,
                     uint32_t expiration, const cls_rgw_gc_obj_info& info)
{
  obj_version objv;
  // 新队列只接受已初始化为版本一的分片。
  objv.ver = 1;
  cls_version_check(op, objv, VER_COND_EQ);
  // 由队列按等待秒数计算回收时间，调用者仍需提交整个操作。
  cls_rgw_gc_queue_enqueue(op, expiration, info);
}

// 为旧格式按标签延后已有记录的回收时间。
void gc_log_defer1(librados::ObjectWriteOperation& op,
                   uint32_t expiration, const cls_rgw_gc_obj_info& info)
{
  obj_version objv; // objv.ver = 0
  // 先检查分片仍使用旧格式，再允许改写索引。
  cls_version_check(op, objv, VER_COND_EQ);
  // 旧记录已有对象链，定位时只传标签。
  cls_rgw_gc_defer_entry(op, expiration, info.tag);
}

// 为新版队列拼装延期和清除旧记录的组合写。
void gc_log_defer2(librados::ObjectWriteOperation& op,
                   uint32_t expiration, const cls_rgw_gc_obj_info& info)
{
  obj_version objv;
  objv.ver = 1;
  // 版本检查同时约束后面的队列更新与旧索引删除。
  cls_version_check(op, objv, VER_COND_EQ);
  // 队列延期携带完整记录，以便保留对象链。
  cls_rgw_gc_queue_defer_entry(op, expiration, info);
  // TODO: conditional on whether omap is known to be empty
  // 即使未确认旧索引已清空，也在同一写操作中移除同标签旧项。
  cls_rgw_gc_remove(op, {info.tag});
}
