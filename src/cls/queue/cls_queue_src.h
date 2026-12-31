#ifndef CEPH_CLS_QUEUE_SRC_H
#define CEPH_CLS_QUEUE_SRC_H

#include "objclass/objclass.h"
#include "cls/queue/cls_queue_types.h"
#include "cls/queue/cls_queue_ops.h"

// 将队头编码后写到对象偏移零，超出预留区时返回参数错误。
int queue_write_head(cls_method_context_t hctx, cls_queue_head& head);
// 读取并校验对象头，空内容和格式错误均可返回负的 EINVAL。
int queue_read_head(cls_method_context_t hctx, cls_queue_head& head);
// 读头返回 -EINVAL 时初始化布局，已有有效队头则返回重复创建错误。
int queue_init(cls_method_context_t hctx, const cls_queue_init_op& op);
// 从持久化布局计算数据区容量，结果不扣除已有记录。
int queue_get_capacity(cls_method_context_t hctx, cls_queue_get_capacity_ret& op_ret);
// 消耗请求中的负载缓冲区并更新内存队尾，调用者负责回写队头。
int queue_enqueue(cls_method_context_t hctx, cls_queue_enqueue_op& op, cls_queue_head& head);
// 扫描给定队头所描述的环形区，向结果追加记录并设置续读状态。
int queue_list_entries(cls_method_context_t hctx, const cls_queue_list_op& op, cls_queue_list_ret& op_ret, cls_queue_head& head);
// 清零排他终点之前的队首区间，成功后由调用者持久化新队首。
int queue_remove_entries(cls_method_context_t hctx, const cls_queue_remove_op& op, cls_queue_head& head);

#endif /* CEPH_CLS_QUEUE_SRC_H */
