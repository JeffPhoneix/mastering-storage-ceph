#pragma once

// 对象类的协议名称须与注册入口及 ClassId 中的字符串一致。
#define TPC_QUEUE_CLASS "2pc_queue"

// 在目标对象上创建带预留区的环形队列。
#define TPC_QUEUE_INIT "2pc_queue_init"
// 查询扣除队头后的数据区总容量。
#define TPC_QUEUE_GET_CAPACITY "2pc_queue_get_capacity"
// 读取已提交条数和环形数据占用。
#define TPC_QUEUE_GET_TOPIC_STATS "2pc_queue_get_topic_stats"
// 申请空间并在写操作回包中返回编号。
#define TPC_QUEUE_RESERVE "2pc_queue_reserve"
// 按预留编号提交一批条目。
#define TPC_QUEUE_COMMIT "2pc_queue_commit"
// 取消尚未兑现的预留。
#define TPC_QUEUE_ABORT "2pc_queue_abort"
// 合并列出队头和扩展属性中的预留。
#define TPC_QUEUE_LIST_RESERVATIONS "2pc_queue_list_reservations"
// 按游标分页读取已入队的数据。
#define TPC_QUEUE_LIST_ENTRIES "2pc_queue_list_entries"
// 将队首推进到指定的保留边界。
#define TPC_QUEUE_REMOVE_ENTRIES "2pc_queue_remove_entries"
// 按创建时间批量回收过期预留。
#define TPC_QUEUE_EXPIRE_RESERVATIONS "2pc_queue_expire_reservations"

