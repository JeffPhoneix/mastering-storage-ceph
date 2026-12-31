#ifndef CEPH_CLS_QUEUE_CONSTS_H
#define CEPH_CLS_QUEUE_CONSTS_H

// 客户端和服务端共用的对象类名，决定 OSD 查找哪个类。
#define QUEUE_CLASS "queue"

// 建队请求用此名称定位初始化入口。
#define QUEUE_INIT "queue_init"
// 容量查询使用独立的只读方法名。
#define QUEUE_GET_CAPACITY "queue_get_capacity"
// 整个负载向量共用一次入队调用。
#define QUEUE_ENQUEUE "queue_enqueue"
// 按条数和按终点列举共用此方法名。
#define QUEUE_LIST_ENTRIES "queue_list_entries"
// 按标记删除队首前缀的线上方法名。
#define QUEUE_REMOVE_ENTRIES "queue_remove_entries"

#endif