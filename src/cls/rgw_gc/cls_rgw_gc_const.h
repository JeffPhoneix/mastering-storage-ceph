// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

// 客户端构造类调用与服务端注册共用这个对象类名。
#define RGW_GC_CLASS "rgw_gc"

// 初始化方法在分片对象上建立环形队列头。
#define RGW_GC_QUEUE_INIT "rgw_gc_queue_init"
// 入队方法接收对象链及相对等待秒数。
#define RGW_GC_QUEUE_ENQUEUE "rgw_gc_queue_enqueue"
// 列举方法返回过滤后的对象链和续读信息。
#define RGW_GC_QUEUE_LIST_ENTRIES "rgw_gc_queue_list_entries"
// 移除方法按条数确定要清理的队首范围。
#define RGW_GC_QUEUE_REMOVE_ENTRIES "rgw_gc_queue_remove_entries"
// 客户端的延期请求使用这个更新方法名。
#define RGW_GC_QUEUE_UPDATE_ENTRY "rgw_gc_queue_update_entry"
