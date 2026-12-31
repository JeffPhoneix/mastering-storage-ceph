// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

// 客户端方法描述和服务端注册共用这个对象类名，方法名在该类内解析。
#define RGW_CLASS "rgw"

/* Special error code returned by cls bucket list operation if it was
 * unable to skip past enough not visible entries to return any
 * entries in the call. */
// 桶列表用此负值表示空页仍可推进，调用方须先解出新游标再继续。
constexpr int RGWBIAdvanceAndRetryError = -EFBIG;

/* bucket index */
// 初始化空分片的目录头，已有非空头时拒绝覆盖。
#define RGW_BUCKET_INIT_INDEX "bucket_init_index"
// 以独立方法名探测重分片日志能力，本版本共用原初始化实现。
#define RGW_BUCKET_INIT_INDEX2 "bucket_init_index2"

// 设置目录修正时判断待处理标签是否过期的秒数。
#define RGW_BUCKET_SET_TAG_TIMEOUT "bucket_set_tag_timeout"
// 读取目录头和一页可见条目，请求零条时只取头。
#define RGW_BUCKET_LIST "bucket_list"
// 同时返回原有目录头和按条目计算的目录头。
#define RGW_BUCKET_CHECK_INDEX "bucket_check_index"
// 将重算结果写回分片头。
#define RGW_BUCKET_REBUILD_INDEX "bucket_rebuild_index"
// 按对象类别覆盖统计或进行增减。
#define RGW_BUCKET_UPDATE_STATS "bucket_update_stats"
// 为待完成的目录修改登记标签。
#define RGW_BUCKET_PREPARE_OP "bucket_prepare_op"
// 匹配待处理标签并按版本决定应用修改或取消。
#define RGW_BUCKET_COMPLETE_OP "bucket_complete_op"
// 将版本实例或删除标记关联到对象逻辑头。
#define RGW_BUCKET_LINK_OLH "bucket_link_olh"
// 从版本索引解除实例链接并处理逻辑头变化。
#define RGW_BUCKET_UNLINK_INSTANCE "bucket_unlink_instance"
// 分页读取逻辑头中等待应用的变更记录。
#define RGW_BUCKET_READ_OLH_LOG "bucket_read_olh_log"
// 删除已处理到指定版本的逻辑头日志。
#define RGW_BUCKET_TRIM_OLH_LOG "bucket_trim_olh_log"
// 校验标签后移除对应逻辑头。
#define RGW_BUCKET_CLEAR_OLH "bucket_clear_olh"
// 从实例数据项刷新用于版本列举的独立条目。
#define RGW_BUCKET_REFRESH_INSTANCE "bucket_refresh_instance"

// 删除对象时可保留指定前缀的扩展属性。
#define RGW_OBJ_REMOVE "obj_remove"
// 将放置组版本写入指定扩展属性。
#define RGW_OBJ_STORE_PG_VER "obj_store_pg_ver"
// 按属性名前缀是否存在决定是否允许继续操作。
#define RGW_OBJ_CHECK_ATTRS_PREFIX "obj_check_attrs_prefix"
// 以对象修改时间作为复合操作的执行条件。
#define RGW_OBJ_CHECK_MTIME "obj_check_mtime"

// 按索引类型和对象键取一条底层记录。
#define RGW_BI_GET "bi_get"
// 直接写入单条索引记录，统计另行维护。
#define RGW_BI_PUT "bi_put"
// 批量写入索引并同步调整类别统计。
#define RGW_BI_PUT_ENTRIES "bi_put_entries"
// 列举原始索引记录或重分片日志，可看到不同于普通桶列表的内容。
#define RGW_BI_LIST "bi_list"

// 清理迁移期间记录的索引变更，空时返回 -ENODATA。
#define RGW_RESHARD_LOG_TRIM "reshard_log_trim"

// 读取供同步使用的桶索引日志页。
#define RGW_BI_LOG_LIST "bi_log_list"
// 按起止标记清理桶索引日志。
#define RGW_BI_LOG_TRIM "bi_log_trim"
// 让服务端核对并应用客户端提出的目录修正。
#define RGW_DIR_SUGGEST_CHANGES "dir_suggest_changes"

// 写入重新同步事件并解除停止状态。
#define RGW_BI_LOG_RESYNC "bi_log_resync"
// 记录停止事件并暂停后续同步日志记录。
#define RGW_BI_LOG_STOP "bi_log_stop"

/* usage logging */
// 合并一批用户和桶的用量记录。
#define RGW_USER_USAGE_LOG_ADD "user_usage_log_add"
// 读取指定时间段的用量汇总及续读位置。
#define RGW_USER_USAGE_LOG_READ "user_usage_log_read"
// 分批移除筛选范围内的用量记录。
#define RGW_USER_USAGE_LOG_TRIM "user_usage_log_trim"
// 清空整个用量日志对象的映射。
#define RGW_USAGE_LOG_CLEAR "usage_log_clear"

/* garbage collection */
// 为回收链建立标签和到期时间索引。
#define RGW_GC_SET_ENTRY "gc_set_entry"
// 按标签为已有回收链重设到期时间。
#define RGW_GC_DEFER_ENTRY "gc_defer_entry"
// 按到期顺序列举任务，可只取已过期的链。
#define RGW_GC_LIST "gc_list"
// 批量清理指定标签对应的回收记录。
#define RGW_GC_REMOVE "gc_remove"

/* lifecycle bucket list */
// 精确查询桶的生命周期进度。
#define RGW_LC_GET_ENTRY "lc_get_entry"
// 写入指定桶的处理状态。
#define RGW_LC_SET_ENTRY "lc_set_entry"
// 删除指定桶的生命周期记录。
#define RGW_LC_RM_ENTRY "lc_rm_entry"
// 获取给定键之后的首条记录。
#define RGW_LC_GET_NEXT_ENTRY "lc_get_next_entry"
// 保存生命周期分片的扫描进度。
#define RGW_LC_PUT_HEAD "lc_put_head"
// 读取分片共用的生命周期头。
#define RGW_LC_GET_HEAD "lc_get_head"
// 分页读取多个桶的生命周期条目。
#define RGW_LC_LIST_ENTRIES "lc_list_entries"

/* multipart */
// 更新分段信息并检查新数据前缀是否与历史前缀冲突。
#define RGW_MP_UPLOAD_PART_INFO_UPDATE "mp_upload_part_info_update"

/* resharding */
// 向队列添加重分片任务，可限制为仅新建。
#define RGW_RESHARD_ADD "reshard_add"
// 分页列出队列中的重分片任务。
#define RGW_RESHARD_LIST "reshard_list"
// 以租户和桶名查找已登记的任务。
#define RGW_RESHARD_GET "reshard_get"
// 核对可选实例号后移除队列任务。
#define RGW_RESHARD_REMOVE "reshard_remove"

/* resharding attribute  */
// 当前客户端用此方法设置分片头中的重分片阶段。
#define RGW_SET_BUCKET_RESHARDING "set_bucket_resharding"
// 此处仅定义第二个名称，当前方法表的状态写入仍绑定上一项。
#define RGW_SET_BUCKET_RESHARDING2 "set_bucket_resharding2"
// 重置目录头中的新实例记录。
#define RGW_CLEAR_BUCKET_RESHARDING "clear_bucket_resharding"
// 分片处于阻写阶段时返回调用方指定的错误码。
#define RGW_GUARD_BUCKET_RESHARDING "guard_bucket_resharding"
// 查询目录头中的新实例及重分片状态。
#define RGW_GET_BUCKET_RESHARDING "get_bucket_resharding"
