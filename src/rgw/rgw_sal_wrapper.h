// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2026 IBM
 *
 * See file COPYING for licensing information.
 *
 * This file provides C wrapper functions for RGW SAL that are mainly
 * called by Rust crate (defined in rust/rgw/lancedb-rgw-store) via FFI.
 * Any updates to these functions should reflected in the FFI bindings defined
 * in the corresponding Rust code as well.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>

// 主版本与次版本共同构成跨语言接口的版本字符串。
#define RGW_SAL_WRAPPER_VERSION_MAJOR 1
#define RGW_SAL_WRAPPER_VERSION_MINOR 0

#ifdef __cplusplus
extern "C" {
#endif

/*==========================================================================
 * Opaque handle types for C++ objects passed through FFI.
 * These provide basic type safety instead of void*.
 *=========================================================================*/
// 调用期间借用已初始化的 SAL 驱动，封装层不接管其生命周期。
typedef struct CRgwDriver CRgwDriver;       /* rgw::sal::Driver */
// 日志前缀来自调用方持有的 C++ 上下文。
typedef struct CRgwDoutPrefix CRgwDoutPrefix; /* DoutPrefixProvider */
// 非空时指向 optional_yield，Rust 传空指针时走阻塞路径。
typedef struct CRgwYieldContext CRgwYieldContext; /* optional_yield; NULL = null_yield (blocking) */

// 同一租户下还需按桶类型选择查找入口。
/**
 * Bucket identifier (name + optional tenant)
 */
typedef struct CRgwBucket {
  // 桶名必须指向以零结尾的字符串。
  const char* name;      /* Bucket name, null-terminated */
  // 空指针使内部桶标识保留默认租户。
  const char* tenant;    /* Tenant, null-terminated (NULL for default tenant) */
  // 真值选择向量桶，查找失败时不会回退到同名普通桶。
  bool is_vector_bucket; /* resolve in the vector-bucket namespace (true) or the
                            S3 bucket namespace (false). */
} CRgwBucket;

// 普通对象操作用键名和可选实例号构造 SAL 对象键。
/**
 * Object identifier (key + optional version)
 */
typedef struct CRgwObject {
  // 键名也用于定位分段上传会话。
  const char* key;         /* Object key, null-terminated */
  // 未指定版本时只传键名，具体版本解析交给驱动。
  const char* version_id;  /* Version ID, null-terminated (NULL for current version) */
} CRgwObject;

// 写入时借用调用方数据，读取时由封装层分配连续内存。
/**
 * Buffer for receiving data from RGW
 */
typedef struct CRgwBuffer {
  // 只有读取返回的数据才交给 rgw_free_buffer 释放。
  uint8_t* data;      /* Pointer to data (allocated by RGW) */
  // 写入时给出正文的字节数，读取时记录实际交付的字节数。
  size_t len;         /* Length of data */
} CRgwBuffer;

// 写入只采纳内容属性和自定义元数据，查询则另行填入大小、标签和时间。
/**
 * Object metadata
 */
typedef struct CRgwObjectMeta {
  // 查询得到的对象字节数，写入计量取自正文缓冲区。
  uint64_t size;             /* Object size in bytes */
  // 查询返回已存标签，普通写入会自行计算新标签。
  char* etag;                /* ETag (MD5 hash), null-terminated */
  // 内容类型按字符串存入对象属性，空指针表示未提供。
  char* content_type;        /* Content type, null-terminated */
  // 修改时间的整秒部分来自对象状态。
  int64_t last_modified;     /* Last modified timestamp, in seconds */
  // 与整秒配对的秒内纳秒数。
  int32_t last_modified_ns;  /* Nanoseconds part of the last modified timestamp */
  // 内容编码仅作为属性传递，不在此转换正文。
  char* content_encoding;    /* Content-Encoding header, null-terminated (NULL if not set) */
  // 内容处置方式可携带下载文件名。
  char* content_disposition; /* Content-Disposition header, null-terminated (NULL if not set) */
  // 内容语言按原值传递。
  char* content_language;    /* Content-Language header, null-terminated (NULL if not set) */
  // 缓存策略随对象保存，封装层不执行缓存决策。
  char* cache_control;       /* Cache-Control header, null-terminated (NULL if not set) */
  // 自定义键不含 RGW 前缀，写入只采纳 JSON 对象的字符串值。
  char* metadata;            /* Custom metadata as JSON string, null-terminated (NULL if none) */
} CRgwObjectMeta;

// 同一数组容纳真实对象和按分隔符归并的公共前缀。
/**
 * Single entry in a list operation result
 */
typedef struct CRgwListEntry {
  // 名字可能是公共前缀，不能据此断定存在同名正文。
  char* key;                 /* Object key, null-terminated */
  // 索引条目未给实例号时返回空指针。
  char* version_id;          /* Version ID, null-terminated (NULL for current version) */
  // 索引中标签为空或条目为公共前缀时可为空。
  char* etag;                /* ETag (MD5 hash), null-terminated (NULL if unknown) */
  // 公共前缀填零，零字节对象也可有相同大小。
  uint64_t size;             /* Object size in bytes */
  // 对象使用索引修改时间，公共前缀使用组装结果时的当前秒数。
  int64_t last_modified;     /* Last modified timestamp, in seconds */
  // 公共前缀没有真实修改时间，纳秒部分填零。
  int32_t last_modified_ns;  /* Nanoseconds part of the last modified timestamp */
} CRgwListEntry;

// 一页结果连同续查标记一起交给调用方释放。
/**
 * Result of a list objects operation
 */
typedef struct CRgwListResult {
  // 先排对象再排公共前缀，两组未重新合并排序。
  CRgwListEntry* entries;  /* Array of list entries */
  // 两组条目合计，也是释放时的遍历上界。
  size_t count;           /* Number of entries */
  // 是否截断取自驱动，不能仅按本页条数推断。
  int is_truncated;       /* True (1) if there are more results */
  // 只有截断且驱动给出非空名字时才复制续查标记。
  char* next_marker;      /* Marker for next page, null-terminated */
} CRgwListResult;

/*==========================================================================
 * Memory Ownership
 *=========================================================================
 * Input parameters:
 *   - All string parameters (bucket, key, etc.) are borrowed (caller retains
 *     ownership). They must remain valid for the duration of the call.
 *
 * Output parameters:
 *   - CRgwBuffer: Allocated by rgw_get_object, caller must free with
 *     rgw_free_buffer().
 *   - CRgwObjectMeta: Allocated by rgw_head_object, caller must free with
 *     rgw_free_object_meta() (frees etag and content_type strings).
 *   - CRgwListResult: Allocated by rgw_list_objects, caller must free with
 *     rgw_free_list_result() (frees all entry keys and next_marker).
 *   - upload_id/etag strings: Written into a caller-provided buffer. The caller
 *     allocates the buffer (sized via rgw_get_max_etag_len() /
 *     rgw_get_max_upload_id_len()) and owns it; the wrapper only copies into it,
 *     so there is nothing to free across the boundary.
 *=========================================================================*/

/*==========================================================================
 * Core Object Operations
 *
 * All functions return 0 on success, negative errno on failure (e.g. -ENOENT,
 * -EINVAL, -ENOMEM, -EIO).
 *
 * Common parameters (present on every function):
 *   driver    - CRgwDriver* (opaque handle to rgw::sal::Driver)
 *   dpp       - CRgwDoutPrefix* (opaque handle to DoutPrefixProvider, for logging)
 *   yield_ctx - CRgwYieldContext* (opaque handle to optional_yield, NULL for blocking)
 *=========================================================================*/

// 无条件写入整段正文，成功时可把计算出的标签复制到调用方缓冲区。
/**
 * Write an object to storage (unconditional overwrite).
 *
 * Creates the object if it doesn't exist, or replaces it if it does.
 *
 * @param attrs     [in] Optional attributes (content-type, encoding, etc). Pass NULL to skip. Only non-NULL fields are set.
 * @param etag_out  [out] Caller-provided buffer that receives the computed ETag (NUL-terminated). Pass NULL to skip.
 * @param etag_cap  [in]  Capacity of etag_out in bytes (see rgw_get_max_etag_len()).
 *
 * @return 0 on success, negative errno on failure
 */
int rgw_put_object( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* bucket, const CRgwObject* obj, const CRgwBuffer* buffer,
  const CRgwObjectMeta* attrs, char* etag_out, size_t etag_cap);

// 条件写须同时检查返回码和取消标志，取消时不会输出新标签。
/**
 * Write an object with conditional preconditions.
 *
 * Atomically writes data only if the specified precondition is met.
 * Exactly one of if_match/if_nomatch should be non-NULL.
 *
 * @param attrs     [in] Optional attributes (content-type, encoding, etc). Pass NULL to skip. Only non-NULL fields are set.
 * @param etag_out  [out] Caller-provided buffer that receives the computed ETag (NUL-terminated). Pass NULL to skip.
 * @param etag_cap  [in]  Capacity of etag_out in bytes (see rgw_get_max_etag_len()).
 *
 * @return 0 on success (check *canceled for precondition result), negative errno on failure
 */
int rgw_put_object_conditional( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* bucket, const CRgwObject* obj, const CRgwBuffer* buffer,
  const char* if_match, const char* if_nomatch, int* canceled, const CRgwObjectMeta* attrs,
  char* etag_out, size_t etag_cap);

// 从字节偏移读起，长度为 UINT64_MAX 表示读到末尾，起点须在对象内。
/**
 * Read an object (or a byte range) from storage.
 *
 * @param buffer    [out] Receives allocated data; caller must free with rgw_free_buffer()
 *
 * @return 0 on success, -ENOENT if object not found, negative errno on failure
 */
int rgw_get_object( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* bucket, const CRgwObject* obj, uint64_t offset, uint64_t length,
  CRgwBuffer* buffer);

// 非空范围在读准备阶段检查标签和以秒为单位的时间条件。
/**
 * Read an object (or byte range) with conditional checks.
 *
 * Like rgw_get_object but supports If-Match, If-None-Match,
 * If-Modified-Since, and If-Unmodified-Since preconditions.
 * Pass NULL for any condition to skip it.
 *
 * @param buffer   [out] Receives allocated data; caller must free with rgw_free_buffer()
 *
 * @return 0 on success, -ERR_PRECONDITION_FAILED if if_match/if_unmodified_since fails,
 *         -ERR_NOT_MODIFIED if if_nomatch/if_modified_since fails,
 *         -ENOENT if object not found, negative errno on failure
 */
int rgw_get_object_conditional( CRgwDriver* driver, const CRgwDoutPrefix* dpp,
  CRgwYieldContext* yield_ctx, const CRgwBucket* bucket, const CRgwObject* obj,
  uint64_t offset, uint64_t length, const char* if_match, const char* if_nomatch,
  const int64_t* if_modified_since, const int64_t* if_unmodified_since, CRgwBuffer* buffer);

// 删除指定对象时忽略删除步骤的对象缺失错误，加载桶失败仍会返回。
/**
 * Delete a single object from storage.
 *
 * Deleting a non-existent object is treated as success (returns 0).
 *
 * @return 0 on success, negative errno on failure
 */
int rgw_delete_object( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* bucket, const CRgwObject* obj);

// 读取对象状态并复制属性字符串，调用方负责释放结果中的字符串。
/**
 * Get object metadata without reading content.
 *
 * @param meta      [out] Populated on success; caller must free with rgw_free_object_meta()
 *
 * @return 0 on success, -ENOENT if object not found, negative errno on failure
 */
int rgw_head_object( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* bucket, const CRgwObject* obj, CRgwObjectMeta* meta);

// 按前缀、分隔符和续查标记列一页当前对象及公共前缀。
/**
 * List objects in a bucket by prefix, with optional delimiter for hierarchy.
 *
 * @param result    [out] Populated on success; caller must free with rgw_free_list_result()
 *
 * @return 0 on success, negative errno on failure
 */
int rgw_list_objects( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* bucket, const char* prefix, const char* delimiter, const char* marker,
  uint32_t max_keys, CRgwListResult* result);

// 由源对象发起复制，使用目标桶的放置规则。
/**
 * Copy an object within or across buckets (unconditional overwrite at destination).
 *
 * @return 0 on success, -ENOENT if source not found, negative errno on failure
 */
int rgw_copy_object( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* src_bucket, const CRgwObject* src_obj, const CRgwBucket* dst_bucket,
  const CRgwObject* dst_obj);

// 星号不匹配条件仅预查目标，其他标签条件传给源端，目标预查与复制之间可有并发写入。
/**
 * Copy an object with preconditions on the destination.
 *
 * @return 0 on success, -EEXIST if destination exists (when if_nomatch="*"),
 *         negative errno on failure
 */
int rgw_copy_object_conditional( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* src_bucket, const CRgwObject* src_obj, const CRgwBucket* dst_bucket,
  const CRgwObject* dst_obj, const char* if_match, const char* if_nomatch);

// 逐键删除并汇总失败，已成功的删除不会随其他键失败而回滚。
/**
 * Delete multiple objects in one call.
 *
 * Attempts to delete all keys. Individual failures are logged and counted.
 * Deleting a non-existent object is treated as success.
 *
 * @return 0 if all deletes succeeded, -EIO if any failed
 */
int rgw_delete_objects( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* bucket, const char* const* keys, size_t count);

/*==========================================================================
 * Multipart Upload Operations
 *
 * Multipart uploads allow writing large objects in parts. The workflow is:
 *   1. rgw_multipart_init()       - start upload, get upload_id
 *   2. rgw_multipart_put_part()   - upload each part (1-indexed), get part ETags
 *   3. rgw_multipart_complete()   - finalize with ordered ETags, assembles the object
 *   On failure at any step, call rgw_multipart_abort() to clean up.
 *=========================================================================*/

// 用对象名建立上传会话，后续各步需传回完整的上传标识。
/**
 * Start a multipart upload and obtain an upload ID.
 *
 * @param attrs      [in] Optional object metadata/attributes to set on the final object (NULL if none)
 * @param upload_id_out  [out] Caller-provided buffer that receives the upload ID (NUL-terminated).
 * @param upload_id_cap  [in]  Capacity of upload_id_out in bytes (see rgw_get_max_upload_id_len()).
 *
 * @return 0 on success, negative errno on failure
 */
int rgw_multipart_init( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* bucket, const CRgwObject* obj, const CRgwObjectMeta* attrs,
  char* upload_id_out, size_t upload_id_cap);

// 分段编号从一开始，返回的标签须按编号保存供合并时核对。
/**
 * Upload one part of a multipart upload.
 *
 * @param etag_out  [out] Caller-provided buffer that receives the part ETag (NUL-terminated).
 * @param etag_cap  [in]  Capacity of etag_out in bytes (see rgw_get_max_etag_len()).
 *
 * @return 0 on success, negative errno on failure
 */
int rgw_multipart_put_part( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* bucket, const CRgwObject* obj, const char* upload_id, uint32_t part_num,
  const uint8_t* data, size_t len, char* etag_out, size_t etag_cap);

// 标签数组下标加一才是分段号，成功返回不保证上传元数据已删净。
/**
 * Complete a multipart upload, assembling parts into the final object.
 *
 * @return 0 on success, negative errno on failure
 */
int rgw_multipart_complete( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* bucket, const CRgwObject* obj, const char* upload_id,
  const char* const* etags, size_t count);

// 按键名和上传标识请求驱动清理未完成的上传。
/**
 * Abort a multipart upload and discard all uploaded parts.
 *
 * @return 0 on success, negative errno on failure
 */
int rgw_multipart_abort( CRgwDriver* driver, const CRgwDoutPrefix* dpp, CRgwYieldContext* yield_ctx,
  const CRgwBucket* bucket, const CRgwObject* obj, const char* upload_id);

// 释放读出的字节并清零长度，结构体本身仍归调用方。
/**
 * Free a buffer allocated by rgw_get_object
 */
void rgw_free_buffer(CRgwBuffer* buffer);

// 释放查询返回的所有属性字符串，不能用于写入时借用的字符串。
/**
 * Free metadata allocated by rgw_head_object
 */
void rgw_free_object_meta(CRgwObjectMeta* meta);

// 连同条目内部字符串、数组和下一页标记一起回收。
/**
 * Free list result allocated by rgw_list_objects
 */
void rgw_free_list_result(CRgwListResult* result);

// 为写入返回的标签预留含末尾零字节的容量。
/**
 * Buffer size (including the NUL terminator) that a caller must allocate for an
 * ETag out-param (rgw_put_object, rgw_put_object_conditional, rgw_multipart_put_part).
 */
size_t rgw_get_max_etag_len(void);

// 上传标识缓冲区应按此字节数分配，以免标识被截断。
/**
 * Buffer size (including the NUL terminator) that a caller must allocate for an
 * upload-id out-param (rgw_multipart_init).
 */
size_t rgw_get_max_upload_id_len(void);

// 查询驱动配置的分块字节数，驱动为空时按 4 MiB 返回。
/**
 * Get the configured rgw_max_chunk_size (in bytes)
 */
uint64_t rgw_get_max_chunk_size(CRgwDriver* driver);

// 返回静态存储中的版本串，调用方不释放。
/**
 * Get the SAL wrapper API version string.
 *
 * @return Null-terminated version string (e.g., "1.0")
 */
const char* rgw_sal_wrapper_version(void);

#ifdef __cplusplus
}
#endif
