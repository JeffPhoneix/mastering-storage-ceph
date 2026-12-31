/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2026 IBM
 *
 * See file COPYING for licensing information.
 */

/*
 * LanceDB RGW Backend Integration - C API
 *
 * This header provides the C API for creating a custom ObjectStoreProvider
 * that routes S3 operations through Ceph RGW's native SAL API.
 *
 * All rgw:// URLs will automatically be routed through RGW SAL.
 */

#ifndef LANCEDB_RGW_STORE_H
#define LANCEDB_RGW_STORE_H

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

// 句柄由 Rust 分配，内部持有存储提供者的共享引用，C 调用方只传递指针。
/* Forward declaration - defined in lancedb-c/lancedb.h */
struct LanceDBObjectStoreProvider;

// 创建供 LanceDB 会话注册的存储提供者，此时尚未打开桶、写入正文或更新桶索引。
// create_rgw_session 实际注册的是 s3://，以免 Lance 对未知协议采用无条件覆盖清单的提交策略。
// 提供者及其创建的对象存储都借用 driver 和 dpp，调用方须在两者使用期间保持指针有效。
// 租户名从以空字符结尾的字符串复制，空指针或空串表示默认租户，不能仅凭桶名跨租户复用会话。
// use_vector_bucket 为真时在向量桶命名空间查找，为假时查找同名 S3 桶，选择在会话内固定。
// driver 或 dpp 为空、租户名不是有效的 UTF-8、SAL 包装层版本检查失败时均返回空指针。
/**
 * Create an ObjectStoreProvider that routes S3 operations through RGW SAL.
 *
 * The returned provider can be inserted into an ObjectStoreRegistry via
 * lancedb_registry_insert_provider() from lancedb.h.
 *
 * @param driver  Non-null pointer to rgw::sal::Driver (env.driver in RGW handlers)
 * @param dpp     Non-null pointer to DoutPrefixProvider for logging
 * @param tenant  Tenant of the buckets accessed through the provider, NULL or
 *                empty for the default tenant
 * @param use_vector_bucket  When true, object operations resolve the bucket in the
 *                vector-bucket namespace (LanceDB data is stored inside the vector
 *                bucket itself); when false, in a same-name S3 bucket
 *
 * @return Non-null pointer to LanceDBObjectStoreProvider on success,
 *         NULL if either driver or dpp is NULL, or if tenant is not valid UTF-8
 *
 * @note Caller must either:
 *   - Pass to lancedb_registry_insert_provider() (transfers ownership), OR
 *   - Free with rgw_lancedb_store_free_provider()
 * @note Both driver and dpp must remain valid for provider lifetime
 */
struct LanceDBObjectStoreProvider* rgw_lancedb_store_create_provider(void* driver, const void* dpp,
                                                                    const char* tenant,
                                                                    bool use_vector_bucket);

// 仅在放弃注册时释放仍归调用方的句柄，空指针可直接传入。
// 一旦传给 lancedb_registry_insert_provider，即使注册报错也不能再由调用方释放该句柄。
/**
 * Free a provider created by rgw_lancedb_store_create_provider.
 *
 * Only call this if the provider was NOT passed to lancedb_registry_insert_provider().
 * If it was inserted into a registry, the registry owns it.
 *
 * @param provider  Provider pointer to free (safe to pass NULL)
 */
void rgw_lancedb_store_free_provider(struct LanceDBObjectStoreProvider* provider);

/*===========================================================================
 * Version Information
 *===========================================================================*/

// 返回本库编译时嵌入的包版本，调用方无需释放，创建提供者时另查 SAL 包装层版本。
/**
 * Get the version string for this library.
 *
 * @return Null-terminated version string (e.g., "0.1.0")
 */
const char* rgw_lancedb_store_version(void);

#ifdef __cplusplus
}
#endif

#endif /* LANCEDB_RGW_STORE_H */
