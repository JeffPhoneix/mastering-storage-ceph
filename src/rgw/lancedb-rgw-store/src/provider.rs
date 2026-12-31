/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2026 IBM
 *
 * See file COPYING for licensing information.
 */

//! ObjectStoreProvider that creates RGWObjectStore instances
//!
//! This provider is registered in the ObjectStoreRegistry to handle
//! specific URL schemes (e.g., "s3").

use crate::ffi::{CRgwDoutPrefix, CRgwDriver};
use crate::store::RGWObjectStore;
use async_trait::async_trait;
use lance_core::Result;
use lance_io::object_store::{
    ObjectStore, ObjectStoreParams, StorageOptions, DEFAULT_CLOUD_IO_PARALLELISM,
};
use object_store::path::Path;
use std::sync::Arc;
use url::Url;

// 同一提供者可为多个桶创建存储实例，租户与桶的查找方式由会话固定。
/// Provider that creates RGWObjectStore instances for s3:// URLs
///
/// This provider routes all object operations through Ceph RGW's native
/// SAL API instead of the S3 HTTP protocol.
#[derive(Debug)]
pub struct RGWStoreProvider {
    // 借用 RGW 的存储驱动，创建实例时还要用它查询读取块大小。
    driver: *mut CRgwDriver,
    // 日志上下文随每次存储调用传给 C++，其寿命须覆盖派生实例。
    dpp: *const CRgwDoutPrefix,
    /// Tenant of the buckets accessed through this provider (empty for the
    /// default tenant). A provider, and the session holding it, are never
    /// shared between tenants, since two tenants may use the same bucket name
    // 同名桶可分属不同租户，不能只靠 URL 主机名确定归属。
    tenant: String,
    /// When true, object operations resolve the bucket in RGW's vector-bucket
    /// namespace (the LanceDB data lives inside the vector bucket itself). When
    /// false, they resolve a same-name S3 bucket. This is fixed for the
    /// lifetime of the provider/session, since a vector bucket's storage mode is
    /// immutable.
    // 真值选择向量桶入口，假值选择同名普通桶入口。
    use_vector_bucket: bool,
}

// To guarantee that driver and dpp are pointers are safe to share across threads
// 允许执行器移动提供者，外部句柄的生命周期仍由 RGW 保证。
unsafe impl Send for RGWStoreProvider {}
// 多个任务共享提供者的前提是驱动和日志上下文都支持并发使用。
unsafe impl Sync for RGWStoreProvider {}

// 提供者保留会话参数，不在构造阶段加载某个桶。
impl RGWStoreProvider {
    // 接收租户字符串的所有权，两个原始指针仍借自调用方。
    /// Create a new RGWStoreProvider
    ///
    /// # Safety
    /// The caller must ensure that `driver` and `dpp` pointers remain valid
    /// for the lifetime of this provider and all stores it creates.
    ///
    /// # Arguments
    /// * `driver` - Pointer to rgw::sal::Driver (typically env.driver in RGW handlers)
    /// * `dpp` - Pointer to DoutPrefixProvider for logging
    /// * `tenant` - Tenant of the buckets accessed through this provider (empty
    ///   for the default tenant)
    /// * `use_vector_bucket` - route object operations through the vector-bucket
    ///   namespace (true) or a same-name S3 bucket (false)
    pub unsafe fn new(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        tenant: String,
        use_vector_bucket: bool,
    ) -> Self {
        Self {
            driver,
            dpp,
            tenant,
            use_vector_bucket,
        }
    }

    // 取回驱动地址不会延长驱动寿命。
    /// Get the driver pointer
    pub fn driver(&self) -> *mut CRgwDriver {
        self.driver
    }

    // 调用方只能借用这份日志上下文。
    /// Get the dpp pointer
    pub fn dpp(&self) -> *const CRgwDoutPrefix {
        self.dpp
    }
}

// 将注册表选出的 URL 转为 Lance 的存储配置及桶内路径。
/// Trait that defines how to create ObjectStore instances for a given URL scheme.
/// This trait is defined in lance-io::object_store::providers
#[async_trait]
impl lance_io::object_store::ObjectStoreProvider for RGWStoreProvider {
    // 组合 URL 中的桶名与会话中的租户和入口类型。
    /// Create a new ObjectStore for the given URL and extrcts bucket name
    /// and path prefix
    /// For example: s3://bucket/vector-bucket/ -> bucket="bucket", prefix="vector-bucket/"
    async fn new_store(&self, base_path: Url, params: &ObjectStoreParams) -> Result<ObjectStore> {
        // Extract bucket from URL: s3://bucket/path -> bucket
        // 只取主机部分作为桶名，账户等路径分量留给对象键。
        let bucket = match base_path.host_str() {
            Some(b) => b,
            // 缺少主机时无法定位桶，在构造底层实例前返回输入错误。
            None => {
                return Err(lance_core::Error::io(format!(
                    "URL '{}' must have a bucket/host component",
                    base_path
                )));
            }
        };

        // Extract path prefix from URL: s3://bucket/path/ -> "path/"
        // The path includes the leading slash, so we trim it
        // 去掉 URL 路径开头的斜杠，得到桶内相对前缀。
        let path = base_path.path().trim_start_matches('/');
        // Ensure the prefix ends with a slash if non-empty (for proper path concatenation)
        // 桶根保持空串，已有尾斜杠的路径原样保留，其余补齐目录边界。
        let prefix = if path.is_empty() {
            String::new()
        } else if path.ends_with('/') {
            path.to_string()
        } else {
            format!("{}/", path)
        };

        // 租户来自创建会话时的选择，不能从路径首段推断。
        let tenant = self.tenant.as_str();

        // Create RGW ObjectStore with bucket and prefix
        // Note: The prefix is stored in RGWObjectStore but NOT used for path manipulation
        // as Lance uses base_path (provided below) directly for its I/O operations.
        //
        // We keep the prefix for debugging/logging and troubleshooting purposes.
        // 内层实例记录前缀供查看，实际读写直接使用 Lance 传入的完整桶内键。
        let inner = Arc::new(unsafe {
            RGWObjectStore::new(
                self.driver,
                self.dpp,
                bucket,
                tenant,
                &prefix,
                self.use_vector_bucket,
            )
        });

        // 缺省时用空配置解析下载重试次数。
        let storage_options =
            StorageOptions::new(params.storage_options().cloned().unwrap_or_default());
        // 该次数交给 Lance 管理，底层单次 SAL 调用没有在这里重试。
        let download_retry_count = storage_options.download_retry_count();

        // whether listing is ordered is a property of the store, and not a
        // choice of the caller, so a request for unordered listing is ignored.
        // 显式要求无序也不改变分页方式，包装层按有序列表解释续页标记。
        if params.list_is_lexically_ordered == Some(false) {
            log::debug!(
                "ignoring the request for unordered listing: the listing of the RGW store is always ordered"
            );
        }

        // 将原始基址、分块参数和调用方的包装器交给 Lance 组织后续访问。
        Ok(ObjectStore::new(
            inner,
            base_path,
            params.block_size,
            params.object_store_wrapper.clone(),
            params.use_constant_size_upload_parts,
            // Must be true: marker-based pagination requires ordered listing
            // to guarantee no duplicates or missing entries across pages.
            // RGW's unordered listing is cheaper but markers can skip/duplicate
            // entries across shard boundaries.
            // 对外声明按字典序列举，与包装层禁用无序查询的设置一致。
            true,
            // Max concurrent I/O ops (64). Can be overridden via LANCE_IO_THREADS env var.
            // 使用云存储默认并发预算，独立于单次读取的字节上限。
            DEFAULT_CLOUD_IO_PARALLELISM,
            download_retry_count,
            params.storage_options(),
        ))
    }

    // 提取供对象操作直接使用的相对键，桶根对应空路径。
    /// Extract the path relative to the bucket
    ///
    /// For s3://bucket/path/to/file, returns "path/to/file"
    fn extract_path(&self, url: &Url) -> Result<Path> {
        let path = url.path().trim_start_matches('/');
        // 按已有路径编码解析，失败时附上原始 URL 便于区分输入。
        Path::parse(path)
            .map_err(|e| lance_core::Error::io(format!("Invalid path in URL '{}': {}", url, e)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lance_io::object_store::ObjectStoreProvider;

    #[test]
    fn test_extract_path() {
        let provider = unsafe {
            RGWStoreProvider::new(
                std::ptr::null_mut::<CRgwDriver>(),
                std::ptr::null::<CRgwDoutPrefix>(),
                String::new(),
                true,
            )
        };

        let url = Url::parse("s3://mybucket/path/to/file.lance").unwrap();
        let path = provider.extract_path(&url).unwrap();
        assert_eq!(path.as_ref(), "path/to/file.lance");

        let url = Url::parse("s3://mybucket/").unwrap();
        let path = provider.extract_path(&url).unwrap();
        assert_eq!(path.as_ref(), "");
    }
}
