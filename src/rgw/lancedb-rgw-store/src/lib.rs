/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2026 IBM
 *
 * See file COPYING for licensing information.
 */

//! LanceDB RGW Backend Integration
//!
//! This crate provides integration between LanceDB and Ceph RGW, allowing
//! LanceDB to use RGW's native SAL API instead of the S3 HTTP protocol.
//!
//! # Architecture
//!
//! All S3 operations are intercepted at the ObjectStoreRegistry level and
//! routed through RGW's SAL C API. This provides:
//!
//! - Lower latency (no HTTP overhead)
//! - Direct access to storage
//!
//! This crate requires NO modifications to lancedb, lance, or lance-io.
//! It uses the existing extension points:
//! - `ObjectStoreProvider` trait to implement custom storage
//!
//! ```

// 这里声明与 C++ 包装层共享的结构布局和调用约定。
/// FFI bindings to Ceph's rgw_sal_wrapper.cc
pub mod ffi;
// 注册表按 URL 的协议选择提供者，再由提供者解析桶名。
mod provider;
// 具体对象操作在这里转换成对 SAL 包装层的调用。
mod store;

// 允许 Rust 调用方直接构造提供者或指定桶的存储实例。
pub use provider::RGWStoreProvider;
pub use store::RGWObjectStore;

use ffi::{CRgwDoutPrefix, CRgwDriver};
use std::sync::Arc;

// 这个句柄跨库交给 lancedb-c，双方必须对内部字段的布局达成一致。
/// Opaque handle to an ObjectStoreProvider
///
/// This struct MUST have the same `#[repr(C)]` layout as lancedb-c's
/// `LanceDBObjectStoreProvider` (in `src/lancedb-c/src/connection.rs`).
/// Pointers returned by this crate are passed directly to
/// `lancedb_registry_insert_provider()` from lancedb-c at runtime.
#[repr(C)]
pub struct LanceDBObjectStoreProvider {
    // 创建时放入共享引用，注册方可取走它而无需复制底层驱动。
    pub inner: Option<Arc<dyn lance_io::object_store::ObjectStoreProvider>>,
}

// 为向量服务创建会话级提供者，调用方随后把它注册到 s3 协议下。
/// Create an ObjectStoreProvider that routes S3 operations through RGW
///
/// The returned provider can be inserted into an ObjectStoreRegistry via
/// lancedb_registry_insert_provider() from lancedb-c.
///
/// # Safety
/// - `driver` must be a valid, non-null pointer to rgw::sal::Driver
/// - `dpp` must be a valid, non-null pointer to DoutPrefixProvider
/// - Both pointers must remain valid for the lifetime of the provider
/// - `tenant`, when not NULL, must be a valid null-terminated string
///
/// `use_vector_bucket` selects the RGW entrypoint namespace that object operations
/// resolve in: when true, they go through the vector-bucket namespace (the LanceDB
/// data is stored inside the vector bucket itself); when false, they go through the
/// S3 bucket namespace (a same-name S3 bucket).
///
/// # Returns
/// Non-null pointer to LanceDBObjectStoreProvider on success, NULL if
/// either `driver` or `dpp` is NULL, or if `tenant` is not valid UTF-8.
/// Caller must either:
/// - Pass to lancedb_registry_insert_provider() (transfers ownership), OR
/// - Free with rgw_lancedb_store_free_provider()
#[no_mangle]
pub unsafe extern "C" fn rgw_lancedb_store_create_provider(
    driver: *mut CRgwDriver,
    dpp: *const CRgwDoutPrefix,
    tenant: *const std::os::raw::c_char,
    use_vector_bucket: bool,
) -> *mut LanceDBObjectStoreProvider {
    // 后续操作会借用这两个外部对象，缺少任一个就拒绝创建句柄。
    if driver.is_null() || dpp.is_null() {
        return std::ptr::null_mut();
    }

    // a NULL tenant is the default one
    // 空指针对应默认租户，在 Rust 内统一用空串表示。
    let tenant = if tenant.is_null() {
        String::new()
    } else {
        // 在调用方的字符串仍有效时校验并复制，避免会话保留临时地址。
        match std::ffi::CStr::from_ptr(tenant).to_str() {
            Ok(tenant) => tenant.to_string(),
            // 无法无损表示租户名时终止，避免把请求路由到另一个租户。
            Err(_) => return std::ptr::null_mut(),
        }
    };

    // TODO: convert to compile-time check (e.g., via build.rs with constexpr
    // version constants from the C++ header) instead of runtime verification
    // 注册前先核对运行时加载的 SAL 包装层主版本。
    match check_sal_wrapper_version() {
        Ok(_) => {}
        // 校验失败时尚未交出句柄，调用方收到空指针后清理注册表。
        Err(e) => {
            eprintln!("rgw_lancedb_store_create_provider: {}", e);
            return std::ptr::null_mut();
        }
    }

    // 会话共享租户和桶类型，具体桶名留给每次创建存储实例时解析。
    let provider: Arc<dyn lance_io::object_store::ObjectStoreProvider> = Arc::new(
        RGWStoreProvider::new(driver, dpp, tenant, use_vector_bucket),
    );

    // 把堆分配的句柄交给调用方，注册与手动释放只能选其一。
    Box::into_raw(Box::new(LanceDBObjectStoreProvider {
        inner: Some(provider),
    }))
}

// 仅回收仍由创建方持有的句柄，注册后再调用会重复接管同一分配。
/// Free a provider created by rgw_lancedb_store_create_provider
///
/// Only call this if the provider was NOT passed to lancedb_registry_insert_provider().
/// If it was inserted into a registry, the registry owns it.
///
/// # Safety
/// - `provider` must be a valid pointer returned by rgw_lancedb_store_create_provider
/// - Must not be called if provider was passed to lancedb_registry_insert_provider()
#[no_mangle]
pub unsafe extern "C" fn rgw_lancedb_store_free_provider(
    provider: *mut LanceDBObjectStoreProvider,
) {
    // 允许创建失败时把空指针直接传回。
    if !provider.is_null() {
        // 恢复原有堆分配的所有权并释放其中的引用，外部驱动仍由 RGW 管理。
        let _ = Box::from_raw(provider);
    }
}

//=============================================================================
// Version compatibility
//=============================================================================

// 此常量约束 C++ 包装层的主版本，与本库的包版本分别维护。
/// Expected RGW wrapper major version — must match at runtime
const EXPECTED_RGW_SAL_WRAPPER_MAJOR: u32 = 1;

// 校验版本文本的首段并保留完整版本供调用方使用。
/// Check that the RGW wrapper version is compatible.
/// Returns the version string on success, or an error message on mismatch.
fn check_sal_wrapper_version() -> Result<String, String> {
    // 借用包装层返回的版本常量，无需调用字符串释放函数。
    let ver_ptr = unsafe { ffi::rgw_sal_wrapper_version() };
    // 缺少版本信息时不能继续读取 C 字符串。
    if ver_ptr.is_null() {
        return Err("rgw_sal_wrapper_version() returned null".to_string());
    }
    // 非法编码通过错误返回，成功时复制版本文本。
    let ver_str = unsafe { std::ffi::CStr::from_ptr(ver_ptr) }
        .to_str()
        .map_err(|e| format!("invalid version string: {}", e))?
        .to_string();

    // 只解析首个点之前的无符号整数，空段和溢出都会使校验失败。
    let major: u32 = ver_str
        .split('.')
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("cannot parse major version from '{}'", ver_str))?;

    // 主版本不同就拒绝接入，次版本和补丁号不参与比较。
    if major != EXPECTED_RGW_SAL_WRAPPER_MAJOR {
        return Err(format!(
            "RGW wrapper version mismatch: expected major {}, got '{}'",
            EXPECTED_RGW_SAL_WRAPPER_MAJOR, ver_str
        ));
    }

    Ok(ver_str)
}

//=============================================================================
// Version information
//=============================================================================

// 在编译期为包版本补上 C 字符串结束符。
/// Library version from Cargo.toml (null-terminated for C compatibility)
const VERSION: &[u8] = concat!(env!("CARGO_PKG_VERSION"), "\0").as_bytes();

// 返回静态版本串的只读地址，调用方无需释放。
/// Get the version string for this library
#[no_mangle]
pub extern "C" fn rgw_lancedb_store_version() -> *const std::os::raw::c_char {
    VERSION.as_ptr() as *const std::os::raw::c_char
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_version() {
        let version = rgw_lancedb_store_version();
        assert!(!version.is_null());
        let version_str = unsafe { std::ffi::CStr::from_ptr(version).to_str().unwrap() };
        assert_eq!(version_str, env!("CARGO_PKG_VERSION"));
    }

    #[test]
    fn test_create_provider_null_args() {
        assert!(unsafe {
            rgw_lancedb_store_create_provider(
                std::ptr::null_mut(),
                std::ptr::null(),
                std::ptr::null(),
                true,
            )
        }
        .is_null());
    }

    #[test]
    fn test_provider_lifecycle() {
        let fake_driver = 0x1234usize as *mut CRgwDriver;
        let fake_dpp = 0x5678usize as *const CRgwDoutPrefix;
        let tenant = std::ffi::CString::new("tenant").unwrap();

        // a provider of the default tenant, and one of a named tenant
        for tenant in [std::ptr::null(), tenant.as_ptr()] {
            let provider =
                unsafe { rgw_lancedb_store_create_provider(fake_driver, fake_dpp, tenant, true) };
            assert!(!provider.is_null());

            // Free should not crash
            unsafe { rgw_lancedb_store_free_provider(provider) };
        }
    }

    #[test]
    fn test_provider_free_null_safe() {
        unsafe { rgw_lancedb_store_free_provider(std::ptr::null_mut()) };
    }
}
