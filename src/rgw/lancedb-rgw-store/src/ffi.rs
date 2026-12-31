/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2026 IBM
 *
 * See file COPYING for licensing information.
 */

//! FFI bindings to Ceph's rgw_sal_wrapper.cc
//!
//! These functions are implemented in Ceph's C++ code and resolved at runtime.
//! The Rust code calls these functions to perform actual storage operations.
//!
//! TODO: add an in-memory HashMap-backed mock store under #[cfg(test)] so that
//! unit tests can exercise put/get/delete/list round-trips through the Rust
//! ObjectStore trait with meaningful functional coverage.

use std::os::raw::{c_char, c_int};

// 用不透明指针跨语言传递 SAL 驱动，Rust 不按值构造驱动。
/// Opaque handle types matching C typedefs in rgw_sal_wrapper.h
#[repr(C)]
pub struct CRgwDriver {
    // 零长占位只区分指针类型，不描述 C++ 实例的实际大小。
    _opaque: [u8; 0],
}

// 日志前缀提供者归 RGW 所有，调用期间只传递其地址。
#[repr(C)]
pub struct CRgwDoutPrefix {
    // 隐藏 C++ 日志对象的成员布局。
    _opaque: [u8; 0],
}

// 可选的协程上下文，本存储的调用点均传空指针。
#[repr(C)]
pub struct CRgwYieldContext {
    // 只保留独立的句柄类型，避免与驱动指针混用。
    _opaque: [u8; 0],
}

// 包装层先用这三个字段定位桶，再在桶内解析对象键。
/// Bucket identifier (name + optional tenant)
///
/// `is_vector_bucket` tells the wrapper which RGW entrypoint namespace to resolve the
/// bucket in: the vector-bucket namespace (true) or the S3 bucket namespace
/// (false). It must stay in sync with the `CRgwBucket` typedef in rgw_sal_wrapper.h.
#[repr(C)]
pub struct CRgwBucket {
    // 借用以零结尾的桶名，调用期间由外层字符串保活。
    pub name: *const c_char,
    // 空指针表示默认租户，有值时参与桶标识的构造。
    pub tenant: *const c_char,
    // 真值调用向量桶加载接口，假值调用普通桶加载接口。
    pub is_vector_bucket: bool,
}

// 两种构造方式都只保存地址，不复制字符串。
impl CRgwBucket {
    // 只有默认租户下的普通桶可以仅凭名字构造。
    pub fn from_name(name: *const c_char) -> Self {
        Self {
            name,
            tenant: std::ptr::null(),
            is_vector_bucket: false,
        }
    }

    // 将会话选择的命名空间和租户与具体桶名组合。
    pub fn new(name: *const c_char, tenant: *const c_char, is_vector_bucket: bool) -> Self {
        Self {
            name,
            tenant,
            is_vector_bucket,
        }
    }
}

// 空桶描述符可用于初始化，实际查桶前必须补齐名字。
impl Default for CRgwBucket {
    // 同时清空两个地址，默认选择普通桶入口。
    fn default() -> Self {
        Self {
            name: std::ptr::null(),
            tenant: std::ptr::null(),
            is_vector_bucket: false,
        }
    }
}

// 桶内键与可选实例号共同构成包装层使用的对象标识。
/// Object identifier (key + optional version)
#[repr(C)]
pub struct CRgwObject {
    /// Object key, null-terminated
    // 指向完整桶内路径，包装层不会再拼接数据库前缀。
    pub key: *const c_char,
    /// Version ID, null-terminated (NULL for current version)
    // 有值时作为对象实例号，空指针让后端按当前对象解析。
    pub version_id: *const c_char,
}

// 存储层的读写都用当前版本构造对象描述符。
impl CRgwObject {
    // 只借用键名，调用方须持有对应字符串直到操作返回。
    /// Create an CRgwObject for the current version (no version_id)
    pub fn from_key(key: *const c_char) -> Self {
        Self {
            key,
            version_id: std::ptr::null(),
        }
    }
}

// 默认值表示尚未绑定对象的描述符。
impl Default for CRgwObject {
    // 空键指针不能直接用于读写，即使版本号允许为空。
    fn default() -> Self {
        Self {
            key: std::ptr::null(),
            version_id: std::ptr::null(),
        }
    }
}

// 写入时借用 Rust 正文，读取时接收由包装层分配的内存。
/// Buffer for receiving data from RGW
#[repr(C)]
pub struct CRgwBuffer {
    /// Pointer to data (allocated by RGW, freed by rgw_free_buffer)
    // 只有读取返回的指针才交给包装层释放。
    pub data: *mut u8,
    /// Length of data
    // 记录有效字节数，正文中可以包含零字节。
    pub len: usize,
}

// 读取前用空描述符接收输出，避免把旧地址当成新结果。
impl Default for CRgwBuffer {
    // 初始长度为零，尚无需要归还的内存。
    fn default() -> Self {
        Self {
            data: std::ptr::null_mut(),
            len: 0,
        }
    }
}

// 写操作借用属性字符串，查询操作返回的字符串则需要成组释放。
/// Object metadata returned by head operations
#[repr(C)]
pub struct CRgwObjectMeta {
    /// Object size in bytes
    // 查询得到的对象总字节数，写入长度另取自正文缓冲区。
    pub size: u64,
    /// ETag (MD5 hash), null-terminated string
    // 查询时可能缺失，写入的新标签由包装层另行回填。
    pub etag: *mut c_char,
    /// Content type, null-terminated string
    // 指向媒体类型，空指针表示没有提供该属性。
    pub content_type: *mut c_char,
    /// Last modified timestamp (Unix epoch seconds)
    // 自 Unix 纪元起的整秒数，与下一字段共同表示修改时间。
    pub last_modified: i64,
    /// Nanoseconds part of the last modified timestamp
    // 秒内的纳秒分量，保留同一秒内不同写入的时间差。
    pub last_modified_ns: i32,
    /// Content encoding (e.g., "gzip"), null-terminated string
    // 正文使用的编码声明，读取字节时不会据此自动解码。
    pub content_encoding: *mut c_char,
    /// Content disposition (e.g., "attachment; filename=..."), null-terminated string
    // 保存内容处置方式及可选文件名。
    pub content_disposition: *mut c_char,
    /// Content language (e.g., "en-US"), null-terminated string
    // 描述正文语言，缺失时不补默认语言。
    pub content_language: *mut c_char,
    /// Cache control (e.g., "max-age=604800"), null-terminated string
    // 传递缓存策略文本，本层不解析过期时间。
    pub cache_control: *mut c_char,
    /// Custom metadata as JSON string (e.g., {"key1":"value1","key2":"value2"}), null-terminated
    // 自定义键值按一个 JSON 对象传递，包装层负责增删 RGW 属性名前缀。
    pub metadata: *mut c_char,
}

// 未返回的可选属性保持为空，读取时据此跳过。
impl Default for CRgwObjectMeta {
    // 清零数值与所有地址，是否查到对象仍以查询返回码为准。
    fn default() -> Self {
        Self {
            size: 0,
            etag: std::ptr::null_mut(),
            content_type: std::ptr::null_mut(),
            last_modified: 0,
            last_modified_ns: 0,
            content_encoding: std::ptr::null_mut(),
            content_disposition: std::ptr::null_mut(),
            content_language: std::ptr::null_mut(),
            cache_control: std::ptr::null_mut(),
            metadata: std::ptr::null_mut(),
        }
    }
}

// 一项可表示桶索引中的对象或包装层追加的公共前缀。
/// Single entry in a list operation result
#[repr(C)]
pub struct CRgwListEntry {
    /// Object key, null-terminated string
    // 键名随整页释放，目录式列举按尾斜杠识别公共前缀。
    pub key: *mut c_char,
    /// Version ID, null-terminated (NULL for current version)
    // 包装层可返回实例号，当前 Rust 列举结果不向上透传它。
    pub version_id: *mut c_char,
    /// ETag (MD5 hash), null-terminated (NULL if unknown)
    // 公共前缀和无标签的对象都可能为空。
    pub etag: *mut c_char,
    /// Object size in bytes
    // 对象大小按字节计，零字节对象与公共前缀不能靠大小区分。
    pub size: u64,
    /// Last modified timestamp (Unix epoch seconds)
    // 对象使用索引中的修改秒数，公共前缀使用包装时的当前时间。
    pub last_modified: i64,
    /// Nanoseconds part of the last modified timestamp
    // 与秒数配对的纳秒余量，公共前缀填零。
    pub last_modified_ns: i32,
}

// 单页同时携带条目和续页状态，读取下一页前需复制所需内容。
/// Result of a list objects operation
/// Note: is_truncated is c_int (not bool) to match the C struct exactly
#[repr(C)]
pub struct CRgwListResult {
    /// Array of list entries
    // 包装层先放对象再放公共前缀，数组由整页结果持有。
    pub entries: *mut CRgwListEntry,
    /// Number of entries
    // 两类条目的总数，用作切片元素数而非字节数。
    pub count: usize,
    /// True (1) if there are more results, 0 otherwise
    // 按 C 整数布局读取，非零表示后端截断了本页。
    pub is_truncated: c_int,
    /// Marker for next page, null-terminated string
    // 仅在截断且后端给出非空标记时分配，不能借到下一页。
    pub next_marker: *mut c_char,
}

// 每轮分页都从空输出开始，防止沿用上一轮的数组和标记。
impl Default for CRgwListResult {
    // 默认无条目且未截断，调用失败时不能据此判断桶为空。
    fn default() -> Self {
        Self {
            entries: std::ptr::null_mut(),
            count: 0,
            is_truncated: 0,
            next_marker: std::ptr::null_mut(),
        }
    }
}

// 以下接口由 RGW 提供，存储操作通过返回码和输出参数共同传递结果。
extern "C" {
    //=========================================================================
    // Core Object Operations
    //=========================================================================

    // 普通写经原子写入器提交正文和属性，成功后向调用方缓冲区复制标签。
    /// Write an object to RGW storage
    pub fn rgw_put_object(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        bucket: *const CRgwBucket,
        obj: *const CRgwObject,
        buffer: *const CRgwBuffer,
        attrs: *const CRgwObjectMeta,
        etag_out: *mut c_char,
        etag_len: usize,
    ) -> c_int;

    // 条件在写入器完成阶段传入，返回零时仍须检查取消标志。
    /// Write an object with conditional preconditions
    pub fn rgw_put_object_conditional(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        bucket: *const CRgwBucket,
        obj: *const CRgwObject,
        buffer: *const CRgwBuffer,
        if_match: *const c_char,
        if_nomatch: *const c_char,
        canceled: *mut c_int,
        attrs: *const CRgwObjectMeta,
        etag_out: *mut c_char,
        etag_len: usize,
    ) -> c_int;

    // 偏移和长度均按字节计，包装层会把越过对象末尾的长度截短。
    /// Read an object from RGW storage
    pub fn rgw_get_object(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        bucket: *const CRgwBucket,
        obj: *const CRgwObject,
        offset: u64,
        length: u64,
        buffer: *mut CRgwBuffer,
    ) -> c_int;

    // 条件读取的标签和秒级时间均可独立省略，空指针表示不检查该项。
    /// Read an object with conditional checks (if-match, if-modified-since, etc.).
    /// This is not used by Lance as it reads immutable files, but is added only
    /// for object-store conformance tests.
    pub fn rgw_get_object_conditional(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        bucket: *const CRgwBucket,
        obj: *const CRgwObject,
        offset: u64,
        length: u64,
        if_match: *const c_char,
        if_nomatch: *const c_char,
        if_modified_since: *const i64,
        if_unmodified_since: *const i64,
        buffer: *mut CRgwBuffer,
    ) -> c_int;

    // 删除操作自身返回对象不存在时，包装层按已删除处理。
    /// Delete an object from RGW storage
    pub fn rgw_delete_object(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        bucket: *const CRgwBucket,
        obj: *const CRgwObject,
    ) -> c_int;

    // 查询对象状态和属性，成功后由调用方释放输出中的字符串。
    /// Get object metadata without reading content
    pub fn rgw_head_object(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        bucket: *const CRgwBucket,
        obj: *const CRgwObject,
        meta: *mut CRgwObjectMeta,
    ) -> c_int;

    // 按前缀、分隔符和起始标记有序列举当前对象，不读取正文。
    /// List objects in a bucket
    pub fn rgw_list_objects(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        bucket: *const CRgwBucket,
        prefix: *const c_char,
        delimiter: *const c_char,
        marker: *const c_char,
        max_keys: u32,
        result: *mut CRgwListResult,
    ) -> c_int;

    // 源和目标各自带桶标识，本存储在两处传入同一个桶。
    /// Copy an object within or between buckets
    pub fn rgw_copy_object(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        src_bucket: *const CRgwBucket,
        src_obj: *const CRgwObject,
        dst_bucket: *const CRgwBucket,
        dst_obj: *const CRgwObject,
    ) -> c_int;

    // 星号排除条件触发目标存在性预查，检查与复制之间仍可能有并发写入。
    /// Copy an object with conditional preconditions
    pub fn rgw_copy_object_conditional(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        src_bucket: *const CRgwBucket,
        src_obj: *const CRgwObject,
        dst_bucket: *const CRgwBucket,
        dst_obj: *const CRgwObject,
        if_match: *const c_char,
        if_nomatch: *const c_char,
    ) -> c_int;

    //=========================================================================
    // Multipart Upload Operations
    //=========================================================================

    // 初始化上传并填入上传标识，此时还没有完成目标对象。
    /// Initialize a multipart upload
    pub fn rgw_multipart_init(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        bucket: *const CRgwBucket,
        obj: *const CRgwObject,
        attrs: *const CRgwObjectMeta,
        upload_id_out: *mut c_char,
        upload_id_len: usize,
    ) -> c_int;

    // 分片编号从一开始，成功返回的标签稍后按编号参与合并。
    /// Upload a part in a multipart upload
    pub fn rgw_multipart_put_part(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        bucket: *const CRgwBucket,
        obj: *const CRgwObject,
        upload_id: *const c_char,
        part_num: u32,
        data: *const u8,
        len: usize,
        etag_out: *mut c_char,
        etag_len: usize,
    ) -> c_int;

    // 包装层按数组下标加一重建分片号，数量按标签个数传入。
    /// Complete a multipart upload
    pub fn rgw_multipart_complete(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        bucket: *const CRgwBucket,
        obj: *const CRgwObject,
        upload_id: *const c_char,
        etags: *const *const c_char,
        count: usize,
    ) -> c_int;

    // 按桶、对象键和上传标识中止指定上传。
    /// Abort a multipart upload
    pub fn rgw_multipart_abort(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        yield_ctx: *mut CRgwYieldContext,
        bucket: *const CRgwBucket,
        obj: *const CRgwObject,
        upload_id: *const c_char,
    ) -> c_int;

    //=========================================================================
    // Memory Management
    //=========================================================================

    // 归还读取分配的正文，不能用于写入时借出的字节。
    /// Free a buffer allocated by rgw_get_object
    pub fn rgw_free_buffer(buffer: *mut CRgwBuffer);

    // 逐个释放查询得到的属性和标签，写入时借用的属性不走此接口。
    /// Free metadata allocated by rgw_head_object
    pub fn rgw_free_object_meta(meta: *mut CRgwObjectMeta);

    // 一次释放条目内字符串、数组和续页标记。
    /// Free list result allocated by rgw_list_objects
    pub fn rgw_free_list_result(result: *mut CRgwListResult);

    // 返回标签输出区所需字节数，已计入结尾的零字节。
    /// Buffer size (incl. NUL) the caller must allocate for an ETag out-param.
    pub fn rgw_get_max_etag_len() -> usize;

    // 上传标识有独立的容量约定，不沿用标签上限。
    /// Buffer size (incl. NUL) the caller must allocate for an upload-id out-param.
    pub fn rgw_get_max_upload_id_len() -> usize;

    //=========================================================================
    // Configuration
    //=========================================================================

    // 读取驱动配置的分块字节上限，存储实例据此选择读取路径。
    /// Get the configured rgw_max_chunk_size (in bytes)
    pub fn rgw_get_max_chunk_size(driver: *mut CRgwDriver) -> u64;

    // 返回包装层持有的静态版本文本，供创建提供者时核验。
    /// Get the RGW wrapper API version string
    pub fn rgw_sal_wrapper_version() -> *const c_char;
}

//=============================================================================
// Safe Rust Wrappers
//=============================================================================

// 接管成功读取的缓冲区，让复制后的返回值脱离 C++ 内存。
/// RAII wrapper for CRgwBuffer that automatically frees on drop
pub struct OwnedRGWBuffer(pub CRgwBuffer);

// 缓冲区离开作用域时执行与分配方配对的释放。
impl Drop for OwnedRGWBuffer {
    // 即使有效长度为零，只要地址非空仍要归还。
    fn drop(&mut self) {
        if !self.0.data.is_null() {
            unsafe {
                // 将原描述符交回包装层，避免用 Rust 分配器释放。
                rgw_free_buffer(&mut self.0);
            }
        }
    }
}

// 只向上层暴露可独立持有的字节。
impl OwnedRGWBuffer {
    // 在原缓冲区仍存活时复制正文。
    /// Convert to Bytes, copying the data
    pub fn to_bytes(&self) -> bytes::Bytes {
        // 空指针不能构造切片，零长度也无需复制。
        if self.0.data.is_null() || self.0.len == 0 {
            bytes::Bytes::new()
        } else {
            unsafe {
                // 仅在描述符报告的有效范围内临时借用。
                let slice = std::slice::from_raw_parts(self.0.data, self.0.len);
                // 复制后即使原描述符被释放，异步流仍能持有正文。
                bytes::Bytes::copy_from_slice(slice)
            }
        }
    }
}

// 仅接管查询输出，写入属性的内存由各自的 CString 持有。
/// RAII wrapper for CRgwObjectMeta
pub struct OwnedRGWObjectMeta(pub CRgwObjectMeta);

// 查询结果析构时统一归还可选字符串。
impl Drop for OwnedRGWObjectMeta {
    // 使用包装层的释放函数逐项处理可能为空的字段。
    fn drop(&mut self) {
        unsafe {
            rgw_free_object_meta(&mut self.0);
        }
    }
}

// 持有本页所有分配，转换出的路径和标记须有独立所有权。
/// RAII wrapper for CRgwListResult
pub struct OwnedRGWListResult(pub CRgwListResult);

// 分页结束、提前退出或正常换页时均随作用域回收。
impl Drop for OwnedRGWListResult {
    // 交回整页描述符，释放范围包含下一页标记。
    fn drop(&mut self) {
        unsafe {
            rgw_free_list_result(&mut self.0);
        }
    }
}

// 从包装层取得标签容量，避免两端各自维护长度常量。
/// Buffer size (incl. NUL) the caller must allocate for an ETag out-param.
///
/// Safe wrapper around [`rgw_get_max_etag_len`]: the FFI call has no safety
/// preconditions (it takes no arguments and only returns a size constant).
pub fn max_etag_len() -> usize {
    unsafe { rgw_get_max_etag_len() }
}

// 为初始化上传单独查询包含结束符的输出容量。
/// Buffer size (incl. NUL) the caller must allocate for an upload-id out-param.
///
/// Safe wrapper around [`rgw_get_max_upload_id_len`]: the FFI call has no safety
/// preconditions (it takes no arguments and only returns a size constant).
pub fn max_upload_id_len() -> usize {
    unsafe { rgw_get_max_upload_id_len() }
}

// 用 Rust 字节向量保存包装层写回的标签或上传标识。
/// A zero-initialized byte buffer sized to receive a NULL-terminated string
/// that the C++ wrapper writes into (etag, upload id).
///
/// The wrapper only copies into this buffer, so ownership never crosses the FFI
/// boundary — the buffer is freed when the `Vec` drops.
pub struct RGWStringBuffer(Vec<u8>);

// 写入期间保持向量容量不变，读取时复制为独立字符串。
impl RGWStringBuffer {
    // 至少预留一个零字节，使未写入的结果也能按空串读取。
    /// Allocate a buffer of `len` bytes
    pub fn with_len(len: usize) -> Self {
        // At least one byte so the buffer is always safely NUL-terminated.
        RGWStringBuffer(vec![0u8; len.max(1)])
    }

    // 借出可写首地址，调用方还须同时传递缓冲区长度。
    /// Mutable pointer to the buffer, to pass as the out-param.
    pub fn as_mut_ptr(&mut self) -> *mut c_char {
        self.0.as_mut_ptr() as *mut c_char
    }

    // 返回可写字节总数，包含留给结束符的位置。
    /// Capacity in bytes, to pass alongside the pointer.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    // 将输出复制到 Rust 字符串，缺失标签由空值表示。
    /// Interpret the (NUL-terminated) contents as an owned `String`, or `None`
    /// if the wrapper left it empty.
    pub fn as_string(&self) -> Option<String> {
        // 依赖包装层在容量内保留结束符，非法编码按替换字符转换。
        let s = unsafe { std::ffi::CStr::from_ptr(self.0.as_ptr() as *const c_char) }
            .to_string_lossy()
            .into_owned();
        // 首字节仍为零时不把空串当成有效标签。
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;

    #[test]
    fn test_buffer_default() {
        let buf = CRgwBuffer::default();
        assert!(buf.data.is_null());
        assert_eq!(buf.len, 0);
    }

    #[test]
    fn test_object_default() {
        let obj = CRgwObject::default();
        assert!(obj.key.is_null());
        assert!(obj.version_id.is_null());
    }

    #[test]
    fn test_object_from_key() {
        let key = CString::new("test-key").unwrap();
        let obj = CRgwObject::from_key(key.as_ptr());
        assert_eq!(obj.key, key.as_ptr());
        assert!(obj.version_id.is_null());
    }

    #[test]
    fn test_object_meta_default() {
        let meta = CRgwObjectMeta::default();
        assert_eq!(meta.size, 0);
        assert!(meta.etag.is_null());
        assert!(meta.content_type.is_null());
        assert_eq!(meta.last_modified, 0);
    }

    #[test]
    fn test_list_result_default() {
        let result = CRgwListResult::default();
        assert!(result.entries.is_null());
        assert_eq!(result.count, 0);
        assert_eq!(result.is_truncated, 0);
        assert!(result.next_marker.is_null());
    }
}
