/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2026 IBM
 *
 * See file COPYING for licensing information.
 */

//! ObjectStore trait implementation using RGW SAL
//!
//! This implements Apache Arrow's `object_store::ObjectStore` trait,
//! routing all I/O operations through Ceph's RGW SAL C API.

use crate::ffi::{
    self, CRgwBucket, CRgwDoutPrefix, CRgwDriver, CRgwObject, OwnedRGWBuffer, OwnedRGWListResult,
    OwnedRGWObjectMeta, RGWStringBuffer,
};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::{
    path::Path, Attributes, CopyMode, CopyOptions, Error as ObjectStoreError, GetOptions, GetRange,
    GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as ObjectStoreResult,
    UpdateVersion,
};
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::sync::{Arc, Mutex};

// 返回的流可以比存储借用活得更久，因此只复制驱动地址，不捕获整个实例。
/// Send+Sync wrapper for driver pointer.
///
/// Methods that return `BoxStream<'static, ...>` (e.g., `delete_stream`, `list`)
/// cannot capture `&self` because the stream outlives the borrow.  The raw
/// pointers must be copied out, but they do not implement `Send`,
/// which async streams require.  This wrapper adds `Send + Sync`.
///
/// Safety: The RGW driver pointer is safe to use from multiple threads
#[derive(Clone, Copy, Debug)]
struct SendPtr(*mut CRgwDriver);

// 将地址移到其他线程的前提是外部驱动在任务结束前一直有效。
unsafe impl Send for SendPtr {}
// 共享地址依赖驱动自身的并发访问约定。
unsafe impl Sync for SendPtr {}

// 在异步状态和同步调用之间转换驱动指针。
impl SendPtr {
    // 包装地址不会取得驱动所有权。
    fn new(ptr: *mut CRgwDriver) -> Self {
        Self(ptr)
    }
    // 每次进入包装层才取出原始指针。
    fn as_ptr(&self) -> *mut CRgwDriver {
        self.0
    }
}

// 用只读指针保存随流传递的日志上下文。
/// Send+Sync wrapper for dpp pointer (see [`SendPtr`]).
#[derive(Clone, Copy, Debug)]
struct SendConstPtr(*const CRgwDoutPrefix);

// 流跨线程移动时，日志对象仍由外部持有。
unsafe impl Send for SendConstPtr {}
// 多个任务可借用同一上下文，包装本身不提供互斥。
unsafe impl Sync for SendConstPtr {}

// 将日志对象的借用地址保存在流的状态中。
impl SendConstPtr {
    // 只复制指针，不复制日志对象。
    fn new(ptr: *const CRgwDoutPrefix) -> Self {
        Self(ptr)
    }
    // 向 C 接口提供原来的只读地址。
    fn as_ptr(&self) -> *const CRgwDoutPrefix {
        self.0
    }
}

// 驱动配置返回零时按每块 4 MiB 读取，避免分块循环无法前进。
const DEFAULT_CHUNK_SIZE: u64 = 4 * 1024 * 1024;

// 拒绝含内嵌零字节的输入，避免 C 端只看到截断的键或属性。
/// Convert a string to CString, returning an ObjectStore error on failure.
fn str_to_cstring(s: &str) -> ObjectStoreResult<CString> {
    CString::new(s).map_err(|e| object_store::Error::Generic {
        store: "rgw",
        source: Box::new(e),
    })
}

// 一个实例固定桶和租户，每次调用再指定桶内对象路径。
/// ObjectStore implementation that uses RGW directly
///
/// This store holds raw pointers to Ceph's RGW driver and DoutPrefixProvider.
/// These pointers must remain valid for the lifetime of this store.
pub struct RGWObjectStore {
    // 借用执行对象操作的 SAL 驱动。
    driver: *mut CRgwDriver,
    // 日志上下文须覆盖本实例派生的流和上传任务。
    dpp: *const CRgwDoutPrefix,
    // URL 主机部分，传给包装层定位桶。
    bucket: String,
    // 空串代表默认租户，同名桶按租户隔离。
    tenant: String,
    /// Path prefix for debugging/logging (not functionally needed due to
    /// 1:1 bucket-to-db mapping, kept for debug/logging only)
    // 只记录基址中的目录部分，不重复加到实际键上。
    prefix: String,
    // 单次分块读取的最大字节数，也是选择一次读取的阈值。
    chunk_size: u64,
    /// resolve the bucket in the vector-bucket namespace (true) or the S3
    /// bucket namespace (false). fixed for the store's lifetime
    // 真值查向量桶，假值查普通桶，异步任务也要保留此选择。
    use_vector_bucket: bool,
}

// Safety: The raw pointers reference RGW driver and DoutPrefixProvider which
// are thread-safe -- they are shared across RGW request threads and RGW
// provides atomic readers/writers for concurrent object access.
// 实例跨线程移动不改变外部句柄的所有者。
unsafe impl Send for RGWObjectStore {}
// 共享实例依赖外部句柄可并发访问，字段中没有对象级写锁。
unsafe impl Sync for RGWObjectStore {}

// 写入时让属性描述符指向这些字符串，直到同步调用返回才可释放。
/// Helper struct to hold CStrings for attributes (ensures they live long enough for FFI call)
/// Holds CStrings alive during FFI calls to prevent dangling pointers.
/// Fields are not directly read but must remain in scope while their
/// raw pointers are passed to C code.
struct AttributesCStrings {
    // 持有媒体类型对应的零结尾字节。
    _content_type: Option<CString>,
    // 保存正文编码声明，不改变正文字节。
    _content_encoding: Option<CString>,
    // 为内容处置方式及文件名提供稳定地址。
    _content_disposition: Option<CString>,
    // 为可选语言标识保留存储空间。
    _content_language: Option<CString>,
    // 保存缓存策略原文供包装层复制。
    _cache_control: Option<CString>,
    // 所有自定义属性共用这一份序列化结果。
    _metadata_json: Option<CString>,
}

// 统一构造跨语言调用参数并还原查询结果和错误。
impl RGWObjectStore {
    // 固定桶身份并在创建时读取分块配置，后续流沿用该值。
    /// Create a new RGWObjectStore
    ///
    /// Reads `rgw_max_chunk_size` from the driver's config to set the
    /// streaming read chunk size.
    ///
    /// # Safety
    /// The caller must ensure that `driver` and `dpp` pointers remain valid
    /// for the lifetime of this store and any clones.
    pub unsafe fn new(
        driver: *mut CRgwDriver,
        dpp: *const CRgwDoutPrefix,
        bucket: &str,
        tenant: &str,
        prefix: &str,
        use_vector_bucket: bool,
    ) -> Self {
        // 从当前驱动取字节上限，避免每次拉取分块都查询配置。
        let chunk_size = ffi::rgw_get_max_chunk_size(driver);
        Self {
            driver,
            dpp,
            // 复制名称和路径，解除对提供者临时字符串的借用。
            bucket: bucket.to_string(),
            tenant: tenant.to_string(),
            prefix: prefix.to_string(),
            // 正值直接作为步长，零值改用默认上限。
            chunk_size: if chunk_size > 0 {
                chunk_size
            } else {
                DEFAULT_CHUNK_SIZE
            },
            use_vector_bucket,
        }
    }

    // 为本次调用分配桶名，返回值须覆盖桶描述符的使用期。
    /// Get bucket name as C string
    fn bucket_cstr(&self) -> ObjectStoreResult<CString> {
        str_to_cstring(&self.bucket)
    }

    // 默认租户也先转换为空串，组装桶标识时再转为空指针。
    /// Get tenant as C string (empty string for default tenant)
    fn tenant_cstr(&self) -> ObjectStoreResult<CString> {
        str_to_cstring(&self.tenant)
    }

    // 将两个调用方持有的字符串连同桶入口类型封装为借用视图。
    /// Build an CRgwBucket from pre-constructed CStrings
    fn make_bucket(bucket_c: &CString, tenant_c: &CString, is_vector_bucket: bool) -> CRgwBucket {
        // 只在租户名非空时传地址，空指针让包装层保留默认租户。
        let tenant_ptr = if tenant_c.as_bytes().is_empty() {
            std::ptr::null()
        } else {
            tenant_c.as_ptr()
        };
        // 命名空间由会话指定，不能根据桶名猜测。
        CRgwBucket::new(bucket_c.as_ptr(), tenant_ptr, is_vector_bucket)
    }


    // 同时返回字符串所有者和借用其地址的属性结构，两者必须一同保活。
    /// Convert object_store Attributes to C-compatible format
    /// Returns (CStrings holder, CRgwObjectMeta with pointers into the CStrings)
    fn attributes_to_c_meta(
        attributes: &object_store::Attributes,
    ) -> ObjectStoreResult<(AttributesCStrings, ffi::CRgwObjectMeta)> {
        use std::collections::HashMap;

        // 未指定的标准属性稍后以空指针表示。
        let mut content_type: Option<CString> = None;
        let mut content_encoding: Option<CString> = None;
        let mut content_disposition: Option<CString> = None;
        let mut content_language: Option<CString> = None;
        let mut cache_control: Option<CString> = None;
        // 自定义元数据先按键归集，再一次性编码为 JSON。
        let mut custom_metadata: HashMap<String, String> = HashMap::new();

        // 逐项区分有专用字段的标准属性和用户自定义键值。
        for (attr, value) in attributes.iter() {
            let value_str = value.as_ref();
            match attr {
                // 媒体类型直接传给 RGW 的内容类型属性。
                object_store::Attribute::ContentType => {
                    content_type = Some(str_to_cstring(value_str)?);
                }
                // 保存编码声明，遇到内嵌零字节就中止本次转换。
                object_store::Attribute::ContentEncoding => {
                    content_encoding = Some(str_to_cstring(value_str)?);
                }
                // 文件名等处置信息作为一个完整字段传递。
                object_store::Attribute::ContentDisposition => {
                    content_disposition = Some(str_to_cstring(value_str)?);
                }
                // 正文语言单独保存，不混入自定义属性。
                object_store::Attribute::ContentLanguage => {
                    content_language = Some(str_to_cstring(value_str)?);
                }
                // 缓存指令保持原文，由读取方解释。
                object_store::Attribute::CacheControl => {
                    cache_control = Some(str_to_cstring(value_str)?);
                }
                // 这里只保存逻辑键名，包装层写入时再补 RGW 元数据前缀。
                object_store::Attribute::Metadata(key) => {
                    custom_metadata.insert(key.to_string(), value_str.to_string());
                }
                // 跳过本适配器尚未映射的扩展属性。
                _ => {
                    // Ignore unknown attributes (Attribute is non-exhaustive)
                }
            }
        }

        // Serialize custom metadata to JSON
        // 没有自定义键值时省去序列化并传空指针。
        let metadata_json = if !custom_metadata.is_empty() {
            Some(str_to_cstring(
                // 序列化失败直接返回存储错误，尚未向后端发出写请求。
                &serde_json::to_string(&custom_metadata).map_err(|e| {
                    ObjectStoreError::Generic {
                        store: "RGW",
                        source: Box::new(e),
                    }
                })?,
            )?)
        } else {
            None
        };

        // 写入只传用户属性，正文长度取自缓冲区，标签和时间交给后端生成。
        let meta = ffi::CRgwObjectMeta {
            size: 0,
            etag: std::ptr::null_mut(),
            // 仅借出已有字符串的地址，缺失属性不以空字符串替代。
            content_type: content_type
                .as_ref()
                .map_or(std::ptr::null_mut(), |s| s.as_ptr() as *mut _),
            last_modified: 0,
            last_modified_ns: 0,
            content_encoding: content_encoding
                .as_ref()
                .map_or(std::ptr::null_mut(), |s| s.as_ptr() as *mut _),
            content_disposition: content_disposition
                .as_ref()
                .map_or(std::ptr::null_mut(), |s| s.as_ptr() as *mut _),
            content_language: content_language
                .as_ref()
                .map_or(std::ptr::null_mut(), |s| s.as_ptr() as *mut _),
            cache_control: cache_control
                .as_ref()
                .map_or(std::ptr::null_mut(), |s| s.as_ptr() as *mut _),
            // 自定义属性通过一个可空指针跨越接口边界。
            metadata: metadata_json
                .as_ref()
                .map_or(std::ptr::null_mut(), |s| s.as_ptr() as *mut _),
        };

        // 移动字符串所有者不会移动其堆上字节，前面取得的地址继续有效。
        let cstrings = AttributesCStrings {
            _content_type: content_type,
            _content_encoding: content_encoding,
            _content_disposition: content_disposition,
            _content_language: content_language,
            _cache_control: cache_control,
            _metadata_json: metadata_json,
        };

        // 调用方必须在使用完描述符后才能丢弃第一项。
        Ok((cstrings, meta))
    }

    // 路径已包含 Lance 基址对应的目录，再拼接前缀会使键重复。
    /// Convert path to C string key
    fn path_to_cstr(&self, path: &Path) -> ObjectStoreResult<CString> {
        str_to_cstring(path.as_ref())
    }

    // 只按键操作当前对象，不指定历史实例号。
    fn make_obj(key: &CString) -> CRgwObject {
        CRgwObject::from_key(key.as_ptr())
    }

    // 返回创建实例时记录的前缀，读写路径不调用它拼键。
    /// Get the prefix for this store
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    // 在本页释放前复制索引条目，无需逐个读取对象正文。
    /// Build the metadata of a listed object.
    ///
    /// The etag and the full resolution timestamp are what let a caller tell two
    /// objects with the same key apart: an object that is deleted and written again
    /// keeps its key, and its size and its mtime in seconds may be unchanged.
    unsafe fn entry_meta(entry: &ffi::CRgwListEntry) -> ObjectMeta {
        // 包装层保证成功返回的条目有键名，转换后不再借用数组。
        let key = CStr::from_ptr(entry.key).to_string_lossy().into_owned();
        // 空标签保持缺失，有值则复制以供调用方区分同名对象。
        let e_tag = if entry.etag.is_null() {
            None
        } else {
            Some(CStr::from_ptr(entry.etag).to_string_lossy().into_owned())
        };
        // Keys written through this store are already percent-encoded
        // 优先按已有编码解析键，解析失败才用路径构造器兜底。
        let location = Path::parse(&key).unwrap_or_else(|_| Path::from(key));
        ObjectMeta {
            location,
            // 同时保留秒与纳秒，减少同秒重写被误认作同一对象的机会。
            last_modified: Self::timestamp(entry.last_modified, entry.last_modified_ns),
            size: entry.size,
            e_tag,
            // 即使条目带有实例号，本适配器也不返回版本标识。
            version: None,
        }
    }

    // 将包装层的秒数与秒内纳秒数合并为 UTC 时间。
    /// Convert an RGW timestamp to a chrono one, keeping the sub-second part
    fn timestamp(seconds: i64, nanoseconds: i32) -> chrono::DateTime<chrono::Utc> {
        // 先把负纳秒钳到零，避免转为无符号数后变成极大值。
        chrono::DateTime::from_timestamp(seconds, nanoseconds.max(0) as u32)
            // 无法表示的时间退回当前时刻，此值不能代表真实修改时间。
            .unwrap_or_else(chrono::Utc::now)
    }

    /// Convert errno to ObjectStore error (test-only public accessor)
    #[cfg(test)]
    pub fn errno_to_error_for_test(
        &self,
        errno: i32,
        path: &Path,
        op: &str,
    ) -> object_store::Error {
        Self::errno_to_error(errno, path, op)
    }

    // 按包装层返回的负错误码分类，使上层可以区分缺失、冲突与条件失败。
    /// Convert errno to ObjectStore error.
    /// Common RGW/RADOS codes are mapped explicitly; unmapped codes fall
    /// through to Generic with the raw errno in the message.
    fn errno_to_error(errno: i32, path: &Path, op: &str) -> object_store::Error {
        match errno {
            // 对象或桶不存在时保留传入路径，列举调用会特意带上桶名。
            -2 => object_store::Error::NotFound {
                // ENOENT
                path: path.to_string(),
                source: format!("{} failed: object not found", op).into(),
            },
            // 操作不被允许时以通用错误保留操作名称。
            -1 => object_store::Error::Generic {
                // EPERM
                store: "rgw",
                source: format!("{} failed: operation not permitted", op).into(),
            },
            // 访问被拒绝与对象不存在分开报告。
            -13 => object_store::Error::Generic {
                // EACCES
                store: "rgw",
                source: format!("{} failed: permission denied", op).into(),
            },
            // 创建冲突带上已有对象的路径。
            -17 => object_store::Error::AlreadyExists {
                // EEXIST
                path: path.to_string(),
                source: format!("{} failed: object already exists", op).into(),
            },
            // 参数非法时不在此层调整参数重试。
            -22 => object_store::Error::Generic {
                // EINVAL
                store: "rgw",
                source: format!("{} failed: invalid argument", op).into(),
            },
            // 后端空间耗尽时将原因交给上层。
            -28 => object_store::Error::Generic {
                // ENOSPC
                store: "rgw",
                source: format!("{} failed: no space left on device", op).into(),
            },
            // 键过长时不能截断后重试，否则会指向不同对象。
            -36 => object_store::Error::Generic {
                // ENAMETOOLONG
                store: "rgw",
                source: format!("{} failed: object key too long", op).into(),
            },
            // 后端缺少操作能力时返回可区分的接口错误。
            -95 => object_store::Error::NotSupported {
                // ENOTSUP
                source: format!("{} not supported by RGW backend", op).into(),
            },
            // 直接返回的 RGW 前置条件错误与条件写的取消标志分开处理。
            -2015 => object_store::Error::Precondition {
                // ERR_PRECONDITION_FAILED
                path: path.to_string(),
                source: format!("{} failed: precondition failed", op).into(),
            },
            // 未修改是条件读取的独立结果，不能当作空正文。
            -2016 => object_store::Error::NotModified {
                // ERR_NOT_MODIFIED
                path: path.to_string(),
                source: format!("{} failed: not modified", op).into(),
            },
            // 其余错误保留原始数值，避免丢失后端失败原因。
            _ => object_store::Error::Generic {
                store: "rgw",
                source: format!("{} failed with errno {}", op, errno).into(),
            },
        }
    }
}

impl std::fmt::Display for RGWObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.prefix.is_empty() {
            write!(f, "RGWObjectStore(bucket={})", self.bucket)
        } else {
            write!(
                f,
                "RGWObjectStore(bucket={}, prefix={})",
                self.bucket, self.prefix
            )
        }
    }
}

impl std::fmt::Debug for RGWObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RGWObjectStore")
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("driver", &format!("{:p}", self.driver))
            .finish()
    }
}

// 将 Lance 的对象操作直接交给进程内 SAL 包装层，绕过 HTTP 请求处理。
#[async_trait]
impl ObjectStore for RGWObjectStore {
    // 按写入模式选择覆盖、排他创建或标签匹配更新。
    /// Write an object to RGW.
    ///
    /// Supports three modes:
    /// - `Overwrite`: unconditional write (creates or replaces)
    /// - `Create`: write only if the object does not exist (if-none-match: *)
    /// - `Update`: write only if the existing ETag matches (if-match)
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        // 先持有桶名和租户字符串，再借出地址供本次写入使用。
        let bucket = self.bucket_cstr()?;
        let tenant = self.tenant_cstr()?;
        // 选定入口后，同名普通桶和向量桶不会仅凭名字混用。
        let rgw_bucket = Self::make_bucket(&bucket, &tenant, self.use_vector_bucket);
        // 以传入路径定位当前对象，键名在整个写入期间有效。
        let key = self.path_to_cstr(location)?;
        let obj = Self::make_obj(&key);
        // 合并为连续字节，包装层按指针和字节长度接收完整正文。
        let bytes: Bytes = payload.into();

        // Convert attributes to C strings (must live for duration of FFI call)
        // 保留属性字符串的所有者，描述符本身只含借用地址。
        let (attrs_cstrings, attrs_meta) = Self::attributes_to_c_meta(&opts.attributes)?;
        // 没有属性时传空指针，包装层跳过用户属性转换。
        let attrs_ptr = if opts.attributes.is_empty() {
            std::ptr::null()
        } else {
            &attrs_meta as *const ffi::CRgwObjectMeta
        };

        // 写入模式决定传给原子写入器完成阶段的前置条件。
        match opts.mode {
            // 覆盖允许新增或替换，不要求旧对象具有特定标签。
            PutMode::Overwrite => {
                // 缓冲区只借用正文，不能按读取结果交给包装层释放。
                let buf = ffi::CRgwBuffer {
                    data: bytes.as_ptr() as *mut u8,
                    len: bytes.len(),
                };
                // 按包装层规定的容量预留新标签及结束符。
                let mut etag_buf = RGWStringBuffer::with_len(ffi::max_etag_len());
                let result = unsafe {
                    // 包装层先传入正文，再以空块结束数据流，最后调用写入器的完成接口。
                    ffi::rgw_put_object(
                        self.driver,
                        self.dpp,
                        // 不传协程上下文，当前任务直接等待包装层返回。
                        std::ptr::null_mut(),
                        &rgw_bucket,
                        &obj,
                        &buf,
                        attrs_ptr,
                        etag_buf.as_mut_ptr(),
                        etag_buf.len(),
                    )
                };

                // Keep attrs_cstrings alive until after FFI call
                // 不论写入成败，返回后包装层都已结束对属性的借用。
                drop(attrs_cstrings);

                // 若 RADOS 写对象头超时，结果仍不确定，后端保留待核索引项，本层不重放正文。
                if result != 0 {
                    return Err(Self::errno_to_error(result, location, "put"));
                }
                // RADOS 先预备索引项，再写对象头并异步提交索引更新，此处不等待索引回调。
                // 仅在调用成功后提取新标签，接口不返回版本号。
                let e_tag = etag_buf.as_string();
                Ok(PutResult {
                    e_tag,
                    version: None,
                })
            }
            // 排他创建把存在性判断交给后端，省去先查再写的竞争窗口。
            PutMode::Create => {
                // 星号表示任何已存在的当前对象都会阻止创建。
                let if_nomatch = str_to_cstring("*")?;
                // 取消标志独立于函数返回码，由包装层回填。
                let mut canceled: c_int = 0;
                // 条件检查在完成阶段发生，正文仍需先交给写入器。
                let buf = ffi::CRgwBuffer {
                    data: bytes.as_ptr() as *mut u8,
                    len: bytes.len(),
                };
                // 为实际创建成功时的标签准备输出空间。
                let mut etag_buf = RGWStringBuffer::with_len(ffi::max_etag_len());

                let result = unsafe {
                    // 只设置排除条件，包装层会把前置条件失败转成零返回码加取消标志。
                    ffi::rgw_put_object_conditional(
                        self.driver,
                        self.dpp,
                        std::ptr::null_mut(),
                        &rgw_bucket,
                        &obj,
                        &buf,
                        std::ptr::null(),
                        if_nomatch.as_ptr(),
                        &mut canceled,
                        attrs_ptr,
                        etag_buf.as_mut_ptr(),
                        etag_buf.len(),
                    )
                };

                // Keep attrs_cstrings alive until after FFI call
                // 写入器已返回，条件不成立时同样可以释放属性。
                drop(attrs_cstrings);

                // 先传播底层错误，避免把存储故障解释成同名冲突。
                if result != 0 {
                    return Err(Self::errno_to_error(result, location, "put (create)"));
                }
                // 即使返回码为零，取消的创建也要按目标已存在报告。
                if canceled != 0 {
                    return Err(ObjectStoreError::AlreadyExists {
                        path: location.to_string(),
                        source: "object already exists (conditional create failed)".into(),
                    });
                }
                // 确认未取消后才把输出标签交给调用方。
                let e_tag = etag_buf.as_string();
                Ok(PutResult {
                    e_tag,
                    version: None,
                })
            }
            // 更新只采用旧标签作为条件，版本号不能代替它。
            PutMode::Update(UpdateVersion { e_tag, .. }) => {
                // 缺少标签就拒绝更新，避免退化为无条件覆盖。
                let etag_str = e_tag.ok_or_else(|| ObjectStoreError::Generic {
                    store: "rgw",
                    source: "PutMode::Update requires e_tag".into(),
                })?;
                // 拒绝含零字节的标签，防止后端只比较部分内容。
                let if_match =
                    CString::new(etag_str.as_str()).map_err(|_| ObjectStoreError::Generic {
                        store: "rgw",
                        source: "invalid etag string".into(),
                    })?;
                // 另设取消输出，以区分正常完成和比较失败。
                let mut canceled: c_int = 0;
                // 旧标签用于比较，正文缓冲区提供待替换的新内容。
                let buf = ffi::CRgwBuffer {
                    data: bytes.as_ptr() as *mut u8,
                    len: bytes.len(),
                };
                // 新标签单独接收，不覆盖条件所借用的旧标签。
                let mut etag_buf = RGWStringBuffer::with_len(ffi::max_etag_len());

                let result = unsafe {
                    // 仅传匹配条件，由写入器在完成阶段核对当前对象。
                    ffi::rgw_put_object_conditional(
                        self.driver,
                        self.dpp,
                        std::ptr::null_mut(),
                        &rgw_bucket,
                        &obj,
                        &buf,
                        if_match.as_ptr(),
                        std::ptr::null(),
                        &mut canceled,
                        attrs_ptr,
                        etag_buf.as_mut_ptr(),
                        etag_buf.len(),
                    )
                };

                // Keep attrs_cstrings alive until after FFI call
                drop(attrs_cstrings);

                // 包装层未转换为取消的错误沿原操作路径返回。
                if result != 0 {
                    return Err(Self::errno_to_error(result, location, "put (update)"));
                }
                // 标签不匹配或完成时匹配目标已消失都可能表现为取消。
                if canceled != 0 {
                    return Err(ObjectStoreError::Precondition {
                        path: location.to_string(),
                        source: "conditional update failed (etag mismatch or object not found)"
                            .into(),
                    });
                }
                // 只在比较成功且未取消时返回新标签，不自动重试旧条件。
                let e_tag = etag_buf.as_string();
                Ok(PutResult {
                    e_tag,
                    version: None,
                })
            }
        }
    }

    // 先查询对象大小和属性，再根据请求范围决定何时读取正文。
    /// Read an object (or byte range) from RGW.
    ///
    /// Two read paths depending on the requested size:
    /// - **Small read** (`total_len <= chunk_size`): single `rgw_get_object` call,
    ///   data copied into Rust-owned `Bytes` via `OwnedRGWBuffer::to_bytes()`.
    /// - **Chunked read** (`total_len > chunk_size`): returns a lazy stream that
    ///   reads one chunk per `rgw_get_object` call.  Uses `SendPtr`/`SendConstPtr`
    ///   because the returned stream is `'static` and cannot borrow `&self`.
    async fn get_opts(&self, location: &Path, opts: GetOptions) -> ObjectStoreResult<GetResult> {
        // 查询失败立即返回，后续范围界限采用这次查询到的大小。
        let (meta, attributes) = self.head_opts(location).await?;

        // HEAD request
        // 仅查元数据时返回空字节流，跳过后面的条件和范围处理。
        if opts.head {
            return Ok(GetResult {
                payload: GetResultPayload::Stream(stream::once(async { Ok(Bytes::new()) }).boxed()),
                range: 0..0,
                meta,
                attributes,
            });
        }

        // 任一标签或时间条件存在时，小范围读取改用条件接口。
        let has_conditionals = opts.if_match.is_some()
            || opts.if_none_match.is_some()
            || opts.if_modified_since.is_some()
            || opts.if_unmodified_since.is_some();

        // 可选标签只有在存在时才转成 C 字符串，转换失败直接返回。
        let if_match_c = opts.if_match.as_deref().map(str_to_cstring).transpose()?;
        let if_nomatch_c = opts
            .if_none_match
            .as_deref()
            .map(str_to_cstring)
            .transpose()?;
        // 时间条件按 Unix 整秒传递，舍去亚秒部分。
        let if_mod_since = opts.if_modified_since.map(|t| t.timestamp());
        let if_unmod_since = opts.if_unmodified_since.map(|t| t.timestamp());

        // 查询与正文读取分开执行，后续读取时对象可能已经变化。
        let obj_size = meta.size;

        // Resolve the byte range to read
        // 将各类范围统一成起点包含、终点不包含的字节区间。
        let (range_start, range_end) = match &opts.range {
            Some(GetRange::Bounded(range)) => {
                // 有界读取从末尾或更后开始时直接报错。
                if range.start >= obj_size {
                    return Err(ObjectStoreError::Generic {
                        store: "rgw",
                        source: format!(
                            "range start {} exceeds object size {}",
                            range.start, obj_size
                        )
                        .into(),
                    });
                }
                // 终点超出对象时截到查询所得的末尾。
                (range.start, range.end.min(obj_size))
            }
            // 只指定偏移时，从该位置一直读到对象末尾。
            Some(GetRange::Offset(start)) => {
                // 与有界读取一样，起点必须落在对象内。
                if *start >= obj_size {
                    return Err(ObjectStoreError::Generic {
                        store: "rgw",
                        source: format!("offset {} exceeds object size {}", start, obj_size).into(),
                    });
                }
                (*start, obj_size)
            }
            // 尾部长度超过对象大小时从零开始，避免无符号减法下溢。
            Some(GetRange::Suffix(len)) => {
                let start = obj_size.saturating_sub(*len);
                (start, obj_size)
            }
            // 未指定范围时使用整个对象。
            None => (0, obj_size),
        };

        // 这里直接相减，依赖有界请求的终点不小于起点。
        let total_len = range_end - range_start;

        // 空区间只返回已有元数据，不再提交条件读取。
        if total_len == 0 {
            return Ok(GetResult {
                payload: GetResultPayload::Stream(stream::once(async { Ok(Bytes::new()) }).boxed()),
                meta,
                range: range_start..range_end,
                attributes,
            });
        }

        // For small reads (<= one chunk), use a single FFI call -- no overhead
        // 恰好一块也在返回前读完，跨条带的拼接由包装层负责。
        if total_len <= self.chunk_size {
            // 在同步读取期间保留桶名、租户和对象键。
            let bucket = self.bucket_cstr()?;
            let tenant = self.tenant_cstr()?;
            let rgw_bucket = Self::make_bucket(&bucket, &tenant, self.use_vector_bucket);
            let key = self.path_to_cstr(location)?;
            let obj = Self::make_obj(&key);

            let bytes = {
                // 用空描述符接收包装层分配的正文。
                let mut buffer = ffi::CRgwBuffer::default();
                // 根据条件是否存在选择一次调用，避免把缺失的条件当成空值比较。
                let result = if has_conditionals {
                    unsafe {
                        // 交给 SAL 读取操作检查条件，缺失的标签或时间分别传空指针。
                        ffi::rgw_get_object_conditional(
                            self.driver,
                            self.dpp,
                            std::ptr::null_mut(),
                            &rgw_bucket,
                            &obj,
                            range_start,
                            total_len,
                            if_match_c.as_ref().map_or(std::ptr::null(), |c| c.as_ptr()),
                            if_nomatch_c
                                .as_ref()
                                .map_or(std::ptr::null(), |c| c.as_ptr()),
                            if_mod_since
                                .as_ref()
                                .map_or(std::ptr::null(), |v| v as *const i64),
                            if_unmod_since
                                .as_ref()
                                .map_or(std::ptr::null(), |v| v as *const i64),
                            &mut buffer,
                        )
                    }
                } else {
                    unsafe {
                        // 无条件时只传起始偏移与字节数，后端可能按当前对象大小截短。
                        ffi::rgw_get_object(
                            self.driver,
                            self.dpp,
                            std::ptr::null_mut(),
                            &rgw_bucket,
                            &obj,
                            range_start,
                            total_len,
                            &mut buffer,
                        )
                    }
                };
                // 小范围读取失败在返回流之前报告，保留条件失败等具体类别。
                if result != 0 {
                    return Err(Self::errno_to_error(result, location, "get"));
                }
                // 复制到独立字节后立即归还包装层分配的内存。
                OwnedRGWBuffer(buffer).to_bytes()
            };
            // object_store callers (lance) slice the result by the requested
            // length, so a short read must be an error, never a shorter buffer.
            // 上层会按请求长度切片，实际字节数不符时拒绝交付。
            if bytes.len() as u64 != total_len {
                return Err(ObjectStoreError::Generic {
                    store: "rgw",
                    source: format!(
                        "short read of {}: got {} of {} bytes at offset {}",
                        location,
                        bytes.len(),
                        total_len,
                        range_start
                    )
                    .into(),
                });
            }

            // 这里的流只交付一次已读好的字节，不再访问后端。
            return Ok(GetResult {
                payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
                meta,
                range: range_start..range_end,
                attributes,
            });
        }

        // Chunked read: stream that yields one chunk per rgw_get_object call.
        // Uses SendPtr/SendConstPtr because the stream is 'static (outlives &self).
        // 大范围读取把名称复制进流，调用结束后仍可按需发起读取。
        let bucket_name = self.bucket.clone();
        let tenant_name = self.tenant.clone();
        let key_str: String = location.as_ref().to_string();
        // 仅携带驱动和日志地址，流存活期间外部对象必须保持有效。
        let driver = SendPtr::new(self.driver);
        let dpp = SendConstPtr::new(self.dpp);
        // 固定每块上限与桶类型，跨轮只推进字节偏移。
        let chunk_size = self.chunk_size;
        let use_vector_bucket = self.use_vector_bucket;

        // 每次拉取最多读取一块，丢弃流会跳过尚未请求的其余范围。
        let chunk_stream = stream::unfold(range_start, move |offset| {
            // 每轮任务独立持有名称，下一轮仍需复用闭包中的原值。
            let bucket_name = bucket_name.clone();
            let tenant_name = tenant_name.clone();
            let key_str = key_str.clone();

            async move {
                // 达到区间右端即结束，错误分支也以该偏移终止后续读取。
                if offset >= range_end {
                    return None;
                }

                // 最后一块只请求尚未交付的字节数。
                let chunk_len = chunk_size.min(range_end - offset);
                // 桶名转换失败时先发出一个错误，再把游标推进到终点。
                let bucket_c = match CString::new(bucket_name.as_str()) {
                    Ok(c) => c,
                    Err(e) => {
                        return Some((
                            Err(object_store::Error::Generic {
                                store: "rgw",
                                source: Box::new(e),
                            }),
                            range_end,
                        ))
                    }
                };
                // 键含零字节时终止整段读取，不能以截断的键继续。
                let key_c = match CString::new(key_str.as_str()) {
                    Ok(c) => c,
                    Err(e) => {
                        return Some((
                            Err(object_store::Error::Generic {
                                store: "rgw",
                                source: Box::new(e),
                            }),
                            range_end,
                        ))
                    }
                };
                // 租户转换失败也要终止，不能退回默认租户。
                let tenant_c = match CString::new(tenant_name.as_str()) {
                    Ok(c) => c,
                    Err(e) => {
                        return Some((
                            Err(object_store::Error::Generic {
                                store: "rgw",
                                source: Box::new(e),
                            }),
                            range_end,
                        ))
                    }
                };
                // 每轮用同一租户与入口类型重新构造桶的借用视图。
                let rgw_bucket =
                    RGWObjectStore::make_bucket(&bucket_c, &tenant_c, use_vector_bucket);
                // 每块都按当前键读取，没有绑定首次查询时的版本。
                let obj = CRgwObject::from_key(key_c.as_ptr());

                // 为本轮单独接收正文，不跨轮保存 C 指针。
                let mut buffer = ffi::CRgwBuffer::default();
                let result = unsafe {
                    // 分块路径始终调用普通读取接口，未传递前面解析的标签或时间条件。
                    ffi::rgw_get_object(
                        driver.as_ptr(),
                        dpp.as_ptr(),
                        std::ptr::null_mut(),
                        &rgw_bucket,
                        &obj,
                        offset,
                        chunk_len,
                        &mut buffer,
                    )
                };

                // 失败作为流元素交付，已交付的块不会撤回，本流也不重试。
                if result != 0 {
                    return Some((
                        Err(object_store::Error::Generic {
                            store: "rgw",
                            source: format!(
                                "get chunk at offset {} failed with errno {}",
                                offset, result
                            )
                            .into(),
                        }),
                        range_end,
                    ));
                }

                // 将本块复制到 Rust 后再向消费者移交，原缓冲区在此释放。
                let bytes = OwnedRGWBuffer(buffer).to_bytes();
                // 尚未到达终点却没有数据时必须报错，否则下轮偏移不会前进。
                if bytes.is_empty() {
                    // the object was truncated after its size was read. the
                    // offset would not advance,
                    return Some((
                        Err(object_store::Error::Generic {
                            store: "rgw",
                            source: format!(
                                "read at offset {} returned no data, before the end of the range ({})",
                                offset, range_end
                            )
                            .into(),
                        }),
                        range_end,
                    ));
                }
                // 非空短块按实际读取量推进，剩余区间留给下一轮。
                let next_offset = offset + bytes.len() as u64;
                Some((Ok(bytes), next_offset))
            }
        });

        // 此时只创建了流，首块和后续块的错误要在消费时观察。
        Ok(GetResult {
            payload: GetResultPayload::Stream(chunk_stream.boxed()),
            meta,
            range: range_start..range_end,
            attributes,
        })
    }

    // 将输入路径逐项转换为删除任务，错误也按输入次序交付。
    /// Delete objects from a stream of paths, up to 10 concurrently.
    ///
    /// The returned stream owns all its data (no borrowed references from
    /// `&self`).  Driver/dpp pointers are copied into Send+Sync wrappers.
    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectStoreResult<Path>>,
    ) -> BoxStream<'static, ObjectStoreResult<Path>> {
        // 返回的流独立持有桶信息，两个外部句柄仍需在消费期间有效。
        let driver = SendPtr::new(self.driver);
        let dpp = SendConstPtr::new(self.dpp);
        let bucket = self.bucket.clone();
        let tenant = self.tenant.clone();
        let use_vector_bucket = self.use_vector_bucket;

        // 每个输入元素产生一个任务，创建流本身不会执行删除。
        locations
            .map(move |location_result| {
                // 各任务携带自己的桶名和租户，避免借用其他在途任务。
                let bucket = bucket.clone();
                let tenant = tenant.clone();
                async move {
                    // 上游路径本身出错时原样传出，跳过这一次删除。
                    let location = location_result?;
                    // 构造当前任务独占的桶名与租户字符串。
                    let bucket_c = str_to_cstring(&bucket)?;
                    let tenant_c = str_to_cstring(&tenant)?;
                    let rgw_bucket = Self::make_bucket(&bucket_c, &tenant_c, use_vector_bucket);
                    // 直接使用输入路径作为当前对象键。
                    let key_c = str_to_cstring(location.as_ref())?;
                    let obj = CRgwObject::from_key(key_c.as_ptr());

                    let result = unsafe {
                        // 包装层将删除操作返回的对象不存在视为成功，加载桶失败仍会传播。
                        ffi::rgw_delete_object(
                            driver.as_ptr(),
                            dpp.as_ptr(),
                            std::ptr::null_mut(),
                            &rgw_bucket,
                            &obj,
                        )
                    };

                    // ENOENT is already mapped to 0 by rgw_delete_object
                    // 成功返回对应路径，其他返回码保留在该项的通用错误里。
                    if result == 0 {
                        Ok(location)
                    } else {
                        Err(object_store::Error::Generic {
                            store: "rgw",
                            source: format!("delete failed with errno {}", result).into(),
                        })
                    }
                }
            })
            // 最多缓冲十个任务并按输入顺序输出，同步调用不会因此自动分派到十个线程。
            .buffered(10)
            .boxed()
    }

    // 按需逐页列出前缀下的全部对象，向上层逐项交付索引元数据。
    /// List all objects under prefix (flat listing, no delimiter).
    ///
    /// The returned stream owns all its data (see `delete_stream`).
    /// Each page fetches up to 1000 entries via `rgw_list_objects`.
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        // 未指定前缀时从桶根开始，指定目录时按路径分量匹配。
        let prefix_str = prefix
            .map(|p| {
                let s = p.to_string();
                // 空串或已有尾斜杠的前缀保持不变，给其余前缀补斜杠以排除同名开头的邻项。
                if s.is_empty() || s.ends_with('/') {
                    s
                } else {
                    format!("{}/", s)
                }
            })
            .unwrap_or_default();
        // 将桶身份和驱动地址移入流，后续换页不再借用存储实例。
        let bucket = self.bucket.clone();
        let tenant = self.tenant.clone();
        let driver = SendPtr::new(self.driver);
        let dpp = SendConstPtr::new(self.dpp);
        let use_vector_bucket = self.use_vector_bucket;

        // 首次使用空标记，每轮将下一页标记和结束状态一起交回流。
        stream::unfold((String::new(), false), move |(marker, done)| {
            // 各页任务独立持有固定的查询范围，只有标记随页改变。
            let bucket = bucket.clone();
            let tenant = tenant.clone();
            let prefix_str = prefix_str.clone();

            async move {
                // 末页或错误页交付后停止，不再回到空标记重新查询。
                if done {
                    return None;
                }

                // 任一参数含零字节就交付单个错误并标记结束，避免继续发送无效查询。
                macro_rules! try_cstring {
                    ($s:expr) => {
                        match CString::new($s) {
                            Ok(c) => c,
                            Err(e) => {
                                return Some((
                                    vec![Err(object_store::Error::Generic {
                                        store: "rgw",
                                        source: Box::new(e),
                                    })],
                                    (String::new(), true),
                                ))
                            }
                        }
                    };
                }

                // 本页使用独立的桶和租户字符串，保活到包装层调用结束。
                let bucket_c = try_cstring!(bucket.as_str());
                let tenant_c = try_cstring!(tenant.as_str());
                let rgw_bucket =
                    RGWObjectStore::make_bucket(&bucket_c, &tenant_c, use_vector_bucket);
                // 前缀固定查询范围，标记决定从上页之后的哪个位置继续。
                let prefix_c = try_cstring!(prefix_str.as_str());
                let marker_c = try_cstring!(marker.as_str());
                // 空分隔符保留所有层级的完整键，不折叠公共前缀。
                let delimiter_c = try_cstring!("");

                // 每页单独接收数组、条目总数和续页信息。
                let mut result = ffi::CRgwListResult::default();

                let ret = unsafe {
                    // 包装层关闭无序列举和历史版本，每次最多请求一千项。
                    // RADOS 有序列举遇到待完成的索引项时可核查对象状态，再决定是否返回该键。
                    ffi::rgw_list_objects(
                        driver.as_ptr(),
                        dpp.as_ptr(),
                        std::ptr::null_mut(),
                        &rgw_bucket,
                        prefix_c.as_ptr(),
                        delimiter_c.as_ptr(),
                        marker_c.as_ptr(),
                        1000,
                        &mut result,
                    )
                };

                // 查询失败形成最后一个错误页，之前交付的页仍由消费者持有。
                if ret != 0 {
                    // the errno is mapped to a typed error, so that a caller could tell a
                    // missing bucket (ENOENT) apart from any other listing failure.
                    // the bucket is part of the path, since it is the only part of the
                    // error that lance keeps when it converts a "not found"
                    // 将桶名纳入错误路径，使上层转换缺失错误时仍能识别目标桶。
                    let path = Path::from(format!("{}/{}", bucket, prefix_str).as_str());
                    return Some((
                        vec![Err(RGWObjectStore::errno_to_error(ret, &path, "list"))],
                        (String::new(), true),
                    ));
                }

                // 成功才接管整页，在释放前复制所有需跨页使用的数据。
                let owned_result = OwnedRGWListResult(result);
                let entries: Vec<ObjectStoreResult<ObjectMeta>> = unsafe {
                    // 空指针或零条目均按空页处理，避免从空地址创建切片。
                    if owned_result.0.entries.is_null() || owned_result.0.count == 0 {
                        vec![]
                    } else {
                        // 按实际条目数借用数组，不能用请求上限代替。
                        let slice = std::slice::from_raw_parts(
                            owned_result.0.entries,
                            owned_result.0.count,
                        );
                        slice
                            .iter()
                            // 从索引条目复制大小、标签和时间，无需对每个键再查对象。
                            .map(|e| Ok(RGWObjectStore::entry_meta(e)))
                            .collect()
                    }
                };

                // 仅在截断且有标记时复制下一页起点，否则使用空串。
                let next_marker =
                    if owned_result.0.is_truncated != 0 && !owned_result.0.next_marker.is_null() {
                        unsafe {
                            CStr::from_ptr(owned_result.0.next_marker)
                                .to_string_lossy()
                                .into_owned()
                        }
                    } else {
                        String::new()
                    };

                // 未截断即为末页，非空截断页依赖后端提供能前进的标记。
                let is_done = owned_result.0.is_truncated == 0;
                // 空页即使标记为截断也停止，避免无结果地反复拉取。
                let is_done = is_done || entries.is_empty();

                // 将本页条目与下一轮状态分开，原始页内存不随流保存。
                Some((entries, (next_marker, is_done)))
            }
        })
        // 将每页向量展开为逐对象的结果流。
        .flat_map(stream::iter)
        .boxed()
    }

    // 按斜杠只列一层，收齐各页后再返回对象与公共前缀。
    /// List one level of hierarchy using "/" as delimiter.
    ///
    /// Returns objects at the current level and common prefixes (directory-like
    /// groupings).  Uses `self.driver`/`self.dpp` directly since this is an
    /// `async fn(&self)` -- the borrow covers the entire paginated loop.
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
        // 将可选目录转换为包装层使用的查询前缀。
        let prefix_str = match prefix {
            Some(p) => {
                let s = p.to_string();
                // 保留桶根和已有尾斜杠的目录，其余补齐路径分隔符。
                if s.is_empty() || s.ends_with('/') {
                    s
                } else {
                    format!("{}/", s)
                }
            }
            // 无前缀时从桶的第一层开始。
            None => String::new(),
        };

        // 对象和目录跨页分别累积，目录将在最后统一去重。
        let mut objects: Vec<ObjectMeta> = Vec::new();
        let mut common_prefixes: Vec<Path> = Vec::new();
        // 空标记从第一页开始，之后使用后端返回的原始键名。
        let mut marker = String::new();

        // 每轮同步取一页，整次调用一直借用当前存储实例。
        loop {
            // 为当前页构造租户和桶入口一致的标识。
            let bucket_c = self.bucket_cstr()?;
            let tenant_c = self.tenant_cstr()?;
            let rgw_bucket = Self::make_bucket(&bucket_c, &tenant_c, self.use_vector_bucket);
            // 查询前缀固定，续页标记随每次成功的截断页更新。
            let prefix_c = str_to_cstring(&prefix_str)?;
            let marker_c = str_to_cstring(&marker)?;
            // 指定斜杠后，深层键由后端归并为公共前缀。
            let delimiter_c = str_to_cstring("/")?;

            // 用新的结果结构接收本页的对象和公共前缀。
            let mut result = ffi::CRgwListResult::default();

            let ret = unsafe {
                // 每次请求至多一千项，包装层将两类结果放入同一数组。
                ffi::rgw_list_objects(
                    self.driver,
                    self.dpp,
                    std::ptr::null_mut(),
                    &rgw_bucket,
                    prefix_c.as_ptr(),
                    delimiter_c.as_ptr(),
                    marker_c.as_ptr(),
                    1000,
                    &mut result,
                )
            };

            // 任一页查询失败都返回整次操作的错误，不交付部分目录。
            if ret != 0 {
                // the errno is mapped to a typed error, so that a caller could tell a
                // missing bucket (ENOENT) apart from any other listing failure.
                // the bucket is part of the path, since it is the only part of the
                // error that lance keeps when it converts a "not found"
                // 错误路径包含桶名，便于上层识别缺失的桶。
                let path = Path::from(format!("{}/{}", self.bucket, prefix_str).as_str());
                return Err(Self::errno_to_error(ret, &path, "list_with_delimiter"));
            }

            // 用作用域管理本页内存，循环退出时也能释放。
            let owned_result = OwnedRGWListResult(result);

            unsafe {
                // 仅对非空且有条目的数组构造借用切片。
                if !owned_result.0.entries.is_null() && owned_result.0.count > 0 {
                    let slice =
                        std::slice::from_raw_parts(owned_result.0.entries, owned_result.0.count);
                    // 遍历对象与公共前缀混合的数组，按键名分流。
                    for e in slice.iter() {
                        // 先复制键名，避免结果中的路径引用即将释放的页。
                        let key = CStr::from_ptr(e.key).to_string_lossy().into_owned();

                        // 分类仅依据尾斜杠，因此同样以斜杠结尾的对象也会归入前缀。
                        if key.ends_with('/') {
                            // 去掉尾斜杠再构造目录路径。
                            let prefix_path = key.trim_end_matches('/');
                            // 过滤去掉分隔符后为空的根路径。
                            if !prefix_path.is_empty() {
                                common_prefixes.push(
                                    // 优先解析已有编码，无法解析时用路径构造器转换。
                                    Path::parse(prefix_path)
                                        .unwrap_or_else(|_| Path::from(prefix_path)),
                                );
                            }
                        } else if !key.is_empty() {
                            // 仅为非空的普通键构造对象元数据，保留索引中的标签和亚秒时间。
                            objects.push(Self::entry_meta(e));
                        }
                    }
                }
            }

            // 后端未截断时已收齐本次查询的条目。
            if owned_result.0.is_truncated == 0 {
                break;
            }

            // 换页前复制标记，下一轮不能引用本页内存。
            if !owned_result.0.next_marker.is_null() {
                marker = unsafe {
                    CStr::from_ptr(owned_result.0.next_marker)
                        .to_string_lossy()
                        .into_owned()
                };
            } else {
                // 截断却没有标记时直接返回已收集部分，避免从头再查。
                break;
            }

            // 即使提供标记，零条目页也会终止遍历。
            if owned_result.0.count == 0 {
                break;
            }
        }

        // 先排序使重复目录相邻，再去重，普通对象仍保留收集顺序。
        common_prefixes.sort();
        common_prefixes.dedup();

        // 交还两个独立集合，调用方无需再处理分页标记。
        Ok(ListResult {
            common_prefixes,
            objects,
        })
    }

    // 在同一桶内复制当前对象，根据模式决定是否预查目标。
    /// Copy an object within the same bucket via RGW.
    ///
    /// Supports `Overwrite` (unconditional) and `Create` (copy-if-not-exists).
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> ObjectStoreResult<()> {
        // 源和目标共享桶标识，租户与入口类型也相同。
        let bucket = self.bucket_cstr()?;
        let tenant = self.tenant_cstr()?;
        let rgw_bucket = Self::make_bucket(&bucket, &tenant, self.use_vector_bucket);
        // 两个键各自保有字符串，源和目标描述符均不指定历史版本。
        let from_key = self.path_to_cstr(from)?;
        let to_key = self.path_to_cstr(to)?;
        let src_obj = Self::make_obj(&from_key);
        let dst_obj = Self::make_obj(&to_key);

        // 复制模式决定是否检查目标是否已存在。
        match options.mode {
            // 允许覆盖时不传目标存在性条件。
            CopyMode::Overwrite => {
                let result = unsafe {
                    // 将两组桶和键交给包装层复制，正文无需经 Rust 中转。
                    ffi::rgw_copy_object(
                        self.driver,
                        self.dpp,
                        std::ptr::null_mut(),
                        &rgw_bucket,
                        &src_obj,
                        &rgw_bucket,
                        &dst_obj,
                    )
                };

                // 零表示复制成功，其余错误按源路径转换。
                if result == 0 {
                    Ok(())
                } else {
                    Err(Self::errno_to_error(result, from, "copy"))
                }
            }
            // 仅创建模式通过星号请求包装层先查目标。
            CopyMode::Create => {
                let if_nomatch = str_to_cstring("*")?;

                let result = unsafe {
                    // 目标检查与实际复制分两步，并发写入仍可能在检查之后创建目标。
                    ffi::rgw_copy_object_conditional(
                        self.driver,
                        self.dpp,
                        std::ptr::null_mut(),
                        &rgw_bucket,
                        &src_obj,
                        &rgw_bucket,
                        &dst_obj,
                        std::ptr::null(),
                        if_nomatch.as_ptr(),
                    )
                };

                // 包装层完成复制后才向调用方返回成功。
                if result == 0 {
                    Ok(())
                } else if result == -17 {
                    // 预查发现目标存在时，将冲突明确归到目标键。
                    Err(ObjectStoreError::AlreadyExists {
                        path: to.to_string(),
                        source: "destination already exists".into(),
                    })
                } else {
                    // 其余失败与普通复制一样按源路径报告。
                    Err(Self::errno_to_error(result, from, "copy_if_not_exists"))
                }
            }
        }
    }

    // 建立上传会话，后续每个分片和最终合并都使用同一上传标识。
    /// Start a multipart upload via RGW.
    ///
    /// Returns an `RGWMultipartUpload` handle. Caller uploads parts with
    /// `put_part()`, then finalizes with `complete()` or cancels with `abort()`.
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        // 先确定上传所属的租户和桶入口。
        let bucket = self.bucket_cstr()?;
        let tenant = self.tenant_cstr()?;
        let rgw_bucket = Self::make_bucket(&bucket, &tenant, self.use_vector_bucket);
        // 目标键在初始化时确定，分片阶段沿用这个名字。
        let key = self.path_to_cstr(location)?;
        let obj = Self::make_obj(&key);

        // Convert attributes to C strings (must live for duration of FFI call)
        // 用户属性随初始化交给上传会话，各分片无需重复传入。
        let (attrs_cstrings, attrs_meta) = Self::attributes_to_c_meta(&opts.attributes)?;
        // 空属性集使用空指针，其他情况保持属性字符串到初始化返回。
        let attrs_ptr = if opts.attributes.is_empty() {
            std::ptr::null()
        } else {
            &attrs_meta as *const ffi::CRgwObjectMeta
        };

        // 按上传标识专用长度准备输出区，包含字符串结束符。
        let mut upload_id_buf = RGWStringBuffer::with_len(ffi::max_upload_id_len());

        let result = unsafe {
            // 在后端建立分片上传状态，尚未写入最终对象。
            ffi::rgw_multipart_init(
                self.driver,
                self.dpp,
                std::ptr::null_mut(),
                &rgw_bucket,
                &obj,
                attrs_ptr,
                upload_id_buf.as_mut_ptr(),
                upload_id_buf.len(),
            )
        };

        // Keep attrs_cstrings alive until after FFI call
        // 初始化返回后释放输入属性，后续调用只需上传标识。
        drop(attrs_cstrings);

        // 初始化失败不构造可继续提交分片的句柄。
        if result != 0 {
            return Err(Self::errno_to_error(result, location, "init_multipart"));
        }

        // 未写回标识时保留空串，这里没有额外的非空校验。
        let upload_id_str = upload_id_buf.as_string().unwrap_or_default();

        // 返回独立的上传句柄，名称被复制，驱动和日志对象仍由 RGW 持有。
        Ok(Box::new(RGWMultipartUpload {
            driver: self.driver,
            dpp: self.dpp,
            bucket: self.bucket.clone(),
            tenant: self.tenant.clone(),
            key: location.as_ref().to_string(),
            upload_id: upload_id_str,
            // 每次上传独享一份标签表，分片任务共享它以便乱序回填。
            parts: Arc::new(Mutex::new(Vec::new())),
            use_vector_bucket: self.use_vector_bucket,
        }))
    }
}

// 查询辅助方法负责在释放包装层输出前复制所有需要保留的字段。
/// Internal helpers
impl RGWObjectStore {
    // 将标准属性和 JSON 中的自定义项还原为上层属性集合。
    /// Convert C metadata structure to Rust Attributes
    ///
    /// Extracts standard HTTP headers and custom metadata from CRgwObjectMeta
    fn c_meta_to_attributes(c_meta: &ffi::CRgwObjectMeta) -> Attributes {
        // 只插入实际取得的字段，空指针表示缺失。
        let mut attributes = Attributes::new();

        // 复制媒体类型，非法文本字节会转换为替换字符。
        if !c_meta.content_type.is_null() {
            let content_type = unsafe {
                CStr::from_ptr(c_meta.content_type)
                    .to_string_lossy()
                    .into_owned()
            };
            attributes.insert(object_store::Attribute::ContentType, content_type.into());
        }

        // 有编码声明才传给上层，本层不会由此解压正文。
        if !c_meta.content_encoding.is_null() {
            let content_encoding = unsafe {
                CStr::from_ptr(c_meta.content_encoding)
                    .to_string_lossy()
                    .into_owned()
            };
            attributes.insert(object_store::Attribute::ContentEncoding, content_encoding.into());
        }

        // 将处置方式连同可能包含的文件名整体复制。
        if !c_meta.content_disposition.is_null() {
            let content_disposition = unsafe {
                CStr::from_ptr(c_meta.content_disposition)
                    .to_string_lossy()
                    .into_owned()
            };
            attributes.insert(object_store::Attribute::ContentDisposition, content_disposition.into());
        }

        // 保留原有语言声明，不从媒体类型推断。
        if !c_meta.content_language.is_null() {
            let content_language = unsafe {
                CStr::from_ptr(c_meta.content_language)
                    .to_string_lossy()
                    .into_owned()
            };
            attributes.insert(object_store::Attribute::ContentLanguage, content_language.into());
        }

        // 缓存策略作为文本返回，不在此处计算有效期。
        if !c_meta.cache_control.is_null() {
            let cache_control = unsafe {
                CStr::from_ptr(c_meta.cache_control)
                    .to_string_lossy()
                    .into_owned()
            };
            attributes.insert(object_store::Attribute::CacheControl, cache_control.into());
        }

        // Parse custom metadata from JSON
        // 包装层已剥离 RGW 属性名前缀，剩下的是用户键值的 JSON。
        if !c_meta.metadata.is_null() {
            let metadata_json = unsafe {
                CStr::from_ptr(c_meta.metadata)
                    .to_string_lossy()
                    .into_owned()
            };
            // 仅接受字符串到字符串的映射，解析失败会略过整组自定义属性。
            if let Ok(metadata_map) = serde_json::from_str::<std::collections::HashMap<String, String>>(&metadata_json) {
                // 将每个自定义键作为独立属性插入，保留先前读出的标准字段。
                for (key, value) in metadata_map {
                    attributes.insert(object_store::Attribute::Metadata(key.into()), value.into());
                }
            }
        }

        attributes
    }

    // 读取当前对象状态，为仅查属性和范围读取提供同一份大小与时间。
    /// Get object metadata (size, etag, mtime) without reading content.
    ///
    /// Called by `get_opts` and by the default `head` trait method.
    /// Uses `rgw_head_object` -> `load_obj_state`.
    async fn head_opts(&self, location: &Path) -> ObjectStoreResult<(ObjectMeta, Attributes)> {
        // 用存储实例固定的租户和入口类型查桶。
        let bucket = self.bucket_cstr()?;
        let tenant = self.tenant_cstr()?;
        let rgw_bucket = Self::make_bucket(&bucket, &tenant, self.use_vector_bucket);
        // 本次查询按完整键名定位当前对象。
        let key = self.path_to_cstr(location)?;
        let obj = Self::make_obj(&key);

        // 先清空所有输出指针，未提供的属性保持缺失。
        let mut meta = ffi::CRgwObjectMeta::default();

        let result = unsafe {
            // 包装层加载对象状态并复制属性，无需读取对象正文。
            ffi::rgw_head_object(
                self.driver,
                self.dpp,
                std::ptr::null_mut(),
                &rgw_bucket,
                &obj,
                &mut meta,
            )
        };

        // 查询错误直接向上传播，不把默认的零长度当作空对象。
        if result != 0 {
            return Err(Self::errno_to_error(result, location, "head"));
        }

        // 成功后由守卫接管包装层分配的全部字符串。
        let owned_meta = OwnedRGWObjectMeta(meta);

        // 有标签时复制为独立字符串，缺失时保留空值。
        let etag = if !owned_meta.0.etag.is_null() {
            Some(unsafe {
                CStr::from_ptr(owned_meta.0.etag)
                    .to_string_lossy()
                    .into_owned()
            })
        } else {
            None
        };

        // Extract attributes using helper function
        // 在守卫析构前复制标准属性及用户元数据。
        let attributes = Self::c_meta_to_attributes(&owned_meta.0);

        // 结果自有路径和标签，大小按字节计，修改时间保留纳秒分量。
        let meta = ObjectMeta {
            location: location.clone(),
            last_modified: Self::timestamp(
                owned_meta.0.last_modified,
                owned_meta.0.last_modified_ns,
            ),
            size: owned_meta.0.size,
            e_tag: etag,
            // 本次查询未向调用方提供可用于固定后续读取的版本号。
            version: None,
        };
        
        // 返回后守卫释放原始字段，两个 Rust 结果都可独立使用。
        Ok((meta, attributes))
    }
}

// 单次分片上传的状态由句柄和已派发的分片任务共同使用。
/// Multipart upload state for RGW.
///
/// Holds raw driver/dpp pointers (not `SendPtr`) because `MultipartUpload`
/// methods take `&mut self`, so the borrow covers each call.  The `parts`
/// vec collects ETags returned by each `put_part`; `complete` passes them
/// in order to `rgw_multipart_complete` to assemble the final object.
#[derive(Debug)]
struct RGWMultipartUpload {
    // 各阶段借用同一驱动，生命周期必须覆盖在途任务。
    driver: *mut CRgwDriver,
    // 每次调用都带回初始化时的日志上下文。
    dpp: *const CRgwDoutPrefix,
    // 上传标识须与初始化时的桶名一起使用。
    bucket: String,
    // 保留租户以区分不同租户下的同名桶。
    tenant: String,
    // 所有分片最终合并到这个完整对象键。
    key: String,
    // 后端分配的上传标识区分同一键上的多次上传。
    upload_id: String,
    // 下标从零开始，空串表示槽位尚无有效标签，互斥锁保护预留和回填。
    parts: Arc<Mutex<Vec<String>>>,
    // 继续沿用初始化时的桶命名空间，不能按键重新推断。
    use_vector_bucket: bool,
}

// 允许上传句柄在线程间移动，外部资源仍需由 RGW 保活。
unsafe impl Send for RGWMultipartUpload {}

// 分片任务脱离存储实例后仍需重建相同的桶标识。
impl RGWMultipartUpload {
    // 从当前任务持有的两个字符串借出桶名和可选租户。
    fn make_bucket(bucket_c: &CString, tenant_c: &CString, is_vector_bucket: bool) -> CRgwBucket {
        // 默认租户传空指针，具名租户传零结尾字符串。
        let tenant_ptr = if tenant_c.as_bytes().is_empty() {
            std::ptr::null()
        } else {
            tenant_c.as_ptr()
        };
        // 每次重建都保留上传会话的向量桶选择。
        CRgwBucket::new(bucket_c.as_ptr(), tenant_ptr, is_vector_bucket)
    }
}

// 分片任务可独立完成，调用方负责等待它们成功后再请求合并。
#[async_trait]
impl MultipartUpload for RGWMultipartUpload {
    // 先按调用顺序分配编号，再返回可独立调度的上传任务。
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        // 任务不能长期借用可变句柄，因此复制外部地址和本次上传的名称。
        let driver = SendPtr::new(self.driver);
        let dpp = SendConstPtr::new(self.dpp);
        let bucket = self.bucket.clone();
        let tenant = self.tenant.clone();
        let key = self.key.clone();
        let upload_id = self.upload_id.clone();
        // 共享同一标签表，使后完成的任务也能回填原来的槽位。
        let parts = self.parts.clone();
        let use_vector_bucket = self.use_vector_bucket;

        // 预留发生在返回任务之前，执行顺序不会改变最终分片顺序。
        let part_index = {
            // 锁住本次上传的标签表，避免追加槽位时与其他任务回填交错，锁中毒会触发恐慌。
            let mut parts_guard = parts.lock().unwrap();
            // 先追加空占位，任务未被轮询或上传失败时它仍留在表中。
            parts_guard.push(String::new());
            // 在同一临界区取新槽位下标，退出后释放锁再执行网络操作。
            parts_guard.len() - 1
        };
        // 包装层分片号从一开始，标签数组下标从零开始。
        let part_num = (part_index + 1) as u32;

        // 任务被轮询时才会真正上传，丢弃任务不会自动撤销占位。
        Box::pin(async move {
            // 每个任务独立持有桶与租户字节，转换失败会留下空槽。
            let bucket_c = str_to_cstring(&bucket)?;
            let tenant_c = str_to_cstring(&tenant)?;
            let rgw_bucket = Self::make_bucket(&bucket_c, &tenant_c, use_vector_bucket);
            // 目标键与上传标识共同定位本次上传的分片。
            let key_c = str_to_cstring(&key)?;
            let obj = CRgwObject::from_key(key_c.as_ptr());
            let upload_id_c = str_to_cstring(&upload_id)?;

            // 合并本片字节，在同步调用结束前保持正文地址有效。
            let bytes: Bytes = data.into();
            // 预留本片标签的输出区，最终合并需要各片各自的标签。
            let mut etag_buf = RGWStringBuffer::with_len(ffi::max_etag_len());

            let result = unsafe {
                // 不持有标签表锁调用分片写入器，传入编号和实际字节数。
                ffi::rgw_multipart_put_part(
                    driver.as_ptr(),
                    dpp.as_ptr(),
                    std::ptr::null_mut(),
                    &rgw_bucket,
                    &obj,
                    upload_id_c.as_ptr(),
                    part_num,
                    bytes.as_ptr(),
                    bytes.len(),
                    etag_buf.as_mut_ptr(),
                    etag_buf.len(),
                )
            };

            // 失败直接交付给等待者，不回填也不自动中止整个上传。
            if result != 0 {
                return Err(object_store::Error::Generic {
                    store: "rgw",
                    source: format!("put_part failed with errno {}", result).into(),
                });
            }

            // 标签未写回时仍取空串，任务本身不会因此报错。
            let etag_str = etag_buf.as_string().unwrap_or_default();

            {
                // 重新取得同一把锁，若合并已持锁则本次回填必须等待。
                let mut parts_guard = parts.lock().unwrap();
                // 写入预留位置，不能按完成顺序追加，否则合并时会错配分片号。
                parts_guard[part_index] = etag_str;
            }

            // 回填后任务才报告成功，此时最终对象尚需显式合并。
            Ok(())
        })
    }

    // 按预留顺序提交全部标签，本方法不会替调用方等待在途分片。
    async fn complete(&mut self) -> ObjectStoreResult<PutResult> {
        // 用初始化时的桶身份和目标键重新定位上传。
        let bucket_c = str_to_cstring(&self.bucket)?;
        let tenant_c = str_to_cstring(&self.tenant)?;
        let rgw_bucket =
            RGWMultipartUpload::make_bucket(&bucket_c, &tenant_c, self.use_vector_bucket);
        let key_c = str_to_cstring(&self.key)?;
        let obj = CRgwObject::from_key(key_c.as_ptr());
        // 上传标识将本次合并限定到对应会话。
        let upload_id_c = str_to_cstring(&self.upload_id)?;

        // 从读取标签到合并调用返回持续持锁，尚未回填的任务不能在此期间更新表。
        let parts_guard = self
            .parts
            .lock()
            // 合并遇到锁中毒时转成存储错误，与分片任务直接解包的路径不同。
            .map_err(|e| object_store::Error::Generic {
                store: "rgw",
                source: format!("failed to lock parts: {}", e).into(),
            })?;

        // 按槽位顺序复制标签，空占位也会传给后端，转换失败则提前释放锁。
        let etag_cstrings: Vec<CString> = parts_guard
            .iter()
            .map(|s| str_to_cstring(s))
            .collect::<ObjectStoreResult<Vec<_>>>()?;
        // 指针数组借用上面的字符串向量，两者都要存活到合并返回。
        let etag_ptrs: Vec<*const c_char> = etag_cstrings.iter().map(|s| s.as_ptr()).collect();

        let result = unsafe {
            // 包装层按下标加一还原片号，合并成功后另行尝试删除上传元数据。
            ffi::rgw_multipart_complete(
                self.driver,
                self.dpp,
                std::ptr::null_mut(),
                &rgw_bucket,
                &obj,
                upload_id_c.as_ptr(),
                etag_ptrs.as_ptr(),
                etag_ptrs.len(),
            )
        };

        // 调用返回即解锁，让可能等待的回填继续，后续错误处理无需持锁。
        drop(parts_guard);

        // 合并失败只上报错误，不清空标签表，也不自动调用中止接口。
        if result != 0 {
            return Err(object_store::Error::Generic {
                store: "rgw",
                source: format!("complete_multipart failed with errno {}", result).into(),
            });
        }

        // 完成接口只返回状态，不能把最后一个分片的标签当成整对象标签。
        Ok(PutResult {
            e_tag: None,
            version: None,
        })
    }

    // 显式请求后端放弃本次上传，不依赖丢弃 Rust 句柄触发清理。
    async fn abort(&mut self) -> ObjectStoreResult<()> {
        // 中止时仍须选择原租户和原桶入口。
        let bucket_c = str_to_cstring(&self.bucket)?;
        let tenant_c = str_to_cstring(&self.tenant)?;
        let rgw_bucket =
            RGWMultipartUpload::make_bucket(&bucket_c, &tenant_c, self.use_vector_bucket);
        // 用键与上传标识区分同一对象的不同上传会话。
        let key_c = str_to_cstring(&self.key)?;
        let obj = CRgwObject::from_key(key_c.as_ptr());
        let upload_id_c = str_to_cstring(&self.upload_id)?;

        let result = unsafe {
            // 直接调用后端中止接口，不持有标签锁也不等待已派发的任务。
            ffi::rgw_multipart_abort(
                self.driver,
                self.dpp,
                std::ptr::null_mut(),
                &rgw_bucket,
                &obj,
                upload_id_c.as_ptr(),
            )
        };

        // 中止失败保留返回码，本层没有自动重试。
        if result != 0 {
            return Err(object_store::Error::Generic {
                store: "rgw",
                source: format!("abort_multipart failed with errno {}", result).into(),
            });
        }

        // 成功只确认包装层返回零，本地标签表没有在此清空。
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_store_display_with_prefix() {
        let store = unsafe {
            RGWObjectStore::new(
                std::ptr::null_mut(),
                std::ptr::null(),
                "test-bucket",
                "",
                "my-prefix/",
                true,
            )
        };
        assert_eq!(
            format!("{}", store),
            "RGWObjectStore(bucket=test-bucket, prefix=my-prefix/)"
        );
    }

    // ========================================================================
    // Unit tests for c_meta_to_attributes and attributes_to_c_meta
    // ========================================================================

    /// Helper to create CRgwObjectMeta with test data
    /// Returns (CStrings to keep alive, CRgwObjectMeta)
    fn create_test_c_meta(
        content_type: Option<&str>,
        content_encoding: Option<&str>,
        content_disposition: Option<&str>,
        content_language: Option<&str>,
        cache_control: Option<&str>,
        metadata_json: Option<&str>,
    ) -> (Vec<CString>, ffi::CRgwObjectMeta) {
        let mut cstrings = Vec::new();
        let mut meta = ffi::CRgwObjectMeta::default();

        if let Some(ct) = content_type {
            let cs = CString::new(ct).unwrap();
            meta.content_type = cs.as_ptr() as *mut _;
            cstrings.push(cs);
        }

        if let Some(ce) = content_encoding {
            let cs = CString::new(ce).unwrap();
            meta.content_encoding = cs.as_ptr() as *mut _;
            cstrings.push(cs);
        }

        if let Some(cd) = content_disposition {
            let cs = CString::new(cd).unwrap();
            meta.content_disposition = cs.as_ptr() as *mut _;
            cstrings.push(cs);
        }

        if let Some(cl) = content_language {
            let cs = CString::new(cl).unwrap();
            meta.content_language = cs.as_ptr() as *mut _;
            cstrings.push(cs);
        }

        if let Some(cc) = cache_control {
            let cs = CString::new(cc).unwrap();
            meta.cache_control = cs.as_ptr() as *mut _;
            cstrings.push(cs);
        }

        if let Some(md) = metadata_json {
            let cs = CString::new(md).unwrap();
            meta.metadata = cs.as_ptr() as *mut _;
            cstrings.push(cs);
        }

        (cstrings, meta)
    }

    #[test]
    fn test_c_meta_to_attributes_all_headers() {
        let (_cstrings, meta) = create_test_c_meta(
            Some("application/json"),
            Some("gzip"),
            Some("attachment; filename=\"test.txt\""),
            Some("en-US"),
            Some("max-age=604800"),
            None,
        );

        let attrs = RGWObjectStore::c_meta_to_attributes(&meta);

        assert_eq!(attrs.len(), 5);
        assert_eq!(
            attrs.get(&object_store::Attribute::ContentType),
            Some(&"application/json".into())
        );
        assert_eq!(
            attrs.get(&object_store::Attribute::ContentEncoding),
            Some(&"gzip".into())
        );
        assert_eq!(
            attrs.get(&object_store::Attribute::ContentDisposition),
            Some(&"attachment; filename=\"test.txt\"".into())
        );
        assert_eq!(
            attrs.get(&object_store::Attribute::ContentLanguage),
            Some(&"en-US".into())
        );
        assert_eq!(
            attrs.get(&object_store::Attribute::CacheControl),
            Some(&"max-age=604800".into())
        );
    }

    #[test]
    fn test_attributes_to_c_meta_all_headers() {
        let mut attrs = Attributes::new();
        attrs.insert(
            object_store::Attribute::ContentType,
            "application/json".into(),
        );
        attrs.insert(object_store::Attribute::ContentEncoding, "gzip".into());
        attrs.insert(
            object_store::Attribute::ContentDisposition,
            "attachment; filename=\"test.txt\"".into(),
        );
        attrs.insert(object_store::Attribute::ContentLanguage, "en-US".into());
        attrs.insert(
            object_store::Attribute::CacheControl,
            "max-age=604800".into(),
        );

        let result = RGWObjectStore::attributes_to_c_meta(&attrs);
        assert!(result.is_ok());

        let (_holder, meta) = result.unwrap();

        // Verify all pointers are non-null
        assert!(!meta.content_type.is_null());
        assert!(!meta.content_encoding.is_null());
        assert!(!meta.content_disposition.is_null());
        assert!(!meta.content_language.is_null());
        assert!(!meta.cache_control.is_null());

        // Verify content
        unsafe {
            assert_eq!(
                CStr::from_ptr(meta.content_type).to_str().unwrap(),
                "application/json"
            );
            assert_eq!(CStr::from_ptr(meta.content_encoding).to_str().unwrap(), "gzip");
            assert_eq!(
                CStr::from_ptr(meta.content_disposition).to_str().unwrap(),
                "attachment; filename=\"test.txt\""
            );
            assert_eq!(
                CStr::from_ptr(meta.content_language).to_str().unwrap(),
                "en-US"
            );
            assert_eq!(
                CStr::from_ptr(meta.cache_control).to_str().unwrap(),
                "max-age=604800"
            );
        }
    }

    #[test]
    fn test_c_meta_to_attributes_with_custom_metadata() {
        let json = r#"{"key1":"value1","key2":"value2","x-custom":"test"}"#;
        let (_cstrings, meta) = create_test_c_meta(
            Some("text/html"),
            None,
            None,
            None,
            None,
            Some(json),
        );

        let attrs = RGWObjectStore::c_meta_to_attributes(&meta);

        assert_eq!(attrs.len(), 4);
        assert_eq!(
            attrs.get(&object_store::Attribute::ContentType),
            Some(&"text/html".into())
        );
        assert_eq!(
            attrs.get(&object_store::Attribute::Metadata("key1".into())),
            Some(&"value1".into())
        );
        assert_eq!(
            attrs.get(&object_store::Attribute::Metadata("key2".into())),
            Some(&"value2".into())
        );
        assert_eq!(
            attrs.get(&object_store::Attribute::Metadata("x-custom".into())),
            Some(&"test".into())
        );
    }

    #[test]
    fn test_round_trip_mixed_headers_and_metadata() {
        let mut original = Attributes::new();
        original.insert(
            object_store::Attribute::ContentType,
            "text/html".into(),
        );
        original.insert(
            object_store::Attribute::ContentDisposition,
            "inline".into(),
        );
        original.insert(
            object_store::Attribute::Metadata("user-id".into()),
            "12345".into(),
        );
        original.insert(
            object_store::Attribute::Metadata("session".into()),
            "abc-def".into(),
        );

        // Convert to C
        let result = RGWObjectStore::attributes_to_c_meta(&original);
        assert!(result.is_ok());
        let (_holder, c_meta) = result.unwrap();

        // Convert back to Rust
        let round_trip = RGWObjectStore::c_meta_to_attributes(&c_meta);

        // Verify equality
        assert_eq!(original.len(), round_trip.len());
        assert_eq!(
            original.get(&object_store::Attribute::ContentType),
            round_trip.get(&object_store::Attribute::ContentType)
        );
        assert_eq!(
            original.get(&object_store::Attribute::ContentDisposition),
            round_trip.get(&object_store::Attribute::ContentDisposition)
        );
        assert_eq!(
            original.get(&object_store::Attribute::Metadata("user-id".into())),
            round_trip.get(&object_store::Attribute::Metadata("user-id".into()))
        );
        assert_eq!(
            original.get(&object_store::Attribute::Metadata("session".into())),
            round_trip.get(&object_store::Attribute::Metadata("session".into()))
        );
    }

}
