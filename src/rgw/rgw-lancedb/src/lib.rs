/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2026 IBM
 *
 * See file COPYING for licensing information.
 */

//! Umbrella crate producing a single shared library that exports the C API
//! of both `lancedb-c` (the LanceDB C FFI bindings) and `lancedb-rgw-store`
//! (the RGW SAL backend).  See Cargo.toml for the rationale.

// Re-export both crates so their `#[no_mangle]` C symbols are linked into
// the shared library.
// 让 S3 向量服务能通过同一动态库调用 LanceDB 的注册表和会话接口。
pub use lancedb;
// RGW 后端提供创建存储提供者的入口，调用方将返回的句柄交给上面的注册表接管。
pub use lancedb_rgw_store;

// Both crates must be built against the same lance-io: the provider created
// by lancedb-rgw-store is handed to lancedb-c as an opaque pointer, and is
// read there as lancedb-c's own struct. With two lance-io versions in the
// build the trait objects differ, and the first use of the provider
// crashes. This does not compile unless the two `inner` fields have the
// same type.
// 匿名常量只让编译器检查两端的类型，运行时注册直接传递不透明指针，无需调用这个闭包。
const _: fn(lancedb_rgw_store::LanceDBObjectStoreProvider) -> lancedb::LanceDBObjectStoreProvider =
    // 用后端的字段直接构造接收端句柄，若两份 lance-io 定义了不同的提供者特征，赋值就会失败。
    |provider| lancedb::LanceDBObjectStoreProvider { inner: provider.inner };
