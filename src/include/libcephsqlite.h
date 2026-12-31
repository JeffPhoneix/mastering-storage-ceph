// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2021 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License version 2.1, as published by
 * the Free Software Foundation.  See file COPYING.
 *
 */

#ifndef LIBCEPHSQLITE_H
#define LIBCEPHSQLITE_H

/* This loadable extension does not generally require using this header. It is
 * here to allow controlling which version of the library is linked in. See
 * also sqlite3_cephsqlite_init below. Additionally, you may specify which
 * CephContext to use rather than the library instantiating its own and using
 * whatever the default credential is.
 */

#include <sqlite3.h>

// 导出入口供 SQLite 加载器和直接链接的管理器定位。
#ifdef _WIN32
#  define LIBCEPHSQLITE_API __declspec(dllexport)
#else
#  define LIBCEPHSQLITE_API [[gnu::visibility("default")]]
#endif

#ifdef __cplusplus
extern "C" {
#endif
/* This is the SQLite entry point when loaded as a dynamic library. You also
 * need to ensure SQLite calls this method when using libcephsqlite as a static
 * library or a dynamic library linked at compile time. For the latter case,
 * you can do this by:
 *
 *   sqlite3_auto_extension((void (*)())sqlite3_cephsqlite_init);
 *   sqlite3* db = nullptr;
 *   int rc = sqlite3_open_v2(":memory:", &db, SQLITE_OPEN_READWRITE, nullptr);
 *   if (rc == SQLITE_DONE) {
 *     sqlite3_close(db);
 *   } else {
 *     // failure
 *   }
 *
 * The throwaway database created (name == "") is a memory database opened so
 * that SQLite runs the libcephsqlite initialization routine to register the
 * VFS. AFter that's done, the VFS is available for a future database open with
 * the VFS set to "ceph":
 *
 *   sqlite3_open_v2("foo:bar/baz.db", &db, SQLITE_OPEN_READWRITE, "ceph");
 *
 * You MUST do this before calling any other libcephsqlite routine so that
 * sqlite3 can pass its API routines to the libcephsqlite extension.
 */

// 首次调用注册非默认的 ceph 文件系统，随后为当前连接及后续连接注册扩展函数。
// 文件系统注册失败会回收新建状态，后续函数注册失败则直接返回错误，不撤销已完成的注册。
// 全部成功才返回 SQLITE_OK_LOAD_PERMANENTLY，管理器检查的是打开内存库返回的 SQLITE_OK。
LIBCEPHSQLITE_API int sqlite3_cephsqlite_init(sqlite3* db, char** err, const sqlite3_api_routines* api);

/* If you prefer to have libcephsqlite use a CephContext managed by your
 * application, use this routine to set that. libcephsqlite can only have one
 * context globally.
 */

// 未取得接口表或找不到已注册的文件系统时返回负的参数错误，打开集群失败则透传错误。
// 若提供 ident，调用方负责释放复制出的客户端地址串，管理器解析后用它登记客户端。
LIBCEPHSQLITE_API int cephsqlite_setcct(class CephContext* cct, char** ident);
#ifdef __cplusplus
}
#endif

#endif
