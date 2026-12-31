// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_LIBRGW_H
#define CEPH_LIBRGW_H

#ifdef __cplusplus
extern "C" {
#endif

// 嵌入式网关与文件接口各自维护版本号。
#define LIBRGW_VER_MAJOR 1
#define LIBRGW_VER_MINOR 1
#define LIBRGW_VER_EXTRA 0

// 主、次版本分别左移十六位和八位，低八位留给修订号。
#define LIBRGW_VERSION(maj, min, extra) ((maj << 16) + (min << 8) + extra)
#define LIBRGW_VERSION_CODE LIBRGW_VERSION(LIBRGW_VER_MAJOR, LIBRGW_VER_MINOR, LIBRGW_VER_EXTRA)

// 句柄持有网关的 CephContext 引用，可供多个文件系统挂载使用。
typedef void* librgw_t;
// 初始化在进程内串行执行，已有全局上下文时清空输出并返回 -EINVAL。
// 传入程序名和参数，末尾附加参数会按空白拆分，调用方须检查初始化返回码。
int librgw_create(librgw_t *rgw, int argc, char **argv);
// 停止共享网关后归还上下文引用，单个挂载的退出由 rgw_umount 负责。
void librgw_shutdown(librgw_t rgw);

#ifdef __cplusplus
}
#endif

#endif /* CEPH_LIBRGW_H */
