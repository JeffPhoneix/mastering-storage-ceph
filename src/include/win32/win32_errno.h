// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

// We're going to preserve the error numbers defined by the Windows SDK but not
// by Mingw headers. For others, we're going to use numbers greater than 256 to
// avoid unintended overlaps.

#ifndef WIN32_ERRNO_H
#define WIN32_ERRNO_H 1

// 先保留运行库已有的错误号，下面按需补齐缺项，协议中的 Linux 编号由转换表另行处理。
#include <errno.h>

#include "include/int_types.h"

// 本地 EBADMSG 可取 104，而协议中的 104 表示连接重置，解码消息损坏时要查协议号 74。
#ifndef EBADMSG
#define EBADMSG 104
#endif

// IPv4 前缀转换失败时 getifaddrs 也会设置 ENODATA，远端同名错误则从协议号 61 转入。
#ifndef ENODATA
#define ENODATA 120
#endif

// 链路断开和无匹配消息分别来自协议号 67 和 42，不能按下方相邻的本地编号推算。
#ifndef ENOLINK
#define ENOLINK 121
#endif

#ifndef ENOMSG
#define ENOMSG 122
#endif

// 协议号 131 表示受保护状态已无法恢复，转换给 Dokan 时归入内部错误。
#ifndef ENOTRECOVERABLE
#define ENOTRECOVERABLE 127
#endif

// 保留计时器到期与连接超时的区别，后者在 Winsock 转换路径使用 ETIMEDOUT。
#ifndef ETIME
#define ETIME 137
#endif

// 文件正忙在本地保留独立错误号，转成 NTSTATUS 时与 EBUSY 一样报告设备忙。
#ifndef ETXTBSY
#define ETXTBSY 139
#endif

#ifndef ENODATA
#define ENODATA 120
#endif

// 本地扩展编号从 256 开始，例如 MDS 回复中的 -116 解码后为 -ESTALE，重新编码才转回 -116。
#define ESTALE 256
// 远端 I/O 失败对应协议号 121，转给 Dokan 时报告数据错误。
#define EREMOTEIO 257

// 系统已有 EBADE 时沿用其值，双向转换都以符号匹配协议号 52。
#ifndef EBADE
#define EBADE 258
#endif

// 分别保留需清理、远端名称变化、密钥被拒和对象位于远端的错误，避免回编码时丢失原因。
#define EUCLEAN 259
#define EREMCHG 260
#define EKEYREJECTED 261
#define EREMOTE 262

// Not used at moment. Full coverage ensures that remote errors will be
// converted and handled properly.
// 相邻的本地编号在协议中可能相隔很远，接收时须逐项查表，例如 EADV 对应 68，EBADFD 对应 77。
#define EADV 263
#define EBADFD 264
#define EBADR 265
#define EBADRQC 266
#define EBADSLT 267
#define EBFONT 268
#define ECHRNG 269
#define ECOMM 270
#define EDOTDOT 271
// 主机停机也可能来自 WSAEHOSTDOWN，套接字和协议转换在此汇合到同一本地错误。
#define EHOSTDOWN 272
#define EHWPOISON 273
// Defined by Boost.
#ifndef EIDRM
#define EIDRM 274
#endif
#define EISNAM 275
// 密钥过期和已撤销在协议中分别占用 127 和 128，均与缺少密钥的 ENOKEY 分开。
#define EKEYEXPIRED 276
#define EKEYREVOKED 277
#define EL2HLT 278
#define EL2NSYNC 279
#define EL3HLT 280
#define EL3RST 281
// 共享库相关错误在本地各有编号，远端返回时可区分无法访问、格式错误和加载数量超限等原因。
#define ELIBACC 282
#define ELIBBAD 283
#define ELIBEXEC 284
#define ELIBMAX 285
#define ELIBSCN 286
#define ELNRNG 287
#define EMEDIUMTYPE 288
#define EMULTIHOP 289
#define ENAVAIL 290
#define ENOANO 291
#define ENOCSI 292
#define ENOKEY 293
#define ENOMEDIUM 294
#define ENONET 295
#define ENOPKG 296
// 流资源耗尽和对象并非流分别从协议号 63 和 60 转入，仅在运行库缺少定义时补号。
#ifndef ENOSR
#define ENOSR 297
#endif
#ifndef ENOSTR
#define ENOSTR 298
#endif
#define ENOTNAM 299
#define ENOTUNIQ 300
// 区分协议族和套接字类型不受支持，Winsock 对应的两种失败也复用这里的编号。
#define EPFNOSUPPORT 301
#define ERFKILL 302
#define ESOCKTNOSUPPORT 303
#define ESRMNT 304
#define ESTRPIPE 305
#define ETOOMANYREFS 306
#define EUNATCH 307
#define EUSERS 308
#define EXFULL 309
#define ENOTBLK 310

// 协议号 122 解码为配额耗尽，Dokan 可据此返回 STATUS_QUOTA_EXCEEDED。
#ifndef EDQUOT
#define EDQUOT 311
#endif

// WSAESHUTDOWN 和 WSAEDISCON 均归入此值，写回 Ceph 消息时使用协议号 108。
#define ESHUTDOWN 312

#ifdef __cplusplus
extern "C" {
#endif

// ceph_sock_errno 传入当前线程的 Winsock 错误，转换保留正负号，将 WSAEWOULDBLOCK 映射为 EAGAIN，未知值原样返回。
__s32 wsae_to_errno(__s32 r);
// Dokan 可直接传入负的 CephFS 返回码，按绝对值映射，零表示成功，未匹配时返回 STATUS_INTERNAL_ERROR。
__u32 errno_to_ntstatus(__s32 r);

#ifdef __cplusplus
}
#endif

#endif // WIN32_ERRNO_H
