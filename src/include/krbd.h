/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_KRBD_H
#define CEPH_KRBD_H

#include "rados/librados.h"

/*
 * Don't wait for udev add uevents in krbd_map() and udev remove
 * uevents in krbd_unmap*().  Instead, make do with the respective
 * kernel uevents and return as soon as they are received.
 *
 * systemd-udevd sends out udev uevents after it finishes processing
 * the respective kernel uevents, which mostly boils down to executing
 * all matching udev rules.  With this flag set, on return from
 * krbd_map() systemd-udevd may still be poking at the device: it
 * may still be open with tools such as blkid and various ioctls to
 * be run against it, none of the persistent symlinks to the device
 * node may be there, etc.  udev used to be responsible for creating
 * the device node as well, but that has been handled by devtmpfs in
 * the kernel for many years now, so the device node (as returned
 * through @pdevnode) is guaranteed to be there.
 *
 * If set, krbd_map() and krbd_unmap*() can be invoked from any
 * network namespace that is owned by the initial user namespace
 * (which is a formality because things like loading kernel modules
 * and creating block devices are not namespaced and require global
 * privileges, i.e. capabilities in the initial user namespace).
 * Otherwise, krbd_map() and krbd_unmap*() must be invoked from
 * the initial network namespace.
 *
 * If set, krbd_unmap*() doesn't attempt to settle the udev queue
 * before retrying unmap for the last time.  Some EBUSY errors due
 * to systemd-udevd poking at the device at the time krbd_unmap*()
 * is invoked that are otherwise covered by the retry logic may be
 * returned.
 */
// 只等待内核事件时，设备节点已可用也不代表持久链接已建立，解除映射仍可能遇忙。
#define KRBD_CTX_F_NOUDEV       (1U << 0)

#ifdef __cplusplus
extern "C" {
#endif

// 句柄借用集群配置并持有自己的设备管理上下文。
struct krbd_ctx;

// 成功才写回句柄，创建设备管理上下文失败时释放临时句柄并返回内存错误。
int krbd_create_from_context(rados_config_t cct, uint32_t flags,
                             struct krbd_ctx **pctx);
// 空指针可直接传入，销毁句柄只释放本地资源，已有映射继续存在。
void krbd_destroy(struct krbd_ctx *ctx);

// 按池、命名空间、镜像和快照建立映射，成功写回的设备路径由调用方用 free 释放。
// 路径复制可能在映射成功后才失败，遇到内存错误可先查询映射状态。
int krbd_map(struct krbd_ctx *ctx,
             const char *pool_name,
             const char *nspace_name,
             const char *image_name,
             const char *snap_name,
             const char *options,
             char **pdevnode);
// 返回一才写回需用 free 释放的路径，零表示未映射，负值表示查询或复制失败。
int krbd_is_mapped(struct krbd_ctx *ctx,
                   const char *pool_name,
                   const char *nspace_name,
                   const char *image_name,
                   const char *snap_name,
                   char **pdevnode);

// 用设备节点指定要解除的映射，选项传给底层移除流程。
int krbd_unmap(struct krbd_ctx *ctx, const char *devnode,
               const char *options);
// 由镜像和快照规格查找设备后解除映射，调用方无需持有设备路径。
int krbd_unmap_by_spec(struct krbd_ctx *ctx,
                       const char *pool_name,
                       const char *nspace_name,
                       const char *image_name,
                       const char *snap_name,
                       const char *options);

#ifdef __cplusplus
}
#endif

#ifdef __cplusplus

namespace ceph {
  class Formatter;
}

int krbd_showmapped(struct krbd_ctx *ctx, ceph::Formatter *f);

#endif /* __cplusplus */

#endif /* CEPH_KRBD_H */
