// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_CEPHFS_ENCODER_H
#define CEPH_CEPHFS_ENCODER_H

#include "ceph_fs.h"

#include "encoding.h"

// 这里都按结构大小原样复制，旧文件布局没有存储池命名空间字符串。
WRITE_RAW_ENCODER(ceph_file_layout)
// 目录散列编号和保留字节一起传输。
WRITE_RAW_ENCODER(ceph_dir_layout)
// 会话固定头之后的扩展字段由消息层处理。
WRITE_RAW_ENCODER(ceph_mds_session_head)
// 旧请求头固定包含旧参数联合体，不读取新头的扩展区。
WRITE_RAW_ENCODER(ceph_mds_request_head_legacy)
// 每份随请求捎带的释放记录单独编码，目录项名称另传。
WRITE_RAW_ENCODER(ceph_mds_request_release)
// 文件锁范围和所有者按同一打包布局读写。
WRITE_RAW_ENCODER(ceph_filelock)
// 先读公共权限头，再按操作选择下方正文。
WRITE_RAW_ENCODER(ceph_mds_caps_head)
// 导出操作携带接手方的权限标识。
WRITE_RAW_ENCODER(ceph_mds_caps_export_body)
// 其他操作使用含文件大小和布局的正文。
WRITE_RAW_ENCODER(ceph_mds_caps_non_export_body)
// 迁移两侧依靠对端记录关联同一份权限。
WRITE_RAW_ENCODER(ceph_mds_cap_peer)
// 批量释放头只记录后续条目数量。
WRITE_RAW_ENCODER(ceph_mds_cap_release)
// 每个释放条目独立携带编号和序列信息。
WRITE_RAW_ENCODER(ceph_mds_cap_item)
// 租约操作固定字段与可变长目录项名分开。
WRITE_RAW_ENCODER(ceph_mds_lease)
// 快照通知头提供后续各段的计数或长度。
WRITE_RAW_ENCODER(ceph_mds_snap_head)
// 每个快照域的固定部分不包含后续编号数组。
WRITE_RAW_ENCODER(ceph_mds_snap_realm)
// 请求结果和安全提交标志位于固定回复头。
WRITE_RAW_ENCODER(ceph_mds_reply_head)
// 回复授予的权限随索引节点信息一起传递。
WRITE_RAW_ENCODER(ceph_mds_reply_cap)
// 重连记录给出后续锁数据长度，原样复制只覆盖固定部分。
WRITE_RAW_ENCODER(ceph_mds_cap_reconnect)
// 重连时用域编号和序列核对快照上下文。
WRITE_RAW_ENCODER(ceph_mds_snaprealm_reconnect)
// 每个分裂点按分片编码和新增位数传输。
WRITE_RAW_ENCODER(ceph_frag_tree_split)

// 订阅主题由外层指定，条目只编码起始版本与标志。
WRITE_RAW_ENCODER(ceph_mon_subscribe_item)

// 容量查询按旧布局携带请求头和集群标识。
WRITE_RAW_ENCODER(ceph_mon_statfs)
// 回复将版本和容量统计一起复制，不做单位换算。
WRITE_RAW_ENCODER(ceph_mon_statfs_reply)

#endif
