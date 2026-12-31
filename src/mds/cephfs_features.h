// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *

 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPHFS_FEATURES_H
#define CEPHFS_FEATURES_H

#include <string>

// 会话特性按位号存放，名称查询无需依赖位集的内部布局。
class feature_bitset_t;
namespace ceph {
  class Formatter;
}

// When adding a new release, please update the "current" release below, add a
// feature bit for that release, add that feature bit to CEPHFS_FEATURES_ALL,
// and update Server::update_required_client_features(). This feature bit
// is used to indicate that operator only wants clients from that release or
// later to mount CephFS.
// 此常量标记当前发行版，挂载要求使用下面的特性位编号。
#define CEPHFS_CURRENT_RELEASE  CEPH_RELEASE_VAMPIRE

// The first 5 bits are reserved for old ceph releases.
// 以下常量是位下标，构造支持集合时按编号置位。
#define CEPHFS_FEATURE_JEWEL                5
#define CEPHFS_FEATURE_KRAKEN               6
#define CEPHFS_FEATURE_LUMINOUS             7
#define CEPHFS_FEATURE_MIMIC                8
// 客户端根据服务端声明的此位选择应答解码方式。
#define CEPHFS_FEATURE_REPLY_ENCODING       9
// 客户端发起会话认领前先检查服务端是否支持。
#define CEPHFS_FEATURE_RECLAIM_CLIENT       10
// 恢复过期能力时，锁管理器据此决定能否提前结束能力列表扫描。
#define CEPHFS_FEATURE_LAZY_CAP_WANTED      11
// 多段重连与 Nautilus 共用位号，名称表只保留功能名。
#define CEPHFS_FEATURE_MULTI_RECONNECT      12
#define CEPHFS_FEATURE_NAUTILUS             12
// 预委派 inode 号与 Octopus 共用同一个协商位。
#define CEPHFS_FEATURE_DELEG_INO            13
#define CEPHFS_FEATURE_OCTOPUS              13
// 服务端支持收集指标时，客户端才向它上报采样。
#define CEPHFS_FEATURE_METRIC_COLLECT       14
// 备用名称有独立的协议位，与字符映射支持分开表示。
#define CEPHFS_FEATURE_ALTERNATE_NAME       15
// 客户端重复打开会话时，服务端可据此通知已有会话状态。
#define CEPHFS_FEATURE_NOTIFY_SESSION_STATE 16
// 客户端发起虚拟扩展属性查询时要求目标 MDS 支持此操作。
#define CEPHFS_FEATURE_OP_GETVXATTR         17
// 请求重试次数和转发次数共用这个宽字段支持标记。
#define CEPHFS_FEATURE_32BITS_RETRY_FWD     18
// 双方据此选择快照域信息的编解码格式。
#define CEPHFS_FEATURE_NEW_SNAPREALM_INFO   19
// 支持宽计数但缺少属主字段时，请求头仍需回退到第二版。
#define CEPHFS_FEATURE_HAS_OWNER_UIDGID     20
// 服务端据此识别无法在客户端配合检查根用户权限收缩规则的会话。
#define CEPHFS_FEATURE_MDS_AUTH_CAPS_CHECK  21
// 服务端检查客户端是否能处理目录名称的字符映射。
#define CEPHFS_FEATURE_CHARMAP              22
// 客户端请求两个快照的文件差异前要求服务端具备此位。
#define CEPHFS_FEATURE_BLOCKDIFF            23
// 访问隔离目录树时，服务端据此区分支持隔离语义的客户端与旧客户端。
#define CEPHFS_FEATURE_QUARANTINE           24
// 最大合法位号包含在可选范围内。
#define CEPHFS_FEATURE_MAX                  24

// 按非递减顺序列出支持位，重复的发行版别名只会置位一次。
#define CEPHFS_FEATURES_ALL {		\
  0, 1, 2, 3, 4,			\
  CEPHFS_FEATURE_JEWEL,			\
  CEPHFS_FEATURE_KRAKEN,		\
  CEPHFS_FEATURE_LUMINOUS,		\
  CEPHFS_FEATURE_MIMIC,			\
  CEPHFS_FEATURE_REPLY_ENCODING,        \
  CEPHFS_FEATURE_RECLAIM_CLIENT,	\
  CEPHFS_FEATURE_LAZY_CAP_WANTED,	\
  CEPHFS_FEATURE_MULTI_RECONNECT,	\
  CEPHFS_FEATURE_NAUTILUS,              \
  CEPHFS_FEATURE_DELEG_INO,             \
  CEPHFS_FEATURE_OCTOPUS,               \
  CEPHFS_FEATURE_METRIC_COLLECT,        \
  CEPHFS_FEATURE_ALTERNATE_NAME,        \
  CEPHFS_FEATURE_NOTIFY_SESSION_STATE,  \
  CEPHFS_FEATURE_OP_GETVXATTR,          \
  CEPHFS_FEATURE_32BITS_RETRY_FWD,      \
  CEPHFS_FEATURE_NEW_SNAPREALM_INFO,    \
  CEPHFS_FEATURE_HAS_OWNER_UIDGID,      \
  CEPHFS_FEATURE_MDS_AUTH_CAPS_CHECK,   \
  CEPHFS_FEATURE_CHARMAP,               \
  CEPHFS_FEATURE_BLOCKDIFF,             \
  CEPHFS_FEATURE_QUARANTINE,            \
}

// 指标种类有独立的编号空间，不能用会话特性位号索引。
#define CEPHFS_METRIC_FEATURES_ALL {		\
    CLIENT_METRIC_TYPE_CAP_INFO,		\
    CLIENT_METRIC_TYPE_READ_LATENCY,		\
    CLIENT_METRIC_TYPE_WRITE_LATENCY,		\
    CLIENT_METRIC_TYPE_METADATA_LATENCY,	\
    CLIENT_METRIC_TYPE_DENTRY_LEASE,		\
    CLIENT_METRIC_TYPE_OPENED_FILES,		\
    CLIENT_METRIC_TYPE_PINNED_ICAPS,		\
    CLIENT_METRIC_TYPE_OPENED_INODES,		\
    CLIENT_METRIC_TYPE_READ_IO_SIZES,		\
    CLIENT_METRIC_TYPE_WRITE_IO_SIZES,		\
    CLIENT_METRIC_TYPE_AVG_READ_LATENCY,	\
    CLIENT_METRIC_TYPE_STDEV_READ_LATENCY,	\
    CLIENT_METRIC_TYPE_AVG_WRITE_LATENCY,	\
    CLIENT_METRIC_TYPE_STDEV_WRITE_LATENCY,	\
    CLIENT_METRIC_TYPE_AVG_METADATA_LATENCY,	\
    CLIENT_METRIC_TYPE_STDEV_METADATA_LATENCY, \
    CLIENT_METRIC_TYPE_SUBVOLUME_METRICS, \
}

// 服务端可声明的支持集合与文件系统要求客户端具备的集合分开维护。
#define CEPHFS_FEATURES_MDS_SUPPORTED CEPHFS_FEATURES_ALL
// 客户端用此集合构造向 MDS 报告的特性位集。
#define CEPHFS_FEATURES_CLIENT_SUPPORTED CEPHFS_FEATURES_ALL

// 已知位号返回静态名称，调用前应确保编号不超过最大值。
extern std::string_view cephfs_feature_name(size_t id);
// 按原样匹配名称，保留名和未登记名称均返回负一。
extern int cephfs_feature_from_name(std::string_view name);
std::string cephfs_stringify_features(const feature_bitset_t& features);
void cephfs_dump_features(ceph::Formatter *f, const feature_bitset_t& features);

#endif
