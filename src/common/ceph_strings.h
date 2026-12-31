// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>

// 返回实体名使用的类型前缀，未知类型统一回退为 unknown。
const char *ceph_entity_type_name(int type);
const char *ceph_con_mode_name(int con_mode);
const char *ceph_osd_op_name(int op);
const char *ceph_osd_state_name(int s);
// 将发行版编号映射成稳定名称，供版本解析和兼容性检查共用。
const char *ceph_release_name(int r);
// 取得指定最低兼容客户端版本要求的累计特性集合。
std::uint64_t ceph_release_features(int r);
// 按连接特性推断能满足的最高要求，并返回同组最早的版本。
int ceph_release_from_features(std::uint64_t features);
const char *ceph_osd_watch_op_name(int o);
const char *ceph_osd_alloc_hint_flag_name(int f);
const char *ceph_mds_state_name(int s);
const char *ceph_session_op_name(int op);
const char *ceph_mds_op_name(int op);
const char *ceph_cap_op_name(int op);
const char *ceph_lease_op_name(int o);
const char *ceph_snap_op_name(int o);
const char *ceph_watch_event_name(int e);
const char *ceph_pool_op_name(int op);
const char *ceph_osd_backoff_op_name(int op);
