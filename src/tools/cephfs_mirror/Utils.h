// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_UTILS_H
#define CEPHFS_MIRROR_UTILS_H

#include <string>

#include "Types.h"
#include "json_spirit/json_spirit.h"

namespace cephfs {
namespace mirror {

// 根据客户端配置定位镜像目录下的快照目录。
std::string snapshot_dir_path(CephContext *cct, const std::string &dir_root);
// 已知快照目录时只追加快照名。
std::string snapshot_path(const std::string &snap_dir, const std::string &snap_name);
// 从镜像根目录出发，先解析快照目录再拼接名称。
std::string snapshot_path(CephContext *cct, const std::string &dir_root,
                          const std::string &snap_name);

// 为指定客户端建立独立集群连接，返回零后才能使用输出句柄。
int connect(std::string_view client_name, std::string_view cluster_name,
            RadosRef *cluster, std::string_view mon_host={}, std::string_view cephx_key={},
            std::vector<const char *> args={});

// 按名称挂载，启用编号复核时还要求实际编号与预期一致。
int mount(RadosRef cluster, const Filesystem &filesystem, bool cross_check_fscid,
          MountRef *mount);

// Typed JSON field getters. Use a local mValue so callers can keep a live
// copy/reference of a parent object without get_json_value() overwriting it.
// 找到字段就复制到输出值，缺失时保留调用者原值。
bool get_json_value(const json_spirit::mObject& obj,
                    const std::string& key,
                    json_spirit::mValue *val);
// 只接受字符串，缺失或类型错误时返回假。
bool get_json_string(const json_spirit::mObject& obj,
                     const std::string& key,
                     std::string *val);
// 读取非负整数，拒绝可能回绕成巨大计数的负值。
bool get_json_uint64(const json_spirit::mObject& obj,
                     const std::string& key,
                     uint64_t *val);
// 将整数或实数形式的耗时等统计统一读为双精度值。
bool get_json_real(const json_spirit::mObject& obj,
                   const std::string& key,
                   double *val);

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_UTILS_H
