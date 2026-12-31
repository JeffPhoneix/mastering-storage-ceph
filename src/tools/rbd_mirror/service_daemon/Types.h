// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_SERVICE_DAEMON_TYPES_H
#define CEPH_RBD_MIRROR_SERVICE_DAEMON_TYPES_H

#include "include/int_types.h"
#include <iosfwd>
#include <string>
#include <variant>

namespace rbd {
namespace mirror {
namespace service_daemon {

// 调用方保存返回的告警编号，后续配合池编号更新或移除同一条告警。
typedef uint64_t CalloutId;
// 传入零请求分配新编号；若池尚未登记，服务也返回零，表示未写入告警。
const uint64_t CALLOUT_ID_NONE {0};

// 池级告警由上报方指定级别，单个镜像的健康状态另行统计。
enum CalloutLevel {
  // 默认构造的告警采用信息级别。
  CALLOUT_LEVEL_INFO,
  // 例如池回放器无法访问远端池时上报警告。
  CALLOUT_LEVEL_WARNING,
  // 例如池回放器初始化主节点监听器失败时上报错误。
  CALLOUT_LEVEL_ERROR
};

// 向原流写入服务状态中 level 字段使用的小写名称，返回该流供调用方继续写入。
std::ostream& operator<<(std::ostream& os, const CalloutLevel& callout_level);

// 池和命名空间属性按实际类型写入 JSON，镜像计数保留为数字，实例编号则按字符串上报。
typedef std::variant<bool, uint64_t, std::string> AttributeValue;

} // namespace service_daemon
} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_SERVICE_DAEMON_TYPES_H
