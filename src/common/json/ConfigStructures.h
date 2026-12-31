#pragma once

#include <optional>
#include <string>

class JSONObj;

namespace ceph {
class Formatter;
namespace messaging {
namespace config {
// 描述一次写入监视器配置库的请求，字段只承载命令参数。
struct ConfigSetRequest {
  // 指定配置作用范围，可包含配置段和匹配掩码。
  std::string who;
  // 配置项名称由监视器规范化后用于构造存储键。
  std::string name;
  // 用字符串传递选项值，具体类型由接收端按选项定义解析。
  std::string value;
  // 未指定时省略此键，显式为假时仍发送，监视器默认按假处理。
  std::optional<bool> force;

  // 将设置命令写入调用方的格式化器，发送和等待应答由外层负责。
  void dump(Formatter* f) const;
  // 只恢复配置参数，不检查选项是否存在或是否允许写入。
  void decode_json(JSONObj* obj);
};
}  // namespace config
}  // namespace messaging
}  // namespace ceph
