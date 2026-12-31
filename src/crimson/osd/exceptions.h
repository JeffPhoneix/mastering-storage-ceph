// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <exception>
#include <system_error>

#include "crimson/common/errorator.h"

namespace crimson::osd {
// 私有继承限制对系统异常基类的隐式转换，调用者可按此类型捕获 OSD 错误。
class error : private std::system_error {
public:
  // 从标准错误枚举构造时采用其通用错误类别。
  error(const std::errc ec)
    : system_error(std::make_error_code(ec)) {
  }

  // 对象类接口取出数值后再按负错误码约定返回。
  using system_error::code;
  // 允许调用方取得底层系统错误的文本描述。
  using system_error::what;

  // 只有友元工厂能从类外直接调用私有整数构造函数。
  friend error make_error(int ret);

private:
  // 整数形式采用系统错误类别，原样保留传入数值的符号。
  error(const int ret) noexcept
    : system_error(ret, std::system_category()) {
  }
};

// 包装系统错误值时不在这里转换正负号。
inline error make_error(const int ret) {
  return error{ret};
}

// 用独立类型区分对象查找失败。
struct object_not_found : public error {
  // 映射到文件或目录不存在对应的 ENOENT。
  object_not_found() : error(std::errc::no_such_file_or_directory) {}
};

// 允许调用方单独捕获参数错误。
struct invalid_argument : public error {
  // 将无效参数统一表示为 EINVAL。
  invalid_argument() : error(std::errc::invalid_argument) {}
};

// FIXME: error handling
// 标记当前操作未获许可的错误。
struct permission_denied : public error {
  // 此处选择 EPERM，不能按类型名推断为 EACCES。
  permission_denied() : error(std::errc::operation_not_permitted) {}
};

} // namespace crimson::osd
