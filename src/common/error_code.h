// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc. <contact@redhat.com>
 *
 * Author: Adam C. Emerson <aemerson@redhat.com>
 *
 * This is free software; you can redistribute it and/or modify it
 * under the terms of the GNU Lesser General Public License version
 * 2.1, as published by the Free Software Foundation.  See file
 * COPYING.
 */

#ifndef COMMON_CEPH_ERROR_CODE
#define COMMON_CEPH_ERROR_CODE

#include <cerrno>
#ifdef __has_include
#  if __has_include(<format>)
#    include <format>
#  endif
#endif
#include <exception>
#include <functional>
#include <new>
#include <optional>
#include <regex>
#include <exception>
#include <stdexcept>
#include <system_error>
#include <variant>

#include <boost/system/error_category.hpp>
#include <boost/system/error_code.hpp>
#include <boost/system/error_condition.hpp>
#include <boost/system/generic_category.hpp>
#include <boost/system/system_error.hpp>

#include <fmt/format.h>

#include <netdb.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wnon-virtual-dtor"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wnon-virtual-dtor"

namespace ceph {
// This is for error categories we define, so we can specify the
// equivalent integral value at the point of definition.
// 扩展 Boost 错误类别，让模块自行决定如何退回整数错误接口。
class converting_category : public boost::system::error_category {
public:
  // 输入为本类别的原始编号，返回调用方可直接传递的整数结果。
  virtual int from_code(int code) const noexcept = 0;
};

// 所有 Ceph 业务错误共享这一类别引用。
const boost::system::error_category& ceph_category() noexcept;

// 业务条件从一开始编号，零留给成功状态。
enum class errc {
  // 映射中找不到请求的条目，仍可与对象本身不存在区分。
  not_in_map = 1, // The requested item was not found in the map
  // 目标本身缺失，退回整数接口时也使用 ENOENT。
  does_not_exist, // Item does not exist
  // 内部状态异常统一按 I/O 错误向旧接口传播。
  failure, // An internal fault or inconsistency
  // 目标已存在，调用方可据此识别重复创建。
  exists, // Already exists
  // 资源请求超限，转成整数后会丢失超限语义。
  limit_exceeded, // Attempting to use too much of something
  // 认证相关失败在旧接口中统一表示为 EACCES。
  auth, // May not be an auth failure. It could be that the
	// preconditions to attempt auth failed.
  // 冲突也覆盖操作所需前提未满足的情况。
  conflict, // Conflict or precondition failure
};
}

namespace boost::system {
// 允许 Boost 在比较时把业务枚举隐式构造成错误条件。
template<>
struct is_error_condition_enum<::ceph::errc> {
  static const bool value = true;
};
// 需要具体错误码时由调用方显式调用工厂。
template<>
struct is_error_code_enum<::ceph::errc> {
  static const bool value = false;
};
}

namespace ceph {
//  explicit conversion:
// 把枚举编号与 Ceph 类别绑定，避免误用系统编号解释。
inline boost::system::error_code make_error_code(errc e) noexcept {
  return { static_cast<int>(e), ceph_category() };
}

// implicit conversion:
// 构造供跨类别比较使用的业务条件。
inline boost::system::error_condition make_error_condition(errc e) noexcept {
  return { static_cast<int>(e), ceph_category() };
}

// 接收零或正负 errno，非零值按系统错误解释。
[[nodiscard]] boost::system::error_code to_error_code(int ret) noexcept;
// 优先按所属类别转换 Boost 错误，未知类别回退到负 EIO。
[[nodiscard]] int from_error_code(boost::system::error_code e) noexcept;
#pragma GCC diagnostic pop
#pragma clang diagnostic pop

// 在异常传播边界恢复整数结果，可选地把异常说明复制给调用方。
[[nodiscard]]
inline int from_exception(std::exception_ptr eptr, std::string* what = nullptr)
{
  // 空异常指针表示成功，不清空调用方已有的说明。
  if (!eptr) [[likely]] {
    return 0;
  }
  try {
    // 重新抛出以按动态类型分流，先匹配携带错误码的异常。
    std::rethrow_exception(eptr);
  } catch (const boost::system::system_error& e) {
    // 仅在提供输出地址时复制文本，避免返回异常对象内部的指针。
    if (what)
      *what = e.what();
    // 保留 Boost 类别信息，让缓冲区异常等走各自的转换规则。
    return from_error_code(e.code());
  } catch (const std::system_error& e) {
    // 标准库系统异常也提取原始错误信息和错误码。
    if (what)
      *what = e.what();
    return from_error_code(e.code());
  } catch (const std::invalid_argument& e) {
    if (what)
      *what = e.what();
    // 参数格式或取值无效时向调用者返回 EINVAL。
    return -EINVAL;
  } catch (const std::domain_error& e) {
    if (what)
      *what = e.what();
    // 定义域错误单独报告，便于区别一般参数错误。
    return -EDOM;
  } catch (const std::length_error& e) {
    if (what)
      *what = e.what();
    // 长度超限、下标越界和数值范围错误都落到 ERANGE。
    return -ERANGE;
  } catch (const std::out_of_range& e) {
    if (what)
      *what = e.what();
    return -ERANGE;
  } catch (const std::range_error& e) {
    if (what)
      *what = e.what();
    return -ERANGE;
  } catch (const std::overflow_error& e) {
    if (what)
      *what = e.what();
    // 上溢和下溢在整数接口上共用 EOVERFLOW。
    return -EOVERFLOW;
  } catch (const std::underflow_error& e) {
    if (what)
      *what = e.what();
    return -EOVERFLOW;
  } catch (const std::bad_alloc& e) {
    if (what)
      *what = e.what();
    // 标准分配异常直接返回内存不足。
    return -ENOMEM;
  } catch (const std::regex_error& e) {
    if (what)
      *what = e.what();
    using namespace std::regex_constants;
    // 正则异常需要再按引擎给出的原因分流。
    switch (e.code()) {
    // 构造表达式或匹配时的空间不足都按内存耗尽报告。
    case error_space:
    case error_stack:
      return -ENOMEM;
    // 匹配复杂度超限归入不支持的操作。
    case error_complexity:
      return -ENOTSUP;
    // 其余正则错误按输入无效处理。
    default:
      return -EINVAL;
    }
// 标准库提供格式化支持时，格式串错误与 fmt 一样返回 EINVAL。
#ifdef __has_include
#  if __has_include(<format>)
  } catch (const std::format_error& e) {
    if (what)
      *what = e.what();
    return -EINVAL;
#  endif
#endif
  } catch (const fmt::format_error& e) {
    if (what)
      *what = e.what();
    return -EINVAL;
  } catch (const std::bad_typeid& e) {
    if (what)
      *what = e.what();
    // 以下类型查询、转换和无效对象访问统一归入 EFAULT。
    return -EFAULT;
  } catch (const std::bad_cast& e) {
    if (what)
      *what = e.what();
    return -EFAULT;
  } catch (const std::bad_optional_access& e) {
    if (what)
      *what = e.what();
    // 读取空可选值沿用对象访问错误，区别于业务对象缺失。
    return -EFAULT;
  } catch (const std::bad_weak_ptr& e) {
    if (what)
      *what = e.what();
    return -EFAULT;
  } catch (const std::bad_function_call& e) {
    if (what)
      *what = e.what();
    // 调用空函数对象也视为程序内部访问错误。
    return -EFAULT;
  } catch (const std::bad_exception& e) {
    if (what)
      *what = e.what();
    return -EFAULT;
  } catch (const std::bad_variant_access& e) {
    if (what)
      *what = e.what();
    // 读取非活动的变体成员时仍向旧接口返回 EFAULT。
    return -EFAULT;
  } catch (const std::exception& e) {
    if (what)
      *what = e.what();
    // 未细分的标准异常保留可选说明，统一退回 I/O 错误。
    return -EIO;
  } catch (...) {
    // 非标准异常没有可通用读取的说明，按需填入固定文本。
    if (what)
      *what = "Unknown exception";
    return -EIO;
  }
  return -EIO;
}
}

// Moved here from buffer.h so librados doesn't gain a dependency on
// Boost.System

namespace ceph::buffer {
inline namespace v15_2_0 {
// 缓冲区类别由 buffer.cc 实现，负责把分配失败和解码失败映射到不同返回值。
const boost::system::error_category& buffer_category() noexcept;
// 区分内存分配失败、读取越过末尾和输入格式损坏。
enum class errc { bad_alloc = 1,
		  end_of_buffer,
		  malformed_input };
}
}

namespace boost::system {
// 缓冲区枚举可隐式生成具体错误码，供下方异常构造函数使用。
template<>
struct is_error_code_enum<::ceph::buffer::errc> {
  static const bool value = true;
};

// 若需要缓冲区错误条件，需显式构造。
template<>
struct is_error_condition_enum<::ceph::buffer::errc> {
  static const bool value = false;
};
}

namespace ceph::buffer {
inline namespace v15_2_0 {

// implicit conversion:
// 保留缓冲区类别，避免同号的业务错误参与解释。
inline boost::system::error_code make_error_code(errc e) noexcept {
  return { static_cast<int>(e), buffer_category() };
}

// explicit conversion:
// 按同一个缓冲区编号构造可比较的条件对象。
inline boost::system::error_condition
make_error_condition(errc e) noexcept {
  return { static_cast<int>(e), buffer_category() };
}

// 解码调用方可统一捕获这个基类，并通过 code 取回具体原因。
struct error : boost::system::system_error {
  // 沿用系统异常的构造方式，同时携带错误码和可选上下文。
  using system_error::system_error;
};

// 缓冲区分配失败通过所属类别转为负 ENOMEM。
struct bad_alloc : public error {
  bad_alloc() : error(errc::bad_alloc) {}
  // 两种文本重载都补充出错位置等说明，保持错误类别不变。
  bad_alloc(const char* what_arg) : error(errc::bad_alloc, what_arg) {}
  bad_alloc(const std::string& what_arg) : error(errc::bad_alloc, what_arg) {}
};
// 读取所需字节超出可用范围，转成整数后为负 EIO。
struct end_of_buffer : public error {
  end_of_buffer() : error(errc::end_of_buffer) {}
  // 可附加读取上下文，仍按越过缓冲区末尾分类。
  end_of_buffer(const char* what_arg) : error(errc::end_of_buffer, what_arg) {}
  end_of_buffer(const std::string& what_arg)
    : error(errc::end_of_buffer, what_arg) {}
};

// 字节内容不符合预期格式，异常类型可与数据截断区分。
struct malformed_input : public error {
  malformed_input() : error(errc::malformed_input) {}
  // 附带解码器给出的具体原因，供捕获方读取。
  malformed_input(const char* what_arg)
    : error(errc::malformed_input, what_arg) {}
  malformed_input(const std::string& what_arg)
    : error(errc::malformed_input, what_arg) {}
};
// 把已有的负 errno 包装成通用类别异常，调用方须传负值。
struct error_code : public error {
  error_code(int r) : error(-r, boost::system::generic_category()) {}
  // 附加说明的重载也只取负一次，保留原系统编号。
  error_code(int r, const char* what_arg)
    : error(-r, boost::system::generic_category(), what_arg) {}
  error_code(int r, const std::string& what_arg)
    : error(-r, boost::system::generic_category(), what_arg) {}
};
}
}

#endif // COMMON_CEPH_ERROR_CODE
