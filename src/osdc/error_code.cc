// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat <contact@redhat.com>
 * Author: Adam C. Emerson <aemerson@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <string>

#include "common/error_code.h"
#include "error_code.h"

namespace bs = boost::system;

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wnon-virtual-dtor"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wnon-virtual-dtor"
// 给 Objecter 的错误提供文本、跨类别比较和 Ceph 整数返回值转换，重发决策留在 Objecter。
class osdc_error_category : public ceph::converting_category {
public:
  // 类别不保存单次请求的状态，可供不同会话共用。
  osdc_error_category(){}
  // 提供与服务端错误类别相区分的名称。
  const char* name() const noexcept override;
  // 返回静态文本，调用者可以不提供缓冲区。
  const char* message(int ev, char*, std::size_t) const noexcept override;
  // 为需要持有消息副本的调用者返回字符串。
  std::string message(int ev) const override;
  // 将具体错误归入调用者可以跨模块判断的 Ceph 或通用条件。
  bs::error_condition default_error_condition(int ev) const noexcept
    override;
  // 除默认条件外，还接受池和快照错误对应的其他条件。
  bool equivalent(int ev, const bs::error_condition& c) const
    noexcept override;
  // 保留基类以 error_code 和条件数值为参数的反向比较重载。
  using ceph::converting_category::equivalent;
  // 供 ceph::from_error_code 将非零错误转换为负 errno。
  int from_code(int ev) const noexcept override;
};
#pragma GCC diagnostic pop
#pragma clang diagnostic pop

// 用固定名称标识客户端错误的来源。
const char* osdc_error_category::name() const noexcept {
  return "osdc";
}

// 每个分支都返回字符串字面量，无需写入缓冲区或按容量截断。
const char* osdc_error_category::message(int ev, char*,
					 std::size_t) const noexcept {
  // 成功值不在从一开始的枚举中，须在分派前单独识别。
  if (ev == 0)
    return "No error";

  // 按原始错误码选取文本，保留转换为通用条件后会丢失的失败原因。
  switch (static_cast<osdc_errc>(ev)) {
  // 指明缺失的是池，便于与池内快照缺失区分。
  case osdc_errc::pool_dne:
    return "Pool does not exist";

  // 指出创建请求与已有池重名。
  case osdc_errc::pool_exists:
    return "Pool already exists";

  // 多种输入检查都可能失败，错误码本身未记录具体参数。
  case osdc_errc::precondition_violated:
    return "Precondition for operation not satisfied";

  // 将缺少操作所需能力与参数校验失败分开报告。
  case osdc_errc::not_supported:
    return "Operation not supported";

  // 同样是名称冲突，这里定位到池内快照。
  case osdc_errc::snapshot_exists:
    return "Snapshot already exists";

  // 指明按名称查找快照失败。
  case osdc_errc::snapshot_dne:
    return "Snapshot does not exist";

  // 超时只能说明等待期限已到，无法据此判断远端是否执行过命令。
  case osdc_errc::timed_out:
    return "Operation timed out";

  // 明确指出映射中的池标志，避免误判为一次设备读写失败。
  case osdc_errc::pool_eio:
    return "Pool EIO flag set";

  // 客户端处理回复时发生异常，即使 OSD 返回成功也可能看到此消息。
  case osdc_errc::handler_failed:
    return "Handler function threw unknown exception";
  }

  // 未识别的非零值也要给无异常接口提供有效文本。
  return "Unknown error";
}

// 复用静态文本重载，空指针和零长度表示无需调用者提供存储。
std::string osdc_error_category::message(int ev) const {
  return message(ev, nullptr, 0);
}

// 默认条件只保留通用失败语义，原 error_code 仍可用于追查具体原因。
bs::error_condition
osdc_error_category::default_error_condition(int ev) const noexcept {
  // 池和快照共用 Ceph 的存在性条件，其余已知错误使用通用条件。
  switch (static_cast<osdc_errc>(ev)) {
  // 池缺失默认匹配不存在，映射未命中由 equivalent 额外匹配。
  case osdc_errc::pool_dne:
    return ceph::errc::does_not_exist;
  // 创建池重名时允许调用者统一判断资源已存在。
  case osdc_errc::pool_exists:
    return ceph::errc::exists;
  // 枚举范围或数量不合法时归为参数错误。
  case osdc_errc::precondition_violated:
    return bs::errc::invalid_argument;
  // 集群缺少所需能力时，调用者可单独判断操作不受支持。
  case osdc_errc::not_supported:
    return bs::errc::operation_not_supported;
  // 快照重名与池重名可按同一条件处理。
  case osdc_errc::snapshot_exists:
    return ceph::errc::exists;
  // 按不存在判断时无需区分缺少池还是快照。
  case osdc_errc::snapshot_dne:
    return ceph::errc::does_not_exist;
  // 超时保留独立条件，便于与一般 I/O 错误区分。
  case osdc_errc::timed_out:
    return bs::errc::timed_out;
  // 池标志阻止操作时，对外归为 I/O 错误。
  case osdc_errc::pool_eio:
    return bs::errc::io_error;
  // 回复处理异常也归为 I/O 错误，仅凭此条件无法认定池设置了 EIO。
  case osdc_errc::handler_failed:
    return bs::errc::io_error;
  }

  // 零和未知数值保留原类别，避免把相同数字误当作通用条件。
  return { ev, *this };
}

// 比较具体错误码与条件时允许多个匹配项，不改变错误码本身。
bool osdc_error_category::equivalent(int ev,
                                     const bs::error_condition& c) const noexcept {
  // 池缺失既可按通用的 ENOENT 判断，也可按 Ceph 映射未命中判断。
  if (static_cast<osdc_errc>(ev) == osdc_errc::pool_dne) {
    if (c == bs::errc::no_such_file_or_directory) {
      return true;
    }
    // 映射未命中是额外匹配项，默认条件仍是 does_not_exist。
    if (c == ceph::errc::not_in_map) {
      return true;
    }
  }
  // 让按通用 EEXIST 判断名称冲突的调用者识别池重名。
  if (static_cast<osdc_errc>(ev) == osdc_errc::pool_exists) {
    if (c == bs::errc::file_exists) {
      return true;
    }
  }
  // 快照重名也匹配 EEXIST，但两个具体错误码仍然不同。
  if (static_cast<osdc_errc>(ev) == osdc_errc::snapshot_exists) {
    if (c == bs::errc::file_exists) {
      return true;
    }
  }
  // 快照缺失同样允许按 ENOENT 判断。
  if (static_cast<osdc_errc>(ev) == osdc_errc::snapshot_dne) {
    if (c == bs::errc::no_such_file_or_directory) {
      return true;
    }
    // 即使池存在，池内快照未命中也匹配 not_in_map。
    if (c == ceph::errc::not_in_map) {
      return true;
    }
  }

  // 额外条件均未命中时仍须比较默认条件，包括原类别下的未知值。
  return default_error_condition(ev) == c;
}

// 这里只根据错误码换算负 errno，Objecter 另传给 Context 的整数结果可能不同。
int osdc_error_category::from_code(int ev) const noexcept {
  // ceph::from_error_code 已先截获成功值零。
  switch (static_cast<osdc_errc>(ev)) {
  // 此处固定返回缺失错误，强制指定 OSD 时 _check_op_pool_dne 可另传 -EAGAIN。
  case osdc_errc::pool_dne:
    return -ENOENT;
  // 池名冲突沿用已有资源的返回值。
  case osdc_errc::pool_exists:
    return -EEXIST;
  // 前置检查失败提示调用者修正参数。
  case osdc_errc::precondition_violated:
    return -EINVAL;
  // 缺少操作所需能力时保留与参数错误不同的返回值。
  case osdc_errc::not_supported:
    return -EOPNOTSUPP;
  // 转成整数后，快照重名与池重名无法区分。
  case osdc_errc::snapshot_exists:
    return -EEXIST;
  // 快照缺失与池缺失共用同一个负 errno。
  case osdc_errc::snapshot_dne:
    return -ENOENT;
  // 将等待超时传给使用整数结果的调用者。
  case osdc_errc::timed_out:
    return -ETIMEDOUT;
  // 与 Objecter 在寻址阶段发现池 EIO 时给出的整数结果一致。
  case osdc_errc::pool_eio:
    return -EIO;
  // 处理回复的异常也折算为 -EIO，整数值无法指明异常来源。
  case osdc_errc::handler_failed:
    return -EIO;
  }
  // 没有对应关系时报告值域错误，不能直接对枚举数值取负。
  return -EDOM;
}

// 为错误码和条件提供同一个类别对象，供 Boost.System 比较类别身份。
const bs::error_category& osdc_category() noexcept {
  // 首次调用时初始化一次，返回的引用可跨越发起请求的栈帧。
  static const osdc_error_category c;
  return c;
}
