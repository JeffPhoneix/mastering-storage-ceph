
// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 Clyso GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "keyring.h"

#include <memory>

#if defined(__linux__)
extern "C" {
#include <keyutils.h>
}
#endif

namespace ceph {

// 按编译平台选择后端，网关随后单独检查运行时能力。
std::unique_ptr<Keyring> Keyring::get_best() {
#if defined(__linux__)
  return std::make_unique<LinuxKeyring>();
#else
  return std::make_unique<UnsupportedKeyring>();
#endif
}

// 占位后端把未实现错误放入失败分支，不构造秘密句柄。
tl::expected<std::unique_ptr<KeyringSecret>, std::error_code>
UnsupportedKeyring::add(
    const std::string& key, const std::string& secret) noexcept {
  return tl::unexpected(std::error_code(ENOSYS, std::system_category()));
}

// 缺少平台支持时始终返回假，仅在调用者提供地址时填写原因。
bool UnsupportedKeyring::supported(std::error_code* ec) noexcept {
  if (ec != nullptr) {
    *ec = {ENOSYS, std::system_category()};
  }
  return false;
}

// 不支持读取时保留调用者原有的字符串。
[[nodiscard]] std::error_code UnsupportedKeyringSecret::read(
    std::string& out) const {
  return {ENOSYS, std::system_category()};
}

// 没有内核操作可执行，明确报告未实现。
[[nodiscard]] std::error_code UnsupportedKeyringSecret::remove() const {
  return {ENOSYS, std::system_category()};
}

// 占位对象从不代表已保存的秘密。
[[nodiscard]] bool UnsupportedKeyringSecret::initialized() const {
  return false;
}

// Linux 添加路径按实际字节数写入进程密钥环，失败将系统错误交回缓存。
// 能力探测依次添加、读取并重置探针，任一步失败都返回假并按需填写错误码。
// 初始化时允许内核创建进程密钥环，供随后启动的线程使用。
// 读取先清空并调整输出长度，内核返回负一时保留系统错误，长度不符则报告参数错误。
// 撤销只使内核条目失效，重置在撤销成功后才把序号设为负一并把长度清零。
// 析构会再尝试重置，已交出序号的句柄直接返回参数错误，不再访问内核。
#if defined(__linux__)

LinuxKeyringSecret::LinuxKeyringSecret(key_serial_t serial, size_t len) noexcept
    : _len(len), _serial(serial) {}

LinuxKeyringSecret::~LinuxKeyringSecret() noexcept {
  reset();
}

tl::expected<std::unique_ptr<KeyringSecret>, std::error_code> LinuxKeyring::add(
    const std::string& key, const std::string& secret) noexcept {
  const auto serial = add_key(
      "user", key.c_str(), secret.c_str(), secret.size(),
      KEY_SPEC_PROCESS_KEYRING);
  if (serial == -1) {
    return tl::unexpected(std::error_code(errno, std::system_category()));
  }
  return std::unique_ptr<KeyringSecret>(
      new LinuxKeyringSecret(serial, secret.size()));
}

bool LinuxKeyring::supported(std::error_code* ec) noexcept {
  LinuxKeyring keyring;
  auto maybe_secret = keyring.add("ceph_test_keyring_support", "ceph");
  if (!maybe_secret) {
    if (ec != nullptr) {
      *ec = maybe_secret.error();
    }
    return false;
  }
  std::string out;
  auto* secret = static_cast<LinuxKeyringSecret*>(maybe_secret.value().get());
  if (auto err = secret->read(out); err) {
    if (ec != nullptr) {
      *ec = err;
    }
    return false;
  }
  if (auto err = secret->reset(); err) {
    if (ec != nullptr) {
      *ec = err;
    }
    return false;
  }
  return true;
}

std::error_code LinuxKeyringSecret::initialize_process_keyring() noexcept {
  if (keyctl_get_keyring_ID(KEY_SPEC_PROCESS_KEYRING, 1) == -1) {
    return {errno, std::system_category()};
  }
  return {};
}

[[nodiscard]] std::error_code LinuxKeyringSecret::read(std::string& out) const {
  out.clear();
  out.resize(_len);
  const auto ret = keyctl_read(_serial, out.data(), _len);
  if (ret == -1) {
    return {errno, std::system_category()};
  } else if (static_cast<size_t>(ret) != _len) {
    return {EINVAL, std::generic_category()};
  }
  return {};
}

[[nodiscard]] std::error_code LinuxKeyringSecret::remove() const {
  const auto ret = keyctl_invalidate(_serial);
  if (ret != 0) {
    return {errno, std::system_category()};
  }
  return {};
}

[[nodiscard]] std::error_code LinuxKeyringSecret::reset() {
  if (_serial == -1) {
    return {EINVAL, std::generic_category()};
  }
  if (const auto ret = remove(); ret) {
    return ret;
  }
  _serial = -1;
  _len = 0;
  return {};
}

[[nodiscard]] bool LinuxKeyringSecret::initialized() const {
  return _len > 0 && _serial != -1;
}

#endif

}  // namespace ceph
