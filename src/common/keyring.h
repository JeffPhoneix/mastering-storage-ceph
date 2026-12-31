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

#pragma once

#include <memory>
#include <ostream>
#include <system_error>
#include <utility>

#include "fmt/ostream.h"
#include "include/expected.hpp"

namespace ceph {

// 用句柄管理秘密，调用方只在需要使用时读出内容。
class KeyringSecret {
 public:
  // 允许通过基类指针释放具体后端持有的资源。
  virtual ~KeyringSecret() noexcept = default;
  // 仅在错误码为空时使用输出，失败时缓冲区可能已被改写。
  [[nodiscard]] virtual std::error_code read(std::string& out) const = 0;
  // 请求后端使秘密失效，调用后不能凭本地字段判断能否再次读取。
  [[nodiscard]] virtual std::error_code remove() const = 0;
  // 只查询句柄本地状态，不向后端发起读取。
  [[nodiscard]] virtual bool initialized() const = 0;
  friend std::ostream& operator<<(
      std::ostream& os, const KeyringSecret& secret) {
    return os;
  }
};

// 网关密钥缓存通过此接口选择存储后端并探测可用性。
class Keyring {
 public:
  // 后端和已交出的秘密句柄分别由各自的所有者销毁。
  virtual ~Keyring() noexcept = default;
  // 按名称保存指定字节串，成功移交句柄，失败携带系统错误。
  virtual tl::expected<std::unique_ptr<KeyringSecret>, std::error_code> add(
      const std::string& key, const std::string& secret) noexcept = 0;
  // 可传空指针忽略失败原因，成功时不依赖错误输出被清空。
  virtual bool supported(std::error_code* ec) noexcept = 0;
  // 返回后端名称的借用视图。
  [[nodiscard]] virtual std::string_view name() const noexcept = 0;

  // 根据编译平台构造实现，运行环境能否使用仍需探测。
  static std::unique_ptr<Keyring> get_best();
};

// 不支持密钥环的平台保留统一接口，操作明确返回未实现。
class UnsupportedKeyringSecret : public KeyringSecret {
 public:
  // 占位句柄没有内核资源需要撤销。
  ~UnsupportedKeyringSecret() noexcept override = default;
  // 读取失败且不填写输出。
  [[nodiscard]] std::error_code read(std::string& out) const override;
  // 没有可供撤销的内核条目。
  [[nodiscard]] std::error_code remove() const override;
  // 占位句柄始终未初始化。
  [[nodiscard]] bool initialized() const override;
  friend std::ostream& operator<<(
      std::ostream& os, const UnsupportedKeyringSecret& secret) {
    os << "UnsupportedKeyringSecret{}";
    return os;
  }
};

// 平台缺少实现时让缓存通过能力探测退出。
class UnsupportedKeyring : public Keyring {
 public:
  ~UnsupportedKeyring() noexcept override = default;
  // 添加失败，不会把秘密另存到用户态容器。
  tl::expected<std::unique_ptr<KeyringSecret>, std::error_code> add(
      const std::string& key, const std::string& secret) noexcept override;
  // 返回假并按需写出未实现错误。
  bool supported(std::error_code* ec) noexcept override;
  // 固定名称的存储期覆盖调用方使用视图的时间。
  [[nodiscard]] std::string_view name() const noexcept override {
    return "Unsupported";
  }
};

/// RAII style wrapper around a secret stored in the Linux Key
/// Retention Service.
/// See: add_key(2), keyctl_read(3), keyctl_invalidate(3)
// 将内核序号的清理责任绑定到句柄生命周期。
class LinuxKeyringSecret : public KeyringSecret {
  // 保存添加时的字节数，读取时用来检查实际长度。
  size_t _len;
  // 负一表示该句柄已交出或清除了序号。
  int _serial;

  // 仅由获准访问的创建方包装内核返回的序号。
  explicit LinuxKeyringSecret(int serial, size_t len) noexcept;

 public:
  // 禁止默认构造和复制，避免复制出多个负责撤销的句柄。
  LinuxKeyringSecret() = delete;
  LinuxKeyringSecret(const LinuxKeyringSecret&) = delete;
  LinuxKeyringSecret& operator=(const LinuxKeyringSecret&) = delete;
  // 接管长度和序号，同时让源对象析构时跳过内核撤销。
  LinuxKeyringSecret(LinuxKeyringSecret&& other) noexcept
      : _len(std::exchange(other._len, 0)),
        _serial(std::exchange(other._serial, -1)) {};

  // 移动赋值先尝试清理目标原先管理的条目。
  LinuxKeyringSecret& operator=(LinuxKeyringSecret&& other) noexcept {
    // 自移动时保留原序号，避免先撤销再接管同一条目。
    if (this != &other) {
      // 仅已初始化的目标尝试重置，此处不传播清理失败。
      if (this->initialized()) {
        this->reset();
      }
      // 即使旧条目清理失败也会覆盖字段，并清空来源。
      _len = std::exchange(other._len, 0);
      _serial = std::exchange(other._serial, -1);
    }
    return *this;
  };

  // 析构时尝试重置，调用者无法从析构取得错误码。
  ~LinuxKeyringSecret() noexcept override;

  // Initialize the process keyring. Do this before starting any
  // threads that want to share possession of keys in the process
  // keyring
  // 在启动共享密钥的线程之前取得或创建进程密钥环。
  [[nodiscard]] static std::error_code initialize_process_keyring() noexcept;

  // 读入调用方字符串，实际长度必须与创建时一致。
  [[nodiscard]] std::error_code read(std::string& out) const override;
  // 只请求内核失效，不清除本地序号和长度。
  [[nodiscard]] std::error_code remove() const override;
  // 同时检查非零长度和有效序号，不能证明内核条目仍存在。
  [[nodiscard]] bool initialized() const override;

 private:
  // 只有内核撤销成功才清空本地字段。
  std::error_code reset();

  friend std::ostream& operator<<(
      std::ostream& os, const LinuxKeyringSecret& secret) {
    if (secret._serial == -1) {
      return os << "LinuxKeyringSecret{}";
    }
    return os << "LinuxKeyringSecret{" << secret._serial << "}";
  }
  friend class LinuxKeyringTest_LifecycleMoveAssignResetsDestination_Test;
  friend class LinuxKeyringTest_ResetClearsState_Test;
  // 允许后端构造句柄并在能力探测时显式检查重置结果。
  friend class LinuxKeyring;
};

// 使用进程密钥环保存网关缓存的秘密。
class LinuxKeyring : public Keyring {
 public:
  // Add a secret to the kernel process keyring. Beware: calling this
  // with with an existing key _updates_ the value and causes multiple
  // instances to refer to the same key.
  // 同名写入可能更新已有条目，独立清理的句柄需要不同名称。
  tl::expected<std::unique_ptr<KeyringSecret>, std::error_code> add(
      const std::string& key, const std::string& secret) noexcept override;
  // 通过添加、读取和撤销探测当前进程的实际权限。
  bool supported(std::error_code* ec) noexcept override;
  // 返回内核后端名称，不读取任何密钥内容。
  [[nodiscard]] std::string_view name() const noexcept override {
    return "Linux Kernel Key Retention Service";
  };

  ~LinuxKeyring() override = default;
};
}  // namespace ceph

#if FMT_VERSION >= 90000
template <typename T>
struct fmt::formatter<
    T, std::enable_if_t<std::is_base_of_v<ceph::KeyringSecret, T>, char>>
    : fmt::ostream_formatter {};
#endif
