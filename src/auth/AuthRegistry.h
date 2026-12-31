// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <map>
#include <vector>

#include "AuthAuthorizeHandler.h"
#include "AuthMethodList.h"
#include "common/ceph_mutex.h"
#include "common/config_obs.h"
#include "include/common_fwd.h" // for CephContext

// 按本端和对端角色维护握手策略，同时缓存服务端凭据验证器。
class AuthRegistry : public md_config_obs_t {
  // 借用进程上下文取得本地角色并订阅配置。
  CephContext *cct;
  // 查询和刷新共用此锁，验证器缓存的首次创建也在锁内完成。
  mutable ceph::mutex lock = ceph::make_mutex("AuthRegistry::lock");

  // 以认证方法编号索引，注册表拥有对象，连接只借用指针。
  std::map<int,AuthAuthorizeHandler*> authorize_handlers;

  // refresh_config() dropped cephx from these method lists because no key
  // loaded
  // 标记最近刷新是否因密钥加载失败从集群列表移除了 CephX。
  bool _no_keyring_disabled_cephx_cluster = false;
  // 记录服务端方法列表是否发生同样的移除。
  bool _no_keyring_disabled_cephx_service = false;
  // 单独标记客户端候选方法是否受到影响。
  bool _no_keyring_disabled_cephx_client = false;

  // CEPH_AUTH_*
  // 集群守护进程间使用的认证方法。
  std::vector<uint32_t> cluster_methods;
  // 服务端接收外部请求时允许的方法。
  std::vector<uint32_t> service_methods;
  // 本地客户端发起认证时依次考虑的方法。
  std::vector<uint32_t> client_methods;

  // CEPH_CON_MODE_*
  // 监视器或管理器参与的集群连接模式。
  std::vector<uint32_t> mon_cluster_modes;
  // 监视器或管理器面向其他角色的服务端模式。
  std::vector<uint32_t> mon_service_modes;
  // 客户端连接监视器或管理器时的偏好。
  std::vector<uint32_t> mon_client_modes;
  // 其他守护进程之间的传输模式。
  std::vector<uint32_t> cluster_modes;
  // 普通守护进程接受客户端时的传输模式。
  std::vector<uint32_t> service_modes;
  // 客户端访问普通服务时的传输偏好。
  std::vector<uint32_t> client_modes;

  // 用识别出的协议编号替换目标列表，允许结果为空。
  void _parse_method_list(const std::string& str, std::vector<uint32_t> *v);
  // 按配置顺序收集 CRC 和安全模式。
  void _parse_mode_list(const std::string& str, std::vector<uint32_t> *v);
  // 构造时直接调用，运行期调用方须持锁覆盖整个刷新过程。
  void _refresh_config();

public:
  // 注册变更观察者并载入初始配置。
  AuthRegistry(CephContext *cct);
  // 取消观察并回收所有按需创建的验证器。
  ~AuthRegistry();

  // 允许调用方主动重读配置和密钥环。
  void refresh_config() {
    // 与观察者回调及握手查询互斥，防止读到只更新了一部分的列表。
    std::scoped_lock l(lock);
    // 从原配置重建，重新判断 CephX 是否可用。
    _refresh_config();
  }

  // 按角色复制方法及尚未按方法过滤的模式，两类输出均可省略。
  void get_supported_methods(int peer_type,
			     std::vector<uint32_t> *methods,
			     std::vector<uint32_t> *modes=nullptr) const;
  // 判断该角色的方法列表是否包含指定编号。
  bool is_supported_method(int peer_type, int method) const;
  // 判断过滤密钥环后的列表是否还有候选方法。
  bool any_supported_methods(int peer_type) const;

  // 取得给定方法可用的传输模式，结果可能为空。
  void get_supported_modes(int peer_type,
			   uint32_t auth_method,
			   std::vector<uint32_t> *modes) const;

  // 按客户端偏好选取双方共同模式，失败返回未知模式。
  uint32_t pick_mode(int peer_type,
		     uint32_t auth_method,
		     const std::vector<uint32_t>& preferred_modes);

  // 此分类只将 CephX 视作安全认证方法。
  static bool is_secure_method(uint32_t method) {
    return (method == CEPH_AUTH_CEPHX);
  }

  // 传输是否加密由连接模式单独判定。
  static bool is_secure_mode(uint32_t mode) {
    return (mode == CEPH_CON_MODE_SECURE);
  }

  // 通过策略检查后借出验证器，注册表销毁后不可再用。
  AuthAuthorizeHandler *get_handler(int peer_type, int method);

  // 声明哪些配置项变化会触发刷新。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 变更通知触发整组策略重读。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string>& changed) override;

  // 查询任一角色列表是否因加载密钥失败而移除过 CephX。
  bool no_keyring_disabled_cephx() {
    // 在同一次加锁中读取三个标志，避免混合不同刷新结果。
    std::scoped_lock l(lock);
    return _no_keyring_disabled_cephx_cluster ||
      _no_keyring_disabled_cephx_service ||
      _no_keyring_disabled_cephx_client;
  }
  // only the methods get_supported_methods() gives for peer_type
  // 仅检查当前角色组合所用的方法列表是否受到影响。
  bool no_keyring_disabled_cephx(int peer_type) const;
};
