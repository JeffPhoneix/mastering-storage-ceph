/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 SUSE LINUX GmbH
 * Copyright (C) 2023 Cloudbase Solutions
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "rbd_mapping_config.h"

#include "common/debug.h"
#include "common/dout.h"
#include "common/win32/registry.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "rbd-wnbd: "

// 让创建与移除用同一套规则从镜像规格推导驱动实例名。
int construct_devpath_if_missing(Config* cfg)
{
  // Windows doesn't allow us to request specific disk paths when mapping an
  // image. This will just be used by rbd-wnbd and wnbd as an identifier.
  // 已指定设备标识时直接沿用，不再拼接镜像路径。
  if (cfg->devpath.empty()) {
    // 缺少镜像名就无法生成默认标识。
    if (cfg->imgname.empty()) {
      derr << "Missing image name." << dendl;
      return -EINVAL;
    }

    // 有池名才添加首段及分隔符。
    if (!cfg->poolname.empty()) {
      cfg->devpath += cfg->poolname;
      cfg->devpath += '/';
    }
    // 非默认命名空间在池和镜像之间单独占一段。
    if (!cfg->nsname.empty()) {
      cfg->devpath += cfg->nsname;
      cfg->devpath += '/';
    }

    // 镜像名是标识的必需部分。
    cfg->devpath += cfg->imgname;

    // 用快照后缀区分同一镜像的不同视图。
    if (!cfg->snapname.empty()) {
      cfg->devpath += '@';
      cfg->devpath += cfg->snapname;
    }
  }

  return 0;
}

// 磁盘可打开后登记映射，使其他进程能按实例名回查镜像。
int save_config_to_registry(Config* cfg)
{
  // 用设备标识定位本机服务下的子键。
  std::string strKey{ SERVICE_REG_KEY };
  strKey.append("\\");
  strKey.append(cfg->devpath);
  // 允许创建新键，也允许重建映射时更新旧键。
  auto reg_key = RegistryKey(
    g_ceph_context, HKEY_LOCAL_MACHINE, strKey.c_str(), true);
  // 未取得句柄时无法写入任何字段。
  if (!reg_key.hKey) {
      return -EINVAL;
  }

  int ret_val = 0;
  // Registry writes are immediately available to other processes.
  // Still, we'll do a flush to ensure that the mapping can be
  // recreated after a system crash.
  // 依次写进程和镜像定位信息，任一失败即短路，已写字段不会回滚。
  if (reg_key.set("pid", getpid()) ||
      reg_key.set("devpath", cfg->devpath) ||
      reg_key.set("poolname", cfg->poolname) ||
      reg_key.set("nsname", cfg->nsname) ||
      reg_key.set("imgname", cfg->imgname) ||
      reg_key.set("snapname", cfg->snapname) ||
      // 重建时重放命令行，持久标志决定是否重放。
      reg_key.set("command_line", cfg->command_line) ||
      reg_key.set("persistent", cfg->persistent) ||
      reg_key.set("admin_sock_path", g_conf()->admin_socket) ||
      // 只有前面各项都写成功才请求刷新注册表。
      reg_key.flush()) {
    // 字段写入和刷新失败统一交给启动路径按登记失败处理。
    ret_val = -EINVAL;
  }

  return ret_val;
}

// 显式注销或清理临时映射时只删除对应的注册表记录。
int remove_config_from_registry(Config* cfg)
{
  std::string strKey{ SERVICE_REG_KEY };
  strKey.append("\\");
  strKey.append(cfg->devpath);
  // 将删除结果交给调用方决定是否继续清理。
  return RegistryKey::remove(
    g_ceph_context, HKEY_LOCAL_MACHINE, strKey.c_str());
}

// 从已登记的设备标识还原镜像信息和重建参数。
int load_mapping_config_from_registry(std::string devpath, Config* cfg)
{
  std::string strKey{ SERVICE_REG_KEY };
  strKey.append("\\");
  strKey.append(devpath);
  // 查找时禁止新建，以免把未登记设备误认成空配置。
  auto reg_key = RegistryKey(
    g_ceph_context, HKEY_LOCAL_MACHINE, strKey.c_str(), false);
  // 打开失败时区分缺失与其他访问错误。
  if (!reg_key.hKey) {
    // 缺失子键单独返回，便于上层识别没有登记的设备。
    if (reg_key.missingKey)
      return -ENOENT;
    else
      return -EINVAL;
  }

  // 逐项读取但不检查单项返回值，函数成功不能证明字段齐全。
  reg_key.get("devpath", cfg->devpath);
  reg_key.get("poolname", cfg->poolname);
  reg_key.get("nsname", cfg->nsname);
  reg_key.get("imgname", cfg->imgname);
  reg_key.get("snapname", cfg->snapname);
  // 恢复入口会另行检查命令行是否为空。
  reg_key.get("command_line", cfg->command_line);
  reg_key.get("persistent", cfg->persistent);
  reg_key.get("admin_sock_path", cfg->admin_sock_path);

  return 0;
}
