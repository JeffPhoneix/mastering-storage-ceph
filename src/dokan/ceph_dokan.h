/*
 * Copyright (C) 2021 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#pragma once

// 默认给每次 Dokan 操作五分钟，填入驱动选项时再换算成毫秒。
#define CEPH_DOKAN_IO_DEFAULT_TIMEOUT 60 * 5 // Seconds

// Avoid conflicting COM types, exposed when using C++.
#define _OLE2_H_

#include <bcrypt.h>  // for typedef of NTSTATUS
#include <dokan.h>

// 每次映射共用一份配置，启动时填写，文件回调通过全局指针读取。
struct Config {
  // 控制 Windows 将映射卷呈现为可移动设备。
  bool removable = false;
  // 交给 Dokan 设置卷写保护，单个句柄的访问模式另行记录。
  bool readonly = false;
  // 启用 Windows 挂载管理器会让映射对所有会话可见。
  bool use_win_mount_mgr = false;
  // 限制映射只在当前会话可见，与挂载管理器互斥。
  bool current_session_only = false;
  bool debug = false;
  bool dokan_stderr = false;

  // 保存命令行传入的秒数，解析时允许零值。
  int operation_timeout = CEPH_DOKAN_IO_DEFAULT_TIMEOUT;

  // 本地盘符或目录用宽字符串保存，移除映射时也用这个名字。
  std::wstring mountpoint = L"";
  // 交给 ceph_mount 的远端子树根，默认暴露整个文件系统。
  std::string root_path = "/";

  // 空卷标在挂载成功后按客户端文件系统名补齐。
  std::wstring win_vol_name = L"";
  // 零值触发自动生成，非零值直接作为 Windows 卷序列号。
  unsigned long win_vol_serial = 0;
  // 卷信息回调将此值报告为单个路径分量的最大长度。
  unsigned long max_path_len = 256;
  // 创建普通文件时传给 ceph_open 的权限位。
  mode_t file_mode = 0755;
  // 单独控制 ceph_mkdir 的目录权限，包括遍历所需的执行位。
  mode_t dir_mode = 0755;

  // 关闭后按统一大小写查找路径，也不再向 Windows 声明保留原大小写。
  bool case_sensitive = true;
  // Convert new file paths to upper case in case of case insensitive mounts.
  // Visual Studio recommends normalizing to uppercase in order to avoid
  // locale issues (CA1308).
  // 仅在启用路径归一化时选择大写或小写。
  bool convert_to_uppercase = true;
  // TODO: consider adding an option to preserve the original case.
  // It could be stored using an extended attribute.
};

// 主程序持有配置，Dokan 选项会直接借用其中的挂载点字符串。
extern Config *g_cfg;

// TODO: list and service commands.
// 解析结果决定是否初始化客户端以及是否进入文件系统回调循环。
enum class Command {
  // 尚未指定子命令时，解析器默认选择映射。
  None,
  Version,
  Help,
  // 挂载远端子树并向 Windows 注册本地入口。
  Map,
  // 按原挂载点通知 Dokan 移除现有映射。
  Unmap,
};

void print_usage();
// 消耗已识别的参数并填入命令和配置，参数无效时返回负错误码。
int parse_args(
  std::vector<const char*>& args,
  std::ostream *err_msg,
  Command *command, Config *cfg);
// 填充调用方分配的选项，挂载期间须保持配置中的挂载点有效。
int set_dokan_options(Config *cfg, PDOKAN_OPTIONS dokan_options);
