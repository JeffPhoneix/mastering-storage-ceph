/*
 * Copyright (C) 2021 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/
#include <regex>

#include "include/compat.h"
#include "include/cephfs/libcephfs.h"

#include "ceph_dokan.h"
#include "utils.h"

#include "common/ceph_argparse.h"
#include "common/config.h"
#include "common/win32/wstring.h"

#include "global/global_init.h"

void print_usage() {
  const char* usage_str = R"(
Usage: ceph-dokan.exe -l <mountpoint>
                      map -l <mountpoint>    Map a CephFS filesystem
                      unmap -l <mountpoint>  Unmap a CephFS filesystem

Map options:
  -l [ --mountpoint ] arg     mountpoint (path or drive letter) (e.g -l x)
  -x [ --root-path ] arg      mount a Ceph filesystem subdirectory

  --operation-timeout arg     Dokan operation timeout. Default: 120s.

  --debug                     enable debug output
  --dokan-stderr              enable stderr Dokan logging

  --read-only                 read-only mount
  -o [ --win-mount-mgr]       use the Windows mount manager
  --current-session-only      expose the mount only to the current user session
  --removable                 use a removable drive
  --win-vol-name arg          The Windows volume name. Default: Ceph - <fs_name>.
  --win-vol-serial arg        The Windows volume serial number. Default: <fs_id>.
  --max-path-len              The value of the maximum path length. Default: 256.
  --file-mode                 The access mode to be used when creating files.
  --dir-mode                  The access mode to be used when creating directories.
  --case-insensitive          Emulate a case insensitive filesystem by normalizing
                              paths. The original case is NOT preserved. Existing
                              paths with a different case cannot be accessed.
  --force-lowercase           Use lowercase when normalizing paths. Uppercase is
                              used by default.

Unmap options:
  -l [ --mountpoint ] arg     mountpoint (path or drive letter) (e.g -l x).
                              It has to be the exact same mountpoint that was
                              used when the mapping was created.

Common Options:
)";

  std::cout << usage_str;
  generic_client_usage();
}


// 先让 Ceph 消耗通用参数，再从剩余参数中提取映射选项和子命令。
int parse_args(
  std::vector<const char*>& args,
  std::ostream *err_msg,
  Command *command, Config *cfg)
{
  // 完全没有参数时直接报错，不进入默认映射流程。
  if (args.empty()) {
    std::cout << "ceph-dokan: -h or --help for usage" << std::endl;
    return -EINVAL;
  }

  std::string conf_file_list;
  std::string cluster;
  // 提前取出客户端身份、集群名和配置文件列表，供后续解析定位配置。
  CephInitParameters iparams = ceph_argparse_early_args(
    args, CEPH_ENTITY_TYPE_CLIENT, &cluster, &conf_file_list);

  // 这份临时配置只参与参数解析，主程序稍后用原始命令行初始化全局环境。
  ConfigProxy config{false};
  config->name = iparams.name;
  config->cluster = cluster;
  // 指定了配置文件就按列表读取，否则让配置层搜索默认位置。
  if (!conf_file_list.empty()) {
    config.parse_config_files(conf_file_list.c_str(), nullptr, 0);
  } else {
    config.parse_config_files(nullptr, nullptr, 0);
  }
  // 先读取客户端环境变量，再从参数向量中消耗 Ceph 自身的选项。
  config.parse_env(CEPH_ENTITY_TYPE_CLIENT);
  config.parse_argv(args);

  std::vector<const char*>::iterator i;
  std::ostringstream err;
  std::string mountpoint;
  std::string win_vol_name;
  std::string win_vol_serial;
  std::string max_path_len;
  std::string file_mode;
  std::string dir_mode;

  int thread_count;

  // 匹配成功的解析函数会移除参数并更新迭代器，未匹配项留给子命令检查。
  for (i = args.begin(); i != args.end(); ) {
    if (ceph_argparse_flag(args, i, "-h", "--help", (char*)NULL)) {
      *command = Command::Help;
      return 0;
    } else if (ceph_argparse_flag(args, i, "-v", "--version", (char*)NULL)) {
      *command = Command::Version;
    } else if (ceph_argparse_witharg(args, i, &mountpoint,
                                     "--mountpoint", "-l", (char *)NULL)) {
      // 本地挂载点需要宽字符串，下一分支的远端根路径则直接写入配置。
      cfg->mountpoint = to_wstring(mountpoint);
    } else if (ceph_argparse_witharg(args, i, &cfg->root_path,
                                     "--root-path", "-x", (char *)NULL)) {
    } else if (ceph_argparse_flag(args, i, "--debug", (char *)NULL)) {
      cfg->debug = true;
    } else if (ceph_argparse_flag(args, i, "--dokan-stderr", (char *)NULL)) {
      cfg->dokan_stderr = true;
    } else if (ceph_argparse_flag(args, i, "--read-only", (char *)NULL)) {
      // 只读选项作用于整个 Dokan 卷，打开时仍会单独推导句柄模式。
      cfg->readonly = true;
    } else if (ceph_argparse_flag(args, i, "--removable", (char *)NULL)) {
      // 可移动标志只改变 Windows 端的卷选项。
      cfg->removable = true;
    } else if (ceph_argparse_flag(args, i, "--win-mount-mgr", "-o", (char *)NULL)) {
      // 记录挂载管理器请求，等所有选项读完后统一检查会话冲突。
      cfg->use_win_mount_mgr = true;
    } else if (ceph_argparse_witharg(args, i, &win_vol_name,
                                     "--win-vol-name", (char *)NULL)) {
      // 卷标转换一次后由卷信息回调复用。
      cfg->win_vol_name = to_wstring(win_vol_name);
    } else if (ceph_argparse_witharg(args, i, &win_vol_serial,
                                     "--win-vol-serial", (char *)NULL)) {
      try {
        // 按十进制解析序列号，零值仍会在挂载后触发自动生成。
        cfg->win_vol_serial = std::stoul(win_vol_serial);
      // 无法转换或数值越界时向调用者报告原参数。
      } catch (std::logic_error&) {
        *err_msg << "ceph-dokan: invalid volume serial number: " << win_vol_serial;
        return -EINVAL;
      }
    } else if (ceph_argparse_witharg(args, i, &max_path_len,
                                     "--max-path-len", (char*)NULL)) {
      unsigned long max_path_length = 0;
      try {
        // 先按无符号数解析，转换失败就终止本次映射参数处理。
        max_path_length = std::stoul(max_path_len);
      } catch (std::logic_error&) {
        *err_msg << "ceph-dokan: invalid maximum path length: " << max_path_len;
        return -EINVAL;
      }

      // 超过允许上限时拒绝该值，避免将其作为卷能力返回。
      if (max_path_length > 32767) {
        *err_msg << "ceph-dokan: maximum path length should not "
                 << "exceed " << 32767;
        return -EINVAL;
      }

      // 下限包含 256，两个边界都通过后才覆盖默认值。
      if (max_path_length < 256) {
        *err_msg << "ceph-dokan: maximum path length should not "
                 << "have a value lower than 256";
        return -EINVAL;
      }

      cfg->max_path_len = max_path_length;
    } else if (ceph_argparse_witharg(args, i, &file_mode, "--file-mode", (char *)NULL)) {
      mode_t mode;
      try {
        // 按八进制解释文件权限，转换异常立即返回参数错误。
        mode = std::stol(file_mode, nullptr, 8);
      } catch (std::logic_error&) {
        *err_msg << "ceph-dokan: invalid file access mode: " << file_mode;
        return -EINVAL;
      }

      // 再检查完整文本，排除尾随字符、特殊权限位和全零模式。
      if (!std::regex_match(file_mode, std::regex("^[0-7]{3}$"))
          || mode < 01 || mode > 0777) {
        *err_msg << "ceph-dokan: invalid file access mode: " << file_mode;
        return -EINVAL;
      }
      // 仅更新普通文件创建模式，目录使用独立配置。
      cfg->file_mode = mode;
    } else if (ceph_argparse_witharg(args, i, &dir_mode, "--dir-mode", (char *)NULL)) {
      mode_t mode;
      try {
        // 目录权限也按八进制读取，转换失败时保留原配置。
        mode = std::stol(dir_mode, nullptr, 8);
      } catch (std::logic_error&) {
        *err_msg << "ceph-dokan: invalid directory access mode: " << dir_mode;
        return -EINVAL;
      }
      // 目录模式必须恰好三位且非零，这里没有强制添加执行位。
      if (!std::regex_match(dir_mode, std::regex("^[0-7]{3}$"))
          || mode < 01 || mode > 0777) {
        *err_msg << "ceph-dokan: invalid directory access mode: " << dir_mode;
        return -EINVAL;
      }
      // 通过校验的权限将用于新建目录。
      cfg->dir_mode = mode;
    } else if (ceph_argparse_flag(args, i, "--current-session-only", (char *)NULL)) {
      // 只限制映射的会话可见性，不更换 Ceph 客户端身份。
      cfg->current_session_only = true;
    } else if (ceph_argparse_witharg(args, i, &thread_count,
                                     err, "--thread-count", "-t", (char *)NULL)) {
      // 旧线程数选项仍会被消耗，但不传给新版 Dokan。
      std::cerr << "ceph-dokan: the thread count parameter is not supported by Dokany v2 "
                << "and has been deprecated." << std::endl;
    } else if (ceph_argparse_witharg(args, i, (int*)&cfg->operation_timeout,
                                     err, "--operation-timeout", (char *)NULL)) {
      // 整数解析器把错误写入共享流，流中已有错误时也会在此返回。
      if (!err.str().empty()) {
        *err_msg << "ceph-dokan: " << err.str();
        return -EINVAL;
      }
      // 超时单位为秒，此处只拒绝负值。
      if (cfg->operation_timeout < 0) {
        *err_msg << "ceph-dokan: Invalid argument for operation-timeout";
        return -EINVAL;
      }
    } else if (ceph_argparse_flag(args, i, "--case-insensitive", (char *)NULL)) {
      // 同时改变路径转换规则和卷报告的大小写能力。
      cfg->case_sensitive = false;
    } else if (ceph_argparse_flag(args, i, "--force-lowercase", (char *)NULL)) {
      // 只改变转换方向，单独指定此项不会启用大小写归一化。
      cfg->convert_to_uppercase = false;
    } else {
      // 保留未匹配的词，继续寻找排在子命令之后的选项。
      ++i;
    }
  }

  // 挂载管理器对所有会话发布盘符，无法同时满足当前会话限制。
  if (cfg->use_win_mount_mgr && cfg->current_session_only) {
    *err_msg << "ceph-dokan: The mount manager always mounts the drive "
             << "for all user sessions.";
    return -EINVAL;
  }

  // 剩余首项决定局部命令，最终会覆盖此前直接写入的命令值。
  Command cmd = Command::None;
  if (args.begin() != args.end()) {
    if (strcmp(*args.begin(), "help") == 0) {
      cmd = Command::Help;
    } else if (strcmp(*args.begin(), "version") == 0) {
      cmd = Command::Version;
    // 映射与移除共用挂载点参数，实际操作由主程序分派。
    } else if (strcmp(*args.begin(), "map") == 0) {
      cmd = Command::Map;
    } else if (strcmp(*args.begin(), "unmap") == 0) {
      cmd = Command::Unmap;
    } else {
      // 首项不能识别时直接报错，避免误用默认映射。
      *err_msg << "ceph-dokan: unknown command: " <<  *args.begin();
      return -EINVAL;
    }
    // 消耗唯一的子命令，余下的词将在末尾判为多余参数。
    args.erase(args.begin());
  }
  // 只有选项而没有位置命令时默认尝试挂载。
  if (cmd == Command::None) {
    // The default command.
    cmd = Command::Map;
  }

  switch (cmd) {
    case Command::Map:
    case Command::Unmap:
      // 创建和移除映射都必须有本地挂载点。
      if (cfg->mountpoint.empty()) {
        *err_msg << "ceph-dokan: missing mountpoint.";
        return -EINVAL;
      }
      break;
    default:
      break;
  }

  // 完成通用选项和子命令解析后，不再接受额外位置参数。
  if (args.begin() != args.end()) {
    *err_msg << "ceph-dokan: unknown args: " << *args.begin();
    return -EINVAL;
  }

  // 通过全部检查后才将局部命令交给主程序。
  *command = cmd;
  return 0;
}

// 将已校验的映射配置转换成 DokanMain 使用的选项结构。
int set_dokan_options(Config *cfg, PDOKAN_OPTIONS dokan_options) {
  // 清空未设置的选项位和指针，再写入本次编译使用的接口版本。
  ZeroMemory(dokan_options, sizeof(DOKAN_OPTIONS));
  dokan_options->Version = DOKAN_VERSION;
  // 此处借用字符串存储，映射循环退出前不能使其失效。
  dokan_options->MountPoint = cfg->mountpoint.c_str();
  // 命令行以秒计，Dokan 超时以毫秒计。
  dokan_options->Timeout = cfg->operation_timeout * 1000;

  // 根据设备类型选择是否向系统声明可移动卷。
  if (cfg->removable)
    dokan_options->Options |= DOKAN_OPTION_REMOVABLE;
  // 需要系统管理盘符时启用挂载管理器。
  if (cfg->use_win_mount_mgr)
    dokan_options->Options |= DOKAN_OPTION_MOUNT_MANAGER;
  // 会话限制已在解析阶段与挂载管理器做过互斥检查。
  if (cfg->current_session_only)
    dokan_options->Options |= DOKAN_OPTION_CURRENT_SESSION;
  // 在驱动层声明卷写保护，不修改远端文件权限。
  if (cfg->readonly)
    dokan_options->Options |= DOKAN_OPTION_WRITE_PROTECT;
  if (cfg->debug)
    dokan_options->Options |= DOKAN_OPTION_DEBUG;
  if (cfg->dokan_stderr)
    dokan_options->Options |= DOKAN_OPTION_STDERR;

  return 0;
}
