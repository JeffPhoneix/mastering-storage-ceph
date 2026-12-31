// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2008-2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_ARGPARSE_H
#define CEPH_ARGPARSE_H

/*
 * Ceph argument parsing library
 *
 * We probably should eventually replace this with something standard like popt.
 * Until we do that, though, this file is the place for argv parsing
 * stuff to live.
 */

#include <iosfwd>
#include <string>
#include <vector>

#include "common/entity_name.h"
#include "include/encoding.h"
#include "msg/msg_types.h" // for struct entity_addr_t

class entity_addrvec_t;

/////////////////////// Types ///////////////////////
// 保存读取配置前已确定的模块类型、实体身份和配置文件选择。
class CephInitParameters
{
public:
  // 以调用方模块类型构造默认身份，后续选项可覆盖名称。
  explicit CephInitParameters(uint32_t module_type_);

  // 模块类型决定早期解析是否消费短选项 -i。
  uint32_t module_type;
  // 实体名包含类型与标识，指定完整名称时可同时修改两者。
  EntityName name;
  // 默认允许读取配置，显式禁用时向初始化阶段传递该选择。
  bool no_config_file = false;

  // 只序列化初始化参数，不携带原命令行的字符串指针。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 按模块、实体名和配置开关的顺序写入第一版载荷。
    encode(module_type, bl);
    encode(name, bl);
    encode(no_config_file, bl);
    ENCODE_FINISH(bl);
  }
  // 从同一版本封装中恢复初始化所需的三个字段。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 按写入顺序还原，缺少必需字段时底层解码会抛出异常。
    decode(module_type, bl);
    decode(name, bl);
    decode(no_config_file, bl);
    DECODE_FINISH(bl);
  }
};
// 让通用编码函数能够转发到初始化参数的成员实现。
WRITE_CLASS_ENCODER(CephInitParameters)

/////////////////////// Functions ///////////////////////
// 按空白分词并追加到已有字符串向量。
extern void string_to_vec(std::vector<std::string>& args, std::string argstr);
// 清空环境参数缓存前须确保没有调用方继续借用其字符串。
extern void clear_g_str_vec();
// 合并环境与原始参数，未给变量名时读取 CEPH_ARGS。
extern void env_to_vec(std::vector<const char*>& args, const char *name=nullptr);
// 跳过程序名，返回借用原参数字符串的指针序列。
extern std::vector<const char*> argv_to_vec(int argc, const char* const * argv);
// 新分配的指针数组由调用方释放，字符串仍归原持有者。
extern void vec_to_argv(const char *argv0, std::vector<const char*>& args,
			int *argc, const char ***argv);

// 逐个追加地址组，失败时已经追加的结果仍保留。
extern bool parse_ip_port_vec(const char *s, std::vector<entity_addrvec_t>& vec,
			      int type=0);
// 消费独立的双横线并通知调用方停止选项解析。
bool ceph_argparse_double_dash(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i);
// 依次尝试以空指针结尾的别名，匹配后删除当前项并更新游标。
bool ceph_argparse_flag(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, ...);
// 字符串选项缺值时写入错误流，返回值仍表示已匹配。
bool ceph_argparse_witharg(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, std::string *ret,
	std::ostream &oss, ...);
// 无错误流的重载在缺值时直接结束进程。
bool ceph_argparse_witharg(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, std::string *ret, ...);
// 数值重载通过错误流报告转换失败，布尔返回值仅表示是否识别选项。
template<class T>
bool ceph_argparse_witharg(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, T *ret,
	std::ostream &oss, ...);
// 布尔结果以零或一写回，非法等号值写回负错误码，错误流可以为空。
bool ceph_argparse_binary_flag(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, int *ret,
	std::ostream *oss, ...);
// 提取配置路径、集群名与身份，保留后续解析器要处理的参数。
extern CephInitParameters ceph_argparse_early_args
	    (std::vector<const char*>& args, uint32_t module_type,
	     std::string *cluster, std::string *conf_file_list);
extern bool ceph_argparse_need_usage(const std::vector<const char*>& args);
extern void generic_server_usage();
extern void generic_client_usage();

#endif
