// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <string>
#include "common/Formatter.h"
#include "include/encoding.h"

// 描述一条命令的参数、权限与路由约束，选举胜方会向同伴分发整张命令表。
struct MonCommand {
  // 前缀用于查找命令，其后的参数描述也参与版本兼容判断。
  std::string cmdstring;
  // 帮助文字可随版本变化，不影响本地能否按同一签名处理。
  std::string helpstring;
  // 命令所属模块提供权限检查所需的服务名。
  std::string module;
  // 按字符列出所需权限，分派时分别检查读、写、执行。
  std::string req_perms;
  // 未指定标志时按普通命令处理，旧版命令表也采用这个默认值。
  uint64_t flags = 0;

  // MonCommand flags
  // 普通 COMMAND 条目使用零掩码。
  static const uint64_t FLAG_NONE       = 0;
  // 本机无法处理时禁止转给主节点，收到代理转发也要拒绝。
  static const uint64_t FLAG_NOFORWARD  = 1 << 0;
  // 已废弃的命令由 Monitor 返回不支持。
  static const uint64_t FLAG_OBSOLETE   = 1 << 1;
  // 仅当配置要求把弃用命令视为废弃时才据此拒绝。
  static const uint64_t FLAG_DEPRECATED = 1 << 2;
  // 标明应交给管理器处理的命令。
  static const uint64_t FLAG_MGR        = 1 << 3;
  // 提示客户端该命令适合周期性查询。
  static const uint64_t FLAG_POLL       = 1 << 4;
  // 隐藏帮助条目本身不授予执行权限。
  static const uint64_t FLAG_HIDDEN     = 1 << 5;
  // asok and tell commands are not forwarded, and they should not be listed
  // in --help output.
  // 定向命令同时要求本机处理和隐藏，两个位缺一不可。
  static const uint64_t FLAG_TELL       = (FLAG_NOFORWARD | FLAG_HIDDEN);

  // 要求掩码中的位全部命中，传入零时恒成立。
  bool has_flag(uint64_t flag) const { return (flags & flag) == flag; }
  // 叠加指定标志，保留已有路由限制。
  void set_flag(uint64_t flag) { flags |= flag; }
  // 仅清除掩码内的位，组合标志会一起清除。
  void unset_flag(uint64_t flag) { flags &= ~flag; }

  // 单条命令独立封装版本，标志紧跟该条的基础字段。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    // 先复用命令表的基础布局，再附上本条标志。
    encode_bare(bl);
    encode(flags, bl);
    ENCODE_FINISH(bl);
  }

  // 按单条格式读取，不能用它逐项解开整张命令表。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    // 基础字段读完后迭代器才指向本条的标志。
    decode_bare(bl);
    decode(flags, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("cmdstring", cmdstring);
    f->dump_string("helpstring", helpstring);
    f->dump_string("module", module);
    f->dump_string("req_perms", req_perms);
    f->dump_unsigned("flags", flags);
  }

  static std::list<MonCommand> generate_test_instances() {
    std::list<MonCommand> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().cmdstring = "foo";
    ls.back().helpstring = "bar";
    ls.back().module = "baz";
    ls.back().req_perms = "quux";
    ls.back().flags = FLAG_NOFORWARD;
    return ls;
  }

  /**
   * Unversioned encoding for use within encode_array.
   */
  // 基础记录只含字符串，版本和标志由外层编码器安排。
  void encode_bare(ceph::buffer::list &bl) const {
    using ceph::encode;
    // 签名和帮助在前，模块和权限在后，收发两端依赖固定次序。
    encode(cmdstring, bl);
    encode(helpstring, bl);
    encode(module, bl);
    encode(req_perms, bl);
    // 继续写入旧版可用入口字段，保持后续记录的偏移。
    std::string availability = "cli,rest";  // Removed field, for backward compat
    encode(availability, bl);
  }
  // 从当前位置读取一条基础记录，保留外层对标志的控制。
  void decode_bare(ceph::buffer::list::const_iterator &bl) {
    using ceph::decode;
    decode(cmdstring, bl);
    decode(helpstring, bl);
    decode(module, bl);
    decode(req_perms, bl);
    // 即使不再使用入口信息，也要消耗这段字符串。
    std::string availability;  // Removed field, for backward compat
    decode(availability, bl);
  }
  // 从节点只比较签名、模块和权限，帮助或标志不同不会单独触发转发。
  bool is_compat(const MonCommand* o) const {
    return cmdstring == o->cmdstring &&
	module == o->module && req_perms == o->req_perms;
  }

  // 同时检查隐藏和禁止转发，单独隐藏仍可走普通命令路径。
  bool is_tell() const {
    return has_flag(MonCommand::FLAG_TELL);
  }

  // 判断是否必须在接收请求的节点上处理。
  bool is_noforward() const {
    return has_flag(MonCommand::FLAG_NOFORWARD);
  }

  // 供分派端在执行前排除已废弃的命令。
  bool is_obsolete() const {
    return has_flag(MonCommand::FLAG_OBSOLETE);
  }

  // 把弃用状态交给调用方结合配置判断。
  bool is_deprecated() const {
    return has_flag(MonCommand::FLAG_DEPRECATED);
  }

  // 识别需要走管理器路径的描述。
  bool is_mgr() const {
    return has_flag(MonCommand::FLAG_MGR);
  }

  // 供命令列表消费者过滤隐藏条目。
  bool is_hidden() const {
    return has_flag(MonCommand::FLAG_HIDDEN);
  }

  // 数组格式把所有基础记录排在标志区之前，使旧解码器能读取前半段。
  static void encode_array(const MonCommand *cmds, int size, ceph::buffer::list &bl) {
    ENCODE_START(2, 1, bl);
    // 计数在线上只占十六位，调用者须确保原始循环次数可由它表示。
    uint16_t s = size;
    encode(s, bl);
    // 先连续写完全部基础记录，避免旧端把标志当作下一条签名。
    for (int i = 0; i < size; ++i) {
      cmds[i].encode_bare(bl);
    }
    // 第二遍按原下标写标志，位置是两段数据的对应依据。
    for (int i = 0; i < size; i++) {
      encode(cmds[i].flags, bl);
    }
    ENCODE_FINISH(bl);
  }
  // 按报文计数分配新数组，调用者接管返回的数组及元素数。
  static void decode_array(MonCommand **cmds, int *size,
                           ceph::buffer::list::const_iterator &bl) {
    DECODE_START(2, bl);
    uint16_t s = 0;
    decode(s, bl);
    // 先回填元素数，再为每条命令构造独立存储。
    *size = s;
    *cmds = new MonCommand[*size];
    // 读完全部基础字段后才到达可选的标志区。
    for (int i = 0; i < *size; ++i) {
      (*cmds)[i].decode_bare(bl);
    }
    // 第二版起每个下标各有一个标志掩码。
    if (struct_v >= 2) {
      for (int i = 0; i < *size; i++)
        decode((*cmds)[i].flags, bl);
    } else {
      // 第一版在基础记录后结束，补零而不消耗下一段报文。
      for (int i = 0; i < *size; i++)
        (*cmds)[i].flags = 0;
    }
    DECODE_FINISH(bl);
  }

  // this uses a u16 for the count, so we need a special encoder/decoder.
  // 选举胜方发布的向量沿用数组的两段布局和十六位计数。
  static void encode_vector(const std::vector<MonCommand>& cmds,
			    ceph::buffer::list &bl) {
    ENCODE_START(2, 1, bl);
    // 两遍循环都使用收窄后的数量，超出表示范围会截断命令表。
    uint16_t s = cmds.size();
    encode(s, bl);
    // 以本地命令顺序写出接收方查找前缀所需的记录。
    for (unsigned i = 0; i < s; ++i) {
      cmds[i].encode_bare(bl);
    }
    // 保持同一顺序附加各条命令的路由标志。
    for (unsigned i = 0; i < s; i++) {
      encode(cmds[i].flags, bl);
    }
    ENCODE_FINISH(bl);
  }
  // 从节点接受胜选声明后用此接口还原主节点命令表。
  static void decode_vector(std::vector<MonCommand> &cmds,
			    ceph::buffer::list::const_iterator &bl) {
    DECODE_START(2, bl);
    uint16_t s = 0;
    decode(s, bl);
    // 使目标向量长度与本次报文一致，移除旧表多出的条目。
    cmds.resize(s);
    // 先逐项还原签名和权限等基础信息。
    for (unsigned i = 0; i < s; ++i) {
      cmds[i].decode_bare(bl);
    }
    // 新版从尾段逐条取回标志，与前段按下标配对。
    if (struct_v >= 2) {
      for (unsigned i = 0; i < s; i++)
        decode(cmds[i].flags, bl);
    } else {
      // 复用向量时也要显式清零，避免旧表的限制泄漏到第一版记录。
      for (unsigned i = 0; i < s; i++)
        cmds[i].flags = 0;
    }
    DECODE_FINISH(bl);
  }

  // 检查单个权限字符是否出现，最终授权仍由会话能力决定。
  bool requires_perm(char p) const {
    return (req_perms.find(p) != std::string::npos);
  }
};
// 让通用编解码入口采用单条命令的版本布局。
WRITE_CLASS_ENCODER(MonCommand)
