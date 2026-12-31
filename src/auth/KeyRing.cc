// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <errno.h>
#include <map>
#include <memory>
#include <sstream>
#include <algorithm>
#include <boost/algorithm/string/replace.hpp>
#include "auth/KeyRing.h"
#include "include/stringify.h"
#include "common/ceph_context.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/Formatter.h"

#define dout_subsys ceph_subsys_auth

#undef dout_prefix
#define dout_prefix *_dout << "auth: "

using std::map;
using std::ostream;
using std::ostringstream;
using std::string;

using ceph::bufferlist;
using ceph::Formatter;

// AuthRegistry 用加载结果筛选 CephX，MonClient 初始化时还会把凭据加载到自己的密钥环。
int KeyRing::from_ceph_context(CephContext *cct, std::ostream* os)
{
  const auto& conf = cct->_conf;

  // 显式密钥优先级最高，一旦选中，无论成败都不再尝试文件。
  if (!conf->key.empty()) {
    EntityAuth ea;
    try {
      // 先在局部记录里解码，避免出错时覆盖同名实体。
      ea.key.decode_base64(conf->key);
      // 单个密钥没有实体段名，归到配置指定的身份下。
      add(conf->name, ea);
      return 0;
    }
    catch (ceph::buffer::error& e) {
      // 将密钥格式异常转换为配置参数错误。
      *os << "failed to decode key from 'key' config";
      return -EINVAL;
    }
  }

  // 没有内联密钥时，优先读取只含单个密钥的文件。
  if (!conf->keyfile.empty()) {
    bufferlist bl;
    string err;
    // 读入整个文件，由 err 接收文件系统错误说明。
    int r = bl.read_file(conf->keyfile.c_str(), &err);
    // 保留读取错误码，调用方可据此区分文件访问失败和内容无效。
    if (r < 0) {
      *os << "unable to read keyfile '" << conf->keyfile << "': " << err;
      return r;
    } else {
      // 按实际字节数取出内容，不经过多实体配置解析器。
      string k(bl.c_str(), bl.length());
      EntityAuth ea;
      try {
        // 文件内容与内联 key 使用相同的 Base64 表示。
        ea.key.decode_base64(k);
        // 解码成功后才替换本地身份的整条记录。
        add(conf->name, ea);
        return 0;
      }
      catch (ceph::buffer::error& e) {
        // 已指定的单密钥文件内容无效时直接报错，不继续搜索 keyring。
        *os << "failed to decode key from 'keyfile' config: '" << conf->keyfile << "'";
        return -EINVAL;
      }
    }
  }

  // 两种单密钥来源均未配置时，才从分段文件加载多个实体。
  if (!conf->keyring.empty()) {
    string filename;
    // 依次尝试候选路径，返回第一个能以只读方式打开的文件名。
    int ret = ceph_resolve_file_search(conf->keyring, filename);
    // 搜索成功只确定路径，实际读取和解析仍可能失败。
    if (!ret) {
      // 只加载选中的文件，解析失败也不会改试后续路径。
      ret = load(cct, filename);
      // 给底层错误补上已选定的路径，保留 load 的返回码。
      if (ret < 0) {
        *os << "failed to load 'keyring' config file '" << filename << "': " << cpp_strerror(ret);
      }
      // 成功只说明文件已解析，使用凭据时还要按实体名查询。
      return ret;
    } else {
      // 流中保留搜索失败的具体原因，对外统一报告未找到密钥环。
      *os << "unable to find a keyring via 'keyring' config " << conf->keyring << ": " << cpp_strerror(ret);
      return -ENOENT;
    }
  }

  /* Note: this can happen during startup when configs are still being set */
  // 三个来源均未指定，留给上层决定可用的认证方式。
  *os << "unable to find suitable key from configs 'keyring', 'keyfile', or 'key'";
  return -ENOENT;
}

// 将实体段中的单个配置项写入密钥环，权限项还要更新本段的累积表。
int KeyRing::set_modifier(std::string_view type,
			  std::string_view val,
			  EntityName& name,
			  map<string, bufferlist>& caps)
{
  // 两类密钥共用解码步骤，由成员函数指针决定写入哪个字段。
  auto set_key_from_val = [&](void (KeyRing::*set)(EntityName&, CryptoKey&)) {
    CryptoKey key;
    try {
      // 只解码当前值视图覆盖的文本。
      key.decode_base64(string{val});
    } catch (const ceph::buffer::error& err) {
      // 让外层解码器补充出错的实体和字段，此时尚未调用写入函数。
      return -EINVAL;
    }
    // 仅替换目标字段，保留此前从同一段读出的其他内容。
    (this->*set)(name, key);
    return 0;
  };

  // 当前密钥可由认证处理器按实体名直接取出。
  if (type == "key") {
    return set_key_from_val(&KeyRing::set_key);
  } else if (type == "pending key") {
    // 待启用密钥单独存放，解析该项不会切换当前密钥。
    return set_key_from_val(&KeyRing::set_pending_key);
  } else if (type.starts_with("caps ")) {
    // 跳过含空格的五字节前缀，例如从 caps osd 取出 osd 作为权限表的键。
    std::string_view caps_entity = type.substr(5);
    // 缺少服务名时无法确定权限归属。
    if (caps_entity.empty())
      return -EINVAL;
    bufferlist bl;
    // 以 Ceph 字符串格式保存权限文本，具体权限规则由服务端解释。
    encode(string{val}, bl);
    // 同名服务以后写入的值为准，其他服务保留在本段累积表中。
    caps[string{caps_entity}] = bl;
    // set_caps 整表替换，因此每次都要传入本段迄今的全部权限。
    set_caps(name, caps);
  } else if (type == "auid") {
    // just ignore it so we can still decode "old" keyrings that have an auid
  } else
    // 除兼容的旧字段外，未知配置项会使整个解码过程报错。
    return -EINVAL;

  return 0;
}

// 将密钥环导出为与配置文件相同的分段文本。
void KeyRing::encode_plaintext(bufferlist& bl)
{
  std::ostringstream os;
  // 先在局部流中生成所有实体段，复用权限串的转义规则。
  print(os);
  string str = os.str();
  // 直接追加文本，不附加长度或记录边界。
  bl.append(str);
}

// 为 AuthMonitor 的结构化应答导出实体、密钥和按服务分组的权限。
void KeyRing::encode_formatted(string label, Formatter *f, bufferlist& bl)
{
  // 外层数组名由调用方指定，空密钥环也保留数组结构。
  f->open_array_section(label.c_str());
  // 每个实体独占一个对象，避免不同实体的同名权限互相覆盖。
  for (const auto &[ename, eauth] : keys) {
    f->open_object_section("auth_entities");
    f->dump_string("entity", ename.to_str().c_str());
    // 当前密钥始终输出，待启用密钥仅在有值时附加。
    f->dump_string("key", stringify(eauth.key));
    if (!eauth.pending_key.empty()) {
      f->dump_string("pending_key", stringify(eauth.pending_key));
    }
    f->open_object_section("caps");
    // 各服务的权限分别编码，每次从对应缓冲区起点读取。
    for (auto& [sys, capsbl] : eauth.caps) {
      auto dataiter = capsbl.cbegin();
      string caps;
      // 还原权限文本后交给格式化器按服务名输出。
      ceph::decode(caps, dataiter);
      f->dump_string(sys.c_str(), caps);
    }
    f->close_section();	/* caps */
    f->close_section();	/* auth_entities */
  }
  f->close_section();	/* auth_dump */
  // 数组闭合后才把完整结果写入应答缓冲区。
  f->flush(bl);
}

// 先解析整份配置，再逐段就地更新实体，后续字段出错不会回滚先前的写入。
void KeyRing::decode(bufferlist::const_iterator& bli)
{
  int ret;
  bufferlist bl;
  // 复制当前位置到末尾的所有字节，解析失败时输入迭代器也已到末尾。
  bli.copy_all(bl);
  ConfFile cf;

  // 配置语法错误在遍历实体前抛出，此时密钥表尚未改动。
  if (cf.parse_bufferlist(&bl, nullptr) != 0) {
    throw ceph::buffer::malformed_input("cannot parse buffer");
  }

  // 每个非全局段的段名都必须能标识一个实体。
  for (auto& [name, section] : cf) {
    // 全局配置不属于任何实体，不参与密钥和权限写入。
    if (name == "global")
      continue;

    EntityName ename;
    // 每段重新累积权限，防止把上一实体的服务权限带入本段。
    map<string, bufferlist> caps;
    // 段名无法转换时终止解析，异常中带回原始名称。
    if (!ename.from_str(name)) {
      ostringstream oss;
      oss << "bad entity name in keyring: " << name;
      throw ceph::buffer::malformed_input(oss.str().c_str());
    }

    // 逐项写入，只有实际设置字段时才可能创建实体记录。
    for (auto& [k, val] : section) {
      // 空字段名不交给配置项分派逻辑。
      if (k.empty())
        continue;
      string key;
      // 将 pending_key、caps_osd 等名称还原成分派时使用的空格形式。
      std::replace_copy(k.begin(), k.end(), back_inserter(key), '_', ' ');
      // 传入本段共享的权限表，密钥则直接写到 ename 对应的记录。
      ret = set_modifier(key, val, ename, caps);
      // 统一将字段错误转换为带段名和配置项上下文的输入异常。
      if (ret < 0) {
	ostringstream oss;
	oss << "error setting modifier for [" << name << "] type=" << key
	    << " val=" << val;
	throw ceph::buffer::malformed_input(oss.str().c_str());
      }
    }
  }
}

// 从已确定的路径读取明文密钥环，将文件和解析错误交给调用方区分。
int KeyRing::load(CephContext *cct, const std::string &filename)
{
  // 空路径属于参数错误，无需尝试打开文件。
  if (filename.empty())
    return -EINVAL;

  bufferlist bl;
  std::string err;
  // 完整读入后才开始解析，读取失败不会写入任何实体。
  int ret = bl.read_file(filename.c_str(), &err);
  // 文件读取失败时透传原始负错误码。
  if (ret < 0) {
    lderr(cct) << "error reading file: " << filename << ": " << err << dendl;
    return ret;
  }

  try {
    auto iter = bl.cbegin();
    // 从文件首字节开始解析所有实体段。
    decode(iter);
  }
  catch (const ceph::buffer::error& err) {
    // 文件内容错误统一映射为 EIO，此处不清除已经解析的字段。
    lderr(cct) << "error parsing file " << filename << ": " << err.what() << dendl;
    return -EIO;
  }

  ldout(cct, 2) << "KeyRing::load: loaded key file " << filename << dendl;
  return 0;
}

// 按密钥环文本语法写出实体段，供后续作为配置文件读取。
void KeyRing::print(ostream& out)
{
  // 每段先写实体名和当前密钥，再按需写入待启用密钥。
  for (auto& [ename, eauth] : keys) {
    out << "[" << ename << "]" << std::endl;
    out << "\tkey = " << eauth.key << std::endl;
    if (!eauth.pending_key.empty()) {
      out << "\tpending key = " << eauth.pending_key << std::endl;
    }

    // 每个服务生成独立的 caps 配置项。
    for (auto& [sys, capbl] : eauth.caps) {
      auto dataiter = capbl.cbegin();
      string caps;
      // 解出原始权限字符串，避免把二进制长度前缀写入文本。
      ceph::decode(caps, dataiter);
      // 转义值内部的双引号，避免提前结束外层引号。
      boost::replace_all(caps, "\"", "\\\"");
      out << "\tcaps " << sys << " = \"" << caps << '"' << std::endl;
    }
  }
}

// 逐实体复制来源密钥环，目标表独有的实体继续保留。
void KeyRing::import(CephContext *cct, KeyRing& other)
{
  for (map<EntityName, EntityAuth>::iterator p = other.keys.begin();
       p != other.keys.end();
       ++p) {
    ldout(cct, 10) << " importing " << p->first << dendl;
    ldout(cct, 30) << "    " << p->second << dendl;
    // 同名记录整体覆盖，不把两份权限逐服务合并。
    keys[p->first] = p->second;
  }
}


