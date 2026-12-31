// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "filepath.h"
#include "common/Formatter.h"
#include "common/strescape.h"

#include <ostream>

using namespace std::literals::string_view_literals;

/* Trim given path to final 10 components and return it by prefixing it with
 * "..."  to indicate that the path has been trimmed. */
// 按组件数生成独立的缩略字符串，保留原对象供后续路径遍历。
std::string filepath::get_trimmed_path() const
{
  // 先取得最新的组件序列，快照目录的空首项也占一个位置。
  _check_bits();
  auto const d = depth();
  // 恰好十项时保留原文，只有需要舍弃前缀时才加省略号。
  if (d > 10) {
    // 临时路径只拼接名称，无需携带原起点 inode。
    auto fp = filepath();
    // 把省略号当作首项，让重建逻辑补上它与后缀之间的分隔符。
    fp.push_dentry("..."sv);
    // 从倒数第十项开始按原顺序复制，避免截断某个名称的字节序列。
    for (auto i = d - 10; i < d; ++i) {
      fp.push_dentry((*this)[i]);
    }
    // 在临时路径销毁前复制视图指向的字节。
    return std::string(fp.get_path());
  } else {
    // 短路径也返回自有字符串，调用者无需维持原路径的生命周期。
    return std::string(get_path());
  }
}

// 组件被编辑后，按内部路径格式重新生成连续字节串。
void filepath::_rebuild_path() const
{
  // 舍弃旧串和终止符，弹空全部组件时也要清掉旧名称。
  _path.clear();
  auto it = _bits.begin();
  // 先单独检查首项，空序列没有快照目录标记。
  if (it != _bits.end()) {
    auto& b = *it;
    // 组件长度包含终止符，因此长度为一表示空名称。
    if (b.size() == 1) {
      /* Empty dentry for snappath */
      ceph_assert(b[0] == '\0');
      // 用一个前导斜杠表示进入快照目录，基准 inode 保持不变。
      _path.emplace_back('/');
      // 跳过已编码的空首项，后面的首个名称直接接在斜杠后。
      ++it;
    }
  }
  // 只统计已写入的普通名称，避免在快照标记后多加斜杠。
  unsigned components = 0;
  // 逐项拼接剩余名称，组件自身的存储保持不变。
  for (; it != _bits.end(); ++it) {
    // 仅在两个普通名称之间插入分隔符。
    if (components > 0) {
      _path.push_back('/');
    }
    auto& b = *it;
    // 中间空项无法与快照首项采用相同的编码。
    ceph_assert(b.size() > 1); /* empty only valid at start to indicate snappath */
    // 连同组件终止符一起复制后立即去掉它，保持路径内部连续。
    _path.insert(_path.end(), b.begin(), b.end());
    _path.pop_back(); /* drop bits NUL */
    ++components;
  }
  // 即使没有组件也要给调用 c_str 的代码留下一个终止符。
  _path.emplace_back('\0');
  // 完整字符串已可复用，后续读取无需再次拼接。
  _bits_dirty = false;
}

// 从有效的内部路径按需建立组件副本，供下标访问和逐项编辑。
void filepath::_parse_bits() const
{
  // 清空组件缓存，拆分本身不改变作为来源的路径串。
  _bits.clear();
  _bits_dirty = false;
  /* The code originally kept an empty dentry at the beginning of the
   * bits vector to indicate that this is a snap path. Maintain that behavior.
   */
  // 扫描范围排除末尾的存储用零字节，视图只在拆分期间借用原串。
  auto p = std::string_view(_path.data(), _path.size()-1); /* exclude NUL */
  auto it = p.begin();
  // 内部串的首斜杠代表快照目录，普通绝对路径的根已记录在 inode 中。
  if (!p.empty() && p[0] == '/') {
    /* snappath */
    // 给空首项单独分配组件并补终止符，使下标零返回空视图。
    auto& b = _bits.emplace_back();
    b.emplace_back('\0');
    // 从快照名称开始执行普通拆分。
    ++it;
  }
  // 每轮只搜索尚未消费的区间，找到下一个名称边界。
  while (it != p.end()) {
    auto remainder = std::string_view(it, p.end());
    auto nextslash = remainder.find('/');
    std::string_view component;
    // 没有分隔符时整段余串就是最后一项。
    if (nextslash == p.npos) {
      component = remainder;
      it = p.end();
    } else {
      // 取出斜杠前的名称并越过斜杠，空段也会推进游标。
      component = remainder.substr(0, nextslash);
      it += nextslash + 1;
    }
    // 忽略其余空段，避免把重复分隔符解释为新的快照目录。
    if (!component.empty()) {
      auto& b = _bits.emplace_back();
      // 把名称复制到组件自己的空间，后续重建原串不会破坏这些字节。
      b.assign(component.begin(), component.end());
      b.emplace_back('\0'); /* NUL terminate */
    }
  }
}

// 在当前构造位置追加一次省略号，供上层继续拼接保留下来的名称。
void filepath::set_trimmed() {
  // 同一对象已标记过缩短时跳过重复追加。
  if (trimmed)
    return;
  // indicates that the path has been shortened.
  // 保留现有组件，在末尾插入实际占位项。
  _check_bits();
  push_dentry("..."sv);
  // 记录已插入标记，读取字符串时无需再补前缀。
  trimmed = true;
}

// 将外部输入规范化为起点 inode 和相对路径，调用前组件缓存应为空。
void filepath::_set_path(std::string_view s, bool drop_trailing)
{
  // 先去掉默认终止符，所有输入统一在出口补回。
  _path.clear(); /* remove everything include NUL */
  // 空输入不改变调用方指定的起点。
  if (!s.empty()) {
    auto it = s.begin();
    // 前导斜杠把起点改为根，循环解引用前未检查是否已到视图末端。
    while (*it == '/') {
      _ino = 1; /* root */
      ++it;
    }
    // 用已处理的名称数决定是否需要补一个分隔符。
    unsigned components = 0;
    // 每轮从当前名称起扫描到下一个斜杠，保留显式的点和双点名称。
    while (it != s.end()) {
      auto remainder = std::string_view(it, s.end());
      auto pos = remainder.find('/');
      // 首项之前不补斜杠，以免内部路径被识别为快照路径。
      if (components > 0) {
        _path.emplace_back('/');
      }
      ++components;
      // 无后续分隔符时复制剩余字节并结束，本轮无需处理尾斜杠。
      if (pos == remainder.npos) {
        _path.insert(_path.end(), remainder.begin(), remainder.end());
        break;
      } else {
        // 只复制当前名称，把整串连续斜杠留给下面的循环跳过。
        _path.insert(_path.end(), remainder.begin(), remainder.begin()+pos);
        /* chomp duplicate '/' */
        it += pos;
        // 这里直接读取游标，尾斜杠可能让游标到达视图末端。
        while (*it == '/') {
          ++it;
        }
        /* Regarding drop_trailing: IEEE Std 1003.1-2024 §4.16:
         *
         *    When a process resolves a pathname of a directory entry that is
         *    to be created immediately after the pathname is resolved,
         *    pathname resolution terminates when all components of the path
         *    prefix of the last component have been resolved. It is then the
         *    responsibility of the process to create the final component.
         */
        // 默认将目录尾斜杠展开为点组件，创建目录时可丢弃尾斜杠以保留待建名称。
        if (it == s.end() && !drop_trailing) {
          /* a final '/' in a path is semantically significant, equivalent to ".../." , add it back: */
          _path.push_back('/');
          _path.push_back('.');
        }
      }
    }
  }
  // 补上本地字符串终止符，路径长度和线上编码均排除它。
  _path.emplace_back('\0'); /* NUL terminate */
}

// 截取前 s 项并保留原起点，取零项仍可表示基准 inode 本身。
filepath filepath::prefixpath(int s) const
{
  filepath t(_ino);
  // 以组件为单位截取，避免在名称内部切开路径。
  _check_bits();
  // 调用者须保证上界不超过深度，越界时下标访问会由 at 检出。
  for (int i=0; i<s; i++) {
    // 逐项复制到新对象，结果可独立于原路径修改。
    t.push_dentry((*this)[i]);
  }
  return t;
}

// 从下标 s 起提取剩余路径，让发现请求可从当前遍历位置继续。
filepath filepath::postfixpath(int s) const
{
  // 使用默认起点，后缀不再绑定原路径的基准 inode。
  filepath t;
  _check_bits();
  // 负下标按零处理，避免转为无符号数后跳过整个后缀。
  if (s < 0) s = 0;
  // 起点达到或超过深度时不复制任何项。
  for (unsigned i = static_cast<unsigned>(s); i < _bits.size(); i++) {
    t.push_dentry((*this)[i]);
  }
  return t;
}

// 删除末项以退回上一级，挂载时可据此逐级查询祖先。
void filepath::pop_dentry()
{
  // 首次编辑前先拆分字符串，避免丢失未修改的前缀。
  _check_bits();
  // 没有组件时保留起点和缓存状态。
  if (!_bits.empty()) {
    _bits.pop_back();
    // 即使删掉最后一项也要标记旧串失效，防止下次拆分恢复被删名称。
    _bits_dirty = true;
  }
}

// 追加一个未经路径拆分的名称，空名称仅能用于建立快照首项。
void filepath::push_dentry(std::string_view s)
{
  // 先把字符串已有的名称纳入序列，再判断能否追加空项。
  _check_bits();
  // 忽略非首位的空名称，重建时只允许首项为空。
  if (s.empty() && !_bits.empty()) {
    return;
  }
  // 新组件持有输入字节的副本，空首项也要存储一个终止符。
  auto& b = _bits.emplace_back();
  b.assign(s.begin(), s.end());
  b.emplace_back('\0');
  // 连续追加时只更新组件，推迟到读取整串时统一拼接。
  _bits_dirty = true;
}

// 从子目录向上回溯时把父级名称插到已有名称之前。
void filepath::push_front_dentry(std::string_view s)
{
  // 先恢复已有组件，确保能区分空路径与已有快照标记的路径。
  _check_bits();
  // 非空路径不再接受额外的空首项。
  if (s.empty() && !_bits.empty()) {
    return;
  }
  // 判断快照标记时可能先重建旧串，插入位置必须留在标记之后。
  auto insert_pos = is_last_snap() ? _bits.begin() + 1 : _bits.begin();
  // 插入可能移动原有组件，使用返回的迭代器填写新槽位。
  auto it = _bits.emplace(insert_pos);
  auto& b = *it;
  // 单独保存名称及其终止符，后续访问无需引用输入视图。
  b.assign(s.begin(), s.end());
  b.emplace_back('\0');
  // 头部已改变，下一次读取整串需要按新顺序拼接。
  _bits_dirty = true;
}

// 保留本对象的起点，把另一路径的组件依次接到末尾。
void filepath::append(const filepath& a)
{
  // 来源必须没有指定起点，否则拼接会丢失它的 inode 语义。
  ceph_assert(a.pure_relative());
  _check_bits();
  // 遍历期间来源迭代器须保持有效，不能边遍历边扩充同一个容器。
  for (auto&& component : a) {
    // 沿用单项追加规则，目标非空时会忽略来源的空首项。
    push_dentry(component);
  }
}

// 将路径作为请求字段追加到缓冲链，接收方按相同次序取出。
void filepath::encode(ceph::buffer::list& bl) const
{
  using ceph::encode;
  // 先写一个字节的格式版本，随后单独传输起点 inode。
  __u8 struct_v = 1;
  encode(struct_v, bl);
  encode(_ino, bl);
  // 先按需重建路径，再编码字节长度和正文，不传组件缓存或本地终止符。
  encode(get_path(), bl);
}

// 顺序消费缓冲链中的路径字段，保留发送方已经编码的快照语义。
void filepath::decode(ceph::buffer::list::const_iterator& blp)
{
  using ceph::decode;
  // 先丢弃旧组件和标记，读取失败时不会恢复旧对象。
  clear();
  __u8 struct_v;
  // 消费版本字节，当前实现没有按版本分支或拒绝未知值。
  decode(struct_v, blp);
  // 先恢复查找起点，路径正文中的斜杠不能覆盖它。
  decode(_ino, blp);
  std::string p;
  // 按长度读取字符串并推进迭代器，缓冲不足时异常向调用方传播。
  decode(p, blp);
  /* N.B. Do not use _set_path() for normalization. It may be a snappath
   * beginning with '/'.
   */
  // 原样复制到对象自有存储，首次访问组件时再解释快照首项。
  _path.assign(p.begin(), p.end());
  // 仅在本地补回终止符，下一字段仍从正文之后开始解码。
  _path.emplace_back('\0');
}

void filepath::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("base_ino", _ino);
  f->dump_string("relative_path", get_path());
}

std::list<filepath> filepath::generate_test_instances()
{
  std::list<filepath> o;
  o.emplace_back();
  o.push_back(filepath("/usr/bin", 0));
  o.push_back(filepath("/usr/sbin", 1));
  o.push_back(filepath("var/log", 1));
  o.push_back(filepath("foo/bar", 101));
  return o;
}

// 供元数据服务端识别不能当作普通目标名称的末尾点或双点。
bool filepath::is_last_dot_or_dotdot() const
{
  // 只有存在组件时才检查末项，路径中间的点不参与本次判断。
  if (depth() > 0) {
    auto&& dname = last_dentry();
    // 两种特殊名称都交给调用方按创建或删除语义选择错误码。
    if (dname == "." || dname == "..") {
      return true;
    }
  }

  // 无组件和普通末项均不触发这项限制。
  return false;
}

void filepath::print(std::ostream& out) const
{
  if (get_ino()) {
    out << '#' << get_ino();
  }
  auto&& path = get_path();
  if (!path.empty()) {
    out << '/';
    /* N.B.: when path is a snappath, it will have a leading '/' so that it
     * appears as #ino//snappath in logs.
     */
    out << binstrprint(path);
  }
}
