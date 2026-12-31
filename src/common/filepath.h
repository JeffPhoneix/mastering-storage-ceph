// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Copyright (C) 2025 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#ifndef CEPH_FILEPATH_H
#define CEPH_FILEPATH_H

#include "include/buffer.h"
#include "include/encoding.h"
#include "include/fs_types.h" // for inodeno_t

#include "boost/container/small_vector.hpp"

#include <limits>

#include <concepts>
#include <cstddef>
#include <iosfwd>
#include <list>
#include <string_view>
#include <vector>

namespace ceph { class Formatter; }

// 把底层组件迭代器适配成双向只读遍历，按值交出借用名称字节的视图。
template<typename It>
class path_component_iterator {
public:
  // 步长类型沿用底层容器，位置差可以为负。
  using difference_type   = typename std::iterator_traits<It>::difference_type;
  // 对外支持前后移动，不提供随机跳转运算。
  using iterator_category = std::bidirectional_iterator_tag;
  // 每次读取只构造视图，不复制名称内容。
  using value_type        = std::string_view;
  // 解引用没有可长期取址的视图对象，箭头访问另用代理。
  using pointer           = void;
  // 按值返回视图，修改组件存储后应重新获取。
  using reference         = std::string_view;

  // 默认构造只提供空的迭代器对象，使用前需绑定有效位置。
  path_component_iterator() = default;
  // 封装组件位置，路径对象仍持有底层存储。
  explicit path_component_iterator(It it) : _iter(it) {}

  // 让箭头表达式中的临时视图存活到整个表达式结束。
  struct pointer_proxy {
    // 代理保存视图本身，名称字节仍属于组件。
    std::string_view sv;
    // 返回代理内成员的地址，调用者不能在代理销毁后留用该地址。
    const std::string_view* operator->() const { return &sv; }
  };

  // 从当前位置读取名称，空首项得到长度为零的视图。
  reference operator*() const {
    const auto& component = *_iter;
    // 每个组件都包含一个额外终止符，计算视图长度时扣除它。
    return std::string_view(component.data(), component.size()-1); /* exclude NUL */
  }

  // 通过解引用构造代理，使箭头和星号看到相同的名称范围。
  pointer_proxy operator->() const {
    return pointer_proxy{**this};
  }

  // 前置递增后返回当前位置，供连续向后遍历。
  path_component_iterator& operator++() {
    ++_iter;
    return *this;
  }
  // 后置递增保留移动前的位置供本次表达式使用。
  path_component_iterator operator++(int) {
    path_component_iterator tmp = *this;
    ++(*this);
    return tmp;
  }

  // 前置递减移向前一项，反向迭代器依赖这一操作。
  path_component_iterator& operator--() {
    --_iter;
    return *this;
  }
  // 后置递减返回旧位置，自身退到上一项。
  path_component_iterator operator--(int) {
    path_component_iterator tmp = *this;
    --(*this);
    return tmp;
  }

  // 比较同一路径中的位置，重名组件仍可处于不同位置。
  bool operator==(const path_component_iterator& other) const {
    return _iter == other._iter;
  };
  // 用底层位置判断是否尚未到达遍历边界。
  bool operator!=(const path_component_iterator& other) const {
    return _iter != other._iter;
  };

private:
  // 保存组件容器的迭代器，容器搬移元素时可能失效。
  It _iter;
};


/* An file path abstraction useful for building file paths piecemeal, iterating
 * components, canonicalizing user provided paths, and on-the-wire transmission
 * of file paths.
 *
 * This class has two primary data values: _ino (the inode number for which the
 * path is relative to) and _path (the relative path to the inode number).
 *
 * A filepath can be built using constructors with a std::string_view path.
 * This path is always considered "user provided" and never treated as a CephFS
 * "snap path". User provided paths are canonicalized (remove duplicate '/').
 *
 * A CephFS snappath is indicated by _path beginning with a **single** '/'.
 * When printed in logs, it will appear like #ino//... with two slashes. A
 * non-snappath will appear as #ino/... (no double-slash). To create a
 * snappath, you must use the "bits" API by building the path in pieces
 * beginning with an empty dentry:
 *
 *     filepath fp;
 *     fp.push_dentry("");
 */

// 路径由基准 inode 和名称序列共同定位，常量访问也可能改写缓存，共享时需由外部协调。
class filepath {
public:
  // 只控制外部字符串的解析方式，选项本身不随路径编码。
  struct FilePath_ExtraArgs {
    // 默认把名称后的尾斜杠展开成点组件，创建目录时可选择丢弃。
    bool drop_trailing = false;
  };
  // 为常见深度提供内联空间，超过十项仍可继续增长。
  static constexpr unsigned DENTRY_RESERVED = 10; /* for performance */

  /* small vector to avoid allocations in general */
  // 每个名称独立存放字节和末尾零，内联容量包含终止符所占空间。
  using component_t = boost::container::small_vector<char, NAME_MAX>;
  /* paths up to DENTRY_RESERVED will not require additional heap allocations */
  // 组件按遍历顺序排列，快照目录的空首项也占一个槽位。
  using path_t = boost::container::small_vector<component_t, DENTRY_RESERVED>;
  // 正向遍历以只读视图暴露名称，隐藏内部字符容器。
  using const_iterator = path_component_iterator< path_t::const_iterator >;
  // 反向遍历从末项开始，适合由叶子回看父级。
  using const_reverse_iterator = std::reverse_iterator<const_iterator>;

  static std::list<filepath> generate_test_instances();

  // 默认对象没有指定起点，路径串只含终止符。
  filepath() = default;
  // 拒绝用空指针字面量构造需要读取字符的路径。
  filepath(std::nullptr_t) = delete;
  // 仅指定起点时，路径直接指向该 inode。
  filepath(inodeno_t i) : _ino(i) {}
  // 以零结尾的外部路径按默认尾斜杠规则解析。
  filepath(const char* p) { _set_path(p); }

  // 允许整型 inode 编号直接作为起点，包括表示纯相对路径的零。
  template <std::integral T>
  filepath(T i) : _ino(static_cast<inodeno_t>(i)) {}

  // 相对输入沿用给定起点，绝对输入会将它改为根。
  filepath(std::string_view p, inodeno_t i) : _ino(i) { _set_path(p); }
  // 从视图复制并规范化用户路径，结果不借用输入缓冲区。
  filepath(std::string_view s) { _set_path(s); }
  // 无显式起点时由输入决定是否从根开始。
  filepath(std::string_view s, const FilePath_ExtraArgs& args) { _set_path(s, args.drop_trailing); }
  // 同时指定相对查找起点和尾斜杠策略。
  filepath(std::string_view s, inodeno_t i, const FilePath_ExtraArgs& args) : _ino(i) { _set_path(s, args.drop_trailing); }

  // 复制两份表示及有效性标记，副本可独立编辑。
  filepath(const filepath& o) = default;
  // 移动时连同缓存状态一起接管，避免把旧路径串误当成最新结果。
  filepath(filepath&& o) {
    if (this != &o) {
      // 保留查找起点并转移字符串与组件各自的存储。
      _ino = o._ino;
      _path = std::move(o._path);
      _bits = std::move(o._bits);
      // 接收方须沿用源对象的重建需求和省略号标记。
      _bits_dirty = o._bits_dirty;
      trimmed = o.trimmed;
      // 将源对象恢复为可重新使用的空相对路径。
      o.clear();
    }
  }
  // 移动赋值会替换目标原有路径，之前借出的视图不可继续依赖。
  filepath& operator=(filepath&& o) {
    // 自移动时跳过转移和清空，避免抹掉自身内容。
    if (this != &o) {
      // 字符串可能尚未反映组件编辑，两者必须和有效性标记一起转移。
      _ino = o._ino;
      _path = std::move(o._path);
      _bits = std::move(o._bits);
      _bits_dirty = o._bits_dirty;
      trimmed = o.trimmed;
      // 只清空已转交数据的源对象。
      o.clear();
    }
    return *this;
  }
  // 复制赋值保留源对象，目标得到独立组件序列。
  filepath& operator=(const filepath& o) = default;
  // 字符串指针赋值沿用视图赋值的起点重置规则。
  filepath& operator=(const char* path) {
    return operator=(std::string_view(path));
  }
  // 赋值会先清空旧存储，输入视图须在清空后仍可读。
  filepath& operator=(std::string_view path) {
    clear();
    // 用默认选项解释新输入，旧对象的基准 inode 不再生效。
    _set_path(path);
    return *this;
  }

  // 重置两份表示后先设基准，允许输入中的根斜杠覆盖它。
  void set_path(std::string_view s, inodeno_t b) {
    clear();
    _ino = b;
    _set_path(s);
  }
  // 未提供基准时从纯相对状态开始解析。
  void set_path(std::string_view s) {
    clear();
    _ino = 0;
    _set_path(s);
  }

  // 在当前路径末尾添加一次省略号组件，重复调用不会再次添加。
  void set_trimmed();

  // 读取查找起点无需触发组件拆分或字符串重建。
  inodeno_t get_ino() const {
    return _ino;
  }
  // 借用内部相对路径，修改或销毁对象后应重新取得视图。
  std::string_view get_path() const {
    // 返回视图之前先把尚未拼接的组件编辑反映到字符串中。
    _check_path();
    return std::string_view(_path.data(), _path.size()-1); /* exclude NUL */
  }
  // 返回自有字符串，超过十项时用省略号和最后十项构成结果。
  std::string get_trimmed_path() const;
  // 返回含终止符的内部缓冲区地址，调用者无需释放。
  const char* c_str() const {
    // 先完成可能移动字符存储的重建，再取得地址。
    _check_path();
    return _path.data();
  }

  // 与 size 一样按路径字节计数，不包含起点编号。
  std::size_t length() const {
    return size();
  }
  // 返回内部路径的字节数，快照首斜杠计入长度。
  std::size_t size() const {
    // 组件编辑后旧串长度可能已经过时。
    _check_path();
    return _path.size() - 1; /* exclude NUL */
  }
  // 按组件计数，快照目录标记也计入深度。
  unsigned depth() const {
    // 仅持有字符串时先拆分，避免把尚未解析误判为零项。
    _check_bits();
    return _bits.size();
  }
  // 同时检查名称和基准，只有无起点且无路径正文才算空。
  bool empty() const {
    _check_path();
    // 根路径虽没有名称，仍由编号一定位。
    return _path.size() <= 1 && _ino == 0;
  }

  // 编号一表示从根开始，内部路径串无需保留用户的根斜杠。
  bool absolute() const { return _ino == 1; }
  // 编号零表示没有绑定 inode，可作为拼接来源。
  bool pure_relative() const { return _ino == 0; }
  // 正编号均有明确起点，因此绝对路径也满足此判断。
  bool ino_relative() const { return _ino > 0; }

  // 按从零开始的组件序号借用名称，返回值不含终止符。
  std::string_view operator[](int i) const {
    _check_bits();
    // 用带边界检查的访问区分非法序号与合法空首项。
    auto const& b = _bits.at(i);
    return std::string_view(b.data(), b.size()-1); /* exclude NUL */
  }

  // 从首项开始遍历，快照路径首先交出空视图。
  auto begin() const {
    _check_bits();
    return const_iterator(_bits.cbegin());
  }
  // 返回与当前组件序列对应的尾后位置，不能解引用。
  auto end() const {
    _check_bits();
    return const_iterator(_bits.cend());
  }

  // 用尾后位置构造反向起点，首次解引用取得末项。
  auto rbegin() const {
    _check_bits();
    return const_reverse_iterator(end());
  }
  // 反向遍历越过首项时抵达此边界。
  auto rend() const {
    _check_bits();
    return const_reverse_iterator(begin());
  }

  // 借用末项名称，调用者可用深度区分无组件和空组件。
  std::string_view last_dentry() const {
    _check_bits();
    // 没有组件时直接返回空视图，避免访问不存在的尾项。
    if (_bits.empty()) {
      return std::string_view("");
    } else {
      // 末项可能是仅含终止符的快照目录标记。
      auto& last = _bits.back();
      return std::string_view(last.data(), last.size()-1); /* exclude NUL */
    }
  }

  // 保留基准和前 s 项，正数上界不得超过当前深度。
  filepath prefixpath(int s) const;
  // 从下标 s 开始复制为纯相对路径，负值按零处理。
  filepath postfixpath(int s) const;

  // 恢复默认状态，同时使原路径上的组件迭代器失效。
  void clear() {
    // 移除基准并给空字符串保留唯一的终止符。
    _ino = 0;
    _path = {'\0'};
    // 丢弃全部名称，两种表示此时都对应空路径。
    _bits.clear();
    _bits_dirty = false;
    // 下次构造缩略路径时可以重新添加省略号。
    trimmed = false;
  }

  // 删除最后一个组件，空序列保持原样。
  void pop_dentry();
  // 追加单个名称，空序列允许用空名称标记快照目录。
  void push_dentry(std::string_view s);
  // 将名称插在普通组件之前，已有的快照标记保持在首位。
  void push_front_dentry(std::string_view s);
  // 按组件追加另一个纯相对路径，保留接收方的基准。
  void append(const filepath& a);

  // encoding
  // 依次写出版本、起点和带长度的路径正文。
  void encode(ceph::buffer::list& bl) const;
  // 从当前位置解码并推进迭代器，保留内部路径的前导斜杠。
  void decode(ceph::buffer::list::const_iterator& blp);
  void dump(ceph::Formatter *f) const;
  void print(std::ostream&) const;

  // 只检查最后一个组件是否为点或双点。
  bool is_last_dot_or_dotdot() const;

  // walk into snapdir?
  // 检查整条内部路径是否从快照目录开始，后面还可带有普通名称。
  bool is_last_snap() const {
    // 先同步刚插入或移除的空首项，再判断首字节。
    _check_path();
    return _path.size() > 1 && _path[0] == '/';
  }

private:
  /* 0 is relative (default).
   * 1 is relative to root.
   * Everything else is relative to that inode number.
   */
  // 起点独立于路径字节保存，零、一和其余编号分别表示未指定、根和指定 inode。
  inodeno_t _ino = 0;

  /* The canonicalized path. If it is derived from a path beginning with "/",
   * the _ino will also be changed to 1 (root).
   *
   * This path is **always** relative or a snappath (beginning with a single '/').
   */
  // 自有连续字节串包含末尾零，组件被编辑后可能暂时保留旧内容。
  mutable boost::container::small_vector<char, PATH_MAX> _path = {'\0'};     // relative path.

  /** bits - path segments
   * this is ['a', 'b', 'c'] for both the aboslute and relative case.
   *
   * _bits is authoritative for `filepath` as soon as you start manipulating it.
   */
  // 为真表示以组件为准，即使组件已被弹空也不能再用旧串解析。
  mutable bool _bits_dirty = false;
  // 按需生成的名称副本，避免重建字符串时组件跟着失效。
  mutable path_t _bits;

  // tells get_path() whether it should prefix path with "..." to indicate that
  // it was shortened.
  // 只记录 set_trimmed 是否追加过省略号，get_path 本身不添加前缀。
  bool trimmed = false;

  // 用当前组件覆盖旧串并清除重建标记。
  void _rebuild_path() const;
  // 把内部串拆成带终止符的名称，识别快照空首项。
  void _parse_bits() const;

  /*
   * Two cases:
   *
   * + Relative path: do not touch _ino.
   * + A path beginning with 1 or more '/': _ino is changed to 1 (root) and
   *   path is changed to relative path.
   *
   * N.B.: to generate a snappath, you must do it via the bits API (push/pop
   * dentry). This method takes external path strings from user APIs.
   */
  // 解析用户输入前必须已清空旧组件，解码内部路径时不能走此入口。
  void _set_path(std::string_view s, bool drop_trailing=false);

  // 所有整串读取共用此检查，连续多次组件修改只需一次重建。
  void _check_path() const {
    // 只有组件比字符串新时才覆盖字符串。
    if (_bits_dirty) {
      _rebuild_path();
    }
  }
  // 组件为空可能表示尚未拆分，也可能表示刚删除了最后一项。
  void _check_bits() const {
    // 仅当字符串仍有效且有正文时才从它填充空缓存。
    if (_bits.empty() && !_bits_dirty && _path.size() > 1 /* excl. NUL */) {
      _parse_bits();
    }
  }

};

// 让通用编解码入口转调路径自身的序列化方法。
WRITE_CLASS_ENCODER(filepath)

#endif
