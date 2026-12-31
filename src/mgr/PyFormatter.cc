// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat Inc
 *
 * Author: John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#include "PyFormatter.h"
#include <fstream>
#include "common/debug.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << __func__ << " "


#define LARGE_SIZE 1024


// 将新列表挂入当前容器，后续字段按追加顺序成为元素。
void PyFormatter::open_array_section(std::string_view name)
{
  PyObject *list = PyList_New(0);
  // 父容器接管列表引用后，游标只借用该列表。
  dump_pyobject(name, list);
  // 记住父层，便于关闭数组后继续写入同级字段。
  stack.push(cursor);
  cursor = list;
}

// 打开按名称写入字段的字典层。
void PyFormatter::open_object_section(std::string_view name)
{
  PyObject *dict = PyDict_New();
  // 先让父层持有字典，再把写入位置移到子层。
  dump_pyobject(name, dict);
  // 保留返回路径，成对的 close_section 会弹出它。
  stack.push(cursor);
  cursor = dict;
}

// 用 Python 的 None 占位，列表中的空项也保留位置。
void PyFormatter::dump_null(std::string_view name)
{
  // 此处直接传单例，公共写入路径仍会对传入对象减引用。
  dump_pyobject(name, Py_None);
}

// 通过 unsigned long 接口构造非负整数。
void PyFormatter::dump_unsigned(std::string_view name, uint64_t u)
{
  PyObject *p = PyLong_FromUnsignedLong(u);
  // 构造失败会触发断言，不能继续插入空指针。
  ceph_assert(p);
  dump_pyobject(name, p);
}

// 通过 long long 接口构造 Python 整数，保留负值。
void PyFormatter::dump_int(std::string_view name, int64_t u)
{
  PyObject *p = PyLong_FromLongLong(u);
  // 确认取得可移交给容器的新引用。
  ceph_assert(p);
  dump_pyobject(name, p);
}

// 将双精度值作为 Python 浮点对象交给当前容器。
void PyFormatter::dump_float(std::string_view name, double d)
{
  dump_pyobject(name, PyFloat_FromDouble(d));
}

// 按视图的字节长度解码字符串，允许内容中包含零字节。
void PyFormatter::dump_string(std::string_view name, std::string_view s)
{
  PyObject *p = PyUnicode_FromStringAndSize(s.data(), s.size());
  // 解码或分配失败时清除异常并略过该值，其余字段仍可继续写入。
  if (!p) {
    PyErr_Clear();
    return;
  }
  // 成功时交出新建字符串的引用。
  dump_pyobject(name, p);
}

// 布尔单例由解释器共享，写入前需补一份可移交的引用。
void PyFormatter::dump_bool(std::string_view name, bool b)
{
  // 根据真假选择单例，两个分支都由 dump_pyobject 消费新增引用。
  if (b) {
    Py_INCREF(Py_True);
    dump_pyobject(name, Py_True);
  } else {
    Py_INCREF(Py_False);
    dump_pyobject(name, Py_False);
  }
}

// 返回可继续填写的流，直到收集结果时才把文本写入对象树。
std::ostream& PyFormatter::dump_stream(std::string_view name)
{
  // Give the caller an ostream, construct a PyString,
  // and remember the association between the two.  On flush,
  // we'll read from the ostream into the PyString
  // 每个流单独保存创建时的容器和键，避免后续切换层级改变落点。
  auto ps = std::make_shared<PendingStream>();
  ps->cursor = cursor;
  ps->name = name;

  // 队列持有记录，使返回的流引用在集中写回前有效。
  pending_streams.push_back(ps);

  return ps->stream;
}

// 将可变参数格式化为单个字符串字段，忽略命名空间和引号标志。
void PyFormatter::dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap)
{
  char buf[LARGE_SIZE];
  // 固定缓冲区含结尾零字节，超过 1023 字节的正文会被截断。
  vsnprintf(buf, LARGE_SIZE, fmt, ap);

  dump_pyobject(name, PyUnicode_FromString(buf));
}

// 根据游标类型追加元素或设置字典字段，消费调用方传入的引用。
/**
 * Steals reference to `p`
 */
void PyFormatter::dump_pyobject(std::string_view name, PyObject *p)
{
  // 空指针代表构造失败，不能当作 Python 的 None 写入。
  if (!p) {
    ceph_abort_msg("PyFormatter::dump_pyobject received null PyObject");
  }
  // 列表忽略字段名，追加成功后列表自身持有元素引用。
  if (PyList_Check(cursor)) {
    PyList_Append(cursor, p);
    // 释放调用方移交的引用，避免与列表重复持有。
    Py_DECREF(p);
  } else if (PyDict_Check(cursor)) {
    // 字典键按视图长度解码，同名字段会被新值覆盖。
    PyObject *key = PyUnicode_DecodeUTF8(name.data(), name.size(), nullptr);
    PyDict_SetItem(cursor, key, p);
    // 字典设置接口不接管临时引用，键和值都要在此释放。
    Py_DECREF(key);
    Py_DECREF(p);
  } else {
    // 只有列表和字典能作为可写游标。
    ceph_abort();
  }
}

// 按申请顺序写回所有延迟字段，避免再次取结果时重复追加。
void PyFormatter::finish_pending_streams()
{
  // 每条记录都可能属于不同层级，逐条切换写入位置。
  for (const auto &i : pending_streams) {
    PyObject *tmp_cur = cursor;
    cursor = i->cursor;
    // 用最终流内容构造字符串，列表中的位置取决于写回时机。
    dump_pyobject(
        i->name.c_str(),
        PyUnicode_FromString(i->stream.str().c_str()));
    // 恢复进入本轮前的游标，不改变调用方的嵌套位置。
    cursor = tmp_cur;
  }

  // 清空记录后，先前借出的流引用不再可用。
  pending_streams.clear();
}
