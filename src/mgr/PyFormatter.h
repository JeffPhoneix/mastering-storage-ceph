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

#ifndef PY_FORMATTER_H_
#define PY_FORMATTER_H_

// Python.h comes first because otherwise it clobbers ceph's assert
#include <Python.h>

#include <stack>
#include <string>
#include <string_view>
#include <sstream>
#include <memory>
#include <list>

#include "common/JSONFormatter.h"
#include "include/ceph_assert.h"

// 将 Ceph 的分层输出直接构造成 Python 对象树，操作引用时须持有 GIL。
class PyFormatter : public ceph::Formatter
{
public:
  // 根引用由单个格式器管理，禁止浅拷贝导致重复释放。
  PyFormatter (const PyFormatter&) = delete;
  PyFormatter& operator= (const PyFormatter&) = delete;
  // array 决定根容器类型，pretty 不影响内存对象。
  PyFormatter(bool pretty = false, bool array = false)
  {
    // It is forbidden to instantiate me outside of the GIL,
    // because I construct python objects right away

    // Initialise cursor to an empty dict
    // 默认从字典根开始写入，数组根则按顺序追加值。
    if (!array) {
      root = cursor = PyDict_New();
    } else {
      root = cursor = PyList_New(0);
    }
  }

  // 格式器只释放自己持有的根引用，已交给调用方的引用仍有效。
  ~PyFormatter() override
  {
    // 游标借用树内对象，无需单独减引用。
    cursor = NULL;
    Py_DECREF(root);
    root = NULL;
  }

  // Obscure, don't care.
  // 带命名空间的数组没有对应实现，调用会终止进程。
  void open_array_section_in_ns(std::string_view name, const char *ns) override
  {ceph_abort();}
  // 对象层同样只支持无命名空间的入口。
  void open_object_section_in_ns(std::string_view name, const char *ns) override
  {ceph_abort();}

  // 重建空根前应先关闭子层并写完延迟字段，此处不清理栈和待写队列。
  void reset() override
  {
    // 依据重置时的实际类型判断，已转成元组的根不会被识别为列表。
    const bool array = PyList_Check(root);
    Py_DECREF(root);
    // 原根为列表时重建列表，其余情况以空字典重新开始。
    if (array) {
      root = cursor = PyList_New(0);
    } else {
      root = cursor = PyDict_New();
    }
  }

  // 对象树不记录传输状态，也无需文本头尾或换行控制。
  void set_status(int status, const char* status_name) override {}
  void output_header() override {};
  void output_footer() override {};
  void enable_line_break() override {};

  // 打开列表子层，父层为列表时忽略名称。
  void open_array_section(std::string_view name) override;
  // 打开字典子层，供后续按字段名写入。
  void open_object_section(std::string_view name) override;
  // 结束最近打开的子层，根容器不参与关闭。
  void close_section() override
  {
    // 根上没有可退回的父层，栈也必须有对应记录。
    ceph_assert(cursor != root);
    ceph_assert(!stack.empty());
    // 恢复父游标并消费这一次打开操作留下的栈项。
    cursor = stack.top();
    stack.pop();
  }
  // 布尔值保留 Python 布尔类型。
  void dump_bool(std::string_view name, bool b) override;
  // 空值以 None 表示，区别于省略字段。
  void dump_null(std::string_view name) override;
  // 无符号计数经 Python 无符号整数接口写入。
  void dump_unsigned(std::string_view name, uint64_t u) override;
  // 有符号字段允许使用负数表示特殊状态。
  void dump_int(std::string_view name, int64_t u) override;
  // 浮点字段以数值形式保留。
  void dump_float(std::string_view name, double d) override;
  // 字符串解码失败会跳过本次写入。
  void dump_string(std::string_view name, std::string_view s) override;
  // 返回的流仅在待写记录清空前有效。
  std::ostream& dump_stream(std::string_view name) override;
  // 格式化结果受实现中的固定字节缓冲区限制。
  void dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap) override;

  // 结果只能通过 get 提取，向输出流刷新会终止进程。
  void flush(std::ostream& os) override
  {
      // This class is not a serializer: this doesn't make sense
      ceph_abort();
  }

  // 对象树没有可直接查询的序列化长度。
  int get_len() const override
  {
      // This class is not a serializer: this doesn't make sense
      ceph_abort();
      return 0;
  }

  // 原始字节无法直接拼入结构化容器，调用此入口会中止。
  void write_raw_data(const char *data) override
  {
      // This class is not a serializer: this doesn't make sense
      ceph_abort();
  }

  // 交付当前根对象的新引用，多次获取共享同一棵树。
  virtual PyObject *get()
  {
    // 先补齐流字段，使调用方拿到已经写回的结果。
    finish_pending_streams();

    // 调用方持有独立引用，允许格式器随后析构。
    Py_INCREF(root);
    return root;
  }

  // 将尚未转换的流按创建顺序写入各自的父容器。
  void finish_pending_streams();

  // 传入的对象必须非空，调用后由此接口释放传入引用。
  void dump_pyobject(std::string_view name, PyObject *p);

protected:
  // 持有整棵树的根，初始为字典或列表。
  PyObject *root;
  // 借用当前写入层，由根或父容器维持其生存期。
  PyObject *cursor;
  // 栈顶是上一层的借用指针，每次关闭只退一层。
  std::stack<PyObject *> stack;
private:
  // 记录延迟字段，使流内容与最初的写入位置保持关联。
  class PendingStream {
    public:
    // 借用创建流时的容器，写回前必须保持该容器存活。
    PyObject *cursor;
    // 复制字段名，避免依赖调用方字符串视图的寿命。
    std::string name;
    // 暂存调用方分多次写入的文本。
    std::stringstream stream;
  };

  // 持有未写回的记录，清空后不能再用此前返回的流。
  std::list<std::shared_ptr<PendingStream> > pending_streams;

};

// 为缓存结果递归转换部分容器，字典仍可修改。
class PyFormatterRO : public PyFormatter {
public:
  // 沿用基类的根容器选择和持锁要求。
  using PyFormatter::PyFormatter;
  // 首次取值时才转换已构造的树，后续调用复用转换结果。
  PyObject* get() override {
    // 在列表转成元组前补齐所有延迟写入。
    finish_pending_streams();
    // 同一轮构造仅尝试转换一次，即使某个分支回退到原对象。
    if (!is_converted_to_readonly) {
      convert_to_readonly();
    }
    // 为每个调用方单独增加根引用。
    Py_INCREF(root);
    return root;
  }

  // 重建根后允许下一次 get 重新转换。
  void reset() override {
    PyFormatter::reset();
    is_converted_to_readonly = false;
  }
private:
  // 记录本轮是否已执行转换，不能据此判断所有节点均不可变。
  bool is_converted_to_readonly = false;

  /// Convert entire data structure to read-only once
  // 递归处理根并同步更新游标，供后续读取。
  void convert_to_readonly() {
    PyObject* readonly_root = make_immutable(root);

    // 仅在得到不同对象时释放旧根并接管转换结果。
    if (readonly_root != root) {
      Py_DECREF(root);
      root = readonly_root;
      cursor = root;
    }
    // 即使返回原对象也结束本轮转换。
    is_converted_to_readonly = true;
  }

  /// Recursively convert object to immutable equivalent
  // 按容器种类递归转换，返回供上层接管的引用。
  PyObject* make_immutable(PyObject* obj) {
    // 列表按原顺序转换为元组。
    if (PyList_Check(obj)) {
      return convert_list_to_tuple(obj);
    }
    // 字典只递归处理值，键沿用原对象。
    if (PyDict_Check(obj)) {
      return convert_dict_to_proxy(obj);
    }
    // 集合用冻结集合替代，成员直接沿用。
    if (PySet_Check(obj)) {
      return convert_set_to_frozenset(obj);
    }
    // 元组本身不可改，但内部仍可能含有列表。
    if (PyTuple_Check(obj)) {
      return convert_tuple_contents(obj);
    }
    // Already immutable
    // 其他类型直接共享原对象，补足返回引用。
    Py_INCREF(obj);
    return obj;
  }

  // 以等长元组承接列表中逐个转换的元素。
  PyObject* convert_list_to_tuple(PyObject* list) {
    Py_ssize_t size = PyList_Size(list);
    PyObject* tuple = PyTuple_New(size);

    // 按索引借用原元素，保持列表的次序和重复项。
    for (Py_ssize_t i = 0; i < size; i++) {
      PyObject* item = PyList_GetItem(list, i);
      PyObject* immutable_item = make_immutable(item);
      // 子项失败时释放已填部分，改为返回原列表的新引用。
      if (!immutable_item) {
        Py_DECREF(tuple);
        Py_INCREF(list);
        return list;
      }
      // 新元组接管转换所得引用，无需再减引用。
      PyTuple_SET_ITEM(tuple, i, immutable_item);
    }
    return tuple;
  }

  // 实际构造的是普通新字典，未创建限制赋值的映射代理。
  PyObject* convert_dict_to_proxy(PyObject* dict) {
    PyObject* immutable_dict = PyDict_New();
    PyObject* key, *value;
    Py_ssize_t pos = 0;

    // 用位置变量遍历原字典，每轮只转换当前键对应的值。
    while (PyDict_Next(dict, &pos, &key, &value)) {
      PyObject* immutable_value = make_immutable(value);
      // 无法生成新值时丢弃半成品，保留原字典。
      if (!immutable_value) {
        Py_DECREF(immutable_dict);
        Py_INCREF(dict);
        return dict;
      }
      // 插入失败时字典未接管临时值，需要分别释放值和新字典。
      if (PyDict_SetItem(immutable_dict, key, immutable_value) < 0) {
        Py_DECREF(immutable_value);
        Py_DECREF(immutable_dict);
        Py_INCREF(dict);
        return dict;
      }
      // 插入成功后字典已另持引用，释放本轮临时引用。
      Py_DECREF(immutable_value);
    }
    return immutable_dict;
  }

  // 尝试从既有成员构造冻结集合。
  PyObject* convert_set_to_frozenset(PyObject* set) {
    PyObject* frozenset = PyFrozenSet_New(set);
    // 创建成功则把新对象直接交给父层。
    if (frozenset) {
      return frozenset;
    }

    // Fallback
    // 失败时仍让父层取得原集合的一份引用。
    Py_INCREF(set);
    return set;
  }

  // 重建元组以替换其中需要递归转换的嵌套容器。
  PyObject* convert_tuple_contents(PyObject* tuple) {
    Py_ssize_t size = PyTuple_Size(tuple);
    PyObject* new_tuple = PyTuple_New(size);
    // 分配失败时保留原元组，避免继续填充空指针。
    if (!new_tuple) {
      Py_INCREF(tuple);
      return tuple;
    }

    // 从原元组借用每个元素并按相同下标生成新值。
    for (Py_ssize_t i = 0; i < size; i++) {
      PyObject* item = PyTuple_GetItem(tuple, i);
      PyObject* immutable_item = make_immutable(item);

      // 中途失败则连同已填元素释放新元组，退回原对象。
      if (!immutable_item) {
        Py_DECREF(new_tuple);
        Py_INCREF(tuple);
        return tuple;
      }
      // 元组槽位接管本轮生成的引用。
      PyTuple_SET_ITEM(new_tuple, i, immutable_item);
    }
    return new_tuple;
  }
};

#endif

