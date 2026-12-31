// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <Python.h>

#include "PyUtil.h"

// 让模块选项和全局选项按同一规则从配置文本恢复 Python 值。
PyObject *get_python_typed_option_value(
  Option::type_t type,
  const std::string& value)
{
  // 类型由调用方提供，不从文本外观推断。
  switch (type) {
  // 整数和容量共用整数解析，基数零允许按前缀判断进制。
  case Option::TYPE_INT:
  case Option::TYPE_UINT:
  case Option::TYPE_SIZE:
    return PyLong_FromString((char *)value.c_str(), nullptr, 0);
  // 秒、毫秒和浮点数都转成浮点值，此处不换算时间单位。
  case Option::TYPE_SECS:
  case Option::TYPE_MILLISECS:
  case Option::TYPE_FLOAT:
    {
      // 先将文本包装成浮点解析接口所需的 Unicode 对象。
      PyObject *s = PyUnicode_FromString(value.c_str());
      PyObject *f = PyFloat_FromString(s);
      // 无论解析是否成功都归还临时字符串，原样返回解析结果。
      Py_DECREF(s);
      return f;
    }
  case Option::TYPE_BOOL:
    // 仅列出的五种拼写视为真，比较时区分大小写。
    if (value == "1" || value == "true" || value == "True" ||
	value == "on" || value == "yes") {
      // 布尔单例也要增加引用计数以满足新引用约定。
      Py_INCREF(Py_True);
      return Py_True;
    } else {
      // 未匹配的文本统一映射为假，不报告格式错误。
      Py_INCREF(Py_False);
      return Py_False;
    }
  // 地址、地址向量和标识符保留配置中的文本表示。
  case Option::TYPE_STR:
  case Option::TYPE_ADDR:
  case Option::TYPE_ADDRVEC:
  case Option::TYPE_UUID:
    break;
  }
  // 为字符串类选项返回独立的 Python 引用。
  return PyUnicode_FromString(value.c_str());
}
