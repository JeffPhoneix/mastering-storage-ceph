// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>

#include <Python.h>

#include "common/options.h"

// 在持有解释器锁时按选项类型转换文本，成功返回新引用，解析失败可返回空指针。
PyObject *get_python_typed_option_value(
  Option::type_t type,
  const std::string& value);
