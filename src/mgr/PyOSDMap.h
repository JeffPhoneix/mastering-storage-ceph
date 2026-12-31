// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <Python.h>

#include <string>

// 供内建扩展注册的完整地图基类，实例管理本地快照。
extern PyTypeObject BasePyOSDMapType;
// 增量基类承载均衡器准备的候选映射和权重。
extern PyTypeObject BasePyOSDMapIncrementalType;
// 拓扑基类共享地图中的 CRUSH 对象。
extern PyTypeObject BasePyCRUSHType;

// 将原生指针装入无析构回调的胶囊，交由指定 Python 类的构造函数解释。
PyObject *construct_with_capsule(
    const std::string &module,
    const std::string &clsname,
    void *wrapped);

