#pragma once

#include <Python.h>

// 供 ceph_module 注册备用模块基类，只暴露备用实例可调用的接口。
extern PyTypeObject BaseMgrStandbyModuleType;

