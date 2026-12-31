
#pragma once

#include "Python.h"

// 供 ceph_module 注册主用模块基类，Python 子类通过它访问活动管理器。
extern PyTypeObject BaseMgrModuleType;

