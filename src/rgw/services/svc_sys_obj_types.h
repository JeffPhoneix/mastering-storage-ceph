// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp


#pragma once


#include "driver/rados/rgw_service.h"


// 系统对象读操作通过这个基类传递后端专有的跨次读取状态。
struct RGWSI_SysObj_Obj_GetObjState {
};

// 池枚举上下文通过这个基类保存后端游标和过滤条件。
struct RGWSI_SysObj_Pool_ListInfo {
};
