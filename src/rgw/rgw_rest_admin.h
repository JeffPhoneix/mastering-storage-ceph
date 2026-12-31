// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw/rgw_rest.h"

// 管理入口未命中子资源时继承的处理器工厂返回空指针，不会再回退到根节点的 S3 接口。
class RGWRESTMgr_Admin : public RGWRESTMgr {
public:
  // 启用管理接口后由网关登记内置子路径和驱动提供的扩展路径。
  RGWRESTMgr_Admin() {}
  // 子管理器交给基类析构函数沿注册表释放。
  ~RGWRESTMgr_Admin() override {}
};
