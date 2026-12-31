// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp


#include "svc_user.h"

// 将网关上下文交给服务基类，构造用户服务时还没有选定请求用户。
RGWSI_User::RGWSI_User(CephContext *cct): RGWServiceInstance(cct) {
}

// 销毁服务实例只结束本地生命周期，持久化用户由显式删除接口清理。
RGWSI_User::~RGWSI_User() {
}
