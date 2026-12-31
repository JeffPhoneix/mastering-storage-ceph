// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_LIBRBDADMINSOCKETHOOK_H
#define CEPH_LIBRBD_LIBRBDADMINSOCKETHOOK_H

#include <map>

#include "common/admin_socket.h"

namespace librbd {

  struct ImageCtx;
  class LibrbdAdminSocketCommand;

  // 将打开镜像的缓存刷新和失效入口绑定到该镜像实例。
  class LibrbdAdminSocketHook : public AdminSocketHook {
  public:
    // 注册两个缓存入口，仅保存成功登记的命令。
    LibrbdAdminSocketHook(ImageCtx *ictx);
    // 撤销入口后释放命令，结束对镜像的借用。
    ~LibrbdAdminSocketHook() override;

    // 按已登记的命令名调用相应缓存操作并返回执行结果。
    int call(std::string_view command, const cmdmap_t& cmdmap,
	     const bufferlist&,
	     Formatter *f,
	     std::ostream& errss,
	     bufferlist& out) override;

  private:
    // 允许直接用字符串视图查找持有完整名称的键。
    typedef std::map<std::string,LibrbdAdminSocketCommand*,
		     std::less<>> Commands;

    // 借用镜像所属集群的命令注册接口。
    AdminSocket *admin_socket;
    // 持有已注册的缓存命令对象，析构时逐个释放。
    Commands commands;
  };
}

#endif
