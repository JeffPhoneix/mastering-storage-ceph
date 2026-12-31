// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

// 每个挂载点有一个适配器，把内核请求转交给外部持有的 Client。
class CephFuse {
public:
  // 借用客户端和后台启动通知描述符，描述符为零时跳过成功通知。
  CephFuse(Client *c, int fd);
  // 释放适配器私有状态，已启动的会话由调用者先显式收尾。
  ~CephFuse();
  // 解析本地挂载参数并向 Client 注册回调，返回零后才能继续启动。
  int init(int argc, const char *argv[]);
  // 在 Client 挂载成功后建立本地 FUSE 会话，非零表示启动失败。
  int start();
  // 这里只声明挂载接口，ceph-fuse 主流程实际调用 Client::mount。
  int mount();
  // 阻塞分派内核请求，退出时把会话循环的结果交给主流程。
  int loop();
  // 结束会话并回收请求线程使用的键，启动失败也可走此清理路径。
  void finalize();
  // 隔离各版 libfuse 的会话、挂载参数及快照编号状态。
  class Handle;
  // 取得本地挂载路径的副本，尚无路径时返回空串。
  std::string get_mount_point() const;
private:
  // 由构造函数分配并由析构函数删除，回调通过同一对象找回挂载状态。
  CephFuse::Handle *_handle;
};
