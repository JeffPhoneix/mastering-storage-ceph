// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_GGATE_WATCHER_H
#define CEPH_RBD_GGATE_WATCHER_H

#include "include/rbd/librbd.hpp"

namespace rbd {
namespace ggate {

class Driver;

// 接收镜像更新通知，将容量变化同步给已映射的设备。
class Watcher : public librbd::UpdateWatchCtx
{
public:
  // 借用映射入口的对象，并以创建设备时的容量作为首次比较基准。
  Watcher(Driver *m_drv, librados::IoCtx &ioctx, librbd::Image &image,
          size_t size);

  // 通知本身不带新容量，需重新查询当前镜像视图。
  void handle_notify() override;

private:
  // 容量变化时修改此设备，失败路径也通过它销毁设备。
  Driver *m_drv;
  // 保留创建映射时的池上下文引用，当前通知处理未直接使用。
  librados::IoCtx &m_ioctx;
  // 查询容量和失效缓存都针对服务正在使用的同一个镜像。
  librbd::Image &m_image;
  // 上次记录的镜像字节数，不能用它判断设备修改是否成功。
  size_t m_size;
};


} // namespace ggate
} // namespace rbd

#endif // CEPH_RBD_GGATE_WATCHER_H

