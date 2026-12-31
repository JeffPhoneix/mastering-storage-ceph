// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/debug.h"
#include "common/errno.h"
#include "Driver.h"
#include "Watcher.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "rbd::ggate::Watcher: " << this \
                           << " " << __func__ << ": "

namespace rbd {
namespace ggate {

// 以创建映射时查询的容量初始化观察者，后续仅响应容量差异。
Watcher::Watcher(Driver *drv, librados::IoCtx &ioctx, librbd::Image &image,
                 size_t size)
  : m_drv(drv), m_ioctx(ioctx), m_image(image), m_size(size) {
}

// 在更新回调中重新读取镜像大小，按需改容并失效缓存。
void Watcher::handle_notify() {
  dout(20) << dendl;

  librbd::image_info_t info;

  // 查询失败时本次通知不做修改，保留原比较基准。
  if (m_image.stat(info, sizeof(info)) == 0) {
    // 与创建设备时一样，直接使用镜像的字节数。
    size_t new_size = info.size;

    // 非容量更新跳过设备修改和缓存失效，扩容与缩容走同一路径。
    if (new_size != m_size) {
      // 先将新容量交给内核，再处理镜像缓存。
      int r = m_drv->resize(new_size);
      // 设备未能跟随镜像改容时请求销毁映射。
      if (r < 0) {
        derr << "resize failed: " << cpp_strerror(r) << dendl;
        // 销毁后没有提前返回，仍会执行下方的缓存失效。
        m_drv->shut_down();
      }
      // 让 librbd 失效镜像缓存，避免后续继续使用旧容量下的缓存内容。
      r = m_image.invalidate_cache();
      // 失效失败也会销毁设备，若改容同样失败则会再次使用已释放的句柄。
      if (r < 0) {
        derr << "invalidate rbd cache failed: " << cpp_strerror(r) << dendl;
        m_drv->shut_down();
      }
      // 即使上述步骤失败也记录此次查到的容量。
      m_size = new_size;
    }
  }
}

} // namespace ggate
} // namespace rbd
