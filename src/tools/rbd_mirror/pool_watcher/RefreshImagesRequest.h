// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_POOL_WATCHER_REFRESH_IMAGES_REQUEST_H
#define CEPH_RBD_MIRROR_POOL_WATCHER_REFRESH_IMAGES_REQUEST_H

#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "tools/rbd_mirror/Types.h"
#include <string>

struct Context;

namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {
namespace pool_watcher {

// 为 PoolWatcher 异步枚举一个池命名空间的镜像登记项，每个请求只执行一轮。
template <typename ImageCtxT = librbd::ImageCtx>
class RefreshImagesRequest {
public:
  // 返回待发送的堆对象，发送后由请求在最终回调返回时自行销毁。
  static RefreshImagesRequest *create(librados::IoCtx &remote_io_ctx,
                                      ImageIds *image_ids, Context *on_finish) {
    return new RefreshImagesRequest(remote_io_ctx, image_ids, on_finish);
  }

  // 绑定调用方提供的读上下文、结果集和完成回调，构造时不发起读取。
  RefreshImagesRequest(librados::IoCtx &remote_io_ctx, ImageIds *image_ids,
                       Context *on_finish)
    : m_remote_io_ctx(remote_io_ctx), m_image_ids(image_ids),
      m_on_finish(on_finish) {
  }

  // 先清空输出再读首页，调用方应等成功通知后再使用整轮结果。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    |   /-------------\
   *    |   |             |
   *    v   v             | (more images)
   * MIRROR_IMAGE_LIST ---/
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用观察者的池和命名空间上下文，本地池和远端池各自用自己的上下文。
  librados::IoCtx &m_remote_io_ctx;
  // 各页串行写入观察者的暂存集合，刷新期间收到的增删通知另行缓存。
  ImageIds *m_image_ids;
  // 末页返回成功或中途出错时，借此回调把控制权交回观察者。
  Context *m_on_finish;

  // 保存一次异步读取的编码应答，直到该页回调完成解码。
  bufferlist m_out_bl;
  // 初始为空，满页后记录最后一个池内镜像 ID，续读时跳过该项。
  std::string m_start_after;

  // 按当前游标提交一页目录查询，保留已累计的条目。
  void mirror_image_list();
  // 检查异步读和解码结果，只有满页才继续读取。
  void handle_mirror_image_list(int r);

  // 传递最终状态并自销毁，调用后不得再访问请求成员。
  void finish(int r);

};

} // namespace pool_watcher
} // namespace mirror
} // namespace rbd

// 默认模板实例由实现文件提供，引用此头文件的编译单元无需重复实例化。
extern template class rbd::mirror::pool_watcher::RefreshImagesRequest<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_POOL_WATCHER_REFRESH_IMAGES_REQUEST_H
