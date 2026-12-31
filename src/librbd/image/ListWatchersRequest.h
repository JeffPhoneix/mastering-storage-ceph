// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_LIST_WATCHERS_REQUEST_H
#define CEPH_LIBRBD_IMAGE_LIST_WATCHERS_REQUEST_H

#include "include/rados/rados_types.hpp"

#include <list>

class Context;

namespace librbd {

class ImageCtx;

namespace image {

// 过滤标志可组合使用，但排除和仅保留复制实例相互冲突。
enum {
  // 按本次打开的监听句柄排除自身。
  LIST_WATCHERS_FILTER_OUT_MY_INSTANCE = 1 << 0,
  // 排除地址也出现在复制配置对象上的监听者。
  LIST_WATCHERS_FILTER_OUT_MIRROR_INSTANCES = 1 << 1,
  // 仅保留与复制配置对象监听地址匹配的记录。
  LIST_WATCHERS_MIRROR_INSTANCES_ONLY = 1 << 3,
};

// 枚举镜像头的监听者，并按调用方要求筛选实例。
template<typename ImageCtxT = ImageCtx>
class ListWatchersRequest {
public:
  // 借用镜像和输出列表至回调完成，构造时不发请求。
  static ListWatchersRequest *create(ImageCtxT &image_ctx, int flags,
                                     std::list<obj_watch_t> *watchers,
                                     Context *on_finish) {
    return new ListWatchersRequest(image_ctx, flags, watchers, on_finish);
  }

  // 从镜像头开始查询，必要时再查复制配置对象。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * LIST_IMAGE_WATCHERS
   *    |
   *    v
   * LIST_MIRROR_WATCHERS (skip if not needed)
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 保存查询目标并断言复制实例过滤条件不冲突。
  ListWatchersRequest(ImageCtxT &image_ctx, int flags, std::list<obj_watch_t> *watchers,
                      Context *on_finish);

  // 提供元数据池、镜像头及本地监听句柄。
  ImageCtxT& m_image_ctx;
  // 选择是否排除自身及如何筛选复制实例。
  int m_flags;
  // 成功时替换调用者的列表，头查询失败时保持原内容。
  std::list<obj_watch_t> *m_watchers;
  // 在列表完成筛选后接收查询结果。
  Context *m_on_finish;

  // 借用镜像上下文的日志环境。
  CephContext *m_cct;
  // 保存单个列举子操作的状态，与整次读请求状态分开。
  int m_ret_val;
  // 两次串行读取共用的响应缓冲区。
  bufferlist m_out_bl;
  // 镜像头的原始记录，决定输出的候选集和顺序。
  std::list<obj_watch_t> m_object_watchers;
  // 复制配置对象的监听记录，仅用于地址匹配。
  std::list<obj_watch_t> m_mirror_watchers;

  // 异步取得镜像头上的候选记录。
  void list_image_watchers();
  // 合并请求与子操作错误，失败则终止。
  void handle_list_image_watchers(int r);

  // 有候选且需要识别复制实例时才补查。
  void list_mirror_watchers();
  // 辅助查询失败也使用已有记录继续筛选。
  void handle_list_mirror_watchers(int r);

  // 在共享锁范围内匹配自身句柄，解锁后通知并释放请求。
  void finish(int r);
};

} // namespace image
} // namespace librbd

extern template class librbd::image::ListWatchersRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_LIST_WATCHERS_REQUEST_H
