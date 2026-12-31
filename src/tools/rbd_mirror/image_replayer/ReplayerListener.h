// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_REPLAYER_LISTENER_H
#define RBD_MIRROR_IMAGE_REPLAYER_REPLAYER_LISTENER_H

namespace rbd {
namespace mirror {
namespace image_replayer {

// 将模式实现的状态变化通知给持有它的 ImageReplayer。
struct ReplayerListener {
  // 支持通过监听接口销毁具体监听对象。
  virtual ~ReplayerListener() {}

  // 通知本身不携带结果，上层再查询回放状态和重同步标志。
  virtual void handle_notification() = 0;
};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

#endif // RBD_MIRROR_IMAGE_REPLAYER_REPLAYER_LISTENER_H
