// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CONFIG_WATCHER_H
#define CEPH_LIBRBD_CONFIG_WATCHER_H

#include <set>
#include <string>

struct Context;

namespace librbd {

struct ImageCtx;

// 将进程级配置变更转交给仍使用这些默认值的镜像。
template <typename ImageCtxT>
class ConfigWatcher {
public:
  // 打开流程取得实例后还需调用 init 才开始接收变更。
  static ConfigWatcher* create(ImageCtxT& image_ctx) {
    return new ConfigWatcher(image_ctx);
  }

  // 借用镜像上下文，注册动作留给打开流程。
  ConfigWatcher(ImageCtxT& image_ctx);
  // 销毁前必须先解除已有的配置订阅。
  ~ConfigWatcher();

  // 禁止复制，避免两个实例共用同一观察者的回调目标。
  ConfigWatcher(const ConfigWatcher&) = delete;
  // 禁止赋值覆盖尚未注销的观察者指针。
  ConfigWatcher& operator=(const ConfigWatcher&) = delete;

  // 向镜像所属的全局配置代理订阅 RBD 选项。
  void init();
  // 同步移除观察者并释放本实例持有的对象。
  void shut_down();

private:
  // 适配配置框架要求的订阅列表和变更回调。
  struct Observer;

  // 从所属镜像读取覆盖项，并通过它的状态机通知更新。
  ImageCtxT& m_image_ctx;

  // 仅在注册期间持有观察者，空指针也表示已经关闭。
  Observer* m_observer = nullptr;

  // 按值接收键集合，允许只为当前镜像剔除覆盖项。
  void handle_global_config_change(std::set<std::string> changed);

};

} // namespace librbd

extern template class librbd::ConfigWatcher<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CONFIG_WATCHER_H
