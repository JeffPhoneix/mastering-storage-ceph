// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <map>
#include "include/buffer.h"
#include "include/encoding.h"

// 控制对象的一条通知可串接多个事件，分发端逐个读取类型再交出载荷游标。
enum class RGWRealmNotify {
  // 重载标记后没有参数，接收端从配置存储重读站点。
  Reload,
  // 此标记后紧跟完整的周期对象，供推送端确定版本和目标。
  ZonesNeedPeriod,
};
// 类型按原始值编解码，收发两端须保持枚举值一致。
WRITE_RAW_ENCODER(RGWRealmNotify);

/**
 * RGWRealmWatcher establishes a watch on the current RGWRealm's control object,
 * and forwards notifications to registered observers.
 */
// 基类保存分发表，具体后端负责建立监听和确认通知。
class RGWRealmWatcher {
 public:
  /**
   * Watcher is an interface that allows the RGWRealmWatcher to pass
   * notifications on to other interested objects.
   */
  // 订阅者借用同一条消息的迭代器，只消费自己类型对应的字节。
  class Watcher {
   public:
    // 允许派生订阅者在销毁时收回各自的后台任务。
    virtual ~Watcher() = default;

    // 调用时类型已解码，返回时游标应指向下一类型或消息末尾。
    virtual void handle_notify(RGWRealmNotify type,
                               bufferlist::const_iterator& p) = 0;
  };

  // 通过基类指针销毁时先由后端撤销监听。
  virtual ~RGWRealmWatcher();

  /// register a watcher for the given notification type
  // 同一类型只接受首次注册，调用方须让订阅者存活到分发结束。
  void add_watcher(RGWRealmNotify type, Watcher& watcher);

 protected:
  // 按事件类型借用订阅者引用，后端查不到类型时会停止解析本条消息。
  std::map<RGWRealmNotify, Watcher&> watchers;
};
