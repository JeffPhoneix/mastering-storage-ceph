// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_REPLAYER_H
#define RBD_MIRROR_IMAGE_REPLAYER_REPLAYER_H

#include <string>

struct Context;

namespace rbd {
namespace mirror {
namespace image_replayer {

// 统一日志与快照回放的生命周期和状态查询接口。
struct Replayer {
  // 允许经基类释放具体模式的资源。
  virtual ~Replayer() {}

  // 由具体实现销毁已结束使用的回放对象。
  virtual void destroy() = 0;

  // 异步初始化回放，启动结果交给完成回调。
  virtual void init(Context* on_finish) = 0;
  // 请求停止回放，等待回调后再释放关联资源。
  virtual void shut_down(Context* on_finish) = 0;

  // 请求模式实现刷新回放进度，完成时通知调用方。
  virtual void flush(Context* on_finish) = 0;

  // 返回真时描述可立即读取，返回假时上层等待回调再处理状态。
  virtual bool get_replay_status(std::string* description,
                                 Context* on_finish) = 0;

  // 供上层收到通知后判断回放是否仍在进行。
  virtual bool is_replaying() const = 0;
  // 指示上层是否应停止当前回放并安排重同步。
  virtual bool is_resync_requested() const = 0;

  // 提供回放结束时上层需要传播的结果码。
  virtual int get_error_code() const = 0;
  // 提供与回放结果配套的状态说明。
  virtual std::string get_error_description() const = 0;
};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

#endif // RBD_MIRROR_IMAGE_REPLAYER_REPLAYER_H
