// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_DELETER_TYPES_H
#define CEPH_RBD_MIRROR_IMAGE_DELETER_TYPES_H

#include "include/Context.h"
#include "librbd/journal/Policy.h"
#include <string>

struct utime_t;

namespace rbd {
namespace mirror {
namespace image_deleter {

// 删除器仅在请求返回负值时读取此分类，决定如何处置该任务。
enum ErrorResult {
  // 把错误作为最终结果通知等待者，不再重新入队。
  ERROR_RESULT_COMPLETE,
  // 按配置的普通失败重试间隔重新调度。
  ERROR_RESULT_RETRY,
  // 按忙间隔重新排队，默认等待一秒，并非在当前回调内循环。
  ERROR_RESULT_RETRY_IMMEDIATELY
};

// 接收扫描或新增通知发现的镜像回收站条目。
struct TrashListener {
  // 具体监听者由删除器提供，观察者仅持有其引用。
  TrashListener() {
  }
  // 监听者身份与回调目标绑定，禁止复制构造。
  TrashListener(const TrashListener&) = delete;
  // 禁止通过赋值替换已绑定的监听者。
  TrashListener& operator=(const TrashListener&) = delete;

  // 允许通过接口指针析构具体监听者。
  virtual ~TrashListener() {
  }

  // 交付本地标识和允许删除的绝对时间，同一条目可能被重复发现。
  virtual void handle_trash_image(const std::string& image_id,
    const ceph::real_clock::time_point& deferment_end_time) = 0;

};

// 移入与清快照共用的日志策略，避免清理时参与正常日志复制。
struct JournalPolicy : public librbd::journal::Policy {
  // 禁止为本次清理操作追加日志事件。
  bool append_disabled() const override {
    return true;
  }
  // 打开清理用镜像时跳过日志子系统。
  bool journal_disabled() const override {
    return true;
  }

  // 取锁时无需生成新日志标签，直接成功完成传入的回调。
  void allocate_tag_on_lock(Context *on_finish) override {
    on_finish->complete(0);
  }
};

} // namespace image_deleter
} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_IMAGE_DELETER_TYPES_H
