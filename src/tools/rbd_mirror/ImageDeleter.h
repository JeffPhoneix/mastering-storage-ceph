// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_RBD_MIRROR_IMAGE_DELETER_H
#define CEPH_RBD_MIRROR_IMAGE_DELETER_H

#include "include/utime.h"
#include "common/AsyncOpTracker.h"
#include "common/ceph_mutex.h"
#include "common/Timer.h"
#include "tools/rbd_mirror/Types.h"
#include "tools/rbd_mirror/image_deleter/Types.h"
#include <atomic>
#include <deque>
#include <iosfwd>
#include <map>
#include <memory>
#include <vector>

class AdminSocketHook;
class Context;
namespace librbd {
struct ImageCtx;
namespace asio { struct ContextWQ; }
} // namespace librbd

namespace rbd {
namespace mirror {

template <typename> class ServiceDaemon;
template <typename> class Threads;
template <typename> class Throttler;

namespace image_deleter { template <typename> struct TrashWatcher; }

/**
 * Manage deletion of non-primary images.
 */
// 管理本地命名空间中镜像回收站条目的延期删除和失败重试。
template <typename ImageCtxT = librbd::ImageCtx>
class ImageDeleter {
public:
  // 创建删除器后还需初始化监听，才能接收待清理条目。
  static ImageDeleter* create(
      librados::IoCtx& local_io_ctx, Threads<librbd::ImageCtx>* threads,
      Throttler<librbd::ImageCtx>* image_deletion_throttler,
      ServiceDaemon<librbd::ImageCtx>* service_daemon) {
    return new ImageDeleter(local_io_ctx, threads, image_deletion_throttler,
                            service_daemon);
  }

  // 借用命名空间上下文、线程和并发限额，调用方须保持它们有效。
  ImageDeleter(librados::IoCtx& local_io_ctx,
               Threads<librbd::ImageCtx>* threads,
               Throttler<librbd::ImageCtx>* image_deletion_throttler,
               ServiceDaemon<librbd::ImageCtx>* service_daemon);

  // 队列和定时回调绑定当前对象，禁止复制或赋值。
  ImageDeleter(const ImageDeleter&) = delete;
  ImageDeleter& operator=(const ImageDeleter&) = delete;

  // 按全局标识将本地副本移入回收站，回调只报告移入阶段。
  static void trash_move(librados::IoCtx& local_io_ctx,
                         const std::string& global_image_id, bool resync,
                         librbd::asio::ContextWQ* work_queue,
                         Context* on_finish);

  // 完成通知交给回收站监听器，已有条目也从该入口发现。
  void init(Context* on_finish);
  // 停止监听并等待已跟踪操作退出，再取消队列中的剩余任务。
  void shut_down(Context* on_finish);

  void print_status(Formatter *f);

  // for testing purposes
  void wait_for_deletion(const std::string &image_id,
                         bool scheduled_only, Context* on_finish);

  std::vector<std::string> get_delete_queue_items();
  std::vector<std::pair<std::string, int> > get_failed_queue_items();

  inline void set_busy_timer_interval(double interval) {
    m_busy_interval = interval;
  }

private:
  // 使用实时时钟与回收站元数据中的绝对到期时间对齐。
  using clock_t = ceph::real_clock;
  // 将监听器筛出的镜像条目转交给当前删除器。
  struct TrashListener : public image_deleter::TrashListener {
    // 非拥有指针，监听器关闭前删除器必须存活。
    ImageDeleter *image_deleter;

    // 绑定本命名空间的队列接收者。
    TrashListener(ImageDeleter *image_deleter) : image_deleter(image_deleter) {
    }

    // 原样转交本地镜像编号与允许删除的最早时刻。
    void handle_trash_image(const std::string& image_id,
      const ceph::real_clock::time_point& deferment_end_time) override {
      image_deleter->handle_trash_image(image_id, deferment_end_time);
    }
  };

  // 同一条目在等待、执行和重试间沿用一份记录。
  struct DeleteInfo {
    // 回收站使用本地镜像编号，与移入时的全局标识不同。
    std::string image_id;

    // 删除请求回填重试类别，供完成路径选择等待时长。
    image_deleter::ErrorResult error_result = {};
    // 上一次入重试队列的错误码，首次延期时为零。
    int error_code = 0;
    // 首次为延期截止时刻，重试时改为当前时间加等待间隔。
    clock_t::time_point retry_time;
    // 只统计因失败再次排队的次数，首次延期不计入。
    int retries = 0;

    // 新条目先确定身份，到期时间由入队方填写。
    DeleteInfo(const std::string& image_id)
      : image_id(image_id) {
    }

    // 按本地编号查重，忽略重试次数和上次结果。
    inline bool operator==(const DeleteInfo& delete_info) const {
      return (image_id == delete_info.image_id);
    }

    friend std::ostream& operator<<(std::ostream& os, DeleteInfo& delete_info) {
      os << "[image_id=" << delete_info.image_id << "]";
    return os;
    }

    void print_status(Formatter *f,
                      bool print_failure_info=false);
  };
  // 队列与异步回调共享记录，保证请求回填的字段仍有效。
  typedef std::shared_ptr<DeleteInfo> DeleteInfoRef;
  // 从队首取任务，延期队列只检查连续到期的前缀。
  typedef std::deque<DeleteInfoRef> DeleteQueue;
  // 按本地编号保存单次结果通知。
  typedef std::map<std::string, Context*> OnDeleteContexts;

  // 限定回收站所在的本地池和命名空间。
  librados::IoCtx& m_local_io_ctx;
  // 提供定时器、对应的锁和异步工作队列。
  Threads<librbd::ImageCtx>* m_threads;
  // 按命名空间和镜像编号申请共享删除额度。
  Throttler<librbd::ImageCtx>* m_image_deletion_throttler;
  // 保存调用方传入的服务对象，本类删除调度未使用它。
  ServiceDaemon<librbd::ImageCtx>* m_service_daemon;

  // 初始化时创建，关闭回调返回后释放。
  image_deleter::TrashWatcher<ImageCtxT>* m_trash_watcher = nullptr;
  // 作为成员持有，供监听器在整个注册期间引用。
  TrashListener m_trash_listener;

  // 关闭监听后清零，阻止继续取任务和设置重试事件。
  std::atomic<unsigned> m_running { 1 };

  // 忙碌类失败默认等待一秒再试。
  double m_busy_interval = 1;

  // 跟踪定时器派发的工作及已发起的实际删除。
  AsyncOpTracker m_async_op_tracker;

  // 保护队列迁移和查重，涉及定时器时还要持有定时器锁。
  ceph::mutex m_lock;
  // 到期后等待提交给限流器的任务。
  DeleteQueue m_delete_queue;
  // 首次延期和失败重试共用此队列，按插入顺序等待。
  DeleteQueue m_retry_delete_queue;
  // 已获准发起且尚未处理完成回调的删除。
  DeleteQueue m_in_flight_delete_queue;

  // 通知后移除对应项，后续重试不会重复完成旧回调。
  OnDeleteContexts m_on_delete_contexts;

  AdminSocketHook *m_asok_hook = nullptr;

  // 非空表示队首已安排唤醒，定时器锁保护其撤销和触发。
  Context *m_timer_ctx = nullptr;

  // 此处仅声明，实际派发由 remove_images 完成。
  bool process_image_delete();

  // 通知本次终态并释放调用方手中的共享引用。
  void complete_active_delete(DeleteInfoRef* delete_info, int r);
  // 按秒计算下次尝试时刻并保留失败记录。
  void enqueue_failed_delete(DeleteInfoRef* delete_info, int error_code,
                             double retry_delay);

  // 持锁查找执行中、延期和就绪队列里的同一镜像。
  DeleteInfoRef find_delete_info(const std::string &image_id);

  // 将就绪任务逐个交给限流器。
  void remove_images();
  // 获得额度后才创建回收站删除请求。
  void remove_image(DeleteInfoRef delete_info);
  // 归还额度，再根据请求结果结束或重新排队。
  void handle_remove_image(DeleteInfoRef delete_info, int r);

  // 为延期队首安排唯一一次唤醒。
  void schedule_retry_timer();
  // 关闭期间撤销尚未触发的唤醒。
  void cancel_retry_timer();
  // 将到期任务移至就绪队列并异步派发。
  void handle_retry_timer();

  // 接收回收站通知，同一编号已在队列时忽略重复事件。
  void handle_trash_image(const std::string& image_id,
                          const clock_t::time_point& deferment_end_time);

  // 关闭事件来源后再释放监听器。
  void shut_down_trash_watcher(Context* on_finish);
  // 阻止继续调度并等待在途计数归零。
  void wait_for_ops(Context* on_finish);
  // 取消剩余任务后完成关闭通知。
  void cancel_all_deletions(Context* on_finish);

  // 有等待者时传递本次结果并移除登记。
  void notify_on_delete(const std::string& image_id, int r);

};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::ImageDeleter<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_IMAGE_DELETER_H
