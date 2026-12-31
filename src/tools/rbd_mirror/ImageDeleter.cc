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

#include "include/rados/librados.hpp"
#include "common/Formatter.h"
#include "common/admin_socket.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "global/global_context.h"
#include "librbd/internal.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/asio/ContextWQ.h"
#include "cls/rbd/cls_rbd_client.h"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/Utils.h"
#include "ImageDeleter.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/Throttler.h"
#include "tools/rbd_mirror/image_deleter/TrashMoveRequest.h"
#include "tools/rbd_mirror/image_deleter/TrashRemoveRequest.h"
#include "tools/rbd_mirror/image_deleter/TrashWatcher.h"
#include <map>
#include <sstream>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror

using std::string;
using std::stringstream;
using std::vector;
using std::pair;
using std::make_pair;

using librados::IoCtx;
using namespace librbd;

namespace rbd {
namespace mirror {

using librbd::util::create_async_context_callback;

namespace {

class ImageDeleterAdminSocketCommand {
public:
  virtual ~ImageDeleterAdminSocketCommand() {}
  virtual int call(Formatter *f) = 0;
};

template <typename I>
class StatusCommand : public ImageDeleterAdminSocketCommand {
public:
  explicit StatusCommand(ImageDeleter<I> *image_del) : image_del(image_del) {}

  int call(Formatter *f) override {
    image_del->print_status(f);
    return 0;
  }

private:
  ImageDeleter<I> *image_del;
};

} // anonymous namespace

template <typename I>
class ImageDeleterAdminSocketHook : public AdminSocketHook {
public:
  ImageDeleterAdminSocketHook(CephContext *cct, const std::string& pool_name,
                              ImageDeleter<I> *image_del) :
    admin_socket(cct->get_admin_socket()) {

    std::string command;
    int r;

    command = "rbd mirror deletion status " + pool_name;
    r = admin_socket->register_command(command, this,
				       "get status for image deleter");
    if (r == 0) {
      commands[command] = new StatusCommand<I>(image_del);
    }

  }

  ~ImageDeleterAdminSocketHook() override {
    (void)admin_socket->unregister_commands(this);
    for (Commands::const_iterator i = commands.begin(); i != commands.end();
	 ++i) {
      delete i->second;
    }
  }

  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    Commands::const_iterator i = commands.find(command);
    ceph_assert(i != commands.end());
    return i->second->call(f);
  }

private:
  typedef std::map<std::string, ImageDeleterAdminSocketCommand*,
		   std::less<>> Commands;
  AdminSocket *admin_socket;
  Commands commands;
};

// 将本地回收站事件绑定到本对象的队列，跨命名空间共享限流器。
template <typename I>
ImageDeleter<I>::ImageDeleter(
    librados::IoCtx& local_io_ctx, Threads<librbd::ImageCtx>* threads,
    Throttler<librbd::ImageCtx>* image_deletion_throttler,
    ServiceDaemon<librbd::ImageCtx>* service_daemon)
  : m_local_io_ctx(local_io_ctx), m_threads(threads),
    m_image_deletion_throttler(image_deletion_throttler),
    m_service_daemon(service_daemon), m_trash_listener(this),
    m_lock(ceph::make_mutex(
      librbd::util::unique_lock_name("rbd::mirror::ImageDeleter::m_lock",
				     this))) {
}

#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::ImageDeleter: " << " " \
                           << __func__ << ": "

// 移入回收站与到期清除分开，回放器只等待前者。
template <typename I>
void ImageDeleter<I>::trash_move(librados::IoCtx& local_io_ctx,
                                 const std::string& global_image_id,
                                 bool resync,
                                 librbd::asio::ContextWQ* work_queue,
                                 Context* on_finish) {
  dout(10) << "global_image_id=" << global_image_id << ", "
           << "resync=" << resync << dendl;

  // 重同步允许移入孤立副本，底层请求仍拒绝移入本地主镜像。
  auto req = rbd::mirror::image_deleter::TrashMoveRequest<>::create(
    local_io_ctx, global_image_id, resync, work_queue, on_finish);
  // 请求负责按全局标识查找本地镜像并回传移入结果。
  req->send();
}

#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::ImageDeleter: " << this << " " \
                           << __func__ << ": "

// 从监听器的初始扫描和后续通知接收镜像回收站条目。
template <typename I>
void ImageDeleter<I>::init(Context* on_finish) {
  dout(10) << dendl;

  m_asok_hook = new ImageDeleterAdminSocketHook<I>(
    g_ceph_context, m_local_io_ctx.get_pool_name(), this);

  // 使用本地池上下文，监听器只转发来源为镜像的条目。
  m_trash_watcher = image_deleter::TrashWatcher<I>::create(m_local_io_ctx,
                                                           m_threads,
                                                           m_trash_listener);
  // 初始化结果直接交给上层，无需等到所有延期条目删除。
  m_trash_watcher->init(on_finish);
}

// 分阶段停止限流排队、监听和已启动的删除。
template <typename I>
void ImageDeleter<I>::shut_down(Context* on_finish) {
  dout(10) << dendl;

  delete m_asok_hook;
  m_asok_hook = nullptr;

  // 按命名空间清理限流记录，以过期错误唤醒排队者，已发出的删除仍需等待。
  m_image_deletion_throttler->drain(m_local_io_ctx.get_namespace(),
                                    -ESTALE);

  // 先关闭新条目的来源，再处理已进入队列的任务。
  shut_down_trash_watcher(on_finish);
}

// 等监听器停止回调后才能销毁它。
template <typename I>
void ImageDeleter<I>::shut_down_trash_watcher(Context* on_finish) {
  dout(10) << dendl;
  ceph_assert(m_trash_watcher);
  // 这里不传播监听器的关闭结果，继续排空本地工作。
  auto ctx = new LambdaContext([this, on_finish](int r) {
      delete m_trash_watcher;
      m_trash_watcher = nullptr;

      // 监听器已释放，转入定时器和请求收尾。
      wait_for_ops(on_finish);
    });
  // 由监听器异步完成停止，调用栈返回时它可能仍在使用。
  m_trash_watcher->shut_down(ctx);
}

// 在等待计数前阻止定时器继续派发删除工作。
template <typename I>
void ImageDeleter<I>::wait_for_ops(Context* on_finish) {
  {
    // 同时锁住定时事件和队列，避免回调在关闭标志切换时搬运条目。
    std::scoped_lock locker{m_threads->timer_lock, m_lock};
    m_running = false;
    // 撤销未触发的事件，已派发到工作队列的任务另由计数跟踪。
    cancel_retry_timer();
  }

  auto ctx = new LambdaContext([this, on_finish](int) {
      // 跟踪的工作全部返回后才能清空未执行队列。
      cancel_all_deletions(on_finish);
    });
  // 锁外登记等待，允许删除完成路径重新取得队列锁。
  m_async_op_tracker.wait_for_ops(ctx);
}

// 已启动的删除收尾后，取消尚未发出的任务。
template <typename I>
void ImageDeleter<I>::cancel_all_deletions(Context* on_finish) {
  // 再次排空关闭监听期间进入限流器的同命名空间请求。
  m_image_deletion_throttler->drain(m_local_io_ctx.get_namespace(),
                                    -ECANCELED);
  {
    // 持锁检查在途队列并逐项取出待通知的镜像。
    std::lock_guard locker{m_lock};
    // wake up any external state machines waiting on deletions
    ceph_assert(m_in_flight_delete_queue.empty());
    // 就绪与延期任务都没有后续执行机会，统一报告取消。
    for (auto& queue : {&m_delete_queue, &m_retry_delete_queue}) {
      for (auto& info : *queue) {
        notify_on_delete(info->image_id, -ECANCELED);
      }
      // 释放队列持有的记录引用。
      queue->clear();
    }
  }
  // 解锁后通知调用方可以结束删除器的生命周期。
  on_finish->complete(0);
}

template <typename I>
void ImageDeleter<I>::wait_for_deletion(const std::string& image_id,
                                        bool scheduled_only,
                                        Context* on_finish) {
  dout(5) << "image_id=" << image_id << dendl;

  on_finish = new LambdaContext([this, on_finish](int r) {
      m_threads->work_queue->queue(on_finish, r);
    });

  std::lock_guard locker{m_lock};
  auto del_info = find_delete_info(image_id);
  if (!del_info && scheduled_only) {
    // image not scheduled for deletion
    on_finish->complete(0);
    return;
  }

  notify_on_delete(image_id, -ESTALE);
  m_on_delete_contexts[image_id] = on_finish;
}

// 终态不再排队，结果传递后释放当前引用。
template <typename I>
void ImageDeleter<I>::complete_active_delete(DeleteInfoRef* delete_info,
                                             int r) {
  dout(20) << "info=" << *delete_info << ", r=" << r << dendl;
  // 在队列锁内查找并消费对应镜像的等待回调。
  std::lock_guard locker{m_lock};
  notify_on_delete((*delete_info)->image_id, r);
  delete_info->reset();
}

// 可重试错误先通知本次结果，再按指定秒数延期。
template <typename I>
void ImageDeleter<I>::enqueue_failed_delete(DeleteInfoRef* delete_info,
                                            int error_code,
                                            double retry_delay) {
  dout(20) << "info=" << *delete_info << ", r=" << error_code << dendl;
  // 被集群封禁时走终态分支，不安排当前连接重试。
  if (error_code == -EBLOCKLISTED) {
    std::lock_guard locker{m_lock};
    derr << "blocklisted while deleting local image" << dendl;
    // 此处仍持有队列锁，被调用函数入口也会申请同一把锁。
    complete_active_delete(delete_info, error_code);
    return;
  }

  // 将追加延期任务和检查定时事件放在同一临界区。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};
  auto& delete_info_ref = *delete_info;
  // 本次失败就会唤醒等待者，后续重试独立进行。
  notify_on_delete(delete_info_ref->image_id, error_code);
  // 保存最近错误并累计重新排队次数。
  delete_info_ref->error_code = error_code;
  ++delete_info_ref->retries;
  // 将相对秒数转换成实时时钟的绝对唤醒时间。
  delete_info_ref->retry_time = (clock_t::now() +
				 ceph::make_timespan(retry_delay));
  // 追加到队尾，不按截止时间重新排序。
  m_retry_delete_queue.push_back(delete_info_ref);

  // 若已有事件则沿用，避免为每个条目单独设定时器。
  schedule_retry_timer();
}

// 查重只覆盖三个本地队列，等待限流许可的记录已离开就绪队列。
template <typename I>
typename ImageDeleter<I>::DeleteInfoRef
ImageDeleter<I>::find_delete_info(const std::string &image_id) {
  // 调用方须持锁，避免复制各队列时恰逢条目迁移。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  DeleteQueue delete_queues[] = {m_in_flight_delete_queue,
                                 m_retry_delete_queue,
                                 m_delete_queue};

  DeleteInfo delete_info{image_id};
  // 依次检查在途、延期、就绪记录，用编号匹配首个命中项。
  for (auto& queue : delete_queues) {
    auto it = std::find_if(queue.begin(), queue.end(),
                           [&delete_info](const DeleteInfoRef& ref) {
                             return delete_info == *ref;
                           });
    // 返回共享引用，队列副本销毁后记录仍可用。
    if (it != queue.end()) {
      return *it;
    }
  }
  // 三个队列都未命中才返回空引用。
  return {};
}

template <typename I>
void ImageDeleter<I>::print_status(Formatter *f) {
  dout(20) << dendl;

  f->open_object_section("image_deleter_status");
  f->open_array_section("delete_images_queue");

  std::lock_guard l{m_lock};
  for (const auto& image : m_delete_queue) {
    image->print_status(f);
  }

  f->close_section();
  f->open_array_section("failed_deletes_queue");
  for (const auto& image : m_retry_delete_queue) {
    image->print_status(f, true);
  }

  f->close_section();
  f->close_section();
}

template <typename I>
vector<string> ImageDeleter<I>::get_delete_queue_items() {
  vector<string> items;

  std::lock_guard l{m_lock};
  for (const auto& del_info : m_delete_queue) {
    items.push_back(del_info->image_id);
  }

  return items;
}

template <typename I>
vector<pair<string, int> > ImageDeleter<I>::get_failed_queue_items() {
  vector<pair<string, int> > items;

  std::lock_guard l{m_lock};
  for (const auto& del_info : m_retry_delete_queue) {
    items.push_back(make_pair(del_info->image_id,
                              del_info->error_code));
  }

  return items;
}

// 逐项申请删除额度，实际并发数由限流器控制。
template <typename I>
void ImageDeleter<I>::remove_images() {
  dout(10) << dendl;

  // 锁内检查运行标志并取走队首，避免多个派发者重复领取。
  std::lock_guard locker{m_lock};
  // 关闭后把未取出的条目留给取消路径。
  while (m_running && !m_delete_queue.empty()) {

    // 出队后由许可回调保留记录，获准时才进入在途队列。
    DeleteInfoRef delete_info = m_delete_queue.front();
    m_delete_queue.pop_front();

    ceph_assert(delete_info);

    // 即使限流器立即答复，也转到工作队列再进入删除路径。
    auto on_start = create_async_context_callback(
        m_threads->work_queue, new LambdaContext(
            [this, delete_info](int r) {
              // 未获许可时只通知错误，不创建删除请求或启动重试。
              if (r < 0) {
                notify_on_delete(delete_info->image_id, r);
                return;
              }
              // 许可成功才登记实际删除操作。
              remove_image(delete_info);
            }));

    // 用命名空间和本地镜像编号共同标识额度申请。
    m_image_deletion_throttler->start_op(m_local_io_ctx.get_namespace(),
                                         delete_info->image_id, on_start);
  }
}

// 额度已到手，将记录交给回收站清除请求。
template <typename I>
void ImageDeleter<I>::remove_image(DeleteInfoRef delete_info) {
  dout(10) << "info=" << *delete_info << dendl;

  // 锁内登记在途记录，供查重和关闭检查使用。
  std::lock_guard locker{m_lock};

  m_in_flight_delete_queue.push_back(delete_info);
  // 请求发出前增加计数，关闭路径据此等待结果处理结束。
  m_async_op_tracker.start_op();

  auto ctx = new LambdaContext([this, delete_info](int r) {
      // 先决定是否重试，最后再释放本次操作计数。
      handle_remove_image(delete_info, r);
      m_async_op_tracker.finish_op();
    });

  // 回调保留共享记录，使请求能通过指针回填错误分类。
  auto req = image_deleter::TrashRemoveRequest<I>::create(
    m_local_io_ctx, delete_info->image_id, &delete_info->error_result,
    m_threads->work_queue, ctx);
  // 提交后由完成回调归还额度并移出在途队列。
  req->send();
}

// 区分请求终态、短间隔重试和常规失败重试。
template <typename I>
void ImageDeleter<I>::handle_remove_image(DeleteInfoRef delete_info,
                                          int r) {
  dout(10) << "info=" << *delete_info << ", r=" << r << dendl;

  // 先归还本次额度，延期等待期间不占用并发名额。
  m_image_deletion_throttler->finish_op(m_local_io_ctx.get_namespace(),
                                        delete_info->image_id);
  {
    // 在锁内按共享记录身份找到本次请求并摘除。
    std::lock_guard locker{m_lock};
    ceph_assert(ceph_mutex_is_locked(m_lock));
    auto it = std::find(m_in_flight_delete_queue.begin(),
                        m_in_flight_delete_queue.end(), delete_info);
    ceph_assert(it != m_in_flight_delete_queue.end());
    m_in_flight_delete_queue.erase(it);
  }

  // 负返回码还需结合请求给出的错误类别决定是否重试。
  if (r < 0) {
    // 终态错误直接交给等待者，不再排队。
    if (delete_info->error_result == image_deleter::ERROR_RESULT_COMPLETE) {
      complete_active_delete(&delete_info, r);
    } else if (delete_info->error_result ==
                 image_deleter::ERROR_RESULT_RETRY_IMMEDIATELY) {
      // 即使要求尽快重试，也按忙碌间隔延期以避免紧密循环。
      enqueue_failed_delete(&delete_info, r, m_busy_interval);
    } else {
      auto cct = reinterpret_cast<CephContext *>(m_local_io_ctx.cct());
      // 普通失败每次重读配置中的重试间隔，单位为秒。
      double failed_interval = cct->_conf.get_val<double>(
        "rbd_mirror_delete_retry_interval");
      enqueue_failed_delete(&delete_info, r, failed_interval);
    }
  } else {
    // 非负结果统一按成功完成。
    complete_active_delete(&delete_info, 0);
  }

  // process the next queued image to delete
  // 无论本项是否重试，都继续派发其他就绪镜像。
  remove_images();
}

// 只为延期队首设置事件，后续任务共享该唤醒。
template <typename I>
void ImageDeleter<I>::schedule_retry_timer() {
  // 定时器锁保护事件指针，队列锁保护运行状态和队首。
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 已停止、已有事件或没有延期任务时无需再安排。
  if (!m_running || m_timer_ctx != nullptr || m_retry_delete_queue.empty()) {
    return;
  }

  dout(10) << dendl;
  // 直接使用队首截止时间，后插入的更早期限不会抢占。
  auto &delete_info = m_retry_delete_queue.front();
  m_timer_ctx = new LambdaContext([this](int r) {
      handle_retry_timer();
    });
  // 按绝对时刻唤醒，避免把排队耗时再算入延迟。
  m_threads->timer->add_event_at(delete_info->retry_time, m_timer_ctx);
}

// 停止期间持定时器锁撤销待触发事件。
template <typename I>
void ImageDeleter<I>::cancel_retry_timer() {
  dout(10) << dendl;
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  // 空指针表示没有仍可撤销的事件。
  if (m_timer_ctx != nullptr) {
    bool canceled = m_threads->timer->cancel_event(m_timer_ctx);
    m_timer_ctx = nullptr;
    // 在定时器锁保护下，已登记的事件应能成功取消。
    ceph_assert(canceled);
  }
}

// 定时器回调只搬运到期条目，实际申请额度交给工作队列。
template <typename I>
void ImageDeleter<I>::handle_retry_timer() {
  dout(10) << dendl;
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  // 已持定时器锁，再取队列锁与新增条目和关闭互斥。
  std::lock_guard locker{m_lock};

  ceph_assert(m_timer_ctx != nullptr);
  // 消费当前事件，允许为剩余队首安装下一次唤醒。
  m_timer_ctx = nullptr;

  ceph_assert(m_running);
  ceph_assert(!m_retry_delete_queue.empty());

  // move all ready-to-ready items back to main queue
  // 本轮使用同一时间截点，逐项移出已到期的队首。
  auto now = clock_t::now();
  while (!m_retry_delete_queue.empty()) {
    auto &delete_info = m_retry_delete_queue.front();
    // 首个未到期项会挡住后面的条目，即使后者截止时间更早。
    if (delete_info->retry_time > now) {
      break;
    }

    // 先把共享引用交给就绪队列，再从延期队列移除。
    m_delete_queue.push_back(delete_info);
    m_retry_delete_queue.pop_front();
  }

  // schedule wake up for any future retries
  // 为剩余队首续约，空队列会直接返回。
  schedule_retry_timer();

  // start (concurrent) removal of images
  // 入工作队列前开始跟踪，覆盖排队到派发结束的时间。
  m_async_op_tracker.start_op();
  auto ctx = new LambdaContext([this](int r) {
      // 派发函数重新检查运行标志，关闭后不会继续领取。
      remove_images();
      m_async_op_tracker.finish_op();
    });
  // 异步移交，避免在持有队列锁时直接重入派发函数。
  m_threads->work_queue->queue(ctx, 0);
}

// 首次发现条目也走延期队列，遵守回收站保留期限。
template <typename I>
void ImageDeleter<I>::handle_trash_image(const std::string& image_id,
  const ImageDeleter<I>::clock_t::time_point& deferment_end_time) {
  // 同时保护查重、入队和定时器安装，避免两次通知重复排队。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};

  auto del_info = find_delete_info(image_id);
  // 已有任务沿用原定期限，重复通知不会改写它。
  if (del_info != nullptr) {
    dout(20) << "image " << image_id << " "
             << "was already scheduled for deletion" << dendl;
    return;
  }

  dout(10) << "image_id=" << image_id << ", "
           << "deferment_end_time=" << utime_t{deferment_end_time} << dendl;

  // 为本地编号建立记录，首次唤醒使用回收站提供的绝对时刻。
  del_info.reset(new DeleteInfo(image_id));
  del_info->retry_time = deferment_end_time;
  m_retry_delete_queue.push_back(del_info);

  // 已有定时事件时等待它统一检查队首。
  schedule_retry_timer();
}

// 向登记的单次等待者报告当前尝试的结果。
template <typename I>
void ImageDeleter<I>::notify_on_delete(const std::string& image_id,
                                       int r) {
  dout(10) << "image_id=" << image_id << ", r=" << r << dendl;
  auto it = m_on_delete_contexts.find(image_id);
  // 没有等待者时无需额外保存通知。
  if (it == m_on_delete_contexts.end()) {
    return;
  }

  // 完成后删除登记，下一次重试不会重复调用该回调。
  it->second->complete(r);
  m_on_delete_contexts.erase(it);
}

template <typename I>
void ImageDeleter<I>::DeleteInfo::print_status(Formatter *f,
                                               bool print_failure_info) {
  f->open_object_section("delete_info");
  f->dump_string("image_id", image_id);
  if (print_failure_info) {
    f->dump_string("error_code", cpp_strerror(error_code));
    f->dump_int("retries", retries);
  }
  f->close_section();
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::ImageDeleter<librbd::ImageCtx>;
