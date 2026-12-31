// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_notify.h"
#include "cls/2pc_queue/cls_2pc_queue_client.h"
#include "cls/lock/cls_lock_client.h"
#include <memory>
#include <boost/algorithm/hex.hpp>
#include <boost/asio/basic_waitable_timer.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/context/protected_fixedsize_stack.hpp>
#include "include/function2.hpp"
#include "rgw_sal_rados.h"
#include "rgw_pubsub.h"
#include "rgw_pubsub_push.h"
#include "rgw_zone_features.h"
#include "rgw_perf_counters.h"
#include "services/svc_zone.h"
#include "common/dout.h"
#include "rgw_url.h"
#include <chrono>
#include <fmt/format.h>
#include "librados/AioCompletionImpl.h"
#include "common/async/yield_waiter.h"
#include <future>

#include <unordered_map>

#define dout_subsys ceph_subsys_rgw_notification

namespace rgw::notify {

static inline std::ostream& operator<<(std::ostream& out,
                                       const event_entry_t& e) {
  std::string host;
  std::string user;
  std::string password;
  parse_url_authority(e.push_endpoint, host, user, password);
  return out << "notification id=" << e.event.configurationId
             << " topic=" << e.arn_topic << " endpoint=" << host
             << " endpoint_user=" << user
             << " bucket_owner=" << e.event.bucket_ownerIdentity
             << " bucket=" << e.event.bucket_name
             << " object=" << e.event.object_key
             << " object_versionId=" << e.event.object_versionId
             << " x_amz_request_id=" << e.event.x_amz_request_id
             << " event type=" << e.event.eventName;
}

// 单条队列记录在本管理器内的重试状态，进程间不共享。
struct persistency_tracker {
  // 上次实际尝试发送的时刻，零值表示尚未尝试。
  ceph::coarse_real_time last_retry_time {ceph::coarse_real_clock::zero()};
  // 发送前递增，包含第一次尝试，等待间隔内不增加。
  uint32_t retries_num {0};
};

// 有序分片名集合同时用于目录去重和分页取末键。
using queues_t = std::set<std::string>;
// 同一分片按队列标记分别跟踪每条通知。
using entries_persistency_tracker = std::unordered_map<std::string, persistency_tracker>;
// 先按分片隔离标记，释放所有权时可整批丢弃重试状态。
using queues_persistency_tracker = std::unordered_map<std::string, entries_persistency_tracker>;
using rgw::persistent_topic_counters::CountersManager;

// use mmap/mprotect to allocate 128k coroutine stacks
// 为通知协程分配带保护页的固定栈，每个栈为 128 KiB。
auto make_stack_allocator() {
  return boost::context::protected_fixedsize_stack{128*1024};
}

// 通知池中用对象映射键登记所有分片，供各网关发现。
const std::string Q_LIST_OBJECT_NAME = "queues_list_object";

// 异步提交只带走完成回调所需的信息，无需保留整个请求。
struct PublishCommitCompleteArg {
    // 复制分片名，避免回调依赖提交函数内的局部字符串。
    PublishCommitCompleteArg(const std::string& _queue_name, CephContext* _cct)
            : queue_name{_queue_name}, cct{_cct} {}

    // 标识最终提交失败的队列分片。
    const std::string queue_name;
    // 借用网关上下文供回调记录错误。
    CephContext* const cct;
};

// 在异步写完成后检查最终结果，失败只记日志，不回调原发布者重试。
void publish_commit_completion(rados_completion_t completion, void* arg) {
  // 回调接管堆参数，无论成功失败都在退出时释放。
  std::unique_ptr<PublishCommitCompleteArg> pcc_args{reinterpret_cast<PublishCommitCompleteArg*>(arg)};
  // 这里才能取得队列提交操作的完成码。
  if (const auto rc = rados_aio_get_return_value(completion); rc < 0) {
    ldout(pcc_args->cct, 1) << "ERROR: failed to commit reservation to queue: "
      << pcc_args->queue_name << ". error: " << rc << dendl;
  }
};

// 单个后台线程调度分片抢占、投递和过期预留清理协程。
class Manager : public DoutPrefixProvider {
  // 定时器和工作守卫绑定同一事件循环的执行器。
  using Executor = boost::asio::io_context::executor_type;
  // 停止入口置位，各循环在下一次检查时退出。
  bool shutdown = false;
  // 每秒复查调度条件，停机时也用同一间隔等待消费任务退出。
  static constexpr auto queues_update_retry = std::chrono::milliseconds(1000); // 1s
  // 空队列或暂时无法推进时等待一百毫秒再读队首。
  static constexpr auto queue_idle_sleep = std::chrono::milliseconds(100); // 100ms
  // 用于取得运行时租约周期和全局投递策略。
  CephContext* const cct;
  // 每个管理器生成十六个字符的持锁标识。
  static constexpr auto COOKIE_LEN = 16;
  // 续租、读删校验和解锁都使用同一标识，区分其他管理器。
  const std::string lock_cookie;
  // stored in the lock so that the owner of a queue can be identified
  // 写入锁描述的守护进程名，持锁校验仍使用随机标识。
  const std::string lock_description;
  // 单个工作线程运行此事件循环，各协程在等待期间交替推进。
  boost::asio::io_context io_context;
  // 保持事件循环存活，停机时释放以允许工作自然耗尽。
  boost::asio::executor_work_guard<Executor> work_guard;
  // 执行通知管理和各分片协程的后台线程。
  std::thread worker;
  // 只回收时间戳早于当前时间减一百二十秒的预留。
  static constexpr auto stale_reservations_period = std::chrono::seconds(120); // 120s
  // 每个分片两次预留清理检查间隔三十秒。
  static constexpr auto reservations_cleanup_period = std::chrono::seconds(30); // 30s
  // 本地跟踪各分片的重试次数和时间，队列记录不随重试改写。
  queues_persistency_tracker topics_persistency_tracker;
  // 借用站点配置决定主题元数据读取方式。
  const SiteConfig& site;
  // 通过存储驱动访问通知池和主题配置。
  rgw::sal::RadosStore* const rados_store;

private:

  CephContext *get_cct() const override { return cct; }
  unsigned get_subsys() const override { return dout_subsys; }
  std::ostream& gen_prefix(std::ostream& out) const override { return out << "rgw notify: "; }

  // read the list of queues from the queue list object
  // 分页读取共享分片目录，每次扫描都从空键开始。
  int read_queue_list(queues_t& queues, optional_yield y) {
    // 每批最多读取一千零二十四个分片名。
    constexpr auto max_chunk = 1024U;
    std::string start_after;
    bool more = true;
    int rval;
    // 只要对象映射仍有下一页，就继续累积有序键集合。
    while (more) {
      librados::ObjectReadOperation op;
      queues_t queues_chunk;
      // 起始键本身不再返回，避免重复上一页的末项。
      op.omap_get_keys2(start_after, max_chunk, &queues_chunk, &more, &rval);
      // 目录对象与各分片对象位于同一个通知池。
      const auto ret = rgw_rados_operate(this, rados_store->getRados()->get_notif_pool_ctx(), Q_LIST_OBJECT_NAME, std::move(op), nullptr, y);
      // 目录尚不存在时按没有待发现的队列处理。
      if (ret == -ENOENT) {
        // queue list object was not created - nothing to do
        return 0;
      }
      // 读取失败交由调度循环重试，不按不完整清单抢锁。
      if (ret < 0) {
        // TODO: do we need to check on rval as well as ret?
        ldpp_dout(this, 1) << "ERROR: failed to read queue list. error: " << ret << dendl;
        return ret;
      }
      // 合并本页后再取全局最大键作为下一页边界。
      queues.merge(queues_chunk);
      if (more) {
        start_after = *queues.rbegin();
      }
    }
    return 0;
  }

  // set m1 to be the minimum between m1 and m2
  // 尝试用失败或等待中的条目标记缩小本批删除范围。
  static int set_min_marker(std::string& m1, const std::string m2) {
    cls_queue_marker mr1;
    cls_queue_marker mr2;
    // 任一标记无法解析就保留原边界并向调用方报错。
    if (mr1.from_str(m1.c_str()) < 0 || mr2.from_str(m2.c_str()) < 0) {
      return -EINVAL;
    }
    // 代数不大且偏移严格更小才替换，跨环回时仅代数更小并不足够。
    if (mr2.gen <= mr1.gen && mr2.offset < mr1.offset) {
      m1 = m2;
    }
    return 0;
  }

  // 用本批在途令牌数协调父协程和多个发送协程，计数依赖单线程调度。
  class tokens_waiter {
    // 仍由子协程持有的令牌数，归零后才可结束本批等待。
    size_t pending_tokens = 0;
    // 等待期间沿用管理器的日志前缀。
    DoutPrefixProvider* const dpp;
    // 保存挂起的父协程，由最后一枚令牌触发完成。
    ceph::async::yield_waiter<void> waiter;

  public:
    // 每个已派发的任务持有一枚只可移动的令牌。
    class token{
      // 指向本批等待器，移出后置空避免重复归还。
      tokens_waiter* tw;
    public:
      // 禁止复制，避免一次登记对应多次析构。
      token(const token& other) = delete;
      // 移动只转交归还责任，不增加在途计数。
      token(token&& other) : tw(other.tw) {
        other.tw = nullptr; // mark as moved
      }
      // 禁止赋值覆盖尚未归还的令牌。
      token& operator=(const token& other) = delete;
      // 派发前先登记，让父协程能看到尚未执行的任务。
      token(tokens_waiter* _tw) : tw(_tw) {
        ++tw->pending_tokens;
      }

      // 子协程结束时自动归还令牌，提前返回也经过这里。
      ~token() {
        // 已移出的临时对象不参与计数。
        if (!tw) {
          return; // already moved
        }
        --tw->pending_tokens;
        // 只有最后一个退出且父协程已经挂起时才主动唤醒。
        if (tw->pending_tokens == 0 && tw->waiter) {
          tw->waiter.complete(boost::system::error_code{});
        }
      }
    };

    // 等待器由本批消费协程在栈上创建。
    tokens_waiter(DoutPrefixProvider* _dpp) : dpp(_dpp) {}
    // 令牌保存等待器地址，禁止复制出独立的计数状态。
    tokens_waiter(const tokens_waiter& other) = delete;
    tokens_waiter& operator=(const tokens_waiter& other) = delete;

    // 挂起本批消费协程，直到所有借用批内数据的任务结束。
    void async_wait(boost::asio::yield_context yield) {
      // 子任务若已全部结束就直接继续，避免等待不会再来的唤醒。
      if (pending_tokens == 0) {
        return;
      }
      ldpp_dout(dpp, 20) << "INFO: tokens waiter is waiting on " <<
        pending_tokens << " tokens" << dendl;
      boost::system::error_code ec;
      // 让事件循环继续执行发送协程，最后一枚令牌负责恢复这里。
      waiter.async_wait(yield[ec]);
      ldpp_dout(dpp, 20) << "INFO: tokens waiter finished waiting for all tokens" << dendl;
    }
  };

  // 处理结果决定该条能否移出队首以及是否需要重新编码。
  enum class EntryProcessingResult {
    Failure, Successful, Sleeping, Expired, Migrating
  };
  std::vector<std::string> entryProcessingResultString = {"Failure", "Successful", "Sleeping", "Expired", "Migrating"};

  // processing of a specific entry
  // return whether processing was successful (true) or not (false)
  // 对单条记录执行兼容性检查、过期判定和一次端点投递。
  EntryProcessingResult process_entry(
      const ConfigProxy& conf,
      persistency_tracker& entry_persistency_tracker,
      const cls_queue_entry& entry,
      RGWPubSubEndpoint* const push_endpoint,
      const rgw_pubsub_topic& topic,
      boost::asio::yield_context yield,
      int& ret) {
    // 未发送的分支由枚举区分，输出码仅在实际发送后反映端点结果。
    ret = 0;
    event_entry_t event_entry;
    auto iter = entry.data.cbegin();
    try {
      // 从持久队列恢复事件及创建时间。
      decode(event_entry, iter);
    // 损坏条目按过期处理，允许批处理移过该条。
    } catch (buffer::error& err) {
      ldpp_dout(this, 1) << "WARNING: failed to decode entry marker: " << entry.marker
        << ". error: " << err.what() << dendl;
      return EntryProcessingResult::Expired;
    }

    // 创建时间为零的旧记录先迁移，本轮不投递。
    if (event_entry.creation_time == ceph::coarse_real_clock::zero()) {
      return EntryProcessingResult::Migrating;
    }
    // overwrite the event entry values from the topics object fetched.
    // 用本批取得的主题设置刷新事件附加数据和重试策略。
    event_entry.event.opaque_data = topic.opaque_data;
    event_entry.arn_topic = topic.dest.arn_topic;
    event_entry.time_to_live = topic.dest.time_to_live;
    event_entry.max_retries = topic.dest.max_retries;
    event_entry.retry_sleep_duration = topic.dest.retry_sleep_duration;
    // 主题使用全局占位值时才回退到网关配置的生存秒数。
    const auto topic_persistency_ttl = event_entry.time_to_live != DEFAULT_GLOBAL_VALUE ?
        event_entry.time_to_live : conf->rgw_topic_persistency_time_to_live;
    // 重试上限与生存时间分别选择主题值或全局值。
    const auto topic_persistency_max_retries = event_entry.max_retries != DEFAULT_GLOBAL_VALUE ?
        event_entry.max_retries : conf->rgw_topic_persistency_max_retries;
    // 两次尝试之间的最小间隔同样以秒计。
    const auto topic_persistency_sleep_duration = event_entry.retry_sleep_duration != DEFAULT_GLOBAL_VALUE ?
        event_entry.retry_sleep_duration : conf->rgw_topic_persistency_sleep_duration;
    const auto time_now = ceph::coarse_real_clock::now();
    // 零值关闭对应限制，存活时间或已尝试次数严格超过上限才过期。
    if ( (topic_persistency_ttl != 0 && event_entry.creation_time != ceph::coarse_real_clock::zero() &&
         time_now - event_entry.creation_time > std::chrono::seconds(topic_persistency_ttl))
         || ( topic_persistency_max_retries != 0 && entry_persistency_tracker.retries_num >  topic_persistency_max_retries) ) {
      ldpp_dout(this, 1) << "WARNING: Expiring entry marker: " << entry.marker
                         << " for event with " << event_entry
                         << " entry retry_number: "
                         << entry_persistency_tracker.retries_num
                         << " creation_time: " << event_entry.creation_time
                         << " time_now: " << time_now << dendl;
      return EntryProcessingResult::Expired;
    }
    // 间隔未到则暂留队列，本次不消耗尝试次数。
    if (time_now - entry_persistency_tracker.last_retry_time < std::chrono::seconds(topic_persistency_sleep_duration) ) {
      return EntryProcessingResult::Sleeping;
    }

    // 在可能挂起的发送前记录尝试次数和起始时刻。
    ++entry_persistency_tracker.retries_num;
    entry_persistency_tracker.last_retry_time = time_now;
    ldpp_dout(this, 20) << "Processing event entry with " << event_entry
                        << " retry_number: "
                        << entry_persistency_tracker.retries_num
                        << " current time: " << time_now << dendl;
    // 调用本批共用的推送端点，结果交给批处理决定删除边界。
    ret = push_endpoint->send(this, event_entry.event, yield);
    // 负值要求保留该条，稍后从队首再次读取。
    if (ret < 0) {
      ldpp_dout(this, 5) << "WARNING: push entry marker: " << entry.marker
                         << " failed."
                         << " (will retry) for event with " << event_entry
                         << " ret=" << ret << dendl;
      return EntryProcessingResult::Failure;
    }
    ldpp_dout(this, 5) << "INFO: push entry marker: " << entry.marker
                       << " ok for event with " << event_entry << " ret=" << ret
                       << dendl;
    if (perfcounter)
      perfcounter->inc(l_rgw_pubsub_push_ok);
    // 发送成功后仍需由父协程完成队列删除。
    return EntryProcessingResult::Successful;
  }

  // 用单调时钟暂停当前协程，让其他分片继续推进。
  void async_sleep(boost::asio::yield_context yield, const std::chrono::milliseconds& duration) {
    using Clock = ceph::coarse_mono_clock;
    using Timer = boost::asio::basic_waitable_timer<Clock,
        boost::asio::wait_traits<Clock>, Executor>;
    Timer timer(io_context);
    // 按给定毫秒间隔设置相对期限。
    timer.expires_after(duration);
    boost::system::error_code ec;
    // 等待期间释放工作线程供同一事件循环调度。
    timer.async_wait(yield[ec]);
    // 定时器出错只记录，调用方继续检查循环条件。
    if (ec) {
      ldpp_dout(this, 1) << "ERROR: async_sleep failed with error: " << ec.message() << dendl;
    }
  }

  // clean stale reservation from queue
  // 在分片租约下定期释放未提交的过期预留，不删除已提交事件。
  void cleanup_queue(const std::string& queue_name, boost::asio::yield_context yield) {
    // 初值使清理协程首次运行即可检查。
    auto next_check_time = ceph::coarse_real_clock::zero();
    while (!shutdown) {
      // check if it is time for queue cleanup
      // 到期先排定下一次检查，普通清理错误也按此周期再试。
      if (ceph::coarse_real_clock::now() > next_check_time) {
        next_check_time = ceph::coarse_real_clock::now() + reservations_cleanup_period;
      } else {
        // short sleep duration to prevent busy wait when doing queue cleanup
        // 尚未到期时短暂让出执行权，以便及时响应停机。
        async_sleep(yield, queues_update_retry);
        continue;
      }
      const auto tp = ceph::coarse_real_time::clock::to_time_t(next_check_time);
      ldpp_dout(this, 20) << "INFO: performing stale reservation cleanup for queue: " << queue_name <<
        ". next cleanup will happen at: " << std::ctime(&tp) << dendl;
      // 以实时时钟计算截止点，与队列预留时间戳比较。
      const auto stale_time = ceph::coarse_real_time::clock::now() - stale_reservations_period;
      librados::ObjectWriteOperation op;
      // 要求对象已存在，防止清理写操作重建已删除分片。
      op.assert_exists();
      // 将独占租约校验与回收放进同一次对象写，阻止旧持有者继续清理。
      rados::cls::lock::assert_locked(&op, queue_name+"_lock",
        ClsLockType::EXCLUSIVE,
        lock_cookie,
        "" /*no tag*/);
      // 只回收时间戳早于截止点的预留及其占用空间。
      cls_2pc_queue_expire_reservations(op, stale_time);
      // check ownership and do reservation cleanup in one batch
      // 把存在性、持锁检查和过期操作一并交给分片所在的存储端。
      auto ret = rgw_rados_operate(this, rados_store->getRados()->get_notif_pool_ctx(), queue_name, std::move(op), yield);
      // 分片被删除时结束该清理协程。
      if (ret == -ENOENT) {
        // queue was deleted
        ldpp_dout(this, 10) << "INFO: queue: " << queue_name
                            << ". was removed. cleanup will stop" << dendl;
        return;
      }
      // 持锁条件不再满足时停止，由新持有者接手。
      if (ret == -EBUSY) {
        ldpp_dout(this, 10)
            << "WARNING: queue: " << queue_name
            << " ownership moved to another daemon. processing will stop"
            << dendl;
        return;
      }
      // 其他错误保留清理循环，等待下一个检查周期。
      if (ret < 0) {
        ldpp_dout(this, 5) << "WARNING: failed to cleanup stale reservation from queue and/or lock queue: " << queue_name
          << ". error: " << ret << dendl;
      }
    }
    ldpp_dout(this, 5) << "INFO: manager stopped. done cleanup for queue: " << queue_name << dendl;
  }

  // unlock (lose ownership) queue
  // 消费协程退出后尝试归还本管理器持有的分片租约。
  int unlock_queue(const std::string& queue_name, boost::asio::yield_context yield) {
    librados::ObjectWriteOperation op;
    // 队列已删除时不应因解锁重新创建对象。
    op.assert_exists();
    // 按分片锁名和本管理器标识解锁。
    rados::cls::lock::unlock(&op, queue_name+"_lock", lock_cookie);
    auto& rados_ioctx = rados_store->getRados()->get_notif_pool_ctx();
    // 等待解锁结果后再由调度端回收本地登记。
    const auto ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), yield);
    // 已删除的分片无需再解锁。
    if (ret == -ENOENT) {
      ldpp_dout(this, 10) << "INFO: queue: " << queue_name
        << ". was removed. nothing to unlock" << dendl;
      return 0;
    }
    // 已由别处持有时按无需释放处理。
    if (ret == -EBUSY) {
      ldpp_dout(this, 10) << "INFO: queue: " << queue_name
        << ". already owned by another RGW. no need to unlock" << dendl;
      return 0;
    }
    return ret;
  }

  // 每批优先读取当前主题，失败时从队首事件取缓存配置。
  int get_topic_info(const std::string& queue_name,
                     const cls_queue_entry& queue_entry,
                     rgw_pubsub_topic& topic,
                     boost::asio::yield_context yield) {
    std::string queue_topic_tenant;
    std::string queue_topic_name;
    // 从分片名拆出租户和主题，去掉分片后缀。
    parse_topic_metadata_key(queue_name, queue_topic_tenant, queue_topic_name);
    rgw_pubsub_topic topic_info;
    RGWPubSub ps(rados_store, queue_topic_tenant, site);
    // 查询最新配置，使已排队事件也可采用更新后的目标端点。
    int ret = ps.get_topic(this, queue_topic_name, topic_info, yield, nullptr);
    // 主题读取失败时用调用方传入的首条记录作为整批后备。
    if (ret < 0) {
      ldpp_dout(this, 1) << "WARNING: failed to fetch topic: "
                         << queue_topic_name << " error: " << ret
                         << ". using cached topic attributes!" << dendl;
      event_entry_t event_entry;
      auto iter = queue_entry.data.cbegin();
      try {
        // 反序列化入队时保存的端点参数和策略。
        decode(event_entry, iter);
      // 首条也无法解码则本批无法建端点，调用方将重新读取队首。
      } catch (buffer::error& err) {
        ldpp_dout(this, 1) << "ERROR: failed to decode entry. error: "
                           << err.what() << dendl;
        return -EIO;
      }
      // 恢复投递目的地及构造端点所需的参数。
      topic_info.dest.push_endpoint = event_entry.push_endpoint;
      topic_info.dest.push_endpoint_args = event_entry.push_endpoint_args;
      topic_info.dest.arn_topic = event_entry.arn_topic;
      topic_info.dest.arn_topic = event_entry.arn_topic;
      // 同时恢复期限、尝试上限、间隔和附加数据。
      topic_info.dest.time_to_live = event_entry.time_to_live;
      topic_info.dest.max_retries = event_entry.max_retries;
      topic_info.dest.retry_sleep_duration = event_entry.retry_sleep_duration;
      topic_info.opaque_data = event_entry.event.opaque_data;
    }
    // 把选定配置交给消费协程，在本批发送期间保持有效。
    topic = std::move(topic_info);
    return 0;
  }

  // processing of a specific queue
  // 持有分片租约期间逐批投递，按本批处理结果推进队首。
  void process_queue(const std::string& queue_name, boost::asio::yield_context yield) {
    // 每批最多读取一千零二十四条已提交事件。
    constexpr auto max_elements = 1024;
    auto is_idle = false;
    // 起始标记始终为空，每轮从存储端当前队首重新读取。
    const std::string start_marker;

    // start a the cleanup coroutine for the queue
    // 另起清理协程并复制分片名，其退出由停机、删队或失锁触发。
    boost::asio::spawn(make_strand(io_context), std::allocator_arg, make_stack_allocator(),
            [this, queue_name](boost::asio::yield_context yield) {
              cleanup_queue(queue_name, yield);
            }, [] (std::exception_ptr eptr) {
              if (eptr) std::rethrow_exception(eptr);
            });

    CountersManager queue_counters_container(queue_name, this->get_cct());

    // 每轮重新校验所有权，发送期间租约仍可能变化。
    while (!shutdown) {
      // if queue was empty the last time, sleep for idle timeout
      // 上轮空闲时先短暂等待，避免连续空读。
      if (is_idle) {
        async_sleep(yield, queue_idle_sleep);
      }

      // get list of entries in the queue
      auto& rados_ioctx = rados_store->getRados()->get_notif_pool_ctx();
      // 默认下轮需要等待，子任务可按投递结果改写。
      is_idle = true;
      bool truncated = false;
      // 列表给出的批末标记也是待删除区间的初始右边界。
      std::string end_marker;
      std::vector<cls_queue_entry> entries;
      auto total_entries = 0U;
      {
        librados::ObjectReadOperation op;
        // 禁止对已经移除的分片继续列举。
        op.assert_exists();
        bufferlist obl;
        int rval;
        // 在同一次读操作里断言本管理器仍持独占锁，防止旧消费者读取新批。
        rados::cls::lock::assert_locked(&op, queue_name+"_lock", 
          ClsLockType::EXCLUSIVE,
          lock_cookie, 
          "" /*no tag*/);
        // 从当前队首取一批，结束标记不作为下轮起始游标。
        cls_2pc_queue_list_entries(op, start_marker, max_elements, &obl, &rval);
        // check ownership and list entries in one batch
        // 等待存储端返回持锁检查和列举的联合结果。
        auto ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), nullptr, yield);
        // 分片已删除时丢弃本地重试状态并退出消费。
        if (ret == -ENOENT) {
          // queue was deleted
          topics_persistency_tracker.erase(queue_name);
          ldpp_dout(this, 10) << "INFO: queue: " << queue_name
                              << ". was removed. processing will stop" << dendl;
          return;
        }
        // 失去租约也清掉本进程的尝试记录，新持有者从队列重新开始。
        if (ret == -EBUSY) {
          topics_persistency_tracker.erase(queue_name);
          ldpp_dout(this, 10)
              << "WARNING: queue: " << queue_name
              << " ownership moved to another daemon. processing will stop"
              << dendl;
          return;
        }
        // 其他读错不推进队首，下轮等待后再试。
        if (ret < 0) {
          ldpp_dout(this, 5) << "WARNING: failed to get list of entries in queue and/or lock queue: " 
            << queue_name << ". error: " << ret << " (will retry)" << dendl;
          continue;
        }
        // 解出本批条目和末端边界，后续失败项还可收缩边界。
        ret = cls_2pc_queue_list_entries_result(obl, entries, &truncated, end_marker);
        // 解析失败时没有可靠的删除位置，整批重读。
        if (ret < 0) {
          ldpp_dout(this, 5) << "WARNING: failed to parse list of entries in queue: " 
            << queue_name << ". error: " << ret << " (will retry)" << dendl;
          continue;
        }
      }
      total_entries = entries.size();
      // 空批不创建推送端点，保留空闲标志。
      if (total_entries == 0) {
        // nothing in the queue
        continue;
      }
      // log when queue is not idle
      ldpp_dout(this, 20) << "INFO: found: " << total_entries << " entries in: " << queue_name <<
        ". end marker is: " << end_marker << dendl;
      rgw_pubsub_topic topic_info;
      // 用首条作为配置后备，两种来源均不可用时保留整批。
      if (get_topic_info(queue_name, entries.front(), topic_info, yield) < 0) {
        continue;
      }
      RGWPubSubEndpoint::Ptr push_endpoint;
      try {
        // 为本批创建共享端点，生命周期覆盖所有借用它的发送协程。
        push_endpoint = RGWPubSubEndpoint::create(
            topic_info.dest.push_endpoint, topic_info.dest.arn_topic,
            RGWHTTPArgs(topic_info.dest.push_endpoint_args, this), cct);
        ldpp_dout(this, 20)
            << "INFO: push endpoint created for topic: " << topic_info.dest.arn_topic
            << dendl;
      // 配置有误时保留队列，下一轮重新查询主题。
      } catch (const RGWPubSubEndpoint::configuration_error& e) {
        ldpp_dout(this, 5) << "WARNING: failed to create push endpoint for topic: "
                           << topic_info.dest.arn_topic
                           << ". error: " << e.what()
                           << " (will retry sending events) " << dendl;
        continue;
      }
      // 派发循环读此标志，子协程遇到失败或等待时置位。
      auto stop_processing = false;
      // 至少出现一个可移除结果后才尝试删除前缀。
      auto remove_entries = false;
      // 任务序号从一开始，写入迁移标记时需减一。
      auto entry_idx = 1U;
      // 等待器的生命期覆盖本批所有发送令牌。
      tokens_waiter tw(this);
      // 按原始顺序记录哪些条目要以新格式重新入队。
      std::vector<bool> needs_migration_vector(entries.size(), false);
      // 按队列顺序派发，发送挂起后实际完成顺序可以不同。
      for (auto& entry : entries) {
        // 只阻止尚未派发的任务，已启动的发送仍会收尾。
        if (stop_processing) {
          break;
        }

        // 同一分片反复读到的标记共用本地重试状态。
        entries_persistency_tracker& notifs_persistency_tracker = topics_persistency_tracker[queue_name];
        // 启动前计入在途数，再把令牌移交给协程。
        tokens_waiter::token token(&tw);
        // 按值捕获本条序号，借用批内条目、端点和共享删除边界。
        boost::asio::spawn(yield, std::allocator_arg, make_stack_allocator(),
          [this, &is_idle, &notifs_persistency_tracker, &queue_name, entry_idx,
           total_entries, &end_marker, &remove_entries, &stop_processing,
           token = std::move(token), &entry, &needs_migration_vector,
           push_endpoint = push_endpoint.get(),
           &topic_info](boost::asio::yield_context yield) {
            // 首次遇到标记时建立计数，失败或等待时保留到下次读取。
            auto& persistency_tracker = notifs_persistency_tracker[entry.marker];
            int result_code;
            // 交给单条处理函数区分投递、过期、等待和旧格式迁移。
            auto result =
                process_entry(this->get_cct()->_conf, persistency_tracker,
                              entry, push_endpoint, topic_info, yield, result_code);
            // 成功、过期和待迁移均可参与删除，最终还受其他条目边界限制。
            if (result == EntryProcessingResult::Successful || result == EntryProcessingResult::Expired
                || result == EntryProcessingResult::Migrating) {
              ldpp_dout(this, 20) << "INFO: processing of entry: " << entry.marker
                << " (" << entry_idx << "/" << total_entries << ") from: " << queue_name << " "
                << entryProcessingResultString[static_cast<unsigned int>(result)] << dendl;
              // 标记本批有可移除项，实际删除须等所有发送结束。
              remove_entries = true;
              // 仅旧格式条目需要在删除后重新编码入队。
              needs_migration_vector[entry_idx - 1] = (result == EntryProcessingResult::Migrating);
              // 此处先清掉本地计数，即使稍后删除失败也可能再次投递。
              notifs_persistency_tracker.erase(entry.marker);
              is_idle = false;
              if (result == EntryProcessingResult::Expired && perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
              return;
            }
            // 失败或未到重试时间时尝试把删除边界收缩到本条之前。
            if (set_min_marker(end_marker, entry.marker) < 0) {
              // 标记解析失败只记日志，不会自动取消本批删除。
              ldpp_dout(this, 1) << "ERROR: cannot determine minimum between malformed markers: " << end_marker << ", " << entry.marker << dendl;
            } else {
              ldpp_dout(this, 20) << "INFO: new end marker for removal: " << end_marker << " from: " << queue_name << dendl;
            }
            // 休眠项没有新发送结果，沿用已有空闲状态。
            if (result == EntryProcessingResult::Sleeping) {
              ldpp_dout(this, 20) << "INFO: skipped processing of entry: " << entry.marker
                << " (" << entry_idx << "/" << total_entries << ") from: " << queue_name << dendl;
            } else {
              // 端点繁忙时请求下轮等待，其他发送错误将此标志置假。
              is_idle = (result_code == -EBUSY);
              ldpp_dout(this, 20) << "INFO: failed processing of entry: " <<
                entry.marker << " (" << entry_idx << "/" << total_entries << ") from: " << queue_name <<
                " result code: " << cpp_strerror(-result_code) << dendl;
            }
            // 通知父循环停止继续派发，已在途的协程仍可修改批内状态。
            stop_processing = true;
        }, [] (std::exception_ptr eptr) {
          if (eptr) std::rethrow_exception(eptr);
        });
        // 每派发一项即推进序号，与完成先后无关。
        ++entry_idx;
      }

      if (!entries.empty()) {
        // wait for all pending work to finish
        // 等最后一枚令牌归还，之后才能使用最终边界和销毁批内引用。
        tw.async_wait(yield);
      }

      // delete all published entries from queue
      // 有可删除结果时按队列顺序重新计算实际可移除的前缀。
      if (remove_entries) {
        std::vector<cls_queue_entry> entries_to_migrate;
        uint64_t index = 0;

        // 只扫描删除边界之前的记录，后面的成功项也可能随下批重放。
        for (const auto& entry: entries) {
          // 边界所在条目留在队中，不计入删除数量。
          if (end_marker == entry.marker) {
            break;
          }
          // 在删除前复制要迁移的记录，后续已无法从原位置读取。
          if (needs_migration_vector[index]) {
            ldpp_dout(this, 20) << "INFO: migrating entry " << entry.marker << " from: " << queue_name  << dendl;
            entries_to_migrate.push_back(entry);
          }
          index++;
        }

        // 用前缀条数更新队列计数，结束标记决定实际队首位置。
        uint64_t entries_to_remove = index;
        librados::ObjectWriteOperation op;
        op.assert_exists();
        // 网络发送期间可能换主，删除必须再次由存储端核对独占锁。
        rados::cls::lock::assert_locked(&op, queue_name+"_lock", 
          ClsLockType::EXCLUSIVE,
          lock_cookie, 
          "" /*no tag*/);
        // 以排他结束标记删除队首前缀，和持锁检查一起执行。
        cls_2pc_queue_remove_entries(op, end_marker, entries_to_remove);
        // check ownership and deleted entries in one batch
        // 等待删除结果，推送成功本身不会推进存储端游标。
        auto ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), yield);
        // 分片消失时停止消费，不继续执行旧记录迁移。
        if (ret == -ENOENT) {
          // queue was deleted
          ldpp_dout(this, 10) << "INFO: queue: " << queue_name
                              << ". was removed. processing will stop" << dendl;
          return;
        }
        // 失锁后退出，已送达却未删除的通知可能由下个持有者重发。
        if (ret == -EBUSY) {
          ldpp_dout(this, 10)
              << "WARNING: queue: " << queue_name
              << " ownership moved to another daemon. processing will stop"
              << dendl;
          return;
        }
        // 其他删除错误也退出，由外层尝试解锁并回收本地登记。
        if (ret < 0) {
          ldpp_dout(this, 1) << "ERROR: failed to remove entries and/or lock queue up to: " << end_marker <<  " from queue: " 
            << queue_name << ". error: " << ret << dendl;
          return;
        } else {
          ldpp_dout(this, 20) << "INFO: removed entries up to: " << end_marker <<  " from queue: " << queue_name << dendl;
        }

        // reserving and committing the migrating entries
        // 旧记录先删除后重新预留，两次写之间失败没有原位回滚。
        if (!entries_to_migrate.empty()) {
          std::vector<bufferlist> migration_vector;
          std::string tenant_name;
          // TODO: extract tenant name from queue_name once it is fixed
          uint64_t size_to_migrate = 0;
          // 迁移路径以空租户构造查询，未沿用前面拆出的租户。
          RGWPubSub ps(rados_store, tenant_name, site);

          rgw_pubsub_topic topic;
          // 直接用队列名查询迁移所需的当前主题策略。
          auto ret_of_get_topic = ps.get_topic(this, queue_name, topic,
                                               yield, nullptr);
          // 查询失败即退出，此时旧记录已经移除。
          if (ret_of_get_topic < 0) {
            // we can't migrate entries without topic info
            ldpp_dout(this, 1) << "ERROR: failed to fetch topic: " << queue_name << " error: "
              << ret_of_get_topic << ". Aborting migration!" << dendl;
            return;
          }

          // 逐条重建旧格式通知，保留原事件内容。
          for (auto entry: entries_to_migrate) {
            event_entry_t event_entry;
            auto iter = entry.data.cbegin();
            try {
              decode(event_entry, iter);
            // 单条解码失败时跳过该记录，继续转换其余条目。
            } catch (buffer::error& err) {
              ldpp_dout(this, 5) << "WARNING: failed to decode entry. error: " << err.what() << dendl;
              continue;
            }
            // 预留量累加的是旧编码字节数，新编码变大时提交可能失败。
            size_to_migrate += entry.data.length();
            // 以迁移时间开始计算存活期，并补齐主题重试策略。
            event_entry.creation_time = ceph::coarse_real_clock::now();
            event_entry.time_to_live = topic.dest.time_to_live;
            event_entry.max_retries = topic.dest.max_retries;
            event_entry.retry_sleep_duration = topic.dest.retry_sleep_duration;

            bufferlist bl;
            // 将新格式编码结果收集到一次批量提交中。
            encode(event_entry, bl);
            migration_vector.push_back(bl);
          }

          cls_2pc_reservation::id_t reservation_id;
          buffer::list obl;
          int rval;
          op = librados::ObjectWriteOperation();
          // 按累计旧长度和实际转换条数在原分片重新预留。
          cls_2pc_queue_reserve(op, size_to_migrate, migration_vector.size(), &obl, &rval);
          // 要求返回操作结果，以取得本次预留的标识。
          ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), yield, librados::OPERATION_RETURNVEC);
          // 预留失败会结束分片消费，先前删除的记录没有恢复步骤。
          if (ret < 0) {
            ldpp_dout(this, 1) << "ERROR: failed to reserve migration space on queue: " << queue_name << ". error: " << ret << dendl;
            return;
          }
          // 从返回缓冲区解出批量提交所需的标识。
          ret = cls_2pc_queue_reserve_result(obl, reservation_id);
          // 无法取得标识时退出，未提交的预留只能等待后续清理。
          if (ret < 0) {
            ldpp_dout(this, 1) << "ERROR: failed to parse reservation id for migration. error: " << ret << dendl;
            return;
          }

          op = librados::ObjectWriteOperation();
          // 将转换后的通知作为一批重新写入队尾。
          cls_2pc_queue_commit(op, migration_vector, reservation_id);
          // 等待存储端完成迁移提交，再继续消费。
          ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), yield);
          reservation_id = cls_2pc_reservation::NO_ID;
          // 提交失败只记录，未在这里重试或恢复原条目。
          if (ret < 0) {
            ldpp_dout(this, 1) << "ERROR: failed to commit reservation to queue: " << queue_name << ". error: " << ret << dendl;
          }
        }
      }

      // updating perfcounters with topic stats
      uint64_t entries_size;
      uint32_t entries_number;
      const auto ret = cls_2pc_queue_get_topic_stats(rados_ioctx, queue_name, entries_number, entries_size);
      if (ret < 0) {
        ldpp_dout(this, 1) << "ERROR: topic stats for topic: " << queue_name << ". error: " << ret << dendl;
      } else {
        queue_counters_container.set(l_rgw_persistent_topic_len, entries_number);
        queue_counters_container.set(l_rgw_persistent_topic_size, entries_size);
      }
    }
    ldpp_dout(this, 5) << "INFO: manager stopped. done processing for queue: " << queue_name << dendl;
  }

  // lits of owned queues
  // 记录本地已启动消费的分片，租约归属仍由存储端裁定。
  using owned_queues_t = std::unordered_set<std::string>;

  // process all queues
  // find which of the queues is owned by this daemon and process it
  // 周期扫描共享目录，为每个分片尝试取得或续期独占租约。
  void process_queues(boost::asio::yield_context yield) {
    // 目录或加锁出错后允许提前再扫，本循环没有将标志复位。
    auto has_error = false;
    // 用本地集合区分首次启动和已有消费者续租。
    owned_queues_t owned_queues;
    // 统计已进入且尚未完成解锁收尾的消费协程。
    size_t processed_queue_count = 0;

    // 消费协程结束后把分片名交回扫描协程统一移除。
    std::vector<std::string> queue_gc;
    // 只保护待移除名单的追加和清空，跨网关排他依赖分片租约。
    std::mutex queue_gc_lock;
    auto& rados_ioctx = rados_store->getRados()->get_notif_pool_ctx();
    // 零时刻让管理器启动后立即扫描。
    auto next_check_time = ceph::coarse_real_clock::zero();
    while (!shutdown) {
      // both the refresh period and the ownership timeout are derived from the
      // same read, so the renewal cadence always stays shorter than the lock
      // duration, even if the option is changed at runtime
      // 每轮重读以秒计的所有权刷新周期。
      const auto queues_update_period = std::chrono::seconds(
          cct->_conf.get_val<uint64_t>("rgw_topic_ownership_update_period"));
      // 租期取同一刷新周期的三倍，停止续租后其他网关可在到期后接管。
      const utime_t failover_time = utime_t(queues_update_period*3);
      // check if queue list needs to be refreshed
      // 到期先排定下一轮扫描，再执行可能挂起的目录读取。
      if (ceph::coarse_real_clock::now() > next_check_time) {
        next_check_time = ceph::coarse_real_clock::now() + queues_update_period;
        const auto tp = ceph::coarse_real_time::clock::to_time_t(next_check_time);
        ldpp_dout(this, 20) << "INFO: processing queue list. next queues processing will happen at: " << std::ctime(&tp) << dendl;
      } else {
        // short sleep duration to prevent busy wait when refreshing queue list
        // or retrying after error
        // 尚未到期时先让出一秒，出现过错误则允许提前重扫。
        async_sleep(yield, queues_update_retry);
        if (!has_error) {
          // in case of error we will retry
          continue;
        }
      }

      queues_t queues;
      // 每次重建目录快照，发现新增分片并为已有分片续租。
      auto ret = read_queue_list(queues, yield);
      // 目录读取失败时放弃本轮，保留已有消费任务。
      if (ret < 0) {
        has_error = true;
        continue;
      }

      // 各分片独立竞争租约，一个分片被占用不妨碍处理其余分片。
      for (const auto& queue_name : queues) {
        // try to lock the queue to check if it is owned by this rgw
        // or if ownership needs to be taken
        librados::ObjectWriteOperation op;
        // 目录读取后队列可能已删，要求分片仍存在才能加锁。
        op.assert_exists();
        // 以管理器标识申请可续期的独占锁，锁名由分片名派生。
        rados::cls::lock::lock(&op, queue_name+"_lock",
              ClsLockType::EXCLUSIVE,
              lock_cookie,
              "" /*no tag*/,
              lock_description,
              failover_time,
              LOCK_FLAG_MAY_RENEW);

        // 只有存储端确认取得或续期成功才更新本地调度状态。
        ret = rgw_rados_operate(this, rados_ioctx, queue_name, std::move(op), yield);
        // 已被其他网关持有是正常竞争，本轮跳过。
        if (ret == -EBUSY) {
          // lock is already taken by another RGW
          ldpp_dout(this, 20) << "INFO: queue: " << queue_name << " owned (locked) by another daemon" << dendl;
          // if queue was owned by this RGW, processing should be stopped, queue would be deleted from list afterwards
          continue;
        }
        // 目录残留或并发删除时不重建分片。
        if (ret == -ENOENT) {
          // queue is deleted - processing will stop the next time we try to read from the queue
          ldpp_dout(this, 10) << "INFO: queue: " << queue_name << " should not be locked - already deleted" << dendl;
          continue;
        }
        // 其他抢锁错误要求提前重新检查目录。
        if (ret < 0) {
          // failed to lock for another reason, continue to process other queues
          ldpp_dout(this, 1) << "ERROR: failed to lock queue: " << queue_name << ". error: " << ret << dendl;
          has_error = true;
          continue;
        }
        // add queue to list of owned queues
        // 仅首次加入本地集合时启动消费协程，续租不重复派发。
        if (owned_queues.insert(queue_name).second) {
          ldpp_dout(this, 10) << "INFO: queue: " << queue_name << " now owned (locked) by this daemon" << dendl;
          // start processing this queue
          // 复制分片名，退出时仍需借用扫描协程的回收名单和计数。
          boost::asio::spawn(make_strand(io_context), std::allocator_arg, make_stack_allocator(),
                             [this, &queue_gc, &queue_gc_lock, queue_name, &processed_queue_count](boost::asio::yield_context yield) {
            // 进入消费后计入停机等待范围，直到解锁尝试结束。
            ++processed_queue_count;
            // 持续从该分片读取，直到停机、删队、失锁或不可继续的错误。
            process_queue(queue_name, yield);
            // if queue processing ended, it means that the queue was removed or not owned anymore
            // 消费返回后尝试主动放锁，避免正常退出仍等待整个租期。
            const auto ret = unlock_queue(queue_name, yield);
            // 解锁失败仍回收本地登记，未续期的锁可自然过期。
            if (ret < 0) {
              ldpp_dout(this, 5) << "WARNING: failed to unlock queue: " << queue_name << " with error: " <<
                ret << " (ownership would still move if not renewed)" << dendl;
            } else {
              ldpp_dout(this, 10) << "INFO: queue: " << queue_name << " not locked (ownership can move)" << dendl;
            }
            // mark it for deletion
            // 等待解锁结束才取得本地互斥锁，避免持锁跨协程等待。
            std::lock_guard lock_guard(queue_gc_lock);
            // 把退出的分片交给扫描端回收，再减少在途计数。
            queue_gc.push_back(queue_name);
            --processed_queue_count;
            ldpp_dout(this, 10) << "INFO: queue: " << queue_name << " marked for removal" << dendl;
          }, [] (std::exception_ptr eptr) {
            if (eptr) std::rethrow_exception(eptr);
          });
        } else {
          ldpp_dout(this, 20) << "INFO: queue: " << queue_name << " ownership (lock) renewed" << dendl;
        }
      }
      // erase all queue that were deleted
      {
        // 与退出协程追加名单使用同一把锁，避免清空时遗漏新登记。
        std::lock_guard lock_guard(queue_gc_lock);
        // 逐个丢弃已退出分片的重试状态和本地占用记录。
        std::for_each(queue_gc.begin(), queue_gc.end(), [this, &owned_queues](const std::string& queue_name) {
          topics_persistency_tracker.erase(queue_name);
          // 移除后下次抢锁成功可重新启动消费者。
          owned_queues.erase(queue_name);
          ldpp_dout(this, 10) << "INFO: queue: " << queue_name << " was removed" << dendl;
        });
        // 扫描和清空都在锁内完成，离开作用域后允许继续追加。
        queue_gc.clear();
      }
    }
    // 停止扫描后等待已运行的分片协程退出，保留它们借用的栈变量。
    while (processed_queue_count > 0) {
      ldpp_dout(this, 20) << "INFO: manager stopped. " << processed_queue_count << " queues are still being processed" << dendl;
      // 等待期间让其他协程完成发送和解锁。
      async_sleep(yield, queues_update_retry);
    }
    ldpp_dout(this, 5) << "INFO: manager stopped. done processing all queues" << dendl;
  }

public:

  // 默认析构不主动停止线程，关闭入口先调用停止方法。
  ~Manager() = default;

  // 请求各循环退出，并为事件循环自然结束留出等待时间。
  void stop() {
    ldpp_dout(this, 5) << "INFO: manager received stop signal. shutting down..." << dendl;
    // 先发停止信号，再释放保持事件循环存活的工作守卫。
    shutdown = true;
    work_guard.reset();
    // 仅在工作线程可等待时进入收尾。
    if (worker.joinable()) {
      // try graceful shutdown first
      // 由异步任务等待线程退出，使当前调用方可检查超时。
      auto future = std::async(std::launch::async, [this]() {worker.join();});
      // 等待两秒仍未结束时走强制停止分支。
      if (future.wait_for(queues_update_retry*2) == std::future_status::timeout) {
        // force stop if graceful shutdown takes too long
        // 事件循环尚在运行时停止调度，未完成的协程可能未走正常解锁路径。
        if (!io_context.stopped()) {
          ldpp_dout(this, 5) << "INFO: force shutdown of manager" << dendl;
          io_context.stop();
        }
        // 超时分支再次等待同一线程，此处没有先等待上面的异步任务结束。
        worker.join();
      }
    }
    ldpp_dout(this, 5) << "INFO: manager shutdown ended" << dendl;
  }

  // 先登记扫描协程，再启动执行整个通知事件循环的线程。
  void init() {
    // 管理协程负责发现分片，启动时无需预先取得租约。
    boost::asio::spawn(make_strand(io_context), std::allocator_arg, make_stack_allocator(),
        [this](boost::asio::yield_context yield) {
          process_queues(yield);
        }, [] (std::exception_ptr eptr) {
          if (eptr) std::rethrow_exception(eptr);
        });

    // start the worker threads to do the actual queue processing
    // 本管理器只启动一个运行事件循环的工作线程。
    worker = std::thread([this]() {
      ceph_pthread_setname("notif-worker");
      try {
        ldpp_dout(this, 10) << "INFO: notification worker started" << dendl;
        // 各协程在此线程上交替运行，等待网络时可切换到其他分片。
        io_context.run();
        ldpp_dout(this, 10) << "INFO: notification worker ended" << dendl;
      // 工作线程异常会重新抛出，此处没有自动重启循环。
      } catch (const std::exception& err) {
        ldpp_dout(this, 1) << "ERROR: notification worker failed with error: " << err.what() << dendl;
        throw err;
      }
    });
    ldpp_dout(this, 10) << "INfO: started notification manager" << dendl;
  }

  // 为本管理器生成持锁身份，绑定站点和存储服务。
  Manager(CephContext* _cct, rgw::sal::RadosStore* store, const SiteConfig& site) :
    cct(_cct),
    // 随机标识用于存储端核对持锁者，描述字段另记进程名。
    lock_cookie(gen_rand_alphanumeric(cct, COOKIE_LEN)),
    lock_description(cct->_conf->name.to_str()),
    // 启动前创建工作守卫，直到停止入口释放。
    work_guard(boost::asio::make_work_guard(io_context)),
    site(site),
    rados_store(store)
    {}
};

// 进程内由一个管理器统一调度各持久通知分片。
std::unique_ptr<Manager> s_manager;

// 每个新分片的容量按十进制一亿二千八百万字节初始化。
constexpr size_t MAX_QUEUE_SIZE = 128*1000*1000; // 128MB

// 初始化推送端点和后台管理器，返回时尚未保证取得任何分片租约。
bool init(const DoutPrefixProvider* dpp, rgw::sal::RadosStore* store,
          const SiteConfig& site) {
  // 已有实例时拒绝重复启动工作线程。
  if (s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to init notification manager: already exists" << dendl;
    return false;
  }
  // 端点初始化失败时不启动队列消费。
  if (!RGWPubSubEndpoint::init_all(dpp->get_cct())) {
    return false;
  }
  // TODO: take conf from CephContext
  // 保存管理器实例后再启动捕获其地址的协程。
  s_manager = std::make_unique<Manager>(dpp->get_cct(), store, site);
  s_manager->init();
  return true;
}

// 依次关闭端点、停止管理器并释放进程内实例。
void shutdown() {
  // 尚未初始化或已关闭时无需重复清理。
  if (!s_manager) return;
  // 先关闭推送端点，再通知队列管理器停止。
  RGWPubSubEndpoint::shutdown_all();
  s_manager->stop();
  // 在线程收尾后释放管理器持有的事件循环和状态。
  s_manager.reset();
}

// 先初始化独立队列对象，再将其名字登记到共享目录。
int add_persistent_topic(const DoutPrefixProvider* dpp, librados::IoCtx& rados_ioctx,
                         const std::string& topic_queue, optional_yield y)
{
  // 队列与目录共用对象命名空间，必须拒绝保留名。
  if (topic_queue == Q_LIST_OBJECT_NAME) {
    ldpp_dout(dpp, 1) << "ERROR: topic name cannot be: " << Q_LIST_OBJECT_NAME << " (conflict with queue list object name)" << dendl;
    return -EINVAL;
  }
  librados::ObjectWriteOperation op;
  // 独占创建与两阶段队列初始化在同一次对象写中执行。
  op.create(true);
  cls_2pc_queue_init(op, topic_queue, MAX_QUEUE_SIZE);
  // 等初始化结果后才允许向其他网关公布分片名。
  auto ret = rgw_rados_operate(dpp, rados_ioctx, topic_queue, std::move(op), y);
  // 已存在直接成功，不会修复此前登记失败留下的目录缺项。
  if (ret == -EEXIST) {
    // queue already exists - nothing to do
    ldpp_dout(dpp, 20) << "INFO: queue for topic: " << topic_queue << " already exists. nothing to do" << dendl;
    return 0;
  }
  // 创建失败时没有可供消费者访问的分片，停止登记。
  if (ret < 0) {
    // failed to create queue
    ldpp_dout(dpp, 1) << "ERROR: failed to create queue for topic: " << topic_queue << ". error: " << ret << dendl;
    return ret;
  }

  bufferlist empty_bl;
  // 目录只使用键保存分片名，值留空。
  std::map<std::string, bufferlist> new_topic{{topic_queue, empty_bl}};
  op = librados::ObjectWriteOperation();
  // 将分片名写入目录对象，和创建分片属于两次独立写入。
  op.omap_set(new_topic);
  ret = rgw_rados_operate(dpp, rados_ioctx, Q_LIST_OBJECT_NAME, std::move(op), y);
  // 登记失败直接返回，已创建的分片不会在这里回滚。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to add queue: " << topic_queue << " to queue list. error: " << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << "INFO: queue: " << topic_queue << " added to queue list"  << dendl;
  return 0;
}

// 先删除分片对象，再从网关共享目录移除该键。
int remove_persistent_topic(const DoutPrefixProvider* dpp, librados::IoCtx& rados_ioctx, const std::string& topic_queue, optional_yield y) {
  librados::ObjectWriteOperation op;
  // 直接删除整个分片，消费端下一次存在性检查可观察到删除。
  op.remove();
  auto ret = rgw_rados_operate(dpp, rados_ioctx, topic_queue, std::move(op), y);
  // 分片已不存在即返回成功，可能留下尚未移除的目录键。
  if (ret == -ENOENT) {
    // queue already removed - nothing to do
    ldpp_dout(dpp, 20) << "INFO: queue for topic: " << topic_queue << " already removed. nothing to do" << dendl;
    return 0;
  }
  // 其他删除错误保留目录记录供后续发现。
  if (ret < 0) {
    // failed to remove queue
    ldpp_dout(dpp, 1) << "ERROR: failed to remove queue for topic: " << topic_queue << ". error: " << ret << dendl;
    return ret;
  }

  std::set<std::string> topic_to_remove{{topic_queue}};
  op = librados::ObjectWriteOperation();
  // 单独删除目录键，不影响其他分片。
  op.omap_rm_keys(topic_to_remove);
  ret = rgw_rados_operate(dpp, rados_ioctx, Q_LIST_OBJECT_NAME, std::move(op), y);
  // 目录更新失败不会重建已删除的队列。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to remove queue: " << topic_queue << " from queue list. error: " << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << "INFO: queue: " << topic_queue << " removed from queue list"  << dendl;
  return 0;
}

// 选择能提供通知元数据的对象，必要时补读属性。
rgw::sal::Object* get_object_with_attributes(
  const reservation_t& res, rgw::sal::Object* obj) {
  // in case of copy obj, the tags and metadata are taken from source
  // 复制操作优先读显式源对象，其他操作使用传入对象。
  const auto src_obj = res.src_object ? res.src_object : obj;
  // 已有属性时直接复用，避免重复访问存储。
  if (src_obj->get_attrs().empty()) {
    // 读取前给尚未关联桶的对象补上通知上下文中的桶。
    if (!src_obj->get_bucket()) {
      src_obj->set_bucket(res.bucket);
    }
    // 沿用发布方协程读取属性，供标签和元数据过滤共享。
    const auto ret = src_obj->get_obj_attrs(res.yield, res.dpp);
    // 获取失败返回空指针，调用者仍可使用请求中的信息。
    if (ret < 0) {
      ldpp_dout(res.dpp, 20) << "failed to get attributes from object: " << 
        src_obj->get_key() << ". ret = " << ret << dendl;
      return nullptr;
    }
  }
  return src_obj;
}

// 仅把请求头中带用户元数据前缀的项插入通知缓存。
static inline void filter_amz_meta(meta_map_t& dest, const meta_map_t& src) {
  std::copy_if(src.cbegin(), src.cend(),
               std::inserter(dest, dest.end()),
               [](const auto& m) {
                 // 以字段名前缀筛选，其他请求头不进入事件。
                 return (boost::algorithm::starts_with(m.first, RGW_AMZ_META_PREFIX));
               });
}


// 从源对象扩展属性补齐通知元数据，已有同名请求值优先。
static inline void metadata_from_attributes(
  reservation_t& res, rgw::sal::Object* obj) {
  auto& metadata = res.x_meta_map;
  // 使用与标签提取相同的源对象选择规则。
  const auto src_obj = get_object_with_attributes(res, obj);
  // 未能读取时保留未获取标志，生成事件时仍可再试。
  if (!src_obj) {
    return;
  }
  // 成功取得属性即标记已读，即使其中没有用户元数据。
  res.metadata_fetched_from_attributes = true;
  // 扫描对象属性时只保留用户元数据命名空间。
  for (auto& attr : src_obj->get_attrs()) {
    if (boost::algorithm::starts_with(attr.first, RGW_ATTR_META_PREFIX)) {
      std::string_view key(attr.first);
      // 去掉内部属性前缀，保留外部元数据头名。
      key.remove_prefix(sizeof(RGW_ATTR_PREFIX)-1);
      // we want to pass a null terminated version
      // of the bufferlist, hence "to_str().c_str()"
      // 插入而不覆盖同名项，按字符串内容去掉末尾空字符。
      metadata.emplace(key, attr.second.to_str().c_str());
    }
  }
}

// 从对象属性解码标签，无法取得时保持输出不变。
static inline void tags_from_attributes(
  const reservation_t& res, rgw::sal::Object* obj, KeyMultiValueMap& tags) {
  // 复制事件可能需要从与目标不同的源对象取标签。
  const auto src_obj = get_object_with_attributes(res, obj);
  // 属性不可用时不阻断整条通知的构造。
  if (!src_obj) {
    return;
  }
  const auto& attrs = src_obj->get_attrs();
  const auto attr_iter = attrs.find(RGW_ATTR_TAGS);
  // 只有实际保存了标签属性才尝试解码。
  if (attr_iter != attrs.end()) {
    auto bliter = attr_iter->second.cbegin();
    RGWObjTags obj_tags;
    try {
      // 先解码到局部集合，成功后再替换输出。
      ::decode(obj_tags, bliter);
    // 损坏的标签不会把部分解码结果带入事件。
    } catch(buffer::error&) {
      // not able to decode tags
      return;
    }
    // 将完整标签集合交给过滤器或事件正文。
    tags = std::move(obj_tags.get_tags());
  }
}

// populate event from request
// 结合预留上下文和操作完成时传入的对象信息构造单条事件。
static inline void populate_event(reservation_t& res,
        rgw::sal::Object* obj,
        uint64_t size,
        const ceph::real_time& mtime, 
        const std::string& etag, 
        const std::string& version, 
        EventType event_type,
        rgw_pubsub_s3_event& event) {
  // 事件时间取调用方给出的时间，队列存活期另从入队时间计算。
  event.eventTime = mtime;
  event.eventName = to_event_string(event_type);
  // 将触发者、来源地址和请求标识关联到本次变更。
  event.userIdentity = res.user_id;    // user that triggered the change
  event.sourceIPAddress = res.source_ip;
  event.x_amz_request_id = res.req_id; // request ID of the original change
  // 记录产生事件的网关，后续投递可能由另一个网关执行。
  event.x_amz_id_2 = res.store->getRados()->host_id; // RGW on which the change was made
  // configurationId is filled from notification configuration
  // 桶所有者取自桶本身，可能与触发变更的用户不同。
  event.bucket_name = res.bucket->get_name();
  event.bucket_ownerIdentity = to_string(res.bucket->get_owner());
  // 以区域组的接口名称填充桶资源标识及事件区域。
  const auto region = res.store->get_zone()->get_zonegroup().get_api_name();
  rgw::ARN bucket_arn(res.bucket->get_key());
  bucket_arn.region = region; 
  event.bucket_arn = to_string(bucket_arn);
  // 显式对象名优先，与过滤和分片时的键选择保持一致。
  event.object_key = res.object_name ? *res.object_name : obj->get_name();
  // 对象字节数、实体标签和版本使用提交方传入的结果。
  event.object_size = size;
  event.object_etag = etag;
  event.object_versionId = version;
  event.awsRegion = region;
  // use timestamp as per key sequence id (hex encoded)
  // 另取当前时间生成事件序列值，不使用队列删除游标。
  const utime_t ts(real_clock::now());
  // 将时间对象的字节表示编码为十六进制序列值。
  boost::algorithm::hex((const char*)&ts, (const char*)&ts + sizeof(utime_t), 
          std::back_inserter(event.object_sequencer));
  // 用实体标签和本次时间生成事件标识。
  set_event_id(event.id, etag, ts);
  // 记录桶实例标识以区分同名桶。
  event.bucket_id = res.bucket->get_bucket_id();
  // pass meta data
  // 过滤阶段未取得属性时在此补读，已缓存的请求元数据仍保留。
  if (!res.metadata_fetched_from_attributes) {
    // either no metadata exist or no metadata filter was used
    metadata_from_attributes(res, obj);
  }
  // 事件持有元数据副本，异步入队无需继续借用请求。
  event.x_meta_map = res.x_meta_map;
  // pass tags
  // 请求标签缺失或为空才回查对象属性。
  if (!res.tagset ||
      (*res.tagset).get_tags().empty()) {
    // try to fetch the tags from the attributes
    tags_from_attributes(res, obj, event.tags);
  } else {
    // 非空请求标签直接用于事件正文。
    event.tags = (*res.tagset).get_tags();
  }
  // opaque data will be filled from topic configuration
}

// 先检查事件和对象键，只有规则需要时才读取元数据或标签。
static inline bool notification_match(reservation_t& res,
				      const rgw_pubsub_topic_filter& filter,
				      EventType event,
				      const RGWObjTags* req_tags) {
  // 未订阅该事件时无需访问对象属性。
  if (!match(filter.events, event)) { 
    return false;
  }
  const auto obj = res.object;
  // 键规则使用覆盖名称或对象名，失败即跳过此规则。
  if (!match(filter.s3_filter.key_filter, 
        res.object_name ? *res.object_name : obj->get_name())) {
    return false;
  }

  // 仅有元数据约束时才进行合并和匹配。
  if (!filter.s3_filter.metadata_filter.kv.empty()) {
    // metadata filter exists
    // 请求路径可取得请求头，生命周期路径没有请求状态。
    if (res.s) {
      filter_amz_meta(res.x_meta_map, res.s->info.x_meta_map);
    }
    // 从对象补齐请求中没有的用户元数据。
    metadata_from_attributes(res, obj);
    // 合并后的元数据仍不满足条件就跳过本次匹配。
    if (!match(filter.s3_filter.metadata_filter, res.x_meta_map)) {
      return false;
    }
  }

  // 无标签条件时不必读取或解码对象标签。
  if (!filter.s3_filter.tag_filter.kv.empty()) {
    // tag filter exists
    // 显式传入的标签优先，即使集合为空也不改查存量属性。
    if (req_tags) {
      // tags in the request
      if (!match(filter.s3_filter.tag_filter, req_tags->get_tags())) {
        return false;
      }
    } else if (res.tagset && !(*res.tagset).get_tags().empty()) {
      // tags were cached in req_state
      // 没有显式标签时尝试预留上下文中的非空请求标签。
      if (!match(filter.s3_filter.tag_filter, (*res.tagset).get_tags())) {
        return false;
      }
    } else {
      // try to fetch tags from the attributes
      KeyMultiValueMap tags;
      // 两种请求来源都不可用时才读取对象上已有的标签。
      tags_from_attributes(res, obj, tags);
      // 属性不可读时仍以当前集合参与匹配。
      if (!match(filter.s3_filter.tag_filter, tags)) {
        return false;
      }
    }
  }

  // 所有已配置条件均通过后，发布方才为该事件选择目的地。
  return true;
}


// 按桶名和对象键选择主题分片，保持同一路由输入的一致性。
static inline uint64_t get_target_shard(const DoutPrefixProvider* dpp, const std::string& bucket_name, const std::string& object_key, const uint64_t num_shards) {
  std::hash<std::string> hash_fn; 
  // 路由键不包含版本号或事件类型。
  std::string hash_key = fmt::format("{}:{}", bucket_name, object_key);
  size_t hash = hash_fn(hash_key); 
  ldpp_dout(dpp, 20) << "INFO: Hash Value (hash) is:  " << hash << ". Hash Key: " << bucket_name << ":" << object_key << dendl; 
  // 分片数须非零，取模得到从零开始的下标。
  return hash % num_shards; 
}

// 零号分片沿用基础队列名，其他分片追加点号和序号。
static inline std::string get_shard_name(const std::string& topic_name, const uint64_t& shard_id) {
  return (shard_id == 0) ? topic_name : fmt::format("{}.{}", topic_name, shard_id);
}

// 为每个匹配的规则和事件保存投递参数，持久目标还需预占队列空间。
int publish_reserve(const DoutPrefixProvider* dpp,
                    const SiteConfig& site,
                    const EventTypeList& event_types,
                    reservation_t& res,
                    const RGWObjTags* req_tags) {
  rgw_pubsub_bucket_topics bucket_topics;
  // 所有区域组都支持新版且租户旧主题记录不存在时才走新路径。
  if (all_zonegroups_support(site, zone_features::notification_v2) &&
      res.store->stat_topics_v1(res.user_tenant, res.yield, res.dpp) == -ENOENT) {
    // 从桶通知属性读取规则，读错时终止本次预留。
    auto ret = get_bucket_notifications(dpp, res.bucket, bucket_topics);
    if (ret < 0) {
      return ret;
    }
  } else {
    // 仍需兼容旧主题时按租户构造发布订阅接口。
    const RGWPubSub ps(res.store, res.user_tenant, site);
    const RGWPubSub::Bucket ps_bucket(ps, res.bucket);
    // 取得该桶关联的主题和过滤器，失败直接传给调用方。
    auto rc = ps_bucket.get_topics(res.dpp, bucket_topics, res.yield);
    if (rc < 0) {
      // failed to fetch bucket topics
      return rc;
    }
  }
  // 每条桶通知规则都可独立产生投递，不能在首次命中后停止。
  for (auto& bucket_topic : bucket_topics.topics) {
    rgw_pubsub_topic_filter& topic_filter = bucket_topic.second;
    rgw_pubsub_topic& topic_cfg = topic_filter.topic;
    // 生命周期操作可能同时提供多个事件类型，逐个匹配。
    for (auto& event_type : event_types) {
      // 未命中的组合不读取最新主题，也不占队列空间。
      if (!notification_match(res, topic_filter, event_type, req_tags)) {
        // notification does not apply to req_state
        continue;
      }
      ldpp_dout(res.dpp, 20)
          << "INFO: notification: '" << topic_filter.s3_id << "' on topic: '"
          << topic_cfg.dest.arn_topic << "' and bucket: '"
          << res.bucket->get_name() << "' (unique topic: '" << topic_cfg.name
          << "') apply to event of type: '" << to_string(event_type) << "'"
          << dendl;

      // reload the topic in case it changed since the notification was added
      // 主题可能归用户或账户所有，按所有者选择查询命名空间。
      const std::string& topic_tenant = std::visit(fu2::overload(
          [] (const rgw_user& u) -> std::string { return u.tenant; },
          [] (const rgw_account_id& a) -> std::string { return a; }
          ), topic_cfg.owner);
      // 使用主题所属租户查询，允许桶与主题的所有者不同。
      const RGWPubSub ps(res.store, topic_tenant, site);
      // 用最新主题更新桶规则中保存的配置。
      int ret = ps.get_topic(res.dpp, topic_cfg.dest.arn_topic,
                             topic_cfg, res.yield, nullptr);
      // 查询失败时区分主题已删除和暂时无法刷新。
      if (ret < 0) {
        ldpp_dout(res.dpp, 1)
            << "INFO: failed to load topic: " << topic_cfg.dest.arn_topic
            << ". error: " << ret
            << " while reserving persistent notification event" << dendl;
        // 已明确删除的主题跳过，其他错误仍沿用桶中保存的配置。
        if (ret == -ENOENT) {
          // either the topic is deleted but the corresponding notification
          // still exist or in v2 mode the notification could have synced first
          // but topic is not synced yet.
          continue;
        }
        ldpp_dout(res.dpp, 1)
            << "WARN: Using the stored topic from bucket notification struct."
            << dendl;
      }

      // 直接推送没有队列预留，保留无标识和默认分片值。
      cls_2pc_reservation::id_t res_id = cls_2pc_reservation::NO_ID;
      uint64_t target_shard = 0; 
      // 只有持久投递才在操作完成前申请队列容量。
      if (topic_cfg.dest.persistent) {
        // TODO: take default reservation size from conf
        // 先为单条事件预留四千零九十六字节，编码后再检查是否足够。
        constexpr auto DEFAULT_RESERVATION = 4 * 1024U;  // 4K
        res.size = DEFAULT_RESERVATION;
        librados::ObjectWriteOperation op;
        bufferlist obl;
        int rval;
        // 用与规则匹配相同的桶和对象名称选择目标分片。
        const std::string bucket_name = res.bucket->get_name(); 
        const std::string object_key = res.object_name ? *res.object_name : res.object->get_name();
        const uint64_t num_shards = topic_cfg.dest.num_shards; 
        // 按当前主题分片数取模，随后把结果保存在预留项中。
        target_shard = get_target_shard(
            dpp, bucket_name, object_key, num_shards); 
        // 将路由下标转换为通知池中的实际分片对象名。
        const auto shard_name = get_shard_name(topic_cfg.dest.persistent_queue, target_shard);
        ldpp_dout(res.dpp, 1) << "INFO: target_shard: " << shard_name << dendl;       
        // 只申请一条记录的空间，尚未把可投递事件写入队列。
        cls_2pc_queue_reserve(op, res.size, 1, &obl, &rval);
        // 请求存储端返回写操作结果向量，以便取得预留标识。
        auto ret = rgw_rados_operate(
            res.dpp, res.store->getRados()->get_notif_pool_ctx(), shard_name,
            std::move(op), res.yield, librados::OPERATION_RETURNVEC);
        // 当前目标预留失败会中止遍历，先前预留仍由上下文持有。
        if (ret < 0) {
          ldpp_dout(res.dpp, 1)
              << "ERROR: failed to reserve notification on queue: "
              << shard_name << ". error: " << ret << dendl;
          // if no space is left in queue we ask client to slow down
          // 将分片空间不足映射为限流，保留其他错误码。
          return (ret == -ENOSPC) ? -ERR_RATE_LIMITED : ret;
        }
        // 从返回缓冲区提取本分片的预留标识。
        ret = cls_2pc_queue_reserve_result(obl, res_id);
        // 无法解析时尚未登记此项，后台过期清理可回收遗留空间。
        if (ret < 0) {
          ldpp_dout(res.dpp, 1)
              << "ERROR: failed to parse reservation id. error: " << ret
              << dendl;
          return ret;
        }
      }

      // 保存配置快照、事件类型和分片号，确保提交与撤销找回原位置。
      res.topics.emplace_back(topic_filter.s3_id, topic_cfg, res_id, event_type, target_shard);
    }
  }
  return 0;
}

// 逐项发布已匹配的通知，已提交的目标不会因后续目标失败而回滚。
int publish_commit(rgw::sal::Object* obj,
		   uint64_t size,
		   const ceph::real_time& mtime,
		   const std::string& etag,
		   const std::string& version,
		   reservation_t& res,
		   const DoutPrefixProvider* dpp)
{
  // 每条匹配记录单独构造事件，失败会提前结束后续发布。
  for (auto& topic : res.topics) {
    // 已交出或释放预留的持久目标不能再次提交。
    if (topic.cfg.dest.persistent &&
	topic.res_id == cls_2pc_reservation::NO_ID) {
      // nothing to commit or already committed/aborted
      continue;
    }
    event_entry_t event_entry;
    // 用操作结果补全本条事件的对象信息和身份信息。
    populate_event(res, obj, size, mtime, etag, version, topic.event_type,
                   event_entry.event);
    // 写入命中的桶规则标识和主题附加数据。
    event_entry.event.configurationId = topic.configurationId;
    event_entry.event.opaque_data = topic.cfg.opaque_data;
    // 持久路径先把事件和后备配置一起编码。
    if (topic.cfg.dest.persistent) { 
      // 保存端点及其参数，消费时主题查询失败仍有后备值。
      event_entry.push_endpoint = std::move(topic.cfg.dest.push_endpoint);
      event_entry.push_endpoint_args =
	std::move(topic.cfg.dest.push_endpoint_args);
      event_entry.arn_topic = topic.cfg.dest.arn_topic;
      // 队列存活期从此处取时，和对象修改时间彼此独立。
      event_entry.creation_time = ceph::coarse_real_clock::now();
      // 缓存投递策略，消费时可由最新主题配置替换。
      event_entry.time_to_live = topic.cfg.dest.time_to_live;
      event_entry.max_retries = topic.cfg.dest.max_retries;
      event_entry.retry_sleep_duration = topic.cfg.dest.retry_sleep_duration;
      bufferlist bl;
      // 编码后的实际长度包含事件正文和端点信息。
      encode(event_entry, bl);
      // 使用预留时确定的分片，不能按当前配置重新取模。
      uint64_t target_shard = topic.shard_id;
      const auto shard_name = get_shard_name(topic.cfg.dest.persistent_queue, target_shard);  
      ldpp_dout(res.dpp, 1) << "INFO: target_shard: " << shard_name << dendl;   
      // 存储端拒绝超出预留长度的提交，超长时先撤销再重新申请。
      if (bl.length() > res.size) {
        // try to make a larger reservation, fail only if this is not possible
        ldpp_dout(dpp, 5) << "WARNING: committed size: " << bl.length()
			  << " exceeded reserved size: " << res.size
			  <<
          " . trying to make a larger reservation on queue:" << shard_name
			  << dendl;
        // first cancel the existing reservation
        librados::ObjectWriteOperation op;
        // 在原分片撤销旧标识，腾出先前预占的空间。
        cls_2pc_queue_abort(op, topic.res_id);
        auto ret = rgw_rados_operate(
	  dpp, res.store->getRados()->get_notif_pool_ctx(),
	  shard_name, std::move(op),
	  res.yield);
        // 撤销失败则停止扩容，原标识仍留给析构清理。
        if (ret < 0) {
          ldpp_dout(dpp, 1) << "ERROR: failed to abort reservation: "
			    << topic.res_id << 
            " when trying to make a larger reservation on queue: " << shard_name
			    << ". error: " << ret << dendl;
          return ret;
        }
        // now try to make a bigger one
	buffer::list obl;
        int rval;
        op = librados::ObjectWriteOperation();
        // 重新申请完整编码长度，旧预留与新预留之间没有原子替换。
        cls_2pc_queue_reserve(op, bl.length(), 1, &obl, &rval);
        ret = rgw_rados_operate(
	  dpp, res.store->getRados()->get_notif_pool_ctx(),
          shard_name, std::move(op), res.yield, librados::OPERATION_RETURNVEC);
        // 重新预留失败时旧空间已释放，当前事件尚未入队。
        if (ret < 0) {
          ldpp_dout(dpp, 1) << "ERROR: failed to reserve extra space on queue: "
			    << shard_name
			    << ". error: " << ret << dendl;
          // 空间不足仍按限流返回。
          return (ret == -ENOSPC) ? -ERR_RATE_LIMITED : ret;
        }
        // 只有成功解出新标识后才可提交扩大后的记录。
        ret = cls_2pc_queue_reserve_result(obl, topic.res_id);
        // 解析失败直接退出，本次新预留可能需要等待过期回收。
        if (ret < 0) {
          ldpp_dout(dpp, 1) << "ERROR: failed to parse reservation id for "
	    "extra space. error: " << ret << dendl;
          return ret;
        }
      }
      // 将单条编码结果交给支持批量提交的队列接口。
      std::vector<buffer::list> bl_data_vec{std::move(bl)};
      librados::ObjectWriteOperation op;
      // 把预留标识及事件数据封装进同一个对象写操作。
      cls_2pc_queue_commit(op, bl_data_vec, topic.res_id);
      // 在异步提交前即清空本地标识，提交启动失败时析构也会跳过此项。
      topic.res_id = cls_2pc_reservation::NO_ID;
      // 完成回调仅需分片名和网关上下文，可独立于请求生存。
      auto pcc_arg = make_unique<PublishCommitCompleteArg>(shard_name, dpp->get_cct());
      // 注册完成回调，启动结果明确前仍由局部智能指针管理参数。
      aio_completion_ptr completion{librados::Rados::aio_create_completion(pcc_arg.get(), publish_commit_completion)};
      auto& io_ctx = res.store->getRados()->get_notif_pool_ctx();
      // 此处只判断能否提交异步写，失败时局部参数自动释放。
      if (const int ret = io_ctx.aio_operate(shard_name, completion.get(), &op); ret < 0) {
        ldpp_dout(dpp, 1) << "ERROR: failed to commit reservation to queue: "
                          << shard_name << ". error: " << ret << dendl;
        return ret;
      }
      // args will be released inside the callback
      // 提交成功后由完成回调释放参数，发布方不等待入队或端点送达。
      pcc_arg.release();
    } else {
      try {
        // TODO add endpoint LRU cache
        // 非持久目标直接按主题配置创建推送端点。
        const auto push_endpoint = RGWPubSubEndpoint::create(
	  topic.cfg.dest.push_endpoint,
	  topic.cfg.dest.arn_topic,
	  RGWHTTPArgs(topic.cfg.dest.push_endpoint_args, dpp),
	  dpp->get_cct());
        ldpp_dout(res.dpp, 20) << "INFO: push endpoint created for topic: "
			       << topic.cfg.dest.arn_topic << dendl;
        // 在当前调用中等待端点发送结果，不经过后台队列。
        const auto ret = push_endpoint->send(dpp, event_entry.event, res.yield);
        // 发送失败直接终止后续主题发布，前面已发送的事件不撤回。
        if (ret < 0) {
          ldpp_dout(dpp, 1)
              << "ERROR: failed to push sync notification event with error: "
              << ret << " for event with " << event_entry << dendl;
          if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
          return ret;
        }
        if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_ok);
      // 端点配置异常转为无效参数错误。
      } catch (const RGWPubSubEndpoint::configuration_error& e) {
        ldpp_dout(dpp, 1) << "ERROR: failed to create push endpoint for sync "
                             "notification event  with  error: "
                          << e.what() << " event with " << event_entry << dendl;
        if (perfcounter) perfcounter->inc(l_rgw_pubsub_push_failed);
        return -EINVAL;
      }
    }
  }
  // 持久路径到这里只确认异步写已提交，最终结果由回调检查。
  return 0;
}

// 撤销上下文仍持有的持久预留，不撤回已提交的通知。
int publish_abort(reservation_t& res) {
  // 逐项清理，之前成功释放的项可在再次调用时跳过。
  for (auto& topic : res.topics) {
    // 直接投递或已经清空标识的目标没有可撤销的预留。
    if (!topic.cfg.dest.persistent ||
	topic.res_id == cls_2pc_reservation::NO_ID) {
      // nothing to abort or already committed/aborted
      continue;
    }
    // 使用原分片号和配置快照定位预留所在队列。
    uint64_t target_shard = topic.shard_id;   
    const auto shard_name = get_shard_name(topic.cfg.dest.persistent_queue, target_shard);   
    ldpp_dout(res.dpp, 1) << "INFO: target_shard: " << shard_name << dendl;
    librados::ObjectWriteOperation op;
    // 按该队列内的标识释放空间。
    cls_2pc_queue_abort(op, topic.res_id);
    // 等待存储端确认撤销，再决定能否清空本地标识。
    const auto ret = rgw_rados_operate(
      res.dpp, res.store->getRados()->get_notif_pool_ctx(),
      shard_name, std::move(op), res.yield);
    // 首个错误即返回，本项和后续未清理项仍保有原标识。
    if (ret < 0) {
      ldpp_dout(res.dpp, 1) << "ERROR: failed to abort reservation: "
			    << topic.res_id <<
        " from queue: " << shard_name << ". error: " << ret << dendl;
      return ret;
    }
    // 成功释放后防止析构再次撤销同一记录。
    topic.res_id = cls_2pc_reservation::NO_ID;
  }
  return 0;
}

int get_persistent_queue_stats(const DoutPrefixProvider *dpp, librados::IoCtx &rados_ioctx,
                               ShardNamesView shards, rgw_topic_stats &stats, optional_yield y)
{
  // TODO: use optional_yield instead calling rados_ioctx.operate() synchronously
  cls_2pc_reservations reservations;
  uint32_t shard_entries; 
  uint64_t shard_size;

  stats.queue_reservations = 0; 
  stats.queue_size = 0; 
  stats.queue_entries = 0; 
  stats.shard_owners.clear();
  for(const auto& shard_name: shards){
    auto ret = cls_2pc_queue_list_reservations(rados_ioctx, shard_name, reservations);
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to read shard: "<< shard_name << "'s list reservation: " << ret << dendl;
      return ret;
    }
    stats.queue_reservations += reservations.size();
    shard_entries = 0; 
    shard_size = 0; 
    ret = cls_2pc_queue_get_topic_stats(rados_ioctx, shard_name, shard_entries, shard_size);
    stats.queue_size += shard_size; 
    stats.queue_entries += shard_entries;
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to get the size or number of entries for queue shard: " << shard_name << ret << dendl;
      return ret;
    }

    // the owner of the shard is the holder of its lock. a shard which is not
    // owned by any gateway has no locker, and is reported without an owner
    rgw_topic_shard_owner owner;
    owner.shard_name = shard_name;
    std::map<rados::cls::lock::locker_id_t, rados::cls::lock::locker_info_t> lockers;
    ClsLockType lock_type = ClsLockType::NONE;
    std::string tag;
    ret = rados::cls::lock::get_lock_info(&rados_ioctx, shard_name,
                                          shard_name + "_lock", &lockers,
                                          &lock_type, &tag);
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to get lock info for queue shard: " << shard_name << ". error: " << ret << dendl;
      return ret;
    }
    if (!lockers.empty()) {
      // the lock is exclusive, so there is at most one locker
      const auto& info = lockers.begin()->second;
      owner.lock = rgw_topic_shard_lock{info.description,
                                        info.addr.get_legacy_str(),
                                        info.expiration};
    }
    stats.shard_owners.push_back(std::move(owner));
  }
  return 0;
}

// 从前台请求借用对象和标签，复制后续生成事件所需的身份信息。
reservation_t::reservation_t(const DoutPrefixProvider* _dpp,
			     rgw::sal::RadosStore* _store,
			     const req_state* _s,
			     rgw::sal::Object* _object,
			     rgw::sal::Object* _src_object,
			     const std::string* _object_name,
			     optional_yield y) :
  // 请求状态本身用作日志上下文，初始尚无队列预留字节数。
  dpp(_s), store(_store), s(_s), size(0) /* XXX */,
  // 保留源对象和目标对象的区别，桶来自当前请求。
  object(_object), src_object(_src_object), bucket(_s->bucket.get()),
  // 可选名称覆盖对象自身的键，标签仍借用请求中的集合。
  object_name(_object_name),
  tagset(_s->tagset),
  // 尚未读取对象属性，身份、租户和事务号从请求复制。
  metadata_fetched_from_attributes(false),
  user_id(to_string(_s->owner.id)),
  user_tenant(_s->user->get_id().tenant),
  req_id(_s->trans_id),
  yield(y)
{
  // 先缓存请求中的用户元数据，后续对象属性只补缺项。
  filter_amz_meta(x_meta_map, _s->info.x_meta_map);
  // 请求环境提供来源地址时才将其写入通知上下文。
  if (auto i = _s->env.find("aws:SourceIp"); i != _s->env.end()) {
    source_ip = i->second;
  }
}

// 为生命周期等后台操作建立没有前台请求状态的通知上下文。
reservation_t::reservation_t(const DoutPrefixProvider* _dpp,
			     rgw::sal::RadosStore* _store,
			     rgw::sal::Object* _object,
			     rgw::sal::Object* _src_object,
			     rgw::sal::Bucket* _bucket,
			     const std::string& _user_id,
			     const std::string& _user_tenant,
			     const std::string& _req_id,
			     optional_yield y) :
    // 后台路径使用显式日志提供者，过滤时须跳过请求头访问。
    dpp(_dpp), store(_store), s(nullptr), size(0) /* XXX */,
    object(_object), src_object(_src_object), bucket(_bucket),
    // 不提供名称覆盖，路由和事件均取对象自身名称。
    object_name(nullptr),
    metadata_fetched_from_attributes(false),
    // 后台身份、租户和请求标识由任务入口指定。
    user_id(_user_id),
    user_tenant(_user_tenant),
    req_id(_req_id),
    yield(y)
{}

// 析构时尝试归还仍登记的预留，撤销错误不会传回原操作。
reservation_t::~reservation_t() {
  publish_abort(*this);
}

void rgw_topic_stats::dump(Formatter *f) const {
  f->open_object_section("Topic Stats");
  f->dump_int("Reservations", queue_reservations);
  f->dump_int("Size", queue_size);
  f->dump_int("Entries", queue_entries);
  f->open_array_section("Shards");
  for (const auto& shard : shard_owners) {
    f->open_object_section("Shard");
    f->dump_string("Name", shard.shard_name);
    if (shard.lock) {
      f->dump_string("Owner", shard.lock->owner);
      f->dump_string("Owner Address", shard.lock->owner_addr);
      f->dump_stream("Ownership Expiration") << shard.lock->expiration;
    }
    f->close_section();
  }
  f->close_section();
  f->close_section();
}

} // namespace rgw::notify
