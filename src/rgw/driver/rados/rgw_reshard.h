// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <vector>
#include <initializer_list>
#include <functional>
#include <iterator>
#include <algorithm>

#include <boost/intrusive/list.hpp>
#include <boost/asio/basic_waitable_timer.hpp>

#include "include/common_fwd.h"
#include "include/rados/librados.hpp"
#include "common/ceph_time.h"
#include "common/async/yield_context.h"
#include "cls/rgw/cls_rgw_types.h"
#include "cls/lock/cls_lock_client.h"

#include "rgw_common.h"
#include "common/fault_injector.h"


class RGWReshard;


class BucketReshardManager;
namespace rgw { namespace sal {
  class RadosStore;
} }

using ReshardFaultInjector = FaultInjector<std::string_view>;

// 在重分片池用对象级独占租约协调多个网关。
class RGWBucketReshardLock {
  // 本地续租判断使用单调时钟，不依赖墙上时间。
  using Clock = ceph::coarse_mono_clock;

  // 借用驱动访问重分片池和租期配置。
  rgw::sal::RadosStore* store;
  // 队列模式取队列片对象名，桶模式取桶实例键。
  const std::string lock_oid;
  // 临时对象只承载桶锁，保存任务的队列片须使用普通锁。
  const bool ephemeral;
  // 保存锁名、持有者标识和服务端续租要求。
  rados::cls::lock::Lock internal_lock;
  // 配置中的租期以秒为单位。
  std::chrono::seconds duration;

  // 记录最近一次成功获取或延长租约所采用的本地时间。
  Clock::time_point start_time;
  // 到达该时间就应尝试续租，不能用它证明服务端仍持锁。
  Clock::time_point renew_thresh;

  // 成功取锁或续租后才重置下一次检查时间。
  void reset_time(const Clock::time_point& now) {
    start_time = now;
    // 以半个租期作为阈值，整秒相除会舍去余数。
    renew_thresh = start_time + duration / 2;
  }

public:
  // 按显式对象名构造锁，供队列扫描选择非临时模式。
  RGWBucketReshardLock(rgw::sal::RadosStore* _store,
		       const std::string& reshard_lock_oid,
		       bool _ephemeral);
  // 从桶身份派生锁对象，使同一实例的迁移与恢复互斥。
  RGWBucketReshardLock(rgw::sal::RadosStore* _store,
		       const RGWBucketInfo& bucket_info,
		       bool _ephemeral) :
    RGWBucketReshardLock(_store, bucket_info.bucket.get_key(':'), _ephemeral)
  {}

  // 成功才可处理锁定范围内的任务，忙或其他错误均以负值返回。
  int lock(const DoutPrefixProvider *dpp);
  // 尝试释放原租约，失败只记录。
  void unlock();
  // 要求原租约仍然有效，失败时调用方应中止依赖该锁的操作。
  int renew(const Clock::time_point&);

  // 比较本地时间与续租阈值，本身不访问对象存储。
  bool should_renew(const Clock::time_point& now) const {
    return now >= renew_thresh;
  }
}; // class RGWBucketReshardLock

// 管理一个桶实例从准备新代、复制索引到切换日志布局的过程。
class RGWBucketReshard {
 public:
  // 续租检查与内部租约使用同类单调时钟。
  using Clock = ceph::coarse_mono_clock;

 private:
  // 借用驱动读写实例元数据和各代索引。
  rgw::sal::RadosStore *store;
  // 桶快照在发布目标、阶段切换和版本冲突重读时更新。
  RGWBucketInfo bucket_info;
  // 与实例信息配套保存属性，重试时一同刷新。
  std::map<std::string, bufferlist> bucket_attrs;

  // 以桶实例为粒度排斥并发迁移和取消。
  RGWBucketReshardLock reshard_lock;
  // 可选借用外层锁，只有非空才会在检查桶锁时一并续租。
  RGWBucketReshardLock* outer_reshard_lock;

  // using an initializer_list as an array in contiguous memory
  // allocated in at once
  // 排序候选表包含单片特例，超出表尾时允许使用非素数。
  static const std::initializer_list<uint16_t> reshard_primes;

  // 按目标布局计算写入器下标，分段上传元数据跟随主对象。
  int calc_target_shard(const RGWBucketInfo& bucket_info, const rgw_obj_key& key,
                        int& shard, const DoutPrefixProvider *dpp);
  // 按传入阶段扫描全量索引或增量，并在返回成功前等待写入完成。
  int reshard_process(const rgw::bucket_index_layout_generation& current,
                      int& max_entries,
                      BucketReshardManager& target_shards_mgr,
                      bool verbose_json_out,
                      std::ostream *out,
                      Formatter *formatter, rgw::BucketReshardState reshard_stage,
                      const DoutPrefixProvider *dpp, optional_yield y);

  // 按能力组织全量与增量阶段，阻塞模式只需复制一次。
  int do_reshard(const rgw::bucket_index_layout_generation& current,
                 const rgw::bucket_index_layout_generation& target,
                 int max_entries, bool support_logrecord,
                 bool verbose,
                 std::ostream *os,
		 Formatter *formatter,
                 ReshardFaultInjector& fault,
                 const DoutPrefixProvider *dpp, optional_yield y);
public:

  // pass nullptr for the final parameter if no outer reshard lock to
  // manage
  // 复制桶快照和属性，外层锁由调用者保持存活。
  RGWBucketReshard(rgw::sal::RadosStore* _store,
		   const RGWBucketInfo& _bucket_info,
		   const std::map<std::string, bufferlist>& _bucket_attrs,
		   RGWBucketReshardLock* _outer_reshard_lock);
  // 取得桶锁后执行迁移，传入队列时会在准备目标之前更新任务。
  int execute(int num_shards, ReshardFaultInjector& f,
              int max_op_entries, const cls_rgw_reshard_initiator initiator,
	      const DoutPrefixProvider *dpp, optional_yield y,
              bool verbose = false, std::ostream *out = nullptr,
              ceph::Formatter *formatter = nullptr,
	      RGWReshard *reshard_log = nullptr);
  // 查询分片上实际保存的迁移状态，与桶实例中的布局阶段分开。
  int get_status(const DoutPrefixProvider *dpp, optional_yield y,
                 std::list<cls_rgw_bucket_instance_entry> *status);
  // 取得桶锁后取消活动中的迁移，无活动阶段时返回参数错误。
  int cancel(const DoutPrefixProvider* dpp, optional_yield y);
  // 到期时先续可选外层锁，再续桶锁，任一步失败都会上报。
  int renew_lock_if_needed(const DoutPrefixProvider *dpp);

  // 对已有桶快照解封并撤销目标，调用者负责协调桶锁。
  static int clear_resharding(rgw::sal::RadosStore* store,
			      RGWBucketInfo& bucket_info,
			      std::map<std::string, bufferlist>& bucket_attrs,
                              const DoutPrefixProvider* dpp, optional_yield y);

  // 返回表中最大候选值，不能据此限制配置允许的片数。
  static uint32_t get_max_prime_shards() {
    return *std::crbegin(reshard_primes);
  }

  // 返回表首的单片布局值。
  static uint32_t get_min_prime_shards() {
    return *std::cbegin(reshard_primes);
  }

  // returns the prime in our list less than or equal to the
  // parameter; the lowest value that can be returned is 1
  // 向下选择候选片数，低于表首也返回一。
  static uint32_t get_prime_shards_less_or_equal(uint32_t requested_shards) {
    // 定位首个严格大于请求的候选，前一项才符合上界。
    auto it = std::upper_bound(reshard_primes.begin(), reshard_primes.end(),
			       requested_shards);
    // 表首没有前驱，直接使用单片特例。
    if (it == reshard_primes.begin()) {
      return 1;
    } else {
      return *(--it);
    }
  }

  // returns the prime in our list greater than or equal to the
  // parameter; if we do not have such a prime, 0 is returned
  // 向上选择候选片数，零表示表中不存在满足条件的值。
  static uint32_t get_prime_shards_greater_or_equal(
    uint32_t requested_shards)
  {
    // 二分查找首个不小于请求值的候选。
    auto it = std::lower_bound(reshard_primes.begin(), reshard_primes.end(),
			       requested_shards);
    // 越过表尾时交由调用方决定如何回退。
    if (it == reshard_primes.end()) {
      return 0;
    } else {
      return *it;
    }
  }

  // returns a preferred number of shards as a prime value
  // 优先向上取表中候选，超出范围则保留原建议值。
  static uint32_t nearest_prime(uint32_t suggested_shards);

  // 输出是否需要调整，只有需要调整时才填写非空的建议片数指针。
  static void calculate_preferred_shards(const DoutPrefixProvider* dpp,
					 const uint32_t max_dynamic_shards,
					 const uint32_t min_layout_shards,
					 const uint64_t max_objs_per_shard,
					 const bool is_multisite,
					 const uint64_t num_objs,
					 const uint32_t current_shard_count,
					 bool& need_resharding,
					 uint32_t* suggested_shard_count,
					 bool prefer_prime = true);

  // 返回内部属性的只读引用，调用者不得让引用越过执行者寿命。
  const std::map<std::string, bufferlist>& get_bucket_attrs() const {
    return bucket_attrs;
  }

  // for multisite, the RGWBucketInfo keeps a history of old log
  // generations until all peers are done with them. prevent this log
  // history from growing too large by refusing to reshard the bucket
  // until the old logs get trimmed
  // 需记录同步数据的区域已有四代日志时暂停新增代次。
  static constexpr size_t max_bilog_history = 4;

  // 按区域同步需求和现存日志历史判断本轮是否放行。
  static bool should_zone_reshard_now(const RGWBucketInfo& bucket,
				      const RGWSI_Zone* zone_svc);
}; // RGWBucketReshard


// 管理重分片任务的路由、持久化和定期消费。
class RGWReshard {
public:
    // 任务片续租检查沿用桶锁的单调时钟。
    using Clock = ceph::coarse_mono_clock;

private:
    // 借用存储驱动读取任务池、区域能力和当前桶信息。
    rgw::sal::RadosStore* store;
    // 预留的锁名字段，当前遍历使用局部队列片锁。
    std::string lock_name;
    // 构造时设置实例锁名，实际单桶执行另取桶级租约。
    rados::cls::lock::Lock instance_lock;
    // 任务队列分片总数，同时用于散列取模与遍历上界。
    int num_logshards;

    bool verbose;
    std::ostream *out;
    Formatter *formatter;

    // 用队列序号生成固定宽度的任务对象名。
    void get_logshard_oid(int shard_num, std::string *shard);
protected:
  // 在独立线程内循环扫描队列并等待下一周期。
  class ReshardWorker : public Thread, public DoutPrefixProvider {
    // 借用配置上下文计算轮询周期。
    CephContext *cct;
    // 宿主负责队列操作并在回收前等待线程结束。
    RGWReshard *reshard;
    // 只协调轮间休眠和停止通知，不串行化桶迁移。
    ceph::mutex lock = ceph::make_mutex("ReshardWorker");
    // 允许停止方提前唤醒正在休眠的扫描线程。
    ceph::condition_variable cond;

  public:
    // 保存上下文和宿主指针，二者必须覆盖线程运行期。
    ReshardWorker(CephContext * const _cct,
		  RGWReshard * const _reshard)
      : cct(_cct),
        reshard(_reshard) {}

    // 扫描完所有片再按本轮剩余时间休眠。
    void *entry() override;
    // 通知轮间等待者，宿主另行设置退出标志。
    void stop();

    CephContext *get_cct() const override;
    unsigned get_subsys() const override;
    std::ostream& gen_prefix(std::ostream& out) const override;
  };

  // 工作线程由队列宿主持有，空值表示无需回收。
  ReshardWorker *worker = nullptr;
  // 供停止方跨线程发布退出请求，初始允许扫描。
  std::atomic<bool> down_flag = { false };

  // 拼接租户与桶名作为队列散列输入。
  std::string get_logshard_key(const std::string& tenant, const std::string& bucket_name);
  // 将同名桶各实例的请求路由到相同队列片。
  void get_bucket_logshard_oid(const std::string& tenant, const std::string& bucket_name, std::string *oid);

public:
  // 构造时读取任务片数，创建队列访问器不会自动启动扫描。
  RGWReshard(rgw::sal::RadosStore* _store, bool _verbose = false, std::ostream *_out = nullptr, Formatter *_formatter = nullptr);
  // 写入重分片请求，动态缩容遇到已有任务时保留原记录。
  int add(const DoutPrefixProvider *dpp, cls_rgw_reshard_entry& entry, optional_yield y);
  // 重读已有任务并按入队规则回写，缺失时返回读取错误。
  int update(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info, const cls_rgw_reshard_initiator initiator, optional_yield y);
  // 用桶身份定位并填回持久化任务，单项缺失返回负值。
  int get(const DoutPrefixProvider *dpp, cls_rgw_reshard_entry& entry);
  // 请求按桶身份移除记录，删除不会回滚已完成的迁移。
  int remove(const DoutPrefixProvider *dpp, const cls_rgw_reshard_entry& entry, optional_yield y);
  // 按任务键分页列举，未创建的队列片按空末页处理。
  int list(const DoutPrefixProvider *dpp, int logshard_num, std::string& marker, uint32_t max, std::list<cls_rgw_reshard_entry>& entries, bool *is_truncated);

  /* reshard thread */
  // 核实实例与执行条件，等待期未满可成功返回并保留任务。
  int process_entry(const cls_rgw_reshard_entry& entry, int max_entries,
                    const DoutPrefixProvider *dpp, optional_yield y);
  // 独占扫描一个任务片，单项失败不阻断后续任务。
  int process_single_logshard(int logshard_num, const DoutPrefixProvider *dpp, optional_yield y);
  // 遍历所有片，分片错误只记录而不汇总返回。
  int process_all_logshards(const DoutPrefixProvider *dpp, optional_yield y);
  // 查询扫描线程是否应在本轮后退出。
  bool going_down();
  // 启动后台消费者，调用方须避免重复启动。
  void start_processor();
  // 唤醒并等待线程退出后回收对象。
  void stop_processor();
};

// 为遇到重分片阻塞的请求提供可在关停时取消的重试间隔。
class RGWReshardWait {
 public:
  // the blocking wait uses std::condition_variable::wait_for(), which uses the
  // std::chrono::steady_clock. use that for the async waits as well
  // 定时器和线程等待均使用稳定时钟衡量间隔。
  using Clock = std::chrono::steady_clock;
 private:
  // 一次等待的时长，超时只表示可以再次检查。
  const ceph::timespan duration;
  // 保护停止标志及协程等待链表，等待期间必须释放。
  ceph::mutex mutex = ceph::make_mutex("RGWReshardWait::lock");
  // 无协程的请求通过条件变量等待或接收关停通知。
  ceph::condition_variable cond;

  // 等待节点位于协程栈上，侵入式链表不取得所有权。
  struct Waiter : boost::intrusive::list_base_hook<> {
    // 采用当前协程执行器接收定时器完成事件。
    using Executor = boost::asio::any_io_executor;
    // 定时器使用与阻塞等待一致的时钟。
    using Timer = boost::asio::basic_waitable_timer<Clock,
          boost::asio::wait_traits<Clock>, Executor>;
    // 每个协程独立持有一个可取消的定时器。
    Timer timer;
    // 将本次等待绑定到调用方的执行器。
    explicit Waiter(boost::asio::any_io_executor ex) : timer(ex) {}
  };
  // 仅登记仍在等待流程中的节点，返回前由各自协程摘除。
  boost::intrusive::list<Waiter> waiters;

  // 锁内置位后不再接受新等待者。
  bool going_down{false};

public:
  // 缺省每次退让五秒，调用方可指定其他时长。
  RGWReshardWait(ceph::timespan duration = std::chrono::seconds(5))
    : duration(duration) {}
  // 析构要求宿主已发起停止，避免遗漏唤醒。
  ~RGWReshardWait() {
    ceph_assert(going_down);
  }
  // 有协程则挂起，否则阻塞线程，成功后仍须重查桶状态。
  int wait(const DoutPrefixProvider* dpp, optional_yield y);
  // unblock any threads waiting on reshard
  // 拒绝新等待，唤醒阻塞线程并取消链表中的定时器。
  void stop();
};
