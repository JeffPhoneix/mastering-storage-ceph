// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM, Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#pragma once
#include "config.h"
#include "ceph_context.h"
#include "include/utime.h"
#include "dmclock/src/dmclock_server.h"
#ifndef WITH_CRIMSON
 #include "mon/MonClient.h"
#else
 #include "crimson/mon/MonClient.h"
#endif

// scheduler class for classic
// 经典调度器按此类别选择高优先级队列或受配额控制的队列。
enum class op_scheduler_class : uint8_t {
  // 恢复流量使用内部参数表的首项。
  background_recovery = 0,
  // 尽力而为的后台流量占用第二个内部槽位。
  background_best_effort,
  // 立即类绕过按客户端查询配额的路径。
  immediate,
  // 客户端按复合标识查找外部参数。
  client,
};

// scheduler class for Crimson
// Crimson 单独区分副本操作，枚举数值不能直接套用经典版本。
enum class scheduler_class_t : uint8_t {
  // 恢复类仍从内部表下标零开始。
  background_recovery = 0,
  // 内部表的连续下标到此类为止。
  background_best_effort,
  // 客户端不按此枚举值直接索引内部表。
  client,
  // 副本操作查询参数时复用恢复类配置。
  repop,
  // 立即类不参加常规配额计算。
  immediate,
};

// scheduler op types - used for perf counters
enum class scheduler_op_type_t : uint8_t {
  peering_op = 0,
  ec_read_op,
  ec_write_op,
  ec_rec_read_op,
  unknown,
};

// 构建分支选择调度类别类型，公共注册表只使用统一别名。
#ifdef WITH_CRIMSON
using SchedulerClass = scheduler_class_t;
using MonClient = crimson::mon::Client;
#else
using SchedulerClass = op_scheduler_class;
#endif

enum {
  l_mclock_first = 15000,
  // scheduler class queue lengths
  l_mclock_immediate_queue_len,
  l_mclock_client_queue_len,
  l_mclock_recovery_queue_len,
  l_mclock_best_effort_queue_len,
  l_mclock_all_type_queue_len,
  // op specific counters
  // peering
  l_mclock_peering_lat,
  l_mclock_peering_len,
  // client ops
  l_mclock_client_lat,
  // ec reads
  l_mclock_ec_r_ops,
  l_mclock_ec_r_lat,
  l_mclock_ec_r_len,
  // ec writes
  l_mclock_ec_w_ops,
  l_mclock_ec_w_lat,
  l_mclock_ec_w_len,
  // ec recovery reads
  l_mclock_ec_rec_r_ops,
  l_mclock_ec_rec_r_outb,
  l_mclock_ec_rec_r_lat,
  l_mclock_ec_rec_r_len,
  l_mclock_last,
};

// 保留比例为零时不保证最低带宽。
constexpr double default_min = 0.0;
// 上限比例为零时用正无穷或最大可表示值表达不限速。
constexpr double default_max = std::numeric_limits<double>::is_iec559 ?
  std::numeric_limits<double>::infinity() :
  std::numeric_limits<double>::max();

std::ostream& operator<<(std::ostream& out, const SchedulerClass& class_id);

/**
 * profile_t
 *
 * mclock profile -- 3 params for each of 3 client classes
 * 0 (min): specifies no minimum reservation
 * 0 (max): specifies no upper limit
 */

// 一份配置按固定顺序保存三类流量的相对份额。
struct profile_t {
  // 每类分别指定保留比例、相对权重和上限比例。
  struct client_config_t {
    // 乘以单分片带宽后得到每秒保留的字节数。
    double reservation;
    // 无量纲权重，参与剩余服务能力的分配。
    uint64_t weight;
    // 非零时按单分片带宽折算，零表示不设上限。
    double limit;
  };
  // 无专属条目的外部客户端共用这组参数。
  client_config_t client;
  // 内部恢复请求使用的参数。
  client_config_t background_recovery;
  // 其余尽力而为的后台请求使用的参数。
  client_config_t background_best_effort;

  // 按客户端、恢复、尽力而为的顺序接收三组值。
  constexpr profile_t(
    client_config_t client,
    client_config_t background_recovery,
    client_config_t background_best_effort
  ) : client(client), background_recovery(background_recovery),
      background_best_effort(background_best_effort) {}
};

/**
 * high_client_ops
 *
 * Client Allocation:
 *   reservation: 60% | weight: 2 | limit: 0 (max) |
 * Background Recovery Allocation:
 *   reservation: 40% | weight: 1 | limit: 0 (max) |
 * Background Best Effort Allocation:
 *   reservation:  5% | weight: 4 | limit: 70% |
 */
// 客户端与恢复的保留比例分别为六成和四成，尽力类上限七成。
constexpr profile_t HIGH_CLIENT_OPS{
  { .6,  2,  0 },
  { .4,  1,  0 },
  { .05, 4, .7 }
};

/**
 * high_recovery_ops
 *
 * Client Allocation:
 *   reservation: 30% | weight: 1 | limit: 0 (max) |
 * Background Recovery Allocation:
 *   reservation: 70% | weight: 2 | limit: 0 (max) |
 * Background Best Effort Allocation:
 *   reservation:  5% | weight: 2 | limit: 0 (max) |
 */
// 恢复类保留七成带宽，三类均未设置比例上限。
constexpr profile_t HIGH_RECOVERY_OPS{
  { .3,  1, 0 },
  { .7,  2, 0 },
  { .05, 2, 0 }
};

/**
 * balanced
 *
 * Client Allocation:
 *   reservation: 50% | weight: 1 | limit: 0 (max) |
 * Background Recovery Allocation:
 *   reservation: 50% | weight: 1 | limit: 0 (max) |
 * Background Best Effort Allocation:
 *   reservation:  5% | weight: 2 | limit: 90% |
 */
// 客户端和恢复类各保留五成，尽力类另有独立的保留比例。
constexpr profile_t BALANCED{
  { .5,  1,  0 },
  { .5,  1,  0 },
  { .05, 2, .9 }
};

// 外部参数表同时按客户端和配置编号区分条目。
struct client_profile_id_t {
  // 客户端标识，默认构造时为零。
  uint64_t client_id = 0;
  // 同一客户端下区分配置的编号，默认也为零。
  uint64_t profile_id = 0;

  // 显式指定复合键的两个部分。
  client_profile_id_t(uint64_t _client_id, uint64_t _profile_id) :
    client_id(_client_id),
    profile_id(_profile_id) {}

  // 未提供具体标识时沿用两个零值。
  client_profile_id_t() = default;

  // 默认比较先看客户端编号，再看配置编号。
  auto operator<=>(const client_profile_id_t&) const = default;
  friend std::ostream& operator<<(std::ostream& out,
                                  const client_profile_id_t& client_profile);
};

// 调度器将流量类别与外部配置键共同作为请求身份。
struct scheduler_id_t {
  // 先按类别选择内部表、外部表或旁路。
  SchedulerClass class_id;
  // 仅外部客户端查询使用此复合键。
  client_profile_id_t client_profile_id;

  // 类别相同后继续比较客户端与配置编号。
  auto operator<=>(const scheduler_id_t&) const = default;
  friend std::ostream& operator<<(std::ostream& out,
                                  const scheduler_id_t& sched_id);
};


// 为调度器提供由注册表持有的参数地址。
class ClientRegistry {
    // 两种后台类别从零连续编号，末项加一即为槽位数。
    static constexpr size_t internal_client_count =
      static_cast<size_t>(SchedulerClass::background_best_effort) + 1;
    // 以后台类别的枚举值为下标，更新时原位改写。
    std::vector<crimson::dmclock::ClientInfo> internal_client_infos;

    // 未命中外部表时返回的共享参数，加载配置后覆盖初值。
    crimson::dmclock::ClientInfo default_external_client_info = {1, 1, 1};
    // 外部条目由客户端和配置编号共同索引。
    std::map<client_profile_id_t,
             crimson::dmclock::ClientInfo> external_client_infos;
    // 只查询现有条目，未命中不会插入新键。
    const crimson::dmclock::ClientInfo *get_external_client(
      const client_profile_id_t &client) const;
  public:
    // 在调度器开始查询前建立全部内部槽位。
    ClientRegistry() {
      // 先预留连续空间，再为每个后台类别构造初始参数。
      internal_client_infos.reserve(internal_client_count);
      // Fill array with default ClientInfo instances
      for (size_t i = 0; i < internal_client_count; ++i) {
        internal_client_infos.emplace_back(1, 1, 1);
      }
    }
    // 把相对比例换算到单分片带宽后更新默认与内部参数。
    void update_from_profile(
      const profile_t &current_profile,
      const double capacity_per_shard);

    // 返回借用指针，使用期间注册表须保持存活。
    const crimson::dmclock::ClientInfo *get_info(
      const scheduler_id_t &id) const;
};

// 观察设备和调度配置，把变化应用到当前分片的注册表。
class MclockConfig final : public md_config_obs_t {
private:
  // 借用上下文读取配置并注册观察者。
  CephContext *cct;
  // 设备总带宽的分摊份数，必须大于零。
  uint32_t num_shards;
  // 旋转介质选用硬盘参数，其他设备选用固态参数。
  bool is_rotational;
  PerfCounters *logger = nullptr;
  // 当前分片编号，与分摊带宽所用的分片数量不同。
  int shard_id;
  // 构造时保存的本地 OSD 编号。
  int whoami;
  // 每次操作折合的字节成本，下限换算前保留小数。
  double osd_bandwidth_cost_per_io = 0.0;
  // 当前分片可用的每秒字节数。
  double osd_bandwidth_capacity_per_shard = 0.0;
  // 引用所属调度器的参数表，配置对象不负责释放它。
  ClientRegistry& client_registry;

  // currently active profile, will be overridden from config on startup
  // and upon config change
  // 初始使用均衡配置，首次读取配置后按选择覆盖。
  profile_t current_profile = BALANCED;

  /**
   * scheduler_max_starve_time / scheduler_max_starve_time_ssd
   *
   * Upper bound (secs) on how long the mClock managed queue may go unserviced
   * while high_priority drain keeps being refilled, before yielding it one
   * forced dequeue attempt. Without this, a sustained stream of high_priority
   * traffic can starve the various mClock managed classes.
   *
   * Device-specific starve times: A HDD's own natural service time is multi-
   * millisecond, and so the default 250ms bound is a modest multiple of that.
   * See 'osd_mclock_max_starve_time_hdd' for more details. Flash devices
   * complete a normal op much faster (sub millisecond), so the bound is
   * tightened to a much shorter window of 50ms. This has been validated by
   * real hardware testing and stays as an internal constant.
   *
   * But validation is not done on HDD test hardware and therefore it's exposed
   * as a config option mentioned above with a default of 250ms and bound to
   * [100ms, 500ms] rather than hardcode it. Thus is to allow an operator some
   * flexibility in case a given HDD fleet needs a different value.
   */
  // 高优先级持续有积压时触发一次普通队列尝试的时间阈值，单位为秒。
  double scheduler_max_starve_time = 0.0;
  // 固态设备固定为五十毫秒。
  static constexpr double scheduler_max_starve_time_ssd = 0.05; // 50 msec
public:
  // 绑定设备属性和注册表，构造期间即加载当前参数。
  MclockConfig(CephContext *cct, ClientRegistry& creg,
               uint32_t num_shards, bool is_rotational, int shard_id,
	       int whoami):cct(cct),
                           num_shards(num_shards),
                           is_rotational(is_rotational),
			   shard_id(shard_id),
                           whoami(whoami),
	                   client_registry(creg)
  {
    // 订阅后续变化，析构时须撤销此观察者。
    cct->_conf.add_observer(this);
    // 首次调度前完成成本计算和类别参数更新。
    set_from_config();
  }
  // 销毁时撤销配置订阅。
  ~MclockConfig() final;

  // 按当前设备类型和配置组合重新计算整组调度参数。
  void set_from_config();
  void init_logger();
  void get_mclock_counter(scheduler_id_t id,
                          scheduler_op_type_t op_type,
                          uint64_t cost);
  void put_mclock_counter(scheduler_id_t id,
                          scheduler_op_type_t op_type,
                          utime_t time_queued);
  // 返回单次操作的等价字节数。
  double get_cost_per_io() const;
  // 返回平摊给一个分片的带宽，单位为字节每秒。
  double get_capacity_per_shard() const;
  // 返回触发尝试的秒数，不能据此保证请求已经就绪。
  double get_scheduler_max_starve_time() const;
  // 同一批配置变更至多重新加载一次。
  void handle_conf_change(const ConfigProxy& conf,
			  const std::set<std::string> &changed) final;
  // 订阅三类份额、两类设备能力、配置名称和硬盘等待阈值。
  std::vector<std::string> get_tracked_keys() const noexcept final {
    using namespace std::literals;
    return {
      "osd_mclock_scheduler_client_res"s,
      "osd_mclock_scheduler_client_wgt"s,
      "osd_mclock_scheduler_client_lim"s,
      "osd_mclock_scheduler_background_recovery_res"s,
      "osd_mclock_scheduler_background_recovery_wgt"s,
      "osd_mclock_scheduler_background_recovery_lim"s,
      "osd_mclock_scheduler_background_best_effort_res"s,
      "osd_mclock_scheduler_background_best_effort_wgt"s,
      "osd_mclock_scheduler_background_best_effort_lim"s,
      "osd_mclock_max_capacity_iops_hdd"s,
      "osd_mclock_max_capacity_iops_ssd"s,
      "osd_mclock_max_sequential_bandwidth_hdd"s,
      "osd_mclock_max_sequential_bandwidth_ssd"s,
      "osd_mclock_profile"s,
      "osd_mclock_max_starve_time_hdd"s
    };
  }
  // 取正的请求成本和单次操作成本中较大的整数值。
  uint32_t calc_scaled_cost(int item_cost);
};
