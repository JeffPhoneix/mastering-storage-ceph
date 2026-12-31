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

#include <iomanip> // for std::setprecision()
#include <memory>
#include <functional>

#include "mclock_common.h"
#include "debug.h"

#include "common/Clock.h" // for ceph_clock_now()

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "perf_counters_collection.h"
#endif

#define dout_context cct
#define dout_subsys ceph_subsys_mclock
#undef dout_prefix
#define dout_prefix *_dout << "mclock_common: "

namespace dmc = crimson::dmclock;

std::ostream &operator<<(std::ostream &lhs, const SchedulerClass &c)
{
  lhs << static_cast<size_t>(c) << " (";
  switch (c) {
  case SchedulerClass::background_best_effort:
    lhs << "background_best_effort";
    break;
  case SchedulerClass::background_recovery:
    lhs << "background_recovery";
    break;
  case SchedulerClass::client:
    lhs << "client";
    break;
#ifdef WITH_CRIMSON
  case SchedulerClass::repop:
    lhs << "repop";
    break;
#endif
  case SchedulerClass::immediate:
    lhs << "immediate";
    break;
  default:
    lhs << "unknown";
  }
  return lhs << ")";
}

std::ostream& operator<<(std::ostream& out,
                         const client_profile_id_t& client_profile) {
    out << " client_id: " << client_profile.client_id
        << " profile_id: " << client_profile.profile_id;
    return out;
}

std::ostream& operator<<(std::ostream& out,
                         const scheduler_id_t& sched_id) {
    out << "{ class_id: " << sched_id.class_id
        << sched_id.client_profile_id;
    return out << " }";
}

/* ClientRegistry holds the dmclock::ClientInfo configuration parameters
 * (reservation (bytes/second), weight (unitless), limit (bytes/second))
 * for each IO class in the OSD (client, background_recovery,
 * background_best_effort).
 *
 * mclock expects limit and reservation to have units of <cost>/second
 * (bytes/second), but osd_mclock_scheduler_client_(lim|res) are provided
 * as ratios of the OSD's capacity.  We convert from the one to the other
 * using the capacity_per_shard parameter.
 *
 * Note, mclock profile information will already have been set as a default
 * for the osd_mclock_scheduler_client_* parameters prior to calling
 * update_from_config -- see set_config_defaults_from_profile().
 */
// 将各类相对份额换算成单分片的绝对速率，权重保持原值。
void ClientRegistry::update_from_profile(const profile_t &current_profile,
					 const double capacity_per_shard)
{

  // 保留比例和上限比例的零值含义相反，分别转换。
  auto get_res = [&](double res) {
    // 非零比例乘以分片容量，单位为字节每秒。
    if (res) {
      return res * capacity_per_shard;
    } else {
      // 零保留量允许该类没有最低速率保障。
      return default_min; // min reservation
    }
  };

  // 把上限比例换算到调度器使用的速率单位。
  auto get_lim = [&](double lim) {
    if (lim) {
      return lim * capacity_per_shard;
    } else {
      // 零上限表示不限速，不能直接传入零速率。
      return default_max; // high limit
    }
  };

  // 原位更新未匹配专属配置的客户端共用参数。
  default_external_client_info.update(
    get_res(current_profile.client.reservation),
    current_profile.client.weight,
    get_lim(current_profile.client.limit));

  // 恢复流量按内部枚举下标更新，不使用外部客户端键。
  internal_client_infos[
    static_cast<size_t>(SchedulerClass::background_recovery)].update(
      get_res(current_profile.background_recovery.reservation),
      current_profile.background_recovery.weight,
      get_lim(current_profile.background_recovery.limit));

  // 尽力类独立换算，三类保留比例在此不会重新归一化。
  internal_client_infos[
    static_cast<size_t>(SchedulerClass::background_best_effort)].update(
      get_res(current_profile.background_best_effort.reservation),
      current_profile.background_best_effort.weight,
      get_lim(current_profile.background_best_effort.limit));
}

// 查找外部客户端的专属参数，返回注册表内对象地址。
const dmc::ClientInfo *ClientRegistry::get_external_client(
  const client_profile_id_t &client) const
{
  auto ret = external_client_infos.find(client);
  // 未找到复合键时沿用当前默认参数。
  if (ret == external_client_infos.end())
    return &default_external_client_info;
  else
    // 命中时直接借用表中条目，不复制参数。
    return &(ret->second);
}

// 供调度器按请求身份回查带宽与权重。
const dmc::ClientInfo *ClientRegistry::get_info(
  const scheduler_id_t &id) const {
  switch (id.class_id) {
  // 立即类应在上游进入高优先级队列，误入此处触发断言。
  case SchedulerClass::immediate:
    ceph_assert(0 == "Cannot schedule immediate");
    return (dmc::ClientInfo*)nullptr;
  // 只有客户端类别按客户端编号和配置编号查询。
  case SchedulerClass::client:
    return get_external_client(id.client_profile_id);
// Crimson 的副本操作借用后台恢复类的参数槽位。
#ifdef WITH_CRIMSON
  case SchedulerClass::repop:
    // repop uses background_recovery profile for now
    // TODO: add dedicated repop profile with own R/W/L
    return &internal_client_infos[
      static_cast<size_t>(SchedulerClass::background_recovery)];
#endif
  default:
    // 剩余类别必须落在连续的内部下标范围内。
    ceph_assert(static_cast<size_t>(id.class_id) < internal_client_infos.size());
    return &internal_client_infos[static_cast<size_t>(id.class_id)];
  }
}

static std::ostream &operator<<(
  std::ostream &lhs, const profile_t::client_config_t &rhs)
{
  return lhs << "{res: " << rhs.reservation
             << ", wgt: " << rhs.weight
             << ", lim: " << rhs.limit
             << "}";
}


static std::ostream &operator<<(std::ostream &lhs, const profile_t &rhs)
{
  return lhs << "[client: " << rhs.client
             << ", background_recovery: " << rhs.background_recovery
             << ", background_best_effort: " << rhs.background_best_effort
             << "]";
}

// 重新读取设备能力与配置组合，更新分片的成本和速率参数。
void MclockConfig::set_from_config()
{
  // 整个设备的顺序带宽按字节每秒计。
  uint64_t osd_bandwidth_capacity;
  // 设备每秒操作数用于推算单次操作的等价成本。
  double osd_iop_capacity;

  std::tie(osd_bandwidth_capacity, osd_iop_capacity) = [&] {
    // 按介质成对选择带宽和每秒操作数，避免混用设备配置。
    if (is_rotational) {
      return std::make_tuple(
        cct->_conf.get_val<Option::size_t>(
          "osd_mclock_max_sequential_bandwidth_hdd"),
        cct->_conf.get_val<double>("osd_mclock_max_capacity_iops_hdd"));
    } else {
      // 非旋转设备使用固态设备对应的两项能力。
      return std::make_tuple(
        cct->_conf.get_val<Option::size_t>(
          "osd_mclock_max_sequential_bandwidth_ssd"),
        cct->_conf.get_val<double>("osd_mclock_max_capacity_iops_ssd"));
    }
  }();

  // 两项能力各自至少取一，避免零容量和除零。
  osd_bandwidth_capacity = std::max<uint64_t>(1, osd_bandwidth_capacity);
  osd_iop_capacity = std::max<double>(1.0, osd_iop_capacity);

  // 总带宽除以每秒操作数，得到每次操作折合的字节数。
  osd_bandwidth_cost_per_io =
    static_cast<double>(osd_bandwidth_capacity) / osd_iop_capacity;
  // 按非零分片总数平摊设备带宽，保留浮点精度。
  osd_bandwidth_capacity_per_shard =
    static_cast<double>(osd_bandwidth_capacity) /
    static_cast<double>(num_shards);
  dout(1) << __func__ << ": osd_bandwidth_cost_per_io: "
          << std::fixed << std::setprecision(2)
          << osd_bandwidth_cost_per_io << " bytes/io"
          << ", osd_bandwidth_capacity_per_shard "
          << osd_bandwidth_capacity_per_shard << " bytes/second"
          << dendl;

  // 硬盘读取可调秒数，固态设备采用固定的五十毫秒。
  scheduler_max_starve_time = is_rotational
    ? cct->_conf.get_val<double>("osd_mclock_max_starve_time_hdd")
    : scheduler_max_starve_time_ssd;

  // 先按配置名称选择预设，只有自定义模式才逐项读取比例。
  auto mclock_profile = cct->_conf.get_val<std::string>("osd_mclock_profile");
  if (mclock_profile == "high_client_ops") {
    // 采用偏向客户端的保留比例与权重。
    current_profile = HIGH_CLIENT_OPS;
    dout(10) << "Setting high_client_ops profile " << current_profile << dendl;
  } else if (mclock_profile == "high_recovery_ops") {
    // 提高恢复类的保留比例与权重。
    current_profile = HIGH_RECOVERY_OPS;
    dout(10) << "Setting high_recovery_ops profile " << current_profile << dendl;
  } else if (mclock_profile == "balanced") {
    // 让客户端与恢复类采用相同保留比例和权重。
    current_profile = BALANCED;
    dout(10) << "Setting balanced profile " << current_profile << dendl;
  } else if (mclock_profile == "custom") {
    // 自定义三元组顺序必须与配置构造函数一致。
    current_profile = {
      {
	// 第一组提供外部客户端的默认份额。
	cct->_conf.get_val<double>("osd_mclock_scheduler_client_res"),
	cct->_conf.get_val<uint64_t>("osd_mclock_scheduler_client_wgt"),
	cct->_conf.get_val<double>("osd_mclock_scheduler_client_lim")
      }, {
	// 第二组配置后台恢复的保留、权重和上限。
	cct->_conf.get_val<double>(
	  "osd_mclock_scheduler_background_recovery_res"),
	cct->_conf.get_val<uint64_t>(
	  "osd_mclock_scheduler_background_recovery_wgt"),
	cct->_conf.get_val<double>(
	  "osd_mclock_scheduler_background_recovery_lim")
      }, {
	// 第三组配置尽力类，不沿用恢复类参数。
	cct->_conf.get_val<double>(
	  "osd_mclock_scheduler_background_best_effort_res"),
	cct->_conf.get_val<uint64_t>(
	  "osd_mclock_scheduler_background_best_effort_wgt"),
	cct->_conf.get_val<double>(
	  "osd_mclock_scheduler_background_best_effort_lim")
      }
    };
    dout(10) << "Setting custom profile " << current_profile << dendl;
  } else {
    derr << "Invalid mclock profile: " << mclock_profile << dendl;
    // 未知名称触发断言，不把旧配置作为新选择写回注册表。
    ceph_assert("Invalid choice of mclock profile" == 0);
    return;
  }
  // 将选好的比例和本次计算的单分片容量一起交给注册表。
  client_registry.update_from_profile(
    current_profile, osd_bandwidth_capacity_per_shard);
}

void MclockConfig::init_logger()
{
  PerfCountersBuilder m(cct, "mclock-shard-queue-" + std::to_string(shard_id),
                        l_mclock_first, l_mclock_last);

  // scheduler class queue lengths
  m.add_u64_counter(l_mclock_immediate_queue_len, "mclock_immediate_queue_len",
                    "high_priority op count in mclock queue");
  m.add_u64_counter(l_mclock_client_queue_len, "mclock_client_queue_len",
                    "client type op count in mclock queue");
  m.add_u64_counter(l_mclock_recovery_queue_len, "mclock_recovery_queue_len",
                    "background_recovery type op count in mclock queue");
  m.add_u64_counter(l_mclock_best_effort_queue_len, "mclock_best_effort_queue_len",
                    "background_best_effort type op count in mclock queue");
  m.add_u64_counter(l_mclock_all_type_queue_len, "mclock_all_type_queue_len",
                    "all type op count in mclock queue");
  // op specific counters
  // peering
  m.add_time_avg(l_mclock_peering_lat, "mclock_peering_lat",
                 "peering op average latency in mclock high queue");
  m.add_u64_counter(l_mclock_peering_len, "mclock_peering_len",
                    "peering op count in mclock high queue");
  // client op
  m.add_time_avg(l_mclock_client_lat, "mclock_client_lat",
                 "client op average latency in mclock queue");
  // ec reads
  m.add_u64_counter(l_mclock_ec_r_ops, "mclock_ec_r_ops",
                    "ec read operations in mclock high queue");
  m.add_time_avg(l_mclock_ec_r_lat, "mclock_ec_r_lat",
                 "ec read latency in mclock high queue");
  m.add_u64(l_mclock_ec_r_len, "mclock_ec_r_len",
            "ec reads outstanding in mclock high queue");
  // ec writes
  m.add_u64_counter(l_mclock_ec_w_ops, "mclock_ec_w_ops",
                    "ec write operations in mclock high queue");
  m.add_time_avg(l_mclock_ec_w_lat, "mclock_ec_w_lat",
                 "ec write latency in mclock high queue");
  m.add_u64(l_mclock_ec_w_len, "mclock_ec_w_len",
            "ec writes outstanding in mclock high queue");
  // ec recovery reads
  m.add_u64_counter(l_mclock_ec_rec_r_ops, "mclock_ec_rec_r_ops",
                    "ec recovery read operations in mclock queue");
  m.add_u64_counter(l_mclock_ec_rec_r_outb, "mclock_ec_rec_r_outb",
                    "ec recovery read bytes", NULL, 0, unit_t(UNIT_BYTES));
  m.add_time_avg(l_mclock_ec_rec_r_lat, "mclock_ec_rec_r_lat",
                 "ec recovery read latency in mclock queue");
  m.add_u64(l_mclock_ec_rec_r_len, "mclock_ec_rec_r_len",
            "ec recovery reads outstanding in mclock queue");

  logger = m.create_perf_counters();
  cct->get_perfcounters_collection()->add(logger);

  logger->set(l_mclock_immediate_queue_len, 0);
  logger->set(l_mclock_client_queue_len, 0);
  logger->set(l_mclock_recovery_queue_len, 0);
  logger->set(l_mclock_best_effort_queue_len, 0);
  logger->set(l_mclock_all_type_queue_len, 0);
  logger->set(l_mclock_peering_lat, 0);
  logger->set(l_mclock_peering_len, 0);
  logger->set(l_mclock_client_lat, 0);
  logger->set(l_mclock_ec_r_ops, 0);
  logger->set(l_mclock_ec_r_lat, 0);
  logger->set(l_mclock_ec_r_len, 0);
  logger->set(l_mclock_ec_w_ops, 0);
  logger->set(l_mclock_ec_w_lat, 0);
  logger->set(l_mclock_ec_w_len, 0);
  logger->set(l_mclock_ec_rec_r_ops, 0);
  logger->set(l_mclock_ec_rec_r_outb, 0);
  logger->set(l_mclock_ec_rec_r_lat, 0);
  logger->set(l_mclock_ec_rec_r_len, 0);
}

void MclockConfig::get_mclock_counter(scheduler_id_t id,
  scheduler_op_type_t op_type, uint64_t cost)
{
  if (!logger) {
    return;
  }

  /* op enter mclock queue will +1 */
  logger->inc(l_mclock_all_type_queue_len);

  switch (id.class_id) {
  case SchedulerClass::immediate: {
    logger->inc(l_mclock_immediate_queue_len);
    if (op_type == scheduler_op_type_t::ec_read_op) {
      logger->inc(l_mclock_ec_r_ops);
      logger->inc(l_mclock_ec_r_len);
    } else if (op_type == scheduler_op_type_t::ec_write_op) {
      logger->inc(l_mclock_ec_w_ops);
      logger->inc(l_mclock_ec_w_len);
    } else if (op_type == scheduler_op_type_t::peering_op) {
      logger->inc(l_mclock_peering_len);
    }
    break;
  }
  case SchedulerClass::client:
    logger->inc(l_mclock_client_queue_len);
    break;
  case SchedulerClass::background_recovery:
    logger->inc(l_mclock_recovery_queue_len);
    break;
  case SchedulerClass::background_best_effort: {
    logger->inc(l_mclock_best_effort_queue_len);
    if (op_type == scheduler_op_type_t::ec_rec_read_op) {
      logger->inc(l_mclock_ec_rec_r_ops);
      logger->inc(l_mclock_ec_rec_r_outb, cost);
      logger->inc(l_mclock_ec_rec_r_len);
    }
    break;
  }
  default:
    derr << __func__ << " unknown class_id=" << id.class_id
         << " unknown id=" << id << dendl;
    break;
  }
}

void MclockConfig::put_mclock_counter(scheduler_id_t id,
  scheduler_op_type_t op_type, utime_t time_queued)
{
  if (!logger) {
    return;
  }

  auto latency = ceph_clock_now() - time_queued;

  /* op leave mclock queue will -1 */
  logger->dec(l_mclock_all_type_queue_len);

  switch (id.class_id) {
  case SchedulerClass::immediate: {
    logger->dec(l_mclock_immediate_queue_len);
    if (op_type == scheduler_op_type_t::ec_read_op) {
      logger->dec(l_mclock_ec_r_len);
      logger->tinc(l_mclock_ec_r_lat, latency);
    } else if (op_type == scheduler_op_type_t::ec_write_op) {
      logger->dec(l_mclock_ec_w_len);
      logger->tinc(l_mclock_ec_w_lat, latency);
    } else if (op_type == scheduler_op_type_t::peering_op) {
      logger->dec(l_mclock_peering_len);
      logger->tinc(l_mclock_peering_lat, latency);
    }
    break;
  }
  case SchedulerClass::client: {
    logger->dec(l_mclock_client_queue_len);
    logger->tinc(l_mclock_client_lat, latency);
    break;
  }
  case SchedulerClass::background_recovery:
    logger->dec(l_mclock_recovery_queue_len);
    break;
  case SchedulerClass::background_best_effort: {
    logger->dec(l_mclock_best_effort_queue_len);
    if (op_type == scheduler_op_type_t::ec_rec_read_op) {
      logger->dec(l_mclock_ec_rec_r_len);
      logger->tinc(l_mclock_ec_rec_r_lat, latency);
    }
    break;
   }
   default:
    derr << __func__ << " unknown class_id=" << id.class_id
         << " unknown id=" << id << dendl;
    break;
  }
}

// 供上层取得尚未截断的每次操作字节成本。
double MclockConfig::get_cost_per_io() const {
    return osd_bandwidth_cost_per_io;
}

// 返回本分片带宽，调用方无需再次除以分片数。
double MclockConfig::get_capacity_per_shard() const {
    return  osd_bandwidth_capacity_per_shard;
}

// 把请求成本转换为常规调度队列使用的正整数成本。
uint32_t MclockConfig::calc_scaled_cost(int item_cost)
{
  // 在有符号域先钳制到至少一，防止负值转成巨大的无符号数。
  auto cost = static_cast<uint32_t>(
    std::max<int>(
      1, // ensure cost is non-zero and positive
      item_cost));
  // 浮点的每次操作成本转为整数时舍去小数部分。
  auto cost_per_io = static_cast<uint32_t>(osd_bandwidth_cost_per_io);

  // 小请求至少按一次操作计费，更大的请求保留原成本。
  return std::max<uint32_t>(cost, cost_per_io);
}

// 返回强制尝试普通队列的等待阈值，单位为秒。
double MclockConfig::get_scheduler_max_starve_time() const {
    return scheduler_max_starve_time;
}

// 配置通知按批处理，命中任意订阅项就刷新全部派生参数。
void MclockConfig::handle_conf_change(const ConfigProxy& conf,
				      const std::set<std::string> &changed)
{
  // 遍历订阅键，忽略同批通知中无关的配置变化。
  for (auto &key : get_tracked_keys()) {
    if (changed.count(key)) {
      // 一次重读已经覆盖本批其他命中项，随后直接返回。
      set_from_config();
      return;
    }
  }
}

// 销毁分片配置对象时解除它在上下文中的登记。
MclockConfig::~MclockConfig()
{
  if (logger) {
    cct->get_perfcounters_collection()->remove(logger);
    delete logger;
    logger = nullptr;
  }
  // 注销构造时注册的观察者，避免后续变更回调已销毁对象。
  cct->_conf.remove_observer(this);
}
