// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 * Copyright (C) 2017 OVH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/ceph_context.h"

#include <mutex>
#include <iostream>
#include <sstream>

#include <pthread.h>

#include <boost/algorithm/string.hpp>

#ifdef HAVE_BREAKPAD
#include <breakpad/client/linux/handler/exception_handler.h>
#endif

#include "include/ceph_fs.h" // for CEPH_CRYPTO_NONE
#include "include/common_fwd.h"
#include "include/container_ios.h"
#include "include/mempool.h"
#include "include/stringify.h"
#include "common/admin_socket.h"
#include "common/code_environment.h"
#include "common/ceph_mutex.h"
#include "common/debug.h"
#include "common/config.h"
#include "common/ceph_crypto.h"
#include "common/hostname.h"
#include "common/HeartbeatMap.h"
#include "common/errno.h"
#include "common/Graylog.h"
#ifdef CEPH_DEBUG_MUTEX
#include "common/lockdep.h"
#endif

#include "log/Log.h"

#include "auth/Crypto.h"
#include "include/str_list.h"
#include "common/config.h"
#include "common/config_obs.h"
#include "common/PluginRegistry.h"
#include "common/valgrind.h"
#include "include/spinlock.h"
#ifndef WITH_CRIMSON
#include "mon/MonMap.h"
#endif

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

// for CINIT_FLAGS
#include "common/common_init.h"

#ifdef WITH_CPUTRACE
#include "common/cputrace.h"
#endif

#include <iostream>
#include <pthread.h>

using namespace std::literals;

using ceph::bufferlist;
using ceph::HeartbeatMap;


#ifdef WITH_CRIMSON
namespace crimson::common {
// 绑定当前分片的配置和计数服务，只有随机源由本对象独占。
CephContext::CephContext()
  : _conf{crimson::common::local_conf()},
    _perf_counters_collection{crimson::common::local_perf_coll()},
    _crypto_random{std::make_unique<CryptoRandom>()}
{}

// define the dtor in .cc as CryptoRandom is an incomplete type in the header
// 在随机源类型完整的位置生成成员销毁逻辑，分片服务不随引用释放。
CephContext::~CephContext()
{}

// 兼容接口在此分支统一返回对象存储服务类型。
uint32_t CephContext::get_module_type() const
{
  return CEPH_ENTITY_TYPE_OSD;
}

// 仅借出底层指针，所有权仍归当前上下文。
CryptoRandom* CephContext::random() const
{
  return _crypto_random.get();
}

// 在当前分片增加引用，普通整数计数要求调用方串行访问。
CephContext* CephContext::get()
{
  ++nref;
  return this;
}

// 每次归还先减计数，只有最后一个持有者销毁实例。
void CephContext::put()
{
  if (--nref == 0) {
    delete this;
  }
}

// 经分片服务取得实际集合，避免为每份上下文重复创建。
PerfCountersCollectionImpl* CephContext::get_perfcounters_collection()
{
  return _perf_counters_collection.get_perf_collection();
}

}
#else  // WITH_CRIMSON
namespace {

#ifdef CEPH_DEBUG_MUTEX
class LockdepObs : public md_config_obs_t {
public:
  explicit LockdepObs(CephContext *cct)
    : m_cct(cct), m_registered(false), lock(ceph::make_mutex("lock_dep_obs")) {
  }
  ~LockdepObs() override {
    if (m_registered) {
      lockdep_unregister_ceph_context(m_cct);
    }
  }

  std::vector<std::string> get_tracked_keys() const noexcept override {
    return {"lockdep"s};
  }

  void handle_conf_change(const ConfigProxy& conf,
                          const std::set <std::string> &changed) override {
    std::unique_lock locker(lock);
    if (conf->lockdep && !m_registered) {
      lockdep_register_ceph_context(m_cct);
      m_registered = true;
    } else if (!conf->lockdep && m_registered) {
      lockdep_unregister_ceph_context(m_cct);
      m_registered = false;
    }
  }
private:
  CephContext *m_cct;
  bool m_registered;
  ceph::mutex lock;
};
#endif // CEPH_DEBUG_MUTEX

class MempoolObs : public md_config_obs_t,
		  public AdminSocketHook {
  CephContext *cct;
  ceph::mutex lock;

public:
  explicit MempoolObs(CephContext *cct)
    : cct(cct), lock(ceph::make_mutex("mem_pool_obs")) {
    cct->_conf.add_observer(this);
    int r = cct->get_admin_socket()->register_command(
      "dump_mempools",
      this,
      "get mempool stats");
    ceph_assert(r == 0);
  }
  ~MempoolObs() override {
    cct->_conf.remove_observer(this);
    cct->get_admin_socket()->unregister_commands(this);
  }

  // md_config_obs_t
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return {"mempool_debug"s};
  }

  void handle_conf_change(const ConfigProxy& conf,
                          const std::set <std::string> &changed) override {
    std::unique_lock locker(lock);
    if (changed.count("mempool_debug")) {
      mempool::set_debug_mode(cct->_conf->mempool_debug);
    }
  }

  // AdminSocketHook
  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist& inbl,
	   ceph::Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    if (command == "dump_mempools") {
      f->open_object_section("mempools");
      mempool::dump(f);
      f->close_section();
      return 0;
    }
    return -ENOSYS;
  }
};

} // anonymous namespace

namespace ceph::common {
// 把周期心跳和按需重开日志放在同一个线程，退出由上下文发起。
class CephContextServiceThread : public Thread
{
public:
  // 初始没有待办请求，借用的上下文必须存活到线程汇合。
  explicit CephContextServiceThread(CephContext *cct)
    : _reopen_logs(false), _exit_thread(false), _cct(cct)
  {
  }

  // 等待退出由上下文负责，线程对象析构时已不再运行。
  ~CephContextServiceThread() override {}

  // 每轮先等待超时或通知，再检查是否还允许访问上下文中的服务。
  void *entry() override
  {
    // 只有观察到退出标记才结束循环，普通唤醒处理后重新等待。
    while (1) {
      // 与两个通知入口共用互斥锁，本轮维护动作结束前不释放它。
      std::unique_lock l(_lock);
      // 停止请求可能在线程首次进入等待前已到达，此时不能再睡眠。
      if (_exit_thread) {
        // 退出分支直接离开循环，由局部锁析构释放互斥量。
        break;
      }

      // 非零间隔启用定时唤醒，零值仅等待条件变量通知或意外唤醒。
      if (_cct->_conf->heartbeat_interval) {
        // 配置按秒计，转换为条件变量接受的相对时长。
        auto interval = ceph::make_timespan(_cct->_conf->heartbeat_interval);
        // 等待时释放互斥锁，超时或被唤醒后重新持锁，二者都进入维护路径。
        _cond.wait_for(l, interval);
      } else
        // 未设置定时器时没有周期性检查期限。
        _cond.wait(l);

      // 醒来后优先响应退出，即使同时有重开请求也不再访问日志和心跳表。
      if (_exit_thread) {
        break;
      }

      // 重开标志在等待之后检查，已置位的多次请求可合并为一次操作。
      if (_reopen_logs) {
        // 在服务线程上调用日志对象，提交请求的线程无需自行打开文件。
        _cct->_log->reopen_log_file();
        // 清除的是本次请求，调用返回并不表示文件一定打开成功。
        _reopen_logs = false;
      }
      // 心跳表只在配置了路径且健康检查通过时尝试更新时间戳。
      _cct->_heartbeat_map->check_touch_file();

      // refresh the perf coutners
      // 维护轮次也由日志通知触发，因此刷新不局限于周期超时。
      _cct->_refresh_perf_values();
    }
    return NULL;
  }

  // 请求异步重开文件，此入口不等待实际重开。
  void reopen_logs()
  {
    // 与工作循环串行设置标志，避免同一轮的清除覆盖后来的请求。
    std::lock_guard l(_lock);
    _reopen_logs = true;
    // 通知只唤醒正在等待的线程，重开意图由布尔标志保存。
    _cond.notify_all();
  }

  // 将停止意图保留到工作循环观察到它为止。
  void exit_thread()
  {
    // 与等待前后的退出检查共用互斥锁，避免检查和入睡之间丢失停止请求。
    std::lock_guard l(_lock);
    _exit_thread = true;
    // 即使心跳间隔为零也能唤醒等待者，真正退出由外层等待确认。
    _cond.notify_all();
  }

private:
  // 保护两个请求标志和条件等待，外层自旋锁只管线程指针。
  ceph::mutex _lock = ceph::make_mutex("CephContextServiceThread::_lock");
  // 退出和重开日志共用唤醒通道，醒来后依据标志区分。
  ceph::condition_variable _cond;
  // 单个待办位不记录累计请求次数。
  bool _reopen_logs;
  // 一旦置位就不再复用该线程对象。
  bool _exit_thread;
  // 非持有指针，析构上下文时必须等待本线程停止使用它。
  CephContext *_cct;
};
}

/**
 * observe logging config changes
 *
 * The logging subsystem sits below most of the ceph code, including
 * the config subsystem, to keep it simple and self-contained.  Feed
 * logging-related config changes to the log.
 */
// 将配置代理的变更键转换成日志对象可直接使用的开关、阈值和目标。
class LogObs : public md_config_obs_t {
  // 借用上下文拥有的日志对象，观察者先于日志销毁。
  ceph::logging::Log *log;
  // 配置代理在自身锁外调用观察者，此锁串行化同一个观察者的多次更新。
  ceph::mutex lock;

public:
  // 构造时只保存目标，配置由登记后的通知传入。
  explicit LogObs(ceph::logging::Log *l)
    : log(l), lock(ceph::make_mutex("log_obs")) {
  }

  // 声明触发回调的键，既包含输出开关也包含远端目标和身份信息。
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return std::vector<std::string>{
      "log_file"s,
      "log_max_new"s,
      "log_max_recent"s,
      "log_to_file"s,
      "log_to_syslog"s,
      "err_to_syslog"s,
      "log_stderr_prefix"s,
      "log_to_stderr"s,
      "err_to_stderr"s,
      "log_to_graylog"s,
      "err_to_graylog"s,
      "log_graylog_host"s,
      "log_graylog_port"s,
      "log_to_journald"s,
      "err_to_journald"s,
      "log_coarse_timestamps"s,
      "fsid"s,
      "host"s
    };
  }

  // 同一批通知可涉及多个目标，各分支独立检查对应的变更键。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set <std::string> &changed) override {
    // 确保同一批设置级别、切换目标和更新元数据的步骤不会与另一批回调交错。
    std::unique_lock locker(lock);
    // stderr
    // 普通输出或错误输出任一改变都要重新计算标准错误阈值。
    if (changed.count("log_to_stderr") || changed.count("err_to_stderr")) {
      // 普通日志优先，关闭普通日志后按错误开关选择仅错误或全部关闭。
      int l = conf->log_to_stderr ? 99 : (conf->err_to_stderr ? -1 : -2);
      // 常规输出和崩溃输出使用同一阈值。
      log->set_stderr_level(l, l);
    }

    // syslog
    // 此处分支只检查普通系统日志开关，单改错误开关不会进入。
    if (changed.count("log_to_syslog")) {
      int l = conf->log_to_syslog ? 99 : (conf->err_to_syslog ? -1 : -2);
      // 同时设置两种输出场景的系统日志级别。
      log->set_syslog_level(l, l);
    }

    // file
    // 文件名和文件开关任一改变都要重新选择目标。
    if (changed.count("log_file") ||
	changed.count("log_to_file")) {
      // 开启时采用配置路径，关闭时以空路径撤销文件目标。
      if (conf->log_to_file) {
	log->set_log_file(conf->log_file);
      } else {
	// 清空目标路径，重开步骤据此关闭旧描述符。
	log->set_log_file({});
      }
      // 先更新路径再尝试重开，日志线程尚未启动时由其启动路径稍后打开。
      log->reopen_log_file();
    }

    // 标准错误前缀可独立变化，无需重开文件。
    if (changed.count("log_stderr_prefix")) {
      log->set_log_stderr_prefix(conf.get_val<std::string>("log_stderr_prefix"));
    }

    // 更新待处理日志队列的条目上限。
    if (changed.count("log_max_new")) {

      log->set_max_new(conf->log_max_new);
    }

    // 调整近期日志环形缓冲区可保留的条目数。
    if (changed.count("log_max_recent")) {
      log->set_max_recent(conf->log_max_recent);
    }

    // graylog
    // 任一远端输出开关变化都要同时更新级别和发送器状态。
    if (changed.count("log_to_graylog") || changed.count("err_to_graylog")) {
      int l = conf->log_to_graylog ? 99 : (conf->err_to_graylog ? -1 : -2);
      log->set_graylog_level(l, l);

      // 至少一种输出启用时，用当前主机名和集群标识启动发送器。
      if (conf->log_to_graylog || conf->err_to_graylog) {
	log->start_graylog(conf->host, conf.get_val<uuid_d>("fsid"));
      // 前一分支已排除任一开关开启的情况，走到这里时两者都关闭。
      } else if (! (conf->log_to_graylog && conf->err_to_graylog)) {
	// 关闭发送器后，以下依赖发送器的地址和身份更新会跳过。
	log->stop_graylog();
      }
    }

    // 只有发送器存在且目标主机或端口变化时才更新目的地。
    if (log->graylog() && (changed.count("log_graylog_host") || changed.count("log_graylog_port"))) {
      log->graylog()->set_destination(conf->log_graylog_host, conf->log_graylog_port);
    }

    // journald
    // 根据普通和错误输出开关重新计算系统日志服务的接收级别。
    if (changed.count("log_to_journald") || changed.count("err_to_journald")) {
      int l = conf.get_val<bool>("log_to_journald") ? 99 : (conf.get_val<bool>("err_to_journald") ? -1 : -2);
      log->set_journald_level(l, l);

      // 仅错误模式也需要启动写入器，两种输出都关闭时才停止。
      if (l > -2) {
        log->start_journald_logger();
      } else {
        // 两项都关闭时停止写入器，后续重新启用会再次调用启动入口。
        log->stop_journald_logger();
      }
    }

    // 时间戳精度单独更新，不影响已选择的输出目标。
    if (changed.find("log_coarse_timestamps") != changed.end()) {
      log->set_coarse_timestamps(conf.get_val<bool>("log_coarse_timestamps"));
    }

    // metadata
    // 发送器仍存在时同步主机名，后续记录使用新来源。
    if (log->graylog() && changed.count("host")) {
      log->graylog()->set_hostname(conf->host);
    }

    // 集群标识变化时更新远端日志元数据。
    if (log->graylog() && changed.count("fsid")) {
      log->graylog()->set_fsid(conf.get_val<uuid_d>("fsid"));
    }
  }
};


namespace ceph::common {
// cct config watcher
// 将配置值转成上下文可直接查询的特性集合和拓扑位置。
class CephContextObs : public md_config_obs_t {
  // 由上下文负责注销并删除观察者，回指不增加引用计数。
  CephContext *cct;

public:
  // 保留更新目标，构造期间不读取尚未加载的配置。
  explicit CephContextObs(CephContext *cct) : cct(cct) {}

  // 登记三个键，其中容器镜像只登记关注，不在此处执行更新。
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return {
      "enable_experimental_unrecoverable_data_corrupting_features"s,
      "crush_location"s,
      "container_image"s  // just so we don't hear complaints about it!
    };
  }

  // 全量重放和增量通知共用此入口，按本批键集独立触发更新。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set <std::string> &changed) override {
    // 只在收到实验特性键时重建集合，其他配置变更不影响既有许可。
    if (changed.count(
	  "enable_experimental_unrecoverable_data_corrupting_features")) {
      // 与查询共享同一把锁，读者不会看到清空后尚未填完的中间状态。
      std::lock_guard lg(cct->_feature_lock);

      // 配置给出的是完整列表，必须先移除已撤销的名称。
      cct->_experimental_features.clear();
      auto add_experimental_feature = [this] (auto feature) {
        // 把分割得到的片段复制到集合，重复名称只保留一次。
        cct->_experimental_features.emplace(std::string{feature});
      };
      // 用分号、逗号、等号、空格或制表符分隔各项。
      for_each_substr(conf->enable_experimental_unrecoverable_data_corrupting_features,
          ";,= \t", add_experimental_feature);

      // 开发环境只抑制这里的警告，不改变刚写入的许可集合。
      if (getenv("CEPH_DEV") == NULL) {
        // 空集合不产生启用警告，星号单独提示全部放行。
        if (!cct->_experimental_features.empty()) {
          if (cct->_experimental_features.count("*")) {
            lderr(cct) << "WARNING: all dangerous and experimental features are enabled." << dendl;
          } else {
            lderr(cct) << "WARNING: the following dangerous and experimental features are enabled: "
              << cct->_experimental_features << dendl;
          }
        }
      }

    }
    // 拓扑更新发生在特性锁之外，两个键可在同一批次分别生效。
    if (changed.count("crush_location")) {
      // 空配置或解析失败时位置对象保留原值，此回调不向配置代理返回错误。
      cct->crush_location.update_from_conf();
    }
  }
};
// perfcounter hooks

// 将管理套接字解析出的命令和参数交给所属上下文。
class CephContextHook : public AdminSocketHook {
  // 裸指针由注销命令并等待在途调用完成的析构顺序保护。
  CephContext *m_cct;

public:
  // 每个钩子固定转发给创建它的上下文。
  explicit CephContextHook(CephContext *cct) : m_cct(cct) {}

  // 配置命令使用参数表，结果和错误沿套接字提供的输出对象返回。
  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist& inbl,
	   Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    try {
      // 传递输出缓冲区地址，实际状态码由上下文分派入口决定。
      return m_cct->do_command(command, cmdmap, f, errss, &out);
    // 若仍有取参异常越过内层入口，则在套接字边界转成参数错误。
    } catch (const bad_cmd_get& e) {
      return -EINVAL;
    }
  }
};


// 为未提供消息流的调用方记录检查结果，并原样返回许可判断。
bool CephContext::check_experimental_feature_enabled(const std::string& feat)
{
  std::stringstream message;
  // 复用带输出流的查询，避免两种入口对通配符作不同解释。
  bool enabled = check_experimental_feature_enabled(feat, &message);
  lderr(this) << message.str() << dendl;
  return enabled;
}

// 在同一份许可集合上判断具体名称和全局通配符。
bool CephContext::check_experimental_feature_enabled(const std::string& feat,
						     std::ostream *message)
{
  // 与观察者清空和重填集合互斥，消息写完才释放锁。
  std::unique_lock<ceph::spinlock> lg(_feature_lock);

  // 精确命中或星号任一成立即允许，空集合默认拒绝。
  bool enabled = (_experimental_features.count(feat) ||
		  _experimental_features.count("*"));

  // 允许时仍写风险提示，拒绝时向同一条流写出启用方法。
  if (enabled) {
    (*message) << "WARNING: experimental feature '" << feat << "' is enabled\n";
    (*message) << "Please be aware that this feature is experimental, untested,\n";
    (*message) << "unsupported, and may result in data corruption, data loss,\n";
    (*message) << "and/or irreparable damage to your cluster.  Do not use\n";
    (*message) << "feature with important data.\n";
  } else {
    // 未命中时只给出配置建议，查询本身不会修改许可集合。
    (*message) << "*** experimental feature '" << feat << "' is not enabled ***\n";
    (*message) << "This feature is marked as experimental, which means it\n";
    (*message) << " - is untested\n";
    (*message) << " - is unsupported\n";
    (*message) << " - may corrupt your data\n";
    (*message) << " - may break your cluster is an unrecoverable fashion\n";
    (*message) << "To enable this feature, add this to your ceph.conf:\n";
    (*message) << "  enable experimental unrecoverable data corrupting features = " << feat << "\n";
  }
  return enabled;
}

// 在命令分派边界把参数类型异常转换为错误文本和负错误码。
[[gnu::noinline]] int CephContext::do_command(std::string_view command, const cmdmap_t& cmdmap,
			    Formatter *f,
			    std::ostream& ss,
			    bufferlist *out)
{
  try {
    // 正常分支保留各命令自己的返回值。
    return _do_command(command, cmdmap, f, ss, out);
  // 参数类型不符时保留异常说明，调用方无需捕获此异常。
  } catch (const bad_cmd_get& e) {
    ss << e.what();
    return -EINVAL;
  }
}

#pragma GCC push_options
#pragma GCC optimize ("O0")
static void leak_some_memory(CephContext* cc) {
  lgeneric_derr(cc) << "Leaking some memory" << dendl;
  volatile char *foo = new char[1234];
  (void)foo;
}
#pragma GCC pop_options

// 根据已登记的命令选择处理分支，配置修改通过本实例的代理生效。
int CephContext::_do_command(
  std::string_view command, const cmdmap_t& cmdmap,
  Formatter *f,
  std::ostream& ss,
  bufferlist *out)
{
  int r = 0;
  lgeneric_dout(this, 1) << "do_command '" << command << "' '" << cmdmap << "'"
			 << dendl;
  ceph_assert_always(!(command == "assert" && _conf->debug_asok_assert_abort));
  if (command == "abort") {
    if (_conf->debug_asok_assert_abort) {
      ceph_abort();
    } else {
      return -EPERM;
    }
  }
  if (command == "leak_some_memory") {
    leak_some_memory(this);
  }
  else if (command == "perfcounters_dump" || command == "1" ||
      command == "perf dump") {
    std::string logger;
    std::string counter;
    cmd_getval(cmdmap, "logger", logger);
    cmd_getval(cmdmap, "counter", counter);
    _perf_counters_collection->dump_formatted(f, false, select_labeled_t::unlabeled,
                                              logger, counter);
  }
  else if (command == "perfcounters_schema" || command == "2" ||
    command == "perf schema") {
    _perf_counters_collection->dump_formatted(f, true, select_labeled_t::unlabeled);
  }
  else if (command == "counter dump") {
    _perf_counters_collection->dump_formatted(f, false, select_labeled_t::labeled);
  }
  else if (command == "counter schema") {
    _perf_counters_collection->dump_formatted(f, true, select_labeled_t::labeled);
  }
  else if (command == "perf histogram dump") {
    std::string logger;
    std::string counter;
    cmd_getval(cmdmap, "logger", logger);
    cmd_getval(cmdmap, "counter", counter);
    _perf_counters_collection->dump_formatted_histograms(f, false, logger,
                                                         counter);
  }
  else if (command == "perf histogram schema") {
    _perf_counters_collection->dump_formatted_histograms(f, true);
  }
  else if (command == "perf reset") {
    std::string var;
    std::string section(command);
    f->open_object_section(section.c_str());
    if (!cmd_getval(cmdmap, "var", var)) {
      f->dump_string("error", "syntax error: 'perf reset <var>'");
    } else {
     if(!_perf_counters_collection->reset(var))
        f->dump_stream("error") << "Not find: " << var;
     else
       f->dump_string("success", std::string(command) + ' ' + var);
    }
    f->close_section();
  }
  else {
    std::string section(command);
    boost::replace_all(section, " ", "_");
    f->open_object_section(section.c_str());
    if (command == "config show") {
      _conf.show_config(f);
    }
    // 撤销运行时覆盖项，允许低优先级来源重新成为有效值。
    else if (command == "config unset") {
      std::string var;
      // 缺少名称时直接返回参数错误，不触碰配置。
      if (!(cmd_getval(cmdmap, "var", var))) {
	r = -EINVAL;
      } else {
        // 只移除覆盖层，不改写原配置文件。
        r = _conf.rm_val(var.c_str());
        // 未找到覆盖项也按已撤销处理，其他错误保留并跳过通知。
        if (r < 0 && r != -ENOENT) {
          ss << "error unsetting '" << var << "': "
	     << cpp_strerror(r);
        } else {
          // 在已确定集群名时收集待处理变更并通知观察者，再把缺项结果归零。
          _conf.apply_changes(&ss);
	  // 将不存在的覆盖项视为已经达到目标，使重复撤销也能成功。
	  r = 0;
        }
      }

    }
    // 设置命令只修改当前上下文的运行时配置。
    else if (command == "config set") {
      std::string var;
      std::vector<std::string> val;

      // 名称和值列表都必须存在，缺少任一项都不提交修改。
      if (!(cmd_getval(cmdmap, "var", var)) ||
          !(cmd_getval(cmdmap, "val", val))) {
	r = -EINVAL;
      } else {
	// val may be multiple words
	// 先以空格重新连接各词，保留多词选项值。
	auto valstr = str_join(val, " ");
        // 由配置代理校验并设置覆盖值，通知留到应用变更阶段。
        r = _conf.set_val(var.c_str(), valstr.c_str());
        // 设置失败时把原因交给外层错误流，本分支不调用观察者。
        if (r < 0) {
          ss << "error setting '" << var << "' to '" << valstr << "': "
	     << cpp_strerror(r);
        } else {
	  // 局部流收集应用变更的说明，与外层错误流分开。
	  std::stringstream ss;
          // 配置代理在自身锁内收集变更，再在锁外调用对应观察者。
          _conf.apply_changes(&ss);
	  f->dump_string("success", ss.str());
        }
      }
    // 查询当前有效值，包含已经生效的运行时覆盖。
    } else if (command == "config get") {
      std::string var;
      // 缺少键名时不尝试查值。
      if (!cmd_getval(cmdmap, "var", var)) {
	r = -EINVAL;
      } else {
	// 提供包含终止符在内的四千零九十六字节空间，不请求动态分配。
	char buf[4096];
	// FIPS zeroization audit 20191115: this memset is not security related.
	memset(buf, 0, sizeof(buf));
	char *tmp = buf;
	// 通过指针地址传入固定缓冲区，内容过长会返回负的 ENAMETOOLONG。
	r = _conf.get_val(var.c_str(), &tmp, sizeof(buf));
	// 失败时只报告错误，不把可能截断的文本当作有效值返回。
	if (r < 0) {
	  ss << "error getting '" << var << "': " << cpp_strerror(r);
	} else {
	  f->dump_string(var.c_str(), buf);
	}
      }
    } else if (command == "config help") {
      std::string var;
      if (cmd_getval(cmdmap, "var", var)) {
        // Output a single one
        std::string key = ConfFile::normalize_key_name(var);
	auto schema = _conf.get_schema(key);
        if (!schema) {
          ss << "Setting not found: '" << key << "'";
	  r = -ENOENT;
        } else {
          f->dump_object("option", *schema);
        }
      } else {
        // Output all
        f->open_array_section("options");
        for (const auto &option : ceph_options) {
          f->dump_object("option", option);
        }
        f->close_section();
      }
    } else if (command == "config diff") {
      f->open_object_section("diff");
      _conf.diff(f);
      f->close_section(); // unknown
    } else if (command == "config diff get") {
      std::string setting;
      f->open_object_section("diff");
      _conf.diff(f, setting);
      f->close_section(); // unknown
    }
    // 将注入的参数交由配置代理按命令行语法处理。
    else if (command == "injectargs") {
      std::vector<std::string> argsvec;
      cmd_getval(cmdmap, "injected_args", argsvec);
      // 空参数列表保持初始成功状态，不触发注入。
      if (!argsvec.empty()) {
	auto args = joinify<std::string>(argsvec.begin(), argsvec.end(), " ");
	// 代理内部已收集变更并通知观察者，此处直接返回解析状态。
	r = _conf.injectargs(args, &ss);
      }
    }
    else if (command == "log flush") {
      _log->flush();
    }
    else if (command == "log dump") {
      _log->dump_recent();
    }
    else if (command == "log reopen") {
      _log->reopen_log_file();
    }
#ifdef WITH_CPUTRACE
    else if (command == "cputrace start") {
      cputrace_start(f);
    }
    else if (command == "cputrace stop") {
      cputrace_stop(f);
    }
    else if (command == "cputrace dump") {
      std::string logger;
      std::string counter;
      cmd_getval(cmdmap, "logger", logger);
      cmd_getval(cmdmap, "counter", counter);
      cputrace_dump(f, logger, counter);
    }
    else if (command == "cputrace reset") {
      cputrace_reset(f);
    }
#endif
    else {
      ceph_abort_msg("registered under wrong command?");    
    }
    f->close_section();
  }
  lgeneric_dout(this, 1) << "do_command '" << command << "' '" << cmdmap
		         << "' result is " << out->length() << " bytes" << dendl;
  // 返回配置操作的状态，输出缓冲区长度不能替代错误码。
  return r;
}

// 普通入口不指定日志工厂，委托统一构造路径建立各项服务。
CephContext::CephContext(uint32_t module_type_,
                         enum code_environment_t code_env,
                         int init_flags_)
  : CephContext(module_type_, create_options{code_env, init_flags_, nullptr})
{}

// 从一份初始引用开始创建上下文，在服务线程启动前完成依赖装配。
CephContext::CephContext(uint32_t module_type_,
			 const create_options& options)
  : nref(1),
    // 只有守护进程环境使用对应的配置默认值。
    _conf{options.code_env == CODE_ENVIRONMENT_DAEMON},
    _log(NULL),
    // 保存实体类型和初始化标志，延迟到全局启动阶段使用。
    _module_type(module_type_),
    _init_flags(options.init_flags),
    // 尚未指定目标身份，用户和组编号都从零开始。
    _set_uid(0),
    _set_gid(0),
    _set_uid_string(),
    _set_gid_string(),
    // 加密初始化需要后续显式调用，服务线程同样尚未创建。
    _crypto_inited(0),
    _service_thread(NULL),
    _log_obs(NULL),
    _admin_socket(NULL),
    _perf_counters_collection(NULL),
    _perf_counters_conf_obs(NULL),
    _heartbeat_map(NULL),
    _plugin_registry(NULL),
#ifdef CEPH_DEBUG_MUTEX
    _lockdep_obs(NULL),
#endif
    _msgr_hook(nullptr),
    // 拓扑位置对象通过当前实例访问配置。
    crush_location(this)
{
  // 调用方可注入日志工厂，两种路径都使用本实例配置中的子系统表。
  if (options.create_log) {
    // 接管工厂返回的日志对象，后续观察者要求该对象有效。
    _log = options.create_log(&_conf->subsys);
  } else {
    // 未提供工厂时由上下文直接分配日志对象。
    _log = new ceph::logging::Log(&_conf->subsys);
  }

  // 先建立日志更新目标，再向配置代理登记关注键。
  _log_obs = new LogObs(_log);
  _conf.add_observer(_log_obs);

  // 另设观察者维护特性开关和拓扑位置，避免它们依赖日志观察者。
  _cct_obs = new CephContextObs(this);
  _conf.add_observer(_cct_obs);
#ifdef CEPH_DEBUG_MUTEX
  _lockdep_obs = new LockdepObs(this);
  _conf.add_observer(_lockdep_obs);
#endif
  // 在启动后台服务前准备计数器的归属集合。
  _perf_counters_collection = new PerfCountersCollection(this);
 
  // 先创建可登记命令的套接字对象，监听路径要等配置加载完毕。
  _admin_socket = new AdminSocket(this);
  // 心跳表由服务线程周期访问，也供工作线程登记状态。
  _heartbeat_map = new HeartbeatMap(this);

  // 每个上下文独立持有插件注册表。
  _plugin_registry = new PluginRegistry(this);

  // 多个命令共用一个转发钩子，析构时按钩子统一注销。
  _admin_hook = new CephContextHook(this);
  _admin_socket->register_command("assert", _admin_hook, "");
  _admin_socket->register_command("abort", _admin_hook, "");
  _admin_socket->register_command("leak_some_memory", _admin_hook, "");
  _admin_socket->register_command("perfcounters_dump", _admin_hook, "");
  _admin_socket->register_command("1", _admin_hook, "");
  _admin_socket->register_command("perf dump name=logger,type=CephString,req=false name=counter,type=CephString,req=false", _admin_hook, "dump non-labeled counters and their values");
  _admin_socket->register_command("perfcounters_schema", _admin_hook, "");
  _admin_socket->register_command("perf histogram dump name=logger,type=CephString,req=false name=counter,type=CephString,req=false", _admin_hook, "dump perf histogram values");
  _admin_socket->register_command("2", _admin_hook, "");
  _admin_socket->register_command("perf schema", _admin_hook, "dump non-labeled counters schemas");
  _admin_socket->register_command("counter dump", _admin_hook, "dump all labeled and non-labeled counters and their values");
  _admin_socket->register_command("counter schema", _admin_hook, "dump all labeled and non-labeled counters schemas");
  _admin_socket->register_command("perf histogram schema", _admin_hook, "dump perf histogram schema");
  _admin_socket->register_command("perf reset name=var,type=CephString", _admin_hook, "perf reset <name>: perf reset all or one perfcounter name");
  _admin_socket->register_command("config show", _admin_hook, "dump current config settings");
  _admin_socket->register_command("config help name=var,type=CephString,req=false", _admin_hook, "get config setting schema and descriptions");
  // 设置命令允许值由多个词组成，分派时再连接为字符串。
  _admin_socket->register_command("config set name=var,type=CephString name=val,type=CephString,n=N",  _admin_hook, "config set <field> <val> [<val> ...]: set a config variable");
  // 撤销和查询命令都只需一个选项名。
  _admin_socket->register_command("config unset name=var,type=CephString",  _admin_hook, "config unset <field>: unset a config variable");
  _admin_socket->register_command("config get name=var,type=CephString", _admin_hook, "config get <field>: get the config value");
  _admin_socket->register_command(
      "config diff", _admin_hook,
      "dump diff of current config and default config");
  _admin_socket->register_command(
      "config diff get name=var,type=CephString", _admin_hook,
      "dump diff get <field>: dump diff of current and default config setting <field>");
  // 登记参数注入入口，允许一次传入多个参数。
  _admin_socket->register_command("injectargs name=injected_args,type=CephString,n=N", _admin_hook, "inject configuration arguments into running daemon"),
  _admin_socket->register_command("log flush", _admin_hook, "flush log entries to log file");
  _admin_socket->register_command("log dump", _admin_hook, "dump recent log entries to log file");
  _admin_socket->register_command("log reopen", _admin_hook, "reopen log file");

#ifdef WITH_CPUTRACE
  _admin_socket->register_command("cputrace start", _admin_hook, "start cpu profiling");
  _admin_socket->register_command("cputrace stop", _admin_hook, "stop cpu profiling");
  _admin_socket->register_command("cputrace reset", _admin_hook, "reset cpu profiling");
  _admin_socket->register_command("cputrace dump name=logger,type=CephString,req=false name=counter,type=CephString,req=false", _admin_hook, "dump cpu profiling results");
#endif

  // 随机源和管理器由智能指针接管，管理器还要访问当前上下文。
  _crypto_random.reset(new CryptoRandom());
  _crypto_mgr.reset(new CryptoManager(this));

  // 以关联对象持有内存池观察者，派生前不丢弃，清空对象表时自动注销。
  lookup_or_create_singleton_object<MempoolObs>("mempool_obs", false, this);
}

// 在同一临界区选择首次创建或修改已有的通信钩子。
void CephContext::modify_msgr_hook(
    std::function<AdminSocketHook*(void)> create,
    std::function<void(AdminSocketHook*)> add) {
  // 两个回调都在锁内执行，不能递归进入本接口。
  std::lock_guard l{_msgr_hook_lock};
  // 已有钩子时借出指针，通信实例构造和析构分别可在其中登记和移除自身。
  if (_msgr_hook) {
    add(_msgr_hook.get());
  } else {
    // 仅首次走创建路径，由返回的指针决定是否持有钩子。
    _msgr_hook.reset(create());
  }
}

// 按依赖顺序停止后台访问并撤销回调，最后释放日志和加密设施。
CephContext::~CephContext()
{
  // 先让关联对象析构，此时内存池观察者仍能访问配置代理和管理套接字。
  associated_objs.clear();
  // 等待服务循环退出，之后才可销毁心跳表和计数集合。
  join_service_thread();

  // 正常停止路径可能已撤下计数器，仅在仍有实例时补做清理。
  if (_cct_perf) {
    _perf_counters_collection->remove(_cct_perf);
    delete _cct_perf;
    _cct_perf = NULL;
  }

  // 释放插件注册表时日志和配置仍然有效。
  delete _plugin_registry;

  // 只有创建过通信钩子才需注销它登记的命令。
  if (_msgr_hook) {
    _admin_socket->unregister_commands(_msgr_hook.get());
  }
  // 注销会等待正在处理的命令结束，随后才可删除被借用的钩子。
  _admin_socket->unregister_commands(_admin_hook);
  delete _admin_hook;
  // 所有上述命令入口都已撤销，再释放套接字对象。
  delete _admin_socket;

  // 服务线程已停止检查心跳文件，可以释放其访问的表。
  delete _heartbeat_map;

  // 释放集合后清空指针，结束本实例的计数服务。
  delete _perf_counters_collection;
  _perf_counters_collection = NULL;

  delete _perf_counters_conf_obs;
  _perf_counters_conf_obs = NULL;

  // 配置代理移除登记并等待在途通知释放引用，之后才能删除观察者。
  _conf.remove_observer(_log_obs);
  delete _log_obs;
  _log_obs = NULL;

  // 同样先停止特性和位置更新，再删除回指当前实例的观察者。
  _conf.remove_observer(_cct_obs);
  delete _cct_obs;
  _cct_obs = NULL;
#ifdef CEPH_DEBUG_MUTEX
  _conf.remove_observer(_lockdep_obs);
  delete _lockdep_obs;
  _lockdep_obs = NULL;
#endif
  // 日志观察者已退出，停止日志线程后才能删除其目标。
  _log->stop();
  delete _log;
  _log = NULL;

  // 先销毁依赖上下文的管理器，再处理配对的关闭操作。
  _crypto_mgr.reset();
  // 未初始化或已完全配对时无需再关闭。
  if (_crypto_inited > 0) {
    // 析构最多代为归还一次初始化，额外持有的次数必须先由调用方配对。
    ceph_assert(_crypto_inited == 1);  // or else someone explicitly did
				  // init but not shutdown
    // 归还剩余的一份初始化记录，使计数回到零。
    shutdown_crypto();
  }
}

// 原子递减选出唯一的最后持有者，由该线程同步完成析构。
void CephContext::put() {
  if (--nref == 0) {
    ANNOTATE_HAPPENS_AFTER(&nref);
    ANNOTATE_HAPPENS_BEFORE_FORGET_ALL(&nref);
    // 同一进程可有多个上下文，仅清除指向当前实例的全局别名。
    if (g_ceph_context == this)
      g_ceph_context = nullptr;
    // 此后当前对象和所有借用其成员的裸指针都已失效。
    delete this;
  } else {
    ANNOTATE_HAPPENS_BEFORE(&nref);
  }
}

// 以实例内的嵌套计数合并多次初始化，调用方须串行配对。
void CephContext::init_crypto()
{
  // 后置递增用旧值判断是否首次进入，重复调用只增加计数。
  if (_crypto_inited++ == 0) {
    TOPNSPC::crypto::init();
  }
}

// 收回一份初始化记录，仅在最后一次归还时进入关闭入口。
void CephContext::shutdown_crypto()
{
  // 先减再判断，要求调用时仍有尚未归还的初始化记录。
  if (--_crypto_inited == 0) {
    // 传入进程是否处于库模式，当前底层实现的关闭函数为空。
    TOPNSPC::crypto::shutdown(g_code_env == CODE_ENVIRONMENT_LIBRARY);
  }
}

// 首次启动时先准备工作循环所需资源，再执行锁外的配置和监听步骤。
void CephContext::start_service_thread()
{
  {
    // 把检查线程指针和创建线程放在同一临界区，避免重复启动。
    std::lock_guard lg(_service_thread_lock);
    // 指针已发布就直接返回，不等待另一调用的锁外初始化完成。
    if (_service_thread) {
      return;
    }

    // create the counters before the thread, whose loop reads them
    // 禁用默认计数器时仍启动服务线程，刷新路径会检查对应指针。
    if (!(get_init_flags() & CINIT_FLAG_NO_CCT_PERF_COUNTERS)) {
      _enable_perf_counter();
    }

    // 先保存线程对象供重开和停止路径定位，再启动其工作循环。
    _service_thread = new CephContextServiceThread(this);
    // 线程从此可以进入工作循环，后面的观察者重放尚未执行。
    _service_thread->create("service");
  }

  // make logs flush on_exit()
  // 在创建锁之外按配置注册进程退出时的日志刷新。
  if (_conf->log_flush_on_exit)
    _log->set_flush_on_exit();

  // Trigger callbacks on any config observers that were waiting for
  // it to become safe to start threads.
  // 标记配置进入允许启动线程的阶段，此后常规文件解析入口会拒绝重新加载。
  _conf.set_safe_to_start_threads();
  // 重放所有观察者关注的键，使依赖线程就绪的组件应用当前配置。
  _conf.call_all_observers();

  // start admin socket
  // 路径非空才启动监听，此处未把初始化失败传回调用方。
  if (_conf->admin_socket.length())
    _admin_socket->init(_conf->admin_socket);
}

// 把重开请求转交现存线程，未启动或已摘除时直接忽略。
void CephContext::reopen_logs()
{
  // 检查和转交期间保持指针锁，避免停止路径同时取走并删除线程。
  std::lock_guard lg(_service_thread_lock);
  if (_service_thread)
    // 持有外层锁时进入线程内部的标志锁，只提交请求。
    _service_thread->reopen_logs();
}

void CephContext::check_debug_level_guard()
{
  auto threshold = _conf.get_val<int64_t>("high_debug_level_threshold");
  if (threshold <= 0) {
    return;
  }
  auto timeout = _conf.get_val<std::chrono::seconds>("high_debug_level_reset_timeout");

  auto actions = _debug_level_guard.check(_conf->subsys, threshold, timeout);

  for (auto& a : actions) {
    auto val = std::to_string(a.to_log) + "/" + std::to_string(a.to_gather);
    _conf.set_val(a.name, val);

    lgeneric_derr(this) << "Auto-reverted " << a.name
      << " from " << a.from_level
      << " to " << val
      << " after " << timeout.count() << "s"
      << " (high_debug_level_threshold=" << threshold << ")"
      << dendl;
  }
  if (!actions.empty()) {
    _conf.apply_changes(nullptr);
  }
}

// 从上下文摘下服务线程，等待全部维护动作结束后再回收资源。
void CephContext::join_service_thread()
{
  // 与创建和重开请求互斥，只有取得非空指针的路径负责后续回收。
  std::unique_lock<ceph::spinlock> lg(_service_thread_lock);

  CephContextServiceThread *thread = _service_thread;
  // 未启动或已摘下时无需再次等待和删除。
  if (!thread) {
    return;
  }
  // 先撤销共享入口，后续重开请求无法再取得该对象。
  _service_thread = NULL;

  // 在获取线程内部锁和执行阻塞等待之前释放外层自旋锁。
  lg.unlock();

  // 设置退出标志并通知条件变量，解除无期限等待。
  thread->exit_thread();
  // 等到工作循环真正返回，才能释放线程对象和它访问的计数器。
  thread->join();
  // 等待结束后才删除含有内部锁和条件变量的线程对象。
  delete thread;

  // 与启动时的标志对应，启用过默认计数器时撤销注册并释放。
  if (!(get_init_flags() & CINIT_FLAG_NO_CCT_PERF_COUNTERS))
    _disable_perf_counter();
}

// 返回创建时保存的实体类别，供公共逻辑区分模块。
uint32_t CephContext::get_module_type() const
{
  return _module_type;
}

// 早期初始化重新确定选项时整体覆盖位掩码，不与旧值合并。
void CephContext::set_init_flags(int flags)
{
  _init_flags = flags;
}

// 读取当前初始化选项，运行期未在此处提供并发写入保护。
int CephContext::get_init_flags() const
{
  return _init_flags;
}

// 返回所属集合的借用指针，访问期限受上下文寿命限制。
PerfCountersCollection *CephContext::get_perfcounters_collection()
{
  return _perf_counters_collection;
}

void CephContext::_enable_perf_counter()
{
  assert(!_cct_perf);
  PerfCountersBuilder plb(this, "cct", l_cct_first, l_cct_last);
  plb.add_u64(l_cct_total_workers, "total_workers", "Total workers");
  plb.add_u64(l_cct_unhealthy_workers, "unhealthy_workers", "Unhealthy workers");
  _cct_perf = plb.create_perf_counters();
  _perf_counters_collection->add(_cct_perf);

  assert(_mempool_perf_names.empty());
  assert(_mempool_perf_descriptions.empty());
  _mempool_perf_names.reserve(mempool::num_pools * 2);
  _mempool_perf_descriptions.reserve(mempool::num_pools * 2);
  for (unsigned i = 0; i < mempool::num_pools; ++i) {
    std::string n = mempool::get_pool_name(mempool::pool_index_t(i));
    _mempool_perf_names.push_back(n + "_bytes"s);
    _mempool_perf_descriptions.push_back(
      "mempool "s + n + " total bytes");
    _mempool_perf_names.push_back(n + "_items"s);
    _mempool_perf_descriptions.push_back(
      "mempool "s + n + " total items"s);
  }

  PerfCountersBuilder plb2(this, "mempool", l_mempool_first,
			  l_mempool_first + 1 + 2*mempool::num_pools);
  unsigned l = l_mempool_first + 1;
  for (unsigned i = 0; i < mempool::num_pools; ++i) {
    plb2.add_u64(l++, _mempool_perf_names[i*2].c_str(),
		 _mempool_perf_descriptions[i*2].c_str());
    plb2.add_u64(l++, _mempool_perf_names[i*2+1].c_str(),
		 _mempool_perf_descriptions[i*2+1].c_str());
  }
  _mempool_perf = plb2.create_perf_counters();
  _perf_counters_collection->add(_mempool_perf);

  service_unique_id = _conf.get_val<std::string>("service_unique_id");
  if (!service_unique_id.empty()) {
    PerfCountersBuilder plb(this, "service_unique_id", l_service_first,
			    l_service_last);
    plb.add_u64(l_service_unique_id, service_unique_id.c_str(),
		"Unique ID for this service");
    _service_perf = plb.create_perf_counters();
    _perf_counters_collection->add(_service_perf);
    _service_perf->set(l_service_unique_id, 0);
  }
}

void CephContext::_disable_perf_counter()
{
  if (!_cct_perf) {
    return;
  }
  _perf_counters_collection->remove(_cct_perf);
  delete _cct_perf;
  _cct_perf = nullptr;

  _perf_counters_collection->remove(_mempool_perf);
  delete _mempool_perf;
  _mempool_perf = nullptr;
  _mempool_perf_names.clear();
  _mempool_perf_descriptions.clear();

  if (_service_perf) {
    _perf_counters_collection->remove(_service_perf);
    delete _service_perf;
    _service_perf = nullptr;
  }
}

void CephContext::_refresh_perf_values()
{
  if (_cct_perf) {
    _cct_perf->set(l_cct_total_workers, _heartbeat_map->get_total_workers());
    _cct_perf->set(l_cct_unhealthy_workers, _heartbeat_map->get_unhealthy_workers());
  }
  if (_mempool_perf) {
    unsigned l = l_mempool_first + 1;
    for (unsigned i = 0; i < mempool::num_pools; ++i) {
      mempool::pool_t& p = mempool::get_pool(mempool::pool_index_t(i));
      _mempool_perf->set(l++, p.allocated_bytes());
      _mempool_perf->set(l++, p.allocated_items());
    }
  }
}

// 取得管理套接字对象，非空不代表已经成功绑定监听路径。
AdminSocket *CephContext::get_admin_socket()
{
  return _admin_socket;
}

// 未派生子进程时，在启动静止期单独清理临时通信栈。
void CephContext::drop_temp_messenger_obj()
{
  // 此处没有取得关联对象锁，调用期间不能并发创建或使用待删对象。
  auto i = associated_objs.begin();
  while (i != associated_objs.end()) {
    // 以名称包含网络栈标识为准，不按类型索引筛选。
    if (i->first.first.find("AsyncMessenger::NetworkStack") != std::string::npos) {
      i = associated_objs.erase(i);
      // 删除首个匹配节点就结束，即使还有其他传输类型也不会继续删除。
      break;
    } else {
      ++i;
    }
  }
}

// 派生前先通知已有观察者，再析构标为不可跨派生保留的实例。
void CephContext::notify_pre_fork()
{
  {
    // 注册与遍历互斥，回调执行期间不能重入注册入口。
    std::lock_guard lg(_fork_watchers_lock);
    // 按登记顺序逐个调用，回调返回后才进入下一项。
    for (auto &&t : _fork_watchers) {
      t->handle_pre_fork();
    }
  }
  {
    // note: we don't hold a lock here, but we assume we are idle at
    // fork time, which happens during process init and startup.
    // 此处已释放观察者锁，遍历依赖启动期间没有并发访问关联对象。
    auto i = associated_objs.begin();
    while (i != associated_objs.end()) {
      // 只按名称匹配清理表，同名不同类型的节点也会一并删除。
      if (associated_objs_drop_on_fork.count(i->first.first)) {
	// 使用擦除返回的后继继续遍历，避免跳过相邻的待删节点。
	i = associated_objs.erase(i);
      } else {
	// 保留未标记的对象，手动前进到下一个节点。
	++i;
      }
    }
    // 本轮标记已用完，子进程重新创建对象时再决定清理策略。
    associated_objs_drop_on_fork.clear();
  }
}

// 在子进程恢复阶段通知原有观察者，不自动重建已清理的对象。
void CephContext::notify_post_fork()
{
  // 与注册端使用相同的锁，确保遍历期间列表不会扩容。
  std::lock_guard lg(_fork_watchers_lock);
  // 各观察者按原登记顺序执行恢复动作。
  for (auto &&t : _fork_watchers)
    t->handle_post_fork();
}

// 从监视器映射提取地址快照，供后续构造初始映射时优先使用。
void CephContext::set_mon_addrs(const MonMap& mm) {
  std::vector<entity_addrvec_t> mon_addrs;
  // 每个监视器贡献一组公开地址，保留组内的多个协议地址。
  for (auto& i : mm.mon_info) {
    mon_addrs.push_back(i.second.public_addrs);
  }

  // 收集完成后一次替换共享列表，空映射也会替换先前缓存。
  set_mon_addrs(mon_addrs);
}
}
#endif	// WITH_CRIMSON
