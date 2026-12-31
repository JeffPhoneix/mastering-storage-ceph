// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_LOGCLIENT_H
#define CEPH_LOGCLIENT_H

#include <atomic>
#include <deque>
#include <map>
#include <string>

#include "common/LogEntry.h"
#include "common/ceph_mutex.h"
#include "common/ostream_temp.h"
#include "common/ref.h"
#include "include/health.h"
#include "include/uuid.h"

class LogClient;
class MLog;
class MLogAck;
class Messenger;
class MonMap;
class Message;
struct uuid_d;
struct Connection;

class LogChannel;

namespace ceph {
namespace logging {
  class Graylog;
}
}

// 保存单个通道解析出的配置，开关仍是文本，应用时再判断真值。
struct clog_targets_conf_t {
  // 控制是否向监视器队列追加条目。
  std::string log_to_monitors;
  // 控制是否尝试本机系统日志输出。
  std::string log_to_syslog;
  // 保存系统日志设施名，供接收端按来源分类。
  std::string log_channels;
  // 保存系统日志接收的严重性门槛。
  std::string log_prios;
  // 决定是否保留本通道的远端发送器。
  std::string log_to_graylog;
  // 接收压缩日志数据报的目标主机。
  std::string log_to_graylog_host;
  // 端口保留为配置字符串，转成零时不更新端点。
  std::string log_to_graylog_port;
  // 按值保存产生日志的集群标识。
  uuid_d fsid; // only 16B. Simpler as a copy.
  // 来源主机名写入消息正文。
  std::string host;
};

/** Manage where we output to and at which priority
 *
 * Not to be confused with the LogClient, which is the almighty coordinator
 * of channels.  We just deal with the boring part of the logging: send to
 * syslog, send to file, generate LogEntry and queue it for the LogClient.
 *
 * Past queueing the LogEntry, the LogChannel is done with the whole thing.
 * LogClient will deal with sending and handling of LogEntries.
 */
// 通道把各级别的流式输入汇入逐条分发路径。
class LogChannel : public LoggerSinkSet
{
public:

  // 用已有客户端创建默认关闭外发的命名通道。
  LogChannel(CephContext *cct, LogClient *lc, const std::string &channel);
  // 预设系统日志设施和门槛，是否启用由开关决定。
  LogChannel(CephContext *cct, LogClient *lc,
             const std::string &channel,
             const std::string &facility,
             const std::string &prio);

  // 临时流在析构时把非空调试文本交回本通道。
  OstreamTemp debug() final {
    return OstreamTemp(CLOG_DEBUG, this);
  }
  // 已有文本流可直接按调试级别逐行消费。
  void debug(std::stringstream &s) final {
    do_log(CLOG_DEBUG, s);
  }
  /**
   * Convenience function mapping health status to
   * the appropriate cluster log severity.
   */
  // 将健康状态映射到对应日志入口，遇到非法状态直接中止。
  OstreamTemp health(health_status_t health) {
    switch(health) {
      case HEALTH_OK:
        return info();
      case HEALTH_WARN:
        return warn();
      case HEALTH_ERR:
        return error();
      default:
        // Invalid health_status_t value
        ceph_abort();
    }
  }
  // 返回信息级临时流，调用方可连续追加正文。
  OstreamTemp info() final {
    return OstreamTemp(CLOG_INFO, this);
  }
  // 保留信息级别并从给定流当前位置开始读取。
  void info(std::stringstream &s) final {
    do_log(CLOG_INFO, s);
  }
  // 暂存警告正文直到临时对象析构。
  OstreamTemp warn() final {
    return OstreamTemp(CLOG_WARN, this);
  }
  // 将已有流的非空行分别记为警告。
  void warn(std::stringstream &s) final {
    do_log(CLOG_WARN, s);
  }
  // 让错误文本使用专门的本地调试输出门槛。
  OstreamTemp error() final {
    return OstreamTemp(CLOG_ERROR, this);
  }
  // 已有流也经同一错误级别分发路径。
  void error(std::stringstream &s) final {
    do_log(CLOG_ERROR, s);
  }
  // 为安全事件保留独立级别，便于系统日志映射。
  OstreamTemp sec() final {
    return OstreamTemp(CLOG_SEC, this);
  }
  // 对流中各行沿用安全事件级别。
  void sec(std::stringstream &s) final {
    do_log(CLOG_SEC, s);
  }

  // 切换上报开关会重置父客户端的共享队列。
  void set_log_to_monitors(bool v);
  // 以下直接赋值接口自身不取锁，并发更新由调用方串行化。
  void set_log_to_syslog(bool v) {
    log_to_syslog = v;
  }
  // 修改后续条目的通道标签和查配置用的键。
  void set_log_channel(const std::string& v) {
    log_channel = v;
  }
  // 设置过滤门槛，实际比较在条目输出时进行。
  void set_log_prio(const std::string& v) {
    log_prio = v;
  }
  // 设置系统日志路由使用的设施名。
  void set_syslog_facility(const std::string& v) {
    syslog_facility = v;
  }
  // 按值取当前门槛供条目转换成数值级别。
  std::string get_log_prio() { return log_prio; }
  // 取通道名称副本写入日志。
  std::string get_log_channel() { return log_channel; }
  // 取设施名副本供本地转发。
  std::string get_syslog_facility() { return syslog_facility; }
  // 仅读取开关，尚未检查配置字符串。
  bool must_log_to_syslog() { return log_to_syslog; }
  /**
   * Do we want to log to syslog?
   *
   * @return true if log_to_syslog is true and both channel and prio
   *         are not empty; false otherwise.
   */
  // 启用后还要求级别和通道非空，此处不检查设施名。
  bool do_log_to_syslog() {
    return must_log_to_syslog() &&
          !log_prio.empty() && !log_channel.empty();
  }
  // 决定是否由入队操作分配序号。
  bool must_log_to_monitors() { return log_to_monitors; }

  // 发送器存在即可调用，端点有效性由发送器另行判断。
  bool do_log_to_graylog() {
    return (graylog != nullptr);
  }

  // 注册表和使用者共享通道寿命。
  typedef std::shared_ptr<LogChannel> Ref;

  /**
   * Query the configuration database in conf_cct for configuration
   * parameters. Pick out the relevant values based on our channel name.
   * Update the logger configuration based on these values.
   *
   * Return a collection of configuration strings.
   */
  // 返回已应用的配置快照，便于调用方继续使用解析结果。
  clog_targets_conf_t parse_client_options(CephContext* conf_cct);

  // 按换行分割，空行不形成条目。
  void do_log(clog_type prio, std::stringstream& ss) final;
  // 单条正文在通道锁内完成编号和目标选择。
  void do_log(clog_type prio, const std::string& s) final;

private:
  // 借用运行上下文用于本地日志输出。
  CephContext *cct;
  // 借用上级客户端，外部持有通道引用时仍需保证上级存活。
  LogClient *parent;
  // 串行化本通道的配置应用和分发，入队时再获取父客户端锁。
  ceph::mutex channel_lock = ceph::make_mutex("LogChannel::channel_lock");
  // 同一名称用于配置匹配和条目归类。
  std::string log_channel;
  // 仅用于系统日志过滤，不限制监视器队列。
  std::string log_prio;
  // 与系统日志数值级别组合成发送参数。
  std::string syslog_facility;
  // 本地转发开关，构造时关闭。
  bool log_to_syslog;
  // 监视器上报开关，变更时联动共享队列。
  bool log_to_monitors;
  // 空指针表示禁用，重配时可复用已有发送器。
  std::shared_ptr<ceph::logging::Graylog> graylog;

  /**
   * update config values from parsed k/v std::map for each config option
   */
  // 在通道锁内应用目标选项并更新远端地址。
  void update_config(const clog_targets_conf_t& conf_strings);

  /// set log_to_monitors with channel_lock already held
  // 只在真值变化时通知父客户端重置。
  void _set_log_to_monitors(bool v);

  // 从指定配置上下文读取各目标参数，不在这里更改通道。
  clog_targets_conf_t parse_log_client_options(CephContext* conf_cct);
};

// 允许守护进程保存注册表之外的通道引用。
typedef LogChannel::Ref LogChannelRef;

// 在多个通道之间统一编号、分批发送并回收已确认日志。
class LogClient
{
public:
  // 客户端身份决定由谁驱动消息投递。
  enum logclient_flag_t {
    // 普通客户端依赖监视器会话取走日志。
    NO_FLAGS = 0,
    // 监视器将自身日志投递到回环连接。
    FLAG_MON = 0x1,
  };

  // 借用消息器和监视器映射，分别提供来源身份和集群标识。
  LogClient(CephContext *cct, Messenger *m, MonMap *mm,
          logclient_flag_t flags);

  // 释放注册表引用，外部引用可能仍使通道存活。
  virtual ~LogClient() {
    channels.clear();
  }

  // 消费累计确认，删除不超过确认上界的队列前缀。
  bool handle_log_ack(MLogAck *m);
  // 取一批可发送条目，要求刷新时将游标设到队首序号。
  ceph::ref_t<Message> get_mon_log_message(bool flush);
  // 仅报告尚未组包的条目。
  bool are_pending();

  // 未指定名称时使用集群通道。
  LogChannelRef create_channel() {
    return create_channel(CLOG_CHANNEL_DEFAULT);
  }

  // 按名复用已注册的通道，注册表访问由外层协调。
  LogChannelRef create_channel(const std::string& name) {
    LogChannelRef c;
    // 命中时保留该通道已有的目标配置。
    if (channels.count(name))
      c = channels[name];
    else {
      // 新通道反向借用当前客户端，注册表保存共享引用。
      c = std::make_shared<LogChannel>(cct, this, name);
      channels[name] = c;
    }
    return c;
  }

  // 删除名称映射，已有持有者不受引用移除影响。
  void destroy_channel(const std::string& name) {
    if (channels.count(name))
      channels.erase(name);
  }

  // 清空通道注册表，此处不等待队列确认。
  void shutdown() {
    channels.clear();
  }

  // 只取号，不在上报队列留下副本。
  uint64_t get_next_seq();
  // 返回当前通信地址快照。
  entity_addrvec_t get_myaddrs();
  // 返回配置实体名的借用引用。
  const EntityName& get_myname();
  // 返回消息器身份供去重使用。
  entity_name_t get_myrank();
  // 就地填写序号并复制条目入队。
  version_t queue(LogEntry &entry);
  // 丢弃所有通道未确认的副本，序号不回绕到零。
  void reset();

private:
  // 调用方持有客户端锁，允许直接移动组包游标。
  ceph::ref_t<Message> _get_mon_log_message();
  // 仅供监视器在入队临界区内发给自身。
  void _send_to_mon();

  // 借用配置以读取每批条目上限。
  CephContext *cct;
  // 提供本端地址、身份以及监视器回环连接。
  Messenger *messenger;
  // 组包时从映射读取集群标识。
  MonMap *monmap;
  // 构造时从角色标志提取回环发送条件。
  bool is_mon;
  // 共同保护两个序号和队列，不覆盖通道注册表。
  ceph::mutex log_lock = ceph::make_mutex("LogClient::log_lock");
  // 最近一次组包或重置留下的游标，与确认进度分开。
  version_t last_log_sent;
  // 已分配的最大序号，包含无需上报的日志。
  version_t last_log;
  // 按序保留待发送和已组包待确认的条目副本。
  std::deque<LogEntry> log_queue;

  // 以名称共享通道对象，销毁映射并不撤销外部引用。
  std::map<std::string, LogChannelRef> channels;

};
#endif
