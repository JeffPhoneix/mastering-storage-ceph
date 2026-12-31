// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2012 New Dream Network/Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef OPREQUEST_H_
#define OPREQUEST_H_

#include "osd/osd_op_util.h"
#include "osd/osd_types.h"
#include "common/TrackedOp.h"
#include "common/tracer.h"
#include "osd/Coroutines.h"

/**
 * The OpRequest takes in a Message* and takes over a single reference
 * to it, which it puts() when destroyed.
 */
// 同一请求在会话等待、调度项和 PG 重排之间传递，沿用同一份消息与阶段记录。
struct OpRequest : public TrackedOp {
  friend class OpTracker;

private:
  // 缓存从整组子操作推导的访问标志及对象类方法清单。
  OpInfo op_info;

public:
  // 协程执行期间保存让出与恢复所需的句柄，结束或取消时清空。
  std::optional<CoroHandles> coro_handles = std::nullopt;

  // 调用方须传入处理该客户端请求的映射，非零返回值应直接作为错误处理。
  int maybe_init_op_info(const OSDMap &osdmap);

  // 读取原始标志可用于初始化前检查。
  auto get_flags() const { return op_info.get_flags(); }
  // 零掩码表示还需解析，不能据此判定请求只读。
  bool op_info_needs_init() const { return op_info.get_flags() == 0; }
  // 初始化后检查与给定掩码是否有交集。
  bool check_rmw(int flag) const { return op_info.check_rmw(flag); }
  // 普通读取和对象类读取都可能访问对象信息。
  bool may_read() const { return op_info.may_read(); }
  // 需要读取对象信息缓存以外的数据时，要考虑此前尚未刷出的写入。
  bool may_read_data() const { return op_info.may_read_data(); }
  // 单独识别纠删码池上可能读取数据的对象类调用。
  bool may_read_data_for_ec() const { return op_info.may_read_data_for_ec(); }
  // 对象类写也影响写入排序，即使没有普通写权限需求。
  bool may_write() const { return op_info.may_write(); }
  // 缓存操作也会参与读写排序判断。
  bool may_cache() const { return op_info.may_cache(); }
  // 识别显式要求排序的请求，例如需要排在写之后的监听心跳。
  bool rwordered_forced() const { return op_info.rwordered_forced(); }
  // 写、缓存操作或强制排序任一成立就需按读写顺序处理。
  bool rwordered() const { return op_info.rwordered(); }
  // 含 PG 级操作时，鉴权通过后可分流到 PG 操作入口。
  bool includes_pg_op() const { return op_info.includes_pg_op(); }
  // 传给授权检查的普通读需求，类方法另行逐项检查。
  bool need_read_cap() const { return op_info.need_read_cap(); }
  // 普通写权限单独核对，不能由类写位替代。
  bool need_write_cap() const { return op_info.need_write_cap(); }
  // 标识缓存层必须将对象提升到缓存池的请求。
  bool need_promote() const { return op_info.need_promote(); }
  // 请求要求略过缓存处理时供缓存路径判断。
  bool need_skip_handle_cache() const { return op_info.need_skip_handle_cache(); }
  // 单独判断是否跳过对象提升。
  bool need_skip_promote() const { return op_info.need_skip_promote(); }
  // 表示请求接受各子操作的返回结果。
  bool allows_returnvec() const { return op_info.allows_returnvec(); }
  // 查询 PG 是否已将本次读取识别为纠删码直接读。
  bool ec_direct_read() const { return op_info.ec_direct_read(); }
  // PG 核对池优化和当前分片角色后才设置直接读标志。
  void set_ec_direct_read() { return op_info.set_ec_direct_read(); }
  // 区分纠删码同步读与其他读取路径。
  bool ec_sync_read() const { return op_info.ec_sync_read(); }
  // 处理支持优化的纠删码池同步读操作时置位。
  void set_ec_sync_read() { return op_info.set_ec_sync_read(); }
  // 标识只能由主分片处理的操作，例如 PG 级操作。
  bool is_primary_only() const { return op_info.is_primary_only(); }

  // 返回按调用顺序排列的类方法信息，授权结果按相同下标累计。
  std::vector<OpInfo::ClassInfo> classes() const {
    return op_info.get_classes();
  }

  void _dump(ceph::Formatter *f) const override;

  // 经典 OSD 从消息连接查询单项特性，不能在解除连接后调用。
  bool has_feature(uint64_t f) const {
#ifdef WITH_CRIMSON
    ceph_abort("In crimson, conn is independently maintained outside Message");
#else
    return request->get_connection()->has_feature(f);
#endif
  }
  // 按特性掩码查询连接协商结果，要求消息仍持有连接。
  bool has_features(uint64_t f) const {
#ifdef WITH_CRIMSON
    ceph_abort("In crimson, conn is independently maintained outside Message");
#else
    return request->get_connection()->has_features(f);
#endif
  }

private:
  // 接管收包方交来的一份消息引用，直到请求析构才归还。
  Message *request; /// the logical request we are tracking
  // 缓存逻辑请求标识，复制请求与回复可沿用原请求编号。
  osd_reqid_t reqid;
  // 在解除连接前保存来源实例快照。
  entity_inst_t req_src_inst;
  // 累加历次经过的阶段，重复入队不会清除先前的位。
  uint8_t hit_flag_points;
  // 只保留最近一次阶段，重排后可以再次变为等待。
  uint8_t latest_flag_point;
  // 延迟原因借用调用者的字符指针，读取期间字符串必须仍有效。
  const char* last_event_detail = nullptr;
  // 最近一次出队的绝对时间，供 PG 计算本轮准备和处理耗时。
  utime_t dequeued_time;
  // 已进入提交调度项的路径，此时工作线程尚未接手。
  static const uint8_t flag_queued_for_pg=1 << 0;
  // 工作线程已通过 PG 删除检查，即将调用请求处理入口。
  static const uint8_t flag_reached_pg =  1 << 1;
  // 等待映射等条件，具体原因由调用方提供。
  static const uint8_t flag_delayed =     1 << 2;
  // 标记进入实际执行阶段，仍可能需要等待异步结果。
  static const uint8_t flag_started =     1 << 3;
  // 已发出副本子操作，后续仍需收集结果。
  static const uint8_t flag_sub_op_sent = 1 << 4;
  // 提交回复已发出，清理工作可能尚未结束。
  static const uint8_t flag_commit_sent = 1 << 5;

  // 由跟踪器创建，起始时间采用消息接收时间。
  OpRequest(Message *req, OpTracker *tracker);

protected:
  void _dump_op_descriptor(std::ostream& stream) const override;
  // 退出在途跟踪时先归还消息资源，历史记录仍可保留请求对象。
  void _unregistered() override;
  bool filter_out(const std::set<std::string>& filters) override;

public:
  // 最后一个引用释放时归还构造时接管的消息引用。
  ~OpRequest() override {
    request->put();
  }

  // 初值为真，当前出队路径直接以发送方版本调用映射共享检查。
  bool check_send_map = true; ///< true until we check if sender needs a map
  // 发送方携带的映射版本，用于判断是否向其补发映射。
  epoch_t sent_epoch = 0;     ///< client's map epoch
  // PG 处理所需的最低版本，可以低于发送方版本。
  // PG 激活新映射时按来源检查队首，达标后整组逆序插到队前，出队仍逐条复查。
  epoch_t min_epoch = 0;      ///< min epoch needed to handle this msg

  // 同一请求重排后不应重复计入命中集合。
  bool hitset_inserted;
  // 跨调度阶段保留请求的父追踪跨度。
  jspan_ptr osd_parent_span;

  // 调用者先确认消息类型，静态转换不会进行运行时校验。
  template<class T>
  const T* get_req() const { return static_cast<const T*>(request); }

  // 借用只读消息，返回指针不增加引用计数。
  const Message *get_req() const { return request; }
  // 需要修改消息时借用原对象，所有权仍归请求。
  Message *get_nonconst_req() { return request; }

  // PG 以来源实体为键串起等待映射的请求。
  entity_name_t get_source() {
    if (request) {
      return request->get_source();
    } else {
      // 没有消息时返回默认实体名。
      return entity_name_t();
    }
  }
  // 仅取最近阶段，不能据此判断此前是否曾经延迟。
  uint8_t state_flag() const {
    return latest_flag_point;
  }

  std::string _get_state_string() const override {
    switch(latest_flag_point) {
    case flag_queued_for_pg: return "queued for pg";
    case flag_reached_pg: return "reached pg";
    case flag_delayed: return last_event_detail;
    case flag_started: return "started";
    case flag_sub_op_sent: return "waiting for sub ops";
    case flag_commit_sent: return "commit sent; apply or cleanup";
    default: break;
    }
    return "no flag points reached";
  }

  static std::string get_state_string(uint8_t flag) {
    std::string flag_point;

    switch(flag) {
      case flag_queued_for_pg:
        flag_point = "queued for pg";
        break;
      case flag_reached_pg:
        flag_point = "reached pg";
        break;
      case flag_delayed:
        flag_point = "delayed";
        break;
      case flag_started:
        flag_point = "started";
        break;
      case flag_sub_op_sent:
        flag_point = "waiting for sub ops";
        break;
      case flag_commit_sent:
        flag_point = "commit sent; apply or cleanup";
        break;
    }
    return flag_point;
  }

  // OSD 提交调度项之前记录排队阶段。
  void mark_queued_for_pg() {
    mark_flag_point(flag_queued_for_pg, "queued_for_pg");
  }
  // 出队后进入 PG 处理，仍要检查映射版本与活动状态。
  void mark_reached_pg() {
    mark_flag_point(flag_reached_pg, "reached_pg");
  }
  // 保存具体阻塞原因，调用者必须提供可持续访问的字符串。
  void mark_delayed(const char* s) {
    mark_flag_point(flag_delayed, s);
  }
  // 执行入口记录开始，区别于刚到达 PG。
  void mark_started() {
    mark_flag_point(flag_started, "started");
  }
  // 复制路径可用动态字符串记录本次发往哪些副本。
  void mark_sub_op_sent(const std::string& s) {
    mark_flag_point_string(flag_sub_op_sent, s);
  }
  // 发送提交回复后标记，不能据此推断对端已收到回复。
  void mark_commit_sent() {
    mark_flag_point(flag_commit_sent, "commit_sent");
  }

  // PG 计算处理耗时时以本轮出队时刻为起点。
  utime_t get_dequeued_time() const {
    return dequeued_time;
  }
  // 工作线程每次出队都覆盖该时间，原始接收时间仍在消息中。
  void set_dequeued_time(utime_t deq_time) {
    dequeued_time = deq_time;
  }

  // 按值取出构造时缓存的请求标识。
  osd_reqid_t get_reqid() const {
    return reqid;
  }

  // 跟踪器和队列通过侵入式引用共同管理请求寿命。
  typedef boost::intrusive_ptr<OpRequest> Ref;

private:
  // 记录阶段并借用静态或长寿命的事件说明。
  void mark_flag_point(uint8_t flag, const char *s);
  // 动态事件文本只交给事件记录，不把临时字符地址留作延迟原因。
  void mark_flag_point_string(uint8_t flag, const std::string& s);
};

// 调度项与 PG 等待队列传递这一强引用。
typedef OpRequest::Ref OpRequestRef;

#endif /* OPREQUEST_H_ */
