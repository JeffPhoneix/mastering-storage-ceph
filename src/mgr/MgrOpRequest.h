// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef OPREQUEST_H_
#define OPREQUEST_H_

#include "msg/Message.h"
#include "msg/MessageRef.h"
#include "msg/msg_types.h"
#include "common/TrackedOp.h"
#include "common/tracer.h"
/**
 * The MgrOpRequest takes in a MessageRef and takes over a single reference
 * to it, which it puts() when destroyed.
 */
// 让同一条管理命令跨越分派、模块排队或 Monitor 回调阶段。
struct MgrOpRequest : public TrackedOp {
  // 由跟踪器创建请求并管理登记周期。
  friend class OpTracker;
  // test-only access to private mark_flag_point helpers (see
  // src/test/mgr/test_mgroprequest.cc)
  friend struct MgrOpRequestTestAccess;

public:
  void _dump(ceph::Formatter *f) const override;

private:
  // 保留消息引用，注销时可提前卸下其中的负载。
  MessageRef request; /// the logical request we are tracking
  // 接收时保存来源实例，解除连接后仍有地址快照。
  entity_inst_t req_src_inst;
  // 各阶段按位累加，声明和构造函数均未显式清零。
  uint8_t hit_flag_points;
  // 每次标记直接覆盖此值，首次标记前没有显式初值。
  uint8_t latest_flag_point;
  // 到达模块时保存具体模块名。
  std::string last_event_detail;

  // 各阶段占独立位，模块路径和 Monitor 路径无需经过所有位。
  static const uint8_t flag_started =              1 << 0;
  // 分派线程准备把命令交给模块工作队列。
  static const uint8_t flag_queued_for_module =    1 << 1;
  // 模块线程已接受命令，接下来才调用处理函数。
  static const uint8_t flag_reached_module =       1 << 2;
  // 需要向 Monitor 提交子命令的分支从这里开始等待。
  static const uint8_t flag_start_mon_command =    1 << 3;
  // 已进入应答回调，此时原请求的响应还没有发出。
  static const uint8_t flag_finish_mon_command =   1 << 4;

  // 以收包时间为跟踪起点，要求传入有效消息。
  MgrOpRequest(MessageRef req, OpTracker *tracker);

protected:
  void _dump_op_descriptor(std::ostream& stream) const override;
  // 注销时释放负载并解除连接引用。
  void _unregistered() override;
  bool filter_out(const std::set<std::string>& filters) override;

public:
  // 消息引用由成员析构释放，提前卸载负载另由注销钩子负责。
  ~MgrOpRequest() override {
  }

  // 调用方先确认消息类型，再借用对应类型的只读指针。
  template<class T>
  const T* get_req() const { return static_cast<const T*>(request); }

  // 返回一份消息引用，接收方可独立延长消息寿命。
  const MessageRef get_req() const { return request; }
  // 需要修改消息的路径取得同一对象的可写引用。
  MessageRef get_nonconst_req() { return request; }

  // 有消息时取当前来源，否则返回默认实体名。
  entity_name_t get_source() {
    if (request) {
      return request->get_source();
    } else {
      return {};
    }
  }
  // 只返回最近阶段，无法据此还原整条路径。
  uint8_t state_flag() const {
    return latest_flag_point;
  }

  std::string _get_state_string() const override {
    switch(latest_flag_point) {
    case flag_started: return "started";
    case flag_queued_for_module: return "queued for module";
    case flag_reached_module: return last_event_detail;
    case flag_start_mon_command: return "start mon command";
    case flag_finish_mon_command: return "mon command finished";
    default: break;
    }
    return "no flag points reached";
  }

  static std::string get_state_string(uint8_t flag) {
    std::string flag_point;
    switch(flag) {
      case flag_started:
        flag_point = "started";
        break;
      case flag_queued_for_module:
        flag_point = "queued for module";
        break;
      case flag_reached_module:
        flag_point = "reached module";
        break;
      case flag_start_mon_command:
        flag_point = "start mon command";
        break;
      case flag_finish_mon_command:
        flag_point = "mon command finished";
        break;
    }
    return flag_point;
  }

  // 命令通过前置检查后进入实际分派。
  void mark_started() {
    mark_flag_point(flag_started, "started");
  }
  // 提交给模块线程前标记排队，后续健康检查仍可拒绝命令。
  void mark_queued_for_module() {
    mark_flag_point(flag_queued_for_module, "queued_for_module");
  }
  // 即将调用模块处理函数时记录模块名。
  void mark_reached(const char *s) {
    mark_flag_point(flag_reached_module, s);
  }
  // 向 Monitor 提交子命令前标记等待阶段。
  void mark_start_mon_command() {
    mark_flag_point(flag_start_mon_command, "start_mon_command");
  }
  // 回调收到结果即标记结束，错误码也会走到这里。
  void mark_finish_mon_command() {
    mark_flag_point(flag_finish_mon_command, "mon_command_finished");
  }

  // 异步任务持有侵入式引用，分派返回后仍能记录阶段。
  typedef boost::intrusive_ptr<MgrOpRequest> Ref;

private:
  // 同时维护事件历史和最近阶段，字符串内容会被复制。
  void mark_flag_point(uint8_t flag, const char *s);
  // 字符串版本也会保留阶段细节。
  void mark_flag_point_string(uint8_t flag, const std::string& s);
};

// 供服务端任务和应答上下文共享请求。
typedef MgrOpRequest::Ref MgrOpRequestRef;

#endif /* OPREQUEST_H_ */
