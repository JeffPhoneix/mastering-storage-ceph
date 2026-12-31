// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 

#include "OpRequest.h"
#include "common/Formatter.h"
#include <iostream>
#include <vector>
#include "common/debug.h"
#include "common/config.h"
#include "msg/Message.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDRepOp.h"
#include "messages/MOSDRepOpReply.h"
#include "include/ceph_assert.h"
#include "osd/osd_types.h"

#ifdef WITH_LTTNG
#define TRACEPOINT_DEFINE
#define TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#include "tracing/oprequest.h"
#undef TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#undef TRACEPOINT_DEFINE
#else
#define tracepoint(...)
#endif

using std::ostream;
using std::set;
using std::string;
using std::stringstream;

using ceph::Formatter;

// 从接收时刻开始跟踪，接管消息引用并清空新请求的阶段与命中记录。
OpRequest::OpRequest(Message* req, OpTracker* tracker)
    : TrackedOp(tracker, req->get_recv_stamp()),
      request(req),
      hit_flag_points(0),
      latest_flag_point(0),
      hitset_inserted(false) {
  // 低于客户端优先级的操作延长告警间隔，不改调度优先级。
  if (req->get_priority() < tracker->cct->_conf->osd_client_op_priority) {
    // don't warn as quickly for low priority ops
    warn_interval_multiplier = tracker->cct->_conf->osd_recovery_op_warn_multiple;
  }
  // 仅对具有请求标识的消息按对应类型取值。
  if (req->get_type() == CEPH_MSG_OSD_OP) {
    // 客户端操作由消息接口取得逻辑请求编号。
    reqid = static_cast<MOSDOp*>(req)->get_reqid();
  } else if (req->get_type() == MSG_OSD_REPOP) {
    // 复制消息携带发起该次复制的请求编号。
    reqid = static_cast<MOSDRepOp*>(req)->reqid;
  } else if (req->get_type() == MSG_OSD_REPOPREPLY) {
    // 副本回复沿用复制请求编号，便于关联同一次操作。
    reqid = static_cast<MOSDRepOpReply*>(req)->reqid;
  }
  // 保存来源快照，退出在途跟踪后消息连接会被清空。
  req_src_inst = req->get_source_inst();
}

void OpRequest::_dump(Formatter *f) const
{
  Message *m = request;
  f->dump_string("flag_point", state_string());
  if (m->get_orig_source().is_client()) {
    f->open_object_section("client_info");
    stringstream client_name, client_addr;
    client_name << req_src_inst.name;
    client_addr << req_src_inst.addr;
    f->dump_string("client", client_name.str());
    f->dump_string("client_addr", client_addr.str());
    f->dump_unsigned("tid", m->get_tid());
    f->close_section(); // client_info
  }

  {
    f->open_array_section("events");
    std::lock_guard l(lock);

    for (auto i = events.begin(); i != events.end(); ++i) {
      f->open_object_section("event");
      f->dump_string("event", i->str);
      f->dump_stream("time") << i->stamp;

      double duration = 0;

      if (i != events.begin()) {
        auto i_prev = i - 1;
        duration = i->stamp - i_prev->stamp;
      }

      f->dump_float("duration", duration);
      f->close_section();
    }
    f->close_section();
  }
}

void OpRequest::_dump_op_descriptor(ostream& stream) const
{
  get_req()->print(stream);
}

// 最后一份在途引用释放时先卸下消息资源，跟踪器可能继续保留历史记录。
void OpRequest::_unregistered() {
  // 按数据段长度归还字节配额，同时让消息子类释放附加缓冲。
  request->clear_data();
  // 再归还载荷段和中间段的字节配额，消息对象本身仍由请求持有。
  request->clear_payload();
  // 归还消息数量配额，无需等到历史记录被淘汰。
  request->release_message_throttle();
  // 解除对连接的引用，避免历史记录延长连接寿命。
  request->set_connection(nullptr);
}

// PG 在检查权限和排序之前解析客户端操作，重排时复用已推导的标志。
int OpRequest::maybe_init_op_info(const OSDMap &osdmap) {
  // 已有非零标志就直接沿用，首次解析返回错误时调用方应立即终止处理。
  if (op_info.get_flags())
    return 0;

  // 此路径要求消息为客户端操作，复制消息不能按该类型解析。
  auto m = get_req<MOSDOp>();

#ifdef WITH_LTTNG
  auto old_rmw_flags = op_info.get_flags();
#endif
  // 结合操作码、类方法和池属性推导读写需求，不能只看客户端声明。
  auto ret = op_info.set_from_op(m, osdmap);
  tracepoint(oprequest, set_rmw_flags, reqid.name._type,
	     reqid.name._num, reqid.tid, reqid.inc,
	     op_info.get_flags(), old_rmw_flags, op_info.get_flags());
  // 原样交回解析结果，PG 遇错据此回复并停止执行。
  return ret;
}

// 更新请求经过的阶段，并为延迟状态保留可直接读取的原因。
void OpRequest::mark_flag_point(uint8_t flag, const char *s) {
#ifdef WITH_LTTNG
  uint8_t old_flags = hit_flag_points;
#endif
  // 先记录带时间的事件，使同一阶段多次出现也能区分。
  mark_event(s);
  // 这里只借用字符地址，不复制延迟说明。
  last_event_detail = s;
  // 累积历史位，后续等待不会抹掉已到达 PG 的事实。
  hit_flag_points |= flag;
  // 当前状态只取本次标志，允许请求重新进入先前阶段。
  latest_flag_point = flag;
  tracepoint(oprequest, mark_flag_point, reqid.name._type,
	     reqid.name._num, reqid.tid, reqid.inc, op_info.get_flags(),
	     flag, s, old_flags, hit_flag_points);
}

// 副本子操作的说明可动态拼接，不能把临时字符串地址保存在请求中。
void OpRequest::mark_flag_point_string(uint8_t flag, const string& s) {
#ifdef WITH_LTTNG
  uint8_t old_flags = hit_flag_points;
#endif
  // 将动态说明交给跟踪器记录，延迟原因指针保持原值。
  mark_event(s);
  // 保留曾经发送过子操作的标志，并把它设为最近阶段。
  hit_flag_points |= flag;
  latest_flag_point = flag;
  tracepoint(oprequest, mark_flag_point, reqid.name._type,
	     reqid.name._num, reqid.tid, reqid.inc, op_info.get_flags(),
	     flag, s.c_str(), old_flags, hit_flag_points);
}

bool OpRequest::filter_out(const set<string>& filters)
{
  set<entity_addr_t> addrs;
  for (auto it = filters.begin(); it != filters.end(); it++) {
    entity_addr_t addr;
    if (addr.parse((*it).c_str())) {
      addrs.insert(addr);
    }
  }
  if (addrs.empty())
    return true;

  entity_addr_t cmp_addr = req_src_inst.addr;
  if (addrs.count(cmp_addr)) {
    return true;
  }
  cmp_addr.set_nonce(0);
  if (addrs.count(cmp_addr)) {
    return true;
  }
  cmp_addr.set_port(0);
  if (addrs.count(cmp_addr)) {
    return true;
  }

  return false;
}

