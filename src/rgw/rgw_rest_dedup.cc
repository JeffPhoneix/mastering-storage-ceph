// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_rest_dedup.h"
#include "rgw_op.h"
#include "rgw_sal.h"
#include "driver/rados/rgw_sal_rados.h"
#include "driver/rados/rgw_dedup_cluster.h"
#include "driver/rados/rgw_dedup_utils.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 去重控制依赖 RADOS 控制对象，其他驱动转换后得到空指针。
static rgw::sal::RadosStore* get_rados_store(rgw::sal::Driver* driver)
{
  return dynamic_cast<rgw::sal::RadosStore*>(driver);
}

// GET /admin/dedup?op=stats
class RGWOp_Dedup_Stats : public RGWRESTOp {
public:
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("dedup", RGW_CAP_READ);
  }

  void execute(optional_yield y) override {
    auto store = get_rados_store(driver);
    if (!store) {
      op_ret = -EPERM;
      return;
    }

    // Send HTTP headers and reset formatter before writing the stats body;
    // send_response() will only flush the body (did_start() is true).
    flusher.start(0);
    op_ret = rgw::dedup::cluster::collect_all_shard_stats(
      store, s->formatter, this);
  }

  const char* name() const override { return "get_dedup_stats"; }
};

// GET /admin/dedup?op=throttle
// 使用不含修改项的控制消息查询当前限速。
class RGWOp_Dedup_Throttle_Get : public RGWRESTOp {
public:
  // 查询限速只需去重读取能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("dedup", RGW_CAP_READ);
  }

  // 复用限速通知协议，从监听者的应答取得当前设置。
  void execute(optional_yield y) override {
    using namespace rgw::dedup;
    // 取得可访问集群控制对象的存储实例。
    auto store = get_rados_store(driver);
    // 驱动不匹配时在发送响应头前拒绝请求。
    if (!store) {
      op_ret = -EPERM;
      return;
    }

    // 消息先编码控制类型，接收端据此解析后续载荷。
    bufferlist urgent_msg_bl;
    urgent_msg_t urgent_msg = URGENT_MSG_THROTTLE;
    ceph::encode(urgent_msg, urgent_msg_bl);
    // 空动作列表不会调用任何限速设置函数。
    throttle_msg_t throttle_msg;
    // 将空列表编码在控制类型后，保持与设置请求相同的格式。
    encode(throttle_msg, urgent_msg_bl);

    // Same as stats: headers first, then throttle JSON from dedup_control_bl().
    // 提前发出成功头，后续通知失败无法再修改已发状态。
    flusher.start(0);
    // 通知控制对象的监听者，只将首份解码出的限速状态写入响应。
    op_ret = cluster::dedup_control_bl(store, this, urgent_msg, urgent_msg_bl,
                                        s->formatter, y);
  }

  // 在操作记录中区分限速查询和修改。
  const char* name() const override { return "get_dedup_throttle"; }
};

// POST /admin/dedup?op=estimate|exec
// 将估算和实际执行统一交给集群扫描重启流程。
class RGWOp_Dedup_Scan : public RGWRESTOp {
  // 保存路由选择的扫描类型，用于确认检查和切换扫描轮次。
  rgw::dedup::dedup_req_type_t dedup_type;
public:
  // 构造时固定扫描类型，执行时不再解析动作名。
  RGWOp_Dedup_Scan(rgw::dedup::dedup_req_type_t dedup_type)
    : dedup_type(dedup_type) {}

  // 估算也会重启集群扫描，因此同样要求去重写能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("dedup", RGW_CAP_WRITE);
  }

  // 先验证后端和执行前提，再请求集群重启扫描。
  void execute(optional_yield y) override {
    // 获取支持去重轮次和监听通知的存储实例。
    auto store = get_rados_store(driver);
    // 非 RADOS 驱动无法使用此扫描协议。
    if (!store) {
      op_ret = -EPERM;
      return;
    }

    // 只有实际执行需要额外确认，未编入完整去重支持时确认后仍会被拒绝。
    if (dedup_type == rgw::dedup::dedup_req_type_t::DEDUP_TYPE_EXEC) {
      bool confirmed = false;
      // 默认不确认，只有解析为真的请求才能继续。
      RESTArgs::get_bool(s, "yes-i-really-mean-it", false, &confirmed);
      // 缺少确认时返回参数错误，不中止当前扫描。
      if (!confirmed) {
        op_ret = -EINVAL;
        return;
      }
#ifndef FULL_DEDUP_SUPPORT
      op_ret = -EPERM;
      return;
#endif
    }

    // 不传过滤器，集群端先中止旧任务再切换轮次并通知重启，返回时扫描未必完成。
    op_ret = rgw::dedup::cluster::dedup_restart_scan(store, dedup_type, this,
                                                    nullptr, y);
  }

  // 根据保存的扫描类型区分实际执行与估算记录。
  const char* name() const override {
    return dedup_type == rgw::dedup::dedup_req_type_t::DEDUP_TYPE_EXEC
      ? "run dedup_exec" : "run dedup_estimate";
  }
};

// POST /admin/dedup?op=abort|pause|resume
// 通过同一通知入口中止、暂停或恢复现有扫描。
class RGWOp_Dedup_Control : public RGWRESTOp {
  // 保存要发给控制对象监听者的紧急消息类型。
  rgw::dedup::urgent_msg_t msg;
public:
  // 由分发阶段决定目标动作，后续直接使用其协议枚举。
  RGWOp_Dedup_Control(rgw::dedup::urgent_msg_t msg) : msg(msg) {}

  // 修改正在运行的去重任务需要写能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("dedup", RGW_CAP_WRITE);
  }

  // 把动作转为集群控制通知并保留应答结果。
  void execute(optional_yield y) override {
    // 控制通知需要使用 RADOS 的监听对象。
    auto store = get_rados_store(driver);
    // 缺少对应后端时拒绝操作，不发送通知。
    if (!store) {
      op_ret = -EPERM;
      return;
    }

    // 等待通知应答，监听者超时可返回暂时不可用，已响应者可能已执行动作。
    op_ret = rgw::dedup::cluster::dedup_control(store, this, msg, y);
  }

  // 将内部控制枚举映射为操作记录中的名称。
  const char* name() const override {
    // 为三种已知动作分别命名，其他枚举沿用通用名称。
    switch (msg) {
    case rgw::dedup::URGENT_MSG_ABORT:  return "abort dedup";
    case rgw::dedup::URGENT_MSG_PASUE:  return "pause dedup";
    case rgw::dedup::URGENT_MSG_RESUME: return "resume dedup";
    default:                            return "dedup control";
    }
  }
};

// POST /admin/dedup?op=throttle&max-bucket-index-ops=N&max-metadata-ops=M
// 将指定的索引或元数据调用限额发送给去重任务。
class RGWOp_Dedup_Throttle_Set : public RGWRESTOp {
public:
  // 修改限速需要去重写能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("dedup", RGW_CAP_WRITE);
  }

  // 在发送消息前收集并验证所有非空限额参数。
  void execute(optional_yield y) override {
    using namespace rgw::dedup;
    // 取得向集群控制对象发送通知所需的后端。
    auto store = get_rados_store(driver);
    // 驱动不支持时直接拒绝，避免发出误导性的成功头。
    if (!store) {
      op_ret = -EPERM;
      return;
    }

    // 构造与查询共用的通知头，后续载荷携带实际修改项。
    bufferlist urgent_msg_bl;
    urgent_msg_t urgent_msg = URGENT_MSG_THROTTLE;
    // 先写消息类型以便监听者选择限速解码流程。
    ceph::encode(urgent_msg, urgent_msg_bl);
    // 动作列表只包含调用方显式提供的非空限额。
    throttle_msg_t throttle_msg;
    string err;

    // 将一个请求参数转换为带操作类型的每秒调用次数。
    auto parse_limit = [&](const char* param, op_type_t op_type) {
      string val;
      // 参数缺失时按空字符串处理。
      RESTArgs::get_string(s, param, "", &val);
      // 空值不产生动作，因此不会清除已有上限。
      if (!val.empty()) {
        // 按十进制有符号整数解析，零表示取消该项限速。
        int64_t limit = strict_strtoll(val.c_str(), 10, &err);
        // 解析失败时整条消息都不会发出。
        if (!err.empty()) {
          return -EINVAL;
        }
        // 此处直接转为无符号三十二位值，没有额外检查负数或窄化溢出。
        throttle_msg.vec.push_back({ .op_type = op_type,
                                     .limit = (uint32_t)limit });
      }
      return 0;
    };

    // 为去重扫描访问桶索引设置每秒调用上限。
    op_ret = parse_limit("max-bucket-index-ops", BUCKET_INDEX_OP);
    // 索引限额无效时不再解析后续参数。
    if (op_ret) return;
    // 元数据访问使用独立上限，可单独调整。
    op_ret = parse_limit("max-metadata-ops", METADATA_ACCESS_OP);
    // 第二项有误时也不发送已收集的第一项。
    if (op_ret) return;

    // 设置接口要求至少一项修改，避免空列表退化为查询。
    if (throttle_msg.vec.empty()) {
      op_ret = -EINVAL;
      return;
    }

    // After validation: headers first, then JSON echo of applied throttle state.
    // 校验完成后先发响应头，通知结果随后才可用。
    flusher.start(0);
    // 将所有修改项一次编码到同一条通知中。
    encode(throttle_msg, urgent_msg_bl);
    // 监听者逐项设置上限，响应只展示首份解码出的限速状态。
    op_ret = cluster::dedup_control_bl(store, this, urgent_msg, urgent_msg_bl,
                                        s->formatter, y);
  }

  // 记录本次操作为限速修改。
  const char* name() const override { return "set_dedup_throttle"; }
};

// 按动作名分派只读请求，未识别时不创建操作。
RGWOp *RGWHandler_Dedup::op_get()
{
  string op;
  // 缺省动作使用空名，不隐式执行控制命令。
  RESTArgs::get_string(s, "op", "", &op);

  if (op == "stats") {
    return new RGWOp_Dedup_Stats;
  }
  // GET 的限速动作只查询当前设置。
  if (op == "throttle") {
    return new RGWOp_Dedup_Throttle_Get;
  }

  // 未匹配的动作交由框架按无可用操作处理。
  return nullptr;
}

// 根据动作名构造扫描、控制或限速写请求。
RGWOp *RGWHandler_Dedup::op_post()
{
  string op;
  // 只从查询参数选取动作，不接受缺省的扫描类型。
  RESTArgs::get_string(s, "op", "", &op);

  // 估算模式仍进入扫描重启流程。
  if (op == "estimate") {
    return new RGWOp_Dedup_Scan(rgw::dedup::dedup_req_type_t::DEDUP_TYPE_ESTIMATE);
  }
  // 实际执行模式在操作内部另做确认检查。
  if (op == "exec") {
    return new RGWOp_Dedup_Scan(rgw::dedup::dedup_req_type_t::DEDUP_TYPE_EXEC);
  }
  // 中止请求使用终止当前工作的消息。
  if (op == "abort") {
    return new RGWOp_Dedup_Control(rgw::dedup::URGENT_MSG_ABORT);
  }
  // 暂停请求复用协议中已有的暂停枚举。
  if (op == "pause") {
    return new RGWOp_Dedup_Control(rgw::dedup::URGENT_MSG_PASUE);
  }
  // 恢复请求通知监听者继续已暂停的工作。
  if (op == "resume") {
    return new RGWOp_Dedup_Control(rgw::dedup::URGENT_MSG_RESUME);
  }
  // 同名限速参数在 POST 路径上选择修改操作。
  if (op == "throttle") {
    return new RGWOp_Dedup_Throttle_Set;
  }

  // 未知动作不会触发集群通知。
  return nullptr;
}
