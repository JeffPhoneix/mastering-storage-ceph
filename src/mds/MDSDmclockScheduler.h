// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 LINE
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef MDS_DMCLOCK_SCHEDULER_H_
#define MDS_DMCLOCK_SCHEDULER_H_

#include <string>
#include <chrono>
#include <functional>
#include <map>
#include <mutex>
#include <deque>
#include <vector>

#include "include/types.h"
#include "mdstypes.h"

#include "MDSRank.h"
#include "messages/MClientReply.h"
#include "messages/MClientRequest.h"
#include "messages/MClientSession.h"
#include "msg/Messenger.h"
#include "dmclock/src/dmclock_server.h"
#include "CInode.h"

class ClientRequest;

// 跨线程排队时持有只读消息引用，延长客户端请求的生命期。
using MDSReqRef = cref_t<MClientRequest>;
using crimson::dmclock::ClientInfo;
using crimson::dmclock::AtLimit;
using crimson::dmclock::PhaseType;
using crimson::dmclock::ReqParams;
using crimson::dmclock::Cost;
// 调度时刻与等待时长均按秒计算。
using Time = double;
// 调度库使用字符串区分计费对象。
using ClientId = std::string;
// 同一卷的多个会话共用一个调度客户端键。
using VolumeId = ClientId;
// 会话键由客户端实体编号转成字符串。
using SessionId = std::string;
using std::placeholders::_1;
using std::placeholders::_2;
using std::placeholders::_3;
using std::placeholders::_4;
using std::ostream;
using std::to_string;
using std::vector;

// 优先队列按卷调度，选中请求后主动调用处理函数。
using Queue = crimson::dmclock::PushPriorityQueue<VolumeId, ClientRequest>;

// 同一事件队列承载客户端消息与卷参数更新。
enum class RequestType {
  // 客户端事件需要进一步进入优先队列。
  CLIENT_REQUEST = 0,
  // 更新事件在调度线程直接应用。
  UPDATE_REQUEST
};

// 更新回调无返回值，也不携带更新成功标志。
using RequestCB = std::function<void()>;

// 事件基类保存分派标签、卷键和可选回调。
class Request {
private:
  // 消费者据此恢复对应的派生指针。
  RequestType type;
  // 卷键按值保留，消费时无需再次访问原会话。
  VolumeId volume_id;
public:
  // 不要求完成通知时只初始化类型和卷键。
  Request(RequestType _type, VolumeId _volume_id) :
    type(_type), volume_id(_volume_id) {};

  // 复制回调，允许生产者在更新执行前返回。
  Request(RequestType _type, VolumeId _volume_id, RequestCB _cb_func) :
    type(_type), volume_id(_volume_id), cb_func(_cb_func) {};

  // 供消费线程选择消息处理分支。
  RequestType get_request_type() const
  {
    return type;
  }

  std::string_view get_request_type_str() const
  {
    switch(type) {
      case RequestType::CLIENT_REQUEST:
        return "CLIENT_REQUEST";
      case RequestType::UPDATE_REQUEST:
        return "UPDATE_REQUEST";
      default:
        return "UNKOWN_REQUEST";
    }
  }

  // 返回事件内的卷键引用，只在事件存活期间有效。
  const VolumeId& get_volume_id() const
  {
    return volume_id;
  }
  // 为空时跳过更新后的通知。
  RequestCB cb_func;
};

// 客户端事件从普通队列转交给按卷调度的优先队列。
class ClientRequest : public Request {
public:
  // 保留原消息，回调交给服务器继续分派。
  const MDSReqRef mds_req_ref;
  // 进入事件队列时的调度时钟秒数。
  Time time;
  // 按操作码计算的相对开销，与消息长度无关。
  uint32_t cost;
  // 在入队时固定卷、到达时间及成本。
  explicit ClientRequest(const MDSReqRef &_mds_req_ref, VolumeId _id,
      double _time, uint32_t _cost) :
      Request(RequestType::CLIENT_REQUEST, _id),
      mds_req_ref(_mds_req_ref), time(_time), cost(_cost) {};
};

// 更新事件携带独立的参数快照，排队时不直接修改卷。
class UpdateRequest : public Request {
public:
  // 保存保留速率、相对权重与上限。
  ClientInfo client_info;
  // 为真时卷查询使用全局配置，忽略本地占位数值。
  bool use_default;

  // 无通知版本仅传递待应用的策略。
  UpdateRequest(VolumeId _id, const ClientInfo& _client_info, const bool _use_default):
    Request(RequestType::UPDATE_REQUEST, _id),
    client_info(_client_info.reservation, _client_info.weight, _client_info.limit),
    use_default(_use_default) {};
  // 带通知版本在刷新调度库并尝试设置标记后调用回调。
  UpdateRequest(VolumeId _id, const ClientInfo& _client_info, const bool _use_default, RequestCB _cb_func):
    Request(RequestType::UPDATE_REQUEST, _id, _cb_func),
    client_info(_client_info.reservation, _client_info.weight, _client_info.limit),
    use_default(_use_default) {};
};

// 包装调度库参数，修改原值时同步维护用于计算标签的倒数。
class QoSInfo : public ClientInfo {
public:
  // 按保留速率、权重、速率上限的次序初始化。
  explicit QoSInfo(const double reservation, const double weight, const double limit) :
    ClientInfo(reservation, weight, limit) {};

  // 设置保留速率，同时更新单位成本对应的保留间隔。
  void set_reservation(const double _reservation)
  {
    reservation = _reservation;
    reservation_inv = 1.0 / _reservation;
  }

  // 设置竞争剩余容量时的相对权重和倒数。
  void set_weight(const double _weight)
  {
    weight = _weight;
    weight_inv = 1.0 / _weight;
  }

  // 设置速率上限及单位成本的限制间隔。
  void set_limit(const double _limit)
  {
    limit = _limit;
    limit_inv = 1.0 / _limit;
  }

  // 返回原始保留速率供正值检查。
  double get_reservation() const
  {
    return reservation;
  }

  // 返回相对权重，供入队时判断参数是否有效。
  double get_weight() const
  {
    return weight;
  }

  // 返回速率上限，供计算预期等待间隔。
  double get_limit() const
  {
    return limit;
  }

  // 借出基类视图，不复制参数或延长对象生命期。
  const ClientInfo* get_qos_info() const
  {
    return this;
  }
};

// 汇集共享卷策略的会话、调度计数与等待统计。
class VolumeInfo : public QoSInfo {
private:
  // 标识本卷是否跟随默认参数。
  bool use_default;
  // 更新事件处理后置真，本类构造列表未显式初始化此字段。
  bool updated;
  // 按客户端编号去重，最后一项移除时检查卷回收条件。
  std::set<SessionId> session_list;
  // 已交调度库记账且尚未由处理回调核销的请求数。
  int inflight_requests;
  // 记录达到节流判断条件的衰减计数。
  DecayCounter throttle;
  // 等待时间的加权累计值，单位为秒。
  double latency_sum;
  // 与累计时间同比缩减的样本权重。
  double latency_cnt;

public:
  // 新卷用零值占位并选择默认策略，尚无在途请求。
  explicit VolumeInfo():
    QoSInfo(0.0, 0.0, 0.0), use_default(true), inflight_requests(0)
  {
    // 节流统计采用六十秒的衰减半衰期。
    throttle = DecayCounter(60.0); // 60secs
    latency_sum = 0.0;
    latency_cnt = 0.0;
  };

  // 读取衰减后计数的整数部分。
  uint64_t get_throttle_cnt() const
  {
    return (uint64_t)throttle.get();
  }

  // 为满足两个节流阈值的出队样本增加一次记录。
  void hit_throttle()
  {
    throttle.adjust();
  }

  // 用新的排队时长更新平均值所需的两项累计量。
  void update_latency(double latency)
  {
    latency_sum += latency;
    latency_cnt += 1;

    // 样本权重达到一千时两项同时减半，保留均值并减小历史影响。
    if (latency_cnt >= 1000) {
      latency_sum /= 2;
      latency_cnt /= 2;
    }
  }

  // 返回平均等待秒数，无样本导致非数时返回零。
  double get_latency_avg() const
  {
    double val = latency_sum / latency_cnt;
    if (std::isnan(val))
      return 0.0;
    return val;
  }

  // 返回去重后的成员数，供回收卷时判断。
  int32_t get_session_cnt() const
  {
    return session_list.size();
  }

  // 选择读取卷内参数还是全局参数。
  bool is_use_default() const
  {
    return use_default;
  }
  // 切换策略来源，不复制全局配置。
  void set_use_default(bool _use_default)
  {
    use_default = _use_default;
  }

  // 由更新事件处理路径发布卷更新标记。
  void set_updated(bool flag)
  {
    updated = flag;
  }

  // 请求入口读取此标记后还需检查三项参数。
  bool get_updated()
  {
    return updated;
  }

  // 调用方持卷表锁时成组替换卷参数及策略来源。
  void update(const ClientInfo& client_info, const bool use_default)
  {
    // 通过各自的设置函数同步更新原值和倒数。
    set_reservation(client_info.reservation);
    set_weight(client_info.weight);
    set_limit(client_info.limit);
    // 在参数写入后切换生效来源。
    set_use_default(use_default);
  }

  // 以集合插入避免重复登记同一会话。
  void add_session(const SessionId &sid)
  {
    session_list.insert(sid);
  }

  // 只删除当前卷下指定的成员。
  void remove_session(const SessionId &sid)
  {
    auto it = session_list.find(sid);
    // 会话已移除时保持现有集合不变。
    if (it != session_list.end()) {
      session_list.erase(it);
    }
  }

  // 返回调度阶段的计数，不反映服务器尚未应答的操作总数。
  int get_inflight_request() const
  {
    return inflight_requests;
  }

  // 在交给调度库前增加一次。
  void increase_inflight_request()
  {
    inflight_requests++;
  }

  // 默认处理回调退出服务器临界区后减去一次。
  void decrease_inflight_request()
  {
    inflight_requests--;
  }

  void dump(Formatter *f, const std::string &vid) const
  {
    f->dump_string("volume_id", vid);
    f->dump_bool("use_default", is_use_default());
    if (!is_use_default()) {
      f->dump_float("reservation", get_reservation());
      f->dump_float("weight", get_weight());
      f->dump_float("limit", get_limit());
    }
    f->dump_int("throttle", get_throttle_cnt());
    f->dump_float("latency_avg", get_latency_avg());
    f->dump_int("inflight_requests", get_inflight_request());
    f->dump_int("session_cnt", get_session_cnt());
    {
      f->open_array_section("session_list");
      for (auto &it : session_list) {
        f->dump_string("session_id", it);
      }
      f->close_section();
    }
  }
};

ostream& operator<<(ostream& os, const VolumeInfo* vi);

// 默认策略同时保存调度开关和各卷可继承的三项参数。
class mds_dmclock_conf : public QoSInfo {
private:
  // 决定请求是否尝试进入按卷调度路径。
  bool enabled;

public:
  // 构造初期关闭调度，实际值由调度器读取配置后填充。
  mds_dmclock_conf(): QoSInfo(0.0, 0.0, 0.0), enabled(false){};

  // 返回缓存的功能开关。
  bool get_status() const
  {
    return enabled;
  }

  // 供请求和会话入口判断是否使用调度。
  bool is_enabled() const
  {
    return enabled;
  }

  // 只修改开关，队列排空由停用流程负责。
  void set_status(const bool _enabled)
  {
    enabled = _enabled;
  }
};

// 事件线程状态与是否启用卷调度分别管理。
enum class SchedulerState {
  // 初始枚举值，当前构造路径直接设置运行态。
  INIT,
  // 每批事件处理后仍处于此状态才继续循环。
  RUNNING,
  // 关闭方通知等待线程结束外层循环。
  FINISHING,
  // 等待工作线程返回后的终态。
  SHUTDOWN,
};

class MDSRank;

// 在服务器处理请求之前按会话挂载根实施调度。
class MDSDmclockScheduler {
private:
  // 控制消费线程的外层循环。
  SchedulerState state;
  // 保存配置开关与默认卷策略。
  mds_dmclock_conf default_conf;
  // 各卷在途数之和，增减时与卷计数共用卷表锁。
  int total_inflight_requests;
  // 借用所属秩，回调通过它进入服务器。
  MDSRank *mds;
  // 由秩切换路径写入的活跃标记，构造函数未显式赋初值。
  bool mds_is_active;
  // 调度器拥有的优先队列，事件线程结束后销毁。
  Queue *dmclock_queue;
  // 卷键映射到成员集合、策略及统计。
  std::map<VolumeId, VolumeInfo> volume_info_map;
  // 协调会话登记、策略更新和出队回调对卷记录的访问。
  mutable std::mutex volume_info_lock;

public:
  // 深层挂载按前三个目录项归并。
  static constexpr uint32_t SUBVOL_ROOT_DEPTH = 3;

  // 直接借出可变映射，访问期间此接口不代持卷表锁。
  std::map<VolumeId, VolumeInfo> &get_volume_info_map()
  {
    return volume_info_map;
  }
  // 按值取得开关和默认参数。
  mds_dmclock_conf get_default_conf()
  {
    return default_conf;
  }

  /* volume QoS info management */
  // 准备卷记录并排队更新参数。
  void create_volume_info(const VolumeId &vid, const ClientInfo &client_info, const bool use_default);
  // 向已存在的卷登记会话编号。
  void add_session_to_volume_info(const VolumeId &vid, const SessionId &sid);
  // 只更新仍存在的卷，不重建已回收的记录。
  void update_volume_info(const VolumeId &vid, const ClientInfo& client_info, const bool use_default);
  // 返回卷表内地址或空指针，调用方负责保护访问期。
  VolumeInfo *get_volume_info_ptr(const VolumeId &vid);
  // 锁内复制卷信息，未命中返回假。
  bool copy_volume_info(const VolumeId &vid, VolumeInfo &vi);
  // 检查卷键在查询时刻是否存在。
  bool check_volume_info_existence(const VolumeId &vid);
  // 检查卷的异步更新标记。
  bool check_volume_info_updated(const VolumeId &vid);
  // 校验选中策略的三个参数均大于零。
  bool check_volume_info_validity(const VolumeId &vid);
  // 依据到达秒数统计出队等待时间。
  void hit_volume_throttle(const VolumeId &vid, Time arrival);
  // 仅对仍在表中的卷设置更新标记。
  void set_volume_info_updated(const VolumeId &vid);
  // 移除会话并在卷无成员时检查在途数。
  void delete_session_from_volume_info(const VolumeId &vid, const SessionId &sid);
  // 排队切回默认策略，保留会话集合。
  void set_default_volume_info(const VolumeId &vid);
  void dump(Formatter *f) const;

  // 为新接入的会话选择卷并按需建表项。
  void add_session(Session *session);
  // 调度开启时解除卷与会话的关联。
  void remove_session(Session *session);
  // 真值表示补登记，假值表示尝试移除现存会话。
  void add_or_remove_session_map(const bool is_add);

  // 检查调度条件，未满足时直接进入服务器处理。
  void handle_client_request(const MDSReqRef &req);
  // 将带成本的消息投递到事件队列。
  template<typename R>
  void enqueue_client_request(const R &mds_req, VolumeId volume_id, Cost cost);
  // 调度库出队后由此回调在秩锁下递交原消息。
  void submit_request_to_mds(const VolumeId &, std::unique_ptr<ClientRequest> &&, const PhaseType&, const uint64_t);
  // 返回生效参数的借用指针，卷不存在时返回空。
  const ClientInfo *get_client_info(const VolumeId &vid);

  // 响应秩转交的运行时配置变化。
  void handle_conf_change(const std::set<std::string>& changed);

  // 开启功能，秩活跃时补登记现有会话。
  void enable_qos_feature();
  // 停止新请求排队并依次检查两级队列。
  void disable_qos_feature();

  // 按配置在秩活跃时尝试开启。
  void try_enable_qos_feature();
  // 按配置在秩停止服务时尝试停用。
  void try_disable_qos_feature();

  // 此处仅声明按卷读取扩展属性的接口，当前调度实现未调用。
  CInode *read_xattrs(const VolumeId vid);

  /* request event handler */
  // 启动事件消费者，生命周期由调度器管理。
  void begin_schedule_thread();
  // 按线程状态反复进入批量消费流程。
  void process_request();
  // 等待事件并按队首次序转交请求或应用配置。
  void process_request_handler();
  // 保存可由关闭路径等待的工作线程。
  std::thread scheduler_thread;
  // 保护事件容器的入队、移出和长度读取。
  mutable std::mutex queue_mutex;
  // 生产者投递事件及关闭方要求退出时均发出通知。
  std::condition_variable queue_cvar;

  // 事件在移出前由队列独占，尚未计入调度在途数。
  std::deque<std::unique_ptr<Request>> request_queue;
  // 按值投递策略，不等待应用结果。
  void enqueue_update_request(const VolumeId& vid, const ClientInfo& client_info, const bool use_default);
  // 额外携带消费线程执行的完成通知。
  void enqueue_update_request(const VolumeId& vid, const ClientInfo& client_info, const bool use_default, RequestCB cb_func);
  // 返回事件队列长度的瞬时值。
  uint32_t get_request_queue_size() const;

  // 从会话根路径取卷键，缺失时使用空串。
  const VolumeId get_volume_id(Session *session);
  // 用客户端编号生成卷内成员键。
  const SessionId get_session_id(Session *session);
  // 超过子卷根深度时截取目录前缀。
  const VolumeId convert_subvol_root(const VolumeId& volume_id);

  // 拒绝阈值沿用调度时间类型。
  using RejectThreshold = Time;
  // 可描述达到上限时的策略或时间阈值。
  using AtLimitParam = boost::variant<AtLimit, RejectThreshold>;

  // 调度库按卷获取生效参数的入口。
  Queue::ClientInfoFunc client_info_func;
  // 判断服务器当前能否接收调度结果。
  Queue::CanHandleRequestFunc can_handle_func;
  // 接管调度库选中的客户端事件。
  Queue::HandleRequestFunc handle_request_func;

  // 允许分别提供三种回调，空函数使用对应的默认实现。
  MDSDmclockScheduler(MDSRank *m, const Queue::ClientInfoFunc _client_info_func,
      const Queue::CanHandleRequestFunc _can_handle_func,
      const Queue::HandleRequestFunc _handle_request_func) : mds(m)
  {
    // 提供参数查询函数时优先采用它。
    if (_client_info_func) {
      client_info_func = _client_info_func;
    } else {
      // 默认按卷查表并选择全局或独立参数。
      client_info_func = std::bind(&MDSDmclockScheduler::get_client_info, this, _1);
    }

    // 接收能力可由调用方单独决定。
    if (_can_handle_func) {
      can_handle_func = _can_handle_func;
    } else {
      // 默认始终允许分派，不以服务器在途数设额外门槛。
      can_handle_func = []()->bool{ return true;};
    }

    // 可替换出队处理函数，撤下待调度请求时也会调用它。
    if (_handle_request_func) {
      handle_request_func = _handle_request_func;
    } else {
      // 默认将四个出队参数转给本对象的服务器提交入口。
      handle_request_func = std::bind(&MDSDmclockScheduler::submit_request_to_mds, this, _1, _2, _3, _4);
    }

    // 先绑定回调再创建优先队列，供事件线程使用。
    dmclock_queue = new Queue(client_info_func,
        can_handle_func,
        handle_request_func);

    // 在启动线程之前设为运行态并清零总计数。
    state = SchedulerState::RUNNING;
    total_inflight_requests = 0;

    // 消费线程先启动，功能是否开启另由配置决定。
    begin_schedule_thread();

    // 读取全局保留速率、权重和上限，同步计算倒数。
    default_conf.set_reservation(g_conf().get_val<double>("mds_dmclock_reservation"));
    default_conf.set_weight(g_conf().get_val<double>("mds_dmclock_weight"));
    default_conf.set_limit(g_conf().get_val<double>("mds_dmclock_limit"));
    // 最后加载请求入口使用的开关。
    default_conf.set_status(g_conf().get_val<bool>("mds_dmclock_enable"));
  }

  // 秩创建调度器时传入空函数以选用整套默认回调。
  MDSDmclockScheduler(MDSRank *m) :
    MDSDmclockScheduler(m,
      Queue::ClientInfoFunc(),
      Queue::CanHandleRequestFunc(),
      Queue::HandleRequestFunc())
  {
    // empty
  }

  // 等事件线程退出后释放优先队列。
  ~MDSDmclockScheduler();

  // 返回秩拥有的会话表，未绑定秩时为空。
  SessionMap *get_session_map();
  mds_rank_t get_nodeid();
  // 从异步处理路径进入秩主锁保护区。
  void mds_lock();
  // 暂时让出或结束对秩主锁的持有。
  void mds_unlock();
  // 由秩状态转换通知调度器。
  void set_mds_is_active(bool value);
  // 查询最近一次写入的活跃状态。
  bool get_mds_is_active();

  // 借出优先队列指针，所有权仍在调度器。
  Queue *get_dmclock_queue()
  {
    return dmclock_queue;
  }

  // 撤下优先队列中的请求并交给处理函数。
  void cancel_inflight_request();
  // 交给调度库前同时增加卷与总计数。
  void increase_inflight_request(const VolumeId &vid);
  // 回调结束调度记账时同步递减两级计数。
  void decrease_inflight_request(const VolumeId &vid);
  // 读取指定卷尚未核销的调度请求数。
  int get_inflight_request(const VolumeId &vid);
  // 将操作码映射为一个或三个成本单位。
  Cost get_op_cost(int op);
  bool _process_asok_qos_set(const cmdmap_t &cmdmap, std::ostream &ss);
  void process_asok_qos_set(const cmdmap_t &cmdmap, std::ostream &ss, Formatter *f);
  void process_asok_qos_get(const cmdmap_t &cmdmap, std::ostream &ss, Formatter *f);
  bool _process_asok_qos_rm(const cmdmap_t &cmdmap, std::ostream &ss);
  void process_asok_qos_rm(const cmdmap_t &cmdmap, std::ostream &ss, Formatter *f);

  // 停用调度并等待工作线程退出。
  void shutdown();
  friend ostream& operator<<(ostream& os, const VolumeInfo* vi);

  std::string_view get_state_str() const;
};

#endif // MDS_DMCLOCK_SCHEDULER_H_
