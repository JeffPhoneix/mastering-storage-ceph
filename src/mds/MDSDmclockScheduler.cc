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

#include "Server.h"
#include "SessionMap.h"
#include "MDSDmclockScheduler.h"
#include "mds/MDSMap.h"
#include "common/debug.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << get_nodeid() << ".dmclock_scheduler "

using std::string;
using TOPNSPC::common::cmd_getval;

ostream& operator<<(ostream& os, VolumeInfo* vi)
{
  if (vi) {
    os << "VolumeInfo: (session_cnt " << vi->get_session_cnt() << ") "
        << " reservation " << vi->get_reservation()
        << " weight" << vi->get_weight()
        << " limit " << vi->get_limit();
  } else {
    os << "VolumeInfo has nullptr";
  }
  return os;
}

// 按挂载根的前三个路径分量归并子卷内更深的挂载点。
const VolumeId MDSDmclockScheduler::convert_subvol_root(const VolumeId &volume_id)
{
  // 用目录项深度判断截断位置，避免按字符数切断目录名。
  filepath subvol_root_path(volume_id);

  // 仅超过约定深度时取前缀并补回开头的斜杠。
  if (subvol_root_path.depth() > SUBVOL_ROOT_DEPTH) {
    return "/" + std::string(subvol_root_path.prefixpath(SUBVOL_ROOT_DEPTH).get_path());
  }

  // 较浅路径保留原始卷键。
  return volume_id;
}

// 从会话声明的挂载根选卷，同一会话的不同操作共用此键。
const VolumeId MDSDmclockScheduler::get_volume_id(Session *session)
{
  // 调用者必须已找到会话，空指针不走空卷名分支。
  ceph_assert(session != nullptr);
  // 读取客户端元数据中的根路径，不使用本次操作的目标路径。
  auto client_root_entry = session->info.client_metadata.find("root");
  // 未上报或上报空串的会话共享空字符串键。
  if (client_root_entry == session->info.client_metadata.end() || client_root_entry->second == "") {
    return "";
  }
  // 深层挂载也按子卷根参与调度。
  return convert_subvol_root(client_root_entry->second);
}

// 用客户端实体编号的十进制文本标识卷内会话。
const VolumeId MDSDmclockScheduler::get_session_id(Session *session)
{
  ceph_assert(session != nullptr);
  return std::to_string(session->info.inst.name.num());
}

// 将客户端消息引用及到达时刻交给调度线程，尚未进入优先队列。
template<typename R>
void MDSDmclockScheduler::enqueue_client_request(const R &mds_req, VolumeId volume_id, Cost cost)
{
  dout(10) << __func__ << " volume_id " << volume_id << dendl;

  // 在队列锁内追加，避免与调度线程移走队首并发修改容器。
  std::unique_lock<std::mutex> lock(queue_mutex);
  // 在此记录到达秒数，后续等待时间包含事件队列中的停留时间。
  request_queue.emplace_back(new ClientRequest(mds_req, volume_id, crimson::dmclock::get_time(), cost));
  /* wake up*/
  // 发布新队尾后再通知，消费者醒来即可竞争队列锁。
  lock.unlock();
  queue_cvar.notify_all();
}

// 服务器收到客户端请求消息后先在此分流，尚未按元数据操作码分派。
void MDSDmclockScheduler::handle_client_request(const MDSReqRef &mds_req)
{
  dout(10) << __func__ << " " << *mds_req << dendl;

  // 开关开启、原始来源为客户端且当前秩活跃时才查询卷状态。
  if (mds->mds_dmclock_scheduler->default_conf.is_enabled() == true &&
      mds_req->get_orig_source().is_client() &&
      mds->is_active() &&
      // 先检查卷更新标记，再检查实际使用的三项参数，两次查询各自加锁。
      check_volume_info_updated(get_volume_id(mds->get_session(mds_req))) &&
      check_volume_info_validity(get_volume_id(mds->get_session(mds_req)))) {
    // 操作码决定计费成本，消息大小不参与计算。
    Cost cost = get_op_cost(mds_req->get_op());
    // 只排入事件队列，实际移交服务器由调度回调完成。
    enqueue_client_request<MDSReqRef>(mds_req, get_volume_id(mds->get_session(mds_req)), cost);
  } else {
    // 任何前提不满足都直接交给服务器，不等待配置更新。
    mds->server->handle_client_request(mds_req);
  }
}

// 默认出队回调负责将原消息送回服务器，阶段和成本不改变请求内容。
void MDSDmclockScheduler::submit_request_to_mds(const VolumeId& vid, std::unique_ptr<ClientRequest>&& request,
                                                const PhaseType& phase_type, const uint64_t cost)
{
  dout(10) << __func__ << " volume_id " << vid << dendl;

  // 先统计调度等待时间，避免把等待秩锁和执行请求的时间计入。
  hit_volume_throttle(vid, request->time);

  // 借用包装对象持有的消息引用，包装对象在本次调用期间仍存活。
  const MDSReqRef& req = request->mds_req_ref;

  // 调度回调从服务器分派路径之外进入，先取得保护秩状态的主锁。
  mds_lock();

  // 从请求处理入口继续，避免重新经过调度入口。
  mds->server->handle_client_request(req);

  // 退出服务器临界区后再更新卷计数。
  mds_unlock();

  // 这里只结束调度中的在途记账，服务器仍可能等待目录项、锁或日志。
  decrease_inflight_request(request->get_volume_id());
}

// 先尝试停用调度，再通知事件线程退出并等待其结束。
void MDSDmclockScheduler::shutdown()
{
  dout(10) << __func__ << " state " << get_state_str() << dendl;

  // 已关闭时跳过两级队列的排空流程。
  if (default_conf.is_enabled() == true) {
    disable_qos_feature();
  }

  // 在队列锁内改为收尾状态，与等待新事件的线程协调。
  std::unique_lock<std::mutex> lock(queue_mutex);
  state = SchedulerState::FINISHING;
  lock.unlock();
  // 即使没有新请求也要唤醒已睡眠的消费者。
  queue_cvar.notify_all();

  // 仅在仍持有可等待的线程时执行汇合。
  if (scheduler_thread.joinable()) {
    scheduler_thread.join();
  }

  // 工作线程返回后才标记关闭完成。
  state = SchedulerState::SHUTDOWN;

  dout(10) << __func__ << " state " << get_state_str() << dendl;
}

// 析构时先停止事件线程，再销毁其访问的优先队列。
MDSDmclockScheduler::~MDSDmclockScheduler()
{
  dout(10) << __func__ << dendl;
  shutdown();
  delete dmclock_queue;
}

// 为调度库选择生效参数，返回的是借用指针，未找到卷时为空。
const ClientInfo *MDSDmclockScheduler::get_client_info(const VolumeId &vid)
{
  dout(10) << __func__ << " volume_id " << vid << dendl;
  // 持卷表锁完成查找和参数来源选择，返回后锁不再保护指针。
  std::lock_guard lock(volume_info_lock);

  auto vi = get_volume_info_ptr(vid);
  const ClientInfo *ci = nullptr;
  if (vi != nullptr) {
    // 使用默认策略时直接引用全局参数，不读卷内占位值。
    if (vi->is_use_default() == true) {
      dout(15) << __func__ << " default QoS " << *default_conf.get_qos_info() << dendl;
      ci = default_conf.get_qos_info();
    } else {
      dout(15) << __func__ <<  " per client specific QoS " << vi->get_qos_info() << dendl;
      // 自定义策略使用卷记录内嵌的参数对象。
      ci = vi->get_qos_info();
    }
  }
  return ci;
}

void MDSDmclockScheduler::dump(Formatter *f) const
{
  f->open_object_section("qos_info");

  f->open_object_section("qos_state");
  f->dump_bool("qos_enabled", default_conf.is_enabled());
  if (default_conf.is_enabled()) {
    f->dump_string("state", get_state_str());
    f->dump_float("default_reservation", default_conf.get_reservation());
    f->dump_float("default_weight", default_conf.get_weight());
    f->dump_float("default_limit", default_conf.get_limit());
    f->dump_int("mds_dmclock_queue_size", get_request_queue_size());
    f->dump_int("inflight_requests", total_inflight_requests);
  }
  f->close_section(); // qos_state

  f->open_array_section("volume_infos");
  std::lock_guard lock(volume_info_lock);
  for (auto it = volume_info_map.begin(); it != volume_info_map.end(); it++) {
    auto vol_info = it->second;
    f->open_object_section("volume_info");
    vol_info.dump(f, it->first);
    f->close_section();
  }
  f->close_section(); // volume_infos

  f->close_section(); // qos_info
}

// 查找卷记录但不创建，调用方须在使用指针期间协调卷表删除。
VolumeInfo *MDSDmclockScheduler::get_volume_info_ptr(const VolumeId &vid)
{
  auto it = volume_info_map.find(vid);
  // 仅命中时返回映射内对象地址。
  if (it != volume_info_map.end()) {
    return &it->second;
  }
  return nullptr;
}

// 在卷表锁内复制快照，未命中时保持输出参数原值。
bool MDSDmclockScheduler::copy_volume_info(const VolumeId &vid, VolumeInfo &vi)
{
  // 将查找和复制放在同一临界区，避免会话退出时记录被移除。
  std::lock_guard lock(volume_info_lock);
  auto it = volume_info_map.find(vid);
  if (it != volume_info_map.end()) {
    vi = it->second;
    return true;
  }
  return false;
}

// 只判断卷键当前是否存在，不保证更新事件已执行。
bool MDSDmclockScheduler::check_volume_info_existence(const VolumeId &vid)
{
  // 与创建及最后会话删除共用卷表锁。
  std::lock_guard lock(volume_info_lock);
  if (get_volume_info_ptr(vid) != nullptr) {
    return true;
  }
  return false;
}

// 检查卷是否存在且已有更新标记，供请求入口决定能否排队。
bool MDSDmclockScheduler::check_volume_info_updated(const VolumeId &vid)
{
  // 在同一临界区查找并读取标志，避免解引用已删除的记录。
  std::lock_guard lock(volume_info_lock);
  VolumeInfo* vi = get_volume_info_ptr(vid);
  // 找不到卷时短路，不读取标记。
  if (vi != nullptr && vi->get_updated()) {
    return true;
  }
  return false;
}

// 按进入事件队列至出队回调的秒数更新卷等待统计。
void MDSDmclockScheduler::hit_volume_throttle(const VolumeId &vid, Time arrival)
{
  // 同一卷的在途数、策略选择和统计更新共用卷表锁。
  std::lock_guard lock(volume_info_lock);
  VolumeInfo* vi = get_volume_info_ptr(vid);

  // 仅对仍存在且带更新标记的卷取样。
  if (vi != nullptr && vi->get_updated()) {
    double expected_lat;
    double expected_iops;

    // 默认策略使用全局上限的倒数作为期望间隔秒数。
    if (vi->is_use_default()) {
      expected_lat = (double)1.0 / default_conf.get_limit();
      expected_iops = default_conf.get_limit();
    } else {
      // 自定义策略按该卷上限计算同一阈值。
      expected_lat = (double)1.0 / vi->get_limit();
      expected_iops = vi->get_limit();
    }

    // 两端使用同一调度时钟，差值不包含后续元数据处理。
    double latency = crimson::dmclock::get_time() - arrival;

    dout(10) << __func__ << " Volume " << vid <<
      " current latency " << latency <<
      " expected latency " << expected_lat <<
      " inflight request " << vi->get_inflight_request() <<
      " expected iops " << expected_iops << dendl;

    // 等待超出间隔且在途数大于上限数值才计一次节流，计数本身不阻塞请求。
    if (latency > expected_lat && vi->get_inflight_request() > expected_iops) {
      vi->hit_throttle();
    }

    // 未达到节流阈值的样本也参与平均等待时间计算。
    vi->update_latency(latency);
  }
}

// 校验当前生效的保留速率、权重和上限是否全为正。
bool MDSDmclockScheduler::check_volume_info_validity(const VolumeId &vid)
{
  // 在卷表锁内选择参数来源，避免同时切换卷策略。
  std::lock_guard lock(volume_info_lock);
  VolumeInfo* vi = get_volume_info_ptr(vid);
  if (vi != nullptr) {
    // 继承默认值的卷不校验本地占位参数。
    if (vi->is_use_default() == true) {
      const ClientInfo *ci = default_conf.get_qos_info();
      // 任一参数为零或负数都不能通过入口检查。
      if (ci->reservation > 0.0 &&
          ci->weight > 0.0 &&
          ci->limit > 0.0) {
        return true;
      }

    } else {
      // 独立策略直接检查卷内三项数值。
      if (vi->get_reservation() > 0.0 &&
          vi->get_weight() > 0.0 &&
          vi->get_limit() > 0.0)
      return true;
    }
  }
  // 卷不存在或参数不满足要求时让请求绕过调度。
  return false;
}

// 调度线程通知优先队列刷新后为仍存在的卷标记更新。
void MDSDmclockScheduler::set_volume_info_updated(const VolumeId &vid)
{
  // 与请求入口的标记读取共用卷表锁。
  std::lock_guard lock(volume_info_lock);
  VolumeInfo* vi = get_volume_info_ptr(vid);
  // 等待期间卷可能已被删除，此时不重新建卷。
  if (vi != nullptr) {
    vi->set_updated(true);
  }
}

// 客户端事件即将交给调度库时开始卷级和全局记账。
void MDSDmclockScheduler::increase_inflight_request(const VolumeId &vid)
{
  // 同一把锁内更新两级计数，避免并发回调覆盖增量。
  std::lock_guard lock(volume_info_lock);
  VolumeInfo* vi = get_volume_info_ptr(vid);
  // 进入在途阶段要求对应卷仍在表内。
  ceph_assert(vi!=nullptr);
  vi->increase_inflight_request();
  total_inflight_requests++;
}

// 服务器处理入口返回后，由默认回调核销一次调度记账。
void MDSDmclockScheduler::decrease_inflight_request(const VolumeId &vid)
{
  // 持卷表锁同步递减卷计数与总数。
  std::lock_guard lock(volume_info_lock);
  VolumeInfo* vi = get_volume_info_ptr(vid);
  // 卷记录必须保留到在途请求完成核销。
  ceph_assert(vi!=nullptr);
  vi->decrease_inflight_request();
  total_inflight_requests--;
}

// 读取已登记卷的在途数，不包含尚未消费的事件。
int MDSDmclockScheduler::get_inflight_request(const VolumeId &vid)
{
  // 读取与出队增减共用卷表锁。
  std::lock_guard lock(volume_info_lock);
  VolumeInfo* vi = get_volume_info_ptr(vid);
  // 缺少卷记录属于调用前提失效，不能视作零请求。
  ceph_assert(vi!=nullptr);
  return vi->get_inflight_request();
}

// 先在卷表中准备记录，再投递参数更新事件。
void MDSDmclockScheduler::create_volume_info(const VolumeId &vid, const ClientInfo &client_info,
                                              const bool use_default)
{
  dout(10) << __func__ << " volume_id " << vid << " client_info "
          << client_info << " use_default" <<  use_default << dendl;

  // 锁定卷表后再次查找，避免重复插入覆盖已有会话集合。
  std::lock_guard lock(volume_info_lock);
  VolumeInfo* vi = get_volume_info_ptr(vid);

  // 已有记录直接复用，新记录先使用默认占位参数。
  if (vi == nullptr) {
    auto [it, success]  = volume_info_map.insert(std::make_pair(std::move(vid), VolumeInfo()));
    // 锁内查无此键后插入应当成功。
    ceph_assert(success==true);
    vi = &it->second;
  }

  // 持卷表锁时还会取得队列锁，消费者在更新卷前先释放队列锁。
  enqueue_update_request(vid, client_info, use_default);
}

// 为已创建的卷登记会话，同一编号重复插入只保留一份。
void MDSDmclockScheduler::add_session_to_volume_info(const VolumeId &vid, const SessionId &sid)
{
  dout(10) << __func__ << " volume_id " << vid << " session_id " << sid << dendl;

  // 将卷查找和成员插入放在同一临界区。
  std::lock_guard lock(volume_info_lock);
  VolumeInfo* vi = get_volume_info_ptr(vid);
  // 会话登记不能替代建卷和首次更新。
  ceph_assert(vi!=nullptr);
  vi->add_session(sid);
}

// 移除会话，最后一个会话离开时检查卷能否回收。
void MDSDmclockScheduler::delete_session_from_volume_info(const VolumeId &vid, const SessionId &sid)
{
  dout(10) << __func__ << " volume_id " << vid << " session_id " << sid << dendl;

  // 持锁完成删除、空集合检查和擦除，避免新成员插入其间。
  std::lock_guard lock(volume_info_lock);

  auto it = volume_info_map.find(vid);
  // 已无卷记录时无需再删除。
  if (it != volume_info_map.end()) {
    auto vi = &it->second;
    // 从集合中移除指定编号，其他挂载仍共享原策略。
    vi->remove_session(sid);
    // 只有没有任何会话时才进入卷回收分支。
    if (vi->get_session_cnt() == 0) {
      dout(15) << __func__ << " erase volume info due to no sessions (volume_id  "
                <<  vid << " session_id " << sid << ")" << dendl;
      // 这里断言在途数已归零，没有等待未完成回调的逻辑。
      ceph_assert(vi->get_inflight_request()==0);
      // 擦除后此前借出的卷内地址失效。
      volume_info_map.erase(it);
    }
    /* the dmclock library supports only removal of idle clients in the background */
  }
}

// 应用队列中携带的参数快照，存在的卷才接受更新。
void MDSDmclockScheduler::update_volume_info(const VolumeId &vid, const ClientInfo& client_info, const bool use_default)
{
  dout(10) << __func__ << " volume_id " << vid << " " << client_info << " use_default " << use_default << dendl;

  // 与读取策略的调度回调互斥，成组修改参数及来源标志。
  std::lock_guard lock(volume_info_lock);
  
  VolumeInfo* vi = get_volume_info_ptr(vid);
  // 卷已被移除时只记录缺失，不因迟到的更新重新创建。
  if (vi) {
    vi->update(client_info, use_default);
  } else {
    dout(5) << " VolumeInfo is unavaiable (vid = " << vid << ")" << dendl;
  }
}

// 通过异步更新把卷切回继承全局参数的模式。
void MDSDmclockScheduler::set_default_volume_info(const VolumeId &vid)
{
  // 三个零仅作为卷内占位值，生效值来自默认配置。
  ClientInfo client_info(0.0, 0.0, 0.0);
  dout(10) << __func__ << " vid " << vid << " " << client_info << dendl;
  // 布尔值为真表示选择默认策略。
  enqueue_update_request(vid, client_info, true);
}

// 开关切换时遍历现存会话，按方向补登记或尝试注销。
void MDSDmclockScheduler::add_or_remove_session_map(const bool is_add)
{
  // 借用当前秩的会话表，缺少秩时直接结束。
  auto sessionmap = get_session_map();
  if (sessionmap == nullptr) {
    dout(10) << __func__ << " sessionmap has nullptr" << dendl;
    return;
  }
  dout(0) << __func__ << dendl;

  // 仅扫描已打开和暂时失联的会话。
  std::list<int> session_state_list = {Session::STATE_OPEN, Session::STATE_STALE};

  // 逐个状态查找已有分组，缺失的分组无需创建。
  for (int session_state : session_state_list) {
      dout(0) << " session state " << session_state << dendl;
    if (auto it = sessionmap->by_state.find(session_state); it != sessionmap->by_state.end()) {
      // 同一卷下每个会话都需单独登记。
      for (const auto &session : *(it->second)) {
        dout(0) << " session " << session << dendl;
        // 开启时按挂载根建立卷与会话的关联。
        if (is_add) {
          add_session(session);
        } else {
          dout(0) << " remove session " << session << dendl;
          // 注销分支仍受移除函数内部的开关判断约束。
          remove_session(session);
        }
      }
    }
  }
}

// 在会话打开或重新接入时建立卷成员关系。
void MDSDmclockScheduler::add_session(Session *session)
{
  // 功能关闭期间不建立调度记录。
  if (get_default_conf().is_enabled() == false) {
    return;
  }

  // 秩未活跃时这里只记日志，后面仍继续登记非空会话。
  if (!get_mds_is_active()) {
    dout(5) << __func__ << " Session cannot be added as mds is not active" << dendl;
  }

  // 必须在提取挂载根和客户端编号前排除空会话。
  if (session == nullptr) {
    dout(5) << __func__ << " session is nullptr" << dendl;
    return;
  }

  // 卷键用于共享策略，会话键用于独立注销。
  VolumeId vid = get_volume_id(session);
  SessionId sid = get_session_id(session);

  dout(10) << __func__ << " volume_id " << vid << " session_id " << sid <<  dendl;

  // 首次遇到该卷才投递初始默认策略，后续会话沿用已有设置。
  if (check_volume_info_existence(vid) == false) {
    ClientInfo client_info(0.0, 0.0, 0.0);
    bool use_default = true;

    // 先创建表项，参数由调度线程异步应用。
    create_volume_info(vid, client_info, use_default);
  } 

  // 成员登记只要求表项存在，无需等待参数更新完成。
  add_session_to_volume_info(vid, sid);
}

// 从会话元数据重新计算登记时的两个键并移除关联。
void MDSDmclockScheduler::remove_session(Session *session)
{
  // 开关已关闭时直接返回，停用流程末尾的批量移除也会走此分支。
  if (get_default_conf().is_enabled() == false) {
    return;
  }
  VolumeId vid = get_volume_id(session);
  SessionId sid = get_session_id(session);
  dout(10) << __func__ << " volume_id " << vid << " session_id " << sid << dendl;
  // 删除最后一个成员时由卷表操作核对在途数。
  delete_session_from_volume_info(vid, sid);
}

// 只取事件队列长度，不含已移出队首或交给调度库的请求。
uint32_t MDSDmclockScheduler::get_request_queue_size() const
{
  // 与生产者入队和消费者取出共用队列锁。
  std::unique_lock<std::mutex> lock(queue_mutex);
  return request_queue.size();
}

// 将不需要完成回调的策略更新排在已有事件之后。
void MDSDmclockScheduler::enqueue_update_request(const VolumeId& vid, const ClientInfo& client_info, const bool use_default)
{
    dout(10) << __func__ <<  " volume_id " << vid << dendl;

    // 客户端事件和配置事件在同一把锁下确定先后次序。
    std::unique_lock<std::mutex> lock(queue_mutex);

    // 复制参数值，调用方返回后事件仍能独立使用它们。
    request_queue.emplace_back(new UpdateRequest(vid, client_info, use_default));

    /* wake up*/
    // 释放队列锁后通知消费者处理更新。
    lock.unlock();
    queue_cvar.notify_all();
}

// 连同更新参数一起保存回调，由消费线程在刷新操作之后调用。
void MDSDmclockScheduler::enqueue_update_request(const VolumeId& vid, const ClientInfo& client_info, const bool use_default, RequestCB cb_func)
{
    dout(10) << __func__ <<  " volume_id " << vid << dendl;

    // 在队列锁内移交完整事件，避免消费者看见未填好的回调。
    std::unique_lock<std::mutex> lock(queue_mutex);

    request_queue.emplace_back(new UpdateRequest(vid, client_info, use_default, cb_func));
    /* wake up*/
    // 发布事件后唤醒等待线程，生产者不在此执行回调。
    lock.unlock();
    queue_cvar.notify_all();
}

// 等待并依次消费当前队列中的客户端请求和参数更新。
void MDSDmclockScheduler::process_request_handler()
{
  // 队列锁保护空队列判断及队首所有权转移。
  std::unique_lock<std::mutex> lock(queue_mutex);

  // 没有事件时等待通知，等待期间释放锁，返回前重新取得。
  if (request_queue.size() == 0) {
    queue_cvar.wait(lock);
  }

  // 唤醒后重新检查长度，空唤醒时直接返回外层状态循环。
  while (request_queue.size()) {
    // 先转移唯一所有权再删槽位，确保解锁后事件仍有效。
    std::unique_ptr<Request> request = std::move(request_queue.front());
    request_queue.erase(request_queue.begin());

    dout(10) << __func__ << " Process request type " << request->get_request_type_str() << dendl;

    // 处理事件前释放队列锁，避免持锁进入卷表、调度库或外部回调。
    lock.unlock();

    // 类型标记决定如何恢复派生对象及其所有权。
    switch(request->get_request_type()) {
      case RequestType::CLIENT_REQUEST:
      {
        // 解除基类指针所有权并交给匹配的客户端请求指针。
        std::unique_ptr<ClientRequest> c_request(static_cast<ClientRequest *>(request.release()));

        dout(10) << " Process client request (queue size " << request_queue.size()
                << " volume_id " << c_request->get_volume_id()
                << " time " << c_request->time
                << " cost " << c_request->cost << ")" << dendl;

        // 先计入在途，确保调度库即使立即回调也有对应计数可减。
        increase_inflight_request(c_request->get_volume_id());

        // 向优先队列移交请求，沿用原到达时刻和成本，附加请求参数均置零。
        dmclock_queue->add_request(std::move(c_request), std::move(c_request->get_volume_id()),
            {0, 0}, c_request->time, c_request->cost);

        break;
      }
      case RequestType::UPDATE_REQUEST:
      {
        // 更新事件由当前线程持有至可选回调返回。
        std::unique_ptr<UpdateRequest> c_request(static_cast<UpdateRequest *>(request.release()));

        dout(10) << " Process update request (queue size " << request_queue.size()
                  << " volume_id " << c_request->get_volume_id() << ")" << dendl;

        // 先将策略写入本地卷表，让后续查询能取到新值。
        update_volume_info(c_request->get_volume_id(), c_request->client_info, c_request->use_default);
        // 再通知调度库按卷键刷新已缓存的客户端参数。
        dmclock_queue->update_client_info(c_request->get_volume_id());
        // 刷新后尝试标记卷，已删除的卷不会被恢复。
        set_volume_info_updated(c_request->get_volume_id());

        // 回调不携带成功状态，执行只说明上述更新步骤已走完。
        if (c_request->cb_func) {
          c_request->cb_func();
        }
        break;
      }
      // 未识别的事件只报错，不提交给服务器。
      default:
        derr << __func__ << " received unknown message " << request->get_request_type_str() << dendl;
    }

    // 重新持有队列锁再查看下一项，也能看到处理期间追加的事件。
    lock.lock();
  }
}

// 工作线程在每批事件处理结束后重新判断是否继续运行。
void MDSDmclockScheduler::process_request()
{
  dout(10) << __func__ << " thread has been invoked" << dendl;
  /*
   * process_request_handler() is responsible for handling request_queue.
   * The function uses mutex-based locking, and
   * if request_queue is empty, it waits until the request is queued.
   * Therefore, it prevents excessive use of CPU by not busy waiting.
   */
  // 收尾状态使外层循环停止，不在单个事件中途取消。
  while (state == SchedulerState::RUNNING) {
    process_request_handler();
  }
  dout(10) << __func__ << " thread has been joined" << dendl;
}

// 启动捕获当前对象的线程，析构必须等待它返回。
void MDSDmclockScheduler::begin_schedule_thread()
{
  scheduler_thread = std::thread([this](){process_request();});
}

// 设置调度开关，活跃秩还要为已有会话补建卷记录。
void MDSDmclockScheduler::enable_qos_feature()
{
  dout(10) << __func__ << dendl;

  // 先保存启用状态，秩暂未活跃也保留该值。
  default_conf.set_status(true);

  // 未活跃时推迟整表登记，活跃切换路径会再次尝试启用。
  if (!get_mds_is_active()) {
    dout(0) << " MDS Rank is not active and QoS feature cannot be enabled." << dendl;
    return;
  }

  // 将已有打开和失联会话纳入按卷调度。
  add_or_remove_session_map(true);
}

// 从优先队列撤下待调度请求并尝试交给处理回调。
void MDSDmclockScheduler::cancel_inflight_request()
{
  dout(10) << __func__ << dendl;
  // 卷表锁作用域覆盖后续回调，默认回调中的等待统计也会申请此锁。
  std::lock_guard lock(volume_info_lock);
  std::list<Queue::RequestRef> req_list;

  // 临时列表接管调度库移出的请求，避免在移除遍历中直接执行服务器逻辑。
  auto accum_f = [&req_list] (Queue::RequestRef&& r)
                  {
                    // 配合逆序取出和头插，保留同一卷内原有顺序。
                    req_list.push_front(std::move(r));
                  };

  // 遍历卷表，只有在途数非零的卷才尝试撤下请求。
  for (auto it : volume_info_map) {
    if (it.second.get_inflight_request()) {
      // 第二个参数指定逆序移出，已交给服务器的请求不在此队列内。
      dmclock_queue->remove_by_client(it.first, true, accum_f);
    }
  }

  dout(10) << __func__ << " canceled requests " << req_list.size() << dendl;

  // 逐个移交撤下的请求，取消的是调度等待，未直接向客户端报错。
  for (auto& it : req_list) {
    dout(10) << " canceled request volume_id " << it->get_volume_id() << " " << *it->mds_req_ref << dendl;
    // 以保留阶段和单位成本调用已绑定的处理函数。
    handle_request_func(it->get_volume_id(), std::move(it), PhaseType::reservation, 1);
  }
  // 仅断言优先队列已空，不代表服务器端操作全部完成。
  ceph_assert(dmclock_queue->empty() == true);
}

// 先阻止新请求进入调度，再分两阶段检查队列是否排空。
void MDSDmclockScheduler::disable_qos_feature()
{
  uint32_t queue_size;
  bool dmclock_empty;

  dout(10) << __func__ << dendl;

  // 后续入口将走服务器直通路径。
  default_conf.set_status(false);

  // 第一阶段等待事件队列清空，至少轮询一次。
  do
  {
    // 让出秩锁，使需要进入服务器的回调有机会继续。
    mds_unlock();
    // 唤醒可能仍在等待的消费线程。
    queue_cvar.notify_all();
    // 每轮休眠一秒后读取事件队列长度。
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    queue_size = get_request_queue_size();
    // 恢复调用方的持锁状态再判断是否继续等待。
    mds_lock();
  } while(queue_size);

  // 第二阶段处理已移交给优先队列的请求。
  do
  {
    // 撤下请求时处理回调可能需要秩锁，因此先释放它。
    mds_unlock();
    // 尝试直接分派尚未出队的请求。
    cancel_inflight_request();
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    // 间隔一秒后以优先队列是否为空决定是否重试。
    dmclock_empty = dmclock_queue->empty();
    mds_lock();
  } while(!dmclock_empty);

  // 此处开关已置假，逐会话移除会在入口提前返回。
  add_or_remove_session_map(false);
}

// 秩进入活跃状态时依配置决定是否启用调度。
void MDSDmclockScheduler::try_enable_qos_feature()
{
  // 从配置读取目标状态，允许先前临时停用的秩恢复。
  if (g_conf().get_val<bool>("mds_dmclock_enable")) {
    enable_qos_feature();
  }
}

// 秩退出活跃服务时按配置决定是否执行停用流程。
void MDSDmclockScheduler::try_disable_qos_feature()
{
  // 这里依据配置项，未直接判断缓存的开关。
  if (g_conf().get_val<bool>("mds_dmclock_enable")) {
    disable_qos_feature();
  }
}

// 秩的配置回调持主锁转交变更，先处理开关再刷新默认参数。
void MDSDmclockScheduler::handle_conf_change(const std::set<std::string>& changed)
{
  dout(10) << __func__ << dendl;

  // 只有变更集合包含开关时才比较目标状态。
  if (changed.count("mds_dmclock_enable")) {
    bool new_val = g_conf().get_val<bool>("mds_dmclock_enable");
    // 开关未变化时避免重复扫描会话或排空队列。
    if (default_conf.is_enabled() != new_val)
    {
      if (new_val == true) {
        // 开启后尝试补登记现存会话。
        enable_qos_feature();
      } else {
        // 关闭时先切断新调度再轮询两级队列。
        disable_qos_feature();
      }
    }
  }

  // 保留速率发生变化或当前已启用时都重读配置。
  if (changed.count("mds_dmclock_reservation") || default_conf.is_enabled() == true) {
    dout(10) << " set reservation " << g_conf().get_val<double>("mds_dmclock_reservation") << dendl;
    // 更新速率及其倒数，再校验保存值。
    default_conf.set_reservation(g_conf().get_val<double>("mds_dmclock_reservation"));
    ceph_assert(default_conf.get_reservation() == g_conf().get_val<double>("mds_dmclock_reservation"));
  }
  // 开启期间即使只改变其他参数也会同步权重。
  if (changed.count("mds_dmclock_weight") || default_conf.is_enabled() == true) {
    dout(10) << " set weight " << g_conf().get_val<double>("mds_dmclock_weight") << dendl;
    // 刷新相对权重供共享默认策略的卷使用。
    default_conf.set_weight(g_conf().get_val<double>("mds_dmclock_weight"));
    ceph_assert(default_conf.get_weight() == g_conf().get_val<double>("mds_dmclock_weight"));
  }
  // 关闭期间仅当上限本身变化时才刷新它。
  if (changed.count("mds_dmclock_limit") || default_conf.is_enabled() == true) {
    dout(10) << " set limit " << g_conf().get_val<double>("mds_dmclock_limit") << dendl;
    // 同步上限及用于计算间隔的倒数。
    default_conf.set_limit(g_conf().get_val<double>("mds_dmclock_limit"));
    ceph_assert(default_conf.get_limit() == g_conf().get_val<double>("mds_dmclock_limit"));
  }

  /* need to check whether conf is updated from ceph.conf when the MDS is restarted */
  dout(10) << __func__ <<  " enable " << default_conf.is_enabled()
            << " reservation " << default_conf.get_reservation()
            << " weight " << default_conf.get_weight()
            << " limit " << default_conf.get_limit() << dendl;
}

mds_rank_t MDSDmclockScheduler::get_nodeid()
{
  if (mds != nullptr) {
    return mds->get_nodeid();
  }
  return 0;
}

// 记录秩状态切换通知，供启用时决定是否扫描会话。
void MDSDmclockScheduler::set_mds_is_active(bool value)
{
  mds_is_active = value;
}

// 返回调度器保存的活跃标记，请求入口另查秩本身的状态。
bool MDSDmclockScheduler::get_mds_is_active()
{
  return mds_is_active;
}
// 借用秩拥有的会话表，未绑定秩时返回空指针。
SessionMap *MDSDmclockScheduler::get_session_map()
{
  if (mds != nullptr) {
    return &mds->sessionmap;
  }
  return 0;
}

// 绑定秩后取得其主锁，供调度回调进入服务器临界区。
void MDSDmclockScheduler::mds_lock()
{
  if (mds != nullptr) {
    mds->mds_lock.lock();
  }
}

// 在服务器处理返回或停用流程等待前让出秩锁。
void MDSDmclockScheduler::mds_unlock()
{
  if (mds != nullptr) {
    mds->mds_lock.unlock();
  }
}

std::string_view MDSDmclockScheduler::get_state_str() const
{
  switch(state) {
    case SchedulerState::INIT:
      return "INIT";
    case SchedulerState::RUNNING:
      return "RUNNING";
    case SchedulerState::FINISHING:
      return "FINISHING";
    case SchedulerState::SHUTDOWN:
      return "SHUTDOWN";
    default:
      return "UNKONWN";
  }
}

// 按元数据操作码给出相对调度成本，单位与数据字节数无关。
Cost MDSDmclockScheduler::get_op_cost(const int op)
{
  switch (op) {
    // 查询、列举、打开及查询文件锁均按一个成本单位计。
    case CEPH_MDS_OP_LOOKUP:
    case CEPH_MDS_OP_LOOKUPHASH:
    case CEPH_MDS_OP_LOOKUPPARENT:
    case CEPH_MDS_OP_LOOKUPINO:
    case CEPH_MDS_OP_LOOKUPNAME:
    case CEPH_MDS_OP_GETATTR:
    case CEPH_MDS_OP_READDIR:
    case CEPH_MDS_OP_OPEN:
    case CEPH_MDS_OP_LOOKUPSNAP:
    case CEPH_MDS_OP_LSSNAP:
    case CEPH_MDS_OP_GETFILELOCK:
      return 1;
    // 修改属性、目录结构、快照或文件锁按三个单位计。
    case CEPH_MDS_OP_SETXATTR:
    case CEPH_MDS_OP_SETATTR:
    case CEPH_MDS_OP_RMXATTR:
    case CEPH_MDS_OP_SETLAYOUT:
    case CEPH_MDS_OP_SETDIRLAYOUT:
    case CEPH_MDS_OP_MKNOD:
    case CEPH_MDS_OP_LINK:
    case CEPH_MDS_OP_UNLINK:
    case CEPH_MDS_OP_RENAME:
    case CEPH_MDS_OP_MKDIR:
    case CEPH_MDS_OP_RMDIR:
    case CEPH_MDS_OP_SYMLINK:
    case CEPH_MDS_OP_CREATE:
    case CEPH_MDS_OP_MKSNAP:
    case CEPH_MDS_OP_RMSNAP:
    case CEPH_MDS_OP_RENAMESNAP:
    case CEPH_MDS_OP_SETFILELOCK:
    // 未列出的操作也采用较高成本。
    default:
      return 3;
  }
}

bool MDSDmclockScheduler::_process_asok_qos_set(const cmdmap_t &cmdmap, std::ostream &ss)
{
  bool rc;
  string path;
  rc = cmd_getval(cmdmap, "path", path);
  if (!rc) {
    ss << "malformed path";
    return false;
  }

  int64_t reservation;
  rc = cmd_getval(cmdmap, "reservation", reservation);
  if (!rc || reservation < 1) {
    ss << "malformed reservation";
    return false;
  }

  int64_t weight;
  rc = cmd_getval(cmdmap, "weight", weight);
  if (!rc || weight < 1) {
    ss << "malformed weight";
    return false;
  }

  int64_t limit;
  rc = cmd_getval(cmdmap, "limit", limit);
  if (!rc || limit < 1) {
    ss << "malformed limit";
    return false;
  }

  if (reservation > limit) {
    ss << "reservation cannot be greater than limit";
    return false;
  }

  if (check_volume_info_existence(path) == false) {
    ss << "volume_info doesn't exist (" << path << ")" ;
    return false;
  }

  dout(5) << "dmclock path " << path << " reservation=" << reservation
    << " weight=" << weight
    << " limit=" << limit <<dendl;

  ClientInfo info(reservation, weight, limit);

  enqueue_update_request(path, info, false);

  return true;
}

void MDSDmclockScheduler::process_asok_qos_set(const cmdmap_t &cmdmap, std::ostream &ss, Formatter *f)
{
  bool success = _process_asok_qos_set(cmdmap, ss);
  f->open_object_section("results");
  f->dump_int("return_code", int(success));
  f->close_section(); // results
}

bool MDSDmclockScheduler::_process_asok_qos_rm(const cmdmap_t &cmdmap, std::ostream &ss)
{
  string path;
  if(!cmd_getval(cmdmap, "path", path)) {
    ss << "malformed path";
    return false;
  }

  if (check_volume_info_existence(path) == false) {
    ss << "volume_info doesn't exist (" << path << ")" ;
    return false;
  }

  dout(5) << "dmclock path " << path << dendl;

  set_default_volume_info(path);

  return true;
}


void MDSDmclockScheduler::process_asok_qos_rm(const cmdmap_t &cmdmap, std::ostream &ss, Formatter *f)
{
  bool success = _process_asok_qos_rm(cmdmap, ss);
  f->open_object_section("results");
  f->dump_int("return_code", int(success));
  f->close_section(); // results
}

void MDSDmclockScheduler::process_asok_qos_get(const cmdmap_t &cmdmap, std::ostream &ss, Formatter *f)
{
  string path;
  if(!cmd_getval(cmdmap, "path", path)) {
    ss << "malformed path";
    return;
  }

  VolumeInfo vi;

  if (!copy_volume_info(path, vi)) {
    ss << "volume_info doesn't exist (" << path << ")" ;
    return;
  }

  f->open_object_section("volume_qos_info");
  vi.dump(f, path);
  f->close_section();
}
