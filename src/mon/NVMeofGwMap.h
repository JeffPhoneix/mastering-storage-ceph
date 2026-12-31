// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef MON_NVMEOFGWMAP_H_
#define MON_NVMEOFGWMAP_H_
#include <map>
#include <iostream>
#include "include/encoding.h"
#include "include/utime.h"
#include "common/debug.h"
#include "common/Formatter.h"
#include "common/ceph_releases.h"
#include "common/version.h"
#include "common/options.h"
#include "common/Clock.h"
#include "msg/Message.h"
#include "common/ceph_time.h"
#include "NVMeofGwTypes.h"

using ceph::coarse_mono_clock;
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define MODULE_PREFFIX "nvmeofgw "
#define dout_prefix *_dout << MODULE_PREFFIX << __PRETTY_FUNCTION__ << " "
class health_check_map_t;

// 按成员表顺序追加管理状态、位置及信标变更描述，保持基础记录布局。
inline void encode_gws_beacon_diff_additions(
  const std::map<NvmeGroupKey, NvmeGwMonStates>& created_gws,
  ceph::bufferlist &bl, uint64_t features);

// 依赖已经解出的成员顺序，将扩展字段回填到同一网关。
inline void decode_gws_beacon_diff_additions(
  std::map<NvmeGroupKey, NvmeGwMonStates>& created_gws,
  ceph::buffer::list::const_iterator &bl);

class Monitor;
/*-------------------*/
// 保存监视器侧的网关配置和逐路径交接进度，发给客户端时另行转换。
class NVMeofGwMap
{
public:
  // 借用所属监视器访问法定人数能力和 OSD 服务，临时消息切片可为空指针。
  Monitor *mon = NULL;

  // epoch is for Paxos synchronization  mechanizm
  // 完整映射使用本服务的全局提交版本，单播临时映射可改填组版本。
  epoch_t epoch = 0;
  // 延迟提案标志默认为关，本模块的编码和提案判断均未使用它。
  bool delay_propose = false;
  // 当前向客户端公布的能力集合，可由管理命令开关其中的差量位。
  uint64_t published_features = 0;
  // 此位控制网关是否采用差量信标，与映射自身的编码版本分开。
  static constexpr uint64_t FLAG_BEACONDIFF = (1<<0);
  // 记录曾自动开启的能力，使周期检查不会反复撤销管理员的关闭操作。
  uint64_t ever_enabled_features = 0;

  // 先按池和组定位，再按网关名保存成员及其对各 ANA 组的状态。
  std::map<NvmeGroupKey, NvmeGwMonStates>  created_gws;

  // map that handles timers started by all Gateway FSMs
  // 同一成员的每个 ANA 组都有独立的计时开关、秒数和绝对期限。
  std::map<NvmeGroupKey, NvmeGwTimers> fsm_timers;
  /**
   * gw_epoch
   *
   * Mapping from NvmeGroupKey -> epoch_t e such that e is the most recent
   * map epoch which affects NvmeGroupKey.
   *
   * The purpose of this map is to allow us to determine whether a particular
   * gw needs to be sent the current map.  If a gw with NvmeGroupKey key already
   * has map epoch e, we only need to send a new map if gw_epoch[key] > e.  See
   * check_sub for this logic.
   *
   * Map mutators generally need to invoke increment_gw_epoch(group_key) when
   * updating the map with a change affecting gws in group_key.
   */
  // 组版本独立累加，一次全局提交可以包含多次组版本递增。
  std::map<NvmeGroupKey, epoch_t> gw_epoch;

  /* in stretched cluster configuration:
   * map stores disaster state per location - can be several locations in disaster state
   * location in disaster:
   *   failbacks/failovers to disaster location are not allowed
   * in disaster recovery state:
   *  periodic process to relocate ana groups, allowed failbacks between locations
   * disaster_locations map should be updated when last location is removed
   * */
  // 位置键存在表示仍受灾或尚在恢复，具体阶段由回迁标志区分。
  std::map<NvmeGroupKey, LocationStates> disaster_locations;

  // 重建消息所需的客户端视图，过滤删除中和不可用的网关。
  void to_gmap(std::map<NvmeGroupKey, NvmeGwMonClientStates>& Gmap) const;
  // 从非空子系统报告确认命名空间已迁走，一轮最多删除一名成员。
  void track_deleting_gws(const NvmeGroupKey& group_key,
    const BeaconSubsystems&  subs, bool &propose_pending);
  // 整组都在删除时无需等待新信标，由命令路径尝试强制清理。
  void check_all_gws_in_deleting_state(const NvmeGwId &gw_id,
    const NvmeGroupKey& group_key);
  // 在组内复用或分配 ANA 组号，重复创建普通成员返回已存在。
  int cfg_add_gw(const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    uint64_t features);
  // 标记删除并记录起始时刻，成功时身份可能仍在表中。
  int cfg_delete_gw(const NvmeGwId &gw_id, const NvmeGroupKey& group_key);
  // 修改管理状态，重复设置不额外请求提案。
  int cfg_admin_state_change(const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
		  gw_admin_state_t state, bool &propose_pending);
  // 变更位置时清理失去最后一个成员的旧位置记录。
  int cfg_set_location(const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
		  std::string &location, bool &propose_pending);
  // 判断同一位置是否还有指定网关以外的成员。
  bool is_last_gw_in_location(const NvmeGwId &gw_id,
              const NvmeGroupKey& group_key, NvmeLocation& location);
  // 仅允许登记已配置且无在线成员的位置。
  int cfg_location_disaster_set(const NvmeGroupKey& group_key,
          std::string &location, bool &propose_pending);
  // 解除受灾限制时可能先进入回迁阶段，也可能直接移除记录。
  int cfg_location_disaster_clear(const NvmeGroupKey& group_key,
          std::string &location, bool &propose_pending);
  // 启用前核对监视器能力，按开关是否改变传出提交需求。
  int cfg_enable_disable_beacon_diff(bool enable, bool &propose_pending);
  // 为已登记成员处理保活，以网关报告的 OSD 版本推进隔离等待。
  void process_gw_map_ka(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    epoch_t& last_osd_epoch,  bool &propose_pending);
  // 下线时保留删除态，逐路径处理接管并要求重新握手。
  int process_gw_map_gw_down(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    bool &propose_pending);
  // 存活但不能提供路径的成员退回已创建，保留本地心跳跟踪。
  int process_gw_map_gw_pass_to_created(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    bool &propose_pending);
  // 扫描已启动的路径计时器，把到期事件交给当前状态处理。
  void update_active_timers(bool &propose_pending);
  // 周期补查无人服务的路径、延迟回切以及跨位置迁移。
  void handle_abandoned_ana_groups(bool &propose_pending);
  // true (once) if "allow_failovers_ts" of some GW has expired; expired
  // timestamps are cleared so the same expiration is reported only once
  // 清空本轮到期的暂停期限，返回是否需要立即补查接管。
  bool consume_expired_skip_failovers();
  // 此处仅声明移除子系统的接口，信标中的删除描述由监视器合并。
  void handle_removed_subsystems(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    const std::vector<NvmeNqnId> &current_subsystems, bool &propose_pending);
  // 以秒为单位启动指定网关和 ANA 组的交接计时。
  void start_timer(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    NvmeAnaGrpId anagrpid, uint8_t value);
  // 此处仅声明快速重启接口，实际启动信标由监视器分支处理。
  void handle_gw_performing_fast_reboot(const NvmeGwId &gw_id,
       const NvmeGroupKey& group_key, bool &map_modified);
  // 登记完整启动并根据离线时长评估同组暂停窗口。
  void gw_performed_startup(const NvmeGwId &gw_id,
       const NvmeGroupKey& group_key, bool &propose_pending);
  // 绑定订阅所用的对端地址，清除同组其他成员的重复绑定。
  void set_addr_vect(const NvmeGwId &gw_id,
      const NvmeGroupKey& group_key, const entity_addr_t &addr_vect);
  // interval == 0 means "use mon_nvmeofgw_skip_failovers_interval"
  // 将同组接管截止时间向后推，零秒代表采用配置值。
  void skip_failovers_for_group(const NvmeGroupKey& group_key,
      std::chrono::seconds interval = std::chrono::seconds(0));
  // 普通信标乱序时返回假并输出上次接受的序列，旧协议跳过校验。
  bool put_gw_beacon_sequence_number(const NvmeGwId &gw_id, int gw_version,
      const NvmeGroupKey& group_key, uint64_t beacon_sequence,
      uint64_t& old_sequence);
  // 启动信标可直接重设序列和乱序标志。
  bool set_gw_beacon_sequence_number(const NvmeGwId &gw_id, int gw_version,
         const NvmeGroupKey& group_key, uint64_t beacon_sequence);
  // 返回灾难表是否命中，另由引用区分是否在恢复。
  bool is_location_in_disaster(const NvmeGroupKey& group_key,
             NvmeLocation& location, bool &cleanup_in_process);
  // 未提供网关名时只检查组余量，指定目标后可在通过时一并禁用。
  int is_ok_to_stop(const NvmeGroupKey& group_key, const NvmeGwId &gw_id,
             bool gw_present, bool disable_if_ok, bool &propose_pending);
private:
  // 彻底移除成员前从所有网关撤销其原属组号。
  int  do_delete_gw(const NvmeGwId &gw_id, const NvmeGroupKey& group_key);
  // 仅擦除身份和计时表，供新身份继承旧组号时使用。
  int  do_erase_gw_id(const NvmeGwId &gw_id,
      const NvmeGroupKey& group_key);
  // 为一个成员建立某组号的备用路径、计时器及隔离数据。
  void add_grp_id(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    const NvmeAnaGrpId grpid);
  // 同步移除一个组号在此成员上的三份状态。
  void remove_grp_id(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    const NvmeAnaGrpId grpid);
  // 根据故障前的路径角色决定撤销等待还是寻找接管者。
  void fsm_handle_gw_down(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    gw_states_per_group_t state, NvmeAnaGrpId grpid,  bool &map_modified);
  // 网关仍存活却无法服务时解除其正在参与的路径交接。
  void fsm_handle_gw_no_subsystems(
     const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
     gw_states_per_group_t state, NvmeAnaGrpId grpid,  bool &map_modified);
  // 删除原属组号前让代管方退出活动或交还状态。
  void fsm_handle_gw_delete(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    gw_states_per_group_t state, NvmeAnaGrpId grpid,  bool &map_modified);
  // 以信标上报的 OSD 版本检查接管路径是否可以结束等待。
  void fsm_handle_gw_alive(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    NvmeGwMonState & gw_state, gw_states_per_group_t state,
    NvmeAnaGrpId grpid, epoch_t& last_osd_epoch, bool &map_modified);
  // 到期后重新检查交接双方，必要时保留计时器供下轮重查。
  void fsm_handle_to_expired(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    NvmeAnaGrpId grpid,  bool &map_modified);
  // 为回切和位置迁移设置相同的双端准备状态。
  void fsm_handle_failback_and_relocation(const NvmeGwId &owner_gw_id,
     const NvmeGwId &failover_gw_id, const NvmeGroupKey& group_key,
     NvmeAnaGrpId grpid, bool &map_modified);
  // 优先在故障方所在位置选择接管者，繁忙时暂缓扩大范围。
  void find_failover_candidate(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    NvmeAnaGrpId grpid, bool &propose_pending);
  // 原属网关恢复时查找当前代管方，避免重复激活。
  void find_failback_gw(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    bool &propose_pending);
  // 为接管方设置直接激活或等待隔离版本的路径状态。
  void set_failover_gw_for_ANA_group(
    const NvmeGwId &failed_gw_id, const NvmeGroupKey& group_key,
    const NvmeGwId &gw_id, NvmeAnaGrpId groupid);
  // 统计报告中引用目标原属组号的命名空间总数。
  int get_num_namespaces(const NvmeGwId &gw_id,
    const NvmeGroupKey& group_key, const BeaconSubsystems&  subs );
  // 返回启动时指定的秒数，不代表剩余时间。
  int get_timer(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    NvmeAnaGrpId anagrpid);
  // 关闭超时扫描开关并保留计时记录。
  void cancel_timer(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    NvmeAnaGrpId anagrpid);
  // 检查同组号多处活动的情况，发现冲突只记录而不回滚。
  void validate_gw_map(
    const NvmeGroupKey& group_key);
  // 增加组订阅计数，缺失时从当前映射版本起算。
  void increment_gw_epoch(const NvmeGroupKey& group_key);
  // 可选放宽位置条件，分别报告选中、暂时繁忙和无候选。
  int find_failover_gw_logic(const NvmeGroupKey& group_key,
    NvmeGwMonStates& gws_states, NvmeLocation& location,
    NvmeGwId& min_loaded_gw_id, bool ignore_locations);
  // 返回首个正在恢复的位置，仅在成功时写入输出参数。
  bool get_location_in_disaster_cleanup(const NvmeGroupKey& group_key,
             NvmeLocation& returned_location);
  // 清除指定位置，返回该条目原先是否存在。
  bool disaster_map_remove_location(const NvmeGroupKey& group_key,
             NvmeLocation& location);
  // 位置数校验入口当前没有实施数量限制。
  bool validate_number_locations(int num_gws, int num_locations);
  // 扫描位置恢复进度，每次至多尝试发起一条路径迁移。
  void check_relocate_ana_groups(const NvmeGroupKey& group_key,
           bool &propose);
  // 为目标位置选择接收者，是否启动交接由修改标志反映。
  int relocate_ana_grp(const NvmeGwId &src_gw_id,
   const NvmeGroupKey& group_key, NvmeAnaGrpId grpid,
   NvmeLocation& location, bool &propose);

public:
  // 请求隔离故障方的访问地址，返回零时请求也可能仍在等待可写。
  int blocklist_gw(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    NvmeAnaGrpId ANA_groupid, epoch_t &epoch, bool failover);

  // 序列化监视器间复制的全量快照，客户端切片使用另一套编码。
  void encode(ceph::buffer::list &bl, uint64_t features) const  {
    using ceph::encode;
    // 当前结构写第三版，保留第一版的兼容下限。
    static const uint8_t version = 3;
    static const uint8_t cversion = 1;
    ENCODE_START(version, cversion, bl);
    // 首先写全局版本，刷新时用它与提交进度比较。
    encode(epoch, bl);// global map epoch

    // 成员基础数据和逐路径计时表沿用法定人数支持的连接特性。
    encode(created_gws, bl, features); //Encode created GWs
    // 保留正在等待的交接期限，使装载后可以继续扫描。
    encode(fsm_timers, bl, features);
    // 单独保存每组的订阅进度，避免其他组提交导致无关推送。
    encode(gw_epoch, bl);
    // 扩展记录依赖前面写入的成员及子系统顺序。
    encode_gws_beacon_diff_additions(created_gws, bl, features);
    // 持久化位置限制和恢复阶段，防止换领导者后丢失。
    encode(disaster_locations, bl);
    // 分开记录历史启用和当前发布状态，手动关闭后两者可以不同。
    encode(ever_enabled_features, bl);
    encode(published_features, bl);
    ENCODE_FINISH(bl);
  }

  // 按结构版本恢复快照，仅在存在相应扩展时读取尾部字段。
  void  decode(ceph::buffer::list::const_iterator &bl) {
    using ceph::decode;
    DECODE_START(3, bl);

    // 先恢复全局版本，再装载该版本对应的成员。
    decode(epoch, bl);
    dout(20)  << "decode epoch "  << dendl;
    // 后续扩展字段要借助这份成员表定位目标。
    decode(created_gws, bl);
    dout(20)  << "decode created gws "  << dendl;
    // 恢复各网关尚未结束的路径等待。
    decode(fsm_timers, bl);
    dout(20)  << "decode fsm timers "  << dendl;
    // 第二版开始独立存储组版本，旧版缺项可在下次编码前补齐。
    if (struct_v >= 2) {
      decode(gw_epoch, bl);
      dout(20)  << "decode gw epoch "  << dendl;
    }
    // 第三版才附带成员扩展、灾难位置及两组能力位。
    if (struct_v >=3) {
      // 按基础成员顺序回填管理状态、位置及变更描述。
      decode_gws_beacon_diff_additions(created_gws, bl);
      // 恢复灾难记录后才能区分禁止接管和允许回迁的位置。
      decode(disaster_locations, bl);
      // 历史位供周期自动启用判断，发布位供客户端视图使用。
      decode(ever_enabled_features, bl);
      decode(published_features, bl);
      dout(20) << " decoded features " << published_features << dendl;
    }
    DECODE_FINISH(bl);
  }

  void get_health_checks(health_check_map_t *checks);
};

#include "NVMeofGwSerialize.h"

#endif /* SRC_MON_NVMEOFGWMAP_H_ */
