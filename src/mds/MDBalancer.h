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
#ifndef CEPH_MDBALANCER_H
#define CEPH_MDBALANCER_H

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "include/types.h"
#include "common/ceph_time.h" // for coarse_mono_time()
#include "include/cephfs/types.h" // for mds_rank_t
#include "common/Clock.h"
#include "common/ref.h"
#include "mdstypes.h" // for max_mds_bitset_t

struct dirfrag_t;
struct mds_load_t;
class MDSMap;
class MDSRank;
class MHeartbeat;
class CInode;
class CDir;
class Messenger;
class MonClient;
class Message;

// 每个 MDSRank 持有一个均衡器，负责统计目录热度、选择迁出对象和安排分片调整。
class MDBalancer {
public:
  // 用单调时钟比较间隔，避免系统时间校正改变触发顺序。
  using clock = ceph::coarse_mono_clock;
  // 各采样窗口和递归搜索的起点使用同一时钟。
  using time = ceph::coarse_mono_time;
  // 缓存打开后的回调需要重新进入私有的心跳发送路径。
  friend class C_Bal_SendHeartbeat;

  // 借用所属 rank 及通信组件，并缓存均衡配置。
  MDBalancer(MDSRank *m, Messenger *msgr, MonClient *monc);
  // 成员容器随实例销毁，外部组件仍由原持有者管理。
  ~MDBalancer() noexcept;

  // 由 MDCache 转交配置变更，只刷新命中的选项。
  void handle_conf_change(const std::set<std::string>& changed, const MDSMap& mds_map);

  // 接收 MDSRank 已按来源和类型筛过的均衡心跳。
  int proc_message(const cref_t<Message> &m);

  /**
   * Regularly called upkeep function.
   *
   * Sends MHeartbeat messages to the mons.
   */
  // 活跃节点周期检查放置策略，由零号向其他在线 MDS 发起负载交换。
  void tick();

  // 从待处理目录和现有权威子树两处落实固定或临时放置策略。
  void handle_export_pins(void);
  // 尝试迁走本机不在允许集合中的非空权威子树。
  void handle_rank_mask(void);

  // 导出编码前从祖先统计扣除本次迁出的权威负载。
  void subtract_export(CDir *ex);
  // 导入端恢复目录负载后再把它计入祖先。
  void add_import(CDir *im);
  // 重命名时传入旧父目录做减法，传入新父目录时令 inc 为真。
  void adjust_pop_for_rename(CDir *pdir, CDir *dir, bool inc);

  // 按操作类型记录 inode 热度，有父目录项时继续向上传播。
  void hit_inode(CInode *in, int type);
  // 默认记一次访问，读取目录时可按返回条目数加权。
  void hit_dir(CDir *dir, int type, double amount=1.0);

  // fast 允许用当前分发后的回调抢先执行已延迟的拆分。
  void queue_split(const CDir *dir, bool fast);
  // 延迟检查兄弟分片，合并范围以回调时的缓存为准。
  void queue_merge(CDir *dir);
  // 只查询待执行回调，不能据此判断 MDCache 是否已完成分片。
  bool is_fragment_pending(dirfrag_t df);

  /**
   * Based on size and configuration, decide whether to issue a queue_split
   * or queue_merge for this CDir.
   *
   * \param hot whether the directory's temperature is enough to split it
   */
  // 在允许自动分片时综合目录大小和读写热度安排调整。
  void maybe_fragment(CDir *dir, bool hot);

  // 零号失效时丢弃依赖旧心跳轮次的过载历史。
  void handle_mds_failure(mds_rank_t who);

  int dump_loads(Formatter *f, int64_t depth = -1) const;
  // 解析子树有效掩码，只有返回零时才能用输出位图选择目的地。
  int get_rank_mask_bitset(CDir *dir, max_mds_bitset_t& rank_mask_bitset);
  std::string bitmask_to_str(max_mds_bitset_t& bitmask);
  void print_auth_subtrees(std::vector<CDir*> authsubs);
  // 校验客户端的十进制编号列表，失败向输出流写原因并保留原位图。
  int rank_mask_list_str_to_bitset(CInode *cur, std::string& rank_mask_list_str, max_mds_bitset_t& rank_mask_bitset, std::ostream& ss);

  // 供 inode 判断是否启用目录放置策略。
  bool get_bal_export_pin() const {
    return bal_export_pin;
  }
  // 供 CDir 用分片大小加快照条目数判断能否合并。
  int64_t get_bal_merge_size() const {
    return bal_merge_size;
  }
  // 返回按目录项计的拆分阈值，供普通和快速路径共用。
  int64_t get_bal_split_size() const {
    return bal_split_size;
  }
  // 返回快速拆分上限相对普通大小阈值的倍数。
  double get_bal_fragment_fast_factor() const {
    return bal_fragment_fast_factor;
  }

private:
  // 一轮匹配的临时账本，所有额度都按负载计，尚未对应迁移结果。
  typedef struct {
    // 目的 rank 到本机计划迁出量，交给选目录阶段消费。
    std::map<mds_rank_t, double> targets;
    // 各接收方已分配的额度，用于扣减剩余容量。
    std::map<mds_rank_t, double> imported;
    // 各发送方已分配的额度，防止来源优先和后续补配重复使用同一份超载量。
    std::map<mds_rank_t, double> exported;
  } balance_state_t;

  static const unsigned int AUTH_TREES_THRESHOLD = 5;

  //set up the rebalancing targets for export and do one if the
  //MDSMap is up to date
  // 内置策略只在本机可参与的 rank 中计算均值，按心跳轮次切换匹配顺序。
  void prep_rebalance(int beat);
  // 脚本读取、执行或结果检查失败时返回非零值供心跳路径回退。
  int mantle_prep_rebalance();

  // 汇总根分片负载和进程计数器，生成本机心跳样本。
  mds_load_t get_load();
  // 从元数据池读取策略对象，成功路径缓存源码和对象名。
  int localize_balancer();
  // 零号开启新轮次，其他节点沿用收到的轮次广播自身负载。
  void send_heartbeat();
  // 按发送方更新样本，收齐后尝试运行策略。
  void handle_heartbeat(const cref_t<MHeartbeat> &m);
  // 递归挑选子目录分片，累计已选负载并跨目标记录已选对象。
  void find_exports(CDir *dir,
                    double amount,
                    std::vector<CDir*>* exports,
                    double& have,
                    std::set<CDir*>& already_exporting);

  // 按双方剩余额度配对，原地扣减两个余额并返回配对量。
  double try_match(balance_state_t &state,
                   mds_rank_t ex, double& maxex,
                   mds_rank_t im, double& maxim);

  // 距目标均值的缺口还要扣掉本轮已安排的迁入量。
  double get_maxim(balance_state_t &state, mds_rank_t im, double im_target_load) {
    return im_target_load - mds_meta_load[im] - state.imported[im];
  }
  // 超出目标均值的部分扣掉已安排的迁出量才可继续分配。
  double get_maxex(balance_state_t &state, mds_rank_t ex, double ex_target_load) {
    return mds_meta_load[ex] - ex_target_load - state.exported[ex];
  }

  /**
   * Try to rebalance.
   *
   * Check if the monitor has recorded the current export targets;
   * if it has then do the actual export. Otherwise send off our
   * export targets message again.
   */
  // 将额度映射到合规子树，直接交给 Migrator 排队并尝试启动。
  void try_rebalance(balance_state_t& state);
  // 判断编号是否属于本机所参与的任一子树掩码。
  bool test_rank_mask(mds_rank_t rank);

  // 控制访问路径是否可自动调整目录分片。
  bool bal_fragment_dirs;
  // 普通拆分与合并定时器的延迟秒数。
  int64_t bal_fragment_interval;
  // 零号发起心跳的间隔秒数，非正值关闭周期发起。
  int64_t bal_interval;
  // 次数耗尽后比较的运行秒数门槛，负值禁用这条额外触发条件。
  int64_t bal_max_until;
  // 负载口径依次为综合指标、请求与队列、进程 CPU 速率。
  int64_t bal_mode;
  // 控制周期内的固定放置和掩码纠偏。
  bool bal_export_pin;
  // 推进目录复制决策采样窗口的间隔秒数。
  double bal_sample_interval;
  // inode 读热度超过此值可触发拆分。
  double bal_split_rd;
  // inode 写热度单独比较，目录枚举不使用此阈值。
  double bal_split_wr;
  // 读热度达到此值时尝试把目录复制到各节点。
  double bal_replicate_threshold;
  // 非根目录的读热度低于此值时可撤销复制。
  double bal_unreplicate_threshold;
  // 与拆分大小相乘得到加速执行的目录项上限。
  double bal_fragment_fast_factor;
  // 每次拆分默认增加的哈希位数，分布式临时固定可要求更多位。
  int64_t bal_split_bits;
  // 普通拆分的目录项数量阈值。
  int64_t bal_split_size;
  // 合并要求计入快照后的条目数严格小于该值。
  int64_t bal_merge_size;
  // 每次周期发起尝试后递减，负数仍满足非零条件。
  int64_t num_bal_times;

  // 借用本机 rank 访问目录缓存、定时器及集群视图。
  MDSRank *mds;
  // 读取分发队列长度作为瞬时积压指标。
  Messenger *messenger;
  // 保存构造时传入的监视器客户端，均衡心跳由 rank 发往其他 MDS。
  MonClient *mon_client;
  // 零号推进的均衡轮次，与 MDSMap 的版本号分开维护。
  int beat_epoch = 0;

  // 缓存在本机的 Lua 源码，供每轮新建的解释器加载。
  std::string bal_code;
  // 用策略对象名判断是否重读，同名内容更新不会改变此键。
  std::string bal_version;

  // 上次周期尝试的时间，即使发送被推迟也会更新。
  time last_heartbeat = clock::zero();
  // 目录用此时间戳识别本窗口内的首次读采样。
  time last_sample = clock::zero();
  // 在策略准备阶段开始计时，各次递归共用搜索预算。
  time rebalance_time = clock::zero(); //ensure a consistent view of load for rebalance

  // 上次更新速率基线的时间，零值表示没有可比较的样本。
  time last_get_load = clock::zero();
  // 与采样时间配套的累计请求数。
  uint64_t last_num_requests = 0;
  // 进程累计 CPU 时钟滴答数，差值按经过秒数折算。
  uint64_t last_cpu_time = 0;
  // 路径遍历累计次数，增量用作命中率分母。
  uint64_t last_num_traverse = 0;
  // 遍历命中累计次数，增量用作命中率分子。
  uint64_t last_num_traverse_hit = 0;

  // Dirfrags which are marked to be passed on to MDCache::[split|merge]_dir
  // just as soon as a delayed context comes back and triggers it.
  // These sets just prevent us from spawning extra timer contexts for
  // dirfrags that already have one in flight.
  // 以分片标识分别登记拆分和合并，避免等待期间持有目录裸指针。
  std::set<dirfrag_t> split_pending, merge_pending;

  // per-epoch scatter/gathered info
  // 每个发送方只保留一份心跳，用不同编号的数量判断是否收齐。
  std::map<mds_rank_t, mds_load_t> mds_load;
  // 内置策略按本机换算系数折算后的各节点负载。
  std::map<mds_rank_t, double> mds_meta_load;
  // 外层是汇报节点，内层按目录 inode 的权威方累计导入热度。
  std::map<mds_rank_t, std::map<mds_rank_t, float> > mds_import_map;
  // 各节点上次低于过载门槛的轮次，零表示尚无记录。
  std::map<mds_rank_t, int> mds_last_epoch_under_map;

  // per-epoch state
  // 本机在内置策略所用尺度上的负载。
  double my_load = 0;
  // 内置策略算出的掩码内均值，脚本路径不会重算此字段。
  double target_load = 0;

  // rank mask
  // 汇总所有允许本机的权威子树掩码，具体迁出时仍须逐树判断。
  max_mds_bitset_t bal_rank_mask_bitset;
};
#endif
