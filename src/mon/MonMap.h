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

#ifndef CEPH_MONMAP_H
#define CEPH_MONMAP_H

#ifdef WITH_CRIMSON
#include <seastar/core/future.hh>
#endif

#include "common/config_fwd.h"
#include "common/ceph_releases.h"
#include "include/types.h" // for epoch_t
#include "include/uuid.h" // for uuid_d

#include "mon/mon_types.h" // for mon_feature_t

#include <iosfwd>
#include <map>
#include <set>
#include <string>
#include <vector>

class health_check_map_t;

#ifdef WITH_CRIMSON
namespace crimson::common {
  class ConfigProxy;
}
#endif

namespace ceph {
  class Formatter;
}

// 同一 Monitor 的多个协议端点共用一份成员信息，选举按成员计数。
struct mon_info_t {
  /**
   * monitor name
   *
   * i.e., 'foo' in 'mon.foo'
   */
  // 成员表用短名作键，改名时也要更新记录内的名字。
  std::string name;
  /**
   * monitor's public address(es)
   *
   * public facing address(es), used to communicate with all clients
   * and with other monitors.
   */
  // 客户端和其他 Monitor 都可从这组地址选择连接端点。
  entity_addrvec_t public_addrs;
  /**
   * the priority of the mon, the lower value the more preferred
   */
  // MonClient 在尚未尝试的成员中先选数值最小的一组。
  uint16_t priority{0};
  // 同优先级内按权重随机排序，全为零时均匀打乱，不改变票数。
  uint16_t weight{0};

  // 加入本图时记录墙钟时间，默认零值表示尚未记录。
  ceph::real_clock::time_point time_added = ceph::real_clock::zero();

  /**
   * The location of the monitor, in CRUSH hierarchy terms
   */
  // 以 CRUSH 层级类型为键保存位置名称，供拉伸集群区分故障域。
  std::map<std::string,std::string> crush_loc;

  // 单地址入口沿用默认权重，把旧端点包装成地址向量。
  // <REMOVE ME>
  mon_info_t(const std::string& n, const entity_addr_t& p_addr, uint16_t p)
    : name(n), public_addrs(p_addr), priority(p)
  {}
  // </REMOVE ME>

  // 从发现记录同时接收地址组、优先级和权重。
  mon_info_t(const std::string& n, const entity_addrvec_t& p_addrs,
             uint16_t p, uint16_t w)
    : name(n), public_addrs(p_addrs), priority(p), weight(w)
  {}
  // 只给出名字和端点时，两个选址参数均取零。
  mon_info_t(const std::string &n, const entity_addrvec_t& p_addrs)
    : name(n), public_addrs(p_addrs)
  { }

  // 为解码旧记录提供缺失字段的初始值。
  mon_info_t() = default;

  // 按接收方连接特性选择单地址或地址向量表示。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 从当前位置读取一条记录，未携带的扩展字段保留原值。
  void decode(ceph::buffer::list::const_iterator& p);
  void print(std::ostream& out) const;
  void dump(ceph::Formatter *f) const;
  static std::list<mon_info_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(mon_info_t)

// 一版成员图同时给出选举参与者、编号和策略，实际参选结果由选举器维护。
class MonMap {
 public:
  // 图版本随成员图提案推进，与选举轮次和共享 Paxos 日志版本分开计数。
  epoch_t epoch = 0;       // what epoch/version of the monmap
  // 客户端比较新旧认证版本决定是否触发轮换，最大值用作引导哨兵。
  epoch_t auth_epoch = 0;
  // 服务密钥使用的算法编号，随图传播给认证逻辑。
  int auth_service_cipher;
  // 允许使用的算法集合，编码时按编号排序。
  std::vector<int> auth_allowed_ciphers;
  // 单独保存首选算法，允许列表的顺序不表示偏好。
  int auth_preferred_cipher;
  // 选举器据此拒绝来自其他集群的选举消息。
  uuid_d fsid;
  // 创建下一版待提交图时刷新修改时间。
  utime_t last_changed;
  // 初始建图时记录创建时间，后续复制成员图时保留。
  utime_t created;

  // 短名到完整成员记录的主表，大小决定全图成员数。
  std::map<std::string, mon_info_t> mon_info;
  // 每个协议地址都反查到所属短名，改动端点后需重建。
  std::map<entity_addr_t, std::string> addr_mons;

  // 下标就是当前 rank，删除成员会使后续编号前移。
  std::vector<std::string> ranks;
  /* ranks which were removed when this map took effect.
     There should only be one at a time, but leave support
     for arbitrary numbers just to be safe. */
  // 保存本版删除前的编号，供连通性跟踪器调整旧记录，下一版提案先清空。
  std::set<unsigned> removed_ranks;

  /**
   * Persistent Features are all those features that once set on a
   * monmap cannot, and should not, be removed. These will define the
   * non-negotiable features that a given monitor must support to
   * properly operate in a given quorum.
   *
   * Should be reserved for features that we really want to make sure
   * are sticky, and are important enough to tolerate not being able
   * to downgrade a monitor.
   */
  // 一旦启用就应持续要求的能力也用于推断旧图的最低发行版。
  mon_feature_t persistent_features;
  /**
   * Optional Features are all those features that can be enabled or
   * disabled following a given criteria -- e.g., user-mandated via the
   * cli --, and act much like indicators of what the cluster currently
   * supports.
   *
   * They are by no means "optional" in the sense that monitors can
   * ignore them. Just that they are not persistent.
   */
  // 可开关的能力在启用期间同样约束入选资格。
  mon_feature_t optional_features;

  /**
   * Returns the set of features required by this monmap.
   *
   * The features required by this monmap is the union of all the
   * currently set persistent features and the currently set optional
   * features.
   *
   * @returns the set of features required by this monmap
   */
  // 取两类能力的并集，供 Monitor 检查对端是否满足当前要求。
  mon_feature_t get_required_features() const {
    return (persistent_features | optional_features);
  }

  // upgrade gate
  // 低于此发行版的提议者会被选举器拒绝。
  ceph_release_t min_mon_release{ceph_release_t::unknown};

  // 按协议和端口补齐候选地址，建库时避免把双协议主机拆成两个成员。
  void _add_ambiguous_addr(const std::string& name,
                           entity_addr_t addr,
                           int priority,
                           int weight,
                           bool for_mkfs);

  // 枚举数值随图编码，须与选举逻辑的策略编号一致。
  enum election_strategy {
			  // Keep in sync with ElectionLogic.h!
    // 经典策略按 rank 决定候选顺序。
    CLASSIC = 1, // the original rank-based one
    // 在按编号选主时排除禁任者。
    DISALLOW = 2, // disallow a set from being leader
    // 在禁任约束下比较候选者的连通性。
    CONNECTIVITY = 3 // includes DISALLOW, extends to prefer stronger connections
  };
  // 新图默认使用经典策略，应用新图时通知选举器检查变化。
  election_strategy strategy = CLASSIC;
  // 以名字保存禁任名单，编号变化后仍可查出对应成员。
  std::set<std::string> disallowed_leaders; // can't be leader under CONNECTIVITY/DISALLOW
  // 启用拉伸模式后需要检查各成员的故障域位置。
  bool stretch_mode_enabled = false;
  // 保存拉伸集群仲裁成员的名字，供计算禁任名单时使用。
  std::string tiebreaker_mon;
  // 记录拉伸模式中被标记失联的成员，恢复前限制其参选。
  std::set<std::string> stretch_marked_down_mons; // can't be leader or taken proposal in CONNECTIVITY 
                                                  // seriously until fully recovered
public:
  // 按旧协议的地址顺序覆盖整张编号表。
  void calc_legacy_ranks();
  // 从主表重建所有端点的反向索引。
  void calc_addr_mons();

  // 空图的认证算法先置为未指定，随后由引导或解码填充。
  MonMap();

  // 返回图内标识的可写引用，修改会影响后续编码。
  uuid_d& get_fsid() { return fsid; }

  // 返回配置中的成员总数，失联成员仍计入选举分母。
  unsigned size() const {
    return mon_info.size();
  }

  // 计算严格多数，供探测和成员变更预判使用，Paxos 提交另查当前 quorum 的接受集合。
  unsigned min_quorum_size(unsigned total_mons=0) const {
    // 零表示采用现有规模，非零可模拟增删后的成员数。
    if (total_mons == 0) {
      total_mons = size();
    }
    // 整除后加一，偶数规模时恰好一半仍不足。
    return total_mons / 2 + 1;
  }

  // 读取成员图版本，用于判断是否需要加载更新的图。
  epoch_t get_epoch() const { return epoch; }
  // 仅修改内存版本，持久化由调用方负责。
  void set_epoch(epoch_t e) { epoch = e; }

  /**
   * Obtain list of public facing addresses
   *
   * @param ls list to populate with the monitors' addresses
   */
  // 将所有成员的各协议端点追加到调用方列表。
  void list_addrs(std::list<entity_addr_t>& ls) const;

  // 按短名借用记录，名字缺失时由 at 抛出异常。
  mon_info_t const& get(std::string const& name) const {
    return mon_info.at(name);
  }

  /**
   * Add new monitor to the monmap
   *
   * @param m monitor info of the new monitor
   */
  // 接管新记录并返回表内引用，要求名字和各地址均未被占用。
  mon_info_t& add(mon_info_t&& m);

  /**
   * Add new monitor to the monmap
   *
   * @param name Monitor name (i.e., 'foo' in 'mon.foo')
   * @param addr Monitor's public address
   */
  // 允许调用方省略选址参数，沿用统一的入图检查。
  mon_info_t& add(const std::string &name, const entity_addrvec_t &addrv,
	   uint16_t priority=0, uint16_t weight=0) {
    // 交给移动重载登记加入时间并同步索引。
    return add(mon_info_t(name, addrv, priority, weight));
  }

  /**
   * Remove monitor from the monmap
   *
   * @param name Monitor name (i.e., 'foo' in 'mon.foo')
   */
  // 删除已知成员，同时记录其旧编号并移除禁任项。
  void remove(const std::string &name);

  /**
   * Rename monitor from @p oldname to @p newname
   *
   * @param oldname monitor's current name (i.e., 'foo' in 'mon.foo')
   * @param newname monitor's new name (i.e., 'bar' in 'mon.bar')
   */
  // 将已有成员迁到未被使用的新名字，地址保持不变。
  void rename(std::string oldname, std::string newname);

  // 将成员移到指定下标，名字缺失与编号越界分别返回不同错误。
  int set_rank(const std::string& name, int rank);

  // 只检查名字是否已登记，不判断连接是否存活。
  bool contains(const std::string& name) const;

  /**
   * Check if monmap contains a monitor with address @p a
   *
   * @note checks for all addresses a monitor may have, public or otherwise.
   *
   * @param a monitor address
   * @returns true if monmap contains a monitor with address @p;
   *          false otherwise.
   */
  // 精确匹配任一端点，非空输出指针只在命中时写入。
  bool contains(const entity_addr_t &a, std::string *name=nullptr) const;
  // 两个地址集合有交集即命中，可选取回首个匹配成员名。
  bool contains(const entity_addrvec_t &av, std::string *name=nullptr) const;

  // 按当前编号取名字，调用前须排除已失效的编号。
  std::string get_name(unsigned n) const {
    ceph_assert(n < ranks.size());
    return ranks[n];
  }
  // 单地址未登记时返回空串。
  std::string get_name(const entity_addr_t& a) const;
  // 按输入端点顺序返回首个匹配名，全部未命中时返回空串。
  std::string get_name(const entity_addrvec_t& av) const;

  // 查找名字在编号表中的位置，缺失返回负一。
  int get_rank(const std::string& n) const;
  // 先按单个端点确定成员，再查当前编号。
  int get_rank(const entity_addr_t& a) const;
  // 用首个已登记端点定位成员，找不到时返回负一。
  int get_rank(const entity_addrvec_t& av) const;
  // 以布尔值报告命中，失败时保留原输出字符串。
  bool get_addr_name(const entity_addr_t& a, std::string& name);

  // 按已有短名借用地址向量，删除该成员会使引用失效。
  const entity_addrvec_t& get_addrs(const std::string& n) const;
  // 按有效编号取得对应成员的全部连接端点。
  const entity_addrvec_t& get_addrs(unsigned m) const;
  // 整组替换端点并刷新反向索引，调用方负责避免地址冲突。
  void set_addrvec(const std::string& n, const entity_addrvec_t& a);
  // 读取已登记成员的客户端选址优先级。
  uint16_t get_priority(const std::string& n) const;
  // 读取同优先级候选者之间的选址权重。
  uint16_t get_weight(const std::string& n) const;
  // 修改选址权重不会调整选举编号。
  void set_weight(const std::string& n, uint16_t v);

  // 依据连接特性追加一份兼容的成员图，调用方决定传输或写入事务。
  void encode(ceph::buffer::list& blist, uint64_t con_features) const;
  // 从缓冲区起点解码，内嵌对象可直接使用迭代器重载。
  void decode(ceph::buffer::list& blist) {
    auto p = std::cbegin(blist);
    decode(p);
  }
  // 消费一份成员图并恢复地址反查关系。
  void decode(ceph::buffer::list::const_iterator& p);

  // 为新集群生成随机标识，会覆盖当前值。
  void generate_fsid() {
    fsid.generate_random();
  }

  // read from/write to a file
  // 以本地支持的完整格式写文件，返回底层写入结果。
  int write(const char *fn);
  // 读文件失败返回负错误码，格式错误可由解码器抛出。
  int read(const char *fn);

  // 引导时优先采用显式覆盖地址，建库和临时寻址使用不同的认证初值。
  /**
   * build an initial bootstrap monmap from conf
   *
   * Build an initial bootstrap monmap from the config.  This will
   * try, in this order:
   *
   *   1 monmap   -- an explicitly provided monmap
   *   2 mon_host -- list of monitors
   *   3 config [mon.*] sections, and 'mon addr' fields in those sections
   *
   * @param cct context (and associated config)
   * @param errout std::ostream to send error messages too
   */
#ifdef WITH_CRIMSON
  seastar::future<> build_initial(const crimson::common::ConfigProxy& conf, bool for_mkfs);
#else
  int build_initial(CephContext *cct, bool for_mkfs, std::ostream& errout);
#endif
  /**
   * filter monmap given a set of initial members.
   *
   * Remove mons that aren't in the initial_members list.  Add missing
   * mons and give them dummy IPs (blank IPv4, with a non-zero
   * nonce). If the name matches my_name, then my_addr will be used in
   * place of a dummy addr.
   *
   * @param initial_members list of initial member names
   * @param my_name name of self, can be blank
   * @param my_addr my addr
   * @param removed optional pointer to set to insert removed mon addrs to
   */
  // 按初始名单裁剪并补齐成员，可选收集被移除的整组地址。
  void set_initial_members(CephContext *cct,
			   std::list<std::string>& initial_members,
			   std::string my_name,
			   const entity_addrvec_t& my_addrs,
			   std::set<entity_addrvec_t> *removed);

  void print(std::ostream& out) const;
  void print_summary(std::ostream& out) const;
  void dump(ceph::Formatter *f) const;
  void dump_summary(ceph::Formatter *f) const;

  void check_health(health_check_map_t *checks) const;

  static std::list<MonMap> generate_test_instances();
protected:
  /**
   * build a monmap from a list of entity_addrvec_t's
   *
   * Give mons dummy names.
   *
   * @param addrs  list of entity_addrvec_t's
   * @param prefix prefix to prepend to generated mon names
   */
  // 为每组地址分配前缀加字母的临时名，单地址再推断协议。
  void init_with_addrs(const std::vector<entity_addrvec_t>& addrs,
                       bool for_mkfs,
                       std::string_view prefix);
  /**
   * build a monmap from a list of ips
   *
   * Give mons dummy names.
   *
   * @param hosts  list of ips, space or comma separated
   * @param prefix prefix to prepend to generated mon names
   * @return 0 for success, -errno on error
   */
  // 数字地址解析失败返回参数错误，空结果另报未找到。
  int init_with_ips(const std::string& ips,
		    bool for_mkfs,
		    std::string_view prefix);
  /**
   * build a monmap from a list of hostnames
   *
   * Give mons dummy names.
   *
   * @param hosts  list of ips, space or comma separated
   * @param prefix prefix to prepend to generated mon names
   * @return 0 for success, -errno on error
   */
  // 先解析主机名，再按旧地址规则为引导成员编号。
  int init_with_hosts(const std::string& hostlist,
		      bool for_mkfs,
		      std::string_view prefix);
  // 扫描具名配置段，个别记录无效时继续查找其他成员。
  int init_with_config_file(const ConfigProxy& conf, std::ostream& errout);
  // 两种实现均可读取指定图或查询服务记录，异步实现通过返回的 future 传递完成状态。
#if WITH_CRIMSON
  seastar::future<> read_monmap(const std::string& monmap);
  /// try to build monmap with different settings, like
  /// mon_host, mon* sections, and mon_dns_srv_name
  seastar::future<> build_monmap(const crimson::common::ConfigProxy& conf, bool for_mkfs);
  /// initialize monmap by resolving given service name
  seastar::future<> init_with_dns_srv(bool for_mkfs, const std::string& name);
  /// initialize monmap with `mon_host` or `mon_host_override`
  bool maybe_init_with_mon_host(const std::string& mon_host, bool for_mkfs);
#else
  /// read from encoded monmap file
  int init_with_monmap(const std::string& monmap, std::ostream& errout);
  int init_with_dns_srv(CephContext* cct, std::string srv_name, bool for_mkfs,
			std::ostream& errout);
#endif
};
WRITE_CLASS_ENCODER_FEATURES(MonMap)

inline std::ostream& operator<<(std::ostream &out, const MonMap &m) {
  m.print_summary(out);
  return out;
}

#endif
