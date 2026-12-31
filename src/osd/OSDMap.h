// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#ifndef CEPH_OSDMAP_H
#define CEPH_OSDMAP_H

/*
 * describe properties of the OSD cluster.
 *   disks, disk groups, total # osds,
 *
 */
#include <vector>
#include <list>
#include <set>
#include <map>
#include <memory>
#include <random>

#include "include/btree_map.h"
#include "include/common_fwd.h"
#include "common/Formatter.h"
#include "include/fs_types.h" // for struct file_layout_t
#include "include/types.h"
#include "common/ceph_releases.h"
#include "osd_types.h"

#ifdef WITH_CRIMSON
#include <boost/smart_ptr/local_shared_ptr.hpp>
#endif

// forward declaration
class CrushWrapper;
class health_check_map_t;

/*
 * we track up to two intervals during which the osd was alive and
 * healthy.  the most recent is [up_from,up_thru), where up_thru is
 * the last epoch the osd is known to have _started_.  i.e., a lower
 * bound on the actual osd death.  down_at (if it is > up_from) is an
 * upper bound on the actual osd death.
 *
 * the second is the last_clean interval [begin,end).  in that case,
 * the last interval is the last epoch known to have been either
 * _finished_, or during which the osd cleanly shut down.  when
 * possible, we push this forward to the epoch the osd was eventually
 * marked down.
 *
 * the lost_at is used to allow build_prior to proceed without waiting
 * for an osd to recover.  In certain cases, progress may be blocked 
 * because an osd is down that may contain updates (i.e., a pg may have
 * gone rw during an interval).  If the osd can't be brought online, we
 * can force things to proceed knowing that we _might_ be losing some
 * acked writes.  If the osd comes back to life later, that's fine to,
 * but those writes will still be lost (the divergent objects will be
 * thrown out).
 */
// Peering 用各段地图版本判断旧副本是否可能保存了尚未找回的写入。
struct osd_info_t {
  // 最近一次干净停机所覆盖区间的起点。
  epoch_t last_clean_begin;  // last interval that ended with a clean osd shutdown
  // 清洁区间的右端不计入区间，不能据此推断此后的写入已保存。
  epoch_t last_clean_end;
  // 最近一次被标记为 up 的版本，用来区分同一编号的不同上线周期。
  epoch_t up_from;   // epoch osd marked up
  // 已知该实例至少开始过这一版，不能推断它完成了这一版。
  epoch_t up_thru;   // lower bound on actual osd death (if > up_from)
  // 标记 down 的版本晚于本次上线时，才可作为本次失联的上界。
  epoch_t down_at;   // upper bound on actual osd death (if > up_from)
  // 宣告数据丢失后可放弃等待旧副本，代价是可能失去已确认的写入。
  epoch_t lost_at;   // last epoch we decided data was "lost"
  
  // 新槽位和移除后重置的槽位均从无历史记录开始。
  osd_info_t() : last_clean_begin(0), last_clean_end(0),
		 up_from(0), up_thru(0), down_at(0), lost_at(0) {}

  void dump(ceph::Formatter *f) const;
  // 将各个版本边界随 OSD 历史一起编码。
  void encode(ceph::buffer::list& bl) const;
  // 从当前位置恢复区间，以便在新地图上追溯旧实例。
  void decode(ceph::buffer::list::const_iterator& bl);
  static std::list<osd_info_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(osd_info_t)

std::ostream& operator<<(std::ostream& out, const osd_info_t& info);

// 扩展记录把故障时间、恢复统计和协商能力与版本区间分开保存。
struct osd_xinfo_t {
  // 标记下线时取地图修改时间，供监视器估算离线时长。
  utime_t down_stamp;      ///< timestamp when we were last marked down
  // 监视器按历史迟滞概率调整宽限期，线上格式以无符号整数量化概率。
  float laggy_probability; ///< encoded as __u32: 0 = definitely not laggy, 0xffffffff definitely laggy
  // 迟滞后恢复的平均间隔以秒计，与概率共同影响故障判定。
  __u32 laggy_interval;    ///< average interval between being marked laggy and recovering
  // 上线实例报告的能力位参与在线 OSD 的能力交集。
  uint64_t features;       ///< features supported by this osd we should know about
  // 自动移出前的定点权重供重新加入时恢复，零表示没有可恢复值。
  __u32 old_weight;        ///< weight prior to being auto marked out
  // 记录上次核查已清除快照的时间，与快照编号分开保存。
  utime_t last_purged_snaps_scrub; ///< last scrub of purged_snaps
  // 只有确认死亡的版本晚于最近上线版本，才可据此判定当前实例已死。
  epoch_t dead_epoch = 0;  ///< last epoch we were confirmed dead (not just down)

  // 初始没有迟滞样本、已知能力或待恢复的旧权重。
  osd_xinfo_t() : laggy_probability(0), laggy_interval(0),
                  features(0), old_weight(0) {}

  void dump(ceph::Formatter *f) const;
  // 对端支持 Octopus 时才写入快照核查时间和死亡确认版本。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 旧格式缺少死亡确认时将 dead_epoch 置零，避免沿用旧实例的死亡判断。
  void decode(ceph::buffer::list::const_iterator& bl);
  static std::list<osd_xinfo_t> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(osd_xinfo_t)

std::ostream& operator<<(std::ostream& out, const osd_xinfo_t& xi);


// PGTempMap 按实际 PG 保存临时 acting 顺序，当前分支用 data 持有编码字节，map 只索引各条记录的起点。
// set 追加记录并改指针，erase 只删索引，批量修改后 rebuild 仅编码有效项再解码，重建连续存储和指针。
// get 直接解引用索引，调用前须确认键存在，允许缺失的路径用 find 与 end 比较。
// iterator 的 init_current 在非末尾位置读取小端长度，再依次复制该数量的 OSD 编号到 current。
// 解引用借用迭代器自己的缓存，前移会刷新缓存，后置递增返回含旧缓存的副本，比较只看索引位置。
// 比较时先核对索引条数再比较底层字节，重建前即使有效成员相同也可能残留不同的旧记录。
// begin 和 find 构造时即装入首条或命中项，查找失败与 end 同位，末尾不能解引用。
// size 和 count 只看有效索引，clear 同时释放索引和底层缓冲区。
struct PGTempMap {
#if 1
  ceph::buffer::list data;
  typedef btree::btree_map<pg_t,ceph_le32*> map_t;
  map_t map;

  PGTempMap();
  ~PGTempMap();

  void encode(ceph::buffer::list& bl) const;
  void decode(ceph::buffer::list::const_iterator& p);
  void rebuild() {
    ceph::buffer::list bl;
    encode(bl);
    auto p = std::cbegin(bl);
    decode(p);
  }
  friend bool operator==(const PGTempMap& l, const PGTempMap& r) {
    return
      l.map.size() == r.map.size() &&
      l.data.contents_equal(r.data);
  }

  class iterator {
    map_t::const_iterator it;
    map_t::const_iterator end;
    std::pair<pg_t,std::vector<int32_t>> current;
    void init_current() {
      if (it != end) {
	current.first = it->first;
	ceph_assert(it->second);
	current.second.resize(*it->second);
	ceph_le32 *p = it->second + 1;
	for (uint32_t n = 0; n < *it->second; ++n, ++p) {
	  current.second[n] = *p;
	}
      }
    }
  public:
    iterator(map_t::const_iterator p,
	     map_t::const_iterator e)
      : it(p), end(e) {
      init_current();
    }

    const std::pair<pg_t,std::vector<int32_t>>& operator*() const {
      return current;
    }
    const std::pair<pg_t,std::vector<int32_t>>* operator->() const {
      return &current;
    }
    friend bool operator==(const iterator& l, const iterator& r) {
      return l.it == r.it;
    }
    friend bool operator!=(const iterator& l, const iterator& r) {
      return l.it != r.it;
    }
    iterator& operator++() {
      ++it;
      if (it != end)
	init_current();
      return *this;
    }
    iterator operator++(int) {
      iterator r = *this;
      ++it;
      if (it != end)
	init_current();
      return r;
    }
  };
  iterator begin() const {
    return iterator(map.begin(), map.end());
  }
  iterator end() const {
    return iterator(map.end(), map.end());
  }
  iterator find(pg_t pgid) const {
    return iterator(map.find(pgid), map.end());
  }
  size_t size() const {
    return map.size();
  }
  size_t count(pg_t pgid) const {
    return map.count(pgid);
  }
  void erase(pg_t pgid) {
    map.erase(pgid);
  }
  void clear() {
    map.clear();
    data.clear();
  }
  void set(pg_t pgid, const mempool::osdmap::vector<int32_t>& v);
  mempool::osdmap::vector<int32_t> get(pg_t pgid);
#else
  // trivial implementation
  mempool::osdmap::map<pg_t,mempool::osdmap::vector<int32_t> > pg_temp;

  void encode(ceph::buffer::list& bl) const {
    encode(pg_temp, bl);
  }
  void decode(ceph::buffer::list::const_iterator& p) {
    decode(pg_temp, p);
  }
  friend bool operator==(const PGTempMap& l, const PGTempMap& r) {
    return
      l.pg_temp.size() == r.pg_temp.size() &&
      l.pg_temp == r.pg_temp;
  }

  class iterator {
    mempool::osdmap::map<pg_t,mempool::osdmap::vector<int32_t> >::const_iterator it;
  public:
    iterator(mempool::osdmap::map<pg_t,
	     mempool::osdmap::vector<int32_t> >::const_iterator p)
      : it(p) {}

    std::pair<pg_t,const mempool::osdmap::vector<int32_t>&> operator*() const {
      return *it;
    }
    const std::pair<const pg_t,mempool::osdmap::vector<int32_t>>* operator->() const {
      return &*it;
    }
    friend bool operator==(const iterator& l, const iterator& r) {
      return l.it == r.it;
    }
    friend bool operator!=(const iterator& l, const iterator& r) {
      return l.it != r.it;
    }
    iterator& operator++() {
      ++it;
      return *this;
    }
    iterator operator++(int) {
      iterator r = *this;
      ++it;
      return r;
    }
  };
  iterator begin() const {
    return iterator(pg_temp.cbegin());
  }
  iterator end() const {
    return iterator(pg_temp.cend());
  }
  iterator find(pg_t pgid) const {
    return iterator(pg_temp.find(pgid));
  }
  size_t size() const {
    return pg_temp.size();
  }
  size_t count(pg_t pgid) const {
    return pg_temp.count(pgid);
  }
  void erase(pg_t pgid) {
    pg_temp.erase(pgid);
  }
  void clear() {
    pg_temp.clear();
  }
  void set(pg_t pgid, const mempool::osdmap::vector<int32_t>& v) {
    pg_temp[pgid] = v;
  }
  const mempool::osdmap::vector<int32_t>& get(pg_t pgid) {
    return pg_temp.at(pgid);
  }
#endif
  void dump(ceph::Formatter *f) const {
    for (const auto &pg : *this) {
      f->open_object_section("osds");
      f->dump_stream("pgid") << pg.first;
      f->open_array_section("osds");
      for (const auto osd : pg.second)
	f->dump_int("osd", osd);
      f->close_section();
      f->close_section();
    }
  }
  static std::list<PGTempMap> generate_test_instances() {
    std::list<PGTempMap> o;
    o.emplace_back();
    o.emplace_back();
    o.back().set(pg_t(1, 2), { 3, 4 });
    o.back().set(pg_t(2, 3), { 4, 5 });
    return o;
  }
};
WRITE_CLASS_ENCODER(PGTempMap)

/** OSDMap
 */
// 同一份地图把池参数、CRUSH 拓扑、设备状态和逐 PG 覆盖绑定在同一版本上。
class OSDMap {
public:
  MEMPOOL_CLASS_HELPERS();

  // 增量描述从前一版到目标版的变更，应用方必须按版本顺序衔接。
  class Incremental {
  public:
    MEMPOOL_CLASS_HELPERS();

    /// feature bits we were encoded with.  the subsequent OSDMap
    /// encoding should match.
    // 重编码结果全图时沿用这些能力位，才能与发送方的全图校验值比较。
    uint64_t encode_features;
    // 首版建立集群身份，后续增量必须匹配已有标识。
    uuid_d fsid;
    // 目标版本必须恰好比基图大一，不能用它跨过缺失的地图。
    epoch_t epoch;   // new epoch; we are a diff from epoch-1 to epoch
    // 该版修改时间也用作本轮标记下线的时间。
    utime_t modified;
    // 更新池编号的历史高水位，默认负一表示沿用。
    int64_t new_pool_max; //incremented by the OSDMonitor on each pool create
    // 非负值整体替换集群标志，区别于逐 OSD 的异或掩码。
    int32_t new_flags;
    // 变更最低 OSD 版本时还会联动旧版兼容标志。
    ceph_release_t new_require_osd_release{0xff};
    // 跨站点模式预期覆盖的站点数。
    uint32_t new_stretch_bucket_count{0};
    // 降级时记录仍在线的站点数，零表示未降级。
    uint32_t new_degraded_stretch_mode{0};
    // 恢复阶段置一，退出恢复后清零。
    uint32_t new_recovering_stretch_mode{0};
    // 指定划分站点所用的 CRUSH 桶类型。
    int32_t new_stretch_mode_bucket{0};
    // 记录这组变更生效后是否启用跨站点模式。
    bool stretch_mode_enabled{false};
    // 只有此位为真才整组覆盖站点参数，避免默认零值冲掉旧配置。
    bool change_stretch_mode{false};

    // 用三态区分沿用、允许和撤销 Crimson，避免把未携带变更解释为撤销。
    enum class mutate_allow_crimson_t : uint8_t {
      // 普通增量保持原许可。
      NONE = 0,
      // 应用后允许 Crimson。
      SET = 1,
      // Monitor won't allow CLEAR to be set currently, but we may allow it later
      // 解码端支持撤销，当前监视器不发起该操作。
      CLEAR = 2
    } mutate_allow_crimson = mutate_allow_crimson_t::NONE;

    // full (rare)
    // 携带全图时直接解码并返回，后面的逐项变更不再叠加。
    ceph::buffer::list fullmap;  // in lieu of below.
    // 这里单独携带替换用的 CRUSH 图，在设备状态更新后解码。
    ceph::buffer::list crush;

    // incremental
    // 非负值指定各 OSD 数组的新长度，编号上界不包含该值。
    int32_t new_max_osd;
    // 按池编号提交完整池参数，应用时把 last_change 标为目标版本。
    mempool::osdmap::map<int64_t,pg_pool_t> new_pools;
    // 改名时同时维护按名称反查池编号的索引。
    mempool::osdmap::map<int64_t,std::string> new_pool_names;
    // 删除这些池及其名称关联。
    mempool::osdmap::set<int64_t> old_pools;
    // 以配置名提交纠删码插件参数表。
    mempool::osdmap::map<std::string,std::map<std::string,std::string> > new_erasure_code_profiles;
    // 先删除旧配置，再安装本轮新增的同名配置。
    mempool::osdmap::vector<std::string> old_erasure_code_profiles;
    // 客户端地址更新同时标记实例存在且上线，清除停机位并记录 up_from。
    mempool::osdmap::map<int32_t,entity_addrvec_t> new_up_client;
    // 集群内部通信地址单独替换，不单独触发上线。
    mempool::osdmap::map<int32_t,entity_addrvec_t> new_up_cluster;
    // 掩码翻转旧状态位，零值按兼容规则翻转 UP，移除已有实例还会清空身份和历史。
    mempool::osdmap::map<int32_t,uint32_t> new_state;             // XORed onto previous state.
    // 按设备替换定点权重，非零时清除自动移出和新建标志。
    mempool::osdmap::map<int32_t,uint32_t> new_weight;
    // 空向量撤销临时成员覆盖，非空向量保留分片顺序信息。
    mempool::osdmap::map<pg_t,mempool::osdmap::vector<int32_t> > new_pg_temp;     // [] to remove
    // 以负一单独撤销临时主 OSD，无需同时改动成员向量。
    mempool::osdmap::map<pg_t, int32_t> new_primary_temp;            // [-1] to remove
    // 调整主 OSD 选择偏好，不改变设备的放置权重。
    mempool::osdmap::map<int32_t,uint32_t> new_primary_affinity;
    // 推进各实例已知开始过的地图版本。
    mempool::osdmap::map<int32_t,epoch_t> new_up_thru;
    // 成对提交最近干净区间的起止版本。
    mempool::osdmap::map<int32_t,std::pair<epoch_t,epoch_t> > new_last_clean_interval;
    // 逐实例登记允许放弃旧数据的版本。
    mempool::osdmap::map<int32_t,epoch_t> new_lost;
    // 将 OSD 编号绑定到本轮实例标识。
    mempool::osdmap::map<int32_t,uuid_d> new_uuid;
    // 整条替换扩展记录，提交方需保留仍适用的历史字段。
    mempool::osdmap::map<int32_t,osd_xinfo_t> new_xinfo;

    // 新增单地址封禁项，值为到期时间。
    mempool::osdmap::map<entity_addr_t,utime_t> new_blocklist;
    // 按地址撤销已有封禁。
    mempool::osdmap::vector<entity_addr_t> old_blocklist;
    // 网段封禁在应用时同步生成前缀匹配数据。
    mempool::osdmap::map<entity_addr_t,utime_t> new_range_blocklist;
    // 移除网段时一并删除预计算的掩码。
    mempool::osdmap::vector<entity_addr_t> old_range_blocklist;
    // 上线时按同一 OSD 编号读取后端心跳地址。
    mempool::osdmap::map<int32_t, entity_addrvec_t> new_hb_back_up;
    // 前端心跳地址也须与本轮上线记录配套提供。
    mempool::osdmap::map<int32_t, entity_addrvec_t> new_hb_front_up;

    // 在 CRUSH 结果上指定整组目标，随后仍可应用逐项替换。
    mempool::osdmap::map<pg_t,mempool::osdmap::vector<int32_t>> new_pg_upmap;
    // 每对编号表示源和目标，目标已在组内时跳过，不能用两对替换直接互换。
    mempool::osdmap::map<pg_t,mempool::osdmap::vector<std::pair<int32_t,int32_t>>> new_pg_upmap_items;
    // 将符合条件的已有成员换到首位，后续在线过滤和主亲和性仍可能改变选择。
    mempool::osdmap::map<pg_t, int32_t> new_pg_upmap_primary;
    // 三组删除键分别在对应新增项之后生效，同键同时出现时最终删除。
    mempool::osdmap::set<pg_t> old_pg_upmap, old_pg_upmap_items, old_pg_upmap_primary;
    // 按池把新删除的快照区间并入待清理队列。
    mempool::osdmap::map<int64_t, snap_interval_set_t> new_removed_snaps;
    // 已清理区间从队列扣除，空队列随之移除。
    mempool::osdmap::map<int64_t, snap_interval_set_t> new_purged_snaps;

    // 按 CRUSH 节点替换限制位，零值移除记录。
    mempool::osdmap::map<int32_t,uint32_t> new_crush_node_flags;
    // 按设备类别设置限制，换图后还会清理消失的类别。
    mempool::osdmap::map<int32_t,uint32_t> new_device_class_flags;

    // 快照名只在目标版本有效，空名清除旧标记。
    std::string cluster_snapshot;

    // 非负值更新接近满的比例，负值保留原阈值。
    float new_nearfull_ratio = -1;
    // 达到此使用率时限制回填，负值跳过更新。
    float new_backfillfull_ratio = -1;
    // 更新满阈值时传使用率比例，负值沿用原值。
    float new_full_ratio = -1;

    // 单独声明需要兼容的最低客户端版本。
    ceph_release_t new_require_min_compat_client{0xff};

    // 两个非零时间分别更新最近在线状态和放置资格变化的时间。
    utime_t new_last_up_change, new_last_in_change;

    // 只有携带校验信息的格式才可核对目标全图。
    mutable bool have_crc;      ///< crc values are defined
    // 接收端应用增量并重新编码后，用此值核对结果。
    uint32_t full_crc;  ///< crc of the resulting OSDMap
    // 增量自身的校验值在编码过程中生成。
    mutable uint32_t inc_crc;   ///< crc of this incremental

    // 相对旧权重统计移出数减去重新加入数。
    int get_net_marked_out(const OSDMap *previous) const;
    // 只统计掩码含 UP 的变化，按旧在线状态判断增减方向。
    int get_net_marked_down(const OSDMap *previous) const;
    // 只在本批新身份中反查编号，找不到返回负一。
    int identify_osd(uuid_d u) const;

    // 为旧客户端写出精简的增量格式。
    void encode_client_old(ceph::buffer::list& bl) const;
    // 按对端特性生成传统增量格式。
    void encode_classic(ceph::buffer::list& bl, uint64_t features) const;
    // 根据能力位选择编码路径，记录重建全图所需的编码信息。
    void encode(ceph::buffer::list& bl, uint64_t features=CEPH_FEATURES_ALL) const;
    // 兼容读取尚未使用分段编码的增量。
    void decode_classic(ceph::buffer::list::const_iterator &p);
    // 从当前位置解出一个增量，校验失败时不能作为有效变更应用。
    void decode(ceph::buffer::list::const_iterator &bl);
    void dump(ceph::Formatter *f) const;
    static std::list<Incremental> generate_test_instances();

    // 以目标版本创建待填充的变更集，未指定时版本为零。
    explicit Incremental(epoch_t e=0);
    // 从缓冲区起点直接构造已解码的变更集。
    explicit Incremental(ceph::buffer::list &bl);
    // 消费迭代器当前位置的一份增量，保留后续数据供调用方读取。
    explicit Incremental(ceph::buffer::list::const_iterator &p);

    // 销毁变更集时由成员释放缓冲区和待应用记录。
    ~Incremental();

    // 同一轮对池的多处修改共用一份待提交副本。
    pg_pool_t *get_new_pool(int64_t pool, const pg_pool_t *orig) {
      // 仅首次修改时需要有效的原池指针，重复复制会覆盖本轮先前的修改。
      if (new_pools.count(pool) == 0)
	new_pools[pool] = *orig;
      // 返回增量内的可写记录，基图保持原状。
      return &new_pools[pool];
    }
    // 这里只查待新增配置，不代表基图中也存在该名称。
    bool has_erasure_code_profile(const std::string &name) const {
      auto i = new_erasure_code_profiles.find(name);
      return i != new_erasure_code_profiles.end();
    }
    // 同名配置在本轮以后一次写入的整张参数表为准。
    void set_erasure_code_profile(const std::string &name,
				  const std::map<std::string,std::string>& profile) {
      new_erasure_code_profiles[name] = profile;
    }
    // 返回待新增配置的副本，修改结果不会改变增量。
    mempool::osdmap::map<std::string,std::map<std::string,std::string>> get_erasure_code_profiles() const {
      return new_erasure_code_profiles;
    }

    /// propagate update pools' (snap and other) metadata to any of their tiers
    // 从相邻基图补齐分层池并传播快照等属性，池缺失或层级关系不符时返回 -EIO。
    int propagate_base_properties_to_tiers(CephContext *cct, const OSDMap &base);

    /// every pool of next, so a client decodes them all again in the format
    /// next's encoding features promise; optimized EC pools, whose shards a
    /// client computes from that format, also make it resend their ops
    // 池编码格式切换时重发所有池，让依赖分片布局的优化纠删码请求重新定位。
    void resend_pools(const OSDMap& next);

    /// filter out osds with any pending state changing
    // 收集本轮有状态掩码的设备，不包括只更新权重的设备。
    size_t get_pending_state_osds(std::vector<int> *osds) {
      // 调用方提供有效容器，先清除上一次查询的结果。
      ceph_assert(osds);
      osds->clear();

      // 每个设备只输出一次编号，不按变化位数重复计数。
      for (auto &p : new_state) {
        osds->push_back(p.first);
      }

      // 返回本次收集的设备数。
      return osds->size();
    }

    // 检查待翻转掩码是否命中任一指定状态位，不能据此判断应用后的状态。
    bool pending_osd_has_state(int osd, unsigned state) {
      return new_state.count(osd) && (new_state[osd] & state) != 0;
    }

    // 将状态变化记入待提交掩码，返回值表示本次是否有新增。
    bool pending_osd_state_set(int osd, unsigned state) {
      // 已命中任一请求位就返回，组合掩码也不会继续补其余位。
      if (pending_osd_has_state(osd, state))
        return false;
      // 保留同一设备已登记的其他变化。
      new_state[osd] |= state;
      return true;
    }

    // cancel the specified pending osd state if there is any
    // return ture on success, false otherwise.
    // 取消尚未应用的状态变化，已发布地图不受影响。
    bool pending_osd_state_clear(int osd, unsigned state) {
      // 没有交集时无需创建条目，返回未取消。
      if (!pending_osd_has_state(osd, state)) {
        // never has been set or already has been cancelled.
        return false;
      }

      // 只清除本次指定的位。
      new_state[osd] &= ~state;
      // 最后一位取消后必须删键，否则应用时零掩码会被当作翻转 UP。
      if (!new_state[osd]) {
        // all flags cleared
        new_state.erase(osd);
      }
      return true;
    }

    // 只检查本批新增的删除区间，历史待清理项在全图中查询。
    bool in_new_removed_snaps(int64_t pool, snapid_t snap) const {
      auto p = new_removed_snaps.find(pool);
      // 本轮没有这个池的删除记录时直接判为未命中。
      if (p == new_removed_snaps.end()) {
	return false;
      }
      // 按快照编号判断是否落入任一待删除区间。
      return p->second.contains(snap);
    }

    // 登记允许 Crimson 的意图，应用增量后才改变地图许可。
    void set_allow_crimson() { mutate_allow_crimson = mutate_allow_crimson_t::SET; }
  };
  
private:
  // 标识所属集群，防止把另一集群的设备变更并入本图。
  uuid_d fsid;
  // 整张路由视图的版本，客户端按它判断 PG 映射缓存能否复用。
  epoch_t epoch;        // what epoch of the osd cluster descriptor is this
  // 分别保留建图时间和本版修改时间。
  utime_t created, modified; // epoch start time
  // 即使删除最高编号的池，也要区分历史编号上界与现存池数。
  int32_t pool_max;     // the largest pool num, ever

  // 集群级行为开关与各 OSD 的状态位分开维护。
  uint32_t flags;

  // 仅统计已设置存在位的槽位，解码后重新计算。
  int num_osd;         // not saved; see calc_num_osds
  // 在存在的设备中统计在线数，不要求有放置权重。
  int num_up_osd;      // not saved; see calc_num_osds
  // 在存在的设备中统计非零权重数，允许包含离线设备。
  int num_in_osd;      // not saved; see calc_num_osds

  // 并行数组的长度，编号空间内允许存在空洞。
  int32_t max_osd;
  // 以 OSD 编号为下标组合存在、在线、容量及局部限制等标志。
  std::vector<uint32_t> osd_state;

  // 节点限制可沿 CRUSH 祖先路径作用到下属设备。
  mempool::osdmap::map<int32_t,uint32_t> crush_node_flags; // crush node -> CEPH_OSD_* flags
  // 设备类别限制可跨不同桶作用于同类设备。
  mempool::osdmap::map<int32_t,uint32_t> device_class_flags; // device class -> CEPH_OSD_* flags

  // 分别跟踪最近一次上下线和移入移出的时间。
  utime_t last_up_change, last_in_change;

  // These features affect OSDMap[::Incremental] encoding, or the
  // encoding of some type embedded therein (CrushWrapper, something
  // from osd_types, etc.).
  // 只有会改变地图或内嵌结构编码的特性才参与格式选择。
  static constexpr uint64_t SIGNIFICANT_FEATURES =
    CEPH_FEATUREMASK_PGID64 |
    CEPH_FEATUREMASK_PGPOOL3 |
    CEPH_FEATUREMASK_OSDENC |
    CEPH_FEATUREMASK_OSDMAP_ENC |
    CEPH_FEATUREMASK_OSD_POOLRESEND |
    CEPH_FEATUREMASK_NEW_OSDOP_ENCODING |
    CEPH_FEATUREMASK_MSG_ADDR2 |
    CEPH_FEATUREMASK_CRUSH_TUNABLES5 |
    CEPH_FEATUREMASK_CRUSH_CHOOSE_ARGS |
    CEPH_FEATUREMASK_SERVER_LUMINOUS |
    CEPH_FEATUREMASK_SERVER_MIMIC |
    CEPH_FEATUREMASK_SERVER_NAUTILUS |
    CEPH_FEATUREMASK_SERVER_OCTOPUS |
    CEPH_FEATUREMASK_SERVER_REEF |
    CEPH_FEATUREMASK_SERVER_TENTACLE |
    CEPH_FEATUREMASK_SERVER_UMBRELLA |
    CEPH_FEATUREMASK_SERVER_VAMPIRE |
    CEPH_FEATUREMASK_OSD_STRETCH_ZONES;

  // 将四种通信通道按同一编号空间组织，复制外层数组时仍可共享单个地址向量。
  struct addrs_s {
    // 客户端向目标 OSD 建立连接所用的公开地址。
    mempool::osdmap::vector<std::shared_ptr<entity_addrvec_t> > client_addrs;
    // OSD 之间传输集群内部消息所用的地址。
    mempool::osdmap::vector<std::shared_ptr<entity_addrvec_t> > cluster_addrs;
    // 后端网络上的心跳端点。
    mempool::osdmap::vector<std::shared_ptr<entity_addrvec_t> > hb_back_addrs;
    // 前端网络上的心跳端点。
    mempool::osdmap::vector<std::shared_ptr<entity_addrvec_t> > hb_front_addrs;
  };
  // 地图间可复用地址表，构造可修改副本时单独复制外层容器。
  std::shared_ptr<addrs_s> osd_addrs;

  // 地址槽尚未填充时借出本图持有的空向量。
  entity_addrvec_t _blank_addrvec;

  // CRUSH 执行规则时使用的设备权重以十六位小数定点表示，零排除设备。
  mempool::osdmap::vector<__u32>   osd_weight;   // 16.16 fixed point, 0x10000 = "in", 0 = "out"
  // 与状态数组同下标，保留各实例上线、失联和干净停机的版本界限。
  mempool::osdmap::vector<osd_info_t> osd_info;
  // Optimized EC pools re-order pg_temp, see pgtemp_primaryfirst
  // 临时成员表允许恢复期间的实际服务组偏离目标组。
  std::shared_ptr<PGTempMap> pg_temp;  // temp pg mapping (e.g. while we rebuild)
  // 临时主 OSD 可单独指定，即使成员回退到 up 也可保留。
  std::shared_ptr< mempool::osdmap::map<pg_t,int32_t > > primary_temp;  // temp primary mapping (e.g. while we rebuild)
  // 未分配数组时所有设备取默认亲和性，按需分配后按编号查询。
  std::shared_ptr< mempool::osdmap::vector<__u32> > osd_primary_affinity; ///< 16.16 fixed point, 0x10000 = baseline

  // remap (post-CRUSH, pre-up)
  // 按实际 PG 编号保存整组放置覆盖。
  mempool::osdmap::map<pg_t,mempool::osdmap::vector<int32_t>> pg_upmap; ///< remap pg
  // 按顺序执行源到目标的局部替换，后项能看到前项的结果。
  mempool::osdmap::map<pg_t,mempool::osdmap::vector<std::pair<int32_t,int32_t>>> pg_upmap_items; ///< remap osds in up set
  // 指定希望调到首位的组内 OSD，仍需经过在线状态筛选。
  mempool::osdmap::map<pg_t, int32_t> pg_upmap_primaries; ///< remap primary of a pg

  // 池编号索引决定哈希归并、目标宽度和选择规则。
  mempool::osdmap::map<int64_t,pg_pool_t> pools;
  // 从池编号查名称，解码后据此重建反向索引。
  mempool::osdmap::map<int64_t,std::string> pool_name;
  // 各命名纠删码配置保存插件及编码参数。
  mempool::osdmap::map<std::string, std::map<std::string,std::string>> erasure_code_profiles;
  // 透明比较器允许直接用字符串视图反查池编号。
  mempool::osdmap::map<std::string,int64_t, std::less<>> name_pool;

  // 实例标识随编号保存，避免仅凭复用的编号判断身份。
  std::shared_ptr< mempool::osdmap::vector<uuid_d> > osd_uuid;
  // 各设备扩展记录为上线能力计算和故障判断提供输入。
  mempool::osdmap::vector<osd_xinfo_t> osd_xinfo;

  // 将网段预处理为地址和掩码，查询时可直接比较网络前缀。
  class range_bits {
    // 将 IPv6 地址分成两段以覆盖跨越第六十四位的前缀。
    struct ip6 {
      // 按网络字节顺序提取高低两半的数值。
      uint64_t upper_64_bits, lower_64_bits;
      // 两个掩码分别保留各半段属于网络前缀的位。
      uint64_t upper_mask, lower_mask;
    };
    // IPv4 地址和前缀各用一个三十二位整数。
    struct ip4 {
      // 保存用于前缀比较的地址值。
      uint32_t ip_32_bits;
      // 掩码屏蔽主机部分，使同一网段的地址可匹配。
      uint32_t mask;
    };
    // 两种地址族互斥，共用存储空间。
    union {
      // IPv6 匹配时读取两组地址与掩码。
      ip6 ipv6;
      // IPv4 匹配时只读取一组。
      ip4 ipv4;
    } bits;
    // 记录当前使用的地址族，决定联合体的有效成员。
    bool ipv6;
    // 把网络序字节转换为两个可直接做位运算的整数。
    static void get_ipv6_bytes(unsigned const char *addr,
			uint64_t *upper, uint64_t *lower);
  public:
    // 默认构造清零存储并选用 IPv4 分支。
    range_bits();
    // 插入网段记录时立即计算匹配所需的位掩码。
    range_bits(const entity_addr_t& addr);
    // 网段条目用地址的 nonce 字段携带前缀长度。
    void parse(const entity_addr_t& addr);
    // 按地址族和掩码判定候选地址是否落入封禁范围。
    bool matches(const entity_addr_t& addr) const;
  };
  // 精确实例或整机地址对应封禁到期时间。
  mempool::osdmap::unordered_map<entity_addr_t,utime_t> blocklist;
  // 网段原始键和到期时间随地图传播。
  mempool::osdmap::map<entity_addr_t,utime_t> range_blocklist;
  // 对应网段的本地匹配数据需与新增和删除操作同步。
  mempool::osdmap::map<entity_addr_t,range_bits> calculated_ranges;

  /// queue of snaps to remove
  // 按池累计仍待清除的快照区间，已清除部分会从中扣除。
  mempool::osdmap::map<int64_t, snap_interval_set_t> removed_snaps_queue;

  /// removed_snaps additions this epoch
  // 只保留本版新增删除记录，供消费者按版本处理。
  mempool::osdmap::map<int64_t, snap_interval_set_t> new_removed_snaps;

  /// removed_snaps removals this epoch
  // 记录本版已从待清理队列移除的区间。
  mempool::osdmap::map<int64_t, snap_interval_set_t> new_purged_snaps;

  // 用版本限定集群快照名的可见范围。
  epoch_t cluster_snapshot_epoch;
  // 保存与快照版本配套的名称。
  std::string cluster_snapshot;
  // 应用增量前重置，新增地址或网段时置位。
  bool new_blocklist_entries;

  // 三种使用率分别用于满、限制回填和接近满的判断。
  float full_ratio = 0, backfillfull_ratio = 0, nearfull_ratio = 0;

  /// min compat client we want to support
  // 集群声明要兼容的客户端下限，与现有特性推导的下限分别查询。
  ceph_release_t require_min_compat_client{ceph_release_t::unknown};

public:
  /// require osds to run at least this release
  // 最低 OSD 发行版还决定哪些新版编码和行为可以启用。
  ceph_release_t require_osd_release{ceph_release_t::unknown};

private:
  // 缓存在线设备报告的非零能力集合的交集。
  mutable uint64_t cached_up_osd_features;

  // 旧格式可能不含校验值，读取前先检查有效位。
  mutable bool crc_defined;
  // 编解码时记录全图校验值，供增量重建路径核对。
  mutable uint32_t crc;

  // 跳过离线和能力未知的设备，若没有有效报告则缓存零。
  void _calc_up_osd_features();

 public:
  // 判断当前是否有可用的全图校验值。
  bool have_crc() const { return crc_defined; }
  // 返回已记录的校验值，此处不重新编码地图。
  uint32_t get_crc() const { return crc; }
  // 在线设备中只要有非零迟滞概率或间隔即命中。
  bool any_osd_laggy() const;

  // CRUSH 规则和层次拓扑可跨版本共享，收到替换图时另建实例。
  std::shared_ptr<CrushWrapper> crush;       // hierarchical map
  // 集群跨站点模式开关与单个池的配置分开保存。
  bool stretch_mode_enabled; // we are in stretch mode, requiring multiple sites
  // 记录正常放置期望覆盖的站点总数。
  uint32_t stretch_bucket_count; // number of sites we expect to be in
  // 降级时保存在线站点数，正常状态为零。
  uint32_t degraded_stretch_mode; // 0 if not degraded; else count of up sites
  // 恢复阶段用一标记，结束后回到零。
  uint32_t recovering_stretch_mode; // 0 if not recovering; else 1
  // 保存表示站点层级的桶类型编号，不能当作具体桶编号。
  int32_t stretch_mode_bucket; // the bucket type we're stretched across
  // 当前地图是否允许 Crimson，由增量的三态变更更新。
  bool allow_crimson{false};
private:
  // 逐项应用增量时，只有携带新 CRUSH 且最低 OSD 版本达到 Luminous 才递增。
  uint32_t crush_version = 1;

  // 监视器构造待发布地图时可直接维护内部状态。
  friend class OSDMonitor;

 public:
  // 初始化空地图并准备地址、临时映射和拓扑容器。
  OSDMap();
  // 释放本图持有的引用，其他版本仍可继续持有共享对象。
  ~OSDMap();

private:
  // 限制外部直接复制，避免误以为共享成员已经独立。
  OSDMap(const OSDMap& other);
  // 内部赋值先共享指针成员，后续按修改需要拆分。
  OSDMap& operator=(const OSDMap& other);
public:

  /// return feature mask subset that is relevant to OSDMap encoding
  // 从协商结果中筛出影响地图序列化的能力位。
  static uint64_t get_significant_features(uint64_t features) {
    return SIGNIFICANT_FEATURES & features;
  }

  // 编译期限制查询范围，要求待查掩码的每一位都属于编码相关特性。
  template<uint64_t feature>
    requires ((SIGNIFICANT_FEATURES & feature) == feature)
  static constexpr bool have_significant_feature(uint64_t x) {
    // 复合特性必须全部命中才能启用对应格式。
    return (x & feature) == feature;
  }

  // 结合本图发行版要求和集群标志确定可使用的编码能力。
  uint64_t get_encoding_features() const;

  // 复制可独立变更的临时表、身份和地址外层容器，保留共享的 CRUSH 和单个地址向量。
  void deepish_copy_from(const OSDMap& o);

  // map info
  // 借用本图的集群标识供消息来源校验。
  const uuid_d& get_fsid() const { return fsid; }
  // 为新建地图写入所属集群标识。
  void set_fsid(uuid_d& f) { fsid = f; }

  // 返回整图版本，设备或临时映射变化也会推进它。
  epoch_t get_epoch() const { return epoch; }
  // 仅推进版本计数，不同步更新池的变更标记。
  void inc_epoch() { epoch++; }

  // 显式设版还会把所有池的 last_change 设为同一版本。
  void set_epoch(epoch_t e);

  // 查询拓扑版本，不能用它代替完整路由缓存的版本。
  uint32_t get_crush_version() const {
    return crush_version;
  }

  /* stamps etc */
  // 读取地图创建时间。
  const utime_t& get_created() const { return created; }
  // 读取当前版本修改时间，用于关联本轮状态变更。
  const utime_t& get_modified() const { return modified; }

  // 按实例、整机 IP 和网段查封禁，本地查询不按时钟自行删除过期项。
  bool is_blocklisted(const entity_addr_t& a, CephContext *cct=nullptr) const;
  // 多地址端点只要有一个地址命中就视为被封禁。
  bool is_blocklisted(const entity_addrvec_t& a, CephContext *cct=nullptr) const;
  // 分别导出单地址和网段条目及其到期时间。
  void get_blocklist(std::list<std::pair<entity_addr_t,utime_t > > *bl,
		     std::list<std::pair<entity_addr_t,utime_t> > *rl) const;
  // 只需要封禁范围时分别收集两类键。
  void get_blocklist(std::set<entity_addr_t> *bl,
		     std::set<entity_addr_t> *rl) const;

  // 快照名只对发布它的那一版可见。
  std::string get_cluster_snapshot() const {
    // 版本一致才允许返回所存名称。
    if (cluster_snapshot_epoch == epoch)
      return cluster_snapshot;
    // 版本已推进时用空串表示本版没有该标记。
    return std::string();
  }

  // 返回满阈值的比例值。
  float get_full_ratio() const {
    return full_ratio;
  }
  // 获取回填受限的使用率阈值。
  float get_backfillfull_ratio() const {
    return backfillfull_ratio;
  }
  // 获取接近满的预警比例。
  float get_nearfull_ratio() const {
    return nearfull_ratio;
  }
  // 从在线且有权重的设备反查相关规则和池，分别收集三档容量影响范围。
  void get_full_pools(CephContext *cct,
                      std::set<int64_t> *full,
                      std::set<int64_t> *backfillfull,
                      std::set<int64_t> *nearfull) const;
  void get_full_osd_counts(std::set<int> *full, std::set<int> *backfill,
			   std::set<int> *nearfull) const;

  void get_out_of_subnet_osd_counts(CephContext *cct,
                                    std::string const &public_network,
                                    std::set<int> *unreachable) const;

  /***** cluster state *****/
  /* osds */
  // 遍历设备编号时以此为不含端点的上界。
  int get_max_osd() const { return max_osd; }
  // 同步调整各并行数组并重算数量，新槽默认无状态且权重为零。
  void set_max_osd(int m);

  // 返回存在的设备数，不能据此确定最大编号。
  unsigned get_num_osds() const {
    return num_osd;
  }
  // 返回在线计数，包含在线但已移出的设备。
  unsigned get_num_up_osds() const {
    return num_up_osd;
  }
  // 返回参与放置的设备数，包含尚未移出的离线设备。
  unsigned get_num_in_osds() const {
    return num_in_osd;
  }
  /// recalculate cached values for get_num{,_up,_in}_osds
  // 逐槽重建存在、在线和移入计数，返回存在总数。
  int calc_num_osds();

  // 向调用方集合追加所有存在的设备编号。
  void get_all_osds(std::set<int32_t>& ls) const;
  // 只追加当前在线的设备编号。
  void get_up_osds(std::set<int32_t>& ls) const;
  // 过滤空槽后追加零权重设备，避免把未分配编号算作移出。
  void get_out_existing_osds(std::set<int32_t>& ls) const;
  // 统计有临时成员表的 PG，只有临时主覆盖的 PG 不计入。
  unsigned get_num_pg_temp() const {
    return pg_temp->size();
  }

  // 读取整张地图的集群级开关。
  int get_flags() const { return flags; }
  // 掩码命中任一位就成立。
  bool test_flag(int f) const { return flags & f; }
  /// the upgrade to pools over zones is committed: stretch pools follow
  /// this release's peering rules, and every OSD has OSD_STRETCH_ZONES
  // 以已提交的集群标记决定是否使用跨区池的新对等规则。
  bool stretch_zones() const { return test_flag(CEPH_OSDMAP_STRETCH_ZONES); }
  // 追加开关并保留已有标志。
  void set_flag(int f) { flags |= f; }
  // 只撤销掩码指定的集群标志。
  void clear_flag(int f) { flags &= ~f; }

  void get_flag_set(std::set<std::string> *flagset) const;

  static void calc_state_set(int state, std::set<std::string>& st);

  // 调用方须传非负编号，槽位可读并不代表设备存在。
  int get_state(int o) const {
    // 断言只检查编号上界，不能拦截负数。
    ceph_assert(o < max_osd);
    return osd_state[o];
  }
  int get_state(int o, std::set<std::string>& st) const {
    ceph_assert(o < max_osd);
    unsigned t = osd_state[o];
    calc_state_set(t, st);
    return osd_state[o];
  }
  // 直接覆盖整组状态位，批量修改后需另行重算缓存计数。
  void set_state(int o, unsigned s) {
    ceph_assert(o < max_osd);
    osd_state[o] = s;
  }
  // 以定点值直接修改槽位权重。
  void set_weight(int o, unsigned w) {
    ceph_assert(o < max_osd);
    osd_weight[o] = w;
    // 非零权重补上存在位，改为零只会移出设备，不会清除身份。
    if (w)
      osd_state[o] |= CEPH_OSD_EXISTS;
  }
  // 读取供规则选择使用的原始定点权重，要求编号在数组内。
  unsigned get_weight(int o) const {
    ceph_assert(o < max_osd);
    return osd_weight[o];
  }
  // 用完全移入的权重作分母，换算为相对比例。
  float get_weightf(int o) const {
    return (float)get_weight(o) / (float)CEPH_OSD_IN;
  }
  // 以输入最大值归一化后写入增量，调用方需提供正的最大权重。
  void adjust_osd_weights(const std::map<int,double>& weights, Incremental& inc) const;

  // 针对单个设备调整被选为主 OSD 的偏好。
  void set_primary_affinity(int o, int w) {
    ceph_assert(o < max_osd);
    // 首次设置才分配整张表，未指定的槽位保持默认亲和性。
    if (!osd_primary_affinity)
      osd_primary_affinity.reset(
	new mempool::osdmap::vector<__u32>(
	  max_osd, CEPH_OSD_DEFAULT_PRIMARY_AFFINITY));
    // 仅覆盖目标槽，保留其他设备的选择偏好。
    (*osd_primary_affinity)[o] = w;
  }
  // 读取原始亲和性，编号需落在已分配范围内。
  unsigned get_primary_affinity(int o) const {
    ceph_assert(o < max_osd);
    // 缺少整张表等价于所有设备采用默认值。
    if (!osd_primary_affinity)
      return CEPH_OSD_DEFAULT_PRIMARY_AFFINITY;
    // 已分配时零也是有效设置，不能再用默认值替代。
    return (*osd_primary_affinity)[o];
  }
  // 将亲和性按最大值归一化，便于均衡算法比较。
  float get_primary_affinityf(int o) const {
    return (float)get_primary_affinity(o) / (float)CEPH_OSD_MAX_PRIMARY_AFFINITY;
  }

  // 在当前全图的配置表中检查名称，允许区分缺失和空配置。
  bool has_erasure_code_profile(const std::string &name) const {
    auto i = erasure_code_profiles.find(name);
    return i != erasure_code_profiles.end();
  }
  // 解析默认纠删码配置的字符串映射，返回解析结果并将错误写入输出流。
  int get_erasure_code_profile_default(CephContext *cct,
				       std::map<std::string,std::string> &profile_map,
				       std::ostream *ss);
  // 以整份参数表替换当前同名配置。
  void set_erasure_code_profile(const std::string &name,
				const std::map<std::string,std::string>& profile) {
    erasure_code_profiles[name] = profile;
  }
  // 借用配置表，未找到时返回可安全遍历的空表。
  const std::map<std::string,std::string> &get_erasure_code_profile(
    const std::string &name) const {
    // 静态空表在函数返回后仍然有效。
    static std::map<std::string,std::string> empty;
    auto i = erasure_code_profiles.find(name);
    // 未命中不向实际配置表插入占位项。
    if (i == erasure_code_profiles.end())
      return empty;
    else
      return i->second;
  }
  // 借用全图的全部纠删码配置，生命周期受地图约束。
  const mempool::osdmap::map<std::string,std::map<std::string,std::string>> &get_erasure_code_profiles() const {
    return erasure_code_profiles;
  }

  // 查询已经生效的许可，未应用的增量不参与判断。
  bool get_allow_crimson() const {
    return allow_crimson;
  }

  // 先过滤负数和越界编号，再检查存在位，空槽不会被视为设备。
  bool exists(int osd) const {
    //ceph_assert(osd >= 0);
    return osd >= 0 && osd < max_osd && (osd_state[osd] & CEPH_OSD_EXISTS);
  }

  // 已销毁标志只有在仍保留编号的设备上才有意义。
  bool is_destroyed(int osd) const {
    return exists(osd) && (osd_state[osd] & CEPH_OSD_DESTROYED);
  }

  // 必须同时存在且有 UP 位，放置权重不参与在线判断。
  bool is_up(int osd) const {
    return exists(osd) && (osd_state[osd] & CEPH_OSD_UP);
  }

  // 要求当前仍在线且最近上线不晚于给定版本，期间重新上线会打断连续性。
  bool has_been_up_since(int osd, epoch_t epoch) const {
    return is_up(osd) && get_up_from(osd) <= epoch;
  }

  // 取在线判断的反值，因此不存在的编号也视为 down。
  bool is_down(int osd) const {
    return !is_up(osd);
  }

  // 停机要求设备仍存在、已下线且显式带有 STOP 位。
  bool is_stop(int osd) const {
    return exists(osd) && is_down(osd) &&
           (osd_state[osd] & CEPH_OSD_STOP);
  }

  // 不存在或权重为零都排除在放置范围外。
  bool is_out(int osd) const {
    return !exists(osd) || get_weight(osd) == CEPH_OSD_OUT;
  }

  // 有效非零权重即可为 in，设备此时仍可能 down。
  bool is_in(int osd) const {
    return !is_out(osd);
  }

  // 判断是否已确认当前实例死亡，单凭失联不足以成立。
  bool is_dead(int osd) const {
    // 移除编号无法证明旧实例知道自己被移除。
    if (!exists(osd)) {
      return false; // unclear if they know they are removed from map
    }
    // 旧上线周期的死亡确认不能覆盖后来的重新上线。
    return get_xinfo(osd).dead_epoch > get_info(osd).up_from;
  }

  // 合并设备所在 CRUSH 路径上各级节点的限制位。
  unsigned get_osd_crush_node_flags(int osd) const;
  // 只取指定节点自身的标志，未配置时返回零。
  unsigned get_crush_node_flags(int id) const;
  // 按设备类别编号取限制位，未设置时不附加限制。
  unsigned get_device_class_flags(int id) const;

  // 只检查单个设备是否被禁止上线。
  bool is_noup_by_osd(int osd) const {
    return exists(osd) && (osd_state[osd] & CEPH_OSD_NOUP);
  }

  // 检查设备自身是否禁止被标记下线。
  bool is_nodown_by_osd(int osd) const {
    return exists(osd) && (osd_state[osd] & CEPH_OSD_NODOWN);
  }

  // 判断本设备是否设置禁止移入的局部标志。
  bool is_noin_by_osd(int osd) const {
    return exists(osd) && (osd_state[osd] & CEPH_OSD_NOIN);
  }

  // 查询本设备上的禁止移出位，不含父级策略。
  bool is_noout_by_osd(int osd) const {
    return exists(osd) && (osd_state[osd] & CEPH_OSD_NOOUT);
  }

  // 全局、设备、所在节点或设备类别任一层禁止上线即生效。
  bool is_noup(int osd) const;
  // 合并四层策略判定是否禁止标记下线。
  bool is_nodown(int osd) const;
  // 结合全局和局部限制判断是否禁止移入。
  bool is_noin(int osd) const;
  // 结合设备及其所属层级和全局标志判断是否禁止移出。
  bool is_noout(int osd) const;

  /**
   * check if an entire crush subtree is down
   */
  // 递归检查子树，遇到在线叶子即失败，缓存只记录已确认全离线的桶。
  bool subtree_is_down(int id, std::set<int> *down_cache) const;
  // 从设备向上查到所需层级，中途发现在线成员或无法找到父节点就返回假。
  bool containing_subtree_is_down(CephContext *cct, int osd, int subtree_type, std::set<int> *down_cache) const;

  // 从规则选择的根收集可用设备，按实际区域合并不同设备类别的影子桶。
  void get_stretch_zones(const pg_pool_t& pool,
                         std::map<int, std::set<int>>* zone_osds) const;
  /// How many OSDs acting lacks to reach min_size: in each zone of a
  /// stretch pool, or else in the whole set.
  // 普通池忽略空槽后计算缺额，跨区池按区域要求或特殊布局的全局门槛计算。
  unsigned num_acting_below_min_size(const pg_pool_t& pool, const std::vector<int>& acting) const;

  /// Whether a PG of pool with this acting set can go active and serve
  /// writes: it lacks no OSD to min_size, and a stretch pool's set can peer.
  // 成员数达标后还须通过跨区对等条件，这里只判断集合是否满足写入前提。
  bool acting_set_writeable(const pg_pool_t& pool,
                            const std::vector<int>& acting,
                            std::ostream *out = nullptr) const;

  /// Whether up keeps each zone block of an erasure coded pool over zones in
  /// one zone of its own, and puts no more than a zone's share of a
  /// replicated pool's PG in one zone, as peering needs.
  // 多区域纠删码池检查分片块与区域的对应关系，副本池则限制单区成员数。
  bool keeps_zone_blocks(const pg_pool_t& pool, int crush_rule,
                         const std::vector<int>& up) const;

  bool subtree_type_is_down(CephContext *cct, int id, int subtree_type, std::set<int> *down_in_osds, std::set<int> *up_in_osds,
                            std::set<int> *subtree_up, std::unordered_map<int, std::set<int> > *subtree_type_down) const;

  // 按公开或集群地址反查存在的设备，未找到返回负一。
  int identify_osd(const entity_addr_t& addr) const;
  // 仅匹配当前仍存在的实例标识，未命中返回负一。
  int identify_osd(const uuid_d& u) const;
  // 把前后端心跳地址也纳入反查范围。
  int identify_osd_on_all_channels(const entity_addr_t& addr) const;

  // 非负结果包含编号零，普通地址查询不查心跳通道。
  bool have_addr(const entity_addr_t& addr) const {
    return identify_osd(addr) >= 0;
  }
  // 仅按主机 IP 匹配公开或集群地址，取首个命中的设备。
  int find_osd_on_ip(const entity_addr_t& ip) const;

  // 借用已登记设备的客户端地址，调用方需保证地图仍存活。
  const entity_addrvec_t& get_addrs(int osd) const {
    // 必须先确认设备存在，地址缺失和设备缺失的处理不同。
    ceph_assert(exists(osd));
    // 尚未公布端点时提供空向量，避免解引用空指针。
    return osd_addrs->client_addrs[osd] ?
      *osd_addrs->client_addrs[osd] : _blank_addrvec;
  }
  // 直接读取当前图所保留的地址，不向更早版本回溯。
  const entity_addrvec_t& get_most_recent_addrs(int osd) const {
    return get_addrs(osd);
  }
  // 从已有设备的内部通信槽取地址，未配置时返回空向量。
  const entity_addrvec_t &get_cluster_addrs(int osd) const {
    ceph_assert(exists(osd));
    return osd_addrs->cluster_addrs[osd] ?
      *osd_addrs->cluster_addrs[osd] : _blank_addrvec;
  }
  // 获取后端心跳地址，缺失时不回退到其他通道。
  const entity_addrvec_t &get_hb_back_addrs(int osd) const {
    ceph_assert(exists(osd));
    return osd_addrs->hb_back_addrs[osd] ?
      *osd_addrs->hb_back_addrs[osd] : _blank_addrvec;
  }
  // 在存在的设备上读取前端心跳端点，空槽返回空向量。
  const entity_addrvec_t &get_hb_front_addrs(int osd) const {
    ceph_assert(exists(osd));
    return osd_addrs->hb_front_addrs[osd] ?
      *osd_addrs->hb_front_addrs[osd] : _blank_addrvec;
  }

  // 按已存在的编号取得实例身份，区分同号设备的替换。
  const uuid_d& get_uuid(int osd) const {
    ceph_assert(exists(osd));
    return (*osd_uuid)[osd];
  }

  // 获取最近上线的地图版本，用于排除旧实例的消息。
  const epoch_t& get_up_from(int osd) const {
    ceph_assert(exists(osd));
    return osd_info[osd].up_from;
  }
  // 获取已知开始过的版本下界，不能作为已完成写入的证明。
  const epoch_t& get_up_thru(int osd) const {
    ceph_assert(exists(osd));
    return osd_info[osd].up_thru;
  }
  // 查询最近被标记下线的版本，需结合 up_from 判断是否属于本轮。
  const epoch_t& get_down_at(int osd) const {
    ceph_assert(exists(osd));
    return osd_info[osd].down_at;
  }
  // 直接访问历史槽位，只断言上界，调用方须保证编号非负。
  const osd_info_t& get_info(int osd) const {
    ceph_assert(osd < max_osd);
    return osd_info[osd];
  }

  // 读取同编号的扩展记录，此处不检查设备是否仍存在。
  const osd_xinfo_t& get_xinfo(int osd) const {
    ceph_assert(osd < max_osd);
    return osd_xinfo[osd];
  }
  
  // 从合法编号的下一位开始环形查找其他在线设备。
  int get_next_up_osd_after(int n) const {
    // 没有任何槽位时直接报告找不到邻居。
    if (get_max_osd() == 0)
      return -1;
    // 每次前进一个编号，允许跨过空槽和离线设备。
    for (int i = n + 1; i != n; ++i) {
      // 越过末尾后从编号零继续。
      if (i >= get_max_osd())
	i = 0;
      // 回到起点立即停止，避免只有自己在线时选中自己。
      if (i == n)
	break;
      // 返回沿此方向遇到的第一个在线编号。
      if (is_up(i))
	return i;
    }
    // 绕行一周仍无其他在线设备。
    return -1;
  }

  // 从合法编号的前一位开始反向寻找在线邻居。
  int get_previous_up_osd_before(int n) const {
    // 空编号空间没有可回绕的末项。
    if (get_max_osd() == 0)
      return -1;
    // 逐个检查更小的编号，跳过不在线的槽位。
    for (int i = n - 1; i != n; --i) {
      // 越过零后回到最后一个有效下标。
      if (i < 0)
	i = get_max_osd() - 1;
      // 回到起点时终止，排除调用者自己。
      if (i == n)
	break;
      // 遇到在线邻居即可结束反向查找。
      if (is_up(i))
	return i;
    }
    // 没有符合条件的邻居时返回负一。
    return -1;
  }


  // 打乱子树顺序，排除自身所在子树和跳过列表，每棵候选子树至多选一台在线设备。
  void get_random_up_osds_by_subtree(int n,     // whoami
                                     std::string &subtree,
                                     int limit, // how many
                                     std::set<int> skip,
                                     std::set<int> *want) const;

  /// the first release whose clients can all follow a pool migration:
  /// set-require-min-compat-client sets require_pool_migration from it.
  /// A backport names its own release.
  // 根据这一客户端版本门槛决定何时可以要求客户端跟随池迁移。
  static constexpr ceph_release_t POOL_MIGRATION_MIN_COMPAT_CLIENT =
    ceph_release_t::vampire;

  /**
   * get feature bits required by the current structure
   *
   * @param entity_type [in] what entity type we are asking about
   * @param mask [out] std::set of all possible map-related features we could std::set
   * @return feature bits used by this map
   */
  // 按通信实体类型推导当前所需特性，可另取所有可能涉及的地图特性掩码。
  uint64_t get_features(int entity_type, uint64_t *mask) const;

  /**
   * get oldest *client* version (firefly, hammer, etc.) that can connect given
   * the feature bits required (according to get_features()).
   */
  // 从实际使用的特性反推能连接的最早客户端版本。
  ceph_release_t get_min_compat_client() const;

  /**
   * gets the required minimum *client* version that can connect to the cluster.
   */
  // 读取集群设置的兼容下限，与按已用特性推导的值分开。
  ceph_release_t get_require_min_compat_client() const;

  /**
   * get intersection of features supported by up osds
   */
  // 返回最近重算的在线能力交集，零能力报告不参加求交。
  uint64_t get_up_osd_features() const;

  // 只统计显式主位置覆盖，不含临时主表。
  int get_num_pg_upmap_primaries() const { return pg_upmap_primaries.size(); };
  // 依次追加三类覆盖的 PG 键，同一 PG 可能出现多次。
  void get_upmap_pgs(std::vector<pg_t> *upmap_pgs) const;
  // 核对覆盖与待生效的 PG 范围及放置约束，分开收集整项撤销、仅撤销主位置和替换修订。
  bool check_pg_upmaps(
    CephContext *cct,
    const std::vector<pg_t>& to_check,
    std::vector<pg_t> *to_cancel,
    std::vector<pg_t> *to_cancel_upmap_primary_only,
    std::set<uint64_t> *affected_pools,
    std::map<pg_t, mempool::osdmap::vector<std::pair<int,int>>> *to_remap) const;
  // 将已分类的清理结果写到待提交增量，当前地图保持只读。
  void clean_pg_upmaps(
    CephContext *cct,
    Incremental *pending_inc,
    const std::vector<pg_t>& to_cancel,
    const std::vector<pg_t>& to_cancel_upmap_primary_only,
    const std::set<uint64_t>& affected_pools,
    const std::map<pg_t, mempool::osdmap::vector<std::pair<int,int>>>& to_remap) const;
  // 扫描全部覆盖并填充增量，返回检查时是否发现需要变更的项。
  bool clean_pg_upmaps(CephContext *cct, Incremental *pending_inc) const;

  // 首版接收集群标识，后续不匹配返回 -EINVAL，版本不连续触发断言，成功只表示内存地图已更新。
  // 携带全图时直接解码返回，否则逐项更新后重算设备数和能力交集，结果校验由接收端另做。
  int apply_incremental(const Incremental &inc);

  /// try to re-use/reference addrs in oldmap from newmap
  // 比较不同版本的地址、拓扑、临时映射和身份表，让新图复用相同内容。
  static void dedup(const OSDMap *oldmap, OSDMap *newmap);

  // 按下一版检查失效或冗余的临时覆盖，区分撤销旧记录与取消本轮新增。
  static void clean_temps(CephContext *cct,
			  const OSDMap& oldmap,
			  const OSDMap& nextmap,
			  Incremental *pending_inc);

  // serialize, unserialize
private:
  // 为早期客户端写出兼容的地图子集。
  void encode_client_old(ceph::buffer::list& bl) const;
  // 依据对端特性写出传统全图格式。
  void encode_classic(ceph::buffer::list& bl, uint64_t features) const;
  // 从传统编码恢复全图字段。
  void decode_classic(ceph::buffer::list::const_iterator& p);
  // 解码后重建池名反查表、设备计数和在线能力交集。
  void post_decode();
public:
  // 按指定能力编码全图，增量重建方需与发送方保持格式一致。
  void encode(ceph::buffer::list& bl, uint64_t features=CEPH_FEATURES_ALL) const;
  // 从缓冲区起始处读取完整地图。
  void decode(ceph::buffer::list& bl);
  // 从迭代器当前位置消费一份地图，带校验的格式会核对编码内容。
  void decode(ceph::buffer::list::const_iterator& bl);


  /****   mapping facilities   ****/
  // 有定位键时用键，否则用对象名，结合命名空间求原始哈希，池缺失返回 -ENOENT。
  int map_to_pg(
    int64_t pool,
    const std::string& name,
    const std::string& key,
    const std::string& nspace,
    pg_t *pg) const;
  // 定位器显式提供非负哈希时沿用该值，仍需确认池存在。
  int object_locator_to_pg(const object_t& oid, const object_locator_t& loc,
			   pg_t &pg) const;
  // 仅在调用方能保证池存在时使用直接返回 PG 的重载。
  pg_t object_locator_to_pg(const object_t& oid,
			    const object_locator_t& loc) const {
    pg_t pg;
    // 复用带错误码的定位路径，得到尚未按 pg_num 归并的原始 PG。
    int ret = object_locator_to_pg(oid, loc, pg);
    // 此重载把定位失败视作前提被破坏，不能用来探测池是否存在。
    ceph_assert(ret == 0);
    return pg;
  }


  // 文件布局提供目标池和命名空间，对象名留到哈希阶段再使用。
  static object_locator_t file_to_object_locator(const file_layout_t& layout) {
    return object_locator_t(layout.pool_id, layout.pool_ns);
  }

  // 将文件布局中的池信息交给对象布局计算。
  ceph_object_layout file_to_object_layout(object_t oid,
					   file_layout_t& layout) const {
    // 只传递放置所需的池号与命名空间。
    return make_object_layout(oid, layout.pool_id, layout.pool_ns);
  }

  // 把原始 PG 写成旧接口使用的对象布局，条带单元置零。
  ceph_object_layout make_object_layout(object_t oid, int pg_pool,
					std::string nspace) const;

  // 查询已知池当前生效的 PG 数量。
  int get_pg_num(int pg_pool) const
  {
    const pg_pool_t *pool = get_pg_pool(pg_pool);
    // 池消失时触发断言，需要容错的路径应先查池指针。
    ceph_assert(NULL != pool);
    return pool->get_pg_num();
  }

  // 检查实际 PG 是否仍在本版范围内，原始哈希需先归并。
  bool pg_exists(pg_t pgid) const {
    const pg_pool_t *p = get_pg_pool(pgid.pool());
    // 池必须存在且编号严格小于当前 PG 数，不能用待生效的数量代替。
    return p && pgid.ps() < p->get_pg_num();
  }

  // 获取实际 PG 所属池配置的最低成员数。
  int get_pg_pool_min_size(pg_t pgid) const {
    // 池删除或 PG 合并导致编号越界时统一返回 -ENOENT。
    if (!pg_exists(pgid)) {
      return -ENOENT;
    }
    // 同一只读视图已经验证池存在，可直接读配置。
    const pg_pool_t *p = get_pg_pool(pgid.pool());
    ceph_assert(p);
    // 跨区池还要结合区域规则判断 acting 是否满足门槛。
    return p->get_min_size();
  }

  // 查询期望的副本或分片宽度，当前可用成员可能更少。
  int get_pg_pool_size(pg_t pgid) const {
    // 拒绝缺失的池和越界 PG，避免返回已失效的布局宽度。
    if (!pg_exists(pgid)) {
      return -ENOENT;
    }
    // 通过已验证的池读取目标宽度。
    const pg_pool_t *p = get_pg_pool(pgid.pool());
    ceph_assert(p);
    return p->get_size();
  }

  // 由实际 PG 查询执行放置时使用的规则编号。
  int get_pg_pool_crush_rule(pg_t pgid) const {
    // 无效 PG 返回 -ENOENT，不对它执行规则选择。
    if (!pg_exists(pgid)) {
      return -ENOENT;
    }
    // 从同一版本已核实的池读取规则。
    const pg_pool_t *p = get_pg_pool(pgid.pool());
    ceph_assert(p);
    return p->get_crush_rule();
  }

private:
  /// pg -> (raw osd std::list)
  // 按 pgp_num 和池号生成放置种子，带池规则、宽度和设备权重执行 CRUSH，可选回传种子。
  void _pg_to_raw_osds(
    const pg_pool_t& pool, pg_t pg,
    std::vector<int> *osds,
    ps_t *ppps) const;
  // 按向量顺序选首个非空槽，全部为空时返回负一。
  int _pick_primary(const std::vector<int>& osds) const;
  // 可移动的成员向前补位，固定分片位置的池用 CRUSH_ITEM_NONE 保留空槽。
  void _remove_nonexistent_osds(const pg_pool_t& pool, std::vector<int>& osds) const;

  // 以放置种子和设备号散列筛选主候选，全被拒绝时保留首个候选，只有可移动的池才调整顺序。
  void _apply_primary_affinity(ps_t seed, const pg_pool_t& pool,
			       std::vector<int> *osds, int *primary) const;

  /// apply pg_upmap[_items] mappings
  // 依次尝试整组覆盖、逐项替换和主位置交换，整组覆盖若含范围内的零权重目标则跳过全部三步。
  void _apply_upmap(const pg_pool_t& pi, pg_t pg, std::vector<int> *raw) const;

  /// pg -> (up osd std::list)
  // 过滤不存在或离线的成员，固定位置的分片用空槽占位，不能让后续分片改号。
  void _raw_to_up_osds(const pg_pool_t& pool, const std::vector<int>& raw,
                       std::vector<int> *up) const;


  /**
   * Get the pg and primary temp, if they are specified.
   * @param temp_pg [out] Will be empty or contain the temp PG mapping on return
   * @param temp_primary [out] Will be the value in primary_temp, or a value derived
   * from the pg_temp (if specified), or -1 if you should use the calculated (up_)primary.
   */
  // 过滤临时成员后还原分片顺序，主选择优先用 primary_temp，否则按还原前顺序找首个非空成员。
  void _get_temp_osds(const pg_pool_t& pool, pg_t pg,
                      std::vector<int> *temp_pg, int *temp_primary) const;

  /**
   *  map to up and acting. Fills in whatever fields are non-NULL.
   */
  // 先查临时 acting，若为空或调用方还需要 up 才执行 CRUSH、覆盖、在线过滤和主亲和性选择。
  // 临时向量为空时才复制 up，且只在临时主为负一时沿用 up 主，固定分片全为空槽的向量仍可能非空。
  // 禁用原始 PG 归并时越界编号与缺池一样清空所请求的集合并把主编号置为负一。
  void _pg_to_up_acting_osds(const pg_t& pg, std::vector<int> *up, int *up_primary,
                             std::vector<int> *acting, int *acting_primary,
			     bool raw_pg_to_pg = true) const;

public:
  /***
   * This is suitable only for looking at raw CRUSH outputs. It skips
   * applying the temp and up checks and should not be used
   * by anybody for data mapping purposes.
   * raw and primary must be non-NULL
   */
  // 仅返回清理不存在设备后的原始结果及首个非空成员，不能据此直接投递请求。
  void pg_to_raw_osds(pg_t pg, std::vector<int> *raw, int *primary) const;
  // 并列输出应用覆盖前后的候选组，池不存在时只清空第二个输出。
  void pg_to_raw_upmap(pg_t pg, std::vector<int> *raw,
                       std::vector<int> *raw_upmap) const;
  /// map a pg to its acting set. @return acting set size
  // 只请求实际服务组与主编号，集合长度从输出向量读取。
  void pg_to_acting_osds(const pg_t& pg, std::vector<int> *acting,
                        int *acting_primary) const {
    // 不请求 up 的两个结果，已有非空临时成员时可以省去规则计算。
    _pg_to_up_acting_osds(pg, NULL, NULL, acting, acting_primary);
  }
  // 只需成员顺序时省略主编号输出。
  void pg_to_acting_osds(pg_t pg, std::vector<int>& acting) const {
    // 传空指针表示调用方不接收主 OSD 编号。
    return pg_to_acting_osds(pg, &acting, NULL);
  }
  /**
   * This does not apply temp overrides and should not be used
   * by anybody for data mapping purposes. Specify both pointers.
   */
  // 忽略临时覆盖，初选主取自过滤前的 raw，不能假定它一定出现在返回的 up 中。
  void pg_to_raw_up(pg_t pg, std::vector<int> *up, int *primary) const;
  /**
   * map a pg to its acting set as well as its up set. You must use
   * the acting set for data mapping purposes, but some users will
   * also find the up set useful for things like deciding what to
   * set as pg_temp.
   * Each of these pointers must be non-NULL.
   */
  // 客户端在当前版本的 PG 缓存未命中时，同时获取目标组、实际服务组及各自主编号。
  void pg_to_up_acting_osds(pg_t pg, std::vector<int> *up, int *up_primary,
                            std::vector<int> *acting, int *acting_primary) const {
    // 共用一次映射以保证两组结果使用相同池参数和设备状态。
    _pg_to_up_acting_osds(pg, up, up_primary, acting, acting_primary);
  }
  // 需要比较两组成员但无需保存主编号时使用此重载。
  void pg_to_up_acting_osds(pg_t pg, std::vector<int>& up, std::vector<int>& acting) const {
    int up_primary, acting_primary;
    // 临时接收两个主编号，调用者只保留成员向量。
    pg_to_up_acting_osds(pg, &up, &up_primary, &acting, &acting_primary);
  }
  // 依据池类型判断是否需要分片编号。
  bool pg_is_ec(pg_t pg) const {
    auto i = pools.find(pg.pool());
    // 只允许查询本版中仍存在的池。
    ceph_assert(i != pools.end());
    return i->second.is_erasure();
  }
  // 副本池直接返回无分片号的 PG，纠删码池取 acting 内首个匹配主编号的位置，缺池或无法匹配返回假。
  bool get_primary_shard(const pg_t& pgid, spg_t *out) const;
  // 此重载还查询实际主 OSD，副本池构造分片标识成功并不保证主编号非负。
  bool get_primary_shard(const pg_t& pgid, int *primary, spg_t *out) const;

  // 用实际 PG 键查询是否保留临时成员记录，单独设置临时主不会命中。
  bool has_pgtemp(const pg_t pg) const {
    return (pg_temp->find(pg) != pg_temp->end());
  }
  // 监视器写入优化纠删码池的临时表时将可当主的分片稳定前移，便于同号多槽时优先匹配。
  const std::vector<int> pgtemp_primaryfirst(const pg_pool_t& pool,
			   const std::vector<int>& pg_temp) const;
  // 仅在优化纠删码池且存在临时记录时，将两段成员按原始分片位置交织还原。
  const std::vector<int> pgtemp_undo_primaryfirst(const pg_pool_t& pool,
			   const pg_t pg,
			   const std::vector<int>& acting) const;
  // 将主候选优先顺序中的位置反查成分片号，零号和无分片标记保持原值。
  shard_id_t pgtemp_undo_primaryfirst(const pg_pool_t& pool,
					    const pg_t pg,
					    const shard_id_t shard) const;
  /// Correct the shard that a pre-Tentacle client gives an op to an
  /// optimized EC pool with pg_temp: its position in primary-first order.
  /// The client's map can be older than this one: false if the pool or
  /// the shard is not in this map.
  // 在本图中修正旧客户端给出的分片位置，池已消失或分片越界时返回假。
  bool undo_pre_tentacle_primaryfirst(spg_t *pgid) const;
  /// Correct the shard that a client without OSD_STRETCH_ZONES gives an op
  /// to an optimized EC pool over zones with pg_temp: it computes it from the
  /// position in primary-first order as if the pool had one zone. False as
  /// undo_pre_tentacle_primaryfirst().
  // 对不识别跨区布局的客户端，先撤销单区换算，再恢复实际的多区分片号。
  bool undo_pre_stretch_zones_primaryfirst(spg_t *pgid) const;

  /// whether a client of an earlier release with OSD_STRETCH_ZONES decodes
  /// pools in a different format from one map to the next
  // 比较前后编码能力中的跨区特性位，变化时需让旧客户端重新解码池布局。
  static bool pool_format_changes(const OSDMap& from, const OSDMap& to);

  // 查询累计待清理集合，可命中更早版本加入的快照。
  bool in_removed_snaps_queue(int64_t pool, snapid_t snap) const {
    auto p = removed_snaps_queue.find(pool);
    // 整个池没有队列时该快照自然不在等待范围内。
    if (p == removed_snaps_queue.end()) {
      return false;
    }
    // 按编号检查区间归属，避免逐个展开快照。
    return p->second.contains(snap);
  }

  // 借用所有池仍未完成清除的区间表。
  const mempool::osdmap::map<int64_t,snap_interval_set_t>&
  get_removed_snaps_queue() const {
    return removed_snaps_queue;
  }
  // 读取本版新增的删除区间，用于增量通知。
  const mempool::osdmap::map<int64_t,snap_interval_set_t>&
  get_new_removed_snaps() const {
    return new_removed_snaps;
  }
  // 只取本版已经清除的区间，与仍在排队的集合区分。
  const mempool::osdmap::map<int64_t,snap_interval_set_t>&
  get_new_purged_snaps() const {
    return new_purged_snaps;
  }

  // 通过名称索引定位池，未命中返回 -ENOENT。
  int64_t lookup_pg_pool_name(std::string_view name) const;

  // 返回历史池编号上界，不能当作当前池数。
  int64_t get_pool_max() const {
    return pool_max;
  }
  // 只读遍历本版各池的放置参数。
  const mempool::osdmap::map<int64_t,pg_pool_t>& get_pools() const {
    return pools;
  }
  // 返回可写池表，直接修改不会自动同步名称索引或变更版本。
  mempool::osdmap::map<int64_t,pg_pool_t>& get_pools() {
    return pools;
  }
  // 向结果集合追加直接引用指定 CRUSH 规则的池。
  void get_pool_ids_by_rule(int rule_id, std::set<int64_t> *pool_ids) const;
  // 根据设备可能参与的规则反查池，命中并不证明当前有 PG 落在该设备上。
  void get_pool_ids_by_osd(CephContext *cct,
                           int osd,
                           std::set<int64_t> *pool_ids) const;
  // 按已登记的池编号借用名称。
  const std::string& get_pool_name(int64_t p) const {
    auto i = pool_name.find(p);
    // 名称缺失会触发断言，调用方需保证该池已有名称记录。
    ceph_assert(i != pool_name.end());
    return i->second;
  }
  // 借用按编号排列的池名表。
  const mempool::osdmap::map<int64_t,std::string>& get_pool_names() const {
    return pool_name;
  }
  // 仅判断池记录存在，不检查具体 PG 是否越界。
  bool have_pg_pool(int64_t p) const {
    return pools.count(p);
  }
  /// true if pool is current target, covering in-progress and complete migration
  // 迁移中和迁移完成的当前目标都由原始源池标记识别。
  bool is_pool_migration_target(int64_t pid) const {
    const pg_pool_t *p = get_pg_pool(pid);
    // 池已删除时直接返回假，避免解引用空指针。
    return p && p->migration_root.has_value();
  }
  /// gets original root source pool from the current target
  // 只接受带根记录的当前目标，源占位池需走下方的链查询。
  int64_t get_pool_migration_root_from_target(int64_t pid) const {
    const pg_pool_t *p = get_pg_pool(pid);
    // 缺池或未记录迁移根时统一返回负一。
    return (p && p->migration_root) ? *p->migration_root : -1;
  }
  /// gets original root source pool from any pool in the chain
  // 从当前目标或源占位池解析整条迁移链最早的源池。
  int64_t get_pool_migration_root(int64_t pid) const {
    const pg_pool_t *p = get_pg_pool(pid);
    // 本版已找不到入口池时无法追溯。
    if (!p)
      return -1;
    // 当前目标直接提供根编号，优先使用本地记录。
    if (p->migration_root) // this is current target, get root
      return *p->migration_root;
    // 源占位记录指向当前目标，只需再查一次池表。
    if (p->migration_target) { // this is a source stub, get root from our target
      const pg_pool_t *tip = get_pg_pool(*p->migration_target);
      // 目标仍存在且记录了根编号时才可返回。
      if (tip && tip->migration_root)
        return *tip->migration_root;
    }
    // 普通池或不完整的迁移关系都没有可返回的根。
    return -1;
  }

  // 在本图中查池，返回的指针借用容器中的记录。
  const pg_pool_t* get_pg_pool(int64_t p) const {
    auto i = pools.find(p);
    // 命中时直接取现有值的地址，不会创建新池。
    if (i != pools.end())
      return &i->second;
    // 缺池返回空指针，让处理旧请求的路径自行决定如何收尾。
    return NULL;
  }
  // 只要求池存在即可取布局宽度，不校验具体 PG 编号。
  unsigned get_pg_size(pg_t pg) const {
    auto p = pools.find(pg.pool());
    // 池缺失会断言，不能把此函数当作带错误码的查询。
    ceph_assert(p != pools.end());
    return p->second.get_size();
  }
  // 依据所属池区分副本与纠删码布局。
  int get_pg_type(pg_t pg) const {
    auto p = pools.find(pg.pool());
    // 调用方须先排除已删除的池。
    ceph_assert(p != pools.end());
    return p->second.get_type();
  }
  // 已知池号时可直接查询规则，无须构造 PG。
  int get_pool_crush_rule(int64_t pool_id) const {
    auto pool = get_pg_pool(pool_id);
    // 查不到池时保留 -ENOENT 给调用方。
    if (!pool)
      return -ENOENT;
    // 成功时返回池配置的规则编号。
    return pool->get_crush_rule();
  }


  // 将对象的原始哈希归并到本版有效的实际 PG 编号。
  pg_t raw_pg_to_pg(pg_t pg) const {
    auto p = pools.find(pg.pool());
    // 需要已存在的池来提供当前 PG 数和掩码。
    ceph_assert(p != pools.end());
    // 按 pg_num 做稳定归并，CRUSH 放置种子另按 pgp_num 生成。
    return p->second.raw_pg_to_pg(pg);
  }

  // pg -> acting primary osd
  // 仅查询最终服务主 OSD，未选出时返回负一。
  int get_pg_acting_primary(pg_t pg) const {
    int primary = -1;
    // 只保留 acting 主输出，仍会考虑临时主覆盖。
    _pg_to_up_acting_osds(pg, nullptr, nullptr, nullptr, &primary);
    return primary;
  }

  /*
   * check whether an spg_t maps to a particular osd
   */
  // 按实际 PG 严格检查范围，指定分片在 up 或 acting 任一组属于该设备即可。
  bool is_up_acting_osd_shard(spg_t pg, int osd) const;

  // 旧算法只按设备号找首个位置，纠删码池同号多槽时可能误判。
  static int calc_pg_role_broken(int osd, const std::vector<int>& acting, int nrep=0);
  // 无分片号时按设备查找，有分片号时同时校验位置与设备，未匹配返回负一。
  static int calc_pg_role(pg_shard_t who, const std::vector<int>& acting);
  // 旧判断还比较主设备首次出现的位置，因此也受同号多分片歧义影响。
  static bool primary_changed_broken(
    int oldprimary,
    const std::vector<int> &oldacting,
    int newprimary,
    const std::vector<int> &newacting);
  
  /* rank is -1 (stray), 0 (primary), 1,2,3,... (replica) */
  // 返回指定设备和分片在 acting 中的位置，固定分片布局不能只靠位置零推断主角色。
  int get_pg_acting_role(spg_t pg, int osd) const;

  // 仅当原组包含待迁出设备且规则能给出不同的候选组时才返回成功。
  bool try_pg_upmap(
    CephContext *cct,
    pg_t pg,                       ///< pg to potentially remap
    const std::set<int>& overfull,      ///< osds we'd want to evacuate
    const std::vector<int>& underfull,  ///< osds to move to, in order of preference
    const std::vector<int>& more_underfull,  ///< less full osds to move to, in order of preference
    std::vector<int> *orig,
    std::vector<int> *out);             ///< resulting alternative mapping

  // 读均衡策略决定如何估算每台设备应承担的主 PG 数。
  enum rb_policy {
    // 按已有 PG 数、复制宽度和主亲和性分配。
    RB_SIMPLE = 0,
    // 用读写占比估算主副本与其他副本的负载差。
    RB_OSDSIZEOPT
  };

  // 在临时地图试调主位置，稳定评分未改善时从待提交增量撤回本轮试调。
  int balance_primaries(
    CephContext *cct,
    int64_t pid,
    Incremental *pending_inc,
    OSDMap& tmp_osd_map,
    const std::optional<rb_policy>& rbp = std::nullopt) const;

  // 为指定池登记撤销已有主位置覆盖的变更。
  void rm_all_upmap_prims(
    CephContext *cct,
    Incremental *pending_inc,
    uint64_t pid) const; // per pool
  // 将主位置覆盖的清理范围扩至全部池。
  void rm_all_upmap_prims(
    CephContext *cct,
    OSDMap::Incremental *pending_inc) const; // total

  // 按策略分派目标分布计算，省略策略时使用简单算法，未知策略返回 -EINVAL。
  int calc_desired_primary_distribution(
    CephContext *cct,
    int64_t pid, // pool id
    const std::vector<uint64_t> &osds,
    std::map<uint64_t, float>& desired_primary_distribution, // vector of osd ids
    const std::optional<rb_policy>& rbp = std::nullopt) const;

  // 用各设备持有的 PG 数和亲和性求相对份额，再缩放到全池 PG 总数。
  int calc_desired_primary_distribution_simple(
    CephContext *cct,
    int64_t pid, // pool id
    const std::vector<uint64_t> &osds,
    std::map<uint64_t, float>& desired_primary_distribution /* vector of osd ids */) const;

  // 根据副本负载推导主位置配额，副本不完整时拒绝估算。
  int calc_desired_primary_distribution_osdsize_opt(
    CephContext *cct,
    int64_t pid, // pool id
    const std::vector<uint64_t> &osds,
    std::map<uint64_t, float>& desired_primary_distribution /* vector of osd ids */) const;

  // 先扣除固定主副本和从副本的开销，写占比达到百分之百时只返回已固定的主数量。
  float calc_desired_prims_for_osdsizeopt(int npgs, int forced_primaries, int forced_secondaries,
                                          int iops_per_osd, int write_ratio) const;

  // 按 PG 数偏差迭代调整逐项覆盖，池集合为空时不限制池，结果写入待提交增量。
  int calc_pg_upmaps(
    CephContext *cct,
    uint32_t max_deviation, ///< max deviation from target (value >= 1)
    int max_iterations,  ///< max iterations to run
    const std::set<int64_t>& pools,        ///< [optional] restrict to pool
    Incremental *pending_inc,
    std::random_device::result_type *p_seed = nullptr  ///< [optional] for regression tests
    );

  // 按 up 组反查每台设备承载的 PG，可另收集目标主和实际主两份索引。
  std::map<uint64_t,std::set<pg_t>> get_pgs_by_osd(
    CephContext *cct,
    int64_t pid,
    std::map<uint64_t, std::set<pg_t>> *p_primaries_by_osd = nullptr,
    std::map<uint64_t, std::set<pg_t>> *p_acting_primaries_by_osd = nullptr
  ) const; // used in calc_desired_primary_distribution()

private: // Bunch of internal functions used only by calc_pg_upmaps (result of code refactoring)

  // 将规则权重乘以设备当前的相对权重，累加非零结果并返回总和。
  float get_osds_weight(
    CephContext *cct,
    const OSDMap& tmp_osd_map,
    int64_t pid,
    std::map<int,float>& osds_weight
  ) const;

  // 汇总选中池的 PG 分布和有效权重，为计算目标份额准备基数。
  float build_pool_pgs_info (
    CephContext *cct,
    const std::set<int64_t>& pools,        ///< [optional] restrict to pool
    const OSDMap& tmp_osd_map,
    int& total_pgs,
    std::map<int, std::set<pg_t>>& pgs_by_osd,
    std::map<int,float>& osds_weight
  );  // return total weight of all OSDs

  // 计算实际数量与目标数量之差，按权重累加相对偏差平方并返回最大绝对偏差。
  float calc_deviations (
    CephContext *cct,
    const std::map<int,std::set<pg_t>>& pgs_by_osd,
    const std::map<int,float>& osd_weight,
    float pgs_per_weight,
    std::map<int,float>& osd_deviation,
    std::multimap<float,int>& deviation_osd,
    double& bal_score
  );  // return current max deviation

  // 按偏差正负和是否超过门槛划分迁出与接收候选，优先考虑偏离最大者。
  void fill_overfull_underfull (
    CephContext *cct,
    const std::multimap<float,int>& deviation_osd,
    int max_deviation,
    std::set<int>& overfull,
    std::set<int>& more_overfull,
    std::vector<int>& underfull,
    std::vector<int>& more_underfull
  );

  // 同步更新下一轮使用的临时地图和对外增量，返回撤销与新增的条目总数。
  int pack_upmap_results(
    CephContext *cct,
    const std::set<pg_t>& to_unmap,
    const std::map<pg_t, mempool::osdmap::vector<std::pair<int, int>>>& to_upmap,
    OSDMap& tmp_osd_map,
    OSDMap::Incremental *pending_inc
  );
  
  // 为打乱候选顺序创建随机引擎，未传种子时取随机源。
  std::default_random_engine get_random_engine(
    CephContext *cct,
    std::random_device::result_type *p_seed
  );

  // 若撤销迁入能缩小源与目标的偏差，就将 PG 退回原设备并保留其他替换对。
  bool try_drop_remap_overfull(
    CephContext *cct,
    const std::vector<pg_t>& pgs,
    const OSDMap& tmp_osd_map,
    int osd,
    std::map<int,std::set<pg_t>>& temp_pgs_by_osd,
    std::set<pg_t>& to_unmap,
    std::map<pg_t, mempool::osdmap::vector<std::pair<int32_t,int32_t>>>& to_upmap,
    const std::map<int,float>& osd_deviation
  );

// 每个候选携带一个 PG 及其现有的整组替换对。
typedef std::vector<std::pair<pg_t, mempool::osdmap::vector<std::pair<int, int>>>>
  candidates_t;
// 按原设备编号索引候选，便于缺少 PG 的设备查找可撤销的迁出。
typedef std::map<int, candidates_t> candidates_by_osd_t;

// 尝试撤销从缺载设备迁出的替换，若没有剩余替换则登记删除整项。
bool try_drop_remap_underfull(
    CephContext *cct,
    const candidates_t& candidates,
    int osd,
    std::map<int,std::set<pg_t>>& temp_pgs_by_osd,
    std::set<pg_t>& to_unmap,
    std::map<pg_t, mempool::osdmap::vector<std::pair<int32_t,int32_t>>>& to_upmap
  );

  // 记录已用的源和目标，更新模拟分布并将新替换对并入该 PG 的计划。
  void add_remap_pair(
    CephContext *cct,
    int orig,
    int out, 
    pg_t pg,
    size_t pg_pool_size,
    int osd,
    std::set<int>& existing,
    std::map<int,std::set<pg_t>>& temp_pgs_by_osd,
    mempool::osdmap::vector<std::pair<int32_t,int32_t>> new_upmap_items,
    std::map<pg_t, mempool::osdmap::vector<std::pair<int32_t,int32_t>>>& to_upmap
  );

  // 排除未发生变化或端点已占用的位置，选源设备正偏差最大者，找不到返回负一。
  int find_best_remap (
    CephContext *cct,
    const std::vector<int>& orig,
    const std::vector<int>& out,
    const std::set<int>& existing,
    const std::map<int,float> osd_deviation
  );

  // 略过指定 PG 和范围外的池，按源设备整理已有覆盖，激进模式先打乱顺序。
  candidates_by_osd_t build_candidates_by_osd(
    CephContext *cct,
    const OSDMap& tmp_osd_map,
    const std::set<pg_t> to_skip,
    const std::set<int64_t>& only_pools,
    bool aggressive,
    std::random_device::result_type *p_seed
  );

public:
  // 评分类型决定比较主 PG 数还是按读写比例估算的负载。
  typedef enum {
    // 公平模式按主数量相对于均值的偏离评分。
    RBS_FAIR = 0,
    // 容量感知模式比较最忙设备的估计负载与平均值。
    RBS_SIZE_OPTIMAL,
  } read_balance_score_t;

  // 试调前后比较稳定评分，另存实际服务组的评分以区分临时影响。
  typedef struct {
    // 标明当前结果采用的评分算法。
    read_balance_score_t score_type;
    // 记录参与计算的非零主亲和性的平均值。
    float pa_avg;
    // 保存按权重累加的主亲和性总量。
    float pa_weighted;
    // 除以总权重后得到加权平均亲和性。
    float pa_weighted_avg;
    // 公平模式下用最大目标主数量除以平均数量。
    float raw_score;
    // 考虑可当主的设备数和整数分配限制后得到理论最优比值。
    float optimal_score;  	// based on primary_affinity values
    // 调整后的稳定评分用于决定是否保留试调结果。
    float adjusted_score; 	// based on raw_score and pa_avg 1 is optimal
    // 以实际主分布计算的原始评分可能受临时覆盖影响。
    float acting_raw_score;   // based on active_primaries (temporary)
    // 调整后的实际评分反映当前服务分布。
    float acting_adj_score;   // based on raw_active_score and pa_avg 1 is optimal
    // 在按负载评分时记录目标布局中最忙的设备。
    int64_t max_osd;
    // 目标主每个按一百分计，其他副本按写百分比计，保存最高总负载。
    int64_t max_osd_load;
    // 最忙目标设备承载的 PG 总数。
    int64_t max_osd_pgs;
    // 其中由该设备担任目标主的 PG 数。
    int64_t max_osd_prims;
    // 改用实际主分布后负载最高的设备编号。
    int64_t max_acting_osd;
    // 以实际主数和各设备持有的 PG 数估算出的峰值。
    int64_t max_acting_osd_load;
    // 实际负载峰值设备在目标组中承载的 PG 数。
    int64_t max_acting_osd_pgs;
    // 峰值设备实际担任主的 PG 数。
    int64_t max_acting_osd_prims;
    // 保存平均负载的整数部分，计算评分时仍用浮点均值。
    int64_t avg_osd_load;
    // 非空时可能是错误或警告，试调路径会检查该字段。
    std::string  err_msg;
  } read_balance_info_t;
  //
  // This function calculates scores about the cluster read balance state
  // p_rb_info->acting_adj_score is the current read balance score (acting)
  // p_rb_info->adjusted_score is the stable read balance score 
  // Return value of 0 is OK, negative means an error (may happen with
  // some arifically generated osamap files)
  //
  // 为副本池计算读均衡评分，配置读比例时使用负载模型，否则采用公平模式。
  int calc_read_balance_score(
    CephContext *cct,
    int64_t pool_id,
    read_balance_info_t *p_rb_info) const;

private:
  // 按主亲和性与主数量统计公平模式所需的分布。
  int calc_rbs_fair(
    CephContext *cct,
    int64_t pool_id,
    const pg_pool_t *pgpool,
    read_balance_info_t &rb_info) const;

  // 基于读百分比估算负载，成员不齐或比例无效时返回 -EINVAL。
  int calc_rbs_size_optimal(
    CephContext *cct,
    int64_t pool_id,
    const pg_pool_t *pgpool,
    read_balance_info_t &p_rb_info) const;

  // 将评分保留两位小数，恰好居中时向远离零的方向取整。
  float rbi_round(float f) const {
    return (f > 0.0) ? floor(f * 100 + 0.5) / 100 : ceil(f * 100 - 0.5) / 100;
  }

  // 返回首个 acting 中没有非零亲和性成员的 PG 序号，全部通过时返回负一。
  int64_t has_zero_pa_pgs(
    CephContext *cct,
    int64_t pool_id) const;

  // 重置主数量评分、峰值记录与错误信息，供下一次计算使用。
  void zero_rbi(
    read_balance_info_t &rbi
  ) const;

  // 从汇总的权重与主数量计算两组评分，检查亲和性是否足以支撑有效比较。
  int set_rbi_fair(
    CephContext *cct,
    read_balance_info_t &rbi,
    int64_t pool_id,
    float total_w_pa,
    float pa_sum,
    int osd_pa_count,
    float total_osd_weight,
    uint num_pgs,
    uint max_prims_per_osd,
    uint max_acting_prims_per_osd,
    float avg_prims_per_osd,
    bool prim_on_zero_pa,
    bool acting_on_zero_pa,
    float max_osd_score) const;

public:
  // 委托 CRUSH 枚举命名桶下的叶设备并返回查询状态。
  int get_osds_by_bucket_name(const std::string &name, std::set<int> *osds) const;

  // 整组、逐项和主位置覆盖任一存在即命中，不查询两种临时表。
  bool have_pg_upmaps(pg_t pg) const {
    return pg_upmap.count(pg) ||
      pg_upmap_items.count(pg) || pg_upmap_primaries.count(pg);
  }

  // 检查缺失分片所在设备是否有满标志，调用方须提供有效槽位。
  bool check_full(const std::set<pg_shard_t> &missing_on) const {
    // 只遍历本次缺失涉及的分片，其他设备的容量不影响结果。
    for (auto shard : missing_on) {
      // 任一目标已满即提前返回，不把接近满或回填满当作满。
      if (get_state(shard.osd) & CEPH_OSD_FULL)
	return true;
    }
    // 空集合或全部未满均返回假。
    return false;
  }

  /*
   * handy helpers to build simple maps...
   */
  /**
   * Build an OSD map suitable for basic usage. If **num_osd** is >= 0
   * it will be initialized with the specified number of OSDs in a
   * single host. If **num_osd** is < 0 the layout of the OSD map will 
   * be built by reading the content of the configuration file.
   *
   * @param cct [in] in core ceph context 
   * @param e [in] initial epoch
   * @param fsid [in] id of the cluster
   * @param num_osd [in] number of OSDs if >= 0 or read from conf if < 0
   * @return **0** on success, negative errno on error.
   */
private:
  // 从初始版本和集群标识建立设备表、CRUSH 与默认编码配置，配置解析失败时返回错误码。
  int build_simple_optioned(CephContext *cct, epoch_t e, uuid_d &fsid,
			    int num_osd, int pg_bits, int pgp_bits,
			    bool default_pool);
public:
  // 监视器没有预置地图时以零设备创建初始拓扑，随后另行设为第一版。
  int build_simple(CephContext *cct, epoch_t e, uuid_d &fsid,
		   int num_osd) {
    // 关闭默认池创建，两个 PG 位移参数在这条路径上不参与建池。
    return build_simple_optioned(cct, e, fsid, num_osd, 0, 0, false);
  }
  int build_simple_with_pool(CephContext *cct, epoch_t e, uuid_d &fsid,
			     int num_osd, int pg_bits, int pgp_bits) {
    return build_simple_optioned(cct, e, fsid, num_osd,
				 pg_bits, pgp_bits, true);
  }
  // 登记从设备到根的默认层级并返回根类型编号。
  static int _build_crush_types(CrushWrapper& crush);
  // 在默认根下按编号放置同一主机的设备，零设备时仍建立根和副本规则。
  static int build_simple_crush_map(CephContext *cct, CrushWrapper& crush,
				    int num_osd, std::ostream *ss);
  // 设备数为负时按配置中的设备段构造拓扑。
  static int build_simple_crush_map_from_conf(CephContext *cct,
					      CrushWrapper& crush,
					      std::ostream *ss);
  // 按默认故障域生成副本规则，不隐式增加客户端的纠删码规则能力要求。
  static int build_simple_crush_rules(
    CephContext *cct, CrushWrapper& crush,
    const std::string& root,
    std::ostream *ss);

  // 检查是否仍有池依赖该规则，删除规则前可据此判断。
  bool crush_rule_in_use(int rule_id) const;

  // 逐池核对候选拓扑中的规则存在性和池类型兼容性，失败写出原因并返回 -EINVAL。
  int validate_crush_rules(CrushWrapper *crush, std::ostream *ss) const;

  // 同时撤销临时成员与临时主，保留 CRUSH 之后的三类 upmap。
  void clear_temp() {
    // 释放临时成员索引及其编码存储。
    pg_temp->clear();
    // 独立清除临时主，避免成员恢复后仍沿用旧主。
    primary_temp->clear();
  }

private:
  void print_osd_line(int cur, std::ostream *out, ceph::Formatter *f) const;
public:
  void print(CephContext *cct, std::ostream& out) const;
  void print_osd(int id, std::ostream& out) const;
  void print_osds(std::ostream& out) const;
  /// flat: list every pool in id order with no migration grouping; overrides show_all
  void print_pools(CephContext *cct, std::ostream& out,
                   bool show_rule_names = false, bool show_all = false,
                   bool flat = false) const;
  void print_summary(ceph::Formatter *f, std::ostream& out,
		     const std::string& prefix, bool extra=false) const;
  void print_oneline_summary(std::ostream& out) const;

  enum {
    DUMP_IN = 1,         // only 'in' osds
    DUMP_OUT = 2,        // only 'out' osds
    DUMP_UP = 4,         // only 'up' osds
    DUMP_DOWN = 8,       // only 'down' osds
    DUMP_DESTROYED = 16, // only 'destroyed' osds
  };
  void print_tree(ceph::Formatter *f, std::ostream *out,
		  unsigned dump_flags=0, std::string bucket="") const;

  int summarize_mapping_stats(
    OSDMap *newmap,
    const std::set<int64_t> *pools,
    std::string *out,
    ceph::Formatter *f) const;

  std::string get_flag_string() const;
  static std::string get_flag_string(unsigned flags);
  static void dump_erasure_code_profiles(
    const mempool::osdmap::map<std::string,std::map<std::string,std::string> > &profiles,
    ceph::Formatter *f);
  void dump(ceph::Formatter *f, CephContext *cct = nullptr,
	    bool with_read_balance = true) const;
  void dump_osd(int id, ceph::Formatter *f) const;
  void dump_osds(ceph::Formatter *f) const;
  void dump_pool(CephContext *cct, int64_t pid, const pg_pool_t &pdata, ceph::Formatter *f,
		 bool with_read_balance) const;
  void dump_read_balance_score(CephContext *cct, int64_t pid, const pg_pool_t &pdata, ceph::Formatter *f) const;
  static std::list<OSDMap> generate_test_instances();
  // 查询最近一次增量是否新增过地址或网段封禁，单纯删除不会置位。
  bool check_new_blocklist_entries() const { return new_blocklist_entries; }

  void check_health(CephContext *cct, health_check_map_t *checks) const;

  int parse_osd_id_list(const std::vector<std::string>& ls,
			std::set<int> *out,
			std::ostream *ss) const;

  // 副本池以副本数估算原始空间倍率，纠删码池按总分片与数据分片之比再乘区域数，缺少参数时返回零。
  float pool_raw_used_rate(int64_t poolid) const;
  std::optional<std::string> pending_require_osd_release() const;

};
WRITE_CLASS_ENCODER_FEATURES(OSDMap)
WRITE_CLASS_ENCODER_FEATURES(OSDMap::Incremental)

// 编译期校验待查的特性掩码属于影响地图编码的集合。
#define HAVE_SIGNIFICANT_FEATURE(x, name) \
(OSDMap::have_significant_feature<CEPH_FEATUREMASK_##name>(x))

// OSDMapRef 持有只读地图，Crimson 用跨核引用封装本地指针，普通路径共享同一只读实例。
#ifdef WITH_CRIMSON
#include "crimson/common/local_shared_foreign_ptr.h"
using LocalOSDMapRef = boost::local_shared_ptr<const OSDMap>;
using OSDMapRef = crimson::local_shared_foreign_ptr<LocalOSDMapRef>;
#else
using OSDMapRef = std::shared_ptr<const OSDMap>;
#endif


inline std::ostream& operator<<(std::ostream& out, const OSDMap& m) {
  m.print_oneline_summary(out);
  return out;
}

class PGMap;

void print_osd_utilization(const OSDMap& osdmap,
                           const PGMap& pgmap,
                           std::ostream& out,
                           ceph::Formatter *f,
                           bool tree,
                           const std::string& filter);

#endif
