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

#ifndef CEPH_MDSMAP_H
#define CEPH_MDSMAP_H

#include <algorithm>
#include <bitset>
#include <map>
#include <set>
#include <string>
#include <ranges>
#include <string_view>
#include <vector>

#include <errno.h>

#include "include/types.h"
#include "include/ceph_features.h"
#include "include/cephfs/types.h" // for mds_gid_t, mds_rank_t, MAX_MDS
#include "include/health.h"
#include "include/CompatSet.h"
#include "include/common_fwd.h"

#include "common/Clock.h"
#include "common/ceph_releases.h"
#include "common/config.h"

#include "mds/mdstypes.h" // feature_bitset_t

namespace ceph { class Formatter; }

// 基础格式是旧图缺少兼容集时仍要求识别的唯一特性。
static inline const auto MDS_FEATURE_INCOMPAT_BASE = CompatSet::Feature(1, "base v0.20");
// 客户端可写区间随元数据保存，接管者需能解释这些范围。
static inline const auto MDS_FEATURE_INCOMPAT_CLIENTRANGES = CompatSet::Feature(2, "client writeable ranges");
// 目录可携带供新文件继承的默认布局。
static inline const auto MDS_FEATURE_INCOMPAT_FILELAYOUT = CompatSet::Feature(3, "default file layouts on dirs");
// 目录 inode 可独立存入对象，读取方要识别该存放方式。
static inline const auto MDS_FEATURE_INCOMPAT_DIRINODE = CompatSet::Feature(4, "dir inode in separate object");
// 元数据结构带版本信息，解码方需理解版本边界。
static inline const auto MDS_FEATURE_INCOMPAT_ENCODING = CompatSet::Feature(5, "mds uses versioned encoding");
// 目录分片条目使用对象的 OMAP 存储。
static inline const auto MDS_FEATURE_INCOMPAT_OMAPDIRFRAG = CompatSet::Feature(6, "dirfrag is stored in omap");
// 能解释内联数据与当前是否允许写入内联数据分开记录。
static inline const auto MDS_FEATURE_INCOMPAT_INLINE = CompatSet::Feature(7, "mds uses inline data");
// 该格式不再依赖旧的锚点表。
static inline const auto MDS_FEATURE_INCOMPAT_NOANCHOR = CompatSet::Feature(8, "no anchor table");
// 文件布局使用第二版表示。
static inline const auto MDS_FEATURE_INCOMPAT_FILE_LAYOUT_V2 = CompatSet::Feature(9, "file layout v2");
// 快照域使用第二版格式，与是否准许新建快照分开判断。
static inline const auto MDS_FEATURE_INCOMPAT_SNAPREALM_V2 = CompatSet::Feature(10, "snaprealm v2");
// 日志读取方须识别次级日志段。
static inline const auto MDS_FEATURE_INCOMPAT_MINORLOGSEGMENTS = CompatSet::Feature(11, "minor log segments");
// 子卷静默能力参与兼容检查，实际参与者另由静默数据库成员表指定。
static inline const auto MDS_FEATURE_INCOMPAT_QUIESCE_SUBVOLUMES = CompatSet::Feature(12, "quiesce subvolumes");

// 未另行指定名称时采用单文件系统的默认名。
#define MDS_FS_NAME_DEFAULT "cephfs"

/*
 * Maximum size of xattrs the MDS can handle per inode by default.  This
 * includes the attribute name and 4+4 bytes for the key/value sizes.
 */
// 每个 inode 的扩展属性默认预算为 65536 字节，含键名及长度开销。
#define MDS_MAX_XATTR_SIZE (1<<16) /* 64K */

class health_check_map_t;

// 一份图描述一个文件系统在给定版本的逻辑秩、进程归属和服务策略。
class MDSMap {
public:
  /* These states are the union of the set of possible states of an MDS daemon,
   * and the set of possible states of an MDS rank. See
   * doc/cephfs/mds-states.rst for state descriptions and a visual state diagram, and
   * doc/cephfs/mds-state-diagram.dot to update the diagram.
   */
  // 守护进程状态与秩状态共用编码，恢复阶段的数值顺序还用于范围判断。
  typedef enum {
    // States of an MDS daemon not currently holding a rank
    // ====================================================
    // 查不到当前实例时以空状态返回，具体原因要查各秩集合。
    STATE_NULL     =   CEPH_MDS_STATE_NULL,                                  // null value for fns returning this type.
    // 初次通告尚未取得监视器分配的角色。
    STATE_BOOT     =   CEPH_MDS_STATE_BOOT,                // up, boot announcement.  destiny unknown.
    // 空闲备用进程等待分配，通常由外层 FSMap 管理。
    STATE_STANDBY  =   CEPH_MDS_STATE_STANDBY,             // up, idle.  waiting for assignment by monitor.

    // States of an MDS rank, and of any MDS daemon holding that rank
    // ==============================================================
    // 跟随者与主实例可同秩，只有主实例占据 up 映射。
    STATE_STANDBY_REPLAY = CEPH_MDS_STATE_STANDBY_REPLAY,  // up, replaying active node, ready to take over and not serving clients. Note: Up to two MDS hold the rank being replayed.
    // 正常退出后仍保留该秩曾初始化的事实，供再次启动时判断。
    STATE_STOPPED  =   CEPH_MDS_STATE_STOPPED,        // down, once existed, but no subtrees. empty log.  may not be held by a daemon.

    // 首次分配需要新建日志等持久状态。
    STATE_CREATING  =  CEPH_MDS_STATE_CREATING,       // up, creating MDS instance (new journal, idalloc..).
    // 从正常停止恢复时沿用已初始化的元数据。
    STATE_STARTING  =  CEPH_MDS_STATE_STARTING,       // up, starting prior stopped MDS instance.

    // 故障接管先重放日志，开始前需确认旧实例的隔离版本已到达。
    STATE_REPLAY    =  CEPH_MDS_STATE_REPLAY,         // up, starting prior failed instance. scanning journal.
    // 与其他秩核对未决操作，消除目录导入等操作的归属歧义。
    STATE_RESOLVE   =  CEPH_MDS_STATE_RESOLVE,        // up, disambiguating distributed operations (import, rename, etc.)
    // 等待客户端重新建立会话并报告持有的能力。
    STATE_RECONNECT =  CEPH_MDS_STATE_RECONNECT,      // up, reconnect to clients
    // 与其他秩重建分布式缓存关系。
    STATE_REJOIN    =  CEPH_MDS_STATE_REJOIN,         // up, replayed journal, rejoining distributed cache
    // 处理客户端重发的请求，此时仍计入降级区间。
    STATE_CLIENTREPLAY = CEPH_MDS_STATE_CLIENTREPLAY, // up, active
    // 正常服务的实例可被监视器选入静默数据库成员表。
    STATE_ACTIVE =     CEPH_MDS_STATE_ACTIVE,         // up, active
    // 退出前仍参与恢复协作，并逐步导出所管子树。
    STATE_STOPPING  =  CEPH_MDS_STATE_STOPPING,       // up, exporting metadata (-> standby or out)
    // 表示秩不存在，按秩查不到 up 项时查询接口实际返回空状态。
    STATE_DNE       =  CEPH_MDS_STATE_DNE,             // down, rank does not exist

    // State which a daemon may send to MDSMonitor in its beacon
    // to indicate that offline repair is required.  Daemon must stop
    // immediately after indicating this state.
    // 进程通告需要离线修复，图中另用 damaged 保存受影响的秩。
    STATE_DAMAGED   = CEPH_MDS_STATE_DAMAGED

    /*
     * In addition to explicit states, an MDS rank implicitly in state:
     *  - STOPPED if it is not currently associated with an MDS daemon gid but it
     *    is in MDSMap::stopped
     *  - FAILED if it is not currently associated with an MDS daemon gid but it
     *    is in MDSMap::failed
     *  - DNE if it is not currently associated with an MDS daemon gid and it is
     *    missing from both MDSMap::failed and MDSMap::stopped
     */
  } DaemonState;

  // 挂载要求有可用服务时，客户端按这三种结果决定下一步。
  typedef enum
  {
    // 可以继续尝试挂载，其他会话限制仍可能拒绝连接。
    AVAILABLE = 0,
    // 尚无有效图时等待监视器更新再判断。
    TRANSIENT_UNAVAILABLE = 1,
    // 当前图不足以预期自动恢复，要求立即可用的挂载会报错。
    STUCK_UNAVAILABLE = 2

  } availability_t;

  // 每条记录绑定一个进程全局标识，同一秩可能另外有跟随者记录。
  struct mds_info_t {
    // 进程标志独立于文件系统范围的策略位。
    enum mds_flags : uint64_t {
      // 监视器自动替换路径跳过冻结的进程，与目录冻结无关。
      FROZEN = 1 << 0,
    };

    // 新记录默认为未分配秩的备用进程。
    mds_info_t() = default;

    // 非零时间戳表示已被标记为迟滞，查询时不重新计算超时。
    bool laggy() const { return !(laggy_since == utime_t()); }
    // 清空起始时间即可撤销迟滞标记。
    void clear_laggy() { laggy_since = utime_t(); }

    // 单实例从日志重放到客户端重放都算降级，含两端。
    bool is_degraded() const {
      return STATE_REPLAY <= state && state <= STATE_CLIENTREPLAY;
    }

    // 设置冻结位时保留其他进程标记。
    void freeze() { flags |= mds_flags::FROZEN; }
    // 只解除自动替换路径检查的冻结位。
    void unfreeze() { flags &= ~mds_flags::FROZEN; }
    // 供监视器检查是否应跳过此实例。
    bool is_frozen() const { return flags&mds_flags::FROZEN; }

    // 借用记录内的地址向量，记录失效后不能继续引用。
    const entity_addrvec_t& get_addrs() const {
      return addrs;
    }

    // 按接收方协商的消息特性选择单条记录的编码布局。
    void encode(ceph::buffer::list& bl, uint64_t features) const {
      // 不支持 MDSENC 的接收方只读旧式固定字段序列。
      if ((features & CEPH_FEATURE_MDSENC) == 0 ) encode_unversioned(bl);
      // 新布局还需按对端能力选择地址表示。
      else encode_versioned(bl, features);
    }
    // 从当前位置读取一条记录，按结构版本补齐兼容信息。
    void decode(ceph::buffer::list::const_iterator& p);
    void dump(ceph::Formatter *f) const;
    void dump(std::ostream&) const;

    // The long form name for use in cluster log messages`
    std::string human_name() const;

    static std::list<mds_info_t> generate_test_instances();

    // 进程全局标识随实例区分，尚未赋值时使用无实例哨兵。
    mds_gid_t global_id = MDS_GID_NONE;
    // 进程名供按名查找，同名重启后仍需用全局标识区分。
    std::string name;
    // 主实例或跟随者对应的逻辑秩，未分配时为空。
    mds_rank_t rank = MDS_RANK_NONE;
    // FSMap 提升实例时写入当时的版本，跨图比较可识别同秩换代。
    int32_t inc = 0;
    // 记录监视器接受的进程阶段。
    MDSMap::DaemonState state = STATE_STANDBY;
    // 与状态通告对应的信标序号，独立于整张图的版本。
    version_t state_seq = 0;
    // 以进程为单位保存可联系地址，换代时可据旧记录断开连接。
    entity_addrvec_t addrs;
    // 保存开始迟滞的时间点，零时间表示未标记。
    utime_t laggy_since;
    // 保存该秩通告的导出目标，不能据此判定某个目录已转移权威。
    std::set<mds_rank_t> export_targets;
    // 指示进程希望加入的文件系统，缺省未指定。
    fs_cluster_id_t join_fscid = FS_CLUSTER_ID_NONE;
    // 实例通告的特性位，计算全体在位实例能力时取交集。
    uint64_t mds_features = 0;
    // 按实例保存冻结等控制位，初始全部关闭。
    uint64_t flags = 0;
    // 该进程宣告的兼容能力，可与文件系统要求分别比较。
    CompatSet compat;
  private:
    // 写带长度和兼容版本的记录，供新对端跳过扩展尾部。
    void encode_versioned(ceph::buffer::list& bl, uint64_t features) const;
    // 写旧版单地址记录，截止到导出目标集合。
    void encode_unversioned(ceph::buffer::list& bl) const;
  };

  // 监视器可直接更新待发布图中的状态。
  friend class MDSMonitor;
  // 文件系统对象管理本图的配置和成员。
  friend class Filesystem;
  // 外层图在提升或移除实例时协调修改多个索引。
  friend class FSMap;

  // 返回本实现能理解的完整特性，供信标和接收图时检查。
  static CompatSet get_compat_set_all();
  // 为 FSMap 的默认要求提供初值，省去内联数据位。
  static CompatSet get_compat_set_default();
  // 无兼容字段的早期图按基础格式解释。
  static CompatSet get_compat_set_base(); // pre v0.20
  // 缺少逐进程兼容字段时沿用旧信标的能力范围。
  static CompatSet get_compat_set_v16_2_4(); // pre-v16.2.5 CompatSet in MDS beacon

  // 默认图尚未收到监视器版本，成员集合为空。
  MDSMap() noexcept;
  // 随图销毁其持有的记录及容器，借出的引用也随之失效。
  ~MDSMap() noexcept;

  // 构造版本最大的空图，使接收者能用它覆盖旧的成员视图。
  static MDSMap create_null_mdsmap();

  // 查询文件系统当前的内联数据策略。
  bool get_inline_data_enabled() const { return inline_data_enabled; }
  // 修改内联开关时不改兼容能力集合。
  void set_inline_data_enabled(bool enabled) { inline_data_enabled = enabled; }

  // 把整秒会话超时转换为时间间隔，亚秒部分为零。
  utime_t get_session_timeout() const {
    return utime_t(session_timeout,0);
  }
  // 以秒记录会话超时阈值。
  void set_session_timeout(uint32_t t) {
    session_timeout = t;
  }

  // 取允许自动关闭会话的时间阈值。
  utime_t get_session_autoclose() const {
    return utime_t(session_autoclose, 0);
  }
  // 按整秒保存自动关闭阈值，与会话超时独立配置。
  void set_session_autoclose(uint32_t t) {
    session_autoclose = t;
  }

  // 返回单文件大小上限，单位为字节。
  uint64_t get_max_filesize() const { return max_file_size; }
  // 用字节数替换文件大小上限。
  void set_max_filesize(uint64_t m) { max_file_size = m; }

  // 读取单个 inode 的扩展属性总预算。
  uint64_t get_max_xattr_size() const { return max_xattr_size; }
  // 按字节设置扩展属性上限，包含编码开销。
  void set_max_xattr_size(uint64_t m) { max_xattr_size = m; }

  // 用旧版最低客户端发行版重建所需特性位集。
  void set_min_compat_client(ceph_release_t version);

  // 将指定编号的特性加入客户端必须满足的条件。
  void add_required_client_feature(size_t bit) {
    required_client_features.insert(bit);
  }
  // 只移除指定编号的要求，保留其余准入条件。
  void remove_required_client_feature(size_t bit) {
    required_client_features.erase(bit);
  }
  // 供服务端读取当前客户端准入要求，引用随图有效。
  const auto& get_required_client_features() const {
    return required_client_features;
  }
  
  // 取文件系统当前策略位，不含进程冻结标记。
  int get_flags() const { return flags; }
  // 掩码中任一位命中即为真。
  bool test_flag(int f) const { return flags & f; }
  // 合并当前开关，历史记录由专用接口另写。
  void set_flag(int f) { flags |= f; }
  // 只清除掩码指向的当前位。
  void clear_flag(int f) { flags &= ~f; }

  // 返回借用名称存储的视图，改名后需重新获取。
  std::string_view get_fs_name() const {return fs_name;}
  // 将传入名称移入图中供后续发布。
  void set_fs_name(std::string new_fs_name) { fs_name = std::move(new_fs_name); }

  // 开放新建快照并记录曾经和显式开启的事实。
  void set_snaps_allowed() {
    // 服务端处理创建请求时检查此当前位。
    set_flag(CEPH_MDSMAP_ALLOW_SNAPS);
    // 两份历史独立保存，后续关闭不抹去它们。
    ever_allowed_features |= CEPH_MDSMAP_ALLOW_SNAPS;
    explicitly_allowed_features |= CEPH_MDSMAP_ALLOW_SNAPS;
  }
  // 仅撤销新建许可，保留历史和已有快照。
  void clear_snaps_allowed() { clear_flag(CEPH_MDSMAP_ALLOW_SNAPS); }
  // 服务端先追上请求所带图版本，再据此决定是否拒绝创建。
  bool allows_snaps() const { return test_flag(CEPH_MDSMAP_ALLOW_SNAPS); }
  // 查询曾经开启的记录，默认策略位本身不会写入历史。
  bool was_snaps_ever_allowed() const { return ever_allowed_features & CEPH_MDSMAP_ALLOW_SNAPS; }

  // 允许监视器安排备用进程跟随主实例重放日志。
  void set_standby_replay_allowed() {
    set_flag(CEPH_MDSMAP_ALLOW_STANDBY_REPLAY);
    // 将本次显式许可写入两份历史位图。
    ever_allowed_features |= CEPH_MDSMAP_ALLOW_STANDBY_REPLAY;
    explicitly_allowed_features |= CEPH_MDSMAP_ALLOW_STANDBY_REPLAY;
  }
  // 撤销后续跟随许可，此处不直接移除跟随者。
  void clear_standby_replay_allowed() { clear_flag(CEPH_MDSMAP_ALLOW_STANDBY_REPLAY); }
  // 检查当前策略是否允许安排跟随者。
  bool allows_standby_replay() const { return test_flag(CEPH_MDSMAP_ALLOW_STANDBY_REPLAY); }
  // 查询历史许可，即使当前已关闭也可能为真。
  bool was_standby_replay_ever_allowed() const { return ever_allowed_features & CEPH_MDSMAP_ALLOW_STANDBY_REPLAY; }

  // 开启自动均衡只改变图中策略，负载迁移由均衡器另行驱动。
  void set_balance_automate() {
    set_flag(CEPH_MDSMAP_BALANCE_AUTOMATE);
    // 自动均衡使用第 8 位，两份八位历史字段均无法保留该位。
    ever_allowed_features |= CEPH_MDSMAP_BALANCE_AUTOMATE;
    explicitly_allowed_features |= CEPH_MDSMAP_BALANCE_AUTOMATE;
  }
  // 关闭当前自动均衡位，不重置秩掩码。
  void clear_balance_automate() { clear_flag(CEPH_MDSMAP_BALANCE_AUTOMATE); }
  // 从较宽的当前标志字段读取自动均衡位。
  bool allows_balance_automate() const { return test_flag(CEPH_MDSMAP_BALANCE_AUTOMATE); }
  // 历史字段仅含第 0 至 7 位，此表达式无法命中第 8 位。
  bool was_balance_automate_ever_allowed() const { return ever_allowed_features & CEPH_MDSMAP_BALANCE_AUTOMATE; }

  // 独立记录多秩快照许可，普通创建许可仍有自己的开关。
  void set_multimds_snaps_allowed() {
    set_flag(CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS);
    // 同时保留多秩许可的曾用和显式启用记录。
    ever_allowed_features |= CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS;
    explicitly_allowed_features |= CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS;
  }
  // 清除多秩许可不影响普通快照位。
  void clear_multimds_snaps_allowed() { clear_flag(CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS); }
  // 只检查当前多秩快照策略。
  bool allows_multimds_snaps() const { return test_flag(CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS); }
  // 禁止加入位为零时允许加入。
  bool joinable() const { return !test_flag(CEPH_MDSMAP_NOT_JOINABLE); }

  // 取监视器发布的图版本，供请求和成员变更比对。
  epoch_t get_epoch() const { return epoch; }
  // 仅递增本地版本号，不负责向其他进程发送图。
  void inc_epoch() { epoch++; }

  // 查询文件系统是否启用，与有无活跃秩分开判断。
  bool get_enabled() const { return enabled; }

  // 借用图中保存的文件系统创建时间。
  const utime_t& get_created() const { return created; }
  // 初始化时将创建和最近修改时间设为同一时刻。
  void set_created(utime_t ct) { modified = created = ct; }
  // 读取此图记录的最近修改时间。
  const utime_t& get_modified() const { return modified; }
  // 更新修改时间时保留原创建时间。
  void set_modified(utime_t mt) { modified = mt; }

  // 读取图中记录的最近故障对应的 MDS 版本。
  epoch_t get_last_failure() const { return last_failure; }
  // 重放前本地 OSDMap 至少要达到该隔离版本。
  epoch_t get_last_failure_osd_epoch() const { return last_failure_osd_epoch; }

  // 读取目标活跃秩数，实际数量在调整期间可不同。
  mds_rank_t get_max_mds() const { return max_mds; }
  // 修改目标数不直接分配或回收进程。
  void set_max_mds(mds_rank_t m) { max_mds = m; }
  // 覆盖目标数前先保存恢复时需要的旧值。
  void set_old_max_mds() { old_max_mds = max_mds; }
  // 取重新上线时可恢复的目标数。
  mds_rank_t get_old_max_mds() const { return old_max_mds; }

  // 返回距离目标还缺多少备用进程，调用方另传空闲备用数。
  mds_rank_t get_standby_count_wanted(mds_rank_t standby_daemon_count) const {
    // 空闲进程数不能使用配置中的负数哨兵。
    ceph_assert(standby_daemon_count >= 0);
    std::set<mds_rank_t> s;
    // 先按秩去重统计本文件系统已有的跟随者。
    get_standby_replay_mds_set(s);
    // 外层空闲备用和本图跟随者分开登记，需相加。
    mds_rank_t standbys_avail = (mds_rank_t)s.size()+standby_daemon_count;
    // 未设置的负目标按零计算，富余时缺口也为零。
    mds_rank_t wanted = std::max(0, standby_count_wanted);
    return wanted > standbys_avail ? wanted - standbys_avail : 0;
  }
  // 记录期望总数，负一表示仍可自动初始化。
  void set_standby_count_wanted(mds_rank_t n) { standby_count_wanted = n; }
  // 备用选择时据此决定是否考虑主机反亲和性。
  bool get_standby_enable_host_anti_affinity() const { return standby_enable_host_anti_affinity; }
  // 修改备用候选的主机选择策略。
  void set_standby_enable_host_anti_affinity(bool b) { standby_enable_host_anti_affinity = b; }
  // 返回是否自动写入了备用目标，供监视器决定是否提议新图。
  bool check_health(mds_rank_t standby_daemon_count);

  // 返回均衡策略对象名的副本。
  const std::string get_balancer() const { return balancer; }
  // 保存均衡器要读取的策略对象名。
  void set_balancer(std::string val) { balancer.assign(val); }

  // 借用最近一次换算的秩位图，最低位对应秩零。
  const max_mds_bitset_t& get_bal_rank_mask_bitset() const;
  // 仅更新配置文本，使用前还需重算位图。
  void set_bal_rank_mask(std::string val);
  // 返回重算时的置位数，未与在线秩求交。
  unsigned get_num_mdss_in_rank_mask_bitset() const { return num_mdss_in_rank_mask_bitset; }
  // 由均衡器调用，同时刷新可选秩及其数量。
  void update_num_mdss_in_rank_mask_bitset();
  // 将十六进制分块追加到位串，失败返回负错误码并写出原因。
  int hex2bin(std::string hex_string, std::string &bin_string, unsigned int max_bits, std::ostream& ss) const;
  // 取原始掩码文本，保留特殊值的写法。
  std::string get_bal_rank_mask() const { return bal_rank_mask; }

  // 限定特殊值检查要识别的类别。
  typedef enum
  {
    // 同时识别全选和全不选。
    BAL_RANK_MASK_TYPE_ANY = 0,
    // 只匹配全选的两种写法。
    BAL_RANK_MASK_TYPE_ALL = 1,
    // 只匹配显式禁用的两种写法。
    BAL_RANK_MASK_TYPE_NONE = 2,
  } bal_rank_mask_type_t;

  // 按字符串精确匹配，普通十六进制值另行解析。
  const bool check_special_bal_rank_mask(std::string val, bal_rank_mask_type_t type) const;

  // 返回负责快照表的逻辑秩，换代后需重新查对应实例。
  mds_rank_t get_tableserver() const { return tableserver; }
  // 取根目录所在的逻辑秩。
  mds_rank_t get_root() const { return root; }

  // 为静默管理器复制同版领导者和成员，远程应答前还需在秩锁下复查领导者是否存在。
  void get_quiesce_db_cluster(mds_gid_t &leader, std::unordered_set<mds_gid_t> &members) const {
    leader = qdb_cluster_leader;
    // 用完整成员集合覆盖调用方旧值，移除已退出实例。
    members = qdb_cluster_members; 
  }

  // 取静默数据库领导者的进程标识，无候选时为空。
  mds_gid_t get_quiesce_db_cluster_leader() const {
    return qdb_cluster_leader;
  }

  // 借用当前成员集合，跨图保存时需复制。
  std::unordered_set<mds_gid_t> const& get_quiesce_db_cluster_members() const
  {
    return qdb_cluster_members;
  }

  // 监视器选好领导者和成员后调用，返回本图是否发生变化。
  bool update_quiesce_db_cluster(mds_gid_t const& leader, std::same_as<std::unordered_set<mds_gid_t>> auto && members) {
    // 集合比较不依赖遍历顺序，领导者也未变时无需更新。
    if (leader == qdb_cluster_leader && members == qdb_cluster_members) {
      return false;
    }

    // 允许没有领导者，有领导者时须能找到其实例记录。
    ceph_assert(leader == MDS_GID_NONE || mds_info.contains(leader));
    // 每个成员都必须在当前图中，活跃资格由上游筛选。
    ceph_assert(std::ranges::all_of(members, [this](auto &m) {return mds_info.contains(m);}));

    // 一起替换领导者和成员，避免留下上一版的成员名单。
    qdb_cluster_leader = leader;
    qdb_cluster_members = members;

    // 让外层知道本次成员更新改变了文件系统记录。
    return true;
  }

  // 借用有序数据池列表，首项有默认池语义。
  const std::vector<int64_t> &get_data_pools() const { return data_pools; }
  // 调用方须先确认列表非空才可取默认池。
  int64_t get_first_data_pool() const { return *data_pools.begin(); }
  // 取存放文件系统元数据的池编号。
  int64_t get_metadata_pool() const { return metadata_pool; }
  // 只在数据池列表中查找给定编号。
  bool is_data_pool(int64_t poolid) const noexcept;

  // 只有启用的文件系统才将数据池和元数据池计作占用。
  bool pool_in_use(int64_t poolid) const {
    return get_enabled() && (is_data_pool(poolid) || metadata_pool == poolid);
  }

  // 按进程标识遍历所有记录，包含跟随者。
  const auto& get_mds_info() const { return mds_info; }
  // 已知进程存在时直接借用其记录。
  const mds_info_t& get_mds_info_gid(mds_gid_t gid) const noexcept;
  // 按秩取当前主实例记录，要求两级索引都有效。
  const mds_info_t& get_mds_info(mds_rank_t m) const noexcept;
  // 按完整进程名查找，未命中返回无实例哨兵。
  mds_gid_t find_mds_gid_by_name(std::string_view s) const;

  // counts
  // 统计已定义的逻辑秩，包含暂时无人接管的秩。
  unsigned get_num_in_mds() const {
    return in.size();
  }
  // 统计已有主实例的秩，恢复中的实例也在内。
  unsigned get_num_up_mds() const {
    return up.size();
  }
  // 从有序集合末端取最大秩，空集合返回无秩哨兵。
  mds_rank_t get_last_in_mds() const {
    auto p = in.rbegin();
    return p == in.rend() ? MDS_RANK_NONE : *p;
  }
  // 统计仍列在故障集合中的秩，损坏秩另计。
  int get_num_failed_mds() const {
    return failed.size();
  }
  // 逐进程统计跟随者，不依赖只登记主实例的映射。
  unsigned get_num_standby_replay_mds() const {
    unsigned num = 0;
    for (auto& i : mds_info) {
      // 只计跟随重放，排除接管后的正式重放。
      if (i.second.state == MDSMap::STATE_STANDBY_REPLAY) {
	++num;
      }
    }
    return num;
  }
  // 返回状态精确匹配的进程数。
  unsigned get_num_mds(int state) const;
  // data pools
  // 向列表末尾追加数据池，调用方负责去重。
  void add_data_pool(int64_t poolid);
  // 移除首个匹配的数据池，找不到返回负的 ENOENT。
  int remove_data_pool(int64_t poolid);

  // sets
  // 用所有已定义秩覆盖输出集合。
  void get_mds_set(std::set<mds_rank_t>& s) const {
    s = in;
  }
  // 向输出集合追加当前有主实例的秩。
  void get_up_mds_set(std::set<mds_rank_t>& s) const;
  // 追加正常服务的秩，排除退出和恢复阶段。
  void get_active_mds_set(std::set<mds_rank_t>& s) const {
    get_mds_set(s, MDSMap::STATE_ACTIVE);
  }
  // 追加有跟随者的秩，集合按秩去重。
  void get_standby_replay_mds_set(std::set<mds_rank_t>& s) const {
    get_mds_set(s, MDSMap::STATE_STANDBY_REPLAY);
  }
  // 用等待故障接管的秩覆盖输出。
  void get_failed_mds_set(std::set<mds_rank_t>& s) const {
    s = failed;
  }
  // 用需要修复的秩覆盖输出。
  void get_damaged_mds_set(std::set<mds_rank_t>& s) const {
    s = damaged;
  }

  // features
  // 求所有在位主实例共同支持的特性，空图返回零。
  uint64_t get_up_features() const;

  /**
   * Get MDS ranks which are in but not up.
   */
  // 向已有集合补入故障和损坏秩，保留调用方已有元素。
  void get_down_mds_set(std::set<mds_rank_t> *s) const
  {
    // 输出指针必须有效，两类缺席者都参与恢复判断。
    ceph_assert(s != NULL);
    s->insert(failed.begin(), failed.end());
    s->insert(damaged.begin(), damaged.end());
  }

  // 返回编号最小的故障秩，无故障时返回负一。
  int get_failed() const {
    if (!failed.empty()) return *failed.begin();
    return -1;
  }
  // 用正常停止的秩覆盖输出，便于新旧图比较。
  void get_stopped_mds_set(std::set<mds_rank_t>& s) const {
    s = stopped;
  }
  // 重建恢复协作集合，调用方另行排除自己。
  void get_recovery_mds_set(std::set<mds_rank_t>& s) const;

  // 追加从指定阶段到停止中阶段的秩，含两个端点。
  void get_mds_set_lower_bound(std::set<mds_rank_t>& s, DaemonState first) const;
  // 按进程状态精确筛选并将对应秩并入输出。
  void get_mds_set(std::set<mds_rank_t>& s, DaemonState state) const;

  void get_health(std::list<std::pair<health_status_t,std::string> >& summary,
		  std::list<std::pair<health_status_t,std::string> > *detail) const;

  void get_health_checks(health_check_map_t *checks) const;

  /**
   * Return indication of whether cluster is available.  This is a
   * heuristic for clients to see if they should bother waiting to talk to
   * MDSs, or whether they should error out at startup/mount.
   *
   * A TRANSIENT_UNAVAILABLE result indicates that the cluster is in a
   * transition state like replaying, or is potentially about the fail over.
   * Clients should wait for an updated map before making a final decision
   * about whether the filesystem is mountable.
   *
   * A STUCK_UNAVAILABLE result indicates that we can't see a way that
   * the cluster is about to recover on its own, so it'll probably require
   * administrator intervention: clients should probably not bother trying
   * to mount.
   */
  // 供挂载路径决定继续、等待新图或立即失败。
  availability_t is_cluster_available() const;

  /**
   * Return whether this MDSMap is suitable for resizing based on the state
   * of the ranks.
   */
  // 监视器调整秩数前要求恢复结束，且没有创建、启动或退出中的实例。
  bool is_resizeable() const {
    return !is_degraded() &&
        get_num_mds(CEPH_MDS_STATE_CREATING) == 0 &&
        get_num_mds(CEPH_MDS_STATE_STARTING) == 0 &&
        get_num_mds(CEPH_MDS_STATE_STOPPING) == 0;
  }

  // mds states
  // 缺少主实例即视作离线，也可能是未定义的秩。
  bool is_down(mds_rank_t m) const { return up.count(m) == 0; }
  // 有主实例映射即可命中，尚在重放也算在线。
  bool is_up(mds_rank_t m) const { return up.count(m); }
  // 此查询只看在线和故障集合，单独列在损坏集合中不会命中。
  bool is_in(mds_rank_t m) const { return up.count(m) || failed.count(m); }
  // 取上述判断的反值，不能据此区分停止和损坏。
  bool is_out(mds_rank_t m) const { return !is_in(m); }

  // 检查是否仍需为故障秩寻找替代进程。
  bool is_failed(mds_rank_t m) const   { return failed.count(m); }
  // 检查指定秩是否已正常停止并可沿用旧状态启动。
  bool is_stopped(mds_rank_t m) const    { return stopped.count(m); }

  // 直接查逻辑成员集合，与按是否在线判断的结果可能不同。
  bool is_dne(mds_rank_t m) const      { return in.count(m) == 0; }
  // 判断给定进程记录是否已从本图消失。
  bool is_dne_gid(mds_gid_t gid) const     { return mds_info.count(gid) == 0; }

  /**
   * Get MDS daemon status by GID
   */
  // 按进程标识查状态，允许查询已退出的实例。
  MDSMap::DaemonState get_state_gid(mds_gid_t gid) const noexcept;

  /**
   * Get MDS rank state if the rank is up, else STATE_NULL
   */
  // 按秩只查主实例状态，缺席时统一返回空状态。
  MDSMap::DaemonState get_state(mds_rank_t m) const noexcept;

  // 取得已在线秩的主实例标识，缺项没有回退值。
  mds_gid_t get_gid(mds_rank_t r) const noexcept;
  // 借用主实例记录，调用前应确认秩在线。
  const mds_info_t& get_info(mds_rank_t m) const noexcept;
  // 按已知有效的进程标识取记录，也能取得跟随者。
  const mds_info_t& get_info_gid(mds_gid_t gid) const noexcept;

  // 检查主实例是否处于初次通告状态。
  bool is_boot(mds_rank_t m) const { return get_state(m) == STATE_BOOT; }
  // 将首次创建、正常重启和故障重放合并为引导阶段。
  bool is_bootstrapping(mds_rank_t m) const {
    return is_creating(m) || is_starting(m) || is_replay(m);
  }
  // 判断是否正在初始化新秩。
  bool is_creating(mds_rank_t m) const { return get_state(m) == STATE_CREATING; }
  // 判断是否正在启动先前正常停止的秩。
  bool is_starting(mds_rank_t m) const { return get_state(m) == STATE_STARTING; }
  // 只识别故障接管重放，不含备用跟随者。
  bool is_replay(mds_rank_t m) const   { return get_state(m) == STATE_REPLAY; }
  // 判断是否正在核对跨秩未决操作。
  bool is_resolve(mds_rank_t m) const  { return get_state(m) == STATE_RESOLVE; }
  // 判断是否处在客户端重连窗口。
  bool is_reconnect(mds_rank_t m) const { return get_state(m) == STATE_RECONNECT; }
  // 判断是否正与同伴重建缓存关系。
  bool is_rejoin(mds_rank_t m) const   { return get_state(m) == STATE_REJOIN; }
  // 判断是否正在重放客户端请求。
  bool is_clientreplay(mds_rank_t m) const { return get_state(m) == STATE_CLIENTREPLAY; }
  // 仅正常服务阶段满足此判断。
  bool is_active(mds_rank_t m) const  { return get_state(m) == STATE_ACTIVE; }
  // 识别正为退出而导出元数据的秩。
  bool is_stopping(mds_rank_t m) const { return get_state(m) == STATE_STOPPING; }
  // 允许正常服务和仍在交接子树的两种状态。
  bool is_active_or_stopping(mds_rank_t m) const {
    return is_active(m) || is_stopping(m);
  }
  // 在上述范围上再接纳客户端重放阶段。
  bool is_clientreplay_or_active_or_stopping(mds_rank_t m) const {
    return is_clientreplay(m) || is_active(m) || is_stopping(m);
  }

  // 查指定秩的跟随者标识，不能从主实例映射取得。
  mds_gid_t get_standby_replay(mds_rank_t r) const;
  // 用无实例哨兵区分是否已有跟随者。
  bool has_standby_replay(mds_rank_t r) const {
    return get_standby_replay(r) != MDS_GID_NONE;
  }

  // 判断单秩能否新增跟随者，全局策略由监视器另查。
  bool is_followable(mds_rank_t r) const;
  // 只对存在且带迟滞时间的进程返回真。
  bool is_laggy_gid(mds_gid_t gid) const;

  // degraded = some recovery in process.  fixes active membership and
  // recovery_set.
  // 故障、损坏或任一实例处于恢复区间都会限制成员调整。
  bool is_degraded() const;
  // 即使已有其他活跃秩也检查有无待接管者。
  bool is_any_failed() const {
    return !failed.empty();
  }
  // 检查是否还有必须修复的损坏秩。
  bool is_any_damaged() const {
    return !damaged.empty();
  }
  // 至少一个秩正在裁决，且没有秩仍在重放、等待接管或等待修复，才满足联合裁决条件。
  bool is_resolving() const {
    return
      get_num_mds(STATE_RESOLVE) > 0 &&
      get_num_mds(STATE_REPLAY) == 0 &&
      failed.empty() && damaged.empty();
  }
  // 至少一秩重建缓存并且所有更早的恢复阶段均已退出才可联合重建。
  bool is_rejoining() const {
    // nodes are rejoining cache state
    return 
      get_num_mds(STATE_REJOIN) > 0 &&
      // 排除还在重放、重连或裁决的同伴，以及未恢复的缺席秩。
      get_num_mds(STATE_REPLAY) == 0 &&
      get_num_mds(STATE_RECONNECT) == 0 &&
      get_num_mds(STATE_RESOLVE) == 0 &&
      failed.empty() && damaged.empty();
  }
  // 无参数时只看是否已无主实例，不要求所有秩都正常退出。
  bool is_stopped() const {
    return up.empty();
  }

  /**
   * Get whether a rank is 'up', i.e. has
   * an MDS daemon's entity_inst_t associated
   * with it.
   */
  // 判断是否可按秩寻址，不能保证对端及时响应。
  bool have_inst(mds_rank_t m) const;

  /**
   * Get the MDS daemon entity_inst_t for a rank
   * known to be up.
   */
  // 复制已在线秩的地址向量，不借用图中存储。
  entity_addrvec_t get_addrs(mds_rank_t m) const;

  // 未知进程或尚未分配秩的进程都可能返回无秩哨兵。
  mds_rank_t get_rank_gid(mds_gid_t gid) const;

  /**
   * Get MDS rank incarnation if the rank is up, else -1
   */
  // 离线时实现返回 MDS_GID_NONE，在线时才从实例记录取代次。
  mds_gid_t get_incarnation(mds_rank_t m) const;
  // 按进程标识取代次，缺项返回负一。
  int get_inc_gid(mds_gid_t gid) const;
  // 根据对端协商特性选择图和进程记录的编码格式。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 从给定位置解码一张图，旧字段按扩展版本转换。
  void decode(ceph::buffer::list::const_iterator& p);
  // 整段缓冲区入口从首字节开始，复用迭代器解码逻辑。
  void decode(const ceph::buffer::list& bl) {
    auto p = bl.cbegin();
    decode(p);
  }
  // 通过调用方提供的存在性检查清理失效的数据池引用。
  void sanitize(const std::function<bool(int64_t pool)>& pool_exists);

  void print(std::ostream& out) const;
  void print_summary(ceph::Formatter *f, std::ostream *out) const;
  void print_flags(std::ostream& out) const;

  void dump(ceph::Formatter *f) const;
  void dump_flags_state(Formatter *f) const;
  static std::list<MDSMap> generate_test_instances();

  // 检查前后阶段是否允许直接转换，未验证实际恢复工作是否完成。
  static bool state_transition_valid(DaemonState prev, DaemonState next);

  // 文件系统级兼容要求，独立于逐实例通告和客户端准入位。
  CompatSet compat;
protected:
  // base map
  // 零表示尚未初始化，空图通知另用最大版本。
  epoch_t epoch = 0;
  // 记录文件系统启用状态，影响池占用判断。
  bool enabled = false;
  // 文件系统名称也随静默成员视图传给管理器。
  std::string fs_name = MDS_FS_NAME_DEFAULT;
  // 当前策略默认包含普通快照和多秩快照许可。
  uint32_t flags = CEPH_MDSMAP_DEFAULTS; // flags
  // MDS 图版本空间中的故障记录，不能用于等待 OSDMap。
  epoch_t last_failure = 0;  // mds epoch of last failure
  // 旧实例加入阻止列表所对应的 OSDMap 版本，供接管者等待。
  epoch_t last_failure_osd_epoch = 0; // osd epoch of last failure; any mds entering replay needs
                                  // at least this osdmap to ensure the blocklist propagates.
  // 文件系统创建时刻，初始化时也用作修改时间。
  utime_t created;
  // 最近一次更新记录的时刻，与图版本分开编码。
  utime_t modified;

  // 快照表服务所在秩，缺省由秩零承担。
  mds_rank_t tableserver = 0;   // which MDS has snaptable
  // 根目录所在秩，缺省同为秩零。
  mds_rank_t root = 0;          // which MDS has root directory
  // 静默成员以实例标识区分，同秩重启后旧成员身份失效。
  std::unordered_set<mds_gid_t> qdb_cluster_members;
  // 领导者保存进程标识，无活跃候选时使用空标识。
  mds_gid_t qdb_cluster_leader = MDS_GID_NONE;

  // 会话超时阈值，单位秒。
  __u32 session_timeout = 60;
  // 会话自动关闭阈值，单位秒。
  __u32 session_autoclose = 300;
  // 单文件上限按字节存储，默认值为 1 TiB。
  uint64_t max_file_size = 1ULL<<40; /* 1TB */

  // 每个 inode 可用的扩展属性总字节数。
  uint64_t max_xattr_size = MDS_MAX_XATTR_SIZE;

  // 客户端必须具备的特性编号集合，随图传递。
  feature_bitset_t required_client_features;

  // 有序池编号列表保留默认数据池在首位的约定。
  std::vector<int64_t> data_pools;  // file data pools available to clients (via an ioctl).  first is the default.
  // 兼容旧布局的 CAS 池编号，负一表示未指定。
  int64_t cas_pool = -1;            // where CAS objects go
  // 元数据池独立于文件数据池列表，初始未指定。
  int64_t metadata_pool = -1;       // where fs metadata objects go

  /*
   * in: the set of logical mds #'s that define the cluster.  this is the set
   *     of mds's the metadata may be distributed over.
   * up: map from logical mds #'s to the addrs filling those roles.
   * failed: subset of @in that are failed.
   * stopped: set of nodes that have been initialized, but are not active.
   *
   *    @up + @failed = @in.  @in * @stopped = {}.
   */

  // 目标活跃秩数，全选均衡掩码使用从零到该值之前的编号。
  mds_rank_t max_mds = 1; /* The maximum number of active MDSes. Also, the maximum rank. */
  // 保存下线前的目标数，供重新上线时恢复。
  mds_rank_t old_max_mds = 0; /* Value to restore when MDS cluster is marked up */
  // 负一允许自动初始化，零表示明确不要求备用。
  mds_rank_t standby_count_wanted = -1;
  // 缺省在选择备用时考虑主机反亲和性。
  bool standby_enable_host_anti_affinity = true;
  // 保存均衡策略的对象名，图中不携带策略正文。
  std::string balancer;    /* The name/version of the mantle balancer (i.e. the rados obj name) */

  // 持久化的是掩码文本，负一表示全选。
  std::string bal_rank_mask = "-1";
  // 均衡器从文本重建的本地位图，不随图编码。
  max_mds_bitset_t bal_rank_mask_bitset;
  // 由位图刷新函数写入，读取前需完成重算。
  uint32_t num_mdss_in_rank_mask_bitset;

  // 已定义秩集合，故障接管期间仍可保留原秩。
  std::set<mds_rank_t> in;              // currently defined cluster

  // which ranks are failed, stopped, damaged (i.e. not held by a daemon)
  // 分别记录待接管、正常退出和待修复的秩。
  std::set<mds_rank_t> failed, stopped, damaged;
  // 每个在位秩只映射到当前主实例的全局标识。
  std::map<mds_rank_t, mds_gid_t> up;        // who is in those roles
  // 以进程标识索引详细信息，同秩的跟随者另占一项。
  std::map<mds_gid_t, mds_info_t> mds_info;

  // 曾启用特性的低八位历史，不随关闭操作清除。
  uint8_t ever_allowed_features = 0; //< bitmap of features the cluster has allowed
  // 显式启用的低八位记录，默认当前开关不自动填充此项。
  uint8_t explicitly_allowed_features = 0; //< bitmap of features explicitly enabled

  // 控制是否启用内联数据，解码补齐兼容位不会修改它。
  bool inline_data_enabled = false;

private:
  static const std::map<int, std::string> flag_display;
};
WRITE_CLASS_ENCODER_FEATURES(MDSMap::mds_info_t)
WRITE_CLASS_ENCODER_FEATURES(MDSMap)

inline std::ostream& operator<<(std::ostream &out, const MDSMap &m) {
  m.print_summary(NULL, &out);
  return out;
}

inline std::ostream& operator<<(std::ostream& o, const MDSMap::mds_info_t& info) {
  info.dump(o);
  return o;
}
#endif
