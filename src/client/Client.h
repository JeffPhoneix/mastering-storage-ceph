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


#ifndef CEPH_CLIENT_H
#define CEPH_CLIENT_H

#include <dirent.h>

#include "common/admin_socket.h"
#include "common/CommandTable.h"
#include "common/Finisher.h"
#include "common/Timer.h"
#include "common/ceph_mutex.h"
#include "common/cmdparse.h"
#include "common/compiler_extensions.h"
#include "include/common_fwd.h"
#include "include/cephfs/ceph_ll_client.h"
#include "common/filepath.h"
#include "include/interval_set.h"
#include "include/lru.h"
#include "include/types.h"
#include "include/cephfs/metrics/Types.h"
#include "mds/mdstypes.h"
#include "mds/MDSAuthCaps.h"
#include "include/cephfs/types.h"
#include "msg/Dispatcher.h"
#include "msg/MessageRef.h"
#include "msg/Messenger.h"
#include "osdc/ObjectCacher.h"

#include "RWRef.h"
#include "DentryRef.h"
#include "InodeRef.h"
#include "MetaSession.h"
#include "UserPerm.h"

#if defined(__linux__)
#include "FSCrypt.h"
#endif

#include <fstream>
#include <atomic>
#include <locale>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <shared_mutex>

using std::set;
using std::map;
using std::fstream;

// 独立客户端把对象请求接入调用方提供的异步执行环境。
namespace boost::asio { class io_context; }

// 完整文件系统图提供解析命令目标所需的 MDS 实例信息。
class FSMap;
// 客户端视图用于按文件系统名称确定订阅目标。
class FSMapUser;
// 监视器客户端负责认证和获取集群映射。
class MonClient;


// 目录分片的分布信息用于更新后续请求的路由。
struct DirStat;
// 租约记录决定目录项可在本地复用多久。
struct LeaseStat;
// 服务端返回的 inode 属性需与本地尚未刷新的状态合并。
struct InodeStat;

// 文件接口按布局将字节区间转换成对象请求。
class Filer;
// 对象请求接口按 OSD 图定位并提交底层操作。
class Objecter;
// 缓存通过回写接口提交对象修改并接收提交通知。
class WritebackHandler;

// 当前文件系统的元数据服务图决定 rank 是否可用。
class MDSMap;
// 消息分派入口按协议类型转到对应的会话或请求处理。
class Message;
// 解除隔离消息触发客户端更新隔离状态。
class MQuarantineDisable;
class destructive_lock_ref_t;

enum {
  l_c_first = 20000,
  l_c_reply,
  l_c_lat,
  l_c_wrlat,
  l_c_read,
  l_c_fsync,
  l_c_md_avg,
  l_c_md_sqsum,
  l_c_md_ops,
  l_c_rd_avg,
  l_c_rd_sqsum,
  l_c_rd_ops,
  l_c_wr_avg,
  l_c_wr_sqsum,
  l_c_wr_ops,
  l_c_rd_sz_avg,
  l_c_rd_sz_sqsum,
  l_c_wr_sz_avg,
  l_c_wr_sz_sqsum,
  l_c_aio_ops,
  l_c_aio_completions,
  l_c_aio_in_flight,
  l_c_aio_in_flight_peak,
  l_c_sync_in_flight,
  l_c_sync_in_flight_peak,
  l_c_osdc_hit,
  l_c_osdc_miss,
  l_c_osdc_dirty,
  l_c_mds_req,
  l_c_mds_req_lookup,
  l_c_mds_req_getattr,
  l_c_mds_req_lookuphash,
  l_c_mds_req_lookupparent,
  l_c_mds_req_lookupino,
  l_c_mds_req_lookupname,
  l_c_mds_req_getvxattr,
  l_c_mds_req_dummy,
  l_c_mds_req_setxattr,
  l_c_mds_req_rmxattr,
  l_c_mds_req_setlayout,
  l_c_mds_req_setattr,
  l_c_mds_req_setfilelock,
  l_c_mds_req_getfilelock,
  l_c_mds_req_setdirlayout,
  l_c_mds_req_mknod,
  l_c_mds_req_link,
  l_c_mds_req_unlink,
  l_c_mds_req_rename,
  l_c_mds_req_mkdir,
  l_c_mds_req_rmdir,
  l_c_mds_req_symlink,
  l_c_mds_req_create,
  l_c_mds_req_open,
  l_c_mds_req_readdir,
  l_c_mds_req_lookupsnap,
  l_c_mds_req_mksnap,
  l_c_mds_req_rmsnap,
  l_c_mds_req_lssnap,
  l_c_mds_req_renamesnap,
  l_c_mds_req_readdir_snapdiff,
  l_c_mds_req_file_blockdiff,
  l_c_mds_req_fragmentdir,
  l_c_mds_req_exportdir,
  l_c_mds_req_flush,
  l_c_mds_req_enqueue_scrub,
  l_c_mds_req_repair_fragstats,
  l_c_mds_req_repair_inodestats,
  l_c_mds_req_rdlock_fragsstats,
  l_c_mds_req_quiesce_path,
  l_c_mds_req_quiesce_inode,
  l_c_mds_req_lock_path,
  l_c_mds_req_uninline_data,
  l_c_caps,
  l_c_caps_dirty,
  l_c_caps_grant,
  l_c_caps_revoke,
  l_c_caps_release,
  l_c_fscrypt_wr_amp,
  l_c_fscrypt_rd_amp,
  l_c_fscrypt_enc_lat,
  l_c_fscrypt_dec_lat,
  l_c_fscrypt_rd_lat,
  l_c_fscrypt_wr_lat,
  l_c_last,
};


// 以命令事务号匹配回复，目标 MDS 实例另由全局编号标识。
class MDSCommandOp : public CommandOp
{
  public:
  // 比对新图中的实例，识别同一 rank 上已经换掉的进程。
  mds_gid_t     mds_gid;
  // 一次性连接重置时取消对应命令，普通连接另有重发路径。
  bool          one_shot = false;

  // 单条命令只需自己的事务号。
  explicit MDSCommandOp(ceph_tid_t t) : CommandOp(t) {}
  // 多目标请求另带共同编号，便于汇总各实例的结果。
  explicit MDSCommandOp(ceph_tid_t t, ceph_tid_t multi_id) : CommandOp(t, multi_id) {}
};

/* error code for ceph_fuse */
#define CEPH_FUSE_NO_MDS_UP    -((1<<16)+0) /* no mds up deteced in ceph_fuse */
#define CEPH_FUSE_LAST         -((1<<16)+1) /* (unused) */

// ============================================
// types for my local metadata cache
/* basic structure:
   
 - Dentries live in an LRU loop.  they get expired based on last access.
      see include/lru.h.  items can be bumped to "mid" or "top" of list, etc.
 - Inode has ref count for each Fh, Dir, or Dentry that points to it.
 - when Inode ref goes to 0, it's expired.
 - when Dir is empty, it's removed (and it's Inode ref--)
 
*/

/* getdir result */
// 此类型可只携带名字，当前 getdir 通过回调直接收集名字列表。
struct DirEntry {
  // 仅有名字时把属性掩码置零，不能据此读取未填充的 stat。
  explicit DirEntry(const std::string &s) : d_name(s), stmask(0) {}
  // 同时保存属性副本和调用方给出的有效范围。
  DirEntry(const std::string &n, struct stat& s, int stm)
    : d_name(n), st(s), stmask(stm) {}

  // 独立保存名字，避免依赖目录读取缓冲区的寿命。
  std::string d_name;
  // 属性快照只在对应掩码有效时可用。
  struct stat st;
  // 标出随名字一起取得的属性。
  int stmask;
};

// 一份能力记录关联 inode 与授予它的 MDS 会话。
struct Cap;
// 目录缓存按名字组织子项，并可保存有序枚举结果。
class Dir;
// 目录项连接父目录与目标，未命中也可缓存空关联。
class Dentry;
// 快照域为数据写入提供继承后的快照上下文。
struct SnapRealm;
// 打开句柄承载访问模式、调用身份及共享文件位置。
struct Fh;
// 跨越快照边界的脏属性需独立记录并等待确认。
struct CapSnap;

// 元数据请求在选路、转发和安全确认期间沿用同一事务号。
struct MetaRequest;
// 本地锁状态用于跟踪所有者及已授予的文件区间。
class ceph_lock_state_t;

// ========================================================
// client interface

// 两个文件版本在多轮块差异请求间共用一个扫描进度。
struct scan_state_t {
  // 保留第一个版本的打开描述符。
  int fd1;
  // 第二个描述符用于取得对照版本的 inode。
  int fd2;
  // 下一轮原样带回 MDS 返回的扫描索引。
  uint64_t index;
};

// 每个打开的目录流独立维护续读位置、权限和最近一批结果。
struct dir_result_t {
  // 低 28 位留给片内序号或同一哈希值下的冲突序号。
  static const int SHIFT = 28;
  // 取序号时屏蔽上方的定位信息和标志。
  static const int64_t MASK = (1 << SHIFT) - 1;
  // 借用合法分片不会出现的高字节标识哈希顺序。
  static const int64_t HASH = 0xFFULL << (SHIFT + 24); // impossible frag bits
  // 在完整分片编码之上另留一位表示遍历结束。
  static const loff_t END = 1ULL << (SHIFT + 32);

  // 一批结果里的每项同时持有定位信息和目标引用。
  struct dentry {
    // 用于在批内查找不早于续读点的第一项。
    int64_t offset;
    // 保存返回的目录项名，交付前还会结合备用名还原。
    std::string name;
    // 保留协议随目录项携带的备用名称。
    std::string alternate_name;
    // 缓冲尚未消费时由此引用保活目标 inode。
    InodeRef inode;
    // 仅构造位置键时无需取得 inode。
    explicit dentry(int64_t o) : offset(o) {}
    // 接收完整结果时转移两个名字和目标引用。
    dentry(int64_t o, std::string n, std::string an, InodeRef in) :
      offset(o), name(std::move(n)), alternate_name(std::move(an)), inode(std::move(in)) {}
    void print(std::ostream& os) const;
  };
  // 按目录遍历规则比较条目和续读位置，供二分查找使用。
  struct dentry_off_lt {
    // 左侧是已缓存项，右侧是要恢复的位置。
    bool operator()(const dentry& d, int64_t off) const {
      // 严格小于才跳过，恰好相等的项仍须返回。
      return dir_result_t::fpos_cmp(d.offset, off) < 0;
    }
  };


  // 打开时绑定目录和调用身份，只有从描述符打开才附带有效 fd。
  explicit dir_result_t(InodeRef in, const UserPerm& perms, int fd);


  // 将分片或哈希和局部序号编码为可交给 seekdir 的位置。
  static uint64_t make_fpos(unsigned h, unsigned l, bool hash) {
    // 高位先扩成 64 位再移位，避免截掉分片信息。
    uint64_t v =  ((uint64_t)h<< SHIFT) | (uint64_t)l;
    // 哈希模式需要额外标志才能与分片编码区分。
    if (hash)
      // 写入标志后仍保留下方的 24 位哈希值。
      v |= HASH;
    else
      // 普通分片不得被解码器误认成哈希位置。
      ceph_assert((v & HASH) != HASH);
    // 返回包含顺序信息的完整位置。
    return v;
  }
  // 提取比较和重新选择分片所需的高位键。
  static unsigned fpos_high(uint64_t p) {
    // 先去掉结束位及更高位，再丢弃局部序号。
    unsigned v = (p & (END-1)) >> SHIFT;
    // 只有标志字节全为一时才按哈希解码。
    if ((p & HASH) == HASH)
      // 去掉占用分片位数域的标志，留下哈希值。
      return ceph_frag_value(v);
    // 普通模式须保留分片的前缀长度。
    return v;
  }
  // 提取同一高位键内的序号。
  static unsigned fpos_low(uint64_t p) {
    // 位置标志不会影响低位序号。
    return p & MASK;
  }
  // 先比较分片遍历次序，再比较局部序号。
  static int fpos_cmp(uint64_t l, uint64_t r) {
    // 分片编码含前缀长度，直接比较整个整数会改变顺序。
    int c = ceph_frag_compare(fpos_high(l), fpos_high(r));
    // 高位已分出先后时无需查看序号。
    if (c)
      return c;
    // 高位相同且序号一致即视为同一位置。
    if (fpos_low(l) == fpos_low(r))
      return 0;
    // 序号不同则较小者靠前。
    return fpos_low(l) < fpos_low(r) ? -1 : 1;
  }

  // 取当前游标的分片编码或哈希值。
  unsigned offset_high() { return fpos_high(offset); }
  // 取当前游标在该组内的位置。
  unsigned offset_low() { return fpos_low(offset); }

  // 标记读完时保留原位置的其他位。
  void set_end() { offset |= END; }
  // 单独判断结束位，最后一批非空也可能已读完。
  bool at_end() { return (offset & END); }

  // 切换到哈希遍历时保留现有序号。
  void set_hash_order() { offset |= HASH; }
  // 按完整标志字节识别游标模式。
  bool hash_order() { return (offset & HASH) == HASH; }

  // 判断当前批所属分片能否服务此位置，批内还需按序号定位。
  bool is_cached() {
    // 没有缓存项时必须重新取数。
    if (buffer.empty())
      return false;
    // 哈希位置在分片变化后仍可按覆盖范围判断。
    if (hash_order()) {
      // 检查这个哈希是否落入返回该批的分片。
      return buffer_frag.contains(offset_high());
    } else {
      // 普通位置的序号只在原分片内有效。
      return buffer_frag == frag_t(offset_high());
    }
  }

  // 回卷时丢弃续读线索和批内引用，保留目录与访问身份。
  void reset() {
    // 首批请求没有上一次返回的末项名。
    last_name.clear();
    // 普通目录项从 2 开始，前两个位置留给点和双点。
    next_offset = 2;
    // 清除结束及顺序标志，从点目录项重新开始。
    offset = 0;
    // 旧遍历的有序性记录不能沿用。
    ordered_count = 0;
    // 从目录缓存首项重新填充。
    cache_index = 0;
    // 释放这一批持有的 inode 引用。
    buffer.clear();
    // 这里只清除描述符关联，没有执行关闭操作。
    fd = -1;
  }

  // 打开期间持有被遍历的目录。
  InodeRef inode;
  // 对外保存的是编码位置，不能当成文件字节偏移。
  int64_t offset;        // hash order:
			 //   (0xff << 52) | ((24 bits hash) << 28) |
			 //   (the nth entry has hash collision);
			 // frag+name order;
			 //   ((frag value) << 28) | (the nth entry in frag);

  // 后续批次用上一批末项的下一序号接续。
  unsigned next_offset;  // offset of next chunk (last_name's + 1)
  // 跨批向 MDS 指明从哪个名字之后继续。
  std::string last_name;      // last entry in previous chunk

  // 与目录释放计数比较，检测遍历途中是否丢过缓存项。
  uint64_t release_count;
  // 比对顺序是否在分批读取期间发生变化。
  uint64_t ordered_count;
  // 跟踪填入目录有序缓存的下一个槽位。
  unsigned cache_index;
  // 开始时记下共享能力代次，结束时据此验证缓存完整性。
  int start_shared_gen;  // dir shared_gen at start of readdir
  // 后续取分片和补属性沿用打开时的身份。
  UserPerm perms;

  // 记录实际返回这一批的分片，供定位后复用判断。
  frag_t buffer_frag;

  // 保存本次分片读取返回的条目及其引用。
  std::vector<dentry> buffer;
  // readdir 返回此处的地址，下次读取可覆盖内容。
  struct dirent de;

  // 从描述符打开时供关闭目录路径回收，负一表示无关联。
  int fd;                // fd attached using fdopendir (-1 if none)
};

/**
 * @brief The subvolume metric tracker.
 *
 * Maps subvolume_id(which is in fact inode id) to the vector of SimpleIOMetric instances.
 * Each simple metric records the single IO operation on the client.
 * On clients metric message to the MDS, client will aggregate all simple metrics for each subvolume
 * into the AggregatedIOMetric struct and clear the current metrics list.
 * TODO: limit the cap for each subvolume? in the case client sends metrics to the MDS not so often?
 */
class SubvolumeMetricTracker {
public:
    struct SubvolumeEntry {
        AggregatedIOMetrics metrics;

        void dump(Formatter *f) const {
          f->dump_object("", metrics);
        }
    };

    SubvolumeMetricTracker(CephContext *ct, client_t id);
    void dump(Formatter *f);
    void add_inode(inodeno_t inode, inodeno_t subvol);
    void remove_inode(inodeno_t inode);
    void add_metric(inodeno_t inode, SimpleIOMetric&& metric);
    std::vector<AggregatedIOMetrics> aggregate(bool clean);
protected:
    std::vector<AggregatedIOMetrics> last_subvolume_metrics;
    std::unordered_map<inodeno_t, SubvolumeEntry> subvolume_metrics;
    std::unordered_map<inodeno_t, inodeno_t> inode_subvolume;
    CephContext *cct = nullptr;
    client_t whoami;
    std::shared_mutex metrics_lock;
};

// 同一客户端接收集群消息和配置变化，并向上提供路径及 inode 两套接口。
class Client : public Dispatcher, public md_config_obs_t {
public:
  // 为块同步辅助类预留访问受保护成员的权限。
  friend class C_Block_Sync; // Calls block map and protected helpers
  // 外部 inode 缓存失效通知由回调转交。
  friend class C_Client_CacheInvalidate;  // calls ino_invalidate_cb
  // 目录项通知还需携带父目录和名字。
  friend class C_Client_DentryInvalidate;  // calls dentry_invalidate_cb
  // 回写完成后由回调归还保活用的 inode 引用。
  friend class C_Client_FlushComplete; // calls put_inode()
  // 允许异步任务调用上层重新挂载接口。
  friend class C_Client_Remount;
  // 让中断任务定位并取消仍在等待的请求。
  friend class C_Client_RequestInterrupt;
  // 委托超时回调在客户端锁下检查是否已归还。
  friend class C_Deleg_Timeout; // Asserts on client_lock, called when a delegation is unreturned
  // 缓存释放回调需要核对客户端锁的持有状态。
  friend class C_Client_CacheRelease; // Asserts on client_lock
  // 目录项修改引用关系时可检查客户端锁。
  friend class Dentry; // for client_lock assert check
  friend class SyntheticClient;
  // 最后一个侵入式引用归还时需要访问客户端回收路径。
  friend void intrusive_ptr_release(Inode *in);
  // 状态对象协调初始化或挂载阶段的读写引用。
  template <typename T> friend struct RWRefState;
  // 状态引用在离开作用域时归还占用。
  template <typename T> friend class RWRef;

  using Dispatcher::cct;
  // 用单调时间衡量经过的时长，避免受系统时钟调整影响。
  using clock = ceph::coarse_mono_clock;

  // 枚举回调收到下一位置，返回正值可提前停止，负值向上传错。
  typedef int (*add_dirent_cb_t)(void *p, struct dirent *de, struct ceph_statx *stx, off_t off, Inode *in);

  class CommandHook : public AdminSocketHook {
  public:
    explicit CommandHook(Client *client);
    int call(std::string_view command, const cmdmap_t& cmdmap,
	     const bufferlist&,
	     Formatter *f,
	     std::ostream& errss,
	     bufferlist& out) override;
  private:
    Client *m_client;
  };

  // snapshot info returned via get_snap_info(). nothing to do
  // with SnapInfo on the MDS.
  // 把快照编号与随快照保存的用户元数据一起返回。
  struct SnapInfo {
    // 标识具体的快照版本。
    snapid_t id;
    // 按字符串键保存创建时附带的元数据。
    std::map<std::string, std::string> metadata;
  };

  // 接入消息通道、监视器客户端和对象请求接口。
  Client(Messenger *m, MonClient *mc, Objecter *objecter_);
  // 会话、缓存和回调都绑定当前实例，禁止复制。
  Client(const Client&) = delete;
  // 禁止通过右值构造另一个客户端实例。
  Client(const Client&&) = delete;
  // 析构时先在锁内通知维护线程退出，再放锁等待线程结束。
  virtual ~Client() override;

  // 客户端尚未建立时从配置选择挂载身份。
  static UserPerm pick_my_perms(CephContext *c) {
    // 未指定用户时留给 UserPerm 在取值时读取有效用户号。
    uid_t uid = c->_conf->client_mount_uid >= 0 ? c->_conf->client_mount_uid : -1;
    // 未指定组时同样沿用进程有效组号。
    gid_t gid = c->_conf->client_mount_gid >= 0 ? c->_conf->client_mount_gid : -1;
    // 只传用户与主组，不在这里收集附加组。
    return UserPerm(uid, gid);
  }
  // 已有实例时采用客户端保存的用户和组设置。
  UserPerm pick_my_perms() {
    // 负值表示没有覆盖有效用户号。
    uid_t uid = user_id >= 0 ? user_id : -1;
    // 组号可独立于用户号回退。
    gid_t gid = group_id >= 0 ? group_id : -1;
    // 将两项选择封装成后续请求使用的身份。
    return UserPerm(uid, gid);
  }

  // 初始化后订阅目标 MDS 图并逐级查询挂载根，require_mds 控制可用性等待。
  int mount(const std::string &mount_root, const UserPerm& perms,
	    bool require_mds=false, const std::string &fs_name="");
  // 进入卸载流程，收回打开资源并等待会话清理。
  void unmount();
  // 判断是否正处于卸载阶段，供回包路径决定是否唤醒卸载者。
  bool is_unmounting() const {
    return mount_state.check_current_state(CLIENT_UNMOUNTING);
  }
  // 仅检查当前挂载状态，跨等待使用资源还需持有状态引用。
  bool is_mounted() const {
    return mount_state.check_current_state(CLIENT_MOUNTED);
  }
  // 区分挂载进行中和已可对外服务。
  bool is_mounting() const {
    return mount_state.check_current_state(CLIENT_MOUNTING);
  }
  // 初始化状态独立于是否已经挂载文件系统。
  bool is_initialized() const {
    return initialize_state.check_current_state(CLIENT_INITIALIZED);
  }
  // 主动中止连接，使未完成操作进入清理路径。
  void abort_conn();

  int fscrypt_dummy_encryption();

  // 设置非空实例标识后关闭已有会话，使后续建连带上新标识。
  void set_uuid(const std::string& uuid);
  // 设置向 MDS 声明的会话超时。
  void set_session_timeout(unsigned timeout);
  // 按旧实例标识向目标文件系统发起会话回收。
  int start_reclaim(const std::string& uuid, unsigned flags,
		    const std::string& fs_name);
  // 通知参与的会话结束回收阶段。
  void finish_reclaim();

  // 返回选定文件系统的集群内编号。
  fs_cluster_id_t get_fs_cid() {
    return fscid;
  }

  // Linux 接口按密钥标识管理密钥，按描述符访问加密策略。
  /* fscrypt */
#if defined(__linux__)
  int add_fscrypt_key(const char *key_data, int key_len, char* keyid, int user = 0);
  int remove_fscrypt_key(fscrypt_remove_key_arg* kid, int user = 0);
  int get_fscrypt_key_status(fscrypt_get_key_status_arg* arg);

  int set_fscrypt_policy_v2(int fd, const struct fscrypt_policy_v2& policy);
  int get_fscrypt_policy_v2(int fd, struct fscrypt_policy_v2* policy);
  int is_encrypted(int fd, UserPerm& perms, char* enctag);
#endif
  // 按给定身份从源路径向目标路径复制文件。
  int fcopyfile(const char *sname, const char *dname, UserPerm& perms, mode_t mode);

  // 按目标选择 MDS，提交结果和完成回调的执行结果分开返回。
  int mds_command(
    const std::string &mds_spec,
    const std::vector<std::string>& cmd,
    const bufferlist& inbl,
    bufferlist *poutbl, std::string *prs, Context *onfinish, bool one_shot = false);

  // these should (more or less) mirror the actual system calls.
  // 查询指定路径适用的文件系统容量信息。
  int statfs(const char *path, struct statvfs *stbuf, const UserPerm& perms);

  // 解析并持有新工作目录，后续相对路径由此起步。
  int chdir(const char *path, const UserPerm& perms);
  // 根据当前目录向上恢复路径，供内部持锁路径使用。
  int _getcwd(std::string& cwd, const UserPerm& perms);
  // 向调用者返回当前工作目录字符串。
  int getcwd(std::string& cwd, const UserPerm& perms);

  // namespace ops
  // 按路径打开目录并返回独立游标。
  int opendir(const char *name, dir_result_t **dirpp, const UserPerm& perms);
  // 将目录描述符关联到新游标，关闭时检查该关联。
  int fdopendir(int dirfd, dir_result_t **dirpp, const UserPerm& perms);
  // 释放目录流及其仍持有的缓存和描述符。
  int closedir(dir_result_t *dirp);

  /**
   * Fill a directory listing from dirp, invoking cb for each entry
   * with the given pointer, the dirent, the struct stat, the stmask,
   * and the offset.
   *
   * Returns 0 if it reached the end of the directory.
   * If @a cb returns a negative error code, stop and return that.
   */
  // 按需补取属性，要求 getref 时为上层取得低层 inode 引用。
  int readdir_r_cb(dir_result_t *dirp, add_dirent_cb_t cb, void *p,
		   unsigned want=0, unsigned flags=AT_STATX_DONT_SYNC,
		   bool getref=false);

  // 返回目录流自带的单项缓冲区。
  struct dirent * readdir(dir_result_t *d);
  // 把一项复制到调用方缓冲区，读到末尾时返回零。
  int readdir_r(dir_result_t *dirp, struct dirent *de);
  // 同时返回所需属性，可通过 out 取得对应 inode。
  int readdirplus_r(dir_result_t *dirp, struct dirent *de, struct ceph_statx *stx, unsigned want, unsigned flags, Inode **out);

  // 打开两个版本并核对 inode 号相同，失败时清理已取得的描述符。
  int file_blockdiff_init_state(const char *path1, const char *path2,
				const UserPerm &perms, struct scan_state_t **state);
  // 取一批差异范围并记录服务端给出的后续索引。
  int file_blockdiff(struct scan_state_t *state, const UserPerm &perms,
		     std::vector<std::pair<uint64_t,uint64_t>> *blocks);
  // 结束扫描时回收两个文件描述符及状态。
  int file_blockdiff_finish(struct scan_state_t *state);

  int get_perf_counters(bufferlist *outbl);

  /*
   * Get the next snapshot delta entry.
   *
   */
  // 以目录流为一端，返回与另一快照存在差异的项和所属版本。
  int readdir_snapdiff(dir_result_t* dir1, snapid_t snap2,
    unsigned diff_mask,
    struct dirent* out_de, snapid_t* out_snap);

  // 收集整个目录的名字，适合调用方一次消费。
  int getdir(const char *relpath, std::list<std::string>& names,
	     const UserPerm& perms);  // get the whole dir at once.

  /**
   * Returns the length of the buffer that got filled in, or -errno.
   * If it returns -ERANGE you just need to increase the size of the
   * buffer and try again.
   */
  // 在字节容量内按完整条目填充，单项也放不下时返回范围错误。
  int _getdents(dir_result_t *dirp, char *buf, int buflen, bool ful);  // get a bunch of dentries at once
  // 批量读取包含目录项结构的结果。
  int getdents(dir_result_t *dirp, char *buf, int buflen) {
    // 选择完整记录格式，返回已使用的字节数。
    return _getdents(dirp, buf, buflen, true);
  }
  // 只收集名字以节省调用方缓冲区。
  int getdnames(dir_result_t *dirp, char *buf, int buflen) {
    // 关闭完整记录输出，改为逐个写入以零结尾的名字。
    return _getdents(dirp, buf, buflen, false);
  }

  // 丢弃当前批并将目录位置复位。
  void rewinddir(dir_result_t *dirp);
  // 取得可原样传给 seekdir 的编码位置。
  loff_t telldir(dir_result_t *dirp);
  // 恢复目录位置，必要时丢弃不适用的缓存批次。
  void seekdir(dir_result_t *dirp, loff_t offset);

  // 检查父目录权限及粘滞位对删除目标的限制。
  int may_delete(const char *relpath, const UserPerm& perms);
  // 给已有目标增加一个目录项。
  int link(const char *oldpath, const char *newpath, const UserPerm& perm) {
    // 将源和目的路径放在同一次链接操作中解析。
    return do_link(oldpath, newpath, perm);
  }
  // 从当前目录语境删除非目录名字。
  int unlink(const char *path, const UserPerm& perm);
  // 根据标志区分移除目录和普通解除链接。
  int unlinkat(int dirfd, const char *relpath, int flags, const UserPerm& perm);
  // 在源父目录和目标父目录之间移动名字。
  int rename(const char *from, const char *to, const UserPerm& perm) {
    // 交给共同实现检查两端权限和替换条件。
    return do_rename(from, to, perm);
  }

  // dirs
  // 以工作目录为相对路径的起点创建目录。
  int mkdir(const char *path, mode_t mode, const UserPerm& perm) {
    // 用特殊目录号复用带目录描述符的入口。
    return mkdirat(CEPHFS_AT_FDCWD, path, mode, perm);
  }
  // 指定解析相对路径所用的目录。
  int mkdirat(int dirfd, const char *path, mode_t mode, const UserPerm& perm) {
    // 将创建模式和调用身份一起传入目录创建流程。
    return do_mkdirat(dirfd, path, mode, perm);
  }
  // 逐级创建路径中缺失的目录。
  int mkdirs(const char *path, mode_t mode, const UserPerm& perms);
  // 按目录删除规则移除目标。
  int rmdir(const char *path, const UserPerm& perms);

  // symlinks
  // 读取链接自身保存的目标文本，受字节容量限制。
  int readlink(const char *path, char *buf, loff_t size, const UserPerm& perms);
  // 相对链接名以指定目录为解析起点。
  int readlinkat(int dirfd, const char *relpath, char *buf, loff_t size, const UserPerm& perms);

  // 在工作目录语境下创建符号链接。
  int symlink(const char *target, const char *linkpath, const UserPerm& perms) {
    // 目录起点只作用于新链接路径，目标文本原样传递。
    return symlinkat(target, CEPHFS_AT_FDCWD, linkpath, perms);
  }
  // 指定新链接所在的目录语境。
  int symlinkat(const char *target, int dirfd, const char *linkpath, const UserPerm& perms) {
    // 把链接内容和待创建的名字分别交给内部实现。
    return do_symlinkat(target, dirfd, linkpath, perms);
  }

  // inode stuff
  // 将 statx 所需字段和同步策略转换为需验证的能力位。
  unsigned statx_to_mask(unsigned int flags, unsigned int want);
  // 跟随末尾链接取属性，可一并返回目录分片统计。
  int stat(const char *path, struct stat *stbuf, const UserPerm& perms,
	   frag_info_t *dirstat=0, int mask=CEPH_STAT_CAP_INODE_ALL);
  // 按需填充扩展属性结构，标志控制跟随和同步行为。
  int statx(const char *path, struct ceph_statx *stx,
	    const UserPerm& perms,
	    unsigned int want, unsigned int flags);
  // 保留末尾符号链接本身作为取属性目标。
  int lstat(const char *path, struct stat *stbuf, const UserPerm& perms,
	    frag_info_t *dirstat=0, int mask=CEPH_STAT_CAP_INODE_ALL);

  // 仅更新掩码选中的传统属性字段。
  int setattr(const char *relpath, struct stat *attr, int mask,
	      const UserPerm& perms);
  // 从扩展结构取新值，并按标志解析路径。
  int setattrx(const char *relpath, struct ceph_statx *stx, int mask,
	       const UserPerm& perms, int flags=0);
  // 经打开描述符定位要修改属性的 inode。
  int fsetattr(int fd, struct stat *attr, int mask, const UserPerm& perms);
  // 直接对打开对象应用扩展属性字段掩码。
  int fsetattrx(int fd, struct ceph_statx *stx, int mask, const UserPerm& perms);
  // 按路径修改目标模式位。
  int chmod(const char *path, mode_t mode, const UserPerm& perms);
  // 修改已打开对象的模式，无需重新解析名字。
  int fchmod(int fd, mode_t mode, const UserPerm& perms);
  // 目录描述符提供起点，标志控制末尾链接处理。
  int chmodat(int dirfd, const char *relpath, mode_t mode, int flags, const UserPerm& perms);
  // 将模式变化作用到链接本身。
  int lchmod(const char *path, mode_t mode, const UserPerm& perms);
  // 跟随链接修改属主与属组。
  int chown(const char *path, uid_t new_uid, gid_t new_gid,
	    const UserPerm& perms);
  // 按打开描述符更改归属。
  int fchown(int fd, uid_t new_uid, gid_t new_gid, const UserPerm& perms);
  // 保留链接自身作为归属变更目标。
  int lchown(const char *path, uid_t new_uid, gid_t new_gid,
	     const UserPerm& perms);
  // 从指定目录解析路径并按标志选择归属变更对象。
  int chownat(int dirfd, const char *relpath, uid_t new_uid, gid_t new_gid,
              int flags, const UserPerm& perms);
  // 用秒级时间更新目标的访问与修改时间。
  int utime(const char *path, struct utimbuf *buf, const UserPerm& perms);
  // 以秒为单位更新时间且不跟随末尾链接。
  int lutime(const char *path, struct utimbuf *buf, const UserPerm& perms);
  // 对打开对象应用秒级时间。
  int futime(int fd, struct utimbuf *buf, const UserPerm& perms);
  // 按访问、修改的次序接收两个微秒精度时间值。
  int utimes(const char *relpath, struct timeval times[2], const UserPerm& perms);
  // 以微秒精度设置链接自身的时间。
  int lutimes(const char *relpath, struct timeval times[2], const UserPerm& perms);
  // 将微秒精度时间应用于打开对象。
  int futimes(int fd, struct timeval times[2], const UserPerm& perms);
  // 按描述符提交纳秒精度的访问和修改时间。
  int futimens(int fd, struct timespec times[2], const UserPerm& perms);
  // 以指定目录为起点提交纳秒精度时间和跟随选项。
  int utimensat(int dirfd, const char *relpath, struct timespec times[2], int flags,
                const UserPerm& perms);
  // 用显式锁所有者标识申请或释放整文件锁。
  int flock(int fd, int operation, uint64_t owner);
  // 按字节设置文件长度，缩短时需协调缓存范围。
  int truncate(const char *path, loff_t size, const UserPerm& perms);
  // 查询与给定字节区间冲突的锁并回填结果。
  int getlk(int fd, struct flock *fl, uint64_t owner);
  // 设置区间锁，sleep 控制冲突时是否等待。
  int setlk(int fd, struct flock *fl, uint64_t owner, int sleep);
  
  // file ops
  // 按模式创建节点，设备节点还需传入设备号。
  int mknod(const char *path, mode_t mode, const UserPerm& perms, dev_t rdev=0);

  // 普通打开不指定新文件的数据布局。
  int open(const char *path, int flags, const UserPerm& perms, mode_t mode=0) {
    // 以零布局参数和空池名表示没有显式覆盖。
    return open(path, flags, perms, mode, 0, 0, 0, NULL);
  }
  // 创建时可指定条带单元字节数、条带数、对象字节数和池名。
  int open(const char *path, int flags, const UserPerm& perms,
	   mode_t mode, int stripe_unit, int stripe_count, int object_size,
	   const char *data_pool) {
    // 保留布局选择并从当前工作目录解析相对路径。
    return openat(CEPHFS_AT_FDCWD, path, flags, perms, mode, stripe_unit, stripe_count, object_size, data_pool);
  }
  // 基于给定目录打开，使用默认布局选择。
  int openat(int dirfd, const char *path, int flags, const UserPerm& perms, mode_t mode=0) {
    // 只补齐布局缺省值，保留调用方的目录描述符。
    return openat(dirfd, path, flags, perms, mode, 0, 0, 0, NULL);
  }
  // 汇集目录、打开标志、创建权限和数据布局。
  int openat(int dirfd, const char *path, int flags, const UserPerm& perms,
             mode_t mode, int stripe_unit, int stripe_count,
             int object_size, const char *data_pool) {
    // 内部实现区分已有目标和需要创建的目标。
    return do_openat(dirfd, path, flags, perms, mode, stripe_unit, stripe_count, object_size, data_pool);
  }

  // 借助父目录与名字的哈希定位目标 inode。
  int lookup_hash(inodeno_t ino, inodeno_t dirino, const char *name,
		  const UserPerm& perms);
  // 按 inode 号查找，可选择接收目标指针。
  int lookup_ino(inodeno_t ino, const UserPerm& perms, Inode **inode=NULL);
  // 从已知父子关系反查目录项名字。
  int lookup_name(Inode *in, Inode *parent, const UserPerm& perms);
  // 从描述符表摘除句柄并归还号码。
  int _close(int fd);
  // 关闭描述符并向调用方传递释放结果。
  int close(int fd);
  // 按基准移动打开句柄的字节位置。
  loff_t lseek(int fd, loff_t offset, int whence);
  // 默认偏移负一表示使用句柄当前位置。
  int read(int fd, char *buf, loff_t size, loff_t offset=-1);
  // 将读取结果按顺序分散到各个向量缓冲区。
  int preadv(int fd, const struct iovec *iov, int iovcnt, loff_t offset=-1);
  // 写入给定字节数，省略偏移时使用共享位置。
  int write(int fd, const char *buf, loff_t size, loff_t offset=-1);
  // 将多个输入片段按顺序写入同一文件。
  int pwritev(int fd, const struct iovec *iov, int iovcnt, loff_t offset=-1);
  // 从描述符取得目标后按字节更改长度。
  int ftruncate(int fd, loff_t size, const UserPerm& perms);
  // 仅同步数据时跳过元数据等待，同步成功后还需取走句柄异步错误。
  int fsync(int fd, bool syncdataonly);
  // 按能力掩码刷新打开对象的传统属性。
  int fstat(int fd, struct stat *stbuf, const UserPerm& perms,
	    int mask=CEPH_STAT_CAP_INODE_ALL);
  // 按需读取打开对象的扩展属性字段。
  int fstatx(int fd, struct ceph_statx *stx, const UserPerm& perms,
	     unsigned int want, unsigned int flags);
  // 相对路径从指定目录开始，按 flags 选择同步方式。
  int statxat(int dirfd, const char *relpath,
              struct ceph_statx *stx, const UserPerm& perms,
              unsigned int want, unsigned int flags);
  // 按模式处理从 offset 开始的 length 字节范围。
  int fallocate(int fd, int mode, loff_t offset, loff_t length);

  // full path xattr ops
  // 跟随链接取指定扩展属性，容量为零可查询所需长度。
  int getxattr(const char *path, const char *name, void *value, size_t size,
	       const UserPerm& perms);
  // 查询链接自身的扩展属性值。
  int lgetxattr(const char *path, const char *name, void *value, size_t size,
		const UserPerm& perms);
  // 按打开句柄读取扩展属性。
  int fgetxattr(int fd, const char *name, void *value, size_t size,
		const UserPerm& perms);
  // 将目标的属性名以零字符分隔写入缓冲区。
  int listxattr(const char *path, char *list, size_t size, const UserPerm& perms);
  // 只枚举链接自身的属性名。
  int llistxattr(const char *path, char *list, size_t size, const UserPerm& perms);
  // 使用描述符枚举属性名，避免重复走路径。
  int flistxattr(int fd, char *list, size_t size, const UserPerm& perms);
  // 从路径指向的对象移除指定属性。
  int removexattr(const char *path, const char *name, const UserPerm& perms);
  // 删除链接本身的指定属性。
  int lremovexattr(const char *path, const char *name, const UserPerm& perms);
  // 从已打开的对象删除指定属性。
  int fremovexattr(int fd, const char *name, const UserPerm& perms);
  // 传入二进制值的字节数，标志可限定只创建或只替换。
  int setxattr(const char *path, const char *name, const void *value,
	       size_t size, int flags, const UserPerm& perms);
  // 写链接本身的属性，保留创建与替换约束。
  int lsetxattr(const char *path, const char *name, const void *value,
		size_t size, int flags, const UserPerm& perms);
  // 按描述符写入指定长度的属性值。
  int fsetxattr(int fd, const char *name, const void *value, size_t size,
		int flags, const UserPerm& perms);

  // 同步客户端范围的数据和待确认的元数据。
  int sync_fs();
  // 尝试回收可释放的客户端缓存。
  int64_t drop_caches();

  // 返回路径所对应的快照编号及元数据。
  int get_snap_info(const char *path, const UserPerm &perms, SnapInfo *snap_info);

  // hpc lazyio
  // 切换句柄的宽松一致性模式。
  int lazyio(int fd, int enable);
  // 当前实现对整个句柄做数据同步，未按参数裁剪范围或透传同步错误。
  int lazyio_propagate(int fd, loff_t offset, size_t count);
  // 数据同步后尝试释放缓存，释放成功才重新获取文件大小。
  int lazyio_synchronize(int fd, loff_t offset, size_t count);

  // expose file layout
  // 从路径目标取得实际文件布局。
  int describe_layout(const char *path, file_layout_t* layout,
		      const UserPerm& perms);
  // 查询已打开文件的布局，供后续条带定位使用。
  int fdescribe_layout(int fd, file_layout_t* layout);
  // 查询指定文件字节所在条带对应的 OSD 地址。
  int get_file_stripe_address(int fd, loff_t offset, std::vector<entity_addr_t>& address);
  // 按单个字节定位实际 OSD 集合，长度返回到当前条带单元末尾的剩余字节。
  int get_file_extent_osds(int fd, loff_t off, loff_t *len, std::vector<int>& osds);
  // 从对象存储映射中查找指定 OSD 的地址。
  int get_osd_addr(int osd, entity_addr_t& addr);

  // expose mdsmap
  // 取得文件系统默认数据池的编号。
  int64_t get_default_pool_id();

  // expose osdmap
  // 查找与客户端本地地址匹配的 OSD。
  int get_local_osd();
  // 查询池配置的大小，映射中没有该池时返回不存在错误。
  int get_pool_replication(int64_t pool);
  // 将布局指定的池名解析为编号。
  int64_t get_pool_id(const char *pool_name);
  // 从池编号反查名字。
  std::string get_pool_name(int64_t pool);
  // 返回指定 OSD 在 CRUSH 层级中的位置。
  int get_osd_crush_location(int id, std::vector<std::pair<std::string, std::string> >& path);

  // 把文件字节区间拆成带对象号和对象内偏移的范围。
  int enumerate_layout(int fd, std::vector<ObjectExtent>& result,
		       loff_t length, loff_t offset);

  // 在指定目录下创建命名快照，可附带键值元数据。
  int mksnap(const char *path, const char *name, const UserPerm& perm,
             mode_t mode=0, const std::map<std::string, std::string> &metadata={});
  // 删除命名快照，调用方可要求额外的权限检查。
  int rmsnap(const char *path, const char *name, const UserPerm& perm, bool check_perms=false);
  // 按操作标志变更快照元数据键值。
  int do_snap_md_op(const char* path, const std::string& md_key,
                    const std::string& md_val, const unsigned int op_flag,
                    const UserPerm &perms);

  // cephx mds auth caps checking
  // 按客户端获得的 MDS 授权规则检查路径访问。
  int mds_check_access(std::string& path, const UserPerm& perms, int mask);

  // Inode permission checking
  // 按调用身份和请求的访问位检查 inode 权限。
  int inode_permission(const InodeRef& in, const UserPerm& perms, unsigned want);

  // expose caps
  // 从打开对象查看当前持有的能力位。
  int get_caps_issued(int fd);
  // 解析路径后查询目标已获授的能力。
  int get_caps_issued(const char *path, const UserPerm& perms);

  // 从 inode 取得所属快照编号。
  snapid_t ll_get_snapid(Inode *in);
  // 同时取得 inode 号与快照号以区分同名版本。
  vinodeno_t ll_get_vino(Inode *in) {
    // 在客户端锁下读取身份，和缓存身份映射的变更串行。
    std::lock_guard lock(client_lock);
    // 由内部接口组装完整版本标识。
    return _get_vino(in);
  }
  // get inode from faked ino
  // 将外部编号映射回缓存 inode，命中时增加低层引用。
  Inode *ll_get_inode(ino_t ino);
  // 按完整版本键查缓存，保留编号或未命中时返回空。
  Inode *ll_get_inode(vinodeno_t vino);
  // 在父目录查找名字并返回目标和传统属性。
  int ll_lookup(Inode *parent, const char *name, struct stat *attr,
		Inode **out, const UserPerm& perms);
  // 用 inode 编号发起低层查找。
  int ll_lookup_inode(struct inodeno_t ino, const UserPerm& perms, Inode **inode);
  // 查找指定快照版本，保留版本差异。
  int ll_lookup_vino(vinodeno_t vino, const UserPerm& perms, Inode **inode);
  // 查找子项时只请求调用方选择的属性字段。
  int ll_lookupx(Inode *parent, const char *name, Inode **out,
			struct ceph_statx *stx, unsigned want, unsigned flags,
			const UserPerm& perms);
  // 为上层继续持有 inode 增加低层引用。
  void ll_get(Inode *in);
  // 批量归还查找引用，根编号或挂载不可用时直接返回真。
  bool ll_forget(Inode *in, uint64_t count);
  // 等价于归还一次查找引用。
  bool ll_put(Inode *in);
  // 按快照查询持有低层引用的 inode 数，缺项返回零。
  int ll_get_snap_ref(snapid_t snap);

  // 从上层已持有的 inode 获取传统属性。
  int ll_getattr(Inode *in, struct stat *st, const UserPerm& perms);
  // 按 want 和同步标志补齐需要的字段。
  int ll_getattrx(Inode *in, struct ceph_statx *stx, unsigned int want,
		  unsigned int flags, const UserPerm& perms);
  // 以掩码筛选需要从扩展结构写回的字段。
  int ll_setattrx(Inode *in, struct ceph_statx *stx, int mask,
		  const UserPerm& perms);
  // 将传统属性更新限制在掩码指定的范围内。
  int ll_setattr(Inode *in, struct stat *st, int mask,
		 const UserPerm& perms);
  // 直接从 inode 查询命名扩展属性。
  int ll_getxattr(Inode *in, const char *name, void *value, size_t size,
		  const UserPerm& perms);
  // 校验写入条件后设置二进制扩展属性。
  int ll_setxattr(Inode *in, const char *name, const void *value, size_t size,
		  int flags, const UserPerm& perms);
  // 删除指定 inode 上的命名属性。
  int ll_removexattr(Inode *in, const char *name, const UserPerm& perms);
  // 将该 inode 的属性名列表交给上层。
  int ll_listxattr(Inode *in, char *list, size_t size, const UserPerm& perms);
  // 从目录 inode 创建带调用身份的遍历游标。
  int ll_opendir(Inode *in, int flags, dir_result_t **dirpp,
		 const UserPerm& perms);
  // 归还低层打开的目录流。
  int ll_releasedir(dir_result_t* dirp);
  // 对目录 inode 发起包含元数据的完整同步。
  int ll_fsyncdir(dir_result_t* dirp);
  // 从链接 inode 读取最多 bufsize 字节的目标内容。
  int ll_readlink(Inode *in, char *buf, size_t bufsize, const UserPerm& perms);
  // 在父目录创建节点并返回传统属性和目标引用。
  int ll_mknod(Inode *in, const char *name, mode_t mode, dev_t rdev,
	       struct stat *attr, Inode **out, const UserPerm& perms);
  // 创建节点时按字段选择回填扩展属性。
  int ll_mknodx(Inode *parent, const char *name, mode_t mode, dev_t rdev,
	        Inode **out, struct ceph_statx *stx, unsigned want,
		unsigned flags, const UserPerm& perms);
  // 以父目录和单个名字创建目录并返回新对象。
  int ll_mkdir(Inode *in, const char *name, mode_t mode, struct stat *attr,
	       Inode **out, const UserPerm& perm);
  // 目录创建成功后按需填充扩展属性。
  int ll_mkdirx(Inode *parent, const char *name, mode_t mode, Inode **out,
		struct ceph_statx *stx, unsigned want, unsigned flags,
		const UserPerm& perms);
  // 在父目录中以 name 命名链接，value 保存目标文本。
  int ll_symlink(Inode *in, const char *name, const char *value,
		 struct stat *attr, Inode **out, const UserPerm& perms);
  // 创建链接并按掩码返回新链接的属性。
  int ll_symlinkx(Inode *parent, const char *name, const char *value,
		  Inode **out, struct ceph_statx *stx, unsigned want,
		  unsigned flags, const UserPerm& perms);
  // 从指定父目录移除非目录名字。
  int ll_unlink(Inode *in, const char *name, const UserPerm& perm);
  // 从父目录删除指定子目录。
  int ll_rmdir(Inode *in, const char *name, const UserPerm& perms);
  // 两个父目录分别确定旧名和新名的作用范围。
  int ll_rename(Inode *parent, const char *name, Inode *newparent,
		const char *newname, const UserPerm& perm);
  // 在新父目录为已有 inode 建立硬链接。
  int ll_link(Inode *in, Inode *newparent, const char *newname,
	      const UserPerm& perm);
  // 打开已有 inode，创建请求须走独立入口。
  int ll_open(Inode *in, int flags, Fh **fh, const UserPerm& perms);
  // 合并创建与打开，返回目标引用和文件句柄。
  int _ll_create(Inode *parent, const char *name, mode_t mode,
	      int flags, InodeRef *in, int caps, Fh **fhp,
	      const UserPerm& perms);
  // 交付新句柄并用传统结构返回属性。
  int ll_create(Inode *parent, const char *name, mode_t mode, int flags,
		struct stat *attr, Inode **out, Fh **fhp,
		const UserPerm& perms);
  // 将打开标志与查询返回属性的标志分别传入。
  int ll_createx(Inode *parent, const char *name, mode_t mode,
		int oflags, Inode **outp, Fh **fhp,
		struct ceph_statx *stx, unsigned want, unsigned lflags,
		const UserPerm& perms);
  // 直接以块号定位对象，偏移按对象内字节计算。
  int ll_read_block(Inode *in, uint64_t blockid, char *buf,  uint64_t offset,
		    uint64_t length, file_layout_t* layout);

  // 以给定快照序列写对象，当前实现即使 sync 为零也等待完成。
  int ll_write_block(Inode *in, uint64_t blockid,
		     char* buf, uint64_t offset,
		     uint64_t length, file_layout_t* layout,
		     uint64_t snapseq, uint32_t sync);
  // 当前实现直接返回零，没有额外提交屏障。
  int ll_commit_blocks(Inode *in, uint64_t offset, uint64_t length);

  // 从低层 inode 入口查询空间统计。
  int ll_statfs(Inode *in, struct statvfs *stbuf, const UserPerm& perms);
  // 解析完整路径并将目标与请求的属性交还上层。
  int ll_walk(const char* name, Inode **i, struct ceph_statx *stx,
	       unsigned int want, unsigned int flags, const UserPerm& perms);
  // 读取每个条带单元的字节数。
  uint32_t ll_stripe_unit(Inode *in);
  // 从现有 inode 复制布局参数。
  int ll_file_layout(Inode *in, file_layout_t *layout);
  // 取得写入使用的快照序列信息。
  uint64_t ll_snap_seq(Inode *in);

  // 以文件句柄读取字节范围到缓冲链。
  int ll_read(Fh *fh, loff_t off, loff_t len, bufferlist *bl);
  // 经句柄写入连续内存中的数据。
  int ll_write(Fh *fh, loff_t off, loff_t len, const char *data);
  // 将一次读取分散到多个用户缓冲区。
  int64_t ll_readv(struct Fh *fh, const struct iovec *iov, int iovcnt, int64_t off);
  // 按向量顺序聚合写入数据。
  int64_t ll_writev(struct Fh *fh, const struct iovec *iov, int iovcnt, int64_t off);
  // 统一向量读写入口，传入完成回调可异步交付并按需追加同步。
  int64_t ll_preadv_pwritev(struct Fh *fh, const struct iovec *iov, int iovcnt,
                            int64_t offset, bool write,
                            Context *onfinish = nullptr,
                            bufferlist *blp = nullptr,
                            bool do_fsync = false, bool syncdataonly = false);
  // 将 inode 同步结果交给回调，区分仅数据和完整同步。
  int64_t nonblocking_fsync(Inode *in, bool syncdataonly, Context *onfinish);
  // 按指定基准更新句柄的共享文件位置。
  loff_t ll_lseek(Fh *fh, loff_t offset, int whence);
  // 取走句柄记录的异步错误，不能据此判断数据已同步。
  int ll_flush(Fh *fh);
  // 经句柄等待数据及所选的元数据同步。
  int ll_fsync(Fh *fh, bool syncdataonly);
  // 无需文件句柄即可按 inode 发起同步。
  int ll_sync_inode(Inode *in, bool syncdataonly);
  // 对打开文件的指定字节区间应用空间操作。
  int ll_fallocate(Fh *fh, int mode, int64_t offset, int64_t length);
  // 归还低层打开的句柄及其打开引用。
  int ll_release(Fh *fh);
  // 查询指定所有者请求的区间是否与已有锁冲突。
  int ll_getlk(Fh *fh, struct flock *fl, uint64_t owner);
  // 以句柄设置区间锁，允许选择阻塞等待。
  int ll_setlk(Fh *fh, struct flock *fl, uint64_t owner, int sleep);
  // 按所有者和命令变更整文件锁。
  int ll_flock(Fh *fh, int cmd, uint64_t owner);
  // 在已有句柄上切换宽松一致性。
  int ll_lazyio(Fh *fh, int enable);
  // 从句柄所持 inode 获取布局。
  int ll_file_layout(Fh *fh, file_layout_t *layout);
  // 将上层中断通知转交给可中断的请求。
  void ll_interrupt(void *d);
  // 告知上层是否由客户端处理创建掩码。
  bool ll_handle_umask() {
    // 启用 ACL 时须结合继承规则应用掩码。
    return acl_type != NO_ACL;
  }
// Linux 低层接口直接对 inode 设置或读取第二版加密策略，并可查询加密标记。
#if defined(__linux__)
  int ll_set_fscrypt_policy_v2(Inode *in, const struct fscrypt_policy_v2& policy);
  int ll_get_fscrypt_policy_v2(Inode *in, struct fscrypt_policy_v2* policy);
  int ll_is_encrypted(Inode *in, UserPerm& perms, char* enctag);
#endif

  // 先从条带块号推算对象号，再由当前映射选择主 OSD。
  int ll_get_stripe_osd(struct Inode *in, uint64_t blockno,
			file_layout_t* layout);
  // 用块号对每对象条带单元数取余，再换算为字节偏移。
  uint64_t ll_get_internal_offset(struct Inode *in, uint64_t blockno);

  // 取得对象存储映射中的 OSD 数量信息。
  int ll_num_osds(void);
  // 取首个地址的 IPv4 值并转换为主机字节序。
  int ll_osdaddr(int osd, uint32_t *addr);
  // 字符缓冲重载声明了输出容量，整数重载另行转换地址字节序。
  int ll_osdaddr(int osd, char* buf, size_t size);

  // 保存上层提供的回调入口及上下文。
  void _ll_register_callbacks(struct ceph_client_callback_args *args);
  // 兼容无需返回注册状态的旧调用方。
  void ll_register_callbacks(struct ceph_client_callback_args *args); // deprecated
  // 仅在未挂载阶段接受注册，挂载中、已挂载或卸载中返回忙。
  int ll_register_callbacks2(struct ceph_client_callback_args *args);
  std::pair<int, bool> test_dentry_handling(bool can_invalidate);

  // 声明需要动态观察的客户端配置键。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 按变更键更新运行期配置。
  void handle_conf_change(const ConfigProxy& conf,
	                          const std::set <std::string> &changed) override;
  // 读取委托被召回后的等待上限。
  uint32_t get_deleg_timeout() { return deleg_timeout; }
  // 超时必须小于 MDS 自动关闭会话的时间。
  int set_deleg_timeout(uint32_t timeout);
  // 在句柄上设置或归还委托，召回时回传私有上下文。
  int ll_delegation(Fh *fh, unsigned cmd, ceph_deleg_cb_t cb, void *priv);

  // 从消息通道取得当前实体名。
  entity_name_t get_myname() { return messenger->get_myname(); }
  // 在客户端锁下入队，等待时放锁，醒来重新持锁并移除栈上条件变量。
  void wait_on_list(std::list<ceph::condition_variable*>& ls);
  // 逐个通知等待者，由等待者自行出队和复查条件。
  void signal_cond_list(std::list<ceph::condition_variable*>& ls);

  // 为 Objecter 添加全局本地化读取标志，也接受零值。
  void set_filer_flags(int flags);
  // 清除 Objecter 全局本地化读取标志。
  void clear_filer_flags(int flags);

  // 拆除客户端缓存持有的引用。
  void tear_down_cache();

  // 更新建立 MDS 会话时携带的客户端元数据。
  void update_metadata(std::string const &k, std::string const &v);

  // 返回客户端在集群中的身份编号。
  client_t get_nodeid() { return whoami; }

  // 可选择返回映射后的挂载根编号或真实编号。
  inodeno_t _get_root_ino(bool fake=true);
  // 取得面向调用者的挂载根编号。
  inodeno_t get_root_ino();
  // 取得当前挂载视图的根 inode。
  Inode *get_root();

  // 初始化消息处理和客户端内部设施。
  virtual int init();
  // 停止后台工作并退出初始化状态。
  virtual void shutdown();

  // messaging
  // 按每条在途命令的判定结果完成取消，返回被取消的数量。
  int cancel_commands_if(std::regular_invocable<MDSCommandOp const&> auto && error_for_op)
  {
    // 先收集事务号，避免遍历命令表时直接删除当前项。
    std::vector<ceph_tid_t> cancel_ops;

    // 命令锁覆盖筛选、回调和删除，回复路径不能同时取走同一命令。
    std::scoped_lock cmd_lock(command_lock);
    // 从当前客户端的命令表取得在途记录。
    auto& commands = command_table.get_commands();
    // 每个事务独立判定，允许只取消失效连接上的命令。
    for (const auto &[tid, op]: commands) {
      // 判定函数返回的非零值同时作为完成结果。
      int rc = static_cast<int>(error_for_op(op));
      // 零值保留命令继续等待回复。
      if (rc) {
        // 即使没有完成回调也要移除命令。
        cancel_ops.push_back(tid);
        // 只有调用方注册了完成通知才调用它。
        if (op.on_finish)
          // 回调在锁内、删表前执行，须避免重入同一命令锁。
          op.on_finish->complete(rc);
      }
    }

    // 第一轮遍历结束后按记录的事务号清理。
    for (const auto& tid : cancel_ops)
      // 删除后迟到回复不能再由此事务号取得原操作。
      command_table.erase(tid);

    // 计数包括未设置回调的取消项。
    return cancel_ops.size();
  }

  // 按新 MDS 图筛掉目标已经失效的命令。
  void cancel_commands(const MDSMap& newmap);
  // 根据 MDS 角色变化推进会话重连和请求重发。
  void handle_mds_map(const MConstRef<MMDSMap>& m);
  // 接收完整文件系统图以解析 MDS 目标。
  void handle_fs_map(const MConstRef<MFSMap>& m);
  // 用面向客户端的文件系统图解析挂载选择。
  void handle_fs_map_user(const MConstRef<MFSMapUser>& m);
  // 检查全局或池级空间耗尽并中止受影响的写入。
  void handle_osd_map(const MConstRef<MOSDMap>& m);

  // 核对会话和目录项租约，响应服务端回收。
  void handle_lease(const MConstRef<MClientLease>& m);

  // inline data
  // 非空内联数据以版本比较保护首对象写入，空数据直接完成回调。
  int uninline_data(Inode *in, Context *onfinish);

  // file caps
  // 比较新旧能力，更新数据缓存和目录共享代次。
  void check_cap_issue(Inode *in, unsigned issued);
  // 合并指定会话对 inode 的授权、序列和快照域信息。
  void add_update_cap(Inode *in, MetaSession *session, uint64_t cap_id,
		      unsigned issued, unsigned wanted, unsigned seq, unsigned mseq,
		      inodeno_t realm, int flags, const UserPerm& perms);
  // 从 inode 拆下能力，可选择排队通知 MDS 释放。
  void remove_cap(Cap *cap, bool queue_release);
  // 清除一个 inode 上来自各个会话的能力。
  void remove_all_caps(Inode *in);
  // 会话失效时撤掉其授权并将错误传给受影响的等待者。
  void remove_session_caps(MetaSession *session, int err);
  // 脏能力转为在途并分配刷新事务号，返回本批位掩码。
  int mark_caps_flushing(Inode *in, ceph_tid_t *ptid);
  // 权威 MDS 迁移时将未确认的刷新记录转到新会话。
  void adjust_session_flushing_caps(Inode *in, MetaSession *old_s, MetaSession *new_s);
  // 推动脏能力同步，供文件系统级同步使用。
  void flush_caps_sync();
  // 向当前会话重发指定 inode 尚未确认的刷新。
  void kick_flushing_caps(Inode *in, MetaSession *session);
  // 遍历会话上挂起的 inode 恢复能力刷新。
  void kick_flushing_caps(MetaSession *session);
  // 在重连早期检查需要提前恢复的刷新。
  void early_kick_flushing_caps(MetaSession *session);
  // 先查池权限，满足 need 后只引用必需位，have 另含可用的 want 位。
  int get_caps(Fh *fh, int need, int want, int *have, loff_t endoff);
  // 汇总正在被本地引用的能力，决定哪些暂不能交回。
  int get_caps_used(Inode *in);

  // 此声明接收快照创建号和高水位，实际轨迹更新入口见 update_snap_trace。
  void maybe_update_snaprealm(SnapRealm *realm, snapid_t snap_created, snapid_t snap_highwater,
			      std::vector<snapid_t>& snaps);

  // 接收解除隔离的控制消息。
  void handle_quarantine_disable(const MConstRef<MQuarantineDisable>& m);
  // 将服务端推送的配额统计并入缓存。
  void handle_quota(const MConstRef<MClientQuota>& m);
  // 为快照通知定位有效会话并判断是否需延后。
  void handle_snap(const MConstRef<MClientSnap>& m);
  // 在已确认的会话上应用快照域变化。
  void _handle_snap(MetaSession *session, const MConstRef<MClientSnap>& m);
  // 为能力消息校验来源会话并处理延迟分派。
  void handle_caps(const MConstRef<MClientCaps>& m);
  // 按操作码将能力消息分派给对应状态转换。
  void _handle_caps(MetaSession *session, const MConstRef<MClientCaps>& m);
  // 接收新权威方导入的能力及迁移序列。
  void handle_cap_import(MetaSession *session, Inode *in, const MConstRef<MClientCaps>& m);
  // 处理旧权威方导出的能力，协调新旧授权衔接。
  void handle_cap_export(MetaSession *session, Inode *in, const MConstRef<MClientCaps>& m);
  // 按截断序列更新大小并处理失效缓存范围。
  void handle_cap_trunc(MetaSession *session, Inode *in, const MConstRef<MClientCaps>& m);
  // 根据确认事务号清理已刷新的位，保留后续更新。
  void handle_cap_flush_ack(MetaSession *session, Inode *in, Cap *cap, const MConstRef<MClientCaps>& m);
  // 匹配快照能力刷新记录并释放已确认的快照状态。
  void handle_cap_flushsnap_ack(MetaSession *session, Inode *in, const MConstRef<MClientCaps>& m);
  // 合并新授权，遇到撤回时协调正在使用的缓存和引用。
  void handle_cap_grant(MetaSession *session, Inode *in, Cap *cap, const MConstRef<MClientCaps>& m);
  // 重新安排暂缓交还能力的检查时间。
  void cap_delay_requeue(Inode *in);

  // 将使用、需求、保留及本批刷新位编码给对应 MDS。
  void send_cap(Inode *in, MetaSession *session, Cap *cap, int flags,
		int used, int want, int retain, int flush,
		ceph_tid_t flush_tid);

  // 发送快照边界上的属性和刷新标识。
  void send_flush_snap(Inode *in, MetaSession *session, snapid_t follows, CapSnap& capsnap);

  // 推送已经满足写入及数据回写条件的快照记录。
  void flush_snaps(Inode *in);
  // 本地操作开始使用能力时增加引用。
  void get_cap_ref(Inode *in, int cap);
  // 最后一个使用者退出后可继续撤回或唤醒提交等待者。
  void put_cap_ref(Inode *in, int cap);
  // 此声明提供按事务号异步等待的接口，非阻塞同步流程另由 advance 推进。
  void submit_sync_caps(Inode *in, ceph_tid_t want, Context *onfinish);
  // 等待指定 inode 截至给定事务号的刷新。
  void wait_sync_caps(Inode *in, ceph_tid_t want);
  // 跨会话等待截至指定事务号的刷新。
  void wait_sync_caps(ceph_tid_t want);
  // 快照切换前记录旧上下文对应的脏状态。
  void queue_cap_snap(Inode *in, const SnapContext &old_snapc);
  // 在先前写操作结束后补齐快照时的文件属性。
  void finish_cap_snap(Inode *in, CapSnap &capsnap, int used);

  // 安排上层目录项失效通知，删除时还要区分目标。
  void _schedule_invalidate_dentry_callback(Dentry *dn, bool del);
  // 用已保存的目录身份和名字执行异步通知。
  void _async_dentry_invalidate(vinodeno_t dirino, vinodeno_t ino, std::string& name);
  // 尝试收缩 inode 缓存，可要求上层同步失效。
  void _try_to_trim_inode(Inode *in, bool sched_inval);

  // 安排字节范围失效通知，避免直接进入外部回调。
  void _schedule_invalidate_callback(Inode *in, int64_t off, int64_t len);
  // 尝试释放整个对象集并通知上层，仍被占用的内容可能保留。
  void _invalidate_inode_cache(Inode *in);
  // 按布局拆出指定区间的对象范围，丢弃对应回写并通知上层。
  void _invalidate_inode_cache(Inode *in, int64_t off, int64_t len);
  // 通过版本标识将失效范围交给上层。
  void _async_invalidate(vinodeno_t ino, int64_t off, int64_t len);

  // 将 inode 释放通知排到回调线程。
  void _schedule_ino_release_callback(Inode *in);
  // 根据保存的版本标识执行释放回调。
  void _async_inode_release(vinodeno_t ino);

  // 没有文件缓存能力引用时才允许丢弃缓存并返回真。
  bool _release(Inode *in);

  /**
   * Initiate a flush of the data associated with the given inode.
   * If you specify a Context, you are responsible for holding an inode
   * reference for the duration of the flush. If not, _flush() will
   * take the reference for you.
   * @param in The Inode whose data you wish to flush.
   * @param c The Context you wish us to complete once the data is
   * flushed. If already flushed, this will be called in-line.
   *
   * @returns true if the data was already flushed, false otherwise.
   */
  // 无脏数据时就地回调成功，池满清除脏集后也返回真，但回调报告空间不足。
  bool _flush(Inode *in, Context *c);
  // 有脏数据且范围非空才提交，异步时释放客户端锁等待后再取回。
  void _flush_range(Inode *in, int64_t off, uint64_t size);
  // 对象集回写结束时归还缓存和缓冲写能力引用。
  void _flushed(Inode *in);
  // 在已持客户端锁的回调中由对象集反查所属 inode。
  void flush_set_callback(ObjectCacher::ObjectSet *oset);

  // 按 inode 声明的关闭释放接口，句柄释放流程见 _release_fh。
  void close_release(Inode *in);
  // 按 inode 声明的关闭确认接口，请求安全确认由 handle_client_reply 接收。
  void close_safe(Inode *in);

  // 串行化同一打开句柄上依赖共享偏移的操作。
  void lock_fh_pos(Fh *f);
  // 释放位置占用，让后续操作看到更新后的偏移。
  void unlock_fh_pos(Fh *f);

  // metadata cache
  // 根据 MDS 回复更新目录分片的分布信息。
  void update_dir_dist(Inode *in, DirStat *st, mds_rank_t from);

  // 可同时清除完整和有序标记，也可只使枚举顺序失效。
  void clear_dir_complete_and_ordered(Inode *diri, bool complete);
  // 解码一批目录项，更新目录缓存和本次请求关联的游标。
  void insert_readdir_results(MetaRequest *request, MetaSession *session,
                              Inode *diri, Inode *diri_other);
  // 将元数据回复中的路径、租约和目标并入本地缓存。
  Inode* insert_trace(MetaRequest *request, MetaSession *session);
  // 用截断序列区分新截断与普通大小变化。
  void update_inode_file_size(Inode *in, int issued, uint64_t size,
			      uint64_t truncate_seq, uint64_t truncate_size);
  // 结合时间回退序列和本地写权限合并时间属性。
  void update_inode_file_time(Inode *in, int issued, uint64_t time_warp_seq,
			      utime_t ctime, utime_t mtime, utime_t atime);

  // 按版本定位或创建 inode，并关联回复中的授权和请求身份。
  Inode *add_update_inode(InodeStat *st, utime_t ttl, MetaSession *session,
			  const UserPerm& request_perms);
  // 把名字、租约和目标挂入目录，必要时替换旧关联。
  Dentry *insert_dentry_inode(Dir *dir, const std::string& dname, LeaseStat *dlease,
			      Inode *in, utime_t from, MetaSession *session,
			      Dentry *old_dentry = NULL);
  // 从请求时间和租期推算缓存目录项的有效期。
  void update_dentry_lease(Dentry *dn, LeaseStat *dlease, utime_t from, MetaSession *session);

  // 判断对外是否需要使用替代 inode 编号。
  bool use_faked_inos() { return _use_faked_inos; }
  // 将外部编号还原为包含快照号的缓存键。
  vinodeno_t map_faked_ino(ino_t ino);

  //notify the mds to flush the mdlog
  // 推动与该 inode 上未安全确认操作有关的日志提交。
  void flush_mdlog_sync(Inode *in);
  // 向涉及未确认操作的会话推动日志提交。
  void flush_mdlog_sync();
  // 请求单个 MDS 会话刷新日志。
  void flush_mdlog(MetaSession *session);

  // 遍历会话续期，避免有效授权因超时失效。
  void renew_caps();
  // 对指定会话发出续期请求。
  void renew_caps(MetaSession *session);
  // 批量发送已排队的能力释放记录。
  void flush_cap_releases();
  // 将定期续期和归还能力放在同一轮维护中。
  void renew_and_flush_cap_releases();
  // 周期检查会话、延迟能力和待清理的缓存。
  void tick();
  // 启动执行周期维护的后台线程。
  void start_tick_thread();

  void update_read_io_size(size_t size);
  void update_write_io_size(size_t size);

  void inc_dentry_nr() {
    ++dentry_nr;
  }
  void dec_dentry_nr() {
    --dentry_nr;
  }
  void dlease_hit() {
    ++dlease_hits;
  }
  void dlease_miss() {
    ++dlease_misses;
  }
  std::tuple<uint64_t, uint64_t, uint64_t> get_dlease_hit_rates() {
    return std::make_tuple(dlease_hits, dlease_misses, dentry_nr);
  }

  void cap_hit() {
    ++cap_hits;
  }
  void cap_miss() {
    ++cap_misses;
  }
  std::pair<uint64_t, uint64_t> get_cap_hit_rates() {
    return std::make_pair(cap_hits, cap_misses);
  }

  void inc_caps() {
    if (logger)
      logger->inc(l_c_caps);
  }
  void dec_caps() {
    if (logger)
      logger->dec(l_c_caps);
  }
  void inc_caps_grant() {
    if (logger)
      logger->inc(l_c_caps_grant);
  }
  void inc_caps_revoke() {
    if (logger)
      logger->inc(l_c_caps_revoke);
  }
  void inc_caps_release() {
    if (logger)
      logger->inc(l_c_caps_release);
  }
  void inc_aio_in_flight() {
    if (!logger) {
      return;
    }
    auto cur = aio_in_flight.fetch_add(1, std::memory_order_relaxed) + 1;
    logger->inc(l_c_aio_in_flight);
    // set_max is lock-free so the peak never goes backwards under races.
    logger->set_max(l_c_aio_in_flight_peak, cur);
  }
  void dec_aio_in_flight() {
    if (!logger) {
      return;
    }
    auto prev = aio_in_flight.fetch_sub(1, std::memory_order_relaxed);
    ceph_assert(prev > 0);
    logger->dec(l_c_aio_in_flight);
  }
  void inc_sync_in_flight() {
    if (!logger) {
      return;
    }
    auto cur = sync_in_flight.fetch_add(1, std::memory_order_relaxed) + 1;
    logger->inc(l_c_sync_in_flight);
    logger->set_max(l_c_sync_in_flight_peak, cur);
  }
  void dec_sync_in_flight() {
    if (!logger) {
      return;
    }
    auto prev = sync_in_flight.fetch_sub(1, std::memory_order_relaxed);
    ceph_assert(prev > 0);
    logger->dec(l_c_sync_in_flight);
  }

  void inc_opened_files() {
    ++opened_files;
  }
  void dec_opened_files() {
    --opened_files;
  }
  std::pair<uint64_t, uint64_t> get_opened_files_rates() {
    return std::make_pair(opened_files, inode_map.size());
  }

  void inc_pinned_icaps() {
    ++pinned_icaps;
  }
  void dec_pinned_icaps(uint64_t nr=1) {
    pinned_icaps -= nr;
  }
  std::pair<uint64_t, uint64_t> get_pinned_icaps_rates() {
    return std::make_pair(pinned_icaps, inode_map.size());
  }

  void inc_opened_inodes() {
    ++opened_inodes;
  }
  void dec_opened_inodes() {
    --opened_inodes;
  }
  std::pair<uint64_t, uint64_t> get_opened_inodes_rates() {
    return std::make_pair(opened_inodes, inode_map.size());
  }

  // 标记调用来自 FUSE，后续据此决定谁检查访问权限。
  void set_is_fuse() {
    is_fuse = true;
  }
  // 向挂载方提供是否使用内核默认权限检查的选择。
  bool get_fuse_default_permissions() const {
    return fuse_default_permissions;
  }

  // 查询客户端是否启用对加密文件的特殊访问处理。
  bool get_fscrypt_as() const {
    return fscrypt_as;
  }

  /* timer_lock for 'timer' */
  // 串行化定时事件的增删及触发，区别于保护会话的客户端锁。
  ceph::mutex timer_lock = ceph::make_mutex("Client::timer_lock");
  // 承载需要在截止时间触发的客户端事件。
  SafeTimer timer;

  /* tick thread */
  // 周期执行 tick，关闭时需先让维护循环退出。
  std::thread upkeeper;
  // 使维护线程可在下一周期到来前被唤醒。
  ceph::condition_variable upkeep_cond;
  // 停止请求让线程退出循环而非继续安排下一轮。
  bool tick_thread_stopped = false;

  std::unique_ptr<PerfCounters> logger;
  std::unique_ptr<PerfCounters> readahead_logger;
  std::atomic<uint64_t> aio_in_flight{0};
  std::atomic<uint64_t> sync_in_flight{0};
  // 保存 MDS 角色和会话参数，Linux 客户端还单独持有文件加密服务。
  std::unique_ptr<MDSMap> mdsmap;
#if defined(__linux__)
  std::unique_ptr<FSCrypt> fscrypt;
#endif
  bool _collect_and_send_global_metrics;


protected:
  // 创建对象时携带的两类加密元数据。
  struct FSCrypt_Options {
    // 保存随创建请求传递的加密认证上下文。
    std::vector<uint8_t> fscrypt_auth;
    // 保存文件数据加密所需的附加信息。
    std::vector<uint8_t> fscrypt_file;
  };

  // 同时保留父目录、末项和目标，允许创建路径的末项尚不存在。
  struct walk_dentry_result {
    // 持有解析出的目录项，跨等待仍能引用该项。
    DentryRef dn;
    // 现有目标的引用，允许缺失末项时可能为空。
    InodeRef target;
    // 保存发起创建、删除和重命名请求所需的父目录。
    InodeRef diri;
    // 保存用于目录查找的末项名。
    std::string dname;
    // 名字经过转换时另存对应的备用名。
    std::string alternate_name;

    // 由父目录和末项构造要发送的文件路径。
    filepath getpath() const;
    void print(std::ostream& os) const;
  };

  // 会话回收回复到达时唤醒等待回收结果的调用者。
  std::list<ceph::condition_variable*> waiting_for_reclaim;
  /* Flags for check_caps() */
  // 即使还在延迟归还期限内也推动能力更新。
  static const unsigned CHECK_CAPS_NODELAY = 0x1;
  // 在刷新消息上请求同步处理，确认仍由回复路径接收。
  static const unsigned CHECK_CAPS_SYNCHRONOUS = 0x2;

  // 比较已授予、正在使用和仍需的能力，决定申请、刷新或归还。
  void check_caps(const InodeRef& in, unsigned flags);

  // 按父目录规则转换查找名，必要时保留原名。
  bool _wrap_name(Inode& diri, std::string& dname, std::string& alternate_name);
  // 将存储名和备用名还原成对上层可见的名字。
  std::string _unwrap_name(Inode& diri, const std::string& dname, const std::string& alternate_name);

  // 记录能力消息必须遵守的 OSD 图版本下限。
  void set_cap_epoch_barrier(epoch_t e);

  // 按事务号找到命令并交付回复内容和返回码。
  bool handle_command_reply(const MConstRef<MCommandReply>& m);
  // 按用途获取用户视图或完整文件系统图。
  int fetch_fsmap(bool user);
  // 把名字、编号或通配选择展开为目标 MDS 实例列表。
  int resolve_mds(
      const std::string &mds_spec,
      std::vector<mds_gid_t> *targets);

  // 会话元数据的导出接口声明，挂载时由 populate_metadata 填入信息。
  void get_session_metadata(std::map<std::string, std::string> *meta) const;
  // 打开和过期两种状态都计为已有会话，不能据此推断租约仍有效。
  bool have_open_session(mds_rank_t mds);
  // 跟踪会话收到的服务端推送序号。
  void got_mds_push(MetaSession *s);
  // 同时匹配 rank 和连接，避免旧连接回包污染新会话。
  MetaSessionRef _get_mds_session(mds_rank_t mds, Connection *con);  ///< return session for mds *and* con; null otherwise
  // 复用现有会话或启动打开流程，调用方仍需检查状态。
  MetaSessionRef _get_or_open_mds_session(mds_rank_t mds);
  // 建立对应 rank 的连接并发送会话打开请求。
  MetaSessionRef _open_mds_session(mds_rank_t mds);
  // 发起关闭，等待对端确认或连接清理。
  void _close_mds_session(MetaSession *s);
  // 清除延迟消息和授权，唤醒等待者，拒绝状态可保留用于后续判错。
  void _closed_mds_session(MetaSession *s, int err=0, bool rejected=false);
  // 在客户端锁下检查是否还有过期会话。
  bool _any_stale_sessions() const;
  // 清掉已拒绝的记录，并对过期会话执行关闭收尾。
  void _kick_stale_sessions();
  // 处理打开、续期和关闭等会话状态消息。
  void handle_client_session(const MConstRef<MClientSession>& m);
  // 打开回复到达前暂存依赖协商特性的推送，返回真表示已入队。
  bool maybe_defer_mds_msg(MetaSession *session, const MessageConstRef& m);
  // 协商完成后按接收次序重放能力和快照消息。
  void replay_deferred_mds_msgs(MetaSession *session);
  // 重连时向 MDS 重建客户端持有的能力和快照域等状态。
  void send_reconnect(MetaSession *s);
  // 重放已经给调用者结果但尚未收到安全确认的请求。
  void resend_unsafe_requests(MetaSession *s);
  // 等待先前的非安全回复取得最终确认。
  void wait_unsafe_requests();

  void dump_mds_requests(Formatter *f);
  void dump_mds_sessions(Formatter *f, bool cap_dump=false);

  // path traversal for testing, looking at walk_dentry_result (dn is not
  // returned)
  // 按路径返回末项上下文，默认跟随末尾的符号链接。
  int walk(std::string_view path, struct walk_dentry_result* result, const UserPerm& perms, bool followsym=true);

  // 登记请求并按身份选路，转发后重新选择会话，缺少所需特性则中止。
  int make_request(MetaRequest *req, const UserPerm& perms,
                   InodeRef *ptarget = 0, bool *pcreated = 0,
                   mds_rank_t use_mds=-1, bufferlist *pdirbl=0,
                   size_t feature_needed=ULONG_MAX);
  // 归还一份请求引用，末次归还时释放关联对象。
  void put_request(MetaRequest *request);
  // 从在途表移除事务并推进最老未完成事务号。
  void unregister_request(MetaRequest *request);

  // 检查回复能否提供所需目标和创建结果，必要时补查。
  int verify_reply_trace(int r, MetaSession *session, MetaRequest *request,
			 const MConstRef<MClientReply>& reply,
			 InodeRef *ptarget, bool *pcreated,
			 const UserPerm& perms);
  // 在请求中捎带目标 MDS 可收回的能力和租约。
  void encode_cap_releases(MetaRequest *request, mds_rank_t mds);
  // 排除仍在使用或受保留条件保护的位后编码 inode 释放记录。
  int encode_inode_release(Inode *in, MetaRequest *req,
			   mds_rank_t mds, int drop,
			   int unless,int force=0);
  // 将目录项租约和父目录的能力释放关联到同一请求。
  void encode_dentry_release(Dentry *dn, MetaRequest *req,
			     mds_rank_t mds, int drop, int unless);
  // 综合转发指示、权威归属和目录哈希选择目标 rank。
  mds_rank_t choose_target_mds(MetaRequest *req, Inode** phash_diri=NULL);
  // 预先建立与可能接收迁移的 MDS 的联系。
  void connect_mds_targets(mds_rank_t mds);
  // 将报文送往已选会话，重发时可省略释放记录。
  void send_request(MetaRequest *request, MetaSession *session,
		    bool drop_cap_releases=false);
  // 用请求身份、事务号和重试状态组装协议消息。
  MRef<MClientRequest> build_client_request(MetaRequest *request, mds_rank_t mds);
  // 会话恢复后重新推动新请求，已收到非安全回复的另行重放。
  void kick_requests(MetaSession *session);
  // 关闭时唤醒可重试的调用者，未获安全确认的操作记录异步错误。
  void kick_requests_closed(MetaSession *session);
  // 将转发目标写回在途请求并唤醒选路循环。
  void handle_client_request_forward(const MConstRef<MClientRequestForward>& reply);
  // 忽略错会话和重复非安全回复，安全确认后才注销请求。
  void handle_client_reply(const MConstRef<MClientReply>& reply);
  // 判断是否还需把未确认操作挂到父目录以供同步等待。
  bool is_dir_operation(MetaRequest *request);

  // 允许创建时可缺失末项，取得句柄后才分配描述符并登记到表中。
  int create_and_open(int dirfd, const char *relpath, int flags, const UserPerm& perms,
                      mode_t mode, int stripe_unit, int stripe_count, int object_size,
                      const char *data_pool, std::string alternate_name,
                      FSCrypt_Options fscrypt_options={});

  // 解析父目录并把备用名和加密信息带入目录创建。
  int do_mkdirat(int dirfd, const char *relpath, mode_t mode, const UserPerm& perm, std::string alternate_name="", FSCrypt_Options fscrypt_options={});
  // 查验两端目录项后提交重命名。
  int do_rename(const char *from, const char *to, const UserPerm& perm, std::string alternate_name="");
  // 解析已有目标与新名字，检查硬链接限制。
  int do_link(const char *existing, const char *newname, const UserPerm& perm, std::string alternate_name="");
  // 创建时分开处理目标文本和新链接名。
  int do_symlinkat(const char *target, int dirfd, const char *linkpath, const UserPerm& perms, std::string alternate_name="", FSCrypt_Options fscrypt_options={});
  // 按打开标志选择创建或复用路径，成功才交付描述符。
  int do_openat(int dirfd, const char *path, int flags, const UserPerm& perms, mode_t mode, int stripe_unit, int stripe_count, int object_size, const char *data_pool, std::string alternate_name="", FSCrypt_Options fscrypt_options={});

  // 逐分量遍历时由调用场景决定末项要求。
  struct PathWalk_ExtraOptions {
    // 默认解析最后一个符号链接。
    bool followsym = true;
    // 请求目标额外具备的属性能力位。
    unsigned int mask = 0;
    // 标记重命名查找，区别于遇到进行中重命名的普通查找。
    bool is_rename = false;
    // 创建类操作可放宽末项必须存在的要求。
    bool require_target = true;
  };
  // 从给定目录解析各分量，保留最后一步的父子关系。
  int path_walk(InodeRef dirinode, const filepath& fp, struct walk_dentry_result* result, const UserPerm& perms, const PathWalk_ExtraOptions& extra_options, std::string trimmed_path=std::string());
  // 仅需最终 inode 时采用这个简化出口。
  int path_walk(InodeRef dirinode, const filepath& fp, InodeRef *end, const UserPerm& perms, const PathWalk_ExtraOptions& extra_options);

  // fake inode number for 32-bits ino_t
  // 为当前版本分配外部可用的替代编号。
  void _assign_faked_ino(Inode *in);
  // 单独处理挂载根对外使用的编号。
  void _assign_faked_root(Inode *in);
  // 移除版本映射并归还可复用的编号。
  void _release_faked_ino(Inode *in);
  // 重建替代编号的分配状态。
  void _reset_faked_inos();
  // 从外部编号恢复真实 inode 号及快照号。
  vinodeno_t _map_faked_ino(ino_t ino);

  // Optional extra metadata about me to send to the MDS
  // 在打开会话前把挂载根等信息加入客户端声明。
  void populate_metadata(const std::string &mount_root);

  // 取得快照域引用，缺失时建立记录。
  SnapRealm *get_snap_realm(inodeno_t r);
  // 只查已有快照域，避免探测时创建新记录。
  SnapRealm *get_snap_realm_maybe(inodeno_t r);
  // 归还快照域引用，末次释放还需处理父域关联。
  void put_snap_realm(SnapRealm *realm);
  // 父域变化时调整引用和子域关系。
  bool adjust_realm_parent(SnapRealm *realm, inodeno_t parent);
  // 按服务端轨迹更新域层次，切换前可要求刷新旧快照状态。
  void update_snap_trace(MetaSession *session, const bufferlist& bl, SnapRealm **realm_ret, bool must_flush=true);
  // 使本域和继承其快照的子域重新计算上下文。
  void invalidate_snaprealm_and_children(SnapRealm *realm);

  // 用真实目录更新对应虚拟快照目录的属性。
  void refresh_snapdir_attrs(Inode *in, Inode *diri);
  // 取得当前目录对应的快照目录引用。
  InodeRef open_snapdir(const InodeRef& diri);

  // 从客户端自己的空闲区间分配描述符。
  int get_fd() {
    // 选择首个空闲区间的起点。
    int fd = free_fd_set.range_start();
    // 在号码交给调用者前从空闲集合扣除一个位置。
    free_fd_set.erase(fd, 1);
    // 号码分配与登记句柄分开完成。
    return fd;
  }
  // 关闭后将号码交回空闲区间。
  void put_fd(int fd) {
    // 归还单个编号，邻接区间可重新合并。
    free_fd_set.insert(fd, 1);
  }

  /*
   * Resolve file descriptor, or return NULL.
   */
  // 在描述符表中借用句柄，查找本身不增加引用。
  Fh *get_filehandle(int fd) {
    // 按本客户端的描述符定位打开记录。
    auto it = fd_map.find(fd);
    // 已关闭或未分配的号码不能解引用。
    if (it == fd_map.end())
      return NULL;
    // 返回表中已有句柄，跨解锁使用需另行保活。
    return it->second;
  }
  // 解析描述符并取得可独立持有的 inode 引用。
  int get_fd_inode(int fd, InodeRef *in);
  // 判断低层调用交回的句柄是否仍登记为打开。
  bool _ll_fh_exists(Fh *f) {
    // 按指针查集合，无需先解引用可能已释放的句柄。
    return ll_unclosed_fh_set.count(f);
  }

  // helpers
  // 会话能力状态变化后让等待者重新检查授权。
  void wake_up_session_caps(MetaSession *s, bool reconnect);

  // 在列表中登记完成上下文，放开客户端锁等到回调置位。
  void wait_on_context_list(std::vector<Context*>& ls);
  // 通知一批等待同一状态变化的上下文。
  void signal_context_list(std::vector<Context*>& ls) {
    // 以零完成本批等待，具体条件由恢复执行的调用者检查。
    finish_contexts(cct, ls, 0);
  }
  // 通知等待该 inode 能力变化的操作。
  void signal_caps_inode(Inode *in);

  // -- metadata cache stuff

  // decrease inode ref.  delete if dangling.
  // 实际扣减累计引用，在末次释放时拆除缓存关系。
  void _put_inode(Inode *in, int n);
  // 在客户端锁下取走延迟归还批次，按需唤醒卸载者。
  void delay_put_inodes(bool wakeup=false);
  // 将待归还次数累加到延迟表，暂不直接销毁 inode。
  void put_inode(Inode *in, int n=1);
  // 仅关闭空目录缓存，归还父目录项和目录 inode 的引用。
  void close_dir(Dir *dir);

  // 为选定文件系统订阅 MDS 图。
  int subscribe_mdsmap(const std::string &fs_name="");

  // 用指定错误中止现有元数据会话。
  void _abort_mds_sessions(int err);

  // same as unmount() but for when the client_lock is already held
  // 先阻止新读者并排空已有引用，再按正常或中止模式卸载。
  void _unmount(bool abort);

  //int get_cache_size() { return lru.lru_get_size(); }

  /**
   * Don't call this with in==NULL, use get_or_create for that
   * leave dn set to default NULL unless you're trying to add
   * a new inode to a pre-created Dentry
   */
  // 在本地目录缓存挂接已有 inode，可复用预留的目录项。
  Dentry* link(Dir *dir, const std::string& name, Inode *in, Dentry *dn);
  // 拆除缓存关联，调用者分别选择保留目录或空目录项。
  void unlink(Dentry *dn, bool keepdir, bool keepdentry);

  // 将 inode 属性投影到传统结构，还可输出目录和递归统计。
  int fill_stat(Inode *in, struct stat *st, frag_info_t *dirstat=0, nest_info_t *rstat=0);
  // 引用版本在填充期间保活 inode。
  int fill_stat(const InodeRef& in, struct stat *st, frag_info_t *dirstat=0, nest_info_t *rstat=0) {
    // 借出底层指针复用相同的属性转换。
    return fill_stat(in.get(), st, dirstat, rstat);
  }

  // 按字段掩码填充扩展属性结构。
  void fill_statx(Inode *in, unsigned int mask, struct ceph_statx *stx);
  // 用强引用覆盖整个属性读取过程。
  void fill_statx(const InodeRef& in, unsigned int mask, struct ceph_statx *stx) {
    // 将掩码原样传给底层填充函数。
    return fill_statx(in.get(), mask, stx);
  }

  // 访问目录项后调整它在淘汰队列中的位置。
  void touch_dn(Dentry *dn);

  // trim cache.
  // 收缩本地目录项缓存，可同时请求收缩内核缓存。
  void trim_cache(bool trim_kernel_dcache=false);
  // 在重连前按会话清理可丢弃项。
  void trim_cache_for_reconnect(MetaSession *s);
  // 从缓存淘汰单个目录项并解除目标关联。
  void trim_dentry(Dentry *dn);
  // 按服务端要求将会话持有的能力数向上限收缩。
  void trim_caps(MetaSession *s, uint64_t max);
  // 请求上层使内核目录项缓存失效。
  void _invalidate_kernel_dcache();
  // 清除子项不存在的缓存记录，避免沿用旧的否定结果。
  void _trim_negative_child_dentries(const InodeRef& in);

  void dump_inode(Formatter *f, Inode *in, set<Inode*>& did, bool disconnected);
  void dump_cache(Formatter *f);  // debug

  // force read-only
  // 会话被强制只读后使写入路径重新判断可用权限。
  void force_session_readonly(MetaSession *s);

  void dump_status(Formatter *f);  // debug
  void dump_subvolume_metrics(Formatter* f);

  // 根据消息类型分派到图更新、会话、请求及能力处理入口。
  Dispatcher::dispatch_result_t ms_dispatch2(const MessageRef& m) override;

  // 连接建立通知仅记录连接，实际会话状态由后续消息推进。
  void ms_handle_connect(Connection *con) override;
  // 本端重置时仅取消此连接上的一次性命令，回调收到管道断开错误。
  bool ms_handle_reset(Connection *con) override;
  // 对端丢失连接状态时重新评估仍在途的操作。
  void ms_handle_remote_reset(Connection *con) override;
  // 连接被拒时清理相应的一次性命令。
  bool ms_handle_refused(Connection *con) override;

  // 通过监视器认证取得客户端身份。
  int authenticate();

  // 沿目录层次寻找启用了指定类型配额的根。
  Inode* get_quota_root(Inode *in, const UserPerm& perms, quota_max_t type=QUOTA_ANY);
  // 将给定条件应用于相关配额根，检查祖先限制。
  bool check_quota_condition(Inode *in, const UserPerm& perms,
			     std::function<bool (const Inode &)> test);
  // 判断再创建目录项是否受文件数配额限制。
  bool is_quota_files_exceeded(Inode *in, const UserPerm& perms);
  // 以新增字节量判断是否超出空间配额。
  bool is_quota_bytes_exceeded(Inode *in, int64_t new_bytes,
			       const UserPerm& perms);
  // 接近字节限额时提示写入路径及时上报大小。
  bool is_quota_bytes_approaching(Inode *in, const UserPerm& perms);

  // 按数据池及命名空间检查请求需要的对象访问权限。
  int check_pool_perm(Inode *in, int need);

  // 保存会话回收的错误和目标信息并通知等待者。
  void handle_client_reclaim_reply(const MConstRef<MClientReclaimReply>& reply);

  /**
   * Call this when an OSDMap is seen with a full flag (global or per pool)
   * set.
   *
   * @param pool the pool ID affected, or -1 if all.
   */
  // 取消受影响的对象写，清除脏集并记录空间不足和图版本屏障。
  void _handle_full_flag(int64_t pool);

  // 发起会话关闭并等待相关记录清理。
  void _close_sessions();

  // 启动完成队列，建立使用 Objecter 的文件访问接口。
  void _pre_init();

  /**
   * The basic housekeeping parts of init (perf counters, admin socket)
   * that is independent of how objecters/monclient/messengers are
   * being set up.
   */
  // 完成各初始化方式共用的客户端设施注册。
  void _finish_init();


  // global client lock
  //  - protects Client and buffer cache both!
  // 串行化请求表、会话和缓存变更，等待回包时放锁以便分派线程推进。
  ceph::mutex client_lock = ceph::make_mutex("Client::client_lock");

  // 按快照统计仍有低层引用的 inode 数，同一 inode 只在首次持有时计入。
  std::map<snapid_t, int> ll_snap_ref;

  // 持有挂载视图的根，子目录挂载时可与文件系统根不同。
  InodeRef               root = nullptr;
  // 保存挂载根以上的父级引用，供向上解析使用。
  map<Inode*, InodeRef>  root_parents;
  // 标识已建立的根祖先链顶端。
  Inode*                 root_ancestor = nullptr;
  // 按访问顺序淘汰目录项，inode 寿命另由引用决定。
  LRU                    lru;    // lru list of Dentry's in our local metadata cache.

  // 以强引用保存相对路径的默认起点。
  InodeRef cwd;

  // 未走对象缓存时由 Filer 按布局拆分文件范围。
  std::unique_ptr<Filer>             filer;
  // 与客户端共用互斥锁，按 inode 对象集管理读缓存、脏数据和在途回写。
  std::unique_ptr<ObjectCacher>      objectcacher;
  // 将对象读写转交 Objecter，经完成队列重新取得客户端锁后通知缓存。
  std::unique_ptr<WritebackHandler>  writeback_handler;

  // 承载与 MDS 的连接和协议消息。
  Messenger *messenger;
  // 提供集群认证及文件系统图订阅。
  MonClient *monclient;
  // 由文件直写和缓存回写共用的对象请求接口。
  Objecter  *objecter;

  // 保存集群分配的客户端编号。
  client_t whoami;


  /* The state migration mechanism */
  // 两组阶段共用枚举值，各状态对象只接受本组的转换。
  enum _state {
    /* For the initialize_state */
    // 新建和关闭后都从此状态开始。
    CLIENT_NEW, // The initial state for the initialize_state or after Client::shutdown()
    // 首个初始化写者占用准备阶段。
    CLIENT_INITIALIZING, // At the beginning of the Client::init()
    // 初始化完成后才接纳依赖客户端设施的读者。
    CLIENT_INITIALIZED, // At the end of CLient::init()

    /* For the mount_state */
    // 初始状态和卸载收尾都允许发起挂载。
    CLIENT_UNMOUNTED, // The initial state for the mount_state or after unmounted
    // 挂载过程自身已可使用要求此阶段的内部接口。
    CLIENT_MOUNTING, // At the beginning of Client::mount()
    // 根目录准备完成后发布挂载成功。
    CLIENT_MOUNTED, // At the end of Client::mount()
    // 先拒绝新读者，随后等待已有操作退出。
    CLIENT_UNMOUNTING, // At the beginning of the Client::_unmout()
  };

  // 为两种状态检查提供相同的状态参数类型。
  typedef enum _state state_t;
  // 读引用离开作用域时减计数，最后一个读者唤醒等待的写者。
  using RWRef_t = RWRef<state_t>;

  // 在独立状态锁下决定挂载读者能否进入和谁负责阶段转换。
  struct mount_state_t : public RWRefState<state_t> {
    public:
      // 将初始化阶段的枚举值排除在挂载状态之外。
      bool is_valid_state(state_t state) const override {
        switch (state) {
	  // 以下四个阶段覆盖一次完整的挂载和卸载。
	  case Client::CLIENT_MOUNTING:
	  case Client::CLIENT_MOUNTED:
	  case Client::CLIENT_UNMOUNTING:
	  case Client::CLIENT_UNMOUNTED:
            return true;
          default:
            // 拒绝不属于挂载流程的状态值。
            return false;
        }
      }

      // 读者必须以挂载中作为最低进入条件。
      int check_reader_state(state_t require) const override {
        // 挂载中和已挂载都能登记读引用，卸载开始即停止接纳。
        if (require == Client::CLIENT_MOUNTING &&
            (state == Client::CLIENT_MOUNTING || state == Client::CLIENT_MOUNTED))
          return true;
        else
          // 其他要求也不满足，即使请求值恰好等于当前阶段。
          return false;
      }

      /* The state migration check */
      // 只有命中允许的相邻转换才成为首个写者。
      int check_writer_state(state_t require) const override {
        // 从未挂载进入挂载准备，避免重复启动。
        if (require == Client::CLIENT_MOUNTING &&
            state == Client::CLIENT_UNMOUNTED)
          return true;
	// 只有正在挂载的实例可以进入已挂载。
	else if (require == Client::CLIENT_MOUNTED &&
            state == Client::CLIENT_MOUNTING)
          return true;
	// 卸载只从已挂载阶段开始。
	else if (require == Client::CLIENT_UNMOUNTING &&
            state == Client::CLIENT_MOUNTED)
          return true;
	// 在卸载阶段结束后重新允许挂载。
	else if (require == Client::CLIENT_UNMOUNTED &&
            state == Client::CLIENT_UNMOUNTING)
          return true;
        else
          // 重复或跨阶段请求不取得首个写者身份。
          return false;
      }

      // 将初始阶段、锁名和已有读者数交给共享状态管理。
      mount_state_t(state_t state, const char *lockname, uint64_t reader_cnt=0)
        : RWRefState (state, lockname, reader_cnt) {}
      ~mount_state_t() {}
  };

  // 初始化读者单独计数，使关闭能够等待在途使用者。
  struct initialize_state_t : public RWRefState<state_t> {
    public:
      // 只接受初始化流程内的状态。
      bool is_valid_state(state_t state) const override {
        switch (state) {
	  // 三个合法值覆盖新建、准备和就绪。
	  case Client::CLIENT_NEW:
          case Client::CLIENT_INITIALIZING:
	  case Client::CLIENT_INITIALIZED:
            return true;
          default:
            // 挂载阶段的值不能用于初始化检查。
            return false;
        }
      }

      // 只有客户端设施就绪时才能取得初始化读引用。
      int check_reader_state(state_t require) const override {
        // 在本组合法状态中只有已初始化达到此下限。
        if (require == Client::CLIENT_INITIALIZED &&
            state >= Client::CLIENT_INITIALIZED)
          return true;
        else
          // 初始化未完成或要求不匹配时不计入读者。
          return false;
      }

      /* The state migration check */
      // 为初始化及关闭选择负责改变阶段的写者。
      int check_writer_state(state_t require) const override {
        // 从新建状态开始准备，重复初始化不再取得主导权。
        if (require == Client::CLIENT_INITIALIZING &&
            (state == Client::CLIENT_NEW))
          return true;
	// 仅准备中的实例可发布就绪。
	else if (require == Client::CLIENT_INITIALIZED &&
            (state == Client::CLIENT_INITIALIZING))
          return true;
	// 关闭时先退回新建状态以阻止新读者进入。
	else if (require == Client::CLIENT_NEW &&
            (state == Client::CLIENT_INITIALIZED))
          return true;
        else
          // 不匹配的转换不会覆盖当前状态。
          return false;
      }

      // 建立初始化专用的状态锁及读者计数。
      initialize_state_t(state_t state, const char *lockname, uint64_t reader_cnt=0)
        : RWRefState (state, lockname, reader_cnt) {}
      ~initialize_state_t() {}
  };

  // 控制文件系统操作与卸载间的互斥阶段。
  struct mount_state_t mount_state;
  // 控制客户端内部设施的初始化和关闭。
  struct initialize_state_t initialize_state;

  int get_injected_write_delay_secs() const {
    return injected_write_delay_secs;
  }

private:
  // 汇合缓存读和直接读的非阻塞结果，统一归还能力和位置占用。
  class C_Read_Finisher : public Context {
  public:
    // 标记已进入读完成收尾，最终通知后对象会自销毁。
    bool iofinished;
    // 成功才推进共享位置，失败也要释放读引用并通知调用者。
    void finish_io(int r);

    // 保存跨回调需要的句柄、范围和能力信息。
    C_Read_Finisher(Client *clnt, Context *onfinish, Context *iofinish,
                    bool is_read_async, int have_caps, bool movepos,
                    Fh *f, Inode *in, uint64_t fpos,
                    int64_t offset, uint64_t size)
      : clnt(clnt), onfinish(onfinish), iofinish(iofinish),
        is_read_async(is_read_async), have_caps(have_caps), f(f), in(in),
        start(mono_clock_now()), fpos(fpos), offset(offset), size(size), movepos(movepos) {
      // 构造时尚未收到下层读取结果。
      iofinished = false;
    }

    // 普通 Context 入口为空，真正的读结果由适配器传给 finish_io。
    void finish(int r) override {
      // We need to override finish, but have nothing to do.
    }

  private:
    // 通过发起客户端归还能力和解除位置占用。
    Client *clnt;
    // 最终接收字节数或负错误码的上层回调。
    Context *onfinish;
    // 保存下层读完成适配器的指针。
    Context *iofinish;
    // 保存提交时的读取路径标记，当前两支共用后续收尾步骤。
    bool is_read_async;
    // 取得过读能力才在收尾时归还对应引用。
    int have_caps;
    // 隐式偏移读取需要更新此句柄的位置。
    Fh *f;
    // 从此 inode 归还文件读能力。
    Inode *in;
    // 从构造时的单调时间计算跨回调耗时。
    utime_t start;
    // 记录提交时的句柄位置，实际推进以本次读取起点为准。
    uint64_t fpos;
    // 文件中的读取起点，成功时加上实际读取字节数。
    int64_t offset;
    // 保存本次请求的字节数，短读时可能大于返回值。
    uint64_t size;
    // 只有使用共享位置的读才需更新并解锁位置。
    bool movepos;
  };

  // 将一次下层读回调接到统一收尾对象。
  struct CRF_iofinish : public Context {
    // 指向本次读取的收尾对象，提交前由发起方回填。
    Client::C_Read_Finisher *CRF;

    // 先创建回调再绑定尚待构造的收尾对象。
    CRF_iofinish()
      : CRF(nullptr) {}

    // 将读结果交给负责释放资源的一方。
    void finish(int r) override {
      // 调用结束时收尾对象可能已销毁。
      CRF->finish_io(r);
    }
  };

  // 用多轮回调实现直接读取的短读、空洞和文件尾检查。
  class C_Read_Sync_NonBlocking : public Context {
  // When operating in non-blocking mode, what used to be done by _read_sync
  // still needs to be handled, but it needs to be handled without blocking
  // while still following the semantics. Note that _read_sync is actually
  // asynchronous. it just uses condition variables to wait. Now instead, we use
  // this Context class to synchronize the steps.
  //
  // The steps will be accomplished by complete/finish being called to complete
  // each step, with complete only releasing this object once all is finally
  // complete.
  public:
    // 该身份字段未列入下方构造函数的初始化列表。
    client_t const whoami;
    // 记录原始范围和输出缓冲，重试时沿用同一状态。
    C_Read_Sync_NonBlocking(Client *clnt, Context *onfinish, Fh *f, Inode *in,
                            uint64_t fpos, uint64_t off, uint64_t len,
                            bufferlist *bl, Filer *filer, int have_caps)
      : clnt(clnt), onfinish(onfinish), f(f), in(in), off(off), len(len), bl(bl),
        filer(filer), have_caps(have_caps), start_time(mono_clock_now())
    {
      // 初始剩余量按请求字节数计算，准备解密时可调整。
      left = len;
      // 首轮用请求长度判断是否需要处理短读。
      wanted = len;
      // 已读取和补零的字节从零累计。
      read = 0;
      // 首次从用户请求起点开始，必要时再按加密块对齐。
      pos = off;
      // 尚未得出最终结果，允许完成回调安排下一轮。
      fini = false;
    }

    // 先确定实际读取范围及解密上下文，再发起首轮对象读。
    void start();
#if defined(__linux__)
    FSCryptFDataDencRef fscrypt_denc;
#endif
  private:
    // 需要刷新文件大小时经客户端访问 MDS。
    Client *clnt;
    // 最后一轮才向读收尾对象交付结果。
    Context *onfinish;
    // 重新查询属性时使用打开句柄保存的身份。
    Fh *f;
    // 从 inode 获取有效长度、布局和截断序列。
    Inode *in;
    // 保留用户起点，解密后需要裁掉对齐的前缀。
    uint64_t off;
    // 逻辑请求长度与实际对象读取长度可能不同。
    uint64_t len;
    // 保存加密块对齐后的文件起点。
    uint64_t read_start;
    // 记录对齐读取覆盖的字节数。
    uint64_t read_len;
    // 每轮按已读和空洞补零量扣减剩余范围。
    int left;
    // 当前轮期望的数据量，重试前按剩余长度重设。
    int wanted;
    // 向调用者累积可见的文件内容。
    bufferlist *bl;
    // 暂存本轮 Filer 返回的数据，消费后转入结果链。
    bufferlist tbl;
    // 通过布局和截断信息将剩余范围发往对象层。
    Filer *filer;
    // 每轮归还读引用后，续读前需再次确认授权。
    int have_caps;
    // 保存跨多轮读取的单调起始时间。
    utime_t start_time;
    // 累计实际取得和补零的字节数。
    int read;
    // 下一轮从已消费范围末尾继续。
    uint64_t pos;
    // 只有最终回调已交付才允许释放本状态。
    bool fini;

    // 提交剩余范围，短读可能等 MDS 回包，转交专用线程继续。
    void retry();
    // 将对象缺失视作可能的空洞，按有效长度补零或重查大小。
    void finish(int r) override;

    // 重写默认的一次性完成行为，使下一轮还能使用当前对象。
    void complete(int r) override
    {
      // 先消费本轮结果，再由处理结果决定是否还会重试。
      finish(r);
      // 已安排续读时必须保留上下文。
      if (fini)
        // 最终结果交给上层后才回收。
        delete this;
    }
  };

  // 对缓存返回的数据做必要的解密和预读判断，再通知读收尾对象。
  class C_Read_Async_Finisher : public Context {
  public:
    // 同时保存逻辑请求与实际取数范围，供回调裁剪。
    C_Read_Async_Finisher(Client *clnt, Context *onfinish, Fh *f, Inode *in,
                          bufferlist *bl,
                          uint64_t fpos, uint64_t off, uint64_t len,
#if defined(__linux__)
                          FSCryptFDataDencRef denc,
#endif
     			  uint64_t read_start,
                          uint64_t read_len)
      : clnt(clnt), onfinish(onfinish), f(f), in(in), bl(bl), off(off), len(len),
        start_time(mono_clock_now()), 
#if defined(__linux__)
	denc(denc), 
#endif
	read_start(read_start), read_len(read_len) {}

  private:
    // 由客户端根据访问模式安排预读。
    Client *clnt;
    // 向外传递解密后的长度或读取错误。
    Context *onfinish;
    // 保留用于预读预测的打开句柄。
    Fh *f;
    // 后续预读沿用同一文件的缓存和布局。
    Inode *in;
    // 缓存读和解密共用此结果链。
    bufferlist *bl;
    // 逻辑起点决定解密后应保留的首字节。
    uint64_t off;
    // 最多需要返回的逻辑字节数。
    uint64_t len;
    // 从提交阶段记录读操作起始时间。
    utime_t start_time;

#if defined(__linux__)
    FSCryptFDataDencRef denc;
#endif
    // 按加密块扩展后的实际起点，供解密定位。
    uint64_t read_start;
    // 实际取数字节数可能因对齐大于逻辑长度。
    uint64_t read_len;

    // 处理解密结果，随后将返回值传给上层上下文。
    void finish(int r) override;
  };

  // A wrapper callback which takes the 'client_lock' and finishes the context.
  // One of the usecase is the filer->write_trunc which doesn't hold client_lock
  // in the call back passed. So, use this wrapper in such cases.
  // 将来自对象完成队列的回调切换到持有客户端锁的执行环境。
  class C_Lock_Client_Finisher : public Context {
  public:
    // 绑定提供锁的客户端和真正的接收者。
    C_Lock_Client_Finisher(Client *clnt, Context *onfinish)
      : clnt(clnt), onfinish(onfinish) {}

  private:
    // 取该实例的锁以串行化写入状态和能力更新。
    Client *clnt;
    // 被包装的回调只在客户端锁内执行。
    Context *onfinish;

    // 先取得客户端锁再转交下层返回值。
    void finish(int r) override;
  };

  // 汇总加密写首尾补读，允许两次读取按任意顺序返回。
  struct aio_collection {
    // 同一把锁保护槽位分配、完成计数及首个失败结果。
    ceph::mutex lock = ceph::make_mutex("Client::aio_collection");

    // 初始没有登记任何补读。
    aio_collection() {}

    // 按提交时分配的下标保存单次补读结果。
    struct aio_status {
      // 未完成时初始零值不能解释为读取成功。
      int r = 0;
      // 将尚未返回和成功读到零字节区分开。
      bool complete{false};
    };

    // 每次完成或取消登记一次，依赖调用方避免重复。
    int num_complete = 0;
    // 已登记的子操作总数，同时决定下一个槽位下标。
    int total = 0;

    // 汇总值保留最先登记的负错误码。
    int retcode = 0;

    // 每个槽位对应一次独立补读。
    std::vector<aio_status> status;

    // 为新子操作预留可由回调引用的下标。
    int add_io() {
      // 扩容时阻止并发回调访问正在移动的元素。
      std::unique_lock l{lock};
      // 递增前的总数正好是新槽位的零基下标。
      int old_total = total++;
      // 先建立槽位再把编号交出去。
      status.resize(total);

      // 回调凭此编号写回自己的结果。
      return old_total;
    }

    // 检查目前登记的操作是否都已收尾。
    bool is_complete() {
      // 在同一临界区读取两个可能变化的计数。
      std::unique_lock l{lock};
      // 未登记任何操作时也成立，外层还需检查登记阶段是否结束。
      return num_complete == total;
    }

    // 记录一次子操作完成，调用方必须只为同一编号登记一次。
    int finish_io(int id, int r) {
      // 将结果、完成数和首错作为一次更新发布。
      std::unique_lock l{lock};
      // 保存各自的原始返回值，允许乱序完成。
      status[id].r = r;
      // 标记该槽位已经收到结果。
      status[id].complete = true;

      // 这里没有重复检查，重复登记会使计数失真。
      ++num_complete;

      // 成功或后到的错误都不能覆盖已记录的失败。
      if (r < 0 && retcode == 0) {
        // 以持锁登记的先后次序保留首错。
        retcode = r;
      }

      // 返回本次结果，整组错误由另一个接口取得。
      return r;
    }

    // 查询已登记的首个错误，是否全部完成需另行判断。
    int get_retcode() {
      // 与写入首个错误的回调互斥。
      std::unique_lock l{lock};
      // 零只表示目前没有记录失败。
      return retcode;
    }
  };

  // 将一次性 Context 接到对象成员方法，并支持同步等待。
  template<typename T>
  struct iofinish_method_ctx {
    // 下层只需持有这个标准回调入口。
    struct _Ctx : Context {
      // 反向指针要求外层适配器活到回调返回。
      iofinish_method_ctx *ioc;

      // 构造时绑定等待和取消状态的持有者。
      _Ctx(iofinish_method_ctx *_ioc) : ioc(_ioc) {}

      // 下层完成时进入外层的取消检查。
      void finish(int r) override {
        // 在外层统一登记结果并调用目标方法。
        ioc->finish(r);
      }
    };

    // 移交前由智能指针持有一次性回调。
    std::unique_ptr<_Ctx> _ctx;

    // 被调用对象按引用保存，适配器本身不延长其寿命。
    T& t;
    // 由发起方指定首块或尾块的完成方法。
    void (T::*call)(int);
    // 串行化取消和回调，防止取消后再次进入目标对象。
    ceph::mutex lock = ceph::make_mutex("Client::iofinish_method_ctx");
    // 同步发起方在此等待成员回调执行完毕。
    ceph::condition_variable cond;
    // 在锁内检查的终止条件，允许回调先于等待发生。
    bool done{false};
    // 取消后跳过目标方法，避免访问可能已销毁的对象。
    bool canceled{false};

    // 可选的整组补读状态，空指针表示无需汇总。
    aio_collection *aioc;
    // 只有加入汇总时才有有效的操作编号。
    int io_id;

    // 建立一次成员回调并按需登记到汇总对象。
    iofinish_method_ctx(T& _t, void (T::*_call)(int), aio_collection *_aioc)
      : t(_t),
        call(_call),
        aioc(_aioc) {
      // 将一次性回调绑定到当前适配器。
      _ctx.reset(new _Ctx(this));

      // 单独使用时无需分配汇总槽位。
      if (aioc) {
        // 在提交前登记，避免立即完成时找不到对应记录。
        io_id = aioc->add_io();
      }
    }

    // 仅借出回调指针，所有权转移由 release 完成。
    Context *ctx() { return _ctx.get(); }

    // 同步写路径在放开客户端锁后等待补读回调结束。
    void wait() {
      // 与回调更新完成状态使用同一把锁。
      std::unique_lock l{lock};
      // 醒来后重新检查，避免虚假唤醒造成提前返回。
      while (!done) {
        // 等待时放开适配器锁，让完成方能够置位。
        cond.wait(l);
      }
    }

    // 放弃对下层一次性回调的所有权。
    Context *release() {
      // 取出指针而不销毁已交给下层的回调。
      auto ctx = _ctx.release();
      // 此时智能指针已空，后续析构不会再释放回调。
      _ctx.reset();
      // 将裸指针交给接管方。
      return ctx;
    }

    // 提交失败时登记取消，此路径本身不发送条件变量通知。
    void cancel(int r) {
      // 与可能到达的完成回调互斥。
      std::unique_lock l{lock};
      // 使迟到回调跳过成员方法和重复记账。
      canceled = true;
      // 后续进入等待的线程可直接返回。
      done = true;
      // 已登记到整组的操作还需补齐完成数。
      if (aioc) {
        // 将取消原因计入本次补读结果。
        aioc->finish_io(io_id, r);
      }
    }

    // 消费下层结果，正常完成时先记账再调用成员方法。
    void finish(int r) {
      // 持锁经过成员回调，等待者不能在方法返回前退出。
      std::unique_lock l{lock};
      // 已取消的操作只走末尾的完成通知。
      if (!canceled) {
        /* avoid any callback when canceled, calling object might have been destroyed */
        // 仅对已分配槽位的操作登记结果。
        if (aioc) {
          // 成员方法可能立即检查整组完成数，因此先更新计数。
          aioc->finish_io(io_id, r);
        }
        // 调用绑定的首块或尾块处理方法。
        (t.*(call))(r);
      }
      // 方法返回后才发布完成状态。
      done = true;
      // 唤醒检查本次补读完成条件的所有等待者。
      cond.notify_all();
    }
  };

  // 写入管理器通过该适配器更新实际范围并交付结果。
  struct CWF_iofinish;

  // 协调加密块的读改写，用引用计数覆盖异步补读和最终写入。
  class WriteEncMgr : public RefCountedObject {
  protected:
    // 经客户端申请能力并复用文件读取入口。
    Client *clnt;
    // 保留发起写操作的客户端身份。
    client_t const whoami;

    // 提供配置和运行环境，Linux 下另持有加密服务指针。
    CephContext *cct;
#if defined(__linux__)
    FSCrypt *fscrypt;
#endif
    // 保护首尾补读回调拼接同一份明文的过程。
    ceph::mutex lock = ceph::make_mutex("Client::WriteEncMgr");

    // 补读沿用本次写入的句柄和访问身份。
    Fh *f;
    // 以目标 inode 的有效大小判断哪些旧字节需要保留。
    Inode *in;

    // 写完成时归还管理器引用并转交外层回调。
    Context *iofinish{nullptr};

    // 初始为请求偏移，加密前调整为首块起点。
    int64_t offset;
    // 初始为用户字节数，加密后改为实际写出长度。
    uint64_t size;

    // 保存待写数据，并合入首尾未覆盖的旧内容。
    bufferlist bl;
    // 存放按块加密后的数据。
    bufferlist encbl;
    // 当前提交选用的数据链，加密时切换到密文链。
    bufferlist *pbl;

    // 同步路径等待补读，异步路径由回调继续推进。
    bool async;

#if defined(__linux__)
    FSCryptFDataDencRef denc;
#endif
    // 写入首字节所属加密块号。
    uint64_t start_block;
    // 首块在文件中的起始字节位置。
    uint64_t start_block_ofs;
    // 首块内要从旧数据保留的前缀长度。
    uint64_t ofs_in_start_block;
    // 按结束位置减一确定末字节所属块，避免整块写多算一块。
    uint64_t end_block;
    // 尾块补读从该文件偏移开始。
    uint64_t end_block_ofs;
    // 最后一个覆盖字节的块内位置，旧后缀从下一字节起。
    uint64_t ofs_in_end_block;

    // 原始写入范围的右开边界。
    uint64_t endoff;

    // 首块有前缀或短写未覆盖整块时需要补读。
    bool need_read_start{false};
    // 尾块与首块不同且写入未越过有效大小时检查旧尾部。
    bool need_read_end{false};

    // 首块补读的目标字节数，短读不足部分补零。
    int read_start_size;

    // 暂存首块，单块写时也从这里取后缀。
    bufferlist startbl;
    // 暂存另一个尾块中需要保留的内容。
    bufferlist endbl;

    // 统计已登记和完成的补读并保留首个错误。
    aio_collection aioc;

    // 所需补读全部发起后才允许尝试写出。
    bool is_ready_to_finish{false};
    // 标记已走过写提交阶段，防止多个回调重复提交。
    bool is_finished{false};

    // 保留首块回调及其等待条件。
    std::unique_ptr<iofinish_method_ctx<WriteEncMgr> > finish_read_start_ctx;
    // 尾块使用独立回调，允许与首块乱序返回。
    std::unique_ptr<iofinish_method_ctx<WriteEncMgr> > finish_read_end_ctx;

    // 发起方和补读回调共用这一提交判断。
    bool try_finish(int r) {
      // 已经推进到写提交后不再重复加密或发写。
      if (is_finished) {
        return true;
      }

      // 立即返回的补读可能早于其他补读登记，此时只能等待。
      if (!is_ready_to_finish) {
        return false;
      }

      // 等所有补读齐备后尝试写出，记录本阶段是否结束。
      is_finished = do_try_finish(r);

      // 返回真只说明无需再次尝试，最终写结果另由回调交付。
      return is_finished;
    }

    // 在文件范围内复用读路径，起点已越界时就地完成。
    int read(uint64_t off, uint64_t len, bufferlist *bl, iofinish_method_ctx<WriteEncMgr> *ioctx);

  protected:
    // 由派生类选择把准备好的数据送入缓存或 Filer。
    virtual int do_write() = 0;
    // 加密改变写入范围后按具体路径更新收尾参数。
    virtual void update_write_params() = 0;

  public:
    // 从句柄取得目标，保存原始写范围和输入数据。
    WriteEncMgr(Client *clnt,
                Fh *f, int64_t offset, uint64_t size,
                bufferlist& bl,
                bool async);
    // 补读与写入所持引用全部归还后才可析构。
    virtual ~WriteEncMgr();

    // 加密写为读改写申请读能力，申请失败向上返回错误。
    int init();

    // 一次取出准备后真正提交的范围和数据链。
    void get_write_params(int64_t *poffset, uint64_t *psize, bufferlist **ppbl) const {
      // 交付可能已向前对齐的文件偏移。
      *poffset = offset;
      // 交付实际写入的字节长度。
      *psize = size;
      // 借出当前选中的缓冲链，所有权仍属于原持有者。
      *ppbl = pbl;
    }

    // Linux 根据是否取得数据加密上下文判断，其他平台返回假。
    bool encrypted() const {
#if defined(__linux__)
      return !!denc;
#else
      return 0;
#endif
    }

    // 未加密时直接写，加密时先恢复未覆盖的首尾内容。
    int read_modify_write(Context *iofinish);

    // 首块完成入口负责配对归还提交前取得的引用。
    void finish_read_start_cb(int r) {
      // 先拼接需要保留的前缀并尝试推进写入。
      finish_read_start(r);
      // 在成员处理结束后释放首块补读引用。
      put();
    }
    // 尾块完成入口持有独立的补读引用。
    void finish_read_end_cb(int r) {
      // 先拼接尾部再检查整组补读是否结束。
      finish_read_end(r);
      // 归还尾块补读期间的保活引用。
      put();
    }
    // 恢复首块前缀，首尾同块时还要保留原后缀。
    void finish_read_start(int r);
    // 从最后覆盖字节之后截取尾块旧内容。
    void finish_read_end(int r);
    // 补读齐备后按结果准备密文，归还读能力并调用具体写路径。
    bool do_try_finish(int r);

    // 供提交方查询调整后的文件偏移。
    int64_t get_ofs() { return offset; }
    // 供提交方查询调整后的实际字节数。
    uint64_t get_size() { return size; }
    // 保存开始处理本次写入的单调时间。
    utime_t start;
  };

  // 通过对象缓存提交，缓存接收和后续回写分别完成。
  class WriteEncMgr_Buffered : public WriteEncMgr {
  public:
    // 复用基类的范围、缓冲链和补读状态。
    WriteEncMgr_Buffered(Client *clnt,
                         Fh *f, int64_t offset, uint64_t size,
                         bufferlist& bl,
                         bool async) : WriteEncMgr(clnt, f, offset, size, bl, async) {}

    // 将加密调整后的实际范围传给异步写收尾对象。
    void update_write_params() override;
    // 对象集从干净转脏时额外持有缓存与缓冲写能力，直到回写结束。
    int do_write() override;
  };

  // 绕过对象缓存，由 Filer 按文件布局和截断序列发写。
  class WriteEncMgr_NotBuffered : public WriteEncMgr {
  public:
    // 直接写也需先完成相同的加密块准备。
    WriteEncMgr_NotBuffered(Client *clnt,
                         Fh *f, int64_t offset, uint64_t size,
                         bufferlist& bl,
                         bool async) : WriteEncMgr(clnt, f, offset, size, bl, async) {}

    // 该路径不通过缓存回调更新范围。
    void update_write_params() override {}
    // 取得缓冲写引用后提交 write_trunc，返回零时仍需等完成回调。
    int do_write() override;
  };

  // 汇合数据写、内联数据迁移和可选同步，向上层交付一次结果。
  class C_Write_Finisher : public Context {
  public:
    // 归还本次缓冲写引用，成功时按需刷范围并更新文件属性。
    void finish_io(int r);
    // 保存迁移结果，允许它先于或晚于数据写完成。
    void finish_onuninline(int r);
    // 收到同步结果后再次检查能否结束整个写操作。
    void finish_fsync(int r);

    // 将逻辑请求和底层实际范围分开保存，避免对齐字节计入用户结果。
    C_Write_Finisher(Client *clnt, Context *onfinish, bool dont_need_uninline,
                     bool is_file_write, Fh *f, Inode *in,
                     uint64_t fpos, int64_t req_ofs, uint64_t req_size,
                     int64_t offset, uint64_t size,
                     bool do_fsync, bool syncdataonly,
                     bool encrypted)
      : clnt(clnt), onfinish(onfinish),
        is_file_write(is_file_write), start(mono_clock_now()), f(f), in(in), fpos(fpos),
        req_ofs(req_ofs), req_size(req_size),
        offset(offset), size(size), syncdataonly(syncdataonly),
        encrypted(encrypted) {
      // 数据写返回值需结合完成标志判断。
      iofinished_r = 0;
      // 尚无迁移错误，是否等待另由迁移标志决定。
      onuninlinefinished_r = 0;
      // 未请求追加同步时保留零结果。
      fsync_r = 0;
      // 数据写始终需要一次完成通知。
      iofinished = false;
      // 不需要迁移时直接满足该前提。
      onuninlinefinished = dont_need_uninline;
      // 没有要求同步时无需等待第三个回调。
      fsync_finished = !do_fsync;
    }

    // 常规完成入口为空，各阶段由专用方法接收。
    void finish(int r) override {
      // We need to override finish, but have nothing to do.
    }

    // 加密补读完成后修正缓存写用于范围刷新的参数。
    void update_write_params(int64_t _ofs, uint64_t _size) {
      // 起点改为实际提交的文件偏移。
      offset = _ofs;
      // 长度改为实际密文字节数，保留原始请求长度。
      size = _size;
    }

  private:
    // 通过客户端归还能力并启动可选的非阻塞同步。
    Client *clnt;
    // 最终结果接收者，完成后清空该指针。
    Context *onfinish;
    // 标记是否走缓存文件写，以决定同步标志下是否另刷范围。
    bool is_file_write;
    // 记录从写入开始到各阶段收尾的时间起点。
    utime_t start;
    // 提供打开标志和成功后要更新的文件位置。
    Fh *f;
    // 写完成时更新目标属性并归还能力。
    Inode *in;
    // 非零时为成功后应写回句柄的位置。
    uint64_t fpos;
    // 逻辑请求起点用于判断文件是否扩展。
    int64_t req_ofs;
    // 成功时按用户字节数返回，排除加密补齐部分。
    uint64_t req_size;
    // 底层写入和范围刷新的实际起点。
    int64_t offset;
    // 底层实际写出长度，可与用户请求不同。
    uint64_t size;
    // 追加同步时决定是否还要等元数据。
    bool syncdataonly;
    // 扩展加密文件时需分开更新逻辑长度与存储长度。
    bool encrypted;
    // 保存写失败码或成功处理后的用户字节数。
    int64_t iofinished_r;
    // 迁移失败可覆盖写结果，但取消迁移的错误除外。
    int64_t onuninlinefinished_r;
    // 同步失败优先于迁移和数据写结果上报。
    int64_t fsync_r;
    // 防止迁移先完成时过早交付写结果。
    bool iofinished;
    // 无需迁移或已收到迁移结果才满足。
    bool onuninlinefinished;
    // 若要求同步，写成功后还需等待同步回复。
    bool fsync_finished;
    // 两项都收齐后按需发起同步，最终归还写能力并按错误优先级通知。
    bool try_complete();
  };

  // 对接对象写回调和多阶段写收尾。
  struct CWF_iofinish : public Context {
    // 提交前指向所属写操作的收尾对象。
    C_Write_Finisher *CWF;

    // 先创建适配器以便随后绑定两端。
    CWF_iofinish()
      : CWF(nullptr) {}

    // 下层写入结束时只推进数据写阶段。
    void finish(int r) override {
      // 最后一个完成阶段可能在调用中回收收尾对象。
      CWF->finish_io(r);
    }
  };

  // 将追加同步的结果送回原写操作。
  struct CWF_fsync_finish : public Context {
    // 关联等待同步的写收尾状态。
    C_Write_Finisher *CWF;

    // 发起同步时绑定已完成数据阶段的写操作。
    CWF_fsync_finish(C_Write_Finisher *CWF)
      : CWF(CWF) {}

    // 将同步错误与写入错误分开登记。
    void finish(int r) override {
      // 交还结果后由写收尾对象决定是否自销毁。
      CWF->finish_fsync(r);
    }
  };

  // 将同步等待拆成可恢复的阶段，使对象回写和元数据确认能先后到达。
  struct C_nonblocking_fsync_state {
    // 各阶段共享发起客户端的锁和请求管理接口。
    Client *clnt;

    // nonblocking_fsync parms
    // 指向本次同步的目标，缓存刷新期间另持强引用。
    Inode *in;
    // 仅同步数据时跳过脏能力刷新和非安全请求等待。
    bool syncdataonly;
    // 最终接收同步结果，随后状态对象自行销毁。
    Context *onfinish;

    // were local variables
    // 只等不晚于本轮记录的能力刷新事务，零表示没有该等待目标。
    ceph_tid_t flush_tid;
    // 对象回写可能异步返回，期间防止 inode 被回收。
    InodeRef tmp_ref;
    // 跨阶段计算同步耗时的单调时间起点。
    utime_t start;
    // 持有末个尚未安全确认的请求，恢复执行时归还引用。
    MetaRequest *req;

    // we need to keep track of where we are
    // 记录下一次回调应从哪一步继续。
    int progress;
    // 已发起对象缓存刷新时需要核对回调是否到达。
    bool flush_wait;
    // 记录提前或就地返回的回写通知，以免错过完成。
    bool flush_completed;
    // 保存对象回写状态，出错时跳过后续能力等待。
    int result;
    // 标记当前还持有需安全确认的请求引用。
    bool waitfor_safe;

    // 创建状态时只保存输入，实际刷新由首次推进发起。
    C_nonblocking_fsync_state(Client *clnt, Inode *in, bool syncdataonly, Context *onfinish)
      : clnt(clnt), in(in), syncdataonly(syncdataonly), onfinish(onfinish) {
      // 尚未选定需等到的能力刷新事务。
      flush_tid = 0;
      // 等待对象和 MDS 的时间都计入本次同步。
      start = mono_clock_now();
      // 从发起数据及元数据刷新的阶段开始。
      progress = 0;
      // 尚未安排对象回写回调。
      flush_wait = false;
      // 数据回调到达前不能按已完成处理。
      flush_completed = false;
      // 以成功为初值，刷新回调会写入实际结果。
      result = 0;
      // 首次推进前没有挂到任何请求的安全等待列表。
      waitfor_safe = false;
    }

    // 依次核对安全确认、对象提交和能力刷新，未满足则挂回调让出执行。
    void advance();

    // 先记住回写结果，只有已停在数据等待阶段时才直接继续。
    void complete_flush(int r);
  };

  // 用同一类通知从请求安全确认、写提交或能力变化处恢复同步。
  struct C_nonblocking_fsync_state_advancer : Context {
    // 用于核对回调执行时的客户端锁。
    Client *clnt;
    // 指向尚未交付最终结果的同步状态。
    Client::C_nonblocking_fsync_state *state;

    // 将当前同步状态绑定到下一次唤醒。
    C_nonblocking_fsync_state_advancer(Client *clnt, Client::C_nonblocking_fsync_state *state)
      : clnt(clnt), state(state) {
    }

    // 唤醒只表示可重新检查，由状态对象判定是否仍需等待。
    void finish(int r) override;
  };

  // 与普通唤醒不同，对象回写回调还要保存具体错误码。
  struct C_nonblocking_fsync_flush_finisher : Context {
    // 确认本次回写与同步状态受同一客户端锁保护。
    Client *clnt;
    // 保存接收对象刷新结果的状态指针。
    Client::C_nonblocking_fsync_state *state;

    // 提交刷新之前就绑定状态，以支持就地完成。
    C_nonblocking_fsync_flush_finisher(Client *clnt, Client::C_nonblocking_fsync_state *state)
      : clnt(clnt), state(state) {
    }

    // 将对象集回写结果送入同步流程。
    void finish(int r) override {
      // 必须已持客户端锁，避免与安全确认回调同时推进。
      ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));
      // 此调用可能完成整个同步并销毁状态，之后不能再解引用。
      state->complete_flush(r);
    }
  };

  // 预读独立于触发它的用户读，需单独保活句柄和持有能力。
  struct C_Readahead : public Context {
    // 增加句柄引用并登记一次待完成预读。
    C_Readahead(Client *c, Fh *f);
    // 减少待完成计数并归还句柄引用。
    ~C_Readahead() override;
    // 无论预读是否成功都归还读和缓存能力。
    void finish(int r) override;

    // 由原客户端回收预读持有的资源。
    Client *client;
    // 句柄上的预读状态跟踪尚未结束的请求。
    Fh *f;
    // 从预读提交时开始计算耗时。
    utime_t start_time = 0;
  };

  /*
   * These define virtual xattrs exposing the recursive directory
   * statistics and layout metadata.
   */
  // 用名称和成员回调描述由客户端合成的扩展属性。
  struct VXattr {
    // 完整属性名用于匹配外部请求。
    const std::string name;
    // 读回调可只返回所需长度，缓冲区按字节计。
    size_t (Client::*getxattr_cb)(Inode *in, char *val, size_t size);
    // 写回调携带调用身份，以便走属性修改检查。
    int (Client::*setxattr_cb)(Inode *in, const void *val, size_t size,
			       const UserPerm& perms);
    // 只读属性禁止通过常规设置入口修改。
    bool readonly;
    // 可选存在性判断决定此 inode 是否提供该属性。
    bool (Client::*exists_cb)(Inode *in);
    // 位标志指明所需统计或目录项上下文。
    unsigned int flags;
  };

  // 定义客户端解析访问控制列表的方式。
  enum {
    // 不启用 ACL 时按普通模式位检查。
    NO_ACL = 0,
    // 启用 POSIX ACL 后创建还需考虑父目录默认规则。
    POSIX_ACL,
  };

  // 这些位可组合成一次 inode 权限检查的需求。
  enum {
    // 对目录表示允许搜索下一路径分量。
    CLIENT_MAY_EXEC = 1,
    // 创建子项或截断文件时需要写权限。
    CLIENT_MAY_WRITE = 2,
    // 读方式打开时检查读取权限。
    CLIENT_MAY_READ = 4,
  };

  // 将普通枚举与快照差异的请求参数构造从共用分片读取流程分离。
  typedef std::function<void(dir_result_t*, MetaRequest*, InodeRef&, frag_t)> fill_readdir_args_cb_t;

  // 以定制释放函数管理客户端持有的运行环境引用。
  std::unique_ptr<CephContext, std::function<void(CephContext*)>> cct_deleter;

  /* Flags for VXattr */
  // 读取此类属性前需取得递归目录统计。
  static const unsigned VXATTR_RSTAT = 0x1;
  // 依赖当前目录直接子项的统计。
  static const unsigned VXATTR_DIRSTAT = 0x2;
  // 属性属于特定目录项，硬链接场景需要区分名字。
  static const unsigned VXATTR_ALTNAME = 0x4;

  // 目录专用表提供配额、布局及子树统计。
  static const VXattr _dir_vxattrs[];
  // 文件专用表描述文件布局等属性。
  static const VXattr _file_vxattrs[];
  // 各类型共用的属性由此表匹配。
  static const VXattr _common_vxattrs[];


  // 过滤 MDS 私有 inode 编号，禁止作为普通文件查找。
  bool is_reserved_vino(vinodeno_t &vino);

  // 同时填写名字、类型、外部编号和下一次续读位置。
  void fill_dirent(struct dirent *de, const char *name, int type, uint64_t ino, loff_t next_off);

  // 创建目录流并登记到打开集合，默认不接管描述符。
  int _opendir(Inode *in, dir_result_t **dirpp, const UserPerm& perms, int fd = -1);
  // 清除当前遍历批次所持的条目引用。
  void _readdir_drop_dirp_buffer(dir_result_t *dirp);
  // 声明按游标判断分片可用性的接口，实际批次判断见 is_cached。
  bool _readdir_have_frag(dir_result_t *dirp);
  // 当前分片耗尽后向后推进，末片则标记遍历结束。
  void _readdir_next_frag(dir_result_t *dirp);
  // 分片树变化时根据现有位置重新选择可读分片。
  void _readdir_rechoose_frag(dir_result_t *dirp);
  // 用游标身份请求分片，遇到 EAGAIN 重新选片，其他错误标记结束并返回。
  int _readdir_get_frag(int op, dir_result_t *dirp,
    fill_readdir_args_cb_t fill_req_cb);
  // 从有序目录缓存枚举条目，按需补属性和取得低层引用。
  int _readdir_cache_cb(dir_result_t *dirp, add_dirent_cb_t cb, void *p, int caps, bool getref);
  // 协调点目录项、缓存命中与分批请求，差异枚举可绕过普通缓存。
  int _readdir_r_cb(int op,
    dir_result_t* d,
    add_dirent_cb_t cb,
    fill_readdir_args_cb_t fill_cb,
    void* p,
    unsigned want,
    unsigned flags,
    bool getref,
    bool bypass_cache);

  // 从已打开集合摘除目录流并回收关联资源。
  void _closedir(dir_result_t *dirp);

  // other helpers
  // 分片树变化后移除已不再是叶子的路由。
  void _fragmap_remove_non_leaves(Inode *in);
  // 清理指向停止服务的 MDS 的分片映射。
  void _fragmap_remove_stopped_mds(Inode *in, mds_rank_t mds);

  // 首份低层引用固定 inode，目录还固定父目录项。
  void _ll_get(Inode *in);
  // 扣减指定份数，归零时解除固定并更新快照计数。
  int _ll_put(Inode *in, uint64_t num);
  // 卸载时批量归还上层尚持有的低层引用。
  void _ll_drop_pins();

  // 保存打开身份、模式和描述符代次，建立文件句柄。
  Fh *_create_fh(Inode *in, int flags, int cmode, const UserPerm& perms);
  // 撤销委托和文件锁，按打开引用决定回写，并取走异步错误。
  int _release_fh(Fh *fh);
  // 仅在最后一份句柄引用归还后删除对象。
  void _put_fh(Fh *fh);

  // 返回重新挂载结果和是否应中止，失败重试受配置上限约束。
  std::pair<int, bool> _do_remount(bool retry_on_error);

  // 直接读遇到短读时通过输出标志提示调用方复查文件尾。
  int _read_sync(Fh *f, uint64_t off, uint64_t len, bufferlist *bl, bool *checkeof);
  // 通过对象缓存发起读取，区分立即取得数据和后续回调。
  int _read_async(Fh *f, uint64_t off, uint64_t len, bufferlist *bl,
                  Context *onfinish);

  // 目录项租期、会话有效期和授权代次必须同时满足。
  bool _dentry_valid(const Dentry *dn);

  // internal interface
  //   call these with client_lock held!
  // 本地无法确认目标时向 MDS 请求名字和所需属性。
  int _do_lookup(const InodeRef& dir, const std::string& name, int mask, InodeRef *target,
		 const UserPerm& perms);

  // 结合租约及父目录共享能力查缓存，必要时转到远端查找。
  int _lookup(const InodeRef& dir, const std::string& name, std::string& alternate_name,
              int mask, InodeRef *target, const UserPerm& perm, bool is_rename=false);

  // 将源目录和目标目录下的名字编码进同一个硬链接请求。
  int _link(Inode *diri_from, const char* path_from, Inode* diri_to, const char* path_to, const UserPerm& perm, std::string alternate_name);
  // 对指定父目录和名字发起解除链接请求。
  int _unlink(Inode *dir, const char *name, const UserPerm& perm);
// Linux 按主密钥标识查找处理器，找不到或密钥已移除时视为加密对象被锁定。
#if defined(__linux__)
  int get_keyhandler(FSCryptContextRef fscrypt_ctx, FSCryptKeyHandlerRef& kh);
  bool is_inode_locked(const InodeRef& to_check);
#endif
  // 以新旧父目录及名字提交重命名，协调并发查找的等待。
  int _rename(Inode *olddir, const char *oname, Inode *ndir, const char *nname, const UserPerm& perm, std::string alternate_name);
  // 使用已解析末项创建目录，也可携带快照元数据。
  int _mkdir(const walk_dentry_result& wdr, mode_t mode, const UserPerm& perm,
	     InodeRef *inp = 0, const std::map<std::string, std::string> &metadata={},
             std::string alternate_name="", FSCrypt_Options={});
  // 根据目录类型执行删除，可选择是否检查额外权限。
  int _rmdir(Inode *dir, const char *name, const UserPerm& perms, bool check_perms=true);
  // 将新链接的名字与链接指向的文本分别编码。
  int _symlink(Inode *dir, const char *name, const char *target,
	       const UserPerm& perms, std::string alternate_name, InodeRef *inp = 0, FSCrypt_Options fscrypt_options = {});
  // 创建指定类型的节点，按需交回目标引用。
  int _mknod(Inode *dir, const char *name, mode_t mode, dev_t rdev,
	     const UserPerm& perms, InodeRef *inp = 0);
  // 尝试从缓存父链还原绝对路径，断链时由返回值报告。
  bool make_absolute_path_string(const InodeRef& in, std::string& path);
  // 按属性掩码应用变更，加密元数据可另附二进制内容。
  int _do_setattr(Inode *in, struct ceph_statx *stx, int mask,
		  const UserPerm& perms, InodeRef *inp,
		  std::vector<uint8_t>* aux=nullptr);
  // 将传统属性转换到统一的扩展字段结构。
  void stat_to_statx(struct stat *st, struct ceph_statx *stx);
  // 执行扩展属性字段修改并允许调用者接收目标引用。
  int __setattrx(Inode *in, struct ceph_statx *stx, int mask,
		 const UserPerm& perms, InodeRef *inp = 0);
  // 对已持有的 inode 应用扩展结构中的指定字段。
  int _setattrx(const InodeRef &in, struct ceph_statx *stx, int mask,
		const UserPerm& perms);
  // 将传统属性修改接入相同的字段更新流程。
  int _setattr(const InodeRef &in, struct stat *attr, int mask,
	       const UserPerm& perms);
  // 为低层调用执行属性修改并按需返回目标。
  int _ll_setattrx(Inode *in, struct ceph_statx *stx, int mask,
		   const UserPerm& perms, InodeRef *inp = 0);
  // 已有能力足够时可复用属性，强制刷新时仍请求 MDS。
  int _getattr(const InodeRef& in, int mask, const UserPerm& perms, bool force=false);
  // 从给定目录查找链接自身并按缓冲大小复制目标文本。
  int _readlink(const InodeRef& diri, const char* relpath, char *buf, size_t size, const UserPerm& perms);
  // 区分普通和虚拟属性，备用名查询还需要具体目录项。
  int _getxattr(Inode *in, const char *name, void *value, size_t len,
		const UserPerm& perms, Dentry *dn=nullptr);
  // 仅有 inode 引用时不提供特定硬链接的名字上下文。
  int _getxattr(const InodeRef &in, const char *name, void *value, size_t len,
		const UserPerm& perms);
  // 向指定 MDS 请求需由服务端计算的虚拟属性。
  int _getvxattr(Inode *in, const UserPerm& perms, const char *attr_name,
                 ssize_t size, void *value, mds_rank_t rank);
  // 汇集目标可见的扩展属性名并检查输出容量。
  int _listxattr(Inode *in, char *names, size_t len, const UserPerm& perms);
  // 构造实际属性修改，目录项参数用于定位备用名。
  int _do_setxattr(Inode *in, const char *name, const void *value, size_t len,
		   int flags, const UserPerm& perms, Dentry *dn=nullptr);
  // 在普通扩展属性写入前处理特殊名称和标志。
  int _setxattr(const InodeRef &in, const char *name, const void *value, size_t len,
		int flags, const UserPerm& perms, Dentry *dn=nullptr);
  // 用当前 OSD 图校验布局属性中指定的数据池。
  int _setxattr_check_data_pool(std::string& name, std::string& value, const OSDMap *osdmap);
  // 数据池尚不可见时允许先等映射更新再判定。
  void _setxattr_maybe_wait_for_osdmap(const char *name, const void *value, size_t len);
  // 请求移除指定名字的扩展属性。
  int _removexattr(Inode *in, const char *nm, const UserPerm& perms);
  // 已有授权满足打开需求时可复用，否则请求 MDS。
  int _open(const InodeRef& in, int flags, mode_t mode, Fh **fhp,
	    const UserPerm& perms);
  // 能力丢失后重新申请现有打开方式所需授权。
  int _renew_caps(Inode *in);
  // 创建请求附带布局参数，另用 created 区分新建和打开已有目标。
  int _create(const walk_dentry_result& wdr, int flags, mode_t mode, InodeRef *inp,
	      Fh **fhp, int stripe_unit, int stripe_count, int object_size,
	      const char *data_pool, bool *created, const UserPerm &perms,
              std::string alternate_name, FSCrypt_Options fscrypt_options={});

  // 在句柄上计算并设置新的字节位置。
  loff_t _lseek(Fh *fh, loff_t offset, int whence);
  // 区分内联、缓存与直接读取，写入补读允许绕过普通只写句柄的读模式限制。
  int64_t _read(Fh *fh, int64_t offset, uint64_t size, bufferlist *bl,
  		Context *onfinish = nullptr, bool read_for_write = false);
  // 按句柄访问历史预测下一范围，预读另持读和缓存能力。
  void do_readahead(Fh *f, Inode *in, uint64_t off, uint64_t len);
  // 成功后更新位置、大小和时间，返回原请求长度而非加密对齐长度。
  int64_t _write_success(Fh *fh, utime_t start, uint64_t fpos,
                         int64_t request_offset, uint64_t request_size,
                         int64_t offset, uint64_t size, Inode *in,
                         bool encrypted);
  // 写能力满足后仍需检查缓冲授权及缓存开关，直接写标志会屏蔽缓冲授权。
  int64_t _write(Fh *fh, int64_t offset, uint64_t size, bufferlist bl,
          Context *onfinish = nullptr, bool do_fsync = false,
          bool syncdataonly = false);
  // 持锁归并向量长度，按接口宽度限制返回值并选择读写及后续同步。
  int64_t _preadv_pwritev_locked(Fh *fh, const struct iovec *iov,
                                 int iovcnt, int64_t offset,
                                 bool write, bool clamp_to_int,
                                 Context *onfinish = nullptr,
                                 bufferlist *blp = nullptr,
                                 bool do_fsync = false, bool syncdataonly = false);
  // 校验挂载状态和描述符，再转给共用的向量读写实现。
  int _preadv_pwritev(int fd, const struct iovec *iov, int iovcnt,
                      int64_t offset, bool write, Context *onfinish = nullptr,
                      bufferlist *blp = nullptr);
  // 只取走句柄的异步错误，区别于按 inode 刷新对象集的重载。
  int _flush(Fh *fh);

  // 将句柄同步转到其持有的 inode。
  int _fsync(Fh *fh, bool syncdataonly);
  // 完整同步还等未安全确认的元数据请求，数据回写失败时直接返回错误。
  int _fsync(Inode *in, bool syncdataonly);
  // 等待对象回写、非安全请求及指定批次的能力确认，当前实现未透传回写等待结果。
  int _sync_fs();
  // 内容变化时按调用身份清除不应保留的特权模式位。
  int clear_suid_sgid(Inode *in, const UserPerm& perms, bool defer=false);
  // 在句柄对应文件上处理指定空间范围与模式。
  int _fallocate(Fh *fh, int mode, int64_t offset, int64_t length);
  // 向锁管理路径查询冲突区间。
  int _getlk(Fh *fh, struct flock *fl, uint64_t owner);
  // 按所有者设置字节范围锁，sleep 控制是否等冲突解除。
  int _setlk(Fh *fh, struct flock *fl, uint64_t owner, int sleep);
  // 将整文件锁命令转换成对应锁操作。
  int _flock(Fh *fh, int cmd, uint64_t owner);
  // 切换模式时重新记账打开引用并检查所需能力。
  int _lazyio(Fh *fh, int enable);

  // 按名字查找目录项，缺失时预留可供后续挂接的空项。
  Dentry *get_or_create(Inode *dir, const std::string& name);

  // 缺少共享能力时先补属性，存在文件或子目录即返回非空错误。
  int _is_empty_directory(Inode *in, const UserPerm& perms);

  // 根据扩展属性的命名空间和访问方向检查权限。
  int xattr_permission(Inode *in, const char *name, unsigned want,
		       const UserPerm& perms);
  // 按变更字段分别检查属主、模式、长度及时间修改权限。
  int may_setattr(const InodeRef& in, struct ceph_statx *stx, int mask,
		  const UserPerm& perms);
  // 从打开方式推导读写要求，截断额外要求写权限。
  int may_open(const InodeRef& in, int flags, const UserPerm& perms);
  // 搜索子项要求父目录可执行。
  int may_lookup(const InodeRef& dir, const UserPerm& perms);
  // 创建目录项同时要求父目录可搜索、可写。
  int may_create(const InodeRef& dir, const UserPerm& perms);
  // 先查父目录搜索和写权限，粘滞位检查再考虑目标属主。
  int may_delete(const walk_dentry_result& wdr, const UserPerm& perms, bool check_perms=true);
  // 非根且非属主时还需排除特殊类型和特权文件，并要求可读写。
  int may_hardlink(const InodeRef& in, const UserPerm& perms);

  // 补取模式位，启用 ACL 且扩展属性版本未知时强制刷新。
  int _getattr_for_perm(const InodeRef& in, const UserPerm& perms);

  // 持客户端锁组装真实 inode 号和快照号。
  vinodeno_t _get_vino(Inode *in);

  // 认证数据非空时才提供对应的虚拟属性。
  bool _vxattrcb_fscrypt_auth_exists(Inode *in);
  // 容量足够才复制认证数据，始终返回所需长度。
  size_t _vxattrcb_fscrypt_auth(Inode *in, char *val, size_t size);
  // 将二进制认证信息随专用属性掩码提交。
  int _vxattrcb_fscrypt_auth_set(Inode *in, const void *val, size_t size, const UserPerm& perms);
  // 文件加密附加数据非空才对外提供。
  bool _vxattrcb_fscrypt_file_exists(Inode *in);
  // 返回文件加密数据所需字节数，容量足够时复制。
  size_t _vxattrcb_fscrypt_file(Inode *in, char *val, size_t size);
  // 将传入长度转成小端附加数据并随大小更新提交。
  int _vxattrcb_fscrypt_file_set(Inode *in, const void *val, size_t size, const UserPerm& perms);
  // 配额需已启用，活动版本还要确认当前 inode 是快照域根。
  bool _vxattrcb_quota_exists(Inode *in);
  // 同时输出最大字节数和最大文件数。
  size_t _vxattrcb_quota(Inode *in, char *val, size_t size);
  // 单独读取配额允许的字节上限。
  size_t _vxattrcb_quota_max_bytes(Inode *in, char *val, size_t size);
  // 单独读取配额允许的文件数上限。
  size_t _vxattrcb_quota_max_files(Inode *in, char *val, size_t size);

  // 默认空布局不提供布局虚拟属性。
  bool _vxattrcb_layout_exists(Inode *in);
  // 组合条带单元、并行对象数、对象大小和数据池信息。
  size_t _vxattrcb_layout(Inode *in, char *val, size_t size);
  // 输出一次轮转到下个对象前的条带单元字节数。
  size_t _vxattrcb_layout_stripe_unit(Inode *in, char *val, size_t size);
  // 输出一组条带跨越的对象数量。
  size_t _vxattrcb_layout_stripe_count(Inode *in, char *val, size_t size);
  // 输出单个数据对象的布局容量。
  size_t _vxattrcb_layout_object_size(Inode *in, char *val, size_t size);
  // 从布局的池编号解析池信息。
  size_t _vxattrcb_layout_pool(Inode *in, char *val, size_t size);
  // 读取数据对象在池内使用的命名空间。
  size_t _vxattrcb_layout_pool_namespace(Inode *in, char *val, size_t size);
  // 汇总当前目录直属文件和子目录数。
  size_t _vxattrcb_dir_entries(Inode *in, char *val, size_t size);
  // 只统计当前目录直属文件。
  size_t _vxattrcb_dir_files(Inode *in, char *val, size_t size);
  // 只统计当前目录直属子目录。
  size_t _vxattrcb_dir_subdirs(Inode *in, char *val, size_t size);
  // 将统计范围扩大到整个目录子树。
  size_t _vxattrcb_dir_rentries(Inode *in, char *val, size_t size);
  // 输出子树中的递归文件数。
  size_t _vxattrcb_dir_rfiles(Inode *in, char *val, size_t size);
  // 输出递归目录统计中的子目录数。
  size_t _vxattrcb_dir_rsubdirs(Inode *in, char *val, size_t size);
  // 返回子树统计中的快照数。
  size_t _vxattrcb_dir_rsnaps(Inode *in, char *val, size_t size);
  // 返回目录子树的递归字节数。
  size_t _vxattrcb_dir_rbytes(Inode *in, char *val, size_t size);
  // 读取递归统计记录的变更时间。
  size_t _vxattrcb_dir_rctime(Inode *in, char *val, size_t size);

  // 目录固定值为无数据标记时不提供此属性。
  bool _vxattrcb_dir_pin_exists(Inode *in);
  // 返回目录的 MDS 固定设置。
  size_t _vxattrcb_dir_pin(Inode *in, char *val, size_t size);

  // 仅在快照创建时间非零时提供。
  bool _vxattrcb_snap_btime_exists(Inode *in);
  // 将快照创建时间输出为秒和九位纳秒小数。
  size_t _vxattrcb_snap_btime(Inode *in, char *val, size_t size);

  // 将当前 inode 的能力信息呈现为虚拟属性。
  size_t _vxattrcb_caps(Inode *in, char *val, size_t size);

  // 以镜像集群标识属性是否存在判断可见性。
  bool _vxattrcb_mirror_info_exists(Inode *in);
  // 将镜像集群和文件系统标识组合返回。
  size_t _vxattrcb_mirror_info(Inode *in, char *val, size_t size);

  // 备用名不可见或由加密机制管理时拒绝用户设置。
  int _set_alternate_name(Inode *in, const void *val, size_t size,
			  const UserPerm& perms, Dentry *dn);
  // 多个硬链接且未指明目录项时无法确定备用名，返回不支持。
  int _get_alternate_name(Inode *in, Dentry *dn, char *buf, int buflen);

  // 从监视器客户端取得集群唯一标识。
  size_t _vxattrcb_cluster_fsid(Inode *in, char *val, size_t size);
  // 用消息实体类型和编号组成客户端身份。
  size_t _vxattrcb_client_id(Inode *in, char *val, size_t size);

  // 根据 inode 类型选择专用虚拟属性表。
  static const VXattr *_get_vxattrs(Inode *in);
  // 在适用的属性表中按完整名字查找回调。
  static const VXattr *_match_vxattr(Inode *in, const char *name);

  // 统一编码区间锁和整文件锁，记录所有者、阻塞与释放语义。
  int _do_filelock(Inode *in, Fh *fh, int lock_type, int op, int sleep,
		   struct flock *fl, uint64_t owner, bool removing=false);
  // 请求中断仍在等待授锁的元数据操作。
  int _interrupt_filelock(MetaRequest *req);
  // 重连时将客户端持有的文件锁编码给 MDS。
  void _encode_filelocks(Inode *in, bufferlist& bl);
  // 关闭句柄时释放该句柄持有的锁。
  void _release_filelocks(Fh *fh);
  // 将指定所有者的锁范围变化应用于本地记录。
  void _update_lock_state(struct flock *fl, uint64_t owner, ceph_lock_state_t *lock_state);

  // 根据父目录默认 ACL 调整创建模式并编码继承属性。
  int _posix_acl_create(const InodeRef& dir, mode_t *mode, bufferlist& xattrs_bl,
			const UserPerm& perms);
  // 修改模式位时同步调整已有访问 ACL。
  int _posix_acl_chmod(const InodeRef& in, mode_t mode, const UserPerm& perms);
  // 按用户、所属组和 ACL 项判断所需权限。
  int _posix_acl_permission(const InodeRef& in, const UserPerm& perms, unsigned want);

  // 从在线 rank 集合随机选择，空集合返回无可用 rank。
  mds_rank_t _get_random_up_mds() const;

  // 为低层接口按能力位刷新 inode 属性。
  int _ll_getattr(Inode *in, int caps, const UserPerm& perms);
  // 缺少缓存父链时请求查询父目录。
  int _lookup_parent(Inode *in, const UserPerm& perms, Inode **parent=NULL);
  // 根据父子 inode 向 MDS 反查名字。
  int _lookup_name(Inode *in, Inode *parent, const UserPerm& perms);
  // 按完整版本标识查找并按需返回目标指针。
  int _lookup_vino(vinodeno_t ino, const UserPerm& perms, Inode **inode=NULL);
  // 忽略根编号的遗忘请求，其他目标最多归还实际持有份数。
  bool _ll_forget(Inode *in, uint64_t count);

  // 释放客户端锁等待容量查询，返回后结合目录配额换算可用量。
  int _statfs(Inode *in, struct statvfs *stbuf, const UserPerm& perms);

  void collect_and_send_metrics();
  void collect_and_send_global_metrics();

  void update_io_stat_metadata(utime_t latency);
  void update_io_stat_read(utime_t latency);
  void update_io_stat_write(utime_t latency);

  // 决定是否额外执行客户端本地权限检查。
  bool should_check_perms() const {
    // FUSE 未采用内核默认权限时由客户端检查，其他接入方式看客户端配置。
    return (is_fuse && !fuse_default_permissions) || (!is_fuse && client_permissions);
  }

  // 委托超时以秒计，设置时受会话自动关闭期限限制。
  uint32_t deleg_timeout = 0;

  // 在阻塞锁请求前后切换上层中断处理。
  client_switch_interrupt_callback_t switch_interrupt_cb = nullptr;
  // 通过上层重新挂载清理内核目录项缓存。
  client_remount_callback_t remount_cb = nullptr;
  // 通知上层指定 inode 的字节范围已失效。
  client_ino_callback_t ino_invalidate_cb = nullptr;
  // 通知上层使指定父目录下的名字失效。
  client_dentry_callback_t dentry_invalidate_cb = nullptr;
  // 从上层取得创建操作适用的权限掩码。
  client_umask_callback_t umask_cb = nullptr;
  // 向上层转交 inode 释放通知。
  client_ino_release_t ino_release_cb = nullptr;
  // 注册回调时保存的上层私有上下文。
  void *callback_handle = nullptr;
  // 标记接入方能否直接使目录项失效。
  bool can_invalidate_dentries = false;

  // 将 inode 失效通知移出当前消息处理路径。
  Finisher async_ino_invalidator;
  // 单独排队目录项失效任务。
  Finisher async_dentry_invalidator;
  // 异步执行请求中断，避免阻塞发出通知的线程。
  Finisher interrupt_finisher;
  // 在独立队列执行可能阻塞的重新挂载。
  Finisher remount_finisher;
  // 排队向上层归还 inode 的通知。
  Finisher async_ino_releasor;
  // 承接对象回写和直接文件操作的完成任务。
  Finisher objecter_finisher;
  // Completes the OSD reads of non-blocking sync reads
  // (C_Read_Sync_NonBlocking), which may wait for an MDS reply.
  // 短读补查大小可能等待 MDS，使用专用线程避免阻塞消息接收和对象完成。
  Finisher nonblocking_read_finisher;

  // 上次发起能力续期的单调时间。
  ceph::coarse_mono_time last_cap_renew;

  CommandHook m_command_hook;

  // 实例级挂载用户号和组号，负值表示使用进程有效身份。
  int user_id, group_id;
  // 选择创建继承与访问检查所用的 ACL 规则。
  int acl_type = NO_ACL;

  // 取消写入后记录应随能力消息传播的 OSD 图版本下限。
  epoch_t cap_epoch_barrier = 0;

  // mds sessions
  // 按 MDS rank 持有会话，接收消息时还要验证连接。
  map<mds_rank_t, MetaSessionRef> mds_sessions;  // mds -> push seq
  // 记录正在拆除会话的 rank，关闭收尾时移除。
  std::set<mds_rank_t> mds_ranks_closing;  // mds ranks currently tearing down sessions
  // 等待目标可用或出现新 MDS 图的调用者。
  std::list<ceph::condition_variable*> waiting_for_mdsmap;

  // FSMap, for when using mds_command
  // 完整图和用户图到达后唤醒等待解析文件系统的调用者。
  std::list<ceph::condition_variable*> waiting_for_fsmap;
  // 保留包含 MDS 实例信息的完整文件系统图。
  std::unique_ptr<FSMap> fsmap;
  // 存放面向客户端的文件系统名称及编号映射。
  std::unique_ptr<FSMapUser> fsmap_user;

protected:
  // This mutex only protects command_table
  // 命令登记、回复、重发和取消共享此锁，独立于元数据请求表。
  ceph::mutex command_lock = ceph::make_mutex("Client::command_lock");
  // MDS command state
  // 用事务号关联目标连接、输出缓冲及完成回调。
  CommandTable<MDSCommandOp> command_table;

private:
  // 决定是否为上层维护替代 inode 号映射。
  bool _use_faked_inos;

  // Cluster fsid
  // 标识当前选定的 CephFS 文件系统。
  fs_cluster_id_t fscid;

  // subvolume metrics tracker
  std::unique_ptr<SubvolumeMetricTracker> subvolume_tracker = nullptr;

  // file handles, etc.
  // 保存尚可分配的描述符区间，关闭后归还单个号码。
  interval_set<int> free_fd_set;  // unused fds
  // 按客户端描述符定位打开句柄，查找与关闭由客户端锁串行化。
  std::unordered_map<int, Fh*> fd_map;
  // 单独登记低层直接持有且尚未释放的句柄。
  set<Fh*> ll_unclosed_fh_set;
  // 跟踪仍打开的目录流，卸载时可统一清理。
  std::unordered_set<dir_result_t*> opened_dirs;
  // 被禁止访问后自动重连时推进代次，旧写句柄再取能力时会被拒绝。
  uint64_t fd_gen = 1;

  // 标记挂载已被中止，供清理和恢复路径判断。
  bool   mount_aborted = false;
  // 已被集群列入禁止访问名单时停止继续发送请求。
  bool   blocklisted = false;

  // 以真实编号和快照号区分同一文件的不同缓存版本。
  std::unordered_map<vinodeno_t, Inode*> inode_map;
  // 从外部替代号反查带快照的真实身份。
  std::unordered_map<ino_t, vinodeno_t> faked_ino_map;
  // 记录可分配的替代编号区间。
  interval_set<ino_t> free_faked_inos;
  // 保存普通编号最近的分配位置。
  ino_t last_used_faked_ino;
  // 单独记录最近使用的根编号。
  ino_t last_used_faked_root;

  // 缓存按本地地址匹配的 OSD，初始值表示尚无匹配。
  int local_osd = -ENXIO;
  // 只有 OSD 图版本变化才重新执行地址匹配。
  epoch_t local_osd_epoch = 0;

  // mds requests
  // 为新元数据请求递增分配事务号。
  ceph_tid_t last_tid = 0;
  // 向 MDS 通告最老未完成事务，排除设置文件锁的请求。
  ceph_tid_t oldest_tid = 0; // oldest incomplete mds request, excluding setfilelock requests
  // 登记时持有请求引用，非安全回复返回后仍需保留至确认或异常清理。
  map<ceph_tid_t, MetaRequest*> mds_requests;

  // cap flushing
  // 能力刷新使用独立编号，同步只需等到记录的边界。
  ceph_tid_t last_flush_tid = 1;

  // 暂缓归还能力的 inode 等待定期复查。
  xlist<Inode*> delayed_list;
  // 按正在刷新能力的 inode 计数，同一 inode 的多批刷新不重复增加。
  int num_flushing_caps = 0;
  // 按域根 inode 号索引快照继承关系。
  std::unordered_map<inodeno_t, SnapRealm*> snap_realms;
  // 保存打开会话时要提交给 MDS 的客户端信息。
  std::map<std::string, std::string> metadata;

  // 记录上一次自动重连的单调时间。
  ceph::coarse_mono_time last_auto_reconnect;
  // 能力延迟归还期限和挂载超时均以秒保存。
  std::chrono::seconds caps_release_delay, mount_timeout;
  int injected_write_delay_secs;
  // trace generation
  std::ofstream traceout;

  // 控制加密访问检查及是否允许用户操作备用名。
  bool fscrypt_as;

  // 分别唤醒等待挂载资源清理和同步进度的线程。
  ceph::condition_variable mount_cond, sync_cond;

  // 按池编号与命名空间缓存探测中、已探测及读写授权位。
  std::map<std::pair<int64_t,std::string>, int> pool_perms;
  // 同一键已有探测时放锁等待，唤醒后重新查表，结果不确定时可重试。
  std::list<ceph::condition_variable*> waiting_for_pool_perm;

  // 查找遇到进行中的重命名时等待目录项关系稳定。
  std::list<ceph::condition_variable*> waiting_for_rename;

  // 记录清理内核目录缓存时重新挂载的失败重试次数，成功清零。
  uint64_t retries_on_invalidate = 0;

  // state reclaim
  // 保存会话回收回复产生的错误。
  int reclaim_errno = 0;
  // 取回收回复中的最高 OSD 图版本，等本地追上后再核实禁止访问状态。
  epoch_t reclaim_osd_epoch = 0;
  // 记录被回收客户端的地址集合，供 OSD 图检查。
  entity_addrvec_t reclaim_target_addrs;

  // dentry lease metrics
  uint64_t dentry_nr = 0;
  uint64_t dlease_hits = 0;
  uint64_t dlease_misses = 0;

  uint64_t cap_hits = 0;
  uint64_t cap_misses = 0;

  uint64_t opened_files = 0;
  uint64_t pinned_icaps = 0;
  uint64_t opened_inodes = 0;

  uint64_t total_read_ops = 0;
  uint64_t total_read_size = 0;

  uint64_t total_write_ops = 0;
  uint64_t total_write_size = 0;

  // 保护延迟归还表，批处理在客户端锁内短暂取此锁交换整表。
  ceph::spinlock delay_i_lock;
  // 按 inode 汇集待扣减引用数，交换出批次后才实际释放。
  std::map<Inode*,int> delay_i_release;

  uint64_t nr_metadata_request = 0;
  uint64_t nr_read_request = 0;
  uint64_t nr_write_request = 0;

  // 保存 MDS 路径授权规则，用文件系统、路径和用户组身份匹配。
  std::vector<MDSCapAuth> cap_auths;

  // 会话协商时声明客户端支持的协议特性。
  feature_bitset_t myfeatures;

  // 区分 FUSE 接入和直接使用客户端库的权限策略。
  bool is_fuse = false;
  // 控制非 FUSE 入口是否在本地检查权限。
  bool client_permissions;
  // 控制备用名虚拟属性的读取和修改。
  bool alternate_name_visible;
  // 表示 FUSE 是否由内核执行默认权限检查。
  bool fuse_default_permissions;
  // 控制查找和快照操作是否遵守子卷快照可见性。
  bool respect_subvolume_snapshot_visibility;

  // 为目录名字规范化和大小写折叠提供区域设置。
  std::locale m_locale;

};

/**
 * Specialization of Client that manages its own Objecter instance
 * and handles init/shutdown of messenger/monclient
 */
// 独立客户端自行创建和销毁 Objecter，并管理认证及启动顺序。
class StandaloneClient : public Client
{
public:
  // 使用传入的异步执行环境构造对象请求接口。
  StandaloneClient(Messenger *m, MonClient *mc, boost::asio::io_context& ictx);

  // 析构时删除本实例创建的 Objecter。
  ~StandaloneClient() override;

  // 注册消息分派并认证，失败时停止定时器、对象服务和监视器客户端。
  int init() override;
  // 先结束通用客户端工作，再停 Objecter 和监视器客户端。
  void shutdown() override;
};

#endif
