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


#ifndef CEPH_CDIR_H
#define CEPH_CDIR_H

#include <iosfwd>
#include <list>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "common/config.h"
#include "include/buffer_fwd.h"
#include "include/counter.h"
#include "include/types.h"

#include "snap.h" // for struct sr_t
#include "CInode.h"
#include "MDSCacheObject.h"
#include "Mutation.h" // for struct MDLockCache
#include "LogSegmentRef.h"

struct DirStat;
struct session_info_t;
class bloom_filter;
class CDentry;
class MDCache;
class MDSContext;

std::ostream& operator<<(std::ostream& out, const class CDir& dir);

// 一个对象管理目录 inode 的一个哈希分片，维护缓存项、权威边界和写回进度。
class CDir : public MDSCacheObject, public Counter<CDir> {
public:
  MEMPOOL_CLASS_HELPERS();

  // 同一名字可有多个以快照末端区分的版本，空链接也占用索引键。
  typedef mempool::mds_co::map<dentry_key_t, CDentry*> dentry_key_map;
  // 仅需记录目录项身份时使用同一种有序键集合。
  typedef mempool::mds_co::set<dentry_key_t> dentry_key_set;

  // 可写引用供新建或投影阶段填充分片头。
  using fnode_ptr = std::shared_ptr<fnode_t>;
  // 已发布的头允许缓存与日志事件共享只读内容。
  using fnode_const_ptr = std::shared_ptr<const fnode_t>;

  // 在元数据缓存内存池内分配分片头及共享引用的控制块。
  template <typename ...Args>
  static fnode_ptr allocate_fnode(Args && ...args) {
    // 每组构造参数复用分配器，实际对象由共享引用管理。
    static mempool::mds_co::pool_allocator<fnode_t> allocator;
    return std::allocate_shared<fnode_t>(allocator, std::forward<Args>(args)...);
  }

  // 保存异步编码一个非空目录项所需的数据，避免稍后重新遍历链接。
  struct dentry_commit_item {
    // 后端键已经编码名称和快照区间末端。
    std::string key;
    // 值中另存有效区间起点，与键中的末端配对。
    snapid_t first;
    // 远程项使用编号和类型，主项则编码完整 inode。
    bool is_remote = false;

    // 远程链接只记录目标编号，无需持有目标对象。
    inodeno_t ino;
    // 远端文件类型采用目录项类型编码。
    unsigned char d_type;
    // 两种链接都可附带备用名称。
    mempool::mds_co::string alternate_name;

    // 只有主链接目标拥有快照域时才编码域节点。
    bool snaprealm = false;
    // 排队前复制域节点内容，避免异步阶段读取已变化的域。
    sr_t srnode;

    // 符号链接的目标字符串与 inode 主体分别保存。
    mempool::mds_co::string symlink;
    // 采集时可用的 MDS 特性决定 inode 及历史版本的编码。
    uint64_t features;
    // 本项在共用分片树缓冲区中占用的字节数。
    uint64_t dft_len;
    // 固定采集时的只读 inode 版本。
    CInode::inode_const_ptr inode;
    // 可空的扩展属性映射，空指针编码为空集合。
    CInode::xattr_map_const_ptr xattrs;
    // 历史 inode 版本按快照组织，供恢复旧视图。
    CInode::old_inode_map_const_ptr old_inodes;
    // 记录目标保留的最早快照边界。
    snapid_t oldest_snap;
    // 将已知的元数据损坏标记随主项持久化。
    damage_flags_t damage_flags;
  };

  // -- freezing --
  // 同一冻结范围的各分片共享一份排空计数和完成标志。
  struct freeze_tree_state_t {
    // 最后一个外部引用可能在后代释放，由此找到负责收尾的根。
    CDir *dir; // freezing/frozen tree root
    // 汇总直接和嵌套权威引用，等待期间包含发起者自身的一份。
    int auth_pins = 0;
    // 尚未置位表示仍在等待排空，置位后整树已被冻结。
    bool frozen = false;
    // 创建共享状态时即确定完成冻结的根分片。
    freeze_tree_state_t(CDir *d) : dir(d) {}
  };

  class scrub_info_t {
  public:
    MEMPOOL_CLASS_HELPERS();
    struct scrub_stamps {
      version_t version = 0;
      utime_t time;
    };

    scrub_info_t() {}

    scrub_stamps last_recursive; // when we last finished a recursive scrub
    scrub_stamps last_local; // when we last did a local scrub

    bool directory_scrubbing = false; /// safety check
    bool last_scrub_dirty = false; /// is scrub info dirty or is it flushed to fnode?

    ScrubHeaderRef header;
  };

  // -- pins --
  // 按键等待表从空变为非空时持有一次。
  static const int PIN_DNWAITER =     1;
  // 为等待 inode 的引用类别保留独立编号。
  static const int PIN_INOWAITER =    2;
  // 全部子项共用一个引用，最后一项移除时释放。
  static const int PIN_CHILD =        3;
  // 冻结完成后维持驻留，解冻时配对归还。
  static const int PIN_FROZEN =       4;
  // 子树边界在权威映射中独立存在时保留分片。
  static const int PIN_SUBTREE =      5;
  // 导入期间保留正在接管的目标。
  static const int PIN_IMPORTING =    7;
  // 作为导入范围的边界时独立固定。
  static const int PIN_IMPORTBOUND =  9;
  // 导出边界即使暂时没有目录项也需保留。
  static const int PIN_EXPORTBOUND = 10;
  // 目录 inode 要求其分片继续驻留时使用。
  static const int PIN_STICKY =      11;
  // 裁剪非权威缓存期间临时保护子树。
  static const int PIN_SUBTREETEMP = 12;  // used by MDCache::trim_non_auth()

  // -- state --
  // 全量枚举结束后可按缓存判断缺项，坏片仍须核对损坏记录。
  static const unsigned STATE_COMPLETE =      (1<< 0);  // the complete contents are in cache
  // 仅在已冻结的树根置位，后代通过共享状态感知。
  static const unsigned STATE_FROZENTREE =    (1<< 1);  // root of tree (bounded by exports)
  // 树根正在等待权威引用排空。
  static const unsigned STATE_FREEZINGTREE =  (1<< 2);  // in process of freezing
  // 当前单个分片已经冻结。
  static const unsigned STATE_FROZENDIR =     (1<< 3);
  // 单片冻结已发起，仍在等待冻结条件满足。
  static const unsigned STATE_FREEZINGDIR =   (1<< 4);
  // 一轮后端写回尚未完成核销。
  static const unsigned STATE_COMMITTING =    (1<< 5);  // mid-commit
  // 全量读取在途，单独按键读由按键等待表协调。
  static const unsigned STATE_FETCHING =      (1<< 6);  // currenting fetching
  // 新建分片尚未发出创建日志完成通知。
  static const unsigned STATE_CREATING =      (1<< 7);
  // 此分片界定导入范围。
  static const unsigned STATE_IMPORTBOUND =   (1<< 8);
  // 此分片界定导出范围。
  static const unsigned STATE_EXPORTBOUND =   (1<< 9);
  // 本分片参与导出，所属 inode 同时累计导出片数。
  static const unsigned STATE_EXPORTING =     (1<<10);
  // 正在接收其他节点移交的权威状态。
  static const unsigned STATE_IMPORTING =     (1<<11);
  // 正在重分片，新建目标首次提交需写入全部实项。
  static const unsigned STATE_FRAGMENTING =   (1<<12);
  // 所属目录要求保留分片，允许旧片收尾时仍有粘性引用。
  static const unsigned STATE_STICKY =        (1<<13);  // sticky pin due to inode stickydirs
  // 重分片已逐项固定，后来加入的目录项也需补取引用。
  static const unsigned STATE_DNPINNEDFRAG =  (1<<14);  // dir is refragmenting
  // 已启动递归统计汇入，等待构造对应日志记录。
  static const unsigned STATE_ASSIMRSTAT =    (1<<15);  // assimilating inode->frag rstats
  // 分片树变更仍可能需要经分片树锁汇总。
  static const unsigned STATE_DIRTYDFT =      (1<<16);  // dirty dirfragtree
  // 全读发现分片对象或头损坏，可与完整位共存。
  static const unsigned STATE_BADFRAG =       (1<<17);  // bad dirfrag
  // 本片已纳入打开文件表的跟踪范围。
  static const unsigned STATE_TRACKEDBYOFT =  (1<<18);  // tracked by open file table
  // 辅助子树保留独立边界，阻止常规子树合并。
  static const unsigned STATE_AUXSUBTREE =    (1<<19);  // no subtree merge
  // 区分后台全读，使前台按键请求仍可单独发出。
  static const unsigned STATE_BACKEND_FETCH = (1<<20);  // background prefetch

  // common states
  // 零表示这里没有设置额外的分片状态位。
  static const unsigned STATE_CLEAN =  0;

  // these state bits are preserved by an import/export
  // ...except if the directory is hashed, in which case none of them are!
  // 对端导出的状态中仅这些位可带到新权威。
  static const unsigned MASK_STATE_EXPORTED = 
  (STATE_COMPLETE|STATE_DIRTY|STATE_DIRTYDFT|STATE_BADFRAG);
  // 接收方在覆盖状态前保留本地迁移、冻结与驻留信息。
  static const unsigned MASK_STATE_IMPORT_KEPT = 
  (						  
   STATE_IMPORTING |
   STATE_IMPORTBOUND |
   STATE_EXPORTBOUND |
   STATE_FROZENTREE |
   STATE_STICKY |
   STATE_TRACKEDBYOFT);
  // 交出权威后仍需维持的本地状态。
  static const unsigned MASK_STATE_EXPORT_KEPT = 
  (STATE_EXPORTING |
   STATE_IMPORTBOUND |
   STATE_EXPORTBOUND |
   STATE_FROZENTREE |
   STATE_FROZENDIR |
   STATE_STICKY |
   STATE_TRACKEDBYOFT);
  // 拆分和合并只搬运仍适用于目标的脏位、边界与恢复标志。
  static const unsigned MASK_STATE_FRAGMENT_KEPT = 
  (STATE_DIRTY |
   STATE_EXPORTBOUND |
   STATE_IMPORTBOUND |
   STATE_AUXSUBTREE |
   STATE_REJOINUNDEF);

  // -- rep spec --
  // 未指定目录复制策略。
  static const int REP_NONE =     0;
  // 复制策略覆盖全部目标节点。
  static const int REP_ALL =      1;
  // 复制目标由显式节点集合限定。
  static const int REP_LIST =     2;

  // 撤销导入退为副本时使用的序号。
  static const unsigned EXPORT_NONCE  = 1;

  // -- wait masks --
  // 用于批量取出按名称和快照等待的回调。
  static const uint64_t WAIT_DENTRY       = (1<<0);  // wait for item to be in cache
  // 全读成功时唤醒，按键读发现非致命头损坏也会以 -EIO 结束这组等待。
  static const uint64_t WAIT_COMPLETE     = (1<<1);  // wait for complete dir contents
  // 等待冻结成功，取消冻结时收到失败。
  static const uint64_t WAIT_FROZEN       = (1<<2);  // auth pins removed
  // 等待创建记入日志段，不等同于对象写回完成。
  static const uint64_t WAIT_CREATED	  = (1<<3);  // new dirfrag is logged
  // 低四位留给本分片的专用事件。
  static const uint64_t WAIT_BITS         = 4;

  // 目录项锁的等待位从分片专用位之后开始。
  static const int WAIT_DNLOCK_OFFSET = 4;

  // 同时选取全部分片专用事件，不包含基类的高位事件。
  static const uint64_t WAIT_ANY_MASK = ((1ul << WAIT_BITS) - 1);
  // 等待权威归一的请求需要转交实际子树根。
  static const uint64_t WAIT_ATSUBTREEROOT = (WAIT_SINGLEAUTH);

  // -- dump flags --
  static const int DUMP_PATH             = (1 << 0);
  static const int DUMP_DIRFRAG          = (1 << 1);
  static const int DUMP_SNAPID_FIRST     = (1 << 2);
  static const int DUMP_VERSIONS         = (1 << 3);
  static const int DUMP_REP              = (1 << 4);
  static const int DUMP_DIR_AUTH         = (1 << 5);
  static const int DUMP_STATES           = (1 << 6);
  static const int DUMP_MDS_CACHE_OBJECT = (1 << 7);
  static const int DUMP_ITEMS            = (1 << 8);
  static const int DUMP_ALL              = (-1);
  static const int DUMP_DEFAULT          = DUMP_ALL & (~DUMP_ITEMS);

  // 绑定目录、哈希范围和缓存，调用者明确指定本地是否权威。
  CDir(CInode *in, frag_t fg, MDCache *mdc, bool auth);
  // 销毁前需由持有者解除外部挂钩及目录项关联。
  ~CDir() noexcept;

  std::string_view pin_name(int p) const override {
    switch (p) {
    case PIN_DNWAITER: return "dnwaiter";
    case PIN_INOWAITER: return "inowaiter";
    case PIN_CHILD: return "child";
    case PIN_FROZEN: return "frozen";
    case PIN_SUBTREE: return "subtree";
    case PIN_IMPORTING: return "importing";
    case PIN_IMPORTBOUND: return "importbound";
    case PIN_EXPORTBOUND: return "exportbound";
    case PIN_STICKY: return "sticky";
    case PIN_SUBTREETEMP: return "subtreetemp";
    default: return generic_pin_name(p);
    }
  }

  // 同类缓存对象按目录编号与分片标识组成的键排序。
  bool is_lt(const MDSCacheObject *r) const override {
    return dirfrag() < (static_cast<const CDir*>(r))->dirfrag();
  }

  // 对齐直接统计的汇总轮次，调用者应已建立投影。
  void resync_accounted_fragstat();
  // 对齐递归统计的汇总轮次，版本变化时丢弃旧区间差额。
  void resync_accounted_rstat();
  // 在指定变更内汇入未被冻结的子 inode 统计。
  void assimilate_dirty_rstat_inodes(MutationRef& mut);
  // 将本轮子项写入日志描述，遗留项交给嵌套统计锁继续处理。
  void assimilate_dirty_rstat_inodes_finish(EMetaBlob *blob);

  // 标记导出时同时维护整个目录正在导出的分片总数。
  void mark_exporting() {
    state_set(CDir::STATE_EXPORTING);
    inode->num_exporting_dirs++;
  }
  // 与标记导出配对，避免目录长期被视作仍在迁移。
  void clear_exporting() {
    state_clear(CDir::STATE_EXPORTING);
    inode->num_exporting_dirs--;
  }

  // 返回当前已应用的头版本，可能领先于后端确认进度。
  version_t get_version() const { return fnode->version; }
  // 仅在没有待应用投影时允许用当前头重置版本分配起点。
  void update_projected_version() {
    ceph_assert(projected_fnode.empty());
    projected_version = fnode->version;
  }
  // 读取已预留的最新版本，可能尚未生成对应的持久化记录。
  version_t get_projected_version() const { return projected_version; }

  // 直接替换只读头，调用者自行维护版本和脏状态。
  void reset_fnode(fnode_const_ptr&& ptr) {
    fnode = std::move(ptr);
  }
  // 安装初始头并同步各阶段版本，要求没有投影或提交在途。
  void set_fresh_fnode(fnode_const_ptr&& ptr);

  // 返回当前发布的分片头，日志事件可另持共享引用。
  const fnode_const_ptr& get_fnode() const {
    return fnode;
  }

  // only used for updating newly allocated CDir
  // 仅供新分片初始化，已与日志共享的分片头应通过投影更新。
  fnode_t* _get_fnode() {
    // 首次写入前脱离所有空片共用的默认对象。
    if (fnode == empty_fnode)
      reset_fnode(allocate_fnode());
    return const_cast<fnode_t*>(fnode.get());
  }

  // 读取在途修改叠加后的最新视图，无投影时回退到当前头。
  const fnode_const_ptr& get_projected_fnode() const {
    if (projected_fnode.empty())
      return fnode;
    else
      return projected_fnode.back();
  }

  // fnode should have already been projected in caller's context
  // 调用方已为当前变更投影时才能取得队尾可写对象。
  fnode_t* _get_projected_fnode() {
    ceph_assert(!projected_fnode.empty());
    return const_cast<fnode_t*>(projected_fnode.back().get());
  }

  // 按变更复用或追加投影，后续修改应写入返回的副本。
  fnode_ptr project_fnode(const MutationRef& mut);

  // 将队首投影应用到缓存，并交给指定日志段跟踪写回。
  void pop_and_dirty_projected_fnode(LogSegmentRef const& ls, const MutationRef& mut);
  // 队列非空即表示尚有未应用的分片头。
  bool is_projected() const { return !projected_fnode.empty(); }
  // 分配严格超过下限的下一个投影版本。
  version_t pre_dirty(version_t min=0);
  // 内部标脏入口负责关联日志段，首次标脏要求有段可挂。
  void _mark_dirty(LogSegmentRef const& ls);
  // 只设置脏位及其驻留引用，不负责挂接日志段。
  void _set_dirty_flag() {
    // 重复标脏不能重复获取同一引用。
    if (!state_test(STATE_DIRTY)) {
      state_set(STATE_DIRTY);
      get(PIN_DIRTY);
    }
  }
  // 权威分片按可选投影版本检查是否还需登记这次修改。
  void mark_dirty(LogSegmentRef const& ls, version_t pv=0);
  // 释放脏引用并脱离日志段的新建和脏分片列表。
  void mark_clean();

  // 是否新建取决于日志段挂钩，不能仅凭头版本判断。
  bool is_new() { return item_new.is_on_list(); }
  // 将分片挂入新建列表并恢复等待创建日志的请求。
  void mark_new(LogSegmentRef const& ls);

  // 查询分片级损坏标志，单项损坏还需查损坏表。
  bool is_bad() { return state_test(STATE_BADFRAG); }

  /**
   * Call to start this CDir on a new scrub.
   * @pre It is not currently scrubbing
   * @pre The CDir is marked complete.
   * @post It has set up its internal scrubbing state.
   */
  void scrub_initialize(const ScrubHeaderRef& header);
  const ScrubHeaderRef& get_scrub_header() {
    static const ScrubHeaderRef nullref;
    return scrub_infop ? scrub_infop->header : nullref;
  }

  bool scrub_is_in_progress() const {
    return (scrub_infop && scrub_infop->directory_scrubbing);
  }

  /**
   * Call this once all CDentries have been scrubbed, according to
   * scrub_dentry_next's listing. It finalizes the scrub statistics.
   */
  void scrub_finished();

  void scrub_aborted();
  /**
   * Tell the CDir to do a local scrub of itself.
   * @pre The CDir is_complete().
   * @returns true if the rstats and directory contents match, false otherwise.
   */
  bool scrub_local();

  /**
   * Go bad due to a damaged dentry (register with damagetable and go BADFRAG)
   */
  // 将特定名称及快照版本的损坏登记到 MDS 损坏表。
  void go_bad_dentry(snapid_t last, std::string_view dname);

  const scrub_info_t *scrub_info() const {
    if (!scrub_infop)
      scrub_info_create();
    return scrub_infop.get();
  }

  // -- accessors --
  // 获得目录编号，同一目录的其他分片也共享此值。
  inodeno_t ino()     const { return inode->ino(); }          // deprecate me?
  // 仅返回目录内的哈希分片标识。
  frag_t    get_frag()    const { return frag; }
  // 组合目录编号和分片标识，区分不同目录中哈希范围相同的分片。
  dirfrag_t dirfrag() const { return dirfrag_t(inode->ino(), frag); }

  // 取得承载本片的目录 inode。
  CInode *get_inode()    { return inode; }
  // 只读调用者经此入口查看目录 inode。
  const CInode *get_inode() const { return inode; }
  // 沿目录 inode 的主父项找到上一级分片。
  CDir *get_parent_dir() { return inode->get_parent_dir(); }

  // 遍历整个缓存索引，包括空项和历史版本。
  dentry_key_map::iterator begin() { return items.begin(); }
  // 返回缓存索引的尾后位置。
  dentry_key_map::iterator end() { return items.end(); }
  // 定位首个不小于给定键的位置，可用于范围扫描。
  dentry_key_map::iterator lower_bound(dentry_key_t key) { return items.lower_bound(key); }
  // 跳过给定键，从严格更大的位置继续。
  dentry_key_map::iterator upper_bound(dentry_key_t key) { return items.upper_bound(key); }

  // 当前视图中的非空链接数量。
  unsigned get_num_head_items() const { return num_head_items; }
  // 当前视图的空占位数量，快速拆分判断会考虑这些候选项。
  unsigned get_num_head_null() const { return num_head_null; }
  // 历史非空项也会增加后端键数量。
  unsigned get_num_snap_items() const { return num_snap_items; }
  // 历史区间中的空链接只计入缓存规模。
  unsigned get_num_snap_null() const { return num_snap_null; }
  // 四类缓存项互斥，总数应等于索引大小。
  unsigned get_num_any() const { return num_head_items + num_head_null + num_snap_items + num_snap_null; }
  
  bool check_rstats(bool scrub=false);

  // 目录项首次变脏时增加待写项数。
  void inc_num_dirty() { num_dirty++; }
  // 清除目录项脏状态时配对扣减，禁止下溢。
  void dec_num_dirty() { 
    ceph_assert(num_dirty > 0);
    num_dirty--; 
  }
  // 返回脏目录项数，不包含分片头自身的脏位。
  int get_num_dirty() const {
    return num_dirty;
  }

  // 按带能力的 inode 增减数量，跨越零时更新打开文件表。
  void adjust_num_inodes_with_caps(int d);

  // 以投影直接统计返回文件和子目录的总项数。
  int64_t get_frag_size() const {
    return get_projected_fnode()->fragstat.size();
  }

  // -- dentries and inodes --
  // 按完整键查找，快照末端必须精确相等。
  CDentry* lookup_exact_snap(std::string_view dname, snapid_t last);
  // 按闭区间查可见项，默认查当前视图，返回对象可能是空链接。
  CDentry* lookup(std::string_view n, snapid_t snap=CEPH_NOSNAP);

  // 在链接类型或权威变化后重新选择回收队列。
  void adjust_dentry_lru(CDentry *dn);
  // 为指定区间插入负缓存或等待建链的占位。
  CDentry* add_null_dentry(std::string_view dname,
			   snapid_t first=2, snapid_t last=CEPH_NOSNAP);
  // 新建主项并关联本地 inode，接管备用名称。
  CDentry* add_primary_dentry(std::string_view dname, CInode *in, mempool::mds_co::string alternate_name,
			      snapid_t first=2, snapid_t last=CEPH_NOSNAP);
  // 仅凭目标编号和类型即可新建远程项。
  CDentry* add_remote_dentry(std::string_view dname, inodeno_t ino, unsigned char d_type,
                             mempool::mds_co::string alternate_name,
			     snapid_t first=2, snapid_t last=CEPH_NOSNAP);
  // 彻底移除目录项，要求客户端租约已释放。
  void remove_dentry( CDentry *dn );         // delete dentry
  // 将现有空项原位转为远程链接。
  void link_remote_inode( CDentry *dn, inodeno_t ino, unsigned char d_type);
  // 从目标投影模式取得类型后按远程链接登记。
  void link_remote_inode( CDentry *dn, CInode *in );
  // 将空项接成主链接并更新父子引用。
  void link_primary_inode( CDentry *dn, CInode *in );
  // 解链后保留空项，可由调用方选择暂缓调整回收队列。
  void unlink_inode(CDentry *dn, bool adjust_lru=true);
  // 新项解链且无外部持有者时可免去后端删除。
  void try_remove_unlinked_dn(CDentry *dn);

  // 将当前视图的淘汰名称记入本地过滤器。
  void add_to_bloom(CDentry *dn);
  // 只有过滤器存在时，未命中才可用于排除名称。
  bool is_in_bloom(std::string_view name);
  // 区分没有过滤器和过滤器给出的否定结果。
  bool has_bloom() { return (bloom ? true : false); }
  // 停止凭本地名称过滤器判定缺项。
  void remove_bloom();

  // 目录进入 stray 后尝试释放剩余空项及历史对象。
  void try_remove_dentries_for_stray();
  // 成功裁剪时传入指针已失效，仍被快照覆盖或引用则返回假。
  bool try_trim_snap_dentry(CDentry *dn, const std::set<snapid_t>& snaps);

  // 按新增哈希位返回子片，普通等待者交回上层，按键等待者随键迁移。
  void split(int bits, std::vector<CDir*>* subs, std::vector<MDSContext*>& waiters, bool replay);
  // 把同一权威和冻结范围内的来源合入本片，回放时跳过现场冻结处理。
  void merge(const std::vector<CDir*>& subs, std::vector<MDSContext*>& waiters, bool replay);

  // 按当前投影规模和历史实项数判断普通拆分。
  bool should_split() const;
  // 快速阈值附近进一步检查投影后的非空链接数。
  bool should_split_fast() const;
  // 检查合并是否满足最小分片深度和项数限制。
  bool should_merge() const;

  // 解析继承后的实际权威节点对。
  mds_authority_t authority() const override;
  // 返回原始委派记录，默认值表示沿目录 inode 继承。
  mds_authority_t get_dir_auth() const { return dir_auth; }
  // 调整委派边界并同步父引用和权威等待者。
  void set_dir_auth(const mds_authority_t &a);
  // 单节点重载同时清除第二权威槽。
  void set_dir_auth(mds_rank_t a) { set_dir_auth(mds_authority_t(a, CDIR_AUTH_UNKNOWN)); }
  // 第二槽有值即处于双权威状态，两个槽的节点号可以相同。
  bool is_ambiguous_dir_auth() const {
    return dir_auth.second != CDIR_AUTH_UNKNOWN;
  }
  // 本地权威且分片记录没有双权威标记。
  bool is_full_dir_auth() const {
    return is_auth() && !is_ambiguous_dir_auth();
  }
  // 本地是副本且分片记录没有双权威标记。
  bool is_full_dir_nonauth() const {
    return !is_auth() && !is_ambiguous_dir_auth();
  }
  
  // 显式委派记录区别于默认继承值时才是独立子树根。
  bool is_subtree_root() const {
    return dir_auth != CDIR_AUTH_DEFAULT;
  }

  // 沿投影父链判断目标是否位于本片之下，包含本片自身。
  bool contains(CDir *x);  // true if we are x or an ancestor of x 

  // for giving to clients
  // 为客户端收集可访问节点，只有权威方提供副本列表。
  void get_dist_spec(std::set<mds_rank_t>& ls, mds_rank_t auth) {
    if (is_auth()) {
      list_replicas(ls);
      // 集合非空时补入权威节点，空集合不单独填入自身。
      if (!ls.empty()) 
	ls.insert(auth);
    }
  }

  // 按会话特性选择是否给分片分布信息添加版本封装。
  static void encode_dirstat(ceph::buffer::list& bl, const session_info_t& info, const DirStat& ds);

  // 基础编码包含快照起点、已应用头和复制策略。
  void _encode_base(ceph::buffer::list& bl) {
    ENCODE_START(1, 1, bl);
    encode(first, bl);
    // 不发送尚未应用的投影头。
    encode(*fnode, bl);
    encode(dir_rep, bl);
    encode(dir_rep_by, bl);
    ENCODE_FINISH(bl);
  }
  // 按基础布局恢复分片内容，版本进度由使用该格式的上层维护。
  void _decode_base(ceph::buffer::list::const_iterator& p) {
    DECODE_START(1, p);
    decode(first, p);
    {
      // 先分配独立头再解码，避免写入共享的空对象。
      auto _fnode = allocate_fnode();
      decode(*_fnode, p);
      reset_fnode(std::move(_fnode));
    }
    // 复制模式和显式目标集合必须按发送顺序恢复。
    decode(dir_rep, p);
    decode(dir_rep_by, p);
    DECODE_FINISH(p);
  }

  // -- state --
  // 检查本地完整位，不能据此排除已登记的损坏。
  bool is_complete() { return state & STATE_COMPLETE; }
  // 当前分片是否正在交出权威。
  bool is_exporting() { return state & STATE_EXPORTING; }
  // 当前分片是否正在接管权威。
  bool is_importing() { return state & STATE_IMPORTING; }
  // 目录分片树是否仍需汇总修改。
  bool is_dirty_dft() { return state & STATE_DIRTYDFT; }

  // 读取复制模式，具体副本另由副本表记录。
  int get_dir_rep() const { return dir_rep; }
  // 判断是否已启用复制策略，不要求当前已有实际副本。
  bool is_rep() const { 
    if (dir_rep == REP_NONE) return false;
    return true;
  }
  // 结合活动节点数判断是否还有增加副本的空间。
  bool can_rep() const;
 
  // -- fetch --
  // 用目录编号和分片号构造元数据池中的对象名。
  object_t get_ondisk_object() { 
    return file_object_t(ino(), frag);
  }
  // 默认受冻结限制，受阻时有回调就等解冻，无回调则放弃本次读取。
  void fetch(std::string_view dname, snapid_t last,
            MDSContext *c, bool ignore_authpinnability=false);
  // 空名称请求整片，走后端时把回调挂到 WAIT_COMPLETE。
  void fetch(MDSContext *c, bool ignore_authpinnability=false) {
    fetch("", CEPH_NOSNAP, c, ignore_authpinnability);
  }
  // 非空批次只接受当前视图的键，回调只挂一个键，重试时仍须复查其余键。
  // 分片版本为零时可传空列表和回调，只取分片头。
  void fetch_keys(const std::vector<dentry_key_t>& keys, MDSContext *c);

#if 0  // unused?
  void wait_for_commit(Context *c, version_t v=0);
#endif
  // 这里只声明指定版本的提交接口，日志段回收调用下方的 commit。
  void commit_to(version_t want);
  // 等待至少指定版本提交，零取当前版本，负优先级使用默认值。
  void commit(version_t want, MDSContext *c,
	      bool ignore_authpinnability=false, int op_prio=-1);

  // -- dirtyness --
  // 最近一次发起的写回版本，可领先于已确认版本。
  version_t get_committing_version() const { return committing_version; }
  // 已由完成路径确认的版本，用于判断等待者是否满足。
  version_t get_committed_version() const { return committed_version; }
  // 直接恢复已确认进度，不会自动唤醒提交等待者。
  void set_committed_version(version_t v) { committed_version = v; }

  // 声明内容完整并丢弃只适用于部分缓存的过滤器。
  void mark_complete();

  // -- reference counting --
  // 分片由零引用转为被持有时固定目录 inode。
  void first_get() override;
  // 分片最后一次释放时配对解除目录 inode 引用。
  void last_put() override;

  // 查询指定名称与快照是否已有等待槽，槽内可以尚无回调。
  bool is_waiting_for_dentry(std::string_view dname, snapid_t snap) {
    return waiting_on_dentry.count(string_snap_t(dname, snap));
  }
  // 将回调登记在精确的名称和快照键下。
  void add_dentry_waiter(std::string_view dentry, snapid_t snap, MDSContext *c);
  // 转移同名闭区间内的等待者，由调用方决定执行时机。
  void take_dentry_waiting(std::string_view dentry, snapid_t first, snapid_t last, std::vector<MDSContext*>& ls);

  // 按事件选择当前分片或子树根作为等待位置。
  void add_waiter(uint64_t mask, MDSContext *c) override;
  // 把匹配的等待者转交输出向量，不立即执行。
  void take_waiting(uint64_t mask, std::vector<MDSContext*>& ls) override;  // may include dentry waiters
  // 负结果立即完成，成功则排队交回 MDS。
  void finish_waiting(uint64_t mask, int result = 0);    // ditto

  // -- import/export --
  // 按需继承导出策略，并把临时策略换算成目标节点。
  mds_rank_t get_export_pin(bool inherit=true) const;
  // 判断指定目的节点是否符合当前导出约束。
  bool is_exportable(mds_rank_t dest) const;

  // 编码可迁移状态后持有临时引用，必须配对完成或撤销。
  void encode_export(ceph::buffer::list& bl);
  // 成功交出权威后扣除随迁热度并释放临时引用。
  void finish_export();
  // 导出取消时仅归还编码阶段持有的临时引用。
  void abort_export() {
    put(PIN_TEMPEXPORTING);
  }
  // 导入时在本地日志段恢复脏分片与待汇总锁。
  void decode_import(ceph::buffer::list::const_iterator& blp, LogSegmentRef const& ls);
  // 撤销导入后退回副本状态，清除本地写回责任。
  void abort_import();

  // -- auth pins --
  // 失败时可选返回非权威、分片调整或树导出等阻塞原因。
  bool can_auth_pin(int *err_ret=nullptr) const override;
  // 直接取得的权威引用数，包含冻结请求自身可能持有的一份。
  int get_auth_pins() const { return auth_pins; }
  // 经目录项传入的嵌套权威引用数。
  int get_dir_auth_pins() const { return dir_auth_pins; }
  // 阻止权威迁移，调用者需先判断是否允许取得引用。
  void auth_pin(void *who) override;
  // 配对释放后可能同步推进等待中的冻结。
  void auth_unpin(void *who) override;

  // 按带符号增量调整嵌套引用，必要时同步共享树计数。
  void adjust_nested_auth_pins(int dirinc, void *by);
  void verify_fragstat();

  // 遍历嵌套后代，不回调起点，返回假只剪掉该分支。
  void _walk_tree(std::function<bool(CDir*)> cb);

  // 返回真表示树已冻结，返回假需等待冻结完成事件。
  bool freeze_tree();
  // 在排空后落实冻结，建立或传播共享边界。
  void _freeze_tree();
  // 解除树冻结或取消尚未完成的排空。
  void unfreeze_tree();
  // 将重命名迁出的分支从原冻结树中解绑。
  void adjust_freeze_after_rename(CDir *dir);

  // 只冻结本片，未立即完成时保留发起引用。
  bool freeze_dir();
  // 直接建立单片冻结状态，也供重分片初始化使用。
  void _freeze_dir();
  // 解除单片冻结，取消时另行通知等待冻结者失败。
  void unfreeze_dir();

  // 重新检查单片与整树排空条件，必要时把完成动作转到根。
  void maybe_finish_freeze();

  // 累计本片和嵌套后代上等待解冻的回调数量。
  size_t count_unfreeze_tree_waiters() {
    size_t n = count_unfreeze_dir_waiters();
    // 遍历不包含起点，因此先计入本片再累加后代。
    _walk_tree([&n](CDir *dir) {
        n += dir->count_unfreeze_dir_waiters();
        return true;
      });
    return n;
  }
  // 只统计本分片的解冻等待事件。
  inline size_t count_unfreeze_dir_waiters() const { return count_waiters(WAIT_UNFREEZE); }

  // 返回值依次表示树正在冻结和已经冻结，二者互斥。
  std::pair<bool,bool> is_freezing_or_frozen_tree() const {
    // 有共享状态即可感知祖先发起的冻结。
    if (freeze_tree_state) {
      if (freeze_tree_state->frozen)
	return std::make_pair(false, true);
      return std::make_pair(true, false);
    }
    // 未加入任何冻结树时两个结果都为假。
    return std::make_pair(false, false);
  }

  // 单片或所属树仍在排空都算冻结中。
  bool is_freezing() const override { return is_freezing_dir() || is_freezing_tree(); }
  // 判断所属树是否尚在等待引用归还。
  bool is_freezing_tree() const {
    // 全局没有排空中的树时跳过共享状态查询。
    if (!num_freezing_trees)
      return false;
    return is_freezing_or_frozen_tree().first;
  }
  // 只有发起树冻结且尚未完成的根带此标志。
  bool is_freezing_tree_root() const { return state & STATE_FREEZINGTREE; }
  // 单片冻结的排空标记不向后代传播。
  bool is_freezing_dir() const { return state & STATE_FREEZINGDIR; }

  // 任一范围已冻结都限制新的权威操作。
  bool is_frozen() const override { return is_frozen_dir() || is_frozen_tree(); }
  // 通过共享状态识别整树冻结，包含非根成员。
  bool is_frozen_tree() const {
    // 全局没有已冻结的树时无需访问共享状态。
    if (!num_frozen_trees)
      return false;
    return is_freezing_or_frozen_tree().second;
  }
  // 仅判断本片是否为已冻结树的根。
  bool is_frozen_tree_root() const { return state & STATE_FROZENTREE; }
  // 只检查本片独立的冻结状态。
  bool is_frozen_dir() const { return state & STATE_FROZENDIR; }

  // 树冻结要求直接和整树引用都已排空，并满足上层约束。
  bool is_freezeable(bool freezing=false) const {
    // no nested auth pins.
    // 已发起时扣除自身的一份，树总数还必须与根的直接引用数相等。
    if (auth_pins - (freezing ? 1 : 0) > 0 ||
	(freeze_tree_state && freeze_tree_state->auth_pins != auth_pins))
      return false;

    // inode must not be frozen.
    // 非独立根需要依赖目录 inode，不能跨过其冻结状态。
    if (!is_subtree_root() && inode->is_frozen())
      return false;

    return true;
  }

  // 单片冻结只核对本片引用和所属目录 inode 的冻结类型。
  bool is_freezeable_dir(bool freezing=false) const {
    // 已在排空时允许保留一份发起引用，但不能遗留嵌套引用。
    if ((auth_pins - freezing) > 0 || dir_auth_pins > 0)
      return false;

    // if not subtree root, inode must not be frozen (tree--frozen_dir is okay).
    // 非独立根允许目录级冻结这一例外。
    if (!is_subtree_root() && inode->is_frozen() && !inode->is_frozen_dir())
      return false;

    return true;
  }

  // 同时检查已冻结计数和仍等待完成的子 inode 链表。
  bool is_any_freezing_or_frozen_inode() const {
    return num_frozen_inodes || !freezing_inodes.empty();
  }
  // 用抑制计数判断锁缓存是否仍限制本片的 inode 冻结。
  bool is_auth_pinned_by_lock_cache() const {
    return frozen_inode_suppressed;
  }
  // 锁缓存取得权威引用后禁止子 inode 进入已冻结状态。
  void disable_frozen_inode() {
    // 已存在冻结目标时不能开始新的抑制期。
    ceph_assert(num_frozen_inodes == 0);
    frozen_inode_suppressed++;
  }
  // 最后一个锁缓存撤除抑制时重试等待中的 inode。
  void enable_frozen_inode();

  std::ostream& print_db_line_prefix(std::ostream& out) const override;
  void print(std::ostream& out) const override;
  void dump(ceph::Formatter *f, int flags = DUMP_DEFAULT) const;
  void dump_load(ceph::Formatter *f);

  // context
  // 借用所属元数据缓存以访问调度、对象读写和锁管理。
  MDCache *mdcache;

  // 所属目录 inode 在本片有引用期间由分片引用固定。
  CInode *inode;  // my inode
  // 本片负责的名称哈希范围。
  frag_t frag;   // my frag

  // 当前分片快照区间起点，初始值与新目录项默认起点一致。
  snapid_t first = 2;
  // 以末端为键记录历史递归统计差额，起点保存在值内。
  mempool::mds_co::compact_map<snapid_t,old_rstat_t> dirty_old_rstat;  // [value.first,key]

  // my inodes with dirty rstat data
  // 待向本片汇入递归差额的主链接目标。
  elist<CInode*> dirty_rstat_inodes;

  // 普通增量写回遍历这条脏目录项链。
  elist<CDentry*> dirty_dentries;
  // 分别把本片挂到日志段的脏列表和新建列表。
  elist<CDir*>::item item_dirty, item_new;

  // lock caches that auth-pin me
  // 持有本片权威引用的锁缓存挂钩，冻结时由 Locker 逐个使其失效。
  elist<MDLockCache::DirItem*> lock_caches_with_auth_pins;

  // all dirfrags within freezing/frozen tree reference the 'state'
  // 同一树内共享，未参与树冻结时为空。
  std::shared_ptr<freeze_tree_state_t> freeze_tree_state;

protected:
  // friends
  friend class Migrator;
  friend class CInode;
  friend class MDCache;
  friend class MDiscover;
  friend class MDBalancer;

  friend class CDirDiscover;
  friend class CDirExport;
  friend class C_IO_Dir_TMAP_Fetched;
  friend class C_IO_Dir_OMAP_Fetched;
  friend class C_IO_Dir_OMAP_FetchedMore;
  friend class C_IO_Dir_Committed;
  friend class C_IO_Dir_Commit_Ops;

  // 空指针枚举全片，有集合则按键读取并接管其内容。
  void _omap_fetch(std::set<std::string> *keys, MDSContext *fin=nullptr);
  // 从累计结果的最大键之后继续，沿用首批记录的提交版本。
  void _omap_fetch_more(version_t omap_version, bufferlist& hdrbl,
			std::map<std::string, bufferlist>& omap, MDSContext *fin);
  // 解码单项并处理快照过期和恢复占位，可能不产生缓存项。
  CDentry *_load_dentry(
      std::string_view key,
      std::string_view dname,
      snapid_t last,
      ceph::buffer::list &bl,
      int pos,
      const std::set<snapid_t> *snaps,
      double rand_threshold,
      bool *force_dirty);

  /**
   * Go bad due to a damaged header (register with damagetable and go BADFRAG)
   */
  // 非致命坏片以 -EIO 结束两类等待，只有全读才置 BADFRAG 和 COMPLETE。
  void go_bad(bool complete);

  // 汇集完整或局部读取结果，装载后再恢复等待者。
  void _omap_fetched(ceph::buffer::list& hdrbl, std::map<std::string, ceph::buffer::list>& omap,
		     bool complete, const std::set<std::string>& keys, int r);

  // -- commit --
  // 比较目标、在途和已提交版本，避免并行覆盖同一分片。
  void _commit(version_t want, int op_prio);
  // 在异步阶段按字节预算分批更新对象，末批写头。
  void _omap_commit_ops(int r, int op_prio, int64_t metapool, version_t version, bool _new,
			std::vector<dentry_commit_item> &to_set, bufferlist &dfts,
			std::vector<std::string> &to_remove,
			mempool::mds_co::compact_set<mempool::mds_co::string> &_stale);
  // 将采集的 inode 数据与对应长度的分片树编码拼成主项。
  void _encode_primary_inode_base(dentry_commit_item &item, bufferlist &dfts,
                                  bufferlist &bl);
  // 收集本轮非空项和删除键并移交 Finisher。
  void _omap_commit(int op_prio);
  // 从已应用链接提取异步编码材料，顺序追加分片树字节。
  void _parse_dentry(CDentry *dn, dentry_commit_item &item,
                     const std::set<snapid_t> *snaps, bufferlist &bl);
  // 汇合写结果后按版本清脏、恢复等待者或继续下一轮提交。
  void _committed(int r, version_t v);

  // 尚无私有头的分片共享此只读初值。
  static fnode_const_ptr empty_fnode;
  // fnode is a pointer to constant fnode_t, the constant fnode_t can be shared
  // by CDir and log events. To update fnode, read-copy-update should be used.

  // 当前已应用的分片头，可与日志记录共享。
  fnode_const_ptr fnode = empty_fnode;

  // 已预留的最高版本，零表示尚未建立版本基线。
  version_t projected_version = 0;
  // 队尾供后续变更复制，队首按顺序应用。
  mempool::mds_co::list<fnode_const_ptr> projected_fnode;

  std::unique_ptr<scrub_info_t> scrub_infop;

  // contents of this directory
  // 缓存索引同时保存当前和历史视图的实项及空项。
  dentry_key_map items;       // non-null AND null
  // 快照末端为当前视图的实项数量。
  unsigned num_head_items = 0;
  // 当前视图中没有链接目标的缓存项数。
  unsigned num_head_null = 0;
  // 具有历史快照末端的实项数量。
  unsigned num_snap_items = 0;
  // 历史区间内没有链接目标的缓存项数。
  unsigned num_snap_null = 0;

  // 待写回的脏目录项数，独立于分片头版本。
  int num_dirty = 0;

  // 按主链接目标计数，多个能力仍只算一个 inode。
  int num_inodes_with_caps = 0;

  // 关闭前台预取后按具名当前视图请求计数，复用在途读取也算一次。
  uint8_t backend_hit_count = 0;  // hit counter for lazy bg prefetch threshold

  // state
  // 最近发起的提交版本，供分页读和合并写请求判断。
  version_t committing_version = 0;
  // 已确认的写回版本，零也用于识别恢复后的首次读取。
  version_t committed_version = 0;

  // 读取时发现的过期后端键，下一次提交时一并删除。
  mempool::mds_co::compact_set<mempool::mds_co::string> stale_items;

  // lock nesting, freeze
  // 已完成冻结的树根总数，用于成员查询快速排除。
  static int num_frozen_trees;
  // 正在等待冻结的树根总数，完成或取消时扣减。
  static int num_freezing_trees;

  // freezing/frozen inodes in this dirfrag
  // 本片内已冻结或权威引用被冻结的 inode 数。
  int num_frozen_inodes = 0;
  // 禁止子 inode 冻结的嵌套计数，归零时才恢复尝试。
  int frozen_inode_suppressed = 0;
  // 尚在等待冻结的 inode，允许回调完成时自行摘链。
  elist<CInode*> freezing_inodes;

  // 经目录项累计的嵌套权威引用，与本片直接引用分开。
  int dir_auth_pins = 0;

  // cache control  (defined for authority; hints for replicas)
  // 权威方决定的复制策略，副本可作为提示使用。
  __s32      dir_rep;
  // 指定列表模式下的目标 MDS 编号集合。
  mempool::mds_co::compact_set<__s32> dir_rep_by;      // if dir_rep == REP_LIST

  // popularity
  // 分片自身的衰减访问量。
  dirfrag_load_vec_t pop_me;
  // 包括下级目录贡献的累计访问量。
  dirfrag_load_vec_t pop_nested;
  // 本权威子树范围内的热度，迁移时随权威转交。
  dirfrag_load_vec_t pop_auth_subtree;
  // 嵌套累计中的权威负载，导入导出时相应增减。
  dirfrag_load_vec_t pop_auth_subtree_nested;

  // 上次热度采样的单调时钟时间，零值表示初始状态。
  ceph::coarse_mono_time last_popularity_sample = ceph::coarse_mono_clock::zero();

  // 按访问热度维护的子目录链，主链接移动时同步调整。
  elist<CInode*> pop_lru_subdirs;

  // 淘汰当前项时建立的本地名称过滤器，完整读取后释放。
  std::unique_ptr<bloom_filter> bloom; // XXX not part of mempool::mds_co
  /* If you set up the bloom filter, you must keep it accurate!
   * It's deleted when you mark_complete() and is deliberately not serialized.*/

  // 以最低要求版本分组，提交完成后从小到大恢复满足条件的回调。
  mempool::mds_co::compact_map<version_t, std::vector<MDSContext*, mempool::mds_co::pool_allocator<MDSContext*>>> waiting_for_commit;

  // -- waiters --
  // 名称和快照共同标识等待槽，同键请求可以共用一次后端读取。
  mempool::mds_co::map< string_snap_t, std::vector<MDSContext*, mempool::mds_co::pool_allocator<MDSContext*>>> waiting_on_dentry; // FIXME string_snap_t not in mempool

private:
  friend std::ostream& operator<<(std::ostream& out, const class CDir& dir);

  // 读取发现需要持久化的清理工作时，按需创建新的脏版本。
  void log_mark_dirty();

  /**
   * Create a scrub_info_t struct for the scrub_infop pointer.
   */
  void scrub_info_create() const;
  /**
   * Delete the scrub_infop if it's not got any useful data.
   */
  void scrub_maybe_delete_info();

  // 接入主父项后同步 inode 引用、快照域和能力跟踪。
  void link_inode_work( CDentry *dn, CInode *in );
  // 拆除主链接或远程关联，外层决定是否保留空项。
  void unlink_inode_work( CDentry *dn );
  // 删除未投影的空占位，结束时要求不存在剩余空项。
  void remove_null_dentries();

  // 在线权威新片先建立单片冻结和完整状态再登记。
  void prepare_new_fragment(bool replay);
  // 暂存来源分片的按键等待者，在线权威来源另取保护引用。
  void prepare_old_fragment(std::map<string_snap_t, std::vector<MDSContext*> >& dentry_waiters, bool replay);
  // 搬移目录项并重算目标统计，来源仍需统一收尾。
  void steal_dentry(CDentry *dn);  // from another dir.  used by merge/split.
  // 交出普通等待者，清理旧分片的引用和日志挂钩。
  void finish_old_fragment(std::vector<MDSContext*>& waiters, bool replay);
  // 为继承的副本、脏位和子树边界补齐驻留引用。
  void init_fragment_pins();
  std::string get_trimmed_path() const;
  std::string get_path(bool trim_path=false) const;

  // -- authority --
  /*
   *     normal: <parent,unknown>   !subtree_root
   * delegation: <mds,unknown>       subtree_root
   *  ambiguous: <mds1,mds2>         subtree_root
   *             <parent,mds2>       subtree_root
   */
  // 默认值沿目录 inode 继承权威，第二槽有值表示权威尚未归一。
  mds_authority_t dir_auth;
};

#endif
