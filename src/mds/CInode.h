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

#ifndef CEPH_CINODE_H
#define CEPH_CINODE_H

#include <dirent.h> // for IFTODT()

#include <list>
#include <map>
#include <set>
#include <sstream>
#include <string_view>
#include <vector>

#include "common/config.h"
#include "common/ref.h" // for cref_t
#include "include/compat.h"
#include "include/Context.h" // for C_GatherBuilder
#include "include/counter.h"
#include "include/elist.h"
#include "common/filepath.h"
#include "include/types.h"
#include "include/compact_set.h"
#include "include/object.h" // for object_t

#include "MDSCacheObject.h"
#include "old_inode.h" // for old_inode_t
#include "flock.h"
#include "inode_backtrace.h" // for inode_backtrace_t

#include "ScrubHeader.h"
#include "SimpleLock.h"
#include "ScatterLock.h"
#include "LocalLockC.h"
#include "Capability.h"
#include "LogSegmentRef.h"

#include <boost/intrusive_ptr.hpp>

struct sr_t;
class BatchOp;
class Context;
class CDentry;
class CDir;
class CInode;
class MDCache;
class MDSContext;
class LogSegment;
struct SnapRealm;
class Session;
struct ObjectOperation;
class EMetaBlob;
class MClientCaps;
struct MutationImpl;
struct MDRequestImpl;
class MDSAuthCaps;
// 变更可跨日志回调共享，引用计数跟随变更对象本身。
typedef boost::intrusive_ptr<MutationImpl> MutationRef;
// 请求引用让等待取锁和重新分派期间仍能找到同一请求。
typedef boost::intrusive_ptr<MDRequestImpl> MDRequestRef;

// 快照写回按这张表遍历与客户端写权限有关的 inode 锁。
struct cinode_lock_info_t {
  // 用协议锁编号查找当前 inode 上的锁实例。
  int lock;
  // 掩码标出该类元数据可能由客户端改写的能力位。
  int wr_caps;
};

// 描述发往一个池的回溯更新，组装对象操作后才由调用方提交。
struct CInodeCommitOperation {
public:
  // 旧池只需写入指向当前池的 parent 属性。
  CInodeCommitOperation(int prio, int64_t po)
    : pool(po), priority(prio) {
  }
  // 当前池还要保存布局，并在提供目标串时保存符号链接内容。
  CInodeCommitOperation(int prio, int64_t po, file_layout_t l, uint64_t f, std::string_view s)
    : pool(po), priority(prio), _layout(l), _features(f), _symlink(s) {
      // 只有这一构造路径备齐了编码布局所需的参数。
      update_layout_symlink = true;
  }

  // 将非排他创建和各属性写入追加到同一操作，回溯中的池号仍指向当前池。
  void update(ObjectOperation &op, inode_backtrace_t &bt);
  // 提交时按目标池寻址，旧池操作不能直接取回溯中的池号。
  int64_t get_pool() { return pool; }

private:
  // 目标是实际接收这次对象写入的存储池。
  int64_t pool;     ///< pool id
  // 组装操作时复制到对象请求的优先级。
  int priority;
  // 旧池路径保持关闭，避免读取未设置的特性位。
  bool update_layout_symlink = false;
  // 保存准备写回时的文件布局副本。
  file_layout_t _layout;
  // 按参与服务的 MDS 支持的特性编码布局。
  uint64_t _features;
  // 视图借用目标串到组装操作为止，空串跳过该属性。
  std::string_view _symlink;
};

// 日志段过期时按池分组，完成回调仍需逐个找到原 inode。
struct CInodeCommitOperations {
  // 每项描述一次目标池写入，分池提交时旧池另建记录。
  std::vector<CInodeCommitOperation> ops_vec;
  // 旧池沿用当前池构造的祖先链和当前池号。
  inode_backtrace_t bt;
  // 记录提交时的回溯版本，防止旧回调清掉后续改名产生的更新。
  version_t version;
  // 裸指针供完成路径回访，准备操作时另取权威引用。
  CInode *in;
  // -1 for the write to the inode's own backtrace pool, else the old pool
  // that this write goes to
  // 完成时据此选择当前池或旧池的错误检查和解引用路径。
  int64_t old_pool = -1;
};

/**
 * Base class for CInode, containing the backing store data and
 * serialization methods.  This exists so that we can read and
 * handle CInodes from the backing store without hitting all
 * the business logic in CInode proper.
 */
// 将可持久化内容与缓存锁、父目录项及客户端能力分开。
class InodeStoreBase {
public:
  // inode 内部容器的分配计入 MDS 缓存对象内存池。
  using mempool_inode = inode_t<mempool::mds_co::pool_allocator>;
  // 构造投影时通过可写引用填充新版本。
  using inode_ptr = std::shared_ptr<mempool_inode>;
  // 发布后可与日志事件共享同一份只读数据。
  using inode_const_ptr = std::shared_ptr<const mempool_inode>;

  // 既能创建空记录，也能从最新投影复制出可写记录。
  template <typename ...Args>
  static inode_ptr allocate_inode(Args && ...args) {
    static mempool::mds_co::pool_allocator<mempool_inode> allocator;
    // 转发构造参数并用缓存分配器分配共享对象。
    return std::allocate_shared<mempool_inode>(allocator, std::forward<Args>(args)...);
  }
  
  // 扩展属性表按名称索引，值所用的缓冲区另行管理。
  using mempool_xattr_map = xattr_map<mempool::mds_co::pool_allocator>; // FIXME bufferptr not in mempool
  // 修改扩展属性时给变更方一份可写表。
  using xattr_map_ptr = std::shared_ptr<mempool_xattr_map>;
  // 无属性变更的相邻投影可以共用只读表。
  using xattr_map_const_ptr = std::shared_ptr<const mempool_xattr_map>;

  // 用同一内存池构造空表或接收解码后的临时表。
  template <typename ...Args>
  static xattr_map_ptr allocate_xattr_map(Args && ...args) {
    static mempool::mds_co::pool_allocator<mempool_xattr_map> allocator;
    // 转发移动参数时可直接接管临时表的内容。
    return std::allocate_shared<mempool_xattr_map>(allocator, std::forward<Args>(args)...);
  }

  // 历史记录保留快照区间起点及当时的元数据。
  using mempool_old_inode = old_inode_t<mempool::mds_co::pool_allocator>;
  // 以区间终点排序，查找时先找不小于目标快照的首个键。
  using mempool_old_inode_map = mempool::mds_co::map<snapid_t, mempool_old_inode>;
  // 拆分或清理区间时在可写表上修改。
  using old_inode_map_ptr = std::shared_ptr<mempool_old_inode_map>;
  // 日志持有只读版本时仍可发布替换后的历史表。
  using old_inode_map_const_ptr = std::shared_ptr<const mempool_old_inode_map>;

  // 为历史版本表分配共享存储，供写时复制和解码使用。
  template <typename ...Args>
  static old_inode_map_ptr allocate_old_inode_map(Args && ...args) {
    static mempool::mds_co::pool_allocator<mempool_old_inode_map> allocator;
    // 由分配器构造容器并返回其共享所有权。
    return std::allocate_shared<mempool_old_inode_map>(allocator, std::forward<Args>(args)...);
  }

  // 替换当前 inode 引用，已取走的共享副本仍指向原版本。
  void reset_inode(inode_const_ptr&& ptr) {
    inode = std::move(ptr);
  }

  // 发布新属性表，空指针也可用来清空旧属性。
  void reset_xattrs(xattr_map_const_ptr&& ptr) {
    xattrs = std::move(ptr);
  }

  // 整体替换快照历史，避免改写日志仍在引用的区间。
  void reset_old_inodes(old_inode_map_const_ptr&& ptr) {
    old_inodes = std::move(ptr);
  }

  // 无属性时也要写入零个条目，保持后续字段的位置。
  void encode_xattrs(bufferlist &bl) const;
  // 独立解码属性值，空表还原为空指针。
  void decode_xattrs(bufferlist::const_iterator &p);
  // 将特性位传给每条历史记录，空历史编码为零项。
  void encode_old_inodes(bufferlist &bl, uint64_t features) const;
  // 先读入临时表，再整体替换原有快照区间。
  void decode_old_inodes(bufferlist::const_iterator &p);

  /* Helpers */
  // 以 inode 号和分片号组成对象名，后缀区分独立 inode 等对象。
  static object_t get_object_name(inodeno_t ino, frag_t fg, std::string_view suffix);

  /* Full serialization for use in ".inode" root inode objects */
  // 为独立对象添加格式版本封装，未提供快照域时保留空字段。
  void encode(ceph::buffer::list &bl, uint64_t features, const ceph::buffer::list *snap_blob=NULL) const;
  // 从外层取结构版本，将域数据交给具备缓存上下文的调用者。
  void decode(ceph::buffer::list::const_iterator &bl, ceph::buffer::list& snap_blob);

  /* Serialization without ENCODE_START/FINISH blocks for use embedded in dentry */
  // 目录项已有外层封装，按固定顺序直接追加 inode 及其附属数据。
  void encode_bare(ceph::buffer::list &bl, uint64_t features, const ceph::buffer::list *snap_blob=NULL) const;
  // 按结构版本兼容旧布局，并以缓冲区剩余内容判断可选尾部字段是否存在。
  void decode_bare(ceph::buffer::list::const_iterator &bl, ceph::buffer::list &snap_blob, __u8 struct_v=5);

  /* For test/debug output */
  void dump(ceph::Formatter *f) const;

  void decode_json(JSONObj *obj);
  static void xattrs_cb(InodeStoreBase::mempool_xattr_map& c, JSONObj *obj);
  static void old_indoes_cb(InodeStoreBase::mempool_old_inode_map& c, JSONObj *obj);
  
  /* For use by offline tools */
  // 根据目录布局计算名称哈希，未指定算法时使用 Linux 哈希。
  __u32 hash_dentry_name(std::string_view dn);
  // 未拆分时直接返回根分片，否则用名称哈希选择树叶。
  frag_t pick_dirfrag(std::string_view dn);

  // 仅符号链接在 inode 主体之后编码目标路径。
  mempool::mds_co::string	symlink;      // symlink dest, if symlink
  // 记录名称空间的分片方式，叶子不要求全部在本机打开。
  fragtree_t			dirfragtree;  // dir frag tree, if any.  always consistent with our dirfrag map.
  // 与当前及历史区间起点一起确定最早快照，默认不额外提前。
  snapid_t 			oldest_snap = CEPH_NOSNAP;
  // 随持久化记录保存损坏标志，初始无标记。
  damage_flags_t 		damage_flags = 0;

protected:
  // 新对象共用只读占位记录，首次初始化前必须换出。
  static inode_const_ptr	empty_inode;

  // Following members are pointers to constant data, the constant data can
  // be shared by CInode and log events. To update these members in CInode,
  // read-copy-update should be used.
  // 当前已应用的版本，尚未应用的请求另存于投影队列。
  inode_const_ptr		inode = empty_inode;
  // 当前属性表允许为空，读取前需检查指针。
  xattr_map_const_ptr		xattrs;
  // 通过键和记录中的起点共同判断快照是否落在闭区间内。
  old_inode_map_const_ptr	old_inodes;   // key = last, value.first = first
};

// 为缓存分配器选择独立复制属性值的解码实现。
inline void decode_noshare(InodeStoreBase::mempool_xattr_map& xattrs,
                          ceph::buffer::list::const_iterator &p)
{
  // 避免少量长期缓存的属性值保留整块输入缓冲区。
  decode_noshare<mempool::mds_co::pool_allocator>(xattrs, p);
}

// 在没有完整目录缓存的场合保留可往返编码的快照域字节。
class InodeStore : public InodeStoreBase {
public:
  // 为直接填充存储记录提供可写入口，此处不会复制已有的非空记录。
  mempool_inode* get_inode() {
    // 共享占位记录不能直接修改。
    if (inode == empty_inode)
      // 先换成本对象自己的初始记录。
      reset_inode(allocate_inode());
    // 返回借用指针，调用方需确保不会改写其他持有者依赖的内容。
    return const_cast<mempool_inode*>(inode.get());
  }
  // 直接借用已有属性表，未分配时返回空指针。
  mempool_xattr_map* get_xattrs() { return const_cast<mempool_xattr_map*>(xattrs.get()); }

  // 写独立对象时将保留的快照域一并封装。
  void encode(ceph::buffer::list &bl, uint64_t features) const {
    InodeStoreBase::encode(bl, features, &snap_blob);
  }
  // 读取完整封装并保留尚未展开的域数据。
  void decode(ceph::buffer::list::const_iterator &bl) {
    InodeStoreBase::decode(bl, snap_blob);
  }
  // 嵌入目录项时只写内部内容，仍带上域数据。
  void encode_bare(ceph::buffer::list &bl, uint64_t features) const {
    InodeStoreBase::encode_bare(bl, features, &snap_blob);
  }
  // 从无独立版本头的内容中取回记录与域数据。
  void decode_bare(ceph::buffer::list::const_iterator &bl) {
    InodeStoreBase::decode_bare(bl, snap_blob);
  }

  static std::list<InodeStore> generate_test_instances();

  // 允许存储记录使用者取得 inode 的共享引用。
  using InodeStoreBase::inode;
  // 暴露可空属性表，便于直接传递给编码方。
  using InodeStoreBase::xattrs;
  // 允许在没有在线快照域的情况下读取历史区间。
  using InodeStoreBase::old_inodes;

  // FIXME bufferlist not part of mempool
  // 原样保留快照域编码，重写记录时无需先构造域的父子关系。
  ceph::buffer::list snap_blob;  // Encoded copy of SnapRealm, because we can't
			 // rehydrate it without full MDCache
};
WRITE_CLASS_ENCODER_FEATURES(InodeStore)

// just for ceph-dencoder
class InodeStoreBare : public InodeStore {
public:
  void encode(ceph::buffer::list &bl, uint64_t features) const {
    InodeStore::encode_bare(bl, features);
  }
  void decode(ceph::buffer::list::const_iterator &bl) {
    InodeStore::decode_bare(bl);
  }
  static std::list<InodeStoreBare> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(InodeStoreBare)

// cached inode wrapper
// 将持久化版本、请求投影、目录链接和分布式锁绑定在同一个缓存对象上。
class CInode : public MDSCacheObject, public InodeStoreBase, public Counter<CInode> {
 public:
  MEMPOOL_CLASS_HELPERS();

  // 按客户端编号保存能力实体，同一客户端在此 inode 上共用一条记录。
  using mempool_cap_map = mempool::mds_co::map<client_t, Capability>;
  /**
   * @defgroup Scrubbing and fsck
   */

  /**
   * Report the results of validation against a particular inode.
   * Each member is a pair of bools.
   * <member>.first represents if validation was performed against the member.
   * <member.second represents if the member passed validation.
   * performed_validation is set to true if the validation was actually
   * run. It might not be run if, for instance, the inode is marked as dirty.
   * passed_validation is set to true if everything that was checked
   * passed its validation.
   */
  struct validated_data {
    template<typename T>struct member_status {
      bool checked = false;
      bool passed = false;
      bool repaired = false;
      int ondisk_read_retval = 0;
      T ondisk_value;
      T memory_value;
      std::stringstream error_str;
    };

    struct raw_stats_t {
      frag_info_t dirstat;
      nest_info_t rstat;
    };

    validated_data() {}

    void dump(ceph::Formatter *f) const;

    bool all_damage_repaired() const;

    bool performed_validation = false;
    bool passed_validation = false;

    member_status<inode_backtrace_t> backtrace;
    member_status<mempool_inode> inode; // XXX should not be in mempool; wait for pmr
    member_status<raw_stats_t> raw_stats;
  };

  // friends
  // 请求、迁移和缓存管理路径需要直接维护下方受保护的关系与状态。
  friend class Server;
  friend class Locker;
  friend class Migrator;
  friend class MDCache;
  friend class StrayManager;
  friend class CDir;
  friend std::ostream& operator<<(std::ostream&, const CInode&);

  class scrub_info_t {
  public:
    scrub_info_t() {}

    version_t last_scrub_version = 0;
    utime_t last_scrub_stamp;

    bool last_scrub_dirty = false; /// are our stamps dirty with respect to disk state?
    bool scrub_in_progress = false; /// are we currently scrubbing?
    bool uninline_in_progress = false; /// are we currently uninlining?

    fragset_t queued_frags;

    ScrubHeaderRef header;
  };

  // -- pins --
  // 分片从零引用转为有人持有时固定目录 inode，最后一次归还时解除。
  static const int PIN_DIRFRAG =         -1; 
  // 首条客户端能力建立时固定 inode，最后一条移除时释放。
  static const int PIN_CAPS =             2;  // client caps
  // 导入期间保留接收方尚未完成接管的对象。
  static const int PIN_IMPORTING =       -4;  // importing
  // 为打开目录期间的引用预留独立编号。
  static const int PIN_OPENINGDIR =       7;
  // 本机缓存的远程硬链接共用一个引用，最后一个移除才释放。
  static const int PIN_REMOTEPARENT =     8;
  // 为批量记录打开文件的日志引用保留编号。
  static const int PIN_BATCHOPENJOURNAL = 9;
  // 区分分散锁相关引用和一般请求引用。
  static const int PIN_SCATTERED =        10;
  // 首次要求保留目录分片时同时固定目录自身。
  static const int PIN_STICKYDIRS =       11;
  //static const int PIN_PURGING =         -12;	
  // 等待多余权威引用排空时维持对象存活。
  static const int PIN_FREEZING =         13;
  // 冻结完成后由此引用接替冻结中的引用。
  static const int PIN_FROZEN =           14;
  // 能力导入和会话接续完成前保留目标 inode。
  static const int PIN_IMPORTINGCAPS =   -15;
  // 区分快照域历史父节点持有的引用。
  static const int PIN_PASTSNAPPARENT =  -16;
  // 恢复时等待打开快照祖先，防止域关系补齐前回收对象。
  static const int PIN_OPENINGSNAPPARENTS = 17;
  // 异步截断结束前保留用于收尾的 inode。
  static const int PIN_TRUNCATING =       18;
  // MDS 活跃期间固定本级存放待清理链接的内部目录。
  static const int PIN_STRAY =            19;  // we pin our stray inode while active
  // 所有待刷快照共用头版本上的一个普通引用。
  static const int PIN_NEEDSNAPFLUSH =    20;
  // 递归统计尚未传给父目录时保留传播起点。
  static const int PIN_DIRTYRSTAT =       21;
  // 迁移期间保留客户端能力来源，取消导出也要归还。
  static const int PIN_EXPORTINGCAPS =    22;
  // 父链回溯有待写回时单独保留，生命周期可长于 inode 脏引用。
  static const int PIN_DIRTYPARENT =      23;
  // 全部分片等待队列共用一个引用，最后一组移走时释放。
  static const int PIN_DIRWAITER =        24;

  // -- dump flags --
  static const int DUMP_INODE_STORE_BASE = (1 << 0);
  static const int DUMP_MDS_CACHE_OBJECT = (1 << 1);
  static const int DUMP_LOCKS =            (1 << 2);
  static const int DUMP_STATE =            (1 << 3);
  static const int DUMP_CAPS =             (1 << 4);
  static const int DUMP_PATH =             (1 << 5);
  static const int DUMP_DIRFRAGS =         (1 << 6);
  static const int DUMP_ALL =              (-1);
  static const int DUMP_DEFAULT = DUMP_ALL & (~DUMP_PATH) & (~DUMP_DIRFRAGS);

  // -- state --
  // 旁观副本用此位标识正在发生的导出。
  static const int STATE_EXPORTING 		= (1<<0);   // on nonauth bystander.
  // 预留目录打开中的状态，与按分片登记的等待表分开。
  static const int STATE_OPENINGDIR		= (1<<1);
  // 已开始限制新权威引用，仍在等冻结条件满足。
  static const int STATE_FREEZING		= (1<<2);
  // 本 inode 已冻结，父目录引起的冻结另行查询。
  static const int STATE_FROZEN			= (1<<3);
  // 迁移期间显式标记权威归属未定，清除时取出等待唯一权威的请求。
  static const int STATE_AMBIGUOUSAUTH		= (1<<4);
  // 导出期间标记能力正在移交，撤销时与对应引用一起清理。
  static const int STATE_EXPORTINGCAPS		= (1<<5);
  // 记录尚需执行的文件恢复工作。
  static const int STATE_NEEDSRECOVER		= (1<<6);
  // 区分已进入恢复流程的 inode 和仅标为待恢复的对象。
  static const int STATE_RECOVERING		= (1<<7);
  // 清理已启动，防止重复安排同一对象的清除工作。
  static const int STATE_PURGING		= (1<<8);
  // 对象上的 parent 回溯仍需更新，与目录项本身的脏状态分开。
  static const int STATE_DIRTYPARENT		= (1<<9);
  // 递归统计相对已向上记账的值还有差额。
  static const int STATE_DIRTYRSTAT		= (1<<10);
  // 记录内部暂存目录是否已取得常驻引用。
  static const int STATE_STRAYPINNED		= (1<<11);
  // 单独禁止新增权威引用，可延续到 inode 解冻之后。
  static const int STATE_FROZENAUTHPIN		= (1<<12);
  // 布局换池后还需把新池位置写回旧池。
  static const int STATE_DIRTYPOOL		= (1<<13);
  // 汇总目录统计时标记需要修正的计数。
  static const int STATE_REPAIRSTATS		= (1<<14);
  // 记录对象缺失情况，供暂存目录清理路径判断。
  static const int STATE_MISSINGOBJS		= (1<<15);
  // 将过期客户端能力的重新评估推迟到迁移收尾。
  static const int STATE_EVALSTALECAPS		= (1<<16);
  // 已进入导出固定策略的处理队列，避免重复入队。
  static const int STATE_QUEUEDEXPORTPIN	= (1<<17);
  // 记录打开文件表已跟踪此对象。
  static const int STATE_TRACKEDBYOFT		= (1<<18);  // tracked by open file table
  // 记录暂缓执行的目录固定请求。
  static const int STATE_DELAYEDEXPORTPIN	= (1<<19);
  // 本目录已按分布式临时固定策略选中。
  static const int STATE_DISTEPHEMERALPIN       = (1<<20);
  // 本目录已被随机选中，需让接管分片的副本也知道。
  static const int STATE_RANDEPHEMERALPIN       = (1<<21);
  // 标记头版本仍需因客户端可写而保留在打开文件表中。
  static const int STATE_CLIENTWRITEABLE	= (1<<22);

  // orphan inode needs notification of releasing reference
  // 复用引用释放通知，使孤儿只剩脏引用时能重新评估清理条件。
  static const int STATE_ORPHAN =	STATE_NOTIFYREF;

  // 这些状态随权威移交给导入方，包含尚未写回的父链和换池信息。
  static const int MASK_STATE_EXPORTED =
    (STATE_DIRTY|STATE_NEEDSRECOVER|STATE_DIRTYPARENT|STATE_DIRTYPOOL|
    STATE_DISTEPHEMERALPIN|STATE_RANDEPHEMERALPIN);
  // 导出方降为副本时仍需保留本地冻结、队列及打开文件表等状态。
  static const int MASK_STATE_EXPORT_KEPT =
    (STATE_FROZEN|STATE_AMBIGUOUSAUTH|STATE_EXPORTINGCAPS|
     STATE_QUEUEDEXPORTPIN|STATE_TRACKEDBYOFT|STATE_DELAYEDEXPORTPIN|
     STATE_DISTEPHEMERALPIN|STATE_RANDEPHEMERALPIN);

  /* These are for "permanent" state markers that are passed around between
   * MDS. Nothing protects/updates it like a typical MDS lock.
   *
   * Currently, we just use this for REPLICATED inodes. The reason we need to
   * replicate the random epin state is because the directory inode is still
   * under the authority of the parent subtree. So it's not exported normally
   * and we can't pass around the state that way. The importer of the dirfrags
   * still needs to know that the inode is random pinned though otherwise it
   * doesn't know that the dirfrags are pinned.
   */
  // 复制目录分片时目录 inode 可能仍由父子树管辖，额外同步随机固定结果。
  static const int MASK_STATE_REPLICATED = STATE_RANDEPHEMERALPIN;

  // -- waiters --
  // 批量取走所有按分片号登记的目录等待者。
  static const uint64_t WAIT_DIR         = (1<<0);
  // 等待冻结达成，等待解冻使用基类的另一个事件。
  static const uint64_t WAIT_FROZEN      = (1<<1);
  // 截断完成后让依赖新文件大小的请求重试。
  static const uint64_t WAIT_TRUNC       = (1<<2);
  // 文件锁冲突解除后重新检查锁范围。
  static const uint64_t WAIT_FLOCK       = (1<<3);
  // 等待隔离状态切换后重新判断访问条件。
  static const uint64_t WAIT_QUARANTINE  = (1<<4);
  // 低五位留给 inode 自身的等待事件。
  static const uint64_t WAIT_BITS        = 5;
  
  // 合并本类事件位，分片发现路径可单独排除目录等待者。
  static const uint64_t WAIT_ANY_MASK    = ((1ul << WAIT_BITS) - 1);

  // misc
  // 导出产生的副本以此初始序号参与副本跟踪。
  static const unsigned EXPORT_NONCE = 1; // nonce given to replicas created by export

  // ---------------------------
  // 构造时必须提供所属缓存以连接锁和目录状态。
  CInode() = delete;
  // 默认建立权威头版本，传入的首尾快照号限定此对象覆盖的区间。
  CInode(MDCache *c, bool auth=true, snapid_t f=2, snapid_t l=CEPH_NOSNAP);
  // 销毁时关闭分片、快照域和文件锁，并核对未结投影及批次已清空。
  ~CInode() override;

  // 按请求掩码汇合同一 inode 的批量查询，映射独占各批次对象。
  std::map<int, std::unique_ptr<BatchOp>> batch_ops;

  std::string_view pin_name(int p) const override;

  std::ostream& print_db_line_prefix(std::ostream& out) const override;

  const scrub_info_t *scrub_info() const {
    if (!scrub_infop)
      scrub_info_create();
    return scrub_infop.get();
  }

  const ScrubHeaderRef& get_scrub_header() {
    static const ScrubHeaderRef nullref;
    return scrub_infop ? scrub_infop->header : nullref;
  }

  bool scrub_is_in_progress() const {
    return (scrub_infop && (scrub_infop->scrub_in_progress || scrub_infop->uninline_in_progress));
  }
  /**
   * Start scrubbing on this inode. That could be very short if it's
   * a file, or take a long time if we're recursively scrubbing a directory.
   * @pre It is not currently scrubbing
   * @post it has set up internal scrubbing state
   * @param scrub_version What version are we scrubbing at (usually, parent
   * directory's get_projected_version())
   */
  void scrub_initialize(ScrubHeaderRef& header);
  void uninline_initialize();
  /**
   * Call this once the scrub has been completed, whether it's a full
   * recursive scrub on a directory or simply the data on a file (or
   * anything in between).
   * @param c An out param which is filled in with a Context* that must
   * be complete()ed.
   */
  void scrub_finished();
  void uninline_finished();
  void common_finished();

  void scrub_aborted();

  fragset_t& scrub_queued_frags() {
    ceph_assert(scrub_infop);
    return scrub_infop->queued_frags;
  }

  bool has_dirty_remote_dirfrag_scrubbed() {
    return dirty_remote_dirfrag_scrubbed;
  }
  void mark_dirty_remote_dirfrag_scrubbed() {
    dirty_remote_dirfrag_scrubbed = true;
  }
  void clear_dirty_remote_dirfrag_scrubbed() {
    dirty_remote_dirfrag_scrubbed = false;
  }

  // 判断是否需要在同一 inode 中保留跨快照可查的多个版本。
  bool is_multiversion() const {
    // 自有快照域、目录和多链接文件都可能从别的快照路径被找到。
    return snaprealm ||  // other snaprealms will link to me
      get_inode()->is_dir() ||  // links to me in other snaps
      get_inode()->nlink > 1 || // there are remote links, possibly snapped, that will need to find me
      // 即使链接数已降回一，历史表清空前仍按多版本处理。
      is_any_old_inodes(); // once multiversion, always multiversion.  until old_inodes gets cleaned out.
  }
  // 取当前区间、历史首个区间与持久化最早快照中的最小起点。
  snapid_t get_oldest_snap();

  // 判断是否还有递归统计等待向父分片传播。
  bool is_dirty_rstat() {
    return state_test(STATE_DIRTYRSTAT);
  }
  // 首次标脏时保留引用，投影父项在本机权威时才挂入父分片的待传播列表。
  void mark_dirty_rstat();
  // 解除传播登记并归还对应引用。
  void clear_dirty_rstat();

  //bool hack_accessed = false;
  //utime_t hack_load_stamp;

  /**
   * Projection methods, used to store inode changes until they have been journaled,
   * at which point they are popped.
   * Usage:
   * project_inode as needed. If you're changing xattrs or sr_t, then pass true
   * as needed then change the xattrs/snapnode member as needed. (Dirty
   * exception: project_past_snaprealm_parent allows you to project the
   * snapnode after doing project_inode (i.e. you don't need to pass
   * snap=true).
   *
   * Then, journal. Once journaling is done, pop_and_dirty_projected_inode.
   * This function will take care of the inode itself, the xattrs, and the snaprealm.
   */

  // 返回给修改方的可写视图，与队列中的只读引用指向同一批数据。
  struct projected_inode {
    // 哨兵表示本次不改快照域，显式空指针则要求合并现有域。
    static sr_t* const UNDEF_SRNODE;

    // 固定指针本身，允许调用方填充本次变更的 inode 内容。
    inode_ptr const inode;
    // 仅申请属性副本时提供可写表，空指针不能推断旧属性为空。
    xattr_map_ptr const xattrs;
    // 域节点由投影应用路径消费，调用者只在变更阶段填写。
    sr_t* const snapnode;

    // 不允许创建缺少 inode 的空投影视图。
    projected_inode() = delete;
    // 接收可写共享引用，域节点仍由队列跟踪。
    explicit projected_inode(inode_ptr&& i, xattr_map_ptr&& x, sr_t *s=nullptr) :
      inode(std::move(i)), xattrs(std::move(x)), snapnode(s) {}
  };
  // 首次从最新视图复制并登记到变更，同一变更重复调用只能复用 inode。
  projected_inode project_inode(const MutationRef& mut,
				bool xattr = false, bool snap = false);

  // 日志完成后按队首先后发布各字段，标脏并按需更新父链和固定策略。
  void pop_and_dirty_projected_inode(LogSegmentRef const& ls, const MutationRef& mut);
  // 副本应用隔离变更时只替换队首 inode，不走权威端的脏目录登记。
  void pop_and_apply_projected_inode(const MutationRef& mut);

  // 为下一次修改取最新版本，可能已领先于当前应用的版本。
  version_t get_projected_version() const {
    // 没有在途变更时直接使用已应用版本。
    if (projected_nodes.empty())
      return get_inode()->version;
    else
      // 后续变更须接在队尾版本之后，不能与前一笔重复编号。
      return projected_nodes.back().inode->version;
  }
  // 队列非空表示仍有变更未应用，与等待对象写回的脏位分开。
  bool is_projected() const {
    return !projected_nodes.empty();
  }

  // 读取包含先前排队修改的视图，调用方仍需按锁权限选择是否可见。
  const inode_const_ptr& get_projected_inode() const {
    // 未建立投影时返回当前共享引用。
    if (projected_nodes.empty())
      return get_inode();
    else
      // 有多笔变更时以最后一笔为下一笔的基线。
      return projected_nodes.back().inode;
  }
  // inode should have already been projected in caller's context
  // 仅供已取得本次投影的调用方继续修改。
  mempool_inode* _get_projected_inode() {
    // 缺少投影时不能退回去改写已发布记录。
    ceph_assert(!projected_nodes.empty());
    // 去掉只读限定不会复制对象，写入直接作用于队尾。
    return const_cast<mempool_inode*>(projected_nodes.back().inode.get());
  }
  // 快照写时复制需要取最新变更发生之前的版本。
  const inode_const_ptr& get_previous_projected_inode() const {
    // 必须先有一笔可供跳过的变更。
    ceph_assert(!projected_nodes.empty());
    auto it = projected_nodes.rbegin();
    // 从队尾向前退一笔，排除当前修改。
    ++it;
    // 若还有较早的在途更新，就保留它已经产生的内容。
    if (it != projected_nodes.rend())
      return it->inode;
    else
      // 只有一笔投影时，其前身就是已应用版本。
      return get_inode();
  }

  // 获取与最新 inode 同一阶段的属性表，未修改属性的投影沿用前表。
  const xattr_map_const_ptr& get_projected_xattrs() {
    // 无投影时当前表就是校验属性大小与存在性的基准。
    if (projected_nodes.empty())
      return xattrs;
    else
      // 队尾已保存继承或复制的表，无需向前寻找非空值。
      return projected_nodes.back().xattrs;
  }
  // 给旧快照配上修改前的属性，避免混用两个版本。
  const xattr_map_const_ptr& get_previous_projected_xattrs() {
    // 只有存在最新投影时才有对应的前一版。
    ceph_assert(!projected_nodes.empty());
    auto it = projected_nodes.rbegin();
    // 与查找前一版 inode 一样跳过队尾。
    ++it;
    // 前一投影的属性表即使为空也应原样使用。
    if (it != projected_nodes.rend())
      return it->xattrs;
    else
      // 没有更早投影时返回当前属性表。
      return xattrs;
  }

  // 复制最近的域节点，首次建域且序号为零时取全局最新序号。
  sr_t *prepare_new_srnode(snapid_t snapid);
  // 将域节点补挂到尚未指定域变更的队尾，同时增加待应用计数。
  void project_snaprealm(sr_t *new_srnode);
  // 为已经建立的 inode 投影追加快照域变更。
  sr_t *project_snaprealm(snapid_t snapid=0) {
    // 先准备独立副本，避免直接修改当前域关系。
    sr_t* new_srnode = prepare_new_srnode(snapid);
    // 登记后由投影应用路径接管该节点。
    project_snaprealm(new_srnode);
    // 交还同一节点供调用者填写域变更。
    return new_srnode;
  }
  // 从后往前跳过未改域的投影，找不到时回退到当前自有域。
  const sr_t *get_projected_srnode() const;

  // 非目录转用全局父域前先保存原父域生效起点。
  void mark_snaprealm_global(sr_t *new_srnode);
  // 恢复原起点并按全局最新序号退出全局父域模式。
  void clear_snaprealm_global(sr_t *new_srnode);
  // 检查最近有效的域投影是否以全局域为父。
  bool is_projected_snaprealm_global() const;

  // 跨域改名时保留旧父域仍覆盖的快照，并推进新父域起点。
  void record_snaprealm_past_parent(sr_t *new_snap, SnapRealm *newparent);
  // 全局父域模式下，主链接取保存的起点，其他链接取目录项起点。
  void record_snaprealm_parent_dentry(sr_t *new_snap, SnapRealm *newparent,
				      CDentry *dn, bool primary_dn);
  // 在队尾补建域投影，再记录切换父域前的快照。
  void project_snaprealm_past_parent(SnapRealm *newparent);
  // 提前应用队首域变更并恢复哨兵，防止随后弹出 inode 时重复消费。
  void early_pop_projected_snaprealm();

  // 保存截至指定快照的闭区间，按参数选择最新或前一投影并推进当前起点。
  const mempool_old_inode& cow_old_inode(snapid_t follows, bool cow_head);
  // 此处仅声明按快照边界拆分历史记录的接口。
  void split_old_inode(snapid_t snap);
  // 返回包含目标快照的历史区间终点，落在区间空隙时返回零。
  snapid_t pick_old_inode(snapid_t last) const;
  // 根据域序号与配置选择边界，仅在当前区间与该边界重叠时复制。
  void pre_cow_old_inode();
  // 同时检查当前闭区间与历史区间是否覆盖目标快照。
  bool has_snap_data(snapid_t s);
  // 清除不再覆盖任何保留快照的历史记录。
  void purge_stale_snap_data(const std::set<snapid_t>& snaps);

  // 仅统计本机已打开的分片，不能据此推断分片树的叶子总数。
  size_t get_num_dirfrags() const { return dirfrags.size(); }
  // 按精确分片号借用缓存对象，不触发加载。
  CDir* get_dirfrag(frag_t fg) {
    // 在已打开分片表中查找，不能用名称哈希替代分片号。
    auto pi = dirfrags.find(fg);
    // 命中时直接返回表中对象，不在这里重新验证树叶。
    if (pi != dirfrags.end()) {
      //assert(g_conf()->debug_mds < 2 || dirfragtree.is_leaf(fg)); // performance hack FIXME
      return pi->second;
    } 
    // 未命中也可能只是分片尚未打开。
    return NULL;
  }
  // 分别返回覆盖是否完整及命中的本级或下级分片，祖先覆盖时列表可以为空。
  std::pair<bool, std::vector<CDir*>> get_dirfrags_under(frag_t fg);
  // 精确查找失败后依次尝试缓存中的子片和祖先片。
  CDir* get_approx_dirfrag(frag_t fg);

  // 将所有已打开分片追加到调用方容器，保留原有元素。
  template<typename Container>
  void get_dirfrags(Container& ls) const {
    // all dirfrags
    // 仅向量支持这里的容量预留，额外空间按现有分片数计算。
    if constexpr (std::is_same_v<Container, std::vector<CDir*>>)
      ls.reserve(ls.size() + dirfrags.size());
    // 每个分片追加一次借用指针，所有权仍在目录缓存。
    for (const auto &p : dirfrags)
      ls.push_back(p.second);
  }

  // 为需要独立遍历列表的调用方构造向量。
  auto get_dirfrags() const {
    std::vector<CDir*> result;
    // 复制分片指针，不复制目录项内容。
    get_dirfrags(result);
    return result;
  }

  // 收集未独立成为子树根的分片。
  void get_nested_dirfrags(std::vector<CDir*>&) const;
  // 返回仍随上级子树管理的分片列表。
  std::vector<CDir*> get_nested_dirfrags() const {
    std::vector<CDir*> v;
    // 复用按子树边界筛选的追加接口。
    get_nested_dirfrags(v);
    return v;
  }
  // 只收集已成为子树根的分片。
  void get_subtree_dirfrags(std::vector<CDir*>&) const;
  // 返回需按各自权威边界处理的分片列表。
  std::vector<CDir*> get_subtree_dirfrags() const {
    std::vector<CDir*> v;
    // 将当前子树根指针写入新向量。
    get_subtree_dirfrags(v);
    return v;
  }
  // 返回已打开分片中充当子树根的数量。
  int get_num_subtree_roots() const {
    return num_subtree_roots;
  }

  // 缺片时只允许权威端或重放路径新建缓存对象，打开不代表目录项已读齐。
  CDir *get_or_open_dirfrag(MDCache *mdcache, frag_t fg);
  // 按分片号唯一登记，新片继承常驻要求并触发固定策略检查。
  CDir *add_dirfrag(CDir *dir);
  // 清理空目录项和常驻引用，确认无剩余引用后删除分片并移出表。
  void close_dirfrag(frag_t fg);
  // 逐片关闭本目录的全部缓存分片。
  void close_dirfrags();
  // 负一表示接受任一子树根，否则还要匹配指定权威 rank。
  bool has_subtree_root_dirfrag(int auth=-1);
  // 利用计数快速判断是否存在独立子树或正在导出的分片。
  bool has_subtree_or_exporting_dirfrag();

  // 发现已打开的非叶分片时按当前树叶要求缓存调整分片。
  void force_dirfrags();
  // 核对打开的分片与树叶是否一致。
  void verify_dirfrags();

  // 首次请求常驻时固定现有分片，后续新片也会继承。
  void get_stickydirs();
  // 最后一次归还才解除目录和分片的常驻引用。
  void put_stickydirs();

  // 首个待刷任务固定头版本，每个快照的首个客户端还要固定对应旧版本。
  void add_need_snapflush(CInode *snapin, snapid_t snapid, client_t client);
  // 未登记的重复通知直接忽略，集合清空时分层归还引用。
  void remove_need_snapflush(CInode *snapin, snapid_t snapid, client_t client);
  // 按新旧区间转移待刷引用，依次返回复制出的版本和原版本是否仍需刷回。
  std::pair<bool,bool> split_need_snapflush(CInode *cowin, CInode *in);

  // -- accessors --

  // 从已应用记录取身份编号，跨快照版本保持相同。
  inodeno_t ino() const { return get_inode()->ino; }
  // 用区间终点区分同一 inode 号下的不同缓存版本。
  vinodeno_t vino() const { return vinodeno_t(ino(), last); }
  // 将模式中的类型位转为目录项使用的类型值。
  int d_type() const { return IFTODT(get_inode()->mode); }
  // 按保留编号识别文件系统根目录。
  bool is_root() const { return ino() == CEPH_INO_ROOT; }
  // 识别用于暂存失去原主链接对象的内部目录。
  bool is_stray() const { return MDS_INO_IS_STRAY(ino()); }
  // 从暂存目录编号中提取所属 MDS，不能据此推断普通文件的权威。
  mds_rank_t get_stray_owner() const {
    return (mds_rank_t)MDS_INO_STRAY_OWNER(ino());
  }
  // 判断是否属于各 MDS 的内部根目录编号范围。
  bool is_mdsdir() const { return MDS_INO_IS_MDSDIR(ino()); }
  // 基础 inode 可脱离普通父目录项独立存储。
  bool is_base() const { return MDS_INO_IS_BASE(ino()); }
  // 低于系统编号边界的对象走内部对象规则。
  bool is_system() const { return ino() < MDS_INO_SYSTEM_BASE; }
  // 按固定编号识别失联对象的收容目录。
  bool is_lost_and_found() const { return ino() == CEPH_INO_LOST_AND_FOUND; }
  // 排除基础、系统和暂存目录后才按普通对象应用策略。
  bool is_normal() const { return !(is_base() || is_system() || is_stray()); }
  // 用已应用的模式判断是否为普通文件。
  bool is_file() const    { return get_inode()->is_file(); }
  // 符号链接在存储记录中额外携带目标路径。
  bool is_symlink() const { return get_inode()->is_symlink(); }
  // 目录才具备按名称划分的下级目录分片。
  bool is_dir() const     { return get_inode()->is_dir(); }
  // 还要核对独占锁的持有请求确实在执行静默操作。
  bool is_quiesced() const;
  // 读取当前 inode 已应用的隔离标记。
  bool has_quarantined() const;
  // 沿快照域检查子卷根及在途操作，根未缓存时不能据此断言访问获准。
  bool is_under_quarantine() const;
  // 检查隔离添加是否在途，使权限评估能先于标记应用收紧。
  bool is_being_quarantined() const {
    return (quarantine_op == QUARANTINE_ADD);
  }
  // 解除隔离在途时，域检查可提前识别即将解除的限制。
  bool is_quarantine_being_removed() const {
    return (quarantine_op == QUARANTINE_DEL);
  }
  // 请求已持有静默锁写锁时无需再等，否则检查能否取得写锁。
  bool will_block_for_quiesce(const MDRequestRef& mdr);

  // 末端为无快照哨兵时代表实时头版本。
  bool is_head() const { return last == CEPH_NOSNAP; }

  // 登记进行中的隔离方向，供子卷内的能力检查使用。
  void set_being_quarantined(unsigned qtine_op) {
     quarantine_op = qtine_op;
  }

  // 清除临时方向，随后由已应用标记决定隔离状态。
  void clear_being_quarantined() {
    quarantine_op = QUARANTINE_NONE;
  }

  // note: this overloads MDSCacheObject
  // 本地显式标记和继承的权威二义性都要求等待归属明确。
  bool is_ambiguous_auth() const {
    return state_test(STATE_AMBIGUOUSAUTH) ||
      MDSCacheObject::is_ambiguous_auth();
  }
  // 在归属转换窗口内阻止请求假定只有一个权威端。
  void set_ambiguous_auth() {
    state_set(STATE_AMBIGUOUSAUTH);
  }
  // 清标记并将等待唯一权威的回调移给调用者统一调度。
  void clear_ambiguous_auth(std::vector<MDSContext*>& finished);
  // 无需合并其他回调时直接交给 MDS 排队。
  void clear_ambiguous_auth();

  // 只读访问已应用版本，可能落后于在途日志中的队尾。
  const inode_const_ptr& get_inode() const {
    return inode;
  }

  // only used for updating newly allocated CInode
  // 仅用于初始化新分配对象，不提供已有版本的写时复制。
  mempool_inode* _get_inode() {
    // 初始空记录可能被其他 inode 共用。
    if (inode == empty_inode)
      // 替换占位引用后才允许填写新对象。
      reset_inode(allocate_inode());
    // 返回原对象的可写地址，不能用来绕过请求投影。
    return const_cast<mempool_inode*>(inode.get());
  }

  // 返回已应用属性表，空指针代表没有表。
  const xattr_map_const_ptr& get_xattrs() const { return xattrs; }

  // 表已分配但无区间时同样视为没有历史。
  bool is_any_old_inodes() const { return old_inodes && !old_inodes->empty(); }
  // 共享只读历史映射，按区间终点查找。
  const old_inode_map_const_ptr& get_old_inodes() const { return old_inodes; }

  // 返回当前主链接，不包含远程硬链接或待提交改名。
  CDentry* get_parent_dn() { return parent; }
  // 在只读路径上借用同一个主目录项。
  const CDentry* get_parent_dn() const { return parent; }
  // 改名期间用最后排队的父链接，没有投影才取当前链接。
  CDentry* get_projected_parent_dn() { return !projected_parent.empty() ? projected_parent.back() : parent; }
  // 只读路径也遵循最新投影，队尾为空指针时不回退。
  const CDentry* get_projected_parent_dn() const { return !projected_parent.empty() ? projected_parent.back() : parent; }
  // 祖先判断需要最早可用的父链接，避免跳到后续改名目标。
  const CDentry* get_oldest_parent_dn() const {
    // 已有主链接时优先沿现有层级上行。
    if (parent)
      return parent;
    // 新对象尚未正式链接时取首个拟链接位置，无记录则无父项。
    return !projected_parent.empty() ? projected_parent.front(): NULL;
  }
  // 由当前主目录项定位容纳它的目录分片。
  CDir *get_parent_dir();
  // 为只读对象声明查询投影父分片的重载。
  const CDir *get_projected_parent_dir() const;
  // 为修改父目录统计等操作取得投影父分片。
  CDir *get_projected_parent_dir();
  // 经主目录项所在分片回到上一级目录 inode。
  CInode *get_parent_inode();

  // 沿当前主链接检查是否经过非本机权威的祖先。
  bool is_any_ancestor_inode_a_replica();
  
  // 为同类缓存对象建立稳定次序，先比较编号再比较快照终点。
  bool is_lt(const MDSCacheObject *r) const override {
    // 调用方须保证参与比较的另一端也是 inode。
    const CInode *o = static_cast<const CInode*>(r);
    return ino() < o->ino() ||
      // 同号的历史版本按区间终点排在头版本之前。
      (ino() == o->ino() && last < o->last);
  }

  // -- misc -- 
  // 沿最早父链接向上查找，包含自身，可缓存沿途目录的判断结果。
  bool is_ancestor_of(const CInode *other, std::unordered_map<CInode const*,bool>* visited=nullptr) const;
  // 按最新拟链接关系检查祖先，改名前可据此识别将形成的环。
  bool is_projected_ancestor_of(const CInode *other) const;

  // 从指定或默认父项构造路径，可选择投影视图并限制路径分量数。
  void make_path_string(std::string& s, bool projected=false,
		        const CDentry *use_parent=NULL,
		        int path_comp_count=-1) const;
  void make_trimmed_path_string(std::string& s, bool projected=false,
				const CDentry *use_parent=NULL,
				int path_comp_count=10) const;
  // 构造结构化路径，负值表示不限制上溯的分量数。
  void make_path(filepath& s, bool projected=false,
		 int path_comp_count=-1) const;
  // 暂存目录用十六进制 inode 号命名，避免依赖已经移除的文件名。
  void name_stray_dentry(std::string& dname);
  
  // -- dirtyness --
  // 返回已应用的元数据版本，不能代替待提交的队尾版本。
  version_t get_version() const { return get_inode()->version; }

  // 通过投影父项预留版本，无父项的基础对象直接递增最新版本。
  version_t pre_dirty();
  // 首次标脏取得引用，后续变更可将脏记录移到更新的日志段。
  void _mark_dirty(LogSegmentRef const& ls);
  // 仅权威端可调用，即使本身已脏也要把版本传到主目录项。
  void mark_dirty(LogSegmentRef const& ls);
  // 从脏链表移除并释放普通脏引用，回溯脏状态另行维护。
  void mark_clean();

  // 将基础 inode 写到元数据池的独立对象，完成时带回所写版本。
  void store(MDSContext *fin);
  // 失败交给写错误处理并回传错误，成功且版本仍等于最新投影才清脏。
  void _stored(int r, version_t cv, Context *fin);
  /**
   * Flush a CInode to disk. This includes the backtrace, the parent
   * directory's link, and the Inode object itself (if a base directory).
   * @pre is_auth() on both the inode and its containing directory
   * @pre can_auth_pin()
   * @param fin The Context to call when the flush is completed.
   */
  // 汇合回溯和独立对象或父分片的写回，无待写项时立即完成回调。
  void flush(MDSContext *fin);
  // 同时读取旧格式来源和独立 inode 对象，汇齐后选择数据。
  void fetch(MDSContext *fin);
  // 优先解码独立对象，两处皆空报不存在，魔数错误或解码异常报格式无效。
  void _fetched(ceph::buffer::list& bl, ceph::buffer::list& bl2, Context *fin);  

  // 前序失败时转交写错误处理，否则每个目标池发起一次写入并登记子回调。
  void _commit_ops(int r, C_GatherBuilder &gather_bld,
                   std::vector<CInodeCommitOperation> &ops_vec,
                   inode_backtrace_t &bt);
  // 沿当前主链接记录祖先目录、名称和版本，并注明应继续查找的池。
  void build_backtrace(int64_t pool, inode_backtrace_t& bt);
  // 固定权威后准备当前池写入，换池且未要求跳过时才追加其他旧池。
  void _store_backtrace(std::vector<CInodeCommitOperation> &ops_vec,
                        inode_backtrace_t &bt, int op_prio, bool ignore_old_pools);
  // 给日志段批量提交路径保存版本和对象指针，可让调用者另行拆出旧池。
  void store_backtrace(CInodeCommitOperations &op, int op_prio,
		       bool ignore_old_pools=false);
  // 单个 inode 的直接写回路径汇合各池结果，再由完成线程回调。
  void store_backtrace(MDSContext *fin, int op_prio=-1);
  // 仅池已删除时容忍不存在错误，成功解引用并按版本清脏，其他错误上报后提前返回。
  int _stored_backtrace(int r, version_t v, Context *fin);
  // 独立旧池写入成功只归还自己的权威引用，其他写错误交给 MDS。
  int _stored_old_pool_backtrace(int r, int64_t pool);
  // 从回溯所在池异步读取编码内容，交由调用者解码。
  void fetch_backtrace(Context *fin, ceph::buffer::list *backtrace);

  // 记录待写父链并挂入日志段，换池时额外标明需更新旧池。
  void mark_dirty_parent(LogSegmentRef const& ls, bool dirty_pool=false);
  // 移除回溯脏链表项，同时清除换池状态并释放引用。
  void clear_dirty_parent();
  // 权威目录可核对回溯首个祖先，父链已脏时跳过以免误判在途更新。
  void verify_diri_backtrace(ceph::buffer::list &bl, int err);
  // 检查是否仍欠一次父链回溯写入。
  bool is_dirty_parent() { return state_test(STATE_DIRTYPARENT); }
  // 检查换池信息是否也需要向历史池传播。
  bool is_dirty_pool() { return state_test(STATE_DIRTYPOOL); }

  // 将自有快照域序列化到独立缓冲区。
  void encode_snap_blob(ceph::buffer::list &bl);
  // 重放中若域数据为空，已有的非根且非 MDS 内部根快照域可被合并。
  void decode_snap_blob(const ceph::buffer::list &bl);
  // 先取得快照域编码，再连同持久化字段写入完整封装。
  void encode_store(ceph::buffer::list& bl, uint64_t features);
  // 先恢复基础记录，再利用在线缓存恢复快照域。
  void decode_store(ceph::buffer::list::const_iterator& bl);

  // 按目标分片排队，首个等待者固定目录 inode。
  void add_dir_waiter(frag_t fg, MDSContext *c);
  // 将指定分片的回调移交调用者，最后一组移出时解除固定。
  void take_dir_waiting(frag_t fg, std::vector<MDSContext*>& ls);
  // 只检查该分片有无等待者，不能据此判断分片是否已加载。
  bool is_waiting_for_dir(frag_t fg) {
    return waiting_on_dir.count(fg);
  }
  // 若归属或冻结限制来自父目录，将等待请求转交真正负责唤醒的层级。
  void add_waiter(uint64_t tag, MDSContext *c) override;
  // 掩码含目录事件时取走全部分片等待者，再收集基类匹配的回调。
  void take_waiting(uint64_t tag, std::vector<MDSContext*>& ls) override;

  // -- encode/decode helpers --
  // 向其他 MDS 传递快照起点、当前记录、历史和域数据。
  void _encode_base(ceph::buffer::list& bl, uint64_t features);
  // 恢复对端的基础记录，锁状态由另一段数据提供。
  void _decode_base(ceph::buffer::list::const_iterator& p);
  // 权威移交时序列化完整锁状态。
  void _encode_locks_full(ceph::buffer::list& bl);
  // 接管权威时按发送顺序恢复各锁。
  void _decode_locks_full(ceph::buffer::list::const_iterator& p);
  // 依次编码各锁的副本状态，末尾另附是否需要恢复的标志。
  void _encode_locks_state_for_replica(ceph::buffer::list& bl, bool need_recover);
  // 重加入时为指定副本生成各锁的恢复状态。
  void _encode_locks_state_for_rejoin(ceph::buffer::list& bl, int rep);
  // 区分新副本的锁初始化与现有副本的更新。
  void _decode_locks_state_for_replica(ceph::buffer::list::const_iterator& p, bool is_new);
  // 重加入时分别收集待唤醒请求和需重新评估的锁。
  void _decode_locks_rejoin(ceph::buffer::list::const_iterator& p, std::vector<MDSContext*>& waiters,
			    std::list<SimpleLock*>& eval_locks, bool survivor);

  // -- import/export --
  // 编码移交状态、负载、副本及边界分片，并取得临时导出引用。
  void encode_export(ceph::buffer::list& bl);
  // 移交成功后按掩码保留本地状态，清除负载和独占身份并归还临时引用。
  void finish_export();
  // 取消导出时配对撤回本次移交的两类引用。
  void abort_export() {
    // 释放编码导出时取得的临时引用。
    put(PIN_TEMPEXPORTING);
    // 只有尚在导出能力的对象才可走此撤销路径。
    ceph_assert(state_test(STATE_EXPORTINGCAPS));
    // 结束移交状态，避免后续应答仍跳过能力发放。
    state_clear(STATE_EXPORTINGCAPS);
    // 归还能力移交单独持有的引用。
    put(PIN_EXPORTINGCAPS);
  }
  // 接管迁移记录，并将待写回状态关联到接收方日志段。
  void decode_import(ceph::buffer::list::const_iterator& p, LogSegmentRef const& ls);
  
  // for giving to clients
  // 按快照和持锁情况选取字段，返回视图有效性，非零字节预算不足时在发放能力前返回空间不足。
  int encode_inodestat(ceph::buffer::list& bl, Session *session, SnapRealm *realm,
		       snapid_t snapid=CEPH_NOSNAP, unsigned max_bytes=0,
		       int getattr_wants=0);
  // 根据客户端可见版本填充能力消息，由调用方发送。
  void encode_cap_message(const ceph::ref_t<MClientCaps> &m, Capability *cap);

  // 将协议锁编号映射到当前 inode 的具体锁。
  SimpleLock* get_lock(int type) override;

  // 提供对象标识以区分同号 inode 的不同快照版本。
  void set_object_info(MDSCacheObjectInfo &info) override;

  // 按锁类型编码本次状态转换需要传递的字段。
  void encode_lock_state(int type, ceph::buffer::list& bl) override;
  // 将收到的元数据分派给对应锁解码。
  void decode_lock_state(int type, const ceph::buffer::list& bl) override;
  // 传递模式、属主、属组和加密认证信息。
  void encode_lock_iauth(ceph::buffer::list& bl);
  // 合入权限字段，避免覆盖其他锁保护的更新。
  void decode_lock_iauth(ceph::buffer::list::const_iterator& p);
  // 发送链接数及相关版本和变更时间。
  void encode_lock_ilink(ceph::buffer::list& bl);
  // 从链接锁消息恢复链接状态。
  void decode_lock_ilink(ceph::buffer::list::const_iterator& p);
  // 交换分片树和各端掌握的目录分片信息。
  void encode_lock_idft(ceph::buffer::list& bl);
  // 按本端角色协调分片树与本地分片。
  void decode_lock_idft(ceph::buffer::list::const_iterator& p);
  // 文件发送布局和大小等字段，目录还需交换直接子项统计。
  void encode_lock_ifile(ceph::buffer::list& bl);
  // 按权威与副本角色接收文件属性或分片统计。
  void decode_lock_ifile(ceph::buffer::list::const_iterator& p);
  // 传递目录递归统计和分片已记账的值。
  void encode_lock_inest(ceph::buffer::list& bl);
  // 恢复计算递归统计差额所需的分片数据。
  void decode_lock_inest(ceph::buffer::list::const_iterator& p);
  // 一并发送扩展属性表和属性版本。
  void encode_lock_ixattr(ceph::buffer::list& bl);
  // 同步替换属性表与版本，避免新版本配旧值。
  void decode_lock_ixattr(ceph::buffer::list::const_iterator& p);
  // 传递快照锁保护的域数据。
  void encode_lock_isnap(ceph::buffer::list& bl);
  // 应用收到的快照域关系变化。
  void decode_lock_isnap(ceph::buffer::list::const_iterator& p);
  // 把两类客户端文件锁表写入锁消息。
  void encode_lock_iflock(ceph::buffer::list& bl);
  // 恢复对端文件锁表，消息中缺席的表也要清除。
  void decode_lock_iflock(ceph::buffer::list::const_iterator& p);
  // 目录发送布局、配额和固定策略，非目录只发送适用的策略字段。
  void encode_lock_ipolicy(ceph::buffer::list& bl);
  // 按对象类型与消息版本恢复策略。
  void decode_lock_ipolicy(ceph::buffer::list::const_iterator& p);

  // 分片更新记入日志后先应用变更，再释放锁并清理引用。
  void _finish_frag_update(CDir *dir, MutationRef& mut);

  // 按分散锁类型摘除对应的目录脏链表节点。
  void clear_dirty_scattered(int type) override;
  // 文件、递归统计或分片树任一锁仍脏或正在刷回就返回真。
  bool is_dirty_scattered();
  // 重加入确认后移除三把分散锁的脏标记。
  void clear_scatter_dirty();  // on rejoin ack

  // 开始分散更新前检查各分片记账版本是否落后。
  void start_scatter(ScatterLock *lock);
  // 对照 inode 和分片版本更新本地权威分片，冻结时不能直接推进。
  void finish_scatter_update(ScatterLock *lock, CDir *dir,
			     version_t inode_version, version_t dir_accounted_version);
  // 将有效分片的统计差额合入投影，仅对可更新分片推进记账基准。
  void finish_scatter_gather_update(int type, MutationRef& mut);
  // 将更新后的分片基准记入日志，跳过冻结、非权威和未初始化分片。
  void finish_scatter_gather_update_accounted(int type, EMetaBlob *metablob);

  // -- snap --
  // 建立自有快照域，按需从上级域拆出所辖对象。
  void open_snaprealm(bool no_split=false);
  // 从父域的子域集合摘除并销毁本域，当前实现未使用跳过合并的参数。
  void close_snaprealm(bool no_join=false);
  // 沿目录层级寻找支配本对象的快照域，可由祖先提供。
  SnapRealm *find_snaprealm() const;
  // 将域字节与最早快照号一起发送给对端。
  void encode_snap(ceph::buffer::list& bl);
  // 先读取域字节与快照边界，再恢复在线域关系。
  void decode_snap(ceph::buffer::list::const_iterator& p);

  // 返回当前按独占规则评估能力的客户端编号。
  client_t get_loner() const { return loner_cap; }
  // 最新需求选出的候选者可能仍在等旧能力回收。
  client_t get_wanted_loner() const { return want_loner_cap; }

  // this is the loner state our locks should aim for
  // 给锁状态机提供可实际采用的独占目标。
  client_t get_target_loner() const {
    // 仅在当前身份与期望身份一致时沿用。
    if (loner_cap == want_loner_cap)
      return loner_cap;
    else
      // 切换期间按没有独占者处理，避免同时优待新旧客户端。
      return -1;
  }

  // 只读或有副本需求时放弃独占，否则寻找唯一符合条件的未过期客户端。
  client_t calc_ideal_loner();
  // 同步更新文件、权限、链接和属性锁上的独占身份。
  void set_loner_cap(client_t l);
  // 重算期望身份，先撤旧再设新，返回实际身份是否改变。
  bool choose_ideal_loner();
  // 已有不同独占者时拒绝直接替换。
  bool try_set_loner();
  // 旧客户端仍持有超出普通许可的能力时必须等待回收。
  bool try_drop_loner();

  // choose new lock state during recovery, based on issued caps
  // 恢复时根据已发能力为单把锁选择兼容状态。
  void choose_lock_state(SimpleLock *lock, int allissued);
  // 综合重连报告的脏能力和已发能力重建各锁状态。
  void choose_lock_states(int dirty_caps);

  // 统计本地能力表中未过期的记录。
  int count_nonstale_caps();
  // 找到第二条未过期记录即可确认有多个活跃持有者。
  bool multiple_nonstale_caps();

  // 静默期间保留读、文件缓存、缓冲及固定能力，限制写能力。
  int get_caps_quiesce_mask() const;
  // 隔离范围内无相应授权时只允许保留固定能力。
  int get_caps_quarantine_mask(bool has_qtine_auth_caps) const;

  // 只看有无记录，过期能力仍可能留在表中。
  bool is_any_caps() { return !client_caps.empty(); }
  // 排除过期记录后判断是否仍有客户端持有能力。
  bool is_any_nonstale_caps() { return count_nonstale_caps(); }

  // 权威端按副本 rank 保存需求，与本机客户端需求分开。
  const mempool::mds_co::compact_map<int32_t,int32_t>& get_mds_caps_wanted() const { return mds_caps_wanted; }
  // 交换整张需求表，空与非空的转换会调整打开文件跟踪计数。
  void set_mds_caps_wanted(mempool::mds_co::compact_map<int32_t,int32_t>& m);
  // 更新一个副本的掩码，零值移除该副本条目。
  void set_mds_caps_wanted(mds_rank_t mds, int32_t wanted);

  // 借用只读能力表供遍历，生命周期由本对象管理。
  const mempool_cap_map& get_client_caps() const { return client_caps; }
  // 精确查找客户端能力，未命中时不创建记录。
  Capability *get_client_cap(client_t client) {
    auto client_caps_entry = client_caps.find(client);
    // 借用映射内对象，移除记录后指针失效。
    if (client_caps_entry != client_caps.end())
      return &client_caps_entry->second;
    // 缺失时由上层决定是否建立能力。
    return 0;
  }
  // 取最近发放的目标掩码，召回未确认时客户端仍可能持有更多位。
  int get_client_cap_pending(client_t client) const {
    auto client_caps_entry = client_caps.find(client);
    // 有记录时不把过去发放但正在回收的位并入目标。
    if (client_caps_entry != client_caps.end()) {
      return client_caps_entry->second.pending();
    } else {
      // 未建记录的客户端没有待发放的权限位。
      return 0;
    }
  }

  // 需要打开文件表跟踪的能力计数还可包含一项汇总的副本需求。
  int get_num_caps_notable() const { return num_caps_notable; }
  // 未单独标为可写时，由首次增加和最后移除维护打开文件表。
  void adjust_num_caps_notable(int d);

  // 仅头版本可添加能力，首条还要固定对象并加入指定或查得的快照域。
  Capability *add_client_cap(client_t client, Session *session,
			     SnapRealm *conrealm=nullptr, bool new_inode=false);
  // 撤销客户端记录并解除域关联，最后一条移除时归还能力引用。
  void remove_client_cap(client_t client);
  // 将已有能力与 inode 一起转到新快照域。
  void move_to_realm(SnapRealm *realm);

  // 根据客户端重连报告恢复会话关联和能力状态。
  Capability *reconnect_cap(client_t client, const cap_reconnect_t& icr, Session *session);
  // 权威移交后清除导出端保留的客户端记录。
  void clear_client_caps_after_export();
  // 按客户端编号生成供导入方恢复的能力记录。
  void export_client_caps(std::map<client_t,Capability::Export>& cl);

  // caps allowed
  // 计算倾向额外保留的能力，目录排除普通文件数据读写位。
  int get_caps_liked() const;
  // 取对象类型与各锁可能允许的上限，实际发放还要看当前锁状态。
  int get_caps_allowed_ever() const;
  // 合并各锁对指定角色的许可，再叠加隔离和静默限制。
  int get_caps_allowed_by_type(bool has_qtine_auth_caps, int type) const;
  // 汇总各锁要求谨慎发放的能力位并应用访问限制。
  int get_caps_careful(bool has_qtine_auth_caps) const;
  // 只合并该客户端实际独占的锁所对应的能力位。
  int get_xlocker_mask(client_t client) const;
  // 按会话授权和独占身份计算上限，另检查目录锁缓存或客户端布局兼容性。
  int get_caps_allowed_for_client(Session *s, Capability *cap,
				  const mempool_inode *file_i) const;

  // caps issued, wanted
  // 汇总仍可能生效的能力，可分角色输出并右移、掩取指定锁的位段。
  int get_caps_issued(int *ploner = 0, int *pother = 0, int *pxlocker = 0,
		      int shift = 0, int mask = -1);
  // 检查本地记录有无需求，此处不排除过期记录也不汇入其他 MDS。
  bool is_any_caps_wanted() const;
  // 排除过期客户端，权威端再汇入副本需求，最后按静默状态过滤并提取位段。
  int get_caps_wanted(int *ploner = 0, int *pother = 0, int shift = 0, int mask = -1) const;
  // 各角色已发位超出该锁允许范围时，锁转换仍须等待能力收回。
  bool issued_caps_need_gather(SimpleLock *lock);

  // client writeable
  // 检查打开文件跟踪所用的可写标记，不能作为访问授权依据。
  bool is_clientwriteable() const { return state & STATE_CLIENTWRITEABLE; }
  // 只标记头版本，无其他跟踪理由时先加入打开文件表。
  void mark_clientwriteable();
  // 清除可写理由，仍有需跟踪的能力时继续留在打开文件表中。
  void clear_clientwriteable();

  // -- authority --
  // 优先显式归属，再看主父目录和首个拟链接目录，均无则返回未定义。
  mds_authority_t authority() const override;

  // -- auth pins --
  // 检查权威与自身冻结后向父项核实，阻塞式取锁遇冻结会先释放锁和本地权威引用再等解冻。
  bool can_auth_pin(int *err_ret=nullptr) const override;
  // 增加本地权威引用并向父项累加嵌套计数，使迁移等待本次操作结束。
  void auth_pin(void *by) override;
  // 对称扣减自身与父级计数，正在冻结时重查是否已降至允许值。
  void auth_unpin(void *by) override;

  // -- freeze --
  // 只看本对象是否在等待冻结条件满足。
  bool is_freezing_inode() const { return state_test(STATE_FREEZING); }
  // 只看本对象已完成的冻结，不含父目录限制。
  bool is_frozen_inode() const { return state_test(STATE_FROZEN); }
  // 单独检查权威引用入口是否仍关闭。
  bool is_frozen_auth_pin() const { return state_test(STATE_FROZENAUTHPIN); }
  // 自身或主父分片冻结都可阻止操作。
  bool is_frozen() const override;
  // 只沿主父分片检查目录级冻结。
  bool is_frozen_dir() const;
  // 合并本对象与父分片正在冻结的状态。
  bool is_freezing() const override;

  /* Freeze the inode. auth_pin_allowance lets the caller account for any
   * auth_pins it is itself holding/responsible for. */
  // 实现要求保留数为正且不超过现有引用数，返回假时需等冻结完成事件。
  bool freeze_inode(int auth_pin_allowance=0);
  // 撤销等待中的冻结或解除已完成的冻结，将解冻回调交给调用方。
  void unfreeze_inode(std::vector<MDSContext*>& finished);
  // 解冻后由 MDS 排队唤醒请求，重试仍需复查归属与锁。
  void unfreeze_inode();

  // 在已冻结的 inode 上附加权威引用限制，并单独计入父目录。
  void freeze_auth_pin();
  // 撤去额外限制，仅当普通冻结也已解除时调度等待者。
  void unfreeze_auth_pin();

  // -- reference counting --
  void bad_put(int by) override;
  void bad_get(int by) override;
  // 首次持有 inode 时连带固定现有主目录项。
  void first_get() override;
  // 最后一个引用归还时解除主目录项上的固定。
  void last_put() override;
  // 孤儿只剩普通脏引用和回溯脏引用时通知缓存重新评估清理。
  void _put() override;

  // -- hierarchy stuff --
  // 主链接建立时由目录项登记反向指针。
  void set_primary_parent(CDentry *p) {
    // 正常情况下不能覆盖已有主链接，容错加载无效元数据时例外。
    ceph_assert(parent == 0 ||
	   g_conf().get_val<bool>("mds_hack_allow_loading_invalid_metadata"));
    // 新主项成为当前路径和权威继承的起点。
    parent = p;
  }
  // 拆除主链接时只撤销对应的反向关系。
  void remove_primary_parent(CDentry *dn) {
    // 防止旧目录项误清改名后已经生效的主项。
    ceph_assert(dn == parent);
    // 未重新链接前，当前父项查询将返回空。
    parent = 0;
  }
  // 登记本机可见的远程硬链接，首个链接取得共享引用。
  void add_remote_parent(CDentry *p);
  // 删除远程父项，集合清空才解除固定。
  void remove_remote_parent(CDentry *p);
  // 仅统计缓存中的远程父项，不能替代持久化链接数。
  int num_remote_parents() {
    return remote_parents.size(); 
  }

  // 每次拟变更主链接时按发起顺序追加目标。
  void push_projected_parent(CDentry *dn) {
    // 队尾立即供后续投影路径查询使用。
    projected_parent.push_back(dn);
  }
  // 按应用顺序发布一笔父链接变化。
  void pop_projected_parent() {
    // 每次发布都必须有相应的待应用记录。
    ceph_assert(projected_parent.size());
    // 先让最早排队的链接成为当前主项。
    parent = projected_parent.front();
    // 只消费这一项，保留后续改名目标。
    projected_parent.pop_front();
  }
  // 即使拟链接值为空，只要队列有记录仍属在途变更。
  bool is_parent_projected() const {
    return !projected_parent.empty();
  }

  // 从最新投影借用名称字符映射配置，未设置时返回空指针。
  charmap_md_t<mempool::mds_co::pool_allocator> const* get_charmap() const;

  // 可沿父链寻找均衡掩码，返回搜索停止的 inode，仍需检查属性是否存在。
  CInode *get_rank_mask_inode(bool inherit=true);
  /// does this directory carry a ceph.dir.bal.mask of its own?
  // 仅检查本目录当前属性表中是否有均衡掩码。
  bool has_bal_rank_mask() const;
  // 按是否允许继承查找固定目标，可能返回临时策略标识而非实际编号。
  mds_rank_t get_export_pin(bool inherit=true) const;
  // 根据解析出的目标协调本地临时固定状态。
  void check_pin_policy(mds_rank_t target);
  // 在已有目录投影上写入目标 rank 并触发策略检查。
  void set_export_pin(mds_rank_t rank);
  // 只有本地权威分片需要拆分、迁移或调整子树边界时才排队。
  void queue_export_pin(mds_rank_t target);
  // 更新模式下即使固定策略已取消也需检查是否撤销辅助子树。
  void maybe_export_pin(bool update=false);

  // 按两个开关设置分布式或随机临时固定状态。
  void set_ephemeral_pin(bool dist, bool rand);
  // 按指定类型撤销临时固定，保留其他未选中的状态。
  void clear_ephemeral_pin(bool dist, bool rand);

  // 修改目录投影中的分布式固定策略位。
  void setxattr_ephemeral_dist(bool val=false);
  // 查询当前运行时是否已按分布式策略固定。
  bool is_ephemeral_dist() const {
    return state_test(STATE_DISTEPHEMERALPIN);
  }

  // 沿父链取适用的随机固定概率并受配置上限约束。
  double get_ephemeral_rand() const;
  // 负阈值要求现场计算概率，已选中的目录直接重新检查排队。
  void maybe_ephemeral_rand(double threshold=-1.0);
  // 将随机固定概率写入目录投影，零表示关闭本级随机策略。
  void setxattr_ephemeral_rand(double prob=0.0);
  // 比较即将应用的策略时读取队首属性，否则读当前表，缺失返回空串。
  std::string get_bal_rank_mask_from_xattrs(bool projected_node=false);
  // 判断本目录是否已实际被随机选中。
  bool is_ephemeral_rand() const {
    return state_test(STATE_RANDEPHEMERALPIN);
  }

  // 检查已应用的策略设置，随机概率为正不保证本次被选中。
  bool has_ephemeral_policy() const {
    return get_inode()->export_ephemeral_random_pin > 0.0 ||
           get_inode()->get_ephemeral_distributed_pin();
  }
  // 任一运行时固定状态成立就按已临时固定处理。
  bool is_ephemerally_pinned() const {
    return state_test(STATE_DISTEPHEMERALPIN) ||
           state_test(STATE_RANDEPHEMERALPIN);
  }

  void print(std::ostream& out) const override;
  void dump(ceph::Formatter *f, int flags = DUMP_DEFAULT) const;

  /**
   * Validate that the on-disk state of an inode matches what
   * we expect from our memory state. Currently this checks that:
   * 1) The backtrace associated with the file data exists and is correct
   * 2) For directories, the actual inode metadata matches our memory state,
   * 3) For directories, the rstats match
   *
   * @param results A freshly-created validated_data struct, with values set
   * as described in the struct documentation.
   * @param mdr The request to be responeded upon the completion of the
   * validation (or NULL)
   * @param fin Context to call back on completion (or NULL)
   */
  void validate_disk_state(validated_data *results,
                           MDSContext *fin);
  static void dump_validation_results(const validated_data& results,
                                      ceph::Formatter *f);
  // 判断普通文件的最新视图是否仍使用内联数据。
  bool has_inline_data() {
    // 排除内部对象及目录、符号链接等非普通文件。
    if (is_normal() && is_file()) {
      // 使用队尾视图以反映尚未应用的内联状态变化。
      auto pin = get_projected_inode();
      // 按版本哨兵判断，不能用内联数据长度判断空文件是否内联。
      if (pin->inline_data.version != CEPH_INLINE_NONE) {
	return true;
      }
    }
    // 类型不适用或版本已切换到非内联时返回假。
    return false;
  }

  //bool hack_accessed = false;
  //utime_t hack_load_stamp;

  // 借用所属元数据缓存，访问日志、打开文件表和等待队列。
  MDCache *mdcache;

  // 本对象作为域根时持有的快照域，无自有域时可向祖先查找。
  SnapRealm        *snaprealm = nullptr;
  // 能力实际登记的域，可与本对象自有域不同。
  SnapRealm        *containing_realm = nullptr;
  // 当前缓存版本覆盖的快照闭区间，末端哨兵表示实时版本。
  snapid_t          first, last;
  // 按历史区间终点记录尚有递归统计差额的旧版本。
  mempool::mds_co::compact_set<snapid_t> dirty_old_rstats;

  // 日志提交路径写入最近触及此对象的事件序号，并非日志中的字节偏移。
  uint64_t last_journaled = 0;       // log offset for the last time i was journaled
  //loff_t last_open_journaled;  // log offset for the last journaled EOpen
  // 目录统计传播用它控制更新间隔，快照刷回队列也用它记录等待起点。
  utime_t last_dirstat_prop;

  // list item node for when we have unpropagated rstat data
  // 将未传播的递归统计挂到父分片，供汇总时定位。
  elist<CInode*>::item dirty_rstat_item;

  // 旧版本上仍需完成快照能力刷回的客户端集合。
  mempool::mds_co::set<client_t> client_snap_caps;
  // 头版本按快照号跟踪尚未刷回的客户端，集合清空决定何时归还引用。
  mempool::mds_co::compact_map<snapid_t, mempool::mds_co::set<client_t> > client_need_snapflush;

  // LogSegment lists i (may) belong to
  // 关联负责普通 inode 写回的日志段。
  elist<CInode*>::item item_dirty;
  // 挂在所属快照域的有能力 inode 列表，用于域切换和通知。
  elist<CInode*>::item item_caps;
  // 在日志段中跟踪仍需保留打开状态的文件。
  elist<CInode*>::item item_open_file;
  // 父链回溯单独进入日志段的待写列表。
  elist<CInode*>::item item_dirty_parent;
  // 跟踪目录直接子项统计对应的分散更新。
  elist<CInode*>::item item_dirty_dirfrag_dir;
  // 跟踪递归统计对应的分散更新。
  elist<CInode*>::item item_dirty_dirfrag_nest;
  // 跟踪目录分片树尚未收拢的更新。
  elist<CInode*>::item item_dirty_dirfrag_dirfragtree;
  // 供 Locker 排队跟踪待刷快照，出队时解除此链接。
  elist<CInode*>::item item_to_flush;

  // also update RecoveryQueue::RecoveryQueue() if you change this
  // 文件恢复队列复用目录统计节点，两种用途不能同时入链。
  elist<CInode*>::item& item_recover_queue = item_dirty_dirfrag_dir;
  // 优先恢复队列另借递归统计节点，移动队列时需使用对应链接。
  elist<CInode*>::item& item_recover_queue_front = item_dirty_dirfrag_nest;

  // 按缓存衰减率累计 inode 操作负载，供均衡器选取子树。
  inode_load_vec_t pop;
  // 将活跃子目录挂到父分片的近期访问列表。
  elist<CInode*>::item item_pop_lru;

  // -- locks --
  // 描述本地版本锁的类型，实例由每个 inode 单独持有。
  static const LockType versionlock_type;
  // 权限锁类型关联客户端权限能力位。
  static const LockType authlock_type;
  // 链接锁类型关联链接计数的共享和独占能力。
  static const LockType linklock_type;
  // 分片树锁类型允许各分片权威参与状态汇合。
  static const LockType dirfragtreelock_type;
  // 文件锁类型决定文件数据能力与锁状态的对应关系。
  static const LockType filelock_type;
  // 属性锁类型关联扩展属性共享与独占能力。
  static const LockType xattrlock_type;
  // 快照锁类型区分域更新与其他属性更新。
  static const LockType snaplock_type;
  // 递归统计锁类型支持跨分片汇总。
  static const LockType nestlock_type;
  // 文件锁表的同步类型与普通数据锁类型分开。
  static const LockType flocklock_type;
  // 策略锁类型用于布局、配额等策略更新。
  static const LockType policylock_type;
  // 静默锁类型只协调本机请求。
  static const LockType quiescelock_type;

  /* Please consult doc/dev/mds_internals/quiesce.rst for information about the
   * quiescelock.
   */

  // 一般修改取本地写锁，静默操作取独占锁阻止新的冲突写入。
  LocalLockC quiescelock; // FIXME not part of mempool
  // 本地版本锁协调投影，需独占版本的跨端操作可阻止并发投影。
  LocalLockC versionlock; // FIXME not part of mempool
  // 读取权限与修改模式、属主和属组通过此锁协调。
  SimpleLock authlock; // FIXME not part of mempool
  // 增删硬链接时保护链接数，防止并发读到不匹配的计数。
  SimpleLock linklock; // FIXME not part of mempool
  // 目录拆分合并时协调分片树，名称定位依赖一致的叶子边界。
  ScatterLock dirfragtreelock; // FIXME not part of mempool
  // 文件读写能力与大小更新受此锁约束，目录用它汇合直接子项统计。
  ScatterLock filelock; // FIXME not part of mempool
  // 普通扩展属性修改先取独占锁，能力尚未收齐时等待重试，取锁成功才校验投影表。
  SimpleLock xattrlock; // FIXME not part of mempool
  // 路径读取快照关系与创建、删除快照时的域变更在此协调。
  SimpleLock snaplock; // FIXME not part of mempool
  // 分片可分别积累递归统计，收拢时按已记账基准合并差额。
  ScatterLock nestlock; // FIXME not part of mempool
  // 协调客户端文件锁表的读写，具体范围冲突由下方两张表判断。
  SimpleLock flocklock; // FIXME not part of mempool
  // 保护目录布局、配额、固定策略等，避免继承时读到混合版本。
  SimpleLock policylock; // FIXME not part of mempool

  // -- caps -- (new)
  // client caps
  // 分别保存当前独占者和期望独占者，负一表示对应位置无人。
  client_t loner_cap = -1, want_loner_cap = -1;

  /**
   * Return the pool ID where we currently write backtraces for
   * this inode (in addition to inode.old_pools)
   *
   * @returns a pool ID >=0
   */
  // 目录回溯写入元数据池，其他对象使用当前布局指定的池。
  int64_t get_backtrace_pool() const;
  // 从所属快照域取得子卷根编号，无域时返回零。
  inodeno_t get_subvolume_id() const;
protected:
  // 首次使用记录锁时创建独立的范围锁表。
  ceph_lock_state_t *get_fcntl_lock_state() {
    // 已存在时保留先前持有者和等待状态。
    if (!fcntl_locks)
      // 以记录锁规则初始化，避免与整文件锁混用。
      fcntl_locks = new ceph_lock_state_t(g_ceph_context, CEPH_LOCK_FCNTL);
    return fcntl_locks;
  }
  // 释放本对象持有的记录锁表。
  void clear_fcntl_lock_state() {
    delete fcntl_locks;
    // 清空指针，后续查询可按需重建。
    fcntl_locks = NULL;
  }
  // 为整文件锁单独维护按需创建的状态。
  ceph_lock_state_t *get_flock_lock_state() {
    // 没有整文件锁表时才分配。
    if (!flock_locks)
      // 指定整文件锁规则，独立于记录锁表。
      flock_locks = new ceph_lock_state_t(g_ceph_context, CEPH_LOCK_FLOCK);
    return flock_locks;
  }
  // 丢弃旧的整文件锁状态。
  void clear_flock_lock_state() {
    delete flock_locks;
    // 恢复未分配状态以允许重复清理。
    flock_locks = NULL;
  }
  // 对象销毁时统一释放两类文件锁资源。
  void clear_file_locks() {
    // 先撤销记录锁表。
    clear_fcntl_lock_state();
    // 再释放独立的整文件锁表。
    clear_flock_lock_state();
  }
  // 依次编码两类锁，存在位决定后面是否紧跟表内容。
  void _encode_file_locks(ceph::buffer::list& bl) const {
    using ceph::encode;
    // 未分配和已分配但为空的记录锁表使用相同表示。
    bool has_fcntl_locks = fcntl_locks && !fcntl_locks->empty();
    // 即使没有记录锁也保留存在位。
    encode(has_fcntl_locks, bl);
    // 只有非空表才向消息追加记录锁数据。
    if (has_fcntl_locks)
      encode(*fcntl_locks, bl);
    // 单独判断整文件锁，前一种表为空不影响这一种。
    bool has_flock_locks = flock_locks && !flock_locks->empty();
    // 写入第二个存在位使解码方可清除过时状态。
    encode(has_flock_locks, bl);
    // 有整文件锁时才追加对应表。
    if (has_flock_locks)
      encode(*flock_locks, bl);
  }
  // 用完整消息替换本地两类锁，缺失表示清空。
  void _decode_file_locks(ceph::buffer::list::const_iterator& p) {
    using ceph::decode;
    // 第一个标志对应记录锁表。
    bool has_fcntl_locks;
    // 先消费标志再决定是否读取变长内容。
    decode(has_fcntl_locks, p);
    // 发送方带有记录锁时才获取目标表。
    if (has_fcntl_locks)
      // 解码到已有或新分配的记录锁表中。
      decode(*get_fcntl_lock_state(), p);
    else
      // 对端没有记录锁时不能沿用本地旧锁。
      clear_fcntl_lock_state();
    // 第二个标志独立描述整文件锁表。
    bool has_flock_locks;
    // 从记录锁数据结束的位置继续读取。
    decode(has_flock_locks, p);
    // 发送方带有整文件锁时才恢复表内容。
    if (has_flock_locks)
      // 使用整文件锁专用状态接收数据。
      decode(*get_flock_lock_state(), p);
    else
      // 显式清除发送方已没有的整文件锁。
      clear_flock_lock_state();
  }

  // parent dentries in cache
  // 当前主链接决定正常上溯路径，新建或脱链期间可能为空。
  CDentry         *parent = nullptr;             // primary link
  // 仅收集本机缓存的远程硬链接目录项，首尾变化控制共享引用。
  mempool::mds_co::compact_set<CDentry*>    remote_parents;     // if hard linked

  // 队首等待应用，队尾提供最新拟链接位置。
  mempool::mds_co::list<CDentry*>   projected_parent;   // for in-progress rename, (un)link, etc.

  // 未显式指定权威时由父目录继承，新对象可借首个拟链接位置判断。
  mds_authority_t inode_auth = CDIR_AUTH_DEFAULT;

  // -- distributed state --
  // file capabilities
  // 按客户端保存能力实体，已发、待确认和需求掩码各自维护。
  mempool_cap_map client_caps; // client -> caps
  // 权威端以副本编号为键记录非零需求，整张表合计一个跟踪理由。
  mempool::mds_co::compact_map<int32_t, int32_t> mds_caps_wanted;     // [auth] mds -> caps wanted
  // 副本缓存上次向权威端申请的能力位，供比较需求变化。
  int replica_caps_wanted = 0; // [replica] what i've requested from auth
  // 与客户端可写标记共同决定是否需要打开文件表跟踪。
  int num_caps_notable = 0;

  // 按需分配的记录锁表，由 inode 负责释放。
  ceph_lock_state_t *fcntl_locks = nullptr;
  // 整文件锁独立记账，两类锁可同时存在。
  ceph_lock_state_t *flock_locks = nullptr;

  // -- waiting --
  // 每个分片号对应一组待重试回调，取出后交给外层调度。
  mempool::mds_co::compact_map<frag_t, std::vector<MDSContext*>> waiting_on_dir;


  // -- freezing inode --
  // 冻结发起方保留的权威引用数，其他引用需先排空。
  int auth_pin_freeze_allowance = 0;
  // 挂入父分片的冻结等待列表，完成或取消时摘除。
  elist<CInode*>::item item_freezing_inode;
  // 引用降至允许值且父分片不再抑制冻结后切换状态并唤醒等待者。
  void maybe_finish_freeze_inode();
private:

  friend class ValidationContinuation;

  /**
   * Create a scrub_info_t struct for the scrub_infop pointer.
   */
  void scrub_info_create() const;
  /**
   * Delete the scrub_info_t struct if it's not got any useful data
   */
  void scrub_maybe_delete_info();

  // 应用并释放域节点，显式空值触发合并，提前应用由调用方重置哨兵。
  void pop_projected_snaprealm(sr_t *next_snaprealm, bool early);

  bool _validate_disk_state(class ValidationContinuation *c,
                            int rval, int stage);

  // 队列保存同次修改的只读共享视图，供后续请求接续及日志完成时发布。
  struct projected_const_node {
    // 对应变更的 inode 副本，独立于已应用版本。
    inode_const_ptr inode;
    // 未修改属性时沿用前表，避免每笔修改都复制全部属性。
    xattr_map_const_ptr xattrs;
    // 哨兵、空指针和实际节点分别表示不变、合并和应用域内容。
    sr_t *snapnode;

    // 禁止创建缺少版本信息的队列元素。
    projected_const_node() = delete;
    // 出队时移动共享引用，避免复制整份元数据。
    projected_const_node(projected_const_node&&) = default;
    // 将修改方填写的对象保留到应用阶段，属性表可以与前一项共享。
    explicit projected_const_node(const inode_const_ptr& i, const xattr_map_const_ptr& x, sr_t *s) :
      inode(i), xattrs(x), snapnode(s) {}
  };

  // 从队尾读取最新视图，日志完成时从队首依次发布。
  mempool::mds_co::list<projected_const_node> projected_nodes;   // projected values (only defined while dirty)
  // 仅计入尚未消费的域变更，为零时无需逆向遍历投影队列。
  size_t num_projected_srnodes = 0;

  // -- cache infrastructure --
  // 按分片编号索引已打开的目录对象，关闭时删除对象并移除此项。
  mempool::mds_co::compact_map<frag_t,CDir*> dirfrags; // cached dir fragments under this Inode

  //for the purpose of quickly determining whether there's a subtree root or exporting dir
  // 已打开分片中独立子树根的数量，用于快速排除无边界的目录。
  int num_subtree_roots = 0;
  // 正在导出的分片数也会影响目录能否选出独占客户端。
  int num_exporting_dirs = 0;

  // 常驻需求可嵌套，首次取得和最后释放才调整各分片引用。
  int stickydir_ref = 0;
  std::unique_ptr<scrub_info_t> scrub_infop;
  bool dirty_remote_dirfrag_scrubbed = false;
  /** @} Scrubbing and fsck */

  // 记录隔离添加或解除的在途方向，默认没有进行中的切换。
  unsigned quarantine_op = QUARANTINE_NONE;
};

std::ostream& operator<<(std::ostream& out, const CInode& in);

// 供缓存与锁管理器遍历文件、权限、链接和扩展属性四类锁。
extern cinode_lock_info_t cinode_lock_info[];
// 由实现处数组长度算出，限定遍历范围。
extern int num_cinode_locks;

#endif
