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

#ifndef CEPH_MDS_EMETABLOB_H
#define CEPH_MDS_EMETABLOB_H

#include <string_view>

#include "../CInode.h"
#include "../CDir.h"
#include "../CDentry.h"
#include "../LogSegment.h"
#include "../LogSegmentRef.h"


#include "include/container_ios.h"
#include "include/interval_set.h"
#include "common/strescape.h"

class MDSRank;
class MDLog;
class LogSegment;
struct MDPeerUpdate;

/*
 * a bunch of metadata in the journal
 */

/* notes:
 *
 * - make sure you adjust the inode.version for any modified inode you
 *   journal.  CDir and CDentry maintain a projected_version, but CInode
 *   doesn't, since the journaled inode usually has to be modified 
 *   manually anyway (to delay the change in the MDS's cache until after
 *   it is journaled).
 *
 */

// 多种日志事件共用这组元数据，按恢复所需的顺序保存目录、链接及关联事务。
class EMetaBlob {

public:
  /* fullbit - a regular dentry + inode
   *
   * We encode this one a bit weirdly, just because (also, it's marginally faster
   * on multiple encodes, which I think can happen):
   * Encode a bufferlist on struct creation with all data members, without a struct_v.
   * When encode is called, encode struct_v and then append the bufferlist.
   * Decode straight into the appropriate variables.
   *
   * So, if you add members, encode them in the constructor and then change
   * the struct_v in the encode function!
   */
  // 主目录项连同 inode 内容一起记录，基础 inode 也借用这个格式。
  struct fullbit {
    // 本次更新要求重放后将对应对象挂入段的脏对象集合。
    static const int STATE_DIRTY =	 (1<<0);
    // inode 的父路径回溯信息仍需写回。
    static const int STATE_DIRTYPARENT = (1<<1);
    // 更新回溯信息时还需要处理存储池变化。
    static const int STATE_DIRTYPOOL   = (1<<2);
    // 快照刷新尚未结束，重放需把 inode 放回打开文件链表。
    static const int STATE_NEED_SNAPFLUSH = (1<<3);
    // 记录目录被随机选中进行临时固定的状态。
    static const int STATE_EPHEMERAL_RANDOM = (1<<4);
    // 父分片内的目录项名称，单独记录根时留空。
    std::string  dn;         // dentry
    // 同时保留目录项的备用名称，避免重建链接时丢失。
    std::string alternate_name;
    // 目录项可见的首尾快照号，末端可为当前版本标记。
    snapid_t dnfirst, dnlast;
    // 目录项自身的投影版本，与 inode 版本分别保存。
    version_t dnv{0};
    // 持有准备入日志的 inode 只读版本，异步编码时无需再查缓存。
    CInode::inode_const_ptr inode;      // if it's not XXX should not be part of mempool; wait for std::pmr to simplify
    // 与该版本配套的扩展属性，缺失时编码为空集合。
    CInode::xattr_map_const_ptr xattrs;
    // 目录专用的分片树，恢复时用于校正已缓存分片。
    fragtree_t dirfragtree;
    // 仅符号链接需要保存目标路径。
    std::string symlink;
    // 恢复 inode 上记录的最早快照号。
    snapid_t oldest_snap;
    // 已编码的快照域节点，普通文件也可能携带此字段。
    bufferlist snapbl;
    // 位标志可叠加，零表示未请求额外的脏状态或恢复动作。
    __u8 state{0};
    // 可选历史版本表，用于重建多版本 inode 的快照范围。
    CInode::old_inode_map_const_ptr old_inodes; // XXX should not be part of mempool; wait for std::pmr to simplify

    // 复制名称并持有投影数据，随后仅补入对应文件类型需要的字段。
    fullbit(std::string_view d, std::string_view an, snapid_t df, snapid_t dl,
	    version_t v, const CInode::inode_const_ptr& i, const fragtree_t &dft,
	    const CInode::xattr_map_const_ptr& xa, std::string_view sym,
	    snapid_t os, const bufferlist &sbl, __u8 st,
	    const CInode::old_inode_map_const_ptr& oi) :
      dn(d), alternate_name(an), dnfirst(df), dnlast(dl), dnv(v), inode(i), xattrs(xa),
      oldest_snap(os), state(st), old_inodes(oi)
    {
      // 只有符号链接的目标字符串会进入相应编码分支。
      if (i->is_symlink())
	symlink = sym;
      // 仅目录需要复制分片树，普通文件无需这份布局。
      if (i->is_dir())
	dirfragtree = dft;
      // 快照域独立于文件类型，始终保留调用者提供的载荷。
      snapbl = sbl;
    }
    // 从目录项字节流当前位置构造一条完整记录。
    explicit fullbit(bufferlist::const_iterator &p) {
      // 解码消耗本条记录，游标留给后续目录项。
      decode(p);
    }
    // 允许容器先创建空元素再填充内容。
    fullbit() = default;
    // 完整记录不可复制，构建时直接在链表中就地创建。
    fullbit(const fullbit&) = delete;
    // 由各成员释放仍由本记录持有的快照引用。
    ~fullbit() {}
    // 禁止赋值复制，重放可将成员直接移入缓存。
    fullbit& operator=(const fullbit&) = delete;

    // 由此处按特性编码 inode，再按类型和版本写入附加字段。
    void encode(bufferlist& bl, uint64_t features) const;
    // 从版本头确定历史字段布局，重建只读 inode 和属性数据。
    void decode(bufferlist::const_iterator &bl);
    void dump(Formatter *f) const;
    static std::list<EMetaBlob::fullbit> generate_test_instances();

    // 将记录中的版本移入缓存，文件布局无效时报告损坏并中止。
    void update_inode(MDSRank *mds, CInode *in);
    // 判断重放是否应把 inode 标脏。
    bool is_dirty() const { return (state & STATE_DIRTY); }
    // 判断是否需要登记父路径回溯写回。
    bool is_dirty_parent() const { return (state & STATE_DIRTYPARENT); }
    // 在登记父路径写回时传递存储池变更标记。
    bool is_dirty_pool() const { return (state & STATE_DIRTYPOOL); }
    // 指示是否应恢复等待快照刷新的打开文件记录。
    bool need_snapflush() const { return (state & STATE_NEED_SNAPFLUSH); }
    // 恢复目录时据此重新设置随机临时固定状态。
    bool is_export_ephemeral_random() const { return (state & STATE_EPHEMERAL_RANDOM); }

    void print(std::ostream& out) const {
      out << " fullbit dn " << dn << " [" << dnfirst << "," << dnlast << "] dnv " << dnv
	  << " inode " << inode->ino
	  << " state=" << state;
      if (!alternate_name.empty()) {
          out << " altn " << binstrprint(alternate_name, 8);
      }
      out << std::endl;
    }
    std::string state_string() const {
      std::string state_string;
      bool marked_already = false;
      if (is_dirty()) {
	state_string.append("dirty");
	marked_already = true;
      }
      if (is_dirty_parent()) {
	state_string.append(marked_already ? "+dirty_parent" : "dirty_parent");
	if (is_dirty_pool())
	  state_string.append("+dirty_pool");
      }
      return state_string;
    }
  };
  WRITE_CLASS_ENCODER_FEATURES(fullbit)
  
  /* remotebit - a dentry + remote inode link (i.e. just an ino)
   */
  // 远程目录项只保存目标标识和类型，不携带目标 inode 的完整内容。
  struct remotebit {
    // 名称与所在分片共同定位远程链接。
    std::string dn;
    // 恢复远程链接时保留原目录项的备用名称。
    std::string alternate_name;
    // 用快照范围区分同名链接的历史版本。
    snapid_t dnfirst = 0, dnlast = 0;
    // 保存链接自身的投影版本。
    version_t dnv = 0;
    // 即使目标未在本地缓存也能按此编号重建引用。
    inodeno_t ino = 0;
    // 目标类型随链接保存，重建时无需读取目标内容。
    unsigned char d_type = '\0';
    // 控制重放后是否将该目录项标脏。
    bool dirty = false;

    // 在生成日志时一次截取名称、快照区间和目标信息。
    remotebit(std::string_view d, std::string_view an, snapid_t df, snapid_t dl, version_t v, inodeno_t i, unsigned char dt, bool dr) : 
      dn(d), alternate_name(an), dnfirst(df), dnlast(dl), dnv(v), ino(i), d_type(dt), dirty(dr) { }
    // 从游标恢复下一条远程链接。
    explicit remotebit(bufferlist::const_iterator &p) { decode(p); }
    // 供批量解码先分配元素，默认不带脏标志。
    remotebit() = default;

    // 编码目录项及远程引用，不展开目标对象。
    void encode(bufferlist& bl) const;
    // 按记录版本取回目标编号、类型和链接属性。
    void decode(bufferlist::const_iterator &bl);
    void print(std::ostream& out) const {
      out << " remotebit dn " << dn << " [" << dnfirst << "," << dnlast << "] dnv " << dnv
	  << " ino " << ino
	  << " dirty=" << dirty;
      if (!alternate_name.empty()) {
        out << " altn " << binstrprint(alternate_name, 8);
      }
      out << std::endl;
    }
    void dump(Formatter *f) const;
    static std::list<remotebit> generate_test_instances();
  };
  WRITE_CLASS_ENCODER(remotebit)

  /*
   * nullbit - a null dentry
   */
  // 空目录项显式记录某个名字不再指向对象，重放可据此断开旧链接。
  struct nullbit {
    // 定位需要置空的目录项。
    std::string dn;
    // 仅对对应快照区间还原空链接。
    snapid_t dnfirst, dnlast;
    // 保存置空后的目录项版本。
    version_t dnv;
    // 决定该空目录项是否仍需写回。
    bool dirty;

    // 从原目录项截取名字和版本，无需保存被断开的目标。
    nullbit(std::string_view d, snapid_t df, snapid_t dl, version_t v, bool dr) :
      dn(d), dnfirst(df), dnlast(dl), dnv(v), dirty(dr) { }
    // 从目录项流读回一次置空结果。
    explicit nullbit(bufferlist::const_iterator &p) { decode(p); }
    // 为解码预留无版本、无脏标志的空元素。
    nullbit(): dnfirst(0), dnlast(0), dnv(0), dirty(false) {}

    // 持久化名字、快照范围、版本与写回标记。
    void encode(bufferlist& bl) const;
    // 恢复空目录项的定位和状态信息。
    void decode(bufferlist::const_iterator &bl);
    void dump(Formatter *f) const;
    static std::list<nullbit> generate_test_instances();
    void print(std::ostream& out) const {
      out << " nullbit dn " << dn << " [" << dnfirst << "," << dnlast << "] dnv " << dnv
	  << " dirty=" << dirty << std::endl;
    }
  };
  WRITE_CLASS_ENCODER(nullbit)


  /* dirlump - contains metadata for any dir we have contents for.
   */
public:
  // 每个目录分片聚合一份目录头和三类目录项，分片内部可延迟展开。
  struct dirlump {
    // 表示重放后可将分片内容标为完整。
    static const int STATE_COMPLETE =    (1<<1);
    // 指明本事件使分片变脏，单纯补齐路径不会设置此位。
    static const int STATE_DIRTY =       (1<<2);  // dirty due to THIS journal item, that is!
    // 新建分片需要登记到所属段以跟踪首次写回。
    static const int STATE_NEW =         (1<<3);  // new directory
    // 导入时先恢复权威并清除原缓存的完整标志。
    static const int STATE_IMPORTING =	 (1<<4);  // importing directory
    // 分片树更新尚待汇总，重放要重新登记对应的分散锁。
    static const int STATE_DIRTYDFT =	 (1<<5);  // dirty dirfragtree

    //version_t  dirv;
    // 目录头保存分片版本以及本地和递归统计量。
    CDir::fnode_const_ptr fnode;
    // 多次追加同一分片时累积已声明的状态位。
    __u32 state;
    // 分别记录主链接、远程链接和空链接的条数，读取头部即可取得。
    __u32 nfull, nremote, nnull;

  private:
    // 按固定顺序串联三组目录项，未展开时可直接转存原字节流。
    mutable bufferlist dnbl;
    // 真值表示可以直接访问容器，假值表示内容仍在字节流中。
    mutable bool dn_decoded;
    // 链表允许就地构造不可复制的主链接记录。
    mutable std::list<fullbit> dfull;
    // 远程链接集中存放，依靠目标编号恢复引用。
    mutable std::vector<remotebit> dremote;
    // 单列置空操作，重放时在主链接和远程链接之后处理。
    mutable std::vector<nullbit> dnull;

  public:
    // 新建分片记录直接填充容器，只有从日志读入后才需延迟解码。
    dirlump() : state(0), nfull(0), nremote(0), nnull(0), dn_decoded(true) { }
    // 分片内含不可复制的完整记录，按键就地构造。
    dirlump(const dirlump&) = delete;
    // 禁止用另一份分片记录覆盖已有容器。
    dirlump& operator=(const dirlump&) = delete;
    
    // 判断目录内容能否在重放后标为完整。
    bool is_complete() const { return state & STATE_COMPLETE; }
    // 追加目录项时保留调用方已确认的完整状态。
    void mark_complete() { state |= STATE_COMPLETE; }
    // 分片自身变脏才需检查尚未汇总的目录统计。
    bool is_dirty() const { return state & STATE_DIRTY; }
    // 累加写回要求，后续补路径不会将其清除。
    void mark_dirty() { state |= STATE_DIRTY; }
    // 判断重放时是否需要登记新建分片。
    bool is_new() const { return state & STATE_NEW; }
    // 将首次写回依赖与普通脏标记分开保存。
    void mark_new() { state |= STATE_NEW; }
    // 判断是否按迁入分片恢复目录和目录项的权威状态。
    bool is_importing() { return state & STATE_IMPORTING; }
    // 标记来自迁移的内容，重放时重新判定完整性。
    void mark_importing() { state |= STATE_IMPORTING; }
    // 判断是否需要恢复分片树锁的待汇总状态。
    bool is_dirty_dft() { return state & STATE_DIRTYDFT; }
    // 记录分片树仍有更新，独立于目录头是否变脏。
    void mark_dirty_dft() { state |= STATE_DIRTYDFT; }

    // 调用者须先展开目录项，再只读遍历主链接。
    const std::list<fullbit>		&get_dfull() const { return dfull; }
    // 重放需要可写引用，以便将 inode 版本移入缓存。
    std::list<fullbit>			&_get_dfull() { return dfull; }
    // 返回已展开的远程链接，不在访问时触发解码。
    const std::vector<remotebit>	&get_dremote() const { return dremote; }
    // 返回已展开的置空记录供解除旧链接。
    const std::vector<nullbit>		&get_dnull() const { return dnull; }

    // 在链表末尾直接构造完整记录，条数由上层同步增加。
    template< class... Args>
    void add_dfull(Args&&... args) {
      dfull.emplace_back(std::forward<Args>(args)...);
    }
    // 追加一条远程引用，保留调用方选定的目标和类型。
    template< class... Args>
    void add_dremote(Args&&... args) {
      dremote.emplace_back(std::forward<Args>(args)...);
    }
    // 追加置空结果，只需转发名字、区间、版本和脏标志。
    template< class... Args>
    void add_dnull(Args&&... args) {
      dnull.emplace_back(std::forward<Args>(args)...);
    }

    void print(dirfrag_t dirfrag, std::ostream& out) const {
      out << "dirlump " << dirfrag << " v " << fnode->version
	  << " state " << state
	  << " num " << nfull << "/" << nremote << "/" << nnull
	  << std::endl;
      _decode_bits();
      for (const auto& p : dfull)
	p.print(out);
      for (const auto& p : dremote)
	p.print(out);
      for (const auto& p : dnull)
	p.print(out);
    }

    std::string state_string() const {
      std::string state_string;
      bool marked_already = false;
      if (is_complete()) {
	state_string.append("complete");
	marked_already = true;
      }
      if (is_dirty()) {
	state_string.append(marked_already ? "+dirty" : "dirty");
	marked_already = true;
      }
      if (is_new()) {
	state_string.append(marked_already ? "+new" : "new");
      }
      return state_string;
    }

    // if this changes, update the versioning in encode for it!
    // 将已展开的三组目录项按解码端约定的顺序追加到缓冲区。
    void _encode_bits(uint64_t features) const {
      using ceph::encode;
      // 尚未展开时已有原始载荷，直接复用以免写入空容器。
      if (!dn_decoded) return;
      // 主链接包含 inode，编码时需要集群特性集合。
      encode(dfull, dnbl, features);
      // 远程引用紧随主链接写入。
      encode(dremote, dnbl);
      // 空链接组固定放在末尾，即使该组为空也要编码。
      encode(dnull, dnbl);
    }
    // 首次需要访问目录项时才从内部缓冲区展开三组内容。
    void _decode_bits() const { 
      using ceph::decode;
      // 新建或已展开的记录无需重新读取缓冲区。
      if (dn_decoded) return;
      // 使用同一游标连续读取，后一组从前一组结束处开始。
      auto p = dnbl.cbegin();
      // 先恢复携带 inode 的主链接。
      decode(dfull, p);
      // 再恢复只含目标引用的远程链接。
      decode(dremote, p);
      // 最后恢复空目录项。
      decode(dnull, p);
      // 三组均读完才标记可用，解码异常不会走到此处。
      dn_decoded = true;
    }

    // 将目录头、状态、计数与目录项字节流封装为一个分片记录。
    void encode(bufferlist& bl, uint64_t features) const;
    // 先取目录头和各组计数，保留载荷并将展开标志置为假。
    void decode(bufferlist::const_iterator &bl);
    void dump(Formatter *f) const;
    static std::list<dirlump> generate_test_instances();
  };
  WRITE_CLASS_ENCODER_FEATURES(dirlump)

  // my lumps.  preserve the order we added them in a list.
  // 记住分片首次加入的顺序，重放不能改按键排序，否则可能先遇到子目录。
  std::vector<dirfrag_t>         lump_order;
  // 以目录分片为键复用同一记录，后续追加的目录项汇入原容器。
  std::map<dirfrag_t, dirlump> lump_map;
  // 无父目录项的基础 inode 单独保存，在任何目录分片之前恢复。
  std::list<fullbit> roots;
public:
  // 表号与事务号成对保存，重放时向相应表客户端登记待确认提交。
  std::vector<std::pair<__u8,version_t> > table_tids;  // tableclient transactions

  // 随本次变更打开的单个 inode，零表示没有关联打开操作。
  inodeno_t opened_ino;
public:
  // 非零时在链接变更后修正被移动目录的子树关系。
  inodeno_t renamed_dirino;
  // 重命名后需核对或补开的目录分片，均属于上面的目录。
  std::vector<frag_t> renamed_dir_frags;
private:
  
  // ino (pre)allocation.  may involve both inotable AND session state.
  // 分配表与会话表各自的目标版本，零表示不推进对应表。
  version_t inotablev, sessionmapv;
  // 直接从编号表分配的 inode 号。
  inodeno_t allocated_ino;            // inotable
  // 新划给会话的编号区间，同时影响全局分配表与客户端预留集合。
  interval_set<inodeno_t> preallocated_inos; // inotable + session
  // 本次从会话已有预留集合中取走的编号。
  inodeno_t used_preallocated_ino;    //            session
  // 重放预留变更时以此实体名查找所属会话。
  entity_name_t client_name;          //            session

  // inodes i've truncated
  // 登记已启动的截断，重放后仍未配对的操作需要继续恢复。
  std::vector<inodeno_t> truncate_start;        // start truncate
  // 从 inode 号映射到启动截断的段序号，完成记录可位于后续段。
  std::map<inodeno_t, LogSegment::seq_t> truncate_finish;  // finished truncate (started in segment blah)

public:
  // 重放时移除仍在缓存的已销毁 inode，并通知打开文件表。
  std::vector<inodeno_t> destroyed_inodes;
private:

  // idempotent op(s)
  // 请求标识配合客户端保留的最早事务号，供重建和裁剪去重记录。
  std::vector<std::pair<metareqid_t,uint64_t> > client_reqs;
  // 刷新有独立的完成集合和裁剪边界，不能与普通请求混用。
  std::vector<std::pair<metareqid_t,uint64_t> > client_flushes;

  // 仅在构造和提交期间借用缓存指针，日志只编码对象内容。
  std::set<CInode*> touched;

 public:
  // 按版本保存分片顺序、目录内容及与本次变更配套的恢复信息。
  void encode(bufferlist& bl, uint64_t features) const;
  // 恢复各组记录并兼容旧版字段，分片内的目录项仍可延迟展开。
  void decode(bufferlist::const_iterator& bl);
  // 收集分片所属目录、主链接及远程引用的 inode 号。
  void get_inodes(std::set<inodeno_t> &inodes) const;
  // MDLog 持有 MDS 锁和提交锁时遍历这些指针，按入队顺序更新最后记录序号。
  const auto& get_touched_inodes(void) const {
    return touched;
  }
  // 仅从块内链接推断路径，结果可能止于子树而非文件系统根。
  void get_paths(std::vector<std::string> &paths) const;
  // 按分片汇总三类目录项名称，包含已置空的名称。
  void get_dentries(std::map<dirfrag_t, std::set<std::string> > &dentries) const;
  // 返回与预留编号变动关联的客户端实体名。
  entity_name_t get_client_name() const {return client_name;}

  void dump(Formatter *f) const;
  static std::list<EMetaBlob> generate_test_instances();

  // for replay, in certain cases
  //LogSegment *_segment;

  // 缺省不附带打开、目录重命名或表版本变更。
  EMetaBlob() : opened_ino(0), renamed_dirino(0),
                inotablev(0), sessionmapv(0), allocated_ino(0)
                {}
  // 内含不可复制的目录记录，事件直接持有自己的元数据块。
  EMetaBlob(const EMetaBlob&) = delete;
  // 容器释放记录时不负责销毁借用的缓存 inode。
  ~EMetaBlob() { }
  // 禁止整体复制赋值，避免复制尚待重放的对象集合。
  EMetaBlob& operator=(const EMetaBlob&) = delete;

  void print(std::ostream& out) {
    for (const auto &p : lump_order)
      lump_map[p].print(p, out);
  }

  // 记录已完成请求，第二个参数为零时重放不裁剪历史请求。
  void add_client_req(metareqid_t r, uint64_t tid=0) {
    // 保留完整请求标识，以便重放时将创建所得编号关联到客户端事务。
    client_reqs.push_back(std::pair<metareqid_t,uint64_t>(r, tid));
  }
  // 为客户端刷新单独记录去重依据。
  void add_client_flush(metareqid_t r, uint64_t tid=0) {
    // 事务号来自请求标识，附加值仅指定旧刷新记录的裁剪边界。
    client_flushes.push_back(std::pair<metareqid_t,uint64_t>(r, tid));
  }

  // 保存已获表服务端同意、仍需跟踪提交确认的事务。
  void add_table_transaction(int table, version_t tid) {
    // 同一块可涉及多张表，事务号须与表号一起解释。
    table_tids.emplace_back(table, tid);
  }

  // 记录随元数据更新打开的文件，供重放挂入段的打开文件链表。
  void add_opened_ino(inodeno_t ino) {
    // 这里只能容纳一个编号，禁止覆盖之前登记的文件。
    ceph_assert(!opened_ino);
    // 重放会按这个编号查找已恢复的 inode。
    opened_ino = ino;
  }

  // 将一次编号分配对全局表和会话预留集合的影响一起入日志。
  void set_ino_alloc(inodeno_t alloc,
		     inodeno_t used_prealloc,
		     interval_set<inodeno_t>& prealloc,
		     entity_name_t client,
		     version_t sv, version_t iv) {
    // 保存直接分配结果，重放去重记录时优先使用这个编号。
    allocated_ino = alloc;
    // 单列从已有预留中消耗的编号，不能再向全局表分配一次。
    used_preallocated_ino = used_prealloc;
    // 复制新预留区间，后续修改调用方集合不会改变本次记录。
    preallocated_inos = prealloc;
    // 保存会话查找键，即使重放时会话已消失也能按版本推进。
    client_name = client;
    // 会话表据此独立判断是否还需增减预留集合。
    sessionmapv = sv;
    // 编号表据此避免重复执行直接分配和批量预留。
    inotablev = iv;
  }

  // 截断开始时把待恢复的文件关联到当前事件所在段。
  void add_truncate_start(inodeno_t ino) {
    // 保存编号，重放时由段引用补上启动位置。
    truncate_start.push_back(ino);
  }
  // 截断完成后需回到启动段撤销恢复任务。
  void add_truncate_finish(inodeno_t ino, uint64_t segoff) {
    // 调用者传入启动段的序号，旧段已不在时重放可跳过。
    truncate_finish[ino] = segoff;
  }
  
  // 日志重写时替换命中映射的启动段序号，返回是否命中过映射。
  bool rewrite_truncate_finish(MDSRank const *mds, std::map<uint64_t, uint64_t> const &old_to_new);

  // 记录销毁结果，供重放同步缓存与打开文件表。
  void add_destroyed_inode(inodeno_t ino) {
    // 即使缓存已无此对象，打开文件表仍需接收其编号。
    destroyed_inodes.push_back(ino);
  }
  
  // 先取得所属分片，单独添加空链接不额外标脏目录头。
  void add_null_dentry(CDentry *dn, bool dirty) {
    // 转交现有分片记录，目录项是否标脏由调用者指定。
    add_null_dentry(add_dir(dn->get_dir(), false), dn, dirty);
  }
  // 将置空后的名字和有效范围保留下来，供重放解除旧链接。
  void add_null_dentry(dirlump& lump, CDentry *dn, bool dirty) {
    // add the dir
    // 按即将提交的目录项检查快照范围，异常是否中止由配置决定。
    dn->check_corruption(false);
    // 分片头单独统计空链接条数。
    lump.nnull++;
    // 保存投影版本，避免记录仍在缓存中生效的旧版本。
    lump.add_dnull(dn->get_name(), dn->first, dn->last,
		   dn->get_projected_version(), dirty);
  }

  // 未显式指定远程目标时采用目录项的投影链接。
  void add_remote_dentry(CDentry *dn, bool dirty) {
    // 用零编号指示下层同时读取目标编号和类型。
    add_remote_dentry(add_dir(dn->get_dir(), false), dn, dirty, 0, 0);
  }
  // 允许调用者直接指定待写入的远程引用。
  void add_remote_dentry(CDentry *dn, bool dirty, inodeno_t rino, int rdt) {
    // 将给定目标与目录项归入同一父分片。
    add_remote_dentry(add_dir(dn->get_dir(), false), dn, dirty, rino, rdt);
  }
  // 生成不包含目标 inode 内容的远程目录项记录。
  void add_remote_dentry(dirlump& lump, CDentry *dn, bool dirty, 
			 inodeno_t rino=0, unsigned char rdt=0) {
    // 在保存链接前检查目录项的首尾快照号是否合理。
    dn->check_corruption(false);
    // 仅编号为零才回退到投影链接，显式目标的类型不会被覆盖。
    if (!rino) {
      // 取尚待应用的目标编号，避免重放恢复旧链接。
      rino = dn->get_projected_linkage()->get_remote_ino();
      // 类型必须与同一份投影引用匹配。
      rdt = dn->get_projected_linkage()->get_remote_d_type();
    }
    // 将这条引用计入分片头的远程链接数。
    lump.nremote++;
    // 一并保存备用名、快照范围、投影版本和目标类型。
    lump.add_dremote(dn->get_name(), dn->get_alternate_name(), dn->first, dn->last,
		     dn->get_projected_version(), rino, rdt, dirty);
  }

  // return remote pointer to to-be-journaled inode
  // 将调用者给出的独立写回要求组合成主链接记录的状态位。
  void add_primary_dentry(CDentry *dn, CInode *in, bool dirty,
			  bool dirty_parent=false, bool dirty_pool=false,
			  bool need_snapflush=false) {
    // 从空标志开始，干净的恢复上下文不会自动标脏。
    __u8 state = 0;
    // 目录项和 inode 的脏状态由这一位传递。
    if (dirty) state |= fullbit::STATE_DIRTY;
    // 单独保留父路径回溯信息的写回要求。
    if (dirty_parent) state |= fullbit::STATE_DIRTYPARENT;
    // 在父路径写回时还需知道存储池是否变化。
    if (dirty_pool) state |= fullbit::STATE_DIRTYPOOL;
    // 快照刷新未完成时，即使重启也要继续跟踪打开文件。
    if (need_snapflush) state |= fullbit::STATE_NEED_SNAPFLUSH;
    // 获取父分片并交给下层补齐投影数据。
    add_primary_dentry(add_dir(dn->get_dir(), false), dn, in, state);
  }
  // 从主链接生成可独立恢复 inode 的完整记录。
  void add_primary_dentry(dirlump& lump, CDentry *dn, CInode *in, __u8 state) {
    // 检查待提交目录项的快照区间，区别于读取已有损坏数据。
    dn->check_corruption(false);

    // 仅当调用者未指定 inode 时才沿投影链接查找。
    if (!in) 
      // 使用待提交的主链接，重命名期间它可能不同于当前链接。
      in = dn->get_projected_linkage()->get_inode();

    // 目录若已随机临时固定，重放应恢复同样的选择。
    if (in->is_ephemeral_rand()) {
      // 在已有写回标志上叠加固定状态。
      state |= fullbit::STATE_EPHEMERAL_RANDOM;
    }

    // 固定本次应写入的 inode 版本，不等待变更应用到缓存。
    const auto& pi = in->get_projected_inode();
    // 拒绝记录尚无有效版本的投影 inode。
    ceph_assert(pi->version > 0);

    // 脏 inode 若同时更新了回溯信息，即使调用者未显式要求也要跟踪。
    if ((state & fullbit::STATE_DIRTY) && pi->is_backtrace_updated())
      // 补记父路径写回依赖，避免段过期遗漏回溯更新。
      state |= fullbit::STATE_DIRTYPARENT;

    // 没有快照域节点时保留空载荷。
    bufferlist snapbl;
    // 快照域也取投影状态，使其与本次链接变更一致。
    const sr_t *sr = in->get_projected_srnode();
    // 只有存在节点时才有可编码的快照域内容。
    if (sr)
      // 立即保存节点数据，异步编码不再依赖此临时指针。
      sr->encode(snapbl);

    // 分片头的完整记录计数与下方链表同步增加。
    lump.nfull++;
    // 将投影属性、分片树、快照历史和名称一起交给完整记录持有。
    lump.add_dfull(dn->get_name(), dn->get_alternate_name(), dn->first, dn->last,
                   dn->get_projected_version(), pi, in->dirfragtree,
                   in->get_projected_xattrs(), in->symlink, in->oldest_snap, snapbl,
                   state, in->get_old_inodes());

    // make note of where this inode was last journaled

    // 标记本块已包含该 inode，提交时由 MDLog 统一写入事件序号。
    touched.insert(in);
    //cout << "journaling " << in->inode.ino << " at " << my_offset << std::endl;
  }

  // convenience: primary or remote?  figure it out.
  // 普通目录项按投影链接选取记录格式。
  void add_dentry(CDentry *dn, bool dirty) {
    // 先保证父分片已有目录头及重放顺序。
    dirlump& lump = add_dir(dn->get_dir(), false);
    // 常规路径不额外传入迁移时继承的父路径和存储池脏标志。
    add_dentry(lump, dn, dirty, false, false);
  }
  // 导入目录项时还需继承迁出方尚未完成的回溯写回。
  void add_import_dentry(CDentry *dn) {
    // 非主链接没有随项迁入的 inode，默认不继承父路径写回。
    bool dirty_parent = false;
    // 存储池变更同样只从主链接目标提取。
    bool dirty_pool = false;
    // 当前主链接才有可供读取脏状态的本地 inode。
    if (dn->get_linkage()->is_primary()) {
      // 继承尚未完成的父路径回溯更新。
      dirty_parent = dn->get_linkage()->get_inode()->is_dirty_parent();
      // 同时保留写回涉及的池变更。
      dirty_pool = dn->get_linkage()->get_inode()->is_dirty_pool();
    }
    // 复用导入分片，已有导入状态不会因这里传入假值而丢失。
    dirlump& lump = add_dir(dn->get_dir(), false);
    // 目录项沿用自身脏标志，另将目标的两种写回要求转交分派逻辑。
    add_dentry(lump, dn, dn->is_dirty(), dirty_parent, dirty_pool);
  }
  // 依据投影链接分派，各分支再按目录项所属分片取记录。
  void add_dentry(dirlump& lump, CDentry *dn, bool dirty, bool dirty_parent, bool dirty_pool) {
    // primary or remote
    // 远程链接只需要引用信息。
    if (dn->get_projected_linkage()->is_remote()) {
      // 由远程分支从投影链接提取目标。
      add_remote_dentry(dn, dirty);
    // 空链接必须显式记录，省略会使重放保留原目标。
    } else if (dn->get_projected_linkage()->is_null()) {
      // 保存置空结果及其写回要求。
      add_null_dentry(dn, dirty);
    // 排除远程和空链接后，只允许携带 inode 的主链接。
    } else {
      // 在访问目标前验证投影链接类型。
      ceph_assert(dn->get_projected_linkage()->is_primary());
      // 用空指针让主链接分支自行解析目标，并传递继承的写回要求。
      add_primary_dentry(dn, 0, dirty, dirty_parent, dirty_pool);
    }
  }

  // 没有父目录项的基础 inode 直接加入根列表。
  void add_root(bool dirty, CInode *in) {
    // 根同样参与本块去重和提交时的最后记录序号更新。
    touched.insert(in);
    //cout << "journaling " << in->inode.ino << " at " << my_offset << std::endl;

    // 取本次待保存的基础 inode 版本。
    const auto& pi = in->get_projected_inode();
    // 扩展属性也应反映尚未应用的更新。
    const auto& px = in->get_projected_xattrs();
    // 保留目录当前分片树以便重建布局。
    const auto& pdft = in->dirfragtree;

    // 没有快照域时根记录携带空缓冲区。
    bufferlist snapbl;
    // 查找与投影版本配套的快照域节点。
    const sr_t *sr = in->get_projected_srnode();
    // 存在快照域时才展开其内容。
    if (sr)
      // 将节点编码到根记录将持有的缓冲区。
      sr->encode(snapbl);

    // 遍历本块已加入的根，查找同一 inode 的早期版本。
    for (auto p = roots.begin(); p != roots.end(); ++p) {
      // 仅按 inode 号匹配，根没有父目录项名称可供区分。
      if (p->inode->ino == in->ino()) {
	// 移除旧记录，随后追加最新的投影内容。
	roots.erase(p);
	// 删除使迭代器失效，找到第一条后即结束查找。
	break;
      }
    }

    // 根不依附任何目录项，因此名称为空。
    std::string empty;
    // 目录项版本填零，保留 inode 自身的快照范围和调用者指定的脏状态。
    roots.emplace_back(empty, "", in->first, in->last, 0, pi, pdft, px, in->symlink,
		       in->oldest_snap, snapbl, (dirty ? fullbit::STATE_DIRTY : 0),
		       in->get_old_inodes());
  }
  
  // 普通分片取投影目录头，默认不声明内容完整。
  dirlump& add_dir(CDir *dir, bool dirty, bool complete=false) {
    // 用分片标识定位聚合记录，传递本次是否变脏和是否完整。
    return add_dir(dir->dirfrag(), dir->get_projected_fnode(),
		   dirty, complete);
  }
  // 新建目录需要同时跟踪首次写回、内容完整和脏状态。
  dirlump& add_new_dir(CDir *dir) {
    // 三个真值依次设置脏、完整和新建标记。
    return add_dir(dir->dirfrag(), dir->get_projected_fnode(),
		   true, true, true); // dirty AND complete AND new
  }
  // 迁入目录从缓存继承状态，不能一概视为新建。
  dirlump& add_import_dir(CDir *dir) {
    // dirty=false would be okay in some cases
    // 设置导入标志并保留原有的完整性和分片树更新要求。
    return add_dir(dir->dirfrag(), dir->get_projected_fnode(),
		   dir->is_dirty(), dir->is_complete(), false, true, dir->is_dirty_dft());
  }
  // 拆分或合并时分别指定目录头和分片树是否待写回。
  dirlump& add_fragmented_dir(CDir *dir, bool dirty, bool dirtydft) {
    // 只传递这两种脏状态，不推定分片内容完整或正在迁入。
    return add_dir(dir->dirfrag(), dir->get_projected_fnode(),
		   dirty, false, false, false, dirtydft);
  }
  // 按分片聚合多次追加，目录头取最新值，状态位只累加。
  dirlump& add_dir(dirfrag_t df, const CDir::fnode_const_ptr& pf, bool dirty,
		   bool complete=false, bool isnew=false,
		   bool importing=false, bool dirty_dft=false) {
    // 只有首次出现的分片才占用一个重放顺序位置。
    if (lump_map.count(df) == 0)
      // 在映射创建元素之前按调用次序登记分片。
      lump_order.push_back(df);

    // 取回已有记录或就地创建空记录，保留此前追加的目录项。
    dirlump& l = lump_map[df];
    // 以后一次提供的投影目录头为准。
    l.fnode = pf;
    // 明确知道内容齐全时才声明完整。
    if (complete) l.mark_complete();
    // 单纯追加路径不能撤销之前登记的脏状态。
    if (dirty) l.mark_dirty();
    // 新分片需要在重放时恢复首次写回跟踪。
    if (isnew) l.mark_new();
    // 导入标记让重放重新设置目录及目录项的权威状态。
    if (importing) l.mark_importing();
    // 分片树更新需在重放时重新登记到相应分散锁。
    if (dirty_dft) l.mark_dirty_dft();
    // 返回映射内的记录，调用方可继续向同一分片添加目录项。
    return l;
  }
  
  // 默认沿投影父链补齐到可依赖的本地权威子树边界。
  static const int TO_AUTH_SUBTREE_ROOT = 0;  // default.
  // 导出等场景需越过权威边界，直到无父目录项或遇到已有分片。
  static const int TO_ROOT = 1;
  
  // 逆向收集祖先后按父到子的顺序写入，避免重放时找不到父目录。
  void add_dir_context(CDir *dir, int mode = TO_AUTH_SUBTREE_ROOT);

  // 判空只检查下列字段，例如单有客户端刷新记录仍会返回真。
  bool empty() {
    // 目录、表事务、截断、销毁、普通请求或非零打开与表版本均可使结果为假。
    return roots.empty() && lump_order.empty() && table_tids.empty() &&
	   truncate_start.empty() && truncate_finish.empty() &&
	   destroyed_inodes.empty() && client_reqs.empty() &&
	   opened_ino == 0 && inotablev == 0 && sessionmapv == 0;
  }

  void print(std::ostream& out) const {
    out << "[metablob";
    if (!lump_order.empty()) 
      out << " " << lump_order.front() << ", " << lump_map.size() << " dirs";
    if (!table_tids.empty())
      out << " table_tids=" << table_tids;
    if (allocated_ino || preallocated_inos.size()) {
      if (allocated_ino)
	out << " alloc_ino=" << allocated_ino;
      if (preallocated_inos.size())
	out << " prealloc_ino=" << preallocated_inos;
      if (used_preallocated_ino)
	out << " used_prealloc_ino=" << used_preallocated_ino;
      out << " v" << inotablev;
    }
    out << "]";
  }

  // 将非零的编号表和会话表目标版本登记到所属段，供过期检查。
  void update_segment(LogSegmentRef const& ls);
  // 先恢复根和各分片，再处理关联事务，参与方准备时还要保留可撤销的旧对象。
  void replay(MDSRank *mds, LogSegmentRef const& ls, int type, MDPeerUpdate *su=NULL);
};
WRITE_CLASS_ENCODER_FEATURES(EMetaBlob)
WRITE_CLASS_ENCODER_FEATURES(EMetaBlob::fullbit)
WRITE_CLASS_ENCODER(EMetaBlob::remotebit)
WRITE_CLASS_ENCODER(EMetaBlob::nullbit)
WRITE_CLASS_ENCODER_FEATURES(EMetaBlob::dirlump)

#endif
