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
 * Handles the import and export of  mds authorities and actual cache data.
 * See src/doc/exports.txt for a description.
 */

#ifndef CEPH_MDS_MIGRATOR_H
#define CEPH_MDS_MIGRATOR_H

#include "include/types.h"

#include "Capability.h"
#include "Mutation.h" // for MDRequestRef
#include "LogSegmentRef.h"

#include <map>
#include <list>
#include <set>
#include <string_view>

class MDCache;
class MDSContext;
class MDSMap;
class MDSRank;
class MExportCaps;
class MExportCapsAck;
class MExportDir;
class MExportDirAck;
class MExportDirCancel;
class MExportDirDiscover;
class MExportDirDiscoverAck;
class MExportDirFinish;
class MExportDirNotify;
class MExportDirNotifyAck;
class MExportDirPrep;
class MExportDirPrepAck;
class MGatherCaps;
class CDir;
class CInode;
class CDentry;
class Session;
class EImportStart;

// 每个元数据缓存通过迁移器协调子树权威交接和副本能力回收。
class Migrator {
public:
  // export stages.  used to clean up intelligently if there's a failure.
  // 尚未开始计时或已可直接清理的导出使用零值。
  const static int EXPORT_CANCELLED	= 0;  // cancelled
  // 已发出撤销通知，保留根直到旁观者确认。
  const static int EXPORT_CANCELLING	= 1;  // waiting for cancel notifyacks
  // 内部请求正在取锁，调度器按任务数预留预算。
  const static int EXPORT_LOCKING	= 2;  // acquiring locks
  // 目标正在查找根，源端已发起冻结但仍保留权威引用。
  const static int EXPORT_DISCOVERING	= 3;  // dest is disovering export dir
  // 目标已固定根，源端等待树内其他权威引用排空。
  const static int EXPORT_FREEZING	= 4;  // we're freezing the dir tree
  // 已发送到各边界的路径，等待接收端准备成功。
  const static int EXPORT_PREPPING	= 5;  // sending dest spanning tree to export bounds
  // 等待旁观者确认双权威以及相关客户端会话刷新。
  const static int EXPORT_WARNING	= 6;  // warning bystanders of dir_auth_pending
  // 已进入发送目录内容的阶段，尚可在未获确认时逆转。
  const static int EXPORT_EXPORTING	= 7;  // sent actual export, waiting for ack
  // 已收到接管确认，源端开始记录导出决定，不能再单方撤销。
  const static int EXPORT_LOGGINGFINISH	= 8;  // logging EExportFinish
  // 等待旁观者确认目标单独负责，随后完成本端降权。
  const static int EXPORT_NOTIFYING	= 9;  // waiting for notifyacks

  // -- imports --
  // 发现可能还在等待缓存打开或异步路径查找。
  const static int IMPORT_DISCOVERING   = 1; // waiting for prep
  // 已固定根索引节点，等待源端发送边界路径。
  const static int IMPORT_DISCOVERED    = 2; // waiting for prep
  // 正在补齐副本路径和打开边界分片。
  const static int IMPORT_PREPPING      = 3; // opening dirs on bounds
  // 目标已取得统计锁并冻结导入范围，等待目录数据。
  const static int IMPORT_PREPPED       = 4; // opened bounds, waiting for import
  // 数据已解码，正在等待导入开始日志完成。
  const static int IMPORT_LOGGINGSTART  = 5; // got import, logging EImportStart
  // 已进入应答阶段，若源端失联须由恢复协议判断归属。
  const static int IMPORT_ACKING        = 6; // logged EImportStart, sent ack, waiting for finish
  // 非末次 Finish 已触发能力接管，收到末次消息或源端退出时再解冻。
  const static int IMPORT_FINISHING     = 7; // sent cap imports, waiting for finish
  // 撤销期间等待旁观者应答，名单因应答或排名退出而清空后解冻。
  const static int IMPORT_ABORTING      = 8; // notifying bystanders of an abort before unfreezing

  // -- cons --
  // 由所属排名和缓存提供消息、日志及目录对象的访问入口。
  Migrator(MDSRank *m, MDCache *c);
  // 所属缓存负责管理迁移器的生命周期。
  ~Migrator() noexcept;

  static std::string_view get_export_statename(int s) {
    switch (s) {
    case EXPORT_CANCELLING: return "cancelling";
    case EXPORT_LOCKING: return "locking";
    case EXPORT_DISCOVERING: return "discovering";
    case EXPORT_FREEZING: return "freezing";
    case EXPORT_PREPPING: return "prepping";
    case EXPORT_WARNING: return "warning";
    case EXPORT_EXPORTING: return "exporting";
    case EXPORT_LOGGINGFINISH: return "loggingfinish";
    case EXPORT_NOTIFYING: return "notifying";
    default: ceph_abort(); return std::string_view();
    }
  }

  static std::string_view get_import_statename(int s) {
    switch (s) {
    case IMPORT_DISCOVERING: return "discovering";
    case IMPORT_DISCOVERED: return "discovered";
    case IMPORT_PREPPING: return "prepping";
    case IMPORT_PREPPED: return "prepped";
    case IMPORT_LOGGINGSTART: return "loggingstart";
    case IMPORT_ACKING: return "acking";
    case IMPORT_FINISHING: return "finishing";
    case IMPORT_ABORTING: return "aborting";
    default: ceph_abort(); return std::string_view();
    }
  }

  // 缓存转发配置变化后，新调度使用更新的大小目标。
  void handle_conf_change(const std::set<std::string>& changed, const MDSMap& mds_map);

  // 接收排名层分派的目录交接、旁观者通知及能力消息。
  void dispatch(const cref_t<Message> &);

  void show_importing();
  void show_exporting();

  // 统计已登记的事务，包括仍在等待撤销确认的导出。
  int get_num_exporting() const { return export_state.size(); }
  // 只统计尚未从队列取出的候选项。
  int get_export_queue_size() const { return export_queue.size(); }
  
  // -- status --
  // 按根指针查询阶段，未登记时返回零。
  int is_exporting(CDir *dir) const;
  // 判断是否仍有在途导出，排队候选不计入。
  bool is_exporting() const { return !export_state.empty(); }
  // 按分片号查询阶段，目录对象尚未建立时也可使用。
  int is_importing(dirfrag_t df) const;
  // 判断是否还有需要完成或回退的导入记录。
  bool is_importing() const { return !import_state.empty(); }

  // 从记录导入开始到等待末次通知均返回真，进入撤销阶段后返回假。
  bool is_ambiguous_import(dirfrag_t df) const;

  // 要求分片存在导入记录，返回当前阶段。
  int get_import_state(dirfrag_t df) const;
  // 返回该导入的源排名，供恢复时核对声明来源。
  int get_import_peer(dirfrag_t df) const;
  // 要求根目录仍在导出表中，返回当前阶段。
  int get_export_state(CDir *dir) const;
  // this returns true if we are export @dir,
  // and are not waiting for @who to be
  // be warned of ambiguous auth.
  // only returns meaningful results during EXPORT_WARNING state.
  // 仅在警告阶段检查是否还需等待指定排名。
  bool export_has_warned(CDir *dir, mds_rank_t who);

  // 仅在最终通知阶段检查指定排名是否已退出等待集合。
  bool export_has_notified(CDir *dir, mds_rank_t who) const;

  // 记录远端权威引用被导出冻结阻塞的情况。
  void export_freeze_inc_num_waiters(CDir *dir);
  // 由排名周期检查可能互相等待的停滞冻结。
  void find_stale_export_freeze();

  // -- misc --
  // 根据退出排名的角色和本地进度决定撤回、继续或等待裁决。
  void handle_mds_failure_or_stop(mds_rank_t who);

  void audit();
  // 静默流程可尝试抢占尚未进入准备阶段的迁移。
  void quiesce_overdrive_export(CDir *dir);

  // -- import/export --
  // exporter
  // 内部请求首次分派或等待重入时重新检查目标、锁和拆分条件。
  void dispatch_export_dir(const MDRequestRef& mdr, int count);
  // 从本地权威分片直接发起迁移，前置条件不满足时返回。
  void export_dir(CDir *dir, mds_rank_t dest);
  // 尝试把没有当前条目的独立分片交还给节点权威。
  void export_empty_import(CDir *dir);

  // 将均衡候选加入按估算大小限流的队列。
  void export_dir_nicely(CDir *dir, mds_rank_t dest);
  // 在预算允许时重新查找并启动队首分片。
  void maybe_do_queued_export();
  // 放弃排队候选，已启动的事务仍按自身阶段推进。
  void clear_export_queue() {
    export_queue.clear();
    // 使旧的拆分任务无法在清队列之后重新插入原根。
    export_queue_gen++;
  }
  
  // 按字节目标选择完整子树，允许空结果时可暂缓忙分片的迁出。
  void maybe_split_export(CDir* dir, uint64_t max_size, bool null_okay,
			  std::vector<std::pair<CDir*, size_t> >& results);

  // 冻结后非阻塞重取分片、快照和统计锁，失败时由调用方清理。
  bool export_try_grab_locks(CDir *dir, MutationRef& mut);
  // 收集边界以内主链接节点的客户端集合。
  void get_export_client_set(CDir *dir, std::set<client_t> &client_set);
  // 仅合并一个节点上的客户端，供单节点交接使用。
  void get_export_client_set(CInode *in, std::set<client_t> &client_set);

  // 编码指定快照版本的节点及其权威能力，同时汇集会话信息。
  void encode_export_inode(CInode *in, bufferlist& bl, 
			   std::map<client_t,entity_inst_t>& exported_client_map,
			   std::map<client_t,client_metadata_t>& exported_client_metadata_map);
  // 权威交接附带排名需求，副本交回只传客户端能力。
  void encode_export_inode_caps(CInode *in, bool auth_cap, bufferlist& bl,
				std::map<client_t,entity_inst_t>& exported_client_map,
				std::map<client_t,client_metadata_t>& exported_client_metadata_map);
  // 把节点降为副本，将等待者交给调用方统一调度。
  void finish_export_inode(CInode *in, mds_rank_t target,
			   std::map<client_t,Capability::Import>& peer_imported,
			   std::vector<MDSContext*>& finished);
  // 按目标给出的能力标识通知客户端并清理源端能力。
  void finish_export_inode_caps(CInode *in, mds_rank_t target,
			        std::map<client_t,Capability::Import>& peer_imported);


  // 递归编码边界以内的分片，按目录项累计传输数量。
  void encode_export_dir(bufferlist& exportbl,
			CDir *dir,
			std::map<client_t,entity_inst_t>& exported_client_map,
			std::map<client_t,client_metadata_t>& exported_client_metadata_map,
                        uint64_t &num_exported);
  // 递归完成降权，返回等待者和可尝试回收的目录项数。
  void finish_export_dir(CDir *dir, mds_rank_t target,
			 std::map<inodeno_t,std::map<client_t,Capability::Import> >& peer_imported,
			 std::vector<MDSContext*>& finished, int *num_dentries);

  // 此处仅声明代理引用清理接口，当前实现中的边界引用由各收尾分支释放。
  void clear_export_proxy_pins(CDir *dir);

  // 在权威唯一时将副本持有的能力交回权威端。
  void export_caps(CInode *in);

  // 从主链接恢复节点版本，记录待接管能力和已更新的分散锁。
  void decode_import_inode(CDentry *dn, bufferlist::const_iterator& blp,
			   mds_rank_t oldauth, LogSegmentRef const& ls,
			   std::map<CInode*, std::map<client_t,Capability::Export> >& cap_imports,
			   std::list<ScatterLock*>& updated_scatterlocks);
  // 解码能力后保留节点引用，供会话就绪后继续交接。
  void decode_import_inode_caps(CInode *in, bool auth_cap, bufferlist::const_iterator &blp,
				std::map<CInode*, std::map<client_t,Capability::Export> >& cap_imports);
  // 来源排名为负时只预建能力并返回标识，延后通知客户端。
  void finish_import_inode_caps(CInode *in, mds_rank_t from, bool auth_cap,
				const std::map<client_t,std::pair<Session*,uint64_t> >& smap,
				const std::map<client_t,Capability::Export> &export_map,
				std::map<client_t,Capability::Import> &import_map);
  // 消费一个分片段，将导入状态关联到日志段和根的冻结范围。
  void decode_import_dir(bufferlist::const_iterator& blp,
			mds_rank_t oldauth,
			CDir *import_root,
			EImportStart *le, 
			LogSegmentRef const& ls,
			std::map<CInode*, std::map<client_t,Capability::Export> >& cap_imports,
			std::list<ScatterLock*>& updated_scatterlocks, int &num_imported);

  // 已接收数据但交接未成立时恢复旧权威并撤销本端导入。
  void import_reverse(CDir *dir);

  // notify 控制是否代源端通知旁观者，恢复路径省略 last 时直接完成收尾并解冻。
  void import_finish(CDir *dir, bool notify, bool last=true);

  void dump_export_states(Formatter *f);

protected:
  // 同一原根拆出的子任务共享完成计数和重排条件。
  struct export_base_t {
    // 创建时记住拆分前的队列代次，防止跨计划重排。
    export_base_t(dirfrag_t df, mds_rank_t d, unsigned c, uint64_t g) :
      dirfrag(df), dest(d), pending_children(c), export_queue_gen(g) {}
    // 按原始分片号重新查找目录，不跨子任务保留原根指针。
    dirfrag_t dirfrag;
    // 再次调度时仍沿用首次选定的目标排名。
    mds_rank_t dest;
    // 尚未报告完成的子任务数，递归拆分时继续累加。
    unsigned pending_children;
    // 与当前队列代次一致才允许重排。
    uint64_t export_queue_gen;
    // 已有子树迁出或暂时无候选时允许重新检查原根。
    bool restart = false;
  };

  // export fun
  // 每个在途导出独立保存阶段、资源和两轮确认集合。
  struct export_state_t;

  // import fun
  // 从发现开始按分片跟踪源端、边界、会话和能力。
  struct import_state_t;

  // 撤销完成时通过该迭代器移除对应导出记录。
  typedef std::map<CDir*, export_state_t>::iterator export_state_iterator;

  friend class C_MDC_ExportFreeze;
  friend class C_MDS_ExportFinishLogged;
  friend class C_M_ExportGo;
  friend class C_M_ExportSessionsFlushed;
  friend class C_MDS_ExportDiscover;
  friend class C_MDS_ExportPrep;
  friend class MigratorContext;
  friend class MigratorLogContext;
  friend class C_MDS_ImportDirLoggedStart;
  friend class C_MDS_ImportDirLoggedFinish;
  friend class C_M_LoggedImportCaps;

  // 发现成功时释放内部请求和冻结阻挡引用，拒绝时撤销。
  void handle_export_discover_ack(const cref_t<MExportDirDiscoverAck> &m);
  // 冻结回调用事务号排除旧请求，重取锁后发送边界。
  void export_frozen(CDir *dir, uint64_t tid);
  // 准备成功后开始警告副本，失败则撤销本地资源。
  void handle_export_prep_ack(const cref_t<MExportDirPrepAck> &m);
  // 会话刷新完成后解除警告集合中的特殊等待项。
  void export_sessions_flushed(CDir *dir, uint64_t tid);
  // 警告和会话刷新均完成后启动日志同步。
  void export_go(CDir *dir);
  // 达到日志安全位置后再次核对事务并发送子树内容。
  void export_go_synced(CDir *dir, uint64_t tid);
  // 按阶段尝试撤销，对端已经拒绝时可省略取消消息。
  void export_try_cancel(CDir *dir, bool notify_peer=true);
  // 清除导出标记、归还预算并向拆分任务报告失败。
  void export_cancel_finish(export_state_iterator& it);
  // 源端未获数据确认时恢复编码前的对象状态。
  void export_reverse(CDir *dir, export_state_t& stat);
  // 更正已发出的双权威警告，必要时保留根等待确认。
  void export_notify_abort(CDir *dir, export_state_t& stat, std::set<CDir*>& bounds);
  // 保存目标能力映射并提交源端导出事件。
  void handle_export_ack(const cref_t<MExportDirAck> &m);
  // 导出日志完成后通知旁观者切换到目标权威。
  void export_logged_finish(CDir *dir);
  // 按本端角色和当前阶段区分警告、提交与撤销确认。
  void handle_export_notify_ack(const cref_t<MExportDirNotifyAck> &m);
  // 目标可接收时才发末次 Finish，已经提交的本地降权照常完成。
  void export_finish(CDir *dir);
  // 最后一个子任务结束时检查原根是否可以重排。
  void child_export_finish(std::shared_ptr<export_base_t>& parent, bool success);
  // 从边界上溯并与其他路径共享已编码的祖先。
  void encode_export_prep_trace(bufferlist& bl, CDir *bound, CDir *dir, export_state_t &es,
                               std::set<inodeno_t> &inodes_added, std::set<dirfrag_t> &dirfrags_added);
  // 由已知前缀向下重建路径副本，收集等待者。
  void decode_export_prep_trace(bufferlist::const_iterator& blp, mds_rank_t oldauth, std::vector<MDSContext*> &finished);

  // 仅在本地副本仍有可交回的能力时回应汇集请求。
  void handle_gather_caps(const cref_t<MGatherCaps> &m);

  // importer
  // 首次收到发现消息时建表，等待重入时复查原事务。
  void handle_export_discover(const cref_t<MExportDirDiscover> &m, bool started=false);
  // 按已取得的引用和冻结状态撤销接收数据前的准备。
  void handle_export_cancel(const cref_t<MExportDirCancel> &m);
  // 只在首次准备时解码路径，等待边界后重入不重复固定。
  void handle_export_prep(const cref_t<MExportDirPrep> &m, bool did_assim=false);
  // 接收冻结子树并准备会话和导入开始日志。
  void handle_export_dir(const cref_t<MExportDir> &m);

  // 使仍在等待路径查找的发现回调失效。
  void import_reverse_discovering(dirfrag_t df);
  // 撤销已固定根索引节点的发现操作。
  void import_reverse_discovered(dirfrag_t df, CInode *diri);
  // 撤销已部分建立的边界和根引用。
  void import_reverse_prepping(CDir *dir, import_state_t& stat);
  // 按准备进度分别释放根、边界节点和边界分片的固定。
  void import_remove_pins(CDir *dir, std::set<CDir*>& bounds);
  // 以副本身份解冻，丢弃本端不再负责的过期消息。
  void import_reverse_unfreeze(CDir *dir);
  // 删除导入记录并释放仍由变更对象持有的锁。
  void import_reverse_final(CDir *dir);
  // 通知旁观者恢复源端负责，按剩余名单等待确认。
  void import_notify_abort(CDir *dir, std::set<CDir*>& bounds);
  // 恢复裁决成功时通知其他副本由本端单独负责。
  void import_notify_finish(CDir *dir, std::set<CDir*>& bounds);
  // 导入开始日志完成后预建能力并向源端确认。
  void import_logged_start(dirfrag_t df, CDir *dir, mds_rank_t from,
			   std::map<client_t,std::pair<Session*,uint64_t> >& imported_session_map);
  // 按源端的最终标志决定是否结束冻结。
  void handle_export_finish(const cref_t<MExportDirFinish> &m);

  // 权威端记录副本交回能力所需的会话信息。
  void handle_export_caps(const cref_t<MExportCaps> &m);
  // 副本按原能力号过滤迟到的接管应答。
  void handle_export_caps_ack(const cref_t<MExportCapsAck> &m);
  // 会话事件完成后合并能力并按需应答原副本。
  void logged_import_caps(CInode *in,
			  mds_rank_t from,
			  std::map<client_t,std::pair<Session*,uint64_t> >& imported_session_map,
			  std::map<CInode*, std::map<client_t,Capability::Export> >& cap_imports);

  // bystander
  // 旁观者只在旧权威匹配时更新边界内的视图。
  void handle_export_notify(const cref_t<MExportDirNotify> &m);

  // 导出从已知本地目录发起，用根对象指针索引事务。
  std::map<CDir*, export_state_t>  export_state;

  // 已完成估算且尚未清理的导出字节总量。
  uint64_t total_exporting_size = 0;
  // 尚未估算的任务按个数单独预留额度。
  unsigned num_locking_exports = 0; // exports in locking state (approx_size == 0)

  // 待调度分片号和目标排名，出队时重新核实权威。
  std::list<std::pair<dirfrag_t,mds_rank_t> >  export_queue;
  // 每次清空队列递增，阻止旧任务恢复已废弃的调度计划。
  uint64_t export_queue_gen = 1;

  // 导入从远端消息开始，根对象出现前即可按分片号登记。
  std::map<dirfrag_t, import_state_t>  import_state;

private:
  // 借用所属排名访问日志、锁管理器和消息发送路径。
  MDSRank *mds;
  // 借用创建迁移器的缓存调整子树权威及管理内部请求。
  MDCache *mdcache;
  // 单次导出的目标字节数，用于估算拆分和计算队列预算。
  uint64_t max_export_size = 0;
  bool inject_session_race = false;
};

#endif
