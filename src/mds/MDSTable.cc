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

#include "MDSTable.h"
#include "MDSContext.h"
#include "MDSRank.h"

#include "osdc/Objecter.h"

#include "common/debug.h"
#include "common/errno.h" // for cpp_strerror()
#include "common/Finisher.h"

#include "include/ceph_assert.h"


#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << rank << "." << table_name << ": "

using namespace std;

// 由表找到所属 MDS，让对象回调在基类取得 mds_lock 后再改表状态。
class MDSTableIOContext : public MDSIOContextBase
{
  protected:
    // 借用发起读写的表，回调期间该表必须仍然存在。
    MDSTable *ida;
    // 基类据此与同一 rank 的请求处理串行，并检查停机和超时。
    MDSRank *get_mds() override {return ida->mds;}
  public:
    // 保存回调目标，空表无法提供锁和完成入口。
    explicit MDSTableIOContext(MDSTable *ida_) : ida(ida_) {
      ceph_assert(ida != NULL);
    }
};


// 保存发起写入时的版本，避免完成时误用已被新请求推进的内存版本。
class C_IO_MT_Save : public MDSTableIOContext {
  // 与本次编码的表体对应的版本。
  version_t version;
public:
  // 将表和快照版本绑定到同一个异步请求。
  C_IO_MT_Save(MDSTable *i, version_t v) : MDSTableIOContext(i), version(v) {}
  // 把对象写结果和原版本一起交回，失败也由表决定如何收尾。
  void finish(int r) override {
    ida->save_2(r, version);
  }
  void print(ostream& out) const override {
    out << "table_save(" << ida->table_name << ")";
  }
};

// 按日志段所需版本合并保存请求，必要时写出当前整张表。
void MDSTable::save(MDSContext *onfinish, version_t v)
{
  // 非零目标已被送写版本覆盖时只登记等待，调用方须先排除已写回的目标。
  if (v > 0 && v <= committing_version) {
    dout(10) << "save v " << version << " - already saving "
	     << committing_version << " >= needed " << v << dendl;
    // 按所需版本排队，较早的写入也可能满足这个等待者。
    if (onfinish)
      waitfor_save[v].push_back(onfinish);
    // 此分支不会启动新写入或立即完成回调。
    return;
  }
  
  dout(10) << "save v " << version << dendl;
  // 禁止把尚未初始化的内容覆盖到元数据池。
  ceph_assert(is_active());
  
  bufferlist bl;
  // 公共版本排在子类表体之前，读取时按同一顺序恢复。
  encode(version, bl);
  // 由具体表选择已应用的数据，预留状态不随本次写出。
  encode_state(bl);

  // 先公布送写版本，随后到来的低版本请求可以共用这次写入。
  committing_version = version;

  // 新发起的保存按实际编码版本登记回调。
  if (onfinish)
    waitfor_save[version].push_back(onfinish);

  // write (async)
  SnapContext snapc;
  // 按表的归属选对象，所有表对象都写到元数据池。
  object_t oid = get_object_name();
  object_locator_t oloc(mds->get_metadata_pool());
  // 整对象异步覆盖，完成结果经 Finisher 转交给持锁的表回调。
  mds->objecter->write_full(oid, oloc,
			    snapc,
			    bl, ceph::real_clock::now(), 0,
			    new C_OnFinisher(new C_IO_MT_Save(this, version),
					     mds->finisher));
}

// 在写回成功后推进已保存版本，并完成所有被这次快照覆盖的等待。
void MDSTable::save_2(int r, version_t v)
{
  // 写失败保留原有进度和等待队列，不能放行依赖它的日志段。
  if (r < 0) {
    dout(1) << "save error " << r << " v " << v << dendl;
    mds->clog->error() << "failed to store table " << table_name << " object,"
		       << " errno " << r;
    // 交给 rank 的写错误策略，本函数不重新提交。
    mds->handle_write_error(r);
    return;
  }

  dout(10) << "save_2 v " << v << dendl;
  // 只确认此次回调所代表的版本。
  committed_version = v;
  
  MDSContext::vec ls;
  // 从最小目标开始收集，直到遇到本次写入尚未覆盖的版本。
  while (!waitfor_save.empty()) {
    auto it = waitfor_save.begin();
    // 映射按版本有序，后面的等待者也必须保留。
    if (it->first > v) break;
    auto& v = it->second;
    // 先移出全部满足条件的回调，避免回调重入时再次找到自己。
    ls.insert(ls.end(), v.begin(), v.end());
    waitfor_save.erase(it);
  }
  // 统一以成功完成，日志段可继续检查其余依赖。
  finish_contexts(g_ceph_context, ls, 0);
}


// 用子类初始内容启用表，不在此写对象或清零已有版本。
void MDSTable::reset()
{
  // 先建立表体，再让预留进度从已应用版本起步。
  reset_state();
  projected_version = version;
  state = STATE_ACTIVE;
}



// -----------------------

// 让读缓冲区和上层通知对象跨越异步读取的生命周期。
class C_IO_MT_Load : public MDSTableIOContext {
public:
  // 可选的上层加载完成通知，由 load_2 在解码成功后完成。
  Context *onfinish;
  // Objecter 直接把整个表对象读入此缓冲区。
  bufferlist bl;
  // 保存表和调用者的完成通知，等待读结果。
  C_IO_MT_Load(MDSTable *i, Context *o) : MDSTableIOContext(i), onfinish(o) {}
  // 缓冲区在回调存活期间交给表同步解码。
  void finish(int r) override {
    ida->load_2(r, bl, onfinish);
  }
  void print(ostream& out) const override {
    out << "table_load(" << ida->table_name << ")";
  }
};

// 生成整表读写共用的对象标识。
object_t MDSTable::get_object_name() const
{
  char n[50];
  // 分表使用十进制 rank 隔离各自的数据，共享表省略编号。
  if (per_mds)
    snprintf(n, sizeof(n), "mds%d_%s", int(rank), table_name.c_str());
  else
    snprintf(n, sizeof(n), "mds_%s", table_name.c_str());
  return object_t(n);
}

// 从未定义状态启动一次异步整表读取。
void MDSTable::load(MDSContext *onfinish)
{ 
  dout(10) << "load" << dendl;

  // 在提交前先标记正在打开，阻止第二次加载。
  ceph_assert(is_undef());
  state = STATE_OPENING;

  // 先创建持有输出缓冲区的回调，再把缓冲区地址交给 Objecter。
  C_IO_MT_Load *c = new C_IO_MT_Load(this, onfinish);
  object_t oid = get_object_name();
  object_locator_t oloc(mds->get_metadata_pool());
  // 读取元数据池中对象的当前版本，经 Finisher 回到 MDS。
  mds->objecter->read_full(oid, oloc, CEPH_NOSNAP, &c->bl, 0,
			   new C_OnFinisher(c, mds->finisher));
}

// 核对加载阶段并恢复公共版本和派生表内容。
void MDSTable::load_2(int r, bufferlist& bl, Context *onfinish)
{
  // 进入回调即改为活动状态，调用者仍须等成功通知再使用解码结果。
  ceph_assert(is_opening());
  state = STATE_ACTIVE;
  // 若封禁错误到达此处则重启，通常基类已先行处理。
  if (r == -EBLOCKLISTED) {
    mds->respawn();
    return;
  }
  // 其他读失败不能用空表替代，否则可能重新分配已用号码。
  if (r < 0) {
    derr << "load_2 could not read table: " << r << dendl;
    mds->clog->error() << "error reading table object '" << get_object_name()
                       << "' " << r << " (" << cpp_strerror(r) << ")";
    // 标记损坏并触发重启，正常不会继续解码。
    mds->damaged();
    ceph_assert(r >= 0);  // Should be unreachable because damaged() calls respawn()
  }

  dout(10) << "load_2 got " << bl.length() << " bytes" << dendl;
  auto p = bl.cbegin();

  try {
    // 先读出本次快照的基线，重放用它筛除已覆盖事件。
    decode(version, p);
    // 已预留和已写回进度从相同版本起步，此处没有新送写操作。
    projected_version = committed_version = version;
    dout(10) << "load_2 loaded v" << version << dendl;
    // 剩余内容由具体表恢复，格式错误走损坏处理。
    decode_state(p);
  } catch (buffer::error &e) {
    mds->clog->error() << "error decoding table object '" << get_object_name()
                       << "': " << e.what();
    // 解码失败时不能把部分表体交给启动流程。
    mds->damaged();
    ceph_assert(r >= 0);  // Should be unreachable because damaged() calls respawn()
  }

  // 只有读表和解码均正常返回后才完成上层等待。
  if (onfinish) {
    onfinish->complete(0);
  }
}
