// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2012 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_LIBRADOS_IOCTXIMPL_H
#define CEPH_LIBRADOS_IOCTXIMPL_H

#include <atomic>

#include "common/Cond.h"
#include "common/ceph_mutex.h"
#include "common/snap_types.h"
#include "common/zipkin_trace.h"
#include "include/types.h"
#include "include/rados/librados.h"
#include "include/rados/librados.hpp"
#include "include/xlist.h"
#include "osd/osd_types.h"
#include "osdc/Objecter.h"

// 客户端为池上下文提供集群连接和回调执行器。
class RadosClient;

// 每个池上下文保存定位与快照设置，并独立跟踪需要刷新的异步写。
struct librados::IoCtxImpl {
  // 从零开始统计句柄、在途写及观察者持有的上下文引用。
  std::atomic<uint64_t> ref_cnt = { 0 };
  // 借用客户端以访问配置、监视器命令和串行回调执行器。
  RadosClient *client = nullptr;
  // 数字池号用于查询池信息及构造定位器。
  int64_t poolid = 0;
  // 读请求选择的快照，普通写要求该值为 CEPH_NOSNAP。
  snapid_t snap_seq;
  // 写请求携带的快照序列及需保留的快照集合，与读视图分开维护。
  ::SnapContext snapc;
  // 非零值由下一次构造版本断言的路径消耗。
  uint64_t assert_ver = 0;
  // 同步路径共用的最近版本槽，并发调用可能相互覆盖。
  version_t last_objver = 0;
  // 通知的默认超时以秒计，带客户端构造时从配置读取。
  uint32_t notify_timeout = 30;
  // 启用后经版本辅助函数提交的读不再要求回填实际版本。
  bool no_version_on_read = false;
  // 定位器随请求传递池、命名空间及定位键等信息。
  object_locator_t oloc;
  // 与单次请求标志按位合并的上下文选项。
  int extra_op_flags = 0;
  // 对象类调用用此掩码限制副本读策略，全一表示不额外过滤。
  int objclass_flags_mask = -1;

  // 写登记、摘链和刷新边界采样共用这把锁，防止新序号已可见但节点尚未入链。
  ceph::mutex aio_write_list_lock =
    ceph::make_mutex("librados::IoCtxImpl::aio_write_list_lock");
  // 本上下文最后分配的写序号，首次登记从一开始。
  ceph_tid_t aio_write_seq = 0;
  // 同步刷新等待队首越过目标序号，写出队时唤醒复查。
  ceph::condition_variable aio_write_cond;
  // 按登记顺序保存未完成写，乱序结束后队首仍是最早在途写。
  xlist<AioCompletionImpl*> aio_write_list;
  // 键为刷新时的写序号，同一边界可挂多个异步刷新完成对象。
  std::map<ceph_tid_t, std::list<AioCompletionImpl*> > aio_write_waiters;

  // 借用客户端的请求引擎负责定位、提交及按事务号取消。
  Objecter *objecter = nullptr;

  // 默认构造保留空客户端，使用前需补齐上下文。
  IoCtxImpl();
  // 按指定池和读快照初始化定位、超时及对象类读策略。
  IoCtxImpl(RadosClient *c, Objecter *objecter,
	    int64_t poolid, snapid_t s);

  // 复制列出的请求设置，目标的引用计数、在途队列和读策略开关保持原值。
  void dup(const IoCtxImpl& rhs) {
    // Copy everything except the ref count
    // 共享客户端并沿用源池及其读写快照设置。
    client = rhs.client;
    poolid = rhs.poolid;
    snap_seq = rhs.snap_seq;
    snapc = rhs.snapc;
    // 尚未消耗的版本断言也会复制到目标上下文。
    assert_ver = rhs.assert_ver;
    last_objver = rhs.last_objver;
    notify_timeout = rhs.notify_timeout;
    // 保留命名空间、请求选项和对应的提交引擎。
    oloc = rhs.oloc;
    extra_op_flags = rhs.extra_op_flags;
    objecter = rhs.objecter;
  }

  // 将零映射为当前对象视图，其余值指定读快照。
  void set_snap_read(snapid_t s);
  // 写快照上下文校验失败时保留旧设置。
  int set_snap_write_context(snapid_t seq, std::vector<snapid_t>& snaps);

  // 持有上下文以跨过外部句柄释放或异步移交。
  void get() {
    // 原子计数只管理寿命，修改定位或快照设置仍需另行协调。
    ref_cnt++;
  }

  // 原子递减后由最后一个引用销毁上下文。
  void put() {
    if (--ref_cnt == 0)
      delete this;
  }

  // 绑定完成对象后登记写序号，并为在途写保留上下文。
  void queue_aio_write(struct AioCompletionImpl *c);
  // 从写队列摘除本请求，推进已满足的刷新并归还上下文。
  void complete_aio_write(struct AioCompletionImpl *c);
  // 以持锁采样时的写序号为界，队列为空也交给执行器发布刷新结果。
  void flush_aio_writes_async(AioCompletionImpl *c);
  // 等待调用时已登记的写出队，不汇总各笔写的错误。
  void flush_aio_writes();

  // 返回上下文绑定的数字池号。
  int64_t get_id() {
    return poolid;
  }

  // 根据池号取客户端缓存的池名，结果不单独携带错误码。
  std::string get_cached_pool_name();

  // 结合池和命名空间求对象哈希，成功时才写输出。
  int get_object_hash_position(const std::string& oid, uint32_t *hash_position);
  // 返回按池的放置组映射计算的位置，失败返回负值。
  int get_object_pg_hash_position(const std::string& oid, uint32_t *pg_hash_position);

  // 有待用版本时追加断言并清零，否则返回空指针。
  ::ObjectOperation *prepare_assert_ops(::ObjectOperation *op);

  // snaps
  // 取当前池的快照编号列表。
  int snap_list(std::vector<uint64_t> *snaps);
  // 在当前池按名称解析快照编号。
  int snap_lookup(const char *name, uint64_t *snapid);
  // 按快照编号取名字，查询失败不覆盖输出。
  int snap_get_name(uint64_t snapid, std::string *s);
  // 读取快照时间戳的整秒部分。
  int snap_get_stamp(uint64_t snapid, time_t *t);
  // 等待创建命名池快照的结果。
  int snap_create(const char* snapname);
  // 分配自管理快照号，成功后写入调用方地址。
  int selfmanaged_snap_create(uint64_t *snapid);
  // 异步分配快照号，输出地址须保持到完成。
  void aio_selfmanaged_snap_create(uint64_t *snapid, AioCompletionImpl *c);
  // 按名称删除池快照并等待返回码。
  int snap_remove(const char* snapname);
  // 先解析快照名，再回滚指定对象。
  int rollback(const object_t& oid, const char *snapName);
  // 等待按编号删除自管理快照的结果。
  int selfmanaged_snap_remove(uint64_t snapid);
  // 通过完成对象交付自管理快照删除状态。
  void aio_selfmanaged_snap_remove(uint64_t snapid, AioCompletionImpl *c);
  // 在指定写快照上下文中把单个对象回滚到目标编号。
  int selfmanaged_snap_rollback_object(const object_t& oid,
                                       ::SnapContext& snapc, uint64_t snapid);

  // io
  // 从当前枚举位置读取下一批，已到末尾时直接返回零。
  int nlist(Objecter::NListContext *context, int max_entries);
  // 清除旧批次后按哈希位置重新定位。
  uint32_t nlist_seek(Objecter::NListContext *context, uint32_t pos);
  // 用先前保存的对象游标恢复枚举位置。
  uint32_t nlist_seek(Objecter::NListContext *context, const rados_object_list_cursor& cursor);
  // 返回独立分配的游标，由调用方负责释放。
  rados_object_list_cursor nlist_get_cursor(Objecter::NListContext *context);
  // 把枚举哈希范围分成 m 份，取从零计数的第 n 份，调用方须保证 m 大于零。
  void object_list_slice(
    const hobject_t start,
    const hobject_t finish,
    const size_t n,
    const size_t m,
    hobject_t *split_start,
    hobject_t *split_finish);

  // 请求创建对象，独占模式下已有对象会导致失败。
  int create(const object_t& oid, bool exclusive);
  // 从输入开头取指定字节数，写到对象的字节偏移处。
  int write(const object_t& oid, bufferlist& bl, size_t len, uint64_t off);
  // 将指定长度的输入追加至对象末尾。
  int append(const object_t& oid, bufferlist& bl, size_t len);
  // 用整个输入替换对象内容。
  int write_full(const object_t& oid, bufferlist& bl);
  // 按整份模式重复写入，目标字节数必须是非空模式长度的倍数。
  int writesame(const object_t& oid, bufferlist& bl,
		size_t write_len, uint64_t offset);
  // 从指定偏移读取，成功返回实际字节数，允许短读。
  int read(const object_t& oid, bufferlist& bl, size_t len, uint64_t off);
  // 输出区段起点到长度的映射，成功返回区段数。
  int mapext(const object_t& oid, uint64_t off, size_t len,
	     std::map<uint64_t,uint64_t>& m);
  // 同时返回有效区段及其数据，结果计数以区段为单位。
  int sparse_read(const object_t& oid, std::map<uint64_t,uint64_t>& m,
		  bufferlist& bl, size_t len, uint64_t off);
  // 按字节范围和分块大小计算校验值，结果写入输出列表。
  int checksum(const object_t& oid, uint8_t type, const bufferlist &init_value,
	       size_t len, uint64_t off, size_t chunk_size, bufferlist *pbl);
  // 默认删除显式携带满池强制标志。
  int remove(const object_t& oid);
  // 指定删除标志时由调用方决定是否强制。
  int remove(const object_t& oid, int flags);
  // 查询对象字节数和整秒修改时间，两项输出均可省略。
  int stat(const object_t& oid, uint64_t *psize, time_t *pmtime);
  // 查询同一组属性，时间输出保留纳秒部分。
  int stat2(const object_t& oid, uint64_t *psize, struct timespec *pts);
  // 将对象调整为给定字节长度。
  int trunc(const object_t& oid, uint64_t size);
  // 比较指定起点的数据，透传比较操作状态。
  int cmpext(const object_t& oid, uint64_t off, bufferlist& cmp_bl);

  // 把编码好的旧式映射更新命令作为写请求执行。
  int tmap_update(const object_t& oid, bufferlist& cmdbl);

  // 调用对象类方法，按对象类读策略接收输出。
  int exec(const object_t& oid, const char *cls, const char *method, bufferlist& inbl, bufferlist& outbl);

  // 读取单个扩展属性并返回值的字节数。
  int getxattr(const object_t& oid, const char *name, bufferlist& bl);
  // 将给定字节串写入命名扩展属性。
  int setxattr(const object_t& oid, const char *name, bufferlist& bl);
  // 替换调用方的属性集合，失败时集合为空。
  int getxattrs(const object_t& oid, std::map<std::string, bufferlist>& attrset);
  // 删除指定名称的扩展属性。
  int rmxattr(const object_t& oid, const char *name);

  // 同步提交复合写，可覆盖修改时间并附加请求标志。
  int operate(const object_t& oid, ::ObjectOperation *o, ceph::real_time *pmtime, int flags=0, const jspan_context *otel_trace = nullptr);
  // 同步执行复合读，可指定整体输出和读标志掩码。
  int operate_read(const object_t& oid, ::ObjectOperation *o, bufferlist *pbl, int flags=0, int flags_mask=-1);
  // 按传入的写快照上下文提交复合写，最终结果从完成对象获取。
  int aio_operate(const object_t& oid, ::ObjectOperation *o,
		  AioCompletionImpl *c, const SnapContext& snap_context,
		  const ceph::real_time *pmtime, int flags,
		  const blkin_trace_info *trace_info = nullptr, const jspan_context *otel_trace = nullptr);
  // 异步复合读可通过各子操作收取输出，不参加写刷新。
  int aio_operate_read(const object_t& oid, ::ObjectOperation *o,
		       AioCompletionImpl *c, int flags, bufferlist *pbl, const blkin_trace_info *trace_info = nullptr);

  // 将异步状态查询返回的时间转换为整秒后交付。
  struct C_aio_stat_Ack : public Context {
    // 保存本次查询持有的完成引用。
    librados::AioCompletionImpl *c;
    // 可选的调用方秒级输出地址。
    time_t *pmtime;
    // 接收底层时间，避免提交函数返回后临时值失效。
    ceph::real_time mtime;
    // 在绑定上下文前取得查询引用并记录输出地址。
    C_aio_stat_Ack(AioCompletionImpl *_c, time_t *pm);
    // 仅查询成功时填写时间，并发布查询结果。
    void finish(int r) override;
  };

  // 保留纳秒部分的异步状态查询处理器。
  struct C_aio_stat2_Ack : public Context {
    // 在查询回包前保住完成对象。
    librados::AioCompletionImpl *c;
    // 调用方可省略秒与纳秒的输出结构。
    struct timespec *pts;
    // 请求引擎先将原始修改时间填到这里。
    ceph::real_time mtime;
    // 保存借用的时间输出地址并增加完成引用。
    C_aio_stat2_Ack(AioCompletionImpl *_c, struct timespec *pts);
    // 在锁内完成时间转换，再交出查询引用。
    void finish(int r) override;
  };

  // 普通对象读写共用的结果处理器，连接请求引擎和用户完成状态。
  struct C_aio_Complete : public Context {
#if defined(WITH_EVENTTRACE)
    object_t oid;
#endif
    // 由构造函数取引用，结果发布和写出队后归还。
    AioCompletionImpl *c;
    // 在请求交给引擎前持有完成对象。
    explicit C_aio_Complete(AioCompletionImpl *_c);
    // 结算返回值、安排用户回调，并按写序号决定是否摘链。
    void finish(int r) override;
  };

  // 按显式快照读入调用方的缓冲列表，完成时结算字节数。
  int aio_read(const object_t oid, AioCompletionImpl *c,
	       bufferlist *pbl, size_t len, uint64_t off, uint64_t snapid,
	       const blkin_trace_info *info = nullptr);
  // 用调用方内存接收读结果，缓冲区须保持有效至完成。
  int aio_read(object_t oid, AioCompletionImpl *c,
	       char *buf, size_t len, uint64_t off, uint64_t snapid,
	       const blkin_trace_info *info = nullptr);
  // 异步返回区段表和数据，两处输出都需跨过提交返回。
  int aio_sparse_read(const object_t oid, AioCompletionImpl *c,
		      std::map<uint64_t,uint64_t> *m, bufferlist *data_bl,
		      size_t len, uint64_t off, uint64_t snapid);
  // 按当前读视图异步比较缓冲列表。
  int aio_cmpext(const object_t& oid, AioCompletionImpl *c, uint64_t off,
		      bufferlist& cmp_bl);
  // 从裸指针取指定字节数构建比较操作。
  int aio_cmpext(const object_t& oid, AioCompletionImpl *c,
		      const char *cmp_buf, size_t cmp_len, uint64_t off);
  // 登记并提交偏移写，零表示已交给请求引擎。
  int aio_write(const object_t &oid, AioCompletionImpl *c,
		const bufferlist& bl, size_t len, uint64_t off,
		const blkin_trace_info *info = nullptr);
  // 提交尾部追加，实际结果随完成对象返回。
  int aio_append(const object_t &oid, AioCompletionImpl *c,
		 const bufferlist& bl, size_t len);
  // 以全部输入异步覆盖对象，参加本上下文的写刷新。
  int aio_write_full(const object_t &oid, AioCompletionImpl *c,
		     const bufferlist& bl);
  // 重复写区分模式长度、总字节数和对象起点。
  int aio_writesame(const object_t &oid, AioCompletionImpl *c,
		    const bufferlist& bl, size_t write_len, uint64_t off);
  // 异步删除合并单次标志与上下文标志。
  int aio_remove(const object_t &oid, AioCompletionImpl *c, int flags=0);
  // 将对象类方法输出直接交给缓冲列表。
  int aio_exec(const object_t& oid, AioCompletionImpl *c, const char *cls,
	       const char *method, bufferlist& inbl, bufferlist *outbl);
  // 借用限定字节容量的调用方缓冲区接收方法输出。
  int aio_exec(const object_t& oid, AioCompletionImpl *c, const char *cls,
	       const char *method, bufferlist& inbl, char *buf, size_t out_len);
  // 异步查询对象字节数和可选的整秒修改时间。
  int aio_stat(const object_t& oid, AioCompletionImpl *c, uint64_t *psize, time_t *pmtime);
  // 异步查询大小并以秒和纳秒返回修改时间。
  int aio_stat2(const object_t& oid, AioCompletionImpl *c, uint64_t *psize, struct timespec *pts);
  // 提交单属性读取，属性值写入指定列表。
  int aio_getxattr(const object_t& oid, AioCompletionImpl *c,
		   const char *name, bufferlist& bl);
  // 将属性更新作为复合写登记到刷新队列。
  int aio_setxattr(const object_t& oid, AioCompletionImpl *c,
		   const char *name, bufferlist& bl);
  // 先收集内部属性表，再填充用户集合并通知完成。
  int aio_getxattrs(const object_t& oid, AioCompletionImpl *c,
		    std::map<std::string, bufferlist>& attrset);
  // 将删除属性的最终结果交给指定完成对象。
  int aio_rmxattr(const object_t& oid, AioCompletionImpl *c,
		  const char *name);
  // 按提交时的事务号尝试取消，返回零也可能未命中，最终状态仍从完成对象读取。
  int aio_cancel(AioCompletionImpl *c);

  // 查询目标放置组中命中集合覆盖的时间段。
  int hit_set_list(uint32_t hash, AioCompletionImpl *c,
		   std::list< std::pair<time_t, time_t> > *pls);
  // 按时间取目标放置组对应的命中集合数据。
  int hit_set_get(uint32_t hash, AioCompletionImpl *c, time_t stamp,
		  bufferlist *pbl);

  int get_inconsistent_objects(const pg_t& pg,
			       const librados::object_id_t& start_after,
			       uint64_t max_to_get,
			       AioCompletionImpl *c,
			       std::vector<inconsistent_obj_t>* objects,
			       uint32_t* interval);

  int get_inconsistent_snapsets(const pg_t& pg,
				const librados::object_id_t& start_after,
				uint64_t max_to_get,
				AioCompletionImpl *c,
				std::vector<inconsistent_snapset_t>* snapsets,
				uint32_t* interval);

  // 更新上下文共享的同步操作版本记录。
  void set_sync_op_version(version_t ver);
  // 使用默认超时注册观察者，成功后以句柄标识订阅。
  int watch(const object_t& oid, uint64_t *cookie, librados::WatchCtx *ctx,
	    librados::WatchCtx2 *ctx2, bool internal = false);
  // 按秒指定断连保留时间，内部模式接管回调对象。
  int watch(const object_t& oid, uint64_t *cookie, librados::WatchCtx *ctx,
	    librados::WatchCtx2 *ctx2, uint32_t timeout, bool internal = false);
  // 异步注册观察者，句柄赋值后仍需检查完成结果。
  int aio_watch(const object_t& oid, AioCompletionImpl *c, uint64_t *cookie,
                librados::WatchCtx *ctx, librados::WatchCtx2 *ctx2,
                bool internal = false);
  // 为异步观察指定秒级超时和回调所有权。
  int aio_watch(const object_t& oid, AioCompletionImpl *c, uint64_t *cookie,
                librados::WatchCtx *ctx, librados::WatchCtx2 *ctx2,
                uint32_t timeout, bool internal = false);
  // 查询观察状态，成功返回毫秒上界，失联返回负错误。
  int watch_check(uint64_t cookie);
  // 撤销本地观察并等待远端取消结果。
  int unwatch(uint64_t cookie);
  // 异步取消观察，无效句柄也从完成对象返回错误。
  int aio_unwatch(uint64_t cookie, AioCompletionImpl *c);
  // 通知观察者并等待汇总回复，显式超时参数以毫秒计。
  int notify(const object_t& oid, bufferlist& bl, uint64_t timeout_ms,
	     bufferlist *preplybl, char **preply_buf, size_t *preply_buf_len);
  // 用通知号与观察句柄向主副本返回应答。
  int notify_ack(const object_t& oid, uint64_t notify_id, uint64_t cookie,
		 bufferlist& bl);
  // 异步等待发起应答与汇总结果，输出参数须保留到完成。
  int aio_notify(const object_t& oid, AioCompletionImpl *c, bufferlist& bl,
                 uint64_t timeout_ms, bufferlist *preplybl, char **preply_buf,
                 size_t *preply_buf_len);

  // 提交预期对象大小和单次写大小，二者均按字节计。
  int set_alloc_hint(const object_t& oid,
                     uint64_t expected_object_size,
                     uint64_t expected_write_size,
		     uint32_t flags);

  // 读取共享同步版本，异步操作应查询各自的完成对象。
  version_t last_version();
  // 记录一次性版本条件，零表示清除。
  void set_assert_version(uint64_t ver);
  // 设置通知使用的默认秒数。
  void set_notify_timeout(uint32_t timeout);

  // 请求将对象固定在缓存层。
  int cache_pin(const object_t& oid);
  // 解除缓存固定，不直接触发驱逐。
  int cache_unpin(const object_t& oid);

  // 启用池应用，命令成功后还要等待本地映射更新。
  int application_enable(const std::string& app_name, bool force);
  // 异步返回监视器命令状态，不额外等待映射追平。
  void application_enable_async(const std::string& app_name, bool force,
                                PoolAsyncCompletionImpl *c);
  // 列举本地池映射记录的应用名。
  int application_list(std::set<std::string> *app_names);
  // 按应用和键查询本地映射中的元数据。
  int application_metadata_get(const std::string& app_name,
                               const std::string &key,
                               std::string* value);
  // 通过监视器写入应用元数据并等待映射更新。
  int application_metadata_set(const std::string& app_name,
                               const std::string &key,
                               const std::string& value);
  // 通过监视器删除指定键并等待映射更新。
  int application_metadata_remove(const std::string& app_name,
                                  const std::string &key);
  // 复制单个应用的全部键值，失败时清空输出。
  int application_metadata_list(const std::string& app_name,
                                std::map<std::string, std::string> *values);

  // 控制采用版本辅助函数的读是否请求实际对象版本。
  void set_no_version_on_read(bool _val);
 private:
  // 禁用时将可用输出置为最大值，并向请求引擎传空指针。
  version_t *get_objver_for_read(version_t *objver_p) const;
};

#endif
