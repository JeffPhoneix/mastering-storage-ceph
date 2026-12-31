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


#ifndef CEPH_FILER_H
#define CEPH_FILER_H

/*** Filer
 *
 * stripe file ranges onto objects.
 * build list<ObjectExtent> for the objecter or objectcacher.
 *
 * also, provide convenience methods that call objecter for you.
 *
 * "files" are identified by ino.
 */

#include "osd/osd_types.h"
#include "include/fs_types.h"
#include "include/types.h"
#include "include/utime.h"

#include "common/ceph_time.h"

#include <map>
#include <mutex>
#include <set>
#include <vector>

class Context;
class Messenger;
class Objecter;
class Finisher;
struct SnapContext;
class utime_t;


/**** Filer interface ***/

// 按文件布局拆分字节区间，权限和缓存选择由上层负责。
class Filer {
  // 从 Objecter 借用配置上下文，供映射和批量限流使用。
  CephContext *cct;
  // 外部持有的 Objecter 负责对象请求和应答。
  Objecter   *objecter;
  // 探测与批量修改通过此队列继续处理回调。
  Finisher   *finisher;

  // probes
  // 每次探测独享一份跨轮状态，由结束探测的回调释放。
  struct Probe {
    // 串行更新待回对象集合、各对象结果和下一轮范围。
    std::mutex lock;
    // 固定作用域持锁的类型别名。
    typedef std::lock_guard<std::mutex> lock_guard;
    // 发出查询和通知上层前需要显式解锁。
    typedef std::unique_lock<std::mutex> unique_lock;
    // 以文件编号构造每轮查询的对象名。
    inodeno_t ino;
    // 保存布局副本，后续轮次不依赖原指针。
    file_layout_t layout;
    // 查询期间沿用同一快照视图。
    snapid_t snapid;

    // 文件尾字节位置的输出地址，逆向启动还会检查初值。
    uint64_t *psize;
    // 非空时按实时时钟类型返回跨轮最大修改时间。
    ceph::real_time *pmtime;
    // 旧时间接口的输出地址，与 pmtime 至多启用一个。
    utime_t *pumtime;

    // 每个 stat 在这些标志上追加读写排序要求。
    int flags;

    // 正向寻找未填满的对象，逆向从高处跳过空对象。
    bool fwd;

    // 结束探测后通知一次，输出空间需保持到此时。
    Context *onfinish;

    // 当前窗口展开的对象段，逆向判断前会翻转次序。
    std::vector<ObjectExtent> probing;
    // 本轮在文件中的起点与跨度均以字节计。
    uint64_t probing_off, probing_len;

    // 用对象名关联乱序返回的字节数，每轮重建。
    std::map<object_t, uint64_t> known_size;
    // 各轮共用最大修改时间，找到文件尾后仍可能更新。
    ceph::real_time max_mtime;

    // 待回对象集合清空才允许解释本轮结果。
    std::set<object_t> ops;

    // 初值为零，后到的非缺失错误可覆盖先前错误。
    int err;
    // 文件尾写出后，后续轮次只收集时间。
    bool found_size;

    // 实时时钟接口保留输出指针，首轮长度稍后按方向计算。
    Probe(inodeno_t i, const file_layout_t &l, snapid_t sn,
	  uint64_t f, uint64_t *e, ceph::real_time *m, int fl, bool fw,
	  Context *c) :
      ino(i), layout(l), snapid(sn),
      psize(e), pmtime(m), pumtime(nullptr), flags(fl), fwd(fw), onfinish(c),
      probing_off(f), probing_len(0),
      err(0), found_size(false) {}

    // 旧接口仅保留旧类型的时间输出，结束时再转换。
    Probe(inodeno_t i, const file_layout_t &l, snapid_t sn,
	  uint64_t f, uint64_t *e, utime_t *m, int fl, bool fw,
	  Context *c) :
      ino(i), layout(l), snapid(sn),
      psize(e), pmtime(nullptr), pumtime(m), flags(fl), fwd(fw),
      onfinish(c), probing_off(f), probing_len(0),
      err(0), found_size(false) {}
  };

  // 每个 stat 独享一个大小和时间接收区。
  class C_Probe;

  // 带锁登记本轮全部对象，解锁后提交。
  void _probe(Probe *p, Probe::unique_lock& pl);
  // 消费一次应答并放锁，返回真才可通知上层并销毁状态。
  bool _probed(Probe *p, const object_t& oid, uint64_t size,
	       ceph::real_time mtime, Probe::unique_lock& pl);

 public:
  // 这里只声明复制构造，回调仍通过原实例继续工作。
  Filer(const Filer& other);
  // 赋值接口仅有声明，未提供在途状态迁移逻辑。
  const Filer operator=(const Filer& other);

  // 两个外部服务需在异步操作期间保持有效。
  Filer(Objecter *o, Finisher *f);
  // 析构不等待仍引用本实例的回调。
  ~Filer() {}

  // 活动状态取自底层 Objecter。
  bool is_active();

  /*** async file interface.  scatter/gather as needed. ***/

  // 按快照读取文件字节范围，调用方提供结果缓冲区。
  void read(inodeno_t ino,
	   const file_layout_t *layout,
	   snapid_t snap,
	   uint64_t offset,
	   uint64_t len,
	   ceph::buffer::list *bl,   // ptr to data
	   int flags,
	   Context *onfinish,
	   int op_flags = 0);

  // 带截断点和序号读取，布局决定每个对象的截断位置。
  void read_trunc(inodeno_t ino,
		 const file_layout_t *layout,
		 snapid_t snap,
		 uint64_t offset,
		 uint64_t len,
		 ceph::buffer::list *bl, // ptr to data
		 int flags,
		 uint64_t truncate_size,
		 __u32 truncate_seq,
		 Context *onfinish,
		 int op_flags = 0);

  // 按文件布局分发输入缓冲区，由 oncommit 接收提交结果。
  void write(inodeno_t ino,
	    const file_layout_t *layout,
	    const SnapContext& snapc,
	    uint64_t offset,
	    uint64_t len,
	    ceph::buffer::list& bl,
	    ceph::real_time mtime,
	    int flags,
	    Context *oncommit,
	    int op_flags = 0);

  // 写入时各对象使用各自的局部边界和同一截断序号。
  void write_trunc(inodeno_t ino,
		  const file_layout_t *layout,
		  const SnapContext& snapc,
		  uint64_t offset,
		  uint64_t len,
		  ceph::buffer::list& bl,
		  ceph::real_time mtime,
		  int flags,
		  uint64_t truncate_size,
		  __u32 truncate_seq,
		  Context *oncommit,
		  int op_flags = 0);

  // 从文件偏移开始对覆盖的对象执行带序号的尾部裁剪。
  void truncate(inodeno_t ino,
	       const file_layout_t *layout,
	       const SnapContext& snapc,
	       uint64_t offset,
	       uint64_t len,
	       __u32 truncate_seq,
	       ceph::real_time mtime,
	       int flags,
	       Context *oncommit);
  // 首次传零，每次子请求完成后传一以归还名额。
  void _do_truncate_range(struct TruncRange *pr, int fin);

  // 完整覆盖时可删除对象，keep_first 仅保护编号为零的对象。
  void zero(inodeno_t ino,
	   const file_layout_t *layout,
	   const SnapContext& snapc,
	   uint64_t offset,
	   uint64_t len,
	   ceph::real_time mtime,
	   int flags,
	   bool keep_first,
	   Context *oncommit);

  // 默认允许删除完整清零的零号对象。
  void zero(inodeno_t ino,
	   const file_layout_t *layout,
	   const SnapContext& snapc,
	   uint64_t offset,
	   uint64_t len,
	   ceph::real_time mtime,
	   int flags,
	   Context *oncommit) {
    // 关闭保留选项并转交原回调。
    zero(ino, layout,
         snapc, offset,
         len, mtime,
         flags, false,
         oncommit);
  }
  // purge range of ino.### objects
  // 按连续对象编号删除，返回零仅表示已启动。
  int purge_range(inodeno_t ino,
		  const file_layout_t *layout,
		  const SnapContext& snapc,
		  uint64_t first_obj, uint64_t num_obj,
		  ceph::real_time mtime,
		  int flags, Context *oncommit);
  // 根据完成数和错误码推进批量删除。
  void _do_purge_range(struct PurgeRange *pr, int fin, int err);

  /*
   * probe
   *  specify direction,
   *  and whether we stop when we find data, or hole.
   */
  // 按指定方向探测文件尾，可附带最大修改时间。
  int probe(inodeno_t ino,
	    const file_layout_t *layout,
	    snapid_t snapid,
	    uint64_t start_from,
	    uint64_t *end,
	    ceph::real_time *mtime,
	    bool fwd,
	    int flags,
	    Context *onfinish);

  // 仅求大小时找到文件尾即可结束。
  int probe(inodeno_t ino,
	    const file_layout_t *layout,
	    snapid_t snapid,
	    uint64_t start_from,
	    uint64_t *end,
	    bool fwd,
	    int flags,
	    Context *onfinish) {
    // 用带类型的空指针选择实时时钟重载。
    return probe(ino, layout, snapid, start_from, end,
		 (ceph::real_time* )0, fwd, flags, onfinish);
  }

  // 供使用旧时间类型的恢复流程取回大小和修改时间。
  int probe(inodeno_t ino,
	    const file_layout_t *layout,
	    snapid_t snapid,
	    uint64_t start_from,
	    uint64_t *end,
	    utime_t *mtime,
	    bool fwd,
	    int flags,
	    Context *onfinish);

private:
  // 两种时间接口共用窗口初始化逻辑。
  int probe_impl(Probe* probe, const file_layout_t *layout,
		 uint64_t start_from, uint64_t *end);
};

#endif // !CEPH_FILER_H
