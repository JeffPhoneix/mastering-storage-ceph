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

#include "osdc/Journaler.h"
#include "osdc/Objecter.h"
#include "common/perf_counters.h"
#include "common/Cond.h" // for C_SaferCond
#include "common/dout.h"
#include "include/Context.h"
#include "msg/Messenger.h"
#include "common/errno.h"
#include "include/ceph_assert.h"
#include "common/Finisher.h"

#define dout_subsys ceph_subsys_journaler
#undef dout_prefix
#define dout_prefix *_dout << objecter->messenger->get_myname() \
  << ".journaler." << name << (readonly ? "(ro) ":"(rw) ")

using namespace std;
using std::chrono::seconds;


// 延迟刷写回调只负责重新进入所属日志的刷写路径。
class Journaler::C_DelayFlush : public Context {
  // 回调借用实例，执行期间日志必须仍然存活。
  Journaler *journaler;
  public:
  // 绑定待刷新的日志，触发时再取当前缓冲范围。
  explicit C_DelayFlush(Journaler *j) : journaler(j) {}
  // 定时事件本身没有数据提交结果。
  void finish(int r) override {
    // 由日志在锁内撤下事件并尝试发写。
    journaler->_do_delayed_flush();
  }
};

// 为同一日志绑定头对象和条带数据所用的存储池与完成队列。
Journaler::Journaler(const std::string &name_, inodeno_t ino_, int64_t pool,
		     const char *mag, Objecter *obj, PerfCounters *l, int lkey, Finisher *f) :
  // 两份头快照先带上预期的文件系统标识，位置尚未恢复。
  last_committed(mag),
  cct(obj->cct), lock(ceph::make_mutex("Journaler::" + name_)), name(name_), finisher(f), last_written(mag),
  // 默认只读，恢复成功也须由上层决定何时允许追加。
  ino(ino_), pg_pool(pool), readonly(true),
  // 创建或读头时才确定条目封装格式。
  stream_format(-1), journal_stream(-1),
  magic(mag),
  // 头读写直接用 Objecter，正文按文件偏移交给 Filer。
  objecter(obj), filer(objecter, f), logger(l), logger_key_lat(lkey),
  delay_flush_event(0),
  state(STATE_UNDEF), error(0),
  // 初始化时所有字节位置均为零，创建时再跳过头所在周期。
  prezeroing_pos(0), prezero_pos(0), write_pos(0), flush_pos(0),
  safe_pos(0), next_safe_pos(0),
  // 按字节限制待发缓冲，给无符号长度上限留出约八分之一余量。
  write_buf_throttle(cct, "write_buf_throttle", UINT_MAX - (UINT_MAX >> 3)),
  waiting_for_zero_pos(0),
  read_pos(0), requested_pos(0), received_pos(0),
  fetch_len(0), temp_fetch_len(0),
  // 读等待和写错误通知各有一个独立的回调槽。
  on_readable(0), on_write_error(NULL), called_write_error(false),
  expire_pos(0), trimming_pos(0), trimmed_pos(0), readable(false),
  write_iohint(0)
{
}

// 切换本地写入约束，已有请求仍可能回调。
void Journaler::set_readonly()
{
  // 与追加及完成路径串行修改模式，调用方须协调在途写入。
  lock_guard l(lock);

  ldout(cct, 1) << "set_readonly" << dendl;
  readonly = true;
}

// 由上层在取得写入职责后显式开放日志修改。
void Journaler::set_writeable()
{
  // 在检查只读标志的同一把锁下发布模式变化。
  lock_guard l(lock);

  ldout(cct, 1) << "set_writeable" << dendl;
  readonly = false;
}

// 在内存建立空日志，首份持久化头由调用方另行写入。
void Journaler::create(file_layout_t *l, stream_format_t const sf)
{
  // 让其他持锁操作一次看到完整的格式、布局和初始位置。
  lock_guard lk(lock);

  // 只有已切到可写模式的实例才能创建日志。
  ceph_assert(!readonly);
  state = STATE_ACTIVE;

  // 头中记录的格式必须与实际封装条目的格式一致。
  stream_format = sf;
  journal_stream.set_format(sf);
  // 先确定条带周期，才能计算正文的起点。
  _set_layout(l);

  // 首周期留给头，空日志的读写、清理和提交边界从第二个周期起点重合。
  prezeroing_pos = prezero_pos = write_pos = flush_pos =
    safe_pos = read_pos = requested_pos = received_pos =
    expire_pos = trimming_pos = trimmed_pos =
    next_safe_pos = layout.get_period();

  ldout(cct, 1) << "created blank journal at inode 0x" << std::hex << ino
		<< std::dec << ", format=" << stream_format << dendl;
}

// 对外切换布局时同时更新预读窗口。
void Journaler::set_layout(file_layout_t const *l)
{
    // 用实例锁隔离正在按布局换算偏移的路径。
    lock_guard lk(lock);
    _set_layout(l);
}

// 持锁安装布局，确保头对象和条带数据指向同一存储池。
void Journaler::_set_layout(file_layout_t const *l)
{
  // 保留布局副本，后续异步操作无需借用调用方的布局指针。
  layout = *l;

  // 池号冲突会使按头恢复的正文落到另一池，此处直接终止。
  if (layout.pool_id != pg_pool) {
    // user can reset pool id through cephfs-journal-tool
    lderr(cct) << "may got older pool id from header layout" << dendl;
    ceph_abort();
  }
  // 两份头快照也使用这套映射，供后续写头及查询。
  last_written.layout = layout;
  last_committed.layout = layout;

  // prefetch intelligently.
  // (watch out, this is big if you use big objects or weird striping)
  // 配置以周期计，一个周期覆盖条带组内每个对象的完整容量。
  uint64_t periods = cct->_conf.get_val<uint64_t>("journaler_prefetch_periods");
  // 预读路径按逻辑字节计算目标位置。
  fetch_len = layout.get_period() * periods;
}


/***************** HEADER *******************/

ostream& operator<<(ostream &out, const Journaler::Header &h)
{
  return out << "loghead(trim " << h.trimmed_pos
	     << ", expire " << h.expire_pos
	     << ", write " << h.write_pos
	     << ", stream_format " << (int)(h.stream_format)
	     << ")";
}

// 首次读头的回调携带整个头对象，恢复等待者集中保存在日志实例中。
class Journaler::C_ReadHead : public Context {
  // 回到发起恢复的实例推进状态。
  Journaler *ls;
public:
  // Objecter 将结果写进回调自带的缓冲，直到解码时仍有效。
  bufferlist bl;
  // 创建时绑定日志，稍后再由读请求填充缓冲。
  explicit C_ReadHead(Journaler *l) : ls(l) {}
  // 将读状态与原始字节一起交给恢复路径。
  void finish(int r) override {
    ls->_finish_read_head(r, bl);
  }
};

// 重读单独保存这次请求的后续动作，可继续探尾或直接通知调用者。
class Journaler::C_RereadHead : public Context {
  // 重读结果只更新原实例的部分位置。
  Journaler *ls;
  // 这里可能是必须在日志锁内执行的探尾衔接回调。
  Context *onfinish;
public:
  // 单次重读独占接收缓冲。
  bufferlist bl;
  // 将本次读头与最终通知路径配对。
  C_RereadHead(Journaler *l, Context *onfinish_) : ls (l),
						   onfinish(onfinish_) {}
  // 由重读完成函数决定是否继续探测。
  void finish(int r) override {
    ls->_finish_reread_head(r, bl, onfinish);
  }
};

// 初次探尾将 Filer 回填的逻辑末端带回共享恢复流程。
class Journaler::C_ProbeEnd : public Context {
  // 由原日志统一完成所有恢复等待者。
  Journaler *ls;
public:
  // 探测输出为文件字节位置，初值全一表示尚无有效结果。
  uint64_t end;
  // 提交前为异步写回末端预留存储。
  explicit C_ProbeEnd(Journaler *l) : ls(l), end(-1) {}
  // 探测状态与末端值必须一起解释。
  void finish(int r) override {
    ls->_finish_probe_end(r, end);
  }
};

// 再次探尾只完成本次重读请求。
class Journaler::C_ReProbe : public Context {
  // 保留需要同步写入边界的日志实例。
  Journaler *ls;
  // 最终回调通过完成队列交还上层。
  C_OnFinisher *onfinish;
public:
  // 再探测的输出槽从零开始，失败时须查看返回码。
  uint64_t end;
  // 让探测结果和上层通知存活到同一次回调。
  C_ReProbe(Journaler *l, C_OnFinisher *onfinish_) :
    ls(l), onfinish(onfinish_), end(0) {}
  // 将新的末端与状态一起传回持锁收尾路径。
  void finish(int r) override {
    ls->_finish_reprobe(r, end, onfinish);
  }
};

// 合并同一实例上的恢复请求，首个请求负责启动读头。
void Journaler::recover(Context *onread) 
{
  // 将检查状态、登记等待者和启动恢复放在同一临界区。
  lock_guard l(lock);
  // 停机分支直接使用传入回调，调用者须提供有效指针。
  if (state == STATE_STOPPING) {
    onread->complete(-EAGAIN);
    return;
  }

  ldout(cct, 1) << "recover start" << dendl;
  // 首次恢复只接受尚未激活的只读实例。
  ceph_assert(state != STATE_ACTIVE);
  ceph_assert(readonly);

  // 先登记再判断是否已有恢复进行，后来的调用也能收到结果。
  if (onread)
    waitfor_recover.push_back(wrap_finisher(onread));

  // 只有未初始化状态可以发起第一笔头读取。
  if (state != STATE_UNDEF) {
    ldout(cct, 1) << "recover - already recovering" << dendl;
    return;
  }

  ldout(cct, 1) << "read_head" << dendl;
  // 发请求前先标明读头阶段，避免重复提交。
  state = STATE_READHEAD;
  // 回调同时持有本次读取的输出缓冲。
  C_ReadHead *fin = new C_ReadHead(this);
  // 初次读头和后续重读共用对象定位方式。
  _read_head(fin, &fin->bl);
}

// 在尚未知晓正文布局时直接读取日志的零号对象。
void Journaler::_read_head(Context *on_finish, bufferlist *bl)
{
  // lock is locked
  // 仅首次恢复或显式重读允许覆盖头状态。
  ceph_assert(state == STATE_READHEAD || state == STATE_REREADHEAD);

  // 从构造时给定的 inode 和池号定位头，无需解析条带。
  object_t oid = file_object_t(ino, 0);
  object_locator_t oloc(pg_pool);
  // 读取当前版本的完整对象，将解码转到 Finisher 上执行。
  objecter->read_full(oid, oloc, CEPH_NOSNAP, bl, 0, wrap_finisher(on_finish));
}

// 只刷新头中记录的边界，保留跟随者已有的读位置。
void Journaler::reread_head(Context *onfinish)
{
  // 在锁内切换阶段，外部完成回调交给队列。
  lock_guard l(lock);
  _reread_head(wrap_finisher(onfinish));
}

/**
 * Re-read the head from disk, and set the write_pos, expire_pos, trimmed_pos
 * from the on-disk header. This switches the state to STATE_REREADHEAD for
 * the duration, and you shouldn't start a re-read while other operations are
 * in-flight, nor start other operations while a re-read is in progress.
 * Also, don't call this until the Journaler has finished its recovery and has
 * gone STATE_ACTIVE!
 */
// 从活动状态进入独占重读阶段，调用方须避免并发读写。
void Journaler::_reread_head(Context *onfinish)
{
  ldout(cct, 10) << "reread_head" << dendl;
  ceph_assert(state == STATE_ACTIVE);

  // 用专属回调保存重读完成后要执行的动作。
  state = STATE_REREADHEAD;
  C_RereadHead *fin = new C_RereadHead(this, onfinish);
  // 对象读取结束后走重读分支，避免重置读游标。
  _read_head(fin, &fin->bl);
}

// 根据磁盘头更新跟随者看到的写入和回收进度。
void Journaler::_finish_reread_head(int r, bufferlist& bl, Context *finish)
{
  // 与停机串行，避免迟到结果重新激活日志。
  lock_guard l(lock);
  // 已停机时将重读请求以可重试错误结束。
  if (state == STATE_STOPPING) {
    finish->complete(-EAGAIN);
    return;
  }

  //read on-disk header into
  // 重读要求已有有效头，成功返回空数据会触发断言。
  ceph_assert(bl.length() || r < 0 );

  // unpack header
  // 只有读取成功才尝试替换现有位置。
  if (r == 0) {
    Header h;
    auto p = bl.cbegin();
    try {
      // 从这次返回的字节解码完整头。
      decode(h, p);
    // 解码失败直接报告格式错误，未恢复活动状态。
    } catch (const buffer::error &e) {
      finish->complete(-EINVAL);
      return;
    }
    // 重读以头中已确认的写尾为准，不改当前读位置。
    prezeroing_pos = prezero_pos = write_pos = flush_pos = safe_pos = next_safe_pos
      = h.write_pos;
    // 同步过期线和已清理线，避免沿用旧的回收范围。
    expire_pos = h.expire_pos;
    trimmed_pos = trimming_pos = h.trimmed_pos;
    // 先保存新快照，再允许后续探尾从活动状态启动。
    init_headers(h);
    state = STATE_ACTIVE;
  }

  // 普通重读转交结果，组合请求则在当前锁内继续。
  finish->complete(r);
}

// 校验首次读到的头，再从记录的安全位置向后寻找实际末端。
void Journaler::_finish_read_head(int r, bufferlist& bl)
{
  // 与停机路径互斥地摘取恢复等待队列。
  lock_guard l(lock);
  // 停机已通知恢复等待者，迟到的结果无需再次交付。
  if (state == STATE_STOPPING)
    return;

  ceph_assert(state == STATE_READHEAD);

  // 对象读取失败会原样通知等待者，状态仍为读头，直接再调恢复不会重发读取。
  if (r!=0) {
    ldout(cct, 0) << "error getting journal off disk" << dendl;
    list<Context*> ls;
    // 先移走本轮全部等待者，再逐个交付同一错误。
    ls.swap(waitfor_recover);
    finish_contexts(cct, ls, r);
    return;
  }

  // 成功读到零字节按空日志完成，跳过布局解码和探尾。
  if (bl.length() == 0) {
    ldout(cct, 1) << "_finish_read_head r=" << r
		  << " read 0 bytes, assuming empty log" << dendl;
    state = STATE_ACTIVE;
    list<Context*> ls;
    // 所有合并进来的恢复调用都收到空日志成功结果。
    ls.swap(waitfor_recover);
    finish_contexts(cct, ls, 0);
    return;
  }

  // unpack header
  bool corrupt = false;
  Header h;
  auto p = bl.cbegin();
  try {
    // 先在局部头上解码，校验通过前不安装任何位置。
    decode(h, p);

    // 文件系统标识必须与构造时约定的值一致。
    if (h.magic != magic) {
      ldout(cct, 0) << "on disk magic '" << h.magic << "' != my magic '"
		    << magic << "'" << dendl;
      corrupt = true;
    // 已清理范围不能越过过期线，过期线也不能越过安全写尾。
    } else if (h.write_pos < h.expire_pos || h.expire_pos < h.trimmed_pos) {
      ldout(cct, 0) << "Corrupt header (bad offsets): " << h << dendl;
      corrupt = true;
    }
  // 头截断或编码非法与字段矛盾统一按损坏处理。
  } catch (const buffer::error &e) {
    corrupt = true;
  }

  // 损坏时以参数错误结束本轮恢复，不继续访问正文或重置恢复阶段。
  if (corrupt) {
    list<Context*> ls;
    ls.swap(waitfor_recover);
    finish_contexts(cct, ls, -EINVAL);
    return;
  }

  // 头中的写尾只是探测起点，先把所有写侧位置对齐到这里。
  prezeroing_pos = prezero_pos = write_pos = flush_pos = safe_pos = next_safe_pos
    = h.write_pos;
  // 从首个仍需重放的字节开始读，跳过已过期但可能尚未删除的部分。
  read_pos = requested_pos = received_pos = expire_pos = h.expire_pos;
  // 恢复时没有本实例发出的在途回收。
  trimmed_pos = trimming_pos = h.trimmed_pos;

  // 用已核验的头初始化快照，再安装条带映射和条目格式。
  init_headers(h);
  _set_layout(&h.layout);
  stream_format = h.stream_format;
  // 读条目时须按磁盘格式解释长度和尾指针。
  journal_stream.set_format(h.stream_format);

  ldout(cct, 1) << "_finish_read_head " << h
		<< ".  probing for end of log (from " << write_pos << ")..."
		<< dendl;
  // 将末端输出放入回调，等待探测结束再通知恢复调用者。
  C_ProbeEnd *fin = new C_ProbeEnd(this);
  state = STATE_PROBING;
  // 头更新可能滞后于数据提交，继续查找头外的字节。
  _probe(fin, &fin->end);
}

// 按布局从已知写尾向后探测各对象长度。
void Journaler::_probe(Context *finish, uint64_t *end)
{
  // lock is locked
  ldout(cct, 1) << "probing for end of the log" << dendl;
  // 首次恢复和跟随者重探共用同一探测方向。
  ceph_assert(state == STATE_PROBING || state == STATE_REPROBING);
  // probe the log
  // 传入当前版本和正向标志，末端由 Filer 异步写回。
  filer.probe(ino, &layout, CEPH_NOSNAP,
	      write_pos, end, true, 0, wrap_finisher(finish));
}

// 在重读头成功后继续探测头尚未记录的部分。
void Journaler::_reprobe(C_OnFinisher *finish)
{
  ldout(cct, 10) << "reprobe" << dendl;
  // 只有重读恢复活动状态后才允许接续探尾。
  ceph_assert(state == STATE_ACTIVE);

  // 标明本次探测的完成者是单独的重读调用方。
  state = STATE_REPROBING;
  C_ReProbe *fin = new C_ReProbe(this, finish);
  // 从刚读到的写尾开始查找。
  _probe(fin, &fin->end);
}


// 将重探结果同步到所有写侧位置并通知跟随者。
void Journaler::_finish_reprobe(int r, uint64_t new_end,
				C_OnFinisher *onfinish)
{
  // 持锁复查停机，防止覆盖停止状态。
  lock_guard l(lock);
  // 停机优先于探测返回值，单独通知本次请求。
  if (state == STATE_STOPPING) {
    onfinish->complete(-EAGAIN);
    return;
  }

  // 成功探测不允许末端退回已记录的写尾之前。
  ceph_assert(new_end >= write_pos || r < 0);
  ldout(cct, 1) << "_finish_reprobe new_end = " << new_end
	  << " (header had " << write_pos << ")."
	  << dendl;
  // 失败也会赋值并切回活动状态，调用方必须检查回调结果。
  prezeroing_pos = prezero_pos = write_pos = flush_pos = safe_pos = next_safe_pos = new_end;
  state = STATE_ACTIVE;
  onfinish->complete(r);
}

// 首次探尾结束后统一释放排队等待恢复的调用者。
void Journaler::_finish_probe_end(int r, uint64_t end)
{
  // 与关闭路径互斥地决定由谁通知等待者。
  lock_guard l(lock);
  // 关闭已接管等待队列，忽略这次返回。
  if (state == STATE_STOPPING)
    return;

  ceph_assert(state == STATE_PROBING);
  // 探测失败直接分发错误，保留探测阶段。
  if (r < 0) { // error in probing
    goto out;
  }
  // 成功却未填入末端属于异常，即使暂用原写尾也会终止。
  if (((int64_t)end) == -1) {
    end = write_pos;
    ldout(cct, 1) << "_finish_probe_end write_pos = " << end << " (header had "
		  << write_pos << "). log was empty. recovered." << dendl;
    ceph_abort(); // hrm.
  } else {
    // 找到的末端至少应覆盖头中已确认的字节。
    ceph_assert(end >= write_pos);
    ldout(cct, 1) << "_finish_probe_end write_pos = " << end
		  << " (header had " << write_pos << "). recovered."
		  << dendl;
  }

  // 先激活并同步各位置，等待者醒来后才能按探测范围重放。
  state = STATE_ACTIVE;

  // 这里得到的是字节末端，最后一条记录是否完整还需读取时判断。
  prezeroing_pos = prezero_pos = write_pos = flush_pos = safe_pos = next_safe_pos = end;

out:
  // done.
  list<Context*> ls;
  // 将本轮等待者一次移出并传递同一探测结果。
  ls.swap(waitfor_recover);
  finish_contexts(cct, ls, r);
}

// 组合操作用中间回调把重读和再探尾串接起来。
class Journaler::C_RereadHeadProbe : public Context
{
  // 沿用重读完成时已持锁的日志实例。
  Journaler *ls;
  // 最终通知留到探测结束或提前失败时。
  C_OnFinisher *final_finish;
public:
  // 保存外层回调，避免读头成功就通知上层。
  C_RereadHeadProbe(Journaler *l, C_OnFinisher *finish) :
    ls(l), final_finish(finish) {}
  // 在重读的临界区内直接进入下一阶段。
  void finish(int r) override {
    ls->_finish_reread_head_and_probe(r, final_finish);
  }
};

// 启动一次先刷新头、再查找实际尾部的操作。
void Journaler::reread_head_and_probe(Context *onfinish)
{
  // 将活动状态检查和重读登记串行化。
  lock_guard l(lock);

  ceph_assert(state == STATE_ACTIVE);
  // 只包装最终回调，中间步骤需要沿用当前锁。
  _reread_head(new C_RereadHeadProbe(this, wrap_finisher(onfinish)));
}

// 按重读结果决定终止组合请求还是继续探测。
void Journaler::_finish_reread_head_and_probe(int r, C_OnFinisher *onfinish)
{
  // Expect to be called back from finish_reread_head, which already takes lock
  // lock is locked
  // 停机后不再发起新的对象查询。
  if (state == STATE_STOPPING) {
    onfinish->complete(-EAGAIN);
    return;
  }

  // Let the caller know that the operation has failed or was intentionally
  // failed since the caller has been blocklisted.
  // 被列入阻止名单时保留原错误，交由上层处置。
  if (r == -EBLOCKLISTED) {
    onfinish->complete(r);
    return;
  }

  // 其余非零结果触发断言，只有成功才会再次探尾。
  ceph_assert(!r); //if we get an error, we're boned
  // 最终回调随探测请求继续传递。
  _reprobe(onfinish);
}


// WRITING

// 每次写头保留提交时的快照，防止后续写头修改完成依据。
class Journaler::C_WriteHead : public Context {
public:
  // 由原实例核对提交顺序。
  Journaler *ls;
  // 按值保留这次编码的位置组合。
  Header h;
  // 可选的上层通知只在写头成功路径触发。
  C_OnFinisher *oncommit;
  // 将快照与对应的提交回调配对。
  C_WriteHead(Journaler *l, Header& h_, C_OnFinisher *c) : ls(l), h(h_),
							   oncommit(c) {}
  // 使用本次副本更新已提交头。
  void finish(int r) override {
    ls->_finish_write_head(r, h, oncommit);
  }
};

// 持锁截取一致的日志位置并异步写头。
void Journaler::write_head(Context *oncommit)
{
  // 避免在快照生成期间插入追加或过期线更新。
  lock_guard l(lock);
  _write_head(oncommit);
}


// 把可恢复的进度编码到独立头对象中。
void Journaler::_write_head(Context *oncommit)
{
  // 写头要求日志已激活且允许修改。
  ceph_assert(!readonly);
  ceph_assert(state == STATE_ACTIVE);
  // 分别记录已实际删除和上层允许回收的边界。
  last_written.trimmed_pos = trimmed_pos;
  last_written.expire_pos = expire_pos;
  // 兼容槽写入过期位置，当前读取游标不持久化。
  last_written.unused_field = expire_pos;
  // 仅记录已确认的完整条目边界，避免恢复跳过未提交数据。
  last_written.write_pos = safe_pos;
  // 使恢复端能选回同一种条目格式。
  last_written.stream_format = stream_format;
  ldout(cct, 10) << "write_head " << last_written << dendl;

  // Avoid persisting bad pointers in case of bugs
  // 提交前阻止越过安全写尾或已删除范围的矛盾位置入盘。
  ceph_assert(last_written.write_pos >= last_written.expire_pos);
  ceph_assert(last_written.expire_pos >= last_written.trimmed_pos);

  // 周期判断从发起写头时计时。
  last_wrote_head = ceph::real_clock::now();

  bufferlist bl;
  // 编码本次快照，正文缓冲不随头一起写入。
  encode(last_written, bl);
  SnapContext snapc;

  // 头固定占用零号对象，按池号直接寻址。
  object_t oid = file_object_t(ino, 0);
  object_locator_t oloc(pg_pool);
  // 整对象覆盖，内层通知调用方，外层让写头收尾在完成队列执行。
  objecter->write_full(oid, oloc, snapc, bl, ceph::real_clock::now(), 0,
		       wrap_finisher(new C_WriteHead(
					     this, last_written,
					     wrap_finisher(oncommit))),
		       0, 0, write_iohint);
}

// 核对头提交顺序，再以已提交的过期线尝试回收。
void Journaler::_finish_write_head(int r, Header &wrote,
				   C_OnFinisher *oncommit)
{
  // 与下一次写头及回收请求串行更新已提交快照。
  lock_guard l(lock);

  // 失败交给统一写错误处理器，跳过本次成功通知和清理。
  if (r < 0) {
    lderr(cct) << "_finish_write_head got " << cpp_strerror(r) << dendl;
    handle_write_error(r);
    return;
  }
  ceph_assert(!readonly);
  ldout(cct, 10) << "_finish_write_head " << wrote << dendl;
  // 三个位置中任一倒退都会终止，防止旧快照覆盖新进度。
  if (wrote.write_pos < last_committed.write_pos ||
      wrote.expire_pos < last_committed.expire_pos ||
      wrote.trimmed_pos < last_committed.trimmed_pos) {
    lderr(cct) << __func__ << ": not updating last_committed: "
	       << "(wrote.write_pos/last_committed.write_pos="
	       << wrote.write_pos << "," << last_committed.write_pos << "), "
	       << "(wrote.expire_pos/last_committed.expire_pos="
	       << wrote.expire_pos << "," << last_committed.expire_pos << "), "
	       << "(wrote.trimmed_pos/last_committed.trimmed_pos="
	       << wrote.trimmed_pos << "," << last_committed.trimmed_pos << ")"
	       << dendl;
    ceph_abort();
  } else {
    // 以完成回调携带的副本更新回收依据。
    last_committed = wrote;
  }
  // 有上层等待时先排入写头完成通知。
  if (oncommit) {
    oncommit->complete(r);
  }

  // 此时才能依据新的持久化过期线删除旧对象。
  _trim();  // trim?
}


/***************** WRITING *******************/

// 每批正文写入用起始偏移匹配提交记录。
class Journaler::C_Flush : public Context {
  // 回到所属日志推进安全位置。
  Journaler *ls;
  // 保存提交前的逻辑字节起点，写尾随后还会移动。
  uint64_t start;
  // 用发起时刻计算这批写入的完成延迟。
  ceph::real_time stamp;
public:
  // 将请求标识与计时起点一起传过异步边界。
  C_Flush(Journaler *l, int64_t s, ceph::real_time st)
    : ls(l), start(s), stamp(st) {}
  // 在提交回调里转交结果，发出请求时还不能唤醒等待者。
  void finish(int r) override {
    ls->_finish_flush(r, start, stamp);
  }
};

// 消除已完成批次并按安全边界释放等待者。
void Journaler::_finish_flush(int r, uint64_t start, ceph::real_time stamp)
{
  // 与发写共用锁，确保回调看到已登记的批次和推进后的提交位置。
  lock_guard l(lock);
  ceph_assert(!readonly);

  // 写入失败仅上报统一错误，不移除在途记录或推进安全位置。
  if (r < 0) {
    lderr(cct) << "_finish_flush got " << cpp_strerror(r) << dendl;
    handle_write_error(r);
    return;
  }

  // 完成的批次必须位于已经发出的范围内。
  ceph_assert(start < flush_pos);

  // calc latency?
  // 只有调用方提供计数器时才累计提交延迟。
  if (logger) {
    ceph::timespan lat = ceph::real_clock::now() - stamp;
    logger->tinc(logger_key_lat, lat);
  }

  // adjust safe_pos
  // 用提交起点查找这次返回的批次，允许不同批次乱序返回。
  auto it = pending_safe.find(start);
  ceph_assert(it != pending_safe.end());
  // 删除前保存最早在途批次开始时的完整条目边界。
  uint64_t min_next_safe_pos = pending_safe.begin()->second;
  pending_safe.erase(it);
  // 全部返回后可采用最新完整边界，仍有在途写时沿用删除前的保守值。
  if (pending_safe.empty())
    safe_pos = next_safe_pos;
  else
    safe_pos = min_next_safe_pos;

  ldout(cct, 10) << "_finish_flush safe from " << start
		 << ", pending_safe " << pending_safe
		 << ", (prezeroing/prezero)/write/flush/safe positions now "
		 << "(" << prezeroing_pos << "/" << prezero_pos << ")/"
		 << write_pos << "/" << flush_pos << "/" << safe_pos
		 << dendl;

  // kick waiters <= safe_pos
  // 仅收集安全位置已经覆盖的目标。
  if (!waitfor_safe.empty()) {
    list<Context*> ls;
    // 按目标偏移从小到大取出整组等待者。
    while (!waitfor_safe.empty()) {
      auto it = waitfor_safe.begin();
      // 第一个尚未覆盖的目标及其后续目标都必须保留。
      if (it->first > safe_pos)
	break;
      // 将同一边界的全部回调移出，再删除空分组。
      ls.splice(ls.end(), it->second);
      waitfor_safe.erase(it);
    }
    // 内部读取重试可在锁内继续预读，包装过的上层回调转入完成队列。
    finish_contexts(cct, ls);
  }
}



// 消耗一条载荷并返回封装后的逻辑末端，供上层登记完成位置。
uint64_t Journaler::append_entry(bufferlist& bl)
{
  // 缓冲空间不足时需要暂时释放实例锁。
  unique_lock l(lock);

  // 追加要求上层已经开放写入。
  ceph_assert(!readonly);
  uint32_t s = bl.length();

  // append
  // 限流额度包含长度字段及当前格式附加的标记和尾指针。
  size_t delta = bl.length() + journal_stream.get_envelope_size();
  // write_buf space is nearly full
  // 先尝试立即取得额度，失败才进入阻塞路径。
  if (!write_buf_throttle.get_or_fail(delta)) {
    // 释放日志锁，让刷写路径能够移走数据并归还额度。
    l.unlock();
    ldout(cct, 10) << "write_buf_throttle wait, delta " << delta << dendl;
    // 等到整条记录的额度可用，再取锁使用当时的写尾。
    write_buf_throttle.get(delta);
    l.lock();
  }
  ldout(cct, 20) << "write_buf_throttle get, delta " << delta << dendl;
  // 将此刻的起点写入新格式尾部，并把载荷移入待发缓冲。
  size_t wrote = journal_stream.write(bl, &write_buf, write_pos);
  ldout(cct, 10) << "append_entry len " << s << " to " << write_pos << "~"
		 << wrote << dendl;
  // 用实际封装字节数推进写尾，此时尚未确认提交。
  write_pos += wrote;

  // flush previous object?
  // 这里比较条带组周期，周期可覆盖多个对象。
  uint64_t su = layout.get_period();
  ceph_assert(su > 0);
  // 余数是新周期中暂留缓冲的字节数。
  uint64_t write_off = write_pos % su;
  uint64_t write_obj = write_pos / su;
  uint64_t flush_obj = flush_pos / su;
  // 写尾跨过待发起点所在周期时，尝试发出截至周期边界的前缀。
  if (write_obj != flush_obj) {
    ldout(cct, 10) << " flushing completed object(s) (su " << su << " wro "
		   << write_obj << " flo " << flush_obj << ")" << dendl;
    // 只请求整周期边界以前的部分，预清零进度还可能缩短这次写入。
    _do_flush(write_buf.length() - write_off);

    // if _do_flush() skips flushing some data, it does do a best effort to
    // update next_safe_pos.
    // 若剩余字节全属于本条，前一条的末端就是已知完整边界。
    if (write_buf.length() > 0 &&
	write_buf.length() <= wrote) { // the unflushed data are within this entry
      // set next_safe_pos to end of previous entry
      // 即使本条前半已发出，也不能把条目中间位置写入头。
      next_safe_pos = write_pos - wrote;
    }
  }

  // 返回值可用于等待这条记录安全提交。
  return write_pos;
}


// 尽量提交指定长度的待写前缀，受连续预清零范围限制。
void Journaler::_do_flush(unsigned amount)
{
  // 停机后不再启动新的正文写入。
  if (state == STATE_STOPPING)
    return;
  // 没有待发字节时直接返回，先前的请求可能仍在途。
  if (write_pos == flush_pos)
    return;
  // 待发范围必须为正且属于可写实例。
  ceph_assert(write_pos > flush_pos);
  ceph_assert(!readonly);

  // flush
  // 用两个逻辑位置求待发字节数，并与缓冲长度交叉核对。
  uint64_t len = write_pos - flush_pos;
  ceph_assert(len == write_buf.length());
  // 零表示尝试全部发出，非零参数只会缩短本批。
  if (amount && amount < len)
    len = amount;

  // zero at least two full periods ahead.  this ensures
  // that the next object will not exist.
  // 用布局周期估算探尾所需的空白区。
  uint64_t period = layout.get_period();
  // 本批末端之后不足两个已清周期时先补发清零。
  if (flush_pos + len + 2*period > prezero_pos) {
    // 发起清零不会立即增加已连续清理的范围。
    _issue_prezero();

    // 按已完成位置计算可发长度，至少预留一个周期。
    int64_t newlen = prezero_pos - flush_pos - period;
    // 连一个字节也不能发时，记录原目标等清零回调续写。
    if (newlen <= 0) {
      ldout(cct, 10) << "_do_flush wanted to do " << flush_pos << "~" << len
		     << " already too close to prezero_pos " << prezero_pos
		     << ", zeroing first" << dendl;
      // 保存绝对末端，重试时依据最新提交位置扣掉已发部分。
      waiting_for_zero_pos = flush_pos + len;
      return;
    }
    // 仍有部分空间时先发可容纳的前缀。
    if (static_cast<uint64_t>(newlen) < len) {
      ldout(cct, 10) << "_do_flush wanted to do " << flush_pos << "~" << len
		     << " but hit prezero_pos " << prezero_pos
		     << ", will do " << flush_pos << "~" << newlen << dendl;
      // 缩短本批前保留原目标，避免漏发剩余部分。
      waiting_for_zero_pos = flush_pos + len;
      len = newlen;
    }
  }
  ldout(cct, 10) << "_do_flush flushing " << flush_pos << "~" << len << dendl;

  // submit write for anything pending
  // flush _start_ pos to _finish_flush
  // 在交给对象层之前记录本批计时起点。
  ceph::real_time now = ceph::real_clock::now();
  SnapContext snapc;

  // 回调按本批起点查账，不能使用完成时已变化的提交位置。
  Context *onsafe = new C_Flush(this, flush_pos, now);  // on COMMIT
  // 先登记本批之前的完整边界，再计算发出本批后的边界。
  pending_safe[flush_pos] = next_safe_pos;

  bufferlist write_bl;

  // adjust pointers
  // 整个缓冲均可发出时直接交换所有权。
  if (len == write_buf.length()) {
    write_bl.swap(write_buf);
    // 追加总以整条结束，所以全部发出后的候选安全位置就是写尾。
    next_safe_pos = write_pos;
  } else {
    // 部分提交可能切开条目，仅从缓冲前端移走本批字节。
    write_buf.splice(0, len, &write_bl);
    // Keys of waitfor_safe map are journal entry boundaries.
    // Try finding a journal entry that we are actually flushing
    // and set next_safe_pos to end of it. This is best effort.
    // The one we found may not be the lastest flushing entry.
    // 从已登记的条目末端中寻找本批覆盖的边界。
    auto p = waitfor_safe.lower_bound(flush_pos + len);
    // 找不到大于等于本批末端的键时保留原候选值。
    if (p != waitfor_safe.end()) {
      // 首个键越界时尝试前一个已知条目末端。
      if (p->first > flush_pos + len && p != waitfor_safe.begin())
       --p;
      // 候选只能向前且不得超过本批实际发出的范围。
      if (p->first <= flush_pos + len && p->first > next_safe_pos)
       next_safe_pos = p->first;
    }
  }

  // Filer 按布局拆分逻辑区间，跨对象时由 Objecter 汇总各写入结果后再通知日志。
  filer.write(ino, &layout, snapc,
	      flush_pos, len, write_bl, ceph::real_clock::now(),
	      0,
	      wrap_finisher(onsafe), write_iohint);

  // 提交位置先行推进，安全位置留给提交回调更新。
  flush_pos += len;
  // 剩余缓冲必须恰好覆盖尚未提交的后缀。
  ceph_assert(write_buf.length() == write_pos - flush_pos);
  // 字节已离开待发缓冲即可归还额度，无需等待对象写完成。
  write_buf_throttle.put(len);
  ldout(cct, 20) << "write_buf_throttle put, len " << len << dendl;
 
  ldout(cct, 10)
    << "_do_flush (prezeroing/prezero)/write/flush/safe pointers now at "
    << "(" << prezeroing_pos << "/" << prezero_pos << ")/" << write_pos
    << "/" << flush_pos << "/" << safe_pos << dendl;

  // 随写尾前移补充后续可写的空白区。
  _issue_prezero();
}


// 为当前写尾登记安全完成通知，本接口自身不发写。
void Journaler::wait_for_flush(Context *onsafe)
{
  // 在锁内确定等待目标，避免与提交完成交错而漏掉通知。
  lock_guard l(lock);
  // 停机时直接以可重试错误完成非空回调。
  if (state == STATE_STOPPING) {
    if (onsafe)
      onsafe->complete(-EAGAIN);
    return;
  }
  // 正常路径按当前安全进度决定排队位置。
  _wait_for_flush(onsafe);
}

// 在持锁状态下将回调绑定到完整条目的末端。
void Journaler::_wait_for_flush(Context *onsafe)
{
  ceph_assert(!readonly);

  // all flushed and safe?
  // 写尾已安全时无需再等对象层回调。
  if (write_pos == safe_pos) {
    ceph_assert(write_buf.length() == 0);
    ldout(cct, 10)
      << "flush nothing to flush, (prezeroing/prezero)/write/flush/safe "
      "pointers at " << "(" << prezeroing_pos << "/" << prezero_pos << ")/"
      << write_pos << "/" << flush_pos << "/" << safe_pos << dendl;
    // 即使条件已满足也把上层工作排入完成队列。
    if (onsafe) {
      finisher->queue(onsafe, 0);
    }
    return;
  }

  // queue waiter
  // 没有回调就无需在目标位置建立等待组。
  if (onsafe) {
    // 后续追加不会改变这次等待的目标字节位置。
    waitfor_safe[write_pos].push_back(wrap_finisher(onsafe));
  }
}

// 请求发出待写数据，并按当前缓冲状态处理可选回调。
void Journaler::flush(Context *onsafe)
{
  // 将停机检查和发写决策放在同一临界区。
  lock_guard l(lock);
  // 停机请求直接返回错误，避免挂到不会继续发写的队列。
  if (state == STATE_STOPPING) {
    if (onsafe)
      onsafe->complete(-EAGAIN);
    return;
  }
  // 正常完成通过 Finisher 交回调用方。
  _flush(wrap_finisher(onsafe));
}

// 尝试发送缓冲并检查是否到了周期性写头时间。
void Journaler::_flush(C_OnFinisher *onsafe)
{
  // 刷写可能修改正文和头，要求处于可写模式。
  ceph_assert(!readonly);

  // 此处仅检查是否全部发出，即使安全位置落后也走立即通知分支。
  if (write_pos == flush_pos) {
    ceph_assert(write_buf.length() == 0);
    ldout(cct, 10) << "flush nothing to flush, (prezeroing/prezero)/write/"
      "flush/safe pointers at " << "(" << prezeroing_pos << "/" << prezero_pos
		   << ")/" << write_pos << "/" << flush_pos << "/" << safe_pos
		   << dendl;
    // 缓冲为空便交付成功，需要确认既有在途写时应单独登记安全等待。
    if (onsafe) {
      onsafe->complete(0);
    }
  } else {
    // 先尝试提交，遇到预清零不足可能只发出一部分。
    _do_flush();
    // 以完整写尾为目标等待，覆盖尚未能发出的后缀。
    _wait_for_flush(onsafe);
  }

  // write head?
  // 即使本次没有新正文，也可能需要更新持久化头。
  if (_write_head_needed()) {
    // 头只快照当时的安全位置，后续提交留待下一次更新。
    _write_head();
  }
}

// 用上次发起写头的时间判断是否应再写一次。
bool Journaler::_write_head_needed()
{
  // 配置按秒计，恰好等于间隔时仍不触发。
  return last_wrote_head + seconds(cct->_conf.get_val<int64_t>("journaler_write_head_interval"))
      < ceph::real_clock::now();
}


/*************** prezeroing ******************/

// 每次预清零都携带独立区间以支持乱序完成。
struct C_Journaler_Prezero : public Context {
  // 将完成结果送回分配该区间的日志。
  Journaler *journaler;
  // 起点和长度均按文件逻辑字节计。
  uint64_t from, len;
  // 提交时固定区间，避免使用回调时已前移的清零位置。
  C_Journaler_Prezero(Journaler *j, uint64_t f, uint64_t l)
    : journaler(j), from(f), len(l) {}
  // 由日志合并连续区间并重试受阻的刷写。
  void finish(int r) override {
    journaler->_finish_prezero(r, from, len);
  }
};

// 按写尾规划提前清理的范围，避免恢复探测误认旧数据。
void Journaler::_issue_prezero()
{
  // 已发清零的末端不能小于已发写入的末端。
  ceph_assert(prezeroing_pos >= flush_pos);

  // 配置指定在逻辑写尾之外还要预留多少个周期。
  uint64_t num_periods = cct->_conf.get_val<uint64_t>("journaler_prezero_periods");
  /*
   * issue zero requests based on write_pos, even though the invariant
   * is that we zero ahead of flush_pos.
   */
  uint64_t period = layout.get_period();
  // 将写尾加上预留量后向上对齐到下一个周期边界。
  uint64_t to = write_pos + period * num_periods  + period - 1;
  to -= to % period;

  // 已发请求覆盖目标时无需重复清理，即使它们尚未返回。
  if (prezeroing_pos >= to) {
    ldout(cct, 20) << "_issue_prezero target " << to << " <= prezeroing_pos "
		   << prezeroing_pos << dendl;
    return;
  }

  // 每轮从尚未提交清零的位置处理到一个周期边界。
  while (prezeroing_pos < to) {
    uint64_t len;
    // 起点已对齐时可以覆盖一整组对象。
    if (prezeroing_pos % period == 0) {
      len = period;
      ldout(cct, 10) << "_issue_prezero removing " << prezeroing_pos << "~"
		     << period << " (full period)" << dendl;
    } else {
      // 首段未对齐时只清理后缀，保留同周期内已有的日志。
      len = period - (prezeroing_pos % period);
      ldout(cct, 10) << "_issue_prezero zeroing " << prezeroing_pos << "~"
		     << len << " (partial period)" << dendl;
    }
    SnapContext snapc;
    // 将本段字节范围交给回调，并通过完成队列隔开对象层与日志锁。
    Context *c = wrap_finisher(new C_Journaler_Prezero(this, prezeroing_pos,
						       len));
    // Filer 对整对象可直接删除，局部范围则执行置零。
    filer.zero(ino, &layout, snapc, prezeroing_pos, len,
	       ceph::real_clock::now(), 0, c);
    // 这里只推进已发位置，连续完成位置由回调维护。
    prezeroing_pos += len;
  }
}

// Lock cycle because we get called out of objecter callback (holding
// objecter read lock), but there are also cases where we take the journaler
// lock before calling into objecter to do I/O.
// 合并已清零的连续前缀，并尝试恢复被空白区限制的写入。
void Journaler::_finish_prezero(int r, uint64_t start, uint64_t len)
{
  // 在完成队列上取日志锁，避免直接在对象层回调锁下反向取锁。
  lock_guard l(lock);

  ldout(cct, 10) << "_prezeroed to " << start << "~" << len
		 << ", prezeroing/prezero was " << prezeroing_pos << "/"
		 << prezero_pos << ", pending " << pending_zero
		 << dendl;
  // 对象已不存在也满足清理目标，其余负值交给写错误处理器。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "_prezeroed got " << cpp_strerror(r) << dendl;
    handle_write_error(r);
    return;
  }

  ceph_assert(r == 0 || r == -ENOENT);

  // 只有紧接已完成前缀的区间才能扩展可用范围。
  if (start == prezero_pos) {
    prezero_pos += len;
    // 逐段吸收此前乱序返回且现在已经相接的区间。
    while (!pending_zero.empty() &&
	   pending_zero.begin().get_start() == prezero_pos) {
      interval_set<uint64_t>::iterator b(pending_zero.begin());
      // 将区间长度计入连续进度后移除暂存记录。
      prezero_pos += b.get_len();
      pending_zero.erase(b);
    }

    // 原定刷写目标仍在已发位置之后时才需要补写。
    if (waiting_for_zero_pos > flush_pos) {
      // 只重试剩余字节，本次仍可能受预清零进度限制。
      _do_flush(waiting_for_zero_pos - flush_pos);
    }

    // 补写可能又发出清零，须按最新已发末端判断是否全部完成。
    if (prezero_pos == prezeroing_pos &&
	!waitfor_prezero.empty()) {
      list<Context*> ls;
      // 一次摘下全部等待者并交付成功。
      ls.swap(waitfor_prezero);
      finish_contexts(cct, ls, 0);
    }
  } else {
    // 前方仍有缺口，暂存完成区间以免提前开放写入。
    pending_zero.insert(start, len);
  }
  ldout(cct, 10) << "_prezeroed prezeroing/prezero now " << prezeroing_pos
		 << "/" << prezero_pos
		 << ", pending " << pending_zero
		 << dendl;
}

// 等待已发清零全部追平，包括等待期间新发的区间。
void Journaler::wait_for_prezero(Context *onfinish)
{
  // 调用方须提供能够接收完成结果的回调。
  ceph_assert(onfinish);
  // 在同一把锁下判断是否追平并登记等待，避免错过最后一次完成。
  lock_guard l(lock);

  // 已无在途清零时直接排入成功通知。
  if (prezero_pos == prezeroing_pos) {
    finisher->queue(onfinish, 0);
    return;
  }
  // 尚有缺口则留给后续连续完成路径统一唤醒。
  waitfor_prezero.push_back(wrap_finisher(onfinish));
}


/***************** READING *******************/


// 每段预读各自接收数据，允许不同周期乱序返回。
class Journaler::C_Read : public Context {
  // 将结果并入发起预读的日志实例。
  Journaler *ls;
  // 逻辑起点用作乱序缓冲的键。
  uint64_t offset;
  // 请求字节数用于识别成功返回的短读。
  uint64_t length;
public:
  // 输出缓冲随回调存活到本段完成。
  bufferlist bl;
  // 固定本次请求范围，后续预读可继续推进请求位置。
  C_Read(Journaler *j, uint64_t o, uint64_t l) : ls(j), offset(o), length(l) {}
  // 把实际数据和期望范围交给日志核验。
  void finish(int r) override {
    ls->_finish_read(r, offset, length, bl);
  }
};

// 读到安全边界时，借写提交的等待队列重新驱动预读。
class Journaler::C_RetryRead : public Context {
  // 唤醒后从原实例重新取得可读范围。
  Journaler *ls;
public:
  explicit C_RetryRead(Journaler *l) : ls(l) {}

  // 此内部回调直接在安全等待者的完成路径上执行。
  void finish(int r) override {
    // Should only be called from waitfor_safe i.e. already inside lock
    // (ls->lock is locked
    // 再查当前安全位置，关闭时预读入口会自行退出。
    ls->_prefetch();
  }
};

// 检查单段读取结果，再把连续数据交给条目解析器。
void Journaler::_finish_read(int r, uint64_t offset, uint64_t length,
			     bufferlist& bl)
{
  // 将乱序返回的插入、拼接和可读通知串行化。
  lock_guard l(lock);

  // 对象读取失败时保存原错误供同步读取方查询。
  if (r < 0) {
    ldout(cct, 0) << "_finish_read got error " << r << dendl;
    error = r;
  } else {
    ldout(cct, 10) << "_finish_read got " << offset << "~" << bl.length()
		   << dendl;
    // 预读范围已受安全位置限制，短读按无效数据处理。
    if (bl.length() < length) {
      ldout(cct, 0) << "_finish_read got less than expected (" << length << ")"
		    << dendl;
      error = -EINVAL;
    }
  }

  // 之前的错误也会阻止本批继续拼接。
  if (error) {
    // 有等待者时先清空单一回调槽，防止后续返回重复通知。
    if (on_readable) {
      C_OnFinisher *f = on_readable;
      on_readable = 0;
      // 将已保存的读错误交给完成队列。
      f->complete(error);
    }
    return;
  }

  // 按起始偏移接管数据，暂时不假定前面的请求已经完成。
  prefetch_buf[offset].swap(bl);

  try {
    // 仅将从接收位置起连续的部分并入读缓冲。
    _assimilate_prefetch();
  // 拼接后检查条目前缀也可能发现损坏。
  } catch (const buffer::error &err) {
    lderr(cct) << "_decode error from assimilate_prefetch" << dendl;
    // 统一记为格式错误，已有等待者只收到一次失败。
    error = -EINVAL;
    if (on_readable) {
      C_OnFinisher *f = on_readable;
      on_readable = 0;
      f->complete(error);
    }
    return;
  }
  // 连续接收进度或临时窗口可能变化，重新计算缺少的范围。
  _prefetch();
}

// 按逻辑顺序拼接预读结果，并检测可读状态变化。
void Journaler::_assimilate_prefetch()
{
  // 保存旧状态，避免每收到一段数据都重复发出可读通知。
  bool was_readable = readable;

  // 记录本轮是否真正扩展了连续缓冲。
  bool got_any = false;
  // 每次只检查最小偏移，前方有缺口时其余段都不能消费。
  while (!prefetch_buf.empty()) {
    map<uint64_t,bufferlist>::iterator p = prefetch_buf.begin();
    // 最早返回段没有接上接收位置，等待缺失请求返回。
    if (p->first != received_pos) {
      uint64_t gap = p->first - received_pos;
      ldout(cct, 10) << "_assimilate_prefetch gap of " << gap
		     << " from received_pos " << received_pos
		     << " to first prefetched buffer " << p->first << dendl;
      break;
    }

    ldout(cct, 10) << "_assimilate_prefetch " << p->first << "~"
		   << p->second.length() << dendl;
    // 按本段实际长度推进连续接收末端。
    received_pos += p->second.length();
    // 把数据移入未消费缓冲，保留条目跨周期的连续字节顺序。
    read_buf.claim_append(p->second);
    // 已接收范围不得超过已请求范围。
    ceph_assert(received_pos <= requested_pos);
    // 数据归入连续缓冲后删除乱序暂存项。
    prefetch_buf.erase(p);
    got_any = true;
  }

  // 只有新增连续字节才可能补全当前条目。
  if (got_any) {
    ldout(cct, 10) << "_assimilate_prefetch read_buf now " << read_pos << "~"
		   << read_buf.length() << ", read pointers read_pos=" << read_pos 
                   << " received_pos=" << received_pos << " requested_pos=" << requested_pos
		   << dendl;

    // Update readability (this will also hit any decode errors resulting
    // from bad data)
    // 检查首条是否完整，必要时修正残缺尾部或扩大下次窗口。
    readable = _have_next_entry();
  }

  // 从不可读变为可读或到达日志末端都要唤醒等待者。
  if ((got_any && !was_readable && readable) || read_pos == write_pos) {
    // readable!
    ldout(cct, 10) << "_finish_read now readable (or at journal end) readable="
                   << readable << " read_pos=" << read_pos << " write_pos="
                   << write_pos << dendl;
    // 先撤销登记再通知，成功唤醒后仍需区分完整条目和读到末端。
    if (on_readable) {
      C_OnFinisher *f = on_readable;
      on_readable = 0;
      f->complete(0);
    }
  }
}

// 将预读限制在安全范围内，按周期拆成可独立完成的请求。
void Journaler::_issue_read(uint64_t len)
{
  // stuck at safe_pos?  (this is needed if we are reading the tail of
  // a journal we are also writing to)
  // 不能为尚未安全提交的字节发出对象读取。
  ceph_assert(requested_pos <= safe_pos);
  // 请求已追上安全位置时须等写入推进。
  if (requested_pos == safe_pos) {
    ldout(cct, 10) << "_issue_read requested_pos = safe_pos = " << safe_pos
		   << ", waiting" << dendl;
    // 此分支要求逻辑写尾还在前方。
    ceph_assert(write_pos > requested_pos);
    // 没有在途写可供等待时先尝试刷出缓冲。
    if (pending_safe.empty()) {
      _flush(NULL);
    }

    // Make sure keys of waitfor_safe map are journal entry boundaries.
    // The key we used here is either next_safe_pos or old value of
    // next_safe_pos. next_safe_pos is always set to journal entry
    // boundary.
    // 取起始偏移最大的在途批次，使用其登记的完整条目边界。
    auto p = pending_safe.rbegin();
    // 有在途批次时借它保存的边界安排一次重查。
    if (p != pending_safe.rend())
      waitfor_safe[p->second].push_back(new C_RetryRead(this));
    else
      // 刷写可能仍在等待清零，此时使用当前候选边界。
      waitfor_safe[next_safe_pos].push_back(new C_RetryRead(this));
    return;
  }

  // don't read too much
  // 目标越过安全位置时仅请求已确认的前缀。
  if (requested_pos + len > safe_pos) {
    len = safe_pos - requested_pos;
    ldout(cct, 10) << "_issue_read reading only up to safe_pos " << safe_pos
		   << dendl;
  }

  // go.
  ldout(cct, 10) << "_issue_read reading " << requested_pos << "~" << len
		 << ", read pointers read_pos=" << read_pos << " received_pos=" << received_pos
		 << " requested_pos+len=" << (requested_pos+len) << dendl;

  // step by period (object).  _don't_ do a single big filer.read()
  // here because it will wait for all object reads to complete before
  // giving us back any data.  this way we can process whatever bits
  // come in that are contiguous.
  // 每个周期独立返回，前段无需等待整个预读窗口。
  uint64_t period = layout.get_period();
  // 每轮从已请求末端切出一段，直至本次预算用尽。
  while (len > 0) {
    // 求严格大于当前请求位置的第一个周期边界。
    uint64_t e = requested_pos + period;
    e -= e % period;
    uint64_t l = e - requested_pos;
    // 最后一段可能在周期内提前结束。
    if (l > len)
      l = len;
    // 每段单独保存起点、预期长度和接收缓冲。
    C_Read *c = new C_Read(this, requested_pos, l);
    // 按当前版本读取，并提示对象层这些顺序读取的数据无需长期缓存。
    filer.read(ino, &layout, CEPH_NOSNAP, requested_pos, l, &c->bl, 0,
	       wrap_finisher(c), CEPH_OSD_OP_FLAG_FADVISE_DONTNEED);
    // 仅推进已请求末端，接收末端须等连续返回。
    requested_pos += l;
    len -= l;
  }
}

// 根据读游标和预读窗口补齐尚未请求的字节。
void Journaler::_prefetch()
{
  // 停机时即使安全等待回调被唤醒也不再发读。
  if (state == STATE_STOPPING)
    return;

  ldout(cct, 10) << "_prefetch" << dendl;
  // prefetch
  uint64_t pf;
  // 大条目请求的临时窗口只消费一次。
  if (temp_fetch_len) {
    ldout(cct, 10) << "_prefetch temp_fetch_len " << temp_fetch_len << dendl;
    pf = temp_fetch_len;
    temp_fetch_len = 0;
  } else {
    // 普通窗口来自布局周期与预读周期数的乘积。
    pf = fetch_len;
  }

  // 目标从下一条记录起点计算，已请求部分也在窗口内。
  uint64_t raw_target = read_pos + pf;

  // read full log segments, so increase if necessary
  uint64_t period = layout.get_period();
  // 将目标向上对齐到周期末，已对齐时无需增加。
  uint64_t remainder = raw_target % period;
  uint64_t adjustment = remainder ? period - remainder : 0;
  uint64_t target = raw_target + adjustment;

  // don't read past the log tail
  // 即使对齐后还有空间，也不能超过逻辑写尾。
  if (target > write_pos)
    target = write_pos;

  // 只填补尚未请求的后缀，避免重复读取在途范围。
  if (requested_pos < target) {
    uint64_t len = target - requested_pos;
    ldout(cct, 10) << "_prefetch " << pf << " requested_pos " << requested_pos
		   << " < target " << target << " (" << raw_target
		   << "), prefetching " << len << dendl;

    // 同一实例边读边写且没有在途写时，主动推动未提交的数据。
    if (pending_safe.empty() && write_pos > safe_pos) {
      // If we are reading and writing the journal, then we may need
      // to issue a flush if one isn't already in progress.
      // Avoid doing a flush every time so that if we do write/read/write/read
      // we don't end up flushing after every write.
      ldout(cct, 10) << "_prefetch: requested_pos=" << requested_pos
                     << ", read_pos=" << read_pos
                     << ", write_pos=" << write_pos
                     << ", safe_pos=" << safe_pos << dendl;
      // 尝试发写后仍需由读取路径检查安全边界。
      _do_flush();
    }

    // 将目标差额交给分段读取或安全等待路径。
    _issue_read(len);
  }
}


/*
 * _have_next_entry() - return true if next entry is ready.
 */
// 判断下一条能否完整取出，并处理过大的记录和残缺的尾部。
bool Journaler::_have_next_entry()
{
  // anything to read?
  // 读写游标重合表示已经到尾，没有下一条记录。
  if (read_pos == write_pos)
    return false;

  // Check if the retrieve bytestream has enough for an entry
  uint64_t need;
  // 先窥视封装，数据不足时取得从条目起点算起的总需求。
  if (journal_stream.readable(read_buf, &need)) {
    return true;
  }

  ldout (cct, 10) << "_have_next_entry read_buf.length() == " << read_buf.length()
		  << ", but need " << need << " for next entry; fetch_len is "
		  << fetch_len << dendl;

  // partial fragment at the end?
  // 已收齐探测到的全部字节仍凑不齐一条，说明尾部只有残片。
  if (received_pos == write_pos) {
    ldout(cct, 10) << "_have_next_entry() detected partial entry at tail, "
      "adjusting write_pos to " << read_pos << dendl;

    // adjust write_pos
    // 把内存中的写侧边界退到残片起点，保留之前的完整记录。
    prezeroing_pos = prezero_pos = write_pos = flush_pos = safe_pos = next_safe_pos = read_pos;
    // 回退要求没有缓存写入和等待安全提交的调用方。
    ceph_assert(write_buf.length() == 0);
    ceph_assert(waitfor_safe.empty());

    // reset read state
    // 同步撤回请求及接收进度，丢弃内存残片，此处没有截断磁盘对象。
    requested_pos = received_pos = read_pos;
    read_buf.clear();

    // FIXME: truncate on disk?

    return false;
  }

  // 尚未到尾且整条大于默认窗口时，下次至少请求到这条结束。
  if (need > fetch_len) {
    temp_fetch_len = need;
    ldout(cct, 10) << "_have_next_entry noting temp_fetch_len " << temp_fetch_len
		   << dendl;
  }

  ldout(cct, 10) << "_have_next_entry: not readable, returning false" << dendl;
  return false;
}

/*
 * is_readable() - kickstart prefetch, too
 */
// 查询当前可读性，同时启动或补充异步预读。
bool Journaler::is_readable()
{
  // 在锁内同时观察错误和读缓冲状态。
  lock_guard l(lock);
  return _is_readable();
}

// 返回预读发起前的可读标志，调用方可另查错误。
bool Journaler::_is_readable()
{
  // 已经记录读错误时停止继续请求数据。
  if (error != 0) {
    return false;
  }

  // 快照只描述当前缓冲，发出新读取并不意味着立刻可读。
  bool r = readable;
  _prefetch();
  return r;
}

// 串接正文删除和头删除，保留第二阶段所需的最终通知。
class Journaler::C_EraseFinish : public Context {
  // 正文请求返回后仍需原实例定位头对象。
  Journaler *journaler;
  // 两阶段共用一个上层完成通知。
  C_OnFinisher *completion;
  public:
  // 绑定本次擦除的最终通知，等待正文结果。
  C_EraseFinish(Journaler *j, C_OnFinisher *c) : journaler(j), completion(c) {}
  // 让日志根据正文删除结果决定是否删除头。
  void finish(int r) override {
    journaler->_finish_erase(r, completion);
  }
};

/**
 * Entirely erase the journal, including header.  For use when you
 * have already made a copy of the journal somewhere else.
 */
// 在已有日志副本时先异步删除原日志的数据范围。
void Journaler::erase(Context *completion)
{
  // 用同一临界区内的清理位置和写尾估算删除范围。
  lock_guard l(lock);

  // Async delete the journal data
  // 按已清理的周期数确定起始对象号，默认日志布局每周期只有一个对象。
  uint64_t first = trimmed_pos / layout.get_period();
  // 对剩余字节整除所得的周期数再多覆盖两个对象。
  uint64_t num = (write_pos - trimmed_pos) / layout.get_period() + 2;
  // 先提交数据对象删除，最终通知暂由中间回调持有。
  filer.purge_range(ino, &layout, SnapContext(), first, num,
		    ceph::real_clock::now(), 0,
		    wrap_finisher(new C_EraseFinish(
				    this, wrap_finisher(completion))));

  // We will not start the operation to delete the header until
  // _finish_erase has seen the data deletion succeed: otherwise if
  // there was an error deleting data we might prematurely delete the
  // header thereby lose our reference to the data.
}

// 正文删除成功后才移除定位这份日志的头对象。
void Journaler::_finish_erase(int data_result, C_OnFinisher *completion)
{
  // 与停机串行决定能否开始第二阶段。
  lock_guard l(lock);
  // 停机时保留头并向调用方报告可重试错误。
  if (state == STATE_STOPPING) {
    completion->complete(-EAGAIN);
    return;
  }

  // 只有数据阶段返回零才继续删除零号对象。
  if (data_result == 0) {
    // Async delete the journal header
    // 最后一个删除请求直接负责传递整体完成结果。
    filer.purge_range(ino, &layout, SnapContext(), 0, 1,
		      ceph::real_clock::now(),
		      0, wrap_finisher(completion));
  } else {
    lderr(cct) << "Failed to delete journal " << ino << " data: "
	       << cpp_strerror(data_result) << dendl;
    // 数据删除有误时保留头并返回原错误。
    completion->complete(data_result);
  }
}

/* try_read_entry(bl)
 *  read entry into bl if it's ready.
 *  otherwise, do nothing.
 */
// 从连续缓冲取出一条载荷，并为下次读取刷新状态。
bool Journaler::try_read_entry(bufferlist& bl)
{
  // 保证提取数据与推进读位置之间不会插入其他消费者。
  lock_guard l(lock);

  // 未确认完整条目时不消费输入，也不在这里等待。
  if (!readable) {
    ldout(cct, 10) << "try_read_entry at " << read_pos << " not readable"
		   << dendl;
    return false;
  }

  uint64_t start_ptr;
  size_t consumed;
  try {
    // 解析器移走整条封装，只把内部载荷交给调用方。
    consumed = journal_stream.read(read_buf, &bl, &start_ptr);
    // 新格式的尾指针必须与取出前的逻辑起点一致。
    if (stream_format >= JOURNAL_FORMAT_RESILIENT) {
      ceph_assert(start_ptr == read_pos);
    }
  // 解析异常记入共享读错误，由调用方结合返回值查询。
  } catch (const buffer::error &e) {
    lderr(cct) << __func__ << ": decode error from journal_stream" << dendl;
    error = -EINVAL;
    return false;
  }

  ldout(cct, 10) << "try_read_entry at " << read_pos << " read "
		 << read_pos << "~" << consumed << " (have "
		 << read_buf.length() << ")" << dendl;

  // 按包含封装的总长度推进游标，不能只加输出载荷长度。
  read_pos += consumed;
  try {
    // We were readable, we might not be any more
    // 当前条目已消费，需要重新判断缓冲中下一条是否齐全。
    readable = _have_next_entry();
  // 此处失败也返回假，但刚才交出的载荷和读位置不会回滚。
  } catch (const buffer::error &e) {
    lderr(cct) << __func__ << ": decode error from _have_next_entry" << dendl;
    error = -EINVAL;
    return false;
  }

  // prefetch?
  // 读游标前移后补充预读窗口。
  _prefetch();

  // If bufferlist consists of discontiguous memory, decoding types whose
  // denc_traits needs contiguous memory is inefficient. The bufferlist may
  // get copied to temporary memory multiple times (copy_shallow() in
  // src/include/denc.h actually does deep copy)
  // 多段载荷先合并一次，减少上层解码连续字段时的重复复制。
  if (bl.get_num_buffers() > 1)
    bl.rebuild();
  return true;
}

// 为下一次可读或读到末端的通知登记回调。
void Journaler::wait_for_readable(Context *onreadable)
{
  // 与读取完成路径共用锁，覆盖检查和登记之间的竞态。
  lock_guard l(lock);
  _wait_for_readable(onreadable); 
}

// 持锁复查可读状态，本函数本身不启动预读。
void Journaler::_wait_for_readable(Context *onreadable)
{
  // 停机后通过完成队列返回可重试错误。
  if (state == STATE_STOPPING) {
    finisher->queue(onreadable, -EAGAIN);
    return;
  }

  // 每个日志实例只支持一个待唤醒的读等待者。
  ceph_assert(on_readable == 0);
  // 仍然不可读时把通知留给后续读取完成或停机路径。
  if (!readable) {
    ldout(cct, 10) << "wait_for_readable at " << read_pos << " onreadable "
		   << onreadable << dendl;
    on_readable = wrap_finisher(onreadable);
  } else {
    // race with OSD reply
    // 若对象回复先到，则直接排队通知，避免错过状态变化。
    finisher->queue(onreadable, 0);
  }
}

// 无锁观察读等待槽，查询本身不为后续登记保留名额。
bool Journaler::have_waiter() const
{
  return on_readable != nullptr;
}




/***************** TRIMMING *******************/


// 用回调固定本轮回收的目标，避免误用后来增加的过期位置。
class Journaler::C_Trim : public Context {
  // 将删除结果交还发起回收的日志。
  Journaler *ls;
  // 目标是已提交过期线向下对齐后的字节偏移。
  uint64_t to;
public:
  // 记录提交这一批对象删除时的范围终点。
  C_Trim(Journaler *l, int64_t t) : ls(l), to(t) {}
  // 由完成路径核对结果后推进实际清理位置。
  void finish(int r) override {
    ls->_finish_trim(r, to);
  }
};

// 尝试回收磁盘头已允许丢弃的完整周期。
void Journaler::trim()
{
  // 与写头回调触发的自动回收互斥，避免重复发出相同范围。
  lock_guard l(lock);
  _trim();
}

// 持锁选择可以整批删除且尚未在途的旧对象。
void Journaler::_trim()
{
  // 停机后不再发出新的删除请求。
  if (state == STATE_STOPPING)
    return;

  // 回收会修改对象，要求实例可写。
  ceph_assert(!readonly);
  uint64_t period = layout.get_period();
  // 只采用已提交头中的过期线，防止恢复仍需读取已删除数据。
  uint64_t trim_to = last_committed.expire_pos;
  // 向下对齐，保留含有任何未过期字节的周期。
  trim_to -= trim_to % period;
  ldout(cct, 10) << "trim last_commited head was " << last_committed
	   << ", can trim to " << trim_to
	   << dendl;
  // 尚无完整可删范围或目标已提交时跳过。
  if (trim_to == 0 || trim_to == trimming_pos) {
    ldout(cct, 10) << "trim already trimmed/trimming to "
		   << trimmed_pos << "/" << trimming_pos << dendl;
    return;
  }

  // 上批删除未完成时不并发追加新批，等待后续再次触发。
  if (trimming_pos > trimmed_pos) {
    ldout(cct, 10) << "trim already trimming atm, try again later.  "
      "trimmed/trimming is " << trimmed_pos << "/" << trimming_pos << dendl;
    return;
  }

  // trim
  // 校验删除终点未越过日志和过期线，并且确实向前推进。
  ceph_assert(trim_to <= write_pos);
  ceph_assert(trim_to <= expire_pos);
  ceph_assert(trim_to > trimming_pos);
  ldout(cct, 10) << "trim trimming to " << trim_to
		 << ", trimmed/trimming/expire are "
		 << trimmed_pos << "/" << trimming_pos << "/" << expire_pos
		 << dendl;

  // delete range of objects
  // 这里直接把周期序号当作对象号，默认日志布局的条带数为一。
  uint64_t first = trimming_pos / period;
  // 仅计入从上次目标到新边界之间的完整周期。
  uint64_t num = (trim_to - trimming_pos) / period;
  SnapContext snapc;
  // 把删除结果与本轮目标一同送回完成队列。
  filer.purge_range(ino, &layout, snapc, first, num,
		    ceph::real_clock::now(), 0,
		    wrap_finisher(new C_Trim(this, trim_to)));
  // 此处只记录已请求范围，成功后才推进实际回收位置。
  trimming_pos = trim_to;
}

// 根据对象删除结果确认回收进度。
void Journaler::_finish_trim(int r, uint64_t to)
{
  // 与下一次回收判断串行，避免重复使用正在回收的范围。
  lock_guard l(lock);

  ceph_assert(!readonly);
  ldout(cct, 10) << "_finish_trim trimmed_pos was " << trimmed_pos
	   << ", trimmed/trimming/expire now "
	   << to << "/" << trimming_pos << "/" << expire_pos
	   << dendl;
  // 对象本就不存在也满足删除目标，其余错误不推进位置。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "_finish_trim got " << cpp_strerror(r) << dendl;
    handle_write_error(r);
    return;
  }

  ceph_assert(r >= 0 || r == -ENOENT);

  // 完成目标必须处于已请求范围内且超过上次确认位置。
  ceph_assert(to <= trimming_pos);
  ceph_assert(to > trimmed_pos);
  // 后续写头才能把本次清理进度持久化。
  trimmed_pos = to;
}

// 在实例锁内把首次写错误交给上层的一次性处理器。
void Journaler::handle_write_error(int r)
{
  // lock is locked

  lderr(cct) << "handle_write_error " << cpp_strerror(r) << dendl;
  // 写头、正文、清零和删除失败共用该通知槽。
  if (on_write_error) {
    // 将原始错误排入完成队列后清空槽，防止重复使用。
    on_write_error->complete(r);
    on_write_error = NULL;
    called_write_error = true;
  // 本轮已经上报过错误，后续失败仅记录。
  } else if (called_write_error) {
    /* We don't call error handler more than once, subsequent errors
     * are dropped -- this is okay as long as the error handler does
     * something dramatic like respawn */
    lderr(cct) << __func__ << ": multiple write errors, handler already called"
	       << dendl;
  } else {
    // 从未安装处理器时无法移交故障，直接终止。
    ceph_abort_msg("unhandled write error");
  }
}


/**
 * Test whether the 'read_buf' byte stream has enough data to read
 * an entry
 *
 * sets 'next_envelope_size' to the number of bytes needed to advance (enough
 * to get the next header if header was unavailable, or enough to get the whole
 * next entry if the header was available but the body wasn't).
 */
// 不消费输入，分两步判断前缀与整条记录所需的总字节数。
bool JournalStream::readable(bufferlist &read_buf, uint64_t *need) const
{
  // 调用方必须提供需求量输出，以便扩大预读范围。
  ceph_assert(need != NULL);

  uint32_t entry_size = 0;
  uint64_t entry_sentinel = 0;
  // 使用只读迭代器，实际移除记录留到读取时。
  auto p = read_buf.cbegin();

  // Do we have enough data to decode an entry prefix?
  // 新格式须先收齐标记和长度，旧格式只需长度字段。
  if (format >= JOURNAL_FORMAT_RESILIENT) {
    *need = sizeof(entry_size) + sizeof(entry_sentinel);
  } else {
    *need = sizeof(entry_size);
  }
  // 完整前缀到齐后才可以解码载荷长度。
  if (read_buf.length() >= *need) {
    // 新格式先验证条目起始标记。
    if (format >= JOURNAL_FORMAT_RESILIENT) {
      decode(entry_sentinel, p);
      // 标记错误属于内容损坏，继续补读无法修复。
      if (entry_sentinel != sentinel) {
	throw buffer::malformed_input("Invalid sentinel");
      }
    }

    // 长度字段只计载荷，尚需加上封装开销。
    decode(entry_size, p);
  } else {
    // 前缀不足时保留刚算出的前缀需求。
    return false;
  }

  // Do we have enough data to decode an entry prefix, payload and suffix?
  // 新格式还要为载荷后的起点指针留足字节。
  if (format >= JOURNAL_FORMAT_RESILIENT) {
    *need = JOURNAL_ENVELOPE_RESILIENT + entry_size;
  } else {
    // 旧格式的总需求只增加四字节长度字段。
    *need = JOURNAL_ENVELOPE_LEGACY + entry_size;
  }
  // 缓冲可能包含多条记录，只需第一条完整即可读取。
  if (read_buf.length() >= *need) {
    return true;  // No more bytes needed
  }

  return false;
}


/**
 * Consume one entry from a journal byte stream 'from', splicing a
 * serialized LogEvent blob into 'entry'.
 *
 * 'entry' must be non null and point to an empty bufferlist.
 *
 * 'from' must contain sufficient valid data (i.e. readable is true).
 *
 * 'start_ptr' will be set to the entry's start pointer, if the collection
 * format provides it.  It may not be null.
 *
 * @returns The number of bytes consumed from the `from` byte stream.  Note
 *          that this is not equal to the length of `entry`, which contains
 *          the inner serialized LogEvent and not the envelope.
 */
// 从已验证的字节流中拆出一条载荷并返回完整消费量。
size_t JournalStream::read(bufferlist &from, bufferlist *entry,
			   uint64_t *start_ptr)
{
  // 起点输出不可省略，载荷缓冲必须为空，避免混入旧内容。
  ceph_assert(start_ptr != NULL);
  ceph_assert(entry != NULL);
  ceph_assert(entry->length() == 0);

  uint32_t entry_size = 0;

  // Consume envelope prefix: entry_size and entry_sentinel
  auto from_ptr = from.cbegin();
  // 新格式先跨过已由可读性检查核验的标记。
  if (format >= JOURNAL_FORMAT_RESILIENT) {
    uint64_t entry_sentinel = 0;
    decode(entry_sentinel, from_ptr);
    // Assertion instead of clean check because of precondition of this
    // fn is that readable() already passed
    ceph_assert(entry_sentinel == sentinel);
  }
  // 两种格式都以同一长度字段界定内部载荷。
  decode(entry_size, from_ptr);

  // Read out the payload
  // 仅复制载荷范围，上层可以直接解码事件。
  from_ptr.copy(entry_size, *entry);

  // Consume the envelope suffix (start_ptr)
  // 新格式在载荷后取回起始偏移，供日志读游标核对。
  if (format >= JOURNAL_FORMAT_RESILIENT) {
    decode(*start_ptr, from_ptr);
  } else {
    // 旧格式没有反向指针，用零填充输出。
    *start_ptr = 0;
  }

  // Trim the input buffer to discard the bytes we have consumed
  // 截去包含头尾的整个条目，后续字节留给下一次读取。
  from.splice(0, from_ptr.get_off());

  // 返回迭代器走过的总字节数，供调用方推进逻辑位置。
  return from_ptr.get_off();
}


/**
 * Append one entry
 */
// 按当前格式把载荷追加到输出流，接管输入缓冲。
size_t JournalStream::write(bufferlist &entry, bufferlist *to,
			    uint64_t const &start_ptr)
{
  ceph_assert(to != NULL);

  // 移交载荷前先保留其长度，长度字段不包含封装本身。
  uint32_t const entry_size = entry.length();
  // 新格式先写固定标记，使读取端能识别条目起点。
  if (format >= JOURNAL_FORMAT_RESILIENT) {
    encode(sentinel, *to);
  }
  // 将长度紧放在载荷之前，两种格式在此处一致。
  encode(entry_size, *to);
  // 转移载荷缓冲后调用方的输入已被消耗。
  to->claim_append(entry);
  // 新格式把追加前的逻辑位置放在末尾供回读验证。
  if (format >= JOURNAL_FORMAT_RESILIENT) {
    encode(start_ptr, *to);
  }

  // 返回值包含实际写出的封装，供写尾与限流记账使用。
  if (format >= JOURNAL_FORMAT_RESILIENT) {
    return JOURNAL_ENVELOPE_RESILIENT + entry_size;
  } else {
    return JOURNAL_ENVELOPE_LEGACY + entry_size;
  }
}

/**
 * set write error callback
 *
 * Set a callback/context to trigger if we get a write error from
 * the objecter.  This may be from an explicit request (e.g., flush)
 * or something async the journaler did on its own (e.g., journal
 * header update).
 *
 * It is only used once; if the caller continues to use the
 * Journaler and wants to hear about errors, it needs to reset the
 * error_handler.
 *
 * @param c callback/context to trigger on error
 */
// 安装一次性写错误通知，允许旧通知消费后重新登记。
void Journaler::set_write_error_handler(Context *c) {
  // 与错误上报共用锁，避免覆盖尚未使用的回调。
  lock_guard l(lock);
  ceph_assert(!on_write_error);
  // 通过完成队列执行上层故障处置。
  on_write_error = wrap_finisher(c);
  // 重新登记后首个写错误可以再次触发通知。
  called_write_error = false;
}


/**
 * Wrap a context in a C_OnFinisher, if it is non-NULL
 *
 * Utility function to avoid lots of error-prone and verbose
 * NULL checking on contexts passed in.
 */
// 将非空回调包装为只负责向指定完成队列移交工作的上下文。
C_OnFinisher *Journaler::wrap_finisher(Context *c)
{
  // 包装器接管回调，完成时把结果与回调一起入队。
  if (c != NULL) {
    return new C_OnFinisher(c, finisher);
  } else {
    // 没有回调时保留空指针语义。
    return NULL;
  }
}

// 标记停止并唤醒读、恢复及安全提交等待者。
void Journaler::shutdown()
{
  // 持锁接管等待队列，使迟到的完成路径不能重复通知。
  lock_guard l(lock);

  ldout(cct, 1) << __func__ << dendl;

  // 先阻止新预读和刷写，再清除可读标志。
  state = STATE_STOPPING;
  readable = false;

  // Kick out anyone reading from journal
  // 同步读者通过查询错误得知需要退出等待。
  error = -EAGAIN;
  // 摘下唯一的异步读等待者并返回可重试错误。
  if (on_readable) {
    C_OnFinisher *f = on_readable;
    on_readable = 0;
    f->complete(-EAGAIN);
  }

  list<Context*> ls;
  // 已排队的恢复调用统一收到关闭错误，区别于停机后新发起的恢复。
  ls.swap(waitfor_recover);
  finish_contexts(cct, ls, -ESHUTDOWN);

  std::map<uint64_t, std::list<Context*> >::iterator i;
  // 逐个字节目标结束安全等待，内部重读回调也会遇到停止状态。
  for (i = waitfor_safe.begin(); i != waitfor_safe.end(); ++i) {
    finish_contexts(cct, i->second, -EAGAIN);
  }
  // 清空已通知的分组，此处未排空在途对象请求或预清零等待队列。
  waitfor_safe.clear();
}

// 同步等待完整条目、日志末端或读错误，返回后由调用方分辨原因。
void Journaler::check_isreadable()
{
  // 使用可释放的锁，让异步读完成路径有机会更新状态。
  std::unique_lock l(lock);
  // 每轮检查都会尝试预读，仅在仍有未读范围且无错误时等待。
  while (!_is_readable() &&
      read_pos < write_pos &&
      !error) {
    // 栈上条件对象存活到本轮完成通知到达。
    C_SaferCond readable_waiter;
    // 在放锁前登记等待者，防止丢失刚好到达的读完成。
    _wait_for_readable(&readable_waiter);
    // 等待期间让出日志锁，完成回调才能合并缓冲并唤醒本线程。
    l.unlock();
    readable_waiter.wait();
    // 醒来后重新持锁检查，因为通知也可能意味着残尾已被丢弃。
    l.lock();
  }
  return ;
}
