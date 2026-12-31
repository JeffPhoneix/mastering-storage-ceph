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

/* Journaler
 *
 * This class stripes a serial log over objects on the store.  Four
 * logical pointers:
 *
 *  write_pos - where we're writing new entries
 *  unused_field - where we're reading old entires
 *  expire_pos - what is deemed "old" by user
 *  trimmed_pos - where we're expiring old items
 *
 *  trimmed_pos <= expire_pos <= unused_field <= write_pos.
 *
 * Often, unused_field <= write_pos (as with MDS log).  During
 * recovery, write_pos is undefined until the end of the log is
 * discovered.
 *
 * A "head" struct at the beginning of the log is used to store
 * metadata at regular intervals.  The basic invariants include:
 *
 *   head.unused_field <= unused_field -- the head may "lag", since
 *                                        it's updated lazily.
 *   head.write_pos  <= write_pos
 *   head.expire_pos <= expire_pos
 *   head.trimmed_pos   <= trimmed_pos
 *
 * More significantly,
 *
 *   head.expire_pos >= trimmed_pos -- this ensures we can find the
 *                                     "beginning" of the log as last
 *                                     recorded, before it is trimmed.
 *                                     trimming will block until a
 *                                     sufficiently current expire_pos
 *                                     is committed.
 *
 * To recover log state, we simply start at the last write_pos in the
 * head, and probe the object sequence sizes until we read the end.
 *
 * Head struct is stored in the first object.  Actual journal starts
 * after layout.period() bytes.
 *
 */

#ifndef CEPH_JOURNALER_H
#define CEPH_JOURNALER_H

#include <list>
#include <map>

#include "Filer.h"

#include "common/Throttle.h"
#include "include/common_fwd.h"

class Context;
class Objecter;
class Finisher;
class C_OnFinisher;

// 磁盘头用一个字节标识条目封装格式。
typedef __u8 stream_format_t;

// Legacy envelope is leading uint32_t size
// 这些编号随日志持久化，解码时按原格式解释每条记录。
enum StreamFormat {
    // 旧格式在载荷前只保存四字节长度。
    JOURNAL_FORMAT_LEGACY = 0,
    // 新格式增加起始标记和指回本条起点的尾字段。
    JOURNAL_FORMAT_RESILIENT = 1,
    // Insert new formats here, before COUNT
    // 计数值用于推导支持上限，不能作为实际格式写入。
    JOURNAL_FORMAT_COUNT
};

// Highest journal format version that we support
// 支持上限随枚举末尾新增的格式一起变化。
#define JOURNAL_FORMAT_MAX (JOURNAL_FORMAT_COUNT - 1)

// Legacy envelope is leading uint32_t size
// 旧格式每条记录固定增加四字节。
#define JOURNAL_ENVELOPE_LEGACY (sizeof(uint32_t))

// Resilient envelope is leading uint64_t sentinel, uint32_t size,
// trailing uint64_t start_ptr
// 新格式的固定开销为二十字节，另加实际载荷长度。
#define JOURNAL_ENVELOPE_RESILIENT (sizeof(uint32_t) + sizeof(uint64_t) + \
				    sizeof(uint64_t))

/**
 * Represents a collection of entries serialized in a byte stream.
 *
 * Each entry consists of:
 *  - a blob (used by the next level up as a serialized LogEvent)
 *  - a uint64_t (used by the next level up as a pointer to the start
 *    of the entry in the collection bytestream)
 */
// 管理条目的字节封装，内部事件内容由日志使用者解释。
class JournalStream
{
  // 控制读写两端是否包含标记和尾部起点。
  stream_format_t format;

  public:
  // 构造时可暂用占位值，实际读写前由创建或恢复路径确定。
  JournalStream(stream_format_t format_) : format(format_) {}

  // 切换后续条目的解析和编码规则，不改动已有字节。
  void set_format(stream_format_t format_) {format = format_;}

  // 不移走数据，需求量从条目起点算起，标记损坏会抛出异常。
  bool readable(bufferlist &bl, uint64_t *need) const;
  // 从可读输入取出载荷到空缓冲，返回包括封装的消费字节数。
  size_t read(bufferlist &from, bufferlist *to, uint64_t *start_ptr);
  // 接管输入载荷，新格式还会记录调用方给出的逻辑起点。
  size_t write(bufferlist &entry, bufferlist *to, uint64_t const &start_ptr);
  // 为缓冲限流和条目长度估算提供固定开销。
  size_t get_envelope_size() const {
     // 增强格式需要计入前置标记和后置起点。
     if (format >= JOURNAL_FORMAT_RESILIENT) {
       return JOURNAL_ENVELOPE_RESILIENT;
     } else {
       // 旧条目只有长度前缀。
       return JOURNAL_ENVELOPE_LEGACY;
     }
  }

  // A magic number for the start of journal entries, so that we can
  // identify them in damaged journals.
  // 固定标记用于识别记录边界，不校验载荷内容。
  static constexpr uint64_t sentinel = 0x3141592653589793;
};


// 为元数据日志和清理队列提供按文件偏移读写的条带化记录流。
class Journaler {
public:
  // this goes at the head of the log "file".
  // 持久化头保留恢复所需的边界、条带布局和记录格式。
  class Header {
    public:
    // 已确认删除的前缀末端，单位为逻辑字节。
    uint64_t trimmed_pos;
    // 上层允许丢弃的前缀末端，也是首次恢复的读取起点。
    uint64_t expire_pos;
    // 兼容旧头保留的槽，写头时填入过期位置。
    uint64_t unused_field;
    // 生成头时已安全提交的条目末端，可能早于真实数据尾。
    uint64_t write_pos;
    // 用于首次恢复时核对调用方预期的文件系统标识。
    std::string magic;
    // 从逻辑位置换算对象号和对象内偏移所需的布局。
    file_layout_t layout; //< The mapping from byte stream offsets
			     //  to RADOS objects
    // 指定条目封装方式，独立于头自身的结构版本。
    stream_format_t stream_format; //< The encoding of LogEvents
				   //  within the journal byte stream

    // 初始位置为零，条目格式在创建或解码时补齐。
    Header(const char *m="") :
      trimmed_pos(0), expire_pos(0), unused_field(0), write_pos(0), magic(m),
      stream_format(-1) {
    }

    // 按固定字段顺序写出第二版头，保留旧布局编码。
    void encode(bufferlist &bl) const {
      ENCODE_START(2, 2, bl);
      // 先写识别标记，再按历史顺序写四个位置槽。
      encode(magic, bl);
      encode(trimmed_pos, bl);
      encode(expire_pos, bl);
      encode(unused_field, bl);
      encode(write_pos, bl);
      // 布局使用兼容编码，条目格式另占一个字段。
      encode(layout, bl, 0);  // encode in legacy format
      encode(stream_format, bl);
      ENCODE_FINISH(bl);
    }
    // 按头版本恢复位置和布局，为旧头补上缺失的格式。
    void decode(bufferlist::const_iterator &bl) {
      // 兼容没有新版长度封装的历史头。
      DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
      // 必须按编码顺序消费全部位置槽，包括已停用字段。
      decode(magic, bl);
      decode(trimmed_pos, bl);
      decode(expire_pos, bl);
      decode(unused_field, bl);
      decode(write_pos, bl);
      // 恢复条带布局后才到版本相关字段。
      decode(layout, bl);
      // 第二版起头中显式记录条目格式。
      if (struct_v > 1) {
	decode(stream_format, bl);
      } else {
	// 更早的头按只有长度前缀的格式读取。
	stream_format = JOURNAL_FORMAT_LEGACY;
      }
      DECODE_FINISH(bl);
    }

    void dump(Formatter *f) const {
      f->open_object_section("journal_header");
      {
	f->dump_string("magic", magic);
	f->dump_unsigned("write_pos", write_pos);
	f->dump_unsigned("expire_pos", expire_pos);
	f->dump_unsigned("trimmed_pos", trimmed_pos);
	f->dump_unsigned("stream_format", stream_format);
	f->dump_object("layout", layout);
      }
      f->close_section(); // journal_header
    }

    void print(std::ostream& os) const {
      os << std::hex
         << "Journaler::Header"
            "(t=" << trimmed_pos
         << " e=" << expire_pos
         << " w=" << write_pos
         << ")"
         << std::dec;
    }

    static std::list<Header> generate_test_instances()
    {
      std::list<Header> ls;

      ls.push_back(Header());

      ls.push_back(Header());
      ls.back().trimmed_pos = 1;
      ls.back().expire_pos = 2;
      ls.back().unused_field = 3;
      ls.back().write_pos = 4;
      ls.back().magic = "magique";

      ls.push_back(Header());
      ls.back().stream_format = JOURNAL_FORMAT_RESILIENT;

      return ls;
    }
  };
  // 为头提供通用编码接口，供读写头路径使用。
  WRITE_CLASS_ENCODER(Header)

  // 返回日志当前使用的条目格式，此查询不自行加锁。
  uint32_t get_stream_format() const {
    return stream_format;
  }

private:
  // me
  // 最近确认或读回的头快照，回收以其中的过期位置为上限。
  Header last_committed;
  // 借用对象层的运行上下文读取预读、清零和写头配置。
  CephContext *cct;
  // 实例锁协调各位置、缓冲和等待队列与异步完成之间的变化。
  mutable ceph::mutex lock;
  // 区分日志实例，并参与实例锁命名。
  const std::string name;
  // 普通临界区退出时自动释放实例锁。
  typedef std::lock_guard<ceph::mutex> lock_guard;
  // 等待缓冲额度或读通知时允许临时让出实例锁。
  typedef std::unique_lock<ceph::mutex> unique_lock;
  // 借用上层的完成队列，将对象回调与日志持锁处理分开。
  Finisher *finisher;
  // 最近准备写出的头，可能尚未收到提交确认。
  Header last_written;
  // 日志文件编号，和对象序号共同确定对象名。
  inodeno_t ino;
  // 头对象所在池，安装正文布局时必须匹配。
  int64_t pg_pool;
  // 本实例的写入模式约束，不承担客户端权限校验。
  bool readonly;
  // 正文条带映射，周期字节数等于对象大小乘条带数。
  file_layout_t layout;
  // 用于查询和写头的格式值，创建及首次恢复时同步给封装器。
  uint32_t stream_format;
  // 按日志格式识别完整记录并拆装载荷。
  JournalStream journal_stream;

  // 借用调用方提供的预期标识，首次读头时比较内容。
  const char *magic;
  // 直接读写零号头对象，并为文件操作提供对象请求通道。
  Objecter *objecter;
  // 把正文逻辑范围映射到对象，另负责探尾和批量删除。
  Filer filer;

  // 可选的上层性能计数器，缺省时跳过延迟统计。
  PerfCounters *logger;
  // 在该计数器中累计正文提交延迟所用的键。
  int logger_key_lat;

  // 延迟事件触发后重新进入日志的刷写路径。
  class C_DelayFlush;
  // 指向待处理的延迟事件，空值表示未登记。
  C_DelayFlush *delay_flush_event;
  /*
   * Do a flush as a result of a C_DelayFlush context.
   */
  // 消费延迟事件后按此刻的缓冲状态尝试发写。
  void _do_delayed_flush()
  {
    // 只有登记过事件才允许从该入口触发。
    ceph_assert(delay_flush_event != NULL);
    // 在实例锁内清空登记并与普通刷写串行执行。
    lock_guard l(lock);
    delay_flush_event = NULL;
    // 使用默认长度尝试发出全部待写字节。
    _do_flush();
  }

  // my state
  // 尚未创建或启动恢复，可以发起首次头读取。
  static const int STATE_UNDEF = 0;
  // 首次读头在途，后续恢复调用共用这次结果。
  static const int STATE_READHEAD = 1;
  // 已安装头中布局，正在探测实际数据末端。
  static const int STATE_PROBING = 2;
  // 创建或恢复已就绪，能否写入另由只读标志决定。
  static const int STATE_ACTIVE = 3;
  // 正在刷新已有头，保留当前读游标。
  static const int STATE_REREADHEAD = 4;
  // 重读完成后继续查找头外的日志字节。
  static const int STATE_REPROBING = 5;
  // 关闭已接管等待者，读写路径据此停止发起新工作。
  static const int STATE_STOPPING = 6;

  // 记录当前恢复或关闭阶段，由实例锁协调回调转换。
  int state;
  // 供读者查询的错误码，零表示未记录错误，写失败另走回调。
  int error;

  // 持锁写出当前安全快照，可选回调在头提交后通知。
  void _write_head(Context *oncommit=NULL);
  // 持锁登记当前写尾的安全等待，不主动刷新缓冲。
  void _wait_for_flush(Context *onsafe);
  // 持锁检查已提交头能否授权下一批完整周期的删除。
  void _trim();

  // header
  // 上次发起头写入的实时时钟时间，用于计算更新间隔。
  ceph::real_time last_wrote_head;
  // 核验本次快照未倒退，成功后更新回收依据。
  void _finish_write_head(int r, Header &wrote, C_OnFinisher *oncommit);
  // 持有本次头快照和可选上层通知。
  class C_WriteHead;
  friend class C_WriteHead;

  // 持锁启动重读，调用方须避免其他操作与之重叠。
  void _reread_head(Context *onfinish);
  // 持锁核对布局池号并按周期换算预读字节数。
  void _set_layout(file_layout_t const *l);
  // 合并在首次恢复上的回调，由探尾、提前结束或关闭路径摘取。
  std::list<Context*> waitfor_recover;
  // 将零号对象读到调用方提供的异步缓冲。
  void _read_head(Context *on_finish, bufferlist *bl);
  // 首次读头完成后校验边界并选择是否继续探尾。
  void _finish_read_head(int r, bufferlist& bl);
  // 用重读结果更新写侧和回收位置，保留读游标。
  void _finish_reread_head(int r, bufferlist& bl, Context *finish);
  // 从当前写尾正向探测，结果写入回调持有的末端槽。
  void _probe(Context *finish, uint64_t *end);
  // 初次探尾成功才发布实际末端并激活日志。
  void _finish_probe_end(int r, uint64_t end);
  // 为一次已完成的重读接续探尾。
  void _reprobe(C_OnFinisher *onfinish);
  // 同步重探位置并把探测返回码交给发起者。
  void _finish_reprobe(int r, uint64_t end, C_OnFinisher *onfinish);
  // 沿用重读完成路径的锁，判断是否继续探测。
  void _finish_reread_head_and_probe(int r, C_OnFinisher *onfinish);
  // 首次读取的头字节随回调保存。
  class C_ReadHead;
  friend class C_ReadHead;
  // 为首次恢复保存探测输出。
  class C_ProbeEnd;
  friend class C_ProbeEnd;
  // 为单独重读保留数据和后续动作。
  class C_RereadHead;
  friend class C_RereadHead;
  // 为再探尾保存结果及最终通知。
  class C_ReProbe;
  friend class C_ReProbe;
  // 在同一临界区内衔接重读和探尾。
  class C_RereadHeadProbe;
  friend class C_RereadHeadProbe;

  // writer
  // 已发预清零请求覆盖到的逻辑字节末端。
  uint64_t prezeroing_pos;
  // 已连续清理的末端，存在乱序缺口时会落后于已发位置。
  uint64_t prezero_pos; ///< we zero journal space ahead of write_pos to
			//   avoid problems with tail probing
  // 下一条记录的逻辑起点，包含尚未发出的缓存字节。
  uint64_t write_pos; ///< logical write position, where next entry
		      //   will go
  // 已发正文写请求的末端，也是待发缓冲的起点。
  uint64_t flush_pos; ///< where we will flush. if
		      ///  write_pos>flush_pos, we're buffering writes.
  // 可供等待者和头快照采用的安全字节边界。
  uint64_t safe_pos; ///< what has been committed safely to disk.

  // 在途批次全部完成后可确认的完整记录边界，部分发写时可能保守滞后。
  uint64_t next_safe_pos; /// start position of the first entry that isn't
			  /// being fully flushed. If we don't flush any
			  // partial entry, it's equal to flush_pos.

  // 保存从提交位置到逻辑写尾之间的封装字节。
  bufferlist write_buf; ///< write buffer.  flush_pos +
			///  write_buf.length() == write_pos.

  // protect write_buf from bufferlist _len overflow 
  // 按待发字节占用额度，移交给文件层时释放。
  Throttle write_buf_throttle;

  // 因预清零不足而推迟的刷写目标，超过已发位置才需重试。
  uint64_t waiting_for_zero_pos;
  // 已完成但尚未接上连续前缀的清零字节区间。
  interval_set<uint64_t> pending_zero;  // non-contig bits we've zeroed
  // 等待连续清零进度追平全部已发区间的回调。
  std::list<Context*> waitfor_prezero;

  // 按批次起始偏移排序，值为发出该批前的完整条目边界。
  std::map<uint64_t, uint64_t> pending_safe; // flush_pos -> safe_pos
  // when safe through given offset
  // 按条目末端分组保存安全通知和内部读取重试回调。
  std::map<uint64_t, std::list<Context*> > waitfor_safe;

  // 持锁尝试发写并检查头更新间隔，空缓冲分支直接通知。
  void _flush(C_OnFinisher *onsafe);
  // 最多提交指定字节数，零表示尝试全部，实际长度受清零进度限制。
  void _do_flush(unsigned amount=0);
  // 按批次起点消除在途记录，并唤醒安全位置已覆盖的等待者。
  void _finish_flush(int r, uint64_t start, ceph::real_time stamp);
  // 跨越异步提交保存起点和计时信息。
  class C_Flush;
  friend class C_Flush;

  // reader
  // 下一条待消费记录的逻辑字节起点。
  uint64_t read_pos;      // logical read position, where next entry starts.
  // 已发出的读取请求覆盖的末端，包含尚未返回的部分。
  uint64_t requested_pos; // what we've requested from OSD.
  // 已按序接收的末端，后面的乱序结果仍在暂存区。
  uint64_t received_pos;  // what we've received from OSD.
  // read buffer.  unused_field + read_buf.length() == prefetch_pos.
  // 连续未消费字节位于读游标和接收末端之间。
  bufferlist read_buf;

  // 以逻辑起点索引已返回的数据段，等前方缺口补齐后再拼接。
  std::map<uint64_t,bufferlist> prefetch_buf;

  // 常规预读窗口字节数，由条带周期乘配置周期数得到。
  uint64_t fetch_len;     // how much to read at a time
  // 下次预读大条目所需的临时窗口，零表示使用常规值。
  uint64_t temp_fetch_len;

  // for wait_for_readable()
  // 唯一的可读等待者，也会因读到末端、出错或关闭而收到通知。
  C_OnFinisher *on_readable;
  // 写入类操作共用的一次性错误通知。
  C_OnFinisher *on_write_error;
  // 区分错误已上报和从未安装处理器两种空槽状态。
  bool called_write_error;

  // read completion callback
  // 检查本段长度和错误，再按偏移暂存读取结果。
  void _finish_read(int r, uint64_t offset, uint64_t length, bufferlist &bl);
  // 这里只声明重试完成接口，当前内部回调直接调用预读入口。
  void _finish_retry_read(int r);
  // 合并与接收末端相接的数据，并重新判断条目是否完整。
  void _assimilate_prefetch();
  // 将读取限制在安全位置以内并按布局周期拆分。
  void _issue_read(uint64_t len); // read some more
  // 从读游标算出窗口，按需推动写入和补读。
  void _prefetch(); // maybe read ahead
  // 为每段读取保存预期范围和输出字节。
  class C_Read;
  friend class C_Read;
  // 在安全等待队列中持锁重新尝试预读。
  class C_RetryRead;
  friend class C_RetryRead;

  // trimmer
  // 上层声明不再需要的前缀末端，须写头确认后才能据此回收。
  uint64_t expire_pos;    // what we're allowed to trim to
  // 已提交删除请求的末端，超过实际清理位置表示仍在途。
  uint64_t trimming_pos;      // what we've requested to trim through
  // 已确认删除的逻辑字节末端。
  uint64_t trimmed_pos;   // what has been trimmed

  // 缓存下一条记录是否完整，收到数据或消费记录后重新判断。
  bool readable;

  // 成功或对象已不存在时才推进实际清理位置。
  void _finish_trim(int r, uint64_t to);
  // 保存本轮删除目标直到对象请求结束。
  class C_Trim;
  friend class C_Trim;

  // 从已发位置开始按周期补充预清零请求。
  void _issue_prezero();
  // 合并已完成的清零区间，并续发先前受阻的正文。
  void _finish_prezero(int r, uint64_t from, uint64_t len);
  // 允许外部回调以原始字节范围进入清零收尾路径。
  friend struct C_Journaler_Prezero;

  // only init_headers when following or first reading off-disk
  // 用同一份读回的头建立两份快照的共同起点。
  void init_headers(Header& h) {
    // 仅在只读跟随或读头阶段允许整体替换快照。
    ceph_assert(readonly ||
	   state == STATE_READHEAD ||
	   state == STATE_REREADHEAD);
    // 此时没有需要区分的本地头提交进度。
    last_written = last_committed = h;
  }

  /**
   * handle a write error
   *
   * called when we get an objecter error on a write.
   *
   * @param r error code
   */
  // 持锁上报一次写失败，首次出错而未安装处理器会终止进程。
  void handle_write_error(int r);

  // 判断首条是否完整，可能扩大预读窗口或丢弃尾部残片。
  bool _have_next_entry();

  // 正文删除成功后接续删除头，否则保留头并上报错误。
  void _finish_erase(int data_result, C_OnFinisher *completion);
  // 保存两阶段擦除的最终通知。
  class C_EraseFinish;
  friend class C_EraseFinish;

  // 将非空回调移交完成队列，空指针保持为空。
  C_OnFinisher *wrap_finisher(Context *c);

  // 正文写和头写传给对象层的缓存访问提示位。
  uint32_t write_iohint; // the fadvise flags for write op, see
			 // CEPH_OSD_OP_FADIVSE_*

public:
  // 构造只读实例，调用方提供日志身份、对象通道、统计项和完成队列。
  Journaler(const std::string &name_, inodeno_t ino_, int64_t pool,
	    const char *mag, Objecter *obj, PerfCounters *l, int lkey, Finisher *f);

  /* reset
   *
   * NOTE: we assume the caller knows/has ensured that any objects in
   * our sequence do not exist.. e.g. after a MKFS.  this is _not_ an
   * "erase" method.
   */
  // 在调用方已保证没有旧对象时复位内存位置，不发出删除操作。
  void reset() {
    // 复位仅适用于活动实例，持锁避免位置更新交错。
    lock_guard l(lock);
    ceph_assert(state == STATE_ACTIVE);

    // 重新关闭写入口并撤下事件指针，调用方须先协调未完成的工作。
    readonly = true;
    delay_flush_event = NULL;
    // 回到可启动首次恢复的状态并清除读错误。
    state = STATE_UNDEF;
    error = 0;
    // 清空已发和已完成的预清零边界。
    prezeroing_pos = 0;
    prezero_pos = 0;
    // 同步归零逻辑写尾、提交位置和完整记录边界。
    write_pos = 0;
    flush_pos = 0;
    safe_pos = 0;
    next_safe_pos = 0;
    // 一并复位读游标、请求和连续接收进度。
    read_pos = 0;
    requested_pos = 0;
    received_pos = 0;
    // 后续安装布局时重新计算窗口，当前不得留有读等待者。
    fetch_len = 0;
    ceph_assert(!on_readable);
    // 清除过期和回收进度以及先前受阻的刷写目标。
    expire_pos = 0;
    trimming_pos = 0;
    trimmed_pos = 0;
    waiting_for_zero_pos = 0;
  }

  // Asynchronous operations
  // =======================
  // 使用已有副本替代本日志时，先删正文再删头。
  void erase(Context *completion);
  // 在可写实例中建立空日志，调用方另行提交头对象。
  void create(file_layout_t *layout, stream_format_t const sf);
  // 合并首次恢复请求，读头后按需探尾，调用方应提供完成回调。
  void recover(Context *onfinish);
  // 刷新活动日志的头位置，调用方须避免并发操作。
  void reread_head(Context *onfinish);
  // 重读头后继续探尾，最终通知涵盖两个阶段。
  void reread_head_and_probe(Context *onfinish);
  // 提交当前安全位置和回收进度，允许省略成功通知。
  void write_head(Context *onsave=0);
  // 等待调用时写尾达到安全位置，调用方另行推动刷写。
  void wait_for_flush(Context *onsafe = 0);
  // 尝试发出正文，缓冲已空时即使仍有在途写也会通知成功。
  void flush(Context *onsafe = 0);
  // 登记唯一读等待者，先由可读性查询驱动预读。
  void wait_for_readable(Context *onfinish);
  // 调用者持有实例锁时使用，登记前复查是否已可读。
  void _wait_for_readable(Context *onfinish);
  // 无锁查看读等待槽是否占用，不与后续登记构成原子操作。
  bool have_waiter() const;
  // 等待已发预清零区间全部连续完成，回调必须有效。
  void wait_for_prezero(Context *onfinish);

  // Synchronous setters
  // ===================
  // 同步安装与构造时池号一致的布局并更新预读窗口。
  void set_layout(file_layout_t const *l);
  // 将实例切回只读，调用方需协调仍在途的写请求。
  void set_readonly();
  // 开放本实例的写入路径，外部写入资格由调用方保证。
  void set_writeable();
  // 将给定字节位置视为已提交写尾，适用于无待处理写入时重新定位。
  void set_write_pos(uint64_t p) {
    // 在同一临界区移动写侧和清零位置，不发起实际对象操作。
    lock_guard l(lock);
    prezeroing_pos = prezero_pos = write_pos = flush_pos = safe_pos = next_safe_pos = p;
  }
  // 重新定位下一条记录的读取起点并丢弃旧的连续缓冲。
  void set_read_pos(uint64_t p) {
    // 与读取完成互斥，防止旧请求返回后拼入新位置。
    lock_guard l(lock);
    // we can't cope w/ in-progress read right now.
    // 请求和接收末端必须重合，此处不能取消在途读取。
    ceph_assert(requested_pos == received_pos);
    // 从新位置重新发读，原有连续数据不再适用。
    read_pos = requested_pos = received_pos = p;
    read_buf.clear();
  }
  // 移交载荷并返回包含封装的逻辑末端，安全完成需另行等待。
  uint64_t append_entry(bufferlist& bl);
  // 更新上层允许过期的字节边界，尚需提交头才可回收。
  void set_expire_pos(uint64_t ep) {
      // 与写头快照互斥，避免同一快照混用两次更新。
      lock_guard l(lock);
      expire_pos = ep;
  }
  // 直接设置清理基线，调用方须保证对应范围已经处理。
  void set_trimmed_pos(uint64_t p) {
      // 同时对齐已请求与已确认边界，不提交对象删除。
      lock_guard l(lock);
      trimming_pos = trimmed_pos = p;
  }

  // 持锁比较实时时钟与上次发起写头的时间。
  bool _write_head_needed();
  // 对外查询写头间隔是否已经超过配置秒数。
  bool write_head_needed() {
    // 与更新时间戳的写头路径串行取值。
    lock_guard l(lock);
    return _write_head_needed();
  }


  // 依据已提交头的过期位置尝试按整周期回收。
  void trim();
  // 在写尾前方补发预清零请求，清除可能干扰探尾的旧数据。
  void trim_tail() {
    // 持锁读取当前写尾和已发清零位置。
    lock_guard l(lock);

    // 该操作可能删除对象，仅允许可写实例调用。
    ceph_assert(!readonly);
    // 清零异步执行，等待完成另用预清零等待接口。
    _issue_prezero();
  }

  // 登记一次性写失败通知，同一时间只能有一个处理器。
  void set_write_error_handler(Context *c);

  // 设置后续正文和头写入的对象层提示，调用方负责协调无锁更新。
  void set_write_iohint(uint32_t iohint_flags) {
    write_iohint = iohint_flags;
  }
  /**
   * Cause any ongoing waits to error out with -EAGAIN, set error
   * to -EAGAIN.
   */
  // 终止读、恢复及安全等待，已登记的恢复回调收到关闭错误。
  void shutdown();
public:

  // Synchronous getters
  // ===================

  // 在锁内复制已确认的头，供上层确定可靠的恢复起点。
  Header get_last_committed() const {
    lock_guard l(lock);
    return last_committed;
  }
  // 复制最近准备写出的头，可能领先于已确认快照。
  Header get_last_written() const {
    lock_guard l(lock);
    return last_written;
  }

  // 持锁取得一整组条带对象覆盖的逻辑字节数。
  uint64_t get_layout_period() const {
    lock_guard l(lock);
    return layout.get_period();
  }
  // 返回当前布局副本，释放实例锁后仍可使用。
  file_layout_t get_layout() const {
    lock_guard l(lock);
    return layout;
  }
  // 查询恢复或创建是否已进入活动阶段，写入还要检查模式。
  bool is_active() const {
    lock_guard l(lock);
    return state == STATE_ACTIVE;
  }
  // 查询是否已启动关闭流程，不能据此推断对象请求均已结束。
  bool is_stopping() const {
    lock_guard l(lock);
    return state == STATE_STOPPING;
  }
  // 返回读路径记录的错误，关闭时为可重试错误。
  int get_error() const {
    lock_guard l(lock);
    return error;
  }
  // 在实例锁下读取当前本地写入限制。
  bool is_readonly() const {
    lock_guard l(lock);
    return readonly;
  }
  // 检查当前是否有完整条目并按需启动预读。
  bool is_readable();
  // 已持锁的查询入口，读错误会阻止进一步预读。
  bool _is_readable();
  // 向空缓冲提取一条载荷，失败时可通过读错误区分损坏与未就绪。
  bool try_read_entry(bufferlist& bl);
  // 返回下一次追加的逻辑偏移，包含尚未提交的数据。
  uint64_t get_write_pos() const {
    lock_guard l(lock);
    return write_pos;
  }
  // 返回已安全确认的条目边界，用于区分追加进度与提交进度。
  uint64_t get_write_safe_pos() const {
    lock_guard l(lock);
    return safe_pos;
  }
  // 返回下一条未消费记录的起点，供重放方标记事件位置。
  uint64_t get_read_pos() const {
    lock_guard l(lock);
    return read_pos;
  }
  // 返回内存中的过期线，可能领先于持久化头。
  uint64_t get_expire_pos() const {
    lock_guard l(lock);
    return expire_pos;
  }
  // 返回已确认清理的末端，不包含在途删除。
  uint64_t get_trimmed_pos() const {
    lock_guard l(lock);
    return trimmed_pos;
  }
  // 在锁内按当前格式取得每条记录额外占用的字节数。
  size_t get_journal_envelope_size() const { 
    lock_guard l(lock);
    return journal_stream.get_envelope_size(); 
  }
  // 同步等到记录完整、读到末端或出错，调用方需复查位置和错误。
  void check_isreadable();
};
// 使外部代码也能按同一格式编解码日志头。
WRITE_CLASS_ENCODER(Journaler::Header)

#endif
