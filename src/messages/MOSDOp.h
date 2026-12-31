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


#ifndef CEPH_MOSDOP_H
#define CEPH_MOSDOP_H

#include <atomic>
#include <cstdint>
#include <ostream>
#include <vector>

#include "MOSDFastDispatchOp.h"
#include "include/buffer.h"
#include "include/ceph_features.h"
#include "include/ceph_fs.h" // for CEPH_MSG_OSD_OP
#include "include/object.h" // for snapid_t
#include "include/rados_encoder.h"
#include "include/utime.h"
#include "common/hobject.h"
#include "osd/osd_types.h" // for osd_reqid_t, spg_t

/*
 * OSD op
 *
 * oid - object id
 * op  - OSD_OP_DELETE, etc.
 *
 */

// 回复构造器从请求中复制对象、操作和本轮发送序号。
class MOSDOpReply;

// 将消息模板和下方供 OSD 使用的具体类型分开。
namespace _mosdop {
// Objecter 和 OSD 可选择不同的操作容器，线上都按下标传输操作头。
template<typename V>
class MOSDOp final : public MOSDFastDispatchOp {
private:
  // 当前请求格式在第八版路由前缀后增加 OpenTelemetry 上下文。
  static constexpr int HEAD_VERSION = 9;
  // 消息头初始声明的兼容版本与下方按连接特性选择的发送版本分开维护。
  static constexpr int COMPAT_VERSION = 3;

private:
  // 客户端实例代号参与构造默认请求标识，用于区分不同实例发出的同号请求。
  uint32_t client_inc = 0;
  // Objecter 准备本次发送时的 OSDMap 代次，供接收方判断映射进度。
  __u32 osdmap_epoch = 0;
  // 读写意图、重试状态及兼容选项随请求一起传递。
  __u32 flags = 0;
  // 修改操作携带的对象时间戳，重发时取自原操作。
  utime_t mtime;
  // Objecter 将递增前的 attempts 发给 OSD，回复要回显同一序号。
  int32_t retry_attempt = -1;   // 0 is first attempt.  -1 if we don't know.

  // 完整对象身份包含池、命名空间、定位键、原始哈希和目标快照。
  hobject_t hobj;
  // 新格式携带映射后的实际分片，旧格式则用 PG 的种子字段传原始哈希。
  spg_t pgid;
  // 保存首段解码停下的位置，第二阶段还要从同一份载荷继续读取。
  ceph::buffer::list::const_iterator p;
  // Decoding flags. Decoding is only needed for messages caught by pipe reader.
  // Transition from true -> false without locks being held
  // Can never see final_decode_needed == false and partial_decode_needed == true
  // 首段读完后才允许快速分发访问路由字段。
  std::atomic<bool> partial_decode_needed;
  // 标志清零表示操作及输入已就绪，原子标志并不能阻止两个线程同时推进游标。
  std::atomic<bool> final_decode_needed;
  //
public:
  // 同一对象上的子操作按请求顺序排列，回复也按相同下标分派结果。
  V ops;
private:
  // 写入所用快照上下文的序号，与目标读取快照分开传输。
  snapid_t snap_seq;
  // 保存该写入上下文包含的快照编号列表。
  std::vector<snapid_t> snaps;

  // 消息保存的特性位供接收端查询，编码函数的同名参数来自本次连接协商。
  uint64_t features;
  // 记录输入是否已经拼入消息数据段，重编路由头时避免重复追加。
  bool bdata_encode;
  // 显式请求标识可保留原请求身份，默认路径只预填实例代号。
  osd_reqid_t reqid; // reqid explicitly set by sender

public:
  // 允许回复直接复制请求私有字段，无需保存指向请求的指针。
  friend MOSDOpReply;

  // 消息头的 tid 用来在 Objecter 会话中查找在途操作。
  ceph_tid_t get_client_tid() { return header.tid; }
  // 单独指定要访问的快照，避免用写快照序号代替它。
  void set_snapid(const snapid_t& s) {
    hobj.snap = s;
  }
  // 复制快照列表，使本次消息独立于调用方后续的上下文更新。
  void set_snaps(const std::vector<snapid_t>& i) {
    snaps = i;
  }
  // 与快照列表配套记录写入时所见的序号。
  void set_snap_seq(const snapid_t& s) { snap_seq = s; }
  // 发送方已有请求身份时覆盖默认值，消息头的 tid 仍独立保留。
  void set_reqid(const osd_reqid_t rid) {
    reqid = rid;
  }
  // 若发送前实际分片改变，调用方还需清掉旧载荷才能重新编码。
  void set_spg(spg_t p) {
    pgid = p;
  }

  // Fields decoded in partial decoding
  // 首段就绪后取消息中的 PG 部分，省略分片号。
  pg_t get_pg() const {
    ceph_assert(!partial_decode_needed);
    return pgid.pgid;
  }
  // 快速分发需要完整分片标识，不能只取池和 PG 编号。
  spg_t get_spg() const override {
    ceph_assert(!partial_decode_needed);
    return pgid;
  }
  // 用未按 PG 数归并的哈希和池号重建原始 PG，供旧版编码使用。
  pg_t get_raw_pg() const {
    ceph_assert(!partial_decode_needed);
    return pg_t(hobj.get_hash(), pgid.pgid.pool());
  }
  // 返回发送方所用映射代次，此时无需拆分子操作数据。
  epoch_t get_map_epoch() const override {
    ceph_assert(!partial_decode_needed);
    return osdmap_epoch;
  }
  // 分发阶段即可检查请求意图，包括是否为重试。
  int get_flags() const {
    ceph_assert(!partial_decode_needed);
    return flags;
  }
  // 从首段构造可用于识别重复请求的标识，无需读取操作列表。
  osd_reqid_t get_reqid() const {
    ceph_assert(!partial_decode_needed);
    // 名称或事务号任一非默认就保留发送方指定的完整身份。
    if (reqid.name != entity_name_t() || reqid.tid != 0) {
      return reqid;
    } else {
      // 完整解码后才能对照正文中的实例代号检查默认身份。
      if (!final_decode_needed)
	ceph_assert(reqid.inc == (int32_t)client_inc);  // decode() should have done this
      // 默认身份由原始来源、首段保存的实例代号和消息头事务号组成。
      return osd_reqid_t(get_orig_source(),
                         reqid.inc,
			 header.tid);
    }
  }

  // Fields decoded in final decoding
  // 读取正文中的实例代号前须完成第二阶段解码。
  int get_client_inc() const {
    ceph_assert(!final_decode_needed);
    return client_inc;
  }
  // 修改时间在路由前缀之后，不能在仅有首段时读取。
  utime_t get_mtime() const {
    ceph_assert(!final_decode_needed);
    return mtime;
  }
  // 从完整对象恢复编码所需的定位信息。
  object_locator_t get_object_locator() const {
    ceph_assert(!final_decode_needed);
    // 没有对象名时显式保留哈希，避免从空名称推算位置。
    if (hobj.oid.name.empty())
      return object_locator_t(hobj.pool, hobj.nspace, hobj.get_hash());
    else
      // 有名称时沿用对象携带的定位键和命名空间。
      return object_locator_t(hobj);
  }
  // 返回消息内的对象名引用，调用方需维持消息存活。
  const object_t& get_oid() const {
    ceph_assert(!final_decode_needed);
    return hobj.oid;
  }
  // 此处不检查解码进度，依赖完整对象身份的调用方须先完成解码。
  const hobject_t &get_hobj() const {
    return hobj;
  }
  // 返回本次访问的快照编号，区别于下面的写入上下文。
  snapid_t get_snapid() const {
    ceph_assert(!final_decode_needed);
    return hobj.snap;
  }
  // 读取写快照序号时，配套列表也应已解码。
  const snapid_t& get_snap_seq() const {
    ceph_assert(!final_decode_needed);
    return snap_seq;
  }
  // 借用消息中的快照列表，避免为每次检查复制全部编号。
  const std::vector<snapid_t> &get_snaps() const {
    ceph_assert(!final_decode_needed);
    return snaps;
  }

  // 发送序号位于新版正文尾部，仅解出路由前缀时仍可能是未知值。
  /**
   * get retry attempt
   *
   * 0 is the first attempt.
   *
   * @return retry attempt, or -1 if we don't know
   */
  int get_retry_attempt() const {
    return retry_attempt;
  }
  // 优先采用消息携带的非零特性位，缺省时经典 OSD 查连接，Crimson 无此回退路径。
  uint64_t get_features() const {
    if (features)
      return features;
#ifdef WITH_CRIMSON
    ceph_abort("In crimson, conn is independently maintained outside Message");
#else
    return get_connection()->get_features();
#endif
  }

  // 收包构造时两段都待读取，不能直接把默认成员当作已解码字段。
  MOSDOp()
    : MOSDFastDispatchOp(CEPH_MSG_OSD_OP, HEAD_VERSION, COMPAT_VERSION),
      partial_decode_needed(true),
      final_decode_needed(true),
      bdata_encode(false) { }
  // Objecter 在会话锁内通过退避和连接检查后才构造消息，暂缓发送不会消耗轮次。
  MOSDOp(int inc, ceph_tid_t tid, const hobject_t& ho, spg_t& _pgid,
	 epoch_t _osdmap_epoch,
	 int _flags, uint64_t feat)
    : MOSDFastDispatchOp(CEPH_MSG_OSD_OP, HEAD_VERSION, COMPAT_VERSION),
      client_inc(inc),
      osdmap_epoch(_osdmap_epoch), flags(_flags), retry_attempt(-1),
      hobj(ho),
      pgid(_pgid),
      // 本地构造的字段可直接访问，无需从载荷反向解码。
      partial_decode_needed(false),
      final_decode_needed(false),
      features(feat),
      bdata_encode(false) {
    // 回复按此事务号查找会话中的操作，发送序号另行设置。
    set_tid(tid);

    // also put the client_inc in reqid.inc, so that get_reqid() can
    // be used before the full message is decoded.
    // 即使未显式指定请求身份，也要让首段携带客户端实例代号。
    reqid.inc = inc;
  }
private:
  // 消息由引用计数路径回收，调用方不直接析构。
  ~MOSDOp() final {}

public:
  // 已有协议时间类型时直接保留修改时间。
  void set_mtime(utime_t mt) { mtime = mt; }
  // 将实时时钟的时间点转成协议时间使用的秒和纳秒。
  void set_mtime(ceph::real_time mt) {
    mtime = ceph::real_clock::to_timespec(mt);
  }

  // ops
  // 简单操作共用范围字段，偏移和长度以字节计，解释取决于操作码。
  void add_simple_op(int o, uint64_t off, uint64_t len) {
    OSDOp osd_op;
    // 操作码决定接收端如何使用后面的范围。
    osd_op.op.op = o;
    osd_op.op.extent.offset = off;
    osd_op.op.extent.length = len;
    // 保留追加顺序，使复合请求与逐项结果的下标一致。
    ops.push_back(osd_op);
  }
  // 局部写由调用方给出字节范围，并把缓冲链交给本消息。
  void write(uint64_t off, uint64_t len, ceph::buffer::list& bl) {
    add_simple_op(CEPH_OSD_OP_WRITE, off, len);
    // 直接接管数据段，调用方不能再依赖原缓冲链的内容。
    data = std::move(bl);
    // 消息头提供数据对齐提示，完整写入偏移仍在操作头中。
    header.data_off = off;
  }
  // 整对象覆盖从零开始，在移交缓冲链之前取其字节数。
  void writefull(ceph::buffer::list& bl) {
    add_simple_op(CEPH_OSD_OP_WRITEFULL, 0, bl.length());
    data = std::move(bl);
    // 整体写的首字节对应对象起点。
    header.data_off = 0;
  }
  // 清零只描述范围，无需传输等长的零字节。
  void zero(uint64_t off, uint64_t len) {
    add_simple_op(CEPH_OSD_OP_ZERO, off, len);
  }
  // 截断用偏移表示新的对象大小，长度字段置零。
  void truncate(uint64_t off) {
    add_simple_op(CEPH_OSD_OP_TRUNCATE, off, 0);
  }
  // 删除作用于整个对象，两个范围字段均不参与定位。
  void remove() {
    add_simple_op(CEPH_OSD_OP_DELETE, 0, 0);
  }

  // 读取只发送所需字节范围，数据由回复携带。
  void read(uint64_t off, uint64_t len) {
    add_simple_op(CEPH_OSD_OP_READ, off, len);
  }
  // 查询对象元数据无需指定数据区间。
  void stat() {
    add_simple_op(CEPH_OSD_OP_STAT, 0, 0);
  }

  // 掩码中任一位命中即为真，不要求全部置位。
  bool has_flag(__u32 flag) const { return flags & flag; };

  // 仅凭首段标志即可判断是否标为重试，无需先取得具体序号。
  bool is_retry_attempt() const { return flags & CEPH_OSD_FLAG_RETRY; }
  // 同步维护重试标志和序号，兼顾只看标志的接收路径。
  void set_retry_attempt(unsigned a) { 
    // 非零序号代表此前已有发送尝试。
    if (a)
      flags |= CEPH_OSD_FLAG_RETRY;
    else
      // 首次发送显式清位，避免继承传入标志中的重试状态。
      flags &= ~CEPH_OSD_FLAG_RETRY;
    // 保存递增前的序号，让 Objecter 可按 attempts 减一核对回复。
    retry_attempt = a;
  }

  // marshalling
  // 按对端能力选择请求布局，子操作输入独立放在数据段。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 更换分片后可能只重编载荷，此时已拼好的数据段可继续使用。
    if( false == bdata_encode ) {
      // 按子操作顺序追加非空输入，并把各自的字节数写入操作头。
      OSDOp::merge_osd_op_vector_in_data(ops, data);
      bdata_encode = true;
    }

    // 对端不支持对象定位器时使用固定头和不带长度前缀的尾部。
    if ((features & CEPH_FEATURE_OBJECTLOCATOR) == 0) {
      // here is the old structure we are encoding to: //
#if 0
struct ceph_osd_request_head {
	ceph_le32 client_inc;              /* client incarnation */
	struct ceph_object_layout layout;  /* pgid */
	ceph_le32 osdmap_epoch;            /* client's osdmap epoch */

	ceph_le32 flags;

	struct ceph_timespec mtime;        /* for mutations only */
	struct ceph_eversion reassert_version; /* if we are replaying op */

	ceph_le32 object_len;     /* length of object name */

	ceph_le64 snapid;         /* snapid to read */
	ceph_le64 snap_seq;       /* writer's snap context */
	ceph_le32 num_snaps;

	ceph_le16 num_ops;
	struct ceph_osd_op ops[];  /* followed by ops[], obj, ticket, snaps */
} __attribute__ ((packed));
#endif
      // 第一版按旧请求头顺序逐字段写入。
      header.version = 1;

      encode(client_inc, payload);

      // 原始 PG 后仍要给旧布局的条带单元字段留位。
      __u32 su = 0;
      encode(get_raw_pg(), payload);
      encode(su, payload);

      // 接收方按固定位置读取映射代次、请求标志和修改时间。
      encode(osdmap_epoch, payload);
      encode(flags, payload);
      encode(mtime, payload);
      // 旧头保留重放版本的位置，这里只写默认值。
      encode(eversion_t(), payload);  // reassert_version

      // 对象名的字节数和快照个数先放在头部，供尾部定长读取。
      __u32 oid_len = hobj.oid.name.length();
      encode(oid_len, payload);
      encode(hobj.snap, payload);
      encode(snap_seq, payload);
      __u32 num_snaps = snaps.size();
      encode(num_snaps, payload);
      
      //::encode(ops, payload);
      // 操作数占十六位，后面逐项写入操作头而不混入数据段。
      __u16 num_ops = ops.size();
      encode(num_ops, payload);
      for (unsigned i = 0; i < ops.size(); i++)
	encode(ops[i].op, payload);

      // 两段长度均已前置，尾部直接连接名称字节和快照编号。
      ceph::encode_nohead(hobj.oid.name, payload);
      ceph::encode_nohead(snaps, payload);
    // 支持定位器但不支持新版排序时，按第六版把实例代号放在最前。
    } else if ((features & CEPH_FEATURE_NEW_OSDOP_ENCODING) == 0) {
      header.version = 6;
      encode(client_inc, payload);
      encode(osdmap_epoch, payload);
      encode(flags, payload);
      encode(mtime, payload);
      encode(eversion_t(), payload); // reassert_version
      // 定位器保存键和命名空间，原始 PG 另带池号和哈希。
      encode(get_object_locator(), payload);
      encode(get_raw_pg(), payload);

      encode(hobj.oid, payload);

      // 第六版在对象名之后按原顺序写子操作头。
      __u16 num_ops = ops.size();
      encode(num_ops, payload);
      for (unsigned i = 0; i < ops.size(); i++)
        encode(ops[i].op, payload);

      // 先传访问目标快照，再传写入所用的快照上下文。
      encode(hobj.snap, payload);
      encode(snap_seq, payload);
      encode(snaps, payload);

      // 尾部补入发送序号和连接特性，供旧布局完整解码。
      encode(retry_attempt, payload);
      encode(features, payload);
      // 只有显式身份才写真实请求标识，默认身份由对端用实例代号重建。
      if (reqid.name != entity_name_t() || reqid.tid != 0) {
	encode(reqid, payload);
      } else {
	// don't include client_inc in the reqid for the legacy v6
	// encoding or else we'll confuse older peers.
	encode(osd_reqid_t(), payload);
      }
    // 缺少分裂重发能力时仍传原始 PG，但第七版已将分发字段提前。
    } else if (!HAVE_FEATURE(features, RESEND_ON_SPLIT)) {
      // reordered, v7 message encoding
      header.version = 7;
      // 首段先给出原始定位、映射代次和意图，接收方可暂缓解析正文。
      encode(get_raw_pg(), payload);
      encode(osdmap_epoch, payload);
      encode(flags, payload);
      encode(eversion_t(), payload); // reassert_version
      // 请求标识是第七版首段的最后一个字段。
      encode(reqid, payload);
      // 后续正文从实例代号开始，接收方在 finish_decode 中续读。
      encode(client_inc, payload);
      encode(mtime, payload);
      encode(get_object_locator(), payload);
      encode(hobj.oid, payload);

      // 以操作数量界定操作头数组，后面紧跟快照信息。
      __u16 num_ops = ops.size();
      encode(num_ops, payload);
      for (unsigned i = 0; i < ops.size(); i++)
	encode(ops[i].op, payload);

      // 保持目标快照与写上下文的顺序，便于各新版共用正文解码。
      encode(hobj.snap, payload);
      encode(snap_seq, payload);
      encode(snaps, payload);

      // 发送序号和特性位留在正文末尾，不参与首段分发。
      encode(retry_attempt, payload);
      encode(features, payload);
    // 支持分裂重发但缺少 Squid 特性时使用第八版。
    } else if (!HAVE_FEATURE(features, SERVER_SQUID)) {
      // v8 encoding with hobject_t hash separate from pgid, no
      // reassert version
      header.version = 8;

      // 实际分片与对象原始哈希分开写，PG 数变化后仍能取得原哈希。
      encode(pgid, payload);
      encode(hobj.get_hash(), payload);
      // 把映射代次、标志和请求身份放在分发所需的前缀中。
      encode(osdmap_epoch, payload);
      encode(flags, payload);
      encode(reqid, payload);
      // 第八版首段到这里结束，后面直接跟客户端实例代号。
      encode_trace(payload, features);

      // -- above decoded up front; below decoded post-dispatch thread --

      // 正文保留修改时间、定位器和对象名，供 PG 构造完整对象。
      encode(client_inc, payload);
      encode(mtime, payload);
      encode(get_object_locator(), payload);
      encode(hobj.oid, payload);

      // 逐项写操作头，其中的输入长度对应独立数据段中的连续片段。
      __u16 num_ops = ops.size();
      encode(num_ops, payload);
      for (unsigned i = 0; i < ops.size(); i++)
	encode(ops[i].op, payload);

      // 对象快照之后写入写快照序号及列表。
      encode(hobj.snap, payload);
      encode(snap_seq, payload);
      encode(snaps, payload);

      // 让回复能回显本轮序号，并传递本次连接协商的特性。
      encode(retry_attempt, payload);
      encode(features, payload);
    } else {
      // latest v9 opentelemetry trace
      // 双方具备相应特性时使用当前第九版布局。
      header.version = HEAD_VERSION;

      // 路由使用实际分片，原始哈希单独保留给对象身份。
      encode(pgid, payload);
      encode(hobj.get_hash(), payload);
      // 分发前即可读取映射代次、意图和默认或显式请求身份。
      encode(osdmap_epoch, payload);
      encode(flags, payload);
      encode(reqid, payload);
      // 两种追踪上下文都在首段内，接收方须读完才能定位正文。
      encode_trace(payload, features);
      encode_otel_trace(payload, features);

      // -- above decoded up front; below decoded post-dispatch thread --

      // 与第八版共用从实例代号到对象名的正文布局。
      encode(client_inc, payload);
      encode(mtime, payload);
      encode(get_object_locator(), payload);
      encode(hobj.oid, payload);

      // 按请求顺序写入十六位计数及对应数量的操作头。
      __u16 num_ops = ops.size();
      encode(num_ops, payload);
      for (unsigned i = 0; i < ops.size(); i++)
	encode(ops[i].op, payload);

      // 传递目标快照和写入时的快照视图，二者用途不同。
      encode(hobj.snap, payload);
      encode(snap_seq, payload);
      encode(snaps, payload);

      // 最后写本次发送序号和协商特性，供完整解码后使用。
      encode(retry_attempt, payload);
      encode(features, payload);
    }
  }

  // 接收线程先解出分发字段，旧格式因字段交错而在这里一次读完。
  void decode_payload() override {
    using ceph::decode;
    // 只有尚未启动任一阶段的接收消息才能从头初始化游标。
    ceph_assert(partial_decode_needed && final_decode_needed);
    p = std::cbegin(payload);

    // Always keep here the newest version of decoding order/rule
    // 第九版先读取实际分片，随后独立恢复对象哈希。
    if (header.version == HEAD_VERSION) {
      decode(pgid, p);
      uint32_t hash;
      decode(hash, p);
      // 用线上原始值设置对象哈希，不能从映射后的分片号反推。
      hobj.set_hash(hash);
      // 读取分发需要的映射代次、标志和请求身份。
      decode(osdmap_epoch, p);
      decode(flags, p);
      decode(reqid, p);
      // 消费两个追踪字段后，成员游标正好指向正文起点。
      decode_trace(p);
      decode_otel_trace(p);
    // 第八版也区分实际分片和原始哈希，但只带第一种追踪上下文。
    } else if (header.version == 8) {
      decode(pgid, p);      // actual pgid
      uint32_t hash;
      decode(hash, p); // raw hash value
      // 对象名尚未读取，此时只填充分发所需的哈希。
      hobj.set_hash(hash);
      // 请求身份之后读完追踪字段即停，不能多读第九版扩展。
      decode(osdmap_epoch, p);
      decode(flags, p);
      decode(reqid, p);
      decode_trace(p);
    // 第七版只给原始 PG，其种子就是对象哈希。
    } else if (header.version == 7) {
      decode(pgid.pgid, p);      // raw pgid
      hobj.set_hash(pgid.pgid.ps());
      decode(osdmap_epoch, p);
      decode(flags, p);
      // 即使不再使用旧重放版本，也须跳过它才能正确读出请求身份。
      eversion_t reassert_version;
      decode(reassert_version, p);
      decode(reqid, p);
    // 最早布局需读到尾部的对象名才能重新计算哈希。
    } else if (header.version < 2) {
      // old decode
      decode(client_inc, p);

      // 先按旧结构读取 PG，再转换为当前内存表示。
      old_pg_t opgid;
      ceph::decode_raw(opgid, p);
      pgid.pgid = opgid;

      // 消费旧布局中的条带单元字段，使游标对准映射代次。
      __u32 su;
      decode(su, p);

      // 按固定头顺序恢复意图和时间并越过旧重放版本。
      decode(osdmap_epoch, p);
      decode(flags, p);
      decode(mtime, p);
      eversion_t reassert_version;
      decode(reassert_version, p);

      // 先保存名称字节数和快照个数，尾部没有各自的长度前缀。
      __u32 oid_len;
      decode(oid_len, p);
      decode(hobj.snap, p);
      decode(snap_seq, p);
      __u32 num_snaps;
      decode(num_snaps, p);
      
      //::decode(ops, p);
      // 按十六位计数分配操作槽位，再按顺序读入每个操作头。
      __u16 num_ops;
      decode(num_ops, p);
      ops.resize(num_ops);
      for (unsigned i = 0; i < num_ops; i++)
	decode(ops[i].op, p);

      // 依次按前面记录的字节数和元素数读取两个尾部字段。
      ceph::decode_nohead(oid_len, hobj.oid.name, p);
      ceph::decode_nohead(num_snaps, snaps, p);

      // recalculate pgid hash value
      // 旧布局从名称字节按指定算法重算原始种子，不能直接沿用旧 PG 值。
      pgid.pgid.set_ps(ceph_str_hash(CEPH_STR_HASH_RJENKINS,
				     hobj.oid.name.c_str(),
				     hobj.oid.name.length()));
      // 从更新后的 PG 恢复对象所属池和哈希。
      hobj.pool = pgid.pgid.pool();
      hobj.set_hash(pgid.pgid.ps());

      // 没有发送序号时标为未知，特性位为零使经典路径回查连接。
      retry_attempt = -1;
      features = 0;
      // 依据各操作头的输入字节数从数据段依次切分。
      OSDOp::split_osd_op_vector_in_data(ops, data);

      // we did the full decode
      // 这条路径已消费正文，后续 finish_decode 无需再移动游标。
      final_decode_needed = false;

      // put client_inc in reqid.inc for get_reqid()'s benefit
      // 旧头没有独立请求标识，用实例代号补足默认身份。
      reqid = osd_reqid_t();
      reqid.inc = client_inc;
    // 第二至第六版还未分离路由前缀，需在接收阶段读取全部字段。
    } else if (header.version < 7) {
      decode(client_inc, p);
      decode(osdmap_epoch, p);
      decode(flags, p);
      decode(mtime, p);
      // 跳过兼容用重放版本后才能读取对象定位器。
      eversion_t reassert_version;
      decode(reassert_version, p);

      object_locator_t oloc;
      decode(oloc, p);

      // 第二版仍使用原始结构，第三版起按 pg_t 的编码读取。
      if (header.version < 3) {
	old_pg_t opgid;
	ceph::decode_raw(opgid, p);
	pgid.pgid = opgid;
      } else {
	decode(pgid.pgid, p);
      }

      // 对象名紧跟 PG，随后才是操作数量。
      decode(hobj.oid, p);

      //::decode(ops, p);
      // 按线上计数恢复操作头，为后面切分输入确定各段长度。
      __u16 num_ops;
      decode(num_ops, p);
      ops.resize(num_ops);
      for (unsigned i = 0; i < num_ops; i++)
        decode(ops[i].op, p);

      // 同时恢复访问快照与写快照上下文。
      decode(hobj.snap, p);
      decode(snap_seq, p);
      decode(snaps, p);

      // 第四版才携带轮次，缺失时不能把请求当作首次发送。
      if (header.version >= 4)
        decode(retry_attempt, p);
      else
        retry_attempt = -1;

      // 第五版以前没有特性字段，以零表示需另查连接。
      if (header.version >= 5)
        decode(features, p);
      else
	features = 0;

      // 第六版才附带独立身份，早期版本只能走默认身份路径。
      if (header.version >= 6)
	decode(reqid, p);
      else
	reqid = osd_reqid_t();

      // 池号和哈希来自原始 PG，键与命名空间来自定位器。
      hobj.pool = pgid.pgid.pool();
      hobj.set_key(oloc.key);
      hobj.nspace = oloc.nspace;
      hobj.set_hash(pgid.pgid.ps());

      // 按操作顺序分配各自的输入，此后无需延期解码。
      OSDOp::split_osd_op_vector_in_data(ops, data);

      // we did the full decode
      final_decode_needed = false;

      // put client_inc in reqid.inc for get_reqid()'s benefit
      // 仅给默认身份补实例代号，保留显式身份的原始实例。
      if (reqid.name == entity_name_t() && reqid.tid == 0)
	reqid.inc = client_inc;
    }

    // 各布局的分发字段至此都已可读，新版仍需后续读取正文。
    partial_decode_needed = false;
  }

  // PG 处理请求时从保存的游标续读，返回值表示本次是否实际解了正文。
  bool finish_decode() {
    using ceph::decode;
    // 必须先由首段确定正文起点，不能直接从载荷开头读实例代号。
    ceph_assert(!partial_decode_needed); // partial decoding required
    // 本地构造、旧版完整解码或已处理过的消息都跳过重复拆分。
    if (!final_decode_needed)
      return false; // Message is already final decoded
    // 只有第七版起才约定这套独立的正文布局。
    ceph_assert(header.version >= 7);

    // 恢复实例代号和修改时间，再读取首段缺少的对象定位信息。
    decode(client_inc, p);
    decode(mtime, p);
    object_locator_t oloc;
    decode(oloc, p);
    decode(hobj.oid, p);

    // 先按操作数量扩容，再逐项取出包含输入字节数的操作头。
    __u16 num_ops;
    decode(num_ops, p);
    ops.resize(num_ops);
    for (unsigned i = 0; i < num_ops; i++)
      decode(ops[i].op, p);

    // 目标快照与写快照上下文分别用于读视图和写入处理。
    decode(hobj.snap, p);
    decode(snap_seq, p);
    decode(snaps, p);

    // 回复构造器需要回显这里读出的轮次，不能从重试标志推算。
    decode(retry_attempt, p);

    // 读取正文末尾特性位后不再需要载荷游标。
    decode(features, p);

    // 将首段的池号与正文的定位键、命名空间组合成完整对象身份。
    hobj.pool = pgid.pgid.pool();
    hobj.set_key(oloc.key);
    hobj.nspace = oloc.nspace;

    // 在标记完成前按操作头长度把数据段切给各个子操作。
    OSDOp::split_osd_op_vector_in_data(ops, data);

    // 返回真时 PrimaryLogPG 可更新请求描述并释放已读完的载荷。
    final_decode_needed = false;
    return true;
  }

  // 清理子操作持有的缓冲，允许保留属性名等少量信息。
  void clear_buffers() override {
    OSDOp::clear_data(ops);
    // 输入已清理，不能再沿用此前已合并的状态。
    bdata_encode = false;
  }

  std::string_view get_type_name() const override { return "osd_op"; }
  void print(std::ostream& out) const override {
    out << "osd_op(";
    if (!partial_decode_needed) {
      out << get_reqid() << ' ';
      out << pgid;
      if (!final_decode_needed) {
	out << ' ';
	out << hobj
	    << " " << ops
	    << " snapc " << get_snap_seq() << "=" << snaps;
	if (is_retry_attempt())
	  out << " RETRY=" << get_retry_attempt();
      } else {
	out << " " << get_raw_pg() << " (undecoded)";
      }
      out << " " << ceph_osd_flag_string(get_flags());
      out << " e" << osdmap_epoch;
    }
    out << ")";
  }

private:
  // 工厂返回侵入式引用，消息生命周期随持有者释放而结束。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
}

// OSD 侧使用标准向量接收操作，Objecter 侧可实例化同一模板的另一种容器。
using MOSDOp = _mosdop::MOSDOp<std::vector<OSDOp>>;


#endif
