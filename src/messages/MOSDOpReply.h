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


#ifndef CEPH_MOSDOPREPLY_H
#define CEPH_MOSDOPREPLY_H

#include <optional>
#include <ostream>
#include <vector>

#include "msg/Message.h"

#include "MOSDOp.h"
#include "common/errno.h"
#include "include/errorcode32.h"
#include "include/rados_encoder.h"

/*
 * OSD op reply
 *
 * oid - object id
 * op  - OSD_OP_DELETE, etc.
 *
 */

// OSD 用一条回复返回整笔请求的状态及逐项输出，Objecter 按会话和 tid 找回操作。
class MOSDOpReply final : public Message {
private:
  // 第九版在追踪字段之后增加可选的 PG 所属核心提示。
  static constexpr int HEAD_VERSION = 9;
  // 消息头初始兼容版本与不支持宽 PG 编号时的发送分支分别设置。
  static constexpr int COMPAT_VERSION = 2;

  // 保留请求的对象名，回复不需要复制整个对象定位器。
  object_t oid;
  // 只带请求的 PG 部分，Objecter 处理池迁移时以它索引迁移进度。
  pg_t pgid;
  // 按请求顺序保存子操作头、返回值及输出缓冲。
  std::vector<OSDOp> ops;
  // 防止重编回复头时把同一组输出再次追加到数据段。
  bool bdata_encode;
  // 请求的非确认标志与本次实际返回的确认类型合并保留。
  int64_t flags = 0;
  // 整笔操作的返回码独立于各子操作的 rval，跨平台传输时需转换错误码。
  errorcode32_t result;
  // 旧客户端只读这一份兼容版本，其数值可能已替换成用户版本。
  eversion_t bad_replay_version;
  // 保存供重放使用的版本，不能从用户可见版本推断所有内部更新。
  eversion_t replay_version;
  // Objecter 将此值交给请求对象版本的调用方。
  version_t user_version = 0;
  // 回复方提供的映射代次，可能不同于请求发出时的代次。
  epoch_t osdmap_epoch = 0;
  // Objecter 在会话锁内查到 tid 后丢弃轮次不符的回复，负值则跳过轮次比较。
  int32_t retry_attempt = -1;
  // 记录收到的回复是否要求改投目标，发送端仅设置目标时尚未更新此位。
  bool do_redirect;
  // 保存重定向目标或池迁移信息，空值表示没有改投指示。
  request_redirect_t redirect;
  // 仅在启用核心路由且提示存在时，Objecter 才据此更新分片连接选择。
  /// (v9) the PG's owning core on a Crimson OSD, if it names one
  std::optional<osd_core_hint_t> core_hint;

public:
  // 返回消息持有的对象名引用。
  const object_t& get_oid() const { return oid; }
  // 池迁移重定向使用回复中的 PG 查找受影响的在途操作。
  const pg_t&     get_pg() const { return pgid; }
  // 供调用方按位提取回复声明的确认类型。
  int      get_flags() const { return flags; }

  // 此位只表示回复带有磁盘确认标志，错误回复也可能带此位。
  bool     is_ondisk() const { return get_flags() & CEPH_OSD_FLAG_ONDISK; }
  // 单独识别非易失内存确认，不能据此推断操作返回码。
  bool     is_onnvram() const { return get_flags() & CEPH_OSD_FLAG_ONNVRAM; }
  
  // 若未指定 FAIL_ON_EAGAIN，Objecter 收到普通 -EAGAIN 回复会清掉 tid 重新提交。
  int get_result() const { return result; }
  // 取重放版本时保留代次和版本号两部分。
  const eversion_t& get_replay_version() const { return replay_version; }
  // 向客户端暴露用户版本，避免把内部版本推进都当作对象修改。
  const version_t& get_user_version() const { return user_version; }
  
  // 允许发送前修正总结果，逐项返回值另行维护。
  void set_result(int r) { result = r; }

  // 分别记录本次内部版本和用户版本，并构造旧协议所需的单一版本。
  void set_reply_versions(eversion_t v, version_t uv) {
    replay_version = v;
    user_version = uv;
    /* We go through some shenanigans here for backwards compatibility
     * with old clients, who do not look at our replay_version and
     * user_version but instead see what we now call the
     * bad_replay_version. On pools without caching
     * the user_version infrastructure is a slightly-laggy copy of
     * the regular pg version/at_version infrastructure; the difference
     * being it is not updated on watch ops like that is -- but on updates
     * it is set equal to at_version. This means that for non-watch write ops
     * on classic pools, all three of replay_version, user_version, and
     * bad_replay_version are identical. But for watch ops the replay_version
     * has been updated, while the user_at_version has not, and the semantics
     * we promised old clients are that the version they see is not an update.
     * So set the bad_replay_version to be the same as the user_at_version. */
    // 先保留内部版本的代次和数值，用户版本为零时沿用这份副本。
    bad_replay_version = v;
    // 有用户版本时只替换数值部分，避免旧客户端把 watch 操作视为数据更新。
    if (uv) {
      bad_replay_version.version = uv;
    }
  }

  /* Don't fill in replay_version for non-write ops */
  // 对象不存在时可回报 PG 已知的版本信息，此处不改写重放版本。
  void set_enoent_reply_versions(const eversion_t& v, const version_t& uv) {
    user_version = uv;
    bad_replay_version = v;
  }

  // 这里只保存目标，新布局在编码时才由目标是否为空决定存在位。
  void set_redirect(const request_redirect_t& redir) { redirect = redir; }
  // 调用方确认重定向后再读取目标，区分普通改投与池迁移。
  const request_redirect_t& get_redirect() const { return redirect; }
  // Objecter 在普通完成路径之前检查此位，避免提前交付改投请求。
  bool is_redirect_reply() const { return do_redirect; }

  // 由回复方附上当前 PG 的所属核心信息。
  void set_core_hint(const osd_core_hint_t& hint) { core_hint = hint; }
  // 保留缺省状态，让接收方区分未提供提示和具体核心编号。
  const std::optional<osd_core_hint_t>& get_core_hint() const {
    return core_hint;
  }

  // 在已有标志上追加确认位，保留请求带来的其他选项。
  void add_flags(int f) { flags |= f; }

  // 操作头已复制时只接管执行阶段生成的输出数据。
  void claim_op_out_data(std::vector<OSDOp>& o) {
    // 两组操作须一一对应，否则同一下标的输出会交给错误的处理器。
    ceph_assert(ops.size() == o.size());
    // 每轮移走一项输出，源向量的操作头仍由调用方持有。
    for (unsigned i = 0; i < o.size(); i++) {
      ops[i].outdata = std::move(o[i].outdata);
    }
  }
  // Objecter 先分派逐项结果，再清理在途操作并释放会话锁，最后交付整体完成通知。
  auto const& get_ops() const {
    return ops;
  }
  // 整组交换时调用方同时接收回复原先持有的操作列表。
  void claim_ops(std::vector<OSDOp>& o) {
    o.swap(ops);
    // 新列表的输出尚待合并，旧的编码标记不再适用。
    bdata_encode = false;
  }
  // 从 PG 日志保存的逐项结果恢复回复，供重复请求等路径复用。
  void set_op_returns(const std::vector<pg_log_op_return_item_t>& op_returns) {
    // 没有保存逐项结果时保持现有回复内容。
    if (op_returns.size()) {
      // 已有操作头时必须与日志项数一致，空向量则按日志数量创建槽位。
      ceph_assert(ops.empty() || ops.size() == op_returns.size());
      ops.resize(op_returns.size());
      // 同一下标的返回码与数据一起恢复，不能只返回整笔操作的错误。
      for (unsigned i = 0; i < op_returns.size(); ++i) {
	ops[i].rval = op_returns[i].rval;
	ops[i].outdata = op_returns[i].bl;
      }
    }
  }

  // 非负值应与 Objecter 最近一次发送的序号相同，旧回复可能没有此信息。
  /**
   * get retry attempt
   *
   * If we don't know the attempt (because the server is old), return -1.
   */
  int get_retry_attempt() const {
    return retry_attempt;
  }
  
  // osdmap
  // Objecter 将该代次写入调用方可选的 reply_epoch。
  epoch_t get_map_epoch() const { return osdmap_epoch; }

  /*osd_reqid_t get_reqid() { return osd_reqid_t(get_dest(),
					       head.client_inc,
					       head.tid); }
  */

public:
  // 接收端先将输出合并标记和重定向标记置为假，再按版本解码。
  MOSDOpReply()
    : Message{CEPH_MSG_OSD_OPREPLY, HEAD_VERSION, COMPAT_VERSION},
    bdata_encode(false) {
    do_redirect = false;
  }
  // 从请求复制操作快照，调用方提供总结果、当前映射代次和本次确认类型。
  MOSDOpReply(const MOSDOp *req, int r, epoch_t e, int acktype,
	      bool ignore_out_data)
    : Message{CEPH_MSG_OSD_OPREPLY, HEAD_VERSION, COMPAT_VERSION},
      oid(req->hobj.oid), pgid(req->pgid.pgid), ops(req->ops),
      bdata_encode(false) {

    // 回显消息头事务号，避免用显式请求身份中的事务号查错会话操作。
    set_tid(req->get_tid());
    // 错误码也随确认返回，不能用确认位代替结果判断。
    result = r;
    // 先清除请求期望的三类确认位，再填入回复方指定的实际类型。
    flags =
      (req->flags & ~(CEPH_OSD_FLAG_ONDISK|CEPH_OSD_FLAG_ONNVRAM|CEPH_OSD_FLAG_ACK)) | acktype;
    // 使用回复方传入的映射代次，用户版本留待执行路径填写。
    osdmap_epoch = e;
    user_version = 0;
    // 同一 tid 可多次发送，轮次让客户端识别较早那次的迟到回复。
    retry_attempt = req->get_retry_attempt();
    do_redirect = false;

    // 逐项清理回复副本，避免将客户端上传的输入原样带回。
    for (unsigned i = 0; i < ops.size(); i++) {
      // zero out input data
      ops[i].indata.clear();
      // 调用方要求忽略输出时再清空副本中的结果数据，保留操作头。
      if (ignore_out_data) {
	// original request didn't set the RETURNVEC flag
	ops[i].outdata.clear();
      }
    }
  }
private:
  // 最后一个消息引用释放时回收回复持有的操作及数据。
  ~MOSDOpReply() final {}

public:
  // 先组织数据段，再按连接能力编码操作头和兼容字段。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 合并函数会追加数据，同一组输出只能合并一次。
    if(false == bdata_encode) {
      // 按顺序写回每项输出的字节数，接收端依靠这些长度拆分数据段。
      OSDOp::merge_osd_op_vector_out_data(ops, data);
      bdata_encode = true;
    }

    // 不支持宽 PG 编号的对端只识别第一版固定回复头。
    if ((features & CEPH_FEATURE_PGID64) == 0) {
      header.version = 1;
      ceph_osd_reply_head head;
      // 先清零完整旧头，再把 PG 转成旧布局能表示的形式。
      memset(&head, 0, sizeof(head));
      head.layout.ol_pgid = pgid.get_old_pg().v;
      // 旧头只携带一份兼容版本及整笔结果。
      head.flags = flags;
      head.osdmap_epoch = osdmap_epoch;
      head.reassert_version = bad_replay_version;
      // 直接填充固定头时显式把本机错误码转为协议值。
      head.result = result.get_host_to_wire();
      // 前置操作个数和对象名字节数，便于接收端定位尾部。
      head.num_ops = ops.size();
      head.object_len = oid.name.length();
      encode(head, payload);
      // 每项只写操作头，第一版没有独立的逐项返回码数组。
      for (unsigned i = 0; i < head.num_ops; i++) {
	encode(ops[i].op, payload);
      }
      // 名称长度已经写入固定头，尾部无需再次编码长度。
      ceph::encode_nohead(oid.name, payload);
    } else {
      // 宽 PG 布局先按当前版本编码，后续根据重定向能力决定是否降为第六版。
      header.version = HEAD_VERSION;
      encode(oid, payload);
      encode(pgid, payload);
      // 总结果和旧版兼容字段位于各版共用的前缀内。
      encode(flags, payload);
      encode(result, payload);
      encode(bad_replay_version, payload);
      encode(osdmap_epoch, payload);

      // 回复使用三十二位操作计数，随后逐项给出包含输出长度的操作头。
      __u32 num_ops = ops.size();
      encode(num_ops, payload);
      for (unsigned i = 0; i < num_ops; i++)
	encode(ops[i].op, payload);

      // 轮次放在操作头数组与逐项结果数组之间。
      encode(retry_attempt, payload);

      // 各项返回码与前面的操作头按相同下标配对。
      for (unsigned i = 0; i < num_ops; i++)
	encode(ops[i].rval, payload);

      // 新客户端分别取得重放版本和用户版本。
      encode(replay_version, payload);
      encode(user_version, payload);
      // 对端不识别存在位时降为第六版，即使目标为空也编码完整重定向结构。
      if ((features & CEPH_FEATURE_NEW_OSDOPREPLY_ENCODING) == 0) {
        header.version = 6;
        encode(redirect, payload);
      } else {
        // 新布局先写存在位，没有改投目标时省略目标结构。
        do_redirect = !redirect.empty();
        encode(do_redirect, payload);
        if (do_redirect) {
          encode(redirect, payload);
        }
      }
      // 追踪信息位于重定向部分之后，第六版解码路径会停在它之前。
      encode_trace(payload, features);
      // optional (a presence flag, then the hint). Appended last, whatever
      // the version: older decoders, including the kernel's, stop before it
      // 核心提示放在末尾，未提供时只写可选值的存在标记。
      encode(core_hint, payload);
    }
  }
  // 依照收到的版本恢复回复，缺失的旧字段在相应分支补足。
  void decode_payload() override {
    using ceph::decode;
    // 回复一次解完，游标不需要跨分发阶段保存。
    auto p = payload.cbegin();

    // Always keep here the newest version of decoding order/rule
    // 当前版固定按最新顺序读取，其他版本另走下方兼容分支。
    if (header.version == HEAD_VERSION) {
      // 首先恢复对象与 PG，池迁移判断还会使用这里的 PG。
      decode(oid, p);
      decode(pgid, p);
      // 读取确认标志和总结果，兼容版本与映射代次紧随其后。
      decode(flags, p);
      decode(result, p);
      decode(bad_replay_version, p);
      decode(osdmap_epoch, p);

      __u32 num_ops = ops.size();
      // 以线上数量为准分配槽位，依次读出各项输出长度所在的操作头。
      decode(num_ops, p);
      ops.resize(num_ops);
      for (unsigned i = 0; i < num_ops; i++)
	decode(ops[i].op, p);
      // 先取回发送轮次，供会话找到 tid 后过滤旧回复。
      decode(retry_attempt, p);

      // 逐项读取返回码，后续处理器仍按请求下标访问。
      for (unsigned i = 0; i < num_ops; ++i)
	decode(ops[i].rval, p);

      // 按操作头中的字节数分配数据段，零长度项不消耗数据。
      OSDOp::split_osd_op_vector_out_data(ops, data);

      // 独立恢复内部和用户版本，无需从兼容字段推导。
      decode(replay_version, p);
      decode(user_version, p);
      // 仅在存在位置位时消费目标结构，否则下一字段就是追踪信息。
      decode(do_redirect, p);
      if (do_redirect)
	decode(redirect, p);
      decode_trace(p);
      // note: this HEAD_VERSION-only path is not the standard decode
      // convention. Any field added here must also be decoded, gated on
      // its version, in the generic 'else' branch below - which handles
      // all other versions, including those newer than HEAD_VERSION.
      // 将缺省或具体核心编号交给 Objecter 决定是否更新连接选择。
      decode(core_hint, p);
    } else if (header.version < 2) {
      // 第一版从固定头取得后续操作数量和名称长度。
      ceph_osd_reply_head head;
      decode(head, p);
      // 按旧头给出的个数读操作描述，此分支不拆分逐项输出。
      ops.resize(head.num_ops);
      for (unsigned i = 0; i < head.num_ops; i++) {
	decode(ops[i].op, p);
      }
      // 名称没有独立长度前缀，必须使用旧头保存的字节数。
      ceph::decode_nohead(head.object_len, oid.name, p);
      // 把旧布局的 PG 和线上错误码还原成本地表示。
      pgid = pg_t(head.layout.ol_pgid);
      result.set_wire_to_host((int32_t)head.result);
      flags = head.flags;
      // 旧头仅有一份版本，用它补出重放版本和用户版本。
      bad_replay_version = head.reassert_version;
      replay_version = head.reassert_version;
      user_version = replay_version.version;
      osdmap_epoch = head.osdmap_epoch;
      // 第一版无法区分同一事务的发送轮次，不能把缺失值补成零。
      retry_attempt = -1;
    } else {
      // 其他兼容版本也从相同的宽 PG 前缀开始，包括高于当前版本的消息。
      decode(oid, p);
      decode(pgid, p);
      decode(flags, p);
      // 先取总结果和兼容版本，后续按版本判断是否还有独立版本字段。
      decode(result, p);
      decode(bad_replay_version, p);
      decode(osdmap_epoch, p);

      __u32 num_ops = ops.size();
      // 按消息计数恢复操作数组，再判断后面是否带轮次和逐项结果。
      decode(num_ops, p);
      ops.resize(num_ops);
      for (unsigned i = 0; i < num_ops; i++)
	decode(ops[i].op, p);

      // 第三版才加入轮次，第二版保留未知值。
      if (header.version >= 3)
	decode(retry_attempt, p);
      else
	retry_attempt = -1;

      // 第四版起才逐项读取返回码并分配输出数据。
      if (header.version >= 4) {
	for (unsigned i = 0; i < num_ops; ++i)
	  decode(ops[i].rval, p);

	// 各项的输出边界取自操作头，返回码本身不代表数据长度。
	OSDOp::split_osd_op_vector_out_data(ops, data);
      }

      // 第五版起区分重放版本和用户版本。
      if (header.version >= 5) {
	decode(replay_version, p);
	decode(user_version, p);
      } else {
	// 较早版本只能把兼容版本的数值部分当作用户版本。
	replay_version = bad_replay_version;
	user_version = replay_version.version;
      }

      // 第六版直接读取重定向结构，再由内容判断是否需要改投。
      if (header.version == 6) {
	decode(redirect, p);
        do_redirect = !redirect.empty();
      }
      // 第七版起先读存在位，避免把后续字段误当成空目标结构。
      if (header.version >= 7) {
        decode(do_redirect, p);
        if (do_redirect) {
	  decode(redirect, p);
        }
      }
      // 第八版起读取追踪上下文，使游标到达后续扩展的位置。
      if (header.version >= 8) {
        decode_trace(p);
      }
      // 高于当前版的兼容消息也需读取第九版引入的核心提示。
      if (header.version >= 9) {
        decode(core_hint, p);
      }
    }
  }

  std::string_view get_type_name() const override { return "osd_op_reply"; }

  void print(std::ostream& out) const override {
    out << "osd_op_reply(" << get_tid()
	<< " " << oid << " " << ops
	<< " v" << get_replay_version()
	<< " uv" << get_user_version();
    if (is_ondisk())
      out << " ondisk";
    else if (is_onnvram())
      out << " onnvram";
    else
      out << " ack";
    out << " = " << get_result();
    if (get_result() < 0) {
      out << " (" << cpp_strerror(get_result()) << ")";
    }
    if (is_redirect_reply()) {
      out << " redirect: { " << redirect << " }";
    }
    if (core_hint) {
      out << fmt::format(" hint: {{ {} }}", *core_hint);
    }
    out << ")";
  }

private:
  // 消息工厂用侵入式引用持有回复，允许发送路径异步接管。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};


#endif
