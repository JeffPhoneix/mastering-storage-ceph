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

#ifndef CEPH_MCLIENTCAPS_H
#define CEPH_MCLIENTCAPS_H

#include "msg/Message.h"
#include "mds/mdstypes.h"
#include "include/ceph_features.h"
#include "include/ceph_fs_encoder.h"

// 客户端和 MDS 共用此消息交换能力、回写元数据并确认刷新，操作码决定正文含义。
class MClientCaps final : public SafeMessage {
private:

  // 当前编码可追加到第十四版，最早的固定前缀仍按第一版解释。
  static constexpr int HEAD_VERSION = 14;
  static constexpr int COMPAT_VERSION = 1;

 public:
  // 提示 Locker 尽快刷新日志，设置此位本身不代表回写完成。
  static constexpr unsigned FLAG_SYNC		= (1<<0);
  // 保留旧位的位置，当前路径不使用它。
  static constexpr unsigned FLAG_NO_CAPSNAP		= (1<<1); // unused
  // 还有快照状态待回写，Locker 据此避免提前补做空快照刷新。
  static constexpr unsigned FLAG_PENDING_CAPSNAP	= (1<<2);

  // 公共头把操作、inode、能力标识和各类序号绑定到同一次交换。
  struct ceph_mds_caps_head head;

  // 协议正文中的文件字节数，加密文件可能另有逻辑长度。
  uint64_t size = 0;
  // 客户端申请或 MDS 授予的文件写入上界，单位为字节。
  uint64_t max_size = 0;
  // 截断操作的目标字节位置，须结合截断代次解释。
  uint64_t truncate_size = 0;
  // 接收方只用更大的变更属性推进缓存版本。
  uint64_t change_attr = 0;
  // 区分先后截断，防止迟到的旧长度覆盖更新结果。
  uint32_t truncate_seq = 0;
  // 依次保存数据修改、访问、元数据变更和创建时间。
  utime_t mtime, atime, ctime, btime;
  // 区分主动调整时间与通常的时间递增。
  uint32_t time_warp_seq = 0;
  // 目录内文件项数，负一表示没有提供该统计。
  int64_t nfiles = -1;		// files in dir
  // 直接子目录数，和递归配额统计的范围不同。
  int64_t nsubdirs = -1;	// subdirs in dir

  // 迁移对端的能力身份，导出时占用固定正文，导入时放在扩展区。
  struct ceph_mds_cap_peer peer;

  // 快照域追踪串的字节长度由公共头给出。
  ceph::buffer::list snapbl;
  // 扩展属性单独放入消息的 middle 段。
  ceph::buffer::list xattrbl;
  // Locker 先恢复 fcntl 锁，再恢复 flock 锁，分别按起始偏移登记并累计客户端持锁数。
  ceph::buffer::list flockbl;
  // 内联数据的版本与数据内容分开传递。
  version_t  inline_version = 0;
  // 直接随 inode 传递的文件内容。
  ceph::buffer::list inline_data;

  // Receivers may not use their new caps until they have this OSD map
  // 后续对象操作所需的最低 OSDMap 版本，零表示未附加屏障。
  epoch_t osd_epoch_barrier = 0;
  // 会话中最早尚未确认的刷新事务号，MDS 可裁剪更早的完成记录。
  ceph_tid_t oldest_flush_tid = 0;
  // 发起本次更新的用户编号。
  uint32_t caller_uid = 0;
  // 与用户编号配套的调用者组编号。
  uint32_t caller_gid = 0;

  /* advisory CLIENT_CAPS_* flags to send to mds */
  // 客户端向 Locker 提示同步和待刷新快照等状态。
  uint32_t flags = 0;

  // 非空的加密上下文是选择加密长度的前提。
  std::vector<uint8_t> fscrypt_auth;
  // 文件加密附加信息的前八字节可存放逻辑长度。
  std::vector<uint8_t> fscrypt_file;
  // 随能力传给客户端的子卷标识。
  uint64_t subvolume_id = 0;

  // 仅依据加密上下文是否存在判断，文件附加信息可能仍不完整。
  bool is_fscrypt_enabled() const {
    return !!fscrypt_auth.size();
  }

  // 为客户端刷新 inode 大小时选择可见的逻辑字节数。
  uint64_t effective_size() const {
    // 普通文件即使携带附加字节也沿用正文长度。
    if(is_fscrypt_enabled()) {
      // 至少有一个完整的六十四位字段才允许读取。
      if (fscrypt_file.size() >= sizeof(uint64_t)) {
        // 从起始位置按小端解释，逻辑长度为零也有效。
        return *(ceph_le64 *)fscrypt_file.data();
      }
    }

    // 缺少加密上下文或长度字段不完整时退回正文值。
    return size;
  }

  // 客户端可将此错误码记录为 inode 的隔离错误。
  int oserrno = 0;

  // 本次通告或确认的能力位集合。
  int      get_caps() const { return head.caps; }
  // 客户端希望继续持有或取得的权限。
  int      get_wanted() const { return head.wanted; }
  // 本次回写涉及的脏元数据类别，确认也携带对应位。
  int      get_dirty() const { return head.dirty; }
  // 读取能力消息序号，用于对应授权与撤销。
  ceph_seq_t get_seq() const { return head.seq; }
  // Locker 调整需求时用签发序号判断更新的新旧。
  ceph_seq_t get_issue_seq() const { return head.issue_seq; }
  // 迁移代次落后于现有能力时，Locker 忽略旧消息。
  ceph_seq_t get_mseq() const { return head.migrate_seq; }

  // 按此编号查找能力所属的 inode。
  inodeno_t get_ino() const { return inodeno_t(head.ino); }
  // 取得管理该 inode 快照的域编号。
  inodeno_t get_realm() const { return inodeno_t(head.realm); }
  // 区分同一客户端在同一 inode 上先后获得的能力实例。
  uint64_t get_cap_id() const { return head.cap_id; }

  // 直接读取正文大小，不解析加密长度。
  uint64_t get_size() const { return size;  }
  // 取得读写双方协商的大小上界。
  uint64_t get_max_size() const { return max_size;  }
  // 比较截断代次后再决定能否采信较小的尺寸。
  __u32 get_truncate_seq() const { return truncate_seq; }
  // 取得与该次截断对应的字节界限。
  uint64_t get_truncate_size() const { return truncate_size; }
  // 读取 inode 状态变更时间。
  utime_t get_ctime() const { return ctime; }
  // 读取扩展区中的创建时间。
  utime_t get_btime() const { return btime; }
  // 读取文件内容最后修改时间。
  utime_t get_mtime() const { return mtime; }
  // 读取最近访问时间。
  utime_t get_atime() const { return atime; }
  // 提供合并 inode 变更属性时的候选值。
  __u64 get_change_attr() const { return change_attr; }
  // 返回时间调整代次，供合并文件时间使用。
  __u32 get_time_warp_seq() const { return time_warp_seq; }
  // 返回无符号计数，未提供时的负一会转为无符号最大值。
  uint64_t get_nfiles() const { return nfiles; }
  // 子目录数也按无符号类型返回，须留意缺失值。
  uint64_t get_nsubdirs() const { return nsubdirs; }
  // 任一计数脱离负一即通过，不能据此推断两项都已提供。
  bool dirstat_is_valid() const { return nfiles != -1 || nsubdirs != -1; }

  // 借用消息内已合并池命名空间的布局。
  const file_layout_t& get_layout() const {
    return layout;
  }

  // 向客户端返回随能力下发的错误码。
  int get_errno() const { return this->oserrno; }

  // 复制布局，编码时再拆成旧式布局和命名空间。
  void set_layout(const file_layout_t &l) {
    layout = l;
  }

  // 以整型返回同一迁移代次。
  int       get_migrate_seq() const { return head.migrate_seq; }
  // 接收方据此区分授权、回写、确认和迁移。
  int       get_op() const { return head.op; }

  // 刷新事务复用消息头的事务号，供会话查重。
  // 重复快照刷新在补发确认后返回，普通刷新仍可能附带权限归还，需继续按无脏位更新处理。
  uint64_t get_client_tid() const { return get_tid(); }
  // 应答回填原刷新事务号，使客户端能结束对应等待。
  void set_client_tid(uint64_t s) { set_tid(s); }

  // 读取本次文件状态所跟随的快照边界。
  snapid_t get_snap_follows() const { return snapid_t(head.snap_follows); }
  // 回写或确认时标明对应的快照边界。
  void set_snap_follows(snapid_t s) { head.snap_follows = s; }

  // 设置本次交换的实际能力位。
  void set_caps(int c) { head.caps = c; }
  // 单独声明后续需求，允许与当前持有量不同。
  void set_wanted(int w) { head.wanted = w; }

  // 填入本次申请或授予的字节上限。
  void set_max_size(uint64_t ms) { max_size = ms; }

  // 使消息携带能力所在的迁移代次。
  void set_migrate_seq(unsigned m) { head.migrate_seq = m; }
  // 更改操作也会影响导出正文的选择。
  void set_op(int o) { head.op = o; }

  // 填写固定正文中的文件字节数。
  void set_size(loff_t s) { size = s; }
  // 附带文件内容修改时间。
  void set_mtime(const utime_t &t) { mtime = t; }
  // 附带属性变更时间。
  void set_ctime(const utime_t &t) { ctime = t; }
  // 附带文件访问时间。
  void set_atime(const utime_t &t) { atime = t; }

  // 把迁移另一端的授权信息打包，供客户端关联导入和导出。
  void set_cap_peer(uint64_t id, ceph_seq_t issue_seq, ceph_seq_t mseq, int mds, int flags) {
    // 记录对端能力实例及其签发代次。
    peer.cap_id = id;
    peer.issue_seq = issue_seq;
    // 同时标明迁移轮次和对端 MDS 编号。
    peer.mseq = mseq;
    peer.mds = mds;
    // 保留本次交接附带的控制位。
    peer.flags = flags;
  }

  // 客户端从会话在途刷新集合中选取最小事务号。
  void set_oldest_flush_tid(ceph_tid_t tid) { oldest_flush_tid = tid; }
  // 正值表明可用独立事务号跟踪并裁剪已完成刷新。
  ceph_tid_t get_oldest_flush_tid() const { return oldest_flush_tid; }

  // 清除本消息的回写位，保留能力需求等其他信息。
  void clear_dirty() { head.dirty = 0; }

  // 在支持错误码的消息尾部携带操作错误。
  void set_errno(int e) { this->oserrno = e; }

protected:
  // 接收构造只指定消息类型和协议版本，公共头由解码补齐。
  MClientCaps()
    : SafeMessage{CEPH_MSG_CLIENT_CAPS, HEAD_VERSION, COMPAT_VERSION} {}
  // 构造同时携带授权状态、需求和回写位的完整消息。
  MClientCaps(int op,
	      inodeno_t ino,
	      inodeno_t realm,
	      uint64_t id,
	      ceph_seq_t seq,
	      int caps,
	      int wanted,
	      int dirty,
	      ceph_seq_t mseq,
              ceph_seq_t issue_seq,
              epoch_t oeb)
    : SafeMessage{CEPH_MSG_CLIENT_CAPS, HEAD_VERSION, COMPAT_VERSION},
      osd_epoch_barrier(oeb) {
    // 先清零未显式提供的公共字段，包括快照边界和长度。
    memset(&head, 0, sizeof(head));
    // 操作码与 inode、快照域共同确定本次操作的目标。
    head.op = op;
    head.ino = ino;
    head.realm = realm;
    // 把能力实例和消息序号配对。
    head.cap_id = id;
    head.seq = seq;
    // 当前权限、期望权限和待写回权限分别传递。
    head.caps = caps;
    head.wanted = wanted;
    head.dirty = dirty;
    // 迁移和签发各有独立序号，不能互相代替。
    head.migrate_seq = mseq;
    head.issue_seq = issue_seq;
    // 尚未提供对端时不携带旧的迁移信息。
    memset(&peer, 0, sizeof(peer));
  }
  // 只指定能力身份和迁移代次时，其他位由调用方按操作补齐。
  MClientCaps(int op,
	      inodeno_t ino, inodeno_t realm,
	      uint64_t id, ceph_seq_t mseq, epoch_t oeb)
    : SafeMessage{CEPH_MSG_CLIENT_CAPS, HEAD_VERSION, COMPAT_VERSION},
      osd_epoch_barrier(oeb) {
    // 省略的序号、需求和脏位从零开始。
    memset(&head, 0, sizeof(head));
    head.op = op;
    head.ino = ino;
    head.realm = realm;
    // 定位能力时仍需保留实例号和迁移代次。
    head.cap_id = id;
    head.migrate_seq = mseq;
    // 初始化独立于公共头的对端记录。
    memset(&peer, 0, sizeof(peer));
  }
  ~MClientCaps() final {}

private:
  // 内存布局包含旧式固定结构容纳不了的池命名空间。
  file_layout_t layout;

public:
  std::string_view get_type_name() const override { return "Cfcap";}
  void print(std::ostream& out) const override {
    out << "client_caps(" << ceph_cap_op_name(head.op)
	<< " ino " << inodeno_t(head.ino)
	<< " " << head.cap_id
	<< " seq " << head.seq
	<< " issue_seq " << head.issue_seq;
    if (get_tid())
      out << " tid " << get_tid();
    out << " caps=" << ccap_string(head.caps)
	<< " dirty=" << ccap_string(head.dirty)
	<< " wanted=" << ccap_string(head.wanted);
    out << " follows " << snapid_t(head.snap_follows);
    if (head.migrate_seq)
      out << " mseq " << head.migrate_seq;

    out << " size " << size << "/" << max_size;
    if (truncate_seq)
      out << " ts " << truncate_seq << "/" << truncate_size;
    out << " mtime " << mtime
        << " ctime " << ctime
        << " change_attr " << change_attr;
    if (time_warp_seq)
      out << " tws " << time_warp_seq;

    if (head.xattr_version)
      out << " xattrs(v=" << head.xattr_version << " l=" << xattrbl.length() << ")";

    out << ")";
  }

  // 先解析等宽正文，再按版本依次消费可选尾部。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 操作码和两个外部长度必须先于正文取得。
    decode(head, p);
    // 导出使用对端记录替代通常的文件属性。
    if (head.op == CEPH_CAP_OP_EXPORT) {
      ceph_mds_caps_export_body body;
      decode(body, p);
      // 保存导入端身份供客户端配对。
      peer = body.peer;
      // 跨过填充区，使两种正文之后的快照串起点一致。
      p += (sizeof(ceph_mds_caps_non_export_body) -
	    sizeof(ceph_mds_caps_export_body));
    } else {
      ceph_mds_caps_non_export_body body;
      // 其他操作均按普通 inode 正文读取。
      decode(body, p);
      // 分别恢复当前字节数和允许增长的上界。
      size = body.size;
      max_size = body.max_size;
      // 截断目标和代次成对恢复。
      truncate_size = body.truncate_size;
      truncate_seq = body.truncate_seq;
      // 将固定格式的三个时间戳转回内部时间类型。
      mtime = utime_t(body.mtime);
      atime = utime_t(body.atime);
      ctime = utime_t(body.ctime);
      // 先恢复基础布局，池命名空间由后续版本追加。
      layout.from_legacy(body.layout);
      time_warp_seq = body.time_warp_seq;
    }
    // 快照串没有独立长度头，精确消费公共头声明的字节数。
    ceph::decode_nohead(head.snap_trace_len, snapbl, p);

    // 扩展属性必须占满独立的 middle 段，长度不符触发断言。
    ceph_assert(middle.length() == head.xattr_len);
    // 只有非空属性才需引用该段。
    if (head.xattr_len)
      xattrbl = middle;

    // conditionally decode flock metadata
    // 第二版起即使没有锁也保留锁缓冲区的位置。
    if (header.version >= 2)
      decode(flockbl, p);

    // 第三版加入迁移对端扩展。
    if (header.version >= 3) {
      // 只有导入从这里读对端，导出已在固定正文中读取。
      if (head.op == CEPH_CAP_OP_IMPORT)
	decode(peer, p);
    }

    // 第四版将内联版本和内容一起加入协议。
    if (header.version >= 4) {
      decode(inline_version, p);
      decode(inline_data, p);
    } else {
      // 旧格式缺少这两个字段，显式标记为无内联数据。
      inline_version = CEPH_INLINE_NONE;
    }

    // 第五版提供对象操作的地图屏障。
    if (header.version >= 5) {
      decode(osd_epoch_barrier, p);
    }
    // 第六版允许会话裁剪已确认的刷新历史。
    if (header.version >= 6) {
      decode(oldest_flush_tid, p);
    }
    // 第七版带回发起更新的用户和组。
    if (header.version >= 7) {
      decode(caller_uid, p);
      decode(caller_gid, p);
    }
    // 第八版补全旧布局缺少的池命名空间。
    if (header.version >= 8) {
      decode(layout.pool_ns, p);
    }
    // 第九版补充创建时间与变更属性。
    if (header.version >= 9) {
      decode(btime, p);
      decode(change_attr, p);
    }
    // 第十版起可提示同步和快照刷新状态。
    if (header.version >= 10) {
      decode(flags, p);
    }
    // 第十一版之前保留目录统计的缺失标记。
    if (header.version >= 11) {
      decode(nfiles, p);
      decode(nsubdirs, p);
    }
    // 第十二版分别读取加密上下文和文件信息。
    if (header.version >= 12) {
      decode(fscrypt_auth, p);
      decode(fscrypt_file, p);
    }
    // 第十三版新增子卷归属。
    if (header.version >= 13) {
          decode(subvolume_id, p);
    }
    // 第十四版才读取错误码，旧消息沿用零值。
    if (header.version >= 14) {
      decode(this->oserrno, p);
    }
  }
  // 按对端特性选择可发送的最长兼容前缀。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 每次编码从当前版本开始，遇到不支持的扩展再降级。
    header.version = HEAD_VERSION;
    // 提前计算快照串和独立属性段的字节长度。
    head.snap_trace_len = snapbl.length();
    head.xattr_len = xattrbl.length();

    // 先写公共头，接收端据此选择正文。
    encode(head, payload);
    // 编译期确认导出正文更短，后续补零长度才成立。
    static_assert(sizeof(ceph_mds_caps_non_export_body) >
		  sizeof(ceph_mds_caps_export_body));
    // 导出只在固定区传递迁移对端。
    if (head.op == CEPH_CAP_OP_EXPORT) {
      ceph_mds_caps_export_body body;
      body.peer = peer;
      encode(body, payload);
      // 补齐到普通正文宽度，保持后续字段偏移不变。
      payload.append_zero(sizeof(ceph_mds_caps_non_export_body) -
			  sizeof(ceph_mds_caps_export_body));
    } else {
      ceph_mds_caps_non_export_body body;
      // 普通正文同时传递文件大小和写入上界。
      body.size = size;
      body.max_size = max_size;
      // 保留截断目标与截断序号的对应关系。
      body.truncate_size = truncate_size;
      body.truncate_seq = truncate_seq;
      // 将三个时间转换为固定协议结构。
      mtime.encode_timeval(&body.mtime);
      atime.encode_timeval(&body.atime);
      ctime.encode_timeval(&body.ctime);
      // 先输出旧布局能表示的部分，池命名空间留到扩展区。
      layout.to_legacy(&body.layout);
      body.time_warp_seq = time_warp_seq;
      encode(body, payload);
    }
    // 公共头已有快照字节数，这里不再重复编码长度。
    ceph::encode_nohead(snapbl, payload);

    // 属性交给独立消息段传输，不占用后续扩展的位置。
    middle = xattrbl;

    // conditionally include flock metadata
    // 支持文件锁时写入第二版字段。
    if (features & CEPH_FEATURE_FLOCK) {
      encode(flockbl, payload);
    } else {
      // 无法识别锁字段时在第一版边界终止，后面所有扩展都省略。
      header.version = 1;
      return;
    }

    // 即使本次没有迁移，也要检查对端能否跨过第三版边界。
    if (features & CEPH_FEATURE_EXPORT_PEER) {
      // 仅导入操作在此追加来源能力信息。
      if (head.op == CEPH_CAP_OP_IMPORT)
	encode(peer, payload);
    } else {
      // 缺少对端迁移特性时以第二版结束。
      header.version = 2;
      return;
    }

    // 支持内联数据时把版本和实际内容一同发出。
    if (features & CEPH_FEATURE_MDS_INLINE_DATA) {
      encode(inline_version, payload);
      encode(inline_data, payload);
    } else {
      // 否则保留版本并写空缓冲区占位，后面的字段仍可继续发送。
      encode(inline_version, payload);
      encode(ceph::buffer::list(), payload);
    }

    // 分别传递对象访问屏障和刷新历史裁剪界限。
    encode(osd_epoch_barrier, payload);
    encode(oldest_flush_tid, payload);
    // 附上本次操作的用户和组。
    encode(caller_uid, payload);
    encode(caller_gid, payload);

    // 补齐固定布局以外的命名空间。
    encode(layout.pool_ns, payload);
    // 补发创建时间和单调合并的变更属性。
    encode(btime, payload);
    encode(change_attr, payload);
    // 在目录统计前写入客户端提示位。
    encode(flags, payload);
    // 两个目录计数均保留各自的缺失标记。
    encode(nfiles, payload);
    encode(nsubdirs, payload);
    // 加密上下文先于可选的逻辑长度信息。
    encode(fscrypt_auth, payload);
    encode(fscrypt_file, payload);
    // 按版本追加顺序以子卷和错误码收尾。
    encode(subvolume_id, payload);
    encode(this->oserrno, payload);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
