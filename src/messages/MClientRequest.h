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


#ifndef CEPH_MCLIENTREQUEST_H
#define CEPH_MCLIENTREQUEST_H

/**
 *
 * MClientRequest - container for a client METADATA request.  created/sent by clients.  
 *    can be forwarded around between MDS's.
 *
 *   int client - the originating client
 *   long tid   - transaction id, unique among requests for that client.  probably just a counter!
 *                -> the MDS passes the Request to the Reply constructor, so this always matches.
 *  
 *   int op - the metadata op code.  MDS_OP_RENAME, etc.
 *   int caller_uid, _gid - guess
 * 
 * fixed size arguments are in a union.
 * there's also a string argument, for e.g. symlink().
 *  
 */

#include <list>
#include <map>
#include <ostream>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <utime.h>

#include "include/ceph_features.h"
#include "include/ceph_fs_encoder.h"

#include "common/Formatter.h"
#include "common/filepath.h"
#include "common/strescape.h"

#include "mds/cephfs_features.h"
#include "mds/mdstypes.h" // for feature_bitset_t
#include "mds/metareqid_t.h"

#include "messages/MMDSOp.h"

// 创建快照时单独编码用户提供的元数据，供 Server 从请求数据段取出。
struct SnapPayload {
  // 同一快照内按字符串键保存对应的字符串值。
  std::map<std::string, std::string> metadata;

  // 为键值表添加独立的结构版本与长度边界。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    // 整张表写入本次快照的数据段。
    encode(metadata, bl);
    ENCODE_FINISH(bl);
  }

  // 按快照负载自身的版本恢复元数据。
  void decode(ceph::buffer::list::const_iterator &iter) {
    DECODE_START(1, iter);
    // 迭代器消费键值表后由结构尾部校准位置。
    decode(metadata, iter);
    DECODE_FINISH(iter);
  }
  void dump(ceph::Formatter *f) const {
    for (const auto &i : metadata) {
      f->dump_string(i.first.c_str(), i.second);
    }
  }
  static std::list<SnapPayload> generate_test_instances() {
    std::list<SnapPayload> o;
    o.emplace_back();
    o.emplace_back();
    o.back().metadata["key1"] = "val1";
    o.back().metadata["key2"] = "val2";
    return o;
  }
};

WRITE_CLASS_ENCODER(SnapPayload)

// metadata ops.

// 元数据请求用原始发送者和事务号标识，路径、操作参数与附带归还共享这次身份。
class MClientRequest final : public MMDSOp {
private:
  // 外层第六版追加加密信息，内部请求头另有版本。
  static constexpr int HEAD_VERSION = 6;
  static constexpr int COMPAT_VERSION = 1;

  // 第二参数在线上沿用路径外形，解码时由操作码决定是否只取字符串。
  static bool op_path2_is_string(int op) {
    switch (op) {
    // 链接目标、属性名和目录遍历位置都应保留原字符串。
    case CEPH_MDS_OP_SYMLINK:
    case CEPH_MDS_OP_GETVXATTR:
    case CEPH_MDS_OP_SETXATTR:
    case CEPH_MDS_OP_RMXATTR:
    case CEPH_MDS_OP_READDIR:
    case CEPH_MDS_OP_LSSNAP:
    case CEPH_MDS_OP_READDIR_SNAPDIFF:
      return true;
    default:
      // 其他操作按带起始 inode 的路径恢复第二参数。
      return false;
    }
  }

public:
  // 固定头保存操作联合体和查重信息，Server 可将已完成的创建类请求改为查询。
  mutable struct ceph_mds_request_head head; /* XXX HACK! */
  // 客户端给出的操作时间，区别于 MDS 收到请求的时刻。
  utime_t stamp;
  // 目标 MDS 支持的文件系统特性，仅用于选择发送头格式。
  feature_bitset_t mds_features;

  // 随请求归还部分能力，还可同时归还具名目录项租约。
  struct Release {
    // 固定记录含能力身份、序号和名称字节数，编码时更新长度。
    mutable ceph_mds_request_release item;
    // 非空时供 Locker 在目录中定位需释放租约的名称。
    // 附带归还先移除该客户端的目录项租约，再核对 inode 能力，后者过期也不会撤销前一步。
    std::string dname;

    // 解码批次时先构造空记录。
    Release() : item(), dname() {}
    // 将客户端选出的能力状态与对应名称保存在同一项中。
    Release(const ceph_mds_request_release& rel, std::string name) :
      item(rel), dname(name) {}

    // 头中已有名称长度，名称本身不再带长度前缀。
    void encode(ceph::buffer::list& bl) const {
      using ceph::encode;
      // 以实际字节数覆盖旧长度，保证下一项起点正确。
      item.dname_len = dname.length();
      encode(item, bl);
      // 空名称不占用任何额外字节。
      ceph::encode_nohead(dname, bl);
    }
    // 先读固定记录，再按其声明的字节数截取名称。
    void decode(ceph::buffer::list::const_iterator& bl) {
      using ceph::decode;
      decode(item, bl);
      // 仅消费当前条目的名称，后续记录共用此迭代器。
      ceph::decode_nohead(item.dname_len, dname, bl);
    }

    void dump(ceph::Formatter *f) const {
      f->dump_string("dname", dname);
      f->dump_unsigned("ino", item.ino);
      f->dump_unsigned("cap_id", item.cap_id);
      f->dump_unsigned("caps", item.caps);
      f->dump_unsigned("wanted", item.wanted);
      f->dump_unsigned("seq", item.seq);
      f->dump_unsigned("issue_seq", item.issue_seq);
      f->dump_unsigned("mseq", item.mseq);
      f->dump_unsigned("dname_seq", item.dname_seq);
      f->dump_unsigned("dname_len", item.dname_len);
    }

    static std::list<Release> generate_test_instances() {
      std::list<Release> ls;
      ls.emplace_back();
      ls.emplace_back();
      ls.back().item.dname_len = 4;
      ls.back().dname = "test";
      return ls;
    }
  };
  // Server 在分派前消费非重放客户端请求的归还列表，处理后清空以免重入重复归还。
  mutable std::vector<Release> releases; /* XXX HACK! */

  // 显式区分无参数、第二路径和原始字符串，读取时须与操作码约定一致。
  using SecondaryArg = std::variant<std::monostate, filepath, std::string>;

  // path arguments
  // 主路径同时携带起始 inode 与其下的相对路径。
  filepath path;
  // 第二参数的内存类型不会额外写入线上格式。
  SecondaryArg arg2;
  // 目录项的备用名称，与第二路径分开传输。
  std::string alternate_name;
  // 调用者的附加组列表，供 MDS 校验访问权限。
  std::vector<uint64_t> gid_list;

  // 创建或设置属性时附带的加密上下文。
  std::vector<uint8_t> fscrypt_auth;
  // 文件级加密信息独立于上下文传递。
  std::vector<uint8_t> fscrypt_file;

  /* XXX HACK */
  // 本地标记表示已进入恢复队列，和线上重放标志独立。
  mutable bool queued_for_replay = false;

protected:
  // cons
  // 接收时先建立默认请求头，等待消息正文补齐。
  MClientRequest()
    : MMDSOp(CEPH_MSG_CLIENT_REQUEST, HEAD_VERSION, COMPAT_VERSION) {
    // 清空联合体和计数，所有者先设为未指定。
    memset(&head, 0, sizeof(head));
    head.owner_uid = -1;
    head.owner_gid = -1;
  }
  // 发送时同时指定元数据操作与目标支持的头部特性。
  MClientRequest(int op, feature_bitset_t features = 0)
    : MMDSOp(CEPH_MSG_CLIENT_REQUEST, HEAD_VERSION, COMPAT_VERSION) {
    memset(&head, 0, sizeof(head));
    // 后续按操作码解释联合体和第二参数。
    head.op = op;
    mds_features = features;
    // 调用身份和新对象属主可以不同，未设置的属主保留哨兵值。
    head.owner_uid = -1;
    head.owner_gid = -1;
  }
  ~MClientRequest() final {}

public:
  // 记录客户端选择目标时使用的 MDSMap 版本。
  void set_mdsmap_epoch(epoch_t e) { head.mdsmap_epoch = e; }
  // 供 Server 与当前元数据地图比较。
  epoch_t get_mdsmap_epoch() const { return head.mdsmap_epoch; }
  // 仅设置扩展属性的参数包含此 OSDMap 版本。
  epoch_t get_osdmap_epoch() const {
    // 其他操作共享这段联合体，禁止按设置属性的布局读取。
    ceph_assert(head.op == CEPH_MDS_OP_SETXATTR);
    // 第三版之前没有该参数，返回零表示未提供。
    if (header.version >= 3)
      return head.args.setxattr.osdmap_epoch;
    else
      return 0;
  }
  // 写入设置扩展属性时参考的对象存储地图版本。
  void set_osdmap_epoch(epoch_t e) {
    // 避免覆盖其他操作的联合体成员。
    ceph_assert(head.op == CEPH_MDS_OP_SETXATTR);
    head.args.setxattr.osdmap_epoch = e;
  }

  // 用原始来源和事务号生成 MDCache 登记在途请求的键。
  // 同键已由对端请求占用时等它结束再投递，若已有客户端请求则丢弃新到的副本。
  metareqid_t get_reqid() const {
    // FIXME: for now, assume clients always have 1 incarnation
    return metareqid_t(get_orig_source(), header.tid); 
  }

  /*bool open_file_mode_is_readonly() {
    return file_mode_is_readonly(ceph_flags_to_mode(head.args.open.flags));
    }*/
  // 除写操作位外，打开时创建或截断也可能修改元数据。
  bool may_write() const {
    return
      (head.op & CEPH_MDS_OP_WRITE) || 
      (head.op == CEPH_MDS_OP_OPEN && (head.args.open.flags & (O_CREAT|O_TRUNC)));
  }

  // 取得请求行为标志，各标志可同时存在。
  int get_flags() const {
    return head.flags;
  }
  // 线上重放位使 Server 查完成记录并跳过附带归还。
  // 已完成的普通重试可能仍需查询新建对象以补齐轨迹，不能一律直接返回空轨迹成功。
  bool is_replay() const {
    return get_flags() & CEPH_MDS_FLAG_REPLAY;
  }
  // 识别客户端声明的异步操作，独立于应答是否安全。
  bool is_async() const {
    return get_flags() & CEPH_MDS_FLAG_ASYNC;
  }

  // normal fields
  // 保存操作时间供服务端使用。
  void set_stamp(utime_t t) { stamp = t; }
  // 告知会话仍需保留的最早请求号，允许裁剪更旧的完成记录。
  void set_oldest_client_tid(ceph_tid_t t) { head.oldest_client_tid = t; }
  // 转发时推进跳数，供客户端检测循环或回绕。
  void inc_num_fwd() { head.ext_num_fwd = head.ext_num_fwd + 1; }
  // 重试次数与转发跳数分别跟踪。
  void set_retry_attempt(int a) { head.ext_num_retry = a; }
  // 复制主路径及其起始 inode。
  void set_filepath(const filepath& fp) { path = fp; }
  // 将第二参数设置为需要路径解析的对象。
  void set_filepath2(const filepath& fp) { arg2 = fp; }
  // 复制字符串内容，不依赖调用方视图的生命周期。
  void set_string2(std::string_view s) { arg2 = std::string(s); }
  // 设置执行权限检查所用的用户身份。
  void set_caller_uid(unsigned u) { head.caller_uid = u; }
  // 设置调用者的主组。
  void set_caller_gid(unsigned g) { head.caller_gid = g; }
  // 从调用者数组追加指定数量的附加组。
  void set_gid_list(int count, const gid_t *gids) {
    // 预留元素空间，不清除已有组。
    gid_list.reserve(count);
    // 按传入顺序复制每个组号，消息不保留数组指针。
    for (int i = 0; i < count; ++i) {
      gid_list.push_back(gids[i]);
    }
  }
  // 要求应答附带目录项信息，供客户端更新名称缓存。
  void set_dentry_wanted() {
    head.flags = head.flags | CEPH_MDS_FLAG_WANT_DENTRY;
  }
  // 标记恢复重放，保留已有的目录项等请求位。
  void set_replayed_op() {
    head.flags = head.flags | CEPH_MDS_FLAG_REPLAY;
  }
  // 在已有标志上叠加异步请求位。
  void set_async_op() {
    head.flags = head.flags | CEPH_MDS_FLAG_ASYNC;
  }

  // 接管字符串参数作为备用名称。
  void set_alternate_name(std::string _alternate_name) {
    alternate_name = std::move(_alternate_name);
  }
  // 从密文缓冲区的字符指针构造名称，此处按字符串终止符确定长度。
  void set_alternate_name(bufferptr&& cipher) {
    alternate_name = std::move(cipher.c_str());
  }

  // 取出客户端记录的操作时间。
  utime_t get_stamp() const { return stamp; }
  // Server 用此下界清理会话已完成请求表。
  ceph_tid_t get_oldest_client_tid() const { return head.oldest_client_tid; }
  // 返回扩展跳数，构造转发通知时在此基础上加一。
  int get_num_fwd() const { return head.ext_num_fwd; }
  // 非零时即使没有重放位也会检查已完成事务。
  int get_retry_attempt() const { return head.ext_num_retry; }
  // 供 Server 选择具体元数据操作的处理函数。
  int get_op() const { return head.op; }
  // 读取发起调用的用户编号。
  unsigned get_caller_uid() const { return head.caller_uid; }
  // 读取权限检查使用的主组编号。
  unsigned get_caller_gid() const { return head.caller_gid; }
  // 读取新对象的属主，旧头解码时由调用者身份补齐。
  unsigned get_owner_uid() const { return head.owner_uid; }
  // 读取新对象的所属组。
  unsigned get_owner_gid() const { return head.owner_gid; }
  // 借用消息内的附加组数组，避免再次复制。
  const std::vector<uint64_t>& get_caller_gid_list() const { return gid_list; }

  // 仅取得路径文本，不包含起始 inode。
  std::string_view get_path() const { return path.get_path(); }
  // 路径遍历需要起始 inode 时取得完整对象。
  const filepath& get_filepath() const { return path; }
  // 调用方须确认第二参数确为路径，空变体也不能直接取出。
  const filepath& get_filepath2() const {
    return std::get<filepath>(arg2);
  }
  // 按字符串操作的约定取得第二参数。
  std::string_view get_string2() const {
    // 未设置参数时允许以空串表示。
    if (std::holds_alternative<std::monostate>(arg2)) {
      return "";
    } else {
      // 其余情况要求实际保存字符串，不隐式转换路径。
      return std::get<std::string>(arg2);
    }
  }
  // 返回与消息同寿命的备用名称视图。
  std::string_view get_alternate_name() const { return std::string_view(alternate_name); }

  // 返回目录项请求位的掩码值，非零表示需要。
  int get_dentry_wanted() const { return get_flags() & CEPH_MDS_FLAG_WANT_DENTRY; }

  // 恢复队列记录本地排队事实，不改变重发到线上的标志。
  void mark_queued_for_replay() const { queued_for_replay = true; }
  // 提前结束已排队请求时据此决定是否推进下一条重放。
  bool is_queued_for_replay() const { return queued_for_replay; }

  // 先统一新旧固定头，再解析两个路径槽和按版本追加的尾部。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();

    // 第四版开始使用可区分内部版本的请求头。
    if (header.version >= 4) {
      decode(head, p);
    } else {
      struct ceph_mds_request_head_legacy old_mds_head;

      // 老客户端发送固定布局，按旧尺寸消费后再转换。
      decode(old_mds_head, p);
      copy_from_legacy_head(&head, &old_mds_head);
      // 内部版本零表示从旧布局补出的请求。
      head.version = 0;

      // 把旧窄计数提升到后续逻辑统一使用的扩展字段。
      head.ext_num_retry = head.num_retry;
      head.ext_num_fwd = head.num_fwd;

      // 旧格式无法单独指定属主，以调用者身份代填。
      head.owner_uid = head.caller_uid;
      head.owner_gid = head.caller_gid;

      /* Can't set the btime from legacy struct */
      // 仅设置属性操作允许修改该联合体分支。
      if (head.op == CEPH_MDS_OP_SETATTR) {
	int localmask = head.args.setattr.mask;

	// 清除设置创建时间的请求位，避免把缺失值当作有效更新。
	localmask &= ~CEPH_SETATTR_BTIME;

	// 同时清零时间并回写修正后的属性掩码。
	head.args.setattr.btime = { ceph_le32(0), ceph_le32(0) };
	head.args.setattr.mask = localmask;
      }
    }

    // 读取主路径后才到第二参数的公共槽位。
    decode(path, p);

    // 字符串操作也需消费路径版本和起始编号占位。
    if (op_path2_is_string(head.op)) {
      __u8 struct_v;
      inodeno_t ino;
      std::string s;
      // 跳过两个头字段，原样保留尾随字符串。
      decode(struct_v, p);
      decode(ino, p);
      decode(s, p);
      arg2 = std::move(s);
    } else {
      filepath fp;
      decode(fp, p);
      // 路径文本为空但起始 inode 非零时仍表示有效对象。
      if (!fp.empty() || fp.get_ino() != 0) {
        arg2 = std::move(fp);
      } else {
        // 两部分都为空才恢复无参数状态。
        arg2 = std::monostate{};
      }
    }
    // 按请求头声明的条目数取回附带归还，不另读容器长度。
    ceph::decode_nohead(head.num_releases, releases, p);
    // 第二版开始携带操作时间。
    if (header.version >= 2)
      decode(stamp, p);
    // 附加组从第四版开始出现，第三版只改了操作参数。
    if (header.version >= 4) // epoch 3 was for a ceph_mds_request_args change
      decode(gid_list, p);
    // 第五版才有备用名称。
    if (header.version >= 5)
      decode(alternate_name, p);
    // 第六版按上下文、文件信息的顺序恢复加密字段。
    if (header.version >= 6) {
      decode(fscrypt_auth, p);
      decode(fscrypt_file, p);
    }
  }

  // 先按目标能力选定头布局，再保持路径槽和附带归还的位置一致。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 归还向量没有独立计数，发送前必须同步到固定头。
    head.num_releases = releases.size();
    /*
     * If the peer is old version, we must skip all the
     * new members, because the old version of MDS or
     * client will just copy the 'head' memory and isn't
     * that smart to skip them.
     */
    // 不支持宽计数的目标只接收第一版内部头。
    if (!mds_features.test(CEPHFS_FEATURE_32BITS_RETRY_FWD)) {
      head.version = 1;
    // 支持宽计数但不能区分属主的目标使用第二版。
    } else if (!mds_features.test(CEPHFS_FEATURE_HAS_OWNER_UIDGID)) {
      head.version = 2;
    } else {
      // 两项能力都具备才使用当前内部头版本。
      head.version = CEPH_MDS_REQUEST_HEAD_VERSION;
    }

    // 连接的创建时间特性另行决定是否能使用新版头结构。
    if (features & CEPH_FEATURE_FS_BTIME) {
      encode(head, payload);
    } else {
      struct ceph_mds_request_head_legacy old_mds_head;

      // 旧对端按固定尺寸读取，先转换再写入旧结构。
      copy_to_legacy_head(&old_mds_head, &head);
      encode(old_mds_head, payload);
    }

    // 主路径在两种头格式后都占用第一个路径槽。
    encode(path, payload);

    // 真正的第二路径直接保留起始 inode。
    if (auto* fp = std::get_if<filepath>(&arg2)) {
      encode(*fp, payload);
    // 字符串借用第一版路径结构，起始 inode 固定为零。
    } else if (auto* str = std::get_if<std::string>(&arg2)) {
      encode((__u8)1, payload);
      encode((inodeno_t)0, payload);
      encode(*str, payload);
    } else {
      // 即使没有第二参数也写完整空路径，避免错读后续归还记录。
      encode((__u8)1, payload);
      encode((inodeno_t)0, payload);
      encode(std::string_view(), payload);
    }
    // 条目数已在固定头中，直接顺序写出各项。
    ceph::encode_nohead(releases, payload);
    // 按引入顺序追加时间、附加组和备用名称。
    encode(stamp, payload);
    encode(gid_list, payload);
    encode(alternate_name, payload);
    // 加密上下文及文件附加信息位于第六版尾部。
    encode(fscrypt_auth, payload);
    encode(fscrypt_file, payload);
  }

  std::string_view get_type_name() const override { return "creq"; }
  void print(std::ostream& out) const override {
    out << "client_request(" << get_orig_source()
	<< ":" << get_tid()
	<< " " << ceph_mds_op_name(get_op());
    if (IS_CEPH_MDS_OP_NEWINODE(head.op)) {
      out << " owner_uid=" << head.owner_uid
	  << ", owner_gid=" << head.owner_gid;
    }
    if (head.op == CEPH_MDS_OP_GETATTR)
      out << " " << ccap_string(head.args.getattr.mask);
    if (head.op == CEPH_MDS_OP_SETATTR) {
      if (head.args.setattr.mask & CEPH_SETATTR_MODE)
	out << " mode=0" << std::oct << head.args.setattr.mode << std::dec;
      if (head.args.setattr.mask & CEPH_SETATTR_UID)
	out << " uid=" << head.args.setattr.uid;
      if (head.args.setattr.mask & CEPH_SETATTR_GID)
	out << " gid=" << head.args.setattr.gid;
      if (head.args.setattr.mask & CEPH_SETATTR_SIZE)
	out << " size=" << head.args.setattr.size;
      if (head.args.setattr.mask & CEPH_SETATTR_MTIME)
	out << " mtime=" << utime_t(head.args.setattr.mtime);
      if (head.args.setattr.mask & CEPH_SETATTR_ATIME)
	out << " atime=" << utime_t(head.args.setattr.atime);
    }
    if (head.op == CEPH_MDS_OP_SETFILELOCK ||
	head.op == CEPH_MDS_OP_GETFILELOCK) {
      out << " rule " << (int)head.args.filelock_change.rule
	  << ", type " << (int)head.args.filelock_change.type
	  << ", owner " << head.args.filelock_change.owner
	  << ", pid " << head.args.filelock_change.pid
	  << ", start " << head.args.filelock_change.start
	  << ", length " << head.args.filelock_change.length
	  << ", wait " << (int)head.args.filelock_change.wait;
    }
    //if (!get_filepath().empty()) 
    out << " " << get_filepath();
    if (alternate_name.size())
      out << " (" << alternate_name << ") ";
    if (std::holds_alternative<filepath>(arg2)) {
      out << " path2='" << binstrprint(get_filepath2().get_path(), 128) << "'";
    } else if (std::holds_alternative<std::string>(arg2)) {
      out << " arg2='" << binstrprint(get_string2(), 128) << "'";
    }
    if (stamp != utime_t())
      out << " " << stamp;
    if (head.ext_num_fwd)
      out << " FWD=" << (int)head.ext_num_fwd;
    if (head.ext_num_retry)
      out << " RETRY=" << (int)head.ext_num_retry;
    if (is_async())
      out << " ASYNC";
    if (is_replay())
      out << " REPLAY";
    if (queued_for_replay)
      out << " QUEUED_FOR_REPLAY";
    out << " caller_uid=" << head.caller_uid
	<< ", caller_gid=" << head.caller_gid
	<< '{';
    for (auto i = gid_list.begin(); i != gid_list.end(); ++i)
      out << *i << ',';
    out << '}'
	<< ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

WRITE_CLASS_ENCODER(MClientRequest::Release)

#endif
