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


#ifndef CEPH_MCLIENTREPLY_H
#define CEPH_MCLIENTREPLY_H

#include <list>
#include <map>
#include <ostream>
#include <set>
#include <string>
#include <vector>

#include "MMDSOp.h"

#include "include/errorcode32.h"
#include "include/fs_types.h"
#include "include/mempool.h"
#include "MClientRequest.h"

#include "msg/Message.h"
#include "include/ceph_features.h"
#include "include/cephfs/types.h" // for frag_info_t, nest_info_t, optmetadata_client_t, quota_info_t, vinodeno_t
#include "include/container_ios.h"
#include "include/frag.h" // for frag_t, fragtree_t
#include "include/interval_set.h"
#include "common/errno.h"
#include "common/strescape.h"
#include "mds/mdstypes.h" // for CDIR_AUTH_PARENT

/***
 *
 * MClientReply - container message for MDS reply to a client's MClientRequest
 *
 * key fields:
 *  long tid - transaction id, so the client can match up with pending request
 *  int result - error code, or fh if it was open
 *
 * for most requests:
 *  trace is a vector of InodeStat's tracing from root to the file/dir/whatever
 *  the operation referred to, so that the client can update it's info about what
 *  metadata lives on what MDS.
 *
 * for readdir replies:
 *  dir_contents is a vector of InodeStat*'s.  
 * 
 * that's mostly it, i think!
 *
 */


// 客户端从应答轨迹或目录内容中取得名称缓存的租约。
struct LeaseStat {
  // this matches ceph_mds_reply_lease
  // 租约授予的权限位，零值不授予权限。
  __u16 mask = 0;
  // 相对有效时长以毫秒计，客户端据此计算到期时间。
  __u32 duration_ms = 0;
  // 租约序号用于区分新授权和迟到的撤销。
  __u32 seq = 0;
  // 新版租约可同时返回目录项的备用名称。
  std::string alternate_name;

  // 空租约从零权限和零时长开始。
  LeaseStat() = default;
  // 用已知权限、毫秒时长和代次构建租约。
  LeaseStat(__u16 msk, __u32 dur, __u32 sq) : mask{msk}, duration_ms{dur}, seq{sq} {}

  // 根据调用者指定的应答编码方式消费一条租约。
  void decode(ceph::buffer::list::const_iterator &bl, const uint64_t features) {
    using ceph::decode;
    // 全一是启用带版本结构的约定值。
    if (features == (uint64_t)-1) {
      DECODE_START(2, bl);
      // 先恢复权限、有效时长和撤销所需的序号。
      decode(mask, bl);
      decode(duration_ms, bl);
      decode(seq, bl);
      // 第二版起才有可变长度的备用名称。
      if (struct_v >= 2)
        decode(alternate_name, bl);
      DECODE_FINISH(bl);
    }
    else {
      // 旧格式没有结构头和备用名称，读完序号即止。
      decode(mask, bl);
      decode(duration_ms, bl);
      decode(seq, bl);
    }
  }
};

inline std::ostream& operator<<(std::ostream& out, const LeaseStat& l) {
  out << "lease(mask " << l.mask << " dur " << l.duration_ms;
  if (l.alternate_name.size()) {
    out << " altn " << binstrprint(l.alternate_name, 128) << ")";
  }
  return out << ")";
}

// 目录分片的位置提示供客户端修正后续请求的路由。
struct DirStat {
  // mds distribution hints
  // 当前分布信息对应的目录分片。
  frag_t frag;
  // 负责该分片的权威 MDS，允许用特殊值表示继承。
  __s32 auth;
  // 保存该分片分布涉及的 MDS 编号集合。
  std::set<__s32> dist;
  
  // 尚无独立路由信息时默认继承父级权威。
  DirStat() : auth(CDIR_AUTH_PARENT) {}
  // 从应答当前位置直接构造分片路由。
  DirStat(ceph::buffer::list::const_iterator& p, const uint64_t features) {
    decode(p, features);
  }

  // 两种布局的字段顺序相同，只有新版含结构边界。
  void decode(ceph::buffer::list::const_iterator& p, const uint64_t features) {
    using ceph::decode;
    // 全一要求消费带长度和版本的封装。
    if (features == (uint64_t)-1) {
      DECODE_START(1, p);
      // 先定位分片，再读取其权威与分布集合。
      decode(frag, p);
      decode(auth, p);
      decode(dist, p);
      DECODE_FINISH(p);
    }
    else {
      // 旧客户端布局直接从分片开始，不能多消费结构头。
      decode(frag, p);
      decode(auth, p);
      decode(dist, p);
    }
  }

  // see CDir::encode_dirstat for encoder.
};

// 客户端从轨迹或目录条目恢复一个特定快照版本的 inode 缓存信息。
struct InodeStat {
  // 指定客户端解析单项可选元数据所用的类型与分配器。
  using optmetadata_singleton_client_t = optmetadata_singleton<optmetadata_client_t<std::allocator>,std::allocator>;

  // 以 inode 号和快照号共同区分缓存实例。
  vinodeno_t vino;
  // 设备特殊文件的设备号。
  uint32_t rdev = 0;
  // 本条 inode 属性对应的版本。
  version_t version = 0;
  // 扩展属性可独立于 inode 版本更新。
  version_t xattr_version = 0;
  // 随属性一起授予的客户端能力。
  ceph_mds_reply_cap cap;
  // 文件对象布局，池命名空间在基础布局之外传递。
  file_layout_t layout;
  // 依次保存状态变更、创建、修改、访问和快照创建时间。
  utime_t ctime, btime, mtime, atime, snap_btime;
  // 时间调整代次参与客户端时间合并。
  uint32_t time_warp_seq = 0;
  // 文件当前大小和允许写入上界，均以字节计。
  uint64_t size = 0, max_size = 0;
  // 客户端据此判断变更属性是否推进。
  uint64_t change_attr = 0;
  // 上次截断指定的目标字节位置。
  uint64_t truncate_size = 0;
  // 用于排除更早截断前的尺寸更新。
  uint32_t truncate_seq = 0;
  // 文件类型与权限、属主、属组和硬链接计数。
  uint32_t mode = 0, uid = 0, gid = 0, nlink = 0;
  // 当前目录直属文件和子目录的计数。
  frag_info_t dirstat;
  // 包含子树用量、变更时间及新版快照数。
  nest_info_t rstat;

  // 名称哈希映射到目录分片所需的分裂树。
  fragtree_t dirfragtree;
  // 符号链接的目标文本。
  std::string  symlink;   // symlink content (if symlink)

  // 目录名称哈希所用的布局信息。
  ceph_dir_layout dir_layout;

  // 扩展属性原始编码，供缓存更新时解析。
  ceph::buffer::list xattrbl;

  // 与 inode 一起返回的小文件内容。
  ceph::buffer::list inline_data;
  // 标识内联内容的版本或无内联数据状态。
  version_t inline_version;

  // 与递归用量配套的配额限制。
  quota_info_t quota;

  // 目录固定到的 MDS 编号或缺失标记。
  mds_rank_t dir_pin;
  // 快照创建时附加的键值信息。
  std::map<std::string,std::string> snap_metadata;

  // 判断是否存在文件加密上下文的依据。
  std::vector<uint8_t> fscrypt_auth;
  // 文件级加密信息，可包含逻辑字节长度。
  std::vector<uint8_t> fscrypt_file;

  // 按项组织的可选 inode 元数据。
  optmetadata_multiton<optmetadata_singleton_client_t,std::allocator> optmetadata;
  // 该 inode 所属子卷的编号。
  inodeno_t subvolume_id;

 public:
  // 允许先建立接收对象，之后再解码具体属性。
  InodeStat() {}
  // 顺序解析多条目录记录时从共享迭代器取出当前项。
  InodeStat(ceph::buffer::list::const_iterator& p, const uint64_t features) {
    decode(p, features);
  }

  void print(std::ostream& os) const {
    os << "InodeStat(... " << optmetadata << ")";
  }

  // 按应答编码约定选择结构版本或逐项连接特性，二者不能混读。
  void decode(ceph::buffer::list::const_iterator &p, const uint64_t features) {
    using ceph::decode;
    // 全一表示后续字段由结构自身的版本决定。
    if (features == (uint64_t)-1) {
      DECODE_START(9, p);
      // 先恢复对象和快照身份，后面的属性都归入这个缓存键。
      decode(vino.ino, p);
      decode(vino.snapid, p);
      // 区分设备号、普通属性版本和扩展属性版本。
      decode(rdev, p);
      decode(version, p);
      decode(xattr_version, p);
      // 取出与这次属性视图一同签发的能力。
      decode(cap, p);
      {
        ceph_file_layout legacy_layout;
        // 基础布局仍以旧结构传输，转换后再补命名空间。
        decode(legacy_layout, p);
        layout.from_legacy(legacy_layout);
      }
      // 三个常规时间按协议顺序读取，创建时间在后段。
      decode(ctime, p);
      decode(mtime, p);
      decode(atime, p);
      // 在文件大小之前读取时间调整代次。
      decode(time_warp_seq, p);
      // 恢复当前长度和写入上限。
      decode(size, p);
      decode(max_size, p);
      // 截断位置与序号配对，供客户端合并并发大小更新。
      decode(truncate_size, p);
      decode(truncate_seq, p);
      // 恢复类型、权限和所有权，以及链接数。
      decode(mode, p);
      decode(uid, p);
      decode(gid, p);
      decode(nlink, p);
      // 先读直属计数，避免混入后面的递归统计。
      decode(dirstat.nfiles, p);
      decode(dirstat.nsubdirs, p);
      // 子树用量按字节、文件数、目录数和变更时间排列。
      decode(rstat.rbytes, p);
      decode(rstat.rfiles, p);
      decode(rstat.rsubdirs, p);
      decode(rstat.rctime, p);
      // 分片树、链接目标和目录布局均在属性缓冲区之前。
      decode(dirfragtree, p);
      decode(symlink, p);
      decode(dir_layout, p);
      // 按独立缓冲区边界取出扩展属性。
      decode(xattrbl, p);
      // 带版本的基本格式已经包含内联版本和内容。
      decode(inline_version, p);
      decode(inline_data, p);
      // 配额之后的池命名空间补齐文件布局。
      decode(quota, p);
      decode(layout.pool_ns, p);
      // 单独恢复创建时间及变更属性。
      decode(btime, p);
      decode(change_attr, p);
      // 第二版起可获知目录固定策略。
      if (struct_v > 1) {
        decode(dir_pin, p);
      } else {
        // 缺少固定信息时以无数据标记区别于有效的零号 MDS。
        dir_pin = -ENODATA;
      }
      // 第三版以前未提供快照创建时间。
      if (struct_v >= 3) {
        decode(snap_btime, p);
      } // else remains zero
      // 第四版起递归统计才包含快照总数。
      if (struct_v >= 4) {
        decode(rstat.rsnaps, p);
      } // else remains zero
      // 第五版追加快照键值表。
      if (struct_v >= 5) {
        decode(snap_metadata, p);
      }
      // 第六版保留单独的加密布尔位，必须消费才能对齐后续字段。
      if (struct_v >= 6) {
        bool fscrypt_flag;

        decode(fscrypt_flag, p); // ignore this
      }
      // 第七版才提供实际加密上下文和文件信息。
      if (struct_v >= 7) {
        decode(fscrypt_auth, p);
        decode(fscrypt_file, p);
      }
      // 第八版开始携带可选元数据集合。
      if (struct_v >= 8) {
        decode(optmetadata, p);
      }
       // 第九版补充子卷归属。
       if (struct_v >= 9) {
         decode(subvolume_id, p);
       }
      // 按结构边界结束本项，继续读取下一条记录。
      DECODE_FINISH(p);
    }
    else {
      // 旧布局没有结构头，直接从对象和快照编号起读。
      decode(vino.ino, p);
      decode(vino.snapid, p);
      // 按固定次序恢复设备号、版本和授予的能力。
      decode(rdev, p);
      decode(version, p);
      decode(xattr_version, p);
      decode(cap, p);
      {
        ceph_file_layout legacy_layout;
        // 旧布局也要先转换为内部文件布局。
        decode(legacy_layout, p);
        layout.from_legacy(legacy_layout);
      }
      // 时间字段后紧跟时间调整序号。
      decode(ctime, p);
      decode(mtime, p);
      decode(atime, p);
      decode(time_warp_seq, p);
      // 文件大小、写入上界和截断状态组成一组。
      decode(size, p);
      decode(max_size, p);
      decode(truncate_size, p);
      decode(truncate_seq, p);
      // 权限、身份和链接数位于目录统计之前。
      decode(mode, p);
      decode(uid, p);
      decode(gid, p);
      decode(nlink, p);
      // 直属项计数只包含当前目录这一层。
      decode(dirstat.nfiles, p);
      decode(dirstat.nsubdirs, p);
      // 递归统计在旧格式中止于子树变更时间。
      decode(rstat.rbytes, p);
      decode(rstat.rfiles, p);
      decode(rstat.rsubdirs, p);
      decode(rstat.rctime, p);
      // 分片树和符号链接目标不受目录哈希特性控制。
      decode(dirfragtree, p);
      decode(symlink, p);
      // 只有协商了目录哈希布局才能继续消费该结构。
      if (features & CEPH_FEATURE_DIRLAYOUTHASH)
        decode(dir_layout, p);
      else
        // 缺少该特性时清零布局，保持扩展属性的读取位置。
        memset(&dir_layout, 0, sizeof(dir_layout));

      // 扩展属性在旧格式下也始终占一个缓冲区。
      decode(xattrbl, p);

      // 支持内联数据才读取版本和内容两个字段。
      if (features & CEPH_FEATURE_MDS_INLINE_DATA) {
        decode(inline_version, p);
        decode(inline_data, p);
      } else {
        // 没有内联字段时显式标记为无内联数据。
        inline_version = CEPH_INLINE_NONE;
      }

      // 仅当对端支持配额才读取限制。
      if (features & CEPH_FEATURE_MDS_QUOTA)
        decode(quota, p);
      else
        // 否则恢复默认配额，不能沿用先前的限制。
        quota = quota_info_t{};

      // 第二版文件布局特性允许附加池命名空间。
      if ((features & CEPH_FEATURE_FS_FILE_LAYOUT_V2))
        decode(layout.pool_ns, p);

      // 创建时间和变更属性共用同一特性开关。
      if ((features & CEPH_FEATURE_FS_BTIME)) {
        decode(btime, p);
        decode(change_attr, p);
      } else {
        // 旧对端未发送时两者都按零值处理。
        btime = utime_t();
        change_attr = 0;
      }
    }
  }
  
  // see CInode::encode_inodestat for encoder.
};

// 创建应答将本次新对象编号和可供后续分配的编号区间分开返回。
struct openc_response_t {
  // 本次创建使用的 inode 号，零表示未填入新编号。
  _inodeno_t			created_ino{0};
  // 委托客户端后续使用的编号范围。
  interval_set<inodeno_t>	delegated_inos;

public:
  // 把实际创建结果与额外委托区间封入同一版本结构。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    ENCODE_START(1, 1, bl);
    // 单个已用编号先于可用区间写入。
    encode(created_ino, bl);
    encode(delegated_inos, bl);
    ENCODE_FINISH(bl);
  }
  // 从操作专用应答段恢复创建结果。
  void decode(ceph::buffer::list::const_iterator &p) {
    using ceph::decode;
    DECODE_START(1, p);
    // 先取得本次结果，再取可用于后续请求的委托集合。
    decode(created_ino, p);
    decode(delegated_inos, p);
    DECODE_FINISH(p);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("created_ino", created_ino);
    f->dump_stream("delegated_inos") << delegated_inos;
  }
  static std::list<openc_response_t> generate_test_instances() {
    std::list<openc_response_t> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().created_ino = 1;
    ls.back().delegated_inos.insert(1, 10);
    return ls;
  }
} __attribute__ ((__may_alias__));
WRITE_CLASS_ENCODER(openc_response_t)

// 事务号关联原请求，结果码表示操作结果，安全位单独表示能否结束跟踪。
class MClientReply final : public MMDSOp {
public:
  // reply data
  // 固定头还指明轨迹是否含目录项和目标 inode。
  struct ceph_mds_reply_head head {};
  // 供客户端更新目录路由、名称租约及目标属性的轨迹。
  // Server 在签发租约前释放非读锁，已提前应答时最终确认不会再签发一次。
  ceph::buffer::list trace_bl;
  // 按操作解释的附加结果，例如创建编号或目录内容。
  ceph::buffer::list extra_bl;
  // 客户端更新快照域所需的独立追踪数据。
  ceph::buffer::list snapbl;

  // 按原操作码选择附加结果的解释方式。
  int get_op() const { return head.op; }

  // 应答携带服务端所见的 MDSMap 版本。
  void set_mdsmap_epoch(epoch_t e) { head.mdsmap_epoch = e; }
  // 取回应答对应的元数据地图版本。
  epoch_t get_mdsmap_epoch() const { return head.mdsmap_epoch; }

  // 解码完毕后直接返回本机约定的结果码。
  int get_result() const {
    // MDS now uses host errors, as defined in errno.cc, for current platform.
    // errorcode32_t is converting, internally, the error code from host to ceph, when encoding, and vice versa,
    // when decoding, resulting having LINUX codes on the wire, and HOST code on the receiver.
    // assumes this code is executing after decode_payload() function has been called
    return head.result;
  }

  // errorcode32_t is used in decode/encode methods
  // 内部保存本机结果值，留到编码时才转换。
  void set_result(int r) {
    head.result = r;
  }

  // 提前应答允许先唤醒调用者，客户端仍保留请求等待安全确认。
  void set_unsafe() { head.safe = 0; }

  // 安全应答使客户端注销在途请求，此位不表示操作一定成功。
  // 客户端只为首次应答唤醒调用者，后到的安全确认从会话和对象摘除记录并通知安全等待者。
  bool is_safe() const { return head.safe; }

protected:
  // 接收构造等待消息头和应答正文填充。
  MClientReply() : MMDSOp{CEPH_MSG_CLIENT_REPLY} {}
  // 从原请求创建默认安全应答，提前返回的路径需显式清除安全位。
  MClientReply(const MClientRequest &req, int result = 0) :
    MMDSOp{CEPH_MSG_CLIENT_REPLY} {
    memset(&head, 0, sizeof(head));
    // 沿用事务号供客户端在持有 client_lock 时匹配在途表。
    header.tid = req.get_tid();
    head.op = req.get_op();
    // 默认按最终应答处理，结果另行记录。
    head.safe = 1;
    set_result(result);
  }
  ~MClientReply() final {}

public:
  std::string_view get_type_name() const override { return "creply"; }
  void print(std::ostream& o) const override {
    o << "client_reply(???:" << get_tid();
    o << " = " << get_result();
    if (get_result() <= 0) {
      o << " " << cpp_strerror(get_result());
    }
    if (head.op & CEPH_MDS_OP_WRITE) {
      if (head.safe)
	o << " safe";
      else
	o << " unsafe";
    }
    o << ")";
  }

  // serialization
  // 读取固定头并在交给客户端之前将线上错误码还原为本机值。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(head, p);
    // errorcode32_t implements conversion from/to different host error codes
    // casting needed since error codes are signed int32 and head.result is unsigned int32
    // errortype_t::code_t is alias for __s32, which is signed
    // ceph_mds_reply_head::code_t is alias for __le32 which is unsigned
    errorcode32_t temp;
    // 先按有符号错误码解释头字段，再转换平台编号。
    temp.set_wire_to_host(static_cast<errorcode32_t::code_t>(head.result));
    head.result = static_cast<ceph_mds_reply_head::code_t>(temp.code);
    // 三个变长段按轨迹、操作结果和快照信息分别取出。
    decode(trace_bl, p);
    decode(extra_bl, p);
    decode(snapbl, p);
    // 固定格式要求最后一段恰好耗尽载荷。
    ceph_assert(p.end());
  }
  // 允许消息层重试编码，错误码转换只作用于临时头。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // errorcode32_t implements conversion from/to different host error codes
    // casting needed since error codes are signed int32 and head.result is unsigned int32
    // errortype_t::code_t is alias for __s32, which is signed
    // ceph_mds_reply_head::code_t is alias for __le32 which is unsigned
    // the Messenger layer expects to be able to call encode_payload multiple times on message retries
    // this is the reason we must copy the head and to modify the copy's 'result' field
    // 复制后再改写，避免重发时对已转换的编号重复转换。
    auto temp_head = head;
    errorcode32_t temp{static_cast<errorcode32_t::code_t>(temp_head.result)};
    // 将本机结果映射到统一的线上表示。
    temp_head.result = static_cast<ceph_mds_reply_head::code_t>(temp.get_host_to_wire());
    encode(temp_head, payload);
    // 即使某段为空也保留它的长度位置。
    encode(trace_bl, payload);
    encode(extra_bl, payload);
    encode(snapbl, payload);
  }


  // dir contents
  // 将操作专用结果移交给应答，调用方不再依赖原缓冲区内容。
  void set_extra_bl(ceph::buffer::list& bl) {
    extra_bl = std::move(bl);
  }
  // 提供可修改的附加段供组装结果。
  ceph::buffer::list& get_extra_bl() {
    return extra_bl;
  }
  // 接收方只读借用附加段进行操作相关解析。
  const ceph::buffer::list& get_extra_bl() const {
    return extra_bl;
  }

  // trace
  // 接管服务端生成的目录项与 inode 轨迹。
  void set_trace(ceph::buffer::list& bl) {
    trace_bl = std::move(bl);
  }
  // 允许组装应答时直接填充轨迹。
  ceph::buffer::list& get_trace_bl() {
    return trace_bl;
  }
  // 客户端从只读轨迹恢复缓存，不转移消息所有权。
  const ceph::buffer::list& get_trace_bl() const {
    return trace_bl;
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
