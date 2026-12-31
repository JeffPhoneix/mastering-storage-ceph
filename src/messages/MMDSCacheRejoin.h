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

#ifndef CEPH_MMDSCACHEREJOIN_H
#define CEPH_MMDSCACHEREJOIN_H

#include <string_view>
#include "include/types.h"
#include "mds/CInode.h"
#include "mds/CDir.h"
#include "mds/mdstypes.h"
#include "messages/MMDSOp.h"

// sent from replica to auth

// MDS 恢复时互报副本、能力和在途请求持锁情况，由权威端回送校准后的缓存状态。
class MMDSCacheRejoin final : public MMDSOp {
public:
  // 正在恢复的节点声明仍保留哪些副本，由权威方补足状态。
  static constexpr int OP_WEAK    = 1;  // replica -> auth, i exist, + maybe open files.
  // 存活节点向恢复中的权威方报告副本代次、锁状态和未结束的请求。
  static constexpr int OP_STRONG  = 2;  // replica -> auth, i exist, + open files and lock state.
  // 权威方回传锁与能力导入结果，接收方据来源推进确认集合。
  static constexpr int OP_ACK     = 3;  // auth -> replica, here is your lock state.
  static const char *get_opname(int op) {
    switch (op) {
    case OP_WEAK: return "weak";
    case OP_STRONG: return "strong";
    case OP_ACK: return "ack";
    default: ceph_abort(); return 0;
    }
  }

  // -- types --
  // 强声明把同一 inode 版本的副本身份、权限需求和三把锁的状态放在一起。
  struct inode_strong { 
    // 副本代次用于区分重新建立前后的副本。
    uint32_t nonce = 0;
    // 该节点代表客户端向权威端请求的能力位。
    int32_t caps_wanted = 0;
    // 依次记录文件、递归统计和目录分片树的锁状态编号。
    int32_t filelock = 0, nestlock = 0, dftlock = 0;
    // 解码映射时允许先构造零值记录。
    inode_strong() {}
    // 从副本当前所见的代次和锁状态构造声明。
    inode_strong(int n, int cw, int dl, int nl, int dftl) :
      nonce(n), caps_wanted(cw),
      filelock(dl), nestlock(nl), dftlock(dftl) { }
    // 按固定顺序编码副本身份、需求及锁状态。
    void encode(ceph::buffer::list &bl) const {
      using ceph::encode;
      encode(nonce, bl);
      encode(caps_wanted, bl);
      // 三把锁分别占一个状态字段，完整锁数据另行携带。
      encode(filelock, bl);
      encode(nestlock, bl);
      encode(dftlock, bl);
    }
    // 按原顺序还原强声明，供权威端重建副本关系。
    void decode(ceph::buffer::list::const_iterator &bl) {
      using ceph::decode;
      decode(nonce, bl);
      decode(caps_wanted, bl);
      // 保留每种锁的独立状态，不能合并成一个权限掩码。
      decode(filelock, bl);
      decode(nestlock, bl);
      decode(dftlock, bl);
    }
    void dump(ceph::Formatter *f) const {
      f->dump_int("nonce", nonce);
      f->dump_int("caps_wanted", caps_wanted);
      f->dump_int("filelock", filelock);
      f->dump_int("nestlock", nestlock);
      f->dump_int("dftlock", dftlock);
    }
    static std::list<inode_strong> generate_test_instances() {
      std::list<inode_strong> ls;
      ls.emplace_back();
      ls.push_back(inode_strong(1, 2, 3, 4, 5));
      return ls;
    }
  };
  WRITE_CLASS_ENCODER(inode_strong)

  // 目录分片强声明同时描述副本代次和目录复制策略。
  struct dirfrag_strong {
    // 该目录分片的副本代次。
    uint32_t nonce = 0;
    // 分片携带的目录复制模式。
    int8_t  dir_rep = 0;
    // 先建立空记录供容器解码。
    dirfrag_strong() {}
    // 从目录副本截取当前代次和复制模式。
    dirfrag_strong(int n, int dr) : nonce(n), dir_rep(dr) {}
    // 编码分片映射中不含键的记录部分。
    void encode(ceph::buffer::list &bl) const {
      using ceph::encode;
      encode(nonce, bl);
      encode(dir_rep, bl);
    }
    // 按代次、复制模式的顺序恢复分片信息。
    void decode(ceph::buffer::list::const_iterator &bl) {
      using ceph::decode;
      decode(nonce, bl);
      decode(dir_rep, bl);
    }
    static std::list<dirfrag_strong> generate_test_instances() {
      std::list<dirfrag_strong> ls;
      ls.emplace_back();
      ls.push_back(dirfrag_strong(1, 2));
      return ls;
    }
    void dump(ceph::Formatter *f) const {
      f->dump_unsigned("nonce", nonce);
      f->dump_unsigned("dir_rep", dir_rep);
    }
  };
  WRITE_CLASS_ENCODER(dirfrag_strong)

  // 目录项强声明保存快照范围、链接类型、副本代次和名称锁状态。
  struct dn_strong {
    // 可见区间下界，上界与名称共同组成外层键。
    snapid_t first;
    // 备用名称属于该版本的目录项。
    std::string alternate_name;
    // 主链接直接指向的 inode 编号。
    inodeno_t ino = 0;
    // 远程链接所指的 inode 编号，零表示未填。
    inodeno_t remote_ino = 0;
    // 远程链接的目录项类型，无需先加载目标 inode。
    unsigned char remote_d_type = 0;
    // 目录项自身的副本代次，独立于目标 inode。
    uint32_t nonce = 0;
    // 目录项锁的状态编号，具体排他持有者另表记录。
    int32_t lock = 0;
    // 为接收映射创建尚无链接目标的记录。
    dn_strong() = default;
    // 复制名称及链接信息，连同副本和锁状态保存为一个版本。
    dn_strong(snapid_t f, std::string_view altn, inodeno_t pi, inodeno_t ri, unsigned char rdt, int n, int l) :
      first(f), alternate_name(altn), ino(pi), remote_ino(ri), remote_d_type(rdt), nonce(n), lock(l) {}
    // 主链接由非零的本地目标编号识别。
    bool is_primary() const { return ino > 0; }
    // 存在远程编号时可按远程链接恢复。
    bool is_remote() const { return remote_ino > 0; }
    // 两个目标号均为零才是空目录项，仍可有锁状态。
    bool is_null() const { return ino == 0 && remote_ino == 0; }
    // 线上先写快照下界和链接信息，备用名留在末尾。
    void encode(ceph::buffer::list &bl) const {
      using ceph::encode;
      encode(first, bl);
      // 同时占用两种链接的字段位置，由零值标识缺失目标。
      encode(ino, bl);
      encode(remote_ino, bl);
      encode(remote_d_type, bl);
      // 代次和锁状态之后才是变长备用名。
      encode(nonce, bl);
      encode(lock, bl);
      encode(alternate_name, bl);
    }
    // 按协议顺序恢复链接和锁信息，字段声明顺序与此不同。
    void decode(ceph::buffer::list::const_iterator &bl) {
      using ceph::decode;
      decode(first, bl);
      // 主目标和远程目标分别还原，供链接判断函数使用。
      decode(ino, bl);
      decode(remote_ino, bl);
      decode(remote_d_type, bl);
      decode(nonce, bl);
      decode(lock, bl);
      // 在记录尾部消费备用名称。
      decode(alternate_name, bl);
    }
    static std::list<dn_strong> generate_test_instances() {
      std::list<dn_strong> ls;
      ls.emplace_back();
      ls.push_back(dn_strong(1, "alternate_name", 2, 3, 4, 5, 6));
      return ls;
    }
    void dump(ceph::Formatter *f) const {
      f->dump_unsigned("first", first);
      f->dump_string("alternate_name", alternate_name);
      f->dump_unsigned("ino", ino);
      f->dump_unsigned("remote_ino", remote_ino);
      f->dump_unsigned("remote_d_type", remote_d_type);
      f->dump_unsigned("nonce", nonce);
      f->dump_unsigned("lock", lock);
    }
  };
  WRITE_CLASS_ENCODER(dn_strong)

  // 弱声明仅提供主链接的可见下界和目标编号。
  struct dn_weak {
    // 配合键中的最后快照确定目录项版本。
    snapid_t first;
    // 供权威端沿主链接识别子节点。
    inodeno_t ino = 0;
    // 为弱声明映射的解码预留空值。
    dn_weak() = default;
    // 构造不带锁和副本代次的主链接记录。
    dn_weak(snapid_t f, inodeno_t pi) : first(f), ino(pi) {}
    // 键中已有名称和上界，值只写下界和目标。
    void encode(ceph::buffer::list &bl) const {
      using ceph::encode;
      encode(first, bl);
      encode(ino, bl);
    }
    // 按两个固定字段还原弱链接。
    void decode(ceph::buffer::list::const_iterator &bl) {
      using ceph::decode;
      decode(first, bl);
      decode(ino, bl);
    }
  };
  WRITE_CLASS_ENCODER(dn_weak)

  // 分散锁的实际状态与强声明中的状态编号分开传输。
  struct lock_bls {
    // 分别保存文件、递归统计和分片树的编码缓冲区。
    ceph::buffer::list file, nest, dft;
    // 按三类锁的约定顺序写入独立的变长段。
    void encode(ceph::buffer::list& bl) const {
      using ceph::encode;
      encode(file, bl);
      encode(nest, bl);
      encode(dft, bl);
    }
    // 逐段恢复，供 MDCache 将各部分交给对应的锁。
    void decode(ceph::buffer::list::const_iterator& bl) {
      using ceph::decode;
      decode(file, bl);
      decode(nest, bl);
      decode(dft, bl);
    }
  };
  WRITE_CLASS_ENCODER(lock_bls)

  // authpins, xlocks
  // 记录哪次对端请求仍持有权威固定或锁，恢复时据此找回请求。
  struct peer_reqid {
    // 请求来源与事务号共同标识在途操作。
    metareqid_t reqid;
    // 同一请求的尝试轮次，在需要新建对端请求时传入。
    __u32 attempt;
    // 默认从第零次尝试开始。
    peer_reqid() : attempt(0) {}
    // 记录发送方观察到的请求身份和轮次。
    peer_reqid(const metareqid_t& r, __u32 a)
      : reqid(r), attempt(a) {}
    // 请求键后紧跟尝试次数。
    void encode(ceph::buffer::list& bl) const {
      using ceph::encode;
      encode(reqid, bl);
      encode(attempt, bl);
    }
    // 恢复建立对端请求所需的两个参数。
    void decode(ceph::buffer::list::const_iterator& bl) {
      using ceph::decode;
      decode(reqid, bl);
      decode(attempt, bl);
    }
  };

  std::string_view get_type_name() const override { return "cache_rejoin"; }
  void print(std::ostream& out) const override {
    out << "cache_rejoin " << get_opname(op);
  }

  // -- builders --
  // inodes
  // 弱声明只登记带快照号的对象键，集合自动消除重复项。
  void add_weak_inode(vinodeno_t i) {
    weak_inodes.insert(i);
  }
  // 按对象版本保存强声明，再次登记时采用最新状态。
  void add_strong_inode(vinodeno_t i, int n, int cw, int dl, int nl, int dftl) {
    strong_inodes[i] = inode_strong(n, cw, dl, nl, dftl);
  }
  // 向确认消息追加一条带副本代次的 inode 锁记录。
  void add_inode_locks(CInode *in, __u32 nonce, ceph::buffer::list& bl) {
    using ceph::encode;
    // 编号和最后快照号共同定位锁所属的 inode 版本。
    encode(in->ino(), inode_locks);
    encode(in->last, inode_locks);
    // 紧随副本代次写入有长度边界的锁内容。
    encode(nonce, inode_locks);
    encode(bl, inode_locks);
  }
  // 向连续的基础属性缓冲区追加一个 inode 版本。
  void add_inode_base(CInode *in, uint64_t features) {
    using ceph::encode;
    // 每条记录都自带对象键，接收方可顺序扫描。
    encode(in->ino(), inode_base);
    encode(in->last, inode_base);
    ceph::buffer::list bl;
    // 基础属性由 inode 按对端特性编码。
    in->_encode_base(bl, features);
    // 封装单项长度，下一条记录可从段尾继续读取。
    encode(bl, inode_base);
  }
  // 同一 inode 可由多个在途请求固定，恢复时逐一找回持有者。
  void add_inode_authpin(vinodeno_t ino, const metareqid_t& ri, __u32 attempt) {
    authpinned_inodes[ino].push_back(peer_reqid(ri, attempt));
  }
  // 单列需要冻结权威固定的请求，恢复时先冻结再登记固定。
  void add_inode_frozen_authpin(vinodeno_t ino, const metareqid_t& ri, __u32 attempt) {
    frozen_authpin_inodes[ino] = peer_reqid(ri, attempt);
  }
  // 按 inode 版本和锁类型登记唯一排他持有者。
  void add_inode_xlock(vinodeno_t ino, int lt, const metareqid_t& ri, __u32 attempt) {
    // 接收方先凭固定记录恢复请求，再为其重建版本锁及目标排他锁。
    xlocked_inodes[ino][lt] = peer_reqid(ri, attempt);
  }
  // 同类写锁允许多条请求记录，不能用后加入者覆盖前者。
  void add_inode_wrlock(vinodeno_t ino, int lt, const metareqid_t& ri, __u32 attempt) {
    wrlocked_inodes[ino][lt].push_back(peer_reqid(ri, attempt));
  }

  // 为需要合并分散状态的 inode 收集三类锁数据。
  void add_scatterlock_state(CInode *in) {
    // 同一编号可能经多个目录分片到达，已收集时避免重复追加。
    if (inode_scatterlocks.count(in->ino()))
      return;  // already added this one
    // 保存文件锁对应的状态。
    in->encode_lock_state(CEPH_LOCK_IFILE, inode_scatterlocks[in->ino()].file);
    // 递归统计单独编码，供权威端合并子树信息。
    in->encode_lock_state(CEPH_LOCK_INEST, inode_scatterlocks[in->ino()].nest);
    // 分片树状态也要随同恢复目录结构。
    in->encode_lock_state(CEPH_LOCK_IDFT, inode_scatterlocks[in->ino()].dft);
  }

  // dirfrags
  // 以目录号和片段为键保存强副本记录。
  void add_strong_dirfrag(dirfrag_t df, int n, int dr) {
    strong_dirfrags[df] = dirfrag_strong(n, dr);
  }
  // 为确认消息补充该分片的基础属性。
  void add_dirfrag_base(CDir *dir) {
    // 选中当前分片专属的缓冲区，避免与其他片段混写。
    ceph::buffer::list& bl = dirfrag_bases[dir->dirfrag()];
    // 具体基础结构由目录分片自身编码。
    dir->_encode_base(bl);
  }

  // dentries
  // 弱声明以集合表示仍然持有的分片。
  void add_weak_dirfrag(dirfrag_t df) {
    weak_dirfrags.insert(df);
  }
  // 弱目录项按父目录号归组，不依赖本端分片划分。
  void add_weak_dentry(inodeno_t dirino, std::string_view dname, snapid_t last, dn_weak& dnw) {
    // 名称相同但快照上界不同的项必须分别保留。
    weak[dirino][string_snap_t(dname, last)] = dnw;
  }
  // 由快照区间和主链接目标直接构造弱声明。
  void add_weak_primary_dentry(inodeno_t dirino, std::string_view dname, snapid_t first, snapid_t last, inodeno_t ino) {
    // 上界参与键比较，下界随目标写入值。
    weak[dirino][string_snap_t(dname, last)] = dn_weak(first, ino);
  }
  // 强声明精确到目录分片，同时携带主链接或远程链接及锁状态。
  void add_strong_dentry(dirfrag_t df, std::string_view dname, std::string_view altn, snapid_t first, snapid_t last, inodeno_t pi, inodeno_t ri, unsigned char rdt, int n, int ls) {
    auto& m = strong_dentries[df];
    // 同一分片内按名称和快照上界覆盖旧声明。
    m.insert_or_assign(string_snap_t(dname, last), dn_strong(first, altn, pi, ri, rdt, n, ls));
  }
  // 为指定目录项版本追加一个权威固定持有者。
  void add_dentry_authpin(dirfrag_t df, std::string_view dname, snapid_t last,
			  const metareqid_t& ri, __u32 attempt) {
    authpinned_dentries[df][string_snap_t(dname, last)].push_back(peer_reqid(ri, attempt));
  }
  // 登记目录项名称锁的唯一排他请求及其尝试轮次。
  void add_dentry_xlock(dirfrag_t df, std::string_view dname, snapid_t last,
			const metareqid_t& ri, __u32 attempt) {
    xlocked_dentries[df][string_snap_t(dname, last)] = peer_reqid(ri, attempt);
  }

  // -- encoding --
  // 三种操作共用固定字段顺序，空集合也必须占据各自位置。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 操作码供 MDCache 选择弱声明、强声明或确认处理程序。
    encode(op, payload);
    // 先写 inode 摘要，再附基础属性、锁记录和分散状态。
    encode(strong_inodes, payload);
    encode(inode_base, payload);
    encode(inode_locks, payload);
    encode(inode_scatterlocks, payload);
    // 普通固定与冻结标记分别编码，以便重建持锁请求。
    encode(authpinned_inodes, payload);
    encode(frozen_authpin_inodes, payload);
    // 排他锁的单一持有者和写锁持有者列表不能混用。
    encode(xlocked_inodes, payload);
    encode(wrlocked_inodes, payload);
    // 能力导出记录之后附上恢复客户端会话所需的实例地址。
    encode(cap_exports, payload);
    // 地址编码取决于连接特性。
    encode(client_map, payload, features);
    // 确认方向的能力导入结果保留为二次解码的缓冲区。
    encode(imported_caps, payload);
    // 分片声明与实际基础属性各自成表。
    encode(strong_dirfrags, payload);
    encode(dirfrag_bases, payload);
    // 按目录项、分片和 inode 写出弱声明。
    encode(weak, payload);
    encode(weak_dirfrags, payload);
    encode(weak_inodes, payload);
    // 强目录项之后分别列出固定与排他持有者。
    encode(strong_dentries, payload);
    encode(authpinned_dentries, payload);
    encode(xlocked_dentries, payload);
    // 第二版将客户端元数据追加在所有旧字段之后。
    encode(client_metadata_map, payload);
  }
  // 先还原各张声明表，实际的锁恢复和等待集合更新由 MDCache 执行。
  void decode_payload() override {
    auto p = payload.cbegin();
    using ceph::decode;
    // 保留操作码以便解码后分派。
    decode(op, p);
    // 先收取强声明，基础属性和锁缓冲区留给后续按对象解析。
    decode(strong_inodes, p);
    decode(inode_base, p);
    decode(inode_locks, p);
    decode(inode_scatterlocks, p);
    // 读取固定及冻结记录，为恢复排他持有者提供请求身份。
    decode(authpinned_inodes, p);
    decode(frozen_authpin_inodes, p);
    // 分别恢复单持有者和多持有者的锁表。
    decode(xlocked_inodes, p);
    decode(wrlocked_inodes, p);
    // 将导出能力、客户端实例与导入结果分开保存。
    decode(cap_exports, p);
    decode(client_map, p);
    decode(imported_caps, p);
    // 解出强分片描述和按分片索引的基础信息。
    decode(strong_dirfrags, p);
    decode(dirfrag_bases, p);
    // 依次恢复三种粒度的弱声明。
    decode(weak, p);
    decode(weak_dirfrags, p);
    decode(weak_inodes, p);
    // 最后关联强目录项及其在途请求信息。
    decode(strong_dentries, p);
    decode(authpinned_dentries, p);
    decode(xlocked_dentries, p);
    // 第一版在目录项排他锁表结束，不包含会话元数据。
    if (header.version >= 2)
      decode(client_metadata_map, p);
  }

  // -- data --
  // 未解码前的零值不属于三种有效操作。
  int32_t op = 0;

  // weak
  // 弱目录项以目录号、名称及快照上界定位。
  std::map<inodeno_t, std::map<string_snap_t, dn_weak> > weak;
  // 只需声明存在的目录分片集合。
  std::set<dirfrag_t> weak_dirfrags;
  // 只需声明存在的 inode 版本集合。
  std::set<vinodeno_t> weak_inodes;
  // 按 inode 号去重的分散锁状态，弱、强声明均可能使用。
  std::map<inodeno_t, lock_bls> inode_scatterlocks;

  // strong
  // 分片键对应副本代次和复制模式。
  std::map<dirfrag_t, dirfrag_strong> strong_dirfrags;
  // 强目录项在具体分片内按名称和快照上界索引。
  std::map<dirfrag_t, std::map<string_snap_t, dn_strong> > strong_dentries;
  // 每个 inode 版本独立报告权限需求与锁状态。
  std::map<vinodeno_t, inode_strong> strong_inodes;

  // open
  // 按 inode 和客户端分组的能力重连记录，交由权威端接收。
  std::map<inodeno_t,std::map<client_t, cap_reconnect_t> > cap_exports;
  // 恢复会话时按客户端编号查找实例与地址。
  std::map<client_t, entity_inst_t> client_map;
  // 同一客户端编号对应的会话元数据，旧版可缺失。
  std::map<client_t,client_metadata_t> client_metadata_map;
  // 权威端回送的能力导入结果，由确认处理程序继续解析。
  ceph::buffer::list imported_caps;

  // full
  // 连续存放对象键和有长度边界的 inode 基础属性。
  ceph::buffer::list inode_base;
  // 每条锁记录比基础属性多携带一个副本代次。
  ceph::buffer::list inode_locks;
  // 分片基础属性按分片键独立存放。
  std::map<dirfrag_t, ceph::buffer::list> dirfrag_bases;

  // 同一对象版本上全部权威固定请求的列表。
  std::map<vinodeno_t, std::list<peer_reqid> > authpinned_inodes;
  // 标记需要恢复冻结状态的对象及请求。
  std::map<vinodeno_t, peer_reqid> frozen_authpin_inodes;
  // 一个对象的每种排他锁只对应一个请求。
  std::map<vinodeno_t, std::map<__s32, peer_reqid> > xlocked_inodes;
  // 同一类型的写锁按列表保存所有持有者。
  std::map<vinodeno_t, std::map<__s32, std::list<peer_reqid> > > wrlocked_inodes;
  // 按分片和目录项版本保存所有固定请求。
  std::map<dirfrag_t, std::map<string_snap_t, std::list<peer_reqid> > > authpinned_dentries;
  // 同一目录项版本只记录一个排他锁持有者。
  std::map<dirfrag_t, std::map<string_snap_t, peer_reqid> > xlocked_dentries;

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);

  // 第二版保留首版前缀，在末尾扩展客户端元数据。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 1;

  // 发送时由调用者指定本次恢复交换的方向。
  MMDSCacheRejoin(int o) : MMDSCacheRejoin() { op = o; }
  // 接收构造先确定消息类型，操作码从正文获取。
  MMDSCacheRejoin() : MMDSOp{MSG_MDS_CACHEREJOIN, HEAD_VERSION, COMPAT_VERSION} {}
  ~MMDSCacheRejoin() final {}
};

WRITE_CLASS_ENCODER(MMDSCacheRejoin::inode_strong)
WRITE_CLASS_ENCODER(MMDSCacheRejoin::dirfrag_strong)
WRITE_CLASS_ENCODER(MMDSCacheRejoin::dn_strong)
WRITE_CLASS_ENCODER(MMDSCacheRejoin::dn_weak)
WRITE_CLASS_ENCODER(MMDSCacheRejoin::lock_bls)
WRITE_CLASS_ENCODER(MMDSCacheRejoin::peer_reqid)

inline std::ostream& operator<<(std::ostream& out, const MMDSCacheRejoin::peer_reqid& r) {
  return out << r.reqid << '.' << r.attempt;
}

#endif
