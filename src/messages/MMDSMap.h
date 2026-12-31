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


#ifndef CEPH_MMDSMAP_H
#define CEPH_MMDSMAP_H

#include "msg/Message.h"
#include "mds/MDSMap.h"
#include "include/ceph_features.h"

// 封装一版 MDS 映射，让接收方在展开内部映射前就能筛掉旧消息。
class MMDSMap final : public SafeMessage {
private:
  // 外层消息第二版在映射字节之后附带文件系统名。
  static constexpr int HEAD_VERSION = 2;
  // 第一版缺少尾部名称，仍能读取前三个字段。
  static constexpr int COMPAT_VERSION = 1;
public:
  // 标识所属 Ceph 集群，区别于文件系统名称。
  uuid_d fsid;
  // 外层纪元随映射一起取样，接收对象解码前默认为零。
  epoch_t epoch = 0;
  // 保存内部 MDSMap 的编码，发送时可能按对端能力替换。
  ceph::buffer::list encoded;
  // don't really need map_fs_name. it was accidentally added in 51af2346fdf
  // set it to empty string.
  // 保留第二版的字符串位置，正常构造时写入空串。
  std::string map_fs_name = std::string();

  // MDSDaemon 用此值丢弃纪元小于或等于本地映射的消息。
  version_t get_epoch() const { return epoch; }
  // 借用消息持有的映射字节，通过纪元检查后再解码。
  // MDSDaemon 解出新映射后还会核对可写兼容性，缺少所需能力时终止自身。
  const ceph::buffer::list& get_encoded() const { return encoded; }

protected:
  // 接收工厂先建立支持两个外层版本的消息对象。
  MMDSMap() : 
    SafeMessage{CEPH_MSG_MDS_MAP, HEAD_VERSION, COMPAT_VERSION} {}

  // 构造时固定集群标识和映射内容，发送时无需再访问原映射。
  MMDSMap(const uuid_d &f, const MDSMap &mm) :
    SafeMessage{CEPH_MSG_MDS_MAP, HEAD_VERSION, COMPAT_VERSION},
    fsid(f) {
    // 先保存与本次编码对应的纪元，便于接收方快速比较。
    epoch = mm.get_epoch();
    // 暂按全部特性编码，等发送连接的特性确定后再决定是否降级。
    mm.encode(encoded, -1);  // we will reencode with fewer features as necessary
  }

  // 消息释放时一并放下缓存的映射缓冲区引用。
  ~MMDSMap() final {}

public:
  std::string_view get_type_name() const override { return "mdsmap"; }
  void print(std::ostream& out) const override {
    out << "mdsmap(e " << epoch << ")";
  }

  // marshalling
  // 这里只拆开消息外层，内部 MDSMap 仍保持编码形式。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 按固定前缀取出集群、纪元及带长度的映射数据。
    decode(fsid, p);
    decode(epoch, p);
    decode(encoded, p);
    // 仅第二版及以后有名称，读取第一版到映射末尾即止。
    if (header.version >= 2) {
      decode(map_fs_name, p);
    }
  }
  // 外层前缀保持不变，内部映射格式由连接协商的特性决定。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(fsid, payload);
    encode(epoch, payload);
    // 四项能力缺少任一项都要重编，不能直接发送预先生成的映射。
    if ((features & CEPH_FEATURE_PGID64) == 0 ||
	(features & CEPH_FEATURE_MDSENC) == 0 ||
	(features & CEPH_FEATURE_MSG_ADDR2) == 0 ||
	!HAVE_FEATURE(features, SERVER_NAUTILUS)) {
      // reencode for old clients.
      MDSMap m;
      // 清空缓冲区前先还原映射对象，保留重编所需的全部信息。
      m.decode(encoded);
      // 编码会追加字节，须先移除原格式再写入对端可读的版本。
      encoded.clear();
      m.encode(encoded, features);
    }
    // 能力齐全时直接复用缓存，两条路径都在映射后写出名称。
    encode(encoded, payload);
    encode(map_fs_name, payload);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
