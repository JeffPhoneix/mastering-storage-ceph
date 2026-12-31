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

#ifndef CEPH_MCLIENTRECONNECT_H
#define CEPH_MCLIENTRECONNECT_H

#include "msg/Message.h"
#include "mds/mdstypes.h"
#include "include/ceph_features.h"


// MDS 恢复时，客户端按批重报持有的能力和快照域，末批触发会话重开通知。
class MClientReconnect final : public SafeMessage {
private:
  // 当前第五版识别续批标志，默认兼容下界为第四版。
  static constexpr int HEAD_VERSION = 5;
  static constexpr int COMPAT_VERSION = 4;

public:
  // 以非快照 inode 号为键，每个对象保留一条重连状态。
  std::map<inodeno_t, cap_reconnect_t> caps; // only head inodes
  // 记录快照域的最新序号和父子关系。
  std::vector<snaprealm_reconnect_t> realms;
  // 为真表示本客户端还有后续批次，Server 暂不将其移出重连等待集合。
  bool more = false;

private:
  // 默认构造使用能识别多批重连的格式。
  MClientReconnect() :
    SafeMessage{CEPH_MSG_CLIENT_RECONNECT, HEAD_VERSION, COMPAT_VERSION} {}
  ~MClientReconnect() final {}

  // 缓存空路径、空锁数据时单项能力的估算字节数。
  size_t cap_size = 0;
  // 缓存一个快照域记录的编码字节数。
  size_t realm_size = 0;
  // 初值计入两个容器计数和一个续批标志，供客户端判断何时分批。
  size_t approx_size = sizeof(__u32) + sizeof(__u32) + 1;

  // 用默认记录实际编码一次，避免把内存结构大小当成传输大小。
  void calc_item_size() {
    using ceph::encode;
    {
      ceph::buffer::list bl;
      inodeno_t ino;
      cap_reconnect_t cr;
      // 能力表每项还包含作为键的 inode 号。
      encode(ino, bl);
      encode(cr, bl);
      // 记录键和值的合计长度，变长内容在追加时另计。
      cap_size = bl.length();
    }
    {
      ceph::buffer::list bl;
      snaprealm_reconnect_t sr;
      // 另用空缓冲区测量快照域，避免混入能力记录。
      encode(sr, bl);
      realm_size = bl.length();
    }
  }

public:
  std::string_view get_type_name() const override { return "client_reconnect"; }
  void print(std::ostream& out) const override {
    out << "client_reconnect("
	<< caps.size() << " caps " << realms.size() << " realms )";
  }

  // Force to use old encoding.
  // Use connection's features to choose encoding if version is set to 0.
  // 客户端可指定旧版，零表示编码时根据连接特性选择。
  void set_encoding_version(int v) {
    header.version = v;
    // 旧格式不能沿用默认的第四版兼容下界。
    if (v <= 3)
      header.compat_version = 0;
  }
  // 返回分批参考字节数，并非最终消息长度。
  size_t get_approx_size() {
    return approx_size;
  }
  // 在发送非末批之前设置续批标志。
  void mark_more() { more = true; }
  // Server 只对末批发送打开应答并结束该客户端的重连等待。
  bool has_more() const { return more; }

  // 把能力身份、路径线索、需求与已授权位、快照边界和锁状态归到同一 inode。
  void add_cap(inodeno_t ino, uint64_t cap_id, inodeno_t pathbase, std::string_view path,
	       int wanted, int issued, inodeno_t sr, snapid_t sf, ceph::buffer::list& lb)
  {
    // 同一编号再次加入会替换记录，但下面的估算仍按追加累加。
    caps[ino] = cap_reconnect_t(cap_id, pathbase, path, wanted, issued, sr, sf, lb);
    // 首次添加时才测量两类记录的基础长度。
    if (!cap_size)
      calc_item_size();
    // 再计入路径和锁缓冲区的字节数。
    approx_size += cap_size + path.size() + lb.length();
  }
  // 追加快照域及其所见的父域关系。
  void add_snaprealm(inodeno_t ino, snapid_t seq, inodeno_t parent) {
    snaprealm_reconnect_t r;
    // 域编号确定对象，序号用于比较恢复进度。
    r.realm.ino = ino;
    r.realm.seq = seq;
    r.realm.parent = parent;
    // 按加入顺序保存域记录。
    realms.push_back(r);
    // 若先添加域而尚未添加能力，也需初始化估算值。
    if (!realm_size)
      calc_item_size();
    approx_size += realm_size;
  }

  // 重连记录使用消息数据段，按目标支持的格式选择容器布局。
  void encode_payload(uint64_t features) override {
    // 只有显式指定自动选择时才回退到前三版。
    if (header.version == 0) {
      // 支持新版 MDS 编码时可直接发送第三版能力表。
      if (features & CEPH_FEATURE_MDSENC)
	header.version = 3;
      // 仅支持文件锁扩展时使用第二版记录。
      else if (features & CEPH_FEATURE_FLOCK)
	header.version = 2;
      else
	// 缺少两项特性时退回最早的能力结构。
	header.version = 1;
    }

    using ceph::encode;
    // 重新编码前清除旧数据，避免把两个批次串接。
    data.clear();

    // 第四版起两个容器都带计数，编码端还会写出续批位。
    if (header.version >= 4) {
	encode(caps, data);
	encode(realms, data);
	// 第四版接收路径不读取此尾字节，第五版才据此判断续批。
	encode(more, data);
    } else {
      // compat crap
      // 第三版直接编码能力映射，快照域仍走旧格式。
      if (header.version == 3) {
	encode(caps, data);
      // 第二版先写条目数，再逐个编码键与旧式能力记录。
      } else if (header.version == 2) {
	__u32 n = caps.size();
	encode(n, data);
	// 每轮先写 inode 号，随后紧跟该对象的旧版状态。
	for (auto& p : caps) {
	  encode(p.first, data);
	  p.second.encode_old(data);
	}
      } else {
	// 第一版先把全部值转换成最早的重连类型。
	std::map<inodeno_t, old_cap_reconnect_t> ocaps;
	for (auto& p : caps) {
	  ocaps[p.first] = p.second;
	// 转换后的映射自行携带计数。
	encode(ocaps, data);
      }
      // 前三版逐条追加旧式快照域，没有单独的域总数。
      for (auto& r : realms)
	r.encode_old(data);
      }
    }
  }
  // 从数据段恢复批次，旧格式以段尾作为快照域列表终点。
  void decode_payload() override {
    using ceph::decode;
    auto p = data.cbegin();
    // 第四版起可分别按容器长度解出能力和快照域。
    if (header.version >= 4) {
      decode(caps, p);
      decode(realms, p);
      // 只有第五版及以上读续批位，第四版沿用默认的末批状态。
      if (header.version >= 5)
	decode(more, p);
    } else {
      // compat crap
      // 第三版能力表可直接恢复到当前映射。
      if (header.version == 3) {
	decode(caps, p);
      // 第二版需要显式读取能力数量。
      } else if (header.version == 2) {
	__u32 n;
	decode(n, p);
	inodeno_t ino;
	// 严格消费指定条数，余下数据全部属于快照域。
	while (n--) {
	  decode(ino, p);
	  // 按刚读出的键就地恢复旧式能力。
	  caps[ino].decode_old(p);
	}
      } else {
	std::map<inodeno_t, old_cap_reconnect_t> ocaps;
	// 先读第一版映射，再逐项转换为当前类型。
	decode(ocaps, p);
	for (auto &q : ocaps)
	  caps[q.first] = q.second;
      }
      // 旧域记录没有计数，只要还有字节就继续取下一条。
      while (!p.end()) {
	realms.push_back(snaprealm_reconnect_t());
	// 解入刚追加的元素，避免覆盖之前的域。
	realms.back().decode_old(p);
      }
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};


#endif
