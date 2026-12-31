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


#ifndef CEPH_MOSDMAP_H
#define CEPH_MOSDMAP_H

#include "msg/Message.h"
#include "osd/OSDMap.h"
#include "crush/CrushWrapper.h"
#include "include/ceph_features.h"

// 按时期批量传送 OSD 全图与增量，订阅推送和节点间补图均可使用。
class MOSDMap final : public Message {
private:
  // 第四版保留已废弃的快照字段位置。
  static constexpr int HEAD_VERSION = 4;
  // 常规编码要求读端至少支持第三版，兼容旧端时会同步降低两个版本号。
  static constexpr int COMPAT_VERSION = 3;

public:
  // 接收方先核对集群身份，避免将其他集群的图应用到本地。
  uuid_d fsid;
  // 发送端据此判断能否复用已编码的图，载荷中不单独传输该掩码。
  uint64_t encode_features = 0;
  // 键为图的时期，值为可独立解码的全图，OSD 在同一时期优先查此表。
  std::map<epoch_t, ceph::buffer::list> maps;
  // 键为应用增量后的目标时期，OSD 通常需要上一时期的图才能重建。
  // 重建全图的校验值不符时，OSD 从该时期起请求全图，只保留此前验证通过的进度。
  std::map<epoch_t, ceph::buffer::list> incremental_maps;
  /**
   * cluster_osdmap_trim_lower_bound
   *
   * Encodes a lower bound on the monitor's osdmap trim bound.  Recipients
   * can safely trim up to this bound.  The sender stores maps back to
   * cluster_osdmap_trim_lower_bound.
   *
   * This field was formerly named oldest_map and encoded the oldest map
   * stored by the sender.  The primary usage of this field, however, was to
   * allow the recipient to trim.  The secondary usage was to inform the
   * recipient of how many maps the sender stored in case it needed to request
   * more.  For both purposes, it should be safe for an older OSD to interpret
   * this field as oldest_map, and it should be safe for a new osd to interpret
   * the oldest_map field sent by an older osd as
   * cluster_osdmap_trim_lower_bound.
   * See bug https://tracker.ceph.com/issues/49689
   */
  // 监视器裁剪边界的保守下界，接收方据此判断缺口能否补齐及可裁剪范围。
  epoch_t cluster_osdmap_trim_lower_bound = 0;
  // 发送方所知的最新时期，分批发送时可能高于本包末期。
  epoch_t newest_map = 0;

  // 求两张有序表中实际携带的最早时期，两表皆空时返回零。
  epoch_t get_first() const {
    // 以零表示尚未找到有效时期。
    epoch_t e = 0;
    auto i = maps.cbegin();
    // 全图非空时先用首个键作为候选。
    if (i != maps.cend())  e = i->first;
    i = incremental_maps.begin();    
    // 若有增量且尚无全图候选，或首个增量早于首张全图，就取增量的时期。
    if (i != incremental_maps.end() &&
        (e == 0 || i->first < e)) e = i->first;
    return e;
  }
  // 从两表反向取最大键，得到本包实际结束时期。
  epoch_t get_last() const {
    // 空包保留零，不能拿发送方最新版本代替本包进度。
    epoch_t e = 0;
    auto i = maps.crbegin();
    // 反向首项是本包最晚的全图。
    if (i != maps.crend())  e = i->first;
    i = incremental_maps.rbegin();    
    // 增量可能延伸到全图之后，也可能是本包唯一内容。
    if (i != incremental_maps.rend() &&
        (e == 0 || i->first > e)) e = i->first;
    return e;
  }

  // 接收时先创建空表，待载荷提供集群身份和各版本数据。
  MOSDMap() : Message{CEPH_MSG_OSD_MAP, HEAD_VERSION, COMPAT_VERSION} { }
  // 发送时先标记现有图的编码能力，随后由组包方填入各时期及边界。
  MOSDMap(const uuid_d &f, const uint64_t features)
    : Message{CEPH_MSG_OSD_MAP, HEAD_VERSION, COMPAT_VERSION},
      fsid(f), encode_features(features),
      cluster_osdmap_trim_lower_bound(0), newest_map(0) { }
private:
  // OSD 正常收图后先报告订阅进度，再把消息交给事务提交回调逐版推进本机映射。
  // 消息最后一个引用释放时一并释放所持图缓冲区引用。
  ~MOSDMap() final {}
public:
  // marshalling
  // 解开外层消息，保留图的编码字节供接收方按实际所需时期解析。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先读取集群标识，线上顺序为增量表在前、全图表在后。
    decode(fsid, p);
    decode(incremental_maps, p);
    decode(maps, p);
    // 第二版起附带发送方的裁剪下界和最新时期。
    if (header.version >= 2) {
      decode(cluster_osdmap_trim_lower_bound, p);
      decode(newest_map, p);
    } else {
      // 第一版没有边界信息，两个零表示未知，不能从本包范围推算。
      cluster_osdmap_trim_lower_bound = 0;
      newest_map = 0;
    }
    // 第四版仍需消费已废弃的快照表，读出的内容不再保留。
    if (header.version >= 4) {
      // removed in octopus
      mempool::osdmap::map<int64_t,snap_interval_set_t> gap_removed_snaps;
      decode(gap_removed_snaps, p);
    }
  }
  // 只在影响图格式的特性不一致时转换已有缓冲区，再组装外层载荷。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先恢复常规版本，旧端兼容分支再按能力下调。
    header.version = HEAD_VERSION;
    header.compat_version = COMPAT_VERSION;
    // 所有布局均以集群标识开头。
    encode(fsid, payload);
    // 过滤掉与图编码无关的协商位，关键位相同即可复用两表中的字节。
    if (OSDMap::get_significant_features(encode_features) !=
         OSDMap::get_significant_features(features)) {
      // 缺少长 PG 标识或第三版池格式任一能力时退回第一版。
      if ((features & CEPH_FEATURE_PGID64) == 0 ||
	  (features & CEPH_FEATURE_PGPOOL3) == 0) {
	// 第一版不带发送方范围，兼容版本也须降到一。
	header.version = 1;  // old old_client version
	header.compat_version = 1;
      // 具备前两项但缺少 OSDENC 时使用保留范围字段的第二版。
      } else if ((features & CEPH_FEATURE_OSDENC) == 0) {
	header.version = 2;  // old pg_pool_t
	header.compat_version = 2;
      }

      // reencode maps using old format
      //
      // FIXME: this can probably be done more efficiently higher up
      // the stack, or maybe replaced with something that only
      // includes the pools the client cares about.
      // 逐个转换增量，嵌套的全图和 CRUSH 图也必须适合接收端。
      for (auto p = incremental_maps.begin(); p != incremental_maps.end(); ++p) {
	OSDMap::Incremental inc;
	auto q = p->second.cbegin();
	// 先完整解析旧增量，才能替换对应时期的缓冲区。
	inc.decode(q);
	// always encode with subset of osdmaps canonical features
	// 只使用增量原有能力与对端能力的交集，避免引入额外格式。
	uint64_t f = inc.encode_features & features;
	// 清空原值以便在相同的时期键下写入新编码。
	p->second.clear();
	// 仅在增量内携带整图时才执行内层全图转换。
	if (inc.fullmap.length()) {
	  // embedded full std::map?
	  OSDMap m;
	  // 解出内嵌全图后清空原字节，避免新编码追加在旧数据之后。
	  m.decode(inc.fullmap);
	  inc.fullmap.clear();
	  // 保留位用于通过图编码器的显式特性检查，编码器随后将其清除。
	  m.encode(inc.fullmap, f | CEPH_FEATURE_RESERVED);
	}
	// CRUSH 更新也是独立编码的字节串，外层重编码不会自动转换它。
	if (inc.crush.length()) {
	  // embedded crush std::map
	  CrushWrapper c;
	  auto p = inc.crush.cbegin();
	  // 用独立游标解析原 CRUSH 图，再替换其缓冲区。
	  c.decode(p);
	  inc.crush.clear();
	  // 按交集能力写回 CRUSH 数据，此编码器直接接收特性掩码。
	  c.encode(inc.crush, f);
	}
	// 嵌套数据替换完成后再编码外层增量。
	inc.encode(p->second, f | CEPH_FEATURE_RESERVED);
      }
      // 逐张处理独立全图，每个时期允许的编码能力可能不同。
      for (auto p = maps.begin(); p != maps.end(); ++p) {
	OSDMap m;
	// 解析全图以便按该图的集群要求计算可用特性。
	m.decode(p->second);
	// always encode with subset of osdmaps canonical features
	// 将该图允许的能力进一步限制到对端支持的范围。
	uint64_t f = m.get_encoding_features() & features;
	// 保留时期键，清空并重写对应的全图字节。
	p->second.clear();
	m.encode(p->second, f | CEPH_FEATURE_RESERVED);
      }
    }
    // 无论是否发生转换，都先发送增量表再发送全图表。
    encode(incremental_maps, payload);
    encode(maps, payload);
    // 仅第二版及以上写入发送方范围，不能用本包首尾替代。
    if (header.version >= 2) {
      encode(cluster_osdmap_trim_lower_bound, payload);
      encode(newest_map, payload);
    }
    // 第四版用零元素的容器长度占住旧快照表的位置。
    if (header.version >= 4) {
      encode((uint32_t)0, payload);
    }
  }

  // 标识承载 OSD 映射数据的消息。
  std::string_view get_type_name() const override { return "osdmap"; }
  // 先显示本包实际首尾，任一来源边界非零时再显示发送方范围。
  void print(std::ostream& out) const override {
    out << "osd_map(" << get_first() << ".." << get_last();
    if (cluster_osdmap_trim_lower_bound || newest_map)
      out << " src has " << cluster_osdmap_trim_lower_bound
          << ".." << newest_map;
    out << ")";
  }
private:
  // 允许消息工厂分配可由异步收图路径持有的引用计数消息。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
