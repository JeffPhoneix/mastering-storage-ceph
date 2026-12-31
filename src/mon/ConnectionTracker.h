// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#pragma once

#include "include/encoding.h"
#include "include/types.h"

#include <iosfwd>
#include <list>
#include <map>
#include <set>

namespace ceph { class Formatter; }

// 一份报告只代表一个观察者，转发时保留原观察者的版本。
struct ConnectionReport {
  // 报告作者在 monmap 中的编号，负值表示身份未定。
  int rank = -1; // mon rank this state belongs to
  // 以被探测者为键，记录最近一次判定是否连通。
  std::map<int, bool> current; // true if connected to the other mon
  // 同一目标的历史分在零到一之间，断连时保留但暂不计入总分。
  std::map<int, double> history; // [0-1]; the connection reliability
  // 作者本地的选举轮次，比较新旧时优先于轮内序号。
  epoch_t epoch = 0; // the (local) election epoch the ConnectionReport came from
  // 同轮内每次发布本地变化时递增。
  uint64_t epoch_version = 0; // version of the ConnectionReport within the epoch
  // 把作者、两张按目标索引的表和版本一起发送。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(rank, bl);
    encode(current, bl);
    encode(history, bl);
    encode(epoch, bl);
    encode(epoch_version, bl);
    ENCODE_FINISH(bl);
  }
  // 按写入顺序还原同一时点的连通性与历史分。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(rank, bl);
    decode(current, bl);
    decode(history, bl);
    decode(epoch, bl);
    decode(epoch_version, bl);
    DECODE_FINISH(bl);
  }
  // 即使分数相同，作者或版本不同也属于不同报告。
  bool operator==(const ConnectionReport& o) const {
    return o.rank == rank && o.current == current &&
      o.history == history && o.epoch == epoch &&
      o.epoch_version == epoch_version;
  }
  friend std::ostream& operator<<(std::ostream&o, const ConnectionReport& c);

  void dump(ceph::Formatter *f) const;
  static std::list<ConnectionReport> generate_test_instances();
};
WRITE_CLASS_ENCODER(ConnectionReport);

struct DirectedGraph {
  // The set of nodes in the graph
  // works with only non-negative ranks
  // because we only run the algorithm when
  // all monitors have valid ranks.
  std::map<unsigned, std::set<unsigned>> outgoing_edges;
  std::map<unsigned, std::set<unsigned>> incoming_edges;
  CephContext *cct;
  DirectedGraph(CephContext *c) : cct(c) {}
  void add_outgoing_edge(unsigned from, unsigned to);
  void add_incoming_edge(unsigned to, unsigned from);
  bool has_outgoing_edge(unsigned from, unsigned to) const;
  bool has_incoming_edge(unsigned to, unsigned from) const;
};

// 跟踪器通过宿主获取身份并请求保存本地状态。
class RankProvider {
 public:
  /**
   * Get the rank of the running daemon.
   * It can be -1, meaning unknown/invalid, or it
   * can be >1.
   * You should not invoke the function get_total_connection_score()
   * with an unknown rank.
   */
  // 返回当前 monmap 编号，尚未定位本机时可为负。
  virtual int get_my_rank() const = 0;
  /**
   * Asks our owner to encode us and persist it to disk.
   * Presently we do this every tenth update.
   */
  // 由宿主把跟踪器编码写入本机 MonitorDBStore。
  virtual void persist_connectivity_scores() = 0;
  // 允许通过接口析构具体宿主。
  virtual ~RankProvider() {}
};

// 汇集各观察者的最新报告，供实时探测和选举快照共同使用。
class ConnectionTracker {
 public:
  /**
   * Receive a report from a peer and update our internal state
   * if the peer has newer data.
   */
  // 只接收其他作者的更新，不能用回传副本改写本机观察。
  void receive_peer_report(const ConnectionTracker& o);
  /**
   * Bump up the epoch to the specified number.
   * Validates that it is > current epoch and resets
   * version to 0; returns false if not.
   */
  // 本机编号有效且轮次严格增加才重置轮内序号并返回真。
  bool increase_epoch(epoch_t e);
  /**
   * Bump up the version within our epoch.
   * If the new version is a multiple of ten, we also persist it.
   */
  // 发布本机报告，按配置的版本间隔请求持久化。
  void increase_version();
  
  /**
   * Report a connection to a peer rank has been considered alive for
   * the given time duration. We assume the units_alive is <= the time
   * since the previous reporting call.
   * (Or, more precisely, we assume that the total amount of time
   * passed in is less than or equal to the time which has actually
   * passed -- you can report a 10-second death immediately followed
   * by reporting 5 seconds of liveness if your metrics are delayed.)
   */
  // 按新增的连通秒数更新目标，传零可建立初始记录。
  void report_live_connection(int peer_rank, double units_alive);
  /**
   * Report a connection to a peer rank has been considered dead for
   * the given time duration, analogous to that above.
   */
  // 按本次未连通的秒数扣分并撤销当前可达标记。
  void report_dead_connection(int peer_rank, double units_dead);
  /**
   * Set the half-life for dropping connection state
   * out of the ongoing score.
   * Whenever you add a new data point:
   * new_score = old_score * ( 1 - units / (2d)) + (units/(2d))
   * where units is the units reported alive (for dead, you subtract them).
   */
  // 调整后续样本的时间权重，分母要求非零且与样本同单位。
  void set_half_life(double d) {
    half_life = d;
  }
  /**
   * Get the total connection score of a rank across
   * all peers, and the count of how many electors think it's alive.
   * For this summation, if a rank reports a peer as down its score is zero.
   */
  // 两个输出分别返回仍连通的历史分总和及贡献者数量。
  void get_total_connection_score(int peer_rank, double *rating,
				  int *live_count) const;
  /**
  * Check if our ranks are clean and make
  * sure there are no extra peer_report lingering.
  * In the future we also want to check the reports
  * current and history of each peer_report.
  */
  // 用本机编号和成员总数检查恢复出的报告索引是否明显过期。
  bool is_clean(int mon_rank, int monmap_size);
  /**
   * Get the set of monitor pairs that are disconnected
   * due to network partitions.
   * This is a set of pairs (rank1, rank2) where rank1 < rank2.
   */
  std::set<std::pair<unsigned, unsigned>> get_netsplit(std::set<unsigned> &mons_down);
  /**
   * Encode this ConnectionTracker. Useful both for storing on disk
   * and for sending off to peers for decoding and import
   * with receive_peer_report() above.
   */
  // 编码可共享状态，宿主指针和写入间隔留在本地。
  void encode(bufferlist &bl) const;
  // 用输入覆盖旧报告并从作者表恢复本机副本。
  void decode(bufferlist::const_iterator& bl);
  /**
   * Get a bufferlist containing the ConnectionTracker.
   * This is like encode() but holds a copy so it
   * doesn't re-encode on every invocation.
   */
  // 返回对象内部缓存的引用，后续更新可清空其内容。
  const bufferlist& get_encoded_bl();
 private:
  // 本地报告所属选举轮次，与其他作者的轮次分别维护。
  epoch_t epoch;
  // 本轮本机发布序号，跨轮归零。
  uint64_t version;
  // 以观察者编号为键，包含已发布的本机报告和转发来的其他报告。
  std::map<int,ConnectionReport> peer_reports;
  // 探测直接更新的工作副本，发布时复制进作者表。
  ConnectionReport my_reports;
  // 以秒为单位的衰减参数，每次样本权重为时长除以其两倍。
  double half_life;
  // 借用宿主执行定期保存，单纯解码的远端视图没有宿主。
  RankProvider *owner;
  // 本机或被解码的发送者编号，负值禁止发布。
  int rank;
  // 每隔多少次本地版本递增保存一次，取模要求非零。
  int persist_interval;
  // 消息与本地存储共用的编码缓存，空表示需要重新生成。
  bufferlist encoding;
  // 借用进程上下文供跟踪器访问日志配置。
  CephContext *cct;
  // 读取跟踪器自己的身份副本。
  int get_my_rank() const { return rank; }
  // 写路径可为陌生的外部作者创建占位记录。
  ConnectionReport *reports(int p);
  // 只读查询缺失时返回空指针，作者表不变。
  const ConnectionReport *reports(int p) const;

  // 丢弃旧拓扑下的报告，保留跟踪器轮次及版本计数。
  void clear_peer_reports() {
    encoding.clear();
    peer_reports.clear();
    my_reports = ConnectionReport();
    // 空报告仍要标明当前观察者。
    my_reports.rank = rank;
  }

 public:
  // 默认以十二小时为衰减参数，未绑定可发布的身份。
  ConnectionTracker() : epoch(0), version(0), half_life(12*60*60),
			owner(NULL), rank(-1), persist_interval(10) {
  }
  // 活跃实例借用 Elector，并接收配置的时间参数和保存间隔。
  ConnectionTracker(RankProvider *o, int rank, double hl,
		    int persist_i, CephContext *c) :
    epoch(0), version(0),
    half_life(hl), owner(o), rank(rank), persist_interval(persist_i), cct(c) {
    // 本机工作副本从构造时的编号开始记账。
    my_reports.rank = rank;
  }
  // 消息视图只恢复线上字段，不承担本地保存职责。
  ConnectionTracker(const bufferlist& bl, CephContext *c) :
    epoch(0), version(0),
    half_life(0), owner(NULL), rank(-1), persist_interval(10), cct(c)
  {
    auto bi = bl.cbegin();
    // 从消息缓冲区起点读取完整跟踪器。
    decode(bi);
  }
  // 选举快照复制报告内容并沿用宿主指针，编码缓存按需重建。
  ConnectionTracker(const ConnectionTracker& o) :
    epoch(o.epoch), version(o.version),
    half_life(o.half_life), owner(o.owner), rank(o.rank),
    persist_interval(o.persist_interval), cct(o.cct)
  {
    // 两份表独立于原对象，后续心跳不会改变本轮比较依据。
    peer_reports = o.peer_reports;
    my_reports = o.my_reports;
  }
  // 拓扑失配时允许宿主整体清空观察结果。
  void notify_reset() { clear_peer_reports(); }
  // 仅对齐本机身份，已有作者索引的迁移由通知接口负责。
  void set_rank(int new_rank) {
    rank = new_rank;
    my_reports.rank = rank;
  }

  // 本机换号时撤掉旧位置和新位置的历史作者记录。
  void notify_rank_changed(int new_rank);
  // 移除一个成员后压缩编号，本机最终编号由 monmap 给出。
  void notify_rank_removed(int rank_removed, int new_rank);
  friend std::ostream& operator<<(std::ostream& o, const ConnectionTracker& c);
  friend ConnectionReport *get_connection_reports(ConnectionTracker& ct);
  friend std::map<int,ConnectionReport> *get_peer_reports(ConnectionTracker& ct);
  void dump(ceph::Formatter *f) const;
  static std::list<ConnectionTracker> generate_test_instances();
};

WRITE_CLASS_ENCODER(ConnectionTracker);
