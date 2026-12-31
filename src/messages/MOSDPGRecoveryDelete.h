// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MOSDPGRECOVERYDELETE_H
#define CEPH_MOSDPGRECOVERYDELETE_H

#include "MOSDFastDispatchOp.h"

/*
 * instruct non-primary to remove some objects during recovery
 */

// 主分片要求指定副本补做删除，使副本的对象状态追上删除日志。
class MOSDPGRecoveryDelete final : public MOSDFastDispatchOp {
public:
  // 发送第二版并声明兼容第一版，当前解码路径按固定字段顺序读取。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 1;

  // 发起恢复的分片，副本据此填写回包的目标分片号。
  pg_shard_t from;
  // 同一批删除只发给一个目标 PG 分片。
  spg_t pgid;            ///< target spg_t
  // 经典 OSD 分别填写发送时的地图 epoch 和最近一次 peering 重置的 epoch。
  epoch_t map_epoch, min_epoch;
  // 每项绑定对象和待恢复的删除版本，经典 OSD 逐项删除并汇合完成回调。
  // 主分片只为仍缺该对象的对端入批，Crimson 的复制恢复接收路径目前只处理首项。
  std::list<std::pair<hobject_t, eversion_t>> objects;    ///< objects to remove

private:
  // 按每对象配置代价累加，空批次从零开始，数值不代表对象内容字节数。
  uint64_t cost = 0;

public:
  // 将发送端累计的整批代价交给消息调度器。
  int get_cost() const override {
    return cost;
  }

  // PG 用发送版本检查来源 OSD 的下线记录和期间发生的 peering 重置。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 声明处理这批恢复操作至少需要的地图版本。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 将请求分派到实际持有待删除对象的副本分片。
  spg_t get_spg() const override {
    return pgid;
  }

  // 发送方按代价和对象数限制结束本批后写回累计值。
  void set_cost(uint64_t c) {
    cost = c;
  }

  // 为解码建立空批次，路由字段随后由报文填入。
  MOSDPGRecoveryDelete()
    : MOSDFastDispatchOp{MSG_OSD_PG_RECOVERY_DELETE, HEAD_VERSION,
			 COMPAT_VERSION}
  {}

  // 发送方先固定两端分片和地图范围，再逐项追加同一副本的删除任务。
  MOSDPGRecoveryDelete(pg_shard_t from, spg_t pgid, epoch_t map_epoch,
		       epoch_t min_epoch)
    : MOSDFastDispatchOp{MSG_OSD_PG_RECOVERY_DELETE, HEAD_VERSION,
			 COMPAT_VERSION},
      from(from),
      pgid(pgid),
      map_epoch(map_epoch),
      min_epoch(min_epoch)
  {}

private:
  // 最后一个消息引用释放时回收对象版本列表。
  ~MOSDPGRecoveryDelete() final {}

public:
  std::string_view get_type_name() const { return "recovery_delete"; }
  void print(std::ostream& out) const {
    out << "MOSDPGRecoveryDelete(" << pgid << " e" << map_epoch << ","
	<< min_epoch << " " << objects << ")";
  }

  // 将批次的路由与调度信息放在变长对象列表之前。
  void encode_payload(uint64_t features) {
    using ceph::encode;
    // 同时传递回包所需的源分片和接收请求的目标分片。
    encode(from, payload);
    encode(pgid, payload);
    // 先写发送版本，再写调度所需的最低版本。
    encode(map_epoch, payload);
    encode(min_epoch, payload);
    // 整批只计一次总代价，随后保留每个对象各自的删除版本。
    encode(cost, payload);
    encode(objects, payload);
  }
  // 恢复删除任务，实际删除和本地恢复记账由后端分两步完成。
  void decode_payload() {
    using ceph::decode;
    auto p = payload.cbegin();
    // 区分发起者与本地目标，避免回包沿用请求的目标分片。
    decode(from, p);
    decode(pgid, p);
    // 还原用于判旧和等待地图的两个 epoch。
    decode(map_epoch, p);
    decode(min_epoch, p);
    // 接收端沿用发送方的批次代价。
    decode(cost, p);
    // 经典副本删除后重新持有 PG 锁，若已重置则解锁并以 -EAGAIN 完成子回调，否则再提交恢复记录。
    decode(objects, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
