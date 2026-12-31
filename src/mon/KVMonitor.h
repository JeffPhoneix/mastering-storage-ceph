// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <optional>

#include "mon/PaxosService.h"

// 会话持有按订阅名索引的请求，供认证后逐项检查。
class MonSession;

// 当前键值使用单独的存储前缀，服务名下则保存版本和增量。
extern const std::string KV_PREFIX;

// 将配置键的写入纳入监视器共识，按键名前缀向订阅者发布已提交内容。
class KVMonitor : public PaxosService
{
  // 本机已刷新到的服务版本，零表示尚未应用首批变更。
  version_t version = 0;
  // 同一键只保留本批最后一次操作，空可选值表示删除，零字节缓冲仍表示写入。
  std::map<std::string,std::optional<ceph::buffer::list>> pending;

  // 只查已提交键，供销毁前判断是否有私有数据需要清理。
  bool _have_prefix(const std::string &prefix);

public:
  // 将服务名交给共用的 Paxos 服务层管理版本记录。
  KVMonitor(Monitor &m, Paxos &p, const std::string& service_name);

  // 初始化钩子不加载键值，读请求直接访问监视器存储。
  void init() override;

  // 同步时必须同时带上服务历史和当前键值两个命名空间。
  void get_store_prefixes(std::set<std::string>& s) const override;

  // 能从已提交数据直接答复的命令返回真。
  bool preprocess_command(MonOpRequestRef op);
  // 将合法写入合并到待提交批次，成功答复交给提交回调。
  bool prepare_command(MonOpRequestRef op);
  
  // 返回假时由基类继续检查领导权和可写状态。
  bool preprocess_query(MonOpRequestRef op) override;
  // 仅接受监视器命令，返回值决定基类是否继续评估提案。
  bool prepare_update(MonOpRequestRef op) override;

  // 首次创建服务时从空批次和版本零开始。
  void create_initial() override;
  // 版本变化才扫描订阅，此服务不通过输出参数请求重新引导。
  void update_from_paxos(bool *need_bootstrap) override;
  // 为下一次提案丢弃上批暂存操作。
  void create_pending() override;
  // 向调用方的事务同时加入版本、增量和键值变更。
  void encode_pending(MonitorDBStore::TransactionRef t) override;
  // 返回历史裁剪边界，零表示暂不裁剪。
  version_t get_trim_to() const override;

  // 当前键值已单独存储，全量订阅无需另存版本快照。
  void encode_full(MonitorDBStore::TransactionRef t) override { }

  // 激活时无需重建内存键表。
  void on_active() override;
  // 周期检查不负责驱动订阅发送。
  void tick() override;

  // 两类已提交前缀都不存在时返回负的 ENOENT，调用方可跳过清理。
  int validate_osd_destroy(const int32_t id, const uuid_d& uuid);
  // 要求服务可写，按设备标识与守护进程编号定位待删键并发起提案。
  void do_osd_destroy(int32_t id, uuid_d& uuid);
  // 密钥相同返回正的 EEXIST，冲突返回负值并写出原因。
  int validate_osd_new(
      const uuid_d& uuid,
      const std::string& dmcrypt_key,
      std::stringstream& ss);
  // 调用方须先暂停发起 Paxos 提案，让密钥和其他服务变更合并提交。
  void do_osd_new(const uuid_d& uuid, const std::string& dmcrypt_key);

  // 只遍历已认证会话中的配置键订阅。
  void check_sub(MonSession *s);
  // 检查单条订阅，到达请求版本后还负责移除一次性订阅。
  void check_sub(Subscription *sub);
  // 服务刷新时直接尝试向所有配置键订阅者发送更新。
  void check_all_subs();

  // 返回真表示已交给连接并推进游标，不代表对端已接收。
  bool maybe_send_update(Subscription *sub);


  // used by other services to adjust kv content; note that callers MUST ensure that
  // propose_pending() is called and a commit is forced to provide atomicity and
  // proper subscriber notifications.
  // 其他服务在此暂存覆盖操作，调用方负责触发提案和提交。
  void enqueue_set(const std::string& key, bufferlist &v) {
    pending[key] = v;
  }
  // 保留键名并清空可选值，让增量订阅者也能得知删除。
  void enqueue_rm(const std::string& key) {
    pending[key].reset();
  }
};
