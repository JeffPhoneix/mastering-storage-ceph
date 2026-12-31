// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "ConfigMap.h"
#include "common/cmdparse.h"
#include "mon/PaxosService.h"

#include <map>
#include <optional>
#include <string>

class MonSession;
struct Subscription;

// 配置服务通过 Paxos 推进版本，通过 KVMonitor 保存配置内容和历史。
class ConfigMonitor : public PaxosService
{
  // 本机已加载的配置版本，零表示尚未推进到首个提交。
  version_t version = 0;
  // 按实体、位置和设备类别筛选配置时使用的解析结果。
  ConfigMap config_map;
  // 键省略 config/ 前缀，空可选值表示删除，有值时允许内容为空串。
  std::map<std::string,std::optional<ceph::buffer::list>> pending;
  // 写入下一版历史的说明，供查询和回滚时识别变更。
  std::string pending_description;
  // 加载旧键或无效项时记下的修复，同键显式修改优先。
  std::map<std::string,std::optional<ceph::buffer::list>> pending_cleanup;

  // 保留数据库原键和原始字节，用于去重及记录被替换的值。
  std::map<std::string,ceph::buffer::list> current;

  // 将修复、现值和历史排入 KVMonitor，调用方负责发起提案。
  void encode_pending_to_kvmon();

  // Whether pending changes any value.
  // 只比较待写键与原值，供调用方判断是否仅需更新 OSDMap。
  bool has_pending_changes() const;
  // default_profile is set to the new default EC profile if k or m change.
  // 校验建池默认参数，成功后暂存全局选项并按需返回纠删码配置。
  int prepare_pool_default_set(
    const cmdmap_t& cmdmap, std::ostream& ss,
    std::optional<std::map<std::string,std::string>>* default_profile);
  // 合并本机选项与默认纠删码配置供建池参数查询。
  void dump_pool_defaults(ceph::Formatter *f, std::ostream& out);
  // 按本机实际生效的优先级追溯选项来源。
  std::string pool_default_source(const std::string& option);

public:
  // 与其他监视器服务共用传入的 Paxos 实例。
  ConfigMonitor(Monitor &m, Paxos &p, const std::string& service_name);

  // The pool default options that the configuration database sets for this
  // monitor other than by an unmasked global value, with the section that
  // sets them, as this monitor evaluates its masks.
  // 返回本机命中的非全局或带掩码的数据库覆盖项，供健康检查使用。
  std::map<std::string, std::string> pool_default_db_overrides();

  // 初始化钩子不负责加载数据库。
  void init() override;

  // 从当前键空间重建索引并刷新本监视器的配置。
  void load_config();
  // 按配置版本读出历史元数据和各键的前后值。
  void load_changeset(version_t v, ConfigChangeSet *ch);

  // 返回真表示请求已在读阶段收尾。
  bool preprocess_query(MonOpRequestRef op) override;
  // 在可写主节点准备修改，返回真让框架继续提案流程。
  bool prepare_update(MonOpRequestRef op) override;

  // 只读命令直接应答，其余命令交给写路径。
  bool preprocess_command(MonOpRequestRef op);
  // 负责校验、去重以及安排立即回复、重试或提交回调。
  bool prepare_command(MonOpRequestRef op);

  // 按请求给出的实体信息单次下发配置。
  void handle_get_config(MonOpRequestRef op);

  // 借出当前索引供健康检查读取，重新加载时内容会变化。
  const ConfigMap& get_config_map() const {
    return config_map;
  }

  // Fails if a configuration database section or this monitor's local
  // configuration would override the global value of one of the options.
  // 全局值会被覆盖时返回负错误码并写明来源。
  int check_pool_default_overrides(
    const std::map<std::string,std::string>& values, std::ostream& ss);

  // Write global values of options and propose them. The caller checks that
  // this service and KVMonitor are writeable.
  // 供跨服务调用者将全局选项及说明加入提案。
  void propose_global_options(const std::map<std::string,std::string>& values,
                              const std::string& description);

  // 建立版本零对应的空待写状态。
  void create_initial() override;
  // 仅在已提交版本变化时重载并检查订阅。
  void update_from_paxos(bool *need_bootstrap) override;
  // 清理上一轮命令和自动修复的暂存数据。
  void create_pending() override;
  // 在共享事务中登记下一版配置版本号。
  void encode_pending(MonitorDBStore::TransactionRef t) override;
  // 返回服务版本的裁剪界限，不负责删除配置历史键。
  version_t get_trim_to() const override;

  // 完整内容可从当前键恢复，无需另写服务快照。
  void encode_full(MonitorDBStore::TransactionRef t) override { }

  // 激活本身不触发额外推送。
  void on_active() override;
  // 主节点周期性尝试提交加载时发现的修复。
  void tick() override;

  // 首次生成或内容变化时更新会话缓存并返回真。
  bool refresh_config(MonSession *s);
  // 返回真表示已调用发送路径，未等待对端确认。
  bool maybe_send_config(MonSession *s);
  // 将会话缓存的完整配置交给连接。
  void send_config(MonSession *s);
  // 认证完成后才从会话查找配置订阅。
  void check_sub(MonSession *s);
  // 对已到版本的订阅执行一次检查并消费或推进游标。
  void check_sub(Subscription *sub);
  // 批量刷新直接按会话内容去重，不推进订阅游标。
  void check_all_subs();
};
