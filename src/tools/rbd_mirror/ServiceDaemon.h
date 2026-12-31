// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_SERVICE_DAEMON_H
#define CEPH_RBD_MIRROR_SERVICE_DAEMON_H

#include "common/ceph_mutex.h"
#include "include/common_fwd.h"
#include "tools/rbd_mirror/Types.h"
#include "tools/rbd_mirror/service_daemon/Types.h"
#include <map>
#include <string>

struct Context;
namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> struct Threads;

// 汇总本守护进程负责的池及命名空间状态，通过本地集群连接上报。
template <typename ImageCtxT = librbd::ImageCtx>
class ServiceDaemon {
public:
  // 持有集群连接，借用配置上下文及共享定时器。
  ServiceDaemon(CephContext *cct, RadosRef rados, Threads<ImageCtxT>* threads);
  // 析构前取消尚未触发的上报并提交最后一份状态。
  ~ServiceDaemon();

  // 以当前连接实例注册镜像服务，失败返回 librados 错误码。
  int init();

  // 按本地池编号建档，重复添加保留原有记录。
  void add_pool(int64_t pool_id, const std::string& pool_name);
  // 移除整个池及其所有命名空间和告警。
  void remove_pool(int64_t pool_id);

  // 预建命名空间属性表，池不存在时忽略。
  void add_namespace(int64_t pool_id, const std::string& namespace_name);
  // 删除该命名空间在服务状态中的所有属性。
  void remove_namespace(int64_t pool_id, const std::string& namespace_name);

  // 传零分配新告警号，传已有编号更新，池不存在时返回零。
  uint64_t add_or_update_callout(int64_t pool_id, uint64_t callout_id,
                                 service_daemon::CalloutLevel callout_level,
                                 const std::string& text);
  // 按池和告警号撤销已经解除的告警。
  void remove_callout(int64_t pool_id, uint64_t callout_id);

  // 更新已登记池的属性，如实例标识或领导权。
  void add_or_update_attribute(int64_t pool_id, const std::string& key,
                               const service_daemon::AttributeValue& value);
  // 仅更新已登记的命名空间，迟到的统计不能重建已删除条目。
  void add_or_update_namespace_attribute(
      int64_t pool_id, const std::string& namespace_name,
      const std::string& key, const service_daemon::AttributeValue& value);
  // 移除池级属性，不影响命名空间内的同名键。
  void remove_attribute(int64_t pool_id, const std::string& key);

private:
  // 一条告警同时保存严重程度和具体原因。
  struct Callout {
    // 上报时转换为相应的级别名称。
    service_daemon::CalloutLevel level;
    // 保存最近一次更新提供的说明。
    std::string text;

    // 通过映射下标创建占位记录时默认使用信息级别。
    Callout() : level(service_daemon::CALLOUT_LEVEL_INFO) {
    }
    // 将本次上报的级别和说明作为一个整体替换。
    Callout(service_daemon::CalloutLevel level, const std::string& text)
      : level(level), text(text) {
    }
  };
  // 每个池按告警编号索引，便于恢复后精确撤销。
  typedef std::map<uint64_t, Callout> Callouts;
  // 属性名对应布尔值、无符号计数或字符串。
  typedef std::map<std::string, service_daemon::AttributeValue> Attributes;
  // 同名属性按命名空间隔离。
  typedef std::map<std::string, Attributes> NamespaceAttributes;

  // 汇集一个本地池在下次全量上报中需要的内容。
  struct Pool {
    // 首次登记时保存的池名，池编号另作映射键。
    std::string name;
    // 当前尚未撤销的池级告警。
    Callouts callouts;
    // 池重放器维护的公共属性。
    Attributes attributes;
    // 命名空间重放器和实例重放器分别填充各自的计数。
    NamespaceAttributes ns_attributes;

    // 建档时只要求池名，其他内容由后续事件补齐。
    Pool(const std::string& name) : name(name) {
    }
  };

  // 按本地池编号查找各自的状态记录。
  typedef std::map<int64_t, Pool> Pools;

  // 从进程配置取得本地认证实体名称。
  CephContext *m_cct;
  // 注册和状态更新共用同一个本地连接。
  RadosRef m_rados;
  // 借用共享定时器及其锁来合并短时间内的状态变化。
  Threads<ImageCtxT>* m_threads;

  // 保护池表、嵌套属性和告警号，写路径释放此锁后才申请定时器锁。
  ceph::mutex m_lock = ceph::make_mutex("rbd::mirror::ServiceDaemon");
  // 全量状态的内存来源，移除池时连同子表一起销毁。
  Pools m_pools;
  // 在此服务实例内跨池递增，零保留给未分配状态。
  uint64_t m_callout_id = service_daemon::CALLOUT_ID_NONE;

  // 由定时器锁保护，非空表示下一次上报已有安排。
  Context* m_timer_ctx = nullptr;

  // 合并等待期内的变更，保留首次安排的到期时间。
  void schedule_update_status();
  // 调用者持有定时器锁，序列化时再锁定池表。
  void update_status();
};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::ServiceDaemon<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_SERVICE_DAEMON_H
