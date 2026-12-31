// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/Finisher.h"
#include "driver/rados/rgw_service.h"
#include "driver/rados/rgw_tools.h"


// 区域启动后才能确定控制对象所在的池。
class RGWSI_Zone;

// 每个控制对象对应一个接收通知的监听器。
class RGWWatcher;
// 缓存通知携带对象身份和更新或失效操作。
struct RGWCacheNotifyInfo;

// 通过控制池的监听与通知机制传播网关间的系统对象缓存变化。
class RGWSI_Notify : public RGWServiceInstance
{
  // 监听器可直接报告注册变化并安排故障恢复。
  friend class RGWWatcher;
  // 服务装配阶段负责注入区域和集群连接。
  friend struct RGWServices_Def;

public:
  // 缓存层实现的回调接口，通知服务只借用其指针。
  class CB;

private:
  // 从区域参数取得控制池，启动顺序依赖该服务。
  RGWSI_Zone *zone_svc{nullptr};
  // 共享的集群连接用于打开对象和等待监听回调排空。
  librados::Rados *rados{nullptr};
  // 在独立工作线程上重建出错的监听，关停时先排空队列。
  Finisher finisher;

  // 运行期增删活跃编号、切换缓存和更换回调持独占锁，派发持共享锁，关停遍历另行处理。
  ceph::shared_mutex watchers_lock = ceph::make_shared_mutex("watchers_lock");
  // 本区域网关用于交换缓存通知的控制池。
  rgw_pool control_pool;

  // 初始化前为零，启动后也是对象键散列取模的除数。
  int num_watchers{0};
  // 按控制对象编号持有监听器，注册后回调依赖其地址稳定。
  std::vector<RGWWatcher> watchers;
  // 仅记录已成功加入监听的编号，重复加入不会增加计数。
  std::set<int> watchers_set;

  // 全部控制对象都被监听时才可启用缓存。
  bool enabled{false};

  double inject_notify_timeout_probability{0};
  // 初始发送之外允许追加的失效通知次数，启动时读取配置。
  uint64_t max_notify_retries = 10;

  // 生成带数字后缀的控制对象名。
  std::string get_control_oid(int i);
  // 监听初始化后按缓存键稳定选择广播对象。
  rgw_rados_ref pick_control_obj(const std::string& key);

  // 回调由缓存服务持有，替换时需等待现有派发退出。
  CB *cb{nullptr};

  // 标记关停已完成，防止析构时重复执行。
  bool finalized{false};

  // 限制并行创建和注册的数量，等待所有任务完成。
  int init_watch(const DoutPrefixProvider *dpp,
                 boost::asio::yield_context yield);
  // 对仍登记的监听发起注销并等待收尾。
  void finalize_watch(boost::asio::yield_context yield);

  // 启动前注入外部管理的依赖。
  void init(RGWSI_Zone *_zone_svc,
            librados::Rados* rados_) {
    // 保存区域和连接指针，实际控制池要等区域启动后才能取得。
    zone_svc = _zone_svc;
    rados = rados_;
  }
  // 启动区域、恢复线程和控制对象监听。
  int do_start(optional_yield, const DoutPrefixProvider *dpp) override;
  // 先注销再排空恢复任务，最后释放监听器。
  void shutdown() override;

  // 按注册句柄撤销监听，成功后等待已有回调完成。
  int unwatch(const DoutPrefixProvider* dpp, rgw_rados_ref& obj,
              uint64_t handle, optional_yield y);
  // 登记成功的编号，全部到齐时启用缓存。
  void add_watcher(int i);
  // 丢失任一有效监听时关闭缓存，避免继续使用可能过期的数据。
  void remove_watcher(int i);

  // 在共享锁内把通知参数和载荷转发给缓存回调。
  int watch_cb(const DoutPrefixProvider *dpp,
               uint64_t notify_id,
               uint64_t cookie,
               uint64_t notifier_id,
               bufferlist& bl);
  // 调用者已持独占锁，同步更新状态并通知缓存层。
  void _set_enabled(bool status);
  // 供尚未持锁的路径切换缓存状态。
  void set_enabled(bool status);

  // 首次发送原操作，超时后改发有次数限制的失效通知。
  int robust_notify(const DoutPrefixProvider *dpp, rgw_rados_ref& notify_obj,
		    const RGWCacheNotifyInfo& bl, optional_yield y);

  // 把恢复任务交给后台队列持有并执行。
  void schedule_context(Context *c);
public:
  // 构造后台执行器，工作线程在启动阶段开启。
  RGWSI_Notify(CephContext *cct);

  // 析构时补做尚未完成的关停。
  virtual ~RGWSI_Notify() override;

  // 缓存服务通过此接口接收对象通知和可用性变化。
  class CB {
    public:
      // 允许缓存层通过接口指针释放其回调实现。
      virtual ~CB() {}
      // 返回本地处理状态，监听层不会把该状态编码进应答。
      virtual int watch_cb(const DoutPrefixProvider *dpp,
                           uint64_t notify_id,
                           uint64_t cookie,
                           uint64_t notifier_id,
                           bufferlist& bl) = 0;
      // 关闭时缓存实现需避免继续使用已经失去监听保障的条目。
      virtual void set_enabled(bool status) = 0;
  };

  // 按键分发通知，仅在监听数量尚为零时跳过发送，不检查活跃集合是否齐全。
  int distribute(const DoutPrefixProvider *dpp, const std::string& key, const RGWCacheNotifyInfo& bl,
		 optional_yield y);

  // 登记非拥有型回调并立即同步当前缓存开关。
  void register_watch_cb(CB *cb);
};
