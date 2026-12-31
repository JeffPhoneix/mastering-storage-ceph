// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_THROTTLER_H
#define RBD_MIRROR_THROTTLER_H

#include <list>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <utility>

#include "common/ceph_mutex.h"
#include "common/config_obs.h"
#include "include/common_fwd.h"

class Context;

namespace ceph { class Formatter; }
namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {

// 每个实例按一个配置项限制操作数，同池的不同命名空间共享额度。
template <typename ImageCtxT = librbd::ImageCtx>
class Throttler : public md_config_obs_t {
public:
  // 池重放器为镜像同步和删除分别创建限流器。
  static Throttler *create(
      CephContext *cct,
      const std::string &config_key) {
    return new Throttler(cct, config_key);
  }
  // 调用者须先清理等待项和在途记账才能销毁实例。
  void destroy() {
    delete this;
  }

  // 读取指定并发上限，并订阅运行时配置变化。
  Throttler(CephContext *cct,
            const std::string &config_key);
  // 注销配置观察者并核实没有遗留操作。
  ~Throttler() override;

  // 零表示不限并发，降低上限不会中断已放行的操作。
  void set_max_concurrent_ops(uint32_t max);
  // 成功回调表示可以启动，排队时由限流器保存回调。
  void start_op(const std::string &ns, const std::string &id,
                Context *on_start);
  // 仅撤销尚在排队的请求，成功时以取消错误完成其回调。
  bool cancel_op(const std::string &ns, const std::string &id);
  // 撤销未启动项或归还在途名额，最多放行一个等待项。
  void finish_op(const std::string &ns, const std::string &id);
  // 按命名空间清理记账，用指定结果结束等待项，不等待底层操作。
  void drain(const std::string &ns, int r);

  void print_status(ceph::Formatter *f);

private:
  // 命名空间与同步编号或镜像编号共同标识一个请求。
  typedef std::pair<std::string, std::string> Id;

  // 注册和移除配置观察者所用的进程上下文。
  CephContext *m_cct;
  // 固定跟踪创建时指定的同步或删除并发配置。
  const std::string m_config_key;

  // 将容量检查、排队索引和在途登记放在同一临界区。
  ceph::mutex m_lock;
  // 上限以不同在途键的个数计，零表示不设限。
  uint32_t m_max_concurrent_ops;
  // 所有命名空间共用的先进先出等待顺序。
  std::list<Id> m_queue;
  // 每个等待键只保存最近一次请求的启动回调。
  std::map<Id, Context *> m_queued_ops;
  // 已经放行的键集合，同键重复申请不增加占用。
  std::set<Id> m_inflight_ops;

  // 只订阅当前实例负责的那一个并发配置项。
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return std::vector<std::string>{m_config_key};
  }
  // 配置变更后重新判断哪些等待者可以启动。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string> &changed) override;
};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::Throttler<librbd::ImageCtx>;

#endif // RBD_MIRROR_THROTTLER_H
