// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <map>
#include <list>

#include "include/utime.h"
#include "include/buffer.h"
#include "include/types.h" // for epoch_t
#include "msg/msg_types.h"

namespace ceph {
  class Formatter;
}

// 服务图按服务类型和实例名组织注册状态，由主管理进程随报告发送给 Monitor。
struct ServiceMap {
  // 一条记录同时保留注册时的身份和后续上报的任务状态。
  struct Daemon {
    // 同名实例重新注册时用来源编号变化识别新进程。
    uint64_t gid = 0;
    // 保存注册消息的来源地址，供接收端还原实例位置。
    entity_addr_t addr;
    // 记录该实例注册时待上报服务图的版本，零为默认值。
    epoch_t start_epoch = 0;   ///< epoch first registered
    // 由管理端接收注册时采样，不能据此推算进程实际启动时刻。
    utime_t start_stamp;       ///< timestamp daemon started/registered
    // 新增实例或来源编号改变时从注册消息复制静态属性。
    std::map<std::string,std::string> metadata;  ///< static metadata
    // 任务名映射到上报的状态文本，内容变化时服务端标记待上报版本。
    std::map<std::string,std::string> task_status; ///< running task status

    // 按接收方特性编码地址，任务字段从第二版开始携带。
    void encode(ceph::buffer::list& bl, uint64_t features) const;
    // 按记录自身的版本读取可选尾部。
    void decode(ceph::buffer::list::const_iterator& p);
    void dump(ceph::Formatter *f) const;
    static std::list<Daemon> generate_test_instances();
  };

  // 同一服务类型下按实例名归集注册信息。
  struct Service {
    // 同名重新注册复用节点，由调用方比较全局编号。
    std::map<std::string,Daemon> daemons;
    // 显式摘要随服务记录传输，空时可由读方根据实例生成。
    std::string summary;   ///< summary status std::string for 'ceph -s'

    // 将协议特性继续传给每个实例的编码器。
    void encode(ceph::buffer::list& bl, uint64_t features) const;
    // 依次恢复实例集合和服务摘要。
    void decode(ceph::buffer::list::const_iterator& p);
    void dump(ceph::Formatter *f) const;
    static std::list<Service> generate_test_instances();

    std::string get_summary() const;
    // 只检查是否存在任务条目，不解释上报的状态字符串。
    bool has_running_tasks() const;
    std::string get_task_summary(const std::string_view task_prefix) const;
    // 按指定属性值向调用方已有的计数表累加实例数。
    void count_metadata(const std::string& field,
			std::map<std::string,int> *out) const;
  };

  // 待上报图用零表示尚未取得基线，收到初始图后从其下一版开始。
  epoch_t epoch = 0;
  // 服务端准备编码有变化的服务图时记录当前时间。
  utime_t modified;
  // 外层键为服务类型，内层实例名只在该类型内唯一。
  std::map<std::string,Service> services;

  // 将版本、修改时间和全部服务编码成一份快照。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 从收到的快照还原服务图，是否采用该版本由调用方判断。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<ServiceMap> generate_test_instances();

  // 返回可就地更新的实例和新增标记，版本及脏标记由服务端维护。
  std::pair<Daemon*,bool> get_daemon(const std::string& service,
				     const std::string& daemon) {
    // 首次见到服务类型时同时建立外层记录。
    auto& s = services[service];
    // 已有实例保留原内容，便于调用方比较来源编号和任务变化。
    auto [d, added] = s.daemons.try_emplace(daemon);
    // 指针指向图内节点，删除该节点后不得继续使用。
    return {&d->second, added};
  }

  // 按两层键删除注册，返回是否确实移除了实例。
  bool rm_daemon(const std::string& service,
		 const std::string& daemon) {
    // 使用查找避免删除不存在的服务时反而建立空记录。
    auto p = services.find(service);
    // 外层服务不存在就保持原图不变。
    if (p == services.end()) {
      return false;
    }
    auto q = p->second.daemons.find(daemon);
    // 指定实例不存在时保留同服务下的其他记录。
    if (q == p->second.daemons.end()) {
      return false;
    }
    // 只移除匹配的实例。
    p->second.daemons.erase(q);
    // 最后一个实例退出时一并删除外层服务及其摘要。
    if (p->second.daemons.empty()) {
      services.erase(p);
    }
    return true;
  }

  // 区分内建实体与扩展服务，服务端清理缺失实例时采用不同策略。
  static inline bool is_normal_ceph_entity(std::string_view type) {
    // 这些类型在守护进程索引中缺失时可被服务端直接清理。
    if (type == "osd" ||
        type == "client" ||
        type == "mon" ||
        type == "mds" ||
        type == "mgr") {
      return true;
    }

    // 其他类型不能仅凭索引缺失就按内建实体清理。
    return false;
  }
};
// 三层编码入口都接受协议特性，以便一直传到实例地址。
WRITE_CLASS_ENCODER_FEATURES(ServiceMap)
WRITE_CLASS_ENCODER_FEATURES(ServiceMap::Service)
WRITE_CLASS_ENCODER_FEATURES(ServiceMap::Daemon)
