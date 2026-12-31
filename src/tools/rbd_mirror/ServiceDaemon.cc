// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/ServiceDaemon.h"
#include "include/Context.h"
#include "include/stringify.h"
#include "common/ceph_context.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/JSONFormatter.h"
#include "common/Timer.h"
#include "tools/rbd_mirror/Threads.h"
#include <sstream>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::ServiceDaemon: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {

namespace {

// 认证实体若带服务前缀，注册元数据只需保留后面的标识。
const std::string RBD_MIRROR_AUTH_ID_PREFIX("rbd-mirror.");

// 按属性的实际类型写入服务状态，保留管理端可区分的值类型。
struct AttributeDumpVisitor {
  // 借用当前整份状态共用的格式化器。
  ceph::Formatter *f;
  // 引用当前属性键，只在本次访问期间使用。
  const std::string& name;

  // 为本次类型分派绑定输出目标和字段名。
  AttributeDumpVisitor(ceph::Formatter *f, const std::string& name)
    : f(f), name(name) {
  }

  // 领导权等标记编码为布尔值。
  void operator()(bool val) const {
    f->dump_bool(name.c_str(), val);
  }
  // 镜像数量等计数保留无符号数值类型。
  void operator()(uint64_t val) const {
    f->dump_unsigned(name.c_str(), val);
  }
  // 实例标识等文本按字符串写入。
  void operator()(const std::string& val) const {
    f->dump_string(name.c_str(), val);
  }
};

} // anonymous namespace

using namespace service_daemon;

// 保存注册和后续合并上报所需的本地连接及共享资源。
template <typename I>
ServiceDaemon<I>::ServiceDaemon(CephContext *cct, RadosRef rados,
                                Threads<I>* threads)
  : m_cct(cct), m_rados(rados), m_threads(threads) {
  dout(20) << dendl;
}

// 退出时仅对尚未触发的合并更新补做一次上报。
template <typename I>
ServiceDaemon<I>::~ServiceDaemon() {
  dout(20) << dendl;
  // 与定时回调互斥，防止销毁后仍通过捕获的地址访问实例。
  std::lock_guard timer_locker{m_threads->timer_lock};
  // 没有待发事件就无需重复提交当前状态。
  if (m_timer_ctx != nullptr) {
    // 先撤销延迟回调，再在同一把定时器锁下直接提交。
    m_threads->timer->cancel_event(m_timer_ctx);
    // 取销毁前的最新池表，跳过剩余等待时间。
    update_status();
  }
}

// 用连接实例区分服务进程，同时保留便于识别的认证标识。
template <typename I>
int ServiceDaemon<I>::init() {
  dout(20) << dendl;

  // 从客户端实体名取出认证标识部分。
  std::string id = m_cct->_conf->name.get_id();
  // 只剥离开头匹配的服务前缀，名称中间的相同片段保留。
  if (id.find(RBD_MIRROR_AUTH_ID_PREFIX) == 0) {
    id = id.substr(RBD_MIRROR_AUTH_ID_PREFIX.size());
  }

  // 使用已连接客户端的实例号作为本次服务注册名。
  std::string instance_id = stringify(m_rados->get_instance_id());
  // 元数据同时携带配置身份和当前连接身份。
  std::map<std::string, std::string> service_metadata = {
    {"id", id}, {"instance_id", instance_id}};
  // 通过本地集群连接注册，后续状态也从该连接发送。
  int r = m_rados->service_daemon_register("rbd-mirror", instance_id,
                                           service_metadata);
  // 注册失败原样返回，Mirror 初始化随之中止。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 集群监听器发现本地镜像池时建立状态记录。
template <typename I>
void ServiceDaemon<I>::add_pool(int64_t pool_id, const std::string& pool_name) {
  dout(20) << "pool_id=" << pool_id << ", pool_name=" << pool_name << dendl;

  {
    // 与全量遍历互斥，避免上报过程中插入新池。
    std::lock_guard locker{m_lock};
    // 相同编号再次出现不会覆盖已有池名、属性或告警。
    m_pools.insert({pool_id, {pool_name}});
  }
  // 离开池表临界区再安排上报，避免与定时回调反向取锁。
  schedule_update_status();
}

// 集群监听器移除池时一并撤下其子状态。
template <typename I>
void ServiceDaemon<I>::remove_pool(int64_t pool_id) {
  dout(20) << "pool_id=" << pool_id << dendl;
  {
    // 锁住池表，等待正在读取子表的上报完成。
    std::lock_guard locker{m_lock};
    // 以池编号删除整条记录，编号已不存在也可继续。
    m_pools.erase(pool_id);
  }
  // 下次全量上报将不再包含该池。
  schedule_update_status();
}

// 命名空间初始化成功后为后续计数更新建立落点。
template <typename I>
void ServiceDaemon<I>::add_namespace(int64_t pool_id,
                                     const std::string& namespace_name) {
  dout(20) << "pool_id=" << pool_id << ", namespace=" << namespace_name
           << dendl;

  // 查池和建立子表在同一临界区内，防止中途删池。
  std::lock_guard locker{m_lock};
  auto pool_it = m_pools.find(pool_id);
  // 池已撤下时忽略迟到的登记。
  if (pool_it == m_pools.end()) {
    return;
  }
  // 下标访问只补建缺失的空表，重复登记保留原有计数。
  pool_it->second.ns_attributes[namespace_name];

  // don't schedule update status as the namespace attributes are empty yet
}

// 命名空间退出后从父池状态中撤下该组计数。
template <typename I>
void ServiceDaemon<I>::remove_namespace(int64_t pool_id,
                                        const std::string& namespace_name) {
  dout(20) << "pool_id=" << pool_id << ", namespace=" << namespace_name
           << dendl;
  {
    // 持锁跨越父池查找与子表删除，避免与计数写入交错。
    std::lock_guard locker{m_lock};
    auto pool_it = m_pools.find(pool_id);
    // 整个池已移除时无需再安排子表更新。
    if (pool_it == m_pools.end()) {
      return;
    }
    // 仅删除指定命名空间，其他命名空间继续上报。
    pool_it->second.ns_attributes.erase(namespace_name);
  }
  // 在锁外安排刷新，使删除反映到下一份状态。
  schedule_update_status();
}

// 为池级故障分配可复用的告警编号，供后续更新或清除。
template <typename I>
uint64_t ServiceDaemon<I>::add_or_update_callout(int64_t pool_id,
                                                 uint64_t callout_id,
                                                 CalloutLevel callout_level,
                                                 const std::string& text) {
  dout(20) << "pool_id=" << pool_id << ", "
           << "callout_id=" << callout_id << ", "
           << "callout_level=" << callout_level << ", "
           << "text=" << text << dendl;

  {
    // 分配编号和存入池表共用一把锁，避免并发分配冲突。
    std::lock_guard locker{m_lock};
    auto pool_it = m_pools.find(pool_id);
    // 未登记的池无法挂载告警，返回保留编号且不触发上报。
    if (pool_it == m_pools.end()) {
      return CALLOUT_ID_NONE;
    }

    // 仅调用方尚无编号时才消耗新编号。
    if (callout_id == CALLOUT_ID_NONE) {
      // 先递增再使用，首次分配从一开始。
      callout_id = ++m_callout_id;
    }
    // 指定编号不存在时新建，存在时同时替换级别和文本。
    pool_it->second.callouts[callout_id] = {callout_level, text};
  }

  // 先安排合并上报，不等待管理端接收。
  schedule_update_status();
  // 将实际编号交还池重放器，恢复时可据此删除。
  return callout_id;
}

// 故障解除后按原编号撤回对应告警。
template <typename I>
void ServiceDaemon<I>::remove_callout(int64_t pool_id, uint64_t callout_id) {
  dout(20) << "pool_id=" << pool_id << ", "
           << "callout_id=" << callout_id << dendl;

  {
    // 在池表锁下查找父池并修改其告警集合。
    std::lock_guard locker{m_lock};
    auto pool_it = m_pools.find(pool_id);
    // 父池已移除时告警也已随之消失。
    if (pool_it == m_pools.end()) {
      return;
    }
    // 擦除指定编号不影响同池其他告警。
    pool_it->second.callouts.erase(callout_id);
  }

  // 让下一份全量状态反映告警解除。
  schedule_update_status();
}

std::ostream& operator<<(std::ostream& out, const AttributeValue& value) {
  std::visit([&out](const auto& v) {
    out << v;
  }, value);
  return out;
}

// 写入池级属性，重复写入同名键只保留最新值。
template <typename I>
void ServiceDaemon<I>::add_or_update_attribute(int64_t pool_id,
                                               const std::string& key,
                                               const AttributeValue& value) {
  dout(20) << "pool_id=" << pool_id << ", "
           << "key=" << key << ", "
           << "value=" << value << dendl;

  {
    // 在锁内完成查找和赋值，避免池记录被并发移除。
    std::lock_guard locker{m_lock};
    auto pool_it = m_pools.find(pool_id);
    // 忽略已移除池的属性变化，防止重建无名称的记录。
    if (pool_it == m_pools.end()) {
      return;
    }
    // 保留传入值的类型，供上报时选择对应编码。
    pool_it->second.attributes[key] = value;
  }

  // 解锁后合并本次池属性变化。
  schedule_update_status();
}

// 将镜像数量和健康计数等写入指定命名空间。
template <typename I>
void ServiceDaemon<I>::add_or_update_namespace_attribute(
    int64_t pool_id, const std::string& namespace_name, const std::string& key,
    const AttributeValue& value) {
  dout(20) << "pool_id=" << pool_id << ", "
           << "namespace=" << namespace_name << ", "
           << "key=" << key << ", "
           << "value=" << value << dendl;

  {
    // 两级查找和最终写入共用一个临界区，删除不能穿插其间。
    std::lock_guard locker{m_lock};
    auto pool_it = m_pools.find(pool_id);
    // 父池已经撤下时丢弃本次统计。
    if (pool_it == m_pools.end()) {
      return;
    }

    // 按名称查找已经登记的子表，不在更新时隐式创建。
    auto ns_it = pool_it->second.ns_attributes.find(namespace_name);
    // 命名空间尚未登记或已退出时忽略该值。
    if (ns_it == pool_it->second.ns_attributes.end()) {
      return;
    }

    // 同一命名空间内按属性键覆盖上次统计。
    ns_it->second[key] = value;
  }

  // 等待期内多个计数可随同一份状态提交。
  schedule_update_status();
}

// 清除不再成立的池属性，例如释放领导权后的标记。
template <typename I>
void ServiceDaemon<I>::remove_attribute(int64_t pool_id,
                                        const std::string& key) {
  dout(20) << "pool_id=" << pool_id << ", "
           << "key=" << key << dendl;

  {
    // 与属性覆盖及上报遍历互斥，确保删除作用于仍存在的池。
    std::lock_guard locker{m_lock};
    auto pool_it = m_pools.find(pool_id);
    // 池已不存在时无需再清理单个属性。
    if (pool_it == m_pools.end()) {
      return;
    }
    // 删除字段使下次状态省略该键，区别于写入假值。
    pool_it->second.attributes.erase(key);
  }

  // 在池表锁外申请上报事件。
  schedule_update_status();
}

// 从首次变更起等待一秒，合并期间到达的后续更新。
template <typename I>
void ServiceDaemon<I>::schedule_update_status() {
  // 锁住事件指针的检查与安装，避免多个写入者各自排队。
  std::lock_guard timer_locker{m_threads->timer_lock};
  // 已有事件将读取最新池表，后续写入无需推迟到期时间。
  if (m_timer_ctx != nullptr) {
    return;
  }

  dout(20) << dendl;

  // 回调由安全定时器持锁执行，与析构取消互斥。
  m_timer_ctx = new LambdaContext([this](int) {
      // 清空待发标记，允许下次变更重新安排上报。
      m_timer_ctx = nullptr;
      // 触发时才读取池表，包含等待期间合并的变化。
      update_status();
    });
  // 延迟单位为秒，事件只触发一次。
  m_threads->timer->add_event_after(1, m_timer_ctx);
}

// 将当前全部池状态编码为一份服务更新。
template <typename I>
void ServiceDaemon<I>::update_status() {
  // 定时触发和析构补发都应已取得共享定时器锁。
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));

  ceph::JSONFormatter f;
  {
    // 在定时器锁内再锁池表，直至所有嵌套记录编码完毕。
    std::lock_guard locker{m_lock};
    f.open_object_section("pools");
    // 每个本地池以编号字符串为键，名称作为字段保留。
    for (auto& pool_pair : m_pools) {
      f.open_object_section(stringify(pool_pair.first).c_str());
      f.dump_string("name", pool_pair.second.name);
      f.open_object_section("callouts");
      // 逐条写入仍有效的告警，以编号区分相同级别的故障。
      for (auto& callout : pool_pair.second.callouts) {
        f.open_object_section(stringify(callout.first).c_str());
        f.dump_string("level", stringify(callout.second.level).c_str());
        f.dump_string("text", callout.second.text.c_str());
        f.close_section();
      }
      f.close_section(); // callouts

      // 池属性与名称和告警集合处于同一层级。
      for (auto& attribute : pool_pair.second.attributes) {
        AttributeDumpVisitor attribute_dump_visitor(&f, attribute.first);
        // 按实际值类型选择编码，避免将计数转成文本。
        std::visit(attribute_dump_visitor, attribute.second);
      }

      f.open_object_section("namespaces");
      // 每个命名空间独立成组，避免不同空间的同名计数相互覆盖。
      for (auto& [ns, attributes] : pool_pair.second.ns_attributes) {
        f.open_object_section(ns.c_str());
        // 遍历该空间当前所有属性，空表也保留外层对象。
        for (auto& [key, value] : attributes) {
          AttributeDumpVisitor attribute_dump_visitor(&f, key);
          // 复用池属性的类型分派规则。
          std::visit(attribute_dump_visitor, value);
        }
        f.close_section(); // namespace
      }
      f.close_section(); // namespaces

      f.close_section(); // pool
    }
    f.close_section(); // pools
  }

  std::stringstream ss;
  // 池表锁已释放，后续写入不会改变本次已编码的内容。
  f.flush(ss);

  dout(20) << ss.str() << dendl;

  // 通过服务状态的 json 字段提交全量内容，此处不记录镜像复制进度。
  int r = m_rados->service_daemon_update_status({{"json", ss.str()}});
  // 失败仅记录错误，本函数不会主动重排，后续变更可再提交全量状态。
  if (r < 0) {
    derr << "failed to update service daemon status: " << cpp_strerror(r)
         << dendl;
  }
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::ServiceDaemon<librbd::ImageCtx>;
