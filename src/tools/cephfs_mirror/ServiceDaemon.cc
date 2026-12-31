// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ServiceDaemon.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/JSONFormatter.h"
#include "common/Timer.h"
#include "include/Context.h"
#include "include/stringify.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::ServiceDaemon: " << this << " " \
                           << __func__

namespace cephfs {
namespace mirror {

namespace {

// 按属性实际类型选择 JSON 写入接口，保留数值和布尔语义。
struct AttributeDumpVisitor {
  // 借用本次上报正在填充的格式化器。
  ceph::Formatter *f;
  // 每次访问都用对应属性名作为字段名。
  std::string name;

  // 复制键名，供下方各类型共用。
  AttributeDumpVisitor(ceph::Formatter *f, std::string_view name)
    : f(f), name(name) {
  }

  // 将失败标志等写成布尔值。
  void operator()(bool val) const {
    f->dump_bool(name.c_str(), val);
  }
  // 无符号计数无需经过有符号整数转换。
  void operator()(uint64_t val) const {
    f->dump_unsigned(name.c_str(), val);
  }
  // 文本属性按字符串编码。
  void operator()(const std::string &val) const {
    f->dump_string(name.c_str(), val);
  }
};

} // anonymous namespace

// 创建在定时器锁内执行回调的定时器，服务注册稍后由 init 完成。
ServiceDaemon::ServiceDaemon(CephContext *cct, RadosRef rados)
  : m_cct(cct),
    m_rados(rados),
    m_timer(new SafeTimer(cct, m_timer_lock, true)) {
  // 启动事件线程，此时尚未安排上报。
  m_timer->init();
}

// 析构时先阻止捕获 this 的待执行回调继续访问状态表。
ServiceDaemon::~ServiceDaemon() {
  dout(10) << dendl;
  {
    // 与正在执行的持锁回调互斥，取得锁后再查看事件指针。
    std::scoped_lock timer_lock(m_timer_lock);
    // 回调开始时会清空指针，只取消仍在等待的事件。
    if (m_timer_ctx != nullptr) {
      dout(5) << ": canceling timer task=" << m_timer_ctx << dendl;
      // 让定时器撤销事件，不在退出路径补发状态。
      m_timer->cancel_event(m_timer_ctx);
    }
    // 在释放定时器对象前停止其线程。
    m_timer->shutdown();
  }

  // 线程退出后再回收定时器存储。
  delete m_timer;
}

// 本地 RADOS 连接建立后，用它的实例号区分各镜像进程。
int ServiceDaemon::init() {
  dout(20) << dendl;

  // 先取实体名中的标识部分，去掉客户端类型。
  std::string id = m_cct->_conf->name.get_id();
  // 只匹配开头的服务前缀，其他形式的标识原样保留。
  if (id.find(CEPHFS_MIRROR_AUTH_ID_PREFIX) == 0) {
    // 截取前缀后的守护进程标识。
    id = id.substr(CEPHFS_MIRROR_AUTH_ID_PREFIX.size());
  }
  // 取当前连接的实例号作为本次注册的名称。
  std::string instance_id = stringify(m_rados->get_instance_id());

  // 同时携带配置身份与连接身份，便于关联同名进程的不同实例。
  std::map<std::string, std::string> service_metadata = {{"id", id},
                                                         {"instance_id", instance_id}};
  // 将服务类型和实例名交给本地客户端登记。
  int r = m_rados->service_daemon_register("cephfs-mirror", instance_id,
                                           service_metadata);
  // 让 Mirror 初始化路径决定如何终止启动。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 收到启用事件时先建表，后续初始化即可写入目录数等属性。
void ServiceDaemon::add_filesystem(fs_cluster_id_t fscid, std::string_view fs_name) {
  dout(10) << ": fscid=" << fscid << ", fs_name=" << fs_name << dendl;

  {
    // 持状态锁插入，避免定时遍历时改变表结构。
    std::scoped_lock locker(m_lock);
    // 同一编号再次出现时不会重置名称或已有统计。
    m_filesystems.emplace(fscid, Filesystem(fs_name));
  }
  // 先释放状态锁再取定时器锁，避免与持定时器锁的回调反向取锁。
  schedule_update_status();
}

// 禁用镜像或删除文件系统时从下次全量上报中撤下该项。
void ServiceDaemon::remove_filesystem(fs_cluster_id_t fscid) {
  dout(10) << ": fscid=" << fscid << dendl;

  {
    // 与属性更新互斥，防止查到的条目在写入前失效。
    std::scoped_lock locker(m_lock);
    // 删除外层条目也会销毁内嵌的对端表。
    m_filesystems.erase(fscid);
  }
  // 即使表已空也要让下一次上报反映删除结果。
  schedule_update_status();
}

// 对端启用时为重放器预留统计项。
void ServiceDaemon::add_peer(fs_cluster_id_t fscid, const Peer &peer) {
  dout(10) << ": peer=" << peer << dendl;

  {
    // 在同一临界区内查找父项并修改其对端表。
    std::scoped_lock locker(m_lock);
    auto fs_it = m_filesystems.find(fscid);
    // 忽略所属文件系统已被移除的添加事件。
    if (fs_it == m_filesystems.end()) {
      return;
    }
    // 同一 UUID 重复登记时保留已有统计和远端信息。
    fs_it->second.peer_attributes.emplace(peer, Attributes{});
  }
  // 让新对端随下一批状态一起上报。
  schedule_update_status();
}

// 对端移除时只清除该文件系统下对应的统计项。
void ServiceDaemon::remove_peer(fs_cluster_id_t fscid, const Peer &peer) {
  dout(10) << ": peer=" << peer << dendl;

  {
    // 持锁覆盖父项查找和子项删除，排除并发统计写入。
    std::scoped_lock locker(m_lock);
    auto fs_it = m_filesystems.find(fscid);
    // 父项已删除时其对端表也已销毁。
    if (fs_it == m_filesystems.end()) {
      return;
    }
    // Peer 的排序只比较 UUID，删除无需匹配远端描述。
    fs_it->second.peer_attributes.erase(peer);
  }
  // 释放状态锁后再安排更新。
  schedule_update_status();
}

// 用最新属性值覆盖上次记录，不在此处累加计数。
void ServiceDaemon::add_or_update_fs_attribute(fs_cluster_id_t fscid, std::string_view key,
                                               AttributeValue value) {
  dout(10) << ": fscid=" << fscid << dendl;

  {
    // 将存在性检查与写入放在一起，避免与禁用事件交错。
    std::scoped_lock locker(m_lock);
    auto fs_it = m_filesystems.find(fscid);
    // 丢弃迟到的属性，防止重新创建已禁用的文件系统。
    if (fs_it == m_filesystems.end()) {
      return;
    }

    // 表内保存键的副本，首次写入会新建该属性。
    fs_it->second.fs_attributes[std::string(key)] = value;
  }
  // 将本次变化并入待发送的全量状态。
  schedule_update_status();
}

// 将重放器的统计值限定在所属文件系统和对端下。
void ServiceDaemon::add_or_update_peer_attribute(fs_cluster_id_t fscid, const Peer &peer,
                                                 std::string_view key, AttributeValue value) {
  dout(10) << ": fscid=" << fscid << dendl;

  {
    // 写入前一直持锁，使两层查找结果都保持有效。
    std::scoped_lock locker(m_lock);
    auto fs_it = m_filesystems.find(fscid);
    // 文件系统已撤下时不再接受其重放器的更新。
    if (fs_it == m_filesystems.end()) {
      return;
    }

    // 仅在当前文件系统内按 UUID 定位统计表。
    auto peer_it = fs_it->second.peer_attributes.find(peer);
    // 对端删除后到达的统计不能重新创建对端。
    if (peer_it == fs_it->second.peer_attributes.end()) {
      return;
    }

    // 仅覆盖指定键，保留同一对端的其他统计。
    peer_it->second[std::string(key)] = value;
  }
  // 退出临界区后再参与定时合并。
  schedule_update_status();
}

// 首次变更启动一秒计时，期间的新变更不推迟截止时间。
void ServiceDaemon::schedule_update_status() {
  dout(10) << dendl;

  // 与回调清空事件指针、析构撤销事件使用同一把锁。
  std::scoped_lock timer_lock(m_timer_lock);
  // 已有事件会读取最新状态，无需再排一个。
  if (m_timer_ctx != nullptr) {
    return;
  }

  // 让定时器持有本次回调直到触发或取消。
  m_timer_ctx = new LambdaContext([this] {
                                    // 先撤下待执行标记，后续调度者可为下一批变化安排事件。
                                    m_timer_ctx = nullptr;
                                    // 在定时器锁内取状态锁生成报文。
                                    update_status();
                                  });
  // 延迟单位为秒，后续上报仍需新的调度请求。
  m_timer->add_event_after(1, m_timer_ctx);
}

// 按当前状态重建整份 JSON，删除通过条目缺席体现。
void ServiceDaemon::update_status() {
  dout(20) << ": " << m_filesystems.size() << " filesystem(s)" << dendl;

  ceph::JSONFormatter f;
  {
    // 序列化期间锁住两层表，避免拼入不同时间的属性和对端列表。
    std::scoped_lock locker(m_lock);
    f.open_object_section("filesystems");
    // 每个文件系统以十进制编号分组，名称另存为字段。
    for (auto &[fscid, filesystem] : m_filesystems) {
      f.open_object_section(stringify(fscid).c_str());
      f.dump_string("name", filesystem.fs_name);
      // 文件系统属性与名称同级，按各自类型输出。
      for (auto &[attr_name, attr_value] : filesystem.fs_attributes) {
            AttributeDumpVisitor visitor(&f, attr_name);
            // 根据变体当前持有的值调用对应重载。
            std::visit(visitor, attr_value);
      }
      f.open_object_section("peers");
      // 每个对端以 UUID 分组，远端描述与统计分开放置。
      for (auto &[peer, attributes] : filesystem.peer_attributes) {
        f.open_object_section(peer.uuid);
        // 远端描述来自登记对端时保留的键。
        f.dump_object("remote", peer.remote);
        f.open_object_section("stats");
        // 将该对端全部属性写入自己的统计对象。
        for (auto &[attr_name, attr_value] : attributes) {
            AttributeDumpVisitor visitor(&f, attr_name);
            // 复用同一组类型规则，避免计数变为字符串。
            std::visit(visitor, attr_value);
        }
        f.close_section(); // stats
        f.close_section(); // peer.uuid
      }
      f.close_section(); // peers
      f.close_section(); // fscid
    }
    f.close_section(); // filesystems
  }

  std::stringstream ss;
  // 离开状态锁后再将已生成的内容转为字符串。
  f.flush(ss);

  // 客户端接收后标记状态待发送，返回成功不能证明管理器已经收到。
  int r = m_rados->service_daemon_update_status({{"status_json", ss.str()}});
  // 例如连接已断开时仅记录错误，本次失败不会自行安排重试。
  if (r < 0) {
    derr << ": failed to update service daemon status: " << cpp_strerror(r)
         << dendl;
  }
}

} // namespace mirror
} // namespace cephfs
