// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/debug.h"
#include "SimplePolicy.h"

#include <shared_mutex> // for std::shared_lock

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_immutable_obj_cache
#undef dout_prefix
#define dout_prefix *_dout << "ceph::cache::SimplePolicy: " << this << " " \
                           << __func__ << ": "

namespace ceph {
namespace immutable_obj_cache {

// 保存按字节计的容量、并发填充上限和淘汰比例。
SimplePolicy::SimplePolicy(CephContext *cct, uint64_t cache_size,
                           uint64_t max_inflight, double watermark)
  : cct(cct), m_watermark(watermark), m_max_inflight_ops(max_inflight),
    m_max_cache_size(cache_size) {

  ldout(cct, 20) << "max cache size= " << m_max_cache_size
                 << " ,watermark= " << m_watermark
                 << " ,max inflight ops= " << m_max_inflight_ops << dendl;

  // 从空索引开始计费，不扫描磁盘估算占用。
  m_cache_size = 0;

}

// 析构时遍历仍在表中的条目，要求外部访问已经停止。
SimplePolicy::~SimplePolicy() {
  ldout(cct, 20) << dendl;

  // 逐个释放条目，包含尚未挂入淘汰队列的占位。
  for (auto it : m_cache_map) {
    Entry* entry = (it.second);
    delete entry;
  }
}

// 为一次未命中决定是否允许启动整对象读取。
cache_status_t SimplePolicy::alloc_entry(std::string file_name) {
  ldout(cct, 20) << "alloc entry for: " << file_name << dendl;

  // 共享查找与此处获取独占锁之间可能已有其他调用插入同名键。
  std::unique_lock wlocker{m_cache_map_lock};

  // cache hit when promoting
  // 复查发现已有记录就让本次读绕过，避免再次分配。
  if (m_cache_map.find(file_name) != m_cache_map.end()) {
    ldout(cct, 20) << "object is under promoting: " << file_name << dendl;
    return OBJ_CACHE_SKIP;
  }

  // 只检查当前占用与在途数，尚未计入即将读取的对象大小。
  if ((m_cache_size < m_max_cache_size) &&
      (inflight_ops < m_max_inflight_ops)) {
    Entry* entry = new Entry();
    ceph_assert(entry != nullptr);
    // 先让表中出现初始条目，再由状态转换登记在途数。
    m_cache_map[file_name] = entry;
    // 更新函数会自行取得独占锁，释放后到重新加锁之间条目仍为初始状态。
    wlocker.unlock();
    // 将表内状态记为填充中，后续查询可据此跳过。
    update_status(file_name, OBJ_CACHE_SKIP);
    // 对发起者返回 NONE，让存储层尝试取令牌并提交读取。
    return OBJ_CACHE_NONE;  // start promotion request
  }

  // if there's no free entry, return skip to read from rados
  // 达到任一上限时不创建占位，也不会触发后台填充。
  return OBJ_CACHE_SKIP;
}

// 查找对象时区分首次申请、正在填充和可复用的结果。
cache_status_t SimplePolicy::lookup_object(std::string file_name) {
  ldout(cct, 20) << "lookup: " << file_name << dendl;

  // 共享锁阻止条目在取指针及读取状态期间被独占路径删除。
  std::shared_lock rlocker{m_cache_map_lock};

  auto entry_it = m_cache_map.find(file_name);
  // simply promote on first lookup
  // 未命中时先释放共享锁，再进入需要独占锁的分配路径。
  if (entry_it == m_cache_map.end()) {
      rlocker.unlock();
      return alloc_entry(file_name);
  }

  Entry* entry = entry_it->second;

  // 只有已完成的文件和缺失记录才参与最近访问排序。
  if (entry->status == OBJ_CACHE_PROMOTED || entry->status == OBJ_CACHE_DNE) {
    // bump pos in lru on hit
    // 此处共享锁下修改队列，锁本身不互斥两个并发查询。
    m_promoted_lru.lru_touch(entry);
  }

  // 命中填充中的占位时原样返回 SKIP。
  return entry->status;
}

// 在同一独占临界区内按状态转换维护索引、队列和计数。
void SimplePolicy::update_status(std::string file_name,
                                 cache_status_t new_status, uint64_t size) {
  ldout(cct, 20) << "update status for: " << file_name
                 << " new status = " << new_status << dendl;

  // 阻止查找与淘汰在转换中途观察到部分更新。
  std::unique_lock locker{m_cache_map_lock};

  auto entry_it = m_cache_map.find(file_name);
  // 键已消失时忽略此次更新，不重新创建占位。
  if (entry_it == m_cache_map.end()) {
    return;
  }

  ceph_assert(entry_it != m_cache_map.end());
  Entry* entry = entry_it->second;

  // to promote
  // 仅初始条目进入填充时增加在途数。
  if (entry->status == OBJ_CACHE_NONE && new_status== OBJ_CACHE_SKIP) {
    entry->status = new_status;
    // 保存候选淘汰时需要交还存储层的键。
    entry->file_name = file_name;
    inflight_ops++;
    return;
  }

  // promoting done
  // 填充中转为文件可用或已知缺失，二者都释放一个在途名额。
  if (entry->status == OBJ_CACHE_SKIP && (new_status== OBJ_CACHE_PROMOTED ||
                                          new_status== OBJ_CACHE_DNE)) {
    // 将刚完成的结果放到最近使用端。
    m_promoted_lru.lru_insert_top(entry);
    entry->status = new_status;
    // 以回调传入的实际长度记账，缺失记录通常为零字节。
    entry->size = size;
    m_cache_size += entry->size;
    inflight_ops--;
    return;
  }

  // promoting failed
  // 取消或填充失败时占位尚未入队，只需撤销索引和在途计数。
  if (entry->status == OBJ_CACHE_SKIP && new_status== OBJ_CACHE_NONE) {
    // mark this entry as free
    entry->file_name = "";
    entry->status = new_status;

    // 先移除查找入口再销毁条目，后续访问可以重新申请。
    m_cache_map.erase(entry_it);
    inflight_ops--;
    delete entry;
    return;
  }

  // to evict
  // 已完成条目只接受转回 NONE，传入 SKIP 不会改变它。
  if ((entry->status == OBJ_CACHE_PROMOTED || entry->status == OBJ_CACHE_DNE) &&
      new_status== OBJ_CACHE_NONE) {
    // mark this entry as free
    // 清空字段前保存原始占用，供移除后扣减。
    uint64_t size = entry->size;
    entry->file_name = "";
    entry->size = 0;
    entry->status = new_status;

    // 同时解除队列和哈希表引用，已被选出的节点可能早已离队。
    m_promoted_lru.lru_remove(entry);
    m_cache_map.erase(entry_it);
    // 淘汰扣除已用字节，不改变在途数。
    m_cache_size -= size;
    delete entry;
    return;
  }
}

// 将淘汰统一交给状态转换函数，返回零不表示文件删除成功。
int SimplePolicy::evict_entry(std::string file_name) {
  ldout(cct, 20) << "to evict: " << file_name << dendl;

  // 请求恢复到无记录状态，键已不存在时也可返回。
  update_status(file_name, OBJ_CACHE_NONE);

  return 0;
}

// 不改变最近访问顺序地检查填充状态。
cache_status_t SimplePolicy::get_status(std::string file_name) {
  ldout(cct, 20) << file_name << dendl;

  // 共享锁覆盖查找和取值，离开后状态仍可能变化。
  std::shared_lock locker{m_cache_map_lock};
  auto entry_it = m_cache_map.find(file_name);
  // 不存在时只报告 NONE，不分配新条目。
  if (entry_it == m_cache_map.end()) {
    return OBJ_CACHE_NONE;
  }

  return entry_it->second->status;
}

// 超过字节水位后按条目数量选取淘汰批次。
void SimplePolicy::get_evict_list(std::list<std::string>* obj_list) {
  ldout(cct, 20) << dendl;

  // 独占锁下摘取候选，实际文件删除在释放锁后进行。
  std::unique_lock locker{m_cache_map_lock};
  // check free ratio, pop entries from LRU
  // 刚好等于水位时不触发淘汰。
  if ((double)m_cache_size > m_max_cache_size * m_watermark) {
    // TODO(dehao): make this configurable
    // 按表内总条目数的十分之一向下取整，少于十条时本轮为零。
    int evict_num = m_cache_map.size() * 0.1;
    // 每轮尝试摘取一个已完成节点，空结果也消耗一次尝试。
    for (int i = 0; i < evict_num; i++) {
      // 摘出队列后仍保留表项及字节账，等待存储层删除成功。
      Entry* entry = reinterpret_cast<Entry*>(m_promoted_lru.lru_expire());
      // 没有可淘汰节点时跳过本次追加。
      if (entry == nullptr) {
        continue;
      }
      // 复制键名交给存储层，避免向锁外暴露条目指针。
      std::string file_name = entry->file_name;
      obj_list->push_back(file_name);
    }
  }
}

// for unit test
uint64_t SimplePolicy::get_free_size() {
  return m_max_cache_size - m_cache_size;
}

uint64_t SimplePolicy::get_promoting_entry_num() {
  uint64_t index = 0;
  std::shared_lock rlocker{m_cache_map_lock};
  for (auto it : m_cache_map) {
    if (it.second->status == OBJ_CACHE_SKIP) {
      index++;
    }
  }
  return index;
}

uint64_t SimplePolicy::get_promoted_entry_num() {
  return m_promoted_lru.lru_get_size();
}

std::string SimplePolicy::get_evict_entry() {
  Entry* entry = reinterpret_cast<Entry*>(m_promoted_lru.lru_get_next_expire());
  if (entry == nullptr) {
    return "";
  }
  return entry->file_name;
}

}  // namespace immutable_obj_cache
}  // namespace ceph
