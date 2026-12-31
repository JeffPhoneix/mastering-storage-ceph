// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CACHE_SIMPLE_POLICY_H
#define CEPH_CACHE_SIMPLE_POLICY_H

#include "common/ceph_context.h"
#include "common/ceph_mutex.h"
#include "include/lru.h"
#include "Policy.h"

#include <unordered_map>
#include <string>

namespace ceph {
namespace immutable_obj_cache {

// 以文件名索引填充状态，按最近访问顺序选择已完成条目。
class SimplePolicy : public Policy {
 public:
  // 第二个参数在实现中按字节计，另设并发填充数和淘汰水位比例。
  SimplePolicy(CephContext *cct, uint64_t block_num, uint64_t max_inflight,
               double watermark);
  // 释放索引中仍由策略持有的条目。
  ~SimplePolicy();

  // 首次访问尝试占位，已完成的命中会刷新最近访问顺序。
  cache_status_t lookup_object(std::string file_name);
  // 返回当前状态快照，缺失时返回 NONE。
  cache_status_t get_status(std::string file_name);

  // 按旧状态决定是否计入在途数、已用字节或撤销记录。
  void update_status(std::string file_name,
                     cache_status_t new_status,
                     uint64_t size = 0);

  // 清理策略记录，磁盘删除由调用者负责。
  int evict_entry(std::string file_name);

  // 超出水位时从已完成队列摘取一批候选键。
  void get_evict_list(std::list<std::string>* obj_list);

  uint64_t get_free_size();
  uint64_t get_promoting_entry_num();
  uint64_t get_promoted_entry_num();
  std::string get_evict_entry();

 private:
  // 获取独占锁复查同名条目，并检查容量与并发上限。
  cache_status_t alloc_entry(std::string file_name);

  // 每个条目既是哈希表的值，也是可直接挂入淘汰队列的节点。
  class Entry : public LRUObject {
   public:
    // 区分初始、填充中、文件可用与已知缺失。
    cache_status_t status;
    // 初始状态尚未计入在途数。
    Entry() : status(OBJ_CACHE_NONE) {}
    // 占位时记录完整缓存键，供淘汰时反查文件。
    std::string file_name;
    // 填充完成时记录实际字节数，仅在完成后用于扣账。
    uint64_t size;
  };

  // 借用缓存服务的日志上下文。
  CephContext* cct;
  // 已用字节严格超过容量乘此比例时才选取候选。
  double m_watermark;
  // 允许同时填充的对象数上限。
  uint64_t m_max_inflight_ops;
  // 准入检查使用的容量上限，单位为字节。
  uint64_t m_max_cache_size;
  // 从进入 SKIP 到填充完成或撤销之间的条目数。
  std::atomic<uint64_t> inflight_ops = 0;

  // 同一张表保存填充占位和已完成的正负查询结果。
  std::unordered_map<std::string, Entry*> m_cache_map;
  // 共享锁查表，独占锁增删或转换状态，命中时共享锁下也会调整队列。
  ceph::shared_mutex m_cache_map_lock =
    ceph::make_shared_mutex("rbd::cache::SimplePolicy::m_cache_map_lock");

  // 累计已完成条目的实际字节，不为在途读取预留空间。
  std::atomic<uint64_t> m_cache_size;

  // 文件命中和已知缺失共用淘汰队列，填充中的条目不入队。
  LRU m_promoted_lru;
};

}  // namespace immutable_obj_cache
}  // namespace ceph
#endif  // CEPH_CACHE_SIMPLE_POLICY_H
