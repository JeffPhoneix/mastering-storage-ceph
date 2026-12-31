// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_cache.h"
#include "rgw_perf_counters.h"

#include <errno.h>

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 按系统对象名和所需字段查缓存，区分需要回源与已知对象不存在。
int ObjectCache::get(const DoutPrefixProvider *dpp, const string& name, ObjectCacheInfo& info, uint32_t mask, rgw_cache_entry_info *cache_info)
{

  // 共享锁保护开关、条目和淘汰顺序，普通命中只在锁内复制结果。
  std::shared_lock rl{lock};
  // 过期删除或调整顺序才需要独占锁，换锁期间其他线程可以更新同名条目。
  std::unique_lock wl{lock, std::defer_lock}; // may be promoted to write lock
  // 停用时让调用方直接走底层读取。
  if (!enabled) {
    return -ENOENT;
  }
  auto iter = cache_map.find(name);
  // 没有条目时返回未命中，不能据此断定底层对象不存在。
  if (iter == cache_map.end()) {
    ldpp_dout(dpp, 10) << "cache get: name=" << name << " : miss" << dendl;
    if (perfcounter) {
      perfcounter->inc(l_rgw_cache_miss);
    }
    return -ENOENT;
  }

  // 有效期为零时跳过检查，其他情况按上次写入以来的单调时间判断。
  if (expiry.count() &&
       (ceph::coarse_mono_clock::now() - iter->second.info.time_added) > expiry) {
    ldpp_dout(dpp, 10) << "cache get: name=" << name << " : expiry miss" << dendl;
    // 先释放读锁再等写锁，原迭代器从此不能继续使用。
    rl.unlock();
    wl.lock(); // write lock for expiration
    // check that wasn't already removed by other thread
    // 这里只复查同名条目是否存在，换锁期间刚刷新的条目也可能被移除。
    iter = cache_map.find(name);
    if (iter != cache_map.end()) {
      // 删除源条目前逐个通知依赖它的派生缓存清除对应键。
      for (auto &kv : iter->second.chained_entries)
        kv.first->invalidate(kv.second);
      // 先摘除链表节点，再释放持有该迭代器的映射项。
      remove_lru(name, iter->second.lru_iter);
      cache_map.erase(iter);
    }
    if (perfcounter) {
      perfcounter->inc(l_rgw_cache_miss);
    }
    // 即使其他线程已先删除，本次查询仍然回源。
    return -ENOENT;
  }

  ObjectCacheEntry *entry = &iter->second;

  // 只有距上次提升的操作次数超过窗口才竞争写锁，减少热点读取的链表修改。
  if (lru_counter - entry->lru_promotion_ts > lru_window) {
    ldpp_dout(dpp, 20) << "cache get: touching lru, lru_counter=" << lru_counter
                   << " promotion_ts=" << entry->lru_promotion_ts << dendl;
    // 放开共享锁后，淘汰和更新都可能先于本次提升完成。
    rl.unlock();
    wl.lock(); // write lock for touch_lru()
    /* need to redo this because entry might have dropped off the cache */
    iter = cache_map.find(name);
    // 换锁期间丢失条目就按未命中退出。
    if (iter == cache_map.end()) {
      ldpp_dout(dpp, 10) << "lost race! cache get: name=" << name << " : miss" << dendl;
      if(perfcounter) perfcounter->inc(l_rgw_cache_miss);
      return -ENOENT;
    }

    // 重新绑定当前节点，避免沿用已被删除的条目地址。
    entry = &iter->second;
    /* check again, we might have lost a race here */
    // 其他线程可能已经提升过该键，仍超出窗口才移动。
    if (lru_counter - entry->lru_promotion_ts > lru_window) {
      touch_lru(dpp, name, *entry, iter->second.lru_iter);
    }
  }

  ObjectCacheInfo& src = iter->second.info;
  // 负缓存命中优先于字段检查，用独立返回码让系统对象服务直接答复不存在。
  if(src.status == -ENOENT) {
    ldpp_dout(dpp, 10) << "cache get: name=" << name << " : hit (negative entry)" << dendl;
    if (perfcounter) perfcounter->inc(l_rgw_cache_hit);
    return -ENODATA;
  }
  // 必须覆盖掩码中的全部位，只有正文时无法满足还要求属性的读取。
  if ((src.flags & mask) != mask) {
    ldpp_dout(dpp, 10) << "cache get: name=" << name << " : type miss (requested=0x"
                   << std::hex << mask << ", cached=0x" << src.flags
                   << std::dec << ")" << dendl;
    if(perfcounter) perfcounter->inc(l_rgw_cache_miss);
    return -ENOENT;
  }
  ldpp_dout(dpp, 10) << "cache get: name=" << name << " : hit (requested=0x"
                 << std::hex << mask << ", cached=0x" << src.flags
                 << std::dec << ")" << dendl;

  // 在同一把锁下复制内容及可选的依赖凭据，使两者对应同一次更新。
  info = src;
  // 需要建立派生缓存的调用方同时取得源键及其当前代数。
  if (cache_info) {
    cache_info->cache_locator = name;
    cache_info->gen = entry->gen;
  }
  if(perfcounter) perfcounter->inc(l_rgw_cache_hit);

  return 0;
}

// 在所有源条目仍匹配时发布派生值，并登记逐键失效关系。
bool ObjectCache::chain_cache_entry(const DoutPrefixProvider *dpp,
                                    std::initializer_list<rgw_cache_entry_info*> cache_info_entries,
				    RGWChainedCache::Entry *chained_entry)
{
  // 从校验到登记一直持写锁，避免源条目在回调和登记之间被替换。
  std::unique_lock l{lock};

  // 停用时无法维持源依赖，拒绝发布派生值。
  if (!enabled) {
    return false;
  }

  std::vector<ObjectCacheEntry*> entries;
  entries.reserve(cache_info_entries.size());
  /* first verify that all entries are still valid */
  // 先收集全部源节点，任意一项失败都不会留下部分登记。
  for (auto cache_info : cache_info_entries) {
    ldpp_dout(dpp, 10) << "chain_cache_entry: cache_locator="
		   << cache_info->cache_locator << dendl;
    auto iter = cache_map.find(cache_info->cache_locator);
    // 源键已被逐出，不能再靠它触发后续失效。
    if (iter == cache_map.end()) {
      ldpp_dout(dpp, 20) << "chain_cache_entry: couldn't find cache locator" << dendl;
      return false;
    }

    auto entry = &iter->second;

    // 同一节点被更新后代数会递增，拒绝用旧快照建立依赖。
    if (entry->gen != cache_info->gen) {
      ldpp_dout(dpp, 20) << "chain_cache_entry: entry.gen (" << entry->gen
		     << ") != cache_info.gen (" << cache_info->gen << ")"
		     << dendl;
      return false;
    }
    entries.push_back(entry);
  }


  // 按主缓存再派生缓存的锁顺序同步复制数据，调用方的临时指针只在回调中使用。
  chained_entry->cache->chain_cb(chained_entry->key, chained_entry->data);

  // 每个源都保留派生缓存地址和键副本，任一源改变即可使该结果失效。
  for (auto entry : entries) {
    entry->chained_entries.push_back(make_pair(chained_entry->cache,
					       chained_entry->key));
  }

  return true;
}

// 合并系统对象的本地读取结果或更新通知，并撤销旧值上的派生缓存。
void ObjectCache::put(const DoutPrefixProvider *dpp, const string& name, ObjectCacheInfo& info, rgw_cache_entry_info *cache_info)
{
  // 版本比较、依赖失效和字段合并共用写锁，读取者不会看到中间状态。
  std::unique_lock l{lock};

  // 停用期间丢弃回填，重新启用后需要重新读取。
  if (!enabled) {
    return;
  }

  ldpp_dout(dpp, 10) << "cache put: name=" << name << " info.flags=0x"
                 << std::hex << info.flags << std::dec << dendl;

  // 同名条目原位更新，以便检查旧版本并保留未被覆盖的字段。
  auto [iter, inserted] = cache_map.emplace(name, ObjectCacheEntry{});
  ObjectCacheEntry& entry = iter->second;
  // 仅双方都带版本且标签相同才比较序号，严格更旧的更新不刷新寿命和代数。
  if (!inserted &&
      (info.flags & CACHE_FLAG_OBJV) &&
      (entry.info.flags & CACHE_FLAG_OBJV) &&
      (entry.info.version.tag == info.version.tag) &&
      (entry.info.version.ver > info.version.ver)) {
    ldpp_dout(dpp, 10) << "cache put: name=" << name
                   << " skipping stale ver=" << info.version.ver
                   << " (cached ver=" << entry.info.version.ver << ")" << dendl;
    return;
  }

  // 以本机接纳更新的时刻为有效期起点。
  entry.info.time_added = ceph::coarse_mono_clock::now();
  // 新节点尚未加入淘汰链，用尾后迭代器标记。
  if (inserted) {
    entry.lru_iter = lru.end();
  }
  ObjectCacheInfo& target = entry.info;

  // 先按旧依赖通知派生缓存，随后才能丢弃登记表。
  invalidate_lru(entry);

  entry.chained_entries.clear();
  // 每次接纳更新都推进该节点的代数，删除后重建会从头计数。
  entry.gen++;

  // 负结果也占用缓存容量并参与淘汰。
  touch_lru(dpp, name, entry, entry.lru_iter);

  target.status = info.status;

  // 错误结果撤销全部有效位并释放正文和属性，不向调用方发放依赖凭据。
  if (info.status < 0) {
    target.flags = 0;
    target.xattrs.clear();
    target.data.clear();
    return;
  }

  // 交还更新后的代数，供稍后登记派生值时核对。
  if (cache_info) {
    cache_info->cache_locator = name;
    cache_info->gen = entry.gen;
  }

  // put() must include the latest version if we're going to keep caching it
  // 无新版本时旧版本不能继续用于后续比较。
  target.flags &= ~CACHE_FLAG_OBJV;

  // 合并本次提供的字段位，未携带的正文或全量属性可沿用旧值。
  target.flags |= info.flags;

  // 显式元数据覆盖大小和修改时间。
  if (info.flags & CACHE_FLAG_META)
    target.meta = info.meta;
  // 只改属性允许保留旧元数据，其他缺少元数据的更新撤销其有效位。
  else if (!(info.flags & CACHE_FLAG_MODIFY_XATTRS))
    target.flags &= ~CACHE_FLAG_META; // non-meta change should reset meta

  // 完整属性集优先于增量，直接替换可同时去掉旧键。
  if (info.flags & CACHE_FLAG_XATTRS) {
    target.xattrs = info.xattrs;
    map<string, bufferlist>::iterator iter;
    for (iter = target.xattrs.begin(); iter != target.xattrs.end(); ++iter) {
      ldpp_dout(dpp, 10) << "updating xattr: name=" << iter->first << " bl.length()=" << iter->second.length() << dendl;
    }
  // 增量只能修改已有快照，单凭增量不能声称掌握完整属性集。
  } else if (info.flags & CACHE_FLAG_MODIFY_XATTRS) {
    map<string, bufferlist>::iterator iter;
    // 先按删除表的键移除旧值，忽略表中携带的值。
    for (iter = info.rm_xattrs.begin(); iter != info.rm_xattrs.end(); ++iter) {
      ldpp_dout(dpp, 10) << "removing xattr: name=" << iter->first << dendl;
      target.xattrs.erase(iter->first);
    }
    // 后写入新增或替换的属性，同名键同时出现时以这里的值为准。
    for (iter = info.xattrs.begin(); iter != info.xattrs.end(); ++iter) {
      ldpp_dout(dpp, 10) << "appending xattr: name=" << iter->first << " bl.length()=" << iter->second.length() << dendl;
      target.xattrs[iter->first] = iter->second;
    }
  }

  // 只有正文有效位允许替换数据，包括显式写入空正文。
  if (info.flags & CACHE_FLAG_DATA)
    target.data = info.data;

  // 版本字段仅在本次提供时才与有效位一起更新。
  if (info.flags & CACHE_FLAG_OBJV)
    target.version = info.version;
}

// WARNING: This function /must not/ be modified to cache a
// negative lookup. It must only invalidate.
// 失效通知只撤销本地副本，下一次读取重新确认底层状态。
bool ObjectCache::invalidate_remove(const DoutPrefixProvider *dpp, const string& name)
{
  // 持写锁清理派生项、淘汰队列和本地映射，防止同名回填插入其间。
  std::unique_lock l{lock};

  // 已停用时没有可供本次删除的缓存项。
  if (!enabled) {
    return false;
  }

  auto iter = cache_map.find(name);
  // 重复失效返回假，不创建负缓存。
  if (iter == cache_map.end())
    return false;

  ldpp_dout(dpp, 10) << "removing " << name << " from cache" << dendl;
  ObjectCacheEntry& entry = iter->second;

  // 源节点销毁前使用其登记的键逐个撤销派生结果。
  for (auto& kv : entry.chained_entries) {
    kv.first->invalidate(kv.second);
  }

  // 先移除淘汰节点，返回真仅表示本地条目已删除。
  remove_lru(name, iter->second.lru_iter);
  cache_map.erase(iter);
  return true;
}

// 调用方持写锁，先按容量淘汰旧键，再把当前键移到队尾。
void ObjectCache::touch_lru(const DoutPrefixProvider *dpp, const string& name, ObjectCacheEntry& entry,
			    std::list<string>::iterator& lru_iter)
{
  // 在插入前按严格大于判断，新增后条目数可能暂时超过配置上限。
  while (lru_size > (size_t)cct->_conf->rgw_cache_lru_size) {
    auto iter = lru.begin();
    // 队首恰是正在使用的节点时停止收缩，避免使传入引用失效。
    if ((*iter).compare(name) == 0) {
      /*
       * if the entry we're touching happens to be at the lru end, don't remove it,
       * lru shrinking can wait for next time
       */
      break;
    }
    auto map_iter = cache_map.find(*iter);
    ldout(cct, 10) << "removing entry: name=" << *iter << " from cache LRU" << dendl;
    // 映射项尚在时先清除其派生结果，再释放节点。
    if (map_iter != cache_map.end()) {
      ObjectCacheEntry& entry = map_iter->second;
      invalidate_lru(entry);
      cache_map.erase(map_iter);
    }
    // 无论映射项是否存在，都要移除队首并扣减链表计数。
    lru.pop_front();
    lru_size--;
  }

  // 尾后位置代表首次入队，新增节点后将迭代器退回到新队尾。
  if (lru_iter == lru.end()) {
    lru.push_back(name);
    lru_size++;
    lru_iter--;
    ldpp_dout(dpp, 10) << "adding " << name << " to cache LRU end" << dendl;
  } else {
    ldpp_dout(dpp, 10) << "moving " << name << " to cache LRU end" << dendl;
    // 已入队的键只改变位置，重新保存迭代器且不改变条目数。
    lru.erase(lru_iter);
    lru.push_back(name);
    lru_iter = lru.end();
    --lru_iter;
  }

  // 用提升次数记录相对新旧，普通命中不推进计数。
  lru_counter++;
  entry.lru_promotion_ts = lru_counter;
}

// 在写锁内摘除单个淘汰节点并重置其位置。
void ObjectCache::remove_lru(const string& name,
			     std::list<string>::iterator& lru_iter)
{
  // 尚未挂入队列时不能删除尾后位置或扣减计数。
  if (lru_iter == lru.end())
    return;

  lru.erase(lru_iter);
  lru_size--;
  lru_iter = lru.end();
}

// 遍历源条目记录的反向依赖，源节点及登记表由调用方清理。
void ObjectCache::invalidate_lru(ObjectCacheEntry& entry)
{
  for (auto iter = entry.chained_entries.begin();
       iter != entry.chained_entries.end(); ++iter) {
    RGWChainedCache *chained_cache = iter->first;
    // 持主缓存锁调用派生缓存的逐键删除接口。
    chained_cache->invalidate(iter->second);
  }
}

// 同步切换缓存状态，关闭时清除可能错过更新通知的副本。
void ObjectCache::set_enabled(bool status)
{
  // 将开关变更和清空放在同一写锁内，阻止并发回填。
  std::unique_lock l{lock};

  enabled = status;

  // 重新启用只开放访问，停用才需要向下传播失效。
  if (!enabled) {
    do_invalidate_all();
  }
}

// 保留当前开关状态，独占清空所有缓存层。
void ObjectCache::invalidate_all()
{
  std::unique_lock l{lock};

  do_invalidate_all();
}

// 复用调用方已持有的写锁，避免停用路径重复加锁。
void ObjectCache::do_invalidate_all()
{
  // 一并清除映射和链表，旧节点中的位置不再有效。
  cache_map.clear();
  lru.clear();

  // 全量清理也将提升窗口置零，此处没有重新读取配置。
  lru_size = 0;
  lru_counter = 0;
  lru_window = 0;

  // 按注册表清空各派生缓存，单项依赖已随源表销毁。
  for (auto& cache : chained_cache) {
    cache->invalidate_all();
  }
}

// 在写锁下登记全量失效通知的接收者，所有权仍归调用方。
void ObjectCache::chain_cache(RGWChainedCache *cache) {
  std::unique_lock l{lock};
  chained_cache.push_back(cache);
}

// 从全量通知列表移除首个匹配地址并通知对方断开服务引用。
void ObjectCache::unchain_cache(RGWChainedCache *cache) {
  // 与全量失效互斥，避免遍历期间修改注册表。
  std::unique_lock l{lock};

  auto iter = chained_cache.begin();
  for (; iter != chained_cache.end(); ++iter) {
    // 仅移除注册记录，这里没有遍历各源节点的逐键依赖。
    if (cache == *iter) {
      chained_cache.erase(iter);
      cache->unregistered();
      return;
    }
  }
}

// 析构时通知仍注册的派生缓存，避免对方随后向已销毁的服务注销。
ObjectCache::~ObjectCache()
{
  for (auto cache : chained_cache) {
    cache->unregistered();
  }
}

list<ObjectMetaInfo> ObjectMetaInfo::generate_test_instances()
{
  list<ObjectMetaInfo> o;
  ObjectMetaInfo m;
  m.size = 1024 * 1024;
  o.push_back(std::move(m));
  o.emplace_back();
  return o;
}

void ObjectMetaInfo::dump(Formatter *f) const
{
  encode_json("size", size, f);
  encode_json("mtime", utime_t(mtime), f);
}

list<ObjectCacheInfo> ObjectCacheInfo::generate_test_instances()
{
  using ceph::encode;
  list<ObjectCacheInfo> o;
  ObjectCacheInfo i;
  i.status = 0;
  i.flags = CACHE_FLAG_MODIFY_XATTRS;
  string s = "this is a string";
  string s2 = "this is a another string";
  bufferlist data, data2;
  encode(s, data);
  encode(s2, data2);
  i.data = data;
  i.xattrs["x1"] = data;
  i.xattrs["x2"] = data2;
  i.rm_xattrs["r2"] = data2;
  i.rm_xattrs["r3"] = data;
  i.meta.size = 512 * 1024;
  o.push_back(std::move(i));
  o.emplace_back();
  return o;
}

void ObjectCacheInfo::dump(Formatter *f) const
{
  encode_json("status", status, f);
  encode_json("flags", flags, f);
  encode_json("data", data, f);
  encode_json_map("xattrs", "name", "value", "length", xattrs, f);
  encode_json_map("rm_xattrs", "name", "value", "length", rm_xattrs, f);
  encode_json("meta", meta, f);

}

list<RGWCacheNotifyInfo> RGWCacheNotifyInfo::generate_test_instances()
{
  list<RGWCacheNotifyInfo> o;
  o.emplace_back();
  return o;
}

void RGWCacheNotifyInfo::dump(Formatter *f) const
{
  encode_json("op", op, f);
  encode_json("obj", obj, f);
  encode_json("obj_info", obj_info, f);
  encode_json("ofs", ofs, f);
  encode_json("ns", ns, f);
}

