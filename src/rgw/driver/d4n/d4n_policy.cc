#include "d4n_policy.h"

#include <iomanip>  // for std::setprecision

#include "../../../common/async/yield_context.h"
#include "common/split.h"

#include "yield_completion.h"
#include "rgw_perf_counters.h"

namespace rgw { namespace d4n {

// initiate a call to async_exec() on the connection's executor
// 把策略同步请求派发到 Redis 连接自己的执行器。
struct initiate_exec {
  // 排队期间持有共享连接，防止调用方先释放它。
  std::shared_ptr<boost::redis::connection> conn;

  // 发起操作使用连接提供的执行器类型。
  using executor_type = boost::redis::connection::executor_type;
  // 让 Asio 取到连接关联的串行执行器。
  executor_type get_executor() const noexcept { return conn->get_executor(); }

  // 请求与回复按引用借用，必须一直有效到完成通知。
  template <typename Handler, typename Response>
  void operator()(Handler handler, const boost::redis::request& req, Response& resp)
  {
    // 完成处理器接管一份连接引用，覆盖异步执行期。
    auto h = asio::consign(std::move(handler), conn);
    // 已在目标执行器内可直接发起，否则排队等待调度。
    return asio::dispatch(get_executor(),
        [c=conn, &req, &resp, h=std::move(h)] () mutable {
          // 将最终完成通知交由 Redis 操作触发。
          c->async_exec(req, resp, std::move(h));
        });
  }
};

// 用相同的发起器适配策略提供的等待令牌。
template <typename Response, typename CompletionToken>
auto async_exec(std::shared_ptr<connection> conn,
                const boost::redis::request& req,
                Response& resp, CompletionToken&& token)
{
  // 完成签名传递错误和字节数，命令结果另写入响应。
  return asio::async_initiate<CompletionToken,
         void(boost::system::error_code, std::size_t)>(
      initiate_exec{std::move(conn)}, token, req, resp);
}


// 恢复本地策略状态，建立后台任务并初始化跨节点权重。
int LFUDAPolicy::init(CephContext* cct, const DoutPrefixProvider* dpp, asio::io_context& io_context, rgw::sal::Driver* _driver) {
  response<int, int, int, int> resp;
  // 静态恢复回调捕获首次初始化时的策略实例。
  static auto obj_callback = [this](
          const DoutPrefixProvider* dpp, const std::string& key, const std::string& version, bool deleteMarker, uint64_t size, 
			    double creationTime, const rgw_user user, const std::string& etag, const std::string& bucket_name, const std::string& bucket_id,
			    const rgw_obj_key& obj_key, optional_yield y, std::string& restore_val) {
    // 以恢复出的失效属性决定对象状态，不额外增加块引用。
    update_dirty_object(dpp, key, version, deleteMarker, size, creationTime, user, etag, bucket_name, bucket_id, obj_key, RefCount::NOOP, y, restore_val);
  };

  // 块回调接收缓存驱动还原的位置、脏位和权重。
  static auto block_callback = [this](
          const DoutPrefixProvider* dpp, const std::string& key, uint64_t offset, uint64_t len, const std::string& version, bool dirty, optional_yield y, std::string& restore_val) {
    // 复用正常入堆路径，已有权重时不把恢复视作新访问。
    update(dpp, key, offset, len, version, dirty, RefCount::NOOP, y, restore_val);
  };

  // 在消费者启动前重建两类条目，这里没有检查恢复返回值。
  cacheDriver->restore_blocks_objects(dpp, obj_callback, block_callback);

  // 保存过滤器传入的下一层驱动，后台写入绕开本层。
  driver = _driver;
  // 仅开启写缓存时才需要后台消费脏对象。
  if (dpp->get_cct()->_conf->d4n_writecache_enabled) {
    // 先清除退出标志，再向线程交出清理入口。
    quit = false;
    // 线程借用策略和日志上下文，启动不代表已写回任何对象。
    tc = std::thread(&CachePolicy::cleaning, this, dpp);
  }

  // 不论是否启用写回，块权重都由独立线程批量保存。
  lwthread = std::thread(&LFUDAPolicy::localweight_writer, this, dpp);
  // 此处在线程启动之后才重置共享退出标志。
  lw_quit = false;

  try {
    boost::system::error_code ec;
    response<
      ignore_t,
      ignore_t,
      ignore_t,
      response<std::optional<int>, std::optional<int>>
    > resp;
    request req;
    // 合并节点统计初始化与年龄的条件写入。
    req.push("MULTI");
    // 用当前累计权重、条目数和本地地址覆盖最小权重记录。
    req.push("HSET", "lfuda", "minLocalWeights_sum", std::to_string(weightSum), /* New cache node will always have the minimum average weight */
              "minLocalWeights_size", std::to_string(entries_map.size()), 
              "minLocalWeights_address", dpp->get_cct()->_conf->rgw_d4n_local_rgw_address);
    // 已存在的全局年龄由其他节点维护，初始化时予以保留。
    req.push("HSETNX", "lfuda", "age", age); /* Only set maximum age if it doesn't exist */
    req.push("EXEC");
  
    // 等待事务执行，未逐项核实 EXEC 内两个结果。
    async_exec(conn, req, resp, rgw::maybe_yield(dpp, y, ec));

    // 返回错误时前面启动的线程仍可能运行，周期协程尚未创建。
    if (ec) {
      ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  // 标准异常映射为参数错误，不在本函数回收线程。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  // 在驱动事件循环启动分离协程，初始化不等待首轮同步完成。
  asio::co_spawn(io_context.get_executor(),
		   redis_sync(dpp, y), asio::detached);

  return 0;
}

// 在本机淘汰年龄与 Redis 记录之间选择较大值。
int LFUDAPolicy::age_sync(const DoutPrefixProvider* dpp, optional_yield y) {
  response< std::optional<std::string> > resp;

  try { 
    boost::system::error_code ec;
    request req;
    // 只取全局哈希中的年龄字段。
    req.push("HGET", "lfuda", "age");
      
    // 等待远端值再决定写回方向。
    async_exec(conn, req, resp, rgw::maybe_yield(dpp, y, ec));

    // 读取失败直接交给周期任务，不覆盖本机年龄。
    if (ec) {
      ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  } catch (std::exception &e) {
    return -EINVAL;
  }

  // 空串或本地更大时尝试发布，缺失可选值与数字转换异常在捕获范围外。
  if (std::get<0>(resp).value().value().empty() || age > std::stoi(std::get<0>(resp).value().value())) { /* Set new maximum age */
    try { 
      boost::system::error_code ec;
      response<ignore_t> ret;
      request req;
      // 比较和写入分两次执行，其他节点可能在中间更新年龄。
      req.push("HSET", "lfuda", "age", age);

      // 等待发布完成，不再读取确认最终最大值。
      async_exec(conn, req, ret, rgw::maybe_yield(dpp, y, ec));

      // 写失败保留本地年龄，下一轮可重新比较。
      if (ec) {
	ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "() ERROR: " << ec.what() << dendl;
	return -ec.value();
      }
    } catch (std::exception &e) {
      return -EINVAL;
    }
  } else {
    // 远端不小时采用其数值，此路径未获取块锁。
    age = std::stoi(std::get<0>(resp).value().value());
  }

  return 0;
}

// 按变化幅度决定是否比较全局均值，每轮另发布本机统计。
int LFUDAPolicy::local_weight_sync(const DoutPrefixProvider* dpp, optional_yield y) {
  // 与基线相差严格超过一成才触发比较，基线为零时任意非零变化都满足。
  if (fabs(weightSum - postedSum) > (postedSum * 0.1)) {
    response<std::vector<std::string>> resp;

    try { 
      boost::system::error_code ec;
      request req;
      // 同时读取最小均值记录的分子与分母。
      req.push("HMGET", "lfuda", "minLocalWeights_sum", "minLocalWeights_size");
	
      // 先等 Redis 快照，随后才读取本机条目数。
      async_exec(conn, req, resp, rgw::maybe_yield(dpp, y, ec));

      // 此处失败会跳过本轮本机统计发布。
      if (ec) {
	ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "() ERROR: " << ec.what() << dendl;
	return -ec.value();
      }
    } catch (std::exception &e) {
      return -EINVAL;
    }
  
    // 远端条目数直接作浮点除数，没有像本地一样判零。
    float minAvgWeight = std::stof(std::get<0>(resp).value()[0]) / std::stof(std::get<0>(resp).value()[1]);
    float localAvgWeight = 0;
    // 空表沿用零均值，大小读取未与块表更新共用锁。
    if (entries_map.size())
      localAvgWeight = static_cast<float>(weightSum) / static_cast<float>(entries_map.size());

    // 只有本地均值更低才改写全局记录。
    if (localAvgWeight < minAvgWeight) { /* Set new minimum weight */
      try { 
	boost::system::error_code ec;
	response<ignore_t> resp;
	request req;
	// 在同一次哈希写中发布权重、样本数和节点地址。
	req.push("HSET", "lfuda", "minLocalWeights_sum", std::to_string(weightSum), 
                  "minLocalWeights_size", std::to_string(entries_map.size()), 
                  "minLocalWeights_address", dpp->get_cct()->_conf->rgw_d4n_local_rgw_address);

	// 先等待全局写入，再处理本机地址键。
	async_exec(conn, req, resp, rgw::maybe_yield(dpp, y, ec));

	// 全局发布失败时提前结束本轮。
	if (ec) {
	  ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "() ERROR: " << ec.what() << dendl;
	  return -ec.value();
	}
      } catch (std::exception &e) {
	return -EINVAL;
      }
    } else {
      // 未取得更低均值时，远端总和同时覆盖本机累计值和比较基线。
      weightSum = std::stoi(std::get<0>(resp).value()[0]);
      postedSum = std::stoi(std::get<0>(resp).value()[0]);
    }
  }

  try { /* Post update for local cache */
    boost::system::error_code ec;
    response<ignore_t> resp;
    request req;
    // 即使未触发全局比较，也按节点地址发布当前总和与条目数。
    req.push("HSET", dpp->get_cct()->_conf->rgw_d4n_local_rgw_address, "avgLocalWeight_sum", std::to_string(weightSum), 
              "avgLocalWeight_size", std::to_string(entries_map.size()));

    // 等待节点统计写入，不计算或存储单独的平均值列。
    async_exec(conn, req, resp, rgw::maybe_yield(dpp, y, ec));

    // 节点写失败不会恢复前面已修改的全局记录。
    if (ec) {
      ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    return 0;
  } catch (std::exception &e) {
    return -EINVAL;
  }
}

// 分离协程立即同步一轮，再按配置间隔反复等待。
asio::awaitable<void> LFUDAPolicy::redis_sync(const DoutPrefixProvider* dpp, optional_yield y) {
  // 定时器绑定到当前协程执行器，供停止路径取消等待。
  rthread_timer.emplace(co_await asio::this_coro::executor);
  // 让后续挂起点通过异常报告取消。
  co_await asio::this_coro::throw_if_cancelled(true);
  // 只启用终止型取消请求。
  co_await asio::this_coro::reset_cancellation_state(
    asio::enable_terminal_cancellation());

  // 每轮先同步年龄，再比较权重，普通负返回值不终止循环。
  for (;;) try {
    /* Update age */
    // 比较先于赋值，ret 保存失败判断值而非原始负错误码。
    if (int ret = age_sync(dpp, y) < 0) {
      ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "() ERROR: " << ret << dendl;
    }
    
    /* Update minimum local weight sum */
    // 年龄同步失败仍尝试权重同步，此处同样只留下比较结果。
    if (int ret = local_weight_sync(dpp, y) < 0) {
      ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "() ERROR: " << ret << dendl;
    }

    // 每轮重读秒数，等待从本轮同步结束后算起。
    int interval = dpp->get_cct()->_conf->rgw_lfuda_sync_frequency;
    // 重设相对到期时间，使用单调时钟。
    rthread_timer->expires_after(std::chrono::seconds(interval));
    // 挂起协程让事件循环继续处理其他任务。
    co_await rthread_timer->async_wait(asio::use_awaitable);
  } catch (sys::system_error& e) {
    // 停止路径取消正在等待的定时器时由此退出循环。
    if (e.code() == asio::error::operation_aborted) {
      break;
    } else {
      ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "() ERROR: " << e.what() << dendl;
      // 其他系统错误重新进入下一轮，不补等当前间隔。
      continue;
    }
  }
}

/* Changes state to INVALID for dirty objects. An INVALID state indicates that a delete request has been
 issued on an object and it must be deleted rather than written to the backend. This lazy deletion occurs
 in the Cleaning method and prevents data races during concurrent requests. The method below returns "false"
 if the state has not been set to INVALID, and "true" if it has. The state is not set to INVALID when
 cleaning is in progress, a process which writes the object to the backend store. */
// 尝试阻止尚未开始的写回，已开始时等待对应键离队。
bool LFUDAPolicy::invalidate_dirty_object(const DoutPrefixProvider* dpp, const std::string& key) {
  // 持对象锁检查和标记状态，避免清理同时把待处理项改成写回中。
  std::unique_lock<std::mutex> l(lfuda_cleaning_lock);

  // 没有脏对象时无需访问缓存属性。
  if (o_entries_map.empty())
    return false;

  // 按含版本的头键定位待处理对象。
  auto p = o_entries_map.find(key);
  // 已出队的对象不能再由本路径失效。
  if (p == o_entries_map.end()) {
    ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): key=" << key << " not found" << dendl;
    return false;
  }

  // 只有清理尚未接手的条目能改为失效。
  if (p->second.second == State::INIT) {
    ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): Setting State::INVALID for key=" << key << dendl;
    // 先改变内存状态，清理线程随后会走缓存删除路径。
    p->second.second = State::INVALID;
    // 持对象锁保存失效属性，使重启恢复可识别该状态。
    int ret = cacheDriver->set_attr(dpp, key, RGW_CACHE_ATTR_INVALID, "1", y);
    // 属性失败返回假，但前面的内存状态不会撤销。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "(): Failed to set xattr, ret=" << ret << dendl;
      return false;
    }
    return true;
  // 正在写回时不能再把本次任务改成删除。
  } else if (p->second.second == State::IN_PROGRESS) {
    // 等待释放对象锁，醒来重查该键是否已被移除。
    state_cond.wait(l, [this, &key]{ return (o_entries_map.find(key) == o_entries_map.end()); });
  }

  // 已失效或等到出队都返回假，只有本次成功标记才返回真。
  return false;
}

// 在调用方持块锁时从堆顶还原候选块的目录定位信息。
CacheBlock* LFUDAPolicy::get_victim_block(const DoutPrefixProvider* dpp, optional_yield y) {
  // 空堆无法提供释放空间的候选。
  if (entries_heap.empty()) {
    return nullptr;
  }

  /* Get victim cache block */
  // 只查看堆顶，后续失败也不遍历其他节点。
  LFUDAEntry* entry = entries_heap.top();
  std::string key = entry->key;
  // 成功时由淘汰方释放描述，后面两个空返回路径未释放此分配。
  CacheBlock* victim = new CacheBlock();

  // 数据键按桶、版本、对象、偏移和长度拆分。
  auto parts = split(key, "#");
  std::vector<std::string> block_info;
  block_info.assign(parts.begin(), parts.end());
  
  // 不足五段的头键或其他格式都会中止本次选择。
  if (block_info.size() != 5) {
    ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "(): Key of the top entry in the min heap has not been constructed correctly." << dendl;
    return nullptr;
  }

  // 前三段直接使用缓存键中的编码文本。
  victim->cacheObj.bucketName = block_info[0]; 
  victim->version = block_info[1]; 
  victim->cacheObj.objName = block_info[2]; 
  // 最后两段按十进制字节偏移和长度解析。
  victim->blockID = std::stoull(block_info[3]); 
  victim->size = std::stoull(block_info[4]); 

  /* check dirty flag of entry to be evicted, if the flag is dirty, all entries on the local node are dirty
    check refcount also, if refcount > 0 then no entries are available for eviction */
  // 堆顶脏或在用就放弃，不能据此推断其他块都不可淘汰。
  if (entry->dirty || entry->refcount > 0) {
    ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "(): Top entry in min heap is dirty or with positive refcount, no entry is available for eviction!" << dendl;
    return nullptr;
  }

  // 返回的是新建描述，策略节点仍在堆里。
  return victim;
}

// 在本地查询块是否登记，不验证缓存文件是否仍可读。
int LFUDAPolicy::exist_key(const std::string& key) {
  // 与淘汰和更新共用块锁，结果仅代表查询时刻。
  const std::lock_guard l(lfuda_lock);
  // 表中存在即命中，引用数不随本次查询改变。
  if (entries_map.count(key) != 0) {
    return true;
  }

  return false;
}

// 尝试为新写入腾出空间，依次撤销策略项、节点位置和缓存内容。
int LFUDAPolicy::eviction(const DoutPrefixProvider* dpp, uint64_t size, optional_yield y) {
  int ret = -1;
  // 先查可用字节，正文调用传字节数，写头调用传属性项数。
  uint64_t freeSpace = cacheDriver->get_free_space(dpp, y);

  // 每次按实测剩余量决定是否再淘汰一块，不为后续写入预留空间。
  while (freeSpace < size) { // TODO: Think about parallel reads and writes; can this turn into an infinite loop?
    // 在同一临界区检查堆顶、查表和摘除，阻止引用更新插入。
    std::unique_lock<std::mutex> l(lfuda_lock);
    // 只取当前排名最靠前的候选描述。
    CacheBlock* victim = get_victim_block(dpp, y);
  
    // 无法选择时释放锁并报告空间不足，不等待引用归零。
    if (victim == nullptr) {
      ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "(): Could not retrieve victim block." << dendl;
      delete victim;
      l.unlock();
      return -ENOSPC;
    }

    // 保留本地完整键，后续删除缓存仍要用它。
    std::string key = entries_heap.top()->key;
    auto it = entries_map.find(key);
    // 堆顶在表中没有对应项时释放临时描述并终止。
    if (it == entries_map.end()) {
      delete victim;
      l.unlock();
      return -ENOENT;
    }

    // 整数除法舍弃余数，后面用此均值重算总和。
    int avgWeight = weightSum / entries_map.size();
    /* the following part takes care of updating the weight (globalWeight) of the block if this is the last copy in a remote setup
       and is pushed out to a remote cache where space is available */
#if 0
    if (victim->cacheObj.hostsList.size() == 1 && *(victim->cacheObj.hostsList.begin()) == dpp->get_cct()->_conf->rgw_d4n_local_rgw_address) { /* Last copy */
      if (victim->globalWeight) {
	it->second->localWeight += victim->globalWeight;
        (*it->second->handle)->localWeight = it->second->localWeight;
	entries_heap.decrease(it->second->handle); // larger value means node must be decreased to maintain min heap 
	if ((ret = cacheDriver->set_attr(dpp, key, RGW_CACHE_ATTR_LOCAL_WEIGHT, std::to_string(it->second->localWeight), y)) < 0) { 
	  delete victim;
	  return ret;
        }

	victim->globalWeight = 0;
      }

      if (it->second->localWeight > avgWeight) {
	// TODO: push victim block to remote cache
	// add remote cache host to host list
      }
    }

    victim->globalWeight += it->second->localWeight;
    if ((ret = blockDir->update_field(dpp, victim, "globalWeight", std::to_string(victim->globalWeight), y)) < 0) {
      delete victim;
      return ret;
    }
#endif
    //erase also updates weightSum, is the following needed?
    // 这里已扣候选权重，下方 _erase 还会扣一次非负权重。
    weightSum = (avgWeight * entries_map.size()) - it->second->localWeight;

    // 淘汰权重抬高本机年龄下限，影响后续新块和命中计分。
    age = std::max(it->second->localWeight, age);
    // 在已有锁下摘除堆与表中的条目。
    _erase(dpp, key, y);

    // 先解锁再等目录和缓存操作，其他线程此时已查不到旧策略项。
    l.unlock();

    //Need to get and then update the host atomically in a remote setup
    // 从目录去掉本机端点，失败只释放候选描述，不恢复已摘除的节点。
    if ((ret = blockDir->remove_host(dpp, victim, dpp->get_cct()->_conf->rgw_d4n_local_rgw_address, y)) < 0) {
      delete victim;
      return ret;
    }

    // 目录处理完后只需保留此前复制的本地键。
    delete victim;

    // 最后删除实际缓存内容，失败时前两步不会回滚。
    if ((ret = cacheDriver->delete_data(dpp, key, y)) < 0) {
      return ret;
    }

    ldpp_dout(dpp, 2) << "LFUDAPolicy::" << __func__ << "(): Block " << key << " has been evicted." << dendl;

    if (perfcounter) {
      perfcounter->inc(l_rgw_d4n_cache_evictions);
    }
    // 再读可用字节，不能仅按候选长度推算空间增长。
    freeSpace = cacheDriver->get_free_space(dpp, y);
  }
  
  return 0;
}

// 把命中检查与引用调整合在一次持锁期间。
bool LFUDAPolicy::update_refcount_if_key_exists(const DoutPrefixProvider* dpp, const std::string& key, uint8_t op, optional_yield y)
{
  ldpp_dout(dpp, 20) << "LFUDAPolicy::" << __func__ << "(): updating refcount for entry: " << key << dendl;
  // 淘汰方在此期间无法摘走找到的节点。
  const std::lock_guard l(lfuda_lock);
  // 按缓存键取堆节点，未命中不创建新条目。
  auto entry = find_entry(key);
  uint64_t refcount = 0;
  // 返回假表示调用方未获得该块的引用。
  if (entry == nullptr) {
    return false;
  }
  refcount = entry->refcount;
  ldpp_dout(dpp, 20) << "LFUDAPolicy::" << __func__ << "(): old refcount is: " << refcount << dendl;
  // 增加一次使用计数会阻止堆顶被淘汰。
  if (op == RefCount::INCR) {
    refcount += 1;
  // 释放操作只在计数非零时递减，避免无符号下溢。
  } else if (op == RefCount::DECR) {
    if (refcount > 0) {
      refcount -= 1;
    }
  }
  // 通过句柄改动堆和映射共享的同一个节点。
  (*entry->handle)->refcount = refcount;
  // 引用数参与比较，修改后重新维护堆顺序。
  entries_heap.update(entry->handle);
  ldpp_dout(dpp, 20) << "LFUDAPolicy::" << __func__ << "(): updated refcount is: " << (*entry->handle)->refcount << dendl;

  // 命中即返回真，空操作也可能没有改变计数。
  return true;
}

// 合并访问、恢复和清脏事件，维护块堆及待保存的本地权重。
void LFUDAPolicy::update(const DoutPrefixProvider* dpp, const std::string& key, uint64_t offset, uint64_t len, const std::string& version, std::optional<bool> dirty, uint8_t op, optional_yield y, std::string& restore_val)
{
  ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): updating entry: " << key << dendl;
  using handle_type = boost::heap::fibonacci_heap<LFUDAEntry*, boost::heap::compare<EntryComparator<LFUDAEntry>>>::handle_type;
  // 分别记录是否计作访问和是否需要唤醒后台线程。
  bool updateLocalWeight = true, should_notify = false;
  {
    // 持块锁完成查找、堆调整和批次登记，防止淘汰插入中途。
    const std::lock_guard l(lfuda_lock);
    // 新块默认以当前年龄作为初始权重。
    int localWeight = age;
    // 查找原条目以继承脏位、引用和历史权重。
    auto entry = find_entry(key);
    uint64_t refcount = 0;
    // 恢复串非空时沿用持久化权重，不重复排队写属性。
    if (!restore_val.empty()) {
      updateLocalWeight = false;
      // 数字串按无符号值解析后赋给整型权重。
      localWeight = std::stoull(restore_val);
      ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): restored localWeight is: " << localWeight << dendl;
    }

    /* check the dirty flag in the existing entry for the key and the incoming dirty flag. If the
      incoming dirty flag is false, that means update() is invoked as part of cleaning process,
      so we must not update its localWeight. */
    // 只有命中旧节点才应用引用增减，新节点从零引用起步。
    if (entry) {
      refcount = entry->refcount;
      // 已脏且明确传入新状态时才判断是否为清脏。
      if (entry->dirty && dirty.has_value()) {
        bool is_dirty = dirty.value();
        // 从脏转干净保留原权重，避免后台写回变成一次访问。
        if (!is_dirty) {
          localWeight = entry->localWeight;
          updateLocalWeight = false;
        }
      }
      // 普通命中在原权重上累加当前年龄。
      if (updateLocalWeight) {
        localWeight = entry->localWeight + age;
      }
      // 本次访问可同时持有一次块引用。
      if (op == RefCount::INCR) {
        refcount += 1;
      }
      // 释放时检查旧值，零引用不能再减。
      if (op == RefCount::DECR) {
        if (refcount > 0) {
          refcount -= 1;
        }
      }
    }
    //pick the existing value of dirty, if no value has been passed in
    bool is_dirty = false;
    // 显式脏位优先，包含明确传入的假值。
    if (dirty.has_value()) {
      is_dirty = dirty.value();
    // 省略时继承旧值，新块则沿用默认干净状态。
    } else if (entry) {
      is_dirty = entry->dirty;
    }
    ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): updated refcount is: " << refcount << dendl;

    // 原地替换位置、版本和使用状态，偏移与长度即使为零也会覆盖。
    if (entry) {
      entry->key = key;
      entry->offset = offset;
      entry->len = len;
      entry->version = version;
      entry->dirty = is_dirty;
      entry->refcount = refcount;
      entry->localWeight = localWeight;
      // 通知堆重新比较已改变权重和脏位的节点。
      entries_heap.update(entry->handle, entry);
    } else {
      // 未命中时分配由堆与映射共同指向的新节点。
      LFUDAEntry* e = new LFUDAEntry(key, offset, len, version, is_dirty, refcount, localWeight);
      // 入堆取得用于后续定位的句柄。
      handle_type handle = entries_heap.push(e);
      // 把句柄写回节点，后续删除无需遍历。
      e->set_handle(handle);
      // 完整缓存键映射到同一节点。
      entries_map.emplace(key, e);
    }

    // 只有计作访问的更新才进入权重写批次。
    if (updateLocalWeight) {
      // emplace 不覆盖已有键，同一批内多次访问保留第一次权重。
      updated_blocks.emplace(key, localWeight);
      // 达到不同键数量阈值后安排锁外通知。
      if (updated_blocks.size() >= LOCALWEIGHT_BATCH_SIZE) {
        should_notify = true;
      }
    }

    // 每次都累加完整非负权重，没有先减旧值，不能视为精确堆权重和。
    weightSum += ((localWeight < 0) ? 0 : localWeight);
  } //lock will be released here
  // 在锁外通知，写线程可立即取锁交换待写表。
  if (should_notify) {
    ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): notify_one: "<< dendl;
    lw_cond.notify_one();
  }
}

// 登记待处理的对象快照，恢复时同时还原失效状态。
void LFUDAPolicy::update_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, const std::string& version, bool deleteMarker, uint64_t size, double creationTime, const rgw_user& user, const std::string& etag, const std::string& bucket_name, const std::string& bucket_id, const rgw_obj_key& obj_key, uint8_t op, optional_yield y, std::string& restore_val)
{
  using handle_type = boost::heap::fibonacci_heap<LFUDAObjEntry*, boost::heap::compare<ObjectComparator<LFUDAObjEntry>>>::handle_type;
  State state{State::INIT};
  ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): Before acquiring lock, adding entry: " << key << dendl;

  // 只有属性串恰为一才跳过后端写回，直接等待清除。
  if (!restore_val.empty() && restore_val == "1") { // No need to set the xattr because this case only occurs when the state has
    state = State::INVALID;                         // been retrieved from the xattr itself.
    ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): State restored to INVALID." << dendl;
  } else {
    // 新写入和其他恢复值都从待写回状态开始。
    state = State::INIT;
  }

  {
    // 同一对象锁保护时间堆入队与状态表登记。
    const std::lock_guard l(lfuda_cleaning_lock);
    // 复制所有者、桶、对象实例及提交所需的元数据。
    LFUDAObjEntry* e = new LFUDAObjEntry{key, version, deleteMarker, size, creationTime, user, etag, bucket_name, bucket_id, obj_key};
    // 先按时间入堆，返回的位置供延期和移除使用。
    handle_type handle = object_heap.push(e);
    e->set_handle(handle);
    // 同键重复插入不会替换旧映射，前面的入堆也未撤销。
    o_entries_map.emplace(key, std::make_pair(e, state));
  }
  // 释放对象锁后唤醒等待新任务的清理线程。
  cond.notify_one();
}

// 已持块锁时同步移除权重、堆节点与键映射。
bool LFUDAPolicy::_erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y)
{
  auto p = entries_map.find(key);
  // 未命中时不改权重和堆。
  if (p == entries_map.end()) {
    return false;
  }

  // 只扣非负权重，与更新时的累加规则对应。
  weightSum -= ((p->second->localWeight < 0) ? 0 : p->second->localWeight);

  // 在释放节点前用其句柄摘堆，避免堆保留悬空指针。
  entries_heap.erase(p->second->handle);
  // 销毁节点后再去掉映射，不触及缓存文件。
  delete p->second;
  p->second = nullptr;
  entries_map.erase(p);
  
  return true;
}

// 对外提供自行持锁的块移除入口。
bool LFUDAPolicy::erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y)
{
  // 与引用更新互斥，内部摘除无需再次加锁。
  const std::lock_guard l(lfuda_lock);
  return _erase(dpp, key, y);
}

// 让对象从清理队列和状态表一起离开。
bool LFUDAPolicy::erase_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y)
{
  {
    // 持对象锁防止失效请求看到只移除一半的状态。
    const std::lock_guard l(lfuda_cleaning_lock);
    auto p = o_entries_map.find(key);
    // 找不到对象时直接返回假，也不会发送通知。
    if (p == o_entries_map.end()) {
      return false;
    }

    // 先凭句柄摘堆，随后销毁对象快照。
    object_heap.erase(p->second.first->handle);
    delete p->second.first;
    p->second.first = nullptr;
    // 移除映射后等待该键消失的谓词才可能成立。
    o_entries_map.erase(p);
  }
  // 解锁后只唤醒一个等待者，通知不携带后端结果。
  state_cond.notify_one();
  return true;
}

// 分块清除失效对象，返回忙时之前删除的块不会恢复。
int LFUDAPolicy::delete_data_blocks(const DoutPrefixProvider* dpp, LFUDAObjEntry* e, optional_yield y) {
  // 以对象字节数为开区间终点，从偏移零开始。
  off_t lst = e->size, fst = 0;

  do {
    // 空对象不生成正文键。
    if (fst >= lst) {
      break;
    }
    // 本块末端取配置上限与对象末端的较小值。
    off_t cur_size = std::min<off_t>(fst + dpp->get_cct()->_conf->rgw_max_chunk_size, lst);
    off_t cur_len = cur_size - fst;
    // 键中同时编码起点和实际长度，尾块可能不足一整块。
    std::string oid_in_cache = rgw::sal::get_key_in_cache(e->key, std::to_string(fst), std::to_string(cur_len));

    int ret = -1;
    // 在块锁下读取当前块引用，与引用增减互斥。
    std::unique_lock<std::mutex> ll(lfuda_lock);
    auto it = entries_map.find(oid_in_cache);
    // 未登记的块也会尝试删除实际缓存内容。
    if (it != entries_map.end()) {
      // 仍有引用时返回忙，局部锁随返回自动释放。
      if (it->second->refcount > 0) {
        return -EBUSY;//better error code?
      }
    }
    // 删除前放锁，引用检查和实际删除不是原子操作。
    ll.unlock();
    // 先删除缓存数据，成功后才尝试清理策略项。
    if ((ret = cacheDriver->delete_data(dpp, oid_in_cache, y)) == 0) {
      // 策略项缺失也报参数错误，即使数据已经删除。
      if (!(ret = erase(dpp, oid_in_cache, y))) {
	ldpp_dout(dpp, 0) << "Failed to delete policy entry for: " << oid_in_cache << ", ret=" << ret << dendl;
        return -EINVAL;
      }
    } else {
      ldpp_dout(dpp, 0) << "Failed to delete data block " << oid_in_cache << ", ret=" << ret << dendl;
      // 缓存删除错误统一转换为参数错误，停止处理余下块。
      return -EINVAL;
    }

    // 只在数据和策略项均已移除后推进到下一块。
    fst += cur_len;
  } while (fst < lst);

  return 0;
}

// 后台按时间处理脏对象，失效项只清缓存，其余交下一层 SAL。
void LFUDAPolicy::cleaning(const DoutPrefixProvider* dpp)
{
  // 启动时取一次清理间隔，后续时间比较和等待均以秒计。
  const int interval = dpp->get_cct()->_conf->rgw_d4n_cache_cleaning_interval;
  // 每轮重新检查退出标志，在途存储操作不会因此自动取消。
  while(!quit) {
    ldpp_dout(dpp, 20) << __func__ << " : " << " Cache cleaning!" << dendl;
    // 每轮重置本次读取长度、头属性和失效判断。
    uint64_t len = 0;
    rgw::sal::Attrs obj_attrs;
    bool invalid = false;
  
    ldpp_dout(dpp, 20) << "LFUDAPolicy::" << __func__ << "" << __LINE__ << "(): Before acquiring cleaning-lock" << dendl;
    // 对象锁保护堆顶选择，空队列等待也使用它。
    std::unique_lock<std::mutex> l(lfuda_cleaning_lock);
    LFUDAObjEntry* e;
    // 有任务时只借用最早节点的指针，尚未摘堆。
    if (object_heap.size() > 0) {
      e = object_heap.top();
    } else {
      // 无任务时释放锁等待，重新持锁检查入队或退出。
      cond.wait(l, [this]{ return (!object_heap.empty() || quit); });
      // 醒来回到循环顶部，重新检查退出状态并选取堆顶。
      continue;
    }
    ldpp_dout(dpp, 10) <<__LINE__ << " " << __func__ << "(): e->key=" << e->key << dendl;
    ldpp_dout(dpp, 10) << __LINE__ << " " << __func__ << "(): e->delete_marker=" << e->delete_marker << dendl;
    ldpp_dout(dpp, 10) << __LINE__ << " " << __func__ << "(): e->version=" << e->version << dendl;
    ldpp_dout(dpp, 10) << __LINE__ << " " << __func__ << "(): e->bucket_name=" << e->bucket_name << dendl;
    ldpp_dout(dpp, 10) << __LINE__ << " " << __func__ << "(): e->bucket_id=" << e->bucket_id << dendl;
    ldpp_dout(dpp, 10) << __LINE__ << " " << __func__ << "(): e->user=" << e->user << dendl;
    ldpp_dout(dpp, 10) << __LINE__ << " " << __func__ << "(): e->obj_key=" << e->obj_key << dendl;
    // 计算时间差前已释放对象锁，裸指针本身不保证节点存活。
    l.unlock();

    // 当前时间与记录时间相差的秒数被转换为整数。
    int diff = std::difftime(time(NULL), e->creationTime);
    // 键非空且严格超过间隔才处理，相等时也不进入底部定时等待。
    if (!e->key.empty() && (diff > interval)) { // if block is dirty and written more than interval seconds ago
      // 重新持锁确认表中状态，期间可能发生失效请求。
      l.lock();
      auto p = o_entries_map.find(e->key);
      // 键已不在表中则放锁重新选取。
      if (p == o_entries_map.end()) {
	l.unlock();
	continue;
      }
      // 失效项保持原状态，本轮只走删除路径。
      if (p->second.second == State::INVALID) {
	invalid = true;
      } else {
        // 在释放锁前标为写回中，后来的失效请求将等待出队。
        p->second.second = State::IN_PROGRESS;
      }
      // 下层存储操作不占用对象锁，其他头键仍可入队。
      l.unlock();
      
      // If the state is invalid, the blocks must be deleted from the cache rather than written to the backend.
      // 失效快照不能再写入后端，以免旧内容重新出现。
      if (invalid) {
	ldpp_dout(dpp, 10) << __func__ << "(): State is INVALID; deleting object." << dendl;
	int ret = -1;
	//check if key exists and get the refcount of block, if greater than zero then modify the creationTime of dirty object to attempt to delete later
	// 改持块锁检查头记录是否还在被读取。
	std::unique_lock<std::mutex> ll(lfuda_lock);
	auto it = entries_map.find(e->key);
	// 只有策略表中仍有头记录才尝试删除头缓存。
	if (it != entries_map.end()) {
	  // 正引用阻止本轮删除，避免直接清除在用的头。
	  if (it->second->refcount > 0) {
	    // 此处仍持块锁，再取对象锁调整时间堆。
	    l.lock();
	    //deferring the deletion of the invalid object
	    // 在原时间上增加半个间隔，整数除法可能得到零。
	    (*e->handle)->creationTime = (*e->handle)->creationTime + interval/2;
	    ldpp_dout(dpp, 20) << "LFUDAPolicy::" << __func__ << "(): updated creation time is: " << (*e->handle)->creationTime << dendl;
	    // 排序键已变，重新排堆后再选候选。
	    object_heap.update(e->handle);
	    l.unlock();
	    // 结束本轮时块锁也随作用域释放。
	    continue;
	  }
	  // 释放块锁再交给缓存驱动删除头。
	  ll.unlock();
	  // 只有删除内容成功才移除头的策略记录。
	  if ((ret = cacheDriver->delete_data(dpp, e->key, y)) == 0) {
	    // 策略删除失败只记录，仍继续处理正文。
	    if (!(ret = erase(dpp, e->key, y))) {
	      ldpp_dout(dpp, 0) << "Failed to delete head policy entry for: " << e->key << ", ret=" << ret << dendl; // TODO: what must occur during failure?
	    }
	  // 头删除失败也未阻止后续数据块清理。
	  } else {
	    ldpp_dout(dpp, 0) << "Failed to delete head object for: " << e->key << ", ret=" << ret << dendl;
	  }
	} else {
	  //ignore if block not found, as it could have been deleted earlier when refcount for it was 0
	  // 头策略项可能已在上轮移除，解锁后继续清剩余块。
	  ll.unlock();
	}

	// 删除标记没有需要遍历的正文。
	if (!e->delete_marker) {
	  // 普通对象从零偏移逐块清除，遇到忙块就停止。
	  ret = delete_data_blocks(dpp, e, y);
	  // 全部删除成功才从对象队列移除该普通对象。
	  if (ret == 0) {
	    // 出队同时通知等待这个头键消失的请求。
	    erase_dirty_object(dpp, e->key, null_yield);
	  // 正文仍有读者时保留任务，延后再次尝试。
	  } else if (ret == -EBUSY) {
	    // 此处块删除函数已经返回，只需重取对象锁。
	    l.lock();
	    //deferring the deletion of the invalid object
	    // 以原排序时间为基准延后半个间隔。
	    (*e->handle)->creationTime = (*e->handle)->creationTime + interval/2;
	    ldpp_dout(dpp, 20) << "LFUDAPolicy::" << __func__ << "(): updated creation time is: " << (*e->handle)->creationTime << dendl;
	    // 调整堆位置后重新进入选取循环。
	    object_heap.update(e->handle);
	    l.unlock();
	    continue;
	  // 其他错误只记录，任务仍留在堆中且时间未推迟。
	  } else {
	    ldpp_dout(dpp, 0) << "Failed to delete blocks for: " << e->key << ", ret=" << ret << dendl;
	  }
	} else {
    // 失效删除标记跳过正文清理，直接移除对象记录。
    erase_dirty_object(dpp, e->key, null_yield);
  }
      } else {
	// 正常任务用入队时保存的身份重建后端操作环境。
	rgw_user c_rgw_user = e->user; 
	//writing data to the backend
	//we need to create an atomic_writer
	// 从下一层驱动获取用户对象，后面据此构造所有者。
	std::unique_ptr<rgw::sal::User> c_user = driver->get_user(c_rgw_user);

	std::unique_ptr<rgw::sal::Bucket> c_bucket;
	// 租户、桶名与实例 ID 一起定位目标桶。
	rgw_bucket c_rgw_bucket = rgw_bucket(c_rgw_user.tenant, e->bucket_name, e->bucket_id);

	RGWBucketInfo c_bucketinfo;
	c_bucketinfo.bucket = c_rgw_bucket;
	c_bucketinfo.owner = c_rgw_user;
	// 在清理线程阻塞加载下层桶，不再经过 D4N 过滤器。
	int ret = driver->load_bucket(dpp, c_rgw_bucket, &c_bucket, null_yield);
	// 任意加载错误都会丢弃本次队列项，没有原地重试。
	if (ret < 0) {
	  ldpp_dout(dpp, 10) << __func__ << "(): load_bucket() returned ret=" << ret << dendl;
	  //Remove bucket should be implemented in d4n which will take care of deleting objects belonging to the bucket, and hence we should not reach here
	  // 删除跟踪项并唤醒等待者，不在此清除缓存脏位。
	  erase_dirty_object(dpp, e->key, null_yield);
	  continue;
	}

	// 用保留的对象键恢复含版本实例的操作目标。
	std::unique_ptr<rgw::sal::Object> c_obj = c_bucket->get_object(e->obj_key);
	// 记住显式的 null 实例，目录收尾时还需要这种拼法。
	bool null_instance = (c_obj->get_instance() == "null");
	if (null_instance) {
	  //clear the instance for backend store
	  // 下层操作前清空该实例，让后端按无实例形式处理。
	  c_obj->clear_instance();
	}
	ldpp_dout(dpp, 20) << __func__ << "(): c_obj oid =" << c_obj->get_oid() << dendl;

	// 用用户标识与显示名生成删除和写入共用的所有者。
	ACLOwner owner{c_user->get_id(), c_user->get_display_name()};

	ldpp_dout(dpp, 10) << __func__ << "(): e->key=" << e->key << dendl;
	int op_ret;
	// 删除标记使用删除接口，不能作为零字节普通对象写入。
	if (e->delete_marker) {
	  // 从下层对象取得删除操作，附带对象和桶的所有权信息。
	  std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = c_obj->get_delete_op();
	  del_op->params.obj_owner = owner;
	  del_op->params.bucket_owner = c_bucket->get_owner();
	  // 采用重新加载的桶版本控制状态。
	  del_op->params.versioning_status = c_bucket->get_info().versioning_status();
	  //populate marker_version_id only when delete marker is not null
    // 只有非 null 实例才传递显式删除标记版本。
    if (!null_instance) {
	    del_op->params.marker_version_id = e->version;
    }
	  // 请求下层执行删除并记录操作日志。
	  op_ret = del_op->delete_obj(dpp, null_yield, rgw::sal::FLAG_LOG_OP);
	  // 成功后读取下层结果，再进入两类任务共用的头清理阶段。
	  if (op_ret >= 0) {
	    bool delete_marker = del_op->result.delete_marker;
	    std::string version_id = del_op->result.version_id;
	    ldpp_dout(dpp, 20) << __func__ << "delete_obj delete_marker=" << delete_marker << dendl;
	    ldpp_dout(dpp, 20) << __func__ << "delete_obj version_id=" << version_id << dendl;
	  } else {
	    ldpp_dout(dpp, 20) << __func__ << "delete_obj returned ret=" << op_ret << dendl;
	    // 删除失败移除任务并跳过清脏，不会在本轮重新提交。
	    erase_dirty_object(dpp, e->key, null_yield);
	    continue;
	  }
	} else { //end-if delete_marker

	  // 普通脏对象向下一层申请原子写入器，正文和完成操作分开调用。
	  std::unique_ptr<rgw::sal::Writer> processor =  driver->get_atomic_writer(dpp,
		  null_yield,
		  c_obj.get(),
		  owner,
		  NULL,
		  0,
		  "");

	  // 准备写入资源后才能逐块提交正文。
	  op_ret = processor->prepare(null_yield);
	  // 准备失败时移除跟踪项，保留尚未清脏的缓存状态。
	  if (op_ret < 0) {
	    ldpp_dout(dpp, 20) << __func__ << "processor->prepare() returned ret=" << op_ret << dendl;
	    erase_dirty_object(dpp, e->key, null_yield);
	    continue;
	  }

	  // lst 是声明总字节数，fst 跟踪缓存读取进度，ofs 跟踪下层写进度。
	  off_t lst = e->size;
	  off_t fst = 0;
	  off_t ofs = 0;

	  // 通过数据处理接口向同一个原子写入器送块。
	  rgw::sal::DataProcessor* filter = processor.get();
	  bufferlist bl;
	  // 正文块不携带完整对象属性，先从头缓存读取。
	  op_ret = cacheDriver->get_attrs(dpp, e->key, obj_attrs, null_yield); //get obj attrs from head
	  // 取头失败则出队并放弃本次写回。
	  if (op_ret < 0) {
	    ldpp_dout(dpp, 20) << __func__ << "cacheDriver->get_attrs returned ret=" << op_ret << dendl;
	    erase_dirty_object(dpp, e->key, null_yield);
	    continue;
	  }
	  // 去掉缓存专用的大小、时间、命名空间和策略属性后再提交。
	  obj_attrs.erase(RGW_CACHE_ATTR_MTIME);
	  obj_attrs.erase(RGW_CACHE_ATTR_OBJECT_SIZE);
	  obj_attrs.erase(RGW_CACHE_ATTR_ACCOUNTED_SIZE);
	  obj_attrs.erase(RGW_CACHE_ATTR_EPOCH);
	  obj_attrs.erase(RGW_CACHE_ATTR_MULTIPART);
	  obj_attrs.erase(RGW_CACHE_ATTR_OBJECT_NS);
	  obj_attrs.erase(RGW_CACHE_ATTR_BUCKET_NAME);
	  obj_attrs.erase(RGW_CACHE_ATTR_LOCAL_WEIGHT);

	  // 每轮按缓存偏移重建块键，读取后交给下层处理。
	  do {
	    ceph::bufferlist data;
	    // 到达声明长度后停止取块，空对象直接进入结束处理。
	    if (fst >= lst){
	      break;
	    }
	    // 末块按剩余字节截短，实际长度是缓存键的一部分。
	    off_t cur_size = std::min<off_t>(fst + dpp->get_cct()->_conf->rgw_max_chunk_size, lst);
	    off_t cur_len = cur_size - fst;
	    // 用头键、当前偏移及本块预期长度定位缓存内容。
	    std::string oid_in_cache = rgw::sal::get_key_in_cache(e->key, std::to_string(fst), std::to_string(cur_len));
	    ldpp_dout(dpp, 10) << __func__ << "(): oid_in_cache=" << oid_in_cache << dendl;
	    rgw::sal::Attrs attrs;
	    // 从块内偏移零读取，调用返回值没有保存到 op_ret。
	    cacheDriver->get(dpp, oid_in_cache, 0, cur_len, data, attrs, null_yield);
	    // 这里检查的是先前操作结果，无法直接发现本次 get 的负返回值。
	    if (op_ret < 0) {
	      ldpp_dout(dpp, 20) << __func__ << "cacheDriver->get returned ret=" << op_ret << dendl;
	      // 出队会销毁 e，下面的 continue 只继续内层读块循环。
	      erase_dirty_object(dpp, e->key, null_yield);
	      continue;
	    }
	    // 以实际读出的字节数推进缓存位置，不按预期长度推进。
	    len = data.length();
	    fst += len;

	    // 零长度会跳出取块循环，即使尚未读够也继续后面的完成调用。
	    if (len == 0) {
	      // TODO: if len of any block is 0 for some reason, we must return from here?
	      break;
	    }

	    // 将缓冲区转交下层，写偏移为此前成功处理的字节数。
	    op_ret = filter->process(std::move(data), ofs);
	    // 数据处理失败后移除对象记录，但没有直接退出整个对象写回流程。
	    if (op_ret < 0) {
	      ldpp_dout(dpp, 20) << __func__ << "processor->process() returned ret=" << op_ret << dendl;
	      erase_dirty_object(dpp, e->key, null_yield);
	      // 此处继续的是内层循环，后续访问已移除的节点存在寿命风险。
	      continue;
	    }

	    // 只有下层接受本块后才推进写偏移。
	    ofs += len;
	  } while (len > 0);

	  // 用空缓冲结束数据流，返回值随后被 complete 覆盖。
	  op_ret = filter->process({}, ofs);

	  // 构造后台请求上下文，不借用原前台请求的协程。
	  const req_context rctx{dpp, null_yield, nullptr};
	  // 以队列时间重建修改时间，转换经过整秒时间类型。
	  ceph::real_time mtime = ceph::real_clock::from_time_t(e->creationTime);
	  // 把声明长度、标签和过滤后的属性交下层完成写入，RADOS 路径在此衔接桶索引更新。
	  op_ret = processor->complete(lst, e->etag, &mtime, ceph::real_clock::from_time_t(e->creationTime), obj_attrs,
				  std::nullopt, ceph::real_time(), nullptr, nullptr,
				  nullptr, nullptr, nullptr,
				  rctx, rgw::sal::FLAG_LOG_OP);

	  // 只有完成调用未返回负值才进入逐块清脏。
	  if (op_ret < 0) {
	    ldpp_dout(dpp, 20) << __func__ << "processor->complete() returned ret=" << op_ret << dendl;
	    // 失败会移除本机写回任务，不会在这里重新排队或撤销下层操作。
	    erase_dirty_object(dpp, e->key, null_yield);
	    continue;
	  }
	  /* invoke update() with dirty flag set to false, to update in-memory metadata for each block
	     reset values */
	  // 从头重新遍历声明长度范围，独立于上面的实际写偏移。
	  lst = e->size;
	  fst = 0;
	  do {
	    // 零字节对象跳过正文清脏，仍需更新头。
	    if (fst >= lst) {
	break;
	    }
	    // 按相同分块规则计算尾块实际长度。
	    off_t cur_size = std::min<off_t>(fst + dpp->get_cct()->_conf->rgw_max_chunk_size, lst);
	    off_t cur_len = cur_size - fst;

	    // 为本机策略与缓存属性重建完整数据键。
	    std::string oid_in_cache = rgw::sal::get_key_in_cache(e->key, std::to_string(fst), std::to_string(cur_len));
	    ldpp_dout(dpp, 20) << __func__ << "(): oid_in_cache =" << oid_in_cache << dendl;
	    //Update in-memory data structure for each block
	    // 显式传假清掉内存脏位，此处传入的偏移和长度均为零。
	    this->update(dpp, oid_in_cache, 0, 0, e->version, false, 0, y);

	    rgw::d4n::CacheBlock block;
	    // 目录另用桶 ID、对象标识和真实字节范围定位块。
	    block.cacheObj.bucketName = c_obj->get_bucket()->get_bucket_id();
	    block.cacheObj.objName = c_obj->get_key().get_oid();
	    block.size = cur_len;
	    block.blockID = fst;
            // 本地脏属性改为零成功后才更新 Redis，内存状态此前已改变。
            if ((op_ret = cacheDriver->set_attr(dpp, oid_in_cache, RGW_CACHE_ATTR_DIRTY, "0", y)) == 0) {
        std::string dirty = "false";
	      // 目录接口把文本假值规范化成数字串。
	      op_ret = blockDir->update_field(dpp, &block, "dirty", dirty, null_yield);
	      // 目录更新失败只记录，仍处理下一块。
	      if (op_ret < 0) {
		ldpp_dout(dpp, 0) << __func__ << "updating dirty flag in block directory failed, ret=" << op_ret << dendl;
	      }
            // 缓存属性更新失败时跳过该块的目录更新。
            } else {
	      ldpp_dout(dpp, 0) << __func__ << "(): Failed to update dirty xattr in cache, ret=" << op_ret << dendl;
            }

	    // 按计划长度推进，即使某一层的脏位仍未清除。
	    fst += cur_len;
	  } while(fst < lst);
	} //end-else if delete_marker

	//invoke update() with dirty flag set to false, to update in-memory metadata for head
	// 删除标记和普通对象都要清除头的内存脏位。
	this->update(dpp, e->key, 0, 0, e->version, false, 0, y);
         
        // 本地头属性失败也会继续后面的目录清理。
        if ((ret = cacheDriver->set_attr(dpp, e->key, RGW_CACHE_ATTR_DIRTY, "0", y)) < 0) {
	  ldpp_dout(dpp, 0) << __func__ << "(): Failed to update dirty attr in cache, ret=" << op_ret << dendl;
        }

	// 先前为后端清空的 null 实例需要恢复，供目录键选择使用。
	if (null_instance) {
	  //restore instance for directory data processing in later steps
	  c_obj->set_instance("null");
	}
	rgw::d4n::CacheBlock block;
	// 以桶实例和裸对象名构造最新头的零偏移零长度键。
	block.cacheObj.bucketName = c_obj->get_bucket()->get_bucket_id();
        ldpp_dout(dpp, 20) << __func__ << "(): bucket name: " << block.cacheObj.bucketName << dendl;
	block.cacheObj.objName = c_obj->get_name();
	block.size = 0;
	block.blockID = 0;
	//non-versioned case
	// 无实例时尝试同时清理最新头与 null 别名。
	if (!c_obj->have_instance()) {
	  // hash entry for latest version
	  // 重新读取最新头，写回期间可能已有覆盖写。
	  op_ret = blockDir->get(dpp, &block, y);
	  // 查头失败时跳过双头改写，仍会尝试清理版本集合。
	  if (op_ret < 0) {
	    ldpp_dout(dpp, 0) << __func__ << "(): Failed to get latest entry in block directory for: " << block.cacheObj.objName << ", ret=" << ret << dendl;
	  } else {
	    // if this entry is not the latest, it could have been overwritten by a newer one
	    // 只有最新头仍指向当前版本才继续检查别名。
	    if (block.version == e->version) {
	      rgw::d4n::CacheBlock null_block;
	      null_block = block;
	      // 显式 null 请求使用带特殊前缀的另一条记录。
	      null_block.cacheObj.objName = "_:null_" + c_obj->get_name();
	      //hash entry for null block
	      // 分开读取别名，不能用最新头快照代替它的实际版本。
	      op_ret = blockDir->get(dpp, &null_block, y);
	      // 别名读取失败时两个头都不重写。
	      if (op_ret < 0) {
		ldpp_dout(dpp, 0) << __func__ << "(): Failed to get latest entry in block directory for: " << null_block.cacheObj.objName << ", ret=" << ret << dendl;
	      } else {
		// 两个版本检查都通过才清脏，读取和写入之间没有条件写保护。
		if (null_block.version == e->version) {
		  // 修改两个本地快照，随后分别写回。
		  block.cacheObj.dirty = false;
		  null_block.cacheObj.dirty = false;
		  // 先写最新头，返回值留到两次写入后汇总判断。
		  auto blk_op_ret = blockDir->set(dpp, &block, y);
		  // 再写 null 别名，两次写入没有原子性保证。
		  auto null_op_ret = blockDir->set(dpp, &null_block, y);
		  // 任一写入失败都只记录，不撤销另一次写入。
		  if (blk_op_ret < 0 || null_op_ret < 0) {
		    ldpp_dout(dpp, 0) << __func__ << "(): Failed to Queue update dirty flag for latest entry/null entry in block directory" << dendl;
		  }
		}
	      }
	    } //end-if (block.version == entry->version)
	  } //end - else if op_ret == 0
	  ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): Removing object name: "<< c_obj->get_name() << " score: " << std::setprecision(std::numeric_limits<double>::max_digits10) << e->creationTime << " from ordered set" << dendl;
	  // 版本集合以基础对象名定位，不使用 null 别名前缀。
	  rgw::d4n::CacheObj dir_obj = rgw::d4n::CacheObj{
	    .objName = c_obj->get_name(),
	    .bucketName = c_obj->get_bucket()->get_bucket_id(),
	  };
	  /* remove the entry from the ordered set using its score, as the object is already cleaned
	     need not be part of a transaction as it is being removed based on its score which is its creation time. */
	  // 用相同上下界移除该时间分值的所有成员，不再核对版本串。
	  ret = objDir->zremrangebyscore(dpp, &dir_obj, e->creationTime, e->creationTime, y);
	  // 无实例分支失败仅记录，不进入下方三次重试。
	  if (ret < 0) {
	    ldpp_dout(dpp, 0) << __func__ << "(): Failed to remove object from ordered set with error: " << ret << dendl;
	  }
	}
	// 有实例时先清实例头，再根据最新版本判断能否撤下名字。
	if (c_obj->have_instance()) { //versioned case
	  // 通常使用带实例的对象标识定位目录记录。
	  std::string objName = c_obj->get_oid();
	  // 显式 null 实例改用约定的别名格式。
	  if (c_obj->get_instance() == "null") {
	    objName = "_:null_" + c_obj->get_name();
	  }
	  // 实例记录也使用零长度头键。
	  rgw::d4n::CacheBlock instance_block;
	  instance_block.cacheObj.bucketName = c_obj->get_bucket()->get_bucket_id();
	  instance_block.cacheObj.objName = objName;
	  instance_block.size = 0;
	  instance_block.blockID = 0;
    std::string dirty = "false";
	  // 仅覆盖实例头的脏列，保留版本和其他列。
	  op_ret = blockDir->update_field(dpp, &instance_block, "dirty", dirty, null_yield);
	  // 此步失败仍继续尝试撤下已写回的目录项。
	  if (op_ret < 0) {
	    ldpp_dout(dpp, 20) << __func__ << "updating dirty flag in block directory for instance block failed!" << dendl;
	  }
	  //the next steps remove the entry from the ordered set and if needed the latest hash entry also in case of versioned buckets
	  // 另建裸对象名对应的最新头查询，避免把实例头当作最新头。
	  rgw::d4n::CacheBlock latest_block = block;
	  latest_block.cacheObj.objName = c_obj->get_name();
	  // 下面整段目录清理最多尝试三轮，不重写后端正文。
	  int retry = 3;
	  while(retry) {
	    // 每轮先扣一次额度，失败继续时不会重置。
	    retry--;
	    //get latest entry
	    // 每次重新读最新头，核对写回期间是否出现新版本。
	    ret = blockDir->get(dpp, &latest_block, y);
	    // 读取失败只记录，随后仍使用结构中的版本值比较。
	    if (ret < 0) {
	      ldpp_dout(dpp, 0) << __func__ << "(): Failed to get latest entry in block directory for: " << latest_block.cacheObj.objName << ", ret=" << ret << dendl;
	    }
	    // 版本匹配才尝试撤下最新头和桶内名字，其他版本只清分值。
	    if (latest_block.version == e->version) {
	      //remove object entry from ordered set of versions
	      // 当前仍有实例时才删除不带实例的最新头记录。
	      if (c_obj->have_instance()) {
		// 此处没有把删除结果赋给 ret。
		blockDir->del(dpp, &latest_block, y);
		// 实际检查的是前一次读取结果，不能据此确认删除成功。
		if (ret < 0) {
		  ldpp_dout(dpp, 0) << __func__ << "(): Failed to queue del for latest hash entry: " << latest_block.cacheObj.objName << ", ret=" << ret << dendl;
		  continue;
		}
	      }
	      //delete entry from ordered set of objects, as older versions would have been written to the backend store
	      // 撤下 Redis 桶集合中的名字，下层桶索引由此前的 SAL 操作维护。
	      ret = bucketDir->zrem(dpp, e->bucket_id, c_obj->get_name(), y);
	      // 移除失败则回到读头步骤，本轮不再删版本成员。
	      if (ret < 0) {
		ldpp_dout(dpp, 0) << __func__ << "(): Failed to queue zrem for object entry: " << c_obj->get_name() << ", ret=" << ret << dendl;
		continue;
	      }
	    }
	    ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): Removing object name: "<< c_obj->get_name() << " score: " << std::setprecision(std::numeric_limits<double>::max_digits10) << e->creationTime << " from ordered set" << dendl;
	    // 用原对象名查找按时间排序的版本集合。
	    rgw::d4n::CacheObj dir_obj = rgw::d4n::CacheObj{
	      .objName = c_obj->get_name(),
	      .bucketName = c_obj->get_bucket()->get_bucket_id(),
	    };
	    // 即使最新头已指向别的版本，仍要移除本次写回的时间分值。
	    ret = objDir->zremrangebyscore(dpp, &dir_obj, e->creationTime, e->creationTime, y);
	    // 区间移除失败时仅在剩余额度内重试。
	    if (ret < 0) {
	      ldpp_dout(dpp, 0) << __func__ << "(): Failed to remove object from ordered set with error: " << ret << dendl;
	      continue;
	    }
	    // 成功移除分值就提前结束目录清理循环。
	    break;
	  }//end-while (retry)
	}
	//remove entry from map and queue, erase_dirty_object locks correctly
	// 即使目录重试耗尽也会出队，等待者只能据此判断任务已移除。
	erase_dirty_object(dpp, e->key, null_yield);
      }
    // 年龄小于间隔时等待剩余秒数，相等时直接进入下一轮。
    } else if (diff < interval) { //end-if std::difftime(time(NULL), e->creationTime) > interval
      {
        // 重新取得对象锁以便条件等待期间释放给入队方。
        std::unique_lock<std::mutex> wait_lock(lfuda_cleaning_lock);
        // 只有退出标志满足提前结束条件，新任务通知本身不会满足谓词。
        cond.wait_for(wait_lock, std::chrono::seconds(interval - diff), []{ return quit.load(); });
      }
      continue;
    }
  } //end-while true
}

// 将累计的块权重分批写入缓存属性，供重启时恢复。
void LFUDAPolicy::localweight_writer(const DoutPrefixProvider* dpp)
{
  ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): Starting thread " << dendl;
  // 超时以秒计，线程启动时读取一次。
  auto TIMEOUT_DURATION = std::chrono::seconds(dpp->get_cct()->_conf->rgw_d4n_localweight_processing_interval);
  // 每轮持有一份独立批次，退出时不保证刷完剩余键。
  while (!lw_quit.load()) {
    std::unordered_map<std::string, uint64_t> temp;
    bool woke_up = false;
    //sleep for some duration or till size crosses 10K before processing
    {
      // 与访问更新共用块锁，避免检查数量和取走批次之间漏掉插入。
      std::unique_lock<std::mutex> wait_lock(lfuda_lock);
      // 等待时释放块锁，超时即使未满批也会继续处理。
      woke_up = lw_cond.wait_for(wait_lock, TIMEOUT_DURATION, [this] {
                // 达到不同键数量阈值或收到停止请求即可提前醒来。
                return updated_blocks.size() >= LOCALWEIGHT_BATCH_SIZE || lw_quit.load();
      });
      // 停止优先于交换批次，剩余更新不在这里写出。
      if (lw_quit.load()) {
          ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): Quit signal received, exiting" << dendl;
          break;
      }
      // 仅非空时取走积累的键值。
      if (!updated_blocks.empty()) {
          // 持锁交换后新访问可进入下一批，不必等待属性写完。
          updated_blocks.swap(temp);
          if (woke_up) {
              ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): Woke up due to size threshold, processing " << temp.size() << " items" << dendl;
          } else {
              ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): Woke up due to timeout, processing " << temp.size() << " items" << dendl;
          }
      }
    } //lock released here
    // 离开临界区再进行可能阻塞的缓存操作。
    if (!temp.empty()) {
      ldpp_dout(dpp, 5) << "LFUDAPolicy::" << __func__ << "(): Processing batch of " << temp.size() << " items" << dendl;
      // 遍历本批快照，不重新读取堆上的最新权重。
      for (auto& it : temp) {
        // 批内也检查停止标志，余下条目不会放回共享表。
        if (lw_quit.load()) {
          ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): Quit signal received, exiting" << lw_quit << dendl;
          break;
        }
        auto& key = it.first;
        auto localWeight = it.second;
        ldpp_dout(dpp, 10) << "LFUDAPolicy::" << __func__ << "(): CacheDriver set_attr method called for key: " << key << dendl;
        // 将本地权重保存成十进制属性，恢复回调再据此入堆。
        int ret = cacheDriver->set_attr(dpp, key, RGW_CACHE_ATTR_LOCAL_WEIGHT, std::to_string(localWeight), y);
        // 单键失败只记录，不重排此键或阻止其他键写入。
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "LFUDAPolicy::" << __func__ << "(): CacheDriver set_attr method failed, ret=" << ret << dendl;
        }
      } //end-for
      ldpp_dout(dpp, 5) << "LFUDAPolicy::" << __func__ << "(): Finished processing batch" << dendl;
    } //end-if
  }//end-while
  ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Thread exiting" << dendl;
}

// 查询最近使用策略表中是否存在指定缓存键。
int LRUPolicy::exist_key(const std::string& key)
{
  // 用与淘汰相同的锁读取映射，查询不会刷新链表次序。
  const std::lock_guard l(lru_lock);
  // 键存在只说明策略命中，不会固定节点。
  if (entries_map.count(key) != 0) {
      return true;
    }
    return false;
}

// 从最久未更新的一端释放缓存，直至达到目标空间。
int LRUPolicy::eviction(const DoutPrefixProvider* dpp, uint64_t size, optional_yield y)
{
  // 整个循环包括缓存驱动调用都持有 LRU 锁，其他更新须等待。
  const std::lock_guard l(lru_lock);
  // 先读取当前可用字节，已足够时不访问链表。
  uint64_t freeSpace = cacheDriver->get_free_space(dpp, y);

  // 空间不足时重复取表头，这里没有先检查链表是否为空。
  while (freeSpace < size) {
    // 复制最旧条目以便释放原节点后继续使用键。
    auto p = entries_lru_list.front();
    // 先从查询表撤下对应键。
    entries_map.erase(entries_map.find(p.key));
    // 摘掉链表首项并释放节点，未检查脏位和引用。
    entries_lru_list.pop_front_and_dispose(Entry_delete_disposer());
    // 按副本中的键请求缓存驱动删除实际内容。
    auto ret = cacheDriver->delete_data(dpp, p.key, y);
    // 删除失败直接返回，已移除的策略信息不恢复。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ << "(): Failed to delete data from the cache backend, ret=" << ret << dendl;
      return ret;
    }

    // 重新查询剩余字节，决定是否需要下一个表头。
    freeSpace = cacheDriver->get_free_space(dpp, y);
  }

  return 0;
}

// 通过删除旧节点再插入表尾刷新最近使用顺序。
void LRUPolicy::update(const DoutPrefixProvider* dpp, const std::string& key, uint64_t offset, uint64_t len, const std::string& version, std::optional<bool> dirty, uint8_t op, optional_yield y, std::string& restore_val)
{
  // 同一临界区内重建映射和链表位置。
  const std::lock_guard l(lru_lock);
  // 未命中旧键时也继续新建条目。
  _erase(dpp, key, y);
  bool is_dirty = false;
  // 省略脏位时采用假值，不继承已删除条目的状态。
  if (dirty.has_value()) {
    is_dirty = dirty.value();
  }
  // 新条目的引用固定为零，不应用传入的引用操作或恢复权重。
  Entry* e = new Entry(key, offset, len, version, is_dirty, 0);
  // 队尾表示刚刚访问过的条目。
  entries_lru_list.push_back(*e);
  // 映射保存链表中同一个节点的地址。
  entries_map.emplace(key, e);
}

// 记录对象快照，LRU 没有后台清理线程消费它。
void LRUPolicy::update_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, const std::string& version, bool deleteMarker, uint64_t size, double creationTime, const rgw_user& user, const std::string& etag, const std::string& bucket_name, const std::string& bucket_id,
const rgw_obj_key& obj_key, uint8_t op, optional_yield y, std::string& restore_val)
{
  // 对象表与块表共享 LRU 锁。
  const std::lock_guard l(lru_lock);
  // 保存后端操作所需的版本和所有者快照。
  ObjEntry* e = new ObjEntry(key, version, deleteMarker, size, creationTime, user, etag, bucket_name, bucket_id, obj_key);
  // 同键插入失败不替换旧项，此处也没有释放新分配的节点。
  o_entries_map.emplace(key, e);
  return;
}


// 对外提供带锁的 LRU 块移除接口。
bool LRUPolicy::erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y)
{
  // 在块表查找和链表摘除期间排除并发更新。
  const std::lock_guard l(lru_lock);
  // 只移除策略记录，缓存数据由调用者另行处置。
  return _erase(dpp, key, y);
}

// 按头键撤销 LRU 的脏对象映射。
bool LRUPolicy::erase_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y)
{
  // 持锁防止同键登记与删除交错。
  const std::lock_guard l(lru_lock);
  auto p = o_entries_map.find(key);
  // 未登记的对象返回假。
  if (p == o_entries_map.end()) {
    return false;
  }
  // 擦除映射不会释放其裸指针指向的对象快照。
  o_entries_map.erase(p);
  return true;
}

// 调用方已持 LRU 锁，内部同时处理映射和侵入式链表。
bool LRUPolicy::_erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y)
{
  auto p = entries_map.find(key);
  // 不存在的键没有对应链表节点可摘。
  if (p == entries_map.end()) {
    return false;
  }
  // 擦除映射会使当前迭代器失效。
  entries_map.erase(p);
  // 此处仍通过已失效的迭代器取节点，存在未定义行为风险。
  entries_lru_list.erase_and_dispose(entries_lru_list.iterator_to(*(p->second)), Entry_delete_disposer());
  return true;
}

} } // namespace rgw::d4n
